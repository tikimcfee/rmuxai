//! The manager's view of the fleet: what `agent manage --json` prints, what a
//! host's bus answers op `manage` with, and what displays draw through
//! `agent-manager-core`.
//!
//! Wire structs live in [`agent_wire`] and are re-exported here alongside pure
//! session classification and formatting rules ([`classify`], [`is_stale`],
//! [`human_tokens`], [`human_bytes`], [`human_age`]).

use chrono::{DateTime, Utc};

pub use agent_base::config::{MAX_STAGE_TEXT_CHARS, validate_stage_text};
pub use agent_base::util::{
    is_disallowed_identity_char, sanitize_terminal, strip_terminal_escapes,
};
pub use agent_wire::{
    AgentRow, Backup, ChangelogEntry, DEFAULT_HISTORY, DEFAULT_STALE_DAYS, DEFAULT_VIEW_SESSIONS,
    DEFAULT_VIEW_USAGE_BUDGET_MS, DEPARTED_LIMIT, DataReport, DecisionDetail, DecisionNoteRow,
    DecisionOptionRow, DecisionRow, Footprint, FrictionCite, FrictionRow, HistoryRow, HostView,
    LlmUsage, MESSAGE_LINES_KEPT, ManageRequest as Request, ManageView as View, ManageViewRequest,
    MessageLine, OP_VIEW, PracticeBaseline, PracticeItem, PracticeProposal, PracticeRubbing,
    PracticeView, ProposalNote, RenderedSet, RosterPickDefault, RosterView, RosterViewEntry,
    SessionRow, SessionState, Slice, SpawnDefault, StoreCommit, TaskArtifactRow, TaskDepRow,
    TaskDetail, TaskInstallRow, TaskNoteRow, TaskRefRow, TaskRegisteredCheckRow, TaskRow, Time,
    Tokens, Usage, canonical_slices, host_slices, is_all_host_slices, is_all_slices, parse_slices,
};

pub mod llm_usage;

/// What [`classify`] decides from.
#[derive(Debug, Clone, Copy, Default)]
pub struct Facts<'a> {
    /// The session's resolved status, as `agent sessions` prints it.
    pub status: &'a str,
    pub end_reason: &'a str,
    /// Whether its transcript is on disk.
    pub transcript: bool,
    /// Whether the harness holds it open while its status reads `unknown`
    /// (agy says only that much).
    pub held_open: bool,
}

/// Decides a session's [`SessionState`]. The rules, in order:
///
/// 1. `idle`, `processing`, `waiting`, `error`: `running` (even before its
///    CLI has written a transcript).
/// 2. No transcript on disk: `missing`.
/// 3. `ended (gone)`: `dormant`. Any other `ended`: `ended`.
/// 4. `unknown`: `running` if the harness holds it open, else `unknown`.
pub fn classify(f: &Facts<'_>) -> SessionState {
    if matches!(f.status, "idle" | "processing" | "waiting" | "error") {
        return SessionState::Running;
    }
    if !f.transcript {
        return SessionState::Missing;
    }
    match f.status {
        "ended" if f.end_reason == "gone" || f.end_reason.is_empty() => SessionState::Dormant,
        "ended" => SessionState::Ended,
        _ if f.held_open => SessionState::Running,
        _ => SessionState::Unknown,
    }
}

/// Whether a session last written at `mtime` is stale at `now`: not running,
/// and untouched for `stale_days` days or more (0 days: never).
pub fn is_stale(
    state: SessionState,
    mtime: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    stale_days: i64,
) -> bool {
    if stale_days <= 0 || state == SessionState::Running {
        return false;
    }
    mtime.is_some_and(|m| now.signed_duration_since(m).num_days() >= stale_days)
}

/// A token count for a person: `812`, `45.2k`, `3.1M`, `2.4B`.
pub fn human_tokens(n: i64) -> String {
    human(n, 1000.0, &["", "k", "M", "B", "T"])
}

/// A size for a person: `812 B`, `45.2 KB`, `3.1 MB`.
pub fn human_bytes(n: i64) -> String {
    human(n, 1024.0, &[" B", " KB", " MB", " GB", " TB"])
}

fn human(n: i64, base: f64, units: &[&str]) -> String {
    let mut v = n as f64;
    let mut i = 0;
    while v.abs() >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if i == 0 {
        format!("{n}{}", units[0])
    } else {
        format!("{v:.1}{}", units[i])
    }
}

/// How long ago `then` was at `now`, for a person: `now`, `5m`, `3h`, `12d`.
pub fn human_age(then: &str, now: DateTime<Utc>) -> String {
    let Ok(t) = DateTime::parse_from_rfc3339(then) else {
        return String::new();
    };
    let secs = now.signed_duration_since(t).num_seconds().max(0);
    match secs {
        0..60 => "now".to_string(),
        60..3600 => format!("{}m", secs / 60),
        3600..86400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86400),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f<'a>(status: &'a str, end_reason: &'a str) -> Facts<'a> {
        Facts {
            status,
            end_reason,
            transcript: true,
            held_open: false,
        }
    }

    #[test]
    fn classify_rules() {
        use SessionState::*;
        for s in ["idle", "processing", "waiting", "error"] {
            assert_eq!(classify(&f(s, "")), Running, "{s}");
        }
        assert_eq!(classify(&f("ended", "gone")), Dormant);
        for r in ["quit", "finished", "closed", "replaced", "parent"] {
            assert_eq!(classify(&f("ended", r)), Ended, "{r}");
        }
        assert_eq!(classify(&f("unknown", "")), Unknown);
        assert_eq!(
            classify(&Facts {
                held_open: true,
                ..f("unknown", "")
            }),
            Running
        );
        assert_eq!(
            classify(&Facts {
                transcript: false,
                ..f("ended", "quit")
            }),
            Missing
        );
        assert_eq!(
            classify(&Facts {
                transcript: false,
                ..f("idle", "")
            }),
            Running
        );
    }

    #[test]
    fn stale_needs_age_and_not_running() {
        let now = DateTime::parse_from_rfc3339("2026-11-20T00:00:00Z")
            .unwrap()
            .to_utc();
        let old = Some(now - chrono::Duration::days(20));
        assert!(is_stale(SessionState::Dormant, old, now, 14));
        assert!(!is_stale(SessionState::Running, old, now, 14));
        assert!(!is_stale(SessionState::Dormant, old, now, 0));
        assert!(!is_stale(
            SessionState::Ended,
            Some(now - chrono::Duration::days(3)),
            now,
            14
        ));
        assert!(!is_stale(SessionState::Ended, None, now, 14));
    }

    #[test]
    fn states_round_trip_and_an_older_host_reads() {
        for s in SessionState::ALL {
            assert_eq!(SessionState::parse(s.as_str()), Some(s));
            assert_eq!(
                serde_json::to_string(&s).unwrap(),
                format!("\"{}\"", s.as_str())
            );
        }
        let h: HostView = serde_json::from_str(r#"{"host":"old","reachable":true}"#).unwrap();
        assert!(h.sessions.is_empty() && h.data.tables.is_empty() && h.slices.is_empty());
        assert!(h.messages.is_empty());
        let r: Request = serde_json::from_str("{}").unwrap();
        assert_eq!(r, Request::default());
        assert_eq!(r.history, DEFAULT_HISTORY);
        assert_eq!(r.stale_days, DEFAULT_STALE_DAYS);
        assert!(r.only.is_empty() && r.wants(Slice::Agents) && r.wants(Slice::Usage));
        let zero_r: Request = serde_json::from_str(r#"{"history":0,"stale_days":0}"#).unwrap();
        assert_eq!(zero_r.history, 0);
        assert_eq!(zero_r.stale_days, 0);

        // Older host AgentRow omits the wall fields: defaults keep it live and attachable-unknown.
        let old_agent: AgentRow =
            serde_json::from_str(r#"{"name":"lead","backend":"claude","status":"idle"}"#).unwrap();
        assert!(old_agent.live);
        assert_eq!(old_agent.attached, None);
        assert_eq!(old_agent.session, "");
        assert_eq!(old_agent.transcript_size, 0);

        // Full AgentRow round-trips every wall field faithfully, including live: false.
        let full = AgentRow {
            name: "worker".into(),
            parent: "lead".into(),
            backend: "claude".into(),
            model: "claude-opus-5-5".into(),
            session: "agent-worker".into(),
            namespace: "agents".into(),
            status: "waiting".into(),
            end_reason: String::new(),
            detail: "permission: Bash: cargo test".into(),
            event: "PermissionRequest".into(),
            tool: "Bash".into(),
            tool_input: r#"{"command":"cargo test"}"#.into(),
            since: "2026-12-04T10:00:00Z".into(),
            status_at: "2026-12-04T10:01:00Z".into(),
            created_at: "2026-12-04T09:00:00Z".into(),
            ended_at: String::new(),
            held: 2,
            session_id: "sess-123".into(),
            transcript: "/home/user/.claude/projects/p/sess-123.jsonl".into(),
            harness: "claude".into(),
            transcript_size: 4096,
            transcript_mtime: "2026-12-04T10:01:02.5Z".into(),
            cwd: "/home/user/dev/app".into(),
            flags: vec!["stuck: waiting 12m".into()],
            live: true,
            attached: Some(true),
            resumable: false,
            adopted: false,
            restart_state: "failed".into(),
            restart_gen: 5,
            restart_error: "exit timed out".into(),
            practice_ver: 8,
            practice_stale: true,
        };
        let back: AgentRow = serde_json::from_str(&serde_json::to_string(&full).unwrap()).unwrap();
        assert_eq!(back, full);
        assert!(full.is_running());
        assert!(AgentRow::default().live);
        let departed = AgentRow {
            live: false,
            attached: Some(false),
            ended_at: "2026-12-04T10:30:00Z".into(),
            resumable: false,
            ..full.clone()
        };
        assert!(
            !departed.is_running(),
            "departed row never counts as running even if status is non-ended"
        );
        let back_dep: AgentRow =
            serde_json::from_str(&serde_json::to_string(&departed).unwrap()).unwrap();
        assert_eq!(back_dep, departed);

        for running_status in ["idle", "processing", "waiting", "error", "unknown", ""] {
            let row = AgentRow {
                live: true,
                status: running_status.into(),
                ..AgentRow::default()
            };
            assert!(
                row.is_running(),
                "live row with status {running_status:?} must count as running"
            );
            let dep = AgentRow {
                live: false,
                status: running_status.into(),
                ..AgentRow::default()
            };
            assert!(
                !dep.is_running(),
                "departed row with status {running_status:?} must never count as running"
            );
        }
        let ended_live = AgentRow {
            live: true,
            status: "ended".into(),
            ..AgentRow::default()
        };
        assert!(
            !ended_live.is_running(),
            "live ended row must not count as running"
        );

        let def_wire = serde_json::to_string(&Request::default()).unwrap();
        assert!(!def_wire.contains("departed"), "{def_wire}");
        let dep_req = Request {
            departed: true,
            departed_limit: DEPARTED_LIMIT as i64,
            ..Request::default()
        };
        let dep_wire = serde_json::to_string(&dep_req).unwrap();
        assert!(dep_wire.contains(r#""departed":true"#), "{dep_wire}");
        assert!(dep_wire.contains(r#""departed_limit":200"#), "{dep_wire}");
        let dep_back: Request = serde_json::from_str(&dep_wire).unwrap();
        assert!(dep_back.departed);
        assert_eq!(dep_back.departed_limit, DEPARTED_LIMIT as i64);

        let mut hv = HostView {
            host: "hub".into(),
            reachable: true,
            agents: vec![full.clone(), departed.clone()],
            departed_omitted: 7,
            ..HostView::default()
        };
        assert_eq!(hv.live_agents().count(), 1);
        assert_eq!(hv.departed_agents().count(), 1);
        let hv_wire = serde_json::to_string(&hv).unwrap();
        assert!(hv_wire.contains(r#""departed_omitted":7"#), "{hv_wire}");
        let hv_back: HostView = serde_json::from_str(&hv_wire).unwrap();
        assert_eq!(hv_back.departed_omitted, 7);
        hv.retain_slices(&[Slice::Friction]);
        assert_eq!(hv.departed_omitted, 0);
    }

    #[test]
    fn slices_parse_and_retain() {
        for s in Slice::ALL {
            assert_eq!(Slice::parse(s.as_str()), Some(s));
            assert_eq!(
                serde_json::to_string(&s).unwrap(),
                format!("\"{}\"", s.as_str())
            );
        }
        assert_eq!(
            parse_slices("decisions, usage, agents, tasks, agents").unwrap(),
            vec![Slice::Agents, Slice::Usage, Slice::Tasks, Slice::Decisions]
        );
        assert!(Slice::Agents.is_host() && !Slice::Agents.is_fleet());
        assert!(Slice::Tasks.is_fleet() && !Slice::Tasks.is_host());
        assert!(Slice::Decisions.is_fleet() && !Slice::Decisions.is_host());
        assert_eq!(
            host_slices(&[Slice::Agents, Slice::Tasks, Slice::Decisions]),
            vec![Slice::Agents]
        );
        assert!(parse_slices("").is_err());
        assert!(parse_slices("agents,bogus").is_err());

        let mut h = HostView {
            host: "hub".into(),
            reachable: true,
            agents: vec![AgentRow {
                name: "lead".into(),
                live: true,
                ..AgentRow::default()
            }],
            messages: vec![MessageLine {
                id: 1,
                msg: "hub:1".into(),
                from: "person@hub".into(),
                to: "lead@hub".into(),
                ..MessageLine::default()
            }],
            sessions: vec![SessionRow {
                session_id: "s1".into(),
                harness: "claude".into(),
                ..SessionRow::default()
            }],
            sessions_omitted: 3,
            usage_pending: 2,
            friction: vec![FrictionRow {
                id: 7,
                ..FrictionRow::default()
            }],
            history: vec![HistoryRow {
                at: "2026-12-04T00:00:00Z".into(),
                ..HistoryRow::default()
            }],
            data: DataReport {
                db_bytes: 1234,
                ..DataReport::default()
            },
            llm_usage: Some(LlmUsage::default()),
            ..HostView::default()
        };
        h.retain_slices(&[Slice::Agents]);
        assert_eq!(h.slices, vec![Slice::Agents]);
        assert_eq!(h.agents.len(), 1);
        assert_eq!(h.messages.len(), 1);
        assert!(h.sessions.is_empty() && h.sessions_omitted == 0 && h.usage_pending == 0);
        assert!(h.friction.is_empty() && h.history.is_empty());
        assert_eq!(h.data.db_bytes, 0);
        assert!(h.llm_usage.is_none());
    }

    #[test]
    fn humans() {
        assert_eq!(human_tokens(812), "812");
        assert_eq!(human_tokens(45_200), "45.2k");
        assert_eq!(human_tokens(3_100_000), "3.1M");
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1536), "1.5 KB");
        let now = DateTime::parse_from_rfc3339("2026-11-20T12:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(human_age("2026-11-20T11:55:00Z", now), "5m");
        assert_eq!(human_age("2026-11-08T12:00:00Z", now), "12d");
        assert_eq!(human_age("", now), "");
    }

    #[test]
    fn task_and_decision_rows_and_details_round_trip() {
        let task = TaskRow {
            id: "hub-t17".into(),
            title: "Tasks and decisions in shared model".into(),
            body: "Wire View, Model, pages, offers".into(),
            state: "in_progress".into(),
            prev_state: String::new(),
            blocked_reason: String::new(),
            blocked_by_decision: false,
            parent_id: "hub-t1".into(),
            source: "rmuxai".into(),
            target_hosts: vec!["hub".into(), "laptop".into()],
            owner: "worker@hub".into(),
            assigned_by: "lead@hub".into(),
            priority: 1,
            created_by: "lead@hub".into(),
            created_at: "2026-12-04T10:00:00Z".into(),
            updated_at: "2026-12-04T11:00:00Z".into(),
            version: 3,
            ..TaskRow::default()
        };
        let dec = DecisionRow {
            id: "hub-d4".into(),
            item_id: "hub-t17".into(),
            kind: "design".into(),
            blocking: true,
            question: "Ship Tasks page first?".into(),
            options: vec![
                DecisionOptionRow {
                    key: "A".into(),
                    label: "Yes".into(),
                    detail: "Include both tabs".into(),
                },
                DecisionOptionRow {
                    key: "B".into(),
                    label: "No".into(),
                    detail: String::new(),
                },
            ],
            recommendation: "A".into(),
            needs: "relay".into(),
            asked_by: "worker@hub".into(),
            asked_at: "2026-12-04T10:30:00Z".into(),
            status: "open".into(),
            note_count: 1,
            ..DecisionRow::default()
        };
        let td = TaskDetail {
            item: task.clone(),
            refs: vec![TaskRefRow {
                id: 1,
                item_id: "hub-t17".into(),
                source: "rmuxai".into(),
                line: "task-model2".into(),
                revision: "abc1234".into(),
                published: true,
                is_head: true,
                ..TaskRefRow::default()
            }],
            deps: vec![TaskDepRow {
                item_id: "hub-t17".into(),
                depends_on: "hub-t6".into(),
                created_at: "2026-12-04T10:00:00Z".into(),
            }],
            decisions: vec![dec.clone()],
            notes: vec![TaskNoteRow {
                id: 5,
                item_id: "hub-t17".into(),
                kind: "note".into(),
                author: "worker@hub".into(),
                body: "started".into(),
                created_at: "2026-12-04T10:05:00Z".into(),
            }],
            ..TaskDetail::default()
        };
        let td_back: TaskDetail =
            serde_json::from_str(&serde_json::to_string(&td).unwrap()).unwrap();
        assert_eq!(td_back, td);

        let dd = DecisionDetail {
            decision: dec.clone(),
            notes: vec![DecisionNoteRow {
                id: 2,
                decision_id: "hub-d4".into(),
                author: "lead@hub".into(),
                host: "hub".into(),
                body: "checking with operator".into(),
                created_at: "2026-12-04T10:40:00Z".into(),
            }],
            shared_msg_decisions: vec![],
        };
        let dd_back: DecisionDetail =
            serde_json::from_str(&serde_json::to_string(&dd).unwrap()).unwrap();
        assert_eq!(dd_back, dd);

        let view = View {
            at: "2026-12-04T12:00:00Z".into(),
            host: "hub".into(),
            hosts: vec![],
            tasks_host: "hub".into(),
            tasks_error: String::new(),
            decisions_error: "decisions store timeout".into(),
            stage_display: Some(true),
            tasks: vec![task],
            decisions: vec![dec],
        };
        let v_back: View = serde_json::from_str(&serde_json::to_string(&view).unwrap()).unwrap();
        assert_eq!(v_back, view);

        let old_view: View =
            serde_json::from_str(r#"{"at":"2026-12-04T12:00:00Z","host":"hub","hosts":[]}"#)
                .unwrap();
        assert!(old_view.tasks.is_empty() && old_view.decisions.is_empty());
        assert_eq!(old_view.tasks_host, "");
        assert_eq!(old_view.decisions_error, "");
        assert_eq!(old_view.stage_display, None);
    }
}
