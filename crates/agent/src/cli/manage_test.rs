//! Tests of `agent manage` (no Go file: new in the Rust build).
use std::time::Duration;

use agent_manage::{HostView, SessionState, View};
use agent_store::{CommandRecord, Time};

use crate::cli::logs::logs_test::write_test_file;
use crate::cli::sessions::sessions_test::{claude_transcript, setup_sessions};
use crate::cli::testenv::TestEnv;

fn dispatch_manage(env: &mut TestEnv, words: &[&str]) -> (String, anyhow::Result<()>) {
    if words.first().copied() != Some("manage") {
        return env.run(words);
    }
    let res = (|| -> anyhow::Result<String> {
        let sub = words.get(1).copied().unwrap_or("");
        let rest = &words[2..];
        match sub {
            "view" => {
                let mut local = false;
                let mut host = String::new();
                let mut hosts_raw: Option<String> = None;
                let mut only_raw = String::new();
                let mut sessions = 0i64;
                let mut history = 200i64;
                let mut stale_days = 14i64;
                let mut usage_budget_ms = 0i64;
                let mut untracked = false;
                let mut fresh = false;
                let mut departed = false;
                let mut i = 0;
                while i < rest.len() {
                    match rest[i] {
                        "--local" => {
                            local = true;
                            i += 1;
                        }
                        "--json" => {
                            i += 1;
                        }
                        "--untracked" => {
                            untracked = true;
                            i += 1;
                        }
                        "--fresh" => {
                            fresh = true;
                            i += 1;
                        }
                        "--departed" => {
                            departed = true;
                            i += 1;
                        }
                        "--host" => {
                            host = rest[i + 1].to_string();
                            i += 2;
                        }
                        "--hosts" => {
                            hosts_raw = Some(rest[i + 1].to_string());
                            i += 2;
                        }
                        "--only" => {
                            only_raw = rest[i + 1].to_string();
                            i += 2;
                        }
                        "--sessions" => {
                            sessions = rest[i + 1].parse()?;
                            i += 2;
                        }
                        "--history" => {
                            history = rest[i + 1].parse()?;
                            i += 2;
                        }
                        "--stale-days" => {
                            stale_days = rest[i + 1].parse()?;
                            i += 2;
                        }
                        "--usage-budget" => {
                            if let Some(d) = agent_base::config::parse_config_duration(
                                "--usage-budget",
                                rest[i + 1],
                            )? && !d.is_zero()
                            {
                                usage_budget_ms = d.as_millis().max(1) as i64;
                            }
                            i += 2;
                        }
                        other => anyhow::bail!("unexpected test manage view arg: {other}"),
                    }
                }
                if local && !host.is_empty() {
                    anyhow::bail!("--local and --host don't go together");
                }
                if local && hosts_raw.is_some() {
                    anyhow::bail!("--local and --hosts don't go together");
                }
                if !host.is_empty() && hosts_raw.is_some() {
                    anyhow::bail!("use --host or --hosts, not both");
                }
                let hosts = match hosts_raw {
                    Some(raw) => super::parse_host_list(&env.ctx, &raw)?,
                    None => Vec::new(),
                };
                let only = if only_raw.is_empty() {
                    Vec::new()
                } else {
                    agent_manage::parse_slices(&only_raw)
                        .map_err(|e| anyhow::anyhow!("--only {only_raw}: {e}"))?
                };
                let req = agent_manage::ManageViewRequest {
                    manage: agent_manage::Request {
                        sessions,
                        history,
                        untracked,
                        stale_days,
                        usage_budget_ms,
                        only,
                        fresh,
                        departed,
                        departed_limit: if departed {
                            agent_manage::DEPARTED_LIMIT as i64
                        } else {
                            0
                        },
                    },
                    hosts,
                    local,
                };
                let single_host = (!host.is_empty()).then_some(host.as_str());
                let v = super::assemble_view(&env.ctx, &req, single_host, None)?;
                Ok(serde_json::to_string_pretty(&v)?)
            }
            "untrack" => {
                let mut req = agent_wire::ManageUntrackRequest::default();
                let mut i = 0;
                while i < rest.len() {
                    match rest[i] {
                        "--dry-run" => {
                            req.dry_run = true;
                            i += 1;
                        }
                        "--force" => {
                            req.force = true;
                            i += 1;
                        }
                        "--stale" => {
                            req.stale = true;
                            i += 1;
                        }
                        "--state" => {
                            req.state = rest[i + 1].to_string();
                            i += 2;
                        }
                        "--older-than" => {
                            req.older_than = rest[i + 1].to_string();
                            i += 2;
                        }
                        "--harness" => {
                            req.harness = rest[i + 1].to_string();
                            i += 2;
                        }
                        other => {
                            req.keys.push(other.to_string());
                            i += 1;
                        }
                    }
                }
                let resp = super::exec_untrack(&env.ctx, &req, None, None, None)?;
                Ok(resp.output)
            }
            "track" => {
                let mut req = agent_wire::ManageTrackRequest::default();
                for &w in rest {
                    if w == "--all" {
                        req.all = true;
                    } else {
                        req.keys.push(w.to_string());
                    }
                }
                let resp = super::exec_track(&env.ctx, &req, None, None)?;
                Ok(resp.output)
            }
            "backup" => {
                let mut keep = 0i64;
                let mut i = 0;
                while i < rest.len() {
                    if rest[i] == "--keep" {
                        keep = rest[i + 1].parse()?;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                let store = env.ctx.store()?;
                let resp = super::exec_backup(
                    &env.ctx,
                    store,
                    &agent_wire::ManageBackupRequest { keep },
                    None,
                    None,
                )?;
                Ok(resp.output)
            }
            "prune" => {
                let mut req = agent_wire::ManagePruneRequest::default();
                let mut i = 0;
                while i < rest.len() {
                    match rest[i] {
                        "--dry-run" => {
                            req.dry_run = true;
                            i += 1;
                        }
                        "--logs" => {
                            req.logs = true;
                            i += 1;
                        }
                        "--no-backup" => {
                            req.no_backup = true;
                            i += 1;
                        }
                        "--older-than" => {
                            req.older_than = rest[i + 1].to_string();
                            i += 2;
                        }
                        other => anyhow::bail!("unexpected test manage prune arg: {other}"),
                    }
                }
                let store = env.ctx.store()?;
                let resp = super::exec_prune(&env.ctx, store, &req, None, None)?;
                Ok(resp.output)
            }
            other => anyhow::bail!("unexpected test manage subcommand: {other}"),
        }
    })();
    match res {
        Ok(out) => (out, Ok(())),
        Err(e) => (String::new(), Err(e)),
    }
}

fn run(env: &mut TestEnv, words: &[&str]) -> String {
    let (out, res) = dispatch_manage(env, words);
    res.unwrap_or_else(|e| panic!("{words:?}: {e:#}"));
    out
}

fn view(env: &mut TestEnv, words: &[&str]) -> HostView {
    let mut line = vec!["manage", "view", "--json"];
    line.extend_from_slice(words);
    let out = run(env, &line);
    let mut v: View =
        serde_json::from_str(&out).unwrap_or_else(|e| panic!("decoding {out:?}: {e}"));
    assert_eq!(v.hosts.len(), 1, "hosts = {:?}", v.hosts);
    v.hosts.remove(0)
}

fn assistant(id: &str, session: &str, input: i64, output: i64) -> String {
    format!(
        "{{\"type\":\"assistant\",\"sessionId\":\"{session}\",\"message\":{{\"id\":\"{id}\",\"model\":\"claude-test\",\"role\":\"assistant\",\"content\":[],\"usage\":{{\"input_tokens\":{input},\"cache_read_input_tokens\":1000,\"output_tokens\":{output}}}}}}}\n"
    )
}

/// setup_sessions (a person's running session `sess-l`, the worker agent's
/// `sess-w`), plus `old`, which nobody runs and which was last written 40
/// days ago, with two model calls and a subagent that made one.
fn setup() -> TestEnv {
    let (env, home) = setup_sessions();
    let ago = Duration::from_secs(40 * 86400);
    let old = claude_transcript(&home, "old", "/home/user/shop", "Old work", ago);
    let mut body = std::fs::read_to_string(&old).unwrap();
    body += &assistant("m1", "old", 10, 5);
    body += &assistant("m1", "old", 10, 7);
    body += &assistant("m2", "old", 20, 3);
    write_test_file(&old, &body);
    let subs = format!("{}/subagents", old.trim_end_matches(".jsonl"));
    std::fs::create_dir_all(&subs).unwrap();
    let sub = format!("{subs}/agent-s1.jsonl");
    write_test_file(
        &sub,
        &format!(
            "{{\"type\":\"user\",\"isSidechain\":true,\"agentId\":\"s1\",\"sessionId\":\"old\",\"cwd\":\"/home/user/shop\",\"message\":{{\"role\":\"user\",\"content\":\"sub\"}}}}\n{}",
            assistant("s1", "old", 100, 50).replace(
                "\"sessionId\"",
                "\"isSidechain\":true,\"agentId\":\"s1\",\"sessionId\""
            )
        ),
    );
    for p in [&old, &sub] {
        let at = std::time::SystemTime::now() - ago;
        let f = std::fs::File::options().write(true).open(p).unwrap();
        f.set_times(std::fs::FileTimes::new().set_modified(at).set_accessed(at))
            .unwrap();
    }
    env
}

#[test]
fn test_manage_view() {
    crate::require_termd!();
    let mut env = setup();
    let h = view(&mut env, &["--local"]);
    assert!(h.reachable && h.usage_pending == 0, "{h:?}");
    let by_id = |id: &str| {
        h.sessions
            .iter()
            .find(|s| s.session_id == id)
            .unwrap_or_else(|| panic!("no session {id} in {:?}", h.sessions))
    };
    let (w, l, old, sub) = (
        by_id("sess-w"),
        by_id("sess-l"),
        by_id("old"),
        by_id("agent-s1"),
    );
    assert_eq!(
        (w.agent.as_str(), w.state),
        ("worker", SessionState::Running)
    );
    assert_eq!(
        (l.agent.as_str(), l.state, l.stale),
        ("", SessionState::Running, false)
    );
    assert_eq!(
        (old.state, old.stale, old.title.as_str()),
        (SessionState::Dormant, true, "Old work")
    );
    assert_eq!(sub.parent_session, "old");

    // A call written twice counts once, with its newest counts; the context
    // is the last call's prompt.
    let u = old.usage.as_ref().expect("old's usage");
    assert_eq!(
        (
            u.tokens.calls,
            u.tokens.input,
            u.tokens.output,
            u.tokens.cache_read,
            u.context_tokens
        ),
        (2, 30, 10, 2000, 1020)
    );
    assert_eq!(old.model, "claude-test");
    let all = old.usage_with_subagents.expect("old with its subagent");
    assert_eq!((all.calls, all.input, all.output), (3, 130, 60));
    assert!(l.usage_with_subagents.is_none());

    // The counts are cached, and a transcript that grew is read from where
    // the count stopped.
    assert_eq!(env.store().session_usage().unwrap().len(), 4);
    let mut body = std::fs::read_to_string(&old.path).unwrap();
    body += &assistant("m3", "old", 1, 1);
    write_test_file(&old.path, &body);
    let h = view(&mut env, &["--local"]);
    let old = h.sessions.iter().find(|s| s.session_id == "old").unwrap();
    assert_eq!(old.usage.as_ref().unwrap().tokens.calls, 3);

    assert_eq!(h.data.transcripts["claude"].count, 4);
    assert!(h.data.tables.contains_key("agents") && h.data.db_bytes > 0);
    assert!(
        h.agents.iter().any(|a| a.name == "worker"),
        "{:?}",
        h.agents
    );

    // Verify session states and token counts in structured view.
    let h2 = view(&mut env, &["--local"]);
    assert_eq!(h2.sessions.len(), 4);
    assert_eq!(h2.sessions.iter().filter(|s| s.stale).count(), 1);
    let total_calls: i64 = h2
        .sessions
        .iter()
        .filter_map(|s| s.usage.as_ref())
        .map(|u| u.tokens.calls)
        .sum();
    assert_eq!(total_calls, 4);
}

#[test]
fn test_manage_view_reads_llm_exps_usage_snapshot() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();
    // No snapshot: no limits.
    assert_eq!(view(&mut env, &["--local"]).llm_usage, None);

    let path = format!("{home}/.cache/llm-exp/usage-snapshot.json");
    std::fs::create_dir_all(format!("{home}/.cache/llm-exp")).unwrap();
    write_test_file(
        &path,
        r#"{"captured_at": "2026-03-04T12:32:54-06:00",
            "claude": {"plan": "max", "session": {"pct": 7, "reset_at": "2026-03-04T23:00:00Z"},
                       "week_all": {"pct": 22}, "week_model": {"pct": 12}, "model_name": "Fable"}}"#,
    );
    let u = view(&mut env, &["--local"])
        .llm_usage
        .expect("the snapshot");
    assert_eq!((u.path.as_str(), u.error.as_str()), (path.as_str(), ""));
    let c = u.claude.as_ref().expect("claude's limits");
    assert_eq!(
        (c.session.pct, c.session.reset_at.as_str()),
        (7, "2026-03-04T23:00:00Z")
    );
    assert!(
        u.summary()
            .contains("claude max: session 7%, week 22%, week fable 12%"),
        "{}",
        u.summary()
    );

    // A file that isn't a snapshot is shown with why.
    write_test_file(&path, "not json");
    let u = view(&mut env, &["--local"])
        .llm_usage
        .expect("the file, with its error");
    assert!(
        u.error.starts_with("not an llm-exp usage snapshot"),
        "{u:?}"
    );
}

#[test]
fn test_manage_untrack_and_track() {
    crate::require_termd!();
    let mut env = setup();

    // A running session is refused unless forced; an unknown one is an error.
    let (_, res) = dispatch_manage(&mut env, &["manage", "untrack", "sess-l"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.contains("claude:sess-l is running") && err.contains("--force"),
        "{err}"
    );
    let (_, res) = dispatch_manage(&mut env, &["manage", "untrack", "nope"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("no session nope"));
    let (_, res) = dispatch_manage(&mut env, &["manage", "untrack"]);
    assert!(res.is_err());

    // By what they are: --dry-run changes nothing, and the running ones stay.
    let pick = [
        "manage",
        "untrack",
        "--older-than",
        "30d",
        "--state",
        "dormant,ended",
    ];
    let mut dry = pick.to_vec();
    dry.push("--dry-run");
    let out = run(&mut env, &dry);
    assert!(
        out.contains("Would untrack 2 sessions") && out.contains("claude:old"),
        "{out}"
    );
    assert!(env.store().untracked_sessions().unwrap().is_empty());
    let out = run(&mut env, &pick);
    assert!(out.contains("Untracked 2 sessions"), "{out}");

    // The session and its subagent are out of the view, unless asked for.
    let h = view(&mut env, &["--local"]);
    assert_eq!(h.sessions.len(), 2, "{:?}", h.sessions);
    assert_eq!(h.data.untracked, 2);
    let h = view(&mut env, &["--local", "--untracked"]);
    assert_eq!(h.sessions.iter().filter(|s| s.untracked).count(), 2);
    assert!(
        std::path::Path::new(
            &h.sessions
                .iter()
                .find(|s| s.session_id == "old")
                .unwrap()
                .path
        )
        .exists()
    );
    assert!(run(&mut env, &pick).contains("No sessions to untrack"));

    let (_, res) = dispatch_manage(&mut env, &["manage", "track"]);
    assert!(res.is_err());
    assert!(run(&mut env, &["manage", "track", "claude:old"]).contains("Tracking 1 session again"));
    assert!(run(&mut env, &["manage", "track", "--all"]).contains("Tracking 1 session again"));
    assert_eq!(view(&mut env, &["--local"]).sessions.len(), 4);

    // By name, a session takes its subagents along.
    assert!(run(&mut env, &["manage", "untrack", "ol"]).contains("Untracked 2 sessions"));
    assert!(
        run(&mut env, &["manage", "untrack", "sess-l", "--force"]).contains("Untracked 1 session")
    );
}

#[test]
fn test_manage_backup_and_prune() {
    crate::require_termd!();
    let mut env = setup();
    let old = Time::parse_rfc3339("2026-01-01T00:00:00Z").unwrap();
    for _ in 0..3 {
        let mut r = CommandRecord {
            started_at: old,
            args: vec!["list".to_string()],
            ..CommandRecord::default()
        };
        env.store().log_command(&mut r).unwrap();
    }
    let logs = env.cfg.log_dir.clone();
    write_test_file(&format!("{logs}/departed.log"), "old output");
    write_test_file(&format!("{logs}/worker.log"), "the worker's");

    let out = run(&mut env, &["manage", "backup"]);
    assert!(
        out.starts_with("Backed up to ") && out.contains("/backups/rmuxai-"),
        "{out}"
    );
    assert_eq!(view(&mut env, &["--local"]).data.backups.len(), 1);

    let (_, res) = dispatch_manage(&mut env, &["manage", "prune"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--older-than"));

    let out = run(
        &mut env,
        &["manage", "prune", "--older-than", "30d", "--dry-run"],
    );
    assert!(
        out.contains("command_log      3") && out.contains("Would delete "),
        "{out}"
    );
    assert_eq!(
        view(&mut env, &["--local"]).data.backups.len(),
        1,
        "a dry run backs nothing up"
    );

    // The departed agent's log is new, so --logs leaves it; a cutoff in the
    // future takes it, and never the recorded worker's.
    let out = run(
        &mut env,
        &["manage", "prune", "--older-than", "30d", "--logs"],
    );
    assert!(
        out.contains("Backed up to ")
            && out.contains("command_log      3")
            && out.contains("Deleted "),
        "{out}"
    );
    assert!(!out.contains("log file"), "{out}");
    let h = view(&mut env, &["--local"]);
    assert_eq!((h.data.backups.len(), h.data.departed_logs), (2, 1));
    let out = run(
        &mut env,
        &[
            "manage",
            "prune",
            "--older-than",
            "2999-01-01",
            "--logs",
            "--no-backup",
        ],
    );
    assert!(out.contains("1 log file of departed agents"), "{out}");
    assert!(!std::path::Path::new(&format!("{logs}/departed.log")).exists());
    assert!(std::path::Path::new(&format!("{logs}/worker.log")).exists());

    // --keep deletes only this command's older backups.
    let dir = format!("{}/backups", env.ctx.data_dir());
    write_test_file(
        &format!("{dir}/rmuxai-before-rust-20261120.db"),
        "kept by hand",
    );
    let out = run(&mut env, &["manage", "backup", "--keep", "1"]);
    assert!(out.contains("Deleted 2 older backups"), "{out}");
    assert!(std::path::Path::new(&format!("{dir}/rmuxai-before-rust-20261120.db")).exists());
}

#[test]
fn test_manage_view_of_another_host() {
    crate::require_termd!();
    let mut env = setup();
    if env.serve_as_h1().is_none() {
        return;
    }
    let h = view(&mut env, &["--host", "h1", "--sessions", "1"]);
    assert_eq!((h.host.as_str(), h.reachable), ("h1", true));
    assert_eq!(
        h.sessions.len(),
        1,
        "the newest session only: {:?}",
        h.sessions
    );
    assert_eq!(
        env.store()
            .list_commands(&Default::default())
            .unwrap()
            .len(),
        0,
        "serving a view logs no command"
    );
    // Two older groups: the worker's or the person's, and `old` with its subagent.
    assert_eq!(h.sessions_omitted, 2);
}

/// A host that doesn't serve manage is an error naming the op.
#[test]
fn test_manage_view_of_a_host_without_the_op() {
    crate::require_termd!();
    let mut env = setup();
    if env.serve_as_h1_with(&[agent_bus::OP_FLEET]).is_none() {
        return;
    }
    let (_, res) = dispatch_manage(&mut env, &["manage", "view", "--host", "h1"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("manage"), "{err}");
}

#[test]
fn test_agent_row_round_trip_and_live_manage_view() {
    crate::require_termd!();
    // 1. Pure fixture round-trip: every wall-relevant field of AgentRow.
    let row = agent_manage::AgentRow {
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
        since: "2026-12-04T10:01:02.25Z".into(),
        status_at: "2026-12-04T10:01:02.25Z".into(),
        created_at: "2026-12-04T09:00:00Z".into(),
        ended_at: String::new(),
        held: 0,
        session_id: "5f0c1234-1111-2222-3333-444455556666".into(),
        transcript: "/home/user/.claude/projects/-home-user-dev-app/5f0c1234.jsonl".into(),
        harness: "claude".into(),
        transcript_size: 48_211,
        transcript_mtime: "2026-12-04T10:01:02.5Z".into(),
        cwd: "/home/user/dev/app".into(),
        flags: Vec::new(),
        live: true,
        attached: Some(true),
        resumable: false,
        restart_state: String::new(),
        restart_gen: 0,
        restart_error: String::new(),
        practice_ver: 0,
        practice_stale: false,
    };
    let wire = serde_json::to_string(&row).unwrap();
    let decoded: agent_manage::AgentRow = serde_json::from_str(&wire).unwrap();
    assert_eq!(decoded, row);

    // 2. Live store check: `agent manage view --local --only agents --json`
    // populates all agent fields, transcript metadata, and message backlog.
    let (mut env, home) = setup_sessions();
    let transcript = format!("{home}/.gemini/antigravity-cli/brain/sess-a/transcript.jsonl");
    std::fs::create_dir_all(format!("{home}/.gemini/antigravity-cli/brain/sess-a")).unwrap();
    write_test_file(&transcript, "{\"type\":\"prompt\",\"text\":\"hi\"}\n");
    env.create_live_agent(&agent_store::Agent {
        name: "helper".into(),
        session_name: "agent-helper".into(),
        backend: "agy".into(),
        spawned_by: "worker".into(),
        cwd: "/home/user/dev/app".into(),
        created_at: Time::date_utc(2026, 12, 4, 9, 0, 0, 0),
        ..Default::default()
    });
    env.service()
        .report(
            "helper",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_WAITING,
                event: "PermissionRequest".into(),
                detail: "permission: Bash: echo hi".into(),
                tool: "Bash".into(),
                tool_input: r#"{"command":"echo hi"}"#.into(),
                session_id: "sess-a".into(),
                transcript: transcript.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    // Record a message event so HostView.messages carries the backlog too.
    let mut evs = vec![agent_store::AgentEvent {
        at: Time::now(),
        kind: agent_store::AGENT_MESSAGE.into(),
        agent: "helper".into(),
        status: agent_bus::MESSAGE_HELD.into(),
        detail: "run the tests".into(),
        message_id: 7,
        sender: "lead@hub".into(),
        via: agent_bus::VIA_BUS.into(),
        origin: "hub".into(),
        ..Default::default()
    }];
    env.store().record_agent_events(&mut evs).unwrap();

    let h = view(&mut env, &["--local", "--only", "agents"]);
    let row_w = h.agents.iter().find(|a| a.name == "helper").unwrap();

    assert_eq!(row_w.name, "helper");
    assert_eq!(row_w.parent, "worker");
    assert_eq!(row_w.backend, "agy");
    assert_eq!(row_w.session, "agent-helper");
    assert!(!row_w.namespace.is_empty());
    assert_eq!(row_w.cwd, "/home/user/dev/app");
    assert!(row_w.live);
    assert_eq!(row_w.attached, Some(true));
    assert_eq!(row_w.status, "waiting");
    assert_eq!(row_w.session_id, "sess-a");
    assert_eq!(row_w.transcript, transcript);
    assert_eq!(row_w.harness, "agy");
    assert!(row_w.transcript_size > 0);
    assert!(!row_w.transcript_mtime.is_empty());
    assert_eq!(row_w.tool, "Bash");
    assert_eq!(row_w.tool_input, r#"{"command":"echo hi"}"#);
    assert_eq!(row_w.event, "PermissionRequest");
    assert!(!row_w.status_at.is_empty());
    assert!(!row_w.created_at.is_empty());

    assert_eq!(h.messages.len(), 1);
    assert_eq!(h.messages[0].from, "lead@hub");
    assert!(h.messages[0].to.starts_with("helper@"));
    assert_eq!(h.messages[0].state, agent_bus::MESSAGE_HELD);
    assert_eq!(h.messages[0].preview, "run the tests");
}

#[test]
fn test_manage_view_each_slice_alone_and_older_peer() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();
    // Seed a friction report, command history, message backlog, and llm-exp usage snapshot so
    // every single slice has observable non-empty data.
    env.store()
        .create_task_item(
            "local",
            &agent_store::task_items::NewTaskItem {
                title: "slice test friction".into(),
                body: "Kind: bug".into(),
                source: "rmuxai".into(),
                created_by: "worker@local".into(),
                kind: "report".into(),
                origin_host: "local".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let mut cmd = CommandRecord {
        started_at: Time::now(),
        args: vec!["list".into()],
        ..Default::default()
    };
    env.store().log_command(&mut cmd).unwrap();
    let mut evs = vec![agent_store::AgentEvent {
        at: Time::now(),
        kind: agent_store::AGENT_MESSAGE.into(),
        agent: "worker".into(),
        status: agent_bus::MESSAGE_TYPED.into(),
        detail: "hello".into(),
        message_id: 1,
        sender: "person@local".into(),
        via: agent_bus::VIA_LOCAL.into(),
        origin: "local".into(),
        ..Default::default()
    }];
    env.store().record_agent_events(&mut evs).unwrap();
    let usage_path = format!("{home}/.cache/llm-exp/usage-snapshot.json");
    std::fs::create_dir_all(format!("{home}/.cache/llm-exp")).unwrap();
    write_test_file(
        &usage_path,
        r#"{"captured_at":"2026-12-04T12:00:00Z","claude":{"plan":"max","session":{"pct":10}}}"#,
    );

    // Invalid --only fails cleanly.
    let (_, res) = dispatch_manage(&mut env, &["manage", "view", "--local", "--only", "bogus"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("unknown slice"));

    // 1. agents alone
    let h = view(&mut env, &["--local", "--only", "agents"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Agents]);
    assert!(!h.agents.is_empty() && !h.messages.is_empty());
    assert!(h.sessions.is_empty() && h.friction.is_empty() && h.history.is_empty());
    assert_eq!(h.data.db_bytes, 0);
    assert!(h.llm_usage.is_none());

    // 2. sessions alone
    let h = view(&mut env, &["--local", "--only", "sessions"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Sessions]);
    assert!(!h.sessions.is_empty());
    assert!(h.agents.is_empty() && h.messages.is_empty());
    assert!(h.friction.is_empty() && h.history.is_empty() && h.llm_usage.is_none());
    assert_eq!(h.data.db_bytes, 0);

    // 3. friction alone
    let h = view(&mut env, &["--local", "--only", "friction"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Friction]);
    assert_eq!(h.friction.len(), 1);
    assert!(h.agents.is_empty() && h.sessions.is_empty() && h.history.is_empty());
    assert_eq!(h.data.db_bytes, 0);
    assert!(h.llm_usage.is_none());

    // 4. history alone
    let h = view(&mut env, &["--local", "--only", "history"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::History]);
    assert!(!h.history.is_empty());
    assert!(h.agents.is_empty() && h.sessions.is_empty() && h.friction.is_empty());
    assert_eq!(h.data.db_bytes, 0);
    assert!(h.llm_usage.is_none());

    // 5. data alone (includes transcript footprint without loading SessionRows)
    let h = view(&mut env, &["--local", "--only", "data"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Data]);
    assert!(h.data.db_bytes > 0 && h.data.transcripts.contains_key("claude"));
    assert!(h.agents.is_empty() && h.sessions.is_empty() && h.friction.is_empty());
    assert!(h.history.is_empty() && h.llm_usage.is_none());

    // 6. usage alone
    let h = view(&mut env, &["--local", "--only", "usage"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Usage]);
    assert!(h.llm_usage.is_some());
    assert!(h.agents.is_empty() && h.sessions.is_empty() && h.friction.is_empty());
    assert!(h.history.is_empty() && h.data.db_bytes == 0);

    // Combined slices include only requested slices.
    let h_comb = view(&mut env, &["--local", "--only", "agents,friction"]);
    assert!(!h_comb.agents.is_empty() && !h_comb.friction.is_empty());
    assert!(h_comb.sessions.is_empty() && h_comb.data.db_bytes == 0 && h_comb.llm_usage.is_none());

    // Older peer without slice support: serve a handler that ignores `req.only` and
    // returns a full HostView with `slices: []` (plus a spoofed message from another host).
    let share = env.ctx.share().unwrap();
    let svc = std::sync::Arc::clone(env.service());
    let old_handler = std::sync::Arc::new(agent_service::new_rpc_handler_with(
        svc,
        agent_service::RpcExtras {
            manage: Some(Box::new(move |_c, mut req| {
                // Simulate an older peer that ignores `only` and returns every slice.
                req.only.clear();
                let mut hv = crate::cli::manage::local_host(&share.quiet_ctx(), &req)?;
                hv.slices.clear();
                // Rewrite valid message to h1 and inject one spoofed message from another host.
                hv.messages = vec![
                    agent_manage::MessageLine {
                        id: 1,
                        msg: "h1:1".into(),
                        from: "person@h1".into(),
                        to: "worker@h1".into(),
                        state: "typed".into(),
                        ..Default::default()
                    },
                    agent_manage::MessageLine {
                        id: 2,
                        msg: "other:9".into(),
                        from: "spoof@other".into(),
                        to: "worker@other".into(),
                        state: "typed".into(),
                        ..Default::default()
                    },
                ];
                Ok(hv)
            })),
            ..Default::default()
        },
    ));
    if env
        .serve_handler("h1", old_handler, agent_bus::DEFAULT_REMOTE_OPS)
        .is_none()
    {
        return;
    }

    // Direct RPC sees the older peer's full reply (slices empty) with spoofed messages dropped.
    let nc = env.ctx.bus_connect().unwrap();
    let rpc = agent_bus::RpcClient::new(nc.clone(), Duration::ZERO);
    let raw = rpc
        .manage(
            &agent_bus::Context::background(),
            "h1",
            &agent_manage::Request {
                only: vec![agent_manage::Slice::Agents],
                ..Default::default()
            },
        )
        .unwrap();
    nc.close();
    assert!(raw.slices.is_empty(), "older peer omits slices");
    assert!(!raw.sessions.is_empty(), "older peer ignored only");
    assert_eq!(
        raw.messages.len(),
        1,
        "spoofed message dropped: {:?}",
        raw.messages
    );
    assert_eq!(raw.messages[0].msg, "h1:1");

    // `agent manage view --host h1 --only agents --json` trims the older peer's reply cleanly.
    let h = view(&mut env, &["--host", "h1", "--only", "agents"]);
    assert_eq!(h.slices, vec![agent_manage::Slice::Agents]);
    assert!(!h.agents.is_empty() && h.messages.len() == 1);
    assert!(h.sessions.is_empty() && h.friction.is_empty() && h.history.is_empty());
    assert_eq!(h.data.db_bytes, 0);
    assert!(h.llm_usage.is_none());
}

#[test]
fn test_manage_view_redacts_and_caps_tool_input() {
    crate::require_termd!();
    let (mut env, _home) = setup_sessions();
    env.create_live_agent(&agent_store::Agent {
        name: "helper".into(),
        session_name: "agent-helper".into(),
        backend: "agy".into(),
        cwd: "/home/user/dev/app".into(),
        ..Default::default()
    });

    // Secret in a waiting prompt's tool_input is redacted in manage view.
    let secret = "sk-ant-secret-token-9876543210abcdef";
    env.service()
        .report(
            "helper",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_WAITING,
                event: "PermissionRequest".into(),
                detail: "permission: Bash".into(),
                tool: "Bash".into(),
                tool_input: format!(
                    r#"{{"command":"curl -H 'Authorization: Bearer {secret}' https://example.com"}}"#
                ),
                ..Default::default()
            },
        )
        .unwrap();
    let h = view(&mut env, &["--local", "--only", "agents"]);
    let row = h.agents.iter().find(|a| a.name == "helper").unwrap();
    assert_eq!(row.status, "waiting");
    assert!(
        !row.tool_input.contains(secret),
        "secret leaked into manage view tool_input: {}",
        row.tool_input
    );
    assert!(
        row.tool_input.contains("[redacted:"),
        "expected redaction marker in tool_input: {}",
        row.tool_input
    );

    // Oversized tool_input (>4 KB) is capped at 4096 bytes with a truncation marker.
    let huge = format!(r#"{{"content":"{}"}}"#, "x".repeat(8192));
    env.service()
        .report(
            "helper",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_WAITING,
                event: "PermissionRequest".into(),
                detail: "permission: Write".into(),
                tool: "Write".into(),
                tool_input: huge,
                ..Default::default()
            },
        )
        .unwrap();
    let h = view(&mut env, &["--local", "--only", "agents"]);
    let row = h.agents.iter().find(|a| a.name == "helper").unwrap();
    assert!(
        row.tool_input.len() <= 4096,
        "tool_input exceeded 4096 bytes: {}",
        row.tool_input.len()
    );
    assert!(
        row.tool_input.ends_with("… [truncated]"),
        "expected truncation marker: {}",
        &row.tool_input[row.tool_input.len().saturating_sub(40)..]
    );
}

#[test]
fn test_manage_view_fetches_tasks_via_tasks_op() {
    crate::require_termd!();
    // 1. Local task-store host (hub): settings grant local store role even without a bus.
    let mut hub = TestEnv::with_termd();
    hub.change_cfg(|c| c.host = "hub".into());
    hub.ctx.set_caller_chain(|| Ok(Vec::new()));
    hub.no_bus();
    std::fs::create_dir_all(hub.ctx.cfg().bus_dir()).unwrap();
    crate::cli::bus_identity::save_bus_settings(
        &hub.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: "127.0.0.1:7422".into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();

    run(
        &mut hub,
        &[
            "task",
            "create",
            "Wire tasks in shared model",
            "--source",
            "rmuxai",
            "--priority",
            "1",
        ],
    );

    // --only tasks fetches only tasks and skips per-host scans.
    let raw = run(&mut hub, &["manage", "view", "--only", "tasks", "--json"]);
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.hosts.is_empty(), "fleet-only slice should skip host scan");
    assert_eq!(v.tasks_host, "hub");
    assert!(v.tasks_error.is_empty(), "{}", v.tasks_error);
    assert_eq!(v.tasks.len(), 1);
    assert_eq!(v.tasks[0].id, "hub-t1");
    assert_eq!(v.tasks[0].source, "rmuxai");
    assert_eq!(v.tasks[0].priority, 1);

    // --only agents skips the task store completely.
    let raw = run(
        &mut hub,
        &["manage", "view", "--local", "--only", "agents", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert_eq!(v.hosts.len(), 1);
    assert!(v.tasks_host.is_empty() && v.tasks.is_empty());

    // 2. Remote leaf host over TestBus via 1c serves/tasks discovery + OP_TASKS.
    let bus = crate::require_bus!(crate::cli::testenv::TestBus::start());
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    let hub_conn = agent_bus::connect_local(&bus_dir, &bus_host).unwrap();
    let hub_handler = std::sync::Arc::new(agent_service::new_rpc_handler(std::sync::Arc::clone(
        hub.service(),
    )));
    let _srv =
        agent_bus::serve_rpc(&hub_conn, &bus_host, hub_handler, &[agent_bus::OP_TASKS]).unwrap();
    let _serves = hub_conn
        .declare_alive(&agent_bus::subject_serves(&bus_host, agent_bus::OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();

    let mut leaf = TestEnv::with_termd();
    leaf.change_cfg(|c| c.host = "laptop".into());
    leaf.ctx.set_caller_chain(|| Ok(Vec::new()));
    let dir_cl = bus_dir.clone();
    let bus_host_cl = bus_host.clone();
    leaf.ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir_cl, &bus_host_cl));

    let raw = run(&mut leaf, &["manage", "view", "--only", "tasks", "--json"]);
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.hosts.is_empty());
    assert_eq!(v.tasks_host, bus_host);
    assert!(v.tasks_error.is_empty(), "{}", v.tasks_error);
    assert_eq!(v.tasks.len(), 1);
    assert_eq!(v.tasks[0].id, "hub-t1");

    // 3. Leaf with no bus sets tasks_error without failing manage view.
    leaf.no_bus();
    let raw = run(&mut leaf, &["manage", "view", "--only", "tasks", "--json"]);
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.tasks_host.is_empty());
    assert!(
        !v.tasks_error.is_empty(),
        "expected tasks_error when no task store is reachable"
    );

    // 4. --host with fleet slices is refused loudly rather than returning an empty view.
    for only in ["tasks", "agents,tasks"] {
        let (_, res) = dispatch_manage(
            &mut leaf,
            &["manage", "view", "--host", "hub", "--only", only],
        );
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.contains("fleet slices") && err.contains("--host"),
            "expected refusal for --host + --only {only}, got: {err}"
        );
    }

    // 5. --local --only tasks reuses the single local_holds_task_store routing decision
    // (running bus beats saved settings.json when the two disagree).
    let mut local_bus_env = TestEnv::with_termd();
    local_bus_env.change_cfg(|c| c.host = bus_host.clone());
    local_bus_env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let saved_settings = crate::cli::bus_identity::BusSettings {
        listen: ":7447".into(),
        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
        task_store: Some(true),
        non_agent_namespaces: None,
        ..Default::default()
    };
    std::fs::create_dir_all(local_bus_env.ctx.cfg().bus_dir()).unwrap();
    crate::cli::bus_identity::save_bus_settings(&local_bus_env.ctx, &saved_settings).unwrap();
    // Answer local bus info with task_store: false (disagrees with saved settings.json).
    let info_bytes = serde_json::to_vec(&crate::cli::bus::BusInfo {
        host: bus_host.clone(),
        client_url: String::new(),
        leaf_addr: String::new(),
        linked_peers: 0,
        trusted: Vec::new(),
        remote_ops: saved_settings.remote_ops.clone(),
        listen: ":7447".into(),
        task_store: false,
        task_store_setting: Some(false),
        non_agent_namespaces: true,
        non_agent_namespaces_setting: None,
        install_watcher_status: String::new(),
        ..Default::default()
    })
    .unwrap();
    let _bus_info_sub = hub_conn
        .serve(&agent_bus::subject_local(&bus_host, "bus"), move |m| {
            let _ = m.respond(info_bytes.clone());
        })
        .unwrap();
    hub_conn.flush().unwrap();
    let dir_cl2 = bus_dir.clone();
    let bus_host_cl2 = bus_host.clone();
    local_bus_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir_cl2, &bus_host_cl2));

    let raw = run(
        &mut local_bus_env,
        &["manage", "view", "--local", "--only", "tasks", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(
        v.tasks_error.contains("does not hold the task store"),
        "running bus task_store=false must override saved settings: {v:?}"
    );
}

#[test]
fn test_task_wire_parity() {
    let now = agent_bus::Time::date_utc(2026, 12, 4, 15, 0, 0, 0);
    let task_item = agent_bus::TaskItem {
        id: "hub-t17".into(),
        title: "Shared model tasks".into(),
        body: "Wire View and Model".into(),
        state: agent_bus::TaskState::Blocked,
        prev_state: Some(agent_bus::TaskState::Active),
        blocked_reason: "waiting on review".into(),
        parent_id: "hub-t1".into(),
        source: "rmuxai".into(),
        target_hosts: vec!["hub".into(), "laptop".into()],
        installed_hosts: vec!["hub".into()],
        owner: "worker@hub".into(),
        claim_host: "hub".into(),
        claim_agent: "worker".into(),
        assigned_by: "lead@hub".into(),
        claimed_at: now,
        priority: 1,
        created_by: "lead@hub".into(),
        created_at: now,
        updated_at: now,
        closed_at: agent_bus::Time::zero(),
        version: 4,
        kind: agent_bus::TaskKind::Report,
        resolution: "fixed in abcdef1".into(),
        outcome: Some(agent_bus::TaskOutcome::Commit),
        check_rev: "abcdef1234567890".into(),
        landed_rev: "1234567890abcdef".into(),
        origin_host: "laptop".into(),
        ..Default::default()
    };
    let td = agent_bus::TaskDetail {
        item: task_item.clone(),
        refs: vec![agent_bus::TaskRef {
            id: 3,
            item_id: "hub-t17".into(),
            source: "rmuxai".into(),
            line: "task-model2".into(),
            revision: "1234567".into(),
            subject: "add tasks".into(),
            verified_on: "hub".into(),
            verified_at: now,
            published: true,
            source_url: "github.com/org/rmuxai".into(),
            is_head: true,
        }],
        deps: vec![agent_bus::TaskDep {
            item_id: "hub-t17".into(),
            depends_on: "hub-t6".into(),
            created_at: now,
        }],
        children: vec![],
        notes: vec![agent_bus::TaskNote {
            id: 9,
            item_id: "hub-t17".into(),
            kind: agent_bus::TaskNoteKind::Note,
            author: "worker@hub".into(),
            body: "working".into(),
            meta: Default::default(),
            created_at: now,
        }],
        installs: vec![agent_bus::TaskInstall {
            item_id: "hub-t17".into(),
            host: "hub".into(),
            build_revision: "1234567".into(),
            installed_at: now,
            source: agent_bus::TaskInstallSource::FleetBuild,
        }],
        artifacts: vec![agent_bus::TaskArtifact {
            id: 2,
            item_id: "hub-t17".into(),
            kind: agent_bus::TaskArtifactKind::Agent,
            host: "hub".into(),
            ref_value: "worker@hub".into(),
            created_by: "lead@hub".into(),
            created_at: now,
            cleaned_at: agent_bus::Time::zero(),
        }],
        registered_check: Some(agent_bus::TaskRegisteredCheck {
            name: "rmuxai-check".into(),
            sha256: "abc".into(),
        }),
        registered_source_dir: "/srv/rmuxai".into(),
        install_skips: std::collections::BTreeMap::from([(
            "laptop".into(),
            "local changes on running build".into(),
        )]),
    };

    let m_td: agent_manage::TaskDetail =
        serde_json::from_str(&serde_json::to_string(&td).unwrap()).unwrap();
    assert_eq!(m_td.item.id, "hub-t17");
    assert_eq!(m_td.item.state, "blocked");
    assert_eq!(m_td.item.prev_state, "active");
    assert_eq!(m_td.item.source, "rmuxai");
    assert_eq!(m_td.item.installed_hosts, vec!["hub"]);
    assert_eq!(m_td.item.owner, "worker@hub");
    assert_eq!(m_td.item.version, 4);
    assert_eq!(m_td.item.kind, "report");
    assert_eq!(m_td.item.resolution, "fixed in abcdef1");
    assert_eq!(m_td.item.outcome, "commit");
    assert_eq!(m_td.item.check_rev, "abcdef1234567890");
    assert_eq!(m_td.item.landed_rev, "1234567890abcdef");
    assert_eq!(m_td.item.origin_host, "laptop");
    assert_eq!(m_td.refs.len(), 1);
    assert_eq!(m_td.refs[0].line, "task-model2");
    assert_eq!(m_td.deps.len(), 1);
    assert_eq!(m_td.deps[0].depends_on, "hub-t6");
    assert_eq!(m_td.notes.len(), 1);
    assert_eq!(m_td.installs.len(), 1);
    assert_eq!(m_td.artifacts.len(), 1);
    assert_eq!(m_td.registered_check.as_ref().unwrap().name, "rmuxai-check");
    assert_eq!(m_td.registered_source_dir, "/srv/rmuxai");
    assert_eq!(
        m_td.install_skips.get("laptop").map(String::as_str),
        Some("local changes on running build")
    );
}

#[test]
fn test_manage_view_departed_and_recorded_ended_round_trip_and_older_peer() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();

    // 1. Recorded-ended agent (live: true, status: "ended", end_reason: "quit", attached: Some(false), resumable: true).
    let rec_transcript = format!(
        "{home}/.claude/projects/-home-user-dev/11111111-2222-3333-4444-555555555555.jsonl"
    );
    std::fs::create_dir_all(format!("{home}/.claude/projects/-home-user-dev")).unwrap();
    write_test_file(
        &rec_transcript,
        "{\"type\":\"assistant\",\"sessionId\":\"11111111-2222-3333-4444-555555555555\",\"message\":{\"role\":\"assistant\",\"model\":\"claude-opus-5-5\",\"content\":[]}}\n",
    );
    env.store()
        .create_agent(&agent_store::Agent {
            name: "ended-rec".into(),
            session_name: "agent-ended-rec".into(),
            backend: "claude".into(),
            spawned_by: "worker".into(),
            cwd: "/home/user/dev".into(),
            created_at: Time::date_utc(2026, 12, 4, 8, 0, 0, 0),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "ended-rec",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_ENDED,
                end_reason: agent_backend::EndReason::from("quit"),
                event: "SessionEnd".into(),
                session_id: "11111111-2222-3333-4444-555555555555".into(),
                transcript: rec_transcript.clone(),
                ..Default::default()
            },
        )
        .unwrap();

    // 2. Departed (cleaned up) agent (live: false, ended_at set, attached: Some(false), resumable: false).
    let dep_transcript = format!(
        "{home}/.gemini/antigravity-cli/brain/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/transcript.jsonl"
    );
    std::fs::create_dir_all(format!(
        "{home}/.gemini/antigravity-cli/brain/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    ))
    .unwrap();
    write_test_file(&dep_transcript, "{\"type\":\"prompt\",\"text\":\"bye\"}\n");
    env.store()
        .create_agent(&agent_store::Agent {
            name: "gone".into(),
            session_name: "agent-gone".into(),
            backend: "agy".into(),
            spawned_by: "worker".into(),
            cwd: "/home/user/dev/gone".into(),
            created_at: Time::date_utc(2026, 12, 4, 7, 0, 0, 0),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "gone",
            agent_service::StatusReport {
                status: agent_service::AGENT_STATUS_IDLE,
                event: "Stop".into(),
                session_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".into(),
                transcript: dep_transcript.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    env.service().cleanup("gone").unwrap();

    // 3. Reborn agent: cleaned up once, then spawned again -> must appear live ONLY, not duplicated as departed.
    env.store()
        .create_agent(&agent_store::Agent {
            name: "reborn".into(),
            session_name: "agent-reborn".into(),
            backend: "agy".into(),
            cwd: "/home/user/dev/reborn".into(),
            created_at: Time::date_utc(2026, 12, 4, 6, 0, 0, 0),
            ..Default::default()
        })
        .unwrap();
    env.service().cleanup("reborn").unwrap();
    env.create_live_agent(&agent_store::Agent {
        name: "reborn".into(),
        session_name: "agent-reborn".into(),
        backend: "agy".into(),
        cwd: "/home/user/dev/reborn".into(),
        created_at: Time::date_utc(2026, 12, 4, 9, 0, 0, 0),
        ..Default::default()
    });

    // Without --departed: recorded-ended is present (live: true), departed is omitted.
    let without = view(&mut env, &["--local", "--only", "agents"]);
    assert!(
        without.agents.iter().all(|a| a.live),
        "{:?}",
        without.agents
    );
    assert!(without.agents.iter().any(|a| a.name == "ended-rec"));
    assert!(!without.agents.iter().any(|a| a.name == "gone"));

    // With --departed: returns recorded-ended (live: true) and departed (live: false) cleanly.
    let with_dep = view(&mut env, &["--local", "--only", "agents", "--departed"]);
    let row_rec = with_dep
        .agents
        .iter()
        .find(|a| a.name == "ended-rec")
        .unwrap();
    let row_gone = with_dep.agents.iter().find(|a| a.name == "gone").unwrap();
    let reborn_rows: Vec<_> = with_dep
        .agents
        .iter()
        .filter(|a| a.name == "reborn")
        .collect();
    assert_eq!(
        reborn_rows.len(),
        1,
        "reborn must not duplicate as departed: {reborn_rows:?}"
    );
    assert!(reborn_rows[0].live);

    // Recorded-ended agent: live == true, status == ended, ended_at empty, resumable == true.
    assert!(row_rec.live);
    assert_eq!(row_rec.status, "ended");
    assert_eq!(row_rec.end_reason, "quit");
    assert_eq!(row_rec.ended_at, "");
    assert_eq!(row_rec.attached, Some(false));
    assert!(row_rec.resumable);
    assert_eq!(row_rec.backend, "claude");
    assert_eq!(row_rec.model, "claude-opus-5-5");
    assert_eq!(row_rec.session, "agent-ended-rec");
    assert!(!row_rec.namespace.is_empty());
    assert_eq!(row_rec.harness, "claude");
    assert!(row_rec.transcript_size > 0);
    assert!(!row_rec.created_at.is_empty());

    // Departed agent: live == false, ended_at set, resumable == false, attached == Some(false).
    assert!(!row_gone.live);
    assert_eq!(row_gone.status, "ended");
    assert_eq!(row_gone.end_reason, "closed");
    assert!(!row_gone.ended_at.is_empty());
    assert_eq!(row_gone.attached, Some(false));
    assert!(!row_gone.resumable);
    assert_eq!(row_gone.backend, "agy");
    assert_eq!(row_gone.session, "agent-gone");
    assert!(!row_gone.namespace.is_empty());
    assert_eq!(row_gone.harness, "agy");
    assert!(row_gone.transcript_size > 0);
    assert!(!row_gone.created_at.is_empty());

    // Older peer without `--departed`: ignores req.departed, returns recorded agents cleanly.
    let share = env.ctx.share().unwrap();
    let svc = std::sync::Arc::clone(env.service());
    let old_handler = std::sync::Arc::new(agent_service::new_rpc_handler_with(
        svc,
        agent_service::RpcExtras {
            manage: Some(Box::new(move |_c, mut req| {
                req.departed = false;
                crate::cli::manage::local_host(&share.quiet_ctx(), &req)
            })),
            ..Default::default()
        },
    ));
    if env
        .serve_handler("h1", old_handler, agent_bus::DEFAULT_REMOTE_OPS)
        .is_none()
    {
        return;
    }
    let old_h = view(
        &mut env,
        &["--host", "h1", "--only", "agents", "--departed"],
    );
    assert!(old_h.reachable);
    assert!(old_h.agents.iter().all(|a| a.live), "{:?}", old_h.agents);
    assert!(old_h.agents.iter().any(|a| a.name == "ended-rec"));
    assert!(!old_h.agents.iter().any(|a| a.name == "gone"));
}

#[test]
fn test_manage_view_departed_cap_and_omitted_count() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    let total = agent_manage::DEPARTED_LIMIT + 5;
    let base = Time::date_utc(2026, 12, 4, 1, 0, 0, 0);
    for i in 0..total {
        let name = format!("dep-{i:03}");
        env.store()
            .create_agent(&agent_store::Agent {
                name: name.clone(),
                session_name: format!("agent-{name}"),
                backend: "claude".into(),
                created_at: base + jiff::SignedDuration::from_secs(i as i64),
                ..Default::default()
            })
            .unwrap();
        env.store().delete_agent(&name).unwrap();
    }
    // Local manage view caps departed rows at DEPARTED_LIMIT (200) and reports departed_omitted = 5.
    let hv = view(&mut env, &["--local", "--only", "agents", "--departed"]);
    let dep: Vec<&str> = hv.departed_agents().map(|a| a.name.as_str()).collect();
    assert_eq!(dep.len(), agent_manage::DEPARTED_LIMIT);
    assert_eq!(hv.departed_omitted, 5);
    // The 5 oldest (dep-000..dep-004) were omitted; the newest (dep-204) is kept.
    assert!(dep.contains(&"dep-204"), "newest departed must be kept");
    for old in ["dep-000", "dep-001", "dep-002", "dep-003", "dep-004"] {
        assert!(
            !dep.contains(&old),
            "oldest departed {old} should be omitted"
        );
    }
    // peer_request bounds departed_limit to DEPARTED_LIMIT even if a caller sends 0 or > limit.
    let over = super::peer_request(&agent_manage::Request {
        departed: true,
        departed_limit: 9999,
        ..agent_manage::Request::default()
    });
    assert_eq!(over.departed_limit, agent_manage::DEPARTED_LIMIT as i64);
    let zero = super::peer_request(&agent_manage::Request {
        departed: true,
        departed_limit: 0,
        ..agent_manage::Request::default()
    });
    assert_eq!(zero.departed_limit, agent_manage::DEPARTED_LIMIT as i64);
    let off = super::peer_request(&agent_manage::Request::default());
    assert_eq!(off.departed_limit, 0);
}

#[test]
fn test_manage_view_hosts_filter_contacts_only_named_hosts() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    crate::require_termd!();
    let mut env = TestEnv::with_termd_private();
    env.set_env("AGENT_NAME", "");
    env.set_env("CLAUDECODE", "");
    env.set_env("AI_AGENT", "");
    env.set_env("ANTIGRAVITY_AGENT", "");
    env.ctx.set_caller_chain(|| Ok(Vec::new()));

    // Flag validation runs before dialing the bus.
    env.forbid_bus();
    for (words, want) in [
        (
            &["manage", "view", "--local", "--hosts", "h1"][..],
            "--local and --hosts don't go together",
        ),
        (
            &["manage", "view", "--host", "h1", "--hosts", "h2"],
            "use --host or --hosts, not both",
        ),
        (
            &["manage", "view", "--hosts", ""],
            "--hosts: expected at least one host name",
        ),
        (
            &["manage", "view", "--hosts", "h1,bad host"],
            "invalid host name",
        ),
        (&["manage", "view", "--hosts", "*"], "invalid host name"),
    ] {
        let (_, res) = dispatch_manage(&mut env, words);
        let err = format!("{:#}", res.unwrap_err());
        assert!(err.contains(want), "{words:?}: got {err:?}, want {want:?}");
    }
    // Naming only this host never dials the bus.
    let raw_local = run(
        &mut env,
        &[
            "manage", "view", "--hosts", "local", "--only", "agents", "--json",
        ],
    );
    let v_local: View = serde_json::from_str(&raw_local).unwrap();
    assert_eq!(v_local.hosts.len(), 1);
    assert_eq!(v_local.hosts[0].host, "local");
    assert!(v_local.hosts[0].reachable);
    assert!(
        !env.dialed_forbidden(),
        "--hosts local must not dial the bus"
    );

    // Register h1, h2, h3 as trusted peers with counting OP_MANAGE handlers.
    let bus_dir = env.ctx.cfg().bus_dir();
    let bus_path = std::path::Path::new(&bus_dir);
    std::fs::create_dir_all(bus_path).unwrap();
    let mut counters = Vec::new();
    for peer in ["h1", "h2", "h3"] {
        let tmp = crate::cli::testenv::temp_dir(&format!("peer-{peer}-"));
        let id = agent_bus::init_identity(tmp.path(), peer).unwrap();
        agent_bus::trust_peer(bus_path, id.public_bundle("")).unwrap();

        let count = Arc::new(AtomicUsize::new(0));
        let count_cl = Arc::clone(&count);
        let peer_name = peer.to_string();
        let handler = Arc::new(agent_service::new_rpc_handler_with(
            Arc::clone(env.service()),
            agent_service::RpcExtras {
                manage: Some(Box::new(move |_c, _req| {
                    count_cl.fetch_add(1, Ordering::SeqCst);
                    Ok(HostView {
                        host: peer_name.clone(),
                        reachable: true,
                        slices: vec![agent_manage::Slice::Agents],
                        ..HostView::default()
                    })
                })),
                ..Default::default()
            },
        ));
        if env
            .serve_handler(peer, handler, &[agent_bus::OP_MANAGE])
            .is_none()
        {
            return;
        }
        counters.push(count);
    }
    let (c1, c2, c3) = (&counters[0], &counters[1], &counters[2]);

    // --hosts h1,h2 contacts ONLY h1 and h2 (not local, not trusted peer h3).
    let raw = run(
        &mut env,
        &[
            "manage", "view", "--hosts", "h1,h2", "--only", "agents", "--fresh", "--json",
        ],
    );
    let v: View = serde_json::from_str(&raw).unwrap();
    let names: Vec<&str> = v.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(names, vec!["h1", "h2"]);
    assert!(v.hosts.iter().all(|h| h.reachable));
    assert_eq!(
        (
            c1.load(Ordering::SeqCst),
            c2.load(Ordering::SeqCst),
            c3.load(Ordering::SeqCst)
        ),
        (1, 1, 0),
        "h3 must never be contacted"
    );

    // --hosts local,h1,ghost includes local, contacts h1, and emits an unreachable row for ghost.
    let raw = run(
        &mut env,
        &[
            "manage",
            "view",
            "--hosts",
            "local,h1,ghost",
            "--only",
            "agents",
            "--fresh",
            "--json",
        ],
    );
    let v: View = serde_json::from_str(&raw).unwrap();
    let names: Vec<&str> = v.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(names, vec!["local", "h1", "ghost"]);
    assert!(v.hosts[0].reachable && v.hosts[1].reachable);
    assert!(
        !v.hosts[2].reachable && !v.hosts[2].error.is_empty(),
        "{:?}",
        v.hosts[2]
    );
    assert_eq!(
        (
            c1.load(Ordering::SeqCst),
            c2.load(Ordering::SeqCst),
            c3.load(Ordering::SeqCst)
        ),
        (2, 1, 0)
    );

    // Confirm without --hosts all 3 trusted peers ARE contacted (so h3 really was excluded above).
    let raw = run(
        &mut env,
        &["manage", "view", "--only", "agents", "--fresh", "--json"],
    );
    let v: View = serde_json::from_str(&raw).unwrap();
    assert_eq!(v.hosts.len(), 4);
    assert_eq!(
        (
            c1.load(Ordering::SeqCst),
            c2.load(Ordering::SeqCst),
            c3.load(Ordering::SeqCst)
        ),
        (3, 2, 1)
    );

    // Fleet slice (tasks) is included as before when --hosts is given.
    crate::cli::bus_identity::save_bus_settings(
        &env.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: "127.0.0.1:7422".into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: Some(true),
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    run(&mut env, &["task", "create", "Wall host filter task"]);
    let raw = run(
        &mut env,
        &[
            "manage",
            "view",
            "--hosts",
            "h1",
            "--only",
            "agents,tasks",
            "--fresh",
            "--json",
        ],
    );
    let v: View = serde_json::from_str(&raw).unwrap();
    let names: Vec<&str> = v.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(names, vec!["h1"]);
    assert_eq!(v.tasks.len(), 1);
    assert_eq!(
        (
            c1.load(Ordering::SeqCst),
            c2.load(Ordering::SeqCst),
            c3.load(Ordering::SeqCst)
        ),
        (4, 2, 1)
    );
}

const ALL: super::StreamServing = super::StreamServing {
    stream: true,
    non_agent_namespaces: true,
};
const AGENTS_ONLY: super::StreamServing = super::StreamServing {
    stream: true,
    non_agent_namespaces: false,
};
const NO_STREAM: super::StreamServing = super::StreamServing {
    stream: false,
    non_agent_namespaces: true,
};

#[test]
fn filter_served_termd_namespaces_matches_non_agent_policy() {
    let env = TestEnv::new();
    env.ctx
        .set_termd(std::sync::Arc::new(crate::cli::testenv::NoTerm));
    let svc = env.service();
    let candidates = [
        "rs-stage", "default", "agents", "wall", "team-b", "scratch", "agents", // duplicate
        "", ".", "..", "bad/ns", "bad name",
    ]
    .into_iter()
    .map(str::to_string)
    .collect::<Vec<_>>();

    // `--non-agent-namespaces on` (default): advertise all validated namespaces, sorted & deduped.
    assert_eq!(
        super::filter_served_termd_namespaces(svc, ALL, candidates.clone()),
        vec!["agents", "default", "rs-stage", "scratch", "team-b", "wall"]
    );

    // `stream` left out of `--remote-ops`: nothing is served, so nothing is advertised.
    assert!(super::filter_served_termd_namespaces(svc, NO_STREAM, candidates.clone()).is_empty());

    // `--non-agent-namespaces off`: advertise ONLY allowed agent namespaces (configured primary + stored agents).
    assert_eq!(
        super::filter_served_termd_namespaces(svc, AGENTS_ONLY, candidates.clone()),
        vec!["agents"]
    );

    // Registering a stored agent in `team-b` immediately permits `team-b` under `--non-agent-namespaces off`.
    env.ctx
        .store()
        .unwrap()
        .create_agent(&agent_store::Agent {
            name: "worker-b".into(),
            session_name: "rpc-cli-worker-b".into(),
            backend: "shell".into(),
            namespace: "team-b".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        super::filter_served_termd_namespaces(svc, AGENTS_ONLY, candidates.clone()),
        vec!["agents", "team-b"]
    );

    // Deleting that agent revokes `team-b` immediately.
    env.ctx.store().unwrap().delete_agent("worker-b").unwrap();
    assert_eq!(
        super::filter_served_termd_namespaces(svc, AGENTS_ONLY, candidates),
        vec!["agents"]
    );
}

#[test]
fn local_host_populates_termd_namespaces_respecting_non_agent_flag_and_settings() {
    crate::require_termd!();
    let env = TestEnv::with_termd_private();
    let sock_dir = agent_termd::socket_dir();
    let agent_ns = env.cfg.termd_namespace.clone();
    agent_termd::testing::create_terminal_in_dir(&sock_dir, &agent_ns, "t1").unwrap();
    agent_termd::testing::create_terminal_in_dir(&sock_dir, "default", "t1").unwrap();
    agent_termd::testing::create_terminal_in_dir(&sock_dir, "rs-stage", "t1").unwrap();
    agent_termd::testing::create_terminal_in_dir(&sock_dir, "team-b", "t1").unwrap();

    let mut all_ns = vec![
        agent_ns.clone(),
        "default".to_string(),
        "rs-stage".to_string(),
        "team-b".to_string(),
    ];
    all_ns.sort();
    let mut agent_plus_team = vec![agent_ns.clone(), "team-b".to_string()];
    agent_plus_team.sort();

    let agents_req = agent_manage::Request {
        only: vec![agent_manage::Slice::Agents],
        ..Default::default()
    };

    // Default (no bus/settings.json, no explicit override): `--non-agent-namespaces on`.
    let hv_default =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, None).unwrap();
    assert_eq!(hv_default.termd_namespaces, all_ns);

    // Explicit `Some(false)` (live `agent bus run --non-agent-namespaces off`): agent namespaces only.
    let hv_off =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, Some(AGENTS_ONLY))
            .unwrap();
    assert_eq!(hv_off.termd_namespaces, vec![agent_ns.clone()]);

    // Adding a stored agent in `team-b` exposes `team-b` even with `--non-agent-namespaces off`.
    env.ctx
        .store()
        .unwrap()
        .create_agent(&agent_store::Agent {
            name: "worker-b".into(),
            session_name: "rpc-cli-worker-b".into(),
            backend: "shell".into(),
            namespace: "team-b".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let hv_off_with_agent =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, Some(AGENTS_ONLY))
            .unwrap();
    assert_eq!(hv_off_with_agent.termd_namespaces, agent_plus_team);

    // Saved `bus/settings.json` with `non_agent_namespaces: Some(false)` governs `None` fallback,
    // while explicit `Some(true)` still overrides it (matching live bus flags).
    std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
    crate::cli::bus_identity::save_bus_settings(
        &env.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: String::new(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: None,
            non_agent_namespaces: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let hv_from_settings =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, None).unwrap();
    assert_eq!(hv_from_settings.termd_namespaces, agent_plus_team);
    let hv_override_on =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, Some(ALL)).unwrap();
    assert_eq!(hv_override_on.termd_namespaces, all_ns);

    // A live bus without `stream` in `--remote-ops` advertises nothing, and so does the saved
    // settings fallback of a bus started that way.
    let hv_no_stream =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, Some(NO_STREAM))
            .unwrap();
    assert!(hv_no_stream.termd_namespaces.is_empty());
    crate::cli::bus_identity::save_bus_settings(
        &env.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: String::new(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .filter(|op| **op != agent_bus::OP_STREAM)
                .map(|s| s.to_string())
                .collect(),
            task_store: None,
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    )
    .unwrap();
    let hv_saved_no_stream =
        super::local_host_with_version_and_ns(&env.ctx, &agents_req, None, None).unwrap();
    assert!(hv_saved_no_stream.termd_namespaces.is_empty());

    // Non-Agents slice omits `termd_namespaces`.
    let friction_req = agent_manage::Request {
        only: vec![agent_manage::Slice::Friction],
        ..Default::default()
    };
    let hv_friction =
        super::local_host_with_version_and_ns(&env.ctx, &friction_req, None, Some(ALL)).unwrap();
    assert!(hv_friction.termd_namespaces.is_empty());
}
