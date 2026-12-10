//! A realistic [`View`] for tests: three hosts (one unreachable), an agent
//! tree with a parent on another host, ~300 sessions over the three harnesses in every
//! [`SessionState`], subagent sessions, stale and untracked ones, sessions whose tokens
//! aren't counted yet, friction, history, a data report, and made-up LLM plan limits on hub
//! (phone has none). Deterministic for a given `now`.

use std::collections::BTreeMap;

use agent_manage::llm_usage::{ClaudeLimits, ExtraUsage, Limit, MoneyUsage, QuotaBar, QuotaBars};
use agent_manage::{
    AgentRow, Backup, DataReport, DecisionOptionRow, DecisionRow, Footprint, FrictionRow,
    HistoryRow, HostView, LlmUsage, MessageLine, RosterPickDefault, RosterView, RosterViewEntry,
    SessionRow, SessionState, Slice, SpawnDefault, TaskRow, Time, Tokens, Usage, View,
};
use chrono::{DateTime, Duration, SecondsFormat, Utc};

/// The fixture's clock: the view says it was read at this time.
pub fn default_now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-11-20T12:00:00Z")
        .unwrap()
        .to_utc()
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len() as u64) as usize]
    }
}

fn ts(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

const PROJECTS: &[(&str, &str)] = &[
    ("/home/user/dev/shop", "shop"),
    ("/home/user/dev/shop/api", "shop/api"),
    ("/home/user/dev/widget", "widget"),
    ("/home/user/dev/garden", "garden"),
    ("/home/user/notes", "notes"),
    ("/srv/build", "build"),
];

const TITLES: &[&str] = &[
    "Rewrite the bus client in Rust",
    "Fix held-message delivery after Esc",
    "Review internal/auth for injection bugs",
    "Port the sessions table to the new store",
    "Why does wait --next miss the turn?",
    "Add usage counting to transcripts",
    "Fix the list's scroll jank",
    "Draft the fleet report",
    "Sign the macOS build over ssh",
    "Investigate OOM in the cargo build",
    "Write the friction link tests",
    "Explain the trust prompt detection",
    "Tidy the docs for agent run",
    "Benchmark transcript parsing",
    "Phone shell: keyboard layout",
    "Rename host and re-trust peers",
    "",
];

const MODELS: &[&str] = &["claude-opus-5-5", "claude-sonnet-5-5", "claude-fable-5-2"];

fn usage(rng: &mut Rng, scale: i64) -> Usage {
    let calls = 3 + rng.below(400) as i64;
    let cache_read = calls * (8_000 + rng.below(60_000) as i64) * scale / 4;
    let input = calls * (50 + rng.below(900) as i64);
    let output = calls * (200 + rng.below(2_500) as i64);
    let cache_creation = calls * rng.below(4_000) as i64;
    Usage {
        tokens: Tokens {
            input,
            output,
            cache_read,
            cache_creation,
            calls,
        },
        context_tokens: 8_000 + rng.below(180_000) as i64,
        compactions: rng.below(4) as i64,
        by_model: BTreeMap::new(),
    }
}

struct SessionSpec<'a> {
    harness: &'a str,
    state: SessionState,
    age: Duration,
    agent: &'a str,
    id: String,
}

fn session(rng: &mut Rng, now: DateTime<Utc>, s: SessionSpec<'_>, counted: bool) -> SessionRow {
    let (cwd, project) = PROJECTS[rng.below(PROJECTS.len() as u64) as usize];
    let mtime = now - s.age;
    let (status, end_reason) = match s.state {
        SessionState::Running => (rng.pick(&["idle", "idle", "processing", "waiting"]), ""),
        SessionState::Dormant => ("ended", "gone"),
        SessionState::Ended => ("ended", rng.pick(&["quit", "finished", "closed"])),
        SessionState::Missing => ("ended", "gone"),
        SessionState::Unknown => ("unknown", ""),
    };
    let missing = s.state == SessionState::Missing;
    let path = if missing {
        String::new()
    } else {
        match s.harness {
            "claude" => format!(
                "/home/user/.claude/projects/{}/{}.jsonl",
                cwd.replace('/', "-"),
                s.id
            ),
            "agy" => format!(
                "/home/user/.gemini/antigravity/brain/{}/transcript.jsonl",
                s.id
            ),
            _ => format!("/home/user/.kimi/sessions/{}/wire.jsonl", s.id),
        }
    };
    let model = match s.harness {
        "claude" => rng.pick(MODELS).to_string(),
        "agy" => "gemini-3-pro".to_string(),
        _ => "kimi-k2".to_string(),
    };
    SessionRow {
        session_id: s.id,
        harness: s.harness.to_string(),
        path,
        size: if missing {
            0
        } else {
            20_000 + rng.below(40_000_000) as i64
        },
        mtime: if missing { String::new() } else { ts(mtime) },
        cwd: cwd.to_string(),
        project: project.to_string(),
        title: rng.pick(TITLES).to_string(),
        model,
        git_branch: rng.pick(&["main", "manager", "rust", ""]).to_string(),
        agent: s.agent.to_string(),
        parent_session: String::new(),
        status: status.to_string(),
        end_reason: end_reason.to_string(),
        state: s.state,
        stale: s.state != SessionState::Running && s.age >= Duration::days(14),
        untracked: false,
        usage: (counted && !missing).then(|| usage(rng, 1)),
        usage_with_subagents: None,
    }
}

fn session_id(rng: &mut Rng, harness: &str) -> String {
    let a = rng.next();
    let b = rng.next();
    match harness {
        "claude" => format!(
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            a as u32,
            (a >> 16) as u16,
            b as u16,
            (b >> 8) as u16,
            a.wrapping_mul(b) & 0xffff_ffff_ffff
        ),
        "agy" => format!("{:016x}", a ^ (b << 20)),
        _ => format!("kimi-{:012x}", a.wrapping_mul(b) & 0xffff_ffff_ffff),
    }
}

/// Sessions for one host, newest first, each subagent's after the session that started it.
/// `agents` names the sessions the host's agents own: (agent, session id, harness, state).
fn sessions(
    rng: &mut Rng,
    now: DateTime<Utc>,
    count: usize,
    agents: &[(&str, &str, &str, SessionState)],
    pending: usize,
) -> Vec<SessionRow> {
    let mut tops: Vec<SessionRow> = Vec::new();
    for (agent, id, harness, state) in agents {
        let age = match state {
            SessionState::Running => Duration::seconds(rng.below(900) as i64),
            _ => Duration::minutes(30 + rng.below(60 * 48) as i64),
        };
        let spec = SessionSpec {
            harness,
            state: *state,
            age,
            agent,
            id: id.to_string(),
        };
        tops.push(session(rng, now, spec, true));
    }
    while tops.len() < count {
        let harness = match rng.below(10) {
            0..6 => "claude",
            6..8 => "agy",
            _ => "kimi",
        };
        let state = match rng.below(20) {
            0..2 => SessionState::Running,
            2..9 => SessionState::Dormant,
            9..17 => SessionState::Ended,
            17 => SessionState::Missing,
            _ => SessionState::Unknown,
        };
        let age = match state {
            SessionState::Running => Duration::seconds(rng.below(3_600) as i64),
            _ => Duration::minutes(rng.below(60 * 24 * 60) as i64),
        };
        let id = session_id(rng, harness);
        let spec = SessionSpec {
            harness,
            state,
            age,
            agent: "",
            id,
        };
        let mut row = session(rng, now, spec, true);
        if state == SessionState::Missing {
            row.agent = format!("old-helper-{}", rng.below(90));
        }
        if !matches!(state, SessionState::Running) && rng.below(9) == 0 {
            row.untracked = true;
        }
        tops.push(row);
    }
    // The newest have no usage yet: the budget ran out before them.
    tops.sort_by(|a, b| b.mtime.cmp(&a.mtime));
    let mut uncounted = pending;
    for row in tops.iter_mut() {
        if uncounted == 0 {
            break;
        }
        if row.state != SessionState::Missing && row.agent.is_empty() && row.harness != "agy" {
            row.usage = None;
            uncounted -= 1;
        }
    }
    let mut out = Vec::new();
    for mut top in tops {
        let subs = if top.harness == "claude" && top.usage.is_some() && rng.below(6) == 0 {
            1 + rng.below(3) as usize
        } else {
            0
        };
        let mut children = Vec::new();
        for _ in 0..subs {
            let mut child = top.clone();
            child.session_id = format!("agent-{:08x}", rng.next() as u32);
            child.parent_session = top.session_id.clone();
            child.title = rng
                .pick(&[
                    "Explore: find the hook installer",
                    "general-purpose: search the store migrations",
                    "Plan: split the bus client",
                    "review: read the diff",
                ])
                .to_string();
            child.size /= 6;
            child.agent = String::new();
            child.usage = Some(usage(rng, 1));
            children.push(child);
        }
        if !children.is_empty() {
            let mut total = top.usage.as_ref().unwrap().tokens;
            for c in &children {
                total.add(&c.usage.as_ref().unwrap().tokens);
            }
            top.usage_with_subagents = Some(total);
        }
        out.push(top);
        out.extend(children);
    }
    out
}

fn agent(name: &str, parent: &str, backend: &str, status: &str) -> AgentRow {
    let attached = status != "ended";
    AgentRow {
        name: name.to_string(),
        parent: parent.to_string(),
        backend: backend.to_string(),
        model: match backend {
            "claude" => "claude-opus-5-5".to_string(),
            "agy" => "gemini-3-pro".to_string(),
            _ => String::new(),
        },
        session: format!("agent-{name}"),
        namespace: "agents".to_string(),
        live: true,
        attached: Some(attached),
        status: status.to_string(),
        cwd: "/home/user/dev/shop".to_string(),
        harness: match backend {
            "claude" | "agy" | "kimi" => backend.to_string(),
            _ => String::new(),
        },
        ..AgentRow::default()
    }
}

fn fill_agent_transcripts(agents: &mut [AgentRow], sessions: &[SessionRow], now: DateTime<Utc>) {
    for (i, a) in agents.iter_mut().enumerate() {
        if a.status_at.is_empty() {
            a.status_at = a.since.clone();
        }
        if a.created_at.is_empty() {
            a.created_at = ts(now - Duration::hours(12 + i as i64));
        }
        if !a.session_id.is_empty()
            && let Some(s) = sessions.iter().find(|s| s.session_id == a.session_id)
        {
            a.transcript = s.path.clone();
            a.transcript_size = s.size;
            a.transcript_mtime = s.mtime.clone();
            if a.harness.is_empty() {
                a.harness = s.harness.clone();
            }
        }
    }
}

fn history(rng: &mut Rng, now: DateTime<Utc>, agents: &[&str], n: usize) -> Vec<HistoryRow> {
    let cmds: &[&[&str]] = &[
        &["list"],
        &["status", "{a}", "-v"],
        &["send", "{a}", "run the tests and report back"],
        &[
            "wait",
            "{a}",
            "--for",
            "idle,waiting",
            "--next",
            "--timeout",
            "30m",
        ],
        &["state", "get", "{a}", "_result"],
        &["capture", "{a}", "--lines", "50"],
        &["fleet"],
        &["friction", "list"],
        &["spawn", "{a}-review", "--backend", "claude"],
        &["cleanup", "{a}-review"],
        &["run", "build.sh", "--release"],
        &["manage", "--json", "--untracked", "--usage-budget", "2s"],
    ];
    let mut out = Vec::new();
    let mut t = now - Duration::seconds(20);
    for _ in 0..n {
        let a = rng.pick(agents);
        let cmd = cmds[rng.below(cmds.len() as u64) as usize];
        let args: Vec<String> = cmd.iter().map(|s| s.replace("{a}", a)).collect();
        let failed = rng.below(9) == 0;
        let who = if rng.below(4) == 0 {
            ""
        } else {
            rng.pick(agents)
        };
        out.push(HistoryRow {
            at: ts(t),
            agent: who.to_string(),
            exit_code: if failed {
                if args[0] == "wait" { 2 } else { 1 }
            } else {
                0
            },
            duration_ms: match args[0].as_str() {
                "wait" => 5_000 + rng.below(900_000) as i64,
                "run" => 30_000 + rng.below(300_000) as i64,
                _ => 5 + rng.below(800) as i64,
            },
            error: if failed {
                match args[0].as_str() {
                    "wait" => "timed out after 30m".to_string(),
                    _ => format!("no agent named {a}-review on this host"),
                }
            } else {
                String::new()
            },
            args,
        });
        t -= Duration::seconds(30 + rng.below(1_800) as i64);
    }
    out
}

fn data(rng: &mut Rng, now: DateTime<Utc>, sessions: &[SessionRow], dir: &str) -> DataReport {
    let mut transcripts: BTreeMap<String, Footprint> = BTreeMap::new();
    for s in sessions.iter().filter(|s| !s.path.is_empty()) {
        let f = transcripts.entry(s.harness.clone()).or_default();
        f.count += 1;
        f.bytes += s.size;
    }
    let tables = [
        ("agents", 9),
        ("agent_events", 48_211),
        ("command_log", 96_534),
        ("friction", 41),
        ("jobs", 212),
        ("messages", 3_870),
        ("runs", 1_204),
        ("scripts", 6),
        ("state", 812),
        ("tasks", 4),
        ("untracked", 0),
    ];
    let untracked = sessions.iter().filter(|s| s.untracked).count() as i64;
    DataReport {
        dir: dir.to_string(),
        db_bytes: 61_000_000 + rng.below(30_000_000) as i64,
        logs_bytes: 900_000_000 + rng.below(400_000_000) as i64,
        departed_logs_bytes: 610_000_000,
        departed_logs: 187,
        tables: tables
            .iter()
            .map(|(k, v)| {
                let v = if *k == "untracked" { untracked } else { *v };
                (k.to_string(), v)
            })
            .collect(),
        transcripts,
        backups: vec![
            Backup {
                path: format!("{dir}/backups/rmuxai-2026-11-13T09-00-00Z.db"),
                bytes: 58_400_000,
                at: ts(now - Duration::days(7) - Duration::hours(3)),
            },
            Backup {
                path: format!("{dir}/backups/rmuxai-2026-11-19T22-14-05Z.db"),
                bytes: 60_900_000,
                at: ts(now - Duration::hours(13)),
            },
        ],
        untracked,
    }
}

fn friction(now: DateTime<Utc>) -> Vec<FrictionRow> {
    let f = |id: i64, kind: &str, status: &str, votes: i64, summary: &str, days: i64| FrictionRow {
        id,
        kind: kind.to_string(),
        status: status.to_string(),
        summary: summary.to_string(),
        detail: String::new(),
        filed_by: "lead".to_string(),
        created_at: ts(now - Duration::days(days)),
        votes,
        links: Vec::new(),
        resolution: String::new(),
        practice_path: String::new(),
    };
    let mut out = vec![
        FrictionRow {
            detail: "Ran `agent wait helper --next` right after a send that was held. It returned the previous turn at once, so the coordinator read a stale _result.".to_string(),
            links: vec!["4@phone".to_string()],
            ..f(34, "bug", "open", 5, "wait --next returns the previous turn when the send was held", 2)
        },
        f(36, "missing", "open", 3, "logs can't show just one turn", 5),
        FrictionRow {
            filed_by: "phone-shell@phone".to_string(),
            ..f(37, "docs", "open", 1, "The briefing doesn't say how to reach the hub from a leaf", 1)
        },
        f(38, "help", "open", 0, "agent help run doesn't mention --memory-high", 0),
        FrictionRow {
            status: "accepted".to_string(),
            ..f(29, "error", "accepted", 2, "send fails with 'input box never showed the message' over a dialog", 12)
        },
        FrictionRow {
            resolution: "status reads the trust prompt (abc1234)".to_string(),
            ..f(21, "bug", "resolved", 4, "Trust prompt reads as idle", 30)
        },
        FrictionRow {
            resolution: "fleet --report added".to_string(),
            ..f(17, "missing", "resolved", 2, "No way to see sessions older than 3 days with compactions", 41)
        },
    ];
    for r in &mut out {
        if r.status == "resolved" {
            r.detail = "Fixed and verified on both hosts.".to_string();
        }
    }
    out
}

/// The fixture view.
/// hub's plan limits, as llm-exp's snapshot has them: Claude near its weekly limit with
/// its extra-usage credits off, GLM over one window, agy idle, OpenRouter spend, and Kimi
/// failing.
fn llm_usage(now: DateTime<Utc>) -> LlmUsage {
    let at = |d: Duration| ts(now + d);
    let limit = |pct, d| Limit {
        pct,
        reset_at: at(d),
    };
    let bar = |label: &str, pct, d, used, limit| QuotaBar {
        label: label.to_string(),
        pct,
        reset_at: at(d),
        used,
        limit,
    };
    LlmUsage {
        path: "/home/user/.cache/llm-exp/usage-snapshot.json".to_string(),
        error: String::new(),
        captured_at: at(-Duration::minutes(2)),
        claude: Some(ClaudeLimits {
            plan: "max".to_string(),
            session: limit(37, Duration::minutes(133)),
            week_all: limit(94, Duration::hours(58)),
            week_model: limit(61, Duration::hours(58)),
            model_name: "Opus".to_string(),
            extra_usage: Some(ExtraUsage {
                enabled: false,
                disabled_reason: "out_of_credits".to_string(),
                used_dollars: 0.0,
                limit_dollars: 200.0,
                pct: 0,
            }),
        }),
        glm: Some(QuotaBars {
            plan: "pro".to_string(),
            bars: vec![
                bar("5-hour", 42, Duration::minutes(71), 0, 0),
                bar("weekly", 103, Duration::days(4), 2060, 2000),
            ],
        }),
        kimi: None,
        agy: Some(QuotaBars {
            plan: String::new(),
            bars: vec![
                bar("gemini 5h", 0, Duration::hours(5), 0, 0),
                bar("gemini week", 8, Duration::days(6), 0, 0),
            ],
        }),
        openrouter: Some(MoneyUsage {
            used: 3.42,
            limit: 25.0,
            remaining: 21.58,
            currency: "USD".to_string(),
            ..MoneyUsage::default()
        }),
        errors: BTreeMap::from([(
            "kimi".to_string(),
            "refresh token rejected: run kimi login on this machine".to_string(),
        )]),
    }
}

pub fn view(now: DateTime<Utc>) -> View {
    let mut rng = Rng(0x5eed_1234_abcd);

    // hub: the lead's tree, a resumable ended helper, an agy agent with held messages.
    let lead_sid = session_id(&mut rng, "claude");
    let gui_sid = session_id(&mut rng, "claude");
    let review_sid = session_id(&mut rng, "claude");
    let docs_sid = session_id(&mut rng, "claude");
    let builder_sid = session_id(&mut rng, "agy");
    let old_sid = session_id(&mut rng, "claude");
    let mut m_agents = vec![
        AgentRow {
            since: ts(now - Duration::minutes(3)),
            event: "Stop".to_string(),
            session_id: lead_sid.clone(),
            ..agent("lead", "", "claude", "idle")
        },
        AgentRow {
            since: ts(now - Duration::seconds(40)),
            event: "PreToolUse".to_string(),
            tool: "Bash".to_string(),
            detail: "Bash: cargo build".to_string(),
            session_id: gui_sid.clone(),
            cwd: "/home/user/dev/shop/rs".to_string(),
            ..agent("lead-gui", "lead", "claude", "processing")
        },
        AgentRow {
            since: ts(now - Duration::minutes(14)),
            event: "PermissionRequest".to_string(),
            tool: "Bash".to_string(),
            tool_input: "rm -rf /var/tmp/agent-manager-target".to_string(),
            detail: "permission: Bash: rm -rf /var/tmp/agent-manager-target".to_string(),
            session_id: review_sid.clone(),
            flags: vec!["stuck: waiting 14m".to_string()],
            model: "claude-sonnet-5-5".to_string(),
            ..agent("lead-gui-review", "lead-gui", "claude", "waiting")
        },
        AgentRow {
            end_reason: "quit".to_string(),
            since: ts(now - Duration::hours(5)),
            session_id: docs_sid.clone(),
            resumable: true,
            ..agent("lead-docs", "lead", "claude", "ended")
        },
        AgentRow {
            end_reason: "gone".to_string(),
            since: ts(now - Duration::hours(26)),
            session_id: builder_sid.clone(),
            held: 3,
            resumable: true,
            flags: vec![
                "stuck: 3 held, oldest 22m".to_string(),
                "ended (gone), still recorded".to_string(),
            ],
            cwd: "/srv/build".to_string(),
            ..agent("builder", "", "agy", "ended")
        },
        AgentRow {
            end_reason: "gone".to_string(),
            since: ts(now - Duration::days(9)),
            session_id: old_sid.clone(),
            resumable: false,
            ..agent("old-helper", "lead-docs", "claude", "ended")
        },
        AgentRow {
            adopted: true,
            since: ts(now - Duration::hours(2)),
            ..agent("notes-pane", "", "claude", "idle")
        },
        AgentRow {
            since: ts(now - Duration::minutes(50)),
            ..agent("watcher", "", "shell", "unknown")
        },
    ];
    m_agents[6].cwd = "/home/user/notes".to_string();
    let m_sessions = sessions(
        &mut rng,
        now,
        150,
        &[
            ("lead", &lead_sid, "claude", SessionState::Running),
            ("lead-gui", &gui_sid, "claude", SessionState::Running),
            (
                "lead-gui-review",
                &review_sid,
                "claude",
                SessionState::Running,
            ),
            ("lead-docs", &docs_sid, "claude", SessionState::Ended),
            ("builder", &builder_sid, "agy", SessionState::Dormant),
            ("old-helper", &old_sid, "claude", SessionState::Missing),
        ],
        0,
    );
    let m_names = ["lead", "lead-gui", "lead-gui-review", "builder"];
    fill_agent_transcripts(&mut m_agents, &m_sessions, now);
    let hub_messages = vec![
        MessageLine {
            r#type: "message".to_string(),
            id: 101,
            msg: "hub:1".to_string(),
            origin: "hub".to_string(),
            from: "lead@hub".to_string(),
            to: "lead-gui@hub".to_string(),
            at: Time::from(now - Duration::minutes(5)),
            state: "delivered".to_string(),
            via: "local".to_string(),
            preview: "run the build and check screenshots".to_string(),
        },
        MessageLine {
            r#type: "message".to_string(),
            id: 102,
            msg: "hub:2".to_string(),
            origin: "phone".to_string(),
            from: "phone-shell@phone".to_string(),
            to: "lead@hub".to_string(),
            at: Time::from(now - Duration::minutes(2)),
            state: "typed".to_string(),
            via: "bus".to_string(),
            preview: "keyboard layout looks clean".to_string(),
        },
    ];
    let hub_host = HostView {
        host: "hub".to_string(),
        build: "agent 0.2.0 (b50c70e)".to_string(),
        reachable: true,
        error: String::new(),
        slices: fixture_host_slices_with_roster(),
        agents: m_agents,
        departed_omitted: 0,
        messages: hub_messages,
        data: data(&mut rng, now, &m_sessions, "/home/user/.local/bin/.rmuxai"),
        sessions: m_sessions,
        sessions_omitted: 0,
        usage_pending: 0,
        friction: friction(now),
        history: history(&mut rng, now, &m_names, 80),
        llm_usage: Some(llm_usage(now)),
        roster: Some(hub_roster()),
        ..HostView::default()
    };

    let air = HostView {
        host: "laptop".to_string(),
        reachable: false,
        error: "no bus answering for host laptop (no reply in 3s)".to_string(),
        ..HostView::default()
    };

    // phone: a helper whose parent is on hub, and its own helper.
    let shell_sid = session_id(&mut rng, "claude");
    let ui_sid = session_id(&mut rng, "kimi");
    let mut t_agents = vec![
        AgentRow {
            since: ts(now - Duration::minutes(8)),
            event: "Stop".to_string(),
            session_id: shell_sid.clone(),
            cwd: "/home/user/dev/garden".to_string(),
            ..agent("phone-shell", "lead@hub", "claude", "idle")
        },
        AgentRow {
            end_reason: "gone".to_string(),
            since: ts(now - Duration::hours(3)),
            session_id: ui_sid.clone(),
            resumable: false,
            model: "kimi-k2".to_string(),
            cwd: "/home/user/dev/garden".to_string(),
            ..agent("phone-shell-ui", "phone-shell", "kimi", "ended")
        },
    ];
    let t_sessions = sessions(
        &mut rng,
        now,
        110,
        &[
            ("phone-shell", &shell_sid, "claude", SessionState::Running),
            ("phone-shell-ui", &ui_sid, "kimi", SessionState::Dormant),
        ],
        14,
    );
    fill_agent_transcripts(&mut t_agents, &t_sessions, now);
    let phone_messages = vec![MessageLine {
        r#type: "message".to_string(),
        id: 21,
        msg: "phone:1".to_string(),
        origin: "hub".to_string(),
        from: "lead@hub".to_string(),
        to: "phone-shell@phone".to_string(),
        at: Time::from(now - Duration::minutes(9)),
        state: "delivered".to_string(),
        via: "bus".to_string(),
        preview: "check the phone layout".to_string(),
    }];
    let phone = HostView {
        host: "phone".to_string(),
        build: "agent 0.2.0 (b50c70e)".to_string(),
        reachable: true,
        error: String::new(),
        slices: fixture_host_slices_with_roster(),
        agents: t_agents,
        departed_omitted: 0,
        messages: phone_messages,
        data: data(&mut rng, now, &t_sessions, "/home/user/.local/bin/.rmuxai"),
        sessions: t_sessions,
        sessions_omitted: 0,
        usage_pending: 14,
        friction: vec![FrictionRow {
            id: 4,
            kind: "bug".to_string(),
            status: "open".to_string(),
            summary: "wait --next returns the previous turn when the send was held".to_string(),
            filed_by: "phone-shell".to_string(),
            created_at: ts(now - Duration::days(3)),
            votes: 2,
            links: vec!["34@hub".to_string()],
            ..FrictionRow::default()
        }],
        history: history(&mut rng, now, &["phone-shell", "phone-shell-ui"], 40),
        llm_usage: None,
        roster: Some(phone_roster()),
        ..HostView::default()
    };

    let tasks = vec![
        TaskRow {
            id: "hub-t1".to_string(),
            title: "Fleet task layer & shared model".to_string(),
            body: "Parent epic covering store, bus, CLI, and UI convergence.".to_string(),
            state: "in_progress".to_string(),
            source: "rmuxai".to_string(),
            target_hosts: vec!["hub".to_string(), "laptop".to_string()],
            owner: "lead@hub".to_string(),
            priority: 1,
            created_by: "person@hub".to_string(),
            created_at: ts(now - Duration::days(3)),
            updated_at: ts(now - Duration::minutes(20)),
            version: 4,
            ..TaskRow::default()
        },
        TaskRow {
            id: "hub-t2".to_string(),
            title: "Wire Tasks and Decisions pages in manager".to_string(),
            body: "Add Tasks and Decisions slices, selective refresh, and offers.".to_string(),
            state: "in_progress".to_string(),
            parent_id: "hub-t1".to_string(),
            source: "rmuxai".to_string(),
            owner: "builder@hub".to_string(),
            assigned_by: "lead@hub".to_string(),
            priority: 1,
            created_by: "lead@hub".to_string(),
            created_at: ts(now - Duration::days(1)),
            updated_at: ts(now - Duration::minutes(12)),
            version: 2,
            ..TaskRow::default()
        },
        TaskRow {
            id: "hub-t3".to_string(),
            title: "Swap wall feed to agent-manager-core".to_string(),
            state: "open".to_string(),
            parent_id: "hub-t1".to_string(),
            source: "glyph3d-rs".to_string(),
            target_hosts: vec!["laptop".to_string()],
            priority: 2,
            created_by: "lead@hub".to_string(),
            created_at: ts(now - Duration::hours(18)),
            updated_at: ts(now - Duration::hours(18)),
            version: 1,
            ..TaskRow::default()
        },
        TaskRow {
            id: "hub-t4".to_string(),
            title: "Wall phase 4 edges layout".to_string(),
            state: "blocked".to_string(),
            prev_state: "in_progress".to_string(),
            blocked_reason: "waiting on decision hub-d1".to_string(),
            blocked_by_decision: true,
            parent_id: "hub-t1".to_string(),
            source: "glyph3d-rs".to_string(),
            owner: "lead-gui@hub".to_string(),
            priority: 1,
            created_by: "lead@hub".to_string(),
            created_at: ts(now - Duration::hours(10)),
            updated_at: ts(now - Duration::hours(2)),
            version: 3,
            ..TaskRow::default()
        },
        TaskRow {
            id: "hub-t5".to_string(),
            title: "Promote manager/core into root workspace".to_string(),
            state: "done".to_string(),
            parent_id: "hub-t1".to_string(),
            source: "rmuxai".to_string(),
            owner: "builder@hub".to_string(),
            green_revision: "35c1c83abcdef01234567890".to_string(),
            priority: 2,
            created_by: "lead@hub".to_string(),
            created_at: ts(now - Duration::days(2)),
            updated_at: ts(now - Duration::hours(6)),
            closed_at: ts(now - Duration::hours(6)),
            version: 5,
            ..TaskRow::default()
        },
    ];

    let decisions = vec![
        DecisionRow {
            id: "hub-d1".to_string(),
            item_id: "hub-t4".to_string(),
            kind: "design".to_string(),
            blocking: true,
            question: "Ship phase 4 edges before folding?".to_string(),
            options: vec![
                DecisionOptionRow {
                    key: "A".to_string(),
                    label: "Edges first".to_string(),
                    detail: "Keep team edges visible right away".to_string(),
                },
                DecisionOptionRow {
                    key: "B".to_string(),
                    label: "Fold first".to_string(),
                    detail: String::new(),
                },
            ],
            recommendation: "A".to_string(),
            needs: "relay".to_string(),
            asked_by: "lead-gui@hub".to_string(),
            asked_at: ts(now - Duration::hours(2)),
            status: "open".to_string(),
            note_count: 1,
            ..DecisionRow::default()
        },
        DecisionRow {
            id: "hub-d2".to_string(),
            item_id: "hub-t1".to_string(),
            kind: "install".to_string(),
            blocking: false,
            question: "Install updated agent binary on hub and restart bus?".to_string(),
            options: vec![
                DecisionOptionRow {
                    key: "yes".to_string(),
                    label: "Install now".to_string(),
                    detail: String::new(),
                },
                DecisionOptionRow {
                    key: "hold".to_string(),
                    label: "Hold until 3b lands".to_string(),
                    detail: String::new(),
                },
            ],
            recommendation: "hold".to_string(),
            needs: "person".to_string(),
            asked_by: "lead@hub".to_string(),
            asked_at: ts(now - Duration::minutes(45)),
            status: "open".to_string(),
            ..DecisionRow::default()
        },
        DecisionRow {
            id: "hub-d3".to_string(),
            item_id: "hub-t5".to_string(),
            kind: "design".to_string(),
            blocking: false,
            question: "Keep relaunch-watch feature off by default?".to_string(),
            needs: "relay".to_string(),
            asked_by: "builder@hub".to_string(),
            asked_at: ts(now - Duration::days(2)),
            status: "answered".to_string(),
            answer_verbatim: "Yes, keep libc out of default features.".to_string(),
            answer_kind: "verbatim".to_string(),
            answered_by: "lead@hub".to_string(),
            answered_host: "hub".to_string(),
            answered_at: ts(now - Duration::hours(36)),
            proof_kind: "relayed".to_string(),
            relayed_from_host: "phone".to_string(),
            relayed_msg_ref: "hub:19".to_string(),
            ..DecisionRow::default()
        },
    ];

    View {
        at: ts(now),
        host: "hub".to_string(),
        hosts: vec![hub_host, air, phone],
        tasks_host: "hub".to_string(),
        tasks_error: String::new(),
        decisions_error: String::new(),
        stage_display: Some(true),
        tasks,
        decisions,
    }
}

fn fixture_host_slices_with_roster() -> Vec<Slice> {
    let mut s = Slice::HOST_ALL.to_vec();
    s.push(Slice::Roster);
    s
}

fn hub_roster() -> RosterView {
    RosterView {
        harnesses: vec![
            "claude".to_string(),
            "agy".to_string(),
            "aider".to_string(),
            "shell".to_string(),
        ],
        entries: vec![
            RosterViewEntry {
                key: "claude/opus".to_string(),
                harness: "claude".to_string(),
                model: "opus".to_string(),
                effort: Some("high".to_string()),
                available: true,
                unavailable: None,
                speed: Some("medium".to_string()),
                cost: Some("high".to_string()),
                tasks: vec![
                    "edit".to_string(),
                    "review".to_string(),
                    "design".to_string(),
                ],
            },
            RosterViewEntry {
                key: "agy/pro".to_string(),
                harness: "agy".to_string(),
                model: "pro".to_string(),
                effort: None,
                available: true,
                unavailable: None,
                speed: Some("fast".to_string()),
                cost: Some("medium".to_string()),
                tasks: vec!["edit".to_string(), "feature".to_string()],
            },
        ],
        defaults: BTreeMap::from([
            (
                "claude".to_string(),
                SpawnDefault {
                    model: Some("opus".to_string()),
                    effort: Some("high".to_string()),
                },
            ),
            (
                "agy".to_string(),
                SpawnDefault {
                    model: Some("pro".to_string()),
                    effort: None,
                },
            ),
        ]),
        recommended: Some(RosterPickDefault {
            key: "claude/opus".to_string(),
            harness: "claude".to_string(),
            model: Some("opus".to_string()),
            effort: Some("high".to_string()),
            why: Some("strong for edit".to_string()),
        }),
    }
}

fn phone_roster() -> RosterView {
    RosterView {
        harnesses: vec!["claude".to_string(), "shell".to_string()],
        entries: vec![RosterViewEntry {
            key: "claude/sonnet".to_string(),
            harness: "claude".to_string(),
            model: "sonnet".to_string(),
            effort: Some("medium".to_string()),
            available: true,
            unavailable: None,
            speed: Some("fast".to_string()),
            cost: Some("low".to_string()),
            tasks: vec!["edit".to_string(), "chat".to_string()],
        }],
        defaults: BTreeMap::from([(
            "claude".to_string(),
            SpawnDefault {
                model: Some("sonnet".to_string()),
                effort: Some("medium".to_string()),
            },
        )]),
        recommended: Some(RosterPickDefault {
            key: "claude/sonnet".to_string(),
            harness: "claude".to_string(),
            model: Some("sonnet".to_string()),
            effort: Some("medium".to_string()),
            why: Some("fast for edit".to_string()),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covers_what_the_ui_must_show() {
        let v = view(default_now());
        assert_eq!(v.hosts.len(), 3);
        assert!(!v.hosts[1].reachable);
        let all: Vec<&SessionRow> = v.hosts.iter().flat_map(|h| &h.sessions).collect();
        assert!(all.len() >= 280, "{} sessions", all.len());
        for s in SessionState::ALL {
            assert!(all.iter().any(|r| r.state == s), "{s:?}");
        }
        for h in ["claude", "agy", "kimi"] {
            assert!(all.iter().any(|r| r.harness == h), "{h}");
        }
        assert!(all.iter().any(|r| r.stale));
        assert!(all.iter().any(|r| r.untracked));
        assert!(all.iter().any(|r| !r.parent_session.is_empty()));
        assert!(all.iter().any(|r| r.usage_with_subagents.is_some()));
        assert!(v.hosts[0].llm_usage.is_some() && v.hosts[2].llm_usage.is_none());
        assert!(v.hosts[0].roster.is_some() && v.hosts[0].has_slice(Slice::Roster));
        assert!(v.hosts[1].roster.is_none() && !v.hosts[1].has_slice(Slice::Roster));
        assert!(v.hosts[2].roster.is_some() && v.hosts[2].has_slice(Slice::Roster));
        assert_eq!(
            v.hosts[2]
                .sessions
                .iter()
                .filter(|s| s.usage.is_none() && s.state != SessionState::Missing)
                .count(),
            14
        );
        // Every agent with a session finds it on its host.
        for h in &v.hosts {
            for a in h.agents.iter().filter(|a| !a.session_id.is_empty()) {
                assert!(
                    h.sessions.iter().any(|s| s.session_id == a.session_id),
                    "{}",
                    a.name
                );
            }
        }
    }

    #[test]
    fn round_trips_as_json() {
        let v = view(default_now());
        let s = serde_json::to_string(&v).unwrap();
        let back: View = serde_json::from_str(&s).unwrap();
        assert_eq!(back, v);
    }
}
