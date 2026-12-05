//! Tests of `agent manage` (no Go file: new in the Rust build).
use std::time::Duration;

use agent_manage::{HostView, SessionState, View};
use agent_store::{CommandRecord, Time};

use crate::cli::logs::logs_test::write_test_file;
use crate::cli::sessions::sessions_test::{claude_transcript, setup_sessions};
use crate::cli::testenv::TestEnv;

fn run(env: &mut TestEnv, words: &[&str]) -> String {
    let (out, res) = env.run(words);
    res.unwrap_or_else(|e| panic!("{words:?}: {e:#}"));
    out
}

fn view(env: &mut TestEnv, words: &[&str]) -> HostView {
    let mut line = vec!["manage", "view", "--json"];
    line.extend_from_slice(words);
    let out = run(env, &line);
    let mut v: View = serde_json::from_str(&out).unwrap_or_else(|e| panic!("decoding {out:?}: {e}"));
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
            assistant("s1", "old", 100, 50).replace("\"sessionId\"", "\"isSidechain\":true,\"agentId\":\"s1\",\"sessionId\"")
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
    let (w, l, old, sub) = (by_id("sess-w"), by_id("sess-l"), by_id("old"), by_id("agent-s1"));
    assert_eq!((w.agent.as_str(), w.state), ("worker", SessionState::Running));
    assert_eq!((l.agent.as_str(), l.state, l.stale), ("", SessionState::Running, false));
    assert_eq!((old.state, old.stale, old.title.as_str()), (SessionState::Dormant, true, "Old work"));
    assert_eq!(sub.parent_session, "old");

    // A call written twice counts once, with its newest counts; the context
    // is the last call's prompt.
    let u = old.usage.as_ref().expect("old's usage");
    assert_eq!(
        (u.tokens.calls, u.tokens.input, u.tokens.output, u.tokens.cache_read, u.context_tokens),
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
    assert!(h.agents.iter().any(|a| a.name == "worker"), "{:?}", h.agents);

    // For a person: a summary. (The subagent ended with its parent, and is
    // still 40 days old; `old` was just written.)
    let text = run(&mut env, &["manage", "view", "--local"]);
    assert!(text.contains("sessions: 4 (2 running, 1 dormant, 1 ended); 1 stale"), "{text}");
    assert!(text.contains("in 4 model calls"), "{text}");
}

#[test]
fn test_manage_view_reads_llm_exps_usage_snapshot() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();
    // No snapshot: no limits, and the summary says nothing of them.
    assert_eq!(view(&mut env, &["--local"]).llm_usage, None);
    assert!(!run(&mut env, &["manage", "view", "--local"]).contains("limits:"));

    let path = format!("{home}/.cache/llm-exp/usage-snapshot.json");
    std::fs::create_dir_all(format!("{home}/.cache/llm-exp")).unwrap();
    write_test_file(
        &path,
        r#"{"captured_at": "2026-03-04T12:32:54-06:00",
            "claude": {"plan": "max", "session": {"pct": 7, "reset_at": "2026-03-04T23:00:00Z"},
                       "week_all": {"pct": 22}, "week_model": {"pct": 12}, "model_name": "Fable"}}"#,
    );
    let u = view(&mut env, &["--local"]).llm_usage.expect("the snapshot");
    assert_eq!((u.path.as_str(), u.error.as_str()), (path.as_str(), ""));
    let c = u.claude.expect("claude's limits");
    assert_eq!((c.session.pct, c.session.reset_at.as_str()), (7, "2026-03-04T23:00:00Z"));
    let text = run(&mut env, &["manage", "view", "--local"]);
    assert!(
        text.contains("limits:   claude max: session 7%, week 22%, week fable 12% (fetched "),
        "{text}"
    );

    // A file that isn't a snapshot is shown with why.
    write_test_file(&path, "not json");
    let u = view(&mut env, &["--local"]).llm_usage.expect("the file, with its error");
    assert!(u.error.starts_with("not an llm-exp usage snapshot"), "{u:?}");
}

#[test]
fn test_manage_untrack_and_track() {
    crate::require_termd!();
    let mut env = setup();

    // A running session is refused unless forced; an unknown one is an error.
    let (_, res) = env.run(&["manage", "untrack", "sess-l"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("claude:sess-l is running") && err.contains("--force"), "{err}");
    let (_, res) = env.run(&["manage", "untrack", "nope"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("no session nope"));
    let (_, res) = env.run(&["manage", "untrack"]);
    assert!(res.is_err());

    // By what they are: --dry-run changes nothing, and the running ones stay.
    let pick = ["manage", "untrack", "--older-than", "30d", "--state", "dormant,ended"];
    let mut dry = pick.to_vec();
    dry.push("--dry-run");
    let out = run(&mut env, &dry);
    assert!(out.contains("Would untrack 2 sessions") && out.contains("claude:old"), "{out}");
    assert!(env.store().untracked_sessions().unwrap().is_empty());
    let out = run(&mut env, &pick);
    assert!(out.contains("Untracked 2 sessions"), "{out}");

    // The session and its subagent are out of the view, unless asked for.
    let h = view(&mut env, &["--local"]);
    assert_eq!(h.sessions.len(), 2, "{:?}", h.sessions);
    assert_eq!(h.data.untracked, 2);
    let h = view(&mut env, &["--local", "--untracked"]);
    assert_eq!(h.sessions.iter().filter(|s| s.untracked).count(), 2);
    assert!(std::path::Path::new(&h.sessions.iter().find(|s| s.session_id == "old").unwrap().path).exists());
    assert!(run(&mut env, &pick).contains("No sessions to untrack"));

    let (_, res) = env.run(&["manage", "track"]);
    assert!(res.is_err());
    assert!(run(&mut env, &["manage", "track", "claude:old"]).contains("Tracking 1 session again"));
    assert!(run(&mut env, &["manage", "track", "--all"]).contains("Tracking 1 session again"));
    assert_eq!(view(&mut env, &["--local"]).sessions.len(), 4);

    // By name, a session takes its subagents along.
    assert!(run(&mut env, &["manage", "untrack", "ol"]).contains("Untracked 2 sessions"));
    assert!(run(&mut env, &["manage", "untrack", "sess-l", "--force"]).contains("Untracked 1 session"));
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
    assert!(out.starts_with("Backed up to ") && out.contains("/backups/rmuxai-"), "{out}");
    assert_eq!(view(&mut env, &["--local"]).data.backups.len(), 1);

    let (_, res) = env.run(&["manage", "prune"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--older-than"));

    let out = run(&mut env, &["manage", "prune", "--older-than", "30d", "--dry-run"]);
    assert!(out.contains("command_log      3") && out.contains("Would delete "), "{out}");
    assert_eq!(view(&mut env, &["--local"]).data.backups.len(), 1, "a dry run backs nothing up");

    // The departed agent's log is new, so --logs leaves it; a cutoff in the
    // future takes it, and never the recorded worker's.
    let out = run(&mut env, &["manage", "prune", "--older-than", "30d", "--logs"]);
    assert!(out.contains("Backed up to ") && out.contains("command_log      3") && out.contains("Deleted "), "{out}");
    assert!(!out.contains("log file"), "{out}");
    let h = view(&mut env, &["--local"]);
    assert_eq!((h.data.backups.len(), h.data.departed_logs), (2, 1));
    let out = run(&mut env, &["manage", "prune", "--older-than", "2999-01-01", "--logs", "--no-backup"]);
    assert!(out.contains("1 log file of departed agents"), "{out}");
    assert!(!std::path::Path::new(&format!("{logs}/departed.log")).exists());
    assert!(std::path::Path::new(&format!("{logs}/worker.log")).exists());

    // --keep deletes only this command's older backups.
    let dir = format!("{}/backups", env.ctx.data_dir());
    write_test_file(&format!("{dir}/rmuxai-before-rust-20261120.db"), "kept by hand");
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
    assert_eq!(h.sessions.len(), 1, "the newest session only: {:?}", h.sessions);
    assert_eq!(env.store().list_commands(&Default::default()).unwrap().len(), 0, "serving a view logs no command");
    // Two older groups: the worker's or the person's, and `old` with its subagent.
    assert_eq!(h.sessions_omitted, 2);

}

/// A host that doesn't serve manage is an error naming the op.
#[test]
fn test_manage_view_of_a_host_without_the_op() {
    crate::require_termd!();
    let mut env = setup();
    if env.serve_as_h1_with(&[agent_bus::OP_LIST]).is_none() {
        return;
    }
    let (_, res) = env.run(&["manage", "view", "--host", "h1"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.contains("manage"), "{err}");
}

#[test]
fn test_agent_row_export_round_trip_and_parity() {
    crate::require_termd!();
    // 1. Pure fixture round-trip: every wall-relevant field of export::Agent <-> AgentRow.
    let exp = agent_export::Agent {
        name: "worker".into(),
        host: "hub".into(),
        kind: agent_export::KIND_TERMD.into(),
        parent: "lead".into(),
        backend: "claude".into(),
        model: "claude-opus-5-5".into(),
        session: "agent-worker".into(),
        namespace: "agents".into(),
        cwd: "/home/user/dev/app".into(),
        created_at: Time::parse_rfc3339("2026-12-04T09:00:00Z").unwrap(),
        live: true,
        attached: Some(true),
        resumable: Some(false),
        status: "waiting".into(),
        end_reason: String::new(),
        event: "PermissionRequest".into(),
        detail: "permission: Bash: cargo test".into(),
        tool: "Bash".into(),
        tool_input: r#"{"command":"cargo test"}"#.into(),
        status_at: Time::parse_rfc3339("2026-12-04T10:01:02.25Z").unwrap(),
        session_id: "5f0c1234-1111-2222-3333-444455556666".into(),
        transcript: "/home/user/.claude/projects/-home-user-dev-app/5f0c1234.jsonl".into(),
        dialect: "claude".into(),
        transcript_size: 48_211,
        transcript_mtime: Time::parse_rfc3339("2026-12-04T10:01:02.5Z").unwrap(),
        adopted: false,
        ..agent_export::Agent::default()
    };

    let row = agent_manage::AgentRow {
        name: exp.name.clone(),
        parent: exp.parent.clone(),
        backend: exp.backend.clone(),
        model: exp.model.clone(),
        session: exp.session.clone(),
        namespace: exp.namespace.clone(),
        status: exp.status.clone(),
        end_reason: exp.end_reason.clone(),
        detail: exp.detail.clone(),
        event: exp.event.clone(),
        tool: exp.tool.clone(),
        tool_input: exp.tool_input.clone(),
        since: exp.status_at.utc().format_rfc3339_nano(),
        status_at: exp.status_at.utc().format_rfc3339_nano(),
        created_at: exp.created_at.utc().format_rfc3339_nano(),
        held: 0,
        session_id: exp.session_id.clone(),
        transcript: exp.transcript.clone(),
        harness: exp.dialect.clone(),
        transcript_size: exp.transcript_size,
        transcript_mtime: exp.transcript_mtime.utc().format_rfc3339_nano(),
        cwd: exp.cwd.clone(),
        flags: Vec::new(),
        live: exp.live,
        attached: exp.attached,
        resumable: exp.resumable.unwrap_or(false),
        adopted: exp.adopted,
    };
    let wire = serde_json::to_string(&row).unwrap();
    let decoded: agent_manage::AgentRow = serde_json::from_str(&wire).unwrap();
    assert_eq!(decoded, row);

    let back = agent_export::Agent {
        name: decoded.name,
        host: exp.host.clone(),
        kind: agent_export::KIND_TERMD.into(),
        parent: decoded.parent,
        backend: decoded.backend,
        model: decoded.model,
        session: decoded.session,
        namespace: decoded.namespace,
        cwd: decoded.cwd,
        created_at: Time::parse_rfc3339(&decoded.created_at).unwrap(),
        live: decoded.live,
        attached: decoded.attached,
        resumable: Some(decoded.resumable),
        status: decoded.status,
        end_reason: decoded.end_reason,
        event: decoded.event,
        detail: decoded.detail,
        tool: decoded.tool,
        tool_input: decoded.tool_input,
        status_at: Time::parse_rfc3339(&decoded.status_at).unwrap(),
        session_id: decoded.session_id,
        transcript: decoded.transcript,
        dialect: decoded.harness,
        transcript_size: decoded.transcript_size,
        transcript_mtime: Time::parse_rfc3339(&decoded.transcript_mtime).unwrap(),
        adopted: decoded.adopted,
        ..agent_export::Agent::default()
    };
    assert_eq!(back, exp);

    // 2. Live store parity: agent export --json vs agent manage view --local --only agents --json.
    // Use an agy agent with a live termd session and transcript file on disk so both export
    // (last hook report) and manage view (resolved status) observe the same live waiting state.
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

    let exp_out = run(&mut env, &["export", "--json"]);
    let snap: agent_export::Snapshot = serde_json::from_str(&exp_out).unwrap();
    let exp_w = snap.agents.iter().find(|a| a.name == "helper").unwrap();
    let h = view(&mut env, &["--local", "--only", "agents"]);
    let row_w = h.agents.iter().find(|a| a.name == "helper").unwrap();

    assert_eq!(row_w.name, exp_w.name);
    assert_eq!(row_w.parent, exp_w.parent);
    assert_eq!(row_w.backend, exp_w.backend);
    assert_eq!(row_w.session, exp_w.session);
    assert_eq!(row_w.namespace, exp_w.namespace);
    assert_eq!(row_w.cwd, exp_w.cwd);
    assert_eq!(row_w.live, exp_w.live);
    assert_eq!(row_w.attached, exp_w.attached);
    assert_eq!(row_w.attached, Some(true));
    assert_eq!(row_w.status, exp_w.status);
    assert_eq!(row_w.session_id, exp_w.session_id);
    assert_eq!(row_w.transcript, exp_w.transcript);
    assert_eq!(row_w.harness, exp_w.dialect);
    assert_eq!(row_w.harness, "agy");
    assert_eq!(row_w.transcript_size, exp_w.transcript_size);
    assert!(row_w.transcript_size > 0);
    assert!(!row_w.transcript_mtime.is_empty());
    assert_eq!(row_w.tool, exp_w.tool);
    assert_eq!(row_w.tool_input, exp_w.tool_input);
    assert_eq!(row_w.event, exp_w.event);
    assert!(!row_w.status_at.is_empty());
    assert!(!row_w.created_at.is_empty());

    assert_eq!(h.messages.len(), 1);
    assert_eq!(snap.messages.len(), 1);
    assert_eq!(h.messages[0].msg, snap.messages[0].msg);
    assert_eq!(h.messages[0].from, snap.messages[0].from);
    assert_eq!(h.messages[0].to, snap.messages[0].to);
    assert_eq!(h.messages[0].state, snap.messages[0].state);
    assert_eq!(h.messages[0].preview, snap.messages[0].preview);
}

#[test]
fn test_manage_view_each_slice_alone_and_older_peer() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();
    // Seed friction, command history, message backlog, and llm-exp usage snapshot so
    // every single slice has observable non-empty data.
    let mut fr = agent_store::Friction {
        kind: "bug".into(),
        summary: "slice test friction".into(),
        filed_by: "worker".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    env.store().add_friction(&mut fr).unwrap();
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
    let (_, res) = env.run(&["manage", "view", "--local", "--only", "bogus"]);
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

    // Combined slices & plain-text render omits unrequested sections.
    let text = run(&mut env, &["manage", "view", "--local", "--only", "agents,friction"]);
    assert!(text.contains("agents:") && text.contains("friction:"), "{text}");
    assert!(!text.contains("sessions:") && !text.contains("data:") && !text.contains("limits:"), "{text}");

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
    assert_eq!(raw.messages.len(), 1, "spoofed message dropped: {:?}", raw.messages);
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
