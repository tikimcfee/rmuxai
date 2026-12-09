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
        ended_at: String::new(),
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

#[test]
fn test_manage_view_fetches_tasks_and_decisions_via_tasks_op() {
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
    run(
        &mut hub,
        &[
            "decide",
            "ask",
            "Ship both pages together?",
            "--task",
            "hub-t1",
            "--block",
            "--opt",
            "A:Both",
            "--opt",
            "B:Tasks only",
            "--rec",
            "A",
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
    assert!(v.decisions.is_empty(), "decisions slice not requested");

    // --only decisions fetches only decisions and skips per-host scans.
    let raw = run(
        &mut hub,
        &["manage", "view", "--only", "decisions", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.hosts.is_empty());
    assert_eq!(v.tasks_host, "hub");
    assert!(v.tasks.is_empty());
    assert_eq!(v.decisions.len(), 1);
    assert_eq!(v.decisions[0].id, "hub-d1");
    assert_eq!(v.decisions[0].item_id, "hub-t1");
    assert!(v.decisions[0].blocking);
    assert_eq!(v.decisions[0].options.len(), 2);

    // --only agents skips the task store completely.
    let raw = run(
        &mut hub,
        &["manage", "view", "--local", "--only", "agents", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert_eq!(v.hosts.len(), 1);
    assert!(v.tasks_host.is_empty() && v.tasks.is_empty() && v.decisions.is_empty());

    // Plain-text render includes fleet tasks/decisions summary.
    let text = run(&mut hub, &["manage", "view", "--only", "tasks,decisions"]);
    assert!(text.contains("fleet tasks (store hub)"), "{text}");
    assert!(text.contains("tasks:"), "{text}");
    assert!(text.contains("decisions: 1 open (1 total)"), "{text}");

    // 2. Remote leaf host over TestBus via 1c serves/tasks discovery + OP_TASKS.
    let bus = crate::require_bus!(crate::cli::testenv::TestBus::start());
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    let hub_conn = agent_bus::connect_local(&bus_dir, &bus_host).unwrap();
    let hub_handler = std::sync::Arc::new(agent_service::new_rpc_handler(
        std::sync::Arc::clone(hub.service()),
    ));
    let _srv = agent_bus::serve_rpc(
        &hub_conn,
        &bus_host,
        hub_handler,
        &[agent_bus::OP_TASKS],
    )
    .unwrap();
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

    let raw = run(
        &mut leaf,
        &["manage", "view", "--only", "tasks,decisions", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.hosts.is_empty());
    assert_eq!(v.tasks_host, bus_host);
    assert!(v.tasks_error.is_empty(), "{}", v.tasks_error);
    assert_eq!(v.tasks.len(), 1);
    assert_eq!(v.tasks[0].id, "hub-t1");
    assert_eq!(v.decisions.len(), 1);
    assert_eq!(v.decisions[0].id, "hub-d1");

    // 3. Leaf with no bus sets tasks_error / decisions_error per slice without failing manage view.
    leaf.no_bus();
    let raw = run(&mut leaf, &["manage", "view", "--only", "tasks", "--json"]);
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(v.tasks_host.is_empty());
    assert!(
        !v.tasks_error.is_empty(),
        "expected tasks_error when no task store is reachable"
    );
    assert!(
        v.decisions_error.is_empty(),
        "decisions slice was not requested"
    );

    let raw = run(
        &mut leaf,
        &["manage", "view", "--only", "decisions", "--json"],
    );
    let v: agent_manage::View = serde_json::from_str(&raw).unwrap();
    assert!(
        !v.decisions_error.is_empty(),
        "expected decisions_error when no task store is reachable"
    );
    assert!(v.tasks_error.is_empty(), "tasks slice was not requested");
    assert_eq!(
        v.stage_display,
        Some(false),
        "private test socket dir has no active display"
    );

    // 4. --host with fleet slices is refused loudly rather than returning an empty view.
    for only in ["tasks", "decisions", "agents,tasks"] {
        let (_, res) = leaf.run(&["manage", "view", "--host", "hub", "--only", only]);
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
fn test_task_and_decision_wire_parity() {
    let now = agent_bus::Time::date_utc(2026, 12, 4, 15, 0, 0, 0);
    let task_item = agent_bus::TaskItem {
        id: "hub-t17".into(),
        title: "Shared model tasks".into(),
        body: "Wire View and Model".into(),
        state: agent_bus::TaskState::Blocked,
        prev_state: Some(agent_bus::TaskState::InProgress),
        blocked_reason: "waiting on hub-d4".into(),
        blocked_by_decision: true,
        parent_id: "hub-t1".into(),
        source: "rmuxai".into(),
        target_hosts: vec!["hub".into(), "laptop".into()],
        installed_hosts: vec!["hub".into()],
        owner: "worker@hub".into(),
        claim_host: "hub".into(),
        claim_agent: "worker".into(),
        assigned_by: "lead@hub".into(),
        claimed_at: now,
        self_claimed: false,
        claim_run_id: 7,
        green_revision: "abcdef1234567890".into(),
        landed_revision: String::new(),
        priority: 1,
        created_by: "lead@hub".into(),
        created_at: now,
        updated_at: now,
        closed_at: agent_bus::Time::zero(),
        version: 4,
    };
    let dec = agent_bus::Decision {
        id: "hub-d4".into(),
        item_id: "hub-t17".into(),
        kind: agent_bus::DecisionKind::Install,
        blocking: true,
        question: "Install on laptop now?".into(),
        question_sha256: "deadbeef".into(),
        options: vec![agent_bus::DecisionOption {
            key: "A".into(),
            label: "Yes".into(),
            detail: "after tests".into(),
        }],
        recommendation: "A".into(),
        needs: agent_bus::DecisionNeeds::Person,
        asked_by: "worker@hub".into(),
        asked_at: now,
        status: agent_bus::DecisionStatus::Answered,
        answer_verbatim: "Yes, install now.".into(),
        answer_kind: agent_bus::AnswerKind::Verbatim,
        chosen_option: "A".into(),
        answered_by: "person@hub".into(),
        answered_host: "hub".into(),
        answered_at: now,
        proof_kind: Some(agent_bus::ProofKind::Relayed),
        relayed_from_host: "phone".into(),
        relayed_msg_ref: "hub:42".into(),
        recorded_after_fact: true,
        relayed_msg_at: now,
        note_count: 2,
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
        decisions: vec![dec.clone()],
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
    let dd = agent_bus::DecisionDetail {
        decision: dec.clone(),
        notes: vec![agent_bus::DecisionNote {
            id: 1,
            decision_id: "hub-d4".into(),
            author: "lead@hub".into(),
            host: "hub".into(),
            body: "operator confirmed".into(),
            created_at: now,
        }],
        shared_msg_decisions: vec!["hub-d5".into()],
    };

    let m_td: agent_manage::TaskDetail =
        serde_json::from_str(&serde_json::to_string(&td).unwrap()).unwrap();
    assert_eq!(m_td.item.id, "hub-t17");
    assert_eq!(m_td.item.state, "blocked");
    assert_eq!(m_td.item.prev_state, "in_progress");
    assert!(m_td.item.blocked_by_decision);
    assert_eq!(m_td.item.source, "rmuxai");
    assert_eq!(m_td.item.installed_hosts, vec!["hub"]);
    assert_eq!(m_td.item.owner, "worker@hub");
    assert_eq!(m_td.item.version, 4);
    assert_eq!(m_td.refs.len(), 1);
    assert_eq!(m_td.refs[0].line, "task-model2");
    assert_eq!(m_td.deps.len(), 1);
    assert_eq!(m_td.deps[0].depends_on, "hub-t6");
    assert_eq!(m_td.decisions.len(), 1);
    assert_eq!(m_td.notes.len(), 1);
    assert_eq!(m_td.installs.len(), 1);
    assert_eq!(m_td.artifacts.len(), 1);
    assert_eq!(
        m_td.registered_check.as_ref().unwrap().name,
        "rmuxai-check"
    );
    assert_eq!(m_td.registered_source_dir, "/srv/rmuxai");
    assert_eq!(
        m_td.install_skips.get("laptop").map(String::as_str),
        Some("local changes on running build")
    );

    let m_dd: agent_manage::DecisionDetail =
        serde_json::from_str(&serde_json::to_string(&dd).unwrap()).unwrap();
    assert_eq!(m_dd.decision.id, "hub-d4");
    assert_eq!(m_dd.decision.kind, "install");
    assert_eq!(m_dd.decision.needs, "person");
    assert_eq!(m_dd.decision.status, "answered");
    assert_eq!(m_dd.decision.proof_kind, "relayed");
    assert_eq!(m_dd.decision.answer_kind, "verbatim");
    assert_eq!(m_dd.decision.relayed_from_host, "phone");
    assert_eq!(m_dd.decision.relayed_msg_ref, "hub:42");
    assert!(m_dd.decision.recorded_after_fact);
    assert!(!m_dd.decision.relayed_msg_at.is_empty());
    assert_eq!(m_dd.notes.len(), 1);
    assert_eq!(m_dd.shared_msg_decisions, vec!["hub-d5"]);
}

#[test]
fn test_manage_view_departed_and_recorded_ended_round_trip_and_older_peer() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();

    // 1. Recorded-ended agent (live: true, status: "ended", end_reason: "quit", attached: Some(false), resumable: true).
    let rec_transcript = format!("{home}/.claude/projects/-home-user-dev/11111111-2222-3333-4444-555555555555.jsonl");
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
    let dep_transcript = format!("{home}/.gemini/antigravity-cli/brain/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/transcript.jsonl");
    std::fs::create_dir_all(format!("{home}/.gemini/antigravity-cli/brain/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")).unwrap();
    write_test_file(
        &dep_transcript,
        "{\"type\":\"prompt\",\"text\":\"bye\"}\n",
    );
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
    assert!(without.agents.iter().all(|a| a.live), "{:?}", without.agents);
    assert!(without.agents.iter().any(|a| a.name == "ended-rec"));
    assert!(!without.agents.iter().any(|a| a.name == "gone"));

    // With --departed: round-trip parity against `agent export --json --all` for BOTH agents.
    let exp_out = run(&mut env, &["export", "--json", "--all"]);
    let snap: agent_export::Snapshot = serde_json::from_str(&exp_out).unwrap();
    let exp_rec = snap.agents.iter().find(|a| a.name == "ended-rec" && a.live).unwrap();
    let exp_gone = snap.agents.iter().find(|a| a.name == "gone" && !a.live).unwrap();

    let with_dep = view(&mut env, &["--local", "--only", "agents", "--departed"]);
    let row_rec = with_dep.agents.iter().find(|a| a.name == "ended-rec").unwrap();
    let row_gone = with_dep.agents.iter().find(|a| a.name == "gone").unwrap();
    let reborn_rows: Vec<_> = with_dep.agents.iter().filter(|a| a.name == "reborn").collect();
    assert_eq!(reborn_rows.len(), 1, "reborn must not duplicate as departed: {reborn_rows:?}");
    assert!(reborn_rows[0].live);

    // Recorded-ended agent: live == true, status == ended, ended_at empty, resumable == true.
    assert!(row_rec.live && exp_rec.live);
    assert_eq!(row_rec.status, "ended");
    assert_eq!(row_rec.status, exp_rec.status);
    assert_eq!(row_rec.end_reason, "quit");
    assert_eq!(row_rec.end_reason, exp_rec.end_reason);
    assert_eq!(row_rec.ended_at, "");
    assert!(exp_rec.ended_at.is_zero());
    assert_eq!(row_rec.attached, Some(false));
    assert_eq!(row_rec.attached, exp_rec.attached);
    assert!(row_rec.resumable);
    assert_eq!(Some(row_rec.resumable), exp_rec.resumable);
    assert_eq!(row_rec.parent, exp_rec.parent);
    assert_eq!(row_rec.backend, exp_rec.backend);
    assert_eq!(row_rec.model, exp_rec.model);
    assert_eq!(row_rec.session, exp_rec.session);
    assert_eq!(row_rec.namespace, exp_rec.namespace);
    assert_eq!(row_rec.cwd, exp_rec.cwd);
    assert_eq!(row_rec.session_id, exp_rec.session_id);
    assert_eq!(row_rec.transcript, exp_rec.transcript);
    assert_eq!(row_rec.harness, exp_rec.dialect);
    assert_eq!(row_rec.transcript_size, exp_rec.transcript_size);
    assert_eq!(row_rec.created_at, exp_rec.created_at.utc().format_rfc3339_nano());

    // Departed agent: live == false, ended_at set, resumable == false, attached == Some(false).
    assert!(!row_gone.live && !exp_gone.live);
    assert_eq!(row_gone.status, "ended");
    assert_eq!(row_gone.status, exp_gone.status);
    assert_eq!(row_gone.end_reason, "closed");
    assert_eq!(row_gone.end_reason, exp_gone.end_reason);
    assert!(!row_gone.ended_at.is_empty());
    assert_eq!(row_gone.ended_at, exp_gone.ended_at.utc().format_rfc3339_nano());
    assert_eq!(row_gone.attached, Some(false));
    assert_eq!(row_gone.attached, exp_gone.attached);
    assert!(!row_gone.resumable);
    assert_eq!(Some(row_gone.resumable), exp_gone.resumable);
    assert_eq!(row_gone.parent, exp_gone.parent);
    assert_eq!(row_gone.backend, exp_gone.backend);
    assert_eq!(row_gone.model, exp_gone.model);
    assert_eq!(row_gone.session, exp_gone.session);
    assert_eq!(row_gone.namespace, exp_gone.namespace);
    assert_eq!(row_gone.cwd, exp_gone.cwd);
    assert_eq!(row_gone.session_id, exp_gone.session_id);
    assert_eq!(row_gone.transcript, exp_gone.transcript);
    assert_eq!(row_gone.harness, exp_gone.dialect);
    assert_eq!(row_gone.transcript_size, exp_gone.transcript_size);
    assert_eq!(row_gone.created_at, exp_gone.created_at.utc().format_rfc3339_nano());

    // Plain-text summary separates departed count from live count.
    let text = run(&mut env, &["manage", "view", "--local", "--only", "agents", "--departed"]);
    assert!(text.contains("; 1 departed"), "{text}");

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
    let old_h = view(&mut env, &["--host", "h1", "--only", "agents", "--departed"]);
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
                created_at: base + chrono::TimeDelta::seconds(i as i64),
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
        assert!(!dep.contains(&old), "oldest departed {old} should be omitted");
    }
    let text = run(&mut env, &["manage", "view", "--local", "--only", "agents", "--departed"]);
    assert!(text.contains("200 departed (5 omitted)"), "{text}");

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
        let (_, res) = env.run(words);
        let err = format!("{:#}", res.unwrap_err());
        assert!(err.contains(want), "{words:?}: got {err:?}, want {want:?}");
    }
    // Naming only this host never dials the bus.
    let raw_local = run(&mut env, &["manage", "view", "--hosts", "local", "--only", "agents", "--json"]);
    let v_local: View = serde_json::from_str(&raw_local).unwrap();
    assert_eq!(v_local.hosts.len(), 1);
    assert_eq!(v_local.hosts[0].host, "local");
    assert!(v_local.hosts[0].reachable);
    assert!(!env.dialed_forbidden(), "--hosts local must not dial the bus");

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
            "manage",
            "view",
            "--hosts",
            "h1,h2",
            "--only",
            "agents",
            "--fresh",
            "--json",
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
    assert!(!v.hosts[2].reachable && !v.hosts[2].error.is_empty(), "{:?}", v.hosts[2]);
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

    // Fleet slices (tasks, decisions) are included as before when --hosts is given.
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
        },
    )
    .unwrap();
    run(&mut env, &["task", "create", "Wall host filter task"]);
    run(
        &mut env,
        &["decide", "ask", "Keep fleet slices?", "--task", "local-t1"],
    );
    let raw = run(
        &mut env,
        &[
            "manage",
            "view",
            "--hosts",
            "h1",
            "--only",
            "agents,tasks,decisions",
            "--fresh",
            "--json",
        ],
    );
    let v: View = serde_json::from_str(&raw).unwrap();
    let names: Vec<&str> = v.hosts.iter().map(|h| h.host.as_str()).collect();
    assert_eq!(names, vec!["h1"]);
    assert_eq!(v.tasks.len(), 1);
    assert_eq!(v.decisions.len(), 1);
    assert_eq!(
        (
            c1.load(Ordering::SeqCst),
            c2.load(Ordering::SeqCst),
            c3.load(Ordering::SeqCst)
        ),
        (4, 2, 1)
    );
}
