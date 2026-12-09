//! Go: internal/cli/remote_ops_test.go. The Go's fakeClaude records the
//! session a resume continues; here the agent's launch.sh says it
//! (resume_all_test::launched_resume), and the claude CLI is testenv's
//! stand-in.

use agent_backend::EndReason;
use agent_bus::{Context, ResumeRequest};
use agent_service::{AGENT_STATUS_ENDED, AGENT_STATUS_PROCESSING, StatusReport};
use agent_store::{Agent, MESSAGE_STATUS_PENDING, Message, Time};

use super::logs::logs_test::{TEST_TRANSCRIPT, hook_transcript, setup_logs, write_test_file};
use super::remote_ops::{LogsChunk, fit_logs};
use super::resume;
use super::resume_all_test::launched_resume;
use super::spawn_continue_test::{claude_transcript, setup_continue};
use super::testenv::{TestEnv, parse_args, temp_dir};

fn chunk(text: &str, session: bool) -> LogsChunk {
    LogsChunk {
        text: text.into(),
        session,
        n: 0,
    }
}

// agent logs name@host prints what agent logs prints on that host, with the
// same flags, and its hint.
#[test]
fn test_remote_logs_match_local() {
    crate::require_termd!();
    let mut env = setup_logs();
    crate::require_bus!(env.serve_as_h1());
    let dir = temp_dir("agent-cli-logs-");
    let path = dir
        .path()
        .join("sess-1.jsonl")
        .to_string_lossy()
        .into_owned();
    write_test_file(&path, TEST_TRANSCRIPT);
    hook_transcript(&env, &path);

    for flags in [
        vec!["--lines", "50"],
        vec!["--lines", "1", "--full"],
        vec!["--lines", "50", "--json"],
        vec!["--lines", "2", "--terminal"],
        // Read in parts: the other host picks the events (t35d).
        vec!["--talk"],
        vec!["--grep", "test", "--start", "1", "--lines", "1"],
        vec!["--since", "2000-01-01T00:00:00Z", "--json"],
    ] {
        // Over the bus, logs come as that host's --scrub prints them (its terminal log as
        // redacted lines, the same text when they hold no secret).
        let mut local_line = vec!["logs", "worker"];
        local_line.extend(flags.iter().copied());
        if !flags.contains(&"--terminal") {
            local_line.push("--scrub");
        }
        env.take_err();
        let (local, res) = env.run(&local_line);
        res.unwrap_or_else(|e| panic!("{flags:?}: local: {e:#}"));
        let local_hints = env.take_err();
        let mut remote_line = vec!["logs", "worker@h1"];
        remote_line.extend(flags.iter().copied());
        let (remote, res) = env.run(&remote_line);
        res.unwrap_or_else(|e| panic!("{flags:?}: remote: {e:#}"));
        let remote_hints = env.take_err();
        assert_eq!(
            (remote, remote_hints),
            (local, local_hints),
            "{flags:?} differs"
        );
    }
}

// With no transcript, logs falls back to the terminal log and says why, on
// either host.
#[test]
fn test_remote_logs_hint() {
    crate::require_termd!();
    let mut env = setup_logs();
    crate::require_bus!(env.serve_as_h1());
    write_test_file(&env.cfg.log_path("worker"), "line one\r\nline two\r\n");

    let (out, res) = env.run(&["logs", "worker@h1"]);
    res.unwrap_or_else(|e| panic!("{e:#}"));
    let hints = env.take_err();
    assert!(
        out == "line one\nline two\n"
            && hints.contains("printing worker's terminal log: no transcript recorded for it"),
        "remote logs = {out:?}, hint {hints:?}"
    );
}

// A log too big for a bus message keeps its newest lines and says how much
// was left out.
#[test]
fn test_remote_logs_truncated() {
    crate::require_termd!();
    let mut env = setup_logs();
    crate::require_bus!(env.serve_as_h1());
    let mut b = String::new();
    for i in 0..40_000 {
        b += &format!("terminal line {i:06} {}\r\n", "x".repeat(20));
    }
    write_test_file(&env.cfg.log_path("worker"), &b);

    let (out, res) = env.run(&["logs", "worker@h1", "--terminal", "--lines", "40000"]);
    res.unwrap_or_else(|e| panic!("{e:#}"));
    let tail = format!("terminal line 039999 {}\n", "x".repeat(20));
    assert!(
        out.len() <= agent_bus::MAX_LOGS_REPLY && out.ends_with(&tail),
        "remote logs: {} bytes, want at most {} ending with the last line",
        out.len(),
        agent_bus::MAX_LOGS_REPLY
    );
    assert!(
        out.starts_with("terminal line "),
        "remote logs start mid-line: {:?}",
        &out[..out.len().min(40)]
    );
    let hints = env.take_err();
    assert!(
        hints.contains("were cut to fit a bus message: the oldest"),
        "no word of the cut: {hints:?}"
    );
}

#[test]
fn test_fit_logs() {
    let chunks = vec![
        chunk("S1\n", true),
        chunk("a1\n", false),
        chunk("a2\n", false),
        chunk("S2\n", true),
        chunk("b1\n", false),
        chunk("b2\n", false),
        chunk("b3\n", false),
    ];
    for (budget, want, dropped) in [
        // Each chunk takes 4 bytes encoded: "\n" escapes to two.
        (100, "S1\na1\na2\nS2\nb1\nb2\nb3\n", 0),
        (12, "S2\nb2\nb3\n", 12), // b2's session line is put back
        (16, "S2\nb1\nb2\nb3\n", 9),
        (20, "S2\nb1\nb2\nb3\n", 9), // a2 would need S1 too
        (24, "S1\na2\nS2\nb1\nb2\nb3\n", 3),
    ] {
        assert_eq!(
            fit_logs(&chunks, budget, false),
            (want.to_string(), dropped),
            "budget {budget}"
        );
    }

    // One chunk too big alone: text keeps its end, JSON drops it.
    let big = vec![chunk(&format!("{}end\n", "y".repeat(100)), false)];
    let (got, dropped) = fit_logs(&big, 60, true);
    assert!(
        !got.is_empty() && got.ends_with("end\n") && dropped == 104 - got.len(),
        "text too big: {got:?}, {dropped} dropped"
    );
    assert_eq!(
        fit_logs(&big, 60, false),
        (String::new(), 104),
        "JSON line too big"
    );
    // Sizes count JSON escaping: quotes take two bytes each, 8 in all.
    let quoted = vec![chunk("\"\"\"\n", false), chunk("ok\n", false)];
    assert_eq!(fit_logs(&quoted, 8, false).0, "ok\n", "escaped size");
}

// agent resume name@host runs that host's resume: its refusals, and a resume
// it starts there.
#[test]
fn test_remote_resume() {
    crate::require_termd!();
    let mut c = setup_continue(None);
    let (home, dir) = (c.home.clone(), c.a.clone());
    let env = &mut c.env;

    // Not served: a host whose --remote-ops leaves resume out.
    let narrowed: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| *op != agent_bus::OP_RESUME)
        .collect();
    crate::require_bus!(env.serve_as_h1_with(&narrowed));
    let err = resume::run(&env.ctx, &parse_args("resume", &["worker@h1"])).expect_err("not served");
    let hints = env.take_err();
    assert!(
        format!("{err:#}").contains(r#"does it allow "resume""#)
            && hints.contains("--remote-ops leaves resume out"),
        "resume not served: err {err:#}, hint {hints:?}"
    );

    // Served by default.
    let svc = std::sync::Arc::clone(env.service());
    env.serve_svc_as("h1", svc, agent_bus::DEFAULT_REMOTE_OPS);
    // Refusals are the serving host's resume's own.
    for name in ["worker", "ghost"] {
        let local = resume::run(&env.ctx, &parse_args("resume", &[name])).expect_err("refused");
        let remote_target = format!("{name}@h1");
        let remote =
            resume::run(&env.ctx, &parse_args("resume", &[&remote_target])).expect_err("refused");
        let want = format!(
            "h1 couldn't resume {name}: {}",
            format!("{local:#}").replacen(
                "(1 agent there: agent list)",
                "(1 agent there: agent list --host local)",
                1
            )
        );
        assert_eq!(format!("{remote:#}"), want, "resume {name}");
    }
    // --attach runs through the bus resume RPC first (no ssh fallback):
    // for a non-ended remote agent, the serving host refuses before attaching.
    let err = resume::run(&env.ctx, &parse_args("resume", &["worker@h1", "--attach"]))
        .expect_err("non-ended agent refused by remote resume RPC");
    assert!(
        format!("{err:#}").contains("h1 couldn't resume worker"),
        "resume --attach of non-ended remote agent: {err:#}"
    );

    let id = "11111111-2222-3333-4444-555555555555";
    let path = claude_transcript(&home, id, &dir, "", std::time::Duration::ZERO);
    env.store()
        .create_agent(&Agent {
            name: "done".into(),
            session_name: "rpc-cli-done".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "done",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: EndReason::from("quit"),
                transcript: path,
                ..Default::default()
            },
        )
        .unwrap();
    let wd = std::env::current_dir().unwrap();
    resume::run(&env.ctx, &parse_args("resume", &["done@h1"])).unwrap_or_else(|e| panic!("{e:#}"));
    let out = env.take_out();
    let want = format!(
        "Resumed agent done@h1 (session rpc-cli-done, backend claude) on session {id}, in {dir}.\n"
    );
    assert!(
        out.starts_with(&want),
        "remote resume printed:\n{out}\nwant it to start:\n{want}"
    );
    assert_eq!(launched_resume(env, "done"), id, "the session resumed");
    let a = env.store().get_agent("done").unwrap().expect("done");
    assert_eq!(a.cwd, dir, "want it started where its session ran");
    assert_eq!(
        std::env::current_dir().unwrap(),
        wd,
        "resume changed this process's directory: the bus serves requests concurrently"
    );
}

// A remote resume says which agent asks, as name@host, and the serving host
// resumes for any caller: an agent that didn't spawn it meets only the
// resume's own refusals, as a person does.
#[test]
fn test_remote_resume_any_caller() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    crate::require_bus!(env.serve_as_h1_with(agent_bus::DEFAULT_REMOTE_OPS));
    let handler = super::remote_ops::bus_handler(&env.ctx).unwrap();
    let resume_as = |by: &str| {
        let err = agent_bus::Handler::resume(
            &handler,
            &Context::background(),
            ResumeRequest {
                agent: "worker".into(),
                resumed_by: by.into(),
            },
        )
        .expect_err("worker isn't ended");
        format!("{err:#}")
    };
    let person = resume_as("");
    for by in ["lead@laptop", "lead@local"] {
        assert_eq!(resume_as(by), person, "{by} resuming worker");
    }
}

// The JSON lines a remote logs --json prints are whole: a cut never splits
// one.
#[test]
fn test_remote_logs_json_lines_whole() {
    let mut chunks = vec![chunk("{\"type\":\"session\"}\n", true)];
    for i in 0..50 {
        chunks.push(chunk(&format!("{{\"type\":\"event\",\"n\":{i}}}\n"), false));
    }
    let (out, dropped) = fit_logs(&chunks, 200, false);
    assert!(dropped > 0, "nothing was cut");
    let lines: Vec<&str> = out.trim_end_matches('\n').split('\n').collect();
    assert_eq!(
        lines[0], "{\"type\":\"session\"}",
        "want the session line put back"
    );
    for l in lines {
        assert!(
            serde_json::from_str::<serde_json::Value>(l).is_ok(),
            "line {l:?} isn't JSON"
        );
    }
}

// As for a remote spawn, --skip-permissions and --trust-workspace are
// refused for another host's agent before anything is sent: a peer never
// starts a process with its permission checks bypassed.
#[test]
fn test_remote_resume_refuses_permission_flags() {
    crate::require_termd!();
    let env = TestEnv::setup_cli();
    env.forbid_bus();
    for flag in ["--skip-permissions", "--trust-workspace"] {
        let err = resume::run(&env.ctx, &parse_args("resume", &["worker@h1", flag]))
            .expect_err("refused");
        assert_eq!(
            format!("{err:#}"),
            format!(
                "{flag} works only for an agent on this host: to resume worker with it, run agent resume on h1"
            )
        );
    }
}

// agent deliver name@host goes over the bus, under the respond op: messages
// are held on the agent's host, and a sender elsewhere had to ssh there to
// type them in (friction #42).
#[test]
fn test_remote_deliver() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    env.create_live_agent(&Agent {
        name: "dworker".into(),
        session_name: "rpc-cli-dworker".into(),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    });

    // Not served: a host whose --remote-ops leave out respond.
    crate::require_bus!(env.serve_as_h1_with(&[agent_bus::OP_LIST]));
    let (_, res) = env.run(&["deliver", "dworker@h1"]);
    let err = format!("{:#}", res.expect_err("not served"));
    assert!(err.contains("respond"), "respond not served: {err}");

    let svc = std::sync::Arc::clone(env.service());
    env.serve_svc_as("h1", svc, agent_bus::DEFAULT_REMOTE_OPS);
    let (out, res) = env.run(&["deliver", "dworker@h1"]);
    assert!(
        res.is_ok() && out == "Nothing is held for dworker@h1.\n",
        "nothing held: {out:?}, {res:?}"
    );
    env.service()
        .report(
            "dworker",
            StatusReport {
                status: AGENT_STATUS_PROCESSING,
                event: "UserPromptSubmit".into(),
                ..Default::default()
            },
        )
        .unwrap();
    env.store()
        .create_message(&mut Message {
            sender_id: "lead".into(),
            receiver_id: "dworker".into(),
            content: "[from lead@local] hi".into(),
            status: MESSAGE_STATUS_PENDING,
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let (out, res) = env.run(&["deliver", "dworker@h1"]);
    assert!(
        res.is_ok() && out.starts_with("Still holding 1 message for dworker@h1 (it is processing)"),
        "held for a busy agent: {out:?}, {res:?}"
    );
    // The same as here.
    let (local, res) = env.run(&["deliver", "dworker"]);
    assert!(
        res.is_ok() && out.replacen("dworker@h1", "dworker", 1) == local,
        "local deliver {local:?}, {res:?}; remote {out:?}"
    );
    // --wait is the agent's host's own deliverer.
    let (_, res) = env.run(&["deliver", "dworker@h1", "--wait"]);
    let err = format!("{:#}", res.expect_err("refused"));
    assert!(
        err.contains("runs on the agent's host"),
        "--wait over the bus: {err}"
    );
}

// agent cleanup name@host runs that host's cleanup (the Mac's friction #15):
// its lines come back under the host's name, its refusals are its own, the
// op is in the default --remote-ops, and the serving host's command log
// names who asked.
#[test]
fn test_remote_cleanup() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    for name in ["gone-a", "lead"] {
        env.store()
            .create_agent(&Agent {
                name: name.into(),
                session_name: format!("rpc-cli-{name}"),
                backend: "claude".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();
    }
    let cleanup_line = |names: &[&str]| super::cleanup::Args {
        dry_run: false,
        ended: false,
        args: names.iter().map(|s| s.to_string()).collect(),
    };

    // Not served: a host whose --remote-ops leaves cleanup out.
    let narrowed: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| *op != agent_bus::OP_CLEANUP)
        .collect();
    crate::require_bus!(env.serve_as_h1_with(&narrowed));
    let err = super::cleanup::run(&env.ctx, &cleanup_line(&["gone-a@h1"])).expect_err("not served");
    let (out, hints) = (env.take_out(), env.take_err());
    assert!(
        format!("{err:#}") == "1 of 1 cleanups failed"
            && out.starts_with("failed \"gone-a@h1\": ")
            && hints.contains("--remote-ops leaves cleanup out"),
        "cleanup not served: err {err:#}, out {out:?}, hint {hints:?}"
    );
    assert!(env.store().get_agent("gone-a").unwrap().is_some());

    // Served by default: that host cleans it up, and says so.
    assert!(agent_bus::DEFAULT_REMOTE_OPS.contains(&agent_bus::OP_CLEANUP));
    let svc = std::sync::Arc::clone(env.service());
    env.serve_svc_as("h1", svc, agent_bus::DEFAULT_REMOTE_OPS);
    super::cleanup::run(&env.ctx, &cleanup_line(&["gone-a@h1"]))
        .unwrap_or_else(|e| panic!("remote cleanup: {e:#}"));
    let out = env.take_out();
    assert!(
        out.starts_with("h1:\n  cleaned up \"gone-a\": "),
        "remote cleanup printed:\n{out}"
    );
    assert!(env.store().get_agent("gone-a").unwrap().is_none());
    let logged = env
        .store()
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    assert!(
        logged
            .iter()
            .any(|r| r.args == ["cleanup".to_string(), "gone-a".to_string()]
                && r.agent.starts_with("person@")
                && r.exit_code == 0),
        "no command log row for the remote cleanup: {:?}",
        logged
            .iter()
            .map(|r| (&r.agent, &r.args))
            .collect::<Vec<_>>()
    );

    // Its refusals: no such agent.
    let err = super::cleanup::run(&env.ctx, &cleanup_line(&["ghost@h1"])).expect_err("no ghost");
    let out = env.take_out();
    assert!(
        format!("{err:#}") == "1 of 1 cleanups failed"
            && out.starts_with("h1:\n  failed \"ghost\": "),
        "remote cleanup of no agent: err {err:#}, out:\n{out}"
    );

    // And an agent can't clean itself up, asked over the bus as here.
    let handler = super::remote_ops::bus_handler(&env.ctx).unwrap();
    let host = env.ctx.cfg().host.clone();
    let resp = agent_bus::Handler::cleanup(
        &handler,
        &Context::background(),
        agent_bus::CleanupRequest {
            agent: "lead".into(),
            cleaned_by: format!("lead@{host}"),
        },
    )
    .unwrap();
    assert!(
        !resp.cleaned
            && resp
                .output
                .starts_with("refused \"lead\": an agent can't clean itself up"),
        "self cleanup over the bus: {resp:?}"
    );
    assert!(env.store().get_agent("lead").unwrap().is_some());
    // A caller whose host the bus couldn't verify is refused: the op stops
    // agents, and no agent that predates verified callers sends it.
    let err = super::cleanup::serve_cleanup(&env.ctx, "lead", "lead@laptop", Some(None))
        .expect_err("unverified caller");
    assert!(format!("{err:#}").contains("verified"), "{err:#}");
    assert!(env.store().get_agent("lead").unwrap().is_some());
    // Another host's agent of that name is someone else: it may. It had
    // focus, so focus is cleared, by the asker, not this host's bus.
    agent_fleet::focus::set(env.store(), None, &host, "lead", "user").unwrap();
    let resp = agent_bus::Handler::cleanup(
        &handler,
        &Context::background(),
        agent_bus::CleanupRequest {
            agent: "lead".into(),
            cleaned_by: "lead@laptop".into(),
        },
    )
    .unwrap();
    assert!(resp.cleaned, "lead@laptop cleaning up lead: {resp:?}");
    let focus: agent_bus::FocusEvent = serde_json::from_str(
        &env.store()
            .get_host_state(agent_fleet::focus::HOST_STATE_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (focus.agent.as_str(), focus.by.as_str()),
        ("", "lead@laptop")
    );
}

// A host whose agent predates the parts flags sends its last --lines
// events, unfiltered: asked to filter, that fails (as --scrub refuses an
// unscrubbed reply); asked only --talk, it is a notice.
#[test]
fn test_remote_logs_older_host_unfiltered() {
    use super::remote_ops::{LogsAsked, cut_notice};
    let r = agent_bus::AgentRef {
        name: "worker".into(),
        host: "h1".into(),
    };
    let old = agent_bus::LogsResponse::default();
    let ask = |f: fn(&mut agent_bus::LogsRequest)| {
        let mut req = agent_bus::LogsRequest::default();
        f(&mut req);
        LogsAsked::of(&req)
    };
    for f in [
        (|q: &mut agent_bus::LogsRequest| q.grep = "x".into()) as fn(&mut _),
        |q| q.since = "2026-08-01T12:00:00Z".into(),
        |q| q.start = 2,
    ] {
        let err = ask(f).older_host(&r, &old).unwrap_err();
        assert!(format!("{err:#}").contains("unfiltered"), "{err:#}");
    }
    let talk = ask(|q| q.talk = true);
    assert!(
        talk.older_host(&r, &old)
            .unwrap()
            .unwrap()
            .contains("--talk")
    );
    let new = agent_bus::LogsResponse {
        parts: true,
        ..Default::default()
    };
    assert_eq!(
        ask(|q| q.grep = "x".into()).older_host(&r, &new).unwrap(),
        None
    );
    assert_eq!(ask(|_| {}).older_host(&r, &old).unwrap(), None);

    // A cut page's notice says which end went and which events it holds.
    let page = agent_bus::LogsResponse {
        parts: true,
        truncated: 2048,
        first: 5,
        last: 9,
        ..Default::default()
    };
    let n = cut_notice(&r, &ask(|q| q.start = 5), &page);
    assert!(
        n.contains("the newest 2.0 KB left out; it holds #5-#9"),
        "{n}"
    );
    let n = cut_notice(
        &r,
        &ask(|_| {}),
        &agent_bus::LogsResponse {
            truncated: 10,
            ..Default::default()
        },
    );
    assert!(n.contains("the oldest 10 B left out (--lines"), "{n}");
}

#[test]
fn test_fit_logs_head() {
    use super::remote_ops::fit_logs_head;
    let numbered = |text: &str, n: usize| LogsChunk {
        n,
        ..chunk(text, false)
    };
    let chunks = vec![
        chunk("S1\n", true),
        numbered("#1 a\n", 1),
        numbered("#2 b\n", 2),
        numbered("#3 c\n", 3),
    ];
    // Each takes its length plus one ("\n" escapes to two).
    let f = fit_logs_head(&chunks, 4 + 6 + 6, false);
    assert_eq!(
        (f.output.as_str(), f.left_out, f.kept.clone()),
        ("S1\n#1 a\n#2 b\n", 5, 0..3)
    );
    assert_eq!(f.numbers(&chunks), Some((1, 2)));
    let all = fit_logs_head(&chunks, 100, false);
    assert_eq!((all.left_out, all.kept), (0, 0..4));
    // A first chunk too big alone: text keeps its start, JSON drops it.
    let big = vec![numbered(&format!("#1 {}\n", "y".repeat(100)), 1)];
    let f = fit_logs_head(&big, 60, true);
    assert!(
        f.output.starts_with("#1 yy") && f.output.len() == 10 && f.kept == (0..1),
        "{f:?}"
    );
    assert_eq!(fit_logs_head(&big, 60, false).output, "");
}

/// End-to-end `OP_TRANSCRIPT` over a real scratch bus: serving-host scrubbing,
/// zero host filesystem paths, multi-page + oversized-event progression,
/// store-only agent rejection, and `--remote-ops` narrowing.
#[test]
fn test_remote_transcript_over_bus_scrubbed_paginated_and_narrowed() {
    crate::require_termd!();
    let mut env = setup_logs();
    crate::require_bus!(env.serve_as_h1());
    let dir = temp_dir("agent-cli-tx-remote-");
    let dir_str = dir.path().to_string_lossy().into_owned();
    let path = dir
        .path()
        .join("remote-sess.jsonl")
        .to_string_lossy()
        .into_owned();
    let tok = format!("{}{}", ["gh", "p_"].concat(), "RemoteBus0123456789abcde");
    let img_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAAB";
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "remote-sess",
            "cwd": "/home/user/remote-proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": [
                {"type": "text", "text": format!("token {tok}")},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": img_b64}},
            ]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "text", "text": "B".repeat(3500)},
            ]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a2",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": "done"},
            ]},
        }),
    ];
    let body = lines
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let ctx = Context::background();
    let target = agent_bus::AgentRef::new("worker", "h1");

    // Paginate over the bus with tight max_bytes: middle oversized event turns
    // into a compact marker and paging completes cleanly to eof=true.
    let mut from = -1i64;
    let mut got_events = Vec::new();
    let mut session_token = String::new();
    let cap = 1200usize;
    for step in 0..10 {
        let resp = super::remote::call_remote(&env.ctx, "h1", |c| {
            c.transcript(
                &ctx,
                &target,
                agent_bus::TranscriptRequest {
                    from,
                    max_bytes: cap,
                    session_token: session_token.clone(),
                    ..Default::default()
                },
            )
        })
        .unwrap();
        assert!(resp.scrubbed, "step {step} must be scrubbed");
        assert!(!resp.session_token.is_empty() && !resp.session_changed);
        if session_token.is_empty() {
            session_token = resp.session_token.clone();
        } else {
            assert_eq!(resp.session_token, session_token);
        }
        let wire = serde_json::to_string(&resp).unwrap();
        assert!(
            wire.len() <= cap,
            "step {step} exceeded cap: {}",
            wire.len()
        );
        for forbidden in [&tok, &img_b64.to_string(), &dir_str, &path] {
            assert!(
                !wire.contains(forbidden.as_str()),
                "leaked {forbidden:?}: {wire}"
            );
        }
        assert_eq!(resp.session.project, "remote-proj");
        got_events.extend(resp.events);
        if resp.eof {
            assert!(!resp.truncated);
            break;
        }
        assert!(resp.next_from > from);
        from = resp.next_from;
        assert!(step < 9, "remote pagination did not finish");
    }
    assert_eq!(got_events.len(), 3);
    assert!(
        got_events[0]
            .pointer("/prompt/text")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.contains("[redacted: token]"))
    );
    assert_eq!(got_events[1]["omitted"], true);
    assert_eq!(
        got_events[1]["omitted_reason"],
        agent_bus::TRANSCRIPT_OMITTED_REASON
    );
    assert_eq!(
        got_events[2].pointer("/say/text").and_then(|v| v.as_str()),
        Some("done")
    );

    // Switch the agent to a new transcript containing a tool-result image and
    // request blob image: stale `session_token` returns `session_changed: true`,
    // `requests: true` is refused over the bus, and restarting at -1 serves the
    // narrowed bounded shape (no `tool.result.structured`, no request blobs).
    let path2 = dir
        .path()
        .join("remote-sess-2.jsonl")
        .to_string_lossy()
        .into_owned();
    let tr_img = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7";
    let req_img = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
    let body2 = [
        serde_json::json!({
            "type": "user",
            "uuid": "n1",
            "sessionId": "remote-sess-2",
            "cwd": "/home/user/remote-proj",
            "timestamp": "2026-08-01T12:10:00Z",
            "message": {"role": "user", "content": "check img"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "n2",
            "parentUuid": "n1",
            "timestamp": "2026-08-01T12:10:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "tr1", "name": "Read", "input": {"file_path": "/home/user/remote-proj/a.gif"}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "n3",
            "parentUuid": "n2",
            "timestamp": "2026-08-01T12:10:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "tr1", "content": "ok"},
            ]},
            "toolUseResult": {"type": "image", "file": {"base64": tr_img, "type": "image/gif"}},
        }),
        serde_json::json!({
            "type": "api-request-blob",
            "hash": "rb1",
            "message": {"role": "user", "content": [
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": req_img}},
            ]},
        }),
        serde_json::json!({
            "type": "api-request",
            "id": "rq1",
            "timestamp": "2026-08-01T12:10:03Z",
            "params": {"model": "claude-opus-4-6"},
            "tail": ["rb1"],
        }),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    write_test_file(&path2, &body2);
    hook_transcript(&env, &path2);

    let switched = super::remote::call_remote(&env.ctx, "h1", |c| {
        c.transcript(
            &ctx,
            &target,
            agent_bus::TranscriptRequest {
                from,
                session_token: session_token.clone(),
                ..Default::default()
            },
        )
    })
    .unwrap();
    assert!(switched.session_changed && switched.events.is_empty());
    assert_eq!((switched.from, switched.next_from), (-1, -1));
    assert_ne!(switched.session_token, session_token);

    // `requests: true` is explicitly refused over the bus.
    let req_err = format!(
        "{:#}",
        super::remote::call_remote(&env.ctx, "h1", |c| {
            c.transcript(
                &ctx,
                &target,
                agent_bus::TranscriptRequest {
                    from: switched.next_from,
                    session_token: switched.session_token.clone(),
                    requests: true,
                    ..Default::default()
                },
            )
        })
        .unwrap_err()
    );
    assert!(
        req_err.contains("request blobs"),
        "expected requests refusal over bus: {req_err}"
    );

    let after_switch = super::remote::call_remote(&env.ctx, "h1", |c| {
        c.transcript(
            &ctx,
            &target,
            agent_bus::TranscriptRequest {
                from: switched.next_from,
                session_token: switched.session_token.clone(),
                ..Default::default()
            },
        )
    })
    .unwrap();
    assert!(!after_switch.session_changed && after_switch.eof && after_switch.scrubbed);
    let wire2 = serde_json::to_string(&after_switch).unwrap();
    assert!(
        !wire2.contains(tr_img),
        "tool-result image leaked over bus: {wire2}"
    );
    assert!(
        !wire2.contains(req_img),
        "request image leaked over bus: {wire2}"
    );
    assert!(
        after_switch.events.iter().all(|e| e["kind"] != "request"),
        "RPC must not serve request events: {wire2}"
    );
    assert!(
        after_switch
            .events
            .iter()
            .all(|e| e.pointer("/tool/result/structured").is_none()),
        "RPC must drop tool.result.structured: {wire2}"
    );

    // Unknown agent rejected over the bus without leaking paths.
    let err = format!(
        "{:#}",
        super::remote::call_remote(&env.ctx, "h1", |c| {
            c.transcript(
                &ctx,
                &agent_bus::AgentRef::new("nobody", "h1"),
                agent_bus::TranscriptRequest::default(),
            )
        })
        .unwrap_err()
    );
    assert!(err.contains("not found"), "{err}");
    assert!(
        !err.contains(&dir_str) && !err.contains(&env.cfg.log_dir),
        "{err}"
    );

    // Narrowed --remote-ops without OP_TRANSCRIPT refuses remote callers.
    let mut env2 = setup_logs();
    let without: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|&op| op != agent_bus::OP_TRANSCRIPT)
        .collect();
    crate::require_bus!(env2.serve_as_h1_with(&without));
    let err2 = super::remote::call_remote(&env2.ctx, "h1", |c| {
        c.transcript(&ctx, &target, agent_bus::TranscriptRequest::default())
    })
    .unwrap_err();
    assert!(super::remote::is_no_responders(&err2), "{err2:#}");
}
