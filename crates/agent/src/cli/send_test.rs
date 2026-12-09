//! Go: TestFromAgent (internal/cli/remote_test.go) and
//! TestSenderIsTheAgentTheProcessesShow (internal/cli/adopt_test.go): who a
//! message says it is from.

use agent_store::{Agent, Time};

use super::{Args, MAX_SEND_FILE_BYTES, from_agent, read_message, sender_id};
use crate::cli::adopt_test::stand_under;
use crate::cli::root::{Ctx, run_words};
use crate::cli::testenv::TestEnv;

#[test]
fn test_from_agent() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd_private();
    env.change_cfg(|c| c.host = "h1".into());
    // Outside every agent's pane, so only the environment says who sends.
    stand_under(&env, Some(1));
    env.set_env("AGENT_NAME", "");
    env.set_env("AI_AGENT", "");
    env.set_env("CLAUDECODE", "");
    assert_eq!(from_agent(&env.ctx, "hi"), "[from a person on h1] hi");
    assert_eq!(from_agent(&env.ctx, "/compact"), "/compact", "person's slash command changed");

    // An AI CLI a person started has no agent record either, but isn't a
    // person: its environment says what it is.
    for ((ai_agent, claudecode), want) in [
        (("", "1"), "[from a Claude session on h1] hi"),
        (("claude-code_2-1-310_agent", ""), "[from a Claude session on h1] hi"),
        (("cursor_1-4_agent", ""), "[from a cursor session on h1] hi"),
        // AI_AGENT names the tool
        (("cursor_1-4_agent", "1"), "[from a cursor session on h1] hi"),
        (("$(rm -rf ~)_1_agent", ""), "[from an AI session on h1] hi"),
    ] {
        env.set_env("AI_AGENT", ai_agent);
        env.set_env("CLAUDECODE", claudecode);
        assert_eq!(
            from_agent(&env.ctx, "hi"),
            want,
            "AI_AGENT={ai_agent:?} CLAUDECODE={claudecode:?}"
        );
    }
    env.set_env("AI_AGENT", "");
    env.set_env("CLAUDECODE", "");
    env.set_env("AGENT_NAME", "lead");
    assert_eq!(from_agent(&env.ctx, "hi"), "[from lead@h1] hi");
    for cmd in ["/model claude-fable-5-1", "/compact", "/plugin:skill some args"] {
        assert_eq!(from_agent(&env.ctx, cmd), cmd, "agent's slash command changed");
    }
    // A path isn't a slash command: it's a message like any other.
    assert_eq!(
        from_agent(&env.ctx, "/tmp/out.txt is ready"),
        "[from lead@h1] /tmp/out.txt is ready"
    );
}

// Review 5, finding 4: a variable that isn't UTF-8 is set, as Go's os.Getenv
// reads it, never "": AI_AGENT of stray bytes is still an AI session, and
// AGENT_NAME of stray bytes is still an agent (whom send --force refuses,
// and the command log names).
#[test]
fn test_env_that_isnt_utf8_is_set() {
    use std::os::unix::ffi::OsStrExt;
    crate::require_termd!();
    let mut env = TestEnv::with_termd_private();
    env.change_cfg(|c| c.host = "h1".into());
    stand_under(&env, Some(1));
    env.set_env("AGENT_NAME", "");
    env.set_env("CLAUDECODE", "");
    env.set_env("AI_AGENT", std::ffi::OsStr::from_bytes(b"\xff_1"));
    assert_eq!(from_agent(&env.ctx, "hello"), "[from an AI session on h1] hello");
    env.set_env("AI_AGENT", "");

    env.set_env("AGENT_NAME", std::ffi::OsStr::from_bytes(b"w\xff"));
    assert_eq!(crate::cli::root::getenv("AGENT_NAME"), "w\u{fffd}");
    assert_eq!(env.ctx.caller_agent(), "w\u{fffd}");
    let (_, res) = env.run(&["send", "--force", "worker", "forced"]);
    assert_eq!(
        format!("{:#}", res.expect_err("refused")),
        "--force needs a person at a terminal; agents answer dialogs through a person (agent approve/deny)"
    );
    env.set_env("AGENT_NAME", "");
}

// AGENT_NAME is inherited by whatever an agent starts, so a process under
// one agent's pane can carry another's (friction #48: a background session
// Claude Code ran under another agent's pane signed its messages with that
// agent's name). The sender is the agent the processes show; AGENT_NAME
// counts only where they show none.
#[test]
fn test_sender_is_the_agent_the_processes_show() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    let session = env.ctx.cfg().session_name("sender-probe");
    env.create_live_agent(&Agent {
        name: "sender-probe".into(),
        session_name: session.clone(),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    });
    let pane = env.termd_ops().first_pane(&session).expect("the probe's pane");
    env.set_env("AGENT_NAME", "lead");
    stand_under(&env, Some(pane.pid));
    assert_eq!(
        from_agent(&env.ctx, "hi"),
        "[from sender-probe@local] hi",
        "under the probe's pane with AGENT_NAME=lead"
    );
    assert_eq!(sender_id(&env.ctx), "sender-probe");
    // Outside every agent's pane, AGENT_NAME still names the sender.
    stand_under(&env, Some(1));
    assert_eq!(from_agent(&env.ctx, "hi"), "[from lead@local] hi", "outside the panes");
}

#[test]
fn test_cli_send_replace_supersede_json_and_status_receipt() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    let session = env.ctx.cfg().session_name("busy-worker");
    env.create_live_agent(&Agent {
        name: "busy-worker".into(),
        session_name: session,
        backend: "agy".into(),
        spawned_by: "lead".into(),
        created_at: Time::now(),
        ..Default::default()
    });
    env.ctx
        .store()
        .unwrap()
        .set_state(&agent_store::StateEntry {
            agent_name: "busy-worker".into(),
            key: "_spawn_id".into(),
            value: "sp1".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    let svc = env.ctx.service().unwrap();
    svc.report(
        "busy-worker",
        agent_service::StatusReport {
            status: agent_service::AGENT_STATUS_PROCESSING,
            event: "PreInvocation".into(),
            ..Default::default()
        },
    )
    .unwrap();

    stand_under(&env, Some(1));
    env.set_env("AGENT_NAME", "lead");

    let (out1, res1) = env.run(&[
        "send",
        "--key",
        "plan",
        "--json",
        "busy-worker",
        "first draft",
    ]);
    res1.expect("first send");
    let v1: serde_json::Value = serde_json::from_str(&out1).unwrap();
    let id1 = v1["id"].as_i64().unwrap();
    assert!(id1 > 0 && v1["held"] == true);

    let (out2, res2) = env.run(&[
        "send",
        "--replace",
        "--key",
        "plan",
        "busy-worker",
        "revised instruction",
    ]);
    res2.expect("replace send");
    assert!(
        out2.contains(&format!("superseded #{id1}")),
        "expected superseded note in output: {out2}"
    );

    let (rec_out, rec_res) = env.run(&["status", "busy-worker", "--receipt", &id1.to_string()]);
    rec_res.expect("status --receipt");
    assert!(
        rec_out.contains(&format!(
            "message #{id1} to busy-worker (from lead): superseded, superseded by #"
        )),
        "unexpected receipt output: {rec_out}"
    );
    env.set_env("AGENT_NAME", "");
}

// A person's phone services send with no terminal and the agent environment
// cleared, from under no pane (t58). Where the walk reads termd decides
// their tag: a socket directory with no socket has no daemon, so no agent
// pane, and the message is a person's; a socket there that refuses the dial
// is one the walk can't read, so the sender is unverified. Pins the boundary
// with real sockets in this test's private termd dir.
#[test]
fn test_service_tag_by_what_the_socket_dir_holds() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd_private();
    env.change_cfg(|c| c.host = "h1".into());
    for v in ["AGENT_NAME", "AI_AGENT", "CLAUDECODE", "G3D_TERMD_NS", "G3D_SESSION"] {
        env.set_env(v, "");
    }
    env.ctx.attach_terminal = Some(false);
    env.ctx.set_cgroup_leaf(|_| None);
    env.ctx.set_caller_chain(|| Ok(vec![4242, 1]));
    let dir = agent_termd::socket_dir();

    // (2) No socket at all: no termd, so no agent pane: a person.
    let missing = dir.join("no-such-dir");
    env.ctx.set_walk_panes(move || {
        agent_termd::walk_pane_pids_in(std::slice::from_ref(&missing), &["agents"])
    });
    assert_eq!(env.ctx.caller_unverified(), None);
    assert_eq!(from_agent(&env.ctx, "hi"), "[from a person on h1] hi");

    // (3) A socket that's there but refuses the dial: unverified.
    let stale = dir.join("termd-svc-stale.sock");
    drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
    let stale_dir = dir.clone();
    env.ctx.set_walk_panes(move || {
        agent_termd::walk_pane_pids_in(std::slice::from_ref(&stale_dir), &["svc-stale"])
    });
    let why = env.ctx.caller_unverified();
    let tagged = from_agent(&env.ctx, "hi");
    let _ = std::fs::remove_file(&stale);
    let why = why.expect("a refused socket is unverified");
    assert!(
        // The dial refused it, not the test's socket guard.
        why.contains("dialing termd at")
            && why.contains("termd-svc-stale.sock")
            && !why.contains("private socket directory"),
        "why = {why}"
    );
    assert_eq!(tagged, "[from an unverified caller on h1] hi");
}

#[test]
fn test_cli_send_from_file_and_stdin() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli_private();
    let session = env.ctx.cfg().session_name("file-worker");
    env.create_live_agent(&Agent {
        name: "file-worker".into(),
        session_name: session.clone(),
        backend: "agy".into(),
        created_at: Time::now(),
        ..Default::default()
    });
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "file-worker".into(),
            key: "_spawn_id".into(),
            value: "sp-f71".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    let svc = env.ctx.service().unwrap();
    svc.report(
        "file-worker",
        agent_service::StatusReport {
            status: agent_service::AGENT_STATUS_PROCESSING,
            event: "PreInvocation".into(),
            detail: "working".into(),
            ..Default::default()
        },
    )
    .unwrap();
    stand_under(&env, Some(1));
    env.set_env("AGENT_NAME", "lead");

    // 1. Send multi-line file contents via `-f` (strips single trailing newline).
    let dir = crate::cli::testenv::temp_dir("send-file-");
    let msg_path = dir.path().join("note.md");
    std::fs::write(&msg_path, "line one\nline two\n").unwrap();
    let msg_path_str = msg_path.to_string_lossy().into_owned();
    let (out, res) = env.run(&["send", "file-worker", "-f", &msg_path_str]);
    res.expect("send -f");
    assert!(out.contains("Held for file-worker"), "out = {out}");
    let pending = env.store().get_pending_messages("file-worker", 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert!(
        pending[0].content.ends_with("] line one\nline two"),
        "stored = {:?}",
        pending[0].content
    );

    // 2. Send from stdin via `-f -`.
    env.ctx.set_stdin(std::io::Cursor::new(b"from dash stdin\r\n".to_vec()));
    let (_, res) = env.run(&["send", "file-worker", "-f", "-"]);
    res.expect("send -f -");
    let pending = env.store().get_pending_messages("file-worker", 10).unwrap();
    assert_eq!(pending.len(), 2);
    assert!(
        pending[1].content.ends_with("] from dash stdin"),
        "stored = {:?}",
        pending[1].content
    );

    // 3. Send from stdin via `--stdin`.
    env.ctx.set_stdin(std::io::Cursor::new(b"from --stdin flag\n".to_vec()));
    let (_, res) = env.run(&["send", "file-worker", "--stdin"]);
    res.expect("send --stdin");
    let pending = env.store().get_pending_messages("file-worker", 10).unwrap();
    assert_eq!(pending.len(), 3);
    assert!(
        pending[2].content.ends_with("] from --stdin flag"),
        "stored = {:?}",
        pending[2].content
    );

    // 4. Pre-allow hook (agent-allowcmd) with AGENT_SAFE_COMMANDS allows safe
    //    `send -f` inside /tmp and refuses paths under credential stores.
    let fake_bin = dir.path().join("agent");
    std::fs::write(&fake_bin, "#!/bin/sh\n").unwrap();
    let fake_bin_s = fake_bin.to_string_lossy().into_owned();
    let checker = agent_allowcmd::Checker::new(&fake_bin_s, agent_service::AGENT_SAFE_COMMANDS);
    checker
        .check(
            &format!("{fake_bin_s} send file-worker -f {msg_path_str}"),
            &dir.path().to_string_lossy(),
        )
        .expect("send -f inside cwd/tmp should be pre-allowed");
    checker
        .check(
            &format!("{fake_bin_s} send file-worker --file {msg_path_str}"),
            &dir.path().to_string_lossy(),
        )
        .expect("send --file inside cwd/tmp should be pre-allowed");
    let fake_ssh = dir.path().join(".ssh/id_test");
    std::fs::create_dir_all(fake_ssh.parent().unwrap()).unwrap();
    std::fs::write(&fake_ssh, "secret").unwrap();
    assert!(
        checker
            .check(
                &format!("{fake_bin_s} send file-worker -f {}", fake_ssh.display()),
                &dir.path().to_string_lossy(),
            )
            .is_err(),
        "send -f into .ssh must not be pre-allowed"
    );
}

#[test]
fn test_send_file_and_stdin_validation_unit() {
    let dir = crate::cli::testenv::temp_dir("send-file-unit-");
    let mut ctx = Ctx::new(Box::new(Vec::new()), Box::new(Vec::new()));

    // Flag and positional validation (runs without termd).
    let msg_path = dir.path().join("ok.md");
    std::fs::write(&msg_path, "hello\n").unwrap();
    let msg_path_str = msg_path.to_string_lossy().into_owned();

    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "w", "-f", &msg_path_str, "extra"]).unwrap_err()
        )
        .contains("both a positional message and --file")
    );
    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "w", "--stdin", "extra"]).unwrap_err()
        )
        .contains("both a positional message and --stdin")
    );
    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "w", "-f", &msg_path_str, "--stdin"]).unwrap_err()
        )
        .contains("cannot combine --file and --stdin")
    );
    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "w", "-f", ""]).unwrap_err()
        )
        .contains("--file requires a non-empty path")
    );
    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "-f", &msg_path_str]).unwrap_err()
        )
        .contains("requires a recipient: agent send <name>[@host] -f <path>")
    );
    assert!(
        format!(
            "{:#}",
            run_words(&mut ctx, &["send", "--stdin"]).unwrap_err()
        )
        .contains("requires a recipient: agent send <name>[@host] --stdin")
    );

    // Flag validation runs before reading the file/stdin.
    let missing = dir.path().join("nope.txt");
    let missing_s = missing.to_string_lossy().into_owned();
    let err = super::run(
        &ctx,
        &Args {
            urgency: "bogus".into(),
            file: missing_s.clone(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("invalid --urgency"), "{err:#}");

    // read_message: BOM strip, CRLF normalization, single trailing newline strip.
    let bom_crlf = dir.path().join("bom.txt");
    std::fs::write(&bom_crlf, "\u{FEFF}line one\r\nline two\r\n\r\n").unwrap();
    let args = Args {
        file: bom_crlf.to_string_lossy().into_owned(),
        args: vec!["w".into()],
        ..Default::default()
    };
    assert_eq!(read_message(&ctx, &args).unwrap(), "line one\nline two\n");

    // Empty / whitespace-only file.
    let empty = dir.path().join("empty.txt");
    std::fs::write(&empty, "  \n\t\n").unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: empty.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("is empty"), "{err:#}");

    // NUL byte.
    let nul = dir.path().join("nul.bin");
    std::fs::write(&nul, b"abc\0def").unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: nul.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("NUL byte"), "{err:#}");

    // ANSI ESC / C0 control byte.
    let esc = dir.path().join("esc.log");
    std::fs::write(&esc, b"\x1b[31mred\x1b[0m\n").unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: esc.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("control byte 0x1b"), "{err:#}");

    // Bare CR.
    let cr = dir.path().join("cr.txt");
    std::fs::write(&cr, b"a\rb\n").unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: cr.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("carriage return"), "{err:#}");

    // Non-UTF-8.
    let bad_utf8 = dir.path().join("bad.bin");
    std::fs::write(&bad_utf8, b"\xff\xfe").unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: bad_utf8.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("not valid UTF-8"), "{err:#}");

    // Missing file names the path and failure context.
    let err = read_message(
        &ctx,
        &Args {
            file: missing_s.clone(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("opening message file") && format!("{err:#}").contains("nope.txt"),
        "{err:#}"
    );

    // Oversize file (> MAX_SEND_FILE_BYTES).
    let big = dir.path().join("big.txt");
    std::fs::write(&big, vec![b'a'; MAX_SEND_FILE_BYTES + 1]).unwrap();
    let err = read_message(
        &ctx,
        &Args {
            file: big.to_string_lossy().into_owned(),
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("exceeds the"), "{err:#}");

    // Oversize stdin (> MAX_SEND_FILE_BYTES).
    ctx.set_stdin(std::io::Cursor::new(vec![b'b'; MAX_SEND_FILE_BYTES + 1]));
    let err = read_message(
        &ctx,
        &Args {
            stdin: true,
            args: vec!["w".into()],
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("stdin exceeds the"),
        "{err:#}"
    );

    // Drift guard (r16 H1): every value-taking flag clap accepts on `send`
    // (other than `--file`) must be listed in `SEND_VALUE_FLAGS` or
    // `ROOT_FLAGS`, so `--flag -- -f ...` can never hide `-f` behind `--`.
    let cmd = crate::cli::root::command("send").def().clap_command();
    for arg in cmd.get_arguments() {
        // Bool flags under `go_syntax` use `require_equals(true)` (`--flag=bool`),
        // so only flags without `require_equals` consume the next token as a value.
        if !arg.get_action().takes_values() || arg.is_require_equals_set() {
            continue;
        }
        let Some(long) = arg.get_long() else {
            continue;
        };
        if long == "file" {
            continue;
        }
        let flag = format!("--{long}");
        assert!(
            agent_allowcmd::SEND_VALUE_FLAGS.contains(&flag.as_str())
                || agent_allowcmd::ROOT_FLAGS.contains(&flag.as_str()),
            "value-taking send flag {flag} missing from agent_allowcmd::SEND_VALUE_FLAGS / ROOT_FLAGS"
        );
    }
}
