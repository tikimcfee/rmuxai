//! Go tests/termd/service_test.go's TestAgentServiceEndToEndOnTermd, and the
//! ClaudeBackend.InputText check at the end of tests/termd/client_test.go's
//! TestLargeBracketedPasteAndCaptureStyled. They need agent-service and
//! agent-backend over a real g3d-termd, so they live here rather than in
//! agent-termd (whose dev-dependencies can't reach agent-service without a
//! cycle).

#[path = "service/common.rs"]
mod common;

use std::sync::Arc;

use agent_backend::InputReader;
use agent_base::await_;
use agent_base::config::Config;
use agent_service::{
    AGENT_STATUS_ENDED, AdoptOptions, AgentService, Context, ResumeOptions, STATE_KEY_SESSION_ID,
    STATE_KEY_STATUS, SendOptions, SpawnOptions,
};
use agent_store::Store;
use agent_termd::Ops;
use agent_termd::testing;

use common::tempdir;

#[test]
fn test_agent_service_end_to_end_on_termd() {
    require_termd!();
    let _srv = testing::require();
    let tc = Arc::new(testing::new_test_client("agents-svc"));
    let ctx = Context::background();

    let root = tempdir();
    let bin_dir = root.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fake_agent_bin = bin_dir.join("agent");
    std::fs::write(&fake_agent_bin, "#!/bin/sh\nexit 0\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_agent_bin, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let data = root.path().join(".rmuxai");
    let p = |s: &str| data.join(s).to_string_lossy().into_owned();
    let cfg = Config {
        backend: "shell".into(),
        termd_namespace: "agents-svc".into(),
        database_path: p("rmuxai.db"),
        log_dir: p("logs"),
        state_dir: p("state"),
        session_prefix: "agent-".into(),
        default_scrollback: 200,
        startup_delay: std::time::Duration::ZERO,
        submit_wait: std::time::Duration::ZERO,
        agent_binary: fake_agent_bin.to_string_lossy().into_owned(),
        host: "test-host".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let client = agent_termd::Client::new(agent_termd::Options {
        namespace: "agents-svc".into(),
        ..Default::default()
    })
    .unwrap();
    let svc = AgentService::new(
        cfg.clone(),
        store,
        Arc::new(client) as Arc<dyn Ops>,
        Arc::new(agent_backend::new_registry()),
        "",
    );

    let work_dir = tempdir();
    let agent = svc
        .spawn(
            &ctx,
            SpawnOptions {
                name: "helper".into(),
                backend: "shell".into(),
                cwd: work_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn on termd: {e:#}"));

    // The session exists in termd and carries AGENT_NAME and RMUXAI_TERMD_NS.
    assert_eq!(tc.session_env(&agent.session_name, "AGENT_NAME"), "helper");
    assert_eq!(
        tc.session_env(&agent.session_name, "RMUXAI_TERMD_NS"),
        "agents-svc"
    );

    // caller_agent walks process ancestors up to the termd terminal's root PID.
    let pane = tc.first_pane(&agent.session_name).expect("FirstPane");
    let caller = svc.caller_agent(&[999_999, pane.pid, 1]);
    assert!(
        matches!(&caller, Ok((name, true)) if name == "helper"),
        "CallerAgent = {caller:?}, want (helper, true)"
    );

    // An orphan the pane's shell left (a subshell's background child, adopted
    // by termd's holder) is out of the pane's ancestry, but on Linux under a
    // systemd user manager still in its terminal's cgroup: caller_in names
    // the agent from its cgroup alone (friction #88 review).
    // Echo the PID only AFTER the subshell exits (and the parent shell waits
    // for it), so the kernel has already reparented `sleep` before Capture
    // can see `orphan-pid-<pid>`.
    svc.send(
        &ctx,
        "helper",
        "( sleep 300 & echo $! > p ); echo orphan-pid-$(cat p)",
        SendOptions::default(),
    )
    .unwrap_or_else(|e| panic!("Send: {e:#}"));
    let parse_orphan_pid = |out: &str| -> Option<i32> {
        out.lines().find_map(|l| {
            l.strip_prefix("orphan-pid-")
                .and_then(|p| p.trim().parse().ok())
        })
    };
    let screen = await_::until("orphan-pid in Capture", || {
        match svc.capture("helper", 50, false) {
            Ok(out) => {
                let ok = parse_orphan_pid(&out).is_some();
                (out, ok)
            }
            Err(e) => (format!("{e:#}"), false),
        }
    });
    let orphan: i32 = parse_orphan_pid(&screen).expect("the orphan's pid");
    let in_term_leaf = agent_service::termd_cgroup_leaf(orphan).is_some();
    // As `agent` builds it: the process, and its parents only (the orphan's
    // reach termd's holder, never the pane).
    let parents = agent_base::util::proc_ancestors(orphan).unwrap();
    assert!(!parents.contains(&pane.pid), "{parents:?}");
    let by_cgroup = svc.caller_in(
        orphan,
        &parents,
        &tc.pane_pids().unwrap(),
        &agent_service::termd_cgroup_leaf,
    );
    let _ = std::process::Command::new("kill")
        .arg(orphan.to_string())
        .status();
    if in_term_leaf {
        assert!(
            matches!(&by_cgroup, Ok((name, true)) if name == "helper"),
            "caller_in by cgroup = {by_cgroup:?}, want (helper, true)"
        );
    } else {
        eprintln!(
            "termd keeps sessions here, not cgroups: the orphan goes by ancestry ({by_cgroup:?})"
        );
    }

    // Send pastes the text and presses Enter in the shell; Capture reads it back.
    svc.send(
        &ctx,
        "helper",
        "echo termd-svc-$((40+2))",
        SendOptions::default(),
    )
    .unwrap_or_else(|e| panic!("Send: {e:#}"));
    await_::until("termd-svc-42 in Capture", || {
        match svc.capture("helper", 50, false) {
            Ok(out) => {
                let ok = out.contains("termd-svc-42");
                (out, ok)
            }
            Err(e) => (format!("{e:#}"), false),
        }
    });

    // Adopt an existing termd terminal by its id (CurrentPane, $G3D_TERMD_ID),
    // and Cleanup leaves the adopted terminal running.
    let user_term = "dev-shell";
    tc.create_session_in(
        user_term,
        &work_dir.path().to_string_lossy(),
        &Default::default(),
    )
    .expect("CreateSessionIn(dev-shell)");
    let adopted = svc
        .adopt(AdoptOptions {
            name: "adopted-dev".into(),
            current_pane: user_term.into(),
            ..Default::default()
        })
        .unwrap_or_else(|e| panic!("Adopt on termd: {e:#}"));
    assert!(
        adopted.agent.adopted && !adopted.agent.cwd.starts_with("file://"),
        "Adopt result = {:?}",
        adopted.agent
    );
    svc.cleanup("adopted-dev")
        .unwrap_or_else(|e| panic!("Cleanup(adopted-dev): {e:#}"));
    assert!(
        tc.session_exists(user_term).unwrap_or(false),
        "Cleanup killed an adopted termd terminal; must leave it running"
    );
    let _ = tc.kill_session(user_term);

    // Cleanup of the spawned agent snapshots its scrollback to its log and
    // kills its terminal.
    svc.cleanup("helper")
        .unwrap_or_else(|e| panic!("Cleanup(helper): {e:#}"));
    assert!(
        !tc.session_exists(&agent.session_name).unwrap_or(true),
        "spawned termd terminal still exists after Cleanup"
    );
    let log = std::fs::read_to_string(cfg.log_path("helper"));
    assert!(
        log.as_ref().is_ok_and(|l| l.contains("termd-svc-42")),
        "post-cleanup terminal log = {log:?}, want termd-svc-42"
    );
}

/// Styled capture keeps the dim SGR of a placeholder, so ClaudeBackend's
/// input_text reads the input line as empty rather than as the placeholder.
#[test]
fn test_capture_styled_claude_backend_input_text() {
    require_termd!();
    let _srv = testing::require();
    let tc = testing::new_test_client(agent_termd::DEFAULT_NAMESPACE);
    let sess = format!("styled-{}", std::process::id());
    tc.create_session(&sess, &Default::default()).unwrap();
    struct Kill<'a>(&'a agent_termd::Client, &'a str);
    impl Drop for Kill<'_> {
        fn drop(&mut self) {
            let _ = self.0.kill_session(self.1);
        }
    }
    let _kill = Kill(&tc, &sess);

    let box_cmd = r#"printf '────────────────────\n❯ \033[2mTry "fix lint"\033[0m\n────────────────────\nDONE-%d\n' $((40+2))"#;
    tc.send_keys(&sess, box_cmd).unwrap();
    tc.send_special_key(&sess, "Enter").unwrap();
    let styled = await_::until("DONE-42 on its own line", || {
        let s = tc.capture_styled(&sess, 0).unwrap_or_default();
        let ok = s.lines().any(|l| l.trim_end() == "DONE-42");
        (s, ok)
    });
    assert!(
        !styled.contains("\r\n"),
        "capture_styled must normalize \\r\\n to \\n: {styled:?}"
    );
    // The box sits at the bottom once the lines from DONE-42 on are cut off.
    let idx = styled
        .find("DONE-42")
        .expect("DONE-42 in the styled capture");
    let input = agent_backend::namedagents::new_claude_backend().input_text(&styled[..idx]);
    assert_eq!(
        input.as_deref(),
        Some(""),
        "ClaudeBackend input_text on a dim placeholder; screen:\n{:?}",
        &styled[..idx]
    );
}

/// Friction #150 end-to-end against a real `g3d-termd` (`CaptureFormat::Vt`):
/// printing a bullet list whose last row ends in an OSC 8 hyperlink followed by
/// blank lines and agy's ruled empty `>` prompt causes Ghostty's VT formatter
/// to emit `\x1b]8;;\x1b\\` at column 0 of the top rule. `AgyBackend::input_text`
/// must still read the input line as empty (`Some("")`).
#[test]
fn test_capture_styled_agy_input_text_after_osc8_bullet_list() {
    require_termd!();
    let _srv = testing::require();
    let tc = testing::new_test_client(agent_termd::DEFAULT_NAMESPACE);
    let sess = format!("styled-agy-osc8-{}", std::process::id());
    tc.create_session(&sess, &Default::default()).unwrap();
    struct Kill<'a>(&'a agent_termd::Client, &'a str);
    impl Drop for Kill<'_> {
        fn drop(&mut self) {
            let _ = self.0.kill_session(self.1);
        }
    }
    let _kill = Kill(&tc, &sess);

    let cmd = concat!(
        r#"printf '  • \033]8;;file:///work/out/spec.md\033\\/work/out/spec.md\033]8;;\033\\\n\n\n"#,
        r#"\033[90m────────────────────\033[0m\n"#,
        r#"\033[94m>\033[0m\n"#,
        r#"\033[90m────────────────────\033[0m\n"#,
        r#"? for shortcuts        auto · Gemini 4 Neon · xhigh\n"#,
        r#"OSC8-DONE-%d\n' $((40+2))"#,
    );
    tc.send_keys(&sess, cmd).unwrap();
    tc.send_special_key(&sess, "Enter").unwrap();
    let styled = await_::until("OSC8-DONE-42 on its own line", || {
        let s = tc.capture_styled(&sess, 0).unwrap_or_default();
        let ok = s.lines().any(|l| l.trim_end() == "OSC8-DONE-42");
        (s, ok)
    });
    let idx = styled
        .find("OSC8-DONE-42")
        .expect("OSC8-DONE-42 in styled capture");
    let screen = &styled[..idx];
    assert!(
        screen.contains("\x1b]8;;\x1b\\"),
        "expected g3d-termd CaptureFormat::Vt to preserve OSC 8 close:\n{screen:?}"
    );
    let input = agent_backend::namedagents::new_agy_backend().input_text(screen);
    assert_eq!(
        input.as_deref(),
        Some(""),
        "AgyBackend input_text after OSC 8 bullet list; screen:\n{screen:?}"
    );
}

/// Friction #72: stale caller tool-namespace vars (`GOMUXAI_*`, `RMUXAI_*`,
/// `G3D_*`, `ANTIGRAVITY_*`, parent `AGENT_*`/harness vars) must never leak
/// into a child across `spawn` or `resume` (and therefore `revive`/`restart`),
/// while explicit per-session values and normal user env stay intact.
#[test]
fn test_spawn_and_resume_scrub_tool_namespace_env_from_caller() {
    require_termd!();
    let mut srv = testing::setup();
    let ns = "agents-scrub";
    let tc = Arc::new(srv.new_client(ns).unwrap());
    let ctx = Context::background();

    let root = tempdir();
    let bin_dir = root.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let write_exec = |name: &str, body: &str| {
        use std::os::unix::fs::PermissionsExt;
        let p = bin_dir.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o700)).unwrap();
        p
    };
    let fake_agent_bin = write_exec("agent", "#!/bin/sh\nexit 0\n");
    let fake_termd_bin = write_exec("fake-termd-marker", "#!/bin/sh\nexit 0\n");
    let fake_g3d_bin = write_exec("fake-g3d-marker", "#!/bin/sh\nexit 0\n");
    let _fake_agy_bin = write_exec(
        "agy",
        "#!/bin/sh\nprintf '────────────────────\\n> \\n────────────────────\\n? for shortcuts\\n'\nexec cat\n",
    );

    let real_termd_bin = agent_termd::daemon_binary("")
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let orig_path = std::env::var("PATH").unwrap_or_default();
    srv.env()
        .set("PATH", format!("{}:{orig_path}", bin_dir.display()));
    srv.env().set("MY_USER_PROXY", "http://127.0.0.1:8888");
    srv.env().set("CLAUDE_CONFIG_DIR", "/tmp/user-claude-cfg");
    srv.env()
        .set("ANTIGRAVITY_APP_DATA_DIR", "/tmp/user-agy-data");
    srv.env().set("RMUXAI_UNIT_PREFIX", "custom-rmux");
    srv.env().set("GOMUXAI_TERMD_NS", "stale-gomuxai-ns");
    srv.env().set("GOMUXAI_DATA_DIR", "/stale/gomuxai");
    srv.env().set("RMUXAI_X", "stale-rmuxai-x");
    srv.env().set("RMUXAI_TERMD_NS", "stale-caller-ns");
    srv.env().set("RMUXAI_DISPLAY_NS", "stale-display-ns");
    srv.env().set("RMUXAI_PRACTICE_VER", "v999");
    srv.env().set("G3D_SESSION", "stale-g3d-session");
    srv.env().set("G3D_BIN", "/stale/g3d");
    srv.env().set("G3D_TERMD_BIN", "/stale/g3d-termd");
    srv.env().set("AGENT_NAME", "stale-parent");
    srv.env().set("AGENT_HOST", "stale-host");
    srv.env().set("AI_AGENT", "claude");
    srv.env().set("CLAUDECODE", "1");
    srv.env().set("CLAUDE_PID", "99999");
    srv.env().set("CLAUDE_EFFORT", "high");
    srv.env().set("CLAUDE_CODE_SESSION_ID", "stale-claude-sess");
    srv.env()
        .set("CLAUDE_CODE_MESSAGING_TOKEN", "stale-msg-token");
    srv.env()
        .set("CLAUDE_CODE_MESSAGING_SOCKET", "/tmp/stale-msg.sock");
    srv.env().set("CLAUDE_CODE_CHILD_SESSION", "1");
    srv.env().set("ANTIGRAVITY_CSRF_TOKEN", "stale-csrf");
    srv.env().set("ANTIGRAVITY_FUTURE_VAR", "stale-future");
    srv.env().set("AGY_SESSION_ID", "stale-agy-sess");

    let data = root.path().join(".rmuxai");
    let p = |s: &str| data.join(s).to_string_lossy().into_owned();
    let cfg_termd_bin = fake_termd_bin.to_string_lossy().into_owned();
    let cfg_g3d_bin = fake_g3d_bin.to_string_lossy().into_owned();
    let cfg = Config {
        backend: "agy".into(),
        termd_namespace: ns.into(),
        display_namespace: "display-live".into(),
        database_path: p("rmuxai.db"),
        log_dir: p("logs"),
        state_dir: p("state"),
        session_prefix: "agent-".into(),
        default_scrollback: 200,
        startup_delay: std::time::Duration::ZERO,
        submit_wait: std::time::Duration::ZERO,
        agent_binary: fake_agent_bin.to_string_lossy().into_owned(),
        termd_binary: cfg_termd_bin.clone(),
        g3d_binary: cfg_g3d_bin.clone(),
        host: "live-host".into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let client = agent_termd::Client::new(agent_termd::Options {
        namespace: ns.into(),
        daemon_bin: real_termd_bin,
        ..Default::default()
    })
    .unwrap();
    let svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::new(client) as Arc<dyn Ops>,
        Arc::new(agent_backend::new_registry()),
        "",
    );

    let work_dir = tempdir();
    let cwd = work_dir.path().to_string_lossy().into_owned();
    let spawned = svc
        .spawn(
            &ctx,
            SpawnOptions {
                name: "worker".into(),
                backend: "agy".into(),
                cwd: cwd.clone(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("spawn on termd: {e:#}"));

    let assert_clean_child_env = |session_name: &str, phase: &str| {
        for forbidden in [
            "GOMUXAI_TERMD_NS",
            "GOMUXAI_DATA_DIR",
            "RMUXAI_X",
            "RMUXAI_PRACTICE_VER",
            "G3D_SESSION",
            "AI_AGENT",
            "CLAUDECODE",
            "CLAUDE_PID",
            "CLAUDE_EFFORT",
            "CLAUDE_CODE_SESSION_ID",
            "CLAUDE_CODE_MESSAGING_TOKEN",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "CLAUDE_CODE_CHILD_SESSION",
            "ANTIGRAVITY_CSRF_TOKEN",
            "ANTIGRAVITY_FUTURE_VAR",
            "AGY_SESSION_ID",
        ] {
            assert_eq!(
                tc.session_env(session_name, forbidden),
                "",
                "{phase}: stale {forbidden} leaked into child"
            );
        }
        assert_eq!(
            tc.session_env(session_name, "RMUXAI_TERMD_NS"),
            ns,
            "{phase}: RMUXAI_TERMD_NS should come from service config, not caller"
        );
        assert_eq!(
            tc.session_env(session_name, "RMUXAI_DISPLAY_NS"),
            "display-live",
            "{phase}: RMUXAI_DISPLAY_NS should come from service config, not caller"
        );
        assert_eq!(
            tc.session_env(session_name, "G3D_TERMD_BIN"),
            cfg_termd_bin,
            "{phase}: G3D_TERMD_BIN should come from service config, not caller"
        );
        assert_eq!(
            tc.session_env(session_name, "G3D_BIN"),
            cfg_g3d_bin,
            "{phase}: G3D_BIN should come from service config, not caller"
        );
        assert_eq!(
            tc.session_env(session_name, "AGENT_NAME"),
            "worker",
            "{phase}: AGENT_NAME should be child's own name"
        );
        assert_eq!(
            tc.session_env(session_name, "AGENT_HOST"),
            "live-host",
            "{phase}: AGENT_HOST should come from service config, not caller"
        );
        assert_eq!(
            tc.session_env(session_name, "MY_USER_PROXY"),
            "http://127.0.0.1:8888",
            "{phase}: normal user env must be preserved"
        );
        assert_eq!(
            tc.session_env(session_name, "CLAUDE_CONFIG_DIR"),
            "/tmp/user-claude-cfg",
            "{phase}: user CLAUDE_CONFIG_DIR must be preserved"
        );
        assert_eq!(
            tc.session_env(session_name, "ANTIGRAVITY_APP_DATA_DIR"),
            "/tmp/user-agy-data",
            "{phase}: user ANTIGRAVITY_APP_DATA_DIR must be preserved"
        );
        assert_eq!(
            tc.session_env(session_name, "RMUXAI_UNIT_PREFIX"),
            "custom-rmux",
            "{phase}: RMUXAI_UNIT_PREFIX must be preserved"
        );
    };

    assert_clean_child_env(&spawned.session_name, "spawn");

    // End the spawned session and resume it under a fresh set of stale caller vars.
    tc.kill_session(&spawned.session_name).unwrap();
    let sess_id = "11111111-2222-4333-8444-123456789abc";
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: STATE_KEY_SESSION_ID.into(),
            value: sess_id.into(),
            updated_at: agent_store::Time::now(),
        })
        .unwrap();
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: STATE_KEY_STATUS.into(),
            value: AGENT_STATUS_ENDED.as_str().into(),
            updated_at: agent_store::Time::now(),
        })
        .unwrap();
    srv.env().set("GOMUXAI_TERMD_NS", "stale-resume-gomuxai-ns");
    srv.env().set("RMUXAI_X", "stale-resume-rmuxai-x");

    let resumed = svc
        .resume(
            &ctx,
            ResumeOptions {
                name: "worker".into(),
                session_id: sess_id.into(),
                cwd,
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("resume on termd: {e:#}"));

    assert_clean_child_env(&resumed.session_name, "resume");

    svc.cleanup("worker").unwrap();
}
