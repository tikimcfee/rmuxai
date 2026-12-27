//! Tests for fail-closed peer PID/environment/process-tree caller verification.

use super::*;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn unreadable_peer_environ_fails_closed() {
    // Nonexistent PID cannot have its environment read; must fail closed as
    // Err rather than silently returning empty env (which would fall
    // through to PeerCaller::Person).
    let err =
        read_peer_agent_env(i32::MAX).expect_err("unreadable peer environment must fail closed");
    assert!(err.contains("environ"), "{err}");

    // Current process always succeeds (reads live std::env::var_os).
    assert!(read_peer_agent_env(std::process::id() as i32).is_ok());
}

#[cfg(target_os = "linux")]
fn spawn_env_peer(key: &str, val: &std::ffi::OsStr) -> std::process::Child {
    use std::io::Read as _;
    use std::process::{Command, Stdio};

    // Wait for a readiness byte written by the child *after* execve finishes
    // and user-space starts running. On Linux, posix_spawn/vfork can unblock
    // the parent before the kernel populates mm->env_start..env_end, making an
    // immediate /proc/<pid>/environ read racy under parallel load.
    let mut child = Command::new("/bin/sh")
        .args(["-c", "printf R; read x"])
        .env_clear()
        .env(key, val)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut ready = [0u8; 1];
    child
        .stdout
        .take()
        .unwrap()
        .read_exact(&mut ready)
        .expect("child readiness byte after execve");
    assert_eq!(ready, *b"R");
    child
}

#[test]
fn antigravity_agent_peer_env_resolves_as_ai_session() {
    use std::os::unix::ffi::OsStrExt;

    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    for (raw, label) in [
        (std::ffi::OsStr::new("1"), "agy-session"),
        (std::ffi::OsStr::new("   "), "agy-session"),
        (std::ffi::OsStr::from_bytes(b"\xff"), "agy-session"),
    ] {
        vars.set("ANTIGRAVITY_AGENT", raw);
        let env = read_peer_agent_env(std::process::id() as i32).unwrap();
        assert!(env.antigravity_agent.is_some(), "raw={raw:?}");
        assert_eq!(
            crate::cli::task_route::ai_session_label_from_env(
                env.ai_agent.as_deref(),
                env.claudecode.as_deref(),
                env.antigravity_agent.as_deref(),
            )
            .as_deref(),
            Some(label),
            "raw={raw:?}"
        );
    }

    #[cfg(target_os = "linux")]
    {
        // Verify real /proc/<pid>/environ parsing for an external peer,
        // including non-UTF-8 and whitespace-only values (never falling
        // open to Person).
        for raw in [
            std::ffi::OsStr::new("1"),
            std::ffi::OsStr::new("   "),
            std::ffi::OsStr::from_bytes(b"\xff"),
        ] {
            let mut child = spawn_env_peer("ANTIGRAVITY_AGENT", raw);
            let pid = child.id() as i32;
            let got = read_peer_agent_env(pid);
            let _ = child.kill();
            let _ = child.wait();
            let child_env = got.unwrap();
            assert_eq!(child_env.agent_name, None);
            assert_eq!(child_env.claudecode, None);
            assert_eq!(child_env.ai_agent, None);
            assert!(child_env.antigravity_agent.is_some(), "raw={raw:?}");
            assert_eq!(
                crate::cli::task_route::ai_session_label_from_env(
                    child_env.ai_agent.as_deref(),
                    child_env.claudecode.as_deref(),
                    child_env.antigravity_agent.as_deref(),
                )
                .as_deref(),
                Some("agy-session"),
                "raw={raw:?}"
            );
        }
    }
}

#[test]
fn peer_chain_from_tree_fails_closed_for_dead_pid() {
    let tree = agent_base::util::parse_proc_tree("  1 0\n 10 1\n 20 10\n 30 20\n");
    // Dead / missing peer pid must fail closed (so macOS resolves it as
    // PeerCaller::Unknown rather than falling open to PeerCaller::Person).
    let err = peer_chain_from_tree(&tree, 99999)
        .expect_err("dead peer pid absent from ProcTree must fail closed");
    assert!(err.contains("not found in process tree"), "{err}");

    // Live pid prepends itself ahead of its parent chain.
    assert_eq!(peer_chain_from_tree(&tree, 30).unwrap(), vec![30, 20, 10]);
    // Live orphan (parent == 1) is still present in the tree and succeeds.
    assert_eq!(peer_chain_from_tree(&tree, 10).unwrap(), vec![10]);
}

#[test]
fn dead_pid_resolves_unknown_peer_caller() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    let mut env = crate::cli::testenv::TestEnv::new();
    env.ctx.set_termd(Arc::new(crate::cli::testenv::NoTerm));
    env.change_cfg(|c| {
        c.host = "hub".into();
    });
    let bus_dir_str = node.bus_dir.to_string_lossy().into_owned();
    env.ctx
        .set_bus_connect(move || connect_local(&bus_dir_str, "hub"));
    let handler = Arc::new(
        crate::cli::remote_ops::bus_handler_with_restart_and_version(
            &env.ctx,
            None,
            Some(Arc::clone(&node.host_ver)),
        )
        .unwrap(),
    );
    let rpc = Arc::new(serve_rpc(&node.nc, "hub", handler, ALL_OPS).unwrap());
    let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
    let status = ControlStatusHandle::new(
        Arc::new(AtomicBool::new(true)),
        Arc::new((Mutex::new(0usize), Condvar::new())),
    );
    let remote_hub = Arc::new(
        RemoteEventsHub::start(&node.nc, "hub", stop_ctx.clone(), status.clone()).unwrap(),
    );
    let shared = ControlShared {
        own_host: "hub".into(),
        bus_dir: node.bus_dir.clone(),
        stream_socket: node
            .bus_dir
            .join("stream.sock")
            .to_string_lossy()
            .into_owned(),
        data_socket: None,
        nc: node.nc.clone(),
        rpc: Arc::clone(&rpc),
        host_ver: Arc::clone(&node.host_ver),
        local_hub: LocalEventsHub::new(&node.funnel.fanout()),
        remote_hub: Arc::clone(&remote_hub),
        focus: FocusRegistry::new(
            node.host_ver.bus_instance().to_string(),
            "hub".into(),
            node.bus_dir.clone(),
            "agents".into(),
            Arc::clone(env.ctx.store().unwrap()),
            Some(Arc::clone(env.ctx.service().unwrap())),
            node.nc.clone(),
        ),
        ctx_share: env.ctx.share().ok(),
        serves_tasks: true,
        max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
        next_conn_id: AtomicU64::new(1),
        spawn_tracker: Arc::new(SpawnTracker::new()),
        outbox_kick: Arc::new(std::sync::OnceLock::new()),
        stop_ctx: stop_ctx.clone(),
        test_runtime: ControlTestRuntime {
            status,
            sock_sndbuf: None,
            max_recv_bytes_per_iter: MAX_CONTROL_RECV_BYTES_PER_ITER,
            peer_caller_override: None,
            spawn_hook: None,
        },
    };

    // Opus t228: resolve_peer_caller_for_pid with a genuinely exited child
    // process PID (and None / nonexistent PID) resolves as PeerCaller::Unknown.
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let dead_pid = child.id() as i32;
    let _ = child.wait().unwrap();
    assert!(
        shared.ctx_share.is_some(),
        "test needs a service context share"
    );
    match resolve_peer_caller_for_pid(Some(dead_pid), &shared) {
        PeerCaller::Unknown(reason) => {
            for setup in [
                "no local service context",
                "opening local service",
                "caller_agent(",
            ] {
                assert!(
                    !reason.contains(setup),
                    "dead pid was Unknown for a setup reason: {reason}"
                );
            }
        }
        other => panic!("dead pid must resolve Unknown, got {other:?}"),
    }
    assert!(matches!(
        resolve_peer_caller_for_pid(Some(i32::MAX), &shared),
        PeerCaller::Unknown(_)
    ));
    assert!(matches!(
        resolve_peer_caller_for_pid(None, &shared),
        PeerCaller::Unknown(_)
    ));

    // Direct wiring checks on `resolve_peer_caller_for_pid`: clean env
    // resolves as Person; `ANTIGRAVITY_AGENT` / `CLAUDECODE` / `AI_AGENT`
    // (including whitespace-only and non-UTF-8 bytes) resolve as
    // `PeerCaller::AiSession`, never `Person`.
    {
        use std::os::unix::ffi::OsStrExt;
        let mut vars = agent_termd::testing::EnvGuard::lock();
        vars.remove("AGENT_NAME");
        vars.remove("AI_AGENT");
        vars.remove("CLAUDECODE");
        vars.remove("ANTIGRAVITY_AGENT");
        let me = std::process::id() as i32;
        assert_eq!(
            resolve_peer_caller_for_pid(Some(me), &shared),
            PeerCaller::Person
        );

        for (key, val, want_label) in [
            (
                "ANTIGRAVITY_AGENT",
                std::ffi::OsStr::new("1"),
                "agy-session",
            ),
            (
                "ANTIGRAVITY_AGENT",
                std::ffi::OsStr::new("   "),
                "agy-session",
            ),
            (
                "ANTIGRAVITY_AGENT",
                std::ffi::OsStr::from_bytes(b"\xff"),
                "agy-session",
            ),
            ("CLAUDECODE", std::ffi::OsStr::new("   "), "claude-session"),
            ("AI_AGENT", std::ffi::OsStr::new("   "), "ai-session"),
        ] {
            vars.remove("AI_AGENT");
            vars.remove("CLAUDECODE");
            vars.remove("ANTIGRAVITY_AGENT");
            vars.set(key, val);
            assert_eq!(
                resolve_peer_caller_for_pid(Some(me), &shared),
                PeerCaller::AiSession(want_label.to_string()),
                "in-process {key}={val:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        for raw in [
            std::ffi::OsStr::new("1"),
            std::ffi::OsStr::new("   "),
            std::ffi::OsStr::from_bytes(b"\xff"),
        ] {
            let mut agy_child = spawn_env_peer("ANTIGRAVITY_AGENT", raw);
            let agy_pid = agy_child.id() as i32;
            let got = resolve_peer_caller_for_pid(Some(agy_pid), &shared);
            let _ = agy_child.kill();
            let _ = agy_child.wait();
            assert_eq!(
                got,
                PeerCaller::AiSession("agy-session".to_string()),
                "external child ANTIGRAVITY_AGENT={raw:?}"
            );
        }
    }

    stop_cancel.cancel();
    rpc.stop();
    drop(shared);
    drop(remote_hub);
}
