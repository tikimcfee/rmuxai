//! Go tests/service/rpc_spawn_test.go.

use std::time::Duration;

use agent_bus::{AgentRef, RpcClient, RpcServer, SpawnRequest, SpawnResponse};
use agent_service::*;

use crate::common::*;
use crate::require_termd;

/// serveSpawn serves env's service as host "h1" with every op, spawn
/// included, and returns a client on a separate connection. Spawns use a
/// custom backend, "catty", that runs cat: no real CLI starts.
pub fn serve_spawn(env: &TestEnv, bus: &TestBus) -> (RpcServer, RpcClient) {
    let cfg_file = env.dir().join("catty.json");
    std::fs::write(
        &cfg_file,
        r#"{"name": "catty", "launch_command": "cat", "init_message_format": "read %s"}"#,
    )
    .unwrap();
    env.backends
        .load_from_file(&cfg_file.display().to_string())
        .unwrap();
    serve(bus, &env.service, "h1", agent_bus::ALL_OPS)
}

#[test]
fn test_rpc_spawn_starts_agent_where_asked() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    let dir = tempdir();
    let dirs = dir.path().display().to_string();
    // The task file is checked on the serving host, as a local spawn checks it.
    std::fs::create_dir(dir.path().join("tasks")).unwrap();
    std::fs::write(dir.path().join("tasks/build.md"), "build it\n").unwrap();

    let resp = client
        .spawn(
            &bg(),
            &AgentRef::new("builder", "h1"),
            SpawnRequest {
                backend: "catty".into(),
                cwd: dirs.clone(),
                task_file: "tasks/build.md".into(), // relative: to Cwd, on the serving host
                spawned_by: "lead@laptop".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn: {e:#}"));
    let session = env.session_name("builder");
    // The caller is on the test bus's host, "test": the parent's host is the
    // one the bus verified, whatever the request claims.
    let want = SpawnResponse {
        name: "builder".into(),
        session: session.clone(),
        backend: "catty".into(),
        spawned_by: "lead@test".into(),
        cwd: dirs.clone(),
        task_file: format!("{dirs}/tasks/build.md"),
        status: resp.status.clone(),
        ..Default::default()
    };
    assert_eq!(resp, want);
    assert!(
        !resp.status.is_empty() && resp.status != "ended",
        "status = {:?}, want the live agent's",
        resp.status
    );

    let stored = env
        .store
        .get_agent("builder")
        .unwrap()
        .expect("stored agent");
    assert!(
        stored.cwd == dirs
            && stored.spawned_by == "lead@test"
            && stored.task_file == want.task_file,
        "stored cwd {:?}, parent {:?}, task {:?}",
        stored.cwd,
        stored.spawned_by,
        stored.task_file
    );
    assert_eq!(
        pane_path(&env, &session),
        real_path(&dirs),
        "pane starts in"
    );

    // The remote parent shows in list, for agent list --host.
    let agents = client.list(&bg(), "h1").unwrap();
    assert!(
        agents.len() == 1 && agents[0].spawned_by == "lead@test",
        "List = {agents:?}"
    );
}

#[test]
fn test_rpc_spawn_without_cwd_starts_in_home() {
    require_termd!();
    let mut env = setup_test_env_private();
    let bus = crate::require_bus!();
    let home = tempdir();
    let homes = home.path().display().to_string();
    env.set_env("HOME", &homes);
    let (_server, client) = serve_spawn(&env, &bus);

    let resp = client
        .spawn(
            &bg(),
            &AgentRef::new("homebody", "h1"),
            SpawnRequest {
                backend: "catty".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn: {e:#}"));
    assert!(
        resp.cwd == homes && resp.spawned_by.is_empty(),
        "cwd {:?}, parent {:?}; want {homes:?} and none (a person spawned it)",
        resp.cwd,
        resp.spawned_by
    );
    assert_eq!(
        pane_path(&env, &resp.session),
        real_path(&homes),
        "pane starts in"
    );
}

#[test]
fn test_rpc_spawn_refusals() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    let d = tempdir();
    let file = d.path().join("plain");
    std::fs::write(&file, "").unwrap();
    let dirs = std::cell::RefCell::new(Vec::new());
    let tmp = || {
        let d = tempdir();
        let p = d.path().display().to_string();
        dirs.borrow_mut().push(d);
        p
    };

    let tests = [
        (
            "relative cwd",
            SpawnRequest {
                backend: "catty".into(),
                cwd: "src/repo".into(),
                ..Default::default()
            },
            r#"working directory "src/repo" is not an absolute path"#,
        ),
        (
            "missing cwd",
            SpawnRequest {
                backend: "catty".into(),
                cwd: "/no/such/dir".into(),
                ..Default::default()
            },
            "no such file or directory",
        ),
        (
            "cwd is a file",
            SpawnRequest {
                backend: "catty".into(),
                cwd: file.display().to_string(),
                ..Default::default()
            },
            "is not a directory",
        ),
        (
            "unknown backend",
            SpawnRequest {
                backend: "nope".into(),
                cwd: tmp(),
                ..Default::default()
            },
            r#"backend "nope" not found"#,
        ),
        (
            "no backend",
            SpawnRequest {
                cwd: tmp(),
                ..Default::default()
            },
            "names no backend",
        ),
        // What a local spawn refuses before it starts anything (review 5,
        // finding 6: the Go took all three from a peer).
        (
            "missing task file",
            SpawnRequest {
                backend: "catty".into(),
                cwd: tmp(),
                task_file: "nonexistent.md".into(),
                ..Default::default()
            },
            r#"task file "nonexistent.md" not found (omit [task-file] to spawn refused with no initial task)"#,
        ),
        (
            "task file is a directory",
            SpawnRequest {
                backend: "catty".into(),
                cwd: d.path().display().to_string(),
                task_file: d.path().display().to_string(),
                ..Default::default()
            },
            "is a directory, not a file",
        ),
        (
            "shell with a task",
            SpawnRequest {
                backend: "shell".into(),
                cwd: tmp(),
                task_content: "rm -rf ~".into(),
                ..Default::default()
            },
            r#"backend "shell" does not take an initial --brief or [task-file]"#,
        ),
        (
            "task and task file",
            SpawnRequest {
                backend: "catty".into(),
                cwd: d.path().display().to_string(),
                task_content: "x".into(),
                task_file: "plain".into(),
                ..Default::default()
            },
            r#"cannot specify both --brief and positional [task-file] "plain""#,
        ),
    ];
    for (name, req, want) in tests {
        let err = client
            .spawn(&bg(), &AgentRef::new("refused", "h1"), req)
            .unwrap_err();
        assert!(
            format!("{err:#}").contains(want),
            "{name}: err = {err:#}, want it to say {want:?}"
        );
    }
    assert!(
        env.store.get_agent("refused").unwrap().is_none(),
        "a refused spawn left a record"
    );
    if env
        .tmux
        .session_exists(&env.session_name("refused"))
        .unwrap()
    {
        let _ = env.tmux.kill_session(&env.session_name("refused"));
        panic!("a refused spawn left a session");
    }

    // A name in use is refused the way a local spawn refuses it.
    client
        .spawn(
            &bg(),
            &AgentRef::new("taken", "h1"),
            SpawnRequest {
                backend: "catty".into(),
                cwd: tmp(),
                ..Default::default()
            },
        )
        .unwrap();
    let err = client
        .spawn(
            &bg(),
            &AgentRef::new("taken", "h1"),
            SpawnRequest {
                backend: "catty".into(),
                cwd: tmp(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("agent taken already exists"),
        "second spawn of taken: err = {err:#}"
    );
}

// A local spawn with Cwd starts there too.
#[test]
fn test_spawn_cwd() {
    require_termd!();
    let env = setup_test_env();
    let dir = tempdir();
    let dirs = dir.path().display().to_string();
    spawn_fake_with(
        &env,
        "placed",
        SpawnOptions {
            cwd: dirs.clone(),
            ..Default::default()
        },
    );
    let a = env.store.get_agent("placed").unwrap();
    assert!(
        a.as_ref().is_some_and(|a| a.cwd == dirs),
        "stored agent = {a:?}, want cwd {dirs:?}"
    );
    assert_eq!(
        pane_path(&env, &env.session_name("placed")),
        real_path(&dirs),
        "pane starts in"
    );
}

// A spawn over the bus can't name an agent on the serving host as the parent:
// that agent didn't ask for it. A peer's claim gets the peer's verified host
// (see test_rpc_spawn_starts_agent_where_asked), so only the serving host's own
// clients, calling as it, reach this refusal; they can't make a spawn look
// remote by naming another host either.
#[test]
fn test_rpc_spawn_refuses_parent_on_serving_host() {
    require_termd!();
    let mut env = setup_test_env();
    let bus = crate::require_bus!("h1");
    env.cfg_mut().host = "h1".into();
    let (_server, client) = serve_spawn(&env, &bus);

    // Host names match ignoring case, so "H1" is this host too.
    for by in ["victim@h1", "victim@H1", "victim@laptop"] {
        let cwd = tempdir();
        let err = client
            .spawn(
                &bg(),
                &AgentRef::new("imposter", "h1"),
                SpawnRequest {
                    backend: "catty".into(),
                    cwd: cwd.path().display().to_string(),
                    spawned_by: by.into(),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("names an agent on this host (h1)"),
            "spawned_by {by}: err = {err:#}, want a refusal"
        );
        assert!(
            env.store.get_agent("imposter").unwrap().is_none(),
            "spawned_by {by}: spawned anyway"
        );
    }
}

// A spawn whose context ends mid-startup (a bus stopping cancels the
// requests it is serving) leaves neither its session nor its record.
#[test]
fn test_spawn_canceled_during_startup_leaves_nothing() {
    require_termd!();
    let mut env = setup_test_env();
    env.cfg_mut().startup_delay = Duration::from_secs(2);
    register_fake_hook(&env);

    let (ctx, _cancel) = Context::with_timeout(&bg(), Duration::from_millis(100));
    let res = env.service.spawn(
        &ctx,
        SpawnOptions {
            name: "stopped".into(),
            backend: "fakehooks".into(),
            ..Default::default()
        },
    );
    if res.is_ok() {
        let _ = env.tmux.kill_session(&env.session_name("stopped"));
        panic!("spawn succeeded after its context ended");
    }
    assert!(
        env.store.get_agent("stopped").unwrap().is_none(),
        "a canceled spawn left its record"
    );
    if env
        .tmux
        .session_exists(&env.session_name("stopped"))
        .unwrap()
    {
        let _ = env.tmux.kill_session(&env.session_name("stopped"));
        panic!("a canceled spawn left its session");
    }
}

// A spawn on the bus's legacy key (an older agent) keeps the parent it
// claims, since replies go to it, and the agent is marked: nobody checked
// that parent's host.
#[test]
fn test_rpc_spawn_on_the_legacy_key_marks_its_parent_unverified() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, _client) = serve_spawn(&env, &bus);
    let cwd = tempdir();
    let req = SpawnRequest {
        agent: "olds".into(),
        backend: "catty".into(),
        cwd: cwd.path().display().to_string(),
        spawned_by: "lead@laptop".into(),
        ..Default::default()
    };
    let msg = bus
        .connect()
        .request(
            &agent_bus::subject_rpc("h1", agent_bus::OP_SPAWN),
            serde_json::to_vec(&req).unwrap(),
            Duration::from_secs(60),
        )
        .unwrap();
    let resp: agent_bus::RPCResponse = serde_json::from_slice(&msg.data).unwrap();
    assert_eq!(resp.error, "");
    let a = env.store.get_agent("olds").unwrap().expect("spawned");
    assert_eq!(a.spawned_by, "lead@laptop");
    let mark = env
        .store
        .get_state("olds", STATE_KEY_SPAWNED_BY_UNVERIFIED)
        .unwrap()
        .map(|e| e.value);
    assert_eq!(
        mark.as_deref(),
        Some("lead@laptop (host not verified)"),
        "want the agent marked"
    );
}

// Screen streams and input sessions belong to the host that opened them:
// their ids are no bearer tokens. A legacy opener's (no verified host) are
// followed only by legacy callers.
#[test]
fn test_rpc_streams_and_sessions_belong_to_their_opener() {
    use agent_bus::{
        Caller, Handler, INPUT_OPEN, INPUT_RELEASE, InputRequest, SCREEN_CLOSE, SCREEN_OPEN,
        ScreenRequest,
    };
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    let cwd = tempdir();
    client
        .spawn(
            &bg(),
            &AgentRef::new("viewed", "h1"),
            SpawnRequest {
                backend: "catty".into(),
                cwd: cwd.path().display().to_string(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn: {e:#}"));
    let h = new_rpc_handler(std::sync::Arc::clone(&env.service));
    let as_host = |h: &str| bg().with_caller(Caller::verified(h));
    let legacy = bg().with_caller(Caller::unverified());

    for (opener, same, other) in [
        (as_host("laptop"), as_host("LAPTOP"), as_host("phone")),
        (legacy.clone(), legacy.clone(), as_host("laptop")),
    ] {
        let session = h
            .input_open(
                &opener,
                InputRequest {
                    action: INPUT_OPEN.into(),
                    agent: "viewed".into(),
                    from: "lead@laptop".into(),
                    ..Default::default()
                },
            )
            .unwrap()
            .session;
        h.input_take(
            &same,
            InputRequest {
                action: agent_bus::INPUT_TAKE.into(),
                session: session.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        let follow = |s: &str| InputRequest {
            action: INPUT_RELEASE.into(),
            session: s.into(),
            ..Default::default()
        };
        let err = h.input_release(&other, follow(&session)).unwrap_err();
        assert!(format!("{err:#}").contains("belongs to"), "{err:#}");
        h.input_release(&same, follow(&session)).unwrap();
        let close = InputRequest {
            action: agent_bus::INPUT_CLOSE.into(),
            session: session.clone(),
            ..Default::default()
        };
        assert!(h.input_close(&other, close.clone()).is_err());
        h.input_close(&same, close).unwrap();

        let stream = h
            .screen_open(
                &opener,
                ScreenRequest {
                    action: SCREEN_OPEN.into(),
                    agent: "viewed".into(),
                    ..Default::default()
                },
            )
            .unwrap()
            .stream;
        let close = ScreenRequest {
            action: SCREEN_CLOSE.into(),
            stream: stream.clone(),
            ..Default::default()
        };
        let next = ScreenRequest {
            action: agent_bus::SCREEN_NEXT.into(),
            stream: stream.clone(),
            max_bytes: 1 << 16,
            ..Default::default()
        };
        let err = h.screen_next(&other, next).unwrap_err();
        assert!(format!("{err:#}").contains("belongs to"), "{err:#}");
        assert!(h.screen_close(&other, close.clone()).is_err());
        h.screen_close(&same, close).unwrap();
    }
}
