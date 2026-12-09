//! Port of `tests/natsbus/rpc_test.go`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_bus::{
    ALL_OPS, AgentRef, Caller, CaptureRequest, CaptureResponse, Context, DEFAULT_REMOTE_OPS,
    FRICTION_LINK, FRICTION_RESOLVE, FRICTION_UNLINK, FrictionEntry, FrictionRef, FrictionRequest,
    KeysRequest, KeysResponse, LogsRequest, MAX_TRANSCRIPT_IN_FLIGHT, MAX_TRANSCRIPT_REPLY,
    OP_CAPTURE, OP_FRICTION, OP_KEYS, OP_LIST, OP_RESPOND, OP_SEND, OP_SPAWN, OP_STATE, OP_STATUS,
    OP_TRANSCRIPT, RESPONSE_DENY, RPCResponse, RemoteError, RespondRequest, ResumeRequest,
    ResumeResponse, RpcClient, RpcServer, SendRequest, SpawnRequest, SpawnResponse, StateRequest,
    StatusRequest, StatusResponse, TranscriptRequest, TranscriptResponse, connect_local,
    is_no_responders, serve_rpc, subject_rpc_from,
};

use crate::common::{self, FakeRpc, LAZY_DELAY, RecordedReq, TestBus};

fn worker() -> AgentRef {
    AgentRef::new("worker", "h1")
}

fn serve_fake(
    ops: &[&str],
    timeout: Duration,
) -> Option<(TestBus, Arc<FakeRpc>, RpcClient, RpcServer)> {
    let bus = TestBus::start()?;
    let fake = FakeRpc::new();
    let srv = serve_rpc(&bus.conn, "h1", fake.clone(), ops).expect("ServeRPC");
    let client = RpcClient::new(bus.connect_another(), timeout);
    Some((bus, fake, client, srv))
}

#[test]
fn test_rpc_all_ops_round_trip() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let agents = client.list(&ctx, "h1").unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].name, "worker");
    assert_eq!(agents[0].session, "agent-worker");

    let listed = client.list_host(&ctx, "h1").unwrap();
    assert_eq!(listed.agent_binary, "/opt/rmux/agent");
    assert_eq!(listed.agents.len(), 1);

    let st = client.status(&ctx, &w).unwrap();
    assert_eq!(st.status, "waiting");
    assert_eq!(st.tool, "Bash");
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Status(StatusRequest {
            agent: "worker".to_string()
        }))
    );

    // --raw asks for cells (`grid: true`, never `raw: true`) so the caller draws SGR locally.
    let cells_resp = client.capture_cells(&ctx, &w, 20).unwrap();
    let g_raw = cells_resp.grid.expect("expected grid JSON from host");
    let g: g3d_wire::CaptureGridReply = serde_json::from_str(g_raw.get()).unwrap();
    assert_eq!(g.grid[0].runs[0].text, "screen of worker");
    assert_eq!(g.grid[0].runs[1].attrs, vec![g3d_wire::GridAttr::Bold]);
    assert!(g.cursor.is_some());
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Capture(CaptureRequest {
            agent: "worker".to_string(),
            lines: 20,
            raw: false,
            grid: true,
        }))
    );
    let out = client.capture(&ctx, &w, 20).unwrap();
    assert_eq!(out, "screen of worker");

    // --json gets the cells as raw JSON (`Box<RawValue>`).
    let g2_raw = client.capture_grid(&ctx, &w, 20).unwrap();
    assert_eq!(g2_raw.get(), g_raw.get());

    // `capture_cells` always sanitizes `output`, even when `grid` is also present.
    let dirty = AgentRef::new("dirtygrid", "h1");
    let dirty_resp = client.capture_cells(&ctx, &dirty, 20).unwrap();
    assert!(dirty_resp.grid.is_some());
    assert!(
        !dirty_resp.output.contains('\x1b') && !dirty_resp.output.contains('\x07'),
        "control chars survived capture_cells with grid: {:?}",
        dirty_resp.output
    );
    assert!(dirty_resp.output.contains("hi"), "{:?}", dirty_resp.output);

    // A host that predates grid capture: --raw gets its sanitized plain text (never asked for
    // raw), and --json says why it has nothing.
    let old = AgentRef::new("oldhost", "h1");
    let old_raw = client.capture_cells(&ctx, &old, 20).unwrap();
    assert!(old_raw.grid.is_none());
    assert_eq!(old_raw.output, "a   b bold\n");
    let err = client.capture_grid(&ctx, &old, 20).unwrap_err().to_string();
    assert!(err.contains("predates grid capture"), "{err}");

    client.send(&ctx, &w, "hello there").unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Send(SendRequest {
            agent: "worker".to_string(),
            message: "hello there".to_string(),
            now: false,
            ..Default::default()
        }))
    );

    client
        .respond(
            &ctx,
            &w,
            RespondRequest {
                agent: "ignored".to_string(),
                response: RESPONSE_DENY.to_string(),
                force: false,
                expect_tool: "Bash".to_string(),
            },
        )
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Respond(RespondRequest {
            agent: "worker".to_string(),
            response: "deny".to_string(),
            force: false,
            expect_tool: "Bash".to_string(),
        }))
    );

    client.keys(&ctx, &w, "ls", "Enter").unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Keys(KeysRequest {
            agent: "worker".to_string(),
            text: "ls".to_string(),
            key: "Enter".to_string(),
            ..Default::default()
        }))
    );

    // keys --terminal: the terminal, namespace and Enter go over; the reply
    // says whether it typed.
    let resp = client
        .keys_terminal(&ctx, "h1", "wall", "shell-1", "make", true)
        .unwrap();
    assert_eq!(
        resp,
        KeysResponse {
            typed: true,
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Keys(KeysRequest {
            terminal: "shell-1".to_string(),
            ns: "wall".to_string(),
            text: "make".to_string(),
            enter: true,
            ..Default::default()
        }))
    );
    let resp = client
        .keys_terminal(&ctx, "h1", "", "ghost", "", true)
        .unwrap();
    assert_eq!((resp.typed, resp.reason.as_str()), (false, "no_terminal"));

    let spawned = client
        .spawn(
            &ctx,
            &w,
            SpawnRequest {
                agent: "ignored".to_string(),
                backend: "claude".to_string(),
                cwd: "/srv/project".to_string(),
                task_file: "tasks/build.md".to_string(),
                task_content: "do the thing".to_string(),
                spawned_by: "lead@laptop".to_string(),
                model: String::new(),
                effort: "high".to_string(),
                task_item: "hub-t7".to_string(),
            },
        )
        .unwrap();
    // The client is on host "test": the handler sees the host the bus
    // verified, whatever the request claims.
    let want_req = SpawnRequest {
        agent: "worker".to_string(),
        backend: "claude".to_string(),
        cwd: "/srv/project".to_string(),
        task_file: "tasks/build.md".to_string(),
        task_content: "do the thing".to_string(),
        spawned_by: "lead@test".to_string(),
        model: String::new(),
        effort: "high".to_string(),
        task_item: "hub-t7".to_string(),
    };
    assert_eq!(fake.last(), Some(RecordedReq::Spawn(want_req)));
    assert_eq!(
        spawned,
        SpawnResponse {
            name: "worker".to_string(),
            session: "agent-worker".to_string(),
            backend: "claude".to_string(),
            spawned_by: "lead@test".to_string(),
            cwd: "/srv/project".to_string(),
            task_file: "tasks/build.md".to_string(),
            status: "idle".to_string(),
            ..Default::default()
        }
    );

    // Invalid task_item IDs are rejected at the RPC wire boundary.
    for bad_id in ["not-an-id", "hub-t0", "hub-t01", "hub-t1\n", "hub-d1"] {
        let err = client
            .spawn(
                &ctx,
                &w,
                SpawnRequest {
                    agent: "worker".to_string(),
                    backend: "claude".to_string(),
                    task_item: bad_id.to_string(),
                    ..Default::default()
                },
            )
            .expect_err("invalid task_item must fail");
        assert!(
            format!("{err:#}").contains("task_item"),
            "bad task_item {bad_id:?} err = {err:#}"
        );
    }

    let logs = client
        .logs(
            &ctx,
            &w,
            LogsRequest {
                agent: "ignored".to_string(),
                lines: 5,
                full: true,
                json: false,
                terminal: false,
                talk: true,
                grep: "cargo test".to_string(),
                start: 2,
                since: "2026-08-01T12:00:04Z".to_string(),
            },
        )
        .unwrap();
    assert_eq!(logs.output, "12:04:31 say    ]0;evilhi\n");
    assert_eq!(logs.hint, "printing [2Jterminal log");
    assert_eq!(logs.truncated, 3);
    assert!(logs.parts, "the parts flags weren't read");
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Logs(LogsRequest {
            agent: "worker".to_string(),
            lines: 5,
            full: true,
            json: false,
            terminal: false,
            talk: true,
            grep: "cargo test".to_string(),
            start: 2,
            since: "2026-08-01T12:00:04Z".to_string(),
        }))
    );

    let resumed = client
        .resume(
            &ctx,
            &w,
            ResumeRequest {
                agent: "ignored".to_string(),
                resumed_by: "lead@laptop".to_string(),
            },
        )
        .unwrap();
    assert_eq!(
        resumed,
        ResumeResponse {
            name: "worker".to_string(),
            session: "agent-worker".to_string(),
            backend: "claude".to_string(),
            session_id: "5f0c".to_string(),
            cwd: "/srv/project".to_string(),
            held: 2,
            status: "idle".to_string(),
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Resume(ResumeRequest {
            agent: "worker".to_string(),
            resumed_by: "lead@test".to_string(),
        }))
    );

    let fr = client
        .friction(
            &ctx,
            "h1",
            FrictionRequest {
                action: FRICTION_RESOLVE.to_string(),
                id: 34,
                status: "resolved".to_string(),
                from: Some(FrictionEntry {
                    host: "laptop".to_string(),
                    id: 4,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(fr.resolved);
    assert_eq!(fr.entries.len(), 1);
    assert_eq!(
        fr.entries[0].links[0],
        FrictionRef {
            host: "laptop".to_string(),
            id: 4,
            uid: "laptop-4".to_string(),
        }
    );
    assert_eq!(fr.missing, vec![35]);
    assert!(!fr.entries[0].summary.contains('\x1b'));
    assert!(!fr.entries[0].filed_by.contains('\x1b'));
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Friction(FRICTION_RESOLVE.to_string()))
    );

    // A list (friction #93) is a read: no entry it comes from, no vouched by.
    let fr = client
        .friction(
            &ctx,
            "h1",
            FrictionRequest {
                action: agent_bus::FRICTION_LIST.to_string(),
                status: "all".to_string(),
                kind: "bug".to_string(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(fr.entries[0].filed_by, "le]0;evilad");
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Friction(agent_bus::FRICTION_LIST.to_string()))
    );
}

#[test]
fn test_rpc_spawned_by_needs_a_host() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let err = client
        .spawn(
            &ctx,
            &w,
            SpawnRequest {
                backend: "claude".to_string(),
                spawned_by: "lead".to_string(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("names no host"), "{err}");
    assert_eq!(fake.last(), None);

    for (by, seen) in [("", ""), ("lead@laptop", "lead@test")] {
        client
            .spawn(
                &ctx,
                &w,
                SpawnRequest {
                    backend: "claude".to_string(),
                    spawned_by: by.to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        match fake.last() {
            Some(RecordedReq::Spawn(got)) => assert_eq!(got.spawned_by, seen),
            other => panic!("unexpected recorded req: {other:?}"),
        }
    }
}

// agent state get|list name@host: the agent and key go to the host, and what
// comes back is sanitized like every other remote string (newlines kept).
#[test]
fn test_rpc_state() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let all = client
        .state(
            &ctx,
            &w,
            StateRequest {
                agent: "ignored".to_string(),
                key: String::new(),
            },
        )
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::State(StateRequest {
            agent: "worker".to_string(),
            key: String::new(),
        }))
    );
    assert_eq!(all.entries.len(), 1);
    assert_eq!(all.entries[0].key, "progress");
    assert_eq!(all.entries[0].value, "3/5 ]0;evilfiles\nnext line");
    assert_eq!(all.redacted, vec!["progress".to_string()]);
    assert!(all.keys.is_empty() && all.cut.is_empty() && all.truncated == 0);

    let missing = client
        .state(
            &ctx,
            &w,
            StateRequest {
                key: "progres".to_string(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(missing.entries.is_empty());
    assert_eq!(
        missing.keys,
        vec!["progress".to_string(), "]0;evilx".to_string()]
    );

    let err = client
        .state(&ctx, &AgentRef::new("ghost", "h1"), StateRequest::default())
        .unwrap_err();
    assert_eq!(err.to_string(), "agent \"ghost\" not found");
}

// A host whose --remote-ops leaves state out doesn't answer it.
#[test]
fn test_rpc_state_not_served() {
    let ops: Vec<&str> = DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| *op != OP_STATE)
        .collect();
    let Some((_bus, fake, client, _srv)) = serve_fake(&ops, Duration::ZERO) else {
        return;
    };
    let err = client
        .state(&Context::background(), &worker(), StateRequest::default())
        .unwrap_err();
    assert!(agent_bus::is_unanswered(&err), "{err:#}");
    assert!(err.to_string().contains("does it allow \"state\""), "{err}");
    assert_eq!(fake.last(), None);
}

#[test]
fn test_rpc_logs_and_resume_requests_checked() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let err = client.logs(&ctx, &w, LogsRequest::default()).unwrap_err();
    assert!(err.to_string().contains("at least 1"), "{err}");

    let err = client
        .resume(
            &ctx,
            &w,
            ResumeRequest {
                agent: String::new(),
                resumed_by: "lead".to_string(),
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("names no host"), "{err}");
    assert_eq!(fake.last(), None);
}

#[test]
fn test_rpc_spawn_uses_the_longer_timeout() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::from_millis(50)) else {
        return;
    };
    let lazy = AgentRef::new("lazy", "h1");

    let err = client.status(&Context::background(), &lazy).unwrap_err();
    assert!(
        err.to_string()
            .contains("host \"h1\" did not answer status within 50ms"),
        "err = {err}"
    );

    let start = Instant::now();
    let resp = client
        .spawn(
            &Context::background(),
            &lazy,
            SpawnRequest {
                backend: "claude".to_string(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(resp.name, "lazy");
    assert_eq!(resp.status, "idle");
    assert!(start.elapsed() >= LAZY_DELAY);
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Spawn(SpawnRequest {
            agent: "lazy".to_string(),
            backend: "claude".to_string(),
            ..Default::default()
        }))
    );

    // Caller's own deadline still bounds it.
    let (ctx, _) = Context::with_timeout(&Context::background(), Duration::from_millis(50));
    assert!(
        client
            .spawn(
                &ctx,
                &lazy,
                SpawnRequest {
                    backend: "claude".to_string(),
                    ..Default::default()
                },
            )
            .is_err(),
        "Spawn outlived its context's deadline"
    );
}

#[test]
fn test_rpc_remote_error_comes_back_unchanged() {
    let Some((_bus, _fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };

    let err = client
        .status(&Context::background(), &AgentRef::new("ghost", "h1"))
        .unwrap_err();
    let remote = err
        .downcast_ref::<RemoteError>()
        .expect("expected RemoteError");
    assert_eq!(err.to_string(), "agent \"ghost\" not found");
    assert_eq!(remote.host, "h1");
}

#[test]
fn test_rpc_panic_becomes_error_reply() {
    let Some((_bus, _fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };

    let err = client
        .send(&Context::background(), &AgentRef::new("boom", "h1"), "x")
        .unwrap_err();
    assert!(err.to_string().contains("internal error"), "err = {err}");

    // Server survives.
    client
        .status(&Context::background(), &worker())
        .expect("Status after panic");
}

#[test]
fn test_rpc_malformed_requests() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let fake = FakeRpc::new();
    let _srv = serve_rpc(&bus.conn, "h1", fake.clone(), ALL_OPS).unwrap();
    let other = bus.connect_another();

    let cases = [
        (OP_STATUS, "{not json", "malformed status request"),
        (OP_CAPTURE, r#"{"agent": 7}"#, "malformed capture request"),
        (OP_SEND, "{}", "invalid agent name"),
        (OP_RESPOND, r#"{"agent":"../x"}"#, "invalid agent name"),
        (OP_KEYS, r#"{"agent":"worker"}"#, "neither text nor key"),
        (OP_KEYS, r#"{"terminal":"t1"}"#, "neither text nor enter"),
        (
            OP_KEYS,
            r#"{"terminal":"t1","agent":"worker","text":"x"}"#,
            "also an agent or a key",
        ),
        (
            OP_KEYS,
            r#"{"terminal":"t1","key":"Escape","text":"x"}"#,
            "also an agent or a key",
        ),
        (OP_KEYS, r#"{"terminal":"a b","text":"x"}"#, "terminal id"),
        (
            OP_KEYS,
            r#"{"terminal":"t1","ns":"../x","text":"x"}"#,
            "termd namespace",
        ),
        (OP_STATUS, "", "invalid agent name"),
        (OP_STATE, "{}", "invalid agent name"),
        (
            OP_STATE,
            r#"{"agent":"../x","key":"k"}"#,
            "invalid agent name",
        ),
        (
            OP_STATE,
            r#"{"agent":"worker","key":7}"#,
            "malformed state request",
        ),
        (OP_SPAWN, r#"{"agent":"worker"}"#, "names no backend"),
        (
            OP_SPAWN,
            r#"{"agent":"worker","backend":""}"#,
            "names no backend",
        ),
        (
            OP_SPAWN,
            r#"{"agent":"worker","backend":"claude","spawned_by":"a b"}"#,
            "spawned_by",
        ),
        (
            OP_SPAWN,
            r#"{"agent":"worker","backend":"claude","spawned_by":"x@bad host"}"#,
            "spawned_by",
        ),
        (
            OP_SPAWN,
            r#"{"agent":"worker","backend":"claude","spawned_by":"lead@"}"#,
            "spawned_by",
        ),
        (
            OP_SPAWN,
            r#"{"agent":"a b","backend":"claude"}"#,
            "invalid agent name",
        ),
        (
            OP_SPAWN,
            r#"{"agent":"x@h1","backend":"claude"}"#,
            "invalid agent name",
        ),
        (OP_SPAWN, r#"{"backend":"claude"}"#, "invalid agent name"),
        (
            OP_SPAWN,
            r#"{"agent":"worker","backend":7}"#,
            "malformed spawn request",
        ),
        (OP_SPAWN, "", "invalid agent name"),
        (
            OP_FRICTION,
            r#"{"action":"delete","id":3}"#,
            "unknown friction action",
        ),
        (OP_FRICTION, r#"{"action":"get"}"#, "names no ids"),
        (
            OP_FRICTION,
            r#"{"action":"list","status":"open,opne"}"#,
            "status \"opne\" isn't one of",
        ),
        (
            OP_FRICTION,
            r#"{"action":"resolve","status":"resolved"}"#,
            "names no entry",
        ),
        (
            OP_FRICTION,
            r#"{"action":"link","id":3}"#,
            "names no entry it comes from",
        ),
        (
            OP_FRICTION,
            r#"{"action":"resolve","id":3,"status":"resolved"}"#,
            "names no entry it comes from",
        ),
        (
            OP_FRICTION,
            r#"{"action":"resolve","id":3,"status":"resolved","from":{"host":"h2"}}"#,
            "names no entry it comes from",
        ),
        (
            OP_FRICTION,
            r#"{"action":"link","id":3,"from":{"host":"bad host","id":4}}"#,
            "invalid host name",
        ),
        (
            OP_FRICTION,
            r#"{"action":"resolve","id":3,"status":"duplicate"}"#,
            "isn't resolved or wontfix",
        ),
        (
            OP_FRICTION,
            r#"{"action":"get","ids":"x"}"#,
            "malformed friction request",
        ),
    ];

    for (op, body, want) in cases {
        let msg = other
            .request(
                &subject_rpc_from("h1", op, other.caller()),
                body.as_bytes().to_vec(),
                Duration::from_secs(2),
            )
            .unwrap_or_else(|e| panic!("{op} {body:?}: request failed: {e}"));
        let resp: RPCResponse = serde_json::from_slice(&msg.data)
            .unwrap_or_else(|e| panic!("{op} {body:?}: not RPCResponse: {e}"));
        assert!(
            resp.error.contains(want),
            "{op} {body:?}: error = {:?}, want {want:?}",
            resp.error
        );
    }
    assert_eq!(fake.last(), None);
}

#[test]
fn test_rpc_only_allowed_ops_served() {
    let ops: Vec<&str> = DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| ![OP_KEYS, OP_SPAWN].contains(op))
        .collect();
    let Some((_bus, _fake, client, _srv)) = serve_fake(&ops, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let err = client.keys(&ctx, &w, "ls", "").unwrap_err();
    assert!(
        err.to_string().contains("no bus answering for host \"h1\""),
        "{err}"
    );
    let err = client
        .spawn(
            &ctx,
            &w,
            SpawnRequest {
                backend: "claude".to_string(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no bus answering for host \"h1\""),
        "{err}"
    );
}

#[test]
fn test_rpc_no_bus_for_host() {
    let Some((_bus, _fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let err = client
        .status(&Context::background(), &AgentRef::new("worker", "h2"))
        .unwrap_err();
    assert!(
        err.to_string().contains("no bus answering for host \"h2\""),
        "{err}"
    );
}

#[test]
fn test_rpc_timeout() {
    let Some((_bus, fake, client, srv)) = serve_fake(ALL_OPS, Duration::from_millis(200)) else {
        return;
    };
    let start = Instant::now();
    let err = client
        .status(&Context::background(), &AgentRef::new("slow", "h1"))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("host \"h1\" did not answer status within 200ms"),
        "err = {err}"
    );
    assert!(start.elapsed() <= Duration::from_secs(2));
    fake.wait_slow_started();
    srv.stop(); // cancels stuck handler and waits for it
}

#[test]
fn test_rpc_stop_unsubscribes() {
    let Some((_bus, _fake, client, srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    srv.stop();
    srv.stop(); // idempotent

    let err = client
        .status(&Context::background(), &worker())
        .unwrap_err();
    assert!(err.to_string().contains("no bus answering"), "err = {err}");
}

#[test]
fn test_rpc_client_needs_host() {
    let Some((_bus, _fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    assert!(
        client
            .status(&Context::background(), &AgentRef::local("worker"))
            .is_err()
    );
    assert!(client.list(&Context::background(), "a.b").is_err());
}

#[test]
fn test_serve_rpc_rejects_bad_config() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    assert!(serve_rpc(&bus.conn, "h.1", FakeRpc::new(), ALL_OPS).is_err());
    assert!(serve_rpc(&bus.conn, "h1", FakeRpc::new(), &["shell"]).is_err());
}

#[test]
fn test_rpc_manage_reply_reused_until_a_change() {
    let Some((_bus, _fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let req = agent_wire::ManageRequest {
        sessions: 300,
        ..Default::default()
    };
    let runs =
        |req: &agent_wire::ManageRequest| client.manage(&ctx, "h1", req).unwrap().usage_pending;

    // The handler runs once; the same request again gets that reply.
    assert_eq!(runs(&req), 1);
    assert_eq!(
        runs(&req),
        1,
        "the same request before a change reuses the reply"
    );

    // A different request is its own entry.
    let other = agent_wire::ManageRequest {
        sessions: 5,
        ..Default::default()
    };
    assert_eq!(runs(&other), 2);
    assert_eq!(runs(&req), 1);

    // A read op leaves the replies; an op that may change state drops them.
    client.status(&ctx, &worker()).unwrap();
    assert_eq!(runs(&req), 1, "a read keeps the reply");
    client
        .state(&ctx, &worker(), StateRequest::default())
        .unwrap();
    assert_eq!(runs(&req), 1, "a state read keeps the reply");
    client.send(&ctx, &worker(), "hello").unwrap();
    assert_eq!(
        runs(&req),
        3,
        "a send drops the reply: the next ask runs again"
    );
    assert_eq!(runs(&req), 3);
    assert_eq!(runs(&other), 4);

    // Event-triggered reads pass fresh=true to bypass the reply cache and refresh
    // the cached entry for subsequent plain refreshes.
    let fresh_req = agent_wire::ManageRequest {
        fresh: true,
        ..req.clone()
    };
    assert_eq!(runs(&fresh_req), 5, "fresh=true bypasses the reply cache");
    assert_eq!(runs(&fresh_req), 6, "each fresh=true call runs the handler");
    assert_eq!(
        runs(&req),
        6,
        "subsequent plain refresh sees the freshly cached reply without re-running"
    );

    // Minimal JSON (`{"only":["friction"],"fresh":true}`) and minimal plain JSON
    // (`{"only":["friction"]}`) share the same canonical cache key as the full
    // default-populated ManageRequest.
    let raw_fresh = _srv
        .dispatch_local(
            &ctx,
            agent_bus::OP_MANAGE,
            br#"{"only":["friction"],"fresh":true}"#,
        )
        .unwrap()
        .unwrap();
    let hv_fresh: agent_wire::HostView = serde_json::from_str(raw_fresh.get()).unwrap();
    assert_eq!(hv_fresh.usage_pending, 7);

    let raw_min = _srv
        .dispatch_local(&ctx, agent_bus::OP_MANAGE, br#"{"only":["friction"]}"#)
        .unwrap()
        .unwrap();
    let hv_min: agent_wire::HostView = serde_json::from_str(raw_min.get()).unwrap();
    assert_eq!(
        hv_min.usage_pending, 7,
        "minimal JSON plain refresh must hit the entry stored by fresh:true"
    );
    assert_eq!(
        runs(&agent_wire::ManageRequest {
            only: vec![agent_wire::Slice::Friction],
            ..Default::default()
        }),
        7,
        "default-populated ManageRequest must share the same canonical cache key"
    );
}

// Every call names its caller's host in its key, which the bus verifies: the
// handler sees it, and a send's `[from ...]` tag and `from` name it whatever
// the request claims. (Client and server share host "test"'s bus; the server
// answers as "h1".)
#[test]
fn test_rpc_handlers_see_the_verified_caller() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    client.list(&ctx, "h1").unwrap();
    assert_eq!(fake.last_caller(), Some(Caller::verified("test")));

    for (sent, seen) in [
        ("[from lead@laptop] hi", "[from lead@test] hi"),
        ("[from lead@TEST] hi", "[from lead@test] hi"),
        ("[from a person on laptop] hi", "[from a person on test] hi"),
        (
            "[from a Claude session on laptop] hi",
            "[from a Claude session on test] hi",
        ),
        // No tag at its start: it claims no host.
        ("/compact", "/compact"),
        (
            "see [from lead@laptop] below",
            "see [from lead@laptop] below",
        ),
    ] {
        client
            .send_message(
                &ctx,
                &worker(),
                SendRequest {
                    message: sent.to_string(),
                    from: "lead@laptop".to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        match fake.last() {
            Some(RecordedReq::Send(got)) => {
                assert_eq!(got.message, seen);
                assert_eq!(got.from, "lead@test");
            }
            other => panic!("unexpected recorded req: {other:?}"),
        }
        assert_eq!(fake.last_caller(), Some(Caller::verified("test")));
    }

    // A bare name gets the verified host; a person stays a person (export
    // shows one as person@<origin>, and the origin is the verified host).
    for (from, seen) in [("lead", "lead@test"), ("user", "user")] {
        client
            .send_message(
                &ctx,
                &worker(),
                SendRequest {
                    message: "[from lead@test] hi".to_string(),
                    from: from.to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        match fake.last() {
            Some(RecordedReq::Send(got)) => assert_eq!(got.from, seen),
            other => panic!("unexpected recorded req: {other:?}"),
        }
    }

    // Text that reads as a tag but isn't one of send's is refused before the
    // handler sees it.
    let before = fake.last();
    for bad in [
        "[from lead@victim]\nhi",
        "[From lead@victim] hi",
        " [from x@y] hi",
    ] {
        let err = client
            .send_message(
                &ctx,
                &worker(),
                SendRequest {
                    message: bad.to_string(),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("sender's tag"),
            "{bad:?}: {err:#}"
        );
    }
    assert_eq!(fake.last(), before);
}

// A config may spell this host otherwise than its bus identity does (case,
// say): calls still name it as the identity does, which the access list
// knows, so they're verified rather than sent to the legacy key.
#[test]
fn test_rpc_callers_are_named_as_their_bus_identity() {
    let Some(_) = common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as("Mixed");
    let fake = FakeRpc::new();
    let _srv = serve_rpc(&bus.conn, "h1", fake.clone(), ALL_OPS).unwrap();
    let conn = connect_local(bus.host.dir(), "mixed").unwrap();
    let client = RpcClient::new(conn, Duration::ZERO);
    client.list(&Context::background(), "h1").unwrap();
    assert_eq!(fake.last_caller(), Some(Caller::verified("Mixed")));
}

// An identity host file that doesn't hold a host name is never a caller name:
// the config's host is used (as this bus knows it, verified). One that holds
// another host's name is taken (it's what the lists would know), so on a bus
// that isn't that host's the call is refused by the access list with no
// legacy fallback.
#[test]
fn test_rpc_a_bad_identity_name_falls_back_to_the_configs() {
    let Some(_) = common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as("Mixed");
    let fake = FakeRpc::new();
    let _srv = serve_rpc(&bus.conn, "h1", fake.clone(), ALL_OPS).unwrap();
    let host_file = bus.host.dir().join("host");
    for content in [
        "a/b\n",
        "x y\n",
        "*\n",
        "**\n",
        "Mixed\nextra\n",
        "\u{feff}Mixed\n",
        "",
    ] {
        std::fs::write(&host_file, content).unwrap();
        let conn = connect_local(bus.host.dir(), "Mixed").unwrap();
        let client = RpcClient::new(conn, Duration::from_secs(3));
        client.list(&Context::background(), "h1").unwrap();
        assert_eq!(
            fake.last_caller(),
            Some(Caller::verified("Mixed")),
            "host file {content:?}"
        );
    }
    std::fs::write(&host_file, "Other\n").unwrap();
    let conn = connect_local(bus.host.dir(), "Mixed").unwrap();
    let client = RpcClient::new(conn, Duration::from_secs(3));
    let err = client.list(&Context::background(), "h1").unwrap_err();
    assert!(is_no_responders(&err), "host file Other: {err:#}");
}

// A link or unlink comes from the caller's own entry: naming another host's
// is refused. A resolve follows links, so it may name a third host's entry.
#[test]
fn test_rpc_friction_links_come_from_the_callers_entries() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let req = |action: &str, host: &str| FrictionRequest {
        action: action.to_string(),
        id: 34,
        status: "resolved".to_string(),
        from: Some(FrictionEntry {
            host: host.to_string(),
            id: 4,
            ..Default::default()
        }),
        ..Default::default()
    };
    for action in [FRICTION_LINK, FRICTION_UNLINK] {
        let err = client
            .friction(&ctx, "h1", req(action, "laptop"))
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("only its own entries"),
            "{action}: {err:#}"
        );
        client.friction(&ctx, "h1", req(action, "TEST")).unwrap();
        assert_eq!(fake.last(), Some(RecordedReq::Friction(action.to_string())));
    }
    client
        .friction(&ctx, "h1", req(FRICTION_RESOLVE, "laptop"))
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Friction(FRICTION_RESOLVE.to_string()))
    );
}

// The retired 4-segment legacy key `rmux/<host>/rpc/<op>` is neither allowed
// by the ACL nor served by `serve_rpc`: calls fail immediately as unanswered.
#[test]
fn test_rpc_legacy_key_is_refused() {
    let Some((bus, fake, _client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let req = SendRequest {
        agent: "worker".to_string(),
        message: "[from lead@laptop] hi".to_string(),
        from: "lead@laptop".to_string(),
        ..Default::default()
    };
    let start = Instant::now();
    let err = bus
        .connect_another()
        .request(
            &format!("rmux/h1/rpc/{OP_SEND}"),
            serde_json::to_vec(&req).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap_err();
    assert!(is_no_responders(&err), "legacy key: {err:#}");
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(fake.last(), None);
}

// A local client calls only as its own host: a key naming another caller, or
// a wildcard, is refused by the bus's own access list, at once.
#[test]
fn test_rpc_local_clients_call_only_as_their_host() {
    let Some((bus, fake, _client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    // Another session: one's calls to its own queryables never reach the bus.
    let other = bus.connect_another();
    for caller in ["laptop", "*"] {
        let start = Instant::now();
        let err = other
            .request(
                &subject_rpc_from("h1", OP_LIST, caller),
                b"{}".to_vec(),
                Duration::from_secs(5),
            )
            .unwrap_err();
        assert!(is_no_responders(&err), "{caller}: {err:#}");
        assert!(start.elapsed() < Duration::from_secs(1), "{caller}");
    }
    assert_eq!(fake.last(), None);
    // As itself, it's served.
    let msg = other
        .request(
            &subject_rpc_from("h1", OP_LIST, "test"),
            b"{}".to_vec(),
            Duration::from_secs(5),
        )
        .unwrap();
    let resp: RPCResponse = serde_json::from_slice(&msg.data).unwrap();
    assert_eq!(resp.error, "");
    assert_eq!(fake.last_caller(), Some(Caller::verified("test")));
}

// `RpcClient` calls only the verified-caller key `rmux/<host>/rpc/<op>/<caller>`
// and never falls back to the retired 4-segment legacy key `rmux/<host>/rpc/<op>`,
// even when a queryable is listening on the legacy key.
#[test]
fn test_rpc_never_falls_back_to_the_legacy_key() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_cl = Arc::clone(&seen);
    let _legacy = bus
        .conn
        .serve("rmux/old/rpc/*", move |m| {
            seen_cl.lock().unwrap().push(m.subject.clone());
            let data = serde_json::value::to_raw_value(&StatusResponse {
                status: "idle".to_string(),
                ..Default::default()
            })
            .unwrap();
            let resp = RPCResponse {
                error: String::new(),
                data: Some(data),
            };
            let _ = m.respond(serde_json::to_vec(&resp).unwrap());
        })
        .unwrap();
    bus.conn.flush().unwrap();

    let client = RpcClient::new(bus.connect_another(), Duration::ZERO);
    let ctx = Context::background();
    for host in ["old", "ghost"] {
        let start = Instant::now();
        let err = client.status(&ctx, &AgentRef::new("w", host)).unwrap_err();
        assert!(is_no_responders(&err), "{host}: {err:#}");
        assert!(start.elapsed() < Duration::from_secs(1), "{host}");
    }
    assert!(
        seen.lock().unwrap().is_empty(),
        "the legacy key was asked: {:?}",
        seen.lock().unwrap()
    );
}

// `CaptureResponse.grid` carries termd's `CaptureGridReply` as raw JSON
// (`Option<Box<serde_json::value::RawValue>>`) and is byte-identical on the
// wire to a typed `Option<g3d_wire::CaptureGridReply>` in both directions.
#[test]
fn test_capture_response_grid_wire_compat() {
    #[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct OldCaptureResponse {
        #[serde(default)]
        output: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grid: Option<g3d_wire::CaptureGridReply>,
    }

    let sample_grid: g3d_wire::CaptureGridReply = serde_json::from_str(
        r##"{"rows":2,"cols":80,"grid":[{"runs":[{"text":"plain    gap"}]},{"wrapped":true,"runs":[{"text":"red","fg":1,"bg":"#0a0b0c","underline_color":9,"attrs":["bold","underline_curly"]}]}],"cursor":{"row":1,"col":3,"visible":true}}"##,
    )
    .unwrap();
    let old_with_grid = OldCaptureResponse {
        output: String::new(),
        grid: Some(sample_grid.clone()),
    };

    // Old -> new -> bytes: typed wire bytes decode into `CaptureResponse` and
    // re-encode byte-for-byte identically.
    let old_bytes = serde_json::to_vec(&old_with_grid).unwrap();
    let new_from_old: CaptureResponse = serde_json::from_slice(&old_bytes).unwrap();
    assert_eq!(new_from_old.output, "");
    let raw_grid = new_from_old
        .grid
        .as_deref()
        .expect("expected raw grid JSON");
    let decoded_grid: g3d_wire::CaptureGridReply = serde_json::from_str(raw_grid.get()).unwrap();
    assert_eq!(decoded_grid, sample_grid);
    assert_eq!(serde_json::to_vec(&new_from_old).unwrap(), old_bytes);

    // New -> bytes -> old: `CaptureResponse` built with `to_raw_value` emits
    // identical wire bytes and decodes into the typed struct.
    let new_with_grid = CaptureResponse {
        output: String::new(),
        grid: Some(serde_json::value::to_raw_value(&sample_grid).unwrap()),
    };
    let new_bytes = serde_json::to_vec(&new_with_grid).unwrap();
    assert_eq!(new_bytes, old_bytes);
    let old_from_new: OldCaptureResponse = serde_json::from_slice(&new_bytes).unwrap();
    assert_eq!(old_from_new, old_with_grid);

    // Plain-only (`grid: None`): both directions omit `grid` identically, and
    // an explicit `"grid": null` decodes as `None`.
    let old_plain = OldCaptureResponse {
        output: "plain".into(),
        grid: None,
    };
    let old_plain_bytes = serde_json::to_vec(&old_plain).unwrap();
    let new_plain = CaptureResponse {
        output: "plain".into(),
        grid: None,
    };
    let new_plain_bytes = serde_json::to_vec(&new_plain).unwrap();
    assert_eq!(new_plain_bytes, old_plain_bytes);
    assert_eq!(
        serde_json::from_slice::<CaptureResponse>(&old_plain_bytes).unwrap(),
        new_plain
    );
    assert_eq!(
        serde_json::from_slice::<OldCaptureResponse>(&new_plain_bytes).unwrap(),
        old_plain
    );
    let null_grid: CaptureResponse =
        serde_json::from_str(r#"{"output":"plain","grid":null}"#).unwrap();
    assert_eq!(null_grid, new_plain);
}

// Mixed-version behavior: `RpcServer` refuses retired `screen`/`input` in
// `serve_rpc`, and an older peer calling `rmux/<host>/rpc/screen/<caller>` or
// `rmux/<host>/rpc/input/<caller>` receives no responders (`NoRespondersError`).
#[test]
fn test_retired_screen_and_input_ops_rejected_and_unanswered() {
    let Some((bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };

    for retired in ["screen", "input"] {
        assert!(!ALL_OPS.contains(&retired), "{retired} still in ALL_OPS");
        let err = serve_rpc(&bus.conn, "h1", fake.clone(), &[retired])
            .err()
            .expect("serve_rpc must refuse retired op");
        assert!(
            err.to_string()
                .contains(&format!("unknown RPC op \"{retired}\"")),
            "{err:#}"
        );

        let subj = subject_rpc_from("h1", retired, client.conn().caller());
        let err = client
            .conn()
            .request(
                &subj,
                br#"{"action":"open","agent":"worker"}"#.to_vec(),
                Duration::from_secs(2),
            )
            .unwrap_err();
        assert!(
            is_no_responders(&err),
            "expected NoRespondersError: {err:#}"
        );
        assert_eq!(
            err.to_string(),
            format!(
                "no bus answering for host \"h1\" (is its bus running and linked, and does it allow \"{retired}\"?)"
            )
        );
    }
    assert_eq!(fake.last(), None);
}

#[test]
fn test_dispatch_local_reuses_cache_budget_caller_and_rejects_stream() {
    let Some(bus) = crate::common::TestBus::start() else {
        return;
    };
    struct LocalDispatchHandler {
        manage_calls: std::sync::atomic::AtomicUsize,
        last_caller: std::sync::Mutex<Option<Caller>>,
        last_send: std::sync::Mutex<Option<SendRequest>>,
        slow_in: (std::sync::Mutex<usize>, std::sync::Condvar),
    }
    impl agent_bus::Handler for LocalDispatchHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            Ok(agent_bus::ListResponse::default())
        }
        fn status(
            &self,
            ctx: &Context,
            req: StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            if req.agent == "slow" {
                let (lock, cv) = &self.slow_in;
                let mut n = lock.lock().unwrap();
                *n += 1;
                cv.notify_all();
                drop(n);
                let err = ctx.wait_done();
                return Err(err.into());
            }
            Ok(agent_bus::StatusResponse {
                status: "idle".into(),
                ..Default::default()
            })
        }
        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            Ok(CaptureResponse::default())
        }
        fn send(
            &self,
            ctx: &Context,
            req: SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            *self.last_send.lock().unwrap() = Some(req);
            Ok(Some(agent_bus::SendResponse {
                status: "typed".into(),
                ..Default::default()
            }))
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            Ok(())
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            Ok(agent_bus::DeliverResponse::default())
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            Ok(())
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn manage(
            &self,
            ctx: &Context,
            _req: agent_wire::ManageRequest,
        ) -> anyhow::Result<agent_wire::HostView> {
            *self.last_caller.lock().unwrap() = ctx.caller().cloned();
            let n = self
                .manage_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            Ok(agent_wire::HostView {
                host: "h1".into(),
                host_ver: n as u64,
                reachable: true,
                ..Default::default()
            })
        }
    }

    let h = Arc::new(LocalDispatchHandler {
        manage_calls: std::sync::atomic::AtomicUsize::new(0),
        last_caller: std::sync::Mutex::new(None),
        last_send: std::sync::Mutex::new(None),
        slow_in: (std::sync::Mutex::new(0), std::sync::Condvar::new()),
    });
    let srv = Arc::new(
        serve_rpc(
            &bus.conn,
            "h1",
            h.clone(),
            &[
                agent_bus::OP_LIST,
                agent_bus::OP_SEND,
                agent_bus::OP_MANAGE,
                agent_bus::OP_STATUS,
            ],
        )
        .unwrap(),
    );
    let ctx = Context::background();

    // OP_STREAM and ops outside allowed_ops are rejected cleanly.
    let err = srv
        .dispatch_local(&ctx, agent_bus::OP_STREAM, b"{}")
        .unwrap_err();
    assert!(err.contains("stream.sock"), "{err}");
    let err = srv
        .dispatch_local(&ctx, agent_bus::OP_TASKS, b"{}")
        .unwrap_err();
    assert!(err.contains("does not serve"), "{err}");
    let err = srv.dispatch_local(&ctx, "no-such-op", b"{}").unwrap_err();
    assert!(err.contains("unknown RPC op"), "{err}");

    // Local dispatch vouches caller as `Caller::verified("h1")`.
    let _ = srv
        .dispatch_local(
            &ctx,
            agent_bus::OP_SEND,
            br#"{"agent":"worker","message":"[from lead@other] hi"}"#,
        )
        .unwrap();
    assert_eq!(*h.last_caller.lock().unwrap(), Some(Caller::verified("h1")));
    assert_eq!(
        h.last_send.lock().unwrap().as_ref().unwrap().message,
        "[from lead@h1] hi"
    );

    // OP_MANAGE reply cache: second identical call hits cache without invoking
    // handler; `fresh: true` bypasses and refreshes cache; a write op (`send`)
    // invalidates it.
    let req_plain = br#"{"only":["agents"]}"#;
    let r1 = srv
        .dispatch_local(&ctx, agent_bus::OP_MANAGE, req_plain)
        .unwrap()
        .expect("manage data");
    assert_eq!(h.manage_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let r2 = srv
        .dispatch_local(&ctx, agent_bus::OP_MANAGE, req_plain)
        .unwrap()
        .expect("cached manage data");
    assert_eq!(r1.get(), r2.get());
    assert_eq!(
        h.manage_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "second manage call should hit ReplyCache"
    );
    let _ = srv
        .dispatch_local(
            &ctx,
            agent_bus::OP_MANAGE,
            br#"{"only":["agents"],"fresh":true}"#,
        )
        .unwrap();
    assert_eq!(
        h.manage_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "fresh: true must bypass ReplyCache"
    );
    let _ = srv
        .dispatch_local(
            &ctx,
            agent_bus::OP_SEND,
            br#"{"agent":"worker","message":"x"}"#,
        )
        .unwrap();
    let _ = srv
        .dispatch_local(&ctx, agent_bus::OP_MANAGE, req_plain)
        .unwrap();
    assert_eq!(
        h.manage_calls.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "write op must invalidate ReplyCache"
    );

    // Separate MAX_LOCAL_IN_FLIGHT budget is enforced across dispatch_local calls
    // without consuming the remote MAX_IN_FLIGHT slots.
    let (block_ctx, block_cancel) = Context::with_cancel(&Context::background());
    let mut holders = Vec::new();
    for _ in 0..agent_bus::MAX_LOCAL_IN_FLIGHT {
        let srv_cl = Arc::clone(&srv);
        let c_cl = block_ctx.clone();
        holders.push(std::thread::spawn(move || {
            let _ = srv_cl.dispatch_local(&c_cl, agent_bus::OP_STATUS, br#"{"agent":"slow"}"#);
        }));
    }
    {
        let (lock, cv) = &h.slow_in;
        let mut n = lock.lock().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while *n < agent_bus::MAX_LOCAL_IN_FLIGHT {
            let rem = deadline.saturating_duration_since(Instant::now());
            assert!(!rem.is_zero(), "only {} slow calls started", *n);
            let (next, _) = cv.wait_timeout(n, rem).unwrap();
            n = next;
        }
    }
    let busy_err = srv
        .dispatch_local(&ctx, agent_bus::OP_STATUS, br#"{"agent":"worker"}"#)
        .unwrap_err();
    assert!(
        busy_err.contains("busy:") && busy_err.contains("local"),
        "{busy_err}"
    );
    // Remote RPC over the bus must still succeed while local slots are full.
    let remote_client = RpcClient::new(bus.conn.clone(), agent_bus::DEFAULT_RPC_TIMEOUT);
    let remote_status = remote_client
        .status(
            &ctx,
            &agent_bus::AgentRef {
                name: "worker".into(),
                host: "h1".into(),
            },
        )
        .expect("remote status must not be starved by local dispatch_local budget");
    assert_eq!(remote_status.status, "idle");
    block_cancel.cancel();
    for th in holders {
        th.join().unwrap();
    }
    srv.stop();
}

#[test]
fn test_dispatch_local_with_slot_does_not_decrement_or_underflow_local_budget() {
    let Some(bus) = crate::common::TestBus::start() else {
        return;
    };
    struct PracticeManageHandler {
        manage_calls: Arc<AtomicUsize>,
    }
    impl agent_bus::Handler for PracticeManageHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            Ok(agent_bus::ListResponse::default())
        }
        fn status(&self, _: &Context, _: StatusRequest) -> anyhow::Result<StatusResponse> {
            Ok(StatusResponse::default())
        }
        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            Ok(CaptureResponse::default())
        }
        fn send(
            &self,
            _: &Context,
            _: SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            Ok(None)
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            Ok(())
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            Ok(agent_bus::DeliverResponse::default())
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            Ok(())
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn manage(
            &self,
            _: &Context,
            req: agent_wire::ManageRequest,
        ) -> anyhow::Result<agent_wire::HostView> {
            self.manage_calls.fetch_add(1, Ordering::SeqCst);
            Ok(agent_wire::HostView {
                host: "h1".into(),
                reachable: true,
                slices: req.only,
                ..Default::default()
            })
        }
        fn manage_cache_pre(&self, _req: &[u8]) -> Option<Vec<agent_bus::FileWatch>> {
            // Practice slice is uncached; returning None guarantees every
            // dispatch executes past the cache check through the slot/guard path.
            None
        }
    }

    let manage_calls = Arc::new(AtomicUsize::new(0));
    let srv = agent_bus::serve_rpc(
        &bus.conn,
        "h1",
        Arc::new(PracticeManageHandler {
            manage_calls: Arc::clone(&manage_calls),
        }),
        &[agent_bus::OP_MANAGE, agent_bus::OP_LIST],
    )
    .unwrap();
    let ctx = Context::background();

    let assert_free_local_slots = |expected_free: usize, why: &str| {
        let mut held = Vec::with_capacity(expected_free);
        for i in 0..expected_free {
            held.push(
                srv.acquire_local_slot()
                    .unwrap_or_else(|e| panic!("{why}: slot {i}/{expected_free} failed: {e}")),
            );
        }
        let full_err = srv
            .acquire_local_slot()
            .err()
            .unwrap_or_else(|| panic!("{why}: expected busy after {expected_free} free slots"));
        assert!(full_err.contains("busy:"), "{why}: {full_err}");
        drop(held);
    };

    // Exact overlapping sequence that wedged the hub bus in release builds:
    // 1. Request A acquires a local slot and runs an uncached `dispatch_local_with_slot(OP_MANAGE)`.
    // 2. Request B acquires a second local slot while A is still holding its slot.
    // 3. Request A drops its slot.
    // 4. Request B runs an uncached `dispatch_local_with_slot(OP_MANAGE)` (with eager
    //    `need_slot.then_some(WorkerGuard { .. })`, step 1 dropped `local_in_flight`
    //    1 -> 0, step 2 raised 0 -> 1, step 3 dropped 1 -> 0, and step 4 underflowed
    //    `0 - 1` -> panic in debug / `usize::MAX` in release!).
    let slot_a = srv.acquire_local_slot().unwrap();
    let _ = srv
        .dispatch_local_with_slot(
            &slot_a,
            &ctx,
            agent_bus::OP_MANAGE,
            br#"{"only":["practice"],"fresh":true}"#,
        )
        .unwrap();
    assert_eq!(
        manage_calls.load(Ordering::SeqCst),
        1,
        "first dispatch must bypass cache and reach handler"
    );
    assert_free_local_slots(
        agent_bus::MAX_LOCAL_IN_FLIGHT - 1,
        "slot_a must still occupy 1 slot after first dispatch_local_with_slot",
    );

    let slot_b = srv.acquire_local_slot().unwrap();
    drop(slot_a);
    let _ = srv
        .dispatch_local_with_slot(
            &slot_b,
            &ctx,
            agent_bus::OP_MANAGE,
            br#"{"only":["practice"],"fresh":true}"#,
        )
        .unwrap();
    assert_eq!(
        manage_calls.load(Ordering::SeqCst),
        2,
        "second overlapping dispatch must bypass cache and run the slot/guard path"
    );
    assert_free_local_slots(
        agent_bus::MAX_LOCAL_IN_FLIGHT - 1,
        "slot_b must still occupy 1 slot after second dispatch_local_with_slot",
    );
    drop(slot_b);

    // Re-check full slot count after both overlapping slots drop: exactly
    // `MAX_LOCAL_IN_FLIGHT` slots must be available (`local_in_flight == 0`).
    assert_free_local_slots(
        agent_bus::MAX_LOCAL_IN_FLIGHT,
        "local_in_flight must return to 0 after dropping slot_a and slot_b",
    );

    // Subsequent local calls must succeed, leave the full budget free, and let
    // `srv.stop()` drain immediately (`active_workers == 0`).
    let _ = srv.dispatch_local(&ctx, agent_bus::OP_LIST, b"{}").unwrap();
    assert_free_local_slots(
        agent_bus::MAX_LOCAL_IN_FLIGHT,
        "local_in_flight must return to 0 after dispatch_local",
    );
    srv.stop();
}

#[test]
fn test_call_raw_sanitizes_json_and_rejects_stream() {
    let Some(bus) = crate::common::TestBus::start() else {
        return;
    };
    struct DirtyHandler;
    impl agent_bus::Handler for DirtyHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("err \x1b]0;pwn\x07msg")
        }
        fn status(
            &self,
            _: &Context,
            _: StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            Ok(agent_bus::StatusResponse {
                status: "waiting\x1b[31m".into(),
                detail: "hi\x07there".into(),
                tool_input: r#"{"command":"echo \u001b]52;c;pwn\u0007ok"}"#.into(),
                ..Default::default()
            })
        }
        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
    }

    let srv = serve_rpc(
        &bus.conn,
        "h1",
        Arc::new(DirtyHandler),
        &[agent_bus::OP_LIST, agent_bus::OP_STATUS],
    )
    .unwrap();
    let client = RpcClient::new(bus.conn.clone(), Duration::from_secs(5));
    let ctx = Context::background();

    assert!(
        client
            .call_raw(&ctx, "h1", agent_bus::OP_STREAM, b"{}")
            .unwrap_err()
            .to_string()
            .contains("stream.sock")
    );
    assert!(client.call_raw(&ctx, "h1", "bad/op", b"{}").is_err());

    let raw = client
        .call_raw(&ctx, "h1", agent_bus::OP_STATUS, br#"{"agent":"worker"}"#)
        .unwrap()
        .expect("status data");
    let v: serde_json::Value = serde_json::from_str(raw.get()).unwrap();
    let status_s = v["status"].as_str().unwrap();
    let detail_s = v["detail"].as_str().unwrap();
    let ti_s = v["tool_input"].as_str().unwrap();
    assert!(!status_s.contains('\x1b'), "{status_s:?}");
    assert!(!detail_s.contains('\x07'), "{detail_s:?}");
    let ti_v: serde_json::Value = serde_json::from_str(ti_s).unwrap();
    let cmd = ti_v["command"].as_str().unwrap();
    assert!(
        !cmd.contains('\x1b') && !cmd.contains('\x07') && cmd.contains("ok"),
        "nested tool_input was not sanitized: {cmd:?}"
    );

    let err = client
        .call_raw(&ctx, "h1", agent_bus::OP_LIST, b"{}")
        .unwrap_err()
        .to_string();
    assert!(
        !err.contains('\x1b') && !err.contains('\x07') && err.contains("msg"),
        "{err:?}"
    );

    srv.stop();
}

#[test]
fn test_rpc_transcript_round_trip_sanitization_and_narrowed_ops() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let w = worker();

    let resp = client
        .transcript(
            &ctx,
            &w,
            TranscriptRequest {
                agent: "ignored".into(),
                session_id: String::new(),
                from: -1,
                from_seq: -1,
                until: -1,
                tail: false,
                max_bytes: 0,
                talk: true,
                results: "none".into(),
                requests: false,
                session_token: "tok-1".into(),
            },
        )
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Transcript(TranscriptRequest {
            agent: "worker".into(),
            session_id: String::new(),
            from: -1,
            from_seq: -1,
            until: -1,
            tail: false,
            max_bytes: MAX_TRANSCRIPT_REPLY,
            talk: true,
            results: "none".into(),
            requests: false,
            session_token: "tok-1".into(),
        }))
    );
    assert!(resp.scrubbed && resp.eof && !resp.truncated);
    assert_eq!(resp.session_token, "tok-1");
    assert!(!resp.session_changed);
    assert_eq!(resp.agent, "worker[31m");
    assert_eq!(resp.session.session_id, "sess]0;evil-1");
    assert_eq!(resp.session.project, "proj");
    assert_eq!(resp.session.title, "hi [2Jthere");
    // Newlines are kept while ESC / BEL are stripped inside nested event JSON.
    let say_text = resp.events[0]
        .pointer("/say/text")
        .unwrap()
        .as_str()
        .unwrap();
    assert!(
        !say_text.contains('\x1b') && !say_text.contains('\x07'),
        "{say_text:?}"
    );
    assert!(
        say_text.contains("hello ") && say_text.contains("\nline2"),
        "{say_text:?}"
    );

    // Bad window rejected before handler runs.
    let err = client
        .transcript(
            &ctx,
            &w,
            TranscriptRequest {
                from: 100,
                until: 50,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("greater than from"), "{err:#}");

    // `tail` + `from` rejected before handler runs.
    let err = client
        .transcript(
            &ctx,
            &w,
            TranscriptRequest {
                tail: true,
                from: 0,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("tail"), "{err:#}");

    // `from_seq` without non-negative `from` rejected before handler runs.
    let err = client
        .transcript(
            &ctx,
            &w,
            TranscriptRequest {
                from: -1,
                from_seq: 0,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("from_seq"), "{err:#}");

    // Bad `session_id` (path traversal) rejected before handler runs.
    let err = client
        .transcript_on_host(
            &ctx,
            &w.host,
            TranscriptRequest {
                session_id: "../etc/passwd".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("session_id"), "{err:#}");

    // Session-only request via `transcript_on_host` delivers empty agent + session_id.
    let _ = client
        .transcript_on_host(
            &ctx,
            &w.host,
            TranscriptRequest {
                session_id: "claude:sess-42".into(),
                tail: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Transcript(TranscriptRequest {
            agent: String::new(),
            session_id: "claude:sess-42".into(),
            tail: true,
            max_bytes: MAX_TRANSCRIPT_REPLY,
            ..Default::default()
        }))
    );

    // Narrowed server omitting OP_TRANSCRIPT answers NoRespondersError.
    let without: Vec<&str> = DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|&op| op != OP_TRANSCRIPT)
        .collect();
    let Some((_bus2, _fake2, client2, _srv2)) = serve_fake(&without, Duration::ZERO) else {
        return;
    };
    let err = client2
        .transcript(&ctx, &w, TranscriptRequest::default())
        .unwrap_err();
    assert!(
        is_no_responders(&err),
        "expected NoRespondersError: {err:#}"
    );
}

#[test]
fn test_rpc_transcript_in_flight_budget_isolated_from_status() {
    use std::sync::mpsc;

    struct BlockingTranscript {
        entered: mpsc::Sender<()>,
        release: (std::sync::Mutex<bool>, std::sync::Condvar),
    }

    impl agent_bus::Handler for BlockingTranscript {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            unreachable!()
        }
        fn status(&self, _: &Context, _: StatusRequest) -> anyhow::Result<StatusResponse> {
            Ok(StatusResponse {
                status: "idle".into(),
                ..Default::default()
            })
        }
        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            unreachable!()
        }
        fn send(
            &self,
            _: &Context,
            _: SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            unreachable!()
        }
        fn respond(&self, _: &Context, _: RespondRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn deliver(
            &self,
            _: &Context,
            _: RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            unreachable!()
        }
        fn keys(&self, _: &Context, _: KeysRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn spawn(&self, _: &Context, _: SpawnRequest) -> anyhow::Result<SpawnResponse> {
            unreachable!()
        }
        fn friction(
            &self,
            _: &Context,
            _: FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            unreachable!()
        }
        fn logs(&self, _: &Context, _: LogsRequest) -> anyhow::Result<agent_bus::LogsResponse> {
            unreachable!()
        }
        fn resume(&self, _: &Context, _: ResumeRequest) -> anyhow::Result<ResumeResponse> {
            unreachable!()
        }
        fn transcript(
            &self,
            _: &Context,
            req: TranscriptRequest,
        ) -> anyhow::Result<TranscriptResponse> {
            let _ = self.entered.send(());
            let (lock, cv) = &self.release;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = cv.wait(open).unwrap();
            }
            Ok(TranscriptResponse {
                agent: req.agent,
                scrubbed: true,
                eof: true,
                ..Default::default()
            })
        }
    }

    let Some(bus) = TestBus::start() else {
        return;
    };
    let (tx, rx) = mpsc::channel();
    let h = Arc::new(BlockingTranscript {
        entered: tx,
        release: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
    });
    let _srv = serve_rpc(&bus.conn, "h1", h.clone(), ALL_OPS).unwrap();

    // Fill all MAX_TRANSCRIPT_IN_FLIGHT slots with blocked requests.
    let mut workers = Vec::with_capacity(MAX_TRANSCRIPT_IN_FLIGHT);
    for _ in 0..MAX_TRANSCRIPT_IN_FLIGHT {
        let c = RpcClient::new(bus.connect_another(), Duration::from_secs(10));
        workers.push(std::thread::spawn(move || {
            c.transcript(
                &Context::background(),
                &worker(),
                TranscriptRequest::default(),
            )
            .unwrap()
        }));
    }
    for _ in 0..MAX_TRANSCRIPT_IN_FLIGHT {
        rx.recv_timeout(Duration::from_secs(5))
            .expect("transcript worker did not enter handler");
    }

    // One more transcript call is immediately rejected as busy.
    let probe = RpcClient::new(bus.connect_another(), Duration::from_secs(5));
    let err = probe
        .transcript(
            &Context::background(),
            &worker(),
            TranscriptRequest::default(),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(&format!(
            "busy: {MAX_TRANSCRIPT_IN_FLIGHT} transcript requests already in flight"
        )),
        "{err:#}"
    );

    // Status uses the separate MAX_IN_FLIGHT budget and still answers immediately.
    let st = probe.status(&Context::background(), &worker()).unwrap();
    assert_eq!(st.status, "idle");

    // Release all blocked transcript requests and verify clean completion.
    {
        let (lock, cv) = &h.release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    for w in workers {
        assert!(w.join().unwrap().eof);
    }
}

#[test]
fn test_rpc_server_stop_cancels_in_flight_handler_promptly() {
    let Some(bus) = crate::common::TestBus::start() else {
        return;
    };
    struct BlockingHandler {
        entered: std::sync::mpsc::SyncSender<()>,
        handler_err: std::sync::Mutex<Option<String>>,
        handler_canceled: std::sync::atomic::AtomicBool,
    }
    impl agent_bus::Handler for BlockingHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            unreachable!()
        }
        fn status(
            &self,
            ctx: &Context,
            _: StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            let _ = self.entered.send(());
            let err: anyhow::Error = ctx.wait_done().into();
            if agent_bus::is_canceled(&err) {
                self.handler_canceled
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            *self.handler_err.lock().unwrap() = Some(format!("{err:#}"));
            Err(err)
        }
        fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
            unreachable!()
        }
        fn send(
            &self,
            _: &Context,
            _: SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            unreachable!()
        }
        fn respond(&self, _: &Context, _: RespondRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn deliver(
            &self,
            _: &Context,
            _: RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            unreachable!()
        }
        fn keys(&self, _: &Context, _: KeysRequest) -> anyhow::Result<()> {
            unreachable!()
        }
        fn spawn(&self, _: &Context, _: SpawnRequest) -> anyhow::Result<SpawnResponse> {
            unreachable!()
        }
        fn friction(
            &self,
            _: &Context,
            _: FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            unreachable!()
        }
        fn logs(&self, _: &Context, _: LogsRequest) -> anyhow::Result<agent_bus::LogsResponse> {
            unreachable!()
        }
        fn resume(&self, _: &Context, _: ResumeRequest) -> anyhow::Result<ResumeResponse> {
            unreachable!()
        }
    }

    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let h = Arc::new(BlockingHandler {
        entered: entered_tx,
        handler_err: std::sync::Mutex::new(None),
        handler_canceled: std::sync::atomic::AtomicBool::new(false),
    });
    let srv = serve_rpc(&bus.conn, "h1", h.clone(), &[OP_STATUS]).unwrap();

    let caller = RpcClient::new(bus.connect_another(), Duration::from_secs(10));
    let call_thread = std::thread::spawn(move || caller.status(&Context::background(), &worker()));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("handler did not start");

    let stop_started = Instant::now();
    srv.stop();
    assert!(
        stop_started.elapsed() < Duration::from_secs(2),
        "RpcServer::stop took too long: {:?}",
        stop_started.elapsed()
    );
    let call_err = call_thread
        .join()
        .unwrap()
        .expect_err("in-flight call should fail on server stop");
    assert!(
        h.handler_canceled.load(std::sync::atomic::Ordering::SeqCst),
        "in-flight handler context was not canceled on RpcServer::stop (handler_err={:?}, call_err={call_err:#})",
        h.handler_err.lock().unwrap()
    );
}

#[test]
fn test_task_store_hosts_ctx_honors_cancellation() {
    let Some(bus) = crate::common::TestBus::start() else {
        return;
    };
    let (ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let started = Instant::now();
    let err = agent_bus::task_store_hosts_ctx(&bus.conn, &ctx)
        .expect_err("canceled context must abort task_store_hosts_ctx");
    assert!(
        agent_bus::is_canceled(&err),
        "expected canceled error, got: {err:#}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "canceled task_store_hosts_ctx should return immediately, took {:?}",
        started.elapsed()
    );
}
