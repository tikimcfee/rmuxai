//! Port of `tests/natsbus/rpc_test.go`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_bus::{
    ALL_OPS, AgentRef, Caller, CaptureRequest, Context, DEFAULT_REMOTE_OPS, FRICTION_LINK,
    FRICTION_RESOLVE, FRICTION_UNLINK, FrictionEntry, FrictionRef, FrictionRequest, INPUT_CLOSE,
    INPUT_OPEN, INPUT_RELEASE, INPUT_RESIZE, INPUT_SEND, INPUT_TAKE, InputFailed, InputItem,
    InputKey, InputMouse, InputOpened, InputRequest, InputSize, KeysRequest, KeysResponse,
    LogsRequest, MAX_INPUT_BATCH, OP_CAPTURE, OP_FRICTION, OP_INPUT, OP_KEYS, OP_LIST, OP_RESPOND,
    OP_SCREEN, OP_SEND, OP_SPAWN, OP_STATE, OP_STATUS, RESPONSE_DENY, RPCResponse, RemoteError,
    RespondRequest, ResumeRequest, ResumeResponse, RpcClient, RpcServer, SCREEN_CLOSE, SCREEN_LIST,
    SCREEN_NEXT, SCREEN_OPEN, SCREEN_REPAINT, SCREEN_VIEW, ScreenOpened, ScreenRequest, ScreenView,
    SendRequest, SpawnRequest, SpawnResponse, StateRequest, StatusRequest, StatusResponse,
    connect_local, is_no_responders, serve_rpc, subject_rpc, subject_rpc_from,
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

    // --raw asks for cells (never for raw text) and draws them here: SGR built from the runs,
    // the hostile run's controls dropped.
    let out = client.capture(&ctx, &w, 20, true).unwrap();
    assert_eq!(out, "screen of worker\x1b[0;1;31m red\x1b[0m[2Jx\n");
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Capture(CaptureRequest {
            agent: "worker".to_string(),
            lines: 20,
            raw: false,
            grid: true,
        }))
    );
    let out = client.capture(&ctx, &w, 20, false).unwrap();
    assert_eq!(out, "screen of worker");

    // --json gets the cells, their text cleaned.
    let g = client.capture_grid(&ctx, &w, 20).unwrap();
    assert_eq!(g.grid[0].runs[2].text, "[2Jx");
    assert_eq!(g.grid[0].runs[1].attrs, vec![g3d_wire::GridAttr::Bold]);
    assert!(g.cursor.is_some());

    // A host that predates grid capture: --raw gets its plain text (it was never asked for
    // raw), with no escape sequence of its own; --json says why it has nothing.
    let old = AgentRef::new("oldhost", "h1");
    let out = client.capture(&ctx, &old, 20, true).unwrap();
    assert_eq!(out, "a   b bold\n");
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

// screen: open and close answer JSON; next answers termd's frames as the
// payload, bytes as they are (none of them valid UTF-8 or JSON), with what
// they hold in a JSON attachment, and its failures in the attachment too.
#[test]
fn test_rpc_screen_open_next_close() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();

    let o = client.screen_open(&ctx, &worker(), 800).unwrap();
    assert_eq!(
        o,
        ScreenOpened {
            stream: "s1".into(),
            handle: 7,
            cols: 80,
            rows: 24,
            seq: 100,
            instance: "inst-1".into(),
            generation: 2,
            watched: false,
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_OPEN.into(),
            agent: "worker".into(),
            history_rows: 800,
            ..Default::default()
        }))
    );

    let got = client.screen_next(&ctx, "h1", "s1", 4096).unwrap();
    assert_eq!(got.frames, common::fake_screen_frames());
    assert_eq!(
        (got.seq, got.lagged, got.closed, got.generation),
        (123, true, false, 7)
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_NEXT.into(),
            stream: "s1".into(),
            max_bytes: 4096,
            ..Default::default()
        }))
    );

    // A payload past the 256 KiB a next carries by default goes whole.
    let big = client.screen_next(&ctx, "h1", "big", 0).unwrap();
    assert_eq!(big.frames.len(), 300_000);
    assert!(
        big.frames
            .iter()
            .enumerate()
            .all(|(i, b)| *b == (i % 251) as u8)
    );
    assert!(big.closed);

    // The stream failing comes in the attachment: a RemoteError.
    let err = client.screen_next(&ctx, "h1", "gone", 0).unwrap_err();
    let remote = err.downcast_ref::<RemoteError>().expect("a RemoteError");
    assert_eq!(remote.msg, "no screen stream \"gone\": it closed");

    client.screen_close(&ctx, "h1", "s1").unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_CLOSE.into(),
            stream: "s1".into(),
            ..Default::default()
        }))
    );

    // The handler's refusal of an open, as any op's.
    let err = client
        .screen_open(&ctx, &AgentRef::new("ghost", "h1"), 0)
        .unwrap_err();
    assert_eq!(err.to_string(), "agent \"ghost\" not found");
}

// A malformed screen request is refused before the handler, as an ordinary
// (JSON) error reply, which a next reads the same as one in its attachment.
#[test]
fn test_rpc_screen_requests_checked() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let err = client.screen_next(&ctx, "h1", "", 0).unwrap_err();
    assert!(err.downcast_ref::<RemoteError>().is_some(), "{err:#}");
    assert_eq!(err.to_string(), "screen next request names no stream");
    let err = client.screen_next(&ctx, "h1", "a/b", 0).unwrap_err();
    assert_eq!(
        err.to_string(),
        "screen next request's stream isn't a stream id"
    );
    let err = client
        .screen_open(&ctx, &AgentRef::new("bad name", "h1"), 0)
        .unwrap_err();
    assert!(err.to_string().contains("invalid agent name"), "{err}");
    assert_eq!(fake.last(), None);
}

// A next the server is stopped under ends for its caller, and the handler
// sees its context done rather than holding the stop up.
#[test]
fn test_rpc_screen_next_ends_when_the_server_stops() {
    let Some((_bus, fake, client, srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let h = std::thread::spawn(move || client.screen_next(&Context::background(), "h1", "slow", 0));
    let deadline = Instant::now() + Duration::from_secs(5);
    while fake.last().is_none() {
        assert!(Instant::now() < deadline, "the next never arrived");
        std::thread::sleep(Duration::from_millis(5));
    }
    let start = Instant::now();
    srv.stop();
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "stop waited on the next"
    );
    let _ = h.join().unwrap();
}

// screen has an in-flight budget of its own: streams' waiting nexts fill it
// and get busy past it, while every other op is still served.
#[test]
fn test_rpc_screen_has_its_own_budget() {
    let Some((_bus, _fake, client, srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let mut waiting = Vec::new();
    for _ in 0..agent_bus::MAX_SCREEN_IN_FLIGHT {
        let c = client.clone();
        waiting.push(std::thread::spawn(move || {
            let _ = c.screen_next(&Context::background(), "h1", "slow", 0);
        }));
    }
    // Each probe is either busy or one more next waiting (its caller gives up
    // after 300ms; the far side waits on), until the budget is full.
    let deadline = Instant::now() + Duration::from_secs(20);
    let busy = loop {
        assert!(Instant::now() < deadline, "screen never got busy");
        let (ctx, cancel) =
            Context::with_timeout(&Context::background(), Duration::from_millis(300));
        let res = client.screen_next(&ctx, "h1", "slow", 0);
        cancel.cancel();
        if let Err(e) = res
            && e.to_string().starts_with("busy:")
        {
            break e.to_string();
        }
    };
    assert_eq!(
        busy,
        format!(
            "busy: {} screen requests already in flight",
            agent_bus::MAX_SCREEN_IN_FLIGHT
        )
    );
    let st = client.status(&Context::background(), &worker()).unwrap();
    assert_eq!(st.status, "waiting", "status was starved");
    srv.stop();
    for w in waiting {
        w.join().unwrap();
    }
}

// A host whose --remote-ops leaves screen out doesn't answer it, and says
// which op to allow.
#[test]
fn test_rpc_screen_not_served() {
    let ops: Vec<&str> = DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| *op != OP_SCREEN)
        .collect();
    let Some((_bus, fake, client, _srv)) = serve_fake(&ops, Duration::ZERO) else {
        return;
    };
    let err = client
        .screen_open(&Context::background(), &worker(), 0)
        .unwrap_err();
    assert!(agent_bus::is_unanswered(&err), "{err:#}");
    assert!(
        err.to_string().contains("does it allow \"screen\""),
        "{err}"
    );
    let err = client
        .screen_next(&Context::background(), "h1", "s1", 0)
        .unwrap_err();
    assert!(agent_bus::is_unanswered(&err), "{err:#}");
    assert_eq!(fake.last(), None);
}

fn input_req(action: &str) -> InputRequest {
    InputRequest {
        action: action.into(),
        session: "i1".into(),
        ..Default::default()
    }
}

// input: open names the agent and who asks; send carries a seq and items
// (bytes as base64, a key event, a paste) and answers what each wrote, or
// the item refused, its text sanitized; take, resize and release answer the
// size; a take's refusal is the handler's error.
#[test]
fn test_rpc_input_actions() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();

    let o = client.input_open(&ctx, &worker(), "lead@laptop-2").unwrap();
    assert_eq!(
        o,
        InputOpened {
            session: "i1".into(),
            handle: 7,
            cols: 80,
            rows: 24,
            instance: "inst-1".into(),
            generation: 2,
            watched: false,
            lease_recall: true,
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            action: INPUT_OPEN.into(),
            agent: "worker".into(),
            from: "lead@test".into(),
            ..Default::default()
        }))
    );

    let key = InputKey {
        code: "ArrowUp".into(),
        key: "ArrowUp".into(),
        ..Default::default()
    };
    let items = vec![
        InputItem::of_bytes(b"\x1b[A\x00\xff"),
        InputItem {
            key: Some(key),
            ..Default::default()
        },
        InputItem {
            paste: Some("one\ntwo".into()),
            allow_unsafe: true,
            ..Default::default()
        },
    ];
    let sent = client
        .input_send(&ctx, "h1", "i1", 3, items.clone())
        .unwrap();
    assert_eq!(
        (sent.seq, sent.written.as_slice(), sent.failed),
        (3, &[5, 14, 7][..], None)
    );
    let Some(RecordedReq::Input(got)) = fake.last() else {
        panic!("no input request recorded");
    };
    assert_eq!((got.action.as_str(), got.seq), (INPUT_SEND, 3));
    assert_eq!(got.items, items);
    assert_eq!(got.items[0].bytes.as_deref(), Some("G1tBAP8="));
    assert_eq!(
        got.items[0].decoded().unwrap().unwrap(),
        b"\x1b[A\x00\xff".to_vec()
    );

    let bad = vec![
        InputItem::of_bytes(b"x"),
        InputItem {
            paste: Some("bad".into()),
            ..Default::default()
        },
        InputItem::of_bytes(b"y"),
    ];
    let sent = client.input_send(&ctx, "h1", "i1", 4, bad).unwrap();
    assert_eq!(sent.written, vec![1]);
    assert_eq!(
        sent.failed,
        Some(InputFailed {
            item: 1,
            code: "unsafe_paste".into(),
            message: "a line break [31m".into(),
        })
    );

    let err = client
        .input_take(&ctx, "h1", "i1", 100, 30, false)
        .unwrap_err();
    assert!(err.to_string().contains("already has an owner"), "{err}");
    assert_eq!(
        client.input_take(&ctx, "h1", "i1", 100, 30, true).unwrap(),
        InputSize {
            cols: 100,
            rows: 30,
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            cols: 100,
            rows: 30,
            force: true,
            ..input_req(INPUT_TAKE)
        }))
    );
    assert_eq!(
        client.input_resize(&ctx, "h1", "i1", 90, 20).unwrap(),
        InputSize {
            cols: 90,
            rows: 20,
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            cols: 90,
            rows: 20,
            ..input_req(INPUT_RESIZE)
        }))
    );
    assert_eq!(
        client.input_release(&ctx, "h1", "i1").unwrap(),
        InputSize {
            cols: 80,
            rows: 24,
            ..Default::default()
        }
    );
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(input_req(INPUT_RELEASE)))
    );
    client.input_close(&ctx, "h1", "i1").unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(input_req(INPUT_CLOSE)))
    );

    let err = client
        .input_open(&ctx, &AgentRef::new("ghost", "h1"), "")
        .unwrap_err();
    assert_eq!(err.to_string(), "agent \"ghost\" not found");
}

// A malformed input request is refused before the handler: an item with
// none or two of bytes, key and paste, bytes that aren't base64, a batch
// over its most, a send with no seq, a resize with no size, a session id
// that isn't one, a from with no host.
#[test]
fn test_rpc_input_requests_checked() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();
    let send = |seq: u64, items: Vec<InputItem>| client.input_send(&ctx, "h1", "i1", seq, items);
    let two = InputItem {
        paste: Some("x".into()),
        ..InputItem::of_bytes(b"x")
    };
    for (res, want) in [
        (
            send(1, vec![InputItem::default()]),
            "exactly one of bytes, key, paste and mouse",
        ),
        (
            send(1, vec![two]),
            "exactly one of bytes, key, paste and mouse",
        ),
        (
            send(
                1,
                vec![InputItem {
                    bytes: Some("not base64!".into()),
                    ..Default::default()
                }],
            ),
            "aren't base64",
        ),
        (
            send(
                1,
                vec![InputItem::of_bytes(&vec![b'x'; MAX_INPUT_BATCH + 1])],
            ),
            "send it in parts",
        ),
        (send(0, vec![]), "has no seq"),
        (
            send(
                1,
                vec![InputItem {
                    allow_unsafe: true,
                    ..InputItem::of_bytes(b"x")
                }],
            ),
            "goes with a paste only",
        ),
    ] {
        let err = res.unwrap_err();
        assert!(err.downcast_ref::<RemoteError>().is_some(), "{err:#}");
        assert!(err.to_string().contains(want), "{want}: {err}");
    }
    let err = client.input_resize(&ctx, "h1", "i1", 0, 20).unwrap_err();
    assert!(err.to_string().contains("needs cols and rows"), "{err}");
    let err = client.input_close(&ctx, "h1", "a/b").unwrap_err();
    assert!(err.to_string().contains("isn't a session id"), "{err}");
    let err = client.input_open(&ctx, &worker(), "lead").unwrap_err();
    assert!(err.to_string().contains("names no host"), "{err}");
    // 1.9 request validation checks.
    let err = client
        .input_open_agent_with(
            &ctx,
            &worker(),
            "",
            "",
            Some(agent_bus::InputDims { cols: 0, rows: 24 }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("viewport needs cols and rows"),
        "{err}"
    );
    let err = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(80),
                rows: Some(24),
                if_vacant: false,
                transient: false,
                lease: Some("bad-durable-lease".into()),
                recall: false,
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("lease requires transient: true"),
        "{err}"
    );
    let err = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(80),
                rows: Some(24),
                if_vacant: true,
                transient: true,
                lease: Some("bad\x1btoken".into()),
                recall: false,
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("isn't a valid recall token"),
        "{err}"
    );
    let err = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(80),
                rows: Some(24),
                if_vacant: true,
                transient: true,
                lease: None,
                recall: true,
            },
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("recall requires transient: true and lease"),
        "{err}"
    );
    let err = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(80),
                rows: Some(24),
                if_vacant: true,
                transient: false,
                lease: Some("tok-1".into()),
                recall: true,
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("lease requires transient: true"),
        "{err}"
    );
    let err = client
        .input_release_with(
            &ctx,
            "h1",
            "i1",
            Some(agent_bus::InputDims {
                cols: 5000,
                rows: 24,
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("restore needs cols and rows"),
        "{err}"
    );
    let err = client.input_viewport(&ctx, "h1", "i1", 0, 24).unwrap_err();
    assert!(err.to_string().contains("needs cols and rows"), "{err}");
    assert_eq!(fake.last(), None);
}

// 1.9 additive input fields round-trip over the bus and sanitize hostile
// strings on receipt (lease token, owned message, owner client).
#[test]
fn test_rpc_input_1_9_round_trip_and_sanitization() {
    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();

    let vp = Some(agent_bus::InputDims {
        cols: 120,
        rows: 36,
    });
    let _ = client
        .input_open_agent_with(&ctx, &worker(), "lead@h2", "", vp)
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            action: INPUT_OPEN.into(),
            agent: "worker".into(),
            from: "lead@test".into(),
            viewport: vp,
            ..Default::default()
        }))
    );

    // Structured `owned` refusal sanitizes `message` and `owner.client`.
    let refused = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(100),
                rows: Some(30),
                if_vacant: true,
                transient: true,
                lease: None,
                recall: false,
            },
        )
        .unwrap();
    let owned = refused.owned.expect("expected structured owned refusal");
    assert!(!owned.message.contains('\x1b') && !owned.message.contains('\x07'));
    let owner = owned.owner.expect("expected InputOwner");
    assert_eq!(owner.conn, 9);
    assert_eq!(owner.client, "rmuxai-input/laptop-2[31m");
    assert!(owner.transient);

    // Displacing transient take returns sanitized `lease`, `transient`, and `generation`.
    let taken = client
        .input_take_with(
            &ctx,
            "h1",
            "i1",
            agent_bus::InputTake {
                cols: Some(100),
                rows: Some(30),
                if_vacant: false,
                transient: true,
                lease: None,
                recall: false,
            },
        )
        .unwrap();
    assert_eq!(taken.transient, Some(true));
    assert_eq!(taken.generation, 3);
    assert_eq!(taken.lease, "tok-1");
    assert!(taken.owned.is_none());

    // `release` with explicit `restore` and `viewport` round-trip.
    let restore = Some(agent_bus::InputDims { cols: 88, rows: 28 });
    let _ = client
        .input_release_with(&ctx, "h1", "i1", restore)
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            restore,
            ..input_req(INPUT_RELEASE)
        }))
    );
    client.input_viewport(&ctx, "h1", "i1", 132, 42).unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            cols: 132,
            rows: 42,
            ..input_req(agent_bus::INPUT_VIEWPORT)
        }))
    );
}

// input has an in-flight budget of its own: screen nexts waiting don't keep
// typing out, input's own past its most get busy, and other ops are served
// meanwhile.
#[test]
fn test_rpc_input_has_its_own_budget() {
    let Some((_bus, _fake, client, srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let mut waiting = Vec::new();
    for _ in 0..agent_bus::MAX_SCREEN_IN_FLIGHT {
        let c = client.clone();
        waiting.push(std::thread::spawn(move || {
            let _ = c.screen_next(&Context::background(), "h1", "slow", 0);
        }));
    }
    for _ in 0..agent_bus::MAX_INPUT_IN_FLIGHT {
        let c = client.clone();
        waiting.push(std::thread::spawn(move || {
            let _ = c.input_send(&Context::background(), "h1", "slow", 1, vec![]);
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    let busy = loop {
        assert!(Instant::now() < deadline, "input never got busy");
        let (ctx, cancel) =
            Context::with_timeout(&Context::background(), Duration::from_millis(300));
        let res = client.input_send(&ctx, "h1", "slow", 1, vec![]);
        cancel.cancel();
        if let Err(e) = res
            && e.to_string().starts_with("busy:")
        {
            break e.to_string();
        }
    };
    assert_eq!(
        busy,
        format!(
            "busy: {} input requests already in flight",
            agent_bus::MAX_INPUT_IN_FLIGHT
        )
    );
    let st = client.status(&Context::background(), &worker()).unwrap();
    assert_eq!(st.status, "waiting", "status was starved");
    srv.stop();
    for w in waiting {
        w.join().unwrap();
    }
}

// Typing isn't starved by screens: with screen's budget full of waiting
// nexts, a send is served at once.
#[test]
fn test_rpc_input_beside_full_screens() {
    let Some((_bus, _fake, client, srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let mut waiting = Vec::new();
    for _ in 0..agent_bus::MAX_SCREEN_IN_FLIGHT + 4 {
        let c = client.clone();
        waiting.push(std::thread::spawn(move || {
            let _ = c.screen_next(&Context::background(), "h1", "slow", 0);
        }));
    }
    std::thread::sleep(Duration::from_millis(500));
    let sent = client
        .input_send(
            &Context::background(),
            "h1",
            "i1",
            1,
            vec![InputItem::of_bytes(b"ls\r")],
        )
        .unwrap();
    assert_eq!(sent.written, vec![3]);
    srv.stop();
    for w in waiting {
        w.join().unwrap();
    }
}

// A host whose --remote-ops leaves input out doesn't answer it, and says
// which op to allow.
#[test]
fn test_rpc_input_not_served() {
    let ops: Vec<&str> = DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|op| *op != OP_INPUT)
        .collect();
    let Some((_bus, fake, client, _srv)) = serve_fake(&ops, Duration::ZERO) else {
        return;
    };
    let err = client
        .input_open(&Context::background(), &worker(), "")
        .unwrap_err();
    assert!(agent_bus::is_unanswered(&err), "{err:#}");
    assert!(err.to_string().contains("does it allow \"input\""), "{err}");
    assert_eq!(fake.last(), None);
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
                &subject_rpc("h1", op),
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
        "the same request within the TTL reuses the reply"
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
// another host's name is taken (it's what the lists would know), so here, on
// a bus that isn't that host's, the call goes legacy, unverified.
#[test]
fn test_rpc_a_bad_identity_name_falls_back_to_the_configs() {
    let Some(_) = common::require_busd() else {
        return;
    };
    let bus = TestBus::start_as("Mixed");
    let fake = FakeRpc::new();
    let _srv = serve_rpc(&bus.conn, "h1", fake.clone(), ALL_OPS).unwrap();
    let host_file = bus.host.dir().join("host");
    for (content, want) in [
        ("a/b\n", Caller::verified("Mixed")),
        ("x y\n", Caller::verified("Mixed")),
        ("*\n", Caller::verified("Mixed")),
        ("**\n", Caller::verified("Mixed")),
        ("Mixed\nextra\n", Caller::verified("Mixed")),
        ("\u{feff}Mixed\n", Caller::verified("Mixed")),
        ("", Caller::verified("Mixed")),
        ("Other\n", Caller::unverified()),
    ] {
        std::fs::write(&host_file, content).unwrap();
        let conn = connect_local(bus.host.dir(), "Mixed").unwrap();
        let client = RpcClient::new(conn, Duration::from_secs(3));
        client.list(&Context::background(), "h1").unwrap();
        assert_eq!(fake.last_caller(), Some(want), "host file {content:?}");
    }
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

// The legacy key (an older caller, or a call through an older hub) is still
// served, with no verified caller: a send's tag stays as claimed, marked.
#[test]
fn test_rpc_legacy_key_is_served_unverified() {
    let Some((bus, fake, _client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let req = SendRequest {
        agent: "worker".to_string(),
        message: "[from lead@laptop] hi".to_string(),
        from: "lead@laptop".to_string(),
        ..Default::default()
    };
    let msg = bus
        .connect_another()
        .request(
            &subject_rpc("h1", OP_SEND),
            serde_json::to_vec(&req).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();
    let resp: RPCResponse = serde_json::from_slice(&msg.data).unwrap();
    assert_eq!(resp.error, "");
    match fake.last() {
        Some(RecordedReq::Send(got)) => {
            assert_eq!(got.message, "[from lead@laptop] (host not verified) hi");
            assert_eq!(got.from, "lead@laptop");
        }
        other => panic!("unexpected recorded req: {other:?}"),
    }
    assert_eq!(fake.last_caller(), Some(Caller::unverified()));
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

// A caller against a host that serves only the legacy key (an older agent)
// asks on the new key, hears at once that nothing serves it, and asks once
// more on the legacy key.
#[test]
fn test_rpc_falls_back_to_the_legacy_key_once() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_cl = Arc::clone(&seen);
    let _old = bus
        .conn
        .serve(&subject_rpc("old", "*"), move |m| {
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
    let start = Instant::now();
    let st = client.status(&ctx, &AgentRef::new("w", "old")).unwrap();
    assert_eq!(st.status, "idle");
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "falling back took {:?}",
        start.elapsed()
    );
    assert_eq!(*seen.lock().unwrap(), vec!["rmux/old/rpc/status"]);

    // Nobody serves either key: both fail at once.
    let start = Instant::now();
    let err = client
        .status(&ctx, &AgentRef::new("w", "ghost"))
        .unwrap_err();
    assert!(is_no_responders(&err), "{err:#}");
    assert!(start.elapsed() < Duration::from_secs(1));
}

// A host that has answered on its verified key never falls back to the legacy
// key again, even from a new connection (a local bus reconnect): with its
// verified queryable missing for a moment, as while a link comes back, the call
// is unanswered rather than sent to the legacy key, where it would be served as
// an unverified caller.
#[test]
fn test_rpc_verified_host_never_falls_back_to_the_legacy_key() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let answer = |seen: Arc<std::sync::Mutex<Vec<String>>>| {
        move |m: agent_bus::Msg| {
            seen.lock().unwrap().push(m.subject.clone());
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
        }
    };
    let verified = bus
        .conn
        .serve(
            &subject_rpc_from("flip", "*", "*"),
            answer(Arc::clone(&seen)),
        )
        .unwrap();
    let _legacy = bus
        .conn
        .serve(&subject_rpc("flip", "*"), answer(Arc::clone(&seen)))
        .unwrap();
    bus.conn.flush().unwrap();

    let client = RpcClient::new(bus.connect_another(), Duration::ZERO);
    let ctx = Context::background();
    let st = client.status(&ctx, &AgentRef::new("w", "flip")).unwrap();
    assert_eq!(st.status, "idle");
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(seen[0].starts_with("rmux/flip/rpc/status/"), "{seen:?}");
    }

    // The verified queryable goes away; the legacy one still answers.
    drop(verified);
    bus.conn.flush().unwrap();
    seen.lock().unwrap().clear();

    let err = client
        .status(&ctx, &AgentRef::new("w", "flip"))
        .unwrap_err();
    assert!(is_no_responders(&err), "{err:#}");
    // A new connection to the same bus (a reconnect) remembers it too.
    let again = RpcClient::new(bus.connect_another(), Duration::ZERO);
    let err = again.status(&ctx, &AgentRef::new("w", "flip")).unwrap_err();
    assert!(is_no_responders(&err), "{err:#}");
    assert!(
        seen.lock().unwrap().is_empty(),
        "the legacy key was asked: {:?}",
        seen.lock().unwrap()
    );
}

// Generic (ns, terminal) screen and input open, viewer id forwarding, screen list/view,
// InputItem.mouse wire round-trip, validation refusals, raised caps, and older-host refusal shape.
#[test]
fn test_rpc_generic_terminal_screen_input_mouse_view_list_and_compat() {
    assert_eq!(agent_bus::MAX_SCREEN_STREAMS, 48);
    assert_eq!(agent_bus::MAX_INPUT_SESSIONS, 48);
    assert_eq!(agent_bus::MAX_SCREEN_IN_FLIGHT, 64);
    assert_eq!(agent_bus::MAX_INPUT_IN_FLIGHT, 48);

    let Some((_bus, fake, client, _srv)) = serve_fake(ALL_OPS, Duration::ZERO) else {
        return;
    };
    let ctx = Context::background();

    // 1. ViewerToken declares rmux/<caller>/view/<id> and undeclares on drop.
    let mut sub = client
        .conn()
        .follow_alive(&agent_bus::subject_view("*", "*"))
        .unwrap();
    let mut token = client.declare_viewer().unwrap();
    assert!(agent_bus::validate_viewer_id(token.id()).is_ok());
    let expected_key = agent_bus::subject_view(client.conn().caller(), token.id());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "viewer token never appeared");
        let m = sub.next_msg(rem).unwrap();
        if !m.is_delete() && m.subject == expected_key {
            break;
        }
    }

    // 2. Generic (ns, terminal) screen open + screen_view + screen_list (with sanitized title).
    let opened = client
        .screen_open_terminal(&ctx, "h1", "rs-wall", "term-1", 0, token.id())
        .unwrap();
    assert_eq!(opened.instance, "inst-1");
    assert_eq!(opened.generation, 2);
    assert!(opened.watched);
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_OPEN.into(),
            ns: "rs-wall".into(),
            terminal: "term-1".into(),
            viewer: token.id().to_string(),
            ..Default::default()
        }))
    );

    let v = client
        .screen_view(&ctx, "h1", &opened.stream, Some(-10), None)
        .unwrap();
    assert_eq!(
        v,
        ScreenView {
            offset: 0,
            max: 500
        }
    );
    let v_live = client
        .screen_view(&ctx, "h1", &opened.stream, None, Some(true))
        .unwrap();
    assert_eq!(
        v_live,
        ScreenView {
            offset: 0,
            max: 500
        }
    );

    client
        .screen_repaint(&ctx, "h1", &opened.stream, 0)
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_REPAINT.into(),
            stream: opened.stream.clone(),
            ..Default::default()
        }))
    );
    client
        .screen_repaint(&ctx, "h1", &opened.stream, 50)
        .unwrap();
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Screen(ScreenRequest {
            action: SCREEN_REPAINT.into(),
            stream: opened.stream.clone(),
            history_rows: 50,
            ..Default::default()
        }))
    );

    let listed = client.screen_list(&ctx, "h1", "rs-wall").unwrap();
    assert_eq!(listed.terminals.len(), 1);
    assert_eq!(listed.terminals[0].ns, "rs-wall");
    assert_eq!(listed.terminals[0].id, "t1");
    assert_eq!(listed.terminals[0].title, "shell ]0;evilok");
    assert_eq!(listed.terminals[0].instance, "inst-1");
    assert_eq!(listed.terminals[0].generation, 2);

    let listed_all = client.screen_list(&ctx, "h1", "*").unwrap();
    assert_eq!(listed_all.terminals.len(), 1);

    // 3. Generic (ns, terminal) input open + InputItem::mouse round-trip.
    let in_opened = client
        .input_open_terminal(&ctx, "h1", "rs-wall", "term-1", "lead@laptop-2", token.id())
        .unwrap();
    assert_eq!(in_opened.instance, "inst-1");
    assert_eq!(in_opened.generation, 2);
    assert!(in_opened.watched);
    assert_eq!(
        fake.last(),
        Some(RecordedReq::Input(InputRequest {
            action: INPUT_OPEN.into(),
            ns: "rs-wall".into(),
            terminal: "term-1".into(),
            from: "lead@test".into(),
            viewer: token.id().to_string(),
            ..Default::default()
        }))
    );

    let mouse = InputMouse {
        action: g3d_wire::MouseAction::Press,
        button: g3d_wire::MouseButton::Left,
        col: 12.5,
        row: 4.0,
        mods: vec!["Shift".into()],
    };
    let sent = client
        .input_send(
            &ctx,
            "h1",
            &in_opened.session,
            1,
            vec![InputItem {
                mouse: Some(mouse.clone()),
                ..Default::default()
            }],
        )
        .unwrap();
    assert_eq!(sent.failed, None);
    assert_eq!(sent.written, vec![21]);
    let Some(RecordedReq::Input(got)) = fake.last() else {
        panic!("no input recorded");
    };
    assert_eq!(got.items.len(), 1);
    assert_eq!(got.items[0].mouse, Some(mouse));

    // 4. Validation refusals before the handler runs.
    let raw_screen = |req: &ScreenRequest| -> anyhow::Result<RPCResponse> {
        let msg = client.conn().request(
            &subject_rpc_from("h1", OP_SCREEN, client.conn().caller()),
            serde_json::to_vec(req).unwrap(),
            Duration::from_secs(5),
        )?;
        Ok(serde_json::from_slice(&msg.data)?)
    };
    let raw_input = |req: &InputRequest| -> anyhow::Result<RPCResponse> {
        let msg = client.conn().request(
            &subject_rpc_from("h1", OP_INPUT, client.conn().caller()),
            serde_json::to_vec(req).unwrap(),
            Duration::from_secs(5),
        )?;
        Ok(serde_json::from_slice(&msg.data)?)
    };

    for (req, want) in [
        // Both agent and ns/terminal.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                agent: "worker".into(),
                ns: "rs-wall".into(),
                terminal: "t1".into(),
                ..Default::default()
            },
            "both an agent and ns/terminal",
        ),
        // ns without terminal.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                ns: "rs-wall".into(),
                ..Default::default()
            },
            "ns without terminal",
        ),
        // terminal without ns.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                terminal: "t1".into(),
                ..Default::default()
            },
            "terminal without ns",
        ),
        // Neither agent nor ns/terminal.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                ..Default::default()
            },
            "invalid agent name",
        ),
        // Bad ns / terminal names.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                ns: "../etc".into(),
                terminal: "t1".into(),
                ..Default::default()
            },
            "namespace",
        ),
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                ns: "rs-wall".into(),
                terminal: "bad name".into(),
                ..Default::default()
            },
            "terminal",
        ),
        // Bad viewer id.
        (
            ScreenRequest {
                action: SCREEN_OPEN.into(),
                ns: "rs-wall".into(),
                terminal: "t1".into(),
                viewer: "a/b".into(),
                ..Default::default()
            },
            "invalid viewer id",
        ),
        // screen list with invalid ns.
        (
            ScreenRequest {
                action: SCREEN_LIST.into(),
                ns: "".into(),
                ..Default::default()
            },
            "names no ns",
        ),
        (
            ScreenRequest {
                action: SCREEN_LIST.into(),
                ns: "../bad".into(),
                ..Default::default()
            },
            "namespace",
        ),
        // screen view invalid combinations.
        (
            ScreenRequest {
                action: SCREEN_VIEW.into(),
                stream: "s1".into(),
                ..Default::default()
            },
            "delta or live",
        ),
        (
            ScreenRequest {
                action: SCREEN_VIEW.into(),
                stream: "s1".into(),
                delta: Some(-5),
                live: Some(true),
                ..Default::default()
            },
            "either delta or live",
        ),
        (
            ScreenRequest {
                action: SCREEN_VIEW.into(),
                stream: "s1".into(),
                live: Some(false),
                ..Default::default()
            },
            "delta or live",
        ),
        // screen repaint invalid combinations.
        (
            ScreenRequest {
                action: SCREEN_REPAINT.into(),
                ..Default::default()
            },
            "names no stream",
        ),
        (
            ScreenRequest {
                action: SCREEN_REPAINT.into(),
                stream: "s1".into(),
                max_bytes: 1024,
                ..Default::default()
            },
            "sets max_bytes",
        ),
        (
            ScreenRequest {
                action: SCREEN_REPAINT.into(),
                stream: "s1".into(),
                live: Some(true),
                ..Default::default()
            },
            "sets view parameters",
        ),
    ] {
        let resp = raw_screen(&req).unwrap();
        assert!(
            resp.error.contains(want),
            "screen req {req:?}: got {:?}, want {want:?}",
            resp.error
        );
    }

    for (req, want) in [
        (
            InputRequest {
                action: INPUT_OPEN.into(),
                agent: "worker".into(),
                ns: "rs-wall".into(),
                terminal: "t1".into(),
                ..Default::default()
            },
            "both an agent and ns/terminal",
        ),
        (
            InputRequest {
                action: INPUT_OPEN.into(),
                ns: "rs-wall".into(),
                ..Default::default()
            },
            "ns without terminal",
        ),
        (
            InputRequest {
                action: INPUT_OPEN.into(),
                ns: "rs-wall".into(),
                terminal: "t1".into(),
                viewer: "bad*id".into(),
                ..Default::default()
            },
            "invalid viewer id",
        ),
    ] {
        let resp = raw_input(&req).unwrap();
        assert!(
            resp.error.contains(want),
            "input req {req:?}: got {:?}, want {want:?}",
            resp.error
        );
    }

    // Non-finite mouse coordinates are rejected by InputItem::check.
    let nan_mouse = InputItem {
        mouse: Some(InputMouse {
            action: g3d_wire::MouseAction::Move,
            button: g3d_wire::MouseButton::None,
            col: f64::NAN,
            row: 1.0,
            mods: Vec::new(),
        }),
        ..Default::default()
    };
    assert!(
        nan_mouse
            .check()
            .unwrap_err()
            .to_string()
            .contains("finite"),
        "NaN col should fail"
    );
    let inf_mouse = InputItem {
        mouse: Some(InputMouse {
            action: g3d_wire::MouseAction::Move,
            button: g3d_wire::MouseButton::None,
            col: 1.0,
            row: f64::INFINITY,
            mods: Vec::new(),
        }),
        ..Default::default()
    };
    assert!(
        inf_mouse
            .check()
            .unwrap_err()
            .to_string()
            .contains("finite"),
        "inf row should fail"
    );

    // 5. Older-host refusal shape: simulate an older host whose request struct only knows
    // `agent` (unknown fields ignored by serde) and old action list / old item check.
    #[derive(serde::Deserialize)]
    struct OldScreenRequest {
        #[serde(default)]
        action: String,
        #[serde(default)]
        agent: String,
    }
    let open_wire = serde_json::to_vec(&ScreenRequest {
        action: SCREEN_OPEN.into(),
        ns: "rs-wall".into(),
        terminal: "term-1".into(),
        viewer: token.id().to_string(),
        ..Default::default()
    })
    .unwrap();
    let old_open: OldScreenRequest = serde_json::from_slice(&open_wire).unwrap();
    assert_eq!(old_open.action, SCREEN_OPEN);
    assert_eq!(old_open.agent, "");
    let old_err = agent_bus::validate_agent(&old_open.agent).unwrap_err();
    assert!(
        old_err.to_string().contains("invalid agent name"),
        "older host must refuse empty agent cleanly: {old_err}"
    );
    let list_wire = serde_json::to_vec(&ScreenRequest {
        action: SCREEN_LIST.into(),
        ns: "rs-wall".into(),
        ..Default::default()
    })
    .unwrap();
    let old_list: OldScreenRequest = serde_json::from_slice(&list_wire).unwrap();
    assert!(
        !["open", "next", "close"].contains(&old_list.action.as_str()),
        "older host refuses unknown screen action {:?}",
        old_list.action
    );

    // Drop viewer token and verify DELETE arrives.
    token.undeclare().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "viewer token DELETE never arrived");
        let m = sub.next_msg(rem).unwrap();
        if m.is_delete() && m.subject == expected_key {
            break;
        }
    }
}
