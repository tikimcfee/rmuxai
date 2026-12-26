//! Go tests/service/rpc_test.go.

use agent_backend::PermissionResponse;
use agent_base::await_;
use agent_bus::{AgentRef, RESPONSE_APPROVE, RESPONSE_DENY, RespondRequest, RpcClient, RpcServer};
use agent_service::*;

use crate::common::*;
use crate::require_termd;

/// serveService serves env's service over RPC as host "h1" (every op) and
/// returns a client on a separate connection.
fn serve_service(env: &TestEnv, bus: &TestBus) -> (RpcServer, RpcClient) {
    let mut ops = vec![agent_bus::OP_KEYS];
    ops.extend_from_slice(agent_bus::DEFAULT_REMOTE_OPS);
    serve(bus, &env.service, "h1", &ops)
}

/// waitForScreen polls a remote capture until it contains want.
fn wait_for_screen(client: &RpcClient, r: &AgentRef, want: &str) {
    await_::until(&format!("a remote capture showing {want:?}"), || {
        let out = client
            .capture(&bg(), r, 50)
            .unwrap_or_else(|e| panic!("Capture: {e:#}"));
        let ok = out.contains(want);
        (out, ok)
    });
}

#[test]
fn test_rpc_end_to_end_through_service() {
    require_termd!();
    let mut env = setup_test_env();
    let bus = crate::require_bus!();
    env.cfg_mut().session_prefix += "rpc-";
    let fake = spawn_fake_with(
        &env,
        "worker",
        SpawnOptions {
            spawned_by: "lead".into(),
            ..Default::default()
        },
    );
    let (_server, client) = serve_service(&env, &bus);
    let r = AgentRef::new("worker", "h1");

    env.service
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                event: "PermissionRequest".into(),
                detail: "permission: Bash: ls".into(),
                tool: "Bash".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let st = client
        .status(&bg(), &r)
        .unwrap_or_else(|e| panic!("Status: {e:#}"));
    assert!(
        st.status == "waiting"
            && st.source == STATUS_SOURCE_REPORT
            && st.tool == "Bash"
            && st.detail == "permission: Bash: ls"
            && !st.updated_at.is_zero(),
        "status = {st:?}"
    );

    // send refuses while the agent waits on a prompt: its Enter would answer
    // the prompt, so a remote message can't be used to approve one.
    let err = client.send(&bg(), &r, "echo nope").unwrap_err();
    assert!(
        format!("{err:#}").contains("waiting on a prompt"),
        "send to a waiting agent: err = {err:#}, want a refusal"
    );
    env.service
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_IDLE,
                ..Default::default()
            },
        )
        .unwrap();
    fake.set(|s| s.prompt_gone = true); // the dialog is answered

    // send and capture: the shell runs what was sent, and the output shows remotely.
    client
        .send(&bg(), &r, "echo rpc-send-$((40+2))")
        .unwrap_or_else(|e| panic!("Send: {e:#}"));
    wait_for_screen(&client, &r, "rpc-send-42");

    client
        .keys(&bg(), &r, "echo rpc-keys-$((50+5))", "Enter")
        .unwrap_or_else(|e| panic!("Keys: {e:#}"));
    wait_for_screen(&client, &r, "rpc-keys-55");

    // respond: the service's own checks apply, and their errors come back.
    fake.set(|s| s.prompt_gone = false);
    env.service
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                event: "PermissionRequest".into(),
                detail: "permission: Bash: ls".into(),
                tool: "Bash".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let err = client
        .respond(
            &bg(),
            &r,
            RespondRequest {
                response: RESPONSE_APPROVE.into(),
                expect_tool: "Write".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(r#"waiting on "Bash", not "Write""#),
        "approve with wrong --expect: err = {err:#}"
    );
    client
        .respond(
            &bg(),
            &r,
            RespondRequest {
                response: RESPONSE_DENY.into(),
                expect_tool: "Bash".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("deny: {e:#}"));
    assert_eq!(
        env.service.status("worker").unwrap(),
        AGENT_STATUS_IDLE,
        "after remote deny"
    );
    let err = client
        .respond(
            &bg(),
            &r,
            RespondRequest {
                response: RESPONSE_APPROVE.into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("not waiting"),
        "approve while idle: err = {err:#}"
    );
}

#[test]
fn test_rpc_service_errors() {
    require_termd!();
    let mut env = setup_test_env();
    let bus = crate::require_bus!();
    env.cfg_mut().session_prefix += "rpc-";
    spawn_fake(&env, "worker");
    let (_server, client) = serve_service(&env, &bus);

    let err = client
        .status(&bg(), &AgentRef::new("ghost", "h1"))
        .unwrap_err();
    assert!(
        format!("{err:#}").starts_with(r#"agent "ghost" not found (1 agent there"#),
        "status of unknown agent: err = {err:#}"
    );
    let err = client
        .respond(
            &bg(),
            &AgentRef::new("worker", "h1"),
            RespondRequest {
                response: "yes-please".into(),
                force: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(r#"invalid permission response "yes-please""#),
        "unknown response: err = {err:#}"
    );
}

#[test]
fn test_permission_response_names() {
    for resp in [
        PermissionResponse::Approve,
        PermissionResponse::ApproveAlways,
        PermissionResponse::Deny,
    ] {
        let name = permission_response_name(resp)
            .unwrap_or_else(|e| panic!("PermissionResponseName({resp:?}): {e:#}"));
        let back = parse_permission_response(&name).unwrap();
        assert_eq!(back, resp, "round trip {resp:?} -> {name:?}");
    }
    assert!(
        parse_permission_response("").is_err(),
        "empty response should be rejected"
    );
}

#[test]
fn test_stage_remote_rejects_spoofed_host_and_ignores_caller_by() {
    require_termd!();
    let mut env = setup_test_env_private();
    let home = env.dir().to_path_buf();
    env.set_env("HOME", &home);
    env.set_env("HISTFILE", home.join("history"));
    env.cfg_mut().host = "laptop-2".to_string();

    // Bare agent name without `@host` is rejected.
    let mut req = agent_bus::StageRequest {
        action: agent_bus::STAGE_LIST.to_string(),
        from: "lead".to_string(),
        ..Default::default()
    };
    let err = env
        .service
        .stage_remote(&req, None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("names no host"), "{err}");

    // Claiming the serving host (`laptop-2`) over the bus is rejected.
    req.from = "lead@laptop-2".to_string();
    let err = env
        .service
        .stage_remote(&req, None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("names this host"), "{err}");

    // A caller-supplied `"by"` field in JSON is ignored during deserialization
    // and the serving host uses the validated `from` (`lead@workstation`).
    let wire: agent_bus::StageRequest = serde_json::from_value(serde_json::json!({
        "action": "stage",
        "ns": "default",
        "id": "prov-check",
        "text": "echo prov-test",
        "from": "lead@workstation",
        "by": "spoofed@laptop-2"
    }))
    .unwrap();
    let verified = agent_bus::Caller::verified("workstation");
    let resp = env.service.stage_remote(&wire, Some(&verified)).unwrap();
    assert_eq!(resp.reason, "", "{resp:?}");
    let list = agent_bus::StageRequest {
        action: agent_bus::STAGE_LIST.to_string(),
        ..Default::default()
    };
    let listed = env.service.stage_local(&list, "").unwrap();
    let by = listed
        .terminals
        .iter()
        .find(|t| t.id == "prov-check")
        .map(|t| t.by.as_str());
    assert_eq!(by, Some("lead@workstation"));

    let close = agent_bus::StageRequest {
        action: agent_bus::STAGE_CLOSE.to_string(),
        ns: "default".to_string(),
        id: "prov-check".to_string(),
        ..Default::default()
    };
    assert!(env.service.stage_remote(&close, None).unwrap().closed);
}

/// A remote `run` presses Enter in this host's terminal, which `keys` grants: a host whose
/// saved --remote-ops leave keys out refuses it before opening anything.
#[test]
fn test_stage_remote_run_needs_keys() {
    require_termd!();
    let mut env = setup_test_env_private();
    let home = env.dir().to_path_buf();
    env.set_env("HOME", &home);
    env.set_env("HISTFILE", home.join("history"));
    env.set_env("SHELL", "/bin/sh");
    let run = agent_bus::StageRequest {
        action: agent_bus::STAGE_STAGE.to_string(),
        ns: "default".to_string(),
        text: "echo hi".to_string(),
        run: true,
        from: "lead@workstation".to_string(),
        ..Default::default()
    };
    let caller = agent_bus::Caller::verified("workstation");
    let bus_dir = env.service.config().bus_dir();
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::write(
        std::path::Path::new(&bus_dir).join("settings.json"),
        r#"{"remote_ops":["stage"]}"#,
    )
    .unwrap();
    let err = env
        .service
        .stage_remote(&run, Some(&caller))
        .unwrap_err()
        .to_string();
    assert!(err.contains("doesn't serve keys"), "{err}");
    let list = agent_bus::StageRequest {
        action: agent_bus::STAGE_LIST.to_string(),
        ns: "default".to_string(),
        ..Default::default()
    };
    let resp = env.service.stage_local(&list, "lead").unwrap();
    assert!(resp.terminals.is_empty(), "opened a terminal: {resp:?}");

    std::fs::write(
        std::path::Path::new(&bus_dir).join("settings.json"),
        r#"{"remote_ops":["default"]}"#,
    )
    .unwrap();
    let resp = env.service.stage_remote(&run, Some(&caller)).unwrap();
    assert_eq!(resp.reason, "", "{resp:?}");
    assert!(resp.staged.is_some_and(|s| s.ran));

    std::fs::write(
        std::path::Path::new(&bus_dir).join("settings.json"),
        r#"{"remote_ops":["stage","keys"]}"#,
    )
    .unwrap();
    let resp = env.service.stage_remote(&run, Some(&caller)).unwrap();
    assert_eq!(resp.reason, "", "{resp:?}");
    assert!(resp.staged.is_some_and(|s| s.ran));

    // What the running bus serves wins over the saved file.
    env.service.set_remote_ops(vec!["stage".to_string()]);
    let err = env
        .service
        .stage_remote(&run, Some(&caller))
        .unwrap_err()
        .to_string();
    assert!(err.contains("doesn't serve keys"), "{err}");
}

#[test]
fn test_historical_unverified_state_and_message_entries_read_cleanly() {
    use agent_store::{Agent, StateEntry, Time};

    let env = setup_test_env();
    let agent = Agent {
        name: "legacy-worker".to_string(),
        session_name: "agent-legacy-worker".to_string(),
        backend: "claude".to_string(),
        spawned_by: "lead@old-host".to_string(),
        created_at: Time::now(),
        ..Default::default()
    };
    env.store.create_agent(&agent).unwrap();
    // Historical SQLite state entry written by earlier releases before Stage 4b.
    let marker = format!("lead@old-host {}", agent_bus::HOST_NOT_VERIFIED);
    env.store
        .set_state(&StateEntry {
            agent_name: "legacy-worker".to_string(),
            key: "spawned_by_unverified".to_string(),
            value: marker.clone(),
            updated_at: Time::now(),
        })
        .unwrap();

    // Reading state, listing agents, and inspecting status must display the
    // historical entry without crashing.
    let got = env
        .store
        .get_state("legacy-worker", "spawned_by_unverified")
        .unwrap()
        .expect("historical spawned_by_unverified entry");
    assert_eq!(got.value, marker);
    let all_state = env.store.list_state("legacy-worker").unwrap();
    assert!(
        all_state
            .iter()
            .any(|e| e.key == "spawned_by_unverified" && e.value == marker),
        "historical state entry missing from list_state: {all_state:?}"
    );
    let listed = env.service.list().unwrap();
    let found = listed
        .iter()
        .find(|a| a.name == "legacy-worker")
        .expect("agent with historical spawned_by_unverified state must list cleanly");
    assert_eq!(found.spawned_by, "lead@old-host");
    let info = env.service.status_info("legacy-worker").unwrap();
    assert!(!info.status.is_empty());
}

#[test]
fn test_read_file_rpc_and_guards() {
    use agent_bus::{DEFAULT_READ_FILE_BYTES, MAX_READ_FILE_BYTES, OP_READ_FILE, ReadFileRequest};

    let dir = tempfile::tempdir().unwrap();
    let sample_path = dir.path().join("sample.bin");
    let raw_bytes = b"hello \x1b]52;c;osc\x07\x00\xff\nline2\n";
    std::fs::write(&sample_path, raw_bytes).unwrap();

    // 1. Direct read_regular_file: exact bytes preserved via base64.
    let resp = read_regular_file(ReadFileRequest {
        path: sample_path.to_string_lossy().into_owned(),
        max_bytes: 0,
    })
    .unwrap();
    assert!(!resp.too_large);
    assert_eq!(resp.size, raw_bytes.len() as u64);
    assert_eq!(resp.max_bytes, DEFAULT_READ_FILE_BYTES);
    assert_eq!(resp.ceiling_bytes, MAX_READ_FILE_BYTES);
    assert_eq!(resp.decode_content().unwrap(), raw_bytes);

    // 2. Oversized relative to requested soft cap returns too_large=true with
    //    no content, then succeeds when caller explicitly raises max_bytes.
    let big_path = dir.path().join("big.txt");
    let big_bytes = vec![b'A'; 4096];
    std::fs::write(&big_path, &big_bytes).unwrap();
    let soft = read_regular_file(ReadFileRequest {
        path: big_path.to_string_lossy().into_owned(),
        max_bytes: 1024,
    })
    .unwrap();
    assert!(soft.too_large);
    assert_eq!(soft.size, 4096);
    assert_eq!(soft.max_bytes, 1024);
    assert_eq!(soft.ceiling_bytes, MAX_READ_FILE_BYTES);
    assert!(soft.content_base64.is_empty());

    let retry = read_regular_file(ReadFileRequest {
        path: big_path.to_string_lossy().into_owned(),
        max_bytes: soft.size,
    })
    .unwrap();
    assert!(!retry.too_large);
    assert_eq!(retry.decode_content().unwrap(), big_bytes);

    // 3. Directory is rejected as non-regular file.
    let dir_err = read_regular_file(ReadFileRequest {
        path: dir.path().to_string_lossy().into_owned(),
        max_bytes: 0,
    })
    .unwrap_err();
    assert!(
        format!("{dir_err:#}").contains("not a regular file"),
        "expected not a regular file error: {dir_err:#}"
    );

    // 4. Symlink to regular file works; named pipe (FIFO) and symlink-to-FIFO
    //    reject immediately without blocking.
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::fs::symlink;

        let link_ok = dir.path().join("link-ok");
        symlink(&sample_path, &link_ok).unwrap();
        let linked = read_regular_file(ReadFileRequest {
            path: link_ok.to_string_lossy().into_owned(),
            max_bytes: 0,
        })
        .unwrap();
        assert_eq!(linked.decode_content().unwrap(), raw_bytes);

        let fifo_path = dir.path().join("pipe.fifo");
        let c_fifo = CString::new(fifo_path.to_str().unwrap()).unwrap();
        let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed");
        let fifo_err = read_regular_file(ReadFileRequest {
            path: fifo_path.to_string_lossy().into_owned(),
            max_bytes: 0,
        })
        .unwrap_err();
        assert!(
            format!("{fifo_err:#}").contains("not a regular file"),
            "FIFO must fail without blocking: {fifo_err:#}"
        );

        let link_fifo = dir.path().join("link-fifo");
        symlink(&fifo_path, &link_fifo).unwrap();
        let link_fifo_err = read_regular_file(ReadFileRequest {
            path: link_fifo.to_string_lossy().into_owned(),
            max_bytes: 0,
        })
        .unwrap_err();
        assert!(
            format!("{link_fifo_err:#}").contains("not a regular file"),
            "symlink to FIFO must fail without blocking: {link_fifo_err:#}"
        );
    }

    // 5. End-to-end over a real Zenoh bus (including clean_json safety).
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_service(&env, &bus);
    let over_bus = client
        .read_file(
            &bg(),
            "h1",
            ReadFileRequest {
                path: sample_path.to_string_lossy().into_owned(),
                max_bytes: 0,
            },
        )
        .unwrap();
    assert!(!over_bus.too_large);
    assert_eq!(over_bus.decode_content().unwrap(), raw_bytes);

    // Narrowed server omitting OP_READ_FILE answers NoRespondersError.
    let without: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .copied()
        .filter(|&op| op != OP_READ_FILE)
        .collect();
    let (_srv2, client2) = serve(&bus, &env.service, "h2", &without);
    let err = client2
        .read_file(
            &bg(),
            "h2",
            ReadFileRequest {
                path: sample_path.to_string_lossy().into_owned(),
                max_bytes: 0,
            },
        )
        .unwrap_err();
    assert!(
        agent_bus::is_no_responders(&err),
        "expected NoRespondersError: {err:#}"
    );

    // 6. Empty 0-byte file succeeds with empty bytes and too_large=false.
    let empty_path = dir.path().join("empty.txt");
    std::fs::write(&empty_path, b"").unwrap();
    let empty = read_regular_file(ReadFileRequest {
        path: empty_path.to_string_lossy().into_owned(),
        max_bytes: 0,
    })
    .unwrap();
    assert!(!empty.too_large);
    assert_eq!(empty.size, 0);
    assert!(empty.decode_content().unwrap().is_empty());

    // 7. File larger than hard ceiling (8 MiB + 1) reports too_large=true with
    //    actual disk size > ceiling_bytes (no allocation).
    let huge_path = dir.path().join("huge.bin");
    {
        let f = std::fs::File::create(&huge_path).unwrap();
        f.set_len(MAX_READ_FILE_BYTES + 17).unwrap();
    }
    let huge = read_regular_file(ReadFileRequest {
        path: huge_path.to_string_lossy().into_owned(),
        max_bytes: MAX_READ_FILE_BYTES * 2,
    })
    .unwrap();
    assert!(huge.too_large);
    assert_eq!(huge.size, MAX_READ_FILE_BYTES + 17);
    assert_eq!(huge.max_bytes, MAX_READ_FILE_BYTES);
    assert_eq!(huge.ceiling_bytes, MAX_READ_FILE_BYTES);
    assert!(huge.decode_content().is_err());

    // 8. Canceled Context aborts before opening.
    let (canceled_ctx, cancel) = agent_bus::Context::with_cancel(&bg());
    cancel.cancel();
    let cancel_err = read_regular_file_ctx(
        &canceled_ctx,
        ReadFileRequest {
            path: sample_path.to_string_lossy().into_owned(),
            max_bytes: 0,
        },
    )
    .unwrap_err();
    assert!(
        agent_bus::is_canceled(&cancel_err),
        "expected canceled error: {cancel_err:#}"
    );

    // 9. Overlong path rejected by direct read_regular_file too.
    let overlong = format!("/{}", "a".repeat(agent_bus::MAX_READ_FILE_PATH_BYTES));
    assert!(
        read_regular_file(ReadFileRequest {
            path: overlong,
            max_bytes: 0,
        })
        .is_err()
    );
}
