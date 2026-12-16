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
    let mut env = setup_test_env();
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
    let by = resp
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

/// The serving host's own live `display_clients` decide which namespaces `stage` may write
/// to, on the local path and for a remote caller alike; a config reload changes the answer.
#[test]
fn test_stage_follows_the_hosts_live_display_clients() {
    require_termd!();
    let env = setup_test_env_private();
    let dir = agent_termd::socket_dir();
    agent_termd::testing::create_terminal_in_dir(&dir, "lobby", "screen").unwrap();
    let _view =
        agent_termd::testing::view_terminal_in_dir(&dir, "lobby", "screen", "kiosk-view").unwrap();
    let list = agent_bus::StageRequest {
        action: agent_bus::STAGE_LIST.to_string(),
        ns: "lobby".to_string(),
        ..Default::default()
    };
    let remote_list = agent_bus::StageRequest {
        from: "lead@workstation".to_string(),
        ..list.clone()
    };
    let caller = agent_bus::Caller::verified("workstation");
    let reasons = || {
        [
            env.service.stage_local(&list, "lead").unwrap(),
            env.service
                .stage_remote(&remote_list, Some(&caller))
                .unwrap(),
        ]
    };

    // The default display client isn't viewing `lobby`: refused.
    for resp in reasons() {
        assert_eq!(
            resp.reason,
            agent_termd::stage::REASON_DISALLOWED_NS,
            "{resp:?}"
        );
        assert!(resp.error.contains("display_clients"), "{}", resp.error);
    }

    // A reload naming the client admits it, and shows the client's own name.
    let mut cfg = env.service.live_config();
    cfg.display_clients = Some(vec!["kiosk-view".to_string()]);
    env.service.update_live_config(cfg.clone());
    for resp in reasons() {
        assert_eq!(resp.reason, "", "{resp:?}");
        let d = resp.displays.iter().find(|d| d.ns == "lobby").unwrap();
        assert_eq!(
            (d.kind.as_str(), d.viewer.as_str(), d.active),
            ("display", "kiosk-view", true)
        );
    }

    // An empty list admits no client again.
    cfg.display_clients = Some(Vec::new());
    env.service.update_live_config(cfg);
    for resp in reasons() {
        assert_eq!(
            resp.reason,
            agent_termd::stage::REASON_DISALLOWED_NS,
            "{resp:?}"
        );
    }
}

/// A remote `run` presses Enter in this host's terminal, which `keys` grants: a host whose
/// saved --remote-ops leave keys out refuses it before opening anything.
#[test]
fn test_stage_remote_run_needs_keys() {
    require_termd!();
    let env = setup_test_env_private();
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
        r#"{"remote_ops":["stage","keys"]}"#,
    )
    .unwrap();
    let resp = env.service.stage_remote(&run, Some(&caller)).unwrap();
    assert_eq!(resp.reason, "", "{resp:?}");
    assert!(resp.staged.is_some_and(|s| s.ran));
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
