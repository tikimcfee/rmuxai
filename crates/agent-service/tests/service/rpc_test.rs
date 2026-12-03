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
            .capture(&bg(), r, 50, false)
            .unwrap_or_else(|e| panic!("Capture: {e:#}"));
        let ok = out.contains(want);
        (out, ok)
    });
}

// A list reply carries the host's message lines only when asked (agent
// export): every other list caller would pay for them unread.
#[test]
fn test_rpc_list_messages_only_when_asked() {
    require_termd!();
    let mut env = setup_test_env();
    let bus = crate::require_bus!();
    env.cfg_mut().session_prefix += "rpcmsg-";
    let _fake = spawn_fake_with(&env, "worker", SpawnOptions::default());
    env.service
        .queue("lead", "worker", "[from lead@laptop] run the tests")
        .unwrap();
    let (_server, client) = serve_service(&env, &bus);

    let plain = client.list_host(&bg(), "h1").unwrap();
    assert_eq!(plain.agents.len(), 1, "{plain:?}");
    assert_eq!(plain.messages, None, "a plain list carried message lines");

    let asked = client.list_with_messages(&bg(), "h1").unwrap();
    let lines = asked.messages.expect("asked for message lines");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].state == "held"
            && lines[0].from == "lead@laptop"
            && lines[0].to.starts_with("worker@")
            && lines[0].preview == "run the tests",
        "{:?}",
        lines[0]
    );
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

    let agents = client.list(&bg(), "h1").unwrap();
    assert_eq!(agents.len(), 1, "List = {agents:?}");
    let a = &agents[0];
    assert!(
        a.name == "worker"
            && a.backend == "fakehooks"
            && a.session == env.session_name("worker")
            && a.spawned_by == "lead",
        "listed {a:?}"
    );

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

    // A caller on the legacy key: what it claims, marked unverified.
    let mut legacy = wire.clone();
    legacy.id = "prov-legacy".to_string();
    let unverified = agent_bus::Caller::unverified();
    let resp = env
        .service
        .stage_remote(&legacy, Some(&unverified))
        .unwrap();
    let by = resp
        .terminals
        .iter()
        .find(|t| t.id == "prov-legacy")
        .map(|t| t.by.clone());
    assert_eq!(by.as_deref(), Some("lead@workstation (host not verified)"));

    for id in ["prov-check", "prov-legacy"] {
        let close = agent_bus::StageRequest {
            action: agent_bus::STAGE_CLOSE.to_string(),
            ns: "default".to_string(),
            id: id.to_string(),
            ..Default::default()
        };
        assert!(env.service.stage_remote(&close, None).unwrap().closed);
    }
}
