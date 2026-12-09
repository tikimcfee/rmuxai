//! End-to-end, zero-sleep tests for [`agent_bus::HostVersionState`],
//! [`agent_bus::HostVersionFunnel`], `(bus_instance, host_ver)` stamping on
//! `OP_FLEET` / `OP_MANAGE` / `BusInfo`, write-path `changed` emission,
//! read-path `set_session_usage` non-bumping, and golden wire compatibility.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::{
    CHANGED_HISTORY, ChangedEvent, Context, DEFAULT_RPC_TIMEOUT, DecisionKind, DecisionNeeds,
    FleetHost, FleetRequest, HostVersionFunnel, HostVersionState, OP_FLEET, OP_MANAGE, RPCResponse,
    RpcClient, TaskAction, TaskConfigSetCheckRequest, TaskConfigSetFloorRequest, TaskRequest, Time,
    publish_changed, serve_rpc, subject_local, subject_rpc,
};
use agent_manage::{HostView, Request as ManageRequest, Slice};
use agent_service::TaskCaller;
use agent_store::{Agent, Time as StoreTime};
use serde::Deserialize;

use super::bus::{BusInfo, bus_status};
use super::remote_ops::bus_handler_with_restart_and_version;
use super::testenv::{TestBus, TestEnv};

const WAIT: Duration = Duration::from_secs(5);

fn must_run(env: &mut TestEnv, words: &[&str]) -> String {
    let (out, res) = env.run(words);
    res.unwrap_or_else(|e| panic!("agent {}: {e:#}", words.join(" ")));
    out
}

fn flush_and_expect_ver(
    env: &TestEnv,
    host_ver: &HostVersionState,
    expected: &mut u64,
    delta: u64,
    label: &str,
) {
    env.ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap_or_else(|e| panic!("{label}: flush publisher: {e:#}"));
    *expected += delta;
    let seen = host_ver.wait_ver(*expected, WAIT);
    assert_eq!(
        seen, *expected,
        "{label}: expected host_ver == {}, got {seen}",
        *expected
    );
}

/// Proves with zero sleeps that nothing bumped `host_ver` since the previous
/// assertion: publishes one sentinel own-host event and asserts `host_ver`
/// advances by exact `+1`.
fn assert_no_prior_bump(
    conn: &agent_bus::Conn,
    host_ver: &HostVersionState,
    expected: &mut u64,
    label: &str,
) {
    publish_changed(
        conn,
        &ChangedEvent {
            host: "local".into(),
            what: CHANGED_HISTORY.into(),
            id: format!("sentinel-{label}"),
            at: Time::now(),
        },
    )
    .unwrap();
    conn.flush().unwrap();
    *expected += 1;
    let seen = host_ver.wait_ver(*expected, WAIT);
    assert_eq!(
        seen, *expected,
        "{label}: unexpected bump occurred before sentinel (expected {}, got {seen})",
        *expected
    );
}

#[test]
fn test_audited_write_paths_bump_host_ver_and_invalidate_manage_cache() {
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let mut env = TestEnv::with_termd();

    // Seed a real Claude transcript under an isolated projects dir so the
    // read-path `manage view` / `OP_MANAGE` exercises `set_session_usage`.
    let projects = env.dir.path().join("claude-projects");
    let proj_dir = projects.join("-workspace");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let transcript_path = proj_dir.join("11111111-2222-3333-4444-555555555555.jsonl");
    std::fs::write(
        &transcript_path,
        concat!(
            "{\"type\":\"user\",\"sessionId\":\"11111111-2222-3333-4444-555555555555\",\"cwd\":\"/workspace\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
            "{\"type\":\"assistant\",\"sessionId\":\"11111111-2222-3333-4444-555555555555\",\"message\":{\"role\":\"assistant\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":10,\"output_tokens\":5},\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}}\n"
        ),
    )
    .unwrap();
    env.change_cfg(|cfg| {
        cfg.claude_projects_dir = Some(projects.to_string_lossy().into_owned());
        cfg.agy_brain_dir = Some(String::new());
        cfg.kimi_sessions_dir = Some(String::new());
    });

    // Wire bus_connect BEFORE initializing the lazy bus_publisher (e.g. via service()).
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir, &bus_host));

    env.create_live_agent(&Agent {
        name: "worker".into(),
        session_name: "rpc-cli-worker".into(),
        backend: "claude".into(),
        created_at: StoreTime::date_utc(2026, 10, 1, 9, 30, 0, 0),
        ..Default::default()
    });

    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, true, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = serve_rpc(&bus.conn, "local", handler, &[OP_FLEET, OP_MANAGE]).unwrap();
    let invalidate = rpc.manage_cache_invalidator();
    let funnel = HostVersionFunnel::start(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        Some(Arc::new(move |_| invalidate())),
    )
    .unwrap();

    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let rctx = Context::background();
    let mut expected = 1u64;

    // 1. Initial OP_FLEET and OP_MANAGE stamp (bus_instance, 1) and do not bump.
    let f1 = client
        .fleet(&rctx, "local", FleetRequest::default())
        .unwrap();
    assert_eq!(f1.bus_instance, host_ver.bus_instance());
    assert_eq!(f1.host_ver, 1);

    // Exercise OP_MANAGE with Sessions + Usage so read-path `set_session_usage` writes to SQLite.
    let m1 = client
        .manage(
            &rctx,
            "local",
            &ManageRequest {
                only: vec![
                    Slice::Agents,
                    Slice::Sessions,
                    Slice::Friction,
                    Slice::Usage,
                ],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(m1.bus_instance, host_ver.bus_instance());
    assert_eq!(m1.host_ver, 1);
    assert!(
        m1.sessions
            .iter()
            .any(|s| s.session_id == "11111111-2222-3333-4444-555555555555"),
        "expected seeded transcript in OP_MANAGE sessions"
    );
    // Zero-sleep proof that OP_FLEET + OP_MANAGE (including set_session_usage) bumped 0 times.
    assert_no_prior_bump(&bus.conn, &host_ver, &mut expected, "reads-and-usage-cache");

    // 2. Host focus set + clear (`rmux/local/focus`).
    must_run(&mut env, &["focus", "worker"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "focus set");
    let f_focused = client
        .fleet(&rctx, "local", FleetRequest::default())
        .unwrap();
    assert_eq!(f_focused.host_ver, expected);
    assert_eq!(
        f_focused.focus.as_ref().map(|f| f.agent.as_str()),
        Some("worker")
    );
    must_run(&mut env, &["focus", "--clear"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "focus clear");

    // 3. Client focus set + clear (`rmux/local/focus/<client>`).
    must_run(&mut env, &["focus", "--client", "wall", "worker"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "client focus set");
    must_run(&mut env, &["focus", "--client", "wall", "--clear"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "client focus clear");

    // 4. Friction write sites (`CHANGED_FRICTION`) + immediate OP_MANAGE cache invalidation.
    // Populate OP_MANAGE cache before adding friction.
    let m_before = client
        .manage(
            &rctx,
            "local",
            &ManageRequest {
                only: vec![Slice::Friction],
                ..Default::default()
            },
        )
        .unwrap();
    assert!(m_before.friction.is_empty());
    assert_eq!(m_before.host_ver, expected);

    must_run(
        &mut env,
        &["friction", "add", "funnel audit", "--kind", "bug"],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction add");
    // Same ManageRequest must miss ReplyCache immediately (within 30s TTL) and show the new row.
    let m_after = client
        .manage(
            &rctx,
            "local",
            &ManageRequest {
                only: vec![Slice::Friction],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(m_after.host_ver, expected);
    assert_eq!(m_after.friction.len(), 1);
    assert_eq!(m_after.friction[0].summary, "funnel audit");

    must_run(&mut env, &["friction", "+1", "1"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction vote");
    must_run(&mut env, &["friction", "accept", "1"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction accept");
    must_run(&mut env, &["friction", "resolve", "1", "--note", "fixed"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction resolve");

    // 5. Roster write sites (`CHANGED_ROSTER`).
    must_run(
        &mut env,
        &[
            "roster",
            "set",
            "claude/test-m",
            "--speed",
            "fast",
            "--cost",
            "low",
        ],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "roster set");
    must_run(&mut env, &["roster", "disable", "claude/test-m"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "roster disable");
    must_run(&mut env, &["roster", "enable", "claude/test-m"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "roster enable");
    must_run(&mut env, &["roster", "remove", "claude/test-m"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "roster remove");

    // 6. State write sites (`CHANGED_STATE`).
    must_run(&mut env, &["state", "set", "worker", "phase", "5a"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "state set");
    must_run(&mut env, &["state", "clear", "worker", "phase"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "state clear");

    // 7. Brief write sites (`CHANGED_DATA`).
    must_run(&mut env, &["brief", "set", "wire-notes", "stage 5a"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "brief set");
    must_run(&mut env, &["brief", "clear", "wire-notes"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "brief clear");

    // 8. Findings write sites (`CHANGED_FINDINGS`).
    must_run(&mut env, &["findings", "owner", "set", "machine", "worker"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "findings owner set");
    must_run(&mut env, &["findings", "owner", "clear", "machine"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "findings owner clear");
    must_run(
        &mut env,
        &[
            "findings",
            "add",
            "funnel finding",
            "--project",
            "machine",
            "--kind",
            "bug",
        ],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "findings add");
    must_run(&mut env, &["findings", "resolve", "1", "--note", "done"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "findings resolve");

    // 9. Manage untrack/track (`CHANGED_SESSIONS`) and backup (`CHANGED_DATA`).
    must_run(
        &mut env,
        &[
            "manage",
            "untrack",
            "claude:11111111-2222-3333-4444-555555555555",
        ],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "manage untrack");
    must_run(
        &mut env,
        &[
            "manage",
            "track",
            "claude:11111111-2222-3333-4444-555555555555",
        ],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "manage track");
    must_run(&mut env, &["manage", "backup"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "manage backup");

    // 10. Task config write sites (`CHANGED_TASKS`), plus verifying
    // `set_install_watcher_status` stays quiet (not a fleet state change).
    let task_caller = TaskCaller::local("local", "", None);
    env.service()
        .tasks(
            &task_caller,
            TaskRequest {
                from: String::new(),
                proof: None,
                action: TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                    source: "rmuxai".into(),
                    script: "noop".into(),
                    pin: false,
                }),
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "tasks_config_set_check");
    env.service()
        .tasks(
            &task_caller,
            TaskRequest {
                from: String::new(),
                proof: None,
                action: TaskAction::ConfigRmCheck {
                    source: "rmuxai".into(),
                },
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "tasks_config_rm_check");
    env.service()
        .tasks(
            &task_caller,
            TaskRequest {
                from: String::new(),
                proof: None,
                action: TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                    kind: DecisionKind::Design,
                    floor: DecisionNeeds::Person,
                }),
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "tasks_config_set_floor");
    env.service().set_install_watcher_status("running").unwrap();
    assert_no_prior_bump(
        &bus.conn,
        &host_ver,
        &mut expected,
        "set_install_watcher_status",
    );

    // 11. Run promote (`CHANGED_DATA`) and job execution (`CHANGED_JOBS`).
    let script_path = env.dir.path().join("noop.sh");
    std::fs::write(&script_path, "#!/bin/sh\nexit 0\n").unwrap();
    let script_str = script_path.to_string_lossy().into_owned();
    must_run(&mut env, &["run", "--promote", &script_str, "--as", "noop"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "run promote");

    let before_job = host_ver.host_ver();
    must_run(&mut env, &["run", "--no-limit-ok", &script_str]);
    env.ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    // Job start + job end emit at least 2 `CHANGED_JOBS` events (3 when systemd scope launch also updates).
    let after_job = host_ver.wait_ver(before_job + 2, WAIT);
    assert!(
        after_job >= before_job + 2,
        "run job should bump host_ver on start and end (before={before_job}, after={after_job})"
    );

    funnel.stop();
    rpc.stop();
}

#[derive(Deserialize)]
struct LegacyFleetFriction {
    open: i64,
    #[serde(default)]
    by_kind: BTreeMap<String, i64>,
}

#[derive(Deserialize)]
struct LegacyFleetAgent {
    name: String,
    #[serde(default)]
    spawned_by: String,
    #[serde(default)]
    children: Vec<LegacyFleetAgent>,
}

#[derive(Deserialize)]
struct LegacyFleetHost {
    host: String,
    #[serde(default)]
    build: String,
    reachable: bool,
    #[serde(default)]
    agents: Vec<LegacyFleetAgent>,
    #[serde(default)]
    friction: Option<LegacyFleetFriction>,
}

#[derive(Deserialize)]
struct LegacyManageAgent {
    name: String,
    #[serde(default)]
    parent: String,
}

#[derive(Deserialize)]
struct LegacyManageFriction {
    id: i64,
    summary: String,
}

#[derive(Deserialize)]
struct LegacyHostView {
    host: String,
    reachable: bool,
    #[serde(default)]
    agents: Vec<LegacyManageAgent>,
    #[serde(default)]
    friction: Vec<LegacyManageFriction>,
}

#[test]
fn test_op_fleet_and_op_manage_golden_wire_shapes_with_version_stamp() {
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let mut env = TestEnv::setup_cli();
    // Add a child agent spawned by "worker" so tree vs flat projections are exercised.
    env.create_live_agent(&Agent {
        name: "helper".into(),
        session_name: "rpc-cli-helper".into(),
        backend: "claude".into(),
        spawned_by: "worker".into(),
        created_at: StoreTime::date_utc(2026, 10, 1, 9, 35, 0, 0),
        ..Default::default()
    });
    must_run(
        &mut env,
        &["friction", "add", "golden shape", "--kind", "bug"],
    );

    let host_ver = Arc::new(HostVersionState::new());
    while host_ver.host_ver() < 7 {
        host_ver.bump();
    }
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, true, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = serve_rpc(&bus.conn, "local", handler, &[OP_FLEET, OP_MANAGE]).unwrap();

    // Query raw OP_FLEET JSON envelope directly over the bus.
    let fleet_msg = bus
        .conn
        .request(&subject_rpc("local", OP_FLEET), b"{}".to_vec(), WAIT)
        .unwrap();
    let fleet_env: RPCResponse = serde_json::from_slice(&fleet_msg.data).unwrap();
    assert!(
        fleet_env.error.is_empty(),
        "fleet error: {}",
        fleet_env.error
    );
    let fleet_raw = fleet_env.data.expect("fleet data").get().to_string();

    // Decode into both agent_wire::FleetHost (re-exported via agent_bus) and pre-5a legacy decoder.
    let fleet_wire: FleetHost = serde_json::from_str(&fleet_raw).unwrap();
    assert_eq!(fleet_wire.bus_instance, host_ver.bus_instance());
    assert_eq!(fleet_wire.host_ver, 7);

    let fleet_legacy: LegacyFleetHost = serde_json::from_str(&fleet_raw).unwrap();
    assert_eq!(fleet_legacy.host, "local");
    assert!(fleet_legacy.reachable);
    assert!(!fleet_legacy.build.is_empty());
    assert_eq!(fleet_legacy.agents.len(), 1, "OP_FLEET projects tree roots");
    assert_eq!(fleet_legacy.agents[0].name, "worker");
    assert_eq!(fleet_legacy.agents[0].children.len(), 1);
    assert_eq!(fleet_legacy.agents[0].children[0].name, "helper");
    assert_eq!(fleet_legacy.agents[0].children[0].spawned_by, "worker");
    let ff = fleet_legacy.friction.expect("OP_FLEET friction summary");
    assert_eq!(ff.open, 1);
    assert_eq!(ff.by_kind.get("bug"), Some(&1));

    // Query raw OP_MANAGE JSON envelope directly over the bus.
    let manage_req = serde_json::to_vec(&ManageRequest {
        only: vec![Slice::Agents, Slice::Friction],
        ..Default::default()
    })
    .unwrap();
    let manage_msg = bus
        .conn
        .request(&subject_rpc("local", OP_MANAGE), manage_req, WAIT)
        .unwrap();
    let manage_env: RPCResponse = serde_json::from_slice(&manage_msg.data).unwrap();
    assert!(
        manage_env.error.is_empty(),
        "manage error: {}",
        manage_env.error
    );
    let manage_raw = manage_env.data.expect("manage data").get().to_string();

    let manage_wire: HostView = serde_json::from_str(&manage_raw).unwrap();
    assert_eq!(manage_wire.bus_instance, host_ver.bus_instance());
    assert_eq!(manage_wire.host_ver, 7);

    let manage_legacy: LegacyHostView = serde_json::from_str(&manage_raw).unwrap();
    assert_eq!(manage_legacy.host, "local");
    assert!(manage_legacy.reachable);
    assert_eq!(
        manage_legacy.agents.len(),
        2,
        "OP_MANAGE projects flat agents"
    );
    let helper = manage_legacy
        .agents
        .iter()
        .find(|a| a.name == "helper")
        .expect("helper in flat OP_MANAGE agents");
    assert_eq!(helper.parent, "worker");
    assert_eq!(manage_legacy.friction.len(), 1);
    assert_eq!(manage_legacy.friction[0].id, 1);
    assert_eq!(manage_legacy.friction[0].summary, "golden shape");

    rpc.stop();
}

#[test]
fn test_bus_status_json_includes_bus_instance_and_host_ver_when_present() {
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let env = TestEnv::new();
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir, &bus_host));

    let instance = "00000000-0000-4000-8000-000000000001".to_string();
    let instance_cl = instance.clone();
    let mut sub = bus
        .conn
        .serve(&subject_local("local", "bus"), move |m| {
            let info = BusInfo {
                host: "local".into(),
                bus_instance: instance_cl.clone(),
                host_ver: 42,
                client_url: "unixsock-stream/bus.sock".into(),
                ..Default::default()
            };
            let _ = m.respond(serde_json::to_vec(&info).unwrap());
        })
        .unwrap();
    bus.conn.flush().unwrap();

    bus_status(&env.ctx, true).unwrap();
    let json_out = env.take_out();
    let val: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(val["bus_instance"], instance);
    assert_eq!(val["host_ver"], 42);
    let _ = sub.unsubscribe();
}
