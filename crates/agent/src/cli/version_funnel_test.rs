//! End-to-end, zero-sleep tests for [`agent_bus::HostVersionState`],
//! [`agent_bus::HostVersionFunnel`], `(bus_instance, host_ver)` stamping on
//! `OP_FLEET` / `OP_MANAGE` / `BusInfo`, write-path `changed` emission,
//! read-path `set_session_usage` non-bumping, and golden wire compatibility.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use agent_bus::{
    AGENT_CHANGE_SPAWNED, CHANGED_AGENTS, CHANGED_DECISIONS, CHANGED_FINDINGS, CHANGED_FLEET,
    CHANGED_FRICTION, CHANGED_HISTORY, CHANGED_JOBS, CHANGED_SESSIONS, CHANGED_STATE,
    CHANGED_TASKS, ChangedEvent, Context, DEFAULT_RPC_TIMEOUT, DecisionKind, DecisionNeeds,
    FleetHost, FleetRequest, HostVersionFunnel, HostVersionState, OP_FLEET, OP_MANAGE, RPCResponse,
    RpcClient, StoreBackstop, TEMPLATE_START, TaskAction, TaskConfigSetCheckRequest,
    TaskConfigSetFloorRequest, TaskRequest, TemplateRequest, decode_agent_change,
    decode_changed_event, publish_changed, serve_rpc, subject_changed, subject_lifecycle,
    subject_local, subject_rpc_from,
};
use agent_manage::{HostView, Request as ManageRequest, Slice};
use agent_service::{AGENT_STATUS_ENDED, SendOptions, StatusReport, TaskCaller, watcher};
use agent_store::{
    Agent, CommandRecord, Friction, FrictionLink, Job, MESSAGE_STATUS_PENDING, Message,
    SessionReport, Store, StoreSeqReader, Time as StoreTime, UsageRow,
};
use serde::Deserialize;

use super::bus::{BusInfo, bus_status};
use super::bus_control::{ControlServer, ControlServerConfig, DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES};
use super::remote_ops::bus_handler_with_restart_and_version;
use super::store_watch::{StoreFileWatcher, read_bus_snapshot};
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
            at: agent_bus::time_now(),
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
    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let mut env = TestEnv::with_termd_private();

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
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver)))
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
    // Same ManageRequest must miss ReplyCache immediately (event-invalidated) and show the new row.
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

    // 4b. Friction link and unlink (`CHANGED_FRICTION`). Linking to an unreachable
    // peer still records the local link and publishes `CHANGED_FRICTION`.
    must_run(&mut env, &["friction", "link", "1", "99@peer-old"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction link");
    must_run(&mut env, &["friction", "unlink", "1", "99@peer-old"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "friction unlink");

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
    must_run(&mut env, &["state", "set", "worker", "phase", "active"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "state set");
    must_run(&mut env, &["state", "clear", "worker", "phase"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "state clear");

    // 7. Brief write sites (`CHANGED_DATA`).
    must_run(&mut env, &["brief", "set", "wire-notes", "contract notes"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "brief set");
    must_run(&mut env, &["brief", "clear", "wire-notes"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "brief clear");

    // 8. Findings write sites (`CHANGED_FINDINGS`), including `findings route`.
    // `create_live_agent` already created `rpc-cli-worker`; report it idle so
    // findings routing can deliver to it.
    env.service()
        .report(
            "worker",
            StatusReport {
                status: agent_service::AGENT_STATUS_IDLE,
                event: "Stop".into(),
                ..Default::default()
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "worker idle report");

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

    // Setting the owner with an open waiting finding triggers `route_finding`:
    // owner set (`CHANGED_FINDINGS`) + send to worker (`message`) + route (`CHANGED_FINDINGS`) = +3.
    let mut findings_sub = bus.conn.subscribe(&subject_changed("local")).unwrap();
    bus.conn.flush().unwrap();
    must_run(&mut env, &["findings", "owner", "set", "machine", "worker"]);
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        3,
        "findings owner set + route",
    );
    let mut routed_ids = Vec::new();
    for _ in 0..2 {
        let (c, _) = Context::with_timeout(&Context::background(), WAIT);
        let msg = findings_sub
            .next_msg_ctx(&c)
            .expect("findings changed event");
        let ev = decode_changed_event(&msg).unwrap();
        assert_eq!(ev.what, CHANGED_FINDINGS);
        routed_ids.push(ev.id);
    }
    assert!(
        routed_ids.iter().any(|id| id == "1"),
        "findings route must publish CHANGED_FINDINGS for finding #1: {routed_ids:?}"
    );
    let _ = findings_sub.unsubscribe();

    must_run(&mut env, &["findings", "owner", "clear", "machine"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "findings owner clear 2");
    must_run(&mut env, &["findings", "resolve", "1", "--note", "done"]);
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        2,
        "findings resolve + tell owner",
    );

    // 9. Manage untrack/track (`CHANGED_SESSIONS`), backup (`CHANGED_DATA`), and prune (`CHANGED_DATA`).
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

    // Seed an old command_log row so `manage prune` actually deletes rows and emits `CHANGED_DATA`.
    let mut old_cmd = CommandRecord {
        started_at: StoreTime::date_utc(2020, 1, 1, 0, 0, 0, 0),
        duration_ms: 5,
        host: "local".into(),
        args: vec!["list".into()],
        ..Default::default()
    };
    env.store().log_command(&mut old_cmd).unwrap();
    must_run(
        &mut env,
        &["manage", "prune", "--older-than", "1d", "--no-backup"],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "manage prune");

    // 9b. `practice apply --apply` (`CHANGED_PRACTICE`).
    let practice_src = env.dir.path().join("practice-src");
    std::fs::create_dir_all(practice_src.join("rules")).unwrap();
    std::fs::create_dir_all(practice_src.join("hooks")).unwrap();
    std::fs::write(
        practice_src.join("practice.toml"),
        "schema_version = 1\nstore_id = \"funnel-test\"\n",
    )
    .unwrap();
    std::fs::write(
        practice_src.join("rules/10-core.md"),
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\nRule body.\n",
    )
    .unwrap();
    std::fs::write(
        practice_src.join("hooks/policies.toml"),
        "schema_version = 1\n",
    )
    .unwrap();
    std::fs::write(
        practice_src.join("INDEX.md"),
        "# Index\n\n- `rules/10-core.md`: core rule\n",
    )
    .unwrap();
    let practice_home = env.dir.path().join("practice-home");
    let practice_claude = practice_home.join(".claude");
    std::fs::create_dir_all(&practice_claude).unwrap();
    env.set_env("HOME", practice_home.to_string_lossy().as_ref());
    env.set_env(
        "CLAUDE_CONFIG_DIR",
        practice_claude.to_string_lossy().as_ref(),
    );
    agent_practice::snapshot::publish(&practice_src, Path::new(&env.ctx.data_dir()), false)
        .unwrap();
    must_run(
        &mut env,
        &["practice", "apply", "--harness", "claude", "--apply"],
    );
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "practice apply");

    // 9c. `bus trust --renames` (`CHANGED_STATE` + `CHANGED_FRICTION` when both tables update).
    let peer_dir = env.dir.path().join("peer-id");
    std::fs::create_dir_all(&peer_dir).unwrap();
    let peer_old_id = agent_bus::init_identity(&peer_dir, "peer-old").unwrap();
    agent_bus::trust_peer(
        env.ctx.cfg().bus_dir(),
        agent_bus::PeerBundle {
            host: "peer-old".into(),
            cert: String::from_utf8(peer_old_id.cert_pem.clone()).unwrap(),
            cert_sha: peer_old_id.cert_sha.clone(),
            url: String::new(),
            aka: Vec::new(),
        },
    )
    .unwrap();
    let renamed = agent_bus::rename_identity(&peer_dir, "peer-old", "peer-new").unwrap();
    let renamed_bundle_path = env.dir.path().join("peer-new.pub.json");
    let renamed_bundle = agent_bus::PeerBundle {
        host: "peer-new".into(),
        cert: String::from_utf8(renamed.cert_pem).unwrap(),
        cert_sha: renamed.cert_sha,
        url: String::new(),
        aka: vec!["peer-old".into()],
    };
    std::fs::write(
        &renamed_bundle_path,
        serde_json::to_vec(&renamed_bundle).unwrap(),
    )
    .unwrap();
    // Seed an agent spawned by `lead@peer-old` and a friction link to `peer-old`.
    env.create_live_agent(&Agent {
        name: "from-peer".into(),
        session_name: "rpc-cli-from-peer".into(),
        backend: "claude".into(),
        spawned_by: "lead@peer-old".into(),
        created_at: StoreTime::date_utc(2026, 10, 1, 9, 31, 0, 0),
        ..Default::default()
    });
    let mut link = FrictionLink {
        friction_id: 1,
        peer_host: "peer-old".into(),
        peer_id: 7,
        ..Default::default()
    };
    env.store().add_friction_link(&mut link).unwrap();
    let bundle_str = renamed_bundle_path.to_string_lossy().into_owned();
    must_run(
        &mut env,
        &[
            "bus",
            "trust",
            &bundle_str,
            "--renames",
            "peer-old",
            "--no-restart",
        ],
    );
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        2,
        "bus trust --renames (state + friction)",
    );

    // 9d. Command logs (`CHANGED_HISTORY`) — document and verify the double bump:
    // a mutating CLI command emits +1 at its write site (`CHANGED_FRICTION`) and
    // +1 at command exit when `record_command` logs it (`CHANGED_HISTORY`), total +2.
    let cmd_words = vec![
        "friction".to_string(),
        "add".to_string(),
        "history double bump".to_string(),
        "--kind".to_string(),
        "other".to_string(),
    ];
    must_run(
        &mut env,
        &["friction", "add", "history double bump", "--kind", "other"],
    );
    super::history::record_command(&env.ctx, &cmd_words, SystemTime::now(), None);
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        2,
        "mutating command write site + record_command CHANGED_HISTORY double bump",
    );

    // 10. Task config write sites and `set_install_watcher_status` (`CHANGED_TASKS`).
    let task_caller = TaskCaller::local("local", "", None);
    env.service()
        .tasks(
            &task_caller,
            TaskRequest {
                from: String::new(),
                proof: None,
                schema: agent_wire::TASK_CLIENT_SCHEMA,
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
                schema: agent_wire::TASK_CLIENT_SCHEMA,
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
                schema: agent_wire::TASK_CLIENT_SCHEMA,
                action: TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                    kind: DecisionKind::Design,
                    floor: DecisionNeeds::Person,
                }),
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "tasks_config_set_floor");
    env.service().set_install_watcher_status("running").unwrap();
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        1,
        "set_install_watcher_status",
    );

    // 11. Run promote (`CHANGED_DATA`), job execution (`CHANGED_JOBS`), and dead
    // job marked gone (`CHANGED_JOBS` via both `run --show` and `task check --job`).
    let script_path = env.dir.path().join("noop.sh");
    std::fs::write(&script_path, "#!/bin/sh\nexit 0\n").unwrap();
    let script_str = script_path.to_string_lossy().into_owned();
    must_run(&mut env, &["run", "--promote", &script_str, "--as", "noop"]);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "run promote");

    let mut dead_job = Job {
        script: "dead.sh".into(),
        path: script_str.clone(),
        by: "user".into(),
        host: "local".into(),
        started_at: StoreTime::now(),
        pid: 1,
        pid_start: "999999999999".into(),
        ..Default::default()
    };
    env.store().create_job(&mut dead_job).unwrap();
    let dead_id = dead_job.id.to_string();
    must_run(&mut env, &["run", "--show", &dead_id]);
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        1,
        "run --show marks job gone",
    );

    // Also verify `agent task check --job <id>` settles a dead job via `show_with_hook`.
    let mut dead_job2 = Job {
        script: "dead2.sh".into(),
        path: script_str.clone(),
        by: "user".into(),
        host: "local".into(),
        started_at: StoreTime::now(),
        pid: 1,
        pid_start: "999999999999".into(),
        ..Default::default()
    };
    env.store().create_job(&mut dead_job2).unwrap();
    let dead_id2 = dead_job2.id.to_string();
    let (_, check_res) = env.run(&["task", "check", "local-t1", "--job", &dead_id2]);
    assert!(
        check_res.is_err(),
        "task check without a task store should fail after settling the job"
    );
    flush_and_expect_ver(
        &env,
        &host_ver,
        &mut expected,
        1,
        "task check --job marks dead job gone via show_with_hook",
    );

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

    rpc.stop();
    funnel.stop();
}

#[test]
fn test_silent_write_sites_and_handoff_publish_changed_events() {
    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let mut env = TestEnv::with_termd_private();
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir, &bus_host));

    let host_ver = Arc::new(HostVersionState::new());
    let funnel = HostVersionFunnel::start(&bus.conn, "local", Arc::clone(&host_ver), None).unwrap();
    let mut expected = 1u64;

    env.create_live_agent(&Agent {
        name: "worker".into(),
        session_name: "rpc-cli-worker".into(),
        backend: "claude".into(),
        created_at: StoreTime::date_utc(2026, 10, 1, 9, 30, 0, 0),
        ..Default::default()
    });

    // 1. `MessageWatcher::fail_message` publishes `CHANGED_STATE` when an ended
    //    agent's pending message is marked failed.
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                event: "SessionEnd".into(),
                ..Default::default()
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "worker ended report");
    let mut pending = Message {
        sender_id: "lead".into(),
        receiver_id: "worker".into(),
        content: "stale task".into(),
        status: MESSAGE_STATUS_PENDING,
        created_at: StoreTime::now(),
        ..Default::default()
    };
    env.store().create_message(&mut pending).unwrap();
    let worker_rec = env.store().get_agent("worker").unwrap().unwrap();
    let w = watcher::new_watcher(
        Arc::clone(env.service()),
        Arc::clone(env.ctx.store().unwrap()),
        Duration::from_secs(60),
        [watcher::with_logger(watcher::Logger::discard())],
    );
    w.process_agent(&Context::background(), &worker_rec);
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "watcher fail_message");

    // 3. `held.rs` `send_now` and `deliver_typed` rollbacks publish `CHANGED_STATE`
    //    when typing fails with a non-Unsubmitted/non-Handover error.
    struct FailPasteOps;
    impl agent_termd::Ops for FailPasteOps {
        fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
            Ok(())
        }
        fn create_session_in(
            &self,
            _: &str,
            _: &str,
            _: &HashMap<String, String>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn kill_session(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
            Ok(())
        }
        fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
            Ok(true)
        }
        fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
            Ok(Vec::new())
        }
        fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
            anyhow::bail!("injected send_keys error")
        }
        fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
            anyhow::bail!("injected paste_text error")
        }
        fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
            anyhow::bail!("injected send_special_key error")
        }
        fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
            Ok("────────────\n❯ \n────────────\n".to_string())
        }
        fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
            Ok("────────────\n❯ \n────────────\n".to_string())
        }
        fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
            Ok(HashMap::new())
        }
    }

    struct DirectBusEvents(agent_bus::Conn);
    impl agent_service::EventPublisher for DirectBusEvents {
        fn publish_status(&self, ev: &agent_bus::StatusEvent) -> anyhow::Result<()> {
            agent_bus::publish_status(&self.0, ev)
        }
        fn publish_changed(&self, ev: &ChangedEvent) -> anyhow::Result<()> {
            publish_changed(&self.0, ev)
        }
    }

    env.service()
        .report(
            "worker",
            StatusReport {
                status: agent_service::AGENT_STATUS_IDLE,
                event: "Stop".into(),
                ..Default::default()
            },
        )
        .unwrap();
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "worker idle report");

    let mut fail_svc = agent_service::AgentService::new(
        env.ctx.cfg().clone(),
        Arc::clone(env.ctx.store().unwrap()),
        Arc::new(FailPasteOps),
        Arc::clone(env.service().backends()),
        "",
    );
    fail_svc.set_event_publisher(Some(Box::new(DirectBusEvents(bus.conn.clone()))));

    let mut rollback_sub = bus.conn.subscribe(&subject_changed("local")).unwrap();
    bus.conn.flush().unwrap();
    let send_now_res = fail_svc.send(
        &Context::background(),
        "worker",
        "cannot type (now)",
        SendOptions {
            from: "lead".into(),
            now: true,
            ..Default::default()
        },
    );
    assert!(
        send_now_res.is_err(),
        "send --now with failing paste_text must fail and roll back"
    );
    bus.conn.flush().unwrap();
    // `send_now` rollback publishes exactly one `CHANGED_STATE` event for `worker`.
    let (rctx, _) = Context::with_timeout(&Context::background(), WAIT);
    let msg = rollback_sub
        .next_msg_ctx(&rctx)
        .expect("send_now rollback CHANGED_STATE");
    let ev = decode_changed_event(&msg).unwrap();
    assert_eq!(ev.what, CHANGED_STATE);
    assert_eq!(ev.id, "worker");
    expected = host_ver.wait_ver(expected + 1, WAIT);

    // Also exercise `deliver_typed` + `send_held` rollback path (plain `send` when idle
    // on a hook-holding agent, marked by `_spawn_id` as `spawn` writes it).
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: "_spawn_id".into(),
            value: "test-spawn-1".into(),
            updated_at: StoreTime::now(),
        })
        .unwrap();
    let deliver_res = fail_svc.send(
        &Context::background(),
        "worker",
        "cannot type (deliver)",
        SendOptions {
            from: "lead".into(),
            ..Default::default()
        },
    );
    let deliver_err = deliver_res.expect_err("deliver_typed with failing paste_text must fail");
    assert!(
        format!("{deliver_err:#}").contains("injected"),
        "expected injected paste error, got: {deliver_err:#}"
    );
    bus.conn.flush().unwrap();
    // `deliver_typed` rollback + `send_held` abort_failed_send emit 2 `CHANGED_STATE` events.
    let (dctx, _) = Context::with_timeout(&Context::background(), WAIT);
    for _ in 0..2 {
        let msg = rollback_sub
            .next_msg_ctx(&dctx)
            .expect("deliver_typed/send_held rollback CHANGED_STATE");
        let ev = decode_changed_event(&msg).unwrap();
        assert_eq!(ev.what, CHANGED_STATE);
        assert_eq!(ev.id, "worker");
    }
    expected = host_ver.wait_ver(expected + 2, WAIT);
    let _ = rollback_sub.unsubscribe();

    // 4. `spawn --handoff` writes `STATE_KEY_HANDOFF` and publishes `CHANGED_STATE`
    //    BEFORE `AGENT_CHANGE_SPAWNED` (never after).
    let mut order_sub = bus
        .conn
        .subscribe_keys(&[
            agent_bus::SubscribeKey::Put(subject_changed("local")),
            agent_bus::SubscribeKey::Put(subject_lifecycle("local", "shelly")),
        ])
        .unwrap();
    bus.conn.flush().unwrap();

    let handoff_path = env.dir.path().join("shelly-handoff.md");
    std::fs::write(&handoff_path, "# Handoff\nResume here.\n").unwrap();
    let handoff_str = handoff_path.to_string_lossy().into_owned();
    must_run(
        &mut env,
        &[
            "spawn",
            "shelly",
            "--backend",
            "shell",
            "--handoff",
            &handoff_str,
        ],
    );
    env.ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let (ev_ctx, _) = Context::with_timeout(&Context::background(), WAIT);
    let first = order_sub.next_msg_ctx(&ev_ctx).expect("first spawn event");
    let second = order_sub.next_msg_ctx(&ev_ctx).expect("second spawn event");
    let first_ch = decode_changed_event(&first).expect("first event must be CHANGED_STATE");
    assert_eq!(first_ch.what, CHANGED_STATE);
    assert_eq!(first_ch.id, "shelly");
    let second_lc =
        decode_agent_change(&second).expect("second event must be AGENT_CHANGE_SPAWNED");
    assert_eq!(second_lc.agent, "shelly");
    assert_eq!(second_lc.change, AGENT_CHANGE_SPAWNED);
    assert_eq!(
        env.store()
            .get_state("shelly", agent_fleet::handoff::STATE_KEY_HANDOFF)
            .unwrap()
            .map(|s| s.value),
        Some(handoff_str)
    );
    let _ = order_sub.unsubscribe();
    expected = host_ver.wait_ver(expected + 2, WAIT);
    let _ = env.ctx.termd().unwrap().kill_session("rpc-cli-shelly");

    // 5. `template_op` (`OP_TEMPLATE` start) publishes `CHANGED_STATE` after
    //    writing `STATE_KEY_TEMPLATE`.
    let tmpl_path = std::path::PathBuf::from(env.ctx.data_dir()).join("templates");
    std::fs::create_dir_all(&tmpl_path).unwrap();
    agent_fleet::templates::add(
        env.ctx.data_dir(),
        agent_fleet::templates::Template {
            name: "tmpl-bot".into(),
            backend: "shell".into(),
            cwd: env.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut tmpl_sub = bus.conn.subscribe(&subject_changed("local")).unwrap();
    bus.conn.flush().unwrap();
    agent_fleet::template_op::handle(
        &Context::background(),
        env.service(),
        env.ctx.cfg(),
        TemplateRequest {
            action: TEMPLATE_START.into(),
            template: "tmpl-bot".into(),
            from: "lead".into(),
        },
        None,
    )
    .unwrap();
    env.ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let (tctx, _) = Context::with_timeout(&Context::background(), WAIT);
    let tmpl_msg = tmpl_sub
        .next_msg_ctx(&tctx)
        .expect("template CHANGED_STATE");
    let tmpl_ev = decode_changed_event(&tmpl_msg).unwrap();
    assert_eq!(tmpl_ev.what, CHANGED_STATE);
    assert_eq!(tmpl_ev.id, "tmpl-bot");
    let _ = tmpl_sub.unsubscribe();
    let _ = env.ctx.termd().unwrap().kill_session("rpc-cli-tmpl-bot");

    let _ = expected;
    funnel.stop();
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
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = serve_rpc(&bus.conn, "local", handler, &[OP_FLEET, OP_MANAGE]).unwrap();

    // Query raw OP_FLEET JSON envelope directly over the bus.
    let fleet_msg = bus
        .conn
        .request(
            &subject_rpc_from("local", OP_FLEET, bus.conn.caller()),
            b"{}".to_vec(),
            WAIT,
        )
        .unwrap();
    let fleet_env: RPCResponse = serde_json::from_slice(&fleet_msg.data).unwrap();
    assert!(
        fleet_env.error.is_empty(),
        "fleet error: {}",
        fleet_env.error
    );
    let fleet_raw = fleet_env.data.expect("fleet data").get().to_string();

    // Decode into both agent_wire::FleetHost (re-exported via agent_bus) and legacy decoder.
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
        .request(
            &subject_rpc_from("local", OP_MANAGE, bus.conn.caller()),
            manage_req,
            WAIT,
        )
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
                version_funnel_status: "stopped: subscription closed".into(),
                store_backstop_status: "running".into(),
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
    assert_eq!(val["version_funnel"], "stopped: subscription closed");
    assert_eq!(val["store_backstop"], "running");

    bus_status(&env.ctx, false).unwrap();
    let text_out = env.take_out();
    assert!(
        text_out.contains("version funnel: stopped: subscription closed"),
        "bus status text must surface stopped version funnel:\n{text_out}"
    );
    assert!(
        text_out.contains("store backstop: running"),
        "bus status text must surface store backstop status:\n{text_out}"
    );
    let _ = sub.unsubscribe();
}

const KILL_COMMIT_DB_ENV: &str = "RMUXAI_TEST_KILL_COMMIT_DB";

/// Child-process helper invoked by
/// `test_store_backstop_catches_sigkilled_writer_invalidates_manage_and_notifies_control_sock`.
/// No-op during normal test runs unless `RMUXAI_TEST_KILL_COMMIT_DB` is set.
#[test]
fn test_store_backstop_child_commit_helper() {
    let Ok(db_path) = std::env::var(KILL_COMMIT_DB_ENV) else {
        return;
    };
    let store = Store::open(&db_path).expect("child open store");
    let mut f = Friction {
        uid: "killed-child-uid".into(),
        host: "local".into(),
        filed_by: "worker".into(),
        summary: "committed before SIGKILL".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: StoreTime::now(),
        updated_at: StoreTime::now(),
        ..Default::default()
    };
    store.add_friction(&mut f).expect("child commit friction");
    // Exit immediately without Rust Drop, atexit, or bus flush — equivalent to
    // SIGKILL right after the SQLite WAL commit completes.
    unsafe {
        libc::_exit(0);
    }
}

#[test]
fn test_store_backstop_catches_sigkilled_writer_invalidates_manage_and_notifies_control_sock() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;

    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let env = TestEnv::with_termd_private();
    let db_path = std::path::PathBuf::from(&env.ctx.cfg().database_path);
    let _ = env.ctx.store().unwrap();

    // Arm StoreSeqReader + StoreFileWatcher BEFORE starting HostVersionFunnel.
    let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
    let (backstop, wake) = StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));
    let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();
    let backstop = backstop.with_retry_barrier(watcher.retry_barrier_handle());
    assert_eq!(watcher.status_handle().label(), "running");

    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = Arc::new(serve_rpc(&bus.conn, "local", handler, &[OP_FLEET, OP_MANAGE]).unwrap());
    let invalidate = rpc.manage_cache_invalidator();
    let funnel = HostVersionFunnel::start_with_backstop(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        Some(Arc::new(move |ev| {
            if ev.invalidates_manage {
                invalidate();
            }
        })),
        Some(backstop),
    )
    .unwrap();

    // Start a real control.sock server wired to funnel.fanout() in a short 0700 dir
    // (safe for macOS 104-byte sun_path limit).
    let sock_dir = super::testenv::socket_temp_dir("sb-", "control.sock");
    let control_path = sock_dir.path().join("control.sock");
    let mut control_server = ControlServer::start_with_lock(
        &control_path,
        None,
        ControlServerConfig {
            own_host: "local".into(),
            bus_dir: bus.dir.path().to_path_buf(),
            default_termd_namespace: "agents".into(),
            stream_socket: String::new(),
            nc: bus.conn.clone(),
            rpc: Arc::clone(&rpc),
            host_ver: Arc::clone(&host_ver),
            funnel_fanout: funnel.fanout(),
            store: Arc::clone(env.ctx.store().unwrap()),
            service: None,
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            sock_sndbuf: None,
        },
    )
    .unwrap();

    // Subscribe to own-host events on control.sock before the child runs.
    let mut cstream = UnixStream::connect(&control_path).unwrap();
    cstream.set_read_timeout(Some(WAIT)).unwrap();
    cstream.set_write_timeout(Some(WAIT)).unwrap();
    writeln!(
        cstream,
        "{{\"id\":1,\"op\":\"events_subscribe\",\"hosts\":[\"local\"]}}"
    )
    .unwrap();
    let mut reader = BufReader::new(cstream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let sub_resp: agent_wire::ControlResponse = serde_json::from_str(&line).unwrap();
    assert!(sub_resp.ok, "events_subscribe failed: {sub_resp:?}");
    assert_eq!(sub_resp.host_ver, 1);
    // Drain the initial Connected(start) control event.
    line.clear();
    reader.read_line(&mut line).unwrap();
    let start_ev: agent_wire::ControlEvent = serde_json::from_str(&line).unwrap();
    assert!(matches!(
        start_ev.event,
        agent_wire::KindedEvent::Connected { .. }
    ));

    // Warm OP_MANAGE reply cache at host_ver == 1 (0 friction rows).
    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let rctx = Context::background();
    let mreq = ManageRequest {
        only: vec![Slice::Friction],
        ..Default::default()
    };
    let m1 = client.manage(&rctx, "local", &mreq).unwrap();
    assert_eq!(m1.host_ver, 1);
    assert!(m1.friction.is_empty());

    // Spawn a separate OS process that commits to rmuxai.db and calls libc::_exit(0)
    // without touching bus.sock or flushing any bus events.
    let exe = std::env::current_exe().unwrap();
    let status = std::process::Command::new(exe)
        .args([
            "--exact",
            "cli::version_funnel_test::test_store_backstop_child_commit_helper",
            "--nocapture",
        ])
        .env(KILL_COMMIT_DB_ENV, &db_path)
        .status()
        .expect("spawn child commit helper");
    assert!(status.success(), "child helper exited with {status}");

    // Backstop MUST advance host_ver, emit exact Changed("friction") on control.sock,
    // and invalidate the warmed OP_MANAGE reply cache (zero sleeps).
    assert_eq!(
        host_ver.wait_ver(2, WAIT),
        2,
        "store backstop must bump host_ver after child hard-exit commit"
    );
    line.clear();
    reader.read_line(&mut line).unwrap();
    let ev: agent_wire::ControlEvent = serde_json::from_str(&line).unwrap();
    assert_eq!(ev.bus_instance, host_ver.bus_instance());
    assert_eq!(ev.host_ver, 2);
    match ev.event {
        agent_wire::KindedEvent::Changed(c) => {
            assert_eq!(c.host, "local");
            assert_eq!(c.what, CHANGED_FRICTION);
            assert!(c.id.is_empty());
        }
        other => panic!("expected Changed(friction) on control.sock, got {other:?}"),
    }

    let m2 = client.manage(&rctx, "local", &mreq).unwrap();
    assert_eq!(m2.host_ver, 2);
    assert!(
        m2.friction
            .iter()
            .any(|f| f.summary == "committed before SIGKILL"),
        "OP_MANAGE reply cache must be invalidated by store backstop: {:?}",
        m2.friction
    );

    drop(reader);
    control_server.stop();
    rpc.stop();
    watcher.stop();
    funnel.stop();
}

#[test]
fn test_store_backstop_catches_failed_bus_connect_cli() {
    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let server_env = TestEnv::with_termd_private();
    let db_path = std::path::PathBuf::from(&server_env.ctx.cfg().database_path);
    let _ = server_env.ctx.store().unwrap();

    let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
    let (backstop, wake) = StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));
    let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();
    let backstop = backstop.with_retry_barrier(watcher.retry_barrier_handle());

    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&server_env.ctx, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = serve_rpc(&bus.conn, "local", handler, &[OP_MANAGE]).unwrap();
    let invalidate = rpc.manage_cache_invalidator();
    let funnel = HostVersionFunnel::start_with_backstop(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        Some(Arc::new(move |ev| {
            if ev.invalidates_manage {
                invalidate();
            }
        })),
        Some(backstop),
    )
    .unwrap();

    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let _guard = funnel.fanout().register(Arc::new(move |ev| {
        let _ = ev_tx.send(ev.clone());
    }));

    // Warm OP_MANAGE cache at host_ver == 1.
    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let rctx = Context::background();
    let mreq = ManageRequest {
        only: vec![Slice::Friction],
        ..Default::default()
    };
    let m1 = client.manage(&rctx, "local", &mreq).unwrap();
    assert_eq!(m1.host_ver, 1);
    assert!(m1.friction.is_empty());

    // Run a CLI write pointing at the SAME database whose bus_connect ALWAYS FAILS.
    let mut cli_ctx = super::root::Ctx::new(Box::new(Vec::<u8>::new()), Box::new(Vec::<u8>::new()));
    let cli_cfg = super::testenv::test_config(server_env.dir.path());
    cli_ctx.base_cfg = Some(cli_cfg.clone());
    cli_ctx.set_cfg(cli_cfg);
    cli_ctx.set_bus_connect(|| anyhow::bail!("simulated bus connect failure"));
    super::root::run_words(&mut cli_ctx, &["friction", "add", "offline cli write"]).unwrap();
    cli_ctx.close_bus_publisher();

    // Even though bus publish failed completely, store backstop advances host_ver,
    // emits exact Changed("friction"), and invalidates OP_MANAGE cache.
    assert_eq!(host_ver.wait_ver(2, WAIT), 2);
    let ev = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(ev.host_ver, 2);
    assert!(matches!(
        ev.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION
    ));

    let m2 = client.manage(&rctx, "local", &mreq).unwrap();
    assert_eq!(m2.host_ver, 2);
    assert!(
        m2.friction.iter().any(|f| f.summary == "offline cli write"),
        "OP_MANAGE must reflect failed-connect CLI write: {:?}",
        m2.friction
    );

    rpc.stop();
    watcher.stop();
    funnel.stop();
}

#[test]
fn test_store_backstop_zero_bump_on_session_usage_checkpoint_and_pretooluse() {
    use std::sync::{Condvar, Mutex};
    use std::time::Instant;

    let bus = crate::require_bus!(TestBus::start_as("local"));
    let env = TestEnv::new();
    let db_path = std::path::PathBuf::from(&env.ctx.cfg().database_path);
    let _ = env.ctx.store().unwrap();

    // Count every time HostVersionFunnel invokes `read_seq` on a condvar so we
    // prove with zero sleeps that the OS watcher actually woke the funnel on each
    // non-bumping SQLite write and the funnel produced 0 bumps.
    let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
    let reads = Arc::new((Mutex::new(0usize), Condvar::new()));
    let reads_cb = Arc::clone(&reads);
    let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
        let res = read_bus_snapshot(&seq_reader);
        let (lock, cvar) = &*reads_cb;
        let mut g = lock.lock().unwrap();
        *g += 1;
        cvar.notify_all();
        res
    }));
    let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();

    let host_ver = Arc::new(HostVersionState::new());
    let funnel = HostVersionFunnel::start_with_backstop(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        None,
        Some(backstop),
    )
    .unwrap();

    let wait_reads = |min: usize, label: &str| {
        let deadline = Instant::now() + WAIT;
        let (lock, cvar) = &*reads;
        let mut g = lock.lock().unwrap();
        while *g < min {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = cvar.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                break;
            }
        }
        assert!(
            *g >= min,
            "{label}: expected watcher wake (reads >= {min}, got {})",
            *g
        );
    };

    let external = Store::open(&db_path).unwrap();

    // 1. External set_session_usage (`agent manage view` read cache) wakes the OS
    //    watcher, triggers read_seq, and must NOT bump host_ver.
    let before = *reads.0.lock().unwrap();
    external
        .set_session_usage(&[UsageRow {
            path: "/tmp/transcript.jsonl".into(),
            size: 4096,
            scan: "{}".into(),
        }])
        .unwrap();
    wait_reads(before + 1, "set_session_usage");

    // 2. External PreToolUse session_report wakes the OS watcher and must NOT bump.
    let before = *reads.0.lock().unwrap();
    external
        .record_session_report(&SessionReport {
            session_id: "unowned-sess".into(),
            harness: "claude".into(),
            status: "processing".into(),
            event: "PreToolUse".into(),
            at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    wait_reads(before + 1, "PreToolUse session_report");

    // 3. WAL TRUNCATE checkpoint wakes the OS watcher and must NOT bump.
    let before = *reads.0.lock().unwrap();
    external.wal_checkpoint("TRUNCATE").unwrap();
    wait_reads(before + 1, "wal_checkpoint(TRUNCATE)");

    // 4. Sentinel Zenoh event advances host_ver by exact +1 (1 -> 2), proving
    //    all three kernel wakes produced ZERO bumps!
    let mut expected = 1u64;
    assert_no_prior_bump(
        &bus.conn,
        &host_ver,
        &mut expected,
        "session_usage+PreToolUse+checkpoint",
    );

    watcher.stop();
    funnel.stop();
}

#[test]
fn test_store_backstop_zero_bump_on_execute_ctx_read_command() {
    use std::sync::{Condvar, Mutex};
    use std::time::Instant;

    crate::require_termd!();
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let env = TestEnv::with_termd_private();
    let db_path = std::path::PathBuf::from(&env.ctx.cfg().database_path);
    let _ = env.ctx.store().unwrap();

    let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
    let reads = Arc::new((Mutex::new(0usize), Condvar::new()));
    let reads_cb = Arc::clone(&reads);
    let (backstop, wake) = StoreBackstop::new(Arc::new(move || {
        let res = read_bus_snapshot(&seq_reader);
        let (lock, cvar) = &*reads_cb;
        let mut g = lock.lock().unwrap();
        *g += 1;
        cvar.notify_all();
        res
    }));
    let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();

    let host_ver = Arc::new(HostVersionState::new());
    let funnel = HostVersionFunnel::start_with_backstop(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        None,
        Some(backstop),
    )
    .unwrap();

    let count_before = env
        .ctx
        .store()
        .unwrap()
        .table_counts()
        .unwrap()
        .get("command_log")
        .copied()
        .unwrap_or(0);
    let reads_before = *reads.0.lock().unwrap();

    // Run a real read-only CLI invocation through `execute_ctx` (including
    // `history::record_command` writing to `command_log` and `close_bus_publisher`).
    let mut cli_ctx = super::root::Ctx::new(Box::new(Vec::<u8>::new()), Box::new(Vec::<u8>::new()));
    let cli_cfg = super::testenv::test_config(env.dir.path());
    cli_ctx.base_cfg = Some(cli_cfg.clone());
    cli_ctx.set_cfg(cli_cfg);
    cli_ctx.set_termd(Arc::clone(env.ctx.termd().unwrap()));
    let (bus_dir, bus_host) = (bus.dir.path().to_path_buf(), bus.host.clone());
    cli_ctx.set_bus_connect(move || agent_bus::connect_local(&bus_dir, &bus_host));
    super::root::execute_ctx(&mut cli_ctx, &["list".to_string()]).unwrap();

    // Confirm `command_log` actually wrote a row AND woke the OS watcher.
    let count_after = env
        .ctx
        .store()
        .unwrap()
        .table_counts()
        .unwrap()
        .get("command_log")
        .copied()
        .unwrap_or(0);
    assert_eq!(
        count_after,
        count_before + 1,
        "execute_ctx(`list`) must record a command_log row"
    );
    let deadline = Instant::now() + WAIT;
    {
        let (lock, cvar) = &*reads;
        let mut g = lock.lock().unwrap();
        while *g <= reads_before {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, res) = cvar.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                break;
            }
        }
        assert!(
            *g > reads_before,
            "OS watcher must observe the command_log WAL write"
        );
    }

    // Zero-sleep sentinel proof: `execute_ctx("list")` caused ZERO host_ver bumps!
    let mut expected = 1u64;
    assert_no_prior_bump(&bus.conn, &host_ver, &mut expected, "execute_ctx list");

    watcher.stop();
    funnel.stop();
}

#[test]
fn test_store_backstop_emits_exact_slice_names_across_all_eight_slices() {
    let bus = crate::require_bus!(TestBus::start_as("local"));
    let env = TestEnv::new();
    let db_path = std::path::PathBuf::from(&env.ctx.cfg().database_path);
    let _ = env.ctx.store().unwrap();

    let seq_reader = Arc::new(StoreSeqReader::open(&db_path).unwrap());
    let (backstop, wake) = StoreBackstop::new(Arc::new(move || read_bus_snapshot(&seq_reader)));
    let watcher = StoreFileWatcher::start(&db_path, wake).unwrap();
    let backstop = backstop.with_retry_barrier(watcher.retry_barrier_handle());

    let host_ver = Arc::new(HostVersionState::new());
    let funnel = HostVersionFunnel::start_with_backstop(
        &bus.conn,
        "local",
        Arc::clone(&host_ver),
        None,
        Some(backstop),
    )
    .unwrap();

    let (ev_tx, ev_rx) = std::sync::mpsc::channel();
    let _guard = funnel.fanout().register(Arc::new(move |ev| {
        let _ = ev_tx.send(ev.clone());
    }));

    let external = Store::open(&db_path).unwrap();

    // 1. Agents slice (`agents` / `runs` / `agent_events`).
    external
        .create_agent(&Agent {
            name: "silent-agent".into(),
            session_name: "agent-silent-agent".into(),
            backend: "claude".into(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    let e1 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e1.host_ver, 2);
    assert!(matches!(
        e1.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_AGENTS && c.id.is_empty()
    ));

    // 2. Sessions slice (`session_reports` published event).
    external
        .record_session_report(&SessionReport {
            session_id: "silent-sess".into(),
            harness: "claude".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    let e2 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e2.host_ver, 3);
    assert!(matches!(
        e2.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_SESSIONS && c.id.is_empty()
    ));

    // 3. Friction slice (`friction`).
    let mut f = Friction {
        uid: "silent-f".into(),
        host: "local".into(),
        filed_by: "silent-agent".into(),
        summary: "silent friction".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: StoreTime::now(),
        updated_at: StoreTime::now(),
        ..Default::default()
    };
    external.add_friction(&mut f).unwrap();
    let e3 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e3.host_ver, 4);
    assert!(matches!(
        e3.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FRICTION && c.id.is_empty()
    ));

    // 4. Tasks slice (`task_items` / `task_meta`).
    external
        .create_task_item(
            "local",
            &agent_store::task_items::NewTaskItem {
                title: "silent task".into(),
                created_by: "silent-agent".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let e4 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e4.host_ver, 5);
    assert!(matches!(
        e4.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_TASKS && c.id.is_empty()
    ));

    // 5. Decisions slice (`decisions`).
    external
        .create_decision(
            "local",
            &agent_store::task_items::NewDecision {
                kind: "design".into(),
                question: "silent decision?".into(),
                question_sha256: "00".into(),
                needs: "relay".into(),
                asked_by: "silent-agent".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let e5 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e5.host_ver, 6);
    assert!(matches!(
        e5.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_DECISIONS && c.id.is_empty()
    ));

    // 6. Jobs slice (`jobs`), separate from `agents`.
    let mut job = Job {
        script: "/tmp/check.sh".into(),
        by: "silent-agent".into(),
        started_at: StoreTime::now(),
        unit: "job-silent.scope".into(),
        ..Default::default()
    };
    external.create_job(&mut job).unwrap();
    let e6 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e6.host_ver, 7);
    assert!(matches!(
        e6.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_JOBS && c.id.is_empty()
    ));

    // 7. Findings slice (`findings`), separate from `agents` and `jobs`.
    external
        .add_finding(&agent_store::Finding {
            uid: "silent-finding".into(),
            host: "local".into(),
            filed_by: "silent-agent".into(),
            project: "proj".into(),
            kind: "bug".into(),
            summary: "silent finding".into(),
            ..Default::default()
        })
        .unwrap();
    let e7 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e7.host_ver, 8);
    assert!(matches!(
        e7.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FINDINGS && c.id.is_empty()
    ));

    // 8. Fleet metadata slice (`host_state`), separate from `agents`.
    external.set_host_state("focus", "silent-agent").unwrap();
    let e8 = ev_rx.recv_timeout(WAIT).unwrap();
    assert_eq!(e8.host_ver, 9);
    assert!(matches!(
        e8.event,
        agent_wire::KindedEvent::Changed(ref c) if c.what == CHANGED_FLEET && c.id.is_empty()
    ));

    watcher.stop();
    funnel.stop();
}

/// Stage 5d: with the 30 s ReplyCache TTL removed, non-event-covered inputs
/// (`usage.json`, live agent transcript files on disk, and untriggered
/// `History`/`Data` slices such as a SIGKILLed CLI write to `command_log`) must
/// never be served stale even on repeated `fresh: false` `OP_MANAGE` reads.
#[test]
fn test_manage_reply_cache_never_serves_stale_files_or_untriggered_slices() {
    let Some(bus) = TestBus::start_as("local") else {
        return;
    };
    let mut env = TestEnv::setup_cli_private();
    let home = crate::cli::testenv::temp_dir("manage-cache-home-");
    env.set_env("HOME", home.path());
    env.set_env("CLAUDE_CONFIG_DIR", home.path().join(".claude"));

    let transcript = home.path().join("cache-worker.jsonl");
    std::fs::write(&transcript, "{\"type\":\"user\"}\n").unwrap();
    let initial_len = std::fs::metadata(&transcript).unwrap().len() as i64;

    let usage_path = home.path().join(agent_manage::llm_usage::SNAPSHOT_PATH);
    std::fs::create_dir_all(usage_path.parent().unwrap()).unwrap();
    std::fs::write(
        &usage_path,
        r#"{"captured_at":"2026-12-09T10:00:00Z","source":"live","claude":{"plan":"max","session":{"pct":10}}}"#,
    )
    .unwrap();

    env.store()
        .create_agent(&Agent {
            name: "cache-worker".into(),
            session_name: "agent-cache-worker".into(),
            backend: "claude".into(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "cache-worker".into(),
            key: "_transcript".into(),
            value: transcript.to_string_lossy().into_owned(),
            updated_at: StoreTime::now(),
        })
        .unwrap();

    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver)))
            .expect("bus handler"),
    );
    let rpc = serve_rpc(&bus.conn, "local", handler, &[OP_MANAGE]).unwrap();
    let client = RpcClient::new(bus.conn.clone(), DEFAULT_RPC_TIMEOUT);
    let rctx = Context::background();

    // 0. Slice cacheability matrix: only subsets of {Friction, Usage} are cached;
    //    Agents (live or departed), Sessions, Data, History, and full views
    //    always bypass ReplyCache.
    let data_dir = env.service().data_dir();
    for uncached in [
        ManageRequest::default(),
        ManageRequest {
            only: vec![Slice::Agents],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Agents],
            departed: true,
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Sessions],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Data],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::History],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Agents, Slice::Friction],
            ..Default::default()
        },
    ] {
        assert!(
            super::manage::manage_cache_pre(&data_dir, &uncached).is_none(),
            "expected {:?} to bypass ReplyCache",
            uncached.only
        );
    }
    for cached in [
        ManageRequest {
            only: vec![Slice::Friction],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Usage],
            ..Default::default()
        },
        ManageRequest {
            only: vec![Slice::Friction, Slice::Usage],
            ..Default::default()
        },
    ] {
        assert!(
            super::manage::manage_cache_pre(&data_dir, &cached).is_some(),
            "expected {:?} to be cacheable",
            cached.only
        );
    }

    // 1. `only: [Agents]` is computed fresh per request (never cached): growing
    //    the transcript file on disk or mutating non-event-driven agent state
    //    (zero bus events, fresh: false) is visible immediately.
    let agents_req = ManageRequest {
        only: vec![Slice::Agents],
        ..Default::default()
    };
    let a1 = client.manage(&rctx, "local", &agents_req).unwrap();
    let cw1 = a1
        .agents
        .iter()
        .find(|a| a.name == "cache-worker")
        .expect("cache-worker in a1");
    assert_eq!(cw1.transcript_size, initial_len);
    std::fs::write(
        &transcript,
        "{\"type\":\"user\"}\n{\"type\":\"assistant\",\"text\":\"more bytes\"}\n",
    )
    .unwrap();
    let grown_len = std::fs::metadata(&transcript).unwrap().len() as i64;
    assert!(grown_len > initial_len);
    let a2 = client.manage(&rctx, "local", &agents_req).unwrap();
    let cw2 = a2
        .agents
        .iter()
        .find(|a| a.name == "cache-worker")
        .expect("cache-worker in a2");
    assert_eq!(
        cw2.transcript_size, grown_len,
        "live Agents slice must compute fresh per request without a bus event or fresh:true"
    );

    // 2. `only: [Usage]`: rewriting `usage.json` without `agent bus announce usage`
    //    misses cache and returns the updated snapshot immediately.
    let usage_req = ManageRequest {
        only: vec![Slice::Usage],
        ..Default::default()
    };
    let u1 = client.manage(&rctx, "local", &usage_req).unwrap();
    assert_eq!(
        u1.llm_usage
            .as_ref()
            .and_then(|u| u.claude.as_ref())
            .map(|c| c.session.pct),
        Some(10)
    );
    std::fs::write(
        &usage_path,
        r#"{"captured_at":"2026-12-09T11:00:00Z","source":"live","claude":{"plan":"max","session":{"pct":75}}}"#,
    )
    .unwrap();
    let u2 = client.manage(&rctx, "local", &usage_req).unwrap();
    assert_eq!(
        u2.llm_usage
            .as_ref()
            .and_then(|u| u.claude.as_ref())
            .map(|c| c.session.pct),
        Some(75),
        "on-disk usage.json update must bypass ReplyCache without announce usage or fresh:true"
    );

    // 2b. `only: [Friction]` (cached): out-of-band updates to practice metadata
    //     (`practice/current -> meta.json` and `practice/applied.json`, zero bus
    //     events, fresh: false) miss ReplyCache via FileWatch and return the
    //     updated practice versions and drift state.
    let friction_req = ManageRequest {
        only: vec![Slice::Friction],
        ..Default::default()
    };
    let f1 = client.manage(&rctx, "local", &friction_req).unwrap();
    assert_eq!(f1.practice_ver, 0);
    assert_eq!(f1.practice_applied_ver, 0);
    assert!(!f1.practice_drift);

    let snap_v3 = agent_practice::practice_dir(&data_dir).join("snapshots/v3");
    std::fs::create_dir_all(&snap_v3).unwrap();
    std::fs::write(
        snap_v3.join("meta.json"),
        r#"{"schema_version":1,"store_id":"test-store","practice_ver":3,"content_sha256":"abcdef123456","published_at":"2026-12-09T10:00:00Z","file_count":1,"total_bytes":10}"#,
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&snap_v3, agent_practice::current_link(&data_dir)).unwrap();
    let f2 = client.manage(&rctx, "local", &friction_req).unwrap();
    assert_eq!(
        f2.practice_ver, 3,
        "active meta.json creation must miss ReplyCache"
    );
    assert_eq!(f2.practice_applied_ver, 0);
    assert!(f2.practice_drift);

    std::fs::write(
        agent_practice::applied_manifest_path(&data_dir),
        r#"{"store_id":"test-store","practice_ver":3,"content_sha256":"abcdef123456","applied_at":"2026-12-09T10:01:00Z"}"#,
    )
    .unwrap();
    let f3 = client.manage(&rctx, "local", &friction_req).unwrap();
    assert_eq!(f3.practice_ver, 3);
    assert_eq!(
        f3.practice_applied_ver, 3,
        "applied.json update must miss ReplyCache without a bus event"
    );
    assert!(!f3.practice_drift);

    // 3. `only: [History]` and `only: [Data]` are uncached: a direct SQLite
    //    write to `command_log` (simulating a SIGKILLed CLI writer, zero bus
    //    events) is immediately visible on the next `fresh: false` read.
    let hist_req = ManageRequest {
        only: vec![Slice::History],
        ..Default::default()
    };
    let data_req = ManageRequest {
        only: vec![Slice::Data],
        ..Default::default()
    };
    let h1 = client.manage(&rctx, "local", &hist_req).unwrap();
    let d1 = client.manage(&rctx, "local", &data_req).unwrap();
    let prev_hist = h1.history.len();
    let prev_cmd_rows = d1.data.tables.get("command_log").copied().unwrap_or(0);

    let external = Store::open(&env.ctx.cfg().database_path).unwrap();
    let mut rec = agent_store::CommandRecord {
        host: "local".into(),
        agent: "sigkilled".into(),
        args: vec!["send".into(), "worker".into(), "ping".into()],
        started_at: StoreTime::now(),
        duration_ms: 5,
        exit_code: 0,
        ..Default::default()
    };
    external.log_command(&mut rec).unwrap();

    let h2 = client.manage(&rctx, "local", &hist_req).unwrap();
    assert_eq!(
        h2.history.len(),
        prev_hist + 1,
        "untriggered command_log write must appear immediately in History slice"
    );
    let d2 = client.manage(&rctx, "local", &data_req).unwrap();
    assert_eq!(
        d2.data.tables.get("command_log").copied().unwrap_or(0),
        prev_cmd_rows + 1,
        "untriggered command_log write must appear immediately in Data slice"
    );

    rpc.stop();
}
