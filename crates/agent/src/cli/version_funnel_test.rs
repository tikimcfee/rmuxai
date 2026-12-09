//! End-to-end, zero-sleep tests for [`agent_bus::HostVersionState`],
//! [`agent_bus::HostVersionFunnel`], `(bus_instance, host_ver)` stamping on
//! `OP_FLEET` / `OP_MANAGE` / `BusInfo`, write-path `changed` emission,
//! read-path `set_session_usage` non-bumping, and golden wire compatibility.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use agent_bus::{
    AGENT_CHANGE_SPAWNED, CHANGED_FINDINGS, CHANGED_HISTORY, CHANGED_STATE, Caller, ChangedEvent,
    Context, DEFAULT_RPC_TIMEOUT, DecisionKind, DecisionNeeds, FleetHost, FleetRequest,
    HostVersionFunnel, HostVersionState, OP_FLEET, OP_MANAGE, RPCResponse, RpcClient,
    TEMPLATE_START, TaskAction, TaskConfigSetCheckRequest, TaskConfigSetFloorRequest, TaskRequest,
    TemplateRequest, decode_agent_change, decode_changed_event, publish_changed, serve_rpc,
    subject_changed, subject_lifecycle, subject_local, subject_rpc_from,
};
use agent_manage::{HostView, Request as ManageRequest, Slice};
use agent_service::{AGENT_STATUS_ENDED, SendOptions, StatusReport, TaskCaller, watcher};
use agent_store::{
    Agent, CommandRecord, FrictionLink, Job, MESSAGE_STATUS_PENDING, Message, Time as StoreTime,
};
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

    // 1. `mark_unverified_parent` publishes `CHANGED_STATE` for legacy callers.
    let legacy_ctx = Context::with_caller(&Context::background(), Caller { host: None });
    env.service()
        .mark_unverified_parent(&legacy_ctx, "worker", "lead@old-peer");
    flush_and_expect_ver(&env, &host_ver, &mut expected, 1, "mark_unverified_parent");

    // 2. `MessageWatcher::fail_message` publishes `CHANGED_STATE` when an ended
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
        bus_handler_with_restart_and_version(&env.ctx, true, None, Some(Arc::clone(&host_ver)))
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

    bus_status(&env.ctx, false).unwrap();
    let text_out = env.take_out();
    assert!(
        text_out.contains("version funnel: stopped: subscription closed"),
        "bus status text must surface stopped version funnel:\n{text_out}"
    );
    let _ = sub.unsubscribe();
}
