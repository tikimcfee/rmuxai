//! End-to-end event-driven tests for the S0 schema v3 task outbox:
//! - leaf queuing on unreachable hub (`task_outbox` CLI output + JSON)
//! - `OutboxWatcher` draining on `serves/tasks` liveliness put (hub declares
//!   `serves/tasks` AFTER the leaf queues, so the liveliness event is the barrier)
//! - drain at start when `serves/tasks` is already live
//! - `control.sock` `outbox_appended` kick waking a running watcher immediately
//! - transport failure leaving entries pending (no acks)
//! - domain refusal acked `refused` without blocking later entries, shown in
//!   `agent task outbox` and `agent fleet` (`outbox: N refused, M waiting`)
//! - replay returning `already_applied` with the original item id
//! - hub local drain at start acking errors `refused` without holding back
//!   `serves/tasks`.
//!
//! Uses real linked scratch `agent-busd` daemons with zero wall-clock sleeps.

use std::sync::Arc;
use std::time::Duration;

use agent_backend::Registry;
use agent_base::await_;
use agent_bus::{
    ALL_OPS, Conn, Daemon, DaemonConfig, OP_TASKS, OutboxAction, OutboxApplyRequest, OutboxEntry,
    OutboxOutcome, RpcClient, TaskAction, TaskCreateRequest, TaskKind, TaskReply, TaskRequest,
    TaskVoteRequest, Time as BusTime, connect_local, init_identity, serve_rpc, start_daemon,
    subject_serves, trust_peer,
};
use agent_service::{AgentService, new_rpc_handler};
use agent_store::{OUTBOX_ACK_APPLIED, OUTBOX_ACK_REFUSED, Store, TaskOutboxCounts, Time};
use agent_wire::{FleetHost, FleetOutbox, FleetView};
use tempfile::TempDir;

use super::bus_control::{ControlServer, ControlServerConfig, DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES};
use super::bus_gone::stderr_log;
use super::bus_outbox::OutboxWatcher;
use super::task_outbox::{
    QueuedOutboxReply, kick_local_outbox_dir, new_outbox_idem_key, print_queued,
    queue_if_unreachable,
};
use super::task_route::StoreUnreachableError;
use super::testenv::{NoTerm, TestEnv, busd_binary, socket_temp_dir, test_config};

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

struct LinkedBus {
    _hub_dir: TempDir,
    _leaf_dir: TempDir,
    _hub_daemon: Daemon,
    _leaf_daemon: Daemon,
    hub_conn: Conn,
    leaf_conn: Conn,
    hub_store: Arc<Store>,
    leaf_store: Arc<Store>,
    hub_service: Arc<AgentService>,
    leaf_bus_dir: std::path::PathBuf,
}

fn start_linked_bus() -> Option<LinkedBus> {
    let busd = busd_binary()?;
    let hub_dir = socket_temp_dir("obx-h-", "bus/control.sock");
    let leaf_dir = socket_temp_dir("obx-l-", "bus/control.sock");
    let hub_bus_dir = hub_dir.path().join("bus");
    let leaf_bus_dir = leaf_dir.path().join("bus");
    std::fs::create_dir_all(&hub_bus_dir).unwrap();
    std::fs::create_dir_all(&leaf_bus_dir).unwrap();

    let hub_id = init_identity(&hub_bus_dir, "hub").unwrap();
    let leaf_id = init_identity(&leaf_bus_dir, "laptop-2").unwrap();
    trust_peer(&hub_bus_dir, leaf_id.public_bundle("")).unwrap();

    let hub_daemon = start_daemon(DaemonConfig {
        dir: hub_bus_dir.clone(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let hub_url = format!("tls://{}", hub_daemon.leaf_addr());
    trust_peer(&leaf_bus_dir, hub_id.public_bundle(&hub_url)).unwrap();
    let leaf_daemon = start_daemon(DaemonConfig {
        dir: leaf_bus_dir.clone(),
        host: "laptop-2".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    await_::until("leaf linked to hub", || {
        let n = hub_daemon.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_conn = connect_local(&hub_bus_dir, "hub").unwrap();
    let leaf_conn = connect_local(&leaf_bus_dir, "laptop-2").unwrap();

    let mut hub_cfg = test_config(hub_dir.path());
    hub_cfg.host = "hub".into();
    let hub_store = Arc::new(Store::open(&hub_cfg.database_path).unwrap());
    let hub_service = Arc::new(AgentService::new(
        hub_cfg,
        Arc::clone(&hub_store),
        Arc::new(NoTerm),
        Arc::new(Registry::new()),
        "test-build",
    ));

    let mut leaf_cfg = test_config(leaf_dir.path());
    leaf_cfg.host = "laptop-2".into();
    let leaf_store = Arc::new(Store::open(&leaf_cfg.database_path).unwrap());

    Some(LinkedBus {
        _hub_dir: hub_dir,
        _leaf_dir: leaf_dir,
        _hub_daemon: hub_daemon,
        _leaf_daemon: leaf_daemon,
        hub_conn,
        leaf_conn,
        hub_store,
        leaf_store,
        hub_service,
        leaf_bus_dir,
    })
}

fn append_report(store: &Store, key: &str, created_by: &str, title: &str, kind: TaskKind) -> i64 {
    let action = OutboxAction::Create(TaskCreateRequest {
        title: title.to_string(),
        source: "rmuxai".to_string(),
        kind,
        ..Default::default()
    });
    let json = serde_json::to_string(&action).unwrap();
    store
        .append_task_outbox(key, &json, created_by, &Time::now())
        .unwrap()
}

/// Core S0 barrier test: leaf queues entries BEFORE hub declares `serves/tasks`.
/// Once the hub starts serving `OP_TASKS` and declares `serves/tasks`, the
/// liveliness put wakes `OutboxWatcher` with zero sleeps, draining in seq order,
/// acking a refused entry without blocking later entries.
#[test]
fn outbox_drains_on_serves_tasks_liveliness_put_and_isolates_refusals() {
    let Some(bus) = start_linked_bus() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Start leaf OutboxWatcher BEFORE hub serves OP_TASKS or declares serves/tasks.
    let watcher = OutboxWatcher::start_leaf(
        bus.leaf_conn.clone(),
        "laptop-2".into(),
        Arc::clone(&bus.leaf_store),
        stderr_log(),
    )
    .unwrap();

    // Queue three entries while hub is absent:
    // 1. valid report create
    // 2. invalid (kind=task, refused by hub)
    // 3. valid report create (must NOT be blocked by #2)
    let k1 = new_outbox_idem_key("laptop-2");
    let k2 = new_outbox_idem_key("laptop-2");
    let k3 = new_outbox_idem_key("laptop-2");
    assert!(k1.starts_with("laptop-2-") && k1.len() == "laptop-2-".len() + 16);
    let seq1 = append_report(
        &bus.leaf_store,
        &k1,
        "lead@laptop-2",
        "first report",
        TaskKind::Report,
    );
    let seq2 = append_report(
        &bus.leaf_store,
        &k2,
        "lead@laptop-2",
        "bad task",
        TaskKind::Task,
    );
    let seq3 = append_report(
        &bus.leaf_store,
        &k3,
        "lead@laptop-2",
        "third report",
        TaskKind::Report,
    );
    assert!(seq1 < seq2 && seq2 < seq3);

    // Kick while hub is still unreachable -> entries remain pending.
    watcher.kick();
    assert!(watcher.wait_drain_passes(2, WAIT_TIMEOUT));
    assert_eq!(bus.leaf_store.list_pending_task_outbox().unwrap().len(), 3);

    // Now start serving OP_TASKS on the hub and declare `serves/tasks` — this
    // liveliness put is the sole wakeup barrier.
    let handler = Arc::new(new_rpc_handler(Arc::clone(&bus.hub_service)));
    let _hub_rpc = serve_rpc(&bus.hub_conn, "hub", handler, ALL_OPS).unwrap();
    let _serves = bus
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    bus.hub_conn.flush().unwrap();

    assert!(
        watcher.wait_applied(2, WAIT_TIMEOUT) && watcher.wait_refused(1, WAIT_TIMEOUT),
        "OutboxWatcher did not drain after serves/tasks liveliness put"
    );

    assert!(
        bus.leaf_store
            .list_pending_task_outbox()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        bus.leaf_store.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 0,
            refused: 1,
        }
    );

    // Hub holds the two applied reports in seq order (hub-t1 and hub-t2).
    let t1 = bus.hub_store.get_task_item("hub-t1").unwrap().unwrap();
    let t2 = bus.hub_store.get_task_item("hub-t2").unwrap().unwrap();
    assert_eq!(t1.title, "first report");
    assert_eq!(t1.origin_host, "laptop-2");
    assert_eq!(t2.title, "third report");

    // Refused entry is visible in `list_task_outbox_waiting_and_refused` with detail.
    let shown = bus
        .leaf_store
        .list_task_outbox_waiting_and_refused()
        .unwrap();
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].entry.seq, seq2);
    let ack = shown[0].ack.as_ref().unwrap();
    assert_eq!(ack.outcome, OUTBOX_ACK_REFUSED);
    assert!(ack.detail.contains("kind=report"), "{ack:?}");

    // Replaying k1 directly over OP_TASKS returns AlreadyApplied with hub-t1.
    let client = RpcClient::new(bus.leaf_conn.clone(), Duration::from_secs(5));
    let ctx = agent_bus::Context::background();
    let TaskReply::OutboxApplied(replay) = client
        .tasks(
            &ctx,
            "hub",
            &TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![OutboxEntry {
                    idem_key: k1,
                    created_by: "lead@laptop-2".into(),
                    created_at: BusTime::default(),
                    action: OutboxAction::Create(TaskCreateRequest {
                        title: "first report".into(),
                        kind: TaskKind::Report,
                        ..Default::default()
                    }),
                }],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(replay[0].outcome, OutboxOutcome::AlreadyApplied);
    assert_eq!(replay[0].item_id, "hub-t1");

    watcher.stop();
}

/// Transport failure (hub advertises `serves/tasks` but does not serve
/// `OP_TASKS`, yielding NoRespondersError) leaves all entries pending with
/// zero acks; once `OP_TASKS` is served and kicked over `control.sock`
/// (`outbox_appended`), they drain cleanly.
#[test]
fn outbox_transport_failure_leaves_pending_and_control_kick_wakes_drain() {
    let Some(bus) = start_linked_bus() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Declare `serves/tasks` WITHOUT serving OP_TASKS -> triggers NoRespondersError.
    let _serves = bus
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    bus.hub_conn.flush().unwrap();

    // Wait for `serves/tasks` liveliness to reach the leaf before starting watcher
    // so the watcher's start drain sees `hub` immediately.
    await_::until("leaf sees hub serves/tasks", || {
        let hosts = agent_bus::task_store_hosts(&bus.leaf_conn).unwrap_or_default();
        (format!("{hosts:?}"), hosts.iter().any(|h| h == "hub"))
    });

    let k1 = new_outbox_idem_key("laptop-2");
    append_report(
        &bus.leaf_store,
        &k1,
        "lead@laptop-2",
        "deferred report",
        TaskKind::Report,
    );

    let watcher = OutboxWatcher::start_leaf_with(
        bus.leaf_conn.clone(),
        "laptop-2".into(),
        Arc::clone(&bus.leaf_store),
        stderr_log(),
        Duration::from_secs(2),
        None,
    )
    .unwrap();

    assert!(
        watcher.wait_transport_errors(1, WAIT_TIMEOUT),
        "expected transport failure when hub does not serve OP_TASKS"
    );
    assert_eq!(
        bus.leaf_store.list_pending_task_outbox().unwrap().len(),
        1,
        "transport failure must leave entry pending with no ack"
    );
    assert_eq!(
        bus.leaf_store.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 1,
            refused: 0
        }
    );

    // Wire a real control.sock server on the leaf with `set_outbox_kick`.
    let leaf_handler = Arc::new(new_rpc_handler(Arc::clone(&bus.hub_service)));
    let leaf_rpc =
        Arc::new(serve_rpc::<&str>(&bus.leaf_conn, "laptop-2", leaf_handler, &[]).unwrap());
    let host_ver = Arc::new(agent_bus::HostVersionState::new());
    let funnel = agent_bus::HostVersionFunnel::start(
        &bus.leaf_conn,
        "laptop-2",
        Arc::clone(&host_ver),
        None,
    )
    .unwrap();
    let sock_path = bus.leaf_bus_dir.join("control.sock");
    let mut control = ControlServer::start_with_lock(
        &sock_path,
        None,
        ControlServerConfig {
            own_host: "laptop-2".into(),
            bus_dir: bus.leaf_bus_dir.clone(),
            default_termd_namespace: "agents".into(),
            stream_socket: String::new(),
            nc: bus.leaf_conn.clone(),
            rpc: leaf_rpc,
            host_ver,
            funnel_fanout: funnel.fanout(),
            store: Arc::clone(&bus.leaf_store),
            service: None,
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            sock_sndbuf: None,
        },
    )
    .unwrap();
    control.set_outbox_kick(watcher.kick_handle());

    // Now start serving OP_TASKS on the hub and send `outbox_appended` over
    // the leaf's control.sock!
    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&bus.hub_service)));
    let _hub_rpc = serve_rpc(&bus.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    bus.hub_conn.flush().unwrap();

    // Wait for hub's OP_TASKS queryable to propagate, then kick via control.sock.
    let probe_client = RpcClient::new(bus.leaf_conn.clone(), Duration::from_secs(2));
    await_::until("hub OP_TASKS queryable ready", || {
        match probe_client.tasks(
            &agent_bus::Context::background(),
            "hub",
            &TaskRequest::new(TaskAction::Info),
        ) {
            Ok(_) => ("ok".to_string(), true),
            Err(e) => (format!("{e:#}"), false),
        }
    });

    kick_local_outbox_dir(&bus.leaf_bus_dir);
    assert!(
        watcher.wait_applied(1, WAIT_TIMEOUT),
        "control.sock outbox_appended kick did not wake OutboxWatcher"
    );
    assert!(
        bus.leaf_store
            .list_pending_task_outbox()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        bus.hub_store
            .get_task_item("hub-t1")
            .unwrap()
            .unwrap()
            .title,
        "deferred report"
    );

    control.stop();
    funnel.stop();
    watcher.stop();
}

/// Drain at start: entries already queued when `OutboxWatcher::start_leaf`
/// starts against an already-live hub drain immediately with no extra event.
#[test]
fn outbox_drains_at_start_when_hub_already_live() {
    let Some(bus) = start_linked_bus() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let handler = Arc::new(new_rpc_handler(Arc::clone(&bus.hub_service)));
    let _hub_rpc = serve_rpc(&bus.hub_conn, "hub", handler, ALL_OPS).unwrap();
    let _serves = bus
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    bus.hub_conn.flush().unwrap();
    await_::until("leaf sees hub serves/tasks", || {
        let hosts = agent_bus::task_store_hosts(&bus.leaf_conn).unwrap_or_default();
        (format!("{hosts:?}"), hosts.iter().any(|h| h == "hub"))
    });

    let k = new_outbox_idem_key("laptop-2");
    append_report(
        &bus.leaf_store,
        &k,
        "lead@laptop-2",
        "boot drain",
        TaskKind::Report,
    );

    let watcher = OutboxWatcher::start_leaf(
        bus.leaf_conn.clone(),
        "laptop-2".into(),
        Arc::clone(&bus.leaf_store),
        stderr_log(),
    )
    .unwrap();
    assert!(watcher.wait_applied(1, WAIT_TIMEOUT));
    assert!(
        bus.leaf_store
            .list_pending_task_outbox()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        bus.hub_store
            .get_task_item("hub-t1")
            .unwrap()
            .unwrap()
            .title,
        "boot drain"
    );
    watcher.stop();
}

/// Hub local drain at start (OK amendment): valid entries apply locally, and
/// any invalid/corrupt entry is acked `refused` without stalling later entries
/// or holding `serves/tasks` back.
#[test]
fn hub_local_drain_acks_errors_refused_and_continues() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path());
    cfg.host = "hub".into();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let svc = Arc::new(AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::new(NoTerm),
        Arc::new(Registry::new()),
        "test-build",
    ));

    // Entry 1: malformed JSON
    let s1 = store
        .append_task_outbox(
            "hub-0000000000000001",
            "{not json",
            "lead@hub",
            &Time::now(),
        )
        .unwrap();
    // Entry 2: domain refusal (vote on missing report)
    let s2 = store
        .append_task_outbox(
            "hub-0000000000000002",
            &serde_json::to_string(&OutboxAction::Vote(TaskVoteRequest {
                id: "hub-t999".into(),
                ..Default::default()
            }))
            .unwrap(),
            "lead@hub",
            &Time::now(),
        )
        .unwrap();
    // Entry 3: valid report
    let s3 = append_report(
        &store,
        "hub-0000000000000003",
        "lead@hub",
        "survives",
        TaskKind::Report,
    );
    assert!(s1 < s2 && s2 < s3);

    OutboxWatcher::drain_local_at_start("hub", &svc, &stderr_log());

    assert!(store.list_pending_task_outbox().unwrap().is_empty());
    assert_eq!(
        store.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 0,
            refused: 2
        }
    );
    assert_eq!(
        store.get_task_item("hub-t1").unwrap().unwrap().title,
        "survives"
    );
}

/// Tests `queue_if_unreachable`, exact §5 CLI text and JSON output, `agent task
/// outbox [--json]`, and `agent fleet`'s `outbox:` line formatting.
#[test]
fn cli_queue_output_task_outbox_command_and_fleet_outbox_line() {
    let mut env = TestEnv::new();
    env.change_cfg(|c| c.host = "laptop-2".into());
    env.ctx.set_termd(Arc::new(NoTerm));

    let action = OutboxAction::Create(TaskCreateRequest {
        title: "unreachable report".into(),
        kind: TaskKind::Report,
        source: "rmuxai".into(),
        ..Default::default()
    });
    let err = anyhow::Error::new(StoreUnreachableError(
        "no host currently advertises serves/tasks".into(),
    ));
    let q = queue_if_unreachable(&env.ctx, &action, err).unwrap();
    assert!(q.queued);
    assert_eq!(q.outbox_seq, 1);
    assert!(q.idem_key.starts_with("laptop-2-"));
    assert_eq!(q.reason, "no host advertises serves/tasks");

    // Exact §5 text output.
    env.out.clear();
    print_queued(&env.ctx, &q, false).unwrap();
    let txt = env.take_out();
    assert_eq!(
        txt,
        format!(
            "Hub task store unreachable (no host advertises serves/tasks); queued as outbox #1 ({}).\nIt is sent when the hub is back: agent task outbox shows what is waiting.\n",
            q.idem_key
        )
    );

    // Exact §5 JSON output.
    print_queued(&env.ctx, &q, true).unwrap();
    let raw_json = env.take_out();
    let parsed: serde_json::Value = serde_json::from_str(&raw_json).unwrap();
    assert_eq!(parsed["queued"], true);
    assert_eq!(parsed["outbox_seq"], 1);
    assert_eq!(parsed["idem_key"], q.idem_key);
    assert_eq!(parsed["reason"], "no host advertises serves/tasks");

    // Non-unreachable domain errors are NOT queued.
    let domain_err = anyhow::anyhow!("report title cannot be empty");
    let res: Result<QueuedOutboxReply, _> = queue_if_unreachable(&env.ctx, &action, domain_err);
    assert!(res.is_err());

    // Add a refused entry and check `agent task outbox` text and JSON.
    let seq2 = append_report(
        env.store(),
        "laptop-2-deadbeef00000001",
        "lead@laptop-2",
        "bad",
        TaskKind::Task,
    );
    env.store()
        .ack_task_outbox(
            seq2,
            OUTBOX_ACK_REFUSED,
            "",
            "outbox create only accepts kind=report",
            &Time::now(),
        )
        .unwrap();
    // Add an applied entry -> must be hidden by `agent task outbox`.
    let seq3 = append_report(
        env.store(),
        "laptop-2-deadbeef00000002",
        "lead@laptop-2",
        "done",
        TaskKind::Report,
    );
    env.store()
        .ack_task_outbox(seq3, OUTBOX_ACK_APPLIED, "hub-t1", "", &Time::now())
        .unwrap();

    let (out, res) = env.run(&["task", "outbox"]);
    res.unwrap();
    assert!(
        out.contains("Local task outbox (1 waiting, 1 refused):"),
        "{out}"
    );
    assert!(out.contains("waiting"), "{out}");
    assert!(
        out.contains("refused: outbox create only accepts kind=report"),
        "{out}"
    );
    assert!(
        !out.contains("deadbeef00000002"),
        "applied entry must be omitted:\n{out}"
    );

    let (jout, res) = env.run(&["task", "outbox", "--json"]);
    res.unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_str(&jout).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["status"], "waiting");
    assert_eq!(rows[1]["status"], "refused");

    // `agent fleet` outbox rendering: only non-zero parts shown.
    assert_eq!(
        agent_fleet::fleet::format_outbox_line(0, 2),
        "outbox: 2 waiting"
    );
    assert_eq!(
        agent_fleet::fleet::format_outbox_line(1, 0),
        "outbox: 1 refused"
    );
    assert_eq!(
        agent_fleet::fleet::format_outbox_line(1, 2),
        "outbox: 1 refused, 2 waiting"
    );
    let view = FleetView {
        at: BusTime::default(),
        hosts: vec![FleetHost {
            host: "laptop-2".into(),
            reachable: true,
            outbox: Some(FleetOutbox {
                waiting: 2,
                refused: 1,
            }),
            ..Default::default()
        }],
    };
    let rendered = agent_fleet::fleet::render(&view);
    assert!(
        rendered.contains("  outbox: 1 refused, 2 waiting\n"),
        "{rendered}"
    );
}
