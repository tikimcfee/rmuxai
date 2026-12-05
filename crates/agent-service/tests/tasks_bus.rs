//! End-to-end bus tests wiring real `AgentService` + `new_rpc_handler` over
//! real linked `agent-busd` routers (hub <-> leaf):
//! - leaf -> hub `OP_TASKS` records the verified leaf host (`worker@leaf`),
//!   rewriting a forged `from` host (`worker@hub`);
//! - legacy-key `decide_answer` is refused by `AgentService::tasks` with its
//!   exact error message returned to the caller;
//! - real `AgentService::tasks` publishes `ChangedEvent { what: "tasks" | "decisions", id }`
//!   that crosses the hub <-> leaf link.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;

use agent_base::await_;
use agent_base::config::Config;
use agent_bus::{
    ALL_OPS, AnswerProof, BusEvent, CHANGED_DECISIONS, CHANGED_TASKS, ChangedEvent, Context,
    DaemonConfig, DecisionAnswerRequest, DecisionAskRequest, OP_TASKS, Publisher, RPCResponse,
    RpcClient, StatusEvent, TaskAction, TaskCreateRequest, TaskReply, TaskRequest, connect_local,
    init_identity, installed_busd, is_no_responders, serve_rpc, start_daemon, subject_alive,
    subject_rpc, subject_serves, subscribe_all_kinds, trust_peer,
};
use agent_service::{AgentService, EventPublisher, new_rpc_handler};
use agent_store::Store;
use agent_termd::{Ops, Session};

struct NoTerm;

impl Ops for NoTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn create_session_in(&self, _: &str, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn kill_session(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn respawn_pane(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn session_exists(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    fn list_sessions(&self) -> Result<Vec<Session>> {
        unreachable!()
    }
    fn send_keys(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn paste_text(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn capture(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        unreachable!()
    }
}

struct BusEventPublisher(Publisher);

impl EventPublisher for BusEventPublisher {
    fn publish_status(&self, ev: &StatusEvent) -> Result<()> {
        self.0.publish_status(ev)
    }

    fn publish_changed(&self, ev: &ChangedEvent) -> Result<()> {
        self.0.publish_changed(ev)
    }
}

const MAX_SOCKET_PATH: usize = 103;

fn bus_tempdir(prefix: &str) -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus/bus.sock");
    let len = sock.as_os_str().len();
    assert!(
        len <= MAX_SOCKET_PATH,
        "socket path {} is {len} bytes, over the {MAX_SOCKET_PATH}-byte sun_path limit",
        sock.display()
    );
    dir
}

#[test]
fn real_service_tasks_over_bus_vouches_host_refuses_legacy_and_publishes_changed() {
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };

    let hub_dir = bus_tempdir("stb-h-");
    let leaf_dir = bus_tempdir("stb-l-");
    let hub_bus_dir = hub_dir.path().join("bus");
    let leaf_bus_dir = leaf_dir.path().join("bus");
    std::fs::create_dir_all(&hub_bus_dir).unwrap();
    std::fs::create_dir_all(&leaf_bus_dir).unwrap();
    std::fs::set_permissions(&hub_bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&leaf_bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

    let hub_id = init_identity(&hub_bus_dir, "hub").unwrap();
    let leaf_id = init_identity(&leaf_bus_dir, "leaf").unwrap();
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
    let _leaf_daemon = start_daemon(DaemonConfig {
        dir: leaf_bus_dir.clone(),
        host: "leaf".into(),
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
    let leaf_conn = connect_local(&leaf_bus_dir, "leaf").unwrap();

    // Wire a real AgentService on the hub with a real bus EventPublisher.
    let db_path = hub_dir.path().join("rmuxai.db");
    let store = Arc::new(Store::open(&db_path).unwrap());
    let mut svc = AgentService::new(
        Config {
            host: "hub".into(),
            database_path: db_path.to_string_lossy().into_owned(),
            ..Default::default()
        },
        store,
        Arc::new(NoTerm),
        Arc::new(agent_backend::new_registry()),
        "",
    );
    let pub_dir: PathBuf = hub_bus_dir.clone();
    svc.set_event_publisher(Some(Box::new(BusEventPublisher(Publisher::new(Box::new(
        move || connect_local(&pub_dir, "hub"),
    ))))));
    let svc = Arc::new(svc);
    let handler = Arc::new(new_rpc_handler(Arc::clone(&svc)));
    let _hub_rpc = serve_rpc(&hub_conn, "hub", handler, ALL_OPS).unwrap();

    let mut serves_sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let _leaf_alive = leaf_conn.declare_alive(&subject_alive("leaf")).unwrap();
    let _hub_serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    leaf_conn.flush().unwrap();

    // Wait for `serves/tasks` to cross the link (event-driven, zero sleeps).
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/tasks never crossed to leaf");
        let msg = serves_sub.next_msg(rem).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_TASKS) {
            break;
        }
    }

    // Subscribe to all event kinds on the leaf and confirm `rmux/*/changed`
    // subscriber interest has crossed the TLS link to the hub before mutating.
    let mut events = subscribe_all_kinds(&leaf_conn, "*", "*").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        assert!(
            Instant::now() < deadline,
            "changed subscription interest never crossed to hub"
        );
        agent_bus::publish_changed(
            &hub_conn,
            &ChangedEvent {
                host: "hub".into(),
                what: "interest-probe".into(),
                id: String::new(),
                at: agent_bus::Time::now(),
            },
        )
        .unwrap();
        let _ = hub_conn.flush();
        if let Some(Ok(BusEvent::Changed(ev))) = events.next(Duration::from_millis(100)).unwrap()
            && ev.host == "hub"
            && ev.what == "interest-probe"
        {
            break;
        }
    }

    let client = RpcClient::new(leaf_conn.clone(), Duration::from_secs(5));
    let ctx = Context::background();

    // 1. Leaf -> hub create with forged `from: "worker@hub"` records `created_by == "worker@leaf"`.
    let create_req = TaskRequest::new(TaskAction::Create(TaskCreateRequest {
        title: "Real service cross-host task".into(),
        ..Default::default()
    }))
    .with_from("worker@hub");
    let mut reply = None;
    await_::until("real service OP_TASKS create", || {
        match client.call_tasks(&ctx, None, &create_req) {
            Ok(r) => {
                reply = Some(r);
                ("ok".to_string(), true)
            }
            Err(e) if is_no_responders(&e) => (format!("{e:#}"), false),
            Err(e) => panic!("unexpected create error: {e:#}"),
        }
    });
    let TaskReply::Item(item) = reply.unwrap() else {
        panic!("expected TaskReply::Item");
    };
    assert_eq!(item.id, "hub-t1");
    assert_eq!(item.created_by, "worker@leaf");

    // Verify `ChangedEvent { host: "hub", what: "tasks", id: "hub-t1" }` crosses to leaf.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "ChangedEvent(tasks, hub-t1) never arrived");
        if let Some(Ok(BusEvent::Changed(ev))) = events.next(rem).unwrap()
            && ev.host == "hub"
            && ev.what == CHANGED_TASKS
            && ev.id == item.id
        {
            break;
        }
    }

    // 2. Ask a decision from leaf, verify `ChangedEvent(decisions, hub-d1)` crosses.
    let ask_req = TaskRequest::new(TaskAction::DecideAsk(DecisionAskRequest {
        item_id: item.id.clone(),
        question: "Proceed with rollout?".into(),
        ..Default::default()
    }))
    .with_from("lead@forged");
    let TaskReply::Decision(dec) = client.call_tasks(&ctx, None, &ask_req).unwrap() else {
        panic!("expected TaskReply::Decision");
    };
    assert_eq!(dec.asked_by, "lead@leaf");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "ChangedEvent(decisions) never arrived");
        if let Some(Ok(BusEvent::Changed(ev))) = events.next(rem).unwrap()
            && ev.host == "hub"
            && ev.what == CHANGED_DECISIONS
            && ev.id == dec.id
        {
            break;
        }
    }

    // 3. Legacy-key `decide_answer` on `rmux/hub/rpc/tasks` is refused by real
    // AgentService::tasks and returns its error message to the caller.
    let legacy_answer = TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
        id: dec.id.clone(),
        answer_verbatim: "Spoofed legacy approval".into(),
        ..Default::default()
    }))
    .with_proof(AnswerProof::Person);
    let raw = leaf_conn
        .request(
            &subject_rpc("hub", OP_TASKS),
            serde_json::to_vec(&legacy_answer).unwrap(),
            Duration::from_secs(5),
        )
        .expect("legacy-key request gets RPCResponse");
    let resp: RPCResponse = serde_json::from_slice(&raw.data).unwrap();
    assert!(
        resp.error.contains("unverified legacy caller") && resp.error.contains(&dec.id),
        "expected service legacy refusal, got {resp:?}"
    );
}
