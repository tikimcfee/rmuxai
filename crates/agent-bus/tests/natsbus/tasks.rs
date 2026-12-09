//! Fleet task & decision bus op (`OP_TASKS`), store-role discovery (`serves/tasks`),
//! verified caller rewriting, legacy-key refusal, prefix routing (`info`/`where`),
//! and `ChangedEvent` (`tasks`/`decisions` with `id`) across real `agent-busd` links.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_bus::{
    ALL_OPS, AnswerProof, BusEvent, CHANGED_DECISIONS, CHANGED_TASKS, Caller, ChangedEvent,
    Context, DecisionAnswerRequest, Handler, OP_LIST, OP_TASKS, RPCResponse, RpcClient, TaskAction,
    TaskCreateRequest, TaskDecisionFloors, TaskItem, TaskReply, TaskRequest, TaskState,
    TaskStoreInfo, TaskWhereReply, is_no_responders, publish_changed, serve_rpc, subject_alive,
    subject_rpc, subject_serves, subscribe_all_kinds, task_store_hosts,
};

use crate::common::{BusHost, linked_pair, require_busd, settle_link, wait_interest, wait_linked};

/// Minimal `Handler` implementing `tasks` and recording each `(caller, request)` it saw.
struct TasksFakeHandler {
    store_host: String,
    prefixes: Vec<String>,
    known_ids: Vec<String>,
    seen: Mutex<Vec<(Option<Caller>, TaskRequest)>>,
}

impl TasksFakeHandler {
    fn new(store_host: &str, prefixes: &[&str], known_ids: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            store_host: store_host.to_string(),
            prefixes: prefixes.iter().map(|s| (*s).to_string()).collect(),
            known_ids: known_ids.iter().map(|s| (*s).to_string()).collect(),
            seen: Mutex::new(Vec::new()),
        })
    }

    fn take_seen(&self) -> Vec<(Option<Caller>, TaskRequest)> {
        std::mem::take(&mut *self.seen.lock().unwrap())
    }
}

impl Handler for TasksFakeHandler {
    fn list(
        &self,
        _: &Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        Ok(Default::default())
    }
    fn status(
        &self,
        _: &Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        Ok(Default::default())
    }
    fn capture(
        &self,
        _: &Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        Ok(Default::default())
    }
    fn send(
        &self,
        _: &Context,
        _: agent_bus::SendRequest,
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
        Ok(Default::default())
    }
    fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        Ok(())
    }
    fn spawn(
        &self,
        _: &Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        Ok(Default::default())
    }
    fn friction(
        &self,
        _: &Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        Ok(Default::default())
    }
    fn logs(
        &self,
        _: &Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        Ok(Default::default())
    }
    fn resume(
        &self,
        _: &Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        Ok(Default::default())
    }

    fn tasks(&self, ctx: &Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
        let caller = ctx.caller().cloned();
        self.seen
            .lock()
            .unwrap()
            .push((caller.clone(), req.clone()));
        match req.action {
            TaskAction::Info => Ok(TaskReply::Info(TaskStoreInfo {
                store_host: self.store_host.clone(),
                schema_version: 1,
                prefixes: self.prefixes.clone(),
                floors: TaskDecisionFloors::default(),
            })),
            TaskAction::Where { id } => {
                let found = self.known_ids.iter().any(|k| k == &id);
                Ok(TaskReply::Where(TaskWhereReply {
                    id,
                    found,
                    store_host: if found {
                        self.store_host.clone()
                    } else {
                        String::new()
                    },
                    kind: if found { "task".into() } else { String::new() },
                }))
            }
            TaskAction::Create(c) => {
                let host = caller
                    .as_ref()
                    .and_then(|c| c.host.as_deref())
                    .unwrap_or("unverified");
                Ok(TaskReply::Item(TaskItem {
                    id: format!("{}-t1", self.store_host),
                    title: c.title,
                    state: TaskState::Open,
                    created_by: if req.from.is_empty() {
                        format!("person@{host}")
                    } else {
                        req.from
                    },
                    version: 1,
                    ..Default::default()
                }))
            }
            TaskAction::DecideAnswer(ans) => {
                if caller.as_ref().and_then(|c| c.host.as_deref()).is_none() {
                    anyhow::bail!(
                        "cannot answer decision {} from an unverified legacy caller",
                        ans.id
                    );
                }
                anyhow::bail!("unexpected test answer")
            }
            other => anyhow::bail!("unsupported fake task action: {other:?}"),
        }
    }
}

/// Waits for a liveliness event on `sub` matching `(want_key, want_delete)` without sleeping.
fn wait_alive_event(sub: &mut agent_bus::Subscription, want_key: &str, want_delete: bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for liveliness {} (delete={want_delete})",
            want_key
        );
        let msg = sub
            .next_msg(remaining)
            .unwrap_or_else(|e| panic!("waiting for {want_key}: {e:#}"));
        if msg.subject == want_key && msg.is_delete() == want_delete {
            return;
        }
    }
}

/// Leaf -> hub `OP_TASKS` works with verified caller = `"leaf"`, forged `from` host is
/// rewritten to `"leaf"`, legacy-key `decide_answer` returns the service's refusal, and
/// a leaf without the role yields `NoRespondersError` naming `bus/settings.json` and
/// `agent bus restart --remote-ops ...`.
#[test]
fn test_tasks_leaf_to_hub_vouch_legacy_refusal_and_no_role_no_responders() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);

    // Hub serves ALL_OPS (including OP_TASKS); leaf serves everything EXCEPT OP_TASKS.
    let hub_handler = TasksFakeHandler::new("hub", &["hub"], &["hub-t1"]);
    let leaf_handler = TasksFakeHandler::new("leaf", &["leaf"], &[]);
    let hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler.clone(), ALL_OPS).unwrap();
    let leaf_ops: Vec<&str> = ALL_OPS
        .iter()
        .copied()
        .filter(|&op| op != OP_TASKS)
        .collect();
    let _leaf_rpc = serve_rpc(&pair.leaf_conn, "leaf", leaf_handler, &leaf_ops).unwrap();

    // Watch `serves/tasks` from the leaf before the hub declares it (zero sleeps).
    let mut serves_sub = pair
        .leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let hub_serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    pair.hub_conn.flush().unwrap();
    wait_alive_event(&mut serves_sub, &subject_serves("hub", OP_TASKS), false);

    let leaf_client = RpcClient::new(pair.leaf_conn.clone(), Duration::from_secs(5));
    let ctx = Context::background();

    // 1. Discovery finds only the hub.
    assert_eq!(task_store_hosts(&pair.leaf_conn).unwrap(), vec!["hub"]);

    // 2. Leaf -> hub call with forged `from: "worker@hub"` sees Caller::verified("leaf")
    // and rewrites `from` to `"worker@leaf"`.
    let req = TaskRequest::new(TaskAction::Create(TaskCreateRequest {
        title: "Cross-host task".into(),
        ..Default::default()
    }))
    .with_from("worker@hub");
    let mut reply = None;
    await_::until("leaf -> hub OP_TASKS create", || {
        match leaf_client.call_tasks(&ctx, None, &req) {
            Ok(r) => {
                reply = Some(r);
                ("ok".to_string(), true)
            }
            Err(e) if is_no_responders(&e) => (format!("{e:#}"), false),
            Err(e) => panic!("unexpected OP_TASKS error: {e:#}"),
        }
    });
    let TaskReply::Item(item) = reply.unwrap() else {
        panic!("expected TaskReply::Item");
    };
    assert_eq!(item.id, "hub-t1");
    assert_eq!(item.created_by, "worker@leaf");
    let seen = hub_handler.take_seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, Some(Caller::verified("leaf")));
    assert_eq!(seen[0].1.from, "worker@leaf");

    // 3. Legacy-key `decide_answer` (directly on `rmux/hub/rpc/tasks`) delivers
    // Caller::unverified() and returns the service's refusal error text verbatim.
    let legacy_req = TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
        id: "hub-d1".into(),
        answer_verbatim: "Approved".into(),
        ..Default::default()
    }))
    .with_proof(AnswerProof::Person);
    let raw_msg = pair
        .leaf_conn
        .request(
            &subject_rpc("hub", OP_TASKS),
            serde_json::to_vec(&legacy_req).unwrap(),
            Duration::from_secs(5),
        )
        .expect("legacy-key request should receive RPCResponse");
    let rpc_resp: RPCResponse = serde_json::from_slice(&raw_msg.data).unwrap();
    assert!(
        rpc_resp
            .error
            .contains("cannot answer decision hub-d1 from an unverified legacy caller"),
        "expected legacy refusal in RPCResponse, got {rpc_resp:?}"
    );
    let seen = hub_handler.take_seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, Some(Caller::unverified()));

    // 4. Leaf without the task-store role gives NoRespondersError (not an error reply),
    // naming `bus/settings.json` and `agent bus restart --remote-ops ...`.
    let hub_client = RpcClient::new(pair.hub_conn.clone(), Duration::from_secs(5));
    let err = hub_client
        .call_tasks(&ctx, Some("leaf"), &TaskRequest::new(TaskAction::Info))
        .unwrap_err();
    assert!(
        is_no_responders(&err),
        "leaf without role must return NoRespondersError, got: {err:#}"
    );
    let msg = format!("{err:#}");
    assert!(
        msg.contains("bus/settings.json") && msg.contains("agent bus restart --remote-ops"),
        "expected actionable hint in error: {msg}"
    );

    // 5. Dropping the store's serves/tasks token (and stopping its bus) drops it across the link.
    drop(hub_serves);
    drop(hub_rpc);
    wait_alive_event(&mut serves_sub, &subject_serves("hub", OP_TASKS), true);
    assert!(task_store_hosts(&pair.leaf_conn).unwrap().is_empty());

    // Calling call_tasks(None, ...) with zero stores fails clearly.
    let err = leaf_client
        .call_tasks(&ctx, None, &TaskRequest::new(TaskAction::Info))
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("no host currently advertises serves/tasks"),
        "{err:#}"
    );
}

/// Stopping the store host's router drops `serves/tasks` on a linked leaf.
#[test]
fn test_serves_tasks_drops_when_bus_stops() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);

    let mut serves_sub = pair
        .leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _token = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    pair.hub_conn.flush().unwrap();
    wait_alive_event(&mut serves_sub, &subject_serves("hub", OP_TASKS), false);
    assert_eq!(task_store_hosts(&pair.leaf_conn).unwrap(), vec!["hub"]);

    // Shut down the hub's bus completely (leaving _token held until shutdown cuts the link).
    pair.hub_daemon.shutdown();
    wait_alive_event(&mut serves_sub, &subject_serves("hub", OP_TASKS), true);
    assert!(task_store_hosts(&pair.leaf_conn).unwrap().is_empty());
}

/// `ChangedEvent` with `what = tasks` and `what = decisions` crosses the link with its `id`.
#[test]
fn test_changed_tasks_and_decisions_cross_link_with_id() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);

    let _leaf_alive = pair
        .leaf_conn
        .declare_alive(&subject_alive("leaf"))
        .unwrap();
    let _hub_alive = pair.hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    pair.leaf_conn.flush().unwrap();
    pair.hub_conn.flush().unwrap();

    let mut sub = subscribe_all_kinds(&pair.leaf_conn, "*", "*").unwrap();
    // Wait until the `rmux/*/changed` subscriber interest has actually crossed
    // the TLS link to the hub router (local liveliness cache can answer before
    // pub/sub interest finishes propagating).
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for changed subscription interest to reach hub"
        );
        let probe = ChangedEvent {
            host: "hub".into(),
            what: "interest-probe".into(),
            id: String::new(),
            at: agent_bus::time_now(),
        };
        publish_changed(&pair.hub_conn, &probe).unwrap();
        let _ = pair.hub_conn.flush();
        if let Some(Ok(BusEvent::Changed(ev))) = sub.next(Duration::from_millis(100)).unwrap()
            && ev.host == "hub"
            && ev.what == "interest-probe"
        {
            break;
        }
    }

    let at = agent_bus::time_now();
    let task_ev = ChangedEvent {
        host: "hub".into(),
        what: CHANGED_TASKS.into(),
        id: "hub-t42".into(),
        at,
    };
    let dec_ev = ChangedEvent {
        host: "hub".into(),
        what: CHANGED_DECISIONS.into(),
        id: "hub-d7".into(),
        at,
    };
    publish_changed(&pair.hub_conn, &task_ev).unwrap();
    publish_changed(&pair.hub_conn, &dec_ev).unwrap();
    pair.hub_conn.flush().unwrap();

    let mut got_task = false;
    let mut got_dec = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !(got_task && got_dec) {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(
            !rem.is_zero(),
            "timed out waiting for changed events (got_task={got_task}, got_dec={got_dec})"
        );
        if let Some(Ok(BusEvent::Changed(ev))) = sub.next(rem).unwrap() {
            if ev == task_ev {
                got_task = true;
            } else if ev == dec_ev {
                got_dec = true;
            }
        }
    }
}

/// Multiple active stores: `call_tasks(None, ...)` refuses ambiguity, and
/// `resolve_task_store_for_id` routes by `info.prefixes` and falls back to `where`.
#[test]
fn test_multi_store_ambiguity_and_prefix_where_routing() {
    let Some(_) = require_busd() else {
        return;
    };
    let hub = BusHost::new("hub");
    let store2 = BusHost::new("store2");
    let leaf = BusHost::new("leaf");
    hub.trust(store2.id.public_bundle(""));
    hub.trust(leaf.id.public_bundle(""));
    let hub_d = hub.start("127.0.0.1:-1", None);
    let url = format!("tls://{}", hub_d.leaf_addr());
    store2.trust(hub.id.public_bundle(&url));
    leaf.trust(hub.id.public_bundle(&url));
    let _store2_d = store2.start("", None);
    let _leaf_d = leaf.start("", None);
    wait_linked(&hub_d, 2);

    let hub_conn = hub.connect();
    let store2_conn = store2.connect();
    let leaf_conn = leaf.connect();
    wait_interest(&hub_conn, &store2_conn, "store2");
    wait_interest(&store2_conn, &hub_conn, "hub");
    settle_link(&hub_conn, &leaf_conn);

    // hub holds prefix "hub" + moved prefix "old-hub"; store2 holds "store2" + moved "shared".
    let h1 = TasksFakeHandler::new("hub", &["hub", "old-hub", "shared"], &["shared-t1"]);
    let h2 = TasksFakeHandler::new("store2", &["store2", "shared"], &["shared-t2", "mystery"]);
    let _rpc1 = serve_rpc(&hub_conn, "hub", h1, &[OP_LIST, OP_TASKS]).unwrap();
    let _rpc2 = serve_rpc(&store2_conn, "store2", h2, &[OP_LIST, OP_TASKS]).unwrap();

    let mut sub = leaf_conn
        .follow_alive(&subject_serves("*", OP_TASKS))
        .unwrap();
    let _t1 = hub_conn
        .declare_alive(&subject_serves("hub", OP_TASKS))
        .unwrap();
    let _t2 = store2_conn
        .declare_alive(&subject_serves("store2", OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();
    store2_conn.flush().unwrap();

    let mut saw_hub = false;
    let mut saw_store2 = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !(saw_hub && saw_store2) {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "timed out waiting for both stores");
        let msg = sub.next_msg(rem).unwrap();
        if !msg.is_delete() {
            if msg.subject == subject_serves("hub", OP_TASKS) {
                saw_hub = true;
            } else if msg.subject == subject_serves("store2", OP_TASKS) {
                saw_store2 = true;
            }
        }
    }

    let client = RpcClient::new(leaf_conn.clone(), Duration::from_secs(5));
    let ctx = Context::background();
    assert_eq!(task_store_hosts(&leaf_conn).unwrap(), vec!["hub", "store2"]);

    // Wait until both stores answer `info` across the link.
    for h in ["hub", "store2"] {
        await_::until(&format!("info on {h}"), || {
            match client.task_store_info(&ctx, h) {
                Ok(_) => ("ok".to_string(), true),
                Err(e) if is_no_responders(&e) => (format!("{e:#}"), false),
                Err(e) => panic!("unexpected info error on {h}: {e:#}"),
            }
        });
    }

    // Unnamed call_tasks refuses ambiguity and lists both stores.
    let err = client
        .call_tasks(&ctx, None, &TaskRequest::new(TaskAction::Info))
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("more than one host") && msg.contains("hub") && msg.contains("store2"),
        "{msg}"
    );

    // Prefix lookup via `info`: old-hub-t5 -> hub, store2-d3 -> store2.
    assert_eq!(
        client
            .resolve_task_store_for_id(&ctx, "old-hub-t5", None)
            .unwrap(),
        "hub"
    );
    assert_eq!(
        client
            .resolve_task_store_for_id(&ctx, "store2-d3", None)
            .unwrap(),
        "store2"
    );

    // Ambiguous prefix ("shared" on both stores) falls back to `where`.
    assert_eq!(
        client
            .resolve_task_store_for_id(&ctx, "shared-t1", None)
            .unwrap(),
        "hub"
    );
    assert_eq!(
        client
            .resolve_task_store_for_id(&ctx, "shared-t2", None)
            .unwrap(),
        "store2"
    );

    // Non-standard ID falls back to `where` across all stores.
    assert_eq!(
        client
            .resolve_task_store_for_id(&ctx, "mystery", None)
            .unwrap(),
        "store2"
    );

    // Unknown ID errors clearly.
    assert!(
        client
            .resolve_task_store_for_id(&ctx, "ghost-t99", None)
            .is_err()
    );
}
