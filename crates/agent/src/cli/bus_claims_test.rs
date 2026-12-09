//! End-to-end tests for `ClaimWatcher` and `AgentChangeEvent.reason` (`docs/TASKS.md`, §6).
//!
//! Runs against real `agent-busd` (`TestBus`, `TestNet`, and `serve_bus`) with zero
//! sleeps: every test synchronizes strictly on bus events (`ChangedEvent`, lifecycle
//! events) or the watcher's condition-variable counters.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_backend::{END_CLOSED, END_FINISHED, END_GONE, END_PARENT, END_QUIT, END_REPLACED};
use agent_bus::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REASON_REPLACED,
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, CHANGED_TASKS,
    DEFAULT_REMOTE_OPS, NoRespondersError, OP_LIST, OP_STATUS, RemoteError, RpcServer, StatusEvent,
    Subscription, TaskAction, TaskClaimRequest, TaskCreateRequest, TaskDetail, TaskItem,
    TaskLandCheck, TaskNoteKind, TaskRefInput, TaskReply, TaskRequest, TaskState,
    TaskUpdateRequest, TimeoutError, decode_agent_change, decode_changed_event,
    publish_agent_change, publish_status, serve_rpc, subject_alive, subject_changed,
    subject_lifecycle,
};
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, AgentNotFoundError, AgentService, Context as SvcCtx,
    SpawnOptions, StatusReport, TaskCaller, new_rpc_handler,
};
use agent_store::{Agent, Time as StoreTime};
use agent_termd::{Ops, Session};

use super::{ClaimWatcher, WATCHER_CALLER, is_local_agent_not_found, is_remote_agent_not_found};
use crate::cli::bus::{BusRunArgs, BusStop, query_bus, serve_bus};
use crate::cli::testenv::{TestBus, TestEnv, TestNet, busd_binary, wait_reachable};

/// In-memory terminal ops so `AgentService::spawn`, `cleanup`, `resume`, and
/// `status_info` run end-to-end without needing a live `g3d-termd` daemon.
#[derive(Default)]
struct FakeTerm {
    sessions: Mutex<HashSet<String>>,
}

impl FakeTerm {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn add(&self, name: &str) {
        self.sessions.lock().unwrap().insert(name.to_string());
    }
}

impl Ops for FakeTerm {
    fn create_session(&self, name: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string());
        Ok(())
    }
    fn create_session_in(
        &self,
        name: &str,
        _: &str,
        _: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string());
        Ok(())
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().remove(name);
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        Ok(self.sessions.lock().unwrap().contains(name))
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .map(|n| Session {
                name: n.clone(),
                ..Default::default()
            })
            .collect())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

/// A test host wired to a `TestBus` and `FakeTerm`.
struct ClaimHost {
    env: TestEnv,
    term: Arc<FakeTerm>,
    host: String,
    _rpc: Option<RpcServer>,
}

impl ClaimHost {
    fn on_bus(bus: &TestBus, serve: bool) -> Self {
        let mut env = TestEnv::new();
        let term = FakeTerm::new();
        env.ctx.set_termd(Arc::clone(&term) as Arc<dyn Ops>);
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        env.change_cfg(|c| {
            c.host = bus.host.clone();
            c.backend = "shell".into();
        });
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        let rpc = if serve {
            let handler = Arc::new(new_rpc_handler(Arc::clone(env.service())));
            Some(
                serve_rpc(&bus.conn, &bus.host, handler, DEFAULT_REMOTE_OPS)
                    .expect("serving test host RPCs"),
            )
        } else {
            None
        };
        Self {
            env,
            term,
            host: bus.host.clone(),
            _rpc: rpc,
        }
    }

    fn svc(&self) -> &Arc<AgentService> {
        self.env.service()
    }

    /// Creates a live agent record (and fake session) in this host's store with
    /// an initial `idle` status report so `status_info` resolves cleanly.
    fn add_agent(&self, name: &str) {
        let session = format!("rpc-cli-{name}");
        self.term.add(&session);
        self.env
            .store()
            .create_agent(&Agent {
                name: name.to_string(),
                session_name: session,
                backend: "shell".to_string(),
                created_at: StoreTime::now(),
                ..Default::default()
            })
            .expect("creating agent");
        self.svc()
            .report(
                name,
                StatusReport {
                    status: AGENT_STATUS_IDLE,
                    event: "Stop".into(),
                    ..Default::default()
                },
            )
            .expect("reporting initial idle");
    }

    /// Creates an open task in this host's task store.
    fn create_task(&self, title: &str) -> TaskItem {
        let caller = TaskCaller::local(&self.host, "lead", None);
        let reply = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                    title: title.to_string(),
                    ..Default::default()
                })),
            )
            .expect("creating task");
        match reply {
            TaskReply::Item(it) => it,
            other => panic!("unexpected create reply: {other:?}"),
        }
    }

    /// Claims `id` as `agent@owner_host` directly (self-claimed: `assigned_by = ""`).
    fn claim_self(&self, id: &str, agent: &str, owner_host: &str) -> TaskItem {
        let caller = TaskCaller {
            verified_host: Some(owner_host.to_string()),
            agent: agent.to_string(),
            proof: None,
        };
        let reply = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                    id: id.to_string(),
                    ..Default::default()
                })),
            )
            .expect("claiming task");
        match reply {
            TaskReply::Item(it) => it,
            other => panic!("unexpected claim reply: {other:?}"),
        }
    }

    /// Assigns and claims `id` via `--as <agent@owner_host>` as `lead@<this host>`
    /// (records `assigned_by = "lead@<this host>"`).
    fn claim_as(&self, id: &str, owner: &str) -> TaskItem {
        let caller = TaskCaller::local(&self.host, "lead", None);
        let reply = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                    id: id.to_string(),
                    as_owner: owner.to_string(),
                    ..Default::default()
                })),
            )
            .expect("claiming task --as");
        match reply {
            TaskReply::Item(it) => it,
            other => panic!("unexpected claim reply: {other:?}"),
        }
    }

    /// Returns full detail (item + notes timeline) for `id`.
    fn show_task(&self, id: &str) -> TaskDetail {
        let caller = TaskCaller::local(&self.host, "lead", None);
        let reply = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Show { id: id.into() }),
            )
            .expect("showing task");
        match reply {
            TaskReply::Detail(d) => d,
            other => panic!("unexpected show reply: {other:?}"),
        }
    }
}

fn vec_log() -> (super::Log, Arc<Mutex<Vec<String>>>) {
    let lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let out = Arc::clone(&lines);
    let log: super::Log = Arc::new(move |line: &str| {
        out.lock().unwrap().push(line.to_string());
    });
    (log, lines)
}

/// Waits on `sub` (subscribed to `subject_changed`) for `ChangedEvent { what: "tasks", id }`.
/// Waits until `done()` holds for task `want_id`, checking it now and again on
/// each `Changed(tasks, id = want_id)` event. An earlier change to the same task
/// (its claim's own event, delivered late) can arrive first, so one event alone
/// doesn't mean the change the caller waits for has happened.
fn wait_task_changed(
    sub: &mut Subscription,
    want_id: &str,
    timeout: Duration,
    done: impl Fn() -> bool,
) {
    if done() {
        return;
    }
    let deadline = Instant::now() + timeout;
    loop {
        let rem = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_else(|| panic!("timed out waiting for Changed(tasks, id={want_id})"));
        let msg = sub
            .next_msg(rem)
            .unwrap_or_else(|e| panic!("waiting for Changed(tasks, id={want_id}): {e:#}"));
        if let Ok(ev) = decode_changed_event(&msg)
            && ev.what == CHANGED_TASKS
            && ev.id == want_id
            && done()
        {
            return;
        }
    }
}

/// Real `AgentService` operations emit the right `AgentChangeEvent.reason`:
/// - `spawn` emits `spawned` with empty reason (omitted on wire);
/// - failed-spawn rollback emits `removed` with `reason = "failed_spawn"`;
/// - `cleanup` emits `removed` with `reason = "cleanup"`;
/// - `publish_run_replaced` (resume/revive) emits `removed` with `reason = "replaced"`
///   followed by `spawned` with empty reason.
#[test]
fn agent_change_reasons_from_service_operations() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    let mut sub = bus
        .conn
        .subscribe(&subject_lifecycle("hub", "*"))
        .expect("subscribe lifecycle");
    bus.conn.flush().unwrap();

    // 1. Real cleanup emits `removed` with `reason = "cleanup"`, `namespace`, and `session`.
    host.add_agent("clean-me");
    let expected_ns = host.svc().agent_namespace().to_string();
    assert!(!expected_ns.is_empty());
    let stored = host.env.store().get_agent("clean-me").unwrap().unwrap();
    let info = host.svc().agent_info(&stored);
    assert_eq!(info.namespace, expected_ns);
    assert_eq!(info.session, stored.session_name);
    host.svc().cleanup("clean-me").expect("cleanup");
    host.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let msg = sub.next_msg(Duration::from_secs(5)).expect("cleanup event");
    let ev = decode_agent_change(&msg).unwrap();
    assert_eq!(ev.agent, "clean-me");
    assert_eq!(ev.change, AGENT_CHANGE_REMOVED);
    assert_eq!(ev.reason, AGENT_CHANGE_REASON_CLEANUP);
    assert_eq!(ev.namespace, expected_ns);
    assert_eq!(ev.session, stored.session_name);

    // 2. Real failed-spawn rollback emits `spawned` (no reason on wire) then
    //    `removed` with `reason = "failed_spawn"`.
    // Setting `agent_binary` to a path without Claude hooks makes `claude`
    // fail inside `launch_command` right after `store_agent`, running `abort`.
    let mut fail_env = TestEnv::new();
    let fail_term = FakeTerm::new();
    fail_env.change_cfg(|c| {
        c.host = "hub".into();
        c.agent_binary = "/nonexistent/agent-bin-for-failed-spawn".into();
    });
    fail_env
        .ctx
        .set_termd(Arc::clone(&fail_term) as Arc<dyn Ops>);
    let (dir, hname) = (bus.dir.path().to_path_buf(), bus.host.clone());
    fail_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&dir, &hname));
    let err = fail_env
        .service()
        .spawn(
            &SvcCtx::background(),
            SpawnOptions {
                name: "boom".into(),
                backend: "claude".into(),
                cwd: fail_env.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            },
        )
        .expect_err("spawn must fail without Claude hooks installed");
    assert!(
        format!("{err:#}").contains("hooks"),
        "expected hooks check failure, got: {err:#}"
    );
    fail_env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let first = sub.next_msg(Duration::from_secs(5)).expect("spawned event");
    let raw_first: serde_json::Value = serde_json::from_slice(&first.data).unwrap();
    assert!(
        raw_first.get("reason").is_none(),
        "empty reason must be omitted on wire: {raw_first}"
    );
    let ev_first = decode_agent_change(&first).unwrap();
    let fail_ns = fail_env.service().agent_namespace().to_string();
    let fail_sess = fail_env.ctx.cfg().session_name("boom");
    assert_eq!(
        (
            ev_first.agent.as_str(),
            ev_first.change.as_str(),
            ev_first.reason.as_str(),
            ev_first.namespace.as_str(),
            ev_first.session.as_str(),
        ),
        (
            "boom",
            AGENT_CHANGE_SPAWNED,
            "",
            fail_ns.as_str(),
            fail_sess.as_str()
        )
    );
    let second = sub
        .next_msg(Duration::from_secs(5))
        .expect("failed_spawn event");
    let ev_second = decode_agent_change(&second).unwrap();
    assert_eq!(
        (
            ev_second.agent.as_str(),
            ev_second.change.as_str(),
            ev_second.reason.as_str(),
            ev_second.namespace.as_str(),
            ev_second.session.as_str(),
        ),
        (
            "boom",
            AGENT_CHANGE_REMOVED,
            AGENT_CHANGE_REASON_FAILED_SPAWN,
            fail_ns.as_str(),
            fail_sess.as_str(),
        )
    );

    // 3. Real `resume` (`publish_run_replaced`) emits `removed` with
    //    `reason = "replaced"` followed by `spawned` with empty reason.
    // Use `agy` backend (no global hooks required) with a recorded session id.
    host.term.add("rpc-cli-resumable");
    host.env
        .store()
        .create_agent(&Agent {
            name: "resumable".into(),
            session_name: "rpc-cli-resumable".into(),
            backend: "agy".into(),
            cwd: host.env.dir.path().to_string_lossy().into_owned(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    host.svc()
        .report(
            "resumable",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_QUIT,
                event: "SessionEnd".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let _ = host.svc().resume(
        &SvcCtx::background(),
        agent_service::ResumeOptions {
            name: "resumable".into(),
            session_id: "conv-1234".into(),
            cwd: host.env.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        },
    );
    host.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let r1 = sub
        .next_msg(Duration::from_secs(5))
        .expect("replaced removed");
    let ev_r1 = decode_agent_change(&r1).unwrap();
    assert_eq!(
        (
            ev_r1.agent.as_str(),
            ev_r1.change.as_str(),
            ev_r1.reason.as_str(),
            ev_r1.namespace.as_str(),
            ev_r1.session.as_str(),
        ),
        (
            "resumable",
            AGENT_CHANGE_REMOVED,
            AGENT_CHANGE_REASON_REPLACED,
            expected_ns.as_str(),
            "rpc-cli-resumable",
        )
    );
    let r2 = sub
        .next_msg(Duration::from_secs(5))
        .expect("replaced spawned");
    let raw_r2: serde_json::Value = serde_json::from_slice(&r2.data).unwrap();
    assert!(
        raw_r2.get("reason").is_none(),
        "spawned must omit reason: {raw_r2}"
    );
    let ev_r2 = decode_agent_change(&r2).unwrap();
    assert_eq!(
        (
            ev_r2.agent.as_str(),
            ev_r2.change.as_str(),
            ev_r2.reason.as_str(),
            ev_r2.namespace.as_str(),
            ev_r2.session.as_str(),
        ),
        (
            "resumable",
            AGENT_CHANGE_SPAWNED,
            "",
            expected_ns.as_str(),
            "rpc-cli-resumable",
        )
    );
}

/// Section 6 release cases: `cleanup`, `failed_spawn`, and `ended (parent)` each
/// confirm via status and release an `in_progress` claim, leaving a release note
/// authored by `claim-watcher@<store_host>` naming the event and confirmation.
#[test]
fn cleanup_failed_spawn_and_parent_confirm_and_release_with_note() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("w-cleanup");
    host.add_agent("w-failed");
    host.add_agent("w-parent");

    let t_cleanup = host.create_task("cleanup release");
    let t_failed = host.create_task("failed_spawn release");
    let t_parent = host.create_task("parent release");
    host.claim_self(&t_cleanup.id, "w-cleanup", "hub");
    host.claim_self(&t_failed.id, "w-failed", "hub");
    host.claim_self(&t_parent.id, "w-parent", "hub");

    let mut changed_sub = bus
        .conn
        .subscribe(&subject_changed("hub"))
        .expect("subscribe changed");
    bus.conn.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));
    assert_eq!(
        watcher.confirmations(),
        0,
        "live agents need no confirmation"
    );

    // 1. Real cleanup -> confirms absent, releases with release note.
    host.svc().cleanup("w-cleanup").expect("cleanup w-cleanup");
    host.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    wait_task_changed(
        &mut changed_sub,
        &t_cleanup.id,
        Duration::from_secs(5),
        || host.show_task(&t_cleanup.id).item.state == TaskState::Open,
    );
    let d_cleanup = host.show_task(&t_cleanup.id);
    assert_eq!(d_cleanup.item.state, TaskState::Open);
    assert_eq!(d_cleanup.item.owner, "");
    let note = d_cleanup
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Release)
        .expect("release note on cleanup");
    assert_eq!(note.author, format!("{WATCHER_CALLER}@hub"));
    assert!(
        note.body.contains("cleanup") && note.body.contains("absent"),
        "release note should name event and confirmation: {:?}",
        note.body
    );

    // 2. failed_spawn -> delete record + publish removed(failed_spawn) -> confirms absent, releases.
    host.env.store().delete_agent("w-failed").unwrap();
    publish_agent_change(
        &bus.conn,
        &AgentChangeEvent {
            host: "hub".into(),
            agent: "w-failed".into(),
            change: AGENT_CHANGE_REMOVED.into(),
            reason: AGENT_CHANGE_REASON_FAILED_SPAWN.into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    bus.conn.flush().unwrap();
    wait_task_changed(
        &mut changed_sub,
        &t_failed.id,
        Duration::from_secs(5),
        || host.show_task(&t_failed.id).item.state == TaskState::Open,
    );
    let d_failed = host.show_task(&t_failed.id);
    assert_eq!(d_failed.item.state, TaskState::Open);
    assert_eq!(d_failed.item.owner, "");
    let note = d_failed
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Release)
        .expect("release note on failed_spawn");
    assert_eq!(note.author, format!("{WATCHER_CALLER}@hub"));
    assert!(
        note.body.contains("failed_spawn") && note.body.contains("absent"),
        "release note should name event and confirmation: {:?}",
        note.body
    );

    // 3. ended (parent) -> real status report -> confirms ended (parent), releases.
    host.svc()
        .report(
            "w-parent",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_PARENT,
                event: "SubagentStop".into(),
                ..Default::default()
            },
        )
        .unwrap();
    host.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    wait_task_changed(
        &mut changed_sub,
        &t_parent.id,
        Duration::from_secs(5),
        || host.show_task(&t_parent.id).item.state == TaskState::Open,
    );
    let d_parent = host.show_task(&t_parent.id);
    assert_eq!(d_parent.item.state, TaskState::Open);
    assert_eq!(d_parent.item.owner, "");
    let note = d_parent
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Release)
        .expect("release note on parent");
    assert_eq!(note.author, format!("{WATCHER_CALLER}@hub"));
    assert!(
        note.body.contains("parent") && note.body.contains("confirmed ended (parent)"),
        "release note should name event and confirmation: {:?}",
        note.body
    );

    assert_eq!(watcher.confirmations(), 3);
    watcher.stop();
}

/// Section 6 hold cases: `quit`, `closed`, `finished`, `gone`, `replaced`,
/// `Alive(false)`, and unresolvable pre-assigned owners (plus `person@host`) all hold.
#[test]
fn hold_events_and_unresolvable_owners_never_release() {
    let Some(net) = TestNet::start("hub", &["leaf"], &[]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), true);
    wait_reachable(&net.hub, "leaf", OP_LIST);

    let leaf_alive = net
        .leaf("leaf")
        .conn
        .declare_alive(&subject_alive("leaf"))
        .unwrap();
    net.leaf("leaf").conn.flush().unwrap();

    for name in ["w-quit", "w-closed", "w-finished", "w-gone", "w-replaced"] {
        hub.add_agent(name);
    }
    leaf.add_agent("w-leaf");

    let t_quit = hub.create_task("hold quit");
    let t_closed = hub.create_task("hold closed");
    let t_finished = hub.create_task("hold finished");
    let t_gone = hub.create_task("hold gone");
    let t_replaced = hub.create_task("hold replaced");
    let t_leaf_down = hub.create_task("hold alive false");
    let t_ghost_local = hub.create_task("hold unresolvable local");
    let t_ghost_leaf = hub.create_task("hold unresolvable leaf");
    let t_person = hub.create_task("hold person");

    hub.claim_self(&t_quit.id, "w-quit", "hub");
    hub.claim_self(&t_closed.id, "w-closed", "hub");
    hub.claim_self(&t_finished.id, "w-finished", "hub");
    hub.claim_self(&t_gone.id, "w-gone", "hub");
    hub.claim_self(&t_replaced.id, "w-replaced", "hub");
    hub.claim_self(&t_leaf_down.id, "w-leaf", "leaf");
    hub.claim_as(&t_ghost_local.id, "ghost@hub");
    hub.claim_as(&t_ghost_leaf.id, "ghost@leaf");
    hub.claim_self(&t_person.id, "", "hub"); // empty agent -> person@hub

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(net.hub.connect(), Arc::clone(hub.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    // Wait for historical `Alive(leaf, up=true)` to arrive and be processed.
    assert!(watcher.wait_events(1, Duration::from_secs(5)));
    let reads_before_holds = watcher.store_reads();

    // 1. Report ended with each holding end_reason.
    for (agent, reason) in [
        ("w-quit", END_QUIT),
        ("w-closed", END_CLOSED),
        ("w-finished", END_FINISHED),
        ("w-gone", END_GONE),
        ("w-replaced", END_REPLACED),
    ] {
        let before = watcher.events_handled();
        hub.svc()
            .report(
                agent,
                StatusReport {
                    status: AGENT_STATUS_ENDED,
                    end_reason: reason.clone(),
                    event: "SessionEnd".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        hub.env
            .ctx
            .bus_publisher()
            .flush(Duration::from_secs(2))
            .unwrap();
        assert!(
            watcher.wait_events(before + 1, Duration::from_secs(5)),
            "watcher never handled {agent} ended ({reason})"
        );
    }

    // 2. Lifecycle `removed (replaced)` + `spawned` holds (resume/revive).
    let before = watcher.events_handled();
    publish_agent_change(
        &net.hub.conn,
        &AgentChangeEvent {
            host: "hub".into(),
            agent: "w-replaced".into(),
            change: AGENT_CHANGE_REMOVED.into(),
            reason: AGENT_CHANGE_REASON_REPLACED.into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    publish_agent_change(
        &net.hub.conn,
        &AgentChangeEvent {
            host: "hub".into(),
            agent: "w-replaced".into(),
            change: AGENT_CHANGE_SPAWNED.into(),
            reason: String::new(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    net.hub.conn.flush().unwrap();
    assert!(watcher.wait_events(before + 2, Duration::from_secs(5)));

    // 3. `Alive(leaf, up=false)` holds `w-leaf@leaf`.
    let before = watcher.events_handled();
    drop(leaf_alive);
    assert!(watcher.wait_events(before + 1, Duration::from_secs(5)));

    // None of these holding events should have triggered a confirmation RPC
    // OR even a task-store `List` read.
    assert_eq!(watcher.confirmations(), 0);
    assert_eq!(
        watcher.store_reads(),
        reads_before_holds,
        "non-releasing events must not read the task store"
    );

    for (id, want_owner) in [
        (&t_quit.id, "w-quit@hub"),
        (&t_closed.id, "w-closed@hub"),
        (&t_finished.id, "w-finished@hub"),
        (&t_gone.id, "w-gone@hub"),
        (&t_replaced.id, "w-replaced@hub"),
        (&t_leaf_down.id, "w-leaf@leaf"),
        (&t_ghost_local.id, "ghost@hub"),
        (&t_ghost_leaf.id, "ghost@leaf"),
        (&t_person.id, "person@hub"),
    ] {
        let d = hub.show_task(id);
        assert_eq!(
            (d.item.state, d.item.owner.as_str()),
            (TaskState::InProgress, want_owner),
            "task {id} should have held"
        );
    }

    watcher.stop();
}

/// Items in `review`, `green`, or `landed` never revert to `open` when their
/// owner is cleaned up (neither on live cleanup events nor on startup reconcile).
#[test]
fn review_green_and_landed_never_revert_on_cleanup() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("w-prog");

    let caller = TaskCaller::local("hub", "w-prog", None);
    let t_review = host.create_task("in review");
    let t_green = host.create_task("in green");
    let t_landed = host.create_task("in landed");

    for id in [&t_review.id, &t_green.id, &t_landed.id] {
        host.claim_self(id, "w-prog", "hub");
        let source_ref = (*id == t_landed.id).then(|| TaskRefInput {
            source: "rmuxai".into(),
            line: "task-claims".into(),
            revision: "0123456789abcdef0123456789abcdef01234567".into(),
            subject: "claim watcher".into(),
            published: true,
            source_url: "github.com/example/rmuxai".into(),
        });
        host.svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: id.clone(),
                    source_ref,
                    state: Some(TaskState::Review),
                    ..Default::default()
                }))),
            )
            .unwrap();
    }
    let person_caller = TaskCaller::local("hub", "", Some(agent_bus::AnswerProof::Person));
    for id in [&t_green.id, &t_landed.id] {
        host.svc()
            .tasks(
                &person_caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: id.clone(),
                    state: Some(TaskState::Green),
                    no_job: true,
                    note: "checks passed".into(),
                    ..Default::default()
                }))),
            )
            .unwrap();
    }
    host.svc()
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t_landed.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "refs/remotes/origin/main".into(),
                    published_tip: "0123456789abcdef0123456789abcdef01234567".into(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))),
        )
        .unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    let before = watcher.events_handled();
    host.svc().cleanup("w-prog").expect("cleanup w-prog");
    host.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    assert!(watcher.wait_events(before + 1, Duration::from_secs(5)));
    assert_eq!(watcher.confirmations(), 0);
    watcher.stop();

    // Even a fresh watcher reconciling on start leaves them untouched.
    let (log2, _lines2) = vec_log();
    let watcher2 = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log2).unwrap();
    assert!(watcher2.wait_reconciles(1, Duration::from_secs(5)));
    assert_eq!(watcher2.confirmations(), 0);
    watcher2.stop();

    for (id, want_state) in [
        (&t_review.id, TaskState::Review),
        (&t_green.id, TaskState::Green),
        (&t_landed.id, TaskState::Landed),
    ] {
        let d = host.show_task(id);
        assert_eq!(d.item.state, want_state, "task {id} reverted");
        assert_eq!(d.item.owner, "w-prog@hub", "task {id} owner cleared");
    }
}

/// A removal with no `reason` (from an older host) always confirms with that
/// host's `OP_STATUS`: an absent record releases, while a present record (e.g.
/// legacy resume/revive) holds. Also verifies confirmation holds on false
/// alarms and unreachable peers.
#[test]
fn legacy_removal_without_reason_and_confirmation_guards() {
    let Some(net) = TestNet::start("hub", &["leaf"], &["offline"]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), true);
    wait_reachable(&net.hub, "leaf", OP_STATUS);

    leaf.add_agent("old-gone");
    leaf.add_agent("old-alive");
    leaf.add_agent("false-alarm");

    let t_old_gone = hub.create_task("legacy cleanup");
    let t_old_alive = hub.create_task("legacy resume");
    let t_false_alarm = hub.create_task("false alarm status");
    let t_offline = hub.create_task("unanswered peer");

    hub.claim_self(&t_old_gone.id, "old-gone", "leaf");
    hub.claim_self(&t_old_alive.id, "old-alive", "leaf");
    hub.claim_self(&t_false_alarm.id, "false-alarm", "leaf");
    hub.claim_self(&t_offline.id, "ghost", "offline");

    let mut changed_sub = net.hub.conn.subscribe(&subject_changed("hub")).unwrap();
    net.hub.conn.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start_with(
        net.hub.connect(),
        Arc::clone(hub.svc()),
        log,
        Duration::from_secs(2),
        None,
    )
    .unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    // 1. Older host cleanup: record deleted on `leaf`, legacy JSON omits `reason`.
    leaf.env.store().delete_agent("old-gone").unwrap();
    let legacy_payload = serde_json::json!({
        "host": "leaf",
        "agent": "old-gone",
        "change": AGENT_CHANGE_REMOVED,
        "at": agent_bus::time_now(),
    });
    net.leaf("leaf")
        .conn
        .publish(
            &subject_lifecycle("leaf", "old-gone"),
            legacy_payload.to_string(),
        )
        .unwrap();
    net.leaf("leaf").conn.flush().unwrap();
    wait_task_changed(
        &mut changed_sub,
        &t_old_gone.id,
        Duration::from_secs(5),
        || hub.show_task(&t_old_gone.id).item.state == TaskState::Open,
    );
    let d_gone = hub.show_task(&t_old_gone.id);
    assert_eq!(d_gone.item.state, TaskState::Open);
    assert_eq!(d_gone.item.owner, "");
    let note = d_gone
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Release)
        .expect("release note on legacy removal");
    assert!(
        note.body.contains("no reason") && note.body.contains("absent"),
        "unexpected note: {:?}",
        note.body
    );

    // 2. Older host resume/revive: record STILL PRESENT on `leaf`, legacy JSON omits `reason`.
    let before_ev = watcher.events_handled();
    let before_conf = watcher.confirmations();
    let legacy_present = serde_json::json!({
        "host": "leaf",
        "agent": "old-alive",
        "change": AGENT_CHANGE_REMOVED,
        "at": agent_bus::time_now(),
    });
    net.leaf("leaf")
        .conn
        .publish(
            &subject_lifecycle("leaf", "old-alive"),
            legacy_present.to_string(),
        )
        .unwrap();
    net.leaf("leaf").conn.flush().unwrap();
    assert!(watcher.wait_events(before_ev + 1, Duration::from_secs(5)));
    assert_eq!(
        watcher.confirmations(),
        before_conf + 1,
        "legacy removal must go through OP_STATUS confirmation"
    );
    let d_alive = hub.show_task(&t_old_alive.id);
    assert_eq!(d_alive.item.state, TaskState::InProgress);
    assert_eq!(d_alive.item.owner, "old-alive@leaf");

    // 3. Stale/false-alarm `ended (parent)` event when live `OP_STATUS` says `idle` -> holds!
    let before_ev = watcher.events_handled();
    let before_conf = watcher.confirmations();
    publish_status(
        &net.leaf("leaf").conn,
        &StatusEvent {
            host: "leaf".into(),
            agent: "false-alarm".into(),
            status: "ended".into(),
            end_reason: END_PARENT.as_str().into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    net.leaf("leaf").conn.flush().unwrap();
    assert!(watcher.wait_events(before_ev + 1, Duration::from_secs(5)));
    assert_eq!(watcher.confirmations(), before_conf + 1);
    let d_false = hub.show_task(&t_false_alarm.id);
    assert_eq!(d_false.item.state, TaskState::InProgress);
    assert_eq!(d_false.item.owner, "false-alarm@leaf");

    // 4. Unreachable peer during startup reconcile (offline host): holds safely.
    let d_off = hub.show_task(&t_offline.id);
    assert_eq!(d_off.item.state, TaskState::InProgress);
    assert_eq!(d_off.item.owner, "ghost@offline");

    watcher.stop();
}

/// Reconcile triggers (zero timers):
/// 1. At watcher start: releases claims whose owners were cleaned up (local or
///    remote) or ended with `parent` while the watcher was down, while holding
///    `gone` and unresolvable pre-assigned owners.
/// 2. On `Alive(up: true)` for a remote host that holds `in_progress` claims.
/// 3. On `Connected(reconnected)` (store host's own alive token drops & returns).
/// 4. On `Connected(dropped)` (subscription queue overflowed while busy).
#[test]
fn reconcile_on_start_alive_up_reconnected_and_dropped() {
    let Some(net) = TestNet::start("hub", &["leaf"], &[]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), true);
    wait_reachable(&net.hub, "leaf", OP_LIST);

    // Prepare claims BEFORE starting the watcher ("while the watcher was down").
    hub.add_agent("local-cleaned");
    hub.add_agent("local-assigned-cleaned");
    hub.add_agent("local-parent");
    hub.add_agent("local-gone");
    hub.add_agent("local-reconn");
    leaf.add_agent("leaf-cleaned");
    leaf.add_agent("leaf-reconn");
    leaf.add_agent("leaf-self-reconn");

    let t_local_cleaned = hub.create_task("local cleaned while down");
    let t_local_assigned = hub.create_task("local --as cleaned while down");
    let t_local_parent = hub.create_task("local parent while down");
    let t_local_gone = hub.create_task("local gone while down");
    let t_local_ghost = hub.create_task("local unresolvable");
    let t_local_reconn = hub.create_task("local cleaned before reconnect");
    let t_leaf_cleaned = hub.create_task("leaf cleaned while down");
    let t_leaf_ghost = hub.create_task("leaf unresolvable");
    let t_leaf_reconn = hub.create_task("leaf --as cleaned while link down");
    let t_leaf_self_reconn = hub.create_task("leaf self-claimed cleaned while link down");

    hub.claim_self(&t_local_cleaned.id, "local-cleaned", "hub");
    hub.claim_as(&t_local_assigned.id, "local-assigned-cleaned@hub");
    hub.claim_self(&t_local_parent.id, "local-parent", "hub");
    hub.claim_self(&t_local_gone.id, "local-gone", "hub");
    hub.claim_as(&t_local_ghost.id, "never-existed@hub");
    hub.claim_self(&t_local_reconn.id, "local-reconn", "hub");
    hub.claim_self(&t_leaf_cleaned.id, "leaf-cleaned", "leaf");
    hub.claim_as(&t_leaf_ghost.id, "never-existed@leaf");
    hub.claim_as(&t_leaf_reconn.id, "leaf-reconn@leaf");
    hub.claim_self(&t_leaf_self_reconn.id, "leaf-self-reconn", "leaf");

    // Clean up and report end reasons while NO watcher is running.
    hub.svc().cleanup("local-cleaned").unwrap();
    hub.svc().cleanup("local-assigned-cleaned").unwrap();
    hub.svc()
        .report(
            "local-parent",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_PARENT,
                event: "SubagentStop".into(),
                ..Default::default()
            },
        )
        .unwrap();
    hub.svc()
        .report(
            "local-gone",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_GONE,
                event: "TerminalClosed".into(),
                ..Default::default()
            },
        )
        .unwrap();
    leaf.svc().cleanup("leaf-cleaned").unwrap();
    // Flush pre-watcher publishes so none arrive after the watcher subscribes.
    hub.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    leaf.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();

    // Hold own and leaf alive tokens before starting watcher.
    let hub_holder = net.hub.connect();
    let hub_alive = hub_holder.declare_alive(&subject_alive("hub")).unwrap();
    hub_holder.flush().unwrap();
    let leaf_holder = net.leaf("leaf").connect();
    let leaf_alive = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();

    // 1. Start watcher -> startup reconcile runs once.
    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(net.hub.connect(), Arc::clone(hub.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));
    // Wait for both historical Alive puts (hub + leaf) so liveness state is settled.
    assert!(watcher.wait_events(2, Duration::from_secs(5)));

    for (id, expect_in_note) in [
        (&t_local_cleaned.id, "reconcile (start)"),
        (&t_local_assigned.id, "reconcile (start)"),
        (&t_local_parent.id, "ended (parent)"),
        (&t_leaf_cleaned.id, "reconcile (start)"),
    ] {
        let d = hub.show_task(id);
        assert_eq!(
            d.item.state,
            TaskState::Open,
            "task {id} should release at start"
        );
        assert_eq!(d.item.owner, "");
        let note = d
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Release)
            .expect("release note");
        assert!(
            note.body.contains(expect_in_note),
            "task {id} note {:?} missing {expect_in_note:?}",
            note.body
        );
    }
    for (id, want_owner) in [
        (&t_local_gone.id, "local-gone@hub"),
        (&t_local_ghost.id, "never-existed@hub"),
        (&t_leaf_ghost.id, "never-existed@leaf"),
        (&t_leaf_reconn.id, "leaf-reconn@leaf"),
        (&t_leaf_self_reconn.id, "leaf-self-reconn@leaf"),
        (&t_local_reconn.id, "local-reconn@hub"),
    ] {
        let d = hub.show_task(id);
        assert_eq!(
            (d.item.state, d.item.owner.as_str()),
            (TaskState::InProgress, want_owner),
            "task {id} should still hold after start reconcile"
        );
    }

    // 2. `Alive(leaf, up: true)` reconcile: `leaf` drops, both `leaf-reconn`
    //    (remote `--as`, `self_claimed == false`) and `leaf-self-reconn`
    //    (remote self-claimed, `self_claimed == true`) are removed without an
    //    event, then `leaf` comes back up. Under exact recorded provenance:
    //    - `t_leaf_self_reconn` releases (`self_claimed == true`);
    //    - `t_leaf_reconn` holds (`self_claimed == false`: spec unresolvable row).
    let ev_before = watcher.events_handled();
    drop(leaf_alive);
    assert!(watcher.wait_events(ev_before + 1, Duration::from_secs(5)));
    assert_eq!(
        hub.show_task(&t_leaf_reconn.id).item.state,
        TaskState::InProgress
    );
    assert_eq!(
        hub.show_task(&t_leaf_self_reconn.id).item.state,
        TaskState::InProgress
    );

    leaf.env.store().delete_agent("leaf-reconn").unwrap();
    leaf.env.store().delete_agent("leaf-self-reconn").unwrap();
    let rec_before = watcher.reconciles_completed();
    let _leaf_alive2 = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();
    assert!(watcher.wait_reconciles(rec_before + 1, Duration::from_secs(5)));
    let d_leaf_self = hub.show_task(&t_leaf_self_reconn.id);
    assert_eq!(d_leaf_self.item.state, TaskState::Open);
    assert!(
        d_leaf_self
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Release)
            .unwrap()
            .body
            .contains("alive (up)")
    );
    let d_leaf_reconn = hub.show_task(&t_leaf_reconn.id);
    assert_eq!(
        (d_leaf_reconn.item.state, d_leaf_reconn.item.owner.as_str()),
        (TaskState::InProgress, "leaf-reconn@leaf"),
        "remote --as owner cleaned up while link was down must hold under exact provenance"
    );

    // 3. `Connected(reconnected)` reconcile: `hub` alive token drops, `local-reconn`
    //    is deleted directly from the store without a lifecycle event, `hub` alive
    //    token returns.
    let ev_before = watcher.events_handled();
    drop(hub_alive);
    assert!(watcher.wait_events(ev_before + 1, Duration::from_secs(5)));

    hub.env.store().delete_agent("local-reconn").unwrap();
    let rec_before = watcher.reconciles_completed();
    let _hub_alive2 = hub_holder.declare_alive(&subject_alive("hub")).unwrap();
    hub_holder.flush().unwrap();
    assert!(watcher.wait_reconciles(rec_before + 1, Duration::from_secs(5)));
    let d_local_reconn = hub.show_task(&t_local_reconn.id);
    assert_eq!(d_local_reconn.item.state, TaskState::Open);
    assert!(
        d_local_reconn
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Release)
            .unwrap()
            .body
            .contains("connected (reconnected)")
    );
    watcher.stop();

    // 4. `Connected(dropped)` reconcile: small queue (capacity 2) overflows while
    //    the watcher thread is paused in confirmation; once unpaused it sees
    //    `take_dropped()` and reconciles, releasing `t_drop` whose owner was
    //    removed directly without a delivered lifecycle event.
    hub.add_agent("blocker");
    hub.add_agent("drop-victim");
    hub.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let t_blocker = hub.create_task("holds confirmation lock");
    let t_drop = hub.create_task("released via dropped reconcile");
    hub.claim_self(&t_blocker.id, "blocker", "hub");
    hub.claim_self(&t_drop.id, "drop-victim", "hub");

    let (log2, _lines2) = vec_log();
    let drop_watcher = ClaimWatcher::start_with(
        net.hub.connect(),
        Arc::clone(hub.svc()),
        log2,
        Duration::from_secs(5),
        Some(2),
    )
    .unwrap();
    assert!(drop_watcher.wait_reconciles(1, Duration::from_secs(5)));
    // Drain the 2 historical Alive puts (hub + leaf) so the 2-slot queue is empty.
    assert!(drop_watcher.wait_events(2, Duration::from_secs(5)));

    let mut changed_sub = net.hub.conn.subscribe(&subject_changed("hub")).unwrap();
    net.hub.conn.flush().unwrap();

    // Delete `drop-victim` directly with no lifecycle event before overflowing
    // the queue, so only the `connected (dropped)` reconcile can discover and
    // release `t_drop`.
    hub.env.store().delete_agent("drop-victim").unwrap();

    let rec_before = drop_watcher.reconciles_completed();
    let conf_before = drop_watcher.confirmations_entered();
    {
        // Pause the worker inside `confirm_owner` on `blocker`'s event, then
        // overflow its 2-slot queue with status events and wait until `dropped`
        // latches before releasing the confirmation lock.
        let _hold = drop_watcher.hold_confirmations();
        publish_agent_change(
            &net.hub.conn,
            &AgentChangeEvent {
                host: "hub".into(),
                agent: "blocker".into(),
                change: AGENT_CHANGE_REMOVED.into(),
                reason: AGENT_CHANGE_REASON_CLEANUP.into(),
                at: agent_bus::time_now(),
                ..Default::default()
            },
        )
        .unwrap();
        net.hub.conn.flush().unwrap();
        assert!(drop_watcher.wait_confirmations_entered(conf_before + 1, Duration::from_secs(5)));

        let drops_before = drop_watcher.dropped_count();
        for i in 0..32 {
            publish_status(
                &net.hub.conn,
                &StatusEvent {
                    host: "hub".into(),
                    agent: format!("noise{i}"),
                    status: "idle".into(),
                    at: agent_bus::time_now(),
                    ..Default::default()
                },
            )
            .unwrap();
        }
        net.hub.conn.flush().unwrap();
        assert!(drop_watcher.wait_dropped_count(drops_before + 1, Duration::from_secs(5)));
    }

    assert!(drop_watcher.wait_reconciles(rec_before + 1, Duration::from_secs(5)));
    wait_task_changed(&mut changed_sub, &t_drop.id, Duration::from_secs(5), || {
        hub.show_task(&t_drop.id).item.state == TaskState::Open
    });
    let d_drop = hub.show_task(&t_drop.id);
    assert_eq!(d_drop.item.state, TaskState::Open);
    assert!(
        d_drop
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Release)
            .unwrap()
            .body
            .contains("connected (dropped)")
    );
    drop_watcher.stop();
}

/// Triggers stop on drop so a `serve_bus` thread stops even if a test panics.
struct StopOnDrop<'a>(&'a BusStop);
impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// `serve_bus` starts `ClaimWatcher` ONLY when `serve_tasks` is on:
/// - On a host without the task-store role (leaf default), neither startup
///   reconcile nor live cleanup events touch local claims.
/// - On a host with the task-store role (`--task-store on`), both startup
///   reconcile and live cleanup events release claims cleanly.
#[test]
fn serve_bus_starts_claim_watcher_only_with_task_store_role() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let all_ops: Vec<String> = DEFAULT_REMOTE_OPS.iter().map(|s| s.to_string()).collect();

    for (label, task_store_flag, expect_watcher) in [
        ("without task-store role (leaf default)", "", false),
        ("with task-store role (--task-store on)", "on", true),
    ] {
        let env = TestEnv::new();
        let term = FakeTerm::new();
        env.ctx.set_termd(Arc::clone(&term) as Arc<dyn Ops>);
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let cfg = env.ctx.cfg().clone();
        agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();

        // Pre-seed two claims via a separate `AgentService` (no bus publisher)
        // so `env.ctx.service()` stays uninitialized until `serve_bus` starts
        // `agent-busd`, matching production `agent bus run`:
        // 1. `pre-gone`: real agent cleaned up while the bus was down;
        // 2. `live-victim`: real agent cleaned up while the bus is running.
        let seed_svc = AgentService::new(
            cfg.clone(),
            Arc::clone(env.ctx.store().unwrap()),
            Arc::clone(&term) as Arc<dyn Ops>,
            Arc::clone(env.ctx.backends()),
            "",
        );
        let add_agent = |name: &str| {
            let session = format!("rpc-cli-{name}");
            term.add(&session);
            env.store()
                .create_agent(&Agent {
                    name: name.into(),
                    session_name: session,
                    backend: "shell".into(),
                    created_at: StoreTime::now(),
                    ..Default::default()
                })
                .unwrap();
        };
        add_agent("pre-gone");
        add_agent("live-victim");

        let lead = TaskCaller::local("local", "lead", None);
        let mk_claimed = |title: &str, agent: &str| -> String {
            let TaskReply::Item(it) = seed_svc
                .tasks(
                    &lead,
                    TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                        title: title.into(),
                        ..Default::default()
                    })),
                )
                .unwrap()
            else {
                panic!("create")
            };
            let claimer = TaskCaller::local("local", agent, None);
            seed_svc
                .tasks(
                    &claimer,
                    TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                        id: it.id.clone(),
                        ..Default::default()
                    })),
                )
                .unwrap();
            it.id
        };
        let t_pre = mk_claimed("pre-gone task", "pre-gone");
        let t_live = mk_claimed("live-victim task", "live-victim");
        // Clean up `pre-gone` before `serve_bus` starts (bus isn't up yet).
        seed_svc.cleanup("pre-gone").unwrap();

        let args = BusRunArgs {
            listen: String::new(),
            remote_ops: all_ops.clone(),
            task_store: task_store_flag.to_string(),
            non_agent_namespaces: String::new(),
            saved: false,
            args: Vec::new(),
        };
        let stop = BusStop::new().unwrap();
        std::thread::scope(|s| {
            let ctx = &env.ctx;
            let busd = busd.clone();
            let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
            let _stop_on_panic = StopOnDrop(&stop);

            let mut info = None;
            agent_base::await_::until(&format!("bus status ({label})"), || {
                match query_bus(ctx, Duration::from_secs(1)) {
                    Ok(i) => {
                        info = Some(i);
                        ("ok".into(), true)
                    }
                    Err(e) => (format!("{e:#}"), false),
                }
            });
            assert_eq!(info.unwrap().task_store, expect_watcher, "{label}");

            let nc = ctx.bus_connect().unwrap();
            let mut life_sub = nc.subscribe(&subject_lifecycle("local", "*")).unwrap();
            let mut changed_sub = nc.subscribe(&subject_changed("local")).unwrap();
            nc.flush().unwrap();

            if expect_watcher {
                // First wait for `t_pre` to be released by startup reconcile: that
                // also guarantees `ClaimWatcher` has flushed its subscriptions
                // before `live-victim` is cleaned up.
                let is_open = || {
                    let TaskReply::Detail(d) = seed_svc
                        .tasks(
                            &lead,
                            TaskRequest::new(TaskAction::Show { id: t_pre.clone() }),
                        )
                        .unwrap()
                    else {
                        panic!("show")
                    };
                    d.item.state == TaskState::Open
                };
                wait_task_changed(&mut changed_sub, &t_pre, Duration::from_secs(5), is_open);
                assert!(
                    is_open(),
                    "{label}: t_pre not released by startup reconcile"
                );
            }

            // Build a fresh `AgentService` sharing the same store + live bus to run
            // `cleanup("live-victim")` and publish its lifecycle event on the live bus.
            let mut live_svc = AgentService::new(
                cfg.clone(),
                Arc::clone(ctx.store().unwrap()),
                Arc::clone(&term) as Arc<dyn Ops>,
                Arc::clone(ctx.backends()),
                "",
            );
            let pub_conn_dir = cfg.bus_dir();
            let pub_ = Arc::new(agent_bus::Publisher::new(move || {
                agent_bus::connect_local(&pub_conn_dir, "local")
            }));
            struct PubWrap(Arc<agent_bus::Publisher>);
            impl agent_service::EventPublisher for PubWrap {
                fn publish_status(&self, ev: &StatusEvent) -> anyhow::Result<()> {
                    self.0.publish_status(ev)
                }
                fn publish_agent_change(&self, ev: &AgentChangeEvent) -> anyhow::Result<()> {
                    self.0.publish_agent_change(ev)
                }
            }
            live_svc.set_event_publisher(Some(Box::new(PubWrap(Arc::clone(&pub_)))));
            live_svc.cleanup("live-victim").unwrap();
            pub_.flush(Duration::from_secs(2)).unwrap();

            // Wait for the cleanup lifecycle event to arrive through `agent-busd`.
            let life_msg = life_sub
                .next_msg(Duration::from_secs(5))
                .expect("cleanup lifecycle event on bus");
            let life_ev = decode_agent_change(&life_msg).unwrap();
            assert_eq!(
                (
                    life_ev.agent.as_str(),
                    life_ev.change.as_str(),
                    life_ev.reason.as_str()
                ),
                (
                    "live-victim",
                    AGENT_CHANGE_REMOVED,
                    AGENT_CHANGE_REASON_CLEANUP
                )
            );

            if expect_watcher {
                let live_open = || {
                    let TaskReply::Detail(d) = seed_svc
                        .tasks(
                            &lead,
                            TaskRequest::new(TaskAction::Show { id: t_live.clone() }),
                        )
                        .unwrap()
                    else {
                        panic!("show")
                    };
                    d.item.state == TaskState::Open
                };
                wait_task_changed(&mut changed_sub, &t_live, Duration::from_secs(5), live_open);
            } else {
                // Flush the bus round-trip before stopping `serve_bus`.
                query_bus(ctx, Duration::from_secs(2)).unwrap();
            }

            stop.stop();
            run.join().unwrap().expect("serve_bus");
        });

        let show = |id: &str| {
            let TaskReply::Detail(d) = seed_svc
                .tasks(&lead, TaskRequest::new(TaskAction::Show { id: id.into() }))
                .unwrap()
            else {
                panic!("show")
            };
            d
        };
        let d_pre = show(&t_pre);
        let d_live = show(&t_live);
        if expect_watcher {
            assert_eq!(d_pre.item.state, TaskState::Open, "{label}: t_pre");
            assert_eq!(d_pre.item.owner, "", "{label}: t_pre owner");
            assert!(
                d_pre
                    .notes
                    .iter()
                    .rev()
                    .find(|n| n.kind == TaskNoteKind::Release)
                    .unwrap()
                    .body
                    .contains("reconcile (start)"),
                "{label}: t_pre release note should come from startup reconcile"
            );
            assert_eq!(d_live.item.state, TaskState::Open, "{label}: t_live");
            assert_eq!(d_live.item.owner, "", "{label}: t_live owner");
            assert!(
                d_live
                    .notes
                    .iter()
                    .rev()
                    .find(|n| n.kind == TaskNoteKind::Release)
                    .unwrap()
                    .body
                    .contains("observed lifecycle removed (cleanup)"),
                "{label}: t_live release note should come from live cleanup event"
            );
        } else {
            assert_eq!(
                (d_pre.item.state, d_pre.item.owner.as_str()),
                (TaskState::InProgress, "pre-gone@local"),
                "{label}: watcher must not start without task-store role"
            );
            assert_eq!(
                (d_live.item.state, d_live.item.owner.as_str()),
                (TaskState::InProgress, "live-victim@local"),
                "{label}: watcher must not react without task-store role"
            );
        }
    }
}

/// If an `in_progress` item moves to `review` concurrently while `ClaimWatcher`
/// is confirming the owner's status, `expected_version` CAS catches the move
/// and refuses to revert or clear the item's owner.
#[test]
fn concurrent_move_to_review_during_confirm_never_reverts() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("w-race");
    let t_race = host.create_task("race to review");
    host.claim_self(&t_race.id, "w-race", "hub");

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    let before_ev = watcher.events_handled();
    {
        // Pause confirmation while `w-race` cleans up, then move `t_race` to
        // `review` before releasing the confirmation lock.
        let _hold = watcher.hold_confirmations();
        host.svc().cleanup("w-race").unwrap();
        host.env
            .ctx
            .bus_publisher()
            .flush(Duration::from_secs(2))
            .unwrap();
        assert!(watcher.wait_confirmations_entered(1, Duration::from_secs(5)));
        let caller = TaskCaller::local("hub", "w-race", None);
        host.svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t_race.id.clone(),
                    state: Some(TaskState::Review),
                    ..Default::default()
                }))),
            )
            .unwrap();
    }
    assert!(watcher.wait_events(before_ev + 1, Duration::from_secs(5)));
    let d = host.show_task(&t_race.id);
    assert_eq!(d.item.state, TaskState::Review);
    assert_eq!(d.item.owner, "w-race@hub");
    watcher.stop();
}

/// Finding 1: `self_claimed` and `claim_run_id` are recorded in the claim
/// transaction, reset on release and reassignment, and never release a later
/// pre-assigned remote `--as` claim even if that name was previously seen live.
#[test]
fn claim_provenance_recorded_reset_and_holds_preassigned_remote() {
    let Some(net) = TestNet::start("hub", &["leaf"], &[]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), true);
    wait_reachable(&net.hub, "leaf", OP_LIST);

    hub.add_agent("local-a");
    hub.add_agent("local-b");
    leaf.add_agent("soon-spawned");

    // Local self-claim records both `self_claimed = true` and open `claim_run_id > 0`.
    let t1 = hub.create_task("local self");
    let c1 = hub.claim_self(&t1.id, "local-a", "hub");
    assert!(c1.self_claimed);
    assert!(c1.claim_run_id > 0);

    // Reassignment via `--owner` resets `self_claimed = false` and updates `claim_run_id`.
    let lead = TaskCaller::local("hub", "lead", None);
    let TaskReply::Item(reassigned) = hub
        .svc()
        .tasks(
            &lead,
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t1.id.clone(),
                owner: Some("local-b@hub".into()),
                ..Default::default()
            }))),
        )
        .unwrap()
    else {
        panic!("update")
    };
    assert!(!reassigned.self_claimed);
    assert!(reassigned.claim_run_id > 0 && reassigned.claim_run_id != c1.claim_run_id);

    // Release clears both `self_claimed` and `claim_run_id`.
    let TaskReply::Item(released) = hub
        .svc()
        .tasks(
            &lead,
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t1.id.clone(),
                release: true,
                ..Default::default()
            }))),
        )
        .unwrap()
    else {
        panic!("release")
    };
    assert!(!released.self_claimed);
    assert_eq!(released.claim_run_id, 0);

    // Person claim records `self_claimed = false` and `claim_run_id = 0`.
    let t_person = hub.create_task("person remote");
    let c_person = hub.claim_self(&t_person.id, "", "leaf");
    assert!(!c_person.self_claimed);
    assert_eq!(c_person.claim_run_id, 0);

    // Exact regression from review finding 1: `soon-spawned@leaf` is alive and
    // emits status events while the watcher runs, then disappears without a
    // delivered removal, then lead pre-assigns `claim --as soon-spawned@leaf`
    // before spawning a new agent of that name. The next reconcile MUST hold.
    let leaf_holder = net.leaf("leaf").connect();
    let leaf_alive = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(net.hub.connect(), Arc::clone(hub.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));
    assert!(watcher.wait_events(1, Duration::from_secs(5)));

    let ev_before = watcher.events_handled();
    publish_status(
        &net.leaf("leaf").conn,
        &StatusEvent {
            host: "leaf".into(),
            agent: "soon-spawned".into(),
            status: "idle".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    net.leaf("leaf").conn.flush().unwrap();
    assert!(watcher.wait_events(ev_before + 1, Duration::from_secs(5)));

    // Delete without lifecycle event, then pre-assign via `--as`.
    leaf.env.store().delete_agent("soon-spawned").unwrap();
    let t_pre = hub.create_task("pre-assigned for upcoming spawn");
    let c_pre = hub.claim_as(&t_pre.id, "soon-spawned@leaf");
    assert!(!c_pre.self_claimed);
    assert_eq!(c_pre.claim_run_id, 0);

    // Trigger reconcile via `Alive(leaf, down)` -> `Alive(leaf, up)`.
    let ev_before = watcher.events_handled();
    drop(leaf_alive);
    assert!(watcher.wait_events(ev_before + 1, Duration::from_secs(5)));
    let rec_before = watcher.reconciles_completed();
    let _leaf_alive2 = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();
    assert!(watcher.wait_reconciles(rec_before + 1, Duration::from_secs(5)));

    let d_pre = hub.show_task(&t_pre.id);
    assert_eq!(
        (d_pre.item.state, d_pre.item.owner.as_str()),
        (TaskState::InProgress, "soon-spawned@leaf"),
        "pre-assigned remote owner must hold on reconcile even if name was seen earlier"
    );
    assert_eq!(
        hub.show_task(&t_person.id).item.state,
        TaskState::InProgress,
        "remote person claim must hold on reconcile"
    );
    watcher.stop();
}

/// Finding 1 (event path with `claim_run_id`): a local cleanup releases a claim
/// whose recorded run is closed, even if a brand-new agent with the same name
/// has already been spawned before confirmation runs.
#[test]
fn local_cleanup_releases_closed_run_even_after_same_name_respawn() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("reuse");
    let t = host.create_task("claimed by run 1");
    let claimed = host.claim_self(&t.id, "reuse", "hub");
    assert!(claimed.claim_run_id > 0);

    let mut changed_sub = bus.conn.subscribe(&subject_changed("hub")).unwrap();
    bus.conn.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    {
        // Pause confirmation while `reuse` (run 1) cleans up, then spawn a
        // brand-new `reuse` (run 2) before releasing the confirmation lock.
        let _hold = watcher.hold_confirmations();
        host.svc().cleanup("reuse").unwrap();
        host.env
            .ctx
            .bus_publisher()
            .flush(Duration::from_secs(2))
            .unwrap();
        assert!(watcher.wait_confirmations_entered(1, Duration::from_secs(5)));
        host.add_agent("reuse");
    }

    wait_task_changed(&mut changed_sub, &t.id, Duration::from_secs(5), || {
        host.show_task(&t.id).item.state == TaskState::Open
    });
    let d = host.show_task(&t.id);
    assert_eq!(d.item.state, TaskState::Open);
    assert_eq!(d.item.owner, "");
    let note = d
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Release)
        .expect("release note");
    assert!(
        note.body.contains("cleanup") && note.body.contains("claiming run #"),
        "unexpected note: {:?}",
        note.body
    );
    watcher.stop();
}

/// Finding 2: a failed reconcile `list` clears `host_up` and retries on the next
/// event from that host (no timer, no token flap required); and `Connected(dropped)`
/// clears `host_up` so a subsequent `Alive(up)` reconciles even if `Alive(down)`
/// was lost in the drop.
#[test]
fn failed_reconcile_list_retries_on_next_event_and_dropped_clears_host_up() {
    let Some(net) = TestNet::start("hub", &["leaf"], &[]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    // Start `leaf` WITHOUT serving RPCs yet so `OP_LIST` fails with NoRespondersError.
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), false);

    let t_retry = hub.create_task("retry after failed list");
    hub.claim_self(&t_retry.id, "gone-worker", "leaf");

    let mut changed_sub = net.hub.conn.subscribe(&subject_changed("hub")).unwrap();
    net.hub.conn.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start_with(
        net.hub.connect(),
        Arc::clone(hub.svc()),
        log,
        Duration::from_secs(2),
        None,
    )
    .unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    // Declare `leaf` alive while its RPC is still down -> `Alive(leaf, up)`
    // attempts `OP_LIST`, which fails; `host_up` stays unset and `retry_reconcile`
    // remembers `leaf`.
    let leaf_holder = net.leaf("leaf").connect();
    let leaf_alive = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();
    assert!(watcher.wait_reconciles(2, Duration::from_secs(5)));
    assert_eq!(hub.show_task(&t_retry.id).item.state, TaskState::InProgress);

    // Now start `leaf`'s RPC server (without flapping `leaf_alive`!) and emit
    // one routine `idle` status event from `leaf`: that retries the failed
    // reconcile immediately and releases `t_retry`.
    let leaf_rpc = serve_rpc(
        &net.leaf("leaf").conn,
        "leaf",
        Arc::new(new_rpc_handler(Arc::clone(leaf.svc()))),
        DEFAULT_REMOTE_OPS,
    )
    .unwrap();
    wait_reachable(&net.hub, "leaf", OP_LIST);

    publish_status(
        &net.leaf("leaf").conn,
        &StatusEvent {
            host: "leaf".into(),
            agent: "bystander".into(),
            status: "idle".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    net.leaf("leaf").conn.flush().unwrap();
    wait_task_changed(
        &mut changed_sub,
        &t_retry.id,
        Duration::from_secs(5),
        || hub.show_task(&t_retry.id).item.state == TaskState::Open,
    );
    assert_eq!(hub.show_task(&t_retry.id).item.state, TaskState::Open);
    watcher.stop();

    // Part B: `dropped` clears `host_up` so a missed `Alive(down)` does not
    // suppress the subsequent `Alive(up)` reconcile.
    hub.add_agent("drop-blocker");
    hub.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let t_blk = hub.create_task("drop blocker");
    hub.claim_self(&t_blk.id, "drop-blocker", "hub");

    leaf.add_agent("drop-leaf-worker");
    leaf.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();
    let t_drop_leaf = hub.create_task("released on alive up after dropped");
    hub.claim_self(&t_drop_leaf.id, "drop-leaf-worker", "leaf");

    // Watch `leaf`'s alive token directly on `hub` so we know `hub`'s router
    // observed `Alive(leaf, down)` before we later re-declare `Alive(leaf, up)`.
    let mut hub_alive_sub = net.hub.conn.follow_alive(&subject_alive("leaf")).unwrap();
    net.hub.conn.flush().unwrap();
    let init_alive = hub_alive_sub
        .next_msg(Duration::from_secs(5))
        .expect("initial leaf alive on hub");
    assert!(!init_alive.is_delete());

    let (log2, _lines2) = vec_log();
    let w2 = ClaimWatcher::start_with(
        net.hub.connect(),
        Arc::clone(hub.svc()),
        log2,
        Duration::from_secs(2),
        Some(2),
    )
    .unwrap();
    assert!(w2.wait_reconciles(1, Duration::from_secs(5)));
    // Drain historical `Alive(leaf, up=true)` (`host_up["leaf"] = true`).
    assert!(w2.wait_events(1, Duration::from_secs(5)));

    let rec_before = w2.reconciles_completed();
    {
        let _hold = w2.hold_confirmations();
        // Trigger confirmation on `drop-blocker` to pause the worker thread,
        // overflow its 2-slot queue FIRST so `Alive(leaf, down)` is dropped,
        // then stop `leaf_rpc` and drop `leaf_alive`.
        publish_agent_change(
            &net.hub.conn,
            &AgentChangeEvent {
                host: "hub".into(),
                agent: "drop-blocker".into(),
                change: AGENT_CHANGE_REMOVED.into(),
                reason: AGENT_CHANGE_REASON_CLEANUP.into(),
                at: agent_bus::time_now(),
                ..Default::default()
            },
        )
        .unwrap();
        net.hub.conn.flush().unwrap();
        assert!(w2.wait_confirmations_entered(1, Duration::from_secs(5)));
        let drops_before = w2.dropped_count();
        for i in 0..32 {
            publish_status(
                &net.hub.conn,
                &StatusEvent {
                    host: "hub".into(),
                    agent: format!("flood{i}"),
                    status: "idle".into(),
                    at: agent_bus::time_now(),
                    ..Default::default()
                },
            )
            .unwrap();
        }
        net.hub.conn.flush().unwrap();
        assert!(w2.wait_dropped_count(drops_before + 1, Duration::from_secs(5)));
        leaf_rpc.stop();
        drop(leaf_alive);
        leaf_holder.flush().unwrap();
        let down_msg = hub_alive_sub
            .next_msg(Duration::from_secs(5))
            .expect("hub observed leaf alive delete");
        assert!(down_msg.is_delete());
    }
    assert!(w2.wait_reconciles(rec_before + 1, Duration::from_secs(5)));
    assert_eq!(
        hub.show_task(&t_drop_leaf.id).item.state,
        TaskState::InProgress
    );

    // Subscribe to task changes BEFORE deleting the worker / bringing `leaf`
    // back up so the release notification can never race ahead of the sub.
    let mut changed_sub2 = net.hub.conn.subscribe(&subject_changed("hub")).unwrap();
    net.hub.conn.flush().unwrap();

    // Delete `drop-leaf-worker`, bring `leaf`'s RPC and alive token back up:
    // because `dropped` cleared `host_up`, `Alive(leaf, up=true)` reconciles
    // and releases `t_drop_leaf`.
    leaf.env.store().delete_agent("drop-leaf-worker").unwrap();
    let _leaf_rpc2 = serve_rpc(
        &net.leaf("leaf").conn,
        "leaf",
        Arc::new(new_rpc_handler(Arc::clone(leaf.svc()))),
        DEFAULT_REMOTE_OPS,
    )
    .unwrap();
    wait_reachable(&net.hub, "leaf", OP_LIST);
    let _leaf_alive2 = leaf_holder.declare_alive(&subject_alive("leaf")).unwrap();
    leaf_holder.flush().unwrap();

    wait_task_changed(
        &mut changed_sub2,
        &t_drop_leaf.id,
        Duration::from_secs(5),
        || hub.show_task(&t_drop_leaf.id).item.state == TaskState::Open,
    );
    let d_drop_leaf = hub.show_task(&t_drop_leaf.id);
    assert_eq!(d_drop_leaf.item.state, TaskState::Open);
    assert!(
        d_drop_leaf
            .notes
            .iter()
            .rev()
            .find(|n| n.kind == TaskNoteKind::Release)
            .unwrap()
            .body
            .contains("alive (up)"),
        "expected release via Alive(up) after dropped cleared host_up"
    );
    w2.stop();
}

/// Finding 3: on a `TaskUpdateConflictError` retry during release, if the item
/// was released and re-claimed by the same owner (`claimed_at` / `claim_run_id`
/// changed), the stale confirmation must NOT release the new claim.
#[test]
fn concurrent_reclaim_by_same_owner_during_confirm_never_releases() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("w-reclaim");
    let t = host.create_task("reclaimed by same owner");
    let first = host.claim_self(&t.id, "w-reclaim", "hub");

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    let before_ev = watcher.events_handled();
    let lead = TaskCaller::local("hub", "lead", None);
    let second;
    {
        let _hold = watcher.hold_confirmations();
        host.svc().cleanup("w-reclaim").unwrap();
        host.env
            .ctx
            .bus_publisher()
            .flush(Duration::from_secs(2))
            .unwrap();
        assert!(watcher.wait_confirmations_entered(1, Duration::from_secs(5)));

        // Release manually, respawn `w-reclaim` (new run), and re-claim the
        // same task under the same owner name (`w-reclaim@hub`) with a new
        // `claimed_at` and `claim_run_id`.
        host.svc()
            .tasks(
                &lead,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    release: true,
                    note: "manual release before reclaim".into(),
                    ..Default::default()
                }))),
            )
            .unwrap();
        host.add_agent("w-reclaim");
        second = host.claim_self(&t.id, "w-reclaim", "hub");
        assert_ne!(second.claim_run_id, first.claim_run_id);
        assert_ne!(second.claimed_at, first.claimed_at);
    }

    assert!(watcher.wait_events(before_ev + 1, Duration::from_secs(5)));
    let d = host.show_task(&t.id);
    assert_eq!(d.item.state, TaskState::InProgress);
    assert_eq!(d.item.owner, "w-reclaim@hub");
    assert_eq!(d.item.claim_run_id, second.claim_run_id);
    assert_eq!(d.item.claimed_at, second.claimed_at);
    watcher.stop();
}

/// Finding 4: pins `is_remote_agent_not_found` against `AgentNotFoundError`'s
/// `Display` across all of its message variants, and rejects other errors or
/// different agent names.
#[test]
fn remote_not_found_pins_agent_not_found_display() {
    let variants = [
        AgentNotFoundError {
            name: "worker".into(),
            host: "leaf".into(),
            remote: true,
            ..Default::default()
        },
        AgentNotFoundError {
            name: "worker".into(),
            host: "leaf".into(),
            count: 3,
            remote: true,
            ..Default::default()
        },
        AgentNotFoundError {
            name: "worker".into(),
            host: "leaf".into(),
            similar: vec!["worker2".into()],
            remote: false,
            ..Default::default()
        },
        AgentNotFoundError {
            name: "worker".into(),
            host: "leaf".into(),
            session_of: "lead".into(),
            remote: true,
            ..Default::default()
        },
    ];
    for nf in variants {
        let local_err: anyhow::Error = nf.clone().into();
        assert!(is_local_agent_not_found(&local_err, "worker"));
        assert!(!is_local_agent_not_found(&local_err, "other"));
        let remote_err: anyhow::Error = RemoteError {
            host: "leaf".into(),
            op: OP_STATUS.into(),
            msg: nf.to_string(),
        }
        .into();
        assert!(
            is_remote_agent_not_found(&remote_err, "worker"),
            "must match AgentNotFoundError Display: {remote_err:#}"
        );
        assert!(
            !is_remote_agent_not_found(&remote_err, "worker2"),
            "must not match a different agent name"
        );
        assert!(
            !is_remote_agent_not_found(&remote_err, "work"),
            "must not match a prefix agent name"
        );
    }

    // Unanswered, timed-out, or non-not-found remote errors must NOT match.
    let no_resp: anyhow::Error = NoRespondersError {
        host: "leaf".into(),
        op: OP_STATUS.into(),
        hint: None,
    }
    .into();
    assert!(!is_remote_agent_not_found(&no_resp, "worker"));

    let timed_out: anyhow::Error = TimeoutError {
        host: "leaf".into(),
        op: OP_STATUS.into(),
        timeout: Duration::from_secs(1),
    }
    .into();
    assert!(!is_remote_agent_not_found(&timed_out, "worker"));

    let other_remote: anyhow::Error = RemoteError {
        host: "leaf".into(),
        op: OP_STATUS.into(),
        msg: r#"backend "custom" not found"#.into(),
    }
    .into();
    assert!(!is_remote_agent_not_found(&other_remote, "worker"));
}

/// Finding 5: if `stop()` cancels `ctx` while confirmation is in flight,
/// `ClaimWatcher` checks `ctx.is_done()` right before `release_item` and does
/// not mutate the task store after stop.
#[test]
fn stop_during_confirmation_does_not_release() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    host.add_agent("w-stop");
    let t = host.create_task("no release after stop");
    host.claim_self(&t.id, "w-stop", "hub");

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(bus.connect(), Arc::clone(host.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    {
        let _hold = watcher.hold_confirmations();
        host.svc().cleanup("w-stop").unwrap();
        host.env
            .ctx
            .bus_publisher()
            .flush(Duration::from_secs(2))
            .unwrap();
        assert!(watcher.wait_confirmations_entered(1, Duration::from_secs(5)));
        watcher.cancel_now();
    }
    watcher.stop();

    let d = host.show_task(&t.id);
    assert_eq!(d.item.state, TaskState::InProgress);
    assert_eq!(d.item.owner, "w-stop@hub");
}

/// Finding 6a: `ClaimWatcher::start_or_log` logs a startup failure and returns
/// `None` instead of aborting `serve_bus`.
#[test]
fn start_or_log_returns_none_and_logs_on_closed_conn() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let host = ClaimHost::on_bus(&bus, false);
    let nc = bus.connect();
    nc.close();
    let (log, lines) = vec_log();
    let got = ClaimWatcher::start_or_log(nc, Arc::clone(host.svc()), log);
    assert!(got.is_none());
    let logged = lines.lock().unwrap();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(
        logged[0].contains("claim watcher failed to start (continuing without it)"),
        "{logged:?}"
    );
}

/// Finding 6b: host matching ignores case and resolves former peer names (`aka`
/// list in `bus/peers/`) so events from `leaf` match claims recorded under `LEAF`
/// or `old-leaf`.
#[test]
fn host_matching_handles_case_folding_and_peer_aka_aliases() {
    let Some(net) = TestNet::start("hub", &["leaf"], &[]) else {
        eprintln!("skipping: no agent-busd");
        return;
    };
    let hub = ClaimHost::on_bus(&net.hub, true);
    let leaf = ClaimHost::on_bus(net.leaf("leaf"), true);
    wait_reachable(&net.hub, "leaf", OP_STATUS);

    // Install `leaf`'s peer bundle (with `aka: ["old-leaf"]`) into `hub`'s
    // `bus_dir` so `canonical_host` resolves both `LEAF` and `old-leaf` -> `leaf`.
    let leaf_id = agent_bus::load_identity(net.leaf("leaf").dir.path(), "leaf").unwrap();
    let mut bundle = leaf_id.public_bundle("");
    bundle.aka = vec!["old-leaf".into()];
    agent_bus::init_identity(hub.env.ctx.cfg().bus_dir(), "hub").unwrap();
    agent_bus::trust_peer(hub.env.ctx.cfg().bus_dir(), bundle).unwrap();

    leaf.add_agent("w-case");
    leaf.add_agent("w-aka");
    let t_case = hub.create_task("uppercase host claim");
    let t_aka = hub.create_task("former host alias claim");
    hub.claim_self(&t_case.id, "w-case", "LEAF");
    hub.claim_self(&t_aka.id, "w-aka", "old-leaf");

    let mut changed_sub = net.hub.conn.subscribe(&subject_changed("hub")).unwrap();
    net.hub.conn.flush().unwrap();

    let (log, _lines) = vec_log();
    let watcher = ClaimWatcher::start(net.hub.connect(), Arc::clone(hub.svc()), log).unwrap();
    assert!(watcher.wait_reconciles(1, Duration::from_secs(5)));

    leaf.svc().cleanup("w-case").unwrap();
    leaf.svc().cleanup("w-aka").unwrap();
    leaf.env
        .ctx
        .bus_publisher()
        .flush(Duration::from_secs(2))
        .unwrap();

    wait_task_changed(&mut changed_sub, &t_case.id, Duration::from_secs(5), || {
        hub.show_task(&t_case.id).item.state == TaskState::Open
    });
    wait_task_changed(&mut changed_sub, &t_aka.id, Duration::from_secs(5), || {
        hub.show_task(&t_aka.id).item.state == TaskState::Open
    });
    assert_eq!(hub.show_task(&t_case.id).item.state, TaskState::Open);
    assert_eq!(hub.show_task(&t_aka.id).item.state, TaskState::Open);
    watcher.stop();
}
