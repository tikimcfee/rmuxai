//! End-to-end event-driven tests for Stage 4 session management & `agent restart`:
//! - `RestartController` (`OP_RESTART`): turn-boundary `processing -> idle -> /exit -> ended -> revive`
//!   bringing a stale agent from practice v1 to v2 while preserving `_launch_spec`.
//! - `--self` detached restart: subscribes & flushes BEFORE returning so the caller's
//!   `Stop -> idle` hook wakes the controller with zero race.
//! - Bulk `--stale-practice --dry-run`: orders `--self` last (detached), skips adopted &
//!   non-resumable backends, excludes fresh agents.
//! - Remote `OP_REVIVE` across linked `hub <-> leaf` buses (including refusal of remote
//!   `--skip-permissions`).
//! - `agent snapshot save|list|restore`, `agent handoff`, `agent compact`.
//! - Concurrent restart locking & `waiting` permission-prompt refusal without `--now`.
//!
//! Uses real linked `agent-busd` daemons and channels/bus events with ZERO wall-clock sleeps.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use agent_backend::Registry;
use agent_bus::{
    AGENT_CHANGE_SPAWNED, ALL_OPS, Context, DaemonConfig, StatusEvent, Time as BusTime,
    decode_agent_change, publish_status, serve_rpc, start_daemon, subject_lifecycle,
};
use agent_practice::snapshot::publish;
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, AGENT_STATUS_PROCESSING, AGENT_STATUS_WAITING,
    AgentService, STATE_KEY_PRACTICE_VER, STATE_KEY_RESTART_GEN, STATE_KEY_RESTART_STATE,
    STATE_KEY_SESSION_ID, STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT, SpawnOptions,
};
use agent_store::{Agent, StateEntry, Store, Time};
use agent_termd::{Ops, Session};
use tempfile::TempDir;

use super::bus_gone::stderr_log;
use super::bus_restart::RestartController;
use super::remote_ops::bus_handler_with_restart;
use super::root::{Ctx, SharedBuf, WarnPublisher, run_words};
use super::testenv::{busd_binary, socket_temp_dir, test_config};

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Fake agy screen matching `AgyBackend::at_prompt` with an empty input box so
/// `spawn`, `resume`, and `send_rebrief` observe prompt readiness immediately
/// with zero polling delay.
const FAKE_AGY_IDLE_SCREEN: &str = "\
────────────────────
> 
────────────────────
? for shortcuts
";

/// Channel-instrumented fake termd `Ops` that notifies test threads immediately
/// whenever a line (such as `/exit`, `/compact`, or a handoff prompt) is typed.
struct EventOps {
    sessions: Mutex<HashMap<String, bool>>,
    typed_tx: Mutex<mpsc::Sender<(String, String)>>,
    typed_log: Mutex<Vec<(String, String)>>,
}

impl EventOps {
    fn new() -> (Arc<Self>, mpsc::Receiver<(String, String)>) {
        let (tx, rx) = mpsc::channel();
        (
            Arc::new(Self {
                sessions: Mutex::new(HashMap::new()),
                typed_tx: Mutex::new(tx),
                typed_log: Mutex::new(Vec::new()),
            }),
            rx,
        )
    }

    fn record(&self, session: &str, text: &str) {
        self.typed_log
            .lock()
            .unwrap()
            .push((session.to_string(), text.to_string()));
        let _ = self
            .typed_tx
            .lock()
            .unwrap()
            .send((session.to_string(), text.to_string()));
    }

    fn remove_session(&self, session: &str) {
        self.sessions.lock().unwrap().remove(session);
    }
}

impl Ops for EventOps {
    fn namespace(&self) -> &str {
        "agents"
    }
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> anyhow::Result<()> {
        self.create_session_in(name, "", env)
    }
    fn create_session_in(
        &self,
        name: &str,
        _dir: &str,
        _env: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string(), true);
        Ok(())
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().remove(name);
        Ok(())
    }
    fn respawn_pane(&self, _session: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        Ok(self.sessions.lock().unwrap().contains_key(name))
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(self
            .sessions
            .lock()
            .unwrap()
            .keys()
            .map(|name| Session {
                name: name.clone(),
                ..Default::default()
            })
            .collect())
    }
    fn send_keys(&self, name: &str, keys: &str) -> anyhow::Result<()> {
        self.record(name, keys);
        Ok(())
    }
    fn send_special_key(&self, _name: &str, _key: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, name: &str, text: &str) -> anyhow::Result<()> {
        self.record(name, text);
        Ok(())
    }
    fn capture(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(FAKE_AGY_IDLE_SCREEN.to_string())
    }
    fn capture_styled(&self, _session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(FAKE_AGY_IDLE_SCREEN.to_string())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

fn write_file(base: &Path, rel: &str, content: &str) {
    let p = base.join(rel);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&p, content).unwrap();
}

fn seed_practice_store(root: &Path, rule_body: &str) {
    write_file(
        root,
        "practice.toml",
        "schema_version = 1\nstore_id = \"restart-test\"\n",
    );
    write_file(
        root,
        "rules/10-core.md",
        &format!(
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\n{rule_body}\n"
        ),
    );
    write_file(root, "INDEX.md", "# Index\n- rules/10-core.md\n");
}

fn write_agy_transcript(base: &Path, conv_id: &str) -> String {
    let path = base.join(format!(
        ".gemini/antigravity-cli/brain/{conv_id}/.system_generated/logs/transcript.jsonl"
    ));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let line = r#"{"step_index":0,"source":"USER_INPUT","type":"USER_INPUT","status":"DONE","created_at":"2026-12-08T10:00:00Z","content":"hello"}"#;
    fs::write(&path, format!("{line}\n")).unwrap();
    path.to_string_lossy().into_owned()
}

fn set_state(store: &Store, agent: &str, key: &str, value: &str) {
    store
        .set_state(&StateEntry {
            agent_name: agent.to_string(),
            key: key.to_string(),
            value: value.to_string(),
            updated_at: Time::now(),
        })
        .unwrap();
}

fn get_state(store: &Store, agent: &str, key: &str) -> String {
    store
        .get_state(agent, key)
        .unwrap()
        .map(|e| e.value)
        .unwrap_or_default()
}

fn wire_ctx(
    ctx: &mut Ctx,
    cfg: agent_base::config::Config,
    store: Arc<Store>,
    ops: Arc<dyn Ops>,
    svc: Arc<AgentService>,
    caller: &str,
) {
    let session = if caller.is_empty() {
        String::new()
    } else {
        cfg.session_name(caller)
    };
    ctx.base_cfg = Some(cfg.clone());
    ctx.set_cfg(cfg);
    ctx.set_store(store);
    ctx.set_termd(ops);
    ctx.set_service(svc);
    ctx.set_walk_panes(move || {
        let mut m = HashMap::new();
        if !session.is_empty() {
            m.insert(99991, session.clone());
        }
        Ok(m)
    });
    ctx.set_caller_chain(|| Ok(vec![99992, 99991]));
}

struct BusHost {
    _dir: TempDir,
    data: std::path::PathBuf,
    cfg: agent_base::config::Config,
    daemon: agent_bus::Daemon,
    conn: agent_bus::Conn,
    store: Arc<Store>,
    ops: Arc<EventOps>,
    svc: Arc<AgentService>,
    typed_rx: mpsc::Receiver<(String, String)>,
    restart_ctrl: Arc<RestartController>,
    rpc: agent_bus::RpcServer,
}

impl BusHost {
    fn start(
        host: &str,
        leaf_listen: &str,
        peer: Option<(&str, &agent_bus::PeerBundle)>,
    ) -> Option<Self> {
        let busd = busd_binary()?;
        let dir = socket_temp_dir(&format!("rs-{host}-"), "data/bus/bus.sock");
        let data = dir.path().join("data");
        let mut cfg = test_config(&data);
        cfg.host = host.to_string();
        cfg.ensure_dirs().unwrap();

        let _id = agent_bus::init_identity(cfg.bus_dir(), host).unwrap();
        if let Some((_, bundle)) = peer {
            agent_bus::trust_peer(cfg.bus_dir(), bundle.clone()).unwrap();
        }
        let remote_ops: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| s.to_string())
            .collect();
        let daemon = start_daemon(DaemonConfig {
            dir: cfg.bus_dir().into(),
            host: host.to_string(),
            leaf_listen: leaf_listen.to_string(),
            remote_ops: Some(remote_ops),
            busd_path: Some(busd),
        })
        .expect("start busd");
        let conn = agent_bus::connect_local(cfg.bus_dir(), host).unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let (ops, typed_rx) = EventOps::new();
        let mut svc = AgentService::new(
            cfg.clone(),
            Arc::clone(&store),
            Arc::clone(&ops) as Arc<dyn Ops>,
            Arc::new(Registry::new()),
            "test-build",
        );
        let bus_dir = cfg.bus_dir();
        let h_cl = host.to_string();
        svc.set_event_publisher(Some(Box::new(WarnPublisher(Arc::new(
            agent_bus::Publisher::new(Box::new(move || agent_bus::connect_local(&bus_dir, &h_cl))),
        )))));
        let svc = Arc::new(svc);

        let mut base_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
        wire_ctx(
            &mut base_ctx,
            cfg.clone(),
            Arc::clone(&store),
            Arc::clone(&ops) as Arc<dyn Ops>,
            Arc::clone(&svc),
            "",
        );
        let share = base_ctx.share().unwrap();
        let restart_ctrl =
            RestartController::new(host.to_string(), conn.clone(), share, stderr_log());
        let handler = Arc::new(
            bus_handler_with_restart(&base_ctx, true, Some(Arc::clone(&restart_ctrl))).unwrap(),
        );
        let rpc = serve_rpc(&conn, host, handler, ALL_OPS).unwrap();

        Some(Self {
            _dir: dir,
            data,
            cfg,
            daemon,
            conn,
            store,
            ops,
            svc,
            typed_rx,
            restart_ctrl,
            rpc,
        })
    }

    fn run_cli(&self, caller: &str, words: &[&str]) -> (anyhow::Result<()>, String, String) {
        let out = SharedBuf::default();
        let err = SharedBuf::default();
        let mut ctx = Ctx::new(out.writer(), err.writer());
        wire_ctx(
            &mut ctx,
            self.cfg.clone(),
            Arc::clone(&self.store),
            Arc::clone(&self.ops) as Arc<dyn Ops>,
            Arc::clone(&self.svc),
            caller,
        );
        let res = run_words(&mut ctx, words);
        (res, out.contents(), err.contents())
    }

    fn stop(self) {
        self.restart_ctrl.stop();
        self.rpc.stop();
        self.conn.close();
        self.daemon.shutdown();
    }
}

fn recv_typed_matching(
    rx: &mpsc::Receiver<(String, String)>,
    session: &str,
    needle: &str,
) -> String {
    let deadline = std::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !left.is_zero(),
            "timed out waiting for {needle:?} in {session}"
        );
        let (sess, text) = rx
            .recv_timeout(left)
            .expect("channel closed before expected typed line");
        if sess == session && text.contains(needle) {
            return text;
        }
    }
}

fn spawn_agy_with_transcript(
    host: &BusHost,
    name: &str,
    spawned_by: &str,
    skip_permissions: bool,
    handoff_doc: Option<&Path>,
) {
    let cwd = host.data.join(format!("work/{name}"));
    fs::create_dir_all(&cwd).unwrap();
    host.svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: name.to_string(),
                backend: "agy".to_string(),
                cwd: cwd.to_string_lossy().into_owned(),
                spawned_by: spawned_by.to_string(),
                model: "gemini-4-neon".to_string(),
                effort: "high".to_string(),
                skip_permissions,
                trust_workspace: skip_permissions,
                ..Default::default()
            },
        )
        .unwrap();
    let conv_id = format!("11111111-2222-4333-8444-{:012x}", name.len() * 7919 + 42);
    let transcript = write_agy_transcript(&host.data, &conv_id);
    set_state(&host.store, name, STATE_KEY_SESSION_ID, &conv_id);
    set_state(&host.store, name, STATE_KEY_TRANSCRIPT, &transcript);
    if let Some(doc) = handoff_doc {
        set_state(
            &host.store,
            name,
            agent_fleet::handoff::STATE_KEY_HANDOFF,
            &doc.to_string_lossy(),
        );
    }
}

#[test]
fn turn_boundary_restart_waits_for_idle_exits_and_relaunches_on_new_practice_ver() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Publish practice v1 and spawn worker with skip_permissions + handoff doc.
    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    let handoff_doc = host.data.join("handoff-worker.md");
    fs::write(&handoff_doc, "# Worker handoff\nNext step: verify v2.\n").unwrap();
    spawn_agy_with_transcript(&host, "worker", "lead@hub", true, Some(&handoff_doc));
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_PRACTICE_VER),
        "1"
    );

    // Drain initial spawn launch line from typed_rx.
    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");

    // Publish practice v2 -> worker is now stale (v1 < v2).
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();
    let agent = host.svc.agent("worker").unwrap();
    assert!(host.svc.agent_staleness(&agent, false).practice_stale);

    // Put worker mid-turn (`processing`).
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    // Invoke `agent restart worker --json` in a client thread (blocks until restarted).
    let cfg = host.cfg.clone();
    let store = Arc::clone(&host.store);
    let ops = Arc::clone(&host.ops);
    let svc = Arc::clone(&host.svc);
    let client = std::thread::spawn(move || {
        let out = SharedBuf::default();
        let err = SharedBuf::default();
        let mut ctx = Ctx::new(out.writer(), err.writer());
        wire_ctx(&mut ctx, cfg, store, ops as Arc<dyn Ops>, svc, "");
        let res = run_words(&mut ctx, &["restart", "worker", "--json"]);
        (res, out.contents(), err.contents())
    });

    // Wait via store/event for controller to enter `waiting_turn_end`? We can trigger
    // StatusEvent(idle) after confirming the controller armed its subscription:
    // watch `_restart_state` via a bus-independent readiness check OR even cleaner,
    // send a second restart? No — `RestartController` sets `_restart_state = "waiting_turn_end"`
    // strictly AFTER `subscribe_keys` + `flush_timeout`!
    agent_base::await_::until("controller armed waiting_turn_end", || {
        let st = get_state(&host.store, "worker", STATE_KEY_RESTART_STATE);
        (st.clone(), st == "waiting_turn_end")
    });

    // While still `processing`, `/exit` must NOT have been sent yet.
    assert!(
        host.typed_rx.try_recv().is_err(),
        "must not send /exit while agent is still processing"
    );

    // End the turn -> publish StatusEvent(idle) on the bus.
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Controller wakes immediately and sends `/exit`!
    recv_typed_matching(&host.typed_rx, &worker_sess, "/exit");

    // Simulate CLI clean exit -> record ended + remove session + publish StatusEvent(ended).
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&worker_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Client completes with RestartResponse!
    let (res, out, err) = client.join().unwrap();
    assert!(res.is_ok(), "restart failed: {res:?}\nerr: {err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["phase"], "restarted");
    assert_eq!(v["generation"], 1);
    assert_eq!(v["old_practice_ver"], 1);
    assert_eq!(v["new_practice_ver"], 2);

    // Verify upgraded practice_ver, preserved _launch_spec (--dangerously-skip-permissions),
    // and re-brief delivery.
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_PRACTICE_VER),
        "2"
    );
    assert_eq!(get_state(&host.store, "worker", STATE_KEY_RESTART_GEN), "1");
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "restarted"
    );
    let launch = fs::read_to_string(host.data.join("agents/worker/launch.sh")).unwrap();
    assert!(
        launch.contains("--dangerously-skip-permissions"),
        "persisted _launch_spec lost across restart: {launch}"
    );
    let rebrief = recv_typed_matching(&host.typed_rx, &worker_sess, "handoff-worker.md");
    assert!(rebrief.contains("handoff-worker.md"));

    host.stop();
}

#[test]
fn self_restart_detached_arms_watch_before_returning_and_catches_stop_idle() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "lead", "", true, None);
    let lead_sess = host.cfg.session_name("lead");
    let _ = recv_typed_matching(&host.typed_rx, &lead_sess, "launch.sh");

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    // Caller `lead` is mid-turn (`processing`).
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    // Subscribe to lifecycle events BEFORE `--self` so we observe AGENT_CHANGE_SPAWNED
    // when the detached controller finishes relaunching `lead` (zero sleeps).
    let mut lc_sub = host
        .conn
        .subscribe(&subject_lifecycle("hub", "lead"))
        .unwrap();
    host.conn.flush().unwrap();

    // `agent restart --self --no-brief --json` returns IMMEDIATELY after arming its watch!
    let (res, out, err) = host.run_cli("lead", &["restart", "--self", "--no-brief", "--json"]);
    assert!(res.is_ok(), "self restart failed: {res:?}\nerr: {err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["detached"], true);
    assert_eq!(v["phase"], "waiting_turn_end");
    assert_eq!(v["generation"], 1);

    // Concurrent second restart while first is in flight MUST be rejected cleanly.
    let (res2, _, _) = host.run_cli("lead", &["restart", "lead"]);
    assert!(
        res2.unwrap_err()
            .to_string()
            .contains("restart already in progress"),
        "expected concurrent restart lock error"
    );

    // Immediately emit Stop -> idle (zero delay after `--self` returned — proves zero race!).
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "lead".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Controller receives Stop -> idle and types `/exit`.
    recv_typed_matching(&host.typed_rx, &lead_sess, "/exit");

    // Emit ended -> controller relaunches `lead` onto practice v2!
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&lead_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "lead".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Wait event-driven for `AGENT_CHANGE_SPAWNED` on `lead`.
    let (wait_ctx, _cancel) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    loop {
        let msg = lc_sub
            .next_msg_ctx(&wait_ctx)
            .expect("timed out waiting for self-restarted spawned event");
        if let Ok(ev) = decode_agent_change(&msg)
            && ev.agent == "lead"
            && ev.change == AGENT_CHANGE_SPAWNED
        {
            break;
        }
    }
    let _ = lc_sub.unsubscribe();

    agent_base::await_::until("lead restart_state == restarted", || {
        let s = get_state(&host.store, "lead", STATE_KEY_RESTART_STATE);
        (s.clone(), s == "restarted")
    });
    assert_eq!(get_state(&host.store, "lead", STATE_KEY_PRACTICE_VER), "2");

    host.stop();
}

#[test]
fn stale_practice_dry_run_orders_self_last_and_skips_non_resumable_and_adopted() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "lead", "", false, None);
    spawn_agy_with_transcript(&host, "helper", "lead@hub", false, None);

    // Non-resumable aider agent (live, stale v1) + adopted claude agent (live, stale v1).
    let aider_sess = host.cfg.session_name("aider-bot");
    host.ops
        .create_session(&aider_sess, &HashMap::new())
        .unwrap();
    host.store
        .create_agent(&Agent {
            name: "aider-bot".into(),
            session_name: aider_sess,
            backend: "aider".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    set_state(&host.store, "aider-bot", STATE_KEY_PRACTICE_VER, "1");
    set_state(
        &host.store,
        "aider-bot",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    host.ops
        .create_session("user-term", &HashMap::new())
        .unwrap();
    host.store
        .create_agent(&Agent {
            name: "adopted-bot".into(),
            session_name: "user-term".into(),
            backend: "claude".into(),
            adopted: true,
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    set_state(&host.store, "adopted-bot", STATE_KEY_PRACTICE_VER, "1");
    set_state(
        &host.store,
        "adopted-bot",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    // Publish v2, then spawn `fresh` on v2.
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();
    spawn_agy_with_transcript(&host, "fresh", "lead@hub", false, None);
    assert_eq!(get_state(&host.store, "fresh", STATE_KEY_PRACTICE_VER), "2");

    let (res, out, err) = host.run_cli(
        "lead",
        &["restart", "--stale-practice", "--dry-run", "--json"],
    );
    assert!(res.is_ok(), "dry-run failed: {res:?}\nerr: {err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["dry_run"], true);
    let entries = v["entries"].as_array().unwrap();
    let names: Vec<&str> = entries
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert!(
        !names.contains(&"fresh"),
        "fresh agent must not be selected: {v}"
    );
    assert_eq!(
        entries.last().unwrap()["name"],
        "lead",
        "calling agent must be scheduled VERY LAST: {v}"
    );
    assert_eq!(entries.last().unwrap()["action"], "would-restart-self-last");
    assert_eq!(entries.last().unwrap()["detached"], true);

    let find = |n: &str| entries.iter().find(|e| e["name"] == n).unwrap();
    assert_eq!(find("aider-bot")["action"], "skip");
    assert_eq!(find("adopted-bot")["action"], "skip");
    assert!(
        find("helper")["action"]
            .as_str()
            .unwrap()
            .starts_with("would-"),
        "expected helper to be selected: {v}"
    );

    // Waiting-on-permission agent refused without --now.
    set_state(
        &host.store,
        "helper",
        STATE_KEY_STATUS,
        AGENT_STATUS_WAITING.as_str(),
    );
    let (res_w, _, _) = host.run_cli("lead", &["restart", "helper"]);
    assert!(
        res_w
            .unwrap_err()
            .to_string()
            .contains("waiting on a permission prompt"),
        "waiting agent must be refused without --now"
    );

    host.stop();
}

#[test]
fn remote_revive_over_bus_revives_ended_leaf_agent_and_refuses_remote_skip_permissions() {
    let Some(busd) = busd_binary() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let hub_dir = socket_temp_dir("rvh-", "data/bus/bus.sock");
    let leaf_dir = socket_temp_dir("rvl-", "data/bus/bus.sock");
    let hub_data = hub_dir.path().join("data");
    let leaf_data = leaf_dir.path().join("data");

    let mut hub_cfg = test_config(&hub_data);
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let mut leaf_cfg = test_config(&leaf_data);
    leaf_cfg.host = "leaf".into();
    leaf_cfg.ensure_dirs().unwrap();

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "leaf").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();

    let remote_ops: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(remote_ops.clone()),
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_cfg.bus_dir().into(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: Some(remote_ops),
        busd_path: Some(busd),
    })
    .unwrap();
    agent_base::await_::until("leaf linked", || {
        let n = hub_d.linked_peers();
        (format!("{n}"), n == 1)
    });

    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "leaf").unwrap();
    let leaf_store = Arc::new(Store::open(&leaf_cfg.database_path).unwrap());
    let (leaf_ops, _leaf_rx) = EventOps::new();
    let leaf_svc = Arc::new(AgentService::new(
        leaf_cfg.clone(),
        Arc::clone(&leaf_store),
        Arc::clone(&leaf_ops) as Arc<dyn Ops>,
        Arc::new(Registry::new()),
        "test-leaf",
    ));
    let mut leaf_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    wire_ctx(
        &mut leaf_ctx,
        leaf_cfg.clone(),
        Arc::clone(&leaf_store),
        Arc::clone(&leaf_ops) as Arc<dyn Ops>,
        Arc::clone(&leaf_svc),
        "",
    );
    let leaf_handler = Arc::new(bus_handler_with_restart(&leaf_ctx, true, None).unwrap());
    let leaf_rpc = serve_rpc(&leaf_conn, "leaf", leaf_handler, ALL_OPS).unwrap();

    // Create an ended agy agent on `leaf` with saved _launch_spec + handoff doc.
    let cwd = leaf_data.join("work/worker");
    fs::create_dir_all(&cwd).unwrap();
    leaf_svc
        .spawn(
            &Context::background(),
            SpawnOptions {
                name: "worker".into(),
                backend: "agy".into(),
                cwd: cwd.to_string_lossy().into_owned(),
                skip_permissions: true,
                ..Default::default()
            },
        )
        .unwrap();
    let leaf_conv = "22222222-3333-4444-8555-666666666666";
    let transcript = write_agy_transcript(&leaf_data, leaf_conv);
    let handoff = leaf_data.join("leaf-handoff.md");
    fs::write(&handoff, "# Leaf handoff\n").unwrap();
    set_state(&leaf_store, "worker", STATE_KEY_SESSION_ID, leaf_conv);
    set_state(&leaf_store, "worker", STATE_KEY_TRANSCRIPT, &transcript);
    set_state(
        &leaf_store,
        "worker",
        agent_fleet::handoff::STATE_KEY_HANDOFF,
        &handoff.to_string_lossy(),
    );
    set_state(
        &leaf_store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    leaf_ops.remove_session(&leaf_cfg.session_name("worker"));

    // Hub CLI context.
    let hub_store = Arc::new(Store::open(&hub_cfg.database_path).unwrap());
    let (hub_ops, _) = EventOps::new();
    let hub_svc = Arc::new(AgentService::new(
        hub_cfg.clone(),
        Arc::clone(&hub_store),
        Arc::clone(&hub_ops) as Arc<dyn Ops>,
        Arc::new(Registry::new()),
        "test-hub",
    ));
    let run_hub = |words: &[&str]| {
        let out = SharedBuf::default();
        let err = SharedBuf::default();
        let mut ctx = Ctx::new(out.writer(), err.writer());
        wire_ctx(
            &mut ctx,
            hub_cfg.clone(),
            Arc::clone(&hub_store),
            Arc::clone(&hub_ops) as Arc<dyn Ops>,
            Arc::clone(&hub_svc),
            "lead",
        );
        let res = run_words(&mut ctx, words);
        (res, out.contents(), err.contents())
    };

    // Remote --skip-permissions MUST be refused.
    let (err_res, _, _) = run_hub(&["revive", "worker@leaf", "--skip-permissions"]);
    assert!(
        err_res
            .unwrap_err()
            .to_string()
            .contains("--skip-permissions and --trust-workspace are refused"),
        "expected remote skip-permissions refusal"
    );

    // Remote revive succeeds over OP_REVIVE and preserves leaf's saved _launch_spec!
    let (ok_res, out, err) = run_hub(&["revive", "worker@leaf"]);
    assert!(
        ok_res.is_ok(),
        "remote revive failed: {ok_res:?}\nerr: {err}"
    );
    assert!(out.contains("Revived agent worker@leaf"), "out: {out}");
    assert!(out.contains("leaf-handoff.md"), "out: {out}");
    let leaf_launch = fs::read_to_string(leaf_data.join("agents/worker/launch.sh")).unwrap();
    assert!(
        leaf_launch.contains("--dangerously-skip-permissions"),
        "remote revive lost leaf's persisted _launch_spec: {leaf_launch}"
    );

    leaf_rpc.stop();
    leaf_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn snapshot_save_list_restore_and_handoff_and_compact() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Ended resumable agent + running agy agent + non-resumable aider agent.
    let stopped_sess = host.cfg.session_name("stopped");
    let runner_sess = host.cfg.session_name("runner");
    spawn_agy_with_transcript(&host, "stopped", "", true, None);
    set_state(
        &host.store,
        "stopped",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&stopped_sess);

    spawn_agy_with_transcript(&host, "runner", "", false, None);
    set_state(
        &host.store,
        "runner",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    let aider_sess = host.cfg.session_name("aider-bot");
    host.ops
        .create_session(&aider_sess, &HashMap::new())
        .unwrap();
    host.store
        .create_agent(&Agent {
            name: "aider-bot".into(),
            session_name: aider_sess,
            backend: "aider".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();

    // snapshot save
    let (res, out, err) = host.run_cli(
        "",
        &[
            "snapshot",
            "save",
            "--name",
            "pre-maint",
            "--note",
            "stage4 test",
            "--json",
        ],
    );
    assert!(res.is_ok(), "snapshot save failed: {res:?}\nerr: {err}");
    let saved: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(saved["id"], "pre-maint");
    assert_eq!(saved["agents"].as_array().unwrap().len(), 3);

    // snapshot list
    let (res, out, _) = host.run_cli("", &["snapshot", "list", "--json"]);
    assert!(res.is_ok());
    let list: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(list[0]["id"], "pre-maint");

    // snapshot restore (default dry-run) changes nothing.
    let (res, out, _) = host.run_cli("", &["snapshot", "restore", "pre-maint", "--json"]);
    assert!(res.is_ok());
    let dry: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["restored"], 1);
    assert_eq!(dry["skipped"], 2);
    assert!(!host.ops.session_exists(&stopped_sess).unwrap());

    // snapshot restore --apply revives `stopped`.
    let (res, out, err) = host.run_cli(
        "",
        &[
            "snapshot",
            "restore",
            "pre-maint",
            "--apply",
            "--no-brief",
            "--json",
        ],
    );
    assert!(
        res.is_ok(),
        "snapshot restore --apply failed: {res:?}\nout: {out}\nerr: {err}"
    );
    let applied: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(applied["dry_run"], false);
    assert_eq!(applied["restored"], 1);
    assert!(host.ops.session_exists(&stopped_sess).unwrap());

    // agent handoff --to <file> saves handoff state key and sends prompt.
    let handoff_dest = host.data.join("custom-handoff.md");
    let (res, out, err) = host.run_cli(
        "lead",
        &[
            "handoff",
            "runner",
            "--to",
            &handoff_dest.to_string_lossy(),
            "--json",
        ],
    );
    assert!(res.is_ok(), "handoff failed: {res:?}\nerr: {err}");
    let hv: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(hv["path"], handoff_dest.to_string_lossy().as_ref());
    assert_eq!(
        get_state(
            &host.store,
            "runner",
            agent_fleet::handoff::STATE_KEY_HANDOFF
        ),
        handoff_dest.to_string_lossy()
    );
    let typed = recv_typed_matching(&host.typed_rx, &runner_sess, "custom-handoff.md");
    assert!(typed.contains("[from "));

    // agent compact sends `/compact <focus>` cleanly (no sender tag on slash command!).
    let (res, out, err) = host.run_cli("", &["compact", "runner", "keep SHAs", "--json"]);
    assert!(res.is_ok(), "compact failed: {res:?}\nerr: {err}");
    let cv: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(cv["command"], "/compact keep SHAs");
    let typed_c = recv_typed_matching(&host.typed_rx, &runner_sess, "/compact keep SHAs");
    assert!(
        !typed_c.contains("[from "),
        "slash command must not be tagged with sender: {typed_c}"
    );

    // agent compact on aider fails cleanly.
    let (res_bad, _, _) = host.run_cli("", &["compact", "aider-bot"]);
    assert!(
        res_bad
            .unwrap_err()
            .to_string()
            .contains("does not support /compact")
    );

    host.stop();
}

#[test]
fn restart_with_handoff_writes_handoff_before_exit_and_rebriefs_from_it() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "worker", "lead@hub", false, None);
    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    let cfg = host.cfg.clone();
    let store = Arc::clone(&host.store);
    let ops = Arc::clone(&host.ops);
    let svc = Arc::clone(&host.svc);
    let client = std::thread::spawn(move || {
        let out = SharedBuf::default();
        let err = SharedBuf::default();
        let mut ctx = Ctx::new(out.writer(), err.writer());
        wire_ctx(&mut ctx, cfg, store, ops as Arc<dyn Ops>, svc, "lead");
        let res = run_words(&mut ctx, &["restart", "worker", "--with-handoff", "--json"]);
        (res, out.contents(), err.contents())
    });

    // Controller sends the handoff prompt targeting `<data_dir>/handoffs/worker.md`.
    let prompt = recv_typed_matching(&host.typed_rx, &worker_sess, "handoffs/worker.md");
    assert!(
        prompt.contains("Write a concise, current handoff brief"),
        "prompt: {prompt}"
    );

    // Simulate agent writing the handoff file and finishing its handoff turn.
    let auto_handoff = host.data.join("handoffs/worker.md");
    fs::write(&auto_handoff, "# Auto handoff\nReady to continue on v2.\n").unwrap();
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "processing".into(),
            event: "PreInvocation".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Now controller sends `/exit`, then relaunches once `ended` fires.
    recv_typed_matching(&host.typed_rx, &worker_sess, "/exit");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&worker_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: BusTime::now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    let (res, out, err) = client.join().unwrap();
    assert!(
        res.is_ok(),
        "restart --with-handoff failed: {res:?}\nerr: {err}"
    );
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["phase"], "restarted");
    assert_eq!(v["old_practice_ver"], 1);
    assert_eq!(v["new_practice_ver"], 2);
    assert!(
        v["handoff_path"]
            .as_str()
            .unwrap_or("")
            .ends_with("handoffs/worker.md"),
        "expected persisted auto-handoff path: {v}"
    );
    let rebrief = recv_typed_matching(&host.typed_rx, &worker_sess, "handoffs/worker.md");
    assert!(rebrief.contains("handoffs/worker.md"));

    host.stop();
}
