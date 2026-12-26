//! End-to-end event-driven tests for Stage 4 session management & `agent restart`:
//! - `RestartController` (`OP_RESTART`): turn-boundary `processing -> waiting -> processing -> idle -> /exit -> ended -> revive`
//!   bringing a stale agent from practice v1 to v2 while preserving `_launch_spec`,
//!   without cancelling on mid-turn permission prompts (M1) or acting on stale
//!   buffered `idle` events (M3), and surfacing restart state in `agent status -v` (M2).
//! - `--self` detached restart: subscribes & flushes BEFORE returning so the caller's
//!   `Stop -> idle` hook wakes the controller with zero race; startup reconciliation
//!   clears orphaned non-terminal phases to `"interrupted"` (M2).
//! - Bulk `--stale-practice`: dry-run orders `--self` last (detached), skips
//!   non-resumable backends, refuses bare `--fleet` without `--stale*`/`--all`, and
//!   detaches busy targets immediately (M7).
//! - Remote `OP_REVIVE` across linked `hub <-> leaf` buses: refuses remote
//!   `--skip-permissions`, preserves leaf `_launch_spec`, and preserves full
//!   vouched `[from lead@hub]` sender tag (M5).
//! - `agent compact` (busy guard + slash command; refusing busy target) and
//!   `agent state set` refusing internal `_launch_spec` (L3).
//! - `--with-handoff --handoff <new-file>` (L1) + `--apply-practice` failure before
//!   stopping (H1).
//!
//! Purely event-driven via real `agent-busd`, Zenoh `CHANGED_RESTART`/`follow_alive`
//! subscriptions, and channels — ZERO wall-clock sleeps and ZERO polling loops (M4).

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use agent_backend::Registry;
use agent_bus::{
    ALL_OPS, CHANGED_JOBS, CHANGED_RESTART, ChangedEvent, Context, DaemonConfig, StatusEvent,
    Subscription, Time as BusTime, decode_changed_event, publish_changed, publish_status,
    serve_rpc, start_daemon, subject_alive, subject_changed,
};
use agent_fleet::run as fleet_run;
use agent_practice::snapshot::publish;
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, AGENT_STATUS_PROCESSING, AGENT_STATUS_WAITING,
    AgentService, STATE_KEY_DETAIL, STATE_KEY_EVENT, STATE_KEY_PRACTICE_VER,
    STATE_KEY_RESTART_ERROR, STATE_KEY_RESTART_GEN, STATE_KEY_RESTART_STATE, STATE_KEY_SESSION_ID,
    STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT, SpawnOptions,
};
use agent_store::{Agent, Job, StateEntry, Store, Time};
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
    screens: Mutex<HashMap<String, String>>,
    capture_styled_err: Mutex<Option<String>>,
    on_pane_pids: Mutex<Option<Box<dyn FnMut() + Send>>>,
    typed_tx: Mutex<mpsc::Sender<(String, String)>>,
    typed_log: Mutex<Vec<(String, String)>>,
}

impl EventOps {
    fn new() -> (Arc<Self>, mpsc::Receiver<(String, String)>) {
        let (tx, rx) = mpsc::channel();
        (
            Arc::new(Self {
                sessions: Mutex::new(HashMap::new()),
                screens: Mutex::new(HashMap::new()),
                capture_styled_err: Mutex::new(None),
                on_pane_pids: Mutex::new(None),
                typed_tx: Mutex::new(tx),
                typed_log: Mutex::new(Vec::new()),
            }),
            rx,
        )
    }

    fn set_screen(&self, session: &str, text: &str) {
        self.screens
            .lock()
            .unwrap()
            .insert(session.to_string(), text.to_string());
    }

    fn set_capture_styled_err(&self, err: Option<&str>) {
        *self.capture_styled_err.lock().unwrap() = err.map(str::to_string);
    }

    fn set_on_pane_pids(&self, f: Option<Box<dyn FnMut() + Send>>) {
        *self.on_pane_pids.lock().unwrap() = f;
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
    fn capture(&self, session: &str, _lines: i32) -> anyhow::Result<String> {
        Ok(self
            .screens
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .unwrap_or_else(|| FAKE_AGY_IDLE_SCREEN.to_string()))
    }
    fn capture_styled(&self, session: &str, _lines: i32) -> anyhow::Result<String> {
        if let Some(ref msg) = *self.capture_styled_err.lock().unwrap() {
            anyhow::bail!("{msg}");
        }
        Ok(self
            .screens
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .unwrap_or_else(|| FAKE_AGY_IDLE_SCREEN.to_string()))
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        if let Some(ref mut cb) = *self.on_pane_pids.lock().unwrap() {
            cb();
        }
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
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, shell]\npriority: 10\n---\n\n# Core\n{rule_body}\n"
        ),
    );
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

/// Pure event-driven wait for a `CHANGED_RESTART` event matching `"<agent>:<phase>"`.
fn wait_restart_phase(sub: &mut Subscription, agent: &str, phase: &str) {
    let want = format!("{agent}:{phase}");
    let (ctx, _cancel) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    loop {
        let msg = sub
            .next_msg_ctx(&ctx)
            .unwrap_or_else(|e| panic!("timed out waiting for restart phase {want}: {e:#}"));
        if let Ok(ev) = decode_changed_event(&msg)
            && ev.what == CHANGED_RESTART
            && ev.id == want
        {
            return;
        }
    }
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
        svc.set_trust_prompt_timing(1, Duration::ZERO);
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
        let handler =
            Arc::new(bus_handler_with_restart(&base_ctx, Some(Arc::clone(&restart_ctrl))).unwrap());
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
    let hash = name.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        h.wrapping_mul(0x100000001b3) ^ u64::from(b)
    }) & 0xffff_ffff_ffff;
    let conv_id = format!("11111111-2222-4333-8444-{hash:012x}");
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
fn turn_boundary_restart_survives_waiting_prompt_re_verifies_idle_and_upgrades_practice_ver() {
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

    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");

    // Publish practice v2 -> worker is now stale (v1 < v2).
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();
    let agent = host.svc.agent("worker").unwrap();
    assert!(host.svc.agent_staleness(&agent, false).practice_stale);

    // Put worker mid-turn (`processing`).
    let stale_prev_turn_at =
        BusTime::from_timestamp_offset(Time::now().timestamp(), Time::now().offset())
            - jiff::SignedDuration::from_secs(5);
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    // Subscribe to `CHANGED_RESTART` BEFORE invoking restart (pure event-driven wait, zero polling!).
    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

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

    // Event-driven wait for controller to arm `waiting_turn_end`.
    wait_restart_phase(&mut changed_sub, "worker", "waiting_turn_end");

    // M3: a stale `idle` stamped before the current status must be ignored!
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: stale_prev_turn_at,
            ..Default::default()
        },
    )
    .unwrap();
    // M1: a mid-turn `waiting` permission prompt must NOT cancel the restart!
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "waiting".into(),
            event: "PreToolUse".into(),
            detail: "Bash: cargo test".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    // Prompt answered -> resumes processing.
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "processing".into(),
            event: "PostToolUse".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Still processing -> `/exit` must NOT have been sent yet.
    assert!(
        host.typed_rx.try_recv().is_err(),
        "must not send /exit while stale idle or waiting prompt arrived"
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
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Controller re-verifies idle and sends `/exit`!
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
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    let (res, out, err) = client.join().unwrap();
    assert!(res.is_ok(), "restart failed: {res:?}\nerr: {err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["phase"], "restarted");
    assert_eq!(v["generation"], 1);
    assert_eq!(v["old_practice_ver"], 1);
    assert_eq!(v["new_practice_ver"], 2);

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

    // M2: `agent status worker -v` surfaces restart phase & gen.
    let (st_res, st_out, _) = host.run_cli("", &["status", "worker", "-v"]);
    assert!(st_res.is_ok());
    assert!(
        st_out.contains("restart: restarted (gen 1)"),
        "status -v missing restart line:\n{st_out}"
    );

    let _ = changed_sub.unsubscribe();
    host.stop();
}

#[test]
fn self_restart_detached_catches_stop_idle_and_reconciles_orphaned_phases_on_bus_start() {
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

    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    // Subscribe to `CHANGED_RESTART` BEFORE `--self` (pure event-driven, zero polling!).
    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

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

    // Immediately emit Stop -> idle (zero delay after `--self` returned -> proves zero race!).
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
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    recv_typed_matching(&host.typed_rx, &lead_sess, "/exit");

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
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Pure event-driven wait for `lead:restarted`!
    wait_restart_phase(&mut changed_sub, "lead", "restarted");
    assert_eq!(get_state(&host.store, "lead", STATE_KEY_PRACTICE_VER), "2");

    // M2: Startup reconciliation marks any orphaned non-terminal `_restart_state`
    // as `"interrupted"` when a new `RestartController` starts.
    set_state(
        &host.store,
        "lead",
        STATE_KEY_RESTART_STATE,
        "waiting_turn_end",
    );
    let mut ctx2 = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    wire_ctx(
        &mut ctx2,
        host.cfg.clone(),
        Arc::clone(&host.store),
        Arc::clone(&host.ops) as Arc<dyn Ops>,
        Arc::clone(&host.svc),
        "",
    );
    let ctrl2 = RestartController::new(
        "hub".to_string(),
        host.conn.clone(),
        ctx2.share().unwrap(),
        stderr_log(),
    );
    assert_eq!(
        get_state(&host.store, "lead", STATE_KEY_RESTART_STATE),
        "interrupted"
    );
    assert_eq!(
        get_state(&host.store, "lead", STATE_KEY_RESTART_ERROR),
        "interrupted by previous bus exit"
    );
    ctrl2.stop();

    let _ = changed_sub.unsubscribe();
    host.stop();
}

#[test]
fn stale_practice_dry_run_orders_self_last_detaches_busy_and_refuses_bare_fleet() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "lead", "", false, None);
    spawn_agy_with_transcript(&host, "helper", "lead@hub", false, None);
    set_state(
        &host.store,
        "helper",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    // Non-resumable custom agent (live, stale v1).
    let custom_sess = host.cfg.session_name("custom-bot");
    host.ops
        .create_session(&custom_sess, &HashMap::new())
        .unwrap();
    host.store
        .create_agent(&Agent {
            name: "custom-bot".into(),
            session_name: custom_sess,
            backend: "custom-cli".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    set_state(&host.store, "custom-bot", STATE_KEY_PRACTICE_VER, "1");
    set_state(
        &host.store,
        "custom-bot",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    // Publish v2, then spawn `fresh` on v2.
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();
    spawn_agy_with_transcript(&host, "fresh", "lead@hub", false, None);
    assert_eq!(get_state(&host.store, "fresh", STATE_KEY_PRACTICE_VER), "2");

    // M7: bare `--fleet` without `--stale*` or `--all` must be refused.
    let (res_bare, _, _) = host.run_cli("lead", &["restart", "--fleet"]);
    assert!(
        res_bare
            .unwrap_err()
            .to_string()
            .contains("require a selector"),
        "bare --fleet must require --stale* or --all"
    );

    // M7: dry-run schedules busy `helper` as detached and puts `lead` (`--self`) VERY LAST.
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
    assert_eq!(find("custom-bot")["action"], "skip");
    assert_eq!(find("helper")["action"], "would-schedule-turn-end");
    assert_eq!(find("helper")["detached"], true);

    // Waiting-on-permission agent refused synchronously without --now.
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

    // L3: `agent state set` refuses internal `_launch_spec`.
    let (res_spec, _, _) = host.run_cli(
        "",
        &[
            "state",
            "set",
            "helper",
            "_launch_spec",
            r#"{"skip_permissions":true}"#,
        ],
    );
    assert!(
        res_spec
            .unwrap_err()
            .to_string()
            .contains("managed internally"),
        "state set must refuse _launch_spec"
    );

    host.stop();
}

#[test]
fn remote_revive_preserves_launch_spec_vouched_sender_host_and_refuses_skip_permissions() {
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
    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    // Event-driven link and ops readiness via `follow_alive` on leaf's alive key.
    let mut leaf_alive_sub = hub_conn.follow_alive(&subject_alive("leaf")).unwrap();
    hub_conn.flush().unwrap();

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

    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "leaf").unwrap();
    let leaf_store = Arc::new(Store::open(&leaf_cfg.database_path).unwrap());
    let (leaf_ops, leaf_rx) = EventOps::new();
    let mut leaf_svc = AgentService::new(
        leaf_cfg.clone(),
        Arc::clone(&leaf_store),
        Arc::clone(&leaf_ops) as Arc<dyn Ops>,
        Arc::new(Registry::new()),
        "test-leaf",
    );
    leaf_svc.set_trust_prompt_timing(1, Duration::ZERO);
    let leaf_svc = Arc::new(leaf_svc);
    let mut leaf_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    wire_ctx(
        &mut leaf_ctx,
        leaf_cfg.clone(),
        Arc::clone(&leaf_store),
        Arc::clone(&leaf_ops) as Arc<dyn Ops>,
        Arc::clone(&leaf_svc),
        "",
    );
    let leaf_handler = Arc::new(bus_handler_with_restart(&leaf_ctx, None).unwrap());
    let leaf_rpc = serve_rpc(&leaf_conn, "leaf", leaf_handler, ALL_OPS).unwrap();
    // Declared after the ops, as `agent bus run` does: the hub that sees `leaf` alive has
    // its ops already. The other way round the revive below can find no bus on `leaf`.
    let _leaf_alive = leaf_conn.declare_alive(&subject_alive("leaf")).unwrap();
    let (link_ctx, _c) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    let _ = leaf_alive_sub
        .next_msg_ctx(&link_ctx)
        .expect("timed out waiting for leaf alive liveliness event");
    let _ = leaf_alive_sub.unsubscribe();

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
    let leaf_worker_sess = leaf_cfg.session_name("worker");
    leaf_ops.remove_session(&leaf_worker_sess);

    // Remote revive succeeds over OP_REVIVE, preserves leaf's `_launch_spec`,
    // AND tags the re-brief `[from lead@hub]` (NOT `[from lead@leaf]`, M5)!
    let rpc = agent_bus::RpcClient::new(hub_conn.clone(), Duration::from_secs(10));
    let resp = rpc
        .revive(
            &agent_bus::Context::background(),
            &agent_bus::AgentRef::new("worker", "leaf"),
            agent_bus::ReviveRequest {
                agent: "worker".into(),
                handoff: String::new(),
                no_brief: false,
                revived_by: "lead@hub".into(),
            },
        )
        .expect("remote OP_REVIVE failed");
    assert!(
        resp.handoff_path.contains("leaf-handoff.md"),
        "resp: {resp:?}"
    );
    let leaf_launch = fs::read_to_string(leaf_data.join("agents/worker/launch.sh")).unwrap();
    assert!(
        leaf_launch.contains("--dangerously-skip-permissions"),
        "remote revive lost leaf's persisted _launch_spec: {leaf_launch}"
    );
    let rebrief = recv_typed_matching(&leaf_rx, &leaf_worker_sess, "leaf-handoff.md");
    assert!(
        rebrief.contains("[from lead@hub]"),
        "M5: remote revive sender tag must name hub, not leaf: {rebrief}"
    );

    leaf_rpc.stop();
    leaf_conn.close();
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn handoff_no_dangling_key_and_compact_guards_busy() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let runner_sess = host.cfg.session_name("runner");

    spawn_agy_with_transcript(&host, "runner", "", false, None);
    set_state(
        &host.store,
        "runner",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    // Non-resumable custom agent.
    let custom_sess = host.cfg.session_name("custom-bot");
    host.ops
        .create_session(&custom_sess, &HashMap::new())
        .unwrap();
    host.store
        .create_agent(&Agent {
            name: "custom-bot".into(),
            session_name: custom_sess,
            backend: "custom-cli".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();

    // agent compact refuses busy target (M8) and sends `/compact <focus>` cleanly when idle!
    set_state(
        &host.store,
        "runner",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    let (res_busy, _, _) = host.run_cli("", &["compact", "runner"]);
    assert!(
        res_busy.unwrap_err().to_string().contains("processing"),
        "compact must refuse busy target"
    );
    set_state(
        &host.store,
        "runner",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    let (res, out, err) = host.run_cli("", &["compact", "runner", "keep SHAs", "--json"]);
    assert!(res.is_ok(), "compact failed: {res:?}\nerr: {err}");
    let cv: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(cv["command"], "/compact keep SHAs");
    let typed_c = recv_typed_matching(&host.typed_rx, &runner_sess, "/compact keep SHAs");
    assert!(
        !typed_c.contains("[from "),
        "slash command must not be tagged with sender: {typed_c}"
    );

    // agent compact on custom-cli fails cleanly.
    let (res_bad, _, _) = host.run_cli("", &["compact", "custom-bot"]);
    assert!(
        res_bad
            .unwrap_err()
            .to_string()
            .contains("does not support /compact")
    );

    host.stop();
}

#[test]
fn restart_with_handoff_allows_new_path_and_writes_before_exit() {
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

    // L1: pass a non-existent `--handoff` path alongside `--with-handoff` -> accepted!
    let new_handoff = host.data.join("fresh-handoff.md");
    assert!(!new_handoff.exists());
    let new_handoff_str = new_handoff.to_string_lossy().into_owned();

    let cfg = host.cfg.clone();
    let store = Arc::clone(&host.store);
    let ops = Arc::clone(&host.ops);
    let svc = Arc::clone(&host.svc);
    let h_arg = new_handoff_str.clone();
    let client = std::thread::spawn(move || {
        let out = SharedBuf::default();
        let err = SharedBuf::default();
        let mut ctx = Ctx::new(out.writer(), err.writer());
        wire_ctx(&mut ctx, cfg, store, ops as Arc<dyn Ops>, svc, "");
        let res = run_words(
            &mut ctx,
            &[
                "restart",
                "worker",
                "--with-handoff",
                "--handoff",
                &h_arg,
                "--json",
            ],
        );
        (res, out.contents(), err.contents())
    });

    // Controller sends the handoff prompt targeting `fresh-handoff.md`.
    let prompt = recv_typed_matching(&host.typed_rx, &worker_sess, "fresh-handoff.md");
    assert!(
        prompt.contains("Write a concise, current handoff brief"),
        "prompt: {prompt}"
    );

    // Simulate agent writing the handoff file and finishing its handoff turn.
    fs::write(&new_handoff, "# Auto handoff\nReady to continue on v2.\n").unwrap();
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "processing".into(),
            event: "PreInvocation".into(),
            at: agent_bus::time_now(),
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
            at: agent_bus::time_now(),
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
            at: agent_bus::time_now(),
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
    assert_eq!(v["handoff_path"], new_handoff_str);
    let rebrief = recv_typed_matching(&host.typed_rx, &worker_sess, "fresh-handoff.md");
    assert!(rebrief.contains("fresh-handoff.md"));

    host.stop();
}

#[test]
fn bus_stop_cancels_pre_exit_as_interrupted_and_completes_post_exit_relaunch() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Spawn requester `lead` plus three targets covering every cancellation path:
    // - `worker`: busy (`processing`), detached -> bus stop cancels pre-`/exit` -> `interrupted`
    // - `worker2`: idle, detached -> `/exit` already sent when bus stop begins -> finishes exit & relaunches (`restarted`, H1)
    // - `worker3`: busy (`processing`), synchronous RPC -> `rpc_ctx` canceled pre-`/exit` -> `interrupted`
    spawn_agy_with_transcript(&host, "lead", "", false, None);
    let lead_sess = host.cfg.session_name("lead");
    let _ = recv_typed_matching(&host.typed_rx, &lead_sess, "launch.sh");
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    spawn_agy_with_transcript(&host, "worker", "lead@hub", false, None);
    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    spawn_agy_with_transcript(&host, "worker2", "lead@hub", false, None);
    let worker2_sess = host.cfg.session_name("worker2");
    let _ = recv_typed_matching(&host.typed_rx, &worker2_sess, "launch.sh");
    set_state(
        &host.store,
        "worker2",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    spawn_agy_with_transcript(&host, "worker3", "lead@hub", false, None);
    let worker3_sess = host.cfg.session_name("worker3");
    let _ = recv_typed_matching(&host.typed_rx, &worker3_sess, "launch.sh");
    set_state(
        &host.store,
        "worker3",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // 1. Synchronous cancel path (J1): cancel `rpc_ctx` while `worker3` waits for turn end.
    let (sync_ctx, sync_cancel) = Context::with_cancel(&Context::background());
    let ctrl_sync = Arc::clone(&host.restart_ctrl);
    let sync_handle = std::thread::spawn(move || {
        ctrl_sync.handle(
            &sync_ctx,
            agent_bus::RestartRequest {
                agent: "worker3".into(),
                detach: false,
                requested_by: "lead@hub".into(),
                ..Default::default()
            },
        )
    });
    wait_restart_phase(&mut changed_sub, "worker3", "waiting_turn_end");
    sync_cancel.cancel();
    let sync_res = sync_handle.join().unwrap();
    assert!(
        sync_res.as_ref().is_err_and(agent_bus::is_canceled),
        "sync restart cancel should return Canceled error chain: {sync_res:?}"
    );
    assert_eq!(
        get_state(&host.store, "worker3", STATE_KEY_RESTART_STATE),
        "interrupted",
        "sync cancel must record interrupted, not failed or stale waiting_turn_end"
    );
    wait_restart_phase(&mut changed_sub, "worker3", "interrupted");

    // 2. Schedule both detached restarts as `lead`.
    let (res1, out1, err1) = host.run_cli("lead", &["restart", "worker", "--detach"]);
    assert!(
        res1.is_ok(),
        "restart worker --detach failed: {res1:?}\n{err1}"
    );
    assert!(
        out1.contains("It will restart at its next turn boundary (waiting on active turn)."),
        "non-self detached restart should name what it is waiting on: {out1}"
    );

    let (res2, out2, err2) = host.run_cli("lead", &["restart", "worker2", "--detach"]);
    assert!(
        res2.is_ok(),
        "restart worker2 --detach failed: {res2:?}\n{err2}"
    );
    assert!(
        out2.contains("Scheduled turn-boundary restart for worker2"),
        "{out2}"
    );

    // Wait deterministically until `worker2` has crossed the `/exit` commit point.
    recv_typed_matching(&host.typed_rx, &worker2_sess, "/exit");

    // Trigger bus shutdown on a helper thread: `stop()` cancels `stop_ctx` immediately
    // (canceling `worker` in `waiting_turn_end`) and joins workers while `worker2`
    // completes its exit and H1 relaunch on an independent context.
    let ctrl_stop = Arc::clone(&host.restart_ctrl);
    let stop_thread = std::thread::spawn(move || ctrl_stop.stop());

    // Wait for `worker` to record `interrupted` first — proving `stop_ctx` is canceled
    // BEFORE `worker2` reports `ended`!
    wait_restart_phase(&mut changed_sub, "worker", "interrupted");

    // Now deliver `worker2`'s `ended` event after bus stop has already canceled `stop_ctx`.
    set_state(
        &host.store,
        "worker2",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&worker2_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker2".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // `worker2` must relaunch cleanly (H1: never stranded after `/exit`), allowing `stop()` to finish.
    let _ = recv_typed_matching(&host.typed_rx, &worker2_sess, "launch.sh");
    stop_thread.join().unwrap();

    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "interrupted",
        "bus stop during wait_for_turn_end must record interrupted, not failed"
    );
    assert_eq!(
        get_state(&host.store, "worker2", STATE_KEY_RESTART_STATE),
        "restarted",
        "bus stop after /exit must still complete H1 relaunch, never strand worker2"
    );

    // Confirm `worker2:restarted` arrived and NO `:failed` phase was ever emitted (J3).
    wait_restart_phase(&mut changed_sub, "worker2", "restarted");
    while let Some(msg) = changed_sub.try_next() {
        if let Ok(ev) = decode_changed_event(&msg)
            && ev.what == CHANGED_RESTART
        {
            assert!(
                !ev.id.ends_with(":failed"),
                "unexpected failed CHANGED_RESTART event: {}",
                ev.id
            );
        }
    }

    // Check BOTH typed output and stored message table for `lead` (J2):
    // - positive control: `worker2`'s completed relaunch notified `lead`
    // - negative check: `worker`'s bus-stop cancel produced ZERO failure messages
    let lead_typed: Vec<String> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .filter(|(s, _)| s == &lead_sess)
        .map(|(_, t)| t.clone())
        .collect();
    assert!(
        lead_typed
            .iter()
            .any(|m| m.contains("restart worker2 (gen 1): restarted")),
        "expected completion notice for worker2 on lead: {lead_typed:?}"
    );
    assert!(
        lead_typed.iter().all(|m| !m.contains("failed")),
        "bus-stop cancel must not type a failure notice to requester: {lead_typed:?}"
    );
    let stored_lead_msgs = host.store.list_messages("lead", 50).unwrap();
    assert!(
        stored_lead_msgs
            .iter()
            .all(|m| !m.content.contains("failed")),
        "bus-stop cancel must not record/hold a failure message for requester: {stored_lead_msgs:?}"
    );

    host.stop();
}

#[test]
fn restart_skips_missing_cwd_before_exit_without_stranding_agent() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let src = host.data.join("practice-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "lead", "", false, None);
    let lead_sess = host.cfg.session_name("lead");
    let _ = recv_typed_matching(&host.typed_rx, &lead_sess, "launch.sh");
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    // `deadcwd`: idle agent whose worktree is deleted BEFORE restart is invoked.
    spawn_agy_with_transcript(&host, "deadcwd", "lead@hub", false, None);
    let deadcwd_sess = host.cfg.session_name("deadcwd");
    let _ = recv_typed_matching(&host.typed_rx, &deadcwd_sess, "launch.sh");
    set_state(
        &host.store,
        "deadcwd",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "deadcwd", STATE_KEY_PRACTICE_VER, "1");
    let deadcwd_dir = host.data.join("work/deadcwd");
    fs::remove_dir_all(&deadcwd_dir).unwrap();

    // `midturn`: busy agent whose worktree exists when restart is scheduled,
    // then is deleted BEFORE its turn finishes.
    spawn_agy_with_transcript(&host, "midturn", "lead@hub", false, None);
    let midturn_sess = host.cfg.session_name("midturn");
    let _ = recv_typed_matching(&host.typed_rx, &midturn_sess, "launch.sh");
    set_state(
        &host.store,
        "midturn",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "midturn", STATE_KEY_PRACTICE_VER, "1");

    // Publish v2 so `deadcwd` and `midturn` are stale on practice while `lead` is fresh.
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();
    set_state(&host.store, "lead", STATE_KEY_PRACTICE_VER, "2");

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // 1. Single-agent dry-run reports `skip` with the missing-cwd reason.
    let (res, out, err) = host.run_cli("lead", &["restart", "deadcwd", "--dry-run"]);
    assert!(res.is_ok(), "dry-run failed: {res:?}\n{err}");
    assert!(
        out.contains("skip") && out.contains("no longer a directory"),
        "single dry-run should skip missing cwd: {out}"
    );

    // 2. Single-agent live restart (including `--now`) skips without sending `/exit`.
    for extra in [&[][..], &["--now"][..]] {
        let mut args = vec!["restart", "deadcwd"];
        args.extend_from_slice(extra);
        let (res, out, err) = host.run_cli("lead", &args);
        assert!(
            res.is_ok(),
            "restart deadcwd {extra:?} failed: {res:?}\n{err}"
        );
        assert!(
            out.contains("Skipped deadcwd") && out.contains("no longer a directory"),
            "expected Skipped output for deadcwd ({extra:?}), got: {out}"
        );
    }

    // 3. Bulk `--stale-practice --dry-run` skips `deadcwd` while scheduling `midturn`.
    let (res, out, err) = host.run_cli("lead", &["restart", "--stale-practice", "--dry-run"]);
    assert!(res.is_ok(), "bulk dry-run failed: {res:?}\n{err}");
    assert!(
        out.contains("deadcwd@hub") && out.contains("no longer a directory"),
        "bulk dry-run should report deadcwd skipped: {out}"
    );
    assert!(
        out.contains("1 skipped"),
        "bulk dry-run summary should count 1 skipped: {out}"
    );

    // 4. Bulk live `--stale-practice` skips `deadcwd` and schedules `midturn` detached.
    let (res, out, err) = host.run_cli("lead", &["restart", "--stale-practice"]);
    assert!(res.is_ok(), "bulk restart failed: {res:?}\n{err}");
    assert!(
        out.contains("deadcwd@hub") && out.contains("1 skipped"),
        "bulk live should skip deadcwd: {out}"
    );
    wait_restart_phase(&mut changed_sub, "midturn", "waiting_turn_end");

    // Now delete `midturn`'s working directory BEFORE its turn ends, then deliver `idle`.
    let midturn_dir = host.data.join("work/midturn");
    fs::remove_dir_all(&midturn_dir).unwrap();
    set_state(
        &host.store,
        "midturn",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "midturn".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Controller must re-check cwd before `/exit`, transition to `skipped`,
    // notify requester `lead`, and never type `/exit` into either `deadcwd` or `midturn`.
    wait_restart_phase(&mut changed_sub, "midturn", "skipped");
    let notice = recv_typed_matching(&host.typed_rx, &lead_sess, "skipped");
    assert!(
        notice.contains("restart midturn") && notice.contains("no longer a directory"),
        "requester lead should be notified with skip reason: {notice:?}"
    );
    assert_eq!(
        get_state(&host.store, "midturn", STATE_KEY_RESTART_STATE),
        "skipped"
    );

    let typed = host.ops.typed_log.lock().unwrap().clone();
    assert!(
        !typed
            .iter()
            .any(|(s, t)| (s == &deadcwd_sess || s == &midturn_sess) && t.contains("/exit")),
        "restart must never send /exit when target cwd is missing: {typed:?}"
    );
    assert!(
        host.ops
            .sessions
            .lock()
            .unwrap()
            .contains_key(&deadcwd_sess)
            && host
                .ops
                .sessions
                .lock()
                .unwrap()
                .contains_key(&midturn_sess),
        "skipped agents' sessions must remain alive"
    );

    host.stop();
}

#[test]
fn restart_waits_for_running_jobs_and_background_tasks_and_surfaces_waiting_and_failures() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    // `jobworker`: idle, stale v1, but owns a live `agent run` job (`check.sh`).
    spawn_agy_with_transcript(&host, "jobworker", "", false, None);
    let job_sess = host.cfg.session_name("jobworker");
    let _ = recv_typed_matching(&host.typed_rx, &job_sess, "launch.sh");
    set_state(
        &host.store,
        "jobworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "jobworker", STATE_KEY_PRACTICE_VER, "1");

    let my_pid = std::process::id() as i64;
    let my_start = fleet_run::process_start(my_pid).unwrap_or_default();
    let mut live_job = Job {
        script: "/tmp/check.sh".into(),
        path: "/tmp/check.sh".into(),
        by: "jobworker".into(),
        host: "hub".into(),
        cwd: host.data.to_string_lossy().into_owned(),
        pid: 0,
        runner_pid: my_pid,
        runner_start: my_start,
        started_at: Time::now(),
        ..Default::default()
    };
    host.store.create_job(&mut live_job).unwrap();
    let job_id = live_job.id;

    // `bgworker`: stale v1, processing with Stop + running background tasks.
    spawn_agy_with_transcript(&host, "bgworker", "", false, None);
    let bg_sess = host.cfg.session_name("bgworker");
    let _ = recv_typed_matching(&host.typed_rx, &bg_sess, "launch.sh");
    set_state(
        &host.store,
        "bgworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "bgworker", STATE_KEY_EVENT, "Stop");
    set_state(
        &host.store,
        "bgworker",
        STATE_KEY_DETAIL,
        "turn finished, 2 background task(s) running",
    );
    set_state(&host.store, "bgworker", STATE_KEY_PRACTICE_VER, "1");

    // `failedworker` & `interruptedworker`: fresh v2 (not stale), with prior restart failures.
    spawn_agy_with_transcript(&host, "failedworker", "", false, None);
    let failed_sess = host.cfg.session_name("failedworker");
    let _ = recv_typed_matching(&host.typed_rx, &failed_sess, "launch.sh");
    set_state(
        &host.store,
        "failedworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "failedworker", STATE_KEY_PRACTICE_VER, "2");
    set_state(&host.store, "failedworker", STATE_KEY_RESTART_GEN, "5");
    set_state(
        &host.store,
        "failedworker",
        STATE_KEY_RESTART_STATE,
        "failed",
    );
    set_state(
        &host.store,
        "failedworker",
        STATE_KEY_RESTART_ERROR,
        "exit timed out after 60s",
    );

    spawn_agy_with_transcript(&host, "interruptedworker", "", false, None);
    let intr_sess = host.cfg.session_name("interruptedworker");
    let _ = recv_typed_matching(&host.typed_rx, &intr_sess, "launch.sh");
    set_state(
        &host.store,
        "interruptedworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(
        &host.store,
        "interruptedworker",
        STATE_KEY_PRACTICE_VER,
        "2",
    );
    set_state(&host.store, "interruptedworker", STATE_KEY_RESTART_GEN, "6");
    set_state(
        &host.store,
        "interruptedworker",
        STATE_KEY_RESTART_STATE,
        "interrupted",
    );
    set_state(
        &host.store,
        "interruptedworker",
        STATE_KEY_RESTART_ERROR,
        "interrupted by bus shutdown",
    );

    // Publish v2 so `jobworker` and `bgworker` are stale while `failedworker`/`interruptedworker` are fresh.
    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    // 1. `agent fleet` flags both failed and interrupted restarts.
    let (res, fleet_out, err) = host.run_cli("", &["fleet", "--host", "hub"]);
    assert!(res.is_ok(), "fleet failed: {res:?}\n{err}");
    assert!(
        fleet_out.contains("restart failed (gen 5): exit timed out after 60s"),
        "fleet must flag failed restart:\n{fleet_out}"
    );
    assert!(
        fleet_out.contains("restart interrupted (gen 6): interrupted by bus shutdown"),
        "fleet must flag interrupted restart:\n{fleet_out}"
    );

    // 2. `agent restart --stale-practice --dry-run` names what each waiting agent waits on
    // AND surfaces prior recorded restart failures/interruptions even for non-stale agents.
    let (res, dry_out, err) = host.run_cli("", &["restart", "--stale-practice", "--dry-run"]);
    assert!(res.is_ok(), "dry-run failed: {res:?}\n{err}");
    assert!(
        dry_out.contains("would-wait-for-jobs")
            && dry_out.contains(&format!("waiting on job #{job_id} (check.sh)")),
        "dry-run must show job wait reason:\n{dry_out}"
    );
    assert!(
        dry_out.contains("would-schedule-turn-end")
            && dry_out.contains("waiting on turn finished, 2 background task(s) running"),
        "dry-run must show background task wait reason:\n{dry_out}"
    );
    assert!(
        dry_out.contains("Recorded restart failures/interruptions:")
            && dry_out.contains("failedworker@hub")
            && dry_out.contains("exit timed out after 60s")
            && dry_out.contains("interruptedworker@hub")
            && dry_out.contains("interrupted by bus shutdown"),
        "dry-run must surface recorded failures/interruptions:\n{dry_out}"
    );

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // 3. Live `agent restart --stale-practice` schedules both detached with explicit wait reasons
    // and sends NO `/exit` while the job and background tasks are still active.
    let (res, live_out, err) = host.run_cli("", &["restart", "--stale-practice"]);
    assert!(res.is_ok(), "live bulk restart failed: {res:?}\n{err}");
    assert!(
        live_out.contains("waiting_jobs")
            && live_out.contains(&format!("waiting on job #{job_id} (check.sh)")),
        "live output must state waiting_jobs and job id:\n{live_out}"
    );
    assert!(
        live_out.contains("waiting_turn_end")
            && live_out.contains("waiting on turn finished, 2 background task(s) running"),
        "live output must state background task wait reason:\n{live_out}"
    );
    assert!(
        live_out.contains("Recorded restart failures/interruptions:")
            && live_out.contains("failedworker@hub")
            && live_out.contains("interruptedworker@hub"),
        "live bulk output must still surface unrelated recorded failures:\n{live_out}"
    );
    assert_eq!(
        get_state(&host.store, "jobworker", STATE_KEY_RESTART_STATE),
        "waiting_jobs"
    );
    {
        let typed = host.ops.typed_log.lock().unwrap();
        assert!(
            !typed
                .iter()
                .any(|(s, t)| (s == &job_sess || s == &bg_sess) && t.contains("/exit")),
            "neither agent may receive /exit while background work runs: {typed:?}"
        );
    }

    // 4. Finish `jobworker`'s job and publish CHANGED_JOBS: controller wakes event-driven
    // and restarts `jobworker` without polling.
    host.store
        .finish_job(job_id, &Time::now(), Some(0))
        .unwrap();
    publish_changed(
        &host.conn,
        &ChangedEvent {
            host: "hub".into(),
            what: CHANGED_JOBS.into(),
            id: job_id.to_string(),
            at: agent_bus::time_now(),
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    recv_typed_matching(&host.typed_rx, &job_sess, "/exit");
    set_state(
        &host.store,
        "jobworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&job_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "jobworker".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "jobworker", "restarted");
    assert_eq!(
        get_state(&host.store, "jobworker", STATE_KEY_PRACTICE_VER),
        "2"
    );
    assert_eq!(
        get_state(&host.store, "jobworker", STATE_KEY_RESTART_ERROR),
        ""
    );

    // 5. Complete `bgworker`'s background tasks -> idle: controller wakes and restarts `bgworker`.
    set_state(
        &host.store,
        "bgworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "bgworker".into(),
            status: "idle".into(),
            event: "Stop".into(),
            detail: "turn finished".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    recv_typed_matching(&host.typed_rx, &bg_sess, "/exit");
    set_state(
        &host.store,
        "bgworker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&bg_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "bgworker".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "bgworker", "restarted");
    assert_eq!(
        get_state(&host.store, "bgworker", STATE_KEY_PRACTICE_VER),
        "2"
    );

    // 6. Now zero agents are stale, yet `agent restart --stale-practice` still surfaces
    // recorded failures/interruptions alongside "No matching agents to restart.".
    let (res, none_out, err) = host.run_cli("", &["restart", "--stale-practice"]);
    assert!(res.is_ok(), "empty stale-practice failed: {res:?}\n{err}");
    assert!(
        none_out.contains("No matching agents to restart.")
            && none_out.contains("Recorded restart failures/interruptions:")
            && none_out.contains("failedworker@hub"),
        "even when no agents match, recorded failures must surface:\n{none_out}"
    );

    // 7. `_restart_error` is internal and refused by `agent state set`.
    let (res, _, _) = host.run_cli(
        "",
        &["state", "set", "jobworker", "_restart_error", "bogus"],
    );
    assert!(res.is_err(), "_restart_error must be refused by state set");

    let _ = changed_sub.unsubscribe();
    host.stop();
}

#[test]
fn detached_restart_unbounded_default_and_explicit_timeout_records_error() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "unbounded", "", false, None);
    let unb_sess = host.cfg.session_name("unbounded");
    let _ = recv_typed_matching(&host.typed_rx, &unb_sess, "launch.sh");
    set_state(
        &host.store,
        "unbounded",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "unbounded", STATE_KEY_PRACTICE_VER, "1");

    spawn_agy_with_transcript(&host, "capped", "", false, None);
    let cap_sess = host.cfg.session_name("capped");
    let _ = recv_typed_matching(&host.typed_rx, &cap_sess, "launch.sh");
    set_state(
        &host.store,
        "capped",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "capped", STATE_KEY_PRACTICE_VER, "1");

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    // `--timeout 0s` is rejected cleanly.
    let (res, _, _) = host.run_cli("", &["restart", "--timeout", "0s", "unbounded"]);
    assert!(res.is_err(), "--timeout 0s must be rejected");

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // 1. Explicit short `--timeout 150ms` on detached restart times out cleanly,
    // writes `_restart_state = "failed"` and `_restart_error`, and surfaces in
    // `status -v`, `fleet`, and `restart --stale-practice --dry-run`.
    let (res, out, err) =
        host.run_cli("", &["restart", "--detach", "--timeout", "150ms", "capped"]);
    assert!(
        res.is_ok(),
        "detached restart schedule failed: {res:?}\n{err}"
    );
    assert!(
        out.contains("Scheduled turn-boundary restart for capped"),
        "unexpected schedule output: {out}"
    );
    wait_restart_phase(&mut changed_sub, "capped", "failed");
    let stored_err = get_state(&host.store, "capped", STATE_KEY_RESTART_ERROR);
    assert!(
        !stored_err.is_empty(),
        "failed restart must persist _restart_error"
    );

    let (res, st_out, err) = host.run_cli("", &["status", "capped", "-v"]);
    assert!(res.is_ok(), "status -v failed: {res:?}\n{err}");
    assert!(
        st_out.contains("restart: failed (gen 1):") && st_out.contains(&stored_err),
        "status -v must include restart error:\n{st_out}"
    );

    let (res, fl_out, err) = host.run_cli("", &["fleet", "--host", "hub"]);
    assert!(res.is_ok(), "fleet failed: {res:?}\n{err}");
    assert!(
        fl_out.contains("restart failed (gen 1):"),
        "fleet must flag timed-out restart:\n{fl_out}"
    );

    // 2. Detached restart WITHOUT `--timeout` sends `timeout_ms: 0` (unbounded wait),
    // waits event-driven for turn end, and succeeds cleanly once `idle` arrives.
    let (res, out, err) = host.run_cli("", &["restart", "--detach", "unbounded"]);
    assert!(
        res.is_ok(),
        "detached restart without --timeout failed: {res:?}\n{err}"
    );
    assert!(
        out.contains("Scheduled turn-boundary restart for unbounded")
            && out.contains("waiting on active turn"),
        "expected waiting reason in detached output: {out}"
    );
    set_state(
        &host.store,
        "unbounded",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "unbounded".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    recv_typed_matching(&host.typed_rx, &unb_sess, "/exit");
    set_state(
        &host.store,
        "unbounded",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&unb_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "unbounded".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "unbounded", "restarted");
    assert_eq!(
        get_state(&host.store, "unbounded", STATE_KEY_PRACTICE_VER),
        "2"
    );

    // 3. An in-flight unbounded detached restart cancels cleanly on bus shutdown,
    // persisting `_restart_state = "interrupted"` and `_restart_error`.
    let (res, _, err) = host.run_cli("", &["restart", "--detach", "capped"]);
    assert!(res.is_ok(), "re-schedule capped failed: {res:?}\n{err}");
    wait_restart_phase(&mut changed_sub, "capped", "waiting_turn_end");

    let store = Arc::clone(&host.store);
    let _ = changed_sub.unsubscribe();
    host.stop();

    assert_eq!(
        get_state(&store, "capped", STATE_KEY_RESTART_STATE),
        "interrupted"
    );
    assert_eq!(
        get_state(&store, "capped", STATE_KEY_RESTART_ERROR),
        "interrupted by bus shutdown"
    );
}

#[test]
fn restart_agy_footer_info_cancel_supersede_controller_detach_and_skip_clear() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    // 1. M1: idle `agy` agent whose visible footer shows `· 2 task(s) · /tasks`.
    //    CLI dry-run and live output print the informational note, while the
    //    controller MUST NOT block or detach on the screen-scrape.
    spawn_agy_with_transcript(&host, "agyinfo", "", false, None);
    let agy_sess = host.cfg.session_name("agyinfo");
    let _ = recv_typed_matching(&host.typed_rx, &agy_sess, "launch.sh");
    set_state(
        &host.store,
        "agyinfo",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "agyinfo", STATE_KEY_PRACTICE_VER, "1");
    host.ops.set_screen(
        &agy_sess,
        "────────────────────\n> \n────────────────────\n? for shortcuts · 2 task(s) · /tasks\n",
    );

    // 2. M2: busy worker for --cancel, --now supersede, and point-of-no-return tests.
    spawn_agy_with_transcript(&host, "worker", "", false, None);
    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "worker", STATE_KEY_PRACTICE_VER, "1");

    // 3. L6: agent with a deleted cwd and stale prior `_restart_state = "failed"` / error.
    spawn_agy_with_transcript(&host, "gonecwd", "", false, None);
    let gone_sess = host.cfg.session_name("gonecwd");
    let _ = recv_typed_matching(&host.typed_rx, &gone_sess, "launch.sh");
    set_state(
        &host.store,
        "gonecwd",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "gonecwd", STATE_KEY_PRACTICE_VER, "1");
    set_state(&host.store, "gonecwd", STATE_KEY_RESTART_STATE, "failed");
    set_state(
        &host.store,
        "gonecwd",
        STATE_KEY_RESTART_ERROR,
        "stale error from prior run",
    );
    fs::remove_dir_all(host.data.join("work/gonecwd")).unwrap();

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    // --- L6: pre-check skip clears stale `_restart_state` / `_restart_error` ---
    let (res, skip_out, err) = host.run_cli("", &["restart", "gonecwd"]);
    assert!(res.is_ok(), "missing-cwd skip failed: {res:?}\n{err}");
    assert!(
        skip_out.contains("Skipped gonecwd:"),
        "expected skip message: {skip_out}"
    );
    assert_eq!(
        get_state(&host.store, "gonecwd", STATE_KEY_RESTART_STATE),
        "skipped",
        "pre-check skip must clear old failed state"
    );
    assert_eq!(
        get_state(&host.store, "gonecwd", STATE_KEY_RESTART_ERROR),
        "",
        "pre-check skip must clear old restart error"
    );

    // --- M1: dry-run shows informational agy note and plans immediate restart (not detach) ---
    let (res, dry_out, err) = host.run_cli("", &["restart", "--stale-practice", "--dry-run"]);
    assert!(res.is_ok(), "dry-run failed: {res:?}\n{err}");
    assert!(
        dry_out.contains("agyinfo@hub")
            && dry_out.contains("would-restart-now")
            && dry_out.contains("agy shows 2 background tasks"),
        "M1 dry-run must show informational note without blocking/detaching:\n{dry_out}"
    );

    // --- M1 + L2: controller runs `agyinfo` synchronously under `detach_if_busy: true` ---
    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    let ctrl_l2 = Arc::clone(&host.restart_ctrl);
    let agy_handle = std::thread::spawn(move || {
        ctrl_l2.handle(
            &Context::background(),
            agent_bus::RestartRequest {
                agent: "agyinfo".into(),
                detach: false,
                detach_if_busy: true,
                ..Default::default()
            },
        )
    });
    // Controller did NOT wait on the agy footer: it immediately sent `/exit`.
    recv_typed_matching(&host.typed_rx, &agy_sess, "/exit");
    set_state(
        &host.store,
        "agyinfo",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&agy_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "agyinfo".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    let agy_resp = agy_handle.join().unwrap().unwrap();
    assert!(!agy_resp.detached, "idle agyinfo must run synchronously");
    assert_eq!(agy_resp.phase, "restarted");
    assert_eq!(
        get_state(&host.store, "agyinfo", STATE_KEY_PRACTICE_VER),
        "2"
    );

    // --- L2: controller detaches busy `worker` itself under `detach_if_busy: true` ---
    let busy_resp = host
        .restart_ctrl
        .handle(
            &Context::background(),
            agent_bus::RestartRequest {
                agent: "worker".into(),
                detach: false,
                detach_if_busy: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        busy_resp.detached && busy_resp.phase == "waiting_turn_end",
        "controller must detach busy agent under detach_if_busy: {busy_resp:?}"
    );
    assert_eq!(busy_resp.generation, 1);

    // --- M2: `agent restart --cancel worker` aborts the unbounded detached wait ---
    let (res, cancel_out, err) = host.run_cli("", &["restart", "--cancel", "worker"]);
    assert!(res.is_ok(), "--cancel failed: {res:?}\n{err}");
    assert!(
        cancel_out.contains("Cancelled restart for worker (gen 1)."),
        "unexpected --cancel output: {cancel_out}"
    );
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "cancelled"
    );
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_ERROR),
        ""
    );
    // Cancelled restart must NOT trigger a failure/interrupted flag in `agent fleet`.
    let (res, fleet_out, err) = host.run_cli("", &["fleet", "--host", "hub"]);
    assert!(res.is_ok(), "fleet failed: {res:?}\n{err}");
    assert!(
        !fleet_out.contains("restart failed") && !fleet_out.contains("restart interrupted"),
        "cancelled/skipped restarts must not be flagged as failures in fleet:\n{fleet_out}"
    );
    // Second `--cancel` with nothing in flight reports cleanly.
    let (res, none_out, err) = host.run_cli("", &["restart", "--cancel", "worker"]);
    assert!(res.is_ok(), "idempotent --cancel failed: {res:?}\n{err}");
    assert!(
        none_out.contains("No restart in progress for worker."),
        "unexpected second --cancel output: {none_out}"
    );

    // --- M2: `agent restart --now worker` supersedes an in-flight detached wait ---
    let (res, _, err) = host.run_cli("", &["restart", "--detach", "worker"]);
    assert!(res.is_ok(), "re-schedule worker failed: {res:?}\n{err}");
    wait_restart_phase(&mut changed_sub, "worker", "waiting_turn_end");
    assert_eq!(get_state(&host.store, "worker", STATE_KEY_RESTART_GEN), "2");

    // `--now` cancels gen 2 cleanly (without gen 2 clobbering gen 3's state) and restarts as gen 3.
    let (res, now_out, err) = host.run_cli("", &["restart", "--now", "worker"]);
    assert!(res.is_ok(), "--now supersede failed: {res:?}\n{err}");
    assert!(
        now_out.contains("Restarted worker (gen 3, phase restarted"),
        "expected gen 3 restart after superseding gen 2: {now_out}"
    );
    assert_eq!(get_state(&host.store, "worker", STATE_KEY_RESTART_GEN), "3");
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "restarted"
    );
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_PRACTICE_VER),
        "2"
    );

    // --- M2: once `/exit` has been sent (`stopping`), `--cancel` and `--now` are refused ---
    spawn_agy_with_transcript(&host, "exiting", "", false, None);
    let exit_sess = host.cfg.session_name("exiting");
    let _ = recv_typed_matching(&host.typed_rx, &exit_sess, "launch.sh");
    set_state(
        &host.store,
        "exiting",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "exiting", STATE_KEY_PRACTICE_VER, "1");

    let (res, _, err) = host.run_cli("", &["restart", "--detach", "exiting"]);
    assert!(res.is_ok(), "schedule exiting failed: {res:?}\n{err}");
    recv_typed_matching(&host.typed_rx, &exit_sess, "/exit");
    wait_restart_phase(&mut changed_sub, "exiting", "stopping");

    let (cancel_late, _, _) = host.run_cli("", &["restart", "--cancel", "exiting"]);
    assert!(
        cancel_late
            .unwrap_err()
            .to_string()
            .contains("already stopping/restarting"),
        "cancel past /exit must be refused"
    );
    let (now_late, _, _) = host.run_cli("", &["restart", "--now", "exiting"]);
    assert!(
        now_late
            .unwrap_err()
            .to_string()
            .contains("already stopping/restarting"),
        "--now past /exit must be refused"
    );

    // Complete `exiting`'s shutdown so the detached worker finishes cleanly.
    set_state(
        &host.store,
        "exiting",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&exit_sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "exiting".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "exiting", "restarted");

    let _ = changed_sub.unsubscribe();
    host.stop();
}

#[test]
fn restart_m3_sigkilled_job_runner_wakes_via_exitwatch_and_publishes_changed_jobs() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "sigkilljob", "", false, None);
    let sess = host.cfg.session_name("sigkilljob");
    let _ = recv_typed_matching(&host.typed_rx, &sess, "launch.sh");
    set_state(
        &host.store,
        "sigkilljob",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    set_state(&host.store, "sigkilljob", STATE_KEY_PRACTICE_VER, "1");

    // Spawn a real child process blocked on piped stdin (no sleep) as the job runner.
    let mut runner = std::process::Command::new("cat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let runner_pid = runner.id() as i64;
    let runner_start = fleet_run::process_start(runner_pid).expect("live child start time");
    let mut live_job = Job {
        script: "/tmp/heavy-check.sh".into(),
        path: "/tmp/heavy-check.sh".into(),
        by: "sigkilljob".into(),
        host: "hub".into(),
        cwd: host.data.to_string_lossy().into_owned(),
        pid: 0,
        runner_pid,
        runner_start,
        started_at: Time::now(),
        ..Default::default()
    };
    host.store.create_job(&mut live_job).unwrap();
    let job_id = live_job.id;

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    let (res, _, err) = host.run_cli("", &["restart", "--detach", "sigkilljob"]);
    assert!(res.is_ok(), "detached restart failed: {res:?}\n{err}");
    wait_restart_phase(&mut changed_sub, "sigkilljob", "waiting_jobs");

    // SIGKILL the runner directly — NO `finish_job`, NO manual `CHANGED_JOBS`.
    // The controller's `ExitWatch` must wake immediately, settle the dead job
    // via `list_with_hook` (publishing `CHANGED_JOBS`), and proceed to `/exit`.
    // SAFETY: `runner_pid` is the live child process we just spawned.
    let rc = unsafe { libc::kill(runner_pid as libc::pid_t, libc::SIGKILL) };
    assert_eq!(rc, 0, "SIGKILL on test runner child failed");

    // Wait for both `CHANGED_JOBS` (published by `list_with_hook`) and `/exit`.
    let want_job_id = job_id.to_string();
    let (ctx, _cancel) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    let mut saw_changed_jobs = false;
    while !saw_changed_jobs {
        let msg = changed_sub
            .next_msg_ctx(&ctx)
            .expect("expected CHANGED_JOBS after SIGKILLing job runner");
        if let Ok(ev) = decode_changed_event(&msg)
            && ev.what == CHANGED_JOBS
            && ev.id == want_job_id
        {
            saw_changed_jobs = true;
        }
    }
    recv_typed_matching(&host.typed_rx, &sess, "/exit");

    // Reap the killed child cleanly.
    let _ = runner.wait();

    // Verify the job was settled as gone in the store.
    let settled = host.store.get_job(job_id).unwrap().unwrap();
    assert!(
        settled.found_gone_at.is_some(),
        "killed runner job must be settled with found_gone_at: {settled:?}"
    );

    // Finish the agent shutdown and confirm restart completes to practice v2.
    set_state(
        &host.store,
        "sigkilljob",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "sigkilljob".into(),
            status: "ended".into(),
            end_reason: "quit".into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "sigkilljob", "restarted");
    assert_eq!(
        get_state(&host.store, "sigkilljob", STATE_KEY_PRACTICE_VER),
        "2"
    );

    let _ = changed_sub.unsubscribe();
    host.stop();
}

#[test]
fn restart_lows_supersede_notifies_requester_clears_state_and_cancels_before_handoff() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    // `lead` (requester) and `worker` (busy target).
    spawn_agy_with_transcript(&host, "lead", "", false, None);
    let lead_sess = host.cfg.session_name("lead");
    let _ = recv_typed_matching(&host.typed_rx, &lead_sess, "launch.sh");
    set_state(
        &host.store,
        "lead",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    spawn_agy_with_transcript(&host, "worker", "lead@hub", false, None);
    let worker_sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &worker_sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_PROCESSING.as_str(),
    );
    set_state(&host.store, "worker", STATE_KEY_PRACTICE_VER, "1");

    seed_practice_store(&src, "Rule v2.");
    publish(&src, &host.data, false).unwrap();

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // 1. Low 2: `lead` schedules detached gen 1 (`requested_by = "lead@hub"`),
    //    then `--now` supersedes gen 1. Gen 1 MUST publish `"cancelled"` before
    //    releasing the slot (so a failing `--now` cannot leave phantom
    //    `waiting_turn_end`) AND notify `lead` that gen 1 was superseded.
    let (res, _, err) = host.run_cli("lead", &["restart", "--detach", "worker"]);
    assert!(res.is_ok(), "detached restart failed: {res:?}\n{err}");
    wait_restart_phase(&mut changed_sub, "worker", "waiting_turn_end");

    let (res, now_out, err) = host.run_cli("", &["restart", "--now", "worker"]);
    assert!(res.is_ok(), "--now supersede failed: {res:?}\n{err}");
    assert!(
        now_out.contains("Restarted worker (gen 2, phase restarted"),
        "expected gen 2 restart: {now_out}"
    );
    // Gen 1 marked itself terminal (`cancelled`) before gen 2 took over.
    wait_restart_phase(&mut changed_sub, "worker", "cancelled");
    wait_restart_phase(&mut changed_sub, "worker", "restarted");
    // And `lead` (the original detached requester) was notified of supersede.
    let notice = recv_typed_matching(&host.typed_rx, &lead_sess, "superseded");
    assert!(
        notice.contains("restart worker (gen 1) superseded by a newer --now request"),
        "expected supersede notification to lead, got: {notice}"
    );

    // 2. Low 3: synchronous `--with-handoff` invoked with an already-canceled
    //    `rpc_ctx` MUST abort without typing a handoff prompt into the pane.
    let typed_before = host.ops.typed_log.lock().unwrap().len();
    let (canceled_ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let handoff_res = host.restart_ctrl.handle(
        &canceled_ctx,
        agent_bus::RestartRequest {
            agent: "worker".into(),
            with_handoff: true,
            detach: false,
            ..Default::default()
        },
    );
    assert!(
        handoff_res.as_ref().is_err_and(agent_bus::is_canceled),
        "canceled --with-handoff must return Canceled error: {handoff_res:?}"
    );
    let typed_after: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before)
        .cloned()
        .collect();
    assert!(
        typed_after.is_empty(),
        "canceled --with-handoff must not type anything into worker: {typed_after:?}"
    );

    let _ = changed_sub.unsubscribe();
    host.stop();
}

// t479: `agent restart` must refuse when an agy agent's input box holds unsent
// draft text instead of appending `/exit` to it; `--now` force-stops without
// typing `/exit`; clearing the draft lets normal restart proceed with `/exit`.
#[test]
fn restart_refuses_draft_text_in_input_box_and_now_force_stops_without_exit() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "worker", "", false, None);
    let sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    // Put a person's unsent draft in the agy input box.
    let draft_screen = "\
────────────────────
> Good deal - you're in now. 
────────────────────
? for shortcuts
";
    host.ops.set_screen(&sess, draft_screen);

    // 1. Plain `agent restart worker` refuses loud and types ZERO `/exit` keys.
    let typed_before = host.ops.typed_log.lock().unwrap().len();
    let (res, _, err) = host.run_cli("", &["restart", "worker"]);
    assert!(
        res.is_err(),
        "restart with draft text in input box must fail: {err}"
    );
    let msg = format!("{res:?} {err}");
    assert!(
        msg.contains("input line isn't empty") && msg.contains("it has text in it"),
        "expected non-empty input line error, got: {msg}"
    );
    let typed_during: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before)
        .cloned()
        .collect();
    assert!(
        !typed_during.iter().any(|(_, t)| t.contains("/exit")),
        "restart must never type /exit onto a user's draft: {typed_during:?}"
    );

    // 1b. Covered/unrecognized input box (L4) and capture errors (M4) refuse
    //     fail-closed with "input box isn't readable" (NOT "input line isn't empty")
    //     and zero `/exit` keys typed.
    let typed_before_cov = host.ops.typed_log.lock().unwrap().len();
    host.ops
        .set_screen(&sess, "How is agy doing?\n1. Good  2. Bad\n");
    let (res_cov, _, err_cov) = host.run_cli("", &["restart", "worker"]);
    assert!(res_cov.is_err(), "covered box must refuse restart");
    let cov_msg = format!("{res_cov:?} {err_cov}");
    assert!(
        cov_msg.contains("input box isn't readable")
            && cov_msg.contains("something covers it")
            && !cov_msg.contains("input line isn't empty"),
        "expected 'input box isn't readable' for covered screen, got: {cov_msg}"
    );
    host.ops.set_screen(&sess, FAKE_AGY_IDLE_SCREEN);
    host.ops
        .set_capture_styled_err(Some("simulated capture failure"));
    let (res_cap, _, err_cap) = host.run_cli("", &["restart", "worker"]);
    assert!(res_cap.is_err(), "capture error must fail closed");
    let cap_msg = format!("{res_cap:?} {err_cap}");
    assert!(
        cap_msg.contains("input box isn't readable")
            && cap_msg.contains("simulated capture failure"),
        "expected fail-closed capture error, got: {cap_msg}"
    );
    let typed_cov_cap: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before_cov)
        .cloned()
        .collect();
    assert!(
        !typed_cov_cap.iter().any(|(_, t)| t.contains("/exit")),
        "covered/unreadable screen must never type /exit: {typed_cov_cap:?}"
    );
    host.ops.set_capture_styled_err(None);
    host.ops.set_screen(&sess, draft_screen);

    // 2. `agent restart --now worker` force-stops the session cleanly WITHOUT
    //    typing `/exit` onto the draft, then relaunches.
    let typed_before_now = host.ops.typed_log.lock().unwrap().len();
    let (res_now, out_now, err_now) =
        host.run_cli("", &["restart", "--now", "--no-brief", "worker"]);
    assert!(
        res_now.is_ok(),
        "restart --now with draft text failed: {res_now:?}\n{out_now}\n{err_now}"
    );
    let typed_now: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before_now)
        .cloned()
        .collect();
    assert!(
        !typed_now.iter().any(|(_, t)| t.contains("/exit")),
        "restart --now must force-stop instead of appending /exit to draft: {typed_now:?}"
    );

    // 3. Clearing the draft lets a normal graceful restart proceed with `/exit`.
    host.ops.set_screen(&sess, FAKE_AGY_IDLE_SCREEN);
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();
    let (res_det, _, err_det) = host.run_cli("", &["restart", "--detach", "--no-brief", "worker"]);
    assert!(
        res_det.is_ok(),
        "detached restart with empty box failed: {res_det:?}\n{err_det}"
    );
    let _ = recv_typed_matching(&host.typed_rx, &sess, "/exit");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&sess);
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: AGENT_STATUS_ENDED.as_str().into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();
    wait_restart_phase(&mut changed_sub, "worker", "restarted");

    let _ = changed_sub.unsubscribe();
    host.stop();
}

// t468: an incoming `agent send` arriving during `agent restart --detach`'s
// `stopping` / `ended` window must hold cleanly across the restart instead of
// failing with `session has ended`, and deliver once the revived session comes idle.
#[test]
fn send_holds_across_detached_restart_and_delivers_on_revive() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "worker", "", false, None);
    let sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );

    let mut changed_sub = host.conn.subscribe(&subject_changed("hub")).unwrap();
    host.conn.flush().unwrap();

    // Start detached restart; controller types `/exit` and enters `stopping`.
    let (res, _, err) = host.run_cli("", &["restart", "--detach", "worker"]);
    assert!(res.is_ok(), "detached restart failed: {res:?}\n{err}");
    wait_restart_phase(&mut changed_sub, "worker", "stopping");
    let _ = recv_typed_matching(&host.typed_rx, &sess, "/exit");

    // Simulate the old session already having exited in SQLite & termd while
    // `RestartController` is still in `stopping` (the exact 2-3s rollout window).
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_ENDED.as_str(),
    );
    host.ops.remove_session(&sess);

    // Incoming `agent send` MUST hold instead of failing with `session has ended`.
    let (send_res, send_out, send_err) = host.run_cli("", &["send", "worker", "mid-rollout ping"]);
    assert!(
        send_res.is_ok(),
        "send during detached restart must hold, not fail: {send_res:?}\n{send_out}\n{send_err}"
    );
    assert!(
        send_out.contains("Held for worker until its restart finishes"),
        "expected hold-until-restart output, got: {send_out}"
    );

    // Now publish `ended` so `RestartController` resumes and re-briefs `worker`.
    publish_status(
        &host.conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: AGENT_STATUS_ENDED.as_str().into(),
            event: "SessionEnd".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    host.conn.flush().unwrap();

    // Wait for relaunch (`launch.sh`), then mark the revived session idle so
    // `send_rebrief` delivers the held message + re-brief.
    let _ = recv_typed_matching(&host.typed_rx, &sess, "launch.sh");
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    let delivered = recv_typed_matching(&host.typed_rx, &sess, "mid-rollout ping");
    assert!(
        delivered.contains("mid-rollout ping"),
        "expected mid-rollout message delivered to revived session: {delivered}"
    );
    wait_restart_phase(&mut changed_sub, "worker", "restarted");

    let _ = changed_sub.unsubscribe();
    host.stop();
}

// M3: if a user draft (or covered box) lands in the gap AFTER `drive_restart_inner`
// crosses the point of no return (`stopping`) and BEFORE `send_exit_command`:
// - non-`--now` fails safely (phase -> `failed`, zero `/exit` typed, session stays alive);
// - `--now` catches `ExitBlockedError` and falls through cleanly to `stop_session`
//   and relaunches without typing `/exit`.
#[test]
fn restart_now_falls_through_to_stop_session_when_draft_appears_in_stopping_gap() {
    let Some(host) = BusHost::start("hub", "", None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let src = host.data.join("store-src");
    seed_practice_store(&src, "Rule v1.");
    publish(&src, &host.data, false).unwrap();

    spawn_agy_with_transcript(&host, "worker", "", false, None);
    let sess = host.cfg.session_name("worker");
    let _ = recv_typed_matching(&host.typed_rx, &sess, "launch.sh");

    let draft_screen = "\
────────────────────
> raced draft keystroke
────────────────────
? for shortcuts
";

    // 1. Non-`--now`: screen is clean at pre-check, then draft appears inside `stopping`
    //    right before `send_exit_command` (injected deterministically on `pane_pids`).
    host.ops.set_screen(&sess, FAKE_AGY_IDLE_SCREEN);
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    {
        let ops = Arc::clone(&host.ops);
        let sess_c = sess.clone();
        host.ops.set_on_pane_pids(Some(Box::new(move || {
            ops.set_screen(&sess_c, draft_screen);
        })));
    }
    let typed_before = host.ops.typed_log.lock().unwrap().len();
    let (res_plain, _, err_plain) = host.run_cli("", &["restart", "--no-brief", "worker"]);
    host.ops.set_on_pane_pids(None);
    assert!(
        res_plain.is_err(),
        "non---now restart must refuse when draft lands in stopping gap: {err_plain}"
    );
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "failed"
    );
    assert!(
        host.ops.session_exists(&sess).unwrap(),
        "failed non---now restart must leave agent session alive"
    );
    let typed_plain: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before)
        .cloned()
        .collect();
    assert!(
        !typed_plain.iter().any(|(_, t)| t.contains("/exit")),
        "must never type /exit onto raced draft: {typed_plain:?}"
    );

    // 2. `--now`: same gap — clean at pre-check, draft appears right before
    //    `send_exit_command`. `--now` MUST fall through to `stop_session` and
    //    relaunch cleanly WITHOUT typing `/exit`.
    host.ops.set_screen(&sess, FAKE_AGY_IDLE_SCREEN);
    set_state(
        &host.store,
        "worker",
        STATE_KEY_STATUS,
        AGENT_STATUS_IDLE.as_str(),
    );
    {
        let ops = Arc::clone(&host.ops);
        let sess_c = sess.clone();
        host.ops.set_on_pane_pids(Some(Box::new(move || {
            ops.set_screen(&sess_c, draft_screen);
        })));
    }
    let typed_before_now = host.ops.typed_log.lock().unwrap().len();
    let (res_now, out_now, err_now) =
        host.run_cli("", &["restart", "--now", "--no-brief", "worker"]);
    host.ops.set_on_pane_pids(None);
    assert!(
        res_now.is_ok(),
        "restart --now must fall through to stop_session on gap draft: {res_now:?}\n{out_now}\n{err_now}"
    );
    assert_eq!(
        get_state(&host.store, "worker", STATE_KEY_RESTART_STATE),
        "restarted"
    );
    let typed_now: Vec<_> = host
        .ops
        .typed_log
        .lock()
        .unwrap()
        .iter()
        .skip(typed_before_now)
        .cloned()
        .collect();
    assert!(
        !typed_now.iter().any(|(_, t)| t.contains("/exit")),
        "restart --now must not type /exit onto raced draft: {typed_now:?}"
    );

    host.stop();
}
