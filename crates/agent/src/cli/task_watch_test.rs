//! Zero-sleep integration tests for `agent task watch` and `agent wait --task`.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use agent_bus::{
    ALL_OPS, HostVersionFunnel, HostVersionState, TaskAction, TaskClaimRequest, TaskCreateRequest,
    TaskReply, TaskRequest, TaskState, TaskUpdateRequest, serve_rpc,
};
use agent_service::TaskCaller;
use agent_termd::{Ops, Session};

use super::super::bus_control::{
    ControlServer, ControlServerConfig, DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES, control_socket_path,
};
use super::super::exit;
use super::super::remote_ops::bus_handler_with_restart_and_version;
use super::super::root::{Ctx, run_words};
use super::super::testenv::{TestBus, TestEnv};
use super::super::wait::WAIT_TIMEOUT_EXIT_CODE;
use super::super::watch::INTERRUPT_TESTS;
use super::{TaskWatchEvent, TaskWatchOptions, run_task_watch_with_ready};

const WAIT: Duration = Duration::from_secs(10);

struct NoopTerm;
impl Ops for NoopTerm {
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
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
        Ok(false)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(Vec::new())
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
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
    }
}

struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn make_watcher_ctx(cfg: agent_base::config::Config) -> (Ctx, Arc<Mutex<Vec<u8>>>) {
    let out_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
    let mut ctx = Ctx::new(
        Box::new(SharedBuf(Arc::clone(&out_buf))),
        Box::new(Vec::<u8>::new()),
    );
    ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
    ctx.base_cfg = Some(cfg.clone());
    ctx.set_cfg(cfg);
    (ctx, out_buf)
}

fn create_task(
    svc: &agent_service::AgentService,
    title: &str,
    source: &str,
    parent_id: &str,
) -> String {
    let caller = TaskCaller::local("hub", "lead", None);
    let TaskReply::Item(it) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                title: title.into(),
                source: source.into(),
                parent_id: parent_id.into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!("expected Item")
    };
    it.id
}

fn move_task(svc: &agent_service::AgentService, id: &str, state: TaskState) {
    let caller = TaskCaller::local("hub", "lead", None);
    if state == TaskState::InProgress {
        svc.tasks(
            &caller,
            TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                id: id.into(),
                ..Default::default()
            })),
        )
        .unwrap();
        return;
    }
    svc.tasks(
        &caller,
        TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
            id: id.into(),
            state: Some(state),
            ..Default::default()
        }))),
    )
    .unwrap();
}

/// Starts a real `ControlServer` + `RpcServer` + `HostVersionFunnel` on a short
/// socket dir (`<dir>/bus/control.sock`) with `serves_tasks = true`.
struct ControlTestHarness {
    _bus: TestBus,
    _serves_tasks_token: agent_bus::AliveToken,
    _env: TestEnv,
    cfg: agent_base::config::Config,
    svc: Arc<agent_service::AgentService>,
    control: ControlServer,
    rpc: Arc<agent_bus::RpcServer>,
    funnel: HostVersionFunnel,
}

impl ControlTestHarness {
    fn start() -> Option<Self> {
        let bus = TestBus::start_as("hub")?;
        let mut env = TestEnv::new();
        env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
        env.change_cfg(|c| {
            c.host = "hub".into();
        });
        let cfg = env.ctx.cfg().clone();
        std::fs::create_dir_all(cfg.bus_dir()).unwrap();
        let control_path = control_socket_path(std::path::Path::new(&cfg.bus_dir()));

        let bus_dir = bus.dir.path().to_string_lossy().into_owned();
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&bus_dir, "hub"));
        let svc = Arc::clone(env.ctx.service().unwrap());
        let store = Arc::clone(env.ctx.store().unwrap());
        let _ = store.task_meta("hub");

        let host_ver = Arc::new(HostVersionState::new());
        let handler = Arc::new(
            bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver)))
                .unwrap(),
        );
        let rpc = Arc::new(serve_rpc(&bus.conn, "hub", handler, ALL_OPS).unwrap());
        let serves_tasks_token = bus
            .conn
            .declare_alive(&agent_bus::subject_serves("hub", agent_bus::OP_TASKS))
            .unwrap();
        let _ = bus.conn.flush();
        let funnel =
            HostVersionFunnel::start(&bus.conn, "hub", Arc::clone(&host_ver), None).unwrap();
        let control = ControlServer::start_with_lock(
            &control_path,
            None,
            ControlServerConfig {
                own_host: "hub".into(),
                bus_dir: std::path::PathBuf::from(cfg.bus_dir()),
                default_termd_namespace: "agents".into(),
                stream_socket: String::new(),
                nc: bus.conn.clone(),
                rpc: Arc::clone(&rpc),
                host_ver,
                funnel_fanout: funnel.fanout(),
                store,
                service: Some(Arc::clone(&svc)),
                ctx_share: env.ctx.share().ok(),
                serves_tasks: true,
                max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
                sock_sndbuf: None,
            },
        )
        .unwrap();

        Some(Self {
            _bus: bus,
            _serves_tasks_token: serves_tasks_token,
            _env: env,
            cfg,
            svc,
            control,
            rpc,
            funnel,
        })
    }

    fn stop(mut self) {
        self.control.stop();
        self.rpc.stop();
        self.funnel.stop();
    }
}

#[test]
fn task_watch_uses_control_sock_with_zero_bus_dials_and_wakes_on_transition() {
    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(h) = ControlTestHarness::start() else {
        return;
    };

    let t_other = create_task(&h.svc, "Other source task", "glyph3d-rs", "");
    let t_want = create_task(&h.svc, "Target rmuxai task", "rmuxai", "");
    move_task(&h.svc, &t_other, TaskState::InProgress);
    move_task(&h.svc, &t_want, TaskState::InProgress);

    let (watch_ctx, out_buf) = make_watcher_ctx(h.cfg.clone());
    // Prove zero bus.sock dials: control.sock serves both events_subscribe and OP_TASKS!
    watch_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden when control.sock is up"));

    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        source: "rmuxai".into(),
        states: vec![TaskState::Review],
        timeout: WAIT,
        json: true,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&watch_ctx, &opts, ready_tx));

    ready_rx
        .recv_timeout(WAIT)
        .expect("task watch subscribed and snapshotted");

    // Non-matching source transition must NOT wake the watcher.
    move_task(&h.svc, &t_other, TaskState::Review);
    // Matching rmuxai task transitions in_progress -> review -> wakes watcher immediately.
    move_task(&h.svc, &t_want, TaskState::Review);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 1, "expected exactly 1 JSON event, got:\n{out}");
    let ev: TaskWatchEvent = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(ev.item.id, t_want);
    assert_eq!(ev.from_state, Some(TaskState::InProgress));
    assert_eq!(ev.item.state, TaskState::Review);

    // Without `--next`, an already-matching task returns immediately.
    let (immediate_ctx, imm_buf) = make_watcher_ctx(h.cfg.clone());
    immediate_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (rtx, _rrx) = mpsc::channel();
    run_task_watch_with_ready(
        &immediate_ctx,
        &TaskWatchOptions {
            ids: vec![t_want.clone()],
            states: vec![TaskState::Review],
            timeout: WAIT,
            json: true,
            ..Default::default()
        },
        rtx,
    )
    .unwrap();
    let imm_out = String::from_utf8(imm_buf.lock().unwrap().clone()).unwrap();
    let imm_ev: TaskWatchEvent = serde_json::from_str(imm_out.trim()).unwrap();
    assert_eq!(imm_ev.item.id, t_want);
    assert_eq!(imm_ev.from_state, None);
    assert_eq!(imm_ev.item.state, TaskState::Review);

    // With `--next`, an already-matching task is ignored and a short timeout exits 2.
    let (next_ctx, _next_buf) = make_watcher_ctx(h.cfg.clone());
    next_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (ntx, _nrx) = mpsc::channel();
    let err = run_task_watch_with_ready(
        &next_ctx,
        &TaskWatchOptions {
            ids: vec![t_want.clone()],
            states: vec![TaskState::Review],
            next: true,
            timeout: Duration::from_millis(80),
            ..Default::default()
        },
        ntx,
    )
    .unwrap_err();
    assert_eq!(exit::exit_code(&err), WAIT_TIMEOUT_EXIT_CODE, "{err:#}");

    h.stop();
}

#[test]
fn wait_task_multi_all_vs_any_and_flag_validation() {
    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(h) = ControlTestHarness::start() else {
        return;
    };

    let t1 = create_task(&h.svc, "Child 1", "rmuxai", "");
    let t2 = create_task(&h.svc, "Child 2", "rmuxai", "");
    move_task(&h.svc, &t1, TaskState::InProgress);
    move_task(&h.svc, &t2, TaskState::InProgress);

    // 1. Flag validation on `agent wait`: cannot mix `--task` with positional agent names or `--interval`.
    let (mut bad_ctx, _) = make_watcher_ctx(h.cfg.clone());
    let mix_err = run_words(
        &mut bad_ctx,
        &["wait", "worker", "--task", &t1, "--for", "review"],
    )
    .unwrap_err();
    assert!(
        format!("{mix_err:#}").contains("cannot mix --task"),
        "{mix_err:#}"
    );
    let interval_err = run_words(
        &mut bad_ctx,
        &["wait", "--task", &t1, "--for", "review", "--interval", "1s"],
    )
    .unwrap_err();
    assert!(
        format!("{interval_err:#}").contains("--interval is not used with --task"),
        "{interval_err:#}"
    );

    // 2. Multi-task `wait_all = true` (`agent wait --task t1 --task t2 --for review`):
    //    waits until BOTH reach `review`, printing each as it arrives.
    let (wait_ctx, out_buf) = make_watcher_ctx(h.cfg.clone());
    wait_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        ids: vec![t1.clone(), t2.clone()],
        states: vec![TaskState::Review],
        wait_all: true,
        timeout: WAIT,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&wait_ctx, &opts, ready_tx));

    ready_rx.recv_timeout(WAIT).unwrap();
    move_task(&h.svc, &t1, TaskState::Review);
    move_task(&h.svc, &t2, TaskState::Review);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    assert!(
        out.contains(&format!("{t1}: in_progress -> review")),
        "{out}"
    );
    assert!(
        out.contains(&format!("{t2}: in_progress -> review")),
        "{out}"
    );

    // 3. `agent wait --task t1 --for review --json` CLI path returns immediately.
    let (mut cli_ctx, cli_buf) = make_watcher_ctx(h.cfg.clone());
    cli_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    run_words(
        &mut cli_ctx,
        &["wait", "--task", &t1, "--for", "review", "--json"],
    )
    .unwrap();
    let cli_out = String::from_utf8(cli_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(cli_out.trim()).unwrap();
    assert_eq!(ev.item.id, t1);
    assert_eq!(ev.item.state, TaskState::Review);

    h.stop();
}

#[test]
fn task_watch_falls_back_to_bus_sock_when_control_sock_is_absent() {
    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
    env.change_cfg(|c| {
        c.host = "hub".into();
    });
    let cfg = env.ctx.cfg().clone();
    let bus_dir_env = bus.dir.path().to_string_lossy().into_owned();
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir_env, "hub"));
    let svc = Arc::clone(env.ctx.service().unwrap());
    let _ = env.ctx.store().unwrap().task_meta("hub");
    let handler = Arc::new(bus_handler_with_restart_and_version(&env.ctx, None, None).unwrap());
    let rpc = serve_rpc(&bus.conn, "hub", handler, ALL_OPS).unwrap();

    // Note: no ControlServer started, so `<bus_dir>/control.sock` does not exist.
    let t_id = create_task(&svc, "Fallback watch task", "rmuxai", "");
    move_task(&svc, &t_id, TaskState::InProgress);

    let (watch_ctx, out_buf) = make_watcher_ctx(cfg);
    let bus_dir_watch = bus.dir.path().to_string_lossy().into_owned();
    watch_ctx.set_bus_connect(move || agent_bus::connect_local(&bus_dir_watch, "hub"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        ids: vec![t_id.clone()],
        states: vec![TaskState::Review],
        store: "hub".into(),
        timeout: WAIT,
        json: true,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&watch_ctx, &opts, ready_tx));

    ready_rx.recv_timeout(WAIT).expect("fallback watcher ready");
    move_task(&svc, &t_id, TaskState::Review);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(ev.item.id, t_id);
    assert_eq!(ev.from_state, Some(TaskState::InProgress));
    assert_eq!(ev.item.state, TaskState::Review);

    rpc.stop();
}
