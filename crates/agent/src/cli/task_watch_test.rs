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
use super::super::signals::INTERRUPT_TESTS;
use super::super::testenv::{TestBus, TestEnv};
use super::super::wait::WAIT_TIMEOUT_EXIT_CODE;
use super::{
    TaskChange, TaskWatchEvent, TaskWatchOptions, follow_task_changes, run_task_watch_with_ready,
};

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
    if state == TaskState::Active {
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
            // Closing needs a resolution; other moves ignore it.
            resolution: state
                .is_terminal()
                .then(|| "closed by the watch test".to_string()),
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
                data_socket: None,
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
    move_task(&h.svc, &t_other, TaskState::Active);
    move_task(&h.svc, &t_want, TaskState::Active);

    let (watch_ctx, out_buf) = make_watcher_ctx(h.cfg.clone());
    // Prove zero bus.sock dials: control.sock serves both events_subscribe and OP_TASKS!
    watch_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden when control.sock is up"));

    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        source: "rmuxai".into(),
        states: vec![TaskState::Blocked],
        timeout: WAIT,
        json: true,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&watch_ctx, &opts, ready_tx));

    ready_rx
        .recv_timeout(WAIT)
        .expect("task watch subscribed and snapshotted");

    // Non-matching source transition must NOT wake the watcher.
    move_task(&h.svc, &t_other, TaskState::Blocked);
    // Matching rmuxai task transitions active -> blocked -> wakes watcher immediately.
    move_task(&h.svc, &t_want, TaskState::Blocked);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 1, "expected exactly 1 JSON event, got:\n{out}");
    let ev: TaskWatchEvent = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(ev.item.id, t_want);
    assert_eq!(ev.from_state, Some(TaskState::Active));
    assert_eq!(ev.item.state, TaskState::Blocked);

    // Without `--next`, an already-matching task returns immediately.
    let (immediate_ctx, imm_buf) = make_watcher_ctx(h.cfg.clone());
    immediate_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (rtx, _rrx) = mpsc::channel();
    run_task_watch_with_ready(
        &immediate_ctx,
        &TaskWatchOptions {
            ids: vec![t_want.clone()],
            states: vec![TaskState::Blocked],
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
    assert_eq!(imm_ev.item.state, TaskState::Blocked);

    // With `--next`, an already-matching task is ignored and a short timeout exits 2.
    let (next_ctx, _next_buf) = make_watcher_ctx(h.cfg.clone());
    next_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (ntx, _nrx) = mpsc::channel();
    let err = run_task_watch_with_ready(
        &next_ctx,
        &TaskWatchOptions {
            ids: vec![t_want.clone()],
            states: vec![TaskState::Blocked],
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
    move_task(&h.svc, &t1, TaskState::Active);
    move_task(&h.svc, &t2, TaskState::Active);

    // 1. Flag validation on `agent wait`: cannot mix `--task` with positional agent names or `--interval`.
    let (mut bad_ctx, _) = make_watcher_ctx(h.cfg.clone());
    let mix_err = run_words(
        &mut bad_ctx,
        &["wait", "worker", "--task", &t1, "--for", "blocked"],
    )
    .unwrap_err();
    assert!(
        format!("{mix_err:#}").contains("cannot mix --task"),
        "{mix_err:#}"
    );
    let interval_err = run_words(
        &mut bad_ctx,
        &[
            "wait",
            "--task",
            &t1,
            "--for",
            "blocked",
            "--interval",
            "1s",
        ],
    )
    .unwrap_err();
    assert!(
        format!("{interval_err:#}").contains("--interval is not used with --task"),
        "{interval_err:#}"
    );
    // Invalid states are refused cleanly.
    let old_state_err =
        run_words(&mut bad_ctx, &["wait", "--task", &t1, "--for", "review"]).unwrap_err();
    assert!(
        format!("{old_state_err:#}").contains("invalid task state"),
        "{old_state_err:#}"
    );

    // 2. Multi-task `wait_all = true` (`agent wait --task t1 --task t2 --for blocked`):
    //    waits until BOTH reach `blocked`, printing each as it arrives.
    let (wait_ctx, out_buf) = make_watcher_ctx(h.cfg.clone());
    wait_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        ids: vec![t1.clone(), t2.clone()],
        states: vec![TaskState::Blocked],
        wait_all: true,
        timeout: WAIT,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&wait_ctx, &opts, ready_tx));

    ready_rx.recv_timeout(WAIT).unwrap();
    move_task(&h.svc, &t1, TaskState::Blocked);
    move_task(&h.svc, &t2, TaskState::Blocked);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    assert!(out.contains(&format!("{t1}: active -> blocked")), "{out}");
    assert!(out.contains(&format!("{t2}: active -> blocked")), "{out}");

    // 3. `agent wait --task t1 --for blocked --json` CLI path returns immediately.
    let (mut cli_ctx, cli_buf) = make_watcher_ctx(h.cfg.clone());
    cli_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    run_words(
        &mut cli_ctx,
        &["wait", "--task", &t1, "--for", "blocked", "--json"],
    )
    .unwrap();
    let cli_out = String::from_utf8(cli_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(cli_out.trim()).unwrap();
    assert_eq!(ev.item.id, t1);
    assert_eq!(ev.item.state, TaskState::Blocked);

    h.stop();
}

/// Runs `follow_task_changes` on a thread, handing what it sees to the
/// returned channel until `stop_at` is seen (its `on` then says stop).
fn follow_until(
    control_sock: std::path::PathBuf,
    connect: crate::cli::root::BusConnector,
    stop_at: String,
) -> (
    mpsc::Receiver<TaskChange>,
    std::thread::JoinHandle<anyhow::Result<()>>,
) {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        // A stop signal never given (both ends live while it runs).
        let (stop_rd, _stop_wr) = std::os::unix::net::UnixStream::pair().unwrap();
        let stop = std::os::fd::AsRawFd::as_raw_fd(&stop_rd);
        follow_task_changes(&control_sock, &connect, stop, &mut |c| {
            let done = c == TaskChange::Id(stop_at.clone());
            let _ = tx.send(c);
            !done
        })
    });
    (rx, handle)
}

/// The index watcher's work feed over control.sock: `All` once subscribed
/// (the barrier), then each changed item's id, with no bus.sock dial; it
/// returns when its `on` says stop.
/// SIGINT's disposition now.
fn sigint_handler() -> libc::sighandler_t {
    // SAFETY: reads the disposition only (a null new action).
    unsafe {
        let mut old: libc::sigaction = std::mem::zeroed();
        libc::sigaction(libc::SIGINT, std::ptr::null(), &mut old);
        old.sa_sigaction
    }
}

#[test]
fn follow_task_changes_over_control_sock_names_each_changed_item() {
    // No other test swaps signal handlers meanwhile.
    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(h) = ControlTestHarness::start() else {
        return;
    };
    let before = sigint_handler();
    let sock = control_socket_path(std::path::Path::new(&h.cfg.bus_dir()));
    let forbidden: crate::cli::root::BusConnector =
        Arc::new(|| anyhow::bail!("bus_connect forbidden when control.sock is up"));
    let t1 = create_task(&h.svc, "Before the feed", "rmuxai", "");
    let (rx, handle) = follow_until(sock, forbidden, t1.clone());
    assert_eq!(
        rx.recv_timeout(WAIT).unwrap(),
        TaskChange::All,
        "subscribed"
    );
    // The feed installs no signal handler: Ctrl-C still ends the watcher.
    assert_eq!(
        sigint_handler(),
        before,
        "SIGINT's disposition is untouched"
    );
    move_task(&h.svc, &t1, TaskState::Active);
    let mut seen = Vec::new();
    loop {
        let c = rx.recv_timeout(WAIT).expect("the change event");
        let last = c == TaskChange::Id(t1.clone());
        seen.push(c);
        if last {
            break;
        }
    }
    handle.join().unwrap().unwrap();
    assert!(seen.contains(&TaskChange::Id(t1)), "{seen:?}");
    h.stop();
}

/// The same feed over bus.sock when control.sock is absent.
#[test]
fn follow_task_changes_falls_back_to_bus_sock() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
    env.change_cfg(|c| {
        c.host = "hub".into();
    });
    let bus_dir_env = bus.dir.path().to_string_lossy().into_owned();
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir_env, "hub"));
    let svc = Arc::clone(env.ctx.service().unwrap());
    let _ = env.ctx.store().unwrap().task_meta("hub");
    let handler = Arc::new(bus_handler_with_restart_and_version(&env.ctx, None, None).unwrap());
    let rpc = serve_rpc(&bus.conn, "hub", handler, ALL_OPS).unwrap();
    let t1 = create_task(&svc, "Fallback feed task", "rmuxai", "");
    let sock = control_socket_path(std::path::Path::new(&env.ctx.cfg().bus_dir()));
    assert!(!sock.exists(), "no control.sock here");
    let (rx, handle) = follow_until(sock, env.ctx.bus_connector(), t1.clone());
    assert_eq!(
        rx.recv_timeout(WAIT).unwrap(),
        TaskChange::All,
        "subscribed"
    );
    move_task(&svc, &t1, TaskState::Active);
    loop {
        if rx.recv_timeout(WAIT).expect("the change event") == TaskChange::Id(t1.clone()) {
            break;
        }
    }
    handle.join().unwrap().unwrap();
    rpc.stop();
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
    move_task(&svc, &t_id, TaskState::Active);

    let (watch_ctx, out_buf) = make_watcher_ctx(cfg);
    let bus_dir_watch = bus.dir.path().to_string_lossy().into_owned();
    watch_ctx.set_bus_connect(move || agent_bus::connect_local(&bus_dir_watch, "hub"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let opts = TaskWatchOptions {
        ids: vec![t_id.clone()],
        states: vec![TaskState::Blocked],
        store: "hub".into(),
        timeout: WAIT,
        json: true,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || run_task_watch_with_ready(&watch_ctx, &opts, ready_tx));

    ready_rx.recv_timeout(WAIT).expect("fallback watcher ready");
    move_task(&svc, &t_id, TaskState::Blocked);

    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(ev.item.id, t_id);
    assert_eq!(ev.from_state, Some(TaskState::Active));
    assert_eq!(ev.item.state, TaskState::Blocked);

    rpc.stop();
}

static SIGWINCH_NOTIFY_FD: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(-1);

extern "C" fn on_sigwinch(_: libc::c_int) {
    let fd = SIGWINCH_NOTIFY_FD.load(std::sync::atomic::Ordering::Acquire);
    if fd >= 0 {
        let byte: u8 = 1;
        // SAFETY: async-signal-safe write to non-blocking pipe owned by `SigwinchGuard`.
        let _ = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
    }
}

struct SigwinchGuard {
    prev: libc::sigaction,
    notify_rd: std::os::fd::OwnedFd,
    _notify_wr: std::os::fd::OwnedFd,
}

impl SigwinchGuard {
    fn install() -> Self {
        use std::os::fd::AsRawFd;
        let (rd, wr) = super::super::signals::nonblocking_pipe().unwrap();
        SIGWINCH_NOTIFY_FD.store(wr.as_raw_fd(), std::sync::atomic::Ordering::SeqCst);
        let mut prev: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
        sa.sa_sigaction = on_sigwinch as extern "C" fn(libc::c_int) as libc::sighandler_t;
        sa.sa_flags = 0; // Ensure EINTR is delivered to poll(2).
        // SAFETY: valid sigaction structs and async-signal-safe handler.
        unsafe {
            libc::sigemptyset(&mut sa.sa_mask);
            assert_eq!(libc::sigaction(libc::SIGWINCH, &sa, &mut prev), 0);
        }
        Self {
            prev,
            notify_rd: rd,
            _notify_wr: wr,
        }
    }

    fn wait_delivered(&self, timeout: Duration) {
        use std::os::fd::AsRawFd;
        let mut pfd = libc::pollfd {
            fd: self.notify_rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let rem = deadline
                .checked_duration_since(std::time::Instant::now())
                .expect("SIGWINCH delivery timed out");
            let ms = rem.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
            // SAFETY: valid single pollfd entry.
            let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
            if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            assert!(rc > 0, "SIGWINCH notification pipe did not become readable");
            let mut b = [0u8; 1];
            // SAFETY: draining the 1-byte notification from our own pipe.
            let n = unsafe { libc::read(self.notify_rd.as_raw_fd(), b.as_mut_ptr().cast(), 1) };
            assert_eq!(n, 1);
            return;
        }
    }
}

impl Drop for SigwinchGuard {
    fn drop(&mut self) {
        // SAFETY: restore prior SIGWINCH disposition before closing pipe FDs.
        unsafe {
            libc::sigaction(libc::SIGWINCH, &self.prev, std::ptr::null_mut());
        }
        SIGWINCH_NOTIFY_FD.store(-1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn task_watch_survives_sigwinch_eintr_on_control_sock_and_cancel_poll() {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicBool, Ordering};

    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
    let sigwinch = SigwinchGuard::install();

    // 1. Direct test of `poll_fd_until_ready` (used by `bus.sock` `cancel_thread`):
    //    delivering SIGWINCH must retry poll(2) on EINTR and only exit once the
    //    wake pipe actually receives a byte.
    let (wake_rd, wake_wr) = super::super::signals::nonblocking_pipe().unwrap();
    let (tid_tx, tid_rx) = mpsc::channel();
    let poll_done = Arc::new(AtomicBool::new(false));
    let poll_done_cl = Arc::clone(&poll_done);
    let rd_fd = wake_rd.as_raw_fd();
    let poll_handle = std::thread::spawn(move || {
        // SAFETY: pthread_self() returns the calling thread's ID.
        let _ = tid_tx.send(unsafe { libc::pthread_self() });
        super::poll_fd_until_ready(rd_fd);
        poll_done_cl.store(true, Ordering::SeqCst);
    });
    let poll_tid = tid_rx.recv_timeout(WAIT).unwrap();
    // Deliver SIGWINCH twice; neither may wake `poll_fd_until_ready`.
    for _ in 0..2 {
        // SAFETY: `poll_tid` is a live thread joined below.
        assert_eq!(unsafe { libc::pthread_kill(poll_tid, libc::SIGWINCH) }, 0);
        sigwinch.wait_delivered(WAIT);
    }
    assert!(
        !poll_done.load(Ordering::SeqCst),
        "poll_fd_until_ready exited early on SIGWINCH EINTR"
    );
    let byte: u8 = 1;
    // SAFETY: writing 1 byte to open wake pipe ends `poll_fd_until_ready`.
    assert_eq!(
        unsafe { libc::write(wake_wr.as_raw_fd(), (&byte as *const u8).cast(), 1) },
        1
    );
    poll_handle.join().unwrap();
    assert!(poll_done.load(Ordering::SeqCst));

    // 2. End-to-end `control.sock` watcher: delivering SIGWINCH directly to the
    //    watcher thread must NOT cause a silent exit 0; it must keep waiting
    //    and exit only on the real task transition.
    let Some(h) = ControlTestHarness::start() else {
        return;
    };
    let t_id = create_task(&h.svc, "SIGWINCH target", "rmuxai", "");
    move_task(&h.svc, &t_id, TaskState::Active);

    let (watch_ctx, out_buf) = make_watcher_ctx(h.cfg.clone());
    watch_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (ready_tx, ready_rx) = mpsc::channel();
    let (wtid_tx, wtid_rx) = mpsc::channel();
    let watch_done = Arc::new(AtomicBool::new(false));
    let watch_done_cl = Arc::clone(&watch_done);
    let opts = TaskWatchOptions {
        ids: vec![t_id.clone()],
        states: vec![TaskState::Blocked],
        timeout: WAIT,
        json: true,
        ..Default::default()
    };
    let handle = std::thread::spawn(move || {
        // SAFETY: pthread_self() returns the calling thread's ID.
        let _ = wtid_tx.send(unsafe { libc::pthread_self() });
        let res = run_task_watch_with_ready(&watch_ctx, &opts, ready_tx);
        watch_done_cl.store(true, Ordering::SeqCst);
        res
    });

    let watcher_tid = wtid_rx.recv_timeout(WAIT).unwrap();
    ready_rx.recv_timeout(WAIT).expect("watcher ready");

    for _ in 0..2 {
        // SAFETY: `watcher_tid` is a live thread joined below.
        assert_eq!(
            unsafe { libc::pthread_kill(watcher_tid, libc::SIGWINCH) },
            0
        );
        sigwinch.wait_delivered(WAIT);
    }
    assert!(
        !watch_done.load(Ordering::SeqCst),
        "control.sock watcher exited early on SIGWINCH EINTR"
    );

    // Real transition wakes the watcher and emits the JSON event.
    move_task(&h.svc, &t_id, TaskState::Blocked);
    handle.join().unwrap().unwrap();
    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(ev.item.id, t_id);
    assert_eq!(ev.from_state, Some(TaskState::Active));
    assert_eq!(ev.item.state, TaskState::Blocked);

    h.stop();
}

#[test]
fn task_watch_control_sock_survives_reconnect_before_serves_tasks_and_write_timeout_exits_2() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::os::unix::net::{UnixListener, UnixStream};

    let _guard = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());

    // 1. M4: mock control.sock emits `Connected { reason: "reconnected" }` before
    //    `serves/tasks` is advertised (so the first resync RPC fails), then emits
    //    `Alive { up: true }` once `serves/tasks` returns and delivers the new state.
    let env = TestEnv::new();
    let cfg = env.ctx.cfg().clone();
    std::fs::create_dir_all(cfg.bus_dir()).unwrap();
    let sock_path = control_socket_path(std::path::Path::new(&cfg.bus_dir()));
    let listener = UnixListener::bind(&sock_path).unwrap();

    let server_handle = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;

        let read_req_id = |r: &mut BufReader<UnixStream>| -> u64 {
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
            v["id"].as_u64().unwrap()
        };
        let write_json = |w: &mut UnixStream, v: &serde_json::Value| {
            let mut s = serde_json::to_string(v).unwrap();
            s.push('\n');
            w.write_all(s.as_bytes()).unwrap();
        };

        // 1) Hello
        let id = read_req_id(&mut reader);
        write_json(&mut writer, &serde_json::json!({"id": id, "ok": true}));
        // 2) EventsSubscribe
        let id = read_req_id(&mut reader);
        write_json(&mut writer, &serde_json::json!({"id": id, "ok": true}));
        // 3) Initial snapshot -> task is active
        let id = read_req_id(&mut reader);
        let item_active = agent_bus::TaskItem {
            id: "hub-t9".into(),
            title: "Reconnect test".into(),
            source: "rmuxai".into(),
            state: TaskState::Active,
            version: 1,
            ..Default::default()
        };
        write_json(
            &mut writer,
            &serde_json::json!({
                "id": id,
                "ok": true,
                "data": TaskReply::Items(vec![item_active]),
            }),
        );
        // 4) Emit Connected { reason: "reconnected" } before serves/tasks returns
        let connected = agent_wire::ControlEvent {
            ev: agent_wire::CONTROL_EV_BUS.into(),
            bus_instance: "inst1".into(),
            host_ver: 1,
            event: agent_wire::KindedEvent::Connected {
                at: agent_bus::Time::parse_rfc3339("2026-12-09T10:00:00Z").unwrap(),
                reason: "reconnected".into(),
            },
        };
        write_json(&mut writer, &serde_json::to_value(connected).unwrap());
        // 5) Resync RPC fails because serves/tasks is not yet advertised
        let id = read_req_id(&mut reader);
        write_json(
            &mut writer,
            &serde_json::json!({
                "id": id,
                "ok": false,
                "error": "no host currently advertises serves/tasks",
            }),
        );
        // 6) Emit Alive { up: true } -> watcher resyncs and sees `done`
        let alive = agent_wire::ControlEvent {
            ev: agent_wire::CONTROL_EV_BUS.into(),
            bus_instance: "inst1".into(),
            host_ver: 2,
            event: agent_wire::KindedEvent::Alive {
                at: agent_bus::Time::parse_rfc3339("2026-12-09T10:00:01Z").unwrap(),
                host: "hub".into(),
                up: true,
            },
        };
        write_json(&mut writer, &serde_json::to_value(alive).unwrap());
        let id = read_req_id(&mut reader);
        let item_done = agent_bus::TaskItem {
            id: "hub-t9".into(),
            title: "Reconnect test".into(),
            source: "rmuxai".into(),
            state: TaskState::Done,
            version: 2,
            ..Default::default()
        };
        write_json(
            &mut writer,
            &serde_json::json!({
                "id": id,
                "ok": true,
                "data": TaskReply::Items(vec![item_done]),
            }),
        );
    });

    let (watch_ctx, out_buf) = make_watcher_ctx(cfg);
    watch_ctx.set_bus_connect(|| anyhow::bail!("bus_connect forbidden"));
    let (rtx, _rrx) = mpsc::channel();
    run_task_watch_with_ready(
        &watch_ctx,
        &TaskWatchOptions {
            source: "rmuxai".into(),
            states: vec![TaskState::Done],
            timeout: WAIT,
            json: true,
            ..Default::default()
        },
        rtx,
    )
    .unwrap();
    server_handle.join().unwrap();

    let out = String::from_utf8(out_buf.lock().unwrap().clone()).unwrap();
    let ev: TaskWatchEvent = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(ev.item.id, "hub-t9");
    assert_eq!(ev.from_state, Some(TaskState::Active));
    assert_eq!(ev.item.state, TaskState::Done);

    // 2. L7: `send_op` write timeout when deadline expires returns exit code 2
    //    (`WAIT_TIMEOUT_EXIT_CODE`), not plain exit 1.
    let (client_sock, _peer_sock) = UnixStream::pair().unwrap();
    let mut client = super::ControlClient::new(client_sock).unwrap();
    let interrupts = super::super::signals::Interrupts::with_wake().unwrap();
    // Fill the non-blocking socket send buffer so the next write hits WouldBlock.
    let filler = vec![b'x'; 65536];
    loop {
        match std::io::Write::write(&mut client.stream, &filler) {
            Ok(0) => break,
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("unexpected socket fill error: {e}"),
        }
    }
    let past_deadline = Some(std::time::Instant::now());
    let err = client
        .send_op(
            agent_wire::ControlOp::Hello {
                client: "timeout-test".into(),
            },
            past_deadline,
            &interrupts,
        )
        .unwrap_err();
    assert_eq!(
        exit::exit_code(&err),
        WAIT_TIMEOUT_EXIT_CODE,
        "expected exit code 2 on write timeout, got: {err:#}"
    );
}
