use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_bus::{
    AgentInfo, CallbackSubscription, Caller, CaptureRequest, CaptureResponse, Conn, Context,
    Daemon, DaemonConfig, DeliverResponse, FRICTION_RESOLVE, FrictionEntry, FrictionRef,
    FrictionRequest, FrictionResponse, Handler, Identity, InputFailed, InputOpened, InputRequest,
    InputSent, InputSize, KEYS_NO_TERMINAL, KeysRequest, KeysResponse, ListRequest, ListResponse,
    LogsRequest, LogsResponse, Msg, Observation, PeerBundle, RespondRequest, ResumeRequest,
    ResumeResponse, ScreenFrames, ScreenOpened, ScreenRequest, SendRequest, SendResponse,
    SpawnRequest, SpawnResponse, StateEntryInfo, StateRequest, StateResponse, StatusEvent,
    StatusRequest, StatusResponse, Time, WaitOptions, connect_local, init_identity, publish_status,
    start_daemon, subject_rpc_from, subject_status, trust_peer,
};
use tempfile::TempDir;

const MAX_SOCKET_PATH: usize = 103;

/// A temp dir of mode 0700 whatever the umask (macOS's is 022): agent-busd refuses a bus dir
/// that group or others can reach.
pub fn test_tempdir() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::Builder::new()
        .prefix("ab-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus.sock");
    let len = sock.as_os_str().len();
    assert!(
        len <= MAX_SOCKET_PATH,
        "socket path {} is {len} bytes, over the {MAX_SOCKET_PATH}-byte sun_path limit",
        sock.display()
    );
    dir
}

/// The `agent-busd` binary for tests (`agent_bus::installed_busd`), or `None`,
/// and the test skips.
pub fn busd_binary() -> Option<PathBuf> {
    let found = agent_bus::installed_busd();
    if found.is_none() {
        eprintln!(
            "skipping test: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
    }
    found
}

pub fn require_busd() -> Option<PathBuf> {
    busd_binary()
}

/// One simulated machine: a bus dir with an identity.
pub struct BusHost {
    pub name: String,
    pub temp: TempDir,
    pub id: Identity,
}

impl BusHost {
    pub fn new(name: &str) -> Self {
        let temp = test_tempdir();
        let id = init_identity(temp.path(), name).unwrap_or_else(|e| panic!("init {name}: {e}"));
        Self {
            name: name.to_string(),
            temp,
            id,
        }
    }

    pub fn dir(&self) -> &Path {
        self.temp.path()
    }

    pub fn start(&self, leaf_listen: &str, remote_ops: Option<Vec<String>>) -> Daemon {
        let bin = require_busd().expect("agent-busd required");
        self.start_busd(bin, leaf_listen, remote_ops)
    }

    /// [`BusHost::start`] with the agent-busd at `bin` (an older one, say).
    pub fn start_busd(
        &self,
        bin: PathBuf,
        leaf_listen: &str,
        remote_ops: Option<Vec<String>>,
    ) -> Daemon {
        start_daemon(DaemonConfig {
            dir: self.dir().to_path_buf(),
            host: self.name.clone(),
            leaf_listen: leaf_listen.to_string(),
            remote_ops,
            busd_path: Some(bin),
        })
        .unwrap_or_else(|e| panic!("start {}: {e}", self.name))
    }

    pub fn connect(&self) -> Conn {
        connect_local(self.dir(), &self.name)
            .unwrap_or_else(|e| panic!("connect {}: {e}", self.name))
    }

    pub fn trust(&self, b: PeerBundle) {
        let peer = b.host.clone();
        trust_peer(self.dir(), b).unwrap_or_else(|e| panic!("{} trusting {peer}: {e}", self.name));
    }
}

/// Starts a throwaway single-host bus.
pub struct TestBus {
    pub host: BusHost,
    /// Held so the bus runs as long as the test does.
    #[allow(dead_code)]
    pub daemon: Daemon,
    pub conn: Conn,
}

impl TestBus {
    pub fn start() -> Option<Self> {
        let _ = require_busd()?;
        Some(Self::start_as("test"))
    }

    /// A bus for host `name` (agent-busd required).
    pub fn start_as(name: &str) -> Self {
        let host = BusHost::new(name);
        let daemon = host.start("", None);
        let conn = host.connect();
        Self { host, daemon, conn }
    }

    pub fn connect_another(&self) -> Conn {
        self.host.connect()
    }
}

#[allow(dead_code)]
pub struct LinkedPair {
    pub hub: BusHost,
    pub leaf: BusHost,
    pub hub_daemon: Daemon,
    pub leaf_daemon: Daemon,
    pub hub_conn: Conn,
    pub leaf_conn: Conn,
}

pub fn linked_pair(
    hub_ops: Option<Vec<String>>,
    leaf_ops: Option<Vec<String>>,
) -> Option<LinkedPair> {
    let _ = require_busd()?;
    let hub = BusHost::new("hub");
    let leaf = BusHost::new("leaf");
    hub.trust(leaf.id.public_bundle(""));
    let hub_daemon = hub.start("127.0.0.1:0", hub_ops);
    leaf.trust(
        hub.id
            .public_bundle(&format!("tls://{}", hub_daemon.leaf_addr())),
    );
    let leaf_daemon = leaf.start("", leaf_ops);
    wait_linked(&hub_daemon, 1);
    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    Some(LinkedPair {
        hub,
        leaf,
        hub_daemon,
        leaf_daemon,
        hub_conn,
        leaf_conn,
    })
}

pub fn wait_linked(d: &Daemon, n: usize) {
    await_::until(&format!("{n} linked peers"), || {
        let have = d.linked_peers();
        (format!("{have} linked peers"), have == n)
    });
}

/// Current byte length of `bus.log` in `dir` (0 if absent), used as the
/// starting offset for [`assert_link_refused`].
pub fn bus_log_len(dir: &Path) -> u64 {
    std::fs::metadata(dir.join(agent_bus::BUS_LOG_FILE))
        .map(|m| m.len())
        .unwrap_or(0)
}

fn is_tls_refusal_log_line(line: &str) -> bool {
    line.contains("WARN zenoh_link_tls::unicast:")
        && (line.contains("invalid peer certificate")
            || line.contains("received fatal alert:")
            || line.contains("peer sent no certificates")
            || line.contains("certificate verify failed"))
}

fn find_tls_refusal_from(log_path: &Path, offset: &mut u64) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(log_path).ok()?;
    let len = f.metadata().ok()?.len();
    if len <= *offset {
        return None;
    }
    f.seek(SeekFrom::Start(*offset)).ok()?;
    let mut raw = Vec::new();
    let _ = f.take(256 << 10).read_to_end(&mut raw).ok()?;
    if let Some(last_nl) = raw.iter().rposition(|&b| b == b'\n') {
        *offset += (last_nl + 1) as u64;
        let text = String::from_utf8_lossy(&raw[..=last_nl]);
        for line in text.lines() {
            if is_tls_refusal_log_line(line) {
                return Some(line.to_owned());
            }
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn wait_for_tls_refusal_log(hub_dir: &Path, mut offset: u64, timeout: Duration) -> Option<String> {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    let log_path = hub_dir.join(agent_bus::BUS_LOG_FILE);
    if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
        return Some(line);
    }

    // SAFETY: inotify_init1 with valid flags returns a new fd or -1.
    let raw_fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
    assert!(
        raw_fd >= 0,
        "inotify_init1 failed: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: `raw_fd` is a valid newly-opened inotify fd.
    let inotify_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
    let c_dir = CString::new(hub_dir.as_os_str().as_bytes()).expect("hub dir CString");
    // SAFETY: `inotify_fd` and `c_dir` are valid for the call.
    let wd = unsafe {
        libc::inotify_add_watch(
            inotify_fd.as_raw_fd(),
            c_dir.as_ptr(),
            libc::IN_MODIFY | libc::IN_CREATE | libc::IN_MOVED_TO,
        )
    };
    assert!(
        wd >= 0,
        "inotify_add_watch({}) failed: {}",
        hub_dir.display(),
        std::io::Error::last_os_error()
    );

    // Re-check after registering the watch so no write between the first check
    // and inotify_add_watch can be missed.
    if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
        return Some(line);
    }

    let deadline = Instant::now() + timeout;
    let mut ev_buf = [0u8; 4096];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        let mut pfd = libc::pollfd {
            fd: inotify_fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd` references our open `inotify_fd`.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return None;
        }
        if rc == 0 {
            return None;
        }
        // Drain pending non-blocking inotify events.
        loop {
            // SAFETY: reading from our non-blocking `inotify_fd` into `ev_buf`.
            let n = unsafe {
                libc::read(
                    inotify_fd.as_raw_fd(),
                    ev_buf.as_mut_ptr().cast(),
                    ev_buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
        }
        if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
            return Some(line);
        }
    }
}

#[cfg(target_os = "macos")]
fn wait_for_tls_refusal_log(hub_dir: &Path, mut offset: u64, timeout: Duration) -> Option<String> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    let log_path = hub_dir.join(agent_bus::BUS_LOG_FILE);
    if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
        return Some(line);
    }

    // SAFETY: kqueue() takes no arguments and returns a new fd or -1.
    let raw_kq = unsafe { libc::kqueue() };
    assert!(
        raw_kq >= 0,
        "kqueue failed: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: `raw_kq` is a newly created kqueue fd.
    let kq = unsafe { OwnedFd::from_raw_fd(raw_kq) };
    let _ = rustix::io::fcntl_setfd(&kq, rustix::io::FdFlags::CLOEXEC);

    let deadline = Instant::now() + timeout;
    let register_vnode = |fd: libc::c_int, fflags: u32, label: &str| {
        let change = libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `kq` is open and `change`/`zero` are initialized stack structs.
        let rc =
            unsafe { libc::kevent(kq.as_raw_fd(), &change, 1, std::ptr::null_mut(), 0, &zero) };
        assert!(
            rc >= 0,
            "kevent register ({label}) failed: {}",
            std::io::Error::last_os_error()
        );
    };

    let wait_kevent = |deadline: Instant| -> bool {
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            let ts = libc::timespec {
                tv_sec: left.as_secs() as libc::time_t,
                tv_nsec: left.subsec_nanos() as libc::c_long,
            };
            // SAFETY: zeroed kevent is valid output storage.
            let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
            // SAFETY: `kq` is open and `ev`/`ts` are valid stack structs.
            let rc = unsafe { libc::kevent(kq.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &ts) };
            if rc < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return false;
            }
            return rc > 0;
        }
    };

    // If `bus.log` does not exist yet (e.g. deleted before a hub restart),
    // watch `hub_dir` for its creation before attaching the vnode watch to it.
    let log_file = match std::fs::File::open(&log_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let dir_file = std::fs::File::open(hub_dir)
                .unwrap_or_else(|err| panic!("opening hub dir {}: {err}", hub_dir.display()));
            register_vnode(
                dir_file.as_raw_fd(),
                libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_RENAME,
                "hub_dir",
            );
            loop {
                match std::fs::File::open(&log_path) {
                    Ok(f) => break f,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        if !wait_kevent(deadline) {
                            return None;
                        }
                    }
                    Err(err) => panic!("opening {}: {err}", log_path.display()),
                }
            }
        }
        Err(e) => panic!("opening {}: {e}", log_path.display()),
    };

    register_vnode(
        log_file.as_raw_fd(),
        libc::NOTE_WRITE | libc::NOTE_EXTEND,
        "bus.log",
    );

    if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
        return Some(line);
    }

    while wait_kevent(deadline) {
        if let Some(line) = find_tls_refusal_from(&log_path, &mut offset) {
            return Some(line);
        }
    }
    None
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn wait_for_tls_refusal_log(_hub_dir: &Path, _offset: u64, _timeout: Duration) -> Option<String> {
    compile_error!("wait_for_tls_refusal_log requires Linux inotify or macOS kqueue");
}

/// Waits for the hub's `bus.log` to record a rejected TLS handshake (at or
/// after `from_offset`), then asserts none of `daemons` linked. The timeout is
/// only an upper bound for failure.
pub fn assert_link_refused(hub_dir: &Path, from_offset: u64, daemons: &[&Daemon]) {
    let matched = wait_for_tls_refusal_log(hub_dir, from_offset, Duration::from_secs(10));
    for (i, d) in daemons.iter().enumerate() {
        assert_eq!(d.linked_peers(), 0, "daemon {i} linked");
    }
    assert!(
        matched.is_some(),
        "timed out waiting for TLS handshake refusal in {}; log:\n{}",
        hub_dir.join(agent_bus::BUS_LOG_FILE).display(),
        std::fs::read_to_string(hub_dir.join(agent_bus::BUS_LOG_FILE)).unwrap_or_default()
    );
}

pub fn wait_interest(sub: &Conn, pub_conn: &Conn, pub_host: &str) {
    let subj = subject_status(pub_host, "interest-probe");
    let _probe = sub.subscribe(&subj).expect("subscribe probe");
    sub.flush().expect("flush probe");
    pub_conn
        .wait_matching(&subj, Duration::from_secs(20))
        .unwrap_or_else(|e| panic!("waiting for subscriber interest on {subj}: {e:#}"));
}

pub fn settle_link(hub_conn: &Conn, leaf_conn: &Conn) {
    wait_interest(hub_conn, leaf_conn, "leaf");
    wait_interest(leaf_conn, hub_conn, "hub");
}

pub fn serve(nc: &Conn, host: &str) -> CallbackSubscription {
    answer_all(nc, host, |m| format!("ran {}", m.subject))
}

pub fn answer_all(
    nc: &Conn,
    host: &str,
    answer: impl Fn(&Msg) -> String + Send + Sync + 'static,
) -> CallbackSubscription {
    let sub = nc
        .serve(&subject_rpc_from(host, "*", "*"), move |m| {
            let reply = answer(&m);
            let _ = m.respond(reply.into_bytes());
        })
        .expect("subscribe wildcard rpc");
    nc.flush().expect("flush wildcard rpc");
    sub
}

pub fn request_once(nc: &Conn, host: &str, op: &str) -> anyhow::Result<String> {
    let msg = nc.request(
        &subject_rpc_from(host, op, nc.caller()),
        b"{}".to_vec(),
        Duration::from_secs(1),
    )?;
    Ok(String::from_utf8_lossy(&msg.data).into_owned())
}

pub fn request(nc: &Conn, host: &str, op: &str) -> anyhow::Result<String> {
    let mut data = String::new();
    let mut last_err: Option<anyhow::Error> = None;
    await_::poll(Duration::from_secs(5), || {
        match nc.request(
            &subject_rpc_from(host, op, nc.caller()),
            b"{}".to_vec(),
            Duration::from_millis(200),
        ) {
            Ok(msg) => {
                data = String::from_utf8_lossy(&msg.data).into_owned();
                last_err = None;
                ("ok".to_string(), true)
            }
            Err(e) => {
                let s = e.to_string();
                last_err = Some(e);
                (s, false)
            }
        }
    });
    match last_err {
        None => Ok(data),
        Some(e) => Err(e),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum RecordedReq {
    List(ListRequest),
    Status(StatusRequest),
    Capture(CaptureRequest),
    Send(SendRequest),
    Respond(RespondRequest),
    Deliver(RespondRequest),
    Keys(KeysRequest),
    Spawn(SpawnRequest),
    Friction(String),
    Logs(LogsRequest),
    Resume(ResumeRequest),
    /// A manage request, by its `sessions`.
    Manage(i64),
    State(StateRequest),
    Screen(ScreenRequest),
    Input(InputRequest),
}

pub const LAZY_DELAY: Duration = Duration::from_millis(200);

pub struct FakeRpc {
    got: Mutex<Vec<RecordedReq>>,
    /// Who called `list` and `send`, as each handler's context said.
    callers: Mutex<Vec<Option<Caller>>>,
    slow_started: (Mutex<bool>, Condvar),
}

impl FakeRpc {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            got: Mutex::new(Vec::new()),
            callers: Mutex::new(Vec::new()),
            slow_started: (Mutex::new(false), Condvar::new()),
        })
    }

    fn record(&self, r: RecordedReq) {
        self.got.lock().unwrap().push(r);
    }

    fn record_caller(&self, ctx: &Context) {
        self.callers.lock().unwrap().push(ctx.caller().cloned());
    }

    pub fn last(&self) -> Option<RecordedReq> {
        self.got.lock().unwrap().last().cloned()
    }

    /// The caller the last `list` or `send` handler saw (`None`: a context
    /// with no caller).
    pub fn last_caller(&self) -> Option<Caller> {
        self.callers.lock().unwrap().last().cloned().flatten()
    }

    pub fn wait_slow_started(&self) {
        let (lock, cvar) = &self.slow_started;
        let mut started = lock.lock().unwrap();
        while !*started {
            started = cvar.wait(started).unwrap();
        }
    }

    fn check(&self, ctx: &Context, agent: &str) -> anyhow::Result<()> {
        match agent {
            "ghost" => anyhow::bail!("agent \"ghost\" not found"),
            "slow" => {
                {
                    let (lock, cvar) = &self.slow_started;
                    *lock.lock().unwrap() = true;
                    cvar.notify_all();
                }
                let err = ctx.wait_done();
                Err(err.into())
            }
            "lazy" => {
                if let Some(err) = ctx.sleep_or_done(LAZY_DELAY) {
                    return Err(err.into());
                }
                Ok(())
            }
            "boom" => panic!("handler bug"),
            _ => Ok(()),
        }
    }
}

impl Handler for FakeRpc {
    fn list(&self, ctx: &Context, req: ListRequest) -> anyhow::Result<ListResponse> {
        self.record_caller(ctx);
        self.record(RecordedReq::List(req));
        Ok(ListResponse {
            agents: vec![AgentInfo {
                name: "worker".to_string(),
                session: "agent-worker".to_string(),
                backend: "claude".to_string(),
                ..Default::default()
            }],
            agent_binary: "/opt/rmux/agent".to_string(),
            ..Default::default()
        })
    }

    fn status(&self, ctx: &Context, req: StatusRequest) -> anyhow::Result<StatusResponse> {
        self.record(RecordedReq::Status(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(StatusResponse {
            status: "waiting".to_string(),
            source: "report".to_string(),
            tool: "Bash".to_string(),
            ..Default::default()
        })
    }

    fn capture(&self, ctx: &Context, req: CaptureRequest) -> anyhow::Result<CaptureResponse> {
        self.record(RecordedReq::Capture(req.clone()));
        self.check(ctx, &req.agent)?;
        // "oldhost" answers as a host that predates grid capture, ignoring `grid`: with `raw`,
        // termd's vt text (the program's escape sequences in it), else plain text. Others send
        // cells when asked, with a styled run and a run whose text carries controls a hostile
        // host might slip in.
        if req.agent == "oldhost" {
            let output = if req.raw {
                "a\x1b[3Cb\x1b]0;title\x07 \x1b[1mbold\x1b[0m\n"
            } else {
                "a   b bold\n"
            };
            return Ok(CaptureResponse {
                output: output.to_string(),
                grid: None,
            });
        }
        if req.grid {
            let grid = serde_json::from_value(serde_json::json!({
                "rows": 1, "cols": 80,
                "grid": [{"runs": [
                    {"text": format!("screen of {}", req.agent)},
                    {"text": " red", "fg": 1, "attrs": ["bold"]},
                    {"text": "\u{1b}[2J\u{7}x"}
                ]}],
                "cursor": {"row": 0, "col": 3, "visible": true}
            }))
            .unwrap();
            return Ok(CaptureResponse {
                output: String::new(),
                grid: Some(grid),
            });
        }
        Ok(CaptureResponse {
            output: format!("screen of {}", req.agent),
            grid: None,
        })
    }

    fn send(&self, ctx: &Context, req: SendRequest) -> anyhow::Result<Option<SendResponse>> {
        self.record_caller(ctx);
        self.record(RecordedReq::Send(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(Some(SendResponse {
            status: "idle".to_string(),
            typed: 1,
            ..Default::default()
        }))
    }

    fn respond(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Respond(req.clone()));
        self.check(ctx, &req.agent)
    }

    fn deliver(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<DeliverResponse> {
        self.record(RecordedReq::Deliver(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(DeliverResponse {
            typed: 2,
            ..Default::default()
        })
    }

    fn keys(&self, ctx: &Context, req: KeysRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Keys(req.clone()));
        self.check(ctx, &req.agent)
    }

    /// Types into any terminal but "ghost", which isn't there.
    fn keys_terminal(&self, _ctx: &Context, req: KeysRequest) -> anyhow::Result<KeysResponse> {
        self.record(RecordedReq::Keys(req.clone()));
        if req.terminal == "ghost" {
            return Ok(KeysResponse {
                typed: false,
                reason: KEYS_NO_TERMINAL.to_string(),
                ..Default::default()
            });
        }
        Ok(KeysResponse {
            typed: true,
            ..Default::default()
        })
    }

    fn spawn(&self, ctx: &Context, req: SpawnRequest) -> anyhow::Result<SpawnResponse> {
        self.record(RecordedReq::Spawn(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(SpawnResponse {
            name: req.agent.clone(),
            session: format!("agent-{}", req.agent),
            backend: req.backend,
            spawned_by: req.spawned_by,
            cwd: req.cwd,
            task_file: req.task_file,
            status: "idle".to_string(),
            ..Default::default()
        })
    }

    fn friction(&self, _ctx: &Context, req: FrictionRequest) -> anyhow::Result<FrictionResponse> {
        self.record(RecordedReq::Friction(req.action.clone()));
        Ok(FrictionResponse {
            entries: vec![FrictionEntry {
                host: "h1".to_string(),
                id: 34,
                uid: "h1-34".to_string(),
                status: "open".to_string(),
                summary: "trust \x1b]0;evil\x07prompt".to_string(),
                links: vec![FrictionRef {
                    host: "laptop".to_string(),
                    id: 4,
                    uid: "laptop-4".to_string(),
                }],
                filed_by: "le\x1b]0;evil\x07ad".to_string(),
                ..Default::default()
            }],
            missing: vec![35],
            resolved: req.action == FRICTION_RESOLVE,
            more: 0,
        })
    }

    fn logs(&self, ctx: &Context, req: LogsRequest) -> anyhow::Result<LogsResponse> {
        self.record(RecordedReq::Logs(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(LogsResponse {
            output: "12:04:31 say    \x1b]0;evil\x07hi\n".to_string(),
            hint: "printing \x1b[2Jterminal log".to_string(),
            truncated: 3,
            scrubbed: true,
            parts: req.parts(),
            ..Default::default()
        })
    }

    fn resume(&self, ctx: &Context, req: ResumeRequest) -> anyhow::Result<ResumeResponse> {
        self.record(RecordedReq::Resume(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(ResumeResponse {
            name: req.agent.clone(),
            session: format!("agent-{}", req.agent),
            backend: "claude".to_string(),
            session_id: "5f0c".to_string(),
            cwd: "/srv/project".to_string(),
            held: 2,
            status: "idle".to_string(),
            ..Default::default()
        })
    }

    /// Answers with the number of manage requests it has run so far (as
    /// `usage_pending`), so a test tells a reused reply from a new one.
    fn manage(
        &self,
        _ctx: &Context,
        req: agent_wire::ManageRequest,
    ) -> anyhow::Result<agent_wire::HostView> {
        self.record(RecordedReq::Manage(req.sessions));
        let runs = self
            .got
            .lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, RecordedReq::Manage(_)))
            .count();
        Ok(agent_wire::HostView {
            usage_pending: runs as i64,
            ..Default::default()
        })
    }

    /// Has one key, "progress", whose value carries a terminal escape; asked
    /// for another key, it names the keys set.
    fn state(&self, ctx: &Context, req: StateRequest) -> anyhow::Result<StateResponse> {
        self.record(RecordedReq::State(req.clone()));
        self.check(ctx, &req.agent)?;
        if !req.key.is_empty() && req.key != "progress" {
            return Ok(StateResponse {
                keys: vec!["progress".to_string(), "\x1b]0;evil\x07x".to_string()],
                ..Default::default()
            });
        }
        Ok(StateResponse {
            entries: vec![StateEntryInfo {
                key: "progress".to_string(),
                value: "3/5 \x1b]0;evil\x07files\nnext line".to_string(),
                updated_at: agent_bus::time_now(),
            }],
            redacted: vec!["progress".to_string()],
            ..Default::default()
        })
    }

    fn screen_open(&self, ctx: &Context, req: ScreenRequest) -> anyhow::Result<ScreenOpened> {
        self.record(RecordedReq::Screen(req.clone()));
        let check_name = if !req.agent.is_empty() {
            req.agent.as_str()
        } else {
            req.terminal.as_str()
        };
        self.check(ctx, check_name)?;
        Ok(ScreenOpened {
            stream: "s1".to_string(),
            handle: 7,
            cols: 80,
            rows: 24,
            seq: 100,
            instance: "inst-1".to_string(),
            generation: 2,
            watched: !req.viewer.is_empty(),
        })
    }

    fn screen_view(
        &self,
        _ctx: &Context,
        req: ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenView> {
        self.record(RecordedReq::Screen(req.clone()));
        let offset = if req.live == Some(true) {
            0
        } else {
            req.delta.unwrap_or(0).max(0) as u64
        };
        Ok(agent_bus::ScreenView { offset, max: 500 })
    }

    fn screen_repaint(&self, _ctx: &Context, req: ScreenRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Screen(req));
        Ok(())
    }

    fn screen_list(
        &self,
        _ctx: &Context,
        req: ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenList> {
        self.record(RecordedReq::Screen(req.clone()));
        Ok(agent_bus::ScreenList {
            terminals: vec![agent_bus::ScreenTerminal {
                ns: if req.ns == "*" {
                    "rs-wall".to_string()
                } else {
                    req.ns
                },
                id: "t1".to_string(),
                handle: 3,
                title: "shell \x1b]0;evil\x07ok".to_string(),
                cwd: "/tmp/work".to_string(),
                cols: 120,
                rows: 40,
                created_at: 1700000000000,
                instance: "inst-1".to_string(),
                generation: 2,
            }],
        })
    }

    fn screen_next(&self, ctx: &Context, req: ScreenRequest) -> anyhow::Result<ScreenFrames> {
        self.record(RecordedReq::Screen(req.clone()));
        match req.stream.as_str() {
            "s1" => Ok(ScreenFrames {
                frames: fake_screen_frames(),
                seq: 123,
                lagged: true,
                closed: false,
                generation: 7,
            }),
            "big" => Ok(ScreenFrames {
                frames: (0..300_000u32).map(|i| (i % 251) as u8).collect(),
                seq: 9,
                closed: true,
                ..Default::default()
            }),
            "slow" => {
                self.check(ctx, "slow")?;
                Ok(ScreenFrames::default())
            }
            s => anyhow::bail!("no screen stream \"{s}\": it closed"),
        }
    }

    fn screen_close(&self, _ctx: &Context, req: ScreenRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Screen(req));
        Ok(())
    }

    fn input_open(&self, ctx: &Context, req: InputRequest) -> anyhow::Result<InputOpened> {
        self.record(RecordedReq::Input(req.clone()));
        let check_name = if !req.agent.is_empty() {
            req.agent.as_str()
        } else {
            req.terminal.as_str()
        };
        self.check(ctx, check_name)?;
        Ok(InputOpened {
            session: "i1".to_string(),
            handle: 7,
            cols: 80,
            rows: 24,
            instance: "inst-1".to_string(),
            generation: 2,
            watched: !req.viewer.is_empty(),
            lease_recall: true,
            ..Default::default()
        })
    }

    /// Writes each item's decoded size, and refuses a paste of "bad" as
    /// termd would (`unsafe_paste`); session "slow" waits until stopped.
    fn input_send(&self, ctx: &Context, req: InputRequest) -> anyhow::Result<InputSent> {
        self.record(RecordedReq::Input(req.clone()));
        if req.session == "slow" {
            self.check(ctx, "slow")?;
        }
        let mut sent = InputSent {
            seq: req.seq,
            ..Default::default()
        };
        for (i, it) in req.items.iter().enumerate() {
            if it.paste.as_deref() == Some("bad") {
                sent.failed = Some(InputFailed {
                    item: i,
                    code: "unsafe_paste".to_string(),
                    message: "a line break \x1b[31m".to_string(),
                });
                break;
            }
            sent.written.push(it.check()? as u64);
        }
        Ok(sent)
    }

    fn input_take(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req.clone()));
        if req.if_vacant == Some(true) && req.lease.is_empty() {
            return Ok(InputSize {
                owned: Some(agent_bus::InputOwned {
                    message: "owned by peer\x1b]52;c;evil\x07".into(),
                    owner: Some(agent_bus::InputOwner {
                        conn: 9,
                        client: "rmuxai-input/laptop-2\x1b[31m\u{202e}".into(),
                        transient: true,
                    }),
                }),
                ..Default::default()
            });
        }
        if !req.force && req.if_vacant.is_none() {
            anyhow::bail!("terminal \"t\" already has an owner: take it with force");
        }
        Ok(InputSize {
            cols: req.cols,
            rows: req.rows,
            transient: req.transient,
            generation: if req.if_vacant.is_some() { 3 } else { 0 },
            lease: if req.transient == Some(true) {
                if req.lease.is_empty() {
                    "tok-1\x1b".into()
                } else {
                    req.lease
                }
            } else {
                String::new()
            },
            owned: None,
            ..Default::default()
        })
    }

    fn input_resize(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req.clone()));
        Ok(InputSize {
            cols: req.cols,
            rows: req.rows,
            ..Default::default()
        })
    }

    fn input_release(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req));
        Ok(InputSize {
            cols: 80,
            rows: 24,
            ..Default::default()
        })
    }

    fn input_viewport(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Input(req));
        Ok(())
    }

    fn input_close(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Input(req));
        Ok(())
    }
}

/// What the fake's stream "s1" answers a `next` with: bytes of every value,
/// none of them valid UTF-8 or JSON, as termd frames are.
pub fn fake_screen_frames() -> Vec<u8> {
    let mut v = vec![0x10, 0, 0, 0, 0x83, 0, 0, 0, 7, 0, 0, 0];
    v.extend(0u8..=255);
    v.extend([0x1b, b'[', b'2', b'J', 0xff, 0xfe]);
    v
}

pub const TEST_HOST: &str = "hosta";

pub fn publish(nc: &Conn, agent: &str, status: &str) {
    publish_status(
        nc,
        &StatusEvent {
            host: TEST_HOST.to_string(),
            agent: agent.to_string(),
            status: status.to_string(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .expect("publish status");
    nc.flush().expect("flush status");
}

struct SourceState {
    status: String,
    calls: usize,
    reported: String,
    reported_at: Time,
    sent_at: Time,
    turn_at: Time,
}

pub struct StatusSource {
    state: Mutex<SourceState>,
    on_first: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StatusSource {
    pub fn new(status: &str) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SourceState {
                status: status.to_string(),
                calls: 0,
                reported: String::new(),
                reported_at: Time::zero(),
                sent_at: Time::zero(),
                turn_at: Time::zero(),
            }),
            on_first: Mutex::new(None),
        })
    }

    pub fn set_on_first(&self, f: impl FnOnce() + Send + 'static) {
        *self.on_first.lock().unwrap() = Some(Box::new(f));
    }

    pub fn send(&self) {
        self.state.lock().unwrap().sent_at = agent_bus::time_now();
    }

    pub fn start_turn(&self) {
        self.record("processing");
        let mut st = self.state.lock().unwrap();
        st.turn_at = st.reported_at;
    }

    pub fn set(&self, status: &str) {
        self.state.lock().unwrap().status = status.to_string();
    }

    pub fn record(&self, status: &str) {
        let mut st = self.state.lock().unwrap();
        st.status = status.to_string();
        st.reported = status.to_string();
        st.reported_at = agent_bus::time_now();
    }

    pub fn reported_at(&self) -> Time {
        self.state.lock().unwrap().reported_at
    }

    pub fn call_count(&self) -> usize {
        self.state.lock().unwrap().calls
    }

    pub fn await_calls(&self, n: usize) {
        await_::poll(await_::TIMEOUT, || {
            let c = self.call_count();
            (c.to_string(), c >= n)
        });
    }

    pub fn current(&self) -> Observation {
        let (obs, first) = {
            let mut st = self.state.lock().unwrap();
            let obs = Observation {
                status: st.status.clone(),
                detail: String::new(),
                reported_status: st.reported.clone(),
                reported_at: st.reported_at,
                sent_at: st.sent_at,
                turn_at: st.turn_at,
            };
            st.calls += 1;
            (obs, st.calls == 1)
        };
        if first && let Some(cb) = self.on_first.lock().unwrap().take() {
            cb();
        }
        obs
    }
}

pub fn wait_opts<'a>(
    src: &'a Arc<StatusSource>,
    interval: Duration,
    statuses: &[&str],
) -> WaitOptions<'a> {
    let src_cl = Arc::clone(src);
    WaitOptions {
        host: TEST_HOST.to_string(),
        agent: "worker".to_string(),
        for_statuses: statuses.iter().map(|s| (*s).to_string()).collect(),
        fail_statuses: vec!["exited".to_string()],
        next: false,
        after: Time::zero(),
        current: Some(Box::new(move |_| Ok(src_cl.current()))),
        interval,
    }
}
