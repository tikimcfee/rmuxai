//! Starting and managing `agent-busd`, this host's Zenoh router, as a child
//! process, and the macOS launch it needs (`internal/cli/bus_macos.go` in Go).

use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::identity::{PeerBundle, load_peers};

pub const BUS_URL_FILE: &str = "bus.url";
pub const BUS_LOG_FILE: &str = "bus.log";
pub const BUSD_READY_FILE: &str = "busd.ready";
pub const BUSD_LINKS_FILE: &str = "busd.links";
pub const BUSD_ERR_FILE: &str = "busd.err";
pub const BUSD_BINARY_NAME: &str = "agent-busd";

/// How long the pipe-less launch (macOS) waits for `agent-busd` to write
/// `busd.ready`. The first launch of a newly installed, newly signed binary on
/// macOS can take seconds of signature checks before it runs at all, so this
/// is generous; a daemon that fails exits, and that is reported at once. It
/// must stay shorter than the wait of `agent bus start` around it
/// (`agent::cli::bus::BUS_START_TIMEOUT`), so that one sees this one's error.
pub const BUSD_READY_TIMEOUT: Duration = Duration::from_secs(25);

/// Marks a disclaimed `agent-busd` child on macOS so it watches its parent
/// process and doesn't re-spawn (`internal/cli/bus_macos.go`).
pub const DISCLAIMED_ENV: &str = "RMUXAI_BUS_DISCLAIMED";

/// Note printed on macOS when the bus runs inside `g3d-termd` with a binary
/// that lacks an embedded `Info.plist` (so it cannot hold the Local Network
/// permission) and will dial a peer over the LAN (`internal/cli/bus_macos.go`).
pub const LOCAL_NETWORK_WARNING: &str = "note: macOS blocks LAN links from background daemon processes unless the agent binary carries its own Local Network permission. If linking fails with \"no route to host\", build with `make macos` on this Mac (see the macOS section of README.md).";

const MAX_STDERR_TAIL: usize = 8192;

/// Configures a host's bus daemon. Local clients reach it on the unix socket
/// in `dir` (`zconfig::local_socket`).
#[derive(Debug, Clone, Default)]
pub struct DaemonConfig {
    /// Bus dir: identity, peers, runtime files.
    pub dir: PathBuf,
    /// This host's name; must match the identity.
    pub host: String,
    /// `"addr:port"` to accept peer links on; `""` = not a hub.
    pub leaf_listen: String,
    /// Ops peers may call on this host; `None` = `DEFAULT_REMOTE_OPS`.
    pub remote_ops: Option<Vec<String>>,
    /// Optional explicit path to `agent-busd` (used by tests); `None` searches
    /// beside the running executable, then `PATH`.
    pub busd_path: Option<PathBuf>,
}

/// Optional Fleet Data Plane (`rmux-dp/1`) flags forwarded to `agent-busd`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DaemonDpConfig {
    /// Hub QUIC UDP listen address (`--dp-listen <addr>`), e.g. `0.0.0.0:7423`
    /// or `[::]:7423`. `None` / empty = outbound-only leaf (or no DP on a hub).
    pub dp_listen: Option<String>,
    /// Default Data Plane UDP port (`--dp-port <u16>`).
    pub dp_port: Option<u16>,
    /// Enable tight-RAM edge flow-control overrides (`--dp-edge`).
    pub dp_edge: bool,
    /// UDP GSO mode override: `"auto"`, `"on"`, or `"off"` (`--dp-gso`).
    pub dp_gso: Option<String>,
    /// Bounded QUIC connect / nudge wait timeout in milliseconds (`--dp-connect-timeout-ms`).
    pub dp_connect_timeout_ms: Option<u64>,
    /// Loss detection packet reordering threshold (`--dp-packet-threshold`).
    pub dp_packet_threshold: Option<u32>,
    /// ACK frequency max ACK delay in milliseconds (`--dp-max-ack-delay-ms`).
    pub dp_max_ack_delay_ms: Option<u64>,
    /// Disable the QUIC Data Plane entirely (`--dp-disabled`).
    pub dp_disabled: bool,
}

/// Launch mode overrides for [`start_daemon_with`].
#[derive(Debug, Clone, Default)]
pub struct LaunchOptions {
    /// Forces the pipe-less (`--no-stdio`, `busd.ready` / `busd.links`, stop by
    /// pid) code path even on non-macOS hosts.
    pub force_pipeless: bool,
    /// Optional override for how long [`start_daemon_with`] waits for `busd.ready`
    /// (defaults to [`BUSD_READY_TIMEOUT`]).
    pub ready_timeout: Option<Duration>,
    /// Optional Data Plane CLI flags threaded into `agent-busd` (preserving
    /// macOS disclaimed `Info.plist` launch in `start_pipeless`).
    pub dp: DaemonDpConfig,
}

#[derive(Deserialize)]
struct ReadyReply {
    #[serde(default)]
    pid: i32,
    client_url: String,
    #[serde(default)]
    leaf_addr: String,
    #[serde(default)]
    dp_addr: String,
    #[serde(default)]
    dp_error: String,
}

#[derive(Deserialize)]
struct LinksReply {
    linked: usize,
}

type ExitCallback = Box<dyn FnOnce() + Send + 'static>;

struct MonitorState {
    pid: i32,
    exited: Option<String>,
    on_exit: Vec<ExitCallback>,
}

struct StderrState {
    tail: String,
    eof: bool,
}

/// Tracks child liveness via a dedicated waiter thread and forwards + retains
/// the tail of child stderr so crashes are immediately visible and inspectable.
struct ProcMonitor {
    proc: Arc<(Mutex<MonitorState>, Condvar)>,
    stderr: Arc<(Mutex<StderrState>, Condvar)>,
}

impl ProcMonitor {
    fn from_std_child(mut child: Child, stderr_pipe: Option<ChildStderr>) -> Self {
        let pid = child.id() as i32;
        let proc = Arc::new((
            Mutex::new(MonitorState {
                pid,
                exited: None,
                on_exit: Vec::new(),
            }),
            Condvar::new(),
        ));
        let stderr = spawn_stderr_collector(stderr_pipe);

        let proc_bg = Arc::clone(&proc);
        std::thread::spawn(move || {
            let desc = match child.wait() {
                Ok(st) => format_std_exit(&st),
                Err(e) => format!("waiting for the bus: {e}"),
            };
            let callbacks = {
                let (lock, cvar) = &*proc_bg;
                let mut st = lock.lock().unwrap();
                st.pid = -1;
                st.exited = Some(desc);
                cvar.notify_all();
                std::mem::take(&mut st.on_exit)
            };
            for cb in callbacks {
                cb();
            }
        });

        Self { proc, stderr }
    }

    fn from_raw_pid(pid: i32) -> Self {
        let proc = Arc::new((
            Mutex::new(MonitorState {
                pid,
                exited: None,
                on_exit: Vec::new(),
            }),
            Condvar::new(),
        ));
        let stderr = spawn_stderr_collector(None);

        let proc_bg = Arc::clone(&proc);
        std::thread::spawn(move || {
            let desc = wait_raw_pid_blocking(pid);
            let callbacks = {
                let (lock, cvar) = &*proc_bg;
                let mut st = lock.lock().unwrap();
                st.pid = -1;
                st.exited = Some(desc);
                cvar.notify_all();
                std::mem::take(&mut st.on_exit)
            };
            for cb in callbacks {
                cb();
            }
        });

        Self { proc, stderr }
    }

    fn on_exit(&self, cb: ExitCallback) {
        let mut st = self.proc.0.lock().unwrap();
        if st.exited.is_some() {
            drop(st);
            cb();
            return;
        }
        st.on_exit.push(cb);
    }

    fn pid(&self) -> Option<i32> {
        let st = self.proc.0.lock().unwrap();
        (st.exited.is_none() && st.pid > 0).then_some(st.pid)
    }

    fn is_alive(&self) -> bool {
        self.proc.0.lock().unwrap().exited.is_none()
    }

    fn exited_status(&self) -> Option<String> {
        self.proc.0.lock().unwrap().exited.clone()
    }

    fn wait_exited(&self, timeout: Duration) -> Option<String> {
        let (lock, cvar) = &*self.proc;
        let guard = lock.lock().unwrap();
        let (guard, _) = cvar
            .wait_timeout_while(guard, timeout, |st| st.exited.is_none())
            .unwrap();
        guard.exited.clone()
    }

    fn stderr_tail(&self, wait_eof: Duration) -> String {
        let (lock, cvar) = &*self.stderr;
        let guard = lock.lock().unwrap();
        let (guard, _) = cvar
            .wait_timeout_while(guard, wait_eof, |st| !st.eof)
            .unwrap();
        guard.tail.trim().to_string()
    }

    fn terminate_and_wait(&self, timeout: Duration) {
        let (lock, cvar) = &*self.proc;
        {
            let st = lock.lock().unwrap();
            if st.exited.is_some() {
                return;
            }
            if st.pid > 0 {
                // SAFETY: `st.pid` is held under the monitor mutex and only
                // cleared after `wait()`/`waitpid()` reaps the process, so the
                // kernel cannot have recycled the PID yet.
                unsafe {
                    libc::kill(st.pid, libc::SIGTERM);
                }
            }
        }

        let guard = lock.lock().unwrap();
        let (guard, _) = cvar
            .wait_timeout_while(guard, timeout, |st| st.exited.is_none())
            .unwrap();
        if guard.exited.is_none() && guard.pid > 0 {
            // SAFETY: still un-reaped under the monitor mutex after timeout.
            unsafe {
                libc::kill(guard.pid, libc::SIGKILL);
            }
            drop(cvar.wait_while(guard, |st| st.exited.is_none()).unwrap());
        }
    }
}

fn spawn_stderr_collector(stderr_pipe: Option<ChildStderr>) -> Arc<(Mutex<StderrState>, Condvar)> {
    let state = Arc::new((
        Mutex::new(StderrState {
            tail: String::new(),
            eof: stderr_pipe.is_none(),
        }),
        Condvar::new(),
    ));
    let Some(mut pipe) = stderr_pipe else {
        return state;
    };
    let state_bg = Arc::clone(&state);
    std::thread::spawn(move || {
        let mut buf = [0u8; 1024];
        while let Ok(n) = pipe.read(&mut buf) {
            if n == 0 {
                break;
            }
            let _ = std::io::stderr().write_all(&buf[..n]);
            let _ = std::io::stderr().flush();
            let chunk = String::from_utf8_lossy(&buf[..n]);
            let (lock, _) = &*state_bg;
            let mut st = lock.lock().unwrap();
            st.tail.push_str(&chunk);
            if st.tail.len() > MAX_STDERR_TAIL {
                let drop_at = st
                    .tail
                    .char_indices()
                    .find(|&(i, _)| st.tail.len() - i <= MAX_STDERR_TAIL)
                    .map(|(i, _)| i)
                    .unwrap_or(0);
                st.tail.drain(..drop_at);
            }
        }
        let (lock, cvar) = &*state_bg;
        let mut st = lock.lock().unwrap();
        st.eof = true;
        cvar.notify_all();
    });
    state
}

fn wait_raw_pid_blocking(pid: i32) -> String {
    if pid <= 0 {
        return "exited".to_string();
    }
    loop {
        let mut status: libc::c_int = 0;
        // SAFETY: `pid` is our direct child process from `spawn_disclaimed`.
        let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
        if rc == pid {
            return format_raw_wait_status(status);
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::ECHILD) => return "exited".to_string(),
            _ => return format!("waiting for the bus: {err}"),
        }
    }
}

fn format_std_exit(st: &std::process::ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    if let Some(sig) = st.signal() {
        format!("bus killed by signal {sig}")
    } else if let Some(code) = st.code() {
        format!("bus exited with status {code}")
    } else {
        agent_base::gostd::os::exit_status_text(st)
    }
}

fn format_raw_wait_status(status: libc::c_int) -> String {
    if libc::WIFSIGNALED(status) {
        let sig = libc::WTERMSIG(status);
        format!("bus killed by signal {sig}")
    } else if libc::WIFEXITED(status) {
        let code = libc::WEXITSTATUS(status);
        format!("bus exited with status {code}")
    } else {
        format!("bus exited ({status})")
    }
}

enum DaemonIo {
    Piped {
        stdin: Option<ChildStdin>,
        stdout: BufReader<ChildStdout>,
    },
    Pipeless,
}

/// A running `agent-busd` child process.
pub struct Daemon {
    dir: PathBuf,
    /// Its agent-busd, whose runtime files shutdown removes.
    owner: RuntimeOwner,
    client_url: String,
    leaf_addr: String,
    dp_addr: String,
    dp_error: String,
    disclaimed: bool,
    monitor: ProcMonitor,
    io: Mutex<Option<DaemonIo>>,
}

/// Locates `agent-busd`: beside the running executable (checking both the path
/// as invoked and with symlinks resolved), else on absolute entries of `PATH`.
/// Relative and empty `PATH` entries (`.` or `::`) are skipped so `find_busd`
/// never executes an untrusted `./agent-busd` from the working directory.
pub fn find_busd() -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe().ok();
    let path_env = std::env::var_os("PATH");
    find_busd_with(exe.as_deref(), path_env.as_deref())
}

pub fn find_busd_with(exe: Option<&Path>, path_env: Option<&OsStr>) -> anyhow::Result<PathBuf> {
    if let Some(exe) = exe {
        if exe.is_absolute()
            && let Some(parent) = exe.parent()
        {
            let candidate = parent.join(BUSD_BINARY_NAME);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
        if let Ok(real_exe) = std::fs::canonicalize(exe)
            && let Some(parent) = real_exe.parent()
        {
            let candidate = parent.join(BUSD_BINARY_NAME);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
    }
    if let Some(paths) = path_env {
        for dir in std::env::split_paths(paths) {
            if dir.as_os_str().is_empty() || !dir.is_absolute() {
                continue;
            }
            let candidate = dir.join(BUSD_BINARY_NAME);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
    }
    anyhow::bail!("cannot find {BUSD_BINARY_NAME} beside the agent binary or on PATH")
}

/// An `agent-busd` binary for the tests that need a real bus: the file
/// `AGENT_BUSD` names, else the workspace build in the same target profile
/// directory as the running test executable (`target/<profile>/agent-busd`),
/// else the first on an absolute entry of `PATH`, else
/// `~/.local/bin/agent-busd`. `None` when there is none, and those tests skip.
/// The answer is the first call's, so a test process that moves `HOME` or
/// `PATH` asks before it does.
pub fn installed_busd() -> Option<PathBuf> {
    static FOUND: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    FOUND
        .get_or_init(|| {
            if let Some(named) = std::env::var_os("AGENT_BUSD").filter(|v| !v.is_empty()) {
                let named = PathBuf::from(named);
                return (named.is_absolute() && is_executable(&named)).then_some(named);
            }
            if let Some(built) = workspace_busd(std::env::current_exe().ok().as_deref()) {
                return Some(built);
            }
            if let Ok(found) = find_busd_with(None, std::env::var_os("PATH").as_deref()) {
                return Some(found);
            }
            let home = PathBuf::from(std::env::var_os("HOME")?);
            let candidate = home.join(".local/bin").join(BUSD_BINARY_NAME);
            (home.is_absolute() && is_executable(&candidate)).then_some(candidate)
        })
        .clone()
}

fn cargo_profile_dir(exe: &Path) -> Option<&Path> {
    let parent = exe.parent()?;
    if parent.file_name() == Some(OsStr::new("deps")) {
        return parent.parent();
    }
    // Cargo 1.100+ build-dir layout v2: <profile>/build/<pkg>/<hash>/out/<test-exe>
    if parent.file_name() == Some(OsStr::new("out")) {
        let unit_hash = parent.parent()?;
        let pkg = unit_hash.parent()?;
        let build = pkg.parent()?;
        if build.file_name() == Some(OsStr::new("build")) {
            return build.parent();
        }
    }
    None
}

fn workspace_busd(exe: Option<&Path>) -> Option<PathBuf> {
    let exe = exe?;
    for path in [Some(exe.to_path_buf()), std::fs::canonicalize(exe).ok()]
        .into_iter()
        .flatten()
    {
        if let Some(profile_dir) = cargo_profile_dir(&path) {
            let candidate = profile_dir.join(BUSD_BINARY_NAME);
            if is_executable(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

fn is_executable(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

/// Returns Go's macOS Local Network warning (`internal/cli/bus_macos.go`) when
/// a binary without an embedded `Info.plist` runs inside `g3d-termd`, isn't a
/// hub (`leaf_listen` is empty), hasn't been disclaimed, and trusts a peer with
/// a `url` it will dial over the network.
pub fn local_network_warning(
    has_info_plist: bool,
    in_termd: bool,
    disclaimed_env_set: bool,
    leaf_listen: &str,
    peers: &[PeerBundle],
) -> Option<&'static str> {
    if has_info_plist || !in_termd || disclaimed_env_set || !leaf_listen.is_empty() {
        return None;
    }
    peers
        .iter()
        .any(|p| !p.url.is_empty())
        .then_some(LOCAL_NETWORK_WARNING)
}

/// Starts `agent-busd` and waits until it is ready. On macOS, uses the
/// pipe-less path (spawning disclaimed via `agent_base::macos::spawn_disclaimed`
/// when `agent-busd` embeds an `Info.plist`). Stop it with [`Daemon::shutdown`]
/// (also called on drop).
pub fn start_daemon(cfg: DaemonConfig) -> anyhow::Result<Daemon> {
    start_daemon_with(cfg, LaunchOptions::default())
}

/// Starts `agent-busd` forcing the pipe-less (`--no-stdio`, `busd.ready` /
/// `busd.links`, stop by pid) path on any platform.
pub fn start_daemon_pipeless(cfg: DaemonConfig) -> anyhow::Result<Daemon> {
    start_daemon_with(
        cfg,
        LaunchOptions {
            force_pipeless: true,
            ..Default::default()
        },
    )
}

/// Starts `agent-busd` with Data Plane configuration overrides.
pub fn start_daemon_with_dp(cfg: DaemonConfig, dp: DaemonDpConfig) -> anyhow::Result<Daemon> {
    start_daemon_with(
        cfg,
        LaunchOptions {
            dp,
            ..Default::default()
        },
    )
}

/// Starts `agent-busd` with explicit [`LaunchOptions`].
pub fn start_daemon_with(cfg: DaemonConfig, opts: LaunchOptions) -> anyhow::Result<Daemon> {
    crate::zconfig::check_bus_socket_path_len(&cfg.dir)?;
    let bin = match &cfg.busd_path {
        Some(p) => p.clone(),
        None => find_busd()?,
    };

    let ready_timeout = opts.ready_timeout.unwrap_or(BUSD_READY_TIMEOUT);
    if cfg!(target_os = "macos") || opts.force_pipeless {
        start_pipeless(cfg, &opts.dp, &bin, ready_timeout)
    } else {
        start_piped(cfg, &opts.dp, &bin)
    }
}

fn busd_args(cfg: &DaemonConfig, dp: &DaemonDpConfig, no_stdio: bool) -> Vec<String> {
    let mut args = vec![
        "--dir".to_string(),
        cfg.dir.to_string_lossy().into_owned(),
        "--host".to_string(),
        cfg.host.clone(),
        "--parent-pid".to_string(),
        std::process::id().to_string(),
    ];
    if !cfg.leaf_listen.is_empty() {
        args.push("--listen".to_string());
        args.push(cfg.leaf_listen.clone());
    }
    if let Some(ref ops) = cfg.remote_ops {
        args.push("--remote-ops".to_string());
        args.push(ops.join(","));
    }
    if let Some(ref addr) = dp.dp_listen
        && !addr.is_empty()
    {
        args.push("--dp-listen".to_string());
        args.push(addr.clone());
    }
    if let Some(port) = dp.dp_port
        && port != crate::dp::DEFAULT_DP_PORT
    {
        args.push("--dp-port".to_string());
        args.push(port.to_string());
    }
    if dp.dp_edge {
        args.push("--dp-edge".to_string());
    }
    if let Some(ref gso) = dp.dp_gso
        && !gso.is_empty()
        && gso != "auto"
    {
        args.push("--dp-gso".to_string());
        args.push(gso.clone());
    }
    if let Some(ms) = dp.dp_connect_timeout_ms {
        args.push("--dp-connect-timeout-ms".to_string());
        args.push(ms.to_string());
    }
    if let Some(th) = dp.dp_packet_threshold {
        args.push("--dp-packet-threshold".to_string());
        args.push(th.to_string());
    }
    if let Some(ms) = dp.dp_max_ack_delay_ms {
        args.push("--dp-max-ack-delay-ms".to_string());
        args.push(ms.to_string());
    }
    if dp.dp_disabled {
        args.push("--dp-disabled".to_string());
    }
    if no_stdio {
        args.push("--no-stdio".to_string());
    }
    args
}

fn clean_pipeless_files(dir: &Path) {
    for name in [BUSD_READY_FILE, BUSD_LINKS_FILE, BUSD_ERR_FILE] {
        let _ = std::fs::remove_file(dir.join(name));
    }
}

/// Log prefix for measure-first wake timeline entries; skipped when reading
/// `bus.log` for a daemon start-failure cause.
pub const WAKE_TIMELINE_PREFIX: &str = "wake-timeline:";

/// `tracing_subscriber::fmt::MakeWriter` that buffers each formatted event and
/// flushes it via `write_all` onto a shared `O_APPEND` `0600` file descriptor
/// with no process-local mutex. For normal log lines on POSIX filesystems this
/// issues a single atomic-append `write(2)` so `agent-busd` and `agent bus run`
/// sharing `bus.log` do not interleave lines (a short write still loops via
/// `write_all`).
#[derive(Clone)]
pub struct SingleWriteAppendFile {
    file: Arc<std::fs::File>,
}

impl SingleWriteAppendFile {
    pub fn open(path: &Path) -> std::io::Result<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        Ok(Self {
            file: Arc::new(file),
        })
    }
}

pub struct SingleWriteGuard {
    file: Arc<std::fs::File>,
    buf: Vec<u8>,
}

impl Write for SingleWriteGuard {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for SingleWriteGuard {
    fn drop(&mut self) {
        if !self.buf.is_empty() {
            let mut file_ref: &std::fs::File = &self.file;
            let _ = file_ref.write_all(&self.buf);
        }
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SingleWriteAppendFile {
    type Writer = SingleWriteGuard;

    fn make_writer(&'a self) -> Self::Writer {
        SingleWriteGuard {
            file: Arc::clone(&self.file),
            buf: Vec::with_capacity(256),
        }
    }
}

fn last_bus_log_line(dir: &Path) -> Option<String> {
    let text = std::fs::read_to_string(dir.join(BUS_LOG_FILE)).ok()?;
    text.lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.contains(WAKE_TIMELINE_PREFIX))
        .map(ToOwned::to_owned)
}

/// Returns `<dir>/bus.log` only when `dir` already exists and is a private
/// (0700-style, closed to group/other) directory; otherwise `None` so
/// detached spawns fall back to `/dev/null` and let `agent-busd` report any
/// directory error itself.
fn safe_bus_log_path(dir: &Path) -> Option<PathBuf> {
    let meta = std::fs::metadata(dir).ok()?;
    let mode = meta.permissions().mode() & 0o777;
    (meta.is_dir() && (mode & 0o077) == 0).then(|| dir.join(BUS_LOG_FILE))
}

fn start_pipeless(
    cfg: DaemonConfig,
    dp: &DaemonDpConfig,
    bin: &Path,
    ready_timeout: Duration,
) -> anyhow::Result<Daemon> {
    clean_pipeless_files(&cfg.dir);
    let args = busd_args(&cfg, dp, true);
    let bin_str = bin.to_string_lossy();

    let already_disclaimed = std::env::var_os(DISCLAIMED_ENV).is_some_and(|v| !v.is_empty());
    let has_plist = agent_base::macos::has_info_plist(&bin_str);

    let (monitor, disclaimed) = if agent_base::macos::SUPPORTED && has_plist && !already_disclaimed
    {
        let mut argv = Vec::with_capacity(args.len() + 1);
        argv.push(bin_str.as_ref().to_string());
        argv.extend(args);

        let mut env_pairs: Vec<String> = std::env::vars()
            .filter(|(k, _)| k != DISCLAIMED_ENV)
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        env_pairs.push(format!("{DISCLAIMED_ENV}=1"));

        let log_path = safe_bus_log_path(&cfg.dir);
        let pid = agent_base::macos::spawn_disclaimed_to(
            &bin_str,
            &argv,
            &env_pairs,
            log_path.as_deref(),
        )?;
        (ProcMonitor::from_raw_pid(pid), true)
    } else {
        let mut cmd = Command::new(bin);
        cmd.args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        // SAFETY: setsid(2) is async-signal-safe; puts agent-busd in its own
        // session so it is detached from the caller's terminal/pgrp.
        unsafe {
            cmd.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| anyhow::anyhow!("starting {}: {e}", bin.display()))?;
        let stderr = child.stderr.take();
        (ProcMonitor::from_std_child(child, stderr), false)
    };

    let expected_pid = monitor.pid().unwrap_or(0);
    let ready_path = cfg.dir.join(BUSD_READY_FILE);
    let err_path = cfg.dir.join(BUSD_ERR_FILE);
    let deadline = Instant::now() + ready_timeout;

    let ready: ReadyReply = loop {
        if let Ok(bytes) = std::fs::read(&ready_path)
            && let Ok(r) = serde_json::from_slice::<ReadyReply>(&bytes)
            && !r.client_url.is_empty()
            && (r.pid == 0 || expected_pid <= 0 || r.pid == expected_pid)
        {
            break r;
        }

        if let Some(exit_desc) = monitor.exited_status() {
            if let Ok(err_bytes) = std::fs::read(&err_path) {
                let _ = std::fs::remove_file(&err_path);
                let msg = String::from_utf8_lossy(&err_bytes).trim().to_string();
                if !msg.is_empty() {
                    anyhow::bail!("{msg}");
                }
            }
            let err_tail = monitor.stderr_tail(Duration::from_millis(200));
            if !err_tail.is_empty() {
                anyhow::bail!("{err_tail}");
            }
            if let Some(log_line) = last_bus_log_line(&cfg.dir) {
                anyhow::bail!("{exit_desc}: {log_line}");
            }
            anyhow::bail!("{exit_desc}");
        }

        if Instant::now() >= deadline {
            monitor.terminate_and_wait(Duration::from_secs(1));
            if let Ok(err_bytes) = std::fs::read(&err_path) {
                let _ = std::fs::remove_file(&err_path);
                let msg = String::from_utf8_lossy(&err_bytes).trim().to_string();
                if !msg.is_empty() {
                    anyhow::bail!("{msg}");
                }
            }
            anyhow::bail!(
                "{} did not write {} within {}s (see {})",
                bin.display(),
                BUSD_READY_FILE,
                ready_timeout.as_secs(),
                cfg.dir.join(BUS_LOG_FILE).display()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    };

    if cfg!(target_os = "macos") {
        let in_termd = std::env::var_os("G3D_TERMD_ID").is_some_and(|v| !v.is_empty());
        let peers = load_peers(&cfg.dir).unwrap_or_default();
        if let Some(note) = local_network_warning(
            has_plist,
            in_termd,
            already_disclaimed || disclaimed,
            &cfg.leaf_listen,
            &peers,
        ) {
            eprintln!("{note}");
        }
    }

    let pid = if ready.pid > 0 {
        ready.pid
    } else {
        expected_pid
    };
    Ok(Daemon {
        owner: RuntimeOwner::now(&cfg.dir, pid),
        dir: cfg.dir,
        client_url: ready.client_url,
        leaf_addr: resolved_leaf_addr(ready.leaf_addr, &cfg.leaf_listen),
        dp_addr: ready.dp_addr,
        dp_error: ready.dp_error,
        disclaimed,
        monitor,
        io: Mutex::new(Some(DaemonIo::Pipeless)),
    })
}

fn start_piped(cfg: DaemonConfig, dp: &DaemonDpConfig, bin: &Path) -> anyhow::Result<Daemon> {
    let args = busd_args(&cfg, dp, false);
    let mut cmd = Command::new(bin);
    cmd.args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // SAFETY: setsid(2) is async-signal-safe; puts agent-busd in its own
    // session so it is detached from the caller's terminal/pgrp.
    unsafe {
        cmd.pre_exec(|| {
            let _ = libc::setsid();
            Ok(())
        });
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| anyhow::anyhow!("starting {}: {e}", bin.display()))?;
    let stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take();
    let monitor = ProcMonitor::from_std_child(child, stderr);

    let mut reader = BufReader::new(stdout);
    let mut ready_line = String::new();
    match reader.read_line(&mut ready_line) {
        Ok(0) => {
            let exit_desc = monitor
                .wait_exited(Duration::from_secs(2))
                .unwrap_or_else(|| "exited".to_string());
            let msg = monitor.stderr_tail(Duration::from_millis(500));
            if !msg.is_empty() {
                anyhow::bail!("{msg}");
            }
            if let Some(log_line) = last_bus_log_line(&cfg.dir) {
                anyhow::bail!(
                    "{} exited without ready line ({exit_desc}): {log_line}",
                    bin.display()
                );
            }
            anyhow::bail!("{} exited without ready line ({exit_desc})", bin.display());
        }
        Ok(_) => {}
        Err(e) => {
            drop(stdin);
            monitor.terminate_and_wait(Duration::from_secs(1));
            anyhow::bail!("reading {} ready line: {e}", BUSD_BINARY_NAME);
        }
    }

    let ready: ReadyReply = match serde_json::from_str(ready_line.trim()) {
        Ok(r) => r,
        Err(e) => {
            drop(stdin);
            monitor.terminate_and_wait(Duration::from_secs(1));
            anyhow::bail!(
                "malformed {} ready line {:?}: {e}",
                BUSD_BINARY_NAME,
                ready_line.trim()
            );
        }
    };

    let pid = if ready.pid > 0 {
        ready.pid
    } else {
        monitor.pid().unwrap_or(0)
    };
    Ok(Daemon {
        owner: RuntimeOwner::now(&cfg.dir, pid),
        dir: cfg.dir,
        client_url: ready.client_url,
        leaf_addr: resolved_leaf_addr(ready.leaf_addr, &cfg.leaf_listen),
        dp_addr: ready.dp_addr,
        dp_error: ready.dp_error,
        disclaimed: false,
        monitor,
        io: Mutex::new(Some(DaemonIo::Piped {
            stdin: Some(stdin),
            stdout: reader,
        })),
    })
}

/// Uses the bound `leaf_addr` reported by `agent-busd`, falling back to the
/// requested `leaf_listen` when talking to an older `agent-busd` that omits it.
fn resolved_leaf_addr(reported: String, requested: &str) -> String {
    if reported.is_empty() {
        requested.to_string()
    } else {
        reported
    }
}

/// Stops an `agent-busd` process by PID (`SIGTERM`, waiting up to 5s, falling
/// back to `SIGKILL`) and cleans up its runtime files in `dir` (those still
/// its own: [`remove_owned_runtime_files`]).
pub fn stop_pid(dir: &Path, pid: i32) {
    // The socket is pid's if busd.ready says pid is the busd running here.
    let owner = if ready_pid(dir) == Some(pid) {
        RuntimeOwner::now(dir, pid)
    } else {
        RuntimeOwner { pid, sock: None }
    };
    if pid > 0 {
        // SAFETY: sending `SIGTERM` to a positive process id.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !pid_alive_or_unreaped(pid) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        if pid_alive_or_unreaped(pid) {
            // SAFETY: process did not exit within 5s of `SIGTERM`.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                let mut status: libc::c_int = 0;
                let _ = libc::waitpid(pid, &mut status, libc::WNOHANG);
            }
        }
    }
    remove_owned_runtime_files(dir, &owner);
}

fn pid_alive_or_unreaped(pid: i32) -> bool {
    let mut status: libc::c_int = 0;
    // SAFETY: if `pid` is our child, `waitpid(..., WNOHANG)` reaps it once it
    // exits; if not (`ECHILD` — e.g. already reaped by `ProcMonitor`), `kill(pid, 0)`
    // probes liveness.
    let rc = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
    if rc == pid {
        return false;
    }
    if rc == 0 {
        return true;
    }
    let krc = unsafe { libc::kill(pid, 0) };
    if krc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

/// Which `agent-busd` a bus dir's runtime files belong to: its pid (as
/// `busd.ready` names it) and its socket (`bus.sock`'s identity, read once it
/// was bound). A busd that is stopping removes only its own files, so one
/// stopping late never removes those of a newer busd in the same dir.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeOwner {
    pub pid: i32,
    pub sock: Option<FileId>,
}

/// A file's identity: its device and inode, and its status-change time in
/// nanoseconds, since a file made after another is removed can get the
/// same inode number (ext4 and xfs reuse them).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileId {
    pub dev: u64,
    pub ino: u64,
    pub ctime_ns: i128,
}

impl RuntimeOwner {
    /// The busd pid, with dir's `bus.sock` as it is now: call it once that
    /// busd has bound the socket (it has once it wrote `busd.ready`).
    pub fn now(dir: &Path, pid: i32) -> RuntimeOwner {
        RuntimeOwner {
            pid,
            sock: file_id(&crate::zconfig::local_socket(dir)),
        }
    }
}

/// A file's identity, None if it can't be read (or isn't there).
fn file_id(path: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(path).ok()?;
    Some(FileId {
        dev: m.dev(),
        ino: m.ino(),
        ctime_ns: i128::from(m.ctime()) * 1_000_000_000 + i128::from(m.ctime_nsec()),
    })
}

/// The pid `busd.ready` in dir names, None if there is none to read or pid <= 0.
pub fn ready_pid(dir: &Path) -> Option<i32> {
    let bytes = std::fs::read(dir.join(BUSD_READY_FILE)).ok()?;
    serde_json::from_slice::<ReadyReply>(&bytes)
        .ok()
        .map(|r| r.pid)
        .filter(|&p| p > 0)
}

/// Removes the runtime files in dir that are still owner's: `busd.ready` if
/// it names owner's pid; `bus.url`, `busd.links` and `bus.sock` if
/// `bus.sock` is owner's, or if there's none and `busd.ready` names no other
/// busd. A newer busd's files (its own socket, or a ready file naming it)
/// stay. A newer busd writes `bus.url` only once its socket is bound, so
/// between the look and the removal a newer one would have to bind and write
/// in the same moment.
pub fn remove_owned_runtime_files(dir: &Path, owner: &RuntimeOwner) {
    let ready = ready_pid(dir);
    let sock_path = crate::zconfig::local_socket(dir);
    let sock_ours = match file_id(&sock_path) {
        Some(id) => owner.sock == Some(id),
        None => ready.is_none_or(|p| p == owner.pid),
    };
    if sock_ours {
        for name in [BUS_URL_FILE, BUSD_LINKS_FILE] {
            let _ = std::fs::remove_file(dir.join(name));
        }
        let _ = std::fs::remove_file(&sock_path);
    }
    if ready == Some(owner.pid) {
        let _ = std::fs::remove_file(dir.join(BUSD_READY_FILE));
    }
}

impl Daemon {
    /// Where local clients connect (`tls://127.0.0.1:<port>`).
    pub fn client_url(&self) -> &str {
        &self.client_url
    }

    /// Where the hub accepts peer links (`"host:port"`), or `""` if not a hub.
    pub fn leaf_addr(&self) -> &str {
        &self.leaf_addr
    }

    /// Where the hub accepts Data Plane QUIC links (`"ip:port"`), or `""` if
    /// not listening on UDP.
    pub fn dp_addr(&self) -> &str {
        &self.dp_addr
    }

    /// Data Plane startup failure reported by `agent-busd` when the QUIC Data
    /// Plane could not start while the Zenoh control plane kept running (`I2`),
    /// or `""` on healthy startup / when disabled.
    pub fn dp_error(&self) -> &str {
        &self.dp_error
    }

    /// Whether `agent-busd` was spawned as a disclaimed responsible process on macOS.
    pub fn disclaimed(&self) -> bool {
        self.disclaimed
    }

    /// The running `agent-busd` child's PID, or `None` if already stopped or exited.
    pub fn pid(&self) -> Option<i32> {
        self.monitor.pid()
    }

    /// Reports whether the `agent-busd` child process is still running.
    pub fn is_alive(&self) -> bool {
        self.monitor.is_alive()
    }

    /// Waits up to `timeout` for `agent-busd` to exit, on the condvar its
    /// waiter thread signals (no polling); true if it has exited.
    pub fn wait_exit(&self, timeout: Duration) -> bool {
        self.monitor.wait_exited(timeout).is_some()
    }

    /// Registers a non-blocking one-shot callback invoked when `agent-busd`
    /// exits (or immediately on the caller thread if it has already exited).
    /// Runs on the monitor's child-reaper thread; keep it non-blocking (wake
    /// only, e.g. dropping a wake socket or notifying a condvar).
    pub fn on_exit(&self, f: impl FnOnce() + Send + 'static) {
        self.monitor.on_exit(Box::new(f));
    }

    /// Returns `Ok(())` while `agent-busd` is running, or an error describing
    /// its exit status and captured stderr output once it has died.
    pub fn check_alive(&self) -> anyhow::Result<()> {
        let Some(exit_desc) = self.monitor.exited_status() else {
            return Ok(());
        };
        let tail = self.monitor.stderr_tail(Duration::from_millis(100));
        if tail.is_empty() {
            anyhow::bail!("{exit_desc}");
        }
        anyhow::bail!("{exit_desc}: {tail}");
    }

    /// Captured tail of `agent-busd`'s stderr (also forwarded live to parent stderr).
    pub fn stderr_output(&self) -> String {
        self.monitor.stderr_tail(Duration::ZERO)
    }

    /// Queries `agent-busd` for the number of currently established peer links.
    pub fn linked_peers(&self) -> usize {
        if !self.monitor.is_alive() {
            return 0;
        }
        let mut guard = self.io.lock().unwrap();
        let Some(io) = guard.as_mut() else {
            return 0;
        };
        match io {
            DaemonIo::Piped { stdin, stdout } => {
                let Some(stdin) = stdin.as_mut() else {
                    return 0;
                };
                if stdin.write_all(b"links\n").is_err() || stdin.flush().is_err() {
                    return 0;
                }
                let mut line = String::new();
                if stdout.read_line(&mut line).unwrap_or(0) == 0 {
                    return 0;
                }
                serde_json::from_str::<LinksReply>(line.trim())
                    .map(|r| r.linked)
                    .unwrap_or(0)
            }
            DaemonIo::Pipeless => std::fs::read(self.dir.join(BUSD_LINKS_FILE))
                .ok()
                .and_then(|b| serde_json::from_slice::<LinksReply>(&b).ok())
                .map(|r| r.linked)
                .unwrap_or(0),
        }
    }

    /// Stops `agent-busd` with `SIGTERM` by PID and waits for it to clean up
    /// its runtime files and exit. Idempotent.
    pub fn shutdown(&self) {
        let Some(mut io) = self.io.lock().unwrap().take() else {
            return;
        };
        if let DaemonIo::Piped { stdin, .. } = &mut io {
            drop(stdin.take());
        }
        self.monitor.terminate_and_wait(Duration::from_secs(5));
        remove_owned_runtime_files(&self.dir, &self.owner);
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod runtime_owner_tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    /// Writes a busd's files in dir as it does once its socket is bound.
    fn write_files(dir: &Path, pid: i32) {
        std::fs::write(dir.join(BUS_URL_FILE), "unixsock-stream/x").unwrap();
        std::fs::write(
            dir.join(BUSD_READY_FILE),
            format!("{{\"pid\":{pid},\"client_url\":\"unixsock-stream/x\"}}"),
        )
        .unwrap();
        std::fs::write(dir.join(BUSD_LINKS_FILE), "{\"linked\":0}").unwrap();
    }

    fn left(dir: &Path) -> Vec<&'static str> {
        [BUS_URL_FILE, BUSD_READY_FILE, BUSD_LINKS_FILE, "bus.sock"]
            .into_iter()
            .filter(|n| dir.join(n).exists())
            .collect()
    }

    #[test]
    fn removes_only_its_own_files() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let sock = crate::zconfig::local_socket(dir);

        // Its own: all removed.
        let _old = UnixListener::bind(&sock).unwrap();
        let old = RuntimeOwner::now(dir, 111);
        assert!(old.sock.is_some());
        write_files(dir, 111);
        remove_owned_runtime_files(dir, &old);
        assert_eq!(left(dir), Vec::<&str>::new());

        // A newer busd's socket and files: all stay, for the old one.
        let _old = UnixListener::bind(&sock).unwrap();
        let old = RuntimeOwner::now(dir, 111);
        std::fs::remove_file(&sock).unwrap();
        let _newer = UnixListener::bind(&sock).unwrap();
        write_files(dir, 222);
        remove_owned_runtime_files(dir, &old);
        let all = vec![BUS_URL_FILE, BUSD_READY_FILE, BUSD_LINKS_FILE, "bus.sock"];
        assert_eq!(left(dir), all);
        // A socket of the same device and inode but another change time (a
        // reused inode number) isn't the old one's either, nor is any socket
        // for an owner that has let go of its own.
        let newer = RuntimeOwner::now(dir, 222);
        let id = newer.sock.unwrap();
        let reused = RuntimeOwner {
            pid: 111,
            sock: Some(FileId {
                ctime_ns: id.ctime_ns - 1,
                ..id
            }),
        };
        remove_owned_runtime_files(dir, &reused);
        assert_eq!(left(dir), all);
        remove_owned_runtime_files(
            dir,
            &RuntimeOwner {
                pid: 111,
                sock: None,
            },
        );
        assert_eq!(left(dir), all);
        // And go for the newer one.
        remove_owned_runtime_files(dir, &newer);
        assert_eq!(left(dir), Vec::<&str>::new());

        // No socket left: the old one's bus.url goes unless busd.ready
        // names another busd.
        write_files(dir, 222);
        remove_owned_runtime_files(dir, &old);
        assert_eq!(
            left(dir),
            vec![BUS_URL_FILE, BUSD_READY_FILE, BUSD_LINKS_FILE]
        );
        std::fs::remove_file(dir.join(BUSD_READY_FILE)).unwrap();
        remove_owned_runtime_files(dir, &old);
        assert_eq!(left(dir), Vec::<&str>::new());
    }

    #[test]
    fn proc_monitor_on_exit_fires_live_and_after_exit() {
        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cat");
        let stdin = child.stdin.take().unwrap();
        let mon = ProcMonitor::from_std_child(child, None);

        let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
        mon.on_exit(Box::new(move || {
            let _ = tx.send(());
        }));
        assert!(rx.try_recv().is_err(), "fired while child still alive");

        drop(stdin);
        rx.recv_timeout(Duration::from_secs(10))
            .expect("on_exit did not fire on child exit");
        assert!(!mon.is_alive());

        // Registering after exit must invoke immediately.
        let (tx2, rx2) = std::sync::mpsc::sync_channel::<()>(1);
        mon.on_exit(Box::new(move || {
            let _ = tx2.send(());
        }));
        assert!(
            rx2.try_recv().is_ok(),
            "already-exited on_exit did not fire immediately"
        );
    }

    #[test]
    fn single_write_append_file_opens_0600_and_writes_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(BUS_LOG_FILE);
        let writer = SingleWriteAppendFile::open(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "bus.log must be mode 0600");

        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(writer)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(seq = 1, "wake-timeline: sample_a");
            tracing::info!(seq = 2, "wake-timeline: sample_b");
        });

        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2, "got:\n{content}");
        assert!(lines[0].contains("wake-timeline: sample_a"));
        assert!(lines[1].contains("wake-timeline: sample_b"));
    }

    #[test]
    fn last_bus_log_line_skips_wake_timeline_entries() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(BUS_LOG_FILE),
            "2026-01-01T00:00:00Z ERROR agent_busd: address already in use\n\
             2026-01-01T00:00:01Z  INFO agent_busd: wake-timeline: link_down zid=abc\n\
             2026-01-01T00:00:02Z  INFO agent_busd: wake-timeline: link_up zid=abc\n",
        )
        .unwrap();
        assert_eq!(
            last_bus_log_line(dir.path()).as_deref(),
            Some("2026-01-01T00:00:00Z ERROR agent_busd: address already in use")
        );
    }
}
