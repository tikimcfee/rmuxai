use crate::chord::{caller_env, caller_env_os, parse_special_key, sanitize_request_env};
use crate::ops::{AttachMode, AttachPlan, AttachProbe, Ops, PaneInfo, Session, SessionRespawnSpec};
use crate::paths::{attach_binary, check_test_server, validate_namespace, validate_terminal_id};
use crate::wire::{
    HelloClient, WireError, dial_namespace_as, ensure_daemon_as, is_not_running, is_wire_code,
    request, request_raw, sanitize_client, with_read_conn_as, wrap_err,
};
use agent_base::gostd::strconv::quote;
use anyhow::{Result, bail};
use g3d_wire::needs_client_sanitize;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

/// The daemon namespace rmuxai uses when none is configured: isolated from
/// interactive (`"default"`) and wall (`"wall"`) terminals.
pub const DEFAULT_NAMESPACE: &str = "agents";

/// Names the scratch socket directory a test binary runs its private
/// `g3d-termd` daemons in ([`crate::testing`]).
pub const TEST_SERVER_ENV: &str = "RMUXAI_TEST_TERMD_DIR";

const DEFAULT_COLS: u16 = 120;
const DEFAULT_ROWS: u16 = 40;
const PASTE_END: &str = "\x1b[201~";

/// Configures a [`Client`].
#[derive(Clone, Debug, Default)]
pub struct Options {
    pub namespace: String,
    pub daemon_bin: String,
    pub attach_bin: String,
    pub initial_cols: u16,
    pub initial_rows: u16,
    /// Explicit `HELLO.client` name sent to `g3d-termd` (empty uses `"rmuxai"`).
    pub client: String,
}

/// The daemon's status document (op `"status"`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusDoc {
    #[serde(default)]
    pub at: i64,
    #[serde(default)]
    pub daemon: DaemonStatus,
    #[serde(default)]
    pub terminals: Vec<TerminalStatus>,
}

/// Describes one daemon role (`holder` or `brain`) inside [`DaemonStatus`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonRoleStatus {
    #[serde(default)]
    pub pid: Option<u32>,
}

/// Describes the running `g3d-termd` holder and brain.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus {
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub engine: String,
    #[serde(default)]
    pub proto: [u32; 2],
    #[serde(default)]
    pub ns: String,
    #[serde(default)]
    pub socket: String,
    #[serde(default)]
    pub log: String,
    #[serde(default)]
    pub exiting: bool,
    #[serde(default)]
    pub instance: String,
    #[serde(default)]
    pub connections: u64,
    #[serde(default)]
    pub holder: Option<DaemonRoleStatus>,
    #[serde(default)]
    pub brain: Option<DaemonRoleStatus>,
}

/// Describes one live terminal in [`StatusDoc`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalStatus {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub handle: u32,
    #[serde(default)]
    pub pid: i32,
    #[serde(default)]
    pub argv: Vec<String>,
    #[serde(default)]
    pub login: bool,
    #[serde(default)]
    pub cwd: String,
    #[serde(default)]
    pub pwd: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub cols: u16,
    #[serde(default)]
    pub rows: u16,
    #[serde(default)]
    pub alt: bool,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub processes: i64,
    #[serde(default)]
    pub subscribers: Vec<SubscriberStatus>,
}

/// Describes one active subscriber on a terminal.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriberStatus {
    #[serde(default)]
    pub conn: u64,
    #[serde(default)]
    pub client: String,
    #[serde(default)]
    pub pid: i32,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub flow: String,
}

/// Implements [`Ops`] against a `g3d-termd` namespace.
#[derive(Clone, Debug)]
pub struct Client {
    ns: String,
    daemon_bin: String,
    attach_bin: String,
    cols: u16,
    rows: u16,
    /// Made by [`Client::for_input`]: its namespace may be a reserved one,
    /// which only its status and writers dial; everything else refuses it.
    input_only: bool,
    /// Sanitized, non-empty `HELLO.client` name (defaults to `"rmuxai"`).
    client: HelloClient,
}

/// Constructs a termd [`Client`] after validating its namespace.
pub fn new_client(opts: Options) -> Result<Client> {
    Client::new(opts)
}

/// The status document of `ns`'s daemon on connection `c`.
fn status_on(c: &mut g3d::Client, ns: &str) -> Result<StatusDoc> {
    #[derive(Deserialize)]
    struct StatusReplyBody {
        #[serde(default)]
        status: StatusDoc,
    }
    #[derive(Deserialize)]
    struct ListReplyBody {
        #[serde(default)]
        terminals: Vec<TerminalStatus>,
    }
    if c.welcome.features.iter().any(|f| f == "status") {
        let reply: StatusReplyBody =
            request(c, g3d_wire::Op::Status).map_err(|e| wrap_err("termd status", e))?;
        return Ok(reply.status);
    }
    let list: ListReplyBody =
        request(c, g3d_wire::Op::List).map_err(|e| wrap_err("termd list", e))?;
    Ok(StatusDoc {
        at: 0,
        daemon: DaemonStatus {
            ns: ns.to_owned(),
            proto: c.welcome.proto,
            instance: c.welcome.instance.clone().unwrap_or_default(),
            ..Default::default()
        },
        terminals: list.terminals,
    })
}

/// Each live terminal's root pid, mapped to its terminal id, in namespaces
/// `namespaces`, for deciding who runs a command (whether a person does):
/// what the caller's environment and flags can't hide. Each namespace is read
/// in the user's own socket directory (never `G3D_TERMD_DIR`'s, except in a
/// test binary, which never reads the real one) and in the one the
/// environment names, if that differs: a directory more can only find more
/// terminals (a process carrying a test's `RMUXAI_TEST_TERMD_DIR` reads only
/// that test's: goodwill, not a sandbox, like the rest of the person check).
/// A namespace with no socket in a directory has no daemon there,
/// so no terminals. One dial and one request each, never retried: any error
/// (a socket that can't be dialed, a daemon restarting) is the caller's
/// "couldn't tell".
pub fn walk_pane_pids(namespaces: &[&str]) -> Result<HashMap<i32, String>> {
    // A test binary, and what a test runs (it carries the test's private
    // dir), must never reach the user's own sockets.
    let in_test = crate::paths::is_test_binary()
        || std::env::var_os(TEST_SERVER_ENV).is_some_and(|v| !v.is_empty());
    let dirs = walk_dirs(
        in_test,
        crate::paths::live_socket_dir(),
        crate::paths::socket_dir(),
    );
    walk_pane_pids_in(&dirs, namespaces)
}

/// The socket directories [`walk_pane_pids`] reads: the user's own (`live`,
/// except in a test binary) and the environment's (`env`), once each.
pub fn walk_dirs(test_binary: bool, live: PathBuf, env: PathBuf) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if !test_binary {
        dirs.push(live);
    }
    if !dirs.contains(&env) {
        dirs.push(env);
    }
    dirs
}

/// [`walk_pane_pids`] in socket directories `dirs`.
pub fn walk_pane_pids_in(dirs: &[PathBuf], namespaces: &[&str]) -> Result<HashMap<i32, String>> {
    let mut out = HashMap::new();
    for dir in dirs {
        for ns in namespaces {
            validate_namespace(ns)?;
            let path = dir.join(format!("termd-{ns}.sock"));
            match std::fs::symlink_metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => bail!("termd socket {}: {e}", path.display()),
                Ok(_) => {}
            }
            let mut c = crate::wire::dial_socket(&path)
                .map_err(|e| e.context(format!("dialing termd at {}", path.display())))?;
            for t in status_on(&mut c, ns)?.terminals {
                if t.pid > 0 {
                    out.insert(t.pid, t.id);
                }
            }
        }
    }
    Ok(out)
}

/// Names the directory a test stands in for this user's own socket directory
/// with, for [`Client::env_dir_without_daemon`]: a test binary (and what it
/// runs) never reads the real one, so without it a test gets no such hint.
pub const OWN_DIR_TEST_ENV: &str = "RMUXAI_TEST_OWN_TERMD_DIR";

/// This user's own socket directory, as [`Client::env_dir_without_daemon`]
/// compares `G3D_TERMD_DIR` with: the real one, except in a test binary or a
/// process a test started, where it is [`OWN_DIR_TEST_ENV`]'s (never the real
/// one), or `None` when the test named none.
fn own_socket_dir() -> Option<PathBuf> {
    let live = crate::paths::live_socket_dir();
    let in_test = crate::paths::is_test_binary()
        || std::env::var_os(TEST_SERVER_ENV).is_some_and(|v| !v.is_empty());
    if !in_test {
        return Some(live);
    }
    let dir = PathBuf::from(std::env::var_os(OWN_DIR_TEST_ENV).filter(|v| !v.is_empty())?);
    (!same_dir(&dir, &live)).then_some(dir)
}

/// Whether `a` and `b` name the same directory, by their real paths
/// ([`real_path`]): an alias of a directory not yet created (the user's own
/// socket dir before its first daemon) is still the same.
fn same_dir(a: &Path, b: &Path) -> bool {
    real_path(a) == real_path(b)
}

/// `path` resolved as far as it exists: its deepest existing ancestor
/// canonicalized (symlinks and `..` resolved), the rest joined on as written;
/// relative to the working directory when relative.
fn real_path(path: &Path) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut rest = Vec::new();
    let mut at = abs.as_path();
    loop {
        if let Ok(real) = std::fs::canonicalize(at) {
            return rest.iter().rev().fold(real, |p, name| p.join(name));
        }
        match (at.parent(), at.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                at = parent;
            }
            _ => return abs,
        }
    }
}

/// `path` for a one-line message: its control characters dropped.
fn one_line_path(path: &Path) -> String {
    path.to_string_lossy()
        .chars()
        .filter(|c| !c.is_control())
        .collect()
}

/// [`Client::env_dir_without_daemon`] for socket directory `env_dir` (what
/// `G3D_TERMD_DIR` names) and this user's own, `own`: `None` when they are the
/// same directory or a daemon of `ns` answers in `env_dir`; else the hint,
/// saying whether one answers in `own`. "Answers" is a connect to its socket
/// succeeding: a stopped daemon removes its socket, and nothing listens on one
/// a killed daemon left.
pub fn env_dir_hint(ns: &str, env_dir: &Path, own: &Path) -> Option<String> {
    if same_dir(env_dir, own) {
        return None;
    }
    let sock = format!("termd-{ns}.sock");
    if crate::wire::socket_answers(&env_dir.join(&sock)) {
        return None;
    }
    let (env_dir, own_dir) = (one_line_path(env_dir), one_line_path(own));
    Some(if crate::wire::socket_answers(&own.join(&sock)) {
        format!(
            "no termd answers for namespace {ns} in G3D_TERMD_DIR={env_dir}; this user's own socket dir ({own_dir}) has one: unset G3D_TERMD_DIR"
        )
    } else {
        format!(
            "no termd answers for namespace {ns} in G3D_TERMD_DIR={env_dir}; this user's own socket dir ({own_dir}) has none either: unset G3D_TERMD_DIR, or, if this dir is where its agents run, start a termd there (a spawn does); agent status then says whether they ended"
        )
    })
}

/// Pure decision function for [`Client::attach_command`]: maps `(mode, probe)`
/// to either an [`AttachPlan::Owned`] refusal (1.9 pre-check saw an owner) or
/// an [`AttachPlan::Exec`] invocation of `g3d`.
pub fn build_attach_plan(
    bin: &Path,
    ns: &str,
    session: &str,
    mode: AttachMode,
    probe: &AttachProbe,
) -> AttachPlan {
    build_attach_plan_inner(
        bin,
        vec!["g3d".to_owned(), "--ns".to_owned(), ns.to_owned()],
        session,
        mode,
        probe,
        false,
    )
}

/// Pure decision function for attaching over an already-connected socket
/// descriptor (`g3d --fd <fd>`).
///
/// On initial attach (`redial == false`), applies the same owner pre-check and
/// flag rules as [`build_attach_plan`]. On a reconnect redial (`redial == true`),
/// skips the pre-check and passes `--if-vacant` for both [`AttachMode::Transient`]
/// (including `--force`) and [`AttachMode::Durable`] whenever the daemon and
/// `g3d` binary support it, so a redial never steals ownership taken by another
/// client while offline or reinstated across a termd upgrade.
pub fn build_attach_plan_for_fd(
    bin: &Path,
    fd: i32,
    session: &str,
    mode: AttachMode,
    probe: &AttachProbe,
    redial: bool,
) -> AttachPlan {
    build_attach_plan_inner(
        bin,
        vec!["g3d".to_owned(), "--fd".to_owned(), fd.to_string()],
        session,
        mode,
        probe,
        redial,
    )
}

fn build_attach_plan_inner(
    bin: &Path,
    mut argv: Vec<String>,
    session: &str,
    mode: AttachMode,
    probe: &AttachProbe,
    redial: bool,
) -> AttachPlan {
    let bin_str = bin.to_string_lossy().into_owned();
    let note = match mode {
        AttachMode::Durable => {
            argv.push("attach".to_owned());
            argv.push("--take".to_owned());
            if redial && probe.daemon_if_vacant && probe.g3d_if_vacant {
                argv.push("--if-vacant".to_owned());
            }
            None
        }
        AttachMode::NoTake => {
            argv.push("attach".to_owned());
            None
        }
        AttachMode::Watch => {
            argv.push("watch".to_owned());
            None
        }
        AttachMode::Transient { force } => {
            argv.push("attach".to_owned());
            argv.push("--take".to_owned());
            if !redial
                && !force
                && probe.daemon_if_vacant
                && let Some(owner) = &probe.owner
            {
                return AttachPlan::Owned {
                    owner: owner.clone(),
                    restores: probe.g3d_restore,
                };
            }
            let want_if_vacant = redial || !force;
            if !probe.g3d_restore {
                if redial && probe.daemon_if_vacant && probe.g3d_if_vacant {
                    argv.push("--if-vacant".to_owned());
                }
                if redial {
                    None
                } else {
                    Some(format!(
                        "g3d ({}) predates --restore (g3d-termd 1.9); attaching with durable --take (previous size and owner will not be restored on detach)",
                        one_line_path(bin)
                    ))
                }
            } else if want_if_vacant && probe.daemon_if_vacant {
                argv.push("--restore".to_owned());
                if probe.g3d_if_vacant {
                    argv.push("--if-vacant".to_owned());
                    None
                } else if redial {
                    None
                } else {
                    Some(format!(
                        "g3d ({}) predates --if-vacant; continuing with --take --restore",
                        one_line_path(bin)
                    ))
                }
            } else {
                argv.push("--restore".to_owned());
                None
            }
        }
    };
    if session.starts_with('-') {
        argv.push("--".to_owned());
    }
    argv.push(session.to_owned());
    AttachPlan::Exec {
        bin: bin_str,
        argv,
        note,
    }
}

/// Default request deadline for probing a local `g3d` binary's capabilities.
pub const G3D_CAPS_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum stdout bytes accepted from `g3d capabilities --json`.
const MAX_G3D_CAPS_BYTES: usize = 16 * 1024;

/// Maximum distinct `(path, mtime, ...)` binary entries retained in [`G3dCapsCache`].
const MAX_G3D_CAPS_CACHE_ENTRIES: usize = 64;

/// Client capabilities discovered for a local `g3d` binary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct G3dBinaryCaps {
    pub fd: bool,
    pub fd_live_exit: bool,
    pub restore: bool,
    pub if_vacant: bool,
}

/// Result of probing a local `g3d` binary via [`G3dCapsCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum G3dProbeOutcome {
    Ready(G3dBinaryCaps),
    TimedOut,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BinaryStamp {
    path: PathBuf,
    mtime: Option<SystemTime>,
    len: u64,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

fn binary_stamp(bin: &Path) -> Option<BinaryStamp> {
    let meta = std::fs::metadata(bin).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Some(BinaryStamp {
            path: bin.to_path_buf(),
            mtime: meta.modified().ok(),
            len: meta.len(),
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Some(BinaryStamp {
            path: bin.to_path_buf(),
            mtime: meta.modified().ok(),
            len: meta.len(),
        })
    }
}

/// Per-session cache of probed `g3d` binary capabilities keyed by binary path
/// and filesystem stamp (`mtime`, length, device, inode).
///
/// Queries `g3d capabilities --json` with a strict deadline and bounded output
/// read; falls back to `--help` flag probes only when an older `g3d` binary
/// predates `capabilities`. Timeouts are never cached.
#[derive(Debug, Default)]
pub struct G3dCapsCache {
    entries: HashMap<BinaryStamp, G3dBinaryCaps>,
}

impl G3dCapsCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Probes (or returns cached) capabilities of `bin` using
    /// [`G3D_CAPS_PROBE_TIMEOUT`].
    pub fn probe(&mut self, bin: &Path) -> G3dProbeOutcome {
        self.probe_with_timeout(bin, G3D_CAPS_PROBE_TIMEOUT)
    }

    /// Probes (or returns cached) capabilities of `bin` bounded by `timeout`.
    pub fn probe_with_timeout(&mut self, bin: &Path, timeout: Duration) -> G3dProbeOutcome {
        let stamp = binary_stamp(bin);
        if let Some(ref s) = stamp
            && let Some(&cached) = self.entries.get(s)
        {
            return G3dProbeOutcome::Ready(cached);
        }

        let deadline = Instant::now() + timeout;
        let caps = match run_g3d_caps_probe(bin, deadline) {
            CapsProbeResult::Ok(c) => G3dBinaryCaps {
                fd: c.has(g3d::CAP_FD),
                fd_live_exit: c.has(g3d::CAP_FD_LIVE_EXIT),
                restore: c.has(g3d::CAP_RESTORE),
                if_vacant: c.has(g3d::CAP_IF_VACANT),
            },
            CapsProbeResult::TimedOut => return G3dProbeOutcome::TimedOut,
            CapsProbeResult::Unsupported => {
                // Older g3d binary (predates `g3d capabilities`): fall back to
                // clap `--help` probes within the same deadline.
                let fd =
                    match g3d_accepts_args_until(bin, &["--fd", "3", "attach", "--help"], deadline)
                    {
                        ArgsProbeResult::Result(ok) => ok,
                        ArgsProbeResult::TimedOut => return G3dProbeOutcome::TimedOut,
                    };
                if !fd {
                    G3dBinaryCaps::default()
                } else {
                    let (restore, if_vacant) =
                        match probe_g3d_attach_caps_until(bin, true, deadline) {
                            Some(v) => v,
                            None => return G3dProbeOutcome::TimedOut,
                        };
                    G3dBinaryCaps {
                        fd: true,
                        fd_live_exit: false,
                        restore,
                        if_vacant,
                    }
                }
            }
        };

        if let Some(s) = stamp {
            if self.entries.len() >= MAX_G3D_CAPS_CACHE_ENTRIES {
                self.entries.clear();
            }
            self.entries.insert(s, caps);
        }
        G3dProbeOutcome::Ready(caps)
    }
}

/// Probes `g3d capabilities --json` with [`G3D_CAPS_PROBE_TIMEOUT`] and a 16 KiB
/// stdout cap (no socket or tty contact). Returns `None` for older `g3d`
/// binaries without `capabilities`, invalid JSON, oversized output, or timeout.
pub fn probe_g3d_capabilities(bin: &Path) -> Option<g3d::ClientCapabilities> {
    probe_g3d_capabilities_with_timeout(bin, G3D_CAPS_PROBE_TIMEOUT)
}

/// Probes `g3d capabilities --json` bounded by `timeout`.
pub fn probe_g3d_capabilities_with_timeout(
    bin: &Path,
    timeout: Duration,
) -> Option<g3d::ClientCapabilities> {
    match run_g3d_caps_probe(bin, Instant::now() + timeout) {
        CapsProbeResult::Ok(caps) => Some(caps),
        CapsProbeResult::Unsupported | CapsProbeResult::TimedOut => None,
    }
}

/// Reports whether the `g3d` binary at `bin` advertises distinct `--fd`
/// post-Live (`75`) vs pre-Live (`76`) exit codes via `g3d capabilities --json`.
pub fn probe_g3d_fd_live_exit(bin: &Path) -> bool {
    probe_g3d_capabilities(bin).is_some_and(|c| c.has(g3d::CAP_FD_LIVE_EXIT))
}

/// Probes whether the `g3d` binary at `bin` accepts `--fd <FD>` (g3d-termd 1.10)
/// by checking clap's exit status with `--help` (no socket or tty contact).
pub fn probe_g3d_fd_support(bin: &Path) -> bool {
    g3d_accepts_args(bin, &["--fd", "3", "attach", "--help"])
}

enum CapsProbeResult {
    Ok(g3d::ClientCapabilities),
    Unsupported,
    TimedOut,
}

enum ArgsProbeResult {
    Result(bool),
    TimedOut,
}

enum PipeDrain {
    Eof,
    TooLarge,
    TimedOut,
    Error,
}

fn drain_pipe_until<R>(
    reader: &mut R,
    mut capture: Option<&mut Vec<u8>>,
    cap: usize,
    deadline: Instant,
) -> PipeDrain
where
    R: std::io::Read + std::os::fd::AsFd + std::os::fd::AsRawFd,
{
    if rustix::fs::fcntl_setfl(reader.as_fd(), rustix::fs::OFlags::NONBLOCK).is_err() {
        return PipeDrain::Error;
    }
    let mut chunk = [0u8; 4096];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return PipeDrain::TimedOut;
        }
        let ms = left.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd: reader.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid single pollfd owned on the stack.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return PipeDrain::Error;
        }
        if rc == 0 {
            return PipeDrain::TimedOut;
        }
        loop {
            match reader.read(&mut chunk) {
                Ok(0) => return PipeDrain::Eof,
                Ok(n) => {
                    if let Some(buf) = capture.as_deref_mut() {
                        if buf.len().saturating_add(n) > cap {
                            return PipeDrain::TooLarge;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
                        return PipeDrain::Eof;
                    }
                    break;
                }
                Err(_) => return PipeDrain::Error,
            }
        }
    }
}

fn wait_child_until(
    child: &mut std::process::Child,
    deadline: Instant,
) -> Option<std::process::ExitStatus> {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                let ms = left.as_millis().clamp(1, 5) as libc::c_int;
                // SAFETY: POSIX poll with 0 fds waits up to `ms` milliseconds.
                unsafe {
                    libc::poll(std::ptr::null_mut(), 0, ms);
                }
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn run_g3d_caps_probe(bin: &Path, deadline: Instant) -> CapsProbeResult {
    let mut child = match std::process::Command::new(bin)
        .args(["capabilities", "--json"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => return CapsProbeResult::Unsupported,
    };
    let Some(mut stdout) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return CapsProbeResult::Unsupported;
    };
    let mut buf = Vec::new();
    let drain = drain_pipe_until(&mut stdout, Some(&mut buf), MAX_G3D_CAPS_BYTES, deadline);
    drop(stdout);
    match drain {
        PipeDrain::Eof => {}
        PipeDrain::TimedOut => {
            let _ = child.kill();
            let _ = child.wait();
            return CapsProbeResult::TimedOut;
        }
        PipeDrain::TooLarge | PipeDrain::Error => {
            let _ = child.kill();
            let _ = child.wait();
            return CapsProbeResult::Unsupported;
        }
    }
    let Some(status) = wait_child_until(&mut child, deadline) else {
        return CapsProbeResult::TimedOut;
    };
    if !status.success() {
        return CapsProbeResult::Unsupported;
    }
    match serde_json::from_slice::<g3d::ClientCapabilities>(&buf) {
        Ok(caps) => CapsProbeResult::Ok(caps),
        Err(_) => CapsProbeResult::Unsupported,
    }
}

fn g3d_accepts_args_until(bin: &Path, args: &[&str], deadline: Instant) -> ArgsProbeResult {
    let mut child = match std::process::Command::new(bin)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => return ArgsProbeResult::Result(false),
    };
    if let Some(mut stderr) = child.stderr.take() {
        let drain = drain_pipe_until(&mut stderr, None, 0, deadline);
        drop(stderr);
        match drain {
            PipeDrain::Eof => {}
            PipeDrain::TimedOut => {
                let _ = child.kill();
                let _ = child.wait();
                return ArgsProbeResult::TimedOut;
            }
            PipeDrain::TooLarge | PipeDrain::Error => {
                let _ = child.kill();
                let _ = child.wait();
                return ArgsProbeResult::Result(false);
            }
        }
    }
    match wait_child_until(&mut child, deadline) {
        Some(status) => ArgsProbeResult::Result(status.success()),
        None => ArgsProbeResult::TimedOut,
    }
}

fn probe_g3d_attach_caps_until(
    bin: &Path,
    need_if_vacant: bool,
    deadline: Instant,
) -> Option<(bool, bool)> {
    if need_if_vacant {
        match g3d_accepts_args_until(
            bin,
            &["attach", "--take", "--restore", "--if-vacant", "--help"],
            deadline,
        ) {
            ArgsProbeResult::Result(true) => return Some((true, true)),
            ArgsProbeResult::Result(false) => {}
            ArgsProbeResult::TimedOut => return None,
        }
    }
    match g3d_accepts_args_until(bin, &["attach", "--take", "--restore", "--help"], deadline) {
        ArgsProbeResult::Result(restore) => Some((restore, false)),
        ArgsProbeResult::TimedOut => None,
    }
}

/// Single-connection `HELLO` + `Op::List` probe over an already-connected
/// stream (such as a dialed `stream.sock` tunnel) used by remote default
/// `agent attach` for the 1.9 owner pre-check. Zero retries and zero timers:
/// liveness comes strictly from the stream's own EOF or error.
pub fn probe_attach_stream(
    stream: std::os::unix::net::UnixStream,
    session: &str,
) -> Result<(bool, Option<Option<g3d_wire::OwnerInfo>>)> {
    stream.set_nonblocking(false)?;
    let mut c = g3d::Client::handshake(stream, "rmuxai")
        .map_err(crate::wire::client_err_to_anyhow)
        .map_err(|e| {
            e.context(
                "could not check remote daemon capabilities or terminal owner before attach (run agent attach again, or use --force to attach without the check)",
            )
        })?;
    Ok(probe_client_attach(&mut c, session))
}

fn probe_client_attach(
    c: &mut g3d::Client,
    session: &str,
) -> (bool, Option<Option<g3d_wire::OwnerInfo>>) {
    let daemon_if_vacant = c.welcome.features.iter().any(|f| f == "take_if_vacant");
    if !daemon_if_vacant {
        return (false, None);
    }
    let Ok(list) = request::<g3d_wire::ListReply>(c, g3d_wire::Op::List) else {
        return (true, None);
    };
    let owner = list
        .terminals
        .into_iter()
        .find(|t| t.id == session)
        .and_then(|t| {
            if let Some(mut o) = t.owner {
                if needs_client_sanitize(&o.client) {
                    o.client = sanitize_client(&o.client);
                }
                Some(Some(o))
            } else if t.subscribers.own > 0 {
                Some(None)
            } else {
                None
            }
        });
    (true, owner)
}

/// Probes whether the `g3d` binary at `bin` accepts `attach --take --restore`
/// (and, when `need_if_vacant` is true, `--if-vacant`) by checking clap's exit
/// status with `--help` (no help-text parsing, no socket or tty contact).
pub fn probe_g3d_attach_caps(bin: &Path, need_if_vacant: bool) -> (bool, bool) {
    if need_if_vacant {
        if g3d_accepts_args(
            bin,
            &["attach", "--take", "--restore", "--if-vacant", "--help"],
        ) {
            return (true, true);
        }
        let restore = g3d_accepts_args(bin, &["attach", "--take", "--restore", "--help"]);
        return (restore, false);
    }
    let restore = g3d_accepts_args(bin, &["attach", "--take", "--restore", "--help"]);
    (restore, false)
}

fn g3d_accepts_args(bin: &Path, args: &[&str]) -> bool {
    matches!(
        g3d_accepts_args_until(bin, args, Instant::now() + G3D_CAPS_PROBE_TIMEOUT),
        ArgsProbeResult::Result(true)
    )
}

impl Client {
    /// Constructs a termd [`Client`] after validating its namespace. The daemon
    /// binary is resolved lazily when a terminal is created so read-only
    /// commands and global hooks only need socket access.
    pub fn new(opts: Options) -> Result<Self> {
        Self::build(opts, true)
    }

    /// Constructs a client for typing into the terminals of any namespace,
    /// including the `"default"` and `"wall"` ones that interactive and wall
    /// sessions use, which [`Client::new`] refuses (rmuxai never creates
    /// terminals there). It is for writing to existing terminals as an
    /// attached writer (`agent keys --terminal`): in a reserved namespace,
    /// only [`Client::status`] (and what reads it) and the writers
    /// (`send_keys`, `paste_text`, `send_special_key`) work; creating,
    /// killing, capturing and stopping are refused there as by `new`.
    pub fn for_input(opts: Options) -> Result<Self> {
        Self::build(opts, false)
    }

    fn build(opts: Options, reserve: bool) -> Result<Self> {
        check_test_server()?;
        let ns = if opts.namespace.is_empty() {
            DEFAULT_NAMESPACE.to_owned()
        } else {
            opts.namespace
        };
        if reserve {
            validate_namespace(&ns)?;
        } else {
            agent_base::config::validate_termd_name("termd namespace", &ns)?;
        }
        let cols = if opts.initial_cols == 0 {
            DEFAULT_COLS
        } else {
            opts.initial_cols
        };
        let rows = if opts.initial_rows == 0 {
            DEFAULT_ROWS
        } else {
            opts.initial_rows
        };
        Ok(Self {
            ns,
            daemon_bin: opts.daemon_bin,
            attach_bin: opts.attach_bin,
            cols,
            rows,
            input_only: !reserve,
            client: HelloClient::new(&opts.client),
        })
    }

    /// Returns a clone of this client that identifies itself as `client` in
    /// `HELLO.client` (sanitized; empty uses `"rmuxai"`).
    pub fn with_client(&self, client: &str) -> Self {
        let mut copy = self.clone();
        copy.client = HelloClient::new(client);
        copy
    }

    /// Returns the daemon namespace this client manages.
    pub fn namespace(&self) -> &str {
        &self.ns
    }

    /// Returns the namespace's status document. When no daemon is running in
    /// the namespace, it returns an empty [`StatusDoc`] (`0` live terminals).
    pub fn status(&self) -> Result<StatusDoc> {
        let ns = &self.ns;
        let res = with_read_conn_as(ns, self.input_only, &self.client, |c| status_on(c, ns));
        match res {
            Ok(doc) => Ok(doc),
            Err(err) if is_not_running(&err) => Ok(StatusDoc::default()),
            Err(err) => Err(err),
        }
    }

    /// When `G3D_TERMD_DIR` is set and names a socket directory other than this
    /// user's own, and no daemon of this namespace answers there: a hint that
    /// says so, whether the user's own directory has one, and what to do. A
    /// missing terminal then says nothing about whether its agent ended (a
    /// variable left over from a scratch probe, say). `None` otherwise: with
    /// `G3D_TERMD_DIR` unset, a namespace with no daemon has ended every agent
    /// in it (a reboot, a stopped termd).
    pub fn env_dir_without_daemon(&self) -> Option<String> {
        let env_dir = std::env::var_os("G3D_TERMD_DIR").filter(|v| !v.is_empty())?;
        env_dir_hint(&self.ns, Path::new(&env_dir), &own_socket_dir()?)
    }

    /// Stops the namespace's daemon and kills every terminal in it.
    pub fn stop_daemon(&self) -> Result<()> {
        let mut c = match dial_namespace_as(&self.ns, false, &self.client) {
            Ok(c) => c,
            Err(err) if is_not_running(&err) => return Ok(()),
            Err(err) => return Err(err),
        };
        request::<g3d_wire::Empty>(&mut c, g3d_wire::Op::Stop)?;
        Ok(())
    }

    /// Plans how to attach a local terminal to `session` in `mode`: either the
    /// `g3d` executable and argv to replace this process with, or a pre-check
    /// refusal when another client already owns `session` on protocol 1.9.
    pub fn attach_command(&self, session: &str, mode: AttachMode) -> Result<AttachPlan> {
        validate_terminal_id(session)?;
        let bin = attach_binary(&self.attach_bin, &self.daemon_bin)?;
        let probe = match mode {
            AttachMode::Durable | AttachMode::NoTake | AttachMode::Watch => AttachProbe::default(),
            AttachMode::Transient { force } => {
                let (daemon_if_vacant, owner) = if force {
                    (false, None)
                } else {
                    self.probe_daemon_attach(session)?
                };
                let (g3d_restore, g3d_if_vacant) =
                    probe_g3d_attach_caps(&bin, !force && daemon_if_vacant);
                AttachProbe {
                    daemon_if_vacant,
                    owner,
                    g3d_restore,
                    g3d_if_vacant,
                }
            }
        };
        Ok(build_attach_plan(&bin, &self.ns, session, mode, &probe))
    }

    /// Single-connection `WELCOME` + `Op::List` probe (no retries/timers) used
    /// for `AttachMode::Transient { force: false }`: returns whether the daemon
    /// advertises `take_if_vacant` and, if so, whether another client currently
    /// owns `session`. Only a clear [`NotRunningError`](crate::NotRunningError)
    /// falls back to `(false, None)`; any other dial/handshake failure returns
    /// an error rather than turning the default attach into an unasked forced
    /// take.
    fn probe_daemon_attach(
        &self,
        session: &str,
    ) -> Result<(bool, Option<Option<g3d_wire::OwnerInfo>>)> {
        let mut c = match dial_namespace_as(&self.ns, self.input_only, &self.client) {
            Ok(c) => c,
            Err(err) if is_not_running(&err) => return Ok((false, None)),
            Err(err) => {
                return Err(err.context(
                    "could not check daemon capabilities or terminal owner before attach (run agent attach again, or use --force to attach without the check)",
                ));
            }
        };
        Ok(probe_client_attach(&mut c, session))
    }

    /// Creates a new terminal running the user's shell in the current working
    /// directory.
    pub fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()> {
        self.create_session_in(name, "", env)
    }

    /// Creates a new terminal running the user's shell in `dir` (or the current
    /// working directory when `dir` is `""`).
    pub fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> Result<()> {
        self.create_session_with_env_and_argv(name, dir, caller_env_os(), env, None)
    }

    /// Creates a new terminal running an explicit `argv` (instead of a login
    /// shell) in the caller's working directory with the given request
    /// environment.
    pub fn create_session_with_argv(
        &self,
        name: &str,
        argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        self.create_session_with_env_and_argv(name, "", caller_env_os(), env, Some(argv))
    }

    fn create_session_with_env_and_argv(
        &self,
        name: &str,
        dir: &str,
        env_base: BTreeMap<String, String>,
        env: &HashMap<String, String>,
        argv: Option<&[String]>,
    ) -> Result<()> {
        validate_terminal_id(name)?;
        let cwd = if !dir.is_empty() {
            Some(dir.to_owned())
        } else {
            std::env::current_dir()
                .ok()
                .map(|d| d.to_string_lossy().into_owned())
        };
        let mut c = ensure_daemon_as(&self.ns, &self.daemon_bin, false, &self.client)?;
        let create = g3d_wire::Create {
            id: name.to_owned(),
            argv: argv.map(|a| a.to_vec()),
            cols: self.cols,
            rows: self.rows,
            cwd: cwd.filter(|s| !s.is_empty()),
            env: sanitize_request_env(env),
            env_base: Some(env_base),
            if_exists: Some(g3d_wire::IfExists::Error),
            ..Default::default()
        };
        if let Err(err) = request_raw(&mut c, g3d_wire::Op::Create(create)) {
            if is_wire_code(&err, g3d_wire::code::EXISTS) {
                bail!("session {} already exists", quote(name));
            }
            return Err(wrap_err(format!("creating session {}", quote(name)), err));
        }
        Ok(())
    }

    /// Ensures the `g3d-termd` daemon for this namespace is running without
    /// creating a terminal.
    pub fn ensure_daemon(&self) -> Result<()> {
        if self.input_only {
            bail!(
                "termd: input-only client cannot start daemon for namespace {}",
                quote(&self.ns)
            );
        }
        let _ = ensure_daemon_as(&self.ns, &self.daemon_bin, false, &self.client)?;
        Ok(())
    }

    /// Terminates a terminal and its entire process tree.
    pub fn kill_session(&self, name: &str) -> Result<()> {
        let mut c = match dial_namespace_as(&self.ns, false, &self.client) {
            Ok(c) => c,
            Err(err) if is_not_running(&err) => bail!("session {} not found", quote(name)),
            Err(err) => return Err(err),
        };
        let kill = g3d_wire::Kill {
            id: name.to_owned(),
            signal: None,
        };
        if let Err(err) = request_raw(&mut c, g3d_wire::Op::Kill(kill)) {
            if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) {
                bail!("session {} not found", quote(name));
            }
            return Err(wrap_err(format!("killing session {}", quote(name)), err));
        }
        Ok(())
    }

    /// Kills what runs in `session` and starts a fresh shell under the same
    /// terminal id, preserving its directory, original caller `env_base`, and
    /// request `env`.
    pub fn respawn_pane(&self, session: &str) -> Result<()> {
        self.respawn_pane_with_env(session, &HashMap::new())
    }

    /// Captures `session`'s working directory and starting environment before
    /// killing it so callers can wait for detached processes to exit and then
    /// recreate the session via [`Self::create_session_from_spec`].
    pub fn session_respawn_spec(&self, session: &str) -> Result<Option<SessionRespawnSpec>> {
        let st = self.status()?;
        let Some(found) = st.terminals.iter().find(|t| t.id == session) else {
            return Ok(None);
        };
        let (base_env, req_env) = match self.terminal_env_of(session) {
            Some((b, r)) => (b, r),
            None => (caller_env_os(), HashMap::new()),
        };
        let cwd = resolve_terminal_cwd(&found.pwd, &found.cwd);
        let label = (!found.label.is_empty()).then(|| found.label.clone());
        Ok(Some(SessionRespawnSpec {
            cwd,
            base_env,
            req_env,
            argv: None,
            label,
        }))
    }

    /// Creates a fresh terminal named `session` using a previously captured
    /// [`SessionRespawnSpec`], overlaying `extra_env` onto its preserved
    /// request `env`.
    pub fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        let mut req_env = spec.req_env.clone();
        for (k, v) in extra_env {
            req_env.insert(k.clone(), v.clone());
        }
        self.create_session_with_env_and_argv(
            session,
            &spec.cwd,
            spec.base_env.clone(),
            &req_env,
            spec.argv.as_deref(),
        )?;
        if let Some(label) = spec.label.as_deref().filter(|l| !l.is_empty()) {
            let _ = self.set_label(session, label);
        }
        Ok(())
    }

    /// Like [`Self::respawn_pane`], overlaying `extra_env` onto the session's
    /// preserved request `env`.
    pub fn respawn_pane_with_env(
        &self,
        session: &str,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        let spec = self
            .session_respawn_spec(session)?
            .ok_or_else(|| anyhow::anyhow!("session {} not found", quote(session)))?;
        if let Err(err) = self.kill_session(session)
            && !err.to_string().contains("not found")
        {
            return Err(err);
        }
        self.create_session_from_spec(session, &spec, extra_env)
    }

    /// Like [`Self::respawn_pane_with_env`], launching the recreated terminal
    /// with an explicit `argv` while preserving the previous session's cwd and
    /// starting environment.
    pub fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        let mut spec = self
            .session_respawn_spec(session)?
            .ok_or_else(|| anyhow::anyhow!("session {} not found", quote(session)))?;
        spec.argv = Some(argv.to_vec());
        if let Err(err) = self.kill_session(session)
            && !err.to_string().contains("not found")
        {
            return Err(err);
        }
        self.create_session_from_spec(session, &spec, extra_env)
    }

    fn query_terminal_env(&self, session: &str) -> Option<Vec<EnvEntry>> {
        #[derive(Deserialize)]
        struct EnvReplyBody {
            #[serde(default)]
            env: Vec<EnvEntry>,
        }

        let mut supported = false;
        let entries = with_read_conn_as(&self.ns, false, &self.client, |c| {
            if !c.welcome.features.iter().any(|f| f == "env") {
                return Ok(Vec::new());
            }
            let reply: EnvReplyBody = request(
                c,
                g3d_wire::Op::Env(g3d_wire::EnvQuery {
                    id: session.to_owned(),
                }),
            )?;
            supported = true;
            Ok(reply.env)
        })
        .ok()?;

        supported.then_some(entries)
    }

    fn terminal_env_of(
        &self,
        session: &str,
    ) -> Option<(BTreeMap<String, String>, HashMap<String, String>)> {
        let entries = self.query_terminal_env(session)?;
        let mut base_pairs = Vec::new();
        let mut req_env = HashMap::new();
        for e in entries {
            match e.source.as_str() {
                "request" => {
                    req_env.insert(e.name, e.value);
                }
                "termd" => {
                    // Layer-6 vars are synthesized by g3d-termd on create.
                }
                _ => {
                    base_pairs.push(format!("{}={}", e.name, e.value));
                }
            }
        }
        Some((caller_env(&base_pairs), req_env))
    }

    /// Reports whether a live terminal named `name` exists.
    pub fn session_exists(&self, name: &str) -> Result<bool> {
        let st = self.status()?;
        Ok(st.terminals.iter().any(|t| t.id == name))
    }

    /// Lists every live terminal in the namespace.
    pub fn list_sessions(&self) -> Result<Vec<Session>> {
        let st = self.status()?;
        Ok(st
            .terminals
            .into_iter()
            .map(|t| {
                let attached = t
                    .subscribers
                    .iter()
                    .any(|sub| sub.role == "own" || sub.role == "attach");
                Session {
                    name: t.id,
                    created: (t.created_at / 1000).to_string(),
                    attached,
                    session_id: format!("${}", t.handle),
                }
            })
            .collect())
    }

    /// Lists the ids of live terminals in the namespace.
    pub fn session_names(&self) -> Result<Vec<String>> {
        let st = self.status()?;
        Ok(st.terminals.into_iter().map(|t| t.id).collect())
    }

    /// Returns `session`'s persistent display label (`set_label`, protocol 1.13),
    /// `Ok(Some(""))` when supported and unset, or `Ok(None)` when the daemon
    /// predates feature `label`.
    pub fn session_label(&self, session: &str) -> Result<Option<String>> {
        let mut supported = false;
        let label = with_read_conn_as(&self.ns, false, &self.client, |c| {
            if !c.welcome.features.iter().any(|f| f == "label") {
                return Ok(String::new());
            }
            supported = true;
            let st = status_on(c, &self.ns)?;
            Ok(st
                .terminals
                .into_iter()
                .find(|t| t.id == session)
                .map(|t| t.label)
                .unwrap_or_default())
        })?;
        Ok(supported.then_some(label))
    }

    /// Sets `session`'s persistent display label (`set_label`, protocol 1.13).
    /// Returns `Ok(true)` when accepted, `Ok(false)` when the daemon predates
    /// feature `label`.
    pub fn set_label(&self, session: &str, label: &str) -> Result<bool> {
        let clean = g3d_wire::sanitize_label(label);
        let mut supported = false;
        with_read_conn_as(&self.ns, false, &self.client, |c| {
            if !c.welcome.features.iter().any(|f| f == "label") {
                return Ok(());
            }
            supported = true;
            let _: g3d_wire::SetLabelReply = request(
                c,
                g3d_wire::Op::SetLabel(g3d_wire::SetLabel {
                    id: session.to_owned(),
                    label: clean.clone(),
                }),
            )?;
            Ok(())
        })?;
        Ok(supported)
    }

    /// Returns a variable from `session`'s environment (preferring the create
    /// request override over base environment), or `""`.
    pub fn session_env(&self, session: &str, name: &str) -> String {
        let Some(entries) = self.query_terminal_env(session) else {
            return String::new();
        };
        let mut fallback: Option<String> = None;
        for e in entries {
            if e.name != name {
                continue;
            }
            if e.source == "request" {
                return e.value;
            }
            fallback = Some(e.value);
        }
        fallback.unwrap_or_default()
    }

    fn with_writer(
        &self,
        session: &str,
        feature: &str,
        f: impl FnOnce(&mut g3d::Client, u32) -> Result<()>,
    ) -> Result<()> {
        let mut c = match dial_namespace_as(&self.ns, self.input_only, &self.client) {
            Ok(c) => c,
            Err(err) if is_not_running(&err) => bail!("session {} not found", quote(session)),
            Err(err) => return Err(err),
        };

        if !feature.is_empty() && !c.welcome.features.iter().any(|x| x == feature) {
            bail!(
                "termd daemon {} lacks feature {}; upgrade g3d-termd",
                c.welcome.daemon,
                quote(feature)
            );
        }

        #[derive(Deserialize)]
        struct SubReply {
            handle: u32,
        }

        let sub: SubReply = match request(
            &mut c,
            g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
                id: session.to_owned(),
                mode: g3d_wire::Mode::None,
                role: g3d_wire::Role::Attach,
                history_rows: None,
                flow: None,
                cols: None,
                rows: None,
                if_vacant: None,
                transient: None,
                lease: None,
                viewport: None,
                state_events: None,
                suspended: None,
                last_created_at: None,
                pace_hz: None,
            }),
        ) {
            Ok(s) => s,
            Err(err) => {
                if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) {
                    bail!("session {} not found", quote(session));
                }
                return Err(err);
            }
        };

        let op_res = f(&mut c, sub.handle);
        // Synchronize through the terminal actor (g3d's done_writing pattern):
        // unsubscribe's reply arrives after any error event caused by INPUT.
        let _ = request_raw(
            &mut c,
            g3d_wire::Op::Unsubscribe(g3d_wire::HandleOnly { handle: sub.handle }),
        );
        op_res?;

        for frame in c.take_backlog() {
            if frame.ty == g3d_wire::frame::ty::EVENT
                && frame.stream == sub.handle
                && let Ok(g3d_wire::Event::Error { code, message }) =
                    serde_json::from_slice(&frame.payload)
            {
                return Err(anyhow::Error::new(WireError::new(&code, message)));
            }
        }
        Ok(())
    }

    /// Writes literal bytes to `session`'s PTY without key-name parsing or
    /// bracketed-paste framing, matching `g3d send`.
    pub fn send_keys(&self, session: &str, text: &str) -> Result<()> {
        let res = self.with_writer(session, "", |c, handle| {
            for chunk in text.as_bytes().chunks(1 << 20) {
                c.input(handle, chunk)?;
            }
            Ok(())
        });
        res.map_err(|err| wrap_err("sending keys", err))
    }

    /// Pastes text into `session` via termd's `paste` op (streamed in chunks
    /// when `paste_stream` is available), wrapping in bracketed paste when the
    /// program requested mode 2004 and stripping embedded bracket-end sequences.
    pub fn paste_text(&self, session: &str, text: &str) -> Result<()> {
        let clean = text.replace(PASTE_END, "");
        if clean.is_empty() {
            if !self.session_exists(session)? {
                bail!("session {} not found", quote(session));
            }
            return Ok(());
        }

        let res = self.with_writer(session, "paste", |c, handle| {
            let max_frame = if c.welcome.max_frame > 0 {
                c.welcome.max_frame as usize
            } else {
                g3d_wire::frame::DEFAULT_MAX_FRAME
            };
            let chunk_max =
                g3d_wire::paste::chunk_budget(max_frame, g3d_wire::paste::PASTE_CHUNK_MAX);
            let has_stream = c.welcome.features.iter().any(|f| f == "paste_stream");

            if !has_stream || clean.len() <= chunk_max {
                request_raw(
                    c,
                    g3d_wire::Op::Paste(g3d_wire::Paste {
                        handle,
                        text: clean,
                        allow_unsafe: Some(true),
                        more: None,
                    }),
                )?;
                return Ok(());
            }

            let mut chunks = g3d_wire::paste::chunk_iter(&clean, chunk_max);
            let mut first = true;
            while let Some(piece) = chunks.next() {
                let more = chunks.has_more();
                let allow_unsafe = first.then_some(true);
                first = false;
                request_raw(
                    c,
                    g3d_wire::Op::Paste(g3d_wire::Paste {
                        handle,
                        text: piece.to_owned(),
                        allow_unsafe,
                        more: more.then_some(true),
                    }),
                )?;
            }
            Ok(())
        });

        res.map_err(|err| wrap_err("pasting text", err))
    }

    /// Encodes and sends a special key or chord via termd's `"key"` op
    /// (honoring Kitty keyboard flags, `modifyOtherKeys`, and `DECCKM`),
    /// falling back to literal `INPUT` bytes for unrecognized multi-character
    /// strings.
    pub fn send_special_key(&self, session: &str, key: &str) -> Result<()> {
        let Some(ev) = parse_special_key(key) else {
            return self.send_keys(session, key);
        };
        let res = self.with_writer(session, "key", |c, handle| {
            let wire_key = ev.into_wire_key(handle);
            request_raw(c, g3d_wire::Op::Key(wire_key))?;
            Ok(())
        });
        res.map_err(|err| wrap_err(format!("sending key {}", quote(key)), err))
    }

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// as plain text.
    pub fn capture(&self, session: &str, lines: i32) -> Result<String> {
        self.capture_fmt(session, lines, g3d_wire::CaptureFormat::Plain)
    }

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// with SGR styling escapes preserved and CRLF normalized to LF.
    pub fn capture_styled(&self, session: &str, lines: i32) -> Result<String> {
        self.capture_fmt(session, lines, g3d_wire::CaptureFormat::Vt)
    }

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// as cells (termd's `grid` capture), or `None` when this termd predates it
    /// (no `capture_grid` feature): callers then show plain text, never a guess.
    pub fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        let res = with_read_conn_as(&self.ns, false, &self.client, |c| {
            if !c.welcome.features.iter().any(|f| f == "capture_grid") {
                return Ok(None);
            }
            let reply: g3d_wire::CaptureGridReply = request(
                c,
                g3d_wire::Op::Capture(g3d_wire::Capture {
                    id: session.to_owned(),
                    format: Some(g3d_wire::CaptureFormat::Grid),
                    history_rows: Some(lines.max(0) as u32),
                    unwrap: None,
                }),
            )?;
            Ok(Some(reply))
        });
        match res {
            Ok(g) => Ok(g),
            Err(err) if is_not_running(&err) || is_wire_code(&err, g3d_wire::code::NO_TERMINAL) => {
                bail!("session {} not found", quote(session))
            }
            Err(err) => Err(wrap_err("capturing pane", err)),
        }
    }

    fn capture_fmt(
        &self,
        session: &str,
        lines: i32,
        format: g3d_wire::CaptureFormat,
    ) -> Result<String> {
        #[derive(Deserialize)]
        struct CaptureBody {
            #[serde(default)]
            text: String,
        }

        let res = with_read_conn_as(&self.ns, false, &self.client, |c| {
            let reply: CaptureBody = request(
                c,
                g3d_wire::Op::Capture(g3d_wire::Capture {
                    id: session.to_owned(),
                    format: Some(format),
                    history_rows: Some(lines.max(0) as u32),
                    unwrap: None,
                }),
            )?;
            Ok(reply.text)
        });

        let mut text = match res {
            Ok(t) => t,
            Err(err) if is_not_running(&err) || is_wire_code(&err, g3d_wire::code::NO_TERMINAL) => {
                bail!("session {} not found", quote(session))
            }
            Err(err) => return Err(wrap_err("capturing pane", err)),
        };

        text = text.replace("\r\n", "\n");
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        Ok(text)
    }

    /// Maps each live terminal's root process PID to its terminal id.
    pub fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        let st = self.status()?;
        let mut out = HashMap::with_capacity(st.terminals.len());
        for t in st.terminals {
            if t.pid > 0 {
                out.insert(t.pid, t.id);
            }
        }
        Ok(out)
    }

    /// Returns the id, root PID, and working directory of `session`.
    pub fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        let st = self.status()?;
        for t in st.terminals {
            if t.id == session {
                return Ok(PaneInfo {
                    id: t.id,
                    pid: t.pid,
                    cwd: resolve_terminal_cwd(&t.pwd, &t.cwd),
                });
            }
        }
        bail!("session {} not found", quote(session))
    }

    /// Maps a `G3D_TERMD_ID` value to its terminal name if live.
    pub fn session_of_pane(&self, pane: &str) -> Result<String> {
        let pane = pane.trim();
        if pane.is_empty() {
            return Ok(String::new());
        }
        if self.session_exists(pane)? {
            Ok(pane.to_owned())
        } else {
            Ok(String::new())
        }
    }
}

impl Ops for Client {
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()> {
        Client::create_session(self, name, env)
    }

    fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> Result<()> {
        Client::create_session_in(self, name, dir, env)
    }

    fn create_session_with_argv(
        &self,
        name: &str,
        argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        Client::create_session_with_argv(self, name, argv, env)
    }

    fn kill_session(&self, name: &str) -> Result<()> {
        Client::kill_session(self, name)
    }

    fn respawn_pane(&self, session: &str) -> Result<()> {
        Client::respawn_pane(self, session)
    }

    fn respawn_pane_with_env(
        &self,
        session: &str,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        Client::respawn_pane_with_env(self, session, extra_env)
    }

    fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        Client::respawn_pane_with_argv_and_env(self, session, argv, extra_env)
    }

    fn session_respawn_spec(&self, session: &str) -> Result<Option<SessionRespawnSpec>> {
        Client::session_respawn_spec(self, session)
    }

    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        Client::create_session_from_spec(self, session, spec, extra_env)
    }

    fn session_exists(&self, name: &str) -> Result<bool> {
        Client::session_exists(self, name)
    }

    fn list_sessions(&self) -> Result<Vec<Session>> {
        Client::list_sessions(self)
    }

    fn send_keys(&self, session: &str, text: &str) -> Result<()> {
        Client::send_keys(self, session, text)
    }

    fn paste_text(&self, session: &str, text: &str) -> Result<()> {
        Client::paste_text(self, session, text)
    }

    fn send_special_key(&self, session: &str, key: &str) -> Result<()> {
        Client::send_special_key(self, session, key)
    }

    fn capture(&self, session: &str, lines: i32) -> Result<String> {
        Client::capture(self, session, lines)
    }

    fn capture_styled(&self, session: &str, lines: i32) -> Result<String> {
        Client::capture_styled(self, session, lines)
    }

    fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        Client::capture_grid(self, session, lines)
    }

    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        Client::pane_pids(self)
    }

    fn namespace(&self) -> &str {
        Client::namespace(self)
    }

    fn session_names(&self) -> Result<Vec<String>> {
        Client::session_names(self)
    }

    fn session_env(&self, session: &str, name: &str) -> String {
        Client::session_env(self, session, name)
    }

    fn session_label(&self, session: &str) -> Result<Option<String>> {
        Client::session_label(self, session)
    }

    fn set_label(&self, session: &str, label: &str) -> Result<bool> {
        Client::set_label(self, session, label)
    }

    fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        Client::first_pane(self, session)
    }

    fn session_of_pane(&self, pane: &str) -> Result<String> {
        Client::session_of_pane(self, pane)
    }

    fn attach_command(&self, session: &str, mode: AttachMode) -> Result<AttachPlan> {
        Client::attach_command(self, session, mode)
    }

    fn env_dir_without_daemon(&self) -> Option<String> {
        Client::env_dir_without_daemon(self)
    }

    fn ensure_daemon(&self) -> Result<()> {
        Client::ensure_daemon(self)
    }

    fn with_client(&self, client: &str) -> Option<std::sync::Arc<dyn Ops>> {
        Some(std::sync::Arc::new(Client::with_client(self, client)))
    }
}

#[derive(Deserialize)]
struct EnvEntry {
    name: String,
    value: String,
    #[serde(default)]
    source: String,
}

/// Extracts a local directory path from a terminal's OSC 7 `pwd` (which shells
/// like macOS zsh report as `"file://hostname/abs/path"`) and falls back to
/// `fallback_cwd` when `osc7_pwd` is absent or not an existing local directory.
pub fn resolve_terminal_cwd(osc7_pwd: &str, fallback_cwd: &str) -> String {
    let trimmed = osc7_pwd.trim();
    let cand = if let Some(rest) = trimmed.strip_prefix("file://") {
        // Strip authority ("hostname") up to the leading '/' of the path, and
        // strip any query or fragment before percent-decoding.
        match rest.find('/') {
            Some(slash) => {
                let raw_path = &rest[slash..];
                let raw_path = raw_path.split_once(['?', '#']).map_or(raw_path, |(p, _)| p);
                percent_decode_utf8(raw_path).unwrap_or_default()
            }
            None => String::new(),
        }
    } else {
        trimmed.to_owned()
    };

    if cand.starts_with('/') && std::fs::metadata(&cand).is_ok_and(|m| m.is_dir()) {
        return cand;
    }
    fallback_cwd.to_owned()
}

fn percent_decode_utf8(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
