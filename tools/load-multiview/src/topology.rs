//! Scratch multi-host cluster manager: isolated `G3D_TERMD_DIR` daemons,
//! scratch `agents.db` stores, `agent bus run` + `agent-busd` routers linked
//! through per-leaf [`BounceProxy`] instances, and event-driven `Alive` trackers.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use agent_bus::{CancelFn, Conn, Context as BusContext, init_identity, subject_alive, trust_peer};
use agent_store::{Agent, Store};
use anyhow::{Context as _, bail};
use g3d_wire::frame::ty;
use g3d_wire::{
    Create, Event, IfExists, Kill, Op, Status, StatusFollow, StatusFollowReply, StatusReply,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::metrics::{ProcRole, TrackedProc};
use crate::proxy::BounceProxy;
use crate::pty_worker;

pub const NS_AGENTS: &str = "ld-ag";
pub const NS_WALL: &str = "ld-wall";
pub const MAX_SOCKET_PATH: usize = 103;
const STARTUP_WAIT: Duration = Duration::from_secs(20);

/// Sets Linux `PR_SET_PDEATHSIG(SIGTERM)` in `pre_exec` so child daemons never
/// outlive an abruptly killed harness. No-op on macOS/other Unixes.
pub fn set_pdeathsig_on_child(cmd: &mut Command) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt as _;
        let ppid = std::process::id() as libc::pid_t;
        // SAFETY: async-signal-safe prctl + getppid check before exec.
        unsafe {
            cmd.pre_exec(move || {
                let _ = libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                if libc::getppid() != ppid {
                    libc::_exit(1);
                }
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cmd;
    }
}

/// Event-driven wait for `sock_path` inside `dir` to exist and accept a `g3d::Client::connect`.
#[cfg(target_os = "linux")]
fn wait_for_termd_socket(
    dir: &Path,
    sock_path: &Path,
    child: &mut Child,
    deadline: Instant,
) -> anyhow::Result<g3d::Client> {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    // SAFETY: standard Linux inotify_init1 + inotify_add_watch on existing dir.
    let ifd = unsafe {
        let fd = libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC);
        if fd < 0 {
            bail!("inotify_init1 failed: {}", std::io::Error::last_os_error());
        }
        OwnedFd::from_raw_fd(fd)
    };
    let c_dir = CString::new(dir.as_os_str().as_encoded_bytes())
        .context("termd dir contains interior NUL")?;
    // SAFETY: c_dir is valid NUL-terminated path, ifd is open inotify fd.
    let wd = unsafe {
        libc::inotify_add_watch(
            ifd.as_raw_fd(),
            c_dir.as_ptr(),
            libc::IN_CREATE | libc::IN_MOVED_TO | libc::IN_ATTRIB,
        )
    };
    if wd < 0 {
        bail!(
            "inotify_add_watch({}) failed: {}",
            dir.display(),
            std::io::Error::last_os_error()
        );
    }

    let mut ibuf = [0u8; 4096];
    loop {
        if let Some(st) = child.try_wait()? {
            bail!(
                "g3d-termd exited early ({st}) before binding {}",
                sock_path.display()
            );
        }
        if sock_path.exists() {
            match g3d::Client::connect(sock_path, "load-ctrl") {
                Ok(c) => return Ok(c),
                Err(_) => {
                    // Microsecond bind()->listen() window or initial brain startup.
                    std::thread::yield_now();
                }
            }
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            bail!(
                "timed out waiting for scratch g3d-termd at {}",
                sock_path.display()
            );
        }
        // Bound each poll chunk so we also catch bind()->listen() transition if
        // the directory entry already existed before connect succeeded.
        let wait_ms = if sock_path.exists() {
            10
        } else {
            i32::try_from(rem.as_millis().min(250)).unwrap_or(250)
        };
        let mut pfd = libc::pollfd {
            fd: ifd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid pollfd on open inotify fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, wait_ms) };
        if rc > 0 {
            // Drain queued inotify events.
            // SAFETY: valid buffer and nonblocking inotify fd.
            let _ = unsafe { libc::read(ifd.as_raw_fd(), ibuf.as_mut_ptr().cast(), ibuf.len()) };
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn wait_for_termd_socket(
    dir: &Path,
    sock_path: &Path,
    child: &mut Child,
    deadline: Instant,
) -> anyhow::Result<g3d::Client> {
    let _ = dir;
    while Instant::now() < deadline {
        if let Some(st) = child.try_wait()? {
            bail!(
                "g3d-termd exited early ({st}) before binding {}",
                sock_path.display()
            );
        }
        if sock_path.exists()
            && let Ok(c) = g3d::Client::connect(sock_path, "load-ctrl")
        {
            return Ok(c);
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    bail!(
        "timed out waiting for scratch g3d-termd at {}",
        sock_path.display()
    )
}

/// Managed foreground scratch `g3d-termd` daemon (holder + brain, `--cgroups off`).
pub struct ScratchTermd {
    pub ns: String,
    pub sock_path: PathBuf,
    pub holder_pid: u32,
    pub brain_pid: u32,
    pub generation: u64,
    child: Option<Child>,
    stderr_drain: Option<JoinHandle<String>>,
}

impl ScratchTermd {
    pub fn start(
        g3d_termd_bin: &Path,
        termd_dir: &Path,
        ns: &str,
        home_dir: &Path,
    ) -> anyhow::Result<Self> {
        let sock_path = termd_dir.join(format!("termd-{ns}.sock"));
        let sock_len = sock_path.as_os_str().len();
        if sock_len > MAX_SOCKET_PATH {
            bail!(
                "termd socket path {} is {sock_len} bytes (> {MAX_SOCKET_PATH})",
                sock_path.display()
            );
        }
        let cfg_path = termd_dir.join("termd.toml");
        if !cfg_path.exists() {
            std::fs::write(&cfg_path, "# hermetic scratch termd config\n")?;
        }

        let mut cmd = Command::new(g3d_termd_bin);
        cmd.arg("--ns")
            .arg(ns)
            .arg("--cgroups")
            .arg("off")
            .arg("--env-source")
            .arg("daemon")
            .arg("--config")
            .arg(&cfg_path)
            .arg("--idle-exit")
            .arg("0")
            .env("G3D_TERMD_DIR", termd_dir)
            .env("HOME", home_dir)
            .env_remove("G3D_TERMD_SOCKET")
            .env_remove("G3D_TERMD_ID")
            .env_remove("RMUXAI_TERMD_NS")
            .env_remove("RMUXAI_DISPLAY_NS")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        set_pdeathsig_on_child(&mut cmd);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawning {} --ns {ns}", g3d_termd_bin.display()))?;
        let stderr = child.stderr.take().expect("stderr pipe");
        let stderr_drain = std::thread::spawn(move || {
            let mut s = String::new();
            let mut r = BufReader::new(stderr);
            let _ = r.read_to_string(&mut s);
            s
        });

        let mut client = wait_for_termd_socket(
            termd_dir,
            &sock_path,
            &mut child,
            Instant::now() + STARTUP_WAIT,
        )
        .inspect_err(|_| {
            let _ = child.kill();
            let _ = child.wait();
        })?;

        // Verify g3d-termd 1.9 features required by P2-load-1.
        let features = &client.welcome.features;
        for req in [
            "take_if_vacant",
            "transient_take",
            "lease_recall",
            "release",
            "sync",
            "mouse_grab",
        ] {
            if !features.iter().any(|f| f == req) {
                let _ = child.kill();
                let _ = child.wait();
                bail!(
                    "g3d-termd ({}) lacks required 1.9 feature {req:?} (proto={:?}, features={features:?})",
                    g3d_termd_bin.display(),
                    client.welcome.proto
                );
            }
        }

        let st = client.request::<StatusReply>(Op::Status)?.status;
        let generation = st.daemon.brain.generation;
        let holder_pid = st.daemon.holder.pid;
        let brain_pid = st.daemon.brain.pid;
        drop(client);

        Ok(Self {
            ns: ns.to_string(),
            sock_path,
            holder_pid,
            brain_pid,
            generation,
            child: Some(child),
            stderr_drain: Some(stderr_drain),
        })
    }

    pub fn dial(&self, client_name: &str) -> anyhow::Result<g3d::Client> {
        let c = g3d::Client::connect(&self.sock_path, client_name)
            .with_context(|| format!("connecting to {}", self.sock_path.display()))?;
        c.set_read_timeout(Some(Duration::from_secs(15)))?;
        Ok(c)
    }

    pub fn status(&self) -> anyhow::Result<Status> {
        let mut c = self.dial("load-status")?;
        let st = c.request::<StatusReply>(Op::Status)?.status;
        Ok(st)
    }

    pub fn refresh_pids(&mut self) -> anyhow::Result<()> {
        let st = self.status()?;
        self.holder_pid = st.daemon.holder.pid;
        self.brain_pid = st.daemon.brain.pid;
        self.generation = st.daemon.brain.generation;
        Ok(())
    }

    /// Blocks on the holder until the upgraded brain serves `generation >= want_gen`,
    /// retrying immediately on the old brain's `ERROR restart` / EOF handoff cut.
    pub fn wait_for_generation(&self, want_gen: u64, timeout: Duration) -> anyhow::Result<u64> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.dial("load-post-upgrade") {
                Ok(c) => {
                    let g = c.welcome.generation.unwrap_or(0);
                    if g >= want_gen {
                        return Ok(g);
                    }
                    // Connected to the pre-cut brain; wait for its EOF (`ERROR restart`),
                    // then dial the holder which holds `HELLO` until the new brain answers.
                    let mut c = c;
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        bail!("timed out waiting for brain generation >= {want_gen} (still {g})");
                    }
                    let _ = c.set_read_timeout(Some(rem));
                    while c.read_frame().is_ok() {}
                }
                Err(_) => {
                    if Instant::now() >= deadline {
                        bail!("timed out waiting for brain generation >= {want_gen}");
                    }
                    std::thread::yield_now();
                }
            }
        }
    }

    pub fn stop(&mut self) {
        if let Ok(mut c) = self.dial("load-stop") {
            let _: Result<serde_json::Value, _> = c.request(Op::Stop);
        }
        if let Some(mut child) = self.child.take() {
            // Wait up to 3s for clean holder exit, then SIGTERM / SIGKILL.
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut exited = false;
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    exited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            if !exited {
                // SAFETY: sending SIGTERM to our direct child.
                unsafe {
                    libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
                }
                let deadline2 = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline2 {
                    if let Ok(Some(_)) = child.try_wait() {
                        exited = true;
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                if !exited {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
        if let Some(t) = self.stderr_drain.take() {
            let _ = t.join();
        }
    }
}

impl Drop for ScratchTermd {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Real `agent bus run` subprocess hosting `agent-busd`, RPCs, `Alive`, `bus/mux.sock`, and `bus/stream.sock`.
pub struct BusRunHost {
    pub host: String,
    pub pid: u32,
    pub busd_pid: u32,
    pub leaf_addr: Option<SocketAddr>,
    pub mux_sock: PathBuf,
    pub stream_sock: PathBuf,
    child: Option<Child>,
    stdout_drain: Option<JoinHandle<String>>,
    stderr_drain: Option<JoinHandle<String>>,
}

impl BusRunHost {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        host: &str,
        agent_bin: &Path,
        busd_bin: &Path,
        g3d_bin: &Path,
        g3d_termd_bin: &Path,
        cfg_path: &Path,
        bus_dir: &Path,
        termd_dir: &Path,
        home_dir: &Path,
        listen: Option<&str>,
    ) -> anyhow::Result<Self> {
        let mut path_env = std::ffi::OsString::new();
        if let Some(dir) = busd_bin.parent() {
            path_env.push(dir.as_os_str());
            path_env.push(":");
        }
        if let Some(dir) = g3d_bin.parent() {
            path_env.push(dir.as_os_str());
            path_env.push(":");
        }
        path_env.push("/usr/bin:/bin");

        let mut cmd = Command::new(agent_bin);
        cmd.env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .env_remove("AGENT_NAME")
            .env_remove("G3D_TERMD_SOCKET")
            .env_remove("G3D_TERMD_ID")
            .env_remove("RMUXAI_DISPLAY_NS")
            .env("PATH", &path_env)
            .env("HOME", home_dir)
            .env("AGENT_HOST", host)
            .env("RMUXAI_TERMD_NS", NS_AGENTS)
            .env("G3D_TERMD_DIR", termd_dir)
            .env(agent_termd::TEST_SERVER_ENV, termd_dir)
            .env("G3D_TERMD_BIN", g3d_termd_bin)
            .env("G3D_BIN", g3d_bin)
            .arg("--backend-config")
            .arg(cfg_path)
            .arg("bus")
            .arg("run")
            .arg("--non-agent-namespaces")
            .arg("on")
            .arg("--task-store")
            .arg("off");
        if let Some(addr) = listen {
            cmd.arg("--listen").arg(addr);
        }
        set_pdeathsig_on_child(&mut cmd);

        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("spawning agent bus run for {host}"))?;
        let pid = child.id();

        let stdout = child.stdout.take().expect("stdout pipe");
        let stderr = child.stderr.take().expect("stderr pipe");
        let stderr_drain = std::thread::spawn(move || {
            let mut s = String::new();
            let mut r = BufReader::new(stderr);
            let _ = r.read_to_string(&mut s);
            s
        });

        let mut out_reader = BufReader::new(stdout);
        let mut first_line = String::new();
        let n = out_reader
            .read_line(&mut first_line)
            .with_context(|| format!("reading agent bus run ready line for {host}"))?;
        if n == 0 || !first_line.starts_with("agent bus for ") {
            let _ = child.kill();
            let _ = child.wait();
            let err = stderr_drain.join().unwrap_or_default();
            bail!("agent bus run for {host} failed to start: stdout={first_line:?} stderr={err:?}");
        }
        let leaf_addr = parse_leaf_addr(&first_line)?;

        let stdout_drain = std::thread::spawn(move || {
            let mut rest = String::new();
            let _ = out_reader.read_to_string(&mut rest);
            rest
        });

        // Read agent-busd PID from `<bus_dir>/busd.ready` (written before stdout ready line).
        let ready_bytes = std::fs::read(bus_dir.join(agent_bus::BUSD_READY_FILE))
            .with_context(|| format!("reading busd.ready for {host}"))?;
        let ready_json: serde_json::Value = serde_json::from_slice(&ready_bytes)?;
        let busd_pid = ready_json["pid"]
            .as_u64()
            .and_then(|p| u32::try_from(p).ok())
            .ok_or_else(|| anyhow::anyhow!("missing pid in busd.ready for {host}: {ready_json}"))?;

        let mux_sock = bus_dir.join("mux.sock");
        if !mux_sock.exists() {
            bail!(
                "expected mux.sock at {} after bus run ready",
                mux_sock.display()
            );
        }
        let stream_sock = bus_dir.join("stream.sock");
        if !stream_sock.exists() {
            bail!(
                "expected stream.sock at {} after bus run ready",
                stream_sock.display()
            );
        }

        Ok(Self {
            host: host.to_string(),
            pid,
            busd_pid,
            leaf_addr,
            mux_sock,
            stream_sock,
            child: Some(child),
            stdout_drain: Some(stdout_drain),
            stderr_drain: Some(stderr_drain),
        })
    }

    /// Sends `SIGSTOP` to both `agent-busd` and `agent bus run` (sleeping-laptop model).
    pub fn sigstop_pair(&self) -> anyhow::Result<()> {
        // SAFETY: signaling our own scratch child & its busd subprocess.
        unsafe {
            if libc::kill(self.pid as libc::pid_t, libc::SIGSTOP) != 0 {
                bail!(
                    "SIGSTOP agent bus run ({}): {}",
                    self.host,
                    std::io::Error::last_os_error()
                );
            }
            if libc::kill(self.busd_pid as libc::pid_t, libc::SIGSTOP) != 0 {
                bail!(
                    "SIGSTOP agent-busd ({}): {}",
                    self.host,
                    std::io::Error::last_os_error()
                );
            }
        }
        Ok(())
    }

    /// Sends `SIGCONT` to both `agent-busd` and `agent bus run` (wake).
    pub fn sigcont_pair(&self) -> anyhow::Result<()> {
        // SAFETY: resuming our own scratch child & its busd subprocess.
        unsafe {
            if libc::kill(self.busd_pid as libc::pid_t, libc::SIGCONT) != 0 {
                bail!(
                    "SIGCONT agent-busd ({}): {}",
                    self.host,
                    std::io::Error::last_os_error()
                );
            }
            if libc::kill(self.pid as libc::pid_t, libc::SIGCONT) != 0 {
                bail!(
                    "SIGCONT agent bus run ({}): {}",
                    self.host,
                    std::io::Error::last_os_error()
                );
            }
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            // Ensure resumed if stopped in SIGSTOP mode before SIGTERM.
            // SAFETY: signaling our own scratch child & its busd subprocess.
            unsafe {
                let _ = libc::kill(self.busd_pid as libc::pid_t, libc::SIGCONT);
                let _ = libc::kill(child.id() as libc::pid_t, libc::SIGCONT);
                let _ = libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut exited = false;
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    exited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            if !exited {
                // SAFETY: killing unstopped scratch busd & child on teardown fallback.
                unsafe {
                    let _ = libc::kill(self.busd_pid as libc::pid_t, libc::SIGKILL);
                }
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        if let Some(t) = self.stdout_drain.take() {
            let _ = t.join();
        }
        if let Some(t) = self.stderr_drain.take() {
            let _ = t.join();
        }
    }
}

impl Drop for BusRunHost {
    fn drop(&mut self) {
        self.stop();
    }
}

fn parse_leaf_addr(ready_line: &str) -> anyhow::Result<Option<SocketAddr>> {
    let Some(rest) = ready_line.split(", peer links on ").nth(1) else {
        return Ok(None);
    };
    let addr_s = rest.split(';').next().unwrap_or("").trim();
    if addr_s.is_empty() {
        return Ok(None);
    }
    let addr: SocketAddr = addr_s
        .parse()
        .with_context(|| format!("parsing leaf_addr {addr_s:?} from {ready_line:?}"))?;
    Ok(Some(addr))
}

type AliveStateMap = HashMap<String, (bool, Instant, u64)>;

/// Event-driven `Alive` tracker attached to one host's local bus, recording exact
/// timestamps for `up: true` and `up: false` transitions per peer host.
pub struct AliveTracker {
    state: Arc<(Mutex<AliveStateMap>, Condvar)>,
    cancel: Option<CancelFn>,
    conn: Option<Conn>,
    thread: Option<JoinHandle<()>>,
}

impl AliveTracker {
    pub fn start(bus_dir: &Path, host: &str) -> anyhow::Result<Self> {
        let conn = agent_bus::connect_local(bus_dir, host)
            .with_context(|| format!("connecting AliveTracker to {host}"))?;
        let mut sub = conn.follow_alive(&subject_alive("*"))?;
        conn.flush()?;

        let state = Arc::new((Mutex::new(AliveStateMap::new()), Condvar::new()));
        let (ctx, cancel) = BusContext::with_cancel(&BusContext::background());
        let st_cl = Arc::clone(&state);

        let thread = std::thread::spawn(move || {
            while let Ok(msg) = sub.next_msg_ctx(&ctx) {
                let now = Instant::now();
                let peer = agent_bus::host_of_key(&msg.subject, "alive");
                if !peer.is_empty() {
                    let up = !msg.is_delete();
                    let (lock, cvar) = &*st_cl;
                    let mut map = lock.lock().unwrap();
                    let seq = map.get(peer).map_or(0, |v| v.2) + 1;
                    map.insert(peer.to_string(), (up, now, seq));
                    cvar.notify_all();
                }
            }
        });

        Ok(Self {
            state,
            cancel: Some(cancel),
            conn: Some(conn),
            thread: Some(thread),
        })
    }

    pub fn seq_of(&self, peer: &str) -> u64 {
        self.state.0.lock().unwrap().get(peer).map_or(0, |v| v.2)
    }

    pub fn wait_peer(
        &self,
        peer: &str,
        want_up: bool,
        after_seq: u64,
        timeout: Duration,
    ) -> anyhow::Result<Instant> {
        let (lock, cvar) = &*self.state;
        let deadline = Instant::now() + timeout;
        let mut guard = lock.lock().unwrap();
        loop {
            if let Some(&(up, ts, seq)) = guard.get(peer)
                && up == want_up
                && seq > after_seq
            {
                return Ok(ts);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("timed out waiting for Alive({peer}, up={want_up}, after_seq={after_seq})");
            }
            let (g, _) = cvar.wait_timeout(guard, rem).unwrap();
            guard = g;
        }
    }

    pub fn last_up_ts(&self, peer: &str) -> Option<Instant> {
        self.state
            .0
            .lock()
            .unwrap()
            .get(peer)
            .and_then(|&(up, ts, _)| up.then_some(ts))
    }

    pub fn conn(&self) -> Option<&Conn> {
        self.conn.as_ref()
    }
}

impl Drop for AliveTracker {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel();
        }
        if let Some(c) = self.conn.take() {
            c.close();
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Terminal specification inside a scratch host.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TermSpec {
    pub host: String,
    pub ns: String,
    pub id: String,
    /// `<name>@<host>` for registered agents, `<host>/<ns>/<id>` for plain shells.
    pub mux_id: String,
    pub agent_name: Option<String>,
    pub is_mouse: bool,
    pub verify_log: PathBuf,
}

impl TermSpec {
    /// Canonical `<host>/<ns>/<terminal>` remote id expected by `glyph3d-rs` `term-session`.
    pub fn canonical_id(&self) -> String {
        format!("{}/{}/{}", self.host, self.ns, self.id)
    }
}

/// One scratch host (1 hub or 1 leaf) with isolated termds, store, bus, and optional proxy.
pub struct ScratchHost {
    pub name: String,
    pub is_hub: bool,
    pub termd_dir: PathBuf,
    pub home_dir: PathBuf,
    pub cfg_path: PathBuf,
    pub db_path: PathBuf,
    pub termd_ag: ScratchTermd,
    pub termd_wall: ScratchTermd,
    pub bus: BusRunHost,
    pub alive: AliveTracker,
    pub proxy: Option<BounceProxy>,
    pub terminals: Vec<TermSpec>,
}

impl ScratchHost {
    pub fn dir_bus_log(&self) -> PathBuf {
        self.bus.mux_sock.parent().expect("bus dir").join("bus.log")
    }
}

/// Full 1-hub + N-leaf scratch cluster.
pub struct ScratchCluster {
    pub root: PathBuf,
    pub keep_root: bool,
    pub hosts: Vec<ScratchHost>,
    pub agent_bin: PathBuf,
    pub g3d_bin: PathBuf,
    pub g3d_termd_bin: PathBuf,
}

/// Cluster creation options.
pub struct ClusterConfig {
    pub root: PathBuf,
    pub leaves: usize,
    pub hub_serves: bool,
    pub terminals_per_host: usize,
    pub worker_interval_ms: u64,
    pub agent_bin: PathBuf,
    pub busd_bin: PathBuf,
    pub g3d_bin: PathBuf,
    pub g3d_termd_bin: PathBuf,
}

impl ScratchCluster {
    pub fn start(cfg: ClusterConfig) -> anyhow::Result<Self> {
        let root = cfg.root;
        std::fs::create_dir_all(&root)?;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
        let verify_dir = root.join("v");
        std::fs::create_dir_all(&verify_dir)?;

        let self_bin = pty_worker::current_binary()?;
        let total_hosts = 1 + cfg.leaves;
        let host_names: Vec<String> = (0..total_hosts)
            .map(|i| {
                if i == 0 {
                    "hub".to_string()
                } else {
                    format!("leaf-{i}")
                }
            })
            .collect();

        // Pre-create host dirs and generate bus identities so hub trusts every leaf up front.
        struct HostPrep {
            name: String,
            is_hub: bool,
            bus_dir: PathBuf,
            termd_dir: PathBuf,
            home_dir: PathBuf,
            cfg_path: PathBuf,
            db_path: PathBuf,
            id: agent_bus::Identity,
            termd_ag: ScratchTermd,
            termd_wall: ScratchTermd,
            terminals: Vec<TermSpec>,
        }

        let mut preps = Vec::with_capacity(total_hosts);
        let mut next_term_idx = 0usize;

        for (i, name) in host_names.iter().enumerate() {
            let dir = root.join(format!("h{i}"));
            let bus_dir = dir.join("bus");
            let termd_dir = dir.join("t");
            let home_dir = dir.join("h");
            let logs_dir = dir.join("logs");
            let state_dir = dir.join("state");
            for d in [&dir, &bus_dir, &termd_dir, &home_dir, &logs_dir, &state_dir] {
                std::fs::create_dir_all(d)?;
                std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700))?;
            }
            for sock_name in ["bus.sock", "mux.sock", "stream.sock"] {
                let p = bus_dir.join(sock_name);
                if p.as_os_str().len() > MAX_SOCKET_PATH {
                    bail!(
                        "socket path {} exceeds {MAX_SOCKET_PATH}-byte sun_path limit",
                        p.display()
                    );
                }
            }

            let db_path = dir.join("agents.db");
            let cfg_path = dir.join("cfg.json");
            let cfg_json = json!({
                "backend": "shell",
                "database_path": db_path.to_string_lossy(),
                "log_dir": logs_dir.to_string_lossy(),
                "state_dir": state_dir.to_string_lossy(),
                "host": name,
                "termd_namespace": NS_AGENTS,
                "session_prefix": "agent-",
            });
            std::fs::write(&cfg_path, cfg_json.to_string())?;

            let id = init_identity(&bus_dir, name)?;
            let termd_ag =
                ScratchTermd::start(&cfg.g3d_termd_bin, &termd_dir, NS_AGENTS, &home_dir)?;
            let termd_wall =
                ScratchTermd::start(&cfg.g3d_termd_bin, &termd_dir, NS_WALL, &home_dir)?;

            // Open host's scratch SQLite store and create mixed `ld-ag` + `ld-wall` terminals
            // on serving hosts (skipping hub when `hub_serves == false`).
            let store = Store::open(&db_path)?;
            let count_here = if i == 0 && !cfg.hub_serves {
                0
            } else {
                cfg.terminals_per_host
            };
            let n_ag = count_here / 2;
            let n_wall = count_here - n_ag;
            // Allocate 1 mouse probe on small (< 8/host) or 2 mouse probes on larger hosts (in ld-wall).
            let n_mouse = if n_wall >= 4 {
                2
            } else if n_wall >= 2 {
                1
            } else {
                0
            };
            let mut terminals = Vec::with_capacity(count_here);

            // Agents namespace terminals (registered in Store).
            {
                let mut client = termd_ag.dial("load-create")?;
                for a in 0..n_ag {
                    let ag_name = format!("ag{a}");
                    let term_id = format!("agent-{ag_name}");
                    let term_idx = next_term_idx;
                    next_term_idx += 1;
                    let verify_log = verify_dir.join(format!("{name}-{NS_AGENTS}-{term_id}.json"));
                    let argv = pty_worker::worker_argv(
                        &self_bin,
                        "steady",
                        term_idx,
                        &verify_log,
                        cfg.worker_interval_ms,
                    );
                    let _: g3d_wire::CreateReply = client.request(Op::Create(Create {
                        id: term_id.clone(),
                        argv: Some(argv),
                        cols: 120,
                        rows: 36,
                        cwd: Some(root.to_string_lossy().into_owned()),
                        if_exists: Some(IfExists::Error),
                        ..Default::default()
                    }))?;
                    store.create_agent(&Agent {
                        name: ag_name.clone(),
                        session_name: term_id.clone(),
                        backend: "shell".into(),
                        cwd: root.to_string_lossy().into_owned(),
                        ..Default::default()
                    })?;
                    terminals.push(TermSpec {
                        host: name.clone(),
                        ns: NS_AGENTS.into(),
                        id: term_id,
                        mux_id: format!("{ag_name}@{name}"),
                        agent_name: Some(ag_name),
                        is_mouse: false,
                        verify_log,
                    });
                }
            }

            // Plain wall namespace terminals (steady + mouse probes).
            {
                let mut client = termd_wall.dial("load-create")?;
                for w in 0..n_wall {
                    let is_mouse = w >= n_wall - n_mouse;
                    let term_id = if is_mouse {
                        format!("m{}", w - (n_wall - n_mouse))
                    } else {
                        format!("w{w}")
                    };
                    let term_idx = next_term_idx;
                    next_term_idx += 1;
                    let verify_log = verify_dir.join(format!("{name}-{NS_WALL}-{term_id}.json"));
                    let mode = if is_mouse { "mouse" } else { "steady" };
                    let argv = pty_worker::worker_argv(
                        &self_bin,
                        mode,
                        term_idx,
                        &verify_log,
                        cfg.worker_interval_ms,
                    );
                    let _: g3d_wire::CreateReply = client.request(Op::Create(Create {
                        id: term_id.clone(),
                        argv: Some(argv),
                        cols: 120,
                        rows: 36,
                        cwd: Some(root.to_string_lossy().into_owned()),
                        if_exists: Some(IfExists::Error),
                        ..Default::default()
                    }))?;
                    terminals.push(TermSpec {
                        host: name.clone(),
                        ns: NS_WALL.into(),
                        id: term_id.clone(),
                        mux_id: format!("{name}/{NS_WALL}/{term_id}"),
                        agent_name: None,
                        is_mouse,
                        verify_log,
                    });
                }
            }

            preps.push(HostPrep {
                name: name.clone(),
                is_hub: i == 0,
                bus_dir,
                termd_dir,
                home_dir,
                cfg_path,
                db_path,
                id,
                termd_ag,
                termd_wall,
                terminals,
            });
        }

        // Hub trusts all leaves before starting.
        let hub_bus_dir = preps[0].bus_dir.clone();
        for leaf in &preps[1..] {
            trust_peer(&hub_bus_dir, leaf.id.public_bundle(""))?;
        }
        let hub_id = preps[0].id.clone();

        // Start hub's `agent bus run --listen 127.0.0.1:0`.
        let mut hosts = Vec::with_capacity(total_hosts);
        let mut prep_iter = preps.into_iter();
        let hub_prep = prep_iter.next().expect("hub");
        let hub_bus = BusRunHost::spawn(
            &hub_prep.name,
            &cfg.agent_bin,
            &cfg.busd_bin,
            &cfg.g3d_bin,
            &cfg.g3d_termd_bin,
            &hub_prep.cfg_path,
            &hub_prep.bus_dir,
            &hub_prep.termd_dir,
            &hub_prep.home_dir,
            Some("127.0.0.1:0"),
        )?;
        let hub_addr = hub_bus
            .leaf_addr
            .ok_or_else(|| anyhow::anyhow!("hub did not report a peer listen address"))?;
        let hub_alive = AliveTracker::start(&hub_prep.bus_dir, &hub_prep.name)?;
        hosts.push(ScratchHost {
            name: hub_prep.name,
            is_hub: hub_prep.is_hub,
            termd_dir: hub_prep.termd_dir,
            home_dir: hub_prep.home_dir,
            cfg_path: hub_prep.cfg_path,
            db_path: hub_prep.db_path,
            termd_ag: hub_prep.termd_ag,
            termd_wall: hub_prep.termd_wall,
            bus: hub_bus,
            alive: hub_alive,
            proxy: None,
            terminals: hub_prep.terminals,
        });

        // Start one BounceProxy per leaf, trust hub via proxy URL, and start each leaf's `agent bus run`.
        for leaf in prep_iter {
            let proxy = BounceProxy::start(hub_addr)?;
            let proxy_url = format!("tls://{}", proxy.addr());
            trust_peer(&leaf.bus_dir, hub_id.public_bundle(&proxy_url))?;
            let bus = BusRunHost::spawn(
                &leaf.name,
                &cfg.agent_bin,
                &cfg.busd_bin,
                &cfg.g3d_bin,
                &cfg.g3d_termd_bin,
                &leaf.cfg_path,
                &leaf.bus_dir,
                &leaf.termd_dir,
                &leaf.home_dir,
                None,
            )?;
            let alive = AliveTracker::start(&leaf.bus_dir, &leaf.name)?;
            hosts.push(ScratchHost {
                name: leaf.name,
                is_hub: leaf.is_hub,
                termd_dir: leaf.termd_dir,
                home_dir: leaf.home_dir,
                cfg_path: leaf.cfg_path,
                db_path: leaf.db_path,
                termd_ag: leaf.termd_ag,
                termd_wall: leaf.termd_wall,
                bus,
                alive,
                proxy: Some(proxy),
                terminals: leaf.terminals,
            });
        }

        // Wait event-driven until every host sees every host `Alive { up: true }`.
        for h in &hosts {
            for peer in &host_names {
                if let Err(e) = h.alive.wait_peer(peer, true, 0, STARTUP_WAIT) {
                    let mut diag = String::new();
                    for dh in &hosts {
                        let log = dh.dir_bus_log();
                        let tail = std::fs::read_to_string(&log)
                            .unwrap_or_else(|err| format!("<unreadable {err}>"));
                        let lines: Vec<&str> = tail.lines().rev().take(12).collect();
                        diag.push_str(&format!("\n--- {} bus.log ---\n", dh.name));
                        for l in lines.into_iter().rev() {
                            diag.push_str(l);
                            diag.push('\n');
                        }
                    }
                    bail!("{e} (observer={}):{diag}", h.name);
                }
            }
        }

        Ok(Self {
            root,
            keep_root: false,
            hosts,
            agent_bin: cfg.agent_bin,
            g3d_bin: cfg.g3d_bin,
            g3d_termd_bin: cfg.g3d_termd_bin,
        })
    }

    pub fn host(&self, name: &str) -> &ScratchHost {
        self.hosts
            .iter()
            .find(|h| h.name == name)
            .unwrap_or_else(|| panic!("unknown host {name:?}"))
    }

    pub fn host_mut(&mut self, name: &str) -> &mut ScratchHost {
        self.hosts
            .iter_mut()
            .find(|h| h.name == name)
            .unwrap_or_else(|| panic!("unknown host {name:?}"))
    }

    pub fn tracked_procs(&self, extra: &[TrackedProc]) -> Vec<TrackedProc> {
        let mut out = Vec::with_capacity(self.hosts.len() * 6 + extra.len());
        for h in &self.hosts {
            out.push(TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_AGENTS}", h.name),
                pid: h.termd_ag.holder_pid,
            });
            out.push(TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_AGENTS}", h.name),
                pid: h.termd_ag.brain_pid,
            });
            out.push(TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_WALL}", h.name),
                pid: h.termd_wall.holder_pid,
            });
            out.push(TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_WALL}", h.name),
                pid: h.termd_wall.brain_pid,
            });
            out.push(TrackedProc {
                role: ProcRole::AgentBusd,
                name: h.name.clone(),
                pid: h.bus.busd_pid,
            });
            out.push(TrackedProc {
                role: ProcRole::AgentBusRun,
                name: h.name.clone(),
                pid: h.bus.pid,
            });
        }
        out.extend_from_slice(extra);
        out
    }

    /// Kills a terminal via `Op::Kill` and waits event-driven on `status_follow`
    /// until the terminal disappears from `Status.terminals`.
    pub fn kill_terminal_and_wait(
        &self,
        host_name: &str,
        ns: &str,
        term_id: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let h = self.host(host_name);
        let termd = if ns == NS_AGENTS {
            &h.termd_ag
        } else {
            &h.termd_wall
        };
        let mut follow = termd.dial("load-kill-follow")?;
        let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
            interval_ms: Some(1),
        }))?;
        let mut killer = termd.dial("load-killer")?;
        let _: serde_json::Value = killer.request(Op::Kill(Kill {
            id: term_id.to_string(),
            signal: Some("TERM".into()),
        }))?;
        drop(killer);
        wait_status_condition(&mut follow, timeout, |st| {
            !st.terminals.iter().any(|t| t.id == term_id)
        })?;
        Ok(())
    }

    /// Waits event-driven via `status_follow` until all `rmuxai-screen/*` and
    /// `rmuxai-input/*` subscribers have been reaped on every host/namespace.
    pub fn wait_all_remote_subscribers_reaped(&self, timeout: Duration) -> anyhow::Result<usize> {
        let mut remaining = 0usize;
        for h in &self.hosts {
            for termd in [&h.termd_ag, &h.termd_wall] {
                let mut follow = termd.dial("load-reap-follow")?;
                let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
                    interval_ms: Some(1),
                }))?;
                let st = wait_status_condition(&mut follow, timeout, |st| {
                    st.terminals.iter().all(|t| {
                        !t.subscribers.iter().any(|s| {
                            s.client.starts_with("rmuxai-screen/")
                                || s.client.starts_with("rmuxai-input/")
                        })
                    })
                });
                match st {
                    Ok(_) => {}
                    Err(_) => {
                        let cur = termd.status()?;
                        let n: usize = cur
                            .terminals
                            .iter()
                            .flat_map(|t| t.subscribers.iter())
                            .filter(|s| {
                                s.client.starts_with("rmuxai-screen/")
                                    || s.client.starts_with("rmuxai-input/")
                            })
                            .count();
                        remaining += n;
                    }
                }
            }
        }
        Ok(remaining)
    }

    /// Waits event-driven for `GoneWatcher` to record an ended agent in the host's
    /// SQLite store (using `agent_bus` local status event subscription), returning
    /// the exact recorded `reported_at` epoch milliseconds.
    pub fn wait_agent_recorded_ended(
        &self,
        host_name: &str,
        agent_name: &str,
        timeout: Duration,
    ) -> anyhow::Result<u64> {
        let h = self.host(host_name);
        let store = Store::open(&h.db_path)?;
        let deadline = Instant::now() + timeout;
        // Subscribe to local status events so we wake immediately when GoneWatcher writes ENDED.
        let mut sub = h
            .alive
            .conn()
            .expect("alive conn")
            .subscribe(&agent_bus::subject_all_status(host_name))?;
        loop {
            if let Ok(Some(st)) = store.get_state(agent_name, "_status")
                && st.value == "ended"
                && !st.updated_at.0.timestamp_millis().is_negative()
            {
                let ms = u64::try_from(st.updated_at.0.timestamp_millis()).unwrap_or(0);
                if ms > 0 {
                    return Ok(ms);
                }
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("timed out waiting for GoneWatcher to record {agent_name}@{host_name} ended");
            }
            let _ = sub.next_msg(rem.min(Duration::from_millis(250)));
        }
    }
}

impl Drop for ScratchCluster {
    fn drop(&mut self) {
        // Drop alive trackers first, then stop bus runs, then stop termds, then proxies.
        for h in &mut self.hosts {
            h.bus.stop();
        }
        for h in &mut self.hosts {
            h.termd_ag.stop();
            h.termd_wall.stop();
        }
        self.hosts.clear();
        if !self.keep_root {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

/// Event-driven wait on a `status_follow` connection until `pred(Status)` is true.
pub fn wait_status_condition(
    conn: &mut g3d::Client,
    timeout: Duration,
    pred: impl Fn(&Status) -> bool,
) -> anyhow::Result<Status> {
    for f in conn.take_backlog() {
        if f.ty == ty::EVENT
            && let Ok(Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return Ok(*st);
        }
    }
    let deadline = Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            bail!("status_follow condition never met within {:?}", timeout);
        }
        conn.set_read_timeout(Some(rem))?;
        let f = conn.read_frame()?;
        if f.ty == ty::EVENT
            && let Ok(Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return Ok(*st);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_leaf_addr_extracts_hub_address() {
        let line = "agent bus for \"hub\": clients on unixsock-stream//tmp/b/bus.sock, peer links on 127.0.0.1:41234; trusted peers: leaf-1\n";
        assert_eq!(
            parse_leaf_addr(line).unwrap(),
            Some("127.0.0.1:41234".parse().unwrap())
        );
        let leaf_line = "agent bus for \"leaf-1\": clients on unixsock-stream//tmp/b/bus.sock; trusted peers: hub\n";
        assert_eq!(parse_leaf_addr(leaf_line).unwrap(), None);
    }
}
