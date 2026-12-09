//! Direct `bus/stream.sock` + `g3d-termd` 1.10 viewer (`--transport stream`).
//!
//! Each viewer process runs for one host, keeps one `watch_links` subscription on
//! `<host>/bus/stream.sock`, and multiplexes all terminals of each remote `(target_host, ns)`
//! over a single dialed stream speaking `g3d-termd` protocol 1.10 (`HELLO [1, 10]`,
//! `subscribe { state_events: true }`, `EVENT state` ordering validation, zero timers).

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use g3d_wire::frame::{self, FrameDecoder, ty};
use g3d_wire::{
    Event, Flow, Hello, Mode, Op, Request, Role, StateEvent, Subscribe, SubscribeReply, Welcome,
    WireError,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::topology::set_pdeathsig_on_child;
use crate::vt::VtValidator;

const MAX_HEADER_LINE: usize = 4096;
const MAX_WATCH_LINE: usize = 16 * 1024;
const QUIET_TAIL_MAX: usize = 256;

/// Kernel-wide monotonic timestamp in nanoseconds (`CLOCK_MONOTONIC`), directly
/// comparable across processes on the same host.
pub fn monotonic_ns() -> u64 {
    // SAFETY: standard POSIX clock_gettime(CLOCK_MONOTONIC).
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts) };
    if rc != 0 {
        return 0;
    }
    let secs = u64::try_from(ts.tv_sec).unwrap_or(0);
    let nsecs = u64::try_from(ts.tv_nsec).unwrap_or(0);
    secs.saturating_mul(1_000_000_000).saturating_add(nsecs)
}

/// Computes `later - earlier` in milliseconds, clamped at `0.0`.
pub fn delta_ms(earlier_ns: u64, later_ns: u64) -> f64 {
    later_ns.saturating_sub(earlier_ns) as f64 / 1_000_000.0
}

// ============================================================================
// Protocol 1.10 `EVENT state` ordering validator (pure, unit-tested)
// ============================================================================

/// Validates Protocol 1.10 `EVENT state` monotonicity, apply-only-if-newer,
/// `EVENT state`-before-`REPAINT`/`OUTPUT`, and absence of legacy events on a
/// `state_events: true` handle.
#[derive(Clone, Debug, Default)]
pub struct StateOrderChecker {
    pub applied_instance: Option<String>,
    pub applied_gen: u64,
    pub applied_ver: u64,
    pub applied_state: Option<StateEvent>,

    conn_instance: Option<String>,
    conn_gen: u64,
    conn_saw_state: bool,
    conn_last_ver: u64,
    conn_saw_repaint: bool,

    pub state_events_checked: u64,
    pub state_events_applied: u64,
    pub order_violations: u64,
    pub legacy_events_seen: u64,
    pub first_error: Option<String>,
}

impl StateOrderChecker {
    pub fn new() -> Self {
        Self::default()
    }

    fn record_violation(&mut self, msg: impl Into<String>) {
        self.order_violations += 1;
        if self.first_error.is_none() {
            self.first_error = Some(msg.into());
        }
    }

    /// Resets per-connection tracking when a new stream handshake (`WELCOME`) completes.
    pub fn on_new_connection(&mut self, instance: &str, generation: u64) {
        self.conn_instance = Some(instance.to_string());
        self.conn_gen = generation;
        self.conn_saw_state = false;
        self.conn_last_ver = 0;
        self.conn_saw_repaint = false;
    }

    /// Validates an `EVENT state` frame and applies it only if newer. Returns `true` if applied.
    pub fn on_state(&mut self, st: &StateEvent) -> bool {
        self.state_events_checked += 1;

        if st.ver == 0 {
            self.record_violation("EVENT state had ver=0 (expected >= 1)");
            return false;
        }
        if self.conn_gen != 0 && st.generation != self.conn_gen {
            self.record_violation(format!(
                "EVENT state generation {} != WELCOME generation {}",
                st.generation, self.conn_gen
            ));
        }

        if self.conn_saw_state {
            if st.ver <= self.conn_last_ver {
                self.record_violation(format!(
                    "non-monotonic EVENT state ver={} after ver={} on same connection (gen={})",
                    st.ver, self.conn_last_ver, st.generation
                ));
                return false;
            }
        } else if let Some(ref app_inst) = self.applied_instance
            && self.conn_instance.as_deref() == Some(app_inst.as_str())
        {
            if st.generation < self.applied_gen {
                self.record_violation(format!(
                    "EVENT state generation regressed from {} to {} on same instance",
                    self.applied_gen, st.generation
                ));
                return false;
            }
            if st.generation == self.applied_gen && st.ver < self.applied_ver {
                self.record_violation(format!(
                    "EVENT state ver regressed from {} to {} across reconnect on same gen={}",
                    self.applied_ver, st.ver, st.generation
                ));
                return false;
            }
        }

        self.conn_saw_state = true;
        self.conn_last_ver = st.ver;

        // Apply only if strictly newer (different instance, or (gen, ver) > applied).
        let is_newer = match (&self.applied_instance, &self.conn_instance) {
            (Some(a), Some(c)) if a == c => {
                (st.generation, st.ver) > (self.applied_gen, self.applied_ver)
            }
            _ => true,
        };
        if is_newer {
            self.applied_instance = self.conn_instance.clone();
            self.applied_gen = st.generation;
            self.applied_ver = st.ver;
            self.applied_state = Some(st.clone());
            self.state_events_applied += 1;
            true
        } else {
            false
        }
    }

    /// Validates that `REPAINT` never arrives before `EVENT state` on this connection.
    pub fn on_repaint(&mut self) {
        if !self.conn_saw_state {
            self.record_violation("REPAINT arrived before initial EVENT state on connection");
        }
        self.conn_saw_repaint = true;
    }

    /// Validates that `OUTPUT` never arrives before `EVENT state` and initial `REPAINT`.
    pub fn on_output(&mut self) {
        if !self.conn_saw_state {
            self.record_violation("OUTPUT arrived before initial EVENT state on connection");
        } else if !self.conn_saw_repaint {
            self.record_violation("OUTPUT arrived before initial REPAINT on connection");
        }
    }

    /// Records a defect if a legacy event replaced by `state_events: true` arrives.
    pub fn on_legacy_event(&mut self, name: &str) {
        self.legacy_events_seen += 1;
        self.record_violation(format!(
            "legacy EVENT {name} received on state_events:true handle"
        ));
    }

    /// Validates final `ver` on `EVENT exit` / `EVENT closed` when present.
    pub fn on_terminal_lifecycle(&mut self, name: &str, ver: Option<u64>) {
        if let Some(v) = ver
            && self.conn_saw_state
            && v < self.conn_last_ver
        {
            self.record_violation(format!(
                "EVENT {name} ver={v} regressed behind last EVENT state ver={}",
                self.conn_last_ver
            ));
        }
    }
}

// ============================================================================
// `stream.sock` helpers (`dial`, `probe`, `watch_links`)
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DialError {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for DialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dial error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for DialError {}

/// Reads a single `\n`-terminated line directly from a stream byte-by-byte so zero
/// subsequent raw stream bytes are consumed into a `BufReader` buffer.
pub fn read_line_unbuffered(r: &mut impl Read, max_len: usize) -> anyhow::Result<String> {
    let mut buf = Vec::with_capacity(128);
    let mut b = [0u8; 1];
    loop {
        match r.read(&mut b) {
            Ok(0) => bail!("EOF before newline on stream.sock header"),
            Ok(_) => {
                if b[0] == b'\n' {
                    break;
                }
                if buf.len() >= max_len {
                    bail!("stream.sock header line exceeded {max_len} bytes");
                }
                buf.push(b[0]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    String::from_utf8(buf).context("non-UTF-8 reply line on stream.sock")
}

/// Dials `termd/<ns>` on `target_host` through `<host>/bus/stream.sock`.
pub fn dial_termd_stream(
    stream_sock: &Path,
    target_host: &str,
    ns: &str,
) -> Result<UnixStream, DialError> {
    let mut sock = UnixStream::connect(stream_sock).map_err(|e| DialError {
        code: "connect_error".into(),
        message: format!("connect {}: {e}", stream_sock.display()),
    })?;
    let req = serde_json::json!({
        "op": "dial",
        "host": target_host,
        "service": format!("termd/{ns}"),
    });
    let mut line = req.to_string();
    line.push('\n');
    sock.write_all(line.as_bytes()).map_err(|e| DialError {
        code: "write_error".into(),
        message: format!("write dial header: {e}"),
    })?;
    let reply_line = read_line_unbuffered(&mut sock, MAX_HEADER_LINE).map_err(|e| DialError {
        code: "read_error".into(),
        message: format!("{e:#}"),
    })?;
    let val: Value = serde_json::from_str(&reply_line).map_err(|e| DialError {
        code: "bad_reply".into(),
        message: format!("invalid JSON dial reply {reply_line:?}: {e}"),
    })?;
    if val["ok"] == true {
        Ok(sock)
    } else {
        Err(DialError {
            code: val["code"].as_str().unwrap_or("unknown").to_string(),
            message: val["message"].as_str().unwrap_or(&reply_line).to_string(),
        })
    }
}

/// Sends `{"op":"probe","reason":...}\n` to `<host>/bus/stream.sock` and waits for `{"ok":true}\n`.
pub fn send_stream_probe(stream_sock: &Path, reason: &str) -> anyhow::Result<()> {
    let mut sock = UnixStream::connect(stream_sock)
        .with_context(|| format!("connecting {} for probe", stream_sock.display()))?;
    let line = format!("{}\n", serde_json::json!({"op": "probe", "reason": reason}));
    sock.write_all(line.as_bytes())?;
    let reply = read_line_unbuffered(&mut sock, MAX_HEADER_LINE)?;
    let val: Value = serde_json::from_str(&reply)?;
    if val["ok"] != true {
        bail!("stream.sock probe({reason}) failed: {reply}");
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct HostLinkEntry {
    pub up: bool,
    pub ver: u64,
    pub last_reason: Option<String>,
    pub last_up_ns: Option<u64>,
    pub last_down_ns: Option<u64>,
}

#[derive(Default)]
struct WatchLinksState {
    bus_up: bool,
    links: HashMap<String, HostLinkEntry>,
    history: Vec<String>,
    closed: bool,
    defects: Vec<String>,
}

/// Event-driven `watch_links` subscriber on `<host>/bus/stream.sock`.
pub struct WatchLinksClient {
    shared: Arc<(Mutex<WatchLinksState>, Condvar)>,
    sock_for_close: Mutex<Option<UnixStream>>,
    thread: Option<JoinHandle<()>>,
}

impl WatchLinksClient {
    pub fn start(own_host: &str, stream_sock: &Path) -> anyhow::Result<Self> {
        let mut sock = UnixStream::connect(stream_sock)
            .with_context(|| format!("connecting {} for watch_links", stream_sock.display()))?;
        sock.write_all(b"{\"op\":\"watch_links\"}\n")?;
        let close_dup = sock.try_clone()?;

        let shared = Arc::new((Mutex::new(WatchLinksState::default()), Condvar::new()));
        let sh = Arc::clone(&shared);
        let own = own_host.to_string();

        let thread = std::thread::Builder::new()
            .name(format!("watch-links-{own_host}"))
            .spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut line = String::new();
                loop {
                    line.clear();
                    match read_bounded_line(&mut reader, &mut line, MAX_WATCH_LINE) {
                        Ok(0) => break,
                        Ok(_) => {
                            let now = monotonic_ns();
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                                let (lock, cvar) = &*sh;
                                let mut g = lock.lock().unwrap();
                                g.defects.push(format!("malformed watch_links JSON: {trimmed:?}"));
                                cvar.notify_all();
                                continue;
                            };
                            let (lock, cvar) = &*sh;
                            let mut g = lock.lock().unwrap();
                            match val["ev"].as_str() {
                                Some("bus") => {
                                    g.bus_up = val["up"].as_bool().unwrap_or(false);
                                    if g.history.len() >= 64 {
                                        g.history.remove(0);
                                    }
                                    g.history.push(trimmed.to_string());
                                }
                                Some("link") => {
                                    if g.history.len() >= 64 {
                                        g.history.remove(0);
                                    }
                                    g.history.push(trimmed.to_string());
                                    let host = val["host"].as_str().unwrap_or("").to_string();
                                    let up = val["up"].as_bool().unwrap_or(false);
                                    let ver = val["ver"].as_u64().unwrap_or(0);
                                    let reason = val["reason"].as_str().map(ToString::to_string);
                                    if host == own {
                                        g.defects.push(format!(
                                            "watch_links reported own host {own:?}: {trimmed}"
                                        ));
                                    }
                                    let prev_ver = g.links.get(&host).map_or(0, |e| e.ver);
                                    if prev_ver > 0 && ver <= prev_ver {
                                        g.defects.push(format!(
                                            "watch_links non-monotonic ver for {host}: got {ver} after {prev_ver}"
                                        ));
                                    }
                                    let entry = g.links.entry(host.clone()).or_default();
                                    entry.up = up;
                                    entry.ver = ver;
                                    entry.last_reason = reason;
                                    if up {
                                        entry.last_up_ns = Some(now);
                                    } else {
                                        entry.last_down_ns = Some(now);
                                    }
                                }
                                _ => {}
                            }
                            cvar.notify_all();
                        }
                        Err(_) => break,
                    }
                }
                let (lock, cvar) = &*sh;
                let mut g = lock.lock().unwrap();
                g.closed = true;
                cvar.notify_all();
            })?;

        Ok(Self {
            shared,
            sock_for_close: Mutex::new(Some(close_dup)),
            thread: Some(thread),
        })
    }

    pub fn current(&self, host: &str) -> HostLinkEntry {
        self.shared
            .0
            .lock()
            .unwrap()
            .links
            .get(host)
            .cloned()
            .unwrap_or_default()
    }

    pub fn defects(&self) -> Vec<String> {
        self.shared.0.lock().unwrap().defects.clone()
    }

    pub fn debug_summary(&self, host: &str) -> String {
        let g = self.shared.0.lock().unwrap();
        let entry = g.links.get(host);
        let relevant: Vec<&String> = g
            .history
            .iter()
            .filter(|h| h.contains(host) || h.contains("\"bus\""))
            .collect();
        format!(
            "bus_up={} closed={} entry={entry:?} recent={relevant:?}",
            g.bus_up, g.closed
        )
    }

    /// Blocks event-driven (zero timers) until `host` is `up == true` with `ver > after_ver`
    /// or `shutdown` is signaled. Returns `None` on shutdown/watch_links close.
    pub fn wait_up_after(
        &self,
        host: &str,
        after_ver: u64,
        shutdown: &AtomicBool,
    ) -> Option<HostLinkEntry> {
        let (lock, cvar) = &*self.shared;
        let mut g = lock.lock().unwrap();
        loop {
            if shutdown.load(Ordering::SeqCst) || g.closed {
                return None;
            }
            if let Some(entry) = g.links.get(host)
                && entry.up
                && entry.ver > after_ver
            {
                return Some(entry.clone());
            }
            g = cvar.wait(g).unwrap();
        }
    }

    /// Blocks event-driven until `host` reports `up == false` with `ver >= min_ver`.
    pub fn wait_down(&self, host: &str, min_ver: u64, timeout: Duration) -> anyhow::Result<u64> {
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut g = lock.lock().unwrap();
        loop {
            if let Some(entry) = g.links.get(host)
                && !entry.up
                && entry.ver >= min_ver
            {
                return Ok(entry.ver);
            }
            if g.closed {
                bail!("watch_links closed while waiting for {host} down");
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("timed out waiting for watch_links {host} down (min_ver={min_ver})");
            }
            let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
            g = ng;
        }
    }

    /// Blocks event-driven until `host` transitions `up: false` (at `ver >= after_ver`)
    /// AND THEN `up: true` (at `ver > down_ver`), or `shutdown` is set.
    /// Guarantees we never redial on EOF alone before seeing the link bounce.
    pub fn wait_down_then_up(
        &self,
        host: &str,
        after_ver: u64,
        shutdown: &AtomicBool,
    ) -> Option<HostLinkEntry> {
        let (lock, cvar) = &*self.shared;
        let mut g = lock.lock().unwrap();
        // Phase 1: wait for up == false (or if already past a down+up with ver >= after_ver + 2, accept).
        let down_ver = loop {
            if shutdown.load(Ordering::SeqCst) || g.closed {
                return None;
            }
            if let Some(entry) = g.links.get(host) {
                if !entry.up && entry.ver > after_ver {
                    break entry.ver;
                }
                // Edge case: if down+up both happened before this thread entered wait,
                // ver incremented twice (down = after_ver+1, up = after_ver+2).
                if entry.up && entry.ver >= after_ver.saturating_add(2) {
                    return Some(entry.clone());
                }
            }
            g = cvar.wait(g).unwrap();
        };
        loop {
            if shutdown.load(Ordering::SeqCst) || g.closed {
                return None;
            }
            if let Some(entry) = g.links.get(host)
                && entry.up
                && entry.ver > down_ver
            {
                return Some(entry.clone());
            }
            g = cvar.wait(g).unwrap();
        }
    }

    pub fn wake_all(&self) {
        let (lock, cvar) = &*self.shared;
        let _g = lock.lock().unwrap();
        cvar.notify_all();
    }

    pub fn stop(&mut self) {
        if let Some(sock) = self.sock_for_close.lock().unwrap().take() {
            let _ = sock.shutdown(Shutdown::Both);
        }
        self.wake_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for WatchLinksClient {
    fn drop(&mut self) {
        self.stop();
    }
}

fn read_bounded_line(
    r: &mut impl BufRead,
    out: &mut String,
    max_bytes: usize,
) -> std::io::Result<usize> {
    let mut total = 0usize;
    loop {
        let avail = r.fill_buf()?;
        if avail.is_empty() {
            return Ok(total);
        }
        let newline_pos = avail.iter().position(|&b| b == b'\n');
        let take = match newline_pos {
            Some(pos) => pos + 1,
            None => avail.len(),
        };
        if total + take > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("watch_links line exceeded {max_bytes} bytes"),
            ));
        }
        let chunk = &avail[..take];
        out.push_str(&String::from_utf8_lossy(chunk));
        r.consume(take);
        total += take;
        if newline_pos.is_some() {
            return Ok(total);
        }
    }
}

// ============================================================================
// Per-(target_host, ns) multiplexed 1.10 stream worker
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TermTargetSpec {
    pub id: String,
    pub role: String,
    pub is_mouse: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NamespaceTargetSpec {
    pub host: String,
    pub ns: String,
    pub terms: Vec<TermTargetSpec>,
}

/// Per-handle timestamps measured during the proxy sever storm recovery.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StormHandleSample {
    pub handle_key: String,
    pub target_host: String,
    pub ns: String,
    pub term_id: String,
    pub t_watch_up_ns: u64,
    pub t_dial_ok_ns: u64,
    pub t_welcome_ns: u64,
    pub t_state_ns: u64,
    pub t_repaint_ns: u64,
}

/// Per-handle timestamps measured during the live `g3d upgrade` phase.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpgradeHandleSample {
    pub handle_key: String,
    pub target_host: String,
    pub ns: String,
    pub term_id: String,
    pub saw_error_restart: bool,
    pub redial_via_watch_links: bool,
    pub old_generation: u64,
    pub new_generation: u64,
    pub t_error_restart_ns: u64,
    pub t_eof_ns: u64,
    pub t_dial_ok_ns: u64,
    pub t_welcome_ns: u64,
    pub t_state_ns: u64,
    pub t_repaint_ns: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ViewerStatsSummary {
    pub viewer_host: String,
    pub streams_opened: usize,
    pub handles_subscribed: usize,
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub state_events_checked: u64,
    pub state_events_applied: u64,
    pub order_violations: u64,
    pub legacy_events_seen: u64,
    pub frames_while_down: u64,
    pub cap_hits: Vec<String>,
    pub defects: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamPhase {
    Connecting,
    Live,
    Down,
    Stopped,
}

struct TermState {
    spec: TermTargetSpec,
    vt: VtValidator,
    order: StateOrderChecker,
    last_created_at: Option<u64>,
    quiet_ok: bool,
    quiet_tail: String,
    // Per-connection timing
    conn_first_state_ns: Option<u64>,
    conn_first_repaint_ns: Option<u64>,
}

impl TermState {
    fn new(spec: TermTargetSpec) -> Self {
        Self {
            spec,
            vt: VtValidator::new(),
            order: StateOrderChecker::new(),
            last_created_at: None,
            quiet_ok: false,
            quiet_tail: String::new(),
            conn_first_state_ns: None,
            conn_first_repaint_ns: None,
        }
    }

    fn note_output_for_quiet(&mut self, bytes: &[u8]) {
        if self.quiet_ok {
            return;
        }
        let s = String::from_utf8_lossy(bytes);
        self.quiet_tail.push_str(&s);
        if self.quiet_tail.contains("QUIET_OK") {
            self.quiet_ok = true;
            self.quiet_tail.clear();
            return;
        }
        if self.quiet_tail.len() > QUIET_TAIL_MAX {
            let cut = self.quiet_tail.len() - QUIET_TAIL_MAX;
            let boundary = self
                .quiet_tail
                .char_indices()
                .find(|&(i, _)| i >= cut)
                .map_or(0, |(i, _)| i);
            self.quiet_tail.drain(..boundary);
        }
    }
}

#[derive(Clone, Debug)]
struct UpgradeArm {
    old_gen: u64,
    want_gen: u64,
    saw_error_restart: bool,
    t_error_restart_ns: u64,
    t_eof_ns: u64,
    redial_via_watch_links: bool,
    samples: Vec<UpgradeHandleSample>,
    completed: bool,
}

struct NamespaceShared {
    phase: StreamPhase,
    connect_epoch: u64,
    instance: Option<String>,
    generation: u64,
    terms: Vec<TermState>,
    frames_while_down: u64,
    storm_armed: bool,
    storm_samples: Vec<StormHandleSample>,
    storm_completed: bool,
    upgrade_arm: Option<UpgradeArm>,
    cap_hits: Vec<String>,
    defects: Vec<String>,
    fatal_error: Option<String>,
    last_note: String,
}

struct NamespaceWorker {
    target_host: String,
    ns: String,
    shared: Arc<(Mutex<NamespaceShared>, Condvar)>,
    active_sock: Arc<Mutex<Option<UnixStream>>>,
    thread: Option<JoinHandle<()>>,
}

impl NamespaceWorker {
    fn start(
        viewer_host: String,
        stream_sock: PathBuf,
        spec: NamespaceTargetSpec,
        watch: Arc<WatchLinksClient>,
        shutdown: Arc<AtomicBool>,
    ) -> anyhow::Result<Self> {
        let target_host = spec.host.clone();
        let ns = spec.ns.clone();
        let terms: Vec<TermState> = spec.terms.into_iter().map(TermState::new).collect();
        let shared = Arc::new((
            Mutex::new(NamespaceShared {
                phase: StreamPhase::Connecting,
                connect_epoch: 0,
                instance: None,
                generation: 0,
                terms,
                frames_while_down: 0,
                storm_armed: false,
                storm_samples: Vec::new(),
                storm_completed: false,
                upgrade_arm: None,
                cap_hits: Vec::new(),
                defects: Vec::new(),
                fatal_error: None,
                last_note: String::new(),
            }),
            Condvar::new(),
        ));
        let active_sock = Arc::new(Mutex::new(None));

        let sh = Arc::clone(&shared);
        let asock = Arc::clone(&active_sock);
        let th_host = target_host.clone();
        let th_ns = ns.clone();
        let thread = std::thread::Builder::new()
            .name(format!("ns-{viewer_host}-{target_host}-{ns}"))
            .spawn(move || {
                run_namespace_loop(
                    &viewer_host,
                    &stream_sock,
                    &th_host,
                    &th_ns,
                    watch,
                    shutdown,
                    sh,
                    asock,
                );
            })?;

        Ok(Self {
            target_host,
            ns,
            shared,
            active_sock,
            thread: Some(thread),
        })
    }

    fn shutdown_socket(&self) {
        if let Some(s) = self.active_sock.lock().unwrap().take() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn join(&mut self) {
        self.shutdown_socket();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_namespace_loop(
    viewer_host: &str,
    stream_sock: &Path,
    target_host: &str,
    ns: &str,
    watch: Arc<WatchLinksClient>,
    shutdown: Arc<AtomicBool>,
    shared: Arc<(Mutex<NamespaceShared>, Condvar)>,
    active_sock: Arc<Mutex<Option<UnixStream>>>,
) {
    let mut after_ver = 0u64;
    let mut next_is_immediate_restart = false;
    let mut pending_restart_redial_via_wl = false;

    loop {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        // 1. Wait for `watch_links` `up` event (zero timers!).
        let link_entry = if next_is_immediate_restart {
            next_is_immediate_restart = false;
            let cur = watch.current(target_host);
            if cur.up {
                pending_restart_redial_via_wl = true;
                cur
            } else {
                // Link dropped concurrently with `ERROR restart`: wait for next `up`.
                let Some(up) = watch.wait_up_after(target_host, cur.ver, &shutdown) else {
                    break;
                };
                pending_restart_redial_via_wl = true;
                up
            }
        } else {
            let Some(up) = watch.wait_up_after(target_host, after_ver, &shutdown) else {
                break;
            };
            up
        };
        let t_watch_up_ns = link_entry.last_up_ns.unwrap_or_else(monotonic_ns);
        let link_ver_at_dial = link_entry.ver;

        // 2. Dial `termd/<ns>` on `stream.sock`.
        let sock = match dial_termd_stream(stream_sock, target_host, ns) {
            Ok(s) => s,
            Err(e) => {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                if e.code == "too_many" {
                    let (lock, cvar) = &*shared;
                    let mut g = lock.lock().unwrap();
                    g.cap_hits.push(format!(
                        "{viewer_host}->{target_host}/{ns}: dial refused with too_many: {}",
                        e.message
                    ));
                    g.fatal_error = Some(format!("cap hit (too_many): {}", e.message));
                    g.phase = StreamPhase::Stopped;
                    cvar.notify_all();
                    return;
                }
                if matches!(e.code.as_str(), "host_offline" | "not_ready") {
                    // Link dropped between watch_links up and dial; wait strictly for next `up`.
                    shared.0.lock().unwrap().last_note = format!(
                        "dial returned {} ({}) at link_ver={link_ver_at_dial}; waiting for ver > {link_ver_at_dial}",
                        e.code, e.message
                    );
                    after_ver = link_ver_at_dial;
                    continue;
                }
                // `timeout` or unexpected error: never auto-redial on timeout!
                let (lock, cvar) = &*shared;
                let mut g = lock.lock().unwrap();
                let msg = format!(
                    "{viewer_host}->{target_host}/{ns}: dial failed ({}): {}",
                    e.code, e.message
                );
                g.defects.push(msg.clone());
                g.fatal_error = Some(msg);
                g.phase = StreamPhase::Stopped;
                cvar.notify_all();
                return;
            }
        };
        let t_dial_ok_ns = monotonic_ns();

        // Store a dup so shutdown() can unblock a blocking read immediately.
        if let Ok(dup) = sock.try_clone() {
            *active_sock.lock().unwrap() = Some(dup);
        }

        // 3. Handshake HELLO [1, 10] -> WELCOME and pipeline all term subscribes.
        let mut sock = sock;
        let hello = Hello {
            proto: [1, 10],
            client: format!("load-stream/{viewer_host}"),
        };
        let hello_frame = frame::encode_json(ty::HELLO, 0, &hello);
        if let Err(e) = sock.write_all(&hello_frame) {
            record_conn_io_drop(&shared, &active_sock, &shutdown, target_host, ns, &e);
            let Some(up) = watch.wait_down_then_up(target_host, link_ver_at_dial, &shutdown) else {
                break;
            };
            after_ver = up.ver.saturating_sub(1);
            continue;
        }

        let mut decoder = FrameDecoder::default();
        let mut rbuf = [0u8; 32 * 1024];
        let mut welcome: Option<Welcome> = None;
        let mut t_welcome_ns = 0u64;
        let mut saw_error_restart = false;
        let mut t_error_restart_ns = 0u64;
        let mut req_to_term: HashMap<u64, usize> = HashMap::new();
        let mut handle_to_term: HashMap<u32, usize> = HashMap::new();
        let mut next_req = 1u64;

        // Inner read loop for this dialed stream.
        let mut read_eof = false;
        while !read_eof {
            if shutdown.load(Ordering::SeqCst) {
                break;
            }
            let n = match sock.read(&mut rbuf) {
                Ok(0) => {
                    read_eof = true;
                    0
                }
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    read_eof = true;
                    0
                }
            };
            if n > 0 {
                decoder.feed(&rbuf[..n]);
            }
            loop {
                match decoder.next_frame() {
                    Ok(Some(f)) => {
                        let now = monotonic_ns();
                        if welcome.is_none() {
                            if f.ty == ty::WELCOME {
                                match serde_json::from_slice::<Welcome>(&f.payload) {
                                    Ok(w) => {
                                        t_welcome_ns = now;
                                        let inst = w.instance.clone().unwrap_or_default();
                                        let generation = w.generation.unwrap_or(0);
                                        let mut proto_defects = Vec::new();
                                        if w.proto < [1, 10] {
                                            proto_defects.push(format!(
                                                "{viewer_host}->{target_host}/{ns}: WELCOME proto {:?} < [1, 10]",
                                                w.proto
                                            ));
                                        }
                                        for req_feat in ["state_table", "suspend"] {
                                            if !w.features.iter().any(|x| x == req_feat) {
                                                proto_defects.push(format!(
                                                    "{viewer_host}->{target_host}/{ns}: WELCOME missing feature {req_feat:?}"
                                                ));
                                            }
                                        }
                                        if inst.is_empty() || generation == 0 {
                                            proto_defects.push(format!(
                                                "{viewer_host}->{target_host}/{ns}: WELCOME missing instance/generation"
                                            ));
                                        }

                                        // Prepare pipelined subscribes for all terminals in this ns.
                                        let mut sub_bytes = Vec::new();
                                        {
                                            let (lock, _) = &*shared;
                                            let mut g = lock.lock().unwrap();
                                            g.defects.extend(proto_defects);
                                            g.instance = Some(inst.clone());
                                            g.generation = generation;
                                            g.connect_epoch += 1;
                                            g.phase = StreamPhase::Live;
                                            if let Some(ref mut ua) = g.upgrade_arm
                                                && generation >= ua.want_gen
                                            {
                                                ua.redial_via_watch_links =
                                                    pending_restart_redial_via_wl;
                                            }
                                            for (ti, t) in g.terms.iter_mut().enumerate() {
                                                t.order.on_new_connection(&inst, generation);
                                                t.conn_first_state_ns = None;
                                                t.conn_first_repaint_ns = None;
                                                let req_id = next_req;
                                                next_req += 1;
                                                req_to_term.insert(req_id, ti);
                                                let role = match t.spec.role.as_str() {
                                                    "watch" => Role::Watch,
                                                    "own" => Role::Own,
                                                    _ => Role::Attach,
                                                };
                                                let op = Op::Subscribe(Subscribe {
                                                    id: t.spec.id.clone(),
                                                    mode: Mode::Raw,
                                                    role,
                                                    history_rows: Some(100),
                                                    flow: Some(Flow::Lossy),
                                                    cols: None,
                                                    rows: None,
                                                    if_vacant: None,
                                                    transient: None,
                                                    lease: None,
                                                    viewport: None,
                                                    state_events: Some(true),
                                                    suspended: None,
                                                    last_created_at: t.last_created_at,
                                                });
                                                let req = Request { req: req_id, op };
                                                let enc = frame::encode_json(ty::REQUEST, 0, &req);
                                                sub_bytes.extend_from_slice(&enc);
                                            }
                                        }
                                        welcome = Some(w);
                                        if sock.write_all(&sub_bytes).is_err() {
                                            read_eof = true;
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        let (lock, cvar) = &*shared;
                                        let mut g = lock.lock().unwrap();
                                        g.defects.push(format!(
                                            "{viewer_host}->{target_host}/{ns}: bad WELCOME JSON: {e}"
                                        ));
                                        cvar.notify_all();
                                        read_eof = true;
                                        break;
                                    }
                                }
                            } else if f.ty == ty::ERROR {
                                handle_stream0_error(
                                    &f.payload,
                                    now,
                                    viewer_host,
                                    target_host,
                                    ns,
                                    &shared,
                                    &mut saw_error_restart,
                                    &mut t_error_restart_ns,
                                );
                            } else {
                                let (lock, cvar) = &*shared;
                                let mut g = lock.lock().unwrap();
                                g.defects.push(format!(
                                    "{viewer_host}->{target_host}/{ns}: frame ty=0x{:02x} before WELCOME",
                                    f.ty
                                ));
                                cvar.notify_all();
                            }
                            continue;
                        }

                        match f.ty {
                            ty::REPLY => {
                                if let Ok(v) = serde_json::from_slice::<Value>(&f.payload) {
                                    let req_id = v["req"].as_u64().unwrap_or(0);
                                    if let Some(ti) = req_to_term.remove(&req_id) {
                                        if v["ok"] == true {
                                            match serde_json::from_value::<SubscribeReply>(v) {
                                                Ok(sr) => {
                                                    handle_to_term.insert(sr.handle, ti);
                                                    let (lock, _) = &*shared;
                                                    let mut g = lock.lock().unwrap();
                                                    if let Some(ca) = sr.created_at {
                                                        g.terms[ti].last_created_at = Some(ca);
                                                    }
                                                }
                                                Err(e) => {
                                                    let (lock, cvar) = &*shared;
                                                    let mut g = lock.lock().unwrap();
                                                    g.defects.push(format!(
                                                        "{viewer_host}->{target_host}/{ns}: bad SubscribeReply: {e}"
                                                    ));
                                                    cvar.notify_all();
                                                }
                                            }
                                        } else {
                                            let (lock, cvar) = &*shared;
                                            let mut g = lock.lock().unwrap();
                                            let tid = g.terms[ti].spec.id.clone();
                                            g.defects.push(format!(
                                                "{viewer_host}->{target_host}/{ns}/{tid}: subscribe failed: {v}"
                                            ));
                                            cvar.notify_all();
                                        }
                                    }
                                }
                            }
                            ty::EVENT => {
                                if let Some(&ti) = handle_to_term.get(&f.stream) {
                                    let (lock, cvar) = &*shared;
                                    let mut g = lock.lock().unwrap();
                                    match serde_json::from_slice::<Event>(&f.payload) {
                                        Ok(Event::State(st)) => {
                                            let term = &mut g.terms[ti];
                                            term.order.on_state(&st);
                                            if term.conn_first_state_ns.is_none() {
                                                term.conn_first_state_ns = Some(now);
                                            }
                                        }
                                        Ok(Event::Owner { .. }) => {
                                            g.terms[ti].order.on_legacy_event("owner");
                                        }
                                        Ok(Event::Role { .. }) => {
                                            g.terms[ti].order.on_legacy_event("role");
                                        }
                                        Ok(Event::Size { .. }) => {
                                            g.terms[ti].order.on_legacy_event("size");
                                        }
                                        Ok(Event::Writer { .. }) => {
                                            g.terms[ti].order.on_legacy_event("writer");
                                        }
                                        Ok(Event::Modes(_)) => {
                                            g.terms[ti].order.on_legacy_event("modes");
                                        }
                                        Ok(Event::Title { .. }) => {
                                            g.terms[ti].order.on_legacy_event("title");
                                        }
                                        Ok(Event::Pwd { .. }) => {
                                            g.terms[ti].order.on_legacy_event("pwd");
                                        }
                                        Ok(Event::Lagged { .. }) => {
                                            g.terms[ti].vt.reset_stream_state();
                                        }
                                        Ok(Event::Exit { ver, .. }) => {
                                            g.terms[ti].order.on_terminal_lifecycle("exit", ver);
                                        }
                                        Ok(Event::Closed { ver }) => {
                                            g.terms[ti].order.on_terminal_lifecycle("closed", ver);
                                        }
                                        Ok(Event::Error { code, message }) => {
                                            let tid = g.terms[ti].spec.id.clone();
                                            g.defects.push(format!(
                                                "{viewer_host}->{target_host}/{ns}/{tid}: EVENT error {code}: {message}"
                                            ));
                                        }
                                        Ok(_) => {}
                                        Err(e) => {
                                            let tid = g.terms[ti].spec.id.clone();
                                            g.defects.push(format!(
                                                "{viewer_host}->{target_host}/{ns}/{tid}: bad EVENT JSON: {e}"
                                            ));
                                        }
                                    }
                                    cvar.notify_all();
                                }
                            }
                            ty::REPAINT => {
                                if let Some(&ti) = handle_to_term.get(&f.stream) {
                                    let (lock, cvar) = &*shared;
                                    let mut g = lock.lock().unwrap();
                                    {
                                        let term = &mut g.terms[ti];
                                        term.order.on_repaint();
                                        feed_repaint_payload(&mut term.vt, &f.payload);
                                        if term.conn_first_repaint_ns.is_none() {
                                            term.conn_first_repaint_ns = Some(now);
                                        }
                                    }
                                    maybe_finalize_phase_samples(
                                        &mut g,
                                        viewer_host,
                                        target_host,
                                        ns,
                                        t_watch_up_ns,
                                        t_dial_ok_ns,
                                        t_welcome_ns,
                                    );
                                    cvar.notify_all();
                                }
                            }
                            ty::OUTPUT => {
                                if let Some(&ti) = handle_to_term.get(&f.stream) {
                                    let (lock, cvar) = &*shared;
                                    let mut g = lock.lock().unwrap();
                                    let term = &mut g.terms[ti];
                                    term.order.on_output();
                                    if let Some(data) =
                                        feed_output_payload(&mut term.vt, &f.payload)
                                    {
                                        let was_quiet = term.quiet_ok;
                                        term.note_output_for_quiet(data);
                                        if !was_quiet && term.quiet_ok {
                                            cvar.notify_all();
                                        }
                                    }
                                }
                            }
                            ty::ERROR => {
                                handle_stream0_error(
                                    &f.payload,
                                    now,
                                    viewer_host,
                                    target_host,
                                    ns,
                                    &shared,
                                    &mut saw_error_restart,
                                    &mut t_error_restart_ns,
                                );
                            }
                            _ => {}
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let (lock, cvar) = &*shared;
                        let mut g = lock.lock().unwrap();
                        g.defects.push(format!(
                            "{viewer_host}->{target_host}/{ns}: wire frame decode error: {e}"
                        ));
                        cvar.notify_all();
                        read_eof = true;
                        break;
                    }
                }
            }
        }

        // Stream closed / EOF.
        let t_eof_ns = monotonic_ns();
        *active_sock.lock().unwrap() = None;
        drop(sock);

        if shutdown.load(Ordering::SeqCst) {
            break;
        }

        if saw_error_restart {
            // Live `g3d upgrade` path: record ERROR restart + EOF and redial via watch_links path.
            {
                let (lock, cvar) = &*shared;
                let mut g = lock.lock().unwrap();
                if let Some(ref mut ua) = g.upgrade_arm {
                    ua.saw_error_restart = true;
                    ua.t_error_restart_ns = t_error_restart_ns;
                    ua.t_eof_ns = t_eof_ns;
                }
                g.phase = StreamPhase::Connecting;
                cvar.notify_all();
            }
            next_is_immediate_restart = true;
            continue;
        }

        // Non-restart EOF (proxy sever storm / link loss): enter Down and wait strictly
        // for `watch_links` `up: false` -> `up: true` (NEVER a timer!).
        {
            let (lock, cvar) = &*shared;
            let mut g = lock.lock().unwrap();
            g.phase = StreamPhase::Down;
            g.storm_armed = true;
            g.storm_completed = false;
            g.storm_samples.clear();
            cvar.notify_all();
        }
        let Some(up) = watch.wait_down_then_up(target_host, link_ver_at_dial, &shutdown) else {
            break;
        };
        // Next iteration's wait_up_after(after_ver) will return immediately with this `up` entry.
        after_ver = up.ver.saturating_sub(1);
    }

    *active_sock.lock().unwrap() = None;
    let (lock, cvar) = &*shared;
    let mut g = lock.lock().unwrap();
    g.phase = StreamPhase::Stopped;
    cvar.notify_all();
}

#[allow(clippy::too_many_arguments)]
fn handle_stream0_error(
    payload: &[u8],
    now: u64,
    viewer_host: &str,
    target_host: &str,
    ns: &str,
    shared: &Arc<(Mutex<NamespaceShared>, Condvar)>,
    saw_error_restart: &mut bool,
    t_error_restart_ns: &mut u64,
) {
    match serde_json::from_slice::<WireError>(payload) {
        Ok(err) if err.code == "restart" => {
            *saw_error_restart = true;
            *t_error_restart_ns = now;
        }
        Ok(err) => {
            let (lock, cvar) = &**shared;
            let mut g = lock.lock().unwrap();
            g.defects.push(format!(
                "{viewer_host}->{target_host}/{ns}: unexpected ERROR {}: {}",
                err.code, err.message
            ));
            cvar.notify_all();
        }
        Err(e) => {
            let (lock, cvar) = &**shared;
            let mut g = lock.lock().unwrap();
            g.defects.push(format!(
                "{viewer_host}->{target_host}/{ns}: bad ERROR frame JSON: {e}"
            ));
            cvar.notify_all();
        }
    }
}

fn record_conn_io_drop(
    shared: &Arc<(Mutex<NamespaceShared>, Condvar)>,
    active_sock: &Arc<Mutex<Option<UnixStream>>>,
    shutdown: &AtomicBool,
    _target_host: &str,
    _ns: &str,
    _err: &std::io::Error,
) {
    *active_sock.lock().unwrap() = None;
    if !shutdown.load(Ordering::SeqCst) {
        let (lock, cvar) = &**shared;
        let mut g = lock.lock().unwrap();
        g.phase = StreamPhase::Down;
        g.storm_armed = true;
        g.storm_completed = false;
        g.storm_samples.clear();
        cvar.notify_all();
    }
}

fn maybe_finalize_phase_samples(
    g: &mut NamespaceShared,
    viewer_host: &str,
    target_host: &str,
    ns: &str,
    t_watch_up_ns: u64,
    t_dial_ok_ns: u64,
    t_welcome_ns: u64,
) {
    let all_repainted = g
        .terms
        .iter()
        .all(|t| t.conn_first_state_ns.is_some() && t.conn_first_repaint_ns.is_some());
    if !all_repainted {
        return;
    }

    if g.storm_armed && !g.storm_completed {
        g.storm_samples.clear();
        for t in &g.terms {
            g.storm_samples.push(StormHandleSample {
                handle_key: format!("{viewer_host}->{target_host}/{ns}/{}", t.spec.id),
                target_host: target_host.to_string(),
                ns: ns.to_string(),
                term_id: t.spec.id.clone(),
                t_watch_up_ns,
                t_dial_ok_ns,
                t_welcome_ns,
                t_state_ns: t.conn_first_state_ns.unwrap_or(0),
                t_repaint_ns: t.conn_first_repaint_ns.unwrap_or(0),
            });
        }
        g.storm_completed = true;
        g.storm_armed = false;
    }

    let cur_gen = g.generation;
    if let Some(ref mut ua) = g.upgrade_arm
        && !ua.completed
        && cur_gen >= ua.want_gen
    {
        ua.samples.clear();
        for t in &g.terms {
            ua.samples.push(UpgradeHandleSample {
                handle_key: format!("{viewer_host}->{target_host}/{ns}/{}", t.spec.id),
                target_host: target_host.to_string(),
                ns: ns.to_string(),
                term_id: t.spec.id.clone(),
                saw_error_restart: ua.saw_error_restart,
                redial_via_watch_links: ua.redial_via_watch_links,
                old_generation: ua.old_gen,
                new_generation: cur_gen,
                t_error_restart_ns: ua.t_error_restart_ns,
                t_eof_ns: ua.t_eof_ns,
                t_dial_ok_ns,
                t_welcome_ns,
                t_state_ns: t.conn_first_state_ns.unwrap_or(0),
                t_repaint_ns: t.conn_first_repaint_ns.unwrap_or(0),
            });
        }
        ua.completed = true;
    }
}

// ============================================================================
// Multi-call `--stream-viewer` subprocess & parent orchestrator handle
// ============================================================================

#[derive(Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum ViewerCmd {
    Start {
        targets: Vec<NamespaceTargetSpec>,
    },
    WaitDown {
        hosts: Vec<String>,
        timeout_ms: u64,
    },
    WaitRecovered {
        hosts: Vec<String>,
        timeout_ms: u64,
    },
    ArmUpgrade {
        host: String,
        ns: String,
        old_gen: u64,
        want_gen: u64,
    },
    WaitUpgraded {
        host: String,
        ns: String,
        timeout_ms: u64,
    },
    WaitQuiet {
        timeout_ms: u64,
    },
    Stats,
    Close,
}

/// Entrypoint for `load-multiview --stream-viewer --host <H> --stream-sock <path>`.
pub fn run_stream_viewer_proc(viewer_host: &str, stream_sock: &Path) -> anyhow::Result<i32> {
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    writeln!(stdout, "{{\"ready\":true}}")?;
    stdout.flush()?;

    let shutdown = Arc::new(AtomicBool::new(false));
    let mut watch: Option<Arc<WatchLinksClient>> = None;
    let mut workers: Vec<NamespaceWorker> = Vec::new();

    for line_res in stdin.lock().lines() {
        let line = line_res?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let cmd: ViewerCmd = match serde_json::from_str(trimmed) {
            Ok(c) => c,
            Err(e) => {
                writeln!(
                    stdout,
                    "{}",
                    serde_json::json!({"ok": false, "error": format!("bad command: {e}")})
                )?;
                stdout.flush()?;
                continue;
            }
        };

        let reply = match cmd {
            ViewerCmd::Start { targets } => {
                let wl = match WatchLinksClient::start(viewer_host, stream_sock) {
                    Ok(w) => Arc::new(w),
                    Err(e) => {
                        writeln!(
                            stdout,
                            "{}",
                            serde_json::json!({"ok": false, "error": format!("{e:#}")})
                        )?;
                        stdout.flush()?;
                        continue;
                    }
                };
                watch = Some(Arc::clone(&wl));
                let mut err_msg = None;
                for spec in targets {
                    match NamespaceWorker::start(
                        viewer_host.to_string(),
                        stream_sock.to_path_buf(),
                        spec,
                        Arc::clone(&wl),
                        Arc::clone(&shutdown),
                    ) {
                        Ok(w) => workers.push(w),
                        Err(e) => {
                            err_msg = Some(format!("{e:#}"));
                            break;
                        }
                    }
                }
                if let Some(err) = err_msg {
                    serde_json::json!({"ok": false, "error": err})
                } else {
                    // Wait event-driven until every namespace stream has completed initial
                    // WELCOME + EVENT state + REPAINT (or hit a cap/fatal error).
                    let mut cap_hits = Vec::new();
                    let mut fatal = None;
                    let deadline = Instant::now() + Duration::from_secs(25);
                    for w in &workers {
                        let (lock, cvar) = &*w.shared;
                        let mut g = lock.lock().unwrap();
                        loop {
                            if !g.cap_hits.is_empty() {
                                cap_hits.extend(g.cap_hits.clone());
                                break;
                            }
                            if let Some(ref f) = g.fatal_error {
                                fatal = Some(f.clone());
                                break;
                            }
                            let all_ready = g.phase == StreamPhase::Live
                                && g.terms.iter().all(|t| {
                                    t.conn_first_state_ns.is_some()
                                        && t.conn_first_repaint_ns.is_some()
                                });
                            if all_ready {
                                break;
                            }
                            let rem = deadline.saturating_duration_since(Instant::now());
                            if rem.is_zero() {
                                fatal = Some(format!(
                                    "timed out waiting for initial live+REPAINT on {viewer_host}->{}/{}",
                                    w.target_host, w.ns
                                ));
                                break;
                            }
                            let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
                            g = ng;
                        }
                    }
                    let total_handles: usize = workers
                        .iter()
                        .map(|w| w.shared.0.lock().unwrap().terms.len())
                        .sum();
                    serde_json::json!({
                        "ok": fatal.is_none() && cap_hits.is_empty(),
                        "streams": workers.len(),
                        "handles": total_handles,
                        "cap_hits": cap_hits,
                        "error": fatal,
                    })
                }
            }
            ViewerCmd::WaitDown { hosts, timeout_ms } => {
                let timeout = Duration::from_millis(timeout_ms);
                let deadline = Instant::now() + timeout;
                let mut err = None;
                let mut frames_while_down = 0u64;
                if let Some(ref wl) = watch {
                    for h in &hosts {
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if let Err(e) = wl.wait_down(h, 1, rem) {
                            err = Some(format!("{e:#}"));
                            break;
                        }
                    }
                }
                if err.is_none() {
                    for w in &workers {
                        if !hosts.iter().any(|h| h == &w.target_host) {
                            continue;
                        }
                        let (lock, cvar) = &*w.shared;
                        let mut g = lock.lock().unwrap();
                        loop {
                            if g.phase == StreamPhase::Down {
                                frames_while_down += g.frames_while_down;
                                break;
                            }
                            let rem = deadline.saturating_duration_since(Instant::now());
                            if rem.is_zero() {
                                err = Some(format!(
                                    "timed out waiting for stream EOF/Down on {viewer_host}->{}/{}",
                                    w.target_host, w.ns
                                ));
                                break;
                            }
                            let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
                            g = ng;
                        }
                        if err.is_some() {
                            break;
                        }
                    }
                }
                serde_json::json!({
                    "ok": err.is_none(),
                    "frames_while_down": frames_while_down,
                    "error": err,
                })
            }
            ViewerCmd::WaitRecovered { hosts, timeout_ms } => {
                let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                let mut samples = Vec::new();
                let mut err = None;
                for w in &workers {
                    if !hosts.iter().any(|h| h == &w.target_host) {
                        continue;
                    }
                    let (lock, cvar) = &*w.shared;
                    let mut g = lock.lock().unwrap();
                    loop {
                        if g.storm_completed {
                            samples.extend(g.storm_samples.clone());
                            break;
                        }
                        if let Some(ref f) = g.fatal_error {
                            err = Some(f.clone());
                            break;
                        }
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            let wl_dbg = watch
                                .as_ref()
                                .map(|wl| wl.debug_summary(&w.target_host))
                                .unwrap_or_default();
                            err = Some(format!(
                                "timed out waiting for storm recovery on {viewer_host}->{}/{} (phase={:?}, note={:?}, wl={})",
                                w.target_host, w.ns, g.phase, g.last_note, wl_dbg
                            ));
                            break;
                        }
                        let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
                        g = ng;
                    }
                    if err.is_some() {
                        break;
                    }
                }
                serde_json::json!({
                    "ok": err.is_none(),
                    "samples": samples,
                    "error": err,
                })
            }
            ViewerCmd::ArmUpgrade {
                host,
                ns,
                old_gen,
                want_gen,
            } => {
                let mut armed = false;
                for w in &workers {
                    if w.target_host == host && w.ns == ns {
                        let (lock, _) = &*w.shared;
                        let mut g = lock.lock().unwrap();
                        g.upgrade_arm = Some(UpgradeArm {
                            old_gen,
                            want_gen,
                            saw_error_restart: false,
                            t_error_restart_ns: 0,
                            t_eof_ns: 0,
                            redial_via_watch_links: false,
                            samples: Vec::new(),
                            completed: false,
                        });
                        armed = true;
                    }
                }
                serde_json::json!({"ok": armed})
            }
            ViewerCmd::WaitUpgraded {
                host,
                ns,
                timeout_ms,
            } => {
                let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                let mut samples = Vec::new();
                let mut err = None;
                for w in &workers {
                    if w.target_host != host || w.ns != ns {
                        continue;
                    }
                    let (lock, cvar) = &*w.shared;
                    let mut g = lock.lock().unwrap();
                    loop {
                        if let Some(ref ua) = g.upgrade_arm
                            && ua.completed
                        {
                            samples.extend(ua.samples.clone());
                            break;
                        }
                        if let Some(ref f) = g.fatal_error {
                            err = Some(f.clone());
                            break;
                        }
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            err = Some(format!(
                                "timed out waiting for upgrade gen on {viewer_host}->{host}/{ns} (gen={}, phase={:?})",
                                g.generation, g.phase
                            ));
                            break;
                        }
                        let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
                        g = ng;
                    }
                }
                serde_json::json!({
                    "ok": err.is_none(),
                    "samples": samples,
                    "error": err,
                })
            }
            ViewerCmd::WaitQuiet { timeout_ms } => {
                let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                let mut err = None;
                for w in &workers {
                    let (lock, cvar) = &*w.shared;
                    let mut g = lock.lock().unwrap();
                    loop {
                        let all_q = g.terms.iter().all(|t| t.spec.is_mouse || t.quiet_ok);
                        if all_q {
                            break;
                        }
                        let rem = deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            let pending: Vec<String> = g
                                .terms
                                .iter()
                                .filter(|t| !t.spec.is_mouse && !t.quiet_ok)
                                .map(|t| t.spec.id.clone())
                                .collect();
                            err = Some(format!(
                                "timed out waiting for QUIET_OK on {viewer_host}->{}/{}: {:?}",
                                w.target_host, w.ns, pending
                            ));
                            break;
                        }
                        let (ng, _) = cvar.wait_timeout(g, rem).unwrap();
                        g = ng;
                    }
                    if err.is_some() {
                        break;
                    }
                }
                serde_json::json!({"ok": err.is_none(), "error": err})
            }
            ViewerCmd::Stats => {
                let mut summary = ViewerStatsSummary {
                    viewer_host: viewer_host.to_string(),
                    streams_opened: workers.len(),
                    ..Default::default()
                };
                if let Some(ref wl) = watch {
                    summary.defects.extend(wl.defects());
                }
                for w in &workers {
                    let g = w.shared.0.lock().unwrap();
                    summary.handles_subscribed += g.terms.len();
                    summary.frames_while_down += g.frames_while_down;
                    summary.cap_hits.extend(g.cap_hits.clone());
                    summary.defects.extend(g.defects.clone());
                    for t in &g.terms {
                        summary.frames_checked += t.vt.frames_checked;
                        summary.repaints_checked += t.vt.repaints_checked;
                        summary.markers_checked += t.vt.markers_checked;
                        summary.torn_frames += t.vt.torn_frames;
                        summary.state_events_checked += t.order.state_events_checked;
                        summary.state_events_applied += t.order.state_events_applied;
                        summary.order_violations += t.order.order_violations;
                        summary.legacy_events_seen += t.order.legacy_events_seen;
                        if let Some(ref e) = t.vt.first_error {
                            summary.defects.push(format!(
                                "{viewer_host}->{}/{}/{}: VT error: {e}",
                                w.target_host, w.ns, t.spec.id
                            ));
                        }
                        if let Some(ref e) = t.order.first_error {
                            summary.defects.push(format!(
                                "{viewer_host}->{}/{}/{}: state order error: {e}",
                                w.target_host, w.ns, t.spec.id
                            ));
                        }
                    }
                }
                serde_json::json!({"ok": true, "stats": summary})
            }
            ViewerCmd::Close => {
                shutdown.store(true, Ordering::SeqCst);
                for w in &workers {
                    w.shutdown_socket();
                }
                if let Some(ref wl) = watch {
                    wl.wake_all();
                }
                for w in &mut workers {
                    w.join();
                }
                workers.clear();
                if let Some(mut wl) = watch.take().and_then(|a| Arc::try_unwrap(a).ok()) {
                    wl.stop();
                }
                writeln!(stdout, "{{\"ok\":true}}")?;
                stdout.flush()?;
                return Ok(0);
            }
        };

        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }

    // Stdin closed unexpectedly: clean up all worker threads before exiting.
    shutdown.store(true, Ordering::SeqCst);
    for w in &workers {
        w.shutdown_socket();
    }
    if let Some(ref wl) = watch {
        wl.wake_all();
    }
    for w in &mut workers {
        w.join();
    }
    Ok(0)
}

/// Parent-side handle to one `--stream-viewer` subprocess (one per host).
pub struct StreamViewerProc {
    pub viewer_host: String,
    pub pid: u32,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    child: Option<Child>,
}

impl StreamViewerProc {
    pub fn spawn(self_bin: &Path, viewer_host: &str, stream_sock: &Path) -> anyhow::Result<Self> {
        let mut cmd = Command::new(self_bin);
        cmd.arg("--stream-viewer")
            .arg("--viewer-host")
            .arg(viewer_host)
            .arg("--stream-sock")
            .arg(stream_sock)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        set_pdeathsig_on_child(&mut cmd);
        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawning --stream-viewer for {viewer_host}"))?;
        let pid = child.id();
        let stdin = child.stdin.take().expect("stdin");
        let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));
        let mut ready = String::new();
        let n = stdout.read_line(&mut ready)?;
        if n == 0 {
            bail!("stream-viewer {viewer_host} exited before ready line");
        }
        let val: Value = serde_json::from_str(ready.trim()).with_context(|| {
            format!("bad ready line from stream-viewer {viewer_host}: {ready:?}")
        })?;
        if val["ready"] != true {
            bail!("unexpected ready line from stream-viewer {viewer_host}: {val}");
        }
        Ok(Self {
            viewer_host: viewer_host.to_string(),
            pid,
            stdin,
            stdout,
            child: Some(child),
        })
    }

    fn call(&mut self, cmd: &ViewerCmd) -> anyhow::Result<Value> {
        let mut line = serde_json::to_string(cmd)?;
        line.push('\n');
        self.stdin.write_all(line.as_bytes())?;
        self.stdin.flush()?;
        let mut reply = String::new();
        let n = self.stdout.read_line(&mut reply)?;
        if n == 0 {
            bail!(
                "stream-viewer {} closed stdout unexpectedly",
                self.viewer_host
            );
        }
        serde_json::from_str(reply.trim())
            .with_context(|| format!("parsing reply from {}: {reply:?}", self.viewer_host))
    }

    pub fn start_targets(&mut self, targets: Vec<NamespaceTargetSpec>) -> anyhow::Result<Value> {
        self.call(&ViewerCmd::Start { targets })
    }

    pub fn wait_down(&mut self, hosts: Vec<String>, timeout: Duration) -> anyhow::Result<u64> {
        let v = self.call(&ViewerCmd::WaitDown {
            hosts,
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(25_000),
        })?;
        if v["ok"] != true {
            bail!("stream-viewer {} wait_down failed: {v}", self.viewer_host);
        }
        Ok(v["frames_while_down"].as_u64().unwrap_or(0))
    }

    pub fn wait_recovered(
        &mut self,
        hosts: Vec<String>,
        timeout: Duration,
    ) -> anyhow::Result<Vec<StormHandleSample>> {
        let v = self.call(&ViewerCmd::WaitRecovered {
            hosts,
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(25_000),
        })?;
        if v["ok"] != true {
            bail!(
                "stream-viewer {} wait_recovered failed: {v}",
                self.viewer_host
            );
        }
        Ok(serde_json::from_value(v["samples"].clone())?)
    }

    pub fn arm_upgrade(
        &mut self,
        host: &str,
        ns: &str,
        old_gen: u64,
        want_gen: u64,
    ) -> anyhow::Result<()> {
        let v = self.call(&ViewerCmd::ArmUpgrade {
            host: host.to_string(),
            ns: ns.to_string(),
            old_gen,
            want_gen,
        })?;
        if v["ok"] != true {
            bail!("stream-viewer {} arm_upgrade failed: {v}", self.viewer_host);
        }
        Ok(())
    }

    pub fn wait_upgraded(
        &mut self,
        host: &str,
        ns: &str,
        timeout: Duration,
    ) -> anyhow::Result<Vec<UpgradeHandleSample>> {
        let v = self.call(&ViewerCmd::WaitUpgraded {
            host: host.to_string(),
            ns: ns.to_string(),
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(25_000),
        })?;
        if v["ok"] != true {
            bail!(
                "stream-viewer {} wait_upgraded failed: {v}",
                self.viewer_host
            );
        }
        Ok(serde_json::from_value(v["samples"].clone())?)
    }

    pub fn wait_quiet(&mut self, timeout: Duration) -> anyhow::Result<()> {
        let v = self.call(&ViewerCmd::WaitQuiet {
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(15_000),
        })?;
        if v["ok"] != true {
            bail!("stream-viewer {} wait_quiet failed: {v}", self.viewer_host);
        }
        Ok(())
    }

    pub fn stats(&mut self) -> anyhow::Result<ViewerStatsSummary> {
        let v = self.call(&ViewerCmd::Stats)?;
        if v["ok"] != true {
            bail!("stream-viewer {} stats failed: {v}", self.viewer_host);
        }
        Ok(serde_json::from_value(v["stats"].clone())?)
    }

    pub fn close(&mut self) {
        let _ = self.call(&ViewerCmd::Close);
        if let Some(mut c) = self.child.take() {
            let _ = c.wait();
        }
    }
}

impl Drop for StreamViewerProc {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// Live stream counts queried from `agent bus status --json` per host.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HostStreamCounts {
    pub host: String,
    pub incoming: usize,
    pub outgoing: usize,
    pub by_caller: BTreeMap<String, usize>,
    pub by_host: BTreeMap<String, usize>,
}

fn feed_repaint_payload(vt: &mut VtValidator, payload: &[u8]) {
    if payload.len() >= frame::REPAINT_PREFIX {
        vt.on_repaint(&payload[frame::REPAINT_PREFIX..]);
    } else {
        vt.torn_frames += 1;
        if vt.first_error.is_none() {
            vt.first_error = Some(format!(
                "truncated REPAINT payload ({} bytes < {})",
                payload.len(),
                frame::REPAINT_PREFIX
            ));
        }
    }
}

fn feed_output_payload<'a>(vt: &mut VtValidator, payload: &'a [u8]) -> Option<&'a [u8]> {
    if payload.len() >= frame::OUTPUT_PREFIX {
        let data = &payload[frame::OUTPUT_PREFIX..];
        vt.on_output(data);
        Some(data)
    } else {
        vt.torn_frames += 1;
        if vt.first_error.is_none() {
            vt.first_error = Some(format!(
                "truncated OUTPUT payload ({} bytes < {})",
                payload.len(),
                frame::OUTPUT_PREFIX
            ));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use g3d_wire::{Modes, StateYou};

    fn mk_state(ver: u64, generation: u64, cols: u16, rows: u16) -> StateEvent {
        StateEvent {
            ver,
            generation,
            created_at: 1000,
            cols,
            rows,
            modes: Modes::default(),
            title: String::new(),
            pwd: String::new(),
            owner: None,
            last_writer: None,
            you: StateYou {
                conn: 1,
                role: Role::Attach,
                transient: false,
                lease: None,
                viewport: None,
                suspended: false,
            },
            reason: None,
        }
    }

    #[test]
    fn state_order_checker_accepts_valid_monotonic_and_reconnect_and_upgrade() {
        let mut c = StateOrderChecker::new();
        c.on_new_connection("inst-1", 1);
        assert!(c.on_state(&mk_state(1, 1, 120, 36)));
        c.on_repaint();
        c.on_output();
        // Gaps in ver (per-sub bumps) are valid and applied.
        assert!(c.on_state(&mk_state(5, 1, 120, 36)));
        assert_eq!(c.applied_ver, 5);
        assert_eq!(c.order_violations, 0);

        // Reconnect on same (inst-1, gen=1) at same ver=5: valid, not re-applied.
        c.on_new_connection("inst-1", 1);
        assert!(!c.on_state(&mk_state(5, 1, 120, 36)));
        c.on_repaint();
        c.on_output();
        assert_eq!(c.order_violations, 0);

        // Live upgrade to gen=2: ver restarts at 1, strictly newer than (1, 5).
        c.on_new_connection("inst-1", 2);
        assert!(c.on_state(&mk_state(1, 2, 120, 36)));
        c.on_repaint();
        c.on_output();
        assert_eq!(c.applied_gen, 2);
        assert_eq!(c.applied_ver, 1);
        assert_eq!(c.order_violations, 0);
    }

    #[test]
    fn state_order_checker_catches_ordering_and_legacy_defects() {
        let mut c = StateOrderChecker::new();
        c.on_new_connection("inst-1", 1);
        // REPAINT before EVENT state -> violation.
        c.on_repaint();
        assert_eq!(c.order_violations, 1);

        let mut c2 = StateOrderChecker::new();
        c2.on_new_connection("inst-1", 1);
        assert!(c2.on_state(&mk_state(3, 1, 120, 36)));
        // OUTPUT before REPAINT -> violation.
        c2.on_output();
        assert_eq!(c2.order_violations, 1);

        // Non-monotonic ver on same connection -> violation, not applied.
        assert!(!c2.on_state(&mk_state(3, 1, 80, 24)));
        assert_eq!(c2.order_violations, 2);
        assert_eq!(c2.applied_state.as_ref().unwrap().cols, 120);

        // Legacy event on state_events:true -> violation.
        c2.on_legacy_event("owner");
        assert_eq!(c2.legacy_events_seen, 1);
        assert_eq!(c2.order_violations, 3);
    }

    #[test]
    fn read_line_unbuffered_preserves_pipelined_bytes() {
        let mut cursor = std::io::Cursor::new(b"{\"ok\":true}\nRAW_STREAM_BYTES".as_slice());
        let line = read_line_unbuffered(&mut cursor, 4096).unwrap();
        assert_eq!(line, "{\"ok\":true}");
        let mut rest = Vec::new();
        cursor.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"RAW_STREAM_BYTES");
    }

    #[test]
    fn subscribe_reply_decodes_flattened_reply_ok() {
        let reply = g3d_wire::ReplyOk {
            req: 7,
            ok: true,
            body: &SubscribeReply {
                handle: 3,
                role: Role::Attach,
                seq: 42,
                cols: 120,
                rows: 36,
                transient: None,
                generation: Some(1),
                lease: None,
                owner_seq: Some(1),
                created_at: Some(999),
            },
        };
        let bytes = serde_json::to_vec(&reply).unwrap();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["req"], 7);
        assert_eq!(val["ok"], true);
        let sr: SubscribeReply = serde_json::from_value(val).unwrap();
        assert_eq!(sr.handle, 3);
        assert_eq!(sr.created_at, Some(999));
    }

    #[test]
    fn repaint_and_output_strip_wire_prefixes_before_vt_validation() {
        let mut vt = VtValidator::default();
        let mut repaint = vec![0u8; frame::REPAINT_PREFIX];
        repaint.extend_from_slice(crate::vt::REPAINT_PREAMBLE);
        repaint.extend_from_slice(b"\x1b[2Jhello\r\n");
        feed_repaint_payload(&mut vt, &repaint);
        assert_eq!(vt.torn_frames, 0, "err={:?}", vt.first_error);
        assert_eq!(vt.repaints_checked, 1);

        let mut output = vec![0u8; frame::OUTPUT_PREFIX];
        output.extend_from_slice(b"QUIET_OK\r\n");
        let data = feed_output_payload(&mut vt, &output).unwrap();
        assert_eq!(data, b"QUIET_OK\r\n");
        assert_eq!(vt.torn_frames, 0, "err={:?}", vt.first_error);

        // Truncated payload records a tear cleanly instead of panicking.
        feed_repaint_payload(&mut vt, &[0u8; 4]);
        assert_eq!(vt.torn_frames, 1);
    }
}
