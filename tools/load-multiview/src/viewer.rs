//! Three viewer implementations for the load test:
//! 1. [`MuxViewer`]: concurrent Rust client speaking `bus/mux.sock` 1.9 + mux
//!    protocol with inline VT tear validation, event-order checking, and
//!    exact frame timestamping.
//! 2. [`DirectSyncClient`]: direct 1.9 `g3d::Client` verifying `Op::Sync`
//!    ordering behind `INPUT`, `key`, `mouse`, and an open streaming `paste`.
//! 3. [`PtyAttachViewer`]: POSIX PTY runner for workspace `agent attach` CLI.

use std::collections::HashMap;
use std::ffi::CStr;
use std::fs::File;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use g3d_wire::frame::{self, FrameDecoder, ty};
use g3d_wire::{Flow, HandleOnly, Mode, Op, Paste, Role, Subscribe, SubscribeReply, SyncReply};
use serde_json::{Value, json};

use crate::topology::set_pdeathsig_on_child;
use crate::vt::{HandleOrderChecker, LinkPhase, VtValidator};

const OUTPUT_RING_MAX: usize = 32 * 1024;
const DEFAULT_WAIT: Duration = Duration::from_secs(20);

/// Observed per-handle state tracked in real time by [`MuxViewer`]'s reader thread.
#[derive(Debug)]
pub struct HandleState {
    pub id: String,
    pub host: String,
    pub ns: String,
    pub terminal: String,
    pub role: String,
    pub cols: u16,
    pub rows: u16,
    pub link: LinkPhase,
    pub last_lost_detail: Option<String>,
    pub last_link_at: Option<Instant>,
    pub last_live_at: Option<Instant>,
    pub first_repaint_after_live: Option<Instant>,
    pub last_repaint_at: Option<Instant>,
    pub repaint_count: u64,
    pub last_role_event: Option<(String, Option<String>, Instant)>,
    pub role_events: Vec<(String, Option<String>, Instant)>,
    pub owner_events: Vec<(Option<Value>, Instant)>,
    pub size_events: Vec<(u16, u16, Instant)>,
    pub owner_before_size_checked: u64,
    pub owner_before_size_violations: u64,
    pub pending_owner_resize: bool,
    pub saw_owner_for_pending: bool,
    pub output_tail: String,
    pub vt: VtValidator,
    pub order: HandleOrderChecker,
}

impl HandleState {
    fn new(id: &str, role: &str) -> Self {
        Self {
            id: id.to_string(),
            host: String::new(),
            ns: String::new(),
            terminal: String::new(),
            role: role.to_string(),
            cols: 0,
            rows: 0,
            link: LinkPhase::Pending,
            last_lost_detail: None,
            last_link_at: None,
            last_live_at: None,
            first_repaint_after_live: None,
            last_repaint_at: None,
            repaint_count: 0,
            last_role_event: None,
            role_events: Vec::new(),
            owner_events: Vec::new(),
            size_events: Vec::new(),
            owner_before_size_checked: 0,
            owner_before_size_violations: 0,
            pending_owner_resize: false,
            saw_owner_for_pending: false,
            output_tail: String::new(),
            vt: VtValidator::new(),
            order: HandleOrderChecker::new(),
        }
    }

    fn push_output(&mut self, bytes: &[u8]) {
        let s = String::from_utf8_lossy(bytes);
        self.output_tail.push_str(&s);
        if self.output_tail.len() > OUTPUT_RING_MAX {
            let cut = self.output_tail.len() - OUTPUT_RING_MAX;
            let boundary = self
                .output_tail
                .char_indices()
                .find(|&(i, _)| i >= cut)
                .map_or(0, |(i, _)| i);
            self.output_tail.drain(..boundary);
        }
    }
}

/// Snapshot of validator counters summed across a viewer's handles.
#[derive(Clone, Debug, Default)]
pub struct ViewerMetrics {
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub events_checked: u64,
    pub order_violations: u64,
    pub owner_seq_checked: u64,
    pub owner_before_size_checked: u64,
    pub owner_before_size_violations: u64,
    pub first_error: Option<String>,
}

struct SharedViewerState {
    handles: HashMap<u32, HandleState>,
    replies: HashMap<u64, Value>,
    pending_role_ops: HashMap<u64, (u32, &'static str)>,
    welcome: Option<Value>,
    closed: bool,
    read_error: Option<String>,
}

/// Concurrent Rust client connected to one host's `<host>/bus/mux.sock`.
pub struct MuxViewer {
    pub name: String,
    pub viewer_host: String,
    writer: Mutex<UnixStream>,
    next_req: AtomicU64,
    shared: Arc<(Mutex<SharedViewerState>, Condvar)>,
    closed_flag: Arc<AtomicBool>,
    reader_thread: Option<JoinHandle<()>>,
}

impl MuxViewer {
    pub fn connect(name: &str, viewer_host: &str, mux_sock: &Path) -> anyhow::Result<Self> {
        let sock = UnixStream::connect(mux_sock)
            .with_context(|| format!("connecting MuxViewer {name} to {}", mux_sock.display()))?;
        let mut rd = sock.try_clone()?;

        let shared = Arc::new((
            Mutex::new(SharedViewerState {
                handles: HashMap::new(),
                replies: HashMap::new(),
                pending_role_ops: HashMap::new(),
                welcome: None,
                closed: false,
                read_error: None,
            }),
            Condvar::new(),
        ));
        let closed_flag = Arc::new(AtomicBool::new(false));

        let sh_cl = Arc::clone(&shared);
        let cf_cl = Arc::clone(&closed_flag);
        let reader_thread = std::thread::spawn(move || {
            let mut dec = FrameDecoder::default();
            let mut buf = [0u8; 64 * 1024];
            loop {
                loop {
                    match dec.next_frame() {
                        Ok(Some(f)) => {
                            let now = Instant::now();
                            handle_incoming_frame(&sh_cl, f, now);
                        }
                        Ok(None) => break,
                        Err(e) => {
                            let (lock, cvar) = &*sh_cl;
                            let mut st = lock.lock().unwrap();
                            st.read_error = Some(format!("frame decode error: {e}"));
                            st.closed = true;
                            cvar.notify_all();
                            return;
                        }
                    }
                }
                match rd.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => dec.feed(&buf[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        if !cf_cl.load(Ordering::SeqCst) {
                            let (lock, _cvar) = &*sh_cl;
                            let mut st = lock.lock().unwrap();
                            st.read_error = Some(format!("socket read error: {e}"));
                        }
                        break;
                    }
                }
            }
            let (lock, cvar) = &*sh_cl;
            let mut st = lock.lock().unwrap();
            st.closed = true;
            cvar.notify_all();
        });

        let v = Self {
            name: name.to_string(),
            viewer_host: viewer_host.to_string(),
            writer: Mutex::new(sock),
            next_req: AtomicU64::new(1),
            shared,
            closed_flag,
            reader_thread: Some(reader_thread),
        };
        v.hello()?;
        Ok(v)
    }

    fn send_raw(&self, frame_ty: u8, stream: u32, payload: &[u8]) -> anyhow::Result<()> {
        let encoded = frame::encode(frame_ty, stream, payload);
        let mut wr = self.writer.lock().unwrap();
        wr.write_all(&encoded)
            .with_context(|| format!("writing frame ty={frame_ty:#x} on {}", self.name))?;
        Ok(())
    }

    fn hello(&self) -> anyhow::Result<Value> {
        let payload = json!({
            "proto": [1, 9],
            "client": format!("load-viewer/{}", self.name),
        });
        self.send_raw(ty::HELLO, 0, payload.to_string().as_bytes())?;
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + DEFAULT_WAIT;
        let mut st = lock.lock().unwrap();
        loop {
            if let Some(w) = st.welcome.clone() {
                let feats = w["features"].as_array().cloned().unwrap_or_default();
                for req in [
                    "mux",
                    "link_state",
                    "take_if_vacant",
                    "release",
                    "transient_take",
                    "lease_recall",
                    "viewport",
                    "owner_meta",
                    "writer_meta",
                ] {
                    if !feats.iter().any(|f| f.as_str() == Some(req)) {
                        bail!("mux WELCOME missing feature {req:?}: {w}");
                    }
                }
                return Ok(w);
            }
            if st.closed {
                bail!("mux closed during HELLO: {:?}", st.read_error);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("timed out waiting for mux WELCOME");
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn request(&self, body: Value) -> anyhow::Result<Value> {
        self.request_with_role_op(body, None)
    }

    fn request_with_role_op(
        &self,
        mut body: Value,
        role_op: Option<(u32, &'static str)>,
    ) -> anyhow::Result<Value> {
        let req = self.next_req.fetch_add(1, Ordering::SeqCst);
        body.as_object_mut()
            .expect("request body must be JSON object")
            .insert("req".into(), json!(req));
        if let Some(op) = role_op {
            self.shared
                .0
                .lock()
                .unwrap()
                .pending_role_ops
                .insert(req, op);
        }
        self.send_raw(ty::REQUEST, 0, body.to_string().as_bytes())?;

        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + DEFAULT_WAIT;
        let mut st = lock.lock().unwrap();
        loop {
            if let Some(rep) = st.replies.remove(&req) {
                return Ok(rep);
            }
            if st.closed {
                st.pending_role_ops.remove(&req);
                bail!(
                    "mux {} closed waiting for reply req={req}: {:?}",
                    self.name,
                    st.read_error
                );
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                st.pending_role_ops.remove(&req);
                bail!("mux {} timed out waiting for reply req={req}", self.name);
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn send_input(&self, handle: u32, data: &[u8]) -> anyhow::Result<()> {
        self.send_raw(ty::INPUT, handle, data)
    }

    pub fn subscribe(&self, id: &str, role: &str) -> anyhow::Result<(u32, Value)> {
        let rep = self.request(json!({
            "op": "subscribe",
            "id": id,
            "mode": "raw",
            "role": role,
            "flow": "lossy",
            "history_rows": 0,
        }))?;
        if rep["ok"] != true {
            bail!("subscribe {id} ({role}) failed on {}: {rep}", self.name);
        }
        let handle = rep["handle"]
            .as_u64()
            .and_then(|h| u32::try_from(h).ok())
            .ok_or_else(|| anyhow::anyhow!("missing handle in subscribe reply: {rep}"))?;

        let granted_role = rep["role"].as_str().unwrap_or(role);
        let (lock, cvar) = &*self.shared;
        {
            let mut st = lock.lock().unwrap();
            let entry = st
                .handles
                .entry(handle)
                .or_insert_with(|| HandleState::new(id, granted_role));
            entry.id = id.to_string();
            // Only initialize role from subscribe REPLY if no newer EVENT role already landed.
            if entry.role.is_empty() && entry.role_events.is_empty() {
                entry.role = granted_role.to_string();
            }
            if let Some(c) = rep["cols"].as_u64() {
                entry.cols = c as u16;
            }
            if let Some(r) = rep["rows"].as_u64() {
                entry.rows = r as u16;
            }
            cvar.notify_all();
        }
        // Wait for initial `EVENT link live` + `REPAINT` applied.
        self.wait_handle(handle, DEFAULT_WAIT, |h| {
            (matches!(h.link, LinkPhase::Live { .. }) && h.first_repaint_after_live.is_some())
                .then_some(())
        })
        .with_context(|| format!("waiting for initial live+REPAINT on {id} ({})", self.name))?;

        Ok((handle, rep))
    }

    pub fn unsubscribe(&self, handle: u32) -> anyhow::Result<Value> {
        self.request(json!({"op": "unsubscribe", "handle": handle}))
    }

    pub fn probe(&self, reason: &str) -> anyhow::Result<Value> {
        self.request(json!({"op": "probe", "reason": reason}))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn take(
        &self,
        handle: u32,
        cols: Option<u16>,
        rows: Option<u16>,
        if_vacant: bool,
        transient: bool,
        lease: Option<&str>,
        recall: bool,
    ) -> anyhow::Result<Value> {
        let mut obj = json!({
            "op": "take",
            "handle": handle,
            "if_vacant": if_vacant,
            "transient": transient,
        });
        if let (Some(c), Some(r)) = (cols, rows) {
            obj["cols"] = json!(c);
            obj["rows"] = json!(r);
        }
        if let Some(tok) = lease {
            obj["lease"] = json!(tok);
        }
        if recall {
            obj["recall"] = json!(true);
        }
        self.request_with_role_op(obj, Some((handle, "take")))
    }

    pub fn release(&self, handle: u32, restore: Option<(u16, u16)>) -> anyhow::Result<Value> {
        let mut obj = json!({"op": "release", "handle": handle});
        if let Some((c, r)) = restore {
            obj["restore"] = json!({"cols": c, "rows": r});
        }
        self.request_with_role_op(obj, Some((handle, "release")))
    }

    pub fn repaint(&self, handle: u32) -> anyhow::Result<Value> {
        self.request(json!({"op": "repaint", "handle": handle}))
    }

    pub fn resize(&self, handle: u32, cols: u16, rows: u16) -> anyhow::Result<Value> {
        self.request(json!({"op": "resize", "handle": handle, "cols": cols, "rows": rows}))
    }

    pub fn viewport(&self, handle: u32, cols: u16, rows: u16) -> anyhow::Result<Value> {
        self.request(json!({"op": "viewport", "handle": handle, "cols": cols, "rows": rows}))
    }

    pub fn mouse(
        &self,
        handle: u32,
        action: &str,
        button: &str,
        col: f64,
        row: f64,
    ) -> anyhow::Result<Value> {
        self.request(json!({
            "op": "mouse",
            "handle": handle,
            "action": action,
            "button": button,
            "col": col,
            "row": row,
        }))
    }

    pub fn paste(&self, handle: u32, text: &str) -> anyhow::Result<Value> {
        self.request(json!({
            "op": "paste",
            "handle": handle,
            "text": text,
            "allow_unsafe": true,
        }))
    }

    pub fn key(&self, handle: u32, code: &str, key: &str) -> anyhow::Result<Value> {
        self.request(json!({"op": "key", "handle": handle, "code": code, "key": key}))
    }

    /// Arms a check verifying `EVENT owner` arrives before the next `EVENT size`
    /// on `handle` (used around ownership-changing resizes).
    pub fn arm_owner_before_size(&self, handle: u32) {
        let (lock, _) = &*self.shared;
        let mut st = lock.lock().unwrap();
        if let Some(h) = st.handles.get_mut(&handle) {
            h.pending_owner_resize = true;
            h.saw_owner_for_pending = false;
        }
    }

    pub fn wait_handle<R>(
        &self,
        handle: u32,
        timeout: Duration,
        mut pred: impl FnMut(&HandleState) -> Option<R>,
    ) -> anyhow::Result<R> {
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut st = lock.lock().unwrap();
        loop {
            if let Some(h) = st.handles.get(&handle)
                && let Some(val) = pred(h)
            {
                return Ok(val);
            }
            if st.closed {
                bail!("mux {} closed while waiting on handle {handle}", self.name);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                let diag = st.handles.get(&handle).map(|h| {
                    format!(
                        "id={} link={:?} detail={:?} repaints={} role={:?} cols={}x{}",
                        h.id,
                        h.link,
                        h.last_lost_detail,
                        h.repaint_count,
                        h.last_role_event,
                        h.cols,
                        h.rows
                    )
                });
                bail!(
                    "mux {} timed out waiting on handle {handle} ({diag:?})",
                    self.name
                );
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn wait_output_contains(
        &self,
        handle: u32,
        needle: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        self.wait_handle(handle, timeout, |h| {
            h.output_tail.contains(needle).then_some(())
        })
        .with_context(|| format!("waiting for output {needle:?} on handle {handle}"))
    }

    pub fn handle_snapshot<R>(&self, handle: u32, f: impl FnOnce(&HandleState) -> R) -> Option<R> {
        let st = self.shared.0.lock().unwrap();
        st.handles.get(&handle).map(f)
    }

    /// Snapshots `(role_event_count, last_told_role, is_live)` for every handle on this viewer
    /// (used to verify the t137 post-settle idle-role invariant).
    pub fn role_snapshot(&self) -> HashMap<u32, (usize, String, bool)> {
        let st = self.shared.0.lock().unwrap();
        st.handles
            .iter()
            .map(|(&h, hs)| {
                (
                    h,
                    (
                        hs.role_events.len(),
                        hs.role.clone(),
                        matches!(hs.link, LinkPhase::Live { .. }),
                    ),
                )
            })
            .collect()
    }

    pub fn collect_metrics(&self) -> ViewerMetrics {
        let st = self.shared.0.lock().unwrap();
        let mut out = ViewerMetrics::default();
        for h in st.handles.values() {
            out.frames_checked += h.vt.frames_checked;
            out.repaints_checked += h.vt.repaints_checked;
            out.markers_checked += h.vt.markers_checked;
            out.torn_frames += h.vt.torn_frames;
            out.events_checked += h.order.events_checked;
            out.order_violations += h.order.order_violations;
            out.owner_seq_checked += h.order.owner_seq_checked;
            out.owner_before_size_checked += h.owner_before_size_checked;
            out.owner_before_size_violations += h.owner_before_size_violations;
            if out.first_error.is_none() {
                out.first_error =
                    h.vt.first_error
                        .clone()
                        .or_else(|| h.order.first_violation.clone());
            }
        }
        out
    }

    /// Abruptly closes the underlying Unix socket (simulating viewer crash/EOF).
    pub fn close_abrupt(&mut self) {
        self.closed_flag.store(true, Ordering::SeqCst);
        let _ = self.writer.lock().unwrap().shutdown(Shutdown::Both);
        if let Some(t) = self.reader_thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for MuxViewer {
    fn drop(&mut self) {
        self.close_abrupt();
    }
}

fn handle_incoming_frame(
    shared: &Arc<(Mutex<SharedViewerState>, Condvar)>,
    f: frame::Frame,
    now: Instant,
) {
    let (lock, cvar) = &**shared;
    let mut st = lock.lock().unwrap();
    match f.ty {
        ty::WELCOME => {
            if let Ok(v) = serde_json::from_slice::<Value>(&f.payload) {
                st.welcome = Some(v);
            }
        }
        ty::REPLY => {
            if let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
                && let Some(req) = v.get("req").and_then(Value::as_u64)
            {
                if let Some((handle, op)) = st.pending_role_ops.remove(&req)
                    && v["ok"] == true
                    && let Some(h) = st.handles.get_mut(&handle)
                {
                    let new_role = v["role"].as_str().unwrap_or(match op {
                        "take" => "own",
                        "release" => "attach",
                        _ => "",
                    });
                    if !new_role.is_empty() {
                        h.role = new_role.to_string();
                    }
                }
                st.replies.insert(req, v);
            }
        }
        ty::EVENT => {
            let Ok(v) = serde_json::from_slice::<Value>(&f.payload) else {
                return;
            };
            let h = st
                .handles
                .entry(f.stream)
                .or_insert_with(|| HandleState::new("", ""));
            h.order.on_event(&v);
            match v.get("ev").and_then(Value::as_str) {
                Some("link") => {
                    h.host = v["host"].as_str().unwrap_or("").to_string();
                    h.ns = v["ns"].as_str().unwrap_or("").to_string();
                    h.terminal = v["terminal"].as_str().unwrap_or("").to_string();
                    h.link = h.order.phase.clone();
                    h.last_link_at = Some(now);
                    if v["state"] == "lost" {
                        h.last_lost_detail = v
                            .get("detail")
                            .or_else(|| v.get("message"))
                            .and_then(Value::as_str)
                            .map(str::to_string);
                    }
                    if v["state"] == "live" {
                        h.last_live_at = Some(now);
                        h.first_repaint_after_live = None;
                    }
                }
                Some("role") => {
                    let role = v["role"].as_str().unwrap_or("").to_string();
                    let reason = v["reason"].as_str().map(str::to_string);
                    h.role = role.clone();
                    h.last_role_event = Some((role.clone(), reason.clone(), now));
                    h.role_events.push((role, reason, now));
                }
                Some("owner") => {
                    let owner = v.get("owner").filter(|o| !o.is_null()).cloned();
                    h.owner_events.push((owner, now));
                    if h.pending_owner_resize {
                        h.saw_owner_for_pending = true;
                    }
                }
                Some("size") => {
                    if let (Some(c), Some(r)) = (v["cols"].as_u64(), v["rows"].as_u64()) {
                        h.cols = c as u16;
                        h.rows = r as u16;
                        h.size_events.push((h.cols, h.rows, now));
                        if h.pending_owner_resize {
                            h.owner_before_size_checked += 1;
                            if !h.saw_owner_for_pending {
                                h.owner_before_size_violations += 1;
                            }
                            h.pending_owner_resize = false;
                            h.saw_owner_for_pending = false;
                        }
                    }
                }
                Some("lagged") => {
                    h.vt.reset_stream_state();
                }
                _ => {}
            }
        }
        ty::REPAINT => {
            let h = st
                .handles
                .entry(f.stream)
                .or_insert_with(|| HandleState::new("", ""));
            h.order.on_repaint();
            if f.payload.len() >= frame::REPAINT_PREFIX {
                let cols = u16::from_le_bytes([f.payload[8], f.payload[9]]);
                let rows = u16::from_le_bytes([f.payload[10], f.payload[11]]);
                if cols > 0 && rows > 0 {
                    h.cols = cols;
                    h.rows = rows;
                }
                let vt_bytes = &f.payload[frame::REPAINT_PREFIX..];
                h.vt.on_repaint(vt_bytes);
                h.push_output(vt_bytes);
            } else {
                h.vt.torn_frames += 1;
                if h.vt.first_error.is_none() {
                    h.vt.first_error = Some(format!(
                        "truncated REPAINT payload ({} bytes < {})",
                        f.payload.len(),
                        frame::REPAINT_PREFIX
                    ));
                }
            }
            h.repaint_count += 1;
            h.last_repaint_at = Some(now);
            if h.first_repaint_after_live.is_none() {
                h.first_repaint_after_live = Some(now);
            }
        }
        ty::OUTPUT => {
            let h = st
                .handles
                .entry(f.stream)
                .or_insert_with(|| HandleState::new("", ""));
            h.order.on_output();
            if f.payload.len() >= frame::OUTPUT_PREFIX {
                let data = &f.payload[frame::OUTPUT_PREFIX..];
                h.vt.on_output(data);
                h.push_output(data);
            }
        }
        _ => {}
    }
    cvar.notify_all();
}

/// Direct 1.9 `g3d::Client` exercising `Op::Sync` on `mode: "none"` behind
/// `INPUT` and behind an open multi-chunk streaming `paste` (`more: true`).
pub struct DirectSyncResult {
    pub syncs_checked: u64,
    pub misordered: u64,
    pub first_error: Option<String>,
}

pub fn run_direct_sync_barrier_check(
    termd_sock: &Path,
    term_id: &str,
    viewer_tag: &str,
    rounds: u64,
) -> anyhow::Result<DirectSyncResult> {
    let mut c = g3d::Client::connect(termd_sock, "load-direct-sync")?;
    c.set_read_timeout(Some(Duration::from_secs(10)))?;

    let sub: SubscribeReply = c.request(Op::Subscribe(Subscribe {
        id: term_id.to_string(),
        mode: Mode::None,
        role: Role::Attach,
        history_rows: None,
        flow: Some(Flow::Lossy),
        cols: None,
        rows: None,
        if_vacant: None,
        transient: None,
        lease: None,
        viewport: None,
        state_events: None,
        suspended: None,
        last_created_at: None,
    }))?;
    let handle = sub.handle;

    let mut res = DirectSyncResult {
        syncs_checked: 0,
        misordered: 0,
        first_error: None,
    };
    let mut last_seq = 0u64;

    // 1. Rapid INPUT + Op::Sync barriers on mode:"none".
    for i in 1..=rounds {
        let line = format!("IN:{viewer_tag}:{i}:sync\n");
        c.input(handle, line.as_bytes())?;
        let sr: SyncReply = c.request(Op::Sync(HandleOnly { handle }))?;
        res.syncs_checked += 1;
        if sr.seq < last_seq {
            res.misordered += 1;
            if res.first_error.is_none() {
                res.first_error =
                    Some(format!("Op::Sync seq regressed: {} < {}", sr.seq, last_seq));
            }
        }
        last_seq = sr.seq;
    }

    // 2. Streaming paste ordering barrier: start `paste { more: true }` on a second
    //    connection, pipeline `Op::Sync` on `c` (must NOT answer ahead of the open
    //    streaming paste!), then close the paste (`more: false`) and confirm `Op::Sync`
    //    replies strictly after the paste completes!
    let mut paster = g3d::Client::connect(termd_sock, "load-paster")?;
    paster.set_read_timeout(Some(Duration::from_secs(10)))?;
    let p_sub: SubscribeReply = paster.request(Op::Subscribe(Subscribe {
        id: term_id.to_string(),
        mode: Mode::None,
        role: Role::Attach,
        history_rows: None,
        flow: Some(Flow::Lossy),
        cols: None,
        rows: None,
        if_vacant: None,
        transient: None,
        lease: None,
        viewport: None,
        state_events: None,
        suspended: None,
        last_created_at: None,
    }))?;
    let p_handle = p_sub.handle;

    let part1 = format!("IN:{viewer_tag}:{}:", rounds + 1);
    let _: Value = paster.request(Op::Paste(Paste {
        handle: p_handle,
        text: part1,
        more: Some(true),
        allow_unsafe: Some(true),
    }))?;

    // Send Op::Sync on `c` while paster holds the streaming paste open.
    let sync_req = c.send_request(Op::Sync(HandleOnly { handle }))?;
    // Finish the paste on `paster` — its reply must finish cleanly, and `sync_req`
    // completes right behind it.
    let part2 = "streamed\n".to_string();
    let _: Value = paster.request(Op::Paste(Paste {
        handle: p_handle,
        text: part2,
        more: Some(false),
        allow_unsafe: Some(true),
    }))?;

    // Now read `c`'s Op::Sync reply.
    let deadline = Instant::now() + Duration::from_secs(10);
    let sync_reply = loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            bail!("timed out waiting for Op::Sync behind streaming paste");
        }
        c.set_read_timeout(Some(rem))?;
        let f = c.read_frame()?;
        if f.ty == ty::REPLY {
            let v: Value = serde_json::from_slice(&f.payload)?;
            if v["req"].as_u64() == Some(sync_req) {
                break v;
            }
        }
    };
    res.syncs_checked += 1;
    if sync_reply["ok"] != true {
        res.misordered += 1;
        if res.first_error.is_none() {
            res.first_error = Some(format!(
                "Op::Sync behind streaming paste failed: {sync_reply}"
            ));
        }
    } else if let Some(seq) = sync_reply["seq"].as_u64()
        && seq < last_seq
    {
        res.misordered += 1;
        if res.first_error.is_none() {
            res.first_error = Some(format!(
                "Op::Sync behind paste regressed seq {seq} < {last_seq}"
            ));
        }
    }

    Ok(res)
}

/// Real PTY running workspace-built `agent attach` (reusing `attach_cli.rs`'s POSIX PTY setup).
pub struct PtyAttachViewer {
    master: Option<File>,
    child: Option<Child>,
    first_output: std::sync::mpsc::Receiver<()>,
    drain: Option<JoinHandle<Vec<u8>>>,
}

impl PtyAttachViewer {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        agent_bin: &Path,
        g3d_bin: &Path,
        g3d_termd_bin: &Path,
        cfg_path: &Path,
        termd_dir: &Path,
        home_dir: &Path,
        host_name: &str,
        extra_args: &[&str],
        cols: u16,
        rows: u16,
    ) -> anyhow::Result<Self> {
        let mut path_env = std::ffi::OsString::new();
        if let Some(d) = g3d_bin.parent() {
            path_env.push(d.as_os_str());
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
            .env("AGENT_HOST", host_name)
            .env("RMUXAI_TERMD_NS", crate::topology::NS_AGENTS)
            .env("G3D_TERMD_DIR", termd_dir)
            .env(agent_termd::TEST_SERVER_ENV, termd_dir)
            .env("G3D_BIN", g3d_bin)
            .env("G3D_TERMD_BIN", g3d_termd_bin)
            .arg("--backend-config")
            .arg(cfg_path)
            .arg("attach")
            .args(extra_args);

        // SAFETY: standard POSIX PTY creation with checked return codes and O_CLOEXEC.
        let (master_fd, slave_fd) = unsafe {
            let m = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            if m < 0 {
                bail!("posix_openpt failed: {}", std::io::Error::last_os_error());
            }
            let master = OwnedFd::from_raw_fd(m);
            if libc::fcntl(master.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) != 0 {
                bail!("fcntl FD_CLOEXEC failed");
            }
            if libc::grantpt(master.as_raw_fd()) != 0 || libc::unlockpt(master.as_raw_fd()) != 0 {
                bail!("grantpt/unlockpt failed");
            }
            let name_ptr = libc::ptsname(master.as_raw_fd());
            if name_ptr.is_null() {
                bail!("ptsname returned null");
            }
            let name = CStr::from_ptr(name_ptr).to_owned();
            let s = libc::open(
                name.as_ptr(),
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
            );
            if s < 0 {
                bail!("open slave pty failed: {}", std::io::Error::last_os_error());
            }
            let slave = OwnedFd::from_raw_fd(s);
            let ws = libc::winsize {
                ws_row: rows,
                ws_col: cols,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            if libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &ws) != 0 {
                bail!("TIOCSWINSZ failed");
            }
            (master, slave)
        };

        let slave_in = slave_fd.try_clone()?;
        let slave_out = slave_fd.try_clone()?;
        cmd.stdin(Stdio::from(slave_in))
            .stdout(Stdio::from(slave_out))
            .stderr(Stdio::from(slave_fd));
        set_pdeathsig_on_child(&mut cmd);
        // SAFETY: async-signal-safe setsid + TIOCSCTTY before exec.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn().context("spawning agent attach on PTY")?;

        let master = File::from(master_fd);
        let mut reader = master.try_clone()?;
        let (first_tx, first_output) = std::sync::mpsc::channel();
        let drain = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let mut out = Vec::new();
            let mut signaled = false;
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        out.extend_from_slice(&buf[..n]);
                        if !signaled {
                            signaled = true;
                            let _ = first_tx.send(());
                        }
                    }
                }
            }
            out
        });

        Ok(Self {
            master: Some(master),
            child: Some(child),
            first_output,
            drain: Some(drain),
        })
    }

    pub fn wait_ready(&self, timeout: Duration) -> anyhow::Result<()> {
        self.first_output
            .recv_timeout(timeout)
            .map_err(|_| anyhow::anyhow!("timed out waiting for agent attach initial REPAINT"))
    }

    pub fn write_all(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        let m = self
            .master
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("PTY master closed"))?;
        m.write_all(bytes)?;
        m.flush()?;
        Ok(())
    }

    /// Sends `Ctrl-\ Ctrl-\` clean detach chord and waits for exit status.
    pub fn detach_and_wait(mut self) -> anyhow::Result<std::process::ExitStatus> {
        self.write_all(b"\x1c\x1c")?;
        self.wait_exit()
    }

    /// Sends `SIGKILL` (`kill -9`) to the attach process (testing 1.9 0-ms EOF restore).
    pub fn sigkill_and_wait(mut self) -> anyhow::Result<std::process::ExitStatus> {
        if let Some(ref mut c) = self.child {
            let _ = c.kill();
        }
        self.wait_exit()
    }

    pub fn wait_exit(mut self) -> anyhow::Result<std::process::ExitStatus> {
        let mut c = self
            .child
            .take()
            .ok_or_else(|| anyhow::anyhow!("child already waited"))?;
        let st = c.wait()?;
        self.master.take();
        if let Some(t) = self.drain.take() {
            let _ = t.join();
        }
        Ok(st)
    }
}

impl Drop for PtyAttachViewer {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        self.master.take();
        if let Some(t) = self.drain.take() {
            let _ = t.join();
        }
    }
}
