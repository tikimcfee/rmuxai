//! Subprocess wall-viewer seam (`--wall-viewer-cmd`) ready for `glyph3d-rs`
//! `termd-client` / `term-session` once `t130-t132` land, plus a built-in
//! `--mock-wall-viewer` shim speaking the exact JSONL v1 protocol over [`MuxViewer`].
//!
//! Protocol v1 (newline-delimited JSON on stdin/stdout):
//! - Harness -> Viewer (stdin):
//!   `{"cmd":"subscribe","id":"...","role":"attach"}`
//!   `{"cmd":"take","id":"...","cols":90,"rows":28,"transient":true,"if_vacant":true,"lease":null}`
//!   `{"cmd":"release","id":"..."}`
//!   `{"cmd":"resize","id":"...","cols":100,"rows":30}`
//!   `{"cmd":"input","id":"...","text":"..."}`
//!   `{"cmd":"mouse","id":"...","action":"press","button":"left","col":2.0,"row":1.0}`
//!   `{"cmd":"panel_visibility","id":"...","visible":false}`
//!   `{"cmd":"probe","reason":"wake"}`
//!   `{"cmd":"unsubscribe","id":"..."}`
//!   `{"cmd":"shutdown"}`
//! - Viewer -> Harness (stdout):
//!   `{"ev":"ready","viewer_id":"...","pid":123,"protocol":1}`
//!   `{"ev":"conn_state","id":"...","state":"live|reconnecting|lost|ended","reason":...,"instance":...,"generation":...,"cells_cleared":true,"ended_at_ms":...,"ended_at_approx":...}`
//!   `{"ev":"repaint_applied","id":"...","cols":120,"rows":36,"generation":1,"vt_errors":0}`
//!   `{"ev":"role","id":"...","role":"own|attach|watch","owner":...,"reason":...}`
//!   `{"ev":"owner","id":"...","owner":{"conn":1,"client":"...","transient":false}|null}`
//!   `{"ev":"size","id":"...","cols":120,"rows":36}`
//!   `{"ev":"reply","cmd":"...","id":"...","ok":true,"error":null}`

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use serde_json::{Value, json};

use crate::topology::set_pdeathsig_on_child;
use crate::viewer::MuxViewer;
use crate::vt::LinkPhase;

pub const PROTOCOL_VERSION: u32 = 1;

/// Per-panel telemetry recorded from an external (or mock) wall-viewer subprocess.
#[derive(Clone, Debug, Default)]
pub struct WallPanelState {
    pub state: String,
    pub reason: Option<String>,
    pub instance: String,
    pub generation: u64,
    pub cols: u16,
    pub rows: u16,
    pub role: String,
    pub role_events: u64,
    pub owner: Option<Value>,
    pub owner_events: u64,
    pub size_events: u64,
    pub cells_cleared_on_drop: bool,
    pub last_live_at: Option<Instant>,
    pub first_repaint_after_live: Option<Instant>,
    pub last_repaint_at: Option<Instant>,
    pub last_ended_at: Option<Instant>,
    pub ended_at_ms: Option<u64>,
    pub ended_at_approx: bool,
    pub vt_errors: u64,
    pub repaints: u64,
}

#[derive(Default)]
struct WallShared {
    ready: bool,
    panels: HashMap<String, WallPanelState>,
    replies: Vec<Value>,
    closed: bool,
}

/// Handle to a spawned `--wall-viewer-cmd` subprocess (or `--mock-wall-viewer`).
pub struct WallViewerClient {
    pub viewer_id: String,
    pub pid: u32,
    stdin: Mutex<Option<ChildStdin>>,
    shared: Arc<(Mutex<WallShared>, Condvar)>,
    child: Option<Child>,
    reader: Option<JoinHandle<()>>,
    stderr_drain: Option<JoinHandle<String>>,
}

impl WallViewerClient {
    pub fn spawn(
        cmd_bin: &Path,
        extra_args: &[&str],
        viewer_id: &str,
        mux_sock: &Path,
        termd_dir: &Path,
    ) -> anyhow::Result<Self> {
        let mut cmd = Command::new(cmd_bin);
        cmd.args(extra_args)
            .arg("--mux-socket")
            .arg(mux_sock)
            .arg("--termd-dir")
            .arg(termd_dir)
            .arg("--viewer-id")
            .arg(viewer_id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        set_pdeathsig_on_child(&mut cmd);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawning wall-viewer {}", cmd_bin.display()))?;
        let pid = child.id();
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("stdout pipe");
        let stderr = child.stderr.take().expect("stderr pipe");

        let stderr_drain = std::thread::spawn(move || {
            let mut s = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut s);
            s
        });

        let shared = Arc::new((Mutex::new(WallShared::default()), Condvar::new()));
        let sh_cl = Arc::clone(&shared);
        let reader = std::thread::spawn(move || {
            let mut br = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match br.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let now = Instant::now();
                        let Ok(v) = serde_json::from_str::<Value>(line.trim()) else {
                            continue;
                        };
                        let (lock, cvar) = &*sh_cl;
                        let mut st = lock.lock().unwrap();
                        match v["ev"].as_str() {
                            Some("ready") => {
                                st.ready = true;
                            }
                            Some("conn_state") => {
                                if let Some(id) = v["id"].as_str() {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    let next = v["state"].as_str().unwrap_or("").to_string();
                                    p.reason = v["reason"].as_str().map(str::to_string);
                                    if next == "reconnecting" || next == "lost" || next == "ended" {
                                        if v["cells_cleared"].as_bool() == Some(true) {
                                            p.cells_cleared_on_drop = true;
                                        }
                                        if next == "ended" {
                                            p.last_ended_at = Some(now);
                                            p.ended_at_ms = v["ended_at_ms"].as_u64();
                                            p.ended_at_approx =
                                                v["ended_at_approx"].as_bool().unwrap_or(true);
                                        }
                                    } else if next == "live" {
                                        p.last_live_at = Some(now);
                                        p.first_repaint_after_live = None;
                                        if let Some(inst) = v["instance"].as_str() {
                                            p.instance = inst.to_string();
                                        }
                                        if let Some(g) = v["generation"].as_u64() {
                                            p.generation = g;
                                        }
                                    }
                                    p.state = next;
                                }
                            }
                            Some("repaint_applied") => {
                                if let Some(id) = v["id"].as_str() {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    p.repaints += 1;
                                    if let Some(c) = v["cols"].as_u64()
                                        && c > 0
                                    {
                                        p.cols = c as u16;
                                    }
                                    if let Some(r) = v["rows"].as_u64()
                                        && r > 0
                                    {
                                        p.rows = r as u16;
                                    }
                                    if let Some(g) = v["generation"].as_u64()
                                        && g > 0
                                    {
                                        p.generation = g;
                                    }
                                    p.vt_errors += v["vt_errors"].as_u64().unwrap_or(0);
                                    p.last_repaint_at = Some(now);
                                    if p.first_repaint_after_live.is_none() {
                                        p.first_repaint_after_live = Some(now);
                                    }
                                }
                            }
                            Some("role") => {
                                if let Some(id) = v["id"].as_str() {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    if let Some(r) = v["role"].as_str() {
                                        p.role = r.to_string();
                                    }
                                    p.role_events += 1;
                                }
                            }
                            Some("owner") => {
                                if let Some(id) = v["id"].as_str() {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    p.owner = v.get("owner").filter(|o| !o.is_null()).cloned();
                                    p.owner_events += 1;
                                }
                            }
                            Some("size") => {
                                if let Some(id) = v["id"].as_str() {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    if let Some(c) = v["cols"].as_u64() {
                                        p.cols = c as u16;
                                    }
                                    if let Some(r) = v["rows"].as_u64() {
                                        p.rows = r as u16;
                                    }
                                    p.size_events += 1;
                                }
                            }
                            Some("reply") => {
                                if let (Some(id), Some(r)) = (v["id"].as_str(), v["role"].as_str())
                                    && v["ok"] == true
                                {
                                    let p = st.panels.entry(id.to_string()).or_default();
                                    if !r.is_empty() {
                                        p.role = r.to_string();
                                    }
                                }
                                st.replies.push(v);
                            }
                            _ => {}
                        }
                        cvar.notify_all();
                    }
                }
            }
            let (lock, cvar) = &*sh_cl;
            lock.lock().unwrap().closed = true;
            cvar.notify_all();
        });

        let client = Self {
            viewer_id: viewer_id.to_string(),
            pid,
            stdin: Mutex::new(stdin),
            shared,
            child: Some(child),
            reader: Some(reader),
            stderr_drain: Some(stderr_drain),
        };
        client.wait_ready(Duration::from_secs(15))?;
        Ok(client)
    }

    fn wait_ready(&self, timeout: Duration) -> anyhow::Result<()> {
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut st = lock.lock().unwrap();
        loop {
            if st.ready {
                return Ok(());
            }
            if st.closed {
                bail!("wall-viewer {} closed before ready", self.viewer_id);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("timed out waiting for wall-viewer {} ready", self.viewer_id);
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn send_cmd(&self, cmd: &Value) -> anyhow::Result<()> {
        let mut guard = self.stdin.lock().unwrap();
        let Some(ref mut sin) = *guard else {
            bail!("wall-viewer {} stdin closed", self.viewer_id);
        };
        writeln!(sin, "{cmd}")?;
        sin.flush()?;
        Ok(())
    }

    pub fn wait_panel<R>(
        &self,
        id: &str,
        timeout: Duration,
        mut pred: impl FnMut(&WallPanelState) -> Option<R>,
    ) -> anyhow::Result<R> {
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut st = lock.lock().unwrap();
        loop {
            if let Some(p) = st.panels.get(id)
                && let Some(val) = pred(p)
            {
                return Ok(val);
            }
            if st.closed {
                bail!("wall-viewer {} closed waiting on {id}", self.viewer_id);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                let diag = st.panels.get(id).cloned();
                bail!(
                    "wall-viewer {} timed out waiting on {id} (state={diag:?})",
                    self.viewer_id
                );
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn send_and_wait_reply(&self, cmd: &Value, timeout: Duration) -> anyhow::Result<Value> {
        let want_cmd = cmd["cmd"].as_str().unwrap_or("").to_string();
        let want_id = cmd.get("id").and_then(Value::as_str).map(str::to_string);
        self.send_cmd(cmd)?;
        let (lock, cvar) = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut st = lock.lock().unwrap();
        loop {
            if let Some(pos) = st.replies.iter().position(|r| {
                r["cmd"].as_str() == Some(want_cmd.as_str())
                    && match &want_id {
                        Some(id) => r.get("id").and_then(Value::as_str) == Some(id.as_str()),
                        None => true,
                    }
            }) {
                return Ok(st.replies.remove(pos));
            }
            if st.closed {
                bail!(
                    "wall-viewer {} closed waiting for reply to {want_cmd} ({want_id:?})",
                    self.viewer_id
                );
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!(
                    "wall-viewer {} timed out waiting for reply to {want_cmd} ({want_id:?})",
                    self.viewer_id
                );
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
    }

    pub fn panel_snapshot(&self, id: &str) -> Option<WallPanelState> {
        self.shared.0.lock().unwrap().panels.get(id).cloned()
    }

    pub fn all_panels(&self) -> HashMap<String, WallPanelState> {
        self.shared.0.lock().unwrap().panels.clone()
    }

    pub fn total_vt_errors(&self) -> u64 {
        self.shared
            .0
            .lock()
            .unwrap()
            .panels
            .values()
            .map(|p| p.vt_errors)
            .sum()
    }

    pub fn total_repaints(&self) -> u64 {
        self.shared
            .0
            .lock()
            .unwrap()
            .panels
            .values()
            .map(|p| p.repaints)
            .sum()
    }

    pub fn shutdown(&mut self) {
        let _ = self.send_cmd(&json!({"cmd": "shutdown"}));
        self.stdin.lock().unwrap().take();
        if let Some(mut c) = self.child.take() {
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut exited = false;
            while Instant::now() < deadline {
                if let Ok(Some(_)) = c.try_wait() {
                    exited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            if !exited {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
        if let Some(t) = self.reader.take() {
            let _ = t.join();
        }
        if let Some(t) = self.stderr_drain.take() {
            let _ = t.join();
        }
    }
}

impl Drop for WallViewerClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Built-in `--mock-wall-viewer` implementation speaking JSONL v1 over [`MuxViewer`]
/// so the wall-viewer seam is exercised end-to-end before `glyph3d-rs` `t132` plugs in.
pub fn run_mock(viewer_id: &str, mux_sock: &Path) -> anyhow::Result<i32> {
    let viewer = Arc::new(MuxViewer::connect(viewer_id, "mock-wall", mux_sock)?);
    let out = Arc::new(Mutex::new(std::io::stdout()));
    {
        let mut o = out.lock().unwrap();
        writeln!(
            o,
            "{}",
            json!({
                "ev": "ready",
                "viewer_id": viewer_id,
                "pid": std::process::id(),
                "protocol": PROTOCOL_VERSION,
            })
        )?;
        o.flush()?;
    }

    let mut id_to_handle: HashMap<String, u32> = HashMap::new();
    let mut watchers: Vec<JoinHandle<()>> = Vec::new();
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(cmd) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match cmd["cmd"].as_str() {
            Some("subscribe") => {
                let id = cmd["id"].as_str().unwrap_or("").to_string();
                let role = cmd["role"].as_str().unwrap_or("attach");
                match viewer.subscribe(&id, role) {
                    Ok((h, rep)) => {
                        id_to_handle.insert(id.clone(), h);
                        let generation = rep["generation"].as_u64().unwrap_or(1);
                        let cols = rep["cols"].as_u64().unwrap_or(0);
                        let rows = rep["rows"].as_u64().unwrap_or(0);
                        let granted_role = rep["role"].as_str().unwrap_or(role);
                        let (init_phase, init_repaints, init_roles, init_owners, init_sizes) =
                            viewer
                                .handle_snapshot(h, |hs| {
                                    (
                                        hs.link.clone(),
                                        hs.repaint_count,
                                        hs.role_events.len(),
                                        hs.owner_events.len(),
                                        hs.size_events.len(),
                                    )
                                })
                                .unwrap_or((LinkPhase::Pending, 1, 0, 0, 0));
                        let init_inst = match &init_phase {
                            LinkPhase::Live { instance, .. } => instance.clone(),
                            _ => String::new(),
                        };
                        let mut o = out.lock().unwrap();
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"conn_state","id":id,"state":"live","instance":init_inst,"generation":generation,"cells_cleared":false})
                        );
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"repaint_applied","id":id,"cols":cols,"rows":rows,"generation":generation,"vt_errors":0})
                        );
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"subscribe","id":id,"ok":true,"role":granted_role})
                        );
                        let _ = o.flush();

                        // Forward subsequent state/repaint/role/owner/size changes for this handle.
                        let v_cl = Arc::clone(&viewer);
                        let o_cl = Arc::clone(&out);
                        let id_cl = id.clone();
                        watchers.push(std::thread::spawn(move || {
                            let mut last_phase = init_phase;
                            let mut last_repaints = init_repaints;
                            let mut last_roles = init_roles;
                            let mut last_owners = init_owners;
                            let mut last_sizes = init_sizes;
                            loop {
                                let res = v_cl.wait_handle(h, Duration::from_secs(60), |hs| {
                                    if hs.link != last_phase
                                        || hs.repaint_count != last_repaints
                                        || hs.role_events.len() != last_roles
                                        || hs.owner_events.len() != last_owners
                                        || hs.size_events.len() != last_sizes
                                    {
                                        let new_roles: Vec<(String, Option<String>)> = hs
                                            .role_events[last_roles..]
                                            .iter()
                                            .map(|(r, reason, _)| (r.clone(), reason.clone()))
                                            .collect();
                                        let new_owners: Vec<Option<Value>> = hs
                                            .owner_events[last_owners..]
                                            .iter()
                                            .map(|(o, _)| o.clone())
                                            .collect();
                                        let new_sizes: Vec<(u16, u16)> = hs
                                            .size_events[last_sizes..]
                                            .iter()
                                            .map(|(c, r, _)| (*c, *r))
                                            .collect();
                                        Some((
                                            hs.link.clone(),
                                            hs.repaint_count,
                                            hs.cols,
                                            hs.rows,
                                            hs.vt.torn_frames,
                                            new_roles,
                                            new_owners,
                                            new_sizes,
                                        ))
                                    } else {
                                        None
                                    }
                                });
                                let Ok((
                                    phase,
                                    repaints,
                                    cols,
                                    rows,
                                    torn,
                                    new_roles,
                                    new_owners,
                                    new_sizes,
                                )) = res
                                else {
                                    break;
                                };
                                let mut o = o_cl.lock().unwrap();
                                if phase != last_phase {
                                    let ev = match &phase {
                                        LinkPhase::Live { instance, generation } => json!({
                                            "ev":"conn_state","id":id_cl,"state":"live",
                                            "instance":instance,"generation":generation,"cells_cleared":false
                                        }),
                                        LinkPhase::Reconnecting { reason } => json!({
                                            "ev":"conn_state","id":id_cl,"state":"reconnecting",
                                            "reason":reason,"cells_cleared":true
                                        }),
                                        LinkPhase::Lost { reason } => json!({
                                            "ev":"conn_state","id":id_cl,"state":"lost",
                                            "reason":reason,"cells_cleared":true
                                        }),
                                        LinkPhase::Ended { ended_at_ms, ended_at_approx } => json!({
                                            "ev":"conn_state","id":id_cl,"state":"ended",
                                            "ended_at_ms":ended_at_ms,"ended_at_approx":ended_at_approx,"cells_cleared":true
                                        }),
                                        LinkPhase::Pending => json!({}),
                                    };
                                    if ev.get("ev").is_some() {
                                        let _ = writeln!(o, "{ev}");
                                    }
                                    last_phase = phase;
                                }
                                for (r, reason) in &new_roles {
                                    let _ = writeln!(
                                        o,
                                        "{}",
                                        json!({"ev":"role","id":id_cl,"role":r,"reason":reason})
                                    );
                                }
                                last_roles += new_roles.len();
                                for owner in &new_owners {
                                    let _ = writeln!(
                                        o,
                                        "{}",
                                        json!({"ev":"owner","id":id_cl,"owner":owner})
                                    );
                                }
                                last_owners += new_owners.len();
                                for &(c, r) in &new_sizes {
                                    let _ = writeln!(
                                        o,
                                        "{}",
                                        json!({"ev":"size","id":id_cl,"cols":c,"rows":r})
                                    );
                                }
                                last_sizes += new_sizes.len();
                                if repaints != last_repaints {
                                    let generation = match &last_phase {
                                        LinkPhase::Live { generation, .. } => *generation,
                                        _ => 0,
                                    };
                                    let _ = writeln!(
                                        o,
                                        "{}",
                                        json!({"ev":"repaint_applied","id":id_cl,"cols":cols,"rows":rows,"generation":generation,"vt_errors":torn})
                                    );
                                    last_repaints = repaints;
                                }
                                let _ = o.flush();
                            }
                        }));
                    }
                    Err(e) => {
                        let mut o = out.lock().unwrap();
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"subscribe","id":id,"ok":false,"error":e.to_string()})
                        );
                        let _ = o.flush();
                    }
                }
            }
            Some("take") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let cols = cmd["cols"].as_u64().map(|n| n as u16);
                let rows = cmd["rows"].as_u64().map(|n| n as u16);
                let if_vacant = cmd["if_vacant"].as_bool().unwrap_or(false);
                let transient = cmd["transient"].as_bool().unwrap_or(false);
                let lease = cmd["lease"].as_str();
                let recall = cmd["recall"].as_bool().unwrap_or(false);
                let rep = id_to_handle
                    .get(id)
                    .map(|&h| viewer.take(h, cols, rows, if_vacant, transient, lease, recall));
                let mut o = out.lock().unwrap();
                match rep {
                    Some(Ok(v)) if v["ok"] == true => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"take","id":id,"ok":true,"role":v["role"],"lease":v["lease"]})
                        );
                    }
                    Some(Ok(v)) => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"take","id":id,"ok":false,"error":v["error"]})
                        );
                    }
                    Some(Err(e)) => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"take","id":id,"ok":false,"error":e.to_string()})
                        );
                    }
                    None => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"take","id":id,"ok":false,"error":"not_subscribed"})
                        );
                    }
                }
                let _ = o.flush();
            }
            Some("release") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let restore = match (cmd["cols"].as_u64(), cmd["rows"].as_u64()) {
                    (Some(c), Some(r)) => Some((c as u16, r as u16)),
                    _ => None,
                };
                let rep = id_to_handle.get(id).map(|&h| viewer.release(h, restore));
                let mut o = out.lock().unwrap();
                match rep {
                    Some(Ok(v)) if v["ok"] == true => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"release","id":id,"ok":true,"role":"attach"})
                        );
                    }
                    Some(Ok(v)) => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"release","id":id,"ok":false,"error":v["error"]})
                        );
                    }
                    Some(Err(e)) => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"release","id":id,"ok":false,"error":e.to_string()})
                        );
                    }
                    None => {
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"release","id":id,"ok":false,"error":"not_subscribed"})
                        );
                    }
                }
                let _ = o.flush();
            }
            Some("resize") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let cols = cmd["cols"].as_u64().unwrap_or(0) as u16;
                let rows = cmd["rows"].as_u64().unwrap_or(0) as u16;
                let ok = id_to_handle
                    .get(id)
                    .is_some_and(|&h| viewer.resize(h, cols, rows).is_ok_and(|v| v["ok"] == true));
                let mut o = out.lock().unwrap();
                let _ = writeln!(
                    o,
                    "{}",
                    json!({"ev":"reply","cmd":"resize","id":id,"ok":ok})
                );
                let _ = o.flush();
            }
            Some("panel_visibility") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let visible = cmd["visible"].as_bool().unwrap_or(true);
                let mut new_role: Option<&str> = None;
                let ok = if let Some(&h) = id_to_handle.get(id) {
                    if !visible {
                        // Mock panel_hidden releases transient ownership if held.
                        if viewer.release(h, None).is_ok_and(|v| v["ok"] == true) {
                            new_role = Some("attach");
                        }
                        true
                    } else {
                        viewer.repaint(h).is_ok()
                    }
                } else {
                    false
                };
                let mut o = out.lock().unwrap();
                let mut rep = json!({"ev":"reply","cmd":"panel_visibility","id":id,"ok":ok,"visible":visible});
                if let Some(r) = new_role {
                    rep["role"] = json!(r);
                }
                let _ = writeln!(o, "{rep}");
                let _ = o.flush();
            }
            Some("probe") => {
                let reason = cmd["reason"].as_str().unwrap_or("wake");
                let ok = viewer.probe(reason).is_ok();
                let mut o = out.lock().unwrap();
                let _ = writeln!(o, "{}", json!({"ev":"reply","cmd":"probe","ok":ok}));
                let _ = o.flush();
            }
            Some("input") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let text = cmd["text"].as_str().unwrap_or("");
                let ok = id_to_handle
                    .get(id)
                    .is_some_and(|&h| viewer.send_input(h, text.as_bytes()).is_ok());
                let mut o = out.lock().unwrap();
                let _ = writeln!(o, "{}", json!({"ev":"reply","cmd":"input","id":id,"ok":ok}));
                let _ = o.flush();
            }
            Some("mouse") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let action = cmd["action"].as_str().unwrap_or("press");
                let button = cmd["button"].as_str().unwrap_or("left");
                let col = cmd["col"].as_f64().unwrap_or(0.0);
                let row = cmd["row"].as_f64().unwrap_or(0.0);
                let ok = id_to_handle.get(id).is_some_and(|&h| {
                    viewer
                        .mouse(h, action, button, col, row)
                        .is_ok_and(|v| v["ok"] == true)
                });
                let mut o = out.lock().unwrap();
                let _ = writeln!(o, "{}", json!({"ev":"reply","cmd":"mouse","id":id,"ok":ok}));
                let _ = o.flush();
            }
            Some("unsubscribe") => {
                let id = cmd["id"].as_str().unwrap_or("");
                let ok = if let Some(h) = id_to_handle.remove(id) {
                    viewer.unsubscribe(h).is_ok()
                } else {
                    false
                };
                let mut o = out.lock().unwrap();
                let _ = writeln!(
                    o,
                    "{}",
                    json!({"ev":"reply","cmd":"unsubscribe","id":id,"ok":ok})
                );
                let _ = o.flush();
            }
            Some("shutdown") => break,
            _ => {}
        }
    }

    drop(viewer);
    for w in watchers {
        let _ = w.join();
    }
    Ok(0)
}
