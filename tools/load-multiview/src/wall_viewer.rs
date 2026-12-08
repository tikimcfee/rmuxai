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
//!   `{"ev":"reply","cmd":"...","id":"...","ok":true,"error":null}`

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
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
    pub generation: u64,
    pub cells_cleared_on_drop: bool,
    pub last_live_at: Option<Instant>,
    pub first_repaint_after_live: Option<Instant>,
    pub last_ended_at: Option<Instant>,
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
            let _ = BufReader::new(stderr).read_line(&mut s);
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
                                    if next == "reconnecting" || next == "lost" || next == "ended" {
                                        if v["cells_cleared"].as_bool() == Some(true) {
                                            p.cells_cleared_on_drop = true;
                                        }
                                        if next == "ended" {
                                            p.last_ended_at = Some(now);
                                        }
                                    } else if next == "live" {
                                        p.last_live_at = Some(now);
                                        p.first_repaint_after_live = None;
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
                                    p.vt_errors += v["vt_errors"].as_u64().unwrap_or(0);
                                    if p.first_repaint_after_live.is_none() {
                                        p.first_repaint_after_live = Some(now);
                                    }
                                }
                            }
                            Some("reply") => {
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
                bail!("wall-viewer {} timed out waiting on {id}", self.viewer_id);
            }
            let (g, _) = cvar.wait_timeout(st, rem).unwrap();
            st = g;
        }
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
                        let mut o = out.lock().unwrap();
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"conn_state","id":id,"state":"live","generation":generation,"cells_cleared":false})
                        );
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"repaint_applied","id":id,"cols":cols,"rows":rows,"generation":generation,"vt_errors":0})
                        );
                        let _ = writeln!(
                            o,
                            "{}",
                            json!({"ev":"reply","cmd":"subscribe","id":id,"ok":true})
                        );
                        let _ = o.flush();

                        // Forward subsequent state/repaint changes for this handle.
                        let v_cl = Arc::clone(&viewer);
                        let o_cl = Arc::clone(&out);
                        let id_cl = id.clone();
                        watchers.push(std::thread::spawn(move || {
                            let mut last_phase = LinkPhase::Pending;
                            let mut last_repaints = 1u64;
                            loop {
                                let res = v_cl.wait_handle(h, Duration::from_secs(60), |hs| {
                                    if hs.link != last_phase || hs.repaint_count != last_repaints {
                                        Some((
                                            hs.link.clone(),
                                            hs.repaint_count,
                                            hs.cols,
                                            hs.rows,
                                            hs.vt.torn_frames,
                                        ))
                                    } else {
                                        None
                                    }
                                });
                                let Ok((phase, repaints, cols, rows, torn)) = res else {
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
            Some("unsubscribe") => {
                let id = cmd["id"].as_str().unwrap_or("");
                if let Some(h) = id_to_handle.remove(id) {
                    let _ = viewer.unsubscribe(h);
                }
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
