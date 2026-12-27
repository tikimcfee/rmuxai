//! Minimal, event-driven JSON-RPC 2.0 LSP client over stdio supporting
//! `lspmux` (shared warm `rust-analyzer`) with direct `rust-analyzer` fallback.
//!
//! Architecture:
//! - Dedicated writer thread consumes an `mpsc` channel, so the reader thread
//!   can reply to server-to-client requests without risking bidirectional pipe
//!   deadlocks, and dropping the channel closes `stdin` cleanly on shutdown.
//! - Dedicated reader thread dispatches responses, caches `publishDiagnostics`,
//!   and signals a `Condvar` on `experimental/serverStatus` and `$/progress`.
//! - All public column coordinates are 1-indexed Unicode character offsets;
//!   UTF-16 conversion happens strictly at the LSP wire boundary.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};

use crate::workspace::{is_ephemeral_tmp_root, path_to_uri, uri_to_path};

/// How [`LspClient`] chooses between `lspmux` and a direct language server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LspMode {
    /// Try `lspmux client` if `lspmux` is installed and reachable; fall back to
    /// spawning `rust-analyzer` directly if unavailable or if `lspmux` fails.
    #[default]
    Auto,
    /// Connect strictly via `lspmux`; fail instead of spawning a cold direct
    /// `rust-analyzer` process.
    Lspmux,
    /// Always spawn `rust-analyzer` directly (isolated; ideal for tests).
    Direct,
    /// Never spawn an LSP server (syntax/cargo/git only).
    Off,
}

/// Which backend is actually serving this [`LspClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    Lspmux,
    Direct,
}

impl BackendKind {
    pub fn as_str(self) -> &'static str {
        match self {
            BackendKind::Lspmux => "lspmux",
            BackendKind::Direct => "rust-analyzer",
        }
    }
}

/// A 1-indexed source location returned by LSP (columns in Unicode chars).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Location {
    pub path: PathBuf,
    pub start_line: u32,
    pub start_col: u32,
    pub end_line: u32,
    pub end_col: u32,
}

/// A workspace symbol hit from `workspace/symbol`.
#[derive(Debug, Clone)]
pub struct WorkspaceSymbol {
    pub name: String,
    pub kind: String,
    pub container: String,
    pub location: Location,
}

/// A hierarchical symbol from `textDocument/documentSymbol` (1-indexed lines & char cols).
#[derive(Debug, Clone)]
pub struct DocSymbol {
    pub name: String,
    pub detail: String,
    pub kind: String,
    pub start_line: u32,
    pub end_line: u32,
    pub sel_line: u32,
    pub sel_col: u32,
    pub children: Vec<DocSymbol>,
}

/// One incoming/outgoing call from `callHierarchy/*` (1-indexed line & char col).
#[derive(Debug, Clone)]
pub struct CallSite {
    pub name: String,
    pub kind: String,
    pub detail: String,
    pub path: PathBuf,
    pub line: u32,
    pub col: u32,
}

#[derive(Default)]
struct SharedState {
    pending: HashMap<i64, mpsc::Sender<Result<Value>>>,
    diagnostics: HashMap<String, Vec<Value>>,
    active_progress: HashSet<String>,
    quiescent: Option<bool>,
    seen_busy: bool,
    closed: bool,
}

struct OpenedDoc {
    version: i32,
    text: String,
}

/// Active LSP client session bound to one workspace root.
pub struct LspClient {
    root: PathBuf,
    backend: BackendKind,
    next_id: AtomicI64,
    writer_tx: Option<mpsc::Sender<Option<Value>>>,
    state: Arc<(Mutex<SharedState>, Condvar)>,
    opened: HashMap<String, OpenedDoc>,
    child: Option<Child>,
    reader: Option<JoinHandle<()>>,
    writer: Option<JoinHandle<()>>,
    timeout: Duration,
}

impl LspClient {
    /// Connects to `lspmux` (when `mode == Auto` and reachable) or spawns
    /// `rust-analyzer` directly for `root`. In `Auto` mode, falls back cleanly
    /// to direct `rust-analyzer` if `lspmux` fails to connect or initialize.
    ///
    /// In `Auto` and `Lspmux` modes, refuses ephemeral temporary roots (see
    /// [`is_ephemeral_tmp_root`]) so `lspmux` / `rust-analyzer` is never
    /// cold-started on scratch directories. `LspMode::Direct` remains allowed
    /// everywhere.
    pub fn start(root: &Path, mode: LspMode, timeout: Duration) -> Result<Self> {
        if mode == LspMode::Off {
            bail!("LSP is disabled");
        }
        let root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        if refuses_ephemeral_root(mode, &root) {
            let mode_label = match mode {
                LspMode::Auto => "auto",
                LspMode::Lspmux => "lspmux",
                _ => unreachable!(),
            };
            bail!(
                "skipping LSP ({mode_label}) for ephemeral temp root {}: run on a standing checkout instead, or pass --direct",
                root.display()
            );
        }
        match mode {
            LspMode::Auto => {
                if lspmux_reachable()
                    && let Ok(client) = Self::spawn_backend(&root, BackendKind::Lspmux, timeout)
                {
                    return Ok(client);
                }
                Self::spawn_backend(&root, BackendKind::Direct, timeout)
            }
            LspMode::Lspmux => {
                if !lspmux_reachable() {
                    bail!("lspmux is not reachable");
                }
                Self::spawn_backend(&root, BackendKind::Lspmux, timeout)
            }
            LspMode::Direct => Self::spawn_backend(&root, BackendKind::Direct, timeout),
            LspMode::Off => unreachable!(),
        }
    }

    fn spawn_backend(root: &Path, backend: BackendKind, timeout: Duration) -> Result<Self> {
        let mut cmd = match backend {
            BackendKind::Lspmux => {
                let mut c = Command::new("lspmux");
                c.args(["client", "--server-path", "rust-analyzer"]);
                c
            }
            BackendKind::Direct => Command::new("rust-analyzer"),
        };
        cmd.current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = cmd
            .spawn()
            .with_context(|| format!("spawning {}", backend.as_str()))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("failed to capture LSP stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("failed to capture LSP stdout"))?;

        let (writer_tx, writer_rx) = mpsc::channel::<Option<Value>>();
        let writer = std::thread::Builder::new()
            .name("agent-code-lsp-writer".into())
            .spawn(move || write_loop(stdin, writer_rx))
            .context("spawning LSP writer thread")?;

        let state = Arc::new((Mutex::new(SharedState::default()), Condvar::new()));
        let reader_tx = writer_tx.clone();
        let reader_state = Arc::clone(&state);
        let reader = std::thread::Builder::new()
            .name("agent-code-lsp-reader".into())
            .spawn(move || read_loop(stdout, reader_tx, reader_state))
            .context("spawning LSP reader thread")?;

        let client = LspClient {
            root: root.to_path_buf(),
            backend,
            next_id: AtomicI64::new(1),
            writer_tx: Some(writer_tx),
            state,
            opened: HashMap::new(),
            child: Some(child),
            reader: Some(reader),
            writer: Some(writer),
            timeout,
        };
        client.initialize()?;
        Ok(client)
    }

    pub fn backend(&self) -> BackendKind {
        self.backend
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Returns true if the underlying LSP server pipe has closed.
    pub fn is_closed(&self) -> bool {
        let (lock, _) = &*self.state;
        lock.lock().unwrap_or_else(|e| e.into_inner()).closed
    }

    fn initialize(&self) -> Result<()> {
        let root_uri = path_to_uri(&self.root);
        let root_name = self
            .root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("workspace");
        let params = json!({
            "processId": std::process::id(),
            "clientInfo": { "name": "agent-code", "version": env!("CARGO_PKG_VERSION") },
            "rootUri": root_uri,
            "workspaceFolders": [{ "uri": root_uri, "name": root_name }],
            "capabilities": {
                "window": { "workDoneProgress": true },
                "experimental": { "serverStatusNotification": true },
                "workspace": {
                    "symbol": { "symbolKind": { "valueSet": (1..=26).collect::<Vec<_>>() } },
                    "configuration": true
                },
                "textDocument": {
                    "synchronization": { "didSave": true },
                    "documentSymbol": { "hierarchicalDocumentSymbolSupport": true },
                    "definition": { "linkSupport": true },
                    "implementation": { "linkSupport": true },
                    "references": {},
                    "hover": { "contentFormat": ["markdown", "plaintext"] },
                    "callHierarchy": {},
                    "publishDiagnostics": { "relatedInformation": true },
                    "diagnostic": {}
                }
            },
            "initializationOptions": {
                "checkOnSave": false,
                "procMacro": { "enable": true },
                "cargo": { "buildScripts": { "enable": true } }
            }
        });
        let _ = self.request("initialize", params, self.timeout)?;
        self.notify("initialized", json!({}))?;
        self.wait_ready(self.timeout)?;
        Ok(())
    }

    /// Queries `rust-analyzer/analyzerStatus` to distinguish an already-loaded
    /// workspace (`Loaded`), a cold/busy server (`Loading` — including timeouts
    /// or transient cancellations while switching workspaces), and a server
    /// that does not implement the extension (`Unsupported` on `-32601`).
    fn probe_analyzer_status(&self, timeout: Duration) -> AnalyzerProbe {
        match self.request("rust-analyzer/analyzerStatus", json!({}), timeout) {
            Ok(v) => match v.as_str() {
                Some(s) if analyzer_status_is_loaded(s) => AnalyzerProbe::Loaded,
                Some(_) => AnalyzerProbe::Loading,
                None => AnalyzerProbe::Unsupported,
            },
            Err(e) if is_method_not_found(&e) => AnalyzerProbe::Unsupported,
            Err(_) => AnalyzerProbe::Loading,
        }
    }

    /// Event-driven readiness wait.
    pub fn wait_ready(&self, max_wait: Duration) -> Result<()> {
        let deadline = Instant::now() + max_wait;
        let (lock, cv) = &*self.state;

        // On `lspmux`, distinguish an already-warm `rust-analyzer` from a cold
        // instance still loading Cargo metadata by probing `analyzerStatus` once.
        let mut cold_lspmux = false;
        let mut probe_supported = false;
        if self.backend == BackendKind::Lspmux {
            {
                let st = lock.lock().unwrap_or_else(|e| e.into_inner());
                if st.closed {
                    bail!("LSP server exited during initialization");
                }
                if is_settled(&st) {
                    return Ok(());
                }
            }
            let probe_timeout = Duration::from_secs(2).min(max_wait);
            match self.probe_analyzer_status(probe_timeout) {
                AnalyzerProbe::Loaded => {
                    probe_supported = true;
                    let st = lock.lock().unwrap_or_else(|e| e.into_inner());
                    if st.closed {
                        bail!("LSP server exited during initialization");
                    }
                    if is_settled(&st)
                        || (st.quiescent != Some(false) && st.active_progress.is_empty())
                    {
                        return Ok(());
                    }
                }
                AnalyzerProbe::Loading => {
                    probe_supported = true;
                    let st = lock.lock().unwrap_or_else(|e| e.into_inner());
                    if st.closed {
                        bail!("LSP server exited during initialization");
                    }
                    if is_settled(&st) {
                        return Ok(());
                    }
                    if has_rust_manifest(&self.root) {
                        cold_lspmux = true;
                    }
                }
                AnalyzerProbe::Unsupported => {}
            }
        }

        let initial_window = match self.backend {
            BackendKind::Direct => max_wait,
            BackendKind::Lspmux if cold_lspmux => max_wait,
            BackendKind::Lspmux => Duration::from_millis(25),
        };
        let initial_deadline = Instant::now() + initial_window;
        let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());

        loop {
            if st.closed {
                bail!("LSP server exited during initialization");
            }
            if is_settled(&st) {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(());
            }
            if self.backend == BackendKind::Lspmux
                && !cold_lspmux
                && !st.seen_busy
                && st.quiescent.is_none()
                && now >= initial_deadline
            {
                return Ok(());
            }
            let target = if cold_lspmux && st.quiescent.is_none() && st.active_progress.is_empty() {
                (now + Duration::from_millis(250)).min(deadline)
            } else if self.backend == BackendKind::Lspmux && !cold_lspmux && !st.seen_busy {
                initial_deadline.min(deadline)
            } else {
                deadline
            };
            let rem = target.saturating_duration_since(now);
            let (guard, _) = cv.wait_timeout(st, rem).unwrap_or_else(|e| e.into_inner());
            st = guard;

            // If we attached to a cold `lspmux` mid-warmup without seeing `$/progress`,
            // periodically re-check `analyzerStatus` until workspaces are loaded.
            if cold_lspmux
                && probe_supported
                && !st.closed
                && !is_settled(&st)
                && st.quiescent.is_none()
                && st.active_progress.is_empty()
            {
                let rem_total = deadline.saturating_duration_since(Instant::now());
                if rem_total.is_zero() {
                    return Ok(());
                }
                drop(st);
                let probe = self.probe_analyzer_status(Duration::from_millis(500).min(rem_total));
                st = lock.lock().unwrap_or_else(|e| e.into_inner());
                if st.closed {
                    bail!("LSP server exited during initialization");
                }
                if probe == AnalyzerProbe::Loaded
                    && st.quiescent != Some(false)
                    && st.active_progress.is_empty()
                {
                    return Ok(());
                }
            }
        }
    }

    /// Ensures `path` is open and synchronized with disk via `textDocument/didOpen`
    /// (first time) or `textDocument/didChange` (whenever disk content changes).
    pub fn ensure_open(&mut self, path: &Path) -> Result<String> {
        let canon = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let uri = path_to_uri(&canon);
        let text = std::fs::read_to_string(&canon)
            .with_context(|| format!("reading {}", canon.display()))?;

        if let Some(doc) = self.opened.get_mut(&uri) {
            if doc.text == text {
                return Ok(uri);
            }
            doc.version += 1;
            doc.text = text.clone();
            let version = doc.version;
            {
                let (lock, _) = &*self.state;
                lock.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .diagnostics
                    .remove(&uri);
            }
            self.notify(
                "textDocument/didChange",
                json!({
                    "textDocument": { "uri": uri, "version": version },
                    "contentChanges": [{ "text": text }]
                }),
            )?;
            return Ok(uri);
        }

        let lang = language_id(&canon);
        self.notify(
            "textDocument/didOpen",
            json!({
                "textDocument": {
                    "uri": uri,
                    "languageId": lang,
                    "version": 1,
                    "text": text,
                }
            }),
        )?;
        self.opened
            .insert(uri.clone(), OpenedDoc { version: 1, text });
        Ok(uri)
    }

    /// `workspace/symbol` query.
    pub fn workspace_symbols(&self, query: &str) -> Result<Vec<WorkspaceSymbol>> {
        let v = self.request_retry("workspace/symbol", json!({ "query": query }))?;
        let Some(arr) = v.as_array() else {
            return Ok(Vec::new());
        };
        let mut line_cache: HashMap<PathBuf, Vec<String>> = HashMap::new();
        let mut out = Vec::new();
        for item in arr {
            let Some(name) = item.get("name").and_then(Value::as_str) else {
                continue;
            };
            let kind = symbol_kind_name(item.get("kind").and_then(Value::as_u64).unwrap_or(0));
            let container = item
                .get("containerName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let Some(loc) = item
                .get("location")
                .and_then(|l| parse_location(l, &mut line_cache))
            else {
                continue;
            };
            out.push(WorkspaceSymbol {
                name: name.to_string(),
                kind: kind.to_string(),
                container,
                location: loc,
            });
        }
        Ok(out)
    }

    /// `textDocument/documentSymbol` for a file.
    pub fn document_symbols(&mut self, path: &Path) -> Result<Vec<DocSymbol>> {
        let uri = self.ensure_open(path)?;
        let v = self.request_retry(
            "textDocument/documentSymbol",
            json!({ "textDocument": { "uri": uri } }),
        )?;
        let Some(arr) = v.as_array() else {
            return Ok(Vec::new());
        };
        let src_lines: Vec<String> = self
            .opened
            .get(&uri)
            .map(|d| d.text.lines().map(String::from).collect())
            .unwrap_or_default();
        Ok(arr
            .iter()
            .filter_map(|item| parse_doc_symbol(item, &src_lines))
            .collect())
    }

    /// `textDocument/hover` at 1-indexed `(line, col_chars)`.
    pub fn hover(&mut self, path: &Path, line: u32, col: u32) -> Result<Option<String>> {
        let uri = self.ensure_open(path)?;
        let pos = to_lsp_pos(
            self.opened.get(&uri).map(|d| d.text.as_str()),
            path,
            line,
            col,
        );
        let v = self.request_retry(
            "textDocument/hover",
            json!({ "textDocument": { "uri": uri }, "position": pos }),
        )?;
        if v.is_null() {
            return Ok(None);
        }
        let Some(contents) = v.get("contents") else {
            return Ok(None);
        };
        let text = extract_hover_text(contents);
        Ok((!text.is_empty()).then_some(text))
    }

    /// `textDocument/definition` at 1-indexed `(line, col_chars)`.
    pub fn definitions(&mut self, path: &Path, line: u32, col: u32) -> Result<Vec<Location>> {
        let uri = self.ensure_open(path)?;
        let pos = to_lsp_pos(
            self.opened.get(&uri).map(|d| d.text.as_str()),
            path,
            line,
            col,
        );
        let v = self.request_retry(
            "textDocument/definition",
            json!({ "textDocument": { "uri": uri }, "position": pos }),
        )?;
        let mut cache = HashMap::new();
        Ok(parse_locations(&v, &mut cache))
    }

    /// `textDocument/implementation` at 1-indexed `(line, col_chars)`.
    pub fn implementations(&mut self, path: &Path, line: u32, col: u32) -> Result<Vec<Location>> {
        let uri = self.ensure_open(path)?;
        let pos = to_lsp_pos(
            self.opened.get(&uri).map(|d| d.text.as_str()),
            path,
            line,
            col,
        );
        let v = self.request_retry(
            "textDocument/implementation",
            json!({ "textDocument": { "uri": uri }, "position": pos }),
        )?;
        let mut cache = HashMap::new();
        Ok(parse_locations(&v, &mut cache))
    }

    /// `textDocument/references` at 1-indexed `(line, col_chars)`.
    pub fn references(
        &mut self,
        path: &Path,
        line: u32,
        col: u32,
        include_declaration: bool,
    ) -> Result<Vec<Location>> {
        let uri = self.ensure_open(path)?;
        let pos = to_lsp_pos(
            self.opened.get(&uri).map(|d| d.text.as_str()),
            path,
            line,
            col,
        );
        let v = self.request_retry(
            "textDocument/references",
            json!({
                "textDocument": { "uri": uri },
                "position": pos,
                "context": { "includeDeclaration": include_declaration }
            }),
        )?;
        let mut cache = HashMap::new();
        Ok(parse_locations(&v, &mut cache))
    }

    /// `textDocument/prepareCallHierarchy` + `callHierarchy/incomingCalls`.
    pub fn incoming_calls(&mut self, path: &Path, line: u32, col: u32) -> Result<Vec<CallSite>> {
        let uri = self.ensure_open(path)?;
        let pos = to_lsp_pos(
            self.opened.get(&uri).map(|d| d.text.as_str()),
            path,
            line,
            col,
        );
        let prepared = self.request_retry(
            "textDocument/prepareCallHierarchy",
            json!({ "textDocument": { "uri": uri }, "position": pos }),
        )?;
        let Some(first) = prepared.as_array().and_then(|a| a.first()).cloned() else {
            return Ok(Vec::new());
        };
        let calls = self.request_retry("callHierarchy/incomingCalls", json!({ "item": first }))?;
        let Some(arr) = calls.as_array() else {
            return Ok(Vec::new());
        };
        let mut line_cache: HashMap<PathBuf, Vec<String>> = HashMap::new();
        let mut out = Vec::new();
        for c in arr {
            let Some(from) = c.get("from") else {
                continue;
            };
            let Some(u) = from.get("uri").and_then(Value::as_str) else {
                continue;
            };
            let Some(p) = uri_to_path(u) else {
                continue;
            };
            let name = from
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let detail = from
                .get("detail")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let kind = symbol_kind_name(from.get("kind").and_then(Value::as_u64).unwrap_or(0));
            let range = c
                .get("fromRanges")
                .and_then(Value::as_array)
                .and_then(|a| a.first())
                .or_else(|| from.get("selectionRange"))
                .or_else(|| from.get("range"));
            let line0 = range
                .and_then(|r| r.pointer("/start/line"))
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let utf16_col = range
                .and_then(|r| r.pointer("/start/character"))
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let lines = cached_lines(&p, &mut line_cache);
            let col = lines
                .get(line0)
                .map(|l| utf16_to_char_col(l, utf16_col) as u32 + 1)
                .unwrap_or(utf16_col as u32 + 1);
            out.push(CallSite {
                name,
                kind: kind.to_string(),
                detail,
                path: p,
                line: line0 as u32 + 1,
                col,
            });
        }
        Ok(out)
    }

    /// Pull diagnostics via `textDocument/diagnostic`. Falls back to cached
    /// `publishDiagnostics` only when the server does not implement pull
    /// diagnostics (`-32601`); propagates timeouts, disconnects, and server errors.
    pub fn file_diagnostics(&mut self, path: &Path) -> Result<Vec<Value>> {
        let uri = self.ensure_open(path)?;
        match self.request_retry(
            "textDocument/diagnostic",
            json!({ "textDocument": { "uri": uri } }),
        ) {
            Ok(v) => Ok(v
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()),
            Err(e) if is_method_not_found(&e) => {
                let (lock, _) = &*self.state;
                let st = lock.lock().unwrap_or_else(|e| e.into_inner());
                Ok(st.diagnostics.get(&uri).cloned().unwrap_or_default())
            }
            Err(e) => Err(e),
        }
    }

    /// Retries cleanly on `rust-analyzer`'s transient `ContentModified` (-32801)
    /// and `ServerCancelled` (-32802) responses while re-indexing settles, waiting
    /// on the `Condvar` until settled or the bounded backoff deadline expires.
    fn request_retry(&self, method: &str, params: Value) -> Result<Value> {
        let deadline = Instant::now() + self.timeout;
        for attempt in 0..5 {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!("LSP {method} timed out");
            }
            match self.request(method, params.clone(), rem) {
                Ok(v) => return Ok(v),
                Err(e) if is_transient_lsp_retryable(&e) && attempt < 4 => {
                    let wait = Duration::from_millis(50 << attempt).min(rem);
                    let wait_deadline = Instant::now() + wait;
                    let (lock, cv) = &*self.state;
                    let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
                    // Reset both `quiescent` and `seen_busy` so `is_settled` cannot
                    // immediately return true from prior progress; wait until a fresh
                    // settle signal arrives or the bounded backoff deadline expires.
                    st.quiescent = None;
                    st.seen_busy = false;
                    while !st.closed && !is_settled(&st) {
                        let now = Instant::now();
                        if now >= wait_deadline {
                            break;
                        }
                        let (guard, _) = cv
                            .wait_timeout(st, wait_deadline - now)
                            .unwrap_or_else(|e| e.into_inner());
                        st = guard;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        bail!("LSP {method} did not settle after retries")
    }

    fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        {
            let (lock, _) = &*self.state;
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                bail!("LSP server connection is closed");
            }
            st.pending.insert(id, tx);
        }
        let msg = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if let Err(e) = self.send_msg(msg) {
            let (lock, _) = &*self.state;
            lock.lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending
                .remove(&id);
            return Err(e);
        }
        match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let (lock, _) = &*self.state;
                lock.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pending
                    .remove(&id);
                bail!("LSP {method} timed out after {}ms", timeout.as_millis())
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                bail!("LSP server closed while awaiting {method}")
            }
        }
    }

    fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.send_msg(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
    }

    fn send_msg(&self, msg: Value) -> Result<()> {
        let tx = self
            .writer_tx
            .as_ref()
            .ok_or_else(|| anyhow!("LSP writer is closed"))?;
        tx.send(Some(msg))
            .map_err(|_| anyhow!("LSP writer thread exited"))
    }
}

impl Drop for LspClient {
    fn drop(&mut self) {
        // Send graceful shutdown/exit only while the server is still alive.
        if !self.is_closed() {
            let _ = self.request("shutdown", Value::Null, Duration::from_millis(300));
            let _ = self.notify("exit", Value::Null);
        }
        // Send an explicit close sentinel so `write_loop` exits and drops child
        // stdin immediately even while `read_loop` still holds a clone of `writer_tx`.
        if let Some(tx) = self.writer_tx.take() {
            let _ = tx.send(None);
        }
        // Wait in a Condvar deadline loop for stdout EOF before reaping/killing child.
        {
            let (lock, cv) = &*self.state;
            let deadline = Instant::now() + Duration::from_millis(400);
            let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !st.closed {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let (guard, _) = cv
                    .wait_timeout(st, deadline - now)
                    .unwrap_or_else(|e| e.into_inner());
                st = guard;
            }
        }
        if let Some(mut child) = self.child.take() {
            if matches!(child.try_wait(), Ok(None)) {
                let _ = child.kill();
            }
            let _ = child.wait();
        }
        // Join reader and writer only after the child is reaped so neither pipe
        // can ever block indefinitely against a wedged child.
        if let Some(h) = self.reader.take() {
            let _ = h.join();
        }
        if let Some(w) = self.writer.take() {
            let _ = w.join();
        }
    }
}

fn refuses_ephemeral_root(mode: LspMode, root: &Path) -> bool {
    matches!(mode, LspMode::Auto | LspMode::Lspmux) && is_ephemeral_tmp_root(root)
}

fn is_settled(st: &SharedState) -> bool {
    if st.quiescent == Some(true) && st.active_progress.is_empty() {
        return true;
    }
    // If $/progress began and finished without serverStatus ever arriving,
    // treat progress completion as settled so we don't block until timeout.
    st.seen_busy && st.quiescent.is_none() && st.active_progress.is_empty()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AnalyzerProbe {
    Loaded,
    Loading,
    Unsupported,
}

fn analyzer_status_is_loaded(status: &str) -> bool {
    status.contains("Loaded ") && !status.contains("No workspaces") && !status.contains("Loaded 0 ")
}

fn has_rust_manifest(root: &Path) -> bool {
    root.join("Cargo.toml").is_file() || root.join("rust-project.json").is_file()
}

fn is_transient_lsp_retryable(e: &anyhow::Error) -> bool {
    let s = format!("{e:#}");
    let lower = s.to_ascii_lowercase();
    s.contains("-32801")
        || s.contains("-32802")
        || lower.contains("content modified")
        || lower.contains("server cancelled")
        || lower.contains("request cancelled")
}

fn is_method_not_found(e: &anyhow::Error) -> bool {
    let s = format!("{e:#}");
    s.contains("-32601") || s.to_ascii_lowercase().contains("method not found")
}

/// Checks if `lspmux` is installed and its default server port (`127.0.0.1:27631`)
/// is accepting connections.
pub fn lspmux_reachable() -> bool {
    let addr: SocketAddr = "127.0.0.1:27631".parse().unwrap();
    if TcpStream::connect_timeout(&addr, Duration::from_millis(60)).is_err() {
        return false;
    }
    Command::new("lspmux")
        .stdin(Stdio::null())
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn write_loop(mut stdin: impl Write, rx: mpsc::Receiver<Option<Value>>) {
    while let Ok(Some(msg)) = rx.recv() {
        let Ok(payload) = serde_json::to_vec(&msg) else {
            continue;
        };
        if write!(stdin, "Content-Length: {}\r\n\r\n", payload.len()).is_err()
            || stdin.write_all(&payload).is_err()
            || stdin.flush().is_err()
        {
            break;
        }
    }
}

enum Frame {
    Message(Value),
    Malformed,
    Eof,
}

fn read_frame(reader: &mut BufReader<impl Read>) -> Frame {
    let mut content_length: Option<usize> = None;
    let mut line = String::new();
    let mut saw_header = false;
    loop {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            return Frame::Eof;
        };
        if n == 0 {
            return Frame::Eof;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            if saw_header {
                break;
            }
            // Ignore stray blank lines between frames.
            continue;
        }
        saw_header = true;
        if let Some((k, v)) = trimmed.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_length = v.trim().parse().ok();
        }
    }
    let Some(len) = content_length else {
        return Frame::Malformed;
    };
    let mut buf = vec![0u8; len];
    if reader.read_exact(&mut buf).is_err() {
        return Frame::Eof;
    }
    match serde_json::from_slice(&buf) {
        Ok(v) => Frame::Message(v),
        Err(_) => Frame::Malformed,
    }
}

fn read_loop(
    stdout: impl Read,
    writer_tx: mpsc::Sender<Option<Value>>,
    state: Arc<(Mutex<SharedState>, Condvar)>,
) {
    let mut reader = BufReader::new(stdout);
    loop {
        let msg = match read_frame(&mut reader) {
            Frame::Message(v) => v,
            Frame::Malformed => continue,
            Frame::Eof => break,
        };
        let has_id = msg.get("id").is_some();
        let method = msg.get("method").and_then(Value::as_str);

        match (has_id, method) {
            (true, None) => {
                if let Some(id) = msg.get("id").and_then(Value::as_i64) {
                    let tx = {
                        let (lock, _) = &*state;
                        lock.lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .pending
                            .remove(&id)
                    };
                    if let Some(tx) = tx {
                        let res = if let Some(err) = msg.get("error") {
                            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
                            let emsg = err
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("LSP error");
                            Err(anyhow!("LSP error {code}: {emsg}"))
                        } else {
                            Ok(msg.get("result").cloned().unwrap_or(Value::Null))
                        };
                        let _ = tx.send(res);
                    }
                }
            }
            // Server-to-client request: enqueue reply on writer channel (never blocks reader).
            (true, Some(m)) => {
                let id = msg.get("id").cloned().unwrap_or(Value::Null);
                let result = if m == "workspace/configuration" {
                    let n = msg
                        .pointer("/params/items")
                        .and_then(Value::as_array)
                        .map_or(0, Vec::len);
                    Value::Array(vec![Value::Null; n])
                } else {
                    Value::Null
                };
                let _ = writer_tx.send(Some(
                    json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                ));
            }
            (false, Some(m)) => {
                let (lock, cv) = &*state;
                let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
                match m {
                    "experimental/serverStatus" => {
                        if let Some(q) = msg.pointer("/params/quiescent").and_then(Value::as_bool) {
                            st.quiescent = Some(q);
                            if !q {
                                st.seen_busy = true;
                            }
                            cv.notify_all();
                        }
                    }
                    "$/progress" => {
                        let tok = msg
                            .pointer("/params/token")
                            .map(|v| match v {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            })
                            .unwrap_or_default();
                        let kind = msg
                            .pointer("/params/value/kind")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        match kind {
                            "begin" => {
                                st.seen_busy = true;
                                st.active_progress.insert(tok);
                            }
                            "end" => {
                                st.active_progress.remove(&tok);
                                cv.notify_all();
                            }
                            _ => {}
                        }
                    }
                    "textDocument/publishDiagnostics" => {
                        if let Some(uri) = msg.pointer("/params/uri").and_then(Value::as_str)
                            && let Some(diags) =
                                msg.pointer("/params/diagnostics").and_then(Value::as_array)
                        {
                            st.diagnostics.insert(uri.to_string(), diags.clone());
                        }
                    }
                    _ => {}
                }
            }
            (false, None) => {}
        }
    }

    let (lock, cv) = &*state;
    let mut st = lock.lock().unwrap_or_else(|e| e.into_inner());
    st.closed = true;
    for (_, tx) in st.pending.drain() {
        let _ = tx.send(Err(anyhow!("LSP server closed stdout")));
    }
    cv.notify_all();
}

fn language_id(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "rs" => "rust",
        "ts" | "mts" | "cts" => "typescript",
        "tsx" => "typescriptreact",
        "js" | "mjs" | "cjs" => "javascript",
        "jsx" => "javascriptreact",
        "py" => "python",
        "go" => "go",
        "swift" => "swift",
        _ => "plaintext",
    }
}

/// Converts a 0-based UTF-16 code-unit offset on `line` into a 0-based Unicode char index.
pub fn utf16_to_char_col(line: &str, utf16_col: usize) -> usize {
    let mut units = 0usize;
    for (idx, ch) in line.chars().enumerate() {
        if units >= utf16_col {
            return idx;
        }
        units += ch.len_utf16();
    }
    line.chars().count()
}

/// Converts a 0-based Unicode char index on `line` into a 0-based UTF-16 code-unit offset.
pub fn char_to_utf16_col(line: &str, char_col: usize) -> usize {
    line.chars().take(char_col).map(char::len_utf16).sum()
}

/// Converts 1-indexed `(line, col_chars)` into 0-indexed LSP UTF-16 position.
fn to_lsp_pos(open_text: Option<&str>, path: &Path, line: u32, col: u32) -> Value {
    let l0 = line.saturating_sub(1);
    let char_idx = col.saturating_sub(1) as usize;
    let c0 = if let Some(text) = open_text
        && let Some(src_line) = text.lines().nth(l0 as usize)
    {
        char_to_utf16_col(src_line, char_idx) as u32
    } else if let Ok(text) = std::fs::read_to_string(path)
        && let Some(src_line) = text.lines().nth(l0 as usize)
    {
        char_to_utf16_col(src_line, char_idx) as u32
    } else {
        col.saturating_sub(1)
    };
    json!({ "line": l0, "character": c0 })
}

fn cached_lines<'a>(path: &Path, cache: &'a mut HashMap<PathBuf, Vec<String>>) -> &'a [String] {
    cache
        .entry(path.to_path_buf())
        .or_insert_with(|| {
            std::fs::read_to_string(path)
                .map(|s| s.lines().map(String::from).collect())
                .unwrap_or_default()
        })
        .as_slice()
}

fn parse_location(v: &Value, cache: &mut HashMap<PathBuf, Vec<String>>) -> Option<Location> {
    if let Some(uri) = v.get("targetUri").and_then(Value::as_str) {
        let path = uri_to_path(uri)?;
        let r = v
            .get("targetSelectionRange")
            .or_else(|| v.get("targetRange"))?;
        return parse_range_into_loc(path, r, cache);
    }
    let uri = v.get("uri").and_then(Value::as_str)?;
    let path = uri_to_path(uri)?;
    let r = v.get("range")?;
    parse_range_into_loc(path, r, cache)
}

fn parse_range_into_loc(
    path: PathBuf,
    r: &Value,
    cache: &mut HashMap<PathBuf, Vec<String>>,
) -> Option<Location> {
    let sl0 = r.pointer("/start/line").and_then(Value::as_u64)? as usize;
    let sc_u16 = r.pointer("/start/character").and_then(Value::as_u64)? as usize;
    let el0 = r.pointer("/end/line").and_then(Value::as_u64)? as usize;
    let ec_u16 = r.pointer("/end/character").and_then(Value::as_u64)? as usize;
    let lines = cached_lines(&path, cache);
    let sc = lines
        .get(sl0)
        .map(|l| utf16_to_char_col(l, sc_u16) as u32 + 1)
        .unwrap_or(sc_u16 as u32 + 1);
    let ec = lines
        .get(el0)
        .map(|l| utf16_to_char_col(l, ec_u16) as u32 + 1)
        .unwrap_or(ec_u16 as u32 + 1);
    Some(Location {
        path,
        start_line: sl0 as u32 + 1,
        start_col: sc,
        end_line: el0 as u32 + 1,
        end_col: ec,
    })
}

fn parse_locations(v: &Value, cache: &mut HashMap<PathBuf, Vec<String>>) -> Vec<Location> {
    match v {
        Value::Array(arr) => arr
            .iter()
            .filter_map(|item| parse_location(item, cache))
            .collect(),
        Value::Object(_) => parse_location(v, cache).into_iter().collect(),
        _ => Vec::new(),
    }
}

fn parse_doc_symbol(v: &Value, src_lines: &[String]) -> Option<DocSymbol> {
    let name = v.get("name").and_then(Value::as_str)?.to_string();
    let kind = symbol_kind_name(v.get("kind").and_then(Value::as_u64).unwrap_or(0)).to_string();
    let detail = v
        .get("detail")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let range = v.get("range").or_else(|| v.pointer("/location/range"))?;
    let sel = v.get("selectionRange").unwrap_or(range);
    let start_line = range.pointer("/start/line").and_then(Value::as_u64)? as u32 + 1;
    let end_line = range.pointer("/end/line").and_then(Value::as_u64)? as u32 + 1;
    let sel_line0 = sel.pointer("/start/line").and_then(Value::as_u64)? as usize;
    let sel_u16 = sel.pointer("/start/character").and_then(Value::as_u64)? as usize;
    let sel_col = src_lines
        .get(sel_line0)
        .map(|l| utf16_to_char_col(l, sel_u16) as u32 + 1)
        .unwrap_or(sel_u16 as u32 + 1);
    let children = v
        .get("children")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|c| parse_doc_symbol(c, src_lines))
                .collect()
        })
        .unwrap_or_default();
    Some(DocSymbol {
        name,
        detail,
        kind,
        start_line,
        end_line,
        sel_line: sel_line0 as u32 + 1,
        sel_col,
        children,
    })
}

fn extract_hover_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.trim().to_string(),
        Value::Object(map) => map
            .get("value")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string(),
        Value::Array(arr) => arr
            .iter()
            .map(extract_hover_text)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n"),
        _ => String::new(),
    }
}

pub fn symbol_kind_name(kind: u64) -> &'static str {
    match kind {
        1 => "file",
        2 => "mod",
        3 => "namespace",
        4 => "package",
        5 => "class",
        6 => "method",
        7 => "property",
        8 => "field",
        9 => "constructor",
        10 => "enum",
        11 => "trait",
        12 => "fn",
        13 => "var",
        14 => "const",
        15 => "string",
        16 => "number",
        17 => "bool",
        18 => "array",
        19 => "object",
        20 => "key",
        21 => "null",
        22 => "variant",
        23 => "struct",
        24 => "event",
        25 => "operator",
        26 => "type_param",
        _ => "symbol",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(v: &Value) -> Vec<u8> {
        let b = serde_json::to_vec(v).unwrap();
        let mut out = format!("Content-Length: {}\r\n\r\n", b.len()).into_bytes();
        out.extend(b);
        out
    }

    #[test]
    fn utf16_and_char_columns_roundtrip_with_astral_chars() {
        let line = r#"const A: &str = "🦀"; pub fn x() {}"#;
        let x_char = line.chars().position(|c| c == 'x').unwrap();
        let x_u16 = char_to_utf16_col(line, x_char);
        // Crab emoji is 2 UTF-16 units but 1 Unicode scalar value.
        assert_eq!(x_u16, x_char + 1);
        assert_eq!(utf16_to_char_col(line, x_u16), x_char);
    }

    #[test]
    fn read_loop_replies_to_server_requests_skips_bad_frames_and_tracks_progress() {
        let mut stream = Vec::new();
        // Stray blank line + bad frame should not abort the reader.
        stream.extend(b"\r\nContent-Length: 4\r\n\r\n{bad");
        // Server->client workspace/configuration request with 2 items.
        stream.extend(frame(&json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "workspace/configuration",
            "params": { "items": [{}, {}] }
        })));
        // $/progress begin then end (no serverStatus).
        stream.extend(frame(&json!({
            "jsonrpc": "2.0",
            "method": "$/progress",
            "params": { "token": "t1", "value": { "kind": "begin" } }
        })));
        stream.extend(frame(&json!({
            "jsonrpc": "2.0",
            "method": "$/progress",
            "params": { "token": "t1", "value": { "kind": "end" } }
        })));
        // Response to pending request id=7.
        stream.extend(frame(&json!({
            "jsonrpc": "2.0",
            "id": 7,
            "result": { "ok": true }
        })));

        let (wtx, wrx) = mpsc::channel();
        let state = Arc::new((Mutex::new(SharedState::default()), Condvar::new()));
        let (ptx, prx) = mpsc::channel();
        state.0.lock().unwrap().pending.insert(7, ptx);

        read_loop(stream.as_slice(), wtx, Arc::clone(&state));

        let reply = wrx.try_recv().expect("server request reply").unwrap();
        assert_eq!(reply["id"], 99);
        assert_eq!(reply["result"], json!([null, null]));

        let resp = prx.try_recv().expect("pending response").unwrap();
        assert_eq!(resp["ok"], true);

        let st = state.0.lock().unwrap();
        assert!(st.closed);
        assert!(is_settled(&st));
    }

    #[test]
    fn drop_closes_stdin_and_exits_promptly_when_child_waits_for_stdin_eof() {
        // Mirrors `lspmux client`: ignores JSON-RPC `shutdown`/`exit` and exits
        // only once stdin reaches EOF, while `read_loop` still holds `writer_tx`.
        let mut child = Command::new("sh")
            .args(["-c", "cat >/dev/null"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sh");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();

        let (writer_tx, writer_rx) = mpsc::channel::<Option<Value>>();
        let writer = std::thread::spawn(move || write_loop(stdin, writer_rx));
        let state = Arc::new((Mutex::new(SharedState::default()), Condvar::new()));
        let reader_tx = writer_tx.clone();
        let reader_state = Arc::clone(&state);
        let reader = std::thread::spawn(move || read_loop(stdout, reader_tx, reader_state));

        let client = LspClient {
            root: PathBuf::from("."),
            backend: BackendKind::Lspmux,
            next_id: AtomicI64::new(1),
            writer_tx: Some(writer_tx),
            state,
            opened: HashMap::new(),
            child: Some(child),
            reader: Some(reader),
            writer: Some(writer),
            timeout: Duration::from_secs(2),
        };
        let t0 = Instant::now();
        drop(client);
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "Drop deadlocked or took too long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn analyzer_status_loaded_distinguishes_cold_and_warm() {
        assert!(!analyzer_status_is_loaded(
            "No workspaces\n\nAnalysis:\nVersion:\n1.98.1"
        ));
        assert!(!analyzer_status_is_loaded(
            "Workspaces:\nLoaded 0 packages across 0 workspaces."
        ));
        assert!(analyzer_status_is_loaded(
            "Workspaces:\nLoaded 407 packages across 1 workspace."
        ));
        assert!(analyzer_status_is_loaded(
            "Workspaces:\nLoaded 1 package across 1 workspace."
        ));
    }

    #[test]
    fn transient_lsp_retry_classifies_32801_and_32802_only() {
        assert!(is_transient_lsp_retryable(&anyhow!(
            "LSP error -32801: content modified"
        )));
        assert!(is_transient_lsp_retryable(&anyhow!(
            "LSP error -32802: server cancelled"
        )));
        assert!(is_transient_lsp_retryable(&anyhow!("Request cancelled")));
        assert!(!is_transient_lsp_retryable(&anyhow!(
            "LSP error -32601: Method not found"
        )));
        assert!(!is_transient_lsp_retryable(&anyhow!(
            "LSP error -32603: internal error"
        )));
    }

    #[test]
    fn start_refuses_ephemeral_tmp_root_in_auto_and_lspmux_modes() {
        let tmp = tempfile::tempdir().unwrap();
        let timeout = Duration::from_secs(1);

        for mode in [LspMode::Auto, LspMode::Lspmux] {
            let err = LspClient::start(tmp.path(), mode, timeout)
                .err()
                .expect("ephemeral tmp root must be refused");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("ephemeral")
                    && msg.contains("standing checkout")
                    && msg.contains("--direct")
                    && !msg.contains("--no-lsp"),
                "unexpected error for {mode:?}: {msg}"
            );

            let synthetic = LspClient::start(Path::new("/tmp/scratch-worktree"), mode, timeout)
                .err()
                .expect("synthetic /tmp root must be refused");
            let smsg = format!("{synthetic:#}");
            assert!(
                smsg.contains("ephemeral"),
                "unexpected synthetic error for {mode:?}: {smsg}"
            );
        }

        let off_err = LspClient::start(tmp.path(), LspMode::Off, timeout)
            .err()
            .expect("Off mode must still fail");
        assert!(format!("{off_err:#}").contains("LSP is disabled"));

        assert!(refuses_ephemeral_root(LspMode::Auto, tmp.path()));
        assert!(refuses_ephemeral_root(LspMode::Lspmux, tmp.path()));
        assert!(!refuses_ephemeral_root(LspMode::Direct, tmp.path()));
        assert!(!refuses_ephemeral_root(LspMode::Off, tmp.path()));
        assert!(!refuses_ephemeral_root(
            LspMode::Auto,
            Path::new("/srv/repo")
        ));
        assert!(!refuses_ephemeral_root(
            LspMode::Lspmux,
            Path::new("/srv/repo")
        ));
    }
}
