//! Display-namespace discovery and command staging (`agent stage`).
//!
//! Safety invariants enforced here:
//! - Staging always opens a new terminal and never types into an existing
//!   one. It rejects empty text, text over
//!   [`agent_base::config::MAX_STAGE_TEXT_CHARS`], and any control character
//!   (`\n`, `\r`, `\t`, ESC, Ctrl-C, NUL, ...). It presses Enter only with
//!   [`StageOptions::run`], and only once the typed text shows at the end of
//!   the screen.
//! - Writes (`create`, typing, `kill`) only ever target
//!   a namespace classified as a display or the host's agent namespace
//!   (`agents_ns`): one a display client views (a subscriber on one of its
//!   terminals whose termd client name is exactly one of
//!   [`StageConfig::display_clients`]), `"default"`, or the configured display
//!   namespace. Every other namespace is refused, whatever its name.
//! - New terminals start with `env_base: None` (`g3d new --clean`, inheriting
//!   the desktop session's environment rather than `agent` or `agent bus run`)
//!   and carry `RMUXAI_STAGED=1` (`source == "request"` in `Op::Env`).
//! - `--close` closes a terminal only when `Op::Env` proves `RMUXAI_STAGED=1`
//!   (`source == "request"`).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use agent_base::config::{validate_stage_text, validate_termd_name};
use agent_base::gostd::strconv::quote;
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::client::{
    Client, DEFAULT_NAMESPACE, DaemonStatus, Options, StatusDoc, TerminalStatus,
    resolve_terminal_cwd,
};
use crate::paths::{check_test_server, socket_dir, validate_terminal_id};
use crate::wire::{
    HelloClient, check_socket_dir, dial_namespace_as, ensure_daemon_as, is_not_running,
    is_wire_code, request, request_raw, with_read_conn_as, wrap_err,
};

const STAGE_CLIENT_NAME: &str = "rmuxai-auto/stage";
const STAGE_CLIENT: HelloClient = HelloClient::from_static_ascii(STAGE_CLIENT_NAME);

/// Request-env marker proving `agent stage` created a terminal.
pub const STAGED_ENV_KEY: &str = "RMUXAI_STAGED";
/// Value paired with [`STAGED_ENV_KEY`].
pub const STAGED_ENV_VAL: &str = "1";
/// Request-env key recording who staged the terminal (`name@host`, sanitized).
pub const STAGED_BY_ENV_KEY: &str = "RMUXAI_STAGED_BY";
/// Prefix used when minting default terminal ids (`stage-1`, `stage-2`, ...).
pub const STAGE_ID_PREFIX: &str = "stage-";

// Structured refusal codes shared with `agent_bus` and `--json` output.
pub const REASON_NO_DISPLAY: &str = "no_display";
pub const REASON_AMBIGUOUS_DISPLAY: &str = "ambiguous_display";
pub const REASON_DISALLOWED_NS: &str = "disallowed_ns";
pub const REASON_NOT_STAGED: &str = "not_staged";
pub const REASON_NO_TERMINAL: &str = "no_terminal";
pub const REASON_INPUT_FULL: &str = "input_full";

const DEFAULT_COLS: u16 = 120;
const DEFAULT_ROWS: u16 = 40;
const PROMPT_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const ECHO_WAIT_TIMEOUT: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(25);
const MAX_SCREEN_LINES: usize = 12;

/// Host configuration governing namespace discovery and terminal creation.
#[derive(Clone, Debug, Default)]
pub struct StageConfig {
    /// Host's agent namespace (default `"agents"`).
    pub agents_ns: String,
    /// Optional configured display namespace (`Config::display_namespace`).
    pub display_ns: String,
    /// termd client names that are a person's display
    /// (`Config::display_clients()`): matched exactly. Empty admits none.
    pub display_clients: Vec<String>,
    /// Agent session prefix (default `"agent-"`), refused when creating `--id`.
    pub session_prefix: String,
    /// Optional explicit path to `g3d-termd`.
    pub daemon_bin: String,
}

impl StageConfig {
    fn effective_agents_ns(&self) -> &str {
        if self.agents_ns.is_empty() {
            DEFAULT_NAMESPACE
        } else {
            &self.agents_ns
        }
    }

    fn effective_session_prefix(&self) -> &str {
        if self.session_prefix.is_empty() {
            "agent-"
        } else {
            &self.session_prefix
        }
    }
}

/// Summary of one display (or agent) namespace discovered on a host.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisplayInfo {
    pub ns: String,
    /// `"display"`, `"desktop"`, `"configured"`, or `"agents"`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub viewer: String,
    pub running: bool,
    pub active: bool,
    pub terminals: usize,
    pub staged: usize,
}

/// One live terminal created by `agent stage`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedTerminal {
    pub ns: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    /// Creation timestamp in Unix epoch milliseconds (`TerminalStatus::created_at`).
    #[serde(default)]
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub by: String,
}

/// Details of the terminal a stage or close action operated on.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedResult {
    pub ns: String,
    pub id: String,
    /// Enter was pressed ([`StageOptions::run`] and the typed text showed).
    #[serde(default)]
    pub ran: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub viewer: String,
    #[serde(default)]
    pub active: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub screen: String,
}

/// Result of scanning a host's display and agent namespaces.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Discovery {
    pub active_ns: String,
    pub displays: Vec<DisplayInfo>,
    pub terminals: Vec<StagedTerminal>,
}

/// Parameters for [`stage_command`].
#[derive(Clone, Debug, Default)]
pub struct StageOptions {
    /// Target namespace (`""` auto-selects the active display namespace).
    pub ns: String,
    /// New terminal's id (`""` mints the first unused `stage-N`); one that
    /// exists already is refused.
    pub id: String,
    /// Command line to type.
    pub text: String,
    /// Press Enter once the typed text shows on screen.
    pub run: bool,
    /// Working directory for the new terminal (resolved absolute path).
    pub cwd: String,
    /// Sanitized provenance label stored in `RMUXAI_STAGED_BY`.
    pub by: String,
}

/// Structured reasons why a stage, list, or close request was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageRefusal {
    /// `--ns` omitted and no display on the host currently has a viewer.
    NoDisplay,
    /// `--ns` omitted and display clients view several namespaces.
    AmbiguousDisplay { namespaces: Vec<String> },
    /// `--ns` named a namespace that is neither a display nor the agent namespace.
    DisallowedNs { ns: String },
    /// `--close` named a terminal `agent stage` didn't create.
    NotStaged { ns: String, id: String },
    /// Named terminal does not exist (on `--close`, or raced exit).
    NoTerminal { ns: String, id: String },
    /// Program's input buffer in `g3d-termd` is full.
    InputFull { ns: String, id: String },
}

impl StageRefusal {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::NoDisplay => REASON_NO_DISPLAY,
            Self::AmbiguousDisplay { .. } => REASON_AMBIGUOUS_DISPLAY,
            Self::DisallowedNs { .. } => REASON_DISALLOWED_NS,
            Self::NotStaged { .. } => REASON_NOT_STAGED,
            Self::NoTerminal { .. } => REASON_NO_TERMINAL,
            Self::InputFull { .. } => REASON_INPUT_FULL,
        }
    }

    pub fn message(&self, host: &str) -> String {
        let on_host = if host.is_empty() {
            String::new()
        } else {
            format!(" on {host}")
        };
        match self {
            Self::NoDisplay => format!(
                "no active display{on_host} (no client in config display_clients views a terminal and nothing is attached to namespace \"default\"); show a terminal on a display, set display_namespace, pass --ns default (then g3d attach <id>), or pass --host <peer>"
            ),
            Self::AmbiguousDisplay { namespaces } => format!(
                "display clients view terminals in several namespaces{on_host} ({}); pass --ns <ns> to choose one",
                namespaces
                    .iter()
                    .map(|n| quote(n))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::DisallowedNs { ns } => format!(
                "namespace {}{on_host} is not a display or agent namespace; agent stage writes only to namespaces a client in config display_clients views, \"default\", config display_namespace, and the host's agents namespace",
                quote(ns)
            ),
            Self::NotStaged { ns, id } => format!(
                "terminal {} in namespace {}{on_host} wasn't created by agent stage; agent stage never closes terminals it didn't create",
                quote(id),
                quote(ns)
            ),
            Self::NoTerminal { ns, id } => {
                if ns.is_empty() {
                    format!(
                        "no staged terminal {}{on_host} (agent stage --list shows them)",
                        quote(id)
                    )
                } else {
                    format!(
                        "no terminal {} in namespace {}{on_host}",
                        quote(id),
                        quote(ns)
                    )
                }
            }
            Self::InputFull { ns, id } => format!(
                "terminal {} in namespace {}{on_host} didn't take the text: its input buffer in termd is full",
                quote(id),
                quote(ns)
            ),
        }
    }
}

/// Outcome of a successful [`stage_command`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedOutcome {
    pub discovery: Discovery,
    pub staged: StagedResult,
}

/// Outcome of a successful [`close_staged`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClosedOutcome {
    pub discovery: Discovery,
    pub ns: String,
    pub id: String,
}

/// Status of each live, non-exiting namespace in the socket dir.
type Daemons = BTreeMap<String, StatusDoc>;

/// Discovers a host's display namespaces and live staged terminals.
///
/// When `ns_filter` is non-empty, validates that `ns_filter` is a permitted
/// display or agent namespace (returning `Err` or `StageRefusal::DisallowedNs`
/// via [`list_staged`]) and restricts `terminals` to `ns_filter`.
pub fn list_staged(
    cfg: &StageConfig,
    ns_filter: &str,
) -> Result<std::result::Result<Discovery, StageRefusal>> {
    check_test_server()?;
    if !cfg.display_ns.is_empty() {
        validate_termd_name("display namespace", &cfg.display_ns)?;
    }
    if !ns_filter.is_empty() {
        validate_termd_name("termd namespace", ns_filter)?;
    }
    let scan = scan_socket_dir()?;
    if !ns_filter.is_empty() && classify_ns(cfg, ns_filter, scan.get(ns_filter)).is_none() {
        return Ok(Err(StageRefusal::DisallowedNs {
            ns: ns_filter.to_owned(),
        }));
    }
    Ok(Ok(build_discovery(cfg, &scan, ns_filter)))
}

/// Opens a new terminal in a display or agent namespace, types `opts.text`
/// (then Enter with `opts.run`, once the text shows), and captures the screen.
pub fn stage_command(
    cfg: &StageConfig,
    opts: &StageOptions,
) -> Result<std::result::Result<StagedOutcome, StageRefusal>> {
    check_test_server()?;
    validate_stage_text(&opts.text)?;
    if !cfg.display_ns.is_empty() {
        validate_termd_name("display namespace", &cfg.display_ns)?;
    }
    if !opts.ns.is_empty() {
        validate_termd_name("termd namespace", &opts.ns)?;
    }
    if !opts.id.is_empty() {
        validate_terminal_id(&opts.id)?;
    }

    let scan = scan_socket_dir()?;
    let target_ns = if !opts.ns.is_empty() {
        if classify_ns(cfg, &opts.ns, scan.get(&opts.ns)).is_none() {
            return Ok(Err(StageRefusal::DisallowedNs {
                ns: opts.ns.clone(),
            }));
        }
        opts.ns.clone()
    } else {
        let prelim = build_discovery(cfg, &scan, "");
        match pick_display_ns(cfg, &prelim) {
            Ok(ns) => ns,
            Err(refusal) => return Ok(Err(refusal)),
        }
    };

    check_creatable_id(cfg, &opts.id)?;
    check_cwd_dir(&opts.cwd)?;
    let (id, final_cwd) = create_clean_terminal(cfg, &target_ns, &opts.id, &opts.cwd, &opts.by)?;
    wait_for_prompt(&target_ns, &id);
    let (raw_screen, ran) = match type_then_run(&target_ns, &id, &opts.text, opts.run)? {
        Ok(typed) => typed,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let screen = trim_screen(&raw_screen, MAX_SCREEN_LINES);

    let after_scan = scan_socket_dir()?;
    let cls = classify_ns(cfg, &target_ns, after_scan.get(&target_ns)).unwrap_or_else(|| NsClass {
        kind: "configured",
        viewer: String::new(),
        active: false,
    });
    let discovery = build_discovery(cfg, &after_scan, "");

    Ok(Ok(StagedOutcome {
        discovery,
        staged: StagedResult {
            ns: target_ns,
            id,
            ran,
            kind: cls.kind.to_owned(),
            viewer: cls.viewer,
            active: cls.active,
            cwd: final_cwd,
            screen,
        },
    }))
}

/// Closes a terminal created by `agent stage`, refusing any other terminal and
/// never stopping the namespace's daemon.
pub fn close_staged(
    cfg: &StageConfig,
    ns: &str,
    id: &str,
) -> Result<std::result::Result<ClosedOutcome, StageRefusal>> {
    check_test_server()?;
    if !cfg.display_ns.is_empty() {
        validate_termd_name("display namespace", &cfg.display_ns)?;
    }
    validate_terminal_id(id)?;
    if !ns.is_empty() {
        validate_termd_name("termd namespace", ns)?;
    }

    let scan = scan_socket_dir()?;

    let target_ns = if !ns.is_empty() {
        if classify_ns(cfg, ns, scan.get(ns)).is_none() {
            return Ok(Err(StageRefusal::DisallowedNs { ns: ns.to_owned() }));
        }
        let Some(doc) = scan.get(ns) else {
            return Ok(Err(StageRefusal::NoTerminal {
                ns: ns.to_owned(),
                id: id.to_owned(),
            }));
        };
        if !doc.terminals.iter().any(|t| t.id == id) {
            return Ok(Err(StageRefusal::NoTerminal {
                ns: ns.to_owned(),
                id: id.to_owned(),
            }));
        }
        let id_str = id.to_owned();
        if !staged_map_for_ns(ns, std::slice::from_ref(&id_str)).contains_key(id) {
            return Ok(Err(StageRefusal::NotStaged {
                ns: ns.to_owned(),
                id: id_str,
            }));
        }
        ns.to_owned()
    } else {
        let mut staged_hits = Vec::new();
        let mut unowned_hits = Vec::new();
        let id_str = id.to_owned();
        for (cand_ns, doc) in &scan {
            if classify_ns(cfg, cand_ns, Some(doc)).is_none() {
                continue;
            }
            if !doc.terminals.iter().any(|t| t.id == id) {
                continue;
            }
            if staged_map_for_ns(cand_ns, std::slice::from_ref(&id_str)).contains_key(id) {
                staged_hits.push(cand_ns.clone());
            } else {
                unowned_hits.push(cand_ns.clone());
            }
        }
        match staged_hits.len() {
            1 => staged_hits.pop().unwrap(),
            n if n > 1 => {
                staged_hits.sort();
                let list = staged_hits
                    .iter()
                    .map(|s| quote(s))
                    .collect::<Vec<_>>()
                    .join(", ");
                bail!(
                    "staged terminal {} exists in multiple namespaces ({list}); pass --ns <ns> to choose one",
                    quote(id)
                );
            }
            _ => {
                if let Some(unowned_ns) = unowned_hits.into_iter().next() {
                    return Ok(Err(StageRefusal::NotStaged {
                        ns: unowned_ns,
                        id: id_str,
                    }));
                }
                return Ok(Err(StageRefusal::NoTerminal {
                    ns: String::new(),
                    id: id_str,
                }));
            }
        }
    };

    kill_terminal_any(&target_ns, id)?;
    let after_scan = scan_socket_dir()?;
    let discovery = build_discovery(cfg, &after_scan, "");

    Ok(Ok(ClosedOutcome {
        discovery,
        ns: target_ns,
        id: id.to_owned(),
    }))
}

#[derive(Clone, Debug)]
struct NsClass {
    kind: &'static str,
    viewer: String,
    active: bool,
}

/// The first subscriber in `doc` whose client name is exactly one of `clients`.
fn display_viewer<'a>(doc: &'a StatusDoc, clients: &[String]) -> Option<&'a str> {
    doc.terminals
        .iter()
        .flat_map(|t| &t.subscribers)
        .map(|sub| sub.client.as_str())
        .find(|client| clients.iter().any(|c| c == client))
}

/// The first client owning a terminal in `doc`, else the first attached one.
fn attached_client(doc: &StatusDoc) -> Option<String> {
    let subs = || doc.terminals.iter().flat_map(|t| &t.subscribers);
    subs()
        .find(|sub| sub.role == "own")
        .or_else(|| subs().find(|sub| sub.role == "attach"))
        .map(|sub| sub.client.clone())
}

/// Classifies `ns` from its status (`None` when its daemon isn't running), or
/// `None` when `agent stage` may not write to it. This is the whole write
/// boundary: the configured display namespace, the host's agents namespace, a
/// namespace a display client views, and `"default"`. Nothing else qualifies,
/// by name or by viewer.
fn classify_ns(cfg: &StageConfig, ns: &str, doc: Option<&StatusDoc>) -> Option<NsClass> {
    let display = doc.and_then(|d| display_viewer(d, &cfg.display_clients));
    let kind = if !cfg.display_ns.is_empty() && ns == cfg.display_ns {
        if display.is_some() {
            "display"
        } else if ns == "default" {
            "desktop"
        } else {
            "configured"
        }
    } else if ns == cfg.effective_agents_ns() {
        "agents"
    } else if display.is_some() {
        "display"
    } else if ns == "default" {
        "desktop"
    } else {
        return None;
    };
    let viewer = match display {
        Some(client) => client.to_owned(),
        None => doc.and_then(attached_client).unwrap_or_default(),
    };
    Some(NsClass {
        kind,
        active: !viewer.is_empty(),
        viewer,
    })
}

/// The namespace a stage without `--ns` goes to: the configured display
/// namespace, else the one namespace display clients view, else `"default"`
/// when a viewer is attached to it.
fn pick_display_ns(
    cfg: &StageConfig,
    disc: &Discovery,
) -> std::result::Result<String, StageRefusal> {
    if !cfg.display_ns.is_empty() {
        return Ok(cfg.display_ns.clone());
    }
    let viewed: Vec<String> = disc
        .displays
        .iter()
        .filter(|d| d.kind == "display" && d.active)
        .map(|d| d.ns.clone())
        .collect();
    match viewed.len() {
        1 => return Ok(viewed[0].clone()),
        0 => {}
        _ => {
            return Err(StageRefusal::AmbiguousDisplay { namespaces: viewed });
        }
    }
    if let Some(desk) = disc
        .displays
        .iter()
        .find(|d| d.kind == "desktop" && d.active)
    {
        return Ok(desk.ns.clone());
    }
    Err(StageRefusal::NoDisplay)
}

fn build_discovery(cfg: &StageConfig, scan: &Daemons, ns_filter: &str) -> Discovery {
    let mut candidates: BTreeSet<String> = BTreeSet::new();
    candidates.insert("default".to_owned());
    if !cfg.display_ns.is_empty() {
        candidates.insert(cfg.display_ns.clone());
    }
    for ns in scan.keys() {
        candidates.insert(ns.clone());
    }
    if !ns_filter.is_empty() {
        candidates.insert(ns_filter.to_owned());
    }

    let mut displays = Vec::new();
    let mut terminals = Vec::new();

    for ns in candidates {
        let doc = scan.get(&ns);
        let Some(cls) = classify_ns(cfg, &ns, doc) else {
            continue;
        };
        let ids: Vec<String> = doc
            .map(|d| d.terminals.iter().map(|t| t.id.clone()).collect())
            .unwrap_or_default();
        let staged_by = if ids.is_empty() {
            BTreeMap::new()
        } else {
            staged_map_for_ns(&ns, &ids)
        };

        if let Some(d) = doc
            && (ns_filter.is_empty() || ns_filter == ns)
        {
            for t in &d.terminals {
                if let Some(by) = staged_by.get(&t.id) {
                    terminals.push(StagedTerminal {
                        ns: ns.clone(),
                        id: t.id.clone(),
                        cwd: resolve_terminal_cwd(&t.pwd, &t.cwd),
                        title: t.title.clone(),
                        created_at: t.created_at,
                        by: by.clone(),
                    });
                }
            }
        }

        // Only surface the host's `agents` namespace in `displays` when it
        // actually holds staged terminals or the caller explicitly filtered for
        // it, keeping `--list` focused on displays.
        if cls.kind == "agents" && staged_by.is_empty() && ns_filter != ns {
            continue;
        }
        if !ns_filter.is_empty() && ns_filter != ns {
            continue;
        }

        displays.push(DisplayInfo {
            ns,
            kind: cls.kind.to_owned(),
            viewer: cls.viewer,
            running: doc.is_some(),
            active: cls.active,
            terminals: ids.len(),
            staged: staged_by.len(),
        });
    }

    displays.sort_by(|a, b| {
        b.active
            .cmp(&a.active)
            .then_with(|| kind_rank(&a.kind).cmp(&kind_rank(&b.kind)))
            .then_with(|| a.ns.cmp(&b.ns))
    });
    terminals.sort_by(|a, b| a.ns.cmp(&b.ns).then_with(|| a.id.cmp(&b.id)));

    let active_ns = pick_active_ns_label(cfg, &displays);
    Discovery {
        active_ns,
        displays,
        terminals,
    }
}

fn kind_rank(kind: &str) -> u8 {
    match kind {
        "configured" => 0,
        "display" => 1,
        "desktop" => 2,
        "agents" => 3,
        _ => 4,
    }
}

fn pick_active_ns_label(cfg: &StageConfig, displays: &[DisplayInfo]) -> String {
    if !cfg.display_ns.is_empty()
        && let Some(d) = displays.iter().find(|d| d.ns == cfg.display_ns && d.active)
    {
        return d.ns.clone();
    }
    let viewed: Vec<&DisplayInfo> = displays
        .iter()
        .filter(|d| d.kind == "display" && d.active)
        .collect();
    match viewed.len() {
        1 => return viewed[0].ns.clone(),
        0 => {}
        _ => return String::new(),
    }
    if let Some(desk) = displays.iter().find(|d| d.kind == "desktop" && d.active) {
        return desk.ns.clone();
    }
    String::new()
}

/// Lists the sorted names of live, non-exiting `g3d-termd` namespaces found in
/// [`crate::socket_dir`].
///
/// Enforces [`check_test_server`] and [`check_socket_dir`], validates every
/// `termd-<ns>.sock` filename, and probes each candidate over its socket so
/// stale sockets and exiting daemons are omitted.
pub fn running_termd_namespaces() -> Result<Vec<String>> {
    check_test_server()?;
    let mut live = BTreeSet::new();
    for ns in termd_socket_namespaces(&socket_dir())? {
        if let Ok(Some(doc)) = status_of_ns(&ns)
            && !doc.daemon.exiting
        {
            live.insert(ns);
        }
    }
    Ok(live.into_iter().collect())
}

/// The namespace of each valid `termd-<ns>.sock` socket (not symlink) in `dir`;
/// empty when `dir` doesn't exist.
fn termd_socket_namespaces(dir: &Path) -> Result<Vec<String>> {
    if let Err(err) = check_socket_dir(dir) {
        if err.chain().any(|e| {
            e.downcast_ref::<io::Error>()
                .is_some_and(|ioe| ioe.kind() == io::ErrorKind::NotFound)
        }) {
            return Ok(Vec::new());
        }
        return Err(err);
    }

    let entries = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };

    use std::os::unix::fs::FileTypeExt as _;
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(ns) = name
            .to_str()
            .and_then(|s| s.strip_prefix("termd-"))
            .and_then(|r| r.strip_suffix(".sock"))
        else {
            continue;
        };
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.file_type().is_socket() && validate_termd_name("termd namespace", ns).is_ok() {
            out.push(ns.to_owned());
        }
    }
    Ok(out)
}

fn scan_socket_dir() -> Result<Daemons> {
    let mut out = Daemons::new();
    for ns in termd_socket_namespaces(&socket_dir())? {
        if let Some(doc) = status_of_ns(&ns)?
            && !doc.daemon.exiting
        {
            out.insert(ns, doc);
        }
    }
    Ok(out)
}

fn status_of_ns(ns: &str) -> Result<Option<StatusDoc>> {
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

    let res = with_read_conn_as(ns, true, &STAGE_CLIENT, |c| {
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
    });

    match res {
        Ok(doc) => Ok(Some(doc)),
        Err(err) if is_not_running(&err) => Ok(None),
        Err(err) => Err(err),
    }
}

#[derive(Deserialize)]
struct EnvEntry {
    name: String,
    value: String,
    #[serde(default)]
    source: String,
}

/// Queries `Op::Env` for every terminal in `ids` over a single connection to
/// `ns`, returning `id -> staged_by` for each terminal carrying
/// `RMUXAI_STAGED=1` (`source == "request"`).
fn staged_map_for_ns(ns: &str, ids: &[String]) -> BTreeMap<String, String> {
    #[derive(Deserialize)]
    struct EnvReplyBody {
        #[serde(default)]
        env: Vec<EnvEntry>,
    }

    if ids.is_empty() {
        return BTreeMap::new();
    }
    let res = with_read_conn_as(ns, true, &STAGE_CLIENT, |c| {
        if !c.welcome.features.iter().any(|f| f == "env") {
            return Ok(BTreeMap::new());
        }
        let mut out = BTreeMap::new();
        for id in ids {
            let Ok(reply) = request::<EnvReplyBody>(
                c,
                g3d_wire::Op::Env(g3d_wire::EnvQuery { id: id.clone() }),
            ) else {
                continue;
            };
            let is_staged = reply.env.iter().any(|e| {
                e.source == "request" && e.name == STAGED_ENV_KEY && e.value == STAGED_ENV_VAL
            });
            if is_staged {
                let by = reply
                    .env
                    .iter()
                    .find(|e| e.source == "request" && e.name == STAGED_BY_ENV_KEY)
                    .map(|e| e.value.clone())
                    .unwrap_or_default();
                out.insert(id.clone(), by);
            }
        }
        Ok(out)
    });
    res.unwrap_or_default()
}

fn check_creatable_id(cfg: &StageConfig, id: &str) -> Result<()> {
    if id.is_empty() {
        return Ok(());
    }
    validate_terminal_id(id)?;
    if id == "rmux-bus" {
        bail!("terminal id \"rmux-bus\" is reserved for the agent bus");
    }
    let prefix = cfg.effective_session_prefix();
    if !prefix.is_empty() && id.starts_with(prefix) {
        bail!(
            "terminal id {} starts with {}, which is reserved for agent sessions",
            quote(id),
            quote(prefix)
        );
    }
    Ok(())
}

fn check_cwd_dir(cwd: &str) -> Result<()> {
    if cwd.is_empty() {
        return Ok(());
    }
    if !Path::new(cwd).is_absolute() {
        bail!("working directory {} must be an absolute path", quote(cwd));
    }
    match std::fs::metadata(cwd) {
        Ok(m) if m.is_dir() => Ok(()),
        Ok(_) => bail!("working directory {} is not a directory", quote(cwd)),
        Err(e) => bail!(
            "working directory {}: {}",
            quote(cwd),
            agent_base::gostd::os::errno_text(&e)
        ),
    }
}

/// Creates a terminal in `ns` (starting its daemon if need be) with a clean
/// login environment marked [`STAGED_ENV_KEY`], named `explicit_id` or the
/// first free `stage-N`, and returns its id and working directory.
fn create_clean_terminal(
    cfg: &StageConfig,
    ns: &str,
    explicit_id: &str,
    cwd: &str,
    by: &str,
) -> Result<(String, String)> {
    #[derive(Deserialize)]
    struct CreateReplyBody {
        id: String,
        #[serde(default)]
        cwd: String,
    }

    let mut c = ensure_daemon_as(ns, &cfg.daemon_bin, true, &STAGE_CLIENT)?;
    let mut env = BTreeMap::new();
    env.insert(STAGED_ENV_KEY.to_owned(), Some(STAGED_ENV_VAL.to_owned()));
    if !by.is_empty() && !by.contains('\0') {
        env.insert(STAGED_BY_ENV_KEY.to_owned(), Some(by.to_owned()));
    }
    let taken: BTreeSet<String> = if explicit_id.is_empty() {
        status_of_ns(ns)?
            .map(|d| d.terminals.into_iter().map(|t| t.id).collect())
            .unwrap_or_default()
    } else {
        BTreeSet::new()
    };
    let mut minted = (1u64..)
        .map(|n| format!("{STAGE_ID_PREFIX}{n}"))
        .filter(|id| !taken.contains(id));
    for _attempt in 0..8 {
        let id = if explicit_id.is_empty() {
            minted.next().expect("an endless sequence")
        } else {
            explicit_id.to_owned()
        };
        let create = g3d_wire::Create {
            id: id.clone(),
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            cwd: (!cwd.is_empty()).then(|| cwd.to_owned()),
            env: Some(env.clone()),
            env_base: None,
            if_exists: Some(g3d_wire::IfExists::Error),
            ..Default::default()
        };
        match request::<CreateReplyBody>(&mut c, g3d_wire::Op::Create(create)) {
            Ok(reply) if reply.cwd.is_empty() => return Ok((reply.id, cwd.to_owned())),
            Ok(reply) => return Ok((reply.id, reply.cwd)),
            Err(err) if is_wire_code(&err, g3d_wire::code::EXISTS) && explicit_id.is_empty() => {}
            Err(err) if is_wire_code(&err, g3d_wire::code::EXISTS) => bail!(
                "terminal {} already exists in namespace {}; pick another --id (agent stage always opens a new terminal; agent keys --terminal types into an existing one)",
                quote(&id),
                quote(ns)
            ),
            Err(err) => return Err(wrap_err(format!("creating terminal {}", quote(&id)), err)),
        }
    }
    bail!(
        "could not allocate a free {STAGE_ID_PREFIX}<N> terminal id in namespace {}",
        quote(ns)
    )
}

/// Types `text` into `id` and, with `run`, presses Enter once it shows on
/// screen. Returns the screen and whether Enter was pressed.
fn type_then_run(
    ns: &str,
    id: &str,
    text: &str,
    run: bool,
) -> Result<std::result::Result<(String, bool), StageRefusal>> {
    if let Some(refusal) = type_text(ns, id, text, false)? {
        return Ok(Err(refusal));
    }
    let (screen, shown) = wait_for_echo(ns, id, text);
    if !(run && shown) {
        return Ok(Ok((screen, false)));
    }
    Ok(match type_text(ns, id, "", true)? {
        Some(refusal) => Err(refusal),
        None => Ok((screen, true)),
    })
}

/// Types `text` into `id` (then Enter if `enter`) the way `agent keys
/// --terminal` does, as an attached writer.
fn type_text(ns: &str, id: &str, text: &str, enter: bool) -> Result<Option<StageRefusal>> {
    let ops = Client::for_input(Options {
        namespace: ns.to_owned(),
        client: STAGE_CLIENT_NAME.to_owned(),
        ..Default::default()
    })?;
    let (ns, id) = (ns.to_owned(), id.to_owned());
    Ok(
        crate::typing::type_into(&ops, &id, text, enter)?.map(|refusal| match refusal {
            crate::typing::Refusal::InputFull => StageRefusal::InputFull { ns, id },
            crate::typing::Refusal::NoTerminal => StageRefusal::NoTerminal { ns, id },
        }),
    )
}

fn capture_plain(ns: &str, id: &str) -> Result<String> {
    #[derive(Deserialize)]
    struct CaptureBody {
        #[serde(default)]
        text: String,
    }

    let mut text = with_read_conn_as(ns, true, &STAGE_CLIENT, |c| {
        let reply: CaptureBody = request(
            c,
            g3d_wire::Op::Capture(g3d_wire::Capture {
                id: id.to_owned(),
                format: Some(g3d_wire::CaptureFormat::Plain),
                history_rows: Some(0),
                unwrap: None,
            }),
        )?;
        Ok(reply.text)
    })?;
    text = text.replace("\r\n", "\n");
    Ok(text)
}

/// Waits (bounded) until the new terminal's shell has drawn its prompt: the
/// screen is non-empty and unchanged across one poll.
fn wait_for_prompt(ns: &str, id: &str) {
    let deadline = Instant::now() + PROMPT_WAIT_TIMEOUT;
    let mut prev = String::new();
    while Instant::now() < deadline {
        std::thread::sleep(POLL);
        let Ok(cur) = capture_plain(ns, id) else {
            return;
        };
        if !cur.trim().is_empty() && cur == prev {
            return;
        }
        prev = cur;
    }
}

/// Waits (bounded) until `text` shows at the end of the screen, where a fresh
/// prompt's line holds it, returning the screen and whether it did.
fn wait_for_echo(ns: &str, id: &str, text: &str) -> (String, bool) {
    let want: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    let deadline = Instant::now() + ECHO_WAIT_TIMEOUT;
    let mut screen = String::new();
    while Instant::now() < deadline {
        screen = capture_plain(ns, id).unwrap_or_default();
        let shown: String = screen.chars().filter(|c| !c.is_whitespace()).collect();
        if shown.ends_with(&want) {
            return (screen, true);
        }
        std::thread::sleep(POLL);
    }
    (screen, false)
}

fn trim_screen(raw: &str, max_lines: usize) -> String {
    let mut lines: Vec<&str> = raw.lines().map(str::trim_end).collect();
    while lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    while lines.first().is_some_and(|l| l.is_empty()) {
        lines.remove(0);
    }
    if lines.len() > max_lines {
        lines = lines[lines.len() - max_lines..].to_vec();
    }
    lines.join("\n")
}

fn kill_terminal_any(ns: &str, id: &str) -> Result<()> {
    let mut c = match dial_namespace_as(ns, true, &STAGE_CLIENT) {
        Ok(c) => c,
        Err(err) if is_not_running(&err) => return Ok(()),
        Err(err) => return Err(err),
    };
    let kill = g3d_wire::Kill {
        id: id.to_owned(),
        signal: None,
    };
    match request_raw(&mut c, g3d_wire::Op::Kill(kill)) {
        Ok(_) => Ok(()),
        Err(err) if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) => Ok(()),
        Err(err) => Err(wrap_err(format!("killing terminal {}", quote(id)), err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{Client, Options, SubscriberStatus};
    use crate::testing;
    use std::collections::HashMap;

    /// A status document for one namespace whose single terminal has these
    /// `(client, role)` subscribers.
    fn doc_with(subs: &[(&str, &str)]) -> StatusDoc {
        StatusDoc {
            daemon: DaemonStatus {
                connections: 8,
                ..Default::default()
            },
            terminals: vec![TerminalStatus {
                id: "t1".into(),
                subscribers: subs
                    .iter()
                    .map(|(client, role)| SubscriberStatus {
                        client: (*client).into(),
                        role: (*role).into(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn display(ns: &str, kind: &str, active: bool) -> DisplayInfo {
        DisplayInfo {
            ns: ns.into(),
            kind: kind.into(),
            active,
            ..Default::default()
        }
    }

    /// The config a host has when `display_clients` isn't set.
    fn default_cfg() -> StageConfig {
        StageConfig {
            display_clients: agent_base::config::Config::default().display_clients(),
            ..Default::default()
        }
    }

    fn cfg_with(clients: &[&str]) -> StageConfig {
        StageConfig {
            display_clients: clients.iter().map(|c| c.to_string()).collect(),
            ..Default::default()
        }
    }

    /// What `stage` without `--ns` picks given each namespace's status.
    fn pick(
        cfg: &StageConfig,
        namespaces: &[(&str, StatusDoc)],
    ) -> std::result::Result<String, StageRefusal> {
        let displays = namespaces
            .iter()
            .filter_map(|(ns, doc)| {
                classify_ns(cfg, ns, Some(doc)).map(|c| display(ns, c.kind, c.active))
            })
            .collect();
        pick_display_ns(
            cfg,
            &Discovery {
                displays,
                ..Default::default()
            },
        )
    }

    /// Asserts `cfg` admits no namespace through any of `clients`, in any role.
    fn assert_no_client_admits(cfg: &StageConfig, clients: &[&str]) {
        for client in clients {
            for role in ["watch", "attach", "own"] {
                let doc = doc_with(&[(client, role)]);
                for ns in ["rs-stage", "wall", "wall-host", "custom"] {
                    assert!(
                        classify_ns(cfg, ns, Some(&doc)).is_none(),
                        "{ns} admitted by {client:?} ({role}) with {:?}",
                        cfg.display_clients
                    );
                }
            }
        }
    }

    #[test]
    fn write_boundary_admits_only_display_viewed_default_configured_and_agents() {
        let cfg = default_cfg();
        assert_eq!(cfg.display_clients, ["glyph-host-stage"]);

        // A namespace the default display client views is a display, whatever its name,
        // and the viewer shown is the client's own name.
        let viewed = doc_with(&[("glyph-host-stage", "watch")]);
        for ns in ["rs-stage", "custom", "wall"] {
            let cls = classify_ns(&cfg, ns, Some(&viewed)).expect(ns);
            assert_eq!((cls.kind, cls.active), ("display", true), "{ns}");
            assert_eq!(cls.viewer, "glyph-host-stage");
        }

        // Any other client name admits nothing: a retired wall's, names that only resemble
        // the configured one, a namespace's name, or its connection count.
        assert_no_client_admits(
            &cfg,
            &[
                "glyph3d-wall",
                "glyph3d-wall/1",
                "glyph3d-native",
                "glyph3d-cli/attach",
                "glyph-host-stage2",
                "glyph-host-stage/x",
                "Glyph-Host-Stage",
                " glyph-host-stage",
                "glyph-stage",
                "tinytab-stage",
                "rmuxai-auto/stage",
                "",
            ],
        );
        for ns in ["wall", "rs-stage", "rs-wall", "stage"] {
            assert!(
                classify_ns(&cfg, ns, None).is_none(),
                "{ns} admitted by name"
            );
            assert!(
                classify_ns(&cfg, ns, Some(&doc_with(&[]))).is_none(),
                "{ns} admitted with no viewer"
            );
        }

        // `default` and the agents namespace are always writable; a viewer makes them active.
        let desk = classify_ns(&cfg, "default", None).unwrap();
        assert_eq!((desk.kind, desk.active), ("desktop", false));
        let desk = classify_ns(&cfg, "default", Some(&doc_with(&[("g3d", "attach")]))).unwrap();
        assert_eq!(
            (desk.kind, desk.active, desk.viewer.as_str()),
            ("desktop", true, "g3d")
        );
        let agents = classify_ns(&cfg, "agents", None).unwrap();
        assert_eq!((agents.kind, agents.active), ("agents", false));

        // A display showing agent screens leaves the agents namespace an agents namespace.
        let agents = classify_ns(&cfg, "agents", Some(&viewed)).unwrap();
        assert_eq!((agents.kind, agents.active), ("agents", true));

        // The configured display namespace is writable by name.
        let cfg = StageConfig {
            display_ns: "kiosk".into(),
            ..default_cfg()
        };
        assert_eq!(classify_ns(&cfg, "kiosk", None).unwrap().kind, "configured");
        assert_eq!(
            classify_ns(&cfg, "kiosk", Some(&viewed)).unwrap().kind,
            "display"
        );
    }

    #[test]
    fn display_clients_are_exact_names_and_replace_the_default() {
        // A custom name is admitted, and the default it replaced no longer is.
        let cfg = cfg_with(&["kiosk-view"]);
        let cls = classify_ns(&cfg, "lobby", Some(&doc_with(&[("kiosk-view", "watch")]))).unwrap();
        assert_eq!((cls.kind, cls.viewer.as_str()), ("display", "kiosk-view"));
        assert_no_client_admits(
            &cfg,
            &[
                "glyph-host-stage",
                "kiosk-view2",
                "kiosk-vie",
                "Kiosk-View",
                "KIOSK-VIEW",
                " kiosk-view",
                "kiosk-view ",
                "kiosk-view/1",
                "kiosk",
                "",
            ],
        );

        // An empty list admits no client: only the configured, default and agents namespaces.
        let none = cfg_with(&[]);
        assert_no_client_admits(&none, &["glyph-host-stage", "kiosk-view"]);
        assert_eq!(classify_ns(&none, "default", None).unwrap().kind, "desktop");
        assert_eq!(classify_ns(&none, "agents", None).unwrap().kind, "agents");
        let configured = StageConfig {
            display_ns: "lobby".into(),
            ..none
        };
        assert_eq!(
            classify_ns(&configured, "lobby", None).unwrap().kind,
            "configured"
        );
    }

    #[test]
    fn pick_display_prefers_the_one_display_namespace_then_an_attached_default() {
        let cfg = StageConfig::default();
        let disc = |displays: Vec<DisplayInfo>| Discovery {
            displays,
            ..Default::default()
        };
        assert_eq!(
            pick_display_ns(
                &cfg,
                &disc(vec![
                    display("default", "desktop", true),
                    display("rs-stage", "display", true),
                    display("agents", "agents", true),
                ])
            ),
            Ok("rs-stage".to_owned())
        );
        assert_eq!(
            pick_display_ns(
                &cfg,
                &disc(vec![
                    display("default", "desktop", true),
                    display("agents", "agents", true)
                ])
            ),
            Ok("default".to_owned())
        );
        assert_eq!(
            pick_display_ns(
                &cfg,
                &disc(vec![
                    display("default", "desktop", false),
                    display("agents", "agents", true)
                ])
            ),
            Err(StageRefusal::NoDisplay)
        );

        // Two display clients viewing two namespaces are ambiguous; on one namespace they aren't.
        let cfg = cfg_with(&["kiosk-view", "wall-view"]);
        assert_eq!(
            pick(
                &cfg,
                &[
                    ("lobby", doc_with(&[("kiosk-view", "watch")])),
                    ("hall", doc_with(&[("wall-view", "watch")])),
                ]
            ),
            Err(StageRefusal::AmbiguousDisplay {
                namespaces: vec!["lobby".into(), "hall".into()]
            })
        );
        assert_eq!(
            pick(
                &cfg,
                &[
                    (
                        "lobby",
                        doc_with(&[("kiosk-view", "watch"), ("wall-view", "watch")])
                    ),
                    ("hall", doc_with(&[("someone-else", "watch")])),
                ]
            ),
            Ok("lobby".to_owned())
        );
    }

    #[test]
    fn discovery_finds_a_display_stages_and_runs_in_new_terminals_only() {
        if !testing::available() {
            return;
        }
        let mut srv = testing::setup();
        srv.env().set("LEAKED_CALLER_VAR", "must-not-appear");

        // A background daemon with a terminal nobody views, and a retired wall's viewer.
        let bg = srv.new_client("wall-host").unwrap();
        bg.create_session("bg-1", &HashMap::new()).unwrap();
        let _wall = testing::view_terminal_in_dir(srv.dir(), "wall-host", "bg-1", "glyph3d-native")
            .unwrap();

        // The default display client views a terminal in `custom-stage`.
        testing::create_terminal_in_dir(srv.dir(), "custom-stage", "viewed").unwrap();
        let _stage =
            testing::view_terminal_in_dir(srv.dir(), "custom-stage", "viewed", "glyph-host-stage")
                .unwrap();

        let cfg = default_cfg();
        let disc = list_staged(&cfg, "").unwrap().unwrap();
        assert_eq!(disc.active_ns, "custom-stage");
        assert!(
            disc.displays
                .iter()
                .any(|d| d.ns == "custom-stage" && d.kind == "display" && d.active),
            "displays: {:?}",
            disc.displays
        );
        assert!(
            !disc.displays.iter().any(|d| d.ns == "wall-host"),
            "wall-host must not be listed as a display: {:?}",
            disc.displays
        );

        // `--ns wall-host` is refused for staging, listing and closing.
        let bad = stage_command(
            &cfg,
            &StageOptions {
                ns: "wall-host".into(),
                text: "echo nope".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(bad.reason(), REASON_DISALLOWED_NS);
        assert_eq!(
            list_staged(&cfg, "wall-host")
                .unwrap()
                .unwrap_err()
                .reason(),
            REASON_DISALLOWED_NS
        );
        assert_eq!(
            close_staged(&cfg, "wall-host", "bg-1")
                .unwrap()
                .unwrap_err()
                .reason(),
            REASON_DISALLOWED_NS
        );
        assert!(bg.session_exists("bg-1").unwrap());

        // Auto-picks `custom-stage` and stages without Enter.
        let staged_mark = srv.dir().join("staged.mark");
        let staged_text = format!(
            "printf x >> {}; echo staged-$((6*7))",
            staged_mark.display()
        );
        let out = stage_command(
            &cfg,
            &StageOptions {
                text: staged_text.clone(),
                by: "lead@workstation".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.staged.ns, "custom-stage");
        assert_eq!(out.staged.id, "stage-1");
        assert_eq!(out.staged.kind, "display");
        assert!(!out.staged.ran);
        assert!(out.staged.active);
        assert!(
            out.staged.screen.contains("echo staged-$((6*7))"),
            "screen:\n{}",
            out.staged.screen
        );
        assert!(
            !out.staged.screen.contains("staged-42"),
            "command ran without Enter!\n{}",
            out.staged.screen
        );

        // `env_base: None` kept caller's LEAKED_CALLER_VAR out, and recorded RMUXAI_STAGED.
        let stage_client = Client::new(Options {
            namespace: "custom-stage".into(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(stage_client.session_env("stage-1", "RMUXAI_STAGED"), "1");
        assert_eq!(
            stage_client.session_env("stage-1", "RMUXAI_STAGED_BY"),
            "lead@workstation"
        );
        assert_eq!(stage_client.session_env("stage-1", "LEAKED_CALLER_VAR"), "");

        // `--id` names a new terminal only: an existing one is refused, never typed into.
        let taken = stage_command(
            &cfg,
            &StageOptions {
                id: "stage-1".into(),
                text: "echo second".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(format!("{taken:#}").contains("already exists"), "{taken:#}");

        // `run` opens the next terminal, types, and presses Enter once: the command runs.
        let run_mark = srv.dir().join("run.mark");
        let run = stage_command(
            &cfg,
            &StageOptions {
                text: format!("printf x >> {}; echo ran-$((40+2))", run_mark.display()),
                run: true,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!((run.staged.id.as_str(), run.staged.ran), ("stage-2", true));
        let waiter = testing::new_test_client("custom-stage");
        waiter
            .wait_screen("stage-2", 20, Duration::from_secs(5), |s| {
                s.contains("ran-42")
            })
            .unwrap();
        assert_eq!(std::fs::read_to_string(&run_mark).unwrap(), "x");
        // The plain stage before it still waits for a person.
        assert!(!staged_mark.exists(), "plain stage ran its command");
        assert_eq!(
            stage_client
                .capture("stage-1", 20)
                .unwrap()
                .matches("staged-42")
                .count(),
            0
        );

        // Refuses to close a terminal not created by `agent stage`.
        stage_client
            .create_session("user-shell", &HashMap::new())
            .unwrap();
        let close_unowned = close_staged(&cfg, "", "user-shell").unwrap().unwrap_err();
        assert_eq!(close_unowned.reason(), REASON_NOT_STAGED);
        assert!(stage_client.session_exists("user-shell").unwrap());

        // Closes `stage-1` while leaving `user-shell` and the daemon running.
        let closed = close_staged(&cfg, "", "stage-1").unwrap().unwrap();
        assert_eq!(closed.ns, "custom-stage");
        assert_eq!(closed.id, "stage-1");
        assert!(!stage_client.session_exists("stage-1").unwrap());
        assert!(stage_client.session_exists("user-shell").unwrap());
    }

    #[test]
    fn refuses_no_display_holds_enter_until_shown_and_checks_text() {
        if !testing::available() {
            return;
        }
        let _srv = testing::setup();
        let cfg = StageConfig {
            display_ns: "lab".into(),
            ..default_cfg()
        };

        // No display client views anything and nothing is attached to `default` -> `no_display`.
        let err = stage_command(
            &default_cfg(),
            &StageOptions {
                text: "echo hi".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(err.reason(), REASON_NO_DISPLAY);

        // A namespace outside the boundary is refused in run mode too.
        let err = stage_command(
            &cfg,
            &StageOptions {
                ns: "elsewhere".into(),
                text: "echo hi".into(),
                run: true,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(err.reason(), REASON_DISALLOWED_NS);

        // A terminal whose program doesn't echo: typed text never shows, so Enter is held.
        let mute = stage_command(
            &cfg,
            &StageOptions {
                ns: "lab".into(),
                id: "mute".into(),
                text: "exec sh -c 'stty -echo; echo mute-$((6*7)); exec cat'".into(),
                run: true,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert!(mute.staged.ran);
        let lab = testing::new_test_client("lab");
        lab.wait_screen("mute", 20, Duration::from_secs(5), |s| {
            s.contains("mute-42")
        })
        .unwrap();
        let (_, ran) = type_then_run("lab", "mute", "echo hidden", true)
            .unwrap()
            .unwrap();
        assert!(!ran, "Enter pressed without the text on screen");
        // cat prints a line when it ends: had Enter gone in, the sentinel would print alone.
        assert_eq!(type_text("lab", "mute", "SENTINEL", true).unwrap(), None);
        let screen = lab
            .wait_screen("mute", 20, Duration::from_secs(5), |s| {
                s.contains("SENTINEL")
            })
            .unwrap();
        assert!(screen.contains("echo hiddenSENTINEL"), "screen:\n{screen}");

        // Control characters and oversize text are rejected, in both modes.
        let too_long = "x".repeat(agent_base::config::MAX_STAGE_TEXT_CHARS + 1);
        for run in [false, true] {
            for bad in [
                "",
                "echo hi\n",
                "echo hi\r",
                "echo\thi",
                "echo \x03",
                "echo \x1b[2J",
                too_long.as_str(),
            ] {
                let opts = StageOptions {
                    ns: "default".into(),
                    text: bad.into(),
                    run,
                    ..Default::default()
                };
                assert!(stage_command(&cfg, &opts).is_err(), "accepted {bad:?}");
            }
        }
    }

    #[test]
    fn running_termd_namespaces_lists_live_sorted_and_skips_stale_and_invalid() {
        use std::os::unix::fs::PermissionsExt as _;

        if !testing::available() {
            return;
        }
        let srv = testing::setup();
        testing::create_terminal_in_dir(srv.dir(), "rs-stage", "t1").unwrap();
        testing::create_terminal_in_dir(srv.dir(), "default", "t1").unwrap();
        testing::create_terminal_in_dir(srv.dir(), "agents", "t1").unwrap();

        // Stale non-socket, stale unclosed Unix socket, invalid filename, and symlink entries must be omitted.
        std::fs::write(srv.dir().join("termd-stale.sock"), b"").unwrap();
        let dead_sock =
            std::os::unix::net::UnixListener::bind(srv.dir().join("termd-dead.sock")).unwrap();
        drop(dead_sock);
        std::fs::write(srv.dir().join("termd-bad name.sock"), b"").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            srv.dir().join("termd-agents.sock"),
            srv.dir().join("termd-link.sock"),
        )
        .unwrap();

        let got = running_termd_namespaces().unwrap();
        assert_eq!(got, vec!["agents", "default", "rs-stage"]);

        // Unsafe socket dir permissions fail closed.
        std::fs::set_permissions(srv.dir(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = running_termd_namespaces();
        std::fs::set_permissions(srv.dir(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            err.is_err(),
            "unsafe 0755 socket dir must fail closed, got {err:?}"
        );
    }
}
