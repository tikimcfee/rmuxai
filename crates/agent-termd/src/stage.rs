//! Display-namespace discovery and command staging (`agent stage`).
//!
//! Safety invariants enforced here:
//! - Staging never presses Enter, and rejects empty text, text over
//!   [`agent_base::config::MAX_STAGE_TEXT_CHARS`], and any control character
//!   (`\n`, `\r`, `\t`, ESC, Ctrl-C, NUL, ...).
//! - Writes (`create`, `send_keys`, `c-u` draft clear, `kill`) only ever target
//!   a namespace classified as a display or the host's agent namespace
//!   (`agents_ns`): one a display client views (a subscriber on one of its
//!   terminals whose termd client name is exactly one of
//!   [`StageConfig::display_clients`]), `"default"`, or the configured display
//!   namespace. Every other namespace is refused, whatever its name.
//! - New terminals start with `env_base: None` (`g3d new --clean`, inheriting
//!   the desktop session's environment rather than `agent` or `agent bus run`)
//!   and carry `RMUXAI_STAGED=1` (`source == "request"` in `Op::Env`).
//! - Existing terminals are reused (`--id`) or closed (`--close`) only when
//!   `Op::Env` proves `RMUXAI_STAGED=1` (`source == "request"`), and reuse
//!   clears a prior draft with `Ctrl-U` only when the terminal's foreground is
//!   its own shell (`processes <= 1`) and not on the alternate screen.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use agent_base::config::{validate_stage_text, validate_termd_name};
use agent_base::gostd::strconv::quote;
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::chord::parse_special_key;
use crate::client::{
    DEFAULT_NAMESPACE, DaemonStatus, StatusDoc, TerminalStatus, resolve_terminal_cwd,
};
use crate::paths::{check_test_server, socket_dir, validate_terminal_id};
use crate::wire::{
    HelloClient, WireError, check_socket_dir, dial_namespace_as, ensure_daemon_as, is_not_running,
    is_wire_code, request, request_raw, with_read_conn_as, wrap_err,
};

const STAGE_CLIENT: HelloClient = HelloClient::from_static_ascii("rmuxai-auto/stage");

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
pub const REASON_BUSY: &str = "busy";
pub const REASON_INPUT_FULL: &str = "input_full";

const DEFAULT_COLS: u16 = 120;
const DEFAULT_ROWS: u16 = 40;
const PROMPT_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const PROMPT_POLL: Duration = Duration::from_millis(40);
const CLEAR_WAIT_TIMEOUT: Duration = Duration::from_millis(125);
const ECHO_WAIT_TIMEOUT: Duration = Duration::from_millis(500);
const ECHO_POLL: Duration = Duration::from_millis(25);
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
    #[serde(default)]
    pub created: bool,
    #[serde(default)]
    pub replaced: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub viewer: String,
    #[serde(default)]
    pub active: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd_mismatch: String,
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
    /// Terminal id (`""` mints the first unused `stage-N`).
    pub id: String,
    /// Command line to type without Enter.
    pub text: String,
    /// Working directory for newly created terminals (resolved absolute path).
    pub cwd: String,
    /// True when the caller explicitly passed `--cwd` (used to surface
    /// `cwd_mismatch` when reusing an existing terminal in another directory).
    pub cwd_explicit: bool,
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
    /// Existing terminal was not created by `agent stage`.
    NotStaged { ns: String, id: String },
    /// Named terminal does not exist (on `--close`, or raced exit).
    NoTerminal { ns: String, id: String },
    /// Existing staged terminal is on the alternate screen or running a child program.
    Busy {
        ns: String,
        id: String,
        detail: String,
    },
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
            Self::Busy { .. } => REASON_BUSY,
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
                "terminal {} in namespace {}{on_host} wasn't created by agent stage; agent stage never takes over or closes terminals it didn't create",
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
            Self::Busy { ns, id, detail } => format!(
                "staged terminal {} in namespace {}{on_host} {detail}; wait for it to return to its shell prompt or omit --id to open a new terminal",
                quote(id),
                quote(ns)
            ),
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

/// Opens (or reuses `--id` in) a display or agent namespace, types `opts.text`
/// without pressing Enter, and captures the resulting screen.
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

    let existing_doc = scan.get(&target_ns);
    let existing_term = if !opts.id.is_empty() {
        existing_doc.and_then(|d| d.terminals.iter().find(|t| t.id == opts.id))
    } else {
        None
    };

    let (id, created, replaced, final_cwd, cwd_mismatch) = if let Some(t) = existing_term {
        // Reusing an existing terminal: verify `agent stage` created it, check
        // that its foreground is its own shell and not on the alt screen, and
        // clear any prior draft with Ctrl-U.
        let staged_by = staged_map_for_ns(&target_ns, std::slice::from_ref(&t.id));
        if !staged_by.contains_key(&t.id) {
            return Ok(Err(StageRefusal::NotStaged {
                ns: target_ns,
                id: opts.id.clone(),
            }));
        }
        if t.alt {
            return Ok(Err(StageRefusal::Busy {
                ns: target_ns,
                id: opts.id.clone(),
                detail: "is on the alternate screen".to_owned(),
            }));
        }
        if t.processes > 1 {
            return Ok(Err(StageRefusal::Busy {
                ns: target_ns,
                id: opts.id.clone(),
                detail: format!(
                    "is running a foreground command ({} processes)",
                    t.processes
                ),
            }));
        }

        let replaced = match clear_draft_line(&target_ns, &opts.id)? {
            Ok(r) => r,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let actual_cwd = resolve_terminal_cwd(&t.pwd, &t.cwd);
        let mismatch =
            if opts.cwd_explicit && !opts.cwd.is_empty() && !same_dir(&actual_cwd, &opts.cwd) {
                opts.cwd.clone()
            } else {
                String::new()
            };
        (opts.id.clone(), false, replaced, actual_cwd, mismatch)
    } else {
        check_creatable_id(cfg, &opts.id)?;
        check_cwd_dir(&opts.cwd)?;
        let (id, actual_cwd) =
            create_clean_terminal(cfg, &target_ns, &opts.id, &opts.cwd, &opts.by)?;
        wait_for_prompt(&target_ns, &id);
        (id, true, false, actual_cwd, String::new())
    };

    if let Some(refusal) = send_keys_no_enter(&target_ns, &id, &opts.text)? {
        return Ok(Err(refusal));
    }

    let raw_screen = wait_for_echo(&target_ns, &id, &opts.text);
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
            created,
            replaced,
            kind: cls.kind.to_owned(),
            viewer: cls.viewer,
            active: cls.active,
            cwd: final_cwd,
            cwd_mismatch,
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
    if id.starts_with("gx-") {
        bail!(
            "terminal id {} starts with \"gx-\", which displays reserve for attached agent screens",
            quote(id)
        );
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

fn same_dir(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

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

    let cwd_opt = (!cwd.is_empty()).then(|| cwd.to_owned());

    if !explicit_id.is_empty() {
        let create = g3d_wire::Create {
            id: explicit_id.to_owned(),
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            cwd: cwd_opt.clone(),
            env: Some(env),
            env_base: None,
            if_exists: Some(g3d_wire::IfExists::Error),
            ..Default::default()
        };
        let reply: CreateReplyBody = request(&mut c, g3d_wire::Op::Create(create))
            .map_err(|e| wrap_err(format!("creating terminal {}", quote(explicit_id)), e))?;
        let final_cwd = if reply.cwd.is_empty() {
            cwd.to_owned()
        } else {
            reply.cwd
        };
        return Ok((reply.id, final_cwd));
    }

    let taken: BTreeSet<String> = status_of_ns(ns)?
        .map(|d| d.terminals.into_iter().map(|t| t.id).collect())
        .unwrap_or_default();
    let mut next_n = 1u64;
    for _attempt in 0..8 {
        while taken.contains(&format!("{STAGE_ID_PREFIX}{next_n}")) {
            next_n += 1;
        }
        let cand = format!("{STAGE_ID_PREFIX}{next_n}");
        next_n += 1;
        let create = g3d_wire::Create {
            id: cand.clone(),
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            cwd: cwd_opt.clone(),
            env: Some(env.clone()),
            env_base: None,
            if_exists: Some(g3d_wire::IfExists::Error),
            ..Default::default()
        };
        match request::<CreateReplyBody>(&mut c, g3d_wire::Op::Create(create)) {
            Ok(reply) => {
                let final_cwd = if reply.cwd.is_empty() {
                    cwd.to_owned()
                } else {
                    reply.cwd
                };
                return Ok((reply.id, final_cwd));
            }
            Err(err) if is_wire_code(&err, g3d_wire::code::EXISTS) => continue,
            Err(err) => return Err(wrap_err(format!("creating terminal {}", quote(&cand)), err)),
        }
    }
    bail!(
        "could not allocate a free {STAGE_ID_PREFIX}<N> terminal id in namespace {}",
        quote(ns)
    )
}

fn with_attach_writer(
    ns: &str,
    id: &str,
    feature: &str,
    f: impl FnOnce(&mut g3d::Client, u32) -> Result<()>,
) -> Result<Option<StageRefusal>> {
    let mut c = match dial_namespace_as(ns, true, &STAGE_CLIENT) {
        Ok(c) => c,
        Err(err) if is_not_running(&err) => {
            return Ok(Some(StageRefusal::NoTerminal {
                ns: ns.to_owned(),
                id: id.to_owned(),
            }));
        }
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
            id: id.to_owned(),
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
        }),
    ) {
        Ok(s) => s,
        Err(err) if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) => {
            return Ok(Some(StageRefusal::NoTerminal {
                ns: ns.to_owned(),
                id: id.to_owned(),
            }));
        }
        Err(err) => return Err(err),
    };

    let op_res = f(&mut c, sub.handle);
    let _ = request_raw(
        &mut c,
        g3d_wire::Op::Unsubscribe(g3d_wire::HandleOnly { handle: sub.handle }),
    );
    if let Err(err) = op_res {
        return map_write_err(ns, id, err);
    }

    for frame in c.take_backlog() {
        if frame.ty == g3d_wire::frame::ty::EVENT
            && frame.stream == sub.handle
            && let Ok(g3d_wire::Event::Error { code, message }) =
                serde_json::from_slice(&frame.payload)
        {
            return map_write_err(ns, id, anyhow::Error::new(WireError::new(&code, message)));
        }
    }
    Ok(None)
}

fn map_write_err(ns: &str, id: &str, err: anyhow::Error) -> Result<Option<StageRefusal>> {
    if is_wire_code(&err, g3d_wire::code::INPUT_FULL) {
        return Ok(Some(StageRefusal::InputFull {
            ns: ns.to_owned(),
            id: id.to_owned(),
        }));
    }
    if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) {
        return Ok(Some(StageRefusal::NoTerminal {
            ns: ns.to_owned(),
            id: id.to_owned(),
        }));
    }
    let still_exists = status_of_ns(ns)?.is_some_and(|d| d.terminals.iter().any(|t| t.id == id));
    if !still_exists {
        return Ok(Some(StageRefusal::NoTerminal {
            ns: ns.to_owned(),
            id: id.to_owned(),
        }));
    }
    Err(err)
}

fn send_keys_no_enter(ns: &str, id: &str, text: &str) -> Result<Option<StageRefusal>> {
    validate_stage_text(text)?;
    with_attach_writer(ns, id, "", |c, handle| {
        for chunk in text.as_bytes().chunks(1 << 20) {
            c.input(handle, chunk)?;
        }
        Ok(())
    })
}

fn send_ctrl_u(ns: &str, id: &str) -> Result<Option<StageRefusal>> {
    let ev = parse_special_key("ctrl+u").expect("ctrl+u is a valid chord");
    with_attach_writer(ns, id, "key", |c, handle| {
        request_raw(c, g3d_wire::Op::Key(ev.into_wire_key(handle)))?;
        Ok(())
    })
}

/// Clears any unsubmitted draft on `id`'s prompt line with `Ctrl-U` and reports
/// whether the visible screen changed (meaning a draft was present and erased).
fn clear_draft_line(ns: &str, id: &str) -> Result<std::result::Result<bool, StageRefusal>> {
    let before = capture_plain(ns, id).unwrap_or_default();
    if let Some(refusal) = send_ctrl_u(ns, id)? {
        return Ok(Err(refusal));
    }
    let deadline = Instant::now() + CLEAR_WAIT_TIMEOUT;
    while Instant::now() < deadline {
        std::thread::sleep(ECHO_POLL);
        let cur = capture_plain(ns, id).unwrap_or_default();
        if cur != before {
            std::thread::sleep(ECHO_POLL);
            return Ok(Ok(true));
        }
    }
    Ok(Ok(false))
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

fn wait_for_prompt(ns: &str, id: &str) {
    let deadline = Instant::now() + PROMPT_WAIT_TIMEOUT;
    let mut prev = String::new();
    while Instant::now() < deadline {
        std::thread::sleep(PROMPT_POLL);
        let Ok(cur) = capture_plain(ns, id) else {
            return;
        };
        if !cur.trim().is_empty() {
            if cur == prev {
                return;
            }
            prev = cur;
        }
    }
}

fn wait_for_echo(ns: &str, id: &str, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let tail_start = chars.len().saturating_sub(24);
    let want: String = chars[tail_start..].iter().collect();

    let deadline = Instant::now() + ECHO_WAIT_TIMEOUT;
    let mut last = String::new();
    let mut matched_once = false;
    while Instant::now() < deadline {
        if let Ok(cur) = capture_plain(ns, id) {
            let flat: String = cur.chars().filter(|&c| c != '\n').collect();
            let has_tail = want.is_empty() || flat.contains(&want);
            if has_tail && matched_once && cur == last {
                return cur;
            }
            matched_once = has_tail;
            last = cur;
        }
        std::thread::sleep(ECHO_POLL);
    }
    if last.is_empty() {
        capture_plain(ns, id).unwrap_or_default()
    } else {
        last
    }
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
    fn discovery_finds_a_display_ignores_unviewed_daemons_and_stages_without_enter() {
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
        let out = stage_command(
            &cfg,
            &StageOptions {
                text: "echo staged-$((6*7))".into(),
                by: "lead@workstation".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.staged.ns, "custom-stage");
        assert_eq!(out.staged.id, "stage-1");
        assert_eq!(out.staged.kind, "display");
        assert!(out.staged.created);
        assert!(!out.staged.replaced);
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

        // Reusing `--id stage-1` while the draft sits on the line clears it with Ctrl-U.
        let reused = stage_command(
            &cfg,
            &StageOptions {
                id: "stage-1".into(),
                text: "echo second-$((20+22))".into(),
                by: "lead@workstation".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert!(!reused.staged.created);
        assert!(reused.staged.replaced, "expected draft replacement");
        assert!(
            reused.staged.screen.contains("echo second-$((20+22))")
                && !reused.staged.screen.contains("staged-$((6*7))")
                && !reused.staged.screen.contains("second-42"),
            "screen:\n{}",
            reused.staged.screen
        );

        // Now a person presses Enter: the second command runs, the first never did.
        stage_client.send_special_key("stage-1", "Enter").unwrap();
        let waiter = testing::new_test_client("custom-stage");
        let ran = waiter
            .wait_screen("stage-1", 20, Duration::from_secs(5), |s| {
                s.contains("second-42")
            })
            .unwrap();
        assert!(!ran.contains("staged-42"), "first draft ran:\n{ran}");

        // Refuses to reuse or close a terminal not created by `agent stage`.
        stage_client
            .create_session("user-shell", &HashMap::new())
            .unwrap();
        let reuse_unowned = stage_command(
            &cfg,
            &StageOptions {
                ns: "custom-stage".into(),
                id: "user-shell".into(),
                text: "echo hijack".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(reuse_unowned.reason(), REASON_NOT_STAGED);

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
    fn refuses_no_display_busy_terminal_and_control_chars() {
        use std::ffi::CString;
        use std::io::Read as _;
        use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
        use std::os::unix::ffi::OsStrExt as _;

        if !testing::available() {
            return;
        }
        let srv = testing::setup();
        let cfg = default_cfg();

        // No display client views anything and nothing is attached to `default` -> `no_display`.
        let err = stage_command(
            &cfg,
            &StageOptions {
                text: "echo hi".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(err.reason(), REASON_NO_DISPLAY);

        // Create a private FIFO inside the test dir so we wait on a kernel
        // readiness event proving the staged foreground child itself has
        // started and stayed alive (`exec sleep 30` keeps the child PID live
        // continuously after writing `"ok"`), avoiding false positives from
        // transient shell startup / preexec hook children (`processes > 1`).
        let fifo_path = srv.dir().join("busy.fifo");
        let c_fifo = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c_fifo` is a valid NUL-terminated path inside our private tempdir.
        assert_eq!(
            unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) },
            0,
            "mkfifo {}: {}",
            fifo_path.display(),
            io::Error::last_os_error()
        );
        // Open O_RDWR|O_NONBLOCK|O_CLOEXEC so poll(POLLIN) blocks cleanly on
        // both Linux and macOS with no premature POLLHUP before the writer opens.
        // SAFETY: `c_fifo` is a valid NUL-terminated path to the FIFO we created.
        let raw_fd = unsafe {
            libc::open(
                c_fifo.as_ptr(),
                libc::O_RDWR | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        };
        assert!(
            raw_fd >= 0,
            "open {}: {}",
            fifo_path.display(),
            io::Error::last_os_error()
        );
        // SAFETY: `raw_fd` is a freshly opened owned file descriptor.
        let mut fifo_file = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(raw_fd) });

        // Explicit `--ns default` stages in a detached terminal even with no viewer.
        let cmd = format!("sh -c 'printf ok > {}; exec sleep 30'", fifo_path.display());
        let out = stage_command(
            &cfg,
            &StageOptions {
                ns: "default".into(),
                id: "prep".into(),
                text: cmd,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.staged.ns, "default");
        assert!(!out.staged.active);

        // Must not have executed before Enter.
        let mut probe = [0u8; 2];
        assert_eq!(
            fifo_file.read(&mut probe).unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "staged command executed before Enter"
        );

        // Simulate the person pressing Enter and wait event-driven (zero sleeps)
        // on the FIFO until the foreground child itself signals it is running.
        let input = Client::for_input(Options {
            namespace: "default".into(),
            ..Default::default()
        })
        .unwrap();
        input.send_special_key("prep", "Enter").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut got = Vec::new();
        while got.len() < 2 {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(
                !left.is_zero(),
                "staged foreground child did not signal readiness on {}",
                fifo_path.display()
            );
            let mut pfd = libc::pollfd {
                fd: fifo_file.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
            // SAFETY: `pfd.fd` is our open FIFO descriptor.
            let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
            if rc < 0 {
                if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                panic!(
                    "poll {}: {}",
                    fifo_path.display(),
                    io::Error::last_os_error()
                );
            }
            if rc > 0 {
                let mut buf = [0u8; 16];
                match fifo_file.read(&mut buf) {
                    Ok(n) => got.extend_from_slice(&buf[..n]),
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    Err(e) => panic!("read {}: {e}", fifo_path.display()),
                }
            }
        }
        assert_eq!(&got[..2], b"ok");

        let busy = stage_command(
            &cfg,
            &StageOptions {
                ns: "default".into(),
                id: "prep".into(),
                text: "echo second".into(),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(busy.reason(), REASON_BUSY);

        close_staged(&cfg, "default", "prep").unwrap().unwrap();

        // Control characters and oversize text are rejected.
        for bad in [
            "",
            "echo hi\n",
            "echo hi\r",
            "echo\thi",
            "echo \x03",
            "echo \x1b[2J",
        ] {
            assert!(
                stage_command(
                    &cfg,
                    &StageOptions {
                        ns: "default".into(),
                        text: bad.into(),
                        ..Default::default()
                    },
                )
                .is_err(),
                "accepted {bad:?}"
            );
        }
        let too_long = "x".repeat(agent_base::config::MAX_STAGE_TEXT_CHARS + 1);
        assert!(
            stage_command(
                &cfg,
                &StageOptions {
                    ns: "default".into(),
                    text: too_long,
                    ..Default::default()
                },
            )
            .is_err()
        );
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
