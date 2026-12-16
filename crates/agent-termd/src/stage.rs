//! `agent stage`: open a new terminal in a group (a `g3d-termd` namespace),
//! type a command into it, and press Enter only when asked.
//!
//! - Every terminal is new: staging never types into an existing one. The
//!   group is `--ns`, else [`STAGE_DEFAULT_NS`]; its daemon starts if need be.
//! - Text is one line: no control characters, at most
//!   [`agent_base::config::MAX_STAGE_TEXT_CHARS`] (`validate_stage_text`).
//!   Enter goes in only with [`StageOptions::run`], once the typed text shows
//!   at the end of the screen.
//! - New terminals start with `env_base: None` (`g3d new --clean`, the desktop
//!   session's environment rather than `agent`'s or `agent bus run`'s) and
//!   carry `RMUXAI_STAGED=1` (`source == "request"` in `Op::Env`), which
//!   `--list` and `--close` check: stage never closes a terminal it didn't open.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use agent_base::config::{validate_stage_text, validate_termd_name};
use agent_base::gostd::strconv::quote;
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::client::{
    Client, DaemonStatus, Options, StatusDoc, TerminalStatus, resolve_terminal_cwd,
};
use crate::paths::{check_test_server, socket_dir, validate_terminal_id};
use crate::wire::{
    HelloClient, check_socket_dir, dial_namespace_as, ensure_daemon_as, is_not_running,
    is_wire_code, request, request_raw, with_read_conn_as, wrap_err,
};

const STAGE_CLIENT_NAME: &str = "rmuxai-auto/stage";
const STAGE_CLIENT: HelloClient = HelloClient::from_static_ascii(STAGE_CLIENT_NAME);

/// The group a stage without `--ns` opens its terminal in.
pub const STAGE_DEFAULT_NS: &str = "default";
/// Request-env marker proving `agent stage` created a terminal.
pub const STAGED_ENV_KEY: &str = "RMUXAI_STAGED";
/// Value paired with [`STAGED_ENV_KEY`].
pub const STAGED_ENV_VAL: &str = "1";
/// Request-env key recording who staged the terminal (`name@host`, sanitized).
pub const STAGED_BY_ENV_KEY: &str = "RMUXAI_STAGED_BY";
/// Prefix used when minting default terminal ids (`stage-1`, `stage-2`, ...).
pub const STAGE_ID_PREFIX: &str = "stage-";

// Structured refusal codes shared with `agent_bus` and `--json` output.
pub const REASON_NOT_STAGED: &str = "not_staged";
pub const REASON_NO_TERMINAL: &str = "no_terminal";
pub const REASON_INPUT_FULL: &str = "input_full";

const DEFAULT_COLS: u16 = 120;
const DEFAULT_ROWS: u16 = 40;
const PROMPT_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
const ECHO_WAIT_TIMEOUT: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(25);
const MAX_SCREEN_LINES: usize = 12;

/// Host configuration for creating terminals.
#[derive(Clone, Debug, Default)]
pub struct StageConfig {
    /// Agent session prefix (default `"agent-"`), refused as an `--id` prefix.
    pub session_prefix: String,
    /// Optional explicit path to `g3d-termd`.
    pub daemon_bin: String,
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

/// The terminal a stage opened.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedResult {
    pub ns: String,
    pub id: String,
    /// Enter was pressed ([`StageOptions::run`] and the typed text showed).
    #[serde(default)]
    pub ran: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub screen: String,
}

/// Parameters for [`stage_command`].
#[derive(Clone, Debug, Default)]
pub struct StageOptions {
    /// Group to open the terminal in (`""`: [`STAGE_DEFAULT_NS`]).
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

/// Structured reasons why a stage or close request was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageRefusal {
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
            Self::NotStaged { ns, id } => format!(
                "terminal {} in namespace {}{on_host} wasn't created by agent stage; agent stage never closes terminals it didn't create",
                quote(id),
                quote(ns)
            ),
            Self::NoTerminal { ns, id } if ns.is_empty() => format!(
                "no staged terminal {}{on_host} (agent stage --list shows them)",
                quote(id)
            ),
            Self::NoTerminal { ns, id } => format!(
                "no terminal {} in namespace {}{on_host}",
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

/// The terminals `agent stage` opened, in every group (or only `ns_filter`),
/// sorted by group then id.
pub fn list_staged(ns_filter: &str) -> Result<Vec<StagedTerminal>> {
    check_test_server()?;
    if !ns_filter.is_empty() {
        validate_termd_name("termd namespace", ns_filter)?;
    }
    let mut out = Vec::new();
    for (ns, doc) in scan_socket_dir()? {
        if !ns_filter.is_empty() && ns != ns_filter {
            continue;
        }
        let ids: Vec<String> = doc.terminals.iter().map(|t| t.id.clone()).collect();
        let staged_by = staged_map_for_ns(&ns, &ids);
        for t in doc.terminals {
            if let Some(by) = staged_by.get(&t.id) {
                out.push(StagedTerminal {
                    ns: ns.clone(),
                    cwd: resolve_terminal_cwd(&t.pwd, &t.cwd),
                    title: t.title,
                    created_at: t.created_at,
                    by: by.clone(),
                    id: t.id,
                });
            }
        }
    }
    Ok(out)
}

/// Opens a new terminal in `opts.ns` (else [`STAGE_DEFAULT_NS`]), types
/// `opts.text` (then Enter with `opts.run`, once the text shows), and captures
/// the screen.
pub fn stage_command(
    cfg: &StageConfig,
    opts: &StageOptions,
) -> Result<std::result::Result<StagedResult, StageRefusal>> {
    check_test_server()?;
    validate_stage_text(&opts.text)?;
    let ns = if opts.ns.is_empty() {
        STAGE_DEFAULT_NS
    } else {
        validate_termd_name("termd namespace", &opts.ns)?;
        &opts.ns
    };
    check_creatable_id(cfg, &opts.id)?;
    check_cwd_dir(&opts.cwd)?;
    let (id, cwd) = create_clean_terminal(cfg, ns, &opts.id, &opts.cwd, &opts.by)?;
    wait_for_prompt(ns, &id);
    Ok(
        type_then_run(ns, &id, &opts.text, opts.run)?.map(|(screen, ran)| StagedResult {
            ns: ns.to_owned(),
            id,
            ran,
            cwd,
            screen: trim_screen(&screen, MAX_SCREEN_LINES),
        }),
    )
}

/// Closes a terminal created by `agent stage` in `ns`, or in whichever group
/// holds `id` when `ns` is empty, refusing any other terminal and never
/// stopping the group's daemon. Returns the group it closed in.
pub fn close_staged(ns: &str, id: &str) -> Result<std::result::Result<String, StageRefusal>> {
    check_test_server()?;
    validate_terminal_id(id)?;
    if !ns.is_empty() {
        validate_termd_name("termd namespace", ns)?;
    }
    let ids = [id.to_owned()];
    let (mut staged, mut unowned) = (Vec::new(), Vec::new());
    for (cand, doc) in scan_socket_dir()? {
        if (!ns.is_empty() && cand != ns) || !doc.terminals.iter().any(|t| t.id == id) {
            continue;
        }
        if staged_map_for_ns(&cand, &ids).contains_key(id) {
            staged.push(cand);
        } else {
            unowned.push(cand);
        }
    }
    let target = match (staged.len(), unowned.pop()) {
        (1, _) => staged.remove(0),
        (0, Some(ns)) => {
            return Ok(Err(StageRefusal::NotStaged {
                ns,
                id: id.to_owned(),
            }));
        }
        (0, None) => {
            return Ok(Err(StageRefusal::NoTerminal {
                ns: ns.to_owned(),
                id: id.to_owned(),
            }));
        }
        _ => bail!(
            "staged terminal {} exists in several namespaces ({}); pass --ns <ns> to choose one",
            quote(id),
            staged
                .iter()
                .map(|s| quote(s))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    kill_terminal_any(&target, id)?;
    Ok(Ok(target))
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

fn scan_socket_dir() -> Result<BTreeMap<String, StatusDoc>> {
    let mut out = BTreeMap::new();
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
    let prefix = if cfg.session_prefix.is_empty() {
        "agent-"
    } else {
        &cfg.session_prefix
    };
    if id.starts_with(prefix) {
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
    use crate::client::{Client, Options};
    use crate::testing;
    use std::collections::HashMap;

    fn stage(
        ns: &str,
        id: &str,
        text: &str,
        run: bool,
    ) -> Result<std::result::Result<StagedResult, StageRefusal>> {
        stage_command(
            &StageConfig::default(),
            &StageOptions {
                ns: ns.into(),
                id: id.into(),
                text: text.into(),
                run,
                by: "lead@workstation".into(),
                ..Default::default()
            },
        )
    }

    #[test]
    fn stages_and_runs_in_new_terminals_and_closes_only_its_own() {
        if !testing::available() {
            return;
        }
        let mut srv = testing::setup();
        srv.env().set("LEAKED_CALLER_VAR", "must-not-appear");

        // Without --ns: a new terminal in `default`, typed, not run.
        let staged_mark = srv.dir().join("staged.mark");
        let text = format!(
            "printf x >> {}; echo staged-$((6*7))",
            staged_mark.display()
        );
        let out = stage("", "", &text, false).unwrap().unwrap();
        assert_eq!(
            (out.ns.as_str(), out.id.as_str(), out.ran),
            ("default", "stage-1", false)
        );
        assert!(
            out.screen.contains("echo staged-$((6*7))"),
            "screen:\n{}",
            out.screen
        );
        assert!(
            !out.screen.contains("staged-42"),
            "ran without Enter!\n{}",
            out.screen
        );

        // In any group: a new terminal with a clean environment, marked as stage's.
        let lab = Client::new(Options {
            namespace: "lab".into(),
            ..Default::default()
        })
        .unwrap();
        lab.create_session("user-shell", &HashMap::new()).unwrap();
        let out = stage("lab", "", "echo lab", false).unwrap().unwrap();
        assert_eq!((out.ns.as_str(), out.id.as_str()), ("lab", "stage-1"));
        assert_eq!(lab.session_env("stage-1", "RMUXAI_STAGED"), "1");
        assert_eq!(
            lab.session_env("stage-1", "RMUXAI_STAGED_BY"),
            "lead@workstation"
        );
        assert_eq!(lab.session_env("stage-1", "LEAKED_CALLER_VAR"), "");

        // An id that exists is refused, never typed into.
        for id in ["stage-1", "user-shell"] {
            let err = stage("lab", id, "echo second", false).unwrap_err();
            assert!(format!("{err:#}").contains("already exists"), "{err:#}");
        }

        // `run` presses Enter once: the command runs; the plain stage still waits.
        let run_mark = srv.dir().join("run.mark");
        let text = format!("printf x >> {}; echo ran-$((40+2))", run_mark.display());
        let out = stage("lab", "", &text, true).unwrap().unwrap();
        assert_eq!((out.id.as_str(), out.ran), ("stage-2", true));
        let waiter = testing::new_test_client("lab");
        waiter
            .wait_screen("stage-2", 20, Duration::from_secs(5), |s| {
                s.contains("ran-42")
            })
            .unwrap();
        assert_eq!(std::fs::read_to_string(&run_mark).unwrap(), "x");
        assert!(!staged_mark.exists(), "the plain stage ran its command");

        // --list: stage's own terminals in every group, by group then id.
        let listed: Vec<(String, String)> = list_staged("")
            .unwrap()
            .into_iter()
            .map(|t| (t.ns, t.id))
            .collect();
        let want = [
            ("default", "stage-1"),
            ("lab", "stage-1"),
            ("lab", "stage-2"),
        ];
        assert_eq!(listed, want.map(|(n, i)| (n.to_string(), i.to_string())));
        assert_eq!(list_staged("lab").unwrap().len(), 2);

        // --close: an id in two groups asks for --ns; one stage didn't open is refused.
        let err = close_staged("", "stage-1").unwrap_err();
        assert!(format!("{err:#}").contains("pass --ns"), "{err:#}");
        assert_eq!(
            close_staged("lab", "stage-1").unwrap(),
            Ok("lab".to_string())
        );
        assert_eq!(
            close_staged("", "stage-1").unwrap(),
            Ok("default".to_string())
        );
        let refused = close_staged("", "user-shell").unwrap().unwrap_err();
        assert_eq!(refused.reason(), REASON_NOT_STAGED);
        assert!(lab.session_exists("user-shell").unwrap());
        assert!(lab.session_exists("stage-2").unwrap());
        assert_eq!(
            close_staged("", "ghost").unwrap().unwrap_err().reason(),
            REASON_NO_TERMINAL
        );
    }

    #[test]
    fn holds_enter_until_the_text_shows_and_checks_text() {
        if !testing::available() {
            return;
        }
        let _srv = testing::setup();

        // A terminal whose program doesn't echo: typed text never shows, so Enter is held.
        let mute = stage(
            "lab",
            "mute",
            "exec sh -c 'stty -echo; echo mute-$((6*7)); exec cat'",
            true,
        )
        .unwrap()
        .unwrap();
        assert!(mute.ran);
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
                assert!(stage("lab", "", bad, run).is_err(), "accepted {bad:?}");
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
