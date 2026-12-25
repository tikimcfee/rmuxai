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

use crate::client::{Client, Options, StatusDoc, resolve_terminal_cwd};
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
    /// Run `text` now in the new terminal's login shell, which stays when it
    /// ends, instead of typing it for a person.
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
    for (ns, doc) in groups(ns_filter)? {
        let ids: Vec<String> = doc.terminals.iter().map(|t| t.id.clone()).collect();
        let Some(staged_by) = staged_map_for_ns(&ns, &ids)? else {
            continue;
        };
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
    let argv = if opts.run {
        Some(run_argv(&opts.text)?)
    } else {
        None
    };
    let (id, cwd) = create_clean_terminal(cfg, ns, &opts.id, &opts.cwd, &opts.by, argv)?;
    let screen = if opts.run {
        capture_plain(ns, &id).unwrap_or_default()
    } else {
        wait_for_prompt(ns, &id);
        if let Some(refusal) = type_text(ns, &id, &opts.text)? {
            return Ok(Err(refusal));
        }
        wait_for_echo(ns, &id, &opts.text)
    };
    Ok(Ok(StagedResult {
        ns: ns.to_owned(),
        id,
        ran: opts.run,
        cwd,
        screen: trim_screen(&screen, MAX_SCREEN_LINES),
    }))
}

/// How `--run` starts its terminal: the user's login shell, interactive, runs
/// `text` as its argument (never spliced into the script), so the line means
/// what it would typed at that shell's prompt; then it becomes an interactive
/// login shell. Ctrl-C stops the command, not the terminal: the script catches
/// INT while it runs (a caught signal is reset for the command itself).
const RUN_SCRIPT: &str = r#"printf '%s\n' "$ $1"; trap : INT; eval "$1"; trap - INT; exec "$0" -l"#;

fn run_argv(text: &str) -> Result<Vec<String>> {
    let shell = std::env::var("SHELL")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "/bin/sh".to_owned());
    if Path::new(&shell).file_name().is_some_and(|n| n == "fish") {
        bail!(
            "agent stage --run needs a POSIX-style login shell (this one is fish); stage without --run"
        );
    }
    Ok(vec![
        shell.clone(),
        "-lic".to_owned(),
        RUN_SCRIPT.to_owned(),
        shell,
        text.to_owned(),
    ])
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
    for (cand, doc) in groups(ns)? {
        if !doc.terminals.iter().any(|t| t.id == id) {
            continue;
        }
        match staged_map_for_ns(&cand, &ids)? {
            Some(by) if by.contains_key(id) => staged.push(cand),
            Some(_) => unowned.push(cand),
            None => {}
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

/// Running `g3d-termd` namespace paired with its holder and brain PIDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermdDaemonPids {
    pub ns: String,
    pub holder_pid: Option<u32>,
    pub brain_pid: Option<u32>,
}

/// Lists live, non-exiting `g3d-termd` namespaces with their holder and brain
/// PIDs in [`crate::socket_dir`] over direct Unix socket `Op::Status` (zero
/// subprocesses).
pub fn running_termd_daemon_pids() -> Result<Vec<TermdDaemonPids>> {
    check_test_server()?;
    let mut out = Vec::new();
    for ns in termd_socket_namespaces(&socket_dir())? {
        if let Ok(Some(doc)) = status_of_ns(&ns)
            && !doc.daemon.exiting
        {
            let holder_pid = doc.daemon.holder.and_then(|r| r.pid);
            let brain_pid = doc.daemon.brain.and_then(|r| r.pid);
            out.push(TermdDaemonPids {
                ns,
                holder_pid,
                brain_pid,
            });
        }
    }
    out.sort_by(|a, b| a.ns.cmp(&b.ns));
    Ok(out)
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

/// The status of group `ns`, or of every live group when `ns` is empty. A
/// group that doesn't answer fails a named `ns`; among all groups it is
/// skipped and named on stderr, so one stuck daemon doesn't hide the rest.
fn groups(ns: &str) -> Result<Vec<(String, StatusDoc)>> {
    if !ns.is_empty() {
        return Ok(status_of_ns(ns)?
            .filter(|d| !d.daemon.exiting)
            .map(|d| (ns.to_owned(), d))
            .into_iter()
            .collect());
    }
    let mut out = Vec::new();
    for ns in termd_socket_namespaces(&socket_dir())? {
        match status_of_ns(&ns) {
            Ok(Some(doc)) if !doc.daemon.exiting => out.push((ns, doc)),
            Ok(_) => {}
            Err(err) => eprintln!("agent stage: skipping namespace {}: {err:#}", quote(&ns)),
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn status_of_ns(ns: &str) -> Result<Option<StatusDoc>> {
    #[derive(Deserialize)]
    struct StatusReplyBody {
        #[serde(default)]
        status: StatusDoc,
    }
    let res = with_read_conn_as(ns, true, &STAGE_CLIENT, |c| {
        let reply: StatusReplyBody =
            request(c, g3d_wire::Op::Status).map_err(|e| wrap_err("termd status", e))?;
        Ok(reply.status)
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
/// `RMUXAI_STAGED=1` (`source == "request"`). `None`: the group ended since its
/// status was read, as groups do.
fn staged_map_for_ns(ns: &str, ids: &[String]) -> Result<Option<BTreeMap<String, String>>> {
    #[derive(Deserialize)]
    struct EnvReplyBody {
        #[serde(default)]
        env: Vec<EnvEntry>,
    }

    if ids.is_empty() {
        return Ok(Some(BTreeMap::new()));
    }
    let staged = with_read_conn_as(ns, true, &STAGE_CLIENT, |c| {
        let mut out = BTreeMap::new();
        for id in ids {
            let query = g3d_wire::Op::Env(g3d_wire::EnvQuery { id: id.clone() });
            let reply = match request::<EnvReplyBody>(c, query) {
                Ok(reply) => reply,
                // It ended since the status was read.
                Err(err) if is_wire_code(&err, g3d_wire::code::NO_TERMINAL) => continue,
                Err(err) => return Err(wrap_err(format!("termd env of {}", quote(id)), err)),
            };
            let request_var = |name: &str| {
                reply
                    .env
                    .iter()
                    .find(|e| e.source == "request" && e.name == name)
                    .map(|e| e.value.clone())
            };
            if request_var(STAGED_ENV_KEY).as_deref() == Some(STAGED_ENV_VAL) {
                out.insert(
                    id.clone(),
                    request_var(STAGED_BY_ENV_KEY).unwrap_or_default(),
                );
            }
        }
        Ok(out)
    });
    match staged {
        Ok(out) => Ok(Some(out)),
        Err(_) if matches!(status_of_ns(ns), Ok(None)) => Ok(None),
        Err(err) => Err(err),
    }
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

/// Creates a terminal in `ns` (starting its daemon if need be) with a clean
/// login environment marked [`STAGED_ENV_KEY`], named `explicit_id` or the
/// first free `stage-N`, and returns its id and working directory.
fn create_clean_terminal(
    cfg: &StageConfig,
    ns: &str,
    explicit_id: &str,
    cwd: &str,
    by: &str,
    argv: Option<Vec<String>>,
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
            argv: argv.clone(),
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

/// Types `text` into `id` the way `agent keys --terminal` does, as an
/// attached writer.
fn type_text(ns: &str, id: &str, text: &str) -> Result<Option<StageRefusal>> {
    let ops = Client::for_input(Options {
        namespace: ns.to_owned(),
        client: STAGE_CLIENT_NAME.to_owned(),
        ..Default::default()
    })?;
    let (ns, id) = (ns.to_owned(), id.to_owned());
    Ok(
        crate::typing::type_into(&ops, &id, text, false)?.map(|refusal| match refusal {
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
/// prompt's line holds it, and returns the screen.
fn wait_for_echo(ns: &str, id: &str, text: &str) -> String {
    let want: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    let deadline = Instant::now() + ECHO_WAIT_TIMEOUT;
    loop {
        let screen = capture_plain(ns, id).unwrap_or_default();
        let shown: String = screen.chars().filter(|c| !c.is_whitespace()).collect();
        if shown.ends_with(&want) || Instant::now() >= deadline {
            return screen;
        }
        std::thread::sleep(POLL);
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

    /// Shells in tests start in the private dir: never the real HOME or its history.
    fn private_shell(srv: &mut testing::TestServer, shell: &str) {
        let home = srv.dir().to_path_buf();
        srv.env().set("HOME", &home);
        srv.env().set("HISTFILE", home.join("history"));
        srv.env().set("SHELL", shell);
    }

    /// Groups end while a list is being read: that is an answer, not a failure.
    #[test]
    fn a_group_that_ended_holds_no_staged_terminals() {
        let _srv = testing::setup();
        assert_eq!(
            staged_map_for_ns("ended", &["stage-1".to_owned()]).unwrap(),
            None
        );
    }

    #[test]
    fn stages_and_runs_in_new_terminals_and_closes_only_its_own() {
        if !testing::available() {
            return;
        }
        let mut srv = testing::setup();
        private_shell(&mut srv, "/bin/bash");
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
        // A long temp dir wraps the command across rows.
        let typed = out.screen.replace('\n', "");
        assert!(
            typed.contains("echo staged-$((6*7))"),
            "screen:\n{}",
            out.screen
        );
        assert!(
            !typed.contains("staged-42"),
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
    fn run_means_what_the_shell_means_and_ends_at_a_prompt() {
        if !testing::available() {
            return;
        }
        for shell in ["/bin/bash", "/bin/zsh"] {
            if !Path::new(shell).exists() {
                continue;
            }
            let mut srv = testing::setup();
            private_shell(&mut srv, shell);
            let lab = testing::new_test_client("lab");
            // Quotes, $(), !! and a trailing comment as the shell reads them; never typed.
            let out = stage(
                "lab",
                "odd",
                r#"echo "a'b" $(echo sub) !! done # not printed"#,
                true,
            )
            .unwrap()
            .unwrap();
            assert!(out.ran);
            let screen = lab
                .wait_screen("odd", 20, Duration::from_secs(5), |s| s.contains("a'b sub"))
                .unwrap();
            let printed = screen.lines().find(|l| l.starts_with("a'b sub")).unwrap();
            assert!(!printed.contains("not printed"), "{shell}:\n{screen}");
            // An unbalanced quote is the shell's syntax error, and a prompt follows.
            stage("lab", "bad", "echo 'unclosed", true)
                .unwrap()
                .unwrap();
            lab.wait_screen("bad", 20, Duration::from_secs(5), |s| {
                s.contains("unmatched") || s.contains("unexpected EOF")
            })
            .unwrap();
            assert!(
                lab.session_exists("bad").unwrap(),
                "{shell}: no prompt after the error"
            );
        }
    }

    #[test]
    fn ctrl_c_stops_a_run_command_not_its_terminal() {
        if !testing::available() {
            return;
        }
        for shell in ["/bin/bash", "/bin/sh"] {
            if !Path::new(shell).exists() {
                continue;
            }
            let mut srv = testing::setup();
            private_shell(&mut srv, shell);
            let lab = testing::new_test_client("lab");
            // Ctrl-C waits for the command's own output: until it runs, the shell would swallow it.
            let text = "(echo up-$((40+1)); exec sleep 600)";
            stage("lab", "long", text, true).unwrap().unwrap();
            lab.wait_screen("long", 20, Duration::from_secs(5), |s| s.contains("up-41"))
                .unwrap();
            lab.send_special_key("long", "ctrl+c").unwrap();
            lab.send_keys("long", "echo back-$((40+2))").unwrap();
            lab.send_special_key("long", "Enter").unwrap();
            lab.wait_screen("long", 20, Duration::from_secs(5), |s| {
                s.contains("back-42")
            })
            .unwrap_or_else(|e| panic!("{shell}: no shell after Ctrl-C: {e:#}"));
        }
    }

    #[test]
    fn checks_text_in_both_modes() {
        if !testing::available() {
            return;
        }
        let mut srv = testing::setup();
        private_shell(&mut srv, "/bin/bash");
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
        use std::io::{Read as _, Write as _};
        use std::os::unix::fs::PermissionsExt as _;
        use std::os::unix::net::UnixListener;

        use g3d_wire::frame::{self, FrameDecoder, ty};
        use serde_json::{Value, json};

        fn start_mock_status_server(sock_path: &Path, ns: &str, exiting: bool) -> UnixListener {
            let ln = UnixListener::bind(sock_path).expect("bind mock status socket");
            let ln_clone = ln.try_clone().expect("clone listener");
            let ns = ns.to_owned();
            std::thread::spawn(move || {
                let Ok((mut conn, _)) = ln_clone.accept() else {
                    return;
                };
                let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
                let mut buf = [0u8; 4096];
                let mut read_frame = |conn: &mut std::os::unix::net::UnixStream| {
                    loop {
                        if let Ok(Some(f)) = dec.next_frame() {
                            return Some(f);
                        }
                        let n = conn.read(&mut buf).ok()?;
                        if n == 0 {
                            return None;
                        }
                        dec.feed(&buf[..n]);
                    }
                };
                let Some(hello) = read_frame(&mut conn) else {
                    return;
                };
                if hello.ty != ty::HELLO {
                    return;
                }
                let welcome = json!({
                    "proto": [1, 5],
                    "daemon": "g3d-termd/test",
                    "engine": "mock",
                    "ns": ns,
                    "pid": std::process::id(),
                    "features": ["status"],
                    "max_frame": frame::DEFAULT_MAX_FRAME,
                });
                if conn
                    .write_all(&frame::encode_json(ty::WELCOME, 0, &welcome))
                    .is_err()
                {
                    return;
                }
                while let Some(req_frame) = read_frame(&mut conn) {
                    if req_frame.ty != ty::REQUEST {
                        continue;
                    }
                    let Ok(req) = serde_json::from_slice::<Value>(&req_frame.payload) else {
                        continue;
                    };
                    let op = req.get("op").and_then(Value::as_str).unwrap_or("");
                    let reply = json!({
                        "req": req["req"],
                        "ok": true,
                        "op": op,
                        "status": { "daemon": { "exiting": exiting } },
                    });
                    if conn
                        .write_all(&frame::encode_json(ty::REPLY, 0, &reply))
                        .is_err()
                    {
                        break;
                    }
                }
            });
            ln
        }

        let mut env = testing::EnvGuard::lock();
        let dir = tempfile::Builder::new()
            .prefix("rmux-ns-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let dir_str = dir.path().to_string_lossy().into_owned();
        env.set("G3D_TERMD_DIR", &dir_str);
        env.set(crate::client::TEST_SERVER_ENV, &dir_str);
        env.remove("G3D_TERMD_SOCKET");

        let _l1 =
            start_mock_status_server(&dir.path().join("termd-rs-stage.sock"), "rs-stage", false);
        let _l2 =
            start_mock_status_server(&dir.path().join("termd-default.sock"), "default", false);
        let _l3 = start_mock_status_server(&dir.path().join("termd-agents.sock"), "agents", false);
        let _l4 =
            start_mock_status_server(&dir.path().join("termd-draining.sock"), "draining", true);

        // Stale non-socket, stale unclosed Unix socket, invalid filename, and symlink entries must be omitted.
        std::fs::write(dir.path().join("termd-stale.sock"), b"").unwrap();
        let dead_sock = UnixListener::bind(dir.path().join("termd-dead.sock")).unwrap();
        drop(dead_sock);
        std::fs::write(dir.path().join("termd-bad name.sock"), b"").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            dir.path().join("termd-agents.sock"),
            dir.path().join("termd-link.sock"),
        )
        .unwrap();

        let got = running_termd_namespaces().unwrap();
        assert_eq!(got, vec!["agents", "default", "rs-stage"]);

        // Unsafe socket dir permissions fail closed.
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = running_termd_namespaces();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            err.is_err(),
            "unsafe 0755 socket dir must fail closed, got {err:?}"
        );
    }
}
