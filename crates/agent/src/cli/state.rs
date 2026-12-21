//! `agent state`, `agent state set`, `agent state get`, `agent state list`, `agent state clear` (Go: internal/cli/state.go).
use agent_base::gostd::strconv::quote;
use agent_base::util;
use agent_bus::{AgentRef, Context, StateRequest, StateResponse};
use agent_service::AgentNotFoundError;
use agent_store::{StateEntry, Time};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::output::plural;
use super::remote::{call_remote, is_no_responders, parse_target};
use super::root::Ctx;

// `agent state`

pub const DOC: Doc = Doc {
    use_line: "state",
    short: "Read and write agents' key-value state",
    long: r#"State is a key-value store per agent, for coordination: an agent writes its
progress or results, others read them.

State is stored in each host's database, and belongs to an agent record:
only agents spawned on a host have state there, and cleanup deletes it. Keys
starting with "_" are written by status reports; e.g. "_result" holds a
Claude agent's latest reply (empty while a turn is running).

get and list read another host's agents too (name@host), over that host's
bus (op "state"), with the same output and exit codes; secrets in the values
come redacted. set and clear change this host's state only."#,
    example: r#"  agent state set helper progress "3/5 files done"
  agent state get helper _result
  agent state list helper@laptop-2"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            state_set_def(),
            state_get_def(),
            state_list_def(),
            state_clear_def(),
        ],
    )
}

// `agent state set`

pub const STATE_SET: Doc = Doc {
    use_line: "set <name> <key> <value>",
    short: "Set a state entry for an agent",
    long: r#"Set creates or updates a state entry for an agent spawned on this host.
It writes this host's state only: name@host is refused (get and list read
another host's agents).

A coordinator that wasn't spawned with "agent spawn" has no agent record, so
it can't have state: have it pass results through a helper's state or
messages instead."#,
    example: r#"  agent state set researcher status working
  agent state set researcher progress "50%""#,
    args: ArgRule::Exact(3),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent state set`.
#[derive(clap::Args, Debug, Clone)]
pub struct StateSetArgs {
    /// The positional arguments, checked against STATE_SET.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn state_set_def() -> Def {
    leaf!(STATE_SET, StateSetArgs, run_state_set)
}

/// A state entry as --json prints it.
#[derive(Serialize)]
struct StateJsonEntry<'a> {
    agent: &'a str,
    key: &'a str,
    value: &'a str,
    updated_at: Time,
}

fn to_state_json(e: &StateEntry) -> StateJsonEntry<'_> {
    StateJsonEntry {
        agent: &e.agent_name,
        key: &e.key,
        value: &e.value,
        updated_at: e.updated_at,
    }
}

/// Where a state read goes: an agent on this host, or one on another host,
/// read over that host's bus.
enum Target {
    Local(String),
    Remote(AgentRef),
}

/// Reads get's and list's agent argument: an agent on this host, which must
/// have a record (state rows belong to one), or name@<other host>, whose
/// host checks that itself.
fn state_target(ctx: &Ctx, arg: &str) -> anyhow::Result<Target> {
    let (r, remote) = parse_target(ctx, arg)?;
    if remote {
        return Ok(Target::Remote(r));
    }
    local_agent(ctx, &r.name)?;
    Ok(Target::Local(r.name))
}

/// Reads set's and clear's agent argument, which must name an agent on this
/// host: they write this host's database only, so "name@<other host>" is
/// refused rather than read as a local agent that has no state (Go:
/// stateAgent).
fn state_agent(ctx: &Ctx, arg: &str, cmd: &str) -> anyhow::Result<String> {
    let (r, remote) = parse_target(ctx, arg)?;
    if remote {
        anyhow::bail!(
            "agent state {cmd} changes this host's state only, and {r}'s is on {}: agent state get or list {r} reads it from here; to change it, have the agent do it (agent send {r} \"...\"), or run agent state {cmd} on {}",
            quote(&r.host),
            r.host
        );
    }
    local_agent(ctx, &r.name)?;
    Ok(r.name)
}

fn local_agent(ctx: &Ctx, name: &str) -> anyhow::Result<()> {
    ctx.service()?
        .agent(name)
        .map_err(|e| e.context("state belongs to an agent record"))?;
    Ok(())
}

/// Asks r's host for r's state: key, or with key empty every key. It says on
/// stderr which values came redacted or cut, and when the host doesn't
/// answer, what to run there.
fn remote_state(ctx: &Ctx, r: &AgentRef, key: &str) -> anyhow::Result<StateResponse> {
    let req = StateRequest {
        agent: String::new(),
        key: key.to_string(),
    };
    let resp = call_remote(ctx, &r.host, |c| c.state(&Context::background(), r, req))
        .inspect_err(|e| {
            if is_no_responders(e) || agent_bus::is_unanswered(e) {
                ctx.hint(format!(
                    "{host} serves state only if its bus allows it: on {host}, agent bus status shows its --remote-ops, and agent bus restart --remote-ops <that list>,state adds it (agent logs {r} --screen shows its screen meanwhile)",
                    host = r.host
                ));
            }
        })?;
    if !resp.cut.is_empty() {
        ctx.notice(format!(
            "{r}'s state from {} was cut to fit a bus message: {} left out of {} (agent state get {r} <key> reads one key).",
            r.host,
            plural(resp.truncated.max(0) as usize, "byte"),
            resp.cut.join(", ")
        ));
    }
    if !resp.redacted.is_empty() {
        ctx.notice(format!(
            "Secrets in {} from {} are redacted: the bus serves state with them replaced by markers.",
            resp.redacted.join(", "),
            r.host
        ));
    }
    Ok(resp)
}

/// A remote reply's entries as this host's store would hold them.
fn remote_entries(r: &AgentRef, resp: StateResponse) -> Vec<StateEntry> {
    resp.entries
        .into_iter()
        .map(|e| StateEntry {
            agent_name: r.name.clone(),
            key: e.key,
            value: e.value,
            updated_at: Time::from_timestamp_offset(e.updated_at.timestamp(), e.updated_at.offset()),
        })
        .collect()
}

pub fn run_state_set(ctx: &Ctx, args: &StateSetArgs) -> anyhow::Result<()> {
    let name = match state_agent(ctx, &args.args[0], "set") {
        Ok(name) => name,
        Err(err) => {
            if let Some(nf) = err.downcast_ref::<AgentNotFoundError>()
                && nf.session_of.is_empty()
                && nf.similar.is_empty()
            {
                anyhow::bail!(
                    "{err:#}; an agent not spawned on this host (e.g. a coordinator started by hand) has no record, so it can't have state: pass results with agent send, or through a helper's state"
                );
            }
            return Err(err);
        }
    };
    let key = &args.args[1];
    let value = &args.args[2];
    if matches!(
        key.as_str(),
        agent_service::STATE_KEY_LAUNCH_SPEC
            | agent_service::STATE_KEY_RESTART_GEN
            | agent_service::STATE_KEY_RESTART_STATE
            | agent_service::STATE_KEY_RESTART_ERROR
    ) {
        anyhow::bail!(
            "state key {} is managed internally by rmuxai and cannot be set with `agent state set`",
            quote(key)
        );
    }

    ctx.store()?.set_state(&StateEntry {
        agent_name: name.clone(),
        key: key.clone(),
        value: value.clone(),
        updated_at: Time::now(),
    })?;
    ctx.publish_changed(agent_bus::CHANGED_STATE, &name);

    ctx.write_out(&format!("Set {name}.{key} = {}.\n", quote(value)))
}

// `agent state get`

pub const STATE_GET: Doc = Doc {
    use_line: "get <name> <key>",
    short: "Print a state value",
    long: r#"Get prints a state value. It exits 1 if the key isn't set, printing nothing
on stdout; a key that is set but empty (e.g. "_result" during a turn) prints
an empty line and exits 0. "agent state list" prints every key.

name@host reads an agent on another host, over its bus, the same way. Secrets
in the value (tokens, keys, passwords, sign-in URLs' codes, emails) come
replaced by markers, said on stderr; a value too big for a bus message (512
KB) comes cut, said on stderr too."#,
    example: r#"  agent state get researcher status
  agent state get researcher _result --json
  agent state get researcher@laptop-2 _result"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent state get`.
#[derive(clap::Args, Debug, Clone)]
pub struct StateGetArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against STATE_GET.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn state_get_def() -> Def {
    leaf!(STATE_GET, StateGetArgs, run_state_get)
}

pub fn run_state_get(ctx: &Ctx, args: &StateGetArgs) -> anyhow::Result<()> {
    let key = &args.args[1];
    let entry = match state_target(ctx, &args.args[0])? {
        Target::Local(name) => match ctx.store()?.get_state(&name, key)? {
            Some(entry) => entry,
            None => return Err(missing_key(ctx, &name, key)),
        },
        Target::Remote(r) => {
            let resp = remote_state(ctx, &r, key)?;
            let keys = resp.keys.clone();
            match remote_entries(&r, resp).into_iter().find(|e| &e.key == key) {
                Some(entry) => entry,
                None => return Err(missing_key_in(&r.name, key, &keys)),
            }
        }
    };

    if args.json {
        return ctx.print_json(&to_state_json(&entry));
    }
    ctx.write_out(&format!("{}\n", entry.value))
}

/// The error for a state key that isn't set: it names close keys, or the keys
/// that are set.
fn missing_key(ctx: &Ctx, name: &str, key: &str) -> anyhow::Error {
    let keys: Vec<String> = ctx
        .store()
        .ok()
        .and_then(|s| s.list_state(name).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|e| e.key)
        .collect();
    missing_key_in(name, key, &keys)
}

/// missing_key, with keys the keys that are set.
fn missing_key_in(name: &str, key: &str, keys: &[String]) -> anyhow::Error {
    let msg = format!("agent {name} has no state {}", quote(key));
    let similar = util::similar(key, keys);
    if !similar.is_empty() {
        return anyhow::anyhow!("{msg}; did you mean {}?", util::or_list(&similar, None));
    }
    if keys.is_empty() {
        return anyhow::anyhow!("{msg} (it has no state yet)");
    }
    anyhow::anyhow!("{msg} (keys set: {})", keys.join(", "))
}

// `agent state list`

pub const STATE_LIST: Doc = Doc {
    use_line: "list <name>",
    short: "List all state entries for an agent",
    long: r#"List shows an agent's state entries, values cut to 30 characters (--json
has them whole).

name@host lists an agent on another host, over its bus, the same way, with
secrets in the values replaced by markers (said on stderr)."#,
    example: r#"  agent state list researcher
  agent state list researcher --json
  agent state list researcher@laptop-2"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent state list`.
#[derive(clap::Args, Debug, Clone)]
pub struct StateListArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against STATE_LIST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn state_list_def() -> Def {
    leaf!(STATE_LIST, StateListArgs, run_state_list)
}

pub fn run_state_list(ctx: &Ctx, args: &StateListArgs) -> anyhow::Result<()> {
    let (name, entries, on) = match state_target(ctx, &args.args[0])? {
        Target::Local(name) => {
            let entries = ctx.store()?.list_state(&name)?;
            (name, entries, String::new())
        }
        Target::Remote(r) => {
            let resp = remote_state(ctx, &r, "")?;
            let on = format!(" on {}", r.host);
            (r.name.clone(), remote_entries(&r, resp), on)
        }
    };

    if args.json {
        let out: Vec<StateJsonEntry> = entries.iter().map(to_state_json).collect();
        return ctx.print_json(&out);
    }

    if entries.is_empty() {
        return ctx.write_out(&format!(
            "No state for agent {name} yet (agent state set {name} <key> <value>{on} adds some).\n"
        ));
    }

    let mut out = format!("{:<20} {:<30} {}\n", "KEY", "VALUE", "UPDATED");
    out.push_str(&"-".repeat(72));
    out.push('\n');
    for entry in &entries {
        let mut value = entry.value.split_whitespace().collect::<Vec<_>>().join(" ");
        if value.chars().count() > 30 {
            value = value.chars().take(27).collect::<String>() + "...";
        }
        out.push_str(&format!(
            "{:<20} {:<30} {}\n",
            entry.key,
            value,
            entry.updated_at.format_rfc3339()
        ));
    }
    ctx.write_out(&out)
}

// `agent state clear`

pub const STATE_CLEAR: Doc = Doc {
    use_line: "clear <name> [key]",
    short: "Remove an agent's state entries, or one key",
    long: r#"Clear removes one key, or all of an agent's own keys. Without a key it keeps
the "_" keys status reports write, since removing them would stop its hooks'
reports from being recorded; name one of them to remove it. It changes this
host's state only: name@host is refused."#,
    example: r#"  agent state clear researcher
  agent state clear researcher progress"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent state clear`.
#[derive(clap::Args, Debug, Clone)]
pub struct StateClearArgs {
    /// The positional arguments, checked against STATE_CLEAR.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn state_clear_def() -> Def {
    leaf!(STATE_CLEAR, StateClearArgs, run_state_clear)
}

pub fn run_state_clear(ctx: &Ctx, args: &StateClearArgs) -> anyhow::Result<()> {
    let name = state_agent(ctx, &args.args[0], "clear")?;
    let store = ctx.store()?;

    if let Some(key) = args.args.get(1) {
        if store.get_state(&name, key)?.is_none() {
            return Err(missing_key(ctx, &name, key));
        }
        store.delete_state_key(&name, key)?;
        ctx.publish_changed(agent_bus::CHANGED_STATE, &name);
        return ctx.write_out(&format!("Cleared {name}.{key}.\n"));
    }

    let entries = store.list_state(&name)?;
    let (mut cleared, mut kept) = (0, 0);
    for e in &entries {
        if e.key.starts_with('_') {
            kept += 1;
            continue;
        }
        store.delete_state_key(&name, &e.key)?;
        cleared += 1;
    }
    if cleared > 0 {
        ctx.publish_changed(agent_bus::CHANGED_STATE, &name);
    }

    let mut line = format!("Cleared {} for agent {name}", plural(cleared, "key"));
    if kept > 0 {
        line += &format!(" (kept {} that status reports write)", plural(kept, "\"_\" key"));
    }
    ctx.write_out(&(line + ".\n"))
}

#[cfg(test)]
#[path = "state_test.rs"]
mod state_test;
