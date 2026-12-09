//! `agent cleanup` (Go: internal/cli/cleanup.go).
use std::collections::{HashMap, HashSet};

use agent_base::gostd::strconv::quote;
use agent_bus::AgentRef;
use agent_base::gostd::time::format_duration_nanos;
use agent_service::{AGENT_STATUS_ENDED, CleanupError, StatusInfo};
use agent_store::Agent;
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::output::plural;
use super::root::Ctx;
use super::status::status_words;

// `agent cleanup`

pub const DOC: Doc = Doc {
    use_line: "cleanup <name> [<name>...] | --ended [--dry-run]",
    short: "Stop agents and delete their records",
    long: r#"Cleanup removes the named agents: for a spawned agent it asks an idle CLI to
exit, snapshots its scrollback, and kills its session in the agent's recorded
termd namespace (leaving the namespace daemon itself running, since other
sessions may live there and g3d-termd idle-exit owns stopping empty daemons);
for an adopted session (agent adopt) it leaves the pre-existing session running.
In both cases it deletes the agent's record, queued messages, state, and files
while keeping its log file and list of transcripts, for agent logs, and marks
any matching task agent artifact cleaned (best effort, never failing if the
store is down). It prints one line per name ("cleaned up", "refused", or
"failed"), and exits 1 if any of them wasn't cleaned up.

Anyone may clean up any agent, with one exception: inside an agent
(AGENT_NAME set), you can't clean up yourself, since your session would be
killed partway through the cleanup. Given names, cleanup never removes an
agent you didn't name: it says which helpers remain instead.

A name@host is another host's agent: that host runs its own cleanup of it
through the agent bus (its cleanup op, which a host serves to peers by
default, as it does spawn and resume), with its own refusals, and its lines
come back under the host's name. Its command log records who asked, and
from which host; a caller whose host the bus couldn't verify is refused.

--ended picks the agents instead of names: every agent on this host whose
status is ended, as agent status resolves it (not just the last report).
An ended agent's helpers that haven't ended stay, and cleanup says so. It
prints one line per agent, as for names, then a total, and exits 1 if any
it picked wasn't cleaned up. --dry-run lists what it would clean up, why
each is ended, what happens to its session, and how many held messages
would be deleted with it, and changes nothing."#,
    example: r#"  agent cleanup researcher
  agent cleanup lead-build lead-build-test
  agent cleanup researcher@hub          # on hub, through its bus
  agent cleanup --ended --dry-run     # what --ended would clean up, and why
  agent cleanup --ended"#,
    args: ArgRule::Custom(cleanup_args),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent cleanup`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "dry-run",
        help = "With --ended: list what it would clean up and why, changing nothing",
    )]
    pub dry_run: bool,
    #[arg(
        long = "ended",
        help = "Clean up every agent here whose status is ended",
    )]
    pub ended: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// cleanup's argument rule: agents by name, or --ended and none; --dry-run only
/// with --ended.
fn cleanup_args(_cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let flags = Args::from_arg_matches(m)?;
    if flags.ended {
        if !args.is_empty() {
            anyhow::bail!("--ended picks the agents itself: name agents, or pass --ended, not both");
        }
        return Ok(());
    }
    if flags.dry_run {
        anyhow::bail!("--dry-run goes with --ended: agent cleanup --ended --dry-run");
    }
    if args.is_empty() {
        anyhow::bail!("requires at least 1 arg(s), only received 0");
    }
    Ok(())
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.ended {
        return run_cleanup_ended(ctx, args);
    }
    let mut names: Vec<String> = Vec::new();
    let mut remote: Vec<AgentRef> = Vec::new();
    for arg in &args.args {
        let (r, is_remote) = super::remote::parse_target(ctx, arg)?;
        if is_remote {
            if !remote.contains(&r) {
                remote.push(r);
            }
        } else if !names.contains(&r.name) {
            names.push(r.name);
        }
    }
    let mut failed = 0;
    if !names.is_empty() {
        failed += cleanup_names(
            ctx,
            &names,
            &ctx.caller_agent(),
            &local_by(ctx),
        )?;
    }
    for r in &remote {
        if !super::remote_ops::run_remote_cleanup(ctx, r)? {
            failed += 1;
        }
    }
    if failed > 0 {
        anyhow::bail!("{failed} of {} cleanups failed", names.len() + remote.len());
    }
    Ok(())
}

/// Serves another host's `agent cleanup NAME@HOST`: this host's own cleanup
/// of name, with its refusals, printing its lines to ctx's stdout. The
/// asker (cleaned_by, `name@host` as the bus vouched it; empty for a person)
/// is refused cleaning up itself, as here. It reports whether the cleanup
/// went through in full, and writes a command log row naming the asker and
/// the host the call came from.
///
/// caller is who the bus says called: `None` for this host's own client,
/// `Some(None)` for a host it couldn't verify (an `agent` that predates
/// verified callers), which this op refuses: it stops agents, and no such
/// `agent` sends it.
pub fn serve_cleanup(
    ctx: &Ctx,
    name: &str,
    cleaned_by: &str,
    caller: Option<Option<&str>>,
) -> anyhow::Result<bool> {
    let started_at = agent_store::Time::now();
    let start = std::time::Instant::now();
    let host = ctx.cfg().host.clone();
    let Some(from_host) = caller.unwrap_or(Some(host.as_str())) else {
        anyhow::bail!(
            "{host} cleans up its agents only for a caller whose host the bus verified: update the asking host's agent"
        );
    };
    // The agent asking, when it is one of this host's: it can't clean
    // itself up.
    let self_name = match cleaned_by.rsplit_once('@') {
        Some((agent, h)) if h.eq_ignore_ascii_case(&host) => agent.to_string(),
        _ => String::new(),
    };
    // Who asks: name@host for an agent (the host the bus verified), else a
    // person on the verified host.
    let who = if cleaned_by.is_empty() {
        format!("person@{from_host}")
    } else {
        cleaned_by.to_string()
    };
    let res = cleanup_names(ctx, &[name.to_string()], &self_name, &who);
    let (exit_code, error) = match &res {
        Ok(0) => (0, String::new()),
        Ok(_) => (1, format!("cleanup of {name} failed")),
        Err(e) => (1, format!("{e:#}").lines().next().unwrap_or_default().to_string()),
    };
    if let Ok(store) = ctx.store() {
        // The asker goes in the row's agent field, the command as it ran here.
        let mut rec = agent_store::CommandRecord {
            started_at,
            duration_ms: start.elapsed().as_millis() as i64,
            host,
            agent: who,
            args: vec!["cleanup".into(), name.to_string()],
            exit_code,
            error,
            build: agent_buildinfo::id(),
            ..Default::default()
        };
        if store.log_command(&mut rec).is_ok() {
            ctx.publish_changed(agent_bus::CHANGED_HISTORY, "");
        }
    }
    Ok(res? == 0)
}

/// Cleans up the named agents of this host, printing a line for each, and
/// returns how many weren't cleaned up in full. caller is the agent asking
/// ("" for none), which can't clean itself up; by is who asks, as a focus
/// change records it.
fn cleanup_names(ctx: &Ctx, names: &[String], caller: &str, by: &str) -> anyhow::Result<usize> {
    let svc = ctx.service()?;
    let list = svc.list()?;
    let mut t = Teams::new(list);
    let mut names = names.to_vec();
    // Helpers before their parents: a parent's note then names only the
    // helpers that remain.
    names.sort_by_key(|n| std::cmp::Reverse(t.depth(n)));

    let mut failed = 0;
    let mut store_down = false;
    for name in &names {
        if !t.agents.contains_key(name) {
            let err = match svc.agent(name) {
                Err(e) => format!("{e:#}"),
                Ok(_) => "<nil>".to_string(),
            };
            ctx.write_out(&format!("failed {}: {err}\n", quote(name)))?;
            failed += 1;
            continue;
        }
        if name == caller {
            ctx.write_out(&format!(
                "refused {}: {}\n",
                quote(name),
                self_refusal(&t.agents[name])
            ))?;
            failed += 1;
            continue;
        }
        if !cleanup_one(ctx, &mut t, name, &mut store_down, by)? {
            failed += 1;
        }
        let left = t.helpers(name);
        if !left.is_empty() {
            ctx.write_out(&format!(
                "  note: its helpers {} remain (agent cleanup {})\n",
                left.join(", "),
                left.join(" ")
            ))?;
        }
    }
    Ok(failed)
}

/// Clears this host's focus if name has it, publishing the change for
/// followers when a bus runs; reports whether it did. A failure leaves focus
/// on a name that is gone, which focus shows as it is, so it isn't fatal.
/// by is who cleans it up, as the focus change records it.
fn clear_focus(ctx: &Ctx, name: &str, by: &str) -> bool {
    let Ok(store) = ctx.store() else {
        return false;
    };
    // Display clients' records that point at it go too (best effort, as below).
    if let Ok(cleared) = agent_fleet::client_focus::clear_agent(store, &ctx.cfg().host, name) {
        let p = ctx.bus_publisher();
        for rec in &cleared {
            let _ = p.publish_client_focus(rec);
        }
        if !cleared.is_empty() {
            let _ = p.flush(std::time::Duration::from_secs(1));
        }
    }
    let had = matches!(agent_fleet::focus::get(store), Ok(Some(ev)) if ev.agent == name);
    if !had {
        return false;
    }
    agent_fleet::focus::clear_if_with_publisher(
        store,
        Some(ctx.bus_publisher()),
        &ctx.cfg().host,
        name,
        by,
    )
    .unwrap_or(false)
}

/// Who runs this cleanup here, as a focus change records it: the agent
/// running the command, or "user" for a person.
fn local_by(ctx: &Ctx) -> String {
    let me = ctx.caller_agent();
    if me.is_empty() { "user".to_string() } else { me }
}

/// Why an agent can't clean up itself (agent, the caller's own record): the
/// one cleanup cleanup refuses.
fn self_refusal(agent: &Agent) -> String {
    let by = if agent.spawned_by.is_empty() {
        "a person".to_string()
    } else {
        quote(&agent.spawned_by)
    };
    format!(
        "an agent can't clean itself up, since its session would be killed partway through; ask {by} to"
    )
}

/// Cleans up name, a listed agent, prints its line, and drops it from t. It
/// reports whether the cleanup went through in full (Go: cleanupOne). by is
/// who cleans it up, for the focus change it may make.
fn cleanup_one(
    ctx: &Ctx,
    t: &mut Teams,
    name: &str,
    store_down: &mut bool,
    by: &str,
) -> anyhow::Result<bool> {
    let agent = t.agents[name].clone();
    let killed = ctx
        .service()?
        .ops_for(&agent)?
        .session_exists(&agent.session_name)
        .unwrap_or(false);
    let res = ctx.service()?.cleanup(name);
    let partial = match &res {
        Ok(()) => None,
        Err(e) => match e.downcast_ref::<CleanupError>() {
            Some(_) => Some(format!("{e:#}")),
            None => {
                ctx.write_out(&format!("failed {}: {e:#}\n", quote(name)))?;
                return Ok(false);
            }
        },
    };
    t.agents.remove(name);
    // The focused agent is gone, so nothing has focus (docs/FLEET.md).
    let unfocused = clear_focus(ctx, name, by);

    let mut did = format!(
        "removed its record, state, queued messages, and files; its log stays (agent logs {name})"
    );
    if killed {
        if agent.adopted {
            did = format!("left session {} running; {did}", agent.session_name);
        } else {
            did = format!("killed session {}; {did}", agent.session_name);
        }
    }
    if unfocused {
        did += "; it had focus, so nothing has now";
    }
    // Print the agent's cleanup line BEFORE calling the task store so a slow
    // store never delays the cleanup result.
    ctx.write_out(&format!("cleaned up {}: {did}\n", quote(name)))?;
    if !*store_down {
        match super::task_brief::mark_agent_artifact_cleaned(ctx, name) {
            super::task_brief::CleanupMarkResult::Marked(n) if n > 0 => {
                ctx.write_out(&format!(
                    "  marked {} cleaned\n",
                    plural(n, "task artifact")
                ))?;
            }
            super::task_brief::CleanupMarkResult::StoreUnreachable => {
                *store_down = true;
            }
            super::task_brief::CleanupMarkResult::Marked(_)
            | super::task_brief::CleanupMarkResult::Failed => {}
        }
    }
    if let Some(err) = partial {
        ctx.write_out(&format!("  but: {err}\n"))?;
        return Ok(false);
    }
    Ok(true)
}

/// cleanup --ended: cleans up (or, dry, lists) every agent here whose
/// resolved status is ended, but the caller (Go: runCleanupEnded).
fn run_cleanup_ended(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let dry_run = args.dry_run;
    let svc = ctx.service()?;
    let list = svc.list()?;
    // G3D_TERMD_DIR naming a dir with no daemon hides every terminal in that
    // namespace: no agent's status there says whether it ended, so bail before
    // picking anything. Check every namespace recorded among listed agents (or
    // the configured namespace when no agents are stored).
    if list.is_empty() {
        if let Some(hint) = ctx.termd()?.env_dir_without_daemon() {
            anyhow::bail!("{hint}");
        }
    } else {
        let mut checked = HashSet::new();
        for a in &list {
            let ns = svc.agent_namespace_for(a);
            if checked.insert(ns)
                && let Some(hint) = svc.ops_for_ns(ns)?.env_dir_without_daemon()
            {
                anyhow::bail!("{hint}");
            }
        }
    }
    let mut t = Teams::new(list.clone());
    let caller = ctx.caller_agent();

    // Every status first, so each is judged as things stood before any
    // cleanup.
    let mut ended: HashMap<String, StatusInfo> = HashMap::new();
    let mut picked: Vec<String> = Vec::new();
    let mut skipped = 0;
    for a in &list {
        let info = match svc.status_info(&a.name) {
            Ok(i) => i,
            Err(e) => {
                ctx.write_out(&format!(
                    "skipped {}: its status couldn't be read: {e:#}\n",
                    quote(&a.name)
                ))?;
                skipped += 1;
                continue;
            }
        };
        if info.status != AGENT_STATUS_ENDED {
            continue;
        }
        ended.insert(a.name.clone(), info);
        picked.push(a.name.clone());
    }
    // Helpers before their parents, as for names: a parent's note then
    // names only the helpers that remain. Then by name.
    picked.sort_by(|a, b| t.depth(b).cmp(&t.depth(a)).then_with(|| a.cmp(b)));

    let mut names: Vec<String> = Vec::new();
    let mut cleared: HashSet<String> = HashSet::new();
    for name in &picked {
        if *name == caller {
            ctx.write_out(&format!(
                "skipped {} (ended): that's you, and an agent can't clean itself up\n",
                quote(name)
            ))?;
            skipped += 1;
            continue;
        }
        cleared.insert(name.clone());
        names.push(name.clone());
    }

    let mut failed = 0;
    let mut store_down = false;
    for name in &names {
        if dry_run {
            let info = &ended[name];
            ctx.write_out(&format!("would clean up {}: {}\n", quote(name), ended_why(info)))?;
            ctx.write_out(&format!(
                "  {}; {}\n",
                session_fate(ctx, &t.agents[name])?,
                held_words(info.held)
            ))?;
        } else if !cleanup_one(ctx, &mut t, name, &mut store_down, &local_by(ctx))? {
            failed += 1;
        }
        let left = helpers_left(&t, name, &cleared);
        if !left.is_empty() {
            ctx.write_out(&format!(
                "  note: its helpers {} haven't ended, so they stay (agent cleanup {})\n",
                left.join(", "),
                left.join(" ")
            ))?;
        }
    }

    let mut total = if names.is_empty() {
        "No ended agents to clean up here.".to_string()
    } else if dry_run {
        format!(
            "Would clean up {}; nothing changed (dry run).",
            plural(names.len(), "ended agent")
        )
    } else if failed > 0 {
        format!(
            "Cleaned up {} of {}.",
            names.len() - failed,
            plural(names.len(), "ended agent")
        )
    } else {
        format!("Cleaned up {}.", plural(names.len(), "ended agent"))
    };
    if skipped > 0 {
        total += &format!(" Skipped {skipped}.");
    }
    ctx.write_out(&format!("{total}\n"))?;

    if failed > 0 {
        anyhow::bail!("{failed} of {} cleanups failed", names.len());
    }
    Ok(())
}

/// name's listed helpers that aren't in cleared (Go: helpersLeft).
fn helpers_left(t: &Teams, name: &str, cleared: &HashSet<String>) -> Vec<String> {
    t.helpers(name)
        .into_iter()
        .filter(|h| !cleared.contains(h))
        .collect()
}

/// Says how an ended agent ended: "ended (quit) 8h34m ago:
/// prompt_input_exit" (Go: endedWhy).
fn ended_why(info: &StatusInfo) -> String {
    let mut why = status_words(info);
    if !info.updated_at.is_zero() {
        let ago = chrono::Utc::now().signed_duration_since(info.updated_at.0);
        // Go: time.Since(..).Round(time.Second).
        let ms = ago.num_milliseconds();
        let secs = (ms + if ms >= 0 { 500 } else { -500 }) / 1000;
        why += &format!(
            " {} ago",
            format_duration_nanos(secs.saturating_mul(1_000_000_000))
        );
    }
    if !info.detail.is_empty() {
        why += ": ";
        why += &info.detail.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    why
}

/// Says what cleanup would do to agent's termd session (Go: sessionFate).
fn session_fate(ctx: &Ctx, agent: &Agent) -> anyhow::Result<String> {
    let ops = ctx.service()?.ops_for(agent)?;
    Ok(match ops.session_exists(&agent.session_name) {
        Err(e) => format!(
            "its session {} couldn't be checked: {e:#}",
            agent.session_name
        ),
        Ok(false) => format!("its session {} is already gone", agent.session_name),
        Ok(true) if agent.adopted => format!(
            "adopted: its session {} stays running, and only the record goes",
            agent.session_name
        ),
        Ok(true) => format!("kills its session {}", agent.session_name),
    })
}

/// Says how many held messages cleanup would delete (Go: heldWords).
fn held_words(n: usize) -> String {
    if n == 0 {
        return "no held messages".to_string();
    }
    format!("deletes {} held for it", plural(n, "message"))
}

/// Agents by name, with each agent's recorded parent (Go: teams).
pub struct Teams {
    pub agents: HashMap<String, Agent>,
    /// Names as listed.
    order: Vec<String>,
}

impl Teams {
    /// Go: newTeams.
    pub fn new(list: Vec<Agent>) -> Teams {
        let mut t = Teams {
            agents: HashMap::with_capacity(list.len()),
            order: Vec::with_capacity(list.len()),
        };
        for a in list {
            t.order.push(a.name.clone());
            t.agents.insert(a.name.clone(), a);
        }
        t
    }

    /// The agents that name spawned and are still present.
    pub fn helpers(&self, name: &str) -> Vec<String> {
        self.order
            .iter()
            .filter(|n| self.agents.get(*n).is_some_and(|a| a.spawned_by == name))
            .cloned()
            .collect()
    }

    /// name's recorded parent, that agent's parent, and so on, up to a person
    /// or an agent that isn't listed (a coordinator that wasn't spawned
    /// through agent, or one that's been cleaned up). A parent's name can be
    /// reused after cleanup, so recorded parents can loop: each name appears
    /// once.
    pub fn ancestors(&self, name: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen: HashSet<&str> = HashSet::from([name]);
        let mut a = self.agents.get(name);
        while let Some(agent) = a {
            if agent.spawned_by.is_empty() || seen.contains(agent.spawned_by.as_str()) {
                break;
            }
            seen.insert(agent.spawned_by.as_str());
            out.push(agent.spawned_by.clone());
            a = self.agents.get(&agent.spawned_by);
        }
        out
    }

    /// How many recorded parents name has above it here.
    pub fn depth(&self, name: &str) -> usize {
        self.ancestors(name).len()
    }
}
