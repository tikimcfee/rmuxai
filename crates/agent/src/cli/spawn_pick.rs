//! `agent spawn --pick KIND`: the roster chooses the backend, model, effort
//! and host (docs/ROSTER.md, "spawn --pick").
use std::fmt::Write as _;

use agent_roster::{HostRoster, PickOptions};

use super::root::Ctx;
use super::roster::{availability, gather_rosters};
use super::spawn::{Args, spawn_target};

/// What --pick chose for spawn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Chosen {
    pub backend: String,
    pub model: String,
    pub effort: String,
    /// The host the agent starts on, as the roster names it.
    pub host: String,
    /// Whether that is another host than this one.
    pub remote: bool,
    /// What spawn prints before it spawns: what was chosen, and why.
    pub said: String,
}

/// Refuses the flags that would choose what --pick chooses.
pub fn check_flags(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    for (set, other) in [
        (!ctx.globals.backend.is_empty(), "--backend"),
        (!ctx.globals.backend_config.is_empty(), "--backend-config"),
        (!args.model.is_empty(), "--model"),
        (!args.effort.is_empty(), "--effort"),
    ] {
        if set {
            anyhow::bail!(
                "--pick chooses the backend, model and effort, so it doesn't go with {other}: drop {other}, or drop --pick and name them yourself"
            );
        }
    }
    Ok(())
}

/// Resolves --pick, or None when not given. The agent's name argument
/// (NAME@HOST) or --host, if given, limits a pick to that host's roster.
pub fn choose(ctx: &Ctx, args: &Args) -> anyhow::Result<Option<Chosen>> {
    let pick = args.pick.trim();
    if pick.is_empty() {
        return Ok(None);
    }
    check_flags(ctx, args)?;
    let (r, remote) = spawn_target(ctx, &args.args[0], &args.host)?;
    // A host named on the command line, even this one; "" for none.
    let named = if remote {
        r.host.clone()
    } else if args.args[0].contains('@') || !args.host.trim().is_empty() {
        ctx.cfg().host.clone()
    } else {
        String::new()
    };
    let local_host = ctx.cfg().host.clone();
    Ok(Some(choose_pick(ctx, pick, &named, &local_host)?))
}

fn is_local(host: &str, local_host: &str) -> bool {
    host.is_empty() || host.eq_ignore_ascii_case(local_host)
}

/// --pick KIND: the top of agent roster pick --task KIND, across this host
/// and every linked one (or the named host only).
fn choose_pick(ctx: &Ctx, task: &str, named: &str, local_host: &str) -> anyhow::Result<Chosen> {
    // The kind is checked before any host is asked.
    let task =
        agent_roster::check_task(task).map_err(|e| anyhow::anyhow!("--pick {task}: {e:#}"))?;
    let (read, unread): (Vec<HostRoster>, Vec<HostRoster>) = gather_rosters(ctx, named)?
        .into_iter()
        .partition(HostRoster::read);
    let opts = PickOptions {
        task: task.clone(),
        prefer: String::new(),
    };
    let picks = match agent_roster::pick(&read, local_host, &opts) {
        Ok(p) => p,
        Err(e) => anyhow::bail!(
            "{}",
            nothing_to_pick(&task, &format!("{e:#}"), &read, &unread)
        ),
    };
    let p = &picks[0];
    let remote = !is_local(&p.host, local_host);
    let mut said = format!("Picked {}", p.key);
    if remote {
        let _ = write!(said, " on {}", p.host);
    }
    let _ = writeln!(said, " for {task}: {}", p.why);
    if p.score <= 0 {
        let _ = writeln!(
            said,
            "Nothing on record suits {task} (no entry lists it, no good notes on it): this is a guess; agent roster pick --task {task} shows the runners-up."
        );
    }
    Ok(Chosen {
        backend: p.harness.clone(),
        model: p.model.clone(),
        effort: p.effort.clone(),
        host: p.host.clone(),
        remote,
        said,
    })
}

/// The refusal when pick has nothing to offer: why, each entry's
/// availability as agent roster list shows it, and how to add one.
fn nothing_to_pick(task: &str, why: &str, read: &[HostRoster], unread: &[HostRoster]) -> String {
    let mut b = format!("--pick {task}: nothing to spawn: {why}");
    let entries: usize = read.iter().map(|h| h.entries.len()).sum();
    if entries > 0 || !unread.is_empty() {
        b.push_str("\nagent roster list shows:");
        for h in read {
            for e in &h.entries {
                let _ = write!(b, "\n  {} on {}: {}", e.key, h.host, availability(e));
            }
        }
        for h in unread {
            let _ = write!(b, "\n  {}: not read: {}", h.host, h.error);
        }
    }
    let _ = write!(
        b,
        "\nAdd one with agent roster set HARNESS/MODEL[@EFFORT] --tasks {task} (or enable one with agent roster enable HARNESS/MODEL), or spawn with --backend instead of --pick."
    );
    b
}
