//! `agent bus announce`: announce on this host's bus that something it serves
//! changed, for a process that isn't an agent command (llm-exp's usage widget,
//! after it rewrites its snapshot).

use agent_bus::ChangedEvent;

use super::command::{ArgRule, Def, Doc};
use super::flags::go_quote;
use super::root::Ctx;

pub const BUS_ANNOUNCE: Doc = Doc {
    use_line: "announce <kind>",
    short: "Announce on the bus that this host's usage changed",
    long: r#"Announce tells this host's bus that something this host serves changed:
it publishes a "changed" event of that kind on rmux/<this host>/changed.
Displays that follow "agent events --all-kinds" (the wall) then read that
part of this host again. It speaks only for this host: the event's host is
always this host's name.

The one kind is usage: the LLM plan limits agent manage view shows
(llm_usage), read from the snapshot llm-exp's usage widget caches
(~/.cache/llm-exp/usage-snapshot.json). Run it after each write of that
file. The other kinds are published by the agent commands that change them.

With no bus running here, nothing is published: it says so in a hint (-q
drops it) and exits 0, so a publisher that runs it after every write
needn't treat a stopped bus as its own failure. Runs aren't recorded in
the command log: a publisher runs it every minute."#,
    example: r#"  agent bus announce usage
  agent -q bus announce usage   # no hint when no bus runs"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The kinds announce publishes.
pub const KINDS: &[&str] = &[agent_bus::CHANGED_USAGE];

/// The flags and arguments of `agent bus announce`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusAnnounceArgs {
    /// The positional arguments, checked against BUS_ANNOUNCE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_announce_def() -> Def {
    leaf!(BUS_ANNOUNCE, BusAnnounceArgs, run_bus_announce)
}

pub fn run_bus_announce(ctx: &Ctx, args: &BusAnnounceArgs) -> anyhow::Result<()> {
    let what = args.args[0].as_str();
    if !KINDS.contains(&what) {
        anyhow::bail!(
            "agent bus announce doesn't announce {}: the kinds it takes are {}",
            go_quote(what),
            KINDS.join(", ")
        );
    }
    let host = ctx.cfg().host.clone();
    let ev = ChangedEvent {
        host: host.clone(),
        what: what.to_string(),
        id: String::new(),
        at: agent_bus::Time::now(),
    };
    let publisher = ctx.bus_publisher();
    let res = publisher
        .publish_changed(&ev)
        .and_then(|()| publisher.flush(agent_bus::DEFAULT_FLUSH_TIMEOUT));
    match res {
        Ok(()) => ctx.write_out(&format!("Announced on host {host}'s bus: {what} changed\n")),
        Err(e) if agent_bus::is_no_bus(&e) => {
            ctx.hint(format!(
                "no bus runs on host {host}, so nothing was announced (agent bus start starts one)"
            ));
            Ok(())
        }
        Err(e) => Err(e.context(format!("announcing {what} changed on host {host}'s bus"))),
    }
}
