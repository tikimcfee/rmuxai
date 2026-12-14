//! `agent focus --client C ...`: a display client's focus (docs/FLEET.md, "Client focus";
//! the records are agent_bus::client_focus, kept by agent_fleet::client_focus).
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_bus::{ClientFocus, Context, FleetRequest};
use agent_fleet::client_focus;

use super::focus::Args;
use super::logs::go_json;
use super::remote::{call_remote, canonical_host, is_remote_host, parse_target};
use super::root::Ctx;
use super::signals::{INTERRUPT_POLL, Interrupts};

/// How often --follow without a bus reads the store again.
const STORE_POLL: Duration = Duration::from_secs(1);

/// Flags that only mean something with --client.
pub(crate) fn needs_client(args: &Args) -> Option<&'static str> {
    if !args.terminal.is_empty() {
        Some("--terminal")
    } else if !args.ns.is_empty() {
        Some("--ns")
    } else if !args.target_host.is_empty() {
        Some("--target-host")
    } else if !args.for_bot.is_empty() {
        Some("--for-bot")
    } else {
        None
    }
}

pub(crate) fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let client = args.client.as_str();
    agent_bus::validate_client(client)?;
    let this = ctx.cfg().host.clone();
    let host = if args.host.is_empty() {
        this.clone()
    } else {
        agent_bus::validate_host(&args.host)?;
        canonical_host(ctx, &args.host)
    };
    let remote = is_remote_host(ctx, &host);
    let name = args.args.first();
    let terminal = !args.terminal.is_empty();
    let setting = args.clear || name.is_some() || terminal;

    if args.clear && (name.is_some() || terminal) {
        anyhow::bail!("give a target (an agent or --terminal), or --clear, not both");
    }
    if name.is_some() && terminal {
        anyhow::bail!("give an agent or --terminal, not both");
    }
    if !terminal && !args.ns.is_empty() {
        anyhow::bail!("--ns goes with --terminal (an agent's namespace is its host's)");
    }
    if !terminal && !args.target_host.is_empty() {
        anyhow::bail!("--target-host goes with --terminal (for an agent, give NAME@HOST)");
    }
    if !args.for_bot.is_empty() && (args.clear || !setting) {
        anyhow::bail!("--for-bot goes with a target: an agent or --terminal");
    }
    if setting && args.follow {
        anyhow::bail!("--follow only shows focus: set it first, then follow");
    }
    if setting && remote {
        anyhow::bail!(
            "client focus is set only on its own host: run agent focus --client {client} ... on {host}"
        );
    }

    if args.follow {
        return follow(ctx, &host, client, remote, args.json);
    }
    if args.clear {
        let rec = client_focus::clear(ctx.store()?, &this, client)?;
        publish(ctx, &rec);
        return print(ctx, &rec, args.json);
    }
    if setting {
        let rec = target(ctx, args, &this, name.map(String::as_str))?;
        client_focus::set(ctx.store()?, &rec)?;
        publish(ctx, &rec);
        return print(ctx, &rec, args.json);
    }
    let rec = if remote {
        read_remote(ctx, &host, client)?
    } else {
        client_focus::get(ctx.store()?, &this, client)?
    };
    print(ctx, &rec, args.json)
}

/// The record `agent focus --client C NAME[@HOST]` or `--terminal T` sets on this host.
fn target(ctx: &Ctx, args: &Args, this: &str, name: Option<&str>) -> anyhow::Result<ClientFocus> {
    let raw_for_bot = if ctx.changed("for-bot") || !args.for_bot.is_empty() {
        args.for_bot.as_str()
    } else {
        ctx.cfg().focus.for_bot.as_str()
    };
    let for_bot = if raw_for_bot.is_empty() {
        None
    } else {
        agent_bus::validate_bot(raw_for_bot)?;
        Some(raw_for_bot.to_string())
    };
    let mut rec = ClientFocus {
        host: this.to_string(),
        target_host: this.to_string(),
        client: args.client.clone(),
        for_bot,
        at: agent_bus::time_now(),
        ..Default::default()
    };
    let Some(name) = name else {
        // A raw termd terminal.
        agent_bus::validate_terminal(&args.terminal, "terminal")?;
        if !args.target_host.is_empty() {
            agent_bus::validate_host(&args.target_host)?;
            rec.target_host = canonical_host(ctx, &args.target_host);
        }
        rec.ns = if args.ns.is_empty() {
            ctx.cfg().termd_namespace.clone()
        } else {
            agent_bus::validate_terminal(&args.ns, "namespace")?;
            args.ns.clone()
        };
        rec.terminal = args.terminal.clone();
        rec.session = args.terminal.clone();
        return Ok(rec);
    };
    let (r, other) = parse_target(ctx, name)?;
    agent_bus::validate_agent(&r.name)?;
    rec.agent = Some(r.name.clone());
    if !other {
        let store = ctx.store()?;
        let Some(a) = store.get_agent(&r.name)? else {
            anyhow::bail!(
                "no agent {} on this host ({}): agent fleet shows them",
                quote(&r.name),
                this
            );
        };
        rec.ns = ctx.service()?.agent_namespace_for(&a).to_string();
        rec.terminal = a.session_name.clone();
        rec.session = a.session_name;
        return Ok(rec);
    }
    // An agent on another host: a hint, so it isn't required to answer; its session is
    // filled in when it does.
    rec.target_host = r.host.clone();
    match call_remote(ctx, &r.host, |c| {
        c.fleet(
            &Context::background(),
            &r.host,
            FleetRequest { report: false },
        )
    }) {
        Ok(fh) => match super::remote_ops::find_fleet_agent(&fh.agents, &r.name) {
            Some(a) => {
                if !a.namespace.is_empty() {
                    rec.ns = a.namespace.clone();
                }
                rec.terminal = a.session.clone();
                rec.session = a.session.clone();
            }
            None => anyhow::bail!(
                "no agent {} on host {} (agent fleet --host {} shows them)",
                quote(&r.name),
                r.host,
                r.host
            ),
        },
        Err(e) => ctx.hint(format!(
            "{} didn't answer fleet, so the record has no session for {}: {e:#}",
            r.host, r.name
        )),
    }
    Ok(rec)
}

/// Publishes a change on the bus for followers. The store is the truth, so a publish that
/// didn't reach the bus is said as a hint, not an error (as for host focus).
fn publish(ctx: &Ctx, rec: &ClientFocus) {
    let p = ctx.bus_publisher();
    match p
        .publish_client_focus(rec)
        .and_then(|()| p.flush(Duration::from_secs(1)))
    {
        Ok(()) => {}
        Err(e) if agent_bus::is_no_bus(&e) => ctx.hint(
            "no agent bus runs here, so no follower was told (agent focus --client reads it all the same)",
        ),
        Err(e) => ctx.hint(format!(
            "the change is stored, but wasn't published on the bus: {e:#}"
        )),
    }
}

/// Another host's record for `client`, asked of its bus.
fn read_remote(ctx: &Ctx, host: &str, client: &str) -> anyhow::Result<ClientFocus> {
    let nc = connect_for(ctx, host)?;
    let res = agent_bus::request_client_focus(&nc, host, client, agent_bus::CLIENT_FOCUS_TIMEOUT);
    nc.close();
    res.map_err(|e| unanswered(e, host))
}

fn connect_for(ctx: &Ctx, host: &str) -> anyhow::Result<agent_bus::Conn> {
    ctx.bus_connect().map_err(|e| {
        if agent_bus::is_no_bus(&e) {
            e.context(format!(
                "{} is not this host ({}); reaching other hosts needs a running agent bus",
                quote(host),
                quote(&ctx.cfg().host)
            ))
        } else {
            e.context("connecting to the agent bus")
        }
    })
}

fn unanswered(e: anyhow::Error, host: &str) -> anyhow::Error {
    if agent_bus::is_unanswered(&e) {
        e.context(format!(
            "host {host} didn't answer for client focus: its bus is down or not linked, or runs an agent without client focus"
        ))
    } else {
        e
    }
}

fn print(ctx: &Ctx, rec: &ClientFocus, json: bool) -> anyhow::Result<()> {
    if json {
        return ctx.print_json(rec);
    }
    ctx.write_out(&format!("{}\n", line(rec)))
}

/// One line for a record: "laptop wall: helper@hub (terminal agents/agent-helper), for
/// phone, set at ...", or "laptop wall: nothing in focus, cleared at ...".
pub(crate) fn line(rec: &ClientFocus) -> String {
    let at = if rec.at.is_zero() {
        String::new()
    } else {
        format!(
            " at {}",
            rec.at
                .0
                .with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M:%S")
        )
    };
    let head = format!("{} {}", rec.host, rec.client);
    if rec.cleared {
        return if at.is_empty() {
            format!("{head}: nothing in focus")
        } else {
            format!("{head}: nothing in focus, cleared{at}")
        };
    }
    let target = match &rec.agent {
        Some(a) => format!("{a}@{}", rec.target_host),
        None => format!("terminal {}@{}", rec.terminal, rec.target_host),
    };
    let mut out = format!("{head}: {target}");
    if rec.agent.is_some() && !rec.terminal.is_empty() {
        out += &format!(" (terminal {}/{})", rec.ns, rec.terminal);
    } else if rec.agent.is_none() && !rec.ns.is_empty() {
        out += &format!(" (namespace {})", rec.ns);
    }
    if let Some(bot) = &rec.for_bot {
        out += &format!(", for {bot}");
    }
    out + &format!(", set{at}")
}

/// --follow: the current record, then each change, until Ctrl-C.
fn follow(ctx: &Ctx, host: &str, client: &str, remote: bool, json: bool) -> anyhow::Result<()> {
    let interrupts = Interrupts::new();
    let nc = match ctx.bus_connect() {
        Ok(nc) => Some(nc),
        Err(e) if agent_bus::is_no_bus(&e) && !remote => None,
        Err(_) => Some(connect_for(ctx, host)?),
    };
    let how = if nc.is_some() {
        ""
    } else {
        " (no agent bus here: reading the store every second)"
    };
    ctx.notice(format!(
        "Following client {client}'s focus on host {host}{how}. Ctrl-C stops."
    ));

    let mut write_err: Option<anyhow::Error> = None;
    let mut emit = |rec: &ClientFocus| -> bool {
        let text = if json {
            match go_json(rec) {
                Ok(l) => l,
                Err(e) => {
                    write_err = Some(e);
                    return false;
                }
            }
        } else {
            line(rec)
        };
        let mut out = ctx.out();
        if let Err(e) = writeln!(out, "{text}").and_then(|_| out.flush()) {
            write_err = Some(e.into());
            return false;
        }
        !interrupts.fired()
    };

    let Some(nc) = nc else {
        // No bus: this host's store, read again every second.
        let store = ctx.store()?;
        let mut last: Option<ClientFocus> = None;
        let mut read_failed = false;
        while !interrupts.fired() {
            match client_focus::get(store, host, client) {
                Ok(rec) => {
                    read_failed = false;
                    if last.as_ref() != Some(&rec) {
                        last = Some(rec.clone());
                        if !emit(&rec) {
                            break;
                        }
                    }
                }
                Err(e) => {
                    if !read_failed {
                        ctx.notice(format!(
                            "reading client focus from the store: {e:#}; trying again"
                        ));
                    }
                    read_failed = true;
                }
            }
            let until = std::time::Instant::now() + STORE_POLL;
            while !interrupts.fired() && std::time::Instant::now() < until {
                std::thread::sleep(INTERRUPT_POLL);
            }
        }
        return write_err.map_or(Ok(()), Err);
    };

    // Subscribe before reading the snapshot, so a change between the two isn't missed.
    let mut sub = agent_bus::subscribe_client_focus(&nc, host, client)?;
    let snapshot = if remote {
        agent_bus::request_client_focus(&nc, host, client, agent_bus::CLIENT_FOCUS_TIMEOUT)
            .map_err(|e| unanswered(e, host))
    } else {
        client_focus::get(ctx.store()?, host, client)
    };
    let snapshot = match snapshot {
        Ok(s) => s,
        Err(e) => {
            nc.close();
            return Err(e);
        }
    };
    let mut last_at = snapshot.at;
    if !emit(&snapshot) {
        nc.close();
        return write_err.map_or(Ok(()), Err);
    }

    let (fctx, cancel) = Context::with_cancel(&Context::background());
    let done = AtomicBool::new(false);
    let res = std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                if interrupts.fired() {
                    cancel.cancel();
                    return;
                }
                std::thread::sleep(INTERRUPT_POLL);
            }
        });
        let res = (|| -> anyhow::Result<()> {
            loop {
                let rec = sub.next(&fctx)?;
                // Changes from before the snapshot (it already shows them) are skipped.
                if !last_at.is_zero() && !rec.at.is_zero() && !rec.at.after(&last_at) {
                    continue;
                }
                last_at = rec.at;
                if !emit(&rec) {
                    return Ok(());
                }
            }
        })();
        done.store(true, Ordering::Relaxed);
        res
    });
    nc.close();
    if let Some(e) = write_err {
        return Err(e);
    }
    match res {
        Err(_) if interrupts.fired() => Ok(()),
        other => other,
    }
}
