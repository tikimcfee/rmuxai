//! `agent events` (Go: internal/cli/events.go).
use std::io::Write;

use agent_base::gostd::strconv::{is_print, quote};
use agent_bus::{
    BusEvent, StatusEvent, SubscribeKey, decode_status_event, parse_agent_ref, subject_status,
    validate_host,
};
use agent_service::one_line;
use anyhow::Context as _;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;
use super::watch::{INTERRUPT_POLL, Interrupts};

// `agent events`

pub const DOC: Doc = Doc {
    use_line: "events [name[@host]]",
    short: "Stream agent status events from the bus (runs until Ctrl-C)",
    long: r#"Events prints each status event published on the agent bus, one line per
event, until interrupted. Every recorded status report (hooks, "agent report",
approve/deny) publishes one. Needs a running bus.

Events are what was reported, not the resolved status: a change only the
backend's native status shows (e.g. an interrupted permission prompt) has no
event. "agent status" stays the authority.

--all-kinds prints every kind of event, each --json line with a "kind":
status; agent (spawned, removed: spawn, cleanup, a resume or revive);
session (a Claude session's SessionStart, UserPromptSubmit, Stop,
SessionEnd or Notification, with its agent when one owns it; one no agent
owns only while the host's bus serves manage to its peers); changed
(friction, roster, history, tasks, or decisions after a command that
changes something, with optional id; usage after agent bus announce
usage); message (each step of a message to an
agent: held, typed, delivered, or unsent, matching agent export's message
line); alive (a host's bus up or down: one up line per host already up at
the start); and connected, with a reason: start (this host's agent bus run
is up and the stream works end to end), reconnected (the link to this
host's bus came back) or dropped (this reader fell behind). On each,
re-read: what was published meanwhile was missed. While this host's agent
bus run isn't up, it prints waiting (for the bus) instead, at the start and
each time the bus goes, with a hint on stderr (-q drops it). With a name,
the agent's status, changes, sessions, and messages, and its host's other
kinds. If the bus closes the subscription, it says so and exits 1. Not
published: agy and Kimi sessions no agent owns.

What it is watching is said once on stderr (-q drops it), so stdout holds
only events. --hosts h1,h2 subscribes only to those hosts' exact keys (plus
this host's alive token for connected/waiting) and refuses --host and
--all-hosts. Because fleet tasks and decisions publish on the task store
host, a fleet consumer using --hosts must include the store host."#,
    example: r#"  agent events                 # every agent on this host
  agent events helper
  agent events helper@hub      # an agent on another host
  agent events --all-hosts --json
  agent events --all-kinds --all-hosts --json   # what a display redraws from
  agent events --all-kinds --hosts hub,laptop --json"#,
    args: ArgRule::Max(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent events`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(long = "all-hosts", help = "Show events from every host")]
    pub all_hosts: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Host whose events to show (default: this host)",
    )]
    pub host: String,
    #[arg(
        long = "hosts",
        value_name = "string",
        default_value = "",
        help = "Comma-separated hosts whose events to show (exact keys; refuses --host and --all-hosts)",
    )]
    pub hosts: String,
    #[arg(long = "json", help = "Print each event as JSON")]
    pub json: bool,
    #[arg(
        long = "all-kinds",
        help = "Every kind of event, not just status: lifecycle, sessions, messages, store changes, hosts up and down"
    )]
    pub all_kinds: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let has_hosts = ctx.changed("hosts") || !args.hosts.is_empty();
    let (mut host, mut agent) = (ctx.cfg().host.clone(), "*".to_string());
    if let Some(arg) = args.args.first() {
        let r = parse_agent_ref(arg)?;
        agent = r.name;
        if !r.host.is_empty() {
            if !args.host.is_empty() || args.all_hosts {
                anyhow::bail!("give the host once: {arg}, or --host/--all-hosts");
            }
            if has_hosts {
                anyhow::bail!("give the host once: {arg}, or --hosts");
            }
            host = r.host;
        }
    }
    if has_hosts && !args.host.is_empty() {
        anyhow::bail!("use --hosts or --host, not both");
    }
    if has_hosts && args.all_hosts {
        anyhow::bail!("use --hosts or --all-hosts, not both");
    }
    if !args.host.is_empty() && args.all_hosts {
        anyhow::bail!("use --host or --all-hosts, not both");
    }
    let host_list = if has_hosts {
        Some(super::manage::parse_host_list(ctx, &args.hosts)?)
    } else {
        if args.all_hosts {
            host = "*".to_string();
        } else if !args.host.is_empty() {
            validate_host(&args.host)?;
            host = args.host.clone();
        }
        None
    };

    let nc = ctx.bus_connect()?;
    if args.all_kinds {
        return run_all_kinds(ctx, args, &nc, &host, host_list.as_deref(), &agent);
    }
    let mut sub = if let Some(list) = &host_list {
        let keys: Vec<SubscribeKey> = list
            .iter()
            .map(|h| SubscribeKey::Put(subject_status(h, &agent)))
            .collect();
        nc.subscribe_keys(&keys)
            .context("subscribing to status events")?
    } else {
        nc.subscribe(&subject_status(&host, &agent))
            .context("subscribing to status events")?
    };
    let who = if agent == "*" {
        "every agent".to_string()
    } else {
        format!("agent {agent}")
    };
    let place = if let Some(list) = &host_list {
        if list.len() == 1 {
            format!("on host {}", list[0])
        } else {
            format!("on hosts {}", list.join(", "))
        }
    } else if host == "*" {
        "on every host".to_string()
    } else {
        format!("on host {host}")
    };
    ctx.notice(format!("Watching status events of {who} {place}. Ctrl-C stops."));

    let interrupts = Interrupts::new();
    let mut open = true;
    while !interrupts.fired() {
        if !open {
            // Go's channel subscription goes quiet when the connection
            // closes, and the command waits for Ctrl-C all the same.
            std::thread::sleep(INTERRUPT_POLL);
            continue;
        }
        let msg = match sub.next_msg(INTERRUPT_POLL) {
            Ok(msg) => msg,
            Err(e) if format!("{e:#}") == "bus: timeout" => continue,
            Err(_) => {
                open = false;
                continue;
            }
        };
        // Events can come from other hosts: decode (which rejects forged
        // host/agent fields) and re-encode rather than echo raw bytes into the
        // terminal.
        let ev = match decode_status_event(&msg) {
            Ok(ev) => ev,
            Err(e) => {
                let _ = writeln!(ctx.err(), "agent events: {}", quote(&format!("{e:#}")));
                continue;
            }
        };
        let line = if args.json {
            go_json(&ev)?
        } else {
            format_status_event(&ev)
        };
        let mut out = ctx.out();
        writeln!(out, "{line}")?;
        out.flush()?;
    }
    let _ = sub.unsubscribe();
    nc.close();
    Ok(())
}

/// `agent events --all-kinds`: every kind of event host (or "*", or `hosts`) publishes,
/// for agent (or "*"), one line each, until interrupted.
fn run_all_kinds(
    ctx: &Ctx,
    args: &Args,
    nc: &agent_bus::Conn,
    host: &str,
    hosts: Option<&[String]>,
    agent: &str,
) -> anyhow::Result<()> {
    let mut sub = if let Some(list) = hosts {
        let refs: Vec<&str> = list.iter().map(String::as_str).collect();
        agent_bus::subscribe_all_kinds_hosts(nc, &refs, agent)?
    } else {
        agent_bus::subscribe_all_kinds(nc, host, agent)?
    };
    let who = if agent == "*" {
        "every agent".to_string()
    } else {
        format!("agent {agent}")
    };
    let place = if let Some(list) = hosts {
        if list.len() == 1 {
            format!("host {}", list[0])
        } else {
            format!("hosts {}", list.join(", "))
        }
    } else if host == "*" {
        "every host".to_string()
    } else {
        format!("host {host}")
    };
    ctx.notice(format!(
        "Watching every kind of event of {who} and {place}. Ctrl-C stops."
    ));
    let interrupts = Interrupts::new();
    while !interrupts.fired() {
        let ev = match sub.next(INTERRUPT_POLL) {
            Ok(Some(Ok(ev))) => ev,
            Ok(None) => continue,
            Ok(Some(Err(e))) => {
                let _ = writeln!(ctx.err(), "agent events: {}", quote(&format!("{e:#}")));
                continue;
            }
            // A reader (the manager) must not go silent: it ends, and is started again.
            Err(e) => {
                let _ = sub.unsubscribe();
                nc.close();
                return Err(e.context("the bus closed the events subscription"));
            }
        };
        if let BusEvent::Waiting { host, .. } = &ev {
            ctx.notice(format!(
                "This host's agent bus run isn't up: waiting for it (host {host}; agent bus start starts it)."
            ));
        }
        let line = if args.json {
            kind_json(&ev)?
        } else {
            format_bus_event(&ev)
        };
        let mut out = ctx.out();
        writeln!(out, "{line}")?;
        out.flush()?;
    }
    let _ = sub.unsubscribe();
    nc.close();
    Ok(())
}

/// An event under its kind, the kind first: {"kind":"status", ...}.
/// TODO(5d): retire in favor of [`agent_wire::KindedEvent`] once CLI event
/// printing encodes `agent-wire` types directly.
#[derive(Serialize)]
struct Kinded<'a, T: Serialize> {
    kind: &'a str,
    #[serde(flatten)]
    ev: &'a T,
}

/// An `alive` line's fields.
#[derive(Serialize)]
struct AliveLine<'a> {
    host: &'a str,
    up: bool,
    at: &'a agent_bus::Time,
}

/// A `connected` line's fields.
#[derive(Serialize)]
struct ConnectedLine<'a> {
    reason: &'a str,
    at: &'a agent_bus::Time,
}

/// A `waiting` line's fields: what it waits for (this host's bus run).
#[derive(Serialize)]
struct WaitingLine<'a> {
    #[serde(rename = "for")]
    for_: &'a str,
    host: &'a str,
    at: &'a agent_bus::Time,
}

/// ev as one JSON line, as `events --all-kinds --json` prints it.
fn kind_json(ev: &BusEvent) -> anyhow::Result<String> {
    match ev {
        BusEvent::Waiting { host, at } => go_json(&Kinded {
            kind: "waiting",
            ev: &WaitingLine {
                for_: "bus",
                host,
                at,
            },
        }),
        BusEvent::Connected { reason, at } => go_json(&Kinded {
            kind: "connected",
            ev: &ConnectedLine { reason, at },
        }),
        BusEvent::Status(e) => go_json(&Kinded {
            kind: "status",
            ev: e,
        }),
        BusEvent::Agent(e) => go_json(&Kinded {
            kind: "agent",
            ev: e,
        }),
        BusEvent::Session(e) => go_json(&Kinded {
            kind: "session",
            ev: e,
        }),
        BusEvent::Changed(e) => go_json(&Kinded {
            kind: "changed",
            ev: e,
        }),
        BusEvent::Message(e) => go_json(&Kinded {
            kind: "message",
            ev: e,
        }),
        BusEvent::Alive { host, up, at } => go_json(&Kinded {
            kind: "alive",
            ev: &AliveLine { host, up: *up, at },
        }),
    }
}

/// ev as one readable line, its kind after the time: e.g. "15:04:05.000
/// agent worker@hub spawned". Text from other hosts is printable() or quoted.
fn format_bus_event(ev: &BusEvent) -> String {
    let clock = |t: &agent_bus::Time| {
        t.0.with_timezone(&chrono::Local)
            .format("%H:%M:%S%.3f")
            .to_string()
    };
    match ev {
        BusEvent::Waiting { host, at } => {
            format!("{} waiting for this host's agent bus run (host {host})", clock(at))
        }
        BusEvent::Connected { reason, at } => {
            format!("{} connected {}", clock(at), printable(reason))
        }
        BusEvent::Status(e) => {
            let line = format_status_event(e);
            match line.split_once(' ') {
                Some((t, rest)) => format!("{t} status {rest}"),
                None => line,
            }
        }
        BusEvent::Agent(e) => {
            let mut line = format!(
                "{} agent {}@{} {}",
                clock(&e.at),
                e.agent,
                e.host,
                printable(&e.change)
            );
            if !e.reason.is_empty() {
                line += &format!(" reason={}", printable(&e.reason));
            }
            line
        }
        BusEvent::Session(e) => {
            let mut line = format!(
                "{} session {}:{}@{} {} {}",
                clock(&e.at),
                printable(&e.harness),
                printable(&e.session_id),
                e.host,
                printable(&e.event),
                printable(&e.status)
            );
            if !e.agent.is_empty() {
                line += &format!(" agent={}", e.agent);
            }
            line
        }
        BusEvent::Changed(e) => {
            let mut line = format!(
                "{} changed {} {}",
                clock(&e.at),
                e.host,
                printable(&e.what)
            );
            if !e.id.is_empty() {
                line += &format!(" id={}", printable(&e.id));
            }
            line
        }
        BusEvent::Message(e) => {
            let mut line = format!(
                "{} message {} {} -> {} {} via={}",
                clock(&e.at),
                printable(&e.msg),
                printable(&e.from),
                printable(&e.to),
                printable(&e.state),
                printable(&e.via),
            );
            if !e.preview.is_empty() {
                line += &format!(" preview={}", quote(&one_line(&e.preview)));
            }
            line
        }
        BusEvent::Alive { host, up, at } => {
            format!("{} alive {host} {}", clock(at), if *up { "up" } else { "down" })
        }
    }
}

/// v as Go's json.Marshal writes it: compact, with <, > and & escaped (and
/// U+2028, U+2029), as Go's encoder does by default.
fn go_json<T: Serialize>(v: &T) -> anyhow::Result<String> {
    Ok(agent_base::gostd::json::to_string(v, true)?)
}

/// Renders ev as one line, e.g. "15:04:05.000 helper@hub waiting
/// event=PermissionRequest tool=Bash detail=...". Fields other than the
/// (validated) host and agent are quoted if they hold anything but printable
/// text, so an event can't write escape sequences to the terminal.
fn format_status_event(ev: &StatusEvent) -> String {
    let at = ev.at.0.with_timezone(&chrono::Local);
    let mut line = format!(
        "{} {}@{} {}",
        at.format("%H:%M:%S%.3f"),
        ev.agent,
        ev.host,
        printable(&ev.status)
    );
    if !ev.event.is_empty() {
        line += &format!(" event={}", printable(&ev.event));
    }
    if !ev.tool.is_empty() {
        line += &format!(" tool={}", printable(&ev.tool));
    }
    if !ev.detail.is_empty() {
        // One line per event: --json has the detail whole.
        line += &format!(" detail={}", quote(&one_line(&ev.detail)));
    }
    line
}

/// s, or s quoted if it has non-printable characters or spaces (Go: printable).
pub fn printable(s: &str) -> String {
    if s.chars().any(|c| !is_print(c) || c.is_whitespace()) {
        return quote(s);
    }
    s.to_string()
}

#[cfg(test)]
mod events_test {
    use super::*;

    // Events can come from other hosts, so `agent events` must not write their
    // fields to the terminal raw: an escape sequence could retitle the window,
    // set the clipboard (OSC 52), or redraw what the user sees.
    #[test]
    fn format_status_event_escapes_control_characters() {
        let ev = StatusEvent {
            host: "peer".to_string(),
            agent: "worker".to_string(),
            at: agent_bus::time_now(),
            status: "idle\x1b[2J".to_string(),
            event: "Stop\x1b]52;c;ZWNobyBwd25lZA==\x07".to_string(),
            tool: "Bash\r\nfake line".to_string(),
            detail: "\x1b[31m".to_string(),
            ..Default::default()
        };
        let line = format_status_event(&ev);
        assert!(
            !line.contains(['\x1b', '\x07', '\r', '\n']),
            "control characters reached the terminal: {line:?}"
        );

        let plain = format_status_event(&StatusEvent {
            host: "peer".to_string(),
            agent: "worker".to_string(),
            status: "waiting".to_string(),
            event: "PermissionRequest".to_string(),
            tool: "Bash".to_string(),
            ..Default::default()
        });
        assert!(
            plain.ends_with("worker@peer waiting event=PermissionRequest tool=Bash"),
            "plain event changed: {plain:?}"
        );
    }

    #[test]
    fn json_escapes_as_go_marshal() {
        let ev = StatusEvent {
            host: "h".to_string(),
            agent: "a".to_string(),
            status: "idle".to_string(),
            detail: "a<b>&c".to_string(),
            ..Default::default()
        };
        let s = go_json(&ev).unwrap();
        assert!(s.contains("\"detail\":\"a\\u003cb\\u003e\\u0026c\""), "{s}");
    }

    use std::time::{Duration, Instant};

    use agent_service::{AGENT_STATUS_WAITING, StatusReport};
    use agent_store::{Agent, Time};

    use crate::cli::root::SharedBuf;
    use crate::cli::testenv::{TestBus, TestEnv};
    use crate::cli::watch::{INTERRUPT_TESTS, interrupt_until};

    // The host is given once, and the flags are checked before the bus is
    // dialed.
    #[test]
    fn events_checks_its_host_args_before_the_bus() {
        let mut env = TestEnv::new();
        env.forbid_bus();
        for (words, want) in [
            (
                &["events", "worker@h1", "--host", "h2"][..],
                "give the host once: worker@h1, or --host/--all-hosts",
            ),
            (
                &["events", "worker@h1", "--all-hosts"],
                "give the host once: worker@h1, or --host/--all-hosts",
            ),
            (
                &["events", "--host", "h1", "--all-hosts"],
                "use --host or --all-hosts, not both",
            ),
            (
                &["events", "--hosts", "h1,h2", "--host", "h3"],
                "use --hosts or --host, not both",
            ),
            (
                &["events", "--hosts", "h1,h2", "--all-hosts"],
                "use --hosts or --all-hosts, not both",
            ),
            (
                &["events", "worker@h1", "--hosts", "h2"],
                "give the host once: worker@h1, or --hosts",
            ),
            (
                &["events", "--hosts", ""],
                "--hosts: expected at least one host name",
            ),
        ] {
            let (out, res) = env.run(words);
            assert_eq!(format!("{:#}", res.unwrap_err()), want, "agent {words:?}");
            assert_eq!(out, "");
        }
        for bad in [
            &["events", "--host", "bad host"][..],
            &["events", "--hosts", "h1,bad host"],
            &["events", "--hosts", "*"],
        ] {
            let (_, res) = env.run(bad);
            assert!(res.is_err(), "events {bad:?} accepted invalid host");
        }
        assert!(!env.dialed_forbidden(), "events dialed the bus over bad args");
    }

    #[test]
    fn events_needs_a_bus() {
        let mut env = TestEnv::new();
        env.no_bus();
        let (out, res) = env.run(&["events"]);
        let err = res.unwrap_err();
        assert!(agent_bus::is_no_bus(&err), "events without a bus: {err:#}");
        assert_eq!(out, "");
        assert_eq!(env.take_err(), "", "a notice before the bus was there");
    }

    /// Runs events with words (after "events") on another thread until its
    /// notice is out.
    fn start_events(
        env: &TestEnv,
        words: &[&str],
    ) -> (SharedBuf, SharedBuf, std::thread::JoinHandle<anyhow::Result<()>>) {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let share = env.ctx.share().unwrap();
        let (o, e) = (out.clone(), err.clone());
        let mut line = vec!["events".to_string()];
        line.extend(words.iter().map(|s| s.to_string()));
        let h = std::thread::spawn(move || {
            let mut ctx = share.ctx(o.writer(), e.writer());
            let words: Vec<&str> = line.iter().map(String::as_str).collect();
            crate::cli::root::run_words(&mut ctx, &words)
        });
        let deadline = Instant::now() + Duration::from_secs(20);
        while !err.contents().contains("Ctrl-C stops.") {
            assert!(!h.is_finished(), "events returned early: {}", err.contents());
            assert!(Instant::now() < deadline, "no notice: {:?}", err.contents());
            std::thread::sleep(Duration::from_millis(10));
        }
        (out, err, h)
    }

    /// Calls act until cond holds: the subscription is only sure to be on
    /// the server once an event has come through it.
    fn until(what: &str, mut act: impl FnMut(), cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !cond() {
            assert!(Instant::now() < deadline, "never got {what}");
            act();
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    // Every recorded report is an event: --json prints it as Go marshals
    // it, and the plain form one quoted line; an event whose body claims
    // another agent than its subject is refused on stderr.
    #[test]
    fn events_streams_reported_statuses() {
        crate::require_termd!();
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let env = TestEnv::with_termd();
        let bus = crate::require_bus!(TestBus::start());
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        env.create_live_agent(&Agent {
            name: "worker".into(),
            session_name: "rpc-cli-worker".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        });
        let report = || {
            env.service()
                .report(
                    "worker",
                    StatusReport {
                        status: AGENT_STATUS_WAITING,
                        event: "PermissionRequest".into(),
                        tool: "Bash".into(),
                        detail: "permission: Bash: a<b".into(),
                        ..Default::default()
                    },
                )
                .unwrap();
        };

        let (out, err, h) = start_events(&env, &["--json"]);
        assert_eq!(
            err.contents(),
            "Watching status events of every agent on host local. Ctrl-C stops.\n"
        );
        until("an event", report, || !out.contents().is_empty());
        let forged = serde_json::json!({
            "host": "local", "agent": "other", "status": "idle", "at": "2026-11-20T10:00:00Z",
        });
        let subject = agent_bus::subject_status("local", "worker");
        until(
            "the forged event's refusal",
            || {
                bus.conn.publish(&subject, forged.to_string()).unwrap();
                let _ = bus.conn.flush();
            },
            || err.contents().contains("agent events: "),
        );
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events' result");
        let out = out.contents();
        let first = out.lines().next().unwrap();
        // Go's json.Marshal writes < as a backslash-u003c escape.
        let escaped = format!(r#""detail":"permission: Bash: a{}u003cb""#, '\\');
        assert!(first.contains(&escaped), "{first}");
        let ev: serde_json::Value = serde_json::from_str(first).unwrap();
        for (k, v) in [
            ("host", "local"),
            ("agent", "worker"),
            ("status", "waiting"),
            ("event", "PermissionRequest"),
            ("tool", "Bash"),
        ] {
            assert_eq!(ev[k], v, "{k} in {first}");
        }
        assert!(
            !out.contains("\"other\""),
            "the forged event was printed: {out}"
        );
        assert!(
            err.contents().contains(
                r#"agent events: "status event on rmux/local/agent/worker/status claims to be from \"other\"@\"local\"""#
            ),
            "{}",
            err.contents()
        );

        // One agent's events, as lines.
        let (out, err, h) = start_events(&env, &["worker"]);
        assert_eq!(
            err.contents(),
            "Watching status events of agent worker on host local. Ctrl-C stops.\n"
        );
        until("an event", report, || !out.contents().is_empty());
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events' result");
        let out = out.contents();
        let first = out.lines().next().unwrap();
        assert!(
            first.ends_with(
                r#" worker@local waiting event=PermissionRequest tool=Bash detail="permission: Bash: a<b""#
            ),
            "{first}"
        );
    }

    #[test]
    fn changed_event_json_and_text_include_id() {
        let at = agent_bus::Time::date_utc(2026, 12, 4, 15, 0, 0, 0);
        let task_ev = BusEvent::Changed(agent_bus::ChangedEvent {
            host: "hub".into(),
            what: agent_bus::CHANGED_TASKS.into(),
            id: "hub-t12".into(),
            at,
        });
        let task_json: serde_json::Value =
            serde_json::from_str(&kind_json(&task_ev).unwrap()).unwrap();
        assert_eq!(task_json["kind"], "changed");
        assert_eq!(task_json["host"], "hub");
        assert_eq!(task_json["what"], "tasks");
        assert_eq!(task_json["id"], "hub-t12");
        assert!(format_bus_event(&task_ev).ends_with(" changed hub tasks id=hub-t12"));

        let dec_ev = BusEvent::Changed(agent_bus::ChangedEvent {
            host: "hub".into(),
            what: agent_bus::CHANGED_DECISIONS.into(),
            id: "hub-d4".into(),
            at,
        });
        let dec_json: serde_json::Value =
            serde_json::from_str(&kind_json(&dec_ev).unwrap()).unwrap();
        assert_eq!(dec_json["kind"], "changed");
        assert_eq!(dec_json["what"], "decisions");
        assert_eq!(dec_json["id"], "hub-d4");
        assert!(format_bus_event(&dec_ev).ends_with(" changed hub decisions id=hub-d4"));

        // Empty id is omitted from JSON and plain text.
        let plain_ev = BusEvent::Changed(agent_bus::ChangedEvent {
            host: "hub".into(),
            what: agent_bus::CHANGED_FRICTION.into(),
            id: String::new(),
            at,
        });
        let plain_json: serde_json::Value =
            serde_json::from_str(&kind_json(&plain_ev).unwrap()).unwrap();
        assert!(plain_json.get("id").is_none(), "{plain_json}");
        assert!(format_bus_event(&plain_ev).ends_with(" changed hub friction"));

        // usage (agent bus announce usage) prints like any other kind.
        let usage_ev = BusEvent::Changed(agent_bus::ChangedEvent {
            host: "hub".into(),
            what: agent_bus::CHANGED_USAGE.into(),
            id: String::new(),
            at,
        });
        let usage_json: serde_json::Value =
            serde_json::from_str(&kind_json(&usage_ev).unwrap()).unwrap();
        assert_eq!(usage_json["kind"], "changed");
        assert_eq!(usage_json["what"], "usage");
        assert!(usage_json.get("id").is_none(), "{usage_json}");
        assert!(format_bus_event(&usage_ev).ends_with(" changed hub usage"));
    }

    #[test]
    fn agent_change_event_json_and_text_include_optional_reason() {
        let at = agent_bus::Time::date_utc(2026, 12, 4, 15, 0, 0, 0);
        let cleanup = BusEvent::Agent(agent_bus::AgentChangeEvent {
            host: "hub".into(),
            agent: "worker".into(),
            change: agent_bus::AGENT_CHANGE_REMOVED.into(),
            reason: agent_bus::AGENT_CHANGE_REASON_CLEANUP.into(),
            namespace: "agents".into(),
            session: "agent-worker".into(),
            at,
        });
        let j: serde_json::Value = serde_json::from_str(&kind_json(&cleanup).unwrap()).unwrap();
        assert_eq!(j["kind"], "agent");
        assert_eq!(j["change"], "removed");
        assert_eq!(j["reason"], "cleanup");
        assert_eq!(j["namespace"], "agents");
        assert_eq!(j["session"], "agent-worker");
        assert!(format_bus_event(&cleanup).ends_with(" agent worker@hub removed reason=cleanup"));

        // Empty reason, namespace, and session are omitted from JSON and plain text.
        let spawned = BusEvent::Agent(agent_bus::AgentChangeEvent {
            host: "hub".into(),
            agent: "worker".into(),
            change: agent_bus::AGENT_CHANGE_SPAWNED.into(),
            reason: String::new(),
            at,
            ..Default::default()
        });
        let j2: serde_json::Value = serde_json::from_str(&kind_json(&spawned).unwrap()).unwrap();
        assert!(j2.get("reason").is_none(), "{j2}");
        assert!(j2.get("namespace").is_none(), "{j2}");
        assert!(j2.get("session").is_none(), "{j2}");
        assert!(format_bus_event(&spawned).ends_with(" agent worker@hub spawned"));
    }

    #[test]
    fn message_event_json_and_text_match_export_shape() {
        let at = agent_bus::Time::date_utc(2026, 12, 4, 15, 30, 0, 0);
        let ml = agent_bus::MessageLine {
            r#type: agent_bus::LINE_MESSAGE.into(),
            id: 31,
            msg: "hub:12".into(),
            origin: "laptop".into(),
            from: "lead@laptop".into(),
            to: "worker@hub".into(),
            at,
            state: agent_bus::MESSAGE_HELD.into(),
            via: agent_bus::VIA_BUS.into(),
            preview: "run the tests".into(),
        };
        let ev = BusEvent::Message(ml.clone());
        let json_line = kind_json(&ev).unwrap();
        let j: serde_json::Value = serde_json::from_str(&json_line).unwrap();
        assert_eq!(j["kind"], "message");
        assert_eq!(j["type"], "message");
        assert_eq!(j["id"], 31);
        assert_eq!(j["msg"], "hub:12");
        assert_eq!(j["origin"], "laptop");
        assert_eq!(j["from"], "lead@laptop");
        assert_eq!(j["to"], "worker@hub");
        assert_eq!(j["state"], "held");
        assert_eq!(j["via"], "bus");
        assert_eq!(j["preview"], "run the tests");

        // Decodes cleanly as both agent_bus::MessageLine (export shape) and agent_manage::MessageLine.
        let as_export: agent_bus::MessageLine = serde_json::from_str(&json_line).unwrap();
        assert_eq!(as_export, ml);
        let as_manage: agent_manage::MessageLine = serde_json::from_str(&json_line).unwrap();
        assert_eq!(as_manage.msg, "hub:12");
        assert_eq!(as_manage.from, "lead@laptop");
        assert_eq!(as_manage.to, "worker@hub");
        assert_eq!(as_manage.state, "held");
        assert_eq!(as_manage.preview, "run the tests");

        let text = format_bus_event(&ev);
        assert!(
            text.ends_with(
                r#" message hub:12 lead@laptop -> worker@hub held via=bus preview="run the tests""#
            ),
            "{text}"
        );

        // Control characters in remote message fields are quoted/escaped in text output.
        let dirty = BusEvent::Message(agent_bus::MessageLine {
            preview: "hi\x1b[31m\nnext".into(),
            from: "lead\x1b]0;x\x07@laptop".into(),
            ..ml
        });
        let dirty_text = format_bus_event(&dirty);
        assert!(
            !dirty_text.contains(['\x1b', '\x07', '\r', '\n']),
            "control characters leaked: {dirty_text:?}"
        );
    }

    #[test]
    fn status_event_json_carries_optional_session_and_transcript() {
        let at = agent_bus::Time::date_utc(2026, 12, 4, 15, 30, 0, 0);
        let ev = BusEvent::Status(StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "idle".into(),
            event: "SessionStart".into(),
            session_id: "sess-123".into(),
            transcript: "/home/user/.claude/projects/p/sess-123.jsonl".into(),
            at,
            ..Default::default()
        });
        let j: serde_json::Value = serde_json::from_str(&kind_json(&ev).unwrap()).unwrap();
        assert_eq!(j["kind"], "status");
        assert_eq!(j["session_id"], "sess-123");
        assert_eq!(
            j["transcript"],
            "/home/user/.claude/projects/p/sess-123.jsonl"
        );
        assert!(j.get("tool_input").is_none(), "{j}");
    }

    /// A [`Write`] buffer backed by a [`std::sync::Condvar`] so tests wait on
    /// emitted lines directly instead of sleeping or retrying publishes.
    #[derive(Clone, Default)]
    struct NotifyBuf(std::sync::Arc<(std::sync::Mutex<Vec<u8>>, std::sync::Condvar)>);

    impl NotifyBuf {
        fn writer(&self) -> Box<dyn Write + Send> {
            Box::new(self.clone())
        }

        fn wait_for(&self, what: &str, pred: impl Fn(&str) -> bool, timeout: Duration) -> String {
            let (mu, cv) = &*self.0;
            let deadline = Instant::now() + timeout;
            let mut buf = mu.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                let text = String::from_utf8_lossy(&buf).into_owned();
                if pred(&text) {
                    return text;
                }
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    panic!("timed out waiting for {what}; got: {text:?}");
                };
                let (guard, _) = cv.wait_timeout(buf, rem).unwrap_or_else(|e| e.into_inner());
                buf = guard;
            }
        }
    }

    impl Write for NotifyBuf {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            let (mu, cv) = &*self.0;
            mu.lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend_from_slice(data);
            cv.notify_all();
            Ok(data.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn spawn_events_notify(
        env: &TestEnv,
        words: &[&str],
    ) -> (
        NotifyBuf,
        NotifyBuf,
        std::thread::JoinHandle<anyhow::Result<()>>,
    ) {
        let (out, err) = (NotifyBuf::default(), NotifyBuf::default());
        let share = env.ctx.share().unwrap();
        let (o, e) = (out.clone(), err.clone());
        let mut line = vec!["events".to_string()];
        line.extend(words.iter().map(|s| s.to_string()));
        let h = std::thread::spawn(move || {
            let mut ctx = share.ctx(o.writer(), e.writer());
            let words: Vec<&str> = line.iter().map(String::as_str).collect();
            crate::cli::root::run_words(&mut ctx, &words)
        });
        (out, err, h)
    }

    #[test]
    fn events_all_kinds_streams_message_lines_json_and_text() {
        crate::require_termd!();
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let env = TestEnv::with_termd();
        let bus = crate::require_bus!(TestBus::start());
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        let _alive = bus
            .conn
            .declare_alive(&agent_bus::subject_alive(&bus.host))
            .unwrap();
        bus.conn.flush().unwrap();

        let msg_line = agent_bus::MessageLine {
            r#type: agent_bus::LINE_MESSAGE.into(),
            id: 9,
            msg: format!("{}:4", bus.host),
            origin: bus.host.clone(),
            from: format!("lead@{}", bus.host),
            to: format!("worker@{}", bus.host),
            at: agent_bus::time_now(),
            state: agent_bus::MESSAGE_TYPED.into(),
            via: agent_bus::VIA_LOCAL.into(),
            preview: "build green".into(),
        };
        let msg_subject = agent_bus::subject_message(&bus.host);
        let timeout = Duration::from_secs(20);

        // JSON mode: wait for `connected` and Zenoh matching, then publish once.
        let (out, _err, h) = spawn_events_notify(&env, &["--all-kinds", "--all-hosts", "--json"]);
        out.wait_for(
            "connected JSON line",
            |s| s.contains("\"kind\":\"connected\""),
            timeout,
        );
        bus.conn.wait_matching(&msg_subject, timeout).unwrap();
        agent_bus::publish_message_line(&bus.conn, &msg_line).unwrap();
        bus.conn.flush().unwrap();
        let json_out = out.wait_for(
            "JSON message line",
            |s| s.contains("\"kind\":\"message\""),
            timeout,
        );
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events --all-kinds --json");
        let msg_json_line = json_out
            .lines()
            .find(|l| l.contains("\"kind\":\"message\""))
            .unwrap()
            .to_string();
        let v: serde_json::Value = serde_json::from_str(&msg_json_line).unwrap();
        assert_eq!(v["kind"], "message");
        assert_eq!(v["type"], "message");
        assert_eq!(v["msg"], msg_line.msg);
        assert_eq!(v["from"], msg_line.from);
        assert_eq!(v["to"], msg_line.to);
        assert_eq!(v["state"], "typed");
        assert_eq!(v["preview"], "build green");

        // Text mode: wait for `connected` and Zenoh matching, then publish once.
        let (out, _err, h) = spawn_events_notify(&env, &["--all-kinds", "--all-hosts"]);
        out.wait_for("connected text line", |s| s.contains(" connected "), timeout);
        bus.conn.wait_matching(&msg_subject, timeout).unwrap();
        agent_bus::publish_message_line(&bus.conn, &msg_line).unwrap();
        bus.conn.flush().unwrap();
        let text_out = out.wait_for("text message line", |s| s.contains(" message "), timeout);
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events --all-kinds");
        let msg_text_line = text_out
            .lines()
            .find(|l| l.contains(" message "))
            .unwrap()
            .to_string();
        assert!(
            msg_text_line.contains(&format!(
                "message {} {} -> {} typed via=local preview=\"build green\"",
                msg_line.msg, msg_line.from, msg_line.to
            )),
            "{msg_text_line}"
        );
    }

    #[test]
    fn events_all_kinds_hosts_filter_receives_only_named_hosts() {
        crate::require_termd!();
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let env = TestEnv::with_termd();
        let bus = crate::require_bus!(TestBus::start_as("local"));
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        let holder = bus.connect();
        let _own = holder
            .declare_alive(&agent_bus::subject_alive("local"))
            .unwrap();
        let _h1 = holder
            .declare_alive(&agent_bus::subject_alive("h1"))
            .unwrap();
        let _h3 = holder
            .declare_alive(&agent_bus::subject_alive("h3"))
            .unwrap();
        holder.flush().unwrap();

        let timeout = Duration::from_secs(20);
        let (out, err, h) = spawn_events_notify(
            &env,
            &["--all-kinds", "--hosts", "h1,h2", "--json"],
        );
        out.wait_for(
            "connected and h1 alive lines",
            |s| s.contains("\"kind\":\"connected\"") && s.contains("\"host\":\"h1\""),
            timeout,
        );
        holder
            .wait_matching(&agent_bus::subject_status("h1", "w1"), timeout)
            .unwrap();
        holder
            .wait_matching(&agent_bus::subject_status("h2", "done"), timeout)
            .unwrap();

        let at = agent_bus::time_now();
        // Publish on unnamed host h3 and local BEFORE named h1 and sentinel h2.
        for (hst, ag) in [("h3", "ignored"), ("local", "ignored-local"), ("h1", "w1"), ("h2", "done")] {
            agent_bus::publish_status(
                &holder,
                &StatusEvent {
                    host: hst.into(),
                    agent: ag.into(),
                    status: "idle".into(),
                    at,
                    ..Default::default()
                },
            )
            .unwrap();
        }
        holder.flush().unwrap();

        let json_out = out.wait_for(
            "h1 and h2 status lines",
            |s| s.contains("\"agent\":\"w1\"") && s.contains("\"agent\":\"done\""),
            timeout,
        );
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("events --all-kinds --hosts");
        assert_eq!(
            err.wait_for("notice", |_| true, timeout),
            "Watching every kind of event of every agent and hosts h1, h2. Ctrl-C stops.\n"
        );
        for line in json_out.lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            if let Some(hst) = v.get("host").and_then(|x| x.as_str()) {
                assert!(
                    matches!(hst, "h1" | "h2"),
                    "unnamed host event leaked into --hosts h1,h2 stream: {line}"
                );
            }
        }
    }

    #[test]
    fn kind_json_matches_agent_wire_kinded_event_for_every_bus_event() {
        let at = agent_wire::Time::date_utc(2026, 12, 8, 19, 15, 0, 0);
        let events = vec![
            BusEvent::Waiting {
                host: "workstation".into(),
                at,
            },
            BusEvent::Connected {
                reason: agent_wire::CONNECTED_START.into(),
                at,
            },
            BusEvent::Status(StatusEvent {
                host: "workstation".into(),
                agent: "lead".into(),
                status: "idle".into(),
                event: "Stop".into(),
                at,
                ..Default::default()
            }),
            BusEvent::Agent(agent_wire::AgentChangeEvent {
                host: "workstation".into(),
                agent: "lead".into(),
                change: agent_wire::AGENT_CHANGE_SPAWNED.into(),
                namespace: "agents".into(),
                session: "agent-lead".into(),
                at,
                ..Default::default()
            }),
            BusEvent::Session(agent_wire::SessionEvent {
                host: "workstation".into(),
                harness: "claude".into(),
                session_id: "sess-1".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: "lead".into(),
                at,
            }),
            BusEvent::Changed(agent_wire::ChangedEvent {
                host: "workstation".into(),
                what: agent_wire::CHANGED_FRICTION.into(),
                id: "7".into(),
                at,
            }),
            BusEvent::Message(agent_wire::MessageLine {
                r#type: agent_wire::LINE_MESSAGE.into(),
                id: 3,
                msg: "workstation:1".into(),
                origin: "workstation".into(),
                from: "person@workstation".into(),
                to: "lead@workstation".into(),
                at,
                state: agent_wire::MESSAGE_TYPED.into(),
                via: agent_wire::VIA_LOCAL.into(),
                preview: "hello".into(),
            }),
            BusEvent::Alive {
                host: "workstation".into(),
                up: true,
                at,
            },
        ];

        for ev in &events {
            let cli_json = kind_json(ev).expect("kind_json");
            let wire_ev = agent_wire::KindedEvent::from(ev);
            let wire_json = serde_json::to_string(&wire_ev).expect("KindedEvent to_string");
            let cli_val: serde_json::Value = serde_json::from_str(&cli_json).unwrap();
            let wire_val: serde_json::Value = serde_json::from_str(&wire_json).unwrap();
            assert_eq!(
                cli_val, wire_val,
                "cli Kinded JSON diverged from agent_wire::KindedEvent\ncli:  {cli_json}\nwire: {wire_json}"
            );
            let decoded: agent_wire::KindedEvent =
                serde_json::from_str(&cli_json).expect("decode cli Kinded JSON as KindedEvent");
            assert_eq!(decoded, wire_ev);
        }
    }
}
