//! `agent keys` (Go: internal/cli/keys.go).
use agent_base::gostd::strconv::quote;
use agent_bus::{KEYS_ERROR, KEYS_INPUT_FULL, KEYS_NO_TERMINAL, KEYS_UNANSWERED, KeysResponse};
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::logs::go_json;
use super::remote::{call_remote, canonical_host, is_no_responders, is_remote_host, parse_target};
use super::root::Ctx;
use super::session::check_session;

// `agent keys`

pub const DOC: Doc = Doc {
    use_line: "keys <session | name@host> <text> | --terminal <id> [--ns <ns>] [--host <host>] <text>",
    short: "Type text into a session (then Enter)",
    long: r#"Keys types text into a g3d-termd session, then presses Enter (--no-enter
skips it). The text is typed literally: key names like "Escape" are typed as
words; use "agent key" to press special keys.

This is a low-level command for driving arbitrary sessions, and takes a
session name (agent "helper"'s session is "agent-helper"). It does no dialog
checks: to message an agent, use "agent send".

name@host addresses a managed agent instead of a session, on any host
(including this one). Buses don't serve keys to other hosts unless
configured to.

--terminal types into any g3d-termd terminal by its id, an agent's or not:
in namespace --ns (default: the one the host runs its agents in; "wall"
and "default", the wall's and people's own, go too), on --host (default:
this host). The text is one argument. It types as an attached writer
(termd's attach role), so the terminal's owner keeps it. It prints that it
typed, or says why not and exits 1: no_terminal (no such terminal),
input_full (the program hasn't read its earlier input and termd's buffer
for it is full), unanswered (no bus answered for the host: it is down, not
linked, or doesn't serve keys to other hosts), or error. --json prints
{"typed":true}, or {"typed":false,"reason":"...","error":"..."}, on stdout.

Another host types into its terminals unless its bus's --remote-ops leaves
keys out (it serves every op by default): there, agent bus status shows the
list, and agent bus restart --remote-ops <a list without keys> narrows it.
Serving keys lets every linked host type into any terminal on that host, a
person's own shells in "default" included."#,
    example: r#"  agent keys my-session "ls -la"
  agent keys my-session "echo hello" --no-enter
  agent keys builder@hub "y" --no-enter
  agent keys --terminal agent-helper "y"
  agent keys --terminal shell-1 --ns wall --host hub "make test" --json"#,
    args: ArgRule::Custom(keys_args),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent keys`.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct Args {
    #[arg(long = "no-enter", help = "Don't send Enter after text")]
    pub no_enter: bool,
    #[arg(
        long = "terminal",
        value_name = "string",
        help = "Type into this g3d-termd terminal (by id) instead of a session or agent"
    )]
    pub terminal: Option<String>,
    #[arg(
        long = "ns",
        value_name = "string",
        default_value = "",
        help = "With --terminal: its termd namespace (default: the host's agents namespace)"
    )]
    pub ns: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "With --terminal: the host it is on (default: this host)"
    )]
    pub host: String,
    #[arg(long = "json", help = "With --terminal: print the reply as JSON")]
    pub json: bool,
    /// The positional arguments, checked by keys_args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

/// Checks the flags and arguments together: a session (or name@host) and
/// text, or --terminal and the text alone.
fn keys_args(_cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let flags = Args::from_arg_matches(m)?;
    check_flags(&flags, args)
}

fn check_flags(flags: &Args, args: &[String]) -> anyhow::Result<()> {
    let n = args.len();
    let Some(terminal) = &flags.terminal else {
        for (set, flag) in [
            (!flags.ns.is_empty(), "--ns"),
            (!flags.host.is_empty(), "--host"),
            (flags.json, "--json"),
        ] {
            if set {
                anyhow::bail!(
                    "{flag} goes with --terminal: agent keys --terminal <id> {flag} ... <text> (an agent on another host is name@host)"
                );
            }
        }
        if n < 2 {
            anyhow::bail!("requires at least 2 arg(s), only received {n}");
        }
        return Ok(());
    };
    agent_base::config::validate_termd_name("terminal id", terminal)?;
    if !flags.ns.is_empty() {
        // Any namespace: "default" and "wall" too (the terminals people and
        // walls use), since keys only writes to a terminal that is there.
        agent_base::config::validate_termd_name("termd namespace", &flags.ns)?;
    }
    match n {
        0 => anyhow::bail!(
            "--terminal needs the text to type: agent keys --terminal {terminal} \"text\""
        ),
        1 => {}
        _ => anyhow::bail!(
            "--terminal names the terminal, so the text is the only argument (got {n}): no session goes with it, and text with spaces is quoted"
        ),
    }
    if args[0].is_empty() && flags.no_enter {
        anyhow::bail!("nothing to type: the text is empty and --no-enter skips the Enter");
    }
    Ok(())
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if let Some(terminal) = &args.terminal {
        return terminal_keys(ctx, args, terminal, &args.args[0]);
    }
    let session = &args.args[0];
    let text = args.args[1..].join(" ");

    if session.contains('@') {
        return agent_keys(ctx, args, session, &text);
    }
    check_session(ctx, session)?;

    let termd = agent_termd::ops_as(ctx.termd()?, "rmuxai-auto/keys");
    termd.send_keys(session, &text)?;
    if !args.no_enter {
        termd.send_special_key(session, "Enter")?;
    }
    ctx.write_out(&format!(
        "Typed into session {session}{}.\n",
        enter_note(args)
    ))
}

/// Says whether keys pressed Enter after the text.
fn enter_note(args: &Args) -> &'static str {
    if args.no_enter {
        " (no Enter)"
    } else {
        " and pressed Enter"
    }
}

/// Sends text (and Enter, unless --no-enter) to the agent named by target
/// ("name@host"), on this host or through the bus.
fn agent_keys(ctx: &Ctx, args: &Args, target: &str, text: &str) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, target)?;
    let key = if args.no_enter { "" } else { "Enter" };
    if remote {
        call_remote(ctx, &r.host, |c| {
            c.keys(&agent_bus::Context::background(), &r, text, key)
        })?;
    } else {
        ctx.service()?.keys(&r.name, text, key)?;
    }
    ctx.write_out(&format!(
        "Typed into agent {target}{}.\n",
        enter_note(args)
    ))
}

/// Types text (and Enter, unless --no-enter) into termd terminal `terminal`
/// on --host (this host by default), through the bus for another host. It
/// prints that it typed, or the reply as JSON, and fails, saying why in plain
/// words, when the text wasn't typed.
fn terminal_keys(ctx: &Ctx, args: &Args, terminal: &str, text: &str) -> anyhow::Result<()> {
    let enter = !args.no_enter;
    let remote = is_remote_host(ctx, &args.host);
    let host = if remote {
        canonical_host(ctx, &args.host)
    } else {
        ctx.cfg().host.clone()
    };
    let res = if remote {
        call_remote(ctx, &host, |c| {
            c.keys_terminal(
                &agent_bus::Context::background(),
                &host,
                &args.ns,
                terminal,
                text,
                enter,
            )
        })
    } else {
        local_terminal_keys(ctx, &args.ns, terminal, text, enter)
    };
    let (mut resp, err) = match res {
        Ok(resp) if resp.typed => (resp, None),
        Ok(resp) => {
            let words = refusal_words(&resp.reason, terminal, &args.ns, &host, remote);
            (resp, Some(anyhow::anyhow!(words)))
        }
        Err(e) => {
            let (reason, e) = if remote && is_no_responders(&e) {
                (KEYS_UNANSWERED, e.context(not_served_words(&host)))
            } else if remote && format!("{e:#}").contains(r#"invalid agent name """#) {
                // An agent from before --terminal reads the request as one
                // for an agent with no name.
                (
                    KEYS_ERROR,
                    e.context(format!(
                        "{host}'s agent is too old to type into terminals by id (it needs keys --terminal)"
                    )),
                )
            } else {
                (KEYS_ERROR, e)
            };
            let resp = KeysResponse {
                typed: false,
                reason: reason.to_string(),
                error: String::new(),
            };
            (resp, Some(e))
        }
    };
    if args.json {
        if let Some(e) = &err {
            resp.error = format!("{e:#}");
        }
        ctx.write_out(&format!("{}\n", go_json(&resp)?))?;
    } else if err.is_none() {
        let mut target = quote(terminal);
        if !args.ns.is_empty() {
            target += &format!(" (namespace {})", args.ns);
        }
        if remote {
            target += &format!(" on {host}");
        }
        ctx.write_out(&format!(
            "Typed into terminal {target}{}.\n",
            enter_note(args)
        ))?;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Types into a terminal on this host, as the keys op does for other hosts.
fn local_terminal_keys(
    ctx: &Ctx,
    ns: &str,
    terminal: &str,
    text: &str,
    enter: bool,
) -> anyhow::Result<KeysResponse> {
    let cfg = ctx.cfg();
    let ops = agent_termd::for_namespace(
        ctx.termd()?,
        ns,
        agent_termd::Options {
            daemon_bin: cfg.termd_binary.clone(),
            attach_bin: cfg.g3d_binary.clone(),
            client: "rmuxai-auto/keys".into(),
            ..Default::default()
        },
    )?;
    Ok(
        match agent_termd::type_into(ops.as_ref(), terminal, text, enter)? {
            None => KeysResponse {
                typed: true,
                ..Default::default()
            },
            Some(refusal) => KeysResponse {
                typed: false,
                reason: refusal.reason().to_string(),
                ..Default::default()
            },
        },
    )
}

/// A refusal's reason, in plain words.
fn refusal_words(reason: &str, terminal: &str, ns: &str, host: &str, remote: bool) -> String {
    let place = match (ns.is_empty(), remote) {
        (true, false) => "in this host's agents namespace".to_string(),
        (true, true) => format!("in {host}'s agents namespace"),
        (false, false) => format!("in namespace {}", quote(ns)),
        (false, true) => format!("in namespace {} on {host}", quote(ns)),
    };
    match reason {
        KEYS_NO_TERMINAL => format!("no terminal {} {place}", quote(terminal)),
        KEYS_INPUT_FULL => format!(
            "terminal {} {place} didn't take the text: the program in it hasn't read its earlier input, and termd's input buffer for it is full",
            quote(terminal)
        ),
        other => format!(
            "terminal {} {place} wasn't typed into ({})",
            quote(terminal),
            quote(other)
        ),
    }
}

/// What to say when no bus answered keys for host.
fn not_served_words(host: &str) -> String {
    format!(
        "{host} types into terminals for other hosts unless its bus's --remote-ops leaves keys out: on {host}, agent bus status shows the list, and agent bus restart --remote-ops <that list>,keys adds it (or {host} is down, not linked, or runs an agent older than this one)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(words: &[&str]) -> anyhow::Result<()> {
        let cmd = super::super::root::command("keys");
        let rest: Vec<String> = words.iter().map(|s| s.to_string()).collect();
        let m = super::super::root::parse_flags(&cmd, &rest)?;
        let a = Args::from_arg_matches(&m)?;
        let positional = a.args.clone();
        check_flags(&a, &positional)
    }

    fn err(words: &[&str]) -> String {
        format!("{:#}", flags(words).expect_err("an error"))
    }

    #[test]
    fn flag_rules() {
        // The session forms are as before.
        flags(&["my-session", "ls -la"]).unwrap();
        flags(&["my-session", "echo", "hi"]).unwrap();
        flags(&["builder@hub", "y", "--no-enter"]).unwrap();
        assert_eq!(
            err(&["my-session"]),
            "requires at least 2 arg(s), only received 1"
        );

        // --terminal takes the text alone.
        flags(&["--terminal", "agent-helper", "y"]).unwrap();
        flags(&[
            "--terminal",
            "t1",
            "--ns",
            "wall",
            "--host",
            "hub",
            "--json",
            "make test",
        ])
        .unwrap();
        flags(&["--terminal", "t1", ""]).unwrap(); // just Enter
        let e = err(&["--terminal", "t1", "my-session", "hi"]);
        assert!(
            e.starts_with(
                "--terminal names the terminal, so the text is the only argument (got 2)"
            ),
            "a positional session with --terminal: {e}"
        );
        let e = err(&["--terminal", "t1"]);
        assert!(e.starts_with("--terminal needs the text to type"), "{e}");
        assert_eq!(
            err(&["--terminal", "t1", "", "--no-enter"]),
            "nothing to type: the text is empty and --no-enter skips the Enter"
        );
        let e = err(&["--terminal", "bad id", "hi"]);
        assert!(e.contains("terminal id"), "{e}");
        let e = err(&["--terminal", "t1", "--ns", "bad ns", "hi"]);
        assert!(e.contains("namespace"), "{e}");

        // --ns, --host and --json go with --terminal only.
        for flag in [&["--ns", "wall"][..], &["--host", "hub"], &["--json"]] {
            let mut words = vec!["my-session", "hi"];
            words.extend_from_slice(flag);
            let e = err(&words);
            assert!(
                e.starts_with(&format!("{} goes with --terminal", flag[0])),
                "{flag:?} without --terminal: {e}"
            );
        }
    }
}
