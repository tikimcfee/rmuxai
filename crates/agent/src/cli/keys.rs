//! `agent keys` (Go: internal/cli/keys.go).
use agent_base::gostd::strconv::quote;
use agent_base::util;
use agent_bus::{KEYS_ERROR, KEYS_INPUT_FULL, KEYS_NO_TERMINAL, KEYS_UNANSWERED, KeysResponse};
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::logs::go_json;
use super::remote::{call_remote, canonical_host, is_no_responders, is_remote_host, parse_target};
use super::root::Ctx;

// `agent keys`

pub const DOC: Doc = Doc {
    use_line: "keys <session | name@host> <text> | <session | name@host> --key <chord> | --terminal <id> [--ns <ns>] [--host <host>] <text>",
    short: "Type text or press a g3d key chord in a session",
    long: r#"Keys types text into a g3d-termd session, then presses Enter (--no-enter
skips it). The text is typed literally: key names like "Escape" are typed as
words. Pass --key <chord> to press a g3d key chord directly (Enter, Escape,
ctrl+c, shift+enter, alt+left, Tab, Up, Down, F5 — parsed by g3d's own chord
parser). For local sessions, `g3d --ns agents send` and `g3d --ns agents key`
talk to termd directly without going through rmuxai.

This is a low-level command for driving arbitrary sessions, and takes a
session name (agent "helper"'s session is "agent-helper"). It does no dialog
checks: to message an agent, use "agent send".

name@host addresses a managed agent instead of a session, on any host
(including this one). Buses serve keys to linked hosts by default unless
narrowed with --remote-ops.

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
  agent keys builder@hub --key Escape
  agent keys --terminal agent-helper "y"
  agent keys --terminal shell-1 --ns wall --host hub "make test" --json"#,
    args: ArgRule::Custom(keys_args),
    hidden: true,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent keys`.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct Args {
    #[arg(
        long = "key",
        value_name = "string",
        help = "Press a single g3d key chord (e.g. Escape, Enter, ctrl+c, shift+enter) instead of typing text"
    )]
    pub key: Option<String>,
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
    if let Some(chord) = &flags.key {
        if flags.terminal.is_some() {
            anyhow::bail!("--key cannot be combined with --terminal");
        }
        if flags.no_enter {
            anyhow::bail!("--no-enter goes with typed text, not --key");
        }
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
        if n != 1 {
            anyhow::bail!(
                "--key takes only the target session or name@host (got {n}): agent keys <target> --key <chord>"
            );
        }
        if agent_termd::parse_special_key(chord).is_none() {
            anyhow::bail!(
                "invalid g3d key chord {}: use chords like Enter, Escape, ctrl+c, shift+enter, alt+left, Tab, Up, Down",
                quote(chord)
            );
        }
        return Ok(());
    }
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
    if let Some(chord) = &args.key {
        return press_key(ctx, &args.args[0], chord);
    }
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

/// Presses one g3d key chord on a local session or remote/local `name@host`.
fn press_key(ctx: &Ctx, target: &str, chord: &str) -> anyhow::Result<()> {
    if target.contains('@') {
        let (r, remote) = parse_target(ctx, target)?;
        if remote {
            call_remote(ctx, &r.host, |c| {
                c.keys(&agent_bus::Context::background(), &r, "", chord)
            })?;
        } else {
            ctx.service()?.keys(&r.name, "", chord)?;
        }
        return ctx.write_out(&format!("Pressed {chord} in agent {target}.\n"));
    }
    check_session(ctx, target)?;
    let termd = agent_termd::ops_as(ctx.termd()?, "rmuxai-auto/keys");
    termd.send_special_key(target, chord)?;
    ctx.write_out(&format!("Pressed {chord} in session {target}.\n"))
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
        "{host} types into terminals for other hosts unless its bus's --remote-ops leaves keys out: on {host}, agent bus status shows the list, and agent bus restart --remote-ops <that list>,keys adds it (or {host} is down or not linked)"
    )
}

/// Fails, saying what to use instead, if there is no session named name.
fn check_session(ctx: &Ctx, name: &str) -> anyhow::Result<()> {
    let termd = ctx.termd()?;
    match termd.session_exists(name) {
        Err(_) | Ok(true) => return Ok(()),
        Ok(false) => {}
    }
    if let Ok(Some(a)) = ctx.store().and_then(|s| s.get_agent(name)) {
        anyhow::bail!(
            "no session {}, but there is an agent {}: this command takes session names, and its session is {}",
            quote(name),
            a.name,
            a.session_name
        );
    }
    let names: Vec<String> = termd
        .list_sessions()
        .map(|ss| ss.into_iter().map(|s| s.name).collect())
        .unwrap_or_default();
    let similar = util::similar(name, &names);
    if !similar.is_empty() {
        anyhow::bail!(
            "no session {}; did you mean {}?",
            quote(name),
            util::or_list(&similar, None)
        );
    }
    anyhow::bail!("no session {}", quote(name))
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

        // --key presses a single g3d chord on a session or name@host.
        flags(&["my-session", "--key", "Escape"]).unwrap();
        flags(&["builder@hub", "--key", "ctrl+c"]).unwrap();
        assert!(err(&["my-session", "--key", "not-a-key"]).contains("invalid g3d key chord"));
        assert!(err(&["my-session", "extra", "--key", "Enter"]).contains("--key takes only"));
        assert!(err(&["my-session", "--key", "Enter", "--no-enter"]).contains("--no-enter"));
        assert!(err(&["--terminal", "t1", "--key", "Enter"]).contains("--key cannot be combined"));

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

    fn screen_shows(env: &crate::cli::testenv::TestEnv, session: &str, want: &str) -> String {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let screen = env
                .ctx
                .termd()
                .unwrap()
                .capture(session, 50)
                .unwrap_or_default();
            if screen.contains(want) || std::time::Instant::now() > deadline {
                return screen;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    #[test]
    fn keys_terminal_types_by_id_or_says_why_not() {
        let mut env = crate::cli::testenv::TestEnv::with_termd();
        env.ctx
            .termd()
            .unwrap()
            .create_session("term-a", &std::collections::HashMap::new())
            .unwrap();

        let (out, res) = env.run(&["keys", "--terminal", "term-a", "echo t-$((6*7))"]);
        res.unwrap();
        assert_eq!(out, "Typed into terminal \"term-a\" and pressed Enter.\n");
        let screen = screen_shows(&env, "term-a", "t-42");
        assert!(screen.contains("t-42"), "screen:\n{screen}");

        let (out, res) = env.run(&[
            "keys",
            "--terminal",
            "term-a",
            "echo s-$((2+3))",
            "--no-enter",
            "--json",
        ]);
        res.unwrap();
        assert_eq!(out, "{\"typed\":true}\n");
        let screen = screen_shows(&env, "term-a", "echo s-$((2+3))");
        assert!(!screen.contains("s-5"), "ran without Enter:\n{screen}");
        let (out, res) = env.run(&["keys", "--terminal", "term-a", ""]);
        res.unwrap();
        assert_eq!(out, "Typed into terminal \"term-a\" and pressed Enter.\n");
        let screen = screen_shows(&env, "term-a", "s-5");
        assert!(screen.contains("s-5"), "screen:\n{screen}");

        let (out, res) = env.run(&["keys", "--terminal", "ghost", "hi", "--json"]);
        assert_eq!(
            out,
            "{\"typed\":false,\"reason\":\"no_terminal\",\"error\":\"no terminal \\\"ghost\\\" in this host's agents namespace\"}\n"
        );
        assert_eq!(
            format!("{:#}", res.unwrap_err()),
            r#"no terminal "ghost" in this host's agents namespace"#
        );
        let (out, res) = env.run(&["keys", "--terminal", "ghost", "hi"]);
        assert_eq!(out, "");
        assert!(res.is_err());

        for ns in ["keys-other", "wall", "default"] {
            let (out, res) =
                env.run(&["keys", "--terminal", "term-a", "--ns", ns, "hi", "--json"]);
            let v: serde_json::Value = serde_json::from_str(&out).unwrap();
            assert_eq!(v["typed"], false, "{ns}: {out}");
            assert_eq!(v["reason"], "no_terminal", "{ns}: {out}");
            assert_eq!(
                format!("{:#}", res.unwrap_err()),
                format!(r#"no terminal "term-a" in namespace "{ns}""#)
            );
        }
    }

    #[test]
    fn keys_terminal_says_input_full() {
        let mut env = crate::cli::testenv::TestEnv::with_termd();
        env.ctx
            .termd()
            .unwrap()
            .create_session("full", &std::collections::HashMap::new())
            .unwrap();
        let (_, res) = env.run(&[
            "keys",
            "full",
            "stty raw -echo; echo ready-$((1+1)); exec sleep 600",
        ]);
        res.unwrap();
        let screen = screen_shows(&env, "full", "ready-2");
        assert!(screen.contains("ready-2"), "screen:\n{screen}");

        let text = "x".repeat(17 << 20);
        let (out, res) = env.run(&["keys", "--terminal", "full", &text, "--json"]);
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["typed"], false, "{out}");
        assert_eq!(v["reason"], "input_full", "{out}");
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.contains("didn't take the text") && err.contains("input buffer for it is full"),
            "{err}"
        );
    }

    #[test]
    fn keys_key_chord_executes_locally_and_over_bus() {
        crate::require_termd!();
        let mut env = crate::cli::testenv::TestEnv::setup_cli();
        crate::require_bus!(env.serve_as_h1());

        // Local session target: type without Enter, then submit with --key Enter.
        let (_, res) = env.run(&["keys", "rpc-cli-worker", "echo k-$((6*7))", "--no-enter"]);
        res.unwrap();
        let screen = screen_shows(&env, "rpc-cli-worker", "echo k-$((6*7))");
        assert!(!screen.contains("k-42"), "ran before Enter:\n{screen}");

        let (out, res) = env.run(&["keys", "rpc-cli-worker", "--key", "Enter"]);
        res.unwrap();
        assert_eq!(out, "Pressed Enter in session rpc-cli-worker.\n");
        let screen = screen_shows(&env, "rpc-cli-worker", "k-42");
        assert!(screen.contains("k-42"), "local --key Enter:\n{screen}");

        // Remote name@host target over OP_KEYS: type without Enter, then submit with --key Enter.
        let (_, res) = env.run(&["keys", "worker@h1", "echo r-$((7*7))", "--no-enter"]);
        res.unwrap();
        let screen = screen_shows(&env, "rpc-cli-worker", "echo r-$((7*7))");
        assert!(!screen.contains("r-49"), "ran before remote Enter:\n{screen}");

        let (out, res) = env.run(&["keys", "worker@h1", "--key", "Enter"]);
        res.unwrap();
        assert_eq!(out, "Pressed Enter in agent worker@h1.\n");
        let screen = screen_shows(&env, "rpc-cli-worker", "r-49");
        assert!(screen.contains("r-49"), "remote --key Enter:\n{screen}");
    }
}
