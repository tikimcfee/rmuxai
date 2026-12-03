//! `agent stage`: open or reuse a display terminal and stage a command for a
//! person to press Enter (`crates/agent-termd/src/stage.rs`, `OP_STAGE`).

use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use agent_base::config::{validate_stage_text, validate_termd_name};
use agent_base::gostd::filepath;
use agent_base::gostd::strconv::quote;
use agent_bus::{
    AgentRef, Context, STAGE_CLOSE, STAGE_ERROR, STAGE_LIST, STAGE_STAGE, STAGE_UNANSWERED,
    StageDisplay, StageRequest, StageResponse, StagedInfo,
};
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::logs::{abs_path, go_json};
use super::output::plural;
use super::remote::{call_remote, canonical_host, is_remote_host};
use super::root::Ctx;

pub const DOC: Doc = Doc {
    use_line: "stage <text> | --list | --close <id>",
    short: "Open a display terminal and stage a command for a person (no Enter)",
    long: r#"Stage opens (or reuses) a terminal on a display namespace, types a command
without pressing Enter, and prints what the screen shows so a person only
presses Enter to run it.

Staging never presses Enter (there is no --enter flag; "agent keys --terminal"
types with Enter for bots). The command is one quoted single-line argument of
at most 4096 characters with no control characters: join multi-step commands
with && or ;. Characters that would show something other than what runs (bidi
controls, zero-width characters, line separators) are refused too: the person
approves what they see.

When --ns is omitted, stage discovers the host's display namespaces and picks
the one a person sees now:
  - a wall namespace (any namespace with a live wall-<ns>.sock control socket
    or a glyph3d-wall / glyph3d-native / glyph3d-cli subscriber, or "wall");
  - else "default" when a viewer (such as "g3d attach") is attached to it;
  - or the display_namespace configured in app settings / $RMUXAI_DISPLAY_NS.
If no display is active right now, stage refuses (no_display) rather than
starting an unseen daemon; pass --ns default (then "g3d attach <id>") or
--host <peer>. Non-display, non-agent namespaces (such as wall-host) are
refused.

New terminals start cleanly (g3d new --clean: a login shell in the desktop
session's environment, never the bus's, in the user's home directory unless
--cwd is given) under stage-1, stage-2, ... or --id <id>, marked with
RMUXAI_STAGED=1. Reusing --id works only on a terminal stage created: when its
foreground is its own shell and not on the alternate screen, any prior draft on
the prompt line is cleared with Ctrl-U first (otherwise refused as busy).

--list shows the host's display namespaces (marking the active one with *) and
any staged terminals. --close <id> closes a staged terminal, refusing any
terminal stage didn't create. --host <host> runs on another host over the bus
(op "stage", served to linked peers by default; --remote-ops narrows it)."#,
    example: r#"  agent stage "make install" --host laptop-2
  agent stage "git push origin main" --id release --cwd ~/dev/rmuxai
  agent stage --list --host laptop-2
  agent stage --close stage-1 --host laptop-2"#,
    args: ArgRule::Custom(stage_args),
    exclusive: &[&["list", "close"]],
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent stage`.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct Args {
    #[arg(
        long = "close",
        value_name = "string",
        default_value = "",
        help = "Close a terminal created by agent stage"
    )]
    pub close: String,
    #[arg(
        long = "cwd",
        value_name = "string",
        default_value = "",
        help = "Working directory when opening a new terminal (default: ~ on target host)"
    )]
    pub cwd: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Host to stage, list, or close on (default: this host)"
    )]
    pub host: String,
    #[arg(
        long = "id",
        value_name = "string",
        default_value = "",
        help = "Terminal id to open or reuse (default: stage-1, stage-2, ...)"
    )]
    pub id: String,
    #[arg(long = "json", help = "Print the reply as JSON")]
    pub json: bool,
    #[arg(
        long = "list",
        help = "List display namespaces and staged terminals"
    )]
    pub list: bool,
    #[arg(
        long = "ns",
        value_name = "string",
        default_value = "",
        help = "Target termd namespace (default: active display on stage; all on --list/--close)"
    )]
    pub ns: String,
    /// Positional command text, checked by `stage_args`.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

fn stage_args(_cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let flags = Args::from_arg_matches(m)?;
    check_flags(&flags, args)
}

fn check_flags(flags: &Args, args: &[String]) -> anyhow::Result<()> {
    if !flags.host.is_empty() {
        agent_bus::validate_host(&flags.host)?;
    }
    if !flags.ns.is_empty() {
        validate_termd_name("termd namespace", &flags.ns)?;
    }

    if flags.list {
        for (set, flag) in [
            (!flags.id.is_empty(), "--id"),
            (!flags.cwd.is_empty(), "--cwd"),
        ] {
            if set {
                anyhow::bail!("{flag} goes with staging a command, not --list");
            }
        }
        if !args.is_empty() {
            anyhow::bail!("--list takes no positional arguments (got {})", args.len());
        }
        return Ok(());
    }

    if !flags.close.is_empty() {
        validate_termd_name("terminal id", &flags.close)?;
        for (set, flag) in [
            (!flags.id.is_empty(), "--id"),
            (!flags.cwd.is_empty(), "--cwd"),
        ] {
            if set {
                anyhow::bail!(
                    "{flag} goes with staging a command, not --close (--close <id> already names the terminal)"
                );
            }
        }
        if !args.is_empty() {
            anyhow::bail!("--close takes no positional arguments (got {})", args.len());
        }
        return Ok(());
    }

    if !flags.id.is_empty() {
        validate_termd_name("terminal id", &flags.id)?;
    }
    match args.len() {
        0 => anyhow::bail!("give a command to stage, --list, or --close <id>"),
        1 => validate_stage_text(&args[0]),
        n => anyhow::bail!(
            "stage takes the command as one quoted argument (got {n}): agent stage \"<command>\""
        ),
    }
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let this_host = ctx.cfg().host.clone();
    let (host, remote) = if args.host.is_empty() {
        (this_host.clone(), false)
    } else {
        let h = canonical_host(ctx, &args.host);
        let r = is_remote_host(ctx, &h);
        (h, r)
    };

    let action = if args.list {
        STAGE_LIST
    } else if !args.close.is_empty() {
        STAGE_CLOSE
    } else {
        STAGE_STAGE
    };

    let cwd = if args.cwd.is_empty() {
        String::new()
    } else if args.cwd == "~" || args.cwd.starts_with("~/") {
        args.cwd.clone()
    } else if remote {
        if !filepath::is_abs(&args.cwd) {
            anyhow::bail!(
                "--cwd on another host must be an absolute path or start with ~ (got {})",
                quote(&args.cwd)
            );
        }
        args.cwd.clone()
    } else {
        abs_path(&args.cwd)
    };

    let me = ctx.non_interactive_caller_agent();
    let from = if remote && !me.is_empty() {
        AgentRef {
            name: me.clone(),
            host: this_host.clone(),
        }
        .to_string()
    } else {
        String::new()
    };
    let local_by = if me.is_empty() {
        format!("user@{this_host}")
    } else {
        format!("{me}@{this_host}")
    };

    let req = StageRequest {
        action: action.to_string(),
        ns: args.ns.clone(),
        id: if action == STAGE_CLOSE {
            args.close.clone()
        } else {
            args.id.clone()
        },
        text: if action == STAGE_STAGE {
            args.args[0].clone()
        } else {
            String::new()
        },
        cwd,
        from,
    };

    let res = if remote {
        let answers_list = std::cell::Cell::new(false);
        call_remote(ctx, &host, |c| {
            let bg = Context::background();
            c.stage(&bg, &host, &req).inspect_err(|e| {
                if agent_bus::is_unanswered(e) {
                    answers_list.set(c.list_host(&bg, &host).is_ok());
                }
            })
        })
        .map_err(|e| wrap_remote_err(&host, answers_list.get(), e))
    } else {
        ctx.service()
            .and_then(|s| s.stage_local(&req, &local_by))
            .map_err(|e| ("error", e))
    };

    let (mut resp, err) = match res {
        Ok(resp) if resp.reason.is_empty() => (resp, None),
        Ok(resp) => {
            let msg = if resp.error.is_empty() {
                format!("stage refused ({})", quote(&resp.reason))
            } else {
                resp.error.clone()
            };
            (resp, Some(anyhow::anyhow!(msg)))
        }
        Err((reason, e)) => {
            let resp = StageResponse {
                host: host.clone(),
                reason: reason.to_string(),
                error: format!("{e:#}"),
                ..Default::default()
            };
            (resp, Some(e))
        }
    };

    if args.json {
        if let Some(e) = &err
            && resp.error.is_empty()
        {
            resp.error = format!("{e:#}");
        }
        ctx.write_out(&format!("{}\n", go_json(&resp)?))?;
        return match err {
            Some(e) => Err(e),
            None => Ok(()),
        };
    }

    if let Some(e) = err {
        return Err(e);
    }

    match action {
        STAGE_LIST => print_list(ctx, &resp),
        STAGE_CLOSE => print_closed(ctx, &resp, remote),
        _ => print_staged(ctx, &resp, remote),
    }
}

fn wrap_remote_err(
    host: &str,
    answers_list: bool,
    err: anyhow::Error,
) -> (&'static str, anyhow::Error) {
    if super::remote::is_no_responders(&err) {
        let note = if answers_list {
            format!(
                "{host} didn't answer stage: its bus's --remote-ops leaves stage out (check `agent bus status` on {host}), or {host} runs an older agent build without stage"
            )
        } else {
            format!(
                "{host} didn't answer stage (is {host}'s bus running and linked, and does its --remote-ops allow stage?)"
            )
        };
        (STAGE_UNANSWERED, err.context(note))
    } else {
        (STAGE_ERROR, err)
    }
}

fn print_staged(ctx: &Ctx, resp: &StageResponse, remote: bool) -> anyhow::Result<()> {
    let Some(s) = &resp.staged else {
        return Ok(());
    };
    if !s.cwd_mismatch.is_empty() {
        ctx.hint(format!(
            "terminal {} is already in {} (--cwd {} only applies when opening a new terminal)",
            quote(&s.id),
            s.cwd,
            quote(&s.cwd_mismatch)
        ));
    }
    let on_host = if remote {
        format!(" on {}", resp.host)
    } else {
        String::new()
    };
    let note = staged_paren_note(s);
    let mut out = format!(
        "Staged in terminal {} in namespace {}{on_host} ({note}):\n",
        quote(&s.id),
        quote(&s.ns)
    );
    if s.screen.is_empty() {
        let _ = writeln!(out, "  (screen is blank)");
    } else {
        for line in s.screen.lines() {
            let _ = writeln!(out, "  {line}");
        }
    }
    ctx.write_out(&out)
}

fn staged_paren_note(s: &StagedInfo) -> String {
    let mut parts = Vec::new();
    let disp = match (s.kind.as_str(), s.active) {
        ("wall", true) => "wall, viewed now",
        ("wall", false) => "wall, not viewed now",
        ("desktop", true) => "desktop, viewed now",
        ("desktop", false) => "desktop, not viewed now",
        ("agents", true) => "agents namespace, viewed now",
        ("agents", false) => "agents namespace",
        (_, true) => "viewed now",
        (_, false) => "not viewed now",
    };
    parts.push(disp.to_string());
    if !s.created {
        if s.replaced {
            parts.push("reused, replaced previous draft".to_string());
        } else {
            parts.push("reused".to_string());
        }
    }
    format!("{}; waiting for Enter", parts.join(", "))
}

fn print_closed(ctx: &Ctx, resp: &StageResponse, remote: bool) -> anyhow::Result<()> {
    let Some(s) = &resp.staged else {
        return Ok(());
    };
    let on_host = if remote {
        format!(" on {}", resp.host)
    } else {
        String::new()
    };
    ctx.write_out(&format!(
        "Closed staged terminal {} in namespace {}{on_host}.\n",
        quote(&s.id),
        quote(&s.ns)
    ))
}

fn print_list(ctx: &Ctx, resp: &StageResponse) -> anyhow::Result<()> {
    let mut out = format!("Displays on {}:\n", resp.host);
    if resp.displays.is_empty() {
        out.push_str("  (none)\n");
    } else {
        let ns_w = resp
            .displays
            .iter()
            .map(|d| d.ns.len())
            .max()
            .unwrap_or(7)
            .max(7);
        for d in &resp.displays {
            let mark = if !resp.active_ns.is_empty() && d.ns == resp.active_ns {
                '*'
            } else {
                ' '
            };
            let detail = display_detail(d);
            let _ = writeln!(out, "{mark} {:<ns_w$}  {} ({detail})", d.ns, d.kind);
        }
    }

    out.push('\n');
    if resp.terminals.is_empty() {
        let _ = writeln!(out, "No staged terminals on {}.", resp.host);
        return ctx.write_out(&out);
    }

    let _ = writeln!(out, "Staged terminals on {}:", resp.host);
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    let ns_w = resp
        .terminals
        .iter()
        .map(|t| t.ns.len())
        .max()
        .unwrap_or(9)
        .max("NAMESPACE".len());
    let id_w = resp
        .terminals
        .iter()
        .map(|t| t.id.len())
        .max()
        .unwrap_or(2)
        .max("ID".len());
    let cwd_w = resp
        .terminals
        .iter()
        .map(|t| t.cwd.len())
        .max()
        .unwrap_or(3)
        .clamp("CWD".len(), 36);
    let by_w = resp
        .terminals
        .iter()
        .map(|t| if t.by.is_empty() { 1 } else { t.by.len() })
        .max()
        .unwrap_or(2)
        .clamp("BY".len(), 24);

    let _ = writeln!(
        out,
        "  {:<ns_w$}  {:<id_w$}  {:<cwd_w$}  {:<by_w$}  {:>5}  TITLE",
        "NAMESPACE", "ID", "CWD", "BY", "AGE"
    );
    for t in &resp.terminals {
        let age = format_age_ms(now_ms, t.created_at);
        let by = if t.by.is_empty() { "-" } else { t.by.as_str() };
        let title = if t.title.is_empty() { "-" } else { t.title.as_str() };
        let _ = writeln!(
            out,
            "  {:<ns_w$}  {:<id_w$}  {:<cwd_w$}  {:<by_w$}  {:>5}  {title}",
            t.ns, t.id, t.cwd, by, age
        );
    }
    ctx.write_out(&out)
}

fn display_detail(d: &StageDisplay) -> String {
    if !d.running && !d.active {
        return "not running".to_string();
    }
    let mut parts = Vec::new();
    if !d.viewer.is_empty() {
        parts.push(d.viewer.clone());
    }
    parts.push(if d.active {
        "viewed now".to_string()
    } else {
        "not viewed now".to_string()
    });
    parts.push(plural(d.terminals as usize, "terminal"));
    if d.staged > 0 {
        parts.push(format!("{} staged", d.staged));
    }
    parts.join(", ")
}

fn format_age_ms(now_ms: i64, created_ms: i64) -> String {
    if created_ms <= 0 || now_ms <= created_ms {
        return "0s".to_string();
    }
    let secs = (now_ms - created_ms) / 1000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86400)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::testenv::TestEnv;

    fn flags(words: &[&str]) -> anyhow::Result<()> {
        let cmd = super::super::root::command("stage");
        let rest: Vec<String> = words.iter().map(|s| s.to_string()).collect();
        let m = super::super::root::parse_flags(&cmd, &rest)?;
        let a = Args::from_arg_matches(&m)?;
        let positional = a.args.clone();
        check_flags(&a, &positional)
    }

    fn err(words: &[&str]) -> String {
        format!("{:#}", flags(words).expect_err("expected error"))
    }

    #[test]
    fn flag_validation_rules() {
        flags(&["make install"]).unwrap();
        flags(&[
            "git push origin main",
            "--host",
            "laptop-2",
            "--ns",
            "rs-wall",
            "--id",
            "release",
            "--cwd",
            "~/dev/rmuxai",
            "--json",
        ])
        .unwrap();
        flags(&["--list"]).unwrap();
        flags(&["--list", "--host", "laptop-2", "--ns", "rs-wall", "--json"]).unwrap();
        flags(&["--close", "stage-1"]).unwrap();
        flags(&["--close", "stage-1", "--host", "laptop-2", "--ns", "rs-wall"]).unwrap();

        assert!(err(&[]).contains("give a command to stage"));
        assert!(err(&["echo", "two"]).contains("one quoted argument"));
        assert!(err(&[""]).contains("empty"));
        assert!(err(&["ls\n"]).contains("single line"));
        assert!(err(&["ls\t-la"]).contains("tab"));
        assert!(err(&["ls \x03"]).contains("control characters"));
        let over = "x".repeat(agent_base::config::MAX_STAGE_TEXT_CHARS + 1);
        assert!(err(&[&over]).contains("4096-character limit"));

        assert!(err(&["--list", "cmd"]).contains("no positional"));
        assert!(err(&["--list", "--id", "x"]).contains("not --list"));
        assert!(err(&["--close", "stage-1", "cmd"]).contains("no positional"));
        assert!(err(&["--close", "stage-1", "--cwd", "/tmp"]).contains("not --close"));
        assert!(err(&["cmd", "--host", "bad/host"]).contains("host name"));
        assert!(err(&["cmd", "--ns", "bad ns"]).contains("termd namespace"));
        assert!(err(&["cmd", "--id", "bad id"]).contains("terminal id"));
    }

    #[test]
    fn cli_stage_list_reuse_and_close_over_bus() {
        crate::require_termd!();
        let mut env = TestEnv::with_termd();
        let narrow: Vec<&str> = agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .copied()
            .filter(|&op| op != agent_bus::OP_STAGE)
            .collect();
        crate::require_bus!(env.serve_as_h1());

        // Stage into `--ns default` over the bus (`--host h1`).
        let (out, res) = env.run(&[
            "stage",
            "echo bus-$((20+22))",
            "--ns",
            "default",
            "--host",
            "h1",
        ]);
        res.unwrap();
        assert!(
            out.contains("Staged in terminal \"stage-1\" in namespace \"default\" on h1")
                && out.contains("waiting for Enter")
                && out.contains("echo bus-$((20+22))")
                && !out.contains("bus-42"),
            "out:\n{out}"
        );

        // Reuse `--id stage-1`: replaces the prior draft with Ctrl-U and says so.
        let (out, res) = env.run(&[
            "stage",
            "echo next-$((10+5))",
            "--ns",
            "default",
            "--id",
            "stage-1",
            "--host",
            "h1",
        ]);
        res.unwrap();
        assert!(
            out.contains("reused, replaced previous draft; waiting for Enter")
                && out.contains("echo next-$((10+5))")
                && !out.contains("bus-$((20+22))"),
            "out:\n{out}"
        );

        // `--list --json` reports the staged terminal and displays.
        let (out, res) = env.run(&["stage", "--list", "--host", "h1", "--json"]);
        res.unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["host"], "h1");
        assert_eq!(v["terminals"][0]["id"], "stage-1");
        assert_eq!(v["terminals"][0]["ns"], "default");
        // A person staged it: the host is the one the bus verified, this env's.
        assert_eq!(v["terminals"][0]["by"], "person@local");

        // `--close` removes the staged terminal.
        let (out, res) = env.run(&["stage", "--close", "stage-1", "--host", "h1"]);
        res.unwrap();
        assert_eq!(
            out,
            "Closed staged terminal \"stage-1\" in namespace \"default\" on h1.\n"
        );

        // When a peer narrows `stage` out of `--remote-ops`, `--json` says `unanswered`.
        let mut env2 = TestEnv::with_termd();
        crate::require_bus!(env2.serve_as("h2", &narrow));
        let (out, res) = env2.run(&[
            "stage",
            "echo nope",
            "--ns",
            "default",
            "--host",
            "h2",
            "--json",
        ]);
        assert!(res.is_err());
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["reason"], "unanswered", "{out}");
    }
}
