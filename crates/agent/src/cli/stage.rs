//! `agent stage`: open a new terminal on a display and type a command into it,
//! for a person to run or (`--run`) run now (`crates/agent-termd/src/stage.rs`,
//! `OP_STAGE`).

use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use agent_base::config::{validate_stage_text, validate_termd_name};
use agent_base::gostd::filepath;
use agent_base::gostd::strconv::quote;
use agent_bus::{
    AgentRef, Context, STAGE_CLOSE, STAGE_ERROR, STAGE_LIST, STAGE_STAGE, STAGE_UNANSWERED,
    StageRequest, StageResponse, StagedTerminalInfo,
};
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::logs::{abs_path, go_json};
use super::remote::{call_remote, canonical_host, is_remote_host};
use super::root::Ctx;

pub const DOC: Doc = Doc {
    use_line: "stage <text> [--run] | --list | --close <id>",
    short: "Open a terminal and type a command there (Enter with --run)",
    long: r#"Stage opens a new terminal in namespace --ns (default: "default", starting
its daemon if needed), types a command, and prints the screen. Stage shows
every namespace, so the terminal is there to watch or pick up later. It never
types into an existing terminal: "agent keys --terminal" does that.

Without --run, the command waits at the prompt for a person to press Enter: a
command refused by a permission check must be staged this way. With --run,
Enter is pressed once the typed command shows on screen; stage doesn't wait
for the command, and if the text never shows it exits non-zero, not run.
Heavy jobs belong in "agent run" (a memory-limited scope).

The command is one line of at most 4096 characters: no control, bidi or
zero-width characters (a person approves what they see). New terminals start
clean (a login shell in the desktop session's environment, in ~ unless --cwd),
named stage-1, stage-2, ... or --id (an id that exists is refused), and marked
RMUXAI_STAGED=1. --list shows those, by namespace; --close closes one and
never a terminal stage didn't open. --host runs it on another host over the
bus (op "stage"); --run there also needs keys in that host's --remote-ops."#,
    example: r#"  agent stage "make install" --host laptop-2
  agent stage --run "npm run dev" --id dev --cwd ~/src/app
  agent stage --list --host laptop-2
  agent stage --close dev"#,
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
        help = "Id for the new terminal (default: stage-1, stage-2, ...)"
    )]
    pub id: String,
    #[arg(long = "json", help = "Print the reply as JSON")]
    pub json: bool,
    #[arg(
        long = "run",
        help = "Press Enter once the typed command shows (default: leave it for a person)"
    )]
    pub run: bool,
    #[arg(
        long = "list",
        help = "List the terminals agent stage opened, by namespace"
    )]
    pub list: bool,
    #[arg(
        long = "ns",
        value_name = "string",
        default_value = "",
        help = "Namespace to open the terminal in (default: default; all on --list/--close)"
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
            (flags.run, "--run"),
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
            (flags.run, "--run"),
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

    let me = ctx.caller_agent();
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
        run: args.run,
        cwd,
        from,
    };

    let res = if remote {
        call_remote(ctx, &host, |c| c.stage(&Context::background(), &host, &req))
            .map_err(|e| wrap_remote_err(&host, e))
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

    let err = match (err, &resp.staged) {
        (None, Some(s)) if args.run && !s.ran => Some(anyhow::anyhow!(
            "not run: Enter wasn't pressed in terminal {} in namespace {} on {} (the typed command didn't show on screen, or that host predates agent stage --run); it waits there for a person, and agent stage --close {} closes it",
            quote(&s.id),
            quote(&s.ns),
            resp.host,
            s.id
        )),
        (err, _) => err,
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

    let err = match err {
        Some(e) if resp.staged.is_none() => return Err(e),
        other => other,
    };
    match action {
        STAGE_LIST => print_list(ctx, &resp)?,
        STAGE_CLOSE => print_closed(ctx, &resp, remote)?,
        _ => print_staged(ctx, &resp, remote, args.run)?,
    }
    err.map_or(Ok(()), Err)
}

fn wrap_remote_err(host: &str, err: anyhow::Error) -> (&'static str, anyhow::Error) {
    if super::remote::is_no_responders(&err) {
        let note = format!(
            "{host} didn't answer stage (is {host}'s bus running and linked, and does its --remote-ops allow stage?)"
        );
        (STAGE_UNANSWERED, err.context(note))
    } else {
        (STAGE_ERROR, err)
    }
}

fn print_staged(ctx: &Ctx, resp: &StageResponse, remote: bool, run: bool) -> anyhow::Result<()> {
    let Some(s) = &resp.staged else {
        return Ok(());
    };
    let on_host = if remote {
        format!(" on {}", resp.host)
    } else {
        String::new()
    };
    let (done, after) = match (run, s.ran) {
        (_, true) => ("Ran", "Enter pressed, not waited for"),
        (true, false) => ("Typed", "not run, waiting for Enter"),
        (false, false) => ("Staged", "waiting for Enter"),
    };
    let mut out = format!(
        "{done} in terminal {} in namespace {}{on_host} ({after}):\n",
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
    if resp.terminals.is_empty() {
        return ctx.write_out(&format!("No staged terminals on {}.\n", resp.host));
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    let width = |f: fn(&StagedTerminalInfo) -> usize, min: usize, max: usize| {
        resp.terminals.iter().map(f).max().unwrap_or(0).clamp(min, max)
    };
    let id_w = width(|t| t.id.len(), "ID".len(), 64);
    let cwd_w = width(|t| t.cwd.len(), "CWD".len(), 36);
    let by_w = width(|t| t.by.len().max(1), "BY".len(), 24);
    let mut out = format!("Staged terminals on {}, by namespace:\n", resp.host);
    let mut ns = "";
    for t in &resp.terminals {
        if t.ns != ns {
            ns = &t.ns;
            let _ = writeln!(out, "{ns}");
            let _ = writeln!(
                out,
                "  {:<id_w$}  {:<cwd_w$}  {:<by_w$}  {:>5}  TITLE",
                "ID", "CWD", "BY", "AGE"
            );
        }
        let by = if t.by.is_empty() { "-" } else { t.by.as_str() };
        let title = if t.title.is_empty() { "-" } else { t.title.as_str() };
        let age = format_age_ms(now_ms, t.created_at);
        let _ = writeln!(
            out,
            "  {:<id_w$}  {:<cwd_w$}  {by:<by_w$}  {age:>5}  {title}",
            t.id, t.cwd
        );
    }
    ctx.write_out(&out)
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
            "rs-stage",
            "--id",
            "release",
            "--cwd",
            "~/dev/rmuxai",
            "--json",
        ])
        .unwrap();
        flags(&["--list"]).unwrap();
        flags(&["--list", "--host", "laptop-2", "--ns", "rs-stage", "--json"]).unwrap();
        flags(&["--close", "stage-1"]).unwrap();
        flags(&["--close", "stage-1", "--host", "laptop-2", "--ns", "rs-stage"]).unwrap();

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
        assert!(err(&["--list", "--run"]).contains("not --list"));
        assert!(err(&["--close", "stage-1", "--run"]).contains("not --close"));
        assert!(err(&["--close", "stage-1", "cmd"]).contains("no positional"));
        assert!(err(&["--close", "stage-1", "--cwd", "/tmp"]).contains("not --close"));
        assert!(err(&["cmd", "--host", "bad/host"]).contains("host name"));
        assert!(err(&["cmd", "--ns", "bad ns"]).contains("termd namespace"));
        assert!(err(&["cmd", "--id", "bad id"]).contains("terminal id"));
    }

    #[test]
    fn cli_stage_list_and_close_over_bus() {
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

        // `--id stage-1` names a new terminal only: the existing one is refused, not typed into.
        let (_, res) = env.run(&[
            "stage",
            "echo next",
            "--ns",
            "default",
            "--id",
            "stage-1",
            "--host",
            "h1",
        ]);
        let err = format!("{:#}", res.unwrap_err());
        assert!(err.contains("already exists"), "{err}");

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
