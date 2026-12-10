//! `agent attach` (Go: internal/cli/attach.go).
use agent_service::AGENT_STATUS_ENDED;
use agent_termd::{AttachMode, AttachPlan};
use anyhow::Context as _;

use super::attach_stream::attach_remote;
use super::command::{ArgRule, Def, Doc};
use super::exec::exec_into;
use super::exit::ExitError;
use super::remote::parse_target;
use super::root::Ctx;

/// Exit code when `agent attach` refuses to take a terminal owned by another
/// client (matches `g3d attach --take --if-vacant`).
pub const ATTACH_OWNED_EXIT_CODE: i32 = 4;

// `agent attach`

pub const DOC: Doc = Doc {
    use_line: "attach <name>[@host]",
    short: "Open an agent's session in this terminal",
    long: r#"Attach opens an existing agent's g3d-termd session in this terminal.

By default, attach takes a transient lease: "g3d attach --take --restore
--if-vacant" on g3d-termd 1.9, or "g3d attach --take --restore" on 1.8. You see
the screen and can type into it, and Ctrl-\ twice detaches while the agent keeps
running. On g3d-termd 1.9, detaching or disconnecting restores the terminal's
previous size and reinstates its prior owner immediately; on 1.8, only a clean
detach restores the previous size (and --if-vacant is not passed). Against a g3d
binary older than 1.9 (without --restore), attach falls back to durable
"g3d attach --take" and prints a note that the size and owner will not be
restored.

On g3d-termd 1.9, default attach checks whether another client already owns the
terminal before exec'ing g3d and exits 4 with who owns it plus a hint for
--force and --no-take (-q drops the hint). If vacant, it execs g3d with
--if-vacant so the check stays atomic; if another client takes ownership in the
brief window before g3d subscribes, g3d itself refuses with exit 4 and its owner
message (without the hint).

Flags (--no-take, --watch and --force are mutually exclusive):
  --force    Take a transient lease even if another client owns the terminal
             (omits --if-vacant; still restores size and prior owner on detach).
  --no-take  Run plain "g3d attach": view and type at the terminal's current
             size without resizing or taking ownership.
  --watch    Run "g3d watch": read-only view without typing or resizing
             (Ctrl-C or Ctrl-\ twice stops watching).

agent attach name@host opens an agent on another host over the bus byte stream
(<bus_dir>/stream.sock, requiring g3d-termd 1.10 / g3d --fd). It resolves the
agent's namespace and session through the bus, runs the same 1.9 owner pre-check
over the stream, and runs local g3d --fd N directly against the remote termd
with the same --force, --no-take and --watch flags (no SSH required). If the
remote termd upgrades or the bus link drops (g3d exit 75 after reaching Live,
or exit 76 on a failure before Live), attach redials automatically on events:
immediately when the link stays up, or on the next watch_links link-up event
when the link drops, using --if-vacant so it never steals ownership taken
meanwhile. Only consecutive before-Live failures (exit 76) count toward the
3-redial immediate bound, and any session that reached Live (exit 75) resets it
so long-lived attaches survive any number of remote termd upgrades (against an
older g3d without "g3d capabilities --json", attach falls back to capping
immediate redials at 3 between watch_links transitions). Ctrl-C stops waiting
while offline.

For a local agent, this process becomes g3d directly; for a remote agent, g3d
runs as a child in this terminal's foreground process group with signals
forwarded. Either way attach exits with g3d's exit code (or terminates by signal
on SIGINT, SIGTERM, SIGHUP or SIGQUIT after cleanup):
  0   detached cleanly, terminal exited, or namespace left (exiting)
  1   connection, daemon, bus, I/O or usage error (or 1.8 --restore resize failed)
  2   invalid g3d command-line arguments
  3   ownership demotion (another client took the terminal while attached)
  4   already owned (another client owns the terminal; use --force or --no-take)
  75  consecutive before-live immediate redial limit reached without a link
      transition (or per-link-epoch fallback limit on an older g3d)
  sig terminated by signal (SIGINT, SIGTERM, SIGHUP or SIGQUIT re-raised after
      cleanup so the calling shell sees signal death)

An agent whose session is gone (it ended: a reboot, say) has nothing to
attach to, and attach says so before running g3d; agent resume
<name> --attach (or name@host) starts a claude or agy agent again and
opens it.

agent spawn --attach and agent resume --attach stay durable ("g3d attach
--take", without --restore)."#,
    example: r#"  agent attach helper
  agent attach helper --no-take
  agent attach helper --watch
  agent attach helper --force
  agent attach helper@hub
  agent spawn helper --backend claude --attach"#,
    args: ArgRule::Exact(1),
    exclusive: &[&["no-take", "watch", "force"]],
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent attach`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "force",
        help = "Take a transient lease even if another client owns the terminal (still restores size and prior owner on detach)"
    )]
    pub force: bool,
    #[arg(
        long = "no-take",
        help = "Attach without taking size ownership (view and type at the terminal's current size)"
    )]
    pub no_take: bool,
    #[arg(
        long = "watch",
        help = "Watch the terminal read-only without typing or resizing"
    )]
    pub watch: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

impl Args {
    /// Attach mode selected by the CLI flags.
    pub fn mode(&self) -> AttachMode {
        if self.watch {
            AttachMode::Watch
        } else if self.no_take {
            AttachMode::NoTake
        } else {
            AttachMode::Transient { force: self.force }
        }
    }
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    if remote {
        return attach_remote(ctx, &r, args.mode());
    }
    let svc = ctx.service()?;
    let agent = svc.agent(&r.name)?;
    let ops = svc.ops_for(&agent)?;
    if let Ok(false) = ops.session_exists(&agent.session_name) {
        if let Some(hint) = ops.env_dir_without_daemon() {
            anyhow::bail!("{hint}");
        }
        let mut reason = String::new();
        if let Ok(info) = svc.status_info(&agent.name)
            && info.status == AGENT_STATUS_ENDED
        {
            reason = info.end_reason.to_string();
        }
        let resumable = agent_base::types::resumable(
            &agent.backend,
            agent.adopted,
            &svc.last_session_id(&agent.name),
            true,
        );
        return Err(gone_attach_error(
            &agent.name,
            &agent.session_name,
            &reason,
            resumable,
        ));
    }
    attach_session(
        ctx,
        &agent.name,
        svc.agent_namespace_for(&agent),
        &agent.session_name,
        args.mode(),
    )
}

/// attach's refusal for an agent whose session is gone (a reboot, a stopped
/// g3d-termd, or the CLI exited): there is nothing to open. r names the agent
/// as the person typed it (name or name@host); reason is how it ended, if
/// known (Go: goneAttachError).
pub fn gone_attach_error(r: &str, session: &str, reason: &str, resumable: bool) -> anyhow::Error {
    let mut ended = "has ended".to_string();
    if !reason.is_empty() {
        ended += &format!(" ({reason})");
    }
    if resumable {
        return anyhow::anyhow!(
            "{r} {ended}: its session {session} is gone, so there is nothing to attach to. agent resume {r} --attach starts it again on its last session and opens it"
        );
    }
    anyhow::anyhow!(
        "{r} {ended}: its session {session} is gone, so there is nothing to attach to (agent logs {r} shows its last output)"
    )
}

/// Formats the owned-terminal error message for the 1.9 pre-check refusal.
pub fn format_owned_error(agent_name: &str, owner: Option<&g3d_wire::OwnerInfo>) -> String {
    if let Some(o) = owner {
        let clean: std::borrow::Cow<'_, str> = if o.client.len() > agent_termd::MAX_CLIENT_BYTES
            || o.client.chars().any(g3d_wire::is_disallowed_client_char)
        {
            std::borrow::Cow::Owned(agent_termd::sanitize_client(&o.client))
        } else {
            std::borrow::Cow::Borrowed(o.client.as_str())
        };
        let who = if clean.is_empty() {
            "<unnamed>"
        } else {
            clean.as_ref()
        };
        let kind = if o.transient { "transient" } else { "durable" };
        format!("{agent_name} is owned by {who} ({kind})")
    } else {
        format!("{agent_name} is already owned by another client")
    }
}

/// Hands this terminal to g3d, showing session in `namespace` and `mode`, until
/// the person detaches: this process becomes g3d (exec_into) (Go: attachSession).
pub fn attach_session(
    ctx: &Ctx,
    agent_name: &str,
    namespace: &str,
    session: &str,
    mode: AttachMode,
) -> anyhow::Result<()> {
    let ops = ctx.service()?.ops_for_ns(namespace)?;
    let plan = ops
        .attach_command(session, mode)
        .with_context(|| format!("attaching to session {session}"))?;
    match plan {
        AttachPlan::Owned { owner, restores } => {
            let msg = format_owned_error(agent_name, owner.as_ref());
            let hint = if restores {
                format!(
                    "agent attach --force {agent_name} takes it anyway and puts the size and owner back on detach; agent attach --no-take {agent_name} views it at its current size"
                )
            } else {
                format!(
                    "agent attach --force {agent_name} takes it anyway (this g3d binary predates --restore, so size and owner will not be restored on detach); agent attach --no-take {agent_name} views it at its current size"
                )
            };
            Err(ExitError::new(ATTACH_OWNED_EXIT_CODE, anyhow::anyhow!("{msg}"))
                .with_hint(hint)
                .into())
        }
        AttachPlan::Exec { bin, argv, note } => {
            if let Some(note) = note {
                ctx.notice(note);
            }
            exec_into(ctx, &bin, &argv).with_context(|| format!("attaching to session {session}"))
        }
    }
}
