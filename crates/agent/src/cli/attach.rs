//! `agent attach` (Go: internal/cli/attach.go).
use agent_service::AGENT_STATUS_ENDED;
use agent_termd::{AttachMode, AttachPlan};
use anyhow::Context as _;

use super::command::{ArgRule, Def, Doc};
use super::exec::exec_into;
use super::exit::ExitError;
use super::remote::parse_target;
use super::root::Ctx;
use super::ssh::ssh_attach;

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

agent attach name@host opens an agent on another host. The bus can't carry
a terminal, so agent runs ssh: ssh -t <destination> <its agent binary>
attach <name>, forwarding --no-take, --watch or --force if given (after checking
that host's list reply advertises the flag; with no flag nothing is forwarded,
so an older host keeps its durable default and a newer host uses the transient
default). The destination is the host's name unless agent bus ssh <host>
<destination> set another, and the host says through the bus where its binary
is. ssh is a separate trust path from the bus (your ssh keys and ~/.ssh/config,
not the bus's pinned keys), so it needs "ssh <destination>" to work from here;
if ssh fails, its error is what you see.

Either way this process becomes g3d (or ssh): a signal to it reaches them
directly, nothing is left behind, and attach exits with g3d's exit code:
  0  detached cleanly, terminal exited, or namespace left (exiting)
  1  connection, daemon, I/O or usage error (or 1.8 --restore resize failed)
  2  invalid g3d command-line arguments
  3  ownership demotion (another client took the terminal while attached)
  4  already owned (another client owns the terminal; use --force or --no-take)

An agent whose session is gone (it ended: a reboot, say) has nothing to
attach to, and attach says so before running g3d or ssh; agent resume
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
    /// Local attach mode selected by the CLI flags.
    pub fn mode(&self) -> AttachMode {
        if self.watch {
            AttachMode::Watch
        } else if self.no_take {
            AttachMode::NoTake
        } else {
            AttachMode::Transient { force: self.force }
        }
    }

    /// Flag to forward over ssh for a remote `name@host`, if any was given.
    pub fn remote_flag(&self) -> Option<&'static str> {
        if self.watch {
            Some("--watch")
        } else if self.no_take {
            Some("--no-take")
        } else if self.force {
            Some("--force")
        } else {
            None
        }
    }
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    if remote {
        let extra: Vec<&str> = args.remote_flag().into_iter().collect();
        return ssh_attach(ctx, &r, "attach", &extra);
    }
    let svc = ctx.service()?;
    let agent = svc.agent(&r.name)?;
    if let Ok(false) = ctx.termd()?.session_exists(&agent.session_name) {
        if let Some(hint) = ctx.termd()?.env_dir_without_daemon() {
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
    attach_session(ctx, &agent.name, &agent.session_name, args.mode())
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
        let clean = agent_termd::sanitize_client(&o.client);
        let who = if clean.is_empty() {
            "<unnamed>"
        } else {
            clean.as_str()
        };
        let kind = if o.transient { "transient" } else { "durable" };
        format!("{agent_name} is owned by {who} ({kind})")
    } else {
        format!("{agent_name} is already owned by another client")
    }
}

/// Hands this terminal to g3d, showing session in `mode`, until the person
/// detaches: this process becomes g3d (exec_into) (Go: attachSession).
pub fn attach_session(
    ctx: &Ctx,
    agent_name: &str,
    session: &str,
    mode: AttachMode,
) -> anyhow::Result<()> {
    let plan = ctx
        .termd()?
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
