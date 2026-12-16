//! `agent respond`: answer an agent's waiting prompt (approve, always, deny, or freeform reply).
use agent_base::types::PermissionResponse;
use agent_bus::{AgentRef, RESPONSE_TEXT, RespondRequest, RespondResponse};
use agent_service::{Context, PermissionOptions, one_line, permission_response_name};

use super::command::{ArgRule, Def, Doc};
use super::remote::{call_remote, parse_target};
use super::root::Ctx;

// `agent respond`

pub const RESPOND: Doc = Doc {
    use_line: "respond <name>[@host] <reply...>",
    short: "Answer an agent's prompt: approve, always, deny, or a freeform reply",
    long: r#"Respond answers a prompt an agent is waiting on.

Inspect what it is asking first with "agent status <name> -v" (or
"agent logs <name> --screen"). Refuses unless the agent's status is "waiting"
(--force overrides), and --expect TOOL refuses if the pending prompt changed
to another tool in the meantime.

Built-in responses (case-insensitive single word):
  approve           approve a permission, workspace-trust, or CLI dialog prompt
                    (--always picks "yes, don't ask again" when offered)
  always            same as "approve --always"
  deny              reject a permission, trust, or dialog prompt
  yes, y, no, n     approve/deny at permission/trust/dialog prompts, or typed
                    as literal text at interactive question prompts

Any other reply (such as a choice number or short answer to an interactive
question like AskUserQuestion / ask_question) is typed literally into the
agent's waiting prompt followed by Enter. Freeform text is refused at binary
permission, trust, and CLI dialog prompts unless --force is given, so a typo
cannot accidentally approve a menu.

An agent on another host is addressed as name@host (needs a running bus)."#,
    example: r#"  agent status helper -v && agent respond helper approve --expect Bash
  agent respond helper always --expect Bash
  agent respond helper deny --expect Bash
  agent respond helper approve --expect trust
  agent respond helper 2 --expect AskUserQuestion
  agent respond helper@hub approve --expect Bash"#,
    args: ArgRule::Min(2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent respond`.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct RespondArgs {
    #[arg(
        long = "always",
        help = "With approve: approve and stop asking for this kind of action"
    )]
    pub always: bool,
    #[arg(
        long = "expect",
        value_name = "string",
        default_value = "",
        help = "Refuse unless the pending prompt is for this tool (see status -v)"
    )]
    pub expect: String,
    #[arg(
        long = "force",
        help = "Send even if the agent isn't waiting on a prompt"
    )]
    pub force: bool,
    /// The positional arguments, checked against RESPOND.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn respond_def() -> Def {
    leaf!(RESPOND, RespondArgs, run_respond)
}

pub fn run_respond(ctx: &Ctx, args: &RespondArgs) -> anyhow::Result<()> {
    let target = &args.args[0];
    let reply = args.args[1..].join(" ");
    if args.args.len() == 2 {
        let raw = args.args[1].trim();
        match raw.to_ascii_lowercase().as_str() {
            "approve" => {
                let (resp, verb) = if args.always {
                    (PermissionResponse::ApproveAlways, "Always approved")
                } else {
                    (PermissionResponse::Approve, "Approved")
                };
                return respond_permission(ctx, target, resp, verb, "", args.force, &args.expect);
            }
            "yes" | "y" => {
                let (resp, verb) = if args.always {
                    (PermissionResponse::ApproveAlways, "Always approved")
                } else {
                    (PermissionResponse::Approve, "Approved")
                };
                let fallback = if args.always { "" } else { raw };
                return respond_permission(
                    ctx,
                    target,
                    resp,
                    verb,
                    fallback,
                    args.force,
                    &args.expect,
                );
            }
            "always" => {
                return respond_permission(
                    ctx,
                    target,
                    PermissionResponse::ApproveAlways,
                    "Always approved",
                    "",
                    args.force,
                    &args.expect,
                );
            }
            "deny" => {
                if args.always {
                    anyhow::bail!("--always goes with approve, not deny");
                }
                return respond_permission(
                    ctx,
                    target,
                    PermissionResponse::Deny,
                    "Denied",
                    "",
                    args.force,
                    &args.expect,
                );
            }
            "no" | "n" => {
                if args.always {
                    anyhow::bail!("--always goes with approve, not deny");
                }
                return respond_permission(
                    ctx,
                    target,
                    PermissionResponse::Deny,
                    "Denied",
                    raw,
                    args.force,
                    &args.expect,
                );
            }
            _ => {}
        }
    }
    if args.always {
        anyhow::bail!("--always goes with approve, not a freeform reply");
    }
    respond_freeform(ctx, target, &reply, args.force, &args.expect)
}

fn respond_freeform(
    ctx: &Ctx,
    name: &str,
    reply: &str,
    force: bool,
    expect: &str,
) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, name)?;
    let (tool, detail) = if remote {
        let req = RespondRequest {
            agent: String::new(),
            response: RESPONSE_TEXT.to_string(),
            force,
            expect_tool: expect.to_string(),
            text: reply.to_string(),
            ..Default::default()
        };
        let rr = call_remote(ctx, &r.host, |c| c.respond(&Context::background(), &r, req))?;
        (rr.tool, rr.detail)
    } else {
        let info = ctx.service()?.respond_text(
            &r.name,
            reply,
            PermissionOptions {
                force,
                expect_tool: expect.to_string(),
                ..Default::default()
            },
        )?;
        (info.tool, info.detail)
    };
    let prompt = if !tool.is_empty() {
        format!("{tool} prompt")
    } else {
        "prompt".to_string()
    };
    let mut line = format!("Responded to {name}'s {prompt}");
    if !detail.is_empty() {
        line += &format!(" ({})", one_line(&detail));
    }
    ctx.write_out(&(line + ".\n"))
}

fn respond_permission(
    ctx: &Ctx,
    name: &str,
    resp: PermissionResponse,
    verb: &str,
    fallback_text: &str,
    force: bool,
    expect: &str,
) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, name)?;
    let outcome = if remote {
        remote_respond(ctx, &r, resp, fallback_text, force, expect)?
    } else {
        let (info, as_text) = ctx.service()?.respond_keyword_or_text(
            &r.name,
            resp,
            fallback_text,
            PermissionOptions {
                force,
                expect_tool: expect.to_string(),
                ..Default::default()
            },
        )?;
        let is_trust_or_dialog = info.is_trust_prompt() || info.is_dialog();
        let backend = ctx
            .service()?
            .agent(&r.name)
            .map(|a| a.backend)
            .unwrap_or_default();
        RespondResponse {
            as_text,
            tool: info.tool,
            detail: info.detail,
            backend,
            is_trust_or_dialog,
        }
    };
    let verb = if outcome.as_text {
        "Responded to"
    } else {
        verb
    };
    let prompt = if !outcome.tool.is_empty() {
        format!("{} prompt", outcome.tool)
    } else {
        "prompt".to_string()
    };
    let mut line = format!("{verb} {name}'s {prompt}");
    if !outcome.detail.is_empty() {
        line += &format!(" ({})", one_line(&outcome.detail));
    }
    ctx.write_out(&(line + ".\n"))?;
    if !outcome.as_text
        && resp == PermissionResponse::Deny
        && !outcome.is_trust_or_dialog
        && outcome.backend == "claude"
    {
        ctx.hint(format!(
            "denying cancels Claude's turn: tell it what to do instead with agent send {name} \"...\""
        ));
    }
    Ok(())
}

fn remote_respond(
    ctx: &Ctx,
    r: &AgentRef,
    resp: PermissionResponse,
    fallback_text: &str,
    force: bool,
    expect: &str,
) -> anyhow::Result<RespondResponse> {
    let response = permission_response_name(resp)?;
    let req = RespondRequest {
        agent: String::new(),
        response,
        force,
        expect_tool: expect.to_string(),
        text: fallback_text.to_string(),
        ..Default::default()
    };
    call_remote(ctx, &r.host, |c| c.respond(&Context::background(), r, req))
}

#[cfg(test)]
#[path = "approve_test.rs"]
mod approve_test;
