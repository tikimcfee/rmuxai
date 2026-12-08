//! `agent handoff <name[@host]> [--to FILE] [--wait] [--timeout DUR]`:
//! ask a running agent to write or refresh its handoff doc and optionally wait
//! event-driven on the bus until its handoff turn finishes.

use std::path::{Path, PathBuf};
use std::time::Duration;

use agent_bus::{
    AgentRef, Context, SendRequest, SubscribeKey, decode_status_event, subject_lifecycle,
    subject_status,
};
use agent_fleet::handoff;
use agent_service::SendOptions;
use agent_store::{StateEntry, Time};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::remote::{call_remote, parse_target};
use super::root::Ctx;
use super::send::{mark_sender, sender_id};

const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(300);

pub const DOC: Doc = Doc {
    use_line: "handoff <name[@host]>",
    short: "Ask an agent to write or update its handoff doc",
    long: r#"Handoff asks a running agent to write a concise handoff summary (current
state, exact branches/commits, open questions, and next step) to its handoff
document before a restart, compaction, or shift change.

Target path order (local agents):
  1. --to FILE (stored in the agent's `handoff` state key)
  2. The agent's existing `handoff` state key
  3. <cwd>/docs/lanes/<name>.md when <cwd>/docs/lanes exists
  4. <data_dir>/handoffs/<name>.md

With --wait, subscribes to the agent's bus status/lifecycle events before
sending and waits (event-driven, zero polling) until the handoff turn finishes."#,
    example: r#"  agent handoff helper
  agent handoff helper --to docs/lanes/helper.md --wait
  agent handoff helper@hub --wait --timeout 5m"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "to",
        value_name = "string",
        default_value = "",
        help = "Path for the handoff doc (stored as the agent's handoff state key)"
    )]
    pub to: String,
    #[arg(
        long = "wait",
        help = "Wait event-driven on the bus until the handoff turn ends"
    )]
    pub wait: bool,
    #[arg(
        long = "timeout",
        value_name = "duration",
        default_value = "5m",
        value_parser = flags::parse_duration,
        help = "With --wait: failure-bound timeout waiting for turn end"
    )]
    pub timeout: Duration,
    #[arg(long = "json", help = "Print the handoff result as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HandoffResult {
    pub target: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub path: String,
    pub held: bool,
    pub waited: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub final_status: String,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

/// Resolves the handoff destination path for a local agent, ensuring parent
/// directory creation for rmuxai's own `<data_dir>/handoffs` fallback.
pub(crate) fn resolve_handoff_target(ctx: &Ctx, name: &str, explicit_to: &str) -> anyhow::Result<PathBuf> {
    let svc = ctx.service()?;
    let agent = svc.agent(name)?;
    if !explicit_to.trim().is_empty() {
        let raw = PathBuf::from(explicit_to.trim());
        return Ok(if raw.is_absolute() {
            raw
        } else {
            std::env::current_dir().unwrap_or_default().join(raw)
        });
    }
    if let Ok(Some(entry)) = ctx.store()?.get_state(name, handoff::STATE_KEY_HANDOFF)
        && !entry.value.trim().is_empty()
    {
        let p = PathBuf::from(entry.value.trim());
        return Ok(if p.is_absolute() || agent.cwd.is_empty() {
            p
        } else {
            PathBuf::from(&agent.cwd).join(p)
        });
    }
    if !agent.cwd.is_empty() {
        let lanes = Path::new(&agent.cwd).join("docs/lanes");
        if lanes.is_dir() {
            return Ok(lanes.join(format!("{name}.md")));
        }
    }
    let dir = PathBuf::from(ctx.data_dir()).join("handoffs");
    std::fs::create_dir_all(&dir)?;
    Ok(dir.join(format!("{name}.md")))
}

pub(crate) fn handoff_prompt(path: Option<&str>) -> String {
    match path.filter(|s| !s.is_empty()) {
        Some(p) => format!(
            "Write a concise, current handoff brief to {p} (goal, what is done with exact branch/commit SHAs, what is in progress, open questions, and the next concrete step), then end your turn."
        ),
        None => "Write or update your handoff doc (current state, exact branch/commit SHAs, open questions, and the next concrete step), then end your turn.".to_string(),
    }
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    let target_label = if remote {
        r.to_string()
    } else {
        r.name.clone()
    };
    let timeout = if args.timeout.is_zero() {
        DEFAULT_WAIT_TIMEOUT
    } else {
        args.timeout
    };

    let target_path = if remote {
        args.to.trim().to_string()
    } else {
        let p = resolve_handoff_target(ctx, &r.name, &args.to)?;
        if !args.to.trim().is_empty() {
            ctx.store()?.set_state(&StateEntry {
                agent_name: r.name.clone(),
                key: handoff::STATE_KEY_HANDOFF.to_string(),
                value: p.to_string_lossy().into_owned(),
                updated_at: Time::now(),
            })?;
        }
        p.to_string_lossy().into_owned()
    };

    // Subscribe BEFORE sending when --wait is requested so we never miss a fast turn end.
    let wait_sub = if args.wait {
        let nc = ctx.bus_connect().map_err(|e| {
            e.context("handoff --wait requires a running agent bus (run without --wait or start the bus)")
        })?;
        let host = if remote {
            r.host.clone()
        } else {
            ctx.cfg().host.clone()
        };
        let keys = [
            SubscribeKey::Put(subject_status(&host, &r.name)),
            SubscribeKey::Put(subject_lifecycle(&host, &r.name)),
        ];
        let sub = nc.subscribe_keys(&keys)?;
        nc.flush_timeout(Duration::from_secs(2))?;
        Some((nc, sub))
    } else {
        None
    };

    let prompt = handoff_prompt((!target_path.is_empty()).then_some(target_path.as_str()));
    let caller = ctx.caller_agent();
    let message = mark_sender(ctx, &caller, &prompt);

    let held = if remote {
        let from = sender_id(ctx);
        let resp = call_remote(ctx, &r.host, |rpc| {
            rpc.send_message(
                &Context::background(),
                &AgentRef {
                    name: r.name.clone(),
                    host: r.host.clone(),
                },
                SendRequest {
                    agent: r.name.clone(),
                    message: message.clone(),
                    from: from.clone(),
                    urgency: "soon".to_string(),
                    ..Default::default()
                },
            )
        })?;
        resp.is_some_and(|sr| sr.held)
    } else {
        let res = ctx.service()?.send(
            &Context::background(),
            &r.name,
            &message,
            SendOptions {
                from: sender_id(ctx),
                urgency: "soon".to_string(),
                ..Default::default()
            },
        )?;
        res.held
    };

    let mut final_status = String::new();
    if let Some((nc, mut sub)) = wait_sub {
        let (wait_ctx, _cancel) = Context::with_timeout(&Context::background(), timeout);
        loop {
            let msg = sub.next_msg_ctx(&wait_ctx).map_err(|e| {
                anyhow::anyhow!("waiting for {target_label}'s handoff turn to end: {e:#}")
            })?;
            if let Ok(ev) = decode_status_event(&msg) {
                match ev.status.as_str() {
                    "idle" => {
                        final_status = "idle".to_string();
                        break;
                    }
                    "ended" => {
                        final_status = "ended".to_string();
                        break;
                    }
                    "waiting" => {
                        let _ = sub.unsubscribe();
                        nc.close();
                        anyhow::bail!(
                            "{target_label} paused on a permission prompt while writing handoff ({})",
                            ev.detail
                        );
                    }
                    _ => {}
                }
            }
        }
        let _ = sub.unsubscribe();
        nc.close();

        // Persist default auto-handoff path once the file actually exists on disk.
        if !remote && !target_path.is_empty() && Path::new(&target_path).is_file() {
            let _ = ctx.store()?.set_state(&StateEntry {
                agent_name: r.name.clone(),
                key: handoff::STATE_KEY_HANDOFF.to_string(),
                value: target_path.clone(),
                updated_at: Time::now(),
            });
        }
    }

    let result = HandoffResult {
        target: target_label.clone(),
        path: target_path.clone(),
        held,
        waited: args.wait,
        final_status: final_status.clone(),
    };
    if args.json {
        return ctx.print_json(&result);
    }
    let delivery = if held { "queued (held)" } else { "sent" };
    let mut out = format!("Handoff request {delivery} to {target_label}");
    if !target_path.is_empty() {
        out += &format!(" (target: {target_path})");
    }
    if args.wait {
        out += &format!("; turn finished ({final_status})");
    }
    out.push_str(".\n");
    ctx.write_out(&out)
}
