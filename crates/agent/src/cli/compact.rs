//! `agent compact <name[@host]> [focus...] [--wait] [--timeout DUR]`:
//! send `/compact` to a running Claude or agy agent and optionally wait
//! event-driven on the bus for the compaction turn to complete.

use std::time::Duration;

use agent_bus::{
    AgentRef, Context, SendRequest, SubscribeKey, decode_status_event, subject_lifecycle,
    subject_status,
};
use agent_service::SendOptions;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::remote::{call_remote, parse_target};
use super::root::Ctx;
use super::send::sender_id;

const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(300);

pub const DOC: Doc = Doc {
    use_line: "compact <name[@host]> [focus...]",
    short: "Compact a running Claude or agy agent's conversation context",
    long: r#"Compact sends `/compact` (with optional focus instructions) to a running
Claude Code or agy agent. Slash commands are sent directly without sender
tagging so the CLI handles compaction natively.

With --wait, subscribes to the agent's bus events before sending and waits
event-driven (zero polling) until the compaction turn returns to idle."#,
    example: r#"  agent compact helper
  agent compact helper "keep branch SHAs and open review items" --wait
  agent compact helper@hub --wait"#,
    args: ArgRule::Min(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "wait",
        help = "Wait event-driven on the bus until the compaction turn ends"
    )]
    pub wait: bool,
    #[arg(
        long = "timeout",
        value_name = "duration",
        default_value = "5m",
        value_parser = flags::parse_duration,
        help = "With --wait: failure-bound timeout waiting for compaction to complete"
    )]
    pub timeout: Duration,
    #[arg(long = "json", help = "Print the compact result as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CompactResult {
    pub target: String,
    pub command: String,
    pub held: bool,
    pub waited: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub final_status: String,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    let target_label = if remote {
        r.to_string()
    } else {
        r.name.clone()
    };
    let focus = args.args[1..].join(" ").trim().to_string();
    let command = if focus.is_empty() {
        "/compact".to_string()
    } else {
        format!("/compact {focus}")
    };

    if !remote {
        let agent = ctx.service()?.agent(&r.name)?;
        if !matches!(agent.backend.as_str(), "claude" | "agy") {
            anyhow::bail!(
                "agent {} uses backend {:?}, which does not support /compact (only claude and agy)",
                r.name,
                agent.backend
            );
        }
    }

    let timeout = if args.timeout.is_zero() {
        DEFAULT_WAIT_TIMEOUT
    } else {
        args.timeout
    };

    let wait_sub = if args.wait {
        let nc = ctx.bus_connect().map_err(|e| {
            e.context("compact --wait requires a running agent bus (run without --wait or start the bus)")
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
                    message: command.clone(),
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
            &command,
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
                anyhow::anyhow!("waiting for {target_label}'s compaction to end: {e:#}")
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
                            "{target_label} paused on a prompt during compaction ({})",
                            ev.detail
                        );
                    }
                    _ => {}
                }
            }
        }
        let _ = sub.unsubscribe();
        nc.close();
    }

    let result = CompactResult {
        target: target_label.clone(),
        command: command.clone(),
        held,
        waited: args.wait,
        final_status: final_status.clone(),
    };
    if args.json {
        return ctx.print_json(&result);
    }
    let delivery = if held { "queued (held)" } else { "sent" };
    let mut out = format!("Compact ({command}) {delivery} to {target_label}");
    if args.wait {
        out += &format!("; turn finished ({final_status})");
    }
    out.push_str(".\n");
    ctx.write_out(&out)
}
