//! Typed manager [`Action`] definitions and CLI argv derivation.

use agent_wire::{
    OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_REVIVE,
    RESPONSE_APPROVE, RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY, SpawnRequest,
};

use super::Command;

/// A typed manager action carried alongside CLI [`Command::args`] on every offer and
/// confirmation produced by [`crate::commands`], so RPC consumers can dispatch without
/// reparsing argv while CLI consumers keep reading [`Command::args`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// `agent resume <agent>` (when `host` is `None`) or `agent resume <agent>@<host>`.
    Resume { host: Option<String>, agent: String },
    /// `rpc revive <agent>` (local host only, RPC-only).
    Revive { agent: String },
    /// `agent cleanup <agent>` (local host only).
    Cleanup { agent: String },
    /// `agent logs <agent[@host]> --lines <lines>`.
    Logs {
        host: Option<String>,
        agent: String,
        lines: usize,
    },
    /// `agent respond <agent[@host]> approve|always|deny [--expect <tool>]` (or `deliver`).
    Respond {
        host: Option<String>,
        agent: String,
        /// One of `agent_wire::RESPONSE_APPROVE`, `RESPONSE_APPROVE_ALWAYS`,
        /// `RESPONSE_DENY`, or `RESPONSE_DELIVER`.
        response: String,
        expect_tool: Option<String>,
        /// The agent row's `status_at` when the person saw the prompt: an answer to any other
        /// prompt is refused.
        expect_prompt: Option<String>,
    },
    /// `rpc manage_untrack [--force] <keys...>` (local host only, RPC-only).
    Untrack { keys: Vec<String>, force: bool },
    /// `rpc manage_track <keys...>` (local host only, RPC-only).
    Track { keys: Vec<String> },
    /// `agent friction resolve --resolution=<resolution> -- <id>` (hub report done over `OP_TASKS`).
    FrictionResolve { id: String, resolution: String },
    /// `rpc manage_backup` (local host only, RPC-only).
    Backup,
    /// `rpc manage_prune --older-than <days>d [--dry-run]` (local host only, RPC-only).
    Prune { days: u32, dry_run: bool },
    /// `agent task claim [--as=<owner>] -- <id>`.
    TaskClaim {
        id: String,
        as_owner: Option<String>,
    },
    /// `agent task update --release [--note=<note>] -- <id>`.
    TaskRelease { id: String, note: Option<String> },
    /// `agent task update --unblock [--note=<note>] -- <id>`.
    TaskUnblock { id: String, note: Option<String> },
    /// `agent task done --resolution=<resolution> -- <id>`.
    TaskDone { id: String, resolution: String },
    /// `agent task update --state=<state> [--resolution=<resolution>] [--note=<note>] -- <id>`.
    TaskUpdateState {
        id: String,
        state: String,
        resolution: Option<String>,
        note: Option<String>,
    },
    /// `agent task update --note=<note> -- <id>` (note-only update, no state change).
    TaskNote { id: String, note: String },
    /// `agent task block --reason=<reason> -- <id>`.
    TaskBlock { id: String, reason: String },
    /// Local `control.sock` `spawn` op (`OP_SPAWN`, person-only; targets this
    /// host when `request.host` is `None`, or forwards to `request.host`).
    ///
    /// Note: `agent spawn` has no inline-message CLI flag, so [`Action::to_args`]
    /// intentionally omits `message`; callers sending an initial message execute
    /// this action through [`Action::to_rpc`].
    Spawn { request: Box<SpawnRequest> },
}

fn target_addr(host: &Option<String>, agent: &str) -> String {
    match host {
        Some(h) if !h.is_empty() => format!("{agent}@{h}"),
        _ => agent.to_string(),
    }
}

fn respond_args(
    host: &Option<String>,
    agent: &str,
    response: &str,
    expect_tool: Option<&str>,
) -> Vec<String> {
    let addr = target_addr(host, agent);
    let mut args = match response {
        RESPONSE_APPROVE => {
            vec!["respond".to_string(), addr, "approve".to_string()]
        }
        RESPONSE_APPROVE_ALWAYS => {
            vec!["respond".to_string(), addr, "always".to_string()]
        }
        RESPONSE_DENY => vec!["respond".to_string(), addr, "deny".to_string()],
        RESPONSE_DELIVER => vec!["deliver".to_string(), addr],
        other => vec!["respond".to_string(), addr, other.to_string()],
    };
    if response != RESPONSE_DELIVER
        && let Some(tool) = expect_tool.filter(|t| !t.is_empty())
    {
        args.push("--expect".to_string());
        args.push(tool.to_string());
    }
    args
}

fn spawn_args(request: &SpawnRequest) -> Vec<String> {
    let mut args = vec![
        "spawn".to_string(),
        target_addr(&request.host, &request.name),
        "--backend".to_string(),
        request.backend.clone(),
    ];
    if let Some(m) = request.model.as_deref().filter(|s| !s.is_empty()) {
        args.push("--model".to_string());
        args.push(m.to_string());
    }
    if let Some(e) = request.effort.as_deref().filter(|s| !s.is_empty()) {
        args.push("--effort".to_string());
        args.push(e.to_string());
    }
    if let Some(c) = request.cwd.as_deref().filter(|s| !s.is_empty()) {
        args.push("--cwd".to_string());
        args.push(c.to_string());
    }
    if let Some(t) = request.task_id.as_deref().filter(|s| !s.is_empty()) {
        args.push("--task-id".to_string());
        args.push(t.to_string());
    }
    // Intentionally omit `request.message`: `agent spawn` has no
    // inline-message CLI flag. Inline messages are delivered via `OP_SPAWN` RPC.
    args
}

impl Action {
    /// Derives display arguments for this action (`agent <args...>` for CLI
    /// actions, or `["rpc", "<op>", ...]` for RPC-only control.sock ops).
    pub fn to_args(&self) -> Vec<String> {
        match self {
            Action::Resume { host, agent } => {
                vec!["resume".to_string(), target_addr(host, agent)]
            }
            Action::Revive { agent } => {
                vec!["rpc".to_string(), OP_REVIVE.to_string(), agent.clone()]
            }
            Action::Cleanup { agent } => vec!["cleanup".to_string(), agent.clone()],
            Action::Logs { host, agent, lines } => vec![
                "logs".to_string(),
                target_addr(host, agent),
                "--lines".to_string(),
                lines.to_string(),
            ],
            Action::Respond {
                host,
                agent,
                response,
                expect_tool,
                ..
            } => respond_args(host, agent, response, expect_tool.as_deref()),
            Action::Untrack { keys, force } => {
                let mut args = vec!["rpc".to_string(), OP_MANAGE_UNTRACK.to_string()];
                if *force {
                    args.push("--force".to_string());
                }
                args.extend(keys.iter().cloned());
                args
            }
            Action::Track { keys } => {
                let mut args = vec!["rpc".to_string(), OP_MANAGE_TRACK.to_string()];
                args.extend(keys.iter().cloned());
                args
            }
            Action::FrictionResolve { id, resolution } => vec![
                "friction".to_string(),
                "resolve".to_string(),
                format!("--resolution={resolution}"),
                "--".to_string(),
                id.clone(),
            ],
            Action::Backup => vec!["rpc".to_string(), OP_MANAGE_BACKUP.to_string()],
            Action::Prune { days, dry_run } => {
                let mut args = vec![
                    "rpc".to_string(),
                    OP_MANAGE_PRUNE.to_string(),
                    "--older-than".to_string(),
                    format!("{days}d"),
                ];
                if *dry_run {
                    args.push("--dry-run".to_string());
                }
                args
            }
            Action::TaskClaim { id, as_owner } => {
                let mut args = vec!["task".to_string(), "claim".to_string()];
                if let Some(owner) = as_owner {
                    args.push(format!("--as={owner}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args
            }
            Action::TaskRelease { id, note } => {
                let mut args = vec![
                    "task".to_string(),
                    "update".to_string(),
                    "--release".to_string(),
                ];
                if let Some(note) = note {
                    args.push(format!("--note={note}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args
            }
            Action::TaskUnblock { id, note } => {
                let mut args = vec![
                    "task".to_string(),
                    "update".to_string(),
                    "--unblock".to_string(),
                ];
                if let Some(note) = note {
                    args.push(format!("--note={note}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args
            }
            Action::TaskDone { id, resolution } => vec![
                "task".to_string(),
                "done".to_string(),
                format!("--resolution={resolution}"),
                "--".to_string(),
                id.clone(),
            ],
            Action::TaskUpdateState {
                id,
                state,
                resolution,
                note,
            } => {
                let mut args = vec![
                    "task".to_string(),
                    "update".to_string(),
                    format!("--state={state}"),
                ];
                if let Some(resolution) = resolution {
                    args.push(format!("--resolution={resolution}"));
                }
                if let Some(note) = note {
                    args.push(format!("--note={note}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args
            }
            Action::TaskNote { id, note } => vec![
                "task".to_string(),
                "update".to_string(),
                format!("--note={note}"),
                "--".to_string(),
                id.clone(),
            ],
            Action::TaskBlock { id, reason } => vec![
                "task".to_string(),
                "block".to_string(),
                format!("--reason={reason}"),
                "--".to_string(),
                id.clone(),
            ],
            Action::Spawn { request } => spawn_args(request),
        }
    }

    /// Wraps this action in a [`Command`] whose [`Command::args`] are derived from it.
    pub fn to_command(&self) -> Command {
        Command::from_action(self.clone())
    }
}
