//! What each row offers, why an action is off, the `agent` command line it runs, and what a
//! confirmation names before anything destructive runs.

use std::fmt;

use agent_manage::{AgentRow, SessionState, View, validate_stage_text};
use agent_wire::{
    CleanupRequest, ControlOp, FrictionResolveRequest, LogsRequest, ManageBackupRequest,
    ManagePruneRequest, ManageTrackRequest, ManageUntrackRequest, OP_CLEANUP, OP_FRICTION_RESOLVE,
    OP_LOGS, OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK,
    OP_PRACTICE_EDIT, OP_PRACTICE_PROPOSAL_ANSWER, OP_PRACTICE_PROPOSE, OP_RESPOND, OP_RESUME,
    OP_REVIVE, OP_SPAWN, OP_STAGE, OP_TASKS, PROPOSAL_ACTION_ACCEPT, PROPOSAL_ACTION_COMMENT,
    PROPOSAL_ACTION_DECLINE, PROPOSAL_ACTION_WITHDRAW, PracticeEditRequest,
    PracticeProposalAnswerRequest, PracticeProposeRequest, RESPONSE_APPROVE,
    RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY, RespondRequest, ResumeRequest,
    ReviveRequest, STAGE_STAGE, SpawnRequest, StageRequest, TaskAction, TaskBlockRequest,
    TaskClaimRequest, TaskDoneRequest, TaskRequest, TaskState, TaskUpdateRequest, validate_host,
};

use crate::decisions;
use crate::history::command_line;
use crate::is_local;
use crate::sessions::SessionLine;
use crate::tasks;
use crate::text::clean_line;

/// Target routing for an [`ActionRpc`] sent over `control.sock` (`ControlOp::Rpc`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcTarget {
    /// The local host (`target: ""`).
    Local,
    /// A specific peer host (`target: "<host>"`).
    Host(String),
    /// The discovered fleet task store (`target: "tasks"`).
    Tasks,
}

impl RpcTarget {
    /// Wire string for [`ControlOp::Rpc::target`].
    pub fn as_str(&self) -> &str {
        match self {
            RpcTarget::Local => "",
            RpcTarget::Host(h) => h.as_str(),
            RpcTarget::Tasks => "tasks",
        }
    }
}

/// Typed `(rpc op, target, payload)` produced by [`Action::to_rpc`] and
/// [`crate::follow::ItemRead::to_rpc`] so callers never hand-assemble bus JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionRpc {
    pub op: &'static str,
    pub target: RpcTarget,
    pub payload: serde_json::Value,
}

impl ActionRpc {
    /// Converts this RPC call directly into a [`ControlOp::Rpc`] ready for `control.sock`.
    pub fn to_control_op(&self) -> ControlOp {
        ControlOp::Rpc {
            target: self.target.as_str().to_string(),
            rpc: self.op.to_string(),
            payload: Some(self.payload.clone()),
        }
    }
}

/// Why an [`Action`] could not be mapped to a bus RPC call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionRpcError {
    /// A field on the action is invalid for the wire contract.
    InvalidField(String),
    /// This action requires a local-only `control.sock` op not yet wired.
    UnsupportedOp {
        action: &'static str,
        reason: String,
    },
}

impl fmt::Display for ActionRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ActionRpcError::InvalidField(msg) => f.write_str(msg),
            ActionRpcError::UnsupportedOp { action, reason } => {
                write!(f, "{action}: {reason}")
            }
        }
    }
}

impl std::error::Error for ActionRpcError {}

fn host_target(host: &Option<String>) -> Result<RpcTarget, ActionRpcError> {
    match host.as_deref() {
        Some(h) if !h.is_empty() => {
            if h.eq_ignore_ascii_case("all") || h.eq_ignore_ascii_case("tasks") {
                return Err(ActionRpcError::InvalidField(format!(
                    "reserved control.sock target host {h:?}"
                )));
            }
            validate_host(h)
                .map_err(|e| ActionRpcError::InvalidField(format!("invalid host {h:?}: {e}")))?;
            Ok(RpcTarget::Host(h.to_string()))
        }
        _ => Ok(RpcTarget::Local),
    }
}

fn encode_payload<T: serde::Serialize>(
    what: &str,
    v: &T,
) -> Result<serde_json::Value, ActionRpcError> {
    serde_json::to_value(v)
        .map_err(|e| ActionRpcError::InvalidField(format!("encoding {what} payload: {e}")))
}

/// A typed manager action carried alongside CLI [`Command::args`] on every offer and
/// confirmation produced by [`crate::commands`], so RPC consumers can dispatch without
/// reparsing argv while CLI consumers keep reading [`Command::args`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// `agent resume <agent>` (when `host` is `None`) or `agent resume <agent>@<host>`.
    Resume { host: Option<String>, agent: String },
    /// `agent revive <agent>` (local host only).
    Revive { agent: String },
    /// `agent cleanup <agent>` (local host only).
    Cleanup { agent: String },
    /// `agent logs <agent[@host]> --lines <lines>`.
    Logs {
        host: Option<String>,
        agent: String,
        lines: usize,
    },
    /// `agent approve|deny <agent[@host]> [--always] [--expect <tool>]` (or `deliver`).
    Respond {
        host: Option<String>,
        agent: String,
        /// One of `agent_wire::RESPONSE_APPROVE`, `RESPONSE_APPROVE_ALWAYS`,
        /// `RESPONSE_DENY`, or `RESPONSE_DELIVER`.
        response: String,
        expect_tool: Option<String>,
    },
    /// `agent manage untrack [--force] <keys...>` (local host only).
    Untrack { keys: Vec<String>, force: bool },
    /// `agent manage track <keys...>` (local host only).
    Track { keys: Vec<String> },
    /// `agent friction resolve <id> --note <note>` (local host only).
    FrictionResolve { id: i64, note: String },
    /// `agent friction resolve <id> --linked` (local host only).
    FrictionResolveLinked { id: i64 },
    /// `agent manage backup` (local host only).
    Backup,
    /// `agent manage prune --older-than <days>d [--dry-run]` (local host only).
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
    /// `agent task done [--note=<note>] -- <id>`.
    TaskDone { id: String, note: Option<String> },
    /// `agent task update --state=<state> [--note=<note>] -- <id>`.
    TaskUpdateState {
        id: String,
        state: String,
        note: Option<String>,
    },
    /// `agent task update --note=<note> -- <id>` (note-only update, no state change).
    TaskNote { id: String, note: String },
    /// `agent task block --reason=<reason> -- <id>`.
    TaskBlock { id: String, reason: String },
    /// Inner `agent decide answer [--option=<opt>] -- <id> <text>` run by a person in a terminal.
    DecideAnswer {
        id: String,
        option: Option<String>,
        text: String,
    },
    /// `agent stage -- '<agent decide answer ...>'` staging a decision answer in a display terminal.
    StageDecideAnswer {
        id: String,
        option: Option<String>,
        text: String,
    },
    /// Local `practice_edit` op on the practice store host (person-only).
    PracticeEdit {
        path: String,
        content: String,
        why: String,
        base_blob: String,
        proposal: i64,
    },
    /// Local `practice_propose` op (routed to hub task DB).
    PracticePropose {
        path: String,
        what: String,
        why: String,
        patch: String,
        base_blob: String,
    },
    /// Local `practice_proposal_answer` op (`accept | decline | comment | withdraw`).
    PracticeProposalAnswer {
        id: i64,
        action: String,
        note: String,
    },
    /// Local `control.sock` `spawn` op (`OP_SPAWN`, person-only; targets this
    /// host when `request.host` is `None`, or forwards to `request.host`).
    ///
    /// Note: inline `request.message` has no equivalent CLI flag on `agent spawn`
    /// (`--brief` names a stored brief in SQLite, not literal prompt text), so
    /// [`Action::to_args`] intentionally omits `message`; callers sending an
    /// initial message must execute this action through [`Action::to_rpc`].
    Spawn { request: Box<SpawnRequest> },
}

impl Action {
    /// Derives the exact `agent` CLI arguments (without the binary) for this action.
    pub fn to_args(&self) -> Vec<String> {
        let target_addr = |host: &Option<String>, agent: &str| match host {
            Some(h) if !h.is_empty() => format!("{agent}@{h}"),
            _ => agent.to_string(),
        };
        match self {
            Action::Resume { host, agent } => {
                vec!["resume".to_string(), target_addr(host, agent)]
            }
            Action::Revive { agent } => vec!["revive".to_string(), agent.clone()],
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
            } => {
                let addr = target_addr(host, agent);
                let mut args = match response.as_str() {
                    RESPONSE_APPROVE => vec!["approve".to_string(), addr],
                    RESPONSE_APPROVE_ALWAYS => {
                        vec!["approve".to_string(), addr, "--always".to_string()]
                    }
                    RESPONSE_DENY => vec!["deny".to_string(), addr],
                    RESPONSE_DELIVER => vec!["deliver".to_string(), addr],
                    other => vec![other.to_string(), addr],
                };
                if response != RESPONSE_DELIVER
                    && let Some(tool) = expect_tool.as_deref().filter(|t| !t.is_empty())
                {
                    args.push("--expect".to_string());
                    args.push(tool.to_string());
                }
                args
            }
            Action::Untrack { keys, force } => {
                let mut args = vec!["manage".to_string(), "untrack".to_string()];
                if *force {
                    args.push("--force".to_string());
                }
                args.extend(keys.iter().cloned());
                args
            }
            Action::Track { keys } => {
                let mut args = vec!["manage".to_string(), "track".to_string()];
                args.extend(keys.iter().cloned());
                args
            }
            Action::FrictionResolve { id, note } => vec![
                "friction".to_string(),
                "resolve".to_string(),
                id.to_string(),
                "--note".to_string(),
                note.clone(),
            ],
            Action::FrictionResolveLinked { id } => vec![
                "friction".to_string(),
                "resolve".to_string(),
                id.to_string(),
                "--linked".to_string(),
            ],
            Action::Backup => vec!["manage".to_string(), "backup".to_string()],
            Action::Prune { days, dry_run } => {
                let mut args = vec![
                    "manage".to_string(),
                    "prune".to_string(),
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
            Action::TaskDone { id, note } => {
                let mut args = vec!["task".to_string(), "done".to_string()];
                if let Some(note) = note {
                    args.push(format!("--note={note}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args
            }
            Action::TaskUpdateState { id, state, note } => {
                let mut args = vec![
                    "task".to_string(),
                    "update".to_string(),
                    format!("--state={state}"),
                ];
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
            Action::DecideAnswer { id, option, text } => {
                let mut args = vec!["decide".to_string(), "answer".to_string()];
                if let Some(opt) = option.as_deref().filter(|o| !o.is_empty()) {
                    args.push(format!("--option={opt}"));
                }
                args.push("--".to_string());
                args.push(id.clone());
                args.push(text.clone());
                args
            }
            Action::StageDecideAnswer { id, option, text } => {
                let inner_line = command_line(
                    &Action::DecideAnswer {
                        id: id.clone(),
                        option: option.clone(),
                        text: text.clone(),
                    }
                    .to_args(),
                );
                vec!["stage".to_string(), "--".to_string(), inner_line]
            }
            Action::PracticeEdit {
                path,
                why,
                base_blob,
                proposal,
                ..
            } => {
                let mut args = vec![
                    "practice".to_string(),
                    "edit".to_string(),
                    path.clone(),
                    "--base".to_string(),
                    base_blob.clone(),
                    "--why".to_string(),
                    why.clone(),
                ];
                if *proposal > 0 {
                    args.push("--proposal".to_string());
                    args.push(proposal.to_string());
                }
                args
            }
            Action::PracticePropose {
                path, what, why, ..
            } => {
                let mut args = vec!["practice".to_string(), "propose".to_string(), path.clone()];
                if !what.is_empty() {
                    args.push("--what".to_string());
                    args.push(what.clone());
                }
                args.push("--why".to_string());
                args.push(why.clone());
                args
            }
            Action::PracticeProposalAnswer { id, action, note } => {
                let mut args = vec![
                    "practice".to_string(),
                    "answer".to_string(),
                    id.to_string(),
                    action.clone(),
                ];
                if !note.trim().is_empty() {
                    args.push("--note".to_string());
                    args.push(note.clone());
                }
                args
            }
            Action::Spawn { request } => {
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
                // inline-message CLI flag (`--brief` looks up a stored brief by
                // name). Inline messages are delivered only via `OP_SPAWN` RPC.
                args
            }
        }
    }

    /// Wraps this action in a [`Command`] whose [`Command::args`] are derived from it.
    pub fn to_command(&self) -> Command {
        Command::from_action(self.clone())
    }

    /// Maps this action to its typed bus RPC call `(op, target, payload)` so callers
    /// on `control.sock` never hand-build JSON payloads.
    ///
    /// [`Action::DecideAnswer`] returns [`ActionRpcError::UnsupportedOp`] directing
    /// callers to [`Action::StageDecideAnswer`] because direct decision answers
    /// require a person proof that `control.sock` cannot supply.
    pub fn to_rpc(&self) -> Result<ActionRpc, ActionRpcError> {
        match self {
            Action::Resume { host, agent } => Ok(ActionRpc {
                op: OP_RESUME,
                target: host_target(host)?,
                payload: encode_payload(
                    OP_RESUME,
                    &ResumeRequest {
                        agent: agent.clone(),
                        resumed_by: String::new(),
                    },
                )?,
            }),
            Action::Revive { agent } => Ok(ActionRpc {
                op: OP_REVIVE,
                target: RpcTarget::Local,
                payload: encode_payload(
                    OP_REVIVE,
                    &ReviveRequest {
                        agent: agent.clone(),
                        ..Default::default()
                    },
                )?,
            }),
            Action::Cleanup { agent } => Ok(ActionRpc {
                op: OP_CLEANUP,
                target: RpcTarget::Local,
                payload: encode_payload(
                    OP_CLEANUP,
                    &CleanupRequest {
                        agent: agent.clone(),
                        cleaned_by: String::new(),
                    },
                )?,
            }),
            Action::Logs { host, agent, lines } => {
                if *lines == 0 {
                    return Err(ActionRpcError::InvalidField(
                        "logs lines must be at least 1".to_string(),
                    ));
                }
                let lines = i64::try_from(*lines).map_err(|_| {
                    ActionRpcError::InvalidField("logs lines out of range".to_string())
                })?;
                Ok(ActionRpc {
                    op: OP_LOGS,
                    target: host_target(host)?,
                    payload: encode_payload(
                        OP_LOGS,
                        &LogsRequest {
                            agent: agent.clone(),
                            lines,
                            ..Default::default()
                        },
                    )?,
                })
            }
            Action::Respond {
                host,
                agent,
                response,
                expect_tool,
            } => {
                if !matches!(
                    response.as_str(),
                    RESPONSE_APPROVE | RESPONSE_APPROVE_ALWAYS | RESPONSE_DENY | RESPONSE_DELIVER
                ) {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid respond response {response:?}: expected approve, approve_always, deny or deliver"
                    )));
                }
                let wire_expect_tool = if response == RESPONSE_DELIVER {
                    String::new()
                } else {
                    expect_tool.clone().unwrap_or_default()
                };
                Ok(ActionRpc {
                    op: OP_RESPOND,
                    target: host_target(host)?,
                    payload: encode_payload(
                        OP_RESPOND,
                        &RespondRequest {
                            agent: agent.clone(),
                            response: response.clone(),
                            force: false,
                            expect_tool: wire_expect_tool,
                        },
                    )?,
                })
            }
            Action::TaskClaim { id, as_owner } => Ok(ActionRpc {
                op: OP_TASKS,
                target: RpcTarget::Tasks,
                payload: encode_payload(
                    OP_TASKS,
                    &TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                        id: id.clone(),
                        as_owner: as_owner.clone().unwrap_or_default(),
                        expected_version: None,
                    })),
                )?,
            }),
            Action::TaskRelease { id, note } => Ok(ActionRpc {
                op: OP_TASKS,
                target: RpcTarget::Tasks,
                payload: encode_payload(
                    OP_TASKS,
                    &TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                        id: id.clone(),
                        release: true,
                        note: note.clone().unwrap_or_default(),
                        ..Default::default()
                    }))),
                )?,
            }),
            Action::TaskUnblock { id, note } => Ok(ActionRpc {
                op: OP_TASKS,
                target: RpcTarget::Tasks,
                payload: encode_payload(
                    OP_TASKS,
                    &TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                        id: id.clone(),
                        unblock: true,
                        note: note.clone().unwrap_or_default(),
                        ..Default::default()
                    }))),
                )?,
            }),
            Action::TaskDone { id, note } => Ok(ActionRpc {
                op: OP_TASKS,
                target: RpcTarget::Tasks,
                payload: encode_payload(
                    OP_TASKS,
                    &TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                        id: id.clone(),
                        note: note.clone().unwrap_or_default(),
                        force_reason: String::new(),
                        ..Default::default()
                    })),
                )?,
            }),
            Action::TaskUpdateState { id, state, note } => {
                let parsed: TaskState = state
                    .parse()
                    .map_err(|e: agent_wire::WireError| ActionRpcError::InvalidField(e.0))?;
                Ok(ActionRpc {
                    op: OP_TASKS,
                    target: RpcTarget::Tasks,
                    payload: encode_payload(
                        OP_TASKS,
                        &TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            state: Some(parsed),
                            note: note.clone().unwrap_or_default(),
                            ..Default::default()
                        }))),
                    )?,
                })
            }
            Action::TaskNote { id, note } => {
                if note.trim().is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "task note cannot be empty".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_TASKS,
                    target: RpcTarget::Tasks,
                    payload: encode_payload(
                        OP_TASKS,
                        &TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            note: note.clone(),
                            ..Default::default()
                        }))),
                    )?,
                })
            }
            Action::TaskBlock { id, reason } => Ok(ActionRpc {
                op: OP_TASKS,
                target: RpcTarget::Tasks,
                payload: encode_payload(
                    OP_TASKS,
                    &TaskRequest::new(TaskAction::Block(TaskBlockRequest {
                        id: id.clone(),
                        reason: reason.clone(),
                        ..Default::default()
                    })),
                )?,
            }),
            Action::DecideAnswer { .. } => Err(ActionRpcError::UnsupportedOp {
                action: "decide_answer",
                reason: "direct decision answers require a person proof that control.sock cannot supply; use Action::StageDecideAnswer".to_string(),
            }),
            Action::StageDecideAnswer { id, option, text } => {
                let inner_line = command_line(
                    &Action::DecideAnswer {
                        id: id.clone(),
                        option: option.clone(),
                        text: text.clone(),
                    }
                    .to_args(),
                );
                validate_stage_text(&inner_line)
                    .map_err(|e| ActionRpcError::InvalidField(format!("{e:#}")))?;
                Ok(ActionRpc {
                    op: OP_STAGE,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_STAGE,
                        &StageRequest {
                            action: STAGE_STAGE.to_string(),
                            text: inner_line,
                            ..Default::default()
                        },
                    )?,
                })
            }
            Action::FrictionResolve { id, note } => {
                if *id < 1 {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid friction id {id}: expected >= 1"
                    )));
                }
                let trimmed = note.trim();
                if trimmed.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "friction resolve note must not be empty".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_FRICTION_RESOLVE,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_FRICTION_RESOLVE,
                        &FrictionResolveRequest {
                            id: *id,
                            note: trimmed.to_string(),
                            wontfix: false,
                            only: false,
                            linked: false,
                        },
                    )?,
                })
            }
            Action::FrictionResolveLinked { id } => {
                if *id < 1 {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid friction id {id}: expected >= 1"
                    )));
                }
                Ok(ActionRpc {
                    op: OP_FRICTION_RESOLVE,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_FRICTION_RESOLVE,
                        &FrictionResolveRequest {
                            id: *id,
                            note: String::new(),
                            wontfix: false,
                            only: false,
                            linked: true,
                        },
                    )?,
                })
            }
            Action::Backup => Ok(ActionRpc {
                op: OP_MANAGE_BACKUP,
                target: RpcTarget::Local,
                payload: encode_payload(OP_MANAGE_BACKUP, &ManageBackupRequest::default())?,
            }),
            Action::Prune { days, dry_run } => {
                if *days == 0 {
                    return Err(ActionRpcError::InvalidField(
                        "prune days must be at least 1".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_MANAGE_PRUNE,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_MANAGE_PRUNE,
                        &ManagePruneRequest {
                            older_than: format!("{days}d"),
                            dry_run: *dry_run,
                            logs: false,
                            no_backup: false,
                        },
                    )?,
                })
            }
            Action::Track { keys } => {
                if keys.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "manage track requires at least one session key".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_MANAGE_TRACK,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_MANAGE_TRACK,
                        &ManageTrackRequest {
                            keys: keys.clone(),
                            all: false,
                        },
                    )?,
                })
            }
            Action::Untrack { keys, force } => {
                if keys.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "manage untrack requires at least one session key".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_MANAGE_UNTRACK,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_MANAGE_UNTRACK,
                        &ManageUntrackRequest {
                            keys: keys.clone(),
                            force: *force,
                            dry_run: false,
                            ..Default::default()
                        },
                    )?,
                })
            }
            Action::PracticeEdit {
                path,
                content,
                why,
                base_blob,
                proposal,
            } => {
                let path = validate_practice_rel_path(path)?;
                let why = validate_practice_why(why)?;
                let base_blob = base_blob.trim();
                if base_blob.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "practice edit requires non-empty base_blob".to_string(),
                    ));
                }
                if *proposal < 0 {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid proposal id {proposal}: expected >= 0"
                    )));
                }
                Ok(ActionRpc {
                    op: OP_PRACTICE_EDIT,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_PRACTICE_EDIT,
                        &PracticeEditRequest {
                            path: path.to_string(),
                            content: content.clone(),
                            why: why.to_string(),
                            base_blob: base_blob.to_string(),
                            proposal: *proposal,
                        },
                    )?,
                })
            }
            Action::PracticePropose {
                path,
                what,
                why,
                patch,
                base_blob,
            } => {
                let path = validate_practice_rel_path(path)?;
                let what = what.trim();
                if what.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "practice proposal requires a non-empty summary (what)".to_string(),
                    ));
                }
                if what.contains('\n') || what.contains('\r') {
                    return Err(ActionRpcError::InvalidField(
                        "practice proposal summary (what) must be one line".to_string(),
                    ));
                }
                let why = why.trim();
                if why.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "practice proposal requires a non-empty why".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_PRACTICE_PROPOSE,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_PRACTICE_PROPOSE,
                        &PracticeProposeRequest {
                            path: path.to_string(),
                            what: what.to_string(),
                            why: why.to_string(),
                            patch: patch.clone(),
                            base_blob: base_blob.trim().to_string(),
                        },
                    )?,
                })
            }
            Action::PracticeProposalAnswer { id, action, note } => {
                if *id < 1 {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid practice proposal id {id}: expected >= 1"
                    )));
                }
                let action = action.trim();
                if !matches!(
                    action,
                    PROPOSAL_ACTION_ACCEPT
                        | PROPOSAL_ACTION_DECLINE
                        | PROPOSAL_ACTION_COMMENT
                        | PROPOSAL_ACTION_WITHDRAW
                ) {
                    return Err(ActionRpcError::InvalidField(format!(
                        "invalid practice proposal action {action:?}: expected accept, decline, comment, or withdraw"
                    )));
                }
                let note = note.trim();
                if action == PROPOSAL_ACTION_COMMENT && note.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "practice proposal comment requires a non-empty note".to_string(),
                    ));
                }
                Ok(ActionRpc {
                    op: OP_PRACTICE_PROPOSAL_ANSWER,
                    target: RpcTarget::Local,
                    payload: encode_payload(
                        OP_PRACTICE_PROPOSAL_ANSWER,
                        &PracticeProposalAnswerRequest {
                            id: *id,
                            action: action.to_string(),
                            note: note.to_string(),
                        },
                    )?,
                })
            }
            Action::Spawn { request } => {
                crate::spawn::validate_spawn(request).map_err(ActionRpcError::InvalidField)?;
                Ok(ActionRpc {
                    op: OP_SPAWN,
                    target: host_target(&request.host)?,
                    payload: encode_payload(OP_SPAWN, request)?,
                })
            }
        }
    }
}

/// An `agent` command: its arguments, without the binary, optionally carrying the typed
/// [`Action`] it was built from.
///
/// When built via [`Command::from_action`] (or `commands::*`), [`Self::args`] is derived from
/// the [`Action`] at construction; editing [`Self::args`] afterwards does not update
/// [`Self::action`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub args: Vec<String>,
    action: Option<Action>,
}

impl Command {
    pub fn new<S: AsRef<str>>(args: &[S]) -> Command {
        Command {
            args: args.iter().map(|s| s.as_ref().to_string()).collect(),
            action: None,
        }
    }
    /// Builds a command from a typed [`Action`], deriving [`Self::args`] from it so the
    /// typed representation and CLI argv share one source of truth.
    pub fn from_action(action: Action) -> Command {
        let args = action.to_args();
        Command {
            args,
            action: Some(action),
        }
    }
    /// The typed action this command represents, if built by `commands::*` or
    /// [`Command::from_action`]. Editing [`Self::args`] directly does not update this value.
    pub fn action(&self) -> Option<&Action> {
        self.action.as_ref()
    }
    /// As a person would type it.
    pub fn line(&self) -> String {
        command_line(&self.args)
    }
}

/// What a command did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub command: Command,
    /// `None` if it didn't run or was killed by a signal.
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub elapsed_ms: u128,
    /// Why it couldn't start, or that it wasn't run (fixture mode).
    pub error: String,
}

impl Output {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }

    /// One line: the command and how it ended.
    pub fn summary(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) => self.error.clone(),
            (Some(c), true) => format!("exit {c}"),
            (None, true) => "killed".to_string(),
        };
        format!("{} → {end} ({}ms)", self.command.line(), self.elapsed_ms)
    }

    /// A short title: how it ended, and the start of the command.
    pub fn headline(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) if self.error.starts_with("not run") => "not run".to_string(),
            (_, false) => "couldn't run".to_string(),
            (Some(0), true) => "done".to_string(),
            (Some(c), true) => format!("failed (exit {c})"),
            (None, true) => "killed".to_string(),
        };
        format!("{end}: {}", crate::clip(&self.command.line(), 56))
    }

    /// Everything it printed, for a person.
    pub fn text(&self) -> String {
        let mut s = String::new();
        if !self.error.is_empty() {
            s.push_str(&self.error);
            s.push('\n');
        }
        if !self.stdout.trim().is_empty() {
            s.push_str(self.stdout.trim_end());
            s.push('\n');
        }
        if !self.stderr.trim().is_empty() {
            if !s.is_empty() {
                s.push('\n');
            }
            s.push_str(self.stderr.trim_end());
            s.push('\n');
        }
        if s.is_empty() {
            s.push_str("(no output)\n");
        }
        s
    }
}

/// An action a row offers, ready to run or off with why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Offer {
    Ready(Command),
    Off(String),
}

impl Offer {
    pub fn command(&self) -> Option<&Command> {
        match self {
            Offer::Ready(c) => Some(c),
            Offer::Off(_) => None,
        }
    }
    pub fn action(&self) -> Option<&Action> {
        self.command().and_then(Command::action)
    }
    pub fn why_off(&self) -> Option<&str> {
        match self {
            Offer::Ready(_) => None,
            Offer::Off(w) => Some(w),
        }
    }
}

/// A question asked before a destructive command runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirm {
    pub title: String,
    /// Names exactly what the command touches.
    pub body: String,
    /// The confirming button's text.
    pub yes: String,
    pub command: Command,
}

impl Confirm {
    pub fn action(&self) -> Option<&Action> {
        self.command.action()
    }
}

fn local_only(view: &View, host: usize, what: &str) -> Option<String> {
    let h = &view.hosts[host];
    if !is_local(view, host) {
        return Some(format!(
            "{what} works on this host only; {} is another host (run it there)",
            h.host
        ));
    }
    if !h.reachable {
        return Some(format!("{} didn't answer", h.host));
    }
    None
}

fn is_claude_or_agy(a: &AgentRow) -> bool {
    matches!(a.backend.as_str(), "claude" | "agy")
}

/// The agent's name as a command addresses it: `name`, or `name@host` on another host.
pub fn address(view: &View, host: usize, a: &AgentRow) -> String {
    if is_local(view, host) {
        a.name.clone()
    } else {
        format!("{}@{}", a.name, view.hosts[host].host)
    }
}

/// The actions of an agent's detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentOffers {
    pub resume: Offer,
    pub revive: Offer,
    pub cleanup: Offer,
    pub logs: Offer,
}

pub fn agent_offers(view: &View, host: usize, agent: usize) -> AgentOffers {
    let h = &view.hosts[host];
    let a = &h.agents[agent];
    let ended = a.status == "ended";
    let remote_host = (!is_local(view, host)).then(|| h.host.clone());
    let resume = if !h.reachable {
        Offer::Off(format!("{} didn't answer", h.host))
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to resume".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to resume", a.status))
    } else if a.adopted {
        Offer::Off("adopted: start its CLI in its session yourself".to_string())
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "resume continues claude and agy agents, not {}",
            a.backend
        ))
    } else if !a.resumable {
        Offer::Off("agent resume can't continue it (no session to resume)".to_string())
    } else {
        Offer::Ready(Command::from_action(Action::Resume {
            host: remote_host.clone(),
            agent: a.name.clone(),
        }))
    };
    let revive = if let Some(why) = local_only(view, host, "revive") {
        Offer::Off(why)
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to revive".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to revive", a.status))
    } else if a.adopted {
        Offer::Off("adopted: start its CLI in its session yourself".to_string())
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "revive continues claude and agy agents, not {}",
            a.backend
        ))
    } else {
        Offer::Ready(Command::from_action(Action::Revive {
            agent: a.name.clone(),
        }))
    };
    let cleanup = if !a.live {
        Offer::Off("departed: already cleaned up".to_string())
    } else {
        match local_only(view, host, "cleanup") {
            Some(why) => Offer::Off(why),
            None => Offer::Ready(Command::from_action(Action::Cleanup {
                agent: a.name.clone(),
            })),
        }
    };
    let logs = if h.reachable {
        Offer::Ready(Command::from_action(Action::Logs {
            host: remote_host,
            agent: a.name.clone(),
            lines: 40,
        }))
    } else {
        Offer::Off(format!("{} didn't answer", h.host))
    };
    AgentOffers {
        resume,
        revive,
        cleanup,
        logs,
    }
}

/// The question before `agent cleanup`, naming what goes and saying when it is running.
pub fn cleanup_confirm(view: &View, host: usize, agent: usize) -> Option<Confirm> {
    let offers = agent_offers(view, host, agent);
    let command = offers.cleanup.command()?.clone();
    let h = &view.hosts[host];
    let a = &h.agents[agent];
    let mut body = String::new();
    if a.live && a.status != "ended" {
        body.push_str(&format!(
            "{} is running now ({}). Cleanup asks it to exit and then kills its session.\n\n",
            a.name, a.status
        ));
    }
    if a.adopted {
        body.push_str(&format!(
            "{} is adopted: cleanup unregisters it and leaves its session running.\n",
            a.name
        ));
    } else {
        body.push_str(&format!("Kills session agent-{}.\n", a.name));
    }
    body.push_str(&format!(
        "Deletes {}'s record, state, files{}.\nIts logs stay.\n",
        a.name,
        if a.held > 0 {
            format!(" and {} held messages", a.held)
        } else {
            " and held messages".to_string()
        }
    ));
    let helpers: Vec<&str> = h
        .agents
        .iter()
        .filter(|c| c.live && (c.parent == a.name || c.parent == format!("{}@{}", a.name, h.host)))
        .map(|c| c.name.as_str())
        .collect();
    if !helpers.is_empty() {
        body.push_str(&format!(
            "\nIts helpers are not cleaned up with it: {}.\n",
            helpers.join(", ")
        ));
    }
    Some(Confirm {
        title: format!("Clean up {}?", a.name),
        body,
        yes: "Clean up".to_string(),
        command,
    })
}

/// Lists up to `max` names, then how many more.
fn name_list(names: &[String], max: usize) -> String {
    let mut s = String::new();
    for n in names.iter().take(max) {
        s.push_str("  ");
        s.push_str(n);
        s.push('\n');
    }
    if names.len() > max {
        s.push_str(&format!("  … and {} more\n", names.len() - max));
    }
    s
}

fn describe(view: &View, l: &SessionLine) -> String {
    let s = l.row(view);
    let title = if s.title.is_empty() {
        String::new()
    } else {
        format!("  {}", crate::clip(&s.title, 32))
    };
    format!(
        "{}:{} ({}){}",
        s.harness,
        crate::sessions::short_id(&s.session_id),
        s.state.as_str(),
        title
    )
}

/// The question before `agent manage untrack` of `lines`: only this host's sessions, not
/// those already untracked; running ones are named as running.
pub fn untrack_confirm(view: &View, lines: &[SessionLine], title: &str) -> Result<Confirm, String> {
    let mut keys = Vec::new();
    let mut names = Vec::new();
    let mut running = Vec::new();
    let mut elsewhere = 0;
    for l in lines {
        let s = l.row(view);
        if s.untracked {
            continue;
        }
        if !is_local(view, l.host) {
            elsewhere += 1;
            continue;
        }
        keys.push(s.key());
        if s.state == SessionState::Running {
            running.push(s.key());
            names.push(format!("RUNNING  {}", describe(view, l)));
        } else {
            names.push(describe(view, l));
        }
    }
    if keys.is_empty() {
        return Err(if elsewhere > 0 {
            "untracking works on this host only, and none of these are on it".to_string()
        } else {
            "nothing to stop tracking".to_string()
        });
    }
    let h = &view.hosts[crate::local_index(view)];
    let host = &h.host;
    // `agent manage untrack` takes a session's subagents with it.
    let named: std::collections::HashSet<&str> = lines
        .iter()
        .filter(|l| is_local(view, l.host))
        .map(|l| l.row(view).session_id.as_str())
        .collect();
    let subagents = h
        .sessions
        .iter()
        .filter(|s| {
            !s.untracked
                && !s.parent_session.is_empty()
                && named.contains(s.parent_session.as_str())
                && !named.contains(s.session_id.as_str())
        })
        .count();
    let mut body = format!(
        "Stops tracking {} session{} on {host}{}: they leave the session list (show untracked lists them again). Transcripts aren't deleted, and the harness can still resume them.\n\n",
        keys.len(),
        if keys.len() == 1 { "" } else { "s" },
        if subagents > 0 {
            format!(", and {subagents} subagent sessions with them")
        } else {
            String::new()
        }
    );
    if !running.is_empty() {
        body.push_str(&format!(
            "{} of them {} RUNNING now (marked below): a CLI holds {} open, and untracking {} needs --force.\n\n",
            running.len(),
            if running.len() == 1 { "is" } else { "are" },
            if running.len() == 1 { "it" } else { "them" },
            if running.len() == 1 { "it" } else { "them" },
        ));
    }
    // Running ones first, so a long list can't hide them past its cut.
    names.sort_by_key(|n| !n.starts_with("RUNNING"));
    body.push_str(&name_list(&names, 14));
    if elsewhere > 0 {
        body.push_str(&format!(
            "\n{elsewhere} on other hosts are left out: untracking works on this host only.\n"
        ));
    }
    // It refuses a running session unless told; the body above said they are running.
    let force = !running.is_empty();
    Ok(Confirm {
        title: title.to_string(),
        body,
        yes: "Stop tracking".to_string(),
        command: Command::from_action(Action::Untrack { keys, force }),
    })
}

/// The shown lines that "stop tracking all shown that aren't running" asks about, on every
/// host: [`untrack_confirm`] leaves out (and names) those of other hosts.
pub fn not_running(view: &View, lines: &[SessionLine]) -> Vec<SessionLine> {
    lines
        .iter()
        .filter(|l| {
            let s = l.row(view);
            s.state != SessionState::Running && !s.untracked
        })
        .copied()
        .collect()
}

/// `agent manage track` for the untracked sessions of this host among `lines`.
pub fn track(view: &View, lines: &[SessionLine]) -> Offer {
    let keys: Vec<String> = lines
        .iter()
        .filter(|l| is_local(view, l.host) && l.row(view).untracked)
        .map(|l| l.row(view).key())
        .collect();
    if keys.is_empty() {
        return Offer::Off("no untracked session of this host is selected".to_string());
    }
    Offer::Ready(Command::from_action(Action::Track { keys }))
}

/// `agent friction resolve`, which needs a note and an entry of this host still open.
pub fn friction_resolve(view: &View, host: usize, index: usize, note: &str) -> Offer {
    if let Some(why) = local_only(view, host, "resolving") {
        return Offer::Off(why);
    }
    let f = &view.hosts[host].friction[index];
    if !crate::friction::is_open(f) {
        return Offer::Off(format!("#{} is already resolved", f.id));
    }
    let note = note.trim();
    if note.is_empty() {
        return Offer::Off("write a note saying how it was resolved".to_string());
    }
    Offer::Ready(Command::from_action(Action::FrictionResolve {
        id: f.id,
        note: note.to_string(),
    }))
}

/// The question before resolving an entry linked to others, which resolves them too.
pub fn friction_confirm(
    view: &View,
    host: usize,
    index: usize,
    command: Command,
) -> Option<Confirm> {
    let f = &view.hosts[host].friction[index];
    if f.links.is_empty() {
        return None;
    }
    Some(Confirm {
        title: format!("Resolve #{}?", f.id),
        body: format!(
            "Resolves #{} \"{}\" on {}, and the entries linked to it: {}.\n",
            f.id,
            f.summary,
            view.hosts[host].host,
            f.links.join(", ")
        ),
        yes: "Resolve".to_string(),
        command,
    })
}

pub fn backup(view: &View) -> Offer {
    if view.hosts.is_empty() {
        return Offer::Off("no view read yet".to_string());
    }
    match local_only(view, crate::local_index(view), "backup") {
        Some(why) => Offer::Off(why),
        None => Offer::Ready(Command::from_action(Action::Backup)),
    }
}

pub fn prune_dry_run(days: u32) -> Command {
    Command::from_action(Action::Prune {
        days,
        dry_run: true,
    })
}

pub fn prune(days: u32) -> Command {
    Command::from_action(Action::Prune {
        days,
        dry_run: false,
    })
}

/// The question after a dry run, quoting what it said it would delete.
pub fn prune_confirm(view: &View, days: u32, dry_run_output: &str) -> Confirm {
    let host = view
        .hosts
        .get(crate::local_index(view))
        .map(|h| h.host.as_str())
        .unwrap_or("this host");
    let said = dry_run_output.trim();
    Confirm {
        title: format!("Prune data older than {days} days on {host}?"),
        body: format!(
            "The dry run says this would be deleted:\n\n{}\n",
            if said.is_empty() {
                "(it printed nothing)"
            } else {
                said
            }
        ),
        yes: "Prune".to_string(),
        command: prune(days),
    }
}

// --- practice ------------------------------------------------------------------------

fn validate_practice_rel_path(raw: &str) -> Result<&str, ActionRpcError> {
    let p = raw.trim();
    if p.is_empty()
        || p.starts_with('/')
        || p.starts_with('~')
        || p.contains('\\')
        || p.contains('\0')
        || p.split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(ActionRpcError::InvalidField(format!(
            "invalid practice store path {raw:?}: expected a clean relative path inside the store"
        )));
    }
    Ok(p)
}

fn validate_practice_why(raw: &str) -> Result<&str, ActionRpcError> {
    let why = raw.trim();
    if why.is_empty() {
        return Err(ActionRpcError::InvalidField(
            "practice edit requires a non-empty one-line why".to_string(),
        ));
    }
    if why.contains('\n') || why.contains('\r') {
        return Err(ActionRpcError::InvalidField(
            "practice edit why must be a single line".to_string(),
        ));
    }
    Ok(why)
}

/// Builds a typed `practice_edit` action (`OP_PRACTICE_EDIT`), validating the
/// path, one-line why, and non-empty `base_blob`.
pub fn practice_edit(
    path: &str,
    content: &str,
    why: &str,
    base_blob: &str,
    proposal: i64,
) -> Offer {
    let path = match validate_practice_rel_path(path) {
        Ok(p) => p,
        Err(e) => return Offer::Off(e.to_string()),
    };
    let why = match validate_practice_why(why) {
        Ok(w) => w,
        Err(e) => return Offer::Off(e.to_string()),
    };
    let base_blob = base_blob.trim();
    if base_blob.is_empty() {
        return Offer::Off("edit requires the file's base blob sha".to_string());
    }
    if proposal < 0 {
        return Offer::Off(format!("invalid proposal id {proposal}"));
    }
    Offer::Ready(Command::from_action(Action::PracticeEdit {
        path: path.to_string(),
        content: content.to_string(),
        why: why.to_string(),
        base_blob: base_blob.to_string(),
        proposal,
    }))
}

/// Builds a typed `practice_propose` action (`OP_PRACTICE_PROPOSE`).
pub fn practice_propose(path: &str, what: &str, why: &str, patch: &str, base_blob: &str) -> Offer {
    let path = match validate_practice_rel_path(path) {
        Ok(p) => p,
        Err(e) => return Offer::Off(e.to_string()),
    };
    let what = what.trim();
    if what.is_empty() {
        return Offer::Off("write a one-line summary of the proposal".to_string());
    }
    if what.contains('\n') || what.contains('\r') {
        return Offer::Off("proposal summary must be a single line".to_string());
    }
    let why = why.trim();
    if why.is_empty() {
        return Offer::Off("write why this change is proposed".to_string());
    }
    Offer::Ready(Command::from_action(Action::PracticePropose {
        path: path.to_string(),
        what: what.to_string(),
        why: why.to_string(),
        patch: patch.to_string(),
        base_blob: base_blob.trim().to_string(),
    }))
}

/// Builds a typed `practice_proposal_answer` action (`OP_PRACTICE_PROPOSAL_ANSWER`).
pub fn practice_proposal_answer(id: i64, action: &str, note: &str) -> Offer {
    if id < 1 {
        return Offer::Off(format!("invalid proposal id {id}"));
    }
    let action = action.trim();
    if !matches!(
        action,
        PROPOSAL_ACTION_ACCEPT
            | PROPOSAL_ACTION_DECLINE
            | PROPOSAL_ACTION_COMMENT
            | PROPOSAL_ACTION_WITHDRAW
    ) {
        return Offer::Off(format!(
            "invalid proposal action {action:?}: expected accept, decline, comment, or withdraw"
        ));
    }
    let note = note.trim();
    if action == PROPOSAL_ACTION_COMMENT && note.is_empty() {
        return Offer::Off("write a comment".to_string());
    }
    Offer::Ready(Command::from_action(Action::PracticeProposalAnswer {
        id,
        action: action.to_string(),
        note: note.to_string(),
    }))
}

/// Builds a typed `spawn` action (`OP_SPAWN`), validating `request` through
/// [`crate::spawn::validate_spawn`].
pub fn manager_spawn(request: &SpawnRequest) -> Offer {
    if let Err(err) = crate::spawn::validate_spawn(request) {
        return Offer::Off(err);
    }
    Offer::Ready(Command::from_action(Action::Spawn {
        request: Box::new(request.clone()),
    }))
}

// --- tasks & decisions ---------------------------------------------------------------

/// Honest provenance label for decision answers triggered from a UI: stages
/// `agent decide answer` in a clean display terminal (`agent stage`) without pressing Enter,
/// so a person presses Enter in a real terminal and the CLI decides person proof (never
/// `ui_direct` until UI proof exists).
pub const DECIDE_ANSWER_CLI_PERSON_NOTE: &str = "Stages the exact `agent decide answer` command in a clean terminal on this host's display without pressing Enter. Press Enter there to record with direct person proof (not ui_direct).";

/// Standard button offers for a selected task row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOffers {
    pub claim: Offer,
    pub release: Offer,
    pub unblock: Offer,
    pub to_review: Offer,
    pub done: Offer,
    pub cancel: Offer,
}

pub fn task_offers(view: &View, index: usize) -> TaskOffers {
    let t = &view.tasks[index];
    let unblock = if t.state == "blocked" {
        task_update_state(view, index, "unblock", "")
    } else {
        Offer::Off(format!("{} is {}, not blocked", t.id, t.state))
    };
    TaskOffers {
        claim: task_claim(view, index, ""),
        release: task_release(view, index, ""),
        unblock,
        to_review: task_update_state(view, index, "review", ""),
        done: task_update_state(view, index, "done", ""),
        cancel: task_update_state(view, index, "cancelled", ""),
    }
}

/// `agent task claim [--as=<owner>] -- <id>`: only for open tasks without open blocking decisions.
pub fn task_claim(view: &View, index: usize, as_owner: &str) -> Offer {
    let t = &view.tasks[index];
    if t.state != "open" {
        return Offer::Off(format!(
            "{} is {}: only open tasks can be claimed",
            t.id, t.state
        ));
    }
    let blocking = tasks::open_blocking_decisions(view, &t.id);
    if !blocking.is_empty() {
        let ids: Vec<&str> = blocking.iter().map(|d| d.id.as_str()).collect();
        return Offer::Off(format!("blocked by open decision(s): {}", ids.join(", ")));
    }
    let owner = as_owner.trim();
    Offer::Ready(Command::from_action(Action::TaskClaim {
        id: t.id.clone(),
        as_owner: (!owner.is_empty()).then(|| owner.to_string()),
    }))
}

/// `agent task update --release [--note=<note>] -- <id>`: clears ownership (moves `in_progress -> open`).
pub fn task_release(view: &View, index: usize, note: &str) -> Offer {
    let t = &view.tasks[index];
    if tasks::is_terminal(t) {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    if t.owner.is_empty() {
        return Offer::Off(format!("{} has no owner to release", t.id));
    }
    let note = note.trim();
    Offer::Ready(Command::from_action(Action::TaskRelease {
        id: t.id.clone(),
        note: (!note.is_empty()).then(|| note.to_string()),
    }))
}

/// `agent task update --state=<target> -- <id>` / `--unblock -- <id>` / `agent task done -- <id>`,
/// following the service state machine rules (`green`, `landed`, and `installed` require
/// their respective verification flows and are never offered as raw state flips).
pub fn task_update_state(view: &View, index: usize, target: &str, note: &str) -> Offer {
    let t = &view.tasks[index];
    let target = target.trim();
    if target.is_empty() {
        return Offer::Off("choose a target state".to_string());
    }
    if target == t.state {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    let prev = if t.prev_state.is_empty() {
        "open"
    } else {
        t.prev_state.as_str()
    };
    let note = note.trim();
    let note = (!note.is_empty()).then(|| note.to_string());
    let action = match (t.state.as_str(), target) {
        (_, "blocked") => {
            return Offer::Off("use block with a reason or decision to block a task".to_string());
        }
        (_, "green") => {
            return Offer::Off(format!(
                "moving to green requires the registered check (agent run --task {} <check>)",
                t.id
            ));
        }
        (_, "landed") => {
            return Offer::Off(format!(
                "landing requires local source verification (agent task update {} --state landed --cwd <dir>)",
                t.id
            ));
        }
        (_, "installed") => {
            return Offer::Off(
                "installed is recorded by host build containment checks".to_string(),
            );
        }
        ("blocked", dst) if dst == "unblock" || dst == prev => {
            let blocking = tasks::open_blocking_decisions(view, &t.id);
            if !blocking.is_empty() {
                let ids: Vec<&str> = blocking.iter().map(|d| d.id.as_str()).collect();
                return Offer::Off(format!(
                    "still blocked by open decision(s): {}",
                    ids.join(", ")
                ));
            }
            Action::TaskUnblock {
                id: t.id.clone(),
                note,
            }
        }
        ("blocked", "cancelled") => Action::TaskUpdateState {
            id: t.id.clone(),
            state: "cancelled".to_string(),
            note,
        },
        ("blocked", other) => {
            return Offer::Off(format!(
                "unblock {} first (restores {prev}) before moving to {other}",
                t.id
            ));
        }
        ("in_progress" | "review" | "green" | "landed" | "installed", "done") => Action::TaskDone {
            id: t.id.clone(),
            note,
        },
        ("open", "in_progress" | "cancelled")
        | ("in_progress", "open" | "review" | "cancelled")
        | ("review", "in_progress" | "cancelled")
        | ("green", "in_progress" | "review" | "cancelled")
        | ("landed", "in_progress")
        | ("done" | "cancelled", "open") => Action::TaskUpdateState {
            id: t.id.clone(),
            state: target.to_string(),
            note,
        },
        (from, to) => {
            return Offer::Off(format!("cannot move {} from {from} to {to}", t.id));
        }
    };
    Offer::Ready(Command::from_action(action))
}

/// `agent task block --reason=<reason> -- <id>`: blocks an active task with a manual reason.
pub fn task_block(view: &View, index: usize, reason: &str) -> Offer {
    let t = &view.tasks[index];
    if tasks::is_terminal(t) {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    if t.state == "blocked" {
        return Offer::Off(format!("{} is already blocked", t.id));
    }
    let reason = reason.trim();
    if reason.is_empty() {
        return Offer::Off("enter a reason for blocking".to_string());
    }
    Offer::Ready(Command::from_action(Action::TaskBlock {
        id: t.id.clone(),
        reason: reason.to_string(),
    }))
}

/// Confirmation before cancelling a task.
pub fn task_cancel_confirm(view: &View, index: usize, note: &str) -> Option<Confirm> {
    let command = task_update_state(view, index, "cancelled", note)
        .command()?
        .clone();
    let t = &view.tasks[index];
    let owner = if t.owner.is_empty() {
        String::new()
    } else {
        format!("\nOwner: {}", clean_line(&t.owner))
    };
    Some(Confirm {
        title: format!("Cancel {}?", clean_line(&t.id)),
        body: format!(
            "Cancels {} ({}): {}{owner}\n",
            clean_line(&t.id),
            clean_line(&t.state),
            clean_line(&t.title)
        ),
        yes: "Cancel task".to_string(),
        command,
    })
}

/// Builds the inner `agent decide answer [--option=<key>] -- <id> <text>` command that a
/// person runs in a real terminal (so proof is decided on the CLI's person path, never
/// `ui_direct`).
pub fn decide_answer_command(
    view: &View,
    index: usize,
    option: &str,
    text: &str,
) -> Result<Command, String> {
    let d = &view.decisions[index];
    if !decisions::is_open(d) {
        return Err(format!("{} is already {}", d.id, d.status));
    }
    let text = text.trim();
    if text.is_empty() {
        return Err("enter the operator's verbatim answer text".to_string());
    }
    let opt = option.trim();
    if !opt.is_empty() && !d.options.is_empty() && !d.options.iter().any(|o| o.key == opt) {
        let keys: Vec<&str> = d.options.iter().map(|o| o.key.as_str()).collect();
        return Err(format!(
            "unknown option {opt:?} (options: {})",
            keys.join(", ")
        ));
    }
    Ok(Command::from_action(Action::DecideAnswer {
        id: d.id.clone(),
        option: (!opt.is_empty()).then(|| opt.to_string()),
        text: text.to_string(),
    }))
}

/// `agent stage -- '<agent decide answer ...>'`: stages the exact CLI answer command in a
/// clean display terminal without pressing Enter, so the person presses Enter in a real
/// terminal and records with direct person proof.
///
/// Refuses (showing the reason and the manual command to type/copy) when the text cannot be
/// staged (`validate_stage_text`: multi-line, control/bidi chars, or over 4096 chars) or
/// when this host has no active display (`View::stage_display == Some(false)`).
pub fn decide_answer(view: &View, index: usize, option: &str, text: &str) -> Offer {
    let inner = match decide_answer_command(view, index, option, text) {
        Ok(c) => c,
        Err(why) => return Offer::Off(why),
    };
    let inner_line = inner.line();
    let d = &view.decisions[index];
    if let Err(err) = agent_manage::validate_stage_text(&inner_line) {
        let manual = if text.contains('\n') || text.contains('\r') {
            let opt = option.trim();
            let mut stdin_args = vec!["decide".to_string(), "answer".to_string()];
            if !opt.is_empty() {
                stdin_args.push(format!("--option={opt}"));
            }
            stdin_args.push("--stdin".to_string());
            stdin_args.push("--".to_string());
            stdin_args.push(d.id.clone());
            command_line(&stdin_args)
        } else {
            inner_line
        };
        return Offer::Off(format!(
            "cannot stage in a terminal ({err}); run in a terminal:\n{manual}"
        ));
    }
    if view.stage_display == Some(false) {
        return Offer::Off(format!(
            "no active display (no_display); copy and run in a terminal:\n{inner_line}"
        ));
    }
    let opt = option.trim();
    Offer::Ready(Command::from_action(Action::StageDecideAnswer {
        id: d.id.clone(),
        option: (!opt.is_empty()).then(|| opt.to_string()),
        text: text.trim().to_string(),
    }))
}

/// Confirmation before staging a decision answer in a display terminal.
pub fn decide_answer_confirm(
    view: &View,
    index: usize,
    option: &str,
    text: &str,
) -> Option<Confirm> {
    let command = decide_answer(view, index, option, text).command()?.clone();
    let inner_line = decide_answer_command(view, index, option, text)
        .ok()?
        .line();
    let d = &view.decisions[index];
    let mut body = format!(
        "Decision {} (kind={}, needs={}):\n{}\n\n",
        clean_line(&d.id),
        clean_line(&d.kind),
        clean_line(&d.needs),
        clean_line(&d.question)
    );
    let opt = option.trim();
    if !opt.is_empty() {
        body.push_str(&format!("Option: {}\n", clean_line(opt)));
    }
    body.push_str(&format!("Answer: {}\n", clean_line(text.trim())));
    body.push_str(&format!(
        "\nCommand staged in terminal (not entered):\n  {inner_line}\n"
    ));
    if !d.item_id.is_empty() && d.blocking {
        body.push_str(&format!(
            "\nLinked blocking task: {} (auto-unblocks when its last blocking decision closes).\n",
            clean_line(&d.item_id)
        ));
    }
    body.push_str(&format!("\n{DECIDE_ANSWER_CLI_PERSON_NOTE}\n"));
    Some(Confirm {
        title: format!("Stage answer for {} in a terminal?", clean_line(&d.id)),
        body,
        yes: "Stage in terminal".to_string(),
        command,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;
    use crate::sessions::{self, Filter, Order};

    fn v() -> View {
        fixture::view(fixture::default_now())
    }

    fn idx(v: &View, host: usize, name: &str) -> usize {
        v.hosts[host]
            .agents
            .iter()
            .position(|a| a.name == name)
            .unwrap()
    }

    #[test]
    fn agent_offers_follow_status_backend_and_host() {
        let v = v();
        let docs = agent_offers(&v, 0, idx(&v, 0, "lead-docs"));
        assert_eq!(
            docs.resume.command().unwrap().line(),
            "agent resume lead-docs"
        );
        assert_eq!(
            docs.revive.command().unwrap().line(),
            "agent revive lead-docs"
        );
        assert_eq!(
            docs.cleanup.command().unwrap().line(),
            "agent cleanup lead-docs"
        );
        assert_eq!(
            docs.logs.command().unwrap().line(),
            "agent logs lead-docs --lines 40"
        );

        let lead = agent_offers(&v, 0, idx(&v, 0, "lead"));
        assert_eq!(lead.resume.why_off(), Some("it is idle: nothing to resume"));
        assert!(
            lead.cleanup.command().is_some(),
            "offered, but the confirm says it runs"
        );

        let watcher = agent_offers(&v, 0, idx(&v, 0, "watcher"));
        assert!(watcher.revive.why_off().is_some());
        let mut v2 = v.clone();
        let np = idx(&v, 0, "notes-pane");
        v2.hosts[0].agents[np].status = "ended".into();
        let adopted = agent_offers(&v2, 0, np);
        assert!(adopted.resume.why_off().unwrap().contains("adopted"));
        assert!(adopted.revive.why_off().unwrap().contains("adopted"));

        // phone is another host: resume by name@host, the rest off with why.
        let ui = agent_offers(&v, 2, idx(&v, 2, "phone-shell-ui"));
        assert!(ui.resume.why_off().unwrap().contains("not kimi"));
        let shell = agent_offers(&v, 2, idx(&v, 2, "phone-shell"));
        assert!(shell.cleanup.why_off().unwrap().contains("this host only"));
        assert!(shell.revive.why_off().unwrap().contains("phone"));
        assert_eq!(
            shell.logs.command().unwrap().line(),
            "agent logs phone-shell@phone --lines 40"
        );
        let mut v2 = v.clone();
        v2.hosts[2].agents[1].backend = "claude".into();
        v2.hosts[2].agents[1].resumable = true;
        let ui = agent_offers(&v2, 2, 1);
        assert_eq!(
            ui.resume.command().unwrap().line(),
            "agent resume phone-shell-ui@phone"
        );
    }

    #[test]
    fn cleanup_confirm_names_what_goes() {
        let v = v();
        let c = cleanup_confirm(&v, 0, idx(&v, 0, "lead-gui")).unwrap();
        assert!(c.body.contains("running now (processing)"), "{}", c.body);
        assert!(c.body.contains("agent-lead-gui"));
        assert!(
            c.body
                .contains("helpers are not cleaned up with it: lead-gui-review")
        );
        let b = cleanup_confirm(&v, 0, idx(&v, 0, "builder")).unwrap();
        assert!(b.body.contains("3 held messages") && !b.body.contains("running now"));
        let n = cleanup_confirm(&v, 0, idx(&v, 0, "notes-pane")).unwrap();
        assert!(n.body.contains("leaves its session running"));
        assert!(cleanup_confirm(&v, 2, 0).is_none(), "another host");
    }

    #[test]
    fn untrack_says_running_and_leaves_other_hosts_out() {
        let v = v();
        let ls = sessions::lines(&v, &Filter::default(), &Order::default());
        let running: Vec<SessionLine> = ls
            .iter()
            .filter(|l| l.row(&v).state == SessionState::Running)
            .copied()
            .collect();
        let c = untrack_confirm(&v, &running, "Stop tracking 1?").unwrap();
        assert!(c.body.contains("RUNNING now"), "{}", c.body);
        assert!(c.body.contains("on other hosts are left out"));
        assert_eq!(&c.command.args[..3], ["manage", "untrack", "--force"]);
        assert!(c.command.args[3..].iter().all(|k| k.contains(':')));

        let nr = not_running(&v, &ls);
        assert!(
            nr.iter().any(|l| l.host == 2),
            "other hosts are asked about too"
        );
        let c = untrack_confirm(&v, &nr, "x").unwrap();
        assert!(!c.body.contains("RUNNING"));
        assert!(c.body.contains("on other hosts are left out"));
        assert!(!c.command.args.contains(&"--force".to_string()));
        assert_eq!(
            c.command.args.len() - 2,
            nr.iter().filter(|l| l.host == 0).count()
        );

        // A parent alone takes its subagents along, and says so.
        let parent: Vec<SessionLine> = ls
            .iter()
            .filter(|l| l.host == 0 && l.row(&v).usage_with_subagents.is_some())
            .filter(|l| l.row(&v).state != SessionState::Running)
            .take(1)
            .copied()
            .collect();
        let c = untrack_confirm(&v, &parent, "x").unwrap();
        assert!(c.body.contains("subagent sessions with them"), "{}", c.body);

        let remote: Vec<SessionLine> = ls.iter().filter(|l| l.host == 2).copied().collect();
        assert!(
            untrack_confirm(&v, &remote, "x")
                .unwrap_err()
                .contains("this host only")
        );
    }

    #[test]
    fn track_takes_untracked_ones() {
        let v = v();
        let f = Filter {
            show_untracked: true,
            ..Filter::default()
        };
        let ls = sessions::lines(&v, &f, &Order::default());
        let Offer::Ready(c) = track(&v, &ls) else {
            panic!()
        };
        assert_eq!(c.args[1], "track");
        assert!(track(&v, &ls[..0]).why_off().is_some());
    }

    #[test]
    fn friction_resolve_needs_a_note_and_says_links() {
        let v = v();
        let i34 = v.hosts[0].friction.iter().position(|f| f.id == 34).unwrap();
        assert!(friction_resolve(&v, 0, i34, " ").why_off().is_some());
        let Offer::Ready(c) = friction_resolve(&v, 0, i34, "fixed in abc") else {
            panic!()
        };
        assert_eq!(c.line(), "agent friction resolve 34 --note 'fixed in abc'");
        let q = friction_confirm(&v, 0, i34, c).unwrap();
        assert!(q.body.contains("4@phone"));
        assert!(friction_resolve(&v, 2, 0, "x").why_off().is_some());
        let i21 = v.hosts[0].friction.iter().position(|f| f.id == 21).unwrap();
        assert!(
            friction_resolve(&v, 0, i21, "x")
                .why_off()
                .unwrap()
                .contains("already")
        );
    }

    #[test]
    fn prune_runs_dry_first() {
        assert_eq!(
            prune_dry_run(30).line(),
            "agent manage prune --older-than 30d --dry-run"
        );
        let c = prune_confirm(&v(), 30, "would delete 12 rows\n");
        assert!(c.body.contains("would delete 12 rows"));
        assert_eq!(c.command.line(), "agent manage prune --older-than 30d");
        assert_eq!(
            backup(&v()).command().unwrap().line(),
            "agent manage backup"
        );
    }

    #[test]
    fn task_offers_cover_claim_release_update_state_and_block() {
        let v = v();
        let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();

        // Open, unblocked task can be claimed, blocked, or moved to in_progress/cancelled.
        let open_i = find_t("hub-t3");
        assert_eq!(
            task_claim(&v, open_i, "").command().unwrap().line(),
            "agent task claim -- hub-t3"
        );
        assert_eq!(
            task_claim(&v, open_i, "builder@hub")
                .command()
                .unwrap()
                .line(),
            "agent task claim --as=builder@hub -- hub-t3"
        );
        assert!(
            task_release(&v, open_i, "")
                .why_off()
                .unwrap()
                .contains("no owner")
        );
        assert!(
            task_block(&v, open_i, " ")
                .why_off()
                .unwrap()
                .contains("reason")
        );
        assert_eq!(
            task_block(&v, open_i, "waiting on upstream")
                .command()
                .unwrap()
                .line(),
            "agent task block '--reason=waiting on upstream' -- hub-t3"
        );

        // In-progress task can be released, moved to review, done, or blocked, not claimed.
        let prog_i = find_t("hub-t2");
        assert!(
            task_claim(&v, prog_i, "")
                .why_off()
                .unwrap()
                .contains("in_progress")
        );
        assert_eq!(
            task_release(&v, prog_i, "handing off")
                .command()
                .unwrap()
                .line(),
            "agent task update --release '--note=handing off' -- hub-t2"
        );
        assert_eq!(
            task_update_state(&v, prog_i, "review", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --state=review -- hub-t2"
        );
        assert_eq!(
            task_update_state(&v, prog_i, "done", "shipped")
                .command()
                .unwrap()
                .line(),
            "agent task done --note=shipped -- hub-t2"
        );
        // Raw green / landed / installed state flips are refused with guidance.
        assert!(
            task_update_state(&v, prog_i, "green", "")
                .why_off()
                .unwrap()
                .contains("agent run --task")
        );
        assert!(
            task_update_state(&v, prog_i, "landed", "")
                .why_off()
                .unwrap()
                .contains("--cwd")
        );
        assert!(
            task_update_state(&v, prog_i, "installed", "")
                .why_off()
                .unwrap()
                .contains("containment")
        );

        // Blocked task with open blocking decision refuses unblock until decision closes.
        let blk_i = find_t("hub-t4");
        assert!(
            task_update_state(&v, blk_i, "unblock", "")
                .why_off()
                .unwrap()
                .contains("hub-d1")
        );
        // Removing the open blocking decision allows --unblock.
        let mut v_unblocked = v.clone();
        v_unblocked.decisions.retain(|d| d.id != "hub-d1");
        assert_eq!(
            task_update_state(&v_unblocked, blk_i, "unblock", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --unblock -- hub-t4"
        );

        // Done task can be reopened to open, not released or blocked.
        let done_i = find_t("hub-t5");
        assert_eq!(
            task_update_state(&v, done_i, "open", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --state=open -- hub-t5"
        );
        assert!(
            task_block(&v, done_i, "x")
                .why_off()
                .unwrap()
                .contains("done")
        );
        assert!(task_cancel_confirm(&v, prog_i, "").is_some());

        // Free text starting with `-` / `--` uses `--flag=<v>` and `--` before positionals.
        let dash_block = task_block(&v, open_i, "--help").command().unwrap().clone();
        assert_eq!(
            dash_block.args,
            vec!["task", "block", "--reason=--help", "--", "hub-t3"]
        );
        let dash_note = task_update_state(&v, prog_i, "review", "-weird")
            .command()
            .unwrap()
            .clone();
        assert_eq!(
            dash_note.args,
            vec![
                "task",
                "update",
                "--state=review",
                "--note=-weird",
                "--",
                "hub-t2"
            ]
        );
    }

    #[test]
    fn decide_answer_stages_in_terminal_and_refuses_unstageable_or_no_display() {
        let mut v = v();
        let d1 = v.decisions.iter().position(|d| d.id == "hub-d1").unwrap();
        assert!(decide_answer(&v, d1, "A", " ").why_off().is_some());
        assert!(
            decide_answer(&v, d1, "Z", "pick Z")
                .why_off()
                .unwrap()
                .contains("unknown option")
        );

        // Ready offer stages `agent decide answer --option=A -- hub-d1 'Ship edges first.'`
        // via `agent stage -- <line>`.
        let Offer::Ready(cmd) = decide_answer(&v, d1, "A", "Ship edges first.") else {
            panic!("expected ready stage offer");
        };
        assert_eq!(cmd.args[0], "stage");
        assert_eq!(cmd.args[1], "--");
        assert_eq!(
            cmd.args[2],
            "agent decide answer --option=A -- hub-d1 'Ship edges first.'"
        );
        // Never smuggles a fake ui_direct or relay flag.
        assert!(
            !cmd.args
                .iter()
                .any(|a| a.contains("ui_direct") || a.contains("relayed"))
        );

        // Answer text that looks like a flag (`--relayed-from=hub:42`) stays strictly after `--`.
        let inner = decide_answer_command(&v, d1, "A", "--relayed-from=hub:42").unwrap();
        assert_eq!(
            inner.args,
            vec![
                "decide",
                "answer",
                "--option=A",
                "--",
                "hub-d1",
                "--relayed-from=hub:42"
            ]
        );
        let Offer::Ready(staged_dash) = decide_answer(&v, d1, "A", "--relayed-from=hub:42") else {
            panic!("expected ready stage offer for dash text");
        };
        assert_eq!(
            staged_dash.args[2],
            "agent decide answer --option=A -- hub-d1 --relayed-from=hub:42"
        );

        // Shell metacharacters and single quotes in the answer are POSIX-quoted inside the
        // staged command line so pressing Enter in a shell cannot execute them.
        let Offer::Ready(staged_shell) = decide_answer(&v, d1, "A", "it's $(rm -rf /); `id`")
        else {
            panic!("expected ready stage offer for shell metacharacters");
        };
        assert_eq!(
            staged_shell.args[2],
            "agent decide answer --option=A -- hub-d1 'it'\\''s $(rm -rf /); `id`'"
        );

        let c = decide_answer_confirm(&v, d1, "A", "Ship edges first.").unwrap();
        assert!(c.title.contains("Stage answer"), "{}", c.title);
        assert_eq!(c.yes, "Stage in terminal");
        assert!(c.body.contains("not ui_direct"), "{}", c.body);
        assert!(c.body.contains("not entered"), "{}", c.body);
        assert!(c.body.contains("hub-t4"), "{}", c.body);

        // Multi-line text cannot be staged: off with reason + manual --stdin command.
        let ml = decide_answer(&v, d1, "A", "line 1\nline 2");
        let why = ml.why_off().expect("multi-line must not stage");
        assert!(why.contains("single line"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A --stdin -- hub-d1"),
            "{why}"
        );

        // Text exceeding agent stage's 4096-char limit cannot be staged: off with reason + cmd.
        let long_text = "x".repeat(4100);
        let over = decide_answer(&v, d1, "A", &long_text);
        let why = over.why_off().expect("over-4096 must not stage");
        assert!(why.contains("4096"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A -- hub-d1"),
            "{why}"
        );

        // Bidi/control chars cannot be staged.
        let bidi = decide_answer(&v, d1, "A", "ok\u{202E}bad");
        assert!(bidi.why_off().unwrap().contains("U+202E"));

        // No active display (`stage_display == Some(false)`): off, showing the command to copy.
        v.stage_display = Some(false);
        let nd = decide_answer(&v, d1, "A", "Ship edges first.");
        let why = nd.why_off().expect("no_display must disable staging");
        assert!(why.contains("no_display"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A -- hub-d1 'Ship edges first.'"),
            "{why}"
        );

        let d3 = v.decisions.iter().position(|d| d.id == "hub-d3").unwrap();
        assert!(
            decide_answer(&v, d3, "", "again")
                .why_off()
                .unwrap()
                .contains("already answered")
        );
    }

    #[test]
    fn departed_agent_offers_disable_mutations_and_ignore_departed_helpers() {
        let mut v = fixture::view(fixture::default_now());
        v.hosts[0].agents.push(AgentRow {
            name: "gone-helper".into(),
            parent: "lead".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-04T10:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: true, // even if set, departed must refuse resume
            ..Default::default()
        });
        let dep_idx = v.hosts[0].agents.len() - 1;
        let offers = agent_offers(&v, 0, dep_idx);
        assert!(offers.resume.why_off().unwrap().contains("departed"));
        assert!(offers.revive.why_off().unwrap().contains("departed"));
        assert!(offers.cleanup.why_off().unwrap().contains("departed"));
        assert!(offers.logs.command().is_some());
        assert!(cleanup_confirm(&v, 0, dep_idx).is_none());

        // Cleanup confirm for `lead` must NOT list departed `gone-helper` among active helpers.
        let lead_idx = v.hosts[0]
            .agents
            .iter()
            .position(|a| a.name == "lead")
            .unwrap();
        let confirm = cleanup_confirm(&v, 0, lead_idx).unwrap();
        assert!(
            !confirm.body.contains("gone-helper"),
            "departed helper leaked into cleanup confirm: {}",
            confirm.body
        );
    }

    fn assert_action(cmd: &Command, expected: Action) {
        assert_eq!(cmd.action(), Some(&expected));
        assert_eq!(expected.to_command(), *cmd);
    }

    #[test]
    fn typed_actions_cover_every_offer_confirm_and_builder_with_round_trip_args() {
        let v = v();
        assert_eq!(Command::new(&["list"]).action(), None);
        assert_eq!(Offer::Off("nope".into()).action(), None);

        // 1. Agent offers (local + remote) + cleanup_confirm.
        let docs = agent_offers(&v, 0, idx(&v, 0, "lead-docs"));
        assert_action(
            docs.resume.command().unwrap(),
            Action::Resume {
                host: None,
                agent: "lead-docs".into(),
            },
        );
        assert_action(
            docs.revive.command().unwrap(),
            Action::Revive {
                agent: "lead-docs".into(),
            },
        );
        assert_action(
            docs.cleanup.command().unwrap(),
            Action::Cleanup {
                agent: "lead-docs".into(),
            },
        );
        assert_action(
            docs.logs.command().unwrap(),
            Action::Logs {
                host: None,
                agent: "lead-docs".into(),
                lines: 40,
            },
        );
        let cc = cleanup_confirm(&v, 0, idx(&v, 0, "lead-docs")).unwrap();
        assert_action(
            &cc.command,
            Action::Cleanup {
                agent: "lead-docs".into(),
            },
        );
        assert_eq!(cc.action(), docs.cleanup.action());

        let mut v_remote = v.clone();
        v_remote.hosts[2].agents[1].backend = "claude".into();
        v_remote.hosts[2].agents[1].resumable = true;
        let remote_o = agent_offers(&v_remote, 2, 1);
        assert_action(
            remote_o.resume.command().unwrap(),
            Action::Resume {
                host: Some("phone".into()),
                agent: "phone-shell-ui".into(),
            },
        );
        assert_action(
            remote_o.logs.command().unwrap(),
            Action::Logs {
                host: Some("phone".into()),
                agent: "phone-shell-ui".into(),
                lines: 40,
            },
        );
        assert_eq!(
            remote_o.resume.action().unwrap().to_command().line(),
            "agent resume phone-shell-ui@phone"
        );
        assert_eq!(
            remote_o.logs.action().unwrap().to_command().line(),
            "agent logs phone-shell-ui@phone --lines 40"
        );

        // 2. Sessions: untrack_confirm (with & without --force) and track.
        let ls = sessions::lines(&v, &Filter::default(), &Order::default());
        let running: Vec<SessionLine> = ls
            .iter()
            .filter(|l| l.row(&v).state == SessionState::Running)
            .copied()
            .collect();
        let uc_force = untrack_confirm(&v, &running, "Stop?").unwrap();
        let Some(Action::Untrack {
            keys: force_keys,
            force: true,
        }) = uc_force.action().cloned()
        else {
            panic!("expected force untrack action: {:?}", uc_force.action());
        };
        assert!(!force_keys.is_empty());
        assert_action(
            &uc_force.command,
            Action::Untrack {
                keys: force_keys,
                force: true,
            },
        );

        let nr = not_running(&v, &ls);
        let uc_plain = untrack_confirm(&v, &nr, "Stop?").unwrap();
        let Some(Action::Untrack {
            keys: plain_keys,
            force: false,
        }) = uc_plain.action().cloned()
        else {
            panic!("expected plain untrack action: {:?}", uc_plain.action());
        };
        assert!(!plain_keys.is_empty());
        assert_action(
            &uc_plain.command,
            Action::Untrack {
                keys: plain_keys,
                force: false,
            },
        );

        let untracked_ls = sessions::lines(
            &v,
            &Filter {
                show_untracked: true,
                ..Filter::default()
            },
            &Order::default(),
        );
        let tr = track(&v, &untracked_ls);
        let Some(Action::Track { keys: track_keys }) = tr.action().cloned() else {
            panic!("expected track action: {:?}", tr.action());
        };
        assert!(!track_keys.is_empty());
        assert_action(tr.command().unwrap(), Action::Track { keys: track_keys });

        // 3. Friction resolve + friction_confirm.
        let i34 = v.hosts[0].friction.iter().position(|f| f.id == 34).unwrap();
        let fr = friction_resolve(&v, 0, i34, "  fixed in abc  ");
        assert_action(
            fr.command().unwrap(),
            Action::FrictionResolve {
                id: 34,
                note: "fixed in abc".into(),
            },
        );
        let fc = friction_confirm(&v, 0, i34, fr.command().unwrap().clone()).unwrap();
        assert_action(
            &fc.command,
            Action::FrictionResolve {
                id: 34,
                note: "fixed in abc".into(),
            },
        );
        assert_eq!(fc.action(), fr.action());

        // 4. Backup, prune_dry_run, prune, prune_confirm.
        let bk = backup(&v);
        assert_action(bk.command().unwrap(), Action::Backup);
        assert_eq!(
            bk.action().unwrap().to_command().line(),
            "agent manage backup"
        );

        let pd = prune_dry_run(30);
        assert_action(
            &pd,
            Action::Prune {
                days: 30,
                dry_run: true,
            },
        );
        let pr = prune(30);
        assert_action(
            &pr,
            Action::Prune {
                days: 30,
                dry_run: false,
            },
        );
        let pc = prune_confirm(&v, 30, "rows");
        assert_action(
            &pc.command,
            Action::Prune {
                days: 30,
                dry_run: false,
            },
        );
        assert_eq!(pc.action(), pr.action());

        // 5. Tasks: task_offers, claim, release (with & without note), unblock, done,
        //    update_state (including blocked -> cancelled), block, cancel_confirm.
        let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();
        let open_i = find_t("hub-t3");
        let prog_i = find_t("hub-t2");
        let blk_i = find_t("hub-t4");

        let open_offers = task_offers(&v, open_i);
        assert_action(
            open_offers.claim.command().unwrap(),
            Action::TaskClaim {
                id: "hub-t3".into(),
                as_owner: None,
            },
        );
        assert_action(
            open_offers.cancel.command().unwrap(),
            Action::TaskUpdateState {
                id: "hub-t3".into(),
                state: "cancelled".into(),
                note: None,
            },
        );

        let prog_offers = task_offers(&v, prog_i);
        assert_action(
            prog_offers.release.command().unwrap(),
            Action::TaskRelease {
                id: "hub-t2".into(),
                note: None,
            },
        );
        assert_action(
            prog_offers.to_review.command().unwrap(),
            Action::TaskUpdateState {
                id: "hub-t2".into(),
                state: "review".into(),
                note: None,
            },
        );
        assert_action(
            prog_offers.done.command().unwrap(),
            Action::TaskDone {
                id: "hub-t2".into(),
                note: None,
            },
        );
        assert_action(
            prog_offers.cancel.command().unwrap(),
            Action::TaskUpdateState {
                id: "hub-t2".into(),
                state: "cancelled".into(),
                note: None,
            },
        );

        assert_action(
            task_claim(&v, open_i, " builder@hub ").command().unwrap(),
            Action::TaskClaim {
                id: "hub-t3".into(),
                as_owner: Some("builder@hub".into()),
            },
        );
        assert_action(
            task_release(&v, prog_i, " handing off ").command().unwrap(),
            Action::TaskRelease {
                id: "hub-t2".into(),
                note: Some("handing off".into()),
            },
        );
        assert_action(
            task_update_state(&v, prog_i, "done", "shipped")
                .command()
                .unwrap(),
            Action::TaskDone {
                id: "hub-t2".into(),
                note: Some("shipped".into()),
            },
        );
        assert_action(
            task_block(&v, open_i, "waiting on upstream")
                .command()
                .unwrap(),
            Action::TaskBlock {
                id: "hub-t3".into(),
                reason: "waiting on upstream".into(),
            },
        );
        let tcc = task_cancel_confirm(&v, prog_i, "superseded").unwrap();
        assert_action(
            &tcc.command,
            Action::TaskUpdateState {
                id: "hub-t2".into(),
                state: "cancelled".into(),
                note: Some("superseded".into()),
            },
        );

        // Blocked -> cancelled (even while a blocking decision is open) + unblock once cleared.
        assert_action(
            task_update_state(&v, blk_i, "cancelled", "dropped")
                .command()
                .unwrap(),
            Action::TaskUpdateState {
                id: "hub-t4".into(),
                state: "cancelled".into(),
                note: Some("dropped".into()),
            },
        );
        let mut v_unblk = v.clone();
        v_unblk.decisions.retain(|d| d.id != "hub-d1");
        let unblk_offers = task_offers(&v_unblk, blk_i);
        assert_action(
            unblk_offers.unblock.command().unwrap(),
            Action::TaskUnblock {
                id: "hub-t4".into(),
                note: None,
            },
        );
        let tu = task_update_state(&v_unblk, blk_i, "unblock", "ready");
        assert_action(
            tu.command().unwrap(),
            Action::TaskUnblock {
                id: "hub-t4".into(),
                note: Some("ready".into()),
            },
        );
        assert_eq!(
            tu.action().unwrap().to_command().line(),
            "agent task update --unblock --note=ready -- hub-t4"
        );

        // 6. Decisions: decide_answer_command, decide_answer, decide_answer_confirm.
        let d1 = v.decisions.iter().position(|d| d.id == "hub-d1").unwrap();
        let dac = decide_answer_command(&v, d1, "A", "Ship edges first.").unwrap();
        assert_action(
            &dac,
            Action::DecideAnswer {
                id: "hub-d1".into(),
                option: Some("A".into()),
                text: "Ship edges first.".into(),
            },
        );
        let da = decide_answer(&v, d1, "A", "it's $(rm -rf /); `id`");
        assert_action(
            da.command().unwrap(),
            Action::StageDecideAnswer {
                id: "hub-d1".into(),
                option: Some("A".into()),
                text: "it's $(rm -rf /); `id`".into(),
            },
        );
        let daconf = decide_answer_confirm(&v, d1, "", "Ship it").unwrap();
        assert_action(
            &daconf.command,
            Action::StageDecideAnswer {
                id: "hub-d1".into(),
                option: None,
                text: "Ship it".into(),
            },
        );
    }

    #[test]
    fn output_formats_ok_summary_headline_and_text() {
        let cmd = Command::new(&["manage", "backup"]);
        let ok = Output {
            command: cmd.clone(),
            code: Some(0),
            stdout: "saved\n".into(),
            stderr: String::new(),
            elapsed_ms: 12,
            error: String::new(),
        };
        assert!(ok.ok());
        assert_eq!(ok.summary(), "agent manage backup → exit 0 (12ms)");
        assert_eq!(ok.headline(), "done: agent manage backup");
        assert_eq!(ok.text(), "saved\n");

        let fail = Output {
            command: cmd.clone(),
            code: Some(2),
            stdout: "out\n".into(),
            stderr: "err\n".into(),
            elapsed_ms: 5,
            error: String::new(),
        };
        assert!(!fail.ok());
        assert_eq!(fail.summary(), "agent manage backup → exit 2 (5ms)");
        assert_eq!(fail.headline(), "failed (exit 2): agent manage backup");
        assert_eq!(fail.text(), "out\n\nerr\n");

        let killed = Output {
            command: cmd.clone(),
            code: None,
            stdout: String::new(),
            stderr: String::new(),
            elapsed_ms: 3,
            error: String::new(),
        };
        assert!(!killed.ok());
        assert_eq!(killed.summary(), "agent manage backup → killed (3ms)");
        assert_eq!(killed.headline(), "killed: agent manage backup");
        assert_eq!(killed.text(), "(no output)\n");

        let not_run = Output {
            command: cmd.clone(),
            code: None,
            stdout: String::new(),
            stderr: String::new(),
            elapsed_ms: 0,
            error: "not run: fixture".into(),
        };
        assert!(!not_run.ok());
        assert_eq!(not_run.headline(), "not run: agent manage backup");
        assert_eq!(not_run.text(), "not run: fixture\n");

        let cant_run = Output {
            command: cmd,
            code: None,
            stdout: String::new(),
            stderr: String::new(),
            elapsed_ms: 1,
            error: "couldn't run agent: ENOENT".into(),
        };
        assert!(!cant_run.ok());
        assert_eq!(cant_run.headline(), "couldn't run: agent manage backup");
        assert_eq!(
            cant_run.summary(),
            "agent manage backup → couldn't run agent: ENOENT (1ms)"
        );
    }

    #[test]
    fn action_to_rpc_covers_every_variant_and_round_trips() {
        use agent_wire::{
            CleanupRequest, ControlRequest, FrictionResolveRequest, LogsRequest,
            ManageBackupRequest, ManagePruneRequest, ManageTrackRequest, ManageUntrackRequest,
            OP_CLEANUP, OP_FRICTION_RESOLVE, OP_LOGS, OP_MANAGE_BACKUP, OP_MANAGE_PRUNE,
            OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_RESPOND, OP_RESUME, OP_REVIVE, OP_STAGE,
            OP_TASKS, RESPONSE_APPROVE, RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY,
            RespondRequest, ResumeRequest, ReviveRequest, STAGE_STAGE, StageRequest, TaskAction,
            TaskBlockRequest, TaskClaimRequest, TaskDoneRequest, TaskRequest, TaskState,
            TaskUpdateRequest,
        };

        let samples = vec![
            Action::Resume {
                host: None,
                agent: "lead".into(),
            },
            Action::Resume {
                host: Some("laptop-2".into()),
                agent: "worker".into(),
            },
            Action::Revive {
                agent: "lead".into(),
            },
            Action::Cleanup {
                agent: "worker".into(),
            },
            Action::Logs {
                host: Some("laptop-2".into()),
                agent: "worker".into(),
                lines: 40,
            },
            Action::Respond {
                host: None,
                agent: "lead".into(),
                response: RESPONSE_APPROVE.into(),
                expect_tool: Some("Bash".into()),
            },
            Action::Respond {
                host: Some("laptop-2".into()),
                agent: "worker".into(),
                response: RESPONSE_DENY.into(),
                expect_tool: Some("Edit".into()),
            },
            Action::Respond {
                host: None,
                agent: "lead".into(),
                response: RESPONSE_APPROVE_ALWAYS.into(),
                expect_tool: None,
            },
            Action::Respond {
                host: None,
                agent: "lead".into(),
                response: RESPONSE_DELIVER.into(),
                expect_tool: None,
            },
            Action::Untrack {
                keys: vec!["claude:abc".into()],
                force: true,
            },
            Action::Track {
                keys: vec!["claude:abc".into()],
            },
            Action::FrictionResolve {
                id: 7,
                note: "fixed".into(),
            },
            Action::FrictionResolveLinked { id: 7 },
            Action::Backup,
            Action::Prune {
                days: 30,
                dry_run: true,
            },
            Action::TaskClaim {
                id: "hub-t1".into(),
                as_owner: Some("worker@hub".into()),
            },
            Action::TaskRelease {
                id: "hub-t1".into(),
                note: Some("handing off".into()),
            },
            Action::TaskUnblock {
                id: "hub-t1".into(),
                note: None,
            },
            Action::TaskDone {
                id: "hub-t1".into(),
                note: Some("verified".into()),
            },
            Action::TaskUpdateState {
                id: "hub-t1".into(),
                state: "review".into(),
                note: Some("ready".into()),
            },
            Action::TaskNote {
                id: "hub-t1".into(),
                note: "progress update".into(),
            },
            Action::TaskBlock {
                id: "hub-t1".into(),
                reason: "waiting on spec".into(),
            },
            Action::DecideAnswer {
                id: "hub-d1".into(),
                option: Some("A".into()),
                text: "Ship it".into(),
            },
            Action::StageDecideAnswer {
                id: "hub-d1".into(),
                option: Some("A".into()),
                text: "Ship it".into(),
            },
            Action::Spawn {
                request: Box::new(SpawnRequest {
                    name: "claude-1".into(),
                    host: Some("h2".into()),
                    backend: "claude".into(),
                    model: Some("opus".into()),
                    effort: Some("high".into()),
                    cwd: Some("~/dev".into()),
                    task_id: Some("h1-t42".into()),
                    message: Some("please review".into()),
                }),
            },
        ];

        for (i, action) in samples.iter().enumerate() {
            // Exhaustive match so any new Action variant must be covered here.
            match action {
                Action::Resume { host, agent } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_RESUME);
                    assert_eq!(
                        rpc.target,
                        host.as_ref()
                            .map_or(RpcTarget::Local, |h| RpcTarget::Host(h.clone()))
                    );
                    let decoded: ResumeRequest =
                        serde_json::from_value(rpc.payload.clone()).unwrap();
                    assert_eq!(
                        decoded,
                        ResumeRequest {
                            agent: agent.clone(),
                            resumed_by: String::new(),
                        }
                    );
                    let ctrl = ControlRequest {
                        id: i as u64 + 1,
                        op: rpc.to_control_op(),
                    };
                    assert_eq!(
                        serde_json::from_str::<ControlRequest>(
                            &serde_json::to_string(&ctrl).unwrap()
                        )
                        .unwrap(),
                        ctrl
                    );
                }
                Action::Revive { agent } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_REVIVE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: ReviveRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        ReviveRequest {
                            agent: agent.clone(),
                            ..Default::default()
                        }
                    );
                }
                Action::Cleanup { agent } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_CLEANUP);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: CleanupRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        CleanupRequest {
                            agent: agent.clone(),
                            cleaned_by: String::new(),
                        }
                    );
                }
                Action::Logs { host, agent, lines } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_LOGS);
                    assert_eq!(
                        rpc.target,
                        host.as_ref()
                            .map_or(RpcTarget::Local, |h| RpcTarget::Host(h.clone()))
                    );
                    let decoded: LogsRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        LogsRequest {
                            agent: agent.clone(),
                            lines: *lines as i64,
                            ..Default::default()
                        }
                    );
                }
                Action::Respond {
                    host,
                    agent,
                    response,
                    expect_tool,
                } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_RESPOND);
                    assert_eq!(
                        rpc.target,
                        host.as_ref()
                            .map_or(RpcTarget::Local, |h| RpcTarget::Host(h.clone()))
                    );
                    let decoded: RespondRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        RespondRequest {
                            agent: agent.clone(),
                            response: response.clone(),
                            force: false,
                            expect_tool: expect_tool.clone().unwrap_or_default(),
                        }
                    );
                }
                Action::TaskClaim { id, as_owner } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Claim(TaskClaimRequest {
                            id: id.clone(),
                            as_owner: as_owner.clone().unwrap_or_default(),
                            expected_version: None,
                        }))
                    );
                }
                Action::TaskRelease { id, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            release: true,
                            note: note.clone().unwrap_or_default(),
                            ..Default::default()
                        })))
                    );
                }
                Action::TaskUnblock { id, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            unblock: true,
                            note: note.clone().unwrap_or_default(),
                            ..Default::default()
                        })))
                    );
                }
                Action::TaskDone { id, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                            id: id.clone(),
                            note: note.clone().unwrap_or_default(),
                            force_reason: String::new(),
                            ..Default::default()
                        }))
                    );
                }
                Action::TaskUpdateState { id, state, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            state: Some(state.parse::<TaskState>().unwrap()),
                            note: note.clone().unwrap_or_default(),
                            ..Default::default()
                        })))
                    );
                }
                Action::TaskNote { id, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(decoded.from, "");
                    assert_eq!(decoded.proof, None);
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                            id: id.clone(),
                            note: note.clone(),
                            ..Default::default()
                        })))
                    );
                }
                Action::TaskBlock { id, reason } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_TASKS);
                    assert_eq!(rpc.target, RpcTarget::Tasks);
                    let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        TaskRequest::new(TaskAction::Block(TaskBlockRequest {
                            id: id.clone(),
                            reason: reason.clone(),
                            ..Default::default()
                        }))
                    );
                }
                Action::DecideAnswer { .. } => match action.to_rpc() {
                    Err(ActionRpcError::UnsupportedOp {
                        action: op_name,
                        reason,
                    }) => {
                        assert_eq!(op_name, "decide_answer");
                        assert!(
                            reason.contains("StageDecideAnswer"),
                            "expected StageDecideAnswer pointer in reason: {reason}"
                        );
                    }
                    other => panic!("expected UnsupportedOp for DecideAnswer, got {other:?}"),
                },
                Action::StageDecideAnswer { id, option, text } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_STAGE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: StageRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(decoded.action, STAGE_STAGE);
                    assert_eq!(
                        decoded.text,
                        command_line(
                            &Action::DecideAnswer {
                                id: id.clone(),
                                option: option.clone(),
                                text: text.clone(),
                            }
                            .to_args()
                        )
                    );
                }
                Action::Untrack { keys, force } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_MANAGE_UNTRACK);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: ManageUntrackRequest =
                        serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        ManageUntrackRequest {
                            keys: keys.clone(),
                            force: *force,
                            ..Default::default()
                        }
                    );
                }
                Action::Track { keys } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_MANAGE_TRACK);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: ManageTrackRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        ManageTrackRequest {
                            keys: keys.clone(),
                            all: false,
                        }
                    );
                }
                Action::FrictionResolve { id, note } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_FRICTION_RESOLVE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: FrictionResolveRequest =
                        serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        FrictionResolveRequest {
                            id: *id,
                            note: note.trim().to_string(),
                            wontfix: false,
                            only: false,
                            linked: false,
                        }
                    );
                }
                Action::FrictionResolveLinked { id } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_FRICTION_RESOLVE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: FrictionResolveRequest =
                        serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        FrictionResolveRequest {
                            id: *id,
                            note: String::new(),
                            wontfix: false,
                            only: false,
                            linked: true,
                        }
                    );
                }
                Action::Backup => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_MANAGE_BACKUP);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: ManageBackupRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(decoded, ManageBackupRequest::default());
                }
                Action::Prune { days, dry_run } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_MANAGE_PRUNE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: ManagePruneRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        ManagePruneRequest {
                            older_than: format!("{days}d"),
                            dry_run: *dry_run,
                            logs: false,
                            no_backup: false,
                        }
                    );
                }
                Action::PracticeEdit {
                    path,
                    content,
                    why,
                    base_blob,
                    proposal,
                } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_PRACTICE_EDIT);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: PracticeEditRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        PracticeEditRequest {
                            path: path.clone(),
                            content: content.clone(),
                            why: why.clone(),
                            base_blob: base_blob.clone(),
                            proposal: *proposal,
                        }
                    );
                }
                Action::PracticePropose {
                    path,
                    what,
                    why,
                    patch,
                    base_blob,
                } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_PRACTICE_PROPOSE);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: PracticeProposeRequest =
                        serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        PracticeProposeRequest {
                            path: path.clone(),
                            what: what.clone(),
                            why: why.clone(),
                            patch: patch.clone(),
                            base_blob: base_blob.clone(),
                        }
                    );
                }
                Action::PracticeProposalAnswer {
                    id,
                    action: ans_action,
                    note,
                } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_PRACTICE_PROPOSAL_ANSWER);
                    assert_eq!(rpc.target, RpcTarget::Local);
                    let decoded: PracticeProposalAnswerRequest =
                        serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(
                        decoded,
                        PracticeProposalAnswerRequest {
                            id: *id,
                            action: ans_action.clone(),
                            note: note.clone(),
                        }
                    );
                    assert_eq!(
                        action.to_args(),
                        vec![
                            "practice".to_string(),
                            "answer".to_string(),
                            id.to_string(),
                            ans_action.clone(),
                            "--note".to_string(),
                            note.clone(),
                        ]
                    );
                }
                Action::Spawn { request } => {
                    let rpc = action.to_rpc().unwrap();
                    assert_eq!(rpc.op, OP_SPAWN);
                    assert_eq!(
                        rpc.target,
                        request
                            .host
                            .as_ref()
                            .map_or(RpcTarget::Local, |h| RpcTarget::Host(h.clone()))
                    );
                    let decoded: SpawnRequest = serde_json::from_value(rpc.payload).unwrap();
                    assert_eq!(decoded, **request);
                    assert_eq!(
                        action.to_args(),
                        vec![
                            "spawn".to_string(),
                            "claude-1@h2".to_string(),
                            "--backend".to_string(),
                            "claude".to_string(),
                            "--model".to_string(),
                            "opus".to_string(),
                            "--effort".to_string(),
                            "high".to_string(),
                            "--cwd".to_string(),
                            "~/dev".to_string(),
                            "--task-id".to_string(),
                            "h1-t42".to_string(),
                        ]
                    );
                    assert!(
                        !action.to_args().iter().any(|a| a == "--brief"),
                        "inline message must never be mapped to --brief"
                    );
                }
            }
        }

        // manager_spawn validates via validate_spawn and produces Ready / Off offers.
        let valid = SpawnRequest {
            name: "agy-1".into(),
            host: None,
            backend: "agy".into(),
            model: None,
            effort: None,
            cwd: None,
            task_id: None,
            message: None,
        };
        let offer = manager_spawn(&valid);
        let cmd = offer.command().expect("valid spawn should be Ready");
        let rpc = cmd.action().unwrap().to_rpc().unwrap();
        assert_eq!(rpc.op, OP_SPAWN);
        assert_eq!(rpc.target, RpcTarget::Local);
        assert_eq!(
            serde_json::from_value::<SpawnRequest>(rpc.payload).unwrap(),
            valid
        );

        let mut invalid = valid.clone();
        invalid.name = "send".into();
        assert!(manager_spawn(&invalid).why_off().is_some());
        assert!(matches!(
            Action::Spawn {
                request: Box::new(invalid),
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));

        // Validation errors and CLI arg parity for Action::Respond.
        assert!(matches!(
            Action::TaskUpdateState {
                id: "hub-t1".into(),
                state: "bogus".into(),
                note: None,
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::Respond {
                host: None,
                agent: "lead".into(),
                response: "bogus".into(),
                expect_tool: None,
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::Logs {
                host: None,
                agent: "lead".into(),
                lines: 0,
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert_eq!(
            Action::Respond {
                host: Some(String::new()),
                agent: "lead".into(),
                response: RESPONSE_APPROVE.into(),
                expect_tool: Some("Bash".into()),
            }
            .to_rpc()
            .unwrap()
            .target,
            RpcTarget::Local
        );
        assert_eq!(
            Action::Respond {
                host: Some("laptop-2".into()),
                agent: "worker".into(),
                response: RESPONSE_DENY.into(),
                expect_tool: Some("Edit".into()),
            }
            .to_args(),
            vec!["deny", "worker@laptop-2", "--expect", "Edit"]
        );
        assert_eq!(
            Action::Respond {
                host: None,
                agent: "lead".into(),
                response: RESPONSE_APPROVE_ALWAYS.into(),
                expect_tool: Some("Bash".into()),
            }
            .to_args(),
            vec!["approve", "lead", "--always", "--expect", "Bash"]
        );
        assert_eq!(
            Action::TaskNote {
                id: "hub-t1".into(),
                note: "progress update".into(),
            }
            .to_args(),
            vec!["task", "update", "--note=progress update", "--", "hub-t1"]
        );
        assert!(matches!(
            Action::TaskNote {
                id: "hub-t1".into(),
                note: "   ".into(),
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));

        // host_target validates host names and rejects reserved control.sock targets.
        for bad_host in ["all", "ALL", "tasks", "Tasks", "bad host", "../evil", "a/b"] {
            assert!(
                matches!(
                    Action::Logs {
                        host: Some(bad_host.into()),
                        agent: "lead".into(),
                        lines: 10,
                    }
                    .to_rpc(),
                    Err(ActionRpcError::InvalidField(_))
                ),
                "expected InvalidField for Logs host {bad_host:?}"
            );
            assert!(
                matches!(
                    Action::Resume {
                        host: Some(bad_host.into()),
                        agent: "lead".into(),
                    }
                    .to_rpc(),
                    Err(ActionRpcError::InvalidField(_))
                ),
                "expected InvalidField for Resume host {bad_host:?}"
            );
            assert!(
                matches!(
                    Action::Respond {
                        host: Some(bad_host.into()),
                        agent: "lead".into(),
                        response: RESPONSE_APPROVE.into(),
                        expect_tool: None,
                    }
                    .to_rpc(),
                    Err(ActionRpcError::InvalidField(_))
                ),
                "expected InvalidField for Respond host {bad_host:?}"
            );
        }

        // RESPONSE_DELIVER clears expect_tool to match to_args() and client::deliver.
        let deliver_rpc = Action::Respond {
            host: None,
            agent: "lead".into(),
            response: RESPONSE_DELIVER.into(),
            expect_tool: Some("Bash".into()),
        }
        .to_rpc()
        .unwrap();
        let deliver_req: RespondRequest = serde_json::from_value(deliver_rpc.payload).unwrap();
        assert_eq!(deliver_req.response, RESPONSE_DELIVER);
        assert!(deliver_req.expect_tool.is_empty());

        // StageDecideAnswer omits empty option and fails fast on invalid stage text.
        let empty_opt_stage = Action::StageDecideAnswer {
            id: "hub-d1".into(),
            option: Some(String::new()),
            text: "Ship it".into(),
        }
        .to_rpc()
        .unwrap();
        let stage_req: StageRequest = serde_json::from_value(empty_opt_stage.payload).unwrap();
        assert!(!stage_req.text.contains("--option"), "{}", stage_req.text);
        assert!(matches!(
            Action::StageDecideAnswer {
                id: "hub-d1".into(),
                option: None,
                text: "line1\nline2".into(),
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));

        // Local-only manage/friction validation errors.
        assert!(matches!(
            Action::Prune {
                days: 0,
                dry_run: true,
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::Track { keys: Vec::new() }.to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::Untrack {
                keys: Vec::new(),
                force: false,
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::FrictionResolve {
                id: 0,
                note: "fixed".into(),
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::FrictionResolve {
                id: 7,
                note: "   ".into(),
            }
            .to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert!(matches!(
            Action::FrictionResolveLinked { id: 0 }.to_rpc(),
            Err(ActionRpcError::InvalidField(_))
        ));
        assert_eq!(
            Action::FrictionResolveLinked { id: 7 }.to_args(),
            vec!["friction", "resolve", "7", "--linked"]
        );
    }

    #[test]
    fn item_read_to_rpc_round_trips_task_and_decision_show() {
        use crate::follow::{ItemKind, ItemRead};
        use agent_wire::{OP_TASKS, TaskAction, TaskRequest};

        let tr = ItemRead {
            seq: 1,
            kind: ItemKind::Task,
            id: "hub-t42".into(),
        };
        let rpc = tr.to_rpc();
        assert_eq!(rpc.op, OP_TASKS);
        assert_eq!(rpc.target, RpcTarget::Tasks);
        assert_eq!(
            serde_json::from_value::<TaskRequest>(rpc.payload).unwrap(),
            TaskRequest::new(TaskAction::Show {
                id: "hub-t42".into()
            })
        );

        let dr = ItemRead {
            seq: 2,
            kind: ItemKind::Decision,
            id: "hub-d7".into(),
        };
        let rpc = dr.to_rpc();
        assert_eq!(rpc.op, OP_TASKS);
        assert_eq!(rpc.target, RpcTarget::Tasks);
        assert_eq!(
            serde_json::from_value::<TaskRequest>(rpc.payload).unwrap(),
            TaskRequest::new(TaskAction::DecideShow {
                id: "hub-d7".into()
            })
        );
    }
}
