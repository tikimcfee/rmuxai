//! Mapping typed manager [`Action`] values to `control.sock` bus RPC calls
//! (`RpcTarget`, `ActionRpc`, `ActionRpcError`) and wire field validation.

use std::fmt;

use agent_wire::{
    CleanupRequest, ControlOp, LogsRequest, ManageBackupRequest, ManagePruneRequest,
    ManageTrackRequest, ManageUntrackRequest, OP_CLEANUP, OP_LOGS, OP_MANAGE_BACKUP,
    OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_RESPOND, OP_RESUME, OP_REVIVE,
    OP_SPAWN, OP_TASKS, RESPONSE_APPROVE, RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY,
    RespondRequest, ResumeRequest, ReviveRequest, TaskAction, TaskBlockRequest, TaskClaimRequest,
    TaskDoneRequest, TaskRequest, TaskState, TaskUpdateRequest, validate_host,
};

use super::action::Action;
use super::{MAX_RESOLUTION_CHARS, V3_STATE_HINT};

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

pub(super) fn validate_resolution<'a>(
    raw: &'a str,
    empty_msg: &str,
) -> Result<&'a str, ActionRpcError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ActionRpcError::InvalidField(empty_msg.to_string()));
    }
    if trimmed.chars().count() > MAX_RESOLUTION_CHARS {
        return Err(ActionRpcError::InvalidField(format!(
            "resolution must be at most {MAX_RESOLUTION_CHARS} characters"
        )));
    }
    Ok(trimmed)
}

fn validate_v3_state(raw: &str) -> Result<TaskState, ActionRpcError> {
    let s = raw.trim();
    match s {
        "in_progress" => Err(ActionRpcError::InvalidField(
            "use active (in_progress was renamed to active in schema v3)".to_string(),
        )),
        "review" | "green" | "landed" | "installed" => {
            Err(ActionRpcError::InvalidField(V3_STATE_HINT.to_string()))
        }
        _ => s
            .parse()
            .map_err(|e: agent_wire::WireError| ActionRpcError::InvalidField(e.0)),
    }
}

/// Wraps a [`TaskAction`] into an `OP_TASKS` [`ActionRpc`] routed to [`RpcTarget::Tasks`].
struct TaskRpc(TaskAction);

impl TaskRpc {
    fn encode(self) -> Result<ActionRpc, ActionRpcError> {
        Ok(ActionRpc {
            op: OP_TASKS,
            target: RpcTarget::Tasks,
            payload: encode_payload(OP_TASKS, &TaskRequest::new(self.0))?,
        })
    }
}

fn task_update_state_rpc(
    id: &str,
    state: &str,
    resolution: Option<&str>,
    note: Option<&String>,
) -> Result<ActionRpc, ActionRpcError> {
    let id = id.trim();
    if id.is_empty() {
        return Err(ActionRpcError::InvalidField(
            "task id must not be empty".to_string(),
        ));
    }
    let parsed = validate_v3_state(state)?;
    let validated_resolution = if parsed.is_terminal() {
        let raw = resolution.unwrap_or("");
        Some(validate_resolution(raw, &format!("{parsed} needs a resolution"))?.to_string())
    } else if let Some(raw) = resolution {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(validate_resolution(trimmed, "")?.to_string())
        }
    } else {
        None
    };
    TaskRpc(TaskAction::Update(Box::new(TaskUpdateRequest {
        id: id.to_string(),
        state: Some(parsed),
        resolution: validated_resolution,
        note: note.cloned().unwrap_or_default(),
        ..Default::default()
    })))
    .encode()
}

fn respond_rpc(
    host: &Option<String>,
    agent: &str,
    response: &str,
    expect_tool: &Option<String>,
    expect_prompt: &Option<String>,
) -> Result<ActionRpc, ActionRpcError> {
    if !matches!(
        response,
        RESPONSE_APPROVE | RESPONSE_APPROVE_ALWAYS | RESPONSE_DENY | RESPONSE_DELIVER
    ) {
        return Err(ActionRpcError::InvalidField(format!(
            "invalid respond response {response:?}: expected approve, approve_always, deny or deliver"
        )));
    }
    let wire_expect_prompt = if response == RESPONSE_DELIVER {
        String::new()
    } else {
        expect_prompt.clone().unwrap_or_default()
    };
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
                agent: agent.to_string(),
                response: response.to_string(),
                force: false,
                expect_tool: wire_expect_tool,
                expect_prompt: wire_expect_prompt,
                text: String::new(),
            },
        )?,
    })
}

impl Action {
    /// Maps this action to its typed bus RPC call `(op, target, payload)` so callers
    /// on `control.sock` never hand-build JSON payloads.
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
                expect_prompt,
            } => respond_rpc(host, agent, response, expect_tool, expect_prompt),
            Action::TaskClaim { id, as_owner } => TaskRpc(TaskAction::Claim(TaskClaimRequest {
                id: id.clone(),
                as_owner: as_owner.clone().unwrap_or_default(),
                expected_version: None,
                ..Default::default()
            }))
            .encode(),
            Action::TaskRelease { id, note } => {
                TaskRpc(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: id.clone(),
                    release: true,
                    note: note.clone().unwrap_or_default(),
                    ..Default::default()
                })))
                .encode()
            }
            Action::TaskUnblock { id, note } => {
                TaskRpc(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: id.clone(),
                    unblock: true,
                    note: note.clone().unwrap_or_default(),
                    ..Default::default()
                })))
                .encode()
            }
            Action::TaskDone { id, resolution } => {
                let id = id.trim();
                if id.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "task id must not be empty".to_string(),
                    ));
                }
                let resolution = validate_resolution(
                    resolution,
                    "done needs a resolution (what changed, and the rev or file)",
                )?;
                TaskRpc(TaskAction::Done(TaskDoneRequest {
                    id: id.to_string(),
                    resolution: resolution.to_string(),
                    ..Default::default()
                }))
                .encode()
            }
            Action::TaskUpdateState {
                id,
                state,
                resolution,
                note,
            } => task_update_state_rpc(id, state, resolution.as_deref(), note.as_ref()),
            Action::TaskNote { id, note } => {
                if note.trim().is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "task note cannot be empty".to_string(),
                    ));
                }
                TaskRpc(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: id.clone(),
                    note: note.clone(),
                    ..Default::default()
                })))
                .encode()
            }
            Action::TaskBlock { id, reason } => TaskRpc(TaskAction::Block(TaskBlockRequest {
                id: id.clone(),
                reason: reason.clone(),
                ..Default::default()
            }))
            .encode(),
            Action::FrictionResolve { id, resolution } => {
                let id = id.trim();
                if id.is_empty() {
                    return Err(ActionRpcError::InvalidField(
                        "friction resolve requires a non-empty hub item id".to_string(),
                    ));
                }
                let resolution =
                    validate_resolution(resolution, "friction resolve requires a resolution")?;
                TaskRpc(TaskAction::Done(TaskDoneRequest {
                    id: id.to_string(),
                    resolution: resolution.to_string(),
                    ..Default::default()
                }))
                .encode()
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
