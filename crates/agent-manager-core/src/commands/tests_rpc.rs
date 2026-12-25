//! Unit tests for [`Action::to_rpc`] wire round-tripping, validation errors,
//! and [`crate::follow::ItemRead::to_rpc`].

use agent_wire::{
    CleanupRequest, ControlRequest, LogsRequest, ManageBackupRequest, ManagePruneRequest,
    ManageTrackRequest, ManageUntrackRequest, OP_CLEANUP, OP_LOGS, OP_MANAGE_BACKUP,
    OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_RESPOND, OP_RESUME, OP_REVIVE,
    OP_SPAWN, OP_TASKS, RESPONSE_APPROVE, RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY,
    RespondRequest, ResumeRequest, ReviveRequest, SpawnRequest, TaskAction, TaskBlockRequest,
    TaskClaimRequest, TaskDoneRequest, TaskRequest, TaskState, TaskUpdateRequest,
};

use super::*;

#[test]
fn action_to_rpc_covers_every_variant_and_round_trips() {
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
            expect_prompt: Some("2026-12-03T15:00:00.000000001-06:00".into()),
        },
        Action::Respond {
            host: Some("laptop-2".into()),
            agent: "worker".into(),
            response: RESPONSE_DENY.into(),
            expect_tool: Some("Edit".into()),
            expect_prompt: None,
        },
        Action::Respond {
            host: None,
            agent: "lead".into(),
            response: RESPONSE_APPROVE_ALWAYS.into(),
            expect_tool: None,
            expect_prompt: None,
        },
        Action::Respond {
            host: None,
            agent: "lead".into(),
            response: RESPONSE_DELIVER.into(),
            expect_tool: None,
            expect_prompt: None,
        },
        Action::Untrack {
            keys: vec!["claude:abc".into()],
            force: true,
        },
        Action::Track {
            keys: vec!["claude:abc".into()],
        },
        Action::FrictionResolve {
            id: "hub-t107".into(),
            resolution: "fixed in abc1234".into(),
        },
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
            resolution: "verified in abc1234".into(),
        },
        Action::TaskUpdateState {
            id: "hub-t1".into(),
            state: "active".into(),
            resolution: None,
            note: Some("picking up".into()),
        },
        Action::TaskUpdateState {
            id: "hub-t1".into(),
            state: "cancelled".into(),
            resolution: Some("superseded".into()),
            note: Some("merged into t2".into()),
        },
        Action::TaskNote {
            id: "hub-t1".into(),
            note: "progress update".into(),
        },
        Action::TaskBlock {
            id: "hub-t1".into(),
            reason: "waiting on spec".into(),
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
                ..Default::default()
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
                let decoded: ResumeRequest = serde_json::from_value(rpc.payload.clone()).unwrap();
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
                    serde_json::from_str::<ControlRequest>(&serde_json::to_string(&ctrl).unwrap())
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
                expect_prompt,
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
                        expect_prompt: expect_prompt.clone().unwrap_or_default(),
                        text: String::new(),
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
                        ..Default::default()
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
            Action::TaskDone { id, resolution } => {
                let rpc = action.to_rpc().unwrap();
                assert_eq!(rpc.op, OP_TASKS);
                assert_eq!(rpc.target, RpcTarget::Tasks);
                let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                assert_eq!(
                    decoded,
                    TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                        id: id.clone(),
                        resolution: resolution.clone(),
                        ..Default::default()
                    }))
                );
            }
            Action::TaskUpdateState {
                id,
                state,
                resolution,
                note,
            } => {
                let rpc = action.to_rpc().unwrap();
                assert_eq!(rpc.op, OP_TASKS);
                assert_eq!(rpc.target, RpcTarget::Tasks);
                let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                assert_eq!(
                    decoded,
                    TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                        id: id.clone(),
                        state: Some(state.parse::<TaskState>().unwrap()),
                        resolution: resolution.clone(),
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
            Action::Untrack { keys, force } => {
                let rpc = action.to_rpc().unwrap();
                assert_eq!(rpc.op, OP_MANAGE_UNTRACK);
                assert_eq!(rpc.target, RpcTarget::Local);
                let decoded: ManageUntrackRequest = serde_json::from_value(rpc.payload).unwrap();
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
            Action::FrictionResolve { id, resolution } => {
                let rpc = action.to_rpc().unwrap();
                assert_eq!(rpc.op, OP_TASKS);
                assert_eq!(rpc.target, RpcTarget::Tasks);
                let decoded: TaskRequest = serde_json::from_value(rpc.payload).unwrap();
                assert_eq!(
                    decoded,
                    TaskRequest::new(TaskAction::Done(TaskDoneRequest {
                        id: id.clone(),
                        resolution: resolution.trim().to_string(),
                        ..Default::default()
                    }))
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
                    !action.to_args().iter().any(|a| a == "--message"),
                    "inline message is sent over OP_SPAWN RPC only"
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
        ..Default::default()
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

    // Validation errors and CLI arg parity for Task / Respond actions.
    for bad_state in [
        "bogus",
        "in_progress",
        "review",
        "green",
        "landed",
        "installed",
    ] {
        assert!(
            matches!(
                Action::TaskUpdateState {
                    id: "hub-t1".into(),
                    state: bad_state.into(),
                    resolution: None,
                    note: None,
                }
                .to_rpc(),
                Err(ActionRpcError::InvalidField(_))
            ),
            "expected InvalidField for state {bad_state:?}"
        );
    }
    // Terminal TaskUpdateState and TaskDone reject empty or >2000-char resolutions.
    assert!(matches!(
        Action::TaskUpdateState {
            id: "hub-t1".into(),
            state: "cancelled".into(),
            resolution: None,
            note: None,
        }
        .to_rpc(),
        Err(ActionRpcError::InvalidField(_))
    ));
    assert!(matches!(
        Action::TaskDone {
            id: "hub-t1".into(),
            resolution: "   ".into(),
        }
        .to_rpc(),
        Err(ActionRpcError::InvalidField(_))
    ));
    assert!(matches!(
        Action::TaskDone {
            id: "hub-t1".into(),
            resolution: "a".repeat(MAX_RESOLUTION_CHARS + 1),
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
            expect_prompt: None,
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
            expect_prompt: None,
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
            expect_prompt: None,
        }
        .to_args(),
        vec!["respond", "worker@laptop-2", "deny", "--expect", "Edit"]
    );
    assert_eq!(
        Action::Respond {
            host: None,
            agent: "lead".into(),
            response: RESPONSE_APPROVE_ALWAYS.into(),
            expect_tool: Some("Bash".into()),
            expect_prompt: None,
        }
        .to_args(),
        vec!["respond", "lead", "always", "--expect", "Bash"]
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
                    expect_prompt: None,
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
        expect_prompt: None,
    }
    .to_rpc()
    .unwrap();
    let deliver_req: RespondRequest = serde_json::from_value(deliver_rpc.payload).unwrap();
    assert_eq!(deliver_req.response, RESPONSE_DELIVER);
    assert!(deliver_req.expect_tool.is_empty());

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
            id: "   ".into(),
            resolution: "fixed".into(),
        }
        .to_rpc(),
        Err(ActionRpcError::InvalidField(_))
    ));
    assert!(matches!(
        Action::FrictionResolve {
            id: "hub-t7".into(),
            resolution: "   ".into(),
        }
        .to_rpc(),
        Err(ActionRpcError::InvalidField(_))
    ));
    assert!(matches!(
        Action::FrictionResolve {
            id: "hub-t7".into(),
            resolution: "a".repeat(MAX_RESOLUTION_CHARS + 1),
        }
        .to_rpc(),
        Err(ActionRpcError::InvalidField(_))
    ));
}

#[test]
fn item_read_to_rpc_round_trips_task_show() {
    use crate::follow::{ItemKind, ItemRead};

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
}
