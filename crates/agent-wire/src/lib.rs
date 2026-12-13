//! Zero-I/O fleet wire contract shared across `agent-bus`, `agent-manage`,
//! `agent-manager-core`, `agent-fleet`, and display clients.
//!
//! Strictly `serde` + `serde_json` + `chrono` only (zero Zenoh, Tokio, SQLite,
//! or TLS), mirroring `g3d-wire`.

pub mod actions;
pub mod control;
pub mod events;
pub mod fleet;
pub mod golden;
pub mod local_ops;
pub mod practice_view;
pub mod roster_view;
pub mod rpc;
mod serde_helpers;
pub mod tasks;
pub mod text;
pub mod time;
pub mod transcript;
pub mod validate;

pub use actions::{
    CleanupRequest, CleanupResponse, DeliverResponse, FRICTION_ACTIONS, FRICTION_GET,
    FRICTION_LINK, FRICTION_LIST, FRICTION_LIST_STATUSES, FRICTION_RESOLVE, FRICTION_UNLINK,
    FrictionEntry, FrictionRef, FrictionRequest, FrictionResponse, LogsRequest, LogsResponse,
    MAX_FRICTION_LIST, MAX_LOGS_REPLY, MAX_TRANSCRIPT_REPLY, OP_CLEANUP, OP_FLEET, OP_FRICTION,
    OP_LOGS, OP_MANAGE, OP_RESPOND, OP_RESUME, OP_REVIVE, OP_STAGE, OP_TASKS, OP_TRANSCRIPT,
    RESPONSE_APPROVE, RESPONSE_APPROVE_ALWAYS, RESPONSE_DELIVER, RESPONSE_DENY, RespondRequest,
    ResumeRequest, ResumeResponse, ReviveRequest, ReviveResponse, STAGE_ACTIONS,
    STAGE_AMBIGUOUS_DISPLAY, STAGE_BUSY, STAGE_CLOSE, STAGE_DISALLOWED_NS, STAGE_ERROR,
    STAGE_INPUT_FULL, STAGE_LIST, STAGE_NO_DISPLAY, STAGE_NO_TERMINAL, STAGE_NOT_STAGED,
    STAGE_STAGE, STAGE_UNANSWERED, StageDisplay, StageRequest, StageResponse, StagedInfo,
    StagedTerminalInfo,
};
pub use control::{
    CAP_PRACTICE, CAP_ROSTER, CONTROL_CLOSE_SLOW_SUBSCRIBER, CONTROL_CLOSE_TOO_MANY_CONNECTIONS,
    CONTROL_EV_BUS, CONTROL_EV_CLOSING, ControlClosingEvent, ControlEvent, ControlHelloData,
    ControlHostResult, ControlLine, ControlOp, ControlRequest, ControlResponse, LineKind,
    classify_line, classify_line_bytes, parse_control_line, parse_control_line_bytes,
};
pub use events::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REASON_REPLACED,
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, BusEvent, CHANGED_AGENTS,
    CHANGED_DATA, CHANGED_DECISIONS, CHANGED_FINDINGS, CHANGED_FLEET, CHANGED_FRICTION,
    CHANGED_HISTORY, CHANGED_JOBS, CHANGED_PRACTICE, CHANGED_RESTART, CHANGED_ROSTER,
    CHANGED_SESSIONS, CHANGED_STATE, CHANGED_STORE, CHANGED_TASKS, CHANGED_USAGE,
    CONNECTED_DROPPED, CONNECTED_RECONNECTED, CONNECTED_START, ChangedEvent, ClientFocus,
    FocusEvent, KindedEvent, LINE_MESSAGE, MESSAGE_DELIVERED, MESSAGE_HELD, MESSAGE_LINES_KEPT,
    MESSAGE_PREVIEW_CHARS, MESSAGE_TYPED, MESSAGE_UNSENT, MessageLine, SessionEvent, StatusEvent,
    VIA_BUS, VIA_LOCAL,
};
pub use fleet::{
    AgentRow, Backup, ClaudeLimits, DEFAULT_HISTORY, DEFAULT_STALE_DAYS, DEFAULT_VIEW_SESSIONS,
    DEFAULT_VIEW_USAGE_BUDGET_MS, DEPARTED_LIMIT, DataReport, DecisionDetail, DecisionNoteRow,
    DecisionOptionRow, DecisionRow, ExtraUsage, FleetAgent, FleetFinding, FleetFriction,
    FleetHandoff, FleetHost, FleetJob, FleetLongSession, FleetOutbox, FleetReport, FleetRequest,
    FleetView,
    Footprint, FrictionRow, HistoryRow, HostView, Limit, LlmUsage, ManageRequest, ManageView,
    ManageViewRequest, MoneyUsage, OP_VIEW, QuotaBar, QuotaBars, SNAPSHOT_PATH, SessionRow,
    SessionState, Slice, TaskArtifactRow, TaskDepRow, TaskDetail, TaskInstallRow, TaskNoteRow,
    TaskRefRow, TaskRegisteredCheckRow, TaskRow, Tokens, Usage, canonical_slices, host_slices,
    is_all_host_slices, is_all_slices, parse_slices,
};
pub use local_ops::{
    FrictionPeerOutcome, FrictionPeerResult, FrictionResolveRequest, FrictionResolveResponse,
    ManageBackupRequest, ManageBackupResponse, ManagePruneRequest, ManagePruneResponse,
    ManageTrackRequest, ManageTrackResponse, ManageUntrackRequest, ManageUntrackResponse,
    OP_FRICTION_RESOLVE, OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK,
    OP_OUTBOX_APPENDED, OP_PRACTICE_EDIT, OP_PRACTICE_PROPOSAL_ANSWER, OP_PRACTICE_PROPOSE,
};
pub use practice_view::{
    ChangelogEntry, FrictionCite, PROPOSAL_ACTION_ACCEPT, PROPOSAL_ACTION_COMMENT,
    PROPOSAL_ACTION_DECLINE, PROPOSAL_ACTION_WITHDRAW, PROPOSAL_NOTE_ACCEPT, PROPOSAL_NOTE_COMMENT,
    PROPOSAL_NOTE_DECLINE, PROPOSAL_NOTE_WITHDRAW, PROPOSAL_STATUS_ACCEPTED,
    PROPOSAL_STATUS_DECLINED, PROPOSAL_STATUS_OPEN, PROPOSAL_STATUS_WITHDRAWN, PracticeBaseline,
    PracticeEditRequest, PracticeEditResponse, PracticeItem, PracticeProposal,
    PracticeProposalAnswerRequest, PracticeProposalAnswerResponse, PracticeProposalsReply,
    PracticeProposeRequest, PracticeProposeResponse, PracticeRubbing, PracticeView, ProposalNote,
    RenderedSet, StoreCommit,
};
pub use roster_view::{
    OP_SPAWN, RosterPickDefault, RosterView, RosterViewEntry, SpawnDefault, SpawnRequest,
    SpawnResponse, validate_spawn,
};
pub use rpc::RPCResponse;
pub use tasks::{
    AnswerKind, AnswerProof, Decision, DecisionAnswerReply, DecisionAnswerRequest,
    DecisionAskRequest, DecisionKind, DecisionListRequest, DecisionNeeds, DecisionNote,
    DecisionNoteRequest, DecisionOption, DecisionRecordReply, DecisionRecordRequest,
    DecisionSetNeedsRequest, DecisionStatus, LAND_MATCH_CONTAINED, LAND_MATCH_EXPLICIT,
    LAND_MATCH_PATCH_ID, LAND_MATCH_SQUASH_PATCH_ID, MAX_CHECK_SCRIPT_BYTES, ProofKind,
    TASK_DEFAULT_PRIORITY, TASK_FEATURE_PRACTICE_PROPOSALS, TASK_SCHEMA_VERSION, TaskAction,
    TaskArtifact, TaskArtifactInput, TaskArtifactKind, TaskArtifactsRequest, TaskBlockReply,
    TaskBlockRequest, TaskCheckReply, TaskCheckScriptReply, TaskClaimRequest, TaskConfigReply,
    TaskConfigSetCheckRequest, TaskConfigSetFloorRequest, TaskConfigSetSourceRequest,
    TaskCreateRequest, TaskDecisionFloors, TaskDep, TaskDoneRequest, TaskExportMeta,
    TaskExportRecord, TaskExportReply, TaskImportReply, TaskImportRequest, TaskInstall,
    TaskInstallSource, TaskItem, TaskLandCheck, TaskListRequest, TaskMarkArtifactsCleanedRequest,
    TaskNote, TaskNoteKind, TaskReadyRequest, TaskRecordCheckRequest, TaskRecordInstallRequest,
    TaskRef, TaskRefInput, TaskRegisteredCheck, TaskReply, TaskRequest, TaskState, TaskStoreInfo,
    TaskUpdateRequest, TaskWhereReply,
};
pub use tasks::{
    LegacyRecord, LegacySource, LegacyVote, OutboxAction, OutboxApplyRequest, OutboxEntry,
    OutboxEntryResult, OutboxOutcome, TASK_CLIENT_SCHEMA, TaskKind, TaskLink, TaskLinkKind,
    TaskOutcome, TaskVoteRequest,
};
pub use text::{
    is_disallowed_identity_char, is_terminal_control, is_unsafe_display_char,
    needs_terminal_sanitize, sanitize_single_line, sanitize_terminal, sanitize_terminal_in_place,
};
pub use time::Time;
pub use transcript::{
    MAX_TRANSCRIPT_SESSION_ID, MAX_TRANSCRIPT_SESSION_TOKEN, TRANSCRIPT_OFFSET_NONE,
    TRANSCRIPT_OMITTED_REASON, TRANSCRIPT_SESSION_SERVICE_PREFIX, TranscriptParentSession,
    TranscriptRequest, TranscriptResponse, TranscriptSession, TranscriptStreamEnd,
    TranscriptStreamError, TranscriptStreamFrame, TranscriptStreamSession,
    TranscriptStreamSessionChanged, TranscriptStreamStart,
};
pub use validate::{
    HANDOVER_SENDER, SPAWN_EFFORTS, WireError, is_valid_name, validate_agent,
    validate_backend_name, validate_bot, validate_client, validate_effort, validate_host,
    validate_model, validate_new_agent_name, validate_spawn_cwd, validate_task_id,
    validate_terminal, validate_transcript_session_id,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Deserialize;

    use super::*;

    #[test]
    fn minimal_fleet_host_wire_json_unchanged() {
        let minimal = FleetHost {
            host: "hub".into(),
            reachable: true,
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&minimal).unwrap(),
            r#"{"host":"hub","reachable":true}"#
        );
    }

    #[test]
    fn fleet_agent_default_is_live_and_omits_live_true() {
        let a = FleetAgent {
            name: "lead".into(),
            status: "idle".into(),
            ..Default::default()
        };
        assert!(a.live);
        let j = serde_json::to_string(&a).unwrap();
        assert!(!j.contains("live"), "live=true should be omitted: {j}");

        let legacy: FleetAgent =
            serde_json::from_str(r#"{"name":"lead","status":"idle"}"#).unwrap();
        assert_eq!(legacy, a);

        let departed = FleetAgent {
            name: "old".into(),
            live: false,
            ended_at: Time::date_utc(2026, 12, 8, 12, 0, 0, 0),
            ..Default::default()
        };
        let dj = serde_json::to_string(&departed).unwrap();
        assert!(dj.contains(r#""live":false"#), "{dj}");
        let back: FleetAgent = serde_json::from_str(&dj).unwrap();
        assert_eq!(back, departed);
    }

    #[test]
    fn fleet_host_round_trip_with_additive_fields() {
        let at = Time::date_utc(2026, 12, 8, 18, 30, 0, 0);
        let full = FleetHost {
            host: "workstation".into(),
            bus_instance: "inst-abc-123".into(),
            host_ver: 42,
            build: "dev".into(),
            build_revision: "0123456789abcdef0123456789abcdef01234567".into(),
            local_changes: false,
            reachable: true,
            slices: vec![Slice::Agents, Slice::Friction],
            agents: vec![FleetAgent {
                name: "lead".into(),
                session: "agent-lead".into(),
                namespace: "agents".into(),
                backend: "claude".into(),
                status: "waiting".into(),
                event: "PermissionRequest".into(),
                tool: "Bash".into(),
                tool_input: r#"{"command":"cargo test"}"#.into(),
                since: at,
                status_at: at,
                created_at: at,
                transcript: "/home/user/.claude/s.jsonl".into(),
                harness: "claude".into(),
                transcript_size: 1024,
                transcript_mtime: at,
                attached: Some(true),
                resumable: Some(false),
                live: true,
                ..Default::default()
            }],
            departed_omitted: 3,
            focus: Some(FocusEvent {
                host: "workstation".into(),
                agent: "lead".into(),
                session: "agent-lead".into(),
                at,
                by: "person".into(),
            }),
            client_focus: vec![ClientFocus {
                host: "workstation".into(),
                target_host: "workstation".into(),
                client: "wall".into(),
                ns: "agents".into(),
                terminal: "agent-lead".into(),
                session: "agent-lead".into(),
                agent: Some("lead".into()),
                for_bot: None,
                at,
                cleared: false,
            }],
            friction: Some(FleetFriction {
                open: 1,
                by_kind: BTreeMap::from([("bug".into(), 1)]),
            }),
            friction_rows: vec![FrictionRow {
                id: 7,
                kind: "bug".into(),
                status: "open".into(),
                summary: "something broke".into(),
                ..Default::default()
            }],
            messages: vec![MessageLine {
                r#type: LINE_MESSAGE.into(),
                id: 9,
                msg: "workstation:1".into(),
                origin: "workstation".into(),
                from: "person@workstation".into(),
                to: "lead@workstation".into(),
                at,
                state: MESSAGE_TYPED.into(),
                via: VIA_LOCAL.into(),
                preview: "hello".into(),
            }],
            ..Default::default()
        };
        let raw = serde_json::to_string(&full).unwrap();
        let back: FleetHost = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, full);
    }

    #[test]
    fn legacy_fleet_and_host_view_with_nulls_and_missing_fields_decode() {
        let fh: FleetHost = serde_json::from_str(
            r#"{
                "host": "old",
                "reachable": true,
                "agents": null,
                "jobs": null,
                "handoffs": null,
                "findings": null,
                "messages": null,
                "client_focus": null,
                "friction_rows": null
            }"#,
        )
        .unwrap();
        assert_eq!(fh.host, "old");
        assert!(fh.reachable);
        assert_eq!(fh.bus_instance, "");
        assert_eq!(fh.host_ver, 0);
        assert!(fh.agents.is_empty());

        let hv: HostView = serde_json::from_str(r#"{"host":"old","reachable":true}"#).unwrap();
        assert_eq!(hv.bus_instance, "");
        assert_eq!(hv.host_ver, 0);
        assert_eq!(hv.build_revision, "");
        assert!(!hv.local_changes);
        assert_eq!(hv.practice_ver, 0);
    }

    /// Golden wire-compatibility test: an older consumer decoding `MessageLine`
    /// with `at: String` and without `type` reads `agent_wire::MessageLine`
    /// JSON seamlessly.
    #[test]
    fn message_line_wire_readable_by_old_string_at_decoder() {
        #[derive(Debug, PartialEq, Eq, Deserialize)]
        struct OldManageMessageLine {
            #[serde(default)]
            id: i64,
            #[serde(default)]
            msg: String,
            #[serde(default)]
            origin: String,
            #[serde(default)]
            from: String,
            #[serde(default)]
            to: String,
            #[serde(default)]
            at: String,
            #[serde(default)]
            state: String,
            #[serde(default)]
            via: String,
            #[serde(default)]
            preview: String,
        }

        let at = Time::parse_rfc3339("2026-12-08T18:30:05.125Z").unwrap();
        let line = MessageLine {
            r#type: LINE_MESSAGE.into(),
            id: 42,
            msg: "workstation:7".into(),
            origin: "laptop-2".into(),
            from: "lead@laptop-2".into(),
            to: "worker@workstation".into(),
            at,
            state: MESSAGE_DELIVERED.into(),
            via: VIA_BUS.into(),
            preview: "run the tests".into(),
        };
        let wire = serde_json::to_string(&line).unwrap();
        let old: OldManageMessageLine = serde_json::from_str(&wire).unwrap();
        assert_eq!(
            old,
            OldManageMessageLine {
                id: 42,
                msg: "workstation:7".into(),
                origin: "laptop-2".into(),
                from: "lead@laptop-2".into(),
                to: "worker@workstation".into(),
                at: "2026-12-08T18:30:05.125Z".into(),
                state: "delivered".into(),
                via: "bus".into(),
                preview: "run the tests".into(),
            }
        );

        // Zero time omits "at", so old decoder reads "" rather than "0001-01-01T00:00:00Z".
        let no_time = MessageLine {
            msg: "workstation:8".into(),
            ..Default::default()
        };
        let wire_zero = serde_json::to_string(&no_time).unwrap();
        assert!(!wire_zero.contains("\"at\""), "{wire_zero}");
        assert!(!wire_zero.contains("\"type\""), "{wire_zero}");
        let old_zero: OldManageMessageLine = serde_json::from_str(&wire_zero).unwrap();
        assert_eq!(old_zero.at, "");

        // And new decoder reads old JSON with empty `at: ""` and missing `type`.
        let from_old: MessageLine =
            serde_json::from_str(r#"{"msg":"workstation:9","at":""}"#).unwrap();
        assert!(from_old.at.is_zero());
        assert_eq!(from_old.r#type, "");
    }

    #[test]
    fn malformed_message_line_at_decodes_leniently_inside_host_view() {
        let raw = r#"{
            "host": "workstation",
            "reachable": true,
            "messages": [
                {"msg": "workstation:1", "from": "a@workstation", "to": "b@workstation", "at": "not-a-timestamp", "preview": "bad"},
                {"msg": "workstation:2", "from": "a@workstation", "to": "b@workstation", "at": "2026-99-99T00:00:00Z", "preview": "oob"},
                {"msg": "workstation:3", "from": "a@workstation", "to": "b@workstation", "at": null, "preview": "null"},
                {"msg": "workstation:4", "from": "a@workstation", "to": "b@workstation", "at": "2026-12-08T18:30:05Z", "preview": "good"}
            ]
        }"#;
        let hv: HostView = serde_json::from_str(raw).unwrap();
        assert_eq!(hv.messages.len(), 4);
        assert!(hv.messages[0].at.is_zero());
        assert_eq!(hv.messages[0].preview, "bad");
        assert!(hv.messages[1].at.is_zero());
        assert_eq!(hv.messages[1].preview, "oob");
        assert!(hv.messages[2].at.is_zero());
        assert_eq!(hv.messages[2].preview, "null");
        assert_eq!(hv.messages[3].at, Time::date_utc(2026, 12, 8, 18, 30, 5, 0));
    }

    #[test]
    fn control_envelopes_and_kinded_events_round_trip() {
        let at = Time::date_utc(2026, 12, 8, 19, 0, 0, 0);

        let all_requests = vec![
            ControlRequest {
                id: 1,
                op: ControlOp::Hello {
                    client: "wall".into(),
                },
            },
            ControlRequest {
                id: 2,
                op: ControlOp::Rpc {
                    target: "workstation".into(),
                    rpc: "manage".into(),
                    payload: Some(serde_json::json!({
                        "only": ["agents"],
                        "fresh": true,
                        "departed": true,
                        "departed_limit": 50
                    })),
                },
            },
            ControlRequest {
                id: 3,
                op: ControlOp::Rpc {
                    target: "all".into(),
                    rpc: "fleet".into(),
                    payload: None,
                },
            },
            ControlRequest {
                id: 4,
                op: ControlOp::EventsSubscribe {
                    hosts: vec!["workstation".into(), "laptop-2".into()],
                },
            },
            ControlRequest {
                id: 40,
                op: ControlOp::EventsUnsubscribe,
            },
            ControlRequest {
                id: 5,
                op: ControlOp::FocusSet {
                    client: "wall".into(),
                    target_host: "workstation".into(),
                    ns: "agents".into(),
                    terminal: "agent-lead".into(),
                    session: "agent-lead".into(),
                    agent: Some("lead".into()),
                    for_bot: Some("bot".into()),
                },
            },
            ControlRequest {
                id: 6,
                op: ControlOp::FocusClear {
                    client: "wall".into(),
                },
            },
        ];
        for req in all_requests {
            let req_json = serde_json::to_string(&req).unwrap();
            let req_back: ControlRequest = serde_json::from_str(&req_json)
                .unwrap_or_else(|e| panic!("failed to decode {req_json}: {e}"));
            assert_eq!(req_back, req, "round-trip mismatch for {req_json}");
        }

        // Verify explicit `payload: null` decodes to `None`.
        let null_payload: ControlRequest = serde_json::from_str(
            r#"{"id":7,"op":"rpc","target":"hub","rpc":"fleet","payload":null}"#,
        )
        .unwrap();
        assert_eq!(
            null_payload.op,
            ControlOp::Rpc {
                target: "hub".into(),
                rpc: "fleet".into(),
                payload: None,
            }
        );

        let hello = ControlHelloData {
            local_host: "workstation".into(),
            bus_instance: "uuid-1".into(),
            host_ver: 5,
            stream_socket: "/tmp/bus/stream.sock".into(),
            capabilities: vec!["rpc".into(), "events".into(), "focus".into()],
        };
        let raw_hello = serde_json::value::to_raw_value(&hello).unwrap();
        let resp = ControlResponse {
            id: 1,
            ok: true,
            bus_instance: "uuid-1".into(),
            host_ver: 5,
            error: String::new(),
            data: Some(raw_hello),
        };
        let resp_json = serde_json::to_string(&resp).unwrap();
        assert!(
            resp_json.contains(r#""bus_instance":"uuid-1""#),
            "{resp_json}"
        );
        let resp_back: ControlResponse = serde_json::from_str(&resp_json).unwrap();
        assert!(resp_back.ok);
        assert_eq!(resp_back.bus_instance, "uuid-1");
        assert_eq!(resp_back.host_ver, 5);
        let hello_back: ControlHelloData =
            serde_json::from_str(resp_back.data.unwrap().get()).unwrap();
        assert_eq!(hello_back, hello);

        // Remote RPC reply omits bus_instance and host_ver (0) on the envelope.
        let remote_resp = ControlResponse {
            id: 2,
            ok: true,
            bus_instance: String::new(),
            host_ver: 0,
            error: String::new(),
            data: None,
        };
        let remote_json = serde_json::to_string(&remote_resp).unwrap();
        assert!(!remote_json.contains("bus_instance"), "{remote_json}");
        assert!(!remote_json.contains("host_ver"), "{remote_json}");

        let ev = ControlEvent {
            ev: CONTROL_EV_BUS.into(),
            bus_instance: "uuid-1".into(),
            host_ver: 6,
            event: KindedEvent::Changed(ChangedEvent {
                host: "workstation".into(),
                what: CHANGED_FRICTION.into(),
                id: "12".into(),
                at,
            }),
        };
        let ev_json = serde_json::to_string(&ev).unwrap();
        assert!(ev_json.contains(r#""ev":"bus""#), "{ev_json}");
        assert!(ev_json.contains(r#""kind":"changed""#), "{ev_json}");
        assert!(ev_json.contains(r#""host_ver":6"#), "{ev_json}");
        let ev_back: ControlEvent = serde_json::from_str(&ev_json).unwrap();
        assert_eq!(ev_back, ev);

        let wait_ev = ControlEvent {
            ev: CONTROL_EV_BUS.into(),
            bus_instance: String::new(),
            host_ver: 0,
            event: KindedEvent::from(BusEvent::Waiting {
                host: "workstation".into(),
                at,
            }),
        };
        let wait_json = serde_json::to_string(&wait_ev).unwrap();
        assert!(wait_json.contains(r#""kind":"waiting""#), "{wait_json}");
        assert!(wait_json.contains(r#""for":"bus""#), "{wait_json}");
        let wait_back: ControlEvent = serde_json::from_str(&wait_json).unwrap();
        assert_eq!(wait_back, wait_ev);

        let closing = ControlClosingEvent {
            ev: CONTROL_EV_CLOSING.into(),
            reason: CONTROL_CLOSE_SLOW_SUBSCRIBER.into(),
            limit_bytes: 262_144,
            message: "outbound event queue exceeded 262144 bytes".into(),
        };
        let closing_json = serde_json::to_string(&closing).unwrap();
        assert!(closing_json.contains(r#""ev":"closing""#), "{closing_json}");
        assert!(
            closing_json.contains(r#""reason":"slow_subscriber""#),
            "{closing_json}"
        );
        let closing_back: ControlClosingEvent = serde_json::from_str(&closing_json).unwrap();
        assert_eq!(closing_back, closing);

        let mut all_map = BTreeMap::new();
        all_map.insert(
            "workstation".to_string(),
            ControlHostResult {
                ok: true,
                error: String::new(),
                data: Some(serde_json::value::to_raw_value(&serde_json::json!({"ok": 1})).unwrap()),
            },
        );
        all_map.insert(
            "laptop-2".to_string(),
            ControlHostResult {
                ok: false,
                error: "unreachable".into(),
                data: None,
            },
        );
        let all_json = serde_json::to_string(&all_map).unwrap();
        let all_back: BTreeMap<String, ControlHostResult> =
            serde_json::from_str(&all_json).unwrap();
        assert!(all_back["workstation"].ok);
        assert_eq!(
            all_back["workstation"].data.as_deref().unwrap().get(),
            r#"{"ok":1}"#
        );
        assert!(!all_back["laptop-2"].ok);
        assert_eq!(all_back["laptop-2"].error, "unreachable");
        assert!(all_back["laptop-2"].data.is_none());
    }

    #[test]
    fn validators_and_client_focus_match_contract() {
        for ok in ["wall", "w", "Wall-2", "a_b", "0x"] {
            validate_client(ok).unwrap();
            validate_host(ok).unwrap();
            validate_agent(ok).unwrap();
            validate_bot(ok).unwrap();
        }
        for bad in ["", "-wall", "_w", "wall/x", "wall*", "a b", &"x".repeat(65)] {
            assert!(validate_client(bad).is_err(), "{bad:?}");
        }
        for bad in ["", "-h", "_h", "h/x", "a b"] {
            assert!(validate_host(bad).is_err(), "{bad:?}");
            assert!(validate_agent(bad).is_err(), "{bad:?}");
        }
        validate_terminal("agent-helper", "terminal").unwrap();
        validate_terminal("ns:1.0@a", "namespace").unwrap();
        assert!(validate_terminal("", "terminal").is_err());
        assert!(validate_terminal("-bad", "terminal").is_err());
        assert!(validate_terminal("bad/slash", "terminal").is_err());

        let mut cf = ClientFocus {
            host: "laptop-2".into(),
            target_host: "workstation".into(),
            client: "wall".into(),
            ns: "agents".into(),
            terminal: String::new(),
            session: "agent-helper".into(),
            agent: None,
            for_bot: None,
            at: Time::date_utc(2026, 12, 8, 19, 0, 0, 0),
            cleared: false,
        };
        assert!(cf.validate().is_err());
        cf.terminal = "term-12".into();
        cf.validate().unwrap();
        ClientFocus::cleared("laptop-2", "wall", Time::zero())
            .validate()
            .unwrap();
    }

    #[test]
    fn rpc_response_round_trip() {
        let ok = RPCResponse {
            error: String::new(),
            data: Some(serde_json::value::to_raw_value(&42i32).unwrap()),
        };
        let raw = serde_json::to_string(&ok).unwrap();
        assert_eq!(raw, r#"{"data":42}"#);
        let back: RPCResponse = serde_json::from_str(&raw).unwrap();
        assert_eq!(back.error, "");
        assert_eq!(back.data.unwrap().get(), "42");
    }

    #[test]
    fn transcript_wire_defaults_and_round_trip() {
        let minimal: TranscriptRequest = serde_json::from_str(r#"{"agent":"lead"}"#).unwrap();
        assert_eq!(minimal.agent, "lead");
        assert_eq!(minimal.from, TRANSCRIPT_OFFSET_NONE);
        assert_eq!(minimal.until, TRANSCRIPT_OFFSET_NONE);
        assert_eq!(minimal.max_bytes, 0);
        assert!(!minimal.talk);
        assert_eq!(minimal.results, "");
        assert!(!minimal.requests);
        assert_eq!(
            serde_json::to_string(&minimal).unwrap(),
            r#"{"agent":"lead"}"#
        );

        // Explicit nulls for from/until also decode to -1.
        let nulls: TranscriptRequest =
            serde_json::from_str(r#"{"agent":"lead","from":null,"until":null,"results":null}"#)
                .unwrap();
        assert_eq!(nulls, minimal);

        let full_req = TranscriptRequest {
            agent: "lead".into(),
            session_id: "claude:abc-123".into(),
            from: 1024,
            from_seq: 3,
            until: 4096,
            tail: true,
            max_bytes: 32768,
            talk: true,
            results: "once".into(),
            requests: true,
            session_token: "fd01:1234abcd@400".into(),
        };
        let raw_req = serde_json::to_string(&full_req).unwrap();
        let back_req: TranscriptRequest = serde_json::from_str(&raw_req).unwrap();
        assert_eq!(back_req, full_req);
        // Defaults are omitted on wire for backward compatibility with older peers.
        let min_json = serde_json::to_string(&minimal).unwrap();
        for omitted in ["session_id", "from_seq", "tail"] {
            assert!(
                !min_json.contains(omitted),
                "minimal TranscriptRequest must omit {omitted}: {min_json}"
            );
        }

        let at = Time::date_utc(2026, 12, 9, 1, 0, 0, 0);
        let resp = TranscriptResponse {
            agent: "lead".into(),
            session: TranscriptSession {
                session_id: "sess-1".into(),
                harness: "claude".into(),
                size: 8192,
                mtime: at,
                project: "rmuxai".into(),
                title: "fix bug".into(),
                agent_name: "lead".into(),
                model: "claude-opus-4".into(),
                version: "2.1.0".into(),
                git_branch: "main".into(),
                status: "idle".into(),
                end_reason: String::new(),
                status_at: at,
                parent_session: Some(TranscriptParentSession {
                    session_id: "parent-1".into(),
                    tool_id: "toolu_1".into(),
                }),
                continued_in: "sess-2".into(),
            },
            events: vec![serde_json::json!({"id":"e1","op":"add","kind":"say","at":0})],
            from: -1,
            first_at: 2048,
            has_earlier: true,
            next_from: 4096,
            next_seq: 2,
            size: 8192,
            truncated: false,
            eof: true,
            scrubbed: true,
            session_token: "fd01:1234abcd@800".into(),
            session_changed: false,
        };
        let raw_resp = serde_json::to_string(&resp).unwrap();
        // Path-free by construction: no path/store/cwd keys exist on TranscriptSession.
        let val: serde_json::Value = serde_json::from_str(&raw_resp).unwrap();
        let sess_obj = val["session"].as_object().unwrap();
        for forbidden in ["path", "store", "cwd", "workgroup"] {
            assert!(
                !sess_obj.contains_key(forbidden),
                "TranscriptSession must not serialize {forbidden:?}: {raw_resp}"
            );
        }
        let back_resp: TranscriptResponse = serde_json::from_str(&raw_resp).unwrap();
        assert_eq!(back_resp, resp);

        // TranscriptStreamStart defaults, null tolerance, round-trip, and deny_unknown_fields.
        let empty_start: TranscriptStreamStart = serde_json::from_str("{}").unwrap();
        assert_eq!(empty_start, TranscriptStreamStart::default());
        assert_eq!(serde_json::to_string(&empty_start).unwrap(), "{}");
        let null_start: TranscriptStreamStart = serde_json::from_str(
            r#"{"from":null,"from_seq":null,"session_token":null,"results":null,"session_id":null}"#,
        )
        .unwrap();
        assert_eq!(null_start, empty_start);
        assert!(
            serde_json::from_str::<TranscriptStreamStart>(r#"{"from":0,"bogus":true}"#).is_err(),
            "TranscriptStreamStart must reject unknown fields"
        );
        let full_start = TranscriptStreamStart {
            from: 4096,
            from_seq: 17,
            tail: true,
            max_bytes: 65536,
            session_id: "claude:sess-1".into(),
            session_token: "1:2:abcdef0123456789@1000;p=1:2:0:3:0123456789abcdef".into(),
            talk: true,
            results: "none".into(),
            requests: false,
        };
        assert_eq!(
            serde_json::from_str::<TranscriptStreamStart>(
                &serde_json::to_string(&full_start).unwrap()
            )
            .unwrap(),
            full_start
        );

        // TranscriptStreamFrame tagged NDJSON variants round-trip cleanly.
        let frames = [
            TranscriptStreamFrame::Session(TranscriptStreamSession {
                session: resp.session.clone(),
                session_token: "tok-1@800".into(),
                first_at: 2048,
                has_earlier: true,
                scrubbed: true,
            }),
            TranscriptStreamFrame::Event(
                serde_json::json!({"id":"e1","op":"add","kind":"say","at":0})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                session: resp.session.clone(),
                session_token: "tok-2".into(),
                from: -1,
                scrubbed: true,
            }),
            TranscriptStreamFrame::End(TranscriptStreamEnd {
                reason: "ended".into(),
            }),
            TranscriptStreamFrame::Error(TranscriptStreamError {
                code: "bad_request".into(),
                message: "invalid from".into(),
            }),
        ];
        for frame in frames {
            let line = serde_json::to_string(&frame).unwrap();
            let back: TranscriptStreamFrame = serde_json::from_str(&line).unwrap();
            assert_eq!(back, frame, "frame line: {line}");
        }
    }

    #[test]
    fn action_payload_wire_json_unchanged_and_round_trips() {
        let at = Time::date_utc(2026, 12, 9, 5, 0, 0, 0);

        let resume_req = ResumeRequest {
            agent: "lead".into(),
            resumed_by: String::new(),
        };
        assert_eq!(
            serde_json::to_string(&resume_req).unwrap(),
            r#"{"agent":"lead"}"#
        );
        assert_eq!(
            serde_json::from_str::<ResumeRequest>(r#"{"agent":"lead","resumed_by":null}"#).unwrap(),
            resume_req
        );
        let resume_resp = ResumeResponse {
            name: "lead".into(),
            namespace: "agents".into(),
            session: "agent-lead".into(),
            backend: "claude".into(),
            session_id: "sess-1".into(),
            cwd: "/home/user/repo".into(),
            held: 2,
            status: "idle".into(),
            end_reason: String::new(),
            detail: String::new(),
        };
        assert_eq!(
            serde_json::from_str::<ResumeResponse>(&serde_json::to_string(&resume_resp).unwrap())
                .unwrap(),
            resume_resp
        );

        let revive_req = ReviveRequest {
            agent: "lead".into(),
            handoff: String::new(),
            no_brief: false,
            revived_by: String::new(),
        };
        assert_eq!(
            serde_json::to_string(&revive_req).unwrap(),
            r#"{"agent":"lead"}"#
        );
        let revive_resp = ReviveResponse {
            name: "lead".into(),
            action: "resumed".into(),
            session: "agent-lead".into(),
            backend: "claude".into(),
            session_id: "sess-1".into(),
            cwd: "/home/user/repo".into(),
            held: 0,
            status: "processing".into(),
            detail: String::new(),
            handoff_path: "docs/handoff.md".into(),
            brief_sent: true,
        };
        assert_eq!(
            serde_json::from_str::<ReviveResponse>(&serde_json::to_string(&revive_resp).unwrap())
                .unwrap(),
            revive_resp
        );

        let cleanup_req = CleanupRequest {
            agent: "worker".into(),
            cleaned_by: String::new(),
        };
        assert_eq!(
            serde_json::to_string(&cleanup_req).unwrap(),
            r#"{"agent":"worker"}"#
        );
        let cleanup_resp = CleanupResponse {
            output: "worker: cleaned up\n".into(),
            cleaned: true,
        };
        assert_eq!(
            serde_json::from_str::<CleanupResponse>(&serde_json::to_string(&cleanup_resp).unwrap())
                .unwrap(),
            cleanup_resp
        );

        let logs_req = LogsRequest {
            agent: "lead".into(),
            lines: 40,
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&logs_req).unwrap(),
            r#"{"agent":"lead","lines":40}"#
        );
        assert!(!logs_req.parts());
        let logs_resp = LogsResponse {
            output: "ok\n".into(),
            scrubbed: true,
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_str::<LogsResponse>(&serde_json::to_string(&logs_resp).unwrap())
                .unwrap(),
            logs_resp
        );

        let respond_req = RespondRequest {
            agent: "lead".into(),
            response: RESPONSE_APPROVE.into(),
            force: false,
            expect_tool: "Bash".into(),
        };
        assert_eq!(
            serde_json::to_string(&respond_req).unwrap(),
            r#"{"agent":"lead","response":"approve","expect_tool":"Bash"}"#
        );
        let deliver_resp = DeliverResponse {
            typed: 1,
            held: 0,
            status: "processing".into(),
        };
        assert_eq!(
            serde_json::from_str::<DeliverResponse>(&serde_json::to_string(&deliver_resp).unwrap())
                .unwrap(),
            deliver_resp
        );

        let friction_req = FrictionRequest {
            action: FRICTION_LIST.into(),
            status: "open,accepted".into(),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&friction_req).unwrap(),
            r#"{"action":"list","status":"open,accepted"}"#
        );
        let friction_resp = FrictionResponse {
            entries: vec![FrictionEntry {
                host: "workstation".into(),
                id: 12,
                uid: "u-12".into(),
                status: "open".into(),
                kind: "bug".into(),
                summary: "something broke".into(),
                votes: 2,
                created_at: at,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_str::<FrictionResponse>(
                &serde_json::to_string(&friction_resp).unwrap()
            )
            .unwrap(),
            friction_resp
        );

        let stage_req = StageRequest {
            action: STAGE_STAGE.into(),
            text: "agent decide answer -- hub-d1 yes".into(),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&stage_req).unwrap(),
            r#"{"action":"stage","text":"agent decide answer -- hub-d1 yes"}"#
        );
        let stage_resp = StageResponse {
            host: "workstation".into(),
            active_ns: "wall".into(),
            displays: vec![StageDisplay {
                ns: "wall".into(),
                kind: "wall".into(),
                viewer: "glyph3d".into(),
                running: true,
                active: true,
                terminals: 4,
                staged: 1,
            }],
            staged: Some(StagedInfo {
                ns: "wall".into(),
                id: "staged-1".into(),
                created: true,
                active: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_str::<StageResponse>(&serde_json::to_string(&stage_resp).unwrap())
                .unwrap(),
            stage_resp
        );

        let task_req = TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
            id: "hub-d1".into(),
            answer_verbatim: "Ship it".into(),
            chosen_option: "A".into(),
        }))
        .with_proof(AnswerProof::Relayed {
            from_host: "laptop-2".into(),
            msg_ref: "laptop-2:4".into(),
            msg_created_at: at,
        });
        let task_json = serde_json::to_string(&task_req).unwrap();
        assert!(
            task_json.contains(r#""action":"decide_answer""#),
            "{task_json}"
        );
        assert!(task_json.contains(r#""kind":"relayed""#), "{task_json}");
        assert_eq!(
            serde_json::from_str::<TaskRequest>(&task_json).unwrap(),
            task_req
        );

        // Root `TaskDetail`/`DecisionDetail` remain the manage-view (`fleet`) shapes;
        // RPC detail replies live under `agent_wire::tasks::{TaskDetail, DecisionDetail}`.
        let _fleet_td: TaskDetail = fleet::TaskDetail::default();
        let _fleet_dd: DecisionDetail = fleet::DecisionDetail::default();
        let rpc_reply = TaskReply::Detail(tasks::TaskDetail {
            item: TaskItem {
                id: "hub-t1".into(),
                title: "Wire".into(),
                ..Default::default()
            },
            ..Default::default()
        });
        assert_eq!(
            serde_json::from_str::<TaskReply>(&serde_json::to_string(&rpc_reply).unwrap()).unwrap(),
            rpc_reply
        );

        // Serde defaults for TaskItem and TaskRecordCheckRequest.
        let min_item: TaskItem = serde_json::from_str("{}").unwrap();
        assert_eq!(min_item.priority, TASK_DEFAULT_PRIORITY);
        assert_eq!(min_item.version, 1);
        let min_check: TaskRecordCheckRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(min_check.local_changes, -1);
    }

    #[test]
    fn check_script_base64_round_trips_and_enforces_limits() {
        for raw in [
            b"".as_slice(),
            b"a",
            b"ab",
            b"abc",
            b"#!/bin/sh\necho 'hello world' \x00\xff\n",
        ] {
            let encoded = TaskCheckScriptReply::encode_content(raw);
            let reply = TaskCheckScriptReply {
                content_base64: encoded,
                ..Default::default()
            };
            assert_eq!(reply.decode_content().unwrap(), raw);
        }
        for bad in [
            "abc", "ab=c", "====", "a!bc", "AQ==", "AB==", "AAB=", "AA==AAAA",
        ] {
            let reply = TaskCheckScriptReply {
                content_base64: bad.into(),
                ..Default::default()
            };
            if bad == "AQ==" {
                assert_eq!(reply.decode_content().unwrap(), vec![1u8]);
            } else {
                assert!(reply.decode_content().is_err(), "expected err for {bad:?}");
            }
        }
        let oversized = TaskCheckScriptReply {
            content_base64: TaskCheckScriptReply::encode_content(&vec![
                b'x';
                MAX_CHECK_SCRIPT_BYTES + 1
            ]),
            ..Default::default()
        };
        assert!(oversized.decode_content().is_err());
    }

    #[test]
    fn manage_view_request_defaults_flat_json_and_null_tolerance() {
        assert_eq!(OP_VIEW, "view");
        assert_eq!(DEFAULT_HISTORY, 200);
        assert_eq!(DEFAULT_VIEW_SESSIONS, 200);
        assert_eq!(DEFAULT_VIEW_USAGE_BUDGET_MS, 2000);
        let def = ManageViewRequest::default();
        assert_eq!(def.manage.history, DEFAULT_HISTORY);
        assert_eq!(def.manage.stale_days, DEFAULT_STALE_DAYS);
        assert!(def.hosts.is_empty());
        assert!(!def.local);
        // Empty JSON `{}` decodes identically to `Default` (M1), except for
        // `schema`: a request without it comes from a viewer that predates
        // schema v3 (0), while this build's `Default` speaks v3.
        assert_eq!(def.manage.schema, TASK_CLIENT_SCHEMA);
        let empty = serde_json::from_str::<ManageRequest>("{}").unwrap();
        assert_eq!(empty.schema, 0);
        assert_eq!(
            empty,
            ManageRequest {
                schema: 0,
                ..ManageRequest::default()
            }
        );
        let empty_view = serde_json::from_str::<ManageViewRequest>("{}").unwrap();
        assert_eq!(empty_view.manage.schema, 0);
        let mut def_pre_v3 = ManageViewRequest::default();
        def_pre_v3.manage.schema = 0;
        assert_eq!(empty_view, def_pre_v3);
        // Explicit zeros still override defaults.
        let explicit_zero: ManageViewRequest =
            serde_json::from_str(r#"{"history":0,"stale_days":0}"#).unwrap();
        assert_eq!(explicit_zero.manage.history, 0);
        assert_eq!(explicit_zero.manage.stale_days, 0);

        let req = ManageViewRequest {
            manage: ManageRequest {
                sessions: 50,
                history: 10,
                untracked: true,
                stale_days: 7,
                usage_budget_ms: 1500,
                only: vec![Slice::Agents, Slice::Tasks],
                fresh: true,
                departed: true,
                departed_limit: 25,
                ..Default::default()
            },
            hosts: vec!["laptop-2".into(), "workstation".into()],
            local: false,
        };
        let v = serde_json::to_value(&req).unwrap();
        let obj = v.as_object().unwrap();
        assert!(
            !obj.contains_key("manage"),
            "ManageRequest must be flattened at top level: {v}"
        );
        assert_eq!(obj.get("fresh").and_then(|x| x.as_bool()), Some(true));
        assert_eq!(obj.get("departed").and_then(|x| x.as_bool()), Some(true));
        assert_eq!(
            obj.get("hosts"),
            Some(&serde_json::json!(["laptop-2", "workstation"]))
        );
        assert!(!obj.contains_key("local"), "local=false omitted: {v}");
        let back: ManageViewRequest = serde_json::from_value(v).unwrap();
        assert_eq!(back, req);

        // Null hosts and minimal JSON decode cleanly.
        let null_hosts: ManageViewRequest =
            serde_json::from_str(r#"{"hosts":null,"only":["tasks"],"local":true}"#).unwrap();
        assert!(null_hosts.hosts.is_empty());
        assert_eq!(null_hosts.manage.only, vec![Slice::Tasks]);
        assert!(null_hosts.local);
    }

    #[test]
    fn local_only_manage_and_friction_wire_round_trip() {
        assert_eq!(OP_MANAGE_BACKUP, "manage_backup");
        assert_eq!(OP_MANAGE_PRUNE, "manage_prune");
        assert_eq!(OP_MANAGE_TRACK, "manage_track");
        assert_eq!(OP_MANAGE_UNTRACK, "manage_untrack");
        assert_eq!(OP_FRICTION_RESOLVE, "friction_resolve");

        let backup_req = ManageBackupRequest { keep: 5 };
        assert_eq!(
            serde_json::from_str::<ManageBackupRequest>(
                &serde_json::to_string(&backup_req).unwrap()
            )
            .unwrap(),
            backup_req
        );
        let backup_resp = ManageBackupResponse {
            backup: Backup {
                path: "/var/tmp/rmuxai-20261209-010203.db".into(),
                bytes: 4096,
                at: "2026-12-09T01:02:03Z".into(),
            },
            removed_backups: 1,
            freed_bytes: 2048,
            output: "Backed up.\n".into(),
        };
        assert_eq!(
            serde_json::from_str::<ManageBackupResponse>(
                &serde_json::to_string(&backup_resp).unwrap()
            )
            .unwrap(),
            backup_resp
        );

        let prune_req = ManagePruneRequest {
            older_than: "30d".into(),
            dry_run: true,
            logs: true,
            no_backup: false,
        };
        let pj = serde_json::to_string(&prune_req).unwrap();
        assert!(!pj.contains("no_backup"), "{pj}");
        assert_eq!(
            serde_json::from_str::<ManagePruneRequest>(&pj).unwrap(),
            prune_req
        );
        let mut rows = BTreeMap::new();
        rows.insert("command_log".to_string(), 12);
        let prune_resp = ManagePruneResponse {
            dry_run: true,
            rows,
            total_rows: 12,
            log_files: 2,
            log_bytes: 512,
            backup: None,
            output: "Would delete 12 records.\n".into(),
        };
        assert_eq!(
            serde_json::from_str::<ManagePruneResponse>(
                &serde_json::to_string(&prune_resp).unwrap()
            )
            .unwrap(),
            prune_resp
        );

        let track_req = ManageTrackRequest {
            keys: vec!["claude:s1".into()],
            all: false,
        };
        assert_eq!(
            serde_json::from_str::<ManageTrackRequest>(&serde_json::to_string(&track_req).unwrap())
                .unwrap(),
            track_req
        );
        assert_eq!(
            serde_json::from_str::<ManageTrackRequest>(r#"{"keys":null,"all":true}"#).unwrap(),
            ManageTrackRequest {
                keys: Vec::new(),
                all: true,
            }
        );

        let untrack_req = ManageUntrackRequest {
            keys: vec!["claude:s1".into()],
            force: true,
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_str::<ManageUntrackRequest>(
                &serde_json::to_string(&untrack_req).unwrap()
            )
            .unwrap(),
            untrack_req
        );

        let fr_req = FrictionResolveRequest {
            id: 7,
            note: "fixed".into(),
            wontfix: false,
            only: true,
            linked: false,
        };
        assert_eq!(
            serde_json::from_str::<FrictionResolveRequest>(
                &serde_json::to_string(&fr_req).unwrap()
            )
            .unwrap(),
            fr_req
        );
        let fr_linked = FrictionResolveRequest {
            id: 7,
            linked: true,
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_str::<FrictionResolveRequest>(
                &serde_json::to_string(&fr_linked).unwrap()
            )
            .unwrap(),
            fr_linked
        );
        let fr_resp = FrictionResolveResponse {
            entry: FrictionEntry {
                id: 7,
                host: "workstation".into(),
                status: "resolved".into(),
                resolution: "fixed".into(),
                ..Default::default()
            },
            peers: vec![
                FrictionPeerResult {
                    host: "laptop-2".into(),
                    id: 12,
                    outcome: FrictionPeerOutcome::Unreachable,
                    detail: "offline".into(),
                },
                FrictionPeerResult {
                    host: "phone".into(),
                    id: 3,
                    outcome: FrictionPeerOutcome::Resolved,
                    detail: String::new(),
                },
            ],
            left: vec![FrictionRef {
                host: "laptop-2".into(),
                id: 12,
                uid: "u12".into(),
            }],
            error: String::new(),
            output: "Resolved friction #7.\n".into(),
        };
        assert_eq!(
            serde_json::from_str::<FrictionResolveResponse>(
                &serde_json::to_string(&fr_resp).unwrap()
            )
            .unwrap(),
            fr_resp
        );

        // L3: `dry_run` is required on the wire for prune and untrack.
        assert!(
            serde_json::from_str::<ManagePruneRequest>(r#"{"older_than":"30d"}"#).is_err(),
            "manage_prune omitting dry_run must be refused"
        );
        assert!(
            serde_json::from_str::<ManageUntrackRequest>(r#"{"keys":["claude:abc"]}"#).is_err(),
            "manage_untrack omitting dry_run must be refused"
        );
        let prune_explicit = ManagePruneRequest {
            older_than: "30d".into(),
            dry_run: false,
            ..Default::default()
        };
        let prune_json = serde_json::to_string(&prune_explicit).unwrap();
        assert!(
            prune_json.contains(r#""dry_run":false"#),
            "dry_run=false must always serialize explicitly: {prune_json}"
        );
        let untrack_explicit = ManageUntrackRequest {
            keys: vec!["claude:abc".into()],
            dry_run: false,
            ..Default::default()
        };
        let untrack_json = serde_json::to_string(&untrack_explicit).unwrap();
        assert!(
            untrack_json.contains(r#""dry_run":false"#),
            "dry_run=false must always serialize explicitly: {untrack_json}"
        );
    }

    #[test]
    fn events_unsubscribe_wire_shape_and_task_detail_conversions() {
        let req = ControlRequest {
            id: 9,
            op: ControlOp::EventsUnsubscribe,
        };
        let wire = serde_json::to_string(&req).unwrap();
        assert_eq!(wire, r#"{"id":9,"op":"events_unsubscribe"}"#);
        assert_eq!(serde_json::from_str::<ControlRequest>(&wire).unwrap(), req);

        let now = Time::date_utc(2026, 12, 9, 12, 34, 56, 789_000_000);
        let item = TaskItem {
            id: "hub-t17".into(),
            title: "add events".into(),
            body: "details".into(),
            state: TaskState::Blocked,
            prev_state: Some(TaskState::InProgress),
            blocked_reason: "waiting on decision".into(),
            blocked_by_decision: true,
            parent_id: "hub-t1".into(),
            source: "rmuxai".into(),
            target_hosts: vec!["hub".into(), "laptop-2".into()],
            installed_hosts: vec!["hub".into()],
            owner: "worker@hub".into(),
            claim_host: "hub".into(),
            claim_agent: "worker".into(),
            assigned_by: "lead@hub".into(),
            claimed_at: now,
            self_claimed: true,
            claim_run_id: 42,
            green_revision: "abcdef1".into(),
            landed_revision: "fedcba9".into(),
            priority: 1,
            created_by: "lead@hub".into(),
            created_at: now,
            updated_at: now,
            closed_at: Time::zero(),
            version: 5,
            ..Default::default()
        };
        let dec = Decision {
            id: "hub-d4".into(),
            item_id: "hub-t17".into(),
            kind: DecisionKind::Install,
            blocking: true,
            question: "Install now?".into(),
            question_sha256: "deadbeef".into(),
            options: vec![DecisionOption {
                key: "a".into(),
                label: "Yes".into(),
                detail: "deploy to all".into(),
            }],
            recommendation: "a".into(),
            needs: DecisionNeeds::Person,
            asked_by: "lead@hub".into(),
            asked_at: now,
            status: DecisionStatus::Answered,
            answer_verbatim: "yes".into(),
            answer_kind: AnswerKind::Verbatim,
            chosen_option: "a".into(),
            answered_by: "operator".into(),
            answered_host: "hub".into(),
            answered_at: now,
            proof_kind: Some(ProofKind::Relayed),
            relayed_from_host: "phone".into(),
            relayed_msg_ref: "hub:42".into(),
            proof_key_id: "k1".into(),
            proof_sig: "s1".into(),
            recorded_after_fact: true,
            relayed_msg_at: now,
            note_count: 1,
        };
        let td = tasks::TaskDetail {
            item: item.clone(),
            refs: vec![TaskRef {
                id: 3,
                item_id: "hub-t17".into(),
                source: "rmuxai".into(),
                line: "model-events".into(),
                revision: "1234567".into(),
                subject: "on_event_at".into(),
                verified_on: "hub".into(),
                verified_at: now,
                published: true,
                source_url: "github.com/org/rmuxai".into(),
                is_head: true,
            }],
            deps: vec![TaskDep {
                item_id: "hub-t17".into(),
                depends_on: "hub-t6".into(),
                created_at: now,
            }],
            children: vec![TaskItem {
                id: "hub-t18".into(),
                title: "child".into(),
                created_at: now,
                updated_at: now,
                ..Default::default()
            }],
            decisions: vec![dec.clone()],
            notes: vec![TaskNote {
                id: 9,
                item_id: "hub-t17".into(),
                kind: TaskNoteKind::Transition,
                author: "worker@hub".into(),
                body: "working".into(),
                meta: BTreeMap::from([("k".into(), serde_json::json!(1))]),
                created_at: now,
            }],
            installs: vec![TaskInstall {
                item_id: "hub-t17".into(),
                host: "hub".into(),
                build_revision: "1234567".into(),
                installed_at: now,
                source: TaskInstallSource::FleetBuild,
            }],
            artifacts: vec![TaskArtifact {
                id: 2,
                item_id: "hub-t17".into(),
                kind: TaskArtifactKind::Checkout,
                host: "hub".into(),
                ref_value: "/srv/wt".into(),
                created_by: "lead@hub".into(),
                created_at: now,
                cleaned_at: Time::zero(),
            }],
            registered_check: Some(TaskRegisteredCheck {
                name: "check".into(),
                sha256: "abc".into(),
            }),
            registered_source_dir: "/srv/rmuxai".into(),
            install_skips: BTreeMap::from([("laptop-2".into(), "dirty".into())]),
        };
        let dd = tasks::DecisionDetail {
            decision: dec,
            notes: vec![DecisionNote {
                id: 1,
                decision_id: "hub-d4".into(),
                author: "lead@hub".into(),
                host: "hub".into(),
                body: "confirmed".into(),
                created_at: now,
            }],
            shared_msg_decisions: vec!["hub-d5".into()],
        };

        // Direct From conversions must match JSON wire deserialization identically.
        let td_via_json: fleet::TaskDetail =
            serde_json::from_str(&serde_json::to_string(&td).unwrap()).unwrap();
        let td_direct = fleet::TaskDetail::from(td);
        assert_eq!(td_direct, td_via_json);

        let dd_via_json: fleet::DecisionDetail =
            serde_json::from_str(&serde_json::to_string(&dd).unwrap()).unwrap();
        let dd_direct = fleet::DecisionDetail::from(dd);
        assert_eq!(dd_direct, dd_via_json);

        // Zero timestamps convert to empty strings (matching `manage.rs` rows).
        let zero_item = fleet::TaskRow::from(TaskItem::default());
        assert_eq!(zero_item.created_at, "");
        assert_eq!(zero_item.updated_at, "");
        assert_eq!(zero_item.claimed_at, "");
        assert_eq!(zero_item.closed_at, "");
        let zero_dec = fleet::DecisionRow::from(Decision::default());
        assert_eq!(zero_dec.asked_at, "");
        assert_eq!(zero_dec.answered_at, "");
        assert_eq!(zero_dec.relayed_msg_at, "");
        assert_eq!(zero_dec.proof_kind, "");
    }

    #[test]
    fn validate_transcript_session_id_rules() {
        for ok in [
            "abc123",
            "550e8400-e29b-41d4-a716-446655440000",
            "agent-a1b2c3",
            "claude:550e8400-e29b-41d4-a716-446655440000",
            "agy:conv-sub-1",
            "kimi:sess_1.2",
            "parent:sub:1",
        ] {
            assert!(
                validate_transcript_session_id(ok).is_ok(),
                "expected valid session_id: {ok:?}"
            );
        }
        let too_long = "a".repeat(MAX_TRANSCRIPT_SESSION_ID + 1);
        for bad in [
            "",
            too_long.as_str(),
            "../etc/passwd",
            "a/b",
            "a\\b",
            ".hidden",
            "-dash",
            "a..b",
            "sess.jsonl",
            "sess.JSONL",
            "claude:",
            ":sess",
            "claude::sess",
            "a:b:c:d",
            "claude:-bad",
            "sess with space",
            "sess\nnewline",
            "sess\0nul",
        ] {
            assert!(
                validate_transcript_session_id(bad).is_err(),
                "expected invalid session_id: {bad:?}"
            );
        }
    }
}
