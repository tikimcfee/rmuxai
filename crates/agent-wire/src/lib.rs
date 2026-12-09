//! Zero-I/O fleet wire contract shared across `agent-bus`, `agent-manage`,
//! `agent-manager-core`, `agent-fleet`, and display clients.
//!
//! Strictly `serde` + `serde_json` + `chrono` only (zero Zenoh, Tokio, SQLite,
//! or TLS), mirroring `g3d-wire`.

pub mod control;
pub mod events;
pub mod fleet;
pub mod rpc;
mod serde_helpers;
pub mod time;
pub mod transcript;
pub mod validate;

pub use control::{
    CONTROL_CLOSE_SLOW_SUBSCRIBER, CONTROL_CLOSE_TOO_MANY_CONNECTIONS, CONTROL_EV_BUS,
    CONTROL_EV_CLOSING, ControlClosingEvent, ControlEvent, ControlHelloData, ControlHostResult,
    ControlOp, ControlRequest, ControlResponse,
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
    AgentRow, Backup, ClaudeLimits, DEFAULT_STALE_DAYS, DEPARTED_LIMIT, DataReport, DecisionDetail,
    DecisionNoteRow, DecisionOptionRow, DecisionRow, ExtraUsage, FleetAgent, FleetFinding,
    FleetFriction, FleetHandoff, FleetHost, FleetJob, FleetLongSession, FleetReport, FleetRequest,
    FleetView, Footprint, FrictionRow, HistoryRow, HostView, Limit, LlmUsage, ManageRequest,
    ManageView, MoneyUsage, QuotaBar, QuotaBars, SNAPSHOT_PATH, SessionRow, SessionState, Slice,
    TaskArtifactRow, TaskDepRow, TaskDetail, TaskInstallRow, TaskNoteRow, TaskRefRow,
    TaskRegisteredCheckRow, TaskRow, Tokens, Usage, canonical_slices, host_slices,
    is_all_host_slices, is_all_slices, parse_slices,
};
pub use rpc::RPCResponse;
pub use time::Time;
pub use transcript::{
    TRANSCRIPT_OFFSET_NONE, TRANSCRIPT_OMITTED_REASON, TranscriptParentSession, TranscriptRequest,
    TranscriptResponse, TranscriptSession, TranscriptStreamEnd, TranscriptStreamError,
    TranscriptStreamFrame, TranscriptStreamSession, TranscriptStreamSessionChanged,
    TranscriptStreamStart,
};
pub use validate::{
    WireError, is_valid_name, validate_agent, validate_bot, validate_client, validate_host,
    validate_terminal,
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
            from: 1024,
            until: 4096,
            max_bytes: 32768,
            talk: true,
            results: "once".into(),
            requests: true,
            session_token: "fd01:1234abcd".into(),
        };
        let raw_req = serde_json::to_string(&full_req).unwrap();
        let back_req: TranscriptRequest = serde_json::from_str(&raw_req).unwrap();
        assert_eq!(back_req, full_req);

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
            next_from: 0,
            size: 8192,
            truncated: false,
            eof: true,
            scrubbed: true,
            session_token: "fd01:1234abcd".into(),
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
            r#"{"from":null,"from_seq":null,"session_token":null,"results":null}"#,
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
            session_token: "1:2:abcdef0123456789;p=1:2:0:3:0123456789abcdef".into(),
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
                session_token: "tok-1".into(),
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
}
