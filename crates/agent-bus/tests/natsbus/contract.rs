//! Port of `tests/natsbus/contract_test.go`.

use std::time::Duration;

use agent_bus::{
    AgentRef, FrictionEntry, OP_STATUS, Time, parse_agent_ref, subject_all_focus,
    subject_all_status, subject_focus, subject_local, subject_rpc_any_caller, subject_rpc_from,
    subject_status, validate_agent_binary,
};

use crate::common::TestBus;

#[test]
fn test_parse_agent_ref() {
    let cases = [
        ("helper", Some(AgentRef::local("helper"))),
        ("helper@air-1", Some(AgentRef::new("helper", "air-1"))),
        ("helper@", None),
        ("@air", None),
        ("a.b@air", None),
        ("helper@air.local", None),
        ("helper@*", None),
    ];
    for (input, want) in cases {
        match (parse_agent_ref(input), want) {
            (Ok(got), Some(want)) => {
                assert_eq!(got, want, "parse_agent_ref({input:?})");
                assert_eq!(got.to_string(), input, "to_string({input:?})");
            }
            (Err(_), None) => {}
            (res, want) => panic!("parse_agent_ref({input:?}) = {res:?}, want {want:?}"),
        }
    }
}

#[test]
fn test_subjects() {
    assert_eq!(
        subject_rpc_from("air", OP_STATUS, "hub"),
        "rmux/air/rpc/status/hub"
    );
    assert_eq!(
        subject_rpc_any_caller("air", OP_STATUS),
        "rmux/air/rpc/status/*"
    );
    assert_eq!(
        subject_status("air", "helper"),
        "rmux/air/agent/helper/status"
    );
    assert_eq!(subject_all_status("*"), "rmux/*/agent/*/status");
    assert_eq!(subject_local("air", "bus"), "rmux/air/local/bus");
    assert_eq!(subject_focus("air"), "rmux/air/focus");
    assert_eq!(subject_all_focus(), "rmux/*/focus");
    // Each is a key expression Zenoh accepts as is (canonical: no `**/**`,
    // no empty chunks).
    for k in [
        subject_rpc_from("air", OP_STATUS, "hub"),
        subject_rpc_any_caller("air", OP_STATUS),
        subject_rpc_from("*", "*", "*"),
        subject_all_status("*"),
        subject_local("air", "flush"),
        subject_all_focus(),
    ] {
        zenoh::key_expr::KeyExpr::new(k.clone())
            .unwrap_or_else(|e| panic!("{k:?} isn't a key expression: {e}"));
    }

    assert!(validate_agent_binary("/usr/local/bin/agent").is_ok());
    assert!(validate_agent_binary("relative/agent").is_err());
    assert!(validate_agent_binary("/tmp/bad space/agent").is_err());
    assert!(validate_agent_binary("/tmp/'quote'/agent").is_err());
}

#[test]
fn test_friction_entry_omitzero_resolved_at() {
    let open = FrictionEntry {
        host: "hub".to_string(),
        id: 1,
        uid: "u1".to_string(),
        status: "open".to_string(),
        votes: 0,
        resolved_at: Time::zero(),
        ..Default::default()
    };
    let json = serde_json::to_string(&open).unwrap();
    assert!(
        !json.contains("resolved_at"),
        "zero resolved_at should be omitted: {json}"
    );

    let resolved = FrictionEntry {
        resolved_at: Time::date_utc(2026, 11, 20, 12, 0, 0, 0),
        ..open
    };
    let json = serde_json::to_string(&resolved).unwrap();
    assert!(
        json.contains("\"resolved_at\":\"2026-11-20T12:00:00Z\""),
        "{json}"
    );
}

#[test]
fn test_natstest_round_trip() {
    let Some(bus) = TestBus::start() else {
        return;
    };
    let other = bus.connect_another();

    let mut sub = other.subscribe(&subject_all_status("*")).unwrap();
    other.flush().unwrap();
    bus.conn
        .publish(&subject_status("air", "helper"), b"{}".to_vec())
        .unwrap();
    bus.conn.flush().unwrap();
    sub.next_msg(Duration::from_secs(2))
        .expect("event not received");
}

#[test]
fn test_list_response_attach_flags_serde() {
    use agent_bus::{ATTACH_FLAGS, ListResponse};

    // Empty attach_flags is omitted on the wire for backwards compatibility.
    let empty = ListResponse::default();
    let json = serde_json::to_string(&empty).unwrap();
    assert!(!json.contains("attach_flags"), "{json}");

    // Older hosts omitting attach_flags (or sending null) deserialize to empty.
    let from_old: ListResponse = serde_json::from_str(r#"{"agents":[]}"#).unwrap();
    assert!(from_old.attach_flags.is_empty());
    let from_null: ListResponse =
        serde_json::from_str(r#"{"agents":[],"attach_flags":null}"#).unwrap();
    assert!(from_null.attach_flags.is_empty());

    // Modern hosts round-trip ATTACH_FLAGS cleanly.
    let modern = ListResponse {
        attach_flags: ATTACH_FLAGS.iter().map(|s| (*s).to_string()).collect(),
        ..Default::default()
    };
    let wire = serde_json::to_string(&modern).unwrap();
    let back: ListResponse = serde_json::from_str(&wire).unwrap();
    assert_eq!(back.attach_flags, modern.attach_flags);
}

#[test]
fn test_resume_response_namespace_serde() {
    use agent_bus::ResumeResponse;

    let empty = ResumeResponse::default();
    let json = serde_json::to_string(&empty).unwrap();
    assert!(!json.contains("namespace"), "{json}");

    let from_old: ResumeResponse =
        serde_json::from_str(r#"{"name":"w","session":"agent-w"}"#).unwrap();
    assert!(from_old.namespace.is_empty());

    let modern = ResumeResponse {
        name: "w".into(),
        namespace: "agents".into(),
        session: "agent-w".into(),
        ..Default::default()
    };
    let wire = serde_json::to_string(&modern).unwrap();
    let back: ResumeResponse = serde_json::from_str(&wire).unwrap();
    assert_eq!(back.namespace, "agents");
}
