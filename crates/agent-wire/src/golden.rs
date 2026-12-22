//! Golden `control.sock` server-to-client NDJSON wire lines, embedded from
//! `crates/agent-wire/testdata/control/*.json`.
//!
//! `rmuxai`'s own tests assert that the current [`ControlEvent`](crate::ControlEvent),
//! [`ControlClosingEvent`](crate::ControlClosingEvent), and
//! [`ControlResponse`](crate::ControlResponse) serializers produce these exact
//! lines (and that every [`KindedEvent`](crate::KindedEvent) variant has a
//! golden). Downstream consumers (such as the wall) can iterate
//! [`control_events`], [`control_closings`], [`control_replies`], or
//! [`control_lines`] directly through their `agent-wire` dependency so wire or
//! envelope-classification skew fails in CI.

use crate::control::LineKind;

/// Expected envelope classification of a [`GoldenControlLine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoldenLineKind {
    Event,
    Closing,
    Reply,
}

impl GoldenLineKind {
    /// Converts this expected golden kind into the corresponding [`LineKind`].
    pub fn into_line_kind(self) -> LineKind {
        match self {
            Self::Event => LineKind::Event,
            Self::Closing => LineKind::Closing,
            Self::Reply => LineKind::Reply,
        }
    }
}

/// One golden server-to-client NDJSON line from `control.sock` (single line,
/// no trailing newline).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GoldenControlLine {
    /// Fixture stem (matches `crates/agent-wire/testdata/control/<name>.json`).
    pub name: &'static str,
    /// Expected [`GoldenLineKind`] returned by [`crate::classify_line`].
    pub kind: GoldenLineKind,
    /// Exact single-line wire JSON produced by the current serializer.
    pub json: &'static str,
}

const fn trim_eol(s: &'static str) -> &'static str {
    let mut b = s.as_bytes();
    while let [rest @ .., b'\n' | b'\r'] = b {
        b = rest;
    }
    match std::str::from_utf8(b) {
        Ok(trimmed) => trimmed,
        Err(_) => panic!("golden fixture must be valid UTF-8"),
    }
}

// --- `ev: "bus"` (`ControlEvent`) goldens: one per `KindedEvent` variant ---

pub const EVENT_WAITING: &str = trim_eol(include_str!("../testdata/control/event_waiting.json"));
pub const EVENT_CONNECTED: &str =
    trim_eol(include_str!("../testdata/control/event_connected.json"));
pub const EVENT_STATUS: &str = trim_eol(include_str!("../testdata/control/event_status.json"));
pub const EVENT_AGENT: &str = trim_eol(include_str!("../testdata/control/event_agent.json"));
pub const EVENT_SESSION: &str = trim_eol(include_str!("../testdata/control/event_session.json"));
pub const EVENT_CHANGED: &str = trim_eol(include_str!("../testdata/control/event_changed.json"));
pub const EVENT_CHANGED_ROSTER: &str = trim_eol(include_str!(
    "../testdata/control/event_changed_roster.json"
));
pub const EVENT_MESSAGE: &str = trim_eol(include_str!("../testdata/control/event_message.json"));
pub const EVENT_ALIVE: &str = trim_eol(include_str!("../testdata/control/event_alive.json"));
pub const EVENT_FOCUS: &str = trim_eol(include_str!("../testdata/control/event_focus.json"));
pub const EVENT_CLIENT_FOCUS: &str =
    trim_eol(include_str!("../testdata/control/event_client_focus.json"));

// --- `ev: "closing"` (`ControlClosingEvent`) goldens ---

pub const CLOSING_SLOW_SUBSCRIBER: &str = trim_eol(include_str!(
    "../testdata/control/closing_slow_subscriber.json"
));
pub const CLOSING_TOO_MANY_CONNECTIONS: &str = trim_eol(include_str!(
    "../testdata/control/closing_too_many_connections.json"
));

// --- `id: u64` (`ControlResponse`) goldens ---

pub const REPLY_HELLO: &str = trim_eol(include_str!("../testdata/control/reply_hello.json"));
pub const REPLY_OK: &str = trim_eol(include_str!("../testdata/control/reply_ok.json"));
pub const REPLY_ERROR: &str = trim_eol(include_str!("../testdata/control/reply_error.json"));
pub const REPLY_SPAWN_OK: &str = trim_eol(include_str!("../testdata/control/reply_spawn_ok.json"));

const CONTROL_EVENTS: &[GoldenControlLine] = &[
    GoldenControlLine {
        name: "event_waiting",
        kind: GoldenLineKind::Event,
        json: EVENT_WAITING,
    },
    GoldenControlLine {
        name: "event_connected",
        kind: GoldenLineKind::Event,
        json: EVENT_CONNECTED,
    },
    GoldenControlLine {
        name: "event_status",
        kind: GoldenLineKind::Event,
        json: EVENT_STATUS,
    },
    GoldenControlLine {
        name: "event_agent",
        kind: GoldenLineKind::Event,
        json: EVENT_AGENT,
    },
    GoldenControlLine {
        name: "event_session",
        kind: GoldenLineKind::Event,
        json: EVENT_SESSION,
    },
    GoldenControlLine {
        name: "event_changed",
        kind: GoldenLineKind::Event,
        json: EVENT_CHANGED,
    },
    GoldenControlLine {
        name: "event_changed_roster",
        kind: GoldenLineKind::Event,
        json: EVENT_CHANGED_ROSTER,
    },
    GoldenControlLine {
        name: "event_message",
        kind: GoldenLineKind::Event,
        json: EVENT_MESSAGE,
    },
    GoldenControlLine {
        name: "event_alive",
        kind: GoldenLineKind::Event,
        json: EVENT_ALIVE,
    },
    GoldenControlLine {
        name: "event_focus",
        kind: GoldenLineKind::Event,
        json: EVENT_FOCUS,
    },
    GoldenControlLine {
        name: "event_client_focus",
        kind: GoldenLineKind::Event,
        json: EVENT_CLIENT_FOCUS,
    },
];

const CONTROL_CLOSINGS: &[GoldenControlLine] = &[
    GoldenControlLine {
        name: "closing_slow_subscriber",
        kind: GoldenLineKind::Closing,
        json: CLOSING_SLOW_SUBSCRIBER,
    },
    GoldenControlLine {
        name: "closing_too_many_connections",
        kind: GoldenLineKind::Closing,
        json: CLOSING_TOO_MANY_CONNECTIONS,
    },
];

const CONTROL_REPLIES: &[GoldenControlLine] = &[
    GoldenControlLine {
        name: "reply_hello",
        kind: GoldenLineKind::Reply,
        json: REPLY_HELLO,
    },
    GoldenControlLine {
        name: "reply_ok",
        kind: GoldenLineKind::Reply,
        json: REPLY_OK,
    },
    GoldenControlLine {
        name: "reply_error",
        kind: GoldenLineKind::Reply,
        json: REPLY_ERROR,
    },
    GoldenControlLine {
        name: "reply_spawn_ok",
        kind: GoldenLineKind::Reply,
        json: REPLY_SPAWN_OK,
    },
];

const CONTROL_LINES: &[GoldenControlLine] = &[
    CONTROL_EVENTS[0],
    CONTROL_EVENTS[1],
    CONTROL_EVENTS[2],
    CONTROL_EVENTS[3],
    CONTROL_EVENTS[4],
    CONTROL_EVENTS[5],
    CONTROL_EVENTS[6],
    CONTROL_EVENTS[7],
    CONTROL_EVENTS[8],
    CONTROL_EVENTS[9],
    CONTROL_EVENTS[10],
    CONTROL_CLOSINGS[0],
    CONTROL_CLOSINGS[1],
    CONTROL_REPLIES[0],
    CONTROL_REPLIES[1],
    CONTROL_REPLIES[2],
    CONTROL_REPLIES[3],
];

/// All golden `control.sock` pushed bus events (`ev: "bus"`), one per
/// [`KindedEvent`](crate::KindedEvent) variant.
pub fn control_events() -> &'static [GoldenControlLine] {
    CONTROL_EVENTS
}

/// All golden `control.sock` terminal closing events (`ev: "closing"`).
pub fn control_closings() -> &'static [GoldenControlLine] {
    CONTROL_CLOSINGS
}

/// All golden `control.sock` reply lines (`ControlResponse`).
pub fn control_replies() -> &'static [GoldenControlLine] {
    CONTROL_REPLIES
}

/// Every golden server-to-client `control.sock` line (bus events, closing
/// events, and replies).
pub fn control_lines() -> &'static [GoldenControlLine] {
    CONTROL_LINES
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use crate::{
        AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REMOVED, AgentChangeEvent, CAP_READ_FILE,
        CAP_ROSTER, CHANGED_ROSTER, CHANGED_TASKS, CONNECTED_START, CONTROL_CLOSE_SLOW_SUBSCRIBER,
        CONTROL_CLOSE_TOO_MANY_CONNECTIONS, CONTROL_EV_BUS, CONTROL_EV_CLOSING, ChangedEvent,
        ClientFocus, ControlClosingEvent, ControlEvent, ControlHelloData, ControlLine,
        ControlResponse, FocusEvent, KindedEvent, LINE_MESSAGE, LineKind, MESSAGE_DELIVERED,
        MessageLine, SessionEvent, SpawnResponse, StatusEvent, Time, VIA_BUS, classify_line,
        classify_line_bytes, parse_control_line, parse_control_line_bytes,
    };

    use super::*;

    const BUS_INSTANCE: &str = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";

    fn sample_time() -> Time {
        Time::date_utc(2026, 12, 9, 15, 30, 0, 123_456_000)
    }

    fn canonical_events() -> Vec<(&'static str, ControlEvent)> {
        let at = sample_time();
        let wrap = |host_ver, event| ControlEvent {
            ev: CONTROL_EV_BUS.to_string(),
            bus_instance: BUS_INSTANCE.to_string(),
            host_ver,
            event,
        };
        vec![
            (
                "event_waiting",
                wrap(
                    1,
                    KindedEvent::Waiting {
                        for_: "bus".to_string(),
                        host: "h1".to_string(),
                        at,
                    },
                ),
            ),
            (
                "event_connected",
                wrap(
                    2,
                    KindedEvent::Connected {
                        reason: CONNECTED_START.to_string(),
                        at,
                    },
                ),
            ),
            (
                "event_status",
                wrap(
                    3,
                    KindedEvent::Status(StatusEvent {
                        host: "h1".to_string(),
                        agent: "w1".to_string(),
                        status: "processing".to_string(),
                        end_reason: String::new(),
                        event: "PreToolUse".to_string(),
                        detail: "Read".to_string(),
                        tool: "Read".to_string(),
                        session_id: "11111111-2222-3333-4444-555555555555".to_string(),
                        transcript: String::new(),
                        at,
                        delivered_ids: vec![10],
                        superseded_ids: vec![9],
                    }),
                ),
            ),
            (
                "event_agent",
                wrap(
                    4,
                    KindedEvent::Agent(AgentChangeEvent {
                        host: "h1".to_string(),
                        agent: "w1".to_string(),
                        change: AGENT_CHANGE_REMOVED.to_string(),
                        reason: AGENT_CHANGE_REASON_CLEANUP.to_string(),
                        namespace: "agents".to_string(),
                        session: "agent-w1".to_string(),
                        at,
                    }),
                ),
            ),
            (
                "event_session",
                wrap(
                    5,
                    KindedEvent::Session(SessionEvent {
                        host: "h1".to_string(),
                        harness: "claude".to_string(),
                        session_id: "11111111-2222-3333-4444-555555555555".to_string(),
                        event: "Stop".to_string(),
                        status: "idle".to_string(),
                        agent: "w1".to_string(),
                        at,
                    }),
                ),
            ),
            (
                "event_changed",
                wrap(
                    6,
                    KindedEvent::Changed(ChangedEvent {
                        host: "h1".to_string(),
                        what: CHANGED_TASKS.to_string(),
                        id: "h1-t213".to_string(),
                        at,
                    }),
                ),
            ),
            (
                "event_changed_roster",
                wrap(
                    11,
                    KindedEvent::Changed(ChangedEvent {
                        host: "h1".to_string(),
                        what: CHANGED_ROSTER.to_string(),
                        id: "config".to_string(),
                        at,
                    }),
                ),
            ),
            (
                "event_message",
                wrap(
                    7,
                    KindedEvent::Message(MessageLine {
                        r#type: LINE_MESSAGE.to_string(),
                        id: 42,
                        msg: "h1:7".to_string(),
                        origin: "h2".to_string(),
                        from: "lead@h2".to_string(),
                        to: "w1@h1".to_string(),
                        at,
                        state: MESSAGE_DELIVERED.to_string(),
                        via: VIA_BUS.to_string(),
                        preview: "build green".to_string(),
                    }),
                ),
            ),
            (
                "event_alive",
                wrap(
                    8,
                    KindedEvent::Alive {
                        host: "h2".to_string(),
                        up: true,
                        at,
                    },
                ),
            ),
            (
                "event_focus",
                wrap(
                    9,
                    KindedEvent::Focus(FocusEvent {
                        host: "h1".to_string(),
                        agent: "w1".to_string(),
                        session: "agent-w1".to_string(),
                        at,
                        by: "person".to_string(),
                    }),
                ),
            ),
            (
                "event_client_focus",
                wrap(
                    10,
                    KindedEvent::ClientFocus(ClientFocus {
                        host: "h1".to_string(),
                        target_host: "h2".to_string(),
                        client: "wall".to_string(),
                        ns: "agents".to_string(),
                        terminal: "agent-w1".to_string(),
                        session: "agent-w1".to_string(),
                        agent: Some("w1".to_string()),
                        for_bot: None,
                        at,
                        cleared: false,
                    }),
                ),
            ),
        ]
    }

    fn canonical_closings() -> Vec<(&'static str, ControlClosingEvent)> {
        vec![
            (
                "closing_slow_subscriber",
                ControlClosingEvent {
                    ev: CONTROL_EV_CLOSING.to_string(),
                    reason: CONTROL_CLOSE_SLOW_SUBSCRIBER.to_string(),
                    limit_bytes: 8 * 1024 * 1024,
                    message: "event queue exceeded 8388608 bytes; closing connection".to_string(),
                },
            ),
            (
                "closing_too_many_connections",
                ControlClosingEvent {
                    ev: CONTROL_EV_CLOSING.to_string(),
                    reason: CONTROL_CLOSE_TOO_MANY_CONNECTIONS.to_string(),
                    limit_bytes: 0,
                    message: "control.sock reached 64 active connections".to_string(),
                },
            ),
        ]
    }

    fn canonical_replies() -> Vec<(&'static str, ControlResponse)> {
        let hello = ControlHelloData {
            local_host: "h1".to_string(),
            bus_instance: BUS_INSTANCE.to_string(),
            host_ver: 10,
            stream_socket: "stream.sock".to_string(),
            data_socket: None,
            capabilities: vec![
                "rpc".to_string(),
                "events".to_string(),
                "focus".to_string(),
                "transcript".to_string(),
                "view".to_string(),
                "manage_ops".to_string(),
                "events_unsubscribe".to_string(),
                "transcript_tail".to_string(),
                "transcript_session".to_string(),
                CAP_ROSTER.to_string(),
                CAP_READ_FILE.to_string(),
            ],
        };
        let hello_raw = serde_json::value::to_raw_value(&hello).unwrap();
        let ok_raw = serde_json::value::to_raw_value(&serde_json::json!({"host": "h1"})).unwrap();
        let spawn_raw = serde_json::value::to_raw_value(&SpawnResponse {
            name: "claude-1".to_string(),
            host: "h1".to_string(),
            status: Some("idle".to_string()),
        })
        .unwrap();
        vec![
            (
                "reply_hello",
                ControlResponse {
                    id: 0,
                    ok: true,
                    bus_instance: BUS_INSTANCE.to_string(),
                    host_ver: 10,
                    error: String::new(),
                    data: Some(hello_raw),
                },
            ),
            (
                "reply_ok",
                ControlResponse {
                    id: 1,
                    ok: true,
                    bus_instance: BUS_INSTANCE.to_string(),
                    host_ver: 11,
                    error: String::new(),
                    data: Some(ok_raw),
                },
            ),
            (
                "reply_error",
                ControlResponse {
                    id: 2,
                    ok: false,
                    bus_instance: String::new(),
                    host_ver: 0,
                    error: "unknown op".to_string(),
                    data: None,
                },
            ),
            (
                "reply_spawn_ok",
                ControlResponse {
                    id: 3,
                    ok: true,
                    bus_instance: BUS_INSTANCE.to_string(),
                    host_ver: 12,
                    error: String::new(),
                    data: Some(spawn_raw),
                },
            ),
        ]
    }

    /// Exhaustive discriminant tag for [`KindedEvent`] — no wildcard arm, so
    /// adding a new `KindedEvent` variant fails to compile here until a
    /// matching golden fixture is added.
    fn kinded_variant_tag(ev: &KindedEvent) -> &'static str {
        match ev {
            KindedEvent::Waiting { .. } => "waiting",
            KindedEvent::Connected { .. } => "connected",
            KindedEvent::Status(_) => "status",
            KindedEvent::Agent(_) => "agent",
            KindedEvent::Session(_) => "session",
            KindedEvent::Changed(_) => "changed",
            KindedEvent::Message(_) => "message",
            KindedEvent::Alive { .. } => "alive",
            KindedEvent::Focus(_) => "focus",
            KindedEvent::ClientFocus(_) => "client_focus",
        }
    }

    const ALL_KINDED_TAGS: &[&str] = &[
        "waiting",
        "connected",
        "status",
        "agent",
        "session",
        "changed",
        "message",
        "alive",
        "focus",
        "client_focus",
    ];

    #[test]
    fn golden_control_events_match_current_serializer_and_cover_every_kinded_variant() {
        let canonical = canonical_events();
        let goldens = control_events();
        assert_eq!(
            goldens.len(),
            canonical.len(),
            "golden::control_events() count must match canonical events"
        );

        let mut seen_tags = BTreeSet::new();
        for (golden, (name, value)) in goldens.iter().zip(canonical.iter()) {
            assert_eq!(golden.name, *name);
            assert_eq!(golden.kind, GoldenLineKind::Event);
            assert!(
                !golden.json.contains('\n') && !golden.json.contains('\r'),
                "{}: golden must be a single NDJSON line",
                golden.name
            );
            let encoded = serde_json::to_string(value).unwrap();
            assert_eq!(
                encoded, golden.json,
                "golden {} drifted from current ControlEvent serializer; update testdata/control/{}.json intentionally",
                golden.name, golden.name
            );

            assert_eq!(classify_line(golden.json), LineKind::Event);
            assert_eq!(classify_line_bytes(golden.json.as_bytes()), LineKind::Event);

            match parse_control_line(golden.json) {
                ControlLine::Event(decoded) => {
                    assert_eq!(*decoded, *value, "round-trip mismatch for {}", golden.name);
                    seen_tags.insert(kinded_variant_tag(&decoded.event));
                }
                other => panic!(
                    "{}: expected ControlLine::Event, got {other:?}",
                    golden.name
                ),
            }
        }

        let expected_tags: BTreeSet<&str> = ALL_KINDED_TAGS.iter().copied().collect();
        assert_eq!(
            seen_tags, expected_tags,
            "every KindedEvent variant must have a golden in golden::control_events()"
        );
    }

    #[test]
    fn golden_control_closings_and_replies_match_current_serializer() {
        let closings = canonical_closings();
        assert_eq!(control_closings().len(), closings.len());
        for (golden, (name, value)) in control_closings().iter().zip(closings.iter()) {
            assert_eq!(golden.name, *name);
            assert_eq!(golden.kind, GoldenLineKind::Closing);
            let encoded = serde_json::to_string(value).unwrap();
            assert_eq!(
                encoded, golden.json,
                "golden {} drifted from current ControlClosingEvent serializer",
                golden.name
            );
            assert_eq!(classify_line(golden.json), LineKind::Closing);
            match parse_control_line(golden.json) {
                ControlLine::Closing(decoded) => assert_eq!(decoded, *value),
                other => panic!(
                    "{}: expected ControlLine::Closing, got {other:?}",
                    golden.name
                ),
            }
        }

        let replies = canonical_replies();
        assert_eq!(control_replies().len(), replies.len());
        for (golden, (name, value)) in control_replies().iter().zip(replies.iter()) {
            assert_eq!(golden.name, *name);
            assert_eq!(golden.kind, GoldenLineKind::Reply);
            let encoded = serde_json::to_string(value).unwrap();
            assert_eq!(
                encoded, golden.json,
                "golden {} drifted from current ControlResponse serializer",
                golden.name
            );
            assert_eq!(classify_line(golden.json), LineKind::Reply);
            match parse_control_line(golden.json) {
                ControlLine::Reply(decoded) => {
                    assert_eq!(decoded.id, value.id);
                    assert_eq!(decoded.ok, value.ok);
                    assert_eq!(decoded.bus_instance, value.bus_instance);
                    assert_eq!(decoded.host_ver, value.host_ver);
                    assert_eq!(decoded.error, value.error);
                    assert_eq!(
                        decoded.data.as_deref().map(|r| r.get()),
                        value.data.as_deref().map(|r| r.get())
                    );
                }
                other => panic!(
                    "{}: expected ControlLine::Reply, got {other:?}",
                    golden.name
                ),
            }
        }
    }

    #[test]
    fn golden_control_lines_covers_every_file_on_disk() {
        let all = control_lines();
        assert_eq!(
            all.len(),
            control_events().len() + control_closings().len() + control_replies().len()
        );
        let mut names = BTreeSet::new();
        for g in all {
            assert!(
                names.insert(g.name.to_string()),
                "duplicate golden name {}",
                g.name
            );
            assert_eq!(classify_line(g.json), g.kind.into_line_kind());
            let mut with_nl = g.json.as_bytes().to_vec();
            with_nl.push(b'\n');
            assert_eq!(classify_line_bytes(&with_nl), g.kind.into_line_kind());
            match (g.kind, parse_control_line_bytes(&with_nl)) {
                (GoldenLineKind::Event, ControlLine::Event(_))
                | (GoldenLineKind::Closing, ControlLine::Closing(_))
                | (GoldenLineKind::Reply, ControlLine::Reply(_)) => {}
                (want, got) => panic!("{}: expected {want:?}, got {got:?}", g.name),
            }
        }

        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/control");
        let mut on_disk = BTreeSet::new();
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                let stem = path.file_stem().unwrap().to_str().unwrap().to_string();
                on_disk.insert(stem);
            }
        }
        assert_eq!(
            on_disk, names,
            "every testdata/control/*.json file must be exported in golden::control_lines()"
        );
    }

    #[test]
    fn classify_and_parse_edge_cases() {
        // String record id on ChangedEvent must classify as Event, never fail on u64 id.
        assert_eq!(classify_line(EVENT_CHANGED), LineKind::Event);
        // Numeric event id on MessageLine must classify as Event, never Reply.
        assert_eq!(classify_line(EVENT_MESSAGE), LineKind::Event);
        // Null id on an event is still an Event.
        assert_eq!(
            classify_line(r#"{"ev":"bus","id":null,"kind":"connected","reason":"start"}"#),
            LineKind::Event
        );
        // Explicit null ev with numeric id is a Reply.
        assert_eq!(
            classify_line(r#"{"ev":null,"id":7,"ok":true}"#),
            LineKind::Reply
        );
        // Forward-compatible unknown ev marker.
        assert_eq!(
            classify_line(r#"{"ev":"future_notice","id":"abc"}"#),
            LineKind::UnknownEvent("future_notice".to_string())
        );
        assert!(matches!(
            parse_control_line(r#"{"ev":"future_notice","id":"abc"}"#),
            ControlLine::UnknownEvent(ref s) if s == "future_notice"
        ));
        // Neither id nor ev, null id, non-string ev, non-object JSON, empty, invalid UTF-8.
        for bad in [
            "{}",
            r#"{"id":null,"ok":true}"#,
            r#"{"ev":123}"#,
            "",
            "   ",
            "{",
            "[]",
            "42",
            "null",
        ] {
            assert!(
                matches!(classify_line(bad), LineKind::Other(_)),
                "expected LineKind::Other for {bad:?}, got {:?}",
                classify_line(bad)
            );
            assert!(
                matches!(parse_control_line(bad), ControlLine::Other(_)),
                "expected ControlLine::Other for {bad:?}"
            );
        }
        assert!(matches!(
            classify_line_bytes(&[0xff, 0xfe]),
            LineKind::Other(_)
        ));
        assert!(matches!(
            parse_control_line_bytes(&[0xff, 0xfe]),
            ControlLine::Other(_)
        ));
        // Valid envelope with malformed body: classify succeeds on envelope, parse returns Other.
        assert_eq!(
            classify_line(r#"{"ev":"bus","kind":"not_a_real_kind"}"#),
            LineKind::Event
        );
        assert!(matches!(
            parse_control_line(r#"{"ev":"bus","kind":"not_a_real_kind"}"#),
            ControlLine::Other(ref s) if s.starts_with("event:")
        ));
        assert_eq!(
            classify_line(r#"{"id":"not_a_u64","ok":true}"#),
            LineKind::Reply
        );
        assert!(matches!(
            parse_control_line(r#"{"id":"not_a_u64","ok":true}"#),
            ControlLine::Other(ref s) if s.starts_with("reply:")
        ));
    }
}
