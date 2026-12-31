//! Unit tests for bus client error translation, timeouts, and RPC reply decoding.

use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_wire::text::needs_terminal_sanitize;

use crate::contract::{FleetHost, OP_FLEET, OP_MANAGE, RestartRequest};

use super::conn::{GetError, liveliness_reply_error};
use super::rpc::RpcReplyDecoder;
use super::{
    AliveTimeoutError, DEFAULT_RESTART_TIMEOUT, DEFAULT_RPC_TIMEOUT, RESTART_EXIT_WAIT_TIMEOUT,
    RESTART_PID_REAP_TIMEOUT, SPAWN_TIMEOUT, is_no_responders, restart_rpc_timeout,
};

#[test]
fn unanswered_for_own_host_adds_bus_status_and_identity_hint() {
    // Exact match, case mismatch, and config-vs-identity mismatch all hint.
    for (target, own_host, own_caller) in [
        ("laptop", "laptop", "laptop"),
        ("Laptop", "laptop", "laptop"),
        ("cfg-name", "cfg-name", "id-name"),
        ("id-name", "cfg-name", "id-name"),
    ] {
        let err = GetError::Unanswered.into_error(
            target,
            "status",
            Duration::from_secs(1),
            own_host,
            own_caller,
        );
        assert!(
            is_no_responders(&err),
            "must remain NoRespondersError: {err}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("agent bus status") && msg.contains(&quote(own_caller)),
            "expected bus status + identity hint for target={target:?}: {msg}"
        );
        assert_eq!(format!("{err:#}"), msg);
    }

    // Remote host gets no own-host hint.
    let remote = GetError::Unanswered.into_error(
        "phone",
        "status",
        Duration::from_secs(1),
        "laptop",
        "laptop",
    );
    assert!(is_no_responders(&remote));
    assert!(
        !remote.to_string().contains("agent bus status"),
        "remote host should not get own-host hint: {remote}"
    );
}

#[test]
fn liveliness_reply_error_preserves_partial_keys_on_timeout() {
    let partial = vec!["rmux/hub/alive".to_string(), "rmux/leaf/alive".to_string()];
    let err = liveliness_reply_error("rmux/*/alive", "Timeout", partial.clone());
    let timeout = err
        .downcast_ref::<AliveTimeoutError>()
        .expect("timeout reply must produce AliveTimeoutError");
    assert_eq!(timeout.key, "rmux/*/alive");
    assert_eq!(timeout.detail, "Timeout");
    assert_eq!(timeout.partial_keys, partial);
    assert_eq!(
        format!("{err:#}"),
        "asking for liveliness on rmux/*/alive: Timeout"
    );

    let non_timeout = liveliness_reply_error("rmux/*/alive", "router closed", vec![]);
    assert!(non_timeout.downcast_ref::<AliveTimeoutError>().is_none());
    assert_eq!(
        format!("{non_timeout:#}"),
        "asking for liveliness on rmux/*/alive: router closed"
    );

    let empty = liveliness_reply_error("rmux/*/alive", "", vec![]);
    assert!(empty.downcast_ref::<AliveTimeoutError>().is_none());
    assert_eq!(
        format!("{empty:#}"),
        "asking for liveliness on rmux/*/alive: error"
    );
}

#[test]
fn restart_rpc_timeout_aligns_with_server_bounds() {
    let detach = RestartRequest {
        detach: true,
        ..Default::default()
    };
    assert_eq!(restart_rpc_timeout(&detach), DEFAULT_RPC_TIMEOUT);

    let cancel = RestartRequest {
        cancel: true,
        ..Default::default()
    };
    assert_eq!(restart_rpc_timeout(&cancel), DEFAULT_RPC_TIMEOUT);

    // Synchronous default covers turn wait + /exit + PID reap + spawn + margin.
    let sync_default = RestartRequest::default();
    assert_eq!(
        restart_rpc_timeout(&sync_default),
        DEFAULT_RESTART_TIMEOUT
            + RESTART_EXIT_WAIT_TIMEOUT
            + RESTART_PID_REAP_TIMEOUT
            + SPAWN_TIMEOUT
            + Duration::from_secs(15)
    );

    // Synchronous --with-handoff covers both turn wait and handoff wait.
    let sync_handoff = RestartRequest {
        with_handoff: true,
        ..Default::default()
    };
    assert_eq!(
        restart_rpc_timeout(&sync_handoff),
        DEFAULT_RESTART_TIMEOUT * 2
            + RESTART_EXIT_WAIT_TIMEOUT
            + RESTART_PID_REAP_TIMEOUT
            + SPAWN_TIMEOUT
            + Duration::from_secs(15)
    );

    // Bulk detach_if_busy still budgets turn wait in case a turn starts
    // right after the controller's initial busy check, while `--now` skips
    // turn wait.
    let bulk = RestartRequest {
        detach_if_busy: true,
        ..Default::default()
    };
    assert_eq!(
        restart_rpc_timeout(&bulk),
        DEFAULT_RESTART_TIMEOUT
            + RESTART_EXIT_WAIT_TIMEOUT
            + RESTART_PID_REAP_TIMEOUT
            + SPAWN_TIMEOUT
            + Duration::from_secs(15)
    );

    let now_req = RestartRequest {
        now: true,
        ..Default::default()
    };
    assert_eq!(
        restart_rpc_timeout(&now_req),
        RESTART_EXIT_WAIT_TIMEOUT
            + RESTART_PID_REAP_TIMEOUT
            + SPAWN_TIMEOUT
            + Duration::from_secs(15)
    );

    // Short explicit --timeout still includes exit + reap + spawn.
    let short = RestartRequest {
        timeout_ms: 5_000,
        ..Default::default()
    };
    assert_eq!(
        restart_rpc_timeout(&short),
        Duration::from_secs(5)
            + Duration::from_secs(5)
            + RESTART_PID_REAP_TIMEOUT
            + SPAWN_TIMEOUT
            + Duration::from_secs(15)
    );
}

#[test]
fn rpc_decode_errors_sanitize_terminal_escapes_and_manage_rejects_null() {
    let hostile_slices = r#"{"slices":["\u001b]52;c;cHdu\u0007"]}"#;
    let hostile_state = r#"{"sessions":[{"state":"\u001b[2J\u009b31m"}]}"#;
    let manage_dec = RpcReplyDecoder::new("peer", OP_MANAGE);
    let fleet_dec = RpcReplyDecoder::new("peer", OP_FLEET);

    for (label, payload) in [
        ("HostView slices OSC 52", hostile_slices),
        ("HostView session state CSI/C1", hostile_state),
    ] {
        let raw = serde_json::value::RawValue::from_string(payload.to_string()).unwrap();
        let err_hv = manage_dec
            .decode_data_strict_with(Some(&raw), agent_wire::HostView::from_json_str)
            .unwrap_err();
        let msg_hv = format!("{err_hv:#}");
        assert!(
            !msg_hv.contains('\x1b')
                && !msg_hv.contains('\x07')
                && !msg_hv.contains('\u{009b}')
                && !needs_terminal_sanitize(&msg_hv),
            "{label}: HostView decode error leaked terminal control bytes: {msg_hv:?}"
        );

        let err_fh = fleet_dec.decode_json::<FleetHost>(payload).unwrap_err();
        let msg_fh = format!("{err_fh:#}");
        assert!(
            !msg_fh.contains('\x1b')
                && !msg_fh.contains('\x07')
                && !msg_fh.contains('\u{009b}')
                && !needs_terminal_sanitize(&msg_fh),
            "{label}: FleetHost decode error leaked terminal control bytes: {msg_fh:?}"
        );
    }

    // Malformed outer envelope carrying raw control bytes must also sanitize.
    let err_env = manage_dec
        .decode_envelope(b"{\"ok\":\x1b]52;c;pwn\x07\xc2\x9b}")
        .unwrap_err();
    let msg_env = format!("{err_env:#}");
    assert!(
        !msg_env.contains('\x1b')
            && !msg_env.contains('\x07')
            && !msg_env.contains('\u{009b}')
            && !needs_terminal_sanitize(&msg_env),
        "envelope decode error leaked terminal control bytes: {msg_env:?}"
    );

    // L3: `manage()` (`decode_data_strict_with` + `HostView::from_json_str`)
    // rejects literal JSON `null`, matching pre-Batch-B
    // `from_value::<HostView>(Value::Null)` semantics, while `fleet()`
    // (`decode_data_allow_null`) returns `FleetHost::default()`.
    let null_raw = serde_json::value::RawValue::from_string("null".to_string()).unwrap();
    let manage_err = manage_dec
        .decode_data_strict_with(Some(&null_raw), agent_wire::HostView::from_json_str)
        .unwrap_err();
    assert!(
        manage_err.to_string().contains("malformed manage reply"),
        "unexpected manage null error: {manage_err:#}"
    );

    let fleet_default = fleet_dec
        .decode_data_allow_null::<FleetHost>(Some(&null_raw))
        .unwrap();
    assert_eq!(fleet_default, FleetHost::default());
}
