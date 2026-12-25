use std::io::Write;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use zenoh::Wait;
use zenoh::qos::CongestionControl;

use crate::contract::{
    STREAM_CHUNK_MAX, STREAM_DIR_C2S, STREAM_DIR_S2C, STREAM_WINDOW, stream_open_caller_of,
    stream_token_parts, subject_stream_data, subject_stream_open, subject_stream_open_any_caller,
    subject_stream_token, validate_stream_id, validate_stream_service,
};
use crate::runtime::Context;

use super::link_state::{LinkState, WatcherSlot, encode_probe_barrier, parse_probe_barrier};
use super::pump::{PumpRole, run_stream_pump};
use super::tests_pump::{UNIT_TIMEOUT, in_process_zenoh_session, make_pump_parts, read_to_end};
use super::{
    FRAME_TAG_DATA, FRAME_TAG_FIN, FRAME_TAG_RST, FRAME_TAG_WIN, FrameError, LinkFeedEvent,
    LinkTracker, STREAM_PRIORITY, StreamErrorCode, StreamFrame,
};

#[test]
fn frame_round_trip_data_win_fin_rst() {
    let data = StreamFrame::Data {
        seq: 42,
        payload: b"hello world".to_vec(),
    };
    let enc = data.encode().unwrap();
    assert_eq!(enc[0], FRAME_TAG_DATA);
    assert_eq!(enc.len(), 9 + 11);
    assert_eq!(StreamFrame::decode(&enc).unwrap(), data);

    let max_chunk = StreamFrame::Data {
        seq: u64::MAX,
        payload: vec![0xab; STREAM_CHUNK_MAX],
    };
    let enc_max = max_chunk.encode().unwrap();
    assert_eq!(StreamFrame::decode(&enc_max).unwrap(), max_chunk);

    let win = StreamFrame::Win {
        acked_total: STREAM_WINDOW as u64 * 100,
    };
    let enc_win = win.encode().unwrap();
    assert_eq!(enc_win[0], FRAME_TAG_WIN);
    assert_eq!(enc_win.len(), 9);
    assert_eq!(StreamFrame::decode(&enc_win).unwrap(), win);

    let fin = StreamFrame::Fin;
    let enc_fin = fin.encode().unwrap();
    assert_eq!(enc_fin, vec![FRAME_TAG_FIN]);
    assert_eq!(StreamFrame::decode(&enc_fin).unwrap(), fin);

    let rst = StreamFrame::Rst;
    let enc_rst = rst.encode().unwrap();
    assert_eq!(enc_rst, vec![FRAME_TAG_RST]);
    assert_eq!(StreamFrame::decode(&enc_rst).unwrap(), rst);
}

#[test]
fn frame_rejects_malformed_and_out_of_bounds() {
    assert_eq!(StreamFrame::decode(&[]), Err(FrameError::Empty));
    assert_eq!(
        StreamFrame::decode(&[0x99]),
        Err(FrameError::UnknownTag(0x99))
    );

    assert_eq!(
        StreamFrame::decode(&[FRAME_TAG_DATA, 0, 1, 2]),
        Err(FrameError::TruncatedData(4))
    );
    let mut zero_seq = vec![FRAME_TAG_DATA];
    zero_seq.extend_from_slice(&0u64.to_be_bytes());
    zero_seq.push(b'a');
    assert_eq!(StreamFrame::decode(&zero_seq), Err(FrameError::ZeroSeq));
    assert_eq!(StreamFrame::encode_data(0, b"a"), Err(FrameError::ZeroSeq));

    let mut empty_data = vec![FRAME_TAG_DATA];
    empty_data.extend_from_slice(&1u64.to_be_bytes());
    assert_eq!(StreamFrame::decode(&empty_data), Err(FrameError::EmptyData));
    assert_eq!(StreamFrame::encode_data(1, &[]), Err(FrameError::EmptyData));

    let mut oversize = vec![FRAME_TAG_DATA];
    oversize.extend_from_slice(&1u64.to_be_bytes());
    oversize.resize(9 + STREAM_CHUNK_MAX + 1, 0);
    assert_eq!(
        StreamFrame::decode(&oversize),
        Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
    );
    assert_eq!(
        StreamFrame::encode_data(1, &vec![0; STREAM_CHUNK_MAX + 1]),
        Err(FrameError::OversizeData(STREAM_CHUNK_MAX + 1))
    );

    assert_eq!(
        StreamFrame::decode(&[FRAME_TAG_WIN, 0, 0, 1]),
        Err(FrameError::InvalidWinLen(4))
    );
    assert_eq!(
        StreamFrame::decode(&[FRAME_TAG_WIN, 0, 0, 0, 1]),
        Err(FrameError::InvalidWinLen(5))
    );
    let mut zero_win = vec![FRAME_TAG_WIN];
    zero_win.extend_from_slice(&0u64.to_be_bytes());
    assert_eq!(
        StreamFrame::decode(&zero_win),
        Err(FrameError::InvalidWinAck(0))
    );
    assert_eq!(
        StreamFrame::encode_win(0),
        Err(FrameError::InvalidWinAck(0))
    );

    assert_eq!(
        StreamFrame::decode(&[FRAME_TAG_FIN, 0]),
        Err(FrameError::InvalidFinLen(2))
    );
    assert_eq!(
        StreamFrame::decode(&[FRAME_TAG_RST, 0]),
        Err(FrameError::InvalidRstLen(2))
    );
}

#[test]
fn stream_subjects_and_parsers() {
    assert_eq!(
        subject_stream_open("workstation", "laptop-2"),
        "rmux/workstation/stream/open/laptop-2"
    );
    assert_eq!(
        subject_stream_open_any_caller("workstation"),
        "rmux/workstation/stream/open/*"
    );
    assert_eq!(
        subject_stream_token("laptop-2", "abc123"),
        "rmux/laptop-2/stream/abc123"
    );
    assert_eq!(
        subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_C2S),
        "rmux/workstation/s/laptop-2/abc123/c2s"
    );
    assert_eq!(
        subject_stream_data("workstation", "laptop-2", "abc123", STREAM_DIR_S2C),
        "rmux/workstation/s/laptop-2/abc123/s2c"
    );

    assert_eq!(
        stream_open_caller_of("rmux/workstation/stream/open/laptop-2").unwrap(),
        "laptop-2"
    );
    for bad in [
        "rmux/workstation/stream/open",
        "rmux/workstation/stream/open/*",
        "rmux/workstation/stream/open/laptop-2/extra",
        "rmux/*/stream/open/laptop-2",
        "rmux/workstation/rpc/stream/laptop-2",
    ] {
        assert!(stream_open_caller_of(bad).is_err(), "accepted {bad}");
    }

    assert_eq!(
        stream_token_parts("rmux/laptop-2/stream/deadbeef"),
        Some(("laptop-2", "deadbeef"))
    );
    for bad in [
        "rmux/laptop-2/stream/open/extra",
        "rmux/laptop-2/stream/*",
        "rmux/*/stream/deadbeef",
        "rmux/laptop-2/other/deadbeef",
    ] {
        assert_eq!(stream_token_parts(bad), None, "accepted {bad}");
    }

    assert!(validate_stream_id("0123456789abcdef_XYZ-1").is_ok());
    assert!(validate_stream_id("").is_err());
    assert!(validate_stream_id("bad/id").is_err());
    assert!(validate_stream_id(&"a".repeat(65)).is_err());

    assert!(validate_stream_service("termd/agents").is_ok());
    assert!(validate_stream_service("").is_err());
    assert!(validate_stream_service("termd/bad space").is_err());
    assert!(validate_stream_service("termd/bad\nline").is_err());
}

/// Deterministic unit test for `LinkState` probe-generation isolation,
/// generation barrier clearing, and `not_ready` -> `host_offline` upgrade.
#[test]
fn link_state_probe_generations_and_not_ready_upgrade() {
    let mut st = LinkState::new();
    let (tx, rx) = std::sync::mpsc::sync_channel(64);
    st.watchers
        .watchers
        .insert(1, WatcherSlot { tx, wake: None });

    for h in ["host-a", "host-b"] {
        st.alive_hosts.insert(h.to_string());
        st.serves_stream_hosts.insert(h.to_string());
        st.maybe_mark_ready(h);
    }
    assert!(matches!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link { ref host, up: true, ver: 1, .. } if host == "host-a"
    ));
    assert!(matches!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link { ref host, up: true, ver: 1, .. } if host == "host-b"
    ));

    // Probe gen 1 arms "waking" on both; concurrent probe gen 2 arms
    // "network_changed" on host-b only. Clearing gen 1 must NOT clear gen 2.
    st.probes
        .pending_down_reason
        .insert("host-a".to_string(), (1, "waking"));
    st.probes
        .pending_down_reason
        .insert("host-b".to_string(), (1, "waking"));
    st.probes
        .pending_down_reason
        .insert("host-b".to_string(), (2, "network_changed"));

    // Clear gen 1 (barrier processed) -> host-a falls back to host_offline,
    // while host-b still consumes gen 2's "network_changed".
    st.probes.pending_down_reason.retain(|_, (g, _)| *g != 1);

    st.alive_hosts.remove("host-a");
    st.maybe_mark_down("host-a", None);
    assert_eq!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link {
            host: "host-a".to_string(),
            up: false,
            reason: Some("host_offline".to_string()),
            ver: 2,
        }
    );

    st.alive_hosts.remove("host-b");
    st.maybe_mark_down("host-b", None);
    assert_eq!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link {
            host: "host-b".to_string(),
            up: false,
            reason: Some("network_changed".to_string()),
            ver: 2,
        }
    );

    // Bring host-a back up, drop serves/stream (`not_ready`), then drop
    // alive (`host_offline` reason upgrade with bumped ver).
    st.alive_hosts.insert("host-a".to_string());
    st.serves_stream_hosts.insert("host-a".to_string());
    st.maybe_mark_ready("host-a");
    assert_eq!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link {
            host: "host-a".to_string(),
            up: true,
            reason: None,
            ver: 3,
        }
    );

    st.serves_stream_hosts.remove("host-a");
    st.maybe_mark_down("host-a", Some("not_ready"));
    assert_eq!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link {
            host: "host-a".to_string(),
            up: false,
            reason: Some("not_ready".to_string()),
            ver: 4,
        }
    );

    st.alive_hosts.remove("host-a");
    st.maybe_mark_down("host-a", None);
    assert_eq!(
        rx.try_recv().unwrap(),
        LinkFeedEvent::Link {
            host: "host-a".to_string(),
            up: false,
            reason: Some("host_offline".to_string()),
            ver: 5,
        }
    );
}

/// L2: two `LinkTracker`s on the same host carry distinct random nonces so
/// one tracker's `probe_barrier` payload never matches or clears the other's
/// armed probe reasons, even with identical `(session_id, pgen)`.
#[test]
fn probe_barrier_isolates_trackers_by_nonce() {
    let t1 = LinkTracker::new("host-a", None);
    let t2 = LinkTracker::new("host-a", None);
    assert_ne!(t1.tracker_nonce, t2.tracker_nonce);

    let b1 = encode_probe_barrier(&t1.tracker_nonce, 1, 7);
    let b2 = encode_probe_barrier(&t2.tracker_nonce, 1, 7);
    assert_eq!(parse_probe_barrier(&b1, &t1.tracker_nonce, 1), Some(7));
    assert_eq!(parse_probe_barrier(&b2, &t1.tracker_nonce, 1), None);
    assert_eq!(parse_probe_barrier(&b1, &t1.tracker_nonce, 2), None);
    assert_eq!(parse_probe_barrier(&b1[..16], &t1.tracker_nonce, 1), None);
}

/// M1: `LinkTracker::stop()` notifies `state_cv` so a `probe()` parked in
/// `wait_probe_barrier` wakes promptly instead of stalling for `open_timeout`
/// (60 s here, strictly above `UNIT_TIMEOUT`).
#[test]
fn stop_wakes_parked_probe_barrier_promptly() {
    let tracker = LinkTracker::with_options("host-a", None, STREAM_WINDOW, Duration::from_secs(60));
    {
        let mut st = tracker.state.lock().unwrap();
        st.bus_up = true;
        st.session_id = 1;
        st.probes
            .pending_down_reason
            .insert("host-b".to_string(), (42, "waking"));
    }

    let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let t_bg = Arc::clone(&tracker);
    let waiter = std::thread::spawn(move || {
        let mut signaled = false;
        t_bg.wait_probe_barrier(1, 42, || {
            if !signaled {
                signaled = true;
                let _ = parked_tx.send(());
            }
        });
        let _ = done_tx.send(());
    });

    // `on_wait` runs while holding `tracker.state` right before
    // `state_cv.wait_timeout` atomically unlocks it, so `tracker.stop()`
    // acquires `tracker.state` strictly after the waiter is parked.
    parked_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
    tracker.stop();

    done_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("LinkTracker::stop() must wake parked probe barrier promptly");
    waiter.join().unwrap();
    assert!(
        !tracker
            .state
            .lock()
            .unwrap()
            .probes
            .pending_down_reason
            .contains_key("host-b"),
        "probe barrier cleanup must remove pgen entries on stop"
    );
}

/// t185 / friction #125 (pump hangs): when Zenoh's async `MatchingListener`
/// coalesces a fast `false -> true -> false` peer lifecycle into zero
/// callbacks (peer delivered `DATA` + `FIN` and dropped its `c2s` subscriber
/// before `ZRuntime::Net` ran the `true` transition), `run_stream_pump` must
/// still exit `"remote_eof"` immediately instead of parking forever in
/// `LocalWaiter::wait` — both at `send_credit == 0` with an active writer
/// (`target_write_epipe_drains_final_bytes_and_fin_no_rst`) and at
/// `send_credit > 0` with an idle open client socket
/// (`target_peer_closed_before_pump_start_delivers_final_bytes`).
#[test]
fn pump_exits_remote_eof_when_matching_listener_coalesces_fast_peer_departure() {
    let session = in_process_zenoh_session();

    for (tag, window, write_bytes) in [
        ("zero-credit", 16u32, 64usize),
        ("idle-open-socket", STREAM_WINDOW, 0usize),
    ] {
        let c2s = format!("rmux/unit/s/t185-pump-{tag}/c2s");
        let s2c = format!("rmux/unit/s/t185-pump-{tag}/s2c");

        // Attach caller with no `c2s` subscriber present, deterministically
        // reproducing the post-coalescing state (`ever_matched == false`,
        // `peer_gone == false`) while no live peer subscriber exists.
        let (c_parts, _, _) = make_pump_parts(&session, PumpRole::Caller, &c2s, &s2c, window, None);
        assert!(
            !c_parts.pub_match.is_peer_gone(),
            "{tag}: precondition: peer_gone must start false"
        );

        let s2c_pub = session
            .declare_publisher(s2c)
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();
        s2c_pub
            .put(StreamFrame::encode_data(1, b"ERROR restart\n").unwrap())
            .wait()
            .unwrap();
        s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

        let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
        let mut client_wr = client_rd.try_clone().unwrap();
        if write_bytes > 0 {
            // Exceed the initial window so `c_th` hits `send_credit == 0`
            // with `client_wr` still open and unread bytes remaining in `c_bus`.
            client_wr.write_all(&vec![b'k'; write_bytes]).unwrap();
        }

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let c_th = std::thread::spawn(move || {
            let why = run_stream_pump(c_parts, c_bus, Vec::new());
            let _ = done_tx.send(why);
            why
        });

        let mut got = Vec::new();
        read_to_end(&mut client_rd, &mut got);
        assert_eq!(got, b"ERROR restart\n");

        // Notice `client_rd` and `client_wr` are STILL open when joining `c_th`,
        // matching `target_peer_closed_before_pump_start_delivers_final_bytes`.
        let why = done_rx.recv_timeout(UNIT_TIMEOUT).unwrap_or_else(|_| {
            panic!("{tag}: caller pump hung after remote FIN with coalesced peer departure")
        });
        assert_eq!(why, "remote_eof");
        assert_eq!(c_th.join().unwrap(), "remote_eof");
        drop(client_wr);
        drop(client_rd);
    }
}

/// t185 / friction #125 (re-arm on half-close): if the peer's subscriber is
/// still present when `confirm_or_rearm_after_fin` runs after `FIN`, the
/// pump stays alive (forwarding c2s bytes once `WIN` arrives), and the
/// freshly installed `MatchingListener` callback wakes the pump and exits
/// `"remote_eof"` when the peer drops its subscriber later at `send_credit == 0`.
#[test]
fn pump_rearms_after_fin_on_half_close_and_wakes_on_later_peer_drop() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/t185-half/c2s";
    let s2c = "rmux/unit/s/t185-half/s2c";

    let (c_parts, _, _) = make_pump_parts(&session, PumpRole::Caller, c2s, s2c, 32, None);

    // Target holds its `c2s` subscriber open (true half-close after s2c FIN).
    let (c2s_tx, c2s_rx) = std::sync::mpsc::channel::<Vec<u8>>();
    let t_c2s_sub = session
        .declare_subscriber(c2s.to_string())
        .callback(move |s| {
            let raw = s.payload().to_bytes();
            if let Ok(StreamFrame::Data { payload, .. }) = StreamFrame::decode(&raw) {
                let _ = c2s_tx.send(payload);
            }
        })
        .wait()
        .unwrap();
    let s2c_pub = session
        .declare_publisher(s2c.to_string())
        .congestion_control(CongestionControl::Block)
        .priority(STREAM_PRIORITY)
        .wait()
        .unwrap();

    let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
    let mut client_wr = client_rd.try_clone().unwrap();
    client_wr.write_all(&[b'a'; 32]).unwrap();

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let c_th = std::thread::spawn(move || {
        let why = run_stream_pump(c_parts, c_bus, Vec::new());
        let _ = done_tx.send(why);
        why
    });

    // Wait for the first 32 bytes to reach target so caller is at `send_credit == 0`.
    let mut seen = Vec::new();
    while seen.len() < 32 {
        seen.extend_from_slice(&c2s_rx.recv_timeout(UNIT_TIMEOUT).unwrap());
    }
    assert_eq!(seen, vec![b'a'; 32]);

    // Target half-closes s2c (DATA + FIN) while keeping `t_c2s_sub` alive.
    s2c_pub
        .put(StreamFrame::encode_data(1, b"half").unwrap())
        .wait()
        .unwrap();
    s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

    let mut got = Vec::new();
    read_to_end(&mut client_rd, &mut got);
    assert_eq!(got, b"half");

    // Confirm pump stayed alive after FIN + re-arm by granting WIN(32) and
    // streaming 32 more c2s bytes through to `t_c2s_sub`, returning to credit 0.
    s2c_pub
        .put(StreamFrame::encode_win(32).unwrap())
        .wait()
        .unwrap();
    client_wr.write_all(&[b'b'; 32]).unwrap();
    let mut seen2 = Vec::new();
    while seen2.len() < 32 {
        seen2.extend_from_slice(&c2s_rx.recv_timeout(UNIT_TIMEOUT).unwrap());
    }
    assert_eq!(seen2, vec![b'b'; 32]);

    // Now target drops its `c2s` subscriber at zero credit while `client_wr`
    // is still open: the re-armed MatchingListener callback must wake `c_th`.
    drop(t_c2s_sub);

    let why = done_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("re-armed MatchingListener callback did not wake caller pump on peer drop");
    assert_eq!(why, "remote_eof");
    assert_eq!(c_th.join().unwrap(), "remote_eof");
    drop(client_wr);
    drop(client_rd);
}

/// t185 / friction #125 (dial `wait_matched`): if Zenoh's async
/// `MatchingListener` coalesces `false -> true -> false` into zero callbacks
/// before `StreamDialer::dial` calls `pub_match.wait_matched()`, an early
/// `FIN` or `RST` delivered on `s2c` must wake `wait_matched` immediately
/// (both when already received and when arriving while `wait_matched` waits).
#[test]
fn dial_wait_matched_wakes_on_early_fin_and_rst_when_match_coalesced() {
    let session = in_process_zenoh_session();

    // Case 1: FIN already arrived before `wait_matched` (with no live `c2s` sub).
    {
        let c2s = "rmux/unit/s/t185-dial-fin/c2s";
        let s2c = "rmux/unit/s/t185-dial-fin/s2c";
        let (mut c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let s2c_pub = session
            .declare_publisher(s2c.to_string())
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();
        s2c_pub
            .put(StreamFrame::encode_data(1, b"ERROR restart\n").unwrap())
            .wait()
            .unwrap();
        s2c_pub.put(StreamFrame::encode_fin()).wait().unwrap();

        let (ctx, _cancel) = Context::with_timeout(&Context::background(), UNIT_TIMEOUT);
        c_parts
            .pub_match
            .wait_matched(&ctx)
            .expect("wait_matched must succeed when early FIN arrived");
    }

    // Case 2: RST arrives while `wait_matched` is waiting (with no live `c2s` sub).
    {
        let c2s = "rmux/unit/s/t185-dial-rst/c2s";
        let s2c = "rmux/unit/s/t185-dial-rst/s2c";
        let (mut c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let s2c_pub = session
            .declare_publisher(s2c.to_string())
            .congestion_control(CongestionControl::Block)
            .priority(STREAM_PRIORITY)
            .wait()
            .unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let th = std::thread::spawn(move || {
            let (ctx, _cancel) = Context::with_timeout(&Context::background(), UNIT_TIMEOUT);
            let res = c_parts.pub_match.wait_matched(&ctx);
            let _ = done_tx.send(res);
        });

        s2c_pub.put(StreamFrame::encode_rst()).wait().unwrap();

        done_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("wait_matched hung waiting on early RST")
            .expect("wait_matched must return Ok on early RST");
        th.join().unwrap();
    }
}

#[test]
fn clamp_error_to_gate_keeps_link_wait_codes_aligned_with_gate() {
    let tracker = LinkTracker::new("host-a", None);

    // Gate up: host-b is alive and advertising serves/stream.
    {
        let mut st = tracker.state.lock().unwrap();
        st.bus_up = true;
        st.alive_hosts.insert("host-b".to_string());
        st.serves_stream_hosts.insert("host-b".to_string());
    }
    for code in [
        StreamErrorCode::BusDown,
        StreamErrorCode::HostOffline,
        StreamErrorCode::NotReady,
    ] {
        let err = tracker.clamp_error_to_gate("host-b", code, "remote target stopping");
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "{code:?} must clamp to Refused while gate shows host-b up"
        );
        assert_eq!(err.message, "remote target stopping");
    }
    // Non-link-wait error codes pass through unchanged even when gate is up.
    for code in [
        StreamErrorCode::NoHost,
        StreamErrorCode::Local,
        StreamErrorCode::Refused,
        StreamErrorCode::NotFound,
        StreamErrorCode::TooMany,
        StreamErrorCode::Timeout,
        StreamErrorCode::BadRequest,
    ] {
        let err = tracker.clamp_error_to_gate("host-b", code, "keep me");
        assert_eq!(err.code, code);
        assert_eq!(err.message, "keep me");
    }

    // Gate drops serves/stream -> NotReady.
    {
        let mut st = tracker.state.lock().unwrap();
        st.serves_stream_hosts.remove("host-b");
    }
    let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::BusDown, "target busy");
    assert_eq!(err.code, StreamErrorCode::NotReady);
    assert_eq!(err.message, "target busy");

    // Gate drops alive -> HostOffline.
    {
        let mut st = tracker.state.lock().unwrap();
        st.alive_hosts.remove("host-b");
    }
    let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::BusDown, "target gone");
    assert_eq!(err.code, StreamErrorCode::HostOffline);
    assert_eq!(err.message, "target gone");

    // Gate drops bus_up -> BusDown.
    {
        let mut st = tracker.state.lock().unwrap();
        st.bus_up = false;
    }
    let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::HostOffline, "bus gone");
    assert_eq!(err.code, StreamErrorCode::BusDown);
    assert_eq!(err.message, "bus gone");

    // Tracker stopped -> BusDown even if state fields were still set.
    {
        let mut st = tracker.state.lock().unwrap();
        st.bus_up = true;
        st.alive_hosts.insert("host-b".to_string());
        st.serves_stream_hosts.insert("host-b".to_string());
    }
    tracker.stop();
    let err = tracker.clamp_error_to_gate("host-b", StreamErrorCode::HostOffline, "stopping");
    assert_eq!(err.code, StreamErrorCode::BusDown);
    assert_eq!(err.message, "stopping");
}

#[test]
fn wake_timeline_host_ready_emits_up_and_down_lines() {
    #[derive(Clone, Default)]
    struct BufWriter(Arc<Mutex<Vec<u8>>>);
    struct BufGuard(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for BufGuard {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
        type Writer = BufGuard;
        fn make_writer(&'a self) -> Self::Writer {
            BufGuard(Arc::clone(&self.0))
        }
    }

    let buf = BufWriter::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(buf.clone())
        .finish();
    let tracker = LinkTracker::new("host-a", None);

    tracing::subscriber::with_default(subscriber, || {
        let (up_log, down_log) = {
            let mut st = tracker.state.lock().unwrap();
            st.alive_hosts.insert("host-b".to_string());
            st.serves_stream_hosts.insert("host-b".to_string());
            let up_log = st.maybe_mark_ready("host-b");
            st.alive_hosts.remove("host-b");
            let down_log = st.maybe_mark_down("host-b", None);
            (up_log, down_log)
        };
        // Lock is dropped before emitting; no log output occurred inside the lock.
        assert!(buf.0.lock().unwrap().is_empty());
        up_log.expect("up log").emit();
        down_log.expect("down log").emit();
    });

    assert!(tracker.since_host_up_ms("host-b").is_some());
    let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(
        logged.contains("wake-timeline: host_ready")
            && logged.contains("host=\"host-b\"")
            && logged.contains("up=true")
            && logged.contains("up=false"),
        "expected host_ready up/down lines in:\n{logged}"
    );
}

#[test]
fn dial_gate_and_open_case_fold_live_hosts_without_peer_file() {
    let dir = tempfile::tempdir().unwrap();
    let bus_dir = dir.path().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    // Empty `peers/` dir: spoke has NO static `Spoke-M2.json` peer bundle on disk.
    let session = in_process_zenoh_session();
    let conn = crate::client::Conn::from_test_session(session, "tablet");
    let tracker = LinkTracker::with_options(
        "tablet",
        Some(bus_dir),
        STREAM_WINDOW,
        Duration::from_secs(2),
    );
    {
        let mut st = tracker.state.lock().unwrap();
        st.bus_up = true;
        st.conn = Some(conn.clone());
        st.alive_hosts.insert("Spoke-M2".to_string());
        st.serves_stream_hosts.insert("Spoke-M2".to_string());
        st.serves_dp_hosts.insert("Spoke-M2".to_string());
        st.seen_hosts.insert("Spoke-M2".to_string());
    }

    // Lowercase spoke dial resolves against live `alive_hosts` -> canonical `"Spoke-M2"` (no NoHost).
    let (canon, gate) = tracker.check_dial_gate("spoke-m2", "termd/agents");
    assert_eq!(canon, "Spoke-M2");
    assert!(gate.expect("gate must pass for live transitive spoke"));

    // `open_with_host` sends the open query to canonical `rmux/Spoke-M2/stream/open/tablet`
    // (NOT lowercased `rmux/spoke-m2/...`). Answer the in-process local flush
    // barrier so B2 step 1 proceeds to step 2 with zero external busd.
    let _flush_qbl = conn
        .session()
        .declare_queryable(&crate::contract::subject_local("tablet", "flush"))
        .callback(|query| {
            let _ = query
                .reply(query.key_expr().clone(), Vec::<u8>::new())
                .wait();
        })
        .wait()
        .unwrap();
    let seen_key = Arc::new(Mutex::new(None::<String>));
    let seen_key_cb = Arc::clone(&seen_key);
    let open_key = subject_stream_open("Spoke-M2", "tablet");
    let _qbl = conn
        .session()
        .declare_queryable(&open_key)
        .callback(move |query| {
            *seen_key_cb.lock().unwrap() = Some(query.key_expr().as_str().to_string());
            let reply = serde_json::to_vec(&crate::contract::StreamOpenReply {
                ok: false,
                code: "not_found".to_string(),
                message: "sentinel refused by canonical key".to_string(),
                init_window: 0,
            })
            .unwrap();
            let _ = query.reply(query.key_expr().clone(), reply).wait();
        })
        .wait()
        .unwrap();
    let (opened_host, open_res) = tracker.open_with_host("spoke-m2", "termd/agents");
    assert_eq!(opened_host, "Spoke-M2");
    let err = open_res.err().expect("sentinel error reply");
    assert_eq!(err.code, StreamErrorCode::NotFound);
    assert_eq!(
        seen_key.lock().unwrap().as_deref(),
        Some(open_key.as_str()),
        "open query must use canonical mixed-case host keyexpr"
    );

    // Dropping `serves/stream` -> NotReady (still canonical `"Spoke-M2"`, NOT NoHost).
    {
        let mut st = tracker.state.lock().unwrap();
        st.serves_stream_hosts.remove("Spoke-M2");
    }
    let (canon, gate) = tracker.check_dial_gate("SPOKE-M2", "termd/agents");
    assert_eq!(canon, "Spoke-M2");
    assert_eq!(gate.unwrap_err().code, StreamErrorCode::NotReady);

    // Dropping `alive` while remaining in `seen_hosts` -> HostOffline (NOT NoHost).
    {
        let mut st = tracker.state.lock().unwrap();
        st.alive_hosts.remove("Spoke-M2");
    }
    let (canon, gate) = tracker.check_dial_gate("spoke-m2", "termd/agents");
    assert_eq!(canon, "Spoke-M2");
    assert_eq!(gate.unwrap_err().code, StreamErrorCode::HostOffline);

    // Truly unknown host still fails with StreamErrorCode::NoHost.
    let (canon, gate) = tracker.check_dial_gate("ghost-host", "termd/agents");
    assert_eq!(canon, "ghost-host");
    assert_eq!(gate.unwrap_err().code, StreamErrorCode::NoHost);
    let (opened_host, open_res) = tracker.open_with_host("ghost-host", "termd/agents");
    assert_eq!(opened_host, "ghost-host");
    assert_eq!(open_res.err().unwrap().code, StreamErrorCode::NoHost);
}
