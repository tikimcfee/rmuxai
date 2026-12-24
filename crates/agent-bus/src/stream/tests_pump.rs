use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use zenoh::Wait;
use zenoh::qos::CongestionControl;

use crate::contract::STREAM_WINDOW;
use crate::runtime::Context;

use super::channel::{PubMatch, RxState};
use super::io::{StreamAbort, wake_pipe};
use super::pump::{PumpParts, PumpRole, run_stream_pump};
use super::{STREAM_PRIORITY, StreamFrame};

pub(super) const UNIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Reads `sock` to its end, waiting in `poll` before each read. macOS now and
/// then doesn't wake a reader blocked in `recv` when the peer half-closes and
/// keeps its socket open; one in `poll` is woken every time.
pub(super) fn read_to_end(sock: &mut UnixStream, out: &mut Vec<u8>) {
    let mut buf = [0u8; 16 * 1024];
    loop {
        let mut pfd = libc::pollfd {
            fd: sock.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd, owned here, on an open socket.
        let rc = unsafe { libc::poll(&raw mut pfd, 1, -1) };
        if rc < 0 {
            let e = io::Error::last_os_error();
            assert_eq!(e.kind(), io::ErrorKind::Interrupted, "poll: {e}");
            continue;
        }
        match sock.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => panic!("read: {e}"),
        }
    }
}

/// Opens an isolated in-process Zenoh session (scouting and listeners
/// disabled, no network, no firewall prompt on macOS, no external
/// `agent-busd` binary) for portable pump unit tests.
pub(super) fn in_process_zenoh_session() -> zenoh::Session {
    let mut cfg = zenoh::Config::default();
    cfg.insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    cfg.insert_json5("scouting/gossip/enabled", "false")
        .unwrap();
    cfg.insert_json5("listen/endpoints", "[]").unwrap();
    zenoh::open(cfg).wait().unwrap()
}

pub(super) fn make_pump_parts(
    session: &zenoh::Session,
    role: PumpRole,
    tx_key: &str,
    rx_key: &str,
    window: u32,
    loop_iters: Option<Arc<AtomicU64>>,
) -> (PumpParts, Arc<RxState>, StreamAbort) {
    let (wake_rd, wake_tx) = wake_pipe().unwrap();
    let (abort, abort_ctx) = StreamAbort::new(&Context::background(), wake_tx.clone());
    let rx_state = RxState::new(window, wake_tx.clone());
    let rx_cb = Arc::clone(&rx_state);
    let rx_sub = session
        .declare_subscriber(rx_key.to_string())
        .callback(move |s| rx_cb.on_sample(&s))
        .wait()
        .unwrap();
    let tx_pub = session
        .declare_publisher(tx_key.to_string())
        .congestion_control(CongestionControl::Block)
        .priority(STREAM_PRIORITY)
        .wait()
        .unwrap();
    let pub_match = PubMatch::attach(&tx_pub, wake_tx).unwrap();
    rx_state.notify_on_peer_terminal(pub_match.terminal_notifier());
    let parts = PumpParts {
        role,
        tx_pub,
        pub_match,
        _rx_sub: rx_sub,
        stream_token: None,
        rx_state: Arc::clone(&rx_state),
        wake_rd,
        abort: abort.clone(),
        abort_ctx,
        peer_init_window: window,
        rx_window_limit: window,
        loop_iters,
        on_drain_mid: None,
        suppress_rst: None,
    };
    (parts, rx_state, abort)
}

/// M1: forces a concurrent `wake()` into the exact window inside
/// `WakeSender::drain_and_clear` (after draining the pipe, before clearing
/// `pending`) and proves a subsequent `wake()` is never lost.
#[test]
fn wake_sender_drain_and_clear_never_loses_concurrent_wake() {
    let (rd, tx) = wake_pipe().unwrap();
    tx.wake();
    assert!(tx.is_pending());

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let tx_bg = tx.clone();
    let racer = std::thread::spawn(move || {
        entered_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
        // Runs right after `drain_pipe` emptied the pipe and before
        // `pending.store(false)`. With the old clear-then-drain order,
        // this left `pending = true` with an empty pipe forever.
        tx_bg.wake();
        release_tx.send(()).unwrap();
    });

    tx.drain_and_clear_with_hook(rd.as_raw_fd(), || {
        entered_tx.send(()).unwrap();
        release_rx.recv_timeout(UNIT_TIMEOUT).unwrap();
    });
    racer.join().unwrap();

    // `pending` is now `false`, so a subsequent `wake()` MUST write a byte
    // to the pipe and wake `poll(2)` immediately.
    assert!(!tx.is_pending());
    tx.wake();
    assert!(tx.is_pending());

    let mut pfd = libc::pollfd {
        fd: rd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid 1-element pollfd pointing at open pipe fd.
    let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
    assert_eq!(rc, 1, "subsequent wake must make pipe immediately readable");
    assert_ne!(pfd.revents & libc::POLLIN, 0);
}

/// M4: stalled viewer with > 256 KiB written and target service closed
/// must NOT busy-spin the target pump at zero credit (checked via
/// `cfg(test)` loop-iteration counter, zero sleeps), and unstalling with
/// `WIN` must still deliver the remaining bytes + clean `FIN`.
#[test]
fn target_pump_zero_credit_closed_service_does_not_spin() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/m4/c2s";
    let s2c = "rmux/unit/s/m4/s2c";

    let iters = Arc::new(AtomicU64::new(0));
    let (target_parts, _, _) = make_pump_parts(
        &session,
        PumpRole::Target,
        s2c,
        c2s,
        STREAM_WINDOW,
        Some(Arc::clone(&iters)),
    );

    // Stalled caller side: receives s2c frames directly, sends NO `WIN`
    // until the test explicitly unstalls it.
    let received = Arc::new(Mutex::new(Vec::<u8>::new()));
    let (window_full_tx, window_full_rx) = mpsc::channel();
    let (fin_tx, fin_rx) = mpsc::channel();
    let (rst_tx, rst_rx) = mpsc::channel();
    let recv_cb = Arc::clone(&received);
    let signaled_full = Arc::new(AtomicBool::new(false));
    let full_flag = Arc::clone(&signaled_full);
    let _s2c_sub = session
        .declare_subscriber(s2c)
        .callback(move |sample| {
            let raw = sample.payload().to_bytes();
            match StreamFrame::decode(&raw).unwrap() {
                StreamFrame::Data { payload, .. } => {
                    let mut g = recv_cb.lock().unwrap();
                    g.extend_from_slice(&payload);
                    if g.len() >= STREAM_WINDOW as usize && !full_flag.swap(true, Ordering::SeqCst)
                    {
                        let _ = window_full_tx.send(());
                    }
                }
                StreamFrame::Fin => {
                    let _ = fin_tx.send(());
                }
                StreamFrame::Rst => {
                    let _ = rst_tx.send(());
                }
                StreamFrame::Win { .. } => {}
            }
        })
        .wait()
        .unwrap();
    let c2s_pub = session
        .declare_publisher(c2s)
        .congestion_control(CongestionControl::Block)
        .priority(STREAM_PRIORITY)
        .wait()
        .unwrap();

    let (target_sock, mut svc_sock) = UnixStream::pair().unwrap();
    let pump_handle =
        std::thread::spawn(move || run_stream_pump(target_parts, target_sock, Vec::new()));

    // Service writes 256 KiB + 4 KiB (fits inside macOS's 8 KiB unix
    // socket buffer once the target pump drains the first 256 KiB) and closes.
    let total_len = STREAM_WINDOW as usize + 4096;
    let expected: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
    let expected_writer = expected.clone();
    let (svc_closed_tx, svc_closed_rx) = mpsc::channel();
    let svc_writer = std::thread::spawn(move || {
        svc_sock.write_all(&expected_writer).unwrap();
        drop(svc_sock);
        let _ = svc_closed_tx.send(());
    });

    window_full_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("target should fill the 256 KiB window");
    svc_closed_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("service should finish writing 260 KiB and close");
    svc_writer.join().unwrap();

    // Give the target pump plenty of real cross-thread scheduling work via
    // an independent sibling pump pair (32 round-trips, zero sleeps) and
    // verify the backpressured closed-peer target pump does not spin.
    let (sib_c_parts, _, _) = make_pump_parts(
        &session,
        PumpRole::Caller,
        "rmux/unit/s/m4sib/c2s",
        "rmux/unit/s/m4sib/s2c",
        STREAM_WINDOW,
        None,
    );
    let (sib_t_parts, _, _) = make_pump_parts(
        &session,
        PumpRole::Target,
        "rmux/unit/s/m4sib/s2c",
        "rmux/unit/s/m4sib/c2s",
        STREAM_WINDOW,
        None,
    );
    let (mut sib_client, sib_c_bus) = UnixStream::pair().unwrap();
    let (sib_t_bus, mut sib_svc) = UnixStream::pair().unwrap();
    let sib_c_th = std::thread::spawn(move || run_stream_pump(sib_c_parts, sib_c_bus, Vec::new()));
    let sib_t_th = std::thread::spawn(move || run_stream_pump(sib_t_parts, sib_t_bus, Vec::new()));
    let sib_echo = std::thread::spawn(move || {
        let mut b = [0u8; 64];
        while let Ok(n) = sib_svc.read(&mut b) {
            if n == 0 || sib_svc.write_all(&b[..n]).is_err() {
                break;
            }
        }
    });

    // Do 1 warmup round-trip so the closed-peer POLLHUP/EV_EOF latch fires
    // first, then sample iterations across 32 real round-trips.
    let mut rbuf = [0u8; 4];
    sib_client.write_all(b"warm").unwrap();
    sib_client.read_exact(&mut rbuf).unwrap();

    let before = iters.load(Ordering::Relaxed);
    for _ in 0..32 {
        sib_client.write_all(b"ping").unwrap();
        sib_client.read_exact(&mut rbuf).unwrap();
        assert_eq!(&rbuf, b"ping");
    }
    let after = iters.load(Ordering::Relaxed);
    drop(sib_client);
    let _ = sib_c_th.join();
    let _ = sib_t_th.join();
    let _ = sib_echo.join();

    let delta = after.saturating_sub(before);
    assert!(
        delta <= 8,
        "target pump busy-spun at zero credit with closed service: {delta} iterations across 32 sibling round-trips (before={before}, after={after})"
    );

    // Unstall with cumulative `WIN`: remaining 4 KiB + clean `FIN` arrive.
    c2s_pub
        .put(StreamFrame::encode_win(STREAM_WINDOW as u64).unwrap())
        .wait()
        .unwrap();
    fin_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("remaining bytes and FIN must arrive after WIN");
    assert!(
        rst_rx.try_recv().is_err(),
        "clean drained close after FIN must not emit RST"
    );
    let reason = pump_handle.join().unwrap();
    assert_eq!(reason, "local_close");
    let got = received.lock().unwrap().clone();
    assert_eq!(got.len(), expected.len());
    assert_eq!(got, expected);
}

/// M5a: half-close (`shutdown(SHUT_WR)`) in either direction must deliver
/// EOF to the far side while still delivering the full reply back
/// (verifies `POLLHUP`/`EV_EOF` on `SHUT_WR` never tears down the stream).
#[test]
fn half_close_shut_wr_delivers_reply() {
    let session = in_process_zenoh_session();

    // Direction 1: caller half-closes (`SHUT_WR`), then reads target's reply.
    {
        let c2s = "rmux/unit/s/m5a1/c2s";
        let s2c = "rmux/unit/s/m5a1/s2c";
        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, _) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        let svc_th = std::thread::spawn(move || {
            let mut req = Vec::new();
            read_to_end(&mut svc_sock, &mut req);
            assert_eq!(req, b"HALF-CLOSE-REQ");
            svc_sock.write_all(b"HALF-CLOSE-REPLY").unwrap();
            drop(svc_sock);
        });

        client_sock.write_all(b"HALF-CLOSE-REQ").unwrap();
        client_sock.shutdown(Shutdown::Write).unwrap();

        let mut reply = Vec::new();
        read_to_end(&mut client_sock, &mut reply);
        assert_eq!(reply, b"HALF-CLOSE-REPLY");

        svc_th.join().unwrap();
        assert_eq!(c_th.join().unwrap(), "eof");
        assert_eq!(t_th.join().unwrap(), "eof");
    }

    // Direction 2: target service half-closes (`SHUT_WR`), then reads
    // caller's follow-up bytes (also tests `local_wr_shutdown == true` on
    // the caller pump while caller is still writing).
    {
        let c2s = "rmux/unit/s/m5a2/c2s";
        let s2c = "rmux/unit/s/m5a2/s2c";
        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, _) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        let svc_th = std::thread::spawn(move || {
            svc_sock.write_all(b"BANNER-THEN-HALF-CLOSE").unwrap();
            svc_sock.shutdown(Shutdown::Write).unwrap();
            let mut tail = Vec::new();
            read_to_end(&mut svc_sock, &mut tail);
            assert_eq!(tail, b"CALLER-FOLLOWUP-AFTER-REMOTE-FIN");
        });

        let mut banner = Vec::new();
        read_to_end(&mut client_sock, &mut banner);
        assert_eq!(banner, b"BANNER-THEN-HALF-CLOSE");
        client_sock
            .write_all(b"CALLER-FOLLOWUP-AFTER-REMOTE-FIN")
            .unwrap();
        client_sock.shutdown(Shutdown::Write).unwrap();

        svc_th.join().unwrap();
        assert_eq!(c_th.join().unwrap(), "eof");
        assert_eq!(t_th.join().unwrap(), "eof");
    }
}

/// M5b: caller full `close()` while backpressured at zero credit must be
/// detected immediately on both Linux and macOS, tearing down the caller
/// pump and sending `RST` to the target without hanging.
#[test]
fn close_at_zero_credit_tears_down_immediately() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/m5b/c2s";
    let s2c = "rmux/unit/s/m5b/s2c";

    let (c_parts, _, _) =
        make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);

    let (full_tx, full_rx) = mpsc::channel();
    let (rst_tx, rst_rx) = mpsc::channel();
    let rx_bytes = Arc::new(AtomicU64::new(0));
    let full_flag = Arc::new(AtomicBool::new(false));
    let rx_bytes_cb = Arc::clone(&rx_bytes);
    let full_flag_cb = Arc::clone(&full_flag);
    // Stalled target: receives `c2s`, sends NO `WIN`.
    let _c2s_sub = session
        .declare_subscriber(c2s)
        .callback(move |sample| {
            let raw = sample.payload().to_bytes();
            match StreamFrame::decode(&raw).unwrap() {
                StreamFrame::Data { payload, .. } => {
                    let total = rx_bytes_cb.fetch_add(payload.len() as u64, Ordering::SeqCst)
                        + payload.len() as u64;
                    if total >= STREAM_WINDOW as u64 && !full_flag_cb.swap(true, Ordering::SeqCst) {
                        let _ = full_tx.send(());
                    }
                }
                StreamFrame::Rst => {
                    let _ = rst_tx.send(());
                }
                StreamFrame::Win { .. } | StreamFrame::Fin => {}
            }
        })
        .wait()
        .unwrap();

    let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
    let (pump_done_tx, pump_done_rx) = mpsc::channel();
    let c_th = std::thread::spawn(move || {
        let r = run_stream_pump(c_parts, c_bus, Vec::new());
        let _ = pump_done_tx.send(r);
        r
    });

    // Fill caller's 256 KiB window + 4 KiB extra (fits in macOS's 8 KiB
    // unix socket buffer), wait until credit hits zero, then close completely.
    let payload = vec![0x5au8; STREAM_WINDOW as usize + 4096];
    let writer = std::thread::spawn(move || {
        client_sock.write_all(&payload).unwrap();
        full_rx
            .recv_timeout(UNIT_TIMEOUT)
            .expect("caller must reach zero credit");
        drop(client_sock);
    });

    let reason = pump_done_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("caller pump must detect full close at zero credit immediately");
    assert_eq!(reason, "local_close");
    rst_rx
        .recv_timeout(UNIT_TIMEOUT)
        .expect("abortive caller close at zero credit must send RST");
    writer.join().unwrap();
    c_th.join().unwrap();
}

/// L3: dropping the first cumulative `WIN` frame via the `cfg(test)` seam
/// must heal automatically on the next `WIN`, delivering 1 MiB + EOF cleanly.
#[test]
fn dropped_cumulative_win_heals_on_next_win() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/l3/c2s";
    let s2c = "rmux/unit/s/l3/s2c";

    let (c_parts, c_rx_state, _) =
        make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
    let (t_parts, _, _) =
        make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

    // Drop the very first inbound `WIN` received by the caller pump.
    c_rx_state.drop_next_wins.store(1, Ordering::SeqCst);

    let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
    let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

    let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
    let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

    let total_len = 1024 * 1024;
    let expected: Vec<u8> = (0..total_len).map(|i| ((i * 7) % 253) as u8).collect();
    let expected_w = expected.clone();
    let writer = std::thread::spawn(move || {
        // Write an unaligned prefix first so chunk boundaries overshoot
        // `win_threshold`, proving cumulative `WIN` heals even with
        // non-power-of-two chunk alignment.
        let mut off = 0usize;
        for step in [17_777usize, 29_111, 31_337] {
            let end = (off + step).min(expected_w.len());
            client_sock.write_all(&expected_w[off..end]).unwrap();
            off = end;
        }
        client_sock.write_all(&expected_w[off..]).unwrap();
        client_sock.shutdown(Shutdown::Write).unwrap();
        let mut drain = Vec::new();
        read_to_end(&mut client_sock, &mut drain);
        assert!(drain.is_empty());
    });

    let mut got = Vec::with_capacity(total_len);
    read_to_end(&mut svc_sock, &mut got);
    drop(svc_sock);

    writer.join().unwrap();
    assert_eq!(got.len(), expected.len());
    assert_eq!(got, expected);
    assert_eq!(
        c_rx_state.drop_next_wins.load(Ordering::SeqCst),
        0,
        "test seam must actually have dropped the first WIN"
    );
    assert_eq!(c_th.join().unwrap(), "eof");
    assert_eq!(t_th.join().unwrap(), "eof");
}

/// Round 2 A: when the target service writes its final bytes (`ERROR restart\n`)
/// and closes while the caller streams c2s continuously, EPIPE/ECONNRESET on
/// target's write step must NOT send RST or drop the service's final bytes;
/// target drains to EOF + FIN and caller receives every final byte + clean EOF.
#[test]
fn target_write_epipe_drains_final_bytes_and_fin_no_rst() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/r2a/c2s";
    let s2c = "rmux/unit/s/r2a/s2c";

    let (c_parts, _, _) =
        make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
    let (t_parts, _, _) =
        make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

    let (mut client_rd, c_bus) = UnixStream::pair().unwrap();
    let mut client_wr = client_rd.try_clone().unwrap();
    let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

    let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
    let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

    let mut expected = vec![b'R'; 4000];
    expected.extend_from_slice(b"ERROR restart\n");
    let expected_svc = expected.clone();

    // Caller continuously blasts c2s bytes while reading s2c to EOF.
    let stop_wr = Arc::new(AtomicBool::new(false));
    let stop_wr_bg = Arc::clone(&stop_wr);
    let wr_th = std::thread::spawn(move || {
        let chunk = [b'k'; 4096];
        while !stop_wr_bg.load(Ordering::Acquire) {
            if client_wr.write_all(&chunk).is_err() {
                break;
            }
        }
    });

    // Service waits for live c2s traffic so writes are actively hitting
    // `t_bus`, then writes its final bytes and closes immediately.
    let svc_th = std::thread::spawn(move || {
        let mut one = [0u8; 1];
        svc_sock.read_exact(&mut one).unwrap();
        assert_eq!(one[0], b'k');
        svc_sock.write_all(&expected_svc).unwrap();
        drop(svc_sock);
    });

    let mut got = Vec::new();
    read_to_end(&mut client_rd, &mut got);
    stop_wr.store(true, Ordering::Release);
    drop(client_rd);

    svc_th.join().unwrap();
    wr_th.join().unwrap();
    let c_why = c_th.join().unwrap();
    let t_why = t_th.join().unwrap();

    assert_eq!(got, expected, "caller lost service final bytes");
    assert_ne!(
        c_why, "remote_rst",
        "target must drain and send FIN instead of RST on service close"
    );
    assert_eq!(t_why, "local_close");
}

/// Mac Round 2 A: when the target service writes its final bytes and closes
/// BEFORE `run_stream_pump` starts (so macOS `setsockopt(SO_NOSIGPIPE)` sees
/// `EINVAL` on the disconnected socket), target must still drain all unread
/// bytes to EOF + `FIN` without sending `RST`.
#[test]
fn target_peer_closed_before_pump_start_delivers_final_bytes() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/mac2a/c2s";
    let s2c = "rmux/unit/s/mac2a/s2c";

    let (c_parts, _, _) =
        make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
    let (t_parts, _, _) =
        make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

    let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
    let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

    // Write and close `svc_sock` strictly BEFORE starting the target pump.
    svc_sock.write_all(b"ERROR restart\n").unwrap();
    drop(svc_sock);

    let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
    let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

    let mut got = Vec::new();
    read_to_end(&mut client_sock, &mut got);
    assert_eq!(got, b"ERROR restart\n");
    let c_why = c_th.join().unwrap();
    assert_eq!(c_why, "remote_eof");
    drop(client_sock);
    assert_eq!(t_th.join().unwrap(), "local_close");
}

/// Round 3 (1): `RST` delivered on the same publisher/priority as `DATA`
/// closes the caller at once (`remote_rst`); with `RST` suppressed, target
/// subscriber departure (`is_peer_gone`) alone does NOT close the caller,
/// and the caller closes immediately when the liveliness `alive_delete`
/// arrives.
#[test]
fn caller_closes_on_rst_and_with_rst_suppressed_closes_on_alive_delete() {
    let session = in_process_zenoh_session();

    // Part 1: with RST delivered, target shutdown closes caller immediately.
    {
        let c2s = "rmux/unit/s/r3rst1/c2s";
        let s2c = "rmux/unit/s/r3rst1/s2c";
        let (c_parts, _, _) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (t_parts, _, t_abort) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        client_sock.write_all(b"ok").unwrap();
        let mut two = [0u8; 2];
        svc_sock.read_exact(&mut two).unwrap();
        assert_eq!(&two, b"ok");

        t_abort.trigger("shutdown");
        assert_eq!(t_th.join().unwrap(), "shutdown");

        let mut buf = [0u8; 16];
        assert_eq!(
            client_sock.read(&mut buf).unwrap(),
            0,
            "caller must receive immediate EOF when target sends RST"
        );
        assert_eq!(c_th.join().unwrap(), "remote_rst");
    }

    // Part 2: with RST suppressed, target subscriber departure alone does
    // not close the caller; `alive_delete` abort closes it immediately.
    {
        let c2s = "rmux/unit/s/r3rst2/c2s";
        let s2c = "rmux/unit/s/r3rst2/s2c";
        let (c_parts, _, c_abort) =
            make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);
        let (mut t_parts, _, t_abort) =
            make_pump_parts(&session, PumpRole::Target, s2c, c2s, STREAM_WINDOW, None);
        t_parts.suppress_rst = Some(Arc::new(AtomicBool::new(true)));

        let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
        let (t_bus, mut svc_sock) = UnixStream::pair().unwrap();

        let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));
        let t_th = std::thread::spawn(move || run_stream_pump(t_parts, t_bus, Vec::new()));

        client_sock.write_all(b"ok").unwrap();
        let mut two = [0u8; 2];
        svc_sock.read_exact(&mut two).unwrap();
        assert_eq!(&two, b"ok");

        t_abort.trigger("shutdown");
        assert_eq!(t_th.join().unwrap(), "shutdown");

        // Transport teardown fires `alive_delete` on caller -> immediate EOF.
        c_abort.trigger("alive_delete");
        let mut buf = [0u8; 16];
        assert_eq!(
            client_sock.read(&mut buf).unwrap(),
            0,
            "caller must close immediately on alive_delete when RST was lost"
        );
        assert_eq!(c_th.join().unwrap(), "alive_delete");
    }
}

/// Regression (t189): a `StreamAbort::trigger("alive_delete")` firing
/// inside the `drain_and_clear` window while `wake.pending == true`
/// coalesces its pipe write and has `pending` cleared to `false`; checking
/// `abort` strictly after `drain_and_clear` (with `SeqCst`) ensures the
/// pump exits immediately rather than parking forever.
#[test]
fn pump_abort_triggered_during_drain_and_clear_does_not_park() {
    let session = in_process_zenoh_session();
    let c2s = "rmux/unit/s/abort-drain-race/c2s";
    let s2c = "rmux/unit/s/abort-drain-race/s2c";
    let (mut c_parts, c_rx, c_abort) =
        make_pump_parts(&session, PumpRole::Caller, c2s, s2c, STREAM_WINDOW, None);

    // Pre-arm `wake.pending = true` with a byte in the wake pipe, simulating
    // a concurrent wake (such as `PubMatch` peer_gone after `target.stop()`)
    // right as `alive_delete` arrives.
    c_rx.wake.wake();

    let abort_in_hook = c_abort.clone();
    let mut fired = false;
    c_parts.on_drain_mid = Some(Box::new(move || {
        if !fired {
            fired = true;
            // Fires after `drain_pipe` and before `pending.store(false)`:
            // `pending` is still `true`, so `trigger` writes no byte to the
            // wake pipe and `drain_and_clear` immediately clears `pending`.
            abort_in_hook.trigger("alive_delete");
        }
    }));

    let (mut client_sock, c_bus) = UnixStream::pair().unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let c_th = std::thread::spawn(move || run_stream_pump(c_parts, c_bus, Vec::new()));

    let mut buf = [0u8; 16];
    assert_eq!(
        client_sock.read(&mut buf).unwrap(),
        0,
        "caller must receive immediate EOF when alive_delete races drain_and_clear"
    );
    assert_eq!(c_th.join().unwrap(), "alive_delete");
}
