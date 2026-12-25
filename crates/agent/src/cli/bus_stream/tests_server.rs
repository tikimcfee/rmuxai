//! Unit and integration tests for `stream.sock` server lifecycle, framing,
//! `watch_links`, EMFILE pause/resume, SIGKILL teardown, bus reconnect, and
//! wake-timeline logging.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};

use agent_bus::{
    Context, DaemonConfig, LinkTracker, ResolvedService, ServiceResolver, StreamDialError,
    StreamErrorCode, connect_local, init_identity, installed_busd, start_daemon, subject_alive,
    trust_peer,
};

use super::super::bus_sock::{AcceptLoopConfig, AcceptLoopHooks, run_accept_loop};
use super::super::signals::nonblocking_pipe;
use super::conn::{StreamConnContext, handle_stream_conn};
use super::test_support::{
    FnResolver, TEST_TIMEOUT, make_connector, read_json_line, read_json_line_desc, short_tempdir,
    wait_watch_event,
};
use super::{
    DEFAULT_STREAM_OPEN_TIMEOUT, LocalStreamTestHooks, MAX_HEADER_LINE, STREAM_EMFILE_REPLY,
    StreamDpConfig, StreamServer, StreamServerConfig, stream_lock_path, stream_socket_path,
};

#[test]
fn stream_sock_dial_watch_links_probe_and_errors() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_dir.path().to_path_buf(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let leaf_lock = stream_lock_path(leaf_dir.path());

    let echo_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, svc| {
        if svc != "echo" {
            return Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!("unknown service {svc}"),
            ));
        }
        let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
        std::thread::spawn(move || {
            let mut b = [0u8; 4096];
            while let Ok(n) = svc_end.read(&mut b) {
                if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                    break;
                }
            }
        });
        Ok(ResolvedService {
            stream: bus_end,
            on_close: None,
        })
    })));

    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        Some(&leaf_lock),
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Socket must be mode 0600.
    let mode = std::fs::symlink_metadata(&leaf_sock)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);

    // Start watch_links client BEFORE hub comes up.
    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    let first = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus ev");
    assert_eq!(first["up"], true);

    // Bad JSON and oversize line return bad_request cleanly.
    {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        s.write_all(b"not-json\n").unwrap();
        let mut r = BufReader::new(s);
        let rep = read_json_line(&mut r);
        assert_eq!(rep["ok"], false);
        assert_eq!(rep["code"], "bad_request");
    }
    {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        let big = vec![b'a'; MAX_HEADER_LINE + 16];
        s.write_all(&big).unwrap();
        s.write_all(b"\n").unwrap();
        let mut r = BufReader::new(s);
        let rep = read_json_line(&mut r);
        assert_eq!(rep["ok"], false);
        assert_eq!(rep["code"], "bad_request");
    }

    // Self-dial -> local; unknown host -> no_host; offline trusted host -> host_offline.
    for (host, want) in [
        ("leaf", "local"),
        ("ghost", "no_host"),
        ("hub", "host_offline"),
    ] {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        writeln!(
            s,
            "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"echo\"}}"
        )
        .unwrap();
        let mut r = BufReader::new(s);
        let rep = read_json_line(&mut r);
        assert_eq!(rep["ok"], false, "host={host}: {rep}");
        assert_eq!(rep["code"], want, "host={host}: {rep}");
    }

    // Probe returns ok.
    {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        s.write_all(b"{\"op\":\"probe\",\"reason\":\"manual\"}\n")
            .unwrap();
        let mut r = BufReader::new(s);
        let rep = read_json_line(&mut r);
        assert_eq!(rep["ok"], true, "{rep}");
    }

    // Bring up hub's StreamServer + alive token -> watch_links reports hub up!
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: true,
            resolver: Some(echo_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();

    let up_ev = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );
    assert!(up_ev["ver"].as_u64().unwrap() >= 1);
    assert!(up_ev.get("reason").is_none());

    // Dial with pipelined bytes immediately following the JSON header line!
    {
        let mut s = UnixStream::connect(&leaf_sock).unwrap();
        s.write_all(b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\npipelined-hello\n")
            .unwrap();
        // Read the `{"ok":true}\n` line byte-by-byte so we don't buffer stream bytes.
        let mut hdr = Vec::new();
        let mut b = [0u8; 1];
        loop {
            s.read_exact(&mut b).unwrap();
            if b[0] == b'\n' {
                break;
            }
            hdr.push(b[0]);
        }
        let rep: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
        assert_eq!(rep["ok"], true, "{rep}");
        let mut echoed = [0u8; 16];
        s.read_exact(&mut echoed).unwrap();
        assert_eq!(&echoed, b"pipelined-hello\n");
        s.write_all(b"second\n").unwrap();
        s.shutdown(Shutdown::Write).unwrap();
        let mut rest = Vec::new();
        s.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"second\n");
    }

    // Stop hub_srv while hub's `alive` token is still held -> watch_links
    // reports hub down with reason `not_ready` (not `host_offline`).
    hub_srv.stop();
    let down_ev = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
        "hub link down",
    );
    assert_eq!(down_ev["reason"], "not_ready");
    assert!(down_ev["ver"].as_u64().unwrap() > up_ev["ver"].as_u64().unwrap());

    drop(watch_r);
    leaf_srv.stop();
    assert!(!leaf_sock.exists(), "stream.sock must be unlinked on stop");
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

/// Client process killed with SIGKILL while holding an open stream (including
/// while backpressured!) immediately closes the remote service socket.
#[test]
fn stream_sock_sigkill_client_closes_remote_socket() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_dir.path().to_path_buf(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
    let svc_tx = Arc::new(Mutex::new(svc_tx));
    let resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(move |_, _| {
        let (bus_end, svc_end) = UnixStream::pair().unwrap();
        svc_tx.lock().unwrap().send(svc_end).unwrap();
        Ok(ResolvedService {
            stream: bus_end,
            on_close: None,
        })
    })));

    let hub_sock = stream_socket_path(hub_dir.path());
    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: true,
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();

    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Wait until leaf sees hub up.
    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    // Spawn a real child process (python3 or sh) holding a connected stream.sock fd,
    // wait until it prints READY after sending "hi", then SIGKILL it!
    let mut child = std::process::Command::new("python3")
        .arg("-c")
        .arg(
            "import socket, sys\n\
             s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n\
             s.connect(sys.argv[1])\n\
             s.sendall(b'{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"hold\"}\\n')\n\
             hdr = b''\n\
             while not hdr.endswith(b'\\n'): hdr += s.recv(1)\n\
             assert b'\"ok\":true' in hdr, hdr\n\
             s.sendall(b'hi')\n\
             sys.stdout.write('READY\\n')\n\
             sys.stdout.flush()\n\
             sys.stdin.read()\n",
        )
        .arg(&leaf_sock)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawning python3 client for SIGKILL test");

    let mut stdout_r = BufReader::new(child.stdout.take().unwrap());
    let mut ready = String::new();
    stdout_r.read_line(&mut ready).unwrap();
    assert_eq!(ready.trim(), "READY");

    let mut svc_sock = svc_rx.recv_timeout(TEST_TIMEOUT).unwrap();
    let mut hi = [0u8; 2];
    svc_sock.read_exact(&mut hi).unwrap();
    assert_eq!(&hi, b"hi");
    assert_eq!(hub_srv.counts().incoming, 1);
    assert_eq!(leaf_srv.counts().outgoing, 1);

    // Set read timeout BEFORE SIGKILL (macOS returns EINVAL on SO_RCVTIMEO
    // once the peer has closed the Unix socket).
    svc_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

    // SIGKILL the client process!
    child.kill().unwrap();
    let _ = child.wait();

    // Target service socket must receive EOF immediately!
    let mut eof_buf = [0u8; 16];
    assert_eq!(
        svc_sock.read(&mut eof_buf).unwrap(),
        0,
        "expected EOF on remote socket after client SIGKILL"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    assert_eq!(hub_srv.counts().incoming, 0);
    assert_eq!(leaf_srv.counts().outgoing, 0);
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

/// Reuses `BusDirWatcher` to detect local `agent-busd` restart without
/// polling or timers: `watch_links` emits `bus: false`, then `bus: true`
/// when `agent-busd` restarts.
#[test]
fn stream_sock_reconnects_via_bus_dir_watcher_on_bus_restart() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let dir = short_tempdir();
    let _id = init_identity(dir.path(), "solo").unwrap();
    let d1 = start_daemon(DaemonConfig {
        dir: dir.path().to_path_buf(),
        host: "solo".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();

    let sock_path = stream_socket_path(dir.path());
    let mut srv = StreamServer::start_with_lock(
        &sock_path,
        None,
        StreamServerConfig {
            own_host: "solo".into(),
            bus_dir: dir.path().to_path_buf(),
            connect: make_connector(dir.path().to_path_buf(), "solo".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let mut watch_sock = UnixStream::connect(&sock_path).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    let ev1 = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus up");
    assert_eq!(ev1["up"], true);

    // Shut down local agent-busd -> watch_links emits bus: false.
    d1.shutdown();
    let ev2 = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "bus" && v["up"] == false,
        "bus down after busd shutdown",
    );
    assert_eq!(ev2["up"], false);

    // Restart local agent-busd -> BusDirWatcher wakes and emits bus: true!
    let d2 = start_daemon(DaemonConfig {
        dir: dir.path().to_path_buf(),
        host: "solo".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    let ev3 = wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "bus" && v["up"] == true,
        "bus up after busd restart",
    );
    assert_eq!(ev3["up"], true);

    drop(watch_r);
    srv.stop();
    d2.shutdown();
}

/// L1: when EMFILE hits with `active == 0` and no reserve fd (either the
/// initial `/dev/null` open failed or the post-reject reopen failed), the
/// accept loop pauses (`fds[0].fd = -1`) without spinning, retries opening
/// the spare on each accept-wake, and resumes once the spare reopens or a
/// connection closes.
#[test]
fn emfile_with_no_reserve_fd_pauses_without_spinning_and_resumes_on_reopen_or_close() {
    let dir = short_tempdir();
    let sock_path = dir.path().join("emfile.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    listener.set_nonblocking(true).unwrap();

    let (wake_rd, wake_wr) = nonblocking_pipe().unwrap();
    let wake_wr = Arc::new(wake_wr);
    let poke = |wr: &OwnedFd| {
        let b = [1u8];
        // SAFETY: non-blocking 1-byte write to owned test wake pipe.
        let _ = unsafe { libc::write(wr.as_raw_fd(), b.as_ptr().cast(), 1) };
    };

    let stop = Arc::new(AtomicBool::new(false));
    let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
    let conn_close_seq = Arc::new(AtomicU64::new(0));

    // 0 = normal accept, 1 = always EMFILE, 2 = EMFILE once then normal (for spare-drop reject)
    let emfile_mode = Arc::new(AtomicU64::new(1));
    let allow_reserve = Arc::new(AtomicBool::new(false));
    let poll_iters = Arc::new(AtomicU64::new(0));
    let accept_calls = Arc::new(AtomicU64::new(0));

    let (emfile_tx, emfile_rx) = mpsc::channel::<()>();
    let (reserve_tx, reserve_rx) = mpsc::channel::<bool>();
    let (accepted_tx, accepted_rx) = mpsc::channel::<UnixStream>();
    let (drained_tx, drained_rx) = mpsc::channel::<()>();

    let stop_bg = Arc::clone(&stop);
    let conn_state_bg = Arc::clone(&conn_state);
    let conn_close_seq_bg = Arc::clone(&conn_close_seq);
    let emfile_mode_bg = Arc::clone(&emfile_mode);
    let allow_reserve_bg = Arc::clone(&allow_reserve);
    let poll_iters_bg = Arc::clone(&poll_iters);
    let accept_calls_bg = Arc::clone(&accept_calls);

    let handle = std::thread::spawn(move || {
        let mut emfile_reply = STREAM_EMFILE_REPLY.to_vec();
        emfile_reply.push(b'\n');
        run_accept_loop(
            &listener,
            &wake_rd,
            &stop_bg,
            &conn_state_bg,
            &conn_close_seq_bg,
            AcceptLoopConfig {
                label: "stream.sock",
                emfile_reply: &emfile_reply,
            },
            AcceptLoopHooks {
                accept_fn: move |ln: &UnixListener| {
                    accept_calls_bg.fetch_add(1, Ordering::SeqCst);
                    match emfile_mode_bg.load(Ordering::SeqCst) {
                        1 => {
                            let _ = emfile_tx.send(());
                            Err(io::Error::from_raw_os_error(libc::EMFILE))
                        }
                        2 => {
                            emfile_mode_bg.store(0, Ordering::SeqCst);
                            let _ = emfile_tx.send(());
                            Err(io::Error::from_raw_os_error(libc::EMFILE))
                        }
                        _ => {
                            let res = ln.accept();
                            if matches!(&res, Err(e) if e.kind() == io::ErrorKind::WouldBlock) {
                                let _ = drained_tx.send(());
                            }
                            res
                        }
                    }
                },
                open_reserve: move || {
                    let ok = allow_reserve_bg.load(Ordering::SeqCst);
                    let res = if ok {
                        std::fs::File::open("/dev/null").ok()
                    } else {
                        None
                    };
                    let _ = reserve_tx.send(res.is_some());
                    res
                },
                on_accept: move |sock| {
                    let _ = accepted_tx.send(sock);
                },
                on_poll: move || {
                    poll_iters_bg.fetch_add(1, Ordering::SeqCst);
                },
            },
        );
    });

    // Initial `/dev/null` open fails (`reserve_fd = None`).
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

    // Case 1: connect client 1 while `active == 0` and no spare fd ->
    // EMFILE pauses accept immediately without spinning.
    let _client1 = UnixStream::connect(&sock_path).unwrap();
    emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();

    // Two wakes while spare reopen still fails: each tries `open_reserve`
    // once, stays paused, and never calls `accept` again.
    poke(&wake_wr);
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
    poke(&wake_wr);
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
    assert_eq!(
        accept_calls.load(Ordering::SeqCst),
        1,
        "paused loop must not call accept while spare reopen keeps failing"
    );
    let iters_after_case1 = poll_iters.load(Ordering::SeqCst);
    assert!(
        iters_after_case1 <= 6,
        "accept loop spun under EMFILE without spare fd: poll_iters={iters_after_case1}"
    );

    // Allow spare reopen + clear EMFILE -> wake reopens spare, resumes
    // accept, and accepts the queued client 1.
    allow_reserve.store(true, Ordering::SeqCst);
    emfile_mode.store(0, Ordering::SeqCst);
    poke(&wake_wr);
    assert!(reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
    let accepted1 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
    drop(accepted1);
    // The loop accepts again after each client. Case 2's one EMFILE must wait until that
    // found the queue empty, or it is spent before client 2 is there to be rejected.
    drained_rx.recv_timeout(TEST_TIMEOUT).unwrap();

    // Case 2: loop now holds a spare fd. Fail future spare reopens, inject
    // one EMFILE, and queue client 2 + client 3. Loop drops spare, accepts
    // & rejects client 2 with `too_many`, fails reopen, and pauses without
    // spinning even though client 3 is still queued on the listener.
    allow_reserve.store(false, Ordering::SeqCst);
    emfile_mode.store(2, Ordering::SeqCst);
    let client2 = UnixStream::connect(&sock_path).unwrap();
    // Set SO_RCVTIMEO immediately after connect (before the server closes
    // client2 on rejection). On macOS, setsockopt(SO_RCVTIMEO) returns
    // EINVAL once the peer has closed the Unix socket; if the server
    // already rejected and closed client2 before this line ran, the
    // buffered `too_many` reply + EOF are immediately readable without
    // blocking.
    if let Err(e) = client2.set_read_timeout(Some(TEST_TIMEOUT)) {
        assert_eq!(
            e.kind(),
            io::ErrorKind::InvalidInput,
            "unexpected set_read_timeout error on client2: {e}"
        );
    }
    let _client3 = UnixStream::connect(&sock_path).unwrap();
    emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

    let mut r2 = BufReader::new(client2);
    let rej = read_json_line_desc(&mut r2, "EMFILE reserve-fd too_many reply");
    assert_eq!(rej["ok"], false);
    assert_eq!(rej["code"], "too_many");

    let accept_calls_paused = accept_calls.load(Ordering::SeqCst);
    let poll_iters_paused = poll_iters.load(Ordering::SeqCst);
    poke(&wake_wr);
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
    assert_eq!(
        accept_calls.load(Ordering::SeqCst),
        accept_calls_paused,
        "must stay paused with client 3 queued while reopen fails"
    );
    assert!(
        poll_iters.load(Ordering::SeqCst) <= poll_iters_paused + 2,
        "accept loop spun after failed spare reopen"
    );

    // Signaling a connection close wakes and resumes accept even while
    // spare reopen still fails, accepting queued client 3.
    conn_close_seq.fetch_add(1, Ordering::Release);
    poke(&wake_wr);
    assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
    let accepted3 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
    drop(accepted3);

    stop.store(true, Ordering::SeqCst);
    poke(&wake_wr);
    handle.join().unwrap();
}

/// L1: a `watch_links` client that sends its JSON header and half-closes its
/// write side (`shutdown(SHUT_WR)`) must continue receiving live link events
/// rather than being disconnected as EOF/POLLHUP.
#[test]
fn watch_links_keeps_streaming_after_client_shut_wr() {
    let Some(busd) = installed_busd() else {
        return;
    };
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
    trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
    let hub_d = start_daemon(DaemonConfig {
        dir: hub_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_dir.path().to_path_buf(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let leaf_sock = stream_socket_path(leaf_dir.path());
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_dir.path().to_path_buf(),
            connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Client sends `watch_links` and immediately half-closes its write side.
    let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
    watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    watch_sock.shutdown(Shutdown::Write).unwrap();
    let mut watch_r = BufReader::new(watch_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "bus" && v["up"] == true,
        "initial bus up after client SHUT_WR",
    );

    // Bring `hub` alive + serving stream AFTER client's SHUT_WR; the half-closed
    // watcher must still receive both the `up: true` and `up: false` transitions.
    let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
    let mut hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    hub_conn.flush().unwrap();
    let hub_sock = stream_socket_path(hub_dir.path());
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_dir.path().to_path_buf(),
            connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
            serve_target: true,
            resolver: Some(Arc::new(FnResolver(Box::new(|_, _| {
                let (a, _b) = UnixStream::pair().unwrap();
                Ok(ResolvedService {
                    stream: a,
                    on_close: None,
                })
            })))),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "live hub up event after client SHUT_WR",
    );

    hub_alive.undeclare().unwrap();
    hub_conn.flush().unwrap();
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
        "live hub down event after client SHUT_WR",
    );

    // Full close on client side lets the watcher handler exit cleanly.
    drop(watch_r);
    hub_srv.stop();
    leaf_srv.stop();
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

#[test]
fn handle_stream_conn_emits_wake_timeline_stream_open_and_probe() {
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

    let dir = tempfile::tempdir().unwrap();
    let tracker = LinkTracker::new("host-a", Some(dir.path().to_path_buf()));
    let stop = Arc::new(AtomicBool::new(false));
    let (stop_ctx, _cancel) = Context::with_cancel(&Context::background());
    let conn_ctx = StreamConnContext {
        bus_dir: dir.path().to_path_buf(),
        own_host: "host-a".into(),
        local_resolver: None,
        local_streams: Arc::new(AtomicUsize::new(0)),
        tracker,
        dp_cfg: StreamDpConfig::default(),
        dp_active: Arc::new(AtomicBool::new(false)),
        stop,
        stop_ctx,
        local_hooks: LocalStreamTestHooks::default(),
    };

    let buf = BufWriter::default();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(buf.clone())
        .finish();

    tracing::subscriber::with_default(subscriber, || {
        // 1. Dial request (bus is down -> immediate deterministic error reply).
        let (mut client, server) = UnixStream::pair().unwrap();
        client
            .write_all(b"{\"op\":\"dial\",\"host\":\"host-b\",\"service\":\"termd/agents\"}\n")
            .unwrap();
        handle_stream_conn(server, &conn_ctx);
        let mut reply = String::new();
        BufReader::new(client).read_line(&mut reply).unwrap();
        assert!(reply.contains("\"ok\":false"), "dial reply = {reply}");

        // 2. Dial with embedded newline in service -> escaped, stays one line.
        let (mut client, server) = UnixStream::pair().unwrap();
        client
            .write_all(b"{\"op\":\"dial\",\"host\":\"host-b\",\"service\":\"bad\\nforged\"}\n")
            .unwrap();
        handle_stream_conn(server, &conn_ctx);
        let mut reply = String::new();
        BufReader::new(client).read_line(&mut reply).unwrap();
        assert!(reply.contains("\"ok\":false"), "bad dial reply = {reply}");

        // 3. Probe request (bus is down -> immediate deterministic error reply).
        let (mut client, server) = UnixStream::pair().unwrap();
        client
            .write_all(b"{\"op\":\"probe\",\"reason\":\"wake\"}\n")
            .unwrap();
        handle_stream_conn(server, &conn_ctx);
        let mut reply = String::new();
        BufReader::new(client).read_line(&mut reply).unwrap();
        assert!(reply.contains("\"ok\":false"), "probe reply = {reply}");
    });

    let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert_eq!(
        logged.lines().count(),
        3,
        "newlines in request fields must be escaped, not split log lines:\n{logged}"
    );
    assert!(
        logged.contains("wake-timeline: stream_open")
            && logged.contains("host=\"host-b\"")
            && logged.contains("service=\"termd/agents\"")
            && logged.contains("service=\"bad\\nforged\"")
            && logged.contains("outcome=\"err\""),
        "expected stream_open lines in:\n{logged}"
    );
    assert!(
        logged.contains("wake-timeline: stream_probe")
            && logged.contains("reason=\"wake\"")
            && logged.contains("outcome=\"err\""),
        "expected stream_probe line in:\n{logged}"
    );
}
