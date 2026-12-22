//! Zero-sleep tests for `stream.sock` `transcript/<agent>` live tailing,
//! `BusServiceResolver` allowlist/security, local + remote dial parity,
//! `session_token` reconnect/provisional handling, slow-reader backpressure,
//! clean teardown, and remote CLI `agent transcript NAME@HOST [--follow]`.

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::symlink;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use agent_bus::{
    AGENT_CHANGE_REMOVED, AgentChangeEvent, AgentRef, Context, DaemonConfig, MAX_STREAMS_PER_HOST,
    OP_TRANSCRIPT, ServiceResolver, SessionEvent, StatusEvent, StreamErrorCode, TranscriptRequest,
    TranscriptStreamFrame, TranscriptStreamStart, connect_local, init_identity, installed_busd,
    publish_agent_change, publish_session, publish_status, serve_rpc, subject_alive,
    subject_serves, trust_peer,
};
use agent_service::{AgentService, STATE_KEY_RESULT, STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT};
use agent_store::{Agent, CommandFilter, StateEntry, Store, Time as StoreTime};
use tempfile::TempDir;

use super::super::attach_stream::MAX_IMMEDIATE_REDIALS;
use super::super::bus_stream::{
    BusServiceResolver, DEFAULT_STREAM_OPEN_TIMEOUT, LocalStreamTestHooks, StreamServer,
    StreamServerConfig, stream_socket_path,
};
use super::super::remote_ops::bus_handler_with;
use super::super::root::Ctx;
use super::super::sessions::set_claude_sessions;
use super::super::transcript::{
    Args as TranscriptArgs, Intervals, MAX_RPC_TOOL_BYTES, Results, Shape, StreamOptions,
    format_session_token_at, parse_session_token_full, run_remote_transcript_follow_on_sock,
    run_transcript, serve_transcript, serve_transcript_with_line_cap,
};
use super::{TailerTestHooks, TranscriptFileWatcher};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn short_tempdir() -> TempDir {
    tempfile::Builder::new()
        .prefix("agtx-")
        .tempdir_in("/tmp")
        .unwrap()
}

fn make_fake_gh_token(suffix: &str) -> String {
    format!("{}{suffix}", ["gh", "p_"].concat())
}

fn make_svc(
    dir: &Path,
    host: &str,
) -> (
    agent_base::config::Config,
    Arc<Store>,
    Arc<agent_termd::Client>,
    Arc<AgentService>,
) {
    let cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: dir.join("rmuxai.db").to_string_lossy().into_owned(),
        log_dir: dir.join("logs").to_string_lossy().into_owned(),
        state_dir: dir.join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: host.into(),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let svc = Arc::new(AgentService::new(
        cfg.clone(),
        Arc::clone(&store),
        Arc::clone(&termd) as Arc<dyn agent_termd::Ops>,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));
    (cfg, store, termd, svc)
}

fn set_state(store: &Store, agent: &str, key: &str, value: &str) {
    store
        .set_state(&StateEntry {
            agent_name: agent.into(),
            key: key.into(),
            value: value.into(),
            updated_at: StoreTime::now(),
        })
        .unwrap();
}

fn create_store_agent(store: &Store, name: &str, backend: &str) {
    store
        .create_agent(&Agent {
            name: name.into(),
            session_name: format!("agent-{name}"),
            backend: backend.into(),
            namespace: "agents".into(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
}

fn create_live_agent(store: &Store, termd: &agent_termd::Client, name: &str, backend: &str) {
    let session = format!("agent-{name}");
    termd
        .create_session(&session, &std::collections::HashMap::new())
        .unwrap();
    store
        .create_agent(&Agent {
            name: name.into(),
            session_name: session,
            backend: backend.into(),
            namespace: "agents".into(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
}

fn register_transcript(svc: &AgentService, agent: &str, backend: &str, path: &Path) {
    let p = path.to_string_lossy().into_owned();
    let list_path = svc.config().transcripts_path(agent);
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&list_path)
        .unwrap();
    writeln!(f, "{backend}\t{p}").unwrap();
    f.flush().unwrap();
    set_state(svc.storage(), agent, STATE_KEY_TRANSCRIPT, &p);
}

fn append_lines(path: &Path, lines: &[serde_json::Value]) {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    for v in lines {
        writeln!(f, "{v}").unwrap();
    }
    f.flush().unwrap();
}

fn claude_user_line(uuid: &str, text: &str, ts: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "user",
        "uuid": uuid,
        "sessionId": "sess-stream",
        "cwd": "/home/user/secret-repo",
        "timestamp": ts,
        "message": {"role": "user", "content": text},
    })
}

fn claude_assistant_line(uuid: &str, parent: &str, text: &str, ts: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "assistant",
        "uuid": uuid,
        "parentUuid": parent,
        "sessionId": "sess-stream",
        "timestamp": ts,
        "message": {
            "role": "assistant",
            "stop_reason": "end_turn",
            "content": [{"type": "text", "text": text}],
        },
    })
}

fn make_connector(
    dir: PathBuf,
    host: String,
) -> Arc<dyn Fn() -> anyhow::Result<agent_bus::Conn> + Send + Sync> {
    Arc::new(move || connect_local(&dir, &host))
}

struct SharedBuf {
    buf: Arc<Mutex<Vec<u8>>>,
    watch: Option<(String, mpsc::SyncSender<()>)>,
    notified: bool,
}

impl Write for SharedBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let mut g = self.buf.lock().unwrap();
        g.extend_from_slice(data);
        if !self.notified
            && let Some((ref needle, ref tx)) = self.watch
            && String::from_utf8_lossy(&g).contains(needle)
        {
            self.notified = true;
            let _ = tx.try_send(());
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn make_ctx(
    cfg: agent_base::config::Config,
    store: Option<Arc<Store>>,
) -> (Ctx, Arc<Mutex<Vec<u8>>>) {
    let err_buf = Arc::new(Mutex::new(Vec::new()));
    let ctx = Ctx::new(
        Box::new(std::io::sink()),
        Box::new(SharedBuf {
            buf: Arc::clone(&err_buf),
            watch: None,
            notified: false,
        }),
    );
    ctx.set_cfg(cfg);
    if let Some(st) = store {
        ctx.set_store(st);
    }
    (ctx, err_buf)
}

fn make_ctx_with_notice_barrier(
    cfg: agent_base::config::Config,
    store: Option<Arc<Store>>,
    needle: &str,
) -> (Ctx, Arc<Mutex<Vec<u8>>>, mpsc::Receiver<()>) {
    let err_buf = Arc::new(Mutex::new(Vec::new()));
    let (tx, rx) = mpsc::sync_channel(1);
    let ctx = Ctx::new(
        Box::new(std::io::sink()),
        Box::new(SharedBuf {
            buf: Arc::clone(&err_buf),
            watch: Some((needle.to_string(), tx)),
            notified: false,
        }),
    );
    ctx.set_cfg(cfg);
    if let Some(st) = store {
        ctx.set_store(st);
    }
    (ctx, err_buf, rx)
}

fn set_sock_rcvbuf(sock: &UnixStream, sz: libc::c_int) {
    // SAFETY: valid owned UnixStream fd and c_int SO_RCVBUF size.
    unsafe {
        libc::setsockopt(
            sock.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            (&raw const sz).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

fn dial_raw(
    sock_path: &Path,
    host: &str,
    service: &str,
    pipelined: &[u8],
) -> (serde_json::Value, UnixStream) {
    let mut s = UnixStream::connect(sock_path).unwrap();
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
    let mut req =
        format!("{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"{service}\"}}\n").into_bytes();
    req.extend_from_slice(pipelined);
    s.write_all(&req).unwrap();
    let mut hdr = Vec::new();
    let mut b = [0u8; 1];
    loop {
        s.read_exact(&mut b).unwrap();
        if b[0] == b'\n' {
            break;
        }
        hdr.push(b[0]);
    }
    let rep: serde_json::Value = serde_json::from_slice(&hdr)
        .unwrap_or_else(|e| panic!("bad dial reply {:?}: {e}", String::from_utf8_lossy(&hdr)));
    (rep, s)
}

fn start_line_bytes(start: &TranscriptStreamStart) -> Vec<u8> {
    let mut v = serde_json::to_vec(start).unwrap();
    v.push(b'\n');
    v
}

fn read_frame(r: &mut BufReader<UnixStream>) -> Option<TranscriptStreamFrame> {
    let mut line = String::new();
    match r.read_line(&mut line).unwrap() {
        0 => None,
        _ => {
            let trimmed = line.trim();
            assert!(!trimmed.is_empty(), "unexpected blank line");
            Some(serde_json::from_str(trimmed).unwrap_or_else(|e| {
                panic!("bad stream frame {trimmed:?}: {e}");
            }))
        }
    }
}

fn read_all_frames(r: &mut BufReader<UnixStream>) -> Vec<TranscriptStreamFrame> {
    let mut out = Vec::new();
    while let Some(f) = read_frame(r) {
        out.push(f);
    }
    out
}

fn wait_watch_event(
    r: &mut BufReader<UnixStream>,
    pred: impl Fn(&serde_json::Value) -> bool,
    label: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        assert!(Instant::now() < deadline, "timed out waiting for {label}");
        let mut line = String::new();
        let n = r.read_line(&mut line).unwrap();
        assert!(n > 0, "watch_links EOF while waiting for {label}");
        let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        if pred(&v) {
            return v;
        }
    }
}

struct BusPair {
    _hub_dir: TempDir,
    _leaf_dir: TempDir,
    hub_dir: PathBuf,
    leaf_dir: PathBuf,
    hub_d: agent_bus::Daemon,
    leaf_d: agent_bus::Daemon,
}

fn start_bus_pair() -> Option<BusPair> {
    let hub_dir = short_tempdir();
    let leaf_dir = short_tempdir();
    let hub_path = hub_dir.path().to_path_buf();
    let leaf_path = leaf_dir.path().to_path_buf();
    let (hub_d, leaf_d) = start_bus_pair_in(&hub_path, &leaf_path)?;
    Some(BusPair {
        _hub_dir: hub_dir,
        _leaf_dir: leaf_dir,
        hub_dir: hub_path,
        leaf_dir: leaf_path,
        hub_d,
        leaf_d,
    })
}

fn start_bus_pair_in(
    hub_dir: &Path,
    leaf_dir: &Path,
) -> Option<(agent_bus::Daemon, agent_bus::Daemon)> {
    let busd = installed_busd()?;
    fs::create_dir_all(hub_dir).unwrap();
    fs::create_dir_all(leaf_dir).unwrap();
    let hub_id = init_identity(hub_dir, "hub").unwrap();
    let leaf_id = init_identity(leaf_dir, "leaf").unwrap();
    trust_peer(hub_dir, leaf_id.public_bundle("")).unwrap();
    let hub_d = agent_bus::start_daemon(DaemonConfig {
        dir: hub_dir.to_path_buf(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        leaf_dir,
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = agent_bus::start_daemon(DaemonConfig {
        dir: leaf_dir.to_path_buf(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    Some((hub_d, leaf_d))
}

impl BusPair {
    fn shutdown(self) {
        self.leaf_d.shutdown();
        self.hub_d.shutdown();
    }
}

// ---------------------------------------------------------------------------
// 1. Resolver allowlist, store-only validation, symlink/FIFO refusal, audit
// ---------------------------------------------------------------------------

#[test]
fn resolver_allowlist_store_only_symlink_fifo_and_command_log() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, _termd, svc) = make_svc(dir.path(), "hub");
    // Fail-closed default (Low #3): a fresh resolver without
    // `with_serve_remote_transcript(true)` refuses remote callers with NotReady.
    let fail_closed = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc));
    assert_eq!(
        fail_closed
            .connect("leaf", "transcript/worker")
            .err()
            .unwrap()
            .code,
        StreamErrorCode::NotReady
    );
    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true);

    // Invalid transcript agent names return Refused.
    for bad in [
        "transcript/",
        "transcript/.",
        "transcript/..",
        "transcript/-leading",
        "transcript/a/b",
        "transcript/foo.jsonl",
        "transcript/bad name",
        "transcript/bad:name",
    ] {
        let err = resolver.connect("leaf", bad).err().unwrap();
        assert_eq!(err.code, StreamErrorCode::Refused, "service={bad:?}: {err}");
    }

    // Unknown prefix returns NotFound.
    assert_eq!(
        resolver
            .connect("leaf", "TRANSCRIPT/worker")
            .err()
            .unwrap()
            .code,
        StreamErrorCode::NotFound
    );

    // Unknown store agent returns NotFound without leaking host paths.
    let err = resolver.connect("leaf", "transcript/ghost").err().unwrap();
    assert_eq!(err.code, StreamErrorCode::NotFound);
    assert!(
        !err.message
            .contains(&dir.path().to_string_lossy().into_owned()),
        "error leaked host path: {err}"
    );

    // Symlink registered as transcript is refused without leaking paths.
    create_store_agent(&store, "sym-agent", "claude");
    let real_tx = dir.path().join("real.jsonl");
    append_lines(
        &real_tx,
        &[claude_user_line("u1", "hi", "2026-08-01T12:00:00Z")],
    );
    let sym_tx = dir.path().join("link.jsonl");
    symlink(&real_tx, &sym_tx).unwrap();
    register_transcript(&svc, "sym-agent", "claude", &sym_tx);
    let resolved = resolver.connect("leaf", "transcript/sym-agent").unwrap();
    let mut s = resolved.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let frames = read_all_frames(&mut BufReader::new(s));
    if let Some(cb) = resolved.on_close {
        cb("eof", Duration::from_millis(1));
    }
    assert_eq!(frames.len(), 1, "expected single error frame: {frames:?}");
    match &frames[0] {
        TranscriptStreamFrame::Error(e) => {
            assert_eq!(e.code, "refused", "{e:?}");
            assert!(
                !e.message
                    .contains(&dir.path().to_string_lossy().into_owned()),
                "symlink error leaked path: {e:?}"
            );
        }
        other => panic!("expected error frame, got {other:?}"),
    }

    // FIFO registered as transcript is refused immediately without blocking on open(2).
    create_store_agent(&store, "fifo-agent", "claude");
    let fifo_path = dir.path().join("pipe.jsonl");
    let c_fifo = std::ffi::CString::new(fifo_path.to_string_lossy().as_bytes()).unwrap();
    // SAFETY: valid CString path for mkfifo in scratch dir.
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    register_transcript(&svc, "fifo-agent", "claude", &fifo_path);
    let resolved = resolver.connect("leaf", "transcript/fifo-agent").unwrap();
    let mut s = resolved.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let frames = read_all_frames(&mut BufReader::new(s));
    if let Some(cb) = resolved.on_close {
        cb("eof", Duration::from_millis(1));
    }
    assert_eq!(frames.len(), 1, "expected single error frame: {frames:?}");
    match &frames[0] {
        TranscriptStreamFrame::Error(e) => {
            assert_eq!(e.code, "refused", "{e:?}");
            assert!(
                !e.message
                    .contains(&dir.path().to_string_lossy().into_owned())
            );
        }
        other => panic!("expected error frame, got {other:?}"),
    }

    // command_log recorded `stream open` and `stream close` with zero payload bytes.
    let rows = store.list_commands(&CommandFilter::default()).unwrap();
    assert!(
        rows.iter().any(|r| {
            r.host == "hub"
                && r.args == ["stream", "open", "transcript/sym-agent", "--from", "leaf"]
        }),
        "missing stream open audit row in {rows:?}"
    );
    assert!(
        rows.iter().any(|r| {
            r.args.len() >= 5
                && r.args[0] == "stream"
                && r.args[1] == "close"
                && r.args[2] == "transcript/sym-agent"
                && r.args[3] == "--from"
                && r.args[4] == "leaf"
        }),
        "missing stream close audit row in {rows:?}"
    );
    assert!(
        rows.iter()
            .all(|r| !r.args.iter().any(|a| a.contains("secret-repo"))),
        "command_log must not log payload: {rows:?}"
    );
}

// ---------------------------------------------------------------------------
// 2. Local stream.sock dial works without OP_STREAM + enforces cap 64
// ---------------------------------------------------------------------------

#[test]
fn local_stream_sock_dial_works_without_op_stream_and_enforces_cap() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_path = dir.path().join("sess-local.jsonl");
    let secret = make_fake_gh_token("LocalDial0123456789abcde");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "u1",
            &format!("hello {secret}"),
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let bus_dir = short_tempdir();
    let sock_path = stream_socket_path(bus_dir.path());
    let (slot_free_tx, slot_free_rx) = mpsc::channel::<()>();
    let resolver = Arc::new(BusServiceResolver::new(
        "hub".into(),
        false,
        Arc::clone(&svc),
    ));
    let mut srv = StreamServer::start_with_local_hooks(
        &sock_path,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: bus_dir.path().to_path_buf(),
            connect: make_connector(bus_dir.path().to_path_buf(), "hub".into()),
            // `serve_target: false` simulates OP_STREAM omitted from `--remote-ops`
            // (and no bus daemon running at all): local transcript dials must still work!
            serve_target: false,
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        LocalStreamTestHooks {
            on_slot_free: Some(Arc::new(move || {
                let _ = slot_free_tx.send(());
            })),
            ..Default::default()
        },
    )
    .unwrap();

    // Self-dial of termd/agents and echo STILL returns `local` (unchanged behavior),
    // and oversized (>128 B) service names return `bad_request`.
    for svc_name in ["termd/agents", "echo"] {
        let (rep, _) = dial_raw(&sock_path, "hub", svc_name, &[]);
        assert_eq!(rep["ok"], false, "{svc_name}: {rep}");
        assert_eq!(rep["code"], "local", "{svc_name}: {rep}");
    }
    let over_svc = format!("transcript/{}", "a".repeat(130));
    let (rep_long, _) = dial_raw(&sock_path, "hub", &over_svc, &[]);
    assert_eq!(rep_long["ok"], false, "{rep_long}");
    assert_eq!(rep_long["code"], "bad_request", "{rep_long}");

    // Self-dial of `transcript/worker` (even case-insensitive `"HUB"`) succeeds
    // in-process with pipelined start frame and serves scrubbed events.
    let start = start_line_bytes(&TranscriptStreamStart::default());
    let (rep, sock) = dial_raw(&sock_path, "HUB", "transcript/worker", &start);
    assert_eq!(rep["ok"], true, "local transcript dial failed: {rep}");
    let mut r = BufReader::new(sock);
    let first = read_frame(&mut r).expect("opening session frame");
    match first {
        TranscriptStreamFrame::Session(s) => {
            assert!(s.scrubbed);
            assert!(!s.session_token.is_empty());
            let j = serde_json::to_string(&s).unwrap();
            assert!(!j.contains(&dir.path().to_string_lossy().into_owned()));
            assert!(!j.contains("secret-repo"));
        }
        other => panic!("expected opening session frame, got {other:?}"),
    }
    let second = read_frame(&mut r).expect("first event frame");
    match second {
        TranscriptStreamFrame::Event(map) => {
            let j = serde_json::to_string(&map).unwrap();
            assert!(!j.contains(&secret), "secret leaked: {j}");
            assert!(j.contains("[redacted:"), "expected redaction marker: {j}");
        }
        other => panic!("expected event frame, got {other:?}"),
    }
    drop(r);
    // Wait for the initial test stream's slot to release before filling all 64 slots.
    slot_free_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("initial local stream slot never freed");

    // Local concurrent stream cap (`MAX_STREAMS_PER_HOST = 64`): 64 succeed, 65th
    // returns `too_many`, and closing one frees a slot.
    let mut open_socks = Vec::with_capacity(MAX_STREAMS_PER_HOST);
    for i in 0..MAX_STREAMS_PER_HOST {
        let (rep, sock) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
        assert_eq!(rep["ok"], true, "slot {i} should open: {rep}");
        let mut br = BufReader::new(sock);
        assert!(matches!(
            read_frame(&mut br),
            Some(TranscriptStreamFrame::Session(_))
        ));
        open_socks.push(br);
    }
    let (rep_over, _) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
    assert_eq!(
        rep_over["ok"], false,
        "65th stream must be rejected: {rep_over}"
    );
    assert_eq!(rep_over["code"], "too_many", "{rep_over}");

    // Drop one stream and wait deterministically on `on_slot_free` (zero polling).
    drop(open_socks.pop());
    slot_free_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("freed local stream slot notification never arrived");
    let (rep_reopen, sock_reopen) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
    assert_eq!(
        rep_reopen["ok"], true,
        "slot should reopen right after slot_free notification: {rep_reopen}"
    );
    let mut br_reopen = BufReader::new(sock_reopen);
    assert!(matches!(
        read_frame(&mut br_reopen),
        Some(TranscriptStreamFrame::Session(_))
    ));
    drop(br_reopen);

    drop(open_socks);
    for _ in 0..MAX_STREAMS_PER_HOST {
        slot_free_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("closed local stream slot never freed");
    }

    // Leaving a live local stream open while calling `srv.stop()` must immediately
    // stop and join the tailer thread and close the client socket (EOF).
    let (rep_stop, sock_stop) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
    assert_eq!(rep_stop["ok"], true, "{rep_stop}");
    let mut br_stop = BufReader::new(sock_stop);
    assert!(matches!(
        read_frame(&mut br_stop),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut br_stop),
        Some(TranscriptStreamFrame::Event(_))
    ));

    srv.stop();
    // Drain any metadata-refinement `Session` frame queued before stop, then expect EOF.
    while let Some(frame) = read_frame(&mut br_stop) {
        assert!(
            matches!(frame, TranscriptStreamFrame::Session(_)),
            "unexpected frame after stop: {frame:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 3. Bounded scrubbed shape parity with OP_TRANSCRIPT
// ---------------------------------------------------------------------------

#[test]
fn bounded_scrubbed_shape_matches_op_transcript_and_refuses_requests() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (cfg, store, _termd, svc) = make_svc(dir.path(), "hub");
    create_store_agent(&store, "worker", "claude");
    // Mark agent ended so stream terminates cleanly with `End` after catch-up.
    set_state(&store, "worker", STATE_KEY_STATUS, "ended");

    let tx_path = dir.path().join("sess-shape.jsonl");
    let secret_p = make_fake_gh_token("PromptSec0123456789abcde");
    let secret_t = make_fake_gh_token("ToolOutSec123456789abcde");
    let img_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAAB";
    let huge_b64 = "A".repeat(40_000);
    let huge_text = "X".repeat(MAX_RPC_TOOL_BYTES + 2048);

    let line_cap = 20_000usize;
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "sess-shape",
            "cwd": "/home/user/private-project",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": [
                {"type": "text", "text": format!("check {secret_p}")},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": img_b64}},
            ]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "sessionId": "sess-shape",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "tu1", "name": "Bash", "input": {"command": huge_text}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "a1",
            "sessionId": "sess-shape",
            "timestamp": "2026-08-01T12:00:02Z",
            "toolUseResult": {"stdout": "structured-copy-must-be-dropped", "exitCode": 0},
            "message": {"role": "user", "content": [{
                "type": "tool_result",
                "tool_use_id": "tu1",
                "content": format!("out {secret_t} data:image/png;base64,{img_b64} {}", "Y".repeat(MAX_RPC_TOOL_BYTES + 1024)),
            }]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a-big",
            "parentUuid": "u2",
            "sessionId": "sess-shape",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "content": [{"type": "text", "text": huge_b64}]},
        }),
        claude_assistant_line("a2", "a-big", "all done", "2026-08-01T12:00:04Z"),
    ];
    append_lines(&tx_path, &lines);
    register_transcript(&svc, "worker", "claude", &tx_path);

    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true)
        .with_max_transcript_line_bytes(line_cap);

    // `requests: true` must be refused with terminal `error` frame.
    {
        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            requests: true,
            ..Default::default()
        }))
        .unwrap();
        let frames = read_all_frames(&mut BufReader::new(s));
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert_eq!(frames.len(), 1);
        assert!(matches!(
            &frames[0],
            TranscriptStreamFrame::Error(e) if e.code == "bad_request" && e.message.contains("requests")
        ));
    }

    // Stream full bounded scrubbed view and compare against OP_TRANSCRIPT with identical cap!
    let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s = resolved.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let frames = read_all_frames(&mut BufReader::new(s));
    if let Some(cb) = resolved.on_close {
        cb("eof", Duration::from_millis(1));
    }

    assert!(matches!(
        frames.first(),
        Some(TranscriptStreamFrame::Session(s)) if s.scrubbed
    ));
    assert!(matches!(frames.last(), Some(TranscriptStreamFrame::End(_))));
    let stream_events: Vec<serde_json::Value> = frames
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(serde_json::Value::Object(m.clone())),
            _ => None,
        })
        .collect();

    let (hub_ctx, _) = make_ctx(cfg, Some(Arc::clone(&store)));
    let mut rpc_events = Vec::new();
    let mut rpc_from = -1i64;
    let mut rpc_tok = String::new();
    loop {
        let rpc_resp = serve_transcript_with_line_cap(
            &hub_ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: rpc_from,
                session_token: rpc_tok.clone(),
                ..Default::default()
            },
            line_cap,
        )
        .unwrap();
        assert!(!rpc_resp.session_changed);
        rpc_events.extend(rpc_resp.events);
        if !rpc_resp.truncated {
            break;
        }
        rpc_from = rpc_resp.next_from;
        rpc_tok = rpc_resp.session_token;
    }
    assert_eq!(
        stream_events, rpc_events,
        "stream events must match OP_TRANSCRIPT byte-for-byte"
    );

    let serialized = serde_json::to_string(&stream_events).unwrap();
    assert!(!serialized.contains(&secret_p), "prompt secret leaked");
    assert!(!serialized.contains(&secret_t), "tool output secret leaked");
    assert!(!serialized.contains(img_b64), "image base64 leaked");
    assert!(
        !serialized.contains("structured-copy-must-be-dropped"),
        "tool.result.structured must be dropped"
    );
    assert!(!serialized.contains("private-project"), "cwd leaked");
    assert!(
        stream_events.iter().any(|e| e["kind"] == "omitted"),
        "oversized raw line must emit omitted marker: {stream_events:?}"
    );
    assert!(
        serialized.contains("... [truncated "),
        "oversized tool input/output must carry truncation notice"
    );

    // `talk: true` omits tool input/output.
    let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s = resolved.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart {
        talk: true,
        ..Default::default()
    }))
    .unwrap();
    let talk_frames = read_all_frames(&mut BufReader::new(s));
    if let Some(cb) = resolved.on_close {
        cb("eof", Duration::from_millis(1));
    }
    let talk_events: Vec<&serde_json::Map<String, serde_json::Value>> = talk_frames
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(m),
            _ => None,
        })
        .collect();
    let talk_tools: Vec<_> = talk_events
        .iter()
        .filter(|m| m.get("kind").and_then(|v| v.as_str()) == Some("tool"))
        .collect();
    assert!(!talk_tools.is_empty(), "talk mode must keep tool calls");
    for t in talk_tools {
        let tool = t["tool"].as_object().unwrap();
        assert!(
            tool.get("input").is_none(),
            "talk mode must drop tool.input: {tool:?}"
        );
        if let Some(res) = tool.get("result").and_then(|v| v.as_object()) {
            assert!(
                res.get("output").is_none(),
                "talk mode must drop tool.result.output: {res:?}"
            );
            assert!(res.get("structured").is_none());
        }
    }
}

// ---------------------------------------------------------------------------
// 4. Live append, pending transcript creation, and clean end over real bus
// ---------------------------------------------------------------------------

#[test]
fn remote_stream_pending_transcript_live_append_and_clean_end() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(bus) = start_bus_pair() else {
        return;
    };
    let hub_data = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(hub_data.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");

    let hub_conn = connect_local(&bus.hub_dir, "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let hub_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_bus(hub_conn.clone()),
    );
    let hub_sock = stream_socket_path(&bus.hub_dir);
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: bus.hub_dir.clone(),
            connect: make_connector(bus.hub_dir.clone(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let leaf_sock = stream_socket_path(&bus.leaf_dir);
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: bus.leaf_dir.clone(),
            connect: make_connector(bus.leaf_dir.clone(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Wait event-driven on leaf's watch_links for hub to come up.
    let mut w_sock = UnixStream::connect(&leaf_sock).unwrap();
    w_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    w_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(w_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    // Dial `transcript/worker` BEFORE worker has any transcript file on disk!
    let start = start_line_bytes(&TranscriptStreamStart::default());
    let (rep, sock) = dial_raw(&leaf_sock, "hub", "transcript/worker", &start);
    assert_eq!(rep["ok"], true, "remote dial failed: {rep}");
    let mut reader = BufReader::new(sock);

    // Create and register the transcript file -> tailer wakes via inotify/kqueue!
    let tx_path = hub_data.path().join("sess-live.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "u1",
            "first prompt",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let f0 = read_frame(&mut reader).expect("session frame");
    assert!(matches!(f0, TranscriptStreamFrame::Session(ref s) if s.scrubbed));
    let f1 = read_frame(&mut reader).expect("first prompt event");
    assert!(matches!(
        f1,
        TranscriptStreamFrame::Event(ref m) if m["kind"] == "prompt"
    ));

    // Append a live reply containing a secret -> follower wakes immediately via OS watch.
    let live_secret = make_fake_gh_token("LiveAppend123456789abcde");
    append_lines(
        &tx_path,
        &[claude_assistant_line(
            "a1",
            "u1",
            &format!("live reply {live_secret}"),
            "2026-08-01T12:00:01Z",
        )],
    );
    let mut got_live = false;
    while let Some(frame) = read_frame(&mut reader) {
        if let TranscriptStreamFrame::Event(m) = frame
            && m["kind"] == "say"
        {
            let j = serde_json::to_string(&m).unwrap();
            assert!(!j.contains(&live_secret), "live secret leaked: {j}");
            assert!(j.contains("[redacted:"), "expected redaction: {j}");
            got_live = true;
            break;
        }
    }
    assert!(got_live, "did not receive live appended say event");

    // Append a final event AND publish `status: ended` on the bus -> tailer must
    // flush the final event, emit `{"type":"end"}`, and deliver clean EOF!
    append_lines(
        &tx_path,
        &[claude_assistant_line(
            "a2",
            "a1",
            "closing words",
            "2026-08-01T12:00:02Z",
        )],
    );
    set_state(&store, "worker", STATE_KEY_STATUS, "ended");
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "ended".into(),
            detail: "done".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    hub_conn.flush().unwrap();

    let rest = read_all_frames(&mut reader);
    assert!(
        rest.iter().any(|f| matches!(
            f,
            TranscriptStreamFrame::Event(m) if serde_json::to_string(m).unwrap().contains("closing words")
        )),
        "final event before end was clipped: {rest:?}"
    );
    assert!(
        matches!(rest.last(), Some(TranscriptStreamFrame::End(_))),
        "expected terminal End frame before EOF, got: {rest:?}"
    );

    // Also test lifecycle `removed` event emits `End { reason: "removed" }` + EOF!
    create_live_agent(&store, &termd, "ephemeral", "claude");
    let eph_path = hub_data.path().join("sess-eph.jsonl");
    append_lines(
        &eph_path,
        &[claude_user_line("u1", "bye", "2026-08-01T12:00:00Z")],
    );
    register_transcript(&svc, "ephemeral", "claude", &eph_path);
    let (rep2, sock2) = dial_raw(&leaf_sock, "hub", "transcript/ephemeral", &start);
    assert_eq!(rep2["ok"], true, "{rep2}");
    let mut r2 = BufReader::new(sock2);
    assert!(matches!(
        read_frame(&mut r2),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut r2),
        Some(TranscriptStreamFrame::Event(_))
    ));

    publish_agent_change(
        &hub_conn,
        &AgentChangeEvent {
            host: "hub".into(),
            agent: "ephemeral".into(),
            change: AGENT_CHANGE_REMOVED.into(),
            reason: "cleanup".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    hub_conn.flush().unwrap();
    let eph_rest = read_all_frames(&mut r2);
    assert!(
        matches!(
            eph_rest.last(),
            Some(TranscriptStreamFrame::End(e)) if e.reason == "removed"
        ),
        "expected End(removed), got {eph_rest:?}"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    hub_conn.close();
    bus.shutdown();
}

// ---------------------------------------------------------------------------
// 5. Claude Stop-hook provisional reply + HMAC session_token reconnect
// ---------------------------------------------------------------------------

#[test]
fn provisional_stop_hook_and_session_token_reconnect_and_validation() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(bus) = start_bus_pair() else {
        return;
    };
    let hub_data = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(hub_data.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_path = hub_data.path().join("sess-prov.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "p1",
            "please reply",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let hub_conn = connect_local(&bus.hub_dir, "hub").unwrap();
    let hub_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_bus(hub_conn.clone()),
    );
    let hub_sock = stream_socket_path(&bus.hub_dir);
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: bus.hub_dir.clone(),
            connect: make_connector(bus.hub_dir.clone(), "hub".into()),
            serve_target: false,
            resolver: Some(hub_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Connection 1: read session + prompt `p1`.
    let (rep, sock1) = dial_raw(
        &hub_sock,
        "hub",
        "transcript/worker",
        &start_line_bytes(&TranscriptStreamStart::default()),
    );
    assert_eq!(rep["ok"], true, "{rep}");
    let mut r1 = BufReader::new(sock1);
    assert!(matches!(
        read_frame(&mut r1),
        Some(TranscriptStreamFrame::Session(_))
    ));
    let prompt_ev = match read_frame(&mut r1).unwrap() {
        TranscriptStreamFrame::Event(m) => m,
        other => panic!("expected prompt event, got {other:?}"),
    };
    let last_at = prompt_ev["at"].as_i64().unwrap();

    // Stop hook writes `_result` (containing a secret!) and publishes bus `status`.
    let prov_secret = make_fake_gh_token("ProvStop0123456789abcdef");
    let raw_reply = format!("final answer with {prov_secret}");
    set_state(&store, "worker", STATE_KEY_RESULT, &raw_reply);
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "idle".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    hub_conn.flush().unwrap();

    // Must receive scrubbed provisional `#final` FIRST, then updated `session` with HMAC token!
    // (Skip any preceding metadata-refinement `session` frame emitted after reading line 1.)
    let prov_frame = loop {
        match read_frame(&mut r1).expect("provisional event") {
            TranscriptStreamFrame::Session(s) if !s.session_token.contains(";p=") => continue,
            other => break other,
        }
    };
    let prov_id = match prov_frame {
        TranscriptStreamFrame::Event(m) => {
            assert_eq!(m["say"]["provisional"], true, "{m:?}");
            let id = m["id"].as_str().unwrap().to_string();
            assert!(id.ends_with("#final"), "expected #final id: {id}");
            let j = serde_json::to_string(&m).unwrap();
            assert!(!j.contains(&prov_secret), "provisional secret leaked: {j}");
            assert!(j.contains("[redacted:"), "{j}");
            id
        }
        other => panic!("expected provisional Event before Session, got {other:?}"),
    };
    let prov_token = match read_frame(&mut r1).expect("session frame with provisional token") {
        TranscriptStreamFrame::Session(s) => {
            assert!(
                s.session_token.contains(";p="),
                "expected HMAC provisional cursor in session_token: {}",
                s.session_token
            );
            s.session_token
        }
        other => panic!("expected updated Session frame after provisional Event, got {other:?}"),
    };
    drop(r1);

    // Connection 2: reconnect with `(last_at, prov_token)` -> MUST NOT duplicate `#final`!
    let (rep2, sock2) = dial_raw(
        &hub_sock,
        "hub",
        "transcript/worker",
        &start_line_bytes(&TranscriptStreamStart {
            from: last_at,
            session_token: prov_token.clone(),
            ..Default::default()
        }),
    );
    assert_eq!(rep2["ok"], true, "{rep2}");
    let mut r2 = BufReader::new(sock2);
    assert!(matches!(
        read_frame(&mut r2),
        Some(TranscriptStreamFrame::Session(_))
    ));

    // Now Claude flushes the matching assistant reply line to disk -> must arrive
    // as `op: "update"` confirming `prov_id` (zero duplicate `#final`!) followed by
    // updated `session` carrying `;s=` (cleared pending)!
    append_lines(
        &tx_path,
        &[claude_assistant_line(
            "a1",
            "p1",
            &raw_reply,
            "2026-08-01T12:00:02Z",
        )],
    );
    let confirm_frame = loop {
        match read_frame(&mut r2).expect("confirm update frame") {
            TranscriptStreamFrame::Session(s) if s.session_token == prov_token => continue,
            other => break other,
        }
    };
    match confirm_frame {
        TranscriptStreamFrame::Event(m) => {
            assert_eq!(m["op"], "update", "expected confirm op=update, got {m:?}");
            assert_eq!(m["id"], prov_id, "must confirm the provisional id: {m:?}");
            assert_ne!(
                m["say"].get("provisional").and_then(|v| v.as_bool()),
                Some(true)
            );
            let j = serde_json::to_string(&m).unwrap();
            assert!(!j.contains(&prov_secret), "confirmed secret leaked: {j}");
        }
        other => panic!("expected confirm Event, got {other:?}"),
    }
    let cleared_tok = match read_frame(&mut r2).expect("session frame clearing pending") {
        TranscriptStreamFrame::Session(s) => {
            assert!(
                s.session_token.contains(";s="),
                "expected confirmed `;s=` token, got {}",
                s.session_token
            );
            s.session_token
        }
        other => panic!("expected Session frame after confirm, got {other:?}"),
    };
    assert_ne!(cleared_tok, prov_token);
    drop(r2);

    // Tampered HMAC tag (`...;p=...:0000000000000000`) with valid `file_gen`:
    // ignores provisional suffix (fresh read from `from`, NO `session_changed`!).
    let (prefix, _) = prov_token.rsplit_once(':').unwrap();
    let tampered = format!("{prefix}:0000000000000000");
    let (rep3, sock3) = dial_raw(
        &hub_sock,
        "hub",
        "transcript/worker",
        &start_line_bytes(&TranscriptStreamStart {
            from: last_at,
            session_token: tampered,
            ..Default::default()
        }),
    );
    assert_eq!(rep3["ok"], true, "{rep3}");
    let mut r3 = BufReader::new(sock3);
    assert!(
        matches!(read_frame(&mut r3), Some(TranscriptStreamFrame::Session(_))),
        "bad HMAC tag with valid file_gen must proceed with fresh read, not session_changed"
    );
    assert!(matches!(
        read_frame(&mut r3),
        Some(TranscriptStreamFrame::Event(_))
    ));
    drop(r3);

    // Malformed / overflow `session_token` -> terminal `error` frame (`bad_request`).
    let (rep4, sock4) = dial_raw(
        &hub_sock,
        "hub",
        "transcript/worker",
        &start_line_bytes(&TranscriptStreamStart {
            from: last_at,
            session_token:
                "dev:ino:hash;p=999999999999999999999999999:1:0:deadbeef:0123456789abcdef".into(),
            ..Default::default()
        }),
    );
    assert_eq!(rep4["ok"], true, "{rep4}");
    let frames4 = read_all_frames(&mut BufReader::new(sock4));
    assert_eq!(frames4.len(), 1);
    assert!(matches!(
        &frames4[0],
        TranscriptStreamFrame::Error(e) if e.code == "bad_request"
    ));

    hub_srv.stop();
    hub_conn.close();
    bus.shutdown();
}

// ---------------------------------------------------------------------------
// 6. session_changed on stale token, mid-stream /clear, truncate/rewrite, symlink
// ---------------------------------------------------------------------------

#[test]
fn session_changed_on_stale_token_clear_truncate_rewrite_and_midstream_symlink() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx1 = dir.path().join("sess-1.jsonl");
    append_lines(
        &tx1,
        &[claude_user_line(
            "u1",
            "first session",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&svc, "worker", "claude", &tx1);

    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true);

    // A. Stale `session_token` on reconnect emits `session_changed` + EOF even
    //    when `from` is past the current file's length.
    {
        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: 999_999,
            session_token: "1:2:deadbeef01234567".into(),
            ..Default::default()
        }))
        .unwrap();
        let frames = read_all_frames(&mut BufReader::new(s));
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert_eq!(frames.len(), 1);
        match &frames[0] {
            TranscriptStreamFrame::SessionChanged(sc) => {
                assert_eq!(sc.from, -1);
                assert!(sc.scrubbed);
                assert!(!sc.session_token.is_empty());
                assert_ne!(sc.session_token, "1:2:deadbeef01234567");
            }
            other => panic!("expected SessionChanged, got {other:?}"),
        }
    }

    // B. Mid-stream `/clear` (new path appended to `<agent>.transcripts`, even
    //    with `bus: None`!) wakes via OS watch and emits `session_changed` + EOF.
    {
        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        let tok1 = match read_frame(&mut r).unwrap() {
            TranscriptStreamFrame::Session(s) => s.session_token,
            other => panic!("expected session, got {other:?}"),
        };
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        let tx2 = dir.path().join("sess-2.jsonl");
        append_lines(
            &tx2,
            &[claude_user_line(
                "u2",
                "fresh after clear",
                "2026-08-01T12:01:00Z",
            )],
        );
        register_transcript(&svc, "worker", "claude", &tx2);

        let rest = read_all_frames(&mut r);
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::SessionChanged(sc)) if sc.session_token != tok1
            ),
            "expected SessionChanged after /clear, got {rest:?}"
        );
    }

    // C. Mid-stream in-place truncation emits `session_changed` + EOF.
    {
        let tx2 = dir.path().join("sess-2.jsonl");
        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        fs::write(&tx2, "").unwrap();
        let rest = read_all_frames(&mut r);
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert!(
            matches!(rest.last(), Some(TranscriptStreamFrame::SessionChanged(_))),
            "expected SessionChanged on truncate, got {rest:?}"
        );
    }

    // D. Mid-stream symlink replacement of the transcript path emits `refused` + EOF.
    {
        let tx3 = dir.path().join("sess-3.jsonl");
        append_lines(
            &tx3,
            &[claude_user_line(
                "u3",
                "before symlink",
                "2026-08-01T12:02:00Z",
            )],
        );
        register_transcript(&svc, "worker", "claude", &tx3);

        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        // Atomic symlink replacement (POSIX `symlink` + `rename` with zero
        // missing-file window) must deterministically yield `refused`.
        let tmp_link = dir.path().join("sess-c-link.tmp");
        symlink(&tx1, &tmp_link).unwrap();
        fs::rename(&tmp_link, &tx3).unwrap();
        let rest = read_all_frames(&mut r);
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::Error(e)) if e.code == "refused"
            ),
            "expected refused error on mid-stream symlink swap, got {rest:?}"
        );
    }

    // E. Mid-stream removal of the active transcript file deterministically yields `not_found`.
    {
        let tx4 = dir.path().join("sess-d.jsonl");
        append_lines(
            &tx4,
            &[claude_user_line(
                "u4",
                "before remove",
                "2026-08-01T12:03:00Z",
            )],
        );
        register_transcript(&svc, "worker", "claude", &tx4);

        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        fs::remove_file(&tx4).unwrap();
        let rest = read_all_frames(&mut r);
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::Error(e)) if e.code == "not_found"
            ),
            "expected not_found error on mid-stream removal, got {rest:?}"
        );
    }

    // F. Mid-stream rename-away of the active transcript file deterministically yields `not_found`.
    {
        let tx5 = dir.path().join("sess-e.jsonl");
        let tx5_moved = dir.path().join("sess-e.jsonl.moved");
        append_lines(
            &tx5,
            &[claude_user_line(
                "u5",
                "before rename away",
                "2026-08-01T12:04:00Z",
            )],
        );
        register_transcript(&svc, "worker", "claude", &tx5);

        let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        fs::rename(&tx5, &tx5_moved).unwrap();
        let rest = read_all_frames(&mut r);
        if let Some(cb) = resolved.on_close {
            cb("eof", Duration::from_millis(1));
        }
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::Error(e)) if e.code == "not_found"
            ),
            "expected not_found error on mid-stream rename-away, got {rest:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 7. Slow-reader lossless backpressure + deterministic teardown on close/stop
// ---------------------------------------------------------------------------

#[test]
fn slow_reader_backpressure_is_lossless_and_close_joins_cleanly() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_path = dir.path().join("sess-bp.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line("u0", "seed", "2026-08-01T12:00:00Z")],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let (bp_tx, bp_rx) = mpsc::sync_channel::<()>(1);
    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true)
        .with_tailer_hooks(TailerTestHooks {
            on_backpressure: Some(Arc::new(move || {
                let _ = bp_tx.try_send(());
            })),
            ..Default::default()
        });
    let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s = resolved.stream;
    set_sock_rcvbuf(&s, 4096);
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let mut r = BufReader::new(s);
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Event(_))
    ));

    // Hold client reads back while appending >750 KiB of events (exceeding both
    // kernel socketpair buffering and OUT_HIGH_WATER = 128 KiB), and assert the
    // tailer ACTUALLY paused under OUT_HIGH_WATER before resuming reads!
    let count = 420usize;
    let pad = "P".repeat(1800);
    let mut batch = Vec::with_capacity(count);
    for i in 1..=count {
        batch.push(claude_assistant_line(
            &format!("a{i}"),
            &format!("a{}", i - 1),
            &format!("msg-{i:04}-{pad}"),
            "2026-08-01T12:00:01Z",
        ));
    }
    append_lines(&tx_path, &batch);

    bp_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("tailer did not pause under OUT_HIGH_WATER while client was held back");

    // Resume reading -> EVERY single event must arrive in strict order, zero drops!
    let mut seen = 0usize;
    while seen < count {
        let frame = read_frame(&mut r).expect("stream ended early under backpressure");
        if let TranscriptStreamFrame::Event(m) = frame
            && m["kind"] == "say"
        {
            seen += 1;
            let text = m["say"]["text"].as_str().unwrap();
            let want_prefix = format!("msg-{seen:04}-");
            assert!(
                text.starts_with(&want_prefix),
                "out-of-order or dropped event at {seen}: got {:.30}",
                text
            );
        }
    }
    assert_eq!(seen, count);

    // Client disconnect + `on_close` must stop and join the tailer thread immediately.
    drop(r);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let on_close = resolved.on_close.unwrap();
    std::thread::spawn(move || {
        on_close("peer_closed", Duration::from_millis(1));
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("tailer thread did not stop and join promptly on close");

    // Also exercise slow-reader backpressure end-to-end through the real local
    // `stream.sock` splice (`splice_local_stream` + `BusServiceResolver`).
    let bus_dir = short_tempdir();
    let sock_path = stream_socket_path(bus_dir.path());
    let (local_bp_tx, local_bp_rx) = mpsc::sync_channel::<()>(1);
    let (local_s2c_tx, local_s2c_rx) = mpsc::sync_channel::<()>(1);
    let local_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&svc)).with_tailer_hooks(
            TailerTestHooks {
                on_backpressure: Some(Arc::new(move || {
                    let _ = local_bp_tx.try_send(());
                })),
                ..Default::default()
            },
        ),
    );
    let mut srv = StreamServer::start_with_local_hooks(
        &sock_path,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: bus_dir.path().to_path_buf(),
            connect: make_connector(bus_dir.path().to_path_buf(), "hub".into()),
            serve_target: false,
            resolver: Some(local_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        LocalStreamTestHooks {
            on_s2c_full: Some(Arc::new(move || {
                let _ = local_s2c_tx.try_send(());
            })),
            client_sndbuf: Some(4096),
            ..Default::default()
        },
    )
    .unwrap();

    // Dial local `stream.sock` without reading any frames yet: the >750 KiB
    // existing transcript must saturate both the local splice (`s2c >= 64 KiB`)
    // and the tailer (`out >= OUT_HIGH_WATER`) before the client reads!
    let start = start_line_bytes(&TranscriptStreamStart::default());
    let (rep, local_sock) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
    assert_eq!(rep["ok"], true, "{rep}");
    set_sock_rcvbuf(&local_sock, 4096);
    local_s2c_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local splice never hit s2c BUF_CAP under paused client");
    local_bp_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("tailer behind local splice never paused under OUT_HIGH_WATER");

    let mut local_r = BufReader::new(local_sock);
    assert!(matches!(
        read_frame(&mut local_r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    let mut local_seen = 0usize;
    while local_seen < count {
        let frame = read_frame(&mut local_r).expect("local spliced stream ended early");
        if let TranscriptStreamFrame::Event(m) = frame
            && m["kind"] == "say"
        {
            local_seen += 1;
            let text = m["say"]["text"].as_str().unwrap();
            let want_prefix = format!("msg-{local_seen:04}-");
            assert!(
                text.starts_with(&want_prefix),
                "local splice out-of-order/dropped at {local_seen}: got {:.30}",
                text
            );
        }
    }
    assert_eq!(local_seen, count);
    drop(local_r);
    srv.stop();
}

// ---------------------------------------------------------------------------
// 8. Remote CLI `agent transcript NAME@HOST` (paged + `--follow`) over real bus
// ---------------------------------------------------------------------------

#[test]
fn remote_cli_transcript_paged_and_follow_over_bus_and_local_keeps_full_shape() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let hub_data = short_tempdir();
    let leaf_data = short_tempdir();
    let (hub_cfg, hub_store, hub_termd, hub_svc) = make_svc(hub_data.path(), "hub");
    let leaf_cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: leaf_data
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        log_dir: leaf_data.path().join("logs").to_string_lossy().into_owned(),
        state_dir: leaf_data
            .path()
            .join("state")
            .to_string_lossy()
            .into_owned(),
        session_prefix: "agent-".into(),
        host: "leaf".into(),
        ..Default::default()
    };
    leaf_cfg.ensure_dirs().unwrap();

    let hub_bus_dir = PathBuf::from(hub_cfg.bus_dir());
    let leaf_bus_dir = PathBuf::from(leaf_cfg.bus_dir());
    let Some((hub_d, leaf_d)) = start_bus_pair_in(&hub_bus_dir, &leaf_bus_dir) else {
        return;
    };
    create_live_agent(&hub_store, &hub_termd, "worker", "claude");

    let tx_path = hub_data.path().join("sess-cli.jsonl");
    let cli_secret = make_fake_gh_token("CliRemote0123456789abcde");
    let big_tool_out = "Z".repeat(MAX_RPC_TOOL_BYTES + 2048);
    append_lines(
        &tx_path,
        &[
            serde_json::json!({
                "type": "user",
                "uuid": "u1",
                "sessionId": "sess-cli",
                "cwd": "/home/user/hub-only-cwd",
                "timestamp": "2026-08-01T12:00:00Z",
                "message": {"role": "user", "content": format!("secret {cli_secret}")},
            }),
            serde_json::json!({
                "type": "assistant",
                "uuid": "a1",
                "parentUuid": "u1",
                "sessionId": "sess-cli",
                "timestamp": "2026-08-01T12:00:01Z",
                "message": {"role": "assistant", "content": [
                    {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "echo ok"}},
                ]},
            }),
            serde_json::json!({
                "type": "user",
                "uuid": "u2",
                "parentUuid": "a1",
                "sessionId": "sess-cli",
                "timestamp": "2026-08-01T12:00:02Z",
                "toolUseResult": {"structured_marker": "LOCAL_FULL_ONLY"},
                "message": {"role": "user", "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t1",
                    "content": big_tool_out,
                }]},
            }),
        ],
    );
    register_transcript(&hub_svc, "worker", "claude", &tx_path);

    // Wait for leaf <-> hub TLS link before declaring RPC + streams.
    agent_base::await_::until("leaf linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    // Start hub RPC server (OP_TRANSCRIPT) + StreamServer + alive tokens.
    let hub_conn = connect_local(&hub_bus_dir, "hub").unwrap();
    let leaf_conn = connect_local(&leaf_bus_dir, "leaf").unwrap();
    let mut tx_serves_sub = leaf_conn
        .follow_alive(&subject_serves("hub", OP_TRANSCRIPT))
        .unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let (hub_rpc_ctx, _) = make_ctx(hub_cfg.clone(), Some(Arc::clone(&hub_store)));
    let handler =
        Arc::new(bus_handler_with(&hub_rpc_ctx, Arc::clone(&hub_svc)).expect("bus handler"));
    let rpc = serve_rpc(&hub_conn, "hub", handler, &[OP_TRANSCRIPT]).unwrap();
    let _hub_tx_serves = hub_conn
        .declare_alive(&subject_serves("hub", OP_TRANSCRIPT))
        .unwrap();
    hub_conn.flush().unwrap();
    // Wait event-driven for hub's OP_TRANSCRIPT route to propagate to leaf.
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "serves/transcript did not cross link");
        let msg = tx_serves_sub.next_msg(rem).expect("serves/transcript up");
        if !msg.is_delete() {
            break;
        }
    }
    drop(tx_serves_sub);
    leaf_conn.close();

    let hub_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&hub_svc))
            .with_serve_remote_transcript(true)
            .with_bus(hub_conn.clone()),
    );
    let hub_sock = stream_socket_path(&hub_bus_dir);
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: hub_bus_dir.clone(),
            connect: make_connector(hub_bus_dir.clone(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let leaf_sock = stream_socket_path(&leaf_bus_dir);
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: leaf_bus_dir.clone(),
            connect: make_connector(leaf_bus_dir.clone(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    // Wait event-driven on leaf's watch_links for hub to be online and serving streams.
    let mut w_sock = UnixStream::connect(&leaf_sock).unwrap();
    w_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    w_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(w_sock);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up for CLI test",
    );

    let (leaf_ctx, _) = make_ctx(leaf_cfg.clone(), None);

    // 1) Remote `--requests` is refused clearly.
    let mut out = Vec::new();
    let err = run_transcript(
        &leaf_ctx,
        &TranscriptArgs {
            follow: false,
            from: -1,
            requests: true,
            talk: false,
            results: "whole".into(),
            scrub: false,
            until: -1,
            args: vec!["worker@hub".into()],
        },
        &mut out,
        None,
        Intervals::default(),
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("request blobs"),
        "expected requests refusal: {err:#}"
    );

    // 2) Remote paged read `agent transcript worker@hub`: bounded + scrubbed + no host path.
    out.clear();
    run_transcript(
        &leaf_ctx,
        &TranscriptArgs {
            follow: false,
            from: -1,
            requests: false,
            talk: false,
            results: "whole".into(),
            scrub: false,
            until: -1,
            args: vec!["worker@hub".into()],
        },
        &mut out,
        None,
        Intervals::default(),
    )
    .unwrap();
    let paged_str = String::from_utf8(out.clone()).unwrap();
    let paged_lines: Vec<serde_json::Value> = paged_str
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(paged_lines[0]["type"], "session");
    assert_eq!(paged_lines[0]["scrubbed"], true);
    assert!(paged_lines[0].get("path").is_none());
    assert!(paged_lines[0].get("cwd").is_none());
    assert!(
        !paged_str.contains(&cli_secret),
        "remote paged read leaked secret"
    );
    assert!(
        !paged_str.contains("LOCAL_FULL_ONLY"),
        "remote must drop structured copy"
    );
    assert!(
        !paged_str.contains("/home/user/hub-only-cwd"),
        "remote must omit full host cwd path"
    );
    assert!(
        paged_str.contains("... [truncated "),
        "remote must cap tool output"
    );

    // 3) Local read `agent transcript worker` on `hub` STILL keeps its full shape!
    let (hub_ctx, _) = make_ctx(hub_cfg, Some(Arc::clone(&hub_store)));
    let mut local_out = Vec::new();
    run_transcript(
        &hub_ctx,
        &TranscriptArgs {
            follow: false,
            from: -1,
            requests: false,
            talk: false,
            results: "whole".into(),
            scrub: false,
            until: -1,
            args: vec!["worker".into()],
        },
        &mut local_out,
        None,
        Intervals::default(),
    )
    .unwrap();
    let local_str = String::from_utf8(local_out).unwrap();
    assert!(
        local_str.contains("LOCAL_FULL_ONLY"),
        "local read must keep structured copy"
    );
    assert!(
        local_str.contains("/home/user/hub-only-cwd"),
        "local read must keep cwd"
    );
    assert!(
        local_str.contains(&big_tool_out),
        "local read must keep uncapped tool output"
    );

    // 4) Remote `agent transcript worker@hub --follow` receives live appended event
    //    and exits `Ok(())` cleanly on agent `ended`!
    let (seen_tx, seen_rx) = mpsc::sync_channel::<()>(1);
    struct NotifyWriter {
        buf: Vec<u8>,
        notified: bool,
        tx: mpsc::SyncSender<()>,
    }
    impl Write for NotifyWriter {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            self.buf.extend_from_slice(data);
            if !self.notified && self.buf.windows(10).any(|w| w == b"\"type\":\"ev") {
                self.notified = true;
                let _ = self.tx.try_send(());
            }
            Ok(data.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let follow_cfg = leaf_cfg;
    let follow_thread = std::thread::spawn(move || {
        let (fctx, _) = make_ctx(follow_cfg, None);
        let mut w = NotifyWriter {
            buf: Vec::new(),
            notified: false,
            tx: seen_tx,
        };
        let res = run_transcript(
            &fctx,
            &TranscriptArgs {
                follow: true,
                from: -1,
                requests: false,
                talk: false,
                results: "whole".into(),
                scrub: false,
                until: -1,
                args: vec!["worker@hub".into()],
            },
            &mut w,
            None,
            Intervals::default(),
        );
        (res, String::from_utf8(w.buf).unwrap())
    });

    // Wait for initial history event to arrive on the follower before appending live!
    seen_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("remote --follow never received initial event");
    let live_secret = make_fake_gh_token("CliFollow0123456789abcde");
    append_lines(
        &tx_path,
        &[claude_assistant_line(
            "a-live",
            "u2",
            &format!("follow-live {live_secret}"),
            "2026-08-01T12:00:05Z",
        )],
    );
    set_state(&hub_store, "worker", STATE_KEY_STATUS, "ended");
    publish_status(
        &hub_conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "worker".into(),
            status: "ended".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    hub_conn.flush().unwrap();

    let (follow_res, follow_out) = follow_thread.join().unwrap();
    follow_res.expect("remote --follow must exit cleanly on End");
    assert!(
        follow_out.contains("follow-live"),
        "missing live event: {follow_out}"
    );
    assert!(
        !follow_out.contains(&live_secret),
        "remote --follow leaked secret"
    );
    assert!(
        !follow_out.contains("LOCAL_FULL_ONLY"),
        "remote --follow must drop structured copy"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    rpc.stop();
    hub_conn.close();
    leaf_d.shutdown();
    hub_d.shutdown();
}

// ---------------------------------------------------------------------------
// 9. Remote CLI `--follow` auto-reconnect via watch_links + MAX_IMMEDIATE_REDIALS
// ---------------------------------------------------------------------------

#[test]
fn remote_cli_follow_reconnects_with_cursor_and_enforces_immediate_bound() {
    // --- Case A: bare EOF + link down -> waits on watch_links -> redials with (last_at, session_token) ---
    {
        let dir = short_tempdir();
        let sock_path = dir.path().join("stream.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();

        let (link_up_tx, link_up_rx) = mpsc::sync_channel::<()>(1);
        let (drop_done_tx, drop_done_rx) = mpsc::sync_channel::<()>(1);
        let dial_starts = Arc::new(Mutex::new(Vec::<TranscriptStreamStart>::new()));
        let dial_starts_srv = Arc::clone(&dial_starts);

        let srv_handle = std::thread::spawn(move || {
            let mut watch_stream: Option<UnixStream> = None;
            let mut dial_count = 0usize;
            while dial_count < 2 {
                let (mut conn, _) = listener.accept().unwrap();
                conn.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
                let mut hdr = Vec::new();
                let mut b = [0u8; 1];
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    hdr.push(b[0]);
                }
                let req: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
                if req["op"] == "watch_links" {
                    conn.write_all(
                        b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                    )
                    .unwrap();
                    watch_stream = Some(conn);
                    continue;
                }
                assert_eq!(req["op"], "dial");
                assert_eq!(req["service"], "transcript/worker");
                // Read pipelined TranscriptStreamStart line.
                let mut start_line = Vec::new();
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    start_line.push(b[0]);
                }
                let start: TranscriptStreamStart = serde_json::from_slice(&start_line).unwrap();
                dial_starts_srv.lock().unwrap().push(start);
                conn.write_all(b"{\"ok\":true}\n").unwrap();
                dial_count += 1;

                if dial_count == 1 {
                    // Send session + 2 events (1 non-provisional at=120 + 1 provisional at=200),
                    // then emit link down on watch_links and drop with bare EOF!
                    conn.write_all(
                        concat!(
                            "{\"type\":\"session\",\"session_id\":\"s1\",\"harness\":\"claude\",\"session_token\":\"tok-v1\",\"scrubbed\":true}\n",
                            "{\"type\":\"event\",\"seq\":1,\"at\":120,\"kind\":\"prompt\",\"text\":\"hello\"}\n",
                            "{\"type\":\"event\",\"seq\":2,\"at\":200,\"kind\":\"say\",\"id\":\"p1#final\",\"say\":{\"text\":\"draft\",\"provisional\":true}}\n",
                            "{\"type\":\"session\",\"session_id\":\"s1\",\"harness\":\"claude\",\"session_token\":\"tok-v2-prov\",\"scrubbed\":true}\n",
                        )
                        .as_bytes(),
                    )
                    .unwrap();
                    if let Some(ref mut ws) = watch_stream {
                        ws.write_all(
                            b"{\"ev\":\"link\",\"host\":\"hub\",\"up\":false,\"reason\":\"host_offline\",\"ver\":2}\n",
                        )
                        .unwrap();
                    }
                    drop(conn);
                    let _ = drop_done_tx.send(());
                    // Wait for test main thread to release `link up`, verifying client parked!
                    link_up_rx.recv_timeout(TEST_TIMEOUT).unwrap();
                    if let Some(ref mut ws) = watch_stream {
                        ws.write_all(b"{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":3}\n")
                            .unwrap();
                    }
                } else {
                    // Second dial: send post-reconnect event and clean `end` frame!
                    conn.write_all(
                        concat!(
                            "{\"type\":\"session\",\"session_id\":\"s1\",\"harness\":\"claude\",\"session_token\":\"tok-v2-prov\",\"scrubbed\":true}\n",
                            "{\"type\":\"event\",\"seq\":2,\"at\":200,\"op\":\"update\",\"kind\":\"say\",\"id\":\"p1#final\",\"text\":\"draft\"}\n",
                            "{\"type\":\"end\",\"reason\":\"ended\"}\n",
                        )
                        .as_bytes(),
                    )
                    .unwrap();
                    drop(conn);
                }
            }
        });

        let (ctx, _err_buf, notice_rx) = make_ctx_with_notice_barrier(
            agent_base::config::Config::default(),
            None,
            "waiting for hub link up",
        );
        let bctx = Context::background();
        let target = AgentRef::new("worker", "hub");
        let opts = StreamOptions {
            from: -1,
            until: -1,
            follow: true,
            requests: false,
            reader_gone: None,
            intervals: Intervals::default(),
            shape: Shape {
                talk: false,
                results: Results::Whole,
                scrub: true,
                rpc_bounded: true,
            },
        };

        let bus_dir = dir.path().to_path_buf();
        let sock_cl = sock_path.clone();
        let cli_handle = std::thread::spawn(move || {
            let mut out = Vec::new();
            let res = run_remote_transcript_follow_on_sock(
                &ctx, &bctx, &target, &opts, &bus_dir, &sock_cl, &mut out, None,
            );
            (res, String::from_utf8(out).unwrap())
        });

        drop_done_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        // Wait deterministically on the stderr notice barrier (proving client entered watch_links wait).
        notice_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("never entered link wait");
        // Still only 1 dial while link is down!
        assert_eq!(dial_starts.lock().unwrap().len(), 1);

        // Bring link back up -> client immediately redials with `(last_at=120, last_seq=1, session_token="tok-v2-prov")`!
        link_up_tx.send(()).unwrap();
        let (res, out_str) = cli_handle.join().unwrap();
        srv_handle.join().unwrap();
        res.expect("follow must complete cleanly after reconnect + end");

        let starts = dial_starts.lock().unwrap();
        assert_eq!(starts.len(), 2);
        assert_eq!(starts[0].from, -1);
        assert_eq!(starts[0].from_seq, -1);
        assert_eq!(starts[0].session_token, "");
        assert_eq!(
            starts[1].from, 120,
            "must resume from last NON-provisional event at=120, not provisional at=200"
        );
        assert_eq!(
            starts[1].from_seq, 1,
            "must carry last non-provisional event seq=1 for exact mid-line resume"
        );
        assert_eq!(starts[1].session_token, "tok-v2-prov");

        let out_lines: Vec<serde_json::Value> = out_str
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let events: Vec<&serde_json::Value> =
            out_lines.iter().filter(|v| v["type"] == "event").collect();
        assert_eq!(
            events.len(),
            3,
            "expected 3 events across reconnect: {events:?}"
        );
        assert_eq!(events[2]["op"], "update");
    }

    // --- Case B: immediate failure bound while link stays up (`MAX_IMMEDIATE_REDIALS`) ---
    {
        let dir = short_tempdir();
        let sock_path = dir.path().join("stream.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let dials = Arc::new(AtomicUsize::new(0));
        let dials_srv = Arc::clone(&dials);
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);

        let srv_handle = std::thread::spawn(move || {
            let mut _watch_keep = None;
            let expected_dials = 2 + MAX_IMMEDIATE_REDIALS as usize;
            while dials_srv.load(Ordering::SeqCst) < expected_dials {
                let (mut conn, _) = listener.accept().unwrap();
                let mut hdr = Vec::new();
                let mut b = [0u8; 1];
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    hdr.push(b[0]);
                }
                let req: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
                if req["op"] == "watch_links" {
                    conn.write_all(
                        b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                    )
                    .unwrap();
                    _watch_keep = Some(conn);
                    continue;
                }
                // Drain pipelined start line, reply ok, emit a repeated opening
                // `session` frame with the SAME token (zero new events, zero
                // token progress on redials 2..N), then close with bare EOF!
                // First dial advances `session_token` from "" -> "tok-same" (1
                // progress step), then subsequent dials make NO progress and
                // must hit `MAX_IMMEDIATE_REDIALS` (L4)!
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                }
                conn.write_all(b"{\"ok\":true}\n").unwrap();
                conn.write_all(
                    b"{\"type\":\"session\",\"session_id\":\"s1\",\"harness\":\"claude\",\"session_token\":\"tok-same\",\"scrubbed\":true}\n",
                )
                .unwrap();
                dials_srv.fetch_add(1, Ordering::SeqCst);
                drop(conn);
            }
            // Keep `watch_links` open until the client has observed the bound
            // failure so closing `_watch_keep` never looks like a bus restart!
            let _ = done_rx.recv_timeout(TEST_TIMEOUT);
        });

        let (ctx, err_buf) = make_ctx(agent_base::config::Config::default(), None);
        let bctx = Context::background();
        let target = AgentRef::new("worker", "hub");
        let opts = StreamOptions {
            from: -1,
            until: -1,
            follow: true,
            requests: false,
            reader_gone: None,
            intervals: Intervals::default(),
            shape: Shape {
                talk: false,
                results: Results::Whole,
                scrub: true,
                rpc_bounded: true,
            },
        };

        let mut out = Vec::new();
        let err = run_remote_transcript_follow_on_sock(
            &ctx,
            &bctx,
            &target,
            &opts,
            dir.path(),
            &sock_path,
            &mut out,
            None,
        )
        .unwrap_err();
        let _ = done_tx.send(());
        srv_handle.join().unwrap();

        assert!(
            format!("{err:#}").contains("immediate reconnect limit"),
            "expected immediate reconnect limit error: {err:#}"
        );
        // Dial 1 sets session_token "" -> "tok-same" (progress, resets count to 0),
        // then MAX_IMMEDIATE_REDIALS redials re-receive the SAME "tok-same" with
        // no new events (zero progress) -> hits limit on the next EOF!
        let want_dials = 2 + MAX_IMMEDIATE_REDIALS as usize;
        assert_eq!(
            dials.load(Ordering::SeqCst),
            want_dials,
            "must stop after 1 token-setting dial + 1 stalled dial + MAX_IMMEDIATE_REDIALS"
        );
        let stderr_text = String::from_utf8(err_buf.lock().unwrap().clone()).unwrap();
        let reconnect_lines = stderr_text
            .lines()
            .filter(|l| l.contains("reconnected"))
            .count();
        assert_eq!(
            reconnect_lines,
            1 + MAX_IMMEDIATE_REDIALS as usize,
            "expected one stderr line per immediate reconnect: {stderr_text:?}"
        );
    }

    // --- Case C: Ctrl-C (`bctx` cancel) while waiting on `watch_links` exits Ok(()) immediately ---
    {
        let dir = short_tempdir();
        let sock_path = dir.path().join("stream.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let srv_handle = std::thread::spawn(move || {
            let mut _watch_keep = None;
            loop {
                let (mut conn, _) = listener.accept().unwrap();
                let mut hdr = Vec::new();
                let mut b = [0u8; 1];
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    hdr.push(b[0]);
                }
                let req: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
                if req["op"] == "watch_links" {
                    conn.write_all(
                        b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                    )
                    .unwrap();
                    _watch_keep = Some(conn);
                    continue;
                }
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                }
                conn.write_all(b"{\"ok\":true}\n").unwrap();
                if let Some(ref mut ws) = _watch_keep {
                    ws.write_all(
                        b"{\"ev\":\"link\",\"host\":\"hub\",\"up\":false,\"reason\":\"host_offline\",\"ver\":2}\n",
                    )
                    .unwrap();
                }
                drop(conn);
                break;
            }
            let _ = done_rx.recv_timeout(TEST_TIMEOUT);
        });

        let (ctx, _err_buf, notice_rx) = make_ctx_with_notice_barrier(
            agent_base::config::Config::default(),
            None,
            "waiting for hub link up",
        );
        let (bctx, cancel) = Context::with_cancel(&Context::background());
        let target = AgentRef::new("worker", "hub");
        let opts = StreamOptions {
            from: -1,
            until: -1,
            follow: true,
            requests: false,
            reader_gone: None,
            intervals: Intervals::default(),
            shape: Shape {
                talk: false,
                results: Results::Whole,
                scrub: true,
                rpc_bounded: true,
            },
        };
        let bus_dir = dir.path().to_path_buf();
        let sock_cl = sock_path.clone();
        let cli_handle = std::thread::spawn(move || {
            let mut out = Vec::new();
            run_remote_transcript_follow_on_sock(
                &ctx, &bctx, &target, &opts, &bus_dir, &sock_cl, &mut out, None,
            )
        });

        notice_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("never entered watch_links wait");
        cancel.cancel();
        let res = cli_handle.join().unwrap();
        let _ = done_tx.send(());
        srv_handle.join().unwrap();
        res.expect("Ctrl-C during watch_links wait must exit Ok(()) cleanly");
    }

    // --- Case D (L5): Ctrl-C (`bctx` cancel) during a hanging dial reply exits Ok(()) immediately ---
    {
        let dir = short_tempdir();
        let sock_path = dir.path().join("stream.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let (dial_seen_tx, dial_seen_rx) = mpsc::sync_channel::<()>(1);
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let srv_handle = std::thread::spawn(move || {
            let mut _watch_keep = None;
            let mut _dial_keep = None;
            loop {
                let (mut conn, _) = listener.accept().unwrap();
                let mut hdr = Vec::new();
                let mut b = [0u8; 1];
                loop {
                    conn.read_exact(&mut b).unwrap();
                    if b[0] == b'\n' {
                        break;
                    }
                    hdr.push(b[0]);
                }
                let req: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
                if req["op"] == "watch_links" {
                    conn.write_all(
                        b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                    )
                    .unwrap();
                    _watch_keep = Some(conn);
                    continue;
                }
                // Accept the dial request and intentionally NEVER reply — client
                // must abort immediately when `bctx` is cancelled!
                _dial_keep = Some(conn);
                let _ = dial_seen_tx.send(());
                break;
            }
            let _ = done_rx.recv_timeout(TEST_TIMEOUT);
        });

        let (ctx, _) = make_ctx(agent_base::config::Config::default(), None);
        let (bctx, cancel) = Context::with_cancel(&Context::background());
        let target = AgentRef::new("worker", "hub");
        let opts = StreamOptions {
            from: -1,
            until: -1,
            follow: true,
            requests: false,
            reader_gone: None,
            intervals: Intervals::default(),
            shape: Shape {
                talk: false,
                results: Results::Whole,
                scrub: true,
                rpc_bounded: true,
            },
        };
        let bus_dir = dir.path().to_path_buf();
        let sock_cl = sock_path.clone();
        let cli_handle = std::thread::spawn(move || {
            let mut out = Vec::new();
            run_remote_transcript_follow_on_sock(
                &ctx, &bctx, &target, &opts, &bus_dir, &sock_cl, &mut out, None,
            )
        });

        dial_seen_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("mock server never received hanging dial");
        cancel.cancel();
        let res = cli_handle.join().unwrap();
        let _ = done_tx.send(());
        srv_handle.join().unwrap();
        res.expect("Ctrl-C during hanging dial reply must exit Ok(()) immediately");
    }
}

// ---------------------------------------------------------------------------
// 10. B1: Exact `(at, seq)` mid-line resume against real tailer
// ---------------------------------------------------------------------------

#[test]
fn exact_at_seq_resume_mid_line_against_real_tailer() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_path = dir.path().join("sess-midline.jsonl");

    // Line 1: prompt (1 event)
    // Line 2: ONE assistant JSONL line with 3 content blocks (`thinking`,
    //         `tool_use`, `text`) producing 3 events that share ONE `at` offset
    //         and have sequential `seq` values (`s0 < s1 < s2`).
    // Line 3: follow-up prompt (1 event at a higher `at`)
    let multi_block_assistant = serde_json::json!({
        "type": "assistant",
        "uuid": "a-multi",
        "parentUuid": "u1",
        "promptId": "p1",
        "sessionId": "sess-midline",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {
            "role": "assistant",
            "stop_reason": "tool_use",
            "content": [
                {"type": "thinking", "thinking": "pondering carefully"},
                {"type": "tool_use", "id": "tu-1", "name": "Bash", "input": {"command": "echo hi"}},
                {"type": "text", "text": "after-tool-text"},
            ],
        },
    });
    append_lines(
        &tx_path,
        &[
            serde_json::json!({
                "type": "user",
                "uuid": "u1",
                "promptId": "p1",
                "sessionId": "sess-midline",
                "cwd": "/home/user/secret-repo",
                "timestamp": "2026-08-01T12:00:00Z",
                "message": {"role": "user", "content": "first prompt"},
            }),
            multi_block_assistant,
            serde_json::json!({
                "type": "user",
                "uuid": "u2",
                "parentUuid": "a-multi",
                "promptId": "p2",
                "sessionId": "sess-midline",
                "cwd": "/home/user/secret-repo",
                "timestamp": "2026-08-01T12:00:02Z",
                "message": {"role": "user", "content": "second prompt"},
            }),
        ],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true);

    // Stream 1: read Session, Line 1, then ONLY the FIRST event of multi-event
    // Line 2, and cut the stream immediately mid-line!
    let resolved1 = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s1 = resolved1.stream;
    s1.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s1.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let mut r1 = BufReader::new(s1);
    let session_token = match read_frame(&mut r1).expect("opening session") {
        TranscriptStreamFrame::Session(s) => s.session_token,
        other => panic!("expected opening session, got {other:?}"),
    };
    let ev_u1 = match read_frame(&mut r1).expect("u1 prompt") {
        TranscriptStreamFrame::Event(m) => m,
        other => panic!("expected u1 event, got {other:?}"),
    };
    assert_eq!(ev_u1["kind"], "prompt");
    let ev_mid0 = match read_frame(&mut r1).expect("first event of multi-event line") {
        TranscriptStreamFrame::Event(m) => m,
        other => panic!("expected first event of multi-event line, got {other:?}"),
    };
    assert_eq!(
        ev_mid0["kind"], "think",
        "first block should be think: {ev_mid0:?}"
    );
    let line2_at = ev_mid0["at"].as_i64().unwrap();
    let line2_s0 = ev_mid0["seq"].as_i64().unwrap();
    assert!(line2_at > ev_u1["at"].as_i64().unwrap());

    // Cut stream 1 mid-line (drop socket + close hook joins tailer).
    drop(r1);
    resolved1.on_close.unwrap()("peer_closed", Duration::from_millis(1));

    // Stream 2: reconnect with `(from: line2_at, from_seq: line2_s0, session_token)`
    // against the REAL tailer -> must deliver ONLY the remaining 2 events of
    // Line 2 (`tool`, `say`) + Line 3 (`prompt`), with ZERO loss and ZERO dups!
    set_state(&store, "worker", STATE_KEY_STATUS, "ended");
    let resolved2 = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s2 = resolved2.stream;
    s2.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s2.write_all(&start_line_bytes(&TranscriptStreamStart {
        from: line2_at,
        from_seq: line2_s0,
        session_token: session_token.clone(),
        ..Default::default()
    }))
    .unwrap();
    let mut r2 = BufReader::new(s2);
    let frames2 = read_all_frames(&mut r2);
    resolved2.on_close.unwrap()("eof", Duration::from_millis(1));

    let events2: Vec<&serde_json::Map<String, serde_json::Value>> = frames2
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(m),
            _ => None,
        })
        .collect();
    assert_eq!(
        events2.len(),
        3,
        "expected exact 3 remaining events (tool, say, u2 prompt), got: {events2:?}"
    );
    assert_eq!(events2[0]["kind"], "tool");
    assert_eq!(events2[0]["at"].as_i64(), Some(line2_at));
    assert!(events2[0]["seq"].as_i64().unwrap() > line2_s0);
    assert_eq!(events2[1]["kind"], "say");
    assert_eq!(events2[1]["at"].as_i64(), Some(line2_at));
    assert_eq!(events2[1]["say"]["text"], "after-tool-text");
    assert!(events2[1]["seq"].as_i64().unwrap() > events2[0]["seq"].as_i64().unwrap());
    assert_eq!(events2[2]["kind"], "prompt");
    assert!(events2[2]["at"].as_i64().unwrap() > line2_at);
    assert!(
        matches!(frames2.last(), Some(TranscriptStreamFrame::End(_))),
        "expected End frame at close: {frames2:?}"
    );

    // Whole-line resume (`from_seq: -1`, matching OP_TRANSCRIPT's `next_from`)
    // skips ALL 3 events at `line2_at` and yields only Line 3 (`prompt`).
    let resolved3 = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s3 = resolved3.stream;
    s3.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s3.write_all(&start_line_bytes(&TranscriptStreamStart {
        from: line2_at,
        from_seq: -1,
        session_token,
        ..Default::default()
    }))
    .unwrap();
    let mut r3 = BufReader::new(s3);
    let frames3 = read_all_frames(&mut r3);
    resolved3.on_close.unwrap()("eof", Duration::from_millis(1));
    let events3: Vec<&serde_json::Map<String, serde_json::Value>> = frames3
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(m),
            _ => None,
        })
        .collect();
    assert_eq!(
        events3.len(),
        1,
        "whole-line skip should leave only u2: {events3:?}"
    );
    assert_eq!(events3[0]["kind"], "prompt");

    // Validation: `from_seq < -1` and `from < 0 && from_seq >= 0` both return `bad_request`.
    for bad in [
        TranscriptStreamStart {
            from: line2_at,
            from_seq: -2,
            ..Default::default()
        },
        TranscriptStreamStart {
            from: -1,
            from_seq: 0,
            ..Default::default()
        },
    ] {
        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut sb = res.stream;
        sb.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        sb.write_all(&start_line_bytes(&bad)).unwrap();
        let mut rb = BufReader::new(sb);
        let f = read_all_frames(&mut rb);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                f.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "bad_request"
            ),
            "expected bad_request for {bad:?}, got {f:?}"
        );
    }

    // Claude prompt rewind line mid-cut: append an assistant reply (`a2-branch`)
    // under `u2`, then a rewound user prompt (`u-rewind`, branching off `a-multi`)
    // so the rewind line emits `[add prompt u-rewind, update abandoned u2, update
    // abandoned a2-branch]` all sharing one `at` and strictly increasing `seq`s.
    // Cutting right after `rewind_s0` and resuming at `(rewind_at, rewind_s0)`
    // must deliver ONLY the remaining slim abandon updates with zero loss or dups!
    append_lines(
        &tx_path,
        &[
            serde_json::json!({
                "type": "assistant",
                "uuid": "a2-branch",
                "parentUuid": "u2",
                "promptId": "p2",
                "sessionId": "sess-midline",
                "timestamp": "2026-08-01T12:00:02Z",
                "message": {
                    "role": "assistant",
                    "stop_reason": "end_turn",
                    "content": [
                        {"type": "thinking", "thinking": "branch thought"},
                        {"type": "text", "text": "branch answer"},
                    ],
                },
            }),
            serde_json::json!({
                "type": "user",
                "uuid": "u-rewind",
                "parentUuid": "a-multi",
                "promptId": "p3",
                "sessionId": "sess-midline",
                "cwd": "/home/user/secret-repo",
                "timestamp": "2026-08-01T12:00:03Z",
                "message": {"role": "user", "content": "rewound branch"},
            }),
        ],
    );
    let full_rewind_frames = {
        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut sr = res.stream;
        sr.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        sr.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let frames = read_all_frames(&mut BufReader::new(sr));
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        frames
    };
    let all_rewind_events: Vec<&serde_json::Map<String, serde_json::Value>> = full_rewind_frames
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(m),
            _ => None,
        })
        .collect();
    let rewind_at = all_rewind_events.last().unwrap()["at"].as_i64().unwrap();
    let rewind_line_events: Vec<&serde_json::Map<String, serde_json::Value>> = all_rewind_events
        .iter()
        .copied()
        .filter(|m| m["at"].as_i64() == Some(rewind_at))
        .collect();
    assert!(
        rewind_line_events.len() >= 3,
        "rewind line should emit new prompt + >=2 abandon updates sharing at={rewind_at}: {rewind_line_events:?}"
    );
    let rewind_s0 = rewind_line_events[0]["seq"].as_i64().unwrap();

    // Resume mid-rewind-line right after `rewind_s0`!
    let res_rw = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s_rw = res_rw.stream;
    s_rw.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s_rw.write_all(&start_line_bytes(&TranscriptStreamStart {
        from: rewind_at,
        from_seq: rewind_s0,
        ..Default::default()
    }))
    .unwrap();
    let frames_rw = read_all_frames(&mut BufReader::new(s_rw));
    res_rw.on_close.unwrap()("eof", Duration::from_millis(1));
    let got_rw: Vec<&serde_json::Map<String, serde_json::Value>> = frames_rw
        .iter()
        .filter_map(|f| match f {
            TranscriptStreamFrame::Event(m) => Some(m),
            _ => None,
        })
        .collect();
    assert_eq!(
        got_rw,
        &rewind_line_events[1..],
        "mid-rewind-line resume must emit exact remaining slim abandon updates"
    );
    assert!(
        got_rw
            .iter()
            .all(|m| m["abandoned"] == true && m["op"] == "update"),
        "remaining rewind events must be slim abandon updates: {got_rw:?}"
    );
}

// ---------------------------------------------------------------------------
// 11. B2: `splice_local_stream` does not busy-spin when tailer closes behind paused client
// ---------------------------------------------------------------------------

#[test]
fn local_splice_paused_client_after_tailer_end_does_not_busy_spin() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_path = dir.path().join("sess-b2.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line("u0", "seed", "2026-08-01T12:00:00Z")],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let bus_dir = short_tempdir();
    let sock_path = stream_socket_path(bus_dir.path());
    let polls = Arc::new(AtomicUsize::new(0));
    let (s2c_full_tx, s2c_full_rx) = mpsc::sync_channel::<()>(1);
    let (slot_free_tx, slot_free_rx) = mpsc::sync_channel::<()>(1);
    let (tailer_exit_tx, tailer_exit_rx) = mpsc::sync_channel::<()>(1);

    let resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&svc)).with_tailer_hooks(
            TailerTestHooks {
                on_exit: Some(Arc::new(move || {
                    let _ = tailer_exit_tx.try_send(());
                })),
                // Match `svc_rcvbuf` on the tailer's `svc_end` so macOS XNU
                // (`unpst_sendspace = 8 KiB` default) lets the tailer flush the
                // remaining ~25 KiB + `End` into the socketpair and close `svc_end`
                // while `s2c` stays full behind the paused client.
                svc_sndbuf: Some(128 * 1024),
                ..Default::default()
            },
        ),
    );
    let mut srv = StreamServer::start_with_local_hooks(
        &sock_path,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: bus_dir.path().to_path_buf(),
            connect: make_connector(bus_dir.path().to_path_buf(), "hub".into()),
            serve_target: false,
            resolver: Some(resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        LocalStreamTestHooks {
            splice_polls: Some(Arc::clone(&polls)),
            on_s2c_full: Some(Arc::new(move || {
                let _ = s2c_full_tx.try_send(());
            })),
            // Keep `client` kernel buffer small so 90 KiB fills `s2c >= 64 KiB`
            // on both Linux and macOS, while `svc` buffer absorbs the remainder
            // + `End` so the tailer exits cleanly while the client is paused.
            client_sndbuf: Some(4096),
            svc_rcvbuf: Some(128 * 1024),
            on_slot_free: Some(Arc::new(move || {
                let _ = slot_free_tx.try_send(());
            })),
        },
    )
    .unwrap();

    let start = start_line_bytes(&TranscriptStreamStart::default());
    let (rep, sock) = dial_raw(&sock_path, "hub", "transcript/worker", &start);
    assert_eq!(rep["ok"], true, "{rep}");
    set_sock_rcvbuf(&sock, 4096);
    let mut r = BufReader::new(sock);
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Event(_))
    ));

    // Pause client reads, append ~90 KiB (> 64 KiB BUF_CAP + client socket buffer,
    // < 64 KiB + svc socket buffer) and mark agent ended so tailer writes all
    // events + `End` and closes `svc_end` while `s2c` is full.
    let count = 48usize;
    let pad = "B".repeat(1800);
    let mut batch = Vec::with_capacity(count);
    for i in 1..=count {
        batch.push(claude_assistant_line(
            &format!("b{i}"),
            &format!("b{}", i - 1),
            &format!("b2-{i:03}-{pad}"),
            "2026-08-01T12:00:01Z",
        ));
    }
    // The events are on disk before the agent reads as ended, or a late wake in between makes the
    // tailer end the stream without them. The blank line is the wake that shows it the end.
    append_lines(&tx_path, &batch);
    set_state(&store, "worker", STATE_KEY_STATUS, "ended");
    writeln!(OpenOptions::new().append(true).open(&tx_path).unwrap()).unwrap();

    s2c_full_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local splice never reached s2c >= 64 KiB");
    tailer_exit_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("tailer did not finish and close svc_end while client was paused");

    // Zero-sleep scheduler barrier: perform 20 real non-splice Unix socket
    // round-trips against the same StreamServer while the paused stream has
    // `s2c >= BUF_CAP` and a closed `svc` fd (POLLHUP). Without the B2 fix,
    // `splice_polls` explodes by tens of thousands; with B2 fixed, `s_fd = -1`
    // keeps it parked completely idle.
    let polls_before = polls.load(Ordering::SeqCst);
    for _ in 0..20 {
        let (r_echo, _) = dial_raw(&sock_path, "hub", "echo", &[]);
        assert_eq!(r_echo["code"], "local");
    }
    let polls_after = polls.load(Ordering::SeqCst);
    assert!(
        polls_after - polls_before <= 4,
        "splice_local_stream busy-spun while client paused and tailer closed: {} extra polls",
        polls_after - polls_before
    );

    // Resume client reads -> every single event + explicit `End` + EOF must arrive!
    let mut seen = 0usize;
    let mut saw_end = false;
    while let Some(frame) = read_frame(&mut r) {
        match frame {
            TranscriptStreamFrame::Event(m) if m["kind"] == "say" => {
                seen += 1;
                let text = m["say"]["text"].as_str().unwrap();
                let want = format!("b2-{seen:03}-");
                assert!(text.starts_with(&want), "mismatch at {seen}: {text:.24}");
            }
            TranscriptStreamFrame::End(_) => {
                saw_end = true;
            }
            _ => {}
        }
    }
    assert_eq!(seen, count, "every queued event must drain after resume");
    assert!(
        saw_end,
        "explicit End frame must arrive after queued events"
    );
    drop(r);
    slot_free_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local stream slot never freed after drain");
    srv.stop();
}

// ---------------------------------------------------------------------------
// 12. M1: Remote `transcript/<agent>` gated by `OP_TRANSCRIPT` in `--remote-ops`
// ---------------------------------------------------------------------------

#[test]
fn remote_transcript_stream_gated_by_op_transcript_in_remote_ops() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(pair) = start_bus_pair() else {
        return;
    };
    let hub_data = short_tempdir();
    let (_hub_cfg, hub_store, hub_termd, hub_svc) = make_svc(hub_data.path(), "hub");
    create_live_agent(&hub_store, &hub_termd, "worker", "claude");
    let tx_path = hub_data.path().join("sess-m1.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "u1",
            "gated check",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&hub_svc, "worker", "claude", &tx_path);

    let hub_conn = connect_local(&pair.hub_dir, "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let hub_sock = stream_socket_path(&pair.hub_dir);
    let leaf_sock = stream_socket_path(&pair.leaf_dir);

    // `serve_target: true` (OP_STREAM enabled), but `serve_remote_transcript: false`
    // (simulating `--remote-ops` containing `stream` without `transcript`).
    let hub_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&hub_svc))
            .with_bus(hub_conn.clone())
            .with_serve_remote_transcript(false),
    );
    let hub_resolver_dyn: Arc<dyn ServiceResolver> = hub_resolver.clone();
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: pair.hub_dir.clone(),
            connect: make_connector(pair.hub_dir.clone(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_resolver_dyn),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: pair.leaf_dir.clone(),
            connect: make_connector(pair.leaf_dir.clone(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let mut watch_s = UnixStream::connect(&leaf_sock).unwrap();
    watch_s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    watch_s.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_s);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    // Resolver itself returns `StreamErrorCode::NotReady` for remote callers
    // when `OP_TRANSCRIPT` is omitted from `--remote-ops` (M1).
    let direct_err = hub_resolver
        .connect("leaf", "transcript/worker")
        .err()
        .expect("resolver must refuse remote caller when OP_TRANSCRIPT is omitted");
    assert_eq!(
        direct_err.code,
        StreamErrorCode::NotReady,
        "resolver must report NotReady: {direct_err:?}"
    );
    assert!(
        direct_err.message.contains("transcript"),
        "expected helpful message: {}",
        direct_err.message
    );

    // Remote caller over real bus (`leaf` -> `hub`) MUST be refused loudly:
    // `StreamTarget` returns the resolver's `not_ready`, and `LinkTracker::clamp_error_to_gate`
    // clamps it to `refused` while `serves/stream` is up so remote followers fail
    // immediately with the message rather than parking on `watch_links` forever.
    let start = start_line_bytes(&TranscriptStreamStart::default());
    let (rep_remote, _) = dial_raw(&leaf_sock, "hub", "transcript/worker", &start);
    assert_eq!(
        rep_remote["ok"], false,
        "remote dial must be refused: {rep_remote}"
    );
    assert_eq!(
        rep_remote["code"], "refused",
        "LinkTracker clamps target NotReady to refused while serves/stream is up: {rep_remote}"
    );
    let msg = rep_remote["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("transcript"),
        "expected helpful message: {msg}"
    );

    // Local caller (`hub` -> `hub`) is unaffected and succeeds!
    let (rep_local, local_s) = dial_raw(&hub_sock, "hub", "transcript/worker", &start);
    assert_eq!(
        rep_local["ok"], true,
        "local dial must still succeed: {rep_local}"
    );
    let mut local_r = BufReader::new(local_s);
    assert!(matches!(
        read_frame(&mut local_r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut local_r),
        Some(TranscriptStreamFrame::Event(_))
    ));
    drop(local_r);

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_conn.close();
    pair.shutdown();
}

// ---------------------------------------------------------------------------
// 13. M2: Disconnect cleanup on real local AND remote `stream.sock` paths
// ---------------------------------------------------------------------------

#[test]
fn disconnect_cleanup_joins_tailer_and_frees_slot_local_and_remote() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(pair) = start_bus_pair() else {
        return;
    };
    let hub_data = short_tempdir();
    let (_hub_cfg, hub_store, hub_termd, hub_svc) = make_svc(hub_data.path(), "hub");
    create_live_agent(&hub_store, &hub_termd, "worker", "claude");
    let tx_path = hub_data.path().join("sess-disc.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "u1",
            "disconnect test",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&hub_svc, "worker", "claude", &tx_path);

    let hub_conn = connect_local(&pair.hub_dir, "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let hub_sock = stream_socket_path(&pair.hub_dir);
    let leaf_sock = stream_socket_path(&pair.leaf_dir);

    let (close_tx, close_rx) = mpsc::channel::<String>();
    let (tailer_exit_tx, tailer_exit_rx) = mpsc::channel::<()>();
    let (slot_free_tx, slot_free_rx) = mpsc::channel::<()>();

    let hub_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&hub_svc))
            .with_serve_remote_transcript(true)
            .with_bus(hub_conn.clone())
            .with_on_close_notify(Arc::new(move |why| {
                let _ = close_tx.send(why.to_string());
            }))
            .with_tailer_hooks(TailerTestHooks {
                on_exit: Some(Arc::new(move || {
                    let _ = tailer_exit_tx.send(());
                })),
                ..Default::default()
            }),
    );
    let mut hub_srv = StreamServer::start_with_local_hooks(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: pair.hub_dir.clone(),
            connect: make_connector(pair.hub_dir.clone(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_resolver),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
        LocalStreamTestHooks {
            on_slot_free: Some(Arc::new(move || {
                let _ = slot_free_tx.send(());
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: pair.leaf_dir.clone(),
            connect: make_connector(pair.leaf_dir.clone(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let start = start_line_bytes(&TranscriptStreamStart::default());

    // 1. Real local path: dial -> read -> abrupt client drop -> tailer ends,
    //    on_close runs (which joins tailer), and local stream slot is freed.
    let (rep_loc, loc_s) = dial_raw(&hub_sock, "hub", "transcript/worker", &start);
    assert_eq!(rep_loc["ok"], true, "{rep_loc}");
    let mut loc_r = BufReader::new(loc_s);
    assert!(matches!(
        read_frame(&mut loc_r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut loc_r),
        Some(TranscriptStreamFrame::Event(_))
    ));
    drop(loc_r);
    tailer_exit_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local tailer thread did not exit on abrupt client disconnect");
    close_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local on_close hook did not fire on abrupt client disconnect");
    slot_free_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("local stream slot was not freed on abrupt client disconnect");

    // 2. Real remote path (`leaf` -> `hub`): wait link up -> dial -> read ->
    //    assert hub incoming slot == 1 -> abrupt leaf client drop -> tailer
    //    exits, on_close runs, and hub incoming slot returns to 0!
    let mut watch_s = UnixStream::connect(&leaf_sock).unwrap();
    watch_s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    watch_s.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_s);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    let (rep_rem, rem_s) = dial_raw(&leaf_sock, "hub", "transcript/worker", &start);
    assert_eq!(rep_rem["ok"], true, "{rep_rem}");
    let mut rem_r = BufReader::new(rem_s);
    assert!(matches!(
        read_frame(&mut rem_r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut rem_r),
        Some(TranscriptStreamFrame::Event(_))
    ));
    assert_eq!(
        hub_srv.status_handle().counts().incoming,
        1,
        "hub must hold 1 incoming remote stream slot"
    );

    drop(rem_r);
    tailer_exit_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("remote tailer thread did not exit on abrupt client disconnect");
    close_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("remote on_close hook did not fire on abrupt client disconnect");
    assert!(
        hub_srv.status_handle().wait_target_idle(TEST_TIMEOUT),
        "hub remote target worker did not release its slot promptly"
    );
    assert_eq!(
        hub_srv.status_handle().counts().incoming,
        0,
        "hub incoming remote stream slot must be freed once target worker exits"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_conn.close();
    pair.shutdown();
}

// ---------------------------------------------------------------------------
// 14. M3: Unrelated writes in `<log_dir>` do not wake a full disk/status cycle
// ---------------------------------------------------------------------------

#[test]
fn unrelated_log_dir_writes_do_not_trigger_disk_cycles() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    let tx_dir = dir.path().join("tx");
    fs::create_dir_all(&tx_dir).unwrap();
    let tx_path = tx_dir.join("worker.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line("u1", "initial", "2026-08-01T12:00:00Z")],
    );
    register_transcript(&svc, "worker", "claude", &tx_path);

    let cycles = Arc::new(AtomicUsize::new(0));
    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true)
        .with_tailer_hooks(TailerTestHooks {
            disk_cycles: Some(Arc::clone(&cycles)),
            ..Default::default()
        });
    let resolved = resolver.connect("leaf", "transcript/worker").unwrap();
    let mut s = resolved.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let mut r = BufReader::new(s);
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Event(_))
    ));
    // Wait until the post-catch-up refined Session frame arrives so initial
    // catch-up is 100% settled before counting cycles.
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    let before = cycles.load(Ordering::SeqCst);

    // Write 25 unrelated files in `<log_dir>` (other agents' logs/transcripts)
    // and 25 unrelated files in `tx_dir` (other sessions).
    let log_dir = Path::new(&cfg.log_dir);
    for i in 0..25 {
        fs::write(log_dir.join(format!("other-{i}.log")), b"noise\n").unwrap();
        fs::write(
            log_dir.join(format!("other-{i}.transcripts")),
            b"claude\t/x\n",
        )
        .unwrap();
        fs::write(tx_dir.join(format!("sibling-{i}.jsonl")), b"{}\n").unwrap();
    }

    // Now append ONE real event to `worker.jsonl` and wait for it to arrive;
    // this orders all 75 unrelated writes strictly before the real wake.
    append_lines(
        &tx_path,
        &[claude_assistant_line(
            "a1",
            "u1",
            "real wake",
            "2026-08-01T12:00:01Z",
        )],
    );
    loop {
        match read_frame(&mut r).expect("stream closed before real wake") {
            TranscriptStreamFrame::Event(m) if m["kind"] == "say" => break,
            TranscriptStreamFrame::Session(_) => continue,
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    let after = cycles.load(Ordering::SeqCst);
    assert!(
        after - before <= 2,
        "unrelated writes in <log_dir> / tx_dir woke {} full disk cycles (expected 1)",
        after - before
    );

    drop(r);
    resolved.on_close.unwrap()("peer_closed", Duration::from_millis(1));
}

// ---------------------------------------------------------------------------
// 15. L3, L6, L9, L10: strict post-start framing, deny_unknown_fields,
//     IN_DONT_FOLLOW/O_NOFOLLOW watcher, and stored-case agent normalization
// ---------------------------------------------------------------------------

#[test]
fn protocol_errors_unknown_fields_in_dont_follow_and_case_normalization() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (_cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "MixedCase", "claude");
    let tx_path = dir.path().join("sess-misc.jsonl");
    append_lines(
        &tx_path,
        &[claude_user_line(
            "u1",
            "hello mixed",
            "2026-08-01T12:00:00Z",
        )],
    );
    register_transcript(&svc, "MixedCase", "claude", &tx_path);

    // L9: `TranscriptFileWatcher::watch_file` refuses symlink paths with `ELOOP`
    // (`IN_DONT_FOLLOW` on Linux / `O_NOFOLLOW` on macOS).
    let link_path = dir.path().join("sym-tx.jsonl");
    symlink(&tx_path, &link_path).unwrap();
    let open_target = fs::File::open(&tx_path).unwrap();
    let list_path = PathBuf::from(svc.config().transcripts_path("MixedCase"));
    let watch_err =
        match TranscriptFileWatcher::watch_file(&link_path, &open_target, Some(&list_path)) {
            Ok(_) => panic!("watch_file must refuse symlink path via IN_DONT_FOLLOW / O_NOFOLLOW"),
            Err(e) => e,
        };
    assert_eq!(
        watch_err.raw_os_error(),
        Some(libc::ELOOP),
        "expected ELOOP watching symlink path, got: {watch_err:?}"
    );

    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true);

    // L6: unknown JSON field in start frame rejected with `bad_request`.
    {
        let res = resolver.connect("leaf", "transcript/MixedCase").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(b"{\"from\":-1,\"unknown_key\":123}\n").unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "bad_request"
            ),
            "unknown field must return bad_request: {frames:?}"
        );
    }

    // L3a: pipelined extra bytes immediately after start line -> `bad_request` + close.
    {
        let res = resolver.connect("leaf", "transcript/MixedCase").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(b"{\"from\":-1}\nextra-garbage\n").unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "bad_request"
            ),
            "pipelined extra bytes must return bad_request: {frames:?}"
        );
    }

    // L3b: extra client bytes sent AFTER stream starts -> `bad_request` + close.
    {
        let res = resolver.connect("leaf", "transcript/MixedCase").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));
        // Send unexpected post-start bytes on the stream socket.
        r.get_mut().write_all(b"unexpected\n").unwrap();
        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            rest.iter().any(|f| matches!(
                f,
                TranscriptStreamFrame::Error(e) if e.code == "bad_request"
            )),
            "post-start client bytes must yield bad_request error and close: {rest:?}"
        );
    }

    // L10: dialing with different case (`transcript/mixedcase`) normalizes to
    // stored case (`MixedCase`) so bus subjects (`status`) and SQLite state
    // lookups (`_result`, `_status`) work seamlessly!
    let Some(busd_path) = installed_busd() else {
        return;
    };
    let bus_dir = short_tempdir();
    init_identity(bus_dir.path(), "hub").unwrap();
    let d = agent_bus::start_daemon(DaemonConfig {
        dir: bus_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd_path),
    })
    .unwrap();
    let conn = connect_local(bus_dir.path(), "hub").unwrap();
    let bus_resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true)
        .with_bus(conn.clone());

    let res = bus_resolver
        .connect("leaf", "transcript/mixedcase")
        .unwrap();
    let mut s = res.stream;
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
        .unwrap();
    let mut r = BufReader::new(s);
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Session(_))
    ));
    assert!(matches!(
        read_frame(&mut r),
        Some(TranscriptStreamFrame::Event(_))
    ));

    // Store `_result` and publish bus `status` under canonical `"MixedCase"`!
    set_state(
        &store,
        "MixedCase",
        STATE_KEY_RESULT,
        "mixed-case-provisional",
    );
    publish_status(
        &conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "MixedCase".into(),
            status: "idle".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    conn.flush().unwrap();

    let mut saw_prov = false;
    while !saw_prov {
        match read_frame(&mut r).expect("stream ended before MixedCase provisional") {
            TranscriptStreamFrame::Event(m) if m["say"]["provisional"] == true => {
                assert_eq!(m["say"]["text"], "mixed-case-provisional");
                saw_prov = true;
            }
            TranscriptStreamFrame::Session(_) => continue,
            other => panic!("unexpected frame waiting for provisional: {other:?}"),
        }
    }

    // Publish bus `status: ended` under canonical `"MixedCase"` -> clean `End`!
    set_state(&store, "MixedCase", STATE_KEY_STATUS, "ended");
    publish_status(
        &conn,
        &StatusEvent {
            host: "hub".into(),
            agent: "MixedCase".into(),
            status: "ended".into(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    )
    .unwrap();
    conn.flush().unwrap();

    let tail = read_all_frames(&mut r);
    assert!(
        matches!(tail.last(), Some(TranscriptStreamFrame::End(_))),
        "expected End frame after canonical MixedCase status=ended: {tail:?}"
    );
    res.on_close.unwrap()("eof", Duration::from_millis(1));
    conn.close();
    d.shutdown();
}

// ---------------------------------------------------------------------------
// 16. Missing parent directory watcher upgrade in Phase 1 and Phase 2 (no bus)
// ---------------------------------------------------------------------------

#[test]
fn missing_parent_dir_upgrades_watch_in_phase1_and_phase2() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();

    // --- Part A: Phase 1 missing `list_dir` + 2-level nested missing transcript dir ---
    // No bus attached (`bus: None`): ONLY OS filesystem watch upgrades can wake the tailer!
    {
        let dir = short_tempdir();
        let (cfg, store, termd, svc) = make_svc(dir.path(), "hub");
        create_live_agent(&store, &termd, "worker", "claude");
        // Remove `log_dir` so `list_dir` does NOT exist yet when follow starts.
        let log_dir = PathBuf::from(&cfg.log_dir);
        fs::remove_dir_all(&log_dir).unwrap();
        assert!(!log_dir.exists());

        let (park_tx, park_rx) = mpsc::channel::<PathBuf>();
        let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                on_phase1_park: Some(Arc::new(move |watched| {
                    let _ = park_tx.send(watched.to_path_buf());
                })),
                ..Default::default()
            });

        let wait_parked_on = |want: &Path, label: &str| {
            let deadline = Instant::now() + TEST_TIMEOUT;
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                let got = park_rx
                    .recv_timeout(rem)
                    .unwrap_or_else(|e| panic!("{label}: timed out waiting for {want:?}: {e}"));
                if got == want {
                    return;
                }
            }
        };

        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);

        // 1. Tailer parks on `dir` waiting for `log_dir` to appear.
        wait_parked_on(
            dir.path(),
            "Phase 1 never parked watching missing log_dir ancestor",
        );

        // 2. Create empty `log_dir` -> fallback watch MUST upgrade onto `log_dir`
        //    and re-park waiting for `worker.transcripts`!
        fs::create_dir(&log_dir).unwrap();
        wait_parked_on(
            &log_dir,
            "Phase 1 did not upgrade watch when log_dir appeared",
        );

        // 3. Deterministically exercise the 2-syscall `open(O_CREAT)` -> `write()`
        //    race on `<log_dir>/worker.transcripts` (which on macOS kqueue requires
        //    upgrading from `dir_fd` to a file vnode watch when `worker.transcripts`
        //    appears empty before its first line is written):
        //    3a. Create 0-byte `worker.transcripts`, wait for Phase 1 to wake and
        //        re-park on the empty file (`log_dir`).
        let list_path = PathBuf::from(svc.config().transcripts_path("worker"));
        let mut list_f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&list_path)
            .unwrap();
        wait_parked_on(
            &log_dir,
            "Phase 1 did not re-park after empty worker.transcripts creation",
        );

        //    3b. Now write the transcript path inside a 2-level NOT-YET-CREATED dir
        //        `<tmp>/nested/sub/sess.jsonl` into the already-open file -> tailer
        //        MUST wake on the write (no bus!) and switch to watching `<tmp>` for `nested`.
        let nested = dir.path().join("nested");
        let sub = nested.join("sub");
        let tx_path = sub.join("sess.jsonl");
        writeln!(list_f, "claude\t{}", tx_path.to_string_lossy()).unwrap();
        list_f.flush().unwrap();
        drop(list_f);
        wait_parked_on(
            dir.path(),
            "Phase 1 did not wake on write to pre-created worker.transcripts and switch watch to <tmp>",
        );

        // 4. Create `nested`, wait for upgrade onto `nested` watching `sub`;
        //    then create `sub`, wait for upgrade onto `sub` watching `sess.jsonl`.
        fs::create_dir(&nested).unwrap();
        wait_parked_on(
            &nested,
            "Phase 1 did not upgrade watch from <tmp> to <tmp>/nested",
        );
        fs::create_dir(&sub).unwrap();
        wait_parked_on(
            &sub,
            "Phase 1 did not upgrade watch from <tmp>/nested to <tmp>/nested/sub",
        );

        // 5. Finally create `sess.jsonl` with Line 1 -> stream immediately enters
        //    Phase 2 and delivers opening `Session` + Line 1, then live Line 2!
        append_lines(
            &tx_path,
            &[claude_user_line(
                "u1",
                "first after mkdir",
                "2026-08-01T12:00:00Z",
            )],
        );
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        let ev1 = loop {
            match read_frame(&mut r).expect("expected first event after dir creation") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("expected first event, got {other:?}"),
            }
        };
        assert_eq!(ev1["prompt"]["text"], "first after mkdir");

        append_lines(
            &tx_path,
            &[claude_assistant_line(
                "a1",
                "u1",
                "second live append",
                "2026-08-01T12:00:01Z",
            )],
        );
        loop {
            match read_frame(&mut r).expect("stream ended before second append") {
                TranscriptStreamFrame::Event(m) if m["kind"] == "say" => {
                    assert_eq!(m["say"]["text"], "second live append");
                    break;
                }
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected frame waiting for second append: {other:?}"),
            }
        }

        drop(r);
        res.on_close.unwrap()("peer_closed", Duration::from_millis(1));
    }

    // --- Part B: Phase 2 missing `list_dir` upgrade (`_transcript` fallback, no bus) ---
    {
        let dir = short_tempdir();
        let (cfg, store, termd, svc) = make_svc(dir.path(), "hub");
        create_live_agent(&store, &termd, "worker2", "claude");
        let log_dir = PathBuf::from(&cfg.log_dir);
        fs::remove_dir_all(&log_dir).unwrap();
        assert!(!log_dir.exists());

        // Seed transcript via `_transcript` state key so Phase 2 starts while
        // `log_dir` still does not exist!
        let tx_a = dir.path().join("sess-a.jsonl");
        append_lines(
            &tx_a,
            &[claude_user_line(
                "u-a",
                "phase2 initial",
                "2026-08-01T12:00:00Z",
            )],
        );
        set_state(
            &store,
            "worker2",
            STATE_KEY_TRANSCRIPT,
            &tx_a.to_string_lossy(),
        );

        let (rearm_tx, rearm_rx) = mpsc::channel::<()>();
        let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                on_rearm: Some(Arc::new(move || {
                    let _ = rearm_tx.send(());
                })),
                ..Default::default()
            });

        let res = resolver.connect("leaf", "transcript/worker2").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        // 1. Create empty `log_dir` -> Phase 2's fallback watch on `dir` MUST
        //    trigger a re-arm upgrading onto `log_dir`!
        fs::create_dir(&log_dir).unwrap();
        rearm_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("Phase 2 did not re-arm/upgrade watch when log_dir appeared");

        // 2. Now write `<log_dir>/worker2.transcripts` pointing to a new transcript
        //    file -> upgraded `log_dir` watch wakes Phase 2 immediately and emits
        //    `SessionChanged` (still with `bus: None`)!
        let tx_b = dir.path().join("sess-b.jsonl");
        append_lines(
            &tx_b,
            &[claude_user_line(
                "u-b",
                "switched session",
                "2026-08-01T12:00:05Z",
            )],
        );
        register_transcript(&svc, "worker2", "claude", &tx_b);

        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(rest.last(), Some(TranscriptStreamFrame::SessionChanged(_))),
            "upgraded Phase 2 list_dir watch must emit SessionChanged on new transcript: {rest:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 16. t206: `stream.sock` tail opening, warm OP_TRANSCRIPT handoff, mid-line
//     `@<origin_hex>` reconnect across HMAC rotation, and unwritten tail wait
// ---------------------------------------------------------------------------

#[test]
fn tail_stream_bounded_open_warm_handoff_unwritten_wait_and_midline_origin_reconnect() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let dir = short_tempdir();
    let (cfg, store, termd, svc) = make_svc(dir.path(), "hub");
    create_live_agent(&store, &termd, "worker", "claude");
    create_live_agent(&store, &termd, "pending", "claude");

    // Build a >512 KiB transcript with a secret in the tail and a 3-event tail line.
    let tx_path = dir.path().join("tail-stream.jsonl");
    let pad = "t".repeat(1800);
    let mut initial_lines = Vec::new();
    for i in 0..320usize {
        initial_lines.push(claude_assistant_line(
            &format!("pre-{i}"),
            "",
            &format!("pre-{i} {pad}"),
            "2026-08-01T12:00:00Z",
        ));
    }
    let secret = make_fake_gh_token("TailStreamSecret0123456789abcdef012345");
    initial_lines.push(claude_assistant_line(
        "tail-secret",
        "",
        &format!("tail with {secret}"),
        "2026-08-01T12:01:00Z",
    ));
    append_lines(&tx_path, &initial_lines);
    register_transcript(&svc, "worker", "claude", &tx_path);

    let (ctx, _) = make_ctx(cfg.clone(), Some(Arc::clone(&store)));
    ctx.set_termd(Arc::clone(&termd) as Arc<dyn agent_termd::Ops>);
    ctx.set_service(Arc::clone(&svc));
    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_serve_remote_transcript(true);

    // Part A: `OP_TRANSCRIPT { tail: true }` -> warm checkpoint handoff to `stream.sock`.
    {
        let page = serve_transcript(
            &ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                tail: true,
                max_bytes: 32 << 10,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(page.has_earlier && page.first_at > 0);
        assert!(page.session_token.contains('@'), "{}", page.session_token);

        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: page.next_from,
            session_token: page.session_token.clone(),
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let first_frame = read_frame(&mut r).expect("opening session");
        let TranscriptStreamFrame::Session(sess) = first_frame else {
            panic!("expected opening Session frame, got {first_frame:?}");
        };
        assert!(
            sess.session_token.contains('@'),
            "handoff session token must keep @origin: {}",
            sess.session_token
        );

        // Append a new line live -> MUST arrive without re-emitting any prior tail line!
        append_lines(
            &tx_path,
            &[claude_assistant_line(
                "after-handoff",
                "",
                "live after warm handoff",
                "2026-08-01T12:02:00Z",
            )],
        );
        let ev = loop {
            match read_frame(&mut r).expect("live event after handoff") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected frame: {other:?}"),
            }
        };
        assert_eq!(ev["say"]["text"], "live after warm handoff");
        drop(r);
        res.on_close.unwrap()("peer_closed", Duration::from_millis(1));
    }

    // Part B: Direct `stream.sock { tail: true, max_bytes: 16384 }`, scrubbing,
    // live multi-event append, mid-line drop, and exact `(from, from_seq)` reconnect
    // with `@<origin_hex>` + invalidated HMAC (simulating bus restart!).
    {
        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            tail: true,
            max_bytes: 16 << 10,
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let TranscriptStreamFrame::Session(open_sess) =
            read_frame(&mut r).expect("opening tail session")
        else {
            panic!("expected opening Session frame");
        };
        assert!(open_sess.scrubbed);
        assert!(
            open_sess.has_earlier,
            "large file tail must report has_earlier=true"
        );
        assert!(open_sess.first_at > 0, "first_at={}", open_sess.first_at);
        assert!(
            open_sess.session_token.contains('@'),
            "opening tail token must carry @<origin_hex>: {}",
            open_sess.session_token
        );
        let parsed_tok = parse_session_token_full(&open_sess.session_token).unwrap();
        assert!(parsed_tok.origin_at > 0);

        // Drain initial tail events until we see "live after warm handoff" and verify
        // secrets were scrubbed on the serving host.
        let mut saw_scrubbed_secret = false;
        loop {
            match read_frame(&mut r).expect("tail event") {
                TranscriptStreamFrame::Event(m) => {
                    let wire = serde_json::to_string(&m).unwrap();
                    assert!(
                        !wire.contains(&secret),
                        "secret leaked over tail stream: {wire}"
                    );
                    if wire.contains("tail with [redacted: token]") {
                        saw_scrubbed_secret = true;
                    }
                    if m["say"]["text"] == "live after warm handoff" {
                        break;
                    }
                }
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected tail frame: {other:?}"),
            }
        }
        assert!(saw_scrubbed_secret, "expected scrubbed tail secret event");

        // Append a 3-event multi-block line live, read ONLY seq 0, then disconnect!
        let multi_line = serde_json::json!({
            "type": "assistant",
            "uuid": "multi-stream",
            "timestamp": "2026-08-01T12:03:00Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "part-0"},
                    {"type": "text", "text": "part-1"},
                    {"type": "tool_use", "id": "toolu_ms", "name": "Bash", "input": {"command": "echo part-2"}}
                ]
            }
        });
        append_lines(&tx_path, &[multi_line]);
        let ev0 = loop {
            match read_frame(&mut r).expect("multi seq 0") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected frame: {other:?}"),
            }
        };
        assert_eq!(ev0["kind"], "think");
        let drop_at = ev0["at"].as_i64().unwrap();
        let drop_seq = ev0["seq"].as_i64().unwrap();
        drop(r);
        res.on_close.unwrap()("peer_closed", Duration::from_millis(1));

        // Reconnect with `(drop_at, drop_seq)` and `@<origin_hex>` PLUS a bogus
        // HMAC tag (simulating bus restart key rotation): must resume at exact
        // `part-1` and `part-2` without reading byte 0 or duplicating `part-0`!
        let rotated_tok = format!(
            "{};s=1:deadbeefcafebabe",
            format_session_token_at(parsed_tok.file_gen, parsed_tok.origin_at, None)
        );
        let res2 = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s2 = res2.stream;
        s2.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s2.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: drop_at,
            from_seq: drop_seq,
            session_token: rotated_tok,
            ..Default::default()
        }))
        .unwrap();
        let mut r2 = BufReader::new(s2);
        let TranscriptStreamFrame::Session(resumed_sess) =
            read_frame(&mut r2).expect("resumed session")
        else {
            panic!("expected Session frame on reconnect");
        };
        assert!(
            resumed_sess.session_token.contains('@'),
            "resumed session token must retain @origin: {}",
            resumed_sess.session_token
        );
        let mut got = Vec::new();
        while got.len() < 2 {
            match read_frame(&mut r2).expect("resumed event") {
                TranscriptStreamFrame::Event(m) => got.push(m),
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected resumed frame: {other:?}"),
            }
        }
        assert_eq!(got[0]["kind"], "say");
        assert_eq!(got[0]["say"]["text"], "part-1");
        assert_eq!(got[0]["at"].as_i64(), Some(drop_at));
        assert_eq!(got[1]["kind"], "tool");
        assert_eq!(got[1]["at"].as_i64(), Some(drop_at));
        drop(r2);
        res2.on_close.unwrap()("peer_closed", Duration::from_millis(1));
    }

    // Part C: `tail: true` + `from: 0` returns `bad_request`; `tail: true` on a
    // live unwritten agent parks in Phase 1 and wakes event-driven on creation.
    {
        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            tail: true,
            from: 0,
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "bad_request" && e.message.contains("tail")
            ),
            "expected bad_request for tail+from, got: {frames:?}"
        );

        let (park_tx, park_rx) = mpsc::channel::<PathBuf>();
        let pending_resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                on_phase1_park: Some(Arc::new(move |p| {
                    let _ = park_tx.send(p.to_path_buf());
                })),
                ..Default::default()
            });
        let res_p = pending_resolver
            .connect("leaf", "transcript/pending")
            .unwrap();
        let mut sp = res_p.stream;
        sp.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        sp.write_all(&start_line_bytes(&TranscriptStreamStart {
            tail: true,
            ..Default::default()
        }))
        .unwrap();
        park_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("tail:true on unwritten agent must park event-driven in Phase 1");

        let pending_tx = dir.path().join("pending-new.jsonl");
        append_lines(
            &pending_tx,
            &[claude_user_line("u-p", "born live", "2026-08-01T12:04:00Z")],
        );
        register_transcript(&svc, "pending", "claude", &pending_tx);

        let mut rp = BufReader::new(sp);
        assert!(matches!(
            read_frame(&mut rp),
            Some(TranscriptStreamFrame::Session(_))
        ));
        let ev = loop {
            match read_frame(&mut rp).expect("pending event") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected frame: {other:?}"),
            }
        };
        assert_eq!(ev["prompt"]["text"], "born live");
        drop(rp);
        res_p.on_close.unwrap()("peer_closed", Duration::from_millis(1));
    }
}

// ---------------------------------------------------------------------------
// 17. t206: `transcript-session/<id>` live follow for Claude/agy subagents,
//     unregistered Claude terminal sessions (`subject_session`), pinned agent
//     session `end (replaced)`, and already-ended sessions (zero sleeps)
// ---------------------------------------------------------------------------

#[test]
fn session_stream_subagents_unregistered_session_bus_and_pinned_replaced() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(busd_bin) = installed_busd() else {
        return;
    };

    let dir = short_tempdir();
    let claude_dir = dir.path().join("claude-projects");
    let agy_dir = dir.path().join("agy").join("brain");
    let kimi_dir = dir.path().join("kimi-sessions");
    let proj_dir = claude_dir.join("-home-user-live");
    fs::create_dir_all(&proj_dir).unwrap();
    fs::create_dir_all(&agy_dir).unwrap();
    fs::create_dir_all(&kimi_dir).unwrap();

    let cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
        log_dir: dir.path().join("logs").to_string_lossy().into_owned(),
        state_dir: dir.path().join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: "hub".into(),
        claude_projects_dir: Some(claude_dir.to_string_lossy().into_owned()),
        agy_brain_dir: Some(agy_dir.to_string_lossy().into_owned()),
        kimi_sessions_dir: Some(kimi_dir.to_string_lossy().into_owned()),
        ..Default::default()
    };
    cfg.ensure_dirs().unwrap();
    let store = Arc::new(Store::open(&cfg.database_path).unwrap());
    let termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let svc = Arc::new(AgentService::new(
        cfg.clone(),
        Arc::clone(&store),
        Arc::clone(&termd) as Arc<dyn agent_termd::Ops>,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));
    create_live_agent(&store, &termd, "worker", "claude");

    // Register `term-live-1` and `sess-pin-1` as live Claude Code sessions in claude_sessions.
    set_claude_sessions(
        &cfg.database_path,
        Arc::new(|| {
            Ok(std::collections::HashMap::from([
                ("term-live-1".to_string(), agent_base::types::Status::Idle),
                (
                    "sess-pin-1".to_string(),
                    agent_base::types::Status::Processing,
                ),
            ]))
        }),
    );

    // Local bus for `subject_session` live status/SessionEnd delivery.
    let bus_dir = short_tempdir();
    init_identity(bus_dir.path(), "hub").unwrap();
    let daemon = agent_bus::start_daemon(DaemonConfig {
        dir: bus_dir.path().to_path_buf(),
        host: "hub".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd_bin),
    })
    .unwrap();
    let nc = connect_local(bus_dir.path(), "hub").unwrap();

    let (ctx, _) = make_ctx(cfg.clone(), Some(Arc::clone(&store)));
    ctx.set_termd(Arc::clone(&termd) as Arc<dyn agent_termd::Ops>);
    ctx.set_service(Arc::clone(&svc));
    let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
        .with_ctx_share(ctx.share().unwrap())
        .with_bus(nc.clone())
        .with_serve_remote_transcript(true);

    // (1) Registered agent "worker" current session `sess-pin-1` + live Claude subagent `agent-sub1`
    //     + already-ended Claude subagent `agent-sub-done`.
    let pin1_path = proj_dir.join("sess-pin-1.jsonl");
    append_lines(
        &pin1_path,
        &[serde_json::json!({
            "type": "user", "uuid": "p1", "sessionId": "sess-pin-1",
            "cwd": "/home/user/live", "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "pinned start"}
        })],
    );
    register_transcript(&svc, "worker", "claude", &pin1_path);

    let sub_dir = proj_dir.join("sess-pin-1").join("subagents");
    fs::create_dir_all(&sub_dir).unwrap();
    let csub_path = sub_dir.join("agent-sub1.jsonl");
    let csub_meta = sub_dir.join("agent-sub1.meta.json");
    append_lines(
        &csub_path,
        &[serde_json::json!({
            "type": "user", "uuid": "cs1", "sessionId": "sess-pin-1", "agentId": "sub1",
            "cwd": "/home/user/live", "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "user", "content": "claude sub start"}
        })],
    );
    fs::write(
        &csub_meta,
        r#"{"agentType":"Explore","description":"Scan","toolUseId":"toolu_s1","finished":false}"#,
    )
    .unwrap();

    let done_sub_path = sub_dir.join("agent-sub-done.jsonl");
    append_lines(
        &done_sub_path,
        &[serde_json::json!({
            "type": "user", "uuid": "cd1", "sessionId": "sess-pin-1", "agentId": "sub-done",
            "cwd": "/home/user/live", "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": "already finished"}
        })],
    );
    fs::write(
        sub_dir.join("agent-sub-done.meta.json"),
        r#"{"agentType":"Explore","description":"Done","toolUseId":"toolu_d1","finished":true}"#,
    )
    .unwrap();

    // (2) Live Claude subagent: append live line, then mark `.meta.json` `finished: true` ->
    //     OS watch wakes tailer event-driven and closes with `End { reason: "finished" }`!
    {
        let res = resolver
            .connect("hub", "transcript-session/agent-sub1")
            .unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            tail: true,
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let TranscriptStreamFrame::Session(open_s) = read_frame(&mut r).expect("csub session")
        else {
            panic!("expected opening session");
        };
        assert_eq!(open_s.session.session_id, "agent-sub1");
        assert_eq!(
            open_s
                .session
                .parent_session
                .as_ref()
                .map(|p| (p.session_id.as_str(), p.tool_id.as_str())),
            Some(("sess-pin-1", "toolu_s1"))
        );
        let ev1 = loop {
            match read_frame(&mut r).expect("csub ev1") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected: {other:?}"),
            }
        };
        assert_eq!(ev1["prompt"]["text"], "claude sub start");

        // Live append + finish via `.meta.json` update (zero sleep!).
        append_lines(
            &csub_path,
            &[serde_json::json!({
                "type": "assistant", "uuid": "cs2", "sessionId": "sess-pin-1", "agentId": "sub1",
                "timestamp": "2026-08-01T12:00:05Z",
                "message": {"role": "assistant", "content": [{"type": "text", "text": "claude sub done"}]}
            })],
        );
        fs::write(
            &csub_meta,
            r#"{"agentType":"Explore","description":"Scan","toolUseId":"toolu_s1","finished":true}"#,
        )
        .unwrap();

        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            rest.iter().any(|f| matches!(
                f,
                TranscriptStreamFrame::Event(m) if m["say"]["text"] == "claude sub done"
            )),
            "missing final live subagent event before end: {rest:?}"
        );
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::End(e)) if e.reason == "finished"
            ),
            "expected End(finished) after .meta.json update: {rest:?}"
        );
    }

    // (3) Already-ended subagent emits Session + Event + End(finished) cleanly.
    {
        let res = resolver
            .connect("hub", "transcript-session/agent-sub-done")
            .unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(matches!(
            frames.first(),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(frames.iter().any(|f| matches!(
            f,
            TranscriptStreamFrame::Event(m) if m["prompt"]["text"] == "already finished"
        )));
        assert!(matches!(
            frames.last(),
            Some(TranscriptStreamFrame::End(e)) if e.reason == "finished"
        ));
    }

    // (4) Agy subagent: live descriptor update `SUBAGENT_STATE_ALIVE` -> `SUBAGENT_STATE_COMPLETED`
    //     wakes tailer via OS watch and emits `End { reason: "finished" }`!
    {
        let agy_sub_dir = agy_dir
            .join("agy-parent")
            .join(".system_generated")
            .join("subagents");
        let agy_sub_logs = agy_dir
            .join("agy-sub1")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&agy_sub_dir).unwrap();
        fs::create_dir_all(&agy_sub_logs).unwrap();
        let agy_desc = agy_sub_dir.join("agy-sub1.json");
        let agy_tx = agy_sub_logs.join("transcript_full.jsonl");
        fs::write(
            &agy_desc,
            r#"{"conversationId":"agy-sub1","subagentDescriptor":{"typeName":"x","role":"Scout"},"state":"SUBAGENT_STATE_ALIVE","workspaceUris":["file:///home/user/live"]}"#,
        )
        .unwrap();
        append_lines(
            &agy_tx,
            &[serde_json::json!({"step_index": 0, "type": "USER_INPUT", "content": "agy sub go"})],
        );

        let res = resolver
            .connect("hub", "transcript-session/agy-sub1")
            .unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        let ev1 = loop {
            match read_frame(&mut r).expect("agy sub ev1") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected: {other:?}"),
            }
        };
        assert_eq!(ev1["prompt"]["text"], "agy sub go");

        fs::write(
            &agy_desc,
            r#"{"conversationId":"agy-sub1","subagentDescriptor":{"typeName":"x","role":"Scout"},"state":"SUBAGENT_STATE_COMPLETED","workspaceUris":["file:///home/user/live"]}"#,
        )
        .unwrap();
        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::End(e)) if e.reason == "finished"
            ),
            "expected End(finished) after agy subagent descriptor update: {rest:?}"
        );
    }

    // (5) Unregistered Claude terminal session: status transitions and `SessionEnd`
    //     arrive event-driven over `subject_session("hub")`!
    {
        let term_path = proj_dir.join("term-live-1.jsonl");
        append_lines(
            &term_path,
            &[serde_json::json!({
                "type": "user", "uuid": "tl1", "sessionId": "term-live-1",
                "cwd": "/home/user/live", "timestamp": "2026-08-01T12:10:00Z",
                "message": {"role": "user", "content": "terminal prompt"}
            })],
        );
        let res = resolver
            .connect("hub", "transcript-session/term-live-1")
            .unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        let TranscriptStreamFrame::Session(open_s) = read_frame(&mut r).expect("term session")
        else {
            panic!("expected opening session");
        };
        assert_eq!(open_s.session.session_id, "term-live-1");
        assert_eq!(open_s.session.status, "idle");
        let ev1 = loop {
            match read_frame(&mut r).expect("term ev1") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected: {other:?}"),
            }
        };
        assert_eq!(ev1["prompt"]["text"], "terminal prompt");

        // Publish `processing` on `subject_session("hub")` -> updated `"session"` frame!
        publish_session(
            &nc,
            &SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "term-live-1".into(),
                event: "UserPromptSubmit".into(),
                status: "processing".into(),
                agent: String::new(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        loop {
            match read_frame(&mut r).expect("processing session update") {
                TranscriptStreamFrame::Session(s) if s.session.status == "processing" => break,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected while waiting for processing: {other:?}"),
            }
        }

        // Append final reply + publish `SessionEnd` -> flushes final reply and ends cleanly!
        append_lines(
            &term_path,
            &[serde_json::json!({
                "type": "assistant", "uuid": "tl2", "sessionId": "term-live-1",
                "timestamp": "2026-08-01T12:10:05Z",
                "message": {"role": "assistant", "content": [{"type": "text", "text": "terminal bye"}]}
            })],
        );
        publish_session(
            &nc,
            &SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "term-live-1".into(),
                event: "SessionEnd".into(),
                status: "ended".into(),
                agent: String::new(),
                at: agent_bus::time_now(),
            },
        )
        .unwrap();
        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            rest.iter().any(|f| matches!(
                f,
                TranscriptStreamFrame::Event(m) if m["say"]["text"] == "terminal bye"
            )),
            "missing final reply before SessionEnd: {rest:?}"
        );
        assert!(
            matches!(
                rest.last(),
                Some(TranscriptStreamFrame::End(e)) if e.reason == "ended"
            ),
            "expected End(ended) after SessionEnd: {rest:?}"
        );
    }

    // (6) Pinned agent session via BOTH `transcript/worker` (+ start.session_id) AND
    //     `transcript-session/sess-pin-1`: when `worker` switches to `sess-pin-2`,
    //     both pinned followers flush remaining bytes and emit `End { reason: "replaced" }`
    //     (NOT `SessionChanged`)!
    {
        let res_agent_pin = resolver.connect("hub", "transcript/worker").unwrap();
        let mut s_ap = res_agent_pin.stream;
        s_ap.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s_ap.write_all(&start_line_bytes(&TranscriptStreamStart {
            session_id: "sess-pin-1".into(),
            ..Default::default()
        }))
        .unwrap();
        let mut r_ap = BufReader::new(s_ap);
        assert!(matches!(
            read_frame(&mut r_ap),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r_ap),
            Some(TranscriptStreamFrame::Event(_))
        ));

        let res_sess_pin = resolver
            .connect("hub", "transcript-session/sess-pin-1")
            .unwrap();
        let mut s_sp = res_sess_pin.stream;
        s_sp.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s_sp.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r_sp = BufReader::new(s_sp);
        assert!(matches!(
            read_frame(&mut r_sp),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r_sp),
            Some(TranscriptStreamFrame::Event(_))
        ));

        // Append one final line to `sess-pin-1` and switch `worker` to `sess-pin-2`.
        append_lines(
            &pin1_path,
            &[serde_json::json!({
                "type": "assistant", "uuid": "p2", "sessionId": "sess-pin-1",
                "timestamp": "2026-08-01T12:20:00Z",
                "message": {"role": "assistant", "content": [{"type": "text", "text": "last before clear"}]}
            })],
        );
        let pin2_path = proj_dir.join("sess-pin-2.jsonl");
        append_lines(
            &pin2_path,
            &[serde_json::json!({
                "type": "user", "uuid": "q1", "sessionId": "sess-pin-2",
                "cwd": "/home/user/live", "timestamp": "2026-08-01T12:20:01Z",
                "message": {"role": "user", "content": "new session"}
            })],
        );
        register_transcript(&svc, "worker", "claude", &pin2_path);

        for (label, frames, on_close) in [
            (
                "transcript/worker+session_id",
                read_all_frames(&mut r_ap),
                res_agent_pin.on_close.unwrap(),
            ),
            (
                "transcript-session/sess-pin-1",
                read_all_frames(&mut r_sp),
                res_sess_pin.on_close.unwrap(),
            ),
        ] {
            on_close("eof", Duration::from_millis(1));
            assert!(
                !frames
                    .iter()
                    .any(|f| matches!(f, TranscriptStreamFrame::SessionChanged(_))),
                "{label}: pinned stream must not emit SessionChanged on owner switch: {frames:?}"
            );
            assert!(
                frames.iter().any(|f| matches!(
                    f,
                    TranscriptStreamFrame::Event(m) if m["say"]["text"] == "last before clear"
                )),
                "{label}: pinned stream must flush remaining bytes before replaced end: {frames:?}"
            );
            assert!(
                matches!(
                    frames.last(),
                    Some(TranscriptStreamFrame::End(e)) if e.reason == "replaced"
                ),
                "{label}: expected End(replaced), got: {frames:?}"
            );
        }
    }

    nc.close();
    daemon.shutdown();
}

// ---------------------------------------------------------------------------
// 18. t206: `transcript-session/<id>` fail-fast dial security refusals,
//     ownership/mismatch errors, remote `OP_TRANSCRIPT` gating, serving-host
//     scrubbing, and `command_log` audit over real hub+leaf bus
// ---------------------------------------------------------------------------

#[test]
fn session_stream_security_fail_fast_ownership_and_remote_gating_audit() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();
    let Some(pair) = start_bus_pair() else {
        return;
    };

    let hub_data = short_tempdir();
    let claude_dir = hub_data.path().join("claude-projects");
    let agy_dir = hub_data.path().join("agy").join("brain");
    let kimi_dir = hub_data.path().join("kimi-sessions");
    let proj_dir = claude_dir.join("-home-user-sec");
    fs::create_dir_all(&proj_dir).unwrap();
    fs::create_dir_all(&agy_dir).unwrap();
    fs::create_dir_all(&kimi_dir).unwrap();

    let hub_cfg = agent_base::config::Config {
        termd_namespace: "agents".into(),
        database_path: hub_data
            .path()
            .join("rmuxai.db")
            .to_string_lossy()
            .into_owned(),
        log_dir: hub_data.path().join("logs").to_string_lossy().into_owned(),
        state_dir: hub_data.path().join("state").to_string_lossy().into_owned(),
        session_prefix: "agent-".into(),
        host: "hub".into(),
        claude_projects_dir: Some(claude_dir.to_string_lossy().into_owned()),
        agy_brain_dir: Some(agy_dir.to_string_lossy().into_owned()),
        kimi_sessions_dir: Some(kimi_dir.to_string_lossy().into_owned()),
        ..Default::default()
    };
    hub_cfg.ensure_dirs().unwrap();
    let hub_store = Arc::new(Store::open(&hub_cfg.database_path).unwrap());
    let hub_termd = Arc::new(
        agent_termd::Client::new(agent_termd::Options {
            namespace: "agents".into(),
            ..Default::default()
        })
        .unwrap(),
    );
    let hub_svc = Arc::new(AgentService::new(
        hub_cfg.clone(),
        Arc::clone(&hub_store),
        Arc::clone(&hub_termd) as Arc<dyn agent_termd::Ops>,
        Arc::new(agent_backend::new_registry()),
        "test-build",
    ));
    create_live_agent(&hub_store, &hub_termd, "worker", "claude");
    create_live_agent(&hub_store, &hub_termd, "other", "claude");
    create_live_agent(&hub_store, &hub_termd, "agy_worker", "agy");

    let secret = make_fake_gh_token("RemoteSessionSecret0123456789abcdef012");
    // Unowned personal terminal session (stays local-only under P1).
    let real_id = "11223344-5566-7788-99aa-bbccddeeff00";
    let term_path = proj_dir.join(format!("{real_id}.jsonl"));
    append_lines(
        &term_path,
        &[serde_json::json!({
            "type": "user", "uuid": "u1", "sessionId": real_id,
            "cwd": "/home/user/sec", "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": format!("personal local session {secret}")}
        })],
    );

    // Owned agent `worker` main session + descendant subagent `agent-sub-remote` (remote-readable under P1).
    let worker_id = "worker-main-11223344";
    let worker_tx = proj_dir.join(format!("{worker_id}.jsonl"));
    append_lines(
        &worker_tx,
        &[serde_json::json!({
            "type": "user", "uuid": "w1", "sessionId": worker_id,
            "cwd": "/home/user/sec", "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "user", "content": "worker main"}
        })],
    );
    let sub_dir = proj_dir.join(worker_id).join("subagents");
    fs::create_dir_all(&sub_dir).unwrap();
    let sub_id = "agent-sub-remote";
    let sub_tx = sub_dir.join(format!("{sub_id}.jsonl"));
    append_lines(
        &sub_tx,
        &[serde_json::json!({
            "type": "user", "uuid": "s1", "sessionId": worker_id, "agentId": "sub-remote",
            "isSidechain": true, "cwd": "/home/user/sec", "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": format!("remote subagent {secret}")}
        })],
    );
    let sub_meta = sub_dir.join(format!("{sub_id}.meta.json"));
    fs::write(&sub_meta, r#"{"finished":true}"#).unwrap();

    // Owned session for `other` (for ownership-mismatch check).
    let other_id = "other-owned-55667788";
    let other_tx = proj_dir.join(format!("{other_id}.jsonl"));
    append_lines(
        &other_tx,
        &[serde_json::json!({
            "type": "user", "uuid": "o0", "sessionId": other_id,
            "cwd": "/home/user/sec", "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "user", "content": "other owned"}
        })],
    );

    // Multi-harness collision (`dupe-id` owned by `worker` in Claude and `agy_worker` in agy).
    let claude_dupe_tx = proj_dir.join("dupe-id.jsonl");
    append_lines(
        &claude_dupe_tx,
        &[serde_json::json!({
            "type": "user", "uuid": "d1", "sessionId": "dupe-id",
            "cwd": "/home/user/sec", "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "claude dupe"}
        })],
    );
    let agy_dupe = agy_dir
        .join("dupe-id")
        .join(".system_generated")
        .join("logs");
    fs::create_dir_all(&agy_dupe).unwrap();
    let agy_dupe_tx = agy_dupe.join("transcript_full.jsonl");
    append_lines(
        &agy_dupe_tx,
        &[serde_json::json!({"step_index": 0, "type": "USER_INPUT", "content": "agy dupe"})],
    );

    // Register owned transcripts in hub store (`worker` owns `dupe-id` history + `worker_tx`).
    register_transcript(&hub_svc, "worker", "claude", &claude_dupe_tx);
    register_transcript(&hub_svc, "worker", "claude", &worker_tx);
    register_transcript(&hub_svc, "other", "claude", &other_tx);
    register_transcript(&hub_svc, "agy_worker", "agy", &agy_dupe_tx);

    // Outside symlink target.
    let outside = short_tempdir();
    let outside_tx = outside.path().join("outside.jsonl");
    append_lines(
        &outside_tx,
        &[serde_json::json!({
            "type": "user", "uuid": "o1",
            "message": {"role": "user", "content": "OUTSIDE_LEAK"}
        })],
    );
    symlink(&outside_tx, proj_dir.join("sym-link.jsonl")).unwrap();

    let (hub_ctx, _) = make_ctx(hub_cfg.clone(), Some(Arc::clone(&hub_store)));
    hub_ctx.set_termd(Arc::clone(&hub_termd) as Arc<dyn agent_termd::Ops>);
    hub_ctx.set_service(Arc::clone(&hub_svc));
    let hub_share = hub_ctx.share().unwrap();
    let hub_root_str = hub_data.path().to_string_lossy().into_owned();
    let outside_str = outside.path().to_string_lossy().into_owned();

    let hub_conn = connect_local(&pair.hub_dir, "hub").unwrap();
    let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
    let hub_sock = stream_socket_path(&pair.hub_dir);
    let leaf_sock = stream_socket_path(&pair.leaf_dir);

    // (1) Direct fail-fast dial checks on `BusServiceResolver` (with `serve_remote_transcript: true`).
    let open_resolver = Arc::new(
        BusServiceResolver::new("hub".into(), false, Arc::clone(&hub_svc))
            .with_ctx_share(hub_share.clone())
            .with_bus(hub_conn.clone())
            .with_serve_remote_transcript(true),
    );
    let unowned_svc = format!("transcript-session/{real_id}");
    for (bad_svc, want_code) in [
        (
            "transcript-session/../etc/passwd",
            StreamErrorCode::BadRequest,
        ),
        ("transcript-session/foo.jsonl", StreamErrorCode::BadRequest),
        ("transcript-session/11223344", StreamErrorCode::NotFound), // prefix refused
        ("transcript-session/no-such-id", StreamErrorCode::NotFound),
        ("transcript-session/dupe-id", StreamErrorCode::BadRequest), // ambiguous pair
    ] {
        let err = open_resolver
            .connect("leaf", bad_svc)
            .err()
            .unwrap_or_else(|| panic!("expected dial refusal for {bad_svc}"));
        assert_eq!(err.code, want_code, "{bad_svc}: {err:?}");
        assert!(!err.message.contains(&hub_root_str), "{err:?}");
        assert!(!err.message.contains(&outside_str), "{err:?}");
        if bad_svc == "transcript-session/11223344" {
            assert!(
                !err.message.contains(real_id),
                "prefix refusal leaked real id: {err:?}"
            );
        }
    }

    // Both local (`"hub"`) and linked remote (`"leaf"`) callers can read an unowned
    // indexed terminal session, scrubbed on the serving host.
    for caller in ["hub", "leaf"] {
        let res = open_resolver
            .connect(caller, &unowned_svc)
            .unwrap_or_else(|e| panic!("caller {caller} dial of unowned session failed: {e:?}"));
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            frames.iter().any(|f| matches!(
                f,
                TranscriptStreamFrame::Event(m) if m["prompt"]["text"] == "personal local session [redacted: token]"
            )),
            "caller {caller}: unowned session must stream scrubbed events: {frames:?}"
        );
    }

    let sym_err = open_resolver
        .connect("hub", "transcript-session/sym-link")
        .err()
        .expect("symlink must be refused");
    assert!(
        matches!(
            sym_err.code,
            StreamErrorCode::Refused | StreamErrorCode::NotFound
        ),
        "{sym_err:?}"
    );
    assert!(!sym_err.message.contains(&hub_root_str) && !sym_err.message.contains(&outside_str));

    // L1: Remote ownership mismatch on `transcript/worker` + start.session_id -> uniform
    // generic `not_found` frame (never leaks `"does not belong"` remotely); local keeps detail.
    for (caller, expect_msg) in [
        (
            "leaf",
            format!("no session named \"{other_id}\" on host hub"),
        ),
        (
            "hub",
            format!("session \"{other_id}\" does not belong to agent \"worker\" on host hub"),
        ),
    ] {
        let res = open_resolver.connect(caller, "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            session_id: other_id.into(),
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "not_found" && e.message == expect_msg
            ),
            "caller {caller}: expected not_found {expect_msg:?}, got: {frames:?}"
        );
    }

    // Mismatched `start.session_id` on `transcript-session/<id>` -> terminal `bad_request` frame.
    {
        let res = open_resolver
            .connect("leaf", &format!("transcript-session/{sub_id}"))
            .unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            session_id: "claude:dupe-id".into(),
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)] if e.code == "bad_request" && e.message.contains("does not match")
            ),
            "expected bad_request mismatch error, got: {frames:?}"
        );
    }

    // (2) Remote gating: when `serve_remote_transcript: false` (OP_TRANSCRIPT omitted
    //     from `--remote-ops`), remote `transcript-session/<owned>` is refused while local works.
    {
        let gated_resolver = Arc::new(
            BusServiceResolver::new("hub".into(), false, Arc::clone(&hub_svc))
                .with_ctx_share(hub_share.clone())
                .with_bus(hub_conn.clone())
                .with_serve_remote_transcript(false),
        );
        let err = gated_resolver
            .connect("leaf", &format!("transcript-session/{sub_id}"))
            .err()
            .expect("remote transcript-session must be refused without OP_TRANSCRIPT");
        assert_eq!(err.code, StreamErrorCode::NotReady);
        assert!(err.message.contains("transcript"), "{err:?}");

        // Local (`hub` -> `hub`) still succeeds for both owned and unowned sessions!
        for svc_name in [format!("transcript-session/{sub_id}"), unowned_svc.clone()] {
            let local_ok = gated_resolver.connect("hub", &svc_name).unwrap();
            local_ok.on_close.unwrap()("peer_closed", Duration::from_millis(1));
        }
    }

    // (3) Real remote `leaf -> hub` dial over Zenoh bus:
    //     - unowned indexed terminal session `real_id` succeeds remotely, scrubs on
    //       serving host, omits host paths, and audits in `hub_store`'s `command_log`;
    //     - owned descendant subagent `agent-sub-remote` succeeds remotely, scrubs on
    //       serving host, omits host paths, and audits in `hub_store`'s `command_log`;
    //     - qualified `claude:dupe-id` succeeds remotely.
    let hub_resolver_dyn: Arc<dyn ServiceResolver> = open_resolver.clone();
    let mut hub_srv = StreamServer::start_with_lock(
        &hub_sock,
        None,
        StreamServerConfig {
            own_host: "hub".into(),
            bus_dir: pair.hub_dir.clone(),
            connect: make_connector(pair.hub_dir.clone(), "hub".into()),
            serve_target: true,
            resolver: Some(hub_resolver_dyn),
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();
    let mut leaf_srv = StreamServer::start_with_lock(
        &leaf_sock,
        None,
        StreamServerConfig {
            own_host: "leaf".into(),
            bus_dir: pair.leaf_dir.clone(),
            connect: make_connector(pair.leaf_dir.clone(), "leaf".into()),
            serve_target: false,
            resolver: None,
            open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
        },
    )
    .unwrap();

    let mut watch_s = UnixStream::connect(&leaf_sock).unwrap();
    watch_s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    watch_s.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
    let mut watch_r = BufReader::new(watch_s);
    wait_watch_event(
        &mut watch_r,
        |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
        "hub link up",
    );

    // Unowned indexed terminal session streams cleanly over real Zenoh bus with scrubbing & audit.
    let (rep_unowned, unowned_s) = dial_raw(
        &leaf_sock,
        "hub",
        &unowned_svc,
        &start_line_bytes(&TranscriptStreamStart {
            tail: true,
            ..Default::default()
        }),
    );
    assert_eq!(
        rep_unowned["ok"], true,
        "linked peer dial of unowned indexed session must succeed: {rep_unowned}"
    );
    let mut unowned_r = BufReader::new(unowned_s);
    let unowned_frames = read_all_frames(&mut unowned_r);
    let unowned_wire = serde_json::to_string(&unowned_frames).unwrap();
    assert!(
        !unowned_wire.contains(&secret),
        "secret leaked across bus on unowned session: {unowned_wire}"
    );
    assert!(
        !unowned_wire.contains(&hub_root_str),
        "host path leaked across bus on unowned session: {unowned_wire}"
    );
    assert!(
        unowned_frames.iter().any(|f| matches!(
            f,
            TranscriptStreamFrame::Event(m) if m["prompt"]["text"] == "personal local session [redacted: token]"
        )),
        "expected scrubbed remote unowned session event: {unowned_frames:?}"
    );
    assert!(
        matches!(unowned_frames.last(), Some(TranscriptStreamFrame::End(_))),
        "ended remote unowned session must emit End: {unowned_frames:?}"
    );

    // Owned descendant subagent streams cleanly over real Zenoh bus with scrubbing & audit.
    let remote_svc = format!("transcript-session/{sub_id}");
    let start = start_line_bytes(&TranscriptStreamStart {
        tail: true,
        ..Default::default()
    });
    let (rep, remote_s) = dial_raw(&leaf_sock, "hub", &remote_svc, &start);
    assert_eq!(rep["ok"], true, "remote owned subagent dial failed: {rep}");
    let mut remote_r = BufReader::new(remote_s);
    let frames = read_all_frames(&mut remote_r);
    let wire = serde_json::to_string(&frames).unwrap();
    assert!(!wire.contains(&secret), "secret leaked across bus: {wire}");
    assert!(
        !wire.contains(&hub_root_str),
        "host path leaked across bus: {wire}"
    );
    assert!(
        frames.iter().any(|f| matches!(
            f,
            TranscriptStreamFrame::Event(m) if m["prompt"]["text"] == "remote subagent [redacted: token]"
        )),
        "expected scrubbed remote subagent event: {frames:?}"
    );
    assert!(
        matches!(frames.last(), Some(TranscriptStreamFrame::End(_))),
        "finished remote subagent must emit End: {frames:?}"
    );

    // Qualified owned multi-harness disambiguation works remotely too.
    let (rep_q, q_s) = dial_raw(
        &leaf_sock,
        "hub",
        "transcript-session/claude:dupe-id",
        &start_line_bytes(&TranscriptStreamStart::default()),
    );
    assert_eq!(rep_q["ok"], true, "qualified remote dial failed: {rep_q}");
    let mut q_r = BufReader::new(q_s);
    let q_frames = read_all_frames(&mut q_r);
    assert!(q_frames.iter().any(|f| matches!(
        f,
        TranscriptStreamFrame::Event(m) if m["prompt"]["text"] == "claude dupe"
    )));

    // Verify `command_log` on hub audited both remote `transcript-session/<id>` dials.
    let logs = hub_store
        .list_commands(&CommandFilter {
            limit: 50,
            ..Default::default()
        })
        .unwrap();
    for audited_svc in [unowned_svc.as_str(), remote_svc.as_str()] {
        assert!(
            logs.iter().any(|r| {
                r.host == "hub" && r.args == ["stream", "open", audited_svc, "--from", "leaf"]
            }),
            "expected hub command_log audit entry for {audited_svc}, got: {logs:?}"
        );
    }
    assert!(
        logs.iter()
            .all(|r| !r.args.iter().any(|a| a.contains(&secret))),
        "command_log must not log payload/secret: {logs:?}"
    );

    drop(watch_r);
    leaf_srv.stop();
    hub_srv.stop();
    drop(_hub_alive);
    hub_conn.close();
    pair.shutdown();
}

// ---------------------------------------------------------------------------
// 19. M1: directory swapped for a symlink while Phase 1 waits on an unwritten
//     session fails closed immediately (both populated and empty symlink target)
// ---------------------------------------------------------------------------

#[test]
fn phase1_wait_directory_swapped_for_symlink_refuses_immediately() {
    crate::require_termd!();
    let _termd_guard = agent_termd::testing::setup();

    for (case_name, agent_name, populate_outside_file) in [
        ("populated_outside_target", "worker_pop", true),
        ("empty_outside_target", "worker_empty", false),
    ] {
        let root = short_tempdir();
        let outside = short_tempdir();
        let agy_dir = root.path().join("agy").join("brain");
        let sid = "swap-unwritten-1234";
        let proj_dir = agy_dir.join(sid).join(".system_generated").join("logs");
        fs::create_dir_all(&proj_dir).unwrap();

        let cfg = agent_base::config::Config {
            termd_namespace: "agents".into(),
            database_path: root.path().join("rmuxai.db").to_string_lossy().into_owned(),
            log_dir: root.path().join("logs").to_string_lossy().into_owned(),
            state_dir: root.path().join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "hub".into(),
            agy_brain_dir: Some(agy_dir.to_string_lossy().into_owned()),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let termd = Arc::new(
            agent_termd::Client::new(agent_termd::Options {
                namespace: "agents".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        let svc = Arc::new(AgentService::new(
            cfg.clone(),
            Arc::clone(&store),
            Arc::clone(&termd) as Arc<dyn agent_termd::Ops>,
            Arc::new(agent_backend::new_registry()),
            "test-build",
        ));
        create_live_agent(&store, &termd, agent_name, "agy");

        let expected_tx = proj_dir.join("transcript_full.jsonl");
        register_transcript(&svc, agent_name, "agy", &expected_tx);

        if populate_outside_file {
            append_lines(
                &outside.path().join("transcript_full.jsonl"),
                &[serde_json::json!({
                    "step_index": 0,
                    "type": "USER_INPUT",
                    "content": "OUTSIDE_SECRET_DATA"
                })],
            );
        }

        let (ctx, _) = make_ctx(cfg.clone(), Some(Arc::clone(&store)));
        ctx.set_termd(Arc::clone(&termd) as Arc<dyn agent_termd::Ops>);
        ctx.set_service(Arc::clone(&svc));
        let share = ctx.share().unwrap();

        let (park_tx, park_rx) = mpsc::channel::<PathBuf>();
        let park_tx = Mutex::new(Some(park_tx));
        let hooks = TailerTestHooks {
            on_phase1_park: Some(Arc::new(move |watched| {
                if let Some(tx) = park_tx.lock().unwrap().take() {
                    let _ = tx.send(watched.to_path_buf());
                }
            })),
            ..Default::default()
        };

        let resolved = super::open_transcript_stream_target(
            "hub".into(),
            super::StreamTargetKind::Session(sid.into()),
            true,
            Arc::clone(&svc),
            Some(share),
            None,
            super::super::transcript::MAX_SERVE_LINE_BYTES,
            None,
            hooks,
        )
        .unwrap_or_else(|e| panic!("{case_name}: expected unwritten wait open, got {e:?}"));
        let mut s = resolved.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            tail: true,
            ..Default::default()
        }))
        .unwrap();

        // Wait deterministically for Phase 1 to arm its watch on `proj_dir`.
        let watched = match park_rx.recv_timeout(TEST_TIMEOUT) {
            Ok(w) => w,
            Err(e) => {
                let mut r = BufReader::new(s);
                let frames = read_all_frames(&mut r);
                panic!("{case_name}: Phase 1 never parked ({e:?}); received frames: {frames:?}");
            }
        };
        assert_eq!(watched, proj_dir, "{case_name}");

        // Swap the watched directory for a symlink pointing outside `agy_dir`.
        let moved_dir = proj_dir.parent().unwrap().join("logs.moved");
        fs::rename(&proj_dir, &moved_dir).unwrap();
        symlink(outside.path(), &proj_dir).unwrap();

        let mut r = BufReader::new(s);
        let frames = read_all_frames(&mut r);
        resolved.on_close.unwrap()("eof", Duration::from_millis(1));
        let wire = serde_json::to_string(&frames).unwrap();
        assert!(
            !wire.contains("OUTSIDE_SECRET_DATA"),
            "{case_name}: leaked outside data: {wire}"
        );
        assert!(
            !wire.contains(&root.path().to_string_lossy().into_owned())
                && !wire.contains(&outside.path().to_string_lossy().into_owned()),
            "{case_name}: leaked host path: {wire}"
        );
        assert!(
            matches!(
                frames.as_slice(),
                [TranscriptStreamFrame::Error(e)]
                    if e.code == "refused" && e.message.contains("outside configured session directories")
            ),
            "{case_name}: expected immediate refused frame on directory symlink swap, got: {frames:?}"
        );
    }
}

/// Stage 5 fix round Lows 2, 4, 5, 11 on `stream.sock`:
/// - Low 5: `stream.sock` with `from_seq >= 0` hits a warm `OP_TRANSCRIPT`
///   checkpoint when `from_seq == next_seq`, and safely misses when resuming
///   mid-line (`from_seq < next_seq`).
/// - Low 2: nested missing `log_dir` where multiple levels appear together
///   immediately upgrades without parking (`still_needs_upgrade -> more_disk_work`).
/// - Low 11: re-arm rechecks path identity `(dev, ino)` so an atomic file
///   replacement across re-arm emits `SessionChanged` instead of reading the
///   old unlinked fd.
/// - Low 4 / Low 3: resuming with a valid `session_token` after an in-place
///   rewrite/truncation or mid-line offset returns `SessionChanged`.
#[test]
fn s5fix_lows_2_4_5_11_stream_checkpoint_upgrade_rearm_and_session_changed() {
    let _termd_guard = agent_termd::testing::setup();
    // --- Part A: Low 5 (`from_seq >= 0` warm checkpoint hit & mid-line miss) ---
    {
        let dir = short_tempdir();
        let (cfg, store, termd, svc) = make_svc(dir.path(), "hub");
        create_live_agent(&store, &termd, "worker", "claude");
        let tx = dir.path().join("low5-stream.jsonl");
        let l1 = claude_user_line("u1", "start", "2026-08-01T12:00:00Z");
        let l1_len = serde_json::to_string(&l1).unwrap().len();
        let l2 = serde_json::json!({
            "type": "assistant",
            "uuid": "a-multi",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "piece 0"},
                    {"type": "text", "text": "piece 1"},
                    {"type": "text", "text": "piece 2"}
                ]
            }
        });
        append_lines(&tx, &[l1, l2]);
        register_transcript(&svc, "worker", "claude", &tx);

        // Warm the shared `OP_TRANSCRIPT` checkpoint cache via `serve_transcript`.
        let (ctx, _) = make_ctx(cfg, Some(Arc::clone(&store)));
        let page = serve_transcript(
            &ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(page.next_from, (l1_len + 1) as i64);
        // Line 1 is seq 0; line 2 emits 3 events with seq 1, 2, 3.
        assert_eq!(page.next_seq, 3);

        // 1. Transition to `stream.sock` with `from = page.next_from, from_seq = page.next_seq`
        //    MUST hit the warm checkpoint!
        let hit = Arc::new(AtomicBool::new(false));
        let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                used_checkpoint: Some(Arc::clone(&hit)),
                ..Default::default()
            });
        let res = resolver.connect("leaf", "transcript/worker").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: page.next_from,
            from_seq: page.next_seq,
            session_token: page.session_token.clone(),
            ..Default::default()
        }))
        .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(
            hit.load(Ordering::SeqCst),
            "stream.sock must hit warm OP_TRANSCRIPT checkpoint when from_seq == next_seq"
        );
        append_lines(
            &tx,
            &[claude_user_line(
                "u2",
                "after warm hit",
                "2026-08-01T12:00:02Z",
            )],
        );
        let ev = loop {
            match read_frame(&mut r).expect("expected live event after warm checkpoint hit") {
                TranscriptStreamFrame::Event(m) => break m,
                TranscriptStreamFrame::Session(_) => continue,
                other => panic!("unexpected frame: {other:?}"),
            }
        };
        assert_eq!(ev["prompt"]["text"], "after warm hit");
        drop(r);
        res.on_close.unwrap()("peer_closed", Duration::from_millis(1));

        // 2. Re-warm checkpoint, then dial mid-line `from_seq = 1` -> MUST miss
        //    the checkpoint and emit `seq = 2, 3` + `u2`.
        let page2 = serve_transcript(
            &ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let hit2 = Arc::new(AtomicBool::new(false));
        let resolver2 = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                used_checkpoint: Some(Arc::clone(&hit2)),
                ..Default::default()
            });
        let res2 = resolver2.connect("leaf", "transcript/worker").unwrap();
        let mut s2 = res2.stream;
        s2.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s2.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: page.next_from,
            from_seq: 1,
            session_token: page2.session_token.clone(),
            ..Default::default()
        }))
        .unwrap();
        let mut r2 = BufReader::new(s2);
        assert!(matches!(
            read_frame(&mut r2),
            Some(TranscriptStreamFrame::Session(_))
        ));
        let mut got_seqs = Vec::new();
        for _ in 0..3 {
            let ev = loop {
                match read_frame(&mut r2).expect("expected mid-line resumed event") {
                    TranscriptStreamFrame::Event(m) => break m,
                    TranscriptStreamFrame::Session(_) => continue,
                    other => panic!("unexpected frame: {other:?}"),
                }
            };
            got_seqs.push((ev["at"].as_i64().unwrap(), ev["seq"].as_i64().unwrap()));
        }
        assert!(
            !hit2.load(Ordering::SeqCst),
            "mid-line from_seq < last_line_seq must not reuse checkpoint"
        );
        assert_eq!(got_seqs[0], (page.next_from, 2));
        assert_eq!(got_seqs[1], (page.next_from, 3));
        assert!(got_seqs[2].0 > page.next_from);
        drop(r2);
        res2.on_close.unwrap()("peer_closed", Duration::from_millis(1));

        // 3. Low 3 / Low 4 on stream.sock: mid-line `from` with matching
        //    `session_token` emits `SessionChanged` (not `bad_request`).
        let res3 = resolver2.connect("leaf", "transcript/worker").unwrap();
        let mut s3 = res3.stream;
        s3.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s3.write_all(&start_line_bytes(&TranscriptStreamStart {
            from: 1, // mid-line inside line 1
            session_token: page2.session_token,
            ..Default::default()
        }))
        .unwrap();
        let mut r3 = BufReader::new(s3);
        let frames3 = read_all_frames(&mut r3);
        res3.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            matches!(
                frames3.as_slice(),
                [TranscriptStreamFrame::SessionChanged(_)]
            ),
            "expected SessionChanged for invalidated cursor with valid token, got: {frames3:?}"
        );
    }

    // --- Part B: Low 2 + Low 11 (multi-level re-arm upgrade + atomic replace identity check) ---
    {
        let dir = short_tempdir();
        let deep_log_dir = dir.path().join("deep").join("nested").join("logs");
        let cfg = agent_base::config::Config {
            termd_namespace: "agents".into(),
            database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
            log_dir: deep_log_dir.to_string_lossy().into_owned(),
            state_dir: dir.path().join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "hub".into(),
            ..Default::default()
        };
        fs::create_dir_all(&cfg.state_dir).unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let termd = Arc::new(
            agent_termd::Client::new(agent_termd::Options {
                namespace: "agents".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        let svc = Arc::new(AgentService::new(
            cfg.clone(),
            Arc::clone(&store),
            Arc::clone(&termd) as Arc<dyn agent_termd::Ops>,
            Arc::new(agent_backend::new_registry()),
            "test-build",
        ));
        create_live_agent(&store, &termd, "worker3", "claude");
        let tx = dir.path().join("sess-rearm.jsonl");
        append_lines(
            &tx,
            &[claude_user_line(
                "u1",
                "before nested mkdir",
                "2026-08-01T12:00:00Z",
            )],
        );
        set_state(
            &store,
            "worker3",
            STATE_KEY_TRANSCRIPT,
            &tx.to_string_lossy(),
        );

        let (rearm_tx, rearm_rx) = mpsc::channel::<()>();
        let resolver = BusServiceResolver::new("hub".into(), false, Arc::clone(&svc))
            .with_serve_remote_transcript(true)
            .with_tailer_hooks(TailerTestHooks {
                on_rearm: Some(Arc::new(move || {
                    let _ = rearm_tx.send(());
                })),
                ..Default::default()
            });

        let res = resolver.connect("leaf", "transcript/worker3").unwrap();
        let mut s = res.stream;
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.write_all(&start_line_bytes(&TranscriptStreamStart::default()))
            .unwrap();
        let mut r = BufReader::new(s);
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Session(_))
        ));
        assert!(matches!(
            read_frame(&mut r),
            Some(TranscriptStreamFrame::Event(_))
        ));

        // Create ALL nested directories at once: first re-arm watches `deep`,
        // sees `still_needs_upgrade == true`, and MUST set `more_disk_work = true`
        // to immediately upgrade through `deep/nested` onto `deep/nested/logs`
        // without parking!
        fs::create_dir_all(&deep_log_dir).unwrap();
        // Wait for the final re-arm onto `deep/nested/logs` (at least one re-arm
        // fires, and once `deep/nested/logs` is watched, atomic replace of `tx`
        // or writing `<deep_log_dir>/worker3.transcripts` wakes immediately).
        rearm_rx
            .recv_timeout(TEST_TIMEOUT)
            .expect("Phase 2 did not re-arm when nested log_dir appeared");

        // Now atomically replace `tx` with a new inode via rename (Low 11) and
        // verify `SessionChanged` is emitted immediately.
        let tx_new = dir.path().join("sess-rearm-replacement.jsonl");
        append_lines(
            &tx_new,
            &[claude_user_line(
                "u-rep",
                "replaced inode",
                "2026-08-01T12:00:05Z",
            )],
        );
        fs::rename(&tx_new, &tx).unwrap();
        let rest = read_all_frames(&mut r);
        res.on_close.unwrap()("eof", Duration::from_millis(1));
        assert!(
            rest.iter()
                .any(|f| matches!(f, TranscriptStreamFrame::SessionChanged(_))),
            "expected SessionChanged after nested re-arm upgrade and atomic replace, got: {rest:?}"
        );
    }
}
