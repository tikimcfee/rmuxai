//! End-to-end integration tests for `agent screen --mux --socket PATH [--parent-pid PID]`.
//!
//! Exercises the real `agent` binary against real linked `agent-busd` routers
//! (two serving hosts + a viewer host), real `AgentService` + `RpcHandler::watch_bus`,
//! and real scratch `g3d-termd` namespaces. All assertions are event-driven
//! (zero sleeps, zero clock-bound assertions).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_base::config::Config;
use agent_bus::{
    ALL_OPS, DaemonConfig, Subscription, connect_local, init_identity, installed_busd, serve_rpc,
    start_daemon, subject_alive, trust_peer,
};
use agent_service::{
    AGENT_STATUS_ENDED, AgentService, RpcExtras, StatusReport, new_rpc_handler_with,
};
use agent_store::Store;
use agent_termd::Ops;
use agent_termd::testing;
use g3d_wire::frame::{self, Frame, FrameDecoder, ty};
use serde_json::{Value, json};

const AGENT_BIN: &str = env!("CARGO_BIN_EXE_agent");
const MAX_SOCKET_PATH: usize = 103;
/// Generous bound used ONLY to fail a hung test (never to assert speed).
const TEST_WAIT: Duration = Duration::from_secs(20);

fn short_tempdir(prefix: &str) -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus/bus.sock");
    assert!(
        sock.as_os_str().len() <= MAX_SOCKET_PATH,
        "socket path {} exceeds {MAX_SOCKET_PATH}-byte sun_path limit",
        sock.display()
    );
    dir
}

fn dial_termd(ns: &str) -> g3d::Client {
    g3d::Client::connect(&agent_termd::socket_path(ns), "mux-test").unwrap()
}

fn status_follow(ns: &str) -> g3d::Client {
    let mut conn = dial_termd(ns);
    let _: g3d_wire::StatusFollowReply = conn
        .request(g3d_wire::Op::StatusFollow(g3d_wire::StatusFollow {
            interval_ms: Some(1),
        }))
        .unwrap();
    conn
}

fn wait_status(
    conn: &mut g3d::Client,
    pred: impl Fn(&g3d_wire::Status) -> bool,
) -> g3d_wire::Status {
    for f in conn.take_backlog() {
        if f.ty == ty::EVENT
            && let Ok(g3d_wire::Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return *st;
        }
    }
    let deadline = Instant::now() + TEST_WAIT;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "status_follow condition never met");
        conn.set_read_timeout(Some(rem)).unwrap();
        let f = conn.read_frame().unwrap();
        if f.ty == ty::EVENT
            && let Ok(g3d_wire::Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return *st;
        }
    }
}

fn wait_alive(sub: &mut Subscription, want_subject: &str, want_delete: bool) {
    let deadline = Instant::now() + TEST_WAIT;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(
            !rem.is_zero(),
            "never saw alive event (delete={want_delete}) for {want_subject}"
        );
        let msg = sub.next_msg(rem).unwrap();
        if msg.subject == want_subject && msg.is_delete() == want_delete {
            return;
        }
    }
}

fn make_service(data_dir: &Path, host: &str, agents_ns: &str) -> Arc<AgentService> {
    let db = data_dir.join("agents.db");
    let store = Arc::new(Store::open(&db).unwrap());
    let cfg = Config {
        backend: "shell".into(),
        database_path: db.to_string_lossy().into_owned(),
        log_dir: data_dir.join("logs").to_string_lossy().into_owned(),
        state_dir: data_dir.join("state").to_string_lossy().into_owned(),
        host: host.into(),
        termd_namespace: agents_ns.into(),
        session_prefix: "agent-".into(),
        ..Config::default()
    };
    cfg.ensure_dirs().unwrap();
    let termd = agent_termd::Client::new(agent_termd::Options {
        namespace: agents_ns.into(),
        ..Default::default()
    })
    .unwrap();
    Arc::new(AgentService::new(
        cfg,
        store,
        Arc::new(termd) as Arc<dyn Ops>,
        Arc::new(agent_backend::new_registry()),
        "",
    ))
}

fn write_viewer_config(root: &Path, host: &str, agents_ns: &str) -> PathBuf {
    let cfg_path = root.join("cfg.json");
    let cfg = json!({
        "backend": "shell",
        "database_path": root.join("agents.db").to_string_lossy(),
        "log_dir": root.join("logs").to_string_lossy(),
        "state_dir": root.join("state").to_string_lossy(),
        "host": host,
        "termd_namespace": agents_ns,
    });
    std::fs::write(&cfg_path, cfg.to_string()).unwrap();
    cfg_path
}

/// Real `agent screen --mux --socket PATH [--parent-pid PID]` subprocess
/// with piped stdin, stdout, and stderr.
struct MuxChild {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    sock: PathBuf,
    stdout_drain: Option<std::thread::JoinHandle<Vec<u8>>>,
    stderr_drain: Option<std::thread::JoinHandle<String>>,
}

impl MuxChild {
    fn spawn(cfg_path: &Path, sock: &Path, parent_pid: Option<u32>) -> Self {
        Self::spawn_with_env(cfg_path, sock, parent_pid, &[])
    }

    fn spawn_with_env(
        cfg_path: &Path,
        sock: &Path,
        parent_pid: Option<u32>,
        extra_env: &[(&str, &std::ffi::OsStr)],
    ) -> Self {
        let mut cmd = Command::new(AGENT_BIN);
        cmd.env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .env_remove("AGENT_NAME")
            .arg("--backend-config")
            .arg(cfg_path)
            .arg("screen")
            .arg("--mux")
            .arg("--socket")
            .arg(sock);
        if let Some(pid) = parent_pid {
            cmd.arg("--parent-pid").arg(pid.to_string());
        }
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning agent screen --mux");
        let stdin = child.stdin.take();
        let mut stdout = child.stdout.take().expect("stdout pipe");
        let stderr = child.stderr.take().expect("stderr pipe");
        let mut reader = BufReader::new(stderr);
        let mut first_line = String::new();
        let n = reader
            .read_line(&mut first_line)
            .expect("reading mux ready notice");
        assert!(
            n > 0 && first_line.contains("Serving multiplexed remote screens"),
            "unexpected mux startup stderr: {first_line:?}"
        );
        let stdout_drain = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout.read_to_end(&mut buf);
            buf
        });
        let stderr_drain = std::thread::spawn(move || {
            let mut rest = String::new();
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line) {
                if n == 0 {
                    break;
                }
                rest.push_str(&line);
                line.clear();
            }
            rest
        });
        Self {
            child: Some(child),
            stdin,
            sock: sock.to_path_buf(),
            stdout_drain: Some(stdout_drain),
            stderr_drain: Some(stderr_drain),
        }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child already waited").id()
    }

    fn close_stdin(&mut self) {
        self.stdin.take();
    }

    /// Waits for the bridge child to exit AND for BOTH its stdout and stderr
    /// pipes to reach EOF, with zero timers (blocking `wait` + blocking pipe
    /// `read_to_end` joins). If any thread or child outlived the bridge holding
    /// stdio, this blocks instead of succeeding.
    fn wait_exit(&mut self) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("child already waited");
        let st = child.wait().expect("waiting on mux child");
        let stdout = self
            .stdout_drain
            .take()
            .expect("stdout drain")
            .join()
            .expect("stdout pipe reached EOF");
        let _stderr = self
            .stderr_drain
            .take()
            .expect("stderr drain")
            .join()
            .expect("stderr pipe reached EOF");
        assert!(
            stdout.is_empty(),
            "agent screen --mux must write nothing to stdout, got {:?}",
            String::from_utf8_lossy(&stdout)
        );
        st
    }
}

impl Drop for MuxChild {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        if let Some(t) = self.stdout_drain.take() {
            let _ = t.join();
        }
        if let Some(t) = self.stderr_drain.take() {
            let _ = t.join();
        }
        let _ = std::fs::remove_file(&self.sock);
    }
}

/// Client speaking termd 1.8 + mux protocol to `agent screen --mux`.
struct MuxClient {
    sock: UnixStream,
    dec: FrameDecoder,
    next_req: u64,
    buffered: Vec<Frame>,
}

impl MuxClient {
    fn connect(path: &Path) -> Self {
        let sock = UnixStream::connect(path).expect("connecting to mux socket");
        sock.set_read_timeout(Some(TEST_WAIT)).unwrap();
        Self {
            sock,
            dec: FrameDecoder::default(),
            next_req: 1,
            buffered: Vec::new(),
        }
    }

    fn send(&mut self, ty: u8, stream: u32, payload: &[u8]) {
        self.sock
            .write_all(&frame::encode(ty, stream, payload))
            .unwrap();
    }

    fn send_req(&mut self, mut body: Value) -> u64 {
        let req = self.next_req;
        self.next_req += 1;
        body.as_object_mut()
            .unwrap()
            .insert("req".into(), json!(req));
        self.send(ty::REQUEST, 0, body.to_string().as_bytes());
        req
    }

    fn read_raw(&mut self) -> Option<Frame> {
        let mut buf = [0u8; 64 << 10];
        loop {
            if let Some(f) = self.dec.next_frame().unwrap() {
                return Some(f);
            }
            match self.sock.read(&mut buf) {
                Ok(0) => return None,
                Ok(n) => self.dec.feed(&buf[..n]),
                Err(e) => {
                    let events: Vec<String> = self
                        .buffered
                        .iter()
                        .filter(|f| f.ty == ty::EVENT || f.ty == ty::REPLY || f.ty == ty::ERROR)
                        .map(|f| {
                            format!(
                                "ty={:#x} h={} {}",
                                f.ty,
                                f.stream,
                                String::from_utf8_lossy(&f.payload)
                            )
                        })
                        .collect();
                    panic!(
                        "reading mux socket failed ({e}); buffered control frames ({}): {events:#?}",
                        events.len()
                    );
                }
            }
        }
    }

    fn next_frame(&mut self) -> Frame {
        if !self.buffered.is_empty() {
            return self.buffered.remove(0);
        }
        self.read_raw().expect("mux socket closed unexpectedly")
    }

    fn hello(&mut self) -> Value {
        self.send(
            ty::HELLO,
            0,
            json!({"proto": [1, 8], "client": "wall-test/0.1"})
                .to_string()
                .as_bytes(),
        );
        let f = self.next_frame();
        assert_eq!(f.ty, ty::WELCOME);
        serde_json::from_slice(&f.payload).unwrap()
    }

    /// Reads until `pred` matches a frame, preserving non-matching frames in
    /// `self.buffered` so later assertions still see them in order!
    fn expect_frame(&mut self, what: &str, pred: impl Fn(&Frame) -> bool) -> Frame {
        if let Some(i) = self.buffered.iter().position(&pred) {
            return self.buffered.remove(i);
        }
        let deadline = Instant::now() + TEST_WAIT;
        loop {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            let f = self
                .read_raw()
                .unwrap_or_else(|| panic!("mux socket closed while waiting for {what}"));
            if pred(&f) {
                return f;
            }
            self.buffered.push(f);
        }
    }

    fn expect_reply(&mut self, req: u64) -> Value {
        let f = self.expect_frame(&format!("REPLY req={req}"), |f| {
            f.ty == ty::REPLY
                && serde_json::from_slice::<Value>(&f.payload)
                    .is_ok_and(|v| v["req"].as_u64() == Some(req))
        });
        serde_json::from_slice(&f.payload).unwrap()
    }

    fn expect_link(&mut self, handle: u32, want_state: &str) -> Value {
        let f = self.expect_frame(
            &format!("EVENT link state={want_state} on handle={handle}"),
            |f| {
                f.ty == ty::EVENT
                    && f.stream == handle
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == want_state)
            },
        );
        serde_json::from_slice(&f.payload).unwrap()
    }

    fn expect_repaint(&mut self, handle: u32) -> Frame {
        self.expect_frame(&format!("REPAINT on handle={handle}"), |f| {
            f.ty == ty::REPAINT && f.stream == handle
        })
    }

    fn expect_output_contains(&mut self, handle: u32, needle: &str) {
        let mut acc = Vec::new();
        // Check already-buffered OUTPUT frames for this handle first.
        let mut kept = Vec::new();
        for f in std::mem::take(&mut self.buffered) {
            if f.ty == ty::OUTPUT && f.stream == handle {
                acc.extend_from_slice(&f.payload[frame::OUTPUT_PREFIX..]);
            } else {
                kept.push(f);
            }
        }
        self.buffered = kept;
        let deadline = Instant::now() + TEST_WAIT;
        while !String::from_utf8_lossy(&acc).contains(needle) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {needle:?} on handle {handle}; saw {:?}",
                String::from_utf8_lossy(&acc)
            );
            let f = self
                .read_raw()
                .expect("mux socket closed waiting for output");
            if f.ty == ty::OUTPUT && f.stream == handle {
                acc.extend_from_slice(&f.payload[frame::OUTPUT_PREFIX..]);
            } else {
                self.buffered.push(f);
            }
        }
    }

    fn subscribe_live(&mut self, id: &str, role: &str) -> (u32, Value, Value) {
        let req = self.send_req(json!({
            "op": "subscribe",
            "id": id,
            "mode": "raw",
            "role": role,
            "flow": "lossy",
            "history_rows": 0,
        }));
        let reply = self.expect_reply(req);
        assert_eq!(reply["ok"], true, "subscribe {id}: {reply}");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        assert!(handle >= 1);
        // Strict order check: `link live` comes BEFORE `REPAINT`!
        let mut saw_live = None;
        let mut saw_repaint = false;
        while !saw_repaint {
            let f = self.expect_frame(&format!("live/repaint for handle {handle}"), |f| {
                f.stream == handle && (f.ty == ty::REPAINT || f.ty == ty::EVENT)
            });
            if f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["ev"] == "link" {
                    assert_eq!(
                        v["state"], "live",
                        "unexpected link event on subscribe: {v}"
                    );
                    assert!(!saw_repaint, "link live arrived AFTER REPAINT!");
                    saw_live = Some(v);
                }
            } else if f.ty == ty::REPAINT {
                assert!(saw_live.is_some(), "REPAINT arrived BEFORE link live!");
                saw_repaint = true;
            }
        }
        (handle, reply, saw_live.unwrap())
    }
}

/// Ensures only one test touches `agent_termd::testing`'s process-global guard at a time.
static TEST_SERIAL: Mutex<()> = Mutex::new(());

#[test]
fn multi_host_mux_protocol_and_liveness() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _termd_guard = testing::require();

    // 1. Create scratch termd namespaces and terminals:
    //    - agents: agent-worker (host-a), agent-gone-ag (host-b)
    //    - rs-wall-a: t1 (host-a)
    //    - rs-wall-b: t2, t-exit, t-died, t-later (host-b)
    //    - reset-ns: r1, r2 (host-b; later restarted with a new instance)
    let empty_env = HashMap::new();
    let agents_ops = testing::new_test_client("agents");
    agents_ops
        .create_session("agent-worker", &empty_env)
        .unwrap();
    agents_ops
        .create_session("agent-gone-ag", &empty_env)
        .unwrap();

    let wall_a_ops = testing::new_test_client("rs-wall-a");
    wall_a_ops.create_session("t1", &empty_env).unwrap();

    let wall_b_ops = testing::new_test_client("rs-wall-b");
    wall_b_ops.create_session("t2", &empty_env).unwrap();
    wall_b_ops.create_session("t-exit", &empty_env).unwrap();
    wall_b_ops.create_session("t-died", &empty_env).unwrap();
    wall_b_ops.create_session("t-later", &empty_env).unwrap();

    let reset_ops = testing::new_test_client("reset-ns");
    reset_ops.create_session("r1", &empty_env).unwrap();
    reset_ops.create_session("r2", &empty_env).unwrap();

    let wall_a_welcome = dial_termd("rs-wall-a").welcome;
    let wall_b_welcome = dial_termd("rs-wall-b").welcome;
    let reset_old_instance = dial_termd("reset-ns").welcome.instance.unwrap_or_default();
    assert!(!reset_old_instance.is_empty());

    // 2. Start 3-node bus cluster: host-a (hub), host-b (leaf), viewer (leaf).
    let dir_a = short_tempdir("mx-a-");
    let dir_b = short_tempdir("mx-b-");
    let dir_v = short_tempdir("mx-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_b = dir_b.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_b, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_b = init_identity(&bus_b, "host-b").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
    trust_peer(&bus_a, id_b.public_bundle("")).unwrap();
    trust_peer(&bus_a, id_v.public_bundle("")).unwrap();

    let daemon_a = start_daemon(DaemonConfig {
        dir: bus_a.clone(),
        host: "host-a".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let url_a = format!("tls://{}", daemon_a.leaf_addr());
    trust_peer(&bus_b, id_a.public_bundle(&url_a)).unwrap();
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();

    let daemon_b = start_daemon(DaemonConfig {
        dir: bus_b.clone(),
        host: "host-b".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    await_::until("host-b and viewer linked to host-a", || {
        let n = daemon_a.linked_peers();
        (format!("{n} peers"), n == 2)
    });

    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_b = connect_local(&bus_b, "host-b").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();

    // Register agents on host-a and host-b.
    let svc_a = make_service(dir_a.path(), "host-a", "agents");
    svc_a
        .storage()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "agent-worker".into(),
            backend: "shell".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .unwrap();

    let svc_b = make_service(dir_b.path(), "host-b", "agents");
    svc_b
        .storage()
        .create_agent(&agent_store::Agent {
            name: "gone-ag".into(),
            session_name: "agent-gone-ag".into(),
            backend: "shell".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .unwrap();

    // Serve RPCs + Alive on host-a and host-b (serve_rpc BEFORE declare_alive).
    let mut viewer_alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();

    let handler_a = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a.watch_bus(conn_a.clone()).unwrap();
    let _rpc_a = serve_rpc(&conn_a, "host-a", Arc::clone(&handler_a) as _, ALL_OPS).unwrap();
    let _alive_a = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-a"), false);

    let handler_b = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_b),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_b.watch_bus(conn_b.clone()).unwrap();
    let rpc_b = serve_rpc(&conn_b, "host-b", Arc::clone(&handler_b) as _, ALL_OPS).unwrap();
    let alive_b = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    // Also serve RPCs on the viewer's own host so we verify "this host's own
    // name also works" in `<host>/<ns>/<terminal>`.
    let own_wall_ops = testing::new_test_client("own-wall");
    own_wall_ops.create_session("v1", &empty_env).unwrap();
    let svc_v = make_service(dir_v.path(), "viewer", "agents");
    let handler_v = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_v),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_v.watch_bus(conn_v.clone()).unwrap();
    let _rpc_v = serve_rpc(&conn_v, "viewer", Arc::clone(&handler_v) as _, ALL_OPS).unwrap();
    let _alive_v = conn_v.declare_alive(&subject_alive("viewer")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("viewer"), false);

    // 3. Start the real `agent screen --mux` subprocess on `viewer`.
    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let mux_sock = dir_v.path().join("mux.sock");
    let mut mux = MuxChild::spawn(&viewer_cfg, &mux_sock, None);
    let mode = std::fs::metadata(&mux_sock).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);

    let mut c = MuxClient::connect(&mux_sock);

    // -------------------------------------------------------------------------
    // A. Handshake (WELCOME contract)
    // -------------------------------------------------------------------------
    let welcome = c.hello();
    assert_eq!(welcome["proto"], json!([1, 8]), "{welcome}");
    assert!(
        welcome["daemon"]
            .as_str()
            .unwrap_or("")
            .starts_with("agent-screen-mux/"),
        "{welcome}"
    );
    assert!(
        welcome.get("ns").is_none(),
        "WELCOME must omit ns: {welcome}"
    );
    assert!(
        !welcome["instance"].as_str().unwrap_or("").is_empty(),
        "{welcome}"
    );
    assert_eq!(welcome["generation"], 1, "{welcome}");
    assert_eq!(
        welcome["features"],
        json!(["raw", "key", "paste", "mouse", "view", "link_state", "mux"]),
        "{welcome}"
    );

    // -------------------------------------------------------------------------
    // B. Subscribe across two serving hosts + shorthand + strict frame order
    // -------------------------------------------------------------------------
    let (h_a1, rep_a1, live_a1) = c.subscribe_live("host-a/rs-wall-a/t1", "attach");
    assert_eq!(
        rep_a1["instance"],
        wall_a_welcome.instance.as_deref().unwrap()
    );
    assert_eq!(rep_a1["generation"], wall_a_welcome.generation.unwrap());
    assert_eq!(live_a1["host"], "host-a");
    assert_eq!(live_a1["ns"], "rs-wall-a");
    assert_eq!(live_a1["terminal"], "t1");

    let (h_aw, _rep_aw, live_aw) = c.subscribe_live("worker@host-a", "attach");
    assert_eq!(live_aw["host"], "host-a");
    assert_eq!(live_aw["ns"], "agents");
    assert_eq!(live_aw["terminal"], "agent-worker");

    let (h_b2, rep_b2, _live_b2) = c.subscribe_live("host-b/rs-wall-b/t2", "attach");
    assert_eq!(
        rep_b2["instance"],
        wall_b_welcome.instance.as_deref().unwrap()
    );

    let (h_exit, _, _) = c.subscribe_live("host-b/rs-wall-b/t-exit", "attach");
    let (h_died, _, _) = c.subscribe_live("host-b/rs-wall-b/t-died", "watch");
    let (h_gone_ag, _, _) = c.subscribe_live("gone-ag@host-b", "watch");
    let (h_r1, _, _) = c.subscribe_live("host-b/reset-ns/r1", "watch");
    let (h_r2, _, _) = c.subscribe_live("host-b/reset-ns/r2", "watch");
    let (h_own, _, live_own) = c.subscribe_live("viewer/own-wall/v1", "attach");
    assert_eq!(live_own["host"], "viewer");
    assert_eq!(live_own["ns"], "own-wall");
    assert_eq!(live_own["terminal"], "v1");
    c.send(ty::INPUT, h_own, b"printf 'own-%s\\n' host-ok\r");
    c.expect_output_contains(h_own, "own-host-ok");

    // All assigned bridge handles are distinct.
    let all_handles = [
        h_a1, h_aw, h_b2, h_exit, h_died, h_gone_ag, h_r1, h_r2, h_own,
    ];
    let unique: std::collections::HashSet<u32> = all_handles.into_iter().collect();
    assert_eq!(
        unique.len(),
        all_handles.len(),
        "handles collided: {all_handles:?}"
    );

    // -------------------------------------------------------------------------
    // C. Per-handle INPUT, key, paste, mouse, and view
    // -------------------------------------------------------------------------
    c.send(ty::INPUT, h_a1, b"seq 1 60; ");
    let r_paste = c.send_req(json!({
        "op": "paste",
        "handle": h_a1,
        "text": "printf 'mux-%s\\n' typed",
    }));
    let r_key = c.send_req(json!({
        "op": "key",
        "handle": h_a1,
        "code": "Enter",
        "key": "Enter",
    }));
    assert_eq!(c.expect_reply(r_paste)["ok"], true);
    assert_eq!(c.expect_reply(r_key)["ok"], true);
    c.expect_output_contains(h_a1, "mux-typed");

    // Mouse via Item::Mouse on h_a1 (enable SGR mouse tracking and read one click).
    c.send(
        ty::INPUT,
        h_a1,
        b"printf '\\033[?1000h\\033[?1006h'; printf 'ms-%s\\n' ready; while IFS= read -rsn1 ch; do printf '<%02x>' \"'$ch\"; done\r",
    );
    c.expect_output_contains(h_a1, "ms-ready");
    let r_mouse = c.send_req(json!({
        "op": "mouse",
        "handle": h_a1,
        "action": "press",
        "button": "left",
        "col": 2.0,
        "row": 1.0,
    }));
    assert_eq!(c.expect_reply(r_mouse)["ok"], true);
    c.expect_output_contains(h_a1, "<1b><5b><3c><30><3b><33><3b><32><4d>");
    // Ctrl-C to return shell prompt cleanly.
    let r_ctrlc = c.send_req(json!({
        "op": "key",
        "handle": h_a1,
        "code": "KeyC",
        "key": "c",
        "text": "c",
        "mods": ["Control"],
    }));
    assert_eq!(c.expect_reply(r_ctrlc)["ok"], true);

    // Per-stream scrollback `view`.
    let r_view = c.send_req(json!({"op": "view", "handle": h_a1, "delta": 5}));
    let v_rep = c.expect_reply(r_view);
    assert_eq!(v_rep["ok"], true, "{v_rep}");
    assert_eq!(v_rep["offset"], 5, "{v_rep}");
    c.expect_repaint(h_a1);
    let r_live = c.send_req(json!({"op": "view", "handle": h_a1, "live": true}));
    assert_eq!(c.expect_reply(r_live)["offset"], 0);
    c.expect_repaint(h_a1);

    // -------------------------------------------------------------------------
    // D. Live exit -> `EVENT exit` passes through, `closed` becomes `link ended`
    // -------------------------------------------------------------------------
    c.send(ty::INPUT, h_exit, b"exit 7\r");
    let mut saw_exit_ev = false;
    let mut saw_closed_ev = false;
    let ended_ev = loop {
        let f = c.expect_frame("exit/ended on h_exit", |f| {
            f.stream == h_exit && f.ty == ty::EVENT
        });
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        match v["ev"].as_str() {
            Some("exit") => {
                assert_eq!(v["code"], 7, "{v}");
                saw_exit_ev = true;
            }
            Some("closed") => {
                saw_closed_ev = true;
            }
            Some("link") if v["state"] == "ended" => break v,
            _ => {}
        }
    };
    assert!(saw_exit_ev, "EVENT exit must pass through on mux handle");
    assert!(!saw_closed_ev, "mux handle must never carry EVENT closed");
    assert_eq!(ended_ev["host"], "host-b");
    assert_eq!(ended_ev["ns"], "rs-wall-b");
    assert_eq!(ended_ev["terminal"], "t-exit");
    assert_eq!(ended_ev["ended_at_approx"], false);
    assert!(ended_ev["ended_at_ms"].as_u64().unwrap_or(0) > 0);
    assert_eq!(ended_ev["exit"], json!({"code": 7}));

    // Handle stays allocated in Ended: requests answer `unavailable`, INPUT gets error event.
    let r_unavail = c.send_req(json!({"op": "key", "handle": h_exit, "key": "a"}));
    assert_eq!(c.expect_reply(r_unavail)["error"]["code"], "unavailable");
    c.send(ty::INPUT, h_exit, b"x");
    let err_ev = c.expect_frame("EVENT error unavailable on ended handle", |f| {
        f.stream == h_exit
            && f.ty == ty::EVENT
            && serde_json::from_slice::<Value>(&f.payload)
                .is_ok_and(|v| v["ev"] == "error" && v["code"] == "unavailable")
    });
    assert_eq!(err_ev.stream, h_exit);

    // Dismiss via unsubscribe.
    let r_unsub = c.send_req(json!({"op": "unsubscribe", "handle": h_exit}));
    assert_eq!(c.expect_reply(r_unsub)["ok"], true);
    let r_unsub2 = c.send_req(json!({"op": "unsubscribe", "handle": h_exit}));
    assert_eq!(c.expect_reply(r_unsub2)["error"]["code"], "not_subscribed");

    // -------------------------------------------------------------------------
    // E. Stream-0 `list` & `probe`, plus protocol refusals
    // -------------------------------------------------------------------------
    let r_list = c.send_req(json!({"op": "list", "host": "host-a", "ns": "rs-wall-a"}));
    let list_rep = c.expect_reply(r_list);
    assert_eq!(list_rep["ok"], true, "{list_rep}");
    let terms = list_rep["terminals"].as_array().unwrap();
    assert_eq!(terms.len(), 1, "{list_rep}");
    assert_eq!(terms[0]["ns"], "rs-wall-a");
    assert_eq!(terms[0]["id"], "t1");
    assert!(terms[0]["cols"].as_u64().unwrap() > 0);

    let r_list_all = c.send_req(json!({"op": "list", "host": "host-a", "ns": "*"}));
    let list_all = c.expect_reply(r_list_all);
    assert_eq!(list_all["ok"], true, "{list_all}");
    assert!(
        list_all["terminals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["ns"] == "rs-wall-a" && t["id"] == "t1")
    );

    // Subscribe & per-handle refusals.
    for (body, want_code) in [
        (
            json!({"op": "subscribe", "id": "malformed", "mode": "raw", "role": "watch"}),
            "bad_request",
        ),
        (
            json!({"op": "subscribe", "id": "ghost-host/rs-wall/t1", "mode": "raw", "role": "watch"}),
            "no_host",
        ),
        (
            json!({"op": "subscribe", "id": "host-a/rs-wall-a/no-such-term", "mode": "raw", "role": "watch"}),
            "no_terminal",
        ),
        (
            json!({"op": "subscribe", "id": "host-a/rs-wall-a/t1", "mode": "raw", "role": "own"}),
            "unsupported",
        ),
        (
            json!({"op": "subscribe", "id": "host-a/rs-wall-a/t1", "mode": "raw", "role": "take"}),
            "unsupported",
        ),
        (
            json!({"op": "resize", "handle": h_a1, "cols": 100, "rows": 30}),
            "unsupported",
        ),
        (
            json!({"op": "take", "handle": h_a1, "cols": 100, "rows": 30}),
            "unsupported",
        ),
        (json!({"op": "own", "handle": h_a1}), "unsupported"),
        (json!({"op": "release", "handle": h_a1}), "unsupported"),
        (
            json!({"op": "key", "handle": 99999, "key": "a"}),
            "not_subscribed",
        ),
    ] {
        let req = c.send_req(body.clone());
        let rep = c.expect_reply(req);
        assert_eq!(rep["ok"], false, "{body} -> {rep}");
        assert_eq!(rep["error"]["code"], want_code, "{body} -> {rep}");
        assert!(
            rep.get("handle").is_none(),
            "refusal must carry no handle: {rep}"
        );
    }

    // -------------------------------------------------------------------------
    // F. Take host-b down: host-b handles get `link reconnecting host_offline`,
    //    host-a handles keep streaming, subscribe-while-offline works!
    // -------------------------------------------------------------------------
    drop(alive_b);
    drop(rpc_b);
    handler_b.stop();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), true);
    let t_alive_down = Instant::now();

    for (h, name) in [
        (h_b2, "t2"),
        (h_died, "t-died"),
        (h_gone_ag, "agent-gone-ag"),
        (h_r1, "r1"),
        (h_r2, "r2"),
    ] {
        let ev = c.expect_link(h, "reconnecting");
        assert_eq!(ev["host"], "host-b", "{name}: {ev}");
        assert_eq!(ev["reason"], "host_offline", "{name}: {ev}");
    }
    eprintln!(
        "[mux-test] host-b Alive(up:false) -> all 5 handles link reconnecting(host_offline): {:.2} ms",
        t_alive_down.elapsed().as_secs_f64() * 1000.0
    );

    // host-a handles keep streaming uninterrupted!
    c.send(ty::INPUT, h_a1, b"printf 'host-a-%s\\n' still-live\r");
    c.expect_output_contains(h_a1, "host-a-still-live");
    c.send(ty::INPUT, h_aw, b"printf 'agent-a-%s\\n' still-live\r");
    c.expect_output_contains(h_aw, "agent-a-still-live");

    // Non-live host-b handle refuses requests with `unavailable`.
    let r_off = c.send_req(json!({"op": "view", "handle": h_b2, "live": true}));
    assert_eq!(c.expect_reply(r_off)["error"]["code"], "unavailable");

    // Subscribe while host-b is down: REPLY with no size/seq/instance/generation,
    // then `EVENT link {state:"reconnecting", reason:"host_offline"}`.
    let r_sub_off = c.send_req(json!({
        "op": "subscribe",
        "id": "host-b/rs-wall-b/t-later",
        "mode": "raw",
        "role": "attach",
        "flow": "lossy",
        "history_rows": 0,
    }));
    let rep_off = c.expect_reply(r_sub_off);
    assert_eq!(rep_off["ok"], true, "{rep_off}");
    let h_later = rep_off["handle"].as_u64().unwrap() as u32;
    assert_eq!(rep_off["role"], "attach");
    for absent in ["seq", "cols", "rows", "instance", "generation"] {
        assert!(
            rep_off.get(absent).is_none(),
            "offline subscribe REPLY must omit {absent}: {rep_off}"
        );
    }
    let off_ev = c.expect_link(h_later, "reconnecting");
    assert_eq!(off_ev["reason"], "host_offline");
    assert_eq!(off_ev["terminal"], "t-later");

    // -------------------------------------------------------------------------
    // G. While host-b is offline:
    //    - plain shell `t-died` exits
    //    - agent `gone-ag` exits and host-b records its exact ended timestamp
    //    - namespace `reset-ns` restarts with a new instance (`r1` recreated, `r2` absent)
    // -------------------------------------------------------------------------
    wall_b_ops.kill_session("t-died").unwrap();
    agents_ops.kill_session("agent-gone-ag").unwrap();
    svc_b
        .report(
            "gone-ag",
            StatusReport {
                status: AGENT_STATUS_ENDED,
                event: "SessionEnd".into(),
                detail: "exited while offline".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let recorded_status = svc_b.status_info("gone-ag").unwrap();
    assert_eq!(recorded_status.reported_status, AGENT_STATUS_ENDED);
    let recorded_ended_ms =
        u64::try_from(recorded_status.reported_at.0.timestamp_millis()).unwrap();
    assert!(recorded_ended_ms > 0);

    // Stop `reset-ns` completely and start a brand-new daemon with a new instance.
    let mut rc = dial_termd("reset-ns");
    let _: Value = rc.request(g3d_wire::Op::Stop).unwrap();
    // Wait for EOF on `reset-ns` daemon connection (event, no sleep).
    while rc.read_frame().is_ok() {}
    drop(rc);
    reset_ops.create_session("r1", &empty_env).unwrap();
    let reset_new_instance = dial_termd("reset-ns").welcome.instance.unwrap_or_default();
    assert_ne!(
        reset_old_instance, reset_new_instance,
        "reset-ns did not get a new instance"
    );

    // -------------------------------------------------------------------------
    // H. Bring host-b back up -> live + REPAINT, ended (approx/exact), namespace_reset
    // -------------------------------------------------------------------------
    let handler_b2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_b),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_b2.watch_bus(conn_b.clone()).unwrap();
    let _rpc_b2 = serve_rpc(&conn_b, "host-b", Arc::clone(&handler_b2) as _, ALL_OPS).unwrap();
    let _alive_b2 = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    // Surviving `t2` and offline-subscribed `t-later`: `link live` BEFORE fresh `REPAINT`.
    for (h, label) in [(h_b2, "t2"), (h_later, "t-later")] {
        let mut saw_live = false;
        loop {
            let f = c.expect_frame(&format!("reopen {label}"), |f| {
                f.stream == h && (f.ty == ty::EVENT || f.ty == ty::REPAINT)
            });
            if f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["ev"] == "link" && v["state"] == "live" {
                    saw_live = true;
                }
            } else if f.ty == ty::REPAINT {
                assert!(saw_live, "reopen {label}: REPAINT arrived before link live");
                break;
            }
        }
    }
    // Typing into reconnected `t2` and `t-later` works immediately!
    c.send(ty::INPUT, h_b2, b"printf 'reconnected-%s\\n' ok\r");
    c.expect_output_contains(h_b2, "reconnected-ok");
    c.send(ty::INPUT, h_later, b"printf 'later-%s\\n' ok\r");
    c.expect_output_contains(h_later, "later-ok");

    // Exited plain shell `t-died`: `link ended` with `approx: true`, no `exit`.
    let died_ev = c.expect_link(h_died, "ended");
    assert_eq!(died_ev["ended_at_approx"], true, "{died_ev}");
    assert!(died_ev["ended_at_ms"].as_u64().unwrap_or(0) > 0);
    assert!(died_ev.get("exit").is_none(), "{died_ev}");

    // Exited agent `gone-ag@host-b`: `link ended` with exact host `reported_at` ms and `approx: false`.
    let gone_ev = c.expect_link(h_gone_ag, "ended");
    assert_eq!(gone_ev["ended_at_approx"], false, "{gone_ev}");
    assert_eq!(gone_ev["ended_at_ms"], recorded_ended_ms, "{gone_ev}");
    assert!(gone_ev.get("exit").is_none(), "{gone_ev}");

    // Namespace reset: both recreated `r1` and missing `r2` get `link lost namespace_reset`!
    let r1_lost = c.expect_link(h_r1, "lost");
    assert_eq!(r1_lost["reason"], "namespace_reset", "{r1_lost}");
    let r2_lost = c.expect_link(h_r2, "lost");
    assert_eq!(r2_lost["reason"], "namespace_reset", "{r2_lost}");

    // Stream-0 `probe` (with optional `reason` omitted or set) replies ok:true immediately.
    let r_probe_opt = c.send_req(json!({"op": "probe"}));
    assert_eq!(c.expect_reply(r_probe_opt)["ok"], true);
    let r_probe_net = c.send_req(json!({"op": "probe", "reason": "network"}));
    assert_eq!(c.expect_reply(r_probe_net)["ok"], true);

    // -------------------------------------------------------------------------
    // I. Non-agent namespace refusal (`non_agent_namespaces: false`)
    // -------------------------------------------------------------------------
    drop(_alive_b2);
    drop(_rpc_b2);
    handler_b2.stop();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), true);

    let handler_b3 = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_b),
        RpcExtras {
            non_agent_namespaces: Some(false),
            ..Default::default()
        },
    ));
    handler_b3.watch_bus(conn_b.clone()).unwrap();
    let _rpc_b3 = serve_rpc(&conn_b, "host-b", Arc::clone(&handler_b3) as _, ALL_OPS).unwrap();
    let _alive_b3 = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    // Wait for `h_b2` to observe `refused` on reopen!
    let b2_refused = c.expect_link(h_b2, "lost");
    assert_eq!(b2_refused["reason"], "refused", "{b2_refused}");

    let r_sub_refused = c.send_req(json!({
        "op": "subscribe",
        "id": "host-b/rs-wall-b/t2",
        "mode": "raw",
        "role": "watch",
    }));
    assert_eq!(c.expect_reply(r_sub_refused)["error"]["code"], "refused");

    let r_list_refused = c.send_req(json!({"op": "list", "host": "host-b", "ns": "rs-wall-b"}));
    assert_eq!(c.expect_reply(r_list_refused)["error"]["code"], "refused");

    // -------------------------------------------------------------------------
    // J. Host whose `--remote-ops` omits `screen` returns `refused` while up
    // -------------------------------------------------------------------------
    drop(_alive_b3);
    drop(_rpc_b3);
    handler_b3.stop();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), true);

    let ops_no_screen: Vec<&str> = ALL_OPS
        .iter()
        .copied()
        .filter(|&op| op != agent_bus::OP_SCREEN)
        .collect();
    let handler_b4 = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_b),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_b4.watch_bus(conn_b.clone()).unwrap();
    let _rpc_b4 = serve_rpc(
        &conn_b,
        "host-b",
        Arc::clone(&handler_b4) as _,
        &ops_no_screen,
    )
    .unwrap();
    let _alive_b4 = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    let r_no_screen = c.send_req(json!({
        "op": "subscribe",
        "id": "host-b/rs-wall-b/t2",
        "mode": "raw",
        "role": "watch",
    }));
    assert_eq!(c.expect_reply(r_no_screen)["error"]["code"], "refused");
    let r_list_no_screen = c.send_req(json!({"op": "list", "host": "host-b", "ns": "rs-wall-b"}));
    assert_eq!(c.expect_reply(r_list_no_screen)["error"]["code"], "refused");

    drop(c);
    mux.close_stdin();
    let st = mux.wait_exit();
    assert!(st.success(), "mux exit status: {st}");
    assert!(!mux_sock.exists(), "mux socket not removed on exit");

    drop(_alive_v);
    drop(_rpc_v);
    handler_v.stop();
    drop(_alive_b4);
    drop(_rpc_b4);
    handler_b4.stop();
    drop(_alive_a);
    drop(_rpc_a);
    handler_a.stop();
    conn_v.close();
    conn_b.close();
    conn_a.close();
    drop(daemon_v);
    drop(daemon_b);
    drop(daemon_a);
}

#[test]
fn mux_bridge_lifecycle_stdin_eof_parent_exit_and_token_reaping() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _termd_guard = testing::require();

    let wall_ops = testing::new_test_client("lc-wall");
    wall_ops.create_session("s1", &HashMap::new()).unwrap();
    let mut sf = status_follow("lc-wall");

    let dir_h = short_tempdir("lc-h-");
    let dir_v = short_tempdir("lc-v-");
    let bus_h = dir_h.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_h, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_h = init_identity(&bus_h, "hub").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
    trust_peer(&bus_h, id_v.public_bundle("")).unwrap();

    let daemon_h = start_daemon(DaemonConfig {
        dir: bus_h.clone(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let url_h = format!("tls://{}", daemon_h.leaf_addr());
    trust_peer(&bus_v, id_h.public_bundle(&url_h)).unwrap();
    let mut daemon_v = Some(
        start_daemon(DaemonConfig {
            dir: bus_v.clone(),
            host: "viewer".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap(),
    );
    await_::until("viewer linked to hub", || {
        let n = daemon_h.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let conn_h = connect_local(&bus_h, "hub").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();
    let mut v_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();

    let svc_h = make_service(dir_h.path(), "hub", "agents");
    let handler_h = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_h),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_h.watch_bus(conn_h.clone()).unwrap();
    let _rpc_h = serve_rpc(&conn_h, "hub", Arc::clone(&handler_h) as _, ALL_OPS).unwrap();
    let _alive_h = conn_h.declare_alive(&subject_alive("hub")).unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let count_subs = |st: &g3d_wire::Status| -> usize {
        st.terminals
            .iter()
            .find(|t| t.id == "s1")
            .map_or(0, |t| t.subscribers.len())
    };

    // --- Case 1: Bridge exits on stdin EOF and serving host reaps by token ---
    {
        let sock = dir_v.path().join("eof.sock");
        let mut mux = MuxChild::spawn(&viewer_cfg, &sock, None);
        let mut client = MuxClient::connect(&sock);
        client.hello();
        let (_h, _, _) = client.subscribe_live("hub/lc-wall/s1", "attach");
        // Both screen (watch) and input (attach) are open on hub's termd.
        wait_status(&mut sf, |st| count_subs(st) == 2);
        assert_eq!(handler_h.watched_handle_count(), 2);

        // Close bridge stdin while client socket is STILL open!
        mux.close_stdin();
        let status = mux.wait_exit();
        assert!(status.success(), "stdin EOF exit status: {status}");
        assert!(!sock.exists(), "socket file remained after stdin EOF exit");
        // Client sees EOF (after draining any frames already in flight).
        while client.read_raw().is_some() {}
        // Serving host reaps screen + input streams immediately via viewer token!
        wait_status(&mut sf, |st| count_subs(st) == 0);
        assert_eq!(handler_h.watched_handle_count(), 0);
    }

    // --- Case 2: Bridge exits on `--parent-pid` exit while stdin stays open ---
    {
        let mut dummy_parent = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawning dummy parent");
        let parent_in = dummy_parent.stdin.take();
        let parent_pid = dummy_parent.id();

        let sock = dir_v.path().join("ppid.sock");
        let mut mux = MuxChild::spawn(&viewer_cfg, &sock, Some(parent_pid));
        let mut client = MuxClient::connect(&sock);
        client.hello();
        let (_h, _, _) = client.subscribe_live("hub/lc-wall/s1", "attach");
        wait_status(&mut sf, |st| count_subs(st) == 2);
        assert_eq!(handler_h.watched_handle_count(), 2);

        // Close dummy parent's stdin so it exits cleanly while keeping bridge's stdin pipe OPEN!
        drop(parent_in);
        let _ = dummy_parent.wait();

        let status = mux.wait_exit();
        assert!(status.success(), "parent exit status: {status}");
        assert!(!sock.exists(), "socket file remained after parent exit");
        while client.read_raw().is_some() {}
        // Serving host reaps both streams by viewer token!
        wait_status(&mut sf, |st| count_subs(st) == 0);
        assert_eq!(handler_h.watched_handle_count(), 0);
    }

    // --- Case 3: Already-exited `--parent-pid` exits cleanly at startup ---
    {
        let mut gone = Command::new("true").spawn().unwrap();
        let dead_pid = gone.id();
        let _ = gone.wait();

        let sock = dir_v.path().join("deadppid.sock");
        let out = Command::new(AGENT_BIN)
            .env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .env_remove("AGENT_NAME")
            .arg("--backend-config")
            .arg(&viewer_cfg)
            .arg("screen")
            .arg("--mux")
            .arg("--socket")
            .arg(&sock)
            .arg("--parent-pid")
            .arg(dead_pid.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("running mux with dead parent pid");
        assert!(out.success(), "dead parent pid exit status: {out}");
        assert!(
            !sock.exists(),
            "socket file left behind after dead parent pid"
        );
    }

    // --- Case 4: Bridge exits cleanly on SIGTERM and reaps by token ---
    {
        let sock = dir_v.path().join("term.sock");
        let mut mux = MuxChild::spawn(&viewer_cfg, &sock, None);
        let mut client1 = MuxClient::connect(&sock);
        let mut client2 = MuxClient::connect(&sock);
        client1.hello();
        client2.hello();
        let (h1, _, _) = client1.subscribe_live("hub/lc-wall/s1", "watch");
        let (h2, _, _) = client2.subscribe_live("hub/lc-wall/s1", "watch");
        assert_ne!(h1, h2, "handles across connections must be unique");
        // Connection 1 cannot unsubscribe connection 2's handle.
        let bad_unsub = client1.send_req(json!({"op": "unsubscribe", "handle": h2}));
        assert_eq!(
            client1.expect_reply(bad_unsub)["error"]["code"],
            "not_subscribed"
        );
        wait_status(&mut sf, |st| count_subs(st) == 2);

        // SAFETY: sending SIGTERM to our own child process.
        assert_eq!(
            unsafe { libc::kill(mux.pid() as libc::pid_t, libc::SIGTERM) },
            0
        );
        let status = mux.wait_exit();
        assert!(status.success(), "SIGTERM exit status: {status}");
        assert!(!sock.exists(), "socket file remained after SIGTERM");
        while client1.read_raw().is_some() {}
        while client2.read_raw().is_some() {}
        wait_status(&mut sf, |st| count_subs(st) == 0);
        assert_eq!(handler_h.watched_handle_count(), 0);
    }

    // --- Case 5: Local `bus_down` when viewer's own busd stops, auto-recovers on restart ---
    {
        let sock = dir_v.path().join("busdown.sock");
        let mut mux = MuxChild::spawn(&viewer_cfg, &sock, None);
        let mut client = MuxClient::connect(&sock);
        client.hello();
        let (h, _, _) = client.subscribe_live("hub/lc-wall/s1", "watch");
        wait_status(&mut sf, |st| count_subs(st) == 1);

        // Stop viewer's own agent-busd (simulating local bus crash/restart).
        drop(v_sub);
        conn_v.close();
        daemon_v.take();

        let down_ev = client.expect_link(h, "reconnecting");
        assert_eq!(down_ev["reason"], "bus_down", "{down_ev}");
        wait_status(&mut sf, |st| count_subs(st) == 0);

        // Restart viewer's own agent-busd: bridge detects via inotify and reopens!
        daemon_v = Some(
            start_daemon(DaemonConfig {
                dir: bus_v.clone(),
                host: "viewer".into(),
                leaf_listen: String::new(),
                remote_ops: None,
                busd_path: Some(busd),
            })
            .unwrap(),
        );
        await_::until("viewer re-linked to hub", || {
            let n = daemon_h.linked_peers();
            (format!("{n} peers"), n == 1)
        });
        let mut saw_live = false;
        loop {
            let f = client.expect_frame("bus_down recovery live+repaint", |f| {
                f.stream == h && (f.ty == ty::EVENT || f.ty == ty::REPAINT)
            });
            if f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["ev"] == "link" && v["state"] == "live" {
                    saw_live = true;
                }
            } else if f.ty == ty::REPAINT {
                assert!(saw_live, "REPAINT arrived before link live after bus_down");
                break;
            }
        }
        drop(client);
        mux.close_stdin();
        assert!(mux.wait_exit().success());
        wait_status(&mut sf, |st| count_subs(st) == 0);
    }

    drop(_alive_h);
    drop(_rpc_h);
    handler_h.stop();
    conn_h.close();
    drop(daemon_v);
    drop(daemon_h);
}

type SharedTcpWriter = Arc<Mutex<Option<TcpStream>>>;
type SharedTcpWriters = Arc<Mutex<Vec<SharedTcpWriter>>>;

/// Userspace TCP proxy between `viewer`'s `agent-busd` and `hub`'s `agent-busd`
/// that can simulate a peer closing while the client is asleep (half-open until
/// the client transmits, which only `Conn::probe()` causes under a 1-hour lease).
struct HalfOpenProxy {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    half_open: Arc<AtomicBool>,
    peer_sockets: Arc<Mutex<Vec<TcpStream>>>,
    client_writers: SharedTcpWriters,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl HalfOpenProxy {
    fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let half_open = Arc::new(AtomicBool::new(false));
        let peer_sockets: Arc<Mutex<Vec<TcpStream>>> = Arc::default();
        let client_writers: SharedTcpWriters = Arc::default();

        let stop_cl = Arc::clone(&stop);
        let ho_cl = Arc::clone(&half_open);
        let ps_cl = Arc::clone(&peer_sockets);
        let cw_cl = Arc::clone(&client_writers);
        let accept_t = std::thread::spawn(move || {
            let mut inner = Vec::new();
            while !stop_cl.load(Ordering::SeqCst) {
                let mut pfd = libc::pollfd {
                    fd: std::os::fd::AsRawFd::as_raw_fd(&listener),
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: valid pollfd on open listener socket.
                let rc = unsafe { libc::poll(&mut pfd, 1, 50) };
                if rc <= 0 {
                    continue;
                }
                let Ok((client, _)) = listener.accept() else {
                    continue;
                };
                if ho_cl.load(Ordering::SeqCst) {
                    drop(client);
                    continue;
                }
                let Ok(server) = TcpStream::connect(target) else {
                    continue;
                };
                let _ = client.set_nodelay(true);
                let _ = server.set_nodelay(true);
                if let Ok(s_clone) = server.try_clone() {
                    ps_cl.lock().unwrap().push(s_clone);
                }
                let (mut c_rd, c_wr_raw) = (client.try_clone().unwrap(), client);
                let c_wr = Arc::new(Mutex::new(Some(c_wr_raw)));
                cw_cl.lock().unwrap().push(Arc::clone(&c_wr));
                let (mut s_rd, mut s_wr) = (server.try_clone().unwrap(), server);
                let ho1 = Arc::clone(&ho_cl);
                let ho2 = Arc::clone(&ho_cl);
                let c_wr_rd = Arc::clone(&c_wr);
                inner.push(std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match c_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho1.load(Ordering::SeqCst) {
                                    // Drop any duplicate writer fd so rst_close
                                    // closes the last fd and emits TCP RST at once!
                                    c_wr_rd.lock().unwrap().take();
                                    rst_close(c_rd);
                                    break;
                                }
                                if s_wr.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    let _ = s_wr.shutdown(std::net::Shutdown::Both);
                }));
                inner.push(std::thread::spawn(move || {
                    let mut buf = [0u8; 8192];
                    loop {
                        match s_rd.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if ho2.load(Ordering::SeqCst) {
                                    break;
                                }
                                let mut guard = c_wr.lock().unwrap();
                                let Some(ref mut wr) = *guard else { break };
                                if wr.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    if !ho2.load(Ordering::SeqCst)
                        && let Some(ref wr) = *c_wr.lock().unwrap()
                    {
                        let _ = wr.shutdown(std::net::Shutdown::Both);
                    }
                }));
            }
            for t in inner {
                let _ = t.join();
            }
        });
        Self {
            addr,
            stop,
            half_open,
            peer_sockets,
            client_writers,
            threads: vec![accept_t],
        }
    }

    fn sever_half_open(&self) {
        self.half_open.store(true, Ordering::SeqCst);
        for cw in self.client_writers.lock().unwrap().iter() {
            cw.lock().unwrap().take();
        }
        let peers = std::mem::take(&mut *self.peer_sockets.lock().unwrap());
        for s in peers {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
    }
}

impl Drop for HalfOpenProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.sever_half_open();
        for t in self.threads.drain(..) {
            let _ = t.join();
        }
    }
}

fn rst_close(sock: TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: valid SO_LINGER struct on an open socket fd.
    unsafe {
        libc::setsockopt(
            std::os::fd::AsRawFd::as_raw_fd(&sock),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&raw const linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
    drop(sock);
}

struct LongLeaseBusd {
    child: Option<Child>,
    _stdin: Option<ChildStdin>,
    leaf_addr: String,
}

impl LongLeaseBusd {
    fn start(busd: &Path, dir: &Path, host: &str, listen: &str) -> Self {
        let mut cmd = Command::new(busd);
        cmd.arg("--dir")
            .arg(dir)
            .arg("--host")
            .arg(host)
            .arg("--lease-ms")
            .arg("3600000")
            .arg("--keep-alive")
            .arg("1");
        if !listen.is_empty() {
            cmd.arg("--listen").arg(listen);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawning long-lease agent-busd");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        let ready: Value = serde_json::from_str(&line).unwrap();
        Self {
            child: Some(child),
            _stdin: stdin,
            leaf_addr: ready["leaf_addr"].as_str().unwrap_or("").to_string(),
        }
    }
}

impl Drop for LongLeaseBusd {
    fn drop(&mut self) {
        self._stdin.take();
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

#[test]
fn mux_stream0_probe_detects_half_open_proxy_link() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _termd_guard = testing::require();

    let wall_ops = testing::new_test_client("pr-wall");
    wall_ops.create_session("p1", &HashMap::new()).unwrap();

    let dir_h = short_tempdir("pr-h-");
    let dir_v = short_tempdir("pr-v-");
    let bus_h = dir_h.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_h, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_h = init_identity(&bus_h, "hub").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
    trust_peer(&bus_h, id_v.public_bundle("")).unwrap();

    let hub_busd = LongLeaseBusd::start(&busd, &bus_h, "hub", "127.0.0.1:-1");
    let hub_addr: SocketAddr = hub_busd.leaf_addr.parse().unwrap();
    let proxy = HalfOpenProxy::start(hub_addr);
    let proxy_url = format!("tls://{}", proxy.addr);
    trust_peer(&bus_v, id_h.public_bundle(&proxy_url)).unwrap();
    let viewer_busd = LongLeaseBusd::start(&busd, &bus_v, "viewer", "");

    let conn_h = connect_local(&bus_h, "hub").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();
    let mut v_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();

    let svc_h = make_service(dir_h.path(), "hub", "agents");
    let handler_h = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_h),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_h.watch_bus(conn_h.clone()).unwrap();
    let _rpc_h = serve_rpc(&conn_h, "hub", Arc::clone(&handler_h) as _, ALL_OPS).unwrap();
    let _alive_h = conn_h.declare_alive(&subject_alive("hub")).unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let sock = dir_v.path().join("probe.sock");
    let mut mux = MuxChild::spawn(&viewer_cfg, &sock, None);
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, _, _) = c.subscribe_live("hub/pr-wall/p1", "watch");

    // Simulate peer closed while asleep (half-open under a 1-hour Zenoh lease):
    // without `Conn::probe()` forcing transmit, viewer would wait 1 hour.
    proxy.sever_half_open();

    let t_probe = Instant::now();
    let r_probe = c.send_req(json!({"op": "probe", "reason": "wake"}));
    assert_eq!(c.expect_reply(r_probe)["ok"], true);

    // Bridge calls `Conn::probe()`, forcing TCP transmit -> proxy RST ->
    // Zenoh `Alive(up:false)` -> `EVENT link reconnecting` immediately!
    let ev = c.expect_link(h, "reconnecting");
    assert_eq!(ev["host"], "hub", "{ev}");
    assert_eq!(
        ev["reason"], "waking",
        "expected waking reason after wake probe: {ev}"
    );
    eprintln!(
        "[mux-test] half-open proxy + stream-0 probe -> link reconnecting({}): {:.2} ms",
        ev["reason"],
        t_probe.elapsed().as_secs_f64() * 1000.0
    );

    drop(c);
    mux.close_stdin();
    assert!(mux.wait_exit().success());
    drop(_alive_h);
    drop(_rpc_h);
    handler_h.stop();
    conn_v.close();
    conn_h.close();
    drop(viewer_busd);
    drop(proxy);
    drop(hub_busd);
}

/// Proves that `agent screen --mux` with piped stdin, stdout, and stderr in an
/// environment with no running bus (even with a valid bus identity, trusted
/// peer, and a stand-in `agent-busd` on PATH):
/// - does NOT autostart `agent-busd` (subscriptions enter `reconnecting` with
///   `bus_down` until a bus appears), and
/// - on both stdin EOF and `--parent-pid` death, exits cleanly AND closes both
///   its stdout and stderr pipes immediately (zero timers in the test).
#[test]
fn mux_stdio_eof_without_bus_on_stdin_eof_and_parent_death() {
    let dir_v = short_tempdir("nb-v-");
    let dir_h = short_tempdir("nb-h-");
    let bus_v = dir_v.path().join("bus");
    let bus_h = dir_h.path().join("bus");
    for d in [&bus_v, &bus_h] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let _id_v = init_identity(&bus_v, "viewer").unwrap();
    let id_h = init_identity(&bus_h, "hub").unwrap();
    trust_peer(&bus_v, id_h.public_bundle("tls://127.0.0.1:1")).unwrap();

    // Put a stand-in `agent-busd` on PATH that writes a marker file if executed.
    let bin_dir = dir_v.path().join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let marker = dir_v.path().join("busd-was-spawned");
    let standin = bin_dir.join("agent-busd");
    agent_base::util::write_exec_script(
        &standin,
        &format!("#!/bin/sh\necho spawned > '{}'\nexit 0\n", marker.display()),
        0o755,
    )
    .unwrap();
    let path_env = match std::env::var_os("PATH") {
        Some(existing) => {
            let mut s = std::ffi::OsString::from(bin_dir.as_os_str());
            s.push(":");
            s.push(existing);
            s
        }
        None => bin_dir.into_os_string(),
    };
    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");

    // --- Path 1: stdin EOF -> clean exit + immediate stdout/stderr EOF (no timers) ---
    {
        let sock = dir_v.path().join("nobus-eof.sock");
        let mut mux = MuxChild::spawn_with_env(&viewer_cfg, &sock, None, &[("PATH", &path_env)]);
        let mut client = MuxClient::connect(&sock);
        client.hello();
        let req = client.send_req(json!({
            "op": "subscribe",
            "id": "hub/wall/t1",
            "mode": "raw",
            "role": "watch",
            "flow": "lossy",
            "history_rows": 0,
        }));
        let rep = client.expect_reply(req);
        assert_eq!(rep["ok"], true, "{rep}");
        assert!(rep.get("cols").is_none(), "{rep}");
        let h = rep["handle"].as_u64().unwrap() as u32;
        let ev = client.expect_link(h, "reconnecting");
        assert_eq!(ev["reason"], "bus_down", "{ev}");
        assert!(
            !marker.exists() && !bus_v.join(agent_bus::BUS_URL_FILE).exists(),
            "agent screen --mux must not autostart agent-busd"
        );

        // Close stdin while client socket is STILL open: bridge exits AND both
        // stdout and stderr pipes reach EOF immediately (no timers).
        mux.close_stdin();
        let st = mux.wait_exit();
        assert!(st.success(), "stdin EOF exit status: {st}");
        assert!(!sock.exists(), "socket file remained after stdin EOF");
        while client.read_raw().is_some() {}
    }

    // --- Path 2: parent-pid death (while bridge stdin stays open) -> clean exit + stdout/stderr EOF ---
    {
        let mut dummy_parent = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawning dummy parent");
        let parent_in = dummy_parent.stdin.take();
        let parent_pid = dummy_parent.id();

        let sock = dir_v.path().join("nobus-ppid.sock");
        let mut mux =
            MuxChild::spawn_with_env(&viewer_cfg, &sock, Some(parent_pid), &[("PATH", &path_env)]);
        let mut client = MuxClient::connect(&sock);
        client.hello();
        let req = client.send_req(json!({
            "op": "subscribe",
            "id": "hub/wall/t1",
            "mode": "raw",
            "role": "watch",
            "flow": "lossy",
            "history_rows": 0,
        }));
        let rep = client.expect_reply(req);
        assert_eq!(rep["ok"], true, "{rep}");
        let h = rep["handle"].as_u64().unwrap() as u32;
        let ev = client.expect_link(h, "reconnecting");
        assert_eq!(ev["reason"], "bus_down", "{ev}");
        assert!(
            !marker.exists(),
            "agent screen --mux must not autostart agent-busd"
        );

        // Close dummy parent's stdin so it exits while bridge's stdin stays OPEN.
        drop(parent_in);
        let _ = dummy_parent.wait();

        let st = mux.wait_exit();
        assert!(st.success(), "parent death exit status: {st}");
        assert!(!sock.exists(), "socket file remained after parent death");
        while client.read_raw().is_some() {}
    }
}
