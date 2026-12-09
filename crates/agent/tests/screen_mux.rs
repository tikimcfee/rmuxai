//! End-to-end integration tests for the multiplexed screen bridge hosted in
//! `agent bus run` (`<data dir>/bus/mux.sock`) and the thin `agent screen
//! --mux --socket PATH` dev/test entry point.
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

/// Real `agent screen --mux --socket PATH` subprocess (thin dev/test entry point).
struct MuxChild {
    child: Option<Child>,
    sock: PathBuf,
    stdout_drain: Option<std::thread::JoinHandle<Vec<u8>>>,
    stderr_drain: Option<std::thread::JoinHandle<String>>,
}

impl MuxChild {
    fn spawn(cfg_path: &Path, sock: &Path) -> Self {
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
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning agent screen --mux");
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
            sock: sock.to_path_buf(),
            stdout_drain: Some(stdout_drain),
            stderr_drain: Some(stderr_drain),
        }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child already waited").id()
    }

    fn stop(&mut self) -> std::process::ExitStatus {
        // SAFETY: sending SIGTERM to our own child process.
        assert_eq!(
            unsafe { libc::kill(self.pid() as libc::pid_t, libc::SIGTERM) },
            0
        );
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

/// Real `agent bus run` subprocess hosting `<data dir>/bus/mux.sock` alongside
/// `serve_bus`.
struct BusRunChild {
    child: Option<Child>,
    stdout_drain: Option<std::thread::JoinHandle<String>>,
    stderr_drain: Option<std::thread::JoinHandle<String>>,
}

impl BusRunChild {
    fn spawn(cfg_path: &Path, busd: &Path) -> Self {
        let mut path_env = std::ffi::OsString::new();
        if let Some(dir) = busd.parent() {
            path_env.push(dir.as_os_str());
            if let Some(existing) = std::env::var_os("PATH") {
                path_env.push(":");
                path_env.push(existing);
            }
        }
        let mut cmd = Command::new(AGENT_BIN);
        cmd.env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .env_remove("AGENT_NAME")
            .arg("--backend-config")
            .arg(cfg_path)
            .arg("bus")
            .arg("run");
        if !path_env.is_empty() {
            cmd.env("PATH", &path_env);
        }
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning agent bus run");
        let stdout = child.stdout.take().expect("stdout pipe");
        let stderr = child.stderr.take().expect("stderr pipe");
        let stderr_drain = std::thread::spawn(move || {
            let mut s = String::new();
            let mut r = BufReader::new(stderr);
            let _ = r.read_to_string(&mut s);
            s
        });
        let mut out_reader = BufReader::new(stdout);
        let mut first_line = String::new();
        let n = out_reader
            .read_line(&mut first_line)
            .expect("reading bus run ready line");
        assert!(
            n > 0 && first_line.starts_with("agent bus for "),
            "unexpected agent bus run startup stdout: {first_line:?}"
        );
        let stdout_drain = std::thread::spawn(move || {
            let mut rest = String::new();
            let _ = out_reader.read_to_string(&mut rest);
            rest
        });
        Self {
            child: Some(child),
            stdout_drain: Some(stdout_drain),
            stderr_drain: Some(stderr_drain),
        }
    }

    fn stop(&mut self) -> std::process::ExitStatus {
        let pid = self.child.as_ref().expect("child already waited").id();
        // SAFETY: sending SIGTERM to our own child process.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
        let mut child = self.child.take().expect("child already waited");
        let st = child.wait().expect("waiting on agent bus run child");
        let _ = self.stdout_drain.take().map(std::thread::JoinHandle::join);
        let _ = self.stderr_drain.take().map(std::thread::JoinHandle::join);
        st
    }
}

impl Drop for BusRunChild {
    fn drop(&mut self) {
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
    }
}

fn run_agent_bus_status(cfg_path: &Path, json_flag: bool) -> String {
    let mut cmd = Command::new(AGENT_BIN);
    cmd.env_remove("CLAUDECODE")
        .env_remove("AI_AGENT")
        .env_remove("AGENT_NAME")
        .arg("--backend-config")
        .arg(cfg_path)
        .arg("bus")
        .arg("status");
    if json_flag {
        cmd.arg("--json");
    }
    let out = cmd.output().expect("running agent bus status");
    assert!(
        out.status.success(),
        "agent bus status failed ({}): stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf-8 bus status output")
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

    fn expect_role(&mut self, handle: u32, want_role: &str) -> Value {
        let f = self.expect_frame(&format!("EVENT role={want_role} on handle={handle}"), |f| {
            f.ty == ty::EVENT
                && f.stream == handle
                && serde_json::from_slice::<Value>(&f.payload)
                    .is_ok_and(|v| v["ev"] == "role" && v["role"] == want_role)
        });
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
    conn_a.flush().unwrap();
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
    conn_b.flush().unwrap();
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
    conn_v.flush().unwrap();
    let _alive_v = conn_v.declare_alive(&subject_alive("viewer")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("viewer"), false);

    // 3. Start the real `agent screen --mux` subprocess on `viewer`.
    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let mux_sock = dir_v.path().join("mux.sock");
    let mut mux = MuxChild::spawn(&viewer_cfg, &mux_sock);
    let mode = std::fs::metadata(&mux_sock).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);

    let mut c = MuxClient::connect(&mux_sock);

    // -------------------------------------------------------------------------
    // A. Handshake (WELCOME contract)
    // -------------------------------------------------------------------------
    let welcome = c.hello();
    assert_eq!(welcome["proto"], json!([1, 9]), "{welcome}");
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
        json!([
            "raw",
            "key",
            "paste",
            "mouse",
            "view",
            "link_state",
            "mux",
            "take_if_vacant",
            "release",
            "transient_take",
            "lease_recall",
            "viewport",
            "owner_meta",
            "writer_meta"
        ]),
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
            "not_owner",
        ),
        (json!({"op": "own", "handle": h_a1}), "unsupported"),
        (json!({"op": "release", "handle": h_a1}), "not_owner"),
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
    conn_b.flush().unwrap();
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
    // Drain any stale buffered link events for `h_b2` / `h_later` before
    // dropping `host-b` so `expect_link(..., "reconnecting")` below can only
    // match the fresh down transition from section I (never anything from H).
    c.buffered.retain(|f| {
        !((f.stream == h_b2 || f.stream == h_later)
            && f.ty == ty::EVENT
            && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "link"))
    });
    drop(_alive_b2);
    drop(_rpc_b2);
    handler_b2.stop();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), true);
    // Synchronize with `mux` itself before bringing host-b back up. Because
    // `r_probe_net` just ran asynchronously, the down reason may be either
    // `host_offline` (Alive DELETE first) or `network_changed` (probe first).
    for h in [h_b2, h_later] {
        let ev = c.expect_link(h, "reconnecting");
        assert!(
            matches!(
                ev["reason"].as_str(),
                Some("host_offline" | "network_changed")
            ),
            "unexpected reconnecting reason for h{h}: {ev}"
        );
    }

    let handler_b3 = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_b),
        RpcExtras {
            non_agent_namespaces: Some(false),
            ..Default::default()
        },
    ));
    handler_b3.watch_bus(conn_b.clone()).unwrap();
    let _rpc_b3 = serve_rpc(&conn_b, "host-b", Arc::clone(&handler_b3) as _, ALL_OPS).unwrap();
    conn_b.flush().unwrap();
    let _alive_b3 = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    // Wait for `h_b2` and `h_later` to observe `refused` on reopen!
    let b2_refused = c.expect_link(h_b2, "lost");
    assert_eq!(b2_refused["reason"], "refused", "{b2_refused}");
    let later_refused = c.expect_link(h_later, "lost");
    assert_eq!(later_refused["reason"], "refused", "{later_refused}");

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
    // Keep one live handle in `host-b`'s `agents` namespace (still allowed under
    // `non_agent_namespaces: false`) so we wait on `mux`'s own `reconnecting`
    // and `lost refused` link events rather than only the test's separate
    // `viewer_alive_sub`: without that, `r_no_screen` can hit `mux` while `mux`
    // still sees `host-b` offline and replies `ok: true` (offline subscribe).
    agents_ops
        .create_session("agent-stay-b", &empty_env)
        .unwrap();
    let (h_b_stay, _, _) = c.subscribe_live("host-b/agents/agent-stay-b", "watch");

    c.buffered.retain(|f| {
        !(f.stream == h_b_stay
            && f.ty == ty::EVENT
            && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "link"))
    });
    drop(_alive_b3);
    drop(_rpc_b3);
    handler_b3.stop();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), true);
    let stay_down = c.expect_link(h_b_stay, "reconnecting");
    assert!(
        matches!(
            stay_down["reason"].as_str(),
            Some("host_offline" | "network_changed")
        ),
        "unexpected reconnecting reason for h_b_stay: {stay_down}"
    );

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
    conn_b.flush().unwrap();
    let _alive_b4 = conn_b.declare_alive(&subject_alive("host-b")).unwrap();
    wait_alive(&mut viewer_alive_sub, &subject_alive("host-b"), false);

    // Wait for `mux` itself to observe `host-b` back up (and `_rpc_b3` gone)
    // via `h_b_stay` transitioning `reconnecting -> lost (refused)`.
    let stay_refused = c.expect_link(h_b_stay, "lost");
    assert_eq!(stay_refused["reason"], "refused", "{stay_refused}");

    let r_no_screen = c.send_req(json!({
        "op": "subscribe",
        "id": "host-b/rs-wall-b/t2",
        "mode": "raw",
        "role": "watch",
    }));
    assert_eq!(c.expect_reply(r_no_screen)["error"]["code"], "refused");
    let r_list_no_screen = c.send_req(json!({"op": "list", "host": "host-b", "ns": "rs-wall-b"}));
    assert_eq!(c.expect_reply(r_list_no_screen)["error"]["code"], "refused");
    let _ = agents_ops.kill_session("agent-stay-b");

    drop(c);
    let st = mux.stop();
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

/// End-to-end test of `agent bus run` hosting `<data dir>/bus/mux.sock`:
/// - `agent bus status` (text + `--json`) reports `"mux_socket"` (absolute path
///   next to `bus.sock`, present whenever the bus is set up) and `"mux": "serving"|"stopped"`.
/// - Dialing `mux.sock` subscribes across hosts, survives host down/up, and
///   isolates handles per connection.
/// - Closing one wall connection reaps that connection's streams and input
///   sessions immediately via its per-connection viewer token while another
///   wall connection and `agent bus run` keep running.
/// - Stopping `agent bus run` closes all wall connections, removes `mux.sock`,
///   and reaps all remaining remote streams/sessions.
/// - An overlong mux socket path fails up front with a clear Unix socket limit
///   message (friction #101).
#[test]
fn bus_run_serves_mux_socket_and_connection_lifecycle() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _termd_guard = testing::require();

    let wall_ops = testing::new_test_client("lc-wall");
    wall_ops.create_session("s1", &HashMap::new()).unwrap();
    let mut sf = status_follow("lc-wall");
    let count_subs = |st: &g3d_wire::Status| -> usize {
        st.terminals
            .iter()
            .find(|t| t.id == "s1")
            .map_or(0, |t| t.subscribers.len())
    };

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

    let conn_h = connect_local(&bus_h, "hub").unwrap();
    let svc_h = make_service(dir_h.path(), "hub", "agents");
    let handler_h = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_h),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_h.watch_bus(conn_h.clone()).unwrap();
    let rpc_h = serve_rpc(&conn_h, "hub", Arc::clone(&handler_h) as _, ALL_OPS).unwrap();
    let alive_h = conn_h.declare_alive(&subject_alive("hub")).unwrap();

    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let mux_sock = bus_v.join("mux.sock");
    let mux_sock_str = mux_sock.to_string_lossy().into_owned();
    assert_eq!(mux_sock.parent(), Some(bus_v.as_path()));

    // 1. Before `agent bus run` starts: `bus status` (text + `--json`) shows
    //    `mux_socket` (absolute path, since bus is set up) and `stopped`.
    let before_text = run_agent_bus_status(&viewer_cfg, false);
    assert!(
        before_text.contains(&format!("  mux: stopped ({mux_sock_str})\n")),
        "missing mux stopped line before start in:\n{before_text}"
    );
    let before_json: Value =
        serde_json::from_str(&run_agent_bus_status(&viewer_cfg, true)).unwrap();
    assert_eq!(before_json["set_up"], true, "{before_json}");
    assert_eq!(before_json["running"], false, "{before_json}");
    assert_eq!(before_json["mux_socket"], mux_sock_str, "{before_json}");
    assert_eq!(before_json["mux"], "stopped", "{before_json}");

    // Watch for viewer's `Alive` token on hub (event-driven, zero polling).
    let mut h_sub = conn_h.follow_alive(&subject_alive("viewer")).unwrap();
    conn_h.flush().unwrap();

    // 2. Start real `agent bus run` on `viewer`: it starts `agent-busd` and
    //    serves `<data dir>/bus/mux.sock` beside `serve_bus`.
    let mut bus_run = BusRunChild::spawn(&viewer_cfg, &busd);
    wait_alive(&mut h_sub, &subject_alive("viewer"), false);
    assert!(
        mux_sock.exists(),
        "mux.sock missing while agent bus run is up"
    );
    assert_eq!(
        std::fs::metadata(&mux_sock).unwrap().permissions().mode() & 0o777,
        0o600
    );

    // `agent bus status` (text + `--json`) reports `"mux": "serving"` and path.
    let up_json: Value = serde_json::from_str(&run_agent_bus_status(&viewer_cfg, true)).unwrap();
    assert_eq!(up_json["running"], true, "{up_json}");
    assert_eq!(up_json["mux_socket"], mux_sock_str, "{up_json}");
    assert_eq!(up_json["mux"], "serving", "{up_json}");
    let up_text = run_agent_bus_status(&viewer_cfg, false);
    assert!(
        up_text.contains(&format!("  mux: serving ({mux_sock_str})\n")),
        "missing mux serving line in:\n{up_text}"
    );

    // Wait on Zenoh liveliness events (`follow_alive` delivers history + updates)
    // for viewer's bus to see hub's Alive token before subscribing.
    let conn_v = connect_local(&bus_v, "viewer").unwrap();
    let mut v_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    // 3. Dial `mux.sock` with two concurrent wall connections, subscribe `attach`.
    let mut c1 = MuxClient::connect(&mux_sock);
    let mut c2 = MuxClient::connect(&mux_sock);
    c1.hello();
    c2.hello();
    let (h1, _, _) = c1.subscribe_live("hub/lc-wall/s1", "attach");
    let (h2, _, _) = c2.subscribe_live("hub/lc-wall/s1", "attach");
    assert_ne!(h1, h2, "handles across connections must be unique");
    let bad_unsub = c1.send_req(json!({"op": "unsubscribe", "handle": h2}));
    assert_eq!(
        c1.expect_reply(bad_unsub)["error"]["code"],
        "not_subscribed"
    );
    wait_status(&mut sf, |st| count_subs(st) == 4);
    assert_eq!(handler_h.watched_handle_count(), 4);

    // 4. Take `hub` down and bring it back: both connections emit `reconnecting`
    //    then reopen `live` before `REPAINT`, and typing still works.
    drop(alive_h);
    drop(rpc_h);
    handler_h.stop();
    wait_alive(&mut v_sub, &subject_alive("hub"), true);
    assert_eq!(c1.expect_link(h1, "reconnecting")["reason"], "host_offline");
    assert_eq!(c2.expect_link(h2, "reconnecting")["reason"], "host_offline");

    let handler_h2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_h),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_h2.watch_bus(conn_h.clone()).unwrap();
    let rpc_h2 = serve_rpc(&conn_h, "hub", Arc::clone(&handler_h2) as _, ALL_OPS).unwrap();
    let alive_h2 = conn_h.declare_alive(&subject_alive("hub")).unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    for (client, h) in [(&mut c1, h1), (&mut c2, h2)] {
        let mut saw_live = false;
        loop {
            let f = client.expect_frame("reopen after hub return", |f| {
                f.stream == h && (f.ty == ty::EVENT || f.ty == ty::REPAINT)
            });
            if f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["ev"] == "link" && v["state"] == "live" {
                    saw_live = true;
                }
            } else if f.ty == ty::REPAINT {
                assert!(saw_live, "REPAINT arrived before link live");
                break;
            }
        }
    }
    wait_status(&mut sf, |st| count_subs(st) == 4);
    assert_eq!(handler_h2.watched_handle_count(), 4);

    // 5. Close wall connection `c1` while `c2` and `agent bus run` stay up:
    //    `c1`'s per-connection viewer token + close reaps its 2 remote handles
    //    immediately while `c2` keeps streaming and typing!
    drop(c1);
    wait_status(&mut sf, |st| count_subs(st) == 2);
    assert_eq!(handler_h2.watched_handle_count(), 2);
    c2.send(ty::INPUT, h2, b"printf 'c2-%s\\n' still-live\r");
    c2.expect_output_contains(h2, "c2-still-live");

    // 6. Stop `agent bus run`: `c2` sees EOF, `mux.sock` is removed, all remote
    //    sessions are reaped, and `bus status --json` shows `"mux": "stopped"`.
    drop(v_sub);
    conn_v.close();
    let st = bus_run.stop();
    assert!(st.success(), "agent bus run exit status: {st}");
    while c2.read_raw().is_some() {}
    assert!(
        !mux_sock.exists(),
        "mux.sock remained after agent bus run exited"
    );
    wait_status(&mut sf, |st| count_subs(st) == 0);
    assert_eq!(handler_h2.watched_handle_count(), 0);

    let after_text = run_agent_bus_status(&viewer_cfg, false);
    assert!(
        after_text.contains(&format!("  mux: stopped ({mux_sock_str})\n")),
        "missing mux stopped line after stop in:\n{after_text}"
    );
    let after_json: Value = serde_json::from_str(&run_agent_bus_status(&viewer_cfg, true)).unwrap();
    assert_eq!(after_json["running"], false, "{after_json}");
    assert_eq!(after_json["mux_socket"], mux_sock_str, "{after_json}");
    assert_eq!(after_json["mux"], "stopped", "{after_json}");

    // 7. Overlong socket path fails up front with a clear message (friction #101).
    let long_dir = dir_v.path().join("x".repeat(110));
    std::fs::create_dir_all(&long_dir).unwrap();
    let long_cfg = write_viewer_config(&long_dir, "viewer-long", "agents");
    let out = Command::new(AGENT_BIN)
        .env_remove("CLAUDECODE")
        .env_remove("AI_AGENT")
        .env_remove("AGENT_NAME")
        .arg("--backend-config")
        .arg(&long_cfg)
        .arg("bus")
        .arg("run")
        .stdin(Stdio::null())
        .output()
        .expect("running agent bus run with overlong path");
    assert!(
        !out.status.success(),
        "expected failure on overlong mux path"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Unix socket limit"),
        "expected clear Unix socket limit error, got: {stderr}"
    );

    drop(h_sub);
    drop(alive_h2);
    drop(rpc_h2);
    handler_h2.stop();
    conn_h.close();
    drop(daemon_h);
}

/// Verifies local `bus_down` detection and filesystem-event recovery when the
/// local `agent-busd` restarts under an active mux server.
#[test]
fn mux_local_bus_down_and_recovery() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _termd_guard = testing::require();

    let wall_ops = testing::new_test_client("bd-wall");
    wall_ops.create_session("s1", &HashMap::new()).unwrap();
    let mut sf = status_follow("bd-wall");
    let count_subs = |st: &g3d_wire::Status| -> usize {
        st.terminals
            .iter()
            .find(|t| t.id == "s1")
            .map_or(0, |t| t.subscribers.len())
    };

    let dir_h = short_tempdir("bd-h-");
    let dir_v = short_tempdir("bd-v-");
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
    conn_h.flush().unwrap();
    let _alive_h = conn_h.declare_alive(&subject_alive("hub")).unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let sock = dir_v.path().join("busdown.sock");
    let mut mux = MuxChild::spawn(&viewer_cfg, &sock);
    let mut client = MuxClient::connect(&sock);
    client.hello();
    let (h, _, _) = client.subscribe_live("hub/bd-wall/s1", "watch");
    wait_status(&mut sf, |st| count_subs(st) == 1);

    // Stop viewer's local agent-busd -> `bus_down` and remote host reaps stream.
    drop(v_sub);
    conn_v.close();
    daemon_v.take();

    let down_ev = client.expect_link(h, "reconnecting");
    assert_eq!(down_ev["reason"], "bus_down", "{down_ev}");
    wait_status(&mut sf, |st| count_subs(st) == 0);

    // Restart viewer's local agent-busd -> mux recovers via filesystem events!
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
    assert!(mux.stop().success());
    wait_status(&mut sf, |st| count_subs(st) == 0);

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
                // On macOS/BSD, accept() inherits O_NONBLOCK from the listener.
                let _ = client.set_nonblocking(false);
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
    struct CountNextHandler {
        inner: Arc<agent_service::RpcHandler>,
        next_entries: Arc<(Mutex<usize>, std::sync::Condvar)>,
    }
    impl agent_bus::Handler for CountNextHandler {
        fn list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            self.inner.list(c, r)
        }
        fn status(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            self.inner.status(c, r)
        }
        fn capture(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            self.inner.capture(c, r)
        }
        fn send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            self.inner.send(c, r)
        }
        fn respond(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            self.inner.respond(c, r)
        }
        fn deliver(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            self.inner.deliver(c, r)
        }
        fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
            self.inner.keys(c, r)
        }
        fn spawn(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            self.inner.spawn(c, r)
        }
        fn friction(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            self.inner.friction(c, r)
        }
        fn logs(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            self.inner.logs(c, r)
        }
        fn resume(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            self.inner.resume(c, r)
        }
        fn screen_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            self.inner.screen_open(c, r)
        }
        fn screen_next(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            {
                let (lock, cv) = &*self.next_entries;
                let mut n = lock.lock().unwrap();
                *n += 1;
                cv.notify_all();
            }
            self.inner.screen_next(c, r)
        }
        fn screen_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_close(c, r)
        }
    }

    let next_entries = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let wrapped_h = Arc::new(CountNextHandler {
        inner: Arc::clone(&handler_h),
        next_entries: Arc::clone(&next_entries),
    });
    handler_h.watch_bus(conn_h.clone()).unwrap();
    let _rpc_h = serve_rpc(&conn_h, "hub", wrapped_h as _, ALL_OPS).unwrap();
    let _alive_h = conn_h.declare_alive(&subject_alive("hub")).unwrap();
    wait_alive(&mut v_sub, &subject_alive("hub"), false);

    let viewer_cfg = write_viewer_config(dir_v.path(), "viewer", "agents");
    let sock = dir_v.path().join("probe.sock");
    let mut mux = MuxChild::spawn(&viewer_cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, _, _) = c.subscribe_live("hub/pr-wall/p1", "watch");

    // Wait until `HandleActor::run_live` has issued its parked idle pull
    // (`screen_next` #2 after initial REPAINT) so severing the proxy leaves
    // the link genuinely quiescent until `op: "probe"` triggers transmit.
    {
        let (lock, cv) = &*next_entries;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut n = lock.lock().unwrap();
        while *n < 2 {
            let rem = deadline
                .checked_duration_since(Instant::now())
                .expect("timed out waiting for idle screen_next #2");
            let (g, res) = cv.wait_timeout(n, rem).unwrap();
            n = g;
            assert!(
                !res.timed_out() || *n >= 2,
                "timed out waiting for idle screen_next #2 (got {})",
                *n
            );
        }
    }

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
    assert!(mux.stop().success());
    drop(_alive_h);
    drop(_rpc_h);
    handler_h.stop();
    conn_v.close();
    conn_h.close();
    drop(viewer_busd);
    drop(proxy);
    drop(hub_busd);
}

// ---------------------------------------------------------------------------
// Single-serving-host rig + regression tests for t113 review findings
// ---------------------------------------------------------------------------

struct SingleHostRig {
    _keep: Vec<Box<dyn std::any::Any>>,
    bus_v: PathBuf,
    conn_a: agent_bus::Conn,
    conn_v: agent_bus::Conn,
    rpc_a: Option<Box<dyn std::any::Any>>,
    handler_a: Arc<agent_service::RpcHandler>,
    svc_a: Arc<AgentService>,
    alive_sub: Subscription,
    alive_a: Option<Box<dyn std::any::Any>>,
    dir_v: tempfile::TempDir,
    _dir_a: tempfile::TempDir,
}

fn single_host_rig(busd: &Path, agents_ns: &str) -> SingleHostRig {
    let dir_a = short_tempdir("rg-a-");
    let dir_v = short_tempdir("rg-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
    trust_peer(&bus_a, id_v.public_bundle("")).unwrap();
    let daemon_a = start_daemon(DaemonConfig {
        dir: bus_a.clone(),
        host: "host-a".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: None,
        busd_path: Some(busd.to_path_buf()),
    })
    .unwrap();
    let url_a = format!("tls://{}", daemon_a.leaf_addr());
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd.to_path_buf()),
    })
    .unwrap();
    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();
    let svc_a = make_service(dir_a.path(), "host-a", agents_ns);
    let mut alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    let handler_a = Arc::new(new_rpc_handler_with(
        Arc::clone(&svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a.watch_bus(conn_a.clone()).unwrap();
    let rpc_a = serve_rpc(&conn_a, "host-a", Arc::clone(&handler_a) as _, ALL_OPS).unwrap();
    conn_a.flush().unwrap();
    let alive_a = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);
    SingleHostRig {
        _keep: vec![Box::new(daemon_a), Box::new(daemon_v)],
        bus_v,
        conn_a,
        conn_v,
        rpc_a: Some(Box::new(rpc_a)),
        handler_a,
        svc_a,
        alive_sub,
        alive_a: Some(Box::new(alive_a)),
        dir_v,
        _dir_a: dir_a,
    }
}

/// A termd engine restart (an upgrade) on a host that stays up: the host's
/// relay rides it in place, and the mux announces the new brain generation
/// with `EVENT link live` right before the new subscription's `REPAINT`, with
/// no `reconnecting` in between. Input through the handle keeps working.
#[test]
fn mux_announces_termd_engine_restart_generation() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let ops = testing::new_test_client("rpg");
    ops.create_session("t1", &HashMap::new()).unwrap();
    let mut r = single_host_rig(&busd, "rpg-agents");
    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "rpg-agents");
    let sock = r.dir_v.path().join("rpg.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, reply, live) = c.subscribe_live("host-a/rpg/t1", "attach");
    let gen_before = live["generation"]
        .as_u64()
        .expect("generation in link live");
    assert_eq!(reply["generation"].as_u64(), Some(gen_before));
    let instance = live["instance"].as_str().unwrap().to_string();
    c.buffered.clear();

    let mut conn = dial_termd("rpg");
    assert_eq!(conn.welcome.generation, Some(gen_before));
    let _: Value = conn
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(conn);

    // Frames on the handle, in order: old-generation output may come first;
    // then `link live` with the new generation, and the next frame is the
    // new subscription's REPAINT.
    let announced = loop {
        let f = c.expect_frame("frames on the handle after the upgrade", |f| f.stream == h);
        if f.ty != ty::EVENT {
            assert_ne!(
                f.ty,
                ty::REPAINT,
                "REPAINT before the new generation's link live"
            );
            continue;
        }
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        if v["ev"] != "link" {
            continue;
        }
        assert_eq!(
            v["state"], "live",
            "a restart the relay rode is no outage: {v}"
        );
        break v;
    };
    let gen_after = dial_termd("rpg").welcome.generation.unwrap();
    assert_ne!(gen_before, gen_after, "termd's engine didn't restart");
    assert_eq!(
        announced["generation"].as_u64(),
        Some(gen_after),
        "{announced}"
    );
    assert_eq!(announced["instance"], instance.as_str(), "{announced}");
    assert_eq!(announced["host"], "host-a");
    let next = c.expect_frame("the frame after link live", |f| f.stream == h);
    assert_eq!(
        next.ty,
        ty::REPAINT,
        "link live must be followed by REPAINT"
    );

    c.send(ty::INPUT, h, b"printf 'gen-%s\\n' bumped\r");
    c.expect_output_contains(h, "gen-bumped");

    drop(c);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.handler_a.stop();
    r.alive_a = None;
    r.conn_v.close();
    r.conn_a.close();
}

/// Regression for review bug #1: a host flapping (`up -> down -> up` back to
/// back) while handles are reopening must never leave handles `lost failed` or
/// live without an input session (`read_only`).
#[test]
fn mux_host_flaps_during_reopen() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let ops = testing::new_test_client("rp4");
    let names = ["t1", "t2", "t3", "t4"];
    for n in names {
        ops.create_session(n, &HashMap::new()).unwrap();
    }
    let mut r = single_host_rig(&busd, "rp4-agents");
    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "rp4-agents");
    let sock = r.dir_v.path().join("rp4.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let mut hs = Vec::new();
    for n in names {
        let (h, _, _) = c.subscribe_live(&format!("host-a/rp4/{n}"), "attach");
        hs.push(h);
    }
    c.buffered.clear();

    let subj = subject_alive("host-a");
    for round in 1..=25 {
        // 1. Take host-a down and wait for all 4 handles to enter reconnecting.
        r.alive_a = None;
        wait_alive(&mut r.alive_sub, &subj, true);
        for &h in &hs {
            let ev = c.expect_link(h, "reconnecting");
            assert_eq!(ev["reason"], "host_offline", "round {round} h{h}: {ev}");
        }

        // 2. Rapid flap: declare, drop, declare back to back so the in-flight
        //    reopen from `a1` is canceled and `a2` clears `host_down` right away.
        let a1 = r.conn_a.declare_alive(&subj).unwrap();
        r.conn_a.flush().unwrap();
        drop(a1);
        let a2 = r.conn_a.declare_alive(&subj).unwrap();
        r.conn_a.flush().unwrap();
        r.alive_a = Some(Box::new(a2));

        // 3. Wait (zero sleeps) until every handle reaches live+REPAINT and
        //    successfully types and echoes a round-specific marker. Any `lost`,
        //    `ended`, or `read_only` error fails immediately.
        let mut live_seen: HashMap<u32, bool> = hs.iter().map(|&h| (h, false)).collect();
        let mut repaint_seen: HashMap<u32, bool> = hs.iter().map(|&h| (h, false)).collect();
        let mut sent_input: HashMap<u32, bool> = hs.iter().map(|&h| (h, false)).collect();
        let mut echoed: HashMap<u32, bool> = hs.iter().map(|&h| (h, false)).collect();
        let mut out_acc: HashMap<u32, Vec<u8>> = hs.iter().map(|&h| (h, Vec::new())).collect();

        let deadline = Instant::now() + TEST_WAIT;
        while !echoed.values().all(|&ok| ok) {
            assert!(
                Instant::now() < deadline,
                "round {round}: timed out waiting for handles to recover and echo (live={live_seen:?}, repaint={repaint_seen:?}, echoed={echoed:?})"
            );
            let f = c.next_frame();
            let h = f.stream;
            if !live_seen.contains_key(&h) {
                continue;
            }
            match f.ty {
                ty::EVENT => {
                    let v: Value = serde_json::from_slice(&f.payload).unwrap();
                    if v["ev"] == "link" {
                        match v["state"].as_str() {
                            Some("live") => {
                                live_seen.insert(h, true);
                                repaint_seen.insert(h, false);
                            }
                            Some("reconnecting") => {
                                // Late down from `drop(a1)` after `a1` briefly went live.
                                live_seen.insert(h, false);
                                repaint_seen.insert(h, false);
                                sent_input.insert(h, false);
                            }
                            Some("lost") | Some("ended") => {
                                panic!(
                                    "round {round}: host-a is up and terminals exist, but h{h} got: {v}"
                                );
                            }
                            _ => {}
                        }
                    } else if v["ev"] == "error" {
                        let code = v["code"].as_str().unwrap_or("");
                        assert_ne!(
                            code, "read_only",
                            "round {round}: attach handle h{h} lost its input session after flap: {v}"
                        );
                        if code == "unavailable" {
                            // Input landed right as `drop(a1)` hit; will resend on next live+REPAINT.
                            sent_input.insert(h, false);
                        } else {
                            panic!("round {round}: unexpected error event on h{h}: {v}");
                        }
                    }
                }
                ty::REPAINT => {
                    assert!(
                        live_seen[&h],
                        "round {round}: REPAINT arrived before link live on h{h}"
                    );
                    repaint_seen.insert(h, true);
                    if !sent_input[&h] && !echoed[&h] {
                        let idx = hs.iter().position(|&x| x == h).unwrap();
                        c.send(
                            ty::INPUT,
                            h,
                            format!("printf 'r{round}-%s\\n' h{idx}\r").as_bytes(),
                        );
                        sent_input.insert(h, true);
                    }
                }
                ty::OUTPUT => {
                    let idx = hs.iter().position(|&x| x == h).unwrap();
                    let needle = format!("r{round}-h{idx}");
                    let acc = out_acc.get_mut(&h).unwrap();
                    acc.extend_from_slice(&f.payload[frame::OUTPUT_PREFIX..]);
                    if String::from_utf8_lossy(acc).contains(&needle) {
                        echoed.insert(h, true);
                    }
                }
                _ => {}
            }
        }
    }

    drop(c);
    assert!(mux.stop().success());
    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Regression for review bug #2 + input-cap amendment:
/// - Unsubscribing an `attach` handle closes its remote input session every time
///   (60 consecutive subscribe+unsubscribe cycles succeed as `attach`, zero leaks).
/// - Closing a client connection closes all of its remote input sessions.
/// - At the 48-input-session cap, a new `attach` subscribe is refused with
///   `REPLY {req, ok:false, error:{code:"too_many", message:"host-a already serves 48 input sessions"}}`
///   (no handle, no quiet downgrade to `watch`, and its opened screen stream is
///   closed so a subsequent `watch` subscribe succeeds).
#[test]
fn mux_unsubscribe_closes_input_and_cap_refuses_too_many() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let ops = testing::new_test_client("rp1");
    ops.create_session("t1", &HashMap::new()).unwrap();
    let mut sf = status_follow("rp1");
    let count_subs = |st: &g3d_wire::Status| -> usize {
        st.terminals
            .iter()
            .find(|t| t.id == "t1")
            .map_or(0, |t| t.subscribers.len())
    };

    let mut r = single_host_rig(&busd, "rp1-agents");
    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "rp1-agents");
    let sock = r.dir_v.path().join("rp1.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    // Part A: 60 subscribe(attach) + unsubscribe cycles must never leak input
    // sessions or downgrade to `watch`.
    for i in 1..=60 {
        let req = c.send_req(json!({
            "op": "subscribe",
            "id": "host-a/rp1/t1",
            "mode": "raw",
            "role": "attach",
            "flow": "lossy",
            "history_rows": 0,
        }));
        let reply = c.expect_reply(req);
        assert_eq!(
            reply["ok"], true,
            "cycle {i}: attach subscribe failed: {reply}"
        );
        assert_eq!(
            reply["role"],
            "attach",
            "cycle {i}: attach downgraded after {} cycles: {reply}",
            i - 1
        );
        let h = reply["handle"].as_u64().unwrap() as u32;
        c.expect_link(h, "live");
        c.expect_repaint(h);
        let u = c.send_req(json!({"op": "unsubscribe", "handle": h}));
        assert_eq!(c.expect_reply(u)["ok"], true);
        c.buffered.clear();
    }
    wait_status(&mut sf, |st| count_subs(st) == 0);
    assert_eq!(r.handler_a.watched_handle_count(), 0);

    // Part B: disconnecting a client closes all of its attach input sessions too.
    {
        let mut c_temp = MuxClient::connect(&sock);
        c_temp.hello();
        for _ in 0..4 {
            let _ = c_temp.subscribe_live("host-a/rp1/t1", "attach");
        }
        wait_status(&mut sf, |st| count_subs(st) == 8);
        assert_eq!(r.handler_a.watched_handle_count(), 8);
    }
    wait_status(&mut sf, |st| count_subs(st) == 0);
    assert_eq!(r.handler_a.watched_handle_count(), 0);

    // Part C: fill host-a to 48 input sessions while leaving 1 screen slot free
    // (1 direct input session + 47 mux attach handles = 48 inputs, 47 screens).
    let rpc_v = agent_bus::RpcClient::new(r.conn_v.clone(), Duration::ZERO);
    let viewer_tok = r.conn_v.declare_viewer().unwrap();
    let direct_in = rpc_v
        .input_open_terminal(
            &agent_bus::Context::background(),
            "host-a",
            "rp1",
            "t1",
            "direct@viewer",
            viewer_tok.id(),
        )
        .unwrap();

    let mut held_handles = Vec::with_capacity(47);
    for _ in 0..47 {
        let (h, rep, _) = c.subscribe_live("host-a/rp1/t1", "attach");
        assert_eq!(rep["role"], "attach");
        held_handles.push(h);
    }
    c.buffered.clear();

    // 49th input session via attach must be refused with `too_many` and NO handle
    // (no quiet downgrade to `watch`).
    let r_cap = c.send_req(json!({
        "op": "subscribe",
        "id": "host-a/rp1/t1",
        "mode": "raw",
        "role": "attach",
        "flow": "lossy",
        "history_rows": 0,
    }));
    let rep_cap = c.expect_reply(r_cap);
    assert_eq!(rep_cap["ok"], false, "expected refusal at cap: {rep_cap}");
    assert!(
        rep_cap.get("handle").is_none(),
        "cap refusal must carry no handle: {rep_cap}"
    );
    assert_eq!(rep_cap["error"]["code"], "too_many", "{rep_cap}");
    assert_eq!(
        rep_cap["error"]["message"],
        format!(
            "host-a already serves {} input sessions",
            agent_bus::MAX_INPUT_SESSIONS
        ),
        "{rep_cap}"
    );

    // A `watch` subscribe is unaffected AND proves the refused attach closed its
    // 48th screen stream cleanly (taking the 48th screen slot here!).
    let (h_watch, rep_watch, _) = c.subscribe_live("host-a/rp1/t1", "watch");
    assert_eq!(rep_watch["role"], "watch");
    held_handles.push(h_watch);

    for h in held_handles {
        let u = c.send_req(json!({"op": "unsubscribe", "handle": h}));
        assert_eq!(c.expect_reply(u)["ok"], true);
    }
    rpc_v
        .input_close(
            &agent_bus::Context::background(),
            "host-a",
            &direct_in.session,
        )
        .unwrap();
    drop(viewer_tok);
    wait_status(&mut sf, |st| count_subs(st) == 0);
    assert_eq!(r.handler_a.watched_handle_count(), 0);

    drop(c);
    assert!(mux.stop().success());
    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Regression for review bug #3: a wall that stops reading hits a single
/// write timeout, shuts the entire connection down cleanly (closing every
/// remote screen stream AND input session on that connection), never corrupts
/// the wire stream by appending frames after a cut write, and leaves the
/// bridge healthy for fresh connections. Zero sleeps!
#[test]
fn mux_stalled_wall_closes_connection_without_corruption() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let ops = testing::new_test_client("rp2");
    ops.create_session("t1", &HashMap::new()).unwrap();
    ops.create_session("t2", &HashMap::new()).unwrap();
    let mut sf = status_follow("rp2");
    let total_subs = |st: &g3d_wire::Status| -> usize {
        st.terminals
            .iter()
            .filter(|t| t.id == "t1" || t.id == "t2")
            .map(|t| t.subscribers.len())
            .sum()
    };

    let mut r = single_host_rig(&busd, "rp2-agents");
    let sock = r.dir_v.path().join("rp2.sock");
    let mux = agent::cli::screen_mux::spawn_test_mux(
        &sock,
        &r.bus_v,
        "viewer",
        Duration::from_millis(300),
    )
    .unwrap();

    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h1, _, _) = c.subscribe_live("host-a/rp2/t1", "attach");
    let (h2, _, _) = c.subscribe_live("host-a/rp2/t2", "attach");
    wait_status(&mut sf, |st| total_subs(st) == 4);
    assert_eq!(r.handler_a.watched_handle_count(), 4);

    // Flood `t1` while stopping all reads from `c`.
    c.send(
        ty::INPUT,
        h1,
        b"yes 0123456789012345678901234567890123456789012345678901234567890123456789\r",
    );
    c.expect_output_contains(h1, "0123456789");
    c.buffered.clear();

    // Do NOT read `c` and do NOT sleep: wait purely on `status_follow` for the
    // single write timeout to tear down the stalled connection and close BOTH
    // t1 and t2's screen streams + input sessions!
    let t0 = Instant::now();
    wait_status(&mut sf, |st| total_subs(st) == 0);
    assert_eq!(r.handler_a.watched_handle_count(), 0);
    eprintln!(
        "[mux-test] stalled wall connection torn down (4 remote subs -> 0) in {:.0} ms",
        t0.elapsed().as_secs_f64() * 1000.0
    );

    // Drain the client socket to EOF: every complete frame must decode cleanly
    // (no corrupted length header) and the socket MUST reach EOF.
    let mut dec = c.dec;
    let mut buf = [0u8; 64 << 10];
    loop {
        while let Some(_f) = dec
            .next_frame()
            .expect("corrupted frame stream after write timeout")
        {}
        match c.sock.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => dec.feed(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break,
            Err(e) => panic!("expected clean EOF on stalled client socket, got: {e}"),
        }
    }
    drop(c.sock);

    // A fresh connection on the same bridge works normally (`h2` terminal alive).
    let mut c2 = MuxClient::connect(&sock);
    c2.hello();
    let (h2_new, _, _) = c2.subscribe_live("host-a/rp2/t2", "attach");
    assert_ne!(h2_new, h2);
    c2.send(ty::INPUT, h2_new, b"printf 'after-stall-%s\\n' ok\r");
    c2.expect_output_contains(h2_new, "after-stall-ok");

    drop(c2);
    drop(mux);
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Minimal `agent_bus::Handler` that fails every `screen_open` with a
/// `termd_restart` error while the host stays alive, to verify the single-retry
/// -> `lost failed` rule (fix #4).
struct RestartFailingScreenHandler;

impl agent_bus::Handler for RestartFailingScreenHandler {
    fn list(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        anyhow::bail!("unused in test")
    }
    fn status(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused in test")
    }
    fn capture(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused in test")
    }
    fn send(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        anyhow::bail!("unused in test")
    }
    fn respond(&self, _: &agent_bus::Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused in test")
    }
    fn deliver(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused in test")
    }
    fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused in test")
    }
    fn spawn(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused in test")
    }
    fn friction(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        anyhow::bail!("unused in test")
    }
    fn logs(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused in test")
    }
    fn resume(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused in test")
    }
    fn screen_open(
        &self,
        _ctx: &agent_bus::Context,
        _req: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        anyhow::bail!("termd restarted: engine unavailable")
    }
    fn screen_next(
        &self,
        _ctx: &agent_bus::Context,
        _req: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        anyhow::bail!("termd restarted: engine unavailable")
    }
}

/// Atomic handler wrapper so a test can swap serving handlers on a live host
/// without a `NoResponders` queryable gap.
struct SwappableHandler(Mutex<Arc<dyn agent_bus::Handler>>);

impl SwappableHandler {
    fn new(inner: Arc<dyn agent_bus::Handler>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(inner)))
    }
    fn swap(&self, next: Arc<dyn agent_bus::Handler>) {
        *self.0.lock().unwrap() = next;
    }
    fn get(&self) -> Arc<dyn agent_bus::Handler> {
        Arc::clone(&self.0.lock().unwrap())
    }
}

impl agent_bus::Handler for SwappableHandler {
    fn list(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        self.get().list(c, r)
    }
    fn status(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        self.get().status(c, r)
    }
    fn capture(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        self.get().capture(c, r)
    }
    fn send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        self.get().send(c, r)
    }
    fn respond(&self, c: &agent_bus::Context, r: agent_bus::RespondRequest) -> anyhow::Result<()> {
        self.get().respond(c, r)
    }
    fn deliver(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        self.get().deliver(c, r)
    }
    fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
        self.get().keys(c, r)
    }
    fn spawn(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        self.get().spawn(c, r)
    }
    fn friction(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        self.get().friction(c, r)
    }
    fn logs(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        self.get().logs(c, r)
    }
    fn resume(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        self.get().resume(c, r)
    }
    fn screen_open(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        self.get().screen_open(c, r)
    }
    fn screen_next(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        self.get().screen_next(c, r)
    }
    fn screen_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        self.get().screen_close(c, r)
    }
    fn screen_view(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenView> {
        self.get().screen_view(c, r)
    }
    fn screen_repaint(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        self.get().screen_repaint(c, r)
    }
    fn screen_list(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenList> {
        self.get().screen_list(c, r)
    }
    fn input_open(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputOpened> {
        self.get().input_open(c, r)
    }
    fn input_send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputSent> {
        self.get().input_send(c, r)
    }
    fn input_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<()> {
        self.get().input_close(c, r)
    }
}

/// Regression for plausible fixes #4 (stream-local failure while host stays up
/// reopens immediately ONCE with no `probe`, and goes `lost failed` on a second
/// consecutive failure) and #9 (`<name>@<host>` resolves adopted sessions and
/// non-default agents namespaces via `screen_open_agent` / `input_open_agent`).
/// Zero sleeps!
#[test]
fn mux_adopted_agent_shorthand_and_stream_local_reopen() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    // Non-default agents namespace + adopted session whose id is NOT `agent-<name>`.
    let custom_ag_ops = testing::new_test_client("custom-ag");
    custom_ag_ops
        .create_session("plain-adopted-pane", &HashMap::new())
        .unwrap();

    let rp3_ops = testing::new_test_client("rp3");
    rp3_ops.create_session("r1", &HashMap::new()).unwrap();

    let mut r = single_host_rig(&busd, "custom-ag");
    r.svc_a
        .storage()
        .create_agent(&agent_store::Agent {
            name: "adopted".into(),
            session_name: "plain-adopted-pane".into(),
            backend: "shell".into(),
            cwd: "/tmp".into(),
            ..Default::default()
        })
        .unwrap();

    // Serve `host-a` through an atomic `SwappableHandler` before connecting mux
    // so we can swap relay handlers in place without a `NoResponders` gap.
    let swappable = SwappableHandler::new(Arc::clone(&r.handler_a) as _);
    r.rpc_a = None;
    let rpc_swap = serve_rpc(&r.conn_a, "host-a", Arc::clone(&swappable) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "viewer-agents");
    let sock = r.dir_v.path().join("rp3.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    // #9: `adopted@host-a` opens `custom-ag/plain-adopted-pane` via
    // `screen_open_agent` + `input_open_agent` (matching single-view).
    let (h_ad, rep_ad, _) = c.subscribe_live("adopted@host-a", "attach");
    assert_eq!(rep_ad["role"], "attach", "{rep_ad}");
    c.send(ty::INPUT, h_ad, b"printf 'adopted-%s\\n' ok\r");
    c.expect_output_contains(h_ad, "adopted-ok");

    // #4a: drop the serving relay's stream while `host-a` stays UP (NO Alive
    // transition!): swap to a fresh `RpcHandler` and stop the old one so the
    // live `screen_next` fails with relay stream closed / no screen stream.
    // The bridge must reopen immediately with NO `probe` and emit `live` +
    // `REPAINT`, and typing must keep working.
    let (h_r1, _, _) = c.subscribe_live("host-a/rp3/r1", "attach");
    let handler_a2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a2.watch_bus(r.conn_a.clone()).unwrap();
    swappable.swap(Arc::clone(&handler_a2) as _);
    r.handler_a.stop();

    let re_ev = c.expect_link(h_r1, "reconnecting");
    assert_eq!(re_ev["reason"], "termd_restart", "{re_ev}");
    let mut saw_live = false;
    loop {
        let f = c.expect_frame("immediate reopen live+repaint without probe", |f| {
            f.stream == h_r1 && (f.ty == ty::EVENT || f.ty == ty::REPAINT)
        });
        if f.ty == ty::EVENT {
            let v: Value = serde_json::from_slice(&f.payload).unwrap();
            if v["ev"] == "link" && v["state"] == "live" {
                saw_live = true;
            }
        } else if f.ty == ty::REPAINT {
            assert!(saw_live, "REPAINT arrived before link live on reopen");
            break;
        }
    }
    c.send(ty::INPUT, h_r1, b"printf 'reopen-up-%s\\n' ok\r");
    c.expect_output_contains(h_r1, "reopen-up-ok");

    // #4b: if the immediate reopen fails a SECOND time with a stream-local
    // error while host-a stays up, it must emit `link lost failed` (never loop
    // or stay parked in `reconnecting`).
    swappable.swap(Arc::new(RestartFailingScreenHandler) as _);
    handler_a2.stop();

    let re_ev2 = c.expect_link(h_r1, "reconnecting");
    assert_eq!(re_ev2["reason"], "termd_restart", "{re_ev2}");
    let lost_ev = c.expect_link(h_r1, "lost");
    assert_eq!(lost_ev["reason"], "failed", "{lost_ev}");
    assert!(
        lost_ev["message"]
            .as_str()
            .unwrap_or("")
            .contains("termd restarted"),
        "{lost_ev}"
    );

    drop(c);
    assert!(mux.stop().success());
    drop(rpc_swap);
    r.alive_a = None;
    r.conn_v.close();
    r.conn_a.close();
}

/// Stand-in handler that rejects the first `fail_limit` `screen_open` calls
/// with `"viewer token ... is no longer live"`, recording every viewer token
/// presented, and delegates subsequent calls when a delegate is provided.
struct ViewerGoneHandler {
    opens: Arc<Mutex<Vec<String>>>,
    fail_limit: usize,
    delegate: Option<Arc<dyn agent_bus::Handler>>,
}

impl agent_bus::Handler for ViewerGoneHandler {
    fn list(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        match &self.delegate {
            Some(d) => d.list(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn status(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        match &self.delegate {
            Some(d) => d.status(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn capture(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        match &self.delegate {
            Some(d) => d.capture(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        match &self.delegate {
            Some(d) => d.send(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn respond(&self, c: &agent_bus::Context, r: agent_bus::RespondRequest) -> anyhow::Result<()> {
        match &self.delegate {
            Some(d) => d.respond(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn deliver(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        match &self.delegate {
            Some(d) => d.deliver(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
        match &self.delegate {
            Some(d) => d.keys(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn spawn(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        match &self.delegate {
            Some(d) => d.spawn(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn friction(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        match &self.delegate {
            Some(d) => d.friction(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn logs(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        match &self.delegate {
            Some(d) => d.logs(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn resume(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        match &self.delegate {
            Some(d) => d.resume(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn screen_open(
        &self,
        ctx: &agent_bus::Context,
        req: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        let idx = {
            let mut v = self.opens.lock().unwrap();
            v.push(req.viewer.clone());
            v.len()
        };
        if idx <= self.fail_limit {
            anyhow::bail!(
                "viewer token rmux/viewer/view/{} is no longer live",
                req.viewer
            );
        }
        match &self.delegate {
            Some(d) => d.screen_open(ctx, req),
            None => anyhow::bail!("unexpected delegate-less screen_open"),
        }
    }
    fn screen_next(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        match &self.delegate {
            Some(d) => d.screen_next(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn screen_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        match &self.delegate {
            Some(d) => d.screen_close(c, r),
            None => Ok(()),
        }
    }
    fn input_open(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputOpened> {
        match &self.delegate {
            Some(d) => d.input_open(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn input_send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputSent> {
        match &self.delegate {
            Some(d) => d.input_send(c, r),
            None => anyhow::bail!("unused in test"),
        }
    }
    fn input_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<()> {
        match &self.delegate {
            Some(d) => d.input_close(c, r),
            None => Ok(()),
        }
    }
}

/// Regression for round-2 finding #1: `"viewer token ... is no longer live"`
/// while the host stays up must rotate the per-connection viewer token for
/// that host and retry ONCE (recovering on a transient stale token, or going
/// `lost failed` after exactly 2 distinct opens on a persistent rejection —
/// never spinning in a hot reopen loop).
#[test]
fn mux_viewer_token_gone_rotates_and_stops_at_two_opens() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let ops = testing::new_test_client("rp9");
    ops.create_session("t1", &HashMap::new()).unwrap();

    let mut r = single_host_rig(&busd, "rp9-agents");
    let opens_forever = Arc::new(Mutex::new(Vec::<String>::new()));
    let persistent = Arc::new(ViewerGoneHandler {
        opens: Arc::clone(&opens_forever),
        fail_limit: usize::MAX,
        delegate: None,
    });
    let swappable = SwappableHandler::new(persistent as _);
    r.rpc_a = None;
    let rpc = serve_rpc(&r.conn_a, "host-a", Arc::clone(&swappable) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "rp9-agents");
    let sock = r.dir_v.path().join("rp9.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);

    // Part A: persistent "viewer token is no longer live" -> exactly 2 opens
    // with 2 distinct rotated viewer tokens, then `lost failed`.
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let req = c.send_req(json!({
        "op": "subscribe",
        "id": "host-a/rp9/t1",
        "mode": "raw",
        "role": "watch",
        "flow": "lossy",
        "history_rows": 0,
    }));
    let rep = c.expect_reply(req);
    assert_eq!(rep["ok"], true, "{rep}");
    let h = rep["handle"].as_u64().unwrap() as u32;

    let re_ev = c.expect_link(h, "reconnecting");
    assert_eq!(re_ev["reason"], "termd_restart", "{re_ev}");
    let lost_ev = c.expect_link(h, "lost");
    assert_eq!(lost_ev["reason"], "failed", "{lost_ev}");
    assert!(
        lost_ev["message"]
            .as_str()
            .unwrap_or("")
            .contains("viewer token"),
        "{lost_ev}"
    );

    // Confirm connection stays healthy and no 3rd open happens.
    let ping = c.send_req(json!({"op": "ping"}));
    assert_eq!(c.expect_reply(ping)["ok"], true);
    let recorded = opens_forever.lock().unwrap().clone();
    assert_eq!(
        recorded.len(),
        2,
        "expected exactly 2 screen_open calls (initial + 1 rotated retry), got {recorded:?}"
    );
    assert!(
        !recorded[0].is_empty() && !recorded[1].is_empty() && recorded[0] != recorded[1],
        "expected rotated distinct viewer tokens, got {recorded:?}"
    );
    drop(c);

    // Part B: transient single "viewer token is no longer live" -> rotates token
    // and recovers cleanly on the 2nd open, emitting `live` + `REPAINT`.
    let opens_once = Arc::new(Mutex::new(Vec::<String>::new()));
    let transient = Arc::new(ViewerGoneHandler {
        opens: Arc::clone(&opens_once),
        fail_limit: 1,
        delegate: Some(Arc::clone(&r.handler_a) as _),
    });
    swappable.swap(transient as _);

    let mut c2 = MuxClient::connect(&sock);
    c2.hello();
    let req2 = c2.send_req(json!({
        "op": "subscribe",
        "id": "host-a/rp9/t1",
        "mode": "raw",
        "role": "attach",
        "flow": "lossy",
        "history_rows": 0,
    }));
    let rep2 = c2.expect_reply(req2);
    assert_eq!(rep2["ok"], true, "{rep2}");
    let h2 = rep2["handle"].as_u64().unwrap() as u32;
    let re_ev2 = c2.expect_link(h2, "reconnecting");
    assert_eq!(re_ev2["reason"], "termd_restart", "{re_ev2}");
    let mut saw_live = false;
    loop {
        let f = c2.expect_frame("rotated token live+repaint", |f| {
            f.stream == h2 && (f.ty == ty::EVENT || f.ty == ty::REPAINT)
        });
        if f.ty == ty::EVENT {
            let v: Value = serde_json::from_slice(&f.payload).unwrap();
            if v["ev"] == "link" && v["state"] == "live" {
                saw_live = true;
            }
        } else if f.ty == ty::REPAINT {
            assert!(saw_live, "REPAINT arrived before link live");
            break;
        }
    }
    let recorded2 = opens_once.lock().unwrap().clone();
    assert_eq!(recorded2.len(), 2, "{recorded2:?}");
    assert_ne!(recorded2[0], recorded2[1], "{recorded2:?}");
    c2.send(ty::INPUT, h2, b"printf 'rotated-%s\\n' ok\r");
    c2.expect_output_contains(h2, "rotated-ok");

    drop(c2);
    assert!(mux.stop().success());
    // Still exactly 2 opens in Part A after teardown.
    assert_eq!(opens_forever.lock().unwrap().len(), 2);
    drop(rpc);
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Stand-in serving host behaving like an older `watched: false` host that
/// relies on explicit `input_close` and `screen_close` RPCs on bridge shutdown.
struct UnwatchedHandler {
    sent_repaint: AtomicBool,
    closed: Arc<(Mutex<bool>, std::sync::Condvar)>,
    screen_close_tx: Mutex<std::sync::mpsc::Sender<String>>,
    input_close_tx: Mutex<std::sync::mpsc::Sender<String>>,
}

impl agent_bus::Handler for UnwatchedHandler {
    fn list(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        anyhow::bail!("unused in test")
    }
    fn status(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused in test")
    }
    fn capture(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused in test")
    }
    fn send(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        anyhow::bail!("unused in test")
    }
    fn respond(&self, _: &agent_bus::Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused in test")
    }
    fn deliver(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused in test")
    }
    fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused in test")
    }
    fn spawn(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused in test")
    }
    fn friction(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        anyhow::bail!("unused in test")
    }
    fn logs(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused in test")
    }
    fn resume(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused in test")
    }
    fn screen_open(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        Ok(agent_bus::ScreenOpened {
            stream: "unw-s1".into(),
            handle: 1,
            cols: 80,
            rows: 24,
            seq: 1,
            instance: "inst-unw".into(),
            generation: 1,
            watched: false,
        })
    }
    fn screen_next(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        if !self.sent_repaint.swap(true, Ordering::SeqCst) {
            return Ok(agent_bus::ScreenFrames {
                frames: frame::encode_repaint(
                    1,
                    frame::RepaintHead {
                        seq: 1,
                        cols: 80,
                        rows: 24,
                        flags: 0,
                    },
                    b"\x1b[H",
                ),
                seq: 2,
                lagged: false,
                closed: false,
                generation: 1,
            });
        }
        let (lock, cv) = &*self.closed;
        let guard = lock.lock().unwrap();
        let _ = cv.wait_timeout_while(guard, TEST_WAIT, |done| !*done);
        Ok(agent_bus::ScreenFrames {
            frames: Vec::new(),
            seq: 2,
            lagged: false,
            closed: true,
            generation: 1,
        })
    }
    fn screen_close(
        &self,
        _: &agent_bus::Context,
        req: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        let _ = self.screen_close_tx.lock().unwrap().send(req.stream);
        let (lock, cv) = &*self.closed;
        *lock.lock().unwrap() = true;
        cv.notify_all();
        Ok(())
    }
    fn input_open(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputOpened> {
        Ok(agent_bus::InputOpened {
            session: "unw-i1".into(),
            handle: 1,
            cols: 80,
            rows: 24,
            instance: "inst-unw".into(),
            generation: 1,
            watched: false,
            lease_recall: false,
            ..Default::default()
        })
    }
    fn input_close(
        &self,
        _: &agent_bus::Context,
        req: agent_bus::InputRequest,
    ) -> anyhow::Result<()> {
        let _ = self.input_close_tx.lock().unwrap().send(req.session);
        Ok(())
    }
}

/// Regression for round-2 finding #5: stopping the mux bridge must still send
/// explicit `input_close` and `screen_close` RPCs (under its separate
/// `close_ctx`) while the local bus session is live so `watched: false` hosts
/// do not leak streams/input sessions until their idle timer expires.
#[test]
fn mux_shutdown_closes_unwatched_sessions() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "unw-agents");
    r.rpc_a = None;

    let (screen_tx, screen_rx) = std::sync::mpsc::channel();
    let (input_tx, input_rx) = std::sync::mpsc::channel();
    let closed_gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let handler = Arc::new(UnwatchedHandler {
        sent_repaint: AtomicBool::new(false),
        closed: Arc::clone(&closed_gate),
        screen_close_tx: Mutex::new(screen_tx),
        input_close_tx: Mutex::new(input_tx),
    });
    let rpc = serve_rpc(&r.conn_a, "host-a", handler as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "unw-agents");
    let sock = r.dir_v.path().join("unw.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (_h, rep, _) = c.subscribe_live("host-a/unw/t1", "attach");
    assert_eq!(rep["role"], "attach", "{rep}");

    // Stop the mux server while the client is STILL connected and the handle is live.
    assert!(mux.stop().success());

    assert_eq!(
        input_rx
            .recv_timeout(TEST_WAIT)
            .expect("missing explicit input_close on mux shutdown"),
        "unw-i1"
    );
    assert_eq!(
        screen_rx
            .recv_timeout(TEST_WAIT)
            .expect("missing explicit screen_close on mux shutdown"),
        "unw-s1"
    );

    // Ensure handler threads exit cleanly before teardown.
    {
        let (lock, cv) = &*closed_gate;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    drop(c);
    drop(rpc);
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Helper: reads `(cols, rows, own_count)` of terminal `id` in namespace `ns`.
fn term_dims(ns: &str, id: &str) -> (u16, u16, u32) {
    let mut conn = dial_termd(ns);
    let list: g3d_wire::ListReply = conn.request(g3d_wire::Op::List).unwrap();
    let t = list.terminals.into_iter().find(|t| t.id == id).unwrap();
    (t.cols, t.rows, t.subscribers.own)
}

/// Helper: checks whether the scratch termd in `ns` advertises 1.9 features.
fn termd_has_1_9(ns: &str) -> bool {
    let conn = dial_termd(ns);
    conn.welcome.features.iter().any(|f| f == "transient_take")
}

/// End-to-end mux 1.9 ops (and 1.8 fallback):
/// - `take` with omitted `cols`/`rows` (takes at current PTY size) and explicit `cols`/`rows`
/// - `take` validation (`cols` without `rows`, `lease` without `transient: true`)
/// - `if_vacant: true` refused with `owned` (+ structured `owner` on 1.9) without resizing
/// - `resize`, `release` (and `release { restore }`), `prior_owner` reinstatement on 1.9
/// - stale `lease` follows termd's normal rules (`owned` under `if_vacant` when owned;
///   fresh transient lease with a new token when vacant; reply carries `generation` and `lease`)
/// - `viewport` (`ok: true` on 1.9; `unsupported` on 1.8)
/// - `watch` handle refusals (`take` -> `read_only`, `resize`/`release` -> `not_owner`,
///   `viewport` -> `unsupported`)
#[test]
fn mux_take_release_resize_viewport_and_stale_lease() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "m19-agents");
    let ns = "m19-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    let (init_cols, init_rows, _) = term_dims(ns, "t1");
    let is_1_9 = termd_has_1_9(ns);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "m19-agents");
    let sock = r.dir_v.path().join("m19.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);

    let mut c1 = MuxClient::connect(&sock);
    c1.hello();
    let mut c2 = MuxClient::connect(&sock);
    c2.hello();

    let (h1, _, _) = c1.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let (h2, _, _) = c2.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let (hw, _, _) = c2.subscribe_live(&format!("host-a/{ns}/t1"), "watch");

    // 1. Watch handle refusals.
    for (body, want) in [
        (json!({"op": "take", "handle": hw}), "read_only"),
        (
            json!({"op": "resize", "handle": hw, "cols": 90, "rows": 25}),
            "not_owner",
        ),
        (json!({"op": "release", "handle": hw}), "not_owner"),
        (
            json!({"op": "viewport", "handle": hw, "cols": 90, "rows": 25}),
            "unsupported",
        ),
    ] {
        let req = c2.send_req(body.clone());
        let rep = c2.expect_reply(req);
        assert_eq!(rep["ok"], false, "{body} -> {rep}");
        assert_eq!(rep["error"]["code"], want, "{body} -> {rep}");
    }

    // 2. Request validation errors on `take`.
    for body in [
        json!({"op": "take", "handle": h1, "cols": 100}),
        json!({"op": "take", "handle": h1, "rows": 30}),
        json!({"op": "take", "handle": h1, "transient": false, "lease": "tok"}),
    ] {
        let req = c1.send_req(body.clone());
        let rep = c1.expect_reply(req);
        assert_eq!(rep["error"]["code"], "bad_request", "{body} -> {rep}");
    }

    // 3. `take` with omitted `cols`/`rows`: takes durably at current PTY size.
    let req = c1.send_req(json!({"op": "take", "handle": h1}));
    let rep = c1.expect_reply(req);
    assert_eq!(
        (
            rep["ok"].as_bool(),
            rep["role"].as_str(),
            rep["cols"].as_u64(),
            rep["rows"].as_u64()
        ),
        (
            Some(true),
            Some("own"),
            Some(u64::from(init_cols)),
            Some(u64::from(init_rows))
        ),
        "{rep}"
    );
    assert_eq!(term_dims(ns, "t1"), (init_cols, init_rows, 1));
    if is_1_9 {
        assert_eq!(rep["transient"], false, "{rep}");
        assert!(rep["generation"].as_u64().unwrap_or(0) >= 1, "{rep}");
        assert!(rep.get("lease").is_none(), "{rep}");
    }

    // Resize while durable owner.
    let req = c1.send_req(json!({"op": "resize", "handle": h1, "cols": 106, "rows": 32}));
    assert_eq!(c1.expect_reply(req)["ok"], true);
    assert_eq!(term_dims(ns, "t1"), (106, 32, 1));

    // 4. `c2` calls `take { if_vacant: true }` -> refused `owned` without resizing!
    let req = c2.send_req(json!({
        "op": "take", "handle": h2, "cols": 77, "rows": 19,
        "if_vacant": true, "transient": true
    }));
    let rep_owned = c2.expect_reply(req);
    assert_eq!(rep_owned["ok"], false, "{rep_owned}");
    assert_eq!(rep_owned["error"]["code"], "owned", "{rep_owned}");
    assert_eq!(term_dims(ns, "t1"), (106, 32, 1));
    if is_1_9 {
        assert_eq!(
            rep_owned["error"]["owner"]["client"], "rmuxai-input/viewer",
            "{rep_owned}"
        );
        assert_eq!(
            rep_owned["error"]["owner"]["transient"], false,
            "{rep_owned}"
        );
    }

    // 5. Stale lease while owned + `if_vacant: true` -> normal `owned` refusal (no special error).
    let req = c2.send_req(json!({
        "op": "take", "handle": h2, "cols": 88, "rows": 22,
        "if_vacant": true, "transient": true, "lease": "stale-token-xyz"
    }));
    let rep_stale_owned = c2.expect_reply(req);
    assert_eq!(
        rep_stale_owned["error"]["code"], "owned",
        "{rep_stale_owned}"
    );

    // 6. `c2` displaces `c1` with a transient lease (`if_vacant: false, transient: true`).
    let req = c2.send_req(json!({
        "op": "take", "handle": h2, "cols": 92, "rows": 26,
        "if_vacant": false, "transient": true
    }));
    let rep_tr = c2.expect_reply(req);
    assert_eq!(
        (
            rep_tr["ok"].as_bool(),
            rep_tr["role"].as_str(),
            rep_tr["cols"].as_u64(),
            rep_tr["rows"].as_u64()
        ),
        (Some(true), Some("own"), Some(92), Some(26)),
        "{rep_tr}"
    );
    assert_eq!(term_dims(ns, "t1"), (92, 26, 1));
    if is_1_9 {
        assert_eq!(rep_tr["transient"], true, "{rep_tr}");
        assert!(rep_tr["generation"].as_u64().unwrap_or(0) >= 1, "{rep_tr}");
        assert!(
            !rep_tr["lease"].as_str().unwrap_or("").is_empty(),
            "{rep_tr}"
        );
    }

    // `viewport`: ok on 1.9, unsupported on 1.8.
    let req = c2.send_req(json!({"op": "viewport", "handle": h2, "cols": 130, "rows": 40}));
    let rep_vp = c2.expect_reply(req);
    if is_1_9 {
        assert_eq!(rep_vp["ok"], true, "{rep_vp}");
    } else {
        assert_eq!(rep_vp["error"]["code"], "unsupported", "{rep_vp}");
    }

    // 7. `c2` releases -> restores 106x32 and (on 1.9) reinstates durable owner `c1`!
    let req = c2.send_req(json!({"op": "release", "handle": h2}));
    let rep_rel = c2.expect_reply(req);
    assert_eq!(
        (
            rep_rel["ok"].as_bool(),
            rep_rel["role"].as_str(),
            rep_rel["cols"].as_u64(),
            rep_rel["rows"].as_u64()
        ),
        (Some(true), Some("attach"), Some(106), Some(32)),
        "{rep_rel}"
    );
    if is_1_9 {
        assert_eq!(term_dims(ns, "t1"), (106, 32, 1));
        // Reinstated `c1` can resize immediately!
        let req = c1.send_req(json!({"op": "resize", "handle": h1, "cols": 108, "rows": 33}));
        assert_eq!(c1.expect_reply(req)["ok"], true);
        assert_eq!(term_dims(ns, "t1"), (108, 33, 1));
        // `c1` releases so terminal is vacant.
        let req = c1.send_req(json!({"op": "release", "handle": h1}));
        assert_eq!(c1.expect_reply(req)["ok"], true);
        assert_eq!(term_dims(ns, "t1"), (108, 33, 0));

        // 8. Stale `lease` when terminal is vacant -> succeeds as a fresh transient lease
        //    with a NEW lease token and valid `generation`!
        let req = c2.send_req(json!({
            "op": "take", "handle": h2, "if_vacant": true, "transient": true,
            "lease": "stale-token-xyz"
        }));
        let rep_fresh = c2.expect_reply(req);
        assert_eq!(rep_fresh["ok"], true, "{rep_fresh}");
        assert_eq!(rep_fresh["transient"], true, "{rep_fresh}");
        assert!(
            rep_fresh["generation"].as_u64().unwrap_or(0) >= 1,
            "{rep_fresh}"
        );
        let new_lease = rep_fresh["lease"].as_str().unwrap_or("");
        assert!(
            !new_lease.is_empty() && new_lease != "stale-token-xyz",
            "{rep_fresh}"
        );
        assert_eq!(
            (rep_fresh["cols"].as_u64(), rep_fresh["rows"].as_u64()),
            (Some(108), Some(33)),
            "omitted cols/rows took at current PTY size: {rep_fresh}"
        );

        // `release` with explicit `restore` size.
        let req = c2.send_req(json!({
            "op": "release", "handle": h2, "restore": {"cols": 99, "rows": 29}
        }));
        let rep_r = c2.expect_reply(req);
        assert_eq!(
            (
                rep_r["ok"].as_bool(),
                rep_r["cols"].as_u64(),
                rep_r["rows"].as_u64()
            ),
            (Some(true), Some(99), Some(29)),
            "{rep_r}"
        );
        assert_eq!(term_dims(ns, "t1"), (99, 29, 0));
    }

    drop(c1);
    drop(c2);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Tests BOTH transient lease recall paths on 1.9:
/// (A) Same mux handle across `host_offline` reconnect (same generation):
///     mux recalls with its saved lease -> wall gets `EVENT link live` then `EVENT role own`,
///     size restored to lessee's size, resize works.
/// (B) Same mux handle across `host_offline` when another owner took while offline:
///     recall refused -> wall gets `EVENT link live` then `EVENT role attach`, token dropped.
/// (C) Across mux connections (mux restart drops wall socket):
///     wall passes `take` reply's `lease` on a new mux connection -> exact lease recalled!
#[test]
fn mux_lease_recall_across_reconnect_and_mux_restart() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrec-agents");
    let ns = "mrec-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    if !termd_has_1_9(ns) {
        eprintln!("skipping 1.9 recall test against 1.8 g3d-termd");
        r.rpc_a = None;
        r.alive_a = None;
        r.handler_a.stop();
        r.conn_v.close();
        r.conn_a.close();
        return;
    }
    let (init_cols, init_rows, _) = term_dims(ns, "t1");
    let mut sf = status_follow(ns);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrec-agents");
    let sock = r.dir_v.path().join("mrec.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);

    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, rep_sub, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let gen1 = rep_sub["generation"].as_u64().unwrap();
    assert!(gen1 >= 1);

    // Take transient lease 95x25.
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    let rep_tk = c.expect_reply(req);
    assert_eq!(rep_tk["ok"], true, "{rep_tk}");
    assert_eq!(rep_tk["transient"], true, "{rep_tk}");
    assert_eq!(rep_tk["generation"], gen1, "{rep_tk}");
    assert!(
        !rep_tk["lease"].as_str().unwrap_or("").is_empty(),
        "{rep_tk}"
    );
    assert_eq!(term_dims(ns, "t1"), (95, 25, 1));

    // --- Case A: host_offline -> host back up on same generation -> mux recalls lease! ---
    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    let rec = c.expect_link(h, "reconnecting");
    assert_eq!(rec["reason"], "host_offline", "{rec}");

    // Termd saw input session close -> restored `pre_lease_size` and stashed `last_lease`.
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == init_cols
                && t.rows == init_rows
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // Bring host-a back up (same termd, same generation).
    let handler_a2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a2.watch_bus(r.conn_a.clone()).unwrap();
    let rpc_a2 = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler_a2) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    let alive_a2 = r.conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    // Wall gets `EVENT link live` followed by `EVENT role own`!
    let live2 = c.expect_link(h, "live");
    assert_eq!(live2["generation"], gen1, "{live2}");
    let role_own = c.expect_role(h, "own");
    assert_eq!(role_own["role"], "own", "{role_own}");
    assert_eq!(term_dims(ns, "t1"), (95, 25, 1));

    // Wall can resize immediately (updates saved_lease size to 92x22).
    let req = c.send_req(json!({"op": "resize", "handle": h, "cols": 92, "rows": 22}));
    assert_eq!(c.expect_reply(req)["ok"], true);
    assert_eq!(term_dims(ns, "t1"), (92, 22, 1));

    // --- Case B: host_offline -> another owner takes while offline -> recall refused! ---
    drop(alive_a2);
    drop(rpc_a2);
    handler_a2.stop();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    let rec2 = c.expect_link(h, "reconnecting");
    assert_eq!(rec2["reason"], "host_offline", "{rec2}");
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == init_cols
                && t.rows == init_rows
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // Direct owner takes durable ownership at 110x35 while host-a is offline.
    let mut direct_owner = dial_termd(ns);
    let _: serde_json::Value = direct_owner
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: "t1".into(),
            mode: g3d_wire::Mode::None,
            role: g3d_wire::Role::Own,
            history_rows: None,
            flow: Some(g3d_wire::Flow::Lossy),
            cols: Some(110),
            rows: Some(35),
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    assert_eq!(term_dims(ns, "t1"), (110, 35, 1));

    // Bring host-a back up.
    let handler_a3 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a3.watch_bus(r.conn_a.clone()).unwrap();
    let rpc_a3 = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler_a3) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    let alive_a3 = r.conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    // Recall was refused -> wall gets `EVENT link live` then `EVENT role attach`!
    let _ = c.expect_link(h, "live");
    let role_att = c.expect_role(h, "attach");
    assert_eq!(role_att["role"], "attach", "{role_att}");
    assert_eq!(term_dims(ns, "t1"), (110, 35, 1));
    let req = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
    assert_eq!(c.expect_reply(req)["error"]["code"], "not_owner");

    // --- Case C: Across mux connections (mux restart): wall recalls with `lease` token! ---
    // Keep `direct_owner` as durable `prior_owner` so recall proves it even works
    // over `prior_owner`! Take transient lease over `direct_owner`.
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 98, "rows": 28,
        "if_vacant": false, "transient": true
    }));
    let rep_c = c.expect_reply(req);
    assert_eq!(rep_c["ok"], true, "{rep_c}");
    let wall_lease = rep_c["lease"].as_str().unwrap().to_string();
    let wall_gen = rep_c["generation"].as_u64().unwrap();
    assert!(!wall_lease.is_empty() && wall_gen == gen1);
    assert_eq!(term_dims(ns, "t1"), (98, 28, 1));

    // Restart mux (simulating `agent bus run` restart dropping the wall's connection).
    drop(c);
    assert!(mux.stop().success());
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == 110
                && t.rows == 35
                && t.subscribers
                    .iter()
                    .filter(|s| s.role == g3d_wire::Role::Own)
                    .count()
                    == 1
        })
    });

    let sock2 = r.dir_v.path().join("mrec2.sock");
    let mut mux2 = MuxChild::spawn(&cfg, &sock2);
    let mut c2 = MuxClient::connect(&sock2);
    c2.hello();
    let (h2, rep_sub2, _) = c2.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    assert_eq!(rep_sub2["generation"].as_u64(), Some(wall_gen));

    // Wall passes its saved `lease` on the new mux connection with `if_vacant: true`!
    let req = c2.send_req(json!({
        "op": "take", "handle": h2, "cols": 98, "rows": 28,
        "if_vacant": true, "transient": true, "lease": wall_lease
    }));
    let rep_recalled = c2.expect_reply(req);
    assert_eq!(rep_recalled["ok"], true, "{rep_recalled}");
    assert_eq!(rep_recalled["role"], "own", "{rep_recalled}");
    assert_eq!(
        rep_recalled["lease"], wall_lease,
        "expected exact lease recall: {rep_recalled}"
    );
    assert_eq!(rep_recalled["generation"], wall_gen, "{rep_recalled}");
    assert_eq!(term_dims(ns, "t1"), (98, 28, 1));

    drop(c2);
    drop(direct_owner);
    drop(sf);
    assert!(mux2.stop().success());
    drop(alive_a3);
    drop(rpc_a3);
    handler_a3.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// On 1.9, a `g3d-termd` engine upgrade (`Op::Upgrade`) while a transient lessee
/// is completely idle ends and restores the transient lease at the cut; the wall
/// receives `EVENT link {state:"live", generation: G+1}` and `EVENT role {role:"attach",
/// reason:"upgrade"}` BEFORE the new `REPAINT`, typing keeps working, and the old
/// lease token is never reused.
#[test]
fn mux_upgrade_ends_transient_lease_while_idle() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mup-agents");
    let ns = "mup-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    if !termd_has_1_9(ns) {
        eprintln!("skipping 1.9 upgrade test against 1.8 g3d-termd");
        r.rpc_a = None;
        r.alive_a = None;
        r.handler_a.stop();
        r.conn_v.close();
        r.conn_a.close();
        return;
    }
    let (init_cols, init_rows, _) = term_dims(ns, "t1");

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mup-agents");
    let sock = r.dir_v.path().join("mup.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, rep_sub, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let gen1 = rep_sub["generation"].as_u64().unwrap();

    // Take transient lease shrinking the terminal to 95x25.
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    let rep_tk = c.expect_reply(req);
    assert_eq!(rep_tk["ok"], true, "{rep_tk}");
    assert_eq!(term_dims(ns, "t1"), (95, 25, 1));

    // Trigger `Op::Upgrade` on termd while the wall is completely idle!
    let mut up = dial_termd(ns);
    let _: serde_json::Value = up
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(up);

    // On t138+ termd, `TermOp::Cut` emits `EVENT owner { reason: "upgrade" }`
    // right before `ERROR restart`, so the mux pushes `EVENT role attach
    // (upgrade)` immediately at the cut (before `EVENT link live (gen+1)` and
    // strictly before `REPAINT`), matching local `g3d-termd`. Older daemons
    // lacking `owner_seq` emit it right after `EVENT link live (gen+1)` and
    // before `REPAINT`. Either way, it arrives exactly once before `REPAINT`.
    let mut saw_live = false;
    let mut role_count = 0usize;
    let deadline = Instant::now() + TEST_WAIT;
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for upgrade frames"
        );
        let f = c.next_frame();
        if f.stream != h {
            continue;
        }
        if f.ty == ty::EVENT {
            let v: Value = serde_json::from_slice(&f.payload).unwrap();
            if v["ev"] == "link"
                && v["state"] == "live"
                && v["generation"].as_u64().unwrap_or(0) > gen1
            {
                saw_live = true;
            } else if v["ev"] == "role" && v["role"] == "attach" {
                assert_eq!(v["reason"], "upgrade", "{v}");
                role_count += 1;
            }
        } else if f.ty == ty::REPAINT && saw_live {
            assert_eq!(
                role_count, 1,
                "EVENT role attach (upgrade) must arrive exactly once BEFORE REPAINT on upgrade"
            );
            let (head, _) = frame::parse_repaint(&f.payload).unwrap();
            assert_eq!((head.cols, head.rows), (init_cols, init_rows));
            break;
        }
    }

    assert_eq!(term_dims(ns, "t1"), (init_cols, init_rows, 0));

    // Typing still works after upgrade (triggering silent input resubscribe on
    // gen+1) with NO duplicate `EVENT role`, and `resize` is refused (`not_owner`).
    c.send(ty::INPUT, h, b"printf 'up-%s\\n' ok\r");
    c.expect_output_contains(h, "up-ok");
    let req = c.send_req(json!({"op": "resize", "handle": h, "cols": 90, "rows": 24}));
    assert_eq!(c.expect_reply(req)["error"]["code"], "not_owner");
    for f in &c.buffered {
        if f.ty == ty::EVENT
            && f.stream == h
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert_ne!(
                v["ev"], "role",
                "must not emit duplicate EVENT role after upgrade: {v}"
            );
        }
    }

    drop(c);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Mock handler emitting hostile `EVENT owner`, `EVENT writer`, and `EVENT role`
/// frames so mux sanitization and passthrough of `reason` are verified end-to-end
/// even before `g3d-termd` emits `owner`/`writer` itself.
struct MetaEventsHandler {
    sent: AtomicBool,
    closed: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

impl agent_bus::Handler for MetaEventsHandler {
    fn list(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        anyhow::bail!("unused")
    }
    fn status(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused")
    }
    fn capture(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused")
    }
    fn send(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        anyhow::bail!("unused")
    }
    fn respond(&self, _: &agent_bus::Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn deliver(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused")
    }
    fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn spawn(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
    }
    fn resume(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused")
    }
    fn friction(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        anyhow::bail!("unused")
    }
    fn screen_open(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        Ok(agent_bus::ScreenOpened {
            stream: "meta-s1".into(),
            handle: 3,
            cols: 80,
            rows: 24,
            seq: 1,
            instance: "inst-meta".into(),
            generation: 1,
            watched: true,
        })
    }
    fn screen_next(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        if !self.sent.swap(true, Ordering::SeqCst) {
            let mut frames = frame::encode_repaint(
                3,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            );
            let long_owner = format!("rmuxai-input/\x1b]52;c;evil\x07\u{202e}{}", "x".repeat(200));
            frames.extend_from_slice(&frame::encode_json(
                ty::EVENT,
                3,
                &json!({"ev": "owner", "owner": {"conn": 5, "client": long_owner, "transient": true}}),
            ));
            frames.extend_from_slice(&frame::encode_json(
                ty::EVENT,
                3,
                &json!({"ev": "writer", "writer": {"conn": 6, "client": "rmuxai-auto/send\r\n\u{2066}"}}),
            ));
            frames.extend_from_slice(&frame::encode_json(
                ty::EVENT,
                3,
                &json!({"ev": "role", "role": "attach", "reason": "upgrade\x1b"}),
            ));
            return Ok(agent_bus::ScreenFrames {
                frames,
                seq: 2,
                lagged: false,
                closed: false,
                generation: 1,
            });
        }
        let (lock, cv) = &*self.closed;
        let guard = lock.lock().unwrap();
        let _ = cv.wait_timeout_while(guard, TEST_WAIT, |done| !*done);
        Ok(agent_bus::ScreenFrames {
            frames: Vec::new(),
            seq: 2,
            lagged: false,
            closed: true,
            generation: 1,
        })
    }
    fn screen_close(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        let (lock, cv) = &*self.closed;
        *lock.lock().unwrap() = true;
        cv.notify_all();
        Ok(())
    }
}

#[test]
fn mux_forwards_and_sanitizes_owner_writer_and_role_reason() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "meta-agents");
    r.rpc_a = None;

    let closed = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let handler = Arc::new(MetaEventsHandler {
        sent: AtomicBool::new(false),
        closed: Arc::clone(&closed),
    });
    let rpc = serve_rpc(&r.conn_a, "host-a", handler as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "meta-agents");
    let sock = r.dir_v.path().join("meta.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live("host-a/meta/t1", "watch");

    let ev_owner: Value = serde_json::from_slice(
        &c.expect_frame("EVENT owner", |f| {
            f.ty == ty::EVENT
                && f.stream == h
                && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "owner")
        })
        .payload,
    )
    .unwrap();
    assert_eq!(ev_owner["owner"]["conn"], 5);
    assert_eq!(ev_owner["owner"]["transient"], true);
    let oc = ev_owner["owner"]["client"].as_str().unwrap();
    assert!(
        oc.len() <= agent_termd::MAX_CLIENT_BYTES,
        "len={}",
        oc.len()
    );
    assert!(!oc.contains('\x1b') && !oc.contains('\x07') && !oc.contains('\u{202e}'));

    let ev_writer: Value = serde_json::from_slice(
        &c.expect_frame("EVENT writer", |f| {
            f.ty == ty::EVENT
                && f.stream == h
                && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "writer")
        })
        .payload,
    )
    .unwrap();
    assert_eq!(
        ev_writer,
        json!({"ev": "writer", "writer": {"conn": 6, "client": "rmuxai-auto/send"}})
    );

    let ev_role = c.expect_role(h, "attach");
    assert_eq!(ev_role["reason"], "upgrade", "{ev_role}");

    {
        let (lock, cv) = &*closed;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    drop(c);
    assert!(mux.stop().success());
    drop(rpc);
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Review repro 1: after another viewer took ownership (invalidating `last_lease`)
/// and left, reconnecting on the same generation must NOT adopt a fresh lease as a
/// recall — the terminal stays at the other viewer's size and vacant, and the wall
/// gets `EVENT role attach` (resize returns `not_owner`).
#[test]
fn review_recall_after_other_viewer_took_and_left() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrv-agents");
    let ns = "mrv-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    if !termd_has_1_9(ns) {
        eprintln!("skipping 1.9 recall test against 1.8 g3d-termd");
        r.rpc_a = None;
        r.alive_a = None;
        r.handler_a.stop();
        r.conn_v.close();
        r.conn_a.close();
        return;
    }
    let (init_cols, init_rows, _) = term_dims(ns, "t1");
    let mut sf = status_follow(ns);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrv-agents");
    let sock = r.dir_v.path().join("mrv.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, _rep_sub, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");

    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    let rep_tk = c.expect_reply(req);
    assert_eq!(rep_tk["ok"], true, "{rep_tk}");
    let stale_lease = rep_tk["lease"]
        .as_str()
        .expect("transient take returns lease")
        .to_string();

    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    let _ = c.expect_link(h, "reconnecting");
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == init_cols
                && t.rows == init_rows
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // Another viewer explicitly takes durable 110x35 (invalidating last_lease), then leaves.
    let mut direct_owner = dial_termd(ns);
    let _: serde_json::Value = direct_owner
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: "t1".into(),
            mode: g3d_wire::Mode::None,
            role: g3d_wire::Role::Own,
            history_rows: None,
            flow: Some(g3d_wire::Flow::Lossy),
            cols: Some(110),
            rows: Some(35),
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    assert_eq!(term_dims(ns, "t1"), (110, 35, 1));
    drop(direct_owner);
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == 110
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // Watch the terminal directly from termd across the reconnect so we prove
    // `recall: true` refuses `no_lease` touching NOTHING (zero size or owner
    // events — not even a brief flicker).
    let mut obs = dial_termd(ns);
    let _: serde_json::Value = obs
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: "t1".into(),
            mode: g3d_wire::Mode::Raw,
            role: g3d_wire::Role::Watch,
            history_rows: Some(0),
            flow: Some(g3d_wire::Flow::Lossy),
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    // Flush initial REPAINT and initial state events ahead of the reconnect.
    let _: g3d_wire::Empty = obs.request(g3d_wire::Op::Ping).unwrap();
    let _ = obs.take_backlog();

    let handler_a2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a2.watch_bus(r.conn_a.clone()).unwrap();
    let rpc_a2 = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler_a2) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    let alive_a2 = r.conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let _ = c.expect_link(h, "live");
    let role_att = c.expect_role(h, "attach");
    assert_eq!(role_att["role"], "attach", "{role_att}");
    let dims = term_dims(ns, "t1");
    assert_eq!(
        dims,
        (110, 35, 0),
        "mux must not re-take with a stale lease when terminal is vacant"
    );
    // Flush any events termd emitted during the reconnect and verify ZERO
    // `size` or `owner` events occurred (recall-only touched nothing).
    let _: g3d_wire::Empty = obs.request(g3d_wire::Op::Ping).unwrap();
    for f in obs.take_backlog() {
        if f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert!(
                !matches!(v["ev"].as_str(), Some("size" | "owner")),
                "recall-only take must not touch size or ownership, got event: {v}"
            );
        }
    }
    drop(obs);

    let req = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
    let rep = c.expect_reply(req);
    assert_eq!(rep["error"]["code"], "not_owner", "{rep}");

    // Explicit `recall: true` over the mux refuses `no_lease` without touching size,
    // while explicit `take { transient: true, lease }` (without `recall`) keeps
    // termd's normal rules and acquires a fresh transient lease.
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true, "lease": stale_lease, "recall": true
    }));
    let rep_no = c.expect_reply(req);
    assert_eq!(rep_no["ok"], false, "{rep_no}");
    assert_eq!(rep_no["error"]["code"], "no_lease", "{rep_no}");
    assert_eq!(term_dims(ns, "t1"), (110, 35, 0));

    c.buffered.clear();
    let req_fresh = c.send_req(json!({
        "op": "take", "handle": h, "cols": 96, "rows": 26,
        "if_vacant": true, "transient": true, "lease": stale_lease
    }));
    // Collect both the `take` reply and termd 6427c3e's real `EVENT owner`
    // in one loop (the two come from separate termd connections so either can
    // arrive first).
    let mut rep_fresh: Option<Value> = None;
    let mut saw_owner = false;
    while rep_fresh.is_none() || !saw_owner {
        let f = c.next_frame();
        if f.ty == ty::REPLY
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            && v["req"].as_u64() == Some(req_fresh)
        {
            rep_fresh = Some(v);
        } else if f.ty == ty::EVENT
            && f.stream == h
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            && v["ev"] == "owner"
            && v["owner"].is_object()
        {
            assert_eq!(v["owner"]["transient"], true, "{v}");
            assert!(
                v["owner"]["client"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("rmuxai-input/")),
                "{v}"
            );
            saw_owner = true;
        }
    }
    let rep_fresh = rep_fresh.unwrap();
    assert_eq!(rep_fresh["ok"], true, "{rep_fresh}");
    let fresh_lease = rep_fresh["lease"].as_str().unwrap_or("");
    assert!(
        !fresh_lease.is_empty() && fresh_lease != stale_lease,
        "{rep_fresh}"
    );
    assert_eq!(term_dims(ns, "t1"), (96, 26, 1));

    // Real `EVENT writer` from g3d-termd 6427c3e flows cleanly through the mux
    // with the sanitized client name.
    c.send(ty::INPUT, h, b"x");
    loop {
        let f = c.next_frame();
        if f.ty == ty::EVENT
            && f.stream == h
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            && v["ev"] == "writer"
            && v["writer"].is_object()
        {
            assert!(
                v["writer"]["client"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("rmuxai-input/")),
                "{v}"
            );
            break;
        }
    }

    drop(c);
    drop(sf);
    assert!(mux.stop().success());
    drop(alive_a2);
    drop(rpc_a2);
    handler_a2.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Review repro 2: `release` while a handle is reconnecting drops `saved_lease`
/// and answers `{ok: true, role: "attach"}` (no sizes), so when the host returns
/// the released lease is never recalled and the terminal stays at its pre-lease
/// size and vacant.
#[test]
fn review_release_while_reconnecting_then_recall() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrw-agents");
    let ns = "mrw-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    if !termd_has_1_9(ns) {
        eprintln!("skipping 1.9 release-while-reconnecting test against 1.8 g3d-termd");
        r.rpc_a = None;
        r.alive_a = None;
        r.handler_a.stop();
        r.conn_v.close();
        r.conn_a.close();
        return;
    }
    let (init_cols, init_rows, _) = term_dims(ns, "t1");
    let mut sf = status_follow(ns);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrw-agents");
    let sock = r.dir_v.path().join("mrw.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, _rep_sub, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    assert_eq!(c.expect_reply(req)["ok"], true);

    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    let _ = c.expect_link(h, "reconnecting");
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == init_cols
                && t.rows == init_rows
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // The wall user releases while the link is reconnecting: succeeds immediately
    // with `role: "attach"` and no sizes, and drops the saved recall token.
    let req = c.send_req(json!({"op": "release", "handle": h}));
    let rep_rel = c.expect_reply(req);
    assert_eq!(rep_rel["ok"], true, "{rep_rel}");
    assert_eq!(rep_rel["role"], "attach", "{rep_rel}");
    assert!(
        rep_rel.get("cols").is_none() && rep_rel.get("rows").is_none(),
        "{rep_rel}"
    );

    let handler_a2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    handler_a2.watch_bus(r.conn_a.clone()).unwrap();
    let rpc_a2 = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler_a2) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    let alive_a2 = r.conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let _ = c.expect_link(h, "live");
    let req = c.send_req(json!({"op": "viewport", "handle": h, "cols": 80, "rows": 24}));
    assert_eq!(c.expect_reply(req)["ok"], true);
    let dims = term_dims(ns, "t1");
    assert_eq!(
        dims,
        (init_cols, init_rows, 0),
        "released lease must not be recalled on reconnect"
    );

    drop(c);
    drop(sf);
    assert!(mux.stop().success());
    drop(alive_a2);
    drop(rpc_a2);
    handler_a2.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Review round 2 item 4: when the serving host does NOT advertise
/// `InputOpened.lease_recall: true` (simulating an older serving `agent` that
/// ignores unknown `recall` JSON fields), the mux must skip automatic recall
/// completely (zero `input_take` calls, zero size/owner flicker, drops token
/// and sends `EVENT role attach`) AND refuse explicit `take { recall: true }`
/// with `unsupported` without forwarding `input_take`.
#[test]
fn review2_host_without_lease_recall_skips_auto_recall_and_refuses_explicit() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mr4-agents");
    let ns = "mr4-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    if !termd_has_1_9(ns) {
        eprintln!("skipping 1.9 lease_recall gating test against 1.8 g3d-termd");
        r.rpc_a = None;
        r.alive_a = None;
        r.handler_a.stop();
        r.conn_v.close();
        r.conn_a.close();
        return;
    }
    let (init_cols, init_rows, _) = term_dims(ns, "t1");
    let mut sf = status_follow(ns);

    struct NoRecallHostHandler {
        inner: Arc<agent_service::RpcHandler>,
        take_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl agent_bus::Handler for NoRecallHostHandler {
        fn list(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            self.inner.list(c, req)
        }
        fn status(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            self.inner.status(c, req)
        }
        fn capture(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            self.inner.capture(c, req)
        }
        fn logs(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            self.inner.logs(c, req)
        }
        fn send(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            self.inner.send(c, req)
        }
        fn keys(&self, c: &agent_bus::Context, req: agent_bus::KeysRequest) -> anyhow::Result<()> {
            self.inner.keys(c, req)
        }
        fn respond(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            self.inner.respond(c, req)
        }
        fn deliver(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            self.inner.deliver(c, req)
        }
        fn spawn(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            self.inner.spawn(c, req)
        }
        fn cleanup(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::CleanupRequest,
        ) -> anyhow::Result<agent_bus::CleanupResponse> {
            self.inner.cleanup(c, req)
        }
        fn state(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::StateRequest,
        ) -> anyhow::Result<agent_bus::StateResponse> {
            self.inner.state(c, req)
        }
        fn stage(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::StageRequest,
        ) -> anyhow::Result<agent_bus::StageResponse> {
            self.inner.stage(c, req)
        }
        fn template(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::TemplateRequest,
        ) -> anyhow::Result<agent_bus::TemplateResponse> {
            self.inner.template(c, req)
        }
        fn fleet(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::FleetRequest,
        ) -> anyhow::Result<agent_bus::FleetHost> {
            self.inner.fleet(c, req)
        }
        fn friction(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            self.inner.friction(c, req)
        }
        fn resume(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            self.inner.resume(c, req)
        }
        fn screen_open(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            self.inner.screen_open(c, req)
        }
        fn screen_next(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            self.inner.screen_next(c, req)
        }
        fn screen_view(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenView> {
            self.inner.screen_view(c, req)
        }
        fn screen_repaint(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_repaint(c, req)
        }
        fn screen_close(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_close(c, req)
        }
        fn screen_list(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenList> {
            self.inner.screen_list(c, req)
        }
        fn input_open(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            let mut opened = self.inner.input_open(c, req)?;
            // Simulate an older serving host that does not advertise `lease_recall`.
            opened.lease_recall = false;
            Ok(opened)
        }
        fn input_send(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            self.inner.input_send(c, req)
        }
        fn input_take(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            self.take_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.input_take(c, req)
        }
        fn input_resize(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            self.inner.input_resize(c, req)
        }
        fn input_release(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            self.inner.input_release(c, req)
        }
        fn input_viewport(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            self.inner.input_viewport(c, req)
        }
        fn input_close(
            &self,
            c: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            self.inner.input_close(c, req)
        }
    }

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mr4-agents");
    let sock = r.dir_v.path().join("mr4.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();
    let (h, _rep_sub, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");

    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    let rep_tk = c.expect_reply(req);
    assert_eq!(rep_tk["ok"], true, "{rep_tk}");
    let tok = rep_tk["lease"].as_str().unwrap().to_string();

    // Host drops -> termd restores pre-lease size and saves last_lease.
    r.alive_a = None;
    r.rpc_a = None;
    r.handler_a.stop();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    let _ = c.expect_link(h, "reconnecting");
    wait_status(&mut sf, |st| {
        st.terminals.iter().any(|t| {
            t.id == "t1"
                && t.cols == init_cols
                && t.rows == init_rows
                && t.subscribers.iter().all(|s| s.role != g3d_wire::Role::Own)
        })
    });

    // Bring host back up advertising `lease_recall: false` (mixed-fleet older host).
    let take_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let inner2 = Arc::new(new_rpc_handler_with(
        Arc::clone(&r.svc_a),
        RpcExtras {
            non_agent_namespaces: Some(true),
            ..Default::default()
        },
    ));
    inner2.watch_bus(r.conn_a.clone()).unwrap();
    let wrapped = Arc::new(NoRecallHostHandler {
        inner: Arc::clone(&inner2),
        take_calls: Arc::clone(&take_calls),
    });
    let rpc_a2 = serve_rpc(&r.conn_a, "host-a", wrapped as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    let alive_a2 = r.conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    // Mux must NOT call `input_take` on reconnect; it drops the token and
    // emits `EVENT role attach`, leaving the terminal completely untouched.
    let _ = c.expect_link(h, "live");
    let role_att = c.expect_role(h, "attach");
    assert_eq!(role_att["role"], "attach", "{role_att}");
    assert_eq!(
        take_calls.load(Ordering::SeqCst),
        0,
        "mux must not call input_take on reconnect when InputOpened.lease_recall is false"
    );
    assert_eq!(term_dims(ns, "t1"), (init_cols, init_rows, 0));

    // Explicit `take { transient: true, lease, recall: true }` against a host
    // lacking `lease_recall` answers `unsupported` without calling `input_take`.
    let req_ex = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true, "lease": tok, "recall": true
    }));
    let rep_ex = c.expect_reply(req_ex);
    assert_eq!(rep_ex["ok"], false, "{rep_ex}");
    assert_eq!(rep_ex["error"]["code"], "unsupported", "{rep_ex}");
    assert_eq!(
        take_calls.load(Ordering::SeqCst),
        0,
        "explicit recall: true must not reach a host lacking lease_recall"
    );
    assert_eq!(term_dims(ns, "t1"), (init_cols, init_rows, 0));

    drop(c);
    drop(sf);
    assert!(mux.stop().success());
    drop(alive_a2);
    drop(rpc_a2);
    inner2.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Opens a direct `g3d-termd` peer connection subscribed as `attach` (`mode: None`)
/// to `id` in `ns`, returning `(client, handle, conn_id)`.
fn dial_foreign_peer(ns: &str, id: &str) -> (g3d::Client, u32, u64) {
    let mut peer = dial_termd(ns);
    let conn_id = peer.welcome.conn.expect("t138 termd WELCOME.conn");
    let sub: g3d_wire::SubscribeReply = peer
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: id.into(),
            mode: g3d_wire::Mode::None,
            role: g3d_wire::Role::Attach,
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            flow: Some(g3d_wire::Flow::Lossy),
            history_rows: Some(0),
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    (peer, sub.handle, conn_id)
}

/// Drains frames on `handle` until an `EVENT size` with `(want_cols, want_rows)`
/// arrives, returning all `(ev, Value)` JSON events observed on `handle` up to
/// and including that `EVENT size`.
fn collect_events_until_size(
    c: &mut MuxClient,
    handle: u32,
    want_cols: u16,
    want_rows: u16,
) -> Vec<Value> {
    let mut events = Vec::new();
    let mut skipped = Vec::new();
    let deadline = Instant::now() + TEST_WAIT;
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for EVENT size {want_cols}x{want_rows} on handle {handle}; saw {events:?}"
        );
        let f = c.next_frame();
        if f.stream != handle {
            skipped.push(f);
            continue;
        }
        if f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            let matched = v["ev"] == "size"
                && v["cols"].as_u64() == Some(u64::from(want_cols))
                && v["rows"].as_u64() == Some(u64::from(want_rows));
            events.push(v);
            if matched {
                skipped.extend(std::mem::take(&mut c.buffered));
                c.buffered = skipped;
                return events;
            }
        }
    }
}

/// End-to-end idle role push on both a remote host (`viewer` -> `host-a`) and a
/// local host (`host-a` -> `host-a`):
/// - Idle durable owner displaced by foreign transient peer immediately receives
///   `[EVENT role attach, EVENT owner, EVENT size]` with zero client activity.
/// - Foreign peer leaving immediately pushes `[EVENT role own, EVENT owner, EVENT size]`.
/// - Subsequent `INPUT`, `take`, and `release` emit zero duplicate `EVENT role`.
/// - A concurrent `watch` handle receives `EVENT owner`/`EVENT size` and zero `EVENT role`.
#[test]
fn mux_pushes_role_changes_while_idle_remote_and_local() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrp-agents");
    let ns = "mrp-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();
    let (init_cols, init_rows, _) = term_dims(ns, "t1");

    // Exercise BOTH remote (`viewer` -> `host-a`) and local (`host-a` -> `host-a`)
    // through the exact same mux path.
    let cfg_remote = write_viewer_config(r.dir_v.path(), "viewer", "mrp-agents");
    let sock_remote = r.dir_v.path().join("mrp-remote.sock");
    let cfg_local = write_viewer_config(r._dir_a.path(), "host-a", "mrp-agents");
    let sock_local = r._dir_a.path().join("mrp-local.sock");

    for (label, cfg, sock) in [
        ("remote", &cfg_remote, &sock_remote),
        ("local", &cfg_local, &sock_local),
    ] {
        let mut mux = MuxChild::spawn(cfg, sock);
        let mut c = MuxClient::connect(sock);
        c.hello();

        let (h, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
        let (hw, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "watch");

        // Take durable ownership at 95x25, then stay completely idle.
        let req = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": false, "transient": false
        }));
        let rep = c.expect_reply(req);
        assert_eq!(rep["ok"], true, "{label}: {rep}");
        assert_eq!(rep["role"], "own", "{label}: {rep}");
        let take_evs = collect_events_until_size(&mut c, h, 95, 25);
        assert!(
            take_evs.iter().all(|v| v["ev"] != "role"),
            "{label}: own take must not emit duplicate EVENT role: {take_evs:?}"
        );

        // Foreign peer directly on termd takes transient ownership (100x30).
        let (mut peer, ph, peer_conn) = dial_foreign_peer(ns, "t1");
        let _: g3d_wire::TakeReply = peer
            .request(g3d_wire::Op::Take(g3d_wire::Take {
                handle: ph,
                cols: Some(100),
                rows: Some(30),
                if_vacant: Some(false),
                transient: Some(true),
                lease: None,
                recall: Some(false),
            }))
            .unwrap();

        // Idle wall must immediately receive `EVENT role attach` strictly BEFORE
        // `EVENT owner` (peer_conn) and `EVENT size` (100x30).
        let displaced = collect_events_until_size(&mut c, h, 100, 30);
        let role_idx = displaced
            .iter()
            .position(|v| v["ev"] == "role" && v["role"] == "attach")
            .unwrap_or_else(|| panic!("{label}: missing pushed EVENT role attach: {displaced:?}"));
        let owner_idx = displaced
            .iter()
            .position(|v| v["ev"] == "owner" && v["owner"]["conn"].as_u64() == Some(peer_conn))
            .unwrap_or_else(|| panic!("{label}: missing EVENT owner(peer): {displaced:?}"));
        assert!(
            role_idx < owner_idx,
            "{label}: EVENT role attach must precede EVENT owner: {displaced:?}"
        );

        // Foreign peer drops -> termd reinstates our durable input session (95x25).
        drop(peer);
        let reinstated = collect_events_until_size(&mut c, h, 95, 25);
        let role_own_idx = reinstated
            .iter()
            .position(|v| v["ev"] == "role" && v["role"] == "own")
            .unwrap_or_else(|| panic!("{label}: missing pushed EVENT role own: {reinstated:?}"));
        let owner_back_idx = reinstated
            .iter()
            .position(|v| {
                v["ev"] == "owner"
                    && v["owner"].is_object()
                    && v["owner"]["conn"].as_u64() != Some(peer_conn)
            })
            .unwrap_or_else(|| panic!("{label}: missing EVENT owner(us): {reinstated:?}"));
        assert!(
            role_own_idx < owner_back_idx,
            "{label}: EVENT role own must precede EVENT owner: {reinstated:?}"
        );

        // Sending input now must NOT emit any duplicate `EVENT role`.
        c.buffered.retain(|f| f.stream != h);
        c.send(ty::INPUT, h, b"printf 'idle-%s\\n' ok\r");
        c.expect_output_contains(h, "idle-ok");
        for f in &c.buffered {
            if f.stream == h
                && f.ty == ty::EVENT
                && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            {
                assert_ne!(
                    v["ev"], "role",
                    "{label}: send after idle reinstatement emitted duplicate EVENT role: {v}"
                );
            }
        }

        // Release explicitly -> `REPLY { ok: true, role: "attach" }`, no duplicate `EVENT role`.
        c.buffered.retain(|f| f.stream != h);
        let req_rel = c.send_req(json!({
            "op": "release", "handle": h,
            "restore": {"cols": init_cols, "rows": init_rows}
        }));
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], true, "{label}: {rep_rel}");
        assert_eq!(rep_rel["role"], "attach", "{label}: {rep_rel}");
        let rel_evs = collect_events_until_size(&mut c, h, init_cols, init_rows);
        assert!(
            rel_evs.iter().all(|v| v["ev"] != "role"),
            "{label}: own release must not emit duplicate EVENT role: {rel_evs:?}"
        );

        // Verify the concurrent `watch` handle saw zero `EVENT role` frames across all transitions.
        for f in &c.buffered {
            if f.stream == hw
                && f.ty == ty::EVENT
                && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            {
                assert_ne!(
                    v["ev"], "role",
                    "{label}: watch handle must never receive EVENT role: {v}"
                );
            }
        }

        drop(c);
        assert!(mux.stop().success());
    }

    r.rpc_a = None;
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Across a live `Op::Upgrade` on `g3d-termd` (where `next_conn` restarts at 1
/// and conn ids are reused), a silent `input.rs::resubscribe()` via `INPUT` on
/// gen+1 must update `(generation, conn)` so subsequent idle foreign takes and
/// releases on gen+1 push `EVENT role` cleanly with no spurious events.
#[test]
fn mux_post_upgrade_reused_conn_and_idle_push_on_new_gen() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mup2-agents");
    let ns = "mup2-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t1", &HashMap::new()).unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mup2-agents");
    let sock = r.dir_v.path().join("mup2.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, live1) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let gen1 = live1["generation"].as_u64().unwrap();
    assert!(gen1 >= 1);

    // Take transient ownership on gen1.
    let req = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    assert_eq!(c.expect_reply(req)["ok"], true);

    // Live upgrade: gen1 -> gen2 (`next_conn` restarts at 1).
    let mut up = dial_termd(ns);
    let _: Value = up
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(up);

    // Wait for gen2 `EVENT link live` + `REPAINT`.
    let mut gen2 = 0u64;
    let deadline = Instant::now() + TEST_WAIT;
    loop {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for gen2 repaint"
        );
        let f = c.next_frame();
        if f.stream != h {
            continue;
        }
        if f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            && v["ev"] == "link"
            && v["state"] == "live"
            && v["generation"].as_u64().unwrap_or(0) > gen1
        {
            gen2 = v["generation"].as_u64().unwrap();
        } else if f.ty == ty::REPAINT && gen2 > gen1 {
            break;
        }
    }

    // Send INPUT on gen2 to trigger silent `input.rs::resubscribe()` on gen2.
    c.buffered.clear();
    c.send(ty::INPUT, h, b"printf 'gen2-%s\\n' ok\r");
    c.expect_output_contains(h, "gen2-ok");
    for f in &c.buffered {
        if f.stream == h
            && f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert_ne!(
                v["ev"], "role",
                "silent resubscribe on gen2 must not emit spurious EVENT role: {v}"
            );
        }
    }

    // Take durable ownership on gen2 (96x26), then go completely idle.
    let req2 = c.send_req(json!({
        "op": "take", "handle": h, "cols": 96, "rows": 26,
        "if_vacant": false, "transient": false
    }));
    let rep2 = c.expect_reply(req2);
    assert_eq!(rep2["ok"], true, "{rep2}");
    assert_eq!(rep2["generation"].as_u64(), Some(gen2), "{rep2}");
    let _ = collect_events_until_size(&mut c, h, 96, 26);

    // Foreign peer takes transient (102x31) and drops on gen2 -> idle wall gets
    // `EVENT role attach` and then `EVENT role own`!
    let (mut peer, ph, _) = dial_foreign_peer(ns, "t1");
    let _: g3d_wire::TakeReply = peer
        .request(g3d_wire::Op::Take(g3d_wire::Take {
            handle: ph,
            cols: Some(102),
            rows: Some(31),
            if_vacant: Some(false),
            transient: Some(true),
            lease: None,
            recall: Some(false),
        }))
        .unwrap();
    let displaced = collect_events_until_size(&mut c, h, 102, 31);
    assert!(
        displaced
            .iter()
            .any(|v| v["ev"] == "role" && v["role"] == "attach"),
        "idle push on gen2 after upgrade must emit EVENT role attach: {displaced:?}"
    );

    drop(peer);
    let reinstated = collect_events_until_size(&mut c, h, 96, 26);
    assert!(
        reinstated
            .iter()
            .any(|v| v["ev"] == "role" && v["role"] == "own"),
        "idle reinstatement on gen2 after upgrade must emit EVENT role own: {reinstated:?}"
    );

    drop(c);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Terminal recreation in the SAME brain generation: `owner_seq` is per
/// terminal instance and starts back at `1`. Exiting a terminal after several
/// role transitions (`owner_seq >= 4`) and creating a new terminal with the
/// same id in the same namespace & generation must accept `owner_seq = 1` on
/// the new subscription and push idle role changes cleanly.
#[test]
fn mux_recreated_terminal_same_gen_restarts_owner_seq_at_1() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrec-agents");
    let ns = "mrec-wall";
    let t = testing::new_test_client(ns);
    t.create_session("t-rec", &HashMap::new()).unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrec-agents");
    let sock = r.dir_v.path().join("mrec.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    // First terminal instance: advance owner_seq past 1 via take + release + take.
    let (h1, _, live1) = c.subscribe_live(&format!("host-a/{ns}/t-rec"), "attach");
    let gen1 = live1["generation"].as_u64().unwrap();
    for _ in 0..2 {
        let req_tk = c.send_req(json!({
            "op": "take", "handle": h1, "cols": 92, "rows": 26,
            "if_vacant": false, "transient": false
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);
        let req_rel = c.send_req(json!({"op": "release", "handle": h1}));
        assert_eq!(c.expect_reply(req_rel)["ok"], true);
    }

    // Kill the terminal and wait for `EVENT link ended`, then unsubscribe.
    t.kill_session("t-rec").unwrap();
    let _ = c.expect_link(h1, "ended");
    let req_u = c.send_req(json!({"op": "unsubscribe", "handle": h1}));
    assert_eq!(c.expect_reply(req_u)["ok"], true);

    // Recreate `t-rec` in the SAME namespace and SAME brain generation (owner_seq starts at 1!).
    t.create_session("t-rec", &HashMap::new()).unwrap();
    let (h2, _, live2) = c.subscribe_live(&format!("host-a/{ns}/t-rec"), "attach");
    assert_eq!(
        live2["generation"].as_u64(),
        Some(gen1),
        "recreated terminal should be in the same generation"
    );

    let req_tk2 = c.send_req(json!({
        "op": "take", "handle": h2, "cols": 94, "rows": 25,
        "if_vacant": false, "transient": false
    }));
    assert_eq!(c.expect_reply(req_tk2)["ok"], true);
    let _ = collect_events_until_size(&mut c, h2, 94, 25);

    // Foreign peer takes and drops on the recreated terminal -> idle role push works!
    let (mut peer, ph, _) = dial_foreign_peer(ns, "t-rec");
    let _: g3d_wire::TakeReply = peer
        .request(g3d_wire::Op::Take(g3d_wire::Take {
            handle: ph,
            cols: Some(100),
            rows: Some(30),
            if_vacant: Some(false),
            transient: Some(true),
            lease: None,
            recall: Some(false),
        }))
        .unwrap();
    let displaced = collect_events_until_size(&mut c, h2, 100, 30);
    assert!(
        displaced
            .iter()
            .any(|v| v["ev"] == "role" && v["role"] == "attach"),
        "recreated terminal must push EVENT role attach: {displaced:?}"
    );
    drop(peer);
    let reinstated = collect_events_until_size(&mut c, h2, 94, 25);
    assert!(
        reinstated
            .iter()
            .any(|v| v["ev"] == "role" && v["role"] == "own"),
        "recreated terminal must push EVENT role own: {reinstated:?}"
    );

    drop(c);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.alive_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// Review item 9: terminal recreation in the SAME generation through
/// `HandleActor::try_reopen` on the SAME mux handle (`prev_remote_handle !=
/// opened.handle`, `screen_mux.rs:5094-5105`). After reaching `owner_seq = 5`
/// on remote handle 1, the host flaps and the terminal is recreated as remote
/// handle 2 in the same instance and generation with `owner_seq` restarting at
/// `1`: `try_reopen` must clear the old lease (no recall), demote to `attach`,
/// reset the `(generation, owner_seq)` mark, and derive idle role changes at
/// `owner_seq = 2, 3, 4` cleanly.
#[test]
fn mux_recreated_terminal_same_gen_through_try_reopen_resets_owner_seq() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let dir_a = short_tempdir("mrr-a-");
    let dir_v = short_tempdir("mrr-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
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
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();

    struct RecreateState {
        phase: u32,
        active_stream: String,
        closed: bool,
        queue: std::collections::VecDeque<(u64, Vec<u8>)>,
        saw_recall: bool,
    }

    struct RecreateReopenHandler {
        state: (Mutex<RecreateState>, std::sync::Condvar),
    }

    impl RecreateReopenHandler {
        fn push(&self, generation: u64, frames: Vec<u8>) {
            let (lock, cv) = &self.state;
            lock.lock().unwrap().queue.push_back((generation, frames));
            cv.notify_all();
        }
    }

    impl agent_bus::Handler for RecreateReopenHandler {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            let (lock, cv) = &self.state;
            let mut st = lock.lock().unwrap();
            let (stream, handle) = if st.phase == 1 {
                ("s-1".to_string(), 1u32)
            } else {
                ("s-2".to_string(), 2u32)
            };
            st.active_stream = stream.clone();
            cv.notify_all();
            Ok(agent_bus::ScreenOpened {
                stream,
                handle,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-same".into(),
                generation: 2,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            let (lock, cv) = &self.state;
            let mut st = lock.lock().unwrap();
            loop {
                if ctx.is_done() {
                    anyhow::bail!("canceled");
                }
                if st.active_stream != req.stream {
                    anyhow::bail!("stream superseded");
                }
                if let Some((generation, frames)) = st.queue.pop_front() {
                    return Ok(agent_bus::ScreenFrames {
                        frames,
                        seq: 2,
                        lagged: false,
                        closed: false,
                        generation,
                    });
                }
                if st.closed {
                    return Ok(agent_bus::ScreenFrames {
                        frames: Vec::new(),
                        seq: 2,
                        lagged: false,
                        closed: false,
                        generation: 2,
                    });
                }
                // Event-driven wait: woken by `push`, `screen_open` (new active_stream),
                // `screen_close`, or teardown `CloseGuard`.
                st = cv.wait(st).unwrap();
            }
        }
        fn screen_close(
            &self,
            _: &agent_bus::Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            let (lock, cv) = &self.state;
            let mut st = lock.lock().unwrap();
            if st.active_stream == req.stream {
                st.active_stream.clear();
            }
            cv.notify_all();
            Ok(())
        }
        fn input_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            let phase = self.state.0.lock().unwrap().phase;
            let (session, handle, conn) = if phase == 1 {
                ("in-1".to_string(), 1u32, 10u64)
            } else {
                ("in-2".to_string(), 2u32, 20u64)
            };
            Ok(agent_bus::InputOpened {
                session,
                handle,
                cols: 80,
                rows: 24,
                instance: "inst-same".into(),
                generation: 2,
                watched: true,
                lease_recall: true,
                conn,
                owner_seq: 1,
            })
        }
        fn input_take(
            &self,
            _: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let mut st = self.state.0.lock().unwrap();
            if req.recall {
                st.saw_recall = true;
            }
            if st.phase == 1 {
                // Phase 1: remote handle 1 reaches high mark (gen=2, owner_seq=5).
                Ok(agent_bus::InputSize {
                    cols: 95,
                    rows: 25,
                    transient: Some(true),
                    generation: 2,
                    lease: "tok-old-handle".into(),
                    owned: None,
                    conn: 10,
                    owner_seq: 5,
                })
            } else {
                // Phase 2: recreated remote handle 2 in the SAME gen=2 with
                // owner_seq restarted at 1 -> this take lands at seq=2 (< 5!).
                Ok(agent_bus::InputSize {
                    cols: 96,
                    rows: 26,
                    transient: Some(false),
                    generation: 2,
                    lease: String::new(),
                    owned: None,
                    conn: 20,
                    owner_seq: 2,
                })
            }
        }
        fn input_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    let handler = Arc::new(RecreateReopenHandler {
        state: (
            Mutex::new(RecreateState {
                phase: 1,
                active_stream: String::new(),
                closed: false,
                queue: std::collections::VecDeque::new(),
                saw_recall: false,
            }),
            std::sync::Condvar::new(),
        ),
    });
    let mut alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    let rpc = serve_rpc(&conn_a, "host-a", Arc::clone(&handler) as _, ALL_OPS).unwrap();
    struct CloseRecreateHandler(Arc<RecreateReopenHandler>);
    impl Drop for CloseRecreateHandler {
        fn drop(&mut self) {
            let (lock, cv) = &self.0.state;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
    }
    let _close_guard = CloseRecreateHandler(Arc::clone(&handler));
    conn_a.flush().unwrap();
    let alive = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);

    handler.push(
        2,
        frame::encode_repaint(
            1,
            frame::RepaintHead {
                seq: 1,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        ),
    );

    let cfg = write_viewer_config(dir_v.path(), "viewer", "mrr-agents");
    let sock = dir_v.path().join("mrr.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    // Phase 1: subscribe handle `h`, take transient lease at (gen=2, owner_seq=5).
    let (h, _, live1) = c.subscribe_live("host-a/rs-wall/t-rec", "attach");
    assert_eq!(live1["generation"].as_u64(), Some(2));
    let req_tk1 = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    assert_eq!(c.expect_reply(req_tk1)["ok"], true);

    // Host drops -> SAME mux handle `h` goes `reconnecting`.
    drop(alive);
    wait_alive(&mut alive_sub, &subject_alive("host-a"), true);
    let _ = c.expect_link(h, "reconnecting");

    // Flip to Phase 2: terminal recreated as remote handle 2 in the SAME
    // namespace instance and SAME generation 2 with `owner_seq` back at 1!
    handler.state.0.lock().unwrap().phase = 2;
    let alive2 = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);

    // `try_reopen` on the SAME mux handle `h` must reset the mark, skip recalling
    // the exited terminal's lease, and emit `link live` -> `EVENT role attach` -> `REPAINT`.
    let live2 = c.expect_link(h, "live");
    assert_eq!(live2["generation"].as_u64(), Some(2));
    let role_att = c.expect_role(h, "attach");
    assert!(role_att.get("reason").is_none(), "{role_att}");
    handler.push(
        2,
        frame::encode_repaint(
            2,
            frame::RepaintHead {
                seq: 1,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        ),
    );
    c.expect_repaint(h);
    assert!(
        !handler.state.0.lock().unwrap().saw_recall,
        "recreated terminal with changed remote handle must not recall old terminal's lease"
    );

    // Take durable ownership on the recreated terminal at (gen=2, owner_seq=2 < 5!).
    let req_tk2 = c.send_req(json!({
        "op": "take", "handle": h, "cols": 96, "rows": 26,
        "if_vacant": true, "transient": false
    }));
    assert_eq!(c.expect_reply(req_tk2)["ok"], true);

    // Foreign takeover at (gen=2, owner_seq=3 < 5!) on remote handle 2 -> idle `EVENT role attach`.
    let mut disp = frame::encode_json(
        ty::EVENT,
        2,
        &json!({"ev": "owner", "owner": {"conn": 33, "client": "foreign", "transient": true}, "owner_seq": 3}),
    );
    disp.extend_from_slice(&frame::encode_output(2, 2, b"DISP"));
    handler.push(2, disp);
    let _ = c.expect_role(h, "attach");
    c.expect_output_contains(h, "DISP");

    // Durable reinstatement at (gen=2, owner_seq=4 < 5!) on remote handle 2 -> idle `EVENT role own`.
    let mut rein = frame::encode_json(
        ty::EVENT,
        2,
        &json!({"ev": "owner", "owner": {"conn": 20, "client": "us", "transient": false}, "owner_seq": 4}),
    );
    rein.extend_from_slice(&frame::encode_output(2, 3, b"REIN"));
    handler.push(2, rein);
    let _ = c.expect_role(h, "own");
    c.expect_output_contains(h, "REIN");

    {
        let (lock, cv) = &handler.state;
        lock.lock().unwrap().closed = true;
        cv.notify_all();
    }
    drop(c);
    assert!(mux.stop().success());
    drop(alive2);
    drop(rpc);
    conn_v.close();
    conn_a.close();
    drop(daemon_v);
    drop(daemon_a);
}

/// Upgrade ordering check end-to-end through `MuxChild`:
/// across a live upgrade, a mux holding `(G=1, n=5)` MUST accept the new
/// brain's `(G+1=2, 1)` (demoting the owner) and MUST reject a late `(G=1, n=4)`
/// `InputSent` reply without reverting the client back to `own`.
#[test]
fn mux_upgrade_accepts_next_gen_seq_1_and_rejects_late_old_gen() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let dir_a = short_tempdir("mug-a-");
    let dir_v = short_tempdir("mug-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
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
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();

    let (send_tx, send_rx) = std::sync::mpsc::channel::<(u64, Vec<u8>)>();
    let send_rx = Mutex::new(send_rx);

    struct UpgradeOrderHandler {
        send_rx: Mutex<std::sync::mpsc::Receiver<(u64, Vec<u8>)>>,
        take_calls: std::sync::atomic::AtomicUsize,
        send_calls: std::sync::atomic::AtomicUsize,
    }

    impl agent_bus::Handler for UpgradeOrderHandler {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            Ok(agent_bus::ScreenOpened {
                stream: "s-1".into(),
                handle: 1,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-upg".into(),
                generation: 1,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            loop {
                if ctx.is_done() {
                    anyhow::bail!("canceled");
                }
                match self
                    .send_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(50))
                {
                    Ok((generation, frames)) => {
                        return Ok(agent_bus::ScreenFrames {
                            frames,
                            seq: 2,
                            lagged: false,
                            closed: false,
                            generation,
                        });
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        return Ok(agent_bus::ScreenFrames {
                            frames: Vec::new(),
                            seq: 2,
                            lagged: false,
                            closed: true,
                            generation: 2,
                        });
                    }
                }
            }
        }
        fn screen_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn input_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            Ok(agent_bus::InputOpened {
                session: "in-1".into(),
                handle: 1,
                cols: 80,
                rows: 24,
                instance: "inst-upg".into(),
                generation: 1,
                watched: true,
                lease_recall: true,
                conn: 7,
                owner_seq: 1,
            })
        }
        fn input_take(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let n = self
                .take_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            if n == 1 {
                // Gen 1 take lands at (G=1, n=5) on conn 7.
                Ok(agent_bus::InputSize {
                    cols: 95,
                    rows: 25,
                    transient: Some(true),
                    generation: 1,
                    lease: "tok-g1".into(),
                    owned: None,
                    conn: 7,
                    owner_seq: 5,
                })
            } else {
                // Gen 2 take lands at (G=2, seq=3) on conn 9 — strictly below
                // gen 1's mark `n=5`, so any tracker that failed to reset
                // `owner_seq` on gen 2 would reject this take and seq 4 below.
                Ok(agent_bus::InputSize {
                    cols: 96,
                    rows: 26,
                    transient: Some(false),
                    generation: 2,
                    lease: String::new(),
                    owned: None,
                    conn: 9,
                    owner_seq: 3,
                })
            }
        }
        fn input_send(
            &self,
            _: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            let n = self
                .send_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            if n == 1 {
                // Late pre-upgrade reply from (G=1, n-1=4) claiming `owner: Some(true)`,
                // arriving after gen 2 has moved above both `generation` (2 > 1) and
                // `owner_seq` (6 > 4).
                Ok(agent_bus::InputSent {
                    written: vec![req.items.len() as u64],
                    owner: Some(true),
                    generation: 1,
                    conn: 7,
                    owner_seq: 4,
                    ..Default::default()
                })
            } else {
                // Late same-generation gen-2 reply from (G=2, seq=3 < 6) claiming
                // `owner: Some(true)` — rejected by `owner_seq` alone!
                Ok(agent_bus::InputSent {
                    written: vec![req.items.len() as u64],
                    owner: Some(true),
                    generation: 2,
                    conn: 9,
                    owner_seq: 3,
                    ..Default::default()
                })
            }
        }
        fn input_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    let handler = Arc::new(UpgradeOrderHandler {
        send_rx,
        take_calls: std::sync::atomic::AtomicUsize::new(0),
        send_calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    let rpc = serve_rpc(&conn_a, "host-a", handler, ALL_OPS).unwrap();
    conn_a.flush().unwrap();
    let alive = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);

    // Queue initial gen=1 REPAINT so subscribe completes.
    let rp1 = frame::encode_repaint(
        1,
        frame::RepaintHead {
            seq: 1,
            cols: 80,
            rows: 24,
            flags: 0,
        },
        b"\x1b[H",
    );
    send_tx.send((1, rp1)).unwrap();

    let cfg = write_viewer_config(dir_v.path(), "viewer", "mug-agents");
    let sock = dir_v.path().join("mug.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live("host-a/rs-wall/t1", "attach");
    // Take transient ownership -> mux holds (G=1, n=5).
    let req_tk = c.send_req(json!({
        "op": "take", "handle": h, "cols": 95, "rows": 25,
        "if_vacant": true, "transient": true
    }));
    assert_eq!(c.expect_reply(req_tk)["ok"], true);

    // Push live upgrade: gen=2 with EVENT owner (G+1=2, owner_seq=1) + REPAINT.
    let mut g2_frames = frame::encode_json(
        ty::EVENT,
        1,
        &json!({"ev": "owner", "owner": null, "owner_seq": 1}),
    );
    g2_frames.extend_from_slice(&frame::encode_repaint(
        1,
        frame::RepaintHead {
            seq: 2,
            cols: 80,
            rows: 24,
            flags: 0,
        },
        b"\x1b[H",
    ));
    send_tx.send((2, g2_frames)).unwrap();

    // Mux must accept (G+1=2, 1): link live (gen=2) -> EVENT role attach (upgrade) -> REPAINT.
    let live2 = c.expect_link(h, "live");
    assert_eq!(live2["generation"].as_u64(), Some(2), "{live2}");
    let role_att = c.expect_role(h, "attach");
    assert_eq!(role_att["reason"], "upgrade", "{role_att}");
    c.expect_repaint(h);

    // Reused gen-1 conn 7 delivered AFTER upgrade and BEFORE gen-2 take, at
    // (2, 2) strictly above gen 2's mark (1): a tracker that failed to clear
    // or generation-tag `input_conn = 7` on upgrade would match conn 7 and
    // emit a bogus `EVENT role own` here!
    c.buffered.clear();
    let mut reused_pre_take = frame::encode_json(
        ty::EVENT,
        1,
        &json!({"ev": "owner", "owner": {"conn": 7, "client": "reused", "transient": false}, "owner_seq": 2}),
    );
    reused_pre_take.extend_from_slice(&frame::encode_output(1, 3, b"REUSED_PRE"));
    send_tx.send((2, reused_pre_take)).unwrap();
    c.expect_output_contains(h, "REUSED_PRE");
    for f in &c.buffered {
        if f.stream == h
            && f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert_ne!(
                v["ev"], "role",
                "reused gen-1 conn 7 at (2, 2) before gen-2 take must not emit EVENT role own: {v}"
            );
        }
    }

    // Gen 2 take at (2, 3) on new conn 9 (seq 3 < gen 1's n=5): must be accepted
    // WITHOUT a bogus follow-up `EVENT role attach`! Flush with an OUTPUT sentinel
    // before delivering foreign `EVENT owner` at (2, 4) so a bogus attach from
    // `finish_take` can never masquerade as the foreign-takeover attach below.
    c.buffered.clear();
    let req_tk2 = c.send_req(json!({
        "op": "take", "handle": h, "cols": 96, "rows": 26,
        "if_vacant": true, "transient": false
    }));
    let rep_tk2 = c.expect_reply(req_tk2);
    assert_eq!(rep_tk2["ok"], true, "{rep_tk2}");
    assert_eq!(rep_tk2["role"], "own", "{rep_tk2}");
    send_tx
        .send((2, frame::encode_output(1, 4, b"TAKEN")))
        .unwrap();
    c.expect_output_contains(h, "TAKEN");
    for f in &c.buffered {
        if f.stream == h
            && f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert_ne!(
                v["ev"], "role",
                "gen-2 take at (2, 3) must not emit bogus follow-up EVENT role: {v}"
            );
        }
    }

    // Now foreign `EVENT owner` at (2, 4) (also < gen 1's n=5!) MUST push
    // `EVENT role attach` while idle!
    c.buffered.clear();
    let mut disp_g2 = frame::encode_json(
        ty::EVENT,
        1,
        &json!({"ev": "owner", "owner": {"conn": 12, "client": "foreign", "transient": false}, "owner_seq": 4}),
    );
    disp_g2.extend_from_slice(&frame::encode_output(1, 5, b"G2_DISP"));
    send_tx.send((2, disp_g2)).unwrap();
    let role_g2_att = c.expect_role(h, "attach");
    assert!(role_g2_att.get("reason").is_none(), "{role_g2_att}");
    c.expect_output_contains(h, "G2_DISP");

    // Advance gen 2 past gen 1's mark `n=5` via (2, 6), then deliver:
    // (1) a late old-generation reply at (G=1, n-1=4) while gen 2 is at seq=6 > 4;
    // (2) a late same-generation reply at (G=2, seq=3 < 6);
    // both claiming `owner: Some(true)` — mux MUST reject both by gen and seq
    // and emit ZERO `EVENT role` frames!
    c.buffered.clear();
    let mut mark6 = frame::encode_json(
        ty::EVENT,
        1,
        &json!({"ev": "owner", "owner": {"conn": 12, "client": "foreign", "transient": false}, "owner_seq": 6}),
    );
    mark6.extend_from_slice(&frame::encode_output(1, 6, b"MARK6"));
    send_tx.send((2, mark6)).unwrap();
    c.expect_output_contains(h, "MARK6");

    let req_k1 = c.send_req(json!({
        "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a", "mods": []
    }));
    let rep_k1 = c.expect_reply(req_k1);
    assert_eq!(rep_k1["ok"], true, "{rep_k1}");

    let req_k2 = c.send_req(json!({
        "op": "key", "handle": h, "code": "KeyB", "key": "b", "text": "b", "mods": []
    }));
    let rep_k2 = c.expect_reply(req_k2);
    assert_eq!(rep_k2["ok"], true, "{rep_k2}");

    send_tx
        .send((2, frame::encode_output(1, 7, b"DONE")))
        .unwrap();
    c.expect_output_contains(h, "DONE");

    for f in &c.buffered {
        if f.stream == h
            && f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            assert_ne!(
                v["ev"], "role",
                "late (G=1, n=4) or stale (2, 3) must not emit EVENT role: {v}"
            );
        }
    }

    drop(send_tx);
    drop(c);
    assert!(mux.stop().success());
    drop(alive);
    drop(rpc);
    conn_v.close();
    conn_a.close();
    drop(daemon_v);
    drop(daemon_a);
}

/// Backward compatibility: a serving host omitting `conn` and `owner_seq`
/// (pre-t138 host or 1.8 termd) forwards `EVENT owner` untouched without bogus
/// derived `EVENT role` frames, and still falls back to `InputSent.owner`.
#[test]
fn mux_fallback_legacy_host_omitting_conn_and_owner_seq() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let dir_a = short_tempdir("mleg-a-");
    let dir_v = short_tempdir("mleg-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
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
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();

    let (send_tx, send_rx) = std::sync::mpsc::channel::<Vec<u8>>();
    struct LegacyHostHandler {
        send_rx: Mutex<std::sync::mpsc::Receiver<Vec<u8>>>,
    }
    impl agent_bus::Handler for LegacyHostHandler {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            Ok(agent_bus::ScreenOpened {
                stream: "s-1".into(),
                handle: 1,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-leg".into(),
                generation: 1,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            loop {
                if ctx.is_done() {
                    anyhow::bail!("canceled");
                }
                match self
                    .send_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(50))
                {
                    Ok(frames) => {
                        return Ok(agent_bus::ScreenFrames {
                            frames,
                            seq: 2,
                            lagged: false,
                            closed: false,
                            generation: 1,
                        });
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        return Ok(agent_bus::ScreenFrames {
                            frames: Vec::new(),
                            seq: 2,
                            lagged: false,
                            closed: true,
                            generation: 1,
                        });
                    }
                }
            }
        }
        fn screen_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn input_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            // conn=0, owner_seq=0 (pre-t138 host).
            Ok(agent_bus::InputOpened {
                session: "in-1".into(),
                handle: 1,
                cols: 80,
                rows: 24,
                instance: "inst-leg".into(),
                generation: 1,
                watched: true,
                lease_recall: false,
                conn: 0,
                owner_seq: 0,
            })
        }
        fn input_take(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            Ok(agent_bus::InputSize {
                cols: 95,
                rows: 25,
                transient: Some(false),
                generation: 1,
                conn: 0,
                owner_seq: 0,
                ..Default::default()
            })
        }
        fn input_send(
            &self,
            _: &agent_bus::Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            Ok(agent_bus::InputSent {
                written: vec![req.items.len() as u64],
                owner: Some(false),
                generation: 1,
                conn: 0,
                owner_seq: 0,
                ..Default::default()
            })
        }
        fn input_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    let handler = Arc::new(LegacyHostHandler {
        send_rx: Mutex::new(send_rx),
    });
    let mut alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    let rpc = serve_rpc(&conn_a, "host-a", handler, ALL_OPS).unwrap();
    conn_a.flush().unwrap();
    let alive = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);

    send_tx
        .send(frame::encode_repaint(
            1,
            frame::RepaintHead {
                seq: 1,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        ))
        .unwrap();

    let cfg = write_viewer_config(dir_v.path(), "viewer", "mleg-agents");
    let sock = dir_v.path().join("mleg.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live("host-a/rs-wall/t1", "attach");
    let req_tk = c.send_req(json!({"op": "take", "handle": h, "cols": 95, "rows": 25}));
    assert_eq!(c.expect_reply(req_tk)["ok"], true);

    // Emit legacy `EVENT owner` WITHOUT `owner_seq`, followed by an output sentinel.
    let mut leg_frames = frame::encode_json(
        ty::EVENT,
        1,
        &json!({"ev": "owner", "owner": {"conn": 99, "client": "peer", "transient": false}}),
    );
    leg_frames.extend_from_slice(&frame::encode_output(1, 2, b"SENTINEL"));
    send_tx.send(leg_frames).unwrap();
    c.expect_output_contains(h, "SENTINEL");

    // Must have forwarded `EVENT owner` and emitted ZERO derived `EVENT role`.
    let mut saw_owner = false;
    for f in &c.buffered {
        if f.stream == h
            && f.ty == ty::EVENT
            && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
        {
            if v["ev"] == "owner" {
                saw_owner = true;
            }
            assert_ne!(
                v["ev"], "role",
                "legacy EVENT owner without owner_seq must not emit derived EVENT role: {v}"
            );
        }
    }
    assert!(saw_owner, "legacy EVENT owner must still be forwarded");

    // InputSent fallback still emits `EVENT role attach` when `owner: Some(false)`.
    let req_k = c.send_req(json!({
        "op": "key", "handle": h, "code": "KeyX", "key": "x", "text": "x", "mods": []
    }));
    let role_att = c.expect_role(h, "attach");
    assert_eq!(role_att["role"], "attach", "{role_att}");
    assert_eq!(c.expect_reply(req_k)["ok"], true);

    drop(send_tx);
    drop(c);
    assert!(mux.stop().success());
    drop(alive);
    drop(rpc);
    conn_v.close();
    conn_a.close();
    drop(daemon_v);
    drop(daemon_a);
}

/// End-to-end per-handle `repaint` through `mux.sock`, plus refusals on
/// unsubscribed, malformed, ended, and reconnecting (non-live) handles.
#[test]
fn mux_repaint_end_to_end_and_non_live_refusal() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrp-agents");
    let ns = "mrp-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t1", &HashMap::new()).unwrap();
    wall_ops.create_session("t-exit", &HashMap::new()).unwrap();

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrp-agents");
    let sock = r.dir_v.path().join("mrp.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h_att, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let (h_watch, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "watch");

    // Produce known content and drain both handles past it so any subsequent
    // REPAINT containing the marker is guaranteed to come from `op: "repaint"`.
    wall_ops
        .send_keys("t1", "printf 'mrp-%s\\n' unique42")
        .unwrap();
    wall_ops.send_special_key("t1", "Enter").unwrap();
    c.expect_output_contains(h_att, "mrp-unique42");
    c.expect_output_contains(h_watch, "mrp-unique42");
    assert!(
        !c.buffered
            .iter()
            .any(|f| f.ty == ty::REPAINT && (f.stream == h_att || f.stream == h_watch)),
        "unexpected buffered REPAINT before requesting repaint"
    );

    // 1. Repaint on live `attach` handle with no other input -> REPLY ok, then
    //    a fresh REPAINT frame on `h_att` carrying the current screen content.
    let req_att = c.send_req(json!({"op": "repaint", "handle": h_att}));
    let rep_att = c.expect_reply(req_att);
    assert_eq!(rep_att["ok"], true, "repaint attach: {rep_att}");
    let f_att = c.expect_repaint(h_att);
    let (head_att, vt_att) = frame::parse_repaint(&f_att.payload).expect("valid repaint frame");
    assert!(head_att.cols > 0 && head_att.rows > 0, "{head_att:?}");
    assert!(
        String::from_utf8_lossy(vt_att).contains("mrp-unique42"),
        "repaint VT missing screen content: {:?}",
        String::from_utf8_lossy(vt_att)
    );
    assert!(
        !c.buffered
            .iter()
            .any(|f| f.ty == ty::REPAINT && f.stream == h_watch),
        "repaint on h_att must not emit REPAINT on h_watch"
    );

    // 2. Repaint on live `watch` handle (with optional history_rows: 0).
    let req_w = c.send_req(json!({"op": "repaint", "handle": h_watch, "history_rows": 0}));
    let rep_w = c.expect_reply(req_w);
    assert_eq!(rep_w["ok"], true, "repaint watch: {rep_w}");
    let f_w = c.expect_repaint(h_watch);
    let (_, vt_w) = frame::parse_repaint(&f_w.payload).expect("valid watch repaint frame");
    assert!(
        String::from_utf8_lossy(vt_w).contains("mrp-unique42"),
        "watch repaint VT missing screen content: {:?}",
        String::from_utf8_lossy(vt_w)
    );

    // 3. Unknown handle and malformed repaint requests are refused.
    let req_unsub = c.send_req(json!({"op": "repaint", "handle": 99999}));
    let rep_unsub = c.expect_reply(req_unsub);
    assert_eq!(rep_unsub["ok"], false, "{rep_unsub}");
    assert_eq!(rep_unsub["error"]["code"], "not_subscribed", "{rep_unsub}");

    let req_bad = c.send_req(json!({"op": "repaint"}));
    let rep_bad = c.expect_reply(req_bad);
    assert_eq!(rep_bad["ok"], false, "{rep_bad}");
    assert_eq!(rep_bad["error"]["code"], "bad_request", "{rep_bad}");

    // 4. Ended handle is non-live and refuses repaint with `unavailable`.
    let (h_exit, _, _) = c.subscribe_live(&format!("host-a/{ns}/t-exit"), "watch");
    wall_ops.send_keys("t-exit", "exit").unwrap();
    wall_ops.send_special_key("t-exit", "Enter").unwrap();
    let ended = c.expect_link(h_exit, "ended");
    assert_eq!(ended["state"], "ended", "{ended}");
    let req_ended = c.send_req(json!({"op": "repaint", "handle": h_exit}));
    let rep_ended = c.expect_reply(req_ended);
    assert_eq!(rep_ended["ok"], false, "{rep_ended}");
    assert_eq!(rep_ended["error"]["code"], "unavailable", "{rep_ended}");

    // 5. Reconnecting handle (host offline) and offline-subscribed handle both
    //    refuse repaint with `unavailable`.
    r.alive_a = None;
    let reconnecting = c.expect_link(h_att, "reconnecting");
    assert_eq!(reconnecting["reason"], "host_offline", "{reconnecting}");
    let req_down = c.send_req(json!({"op": "repaint", "handle": h_att}));
    let rep_down = c.expect_reply(req_down);
    assert_eq!(rep_down["ok"], false, "{rep_down}");
    assert_eq!(rep_down["error"]["code"], "unavailable", "{rep_down}");

    let req_sub_off = c.send_req(json!({
        "op": "subscribe",
        "id": format!("host-a/{ns}/t1"),
        "mode": "raw",
        "role": "watch",
        "flow": "lossy",
        "history_rows": 0,
    }));
    let rep_sub_off = c.expect_reply(req_sub_off);
    assert_eq!(rep_sub_off["ok"], true, "{rep_sub_off}");
    let h_off = rep_sub_off["handle"].as_u64().unwrap() as u32;
    let _ = c.expect_link(h_off, "reconnecting");
    let req_off = c.send_req(json!({"op": "repaint", "handle": h_off}));
    let rep_off = c.expect_reply(req_off);
    assert_eq!(rep_off["ok"], false, "{rep_off}");
    assert_eq!(rep_off["error"]["code"], "unavailable", "{rep_off}");

    drop(c);
    assert!(mux.stop().success());
    r.rpc_a = None;
    r.handler_a.stop();
    r.conn_v.close();
    r.conn_a.close();
}

/// An older serving host answers `screen` `repaint` as an unknown screen action
/// (or explicit `unsupported`). The mux maps both to `REPLY ok:false` with
/// `error.code == "unsupported"` so the wall can fall back to resubscribing,
/// while leaving the live handle intact.
#[test]
fn mux_repaint_old_host_maps_to_unsupported() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let dir_a = short_tempdir("mro-a-");
    let dir_v = short_tempdir("mro-v-");
    let bus_a = dir_a.path().join("bus");
    let bus_v = dir_v.path().join("bus");
    for d in [&bus_a, &bus_v] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let id_a = init_identity(&bus_a, "host-a").unwrap();
    let id_v = init_identity(&bus_v, "viewer").unwrap();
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
    trust_peer(&bus_v, id_a.public_bundle(&url_a)).unwrap();
    let daemon_v = start_daemon(DaemonConfig {
        dir: bus_v.clone(),
        host: "viewer".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();
    let conn_a = connect_local(&bus_a, "host-a").unwrap();
    let conn_v = connect_local(&bus_v, "viewer").unwrap();

    let (send_tx, send_rx) = std::sync::mpsc::channel::<Option<Vec<u8>>>();
    let repaint_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    struct OldHostRepaintHandler {
        send_tx: Mutex<std::sync::mpsc::Sender<Option<Vec<u8>>>>,
        send_rx: Mutex<std::sync::mpsc::Receiver<Option<Vec<u8>>>>,
        repaint_calls: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl agent_bus::Handler for OldHostRepaintHandler {
        fn list(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            Ok(agent_bus::ScreenOpened {
                stream: "s-old".into(),
                handle: 1,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-old".into(),
                generation: 1,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            match self.send_rx.lock().unwrap().recv() {
                Ok(Some(frames)) => Ok(agent_bus::ScreenFrames {
                    frames,
                    seq: 2,
                    lagged: false,
                    closed: false,
                    generation: 1,
                }),
                Ok(None) | Err(_) => Ok(agent_bus::ScreenFrames {
                    frames: Vec::new(),
                    seq: 2,
                    lagged: false,
                    closed: true,
                    generation: 1,
                }),
            }
        }
        fn screen_repaint(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            let n = self.repaint_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Exact error returned by an older serving host's check_screen_request.
                anyhow::bail!(
                    "unknown screen action \"repaint\" (want open, next, close, list, view)"
                );
            } else {
                anyhow::bail!("termd refused repaint: unsupported: repaint requires raw mode");
            }
        }
        fn screen_close(
            &self,
            _: &agent_bus::Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            let _ = self.send_tx.lock().unwrap().send(None);
            Ok(())
        }
    }

    let handler = Arc::new(OldHostRepaintHandler {
        send_tx: Mutex::new(send_tx.clone()),
        send_rx: Mutex::new(send_rx),
        repaint_calls: Arc::clone(&repaint_calls),
    });
    let mut alive_sub = conn_v.follow_alive(&subject_alive("*")).unwrap();
    conn_v.flush().unwrap();
    let rpc = serve_rpc(&conn_a, "host-a", handler, ALL_OPS).unwrap();
    conn_a.flush().unwrap();
    let alive = conn_a.declare_alive(&subject_alive("host-a")).unwrap();
    wait_alive(&mut alive_sub, &subject_alive("host-a"), false);

    send_tx
        .send(Some(frame::encode_repaint(
            1,
            frame::RepaintHead {
                seq: 1,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        )))
        .unwrap();

    let cfg = write_viewer_config(dir_v.path(), "viewer", "mro-agents");
    let sock = dir_v.path().join("mro.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live("host-a/rs-wall/t1", "watch");

    // 1. Pre-t141 serving host answering "unknown screen action" -> `unsupported`.
    let req1 = c.send_req(json!({"op": "repaint", "handle": h}));
    let rep1 = c.expect_reply(req1);
    assert_eq!(rep1["ok"], false, "{rep1}");
    assert_eq!(rep1["error"]["code"], "unsupported", "{rep1}");

    // 2. Host/termd answering explicit `unsupported` -> `unsupported`.
    let req2 = c.send_req(json!({"op": "repaint", "handle": h}));
    let rep2 = c.expect_reply(req2);
    assert_eq!(rep2["ok"], false, "{rep2}");
    assert_eq!(rep2["error"]["code"], "unsupported", "{rep2}");

    assert_eq!(repaint_calls.load(Ordering::SeqCst), 2);

    // Handle remains live after unsupported repaint refusal.
    send_tx
        .send(Some(frame::encode_output(1, 2, b"still-live")))
        .unwrap();
    c.expect_output_contains(h, "still-live");

    let _ = send_tx.send(None);
    drop(send_tx);
    drop(c);
    assert!(mux.stop().success());
    drop(alive);
    drop(rpc);
    conn_v.close();
    conn_a.close();
    drop(daemon_v);
    drop(daemon_a);
}

/// End-to-end test of live-handle control error codes, overload (`busy`), and
/// per-handle repaint coalescing through `mux.sock`:
/// - Transient and stream-error serving-host replies on `repaint` and `view`
///   while the handle stays live reply `failed` (with sanitized one-line
///   message) and emit NO `EVENT link` change (control ops never alter link
///   state).
/// - Overload (`busy: N screen requests already in flight`) replies `busy` on
///   `view` and `list`; a full per-connection async queue (`MAX_ASYNC_REQS`)
///   replies `busy` to `view`.
/// - `repaint` NEVER replies `busy`: a burst of repaints coalesces per handle
///   (at most 1 in flight + 1 pending, taking max `history_rows`, replying to
///   every joined request), a full async queue still accepts repaints, and a
///   serving-host `busy` reply for `repaint` retries on the next screen
///   completion / frame event and succeeds.
#[test]
fn mux_live_control_error_codes_and_repaint_coalescing() {
    use std::collections::VecDeque;
    use std::sync::Condvar;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type RpcGate = (std::sync::mpsc::Sender<()>, Arc<(Mutex<bool>, Condvar)>);

    struct FaultyScreenHandler {
        inner: Arc<dyn agent_bus::Handler>,
        repaint_errs: Mutex<VecDeque<String>>,
        view_err: Mutex<Option<String>>,
        list_err: Mutex<Option<String>>,
        repaint_calls: AtomicUsize,
        repaint_history_rows: Mutex<Vec<u32>>,
        repaint_busy_hit: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        /// Optional gate on the first `screen_repaint` call after arming:
        /// notifies `entered` and waits until `release` becomes true.
        repaint_gate: Mutex<Option<RpcGate>>,
        /// Optional gate on the first `screen_view` call after arming.
        view_gate: Mutex<Option<RpcGate>>,
    }

    impl agent_bus::Handler for FaultyScreenHandler {
        fn list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            self.inner.list(c, r)
        }
        fn status(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            self.inner.status(c, r)
        }
        fn capture(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            self.inner.capture(c, r)
        }
        fn send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            self.inner.send(c, r)
        }
        fn respond(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            self.inner.respond(c, r)
        }
        fn deliver(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            self.inner.deliver(c, r)
        }
        fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
            self.inner.keys(c, r)
        }
        fn spawn(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            self.inner.spawn(c, r)
        }
        fn cleanup(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CleanupRequest,
        ) -> anyhow::Result<agent_bus::CleanupResponse> {
            self.inner.cleanup(c, r)
        }
        fn friction(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            self.inner.friction(c, r)
        }
        fn logs(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            self.inner.logs(c, r)
        }
        fn resume(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            self.inner.resume(c, r)
        }
        fn screen_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            self.inner.screen_open(c, r)
        }
        fn screen_next(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            self.inner.screen_next(c, r)
        }
        fn screen_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_close(c, r)
        }
        fn screen_view(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenView> {
            if let Some((tx, gate)) = self.view_gate.lock().unwrap().take() {
                let _ = tx.send(());
                let (lock, cv) = &*gate;
                let mut g = lock.lock().unwrap();
                while !*g && !c.is_done() {
                    g = cv.wait(g).unwrap();
                }
            }
            if let Some(msg) = self.view_err.lock().unwrap().take() {
                anyhow::bail!("{msg}");
            }
            self.inner.screen_view(c, r)
        }
        fn screen_repaint(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.repaint_calls.fetch_add(1, Ordering::SeqCst);
            self.repaint_history_rows
                .lock()
                .unwrap()
                .push(r.history_rows);
            if let Some((tx, gate)) = self.repaint_gate.lock().unwrap().take() {
                let _ = tx.send(());
                let (lock, cv) = &*gate;
                let mut g = lock.lock().unwrap();
                while !*g && !c.is_done() {
                    g = cv.wait(g).unwrap();
                }
            }
            if let Some(msg) = self.repaint_errs.lock().unwrap().pop_front() {
                if msg.starts_with("busy:")
                    && let Some(tx) = self.repaint_busy_hit.lock().unwrap().take()
                {
                    let _ = tx.send(());
                }
                anyhow::bail!("{msg}");
            }
            self.inner.screen_repaint(c, r)
        }
        fn screen_list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenList> {
            if let Some(msg) = self.list_err.lock().unwrap().take() {
                anyhow::bail!("{msg}");
            }
            self.inner.screen_list(c, r)
        }
        fn input_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            self.inner.input_open(c, r)
        }
        fn input_send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            self.inner.input_send(c, r)
        }
        fn input_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            self.inner.input_close(c, r)
        }
    }

    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrf-agents");
    let ns = "mrf-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t1", &HashMap::new()).unwrap();

    let faulty = Arc::new(FaultyScreenHandler {
        inner: Arc::clone(&r.handler_a) as _,
        repaint_errs: Mutex::new(VecDeque::new()),
        view_err: Mutex::new(None),
        list_err: Mutex::new(None),
        repaint_calls: AtomicUsize::new(0),
        repaint_history_rows: Mutex::new(Vec::new()),
        repaint_busy_hit: Mutex::new(None),
        repaint_gate: Mutex::new(None),
        view_gate: Mutex::new(None),
    });
    r.alive_a = None;
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    r.rpc_a = None;
    let _rpc_faulty = serve_rpc(&r.conn_a, "host-a", Arc::clone(&faulty) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    r.alive_a = Some(Box::new(
        r.conn_a.declare_alive(&subject_alive("host-a")).unwrap(),
    ));
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrf-agents");
    let sock = r.dir_v.path().join("mrf.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");

    // 1. Transient and stream-error serving-host failures on `repaint` while
    //    live -> `failed` with sanitized one-line message and NO `EVENT link`.
    faulty
        .repaint_errs
        .lock()
        .unwrap()
        .push_back("termd refused repaint: internal: transient\nline2\x07".into());
    faulty
        .repaint_errs
        .lock()
        .unwrap()
        .push_back("no screen stream \"s1\": it closed".into());
    let req_rp_fail = c.send_req(json!({"op": "repaint", "handle": h}));
    let rep_rp_fail = c.expect_reply(req_rp_fail);
    assert_eq!(rep_rp_fail["ok"], false, "{rep_rp_fail}");
    assert_eq!(rep_rp_fail["error"]["code"], "failed", "{rep_rp_fail}");
    let rp_msg = rep_rp_fail["error"]["message"].as_str().unwrap_or("");
    assert!(
        rp_msg.contains("internal: transient"),
        "unexpected repaint error message: {rp_msg:?}"
    );
    assert!(
        !rp_msg.chars().any(char::is_control),
        "error message must strip control chars: {rp_msg:?}"
    );
    let req_rp_broken_msg = c.send_req(json!({"op": "repaint", "handle": h}));
    let rep_rp_broken = c.expect_reply(req_rp_broken_msg);
    assert_eq!(rep_rp_broken["ok"], false, "{rep_rp_broken}");
    assert_eq!(
        rep_rp_broken["error"]["code"], "failed",
        "control op must reply failed and never alter link state: {rep_rp_broken}"
    );

    // 2. Transient `view` and `list` failures reply `failed`; overload replies `busy`.
    *faulty.view_err.lock().unwrap() = Some("transient view error".into());
    let req_v_fail = c.send_req(json!({"op": "view", "handle": h, "live": true}));
    let rep_v_fail = c.expect_reply(req_v_fail);
    assert_eq!(rep_v_fail["ok"], false, "{rep_v_fail}");
    assert_eq!(rep_v_fail["error"]["code"], "failed", "{rep_v_fail}");

    *faulty.view_err.lock().unwrap() = Some("busy: 64 screen requests already in flight".into());
    let req_v_busy = c.send_req(json!({"op": "view", "handle": h, "live": true}));
    let rep_v_busy = c.expect_reply(req_v_busy);
    assert_eq!(rep_v_busy["ok"], false, "{rep_v_busy}");
    assert_eq!(rep_v_busy["error"]["code"], "busy", "{rep_v_busy}");

    *faulty.list_err.lock().unwrap() = Some("transient list error".into());
    let req_l_fail = c.send_req(json!({"op": "list", "host": "host-a", "ns": ns}));
    let rep_l_fail = c.expect_reply(req_l_fail);
    assert_eq!(rep_l_fail["ok"], false, "{rep_l_fail}");
    assert_eq!(rep_l_fail["error"]["code"], "failed", "{rep_l_fail}");

    *faulty.list_err.lock().unwrap() = Some("busy: 64 screen requests already in flight".into());
    let req_l_busy = c.send_req(json!({"op": "list", "host": "host-a", "ns": ns}));
    let rep_l_busy = c.expect_reply(req_l_busy);
    assert_eq!(rep_l_busy["ok"], false, "{rep_l_busy}");
    assert_eq!(rep_l_busy["error"]["code"], "busy", "{rep_l_busy}");

    // 3. Burst of repaints on one handle coalesces: 1 in flight + 5 burst ->
    //    at most 2 serving-host repaints, max `history_rows` preserved, every
    //    request gets an `ok: true` reply, never `busy`.
    faulty.repaint_calls.store(0, Ordering::SeqCst);
    faulty.repaint_history_rows.lock().unwrap().clear();
    let (rp_entered_tx, rp_entered_rx) = std::sync::mpsc::channel();
    let rp_release = Arc::new((Mutex::new(false), Condvar::new()));
    *faulty.repaint_gate.lock().unwrap() = Some((rp_entered_tx, Arc::clone(&rp_release)));

    let req_b0 = c.send_req(json!({"op": "repaint", "handle": h, "history_rows": 0}));
    rp_entered_rx
        .recv_timeout(TEST_WAIT)
        .expect("first repaint never entered handler");
    let burst_reqs: Vec<u64> = [0u32, 10, 25, 5, 15]
        .iter()
        .map(|&rows| c.send_req(json!({"op": "repaint", "handle": h, "history_rows": rows})))
        .collect();
    // Send a fast synchronous op (`probe`) to ensure the mux reader loop has
    // already read and coalesced all 5 burst repaints before releasing call 1.
    let req_sync = c.send_req(json!({"op": "probe"}));
    assert_eq!(c.expect_reply(req_sync)["ok"], true);
    {
        let (lock, cv) = &*rp_release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    assert_eq!(c.expect_reply(req_b0)["ok"], true);
    for req in burst_reqs {
        assert_eq!(c.expect_reply(req)["ok"], true, "burst req {req}");
    }
    assert_eq!(
        faulty.repaint_calls.load(Ordering::SeqCst),
        2,
        "1 in-flight + 5 burst repaints must coalesce to 2 serving-host repaints"
    );
    assert_eq!(
        *faulty.repaint_history_rows.lock().unwrap(),
        vec![0, 25],
        "coalesced pending repaint must preserve max history_rows"
    );
    // Both serving-host repaints produce REPAINT frames on the stream.
    let _ = c.expect_repaint(h);
    let _ = c.expect_repaint(h);

    // 4. Full per-connection async queue (`MAX_ASYNC_REQS = 64`): an overflow
    //    `view` gets `busy`, while a burst of `repaint`s is STILL accepted
    //    (exempt from `MAX_ASYNC_REQS`), coalesces to 1 serving-host repaint,
    //    and replies `ok: true` to every request.
    faulty.repaint_calls.store(0, Ordering::SeqCst);
    let (v_entered_tx, v_entered_rx) = std::sync::mpsc::channel();
    let v_release = Arc::new((Mutex::new(false), Condvar::new()));
    *faulty.view_gate.lock().unwrap() = Some((v_entered_tx, Arc::clone(&v_release)));

    let req_v_inflight = c.send_req(json!({"op": "view", "handle": h, "live": true}));
    v_entered_rx
        .recv_timeout(TEST_WAIT)
        .expect("first view never entered handler");
    let queued_views: Vec<u64> = (0..64)
        .map(|_| c.send_req(json!({"op": "view", "handle": h, "live": true})))
        .collect();
    let req_v_overflow = c.send_req(json!({"op": "view", "handle": h, "live": true}));
    let rep_v_overflow = c.expect_reply(req_v_overflow);
    assert_eq!(rep_v_overflow["ok"], false, "{rep_v_overflow}");
    assert_eq!(
        rep_v_overflow["error"]["code"], "busy",
        "full async queue must reply busy to view: {rep_v_overflow}"
    );

    let full_queue_repaints: Vec<u64> = (0..4)
        .map(|_| c.send_req(json!({"op": "repaint", "handle": h})))
        .collect();
    let req_sync2 = c.send_req(json!({"op": "probe"}));
    assert_eq!(c.expect_reply(req_sync2)["ok"], true);
    {
        let (lock, cv) = &*v_release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    assert_eq!(c.expect_reply(req_v_inflight)["ok"], true);
    for req in queued_views {
        assert_eq!(c.expect_reply(req)["ok"], true);
    }
    for req in full_queue_repaints {
        assert_eq!(
            c.expect_reply(req)["ok"],
            true,
            "repaint under full queue must succeed and never reply busy"
        );
    }
    assert_eq!(
        faulty.repaint_calls.load(Ordering::SeqCst),
        1,
        "4 repaints queued behind busy worker must coalesce to 1 serving-host repaint"
    );
    let _ = c.expect_repaint(h);

    // 5. Serving-host `busy` on `repaint` NEVER replies `busy`: mux parks the
    //    repaint and retries on the next screen completion / frame on `host-a`.
    c.send(ty::INPUT, h, b"printf 'still-live-%s\\n' ok\r");
    c.expect_output_contains(h, "still-live-ok");
    faulty.repaint_calls.store(0, Ordering::SeqCst);
    let (busy_hit_tx, busy_hit_rx) = std::sync::mpsc::channel();
    *faulty.repaint_busy_hit.lock().unwrap() = Some(busy_hit_tx);
    faulty
        .repaint_errs
        .lock()
        .unwrap()
        .push_back("busy: 64 screen requests already in flight".into());
    let req_rp_busy = c.send_req(json!({"op": "repaint", "handle": h}));
    busy_hit_rx
        .recv_timeout(TEST_WAIT)
        .expect("serving host never saw busy repaint attempt");
    // Trigger a frame on `h` (`screen_next` completion on `host-a`), waking
    // the parked repaint with no timer.
    c.send(ty::INPUT, h, b"printf 'wake-busy-%s\\n' ok\r");
    c.expect_output_contains(h, "wake-busy-ok");
    let rep_rp_busy = c.expect_reply(req_rp_busy);
    assert_eq!(
        rep_rp_busy["ok"], true,
        "repaint must retry after serving-host busy and succeed: {rep_rp_busy}"
    );
    assert_eq!(faulty.repaint_calls.load(Ordering::SeqCst), 2);
    let f_rp = c.expect_repaint(h);
    let (_, vt) = frame::parse_repaint(&f_rp.payload).expect("valid repaint");
    assert!(String::from_utf8_lossy(vt).contains("still-live-ok"));

    // Prove the handle stayed live with zero link transitions throughout.
    assert!(
        !c.buffered.iter().any(|f| {
            f.stream == h
                && f.ty == ty::EVENT
                && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "link")
        }),
        "control ops on a live handle must never emit EVENT link"
    );

    drop(c);
    assert!(mux.stop().success());
    drop(_rpc_faulty);
    r.handler_a.stop();
}

/// Regression test for review finding M2: when a terminal exits and a
/// concurrent `repaint` fails with `"screen stream ... closed"` while
/// `screen_next` is returning the final frames, `repaint` replies `failed`
/// without altering link state, and the subscriber still receives the final
/// output, `EVENT exit`, and `EVENT link ended` with ZERO `reconnecting`.
#[test]
fn mux_repaint_during_terminal_exit_preserves_final_output_and_ended() {
    use std::sync::Condvar;

    struct ExitRaceHandler {
        inner: Arc<dyn agent_bus::Handler>,
        /// Armed right before `exit 7`: holds the `screen_next` reply that
        /// carries the final `OUTPUT`/`exit`/`closed` frames until `repaint`
        /// has returned `"screen stream ... closed"`.
        arm_hold_exit: Mutex<bool>,
        exit_pull_held: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_exit_pull: Arc<(Mutex<bool>, Condvar)>,
        fail_next_repaint_closed: Mutex<bool>,
    }

    impl agent_bus::Handler for ExitRaceHandler {
        fn list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            self.inner.list(c, r)
        }
        fn status(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            self.inner.status(c, r)
        }
        fn capture(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            self.inner.capture(c, r)
        }
        fn send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            self.inner.send(c, r)
        }
        fn respond(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            self.inner.respond(c, r)
        }
        fn deliver(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            self.inner.deliver(c, r)
        }
        fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
            self.inner.keys(c, r)
        }
        fn spawn(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            self.inner.spawn(c, r)
        }
        fn cleanup(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CleanupRequest,
        ) -> anyhow::Result<agent_bus::CleanupResponse> {
            self.inner.cleanup(c, r)
        }
        fn friction(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            self.inner.friction(c, r)
        }
        fn logs(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            self.inner.logs(c, r)
        }
        fn resume(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            self.inner.resume(c, r)
        }
        fn screen_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            self.inner.screen_open(c, r)
        }
        fn screen_next(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            let res = self.inner.screen_next(c, r)?;
            if *self.arm_hold_exit.lock().unwrap() && res.closed {
                *self.arm_hold_exit.lock().unwrap() = false;
                if let Some(tx) = self.exit_pull_held.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let (lock, cv) = &*self.release_exit_pull;
                let mut g = lock.lock().unwrap();
                while !*g && !c.is_done() {
                    g = cv.wait(g).unwrap();
                }
            }
            Ok(res)
        }
        fn screen_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_close(c, r)
        }
        fn screen_repaint(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            if *self.fail_next_repaint_closed.lock().unwrap() {
                *self.fail_next_repaint_closed.lock().unwrap() = false;
                anyhow::bail!("screen stream {:?} closed", r.stream);
            }
            self.inner.screen_repaint(c, r)
        }
        fn input_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            self.inner.input_open(c, r)
        }
        fn input_send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            self.inner.input_send(c, r)
        }
        fn input_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            self.inner.input_close(c, r)
        }
    }

    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mre-agents");
    let ns = "mre-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t-exit", &HashMap::new()).unwrap();

    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let release_exit_pull = Arc::new((Mutex::new(false), Condvar::new()));
    let handler = Arc::new(ExitRaceHandler {
        inner: Arc::clone(&r.handler_a) as _,
        arm_hold_exit: Mutex::new(false),
        exit_pull_held: Mutex::new(Some(held_tx)),
        release_exit_pull: Arc::clone(&release_exit_pull),
        fail_next_repaint_closed: Mutex::new(false),
    });
    r.alive_a = None;
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    r.rpc_a = None;
    let _rpc = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    r.alive_a = Some(Box::new(
        r.conn_a.declare_alive(&subject_alive("host-a")).unwrap(),
    ));
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mre-agents");
    let sock = r.dir_v.path().join("mre.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h, _, _) = c.subscribe_live(&format!("host-a/{ns}/t-exit"), "attach");
    *handler.arm_hold_exit.lock().unwrap() = true;
    *handler.fail_next_repaint_closed.lock().unwrap() = true;

    // Exit the shell after printing a final marker; `screen_next` holds the
    // final `closed: true` batch right as the relay closes the stream.
    c.send(ty::INPUT, h, b"printf 'final-bye-%s\\n' 42; exit 7\r");
    held_rx
        .recv_timeout(TEST_WAIT)
        .expect("screen_next never caught terminal exit batch");

    // Send `repaint` while the handle is still live and `screen_next` holds the
    // final frames: `repaint` returns an error reply (`failed`) without
    // triggering `reconnecting` or discarding `screen_next`'s final batch.
    let req_rp = c.send_req(json!({"op": "repaint", "handle": h}));
    let rep_rp = c.expect_reply(req_rp);
    assert_eq!(rep_rp["ok"], false, "{rep_rp}");
    assert_eq!(rep_rp["error"]["code"], "failed", "{rep_rp}");

    // Release the final `screen_next` batch and verify final OUTPUT, `exit`,
    // and `EVENT link ended` all arrive with ZERO `EVENT link reconnecting`.
    {
        let (lock, cv) = &*release_exit_pull;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    c.expect_output_contains(h, "final-bye-42");
    let exit_ev = c.expect_frame("EVENT exit", |f| {
        f.stream == h
            && f.ty == ty::EVENT
            && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "exit")
    });
    let exit_json: Value = serde_json::from_slice(&exit_ev.payload).unwrap();
    assert_eq!(exit_json["code"], 7, "{exit_json}");
    let ended_ev = c.expect_link(h, "ended");
    assert_eq!(ended_ev["ended_at_approx"], false, "{ended_ev}");
    assert_eq!(ended_ev["exit"]["code"], 7, "{ended_ev}");
    assert!(
        !c.buffered.iter().any(|f| {
            f.stream == h
                && f.ty == ty::EVENT
                && serde_json::from_slice::<Value>(&f.payload)
                    .is_ok_and(|v| v["ev"] == "link" && v["state"] == "reconnecting")
        }),
        "repaint error on an exiting terminal must not emit EVENT link reconnecting"
    );

    drop(c);
    assert!(mux.stop().success());
    drop(_rpc);
    r.handler_a.stop();
}

/// Helper handler wrapping a real `AgentService` RPC handler that holds a
/// non-mux client's `screen_next` call inside `RpcServer`'s `OP_SCREEN` budget
/// until explicitly released, so tests can saturate the real `RpcServer` cap
/// deterministically with zero sleeps and zero sensitivity to shell prompts.
struct NonMuxSlotWatcher {
    inner: Arc<dyn agent_bus::Handler>,
    watch_stream: Mutex<Option<String>>,
    entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Arc<(Mutex<bool>, std::sync::Condvar)>,
}

struct ReleaseFlag(Arc<(Mutex<bool>, std::sync::Condvar)>);
impl Drop for ReleaseFlag {
    fn drop(&mut self) {
        let (lock, cv) = &*self.0;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

impl agent_bus::Handler for NonMuxSlotWatcher {
    fn list(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        self.inner.list(c, r)
    }
    fn status(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        self.inner.status(c, r)
    }
    fn capture(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        self.inner.capture(c, r)
    }
    fn send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        self.inner.send(c, r)
    }
    fn respond(&self, c: &agent_bus::Context, r: agent_bus::RespondRequest) -> anyhow::Result<()> {
        self.inner.respond(c, r)
    }
    fn deliver(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        self.inner.deliver(c, r)
    }
    fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
        self.inner.keys(c, r)
    }
    fn spawn(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        self.inner.spawn(c, r)
    }
    fn cleanup(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::CleanupRequest,
    ) -> anyhow::Result<agent_bus::CleanupResponse> {
        self.inner.cleanup(c, r)
    }
    fn friction(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        self.inner.friction(c, r)
    }
    fn logs(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        self.inner.logs(c, r)
    }
    fn resume(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        self.inner.resume(c, r)
    }
    fn screen_open(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenOpened> {
        self.inner.screen_open(c, r)
    }
    fn screen_next(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenFrames> {
        if self.watch_stream.lock().unwrap().as_deref() == Some(r.stream.as_str()) {
            if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let (lock, cv) = &*self.release;
            let mut g = lock.lock().unwrap();
            while !*g && !c.is_done() {
                g = cv.wait(g).unwrap();
            }
            return Ok(agent_bus::ScreenFrames {
                frames: Vec::new(),
                seq: 0,
                lagged: false,
                closed: false,
                generation: 0,
            });
        }
        self.inner.screen_next(c, r)
    }
    fn screen_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        self.inner.screen_close(c, r)
    }
    fn screen_view(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenView> {
        self.inner.screen_view(c, r)
    }
    fn screen_repaint(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<()> {
        self.inner.screen_repaint(c, r)
    }
    fn screen_list(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::ScreenRequest,
    ) -> anyhow::Result<agent_bus::ScreenList> {
        self.inner.screen_list(c, r)
    }
    fn input_open(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputOpened> {
        self.inner.input_open(c, r)
    }
    fn input_send(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<agent_bus::InputSent> {
        self.inner.input_send(c, r)
    }
    fn input_close(
        &self,
        c: &agent_bus::Context,
        r: agent_bus::InputRequest,
    ) -> anyhow::Result<()> {
        self.inner.input_close(c, r)
    }
}

/// R1 regression test (1): one mux handle on `host-a`, while a separate non-mux
/// client occupies the serving host's `OP_SCREEN` budget (cap lowered to 1 via
/// `agent-bus/test-seams`). When the mux handle's `screen_next` gets `busy`
/// with nothing of this mux's in flight on `host-a`, it takes ONE immediate
/// re-pull and — still busy — fails visibly with `EVENT link lost failed`
/// naming `busy` instead of freezing on a live-looking handle.
#[test]
fn mux_pull_busy_single_handle_saturated_by_other_client_does_not_freeze() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mpbs-agents");
    let ns = "mpbs-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t1", &HashMap::new()).unwrap();
    wall_ops.create_session("t-other", &HashMap::new()).unwrap();

    let (other_in_tx, other_in_rx) = std::sync::mpsc::channel();
    let release_other = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let _release_guard = ReleaseFlag(Arc::clone(&release_other));
    let watcher = Arc::new(NonMuxSlotWatcher {
        inner: Arc::clone(&r.handler_a) as _,
        watch_stream: Mutex::new(None),
        entered_tx: Mutex::new(Some(other_in_tx)),
        release: Arc::clone(&release_other),
    });
    r.alive_a = None;
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    r.rpc_a = None;
    let rpc_a = serve_rpc(&r.conn_a, "host-a", Arc::clone(&watcher) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    r.alive_a = Some(Box::new(
        r.conn_a.declare_alive(&subject_alive("host-a")).unwrap(),
    ));
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    // Separate non-mux client holds 1 parked `OP_SCREEN` pull on `host-a`.
    let non_mux = agent_bus::RpcClient::new(r.conn_v.clone(), Duration::ZERO);
    let (other_ctx, other_cancel) =
        agent_bus::Context::with_cancel(&agent_bus::Context::background());
    let other_open = non_mux
        .screen_open_terminal(&other_ctx, "host-a", ns, "t-other", 0, "")
        .unwrap();
    *watcher.watch_stream.lock().unwrap() = Some(other_open.stream.clone());
    let non_mux_bg = non_mux.clone();
    let other_stream_bg = other_open.stream.clone();
    let other_ctx_bg = other_ctx.clone();
    let other_thread = std::thread::spawn(move || {
        let _ = non_mux_bg.screen_next(&other_ctx_bg, "host-a", &other_stream_bg, 0);
    });
    other_in_rx
        .recv_timeout(TEST_WAIT)
        .expect("non-mux client never entered parked screen_next");

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mpbs-agents");
    let sock = r.dir_v.path().join("mpbs.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h1, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    c.send(ty::INPUT, h1, b"printf 'pre-%s\\n' ready && exec cat\r");
    c.expect_output_contains(h1, "pre-ready");

    // Lower `RpcServer` cap to 1 (fully occupied by the non-mux client).
    rpc_a.set_screen_in_flight_cap(1);
    c.send(ty::INPUT, h1, b"trigger-busy-single\r");

    // The mux's sole handle hits `busy`, does 1 immediate re-pull, hits `busy`
    // again, and transitions visibly to `EVENT link lost {reason:"failed"}`.
    let lost = c.expect_link(h1, "lost");
    assert_eq!(lost["reason"], "failed", "{lost}");
    assert!(
        lost["message"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains("busy"),
        "lost failed message must name busy: {lost}"
    );
    assert!(
        rpc_a.wait_screen_busy(2, TEST_WAIT) >= 2,
        "expected initial busy + 1 immediate re-pull busy before lost failed"
    );

    rpc_a.set_screen_in_flight_cap(agent_bus::MAX_SCREEN_IN_FLIGHT);
    drop(_release_guard);
    other_cancel.cancel();
    let _ = non_mux.screen_close(
        &agent_bus::Context::background(),
        "host-a",
        &other_open.stream,
    );
    let _ = other_thread.join();
    drop(c);
    assert!(mux.stop().success());
    drop(rpc_a);
    r.handler_a.stop();
}

/// R1 regression test (2): two mux handles on one host, both pulls hitting
/// `busy` while a non-mux client saturates the host (`cap = 1`). Neither handle
/// hangs; both transition visibly to `EVENT link lost failed` naming `busy`.
#[test]
fn mux_pull_busy_two_handles_both_busy_no_hang() {
    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mpb2-agents");
    let ns = "mpb2-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t1", &HashMap::new()).unwrap();
    wall_ops.create_session("t2", &HashMap::new()).unwrap();
    wall_ops.create_session("t-other", &HashMap::new()).unwrap();

    let (other_in_tx, other_in_rx) = std::sync::mpsc::channel();
    let release_other = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let _release_guard = ReleaseFlag(Arc::clone(&release_other));
    let watcher = Arc::new(NonMuxSlotWatcher {
        inner: Arc::clone(&r.handler_a) as _,
        watch_stream: Mutex::new(None),
        entered_tx: Mutex::new(Some(other_in_tx)),
        release: Arc::clone(&release_other),
    });
    r.alive_a = None;
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    r.rpc_a = None;
    let rpc_a = serve_rpc(&r.conn_a, "host-a", Arc::clone(&watcher) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    r.alive_a = Some(Box::new(
        r.conn_a.declare_alive(&subject_alive("host-a")).unwrap(),
    ));
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let non_mux = agent_bus::RpcClient::new(r.conn_v.clone(), Duration::ZERO);
    let (other_ctx, other_cancel) =
        agent_bus::Context::with_cancel(&agent_bus::Context::background());
    let other_open = non_mux
        .screen_open_terminal(&other_ctx, "host-a", ns, "t-other", 0, "")
        .unwrap();
    *watcher.watch_stream.lock().unwrap() = Some(other_open.stream.clone());
    let non_mux_bg = non_mux.clone();
    let other_stream_bg = other_open.stream.clone();
    let other_ctx_bg = other_ctx.clone();
    let other_thread = std::thread::spawn(move || {
        let _ = non_mux_bg.screen_next(&other_ctx_bg, "host-a", &other_stream_bg, 0);
    });
    other_in_rx
        .recv_timeout(TEST_WAIT)
        .expect("non-mux client never entered parked screen_next");

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mpb2-agents");
    let sock = r.dir_v.path().join("mpb2.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h1, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    let (h2, _, _) = c.subscribe_live(&format!("host-a/{ns}/t2"), "attach");
    c.send(ty::INPUT, h1, b"printf 'r1-%s\\n' ok && exec cat\r");
    c.expect_output_contains(h1, "r1-ok");
    c.send(ty::INPUT, h2, b"printf 'r2-%s\\n' ok && exec cat\r");
    c.expect_output_contains(h2, "r2-ok");

    // Cap = 1 is fully occupied by the non-mux client; trigger BOTH `h1` and
    // `h2` to finish their current pulls and re-pull into `busy`.
    rpc_a.set_screen_in_flight_cap(1);
    c.send(ty::INPUT, h1, b"busy-h1\r");
    c.send(ty::INPUT, h2, b"busy-h2\r");

    let lost1 = c.expect_link(h1, "lost");
    let lost2 = c.expect_link(h2, "lost");
    for lost in [lost1, lost2] {
        assert_eq!(lost["reason"], "failed", "{lost}");
        assert!(
            lost["message"]
                .as_str()
                .unwrap_or("")
                .to_ascii_lowercase()
                .contains("busy"),
            "lost failed message must name busy: {lost}"
        );
    }

    rpc_a.set_screen_in_flight_cap(agent_bus::MAX_SCREEN_IN_FLIGHT);
    drop(_release_guard);
    other_cancel.cancel();
    let _ = non_mux.screen_close(
        &agent_bus::Context::background(),
        "host-a",
        &other_open.stream,
    );
    let _ = other_thread.join();
    drop(c);
    assert!(mux.stop().success());
    drop(rpc_a);
    r.handler_a.stop();
}

/// R1 regression test (3): a `repaint` that gets `busy` while the handle's
/// `screen_next` pull is in flight parks, then the pull ALSO returns `busy`
/// (dropping `in_flight` to `0`). The `repaint` wakes and receives EXACTLY ONE
/// reply (`failed` naming `busy`, or `unavailable` if the pull's `lost failed`
/// already invalidated live — never `busy`, never hanging, never duplicated).
#[test]
fn mux_repaint_with_busy_pull_gets_single_reply() {
    use std::sync::Condvar;

    struct BusyPullRepaintHandler {
        inner: Arc<dyn agent_bus::Handler>,
        arm_hold_next: AtomicBool,
        fail_all_next_busy: AtomicBool,
        fail_repaint_and_list_busy: AtomicBool,
        next_entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        next_release: Arc<(Mutex<bool>, Condvar)>,
        repaint_hit_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    }

    impl agent_bus::Handler for BusyPullRepaintHandler {
        fn list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            self.inner.list(c, r)
        }
        fn status(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            self.inner.status(c, r)
        }
        fn capture(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            self.inner.capture(c, r)
        }
        fn send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            self.inner.send(c, r)
        }
        fn respond(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<()> {
            self.inner.respond(c, r)
        }
        fn deliver(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            self.inner.deliver(c, r)
        }
        fn keys(&self, c: &agent_bus::Context, r: agent_bus::KeysRequest) -> anyhow::Result<()> {
            self.inner.keys(c, r)
        }
        fn spawn(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            self.inner.spawn(c, r)
        }
        fn cleanup(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::CleanupRequest,
        ) -> anyhow::Result<agent_bus::CleanupResponse> {
            self.inner.cleanup(c, r)
        }
        fn friction(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            self.inner.friction(c, r)
        }
        fn logs(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            self.inner.logs(c, r)
        }
        fn resume(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            self.inner.resume(c, r)
        }
        fn screen_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            self.inner.screen_open(c, r)
        }
        fn screen_next(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            if self.arm_hold_next.swap(false, Ordering::SeqCst) {
                if let Some(tx) = self.next_entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let (lock, cv) = &*self.next_release;
                let mut g = lock.lock().unwrap();
                while !*g && !c.is_done() {
                    g = cv.wait(g).unwrap();
                }
                anyhow::bail!("busy: 64 screen requests already in flight");
            }
            if self.fail_all_next_busy.load(Ordering::SeqCst) {
                anyhow::bail!("busy: 64 screen requests already in flight");
            }
            self.inner.screen_next(c, r)
        }
        fn screen_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            self.inner.screen_close(c, r)
        }
        fn screen_repaint(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<()> {
            if self.fail_repaint_and_list_busy.load(Ordering::SeqCst) {
                if let Some(tx) = self.repaint_hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                anyhow::bail!("busy: 64 screen requests already in flight");
            }
            self.inner.screen_repaint(c, r)
        }
        fn screen_list(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenList> {
            if self.fail_repaint_and_list_busy.load(Ordering::SeqCst) {
                anyhow::bail!("busy: 64 screen requests already in flight");
            }
            self.inner.screen_list(c, r)
        }
        fn input_open(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            self.inner.input_open(c, r)
        }
        fn input_send(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            self.inner.input_send(c, r)
        }
        fn input_close(
            &self,
            c: &agent_bus::Context,
            r: agent_bus::InputRequest,
        ) -> anyhow::Result<()> {
            self.inner.input_close(c, r)
        }
    }

    let _serial = TEST_SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let Some(busd) = installed_busd() else {
        eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
        return;
    };
    let _g = testing::require();
    let mut r = single_host_rig(&busd, "mrpb-agents");
    let ns = "mrpb-wall";
    let wall_ops = testing::new_test_client(ns);
    wall_ops.create_session("t1", &HashMap::new()).unwrap();

    let (next_entered_tx, next_entered_rx) = std::sync::mpsc::channel();
    let (repaint_hit_tx, repaint_hit_rx) = std::sync::mpsc::channel();
    let next_release = Arc::new((Mutex::new(false), Condvar::new()));
    let _next_release_guard = ReleaseFlag(Arc::clone(&next_release));
    let handler = Arc::new(BusyPullRepaintHandler {
        inner: Arc::clone(&r.handler_a) as _,
        arm_hold_next: AtomicBool::new(false),
        fail_all_next_busy: AtomicBool::new(false),
        fail_repaint_and_list_busy: AtomicBool::new(false),
        next_entered_tx: Mutex::new(Some(next_entered_tx)),
        next_release: Arc::clone(&next_release),
        repaint_hit_tx: Mutex::new(Some(repaint_hit_tx)),
    });
    r.alive_a = None;
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), true);
    r.rpc_a = None;
    let _rpc = serve_rpc(&r.conn_a, "host-a", Arc::clone(&handler) as _, ALL_OPS).unwrap();
    r.conn_a.flush().unwrap();
    r.alive_a = Some(Box::new(
        r.conn_a.declare_alive(&subject_alive("host-a")).unwrap(),
    ));
    wait_alive(&mut r.alive_sub, &subject_alive("host-a"), false);

    let cfg = write_viewer_config(r.dir_v.path(), "viewer", "mrpb-agents");
    let sock = r.dir_v.path().join("mrpb.sock");
    let mut mux = MuxChild::spawn(&cfg, &sock);
    let mut c = MuxClient::connect(&sock);
    c.hello();

    let (h1, _, _) = c.subscribe_live(&format!("host-a/{ns}/t1"), "attach");
    c.send(ty::INPUT, h1, b"printf 'pre-%s\\n' ok && exec cat\r");
    c.expect_output_contains(h1, "pre-ok");

    // Hold `h1`'s NEXT `screen_next` in flight (`in_flight == 1`), then send
    // `repaint` which gets `busy` and parks in `AsyncQueue`.
    handler.arm_hold_next.store(true, Ordering::SeqCst);
    handler.fail_all_next_busy.store(true, Ordering::SeqCst);
    handler
        .fail_repaint_and_list_busy
        .store(true, Ordering::SeqCst);
    c.send(ty::INPUT, h1, b"arm-next\r");
    next_entered_rx
        .recv_timeout(TEST_WAIT)
        .expect("screen_next never entered gate");

    let req_rp = c.send_req(json!({"op": "repaint", "handle": h1}));
    repaint_hit_rx
        .recv_timeout(TEST_WAIT)
        .expect("repaint never hit busy");
    // Send a `list` on the same single-threaded `ConnAsyncWorker` (also returns
    // `busy`, so it does NOT bump `done_gen`): its reply proves `req_rp` has
    // already been parked in `AsyncQueue`.
    let req_barrier = c.send_req(json!({"op": "list", "host": "host-a", "ns": ns}));
    let rep_barrier = c.expect_reply(req_barrier);
    assert_eq!(rep_barrier["ok"], false, "{rep_barrier}");
    assert_eq!(rep_barrier["error"]["code"], "busy", "{rep_barrier}");

    // Release the held `screen_next` so it ALSO returns `busy` (`in_flight` ->
    // `0`): both `h1` and the parked `repaint` wake with zero hang.
    {
        let (lock, cv) = &*next_release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }

    let rep_rp = c.expect_reply(req_rp);
    assert_eq!(rep_rp["ok"], false, "{rep_rp}");
    let code = rep_rp["error"]["code"].as_str().unwrap_or("");
    assert_ne!(code, "busy", "repaint must never reply busy: {rep_rp}");
    assert!(
        matches!(code, "failed" | "unavailable"),
        "expected failed or unavailable for busy repaint on busy pull: {rep_rp}"
    );
    if code == "failed" {
        assert!(
            rep_rp["error"]["message"]
                .as_str()
                .unwrap_or("")
                .to_ascii_lowercase()
                .contains("busy"),
            "failed repaint reply must name busy: {rep_rp}"
        );
    }

    let lost = c.expect_link(h1, "lost");
    assert_eq!(lost["reason"], "failed", "{lost}");
    assert!(
        lost["message"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase()
            .contains("busy"),
        "lost failed message must name busy: {lost}"
    );

    // Follow-up async `list` + sync `ping` drain any trailing replies and prove
    // `req_rp` received strictly ONE reply (no duplicate).
    handler
        .fail_repaint_and_list_busy
        .store(false, Ordering::SeqCst);
    let req_ls_after = c.send_req(json!({"op": "list", "host": "host-a", "ns": ns}));
    assert_eq!(c.expect_reply(req_ls_after)["ok"], true);
    let req_ping = c.send_req(json!({"op": "ping"}));
    assert_eq!(c.expect_reply(req_ping)["ok"], true);
    let dup_rp = c.buffered.iter().any(|f| {
        f.ty == ty::REPLY
            && serde_json::from_slice::<Value>(&f.payload)
                .is_ok_and(|v| v["req"].as_u64() == Some(req_rp))
    });
    assert!(!dup_rp, "repaint must receive strictly one reply");

    drop(c);
    assert!(mux.stop().success());
    drop(_rpc);
    r.handler_a.stop();
}
