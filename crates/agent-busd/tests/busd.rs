use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use agent_bus::zconfig::{self, BUS_SOCKET_FILE};
use agent_bus::{
    BUS_LOG_FILE, BUS_URL_FILE, BUSD_ERR_FILE, BUSD_LINKS_FILE, BUSD_READY_FILE, DISCLAIMED_ENV,
    Identity, PeerBundle, init_identity, subject_local, trust_peer,
};
use serde::Deserialize;
use tempfile::TempDir;
use zenoh::Wait;

const BIN: &str = env!("CARGO_BIN_EXE_agent-busd");
const TIMEOUT: Duration = Duration::from_secs(10);

const MAX_SOCKET_PATH: usize = 103;

/// Mode 0700 whatever the umask (macOS's is 022): agent-busd refuses a bus dir that group or
/// others can reach.
fn tempdir() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::Builder::new()
        .prefix("abd-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus.sock");
    let len = sock.as_os_str().len();
    assert!(
        len <= MAX_SOCKET_PATH,
        "socket path {} is {len} bytes, over the {MAX_SOCKET_PATH}-byte sun_path limit",
        sock.display()
    );
    dir
}

struct HostDir {
    temp: TempDir,
    id: Identity,
}

impl HostDir {
    fn new(name: &str) -> Self {
        let temp = tempdir();
        let id = init_identity(temp.path(), name).expect("init_identity");
        Self { temp, id }
    }

    fn dir(&self) -> &Path {
        self.temp.path()
    }

    fn bundle(&self, url: &str) -> PeerBundle {
        self.id.public_bundle(url)
    }

    fn trust(&self, peer: PeerBundle) {
        trust_peer(self.dir(), peer).expect("trust_peer");
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ReadyReply {
    pid: u32,
    client_url: String,
    leaf_addr: String,
}

#[derive(Debug, Clone, Deserialize)]
struct LinksReply {
    linked: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct ErrorReply {
    error: String,
}

struct RunningBusd {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    ready: ReadyReply,
}

impl RunningBusd {
    fn start(args: &[&str]) -> Self {
        let mut child = Command::new(BIN)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawning agent-busd");
        let stdin = child.stdin.take().expect("stdin pipe");
        let stdout = child.stdout.take().expect("stdout pipe");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .expect("reading ready line from agent-busd");
        if n == 0 {
            let out = child.wait_with_output().expect("waiting failed busd");
            panic!(
                "agent-busd exited ({}) before ready line; stderr: {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let ready: ReadyReply = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("parsing ready line {line:?}: {e}"));
        Self {
            child,
            stdin: Some(stdin),
            stdout: reader,
            ready,
        }
    }

    fn query_links(&mut self) -> usize {
        let stdin = self.stdin.as_mut().expect("stdin open");
        stdin
            .write_all(b"links\n")
            .and_then(|_| stdin.flush())
            .expect("writing links query");
        let mut line = String::new();
        self.stdout
            .read_line(&mut line)
            .expect("reading links reply");
        let reply: LinksReply = serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("parsing links reply {line:?}: {e}"));
        reply.linked
    }

    fn send_cmd(&mut self, cmd: &str) -> String {
        let stdin = self.stdin.as_mut().expect("stdin open");
        stdin
            .write_all(format!("{cmd}\n").as_bytes())
            .and_then(|_| stdin.flush())
            .expect("writing stdin cmd");
        let mut line = String::new();
        self.stdout.read_line(&mut line).expect("reading reply");
        line
    }

    fn sigterm_and_wait(&mut self) -> std::process::ExitStatus {
        unsafe {
            libc::kill(self.child.id() as i32, libc::SIGTERM);
        }
        self.wait_timeout(TIMEOUT)
    }

    fn wait_timeout(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(st) = self.child.try_wait().expect("try_wait") {
                return st;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("agent-busd did not exit within {timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    }
}

impl Drop for RunningBusd {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            unsafe {
                libc::kill(self.child.id() as i32, libc::SIGTERM);
            }
            self.stdin.take();
            let _ = self.child.wait();
        }
    }
}

fn read_links_file(dir: &Path) -> Option<usize> {
    let bytes = std::fs::read(dir.join(BUSD_LINKS_FILE)).ok()?;
    serde_json::from_slice::<LinksReply>(&bytes)
        .ok()
        .map(|r| r.linked)
}

fn assert_runtime_files_removed(dir: &Path) {
    for name in [
        BUS_URL_FILE,
        BUSD_READY_FILE,
        BUSD_LINKS_FILE,
        BUS_SOCKET_FILE,
    ] {
        assert!(
            !dir.join(name).exists(),
            "expected {} to be removed in {}",
            name,
            dir.display()
        );
    }
}

#[test]
fn cli_help_and_argument_errors() {
    let help = Command::new(BIN).arg("--help").output().unwrap();
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("Usage: agent-busd"), "stdout: {stdout}");
    assert!(
        stdout.contains("unix socket"),
        "--help should say local clients use a unix socket: {stdout}"
    );

    let no_dir = Command::new(BIN).args(["--host", "hub"]).output().unwrap();
    assert_eq!(no_dir.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&no_dir.stderr).contains("--dir is required"));

    let h = HostDir::new("hub");
    let no_host = Command::new(BIN)
        .args(["--dir", h.dir().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(no_host.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&no_host.stderr).contains("--host is required"));

    let extra = Command::new(BIN)
        .args(["--dir", h.dir().to_str().unwrap(), "--host", "hub", "stray"])
        .output()
        .unwrap();
    assert_eq!(extra.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&extra.stderr).contains("unexpected argument \"stray\""));
}

#[test]
fn files_stale_socket_listen_zero_and_sigterm_cleanup() {
    if std::env::var_os("AGENT_BUSD").is_none() {
        let found =
            agent_bus::installed_busd().expect("installed_busd should find workspace build");
        assert_eq!(
            std::fs::canonicalize(&found).unwrap(),
            std::fs::canonicalize(BIN).unwrap()
        );
    }

    let hub = HostDir::new("hub");

    // Plant a stale bus.sock file to verify startup removes it before binding.
    let sock_path = zconfig::local_socket(hub.dir());
    std::fs::write(&sock_path, b"stale").unwrap();

    let mut proc = RunningBusd::start(&[
        "--dir",
        hub.dir().to_str().unwrap(),
        "--host",
        "hub",
        "--listen",
        "127.0.0.1:0",
    ]);

    let want_locator = zconfig::local_locator(hub.dir());
    assert_eq!(proc.ready.pid, proc.child.id());
    assert_eq!(proc.ready.client_url, want_locator);

    // --listen 127.0.0.1:0 must resolve to a real non-zero port.
    let (listen_host, listen_port) = proc
        .ready
        .leaf_addr
        .rsplit_once(':')
        .expect("leaf_addr host:port");
    assert_eq!(listen_host, "127.0.0.1");
    let port: u16 = listen_port.parse().expect("numeric port");
    assert!(port > 0, "expected real port, got {port}");
    assert!(
        std::net::TcpStream::connect(&proc.ready.leaf_addr).is_ok(),
        "agent-busd must be listening on its reported leaf_addr {}",
        proc.ready.leaf_addr
    );

    // bus.url, busd.ready, busd.links and bus.sock all exist with expected contents.
    let url_on_disk = std::fs::read_to_string(hub.dir().join(BUS_URL_FILE)).unwrap();
    assert_eq!(url_on_disk, want_locator);

    let ready_on_disk: ReadyReply =
        serde_json::from_slice(&std::fs::read(hub.dir().join(BUSD_READY_FILE)).unwrap()).unwrap();
    assert_eq!(ready_on_disk.pid, proc.child.id());
    assert_eq!(ready_on_disk.client_url, want_locator);
    assert_eq!(ready_on_disk.leaf_addr, proc.ready.leaf_addr);

    assert_eq!(read_links_file(hub.dir()), Some(0));
    assert!(sock_path.exists(), "bus.sock should exist while running");

    // bus.log records the info start line, and nothing was printed to stderr.
    let log_text = std::fs::read_to_string(hub.dir().join(BUS_LOG_FILE)).unwrap();
    assert!(
        log_text.contains("agent-busd started") && log_text.contains("hub"),
        "bus.log missing start line: {log_text}"
    );

    let status = proc.sigterm_and_wait();
    assert_eq!(status.code(), Some(0), "SIGTERM should exit 0: {status}");
    assert_runtime_files_removed(hub.dir());

    let mut stderr_buf = String::new();
    if let Some(mut se) = proc.child.stderr.take() {
        use std::io::Read;
        let _ = se.read_to_string(&mut stderr_buf);
    }
    assert!(
        stderr_buf.is_empty(),
        "expected empty stderr on clean run, got {stderr_buf:?}"
    );
}

// A second agent-busd started on a dir another one serves must leave that one
// alone: on the old code it removed the running busd's ready and links files at
// start and its socket file before failing Zenoh's lock, so local clients found
// no bus while the router ran on.
#[test]
fn second_busd_on_a_served_dir_leaves_the_first_alone() {
    use std::os::unix::fs::MetadataExt;

    let hub = HostDir::new("hub");
    let dir = hub.dir().to_str().unwrap();
    let mut first = RunningBusd::start(&["--dir", dir, "--host", "hub", "--listen", "127.0.0.1:0"]);

    let names = [
        BUS_SOCKET_FILE,
        BUS_URL_FILE,
        BUSD_READY_FILE,
        BUSD_LINKS_FILE,
    ];
    let ids = || {
        names.map(|n| {
            std::fs::metadata(hub.dir().join(n))
                .map(|m| (m.dev(), m.ino()))
                .ok()
        })
    };
    let before = ids();
    assert!(
        before.iter().all(Option::is_some),
        "first busd's files: {before:?}"
    );

    for extra in [None, Some("--no-stdio")] {
        let mut args = vec!["--dir", dir, "--host", "hub", "--listen", "127.0.0.1:0"];
        args.extend(extra);
        let second = Command::new(BIN)
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .expect("running a second agent-busd");
        assert_eq!(second.status.code(), Some(1), "{extra:?}: {second:?}");
        if extra.is_none() {
            assert!(
                String::from_utf8_lossy(&second.stderr)
                    .contains("another agent-busd already serves"),
                "stderr: {}",
                String::from_utf8_lossy(&second.stderr)
            );
        }
        assert_eq!(ids(), before, "{extra:?}: the first busd's files changed");
        assert!(
            !hub.dir().join(BUSD_ERR_FILE).exists(),
            "{extra:?}: the second busd wrote busd.err into the first one's dir"
        );
    }

    // The first still serves local clients on its socket.
    std::os::unix::net::UnixStream::connect(zconfig::local_socket(hub.dir()))
        .expect("connecting to the first busd's socket");
    let log_text = std::fs::read_to_string(hub.dir().join(BUS_LOG_FILE)).unwrap();
    assert!(
        log_text.contains("not starting, started by pid"),
        "bus.log should name who started the refused busd: {log_text}"
    );

    let status = first.sigterm_and_wait();
    assert_eq!(status.code(), Some(0), "{status}");
    assert_runtime_files_removed(hub.dir());
}

#[test]
fn stdin_protocol_and_eof_shutdown() {
    let host = HostDir::new("laptop");
    let mut proc = RunningBusd::start(&["--dir", host.dir().to_str().unwrap(), "--host", "laptop"]);
    assert_eq!(proc.ready.leaf_addr, "");

    assert_eq!(proc.query_links(), 0);

    let unknown = proc.send_cmd("bogus");
    let err_reply: ErrorReply = serde_json::from_str(unknown.trim()).unwrap();
    assert_eq!(err_reply.error, "unknown command");

    // Closing stdin stops agent-busd cleanly with code 0 and removes runtime files.
    proc.stdin.take();
    let status = proc.wait_timeout(TIMEOUT);
    assert_eq!(status.code(), Some(0));
    assert_runtime_files_removed(host.dir());
}

#[test]
fn parent_death_stops_busd_and_cleans_up() {
    let host = HostDir::new("laptop");

    // Spawn a shell parent that starts agent-busd in --no-stdio mode with RMUXAI_BUS_DISCLAIMED=1
    // and sleeps; then SIGKILL the shell so agent-busd sees getppid() change.
    let err_capture = host.dir().join("disclaimed.stderr");
    let mut sh = Command::new("sh")
        .env(DISCLAIMED_ENV, "1")
        .args([
            "-c",
            r#""$1" --dir "$2" --host laptop --no-stdio 2>"$3" & sleep 60"#,
            "sh",
            BIN,
            host.dir().to_str().unwrap(),
            err_capture.to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawning parent shell");

    let ready_path = host.dir().join(BUSD_READY_FILE);
    let deadline = Instant::now() + TIMEOUT;
    let ready: ReadyReply = loop {
        if let Ok(bytes) = std::fs::read(&ready_path)
            && let Ok(r) = serde_json::from_slice::<ReadyReply>(&bytes)
            && r.pid > 0
        {
            break r;
        }
        if Instant::now() >= deadline {
            let _ = sh.kill();
            let _ = sh.wait();
            panic!("timed out waiting for busd.ready");
        }
        std::thread::sleep(Duration::from_millis(15));
    };

    // SIGKILL the parent shell so agent-busd is reparented.
    let _ = sh.kill();
    let _ = sh.wait();

    let deadline = Instant::now() + TIMEOUT;
    loop {
        let alive = unsafe { libc::kill(ready.pid as i32, 0) } == 0;
        let files_gone = !host.dir().join(BUS_URL_FILE).exists()
            && !host.dir().join(BUSD_READY_FILE).exists()
            && !host.dir().join(BUSD_LINKS_FILE).exists()
            && !zconfig::local_socket(host.dir()).exists();
        if !alive && files_gone {
            break;
        }
        if Instant::now() >= deadline {
            unsafe {
                libc::kill(ready.pid as i32, libc::SIGKILL);
            }
            panic!(
                "orphan agent-busd (pid {}) did not exit and clean up: alive={alive}, files_gone={files_gone}",
                ready.pid
            );
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let stderr_text = std::fs::read_to_string(&err_capture).unwrap_or_default();
    assert!(
        stderr_text.contains("agent bus: parent process exited"),
        "expected disclaimed parent-exit message, got {stderr_text:?}"
    );
}

#[test]
fn no_stdio_writes_busd_err_for_bad_remote_op() {
    let host = HostDir::new("hub");
    let out = Command::new(BIN)
        .args([
            "--dir",
            host.dir().to_str().unwrap(),
            "--host",
            "hub",
            "--remote-ops",
            "status,not-an-op",
            "--no-stdio",
        ])
        .output()
        .expect("running agent-busd");
    assert_eq!(out.status.code(), Some(1));
    let err_file = std::fs::read_to_string(host.dir().join(BUSD_ERR_FILE))
        .expect("busd.err should be written under --no-stdio");
    assert!(
        err_file.contains("unknown op") && err_file.contains("not-an-op"),
        "unexpected busd.err: {err_file:?}"
    );
    assert_runtime_files_removed(host.dir());
}

#[test]
fn refuses_group_readable_bus_dir() {
    let host = HostDir::new("hub");
    std::fs::set_permissions(host.dir(), std::fs::Permissions::from_mode(0o750)).unwrap();

    let out = Command::new(BIN)
        .args(["--dir", host.dir().to_str().unwrap(), "--host", "hub"])
        .output()
        .expect("running agent-busd");
    // Restore 0700 so TempDir cleanup always succeeds cleanly.
    std::fs::set_permissions(host.dir(), std::fs::Permissions::from_mode(0o700)).unwrap();

    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(host.dir().to_str().unwrap()) && stderr.contains("chmod 700"),
        "expected dir path and chmod 700 in error, got {stderr:?}"
    );
    assert!(!zconfig::local_socket(host.dir()).exists());
}

#[test]
fn refuses_peer_bundle_without_certificate() {
    let hub = HostDir::new("hub");
    let leaf = HostDir::new("laptop");
    let mut legacy_bundle = leaf.bundle("");
    legacy_bundle.cert.clear();
    hub.trust(legacy_bundle);

    let out = Command::new(BIN)
        .args([
            "--dir",
            hub.dir().to_str().unwrap(),
            "--host",
            "hub",
            "--listen",
            "127.0.0.1:0",
        ])
        .output()
        .expect("running agent-busd");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("has no certificate") && stderr.contains("agent bus export"),
        "expected zconfig missing-certificate error, got {stderr:?}"
    );
}

#[test]
fn hub_and_leaf_link_and_local_client_flushes() {
    let hub = HostDir::new("hub");
    let leaf = HostDir::new("laptop");
    hub.trust(leaf.bundle(""));

    let mut hub_proc = RunningBusd::start(&[
        "--dir",
        hub.dir().to_str().unwrap(),
        "--host",
        "hub",
        "--listen",
        "127.0.0.1:0",
    ]);
    assert!(!hub_proc.ready.leaf_addr.is_empty());

    leaf.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));
    let mut leaf_proc = RunningBusd::start(&[
        "--dir",
        leaf.dir().to_str().unwrap(),
        "--host",
        "laptop",
        "--remote-ops",
        "",
    ]);

    // Both hub and leaf reach linked == 1 in busd.links (and on stdin `links`).
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let hub_file = read_links_file(hub.dir());
        let leaf_file = read_links_file(leaf.dir());
        if hub_file == Some(1) && leaf_file == Some(1) {
            break;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for busd.links == 1: hub={hub_file:?}, leaf={leaf_file:?}");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(hub_proc.query_links(), 1);
    assert_eq!(leaf_proc.query_links(), 1);

    // Local client connects over the unix socket and gets an empty reply from the flush queryable.
    let client_cfg = zconfig::client_config(hub.dir()).expect("client_config");
    let client = zenoh::open(client_cfg)
        .wait()
        .expect("opening local client");
    let flush_key = subject_local("hub", "flush");
    let replies = client
        .get(&flush_key)
        .timeout(Duration::from_secs(3))
        .wait()
        .expect("querying flush");
    let mut got = Vec::new();
    while let Ok(reply) = replies.recv() {
        let sample = reply.result().expect("flush sample ok");
        got.push(sample.payload().to_bytes().into_owned());
    }
    assert_eq!(
        got,
        vec![Vec::<u8>::new()],
        "flush should reply once with empty payload"
    );
    client.close().wait().expect("closing local client");

    assert_eq!(leaf_proc.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(leaf.dir());

    assert_eq!(hub_proc.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(hub.dir());
}

#[test]
fn busd_two_hubs_on_port_zero_get_distinct_listening_ports() {
    let hub_a = HostDir::new("huba");
    let hub_b = HostDir::new("hubb");
    let dir_a = hub_a.dir().to_str().unwrap().to_string();
    let dir_b = hub_b.dir().to_str().unwrap().to_string();

    let t_a = std::thread::spawn(move || {
        RunningBusd::start(&["--dir", &dir_a, "--host", "huba", "--listen", "127.0.0.1:0"])
    });
    let t_b = std::thread::spawn(move || {
        RunningBusd::start(&["--dir", &dir_b, "--host", "hubb", "--listen", "127.0.0.1:0"])
    });

    let mut proc_a = t_a.join().expect("start hub_a");
    let mut proc_b = t_b.join().expect("start hub_b");

    let (host_a, port_a_str) = proc_a
        .ready
        .leaf_addr
        .rsplit_once(':')
        .expect("hub_a leaf_addr");
    let (host_b, port_b_str) = proc_b
        .ready
        .leaf_addr
        .rsplit_once(':')
        .expect("hub_b leaf_addr");
    assert_eq!(host_a, "127.0.0.1");
    assert_eq!(host_b, "127.0.0.1");
    let port_a: u16 = port_a_str.parse().expect("hub_a numeric port");
    let port_b: u16 = port_b_str.parse().expect("hub_b numeric port");
    assert!(port_a > 0 && port_b > 0, "ports={port_a},{port_b}");
    assert_ne!(
        port_a, port_b,
        "two concurrent :0 hubs must get distinct ports"
    );
    assert!(
        std::net::TcpStream::connect(&proc_a.ready.leaf_addr).is_ok(),
        "hub_a not listening on {}",
        proc_a.ready.leaf_addr
    );
    assert!(
        std::net::TcpStream::connect(&proc_b.ready.leaf_addr).is_ok(),
        "hub_b not listening on {}",
        proc_b.ready.leaf_addr
    );

    assert_eq!(proc_a.sigterm_and_wait().code(), Some(0));
    assert_eq!(proc_b.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(hub_a.dir());
    assert_runtime_files_removed(hub_b.dir());
}
