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
fn refuses_overlong_socket_path_dir() {
    use std::os::unix::fs::PermissionsExt;

    let max = zconfig::max_socket_path_len();
    let root = tempfile::tempdir().expect("tempdir");
    let mut long_dir = root.path().to_path_buf();
    while zconfig::local_socket(&long_dir).as_os_str().len() <= max {
        long_dir.push("overlong-bus-dir-segment");
    }
    std::fs::create_dir_all(&long_dir).expect("create long dir");
    std::fs::set_permissions(&long_dir, std::fs::Permissions::from_mode(0o700)).expect("chmod 700");

    let sock = zconfig::local_socket(&long_dir);
    let sock_str = sock.display().to_string();
    let sock_len = sock.as_os_str().len();

    // Direct invocation reports clear error on stderr (not bare SUN_LEN).
    let out = Command::new(BIN)
        .args(["--dir", long_dir.to_str().unwrap(), "--host", "hub"])
        .output()
        .expect("running agent-busd");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&sock_str)
            && stderr.contains(&format!("{sock_len} bytes"))
            && stderr.contains(&format!("{max}-byte"))
            && stderr.contains("shorter"),
        "expected clear socket-length error on stderr, got {stderr:?}"
    );
    assert!(
        !stderr.contains("SUN_LEN"),
        "must not leak bare Zenoh SUN_LEN error: {stderr:?}"
    );

    // `--no-stdio` invocation writes the same clear error into `busd.err`.
    let out_ns = Command::new(BIN)
        .args([
            "--dir",
            long_dir.to_str().unwrap(),
            "--host",
            "hub",
            "--no-stdio",
        ])
        .output()
        .expect("running agent-busd --no-stdio");
    assert_eq!(out_ns.status.code(), Some(1));
    let busd_err = std::fs::read_to_string(long_dir.join(agent_bus::BUSD_ERR_FILE))
        .expect("busd.err should be written");
    assert!(
        busd_err.contains(&sock_str) && busd_err.contains(&format!("{max}-byte")),
        "expected clear socket-length error in busd.err, got {busd_err:?}"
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

/// Waits event-driven (inotify on Linux, kqueue EVFILT_VNODE on macOS; zero
/// sleeps) until `busd.links` in `dir` parses as `want`.
#[cfg(target_os = "linux")]
fn wait_links_file(dir: &Path, want: usize, timeout: Duration) {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(
        raw >= 0,
        "inotify_init1: {}",
        std::io::Error::last_os_error()
    );
    let ifd = unsafe { OwnedFd::from_raw_fd(raw) };
    let cpath = CString::new(dir.as_os_str().as_bytes()).unwrap();
    let wd = unsafe {
        libc::inotify_add_watch(
            ifd.as_raw_fd(),
            cpath.as_ptr(),
            libc::IN_MOVED_TO | libc::IN_CREATE | libc::IN_CLOSE_WRITE,
        )
    };
    assert!(
        wd >= 0,
        "inotify_add_watch: {}",
        std::io::Error::last_os_error()
    );

    let deadline = Instant::now() + timeout;
    let mut buf = [0u8; 4096];
    loop {
        if read_links_file(dir) == Some(want) {
            return;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            panic!(
                "timed out waiting for busd.links == {want} in {} (got {:?})",
                dir.display(),
                read_links_file(dir)
            );
        }
        let mut pfd = libc::pollfd {
            fd: ifd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        assert!(
            rc >= 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR),
            "poll inotify: {}",
            std::io::Error::last_os_error()
        );
        // Drain queued inotify records.
        while unsafe { libc::read(ifd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) } > 0 {}
    }
}

#[cfg(target_os = "macos")]
fn wait_links_file(dir: &Path, want: usize, timeout: Duration) {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    let cpath = CString::new(dir.as_os_str().as_bytes()).unwrap();
    let dfd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
        )
    };
    assert!(dfd >= 0, "open dir: {}", std::io::Error::last_os_error());
    let dir_fd = unsafe { OwnedFd::from_raw_fd(dfd) };
    let kq_raw = unsafe { libc::kqueue() };
    assert!(kq_raw >= 0, "kqueue: {}", std::io::Error::last_os_error());
    let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
    let _ = unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    let change = libc::kevent {
        ident: dir_fd.as_raw_fd() as usize,
        filter: libc::EVFILT_VNODE,
        flags: libc::EV_ADD | libc::EV_CLEAR,
        fflags: libc::NOTE_WRITE | libc::NOTE_RENAME | libc::NOTE_ATTRIB,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    let zero = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert!(
        unsafe { libc::kevent(kq.as_raw_fd(), &change, 1, std::ptr::null_mut(), 0, &zero) } >= 0,
        "kevent register: {}",
        std::io::Error::last_os_error()
    );

    let deadline = Instant::now() + timeout;
    loop {
        if read_links_file(dir) == Some(want) {
            return;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            panic!(
                "timed out waiting for busd.links == {want} in {} (got {:?})",
                dir.display(),
                read_links_file(dir)
            );
        }
        let ts = libc::timespec {
            tv_sec: left.as_secs() as libc::time_t,
            tv_nsec: left.subsec_nanos() as libc::c_long,
        };
        let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::kevent(kq.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &ts) };
        assert!(
            rc >= 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR),
            "kevent wait: {}",
            std::io::Error::last_os_error()
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn busd_links_updates_event_driven_on_connect_and_disconnect() {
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
    assert_eq!(read_links_file(hub.dir()), Some(0));
    assert_eq!(hub_proc.query_links(), 0);

    leaf.trust(hub.bundle(&format!("tls://{}", hub_proc.ready.leaf_addr)));
    let mut leaf_proc = RunningBusd::start(&[
        "--dir",
        leaf.dir().to_str().unwrap(),
        "--host",
        "laptop",
        "--remote-ops",
        "",
    ]);

    wait_links_file(hub.dir(), 1, TIMEOUT);
    wait_links_file(leaf.dir(), 1, TIMEOUT);
    assert_eq!(hub_proc.query_links(), 1);
    assert_eq!(leaf_proc.query_links(), 1);

    // Stopping the leaf fires TransportEvent::Delete on the hub; busd.links and
    // stdin `links` must drop back to 0 without polling.
    assert_eq!(leaf_proc.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(leaf.dir());

    wait_links_file(hub.dir(), 0, TIMEOUT);
    assert_eq!(hub_proc.query_links(), 0);

    assert_eq!(hub_proc.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(hub.dir());
}

#[test]
fn already_exited_and_mismatched_parent_pid_exit_cleanly() {
    // 1. Dead (already reaped) PID -> ESRCH on pidfd_open / kevent.
    let mut short = Command::new("true").spawn().expect("spawn true");
    let dead_pid = short.id();
    assert!(short.wait().expect("wait true").success());

    let host_dead = HostDir::new("deadparent");
    let out = Command::new(BIN)
        .env(DISCLAIMED_ENV, "1")
        .args([
            "--dir",
            host_dead.dir().to_str().unwrap(),
            "--host",
            "deadparent",
            "--no-stdio",
            "--parent-pid",
            &dead_pid.to_string(),
        ])
        .stdin(Stdio::null())
        .output()
        .expect("running agent-busd with dead parent pid");
    assert_eq!(out.status.code(), Some(0), "dead parent: {out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("agent bus: parent process exited"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_runtime_files_removed(host_dead.dir());

    // 2. Live PID that is NOT agent-busd's parent (models PID recycling after
    //    the real parent exited): open-then-check-getppid catches it at once.
    let mut unrelated = Command::new("cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn unrelated cat");
    let unrelated_pid = unrelated.id();

    let host_reused = HostDir::new("reusedparent");
    let out = Command::new(BIN)
        .env(DISCLAIMED_ENV, "1")
        .args([
            "--dir",
            host_reused.dir().to_str().unwrap(),
            "--host",
            "reusedparent",
            "--no-stdio",
            "--parent-pid",
            &unrelated_pid.to_string(),
        ])
        .stdin(Stdio::null())
        .output()
        .expect("running agent-busd with mismatched live parent pid");
    drop(unrelated.stdin.take());
    let _ = unrelated.wait();

    assert_eq!(out.status.code(), Some(0), "reused parent: {out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("agent bus: parent process exited"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_runtime_files_removed(host_reused.dir());
}

#[cfg(target_os = "linux")]
#[test]
fn busd_runtime_uses_fixed_two_worker_pool() {
    let host = HostDir::new("pool");
    let mut proc = RunningBusd::start(&["--dir", host.dir().to_str().unwrap(), "--host", "pool"]);

    let task_dir = format!("/proc/{}/task", proc.ready.pid);
    let mut busd_rt = 0usize;
    let mut default_tokio = 0usize;
    for entry in std::fs::read_dir(&task_dir).expect("read /proc/<pid>/task") {
        let entry = entry.expect("task entry");
        let comm = std::fs::read_to_string(entry.path().join("comm")).unwrap_or_default();
        match comm.trim() {
            "busd-rt" => busd_rt += 1,
            "tokio-rt-worker" => default_tokio += 1,
            _ => {}
        }
    }
    assert_eq!(busd_rt, 2, "expected exactly 2 busd-rt worker threads");
    assert_eq!(
        default_tokio, 0,
        "expected no default tokio-rt-worker threads"
    );

    assert_eq!(proc.sigterm_and_wait().code(), Some(0));
    assert_runtime_files_removed(host.dir());
}

// Even with kernel parent watch disabled (`--parent-pid 1`, yielding
// `ParentWatchMode::None` — the same runtime path as an ENOSYS/EPERM fallback
// when piped), closing the parent's stdin pipe shuts agent-busd down
// immediately via stdin EOF with no timer.
#[test]
fn stdin_eof_shuts_down_busd_without_parent_watch() {
    use std::os::fd::AsRawFd;

    let host = HostDir::new("stdineof");
    let mut proc = RunningBusd::start(&[
        "--dir",
        host.dir().to_str().unwrap(),
        "--host",
        "stdineof",
        "--parent-pid",
        "1",
    ]);
    assert_eq!(proc.query_links(), 0);
    let log_text = std::fs::read_to_string(host.dir().join(BUS_LOG_FILE)).unwrap();
    assert!(
        log_text.contains("agent-busd started") && log_text.contains(r#"parent_watch="none""#),
        "expected agent-busd to log parent_watch=\"none\" without a kernel watch:\n{log_text}"
    );
    drop(proc.stdin.take());

    // Wait event-driven (zero sleeps) on stdout EOF, then reap the child.
    let mut pfd = libc::pollfd {
        fd: proc.stdout.get_ref().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        assert!(
            !left.is_zero(),
            "agent-busd did not exit on stdin EOF within {TIMEOUT:?}"
        );
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfd.fd` is our open stdout pipe descriptor.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc < 0 {
            if std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            panic!("poll stdout: {}", std::io::Error::last_os_error());
        }
        if rc > 0 {
            let mut line = String::new();
            let n = proc.stdout.read_line(&mut line).expect("read stdout");
            if n == 0 {
                break;
            }
        }
    }
    let status = proc.child.wait().expect("wait agent-busd");
    assert_eq!(status.code(), Some(0), "stdin EOF exit: {status:?}");
    assert_runtime_files_removed(host.dir());
}
