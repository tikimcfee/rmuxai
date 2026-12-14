//! End-to-end CLI tests for remote `agent attach name@host` and
//! `agent resume name@host --attach` over `<bus_dir>/stream.sock` with
//! `g3d --fd`, using isolated scratch `g3d-termd` daemons and scratch buses.
//!
//! Zero sleeps: synchronization waits strictly on protocol events
//! (`watch_links` NDJSON, `g3d-termd` `EVENT` frames, PTY output channels, and
//! child process exit).

#[path = "e2e/harness.rs"]
mod harness;

use std::ffi::CStr;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use g3d::Client;
use g3d_wire::frame::ty;
use g3d_wire::{Event, Flow, Kill, ListReply, Mode, Op, Role, Subscribe, SubscribeReply, TermInfo};
use harness::{Host, claude_transcript};

const EVENT_TIMEOUT: Duration = Duration::from_secs(20);

fn socket_path(h: &Host) -> PathBuf {
    h.termd_dir().join(format!("termd-{}.sock", h.ns))
}

fn stream_sock_path(h: &Host) -> PathBuf {
    h.data_dir().join("bus/stream.sock")
}

fn connect_termd(sock: &Path, client_name: &str) -> Client {
    let c = Client::connect(sock, client_name).expect("connect scratch termd");
    c.set_read_timeout(Some(EVENT_TIMEOUT)).unwrap();
    c
}

fn g3d_reconnect_notice_pos(s: &str) -> Option<usize> {
    s.find("connection lost; the caller may reconnect")
        .or_else(|| s.find("cannot reconnect over --fd"))
}

fn daemon_has_1_10(c: &Client) -> bool {
    c.welcome.features.iter().any(|f| f == "take_if_vacant")
        && c.welcome.features.iter().any(|f| f == "transient_take")
        && c.welcome.features.iter().any(|f| f == "release")
        && c.welcome.features.iter().any(|f| f == "state_table")
}

fn term_info(c: &mut Client, id: &str) -> TermInfo {
    let list: ListReply = c.request(Op::List).expect("list");
    list.terminals
        .into_iter()
        .find(|t| t.id == id)
        .unwrap_or_else(|| panic!("terminal {id:?} missing from Op::List"))
}

fn subscribe(
    c: &mut Client,
    id: &str,
    role: Role,
    cols: Option<u16>,
    rows: Option<u16>,
) -> SubscribeReply {
    c.request(Op::Subscribe(Subscribe {
        id: id.to_owned(),
        mode: Mode::None,
        role,
        history_rows: None,
        flow: Some(Flow::Lossy),
        cols,
        rows,
        if_vacant: None,
        transient: None,
        lease: None,
        viewport: None,
        state_events: None,
        suspended: None,
        last_created_at: None,
    }))
    .expect("subscribe")
}

fn wait_event(c: &mut Client, mut pred: impl FnMut(&Event) -> bool) {
    loop {
        let f = c.next_frame().expect("waiting for termd event");
        if f.ty != ty::EVENT {
            continue;
        }
        if let Ok(ev) = serde_json::from_slice::<Event>(&f.payload)
            && pred(&ev)
        {
            return;
        }
    }
}

/// Opens `watch_links` on `h`'s `<bus_dir>/stream.sock` and waits purely on
/// NDJSON socket events (zero sleeps) until `pred` matches.
fn wait_watch_links(h: &Host, mut pred: impl FnMut(&serde_json::Value) -> bool) {
    let sock = UnixStream::connect(stream_sock_path(h)).expect("connect stream.sock");
    sock.set_read_timeout(Some(EVENT_TIMEOUT)).unwrap();
    sock.set_write_timeout(Some(EVENT_TIMEOUT)).unwrap();
    let mut writer = sock.try_clone().unwrap();
    writer
        .write_all(b"{\"op\":\"watch_links\"}\n")
        .expect("write watch_links");
    let mut reader = BufReader::new(sock);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read watch_links line");
        assert!(
            n > 0,
            "stream.sock closed before expected watch_links event"
        );
        let v: serde_json::Value =
            serde_json::from_str(line.trim()).expect("valid watch_links json");
        if pred(&v) {
            return;
        }
    }
}

fn bus_init(h: &Host) -> String {
    h.install_busd();
    h.run(&["bus", "init"]).ok("bus init");
    h.data_dir()
        .join(format!("bus/{}.pub.json", h.name))
        .to_string_lossy()
        .into_owned()
}

fn bus_start(h: &Host, args: &[&str]) {
    let mut words = vec!["bus", "start"];
    words.extend_from_slice(args);
    let o = h.run(&words);
    h.bus_started.set(true);
    o.ok("bus start");
}

fn hub_bound_addr(hub: &Host) -> String {
    let o = hub
        .run(&["bus", "status", "--json"])
        .ok("bus status --json");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).expect("status json");
    let addr = v["hub_addr"].as_str().unwrap_or_default().to_string();
    assert!(
        addr.starts_with("127.0.0.1:") && !addr.ends_with(":0"),
        "expected bound 127.0.0.1:<port> hub_addr, got {v}"
    );
    addr
}

/// Links `laptop` directly to `hub` and waits event-driven on `laptop`'s
/// `watch_links` feed until `hub` reports `up: true` (both `alive` and
/// `serves/stream` live; zero sleeps).
fn link_direct(hub: &Host, laptop: &Host) {
    bus_init(hub);
    let lap_bundle = bus_init(laptop);
    hub.run(&["bus", "trust", &lap_bundle]).ok("hub bus trust");
    bus_start(hub, &["--listen", "127.0.0.1:0"]);
    let leaf_addr = hub_bound_addr(hub);
    let hub_bundle = hub
        .run(&["bus", "export", "--url", &format!("tls://{leaf_addr}")])
        .ok("hub bus export")
        .stdout;
    laptop
        .run_with(&["bus", "trust", "-"], &[], hub_bundle.as_bytes())
        .ok("laptop bus trust");
    bus_start(laptop, &[]);
    wait_watch_links(laptop, |v| {
        v["ev"] == "link" && v["host"] == hub.name && v["up"] == true
    });
}

/// Userspace TCP relay between two scratch buses so a test can drop and restore
/// the link cleanly (TCP FIN/RST, zero sleeps, no root/pf/nft required).
struct TcpRelay {
    listen_addr: SocketAddr,
    paused: Arc<(Mutex<bool>, Condvar)>,
    stop: Arc<AtomicBool>,
    active: Arc<Mutex<Vec<TcpStream>>>,
    thread: Option<JoinHandle<()>>,
}

impl TcpRelay {
    fn start(target: &str) -> Self {
        let ln = TcpListener::bind("127.0.0.1:0").expect("bind relay");
        let listen_addr = ln.local_addr().unwrap();
        let target = target.to_string();
        let paused = Arc::new((Mutex::new(false), Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let active: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));

        let paused_cl = Arc::clone(&paused);
        let stop_cl = Arc::clone(&stop);
        let active_cl = Arc::clone(&active);
        let thread = std::thread::spawn(move || {
            for incoming in ln.incoming() {
                if stop_cl.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(client) = incoming else {
                    break;
                };
                if *paused_cl.0.lock().unwrap() {
                    // Reject while cut so reconnect attempts fail cleanly until restore().
                    let _ = client.shutdown(Shutdown::Both);
                    drop(client);
                    continue;
                }
                let Ok(server) = TcpStream::connect(&target) else {
                    drop(client);
                    continue;
                };
                let c_rd = client.try_clone().unwrap();
                let c_wr = client.try_clone().unwrap();
                let s_rd = server.try_clone().unwrap();
                let s_wr = server.try_clone().unwrap();
                {
                    let mut list = active_cl.lock().unwrap();
                    list.push(client);
                    list.push(server);
                }
                std::thread::spawn(move || {
                    let mut r = c_rd;
                    let mut w = s_wr;
                    let _ = std::io::copy(&mut r, &mut w);
                    let _ = w.shutdown(Shutdown::Both);
                });
                std::thread::spawn(move || {
                    let mut r = s_rd;
                    let mut w = c_wr;
                    let _ = std::io::copy(&mut r, &mut w);
                    let _ = w.shutdown(Shutdown::Both);
                });
            }
        });
        Self {
            listen_addr,
            paused,
            stop,
            active,
            thread: Some(thread),
        }
    }

    fn cut(&self) {
        *self.paused.0.lock().unwrap() = true;
        let conns: Vec<TcpStream> = std::mem::take(&mut *self.active.lock().unwrap());
        for c in conns {
            let _ = c.shutdown(Shutdown::Both);
        }
    }

    fn restore(&self) {
        *self.paused.0.lock().unwrap() = false;
        self.paused.1.notify_all();
    }
}

impl Drop for TcpRelay {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.cut();
        let _ = TcpStream::connect(self.listen_addr);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Links `laptop` to `hub` through a controllable [`TcpRelay`].
fn link_via_relay(hub: &Host, laptop: &Host) -> TcpRelay {
    bus_init(hub);
    let lap_bundle = bus_init(laptop);
    hub.run(&["bus", "trust", &lap_bundle]).ok("hub bus trust");
    bus_start(hub, &["--listen", "127.0.0.1:0"]);
    let hub_addr = hub_bound_addr(hub);
    let relay = TcpRelay::start(&hub_addr);
    let hub_bundle = hub
        .run(&[
            "bus",
            "export",
            "--url",
            &format!("tls://{}", relay.listen_addr),
        ])
        .ok("hub bus export")
        .stdout;
    laptop
        .run_with(&["bus", "trust", "-"], &[], hub_bundle.as_bytes())
        .ok("laptop bus trust");
    bus_start(laptop, &[]);
    wait_watch_links(laptop, |v| {
        v["ev"] == "link" && v["host"] == hub.name && v["up"] == true
    });
    relay
}

/// Outcome of a bounded [`PtyChild::wait_exit`] call, including the exact
/// `ExitStatus` (code or terminating signal), the PTY's termios captured
/// immediately after the child exited while the master fd is still open, and
/// all PTY output collected.
struct PtyExit {
    status: ExitStatus,
    termios: Option<libc::termios>,
    output: String,
}

/// Real PTY running an `agent attach` or `agent resume --attach` child process
/// with event-driven output observation (zero sleeps).
struct PtyChild {
    master: Option<File>,
    child: Option<Child>,
    pid: i32,
    chunks: mpsc::Receiver<Vec<u8>>,
    collected: Vec<u8>,
    drain: Option<JoinHandle<()>>,
}

impl PtyChild {
    fn spawn(mut cmd: Command, cols: u16, rows: u16) -> Self {
        // SAFETY: POSIX PTY creation with checked return codes and FD_CLOEXEC.
        let (master_fd, slave_fd) = unsafe {
            let m = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            assert!(m >= 0, "posix_openpt: {}", std::io::Error::last_os_error());
            let master = OwnedFd::from_raw_fd(m);
            assert_eq!(
                libc::fcntl(master.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC),
                0
            );
            assert_eq!(libc::grantpt(master.as_raw_fd()), 0);
            assert_eq!(libc::unlockpt(master.as_raw_fd()), 0);
            let name_ptr = libc::ptsname(master.as_raw_fd());
            assert!(!name_ptr.is_null(), "ptsname returned null");
            let name = CStr::from_ptr(name_ptr).to_owned();
            let s = libc::open(
                name.as_ptr(),
                libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
            );
            assert!(s >= 0, "open slave: {}", std::io::Error::last_os_error());
            let slave = OwnedFd::from_raw_fd(s);
            let ws = libc::winsize {
                ws_row: rows,
                ws_col: cols,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            assert_eq!(libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &ws), 0);
            (master, slave)
        };

        let slave_in = slave_fd.try_clone().unwrap();
        let slave_out = slave_fd.try_clone().unwrap();
        cmd.stdin(Stdio::from(slave_in))
            .stdout(Stdio::from(slave_out))
            .stderr(Stdio::from(slave_fd));
        // SAFETY: async-signal-safe setsid + TIOCSCTTY before exec.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn().expect("spawn child on PTY");

        let master = File::from(master_fd);
        let mut reader = master.try_clone().unwrap();
        let (tx, chunks) = mpsc::channel();
        let drain = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = tx.send(buf[..n].to_vec());
                    }
                }
            }
        });

        let pid = child.id() as i32;
        Self {
            master: Some(master),
            child: Some(child),
            pid,
            chunks,
            collected: Vec::new(),
            drain: Some(drain),
        }
    }

    fn pid(&self) -> i32 {
        self.pid
    }

    fn master_termios(&self) -> Option<libc::termios> {
        let m = self.master.as_ref()?;
        // SAFETY: tcgetattr on owned open PTY master fd.
        unsafe {
            let mut t: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(m.as_raw_fd(), &mut t) == 0 {
                Some(t)
            } else {
                None
            }
        }
    }

    fn output_len(&self) -> usize {
        self.collected.len()
    }

    /// Blocks event-driven on PTY output chunks until `pred` matches the
    /// lossy UTF-8 text accumulated from byte offset `since`.
    fn wait_output_since(&mut self, since: usize, mut pred: impl FnMut(&str) -> bool) {
        loop {
            if self.collected.len() > since {
                let tail = String::from_utf8_lossy(&self.collected[since..]);
                if pred(&tail) {
                    return;
                }
            }
            let chunk = self.chunks.recv_timeout(EVENT_TIMEOUT).unwrap_or_else(|e| {
                panic!(
                    "timed out ({e}) waiting for PTY output (since={since}); collected:\n{}",
                    String::from_utf8_lossy(&self.collected)
                )
            });
            self.collected.extend_from_slice(&chunk);
        }
    }

    fn wait_ready(&mut self) {
        self.wait_output_since(0, |s| !s.is_empty());
    }

    fn write_all(&mut self, data: &[u8]) {
        let m = self.master.as_mut().expect("PTY master open");
        m.write_all(data).expect("write to PTY master");
        m.flush().unwrap();
    }

    /// Waits for the child to exit, bounded by [`EVENT_TIMEOUT`] (zero sleeps:
    /// blocks on `Child::wait` in a helper thread and aborts the child with
    /// `SIGKILL` if the guard expires). Captures the PTY's termios before
    /// closing the master fd so tests can verify terminal restoration.
    fn wait_exit(mut self) -> PtyExit {
        let mut child = self.child.take().expect("child already waited");
        let pid = self.pid;
        let (tx, rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let res = child.wait();
            let _ = tx.send(res);
        });
        let status = match rx.recv_timeout(EVENT_TIMEOUT) {
            Ok(res) => {
                let _ = waiter.join();
                res.expect("wait child")
            }
            Err(_) => {
                // SAFETY: terminating our own hung direct test child after timeout.
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
                let _ = waiter.join();
                drop(self.master.take());
                if let Some(h) = self.drain.take() {
                    let _ = h.join();
                }
                while let Ok(chunk) = self.chunks.try_recv() {
                    self.collected.extend_from_slice(&chunk);
                }
                panic!(
                    "timed out after {:?} waiting for child pid {pid} to exit; collected:\n{}",
                    EVENT_TIMEOUT,
                    String::from_utf8_lossy(&self.collected)
                );
            }
        };
        let termios = self.master_termios();
        drop(self.master.take());
        if let Some(h) = self.drain.take() {
            let _ = h.join();
        }
        while let Ok(chunk) = self.chunks.try_recv() {
            self.collected.extend_from_slice(&chunk);
        }
        PtyExit {
            status,
            termios,
            output: String::from_utf8_lossy(&self.collected).into_owned(),
        }
    }
}

impl Drop for PtyChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        drop(self.master.take());
        if let Some(h) = self.drain.take() {
            let _ = h.join();
        }
    }
}

/// Returns the single direct child PID of `parent_pid` (used to locate the
/// `g3d --fd` child spawned by `agent attach` once `g3d` is already live).
#[cfg(target_os = "linux")]
fn direct_child_pid(parent_pid: i32) -> i32 {
    let children_path = format!("/proc/{parent_pid}/task/{parent_pid}/children");
    if let Ok(text) = std::fs::read_to_string(&children_path)
        && let Some(pid) = text
            .split_whitespace()
            .filter_map(|s| s.parse::<i32>().ok())
            .next()
    {
        return pid;
    }
    for entry in std::fs::read_dir("/proc").expect("read /proc").flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        if let Some((_, rest)) = stat.rsplit_once(')') {
            let mut fields = rest.split_whitespace();
            let _state = fields.next();
            if let Some(ppid) = fields.next().and_then(|s| s.parse::<i32>().ok())
                && ppid == parent_pid
            {
                return pid;
            }
        }
    }
    panic!("no direct child process found for parent pid {parent_pid}");
}

#[cfg(not(target_os = "linux"))]
fn direct_child_pid(parent_pid: i32) -> i32 {
    let out = Command::new("ps")
        .args(["-eo", "pid=,ppid="])
        .output()
        .expect("run ps");
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let mut parts = line.split_whitespace();
        if let (Some(pid), Some(ppid)) = (
            parts.next().and_then(|s| s.parse::<i32>().ok()),
            parts.next().and_then(|s| s.parse::<i32>().ok()),
        ) && ppid == parent_pid
        {
            return pid;
        }
    }
    panic!("no direct child process found for parent pid {parent_pid}");
}

fn is_cooked_termios(t: &libc::termios) -> bool {
    (t.c_lflag & (libc::ICANON | libc::ECHO)) == (libc::ICANON | libc::ECHO)
}

fn run_termd_upgrade(h: &Host) {
    let g3d_bin = agent_termd::attach_binary("", "").expect("find g3d");
    let up = Command::new(&g3d_bin)
        .args(["--ns", &h.ns, "upgrade"])
        .env("G3D_TERMD_DIR", h.termd_dir())
        .env_remove("G3D_TERMD_SOCKET")
        .output()
        .expect("run g3d upgrade");
    assert!(
        up.status.success(),
        "g3d upgrade failed: {}",
        String::from_utf8_lossy(&up.stderr)
    );
}

fn setup_resumable_claude_agent(hub: &Host, name: &str) -> bool {
    hub.run(&["hooks", "install"]).ok("hooks install");
    hub.run(&["spawn", name, "--backend", "claude"])
        .ok("spawn claude");
    let sid = hub.state(name, "_session_id");
    assert!(!sid.is_empty(), "missing _session_id");

    let cwd = hub.work().to_string_lossy().into_owned();
    let project = cwd.replace(['/', '.', '_'], "-");
    let proj_dir = hub.claude_dir().join("projects").join(project);
    std::fs::create_dir_all(&proj_dir).unwrap();
    let transcript = proj_dir.join(format!("{sid}.jsonl"));
    std::fs::write(
        &transcript,
        claude_transcript(&sid, &cwd, "list files", "Done."),
    )
    .unwrap();
    let transcript_str = transcript.to_string_lossy().into_owned();

    let session = format!("agent-{name}");
    let mut watcher = connect_termd(&socket_path(hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        return false;
    }
    subscribe(&mut watcher, &session, Role::Watch, None, None);

    hub.run(&["state", "set", name, "_transcript", &transcript_str])
        .ok("state set _transcript");
    hub.run(&["report", "ended", "--as", name, "--end-reason", "quit"])
        .ok("report ended");
    let mut killer = connect_termd(&socket_path(hub), "killer");
    let _: serde_json::Value = killer
        .request(Op::Kill(Kill {
            id: session.clone(),
            signal: None,
        }))
        .expect("kill terminal");
    wait_event(&mut watcher, |ev| matches!(ev, Event::Closed { .. }));
    true
}

// 1. Remote PTY attach round-trip over stream.sock + g3d --fd:
//    person types a command, sees output, detaches with Ctrl-\ Ctrl-\,
//    and the remote terminal restores prior size and prior owner.
#[test]
fn e2e_remote_attach_pty_type_output_detach_restores_size_and_owner() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut owner = connect_termd(&socket_path(&hub), "wall-laptop");
    if !daemon_has_1_10(&owner) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub", "--force"]), 60, 20);

    let mut demoted = false;
    let mut shrunk = false;
    wait_event(&mut owner, |ev| {
        match ev {
            Event::Role {
                role: Role::Attach, ..
            } => demoted = true,
            Event::Size {
                cols: 60, rows: 20, ..
            } => shrunk = true,
            _ => {}
        }
        demoted && shrunk
    });

    pty.wait_ready();
    let mark = pty.output_len();
    pty.write_all(b"echo STREAM_ATTACH_OK_42\r");
    pty.wait_output_since(mark, |s| s.contains("STREAM_ATTACH_OK_42"));

    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach must exit 0; pty output:\n{}",
        exit.output
    );

    let mut reinstated = false;
    let mut restored = false;
    wait_event(&mut owner, |ev| {
        match ev {
            Event::Role {
                role: Role::Own, ..
            } => reinstated = true,
            Event::Size {
                cols: 120,
                rows: 40,
                ..
            } => restored = true,
            _ => {}
        }
        reinstated && restored
    });
}

// 2. Remote owner pre-check exits 4 with owner details + hint (-q drops hint),
//    and --no-take / --watch preserve owner and size over stream.sock.
#[test]
fn e2e_remote_attach_owner_precheck_exits_4_and_no_take_watch_preserve_owner() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut owner = connect_termd(&socket_path(&hub), "wall-laptop");
    if !daemon_has_1_10(&owner) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

    let out = laptop.run(&["attach", "w@hub"]);
    assert_eq!(out.code, 4, "expected exit 4 when owned: {out:?}");
    let err_pos = out
        .stderr
        .find("Error: w@hub is owned by wall-laptop (durable)")
        .unwrap_or_else(|| panic!("stderr missing owner: {out:?}"));
    let hint_pos = out
        .stderr
        .find("hint: agent attach --force w@hub")
        .unwrap_or_else(|| panic!("stderr missing --force hint: {out:?}"));
    assert!(err_pos < hint_pos, "Error must precede hint: {out:?}");
    assert!(
        out.stderr.contains("agent attach --no-take w@hub"),
        "stderr missing --no-take hint: {out:?}"
    );

    let info = term_info(&mut owner, "agent-w");
    assert_eq!((info.cols, info.rows), (120, 40));
    assert_eq!(
        info.owner.as_ref().map(|o| o.client.as_str()),
        Some("wall-laptop")
    );

    let quiet = laptop.run(&["attach", "-q", "w@hub"]);
    assert_eq!(quiet.code, 4, "expected exit 4 under -q: {quiet:?}");
    assert!(
        quiet
            .stderr
            .contains("w@hub is owned by wall-laptop (durable)"),
        "stderr missing owner under -q: {quiet:?}"
    );
    assert!(
        !quiet.stderr.contains("hint:"),
        "-q must suppress hint: {quiet:?}"
    );

    for flag in ["--no-take", "--watch"] {
        let out = laptop.run(&["attach", "w@hub", flag]);
        assert_eq!(out.code, 0, "{flag} must exit 0 on stdin EOF: {out:?}");
        let info = term_info(&mut owner, "agent-w");
        assert_eq!((info.cols, info.rows), (120, 40), "{flag} resized terminal");
        assert_eq!(
            info.owner.as_ref().map(|o| o.client.as_str()),
            Some("wall-laptop"),
            "{flag} changed owner"
        );
    }
}

// 3a. Remote g3d-termd upgrade during attach: g3d --fd exits 75, attach
//     immediately redials (link stayed up) into the upgraded brain, and
//     interactive typing + clean detach succeed.
#[test]
fn e2e_remote_attach_termd_upgrade_redials_and_reattaches() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    let gen1 = watcher.welcome.generation.unwrap_or(0);
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();
    let mark = pty.output_len();

    // Upgrade remote scratch termd in place while the bus link stays up.
    run_termd_upgrade(&hub);

    // Confirm upgraded brain generation and wait for redialed transient owner.
    let mut watcher2 = connect_termd(&socket_path(&hub), "watcher2");
    assert!(
        watcher2.welcome.generation.unwrap_or(0) > gen1,
        "expected generation > {gen1}, got {:?}",
        watcher2.welcome.generation
    );
    subscribe(&mut watcher2, "agent-w", Role::Watch, None, None);
    let already_owned = term_info(&mut watcher2, "agent-w")
        .owner
        .is_some_and(|o| o.transient);
    if !already_owned {
        wait_event(
            &mut watcher2,
            |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
        );
    }

    // Confirm exit-75 restart message arrived AND the fresh g3d emitted its
    // post-restart REPAINT (clear screen sequence after the restart notice).
    pty.wait_output_since(mark, |s| {
        g3d_reconnect_notice_pos(s).is_some_and(|pos| s[pos..].contains("\x1b[H\x1b[2J"))
    });

    let after_mark = pty.output_len();
    pty.write_all(b"echo AFTER_TERMD_UPGRADE_99\r");
    pty.wait_output_since(after_mark, |s| s.contains("AFTER_TERMD_UPGRADE_99"));

    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach after upgrade redial must exit 0; pty:\n{}",
        exit.output
    );
}

// 3b. Link drop and recovery during attach: cutting the bus link makes g3d --fd
//     exit 75, attach waits passively on watch_links (zero timers), restores on
//     link-up, and forwards SIGTERM cleanly to g3d when attached. Also verifies
//     SIGINT stops waiting while offline.
#[test]
fn e2e_remote_attach_link_drop_redials_on_watch_links_and_handles_signals() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    let relay = link_via_relay(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();
    let mark = pty.output_len();

    // Cut the bus link: g3d exits 75, attach enters watch_links wait.
    relay.cut();
    pty.wait_output_since(mark, |s| s.contains("waiting for hub link up"));
    let wait_mark = pty.output_len();

    // Restore link and trigger immediate probe so Zenoh reconnects without
    // backoff delay; watch_links emits up and attach redials.
    relay.restore();
    laptop.run(&["bus", "probe"]).ok("bus probe");

    let already_owned = term_info(&mut watcher, "agent-w")
        .owner
        .is_some_and(|o| o.transient);
    if !already_owned {
        wait_event(
            &mut watcher,
            |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
        );
    }
    pty.wait_output_since(wait_mark, |s| s.contains("\x1b[H\x1b[2J"));

    let io_mark = pty.output_len();
    pty.write_all(b"echo AFTER_LINK_RECOVERY_77\r");
    pty.wait_output_since(io_mark, |s| s.contains("AFTER_LINK_RECOVERY_77"));

    // Forwarding SIGTERM to `agent attach` cleanly detaches g3d (exit 0).
    // SAFETY: sending SIGTERM to our direct test child pid.
    unsafe {
        libc::kill(pty.pid(), libc::SIGTERM);
    }
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "SIGTERM forwarded to attached g3d must exit 0; status={:?}, pty:\n{}",
        exit.status,
        exit.output
    );

    // Second attach: cut link, take durable ownership from another client on
    // hub while offline, then restore link -> redial uses --if-vacant and exits
    // 4 with the --force/--no-take hint without stealing ownership.
    let mut pty_owned = PtyChild::spawn(laptop.command(&["attach", "w@hub", "--force"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty_owned.wait_ready();
    let mark_owned = pty_owned.output_len();
    relay.cut();
    pty_owned.wait_output_since(mark_owned, |s| s.contains("waiting for hub link up"));

    let mut other_owner = connect_termd(&socket_path(&hub), "wall-other");
    subscribe(&mut other_owner, "agent-w", Role::Own, Some(100), Some(30));

    relay.restore();
    laptop.run(&["bus", "probe"]).ok("bus probe owned redial");
    let exit_owned = pty_owned.wait_exit();
    assert_eq!(
        exit_owned.status.code(),
        Some(4),
        "redial after another client took ownership must exit 4 (never steal); pty:\n{}",
        exit_owned.output
    );
    assert!(
        exit_owned
            .output
            .contains("hint: agent attach --force w@hub"),
        "expected --force hint on exit-4 redial; pty:\n{}",
        exit_owned.output
    );
    let info = term_info(&mut other_owner, "agent-w");
    assert_eq!((info.cols, info.rows), (100, 30));
    assert_eq!(
        info.owner.as_ref().map(|o| o.client.as_str()),
        Some("wall-other")
    );
    drop(other_owner);

    // Third attach: cut link, then send SIGINT while waiting -> genuine SIGINT
    // signal death after cleanup (L6).
    let mut pty2 = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty2.wait_ready();
    let mark2 = pty2.output_len();
    relay.cut();
    pty2.wait_output_since(mark2, |s| s.contains("waiting for hub link up"));
    // SAFETY: sending SIGINT to our direct test child pid while waiting.
    unsafe {
        libc::kill(pty2.pid(), libc::SIGINT);
    }
    let exit2 = pty2.wait_exit();
    assert_eq!(
        exit2.status.signal(),
        Some(libc::SIGINT),
        "SIGINT while waiting must terminate by SIGINT; status={:?}, pty:\n{}",
        exit2.status,
        exit2.output
    );
}

// 4. Dial refusals & unlinked host:
//    - untrusted host -> clear "not linked on the bus" error (exit 1, no SSH)
//    - not_ready (remote bus serves list but omits `stream`) -> clear error (exit 1)
//    - trusted offline host -> clear offline error (exit 1)
#[test]
fn e2e_remote_attach_dial_refusals_and_unlinked_host() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    // 1. Unlinked host: clear bus error, exit 1.
    let unlinked = laptop.run(&["attach", "w@ghost"]);
    assert_eq!(unlinked.code, 1, "unlinked must exit 1: {unlinked:?}");
    assert!(
        unlinked
            .stderr
            .contains("ghost is not linked on the bus; link it with agent bus"),
        "unexpected unlinked stderr: {unlinked:?}"
    );

    // 2. not_ready: restart hub on its same bound port without `stream` in
    //    --remote-ops (keeps `fleet`), then wait event-driven on hub's
    //    watch_links for laptop to re-link (laptop still advertises stream).
    let hub_addr = hub_bound_addr(&hub);
    hub.run(&[
        "bus",
        "restart",
        "--listen",
        &hub_addr,
        "--remote-ops",
        "fleet,status",
    ])
    .ok("hub bus restart without stream");
    laptop.run(&["bus", "probe"]).ok("laptop bus probe");
    wait_watch_links(&hub, |v| {
        v["ev"] == "link" && v["host"] == "laptop" && v["up"] == true
    });
    // Confirm RPC + liveliness have propagated on laptop before testing dial.
    laptop.run(&["status", "w@hub"]).ok("status w@hub");
    let not_ready = laptop.run(&["attach", "w@hub"]);
    assert_eq!(not_ready.code, 1, "not_ready must exit 1: {not_ready:?}");
    assert!(
        not_ready
            .stderr
            .contains("hub is online on the bus but is not serving terminal streams"),
        "unexpected not_ready stderr: {not_ready:?}"
    );

    // 3. Trusted peer offline: stop hub's bus, wait for watch_links host_offline
    //    (or observe offline immediately after hub stops cleanly).
    hub.run(&["bus", "stop"]).ok("hub bus stop");
    hub.bus_started.set(false);
    // Probe laptop so half-open TCP drops immediately with zero lease wait.
    laptop.run(&["bus", "probe"]).ok("laptop bus probe offline");
    let offline = laptop.run(&["attach", "w@hub"]);
    assert_eq!(offline.code, 1, "offline must exit 1: {offline:?}");
    assert!(
        offline
            .stderr
            .contains("hub is not linked on the bus right now (trusted, but offline)"),
        "unexpected offline stderr: {offline:?}"
    );
}

// 5. Remote `agent resume name@host --attach`:
//    resumes ended remote agent over bus RPC, prints resumed summary, then
//    attaches over stream.sock in durable --take mode.
#[test]
fn e2e_remote_resume_attach_over_stream_sock() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    if !setup_resumable_claude_agent(&hub, "c") {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }

    // Resume from laptop with --attach on a 72x24 PTY.
    let mut pty = PtyChild::spawn(laptop.command(&["resume", "c@hub", "--attach"]), 72, 24);
    pty.wait_output_since(0, |s| {
        s.contains("Resumed agent c@hub (session agent-c, backend claude)")
            && s.contains("\x1b[H\x1b[2J")
    });

    // Verify durable ownership (!transient) and PTY size 72x24 on remote termd.
    let mut check = connect_termd(&socket_path(&hub), "check");
    let info = term_info(&mut check, "agent-c");
    assert_eq!((info.cols, info.rows), (72, 24));
    let owner = info.owner.expect("expected durable owner on resumed agent");
    assert!(
        !owner.transient,
        "resume --attach must take durable ownership, got {owner:?}"
    );

    let mark = pty.output_len();
    pty.write_all(b"echo REMOTE_RESUMED_OK_88\r");
    pty.wait_output_since(mark, |s| s.contains("REMOTE_RESUMED_OK_88"));

    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach after remote resume --attach must exit 0; pty:\n{}",
        exit.output
    );
}

// 6. Local bus restart path (L7): stopping laptop's own bus closes both the
//    active stream and watch_links (EOF -> bus_down), attach parks purely on
//    BusDirWatcher, and restarting laptop's bus reconnects watch_links and
//    redials seamlessly.
#[test]
fn e2e_remote_attach_local_bus_restart_reconnects_via_bus_dir_watcher() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();
    let mark = pty.output_len();

    // Stop the LOCAL bus on laptop: stream.sock closes -> watch_links EOF ->
    // attach parks on BusDirWatcher waiting for local bus restart.
    laptop.run(&["bus", "stop"]).ok("laptop bus stop");
    laptop.bus_started.set(false);
    pty.wait_output_since(mark, |s| {
        s.contains("bus_down") && s.contains("waiting for hub link up")
    });
    let wait_mark = pty.output_len();

    // Restart laptop's local bus -> BusDirWatcher fires -> watch_links
    // reconnects -> link up -> redial succeeds.
    bus_start(&laptop, &[]);
    pty.wait_output_since(wait_mark, |s| s.contains("\x1b[H\x1b[2J"));

    let io_mark = pty.output_len();
    pty.write_all(b"echo AFTER_LOCAL_BUS_RESTART_55\r");
    pty.wait_output_since(io_mark, |s| s.contains("AFTER_LOCAL_BUS_RESTART_55"));

    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach after local bus restart must exit 0; pty:\n{}",
        exit.output
    );
}

// 7. Durable (`resume --attach`) redial after both a bus link drop and a remote
//    g3d-termd upgrade (L7).
#[test]
fn e2e_remote_resume_attach_durable_redials_on_link_drop_and_termd_upgrade() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    let relay = link_via_relay(&hub, &laptop);

    if !setup_resumable_claude_agent(&hub, "c") {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }

    let mut pty = PtyChild::spawn(laptop.command(&["resume", "c@hub", "--attach"]), 72, 24);
    pty.wait_output_since(0, |s| {
        s.contains("Resumed agent c@hub (session agent-c, backend claude)")
            && s.contains("\x1b[H\x1b[2J")
    });

    // Drop and recover the bus link: durable resume --attach must wait on
    // watch_links and redial with --if-vacant, keeping durable ownership.
    let link_mark = pty.output_len();
    relay.cut();
    pty.wait_output_since(link_mark, |s| s.contains("waiting for hub link up"));
    let wait_mark = pty.output_len();

    relay.restore();
    laptop.run(&["bus", "probe"]).ok("bus probe durable");
    pty.wait_output_since(wait_mark, |s| s.contains("\x1b[H\x1b[2J"));

    let mut check = connect_termd(&socket_path(&hub), "check-link");
    let owner = term_info(&mut check, "agent-c")
        .owner
        .expect("durable owner after link redial");
    assert!(
        !owner.transient,
        "durable resume --attach redial must keep durable ownership, got {owner:?}"
    );
    drop(check);

    let io_mark = pty.output_len();
    pty.write_all(b"echo DURABLE_LINK_REDIAL_OK\r");
    pty.wait_output_since(io_mark, |s| s.contains("DURABLE_LINK_REDIAL_OK"));

    // Upgrade remote g3d-termd while durable resume --attach is active: must
    // immediately redial and stay interactive.
    let up_mark = pty.output_len();
    run_termd_upgrade(&hub);
    pty.wait_output_since(up_mark, |s| {
        g3d_reconnect_notice_pos(s).is_some_and(|pos| s[pos..].contains("\x1b[H\x1b[2J"))
    });

    let io_mark2 = pty.output_len();
    pty.write_all(b"echo DURABLE_UPGRADE_REDIAL_OK\r");
    pty.wait_output_since(io_mark2, |s| s.contains("DURABLE_UPGRADE_REDIAL_OK"));

    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach after durable redials must exit 0; pty:\n{}",
        exit.output
    );
}

// 8. g3d dying by a signal (SIGQUIT sent directly to child g3d): agent attach
//    restores saved cooked termios (L5) and terminates by SIGQUIT (L6).
#[test]
fn e2e_remote_attach_g3d_signal_death_restores_termios_and_exits_by_signal() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();

    // Confirm g3d actually put the PTY into raw mode before killing it.
    let raw = pty.master_termios().expect("master termios while attached");
    assert_eq!(
        raw.c_lflag & libc::ICANON,
        0,
        "expected g3d to put PTY in raw mode (ICANON=0)"
    );

    // Send SIGQUIT directly to the child `g3d` process (which does not catch
    // SIGQUIT, so g3d dies without running its own tty cleanup).
    let g3d_pid = direct_child_pid(pty.pid());
    // SAFETY: signaling the direct child g3d pid owned by our test process.
    unsafe {
        libc::kill(g3d_pid, libc::SIGQUIT);
    }

    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.signal(),
        Some(libc::SIGQUIT),
        "agent attach must exit by SIGQUIT after g3d dies by SIGQUIT; status={:?}, pty:\n{}",
        exit.status,
        exit.output
    );
    let restored = exit.termios.expect("master termios after g3d signal death");
    assert!(
        is_cooked_termios(&restored),
        "expected agent attach to restore cooked termios (ICANON|ECHO), got c_lflag={:#x}",
        restored.c_lflag
    );
}

// 9. SIGINT sent to `agent attach` while attached: forwarded to child g3d,
//    saved cooked termios restored (L5), and `agent attach` exits by SIGINT (L6).
#[test]
fn e2e_remote_attach_sigint_while_attached_restores_termios_and_exits_by_signal() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();

    let raw = pty.master_termios().expect("master termios while attached");
    assert_eq!(
        raw.c_lflag & libc::ICANON,
        0,
        "expected g3d to put PTY in raw mode (ICANON=0)"
    );

    // Send SIGINT to `agent attach` itself while g3d is attached.
    // SAFETY: sending SIGINT to our direct test child pid.
    unsafe {
        libc::kill(pty.pid(), libc::SIGINT);
    }

    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.signal(),
        Some(libc::SIGINT),
        "SIGINT while attached must terminate agent attach by SIGINT; status={:?}, pty:\n{}",
        exit.status,
        exit.output
    );
    let restored = exit.termios.expect("master termios after SIGINT");
    assert!(
        is_cooked_termios(&restored),
        "expected agent attach to restore cooked termios (ICANON|ECHO), got c_lflag={:#x}",
        restored.c_lflag
    );
}

// 10. Repeated remote g3d-termd upgrades within one link epoch:
//     - With a g3d binary advertising `fd_live_exit`, post-Live exit 75 resets
//       the immediate-redial bound so 5 consecutive upgrades (> MAX_IMMEDIATE_REDIALS)
//       all succeed interactively and clean detach exits 0.
//     - With an older g3d binary (predating `g3d capabilities --json`), falls
//       back to 3 immediate redials then exits 75 with cooked termios restored.
#[test]
fn e2e_remote_attach_repeated_upgrades_survive_with_live_exit_or_fallback_old_g3d() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    let mut watcher = connect_termd(&socket_path(&hub), "watcher");
    if !daemon_has_1_10(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let g3d_bin = agent_termd::attach_binary("", "").expect("resolve g3d binary");
    let has_live_exit = agent_termd::probe_g3d_fd_live_exit(&g3d_bin);

    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();

    if has_live_exit {
        // 5 consecutive upgrades on the same link epoch (> MAX_IMMEDIATE_REDIALS=3)
        // must all succeed without hitting any per-epoch cap.
        for i in 1..=5 {
            let mark = pty.output_len();
            run_termd_upgrade(&hub);
            pty.wait_output_since(mark, |s| {
                s.find("connection lost; the caller may reconnect")
                    .is_some_and(|pos| s[pos..].contains("\x1b[H\x1b[2J"))
            });
            let io_mark = pty.output_len();
            let token = format!("LIVE_UPGRADE_OK_{i}");
            pty.write_all(format!("echo {token}\r").as_bytes());
            pty.wait_output_since(io_mark, |s| s.contains(&token));
        }
        pty.write_all(b"\x1c\x1c");
        let exit = pty.wait_exit();
        assert_eq!(
            exit.status.code(),
            Some(0),
            "clean detach after 5 Live upgrades must exit 0; status={:?}, pty:\n{}",
            exit.status,
            exit.output
        );
        assert!(
            !exit.output.contains("cannot reconnect over --fd"),
            "new g3d must not print old wording; pty:\n{}",
            exit.output
        );
    } else {
        // Older g3d fallback: 3 upgrades succeed, 4th exits 75 with fallback message.
        for i in 1..=3 {
            let mark = pty.output_len();
            run_termd_upgrade(&hub);
            pty.wait_output_since(mark, |s| {
                g3d_reconnect_notice_pos(s).is_some_and(|pos| s[pos..].contains("\x1b[H\x1b[2J"))
            });
            let io_mark = pty.output_len();
            let token = format!("EPOCH_UPGRADE_OK_{i}");
            pty.write_all(format!("echo {token}\r").as_bytes());
            pty.wait_output_since(io_mark, |s| s.contains(&token));
        }
        run_termd_upgrade(&hub);
        let exit = pty.wait_exit();
        assert_eq!(
            exit.status.code(),
            Some(75),
            "4th upgrade on older g3d fallback must exit 75; status={:?}, pty:\n{}",
            exit.status,
            exit.output
        );
        assert!(
            exit.output.contains("immediate redial limit")
                && exit.output.contains("older g3d")
                && exit.output.contains("agent attach w@hub"),
            "expected older-g3d fallback exit-75 message; pty:\n{}",
            exit.output
        );
        let restored = exit.termios.expect("master termios after exit 75");
        assert!(
            is_cooked_termios(&restored),
            "expected cooked termios restored on exit 75, got c_lflag={:#x}",
            restored.c_lflag
        );
    }
}
