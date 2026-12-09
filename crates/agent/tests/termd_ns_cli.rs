//! End-to-end CLI tests for agents spawned in a non-default `--termd-ns`
//! namespace (friction #136): verifies that `status`, `list`, `fleet`, `send`,
//! `capture`, `attach` (local and remote over `stream.sock`), `resume` (local
//! and remote `--attach`), and `cleanup` (single name and `--ended`) all
//! resolve the agent's recorded namespace automatically without repeating
//! `--termd-ns`, and that `cleanup` kills only the agent's session while
//! leaving the namespace daemon running.
//!
//! Zero sleeps: synchronization waits strictly on protocol events
//! (`g3d-termd` `EVENT` and `OUTPUT` frames, `watch_links` NDJSON, PTY output
//! channels, and bounded child process exit).

#[path = "e2e/harness.rs"]
mod harness;

use std::ffi::CStr;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use g3d::Client;
use g3d_wire::frame::{self, ty};
use g3d_wire::{Event, Flow, Kill, ListReply, Mode, Op, Role, Subscribe, SubscribeReply, TermInfo};
use harness::{Host, claude_transcript};

const EVENT_TIMEOUT: Duration = Duration::from_secs(20);

fn ns_socket_path(h: &Host, ns: &str) -> PathBuf {
    h.termd_dir().join(format!("termd-{ns}.sock"))
}

fn stream_sock_path(h: &Host) -> PathBuf {
    h.data_dir().join("bus/stream.sock")
}

fn connect_termd(sock: &Path, client_name: &str) -> Client {
    let c = Client::connect(sock, client_name).expect("connect scratch termd");
    c.set_read_timeout(Some(EVENT_TIMEOUT)).unwrap();
    c
}

fn daemon_has_1_10(c: &Client) -> bool {
    c.welcome.features.iter().any(|f| f == "take_if_vacant")
        && c.welcome.features.iter().any(|f| f == "transient_take")
        && c.welcome.features.iter().any(|f| f == "release")
        && c.welcome.features.iter().any(|f| f == "state_table")
}

fn list_terminals(c: &mut Client) -> Vec<TermInfo> {
    let list: ListReply = c.request(Op::List).expect("list");
    list.terminals
}

fn term_info(c: &mut Client, id: &str) -> TermInfo {
    list_terminals(c)
        .into_iter()
        .find(|t| t.id == id)
        .unwrap_or_else(|| panic!("terminal {id:?} missing from Op::List"))
}

fn subscribe(c: &mut Client, id: &str, mode: Mode, role: Role) -> SubscribeReply {
    c.request(Op::Subscribe(Subscribe {
        id: id.to_owned(),
        mode,
        role,
        history_rows: Some(0),
        flow: Some(Flow::Lossy),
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

/// Reads raw `OUTPUT` frames from a `Mode::Raw` subscriber until accumulated
/// bytes contain `needle` (bounded by the socket read timeout; zero sleeps).
fn wait_raw_output(c: &mut Client, needle: &str) -> String {
    let mut buf = Vec::new();
    loop {
        let f = c.next_frame().expect("waiting for termd output");
        if f.ty != ty::OUTPUT || f.payload.len() < frame::OUTPUT_PREFIX {
            continue;
        }
        buf.extend_from_slice(&f.payload[frame::OUTPUT_PREFIX..]);
        let text = String::from_utf8_lossy(&buf);
        if text.contains(needle) {
            return text.into_owned();
        }
    }
}

fn kill_terminal_and_wait_closed(sock: &Path, session: &str) {
    let mut watcher = connect_termd(sock, "kill-watcher");
    subscribe(&mut watcher, session, Mode::None, Role::Watch);
    let mut killer = connect_termd(sock, "killer");
    let _: serde_json::Value = killer
        .request(Op::Kill(Kill {
            id: session.to_owned(),
            signal: None,
        }))
        .expect("kill terminal");
    wait_event(&mut watcher, |ev| matches!(ev, Event::Closed { .. }));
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

struct PtyExit {
    status: ExitStatus,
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

    fn output_len(&self) -> usize {
        self.collected.len()
    }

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
        drop(self.master.take());
        if let Some(h) = self.drain.take() {
            let _ = h.join();
        }
        while let Ok(chunk) = self.chunks.try_recv() {
            self.collected.extend_from_slice(&chunk);
        }
        PtyExit {
            status,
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

fn find_fleet_agent<'a>(
    fleet_json: &'a serde_json::Value,
    host: &str,
    name: &str,
) -> &'a serde_json::Value {
    let hosts = fleet_json["hosts"]
        .as_array()
        .expect("fleet json hosts array");
    let h = hosts
        .iter()
        .find(|h| h["host"].as_str() == Some(host))
        .unwrap_or_else(|| panic!("host {host:?} missing from fleet json: {fleet_json}"));
    h["agents"]
        .as_array()
        .expect("fleet host agents array")
        .iter()
        .find(|a| a["name"].as_str() == Some(name))
        .unwrap_or_else(|| panic!("agent {name:?} missing on host {host:?}: {fleet_json}"))
}

fn setup_resumable_claude_agent_in_ns(host: &Host, ns: &str, name: &str) -> bool {
    host.run(&["hooks", "install"]).ok("hooks install");
    host.run(&["--termd-ns", ns, "spawn", name, "--backend", "claude"])
        .ok("spawn claude in custom ns");
    let sid = host.state(name, "_session_id");
    assert!(!sid.is_empty(), "missing _session_id");

    let cwd = host.work().to_string_lossy().into_owned();
    let project = cwd.replace(['/', '.', '_'], "-");
    let proj_dir = host.claude_dir().join("projects").join(project);
    std::fs::create_dir_all(&proj_dir).unwrap();
    let transcript = proj_dir.join(format!("{sid}.jsonl"));
    std::fs::write(
        &transcript,
        claude_transcript(&sid, &cwd, "list files", "Done."),
    )
    .unwrap();
    let transcript_str = transcript.to_string_lossy().into_owned();

    let sock = ns_socket_path(host, ns);
    let check = connect_termd(&sock, "feature-check");
    if !daemon_has_1_10(&check) {
        return false;
    }
    drop(check);

    let session = format!("agent-{name}");
    host.run(&["state", "set", name, "_transcript", &transcript_str])
        .ok("state set _transcript");
    host.run(&["report", "ended", "--as", name, "--end-reason", "quit"])
        .ok("report ended");
    kill_terminal_and_wait_closed(&sock, &session);
    true
}

// 1. Local lifecycle on a non-default --termd-ns while the default ns is also
//    running: status, list, fleet, send, capture, attach, cleanup (single name
//    and --ended) all resolve the agent's stored namespace without repeating
//    --termd-ns, and cleanup leaves the non-default namespace daemon running.
#[test]
fn e2e_non_default_termd_ns_status_list_send_attach_cleanup() {
    require_termd!();
    let host = Host::new_isolated_termd("ns-host");
    let alt_ns = format!("{}-alt", host.ns);

    // Start the default namespace daemon too so lookups against the default ns
    // answer cleanly with only `agent-base` (the exact friction #136 setup).
    host.run(&["spawn", "base", "--backend", "shell"])
        .ok("spawn base in default ns");
    host.run(&[
        "--termd-ns",
        &alt_ns,
        "spawn",
        "custom",
        "--backend",
        "shell",
    ])
    .ok("spawn custom in alt ns");
    host.run(&[
        "--termd-ns",
        &alt_ns,
        "spawn",
        "keeper",
        "--backend",
        "shell",
    ])
    .ok("spawn keeper in alt ns");

    let alt_sock = ns_socket_path(&host, &alt_ns);
    let def_sock = ns_socket_path(&host, &host.ns);

    // Verify terminals actually live in their separate namespaces.
    let mut def_client = connect_termd(&def_sock, "check-def");
    let mut alt_client = connect_termd(&alt_sock, "check-alt");
    assert!(
        list_terminals(&mut def_client)
            .iter()
            .any(|t| t.id == "agent-base"),
        "agent-base missing from default ns"
    );
    assert!(
        !list_terminals(&mut def_client)
            .iter()
            .any(|t| t.id == "agent-custom"),
        "agent-custom unexpectedly created in default ns"
    );
    assert!(
        list_terminals(&mut alt_client)
            .iter()
            .any(|t| t.id == "agent-custom"),
        "agent-custom missing from alt ns"
    );

    // status (without --termd-ns): must NOT report ended (gone).
    let st = host.run(&["status", "custom", "-v"]).ok("status custom -v");
    assert!(
        !st.stdout.contains("ended") && !st.stdout.contains("gone"),
        "status custom falsely reported ended/gone:\n{}",
        st.stdout
    );

    // list and list --json (without --termd-ns).
    let list_txt = host.run(&["list"]).ok("list");
    let custom_line = list_txt
        .stdout
        .lines()
        .find(|l| l.contains("custom"))
        .unwrap_or_else(|| panic!("custom missing from agent list:\n{}", list_txt.stdout));
    assert!(
        !custom_line.contains("ended") && !custom_line.contains("gone"),
        "list line for custom falsely reported ended/gone: {custom_line}"
    );

    let list_json_out = host.run(&["list", "--json"]).ok("list --json");
    let list_json: serde_json::Value =
        serde_json::from_str(&list_json_out.stdout).expect("list --json valid");
    let custom_row = list_json
        .as_array()
        .expect("list json array")
        .iter()
        .find(|a| a["name"].as_str() == Some("custom"))
        .unwrap_or_else(|| panic!("custom missing from list --json: {list_json}"));
    assert_eq!(custom_row["status"].as_str(), Some("unknown"));
    assert!(
        custom_row.get("end_reason").is_none(),
        "custom should have no end_reason: {custom_row}"
    );

    // fleet --json (without --termd-ns): reports recorded namespace + attached.
    let fleet_out = host.run(&["fleet", "--json"]).ok("fleet --json");
    let fleet_json: serde_json::Value =
        serde_json::from_str(&fleet_out.stdout).expect("fleet --json valid");
    let fleet_custom = find_fleet_agent(&fleet_json, &host.name, "custom");
    assert_eq!(fleet_custom["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(fleet_custom["attached"].as_bool(), Some(true));
    let fleet_base = find_fleet_agent(&fleet_json, &host.name, "base");
    assert_eq!(fleet_base["namespace"].as_str(), Some(host.ns.as_str()));
    assert_eq!(fleet_base["attached"].as_bool(), Some(true));

    // manage view --json (without --termd-ns): AgentRow carries stored ns + attached.
    let manage_out = host
        .run(&["manage", "view", "--only", "agents", "--json"])
        .ok("manage view --json");
    let manage_json: serde_json::Value =
        serde_json::from_str(&manage_out.stdout).expect("manage view json");
    let manage_custom = find_fleet_agent(&manage_json, &host.name, "custom");
    assert_eq!(manage_custom["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(manage_custom["attached"].as_bool(), Some(true));

    // send + capture (without --termd-ns): synchronize strictly on OUTPUT frame.
    let mut raw_obs = connect_termd(&alt_sock, "raw-obs");
    subscribe(&mut raw_obs, "agent-custom", Mode::Raw, Role::Watch);
    let _: g3d_wire::Empty = raw_obs.request(Op::Ping).expect("ping raw-obs");
    let _ = raw_obs.take_backlog();

    // Leading `;` ends the `[from ...]` sender tag so sh runs the echo command
    // and only evaluated stdout contains `NS_SEND_136_OK`.
    host.run(&["send", "custom", "; echo NS_SEND_$((100+36))_OK"])
        .ok("send custom");
    wait_raw_output(&mut raw_obs, "NS_SEND_136_OK");
    drop(raw_obs);

    let cap = host.run(&["capture", "custom"]).ok("capture custom");
    assert!(
        cap.stdout.contains("NS_SEND_136_OK"),
        "capture custom missed sent output:\n{}",
        cap.stdout
    );

    // Local attach (without --termd-ns) over a real PTY.
    let mut attach_watcher = connect_termd(&alt_sock, "attach-watcher");
    if daemon_has_1_10(&attach_watcher) {
        subscribe(&mut attach_watcher, "agent-custom", Mode::None, Role::Watch);
        let mut pty = PtyChild::spawn(host.command(&["attach", "custom"]), 70, 22);
        wait_event(
            &mut attach_watcher,
            |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
        );
        pty.wait_ready();
        let mark = pty.output_len();
        pty.write_all(b"echo LOCAL_NS_ATTACH_$((100+36))\r");
        pty.wait_output_since(mark, |s| s.contains("LOCAL_NS_ATTACH_136"));
        pty.write_all(b"\x1c\x1c");
        let exit = pty.wait_exit();
        assert_eq!(
            exit.status.code(),
            Some(0),
            "clean detach from local non-default-ns attach must exit 0; pty:\n{}",
            exit.output
        );
    }

    // cleanup <name> (without --termd-ns): kills agent-custom in alt_ns,
    // removes record, and leaves the alt_ns daemon + agent-keeper running.
    let mut close_watcher = connect_termd(&alt_sock, "close-watcher");
    subscribe(&mut close_watcher, "agent-custom", Mode::None, Role::Watch);
    let cl = host.run(&["cleanup", "custom"]).ok("cleanup custom");
    assert!(
        cl.stdout.contains("cleaned up") && cl.stdout.contains("killed session agent-custom"),
        "unexpected cleanup stdout:\n{}",
        cl.stdout
    );
    wait_event(&mut close_watcher, |ev| matches!(ev, Event::Closed { .. }));
    drop(close_watcher);

    let mut after_cleanup = connect_termd(&alt_sock, "after-cleanup");
    let remaining = list_terminals(&mut after_cleanup);
    assert!(
        !remaining.iter().any(|t| t.id == "agent-custom"),
        "agent-custom survived cleanup in {alt_ns}: {remaining:?}"
    );
    assert!(
        remaining.iter().any(|t| t.id == "agent-keeper"),
        "cleanup stopped {alt_ns} daemon or killed sibling agent-keeper: {remaining:?}"
    );
    drop(after_cleanup);

    // cleanup --ended --dry-run and cleanup --ended (without --termd-ns).
    kill_terminal_and_wait_closed(&alt_sock, "agent-keeper");
    let st_gone = host
        .run(&["status", "keeper", "-v"])
        .ok("status keeper gone");
    assert!(
        st_gone.stdout.contains("ended") && st_gone.stdout.contains("gone"),
        "status keeper after kill should be ended (gone):\n{}",
        st_gone.stdout
    );

    let dry = host
        .run(&["cleanup", "--ended", "--dry-run"])
        .ok("cleanup --ended --dry-run");
    assert!(
        dry.stdout.contains("keeper")
            && dry.stdout.contains("gone")
            && dry.stdout.contains("already gone")
            && !dry.stdout.contains("base"),
        "unexpected cleanup --ended --dry-run output:\n{}",
        dry.stdout
    );

    let ended = host.run(&["cleanup", "--ended"]).ok("cleanup --ended");
    assert!(
        ended.stdout.contains("keeper") && ended.stdout.contains("cleaned up"),
        "unexpected cleanup --ended output:\n{}",
        ended.stdout
    );
    // Default-ns `base` must still be alive.
    let base_st = host.run(&["status", "base"]).ok("status base");
    assert!(
        !base_st.stdout.contains("ended"),
        "base unexpectedly ended:\n{}",
        base_st.stdout
    );
}

// 2. Local `agent resume` and `agent resume --attach` on a non-default
//    `--termd-ns` (without repeating `--termd-ns`): respawns in the recorded
//    namespace (not the default namespace) and preserves it on the record.
#[test]
fn e2e_non_default_termd_ns_local_resume_and_attach() {
    require_termd!();
    let host = Host::new_isolated_termd("ns-resume");
    let alt_ns = format!("{}-alt", host.ns);

    host.run(&["spawn", "base", "--backend", "shell"])
        .ok("spawn base in default ns");
    if !setup_resumable_claude_agent_in_ns(&host, &alt_ns, "c") {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }

    let alt_sock = ns_socket_path(&host, &alt_ns);
    let def_sock = ns_socket_path(&host, &host.ns);

    // Resume without --termd-ns: must relaunch in alt_ns, never in default ns.
    let res = host.run(&["resume", "c"]).ok("resume c");
    assert!(
        res.stdout
            .contains("Resumed agent c (session agent-c, backend claude)"),
        "unexpected resume output:\n{}",
        res.stdout
    );
    let mut alt_c = connect_termd(&alt_sock, "check-alt-resume");
    let mut def_c = connect_termd(&def_sock, "check-def-resume");
    assert!(
        list_terminals(&mut alt_c).iter().any(|t| t.id == "agent-c"),
        "resumed agent-c missing from {alt_ns}"
    );
    assert!(
        !list_terminals(&mut def_c).iter().any(|t| t.id == "agent-c"),
        "resumed agent-c landed in default ns {} instead of {alt_ns}",
        host.ns
    );
    drop(alt_c);
    drop(def_c);

    // Fleet row still reports alt_ns and attached == true after resume.
    let fleet_out = host
        .run(&["fleet", "--json"])
        .ok("fleet --json after resume");
    let fleet_json: serde_json::Value =
        serde_json::from_str(&fleet_out.stdout).expect("fleet json");
    let fc = find_fleet_agent(&fleet_json, &host.name, "c");
    assert_eq!(fc["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(fc["attached"].as_bool(), Some(true));

    // End it again and verify `agent resume c --attach` (without --termd-ns).
    host.run(&["report", "ended", "--as", "c", "--end-reason", "quit"])
        .ok("report ended second time");
    kill_terminal_and_wait_closed(&alt_sock, "agent-c");

    let mut pty = PtyChild::spawn(host.command(&["resume", "c", "--attach"]), 72, 24);
    pty.wait_output_since(0, |s| {
        s.contains("Resumed agent c (session agent-c, backend claude)")
            && s.contains("\x1b[H\x1b[2J")
    });

    let mut check_alt = connect_termd(&alt_sock, "check-resume-attach");
    let info = term_info(&mut check_alt, "agent-c");
    assert_eq!((info.cols, info.rows), (72, 24));
    let owner = info
        .owner
        .expect("expected durable owner after resume --attach");
    assert!(
        !owner.transient,
        "resume --attach must take durable ownership, got {owner:?}"
    );
    let mut check_def = connect_termd(&def_sock, "check-def-after-attach");
    assert!(
        !list_terminals(&mut check_def)
            .iter()
            .any(|t| t.id == "agent-c"),
        "resume --attach leaked agent-c into default ns"
    );

    let mark = pty.output_len();
    pty.write_all(b"echo LOCAL_NS_RESUME_$((40+2))\r");
    pty.wait_output_since(mark, |s| s.contains("LOCAL_NS_RESUME_42"));
    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach from local resume --attach must exit 0; pty:\n{}",
        exit.output
    );

    // End it a third time and verify `agent revive c --no-brief` (without
    // `--termd-ns`) also relaunches in `alt_ns` and preserves its namespace.
    host.run(&["report", "ended", "--as", "c", "--end-reason", "quit"])
        .ok("report ended third time");
    kill_terminal_and_wait_closed(&alt_sock, "agent-c");
    host.run(&["revive", "c", "--no-brief"]).ok("revive c");
    let mut rev_alt = connect_termd(&alt_sock, "check-alt-revive");
    let mut rev_def = connect_termd(&def_sock, "check-def-revive");
    assert!(
        list_terminals(&mut rev_alt)
            .iter()
            .any(|t| t.id == "agent-c"),
        "revived agent-c missing from {alt_ns}"
    );
    assert!(
        !list_terminals(&mut rev_def)
            .iter()
            .any(|t| t.id == "agent-c"),
        "revived agent-c leaked into default ns {}",
        host.ns
    );
    let fleet_after_rev = host
        .run(&["fleet", "--json"])
        .ok("fleet --json after revive");
    let fleet_rev_json: serde_json::Value =
        serde_json::from_str(&fleet_after_rev.stdout).expect("fleet json after revive");
    let fc_rev = find_fleet_agent(&fleet_rev_json, &host.name, "c");
    assert_eq!(fc_rev["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(fc_rev["attached"].as_bool(), Some(true));
}

// 3. Remote operations over the bus and `stream.sock` for agents in a
//    non-default `--termd-ns`: status, list, fleet, send, attach, cleanup, and
//    `resume name@host --attach`.
#[test]
fn e2e_non_default_termd_ns_remote_attach_resume_and_cleanup_over_bus() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link_direct(&hub, &laptop);

    let alt_ns = format!("{}-alt", hub.ns);
    hub.run(&["spawn", "base", "--backend", "shell"])
        .ok("spawn base on hub");
    hub.run(&["--termd-ns", &alt_ns, "spawn", "w", "--backend", "shell"])
        .ok("spawn w in alt ns on hub");

    let alt_sock = ns_socket_path(&hub, &alt_ns);
    let def_sock = ns_socket_path(&hub, &hub.ns);
    let feature_check = connect_termd(&alt_sock, "feature-check");
    if !daemon_has_1_10(&feature_check) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    drop(feature_check);

    // Remote status, list, and fleet from laptop.
    let st = laptop
        .run(&["status", "w@hub", "-v"])
        .ok("remote status w@hub");
    assert!(
        !st.stdout.contains("ended") && !st.stdout.contains("gone"),
        "remote status w@hub falsely reported ended/gone:\n{}",
        st.stdout
    );

    let list_out = laptop
        .run(&["list", "--host", "hub", "--json"])
        .ok("remote list --host hub --json");
    let list_json: serde_json::Value =
        serde_json::from_str(&list_out.stdout).expect("remote list json");
    let w_row = list_json
        .as_array()
        .expect("remote list array")
        .iter()
        .find(|a| a["name"].as_str() == Some("w"))
        .unwrap_or_else(|| panic!("w missing from remote list: {list_json}"));
    assert_eq!(w_row["status"].as_str(), Some("unknown"));

    let fleet_out = laptop
        .run(&["fleet", "--host", "hub", "--json"])
        .ok("remote fleet --host hub --json");
    let fleet_json: serde_json::Value =
        serde_json::from_str(&fleet_out.stdout).expect("remote fleet json");
    let fw = find_fleet_agent(&fleet_json, "hub", "w");
    assert_eq!(fw["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(fw["attached"].as_bool(), Some(true));

    let manage_out = laptop
        .run(&[
            "manage", "view", "--host", "hub", "--only", "agents", "--json",
        ])
        .ok("remote manage view --host hub --json");
    let manage_json: serde_json::Value =
        serde_json::from_str(&manage_out.stdout).expect("remote manage view json");
    let mw = find_fleet_agent(&manage_json, "hub", "w");
    assert_eq!(mw["namespace"].as_str(), Some(alt_ns.as_str()));
    assert_eq!(mw["attached"].as_bool(), Some(true));

    // Remote send + capture from laptop: synchronize strictly on raw OUTPUT frame.
    let mut raw_obs = connect_termd(&alt_sock, "remote-raw-obs");
    subscribe(&mut raw_obs, "agent-w", Mode::Raw, Role::Watch);
    let _: g3d_wire::Empty = raw_obs.request(Op::Ping).expect("ping raw-obs");
    let _ = raw_obs.take_backlog();

    // Leading `;` ends the `[from ...]` sender tag so sh runs the echo command
    // and only evaluated stdout contains `REMOTE_NS_SEND_136`.
    laptop
        .run(&["send", "w@hub", "; echo REMOTE_NS_SEND_$((100+36))"])
        .ok("remote send w@hub");
    wait_raw_output(&mut raw_obs, "REMOTE_NS_SEND_136");
    drop(raw_obs);

    let remote_cap = laptop.run(&["capture", "w@hub"]).ok("remote capture w@hub");
    assert!(
        remote_cap.stdout.contains("REMOTE_NS_SEND_136"),
        "remote capture w@hub missed sent output:\n{}",
        remote_cap.stdout
    );

    // Remote attach w@hub over stream.sock: must dial termd/<alt_ns>.
    let mut watcher = connect_termd(&alt_sock, "remote-attach-watcher");
    subscribe(&mut watcher, "agent-w", Mode::None, Role::Watch);
    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();
    let mark = pty.output_len();
    pty.write_all(b"echo REMOTE_NS_ATTACH_$((100+36))\r");
    pty.wait_output_since(mark, |s| s.contains("REMOTE_NS_ATTACH_136"));
    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach from remote non-default-ns attach must exit 0; pty:\n{}",
        exit.output
    );

    // Remote cleanup w@hub: kills agent-w in alt_ns, leaves alt_ns daemon up.
    let cl = laptop.run(&["cleanup", "w@hub"]).ok("remote cleanup w@hub");
    assert!(
        cl.stdout.contains("cleaned up"),
        "unexpected remote cleanup output:\n{}",
        cl.stdout
    );
    wait_event(&mut watcher, |ev| matches!(ev, Event::Closed { .. }));
    drop(watcher);
    let mut after_cl = connect_termd(&alt_sock, "after-remote-cleanup");
    assert!(
        !list_terminals(&mut after_cl)
            .iter()
            .any(|t| t.id == "agent-w"),
        "agent-w survived remote cleanup"
    );
    drop(after_cl);

    // Remote `agent resume c@hub --attach` for a claude agent in alt_ns.
    assert!(setup_resumable_claude_agent_in_ns(&hub, &alt_ns, "c"));
    let mut pty = PtyChild::spawn(laptop.command(&["resume", "c@hub", "--attach"]), 72, 24);
    pty.wait_output_since(0, |s| {
        s.contains("Resumed agent c@hub (session agent-c, backend claude)")
            && s.contains("\x1b[H\x1b[2J")
    });

    let mut check_alt = connect_termd(&alt_sock, "check-remote-resume");
    let info = term_info(&mut check_alt, "agent-c");
    assert_eq!((info.cols, info.rows), (72, 24));
    let owner = info
        .owner
        .expect("expected durable owner on remotely resumed agent");
    assert!(
        !owner.transient,
        "remote resume --attach must take durable ownership, got {owner:?}"
    );
    let mut check_def = connect_termd(&def_sock, "check-hub-def");
    assert!(
        !list_terminals(&mut check_def)
            .iter()
            .any(|t| t.id == "agent-c"),
        "remote resume leaked agent-c into hub's default ns"
    );

    let mark = pty.output_len();
    pty.write_all(b"echo REMOTE_NS_RESUME_$((40+2))\r");
    pty.wait_output_since(mark, |s| s.contains("REMOTE_NS_RESUME_42"));
    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "clean detach from remote resume --attach must exit 0; pty:\n{}",
        exit.output
    );
}

fn dial_stream_sock_expect_refused(laptop: &Host, target_host: &str, service: &str) {
    let sock = UnixStream::connect(stream_sock_path(laptop)).expect("connect laptop stream.sock");
    sock.set_read_timeout(Some(EVENT_TIMEOUT)).unwrap();
    sock.set_write_timeout(Some(EVENT_TIMEOUT)).unwrap();
    let mut writer = sock.try_clone().unwrap();
    let req = format!("{{\"op\":\"dial\",\"host\":\"{target_host}\",\"service\":\"{service}\"}}\n");
    writer.write_all(req.as_bytes()).expect("write stream open");
    let mut reader = BufReader::new(sock);
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read stream reply");
    assert!(n > 0, "stream.sock closed without reply for {service}");
    let v: serde_json::Value = serde_json::from_str(line.trim()).expect("valid stream reply json");
    assert_eq!(
        v["ok"].as_bool(),
        Some(false),
        "expected {service} refused, got {v}"
    );
    assert_eq!(
        v["code"].as_str(),
        Some("refused"),
        "expected code=refused for {service}, got {v}"
    );
}

// 4. B1 + M1 regression: legacy pre-migration rows (`agents.namespace == ""`)
//    running in `"agents"` MUST still resolve to `"agents"` — NEVER to a
//    caller's `--termd-ns alt` / `RMUXAI_TERMD_NS=alt` override — across
//    status, send, cleanup --ended --dry-run, resume, and export.
#[test]
fn e2e_legacy_empty_namespace_row_resolves_to_agents_under_caller_override() {
    require_termd!();
    let host = Host::new_isolated_termd("legacy-host");
    let agents_sock = ns_socket_path(&host, "agents");
    let alt_sock = ns_socket_path(&host, "alt");

    // Spawn two agents in the real default `"agents"` namespace and one in `"alt"`.
    host.run(&["hooks", "install"]).ok("hooks install");
    host.run(&[
        "--termd-ns",
        "agents",
        "spawn",
        "legacy",
        "--backend",
        "shell",
    ])
    .ok("spawn legacy in agents");
    host.run(&[
        "--termd-ns",
        "agents",
        "spawn",
        "legc",
        "--backend",
        "claude",
    ])
    .ok("spawn legc in agents");
    host.run(&["--termd-ns", "alt", "spawn", "helper", "--backend", "shell"])
        .ok("spawn helper in alt");

    // Set up transcript for `legc`.
    let sid = host.state("legc", "_session_id");
    assert!(!sid.is_empty(), "missing _session_id for legc");
    let cwd = host.work().to_string_lossy().into_owned();
    let project = cwd.replace(['/', '.', '_'], "-");
    let proj_dir = host.claude_dir().join("projects").join(project);
    std::fs::create_dir_all(&proj_dir).unwrap();
    let transcript = proj_dir.join(format!("{sid}.jsonl"));
    std::fs::write(&transcript, claude_transcript(&sid, &cwd, "hello", "Done.")).unwrap();
    host.run(&[
        "state",
        "set",
        "legc",
        "_transcript",
        &transcript.to_string_lossy(),
    ])
    .ok("state set legc _transcript");

    // Simulate pre-migration rows by clearing `agents.namespace` to `""`.
    {
        let db = host.data_dir().join("rmuxai.db");
        let store = agent_store::Store::open(db.to_string_lossy().as_ref()).unwrap();
        for name in ["legacy", "legc"] {
            let mut rec = store.get_agent(name).unwrap().unwrap();
            rec.namespace.clear();
            store.replace_agent(&rec).unwrap();
            assert_eq!(store.get_agent(name).unwrap().unwrap().namespace, "");
        }
    }

    // Query as a caller running with `--termd-ns alt` (as inside `helper`).
    // 1. status: `legacy` is alive in `"agents"`, NOT ended (gone).
    let st = host
        .run(&["--termd-ns", "alt", "status", "legacy", "-v"])
        .ok("status legacy under --termd-ns alt");
    assert!(
        !st.stdout.contains("ended") && !st.stdout.contains("gone"),
        "legacy row resolved to caller override alt instead of agents:\n{}",
        st.stdout
    );

    // 2. send: types into `agent-legacy` in `"agents"`, NOT `"alt"`.
    let mut raw_obs = connect_termd(&agents_sock, "legacy-raw-obs");
    subscribe(&mut raw_obs, "agent-legacy", Mode::Raw, Role::Watch);
    let _: g3d_wire::Empty = raw_obs.request(Op::Ping).expect("ping raw-obs");
    let _ = raw_obs.take_backlog();
    host.run(&[
        "--termd-ns",
        "alt",
        "send",
        "legacy",
        "; echo LEGACY_SEND_$((100+36))",
    ])
    .ok("send legacy under --termd-ns alt");
    wait_raw_output(&mut raw_obs, "LEGACY_SEND_136");
    drop(raw_obs);

    // 3. cleanup --ended --dry-run under `--termd-ns alt`: MUST NOT mark live
    //    `legacy` as ended!
    let dry = host
        .run(&["--termd-ns", "alt", "cleanup", "--ended", "--dry-run"])
        .ok("cleanup --ended --dry-run under --termd-ns alt");
    assert!(
        !dry.stdout.contains("legacy"),
        "cleanup --ended under --termd-ns alt tried to delete live legacy agent:\n{}",
        dry.stdout
    );

    // 4. manage view under `--termd-ns alt` (B1 + M1): reports both `legacy`
    //    (namespace="agents", attached=true) and `helper` (namespace="alt",
    //    attached=true).
    let mv = host
        .run(&[
            "--termd-ns",
            "alt",
            "manage",
            "view",
            "--local",
            "--only",
            "agents",
            "--json",
        ])
        .ok("manage view --json under --termd-ns alt");
    let snap: serde_json::Value = serde_json::from_str(&mv.stdout).expect("manage view json");
    let mv_agents = snap["hosts"][0]["agents"]
        .as_array()
        .expect("manage view agents array");
    let mv_legacy = mv_agents
        .iter()
        .find(|a| a["name"].as_str() == Some("legacy"))
        .unwrap_or_else(|| panic!("legacy missing from manage view: {snap}"));
    assert_eq!(mv_legacy["namespace"].as_str(), Some("agents"));
    assert_eq!(mv_legacy["attached"].as_bool(), Some(true));
    let mv_helper = mv_agents
        .iter()
        .find(|a| a["name"].as_str() == Some("helper"))
        .unwrap_or_else(|| panic!("helper missing from manage view: {snap}"));
    assert_eq!(mv_helper["namespace"].as_str(), Some("alt"));
    assert_eq!(mv_helper["attached"].as_bool(), Some(true));

    // 5. resume `legc` under `--termd-ns alt`: relaunches in `"agents"` (NEVER
    //    duplicating into `"alt"`) and persists `namespace = "agents"`.
    host.run(&["report", "ended", "--as", "legc", "--end-reason", "quit"])
        .ok("report ended legc");
    kill_terminal_and_wait_closed(&agents_sock, "agent-legc");
    host.run(&["--termd-ns", "alt", "resume", "legc"])
        .ok("resume legc under --termd-ns alt");

    let mut ag_c = connect_termd(&agents_sock, "check-agents-after-resume");
    let mut alt_c = connect_termd(&alt_sock, "check-alt-after-resume");
    assert!(
        list_terminals(&mut ag_c)
            .iter()
            .any(|t| t.id == "agent-legc"),
        "resumed legacy agent-legc missing from agents ns"
    );
    assert!(
        !list_terminals(&mut alt_c)
            .iter()
            .any(|t| t.id == "agent-legc"),
        "resumed legacy agent-legc leaked into caller override alt ns"
    );
    let db = host.data_dir().join("rmuxai.db");
    let store = agent_store::Store::open(db.to_string_lossy().as_ref()).unwrap();
    assert_eq!(
        store.get_agent("legc").unwrap().unwrap().namespace,
        "agents"
    );
}

// 5. B2 regression: when a host runs `--non-agent-namespaces off`, remote
//    `attach` to a stored non-default `--termd-ns` agent still succeeds, while
//    `default`, `wall`, and unrecorded non-agent namespaces remain refused.
#[test]
fn e2e_non_agent_namespaces_off_allows_stored_agent_ns_and_refuses_default_wall() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");

    bus_init(&hub);
    let lap_bundle = bus_init(&laptop);
    hub.run(&["bus", "trust", &lap_bundle]).ok("hub bus trust");
    bus_start(
        &hub,
        &["--listen", "127.0.0.1:0", "--non-agent-namespaces", "off"],
    );
    let leaf_addr = hub_bound_addr(&hub);
    let hub_bundle = hub
        .run(&["bus", "export", "--url", &format!("tls://{leaf_addr}")])
        .ok("hub bus export")
        .stdout;
    laptop
        .run_with(&["bus", "trust", "-"], &[], hub_bundle.as_bytes())
        .ok("laptop bus trust");
    bus_start(&laptop, &[]);
    wait_watch_links(&laptop, |v| {
        v["ev"] == "link" && v["host"] == hub.name && v["up"] == true
    });

    let alt_ns = format!("{}-team", hub.ns);
    hub.run(&["--termd-ns", &alt_ns, "spawn", "w", "--backend", "shell"])
        .ok("spawn w in team ns on hub");
    let alt_sock = ns_socket_path(&hub, &alt_ns);
    let feature_check = connect_termd(&alt_sock, "b2-feature-check");
    if !daemon_has_1_10(&feature_check) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.10");
        return;
    }
    drop(feature_check);

    // Remote attach w@hub MUST succeed even with `--non-agent-namespaces off`.
    let mut watcher = connect_termd(&alt_sock, "b2-attach-watcher");
    subscribe(&mut watcher, "agent-w", Mode::None, Role::Watch);
    let mut pty = PtyChild::spawn(laptop.command(&["attach", "w@hub"]), 70, 22);
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();
    let mark = pty.output_len();
    pty.write_all(b"echo B2_RESTRICTED_$((100+36))\r");
    pty.wait_output_since(mark, |s| s.contains("B2_RESTRICTED_136"));
    pty.write_all(b"\x1c\x1c");
    let exit = pty.wait_exit();
    assert_eq!(
        exit.status.code(),
        Some(0),
        "attach w@hub with --non-agent-namespaces off must exit 0; pty:\n{}",
        exit.output
    );

    // Reserved namespaces (`default`, `wall`) and unrecorded non-agent
    // namespaces remain unconditionally refused over stream.sock.
    dial_stream_sock_expect_refused(&laptop, "hub", "termd/default");
    dial_stream_sock_expect_refused(&laptop, "hub", "termd/wall");
    dial_stream_sock_expect_refused(&laptop, "hub", "termd/unrecorded-ns");

    // After `w` is cleaned up, `alt_ns` has no stored agent and must
    // immediately be refused over stream.sock (no stale allow).
    laptop.run(&["cleanup", "w@hub"]).ok("cleanup w@hub");
    wait_event(&mut watcher, |ev| matches!(ev, Event::Closed { .. }));
    drop(watcher);
    dial_stream_sock_expect_refused(&laptop, "hub", &format!("termd/{alt_ns}"));
}

// 6. M2 regression: `GoneWatchers` dynamically follows a non-default
//    `--termd-ns` when an agent spawns there after `bus start`, recording and
//    broadcasting `ended (gone)` (`TerminalClosed`) immediately on terminal
//    death without any status/list poll.
#[test]
fn e2e_gone_watcher_tracks_non_default_ns_events() {
    require_termd!();
    require_busd!();
    let host = Host::new_isolated_termd("gone-host");
    bus_init(&host);
    bus_start(&host, &[]);

    let alt_ns = format!("{}-dyn", host.ns);
    host.run(&["--termd-ns", &alt_ns, "spawn", "w", "--backend", "shell"])
        .ok("spawn w in dynamic non-default ns");
    let alt_sock = ns_socket_path(&host, &alt_ns);
    let check = connect_termd(&alt_sock, "gone-feature-check");
    if !check
        .welcome
        .features
        .iter()
        .any(|f| f == "terminals_follow")
    {
        eprintln!("skipping: scratch g3d-termd predates terminals_follow (1.8)");
        return;
    }
    drop(check);

    // Subscribe to status events for `w` via `agent events w --json`; wait on
    // its stderr "Watching" banner before killing the terminal (zero sleeps).
    let mut ev_child = host
        .command(&["events", "w", "--json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn agent events");
    let stderr = ev_child.stderr.take().unwrap();
    let stdout = ev_child.stdout.take().unwrap();

    let (ready_tx, ready_rx) = mpsc::channel();
    let err_thread = std::thread::spawn(move || {
        let mut r = BufReader::new(stderr);
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            if line.contains("Watching") {
                let _ = ready_tx.send(());
                break;
            }
            line.clear();
        }
    });
    ready_rx
        .recv_timeout(EVENT_TIMEOUT)
        .expect("agent events did not print Watching banner");

    let (ev_tx, ev_rx) = mpsc::channel();
    let out_thread = std::thread::spawn(move || {
        let mut r = BufReader::new(stdout);
        let mut line = String::new();
        while r.read_line(&mut line).unwrap_or(0) > 0 {
            let trimmed = line.trim().to_string();
            if !trimmed.is_empty() && ev_tx.send(trimmed).is_err() {
                break;
            }
            line.clear();
        }
    });

    // Kill `agent-w` in `alt_ns` directly (no status/list poll!).
    kill_terminal_and_wait_closed(&alt_sock, "agent-w");

    let mut saw_terminal_closed = false;
    let deadline = std::time::Instant::now() + EVENT_TIMEOUT;
    while let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) {
        let line = ev_rx
            .recv_timeout(rem)
            .expect("timed out waiting for GoneWatchers ended (gone) event on non-default ns");
        let v: serde_json::Value = serde_json::from_str(&line).expect("valid event json");
        if v["agent"].as_str() == Some("w")
            && v["status"].as_str() == Some("ended")
            && v["end_reason"].as_str() == Some("gone")
            && v["event"].as_str() == Some("TerminalClosed")
        {
            saw_terminal_closed = true;
            break;
        }
    }
    let _ = ev_child.kill();
    let _ = ev_child.wait();
    let _ = err_thread.join();
    let _ = out_thread.join();

    assert!(
        saw_terminal_closed,
        "did not observe TerminalClosed ended (gone) event for non-default ns agent"
    );
    assert_eq!(host.state("w", "_status"), "ended");
    assert_eq!(host.state("w", "_end_reason"), "gone");
    assert_eq!(host.state("w", "_event"), "TerminalClosed");
}
