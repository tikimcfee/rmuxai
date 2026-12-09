//! End-to-end CLI tests for `agent attach` against a scratch 1.9 `g3d-termd`
//! daemon (`tests/e2e/harness.rs` isolates each test in a private `G3D_TERMD_DIR`
//! and namespace). Zero sleeps: synchronization waits strictly on protocol
//! events (`EVENT owner`/`role`/`size`) and child process exit.

#[path = "e2e/harness.rs"]
mod harness;

use std::ffi::CStr;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread::JoinHandle;
use std::time::Duration;

use g3d::Client;
use g3d_wire::frame::ty;
use g3d_wire::{Event, Flow, ListReply, Mode, Op, Role, Subscribe, SubscribeReply, TermInfo};
use harness::Host;

fn socket_path(h: &Host) -> std::path::PathBuf {
    h.termd_dir().join(format!("termd-{}.sock", h.ns))
}

fn connect_termd(sock: &Path, client_name: &str) -> Client {
    let c = Client::connect(sock, client_name).expect("connect scratch termd");
    c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    c
}

fn daemon_has_1_9(c: &Client) -> bool {
    c.welcome.features.iter().any(|f| f == "take_if_vacant")
        && c.welcome.features.iter().any(|f| f == "transient_take")
        && c.welcome.features.iter().any(|f| f == "release")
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

/// Reads `EVENT` frames from `c` until `pred` returns `true` (blocking socket
/// reads bounded by `c`'s read timeout — no sleeps or polling).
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

/// A real PTY running a child `agent attach` process, draining PTY output on a
/// background thread so the child can never block writing `REPAINT`.
struct PtyChild {
    master: Option<File>,
    child: Child,
    first_output: std::sync::mpsc::Receiver<()>,
    drain: Option<JoinHandle<Vec<u8>>>,
}

impl PtyChild {
    fn spawn(mut cmd: Command, cols: u16, rows: u16) -> Self {
        // SAFETY: standard POSIX PTY setup with checked return codes and
        // O_CLOEXEC on both master and slave descriptors.
        let (master_fd, slave_fd) = unsafe {
            let m = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            assert!(
                m >= 0,
                "posix_openpt failed: {}",
                std::io::Error::last_os_error()
            );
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
            assert!(
                s >= 0,
                "open slave pty failed: {}",
                std::io::Error::last_os_error()
            );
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
        // SAFETY: async-signal-safe setsid + TIOCSCTTY in child before exec.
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
        let child = cmd.spawn().expect("spawn agent on PTY");

        let master = File::from(master_fd);
        let mut reader = master.try_clone().unwrap();
        let (first_tx, first_output) = std::sync::mpsc::channel();
        let drain = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let mut out = Vec::new();
            let mut signaled = false;
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        out.extend_from_slice(&buf[..n]);
                        if !signaled {
                            signaled = true;
                            let _ = first_tx.send(());
                        }
                    }
                }
            }
            out
        });

        Self {
            master: Some(master),
            child,
            first_output,
            drain: Some(drain),
        }
    }

    /// Waits for `g3d` to emit its first PTY output (`REPAINT`), which happens
    /// strictly after `tcsetattr(TCSAFLUSH, raw)` so subsequent detach chords
    /// can never be flushed or interpreted as cooked-mode `SIGQUIT`.
    fn wait_ready(&self) {
        self.first_output
            .recv_timeout(Duration::from_secs(10))
            .expect("timed out waiting for g3d initial REPAINT on PTY");
    }

    fn write_all(&mut self, data: &[u8]) {
        let m = self.master.as_mut().expect("PTY master open");
        m.write_all(data).expect("write to PTY master");
        m.flush().unwrap();
    }

    fn wait_exit(mut self) -> (i32, String) {
        let status = self.child.wait().expect("wait child");
        drop(self.master.take());
        let bytes = self
            .drain
            .take()
            .map(|h| h.join().unwrap_or_default())
            .unwrap_or_default();
        (
            status.code().unwrap_or(-1),
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }
}

impl Drop for PtyChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        drop(self.master.take());
        if let Some(h) = self.drain.take() {
            let _ = h.join();
        }
    }
}

// Test 1: default `agent attach` on 1.9 pre-checks ownership, refuses with exit
// 4 naming the owner + `--force`/`--no-take` hint (suppressed by `-q`), and
// leaves size & owner untouched.
#[test]
fn e2e_attach_owned_precheck_exits_4_with_hint_and_quiet_drops_hint() {
    require_termd!();
    let h = Host::new("workstation");
    h.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    let mut owner = connect_termd(&socket_path(&h), "wall-laptop");
    if !daemon_has_1_9(&owner) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.9");
        return;
    }
    subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

    let out = h.run(&["attach", "w"]);
    assert_eq!(out.code, 4, "expected exit 4 when owned: {out:?}");
    let err_pos = out
        .stderr
        .find("Error: w is owned by wall-laptop (durable)")
        .unwrap_or_else(|| panic!("stderr missing owner: {out:?}"));
    let hint_pos = out
        .stderr
        .find("hint: agent attach --force w")
        .unwrap_or_else(|| panic!("stderr missing --force hint: {out:?}"));
    assert!(
        err_pos < hint_pos,
        "owned error must print before hint: {out:?}"
    );
    assert!(
        out.stderr.contains("agent attach --no-take w"),
        "stderr missing --no-take hint: {out:?}"
    );

    let info = term_info(&mut owner, "agent-w");
    assert_eq!((info.cols, info.rows), (120, 40));
    assert_eq!(
        info.owner.as_ref().map(|o| o.client.as_str()),
        Some("wall-laptop")
    );

    // `-q` suppresses the hint while keeping exit 4 and the owner error.
    let quiet = h.run(&["attach", "-q", "w"]);
    assert_eq!(quiet.code, 4, "expected exit 4 under -q: {quiet:?}");
    assert!(
        quiet.stderr.contains("w is owned by wall-laptop (durable)"),
        "stderr missing owner under -q: {quiet:?}"
    );
    assert!(
        !quiet.stderr.contains("hint:"),
        "-q must suppress hint: {quiet:?}"
    );
}

// Test 2: `agent attach --force` takes a transient lease at the PTY's size and
// restores both the prior size and prior owner on clean `Ctrl-\ Ctrl-\` detach.
#[test]
fn e2e_attach_force_transient_lease_restores_size_and_owner_on_detach() {
    require_termd!();
    let h = Host::new("workstation");
    h.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    let mut owner = connect_termd(&socket_path(&h), "wall-laptop");
    if !daemon_has_1_9(&owner) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.9");
        return;
    }
    subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

    let mut pty = PtyChild::spawn(h.command(&["attach", "w", "--force"]), 60, 20);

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

    // Wait for g3d's initial REPAINT (strictly after raw-mode tcsetattr),
    // then clean detach with Ctrl-\ twice.
    pty.wait_ready();
    pty.write_all(b"\x1c\x1c");
    let (code, output) = pty.wait_exit();
    assert_eq!(code, 0, "clean detach must exit 0; pty output:\n{output}");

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

// Test 3: `--no-take` and `--watch` exit 0 cleanly without displacing an
// existing owner or resizing the terminal.
#[test]
fn e2e_attach_no_take_and_watch_preserve_owner() {
    require_termd!();
    let h = Host::new("workstation");
    h.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    let mut owner = connect_termd(&socket_path(&h), "wall-laptop");
    if !daemon_has_1_9(&owner) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.9");
        return;
    }
    subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

    for flag in ["--no-take", "--watch"] {
        let out = h.run(&["attach", "w", flag]);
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

// Test 4: default `agent attach` on a vacant terminal takes a transient lease
// and exits 3 when another client demotes it.
#[test]
fn e2e_attach_demotion_exits_3() {
    require_termd!();
    let h = Host::new("workstation");
    h.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    let sock = socket_path(&h);
    let mut watcher = connect_termd(&sock, "watcher");
    if !daemon_has_1_9(&watcher) {
        eprintln!("skipping: scratch g3d-termd predates protocol 1.9");
        return;
    }
    subscribe(&mut watcher, "agent-w", Role::Watch, None, None);

    let pty = PtyChild::spawn(h.command(&["attach", "w"]), 70, 22);

    // Wait for the transient lease to take effect and g3d to enter raw mode (zero sleeps).
    wait_event(
        &mut watcher,
        |ev| matches!(ev, Event::Owner { owner: Some(o), .. } if o.transient),
    );
    pty.wait_ready();

    // Another client takes durable ownership -> demotes `g3d` with exit 3.
    let mut taker = connect_termd(&sock, "wall-takeover");
    subscribe(&mut taker, "agent-w", Role::Own, Some(100), Some(30));

    let (code, output) = pty.wait_exit();
    assert_eq!(code, 3, "demotion must exit 3; pty output:\n{output}");
}

// Test 6: a pre-1.9 `g3d` binary (no `--restore`) falls back to durable
// `--take` and prints a stderr note that size/owner will not be restored.
#[test]
fn e2e_attach_old_g3d_falls_back_to_durable_take_with_note() {
    require_termd!();
    let h = Host::new("workstation");
    h.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    let fake_g3d = h.root.path().join("old-g3d");
    harness::write_script(
        &fake_g3d,
        "#!/bin/sh\n\
         for a in \"$@\"; do\n\
           case \"$a\" in\n\
             --restore|--if-vacant) exit 2;;\n\
           esac\n\
         done\n\
         printf 'ARGS:%s\\n' \"$*\"\n\
         exit 0\n",
    );

    let g3d_str = fake_g3d.to_string_lossy().into_owned();
    let out = h.run_with(&["attach", "w"], &[("G3D_BIN", g3d_str.as_str())], b"");
    assert_eq!(out.code, 0, "pre-1.9 g3d fallback failed: {out:?}");
    assert_eq!(
        out.stdout,
        format!("ARGS:--ns {} attach --take agent-w\n", h.ns),
        "unexpected argv for pre-1.9 g3d: {out:?}"
    );
    assert!(
        out.stderr.contains("predates --restore") && out.stderr.contains("will not be restored"),
        "missing restore-unavailable note: {out:?}"
    );

    // On an owned 1.9 terminal, even with a pre-1.9 g3d binary, plain
    // `agent attach` must refuse with exit 4 (never displacing the owner
    // durably), while `--force` falls back to durable `--take` with the note.
    let mut owner = connect_termd(&socket_path(&h), "wall-laptop");
    if daemon_has_1_9(&owner) {
        subscribe(&mut owner, "agent-w", Role::Own, Some(120), Some(40));

        let refused = h.run_with(&["attach", "w"], &[("G3D_BIN", g3d_str.as_str())], b"");
        assert_eq!(
            refused.code, 4,
            "old g3d on owned 1.9 terminal must refuse with exit 4: {refused:?}"
        );
        assert!(
            refused.stdout.is_empty(),
            "old g3d must not be exec'd when owned: {refused:?}"
        );
        let err_pos = refused
            .stderr
            .find("Error: w is owned by wall-laptop (durable)")
            .unwrap_or_else(|| panic!("missing owner error: {refused:?}"));
        let hint_pos = refused
            .stderr
            .find("hint: agent attach --force w")
            .unwrap_or_else(|| panic!("missing hint: {refused:?}"));
        assert!(err_pos < hint_pos, "Error must precede hint: {refused:?}");
        assert!(
            refused.stderr.contains("predates --restore")
                && refused.stderr.contains("will not be restored on detach"),
            "hint must note old g3d won't restore: {refused:?}"
        );

        let forced = h.run_with(
            &["attach", "w", "--force"],
            &[("G3D_BIN", g3d_str.as_str())],
            b"",
        );
        assert_eq!(forced.code, 0, "--force with old g3d failed: {forced:?}");
        assert_eq!(
            forced.stdout,
            format!("ARGS:--ns {} attach --take agent-w\n", h.ns),
            "unexpected argv for --force with old g3d: {forced:?}"
        );
        assert!(
            forced.stderr.contains("predates --restore")
                && forced.stderr.contains("will not be restored"),
            "missing restore-unavailable note under --force: {forced:?}"
        );
    }
}
