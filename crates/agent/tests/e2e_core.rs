//! The built binary through the core loop, end to end, with the `shell`
//! backend: one scenario per test (tests/e2e/harness.rs says how each runs
//! isolated from the live system).

#[path = "e2e/harness.rs"]
mod harness;

use harness::Host;

/// Spawns a shell agent named name and waits for its shell to answer.
fn spawn_shell(h: &Host, name: &str) {
    let o = h.run(&["spawn", name, "--backend", "shell"]).ok("spawn");
    assert_eq!(
        o.stdout,
        format!(
            "Spawned agent {name} (session agent-{name}, backend shell).\nIt has no task yet: agent send {name} \"...\"\nIts status is unknown so far: agent wait {name} --for idle --timeout 1m waits until it's ready.\n"
        )
    );
    h.type_line(name, "echo ready-$((40+2))");
    h.wait_line(name, "ready-42");
}

// spawn, fleet, send, keys, logs --screen (and --raw), status (-v, --json),
// report, wait, logs, cleanup.
#[test]
fn e2e_shell_agent_core_loop() {
    require_termd!();
    let h = Host::new("hub");
    spawn_shell(&h, "w");

    let o = h.run(&["fleet", "--host", "hub", "--json"]).ok("fleet");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    let w = &v["hosts"][0]["agents"][0];
    assert_eq!(
        (&w["name"], &w["backend"], &w["session"]),
        (&"w".into(), &"shell".into(), &"agent-w".into()),
        "{}",
        o.stdout
    );

    // A person's message is tagged as theirs; the shell runs what follows.
    let o = h.run(&["send", "w", "; echo sent-$((40+2))"]).ok("send");
    assert_eq!(o.stdout, "Sent to w (its status is unknown).\n");
    let screen = h.wait_line("w", "sent-42");
    assert!(
        screen.contains("[from a person on hub] ; echo sent-$((40+2))"),
        "{screen}"
    );

    let o = h
        .run(&["keys", "agent-w", "echo keys-$((40+2))"])
        .ok("keys");
    assert_eq!(o.stdout, "Typed into session agent-w and pressed Enter.\n");
    h.wait_line("w", "keys-42");

    // keys --key sends a single g3d key chord (ctrl+c aborts a blocking command).
    h.type_line("w", "sleep 300; echo after-ctrlc-$((40+2))");
    let o = h
        .run(&["keys", "agent-w", "--key", "ctrl+c"])
        .ok("keys --key ctrl+c");
    assert_eq!(o.stdout, "Pressed ctrl+c in session agent-w.\n");
    h.type_line("w", "echo after-$((40+2))");
    h.wait_line("w", "after-42");

    let o = h
        .run(&["logs", "w", "--screen", "--lines", "50", "--raw"])
        .ok("logs --screen --raw");
    assert!(o.stdout.contains("after-42"), "{}", o.stdout);

    let o = h.run(&["status", "w", "-v"]).ok("status -v");
    assert_eq!(
        o.stdout,
        "w: unknown\n  means:  nothing reliable says yet (a CLI still starting, or a harness with no status of its own)\n  source: scrape\n"
    );
    assert_eq!(
        o.stderr,
        "hint: its backend doesn't report status and its screen matched no known prompt: agent logs w --screen shows the screen\n"
    );

    let o = h
        .run(&["report", "processing", "running tests", "--as", "w"])
        .ok("report");
    assert_eq!(o.stdout, "Reported w processing (running tests).\n");
    let o = h.run(&["status", "w", "--json"]).ok("status --json");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(
        (
            &v["agent"],
            &v["host"],
            &v["status"],
            &v["source"],
            &v["event"],
            &v["detail"]
        ),
        (
            &"w".into(),
            &"hub".into(),
            &"processing".into(),
            &"report".into(),
            &"report".into(),
            &"running tests".into()
        ),
        "{}",
        o.stdout
    );

    // wait: met at once; a timeout exits 2.
    let o = h.run(&["report", "idle", "--as", "w"]).ok("report idle");
    assert_eq!(o.stdout, "Reported w idle.\n");
    let o = h
        .run(&["wait", "w", "--for", "idle", "--timeout", "10s"])
        .ok("wait");
    assert_eq!(o.stdout, "w: idle\n");
    let o = h.run(&["wait", "w", "--for", "waiting", "--timeout", "1s"]);
    assert_eq!(o.code, 2, "{o:?}");
    assert_eq!(
        o.stderr,
        "Error: timed out after 1s waiting for w to be waiting (last status: idle)\n"
    );

    // logs: a shell agent keeps no transcript, so its terminal log.
    let o = h.run(&["logs", "w", "--lines", "20"]).ok("logs");
    assert!(o.stdout.contains("after-42"), "{}", o.stdout);
    assert_eq!(
        o.stderr,
        "hint: printing w's terminal log: no transcript recorded for it\n"
    );
    let o = h.run(&["transcript", "w"]);
    assert_eq!(o.code, 1);
    assert_eq!(
        o.stderr,
        "Error: agent w has no transcript yet: a claude or agy agent's hooks name it at its first prompt, and other backends keep none (agent logs w --terminal prints its terminal log)\n"
    );

    // Not idle, so cleanup kills the session after snapshotting its screen.
    // (An idle shell agent gets the shell's exit typed first, and if the pane
    // is gone before the snapshot, no log stays: the Go's Cleanup does the
    // same.)
    h.run(&["report", "processing", "--as", "w"]).ok("report");
    let o = h.run(&["cleanup", "w"]).ok("cleanup");
    assert_eq!(
        o.stdout,
        "cleaned up \"w\": killed session agent-w; removed its record, state, queued messages, and files; its log stays (agent logs w)\n"
    );
    let o = h.run(&["fleet", "--host", "hub", "--json"]).ok("fleet");
    assert!(!o.stdout.contains("\"agent-w\""), "{}", o.stdout);
    // The log outlives the agent.
    let o = h
        .run(&["logs", "w", "--lines", "50"])
        .ok("logs after cleanup");
    assert!(o.stdout.contains("after-42"), "{}", o.stdout);
}

// queue holds a message until a watcher delivers it; watch starts, says
// state set/get/list/clear, statuses, version.
#[test]
fn e2e_state_statuses_version() {
    require_termd!();
    let h = Host::new("hub");
    spawn_shell(&h, "w");

    let o = h
        .run(&["state", "set", "w", "progress", "3/5 files"])
        .ok("state set");
    assert_eq!(o.stdout, "Set w.progress = \"3/5 files\".\n");
    assert_eq!(
        h.run(&["state", "get", "w", "progress"]).stdout,
        "3/5 files\n"
    );
    let o = h
        .run(&["state", "get", "w", "progress", "--json"])
        .ok("state get --json");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(
        (&v["agent"], &v["key"], &v["value"]),
        (&"w".into(), &"progress".into(), &"3/5 files".into())
    );
    let o = h
        .run(&["state", "set", "w", "long", &"x".repeat(40)])
        .ok("state set long");
    assert_eq!(o.code, 0);
    let o = h.run(&["state", "list", "w"]).ok("state list");
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert_eq!(
        lines[0].split_whitespace().collect::<Vec<_>>(),
        ["KEY", "VALUE", "UPDATED"]
    );
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with("progress             3/5 files ")),
        "{}",
        o.stdout
    );
    // A long value is cut to fit its column.
    assert!(
        lines
            .iter()
            .any(|l| l.starts_with(&format!("long                 {}... ", "x".repeat(27)))),
        "{}",
        o.stdout
    );
    let o = h
        .run(&["state", "list", "w", "--json"])
        .ok("state list --json");
    let v: Vec<serde_json::Value> = serde_json::from_str(&o.stdout).unwrap();
    assert!(
        v.iter()
            .any(|e| e["key"] == "long" && e["value"] == "x".repeat(40)),
        "{}",
        o.stdout
    );

    let o = h.run(&["state", "clear", "w"]).ok("state clear");
    assert!(
        o.stdout.starts_with("Cleared 2 keys for agent w"),
        "{}",
        o.stdout
    );
    let o = h.run(&["state", "get", "w", "progress"]);
    assert_eq!((o.code, o.stdout.as_str()), (1, ""), "{o:?}");

    let o = h.run(&["version"]).ok("version");
    assert!(o.stdout.starts_with("agent "), "{}", o.stdout);
}

// cleanup --ended (--dry-run first) and fleet --host hub --json.
#[test]
fn e2e_cleanup_ended_and_fleet_view() {
    require_termd!();
    let h = Host::new("hub");
    spawn_shell(&h, "w");
    spawn_shell(&h, "done");

    let o = h
        .run(&["fleet", "--host", "hub", "--json"])
        .ok("fleet --json");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(v["hosts"][0]["host"], "hub", "{}", o.stdout);
    let agents = v["hosts"][0]["agents"].as_array().unwrap();
    let names: Vec<&str> = agents.iter().map(|a| a["name"].as_str().unwrap()).collect();
    assert_eq!(names.len(), 2, "{}", o.stdout);
    assert!(
        names.contains(&"w") && names.contains(&"done"),
        "{}",
        o.stdout
    );
    let w = agents.iter().find(|a| a["name"] == "w").unwrap();
    assert_eq!(
        (&w["backend"], &w["session"], &w["namespace"]),
        (
            &"shell".into(),
            &"agent-w".into(),
            &serde_json::Value::from(h.ns.as_str()),
        )
    );

    h.run(&["report", "ended", "--as", "done"])
        .ok("report ended");
    let o = h.run(&["status", "done"]).ok("status");
    assert!(o.stdout.starts_with("done: ended (quit)\n"), "{}", o.stdout);
    let o = h
        .run(&["cleanup", "--ended", "--dry-run"])
        .ok("cleanup --ended --dry-run");
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert!(
        lines[0].starts_with("would clean up \"done\": ended (quit) "),
        "{}",
        o.stdout
    );
    assert_eq!(
        lines[1], "  kills its session agent-done; no held messages",
        "{}",
        o.stdout
    );
    assert_eq!(
        lines[2], "Would clean up 1 ended agent; nothing changed (dry run).",
        "{}",
        o.stdout
    );
    let o = h.run(&["cleanup", "--ended"]).ok("cleanup --ended");
    assert_eq!(
        o.stdout,
        "cleaned up \"done\": killed session agent-done; removed its record, state, queued messages, and files; its log stays (agent logs done)\nCleaned up 1 ended agent.\n"
    );
    let o = h.run(&["fleet", "--host", "hub"]).ok("fleet");
    assert!(
        o.stdout.contains("w: ") && !o.stdout.contains("done"),
        "{}",
        o.stdout
    );
}

// friction add (exit 3 on a similar report), +1, list, show; history
// records it all.
#[test]
fn e2e_friction_task_history() {
    require_termd!();
    let h = Host::new("hub");
    let bus_dir = h.data_dir().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::write(
        bus_dir.join("settings.json"),
        r#"{"listen":"127.0.0.1:0","task_store":true,"remote_ops":["tasks"]}"#,
    )
    .unwrap();
    let o = h
        .run(&[
            "friction",
            "add",
            "logs can't show just one turn",
            "--kind",
            "missing",
        ])
        .ok("friction add");
    assert_eq!(o.stdout, "Filed report hub-t1 (missing).\n");
    let o = h.run(&[
        "friction",
        "add",
        "logs cannot show just one turn",
        "--kind",
        "missing",
    ]);
    assert_eq!(o.code, 3, "{o:?}");
    assert_eq!(
        o.stdout,
        "Similar reports:\n  hub-t1 missing logs can't show just one turn\n"
    );
    assert_eq!(
        o.stderr,
        "Error: not filed: it looks like hub-t1; if it's the same, agent friction +1 hub-t1 \"your note\"; if not, re-run with --new\n"
    );
    let o = h
        .run(&["friction", "+1", "hub-t1", "hit it again"])
        .ok("friction +1");
    assert!(
        o.stdout.starts_with("Voted on report hub-t1 (now +1)"),
        "{}",
        o.stdout
    );
    let o = h.run(&["friction", "list"]).ok("friction list");
    assert_eq!(
        o.stdout,
        "ID     HOST  AGE BY         SUMMARY\nhub-t1 hub   now person@hub logs can't show just one turn\n"
    );
    let o = h.run(&["friction", "show", "hub-t1"]).ok("friction show");
    assert!(
        o.stdout.starts_with(
            "hub-t1 missing, open, +1 (v1): logs can't show just one turn\nFiled by person@hub on hub, "
        ),
        "{}",
        o.stdout
    );
    assert!(o.stdout.contains(": hit it again\n"), "{}", o.stdout);

    let store = agent_store::Store::open(h.data_dir().join("rmuxai.db")).unwrap();
    let failed = store
        .list_commands(&agent_store::CommandFilter {
            failed: true,
            ..Default::default()
        })
        .unwrap();
    assert!(
        failed.iter().any(|r| r.exit_code == 3
            && r.args
                == [
                    "friction",
                    "add",
                    "logs cannot show just one turn",
                    "--kind",
                    "missing"
                ]
            && r.error.contains("not filed: it looks like hub-t1")),
        "{failed:?}"
    );
    let recs = store
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    let args: Vec<&str> = recs
        .iter()
        .filter_map(|r| r.args.first().map(String::as_str))
        .collect();
    assert!(
        args.iter().filter(|&&a| a == "friction").count() >= 5,
        "{args:?}"
    );
}

// attach hands the terminal to g3d, so it refuses what it can't open: an
// agent whose session is gone, and an agent on another host when no bus runs.
#[test]
fn e2e_attach_refusals() {
    require_termd!();
    let h = Host::new("hub");
    spawn_shell(&h, "w");
    h.type_line("w", "exit");
    harness::wait_for("agent-w session to exit", || {
        let o = h.run(&["status", "w"]);
        let gone = o.stdout.contains("ended");
        (o.stdout, gone)
    });
    let o = h.run(&["attach", "w"]);
    assert_eq!(o.code, 1, "{o:?}");
    assert!(
        o.stderr.starts_with("Error: w has ended")
            && o.stderr.ends_with(
                ": its session agent-w is gone, so there is nothing to attach to (agent logs w shows its last output)\n"
            ),
        "{}",
        o.stderr
    );
    let o = h.run(&["attach", "w@laptop"]);
    assert_eq!(o.code, 1, "{o:?}");
    assert!(
        o.stderr
            .contains("reaching agents on other hosts needs a running agent bus"),
        "{}",
        o.stderr
    );
}

// agent run from an agent's pane: the job is that agent's, and fleet lists
// it while it runs. The `agent` in the pane reaches the test's termd through
// the pane's own G3D_TERMD_SOCKET (agent_termd's guard).
#[test]
fn e2e_run_in_a_pane_shows_in_fleet() {
    use std::io::{Read as _, Write as _};
    use std::os::fd::AsRawFd as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    struct Fifo {
        path: PathBuf,
        file: std::fs::File,
    }
    impl Fifo {
        fn create(path: PathBuf) -> Self {
            let c = std::ffi::CString::new(path.to_str().expect("utf-8 fifo path")).unwrap();
            // SAFETY: `c` is a valid NUL-terminated path.
            let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
            assert_eq!(
                rc,
                0,
                "mkfifo({path:?}) failed: {}",
                std::io::Error::last_os_error()
            );
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&path)
                .unwrap();
            Self { path, file }
        }
        fn wait_ready(&mut self, timeout: Duration, what: &str, diag: impl FnOnce() -> String) {
            let deadline = Instant::now() + timeout;
            let fd = self.file.as_raw_fd();
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    panic!("timed out waiting for {what}; {}", diag());
                }
                let ms = rem.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: `pfd` holds an open fd owned by `self.file`.
                let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
                if rc < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    panic!("poll({what}) failed: {err}");
                }
                if rc == 0 {
                    panic!("timed out waiting for {what}; {}", diag());
                }
                let mut buf = [0u8; 64];
                match self.file.read(&mut buf) {
                    Ok(n) if n > 0 => return,
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(e) => panic!("read({what}) failed: {e}"),
                }
            }
        }
        fn signal(&mut self) {
            self.file.write_all(b"go\n").unwrap();
        }
    }

    require_termd!();
    let h = Host::new("hub");
    spawn_shell(&h, "w");
    let mut ready = Fifo::create(h.work().join("ready.fifo"));
    let mut gate = Fifo::create(h.work().join("gate.fifo"));
    let mut done = Fifo::create(h.work().join("done.fifo"));
    let script = h.work().join("slow.sh");
    std::fs::write(
        &script,
        format!(
            "printf 'ready\\n' > '{}'\nread _ < '{}'\necho slow-done-$((40+2))\n",
            ready.path.display(),
            gate.path.display(),
        ),
    )
    .unwrap();
    h.type_line(
        "w",
        &format!(
            "'{}' run --no-protect '{}' x; printf 'done\\n' > '{}'",
            h.bin.display(),
            script.display(),
            done.path.display(),
        ),
    );
    ready.wait_ready(Duration::from_secs(20), "slow.sh to start", || {
        format!("screen:\n{}\nfleet: {:?}", h.screen("w"), h.run(&["fleet"]))
    });
    let o = h.run(&["fleet"]).ok("fleet");
    eprintln!("agent fleet with a job running:\n{}", o.stdout);
    assert!(
        o.stdout.contains("  jobs:\n    #1 ") && o.stdout.contains("(by w"),
        "{}",
        o.stdout
    );
    gate.signal();
    done.wait_ready(Duration::from_secs(20), "agent run to finish", || {
        format!(
            "screen:\n{}\njobs: {:?}",
            h.screen("w"),
            h.run(&["run", "--list", "--all"])
        )
    });
    h.wait_line("w", "slow-done-42");
    let listed = h.run(&["run", "--list", "--all"]).ok("run --list --all");
    let row: Vec<&str> = listed
        .stdout
        .lines()
        .nth(1)
        .unwrap_or_default()
        .split_whitespace()
        .collect();
    assert!(
        row.len() > 6 && row[0] == "1" && row[4] == "0" && row[5] == "w",
        "{}",
        listed.stdout
    );
    assert!(listed.stdout.contains("/slow.sh x\n"), "{}", listed.stdout);
    let o = h.run(&["fleet"]).ok("fleet");
    assert!(!o.stdout.contains("jobs:"), "{}", o.stdout);
}
