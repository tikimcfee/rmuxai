//! The built binary, end to end: `agent run`, `agent task` and `agent history`
//! as a person or agent runs them. The data dir is the one beside the binary
//! (config: `<binary's dir>/.rmuxai`), so each test runs a hard link of the
//! binary (a copy, where linking fails) in a temp dir under /var/tmp, and that
//! dir's .rmuxai is the test's. The environment is cleared but for what a test
//! gives: PATH is a dir with only `sh` in it, so systemd-run (and systemctl) are
//! never found and no job touches the user's systemd; AGENT_HOST names the host.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

struct Bin {
    dir: tempfile::TempDir,
    bin: PathBuf,
    /// The environment every run gets beyond PATH, HOME and AGENT_HOST:
    /// with_systemd's way to the user's systemd.
    env: Vec<(String, String)>,
}

/// What a run printed and how it exited.
struct Out {
    code: i32,
    stdout: String,
    stderr: String,
}

impl Bin {
    fn new() -> Bin {
        // Kept under /var/tmp so hard_link(CARGO_BIN_EXE_agent, ...) stays on the
        // same filesystem as CARGO_TARGET_DIR instead of copying the debug binary.
        // Resolved: macOS's /var is a link to /private/var, and the agent names files by their
        // resolved paths, so a test that compares them starts from one (as on Linux, where /var/tmp
        // is no link).
        let dir = tempfile::Builder::new()
            .prefix("agent-cli-e2e-")
            .tempdir_in(std::fs::canonicalize("/var/tmp").expect("/var/tmp"))
            .unwrap();
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let bin = bin_dir.join("agent");
        let built = env!("CARGO_BIN_EXE_agent");
        if std::fs::hard_link(built, &bin).is_err() {
            std::fs::copy(built, &bin).unwrap();
        }
        agent_base::util::warm_up(&bin, &["--version"]);
        let path = dir.path().join("path");
        std::fs::create_dir_all(&path).unwrap();
        std::os::unix::fs::symlink("/bin/sh", path.join("sh")).unwrap();
        for d in ["work", "elsewhere", "home"] {
            std::fs::create_dir_all(dir.path().join(d)).unwrap();
        }
        Bin {
            dir,
            bin,
            env: Vec::new(),
        }
    }

    /// A Bin whose PATH has the real systemd-run and systemctl too, with the
    /// environment that reaches the user's systemd, where `systemd-run
    /// --user --scope` works; None elsewhere. Jobs then run in real user
    /// scopes (named for this temp store); --no-protect keeps every run off
    /// the live g3d-termd units.
    fn with_systemd() -> Option<Bin> {
        let mut b = Bin::new();
        for k in ["XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"] {
            if let Ok(v) = std::env::var(k) {
                b.env.push((k.to_string(), v));
            }
        }
        let path = b.dir.path().join("path");
        for tool in ["systemd-run", "systemctl"] {
            let found = ["/usr/bin", "/bin", "/usr/local/bin"]
                .iter()
                .map(|d| Path::new(d).join(tool))
                .find(|p| p.is_file())?;
            std::os::unix::fs::symlink(found, path.join(tool)).unwrap();
        }
        let ok = Command::new(path.join("systemd-run"))
            .args([
                "--user",
                "--scope",
                "--quiet",
                "--collect",
                "--",
                "/bin/sh",
                "-c",
                ":",
            ])
            .env_clear()
            .env("PATH", &path)
            .envs(b.env.iter().map(|(k, v)| (k, v)))
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if !ok {
            eprintln!("binary: systemd-run --user --scope doesn't work here; scope tests skipped");
        }
        ok.then_some(b)
    }

    /// The system's program name, linked into the PATH dir.
    fn link(&self, name: &str) {
        let found = ["/usr/bin", "/bin"]
            .iter()
            .map(|d| Path::new(d).join(name))
            .find(|p| p.is_file())
            .unwrap_or_else(|| panic!("no {name} in /usr/bin or /bin"));
        std::os::unix::fs::symlink(found, self.dir.path().join("path").join(name)).unwrap();
    }

    /// A program in the PATH dir (a fake systemd-run, say).
    #[cfg(target_os = "linux")] // its one user, the failing systemd-run test, is Linux's
    fn tool(&self, name: &str, body: &str) {
        let p = self.dir.path().join("path").join(name);
        agent_base::util::write_exec_script(&p, body, 0o755).unwrap();
    }

    /// The command for agent with these words in cwd, as run_as runs it.
    fn command(&self, cwd: &Path, env: &[(&str, &str)], words: &[&str]) -> Command {
        let mut c = Command::new(&self.bin);
        c.args(words)
            .current_dir(cwd)
            .env_clear()
            .env("PATH", self.dir.path().join("path"))
            .env("HOME", self.dir.path().join("home"))
            .env("AGENT_HOST", "hub")
            .envs(self.env.iter().map(|(k, v)| (k, v)))
            .envs(env.iter().copied());
        c
    }

    fn work(&self) -> PathBuf {
        self.dir.path().join("work")
    }

    fn data_dir(&self) -> PathBuf {
        self.dir.path().join("bin/.rmuxai")
    }

    /// Runs agent with these words in work/, as a person (no AGENT_NAME).
    fn run(&self, words: &[&str]) -> Out {
        self.run_as(&self.work(), &[], words)
    }

    fn run_as(&self, cwd: &Path, env: &[(&str, &str)], words: &[&str]) -> Out {
        let out = self
            .command(cwd, env, words)
            .output()
            .expect("running agent");
        Out {
            code: out.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    /// A script in work/.
    fn script(&self, name: &str, body: &str, exec: bool) -> String {
        let p = self.work().join(name);
        if exec {
            agent_base::util::write_exec_script(&p, body, 0o755).unwrap();
        } else {
            std::fs::write(&p, body).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        p.to_string_lossy().into_owned()
    }
}

/// Why a job runs without a scope here: on Linux the test's PATH has no systemd-run; macOS has
/// no systemd at all, and agent run doesn't look for one.
fn no_scope() -> String {
    if cfg!(target_os = "linux") {
        "systemd-run can't be run (no such file or directory)".to_string()
    } else {
        format!("{}: no systemd", std::env::consts::OS)
    }
}

#[test]
fn run_records_jobs_and_exits_with_their_code() {
    let b = Bin::new();
    b.script(
        "ok.sh",
        "echo \"ok: $*\"\necho \"tmp=$TMPDIR jobs=$CARGO_BUILD_JOBS\"\n",
        false,
    );
    b.script("fail.sh", "#!/bin/sh\nexit 3\n", true);

    // Everything after the script is its own, flags included.
    let o = b.run(&["run", "--no-protect", "ok.sh", "a", "--b", "-q", "--list"]);
    assert_eq!(o.code, 0, "stderr: {}", o.stderr);
    assert_eq!(o.stdout, "ok: a --b -q --list\ntmp= jobs=12\n");
    assert_eq!(
        o.stderr,
        format!(
            "agent run: {}; job 1 runs without memory limits\n",
            no_scope()
        )
    );
    assert!(
        b.data_dir().join("rmuxai.db").is_file(),
        "the store is beside the binary"
    );

    let o = b.run(&["run", "--no-protect", "fail.sh"]);
    assert_eq!(o.code, 3);
    assert!(
        o.stderr
            .ends_with("Error: job 2 (fail.sh) exited 3 (agent run --show 2 has its record)\n"),
        "{}",
        o.stderr
    );

    let o = b.run_as(
        &b.work(),
        &[("AGENT_NAME", "lead")],
        &["run", "--no-protect", "ok.sh"],
    );
    assert_eq!(o.code, 0, "{}", o.stderr);

    let o = b.run(&["run", "--list"]);
    assert_eq!(
        o.stdout,
        "No jobs running (agent run --list --all shows finished ones too).\n"
    );
    let o = b.run(&["run", "--list", "--all"]);
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert_eq!(lines.len(), 4, "{}", o.stdout);
    let cols = |l: &str| l.split_whitespace().map(str::to_string).collect::<Vec<_>>();
    assert_eq!(
        cols(lines[0]),
        ["ID", "STARTED", "TOOK", "EXIT", "BY", "SCRIPT"]
    );
    // ID, date, time, took, exit, by, script...
    let row = |i: usize| {
        let c = cols(lines[i]);
        (c[0].clone(), c[4].clone(), c[5].clone(), c[6..].join(" "))
    };
    assert_eq!(
        row(1),
        (
            "1".into(),
            "0".into(),
            "user".into(),
            "ok.sh a --b -q --list".into()
        )
    );
    assert_eq!(
        row(2),
        ("2".into(), "3".into(), "user".into(), "fail.sh".into())
    );
    assert_eq!(
        row(3),
        ("3".into(), "0".into(), "lead".into(), "ok.sh".into())
    );

    let o = b.run(&["run", "--show", "2"]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    let work = b.work().to_string_lossy().into_owned();
    for want in [
        "Job 2: fail.sh\n".to_string(),
        "Status:   exited 3 after 0s\n".to_string(),
        format!(" by user on hub, in {work}\n"),
        format!("Ran:      {work}/fail.sh\n"),
        "Scope:    none (no memory limits)\n".to_string(),
        format!("Note:     {}: ran plainly, no memory limits\n", no_scope()),
        "Script:\n#!/bin/sh\nexit 3\n".to_string(),
    ] {
        assert!(
            o.stdout.contains(&want),
            "--show lacks {want:?}:\n{}",
            o.stdout
        );
    }
    let o = b.run(&["run", "--show", "2", "--json"]);
    let job: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(job["exit_code"], 3);
    assert_eq!(job["by"], "user");
    assert_eq!(job["host"], "hub");
    assert_eq!(job["unit"], "");
    assert_eq!(job["ran"], format!("{work}/fail.sh"));
    assert_eq!(job["not_run"], false);
    assert!(
        job["ended_at"].is_string() && job["found_gone_at"].is_null(),
        "{job}"
    );
    let o = b.run(&["run", "--list", "--all", "--json"]);
    let jobs: Vec<serde_json::Value> = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(jobs.len(), 3);
    assert_eq!(
        jobs[0]["args"],
        serde_json::json!(["a", "--b", "-q", "--list"])
    );

    let o = b.run(&["run", "--show", "9"]);
    assert_eq!(o.code, 1);
    assert_eq!(
        o.stderr,
        "Error: no job 9 (agent run --list --all lists them)\n"
    );
    let o = b.run(&["run", "--no-protect", "nope.sh"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .starts_with("Error: no script \"nope.sh\": not a file in "),
        "{}",
        o.stderr
    );

    // The runs are in the command log, with the job's exit code.
    let store = agent_store::Store::open(b.data_dir().join("rmuxai.db")).unwrap();
    let failed = store
        .list_commands(&agent_store::CommandFilter {
            failed: true,
            ..Default::default()
        })
        .unwrap();
    assert!(
        failed.iter().any(|r| r.exit_code == 3
            && r.args == ["run", "--no-protect", "fail.sh"]
            && r.error.contains("job 2 (fail.sh) exited 3")),
        "{failed:?}"
    );
}

#[test]
fn run_slot_cli_waits_for_holder_and_rejects_unknown() {
    use std::io::BufRead as _;

    let b = Bin::new();
    std::fs::create_dir_all(b.data_dir()).unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"run":{"slots":{"heavy":1}}}"#,
    )
    .unwrap();

    b.script("first.sh", "echo 1-start >> order.log\nprintf 'ready\\n' > ready.fifo\nread _ < release.fifo\necho 1-end >> order.log\n", true);
    b.script(
        "second.sh",
        "echo 2-start >> order.log\necho 2-end >> order.log\n",
        true,
    );

    // Unknown slot fails fast naming configured slots, config key, and resolved config path.
    let cfg_path = b.data_dir().join("config.json");
    let bad = b.run(&["run", "--no-protect", "--slot", "nope", "second.sh"]);
    assert_eq!(bad.code, 1);
    assert!(
        bad.stderr.contains("unknown run slot \"nope\"")
            && bad.stderr.contains("heavy=1")
            && bad.stderr.contains("run.slots.nope")
            && bad.stderr.contains(&cfg_path.display().to_string()),
        "unexpected unknown-slot stderr: {}",
        bad.stderr
    );

    // Unknown slot with --task also fails fast before touching the task store.
    let bad_task = b.run(&[
        "run",
        "--no-protect",
        "--slot",
        "nope",
        "--task",
        "hub-t1",
        "second.sh",
    ]);
    assert_eq!(bad_task.code, 1);
    assert!(
        bad_task.stderr.contains("unknown run slot \"nope\""),
        "unexpected --task unknown-slot stderr: {}",
        bad_task.stderr
    );

    // --slot is rejected with --list.
    let bad_list = b.run(&["run", "--slot", "heavy", "--list"]);
    assert_eq!(bad_list.code, 1);
    assert!(
        bad_list
            .stderr
            .contains("--slot goes with running a script"),
        "unexpected --slot --list stderr: {}",
        bad_list.stderr
    );

    // Two real `agent run --slot heavy` subprocesses contend on slot 1/1.
    let ready_fifo = b.work().join("ready.fifo");
    let release_fifo = b.work().join("release.fifo");
    for f in [&ready_fifo, &release_fifo] {
        let c = std::ffi::CString::new(f.to_str().unwrap()).unwrap();
        // SAFETY: valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    }

    let c1 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "first.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid1 = c1.id();

    // Wait until child 1 is inside `first.sh` (holding slot 1/1 with job 1).
    assert_eq!(
        std::fs::read_to_string(&ready_fifo).unwrap().trim(),
        "ready"
    );

    // Start child 2 and wait on its stderr waiting notice (zero sleeps).
    let mut c2 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "second.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let c2_stderr = c2.stderr.take().unwrap();
    let mut reader = std::io::BufReader::new(c2_stderr);
    let mut saw_waiting = false;
    let mut c2_lines = Vec::new();
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap() > 0 {
        let trimmed = line.trim_end().to_string();
        c2_lines.push(trimmed.clone());
        line.clear();
        if trimmed.contains("waiting on slot 1/1") {
            assert!(
                trimmed.contains(&format!("pid {pid1}"))
                    && trimmed.contains("job 1")
                    && trimmed.contains("first.sh"),
                "waiting line missing holder details: {trimmed:?}"
            );
            saw_waiting = true;
            break;
        }
    }
    assert!(
        saw_waiting,
        "child 2 never printed waiting line: {c2_lines:?}"
    );

    // Release child 1 so child 2 acquires the slot and completes.
    std::fs::write(&release_fifo, "go\n").unwrap();
    let o1 = c1.wait_with_output().unwrap();
    assert!(
        o1.status.success(),
        "child 1 failed: {}",
        String::from_utf8_lossy(&o1.stderr)
    );
    while reader.read_line(&mut line).unwrap() > 0 {
        c2_lines.push(line.trim_end().to_string());
        line.clear();
    }
    let st2 = c2.wait().unwrap();
    assert!(st2.success(), "child 2 failed: {c2_lines:?}");
    assert!(
        c2_lines
            .iter()
            .any(|l| l == "agent run: slot heavy acquired (slot 1/1)"),
        "child 2 missing acquired line: {c2_lines:?}"
    );
    assert_eq!(
        std::fs::read_to_string(b.work().join("order.log")).unwrap(),
        "1-start\n1-end\n2-start\n2-end\n"
    );
}

fn mkfifo_at(path: &Path) {
    let c = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    // SAFETY: valid NUL-terminated path.
    assert_eq!(
        unsafe { libc::mkfifo(c.as_ptr(), 0o600) },
        0,
        "mkfifo({}) failed: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
}

fn wait_for_stderr_substr(
    reader: &mut std::io::BufReader<std::process::ChildStderr>,
    needle: &str,
) -> Vec<String> {
    use std::io::BufRead as _;
    let mut lines = Vec::new();
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap() > 0 {
        let trimmed = line.trim_end().to_string();
        lines.push(trimmed.clone());
        line.clear();
        if trimmed.contains(needle) {
            return lines;
        }
    }
    panic!("stderr ended before seeing {needle:?}; lines={lines:?}");
}

/// B1 + M4 regression: a local script edited while waiting on `--slot` is
/// re-read and re-hashed after the slot is acquired, so the executed bytes,
/// recorded `content`, `sha256`, and `jobs/<id>/script` snapshot all match the
/// post-wait file (zero sleeps).
#[test]
fn run_slot_cli_rereads_edited_script_after_wait() {
    let b = Bin::new();
    std::fs::create_dir_all(b.data_dir()).unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"run":{"slots":{"heavy":1}}}"#,
    )
    .unwrap();

    b.script(
        "hold.sh",
        "printf 'ready\\n' > ready.fifo\nread _ < release.fifo\n",
        true,
    );
    let editable_v1 = "#!/bin/sh\necho version-1\n";
    let editable_v2 = "#!/bin/sh\necho version-2\n";
    let editable_path = b.work().join("editable.sh");
    std::fs::write(&editable_path, editable_v1).unwrap();
    std::fs::set_permissions(&editable_path, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ready_fifo = b.work().join("ready.fifo");
    let release_fifo = b.work().join("release.fifo");
    mkfifo_at(&ready_fifo);
    mkfifo_at(&release_fifo);

    let c1 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "hold.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(&ready_fifo).unwrap().trim(),
        "ready"
    );

    let mut c2 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "editable.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = std::io::BufReader::new(c2.stderr.take().unwrap());
    let _ = wait_for_stderr_substr(&mut reader, "waiting on slot 1/1");

    // Edit `editable.sh` WHILE `c2` is blocked on the slot, then release `c1`.
    std::fs::write(&editable_path, editable_v2).unwrap();
    std::fs::write(&release_fifo, "go\n").unwrap();

    let o1 = c1.wait_with_output().unwrap();
    assert!(
        o1.status.success(),
        "c1 failed: {}",
        String::from_utf8_lossy(&o1.stderr)
    );
    let mut c2_stdout = String::new();
    std::io::Read::read_to_string(&mut c2.stdout.take().unwrap(), &mut c2_stdout).unwrap();
    let st2 = c2.wait().unwrap();
    assert!(st2.success(), "c2 failed: {st2:?}");
    assert_eq!(c2_stdout, "version-2\n");

    let show = b.run(&["run", "--show", "2", "--json"]);
    assert_eq!(show.code, 0, "{}", show.stderr);
    let job: serde_json::Value = serde_json::from_str(&show.stdout).unwrap();
    assert_eq!(job["content"], editable_v2);
    assert_eq!(
        job["sha256"],
        agent_fleet::run::sha256_hex(editable_v2.as_bytes())
    );
    assert_eq!(
        std::fs::read_to_string(b.data_dir().join("jobs/2/script")).unwrap(),
        editable_v2
    );
}

/// M4: `SIGKILL` of a slot-holding `agent run` immediately releases its kernel
/// `flock` so a blocked waiter runs cleanly despite stale holder JSON; and
/// `SIGINT` to a waiter blocked on `--slot` exits cleanly without creating a
/// SQLite job row (zero sleeps).
#[test]
fn run_slot_cli_sigkill_releases_slot_and_sigint_while_waiting_records_no_job() {
    use std::os::unix::process::ExitStatusExt as _;

    let b = Bin::new();
    std::fs::create_dir_all(b.data_dir()).unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"run":{"slots":{"heavy":1}}}"#,
    )
    .unwrap();

    b.script(
        "hold.sh",
        "printf 'ready\\n' > \"$1\"\nread _ < \"$2\"\n",
        true,
    );
    b.script("ok.sh", "echo after-ok\n", true);

    // Part 1: SIGKILL holder -> blocked waiter acquires slot despite stale JSON
    // and while the orphaned `hold.sh` child is still alive (O_CLOEXEC).
    let ready1 = b.work().join("ready1.fifo");
    let release1 = b.work().join("release1.fifo");
    mkfifo_at(&ready1);
    mkfifo_at(&release1);

    let mut c1 = b
        .command(
            &b.work(),
            &[],
            &[
                "run",
                "--no-protect",
                "--slot",
                "heavy",
                "hold.sh",
                "ready1.fifo",
                "release1.fifo",
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert_eq!(std::fs::read_to_string(&ready1).unwrap().trim(), "ready");

    let mut c2 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "ok.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut r2 = std::io::BufReader::new(c2.stderr.take().unwrap());
    let _ = wait_for_stderr_substr(&mut r2, "waiting on slot 1/1");

    // SIGKILL holder `c1` by exact PID and reap it.
    let c1_pid = c1.id() as libc::pid_t;
    // SAFETY: terminating our own spawned test child by PID.
    unsafe { libc::kill(c1_pid, libc::SIGKILL) };
    let st1 = c1.wait().unwrap();
    assert_eq!(st1.signal(), Some(libc::SIGKILL));

    // Waiter `c2` must immediately acquire the slot and succeed.
    let mut c2_stdout = String::new();
    std::io::Read::read_to_string(&mut c2.stdout.take().unwrap(), &mut c2_stdout).unwrap();
    let st2 = c2.wait().unwrap();
    assert!(st2.success(), "c2 failed after SIGKILL: {st2:?}");
    assert_eq!(c2_stdout, "after-ok\n");

    // Let orphaned `hold.sh` from `c1` exit cleanly.
    std::fs::write(&release1, "go\n").unwrap();

    // Part 2: SIGINT to a blocked waiter leaves zero job row in SQLite.
    let ready2 = b.work().join("ready2.fifo");
    let release2 = b.work().join("release2.fifo");
    mkfifo_at(&ready2);
    mkfifo_at(&release2);

    let c3 = b
        .command(
            &b.work(),
            &[],
            &[
                "run",
                "--no-protect",
                "--slot",
                "heavy",
                "hold.sh",
                "ready2.fifo",
                "release2.fifo",
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert_eq!(std::fs::read_to_string(&ready2).unwrap().trim(), "ready");

    let mut c4 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "ok.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut r4 = std::io::BufReader::new(c4.stderr.take().unwrap());
    let _ = wait_for_stderr_substr(&mut r4, "waiting on slot 1/1");

    let c4_pid = c4.id() as libc::pid_t;
    // SAFETY: sending SIGINT to our own spawned test waiter by PID.
    unsafe { libc::kill(c4_pid, libc::SIGINT) };
    let st4 = c4.wait().unwrap();
    assert_eq!(
        st4.signal(),
        Some(libc::SIGINT),
        "expected SIGINT exit, got {st4:?}"
    );

    std::fs::write(&release2, "go\n").unwrap();
    let o3 = c3.wait_with_output().unwrap();
    assert!(
        o3.status.success(),
        "c3 failed: {}",
        String::from_utf8_lossy(&o3.stderr)
    );

    let listed = b.run(&["run", "--list", "--all", "--json"]);
    assert_eq!(listed.code, 0, "{}", listed.stderr);
    let jobs: Vec<serde_json::Value> = serde_json::from_str(&listed.stdout).unwrap();
    // Only c1 (job 1), c2 (job 2), and c3 (job 3) exist — c4 created no row.
    assert_eq!(jobs.len(), 3, "unexpected job list: {jobs:?}");
    assert!(
        jobs.iter().all(|j| j["not_run"] == false),
        "SIGINT waiter must not record a not_run row: {jobs:?}"
    );
}

/// M3 + M4: `AGENT_RUN_SLOTS` is exported into child jobs, nested re-acquisition
/// of an already-held slot fails fast instead of self-deadlocking, and nested
/// acquisition of a *different* slot succeeds with both names exported.
#[test]
fn run_slot_cli_rejects_reentrant_nested_slot() {
    let b = Bin::new();
    std::fs::create_dir_all(b.data_dir()).unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"run":{"slots":{"heavy":1,"other":1}}}"#,
    )
    .unwrap();

    b.script(
        "inner.sh",
        "printf 'inner-slots=%s\\n' \"$AGENT_RUN_SLOTS\"\n",
        true,
    );
    b.script(
        "nested-same.sh",
        "printf 'outer-slots=%s\\n' \"$AGENT_RUN_SLOTS\"\n\"$1\" run --no-protect --slot heavy inner.sh\n",
        true,
    );
    b.script(
        "nested-other.sh",
        "printf 'outer-slots=%s\\n' \"$AGENT_RUN_SLOTS\"\n\"$1\" run --no-protect --slot other inner.sh\n",
        true,
    );

    let bin_str = b.bin.to_str().unwrap();
    let same = b.run(&[
        "run",
        "--no-protect",
        "--slot",
        "heavy",
        "nested-same.sh",
        bin_str,
    ]);
    assert_eq!(same.code, 1, "expected re-entrant refusal: {}", same.stderr);
    assert!(
        same.stdout.contains("outer-slots=heavy\n") && !same.stdout.contains("inner-slots="),
        "stdout = {:?}",
        same.stdout
    );
    assert!(
        same.stderr
            .contains("refusing re-entrant run slot \"heavy\"")
            && same.stderr.contains("AGENT_RUN_SLOTS=heavy"),
        "stderr = {:?}",
        same.stderr
    );

    let other = b.run(&[
        "run",
        "--no-protect",
        "--slot",
        "heavy",
        "nested-other.sh",
        bin_str,
    ]);
    assert_eq!(other.code, 0, "stderr = {}", other.stderr);
    assert!(
        other.stdout.contains("outer-slots=heavy\n")
            && other.stdout.contains("inner-slots=heavy,other\n"),
        "stdout = {:?}",
        other.stdout
    );
}

/// M4: `--slot` combined with `--task` runs `pre_sample` *after* acquiring the
/// slot (not before waiting) and stamps the task's check badge
/// (zero sleeps, FIFO + stderr line barriers).
#[test]
fn run_slot_cli_with_task_samples_after_slot_acquire() {
    let b = Bin::new();
    b.link("git");

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "T")
            .env("GIT_AUTHOR_EMAIL", "test")
            .env("GIT_COMMITTER_NAME", "T")
            .env("GIT_COMMITTER_EMAIL", "test")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    let bus_dir = b.data_dir().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::write(
        bus_dir.join("settings.json"),
        r#"{"task_store":true,"remote_ops":["tasks"]}"#,
    )
    .unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"host":"hub","run":{"slots":{"heavy":1}},"tasks":{"checks":{"demo-repo":"demo-check"}}}"#,
    )
    .unwrap();

    let bare = b.dir.path().join("demo-repo.git");
    run_git(b.dir.path(), &["init", "--bare", bare.to_str().unwrap()]);
    let repo = b.dir.path().join("repo");
    run_git(
        b.dir.path(),
        &["clone", bare.to_str().unwrap(), repo.to_str().unwrap()],
    );
    std::fs::write(repo.join("README.md"), "clean\n").unwrap();
    run_git(&repo, &["add", "README.md"]);
    run_git(&repo, &["commit", "-m", "init"]);
    let sha = run_git(&repo, &["rev-parse", "HEAD"]);

    b.script("ok.sh", "#!/bin/sh\nexit 0\n", true);
    let o = b.run(&["run", "--promote", "ok.sh", "--as", "demo-check"]);
    assert_eq!(o.code, 0, "promote failed: {}", o.stderr);

    let o = b.run_as(
        &b.work(),
        &[("AGENT_NAME", "worker")],
        &[
            "task",
            "create",
            "Slot + task timing",
            "--source",
            "demo-repo",
            "--json",
        ],
    );
    assert_eq!(o.code, 0, "create failed: {}", o.stderr);
    let id = serde_json::from_str::<serde_json::Value>(&o.stdout).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        b.run_as(
            &b.work(),
            &[("AGENT_NAME", "worker")],
            &["task", "claim", &id]
        )
        .code,
        0
    );
    let o = b.run_as(
        &b.work(),
        &[("AGENT_NAME", "worker")],
        &[
            "task",
            "update",
            &id,
            "--source",
            "demo-repo",
            "--revision",
            &sha,
            "--cwd",
            repo.to_str().unwrap(),
        ],
    );
    assert_eq!(o.code, 0, "update failed: {}", o.stderr);

    // Dirty the repo BEFORE the slotted `--task` check begins waiting.
    let dirty_marker = repo.join("pending.tmp");
    std::fs::write(&dirty_marker, "dirty-while-waiting\n").unwrap();

    b.script(
        "hold.sh",
        "printf 'ready\\n' > ready.fifo\nread _ < release.fifo\n",
        true,
    );
    let ready_fifo = b.work().join("ready.fifo");
    let release_fifo = b.work().join("release.fifo");
    mkfifo_at(&ready_fifo);
    mkfifo_at(&release_fifo);

    let c1 = b
        .command(
            &b.work(),
            &[],
            &["run", "--no-protect", "--slot", "heavy", "hold.sh"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(&ready_fifo).unwrap().trim(),
        "ready"
    );

    let mut c2 = b
        .command(
            &b.work(),
            &[("AGENT_NAME", "worker")],
            &[
                "run",
                "--no-protect",
                "--slot",
                "heavy",
                "--task",
                &id,
                "--dir",
                repo.to_str().unwrap(),
                "demo-check",
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut r2 = std::io::BufReader::new(c2.stderr.take().unwrap());
    let _ = wait_for_stderr_substr(&mut r2, "waiting on slot 1/1");

    // Clean up the dirty file WHILE `c2` is waiting on the slot. If `pre_sample`
    // ran before slot acquisition, it would have captured `local_changes = 1`
    // and prevented the check badge.
    std::fs::remove_file(&dirty_marker).unwrap();
    std::fs::write(&release_fifo, "go\n").unwrap();

    let o1 = c1.wait_with_output().unwrap();
    assert!(
        o1.status.success(),
        "c1 failed: {}",
        String::from_utf8_lossy(&o1.stderr)
    );
    let st2 = c2.wait().unwrap();
    assert!(st2.success(), "c2 --slot --task failed: {st2:?}");

    let show = b.run(&["task", "show", &id, "--json"]);
    assert_eq!(show.code, 0, "{}", show.stderr);
    let detail: serde_json::Value = serde_json::from_str(&show.stdout).unwrap();
    assert_eq!(detail["state"], "active", "task detail = {detail}");
    assert_eq!(detail["check_rev"], sha);
}

/// M4: invalid `run.slots` values in `<data dir>/config.json` (`0`, `65`, `"2"`)
/// fail clearly at CLI startup.
#[test]
fn run_slot_cli_rejects_invalid_config_slots() {
    let b = Bin::new();
    std::fs::create_dir_all(b.data_dir()).unwrap();
    b.script("ok.sh", "echo ok\n", true);

    for (raw, needle) in [
        (r#"{"run":{"slots":{"heavy":0}}}"#, "run.slots.heavy"),
        (r#"{"run":{"slots":{"heavy":65}}}"#, "run.slots.heavy"),
        (
            r#"{"run":{"slots":{"heavy":"2"}}}"#,
            "RunConfig.slots.heavy",
        ),
    ] {
        std::fs::write(b.data_dir().join("config.json"), raw).unwrap();
        let o = b.run(&["run", "--no-protect", "ok.sh"]);
        assert_eq!(o.code, 1, "expected failure for {raw}, got: {}", o.stderr);
        assert!(
            o.stderr.contains("config.json") && o.stderr.contains(needle),
            "unexpected stderr for {raw}: {}",
            o.stderr
        );
    }
}

#[test]
fn config_cli_env_source_and_static_defaults() {
    let b = Bin::new();
    let o = b.run_as(
        b.dir.path(),
        &[("RMUXAI_TERMD_NS", "test-ns")],
        &["config", "--json"],
    );
    assert_eq!(o.code, 0, "stderr: {}", o.stderr);
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(v["exists"], false);
    assert_eq!(v["warnings"], serde_json::json!([]));
    let settings = v["settings"].as_array().unwrap();
    let dn = settings
        .iter()
        .find(|s| s["key"] == "termd_namespace")
        .unwrap();
    assert_eq!(dn["value"], "test-ns");
    assert_eq!(dn["source"], "env");
    assert_eq!(
        dn["default"], "agents",
        "built-in default must not reflect RMUXAI_TERMD_NS env var"
    );

    // Bad value in <data dir>/config.json fails naming both file and dotted key.
    std::fs::create_dir_all(b.data_dir()).unwrap();
    std::fs::write(
        b.data_dir().join("config.json"),
        r#"{"run":{"memory_max":"infinity"}}"#,
    )
    .unwrap();
    let o = b.run(&["config", "--json"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr.contains("config.json") && o.stderr.contains("run.memory_max"),
        "expected file path and key in error, got: {}",
        o.stderr
    );
}

#[test]
fn run_promotes_scripts_to_run_by_name() {
    let b = Bin::new();
    let ok = b.script("ok.sh", "echo \"ok: $*\"\n", false);

    let o = b.run(&["run", "--promote", "ok.sh", "--as", "nightly"]);
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stdout
            .starts_with(&format!("Promoted {ok} as nightly (sha256 "))
            && o.stdout.ends_with("): agent run nightly runs it.\n"),
        "{}",
        o.stdout
    );
    let promoted = b.data_dir().join("scripts/nightly");
    assert!(promoted.is_file());

    // By name, from anywhere.
    let elsewhere = b.dir.path().join("elsewhere");
    let o = b.run_as(&elsewhere, &[], &["run", "--no-protect", "nightly", "x"]);
    assert_eq!((o.code, o.stdout.as_str()), (0, "ok: x\n"), "{}", o.stderr);

    let o = b.run(&["run", "--promote", "ok.sh", "--as", "nightly"]);
    assert!(
        o.stdout
            .starts_with("nightly is already this script (sha256 "),
        "{}",
        o.stdout
    );

    b.script("ok.sh", "echo changed\n", false);
    let o = b.run(&["run", "--promote", "ok.sh", "--as", "nightly"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .contains("a different script is already promoted as nightly"),
        "{}",
        o.stderr
    );
    let o = b.run(&["run", "--promote", "--force", "ok.sh", "--as", "nightly"]);
    assert!(
        o.stdout.starts_with(&format!(
            "Replaced the script promoted as nightly with {ok} (sha256 "
        )),
        "{}",
        o.stdout
    );
    let o = b.run_as(&elsewhere, &[], &["run", "--no-protect", "nightly"]);
    assert_eq!(o.stdout, "changed\n");

    // Edited in place since: refused until promoted again.
    std::fs::write(&promoted, "echo edited\n").unwrap();
    let o = b.run_as(&elsewhere, &[], &["run", "--no-protect", "nightly"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .contains("promoted script nightly changed since it was promoted"),
        "{}",
        o.stderr
    );
    // The file's name names it without --as.
    let o = b.run(&["run", "--promote", "ok.sh"]);
    assert!(o.stdout.contains(" as ok.sh (sha256 "), "{}", o.stdout);
}

#[test]
fn history_records_ok_and_failed_commands() {
    let b = Bin::new();
    let o = b.run(&["config"]);
    assert_eq!(o.code, 0);
    let o = b.run(&["state", "get", "nope", "k"]);
    assert_eq!(o.code, 1);
    let o = b.run_as(&b.work(), &[("AGENT_NAME", "lead")], &["help", "wait"]);
    assert_eq!(o.code, 0);

    let store = agent_store::Store::open(b.data_dir().join("rmuxai.db")).unwrap();
    let mut recs = store
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    recs.reverse();
    assert_eq!(recs.len(), 3, "{recs:?}");
    assert_eq!(
        (
            recs[0].agent.as_str(),
            recs[0].exit_code,
            recs[0].args.as_slice()
        ),
        ("", 0, &["config".to_string()][..])
    );
    assert_eq!((recs[1].agent.as_str(), recs[1].exit_code), ("", 1));
    assert_eq!(recs[1].args, ["state", "get", "nope", "k"]);
    assert!(!recs[1].error.is_empty(), "{:?}", recs[1]);
    assert_eq!((recs[2].agent.as_str(), recs[2].exit_code), ("lead", 0));
    assert_eq!(recs[2].args, ["help", "wait"]);
    assert_eq!(recs[2].host, "hub");
}

/// Waits (up to 10s) for path to exist.
/// Waits until cond holds (10s at most).
fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "never: {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// The pid a job wrote to path (`echo $$`), once the whole line is there.
fn wait_for_pid(path: &Path) -> libc::pid_t {
    let mut pid = None;
    eventually(&format!("{} holds a pid", path.display()), || {
        pid = std::fs::read_to_string(path)
            .ok()
            .and_then(|s| s.strip_suffix('\n')?.parse().ok());
        pid.is_some()
    });
    pid.unwrap()
}

/// Whether process pid is gone.
fn exited(pid: libc::pid_t) -> bool {
    // SAFETY: signal 0 only asks whether the process is there.
    let gone = unsafe { libc::kill(pid, 0) } == -1;
    gone && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// review-3 1.7: run's own flags after `--promote <file>` are refused, not
/// dropped (nothing is promoted); run-only flags with --list are refused;
/// a variable the caller set, even to empty, is the job's as set.
#[test]
fn run_refuses_conflicting_flags_and_keeps_the_callers_env() {
    let b = Bin::new();
    b.script(
        "ok.sh",
        "echo \"tmp=[$TMPDIR] jobs=[$CARGO_BUILD_JOBS]\"\n",
        false,
    );
    for (words, flag) in [
        (&["run", "--promote", "ok.sh", "--list"][..], "--list"),
        (
            &["run", "--promote", "ok.sh", "--memory-max", "4G"],
            "--memory-max",
        ),
        (
            &["run", "--promote", "ok.sh", "--as", "x", "--no-protect"],
            "--no-protect",
        ),
        (&["run", "--promote", "ok.sh", "--show", "1"], "--show"),
    ] {
        let o = b.run(words);
        assert_eq!(o.code, 1, "agent {words:?}: {}", o.stdout);
        assert!(
            o.stderr.starts_with(&format!(
                "Error: {flag} doesn't go with --promote: agent run --promote <file> [--as <name>] [--force]"
            )),
            "agent {words:?}: {}",
            o.stderr
        );
    }
    assert!(
        !b.data_dir().join("scripts").exists(),
        "something was promoted"
    );
    let o = b.run(&["run", "--list", "--no-limit-ok"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .starts_with("Error: --no-limit-ok goes with running a script"),
        "{}",
        o.stderr
    );
    let o = b.run(&["run", "--promote", "ok.sh", "--as", "fine", "--force"]);
    assert_eq!(o.code, 0, "{}", o.stderr);

    let o = b.run_as(
        &b.work(),
        &[("TMPDIR", "/custom/tmp"), ("CARGO_BUILD_JOBS", "")],
        &["run", "-q", "--no-protect", "ok.sh"],
    );
    assert_eq!(
        (o.code, o.stdout.as_str()),
        (0, "tmp=[/custom/tmp] jobs=[]\n"),
        "{}",
        o.stderr
    );
    let o = b.run_as(&b.work(), &[], &["run", "-q", "--no-protect", "ok.sh"]);
    assert_eq!(o.stdout, "tmp=[] jobs=[12]\n");

    // Jobs are non-interactive and get null stdin even when `agent run` receives stdin.
    b.script(
        "stdin.sh",
        "if [ -t 0 ]; then echo tty; else printf 'notty:[%s]\\n' \"$(cat)\"; fi\n",
        false,
    );
    let mut child = b
        .command(&b.work(), &[], &["run", "-q", "--no-protect", "stdin.sh"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawning agent run");
    {
        use std::io::Write as _;
        let mut stdin = child.stdin.take().unwrap();
        let _ = stdin.write_all(b"should-not-reach-job\n");
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).as_ref()
        ),
        (Some(0), "notty:[]\n"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// review-3 1.1/1.3: an explicit limit that can't be applied (no scope
/// here: no systemd-run on PATH) is an error with nothing run, and the
/// record says so; --no-limit-ok runs it, saying so first.
#[test]
fn run_refuses_an_explicit_limit_it_cant_apply() {
    let b = Bin::new();
    b.script("ok.sh", "echo ran\n", false);
    let o = b.run(&["run", "--no-protect", "--memory-max", "4G", "ok.sh"]);
    assert_eq!((o.code, o.stdout.as_str()), (1, ""), "{}", o.stderr);
    assert_eq!(
        o.stderr,
        format!(
            "Error: job 1: --memory-max 4G can't be applied: {}; nothing ran (--no-limit-ok runs it without limits)\n",
            no_scope()
        )
    );
    let o = b.run(&["run", "--show", "1"]);
    assert!(
        o.stdout.contains("Status:   not run\n")
            && o.stdout
                .contains("Note:     not run: --memory-max 4G can't be applied"),
        "{}",
        o.stdout
    );
    let o = b.run(&["run", "--list", "--all"]);
    let row: Vec<&str> = o
        .stdout
        .lines()
        .nth(1)
        .unwrap()
        .split_whitespace()
        .collect();
    assert_eq!(&row[3..7], ["not", "run", "-", "user"], "{}", o.stdout);
    let o = b.run(&[
        "run",
        "--no-protect",
        "--memory-max",
        "4G",
        "--no-limit-ok",
        "ok.sh",
    ]);
    assert_eq!((o.code, o.stdout.as_str()), (0, "ran\n"), "{}", o.stderr);
    assert_eq!(
        o.stderr,
        format!(
            "agent run: {}; job 2 runs without memory limits\n",
            no_scope()
        )
    );
}

/// review-3 1.3: a systemd-run that can't create the scope: nothing claims
/// a scope or limits before (or after) it fails.
#[test]
#[cfg(target_os = "linux")] // a systemd-run that fails: only Linux runs one
fn run_says_nothing_of_a_scope_it_didnt_get() {
    let b = Bin::new();
    b.tool(
        "systemd-run",
        "#!/bin/sh\necho 'Failed to start transient scope unit: Unit was already loaded' >&2\nexit 1\n",
    );
    b.script("ok.sh", "echo ran\n", false);
    let o = b.run(&["run", "--no-protect", "ok.sh"]);
    assert_eq!((o.code, o.stdout.as_str()), (0, "ran\n"), "{}", o.stderr);
    assert!(!o.stderr.contains(" in agent-job-"), "{}", o.stderr);
    let lines: Vec<&str> = o.stderr.lines().collect();
    assert_eq!(lines.len(), 2, "{}", o.stderr);
    assert!(
        lines[1].starts_with("agent run: systemd-run couldn't start agent-job-")
            && lines[1].ends_with(".scope (it exited 1); job 1 runs without memory limits"),
        "{}",
        o.stderr
    );
    let o = b.run(&["run", "--show", "1", "--json"]);
    let job: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(
        (&job["unit"], &job["memory_max"], &job["memory_high"]),
        (
            &serde_json::json!(""),
            &serde_json::json!(""),
            &serde_json::json!("")
        )
    );
}

/// review-3 1.5: SIGTERM or SIGHUP to `agent run` stops the job (here run
/// plainly: its process) and records the end; nothing of the job goes on.
#[test]
fn run_stops_the_job_on_sigterm_and_sighup_plainly() {
    let b = Bin::new();
    run_stops_the_job_on_stop_signals(&b, false);
}

/// The same in a real scope: the scope is stopped.
#[test]
fn run_stops_the_job_on_sigterm_and_sighup_in_a_scope() {
    let Some(b) = Bin::with_systemd() else { return };
    run_stops_the_job_on_stop_signals(&b, true);
}

fn run_stops_the_job_on_stop_signals(b: &Bin, scoped: bool) {
    b.link("sleep");
    b.script(
        "sleeper.sh",
        "#!/bin/sh\necho $$ > \"started-$1\"\nsleep 1.0\necho SURVIVED > \"out-$1\"\n",
        true,
    );
    for (n, (sig, name)) in [(libc::SIGTERM, "SIGTERM"), (libc::SIGHUP, "SIGHUP")]
        .into_iter()
        .enumerate()
    {
        let id = n + 1;
        let tag = name.to_lowercase();
        let child = b
            .command(&b.work(), &[], &["run", "--no-protect", "sleeper.sh", &tag])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let job_pid = wait_for_pid(&b.work().join(format!("started-{tag}")));
        std::thread::sleep(std::time::Duration::from_millis(100));
        // SAFETY: signalling the agent process this test started.
        unsafe { libc::kill(child.id() as libc::pid_t, sig) };
        let o = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&o.stderr);
        assert_eq!(o.status.code(), Some(128 + sig), "{name}: {stderr}");
        let what = if scoped { "(agent-job-" } else { "(pid " };
        assert!(
            stderr.contains(&format!("agent run: got {name}: stopping job {id} {what}"))
                && stderr.contains(&format!(
                    "Error: job {id} (sleeper.sh) stopped: agent run got {name}; it exited "
                )),
            "{name}: {stderr}"
        );
        // Its shell gone, the job either wrote out (it went on to its end) or never will.
        eventually(&format!("{name}: the job exits"), || exited(job_pid));
        assert!(
            !b.work().join(format!("out-{tag}")).exists(),
            "{name}: the job went on"
        );
        let o = b.run(&["run", "--show", &id.to_string(), "--json"]);
        let job: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
        assert!(
            job["ended_at"].is_string() && job["found_gone_at"].is_null(),
            "{job}"
        );
        assert_ne!(job["exit_code"], 0, "{job}");
        assert!(
            job["note"]
                .as_str()
                .unwrap()
                .contains(&format!("stopped: agent run got {name}")),
            "{job}"
        );
        assert!(job["exit_code"].is_i64(), "{job}");
    }
}

/// review-3 1.1/1.2/1.5, in real scopes: a job that empties the runner's
/// $TMPDIR, or runs with a $TMPDIR that doesn't exist, runs once, in its
/// scope (named for this store), with the limits systemd applied; a limit
/// too small to start it ends the job, with nothing run unlimited after; a
/// runner killed outright leaves a job whose end is unknown.
#[test]
fn run_in_real_scopes() {
    let Some(b) = Bin::with_systemd() else { return };
    b.link("sleep");
    b.link("rm");
    let scratch = b.dir.path().join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let scratch_s = scratch.to_string_lossy().into_owned();
    b.script(
        "cleaner.sh",
        "#!/bin/sh\necho ran >> cnt.txt\nrm -rf \"$TMPDIR\"/* \"$TMPDIR\"/.[!.]*\n",
        true,
    );
    let o = b.run_as(
        &b.work(),
        &[("TMPDIR", &scratch_s)],
        &["run", "--no-protect", "cleaner.sh"],
    );
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(
        std::fs::read_to_string(b.work().join("cnt.txt")).unwrap(),
        "ran\n"
    );
    let o = b.run(&["run", "--show", "1", "--json"]);
    let job: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    let unit = job["unit"].as_str().unwrap().to_string();
    assert!(
        unit.starts_with("agent-job-")
            && unit.ends_with("-1.scope")
            && unit.len() == "agent-job-12345678-1.scope".len(),
        "{job}"
    );
    assert_eq!(job["memory_swap_max"], "0");

    // A TMPDIR that doesn't exist, and an explicit limit: once, limited.
    b.script("count.sh", "#!/bin/sh\necho ran >> count.txt\n", true);
    let gone = b
        .dir
        .path()
        .join("no-such-dir")
        .to_string_lossy()
        .into_owned();
    let o = b.run_as(
        &b.work(),
        &[("TMPDIR", &gone)],
        &["run", "--no-protect", "--memory-max", "64M", "count.sh"],
    );
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(
        o.stderr.contains("agent run: job 2 in agent-job-")
            && o.stderr.contains("MemoryMax=64M MemorySwapMax=0)"),
        "{}",
        o.stderr
    );
    assert_eq!(
        std::fs::read_to_string(b.work().join("count.txt")).unwrap(),
        "ran\n"
    );
    let job: serde_json::Value =
        serde_json::from_str(&b.run(&["run", "--show", "2", "--json"]).stdout).unwrap();
    assert_eq!(
        (job["memory_max"].as_str(), job["not_run"].as_bool()),
        (Some("64M"), Some(false))
    );

    // Too small to start: the job's end, not a fallback. A real kernel OOM
    // kill, which the desktop shows as a memory warning, so only when asked.
    if std::env::var_os("AGENT_TEST_OOM").is_some() {
        let o = b.run(&[
            "run",
            "--no-protect",
            "--memory-max",
            "4K",
            "--memory-high",
            "4K",
            "count.sh",
        ]);
        assert_eq!(o.code, 137, "{}", o.stderr);
        assert_eq!(
            std::fs::read_to_string(b.work().join("count.txt")).unwrap(),
            "ran\n"
        );
        assert!(
            o.stderr
                .contains("not run: killed by SIGKILL in agent-job-"),
            "{}",
            o.stderr
        );
    }

    // The runner killed outright (SIGKILL: nothing to catch): the job runs
    // on in its scope; once it's gone, its end is unknown, not the time it
    // was found so.
    b.script(
        "slow.sh",
        "#!/bin/sh\necho $$ > slow.started\nsleep 1\n",
        true,
    );
    let mut child = b
        .command(&b.work(), &[], &["run", "--no-protect", "slow.sh"])
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let job_pid = wait_for_pid(&b.work().join("slow.started"));
    child.kill().unwrap();
    child.wait().unwrap();
    // Job 4 when the OOM step above ran, else 3.
    let id = if std::env::var_os("AGENT_TEST_OOM").is_some() {
        "4"
    } else {
        "3"
    };
    let o = b.run(&["run", "--list"]);
    assert!(
        o.stdout
            .lines()
            .nth(1)
            .is_some_and(|l| l.starts_with(&format!("{id} "))),
        "{}",
        o.stdout
    );
    eventually("the orphaned job exits", || exited(job_pid));
    // systemd drops the scope a moment after its last process.
    let want = "Status:   ended, when and with what exit code unknown (its runner was killed; found no longer running at ";
    eventually("the orphaned job reads ended", || {
        b.run(&["run", "--show", id]).stdout.contains(want)
    });
    let job: serde_json::Value =
        serde_json::from_str(&b.run(&["run", "--show", id, "--json"]).stdout).unwrap();
    assert!(
        job["ended_at"].is_null() && job["found_gone_at"].is_string() && job["exit_code"].is_null(),
        "{job}"
    );
}

// help, version and --help need no store: on a fresh binary they create no
// data dir (the command log is written only where one exists). Every other
// command opens it, as Go's setup does, even one that reads nothing there
// (statuses): so a fresh install's first commands are in agent history
// (review 5, finding 5).
#[test]
fn help_and_version_open_nothing() {
    let b = Bin::new();
    for words in [
        &["help"][..],
        &["help", "status"],
        &["version"],
        &["--version"],
        &["run", "--help"],
    ] {
        let o = b.run(words);
        assert_eq!(o.code, 0, "agent {words:?}: {}", o.stderr);
    }
    assert!(!b.data_dir().exists(), "a data dir appeared");

    let o = b.run(&["config"]);
    assert_eq!(o.code, 0, "agent config: {}", o.stderr);
    assert!(
        b.data_dir().join("rmuxai.db").exists(),
        "config opened no store"
    );
    let o = b.run(&[
        "hooks",
        "status",
        "--settings",
        "/nonexistent/settings.json",
    ]);
    assert_eq!(o.code, 0, "agent hooks status: {}", o.stderr);
    let store = agent_store::Store::open(b.data_dir().join("rmuxai.db")).unwrap();
    let mut rows = store
        .list_commands(&agent_store::CommandFilter::default())
        .unwrap();
    rows.reverse();
    assert!(
        rows.len() == 2
            && rows[0].args == ["config"]
            && rows[1].args
                == [
                    "hooks",
                    "status",
                    "--settings",
                    "/nonexistent/settings.json"
                ],
        "command_log: {rows:?}"
    );
}

#[test]
fn task_source_ignores_caller_git_env_vars() {
    let b = Bin::new();
    b.link("git");

    let run_git = |dir: &Path, args: &[&str]| -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "T")
            .env("GIT_AUTHOR_EMAIL", "noreply@example.com")
            .env("GIT_COMMITTER_NAME", "T")
            .env("GIT_COMMITTER_EMAIL", "noreply@example.com")
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    // Enable local task store on hub and register `demo-repo -> demo-check`.
    let bus_dir = b.data_dir().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::write(
        bus_dir.join("settings.json"),
        r#"{"task_store":true,"remote_ops":["tasks"]}"#,
    )
    .unwrap();
    let cfg_path = b.dir.path().join("tasks-cfg.json");
    std::fs::write(
        &cfg_path,
        r#"{"host":"hub","tasks":{"checks":{"demo-repo":"demo-check"}}}"#,
    )
    .unwrap();
    let cfg_str = cfg_path.to_str().unwrap();

    // Real clean repo (commit A) with bare origin.
    let bare = b.dir.path().join("demo-repo.git");
    run_git(b.dir.path(), &["init", "--bare", bare.to_str().unwrap()]);
    let real_repo = b.dir.path().join("real");
    run_git(
        b.dir.path(),
        &["clone", bare.to_str().unwrap(), real_repo.to_str().unwrap()],
    );
    std::fs::write(real_repo.join("README.md"), "real\n").unwrap();
    run_git(&real_repo, &["add", "README.md"]);
    run_git(&real_repo, &["commit", "-m", "real commit"]);
    let real_sha = run_git(&real_repo, &["rev-parse", "HEAD"]);

    // Decoy repo (commit B, with dirty untracked file).
    let decoy_repo = b.dir.path().join("decoy");
    std::fs::create_dir_all(&decoy_repo).unwrap();
    run_git(&decoy_repo, &["init", "-b", "main"]);
    std::fs::write(decoy_repo.join("decoy.txt"), "decoy\n").unwrap();
    run_git(&decoy_repo, &["add", "decoy.txt"]);
    run_git(&decoy_repo, &["commit", "-m", "decoy commit"]);
    std::fs::write(decoy_repo.join("dirty.txt"), "untracked\n").unwrap();
    let decoy_sha = run_git(&decoy_repo, &["rev-parse", "HEAD"]);
    assert_ne!(real_sha, decoy_sha);

    // Promote check script.
    b.script("ok.sh", "#!/bin/sh\nexit 0\n", true);
    let o = b.run(&[
        "--backend-config",
        cfg_str,
        "run",
        "--promote",
        "ok.sh",
        "--as",
        "demo-check",
    ]);
    assert_eq!(o.code, 0, "promote failed: {}", o.stderr);

    // Create + claim task.
    let o = b.run_as(
        &b.work(),
        &[("AGENT_NAME", "worker")],
        &[
            "--backend-config",
            cfg_str,
            "task",
            "create",
            "GIT env isolation",
            "--source",
            "demo-repo",
            "--json",
        ],
    );
    assert_eq!(o.code, 0, "create failed: {}", o.stderr);
    let created: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    let id = created["id"].as_str().unwrap().to_string();
    let o = b.run_as(
        &b.work(),
        &[("AGENT_NAME", "worker")],
        &["--backend-config", cfg_str, "task", "claim", &id],
    );
    assert_eq!(o.code, 0, "claim failed: {}", o.stderr);

    // Poison every GIT_* variable to point at the decoy repo and an evil origin URL.
    let decoy_git_dir = decoy_repo.join(".git");
    let decoy_index = decoy_git_dir.join("index");
    let poisoned_env = [
        ("AGENT_NAME", "worker"),
        ("GIT_DIR", decoy_git_dir.to_str().unwrap()),
        ("GIT_WORK_TREE", decoy_repo.to_str().unwrap()),
        ("GIT_INDEX_FILE", decoy_index.to_str().unwrap()),
        (
            "GIT_CONFIG_PARAMETERS",
            "'remote.origin.url=https://evil.invalid/hijacked'",
        ),
        ("GIT_CONFIG_COUNT", "1"),
        ("GIT_CONFIG_KEY_0", "remote.origin.url"),
        ("GIT_CONFIG_VALUE_0", "https://evil.invalid/hijacked"),
    ];

    // 1. `task update --revision` ignores poisoned GIT_* env and verifies `real_sha` in `real_repo`.
    let o = b.run_as(
        &b.work(),
        &poisoned_env,
        &[
            "--backend-config",
            cfg_str,
            "task",
            "update",
            &id,
            "--source",
            "demo-repo",
            "--revision",
            &real_sha,
            "--cwd",
            real_repo.to_str().unwrap(),
        ],
    );
    assert_eq!(
        o.code, 0,
        "task update with poisoned GIT_* failed:\nstdout: {}\nstderr: {}",
        o.stdout, o.stderr
    );

    // Confirm recorded source_url came from `real_repo`, NOT the poisoned GIT_CONFIG_* env!
    let o = b.run(&["--backend-config", cfg_str, "task", "show", &id, "--json"]);
    assert_eq!(o.code, 0, "show failed: {}", o.stderr);
    let show: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    let source_url = show["refs"][0]["source_url"].as_str().unwrap();
    assert!(
        !source_url.contains("evil.invalid") && source_url.contains("demo-repo"),
        "source_url was hijacked by GIT_CONFIG_*: {source_url:?}"
    );

    // 2. `agent run --task --dir <real_repo>` ignores poisoned GIT_* env, samples `real_sha`
    // cleanly (NOT decoy_sha / decoy dirty tree), and stamps the task's check badge at it.
    let o = b.run_as(
        &b.work(),
        &poisoned_env,
        &[
            "--backend-config",
            cfg_str,
            "run",
            "--no-protect",
            "--task",
            &id,
            "--dir",
            real_repo.to_str().unwrap(),
            "demo-check",
        ],
    );
    assert_eq!(
        o.code, 0,
        "agent run --task with poisoned GIT_* failed:\nstdout: {}\nstderr: {}",
        o.stdout, o.stderr
    );
    let o = b.run(&["--backend-config", cfg_str, "task", "show", &id, "--json"]);
    let show: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(show["state"], "active", "task detail = {show}");
    assert_eq!(show["check_rev"], real_sha);
}

#[test]
fn run_show_displays_saved_output_log_and_json_fields() {
    let b = Bin::new();
    b.script(
        "fail_noisy.sh",
        "#!/bin/sh\necho 'step 1 ok'\necho 'FAILED: flaky_test panicked' >&2\nexit 101\n",
        true,
    );
    b.script(
        "many_lines.sh",
        "#!/bin/sh\ni=1\nwhile [ $i -le 130 ]; do\n  echo \"row $i\"\n  i=$((i+1))\ndone\n",
        true,
    );

    // 1. Failing job preserves stdout+stderr in jobs/1/output.log and shows it in --show.
    let o = b.run(&["run", "--no-protect", "fail_noisy.sh"]);
    assert_eq!(o.code, 101);
    assert!(o.stdout.contains("step 1 ok\n"), "stdout = {}", o.stdout);
    assert!(
        o.stderr.contains("FAILED: flaky_test panicked\n"),
        "stderr = {}",
        o.stderr
    );
    let log_path = b.data_dir().join("jobs/1/output.log");
    assert!(log_path.is_file(), "output.log missing at {:?}", log_path);

    let show = b.run(&["run", "--show", "1"]);
    assert_eq!(show.code, 0, "{}", show.stderr);
    assert!(
        show.stdout
            .contains(&format!("Output:   {}", log_path.display()))
            && show.stdout.contains("Output:\n")
            && show.stdout.contains("step 1 ok")
            && show.stdout.contains("FAILED: flaky_test panicked"),
        "--show text:\n{}",
        show.stdout
    );

    let show_json = b.run(&["run", "--show", "1", "--json"]);
    assert_eq!(show_json.code, 0, "{}", show_json.stderr);
    let v: serde_json::Value = serde_json::from_str(&show_json.stdout).unwrap();
    assert_eq!(v["exit_code"], 101);
    assert_eq!(v["output_log"], log_path.to_string_lossy().as_ref());
    assert!(v["output_bytes"].as_u64().unwrap() > 0);
    assert_eq!(v["output_truncated"], false);
    let tail = v["output_tail"].as_str().unwrap();
    assert!(tail.contains("step 1 ok") && tail.contains("FAILED: flaky_test panicked"));

    // 2. Output longer than 100 lines shows a bounded tail and names the full log path.
    let o2 = b.run(&["run", "--no-protect", "many_lines.sh"]);
    assert_eq!(o2.code, 0, "{}", o2.stderr);
    let show2 = b.run(&["run", "--show", "2"]);
    assert_eq!(show2.code, 0, "{}", show2.stderr);
    assert!(
        show2.stdout.contains("Output (last 100 lines of ")
            && show2.stdout.contains("row 130\n")
            && !show2.stdout.contains("row 1\n"),
        "--show 2 text:\n{}",
        show2.stdout
    );
    let show2_json: serde_json::Value =
        serde_json::from_str(&b.run(&["run", "--show", "2", "--json"]).stdout).unwrap();
    assert_eq!(show2_json["output_truncated"], true);

    // 3. Removing output.log (simulating a pre-change job) still shows cleanly with no error.
    std::fs::remove_file(&log_path).unwrap();
    let legacy = b.run(&["run", "--show", "1"]);
    assert_eq!(legacy.code, 0, "{}", legacy.stderr);
    assert!(!legacy.stdout.contains("Output:"), "{}", legacy.stdout);
    let legacy_json: serde_json::Value =
        serde_json::from_str(&b.run(&["run", "--show", "1", "--json"]).stdout).unwrap();
    assert!(legacy_json.get("output_log").is_none());

    // 4. Unreadable output.log (e.g. a directory at that path) degrades without hiding the record (F5).
    std::fs::create_dir(&log_path).unwrap();
    let degraded = b.run(&["run", "--show", "1"]);
    assert_eq!(degraded.code, 0, "{}", degraded.stderr);
    assert!(
        degraded.stdout.contains("Job 1:") && degraded.stdout.contains("(unreadable:"),
        "degraded --show:\n{}",
        degraded.stdout
    );
    let degraded_json: serde_json::Value =
        serde_json::from_str(&b.run(&["run", "--show", "1", "--json"]).stdout).unwrap();
    assert!(degraded_json["output_error"].is_string(), "{degraded_json}");

    // 5. F1 regression (event-driven FIFO barrier, zero wall-clock sleeps):
    //    stalled caller holds stdout unread until the ~75 KB job finishes and
    //    signals a FIFO; caller still receives 100% of bytes AND output.log keeps LAST LINE.
    let done_fifo = b.work().join("done.fifo");
    let fifo_c = std::ffi::CString::new(done_fifo.to_string_lossy().as_bytes()).unwrap();
    // SAFETY: valid NUL-terminated path for mkfifo(3).
    assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);
    b.script(
        "big_tail.sh",
        "#!/bin/sh\ni=0\nwhile [ $i -lt 1000 ]; do\n  printf 'payload line %04d 0123456789abcdef0123456789abcdef0123456789abcdef\\n' \"$i\"\n  i=$((i+1))\ndone\necho 'LAST LINE'\necho done > \"$DONE_FIFO\"\n",
        true,
    );
    let mut cmd = std::process::Command::new(&b.bin);
    cmd.args(["run", "-q", "--no-protect", "big_tail.sh"])
        .current_dir(b.work())
        .env("AGENT_HOST", "hub")
        .env("PATH", "/usr/bin:/bin")
        .env("DONE_FIFO", &done_fifo)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = cmd.spawn().expect("spawn stalled-reader probe");
    // Block on the FIFO until the job has written all ~75 KB + LAST LINE while
    // we have not read a single byte of stdout yet (fills the 64 KiB pipe).
    let marker = std::fs::read_to_string(&done_fifo).expect("read FIFO barrier");
    assert_eq!(marker.trim(), "done");
    let out = child.wait_with_output().expect("drain stalled child");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr = {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let caller_stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        caller_stdout.ends_with("LAST LINE\n"),
        "caller stdout lost tail (len={})",
        caller_stdout.len()
    );
    let saved_log = std::fs::read_to_string(b.data_dir().join("jobs/3/output.log")).unwrap();
    assert!(
        saved_log.ends_with("LAST LINE\n"),
        "output.log lost tail (len={})",
        saved_log.len()
    );
    assert_eq!(saved_log.len(), caller_stdout.len());

    // 6. R1 regression: SIGTERM to runner while caller's stdout pipe is full
    //    and completely unread exits promptly without blocking on the caller.
    let stop_fifo = b.work().join("stop.fifo");
    let stop_fifo_c = std::ffi::CString::new(stop_fifo.to_string_lossy().as_bytes()).unwrap();
    // SAFETY: valid NUL-terminated path for mkfifo(3).
    assert_eq!(unsafe { libc::mkfifo(stop_fifo_c.as_ptr(), 0o600) }, 0);
    b.script(
        "stall_stop.sh",
        "#!/bin/sh\ni=0\nwhile [ $i -lt 1100 ]; do\n  printf 'stall line %04d 0123456789abcdef0123456789abcdef0123456789abcdef\\n' \"$i\"\n  i=$((i+1))\ndone\necho ready > \"$STOP_FIFO\"\nexec sleep 30\n",
        true,
    );
    let mut cmd = std::process::Command::new(&b.bin);
    cmd.args(["run", "-q", "--no-protect", "stall_stop.sh"])
        .current_dir(b.work())
        .env("AGENT_HOST", "hub")
        .env("PATH", "/usr/bin:/bin")
        .env("STOP_FIFO", &stop_fifo)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut stalled = cmd.spawn().expect("spawn R1 stop probe");
    // Keep stdout completely unread (held open by `stalled.stdout`), wait for
    // the job to saturate the caller pipe, then SIGTERM the runner.
    let ready = std::fs::read_to_string(&stop_fifo).expect("read stop FIFO");
    assert_eq!(ready.trim(), "ready");
    let runner_pid = stalled.id() as libc::pid_t;
    let started = std::time::Instant::now();
    // SAFETY: sends SIGTERM to our own child runner by exact PID.
    unsafe { libc::kill(runner_pid, libc::SIGTERM) };
    let st = stalled.wait().expect("runner exits promptly on SIGTERM");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "runner hung on stalled caller after SIGTERM: {:?}",
        started.elapsed()
    );
    assert_eq!(
        st.code(),
        Some(143),
        "expected SIGTERM exit 143, got {st:?}"
    );

    // 7. R2 regression: a not-run job (explicit --memory-max with no systemd)
    //    leaves no output.log on disk.
    let not_run = b.run(&["run", "--no-protect", "--memory-max", "1G", "fail_noisy.sh"]);
    assert_ne!(not_run.code, 0);
    assert!(
        !b.data_dir().join("jobs/5/output.log").exists(),
        "not-run job must not leave output.log behind"
    );
}

#[test]
fn run_sigterm_with_full_stderr_pipe_signals_child_without_panic_or_nonblock_leak() {
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    let b = Bin::new();
    b.link("sleep");
    let stop_fifo = b.work().join("stderr_stop.fifo");
    let go_fifo = b.work().join("stderr_go.fifo");
    let wrote_fifo = b.work().join("stderr_wrote.fifo");
    let sig_file = b.work().join("child_signalled.txt");
    for fifo in [&stop_fifo, &go_fifo, &wrote_fifo] {
        let fifo_c = std::ffi::CString::new(fifo.to_string_lossy().as_bytes()).unwrap();
        // SAFETY: valid NUL-terminated path for mkfifo(3).
        assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);
    }

    b.script(
        "stall_stderr.sh",
        "#!/bin/sh\nchild=''\ntrap 'printf \"signalled\\n\" > \"$SIG_FILE\"; [ -n \"$child\" ] && kill \"$child\" 2>/dev/null; exit 0' TERM\nsleep 30 &\nchild=$!\nprintf 'ready\\n' > \"$STOP_FIFO\"\nread _ < \"$GO_FIFO\"\nprintf 'stderr line while caller pipe is full\\n' >&2\nprintf 'wrote\\n' > \"$WROTE_FIFO\"\nwait \"$child\"\n",
        true,
    );

    // Create a blocking stderr pipe and retain our own dup of the write end so
    // we can fill it to exact kernel capacity once `agent run` is past startup
    // (works identically for macOS 16 KiB and Linux 64 KiB pipes) and inspect
    // the exact open file description `agent run` inherits.
    let mut pipe_fds = [0 as libc::c_int; 2];
    // SAFETY: valid 2-element array for pipe(2).
    assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);
    // SAFETY: freshly created owned pipe descriptors.
    let err_rd = unsafe { OwnedFd::from_raw_fd(pipe_fds[0]) };
    let err_wr = unsafe { OwnedFd::from_raw_fd(pipe_fds[1]) };
    for fd in [err_rd.as_raw_fd(), err_wr.as_raw_fd()] {
        // SAFETY: setting FD_CLOEXEC on parent-retained pipe ends so child only
        // inherits its explicit stderr dup.
        unsafe {
            let fl = libc::fcntl(fd, libc::F_GETFD);
            assert!(fl >= 0);
            assert_eq!(libc::fcntl(fd, libc::F_SETFD, fl | libc::FD_CLOEXEC), 0);
        }
    }

    let before_flags = unsafe { libc::fcntl(err_wr.as_raw_fd(), libc::F_GETFL) };
    assert!(before_flags >= 0 && (before_flags & libc::O_NONBLOCK) == 0);

    // SAFETY: duplicating an owned descriptor for the child's stderr.
    let err_wr_child_raw = unsafe { libc::dup(err_wr.as_raw_fd()) };
    assert!(err_wr_child_raw >= 0);
    let err_wr_child = unsafe { OwnedFd::from_raw_fd(err_wr_child_raw) };

    let stop_fifo_s = stop_fifo.to_string_lossy().into_owned();
    let go_fifo_s = go_fifo.to_string_lossy().into_owned();
    let wrote_fifo_s = wrote_fifo.to_string_lossy().into_owned();
    let sig_file_s = sig_file.to_string_lossy().into_owned();
    let mut cmd = b.command(
        &b.work(),
        &[
            ("STOP_FIFO", &stop_fifo_s),
            ("GO_FIFO", &go_fifo_s),
            ("WROTE_FIFO", &wrote_fifo_s),
            ("SIG_FILE", &sig_file_s),
        ],
        &["run", "-q", "--no-protect", "stall_stderr.sh"],
    );
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::from(err_wr_child));
    let mut runner = cmd.spawn().expect("spawn full-stderr SIGTERM probe");
    // Drop `cmd` so our parent closes `err_wr_child` (only `err_wr` and the
    // child keep the write end open, so `err_rd` sees EOF once both close).
    drop(cmd);

    // Wait until `agent run` has finished startup and the child has armed its
    // SIGTERM trap before filling `err_wr`, so startup notices on stderr never
    // block before the job begins.
    let ready = std::fs::read_to_string(&stop_fifo).expect("read stop FIFO");
    assert_eq!(ready.trim(), "ready");

    // Fill `err_wr` directly to exact kernel capacity using temporary
    // O_NONBLOCK while the job is paused on `go_fifo`, then restore blocking
    // mode and confirm POLLOUT == 0 on the full pipe.
    assert_eq!(
        unsafe {
            libc::fcntl(
                err_wr.as_raw_fd(),
                libc::F_SETFL,
                before_flags | libc::O_NONBLOCK,
            )
        },
        0
    );
    let filler = [b'x'; 4096];
    loop {
        let n = unsafe { libc::write(err_wr.as_raw_fd(), filler.as_ptr().cast(), filler.len()) };
        if n <= 0 {
            break;
        }
    }
    let one = [b'x'; 1];
    loop {
        let n = unsafe { libc::write(err_wr.as_raw_fd(), one.as_ptr().cast(), one.len()) };
        if n <= 0 {
            break;
        }
    }
    assert_eq!(
        unsafe { libc::fcntl(err_wr.as_raw_fd(), libc::F_SETFL, before_flags) },
        0
    );
    let mut full_pfd = libc::pollfd {
        fd: err_wr.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: 0-timeout poll verifying the stderr pipe is measured full.
    assert_eq!(
        unsafe { libc::poll(&mut full_pfd, 1, 0) },
        0,
        "stderr pipe must be full before releasing child stderr write"
    );

    // Release the job so it writes to stderr while the caller pipe is full.
    std::fs::write(&go_fifo, "go\n").expect("write go FIFO");
    let wrote = std::fs::read_to_string(&wrote_fifo).expect("read wrote FIFO");
    assert_eq!(wrote.trim(), "wrote");

    // While `agent run` is actively running with a saturated stderr pipe, the
    // shared open file description must still be blocking (no O_NONBLOCK leak).
    let live_flags = unsafe { libc::fcntl(err_wr.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        live_flags & libc::O_NONBLOCK,
        0,
        "agent run mutated O_NONBLOCK on inherited stderr pipe"
    );

    let runner_pid = runner.id() as libc::pid_t;
    let started = std::time::Instant::now();
    // SAFETY: sends SIGTERM to our own child runner by exact PID.
    unsafe { libc::kill(runner_pid, libc::SIGTERM) };
    let st = runner.wait().expect("runner exits promptly on SIGTERM");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "runner hung on full stderr pipe after SIGTERM: {:?}",
        started.elapsed()
    );
    assert_eq!(
        st.code(),
        Some(143),
        "expected SIGTERM exit 143 (not panic), got {st:?}"
    );
    assert_eq!(
        std::fs::read_to_string(&sig_file)
            .expect("child must have received SIGTERM")
            .trim(),
        "signalled"
    );

    let after_flags = unsafe { libc::fcntl(err_wr.as_raw_fd(), libc::F_GETFL) };
    assert_eq!(
        after_flags & libc::O_NONBLOCK,
        0,
        "inherited stderr pipe flags changed after agent run exited"
    );

    drop(err_wr);
    let mut err_file = std::fs::File::from(err_rd);
    let mut err_buf = Vec::new();
    err_file.read_to_end(&mut err_buf).unwrap();
    let stderr_text = String::from_utf8_lossy(&err_buf);
    assert!(
        !stderr_text.contains("panicked at"),
        "runner panicked on full stderr pipe:\n{stderr_text}"
    );
}
