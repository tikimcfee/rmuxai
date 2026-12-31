//! Go: internal/cli/resume_all_test.go. The Go registers a claude factory
//! that records the session each resume continues; here the agent's
//! launch.sh (the CLI's command line, with --resume <id>) says it, and the
//! claude CLI is testenv's stand-in (`exec cat`).

use std::sync::{Condvar, Mutex};
use std::time::Duration;

use agent_backend::EndReason;
use agent_bus::{Context, ResumeResponse};
use agent_service::{AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, StatusReport};
use agent_store::{Agent, Time};

use super::resume;
use super::resume::resume_agent;
use super::resume_all::{ResumeAllOpts, ResumeOne, run_resume_all_with};
use super::root::Ctx;
use super::spawn_continue_test::{claude_transcript, setup_continue};
use super::testenv::TestEnv;

/// Records an agent whose termd session is gone, as a reboot leaves it: its
/// last report is report (idle if empty), with transcript (or, without one,
/// session id session_id) as its session (Go: goneAgent).
pub fn gone_agent(
    env: &TestEnv,
    name: &str,
    parent: &str,
    backend: &str,
    transcript: &str,
    session_id: &str,
    mut report: StatusReport,
) {
    env.store()
        .create_agent(&Agent {
            name: name.into(),
            session_name: format!("rpc-cli-{name}"),
            backend: backend.into(),
            spawned_by: parent.into(),
            namespace: env.cfg.termd_namespace.clone(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    if report.status.is_empty() {
        report.status = AGENT_STATUS_IDLE;
    }
    report.transcript = transcript.into();
    report.session_id = session_id.into();
    env.service().report(name, report).unwrap();
}

/// The session the agent's CLI was launched to continue, from its
/// launch.sh ("" if none).
pub fn launched_resume(env: &TestEnv, name: &str) -> String {
    let script = std::fs::read_to_string(format!("{}/launch.sh", env.cfg.agent_dir(name)))
        .unwrap_or_default();
    let mut words = script.split_whitespace();
    while let Some(w) = words.next() {
        if w == "--resume" || w == "'--resume'" {
            return words.next().unwrap_or("").trim_matches('\'').to_string();
        }
    }
    String::new()
}

fn opts(resume_one: ResumeOne<'_>, parallel: usize) -> ResumeAllOpts<'_> {
    ResumeAllOpts {
        parallel,
        spacing: Duration::ZERO,
        resume_one,
        no_ready_check: false,
    }
}

const HOUR: Duration = Duration::from_secs(3600);

// After a reboot, resume --all brings back the agents it ended, parents
// first, and leaves the ones ended on purpose or that can't be resumed,
// saying why; --dry-run says the same and starts nothing.
#[test]
fn test_resume_all() {
    crate::require_termd!();
    let c = setup_continue(None);
    let (env, home, dir) = (&c.env, c.home.as_str(), c.a.as_str());
    let bg = Context::background();

    let (lead_id, helper_id, quit_id) = (
        "11111111-0000-0000-0000-000000000001",
        "11111111-0000-0000-0000-000000000002",
        "11111111-0000-0000-0000-000000000003",
    );
    gone_agent(
        env,
        "lead",
        "",
        "claude",
        &claude_transcript(home, lead_id, dir, "", HOUR),
        "",
        StatusReport::default(),
    );
    gone_agent(
        env,
        "lead-h",
        "lead",
        "claude",
        &claude_transcript(home, helper_id, dir, "", HOUR),
        "",
        StatusReport::default(),
    );
    gone_agent(
        env,
        "quitter",
        "",
        "claude",
        &claude_transcript(home, quit_id, dir, "", HOUR),
        "",
        StatusReport {
            status: AGENT_STATUS_ENDED,
            end_reason: EndReason::from("quit"),
            ..Default::default()
        },
    );
    gone_agent(env, "aid", "", "shell", "", "", StatusReport::default());
    gone_agent(env, "blank", "", "claude", "", "", StatusReport::default());

    let skips = [
        "skipped aid: agent aid runs shell: resume continues claude and agy sessions",
        "skipped blank: no session to resume agent blank on: its CLI never named one (agent logs blank --terminal shows what it did)",
        "skipped quitter: ended (quit), on purpose, not by a reboot: agent resume quitter resumes it",
    ];
    let one = |ctx: &Ctx, c: &Context, n: &str, s: bool, t: bool| resume_agent(ctx, c, n, s, t);
    run_resume_all_with(&env.ctx, &bg, true, "", false, false, &opts(&one, 4)).unwrap();
    let out = env.take_out();
    let want = [
        skips[0].to_string(),
        skips[1].to_string(),
        format!("would resume lead (claude) on session {lead_id}, in {dir}"),
        skips[2].to_string(),
        format!("would resume lead-h (claude) on session {helper_id}, in {dir}"),
        "Would resume 2 agents; nothing changed (dry run). Skipped 3. 1 agent still running."
            .to_string(),
    ]
    .join("\n")
        + "\n";
    assert_eq!(out, want, "--dry-run");
    for name in ["lead", "lead-h"] {
        assert!(
            !env.termd_ops()
                .session_exists(&format!("rpc-cli-{name}"))
                .unwrap_or(false),
            "--dry-run started {name}"
        );
    }

    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 4))
        .unwrap_or_else(|e| panic!("resume --all: {e:#}"));
    let out = env.take_out();
    let lines: Vec<&str> = out.trim_end_matches('\n').split('\n').collect();
    assert!(
        lines.len() == 6
            && lines[0] == skips[0]
            && lines[1] == skips[1]
            && lines[3] == skips[2]
            && lines[2].starts_with(&format!(
                "resumed lead (claude) on session {lead_id}, in {dir}"
            ))
            && lines[4].starts_with(&format!(
                "resumed lead-h (claude) on session {helper_id}, in {dir}"
            ))
            && lines[5] == "Resumed 2 agents. Skipped 3. 1 agent still running.",
        "resume --all printed:\n{out}"
    );
    assert_eq!(launched_resume(env, "lead"), lead_id);
    assert_eq!(launched_resume(env, "lead-h"), helper_id);
    for name in ["lead", "lead-h"] {
        assert!(
            env.termd_ops()
                .session_exists(&format!("rpc-cli-{name}"))
                .unwrap_or(false),
            "{name} has no termd session after resume --all"
        );
    }
    assert!(
        !env.termd_ops()
            .session_exists("rpc-cli-quitter")
            .unwrap_or(false),
        "resume --all resumed quitter, which ended on purpose"
    );

    // Nothing left that a reboot ended.
    let res = run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 4));
    let out = env.take_out();
    assert!(
        res.is_ok()
            && out.ends_with(
                "No agents here were ended by a reboot or a stopped g3d-termd. Skipped 3. 3 agents still running.\n"
            ),
        "second resume --all: {res:?}\n{out}"
    );
}

// resume --all brings back one depth of the tree at a time, a few at once
// within it, prints its lines in a stable order whatever order they finish
// in, and fails if any resume did. Inside an agent it covers every gone
// agent but that one.
#[test]
fn test_resume_all_order_and_parallel() {
    crate::require_termd!();
    let env = TestEnv::setup_cli();
    let tree = [
        ("p1", ""),
        ("p2", ""),
        ("p3", ""),
        ("p4", ""),
        ("h1", "p1"),
        ("h2", "p1"),
        ("hh", "h1"),
        ("q-h", "p3"),
    ];
    for (name, parent) in tree {
        gone_agent(
            &env,
            name,
            parent,
            "claude",
            "",
            &format!("sess-{name}"),
            StatusReport::default(),
        );
    }

    struct Seen {
        events: Vec<String>,
        active: usize,
        peak: usize,
    }
    let seen = Mutex::new(Seen {
        events: Vec::new(),
        active: 0,
        peak: 0,
    });
    let met = Condvar::new();
    let one =
        |_: &Ctx, _: &Context, name: &str, _: bool, _: bool| -> anyhow::Result<ResumeResponse> {
            {
                let mut s = seen.lock().unwrap();
                s.events.push(format!("start {name}"));
                s.active += 1;
                s.peak = s.peak.max(s.active);
                met.notify_all();
                // The first two each wait for the other to be running.
                if name == "p1" || name == "p2" {
                    let _ = met
                        .wait_timeout_while(s, Duration::from_secs(10), |s| s.peak < 2)
                        .unwrap();
                    // A quiet moment, for a resume over the limit to show.
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            {
                let mut s = seen.lock().unwrap();
                s.events.push(format!("end {name}"));
                s.active -= 1;
            }
            if name == "p3" {
                anyhow::bail!("boom");
            }
            Ok(ResumeResponse {
                name: name.into(),
                backend: "claude".into(),
                session_id: format!("sess-{name}"),
                cwd: "/w".into(),
                status: "idle".into(),
                ..Default::default()
            })
        };

    let bg = Context::background();
    let res = run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2));
    assert_eq!(
        res.map_err(|e| format!("{e:#}")),
        Err("1 of 8 resumes failed".to_string())
    );
    let want = "resumed p1 (claude) on session sess-p1, in /w: idle\n\
resumed p2 (claude) on session sess-p2, in /w: idle\n\
failed p3: boom\n\
resumed p4 (claude) on session sess-p4, in /w: idle\n\
resumed h1 (claude) on session sess-h1, in /w: idle\n\
resumed h2 (claude) on session sess-h2, in /w: idle\n\
resumed q-h (claude) on session sess-q-h, in /w: idle\n\
resumed hh (claude) on session sess-hh, in /w: idle\n\
Resumed 7 of 8 agents; 1 failed. 1 agent still running.\n";
    assert_eq!(env.take_out(), want);
    let s = seen.lock().unwrap();
    assert_eq!(s.peak, 2, "most resumed at once, want 2 (the limit)");
    let at = |event: &str| s.events.iter().position(|e| e == event).unwrap();
    for (name, parent) in tree {
        if !parent.is_empty() {
            assert!(
                at(&format!("start {name}")) > at(&format!("end {parent}")),
                "{name} started before its parent {parent} was back: {:?}",
                s.events
            );
        }
    }
    // Each depth finishes before the next starts.
    for p in ["p1", "p2", "p3", "p4"] {
        for h in ["h1", "h2", "q-h"] {
            assert!(
                at(&format!("start {h}")) > at(&format!("end {p}")),
                "{h} started before depth 0's {p} was done: {:?}",
                s.events
            );
        }
    }
    drop(s);

    // Inside agent p1: every gone agent but p1 itself, others' included.
    // (The stand-in started nothing, so every one is still ended (gone).)
    seen.lock().unwrap().events.clear();
    let res = run_resume_all_with(&env.ctx, &bg, false, "p1", false, false, &opts(&one, 2));
    let out = env.take_out();
    assert!(
        res.is_err()
            && out.matches("resumed ").count() == 6
            && out.contains("resumed hh ")
            && out.contains("resumed q-h ")
            && !out.contains("resumed p1 ")
            && out.contains("Resumed 6 of 7 agents; 1 failed."),
        "resume --all as p1: {res:?}\n{out}"
    );
}

#[test]
fn test_resume_args() {
    for (words, want) in [
        (vec!["--all", "lead"], "--all picks the agents itself"),
        (
            vec!["--all", "lead@hub"],
            "run agent resume --all on hub to resume its own, or agent resume lead@hub for that one",
        ),
        (
            vec!["--all", "--attach"],
            "--attach opens one agent's session, and --all resumes several",
        ),
        (vec!["--dry-run", "lead"], "--dry-run goes with --all"),
        (
            vec!["--no-ready-check", "lead"],
            "--no-ready-check goes with --all",
        ),
        (vec![], "accepts 1 arg"),
    ] {
        let mut env = TestEnv::new();
        let mut line = vec!["resume"];
        line.extend(words.iter().copied());
        let (_, res) = env.run(&line);
        let err = res.expect_err("an argument error");
        assert!(
            format!("{err:#}").contains(want),
            "{words:?}: {err:#}, want {want:?}"
        );
    }
    // The good shapes pass the argument check (they fail later, here,
    // for want of a termd or an agent).
    for words in [
        vec!["--all", "--dry-run"],
        vec!["--all", "--no-ready-check"],
        vec!["lead"],
    ] {
        let mut env = TestEnv::new();
        let mut line = vec!["resume"];
        line.extend(words.iter().copied());
        let (_, res) = env.run(&line);
        if let Err(e) = res {
            let e = format!("{e:#}");
            assert!(!e.contains("Usage:"), "{words:?}: an argument error: {e}");
        }
    }
}

// An agy conversation whose workspace agy hasn't recorded yet (its prompts'
// history lines carry no conversation id) resumes in the directory the
// agent's record says its session ran in.
#[test]
fn test_resume_session_agy_without_workspace() {
    crate::require_termd!();
    let c = setup_continue(None);
    let (env, home, dir) = (&c.env, c.home.as_str(), c.a.as_str());
    let conv = "320ae9a3-0000-0000-0000-000000000001";
    let base = format!("{home}/.gemini/antigravity-cli");
    let path = format!("{base}/brain/{conv}/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
    // No presence lock for it: agy doesn't hold it open.
    std::fs::create_dir_all(format!("{base}/presence")).unwrap();
    std::fs::write(&path, "{\"type\":\"USER_INPUT\",\"content\":\"hi\"}\n").unwrap();
    std::fs::write(
        format!("{base}/history.jsonl"),
        format!("{{\"display\":\"hi\",\"timestamp\":1,\"workspace\":\"{dir}\"}}\n"),
    )
    .unwrap();
    env.store()
        .create_agent(&Agent {
            name: "ag".into(),
            session_name: "rpc-cli-ag".into(),
            backend: "agy".into(),
            cwd: dir.into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "ag",
            StatusReport {
                status: AGENT_STATUS_IDLE,
                transcript: path.clone(),
                session_id: conv.into(),
                ..Default::default()
            },
        )
        .unwrap();
    let mut agent = env.service().agent("ag").unwrap();
    let s = resume::resume_session(&env.ctx, &agent).unwrap_or_else(|e| panic!("{e:#}"));
    assert!(
        s.session_id == conv && s.cwd == dir,
        "resume_session = {} in {:?}; want {conv} in {dir}",
        s.session_id,
        s.cwd
    );

    agent.cwd = String::new();
    let err = resume::resume_session(&env.ctx, &agent).expect_err("no cwd");
    assert!(
        format!("{err:#}").contains("recorded no working directory"),
        "with no cwd anywhere: {err:#}"
    );
}

#[cfg(unix)]
fn write_exec_script(dir: &std::path::Path, name: &str, body: &str) -> String {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join(name);
    std::fs::write(&path, body).unwrap();
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path.to_string_lossy().into_owned()
}

/// Minimal `Ops` stand-in with no live sessions (so recorded agents look
/// `ended (gone)`, as after a reboot), optionally counting `ensure_daemon`.
struct GoneTerm {
    ensured: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    started_resumes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ensured_before_resume: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl GoneTerm {
    fn new() -> Self {
        Self {
            ensured: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            started_resumes: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            ensured_before_resume: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

impl agent_termd::Ops for GoneTerm {
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(false)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
    }
    fn ensure_daemon(&self) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        self.ensured.fetch_add(1, Ordering::SeqCst);
        if self.started_resumes.load(Ordering::SeqCst) == 0 {
            self.ensured_before_resume.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[cfg(unix)]
#[test]
fn test_resume_all_ready_command_protocol_dry_run_and_short_circuit() {
    let _int_guard = super::signals::INTERRUPT_TESTS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut env = TestEnv::new();
    env.ctx.set_termd(std::sync::Arc::new(GoneTerm::new()));
    env.store()
        .create_agent(&Agent {
            name: "a1".into(),
            session_name: "rpc-cli-a1".into(),
            backend: "agy".into(),
            cwd: "/work/demo".into(),
            namespace: env.cfg.termd_namespace.clone(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.service()
        .report(
            "a1",
            StatusReport {
                status: AGENT_STATUS_IDLE,
                session_id: "sess-a1".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let tmp = super::testenv::temp_dir("resume-ready-proto-");
    let req_out = tmp.path().join("req.json");
    let marker = tmp.path().join("ran");
    let script = write_exec_script(
        tmp.path(),
        "ready.sh",
        &format!(
            "#!/bin/sh\n\
             touch '{}'\n\
             cat > '{}'\n\
             printf '{{\"ready\":false,\"detail\":\"waiting for host\"}}\\n'\n\
             printf '{{\"ready\":true,\"detail\":\"host ready\"}}\\n'\n",
            marker.display(),
            req_out.display()
        ),
    );

    let mut cfg = env.ctx.cfg().clone();
    cfg.host = "testhost".into();
    cfg.resume.ready_command = vec![script.clone(), "--mode".into(), "boot".into()];
    cfg.resume.ready_timeout = Duration::from_secs(60);
    env.ctx.replace_cfg(cfg);

    let resumed_count = std::sync::atomic::AtomicUsize::new(0);
    let one =
        |_: &Ctx, _: &Context, name: &str, _: bool, _: bool| -> anyhow::Result<ResumeResponse> {
            resumed_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ResumeResponse {
                name: name.into(),
                backend: "agy".into(),
                session_id: format!("sess-{name}"),
                cwd: "/work/demo".into(),
                status: "idle".into(),
                ..Default::default()
            })
        };

    let bg = Context::background();
    // 1) --dry-run reports what it would run without executing the script.
    run_resume_all_with(&env.ctx, &bg, true, "", false, false, &opts(&one, 2)).unwrap();
    let dry_out = env.take_out();
    assert!(
        dry_out.starts_with(&format!(
            "ready check: would run {script} --mode boot (timeout 1m0s)\n"
        )),
        "unexpected dry-run stdout:\n{dry_out}"
    );
    assert!(!marker.exists(), "--dry-run must not execute ready_command");
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 2) Live run passes structured JSON request, streams progress to stderr, then resumes.
    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap();
    assert!(marker.exists(), "ready_command should have run");
    let req_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&req_out).unwrap()).unwrap();
    assert_eq!(req_json["version"], 1);
    assert_eq!(req_json["host"], "testhost");
    assert_eq!(req_json["timeout_ms"], 60_000);
    let agents = req_json["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["name"], "a1");
    assert_eq!(agents[0]["backend"], "agy");
    assert_eq!(agents[0]["cwd"], "/work/demo");
    assert_eq!(agents[0]["namespace"], env.cfg.termd_namespace);

    let err_out = env.take_err();
    assert!(
        err_out.contains("resume ready: waiting for host")
            && err_out.contains("resume ready: host ready"),
        "expected progress lines on stderr, got:\n{err_out}"
    );
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // 3) Zero agents picked (caller skips itself) must not invoke ready_command.
    std::fs::remove_file(&marker).unwrap();
    run_resume_all_with(&env.ctx, &bg, false, "a1", false, false, &opts(&one, 2)).unwrap();
    assert!(
        !marker.exists(),
        "ready_command must not run when zero agents are picked"
    );
}

#[cfg(unix)]
fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // Treat already-exited zombies awaiting asynchronous init reaping as dead
    // (on Linux `/proc/<pid>/stat` has state `'Z'` right after the closing `)`).
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some(after_comm) = stat.rsplit_once(')').map(|(_, rest)| rest.trim_start())
        && after_comm.starts_with('Z')
    {
        return false;
    }
    // SAFETY: signal 0 only checks whether `pid` exists.
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Waits up to `bound` for a SIGKILLed child PID to be reaped by init/subreaper
/// so the assertion is race-free under load while still catching a surviving
/// `sleep 30` child immediately.
#[cfg(unix)]
fn assert_pid_dead(pid: i32, bound: Duration, label: &str) {
    let deadline = std::time::Instant::now() + bound;
    while pid_alive(pid) {
        assert!(
            std::time::Instant::now() < deadline,
            "{label} pid {pid} still alive after {bound:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn wait_for_pid_file(path: &std::path::Path) -> i32 {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok(text) = std::fs::read_to_string(path)
            && let Ok(pid) = text.trim().parse::<i32>()
            && pid > 0
        {
            return pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "pid file {} never populated",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn test_resume_all_ready_command_refusal_failure_timeout_and_bypass() {
    let _int_guard = super::signals::INTERRUPT_TESTS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut env = TestEnv::new();
    env.ctx.set_termd(std::sync::Arc::new(GoneTerm::new()));
    gone_agent(
        &env,
        "a1",
        "",
        "agy",
        "",
        "sess-a1",
        StatusReport::default(),
    );

    let tmp = super::testenv::temp_dir("resume-ready-fail-");
    let refuse_script = write_exec_script(
        tmp.path(),
        "refuse.sh",
        "#!/bin/sh\nprintf '{\"ready\":false,\"detail\":\"keyring locked\"}\\n'\nexit 0\n",
    );
    let fail_script = write_exec_script(
        tmp.path(),
        "fail.sh",
        "#!/bin/sh\necho 'network unreachable' >&2\nexit 7\n",
    );
    let hang_pid_file = tmp.path().join("hang.pid");
    let hang_script = write_exec_script(
        tmp.path(),
        "hang.sh",
        &format!(
            "#!/bin/sh\n\
             printf '{{\"ready\":false,\"detail\":\"still waiting\"}}\\n'\n\
             sleep 30 &\n\
             echo $! > '{}'\n\
             wait\n",
            hang_pid_file.display()
        ),
    );
    let trap_pid_file = tmp.path().join("trap.pid");
    let trap_script = write_exec_script(
        tmp.path(),
        "trap.sh",
        &format!(
            "#!/bin/sh\n\
             (trap '' TERM; sleep 30 & echo $! > '{}'; wait) &\n\
             wait\n",
            trap_pid_file.display()
        ),
    );
    let setsid_pid_file = tmp.path().join("setsid.pid");
    let setsid_script = write_exec_script(
        tmp.path(),
        "setsid.sh",
        &format!(
            "#!/bin/sh\n\
             setsid sleep 30 </dev/null &\n\
             echo $! > '{}'\n\
             sleep 30\n",
            setsid_pid_file.display()
        ),
    );
    let bg_exit_pid_file = tmp.path().join("bg_exit.pid");
    let bg_exit_script = write_exec_script(
        tmp.path(),
        "bg_exit.sh",
        &format!(
            "#!/bin/sh\n\
             sleep 30 &\n\
             echo $! > '{}'\n\
             printf '{{\"ready\":true,\"detail\":\"daemon spawned\"}}\\n'\n\
             exit 0\n",
            bg_exit_pid_file.display()
        ),
    );

    let resumed_count = std::sync::atomic::AtomicUsize::new(0);
    let one =
        |_: &Ctx, _: &Context, name: &str, _: bool, _: bool| -> anyhow::Result<ResumeResponse> {
            resumed_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ResumeResponse {
                name: name.into(),
                backend: "agy".into(),
                session_id: format!("sess-{name}"),
                cwd: "/w".into(),
                status: "idle".into(),
                ..Default::default()
            })
        };
    let bg = Context::background();

    // 1) Exit 0 with ready:false must fail and launch 0 agents.
    let mut cfg = env.ctx.cfg().clone();
    cfg.resume.ready_command = vec![refuse_script];
    cfg.resume.ready_timeout = Duration::from_secs(5);
    env.ctx.replace_cfg(cfg.clone());
    let err = format!(
        "{:#}",
        run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap_err()
    );
    assert!(
        err.contains("refused")
            && err.contains("keyring locked")
            && err.contains("--no-ready-check"),
        "unexpected refusal error: {err}"
    );
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 2) Non-zero exit must fail with stderr detail and launch 0 agents.
    cfg.resume.ready_command = vec![fail_script];
    env.ctx.replace_cfg(cfg.clone());
    let err = format!(
        "{:#}",
        run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap_err()
    );
    assert!(
        err.contains("exit status 7")
            && err.contains("network unreachable")
            && err.contains("--no-ready-check"),
        "unexpected failure error: {err}"
    );
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 3) Timeout kills process group promptly (proves kill happened, not sleep expiry).
    cfg.resume.ready_command = vec![hang_script];
    cfg.resume.ready_timeout = Duration::from_millis(200);
    env.ctx.replace_cfg(cfg.clone());
    let t0 = std::time::Instant::now();
    let err = format!(
        "{:#}",
        run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap_err()
    );
    let elapsed = t0.elapsed();
    assert!(
        err.contains("timed out")
            && err.contains("still waiting")
            && err.contains("--no-ready-check"),
        "unexpected timeout error: {err}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "timeout did not kill child promptly: elapsed={elapsed:?}"
    );
    if let Ok(text) = std::fs::read_to_string(&hang_pid_file)
        && let Ok(pid) = text.trim().parse::<i32>()
    {
        assert_pid_dead(pid, Duration::from_secs(2), "timeout child");
    }
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 4) D2a: group member trapping SIGTERM is unconditionally SIGKILLed after leader teardown.
    cfg.resume.ready_command = vec![trap_script];
    cfg.resume.ready_timeout = Duration::from_millis(200);
    env.ctx.replace_cfg(cfg.clone());
    let t0 = std::time::Instant::now();
    let err = format!(
        "{:#}",
        run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap_err()
    );
    let elapsed = t0.elapsed();
    assert!(err.contains("timed out"), "expected timeout error: {err}");
    assert!(
        elapsed < Duration::from_secs(3),
        "TERM-trapping member hung timeout teardown: elapsed={elapsed:?}"
    );
    if let Ok(text) = std::fs::read_to_string(&trap_pid_file)
        && let Ok(pid) = text.trim().parse::<i32>()
    {
        assert_pid_dead(pid, Duration::from_secs(2), "TERM-trapping group member");
    }
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 5) D2b: setsid descendant holding stdout open cannot hang timeout return.
    cfg.resume.ready_command = vec![setsid_script];
    cfg.resume.ready_timeout = Duration::from_millis(200);
    env.ctx.replace_cfg(cfg.clone());
    let t0 = std::time::Instant::now();
    let err = format!(
        "{:#}",
        run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap_err()
    );
    let elapsed = t0.elapsed();
    if let Ok(text) = std::fs::read_to_string(&setsid_pid_file)
        && let Ok(pid) = text.trim().parse::<i32>()
    {
        // Clean up the test's own setsid sleep process immediately.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
    }
    assert!(err.contains("timed out"), "expected timeout error: {err}");
    assert!(
        elapsed < Duration::from_secs(3),
        "setsid descendant hung timeout return: elapsed={elapsed:?}"
    );
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // 6) D1: exit 0 with a background child holding stdout open returns promptly (bounded EOF drain).
    cfg.resume.ready_command = vec![bg_exit_script];
    cfg.resume.ready_timeout = Duration::from_secs(5);
    env.ctx.replace_cfg(cfg.clone());
    let t0 = std::time::Instant::now();
    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 2)).unwrap();
    let elapsed = t0.elapsed();
    if let Ok(text) = std::fs::read_to_string(&bg_exit_pid_file)
        && let Ok(pid) = text.trim().parse::<i32>()
    {
        // Clean up the test's own backgrounded sleep process immediately.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
    }
    assert!(
        elapsed < Duration::from_secs(2),
        "exit 0 with surviving pipe holder hung: elapsed={elapsed:?}"
    );
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // 7) --no-ready-check bypasses a failing command and resumes cleanly.
    cfg.resume.ready_command = vec![tmp.path().join("fail.sh").to_string_lossy().into_owned()];
    env.ctx.replace_cfg(cfg);
    let mut bypass = opts(&one, 2);
    bypass.no_ready_check = true;
    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &bypass).unwrap();
    assert_eq!(resumed_count.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[cfg(unix)]
#[test]
fn test_resume_all_ready_command_interrupt_kills_group_and_ignores_large_stdin() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let _int_guard = super::signals::INTERRUPT_TESTS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut env = TestEnv::new();
    env.ctx.set_termd(Arc::new(GoneTerm::new()));

    // Create 128 gone agents (~15+ KiB stdin payload) to also exercise
    // large-payload stdin handling when a command exits immediately.
    for i in 0..128 {
        gone_agent(
            &env,
            &format!("ag-{i:03}"),
            "",
            "agy",
            "",
            &format!("sess-{i:03}"),
            StatusReport::default(),
        );
    }

    let tmp = super::testenv::temp_dir("resume-ready-int-");
    let fast_exit = write_exec_script(tmp.path(), "fast.sh", "#!/bin/sh\nexit 0\n");
    let int_pid_file = tmp.path().join("int.pid");
    let int_script = write_exec_script(
        tmp.path(),
        "int.sh",
        &format!(
            "#!/bin/sh\n\
             sleep 30 &\n\
             echo $! > '{}'\n\
             wait\n",
            int_pid_file.display()
        ),
    );

    let resumed = Arc::new(AtomicUsize::new(0));
    let resumed_cb = Arc::clone(&resumed);
    let one = move |_: &Ctx,
                    _: &Context,
                    name: &str,
                    _: bool,
                    _: bool|
          -> anyhow::Result<ResumeResponse> {
        resumed_cb.fetch_add(1, Ordering::SeqCst);
        Ok(ResumeResponse {
            name: name.into(),
            backend: "agy".into(),
            session_id: format!("sess-{name}"),
            cwd: "/w".into(),
            status: "idle".into(),
            ..Default::default()
        })
    };
    let bg = Context::background();

    // 1) Stdin-ignoring command with 128 agents succeeds cleanly without EPIPE error.
    let mut cfg = env.ctx.cfg().clone();
    cfg.resume.ready_command = vec![fast_exit];
    cfg.resume.ready_timeout = Duration::from_secs(5);
    env.ctx.replace_cfg(cfg.clone());
    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 4)).unwrap();
    assert_eq!(resumed.load(Ordering::SeqCst), 128);

    // 2) D4: Ctrl-C / SIGINT terminates the isolated process group and leaves no orphan.
    resumed.store(0, Ordering::SeqCst);
    cfg.resume.ready_command = vec![int_script];
    cfg.resume.ready_timeout = Duration::from_secs(30);
    env.ctx.replace_cfg(cfg);

    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let pid_file_bg = int_pid_file.clone();
    let t0 = std::time::Instant::now();
    let mut child_pid = 0;
    let res = std::thread::scope(|scope| {
        let killer = scope.spawn(move || {
            let pid = wait_for_pid_file(&pid_file_bg);
            super::signals::interrupt_until(|| done_bg.load(Ordering::SeqCst));
            pid
        });
        let r = run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 4));
        done.store(true, Ordering::SeqCst);
        child_pid = killer.join().unwrap();
        r
    });
    let elapsed = t0.elapsed();
    let err = format!("{:#}", res.expect_err("interrupt must fail ready check"));
    assert!(
        err.contains("interrupted"),
        "expected interrupted error: {err}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "interrupt took too long: {elapsed:?}"
    );
    assert_pid_dead(child_pid, Duration::from_secs(2), "interrupted child");
    assert_eq!(resumed.load(Ordering::SeqCst), 0);
}

#[test]
fn test_resume_all_prewarms_termd_daemon_once_before_parallel_wave() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let env = TestEnv::new();
    let term = GoneTerm::new();
    let ensured = Arc::clone(&term.ensured);
    let started_resumes = Arc::clone(&term.started_resumes);
    let ensured_before_resume = Arc::clone(&term.ensured_before_resume);
    env.ctx.set_termd(Arc::new(term));

    for name in ["a1", "a2", "a3"] {
        gone_agent(
            &env,
            name,
            "",
            "claude",
            "",
            &format!("sess-{name}"),
            StatusReport::default(),
        );
    }

    let one =
        |_: &Ctx, _: &Context, name: &str, _: bool, _: bool| -> anyhow::Result<ResumeResponse> {
            started_resumes.fetch_add(1, Ordering::SeqCst);
            Ok(ResumeResponse {
                name: name.into(),
                backend: "claude".into(),
                session_id: format!("sess-{name}"),
                cwd: "/w".into(),
                status: "idle".into(),
                ..Default::default()
            })
        };
    let bg = Context::background();
    run_resume_all_with(&env.ctx, &bg, false, "", false, false, &opts(&one, 4)).unwrap();

    assert_eq!(
        ensured.load(Ordering::SeqCst),
        1,
        "ensure_daemon must run once per unique namespace"
    );
    assert_eq!(
        ensured_before_resume.load(Ordering::SeqCst),
        1,
        "ensure_daemon must complete before any parallel resume starts"
    );
    assert_eq!(started_resumes.load(Ordering::SeqCst), 3);
}
