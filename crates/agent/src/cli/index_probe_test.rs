use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;

use agent_index::query::{Hit, RerankInfo, SearchResult};

use super::*;

/// A checkout (src/a.rs, src/c.rs), a log and a socket path, in a temp dir.
struct Env {
    _dir: tempfile::TempDir,
    root: PathBuf,
    log: PathBuf,
    socket: PathBuf,
}

fn env() -> Env {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::create_dir_all(root.join("repo/src")).unwrap();
    std::fs::write(root.join("repo/src/a.rs"), "x").unwrap();
    std::fs::write(root.join("repo/src/c.rs"), "x").unwrap();
    Env {
        log: root.join("q.jsonl"),
        socket: root.join("index.sock"),
        root,
        _dir: dir,
    }
}

impl Env {
    fn repo(&self) -> String {
        self.root.join("repo").to_string_lossy().into_owned()
    }

    fn file(&self, rel: &str) -> String {
        self.root
            .join("repo")
            .join(rel)
            .to_string_lossy()
            .into_owned()
    }

    /// A server that answers one request with `resp` and hands back the
    /// request it read.
    fn serve(&self, resp: serve::Response) -> std::thread::JoinHandle<serve::Request> {
        let l = UnixListener::bind(&self.socket).unwrap();
        std::thread::spawn(move || {
            let (s, _) = l.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&s).read_line(&mut line).unwrap();
            let mut w = &s;
            let mut out = serde_json::to_vec(&resp).unwrap();
            out.push(b'\n');
            w.write_all(&out).unwrap();
            serde_json::from_str(&line).unwrap()
        })
    }

    fn run(&self, cfg: &Config, payload: &[u8]) -> Option<Outcome> {
        run(cfg, &self.socket, &self.log, payload, "lead", "hub")
    }

    fn last(&self) -> Entry {
        let text = std::fs::read_to_string(&self.log).unwrap();
        serde_json::from_str(text.lines().last().unwrap()).unwrap()
    }
}

fn payload(cwd: &str, command: &str, stdout: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "session_id": "s-1",
        "transcript_path": "/x.jsonl",
        "cwd": cwd,
        "hook_event_name": "PostToolUse",
        "tool_name": "Bash",
        "tool_input": {"command": command, "description": "Search"},
        "tool_response": {"stdout": stdout, "stderr": "", "interrupted": false, "isImage": false},
        "tool_use_id": "toolu_01",
        "agent_id": null,
        "agent_type": "Explore"
    }))
    .unwrap()
}

fn hit(path: &str, rerank: f64) -> Hit {
    serde_json::from_value(serde_json::json!({
        "rank": 1, "id": format!("p:{path}"), "kind": "file", "file_kind": "source",
        "project": "p", "freshness": "seed", "path": path, "line": 0, "title": path,
        "summary": "What it does. More.", "why": "", "untracked": false, "matched": [],
        "score": 0.5, "explain": [], "rerank": rerank
    }))
    .unwrap()
}

fn answer(hits: Vec<Hit>, top: f64) -> serve::Response {
    let mut r: SearchResult = agent_index::remote::empty_result("q");
    r.hits = hits;
    r.rerank = Some(RerankInfo {
        ok: true,
        top: Some(top),
        ..Default::default()
    });
    serve::Response {
        result: Some(r),
        ..Default::default()
    }
}

#[test]
fn hints_what_the_search_missed_once() {
    let e = env();
    let cfg = Config::default();
    let srv = e.serve(answer(
        vec![hit(&e.file("src/a.rs"), 0.9), hit(&e.file("src/c.rs"), 0.8)],
        0.9,
    ));
    let p = payload(&e.repo(), "rg -n foo_bar", "src/a.rs:3:let foo_bar = 1;\n");
    let o = e.run(&cfg, &p).unwrap();
    let req = srv.join().unwrap();
    assert_eq!(req.query, "foo_bar");
    assert_eq!(req.corpus, CORPORA);
    assert_eq!(req.who, "probe:lead");
    assert!(req.skip_stage2, "latency-bounded probes must skip Stage 2");
    let out: serde_json::Value = serde_json::from_slice(&o.output.unwrap()).unwrap();
    assert_eq!(out["hookSpecificOutput"]["hookEventName"], "PostToolUse");
    let text = out["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(text.contains(&e.file("src/c.rs")), "{text}");
    assert!(!text.contains(&e.file("src/a.rs")), "{text}");
    let logged = e.last();
    let pr = logged.probe.unwrap();
    assert!(pr.hinted && pr.answered);
    assert_eq!((pr.seen.as_str(), pr.found, pr.overlap), ("files", 1, 1));
    assert_eq!(logged.subagent, "Explore");
    assert_eq!(logged.agent.as_deref(), Some("lead"));
    // The same words again in the session: no ask (no server is up), no hint.
    let o = e.run(&cfg, &p).unwrap();
    assert!(o.output.is_none());
    assert_eq!(e.last().probe.unwrap().quiet, "already hinted");
}

#[test]
fn stays_quiet_and_says_why() {
    let e = env();
    let cfg = Config::default();
    // No server: down, not an error, and not answered.
    let o = e
        .run(&cfg, &payload(&e.repo(), "rg -n foo_bar", ""))
        .unwrap();
    assert!(o.output.is_none());
    let l = e.last();
    let pr = l.probe.unwrap();
    assert_eq!(
        (pr.quiet.as_str(), pr.answered, pr.seen.as_str()),
        ("index server down", false, "empty")
    );
    assert!(l.error.is_none());
    // Output a pipe changed: not asked.
    let o = e
        .run(&cfg, &payload(&e.repo(), "rg foo_bar | wc -l", "3\n"))
        .unwrap();
    assert!(o.output.is_none());
    assert_eq!(e.last().probe.unwrap().quiet, "unreadable output");
    // The server refuses (another build): an error, logged.
    let srv = e.serve(serve::Response {
        error: Some("another build of agent serves this socket".into()),
        ..Default::default()
    });
    assert!(
        e.run(&cfg, &payload(&e.repo(), "rg -n baz_qux", ""))
            .unwrap()
            .output
            .is_none()
    );
    srv.join().unwrap();
    let l = e.last();
    assert_eq!(l.probe.unwrap().quiet, "index error");
    assert!(l.error.unwrap().contains("another build"));
}

#[test]
fn weak_answers_and_the_cap_say_nothing() {
    let e = env();
    let mut cfg = Config::default();
    let srv = e.serve(answer(vec![hit(&e.file("src/c.rs"), 0.1)], 0.1));
    assert!(
        e.run(&cfg, &payload(&e.repo(), "rg -n foo_bar", ""))
            .unwrap()
            .output
            .is_none()
    );
    srv.join().unwrap();
    assert_eq!(e.last().probe.unwrap().quiet, "weak");
    std::fs::remove_file(&e.socket).unwrap();
    cfg.probe.max_per_session = 0;
    let srv = e.serve(answer(vec![hit(&e.file("src/c.rs"), 0.9)], 0.9));
    assert!(
        e.run(&cfg, &payload(&e.repo(), "rg -n other_name", ""))
            .unwrap()
            .output
            .is_none()
    );
    srv.join().unwrap();
    assert_eq!(e.last().probe.unwrap().quiet, "session cap");
}

#[test]
fn not_a_search_is_not_probed() {
    let e = env();
    let cfg = Config::default();
    for p in [
        payload(&e.repo(), "cargo test 2>&1 | rg FAILED", ""),
        payload(
            &e.repo(),
            "rg 'sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'",
            "",
        ),
        b"not json".to_vec(),
    ] {
        assert!(e.run(&cfg, &p).is_none());
    }
    assert!(!e.log.exists(), "nothing logged");
    assert!(holds(b"x \"Bash\" y", b"\"Bash\"") && !holds(b"Bashful", b"\"Bash\""));
}

#[test]
fn background_and_interrupted_calls_dont_say_empty() {
    let e = env();
    let cfg = Config::default();
    let with = |key: &str, field: &str| {
        let mut v: serde_json::Value =
            serde_json::from_slice(&payload(&e.repo(), "rg -n foo_bar", "")).unwrap();
        v[key][field] = serde_json::Value::Bool(true);
        serde_json::to_vec(&v).unwrap()
    };
    // Backgrounded: the call returned before the search printed.
    assert!(
        e.run(&cfg, &with("tool_input", "run_in_background"))
            .is_none()
    );
    // Interrupted: its output is part of it.
    let o = e.run(&cfg, &with("tool_response", "interrupted")).unwrap();
    assert!(o.output.is_none());
    let pr = e.last().probe.unwrap();
    assert_eq!(
        (pr.seen.as_str(), pr.quiet.as_str()),
        ("unreadable", "unreadable output")
    );
}

fn grep_payload(cwd: &str, pattern: &str, path: Option<&str>, resp: serde_json::Value) -> Vec<u8> {
    let mut input = serde_json::json!({ "pattern": pattern });
    if let Some(p) = path {
        input["path"] = serde_json::Value::String(p.into());
    }
    serde_json::to_vec(&serde_json::json!({
        "session_id": "s-grep",
        "transcript_path": "/x.jsonl",
        "cwd": cwd,
        "hook_event_name": "PostToolUse",
        "tool_name": "Grep",
        "tool_input": input,
        "tool_response": resp,
        "tool_use_id": "toolu_02",
        "agent_id": null,
        "agent_type": "Explore"
    }))
    .unwrap()
}

#[test]
fn probes_native_grep_and_filtered_bash_with_code_hint() {
    let e = env();
    // Mark repo as a Cargo workspace so single-identifier hints route to agent code.
    std::fs::write(e.root.join("repo/Cargo.toml"), "[package]\nname = \"x\"\n").unwrap();
    let cfg = Config::default();

    // 1. Native Grep (files_with_matches) hints missed file and routes to agent code inspect.
    let srv = e.serve(answer(
        vec![hit(&e.file("src/a.rs"), 0.9), hit(&e.file("src/c.rs"), 0.8)],
        0.9,
    ));
    let p = grep_payload(
        &e.repo(),
        "foo_bar",
        None,
        serde_json::json!({
            "mode": "files_with_matches",
            "filenames": ["src/a.rs"],
            "numFiles": 1
        }),
    );
    let o = e.run(&cfg, &p).unwrap();
    let req = srv.join().unwrap();
    assert_eq!(req.query, "foo_bar");
    let out: serde_json::Value = serde_json::from_slice(&o.output.unwrap()).unwrap();
    let text = out["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(text.contains(&e.file("src/c.rs")), "{text}");
    assert!(text.contains("agent code inspect \"foo_bar\""), "{text}");
    assert!(text.contains("agent index brief \"foo_bar\""), "{text}");
    let pr = e.last().probe.unwrap();
    assert_eq!(
        (pr.tool.as_str(), pr.seen.as_str(), pr.found, pr.overlap),
        ("Grep", "files", 1, 1)
    );
    assert!(pr.hinted && pr.answered);

    // 2. Native Grep on a single file or secret pattern is skipped.
    assert!(
        e.run(
            &cfg,
            &grep_payload(
                &e.repo(),
                "foo_bar",
                Some("src/a.rs"),
                serde_json::json!({"mode": "content", "content": "src/a.rs:1:x"}),
            )
        )
        .is_none()
    );
    assert!(
        e.run(
            &cfg,
            &grep_payload(
                &e.repo(),
                "sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                None,
                serde_json::json!({"mode": "files_with_matches", "filenames": []}),
            )
        )
        .is_none()
    );

    // 3. Native Grep in content mode (multi-word query -> brief only, no code inspect).
    std::fs::remove_file(&e.socket).unwrap();
    let srv = e.serve(answer(
        vec![hit(&e.file("src/a.rs"), 0.9), hit(&e.file("src/c.rs"), 0.8)],
        0.9,
    ));
    let p = grep_payload(
        &e.repo(),
        "held messages",
        Some("src"),
        serde_json::json!({
            "mode": "content",
            "numFiles": 0,
            "filenames": [],
            "content": "src/a.rs:2:// held messages\n",
            "numLines": 1
        }),
    );
    let o = e.run(&cfg, &p).unwrap();
    srv.join().unwrap();
    let out: serde_json::Value = serde_json::from_slice(&o.output.unwrap()).unwrap();
    let text = out["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(
        text.contains("agent index brief \"held messages\""),
        "{text}"
    );
    assert!(!text.contains("agent code inspect"), "{text}");

    // 4. Bash rg piped through `cut -c1-140 | head -20` now gets answered & hinted.
    std::fs::remove_file(&e.socket).unwrap();
    let srv = e.serve(answer(
        vec![hit(&e.file("src/a.rs"), 0.9), hit(&e.file("src/c.rs"), 0.8)],
        0.9,
    ));
    let p = payload(
        &e.repo(),
        "rg -n baz_qux src/ | cut -c1-140 | head -20",
        "src/a.rs:5:let baz_qux = 1;\n",
    );
    let o = e.run(&cfg, &p).unwrap();
    srv.join().unwrap();
    assert!(o.output.is_some());
    let pr = e.last().probe.unwrap();
    assert!(pr.hinted && pr.answered);
    assert_eq!((pr.seen.as_str(), pr.found, pr.overlap), ("files", 1, 1));

    // 5. `fd` filename searches and cross-repo searches do not route to bare
    // `agent code inspect`, and Grep input `offset` guards empty output.
    std::fs::remove_file(&e.socket).unwrap();
    let srv = e.serve(answer(vec![hit(&e.file("src/c.rs"), 0.8)], 0.8));
    let p = payload(&e.repo(), "fd foo_file", "");
    let o = e.run(&cfg, &p).unwrap();
    srv.join().unwrap();
    let out: serde_json::Value = serde_json::from_slice(&o.output.unwrap()).unwrap();
    let text = out["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(!text.contains("agent code inspect"), "{text}");
    assert!(text.contains("agent index brief \"foo_file\""), "{text}");

    let mut offset_payload: serde_json::Value = serde_json::from_slice(&grep_payload(
        &e.repo(),
        "offset_probe",
        None,
        serde_json::json!({"mode": "files_with_matches", "filenames": [], "numFiles": 0}),
    ))
    .unwrap();
    offset_payload["tool_input"]["offset"] = serde_json::json!(10);
    let o = e
        .run(&cfg, &serde_json::to_vec(&offset_payload).unwrap())
        .unwrap();
    assert!(o.output.is_none());
    assert_eq!(e.last().probe.unwrap().quiet, "unreadable output");

    // 6. Cross-repo `git -C <other-cargo-repo> grep` from a non-Cargo cwd
    // must NOT suggest bare `agent code inspect` (which runs in session cwd).
    let notes = e.root.join("notes");
    std::fs::create_dir_all(&notes).unwrap();
    std::fs::remove_file(&e.socket).unwrap();
    let srv = e.serve(answer(vec![hit(&e.file("src/c.rs"), 0.8)], 0.8));
    let cmd = format!("git -C {} grep cross_repo_sym", e.repo());
    let p = payload(&notes.to_string_lossy(), &cmd, "");
    let o = e.run(&cfg, &p).unwrap();
    srv.join().unwrap();
    let out: serde_json::Value = serde_json::from_slice(&o.output.unwrap()).unwrap();
    let text = out["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap();
    assert!(!text.contains("agent code inspect"), "{text}");
    assert!(
        text.contains("agent index brief \"cross_repo_sym\""),
        "{text}"
    );
}
