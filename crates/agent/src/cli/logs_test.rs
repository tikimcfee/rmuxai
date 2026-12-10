//! Go: internal/cli/logs_test.go (and remote_ops_test.go's cases of agent
//! logs name@host, which run build_logs on the serving side).
use std::sync::atomic::Ordering;

use agent_transcript::{
    Image, KIND_PROMPT, KIND_SAY, KIND_SYSTEM, KIND_THINK, KIND_TOOL, OP_UPDATE, PromptEvent, RawJson, SayEvent,
    ThinkEvent, ToolResult, ToolSummary,
};

use super::*;
use crate::cli::root::execute_ctx;
use crate::cli::testenv::{TestEnv, temp_dir};

fn line_range(from: usize, to: usize) -> Vec<String> {
    (from..to).map(|i| format!("line {i}")).collect()
}

#[test]
fn test_tail_log_lines() {
    struct Case {
        name: &'static str,
        padding: usize, // bytes of escape sequences after each line's text
        lines: usize,
        n: usize,
        expected: Vec<String>,
    }
    let cases = [
        Case {
            name: "small file",
            padding: 0,
            lines: 3,
            n: 50,
            expected: line_range(0, 3),
        },
        Case {
            name: "last n of a small file",
            padding: 0,
            lines: 10,
            n: 2,
            expected: line_range(8, 10),
        },
        // Larger than the first window: the line cut off at its start must not
        // show up as a line of its own.
        Case {
            name: "tail of a large file",
            padding: 0,
            lines: 100_000,
            n: 3,
            expected: line_range(99_997, 100_000),
        },
        // So much padding that the first window holds fewer than n lines.
        Case {
            name: "window grows",
            padding: 10_000,
            lines: 200,
            n: 40,
            expected: line_range(160, 200),
        },
    ];
    for tt in cases {
        let mut b = String::new();
        let pad = "\x1b[K".repeat(tt.padding / 3);
        for i in 0..tt.lines {
            b.push_str(&format!("\x1b[38;5;246mline {i}\x1b[39m{pad}\r\n"));
        }
        let dir = temp_dir("agent-logs-");
        let path = dir.path().join("agent.log").to_string_lossy().into_owned();
        std::fs::write(&path, b).unwrap();
        let got = tail_log_lines(&path, tt.n).unwrap_or_else(|e| panic!("{}: tail_log_lines: {e:#}", tt.name));
        assert_eq!(got, tt.expected, "{}: tail_log_lines(n={})", tt.name, tt.n);
    }
}

#[test]
fn test_tail_log_lines_missing_file() {
    let dir = temp_dir("agent-logs-");
    let path = dir.path().join("none.log").to_string_lossy().into_owned();
    let err = tail_log_lines(&path, 10).expect_err("a missing file");
    assert!(goos::is_not_exist(&err), "err = {err:#}, want a not-exist error");
}

/// A synthetic Claude Code transcript: one prompt, a tool call, a reply.
pub(crate) const TEST_TRANSCRIPT: &str = r#"{"type":"user","sessionId":"sess-1","cwd":"/home/user/proj","timestamp":"2026-08-01T12:04:31Z","message":{"role":"user","content":"run the tests"}}
{"type":"assistant","timestamp":"2026-08-01T12:04:33Z","message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"go test ./... && go vet ./..."}}]}}
{"type":"user","timestamp":"2026-08-01T12:04:40Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok  a\nok  b\nok  c"}]}}
{"type":"assistant","timestamp":"2026-08-01T12:05:02Z","message":{"role":"assistant","content":[{"type":"text","text":"All tests pass.\nNothing else to do."}]}}
"#;

/// setup_cli, with the bus forbidden and the log dir made (Go: setupLogs;
/// times print in UTC: testenv's TZ).
pub(crate) fn setup_logs() -> TestEnv {
    let env = TestEnv::setup_cli();
    env.forbid_bus();
    std::fs::create_dir_all(&env.cfg.log_dir).unwrap();
    env
}

/// Reports a hook naming path as worker's transcript (Go: hookTranscript).
pub(crate) fn hook_transcript(env: &TestEnv, path: &str) {
    let payload = serde_json::json!({"hook_event_name": "UserPromptSubmit", "transcript_path": path});
    env.service()
        .report_hook("worker", "", "", payload.to_string().as_bytes())
        .unwrap();
}

pub(crate) fn write_test_file(path: &str, content: &str) {
    std::fs::write(path, content).unwrap();
}

/// Runs the command line words in env's Ctx, and returns its result, its
/// stdout, and its stderr; the hint printed is forgotten, as the Go tests'
/// hinted = false does.
pub(crate) fn run_words(env: &mut TestEnv, words: &[&str]) -> (anyhow::Result<()>, String, String) {
    env.ctx.hinted.store(false, Ordering::Relaxed);
    let argv: Vec<String> = words.iter().map(|w| w.to_string()).collect();
    let res = execute_ctx(&mut env.ctx, &argv);
    (res, env.take_out(), env.take_err())
}

/// A temp dir's path joined with name, as a string.
pub(crate) fn temp_path(dir: &tempfile::TempDir, name: &str) -> String {
    dir.path().join(name).to_string_lossy().into_owned()
}

#[test]
fn test_logs_transcript() {
    crate::require_termd!();
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-1.jsonl");
    write_test_file(&path, TEST_TRANSCRIPT);
    hook_transcript(&env, &path);

    let (res, out, hints) = run_words(&mut env, &["logs", "worker"]);
    res.unwrap();
    let want = "12:04:31 prompt run the tests
12:04:33 tool   Bash: go test ./... && go vet ./... → ok (3 lines)
12:05:02 say    All tests pass.…
";
    assert_eq!(out, want);
    assert!(hints.is_empty(), "hint for a readable transcript: {hints}");

    let (_, out, _) = run_words(&mut env, &["logs", "worker", "--lines", "1", "--full"]);
    assert_eq!(out, "12:05:02 say    All tests pass.\n                Nothing else to do.\n", "--lines 1 --full");

    // --json: the stream, a session line then the events, the tool's result an
    // update of its call.
    let (_, out, _) = run_words(&mut env, &["logs", "worker", "--json"]);
    let lines: Vec<&str> = out.trim_end_matches('\n').split('\n').collect();
    assert_eq!(lines.len(), 5, "--json:\n{out}");
    let session: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(session["type"], "session", "--json:\n{out}");
    assert_eq!(session["harness"], "claude");
    assert_eq!(session["path"], path.as_str());
    assert_eq!(session["cwd"], "/home/user/proj");
    assert_eq!(session["project"], "proj");
    let mut ops = Vec::new();
    for line in &lines[1..] {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(v["type"], "event", "--json line {line}");
        let e: Event = serde_json::from_value(v).unwrap();
        ops.push(format!("{} {}", e.op, e.kind));
        if e.op == OP_UPDATE {
            let result = e.tool.as_ref().and_then(|t| t.result.as_ref()).expect("a result");
            assert_eq!(result.output, "ok  a\nok  b\nok  c", "--json tool result");
        }
    }
    assert_eq!(ops, ["add prompt", "add tool", "update tool", "add say"]);
    assert!(out.contains(r#""go test ./... && go vet ./...""#), "--json escapes the command:\n{out}");
}

/// The list of transcripts outlives the agent record, and spans sessions.
#[test]
fn test_logs_after_cleanup_and_across_sessions() {
    crate::require_termd!();
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let (first, second) = (temp_path(&dir, "sess-1.jsonl"), temp_path(&dir, "sess-2.jsonl"));
    write_test_file(&first, TEST_TRANSCRIPT);
    write_test_file(
        &second,
        "{\"type\":\"user\",\"sessionId\":\"sess-2\",\"timestamp\":\"2026-08-01T13:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"again\"}}\n",
    );
    hook_transcript(&env, &first);
    hook_transcript(&env, &first);
    hook_transcript(&env, &second);
    env.store().delete_agent("worker").unwrap();

    let (res, out, _) = run_words(&mut env, &["logs", "worker", "--lines", "2"]);
    res.unwrap();
    let want = "12:05:02 say    All tests pass.…
--- session sess-2 (claude)
13:00:00 prompt again
";
    assert_eq!(out, want);
}

#[test]
fn test_logs_falls_back_to_terminal_log() {
    crate::require_termd!();
    let mut env = setup_logs();
    write_test_file(&env.cfg.log_path("worker"), "$ claude\r\nhello from the terminal\r\n");

    let (res, out, hints) = run_words(&mut env, &["logs", "worker"]);
    assert!(res.is_ok() && out.contains("hello from the terminal"), "no transcript: {out:?}, {res:?}");
    assert_eq!(hints, "hint: printing worker's terminal log: no transcript recorded for it\n");

    let dir = temp_dir("agent-logs-");
    let gone = temp_path(&dir, "gone.jsonl");
    hook_transcript(&env, &gone);
    let (_, out, hints) = run_words(&mut env, &["logs", "worker"]);
    assert!(
        out.contains("hello from the terminal") && hints.contains(&format!("its transcript {gone} is gone")),
        "missing transcript: {out:?}, hint {hints:?}"
    );

    let (res, _, _) = run_words(&mut env, &["logs", "worker", "--json"]);
    let err = res.expect_err("--json without a transcript");
    assert!(format!("{err:#}").contains("--terminal"), "--json without a transcript: {err:#}");

    let (_, out, hints) = run_words(&mut env, &["logs", "worker", "--terminal"]);
    assert!(
        out.contains("hello from the terminal") && hints.is_empty(),
        "--terminal: {out:?}, hint {hints:?}"
    );
}

#[test]
fn test_logs_unparseable() {
    crate::require_termd!();
    let mut env = setup_logs();
    write_test_file(&env.cfg.log_path("worker"), "terminal text\n");
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "s.jsonl");
    write_test_file(&path, "not a transcript\n");
    hook_transcript(&env, &path);

    let (_, out, hints) = run_words(&mut env, &["logs", "worker"]);
    assert!(
        out.contains("terminal text") && hints.contains("can't be read: unparseable transcript"),
        "unparseable: {out:?}, hint {hints:?}"
    );
}

/// A name with neither a log nor an agent suggests close names.
#[test]
fn test_logs_no_log() {
    crate::require_termd!();
    let mut env = setup_logs();
    let (res, _, _) = run_words(&mut env, &["logs", "workr"]);
    let err = format!("{:#}", res.expect_err("no such agent"));
    assert_eq!(
        err,
        "no log for \"workr\": no agent by that name has run on host local; did you mean worker?"
    );
    let (res, _, _) = run_words(&mut env, &["logs", "zzz"]);
    let err = format!("{:#}", res.expect_err("no such agent"));
    assert_eq!(
        err,
        format!(
            "no log for \"zzz\": no agent by that name has run on host local (logs are in {})",
            env.cfg.log_dir
        )
    );
}

/// A host whose bus doesn't serve logs (an older agent) is no bus answering,
/// and the hint points at capture.
#[test]
fn test_logs_host_without_logs_op() {
    crate::require_termd!();
    let mut env = setup_logs();
    if env
        .serve_as_h1_with(&[agent_bus::OP_LIST, agent_bus::OP_STATUS, agent_bus::OP_CAPTURE])
        .is_none()
    {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let (res, _, hints) = run_words(&mut env, &["logs", "worker@h1"]);
    let err = format!("{:#}", res.expect_err("no logs op"));
    assert!(
        err.contains("does it allow \"logs\"") && hints.contains("agent capture worker@h1"),
        "remote: {err}, hint {hints:?}"
    );
}

/// agent logs name@host prints what agent logs --scrub prints on that host,
/// with the same flags, and its hint (Go: TestRemoteLogsMatchLocal): a
/// secret in the transcript is redacted there, before it leaves the host.
#[test]
fn test_remote_logs_match_local() {
    crate::require_termd!();
    let mut env = setup_logs();
    if env.serve_as_h1().is_none() {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-1.jsonl");
    let secret = "hunter2-ab12cd34ef";
    write_test_file(
        &path,
        &TEST_TRANSCRIPT.replace("go test ./... && go vet ./...", &format!("curl -u admin:{secret} https://example.com/api")),
    );
    hook_transcript(&env, &path);

    let (res, remote, _) = run_words(&mut env, &["logs", "worker@h1", "--lines", "50", "--full"]);
    res.unwrap();
    assert!(!remote.contains(secret) && remote.contains("[redacted"), "remote logs kept the secret: {remote}");

    for flags in [
        &["--lines", "50"][..],
        &["--lines", "1", "--full"],
        &["--lines", "50", "--json"],
        &["--lines", "2", "--terminal"],
        // Read in parts: the other host picks the events (t35d).
        &["--talk"],
        &["--talk", "--start", "2", "--lines", "1"],
        &["--grep", "test"],
        &["--since", "2000-01-01T00:00:00Z", "--json"],
        &["--grep", "test", "--json"],
    ] {
        // The terminal log can't be scrubbed here (its raw form); over the bus it is that
        // host's redacted lines, the same text when they hold no secret.
        let scrub: &[&str] = if flags.contains(&"--terminal") { &[] } else { &["--scrub"] };
        let local_words: Vec<&str> = ["logs", "worker"].iter().chain(flags).chain(scrub).copied().collect();
        let (res, local, local_hints) = run_words(&mut env, &local_words);
        res.unwrap_or_else(|e| panic!("{flags:?}: local: {e:#}"));
        let remote_words: Vec<&str> = ["logs", "worker@h1"].iter().chain(flags).copied().collect();
        let (res, remote, remote_hints) = run_words(&mut env, &remote_words);
        res.unwrap_or_else(|e| panic!("{flags:?}: remote: {e:#}"));
        assert_eq!(remote, local, "{flags:?}: output differs");
        assert_eq!(remote_hints, local_hints, "{flags:?}: hints differ");
    }
}

/// With no transcript, logs falls back to the terminal log and says why, on
/// either host (Go: TestRemoteLogsHint).
#[test]
fn test_remote_logs_hint() {
    crate::require_termd!();
    let mut env = setup_logs();
    if env.serve_as_h1().is_none() {
        eprintln!("skipping: no agent-busd");
        return;
    }
    write_test_file(&env.cfg.log_path("worker"), "line one\r\nline two\r\n");
    let (res, out, hints) = run_words(&mut env, &["logs", "worker@h1"]);
    res.unwrap();
    assert_eq!(out, "line one\nline two\n");
    assert!(
        hints.contains("printing worker's terminal log: no transcript recorded for it"),
        "hint {hints:?}"
    );
}

/// A log too big for a bus message keeps its newest lines and says how much
/// was left out (Go: TestRemoteLogsTruncated).
#[test]
fn test_remote_logs_truncated() {
    crate::require_termd!();
    let mut env = setup_logs();
    if env.serve_as_h1().is_none() {
        eprintln!("skipping: no agent-busd");
        return;
    }
    let mut b = String::new();
    for i in 0..40_000 {
        b.push_str(&format!("terminal line {i:06} {}\r\n", "x".repeat(20)));
    }
    write_test_file(&env.cfg.log_path("worker"), &b);
    let (res, out, hints) = run_words(&mut env, &["logs", "worker@h1", "--terminal", "--lines", "40000"]);
    res.unwrap();
    let last = format!("terminal line 039999 {}\n", "x".repeat(20));
    assert!(
        out.len() <= MAX_LOGS_REPLY && out.ends_with(&last),
        "remote logs: {} bytes ending {:?}",
        out.len(),
        &out[out.len().saturating_sub(60)..]
    );
    assert!(out.starts_with("terminal line "), "remote logs start mid-line: {:?}", &out[..40.min(out.len())]);
    assert!(hints.contains("were cut to fit a bus message: the oldest"), "no word of the cut: {hints:?}");
}

#[test]
fn test_format_event() {
    const AT: &str = "2026-08-01T09:05:07.000Z";
    let tool = |status: &str, output: &str| -> Event {
        let input = br#"{"command":"make\nlint"}"#;
        Event {
            ts: AT.into(),
            kind: KIND_TOOL.into(),
            tool: Some(ToolEvent {
                name: "Bash".into(),
                input: Some(RawJson::from_json_str(std::str::from_utf8(input).unwrap()).unwrap()),
                result: Some(ToolResult {
                    status: status.into(),
                    output: output.into(),
                    ..Default::default()
                }),
                tool_summary: transcript::summarize_tool("Bash", input, None, ""),
                ..Default::default()
            }),
            ..Default::default()
        }
    };
    let edit = Event {
        ts: AT.into(),
        kind: KIND_TOOL.into(),
        tool: Some(ToolEvent {
            name: "Edit".into(),
            result: Some(ToolResult {
                status: transcript::STATUS_OK.into(),
                ..Default::default()
            }),
            tool_summary: ToolSummary {
                action: "edit".into(),
                target: "src/a.go".into(),
                meta: Some(RawJson::from_json_str(r#"{"added":3,"removed":1}"#).unwrap()),
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    };
    let system = |subtype: &str, text: &str, data: &str| -> Event {
        Event {
            ts: AT.into(),
            kind: KIND_SYSTEM.into(),
            system: Some(SystemEvent {
                subtype: subtype.into(),
                text: text.into(),
                data: (!data.is_empty()).then(|| RawJson::from_json_str(data).unwrap()),
            }),
            ..Default::default()
        }
    };
    let prompt = |ts: &str, text: &str, origin: &str| -> Event {
        Event {
            ts: ts.into(),
            kind: KIND_PROMPT.into(),
            prompt: Some(PromptEvent {
                text: text.into(),
                origin: origin.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    };
    let think_redacted = |abandoned: bool| Event {
        ts: AT.into(),
        abandoned,
        kind: KIND_THINK.into(),
        think: Some(ThinkEvent {
            redacted: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let long = "word ".repeat(40);
    let mut command = prompt(AT, "/review", "command");
    if let Some(p) = &mut command.prompt {
        p.command = "/review".into();
        p.images = vec![Image {
            media_type: "image/png".into(),
            data: "AA==".into(),
        }];
    }
    let mut abandoned = prompt(AT, "Relaoded!", "human");
    abandoned.abandoned = true;
    let long_command = Event {
        ts: AT.into(),
        kind: KIND_TOOL.into(),
        tool: Some(ToolEvent {
            name: "Bash".into(),
            result: Some(ToolResult {
                status: "ok".into(),
                ..Default::default()
            }),
            tool_summary: ToolSummary {
                action: "bash".into(),
                detail: format!(
                    "cd /home/user/src/widget && {} && go test ./internal/server -run TestSpin",
                    "x".repeat(60)
                ),
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    };
    let cases: Vec<(Event, bool, String)> = vec![
        (prompt("", "hi", "human"), false, "--:--:-- prompt hi".into()),
        (prompt(AT, "and the docs", "queued"), false, "09:05:07 prompt (queued) and the docs".into()),
        (command, false, "09:05:07 prompt /review [1 image]".into()),
        (
            prompt(
                AT,
                "<task-notification>\n<task-id>b1</task-id>\n<summary>Background command \"Serve\" completed</summary>\n</task-notification>",
                "task-notification",
            ),
            false,
            r#"09:05:07 prompt (task-notification) Background command "Serve" completed"#.into(),
        ),
        (
            prompt(
                AT,
                "[SYSTEM NOTIFICATION]\n<task-notification><summary>a done</summary></task-notification>\n<task-notification><summary>b failed</summary></task-notification>",
                "task-notification",
            ),
            false,
            "09:05:07 prompt (task-notification) a done; b failed".into(),
        ),
        // A delivery shows the message under rmuxai's head line.
        (
            prompt(
                AT,
                "A message arrived while you were working:\n\n[from lead@hub] skip cmd/legacy",
                "delivered",
            ),
            false,
            "09:05:07 prompt (delivered) [from lead@hub] skip cmd/legacy".into(),
        ),
        (think_redacted(false), false, "09:05:07 think".into()),
        // A prompt sent again edited: the old one, and what answered it.
        (abandoned, false, "09:05:07 prompt (abandoned) Relaoded!".into()),
        (think_redacted(true), false, "09:05:07 think  (abandoned)".into()),
        (
            Event {
                ts: AT.into(),
                kind: KIND_SAY.into(),
                say: Some(SayEvent {
                    text: long.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            false,
            format!("09:05:07 say    {}…", long[..119].trim()),
        ),
        (tool("ok", ""), false, "09:05:07 tool   Bash: make lint → ok".into()),
        (tool("ok", "1 issue\n"), false, "09:05:07 tool   Bash: make lint → ok: 1 issue".into()),
        (
            tool("error", "Exit code 2\nlint: 1 issue"),
            false,
            "09:05:07 tool   Bash: make lint → error: Exit code 2… (2 lines)".into(),
        ),
        (
            tool("background", "started"),
            false,
            "09:05:07 tool   Bash: make lint → running in the background".into(),
        ),
        (tool("pending", ""), false, "09:05:07 tool   Bash: make lint → no result yet".into()),
        (tool("interrupted", ""), false, "09:05:07 tool   Bash: make lint → interrupted".into()),
        // A long command keeps its head and its tail.
        (
            long_command,
            false,
            "09:05:07 tool   Bash: cd /home/user/src/widget && xxxxxxxxxxxx…go test ./internal/server -run TestSpin → ok"
                .into(),
        ),
        (
            system("model_fallback", "", r#"{"from":"model-a","to":"model-b"}"#),
            false,
            "09:05:07 system model fallback: model-a → model-b".into(),
        ),
        (
            tool("ok", "a\nb"),
            true,
            "09:05:07 tool   Bash: make\n                lint → ok (2 lines)\n                a\n                b".into(),
        ),
        (edit, false, "09:05:07 tool   Edit: src/a.go (+3 -1) → ok".into()),
        (
            system("turn_duration", "", r#"{"durationMs":18234,"messageCount":9}"#),
            false,
            "09:05:07 system turn took 18.2s".into(),
        ),
        (
            system("interrupt", "[Request interrupted by user]", ""),
            false,
            "09:05:07 system [Request interrupted by user]".into(),
        ),
        (
            system("compact_boundary", "Conversation compacted", "{}"),
            false,
            "09:05:07 system compact_boundary: Conversation compacted".into(),
        ),
        (
            system("stop_hook_summary", "", r#"{"hookCount":1}"#),
            false,
            "09:05:07 system stop_hook_summary".into(),
        ),
    ];
    crate::cli::testenv::isolate(); // TZ=UTC
    for (e, full, want) in cases {
        assert_eq!(format_event(&e, full), want, "format_event(full={full})");
    }
}

/// Typed lines put "type" first, as Go's struct embedding does, and escape
/// U+2028 and U+2029 but not <, > and & (SetEscapeHTML(false)).
#[test]
fn test_typed_json_line() {
    let e = Event {
        id: "a".into(),
        op: "add".into(),
        kind: KIND_SAY.into(),
        say: Some(SayEvent {
            text: "a && <b>\u{2028}".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        typed_json_line("event", &e).unwrap(),
        "{\"type\":\"event\",\"id\":\"a\",\"op\":\"add\",\"seq\":0,\"at\":0,\"line\":0,\"kind\":\"say\",\"say\":{\"text\":\"a && <b>\\u2028\"}}\n"
    );
    let empty = serde_json::json!({});
    assert_eq!(typed_json_line("empty", &empty).unwrap(), "{\"type\":\"empty\"}\n");
    let err = typed_json_line("bad", &[1, 2, 3]).unwrap_err();
    assert!(
        err.to_string().contains("isn't a JSON object"),
        "unexpected error: {err}"
    );
}

/// A transcript with a secret in a prompt, a second tool call, and a reply:
/// what reading in parts and scrubbing are tested on.
const PARTS_TRANSCRIPT: &str = r#"{"type":"user","sessionId":"sess-p","cwd":"/home/user/proj","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"deploy it\nmy api_key is abc123\nthen report"}}
{"type":"assistant","timestamp":"2026-08-01T12:00:01Z","message":{"role":"assistant","content":[{"type":"thinking","thinking":"plan the deploy","signature":"s"}]}}
{"type":"assistant","timestamp":"2026-08-01T12:00:02Z","message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"cargo test"}}]}}
{"type":"user","timestamp":"2026-08-01T12:00:03Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"test a ... ok\nAuthorization: Bearer zzzz9999yyyy\ntest b ... ok"}]}}
{"type":"assistant","timestamp":"2026-08-01T12:00:04Z","message":{"role":"assistant","content":[{"type":"tool_use","id":"t2","name":"Bash","input":{"command":"make deploy"}}]}}
{"type":"user","timestamp":"2026-08-01T12:00:05Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t2","content":"deployed"}]}}
{"type":"assistant","timestamp":"2026-08-01T12:00:06Z","message":{"role":"assistant","content":[{"type":"text","text":"Deployed; tests pass."}]}}
"#;

/// agent logs reads any session by its transcript's path or id, an agent's
/// or not, and in parts: --talk, --grep and --start, numbered, with a hint
/// that says how to read on.
#[test]
fn test_logs_session_in_parts() {
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-p.jsonl");
    write_test_file(&path, PARTS_TRANSCRIPT);

    let (res, out, _) = run_words(&mut env, &["logs", &path, "--lines", "1"]);
    res.unwrap();
    assert_eq!(out, "12:00:06 say    Deployed; tests pass.\n", "by path");

    // --talk: no thinking, calls in one line.
    let (res, out, hint) = run_words(&mut env, &["logs", &path, "--talk"]);
    res.unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 4, "--talk:\n{out}");
    assert!(lines[0].starts_with("#1 12:00:00 prompt deploy it"), "{out}");
    assert!(lines[1].starts_with("#2 12:00:02 tool   Bash: cargo test → ok (3 lines)"), "{out}");
    assert!(!out.contains("plan the deploy"), "--talk leaves thinking out:\n{out}");
    assert!(hint.contains("talk events 1-4 of 4"), "hint: {hint}");

    // --full with --talk prints prompts whole, never tool output.
    let (_, out, _) = run_words(&mut env, &["logs", &path, "--talk", "--full"]);
    assert!(out.contains("then report"), "--talk --full prompt whole:\n{out}");
    assert!(!out.contains("test a ... ok"), "--talk --full prints no tool output:\n{out}");

    // Paging.
    let (_, out, hint) = run_words(&mut env, &["logs", &path, "--talk", "--start", "2", "--lines", "2"]);
    assert_eq!(out.lines().count(), 2, "{out}");
    assert!(out.starts_with("#2 "), "{out}");
    assert!(hint.contains("2-3 of 4; --start 4 reads on"), "hint: {hint}");
    let (_, out, hint) = run_words(&mut env, &["logs", &path, "--start", "9"]);
    assert!(out.is_empty(), "{out}");
    assert!(hint.contains("past the last"), "hint: {hint}");

    // --since: only what was written at or after a time (what a running
    // session added since a dream last read it).
    let (res, out, hint) = run_words(&mut env, &["logs", &path, "--talk", "--since", "2026-08-01T12:00:04Z"]);
    res.unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "--since:\n{out}");
    assert!(lines[0].starts_with("#1 12:00:04 tool   Bash: make deploy"), "{out}");
    assert!(hint.contains("talk events 1-2 of 2"), "hint: {hint}");
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--since", "2026-08-02T00:00:00Z"]);
    res.unwrap();
    assert!(out.is_empty(), "nothing after the end:\n{out}");
    let (res, _, _) = run_words(&mut env, &["logs", &path, "--since", "yesterday-ish"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--since yesterday-ish"));

    // --grep looks in tool output too.
    let (_, out, hint) = run_words(&mut env, &["logs", &path, "--grep", "DEPLOYED"]);
    assert_eq!(out.lines().count(), 2, "--grep:\n{out}");
    assert!(hint.contains("matching \"DEPLOYED\" 1-2 of 2"), "hint: {hint}");

    // --scrub redacts the secrets in place, in the prompt and the output,
    // and keeps every line.
    let (_, out, _) = run_words(&mut env, &["logs", &path, "--full", "--scrub"]);
    assert!(!out.contains("abc123") && !out.contains("zzzz9999yyyy"), "--scrub:\n{out}");
    assert!(out.contains("my api_key is [redacted: secret]"), "{out}");
    assert!(out.contains("Authorization: Bearer [redacted: token]"), "{out}");
    assert!(out.contains("then report") && out.contains("test b ... ok"), "--scrub keeps the rest:\n{out}");
    let (_, out, _) = run_words(&mut env, &["logs", &path, "--json", "--scrub"]);
    assert!(!out.contains("abc123") && !out.contains("zzzz9999yyyy"), "--json --scrub:\n{out}");
    assert!(out.contains(r#""input""#) && out.contains("make deploy"), "--json --scrub keeps tool input:\n{out}");

    // --json takes --grep, --since and --start: they pick the events it
    // prints whole, a tool call's result as an update of its call.
    let json_events = |out: &str| -> Vec<serde_json::Value> {
        out.lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .filter(|v| v["type"] == "event")
            .collect()
    };
    let (res, out, hint) = run_words(&mut env, &["logs", &path, "--json", "--grep", "DEPLOYED"]);
    res.unwrap();
    assert!(out.starts_with(r#"{"type":"session""#), "--json --grep:\n{out}");
    let events = json_events(&out);
    assert!(
        events.iter().all(|e| e["kind"] == "tool" || e["kind"] == "say")
            && events.iter().any(|e| e["kind"] == "say")
            && !out.contains("cargo test"),
        "--json --grep:\n{out}"
    );
    assert!(hint.contains("matching \"DEPLOYED\" 1-2 of 2"), "hint: {hint}");
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--json", "--since", "2026-08-01T12:00:06Z"]);
    res.unwrap();
    let events = json_events(&out);
    assert!(!events.is_empty() && events.iter().all(|e| e["kind"] == "say"), "--json --since:\n{out}");
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--json", "--start", "1", "--lines", "1"]);
    res.unwrap();
    let events = json_events(&out);
    assert!(!events.is_empty() && events.iter().all(|e| e["kind"] == "prompt"), "--json --start:\n{out}");
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--json", "--since", "2026-08-02T00:00:00Z"]);
    res.unwrap();
    assert!(out.is_empty(), "--json, nothing after the end:\n{out}");

    // What doesn't go together.
    let (res, _, _) = run_words(&mut env, &["logs", &path, "--talk", "--json"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--talk shortens events"));
    let (res, _, _) = run_words(&mut env, &["logs", &path, "--terminal"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("isn't an agent here"));
    let (res, _, _) = run_words(&mut env, &["logs", "no/such/sess.jsonl"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("no transcript at"));
}

/// A peer reads only agents' logs through the bus's op: never a session or
/// a path. (--scrub and the parts flags go over the bus, the serving host
/// redacting and picking: test_remote_logs_match_local.)
#[test]
fn test_logs_peer_reads_agents_only() {
    let env = setup_logs();
    // What a peer's request gets: a path or a session id names no agent.
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-p.jsonl");
    write_test_file(&path, PARTS_TRANSCRIPT);
    for agent in [path.as_str(), "sess-p", "claude:sess-p"] {
        let req = agent_bus::LogsRequest {
            agent: agent.to_string(),
            lines: 5,
            ..Default::default()
        };
        let res = serve_logs(&env.ctx, &agent_bus::Context::background(), req);
        assert!(res.is_err(), "a peer read {agent}: {:?}", res.map(|r| r.output));
    }
    // A since the caller didn't resolve to RFC 3339 is refused, not read as none.
    let req = agent_bus::LogsRequest {
        agent: "worker".to_string(),
        lines: 5,
        since: "2h".to_string(),
        ..Default::default()
    };
    let err = serve_logs(&env.ctx, &agent_bus::Context::background(), req).unwrap_err();
    assert!(format!("{err:#}").contains("not an RFC 3339 time"), "{err:#}");
}

/// What review found: a path with '@' is a path; a short name says no agent
/// has it either; a window starting in a later session names it; a tool's
/// command and a session's title are scrubbed to one bounded line.
#[test]
fn test_logs_paths_names_windows_and_scrubbed_lines() {
    crate::require_termd!();
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let sub = dir.path().join("a@b");
    std::fs::create_dir_all(&sub).unwrap();
    let path = sub.join("sess-p.jsonl").to_string_lossy().into_owned();
    write_test_file(&path, PARTS_TRANSCRIPT);
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--lines", "1"]);
    res.unwrap();
    assert!(out.contains("Deployed"), "a path with @:\n{out}");

    let other = temp_path(&dir, "sess-q.jsonl");
    write_test_file(&other, &PARTS_TRANSCRIPT.replace("sess-p", "sess-q"));

    // Two sessions of one agent; a page that starts in the second names it.
    hook_transcript(&env, &path);
    hook_transcript(&env, &other);
    let (_, out, _) = run_words(&mut env, &["logs", "worker", "--talk", "--start", "6", "--lines", "1"]);
    assert!(out.starts_with("--- session sess-q (claude)\n#6 "), "{out}");

    let mut e = Event {
        kind: KIND_TOOL.into(),
        tool: Some(agent_transcript::ToolEvent {
            name: "Bash".into(),
            tool_summary: ToolSummary {
                detail: "agent send helper \"line one\nline two with more\"".into(),
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut e);
    assert_eq!(
        e.tool.unwrap().tool_summary.detail,
        "agent send helper \"line one\nline two with more\"",
        "a command is kept whole"
    );
    assert_eq!(
        redact_line("curl -H 'Authorization: Bearer abcdef123456'"),
        "curl -H 'Authorization: Bearer [redacted: token]'"
    );
    assert_eq!(redact_line(&"x".repeat(500)).chars().count(), 500, "nothing cut");
}

/// A short name that no agent has, and that starts several sessions' ids,
/// says both.
#[test]
fn test_logs_short_name_says_no_agent_and_which_sessions() {
    let (mut env, home) = crate::cli::sessions::sessions_test::setup_sessions();
    let day = std::time::Duration::from_secs(3600);
    crate::cli::sessions::sessions_test::claude_transcript(&home, "abc-1", "/home/user/shop", "", day);
    crate::cli::sessions::sessions_test::claude_transcript(&home, "abc-2", "/home/user/shop", "", day);
    let (res, _, _) = run_words(&mut env, &["logs", "abc"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.starts_with("no agent named \"abc\" here"), "{err}");
    assert!(err.contains("starts the ids of 2 sessions"), "{err}");
    let (res, out, _) = run_words(&mut env, &["logs", "claude:abc-2", "--lines", "1"]);
    res.unwrap();
    assert!(out.contains("prompt hi"), "harness:id:\n{out}");
}

/// A capped read (--scrub --full, more than one event) cuts a long piece
/// and names the command that reads its event whole; that command cuts
/// nothing.
#[test]
fn test_logs_caps_long_pieces_with_a_pointer() {
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-c.jsonl");
    let long = "y".repeat(5000);
    let user = r#"{"type":"user","sessionId":"sess-c","cwd":"/home/user/proj","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"go"}}"#;
    let reply = format!(
        r#"{{"type":"assistant","timestamp":"2026-08-01T12:00:01Z","message":{{"role":"assistant","content":[{{"type":"text","text":"{long}"}}]}}}}"#
    );
    write_test_file(&path, &format!("{user}\n{reply}\n"));
    let (res, out, _) = run_words(&mut env, &["logs", &path, "--full", "--scrub"]);
    res.unwrap();
    let marker = format!("[… 1000 more characters cut; the whole event: agent logs {path} --start 2 --lines 1 --full]");
    assert!(out.contains(&marker), "{out}");
    let (_, out, _) = run_words(&mut env, &["logs", &path, "--start", "2", "--lines", "1", "--full", "--scrub"]);
    assert!(out.contains(&long) && !out.contains("more characters cut"), "one event whole:\n{}", &out[..200.min(out.len())]);
    let (_, out, _) = run_words(&mut env, &["logs", &path, "--full"]);
    assert!(out.contains(&long), "a person's --full isn't capped");
}

/// A picture can't be redacted: a reader for mining gets what it was, not
/// its data; the prompt's text is kept.
#[test]
fn test_redact_event_marks_images() {
    let mut e = Event {
        kind: KIND_PROMPT.into(),
        prompt: Some(PromptEvent {
            text: "see this".into(),
            images: vec![Image {
                media_type: "image/png".into(),
                data: "iVBORw0KGgo".into(),
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut e);
    let p = e.prompt.unwrap();
    assert_eq!(p.text, "see this");
    assert_eq!(p.images[0].data, "[redacted: image, image/png, 11 bytes of base64]");
}

/// A page read from --start that is too big for a bus message keeps its
/// start, so the next page goes on where it stops, and the hint and the
/// reply say which events it holds; read from the end, the newest are kept.
#[test]
fn test_serve_logs_cut_page_keeps_its_start() {
    crate::require_termd!();
    let env = setup_logs();
    let dir = temp_dir("agent-logs-");
    let path = temp_path(&dir, "sess-big.jsonl");
    let mut t = String::from(
        r#"{"type":"user","sessionId":"sess-big","cwd":"/home/user/proj","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"go"}}"#,
    );
    t.push('\n');
    for i in 0..300 {
        let text = format!("reply {i} {}", "x".repeat(3900));
        t += &serde_json::json!({
            "type": "assistant",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
        })
        .to_string();
        t.push('\n');
    }
    write_test_file(&path, &t);
    hook_transcript(&env, &path);

    let req = |start: i64| agent_bus::LogsRequest {
        agent: "worker".to_string(),
        lines: 300,
        full: true,
        start,
        ..Default::default()
    };
    let resp = serve_logs(&env.ctx, &agent_bus::Context::background(), req(1)).unwrap();
    assert!(resp.truncated > 0 && resp.parts, "not cut: {} bytes", resp.output.len());
    assert!(resp.output.starts_with("#1 "), "page lost its start: {:?}", &resp.output[..40]);
    let (first, last) = (resp.first, resp.last);
    assert!(first == 1 && last > 1 && last < 301, "holds #{first}-#{last}");
    let last_line = resp.output.trim_end().lines().last().unwrap();
    assert!(last_line.starts_with(&format!("#{last} ")), "last line {:?}", &last_line[..20]);
    assert!(
        resp.hint.ends_with(&format!("this holds #1-#{last}, --start {} reads on", last + 1))
            && resp.hint.matches("--start").count() == 1,
        "hint: {}",
        resp.hint
    );

    // Read from the end (--grep, no --start): the newest kept, no reads-on.
    let resp = serve_logs(
        &env.ctx,
        &agent_bus::Context::background(),
        agent_bus::LogsRequest {
            grep: "reply".to_string(),
            ..req(0)
        },
    )
    .unwrap();
    assert!(resp.truncated > 0 && resp.last == 300 && resp.first > 1, "{}-{}", resp.first, resp.last);
    assert!(resp.hint.ends_with(&format!("this holds #{}-#300", resp.first)), "hint: {}", resp.hint);
}

/// `redact_event` scrubs secrets inside `ToolSummary.file.text` for `Read`,
/// `Write`, and `Edit` tool calls (both `--json --scrub` and `serve_logs`).
#[test]
fn test_redact_event_scrubs_tool_file_bodies() {
    // Build token shapes dynamically so static scanners don't flag test fixtures.
    let tok = |prefix: &[&str], body: &str| format!("{}{body}", prefix.concat());
    let read_tok = tok(&["gh", "p_"], "ReadSecret0123456789abcd");
    let write_tok = tok(&["sk-", "ant-"], "WriteSecret0123456789ab");
    let edit_pw = "EditSecretPassword99";

    // Direct redact_event check on ToolSummary.file.
    let mut direct = Event {
        kind: KIND_TOOL.into(),
        tool: Some(agent_transcript::ToolEvent {
            name: "Read".into(),
            tool_summary: ToolSummary {
                action: "read".into(),
                target: ".env".into(),
                file: Some(agent_transcript::FileText {
                    text: format!("TOKEN={read_tok}\n"),
                    start: 1,
                    total: 1,
                }),
                ..Default::default()
            },
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut direct);
    let direct_file = direct.tool.unwrap().tool_summary.file.unwrap().text;
    assert!(!direct_file.contains(&read_tok), "raw token survived: {direct_file}");
    assert!(direct_file.contains("[redacted: token]"), "missing marker: {direct_file}");

    // End-to-end Claude transcript populating tool.file for Read, Write, and Edit.
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-file-scrub-");
    let path = temp_path(&dir, "sess-file-scrub.jsonl");
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "sess-file-scrub",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "inspect and update config"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t_read", "name": "Read", "input": {"file_path": "/home/user/proj/.env"}},
                {"type": "tool_use", "id": "t_write", "name": "Write", "input": {"file_path": "/home/user/proj/out.env", "content": format!("API={write_tok}\n")}},
                {"type": "tool_use", "id": "t_edit", "name": "Edit", "input": {"file_path": "/home/user/proj/db.env", "old_string": "DB_PASSWORD=oldval", "new_string": format!("DB_PASSWORD={edit_pw}")}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_read", "content": "ok"},
            ]},
            "toolUseResult": {
                "type": "text",
                "file": {
                    "filePath": "/home/user/proj/.env",
                    "content": format!("GITHUB_TOKEN={read_tok}\n"),
                    "startLine": 1,
                    "totalLines": 1,
                },
            },
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u3",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_write", "content": "ok"},
            ]},
            "toolUseResult": {
                "type": "create",
                "filePath": "/home/user/proj/out.env",
                "content": format!("API={write_tok}\n"),
            },
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u4",
            "timestamp": "2026-08-01T12:00:04Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_edit", "content": "ok"},
            ]},
            "toolUseResult": {
                "filePath": "/home/user/proj/db.env",
                "originalFile": "DB_PASSWORD=oldval\n",
                "oldString": "DB_PASSWORD=oldval",
                "newString": format!("DB_PASSWORD={edit_pw}"),
            },
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let check_json_lines = |label: &str, out: &str| {
        for secret in [&read_tok, &write_tok, &edit_pw.to_string()] {
            assert!(!out.contains(secret.as_str()), "{label}: raw secret {secret:?} leaked:\n{out}");
        }
        let mut saw = std::collections::HashMap::new();
        for line in out.lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            if v.get("type").and_then(|t| t.as_str()) != Some("event") {
                continue;
            }
            if let Some(id) = v.get("id").and_then(|x| x.as_str())
                && let Some(text) = v.pointer("/tool/file/text").and_then(|x| x.as_str())
            {
                saw.insert(id.to_string(), text.to_string());
            }
        }
        assert!(
            saw.get("t_read").is_some_and(|t| t.contains("[redacted: token]")),
            "{label}: expected redacted Read tool.file.text, got {saw:?}"
        );
        assert!(
            saw.get("t_write").is_some_and(|t| t.contains("[redacted: token]")),
            "{label}: expected redacted Write tool.file.text, got {saw:?}"
        );
        assert!(
            saw.get("t_edit").is_some_and(|t| t.contains("[redacted: secret]")),
            "{label}: expected redacted Edit tool.file.text, got {saw:?}"
        );
    };

    let (res, local_out, _) = run_words(&mut env, &["logs", &path, "--json", "--scrub"]);
    res.unwrap();
    check_json_lines("local --json --scrub", &local_out);

    let remote_resp = serve_logs(
        &env.ctx,
        &agent_bus::Context::background(),
        agent_bus::LogsRequest {
            agent: "worker".into(),
            lines: 50,
            json: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(remote_resp.scrubbed);
    check_json_lines("serve_logs --json", &remote_resp.output);
}

/// `redact_event` replaces base64 image payloads not only in `prompt.images`,
/// but also in `tool.result.structured` (Claude Read image `file.base64`),
/// `request.blobs` (`"type":"base64"` sources), `image/*` media objects, and
/// `data:image/*;base64,...` URIs (both local `--json --scrub` and `serve_logs`).
#[test]
fn test_redact_event_scrubs_tool_result_and_request_images() {
    let tool_b64 = "iVBORw0KGgoAAAANSUhEUgToolImagePayload1234";
    let req_b64 = "/9j/4AAQSkZJRgABAQAAAQRequestImagePayload5678";
    let uri_b64 = "R0lGODlhAQABAIAAAAAAAP///yDataUriPayload9012";
    let req_secret = format!("{}{}", ["gh", "p_"].concat(), "ReqSecret0123456789abcd");

    // Direct redact_event on RequestEvent with image source + data URI + secret.
    let mut req_ev = Event {
        kind: agent_transcript::KIND_REQUEST.into(),
        request: Some(agent_transcript::RequestEvent {
            model: "claude-opus-4".into(),
            params: Some(RawJson::from_json_str(r#"{"api_key":"secretvalue123"}"#).unwrap()),
            blobs: std::collections::BTreeMap::from([(
                "h1".into(),
                RawJson::from_json_string(
                    serde_json::json!({
                        "role": "user",
                        "content": [
                            {"type": "text", "text": format!("token {req_secret} data:image/gif;base64,{uri_b64}")},
                            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": req_b64}},
                            {"mimeType": "image/webp", "data": "UklGRh4AAABXRUJQMediaPayload"},
                        ]
                    })
                    .to_string(),
                )
                .unwrap(),
            )]),
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut req_ev);
    let req_wire = serde_json::to_string(&req_ev).unwrap();
    for forbidden in [req_b64, uri_b64, "UklGRh4AAABXRUJQMediaPayload", req_secret.as_str(), "secretvalue123"] {
        assert!(!req_wire.contains(forbidden), "request leaked {forbidden:?}: {req_wire}");
    }
    assert!(req_wire.contains("[redacted: image, image/jpeg,"), "{req_wire}");
    assert!(req_wire.contains("[redacted: image, image/gif,"), "{req_wire}");
    assert!(req_wire.contains("[redacted: image, image/webp,"), "{req_wire}");
    assert!(req_wire.contains("[redacted: token]"), "{req_wire}");
    assert!(req_wire.contains("[redacted: secret]"), "{req_wire}");

    // End-to-end Claude Read of a PNG image (`toolUseResult.file.base64`) through
    // local `logs --json --scrub` and `serve_logs`.
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-img-scrub-");
    let path = temp_path(&dir, "sess-img-scrub.jsonl");
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "sess-img-scrub",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "read screenshot"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t_img", "name": "Read", "input": {"file_path": "/home/user/proj/shot.png"}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_img", "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": tool_b64}}
                ]},
            ]},
            "toolUseResult": {
                "type": "image",
                "file": {
                    "base64": tool_b64,
                    "type": "image/png",
                    "originalSize": 1024,
                },
            },
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let (res, local_out, _) = run_words(&mut env, &["logs", &path, "--json", "--scrub"]);
    res.unwrap();
    assert!(!local_out.contains(tool_b64), "local logs leaked tool image: {local_out}");
    assert!(local_out.contains("[redacted: image, image/png,"), "{local_out}");

    let remote_resp = serve_logs(
        &env.ctx,
        &agent_bus::Context::background(),
        agent_bus::LogsRequest {
            agent: "worker".into(),
            lines: 50,
            json: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(remote_resp.scrubbed);
    assert!(
        !remote_resp.output.contains(tool_b64),
        "serve_logs leaked tool image: {}",
        remote_resp.output
    );
    assert!(remote_resp.output.contains("[redacted: image, image/png,"), "{}", remote_resp.output);
}

/// B1 + L-new-4: Every image-redaction bypass shape is closed:
/// - nested JSON strings in `tool.result.structured`, `request.blobs`, `tool.input`, `tool.result.output`;
/// - mixed-case `;Base64,`, RFC 2397 parameters (`;charset=utf-8;base64,`), URL-safe base64 (`-`/`_`), and embedded `\r\n` line breaks;
/// - `mediaType`, `contentType`, `content_type` keys;
/// - image-ness propagating into child `source`, `image`, and `file` objects;
/// - `redact_line` stripping `data:image/*` URIs;
/// - blunt `>= 32 KiB` base64-blob backstop for unrecognized shapes (without false-positiving on normal prose/code).
#[test]
fn test_redact_event_closes_b1_bypasses_and_base64_backstop() {
    let nested_struct_b64 = "iVBORw0KGgoNestedStructuredImg1111";
    let nested_blob_b64 = "iVBORw0KGgoNestedRequestBlobImg2222";
    let nested_input_b64 = "iVBORw0KGgoNestedToolInputImg3333";
    let nested_out_b64 = "iVBORw0KGgoNestedToolOutputImg4444";
    let mixed_case_b64 = "iVBORw0KGgoMixedCaseBase64Img5555";
    let rfc_param_b64 = "PHN2ZyBSRkMyMzk3UGFyYW1JbWc2NjY2";
    let urlsafe_wrap_p1 = "YWJj-ZGVm_1234";
    let urlsafe_wrap_p2 = "NTY3OA==";
    let media_type_b64 = "iVBORw0KGgoMediaTypeKeyImg7777";
    let content_type_camel_b64 = "iVBORw0KGgoContentTypeCamel8888";
    let content_type_snake_b64 = "iVBORw0KGgoContentTypeSnake9999";
    let child_source_b64 = "iVBORw0KGgoChildSourcePropAAAA";
    let child_image_b64 = "iVBORw0KGgoChildImagePropBBBB";
    let child_file_b64 = "iVBORw0KGgoChildFilePropCCCC";
    let title_uri_b64 = "iVBORw0KGgoTitleDataUriDDDD";
    let backstop_blob = "AbCdEf0123456789+/".repeat(2000); // 36,000 bytes >= 32 KiB
    let normal_code = "fn hello_world(arg: &str) { println!(\"{arg}\"); }\n".repeat(800); // ~39 KiB normal code

    let nested_struct_str = serde_json::json!({
        "type": "image",
        "source": {"type": "base64", "media_type": "image/png", "data": nested_struct_b64}
    })
    .to_string();
    let nested_blob_str = serde_json::json!({
        "file": {"base64": nested_blob_b64, "type": "image/png"}
    })
    .to_string();
    let nested_input_str = serde_json::json!({
        "type": "image",
        "source": {"data": nested_input_b64}
    })
    .to_string();
    let nested_out_str = serde_json::json!({
        "type": "image",
        "source": {"type": "base64", "media_type": "image/jpeg", "data": nested_out_b64}
    })
    .to_string();

    let mut tool_ev = Event {
        kind: agent_transcript::KIND_TOOL.into(),
        tool: Some(agent_transcript::ToolEvent {
            name: "Custom".into(),
            input: Some(
                RawJson::from_json_string(
                    serde_json::json!({
                        "serialized": nested_input_str,
                        "mediaType": "image/png",
                        "data": media_type_b64,
                        "mystery_picture": backstop_blob,
                        "normal_source": normal_code,
                    })
                    .to_string(),
                )
                .unwrap(),
            ),
            result: Some(agent_transcript::ToolResult {
                status: agent_transcript::STATUS_OK.into(),
                output: nested_out_str,
                structured: Some(
                    RawJson::from_json_string(
                        serde_json::json!({
                            "nested": nested_struct_str,
                            "camel": {"contentType": "image/gif", "data": content_type_camel_b64},
                            "snake": {"content_type": "image/webp", "data": content_type_snake_b64},
                            "prop_source": {"type": "image", "source": {"data": child_source_b64}},
                            "prop_image": {"type": "image/png", "image": {"data": child_image_b64}},
                            "prop_file": {"type": "image/jpeg", "file": {"data": child_file_b64}},
                        })
                        .to_string(),
                    )
                    .unwrap(),
                ),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut tool_ev);
    let tool_wire = serde_json::to_string(&tool_ev).unwrap();
    for forbidden in [
        nested_struct_b64,
        nested_input_b64,
        nested_out_b64,
        media_type_b64,
        content_type_camel_b64,
        content_type_snake_b64,
        child_source_b64,
        child_image_b64,
        child_file_b64,
        backstop_blob.as_str(),
    ] {
        assert!(!tool_wire.contains(forbidden), "tool leaked {forbidden:?}");
    }
    assert!(
        tool_wire.contains("fn hello_world(arg: &str)"),
        "blunt base64 backstop must not redact normal source code"
    );
    assert!(tool_wire.contains("[redacted: image, base64, 36000 bytes of base64]"));

    // Request blob with nested JSON string + data-URI variants (mixed-case,
    // RFC 2397 params, URL-safe base64 + CRLF line breaks).
    let mut req_ev = Event {
        kind: agent_transcript::KIND_REQUEST.into(),
        request: Some(agent_transcript::RequestEvent {
            model: "claude-opus-4".into(),
            blobs: std::collections::BTreeMap::from([(
                "b1".into(),
                RawJson::from_json_string(
                    serde_json::json!({
                        "content": nested_blob_str,
                        "mixed": format!("see data:image/png;Base64,{mixed_case_b64} end"),
                        "svg": format!("see data:image/svg+xml;charset=utf-8;base64,{rfc_param_b64} end"),
                        "wrapped": format!("see data:image/webp;base64,{urlsafe_wrap_p1}\r\n{urlsafe_wrap_p2} end"),
                    })
                    .to_string(),
                )
                .unwrap(),
            )]),
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut req_ev);
    let req_wire = serde_json::to_string(&req_ev).unwrap();
    for forbidden in [
        nested_blob_b64,
        mixed_case_b64,
        rfc_param_b64,
        urlsafe_wrap_p1,
        urlsafe_wrap_p2,
    ] {
        assert!(!req_wire.contains(forbidden), "request leaked {forbidden:?}: {req_wire}");
    }
    assert!(req_wire.contains("[redacted: image, image/svg+xml,"), "{req_wire}");
    assert!(req_wire.contains("[redacted: image, image/webp,"), "{req_wire}");
    assert!(req_wire.contains("[redacted: image, image/png,"), "{req_wire}");

    // L-new-4: redact_line also strips data:image/* URIs (and variants).
    let line_redacted = redact_line(&format!(
        "title data:image/png;Base64,{title_uri_b64} ok"
    ));
    assert!(!line_redacted.contains(title_uri_b64), "{line_redacted}");
    assert!(line_redacted.contains("[redacted: image, image/png,"), "{line_redacted}");
}

/// B-v2-1 + M-v2-1 + M-v2-2 + L-v2-2:
/// - Leading `data:image/*` URI (rewritten to `[redacted:...`) or forged
///   `[redacted` prefix never disables the 32 KiB base64 backstop or image
///   redaction.
/// - Fully percent-encoded data URIs (`encodeURIComponent`), spaces after `,`,
///   quoted params with spaces, and indented multiline base64 are redacted.
/// - MCP `blob`, OpenAI `b64_json`, inherited `media_type` into JSON-string
///   `source`, JSON-escaped CRLF-wrapped base64, and `>= 32 KiB` base64 JSON
///   object keys are all redacted.
#[test]
fn test_redact_event_round3_backstop_prefix_percent_uri_and_structural_gaps() {
    let trailing_blob = "AbCdEf0123456789+/".repeat(2000); // 36,000 bytes >= 32 KiB
    let forged_img_b64 = "iVBORw0KGgoForgedPrefixImg1111";
    let pct_small_b64 = "iVBOR%2Fw0KGgoPctSmall2222%3D%3D";
    let pct_large_b64 = "iVBOR%2Fw0K%2B".repeat(3500); // > 42 KiB percent-encoded
    let space_after_comma_b64 = "iVBORw0KGgoSpaceAfterComma3333";
    let quoted_param_b64 = "iVBORw0KGgoQuotedParamImg4444";
    let indented_line1 = "YWJjZGVmZ2hpamtsbW5vcA";
    let indented_line2 = "cXJzdHV2d3h5ejAxMjM0NQ==";
    let mcp_blob_b64 = "iVBORw0KGgoMcpEmbeddedBlob5555";
    let openai_b64_json = "iVBORw0KGgoOpenAiB64Json6666";
    let inherited_json_b64 = "iVBORw0KGgoInheritedJsonStr7777";
    let escaped_crlf_blob = (0..500)
        .map(|_| "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVowMTIzNDU2Nzg5YWJjZGVmZ2hpamtsbW5vcHFyc3R1")
        .collect::<Vec<_>>()
        .join(r"\r\n"); // ~39 KiB with literal \r\n every 76 chars

    // B-v2-1: leading data URI followed by a 36 KiB base64 blob MUST redact
    // BOTH the URI and the trailing blob (previously skipped because the
    // rewritten string started with "[redacted"):
    // - whole-string (`is_mostly_base64`) path when mostly base64;
    // - contiguous-run path when surrounded by >2% non-base64 prose.
    let mostly_b64_text = format!("data:image/png;base64,AAAA; payload: {trailing_blob}");
    let prose_pad = "note: keep this readable prose! ".repeat(200); // >2% non-base64 chars so run loop executes
    let mut prompt_ev = Event {
        kind: agent_transcript::KIND_PROMPT.into(),
        prompt: Some(agent_transcript::PromptEvent {
            text: format!(
                "data:image/png;base64,AAAA; {prose_pad} payload: {trailing_blob}"
            ),
            images: vec![
                agent_transcript::Image {
                    media_type: "image/png".into(),
                    data: format!("[redacted fake prefix {forged_img_b64}"),
                },
                agent_transcript::Image {
                    media_type: "image/png".into(),
                    data: "[redacted: image, image/png, 4 bytes of base64]".into(),
                },
            ],
            ..Default::default()
        }),
        ..Default::default()
    };
    let mostly_redacted = redact_line(&mostly_b64_text);
    assert!(
        !mostly_redacted.contains(&trailing_blob),
        "B-v2-1 (is_mostly_base64): leading data-URI [redacted prefix disabled 32 KiB backstop"
    );
    assert!(mostly_redacted.contains("[redacted: image, base64,"), "{mostly_redacted}");

    redact_event(&mut prompt_ev);
    let p = prompt_ev.prompt.as_ref().unwrap();
    assert!(
        !p.text.contains(&trailing_blob),
        "B-v2-1 (run loop): leading data-URI [redacted prefix disabled 32 KiB backstop"
    );
    assert!(p.text.contains("[redacted: image, image/png, 4 bytes of base64]"), "{}", p.text);
    assert!(p.text.contains("[redacted: image, base64, 36000 bytes of base64]"), "{}", p.text);
    assert!(p.text.contains("note: keep this readable prose!"), "{}", p.text);
    assert!(
        !p.images[0].data.contains(forged_img_b64),
        "B-v2-1: forged [redacted prefix skipped prompt.images redaction: {}",
        p.images[0].data
    );
    assert_eq!(
        p.images[1].data,
        "[redacted: image, image/png, 4 bytes of base64]",
        "genuine bounded marker should remain idempotent"
    );

    // M-v2-1 + M-v2-2 on ToolEvent.
    let inherited_inner = serde_json::json!({"data": inherited_json_b64}).to_string();
    let mut tool_ev = Event {
        kind: agent_transcript::KIND_TOOL.into(),
        tool: Some(agent_transcript::ToolEvent {
            name: "Custom".into(),
            input: Some(
                RawJson::from_json_string(
                    serde_json::json!({
                        "mcp": {
                            "type": "resource",
                            "resource": {
                                "mimeType": "image/png",
                                "blob": mcp_blob_b64,
                            }
                        },
                        "openai": {
                            "type": "image",
                            "b64_json": openai_b64_json,
                        },
                        "inherited_str": {
                            "type": "image",
                            "media_type": "image/webp",
                            "source": inherited_inner,
                        },
                        "forged_json_data": {
                            "type": "image",
                            "media_type": "image/png",
                            "data": format!("[redacted_not_a_marker {forged_img_b64}"),
                        },
                    })
                    .to_string(),
                )
                .unwrap(),
            ),
            result: Some(agent_transcript::ToolResult {
                status: agent_transcript::STATUS_OK.into(),
                output: format!(
                    "pct1=data%3Aimage%2Fpng%3Bbase64%2C{pct_small_b64}\n\
                     pct2=data%3Aimage%2Fjpeg%3Bcharset%3Dutf-8%3Bbase64%2C{pct_large_b64}\n\
                     sp=data:image/png;base64, {space_after_comma_b64} ok\n\
                     qp=data:image/png;name=\"a b.png\";base64,{quoted_param_b64} ok\n\
                     ml=data:image/png;base64,{indented_line1}\n  {indented_line2} ok"
                ),
                structured: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    redact_event(&mut tool_ev);
    let wire = serde_json::to_string(&tool_ev).unwrap();
    for forbidden in [
        forged_img_b64,
        pct_small_b64,
        "iVBOR%2Fw0K%2B",
        space_after_comma_b64,
        quoted_param_b64,
        indented_line1,
        indented_line2,
        mcp_blob_b64,
        openai_b64_json,
        inherited_json_b64,
    ] {
        assert!(!wire.contains(forbidden), "round3 scrub leaked {forbidden:?}");
    }
    assert!(wire.contains("[redacted: image, image/png,"), "{wire}");
    assert!(wire.contains("[redacted: image, image/jpeg,"), "{wire}");
    assert!(wire.contains("[redacted: image, image/webp,"), "{wire}");

    // M-v2-2: JSON-escaped CRLF-wrapped >= 32 KiB base64 inside prose-prefixed
    // unparsed JSON text is caught by `scrub_long_base64` (both whole-string
    // and embedded run paths).
    let escaped_only = redact_line(&format!(r#"escaped_prose: {{"data":"{escaped_crlf_blob}"}}"#));
    assert!(
        !escaped_only.contains("QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVowMTIzNDU2Nzg5"),
        "JSON-escaped CRLF base64 leaked (whole): {escaped_only}"
    );
    assert!(escaped_only.contains("[redacted: image, base64,"), "{escaped_only}");

    let escaped_in_prose = redact_line(&format!(
        r#"{prose_pad} escaped_prose: {{"data":"{escaped_crlf_blob}"}} tail"#
    ));
    assert!(
        !escaped_in_prose.contains("QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVowMTIzNDU2Nzg5"),
        "JSON-escaped CRLF base64 leaked (embedded run): {escaped_in_prose}"
    );
    assert!(escaped_in_prose.contains("[redacted: image, base64,"), "{escaped_in_prose}");
    assert!(escaped_in_prose.contains("note: keep this readable prose!"), "{escaped_in_prose}");

    // Back-to-back data URIs on consecutive lines (without `=` padding) must
    // both be redacted rather than the first swallowing the second's `data` prefix.
    let consecutive = redact_line("data:image/png;base64,AAAA\ndata:image/png;base64,BBBB");
    assert!(!consecutive.contains("AAAA") && !consecutive.contains("BBBB"), "{consecutive}");
    assert_eq!(consecutive.matches("[redacted: image, image/png, 4 bytes of base64]").count(), 2, "{consecutive}");

    // L-v2-2: post-shaping backstop also scrubs >= 32 KiB base64 JSON object keys.
    let mut val = serde_json::json!({
        trailing_blob.clone(): "ok",
    });
    assert!(scrub_value_base64_backstop(&mut val));
    let val_wire = serde_json::to_string(&val).unwrap();
    assert!(!val_wire.contains(&trailing_blob), "backstop leaked base64 object key");
    assert!(val_wire.contains("[redacted: image, base64, 36000 bytes of base64]"));
}

#[test]
fn test_logs_dedupes_repeated_interleaved_agy_sessions() {
    crate::require_termd!();
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-agy-dedupe-");
    let brain = dir.path().join("brain");

    let mk_agy = |id: &str, filename: &str, prompt: &str, reply: &str| {
        let log_dir = brain.join(id).join(".system_generated").join("logs");
        std::fs::create_dir_all(&log_dir).unwrap();
        let path = log_dir.join(filename).to_string_lossy().into_owned();
        let body = format!(
            "{{\"step_index\":0,\"source\":\"USER\",\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-09T10:00:00Z\",\"content\":\"{prompt}\"}}\n\
             {{\"step_index\":1,\"source\":\"MODEL\",\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"2026-12-09T10:00:05Z\",\"content\":\"{reply}\"}}\n"
        );
        write_test_file(&path, &body);
        path
    };

    let parent_full = mk_agy("sess-parent", "transcript_full.jsonl", "run audit", "parent done");
    let parent_compact = mk_agy("sess-parent", "transcript.jsonl", "run audit", "parent done");
    let sub_full = mk_agy("sess-sub1", "transcript_full.jsonl", "check files", "sub done");

    // Simulate historical interleaved `.transcripts` spamming (parent & sub1 repeated 15x,
    // plus a second path pointing at the same `sess-parent` conversation).
    let mut list = String::new();
    for _ in 0..15 {
        list.push_str(&format!("agy\t{parent_full}\n"));
        list.push_str(&format!("agy\t{sub_full}\n"));
    }
    list.push_str(&format!("agy\t{parent_compact}\n"));
    list.push_str(&format!("agy\t{parent_full}\n"));
    write_test_file(&env.cfg.transcripts_path("worker"), &list);

    // `--talk` must print each unique session once (4 talk events total, not 60+).
    let (res, out, hints) = run_words(&mut env, &["logs", "worker", "--talk", "--lines", "200"]);
    res.unwrap();
    assert!(
        hints.contains("talk events 1-4 of 4"),
        "expected exactly 4 unique talk events, got hints={hints:?}\nout:\n{out}"
    );
    assert_eq!(out.matches("run audit").count(), 1, "parent prompt repeated:\n{out}");
    assert_eq!(out.matches("parent done").count(), 1, "parent reply repeated:\n{out}");
    assert_eq!(out.matches("check files").count(), 1, "sub prompt repeated:\n{out}");
    assert_eq!(out.matches("sub done").count(), 1, "sub reply repeated:\n{out}");
    assert_eq!(
        out.matches("--- session ").count(),
        1,
        "expected a single session boundary between the 2 unique sessions:\n{out}"
    );

    // `--json` must emit strictly 2 session headers.
    let (res, json_out, _) = run_words(&mut env, &["logs", "worker", "--json", "--lines", "200"]);
    res.unwrap();
    let session_headers = json_out
        .lines()
        .filter(|l| l.contains(r#""type":"session""#))
        .count();
    assert_eq!(
        session_headers, 2,
        "expected exactly 2 deduplicated sessions in --json:\n{json_out}"
    );
}

#[test]
fn test_logs_does_not_collapse_custom_backend_distinct_paths_with_same_basename() {
    crate::require_termd!();
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-custom-dedupe-");

    // Two distinct directories with identical non-`transcript*` filenames and
    // no embedded `session_id` under a custom (non-built-in) backend.
    let a_path = dir.path().join("a").join("chat.jsonl");
    let b_path = dir.path().join("b").join("chat.jsonl");
    std::fs::create_dir_all(a_path.parent().unwrap()).unwrap();
    std::fs::create_dir_all(b_path.parent().unwrap()).unwrap();
    let a_str = a_path.to_string_lossy().into_owned();
    let b_str = b_path.to_string_lossy().into_owned();

    write_test_file(
        &a_str,
        "{\"type\":\"user\",\"uuid\":\"u1\",\"timestamp\":\"2026-12-09T10:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"first custom prompt\"}}\n\
         {\"type\":\"assistant\",\"uuid\":\"a1\",\"timestamp\":\"2026-12-09T10:00:01Z\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"first custom reply\"}]}}\n",
    );
    write_test_file(
        &b_str,
        "{\"type\":\"user\",\"uuid\":\"u2\",\"timestamp\":\"2026-12-09T10:01:00Z\",\"message\":{\"role\":\"user\",\"content\":\"second custom prompt\"}}\n\
         {\"type\":\"assistant\",\"uuid\":\"a2\",\"timestamp\":\"2026-12-09T10:01:01Z\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"second custom reply\"}]}}\n",
    );

    let list = format!("custom\t{a_str}\ncustom\t{b_str}\n");
    write_test_file(&env.cfg.transcripts_path("worker"), &list);

    let (res, out, _) = run_words(&mut env, &["logs", "worker", "--talk", "--lines", "200"]);
    res.unwrap();
    assert!(out.contains("first custom prompt"), "missing /a/chat.jsonl:\n{out}");
    assert!(out.contains("second custom prompt"), "missing /b/chat.jsonl:\n{out}");

    let (res, json_out, _) = run_words(&mut env, &["logs", "worker", "--json", "--lines", "200"]);
    res.unwrap();
    let session_headers = json_out
        .lines()
        .filter(|l| l.contains(r#""type":"session""#))
        .count();
    assert_eq!(
        session_headers, 2,
        "expected both custom backend sessions to remain distinct in --json:\n{json_out}"
    );
}

#[test]
fn test_logs_scrub_json_grep_no_secret_oracle_and_single_stream_redaction() {
    let mut env = setup_logs();
    let dir = temp_dir("agent-logs-scrub-single-");
    let path = temp_path(&dir, "sess-p.jsonl");
    write_test_file(&path, PARTS_TRANSCRIPT);

    // (a) Security guard: --json --scrub --grep <secret> must match 0 events
    //     (no unredacted secret-existence oracle leak).
    for secret in ["abc123", "zzzz9999yyyy"] {
        let (res, out, hint) = run_words(
            &mut env,
            &["logs", &path, "--json", "--scrub", "--grep", secret],
        );
        res.unwrap();
        assert!(
            out.is_empty(),
            "--json --scrub --grep {secret:?} leaked matching events:\n{out}"
        );
        assert!(
            hint.contains("no events matching"),
            "expected no-match hint for {secret:?}, got {hint:?}"
        );
    }

    // Non-secret grep still matches and redacts the secret in emitted JSON.
    let (res, json_grep_out, _) = run_words(
        &mut env,
        &["logs", &path, "--json", "--scrub", "--grep", "deploy"],
    );
    res.unwrap();
    assert!(!json_grep_out.is_empty(), "expected matching deploy events");
    assert!(!json_grep_out.contains("abc123"), "leaked api_key:\n{json_grep_out}");
    assert!(
        !json_grep_out.contains("zzzz9999yyyy"),
        "leaked bearer token:\n{json_grep_out}"
    );
    assert!(json_grep_out.contains("[redacted:"), "missing redaction marker:\n{json_grep_out}");

    // (b) Text --scrub and --json --scrub redact the exact same secrets identically.
    let (res, text_out, _) = run_words(&mut env, &["logs", &path, "--scrub", "--full"]);
    res.unwrap();
    let (res, json_out, _) = run_words(&mut env, &["logs", &path, "--json", "--scrub"]);
    res.unwrap();
    for secret in ["abc123", "zzzz9999yyyy"] {
        assert!(!text_out.contains(secret), "text leaked {secret}:\n{text_out}");
        assert!(!json_out.contains(secret), "json leaked {secret}:\n{json_out}");
    }
    assert!(text_out.contains("[redacted: secret]"), "text missing secret marker:\n{text_out}");
    assert!(json_out.contains("[redacted: secret]"), "json missing secret marker:\n{json_out}");
    assert!(
        text_out.contains("Authorization: Bearer [redacted: token]"),
        "text missing bearer marker:\n{text_out}"
    );
    assert!(
        json_out.contains("Authorization: Bearer [redacted: token]"),
        "json missing bearer marker:\n{json_out}"
    );

    // (c) Direct verification: text redaction never touches s.file.events, and
    //     --json --scrub (without --grep) never touches s.events or dropped file.events.
    let make_session = || {
        let f = agent_transcript::read_file(&path, None, ALL_EVENTS).unwrap();
        let events = agent_transcript::latest(&f.events);
        LogsSession { file: f, events }
    };

    // Text mode (!o.json): s.events redacted, s.file.events untouched.
    let mut text_sessions = vec![make_session()];
    redact_text_sessions(&mut text_sessions);
    assert!(
        text_sessions[0]
            .events
            .iter()
            .all(|e| !format!("{e:?}").contains("zzzz9999yyyy")),
        "text mode must redact s.events"
    );
    assert!(
        text_sessions[0]
            .file
            .events
            .iter()
            .any(|e| format!("{e:?}").contains("zzzz9999yyyy")),
        "text mode must not touch s.file.events"
    );

    // JSON mode without --grep (both default tail and --start/--lines window):
    // emitted file.events redacted, s.events untouched, dropped file.events untouched.
    let mut json_sessions = vec![make_session()];
    let json_opts = LogsOptions {
        lines: 1,
        start: 1, // keeps only the 1st event (prompt with abc123), drops the tool event with zzzz9999yyyy
        json: true,
        scrub: true,
        ..Default::default()
    };
    let (chunks, _) = json_chunks(&mut json_sessions, &json_opts).unwrap();
    let rendered: String = chunks.iter().map(|c| c.text.as_str()).collect();
    assert!(!rendered.contains("abc123"), "emitted JSON leaked prompt secret:\n{rendered}");
    assert!(rendered.contains("[redacted: secret]"), "missing marker in emitted JSON:\n{rendered}");
    assert!(
        json_sessions[0]
            .events
            .iter()
            .any(|e| format!("{e:?}").contains("abc123")),
        "--json --scrub without --grep must not touch s.events"
    );
    assert!(
        json_sessions[0]
            .file
            .events
            .iter()
            .any(|e| format!("{e:?}").contains("zzzz9999yyyy")),
        "--json --scrub must not scrub dropped events in s.file.events"
    );

    // Non-parts --json --scrub (o.parts() == false): s.events also untouched.
    let mut json_tail_sessions = vec![make_session()];
    let json_tail_opts = LogsOptions {
        lines: 50,
        json: true,
        scrub: true,
        ..Default::default()
    };
    let (tail_chunks_out, _) = json_chunks(&mut json_tail_sessions, &json_tail_opts).unwrap();
    let tail_rendered: String = tail_chunks_out.iter().map(|c| c.text.as_str()).collect();
    assert!(!tail_rendered.contains("abc123"));
    assert!(!tail_rendered.contains("zzzz9999yyyy"));
    assert!(
        json_tail_sessions[0]
            .events
            .iter()
            .any(|e| format!("{e:?}").contains("zzzz9999yyyy")),
        "non-parts --json --scrub must not touch s.events"
    );
}

#[test]
fn test_logs_terminal_fallback_redacts_when_scrub_enabled() {
    crate::require_termd!();
    let env = setup_logs();
    write_test_file(
        &env.cfg.log_path("worker"),
        "$ curl -H 'Authorization: Bearer supersecret123456' https://example.com\r\nok\r\n",
    );

    // 1. Direct build_logs(..., scrub: true) hitting terminal-log fallback must redact secrets.
    let (chunks, why) = build_logs(
        &env.ctx,
        "worker",
        &LogsOptions {
            lines: 50,
            scrub: true,
            ..Default::default()
        },
    )
    .unwrap();
    let local_out: String = chunks.iter().map(|c| c.text.as_str()).collect();
    assert!(
        why.contains("terminal log"),
        "expected terminal-log fallback hint, got {why:?}"
    );
    assert!(
        !local_out.contains("supersecret123456"),
        "build_logs(scrub: true) terminal fallback leaked secret:\n{local_out}"
    );
    assert!(
        local_out.contains("Authorization: Bearer [redacted: token]"),
        "build_logs(scrub: true) missing redaction marker:\n{local_out}"
    );

    // 2. serve_logs(..., terminal: false) hitting terminal-log fallback must also redact secrets.
    let resp = serve_logs(
        &env.ctx,
        &agent_bus::Context::background(),
        LogsRequest {
            agent: "worker".into(),
            lines: 50,
            terminal: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        resp.hint.contains("terminal log"),
        "expected serve_logs terminal-log fallback hint, got {:?}",
        resp.hint
    );
    assert!(
        !resp.output.contains("supersecret123456"),
        "serve_logs(terminal: false) terminal fallback leaked secret:\n{}",
        resp.output
    );
    assert!(
        resp.output.contains("Authorization: Bearer [redacted: token]"),
        "serve_logs(terminal: false) missing redaction marker:\n{}",
        resp.output
    );
}

#[test]
fn test_logs_json_scrub_redacts_both_add_and_overriding_update_secrets() {
    // An `op: add` event carrying secret #1, overridden by an `op: update`
    // event with the same `id` carrying secret #2 (and replacing the earlier
    // text in `s.events`). Both emitted JSON lines from `file.events` must be
    // redacted, and neither secret may leak in `--json --scrub` or via `--grep`.
    let add_ev = Event {
        id: "t-override".into(),
        op: agent_transcript::OP_ADD.into(),
        kind: KIND_TOOL.into(),
        ts: "2026-08-01T12:00:00Z".into(),
        tool: Some(ToolEvent {
            name: "Bash".into(),
            tool_summary: ToolSummary {
                target: "Authorization: Bearer addsecret111111".into(),
                ..Default::default()
            },
            input: Some(
                RawJson::from_json_str(r#"{"command":"Authorization: Bearer addsecret111111"}"#)
                    .unwrap(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    };
    let update_ev = Event {
        id: "t-override".into(),
        op: OP_UPDATE.into(),
        kind: KIND_TOOL.into(),
        ts: "2026-08-01T12:00:01Z".into(),
        tool: Some(ToolEvent {
            name: "Bash".into(),
            tool_summary: ToolSummary {
                target: "echo done".into(),
                ..Default::default()
            },
            result: Some(ToolResult {
                status: agent_transcript::STATUS_OK.into(),
                output: "Authorization: Bearer updsecret222222".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let make_session = || {
        let file = agent_transcript::File {
            session: agent_transcript::Session {
                session_id: "sess-upd".into(),
                harness: "claude".into(),
                title: "Authorization: Bearer titlesecret333333".into(),
                ..Default::default()
            },
            events: vec![add_ev.clone(), update_ev.clone()],
            partial: false,
            lines: 2,
            skipped: 0,
        };
        let events = agent_transcript::latest(&file.events);
        LogsSession { file, events }
    };

    // 1. Plain --json --scrub (non-parts): both add and update lines emitted & redacted.
    let mut sessions = vec![make_session()];
    let (chunks, _) = json_chunks(
        &mut sessions,
        &LogsOptions {
            lines: 50,
            json: true,
            scrub: true,
            ..Default::default()
        },
    )
    .unwrap();
    let out: String = chunks.iter().map(|c| c.text.as_str()).collect();
    let event_lines: Vec<&str> = out
        .lines()
        .filter(|l| l.contains(r#""type":"event""#))
        .collect();
    assert_eq!(
        event_lines.len(),
        2,
        "expected both add and update event lines:\n{out}"
    );
    assert!(event_lines[0].contains(r#""op":"add""#), "{}", event_lines[0]);
    assert!(event_lines[1].contains(r#""op":"update""#), "{}", event_lines[1]);
    for secret in ["addsecret111111", "updsecret222222", "titlesecret333333"] {
        assert!(!out.contains(secret), "leaked {secret} in --json --scrub:\n{out}");
    }
    assert!(
        event_lines[0].contains("[redacted: token]"),
        "add line missing redaction marker: {}",
        event_lines[0]
    );
    assert!(
        event_lines[1].contains("[redacted: token]"),
        "update line missing redaction marker: {}",
        event_lines[1]
    );

    // 2. --json --scrub --grep matching non-secret text in the update still emits
    //    both add and update lines with both secrets redacted.
    let mut grep_sessions = vec![make_session()];
    let (grep_chunks, _) = json_chunks(
        &mut grep_sessions,
        &LogsOptions {
            lines: 50,
            json: true,
            scrub: true,
            grep: "echo done".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let grep_out: String = grep_chunks.iter().map(|c| c.text.as_str()).collect();
    let grep_event_lines: Vec<&str> = grep_out
        .lines()
        .filter(|l| l.contains(r#""type":"event""#))
        .collect();
    assert_eq!(grep_event_lines.len(), 2, "expected both add+update:\n{grep_out}");
    for secret in ["addsecret111111", "updsecret222222", "titlesecret333333"] {
        assert!(!grep_out.contains(secret), "leaked {secret} in grep json:\n{grep_out}");
    }
}
