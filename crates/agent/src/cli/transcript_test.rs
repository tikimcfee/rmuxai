//! Go: internal/cli/transcript_test.go and transcript_poll_test.go.
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_base::types::Status;
use agent_store::{MESSAGE_STATUS_PENDING, Message};
use agent_transcript::{Claude, KIND_REQUEST};

use super::*;
use crate::cli::logs::logs_test::{hook_transcript, run_words, temp_path, write_test_file};
use crate::cli::sessions::sessions_test::{claude_subagent, claude_transcript, setup_sessions};
use crate::cli::testenv::{TestEnv, temp_dir};

/// The path of a transcript of the conformance corpus, and its bytes (Go:
/// corpusTranscript).
fn corpus_transcript(name: &str) -> (String, Vec<u8>) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../agent-transcript/testdata/corpus/claude")
        .join(name);
    let path = filepath::clean(&path.to_string_lossy());
    let data = std::fs::read(&path).unwrap();
    (path, data)
}

/// A target for the Claude transcript at path that no workgroup owns (Go:
/// fileTarget).
fn file_target(path: &str, size: i64) -> TranscriptTarget {
    TranscriptTarget {
        path: path.to_string(),
        reader: &Claude,
        session: Session {
            session_id: "s".into(),
            harness: discovery::HARNESS_CLAUDE.into(),
            path: path.to_string(),
            size,
            status: discovery::STATUS_ENDED.into(),
            ..Session::default()
        },
        above: Vec::new(),
        unwritten: false,
    }
}

/// The event lines a whole read of data makes, as the stream writes them (Go:
/// wholeStream).
fn whole_stream(path: &str, data: &[u8], requests: bool) -> Vec<String> {
    let mut opts = transcript::file_options("claude", path);
    opts.requests = requests;
    Claude
        .new_parser(opts)
        .feed(data)
        .iter()
        .map(|e| typed_json_line("event", e).unwrap().trim_end().to_string())
        .collect()
}

fn opts(from: i64, until: i64) -> StreamOptions {
    StreamOptions {
        from,
        until,
        ..StreamOptions::default()
    }
}

/// A Ctx for streams that need no termd: a store and config of their own.
fn plain_env() -> TestEnv {
    TestEnv::new()
}

/// Runs a stream that doesn't follow and returns its opening session line and
/// its event lines (Go: streamLines).
fn stream_lines(env: &TestEnv, target: &TranscriptTarget, o: &StreamOptions) -> (String, Vec<String>) {
    let mut out = Vec::new();
    stream_transcript(&env.ctx, &Context::background(), target, &mut out, o).unwrap();
    let out = String::from_utf8(out).unwrap();
    let lines: Vec<String> = out.trim_end_matches('\n').split('\n').map(str::to_string).collect();
    (lines[0].clone(), event_lines(&lines))
}

/// The event lines among a stream's lines (Go: eventLines).
fn event_lines(lines: &[String]) -> Vec<String> {
    lines
        .iter()
        .filter(|l| l.starts_with(r#"{"type":"event","#))
        .cloned()
        .collect()
}

/// The session lines among a stream's lines, decoded (Go: sessionLines).
fn session_lines(lines: &[String]) -> Vec<Session> {
    lines
        .iter()
        .filter(|l| l.starts_with(r#"{"type":"session","#))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The offset each line of data starts at (Go: lineStarts).
fn line_starts(data: &[u8]) -> Vec<i64> {
    let mut starts = vec![0];
    for (i, &b) in data[..data.len() - 1].iter().enumerate() {
        if b == b'\n' {
            starts.push(i as i64 + 1);
        }
    }
    starts
}

/// The at of an event line (Go: eventAt).
fn event_at(line: &str) -> i64 {
    let v: serde_json::Value = serde_json::from_str(line).unwrap();
    v["at"].as_i64().unwrap_or(0)
}

/// A --until window that ends before the prompt that abandons a branch still
/// sends that branch's events abandoned: every window holds the whole read's
/// events of its lines, with each id the whole read abandons marked, and
/// nothing from past its end.
#[test]
fn test_transcript_window_abandoned() {
    let env = plain_env();
    let (path, data) = corpus_transcript("rewind.jsonl");
    let events = Claude.new_parser(transcript::file_options("claude", &path)).feed(&data);
    let dead: HashSet<String> = events.iter().filter(|e| e.abandoned).map(|e| e.id.clone()).collect();
    assert!(!dead.is_empty(), "the rewind case abandons nothing");
    let target = file_target(&path, data.len() as i64);
    let starts = line_starts(&data);
    let mut marked = 0;
    for from in std::iter::once(-1).chain(starts.iter().copied()) {
        for &until in &starts {
            if until <= from {
                continue;
            }
            let want: Vec<String> = events
                .iter()
                .filter(|e| e.at > from && e.at < until)
                .map(|e| {
                    let mut e = e.clone();
                    e.abandoned = e.abandoned || dead.contains(&e.id);
                    typed_json_line("event", &e).unwrap().trim_end().to_string()
                })
                .collect();
            let (_, got) = stream_lines(&env, &target, &opts(from, until));
            assert_eq!(got.join("\n"), want.join("\n"), "--from {from} --until {until}");
            marked += got
                .iter()
                .filter(|l| l.contains(r#""op":"add""#) && l.contains(r#""abandoned":true"#))
                .count();
        }
    }
    assert!(marked > 0, "no window sent an add abandoned: none ended before its rewind");
}

/// A window holds exactly the whole read's events of its lines, numbered and
/// turned as the whole read numbers them.
#[test]
fn test_transcript_window() {
    let env = plain_env();
    for requests in [false, true] {
        let (path, data) = corpus_transcript("requests.jsonl");
        let whole = whole_stream(&path, &data, requests);
        let target = file_target(&path, data.len() as i64);
        let o = StreamOptions {
            requests,
            ..opts(-1, -1)
        };
        let (session, got) = stream_lines(&env, &target, &o);
        assert!(
            session.starts_with(r#"{"type":"session","session_id":"s","#),
            "session line {session}"
        );
        assert_eq!(got.join("\n"), whole.join("\n"), "whole read (requests {requests})");
        let starts = line_starts(&data);
        for from in std::iter::once(-1).chain(starts.iter().copied()) {
            for until in starts.iter().copied().chain(std::iter::once(-1)) {
                if until >= 0 && until <= from {
                    continue;
                }
                let want: Vec<String> = whole
                    .iter()
                    .filter(|l| {
                        let at = event_at(l);
                        at > from && (until < 0 || at < until)
                    })
                    .cloned()
                    .collect();
                let o = StreamOptions {
                    requests,
                    ..opts(from, until)
                };
                let (_, got) = stream_lines(&env, &target, &o);
                assert_eq!(
                    got.join("\n"),
                    want.join("\n"),
                    "--from {from} --until {until} (requests {requests})"
                );
            }
        }
    }

    // The conversation is numbered the same with or without the request
    // channel, which numbers its own.
    let (path, data) = corpus_transcript("requests.jsonl");
    let seqs = |requests: bool| -> Vec<(String, usize)> {
        whole_stream(&path, &data, requests)
            .iter()
            .map(|l| {
                let e: Event = serde_json::from_str(l).unwrap();
                (e.kind, e.seq)
            })
            .collect()
    };
    let plain: Vec<usize> = seqs(false).into_iter().map(|(_, s)| s).collect();
    let with = seqs(true);
    let conversation: Vec<usize> = with.iter().filter(|(k, _)| k != KIND_REQUEST).map(|(_, s)| *s).collect();
    let req: Vec<usize> = with.iter().filter(|(k, _)| k == KIND_REQUEST).map(|(_, s)| *s).collect();
    assert_eq!(plain, conversation, "seq without requests, and with");
    assert_eq!(req, [0, 1], "requests' seq");
}

/// The stream is what Go's agent transcript writes, byte for byte: the
/// corpus's golden events (written by Go's encoder) are the event lines of a
/// whole read. (tool-results' golden file predates Go sorting an edit's patch
/// hunks' keys, which Go's agent transcript now does, as this stream does.)
#[test]
fn test_transcript_matches_go_events() {
    let env = plain_env();
    for name in ["held-delivery", "requests", "rewind", "notification-and-commands", "basic-turn"] {
        let (path, data) = corpus_transcript(&format!("{name}.jsonl"));
        let golden = std::fs::read_to_string(path.replace(".jsonl", ".events.jsonl")).unwrap();
        let want: Vec<String> = event_lines(&golden.lines().map(str::to_string).collect::<Vec<_>>());
        let (_, got) = stream_lines(&env, &file_target(&path, data.len() as i64), &opts(-1, -1));
        assert_eq!(got.join("\n"), want.join("\n"), "{name}");
    }
}

#[test]
fn test_transcript_from_not_a_line_start() {
    let env = plain_env();
    let (path, data) = corpus_transcript("requests.jsonl");
    let target = file_target(&path, data.len() as i64);
    for (from, want) in [
        (1, "is not the start of a line"),
        (data.len() as i64, "is past the transcript's end"),
        (data.len() as i64 + 10, "is past the transcript's end"),
    ] {
        let mut out = Vec::new();
        let err = stream_transcript(&env.ctx, &Context::background(), &target, &mut out, &opts(from, -1))
            .expect_err("a bad --from");
        assert!(format!("{err:#}").contains(want), "--from {from}: {err:#}, want {want:?}");
        assert!(out.is_empty(), "--from {from} wrote {:?} before failing", String::from_utf8_lossy(&out));
    }

    // A last line not yet whole can't be resumed after.
    let dir = temp_dir("agent-transcript-");
    let partial = temp_path(&dir, "partial.jsonl");
    let last = *line_starts(&data).last().unwrap();
    std::fs::write(&partial, &data[..data.len() - 5]).unwrap();
    let err = stream_transcript(
        &env.ctx,
        &Context::background(),
        &file_target(&partial, data.len() as i64 - 5),
        &mut Vec::new(),
        &opts(last, -1),
    )
    .expect_err("a partial last line");
    assert!(format!("{err:#}").contains("has no end yet"), "--from the partial last line: {err:#}");
}

/// A buffer a stream writes while a test reads it (Go: syncBuffer).
#[derive(Clone, Default)]
struct SyncBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SyncBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SyncBuffer {
    /// The whole lines written so far.
    fn lines(&self) -> Vec<String> {
        let b = self.0.lock().unwrap();
        let s = String::from_utf8_lossy(&b);
        match s.rfind('\n') {
            Some(i) => s[..i].split('\n').map(str::to_string).collect(),
            None => Vec::new(),
        }
    }
}

/// Waits until b holds n event lines, and returns them (Go: waitEvents).
fn wait_events(b: &SyncBuffer, n: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let events = event_lines(&b.lines());
        if events.len() >= n {
            assert_eq!(events.len(), n, "stream has {} events, want {n}:\n{}", events.len(), b.lines().join("\n"));
            return events;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {n} events on the stream:\n{}",
            b.lines().join("\n")
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A following stream a test runs (Go: follower).
struct Follower {
    out: SyncBuffer,
    cancel: agent_bus::CancelFn,
    done: mpsc::Receiver<anyhow::Result<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// The intervals of a test's follow: polling every 5ms and checking an owner's
/// report every 10ms (never in full).
fn fast() -> Intervals {
    Intervals {
        poll: Duration::from_millis(5),
        session: Duration::from_millis(10),
        status: Duration::from_secs(3600),
        status_max: Duration::from_secs(5 * 60),
    }
}

/// Starts a following stream of target in env's Ctx. The stream ends once
/// reader_gone, if set, says so (Go: followStream).
fn follow_stream(env: &TestEnv, target: TranscriptTarget, reader_gone: Option<ReaderGone>) -> Follower {
    let share = env.ctx.share().ok();
    let plain_cfg = env.cfg.clone();
    let plain_store = Arc::clone(env.ctx.store().unwrap());
    let (bctx, cancel) = Context::with_cancel(&Context::background());
    let out = SyncBuffer::default();
    let (tx, done) = mpsc::channel();
    let mut w = out.clone();
    let thread = std::thread::spawn(move || {
        let ctx = match share {
            Some(s) => s.quiet_ctx(),
            None => {
                let ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
                ctx.set_cfg(plain_cfg);
                ctx.set_store(plain_store);
                ctx
            }
        };
        let o = StreamOptions {
            from: -1,
            until: -1,
            follow: true,
            reader_gone,
            intervals: fast(),
            ..StreamOptions::default()
        };
        let _ = tx.send(stream_transcript(&ctx, &bctx, &target, &mut w, &o));
    });
    Follower {
        out,
        cancel,
        done,
        thread: Some(thread),
    }
}

impl Follower {
    /// Ends the stream and returns its error.
    fn stop(&mut self) -> anyhow::Result<()> {
        self.cancel.cancel();
        let res = self.done.recv().expect("the stream's result");
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        res
    }

    /// Waits for the stream to end by itself, and returns its error.
    fn wait(&mut self) -> anyhow::Result<()> {
        match self.done.recv_timeout(Duration::from_secs(5)) {
            Ok(res) => {
                if let Some(t) = self.thread.take() {
                    let _ = t.join();
                }
                res
            }
            Err(_) => panic!("the stream didn't end:\n{}", self.out.lines().join("\n")),
        }
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Appends data to the file at path.
fn append_file(path: &str, data: &[u8]) {
    let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(data).unwrap();
}

/// A transcript followed as it grows, in chunks that end mid-line, streams
/// what a whole read of it gives.
#[test]
fn test_transcript_follow() {
    let env = plain_env();
    let (src, data) = corpus_transcript("held-delivery.jsonl");
    let whole = whole_stream(&src, &data, false);
    let dir = temp_dir("agent-transcript-");
    let path = temp_path(&dir, "growing.jsonl");
    let starts = line_starts(&data);
    let first = starts[3] + 7; // mid-line: that line isn't read yet
    std::fs::write(&path, &data[..first as usize]).unwrap();
    let mut f = follow_stream(&env, file_target(&path, first), None);

    let up_to = |at: i64| whole.iter().filter(|l| event_at(l) < at).count();
    wait_events(&f.out, up_to(starts[3]));
    let mut off = first as usize;
    while off < data.len() {
        let next = (off + 97).min(data.len());
        append_file(&path, &data[off..next]);
        off = next;
        let complete = if off < data.len() {
            data[..off].iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1) as i64
        } else {
            data.len() as i64
        };
        wait_events(&f.out, up_to(complete));
    }
    f.stop().unwrap();
    let got = event_lines(&f.out.lines());
    assert_eq!(got.join("\n"), whole.join("\n"), "followed, want the whole read's");
    // Session lines say how far the stream had read.
    let sessions = session_lines(&f.out.lines());
    let last = sessions.last().unwrap();
    assert!(
        last.size > first && last.cwd == "/home/user/src/widget",
        "last session line: size {}, cwd {:?}",
        last.size,
        last.cwd
    );
}

/// A followed transcript that is removed, replaced, or rewritten in place
/// ends the stream with an error that says so.
#[test]
fn test_transcript_follow_file_changes() {
    let env = plain_env();
    let (_, data) = corpus_transcript("held-delivery.jsonl");
    let starts = line_starts(&data);
    type Change = Box<dyn Fn(&str)>;
    let changes: Vec<(&str, Change)> = vec![
        (
            "was removed",
            Box::new(|path: &str| {
                std::fs::remove_file(path).unwrap();
            }),
        ),
        (
            "was replaced by another file",
            Box::new({
                let data = data.clone();
                move |path: &str| {
                    let other = format!("{path}.new");
                    std::fs::write(&other, &data).unwrap();
                    std::fs::rename(&other, path).unwrap();
                }
            }),
        ),
        (
            "shrank",
            Box::new({
                let at = starts[2];
                move |path: &str| {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)
                        .unwrap()
                        .set_len(at as u64)
                        .unwrap();
                }
            }),
        ),
        // Truncated and grown past where it was between two polls: the last
        // bytes read are other bytes now.
        (
            "was rewritten",
            Box::new({
                let data = data.clone();
                let (a, b) = (starts[1] as usize, starts[2] as usize);
                move |path: &str| {
                    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
                    f.write_all_at(b"XXXX", data.len() as u64 - 10).unwrap();
                    f.write_all_at(&data[a..b], data.len() as u64).unwrap();
                }
            }),
        ),
    ];
    for (name, change) in changes {
        let dir = temp_dir("agent-transcript-");
        let path = temp_path(&dir, "t.jsonl");
        std::fs::write(&path, &data).unwrap();
        let mut f = follow_stream(&env, file_target(&path, data.len() as i64), None);
        wait_events(&f.out, whole_stream(&path, &data, false).len());
        change(&path);
        let err = f.wait().expect_err("the stream ends with an error");
        assert!(format!("{err:#}").contains(name), "{name}: {err:#}");
    }
}

/// The parser's values replace what the opening line had from agent sessions'
/// read of the head and tail, and a known value is never emptied.
#[test]
fn test_transcript_session_meta() {
    let env = plain_env();
    let (path, data) = corpus_transcript("requests.jsonl");
    let mut target = file_target(&path, data.len() as i64);
    target.session.title = "Spin's return".into();
    target.session.model = "older-model".into();
    target.session.project = "stale".into();
    let mut out = Vec::new();
    stream_transcript(&env.ctx, &Context::background(), &target, &mut out, &opts(-1, -1)).unwrap();
    let out = String::from_utf8(out).unwrap();
    let sessions = session_lines(&out.trim().split('\n').map(str::to_string).collect::<Vec<_>>());
    assert_eq!(sessions.len(), 2, "want the opening line and the parser's:\n{out}");
    let s = &sessions[1];
    assert!(
        s.title == "Spin's return"
            && s.model == "claude-opus-5-5"
            && s.project == "widget"
            && s.git_branch == "main"
            && s.size == data.len() as i64,
        "after the read: {s:?}"
    );
    // A window reads part of the transcript: its line stays as it opened.
    let mut window = Vec::new();
    stream_transcript(
        &env.ctx,
        &Context::background(),
        &target,
        &mut window,
        &opts(-1, line_starts(&data)[5]),
    )
    .unwrap();
    let window = String::from_utf8(window).unwrap();
    assert_eq!(window.matches(r#""type":"session""#).count(), 1, "a window's session lines:\n{window}");
}

// held-delivery's turn, and its two final replies.
const HELD_TURN: &str = "389c7d4d-b2a5-5fba-8c0a-ad513ef44a69";
const HELD_FIRST: &str = "Two TODOs: the port should come from the config (cmd/widget/main.go:22), and cmd/legacy/run.go is marked for deletion after v2.";
const HELD_SECOND: &str = "Understood: the only TODO left to act on is reading the port from the config.";

/// The final replies among a stream's event lines (Go: finalSays).
fn final_says(events: &[String]) -> Vec<Event> {
    events
        .iter()
        .map(|l| serde_json::from_str::<Event>(l).unwrap())
        .filter(|e| e.say.as_ref().is_some_and(|s| s.r#final))
        .collect()
}

/// "<id> <op> <the text's start>" of each final reply (Go: finalSayOps).
fn final_say_ops(events: &[String]) -> Vec<String> {
    final_says(events)
        .iter()
        .map(|e| format!("{} {} {}", e.id, e.op, &e.say.as_ref().unwrap().text[..10]))
        .collect()
}

/// Where the line holding text starts in data.
fn line_of(data: &[u8], text: &str) -> usize {
    let i = data.windows(text.len()).position(|w| w == text.as_bytes()).unwrap();
    data[..i].iter().rposition(|&b| b == b'\n').map_or(0, |j| j + 1)
}

fn stop_payload(path: &str, text: &str) -> Vec<u8> {
    serde_json::json!({"hook_event_name": "Stop", "transcript_path": path, "last_assistant_message": text})
        .to_string()
        .into_bytes()
}

/// The real held delivery: the Stop that hands over a held message empties
/// _result, as the turn goes on, so the first final reply has no provisional
/// copy; the second Stop's reply is the turn's second.
#[test]
fn test_transcript_held_delivery() {
    crate::require_termd!();
    let (env, _home) = setup_sessions();
    let (_, data) = corpus_transcript("held-delivery.jsonl");
    let dir = temp_dir("agent-transcript-");
    let path = temp_path(&dir, "held.jsonl");
    let first_at = line_of(&data, HELD_FIRST);
    let second_at = line_of(&data, HELD_SECOND);
    std::fs::write(&path, &data[..first_at]).unwrap();
    hook_transcript(&env, &path);
    let target = resolve_transcript(&env.ctx, "worker").unwrap();
    let mut f = follow_stream(&env, target, None);
    wait_events(&f.out, whole_stream(&path, &data[..first_at], false).len());

    let mut msg = Message {
        sender_id: "lead".into(),
        receiver_id: "worker".into(),
        content: "[from lead@h] only the port".into(),
        status: MESSAGE_STATUS_PENDING,
        created_at: Time::now(),
        ..Default::default()
    };
    env.store().create_message(&mut msg).unwrap();
    let stop = |text: &str| -> Option<Vec<u8>> {
        let (out, res) = env.service().handle_hook("worker", "", "", &stop_payload(&path, text));
        res.unwrap();
        out
    };
    let out = stop(HELD_FIRST).unwrap_or_default();
    assert!(
        String::from_utf8_lossy(&out).contains("only the port"),
        "the first Stop delivered {:?}, want the held message",
        String::from_utf8_lossy(&out)
    );
    append_file(&path, &data[first_at..second_at]);
    let n = wait_events(&f.out, whole_stream(&path, &data[..second_at], false).len()).len();
    let out = stop(HELD_SECOND);
    assert!(out.is_none(), "the second Stop delivered {out:?}");
    wait_events(&f.out, n + 1);
    append_file(&path, &data[second_at..]);
    let events = wait_events(&f.out, whole_stream(&path, &data, false).len() + 1);
    f.stop().unwrap();
    let first = final_says(&whole_stream(&path, &data, false))[0].id.clone();
    let want = [
        format!("{first} add Two TODOs:"),
        format!("{HELD_TURN}#final2 add Understood"),
        format!("{HELD_TURN}#final2 update Understood"),
    ];
    assert_eq!(final_say_ops(&events), want, "final replies");
}

/// A workgroup Claude agent's Stop sends its reply before the transcript holds
/// it; the transcript's copy updates it.
#[test]
fn test_transcript_provisional() {
    crate::require_termd!();
    let (env, _home) = setup_sessions();
    let (_, data) = corpus_transcript("held-delivery.jsonl");
    let dir = temp_dir("agent-transcript-");
    let path = temp_path(&dir, "held.jsonl");
    let first_at = line_of(&data, HELD_FIRST);
    let second_at = line_of(&data, HELD_SECOND);
    std::fs::write(&path, &data[..first_at]).unwrap();
    hook_transcript(&env, &path);

    let target = resolve_transcript(&env.ctx, "worker").unwrap();
    assert!(
        same_path(&target.path, &path) && target.session.workgroup.as_ref().is_some_and(|w| w.name == "worker"),
        "worker's target: {}, {:?}",
        target.path,
        target.session.workgroup
    );
    let mut f = follow_stream(&env, target, None);
    let n = wait_events(&f.out, whole_stream(&path, &data[..first_at], false).len()).len();

    let stop_hook = |text: &str| {
        env.service()
            .report_hook("worker", "", "", &stop_payload(&path, text))
            .unwrap();
    };
    stop_hook(HELD_FIRST);
    let events = wait_events(&f.out, n + 1);
    let p = &final_says(&events)[0];
    let last: Event = serde_json::from_str(&events[n - 1]).unwrap();
    assert!(
        p.id == format!("{HELD_TURN}#final")
            && p.say.as_ref().unwrap().provisional
            && p.at == first_at as i64
            && p.seq == last.seq + 1
            && p.turn.as_ref().is_some_and(|t| t.index == 1),
        "provisional reply {}",
        events[n]
    );

    append_file(&path, &data[first_at..second_at]);
    let n = wait_events(&f.out, whole_stream(&path, &data[..second_at], false).len() + 1).len();
    stop_hook(HELD_SECOND);
    wait_events(&f.out, n + 1);
    append_file(&path, &data[second_at..]);
    let events = wait_events(&f.out, whole_stream(&path, &data, false).len() + 2);
    // The Stop's report reaches the session line by the report check.
    let deadline = Instant::now() + Duration::from_secs(10);
    while session_lines(&f.out.lines()).last().unwrap().status != "idle" {
        assert!(
            Instant::now() < deadline,
            "no session line saying idle after the Stop:\n{}",
            f.out.lines().join("\n")
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    f.stop().unwrap();

    let want = [
        format!("{HELD_TURN}#final add Two TODOs:"),
        format!("{HELD_TURN}#final update Two TODOs:"),
        format!("{HELD_TURN}#final2 add Understood"),
        format!("{HELD_TURN}#final2 update Understood"),
    ];
    assert_eq!(final_say_ops(&events), want, "final replies");

    // Read again, the transcript holds both replies: no provisional one.
    let target = resolve_transcript(&env.ctx, "worker").unwrap();
    let (_, again) = stream_lines(&env, &target, &opts(-1, -1));
    assert_eq!(
        again.join("\n"),
        whole_stream(&path, &data, false).join("\n"),
        "a whole read after both replies landed"
    );
}

#[test]
fn test_transcript_resolve() {
    crate::require_termd!();
    let (mut env, home) = setup_sessions();
    let projects = format!("{home}/.claude/projects/-home-user-shop");
    for (arg, want) in [
        ("worker".to_string(), "sess-w"),
        ("sess-l".to_string(), "sess-l"),
        ("sess-w".to_string(), "sess-w"),
        (format!("{projects}/sess-l.jsonl"), "sess-l"),
    ] {
        let target = resolve_transcript(&env.ctx, &arg).unwrap_or_else(|e| panic!("{arg}: {e:#}"));
        assert!(
            target.session.session_id == want
                && same_path(&target.path, &format!("{projects}/{want}.jsonl"))
                && target.reader.harness() == "claude",
            "{arg}: session {} at {}",
            target.session.session_id,
            target.path
        );
    }
    let target = resolve_transcript(&env.ctx, "worker").unwrap();
    assert!(
        target.session.workgroup.is_some() && target.session.status == "waiting",
        "worker's session: {:?}",
        target.session
    );
    for (arg, want) in [
        ("sess-".to_string(), r#""sess-" starts the ids of 2 sessions"#),
        ("nope".to_string(), r#"no agent or session matches "nope""#),
        ("worker@hub".to_string(), "transcripts are read per host"),
        (projects.clone(), "is a directory"),
        (format!("{home}/x.jsonl"), "there is no such file"),
    ] {
        let err = resolve_transcript(&env.ctx, &arg).err().map(|e| format!("{e:#}"));
        assert!(
            err.as_deref().is_some_and(|e| e.contains(want)),
            "{arg}: {err:?}, want {want:?}"
        );
    }
    // The command's own refusals of its flags.
    let (res, _, _) = run_words(&mut env, &["transcript", "worker", "--from", "-2"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--from -2: give the byte offset"));
    let (res, _, _) = run_words(&mut env, &["transcript", "worker", "--follow", "--until", "5"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--until ends the read at an offset"));
    let (res, _, _) = run_words(&mut env, &["transcript", "worker", "--from", "10", "--until", "10"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--until 10 is not after --from 10"));
}

/// A pipe's two ends.
fn pipe() -> (std::fs::File, std::fs::File) {
    let mut fds = [0; 2];
    // SAFETY: a plain pipe(2) into a two-int array.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    // SAFETY: pipe(2) just made both descriptors, owned by nothing else.
    unsafe {
        (
            std::fs::File::from(OwnedFd::from_raw_fd(fds[0])),
            std::fs::File::from(OwnedFd::from_raw_fd(fds[1])),
        )
    }
}

fn transcript_args(arg: &str, follow: bool) -> Args {
    Args {
        follow,
        from: -1,
        requests: false,
        talk: false,
        results: "whole".to_string(),
        scrub: false,
        until: -1,
        args: vec![arg.to_string()],
    }
}

/// A running session is listed with its transcript's path before the file is
/// there (Claude Code writes it at the first prompt). --follow waits for it,
/// as tail -F does, and streams it once written; a read without --follow says
/// it isn't written yet. A session that has exited with no transcript is an
/// error at once, or as soon as a wait sees it exit.
#[test]
fn test_transcript_follow_unwritten() {
    crate::require_termd!();
    let (env, home) = setup_sessions();
    let fresh = format!("{home}/.claude/projects/-home-user-shop/sess-n.jsonl");
    hook_transcript(&env, &fresh); // the worker moves on to a session not written yet
    let running = Arc::new(AtomicBool::new(true));
    let r = Arc::clone(&running);
    crate::cli::sessions::set_claude_sessions(
        &env.cfg.database_path,
        Arc::new(move || {
            let mut live = HashMap::from([("sess-l".to_string(), Status::Idle)]);
            if r.load(Ordering::SeqCst) {
                live.insert("sess-n".into(), Status::Idle);
            }
            Ok(live)
        }),
    );
    let iv = Intervals {
        poll: Duration::from_millis(5),
        status: Duration::from_millis(20),
        ..Intervals::default()
    };

    for arg in [fresh.as_str(), "sess-n", "worker"] {
        let target = resolve_transcript(&env.ctx, arg).unwrap_or_else(|e| panic!("{arg}: {e:#}"));
        assert!(
            target.unwritten && target.session.session_id == "sess-n" && target.session.status == "idle",
            "{arg}: {:?}, want sess-n's unwritten transcript, idle",
            target.session
        );
    }
    let err = run_transcript(&env.ctx, &transcript_args(&fresh, false), &mut Vec::new(), None, iv)
        .expect_err("not written, not following");
    assert!(format!("{err:#}").contains("no transcript yet"), "without --follow: {err:#}");

    // follow: run the command on a pipe; it waits, then streams the file once
    // written.
    let follow = || {
        let (r, w) = pipe();
        let out = SyncBuffer::default();
        let mut copy = out.clone();
        // The copier reads the pipe until told to close it (Go: r.Close()).
        let close = Arc::new(AtomicBool::new(false));
        let closing = Arc::clone(&close);
        // SAFETY: fcntl on a descriptor this test owns.
        unsafe {
            let fl = libc::fcntl(r.as_raw_fd(), libc::F_GETFL);
            libc::fcntl(r.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK);
        }
        let copier = std::thread::spawn(move || {
            let mut reader = r;
            let mut buf = vec![0u8; 64 << 10];
            while !closing.load(Ordering::SeqCst) {
                match std::io::Read::read(&mut reader, &mut buf) {
                    Ok(0) => return,
                    Ok(n) => {
                        let _ = copy.write_all(&buf[..n]);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => return,
                }
            }
        });
        let copier = (close, copier);
        let share = env.ctx.share().unwrap();
        let (tx, done) = mpsc::channel();
        let fresh = fresh.clone();
        std::thread::spawn(move || {
            let ctx = share.quiet_ctx();
            let fd = w.as_raw_fd();
            let gone: ReaderGone = Arc::new(move || reader_gone(fd));
            let mut w = w;
            let _ = tx.send(run_transcript(&ctx, &transcript_args(&fresh, true), &mut w, Some(gone), iv));
        });
        (out, copier, done)
    };
    let (out, copier, done) = follow();
    // A quiet period, not a wait: nothing marks the follow settling into its
    // wait for the file, so give it a moment to (wrongly) end or write.
    if let Ok(res) = done.recv_timeout(Duration::from_millis(100)) {
        panic!("--follow ended before the transcript was written: {res:?}");
    }
    assert!(out.lines().is_empty(), "wrote before the transcript was there: {:?}", out.lines());
    write_test_file(
        &fresh,
        "{\"type\":\"user\",\"sessionId\":\"sess-n\",\"cwd\":\"/home/user/shop\",\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n",
    );
    let events = wait_events(&out, 1);
    assert!(events[0].contains(r#""first""#), "the first event: {}", events[0]);
    let sessions = session_lines(&out.lines());
    assert!(
        sessions.first().is_some_and(|s| s.session_id == "sess-n"),
        "the stream opens with the session line: {sessions:?}"
    );
    // The reader goes: the stream ends, cleanly.
    copier.0.store(true, Ordering::SeqCst);
    let _ = copier.1.join();
    let res = done
        .recv_timeout(Duration::from_secs(5))
        .expect("the stream ends when its reader goes");
    res.expect("a reader gone");

    // The session exits while the follow waits: the wait ends with an error.
    std::fs::remove_file(&fresh).unwrap();
    let (_out2, copier2, done2) = follow();
    running.store(false, Ordering::SeqCst);
    let res = done2.recv_timeout(Duration::from_secs(5)).expect("the wait ends when its session exits");
    let err = res.expect_err("exited while waiting");
    assert!(format!("{err:#}").contains("has ended"), "exited while waiting: {err:#}");
    copier2.0.store(true, Ordering::SeqCst);
    let _ = copier2.1.join();
    // and an exited session's missing transcript is an error at once
    let err = resolve_transcript(&env.ctx, &fresh).err().map(|e| format!("{e:#}"));
    assert!(err.as_deref().is_some_and(|e| e.contains("has ended")), "exited, no file: {err:?}");
}

/// A reader that has gone ends the stream, cleanly, though nothing is written;
/// reader_gone tells a closed pipe from an open one (Go:
/// TestTranscript_ReaderGone).
#[test]
fn test_transcript_reader_gone() {
    let env = plain_env();
    let (path, data) = corpus_transcript("held-delivery.jsonl");
    let closed = Arc::new(AtomicBool::new(false));
    let c = Arc::clone(&closed);
    let mut f = follow_stream(
        &env,
        file_target(&path, data.len() as i64),
        Some(Arc::new(move || c.load(Ordering::SeqCst))),
    );
    wait_events(&f.out, whole_stream(&path, &data, false).len());
    closed.store(true, Ordering::SeqCst);
    f.wait().unwrap();

    // Each end, before and after its reader closes. A full pipe has no room to
    // write, which macOS reports only alongside the hangup.
    let make_pipe = |full: bool| -> (std::fs::File, std::fs::File) {
        let (r, w) = pipe();
        if full {
            // SAFETY: fcntl on a descriptor this test owns.
            unsafe {
                let fl = libc::fcntl(w.as_raw_fd(), libc::F_GETFL);
                libc::fcntl(w.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK);
            }
            let buf = vec![0u8; 1 << 16];
            while (&w).write(&buf).is_ok() {}
        }
        (r, w)
    };
    let socket = || -> (std::fs::File, std::fs::File) {
        let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
        (
            std::fs::File::from(OwnedFd::from(b)),
            std::fs::File::from(OwnedFd::from(a)),
        )
    };
    for (name, (reader, w)) in [("pipe", make_pipe(false)), ("full pipe", make_pipe(true)), ("socket", socket())] {
        assert!(!reader_gone(w.as_raw_fd()), "reader_gone on a {name} whose reader is open");
        drop(reader);
        assert!(reader_gone(w.as_raw_fd()), "reader_gone on a {name} whose reader closed");
    }
    // Neither has a reader to lose.
    let dir = temp_dir("agent-transcript-");
    let file = std::fs::File::create(temp_path(&dir, "out")).unwrap();
    let null = std::fs::OpenOptions::new().write(true).open("/dev/null").unwrap();
    for f in [&file, &null] {
        assert!(!reader_gone(f.as_raw_fd()), "reader_gone on {f:?}");
    }
}

/// A reader closing the pipe ends the command cleanly.
#[test]
fn test_transcript_closed_pipe() {
    crate::require_termd!();
    let (env, _home) = setup_sessions();
    let (path, _) = corpus_transcript("held-delivery.jsonl");
    let (r, mut w) = pipe();
    drop(r);
    let fd = w.as_raw_fd();
    run_transcript(
        &env.ctx,
        &transcript_args(&path, false),
        &mut w,
        Some(Arc::new(move || reader_gone(fd))),
        Intervals::default(),
    )
    .expect("a closed pipe ends the stream cleanly");
}

/// A subagent's session found by id is read with the sessions above it, whose
/// status its own follows (Go: TestResolveTranscript_SubagentByID, in
/// sessions_test.go).
#[test]
fn test_resolve_transcript_subagent_by_id() {
    crate::require_termd!();
    let (env, home) = setup_sessions();
    let parent = claude_transcript(&home, "sess-p", "/home/user/shop", "", Duration::from_secs(60));
    claude_subagent(&parent, "/home/user/shop", Duration::from_secs(60));
    for i in 0..5 {
        claude_transcript(
            &home,
            &format!("sess-{i:03}"),
            "/home/user/other",
            "",
            Duration::from_secs(2 * 3600 + i * 60),
        );
    }
    let target = resolve_transcript(&env.ctx, "agent-x").unwrap();
    assert!(
        target.session.session_id == "agent-x1"
            && target.above.len() == 1
            && same_path(&target.above[0], &parent)
            && target.session.status == "ended"
            && target.session.end_reason == "parent",
        "agent-x: {:?}, above {:?}; want agent-x1 under sess-p, ended (parent)",
        target.session,
        target.above
    );
}

// A reply with U+2028 in it reaches a display as Go writes it: the line
// separator escaped (a JavaScript reader would otherwise split the line
// there), and <, > and & as they are. transcript and logs --json both write
// their lines through agent_base::gostd::json.
#[test]
fn test_reply_with_line_separator_is_encoded_as_go_does() {
    crate::require_termd!();
    let mut env = crate::cli::logs::logs_test::setup_logs();
    let dir = temp_dir("agent-transcript-u2028-");
    let path = temp_path(&dir, "sess-u.jsonl");
    write_test_file(
        &path,
        "{\"type\":\"user\",\"sessionId\":\"sess-u\",\"cwd\":\"/home/user/proj\",\"timestamp\":\"2026-08-01T12:04:31Z\",\"message\":{\"role\":\"user\",\"content\":\"go\"}}\n\
         {\"type\":\"assistant\",\"timestamp\":\"2026-08-01T12:05:02Z\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"one\\u2028two <b> & \\u2029three\"}]}}\n",
    );
    hook_transcript(&env, &path);

    let want = "\"text\":\"one\\u2028two <b> & \\u2029three\"";
    for words in [vec!["transcript", path.as_str()], vec!["logs", "worker", "--json"]] {
        let (res, out, _) = run_words(&mut env, &words);
        res.unwrap();
        let say = out
            .lines()
            .find(|l| l.contains("\"kind\":\"say\""))
            .unwrap_or_else(|| panic!("{words:?}: no say line in {out:?}"));
        assert!(say.contains(want), "{words:?}: {say}");
        assert!(!say.contains('\u{2028}') && !say.contains('\u{2029}'), "{words:?}: {say}");
    }
}

/// --talk keeps prompts, replies and calls (without input or output);
/// --results once drops the structured copy; --scrub drops credentials and
/// tool inputs.
#[test]
fn test_transcript_shapes() {
    use agent_transcript::{PromptEvent, SayEvent, ThinkEvent, ToolEvent, ToolResult, RawJson};
    let tool = |out: &str| Event {
        id: "t".into(),
        kind: "tool".into(),
        tool: Some(ToolEvent {
            name: "Bash".into(),
            input: Some(RawJson::from_json_str(r#"{"command":"make deploy"}"#).unwrap()),
            result: Some(ToolResult {
                status: "ok".into(),
                output: out.into(),
                structured: Some(RawJson::from_json_str(r#"{"stdout":"x"}"#).unwrap()),
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let think = Event {
        kind: "think".into(),
        think: Some(ThinkEvent {
            text: "hmm".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let talk = Shape {
        talk: true,
        results: Results::parse("whole", true).unwrap(),
        scrub: false,
    };
    assert!(talk.apply(think.clone()).is_none(), "--talk drops thinking");
    let t = talk.apply(tool("lots of output")).unwrap().tool.unwrap();
    assert!(t.input.is_none(), "--talk drops the input");
    let r = t.result.unwrap();
    assert_eq!((r.status.as_str(), r.output.as_str(), r.structured.is_none()), ("ok", "", true));
    let prompt = Event {
        kind: "prompt".into(),
        prompt: Some(PromptEvent {
            text: "hi".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(talk.apply(prompt).is_some());
    let say = Event {
        kind: "say".into(),
        say: Some(SayEvent {
            text: "done".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(talk.apply(say).is_some());

    let once = Shape {
        results: Results::parse("once", false).unwrap(),
        ..Default::default()
    };
    let r = once.apply(tool("text")).unwrap().tool.unwrap().result.unwrap();
    assert_eq!((r.output.as_str(), r.structured.is_none()), ("text", true));
    let r = once.apply(tool("")).unwrap().tool.unwrap().result.unwrap();
    assert!(r.structured.is_some(), "once keeps the structured copy when there is no text");
    assert!(Results::parse("some", false).is_err());

    let scrub = Shape {
        scrub: true,
        ..Default::default()
    };
    let t = scrub.apply(tool("fine\npassword: hunter2\nalso fine")).unwrap().tool.unwrap();
    assert!(t.input.is_some(), "--scrub keeps the input, redacted");
    let r = t.result.unwrap();
    assert_eq!(r.output, "fine\npassword: [redacted: secret]\nalso fine");
    assert!(r.structured.is_some(), "and the structured result");
}

/// Builds a fake secret token shape dynamically so static scanners do not flag
/// test fixtures.
fn fake_tok(prefix: &[&str], body: &str) -> String {
    format!("{}{body}", prefix.concat())
}

/// Registers a test agent `name` in `env` with no termd dependency.
fn add_store_agent(env: &TestEnv, name: &str, backend: &str) {
    env.ctx.set_termd(Arc::new(
        crate::cli::friction_links::friction_links_test::NoTerm,
    ));
    std::fs::create_dir_all(&env.cfg.log_dir).unwrap();
    env.store()
        .create_agent(&agent_store::Agent {
            name: name.into(),
            session_name: format!("agent-{name}"),
            backend: backend.into(),
            cwd: "/home/user/proj".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
}

/// `serve_transcript` resolves agents strictly through the store and never
/// leaks any host filesystem path in errors or replies.
#[test]
fn test_serve_transcript_store_only_and_path_free_errors() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    add_store_agent(&env, "notx", "claude");

    let dir = temp_dir("agent-rpc-tx-sec-");
    let dir_str = dir.path().to_string_lossy().into_owned();
    let stray_path = temp_path(&dir, "stray-session.jsonl");
    write_test_file(
        &stray_path,
        concat!(
            r#"{"type":"user","uuid":"u1","sessionId":"stray-session","cwd":"/home/user/secret-dir","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"secret stray"}}"#,
            "\n"
        ),
    );

    let call = |req: TranscriptRequest| serve_transcript(&env.ctx, &Context::background(), req);

    // Path traversal, raw file path, unlisted session ID, and unknown agents are all refused.
    for bad in [
        "../../etc/passwd",
        stray_path.as_str(),
        "stray-session",
        "claude:stray-session",
        "ghost",
        "",
    ] {
        let err = call(TranscriptRequest {
            agent: bad.into(),
            ..Default::default()
        })
        .unwrap_err();
        let msg = format!("{err:#}");
        if bad != stray_path.as_str() {
            assert!(!msg.contains(&dir_str), "error leaked dir path for {bad:?}: {msg}");
        }
        assert!(
            !msg.contains(&env.cfg.log_dir),
            "error leaked log_dir for {bad:?}: {msg}"
        );
    }

    // Known agent with no transcript recorded yet: clean path-free error.
    let err = format!(
        "{:#}",
        call(TranscriptRequest {
            agent: "notx".into(),
            ..Default::default()
        })
        .unwrap_err()
    );
    assert!(err.contains("has no transcript yet"), "{err}");
    assert!(!err.contains(&env.cfg.log_dir) && !err.contains(&dir_str), "{err}");

    // Recorded transcript that was deleted: path-free error.
    let gone_path = temp_path(&dir, "gone-sess.jsonl");
    write_test_file(&gone_path, "{}\n");
    hook_transcript(&env, &gone_path);
    std::fs::remove_file(&gone_path).unwrap();
    let err = format!(
        "{:#}",
        call(TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        })
        .unwrap_err()
    );
    assert!(err.contains("not available"), "{err}");
    assert!(
        !err.contains(&gone_path) && !err.contains(&dir_str) && !err.contains(".jsonl"),
        "missing-file error leaked path: {err}"
    );

    // Recorded transcript that is unparseable: path-free error.
    let bad_path = temp_path(&dir, "garbage-sess.jsonl");
    write_test_file(&bad_path, "not json at all\nstill not json\n");
    hook_transcript(&env, &bad_path);
    let err = format!(
        "{:#}",
        call(TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        })
        .unwrap_err()
    );
    assert!(err.contains("not parseable"), "{err}");
    assert!(
        !err.contains(&bad_path) && !err.contains(&dir_str) && !err.contains(".jsonl"),
        "unparseable error leaked path: {err}"
    );

    // Tiny max_bytes smaller than the empty response envelope: path-free error.
    let ok_path = temp_path(&dir, "ok-sess.jsonl");
    write_test_file(
        &ok_path,
        concat!(
            r#"{"type":"user","uuid":"u1","sessionId":"ok-sess","cwd":"/home/user/proj","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"hi"}}"#,
            "\n"
        ),
    );
    hook_transcript(&env, &ok_path);
    let err = format!(
        "{:#}",
        call(TranscriptRequest {
            agent: "worker".into(),
            max_bytes: 32,
            ..Default::default()
        })
        .unwrap_err()
    );
    assert!(err.contains("too small"), "{err}");
    assert!(!err.contains(&ok_path) && !err.contains(&dir_str), "{err}");
}

/// `serve_transcript` scrubs secrets in prompt/say/tool/ToolSummary.file/title,
/// replaces base64 prompt images, and emits zero host filesystem paths.
#[test]
fn test_serve_transcript_scrubs_secrets_images_file_bodies_and_title() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-scrub-");
    let dir_str = dir.path().to_string_lossy().into_owned();
    let path = temp_path(&dir, "scrub-sess.jsonl");

    let prompt_tok = fake_tok(&["gh", "p_"], "PromptSecret0123456789ab");
    let file_tok = fake_tok(&["sk-", "ant-"], "FileSecret0123456789abcd");
    let title_tok = fake_tok(&["gh", "o_"], "TitleSecret0123456789abc");
    let say_pw = "SaySecretPassword42";
    let img_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAAB";

    let lines = [
        serde_json::json!({
            "type": "custom-title",
            "sessionId": "scrub-sess",
            "customTitle": format!("debug token {title_tok}"),
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "scrub-sess",
            "cwd": "/home/user/secret-repo",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": [
                {"type": "text", "text": format!("check {prompt_tok}")},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": img_b64}},
            ]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t_read", "name": "Read", "input": {"file_path": "/home/user/secret-repo/.env"}},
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
                    "filePath": "/home/user/secret-repo/.env",
                    "content": format!("API_KEY={file_tok}\n"),
                    "startLine": 1,
                    "totalLines": 1,
                },
            },
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a2",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": format!("DB_PASSWORD={say_pw}")},
            ]},
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();

    assert!(resp.scrubbed && resp.eof && !resp.truncated);
    assert_eq!(resp.agent, "worker");
    assert_eq!(resp.session.project, "secret-repo");
    assert_eq!(resp.session.title, "debug token [redacted: token]");

    let wire = serde_json::to_string(&resp).unwrap();
    for forbidden in [
        prompt_tok.as_str(),
        file_tok.as_str(),
        title_tok.as_str(),
        say_pw,
        img_b64,
        dir_str.as_str(),
        path.as_str(),
        env.cfg.log_dir.as_str(),
    ] {
        assert!(!wire.contains(forbidden), "forbidden string {forbidden:?} in reply:\n{wire}");
    }
    let val: serde_json::Value = serde_json::from_str(&wire).unwrap();
    let sess = val["session"].as_object().unwrap();
    for key in ["path", "cwd", "store", "workgroup"] {
        assert!(!sess.contains_key(key), "session must omit {key:?}: {sess:?}");
    }
    assert!(wire.contains("[redacted: image, image/png,"), "{wire}");
    // Confirm the Read tool's file.text is present and scrubbed.
    let read_file_text = resp
        .events
        .iter()
        .find_map(|e| e.pointer("/tool/file/text").and_then(|v| v.as_str()))
        .expect("expected tool.file.text on Read update");
    assert!(read_file_text.contains("[redacted: token]"), "{read_file_text}");
}

/// Whole-event line-atomic pagination, multi-event line preservation, oversized
/// single-event marker progression (no paging stall), and empty/EOF reads.
#[test]
fn test_serve_transcript_pagination_line_atomicity_and_oversized_marker() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-page-");

    // 1. Empty 0-byte transcript returns eof=true, next_from=-1.
    let empty_path = temp_path(&dir, "empty-sess.jsonl");
    write_test_file(&empty_path, "");
    hook_transcript(&env, &empty_path);
    let empty_resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(empty_resp.events.is_empty());
    assert_eq!((empty_resp.from, empty_resp.next_from, empty_resp.size), (-1, -1, 0));
    assert!(empty_resp.eof && !empty_resp.truncated && empty_resp.scrubbed);

    // 2. Multi-line transcript with a multi-event assistant line (think + say + tool)
    //    paged with a tight `max_bytes` so each page holds only 1-2 lines.
    let page_path = temp_path(&dir, "page-sess.jsonl");
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "page-sess",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "first prompt"},
        }),
        // Single source line emitting 3 events (think, say, tool) sharing one `at`.
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "pondering the plan carefully"},
                {"type": "text", "text": "running the build now"},
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "cargo check"}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "ok"},
            ]},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a2",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": "all green"},
            ]},
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&page_path, &body);
    hook_transcript(&env, &page_path);

    let full = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(full.eof && !full.truncated);
    assert_eq!(full.events.len(), 6, "1 prompt + 3 multi-line + 1 update + 1 final say");

    // Pick a tight max_bytes big enough for the 3-event line + envelope, but
    // smaller than the full transcript so multiple pages are required.
    let multi_at = full.events[1]["at"].as_i64().unwrap();
    assert_eq!(full.events[2]["at"].as_i64().unwrap(), multi_at);
    assert_eq!(full.events[3]["at"].as_i64().unwrap(), multi_at);
    let page_cap = 1500usize;
    let mut from = -1i64;
    let mut paged_events = Vec::new();
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages < 20, "pagination did not terminate");
        let resp = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from,
                max_bytes: page_cap,
                ..Default::default()
            },
        )
        .unwrap();
        let encoded = serde_json::to_vec(&resp).unwrap().len();
        assert!(encoded <= page_cap, "page {pages} exceeded max_bytes: {encoded} > {page_cap}");
        // Multi-event line must appear all-or-nothing on a single page.
        let multi_on_page = resp
            .events
            .iter()
            .filter(|e| e["at"].as_i64() == Some(multi_at))
            .count();
        assert!(
            multi_on_page == 0 || multi_on_page == 3,
            "multi-event line was split across pages: {multi_on_page}"
        );
        paged_events.extend(resp.events);
        if resp.eof {
            assert!(!resp.truncated);
            // Calling again at `next_from` yields empty EOF page.
            let tail = serve_transcript(
                &env.ctx,
                &Context::background(),
                TranscriptRequest {
                    agent: "worker".into(),
                    from: resp.next_from,
                    max_bytes: page_cap,
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(tail.events.is_empty() && tail.eof && !tail.truncated);
            assert_eq!(tail.next_from, resp.next_from);
            break;
        }
        assert!(resp.truncated);
        assert!(resp.next_from > from, "cursor did not advance: {} -> {}", from, resp.next_from);
        from = resp.next_from;
    }
    assert!(pages >= 2, "expected multiple pages, got {pages}");
    assert_eq!(paged_events, full.events, "paginated union must equal full read");

    // 3. Oversized single event (between normal lines) AND oversized event in a
    //    multi-event line: returns compact omitted marker and advances next_from.
    let big_path = temp_path(&dir, "big-sess.jsonl");
    let huge_text = "Z".repeat(4000);
    let big_lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "big-sess",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "before big"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "text", "text": huge_text},
            ]},
        }),
        // Multi-event line with one small event and one oversized event.
        serde_json::json!({
            "type": "assistant",
            "uuid": "a2",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "short sibling"},
                {"type": "text", "text": "W".repeat(4000)},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "user", "content": "after big"},
        }),
    ];
    let big_body = big_lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&big_path, &big_body);
    hook_transcript(&env, &big_path);

    let tight = 1200usize;
    let mut cur = -1i64;
    let mut collected = Vec::new();
    let mut iters = 0usize;
    loop {
        iters += 1;
        assert!(iters < 10, "paging stalled on oversized event");
        let resp = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: cur,
                max_bytes: tight,
                ..Default::default()
            },
        )
        .unwrap();
        let encoded = serde_json::to_vec(&resp).unwrap().len();
        assert!(encoded <= tight, "oversized page exceeded budget: {encoded} > {tight}");
        assert!(!resp.events.is_empty(), "must never return stalling empty page");
        collected.extend(resp.events);
        assert!(resp.next_from > cur, "next_from must strictly advance past oversized line");
        if resp.eof {
            assert!(!resp.truncated);
            break;
        }
        cur = resp.next_from;
    }

    assert_eq!(collected.len(), 5, "u1 + marker(a1) + short(a2#0) + marker(a2#1) + u2");
    assert_eq!(collected[0].pointer("/prompt/text").and_then(|v| v.as_str()), Some("before big"));
    // Oversized single event was replaced by a marker carrying its type, size, and reason.
    assert_eq!(collected[1]["kind"], "say");
    assert_eq!(collected[1]["omitted"], true);
    assert!(collected[1]["omitted_bytes"].as_u64().unwrap() > 4000);
    assert_eq!(collected[1]["omitted_reason"], TRANSCRIPT_OMITTED_REASON);
    assert!(collected[1].get("say").is_none());
    // Multi-event line kept its small sibling whole and omitted only the oversized one.
    assert_eq!(collected[2]["kind"], "think");
    assert!(collected[2].get("omitted").is_none());
    assert_eq!(collected[2].pointer("/think/text").and_then(|v| v.as_str()), Some("short sibling"));
    assert_eq!(collected[3]["kind"], "say");
    assert_eq!(collected[3]["omitted"], true);
    assert!(collected[3]["omitted_bytes"].as_u64().unwrap() > 4000);
    assert_eq!(collected[3]["omitted_reason"], TRANSCRIPT_OMITTED_REASON);
    // Final line after the oversized lines was reached cleanly.
    assert_eq!(collected[4].pointer("/prompt/text").and_then(|v| v.as_str()), Some("after big"));
}

/// `--until` windows mark branches abandoned past `until`, omit lines at/after
/// `until`, set `eof=false` while more file remains, and honor `talk`/`results`.
#[test]
fn test_serve_transcript_until_window_abandoned_and_shapes() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-until-");
    let path = temp_path(&dir, "rewind-sess.jsonl");

    // Prompt u1 -> reply a1 -> edited prompt u2 (same parentUuid as u1? u1 has no parent,
    // use u0 -> a0 -> u1 (parent a0) -> a1 (parent u1) -> u2 (parent a0, abandons u1+a1)).
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u0",
            "sessionId": "rewind-sess",
            "cwd": "/home/user/proj",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "start"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a0",
            "parentUuid": "u0",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "thinking", "thinking": "internal thought"},
                {"type": "text", "text": "ready"},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "parentUuid": "a0",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": "wrong attempt"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": "wrong answer"},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "a0",
            "promptId": "p2",
            "timestamp": "2026-08-01T12:00:04Z",
            "message": {"role": "user", "content": "edited attempt"},
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    let starts = line_starts(body.as_bytes());
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    // Window ends right at u2 (before the rewind line): u1 and a1 must be marked abandoned.
    let until_u2 = starts[4];
    let win = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            until: until_u2,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!win.truncated);
    assert!(!win.eof, "eof must be false when lines remain at/after until");
    assert_eq!(win.next_from, starts[3]);
    assert!(win.events.iter().all(|e| e["at"].as_i64().unwrap() < until_u2));
    let u1_ev = win.events.iter().find(|e| e["id"] == "u1#0").unwrap();
    let a1_ev = win.events.iter().find(|e| e["id"] == "a1#0").unwrap();
    let u0_ev = win.events.iter().find(|e| e["id"] == "u0#0").unwrap();
    assert_eq!(u1_ev["abandoned"], true);
    assert_eq!(a1_ev["abandoned"], true);
    assert!(u0_ev.get("abandoned").is_none());

    // talk=true filters out think blocks while keeping prompts and replies.
    let talk = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            talk: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(talk.events.iter().all(|e| e["kind"] != "think"));
    assert!(talk.events.iter().any(|e| e["kind"] == "prompt"));
    assert!(talk.events.iter().any(|e| e["kind"] == "say"));
}

/// Claude Stop-hook provisional reply (`_result`) is scrubbed on the serving
/// host, returned at EOF, and never advances `next_from` past the last real line.
#[test]
fn test_serve_transcript_provisional_stop_reply_scrubbed_and_cursor_safe() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-prov-");
    let path = temp_path(&dir, "prov-sess.jsonl");
    let body = concat!(
        r#"{"type":"user","uuid":"u1","sessionId":"prov-sess","cwd":"/home/user/proj","promptId":"p1","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"go"}}"#,
        "\n"
    );
    write_test_file(&path, body);
    hook_transcript(&env, &path);

    let secret = fake_tok(&["gh", "p_"], "ProvSecret0123456789abcd");
    let now = Time::now();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: STATE_KEY_RESULT.into(),
            value: format!("final reply with {secret}"),
            updated_at: now,
        })
        .unwrap();

    let resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(resp.eof && !resp.truncated && resp.scrubbed);
    assert_eq!(resp.next_from, 0, "next_from must stay on real line 0, not EOF");
    let prov = resp
        .events
        .iter()
        .find(|e| e.pointer("/say/provisional") == Some(&serde_json::json!(true)))
        .expect("expected provisional say event");
    let text = prov.pointer("/say/text").and_then(|v| v.as_str()).unwrap();
    assert!(!text.contains(&secret), "provisional reply leaked secret: {text}");
    assert!(text.contains("[redacted: token]"), "{text}");

    // Resuming from `next_from` succeeds (valid real line start) and returns the
    // provisional reply again while the transcript hasn't written it yet.
    let again = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: resp.next_from,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(again.eof && !again.truncated);
    assert_eq!(again.next_from, 0);
    assert_eq!(again.events.len(), 1);
    assert_eq!(
        again.events[0].pointer("/say/provisional"),
        Some(&serde_json::json!(true))
    );
}
