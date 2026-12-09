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
        rpc_bounded: false,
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
/// host, returned at EOF, never advances `next_from` past the last real line,
/// does not duplicate on subsequent polls, and lands as an `op: "update"` under
/// `#final` once the transcript writes its copy (both on checkpoint hit and miss).
#[test]
fn test_serve_transcript_provisional_stop_reply_scrubbed_and_cursor_safe() {
    for evict_cache in [false, true] {
        let env = plain_env();
        add_store_agent(&env, "worker", "claude");
        let dir = temp_dir("agent-rpc-tx-prov-");
        let path = temp_path(&dir, "prov-sess.jsonl");
        let line0 = concat!(
            r#"{"type":"user","uuid":"u1","sessionId":"prov-sess","cwd":"/home/user/proj","promptId":"p1","timestamp":"2026-08-01T12:00:00Z","message":{"role":"user","content":"go"}}"#,
            "\n"
        );
        write_test_file(&path, line0);
        hook_transcript(&env, &path);

        let secret = fake_tok(&["gh", "p_"], "ProvSecret0123456789abcd");
        let reply_text = format!("final reply with {secret}");
        let now = Time::now();
        env.store()
            .set_state(&agent_store::StateEntry {
                agent_name: "worker".into(),
                key: STATE_KEY_RESULT.into(),
                value: reply_text.clone(),
                updated_at: now,
            })
            .unwrap();

        let cache = Mutex::new(Vec::new());
        // Page N: contains prompt + provisional say (`p1#final`, op: add, provisional: true).
        let (resp, _) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
            MAX_SERVE_LINE_BYTES,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert!(resp.eof && !resp.truncated && resp.scrubbed);
        assert!(!resp.session_token.is_empty() && !resp.session_changed);
        assert_eq!(resp.next_from, 0, "next_from must stay on real line 0, not EOF");
        let prov = resp
            .events
            .iter()
            .find(|e| e.pointer("/say/provisional") == Some(&serde_json::json!(true)))
            .expect("expected provisional say event");
        assert_eq!(prov["id"], "p1#final");
        assert_eq!(prov["op"], "add");
        let text = prov.pointer("/say/text").and_then(|v| v.as_str()).unwrap();
        assert!(!text.contains(&secret), "provisional reply leaked secret: {text}");
        assert!(text.contains("[redacted: token]"), "{text}");

        if evict_cache {
            cache.lock().unwrap().clear();
        }

        // Polling from `next_from` before the transcript writes the copy returns
        // empty `events` rather than duplicating `#final` (or creating `#final2`).
        let (idle_poll, m_idle) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: resp.next_from,
                session_token: resp.session_token.clone(),
                ..Default::default()
            },
            MAX_SERVE_LINE_BYTES,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert_eq!(m_idle.used_checkpoint, !evict_cache);
        assert!(idle_poll.eof && !idle_poll.truncated);
        assert_eq!(idle_poll.next_from, 0);
        assert!(
            idle_poll.events.is_empty(),
            "evict_cache={evict_cache}: expected no duplicate provisional before transcript write, got {:?}",
            idle_poll.events
        );

        // Now the transcript writes the closing assistant reply.
        let line1 = serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {
                "role": "assistant",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": reply_text}],
            },
        })
        .to_string()
            + "\n";
        write_test_file(&path, &format!("{line0}{line1}"));

        if evict_cache {
            cache.lock().unwrap().clear();
        }

        // Page N+1: the transcript's own copy arrives as an `op: "update"` of
        // `p1#final` (not a second `add`), scrubbed and non-provisional.
        let (next, m_next) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: resp.next_from,
                session_token: idle_poll.session_token.clone(),
                ..Default::default()
            },
            MAX_SERVE_LINE_BYTES,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert_eq!(m_next.used_checkpoint, !evict_cache);
        assert!(next.eof && !next.truncated);
        assert_eq!(next.next_from, line0.len() as i64);
        assert_eq!(
            next.events.len(),
            1,
            "evict_cache={evict_cache}: expected one update event, got {:?}",
            next.events
        );
        let fin = &next.events[0];
        assert_eq!(fin["id"], "p1#final", "evict_cache={evict_cache}: {fin}");
        assert_eq!(fin["op"], "update", "evict_cache={evict_cache}: {fin}");
        assert!(
            fin.pointer("/say/provisional").is_none(),
            "confirmed update must not be provisional: {fin}"
        );
        assert_eq!(fin.pointer("/say/final"), Some(&serde_json::json!(true)));
        let fin_text = fin.pointer("/say/text").and_then(|v| v.as_str()).unwrap();
        assert!(!fin_text.contains(&secret), "final update leaked secret: {fin_text}");
        assert!(fin_text.contains("[redacted: token]"), "{fin_text}");
    }
}

/// Round 3 narrowed RPC shape: `requests: true` is refused on `serve_transcript`,
/// `tool.result.structured` (including Claude `toolUseResult.file.base64`) is
/// dropped, and request blobs never leave `OP_TRANSCRIPT`.
#[test]
fn test_serve_transcript_scrubs_tool_result_and_request_images() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-m5-");
    let path = temp_path(&dir, "m5-sess.jsonl");

    let png_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
    let jpg_b64 = "/9j/4AAQSkZJRgABAQEASABIAAD/2wBDAP//////////////////////////////////////////////////////wgALCAABAAEBAREA/8QAFBABAAAAAAAAAAAAAAAAAAAAAP/aAAgBAQABPxA=";
    let webp_b64 = "UklGRh4AAABXRUJQVlA4TBEAAAAvAAAAAAfQ//73v/+BiOh/AAA=";
    let req_tok = fake_tok(&["gh", "p_"], "ReqSecret0123456789abcde");

    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "sessionId": "m5-sess",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "read diagram"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t_img", "name": "Read", "input": {"file_path": "/home/user/proj/shot.png"}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "a1",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_img", "content": "Read image shot.png"},
            ]},
            "toolUseResult": {
                "type": "image",
                "file": {
                    "base64": png_b64,
                    "type": "image/png",
                    "originalSize": 100,
                }
            },
        }),
        serde_json::json!({
            "type": "api-request-blob",
            "hash": "b1",
            "message": {
                "role": "user",
                "content": [
                    {"type": "text", "text": format!("token {req_tok} and inline data:image/webp;base64,{webp_b64}")},
                    {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": jpg_b64}},
                ],
            },
        }),
        serde_json::json!({
            "type": "api-request",
            "id": "req1",
            "timestamp": "2026-08-01T12:00:03Z",
            "params": {"model": "claude-opus-4-6", "api_key": req_tok},
            "tail": ["b1"],
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    // `requests: true` is refused explicitly on `serve_transcript`.
    let req_err = format!(
        "{:#}",
        serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                requests: true,
                ..Default::default()
            },
        )
        .unwrap_err()
    );
    assert!(
        req_err.contains("request blobs") && req_err.contains("agent transcript --requests"),
        "expected explicit requests refusal: {req_err}"
    );

    let resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(resp.scrubbed && resp.eof);
    let wire = serde_json::to_string(&resp).unwrap();
    for secret in [png_b64, jpg_b64, webp_b64, req_tok.as_str()] {
        assert!(!wire.contains(secret), "leaked payload {secret:?}: {wire}");
    }
    assert!(
        resp.events.iter().all(|e| e["kind"] != "request"),
        "OP_TRANSCRIPT must never emit request events: {wire}"
    );
    assert!(
        resp.events
            .iter()
            .all(|e| e.pointer("/tool/result/structured").is_none()),
        "OP_TRANSCRIPT must drop tool.result.structured: {wire}"
    );
    // Tool summary & text output remain available.
    let tool_upd = resp
        .events
        .iter()
        .find(|e| e["id"] == "t_img" && e["op"] == "update")
        .expect("expected Read tool update");
    assert_eq!(tool_upd.pointer("/tool/action").and_then(|v| v.as_str()), Some("read"));
    assert_eq!(
        tool_upd.pointer("/tool/result/output").and_then(|v| v.as_str()),
        Some("Read image shot.png")
    );
}

/// M1: Raw lines exceeding the serve line cap are discarded without buffering
/// or parsing (including across read-chunk boundaries) and replaced by a compact
/// byte-count marker; a canceled Context aborts promptly.
#[test]
fn test_serve_transcript_raw_line_cap_and_cancel() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-cap-");
    let path = temp_path(&dir, "cap-sess.jsonl");

    let line0 = serde_json::json!({
        "type": "user",
        "uuid": "u1",
        "sessionId": "cap-sess",
        "cwd": "/home/user/proj",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "before huge line"},
    })
    .to_string()
        + "\n";
    // Over 70 KiB so discarding spans two 64 KiB read chunks!
    let line1 = serde_json::json!({
        "type": "assistant",
        "uuid": "a1",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {"role": "assistant", "content": [{"type": "text", "text": "X".repeat(70 * 1024)}]},
    })
    .to_string()
        + "\n";
    let line2 = serde_json::json!({
        "type": "user",
        "uuid": "u2",
        "timestamp": "2026-08-01T12:00:02Z",
        "message": {"role": "user", "content": "after huge line"},
    })
    .to_string()
        + "\n";
    let body = format!("{line0}{line1}{line2}");
    let starts = line_starts(body.as_bytes());
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let mut from = -1i64;
    let mut events = Vec::new();
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages <= 5, "raw-line-cap paging did not terminate");
        let resp = serve_transcript_with_line_cap(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from,
                ..Default::default()
            },
            2048,
        )
        .unwrap();
        events.extend(resp.events);
        if resp.eof {
            assert!(!resp.truncated);
            assert_eq!(resp.next_from, starts[2]);
            break;
        }
        assert!(resp.truncated && resp.next_from > from);
        from = resp.next_from;
    }
    assert_eq!(events.len(), 3, "got {events:?}");
    assert_eq!(events[0].pointer("/prompt/text").and_then(|v| v.as_str()), Some("before huge line"));
    assert_eq!(events[1]["kind"], "omitted");
    assert_eq!(events[1]["omitted"], true);
    assert_eq!(events[1]["at"], starts[1]);
    assert_eq!(events[1]["omitted_bytes"], line1.len());
    assert_eq!(events[1]["omitted_reason"], TRANSCRIPT_OMITTED_REASON);
    assert_eq!(events[2].pointer("/prompt/text").and_then(|v| v.as_str()), Some("after huge line"));

    // Also verify starting directly before the oversized raw line on a cold
    // cache miss (no checkpoint) discards cleanly and advances past it.
    let cold_cache = Mutex::new(Vec::new());
    let (cold, cold_m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: starts[0],
            ..Default::default()
        },
        2048,
        &cold_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!cold_m.used_checkpoint);
    assert!(cold.eof && !cold.truncated);
    assert_eq!(cold.next_from, starts[2]);
    assert_eq!(cold.events.len(), 2);
    assert_eq!(cold.events[0]["kind"], "omitted");
    assert_eq!(cold.events[0]["omitted_bytes"], line1.len());
    assert_eq!(cold.events[1].pointer("/prompt/text").and_then(|v| v.as_str()), Some("after huge line"));

    // Pre-canceled Context returns immediately with a cancellation error.
    let (cctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let err = serve_transcript(
        &env.ctx,
        &cctx,
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").to_lowercase().contains("cancel"),
        "expected cancellation error, got {err:#}"
    );
}

/// M1 + L7: Parser checkpoint cache hits across growing files and multi-page
/// pagination, and invalidates cleanly on an in-place rewrite.
#[test]
fn test_serve_transcript_checkpoint_cache_growth_and_rewrite() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-cp-");
    let path = temp_path(&dir, "cp-sess.jsonl");

    let mk_user = |uuid: &str, text: &str| {
        format!(
            r#"{{"cwd":"/home/user/proj","type":"user","uuid":"{uuid}","sessionId":"cp-sess","timestamp":"2026-08-01T12:00:00Z","message":{{"role":"user","content":"{text}"}}}}"#
        ) + "\n"
    };
    let l0 = mk_user("u0", "turn zero");
    let l1 = mk_user("u1", "turn one");
    let l2 = mk_user("u2", "turn two");
    let l3 = mk_user("u3", "turn three");
    write_test_file(&path, &format!("{l0}{l1}"));
    hook_transcript(&env, &path);

    let cache = Mutex::new(Vec::new());
    let (p1, m1) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!m1.used_checkpoint);
    assert!(p1.eof && p1.events.len() == 2);
    assert_eq!(p1.next_from, l0.len() as i64);

    // File grows between pages: next read hits the checkpoint cache and returns
    // only the newly appended lines with continuous seq numbers.
    write_test_file(&path, &format!("{l0}{l1}{l2}{l3}"));
    let (p2, m2) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p1.next_from,
            session_token: p1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(m2.used_checkpoint, "expected checkpoint hit on sequential growth read");
    assert!(p2.eof && !p2.truncated);
    assert_eq!(p2.events.len(), 2);
    assert_eq!(p2.events[0]["id"], "u2#0");
    assert_eq!(p2.events[0]["seq"], 2);
    assert_eq!(p2.events[1]["id"], "u3#0");
    assert_eq!(p2.events[1]["seq"], 3);

    // Rewrite ONLY the head (first 64 bytes: `cwd` in l0) in place while
    // keeping the trailing 64 bytes before `after_pos_at` byte-for-byte
    // identical: head sample verification must invalidate the checkpoint (M-new-2).
    let l0_head_edit = l0.replace("/home/user/proj", "/home/user/edit");
    assert_eq!(l0_head_edit.len(), l0.len());
    assert_ne!(&l0_head_edit.as_bytes()[..64], &l0.as_bytes()[..64]);
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        f.write_all(format!("{l0_head_edit}{l1}{l2}{l3}").as_bytes())
            .unwrap();
    }
    let (p_head, m_head) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p2.next_from,
            session_token: p2.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(
        !m_head.used_checkpoint,
        "head-sample rewrite must invalidate checkpoint even when tail bytes match"
    );
    assert_eq!(p_head.session.project, "edit");

    // Rewrite the tail in place (same inode via OpenOptions truncate, changing
    // `uuid` in the trailing 64 bytes while keeping head + line offsets intact):
    // tail check fails and falls back to a fresh parse.
    let l1_alt = mk_user("x1", "REPLACED");
    let l2_alt = mk_user("x2", "REPLACED");
    let l3_alt = mk_user("x3", "REPLACED3!");
    let l4_new = mk_user("u4", "after rewrite");
    assert_eq!(l1_alt.len(), l1.len());
    assert_eq!(l2_alt.len(), l2.len());
    assert_eq!(l3_alt.len(), l3.len());
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        f.write_all(format!("{l0_head_edit}{l1_alt}{l2_alt}{l3_alt}{l4_new}").as_bytes())
            .unwrap();
    }
    let (p3, m3) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p2.next_from,
            session_token: p2.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!m3.used_checkpoint, "in-place tail rewrite must invalidate checkpoint");
    assert_eq!(p3.events.len(), 1);
    assert_eq!(p3.events[0]["id"], "u4#0");

    // Multi-page truncation also hits the checkpoint cache via `overflow_line`.
    let (mp1, m_mp1) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 950,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!m_mp1.used_checkpoint && mp1.truncated && !mp1.eof);
    let (mp2, m_mp2) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: mp1.next_from,
            max_bytes: 950,
            session_token: mp1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(m_mp2.used_checkpoint, "expected checkpoint hit on truncated multi-page resume");
    assert!(!mp2.events.is_empty());

    // M-new-1: Byte-capped LRU eviction evicts the oldest entry when adding a
    // second entry exceeds `max_cache_bytes` even with << MAX_CHECKPOINTS slots.
    let small_cache = Mutex::new(Vec::new());
    let (c1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 950,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &small_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let one_entry_bytes = small_cache.lock().unwrap()[0].approx_bytes;
    let tight_cap = one_entry_bytes + one_entry_bytes / 2;
    small_cache.lock().unwrap().clear();

    // Populate slot 1 (shape: talk=false) then slot 2 (shape: talk=true) under `tight_cap`.
    let (s1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 950,
            talk: false,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &small_cache,
        tight_cap,
    )
    .unwrap();
    assert_eq!(small_cache.lock().unwrap().len(), 1);
    let _ = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 950,
            talk: true,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &small_cache,
        tight_cap,
    )
    .unwrap();
    {
        let guard = small_cache.lock().unwrap();
        assert_eq!(guard.len(), 1, "byte cap must evict LRU slot");
        let total: usize = guard.iter().map(|c| c.approx_bytes).sum();
        assert!(total <= tight_cap, "cached bytes {total} exceeded cap {tight_cap}");
    }
    // Resuming slot 1 now misses because slot 2 evicted it under the byte cap.
    let (_, m_evicted) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: s1.next_from,
            max_bytes: 950,
            talk: false,
            session_token: c1.session_token,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &small_cache,
        tight_cap,
    )
    .unwrap();
    assert!(!m_evicted.used_checkpoint, "LRU entry should have been evicted by byte cap");
}

/// L7: A trailing partial line without `\n` is never emitted until its `\n`
/// lands (for both normal and over-cap lines).
#[test]
fn test_serve_transcript_trailing_partial_line() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-partial-");
    let path = temp_path(&dir, "partial-sess.jsonl");

    let l0 = serde_json::json!({
        "type": "user",
        "uuid": "u0",
        "sessionId": "partial-sess",
        "cwd": "/home/user/proj",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "complete"},
    })
    .to_string()
        + "\n";
    let l1_full = serde_json::json!({
        "type": "assistant",
        "uuid": "a0",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {"role": "assistant", "content": [{"type": "text", "text": "arrived"}]},
    })
    .to_string();
    let l1_half = &l1_full[..l1_full.len() / 2];

    write_test_file(&path, &format!("{l0}{l1_half}"));
    hook_transcript(&env, &path);

    let r1 = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(r1.eof && !r1.truncated);
    assert_eq!(r1.events.len(), 1);
    assert_eq!(r1.next_from, 0);

    // Finish writing line 1 with its trailing newline.
    write_test_file(&path, &format!("{l0}{l1_full}\n"));
    let r2 = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: r1.next_from,
            session_token: r1.session_token.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(r2.eof && !r2.truncated);
    assert_eq!(r2.events.len(), 1);
    assert_eq!(r2.events[0]["id"], "a0#0");
    assert_eq!(r2.next_from, l0.len() as i64);

    // L-new-2: Over-cap trailing partial line without `\n` is also held back
    // until its `\n` lands, then emitted as a byte-count omitted marker.
    let l2_huge_partial = serde_json::json!({
        "type": "assistant",
        "uuid": "a1",
        "timestamp": "2026-08-01T12:00:02Z",
        "message": {"role": "assistant", "content": [{"type": "text", "text": "P".repeat(2000)}]},
    })
    .to_string();
    write_test_file(&path, &format!("{l0}{l1_full}\n{l2_huge_partial}"));
    let r3 = serve_transcript_with_line_cap(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: r2.next_from,
            session_token: r2.session_token.clone(),
            ..Default::default()
        },
        512,
    )
    .unwrap();
    assert!(r3.eof && !r3.truncated);
    assert!(r3.events.is_empty(), "partial over-cap line must not be emitted yet");
    assert_eq!(r3.next_from, r2.next_from);

    write_test_file(&path, &format!("{l0}{l1_full}\n{l2_huge_partial}\n"));
    let r4 = serve_transcript_with_line_cap(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: r3.next_from,
            session_token: r3.session_token.clone(),
            ..Default::default()
        },
        512,
    )
    .unwrap();
    assert!(r4.eof && !r4.truncated);
    assert_eq!(r4.events.len(), 1);
    assert_eq!(r4.events[0]["kind"], "omitted");
    assert_eq!(r4.events[0]["omitted"], true);
    assert_eq!(r4.events[0]["omitted_bytes"], l2_huge_partial.len() + 1);
}

/// M2 + L7: Switching an agent's transcript between pages returns
/// `session_changed: true` with the new `session_token` even when the caller's
/// old `from` is past the new file's EOF, so the caller restarts cleanly at -1.
#[test]
fn test_serve_transcript_session_token_switch() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-switch-");
    let path_a = temp_path(&dir, "sess-a.jsonl");
    let path_b = temp_path(&dir, "sess-b.jsonl");

    let body_a = [
        serde_json::json!({
            "type": "user",
            "uuid": "ua0",
            "sessionId": "sess-a",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "long first session ".repeat(20)},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "ua1",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "user", "content": "second prompt in session A"},
        }),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    let body_b = serde_json::json!({
        "type": "user",
        "uuid": "ub0",
        "sessionId": "sess-b",
        "cwd": "/home/user/proj",
        "timestamp": "2026-08-01T12:05:00Z",
        "message": {"role": "user", "content": "hi"},
    })
    .to_string()
        + "\n";
    write_test_file(&path_a, &body_a);
    write_test_file(&path_b, &body_b);
    hook_transcript(&env, &path_a);

    let p1 = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!p1.session_token.is_empty() && !p1.session_changed);
    assert!(p1.next_from > body_b.len() as i64, "old cursor must exceed new file size");

    // Agent switches to shorter transcript B (/clear or respawn).
    hook_transcript(&env, &path_b);
    let switched = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p1.next_from,
            session_token: p1.session_token.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(switched.session_changed, "expected session_changed=true");
    assert!(switched.events.is_empty());
    assert_eq!((switched.from, switched.next_from), (-1, -1));
    assert!(!switched.session_token.is_empty());
    assert_ne!(switched.session_token, p1.session_token);
    assert!(switched.scrubbed);

    // Caller restarts at -1 with the new session_token.
    let fresh = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: switched.next_from,
            session_token: switched.session_token.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!fresh.session_changed && fresh.eof);
    assert_eq!(fresh.events.len(), 1);
    assert_eq!(fresh.events[0]["id"], "ub0#0");
}

/// M1 + L-new-1: Non-Claude (`agy`) `until` windows stop at `until` without
/// reading or parsing the remainder of the file to EOF (fails without the early
/// break on `p.pos().at >= req.until`).
#[test]
fn test_serve_transcript_agy_until_stops_without_eof_scan() {
    let env = plain_env();
    add_store_agent(&env, "worker", "agy");
    let dir = temp_dir("agent-rpc-tx-agy-");
    let path = temp_path(&dir, "agy-sess.jsonl");

    let l0 = r#"{"step_index":0,"type":"USER_INPUT","source":"USER_EXPLICIT","content":"<USER_REQUEST>\nfirst\n</USER_REQUEST>"}"#.to_string() + "\n";
    let l1 = r#"{"step_index":1,"type":"PLANNER_RESPONSE","content":"done first"}"#.to_string() + "\n";
    // Line 2 at `until` is >150 KiB (multiple 64 KiB read chunks), followed by
    // a model-bearing line at EOF: stopping at `until` reads at most one 64 KiB
    // chunk and never observes the post-`until` model.
    let l2 = format!(
        r#"{{"step_index":2,"type":"USER_INPUT","source":"USER_EXPLICIT","content":"{}"}}"#,
        "Z".repeat(160 * 1024)
    ) + "\n";
    let l3 = r#"{"step_index":3,"type":"USER_INPUT","source":"USER_EXPLICIT","model":"post-until-model","content":"<USER_REQUEST>\nafter\n</USER_REQUEST>"}"#.to_string() + "\n";
    let body = format!("{l0}{l1}{l2}{l3}");
    let starts = line_starts(body.as_bytes());
    write_test_file(&path, &body);
    write_test_file(&env.cfg.transcripts_path("worker"), &format!("agy\t{path}\n"));

    let cache = Mutex::new(Vec::new());
    let (win, metrics) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            until: starts[2],
            ..Default::default()
        },
        1024,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!win.truncated && !win.eof);
    assert_eq!(win.next_from, starts[1]);
    assert!(win.events.iter().all(|e| e["at"].as_i64().unwrap() < starts[2]));
    assert!(win.events.iter().all(|e| e.get("omitted").is_none()));
    assert!(
        metrics.bytes_read <= 64 * 1024,
        "agy until window read {} bytes instead of stopping at until ({})",
        metrics.bytes_read,
        starts[2]
    );
    assert_ne!(
        win.session.model, "post-until-model",
        "agy until window must not parse lines after until"
    );
}

/// M4 + L7: Rewind abandon-only updates are slimmed before budgeting so large
/// branches fit without emitting markers, `talk` filters them by kind, and
/// line-collapse markers list `omitted_ids` (short) or `omitted_first_id` /
/// `omitted_last_id` (long).
#[test]
fn test_serve_transcript_slim_abandon_and_line_collapse_marker() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-m4-");
    let path = temp_path(&dir, "slim-sess.jsonl");

    let big_body = "B".repeat(2500);
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u0",
            "sessionId": "slim-sess",
            "cwd": "/home/user/proj",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "root"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a0",
            "parentUuid": "u0",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": "ok"},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "parentUuid": "a0",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": "wrong branch"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "thinking", "thinking": big_body},
                {"type": "text", "text": big_body},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "a0",
            "promptId": "p2",
            "timestamp": "2026-08-01T12:00:04Z",
            "message": {"role": "user", "content": "edited branch"},
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    let starts = line_starts(body.as_bytes());
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    // Reading only the rewind line (`from = starts[3]`) with `max_bytes = 1800`
    // would overflow if abandon updates cloned `big_body` (2 x 2500B), but slim
    // abandon updates fit whole with zero omitted markers!
    let rewind = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: starts[3],
            max_bytes: 1800,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rewind.eof && !rewind.truncated);
    assert_eq!(rewind.events.len(), 4, "u2 add + 3 slim abandon updates: {:?}", rewind.events);
    assert_eq!(rewind.events[0]["id"], "u2#0");
    assert_eq!(rewind.events[0]["op"], "add");
    for upd in &rewind.events[1..] {
        assert_eq!(upd["op"], "update");
        assert_eq!(upd["abandoned"], true);
        assert!(upd.get("omitted").is_none());
        assert!(upd.get("prompt").is_none() && upd.get("think").is_none() && upd.get("say").is_none());
    }

    // With `talk: true`, the `think` slim abandon update is dropped while prompt/say stay.
    let rewind_talk = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: starts[3],
            talk: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rewind_talk.events.iter().all(|e| e["kind"] != "think"));
    assert_eq!(rewind_talk.events.len(), 3, "u2 add + u1 prompt + a1 say");

    // Line-collapse marker: short multi-event line (6 events) lists `omitted_ids`;
    // long multi-event line (40 events > 32) lists `omitted_first_id` + `omitted_last_id`.
    let collapse_path = temp_path(&dir, "collapse-sess.jsonl");
    let blocks_6: Vec<serde_json::Value> = (0..6)
        .map(|i| serde_json::json!({"type": "text", "text": format!("block {i} {}", "A".repeat(400))}))
        .collect();
    let blocks_40: Vec<serde_json::Value> = (0..40)
        .map(|i| serde_json::json!({"type": "text", "text": format!("long {i} {}", "B".repeat(200))}))
        .collect();
    let collapse_body = [
        serde_json::json!({
            "type": "assistant",
            "uuid": "c6",
            "sessionId": "collapse-sess",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "assistant", "content": blocks_6},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "c40",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": blocks_40},
        }),
    ]
    .iter()
    .map(|v| v.to_string())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";
    write_test_file(&collapse_path, &collapse_body);
    hook_transcript(&env, &collapse_path);

    // Budget big enough for 1 collapsed marker with 6 IDs (~450B + envelope ~350B = ~800B),
    // too small for 6 individual markers (~6 x 220B = 1320B).
    let p_short = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 1000,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(p_short.truncated && !p_short.eof);
    assert_eq!(p_short.events.len(), 1);
    let m6 = &p_short.events[0];
    assert_eq!(m6["omitted"], true);
    assert_eq!(m6["omitted_events"], 6);
    assert_eq!(m6["omitted_reason"], TRANSCRIPT_OMITTED_REASON);
    // Low 6: collapsed-line marker and `next_seq` carry the last event's `seq`.
    assert_eq!(m6["seq"], 5);
    assert_eq!(p_short.next_seq, 5);
    let got_ids: Vec<&str> = m6["omitted_ids"]
        .as_array()
        .expect("expected omitted_ids array")
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(got_ids, vec!["c6#0", "c6#1", "c6#2", "c6#3", "c6#4", "c6#5"]);

    // Next page hits the 40-event line (> MAX_OMITTED_LINE_IDS = 32): collapses
    // to `omitted_events: 40`, `omitted_first_id`, `omitted_last_id`, with
    // `seq == 39` and resuming from `(next_from, next_seq)` advances cleanly.
    let p_long = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p_short.next_from,
            from_seq: p_short.next_seq,
            max_bytes: 1000,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(p_long.eof && !p_long.truncated);
    assert_eq!(p_long.events.len(), 1);
    let m40 = &p_long.events[0];
    assert_eq!(m40["omitted"], true);
    assert_eq!(m40["omitted_events"], 40);
    // `seq` is monotonic across lines: line 1 had seq 0..=5, line 2 has seq 6..=45.
    assert_eq!(m40["seq"], 45);
    assert_eq!(p_long.next_seq, 45);
    assert!(m40.get("omitted_ids").is_none());
    assert_eq!(m40["omitted_first_id"], "c40#0");
    assert_eq!(m40["omitted_last_id"], "c40#39");
}

/// L6 + L7: A truncated multi-page Claude `until` window still scans past
/// `until` to mark abandoned events on EVERY page of the window while skipping
/// shaping/serializing once `window_overflowed`.
#[test]
fn test_serve_transcript_truncated_multipage_until_window() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-until-mp-");
    let path = temp_path(&dir, "until-mp.jsonl");

    let pad = "M".repeat(350);
    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u0",
            "sessionId": "until-mp",
            "cwd": "/home/user/proj",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": format!("root {pad}")},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a0",
            "parentUuid": "u0",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [{"type": "text", "text": format!("a0 {pad}")}]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "parentUuid": "a0",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": format!("branch1 {pad}")},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u1",
            "promptId": "p1",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [{"type": "text", "text": format!("ans1 {pad}")}]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "a1",
            "promptId": "p2",
            "timestamp": "2026-08-01T12:00:04Z",
            "message": {"role": "user", "content": format!("branch2 {pad}")},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a2",
            "parentUuid": "u2",
            "promptId": "p2",
            "timestamp": "2026-08-01T12:00:05Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [{"type": "text", "text": format!("ans2 {pad}")}]},
        }),
        // Rewind past `until`: abandons u1, a1, u2, a2!
        serde_json::json!({
            "type": "user",
            "uuid": "u3",
            "parentUuid": "a0",
            "promptId": "p3",
            "timestamp": "2026-08-01T12:00:06Z",
            "message": {"role": "user", "content": "rewound"},
        }),
    ];
    let body = lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n") + "\n";
    let starts = line_starts(body.as_bytes());
    write_test_file(&path, &body);
    hook_transcript(&env, &path);

    let until_u3 = starts[6];
    let cap = 1500usize;
    let mut from = -1i64;
    let mut all = Vec::new();
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages < 10, "until pagination did not finish");
        let resp = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from,
                until: until_u3,
                max_bytes: cap,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!resp.eof, "lines remain at/after until so eof must be false");
        let wire_len = serde_json::to_vec(&resp).unwrap().len();
        assert!(wire_len <= cap, "page {pages} exceeded cap: {wire_len} > {cap}");
        assert!(resp.events.iter().all(|e| e["at"].as_i64().unwrap() < until_u3));
        all.extend(resp.events);
        if !resp.truncated {
            assert_eq!(resp.next_from, starts[5]);
            break;
        }
        assert!(resp.next_from > from);
        from = resp.next_from;
    }
    assert!(pages >= 2, "expected truncated multi-page until window, got {pages}");
    assert_eq!(all.len(), 6);
    for id in ["u0#0", "a0#0"] {
        let ev = all.iter().find(|e| e["id"] == id).unwrap();
        assert!(ev.get("abandoned").is_none(), "{id} should not be abandoned");
    }
    for id in ["u1#0", "a1#0", "u2#0", "a2#0"] {
        let ev = all.iter().find(|e| e["id"] == id).unwrap();
        assert_eq!(ev["abandoned"], true, "{id} must be marked abandoned across window pages");
    }
}

/// L1 + L3 + L5: Refuses FIFOs without blocking and refuses symlinks (`O_NOFOLLOW`),
/// uses RPC wording rather than CLI flags (`--from`, `--results`) in errors, and
/// reserves 256 bytes below `MAX_TRANSCRIPT_REPLY` for the `RPCResponse` wrapper.
#[test]
fn test_serve_transcript_refuses_fifo_symlink_rpc_wording_and_wrapper_reserve() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-l135-");

    // 1. FIFO registered as transcript is refused immediately without blocking.
    let fifo_path = temp_path(&dir, "evil.fifo");
    let c_fifo = std::ffi::CString::new(fifo_path.as_str()).unwrap();
    let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");
    hook_transcript(&env, &fifo_path);
    let fifo_err = format!(
        "{:#}",
        serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
        )
        .unwrap_err()
    );
    assert!(fifo_err.contains("not a regular file"), "{fifo_err}");
    assert!(!fifo_err.contains(&fifo_path), "FIFO error leaked path: {fifo_err}");

    // 2. Symlink registered as transcript is refused (`O_NOFOLLOW`).
    let real_path = temp_path(&dir, "real.jsonl");
    let l0 = serde_json::json!({
        "type": "user",
        "uuid": "u0",
        "sessionId": "real",
        "cwd": "/home/user/proj",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "hello"},
    })
    .to_string()
        + "\n";
    write_test_file(&real_path, &l0);
    let link_path = temp_path(&dir, "link.jsonl");
    std::os::unix::fs::symlink(&real_path, &link_path).unwrap();
    hook_transcript(&env, &link_path);
    let link_err = format!(
        "{:#}",
        serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
        )
        .unwrap_err()
    );
    assert!(link_err.contains("not a regular file"), "{link_err}");
    assert!(
        !link_err.contains(&link_path) && !link_err.contains(&real_path),
        "symlink error leaked path: {link_err}"
    );

    // 3. RPC errors never mention CLI flags (`--from`, `--results`).
    hook_transcript(&env, &real_path);
    for req in [
        TranscriptRequest {
            agent: "worker".into(),
            from: 99999,
            ..Default::default()
        },
        TranscriptRequest {
            agent: "worker".into(),
            from: 5,
            ..Default::default()
        },
        TranscriptRequest {
            agent: "worker".into(),
            results: "bogus".into(),
            ..Default::default()
        },
    ] {
        let err = format!(
            "{:#}",
            serve_transcript(&env.ctx, &Context::background(), req).unwrap_err()
        );
        assert!(
            !err.contains("--from") && !err.contains("--results"),
            "RPC error used CLI flag wording: {err}"
        );
    }

    // 4. L5: A huge response with `max_bytes: MAX_TRANSCRIPT_REPLY` (or 0) still
    //    leaves at least 256 bytes for the enclosing `RPCResponse` wrapper.
    let big_path = temp_path(&dir, "big-cap.jsonl");
    let mut big_buf = String::new();
    let chunk = "K".repeat(16 * 1024);
    for i in 0..40 {
        big_buf.push_str(
            &serde_json::json!({
                "type": "user",
                "uuid": format!("u{i}"),
                "sessionId": "big-cap",
                "cwd": "/home/user/proj",
                "timestamp": "2026-08-01T12:00:00Z",
                "message": {"role": "user", "content": chunk},
            })
            .to_string(),
        );
        big_buf.push('\n');
    }
    write_test_file(&big_path, &big_buf);
    hook_transcript(&env, &big_path);
    let resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            max_bytes: MAX_TRANSCRIPT_REPLY,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(resp.truncated && !resp.eof);
    let resp_len = serde_json::to_vec(&resp).unwrap().len();
    assert!(
        resp_len <= MAX_TRANSCRIPT_REPLY - RPC_WRAPPER_RESERVE,
        "reply {resp_len} did not leave {RPC_WRAPPER_RESERVE}B wrapper headroom below {MAX_TRANSCRIPT_REPLY}"
    );
}

/// M-new-3: Provisional reply state is carried per-reader inside `session_token`
/// (no global per-file table), so interleaved concurrent readers never suppress
/// or orphan each other's provisional replies.
#[test]
fn test_serve_transcript_interleaved_readers_provisional_isolation() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-interleave-");
    let path = temp_path(&dir, "interleave-sess.jsonl");

    let l0 = serde_json::json!({
        "type": "user",
        "uuid": "u0",
        "sessionId": "interleave-sess",
        "cwd": "/home/user/proj",
        "promptId": "p0",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "first ".repeat(40)},
    })
    .to_string()
        + "\n";
    let l1 = serde_json::json!({
        "type": "user",
        "uuid": "u1",
        "parentUuid": "u0",
        "promptId": "p1",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {"role": "user", "content": "second prompt"},
    })
    .to_string()
        + "\n";
    write_test_file(&path, &format!("{l0}{l1}"));
    hook_transcript(&env, &path);

    let reply_text = "provisional closing reply";
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: STATE_KEY_RESULT.into(),
            value: reply_text.into(),
            updated_at: Time::now(),
        })
        .unwrap();

    let cache = Mutex::new(Vec::new());

    // Reader A reads to EOF and receives `p1#final` (`op: "add", provisional: true`).
    let (a1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(a1.eof && !a1.truncated);
    assert!(
        a1.events
            .iter()
            .any(|e| e["id"] == "p1#final" && e["op"] == "add"),
        "Reader A must receive provisional p1#final"
    );

    // Reader B reads only page 1 (`u0`, truncated before EOF), so B has NOT
    // seen `p1#final` yet.
    let (b1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: -1,
            max_bytes: 900,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(b1.truncated && !b1.eof);
    assert_eq!(b1.next_from, 0);

    // Reader C also stops after page 1 (`u0`) and won't advance until AFTER
    // the transcript writes the real assistant reply.
    let c_token = b1.session_token.clone();

    // Evict cache so Reader B's page 2 takes the cold path: Reader B MUST still
    // receive `p1#final` (`op: "add", provisional: true`) — Reader A must NOT
    // have suppressed it!
    cache.lock().unwrap().clear();
    let (b2, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: b1.next_from,
            session_token: b1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(b2.eof && !b2.truncated);
    assert!(
        b2.events.iter().any(|e| {
            e["id"] == "p1#final"
                && e["op"] == "add"
                && e.pointer("/say/provisional") == Some(&serde_json::json!(true))
        }),
        "Reader B must receive provisional p1#final independently of Reader A: {:?}",
        b2.events
    );

    // Reader A idle-polling before transcript write receives no duplicate.
    cache.lock().unwrap().clear();
    let (a_idle, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: a1.next_from,
            session_token: a1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(a_idle.events.is_empty(), "Reader A idle poll must not duplicate");

    // Now the transcript writes the closing assistant reply `a_msg`.
    let l2 = serde_json::json!({
        "type": "assistant",
        "uuid": "a_msg",
        "parentUuid": "u1",
        "promptId": "p1",
        "timestamp": "2026-08-01T12:00:05Z",
        "message": {
            "role": "assistant",
            "stop_reason": "end_turn",
            "content": [{"type": "text", "text": reply_text}],
        },
    })
    .to_string()
        + "\n";
    write_test_file(&path, &format!("{l0}{l1}{l2}"));

    // Both Reader A and Reader B confirm `p1#final` as `op: "update"` (on cache miss).
    for (label, from, tok) in [
        ("A", a_idle.next_from, a_idle.session_token.clone()),
        ("B", b2.next_from, b2.session_token.clone()),
    ] {
        cache.lock().unwrap().clear();
        let (fin, _) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from,
                session_token: tok,
                ..Default::default()
            },
            MAX_SERVE_LINE_BYTES,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert_eq!(fin.events.len(), 1, "Reader {label}: {:?}", fin.events);
        assert_eq!(fin.events[0]["id"], "p1#final", "Reader {label}");
        assert_eq!(fin.events[0]["op"], "update", "Reader {label}");
        assert!(fin.events[0].pointer("/say/provisional").is_none());
    }

    // Reader C (which never received `p1#final`) advances after `a_msg` landed
    // and gets a normal `op: "add"` for `a_msg#0` (never an orphaned update!).
    cache.lock().unwrap().clear();
    let (c2, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: 0,
            session_token: c_token,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let c_say = c2
        .events
        .iter()
        .find(|e| e["kind"] == "say")
        .expect("Reader C must see say event");
    assert_eq!(c_say["id"], "a_msg#0");
    assert_eq!(c_say["op"], "add");
}

/// B1 + L-new-3 + L-new-4: `serve_transcript` closes nested JSON strings,
/// data-URI variants (including in `session.title`), key variants, and the
/// `>= 32 KiB` base64 backstop end-to-end, and `fit_first_line` checks cancel.
#[test]
fn test_serve_transcript_b1_end_to_end_and_fit_first_line_cancel() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-b1-");
    let path = temp_path(&dir, "b1-sess.jsonl");

    let nested_b64 = "iVBORw0KGgoEndToEndNestedImg1234";
    let title_b64 = "iVBORw0KGgoEndToEndTitleUri5678";
    let svg_b64 = "PHN2ZyBFbmRUb0VuZFN2Z1BhcmFtOTAxMg==";
    let backstop_b64 = "AbCdEf0123456789+/".repeat(2000); // 36,000 bytes >= 32 KiB
    let nested_json = serde_json::json!({
        "type": "image",
        "source": {"data": nested_b64}
    })
    .to_string();

    let lines = [
        serde_json::json!({
            "type": "custom-title",
            "customTitle": format!("shot data:image/png;Base64,{title_b64} done"),
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u0",
            "sessionId": "b1-sess",
            "cwd": "/home/user/proj",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": format!("svg data:image/svg+xml;charset=utf-8;base64,{svg_b64}")},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a0",
            "parentUuid": "u0",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t1", "name": "Custom", "input": {"payload": nested_json, "raw_blob": backstop_b64}},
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
    let wire = serde_json::to_string(&resp).unwrap();
    for forbidden in [nested_b64, title_b64, svg_b64, backstop_b64.as_str()] {
        assert!(!wire.contains(forbidden), "serve_transcript leaked {forbidden:?}");
    }
    assert!(resp.session.title.contains("[redacted: image, image/png,"), "{}", resp.session.title);
    assert!(wire.contains("[redacted: image, image/svg+xml,"));
    assert!(wire.contains("[redacted: image, base64, 36000 bytes of base64]"));

    // L-new-3: `fit_first_line` aborts promptly on a canceled Context.
    let (cctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let ev = BufferedEvent::from_event(
        Event {
            id: "e1".into(),
            op: transcript::OP_ADD.into(),
            kind: transcript::KIND_SAY.into(),
            say: Some(transcript::SayEvent {
                text: "x".repeat(500),
                ..Default::default()
            }),
            ..Default::default()
        },
        1024,
    )
    .unwrap();
    let Err(err) = fit_first_line(vec![ev], 100, &cctx) else {
        panic!("expected cancellation error from fit_first_line");
    };
    assert!(
        format!("{err:#}").to_lowercase().contains("cancel"),
        "expected cancellation error from fit_first_line, got {err:#}"
    );
}

/// Round 3 bounded RPC shape:
/// - `requests: true` is refused;
/// - `tool.result.structured` is always dropped (even for `results: "whole"` / `"once"` with empty output);
/// - `tool.result.output`, `tool.input` (single large string + many-key fallback),
///   `tool.file.text`, `tool.meta` (huge patch), and `tool.detail` are capped at
///   `MAX_RPC_TOOL_BYTES` (8 KiB) with truncation notes, AFTER secret scrubbing;
/// - prompts, replies, thinking, and small tool summaries stay intact;
/// - local CLI `stream_transcript` on the same file keeps the full un-capped shape.
#[test]
fn test_serve_transcript_bounded_rpc_shape_and_caps() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-bounded-");
    let path = temp_path(&dir, "bounded-sess.jsonl");

    let secret_near_cut = fake_tok(&["gh", "p_"], "BoundarySec0123456789abc");
    let big_output = format!("{} {secret_near_cut} {}", "O".repeat(8170), "Z".repeat(6000));
    let big_write_content = "W".repeat(15_000);
    let big_file_text = "F".repeat(14_000);
    let big_bash_cmd = format!("echo {}", "C".repeat(12_000));
    let mut many_keys = serde_json::Map::new();
    for i in 0..400 {
        many_keys.insert(format!("key_{i:04}"), serde_json::json!("v".repeat(40)));
    }
    let big_patch_lines: Vec<String> = (0..250).map(|i| format!("+added line {i:04} {}", "p".repeat(40))).collect();

    let lines = [
        serde_json::json!({
            "type": "user",
            "uuid": "u0",
            "sessionId": "bounded-sess",
            "cwd": "/home/user/proj",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "run tools"},
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a0",
            "parentUuid": "u0",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "careful thought"},
                {"type": "tool_use", "id": "t_write", "name": "Write", "input": {"file_path": "/home/user/proj/out.txt", "content": big_write_content}},
                {"type": "tool_use", "id": "t_many", "name": "CustomMany", "input": serde_json::Value::Object(many_keys)},
                {"type": "tool_use", "id": "t_bash", "name": "Bash", "input": {"command": big_bash_cmd}},
                {"type": "tool_use", "id": "t_read", "name": "Read", "input": {"file_path": "/home/user/proj/big.rs"}},
                {"type": "tool_use", "id": "t_edit", "name": "Edit", "input": {"file_path": "/home/user/proj/ed.rs", "old_string": "a", "new_string": "b"}},
            ]},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u1",
            "parentUuid": "a0",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_bash", "content": big_output},
            ]},
            "toolUseResult": {"stdout": "structured copy should drop", "interrupted": false},
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u2",
            "parentUuid": "u1",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:03Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_read", "content": ""},
            ]},
            "toolUseResult": {
                "type": "text",
                "file": {
                    "filePath": "/home/user/proj/big.rs",
                    "content": big_file_text,
                    "numLines": 200,
                    "startLine": 1,
                    "totalLines": 200,
                }
            },
        }),
        serde_json::json!({
            "type": "user",
            "uuid": "u3",
            "parentUuid": "u2",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:04Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t_edit", "content": "edited"},
            ]},
            "toolUseResult": {
                "filePath": "/home/user/proj/ed.rs",
                "originalFile": "old\n",
                "structuredPatch": [{
                    "oldStart": 1,
                    "oldLines": 1,
                    "newStart": 1,
                    "newLines": 250,
                    "lines": big_patch_lines,
                }],
            },
        }),
        serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "parentUuid": "u3",
            "promptId": "p0",
            "timestamp": "2026-08-01T12:00:05Z",
            "message": {"role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "text", "text": "all done"},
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
            results: "once".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(resp.eof && resp.scrubbed);

    let wire = serde_json::to_string(&resp).unwrap();
    assert!(!wire.contains(&secret_near_cut), "secret near 8 KiB cut boundary leaked");
    assert!(
        resp.events
            .iter()
            .all(|e| e.pointer("/tool/result/structured").is_none()),
        "tool.result.structured must always be dropped on RPC (even when output is empty)"
    );

    // Prompts, thinking, and final reply stay intact.
    assert!(resp.events.iter().any(|e| e.pointer("/prompt/text").and_then(|v| v.as_str()) == Some("run tools")));
    assert!(resp.events.iter().any(|e| e.pointer("/think/text").and_then(|v| v.as_str()) == Some("careful thought")));
    assert!(resp.events.iter().any(|e| e.pointer("/say/text").and_then(|v| v.as_str()) == Some("all done")));

    // Single large string in `tool.input` preserves structured keys (`file_path`) and caps `content`.
    let w_ev = resp.events.iter().find(|e| e["id"] == "t_write").unwrap();
    let w_input = w_ev.pointer("/tool/input").unwrap();
    assert_eq!(w_input["file_path"], "/home/user/proj/out.txt");
    let w_content = w_input["content"].as_str().unwrap();
    assert!(w_content.contains("[truncated "), "{w_content}");
    assert!(serde_json::to_string(w_input).unwrap().len() <= MAX_RPC_TOOL_BYTES);

    // Many-key `tool.input` falls back to bounded truncation summary `<= 8 KiB`.
    let many_ev = resp.events.iter().find(|e| e["id"] == "t_many").unwrap();
    let many_in = many_ev.pointer("/tool/input").unwrap();
    assert_eq!(many_in["_truncated"], true);
    assert!(serde_json::to_string(many_in).unwrap().len() <= MAX_RPC_TOOL_BYTES);

    // `tool.detail` and `tool.result.output` are capped at `<= 8 KiB` with truncation notes.
    let bash_upd = resp
        .events
        .iter()
        .find(|e| e["id"] == "t_bash" && e["op"] == "update")
        .unwrap();
    let detail = bash_upd.pointer("/tool/detail").and_then(|v| v.as_str()).unwrap();
    assert!(detail.len() <= MAX_RPC_TOOL_BYTES && detail.contains("[truncated "), "{detail}");
    let out = bash_upd
        .pointer("/tool/result/output")
        .and_then(|v| v.as_str())
        .unwrap();
    assert!(out.len() <= MAX_RPC_TOOL_BYTES && out.contains("[truncated "), "{out}");
    assert!(!out.contains(&secret_near_cut), "secret leaked across 8 KiB cut");

    // `tool.file` is preserved for the wall (`start`, `total`) with `text` capped at `<= 8 KiB`.
    let read_upd = resp
        .events
        .iter()
        .find(|e| e["id"] == "t_read" && e["op"] == "update")
        .unwrap();
    let file_obj = read_upd.pointer("/tool/file").expect("expected tool.file");
    assert_eq!(file_obj["start"], 1);
    assert_eq!(file_obj["total"], 200);
    let ftext = file_obj["text"].as_str().unwrap();
    assert!(ftext.len() <= MAX_RPC_TOOL_BYTES && ftext.contains("[truncated "));

    // Huge `tool.meta.patch` is stripped while preserving `added`/`removed` counts `<= 8 KiB`.
    let edit_upd = resp
        .events
        .iter()
        .find(|e| e["id"] == "t_edit" && e["op"] == "update")
        .unwrap();
    let meta_obj = edit_upd.pointer("/tool/meta").expect("expected tool.meta");
    assert_eq!(meta_obj["added"], 250);
    assert_eq!(meta_obj["patch_truncated"], true);
    assert!(meta_obj.get("patch").is_none());
    assert!(serde_json::to_string(meta_obj).unwrap().len() <= MAX_RPC_TOOL_BYTES);

    // Local CLI `stream_transcript` keeps full shapes (structured + uncapped output/input).
    let target = resolve_transcript(&env.ctx, &path).unwrap();
    let mut cli_out = Vec::new();
    stream_transcript(
        &env.ctx,
        &Context::background(),
        &target,
        &mut cli_out,
        &StreamOptions {
            from: -1,
            until: -1,
            ..Default::default()
        },
    )
    .unwrap();
    let cli_str = String::from_utf8(cli_out).unwrap();
    assert!(
        cli_str.contains("structured copy should drop"),
        "local CLI must still preserve tool.result.structured"
    );
    assert!(
        cli_str.contains(&big_write_content),
        "local CLI must still preserve full tool.input"
    );
    assert!(
        cli_str.contains(&big_file_text),
        "local CLI must still preserve full tool.file.text"
    );
}

/// B-v2-2: Forged / malformed / overflow `session_token` values are rejected or
/// stripped, tampered HMAC tags ignore provisional state while keeping
/// `file_gen` switch detection, and caller-supplied seeded state never writes
/// into `TRANSCRIPT_CHECKPOINTS` (preventing cross-reader cache poisoning).
#[test]
fn test_serve_transcript_b_v2_2_forged_token_overflow_poisoning_and_tampered_tag() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-bv22-");
    let path = temp_path(&dir, "bv22-sess.jsonl");

    let l0 = serde_json::json!({
        "type": "user",
        "uuid": "u1",
        "sessionId": "bv22-sess",
        "cwd": "/home/user/proj",
        "promptId": "p1",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "hello"},
    })
    .to_string()
        + "\n";
    let l1 = serde_json::json!({
        "type": "assistant",
        "uuid": "a1",
        "parentUuid": "u1",
        "promptId": "p1",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {
            "role": "assistant",
            "stop_reason": "end_turn",
            "content": [{"type": "text", "text": "real reply"}],
        },
    })
    .to_string()
        + "\n";
    write_test_file(&path, &format!("{l0}{l1}"));
    hook_transcript(&env, &path);

    let cache = Mutex::new(Vec::new());
    let (init, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let gen_prefix = init.session_token.split(';').next().unwrap().to_string();
    assert!(!gen_prefix.is_empty());

    // 1. Overflow, empty-gen, negative pos_at, leading '+', zero stop_ns, n > 10_000,
    //    and missing-tag tokens are all rejected without panicking.
    let bad_tokens = [
        ";p=1:0:ffffffffffffffff:0".to_string(),
        ";p=1:1:0:0:0123456789abcdef".to_string(),
        ";s=1:0123456789abcdef".to_string(),
        format!("{gen_prefix};p=1:1:ffffffffffffffff:0:0123456789abcdef"),
        format!("{gen_prefix};p=1:1:2711:0:0123456789abcdef"), // 10_001 > 10_000
        format!("{gen_prefix};p=ffffffffffffffff:1:0:0:0123456789abcdef"), // negative pos_at
        format!("{gen_prefix};p=+1:1:0:0:0123456789abcdef"), // leading '+'
        format!("{gen_prefix};p=1:0:0:0:0123456789abcdef"),  // stop_ns == 0
        format!("{gen_prefix};s=0:0123456789abcdef"),        // stop_ns == 0
        format!("{gen_prefix};p=1:1:5:0"),                   // missing tag
    ];
    for tok in &bad_tokens {
        let err = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: 0,
                session_token: tok.clone(),
                ..Default::default()
            },
            MAX_SERVE_LINE_BYTES,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("session_token is invalid"),
            "token {tok:?} gave unexpected error: {err:#}"
        );
    }

    // 2. Tampered tag with valid syntax: provisional part is ignored (treated as
    //    fresh read from `from` with no seeded state) — does NOT turn `a1#0` into
    //    an orphaned `p1#final6` update.
    cache.lock().unwrap().clear();
    let forged_tag = format!("{gen_prefix};p=1:1:5:0:deadbeef01234567");
    let (tampered_resp, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: 0,
            session_token: forged_tag,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!tampered_resp.session_changed);
    assert_eq!(tampered_resp.events.len(), 1);
    assert_eq!(tampered_resp.events[0]["id"], "a1#0");
    assert_eq!(tampered_resp.events[0]["op"], "add");

    // A tampered tag whose `file_gen` is stale STILL reports `session_changed: true`.
    let stale_tampered = "dead:beef:0123456789abcdef;p=1:1:0:0:deadbeef01234567".to_string();
    let (stale_resp, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: 0,
            session_token: stale_tampered,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(stale_resp.session_changed && stale_resp.events.is_empty());

    // 3. Defense-in-depth checkpoint poisoning check: even with a legitimately
    //    keyed cursor built from caller-supplied seeded state on a cache miss,
    //    `serve_transcript_inner` must NEVER write that seeded `Finals` into
    //    `checkpoints`, so honest readers cannot inherit polluted `made`/`sent_as`.
    cache.lock().unwrap().clear();
    let signed_poison = format_session_token_with_key(
        &gen_prefix,
        0,
        Some(&ProvisionalCursor {
            pending: Some(PendingProvisional {
                pos_at: 1,
                n: 5,
                text_hash: 0,
            }),
            stop_ns: 1_700_000_000_000_000_000,
        }),
        &CURSOR_MAC_KEY,
    );
    let (seeded_resp, m_seeded) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: 0,
            session_token: signed_poison,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!m_seeded.used_checkpoint);
    assert_eq!(seeded_resp.events[0]["id"], "p1#final6");
    assert!(
        cache.lock().unwrap().is_empty(),
        "checkpoint cache must never store state built from caller-supplied seeded cursor"
    );

    // Honest reader starting fresh is completely unaffected.
    let (honest, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: 0,
            session_token: gen_prefix,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert_eq!(honest.events.len(), 1);
    assert_eq!(honest.events[0]["id"], "a1#0");
    assert_eq!(honest.events[0]["op"], "add");
}

/// B-v2-1 + M-v2-1 end-to-end on `serve_transcript`: a leading `data:image/*`
/// URI followed by a `>= 32 KiB` base64 blob and a fully percent-encoded data
/// URI in a prompt event are both scrubbed on the RPC wire.
#[test]
fn test_serve_transcript_b_v2_1_and_percent_uri_end_to_end() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-bv21-");
    let path = temp_path(&dir, "bv21-sess.jsonl");

    let big_b64 = "AbCdEf0123456789+/".repeat(2000); // 36,000 bytes
    let pct_b64 = "iVBOR%2Fw0KGgoPctRpcTest1234%3D%3D";
    let prose = "some normal prompt prose! ".repeat(200); // >2% non-base64 chars so run loop executes
    let line0 = serde_json::json!({
        "type": "user",
        "uuid": "u0",
        "sessionId": "bv21-sess",
        "cwd": "/home/user/proj",
        "timestamp": "2026-08-01T12:00:00Z",
        "message": {
            "role": "user",
            "content": format!("data:image/png;base64,AAAA; {prose} raw: {big_b64}"),
        },
    })
    .to_string()
        + "\n";
    let line1 = serde_json::json!({
        "type": "user",
        "uuid": "u1",
        "parentUuid": "u0",
        "timestamp": "2026-08-01T12:00:01Z",
        "message": {
            "role": "user",
            "content": format!("pct data%3Aimage%2Fpng%3Bbase64%2C{pct_b64} end"),
        },
    })
    .to_string()
        + "\n";
    write_test_file(&path, &format!("{line0}{line1}"));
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
    let wire = serde_json::to_string(&resp).unwrap();
    assert!(!wire.contains(&big_b64), "B-v2-1: serve_transcript leaked trailing 36 KiB base64");
    assert!(!wire.contains(pct_b64), "M-v2-1: serve_transcript leaked percent-encoded data URI");
    assert!(wire.contains("[redacted: image, base64, 36000 bytes of base64]"), "{wire}");
    assert!(wire.contains("[redacted: image, image/png,"), "{wire}");
}

/// Builds a `TestEnv` with isolated per-harness session directories in `Config`
/// (zero `termd`, zero process-global `HOME` mutation).
fn env_with_session_dirs() -> (TestEnv, tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
    let mut env = plain_env();
    env.ctx.set_termd(Arc::new(
        crate::cli::friction_links::friction_links_test::NoTerm,
    ));
    let root = temp_dir("agent-rpc-sdirs-");
    let claude_dir = root.path().join("claude-projects");
    let agy_dir = root.path().join("agy").join("brain");
    let kimi_dir = root.path().join("kimi-sessions");
    std::fs::create_dir_all(&claude_dir).unwrap();
    std::fs::create_dir_all(&agy_dir).unwrap();
    std::fs::create_dir_all(&kimi_dir).unwrap();
    std::fs::create_dir_all(&env.cfg.log_dir).unwrap();
    env.cfg.claude_projects_dir = Some(claude_dir.to_string_lossy().into_owned());
    env.cfg.agy_brain_dir = Some(agy_dir.to_string_lossy().into_owned());
    env.cfg.kimi_sessions_dir = Some(kimi_dir.to_string_lossy().into_owned());
    env.ctx.replace_cfg(env.cfg.clone());
    (env, root, claude_dir, agy_dir, kimi_dir)
}

/// Appends a transcript entry to `<log_dir>/<name>.transcripts` and updates
/// `STATE_KEY_TRANSCRIPT` (mirrors `AgentService::record_transcript` for any harness).
fn record_agent_transcript(env: &TestEnv, name: &str, backend: &str, path: &str) {
    use std::io::Write;
    let list_path = env.cfg.transcripts_path(name);
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&list_path)
        .unwrap();
    writeln!(f, "{backend}\t{path}").unwrap();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: name.into(),
            key: STATE_KEY_TRANSCRIPT.into(),
            value: path.into(),
            updated_at: Time::now(),
        })
        .unwrap();
}

/// Dynamic fake secret builder (never embeds a literal token string in source).
fn fake_secret_token() -> String {
    let prefix = ["gh", "p_"].concat();
    format!("{prefix}{}", "AbCdEf0123456789".repeat(3))
}

/// t206 §5.1: A >4 MiB transcript opened with `tail: true, max_bytes: 64 KiB`
/// scans backwards in bounded chunks without reading from byte 0, scrubs
/// secrets and caps tool outputs in the tail, returns exact `(first_at,
/// has_earlier, next_from, next_seq)` + `@<origin_hex>`, and warms the
/// checkpoint cache for an immediate forward poll (`bytes_read == 0`).
#[test]
fn test_serve_transcript_tail_large_bounded_scan_scrub_and_warm_checkpoint() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-tail4m-");
    let path = temp_path(&dir, "large-tail.jsonl");

    let mut content = String::with_capacity(4_500_000);
    content.push_str(
        "{\"type\":\"user\",\"uuid\":\"u0\",\"sessionId\":\"large-tail\",\"cwd\":\"/home/user/proj\",\"timestamp\":\"2026-08-01T10:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"opening prompt\"}}\n",
    );
    let pad = "a".repeat(2000);
    for i in 1..=2100usize {
        content.push_str(&format!(
            "{{\"type\":\"assistant\",\"uuid\":\"a{i}\",\"timestamp\":\"2026-08-01T10:00:01Z\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"msg {i} {pad}\"}}]}}}}\n"
        ));
    }
    let secret = fake_secret_token();
    let big_out = "Z".repeat(20_000);
    let tool_call_line = serde_json::json!({
        "type": "assistant",
        "uuid": "a-tail-call",
        "timestamp": "2026-08-01T10:05:00Z",
        "message": {
            "role": "assistant",
            "content": [{"type": "tool_use", "id": "toolu_tail", "name": "Bash", "input": {"command": format!("echo {secret}")}}]
        }
    })
    .to_string()
        + "\n";
    let tool_res_line = serde_json::json!({
        "type": "user",
        "uuid": "u-tail-res",
        "timestamp": "2026-08-01T10:05:01Z",
        "message": {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": "toolu_tail", "content": format!("{secret} {big_out}")}]
        },
        "toolUseResult": {"stdout": big_out, "stderr": ""}
    })
    .to_string()
        + "\n";
    let last_say_at = (content.len() + tool_call_line.len() + tool_res_line.len()) as i64;
    let last_say_line = serde_json::json!({
        "type": "assistant",
        "uuid": "a-last",
        "timestamp": "2026-08-01T10:05:02Z",
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": format!("final tail reply with {secret}")}]
        }
    })
    .to_string()
        + "\n";
    content.push_str(&tool_call_line);
    content.push_str(&tool_res_line);
    content.push_str(&last_say_line);
    assert!(content.len() > 4 * 1024 * 1024, "size={}", content.len());
    write_test_file(&path, &content);
    hook_transcript(&env, &path);

    let cache: Mutex<Vec<TranscriptCheckpoint>> = Mutex::new(Vec::new());
    let (resp, m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 64 << 10,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();

    assert!(
        m.bytes_read < 512 * 1024,
        "tail scan must stay bounded without reading byte 0; read {} bytes of {}",
        m.bytes_read,
        content.len()
    );
    assert!(resp.eof, "tail open with until=-1 must set eof=true");
    assert!(resp.has_earlier, "4 MiB file tail must set has_earlier=true");
    assert!(resp.first_at > 0, "first_at={}", resp.first_at);
    assert!(resp.scrubbed);
    assert_eq!(resp.next_from, last_say_at);
    assert_eq!(resp.next_seq, resp.events.last().unwrap()["seq"].as_i64().unwrap());
    assert!(
        resp.session_token.contains('@'),
        "mid-file tail token must carry @<origin_hex>: {}",
        resp.session_token
    );
    let wire = serde_json::to_string(&resp).unwrap();
    assert!(wire.len() <= 64 << 10, "wire len {} > 64 KiB", wire.len());
    assert!(!wire.contains(&secret), "secret leaked in tail reply!");
    assert!(
        !wire.contains(&big_out),
        "oversized tool output was not capped at 8 KiB"
    );
    assert!(
        !wire.contains("\"structured\""),
        "tool.result.structured must be dropped on RPC path"
    );
    assert!(wire.contains("final tail reply with [redacted: token]"), "{wire}");

    // Immediate warm forward poll from `resp.next_from` reuses the tail checkpoint
    // keyed on `origin_at` with zero bytes read!
    let (poll_resp, poll_m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: resp.next_from,
            max_bytes: 64 << 10,
            session_token: resp.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(poll_m.used_checkpoint, "expected warm tail checkpoint hit");
    assert_eq!(poll_m.bytes_read, 0, "checkpoint hit must read 0 bytes");
    assert!(poll_resp.events.is_empty());
    assert!(poll_resp.eof);
    assert!(!poll_resp.session_changed);
}

/// t206 §5.2: Backward paging (`until = first_at`) walks to `first_at == 0,
/// has_earlier == false` with zero gaps or duplicates across Claude (including
/// multi-event lines, UUID-less lines, and `talk: true`), agy, and Kimi (zero
/// ID collisions via `B{at}#0`/`{id}@B{at}`), handles `until == 0`, oversized
/// tail markers, front-pop exact-envelope refit, and `session_changed` when the
/// file switches or shrinks past `until`.
#[test]
fn test_serve_transcript_backward_paging_all_harnesses_markers_and_session_changed() {
    let env = plain_env();
    add_store_agent(&env, "w-claude", "claude");
    add_store_agent(&env, "w-agy", "agy");
    add_store_agent(&env, "w-kimi", "kimi");
    let dir = temp_dir("agent-rpc-tx-back-");

    // 1. Claude: mix of prompt, multi-event assistant lines, and UUID-less lines.
    let claude_path = temp_path(&dir, "claude-back.jsonl");
    let mut claude_buf = String::new();
    for i in 0..18usize {
        // UUID-less user prompt on even turns; multi-block assistant on every turn.
        let user_line = if i % 2 == 0 {
            serde_json::json!({
                "type": "user",
                "sessionId": "claude-back",
                "cwd": "/home/user/proj",
                "timestamp": format!("2026-08-01T10:{i:02}:00Z"),
                "message": {"role": "user", "content": format!("prompt-{i} {}", "p".repeat(300))}
            })
        } else {
            serde_json::json!({
                "type": "user",
                "uuid": format!("u-{i}"),
                "sessionId": "claude-back",
                "cwd": "/home/user/proj",
                "timestamp": format!("2026-08-01T10:{i:02}:00Z"),
                "message": {"role": "user", "content": format!("prompt-{i} {}", "p".repeat(300))}
            })
        };
        claude_buf.push_str(&user_line.to_string());
        claude_buf.push('\n');
        let asst_line = serde_json::json!({
            "type": "assistant",
            "uuid": format!("a-{i}"),
            "timestamp": format!("2026-08-01T10:{i:02}:01Z"),
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": format!("think-{i} {}", "t".repeat(250))},
                    {"type": "text", "text": format!("say-{i} {}", "s".repeat(300))}
                ]
            }
        });
        claude_buf.push_str(&asst_line.to_string());
        claude_buf.push('\n');
    }
    write_test_file(&claude_path, &claude_buf);
    record_agent_transcript(&env, "w-claude", "claude", &claude_path);

    // Walk backward with tight page budget (both full and `talk: true`).
    for talk in [false, true] {
        let full = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "w-claude".into(),
                talk,
                ..Default::default()
            },
        )
        .unwrap();
        let mut pages: Vec<Vec<serde_json::Value>> = Vec::new();
        let mut until = TRANSCRIPT_OFFSET_NONE;
        let mut tok = String::new();
        let mut seen_ids: HashSet<String> = HashSet::new();
        loop {
            let p = serve_transcript(
                &env.ctx,
                &Context::background(),
                TranscriptRequest {
                    agent: "w-claude".into(),
                    tail: true,
                    until,
                    max_bytes: 3200,
                    talk,
                    session_token: tok.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(!p.session_changed);
            let wire = serde_json::to_vec(&p).unwrap();
            assert!(wire.len() <= 3200, "page exceeded max_bytes: {}", wire.len());
            if until < 0 {
                assert!(p.eof);
            } else {
                assert!(!p.eof);
            }
            for ev in &p.events {
                let id = ev["id"].as_str().unwrap().to_string();
                assert!(
                    seen_ids.insert(id.clone()),
                    "duplicate event id across backward pages (talk={talk}): {id}"
                );
            }
            pages.push(p.events);
            tok = p.session_token;
            if !p.has_earlier {
                assert_eq!(p.first_at, 0);
                break;
            }
            assert!(p.first_at > 0);
            if until >= 0 {
                assert!(p.first_at < until, "backward paging stalled: {} >= {until}", p.first_at);
            }
            until = p.first_at;
        }
        assert!(pages.len() >= 3, "expected multiple backward pages, got {}", pages.len());
        pages.reverse();
        let stitched: Vec<serde_json::Value> = pages.into_iter().flatten().collect();
        let full_keys: Vec<(i64, String, String)> = full
            .events
            .iter()
            .map(|e| {
                (
                    e["at"].as_i64().unwrap(),
                    e["kind"].as_str().unwrap().to_string(),
                    e["prompt"]["text"]
                        .as_str()
                        .or_else(|| e["say"]["text"].as_str())
                        .or_else(|| e["think"]["text"].as_str())
                        .unwrap_or("")
                        .to_string(),
                )
            })
            .collect();
        let stitched_keys: Vec<(i64, String, String)> = stitched
            .iter()
            .map(|e| {
                (
                    e["at"].as_i64().unwrap(),
                    e["kind"].as_str().unwrap().to_string(),
                    e["prompt"]["text"]
                        .as_str()
                        .or_else(|| e["say"]["text"].as_str())
                        .or_else(|| e["think"]["text"].as_str())
                        .unwrap_or("")
                        .to_string(),
                )
            })
            .collect();
        assert_eq!(
            stitched_keys, full_keys,
            "stitched backward pages must match byte-0 forward read (talk={talk})"
        );

        // `until == 0` returns an empty page cleanly.
        let zero = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "w-claude".into(),
                tail: true,
                until: 0,
                talk,
                session_token: tok.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(zero.events.is_empty());
        assert_eq!(zero.first_at, 0);
        assert!(!zero.has_earlier);
        assert!(!zero.eof);
    }

    // 2. Agy backward paging.
    let agy_path = temp_path(&dir, "agy-back.jsonl");
    let mut agy_buf = String::new();
    for i in 0..14usize {
        let l = serde_json::json!({
            "step_index": i,
            "type": if i % 2 == 0 { "USER_INPUT" } else { "PLANNER_RESPONSE" },
            "content": format!("agy-step-{i} {}", "q".repeat(350)),
            "response": format!("agy-resp-{i} {}", "r".repeat(350)),
        });
        agy_buf.push_str(&l.to_string());
        agy_buf.push('\n');
    }
    write_test_file(&agy_path, &agy_buf);
    record_agent_transcript(&env, "w-agy", "agy", &agy_path);
    let agy_full = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "w-agy".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut agy_pages = Vec::new();
    let mut until = TRANSCRIPT_OFFSET_NONE;
    loop {
        let p = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "w-agy".into(),
                tail: true,
                until,
                max_bytes: 2600,
                ..Default::default()
            },
        )
        .unwrap();
        agy_pages.push(p.events);
        if !p.has_earlier {
            assert_eq!(p.first_at, 0);
            break;
        }
        until = p.first_at;
    }
    agy_pages.reverse();
    let agy_stitched: Vec<i64> = agy_pages
        .into_iter()
        .flatten()
        .map(|e| e["at"].as_i64().unwrap())
        .collect();
    let agy_want: Vec<i64> = agy_full
        .events
        .iter()
        .map(|e| e["at"].as_i64().unwrap())
        .collect();
    assert_eq!(agy_stitched, agy_want, "agy backward paging mismatch");

    // 3. Kimi backward paging: verifies zero ID collisions across backward pages
    //    (mid-file Kimi records use `B{at}#0` / `{id}@B{at}` instead of `L0#0`).
    let kimi_path = temp_path(&dir, "kimi-back.jsonl");
    let mut kimi_buf = String::new();
    for i in 0..14usize {
        let l = serde_json::json!({
            "type": "turn.prompt",
            "time": 1_700_000_000_000.0 + (i as f64) * 1000.0,
            "input": format!("kimi-turn-{i} {}", "k".repeat(350))
        });
        kimi_buf.push_str(&l.to_string());
        kimi_buf.push('\n');
    }
    write_test_file(&kimi_path, &kimi_buf);
    record_agent_transcript(&env, "w-kimi", "kimi", &kimi_path);
    let mut kimi_ids = HashSet::new();
    let mut kimi_ats = Vec::new();
    let mut until = TRANSCRIPT_OFFSET_NONE;
    let mut kimi_pages = 0usize;
    loop {
        let p = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "w-kimi".into(),
                tail: true,
                until,
                max_bytes: 2400,
                ..Default::default()
            },
        )
        .unwrap();
        kimi_pages += 1;
        for ev in &p.events {
            let id = ev["id"].as_str().unwrap().to_string();
            assert!(
                kimi_ids.insert(id.clone()),
                "Kimi backward paging collided on event id {id:?}"
            );
            kimi_ats.push(ev["at"].as_i64().unwrap());
        }
        if !p.has_earlier {
            assert_eq!(p.first_at, 0);
            break;
        }
        until = p.first_at;
    }
    assert!(kimi_pages >= 3);
    assert_eq!(kimi_ats.len(), 14);

    // 4. Oversized raw line at the tail emits a `line-at-{at}` marker and
    //    backward paging steps cleanly past it. Make `l0` ~1200 B so with
    //    `max_bytes: 1200`, `l1`'s marker is returned alone (`first_at == l1_at`)
    //    and the next backward page retrieves `l0`.
    let ov_path = temp_path(&dir, "oversized-tail.jsonl");
    let l0 = format!(
        "{{\"type\":\"user\",\"uuid\":\"u0\",\"timestamp\":\"2026-08-01T10:00:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"normal earlier {}\"}}}}\n",
        "e".repeat(900)
    );
    let l1_at = l0.len() as i64;
    let l1 = format!(
        "{{\"type\":\"assistant\",\"uuid\":\"huge\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"{}\"}}]}}}}\n",
        "X".repeat(8000)
    );
    write_test_file(&ov_path, &format!("{l0}{l1}"));
    record_agent_transcript(&env, "w-claude", "claude", &ov_path);
    let tail_ov = serve_transcript_with_line_cap(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "w-claude".into(),
            tail: true,
            max_bytes: 1200,
            ..Default::default()
        },
        1500, // > l0.len(), < l1.len()
    )
    .unwrap();
    assert_eq!(tail_ov.events.len(), 1);
    assert_eq!(tail_ov.events[0]["omitted"], true);
    assert_eq!(tail_ov.events[0]["kind"], "omitted");
    assert_eq!(tail_ov.events[0]["at"], l1_at);
    assert_eq!(tail_ov.first_at, l1_at);
    assert!(tail_ov.has_earlier);

    // Next backward page before the oversized line gets l0 cleanly.
    let prev_ov = serve_transcript_with_line_cap(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "w-claude".into(),
            tail: true,
            until: tail_ov.first_at,
            max_bytes: 2048,
            session_token: tail_ov.session_token.clone(),
            ..Default::default()
        },
        1500,
    )
    .unwrap();
    assert_eq!(prev_ov.events.len(), 1);
    assert!(
        prev_ov.events[0]["prompt"]["text"]
            .as_str()
            .unwrap()
            .starts_with("normal earlier ")
    );
    assert_eq!(prev_ov.first_at, 0);
    assert!(!prev_ov.has_earlier);

    // 5. `session_changed` when file shrinks past `until` or switches mid-paging.
    let stale_tok = tail_ov.session_token.clone();
    write_test_file(&ov_path, &l0); // file shrank: old `l1_at` is now == end, ask `until = l1_at + 100`
    let shrank = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "w-claude".into(),
            tail: true,
            until: l1_at + 100,
            session_token: stale_tok.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(shrank.session_changed, "shrinking past until must return session_changed");
    assert!(shrank.events.is_empty());

    let switched_path = temp_path(&dir, "switched.jsonl");
    write_test_file(&switched_path, &l0);
    record_agent_transcript(&env, "w-claude", "claude", &switched_path);
    let switched = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "w-claude".into(),
            tail: true,
            until: l1_at,
            session_token: stale_tok,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(switched.session_changed, "file switch during backward paging must return session_changed");
}

/// t206 §5.3: Exact mid-line `(from, from_seq)` resume with `@<origin_hex>`
/// restarts at `origin_at` without reading byte 0, and continues working even
/// when the provisional HMAC tag is invalidated (simulating a bus restart).
#[test]
fn test_serve_transcript_midline_from_seq_and_origin_survives_hmac_rotation() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-midseq-");
    let path = temp_path(&dir, "midseq.jsonl");

    let mut content = String::new();
    let pad = "m".repeat(1500);
    for i in 0..220usize {
        content.push_str(&format!(
            "{{\"type\":\"assistant\",\"uuid\":\"pre-{i}\",\"timestamp\":\"2026-08-01T10:00:00Z\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"pre-{i} {pad}\"}}]}}}}\n"
        ));
    }
    let multi_at = content.len() as i64;
    let multi_line = serde_json::json!({
        "type": "assistant",
        "uuid": "multi-u",
        "timestamp": "2026-08-01T10:01:00Z",
        "message": {
            "role": "assistant",
            "content": [
                {"type": "thinking", "thinking": "step 0"},
                {"type": "text", "text": "step 1"},
                {"type": "tool_use", "id": "toolu_m", "name": "Bash", "input": {"command": "echo step 2"}}
            ]
        }
    })
    .to_string()
        + "\n";
    let after_line = serde_json::json!({
        "type": "assistant",
        "uuid": "after-u",
        "timestamp": "2026-08-01T10:01:05Z",
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "after multi"}]
        }
    })
    .to_string()
        + "\n";
    content.push_str(&multi_line);
    content.push_str(&after_line);
    write_test_file(&path, &content);
    hook_transcript(&env, &path);

    let cache: Mutex<Vec<TranscriptCheckpoint>> = Mutex::new(Vec::new());
    let (tail_resp, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 32 << 10,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let parsed = parse_session_token_full(&tail_resp.session_token).unwrap();
    assert!(parsed.origin_at > 0 && parsed.origin_at <= multi_at);

    // Find the first event (seq 0) of `multi_line`.
    let multi_evs: Vec<&serde_json::Value> = tail_resp
        .events
        .iter()
        .filter(|e| e["at"].as_i64() == Some(multi_at))
        .collect();
    assert_eq!(multi_evs.len(), 3, "expected 3 events from multi_line");
    let seq0 = multi_evs[0]["seq"].as_i64().unwrap();
    let seq1 = multi_evs[1]["seq"].as_i64().unwrap();
    let seq2 = multi_evs[2]["seq"].as_i64().unwrap();

    // Resume mid-line from `(multi_at, seq0)` with `@<origin_hex>` PLUS a
    // wrong-key HMAC provisional suffix (simulating bus restart key rotation).
    let wrong_key = [0x5Au8; 32];
    let rotated_tok = format_session_token_with_key(
        parsed.file_gen,
        parsed.origin_at,
        Some(&ProvisionalCursor {
            pending: None,
            stop_ns: 1_700_000_000_000_000_000,
        }),
        &wrong_key,
    );
    let reparsed = parse_session_token_full(&rotated_tok).unwrap();
    assert_eq!(reparsed.file_gen, parsed.file_gen);
    assert_eq!(reparsed.origin_at, parsed.origin_at, "@origin must survive HMAC rotation");
    assert!(reparsed.prov.is_none(), "wrong-key provisional cursor must be dropped");

    let (resumed, rm) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: multi_at,
            from_seq: seq0,
            session_token: rotated_tok,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(
        rm.bytes_read < 128 * 1024,
        "mid-line resume must start at origin_at, not byte 0; read {} of {}",
        rm.bytes_read,
        content.len()
    );
    assert_eq!(resumed.events.len(), 3, "expected seq1, seq2, and after-u");
    assert_eq!(resumed.events[0]["seq"].as_i64(), Some(seq1));
    assert_eq!(resumed.events[1]["seq"].as_i64(), Some(seq2));
    assert_eq!(resumed.events[2]["say"]["text"], "after multi");

    // Forged `origin_at > from` is rejected cleanly.
    let bad_tok = format_session_token_at(parsed.file_gen, multi_at + 100, None);
    let err = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: multi_at,
            from_seq: seq0,
            session_token: bad_tok,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("origin is past from"), "{err:#}");
}

/// t206 §5.4: Session-id addressing over `OP_TRANSCRIPT` covers:
/// - agent current session (by `session_id` alone and with matching `agent`),
/// - ownership mismatch refusal (`agent` + another session's `session_id`),
/// - earlier session of an agent (`<agent>.transcripts` / `continued_in`),
/// - Claude subagent, agy subagent, Kimi session,
/// - unregistered terminal session (`resp.agent == ""`),
///
/// all scrubbed and strictly path-free.
#[test]
fn test_serve_transcript_session_id_addressing_agents_history_subagents_and_unregistered() {
    let (env, _root, claude_dir, agy_dir, kimi_dir) = env_with_session_dirs();
    let secret = fake_secret_token();

    // 1. Registered agent "worker" with an earlier session (`sess-old`, continued_in `sess-cur`)
    //    and a current session (`sess-cur`) plus a Claude subagent (`agent-sub1`).
    let proj_dir = claude_dir.join("-home-user-shop");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let old_path = proj_dir.join("sess-old.jsonl");
    let cur_path = proj_dir.join("sess-cur.jsonl");
    write_test_file(
        old_path.to_str().unwrap(),
        &format!(
            "{{\"type\":\"user\",\"uuid\":\"o1\",\"sessionId\":\"sess-old\",\"cwd\":\"/home/user/shop\",\"timestamp\":\"2026-08-01T10:00:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"earlier prompt {secret}\"}}}}\n"
        ),
    );
    write_test_file(
        cur_path.to_str().unwrap(),
        &format!(
            "{{\"type\":\"user\",\"uuid\":\"c1\",\"sessionId\":\"sess-cur\",\"cwd\":\"/home/user/shop\",\"timestamp\":\"2026-08-01T10:10:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"current prompt\"}}}}\n\
             {{\"type\":\"assistant\",\"uuid\":\"c2\",\"timestamp\":\"2026-08-01T10:10:01Z\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"current reply {secret}\"}}]}}}}\n"
        ),
    );
    env.store()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "agent-worker".into(),
            backend: "claude".into(),
            cwd: "/home/user/shop".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    record_agent_transcript(&env, "worker", "claude", old_path.to_str().unwrap());
    record_agent_transcript(&env, "worker", "claude", cur_path.to_str().unwrap());

    // Claude subagent under `sess-cur`: `<proj>/sess-cur/subagents/agent-sub1.jsonl` + `.meta.json`.
    let sub_dir = proj_dir.join("sess-cur").join("subagents");
    std::fs::create_dir_all(&sub_dir).unwrap();
    let sub_path = sub_dir.join("agent-sub1.jsonl");
    write_test_file(
        sub_path.to_str().unwrap(),
        &format!(
            "{{\"type\":\"user\",\"uuid\":\"s1\",\"sessionId\":\"sess-cur\",\"cwd\":\"/home/user/shop\",\"timestamp\":\"2026-08-01T10:11:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"subagent task {secret}\"}}}}\n"
        ),
    );
    write_test_file(
        sub_dir.join("agent-sub1.meta.json").to_str().unwrap(),
        r#"{"agentType":"Explore","description":"Inspect code","toolUseId":"toolu_sub1","finished":true}"#,
    );

    // 2. Unregistered Claude terminal session (`sess-term`, no store agent).
    let term_path = proj_dir.join("sess-term.jsonl");
    write_test_file(
        term_path.to_str().unwrap(),
        &format!(
            "{{\"type\":\"user\",\"uuid\":\"t1\",\"sessionId\":\"sess-term\",\"cwd\":\"/home/user/shop\",\"timestamp\":\"2026-08-01T10:15:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"standalone terminal {secret}\"}}}}\n"
        ),
    );

    // 3. Agy parent + subagent under `agy_dir`.
    let agy_parent_sub = agy_dir
        .join("agy-parent")
        .join(".system_generated")
        .join("subagents");
    let agy_sub_logs = agy_dir
        .join("agy-sub1")
        .join(".system_generated")
        .join("logs");
    std::fs::create_dir_all(&agy_parent_sub).unwrap();
    std::fs::create_dir_all(&agy_sub_logs).unwrap();
    write_test_file(
        agy_parent_sub.join("agy-sub1.json").to_str().unwrap(),
        r#"{"conversationId":"agy-sub1","subagentDescriptor":{"typeName":"x","role":"Researcher"},"state":"SUBAGENT_STATE_ALIVE","workspaceUris":["file:///home/user/shop"]}"#,
    );
    write_test_file(
        agy_sub_logs.join("transcript_full.jsonl").to_str().unwrap(),
        &format!(
            "{{\"step_index\":0,\"type\":\"USER_INPUT\",\"content\":\"agy subagent prompt {secret}\"}}\n"
        ),
    );

    // 4. Kimi indexed session + Kimi subagent under `kimi_dir`.
    let kimi_wire_dir = kimi_dir
        .join("ws1")
        .join("session_kimi-sess-1")
        .join("agents")
        .join("main");
    let kimi_sub_dir = kimi_dir
        .join("ws1")
        .join("session_kimi-sess-1")
        .join("agents")
        .join("scout");
    std::fs::create_dir_all(&kimi_wire_dir).unwrap();
    std::fs::create_dir_all(&kimi_sub_dir).unwrap();
    write_test_file(
        kimi_wire_dir.join("wire.jsonl").to_str().unwrap(),
        &format!(
            "{{\"type\":\"turn.prompt\",\"time\":1700000000000.0,\"input\":\"kimi prompt {secret}\"}}\n"
        ),
    );
    write_test_file(
        kimi_sub_dir.join("wire.jsonl").to_str().unwrap(),
        &format!(
            "{{\"type\":\"turn.prompt\",\"time\":1700000001000.0,\"input\":\"kimi subagent {secret}\"}}\n"
        ),
    );

    let root_str = _root.path().to_string_lossy().into_owned();
    let assert_clean_wire = |resp: &TranscriptResponse| {
        let wire = serde_json::to_string(resp).unwrap();
        assert!(resp.scrubbed);
        assert!(!wire.contains(&secret), "secret leaked: {wire}");
        assert!(!wire.contains(&root_str), "host path leaked: {wire}");
        assert!(!wire.contains("/home/user/shop"), "cwd leaked in session: {wire}");
    };

    // (a) Agent current session by `session_id` alone.
    let cur = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "sess-cur".into(),
            tail: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&cur);
    assert_eq!(cur.agent, "worker");
    assert_eq!(cur.session.session_id, "sess-cur");
    assert_eq!(cur.events.len(), 2);

    // (b) Agent + matching `session_id` (both current and earlier history).
    let old_owned = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            session_id: "sess-old".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&old_owned);
    assert_eq!(old_owned.agent, "worker");
    assert_eq!(old_owned.session.session_id, "sess-old");
    assert_eq!(old_owned.events[0]["prompt"]["text"], "earlier prompt [redacted: token]");

    // (c) Agent + non-owned `session_id` is refused (path-free).
    let mismatch = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            session_id: "sess-term".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    let mm_msg = format!("{mismatch:#}");
    assert!(mm_msg.contains("does not belong to agent"), "{mm_msg}");
    assert!(!mm_msg.contains(&root_str), "{mm_msg}");

    // (d) Claude subagent session by id (`agent-sub1`) and with owning `agent: "worker"`.
    let csub = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            session_id: "agent-sub1".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&csub);
    assert_eq!(csub.session.session_id, "agent-sub1");
    assert_eq!(csub.session.status, "ended");
    assert_eq!(csub.session.end_reason, "finished");
    let ps = csub.session.parent_session.as_ref().expect("parent_session");
    assert_eq!(ps.session_id, "sess-cur");
    assert_eq!(ps.tool_id, "toolu_sub1");

    // (e) Unregistered terminal session (`agent == ""`).
    let term = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "sess-term".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&term);
    assert!(term.agent.is_empty(), "unregistered session must have empty agent");
    assert_eq!(term.session.session_id, "sess-term");
    assert_eq!(term.events[0]["prompt"]["text"], "standalone terminal [redacted: token]");

    // (f) Agy subagent session.
    let asub = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "agy-sub1".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&asub);
    assert_eq!(asub.session.harness, "agy");
    assert_eq!(asub.session.session_id, "agy-sub1");
    assert_eq!(
        asub.session.parent_session.as_ref().map(|p| p.session_id.as_str()),
        Some("agy-parent")
    );
    assert_eq!(asub.events[0]["prompt"]["text"], "agy subagent prompt [redacted: token]");

    // (g) Kimi indexed session + Kimi subagent (`kimi:<id>:<agent>`).
    let ks = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "kimi:kimi-sess-1".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&ks);
    assert_eq!(ks.session.harness, "kimi");
    assert_eq!(ks.session.session_id, "kimi-sess-1");
    assert_eq!(ks.events[0]["prompt"]["text"], "kimi prompt [redacted: token]");

    let ksub = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "kimi:kimi-sess-1:scout".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_clean_wire(&ksub);
    assert_eq!(ksub.session.harness, "kimi");
    assert_eq!(
        ksub.session.parent_session.as_ref().map(|p| p.session_id.as_str()),
        Some("kimi-sess-1")
    );
    assert_eq!(ksub.events[0]["prompt"]["text"], "kimi subagent [redacted: token]");
}

/// t206 §5.5: Security and refusal matrix for `session_id` and `tail` on
/// `OP_TRANSCRIPT`: rejects bad syntax, prefix-only IDs (never leaking real
/// IDs), raw paths, unindexed IDs, multi-harness collisions (resolved by
/// `<harness>:<id>`), trailing symlinks (`O_NOFOLLOW`), intermediate symlink
/// directory escapes outside `session_dirs`, FIFOs (`O_NONBLOCK`), unparseable
/// files, `tail + from`, and `requests: true` — all with strictly path-free errors.
#[test]
fn test_serve_transcript_session_id_security_refusals_and_path_free_errors() {
    use std::os::unix::fs::symlink;

    let (env, root, claude_dir, agy_dir, _kimi_dir) = env_with_session_dirs();
    let root_str = root.path().to_string_lossy().into_owned();
    let proj_dir = claude_dir.join("-home-user-sec");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // Real indexed session whose prefix we'll probe.
    let real_id = "abcdef12-3456-7890-abcd-ef1234567890";
    write_test_file(
        proj_dir.join(format!("{real_id}.jsonl")).to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"abcdef12-3456-7890-abcd-ef1234567890\",\"message\":{\"role\":\"user\",\"content\":\"ok\"}}\n",
    );

    // Multi-harness collision: same ID `shared-id-99` in Claude AND agy.
    write_test_file(
        proj_dir.join("shared-id-99.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"c1\",\"sessionId\":\"shared-id-99\",\"message\":{\"role\":\"user\",\"content\":\"from claude\"}}\n",
    );
    let agy_shared_logs = agy_dir
        .join("shared-id-99")
        .join(".system_generated")
        .join("logs");
    std::fs::create_dir_all(&agy_shared_logs).unwrap();
    write_test_file(
        agy_shared_logs.join("transcript_full.jsonl").to_str().unwrap(),
        "{\"step_index\":0,\"type\":\"USER_INPUT\",\"content\":\"from agy\"}\n",
    );

    // Outside directory holding sensitive target for symlink escape tests.
    let outside = temp_dir("agent-rpc-outside-");
    let outside_str = outside.path().to_string_lossy().into_owned();
    let outside_secret = outside.path().join("escape.jsonl");
    write_test_file(
        outside_secret.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"e1\",\"message\":{\"role\":\"user\",\"content\":\"OUTSIDE_SECRET_DATA\"}}\n",
    );

    // (1) Trailing symlink inside session_dir.
    symlink(&outside_secret, proj_dir.join("sym-trail.jsonl")).unwrap();

    // (2) Intermediate symlink directory escape: `<proj>/<parent>/subagents -> outside`.
    let esc_parent_dir = proj_dir.join(real_id);
    std::fs::create_dir_all(&esc_parent_dir).unwrap();
    let outside_sub = outside.path().join("sub");
    std::fs::create_dir_all(&outside_sub).unwrap();
    write_test_file(
        outside_sub.join("agent-esc1.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"e2\",\"message\":{\"role\":\"user\",\"content\":\"ESCAPED_SUBAGENT_SECRET\"}}\n",
    );
    symlink(&outside_sub, esc_parent_dir.join("subagents")).unwrap();

    // (3) FIFO inside session_dir.
    let fifo_path = proj_dir.join("fifo-sess.jsonl");
    let c_fifo = std::ffi::CString::new(fifo_path.to_str().unwrap()).unwrap();
    // SAFETY: valid NUL-terminated path and mode for mkfifo.
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);

    // (4) Unparseable non-JSON file inside session_dir.
    write_test_file(
        proj_dir.join("bad-json.jsonl").to_str().unwrap(),
        "not json line 1\nnot json line 2\n",
    );

    let assert_refused = |req: TranscriptRequest, expect_substr: &str| {
        let err = serve_transcript(&env.ctx, &Context::background(), req).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(expect_substr),
            "expected {expect_substr:?} in error, got: {msg}"
        );
        assert!(!msg.contains(&root_str), "leaked root path: {msg}");
        assert!(!msg.contains(&outside_str), "leaked outside path: {msg}");
        assert!(!msg.contains("OUTSIDE_SECRET_DATA"), "{msg}");
        assert!(!msg.contains("ESCAPED_SUBAGENT_SECRET"), "{msg}");
    };

    // Empty agent + empty session_id.
    assert_refused(TranscriptRequest::default(), "must name an agent or session_id");

    // Syntax refusals.
    for bad in [
        "../etc/passwd",
        "/etc/passwd",
        "a/b",
        "sess.jsonl",
        "sess.JSONL",
        &"x".repeat(97),
        "bad\nid",
        "claude:",
    ] {
        assert_refused(
            TranscriptRequest {
                session_id: bad.into(),
                ..Default::default()
            },
            "invalid session_id",
        );
    }

    // Prefix-only refusal must NOT leak real_id!
    let pref_err = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "abcdef12".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    let pref_msg = format!("{pref_err:#}");
    assert!(pref_msg.contains("no session named"), "{pref_msg}");
    assert!(
        !pref_msg.contains(real_id),
        "prefix refusal must not leak full indexed session id: {pref_msg}"
    );

    // Unindexed ID refusal.
    assert_refused(
        TranscriptRequest {
            session_id: "does-not-exist-999".into(),
            ..Default::default()
        },
        "no session named",
    );

    // Multi-harness collision refused bare, resolved cleanly when qualified.
    assert_refused(
        TranscriptRequest {
            session_id: "shared-id-99".into(),
            ..Default::default()
        },
        "matches multiple harnesses",
    );
    let cl_resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "claude:shared-id-99".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(cl_resp.session.harness, "claude");
    assert_eq!(cl_resp.events[0]["prompt"]["text"], "from claude");

    let ag_resp = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "agy:shared-id-99".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(ag_resp.session.harness, "agy");
    assert_eq!(ag_resp.events[0]["prompt"]["text"], "from agy");

    // Trailing symlink refused (`O_NOFOLLOW` or containment).
    let sym_err = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "sym-trail".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    let sym_msg = format!("{sym_err:#}");
    assert!(
        sym_msg.contains("not a regular file") || sym_msg.contains("no session named"),
        "expected symlink refusal, got: {sym_msg}"
    );
    assert!(!sym_msg.contains(&root_str) && !sym_msg.contains(&outside_str), "{sym_msg}");

    // Intermediate symlink escape refused (`outside configured session directories` or not indexed).
    let esc_err = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "agent-esc1".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    let esc_msg = format!("{esc_err:#}");
    assert!(
        esc_msg.contains("outside configured session directories")
            || esc_msg.contains("no session named"),
        "expected symlink dir escape refusal, got: {esc_msg}"
    );
    assert!(!esc_msg.contains(&root_str) && !esc_msg.contains(&outside_str), "{esc_msg}");

    // FIFO refused immediately without blocking.
    let fifo_err = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            session_id: "fifo-sess".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    let fifo_msg = format!("{fifo_err:#}");
    assert!(
        fifo_msg.contains("not a regular file") || fifo_msg.contains("no session named"),
        "expected FIFO refusal, got: {fifo_msg}"
    );
    assert!(!fifo_msg.contains(&root_str), "{fifo_msg}");

    // Unparseable file with `tail: true` refused cleanly.
    assert_refused(
        TranscriptRequest {
            session_id: "bad-json".into(),
            tail: true,
            ..Default::default()
        },
        "not parseable",
    );

    // `tail: true` + `from: 0` refused; `requests: true` refused.
    assert_refused(
        TranscriptRequest {
            session_id: real_id.into(),
            tail: true,
            from: 0,
            ..Default::default()
        },
        "cannot set both tail and from",
    );
    assert_refused(
        TranscriptRequest {
            session_id: real_id.into(),
            tail: true,
            requests: true,
            ..Default::default()
        },
        "does not serve request blobs",
    );

    // Direct defense-in-depth verification of `verify_session_path_containment`:
    // even if a directory walker ever surfaces an entry behind an intermediate
    // symlink directory, trailing symlink, or FIFO, containment rejects it
    // deterministically with a path-free error.
    let dirs = session_dirs(&env.ctx);
    let own_dir = env.ctx.data_dir();
    let esc_file = esc_parent_dir.join("subagents").join("agent-esc1.jsonl");
    match verify_session_path_containment(
        esc_file.to_str().unwrap(),
        &dirs,
        &own_dir,
        &[],
        "session \"esc\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("outside configured session directories"), "{m}");
            assert!(!m.contains(&root_str) && !m.contains(&outside_str), "{m}");
        }
        other => panic!("expected Refused containment error for symlink dir escape, got {other:?}"),
    }
    match verify_session_path_containment(
        proj_dir.join("sym-trail.jsonl").to_str().unwrap(),
        &dirs,
        &own_dir,
        &[],
        "session \"sym\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("not a regular file"), "{m}");
            assert!(!m.contains(&root_str) && !m.contains(&outside_str), "{m}");
        }
        other => panic!("expected Refused for trailing symlink, got {other:?}"),
    }
    match verify_session_path_containment(
        fifo_path.to_str().unwrap(),
        &dirs,
        &own_dir,
        &[],
        "session \"fifo\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("not a regular file"), "{m}");
            assert!(!m.contains(&root_str), "{m}");
        }
        other => panic!("expected Refused for FIFO, got {other:?}"),
    }
}

/// Linked-peer session access + L1 + L2 + L6:
/// - Both local callers and linked remote peers may read any exact indexed
///   session by `session_id` (including unowned terminal sessions, store-owned
///   sessions, history, and descendant subagents), scrubbed on the serving host.
/// - Remote ownership mismatches (`agent` + another/unowned `session_id`) return
///   the same generic `not_found` remotely as unknown IDs (L1).
/// - Internal errors return a fixed generic message to remote callers (L2).
/// - Within-harness duplicate `session_id`s are refused as ambiguous (L6).
/// - Backward pages echo the caller's tail `@origin` in `session_token` (L6).
/// - Kimi mid-file `call_id`s stay unique across backward pages (L6).
#[test]
fn test_serve_transcript_remote_session_access_l1_l2_and_l6() {
    let (env, _root, claude_dir, _agy_dir, kimi_dir) = env_with_session_dirs();
    let proj_a = claude_dir.join("-home-user-proj-a");
    let proj_b = claude_dir.join("-home-user-proj-b");
    std::fs::create_dir_all(&proj_a).unwrap();
    std::fs::create_dir_all(&proj_b).unwrap();
    add_store_agent(&env, "worker", "claude");
    add_store_agent(&env, "other", "claude");

    let host = env.ctx.cfg().host.clone();
    let local_bg = Context::background();
    let local_caller = Context::background().with_caller(agent_bus::Caller::verified(host.clone()));
    let remote_caller = Context::background().with_caller(agent_bus::Caller::verified("leaf"));

    let secret = fake_tok(&["gh", "p_"], "P1RemoteSecret0123456789abcdef0123");

    // 1. Owned earlier session + current session + descendant subagent for `worker`.
    let prev_path = proj_a.join("owned-prev.jsonl");
    write_test_file(
        &prev_path.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "p0", "sessionId": "owned-prev",
            "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T11:00:00Z",
            "message": {"role": "user", "content": format!("earlier work {secret}")}
        })
        .to_string()
            + "\n"),
    );
    let cur_path = proj_a.join("owned-cur.jsonl");
    write_test_file(
        &cur_path.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "c0", "sessionId": "owned-cur",
            "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T12:00:00Z",
            "message": {"role": "user", "content": "current work"}
        })
        .to_string()
            + "\n"),
    );
    let sub_dir = proj_a.join("owned-cur").join("subagents");
    std::fs::create_dir_all(&sub_dir).unwrap();
    let sub_path = sub_dir.join("agent-sub1.jsonl");
    write_test_file(
        &sub_path.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "s0", "sessionId": "owned-cur", "agentId": "sub1",
            "isSidechain": true, "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T12:00:02Z",
            "message": {"role": "user", "content": format!("subagent secret {secret}")}
        })
        .to_string()
            + "\n"),
    );
    // Register owned-prev then owned-cur in worker's transcript history.
    hook_transcript(&env, &prev_path.to_string_lossy());
    hook_transcript(&env, &cur_path.to_string_lossy());

    // 2. Owned session for `other`.
    let other_path = proj_a.join("other-owned.jsonl");
    write_test_file(
        &other_path.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "o0", "sessionId": "other-owned",
            "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T12:00:05Z",
            "message": {"role": "user", "content": "other agent task"}
        })
        .to_string()
            + "\n"),
    );
    let hook_other = |p: &std::path::Path| {
        let payload = serde_json::json!({
            "hook_event_name": "UserPromptSubmit",
            "transcript_path": p.to_string_lossy(),
        });
        env.service()
            .report_hook("other", "", "", payload.to_string().as_bytes())
            .unwrap();
    };
    hook_other(&other_path);

    // 3. Unowned terminal session (NOT registered in any store; e.g. direct lead startup).
    let personal_path = proj_a.join("personal-sess.jsonl");
    write_test_file(
        &personal_path.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "u0", "sessionId": "personal-sess",
            "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T12:00:10Z",
            "message": {"role": "user", "content": format!("direct terminal session {secret}")}
        })
        .to_string()
            + "\n"),
    );

    // 4. Within-harness duplicate (`same-harness-dup` in two Claude project dirs).
    for (dir, text) in [(&proj_a, "dup in A"), (&proj_b, "dup in B")] {
        write_test_file(
            &dir.join("same-harness-dup.jsonl").to_string_lossy(),
            &(serde_json::json!({
                "type": "user", "uuid": "d0", "sessionId": "same-harness-dup",
                "cwd": "/home/user/proj", "timestamp": "2026-08-01T12:00:15Z",
                "message": {"role": "user", "content": text}
            })
            .to_string()
                + "\n"),
        );
    }

    // 5. Owned + unowned collision (`mixed-dup`): owned in proj_a (by `other`), unowned in proj_b.
    let mixed_owned = proj_a.join("mixed-dup.jsonl");
    write_test_file(
        &mixed_owned.to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "m0", "sessionId": "mixed-dup",
            "cwd": "/home/user/proj-a", "timestamp": "2026-08-01T12:00:20Z",
            "message": {"role": "user", "content": "owned mixed"}
        })
        .to_string()
            + "\n"),
    );
    write_test_file(
        &proj_b.join("mixed-dup.jsonl").to_string_lossy(),
        &(serde_json::json!({
            "type": "user", "uuid": "m1", "sessionId": "mixed-dup",
            "cwd": "/home/user/proj-b", "timestamp": "2026-08-01T12:00:21Z",
            "message": {"role": "user", "content": "personal mixed"}
        })
        .to_string()
            + "\n"),
    );
    hook_other(&mixed_owned);

    // L1: unknown ID remotely returns uniform generic `not_found`.
    let unknown_err = format!(
        "{:#}",
        serve_transcript(
            &env.ctx,
            &remote_caller,
            TranscriptRequest {
                session_id: "unknown-xyz".into(),
                ..Default::default()
            },
        )
        .unwrap_err()
    );
    assert_eq!(
        unknown_err,
        format!("no session named \"unknown-xyz\" on host {host}")
    );

    // Linked peers AND local callers may read unowned indexed sessions by id,
    // scrubbed on the serving host with path-free metadata.
    for caller_ctx in [&local_bg, &local_caller, &remote_caller] {
        let resp = serve_transcript(
            &env.ctx,
            caller_ctx,
            TranscriptRequest {
                session_id: "personal-sess".into(),
                ..Default::default()
            },
        )
        .unwrap();
        let wire = serde_json::to_string(&resp).unwrap();
        assert!(!wire.contains(&secret), "secret leaked: {wire}");
        assert_eq!(
            resp.events[0]["prompt"]["text"],
            "direct terminal session [redacted: token]"
        );
    }

    // Remote reads of owned current session, owned earlier history session, AND
    // owned descendant subagent all SUCCEED and scrub on the serving host.
    for (sid, want_text) in [
        ("owned-cur", "current work"),
        ("owned-prev", "earlier work [redacted: token]"),
        ("agent-sub1", "subagent secret [redacted: token]"),
    ] {
        let r = serve_transcript(
            &env.ctx,
            &remote_caller,
            TranscriptRequest {
                session_id: sid.into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("remote read of owned {sid} must succeed: {e:#}"));
        let wire = serde_json::to_string(&r).unwrap();
        assert!(!wire.contains(&secret), "secret leaked in {sid}: {wire}");
        assert_eq!(r.events[0]["prompt"]["text"], want_text, "{sid}");
    }

    // L1: remote ownership mismatch (`worker` asking for `other-owned` or unowned
    // `personal-sess`) returns the exact same generic `not_found` (does NOT leak
    // `"does not belong"` remotely); local keeps detail.
    for mismatch_sid in ["other-owned", "personal-sess"] {
        let remote_mismatch = format!(
            "{:#}",
            serve_transcript(
                &env.ctx,
                &remote_caller,
                TranscriptRequest {
                    agent: "worker".into(),
                    session_id: mismatch_sid.into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
        );
        assert_eq!(
            remote_mismatch,
            format!("no session named \"{mismatch_sid}\" on host {host}")
        );
        let local_mismatch = format!(
            "{:#}",
            serve_transcript(
                &env.ctx,
                &local_caller,
                TranscriptRequest {
                    agent: "worker".into(),
                    session_id: mismatch_sid.into(),
                    ..Default::default()
                },
            )
            .unwrap_err()
        );
        assert!(
            local_mismatch.contains("does not belong"),
            "{local_mismatch}"
        );
    }

    // L6: within-harness duplicates (`mixed-dup`, `same-harness-dup`, and qualified
    // `claude:same-harness-dup`) are refused as ambiguous for both local and remote callers.
    for caller_ctx in [&local_caller, &remote_caller] {
        for sid in ["mixed-dup", "same-harness-dup", "claude:same-harness-dup"] {
            let err = format!(
                "{:#}",
                serve_transcript(
                    &env.ctx,
                    caller_ctx,
                    TranscriptRequest {
                        session_id: sid.into(),
                        ..Default::default()
                    },
                )
                .unwrap_err()
            );
            assert!(
                err.contains("matches multiple sessions"),
                "{sid} must be refused as ambiguous: {err}"
            );
        }
    }

    // L2: internal errors are sanitized to a fixed string for remote callers only.
    let leaked_path_err = anyhow::anyhow!("sqlite failed at /var/lib/secret/rmuxai.db: disk full");
    let remote_internal = format!(
        "{:#}",
        SessionResolveError::Internal(leaked_path_err).into_anyhow_for(true, "session \"x\"")
    );
    assert_eq!(remote_internal, "internal error serving transcript");
    assert_eq!(
        sanitize_remote_internal(true, "session \"x\"", "os error 13 on /etc/shadow"),
        "internal error serving transcript"
    );
    assert_eq!(
        sanitize_remote_internal(false, "session \"x\"", "local path-free detail"),
        "local path-free detail"
    );

    // L6: backward page (`until >= 0`) echoes the caller's tail `@origin` in `session_token`
    // so any page's token is safe to hand directly to a live follow / forward poll.
    let mut multi_lines = Vec::new();
    for i in 0..90 {
        multi_lines.push(
            serde_json::json!({
                "type": "user",
                "uuid": format!("u{i}"),
                "sessionId": "owned-cur",
                "cwd": "/home/user/proj-a",
                "timestamp": format!("2026-08-01T12:{:02}:{:02}Z", i / 60, i % 60),
                "message": {"role": "user", "content": format!("msg {i:02} {}", "x".repeat(900))}
            })
            .to_string(),
        );
    }
    write_test_file(&cur_path.to_string_lossy(), &(multi_lines.join("\n") + "\n"));
    let tail_page = serve_transcript(
        &env.ctx,
        &remote_caller,
        TranscriptRequest {
            session_id: "owned-cur".into(),
            tail: true,
            max_bytes: 2048,
            ..Default::default()
        },
    )
    .unwrap();
    let tail_origin = parse_session_token_full(&tail_page.session_token)
        .unwrap()
        .origin_at;
    assert!(tail_origin > 0, "tail page must start mid-file");
    let prev_page = serve_transcript(
        &env.ctx,
        &remote_caller,
        TranscriptRequest {
            session_id: "owned-cur".into(),
            tail: true,
            until: tail_page.first_at,
            session_token: tail_page.session_token.clone(),
            max_bytes: 2048,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(prev_page.first_at < tail_page.first_at);
    let prev_origin = parse_session_token_full(&prev_page.session_token)
        .unwrap()
        .origin_at;
    assert_eq!(
        prev_origin, tail_origin,
        "backward page must echo caller's tail @origin so any page's token is safe to follow with"
    );
    // Verify forward poll using `prev_page.session_token` succeeds with zero byte-0 re-read.
    let cache = Mutex::new(Vec::new());
    let (fwd, fwd_m) = serve_transcript_inner(
        &env.ctx,
        &remote_caller,
        TranscriptRequest {
            session_id: "owned-cur".into(),
            from: tail_page.next_from,
            session_token: prev_page.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!fwd.session_changed && fwd.eof);
    assert!(
        fwd_m.bytes_read < tail_page.session.size as u64,
        "forward poll using backward page's echoed token must not re-read from byte 0"
    );

    // L6: Kimi repeated `call_id` across backward pages never collides (even when
    // backward pages start mid-file with `origin_at > 0`).
    let kimi_sess_dir = kimi_dir
        .join("ws1")
        .join("session_kimi-repeat-cid")
        .join("agents")
        .join("main");
    std::fs::create_dir_all(&kimi_sess_dir).unwrap();
    let kimi_wire = kimi_sess_dir.join("wire.jsonl");
    let mut k_lines = Vec::new();
    for i in 0..70 {
        k_lines.push(
            serde_json::json!({
                "type": "turn.prompt",
                "time": 1700000000000.0 + (i as f64) * 1000.0,
                "input": format!("pad-{i:02} {}", "p".repeat(1000)),
            })
            .to_string(),
        );
        if matches!(i, 5 | 35 | 68) {
            k_lines.push(
                serde_json::json!({
                    "type": "context.append_loop_event",
                    "time": 1700000000500.0 + (i as f64) * 1000.0,
                    "event": {
                        "type": "tool.call",
                        "toolCallId": "c1",
                        "name": "Shell",
                        "args": {"command": format!("echo {i}")},
                    }
                })
                .to_string(),
            );
        }
    }
    write_test_file(&kimi_wire.to_string_lossy(), &(k_lines.join("\n") + "\n"));
    let mut k_tool_ids: Vec<String> = Vec::new();
    let mut until = TRANSCRIPT_OFFSET_NONE;
    let mut tok = String::new();
    for _ in 0..64 {
        let kp = serve_transcript(
            &env.ctx,
            &local_caller,
            TranscriptRequest {
                session_id: "kimi:kimi-repeat-cid".into(),
                tail: true,
                until,
                session_token: tok.clone(),
                max_bytes: 8192,
                ..Default::default()
            },
        )
        .unwrap();
        if tok.is_empty() {
            tok = kp.session_token.clone();
        }
        for ev in &kp.events {
            if ev["kind"] == "tool" {
                k_tool_ids.push(ev["id"].as_str().unwrap().to_string());
            }
        }
        if !kp.has_earlier {
            break;
        }
        until = kp.first_at;
    }
    assert_eq!(k_tool_ids.len(), 3, "expected all 3 Kimi tool calls: {k_tool_ids:?}");
    let unique_k: HashSet<&String> = k_tool_ids.iter().collect();
    assert_eq!(
        unique_k.len(),
        3,
        "Kimi repeated call_ids across backward pages must never collide: {k_tool_ids:?}"
    );
}

/// M1 + M2:
/// - Missing transcript files whose nearest existing parent is a symlink outside
///   `session_dirs` (existing or dangling) are refused on `NotFound` (M1).
/// - Unowned sessions with missing files never get `unwritten = true` (`can_wait`
///   requires an owner in this host's store) (M1).
/// - `open_regular_transcript_checked` enforces canonical containment + `O_NOFOLLOW`
///   + `fstat (dev, ino)` verification (M1).
/// - Only paths in THIS host's own store (`a.store == own_dir`) skip `session_dirs`
///   containment; another binary's store listing an outside file is refused (M2).
#[test]
fn test_serve_transcript_m1_m2_containment_missing_parent_other_store_and_fstat() {
    use std::os::unix::fs::symlink;

    let (env, root, claude_dir, _agy_dir, _kimi_dir) = env_with_session_dirs();
    let root_str = root.path().to_string_lossy().into_owned();
    let proj_dir = claude_dir.join("-home-user-proj");
    let outside_dir = temp_dir("agent-rpc-tx-m1m2-out-");
    let outside_str = outside_dir.path().to_string_lossy().into_owned();
    let other_store_dir = temp_dir("agent-rpc-tx-m1m2-otherstore-");
    let other_store_str = other_store_dir.path().to_string_lossy().into_owned();
    std::fs::create_dir_all(&proj_dir).unwrap();
    let dirs = session_dirs(&env.ctx);
    let roots = canonical_session_roots(&dirs);
    let own_dir = env.ctx.data_dir();

    // M1: Missing file under a symlinked parent dir pointing outside `session_dirs`.
    let sym_proj = claude_dir.join("-home-user-sym-proj");
    symlink(outside_dir.path(), &sym_proj).unwrap();
    let missing_under_sym = sym_proj.join("nested").join("future.jsonl");
    match verify_session_path_containment(
        missing_under_sym.to_str().unwrap(),
        &dirs,
        &own_dir,
        &[],
        "session \"future\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("outside configured session directories"), "{m}");
            assert!(!m.contains(&root_str) && !m.contains(&outside_str), "{m}");
        }
        other => panic!("expected Refused for missing file under escaped parent symlink, got {other:?}"),
    }

    // M1: Missing file under a dangling parent symlink.
    let dangling_proj = claude_dir.join("-home-user-dangling");
    symlink(outside_dir.path().join("does-not-exist"), &dangling_proj).unwrap();
    let missing_under_dangling = dangling_proj.join("future.jsonl");
    match verify_session_path_containment(
        missing_under_dangling.to_str().unwrap(),
        &dirs,
        &own_dir,
        &[],
        "session \"dangling\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("outside configured session directories"), "{m}");
        }
        other => panic!("expected Refused for dangling parent symlink, got {other:?}"),
    }

    // M1: `open_regular_transcript_checked` enforces roots, symlink refusal, and fstat check.
    let inside_file = proj_dir.join("inside-ok.jsonl");
    write_test_file(&inside_file.to_string_lossy(), "{}\n");
    let outside_file = outside_dir.path().join("secret-out.jsonl");
    write_test_file(&outside_file.to_string_lossy(), "{}\n");
    let sym_inside = proj_dir.join("sym-file.jsonl");
    symlink(&inside_file, &sym_inside).unwrap();

    assert!(
        open_regular_transcript_checked("session \"ok\"", inside_file.to_str().unwrap(), Some(&roots))
            .is_ok()
    );
    let err_out = format!(
        "{:#}",
        open_regular_transcript_checked("session \"out\"", outside_file.to_str().unwrap(), Some(&roots))
            .unwrap_err()
    );
    assert!(err_out.contains("outside configured session directories"), "{err_out}");
    let err_sym = format!(
        "{:#}",
        open_regular_transcript_checked("session \"sym\"", sym_inside.to_str().unwrap(), Some(&roots))
            .unwrap_err()
    );
    assert!(err_sym.contains("not a regular file"), "{err_sym}");
    let err_parent_sym = format!(
        "{:#}",
        open_regular_transcript_checked(
            "session \"psym\"",
            sym_proj.join("secret-out.jsonl").to_str().unwrap(),
            Some(&roots),
        )
        .unwrap_err()
    );
    assert!(
        err_parent_sym.contains("outside configured session directories"),
        "{err_parent_sym}"
    );

    // M2: Another binary's store listing an outside file MUST NOT skip containment;
    // only THIS host's own store (`a.store == own_dir`) may skip containment.
    let own_outside_file = outside_dir.path().join("own-store-tx.jsonl");
    write_test_file(&own_outside_file.to_string_lossy(), "{}\n");
    let agents = vec![
        DiscoveryAgent {
            name: "foreign-agent".into(),
            store: other_store_str.clone(),
            transcript: outside_file.to_string_lossy().into_owned(),
            ..Default::default()
        },
        DiscoveryAgent {
            name: "own-agent".into(),
            store: own_dir.clone(),
            transcript: own_outside_file.to_string_lossy().into_owned(),
            ..Default::default()
        },
    ];
    match verify_session_path_containment(
        outside_file.to_str().unwrap(),
        &dirs,
        &own_dir,
        &agents,
        "session \"foreign\"",
    ) {
        Err(SessionResolveError::Refused(m)) => {
            assert!(m.contains("outside configured session directories"), "{m}");
            assert!(!m.contains(&outside_str) && !m.contains(&other_store_str), "{m}");
        }
        other => panic!("other store MUST NOT skip session_dirs containment, got {other:?}"),
    }
    match verify_session_path_containment(
        own_outside_file.to_str().unwrap(),
        &dirs,
        &own_dir,
        &agents,
        "session \"own\"",
    ) {
        Ok((false, None)) => {}
        other => panic!("own store transcript should pass containment, got {other:?}"),
    }
}

/// M3:
/// - Backward and forward newline searches in `tail: true` are bounded at
///   `max_line_bytes + TAIL_SCAN_CHUNK`; a huge line with NO newline emits a
///   compact `omitted` marker and terminates cleanly with bounded `bytes_read`.
/// - Streaming `TailPageDeque` produces the exact newest whole-line suffix
///   fitting `max_bytes` and backward scrolling covers every event with zero
///   gaps or duplicates.
#[test]
fn test_serve_transcript_m3_bounded_tail_scan_huge_no_newline_and_streaming_deque() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-tx-m3-");

    // 1. Huge single line with ZERO newlines (240 KiB > 64 KiB cap + 64 KiB chunk).
    let huge_path = temp_path(&dir, "huge-no-nl.jsonl");
    let huge_cap = 64 << 10;
    let huge_len = 240 << 10;
    let huge_body = format!("{{\"type\":\"user\",\"blob\":\"{}\"}}", "x".repeat(huge_len - 30));
    assert!(!huge_body.contains('\n'));
    write_test_file(&huge_path, &huge_body);
    hook_transcript(&env, &huge_path);

    let cache = Mutex::new(Vec::new());
    let (p1, m1) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 8 << 10,
            ..Default::default()
        },
        huge_cap,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let max_expected_read = (huge_cap + 2 * TAIL_SCAN_CHUNK) as u64;
    assert!(
        m1.bytes_read <= max_expected_read,
        "huge no-newline tail scan read {} bytes (must be <= {max_expected_read})",
        m1.bytes_read
    );
    assert_eq!(p1.events.len(), 1, "expected 1 omitted marker: {:?}", p1.events);
    assert_eq!(p1.events[0]["omitted"], true);
    assert_eq!(p1.events[0]["kind"], "omitted");
    assert!(p1.first_at > 0 && p1.has_earlier, "expected first_at > 0: {p1:?}");
    assert_eq!(p1.next_from, p1.first_at);
    assert_eq!(p1.size, huge_body.len() as i64);

    // Backward scrolling terminates cleanly at byte 0 (`has_earlier == false`).
    let mut until = p1.first_at;
    let mut pages = 1;
    while until > 0 {
        let (prev, m_prev) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                tail: true,
                until,
                session_token: p1.session_token.clone(),
                max_bytes: 8 << 10,
                ..Default::default()
            },
            huge_cap,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert!(
            m_prev.bytes_read <= max_expected_read,
            "backward scan read {} bytes (cap {max_expected_read})",
            m_prev.bytes_read
        );
        assert!(
            prev.first_at >= 0 && prev.first_at < until,
            "backward scroll must strictly decrease first_at: prev={} until={until}",
            prev.first_at
        );
        assert!(!prev.events.is_empty());
        assert_eq!(prev.events[0]["omitted"], true);
        until = prev.first_at;
        pages += 1;
        assert!(pages <= 4, "backward scroll did not terminate");
        if until == 0 {
            assert!(!prev.has_earlier);
        }
    }

    // 2. Huge 1 MiB no-newline line followed by a normal trailing line at EOF.
    //    Tail read and every backward scroll page stay strictly bounded in `O(nl_scan_cap)`
    //    and terminate cleanly at byte 0 with zero infinite loops.
    let mixed_path = temp_path(&dir, "huge-then-normal.jsonl");
    let big_no_nl = format!("{{\"type\":\"user\",\"blob\":\"{}\"}}", "y".repeat((1 << 20) - 30));
    let normal_line = serde_json::json!({
        "type": "user", "uuid": "u_last", "sessionId": "m3-mixed",
        "cwd": "/home/user/proj", "timestamp": "2026-08-01T12:00:00Z",
        "message": {"role": "user", "content": "final good line"}
    })
    .to_string();
    let mixed_body = format!("{big_no_nl}\n{normal_line}\n");
    write_test_file(&mixed_path, &mixed_body);
    hook_transcript(&env, &mixed_path);

    let bounded_mixed_cap = (4 * (huge_cap + TAIL_SCAN_CHUNK)) as u64;
    let (t_last, m_last) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 4096,
            ..Default::default()
        },
        huge_cap,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(
        m_last.bytes_read <= bounded_mixed_cap && m_last.bytes_read < big_no_nl.len() as u64,
        "tail read after 1 MiB line must stay bounded (read {} vs cap {bounded_mixed_cap})",
        m_last.bytes_read
    );
    assert_eq!(t_last.events.len(), 2, "expected omitted tail marker + final line: {:?}", t_last.events);
    assert_eq!(t_last.events[0]["omitted"], true);
    assert_eq!(t_last.events[1]["prompt"]["text"], "final good line");
    assert!(t_last.first_at > 0 && t_last.first_at < (big_no_nl.len() + 1) as i64);
    assert!(t_last.has_earlier);
    // Scrolling backward through the 1 MiB line stays bounded per page and reaches BOF.
    let mut cur_until = t_last.first_at;
    let mut steps = 0;
    while cur_until > 0 {
        let (bp, bm) = serve_transcript_inner(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                tail: true,
                until: cur_until,
                session_token: t_last.session_token.clone(),
                max_bytes: 4096,
                ..Default::default()
            },
            huge_cap,
            &cache,
            MAX_CHECKPOINT_CACHE_BYTES,
        )
        .unwrap();
        assert!(
            bm.bytes_read <= bounded_mixed_cap,
            "backward scroll step {steps} read {} bytes (cap {bounded_mixed_cap})",
            bm.bytes_read
        );
        assert!(bp.first_at >= 0 && bp.first_at < cur_until);
        assert!(bp.events.iter().all(|e| e["omitted"] == true));
        cur_until = bp.first_at;
        steps += 1;
        assert!(steps <= 12, "backward scroll through 1 MiB line did not terminate");
    }

    // 3. Streaming `TailPageDeque` exact suffix & lossless backward scroll over 40 lines.
    let deque_path = temp_path(&dir, "deque-parity.jsonl");
    let mut lines = Vec::new();
    for i in 0..40 {
        lines.push(
            serde_json::json!({
                "type": "user", "uuid": format!("dq-{i:02}"), "sessionId": "m3-deque",
                "cwd": "/home/user/proj", "timestamp": format!("2026-08-01T12:00:{:02}Z", i % 60),
                "message": {"role": "user", "content": format!("line-{i:02} {}", "q".repeat(700))}
            })
            .to_string(),
        );
    }
    write_test_file(&deque_path, &(lines.join("\n") + "\n"));
    hook_transcript(&env, &deque_path);

    let mut pages_back: Vec<Vec<String>> = Vec::new();
    let mut u = TRANSCRIPT_OFFSET_NONE;
    let mut tok = String::new();
    for _ in 0..32 {
        let resp = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                tail: true,
                until: u,
                session_token: tok.clone(),
                max_bytes: 4096,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(serde_json::to_vec(&resp).unwrap().len() <= 4096);
        if tok.is_empty() {
            tok = resp.session_token.clone();
        }
        let ids: Vec<String> = resp
            .events
            .iter()
            .map(|e| e["id"].as_str().unwrap().to_string())
            .collect();
        pages_back.push(ids);
        if !resp.has_earlier {
            assert_eq!(resp.first_at, 0);
            break;
        }
        assert!(resp.first_at > 0);
        u = resp.first_at;
    }
    pages_back.reverse();
    let collected: Vec<String> = pages_back.into_iter().flatten().collect();
    let expected: Vec<String> = (0..40).map(|i| format!("dq-{i:02}#0")).collect();
    assert_eq!(collected, expected, "streaming deque backward scroll must be lossless");
}

/// M2: Tool call / tool result split across a mid-file backward-page seam emits
/// the orphan result on the newer page as `op: "update"` under the exact stable
/// tool id that the older page's `op: "add"` carries, for both Claude and Kimi
/// (and scrubs the orphan result on the serving host).
#[test]
fn test_serve_transcript_m2_seam_orphan_tool_results_claude_and_kimi() {
    let (env, _root, claude_dir, _agy_dir, kimi_dir) = env_with_session_dirs();
    let local_caller = Context::background();
    let secret = fake_secret_token();

    // 1. Claude: place ~90 KiB of padding before a tool_use so the tail window
    //    starts mid-file, then size `max_bytes` so `tool_use` falls on the older
    //    page and `tool_result` falls at the start of the tail page.
    let proj_dir = claude_dir.join("-home-user-seam");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let claude_path = proj_dir.join("claude-seam.jsonl");
    let mut clines: Vec<String> = Vec::new();
    for i in 0..95 {
        clines.push(
            serde_json::json!({
                "type": "user",
                "uuid": format!("pad-{i:03}"),
                "sessionId": "claude-seam",
                "cwd": "/home/user/seam",
                "timestamp": format!("2026-08-01T10:{:02}:{:02}Z", i / 60, i % 60),
                "message": {"role": "user", "content": format!("pad {i} {}", "x".repeat(900))}
            })
            .to_string(),
        );
    }
    // Seam tool_use (compact so neither call nor result becomes an omitted marker),
    // followed by tool_result + two 550-byte trailing prompts that fill a 2200-byte
    // tail page without room for `a-seam-call` (forcing the page seam right between
    // `tool_use` and `tool_result`).
    clines.push(
        serde_json::json!({
            "type": "assistant",
            "uuid": "a-seam-call",
            "timestamp": "2026-08-01T10:20:00Z",
            "message": {
                "role": "assistant",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_rpc_seam_1",
                    "name": "Bash",
                    "input": {"command": "echo seam"}
                }],
                "stop_reason": "tool_use"
            }
        })
        .to_string(),
    );
    // Seam tool_result + trailing prompts placed inside the tail page.
    clines.push(
        serde_json::json!({
            "type": "user",
            "uuid": "u-seam-res",
            "timestamp": "2026-08-01T10:20:01Z",
            "message": {
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_rpc_seam_1",
                    "content": format!("seam result {secret}")
                }]
            }
        })
        .to_string(),
    );
    clines.push(
        serde_json::json!({
            "type": "user",
            "uuid": "u-after-seam-1",
            "timestamp": "2026-08-01T10:20:02Z",
            "message": {"role": "user", "content": format!("after seam 1 {}", "z".repeat(450))}
        })
        .to_string(),
    );
    clines.push(
        serde_json::json!({
            "type": "user",
            "uuid": "u-after-seam-2",
            "timestamp": "2026-08-01T10:20:03Z",
            "message": {"role": "user", "content": format!("after seam 2 {}", "y".repeat(450))}
        })
        .to_string(),
    );
    write_test_file(&claude_path.to_string_lossy(), &(clines.join("\n") + "\n"));

    let c_tail = serve_transcript(
        &env.ctx,
        &local_caller,
        TranscriptRequest {
            session_id: "claude-seam".into(),
            tail: true,
            max_bytes: 2200,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(c_tail.has_earlier && c_tail.first_at > 0);
    // Walk backward until we see the tool_result update AND the earlier tool_use add
    // on two distinct pages (seam test). Note: if the tail page's 64 KiB scan
    // already included `tool_use` before `TailPageDeque` dropped it, the result
    // is STILL `op: "update"` on the tail page; we verify BOTH:
    // (a) tail page contains `op: "update"` for `toolu_rpc_seam_1` with scrubbed result,
    // (b) opening a mid-file backward page starting directly AT `tool_result` (where
    //     `tool_use` is BEFORE `win_start`) ALSO emits `op: "update"` under `toolu_rpc_seam_1`!
    let tail_upd = c_tail
        .events
        .iter()
        .find(|e| e["id"] == "toolu_rpc_seam_1")
        .expect("tail page must include toolu_rpc_seam_1 update");
    assert_eq!(tail_upd["op"], "update");
    assert_eq!(tail_upd["kind"], "tool");
    let out_str = tail_upd["tool"]["result"]["output"].as_str().unwrap_or("");
    assert!(out_str.contains("seam result"), "got output: {out_str:?}");
    assert!(!out_str.contains(&secret), "orphan result must be scrubbed");

    let c_prev = serve_transcript(
        &env.ctx,
        &local_caller,
        TranscriptRequest {
            session_id: "claude-seam".into(),
            tail: true,
            until: c_tail.first_at,
            session_token: c_tail.session_token.clone(),
            max_bytes: 3000,
            ..Default::default()
        },
    )
    .unwrap();
    let prev_add = c_prev
        .events
        .iter()
        .find(|e| e["id"] == "toolu_rpc_seam_1")
        .expect("previous page must include toolu_rpc_seam_1 add");
    assert_eq!(prev_add["op"], "add");
    assert_eq!(prev_add["kind"], "tool");
    assert_eq!(prev_add["id"], tail_upd["id"]);

    // Now force a true `win_start` seam right between `tool_use` and `tool_result`
    // by placing > 70 KiB of trailing lines AFTER `tool_result` and paging back
    // so `tool_result` falls near `win_start` while `tool_use` is strictly before
    // `win_start` (not seen by the tail window parser at all!).
    let seam_strict = proj_dir.join("claude-seam-strict.jsonl");
    let mut strict_lines: Vec<String> = Vec::new();
    for i in 0..80 {
        strict_lines.push(
            serde_json::json!({
                "type": "user",
                "uuid": format!("sp-{i:03}"),
                "sessionId": "claude-seam-strict",
                "cwd": "/home/user/seam",
                "timestamp": "2026-08-01T10:00:00Z",
                "message": {"role": "user", "content": format!("pre {i} {}", "a".repeat(900))}
            })
            .to_string(),
        );
    }
    strict_lines.push(
        serde_json::json!({
            "type": "assistant",
            "uuid": "strict-call",
            "timestamp": "2026-08-01T10:10:00Z",
            "message": {
                "role": "assistant",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_strict_seam",
                    "name": "Bash",
                    "input": {"command": "echo strict"}
                }],
                "stop_reason": "tool_use"
            }
        })
        .to_string(),
    );
    let call_end_off: i64 = (strict_lines.join("\n").len() + 1) as i64;
    // Anchor line at `origin_at = call_end_off` so `from = call_end_off` starts
    // parsing at `call_end_off` (never seeing `tool_use` before `call_end_off`)
    // and emits the orphan `tool_result` line right after it.
    strict_lines.push(
        serde_json::json!({
            "type": "user",
            "uuid": "strict-anchor",
            "timestamp": "2026-08-01T10:10:00Z",
            "message": {"role": "user", "content": "anchor"}
        })
        .to_string(),
    );
    strict_lines.push(
        serde_json::json!({
            "type": "user",
            "uuid": "strict-res",
            "timestamp": "2026-08-01T10:10:01Z",
            "message": {
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_strict_seam",
                    "content": format!("strict ok {secret}")
                }]
            }
        })
        .to_string(),
    );
    // Forward RPC starting from `origin_at = call_end_off` (simulating a tail
    // window that started strictly after `tool_use`, never parsing `tool_use`).
    let strict_body = strict_lines.join("\n") + "\n";
    write_test_file(&seam_strict.to_string_lossy(), &strict_body);
    let strict_md = std::fs::metadata(&seam_strict).unwrap();
    #[cfg(unix)]
    let strict_gen = {
        use std::os::unix::fs::MetadataExt;
        make_session_gen(strict_md.dev(), strict_md.ino())
    };
    let strict_tok = format_session_token_at(&strict_gen, call_end_off, None);
    let strict_res_page = serve_transcript(
        &env.ctx,
        &local_caller,
        TranscriptRequest {
            session_id: "claude-seam-strict".into(),
            from: call_end_off,
            from_seq: TRANSCRIPT_OFFSET_NONE,
            session_token: strict_tok,
            ..Default::default()
        },
    )
    .unwrap();
    let strict_upd = strict_res_page
        .events
        .iter()
        .find(|e| e["id"] == "toolu_strict_seam")
        .expect("strict mid-file seam without tool_use must emit orphan op:update");
    assert_eq!(strict_upd["op"], "update");
    assert_eq!(strict_upd["kind"], "tool");
    let strict_out = strict_upd["tool"]["result"]["output"].as_str().unwrap_or("");
    assert!(strict_out.contains("strict ok"), "got: {strict_out:?}");
    assert!(!strict_out.contains(&secret), "strict orphan result must be scrubbed");

    // 2. Kimi: place ~90 KiB of padding before `tool.call`, then `tool.result`
    //    on the tail page and `tool.call` on the previous backward page.
    let kimi_sess_dir = kimi_dir
        .join("ws-seam")
        .join("session_kimi-seam")
        .join("agents")
        .join("main");
    std::fs::create_dir_all(&kimi_sess_dir).unwrap();
    let kimi_wire = kimi_sess_dir.join("wire.jsonl");
    let mut klines: Vec<String> = Vec::new();
    for i in 0..95 {
        klines.push(
            serde_json::json!({
                "type": "turn.prompt",
                "time": 1700000000000.0 + (i as f64) * 1000.0,
                "input": format!("kpad {i} {}", "k".repeat(900)),
            })
            .to_string(),
        );
    }
    klines.push(
        serde_json::json!({
            "type": "context.append_loop_event",
            "time": 1700000200000.0,
            "event": {
                "type": "tool.call",
                "toolCallId": "kimi_rpc_seam_1",
                "name": "Shell",
                "args": {"command": "echo kimi seam"},
            }
        })
        .to_string(),
    );
    klines.push(
        serde_json::json!({
            "type": "context.append_loop_event",
            "time": 1700000201000.0,
            "event": {
                "type": "tool.result",
                "toolCallId": "kimi_rpc_seam_1",
                "result": {"output": format!("kimi seam ok {secret}"), "isError": false},
            }
        })
        .to_string(),
    );
    klines.push(
        serde_json::json!({
            "type": "turn.prompt",
            "time": 1700000202000.0,
            "input": format!("kimi after 1 {}", "w".repeat(480)),
        })
        .to_string(),
    );
    klines.push(
        serde_json::json!({
            "type": "turn.prompt",
            "time": 1700000203000.0,
            "input": format!("kimi after 2 {}", "v".repeat(480)),
        })
        .to_string(),
    );
    write_test_file(&kimi_wire.to_string_lossy(), &(klines.join("\n") + "\n"));

    let k_tail = serve_transcript(
        &env.ctx,
        &local_caller,
        TranscriptRequest {
            session_id: "kimi:kimi-seam".into(),
            tail: true,
            max_bytes: 2200,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(k_tail.has_earlier && k_tail.first_at > 0);
    let k_upd = k_tail
        .events
        .iter()
        .find(|e| e["id"] == "kimi_rpc_seam_1")
        .expect("Kimi tail page must emit orphan tool.result as op:update");
    assert_eq!(k_upd["op"], "update");
    assert_eq!(k_upd["kind"], "tool");
    let k_out = k_upd["tool"]["result"]["output"].as_str().unwrap_or("");
    assert!(k_out.contains("kimi seam ok"), "got kimi output: {k_out:?}");
    assert!(!k_out.contains(&secret), "Kimi orphan result must be scrubbed");

    let k_prev = serve_transcript(
        &env.ctx,
        &local_caller,
        TranscriptRequest {
            session_id: "kimi:kimi-seam".into(),
            tail: true,
            until: k_tail.first_at,
            session_token: k_tail.session_token.clone(),
            max_bytes: 3000,
            ..Default::default()
        },
    )
    .unwrap();
    let k_add = k_prev
        .events
        .iter()
        .find(|e| e["id"] == "kimi_rpc_seam_1")
        .expect("Kimi previous page must emit tool.call under identical stable id");
    assert_eq!(k_add["op"], "add");
    assert_eq!(k_add["kind"], "tool");
    assert_eq!(k_add["id"], k_upd["id"]);
}

/// Stage 5 fix round Lows 3, 4, 5, 7, 8:
/// - Low 3: oversized-line tail with a trailing normal line carries a real
///   line-start `@origin` and resumes forward without reading byte 0; a pure
///   `UncappedLine` mid-line resume returns typed `session_changed: true`.
/// - Low 4: forward `OP_TRANSCRIPT` after an in-place truncation returns typed
///   `session_changed: true` (while tokenless past-EOF requests still fail).
/// - Low 5: `from_seq >= 0` hits the warm checkpoint cache on last-seq and
///   cleanly misses (without skipping events) on mid-line `from_seq < last_seq`
///   or after an empty `from_seq = -1` poll.
/// - Low 7: `make_session_gen` omits any unkeyed path hash (`dev:ino` only).
/// - Low 8: `safe_project_name` and `serve_transcript` omit `session.project`
///   when `cwd` is `$HOME`.
#[test]
fn test_serve_transcript_s5fix_lows_3_4_5_7_8() {
    let env = plain_env();
    add_store_agent(&env, "worker", "claude");
    let dir = temp_dir("agent-rpc-s5fix-");

    // --- Low 7: make_session_gen has strictly two hex components (dev:ino) ---
    let session_gen = make_session_gen(0x1a, 0x2b3c);
    assert_eq!(session_gen, "1a:2b3c");
    assert_eq!(session_gen.split(':').count(), 2);

    // --- Low 8: safe_project_name omits $HOME basename ---
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        let home_base = filepath::base(&home);
        assert_eq!(safe_project_name(&home_base, &home), "");
        assert_eq!(safe_project_name(&home_base, &format!("{home}/")), "");
        let sub_cwd = format!("{home}/demo-repo");
        assert_eq!(safe_project_name("demo-repo", &sub_cwd), "demo-repo");

        let home_tx = temp_path(&dir, "home-cwd.jsonl");
        write_test_file(
            &home_tx,
            &(serde_json::json!({
                "type": "user",
                "uuid": "h1",
                "sessionId": "home-cwd",
                "cwd": home,
                "timestamp": "2026-08-01T10:00:00Z",
                "message": {"role": "user", "content": "from home"}
            })
            .to_string()
                + "\n"),
        );
        hook_transcript(&env, &home_tx);
        let hresp = serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            hresp.session.project, "",
            "cwd == $HOME must not leak username into session.project"
        );
    }

    // --- Low 3a: oversized line + trailing real line carries real `@origin` ---
    let huge_cap = 2048usize;
    let mixed_path = temp_path(&dir, "low3-mixed.jsonl");
    let big_line = format!("{{\"type\":\"user\",\"pad\":\"{}\"}}", "X".repeat(200 * 1024));
    let tail_line = serde_json::json!({
        "type": "user",
        "uuid": "l3-ok",
        "sessionId": "low3-mixed",
        "timestamp": "2026-08-01T10:00:01Z",
        "message": {"role": "user", "content": "after huge line"}
    })
    .to_string();
    write_test_file(&mixed_path, &format!("{big_line}\n{tail_line}\n"));
    hook_transcript(&env, &mixed_path);
    let cache = Mutex::new(Vec::new());
    let (l3_tail, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 8192,
            ..Default::default()
        },
        huge_cap,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let parsed_l3 = parse_session_token_full(&l3_tail.session_token).unwrap();
    assert_eq!(
        parsed_l3.origin_at,
        (big_line.len() + 1) as i64,
        "oversized leading line + trailing normal line must advertise real line-start @origin"
    );
    // Warm forward poll hits checkpoint with 0 bytes read (matching `max_bytes`).
    let (l3_warm, l3_warm_m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: l3_tail.next_from,
            from_seq: l3_tail.next_seq,
            session_token: l3_tail.session_token.clone(),
            max_bytes: 8192,
            ..Default::default()
        },
        huge_cap,
        &cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!l3_warm.session_changed && l3_warm.eof);
    assert!(l3_warm_m.used_checkpoint && l3_warm_m.bytes_read == 0);
    // Cold forward poll starts at `@origin` without reading byte 0!
    let cold_cache = Mutex::new(Vec::new());
    let (l3_cold, l3_cold_m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: l3_tail.next_from,
            from_seq: l3_tail.next_seq,
            session_token: l3_tail.session_token.clone(),
            ..Default::default()
        },
        huge_cap,
        &cold_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!l3_cold.session_changed && l3_cold.eof);
    assert!(
        l3_cold_m.bytes_read < 4096,
        "cold forward poll after oversized-line tail must not read from byte 0 (read {})",
        l3_cold_m.bytes_read
    );

    // --- Low 3b: pure UncappedLine mid-line resume returns typed session_changed ---
    let uncapped_path = temp_path(&dir, "low3-uncapped.jsonl");
    write_test_file(&uncapped_path, &format!("{big_line}\n"));
    hook_transcript(&env, &uncapped_path);
    let (unc_tail, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            tail: true,
            max_bytes: 8192,
            ..Default::default()
        },
        huge_cap,
        &cold_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(unc_tail.next_from > 0);
    let (unc_resume, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: unc_tail.next_from,
            session_token: unc_tail.session_token.clone(),
            ..Default::default()
        },
        huge_cap,
        &cold_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(
        unc_resume.session_changed && unc_resume.events.is_empty(),
        "resuming from mid-line UncappedLine tail with valid token must return session_changed"
    );

    // --- Low 4: forward OP_TRANSCRIPT after in-place truncate returns session_changed ---
    let trunc_path = temp_path(&dir, "low4-trunc.jsonl");
    let t1 = serde_json::json!({
        "type": "user", "uuid": "t1", "sessionId": "low4",
        "timestamp": "2026-08-01T10:00:00Z",
        "message": {"role": "user", "content": "line one"}
    })
    .to_string();
    let t2 = serde_json::json!({
        "type": "user", "uuid": "t2", "sessionId": "low4",
        "timestamp": "2026-08-01T10:00:01Z",
        "message": {"role": "user", "content": "line two longer content"}
    })
    .to_string();
    write_test_file(&trunc_path, &format!("{t1}\n{t2}\n"));
    hook_transcript(&env, &trunc_path);
    let p_before = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(p_before.next_from > 0);
    // Truncate in place (preserving dev/ino!).
    std::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&trunc_path)
        .unwrap()
        .write_all(format!("{t1}\n").as_bytes())
        .unwrap();
    let p_after = serve_transcript(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: p_before.next_from,
            session_token: p_before.session_token.clone(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        p_after.session_changed && p_after.events.is_empty(),
        "forward OP_TRANSCRIPT after in-place truncate must return typed session_changed"
    );
    // Tokenless request past EOF still returns an error.
    assert!(
        serve_transcript(
            &env.ctx,
            &Context::background(),
            TranscriptRequest {
                agent: "worker".into(),
                from: p_before.next_from,
                ..Default::default()
            },
        )
        .is_err()
    );

    // --- Low 5: from_seq >= 0 hits checkpoint on last seq and safely misses mid-line ---
    let seq_path = temp_path(&dir, "low5-seq.jsonl");
    let seq_line1 = serde_json::json!({
        "type": "user", "uuid": "s1", "sessionId": "low5",
        "timestamp": "2026-08-01T10:00:00Z",
        "message": {"role": "user", "content": "start"}
    })
    .to_string();
    let seq_multi = serde_json::json!({
        "type": "assistant", "uuid": "s-multi",
        "timestamp": "2026-08-01T10:00:01Z",
        "message": {
            "role": "assistant",
            "content": [
                {"type": "text", "text": "part 0"},
                {"type": "text", "text": "part 1"},
                {"type": "text", "text": "part 2"}
            ]
        }
    })
    .to_string();
    write_test_file(&seq_path, &format!("{seq_line1}\n{seq_multi}\n"));
    hook_transcript(&env, &seq_path);

    let seq_cache = Mutex::new(Vec::new());
    let (sp1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    let multi_at = (seq_line1.len() + 1) as i64;
    assert_eq!(sp1.next_from, multi_at);
    // `seq` is monotonic across lines: line 1 is seq 0, line 2 has seq 1, 2, 3.
    assert_eq!(sp1.next_seq, 3);

    // 5a. Poll with exact `from_seq = 2` hits checkpoint with 0 bytes read.
    let (sp2, sm2) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: sp1.next_from,
            from_seq: sp1.next_seq,
            session_token: sp1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(sm2.used_checkpoint && sm2.bytes_read == 0 && sp2.events.is_empty());

    // 5b. Append line 3; poll with `from_seq = 2` hits checkpoint & reads ONLY line 3.
    let seq_line3 = serde_json::json!({
        "type": "user", "uuid": "s3", "sessionId": "low5",
        "timestamp": "2026-08-01T10:00:02Z",
        "message": {"role": "user", "content": "appended"}
    })
    .to_string()
        + "\n";
    std::fs::OpenOptions::new()
        .append(true)
        .open(&seq_path)
        .unwrap()
        .write_all(seq_line3.as_bytes())
        .unwrap();
    let (sp3, sm3) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: sp1.next_from,
            from_seq: sp1.next_seq,
            session_token: sp1.session_token.clone(),
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(sm3.used_checkpoint);
    assert_eq!(sm3.bytes_read, seq_line3.len() as u64);
    assert_eq!(sp3.events.len(), 1);
    assert_eq!(sp3.events[0]["prompt"]["text"], "appended");

    // 5c. Mid-line `from_seq = 0` against a checkpoint whose `last_line_seq == Some(2)`
    //     must MISS and emit `seq = 1, 2` + line 3 (never silently skipping!).
    let seq_cache2 = Mutex::new(Vec::new());
    let (re1, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            until: multi_at + (seq_multi.len() + 1) as i64,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache2,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert_eq!(re1.next_from, multi_at);
    // Warm the cache at `(multi_at, from_seq = -1)` at EOF of the 2-line file
    // via a separate 2-line file so `last_line_seq = None` is also tested!
    let seq_path2 = temp_path(&dir, "low5-seq2.jsonl");
    write_test_file(&seq_path2, &format!("{seq_line1}\n{seq_multi}\n"));
    hook_transcript(&env, &seq_path2);
    let seq_cache3 = Mutex::new(Vec::new());
    let (empty_whole, _) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: multi_at,
            from_seq: TRANSCRIPT_OFFSET_NONE,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache3,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(empty_whole.events.is_empty());
    // Now request `from = multi_at, from_seq = 1` (after seq 1 on line 2) against
    // that `last_line_seq = None` checkpoint -> MUST MISS and return `seq = 2, 3`!
    let (mid_res, mid_m) = serve_transcript_inner(
        &env.ctx,
        &Context::background(),
        TranscriptRequest {
            agent: "worker".into(),
            from: multi_at,
            from_seq: 1,
            session_token: empty_whole.session_token,
            ..Default::default()
        },
        MAX_SERVE_LINE_BYTES,
        &seq_cache3,
        MAX_CHECKPOINT_CACHE_BYTES,
    )
    .unwrap();
    assert!(!mid_m.used_checkpoint);
    assert_eq!(mid_res.events.len(), 2);
    assert_eq!(mid_res.events[0]["seq"], 2);
    assert_eq!(mid_res.events[1]["seq"], 3);
}

/// t213 (s5-verify M1): on a `session_id`-only read (`agent == ""`), an
/// unrecorded `continued_in` continuation (single-hop or multi-hop) or its
/// subagent still attributes to its own-store owner via `OwnStoreIndex`,
/// preserves cross-agent and cross-store boundaries, invalidates the
/// `CONTINUED_IN_CACHE` when a file appends `continued-in`, and keeps personal
/// sessions unowned.
#[test]
fn test_serve_transcript_session_id_only_attributes_unrecorded_continuation_and_subagent() {
    let (env, root, claude_dir, _agy_dir, _kimi_dir) = env_with_session_dirs();
    let local_caller = Context::background();
    let proj_dir = claude_dir.join("-home-user-cont");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // 1. Own-store agent `worker` owns `s1` (`s1.continued_in == "s2"`).
    //    `s2` (`s2.continued_in == "s3"`), `s3`, and subagents `agent-sub2`
    //    (under `s2`) and `agent-sub3` (under `s3`) are NOT yet recorded in
    //    `worker`'s store/transcript list.
    let s1_path = proj_dir.join("s1.jsonl");
    let s2_path = proj_dir.join("s2.jsonl");
    let s3_path = proj_dir.join("s3.jsonl");
    write_test_file(
        s1_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"s1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"turn 1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"s2\",\"sessionId\":\"s1\",\"timestamp\":\"2026-08-01T10:01:00Z\"}\n",
    );
    write_test_file(
        s2_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"u2\",\"sessionId\":\"s2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:02:00Z\",\"message\":{\"role\":\"user\",\"content\":\"turn 2\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"s3\",\"sessionId\":\"s2\",\"timestamp\":\"2026-08-01T10:03:00Z\"}\n",
    );
    write_test_file(
        s3_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"u3\",\"sessionId\":\"s3\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:04:00Z\",\"message\":{\"role\":\"user\",\"content\":\"turn 3\"}}\n",
    );
    let sub2_dir = proj_dir.join("s2").join("subagents");
    std::fs::create_dir_all(&sub2_dir).unwrap();
    write_test_file(
        sub2_dir.join("agent-sub2.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"su2\",\"sessionId\":\"s2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:02:30Z\",\"message\":{\"role\":\"user\",\"content\":\"sub2 work\"}}\n",
    );
    write_test_file(
        sub2_dir.join("agent-sub2.meta.json").to_str().unwrap(),
        r#"{"agentType":"Explore","description":"Sub2","toolUseId":"toolu_sub2","finished":true}"#,
    );
    let sub3_dir = proj_dir.join("s3").join("subagents");
    std::fs::create_dir_all(&sub3_dir).unwrap();
    write_test_file(
        sub3_dir.join("agent-sub3.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"su3\",\"sessionId\":\"s3\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:04:30Z\",\"message\":{\"role\":\"user\",\"content\":\"sub3 work\"}}\n",
    );
    write_test_file(
        sub3_dir.join("agent-sub3.meta.json").to_str().unwrap(),
        r#"{"agentType":"Explore","description":"Sub3","toolUseId":"toolu_sub3","finished":true}"#,
    );

    env.store()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "agent-worker".into(),
            backend: "claude".into(),
            cwd: "/home/user/cont".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: agent_service::STATE_KEY_STATUS.into(),
            value: agent_service::AGENT_STATUS_PROCESSING.to_string(),
            updated_at: Time::now(),
        })
        .unwrap();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "worker".into(),
            key: agent_service::STATE_KEY_MODEL.into(),
            value: "claude-opus-test".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    record_agent_transcript(&env, "worker", "claude", s1_path.to_str().unwrap());

    // Direct continuation `s2`, multi-hop `s3`, and their subagents `agent-sub2` / `agent-sub3`
    // MUST all resolve to `store_owner == "worker"`, `response_agent == "worker"`, and live
    // store model on session-id-only reads (`agent == ""`), while keeping `allow_provisional`
    // false since none of them is the agent's last recorded transcript path yet.
    for sid in ["s2", "s3", "agent-sub2", "agent-sub3"] {
        let target = resolve_rpc_target(&env.ctx, "", sid, true, false)
            .unwrap_or_else(|e| panic!("resolve_rpc_target({sid}) failed: {e:?}"));
        assert_eq!(
            target.store_owner, "worker",
            "session-id-only {sid} must attribute to own-store owner worker"
        );
        assert_eq!(target.response_agent, "worker", "{sid}");
        assert!(
            !target.allow_provisional,
            "unrecorded continuation/subagent {sid} must not steal last recorded session's provisional result"
        );

        let resp = serve_transcript(
            &env.ctx,
            &local_caller,
            TranscriptRequest {
                agent: String::new(),
                session_id: sid.into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("serve_transcript({sid}) failed: {e:#}"));
        assert_eq!(resp.agent, "worker", "resp.agent for {sid}");
        assert_eq!(resp.session.session_id, sid, "resp.session.session_id for {sid}");
        assert_eq!(resp.events.len(), 1, "expected 1 event for {sid}");
    }

    // 2. Cross-agent boundary: `agent-a` owns `a1` (`continued_in -> b1`),
    //    `agent-b` directly owns `b1` (`continued_in -> b2` unrecorded).
    //    Opening `b2` with `agent == ""` attributes to `agent-b` (not `agent-a`),
    //    and opening `b2` with `agent == "agent-a"` is refused.
    let a1_path = proj_dir.join("a1.jsonl");
    let b1_path = proj_dir.join("b1.jsonl");
    let b2_path = proj_dir.join("b2.jsonl");
    write_test_file(
        a1_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"au1\",\"sessionId\":\"a1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:10:00Z\",\"message\":{\"role\":\"user\",\"content\":\"a1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"b1\",\"sessionId\":\"a1\",\"timestamp\":\"2026-08-01T10:10:05Z\"}\n",
    );
    write_test_file(
        b1_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"bu1\",\"sessionId\":\"b1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:11:00Z\",\"message\":{\"role\":\"user\",\"content\":\"b1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"b2\",\"sessionId\":\"b1\",\"timestamp\":\"2026-08-01T10:11:05Z\"}\n",
    );
    write_test_file(
        b2_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"bu2\",\"sessionId\":\"b2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:12:00Z\",\"message\":{\"role\":\"user\",\"content\":\"b2\"}}\n",
    );
    for (name, path) in [("agent-a", &a1_path), ("agent-b", &b1_path)] {
        env.store()
            .create_agent(&agent_store::Agent {
                name: name.into(),
                session_name: format!("agent-{name}"),
                backend: "claude".into(),
                cwd: "/home/user/cont".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();
        record_agent_transcript(&env, name, "claude", path.to_str().unwrap());
    }
    let b2_target = resolve_rpc_target(&env.ctx, "", "b2", true, false).unwrap();
    assert_eq!(
        b2_target.store_owner, "agent-b",
        "closest owning agent agent-b must win over earlier agent-a"
    );
    let steal_err = resolve_rpc_target(&env.ctx, "agent-a", "b2", true, false)
        .err()
        .expect("agent-a must not claim continuation past agent-b's directly owned b1");
    assert!(
        format!("{steal_err:?}").contains("does not belong"),
        "expected ownership mismatch, got {steal_err:?}"
    );

    // 3. Cache invalidation & personal unowned session:
    //    `grow1` (owned by `worker`) initially has NO `continued-in`, and `personal`
    //    is an unowned personal Claude session. Reading `personal` warms
    //    `CONTINUED_IN_CACHE` with `""` for `grow1` and keeps `personal` unowned;
    //    appending `continued-in -> grow2` to `grow1` must invalidate the cache
    //    on `(size, mtime)` and attribute `grow2` to `worker`.
    let grow1_path = proj_dir.join("grow1.jsonl");
    let grow2_path = proj_dir.join("grow2.jsonl");
    let personal_path = proj_dir.join("personal.jsonl");
    write_test_file(
        grow1_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"g1\",\"sessionId\":\"grow1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:20:00Z\",\"message\":{\"role\":\"user\",\"content\":\"grow1\"}}\n",
    );
    write_test_file(
        grow2_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"g2\",\"sessionId\":\"grow2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:21:00Z\",\"message\":{\"role\":\"user\",\"content\":\"grow2\"}}\n",
    );
    write_test_file(
        personal_path.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"p1\",\"sessionId\":\"personal\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:22:00Z\",\"message\":{\"role\":\"user\",\"content\":\"personal\"}}\n",
    );
    record_agent_transcript(&env, "worker", "claude", grow1_path.to_str().unwrap());

    let p_target = resolve_rpc_target(&env.ctx, "", "personal", true, false).unwrap();
    assert_eq!(p_target.store_owner, "");
    assert_eq!(p_target.response_agent, "");
    assert!(!p_target.allow_provisional);
    // Before `continued-in` is appended, `grow2` is still unowned.
    let g2_before = resolve_rpc_target(&env.ctx, "", "grow2", true, false).unwrap();
    assert_eq!(g2_before.store_owner, "");

    std::fs::OpenOptions::new()
        .append(true)
        .open(&grow1_path)
        .unwrap()
        .write_all(
            b"{\"type\":\"continued-in\",\"continuedInSessionId\":\"grow2\",\"sessionId\":\"grow1\",\"timestamp\":\"2026-08-01T10:20:30Z\"}\n",
        )
        .unwrap();
    let g2_after = resolve_rpc_target(&env.ctx, "", "grow2", true, false).unwrap();
    assert_eq!(
        g2_after.store_owner, "worker",
        "appending continued-in must invalidate cache and attribute grow2 to worker"
    );

    // 4. Live own-store agent with `_session_id` recorded but NO `_transcript` yet:
    let sid_only_1 = proj_dir.join("live-sid-1.jsonl");
    let sid_only_2 = proj_dir.join("live-sid-2.jsonl");
    write_test_file(
        sid_only_1.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"ls1\",\"sessionId\":\"live-sid-1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:30:00Z\",\"message\":{\"role\":\"user\",\"content\":\"ls1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"live-sid-2\",\"sessionId\":\"live-sid-1\",\"timestamp\":\"2026-08-01T10:30:05Z\"}\n",
    );
    write_test_file(
        sid_only_2.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"ls2\",\"sessionId\":\"live-sid-2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:31:00Z\",\"message\":{\"role\":\"user\",\"content\":\"ls2\"}}\n",
    );
    env.store()
        .create_agent(&agent_store::Agent {
            name: "sidworker".into(),
            session_name: "agent-sidworker".into(),
            backend: "claude".into(),
            cwd: "/home/user/cont".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.store()
        .set_state(&agent_store::StateEntry {
            agent_name: "sidworker".into(),
            key: agent_service::STATE_KEY_SESSION_ID.into(),
            value: "live-sid-1".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    let ls2_target = resolve_rpc_target(&env.ctx, "", "live-sid-2", true, false).unwrap();
    assert_eq!(
        ls2_target.store_owner, "sidworker",
        "live own-store agent with _session_id only must still own its continuation"
    );

    // 5. Cross-store boundary: an agent in ANOTHER binary's store owns `other1`
    //    (`continued_in -> other2`). `OwnStoreIndex` must NOT attribute `other2`
    //    to this store (`store_owner == ""`, `allow_provisional == false`).
    let other1 = proj_dir.join("other1.jsonl");
    let other2 = proj_dir.join("other2.jsonl");
    write_test_file(
        other1.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"o1\",\"sessionId\":\"other1\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:40:00Z\",\"message\":{\"role\":\"user\",\"content\":\"o1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"other2\",\"sessionId\":\"other1\",\"timestamp\":\"2026-08-01T10:40:05Z\"}\n",
    );
    write_test_file(
        other2.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"o2\",\"sessionId\":\"other2\",\"cwd\":\"/home/user/cont\",\"timestamp\":\"2026-08-01T10:41:00Z\",\"message\":{\"role\":\"user\",\"content\":\"o2\"}}\n",
    );
    let other_store_dir = root.path().join("other-store");
    std::fs::create_dir_all(&other_store_dir).unwrap();
    let other_agents = vec![agent_discovery::Agent {
        name: "foreign".into(),
        store: other_store_dir.to_string_lossy().into_owned(),
        backend: "claude".into(),
        live: true,
        transcript: other1.to_string_lossy().into_owned(),
        ..Default::default()
    }];
    let own_index = OwnStoreIndex::build(&env.ctx.data_dir(), &other_agents);
    let dirs = session_dirs(&env.ctx);
    let mut idx = discovery::new_index(&dirs, &other_agents);
    let other2_stub = idx.get_by_id("claude", "other2").cloned().unwrap();
    assert_eq!(
        find_own_store_owner(&env.ctx, &own_index, &mut idx, &other2_stub, None),
        None,
        "another store's continuation must never attribute to this host's store"
    );
}

#[test]
fn test_find_own_store_owner_stops_at_other_store_boundary() {
    let (env, root, claude_dir, _agy_dir, _kimi_dir) = env_with_session_dirs();
    let proj_dir = claude_dir.join("-home-user-xstore");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // Case 1 (direct cross-store takeover):
    // Own-store agent `local-a` owns `cross1` (`continued_in -> cross2`).
    // Foreign-store agent `foreign-b` owns `cross2` (`continued_in -> cross3`),
    // and `cross2` has subagent `agent-sub-cross2`. `cross3` is unrecorded.
    // Querying `cross2`, `cross3`, or `agent-sub-cross2` MUST return `None`.
    let cross1 = proj_dir.join("cross1.jsonl");
    let cross2 = proj_dir.join("cross2.jsonl");
    let cross3 = proj_dir.join("cross3.jsonl");
    write_test_file(
        cross1.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"c1\",\"sessionId\":\"cross1\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"c1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"cross2\",\"sessionId\":\"cross1\",\"timestamp\":\"2026-08-01T11:00:05Z\"}\n",
    );
    write_test_file(
        cross2.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"c2\",\"sessionId\":\"cross2\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:01:00Z\",\"message\":{\"role\":\"user\",\"content\":\"c2\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"cross3\",\"sessionId\":\"cross2\",\"timestamp\":\"2026-08-01T11:01:05Z\"}\n",
    );
    write_test_file(
        cross3.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"c3\",\"sessionId\":\"cross3\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:02:00Z\",\"message\":{\"role\":\"user\",\"content\":\"c3\"}}\n",
    );
    let sub_dir = proj_dir.join("cross2").join("subagents");
    std::fs::create_dir_all(&sub_dir).unwrap();
    write_test_file(
        sub_dir.join("agent-sub-cross2.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"sc2\",\"sessionId\":\"cross2\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:01:30Z\",\"message\":{\"role\":\"user\",\"content\":\"sub\"}}\n",
    );
    write_test_file(
        sub_dir.join("agent-sub-cross2.meta.json").to_str().unwrap(),
        r#"{"agentType":"Explore","description":"Sub","toolUseId":"toolu_sc2","finished":true}"#,
    );

    // Case 2 (multi-hop cross-store takeover):
    // Own-store `local-a` owns `mid1` -> unowned `mid2` -> foreign `mid3` -> unowned `mid4`.
    // `mid2` belongs to `local-a`, while `mid3` and `mid4` MUST return `None`.
    let mid1 = proj_dir.join("mid1.jsonl");
    let mid2 = proj_dir.join("mid2.jsonl");
    let mid3 = proj_dir.join("mid3.jsonl");
    let mid4 = proj_dir.join("mid4.jsonl");
    write_test_file(
        mid1.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"m1\",\"sessionId\":\"mid1\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:10:00Z\",\"message\":{\"role\":\"user\",\"content\":\"m1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"mid2\",\"sessionId\":\"mid1\",\"timestamp\":\"2026-08-01T11:10:05Z\"}\n",
    );
    write_test_file(
        mid2.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"m2\",\"sessionId\":\"mid2\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:11:00Z\",\"message\":{\"role\":\"user\",\"content\":\"m2\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"mid3\",\"sessionId\":\"mid2\",\"timestamp\":\"2026-08-01T11:11:05Z\"}\n",
    );
    write_test_file(
        mid3.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"m3\",\"sessionId\":\"mid3\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:12:00Z\",\"message\":{\"role\":\"user\",\"content\":\"m3\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"mid4\",\"sessionId\":\"mid3\",\"timestamp\":\"2026-08-01T11:12:05Z\"}\n",
    );
    write_test_file(
        mid4.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"m4\",\"sessionId\":\"mid4\",\"cwd\":\"/home/user/xstore\",\"timestamp\":\"2026-08-01T11:13:00Z\",\"message\":{\"role\":\"user\",\"content\":\"m4\"}}\n",
    );

    let other_store_dir = root.path().join("foreign-store");
    std::fs::create_dir_all(&other_store_dir).unwrap();
    let agents = vec![
        agent_discovery::Agent {
            name: "local-a".into(),
            store: env.ctx.data_dir(),
            backend: "claude".into(),
            live: true,
            transcript: cross1.to_string_lossy().into_owned(),
            history: vec![mid1.to_string_lossy().into_owned()],
            ..Default::default()
        },
        agent_discovery::Agent {
            name: "foreign-b".into(),
            store: other_store_dir.to_string_lossy().into_owned(),
            backend: "claude".into(),
            live: true,
            transcript: cross2.to_string_lossy().into_owned(),
            history: vec![mid3.to_string_lossy().into_owned()],
            ..Default::default()
        },
    ];
    let own_index = OwnStoreIndex::build(&env.ctx.data_dir(), &agents);
    let dirs = session_dirs(&env.ctx);
    let mut idx = discovery::new_index(&dirs, &agents);

    for sid in ["cross2", "cross3", "agent-sub-cross2", "mid3", "mid4"] {
        let stub = idx.get_by_id("claude", sid).cloned().unwrap();
        assert_eq!(
            find_own_store_owner(&env.ctx, &own_index, &mut idx, &stub, None),
            None,
            "session {sid} at or past foreign store boundary must return None (unhinted)"
        );
        assert_eq!(
            find_own_store_owner(&env.ctx, &own_index, &mut idx, &stub, Some("local-a")),
            None,
            "session {sid} at or past foreign store boundary must return None (hinted)"
        );
    }

    // Sanity check: `mid2` BEFORE the foreign boundary still belongs to `local-a`.
    let mid2_stub = idx.get_by_id("claude", "mid2").cloned().unwrap();
    assert_eq!(
        find_own_store_owner(&env.ctx, &own_index, &mut idx, &mid2_stub, None).as_deref(),
        Some("local-a"),
        "continuation before foreign boundary must still attribute to local-a"
    );
}

#[test]
fn test_continued_in_cache_evicts_oldest_half_and_keeps_recently_used() {
    let mut map: HashMap<String, ContinuedInEntry> = HashMap::new();
    let entry = |cid: &str, last_used: u64| ContinuedInEntry {
        size: 100,
        mtime_nanos: 1000,
        continued_in: cid.to_string(),
        last_used,
    };
    insert_continued_in_cache(&mut map, 4, "k1".into(), entry("c1", 1));
    insert_continued_in_cache(&mut map, 4, "k2".into(), entry("c2", 2));
    insert_continued_in_cache(&mut map, 4, "k3".into(), entry("c3", 3));
    insert_continued_in_cache(&mut map, 4, "k4".into(), entry("c4", 4));
    // Touch k1 so k2 and k3 are the oldest half.
    map.get_mut("k1").unwrap().last_used = 10;

    insert_continued_in_cache(&mut map, 4, "k5".into(), entry("c5", 11));
    assert_eq!(map.len(), 3, "must evict oldest half, not clear wholesale");
    assert!(map.contains_key("k1"), "recently-used k1 must survive");
    assert!(map.contains_key("k4"), "newer k4 must survive");
    assert!(map.contains_key("k5"), "newly inserted k5 must exist");
    assert!(!map.contains_key("k2"), "oldest k2 must be evicted");
    assert!(!map.contains_key("k3"), "second-oldest k3 must be evicted");
}

#[test]
fn test_find_own_store_owner_subagent_with_missing_parent_via_continued_in() {
    let (env, root, claude_dir, _agy_dir, _kimi_dir) = env_with_session_dirs();
    let proj_dir = claude_dir.join("-home-user-missing-parent");
    std::fs::create_dir_all(&proj_dir).unwrap();

    // Own-store agent `worker` owns `mp1` (`mp1.continued_in == "mp2"`).
    // `mp2.jsonl` does NOT exist on disk (deleted/missing parent transcript),
    // while `mp2/subagents/agent-sub-mp2.jsonl` DOES exist.
    let mp1 = proj_dir.join("mp1.jsonl");
    write_test_file(
        mp1.to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"mp1\",\"cwd\":\"/home/user/missing-parent\",\"timestamp\":\"2026-08-01T12:00:00Z\",\"message\":{\"role\":\"user\",\"content\":\"mp1\"}}\n\
         {\"type\":\"continued-in\",\"continuedInSessionId\":\"mp2\",\"sessionId\":\"mp1\",\"timestamp\":\"2026-08-01T12:00:05Z\"}\n",
    );
    let sub_dir = proj_dir.join("mp2").join("subagents");
    std::fs::create_dir_all(&sub_dir).unwrap();
    write_test_file(
        sub_dir.join("agent-sub-mp2.jsonl").to_str().unwrap(),
        "{\"type\":\"user\",\"uuid\":\"su2\",\"sessionId\":\"mp2\",\"cwd\":\"/home/user/missing-parent\",\"timestamp\":\"2026-08-01T12:01:00Z\",\"message\":{\"role\":\"user\",\"content\":\"sub work\"}}\n",
    );
    write_test_file(
        sub_dir.join("agent-sub-mp2.meta.json").to_str().unwrap(),
        r#"{"agentType":"Explore","description":"Orphan sub","toolUseId":"toolu_mp2","finished":true}"#,
    );

    let own_agents = vec![agent_discovery::Agent {
        name: "worker".into(),
        store: env.ctx.data_dir(),
        backend: "claude".into(),
        live: true,
        transcript: mp1.to_string_lossy().into_owned(),
        ..Default::default()
    }];
    let own_index = OwnStoreIndex::build(&env.ctx.data_dir(), &own_agents);
    let dirs = session_dirs(&env.ctx);
    let mut idx = discovery::new_index(&dirs, &own_agents);
    assert!(
        idx.get_by_id("claude", "mp2").is_none(),
        "test precondition: parent mp2 must be missing from index"
    );
    let sub_stub = idx.get_by_id("claude", "agent-sub-mp2").cloned().unwrap();
    assert_eq!(
        find_own_store_owner(&env.ctx, &own_index, &mut idx, &sub_stub, None).as_deref(),
        Some("worker"),
        "subagent with missing parent reached via own continued_in must attribute to worker (unhinted)"
    );
    assert_eq!(
        find_own_store_owner(&env.ctx, &own_index, &mut idx, &sub_stub, Some("worker")).as_deref(),
        Some("worker"),
        "subagent with missing parent reached via own continued_in must attribute to worker (hinted)"
    );

    // If a live foreign-store agent claims `session_id == "mp2"` (with no
    // transcript file on disk), attribution MUST still stop at the foreign boundary.
    let foreign_store = root.path().join("foreign-mp");
    std::fs::create_dir_all(&foreign_store).unwrap();
    let mixed_agents = vec![
        own_agents[0].clone(),
        agent_discovery::Agent {
            name: "foreign".into(),
            store: foreign_store.to_string_lossy().into_owned(),
            backend: "claude".into(),
            live: true,
            session_id: "mp2".into(),
            ..Default::default()
        },
    ];
    let mixed_own_index = OwnStoreIndex::build(&env.ctx.data_dir(), &mixed_agents);
    let mut mixed_idx = discovery::new_index(&dirs, &mixed_agents);
    let mixed_sub = mixed_idx
        .get_by_id("claude", "agent-sub-mp2")
        .cloned()
        .unwrap();
    assert_eq!(
        find_own_store_owner(&env.ctx, &mixed_own_index, &mut mixed_idx, &mixed_sub, None),
        None,
        "missing parent claimed by foreign live session_id must still return None"
    );
}
