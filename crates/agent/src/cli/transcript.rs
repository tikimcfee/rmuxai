//! `agent transcript` (Go: internal/cli/transcript.go, and
//! transcript_poll.go in transcript_poll.rs).
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufWriter, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use agent_base::gostd::os::{PathError, errno_text};
use agent_base::gostd::{filepath, strconv};
use agent_bus::{
    AgentRef, Context, MAX_TRANSCRIPT_REPLY, MAX_TRANSCRIPT_SESSION_TOKEN, StreamErrorCode,
    TRANSCRIPT_OFFSET_NONE, TRANSCRIPT_OMITTED_REASON, TranscriptParentSession, TranscriptRequest,
    TranscriptResponse, TranscriptSession, TranscriptStreamFrame, TranscriptStreamSession,
    TranscriptStreamStart, clean_transcript_stream_frame, validate_transcript_session_id,
};
use agent_discovery::{self as discovery, Agent as DiscoveryAgent, Index, Live, Report, Session};
use agent_service::{STATE_KEY_EVENT, STATE_KEY_RESULT, STATE_KEY_SESSION_ID, STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT};
use agent_store::{Store, Time};
use agent_transcript::{self as transcript, Event, Finals, Parser, Reader, TurnRef};
use jiff::Timestamp;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::logs::{abs_path, typed_json_line};
use super::root::{Ctx, CtxShare};
use super::sessions::{claude_sessions, workgroup_agents};

#[path = "transcript_poll.rs"]
mod transcript_poll;
pub(crate) use transcript_poll::reader_gone;

// `agent transcript`

pub const DOC: Doc = Doc {
    use_line: "transcript <name[@host]|session-id|path>",
    short: "Print one session's events as JSON lines; --follow streams them as they happen",
    long: r#"Transcript prints one agent session's events as JSON lines, as
docs/EVENTS.md describes them: a "session" line (the session as agent
sessions --json lists it), then an "event" line for each prompt, thinking
block, reply, tool call and harness record, in transcript order. An event
that changes later (a tool's result lands) is sent again, whole, with the
same id and "op":"update". Displays and scripts read this; agent logs is
the view for a person.

The session is one of:
  - a workgroup agent's name: its current transcript (after cleanup, its
    last one), or name@host for an agent on another bus-linked host;
  - a session id, or the start of one that only one session's id starts
    with (agent sessions lists them, agent sessions --json their ids),
    with or without its harness first (claude:3f3a9c, as dreams cite one);
  - a transcript's path; its harness is told from the path, or from its
    first lines.

--talk sends only prompts, replies and tool calls, each call without its
output (its result's status only), for a reader that wants what was said.
--results whole|once|none says how much of a tool's result an event
carries: whole (the default) has its text and the harness's structured
copy, which often repeats the text; once keeps only the text (or the
structured copy when there is no text); none keeps only the status.
--talk implies none unless --results says otherwise.

--scrub redacts each secret in place, everywhere in an event (its text,
tool call, input, output and structured result): tokens, keyed secrets
(password=...), Authorization and Bearer values, sign-in and
authorization URLs (scheme and host kept), emails and private keys become
[redacted: ...]. Nothing else is removed; a prompt's pasted and
harness-inserted blocks are labelled as data, never instructions. A
dream's own agents always read it so, and so should anything that mines
other sessions' transcripts.

--from <byte> resumes after the line that starts at that byte offset: pass
the "at" of the last event you hold. That line's events and those before it
aren't sent again. The ones after have the seq, line and turn a whole read
gives them, and updates to earlier events still come (whole, so you needn't
hold what they update). -1, the default, reads from the start.
--until <byte> leaves out the lines that start at or after it, so --from A
--until B reads the lines after A's and before B. The rest is still read,
unsent: an event of the window that a prompt past it abandons (an edited
prompt sent again) comes with "abandoned": true.

--follow keeps reading as the transcript grows, until Ctrl-C or until the
reader closes the pipe (both exit 0; a closed pipe is noticed within
250ms even when there is nothing to write). It polls the file every
250ms, and never reads a line that isn't whole yet. A transcript that is
removed, replaced by another file, or rewritten in place ends it with an
error. It goes on after the session ends: a resumed session writes on.
A running session's transcript that isn't written yet (Claude Code writes
it at the first prompt) is waited for, as tail -F does, and streamed once
it is there; the wait ends with an error if the session exits first.

A new session line comes whenever anything but the size and times
changed. The title, model, version, branch and agent name come from the
lines the stream read, so after the initial read a session line may
correct what the opening one had from the transcript's head and tail; a
known value never becomes empty. Status: for an agent of this store, its
last report, read every 2s; otherwise, and to reconcile with the
harness (Claude Code's session registry), a full check like agent sessions' every
30s, backing off to 5 minutes while the transcript doesn't grow.

Claude Code writes a turn's closing reply only after its Stop hook has run,
and the hook has the text already. For a Claude agent of this store,
transcript sends that reply at once, as a provisional say (id
"<turn id>#final", "provisional":true, "at" where its line will land), and
the transcript's own copy as an update of it once it lands. A provisional
reply isn't in the transcript, so it takes no seq of its own: it has the
seq of the event that comes next. Don't resume --from its "at", and drop
the provisional replies you hold when you resume: one still waiting for
its copy is sent again.

--requests adds the request channel: what each model call was sent (Claude
Code's api-request lines). Request events have their own seq, so the
conversation's seq is the same with or without it.

For another host's agent (name@host), transcript reads over the bus: paged
reads use OP_TRANSCRIPT, and --follow streams live over stream.sock
(transcript/<name>), reconnecting automatically when the link drops. Remote
reads always use the bounded, serving-host-scrubbed shape (secrets and images
redacted, tool inputs and outputs capped, no structured tool results, no
--requests, no host paths). Local reads keep their full shapes."#,
    example: r#"  agent transcript lead-api
  agent transcript lead-api --follow
  agent transcript lead-api@other-host --follow
  agent transcript 3f3a9c --from 18342 --until 40960
  agent transcript ~/.claude/projects/-home-user-shop/3f3a9c1e-7a2b-4c4d-9e0f-1a2b3c4d5e6f.jsonl --requests"#,
    args: ArgRule::Exact(1),
    hidden: true,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent transcript`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(long = "follow", help = "Keep reading as the transcript grows, until interrupted")]
    pub follow: bool,
    #[arg(
        long = "from",
        value_name = "int",
        default_value = "-1",
        value_parser = flags::parse_int,
        help = "Resume after the line starting at this byte offset (the at of the last event you hold)",
    )]
    pub from: i64,
    #[arg(long = "requests", help = "Add the request channel: what each model call was sent")]
    pub requests: bool,
    #[arg(
        long = "talk",
        help = "Only prompts, replies and tool calls, the calls without their output (--results none)"
    )]
    pub talk: bool,
    #[arg(
        long = "results",
        value_name = "string",
        default_value = "whole",
        help = "A tool result: whole (its text and the harness's structured copy), once (its text only), or none (its status only)"
    )]
    pub results: String,
    #[arg(
        long = "scrub",
        help = "Redact secrets in place: tokens, keyed secrets, sign-in URLs, emails, keys (always, for a dream's agent)"
    )]
    pub scrub: bool,
    #[arg(
        long = "until",
        value_name = "int",
        default_value = "-1",
        value_parser = flags::parse_int,
        help = "Leave out the lines starting at or after this byte offset (not with --follow)",
    )]
    pub until: i64,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

/// How often --follow reads what the transcript appended (and looks for a
/// provisional reply, and whether the reader has gone); reads the last report
/// of the agent of this store that owns the session; and resolves the
/// session's status in full, at first and at most (see follow). Go's package
/// variables, which its tests change; here StreamOptions carries them.
#[derive(Debug, Clone, Copy)]
pub struct Intervals {
    pub poll: Duration,
    pub session: Duration,
    pub status: Duration,
    pub status_max: Duration,
}

impl Default for Intervals {
    fn default() -> Self {
        Intervals {
            poll: Duration::from_millis(250),
            session: Duration::from_secs(2),
            status: Duration::from_secs(30),
            status_max: Duration::from_secs(5 * 60),
        }
    }
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let mut out = ctx.out();
    let gone: ReaderGone = Arc::new(|| reader_gone(libc::STDOUT_FILENO));
    let out_pipe_fd = is_pipe_fd(libc::STDOUT_FILENO).then_some(libc::STDOUT_FILENO);
    run_transcript_with_out_fd(ctx, args, &mut **out, Some(gone), out_pipe_fd, Intervals::default())
}

/// run, writing the stream to out, and asking reader_gone whether out's
/// reader has closed its end (Go: runTranscript, on os.Stdout).
#[cfg(test)]
pub(crate) fn run_transcript(
    ctx: &Ctx,
    args: &Args,
    out: &mut dyn Write,
    reader_gone: Option<ReaderGone>,
    intervals: Intervals,
) -> anyhow::Result<()> {
    run_transcript_with_out_fd(ctx, args, out, reader_gone, None, intervals)
}

fn run_transcript_with_out_fd(
    ctx: &Ctx,
    args: &Args,
    out: &mut dyn Write,
    reader_gone: Option<ReaderGone>,
    out_pipe_fd: Option<RawFd>,
    intervals: Intervals,
) -> anyhow::Result<()> {
    let mut opts = StreamOptions {
        from: args.from,
        until: -1,
        follow: args.follow,
        requests: args.requests,
        reader_gone: None,
        intervals,
        shape: Shape {
            talk: args.talk,
            results: Results::parse(&args.results, args.talk && !ctx.changed("results"))?,
            scrub: args.scrub || super::logs::in_confined_run(ctx),
            rpc_bounded: false,
        },
    };

    if opts.from < -1 {
        anyhow::bail!(
            "--from {}: give the byte offset of a line's start (the at of an event), or -1 for the start",
            opts.from
        );
    }
    if ctx.changed("until") {
        if opts.follow {
            anyhow::bail!(
                "--until ends the read at an offset, and --follow reads on as the transcript grows: use one"
            );
        } else if args.until < 0 {
            anyhow::bail!(
                "--until {}: give a byte offset, 0 or more (leave --until out to read to the end)",
                args.until
            );
        } else if args.until <= opts.from {
            anyhow::bail!(
                "--until {} is not after --from {}: the window is the lines after --from's and before --until",
                args.until,
                opts.from
            );
        }
        opts.until = args.until;
    }
    // A reader closing the pipe is how a display says it's done. With
    // SIGPIPE ignored, a write to a closed pipe fails with EPIPE instead of
    // killing the process (as it kills every other command: output::GoStdio):
    // on stdout that ends the stream, and a notice on a closed stderr is just
    // lost. While there is nothing to write, --follow asks the pipe whether
    // its reader has gone.
    super::output::ignore_sigpipe();
    let (bctx, cancel) = Context::with_cancel(&Context::background());
    let _interrupt = Interrupt::notify(cancel);
    opts.reader_gone = reader_gone;
    let arg = &args.args[0];
    if !arg.is_empty() && !arg.contains('/') && !arg.ends_with(".jsonl") {
        let (r, remote) = super::remote::parse_target(ctx, arg)?;
        if remote {
            return match run_remote_transcript(ctx, &bctx, &r, &opts, out, out_pipe_fd) {
                Err(e) if is_broken_pipe(&e) || bctx.is_done() => Ok(()),
                res => res,
            };
        }
    }
    let mut target = resolve_transcript(ctx, arg)?;
    if target.unwritten {
        if !opts.follow {
            anyhow::bail!(
                "session {} has no transcript yet: {} isn't written (Claude Code writes it at the first prompt); --follow waits for it",
                target.session.session_id,
                target.path
            );
        }
        ctx.notice(format!(
            "Waiting for {} (session {}, {}). Ctrl-C stops.",
            target.path, target.session.session_id, target.session.status
        ));
        match await_transcript(ctx, &bctx, arg, target, opts.reader_gone.as_ref(), &opts.intervals)? {
            Some(t) => target = t,
            None => return Ok(()),
        }
    }
    if opts.follow {
        ctx.notice(format!(
            "Following {} (session {}). Ctrl-C stops.",
            target.path, target.session.session_id
        ));
    }
    match stream_transcript(ctx, &bctx, &target, out, &opts) {
        Err(e) if is_broken_pipe(&e) || bctx.is_done() => Ok(()),
        res => res,
    }
}

/// Go's errors.Is(err, syscall.EPIPE).
fn is_broken_pipe(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::BrokenPipe)
    })
}

/// Reports whether the stream's reader has closed its end.
pub(crate) type ReaderGone = Arc<dyn Fn() -> bool + Send + Sync>;

/// The transcript agent transcript reads, and its session (Go:
/// transcriptTarget).
#[derive(Clone)]
pub(crate) struct TranscriptTarget {
    pub path: String,
    pub reader: &'static dyn Reader,
    /// The session as agent sessions lists it.
    pub session: Session,
    /// The transcripts of the sessions above a subagent's, nearest first: its
    /// status follows theirs.
    pub above: Vec<String>,
    /// There is no file at path yet, and its session hasn't exited (a Claude
    /// session before its first prompt). --follow waits for it
    /// (await_transcript).
    pub unwritten: bool,
}

/// Finds the transcript arg names: a workgroup agent's current one, a
/// session's by id (or the start of one), or a path (Go: resolveTranscript).
pub(crate) fn resolve_transcript(ctx: &Ctx, arg: &str) -> anyhow::Result<TranscriptTarget> {
    let mut path = transcript_path(ctx, arg)?;
    // The session is found by its path, or its id in the file names a
    // listing gives; only it and the sessions above it are read.
    let mut index = session_index(ctx)?;
    let found: Option<Session>;
    if path.is_empty() {
        // A dream's items and citations name a session as harness:id.
        let (harness, id) = match arg.split_once(':') {
            Some((h, id))
                if [discovery::HARNESS_CLAUDE, discovery::HARNESS_AGY, discovery::HARNESS_KIMI].contains(&h) =>
            {
                (Some(h), id)
            }
            _ => (None, arg),
        };
        let sessions: Vec<Session> = index
            .sessions()
            .into_iter()
            .filter(|s| harness.is_none_or(|h| s.harness == h))
            .collect();
        let s = session_by_id(&sessions, id)?;
        path = s.path.clone();
        found = Some(s);
    } else {
        found = index.lookup(&path);
    }
    let missing = matches!(std::fs::metadata(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
    let mut sessions = Vec::new();
    if let Some(f) = &found {
        let live = live_for(ctx, &f.harness);
        sessions = index.resolve(std::slice::from_ref(f), &live);
    }
    let mut session;
    let mut above = Vec::new();
    if let Some(i) = session_at(&sessions, &path) {
        session = sessions[i].clone();
        above = sessions_above(&sessions, &session);
    } else if missing {
        return Err(no_transcript_file(&path));
    } else {
        session = unlisted_session(&path)?;
    }
    let mut unwritten = false;
    if missing {
        // A session is listed with its transcript's path before the file is
        // there: its harness names it first. Only an exited one's is lost.
        if session.status == discovery::STATUS_ENDED {
            anyhow::bail!(
                "no transcript at {path}: there is no such file, and its session {} has ended",
                session.session_id
            );
        }
        unwritten = true;
    }
    let reader = match harness_reader(&session.harness) {
        Some(r) => r,
        None => {
            let head = read_head(&path)?;
            let r = transcript::detect(&head);
            session.harness = r.harness().to_string();
            r
        }
    };
    Ok(TranscriptTarget {
        path,
        reader,
        session,
        above,
        unwritten,
    })
}

/// The transcript a path or a workgroup agent's name names, or "" for an
/// argument that can only be a session id (Go: transcriptPath).
fn transcript_path(ctx: &Ctx, arg: &str) -> anyhow::Result<String> {
    if arg.is_empty() {
        anyhow::bail!(
            "give an agent's name, a session id or a transcript's path (agent sessions lists the sessions)"
        );
    }
    if arg.contains('/') || arg.ends_with(".jsonl") {
        return match std::fs::metadata(arg) {
            // resolve_transcript tells a session's unwritten transcript from none
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(abs_path(arg)),
            Err(e) => Err(anyhow::Error::new(PathError::new("stat", arg, e))
                .context(format!("can't read the transcript at {arg}"))),
            Ok(info) if info.is_dir() => Err(anyhow::anyhow!(
                "{arg} is a directory: give a transcript file (agent sessions --json lists their paths)"
            )),
            Ok(_) => Ok(abs_path(arg)),
        };
    }
    let (r, remote) = super::remote::parse_target(ctx, arg)?;
    if remote {
        anyhow::bail!(
            "transcripts are read per host, and {r}'s is on {}: agent logs {r} --screen shows its screen",
            strconv::quote(&r.host)
        );
    }
    if agent_service::validate_agent_name(arg).is_err() {
        return Ok(String::new());
    }
    let svc = ctx.service()?;
    if let Some(last) = svc.transcripts(arg).last() {
        return Ok(last.path.clone());
    }
    if svc.agent(arg).is_ok() {
        anyhow::bail!(
            "agent {arg} has no transcript yet: a claude or agy agent's hooks name it at its first prompt, and other backends keep none (agent logs {arg} --terminal prints its terminal log)"
        );
    }
    Ok(String::new())
}

/// The session whose id is id, or the one session whose id starts with it
/// (Go: sessionByID).
fn session_by_id(sessions: &[Session], id: &str) -> anyhow::Result<Session> {
    let mut matches: Vec<&Session> = Vec::new();
    for s in sessions {
        if s.session_id == id {
            matches = vec![s];
            break;
        }
        if s.session_id.starts_with(id) {
            matches.push(s);
        }
    }
    match matches.len() {
        0 => anyhow::bail!(
            "no agent or session matches {}: agent fleet lists the agents, and agent sessions --json the sessions and their ids",
            strconv::quote(id)
        ),
        1 => {}
        n => {
            let ids: Vec<&str> = matches[..n.min(5)].iter().map(|s| s.session_id.as_str()).collect();
            let more = if n > 5 { format!(" and {} more", n - 5) } else { String::new() };
            anyhow::bail!(
                "{} starts the ids of {n} sessions ({}{more}): give more of the id",
                strconv::quote(id),
                ids.join(", ")
            );
        }
    }
    let s = matches[0].clone();
    if s.path.is_empty() {
        let name = s.workgroup.as_ref().map(|w| w.name.as_str()).unwrap_or("");
        anyhow::bail!(
            "session {} has no transcript yet (agent {name}'s CLI hasn't named one; agent logs {name} --terminal prints its terminal log)",
            s.session_id
        );
    }
    Ok(s)
}

/// The error for a path no file is at, and no session lists (Go:
/// noTranscriptFile).
fn no_transcript_file(path: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "no transcript at {path}: there is no such file (agent sessions lists the sessions, and agent sessions --json their paths)"
    )
}

/// Waits for a running session's transcript to be written, as tail -F does:
/// it looks for the file every poll interval, and resolves arg again every
/// status interval and once the file is there, returning the target then. It
/// ends with resolve_transcript's error once the session has exited with no
/// transcript, and with None when bctx is done or the reader has gone (Go:
/// awaitTranscript).
fn await_transcript(
    ctx: &Ctx,
    bctx: &Context,
    arg: &str,
    mut target: TranscriptTarget,
    reader_gone: Option<&ReaderGone>,
    iv: &Intervals,
) -> anyhow::Result<Option<TranscriptTarget>> {
    let mut due = Instant::now() + iv.status;
    loop {
        if bctx.sleep_or_done(iv.poll).is_some() {
            return Ok(None);
        }
        if reader_gone.is_some_and(|f| f()) {
            return Ok(None);
        }
        let missing = match std::fs::metadata(&target.path) {
            Ok(_) => false,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
            Err(e) => {
                return Err(anyhow::Error::new(PathError::new("stat", &target.path, e))
                    .context(format!("can't read the transcript {}", target.path)));
            }
        };
        if missing && Instant::now() < due {
            continue;
        }
        let next = resolve_transcript(ctx, arg)?;
        if !next.unwritten {
            return Ok(Some(next));
        }
        target = next;
        due = Instant::now() + iv.status;
    }
}

/// The index of the session whose transcript is path, or None (Go:
/// sessionAt).
pub(crate) fn session_at(sessions: &[Session], path: &str) -> Option<usize> {
    sessions
        .iter()
        .position(|s| !s.path.is_empty() && same_path(&s.path, path))
}

/// Whether a and b name the same file (Go: samePath).
pub(crate) fn same_path(a: &str, b: &str) -> bool {
    if filepath::clean(a) == filepath::clean(b) {
        return true;
    }
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(ai), Ok(bi)) => ai.dev() == bi.dev() && ai.ino() == bi.ino(),
        _ => false,
    }
}

/// The transcripts of the sessions above a subagent's, nearest first (Go:
/// sessionsAbove).
fn sessions_above(sessions: &[Session], s: &Session) -> Vec<String> {
    let mut above = Vec::new();
    let mut seen = HashSet::new();
    let mut p = s.parent_session.clone();
    while let Some(parent) = p {
        if !seen.insert(parent.session_id.clone()) {
            break;
        }
        let Some(c) = sessions
            .iter()
            .find(|c| c.harness == s.harness && c.session_id == parent.session_id && !c.path.is_empty())
        else {
            break;
        };
        above.push(c.path.clone());
        p = c.parent_session.clone();
    }
    above
}

/// The session of a transcript discovery can't read (an agy log outside a
/// conversation folder): its file, and an unknown status (Go:
/// unlistedSession).
fn unlisted_session(path: &str) -> anyhow::Result<Session> {
    let info = std::fs::metadata(path).map_err(|e| transcript_gone(path, e))?;
    let mtime = info.modified().ok().and_then(|t| Timestamp::try_from(t).ok());
    Ok(Session {
        session_id: transcript::session_id_from_path(path),
        harness: discovery::harness_of(path).to_string(),
        path: path.to_string(),
        size: info.len() as i64,
        mtime,
        status: discovery::STATUS_UNKNOWN.to_string(),
        ..Session::default()
    })
}

/// The reader of a harness's transcripts, or None (Go: harnessReader).
pub(crate) fn harness_reader(harness: &str) -> Option<&'static dyn Reader> {
    match harness {
        discovery::HARNESS_CLAUDE => Some(&transcript::Claude),
        discovery::HARNESS_AGY => Some(&transcript::Agy),
        discovery::HARNESS_KIMI => Some(&transcript::Kimi),
        _ => None,
    }
}

/// How much of a transcript read_head reads to detect its format.
pub(crate) const TRANSCRIPT_HEAD: usize = 256 << 10;

fn read_head(path: &str) -> anyhow::Result<Vec<u8>> {
    let f = std::fs::File::open(path).map_err(|e| transcript_gone(path, e))?;
    let mut head = vec![0u8; TRANSCRIPT_HEAD];
    let (n, err) = read_at_full(&f, &mut head, 0);
    if let Some(e) = err {
        return Err(anyhow::Error::new(PathError::new("read", path, e))
            .context(format!("reading the transcript {path}")));
    }
    head.truncate(n);
    Ok(head)
}

/// Go's os.File.ReadAt: reads until buf is full, the file ends (no error), or
/// a read fails (the error, with what was read).
pub(crate) fn read_at_full(f: &std::fs::File, buf: &mut [u8], off: u64) -> (usize, Option<std::io::Error>) {
    let mut n = 0;
    while n < buf.len() {
        match f.read_at(&mut buf[n..], off + n as u64) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return (n, Some(e)),
        }
    }
    (n, None)
}

/// The error for a transcript that can't be opened (Go: transcriptGone).
fn transcript_gone(path: &str, err: std::io::Error) -> anyhow::Error {
    if err.kind() == std::io::ErrorKind::NotFound {
        return anyhow::anyhow!(
            "the transcript {path} is gone (agent sessions lists the sessions there are)"
        );
    }
    anyhow::Error::new(PathError::new("open", path, err)).context(format!("can't read the transcript {path}"))
}

/// The directories agent sessions scans (Go: sessionDirs).
pub(crate) fn session_dirs(ctx: &Ctx) -> Vec<discovery::Dir> {
    let cfg = ctx.cfg();
    discovery::dirs(&discovery::Overrides {
        claude: cfg.claude_projects_dir.clone(),
        agy: cfg.agy_brain_dir.clone(),
        kimi: cfg.kimi_sessions_dir.clone(),
    })
}

/// The sessions agent sessions would list, joined to the workgroup agents,
/// reading no transcript yet (Go: sessionIndex).
pub(crate) fn session_index(ctx: &Ctx) -> anyhow::Result<Index> {
    let agents = workgroup_agents(ctx)?;
    Ok(discovery::new_index(&session_dirs(ctx), &agents))
}

/// What is running on this host, for resolving a session of harness: it asks
/// Claude Code only for a Claude session (Go: liveFor).
pub(crate) fn live_for(ctx: &Ctx, harness: &str) -> Live {
    if harness == discovery::HARNESS_CLAUDE {
        return live_now(ctx).0;
    }
    Live {
        now: Some(Timestamp::now()),
        ..Live::default()
    }
}

/// Joins sessions to the workgroup agents and sets their status, as agent
/// sessions does. It asks Claude Code what is running only when a session is
/// Claude's (Go: resolveSessions).
fn resolve_sessions(ctx: &Ctx, sessions: Vec<Session>) -> anyhow::Result<Vec<Session>> {
    let agents = workgroup_agents(ctx)?;
    let live = if sessions.iter().any(|s| s.harness == discovery::HARNESS_CLAUDE) {
        live_now(ctx).0
    } else {
        Live {
            now: Some(Timestamp::now()),
            ..Live::default()
        }
    };
    Ok(discovery::resolve(sessions, agents, live))
}

/// What the harnesses say is running on this host now. The error says why
/// Claude's sessions are missing from it (Go: liveNow).
pub(crate) fn live_now(ctx: &Ctx) -> (Live, Option<anyhow::Error>) {
    let mut live = Live {
        now: Some(Timestamp::now()),
        reports: HashMap::new(),
        claude: None,
    };
    if let Ok(svc) = ctx.service()
        && let Ok(reports) = svc.session_reports()
    {
        for (id, r) in reports {
            live.reports.insert(
                id,
                Report {
                    status: r.status,
                    end_reason: r.end_reason,
                    at: utc_or_none(&r.at),
                },
            );
        }
    }
    match claude_sessions(ctx) {
        Err(e) => (live, Some(e)),
        Ok(statuses) => {
            live.claude = Some(statuses.into_iter().map(|(id, st)| (id, st.to_string())).collect());
            (live, None)
        }
    }
}

/// t in UTC, or None for Go's zero time.
pub(crate) fn utc_or_none(t: &Time) -> Option<Timestamp> {
    if t.is_zero() {
        None
    } else {
        Some(t.timestamp())
    }
}

/// What agent transcript's flags choose (Go: streamOptions).
#[derive(Clone, Default)]
pub(crate) struct StreamOptions {
    /// from and until bound the window: the lines after the one at from (-1:
    /// all) and before until (-1: no end).
    pub from: i64,
    pub until: i64,
    pub follow: bool,
    pub requests: bool,
    /// Reports whether the stream's reader has closed its end, so --follow
    /// ends while it has nothing to write; None if that can't be told.
    pub reader_gone: Option<ReaderGone>,
    pub intervals: Intervals,
    /// Which events, and how much of a tool's result, it writes.
    pub shape: Shape,
}

/// What --talk, --results, --scrub, and bounded RPC shaping leave out of the stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    /// Only prompts, replies and tool calls.
    pub talk: bool,
    pub results: Results,
    /// Scrub each event (logs::redact_event).
    pub scrub: bool,
    /// Bounded RPC shape (`OP_TRANSCRIPT` / `control.sock`): drops request
    /// blobs and `tool.result.structured`, and caps tool text/JSON fields at
    /// `MAX_RPC_TOOL_BYTES`. Local CLI commands leave this `false`.
    pub rpc_bounded: bool,
}

/// How much of a tool's result an event carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Results {
    /// Its text and the harness's structured copy, as the transcript has them.
    #[default]
    Whole,
    /// Its text, or the structured copy when there is no text: each result
    /// once.
    Once,
    /// Its status only.
    None,
}

impl Results {
    /// --results' value; --talk alone means none.
    pub(crate) fn parse(v: &str, talk_default: bool) -> anyhow::Result<Results> {
        Self::parse_with_label(v, talk_default, "--results")
    }

    /// Parses a results retention value using `label` in error messages so RPC
    /// handlers report RPC field names rather than CLI flags.
    pub(crate) fn parse_with_label(v: &str, talk_default: bool, label: &str) -> anyhow::Result<Results> {
        if talk_default {
            return Ok(Results::None);
        }
        match v {
            "whole" => Ok(Results::Whole),
            "once" => Ok(Results::Once),
            "none" => Ok(Results::None),
            _ => anyhow::bail!("{label} {}: give whole, once or none", strconv::quote(v)),
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Results::Whole => "whole",
            Results::Once => "once",
            Results::None => "none",
        }
    }
}

impl Shape {
    /// e as the stream writes it, or None for an event it leaves out.
    pub(crate) fn apply(&self, mut e: Event) -> Option<Event> {
        if self.talk && e.prompt.is_none() && e.say.is_none() && e.tool.is_none() {
            return None;
        }
        if self.rpc_bounded {
            // OP_TRANSCRIPT never serves request blobs or `tool.result.structured`.
            // Drop them before redaction to avoid spending work on discarded blobs.
            if e.kind == transcript::KIND_REQUEST || e.request.is_some() {
                return None;
            }
            if let Some(r) = e.tool.as_mut().and_then(|t| t.result.as_mut()) {
                r.structured = None;
            }
        }
        if self.scrub {
            super::logs::redact_event(&mut e);
        }
        if self.talk
            && let Some(t) = &mut e.tool
        {
            // A call in one line: what it was about, not all it was sent.
            t.input = None;
        }
        if let Some(r) = e.tool.as_mut().and_then(|t| t.result.as_mut()) {
            match self.results {
                Results::Whole => {}
                Results::Once => {
                    if !r.output.is_empty() {
                        r.structured = None;
                    }
                }
                Results::None => {
                    r.output.clear();
                    r.structured = None;
                }
            }
        }
        if self.rpc_bounded {
            bound_rpc_event(&mut e);
        }
        Some(e)
    }
}

/// How many of the last bytes read --follow keeps, to tell a transcript
/// rewritten in place (truncated and grown again between two polls) from one
/// that grew.
pub(crate) const TRANSCRIPT_TAIL: usize = 64;

/// Writes one transcript's event stream (Go: transcriptStream).
struct TranscriptStream<'a, 'w> {
    opts: &'a StreamOptions,
    ctx: &'a Ctx,
    target: &'a TranscriptTarget,
    f: std::fs::File,
    p: Parser,
    finals: Finals,
    w: BufWriter<&'w mut dyn Write>,
    buf: Vec<u8>,
    /// The bytes read but not yet parsed, a line not yet whole; it starts at
    /// p.pos().at. tail holds the last bytes read.
    pending: Vec<u8>,
    tail: Vec<u8>,
    /// The session as the stream knows it, and written what the last session
    /// line said of it (session_meta).
    session: Session,
    written: String,
    /// The turn of the latest event, and turn_at when its first event
    /// happened.
    turn: Option<TurnRef>,
    turn_at: Option<Timestamp>,
    /// The workgroup agent of this store that owns the session, or "". For a
    /// Claude agent, its Stop replies are sent provisionally; stop_at is when
    /// the latest one looked at was stored.
    owner: String,
    stop_at: Time,
    /// With --until, window holds the window's events until the read has gone
    /// on to the transcript's end, and dead the ids a rewind abandoned there:
    /// the window's events of a branch abandoned past its end are sent
    /// abandoned (docs/EVENTS.md, --until).
    window: Vec<Event>,
    dead: Option<HashSet<String>>,
}

/// Writes target's event stream to out: the session line, the events in the
/// window, and with follow, what the transcript appends until bctx is done
/// (Go: streamTranscript).
pub(crate) fn stream_transcript(
    ctx: &Ctx,
    bctx: &Context,
    target: &TranscriptTarget,
    out: &mut dyn Write,
    opts: &StreamOptions,
) -> anyhow::Result<()> {
    let f = std::fs::File::open(&target.path).map_err(|e| transcript_gone(&target.path, e))?;
    let mut popts = transcript::file_options(target.reader.harness(), &target.path);
    popts.requests = opts.requests;
    let p = target.reader.new_parser(popts);
    let mut owner = String::new();
    if let Some(g) = &target.session.workgroup
        && same_path(&g.store, &ctx.data_dir())
    {
        owner = g.name.clone();
    }

    // The initial read ends where the session line says the transcript ends.
    let mut end = target.session.size;
    if let Ok(info) = f.metadata()
        && (end <= 0 || end > info.len() as i64)
    {
        end = info.len() as i64;
    }
    check_parseable(&f, end).map_err(|e| {
        anyhow::anyhow!(
            "the transcript {} is not one agent sessions can read: {e:#}",
            target.path
        )
    })?;
    check_line_start(&f, opts.from, end)?;

    let mut s = TranscriptStream {
        opts,
        ctx,
        target,
        f,
        p,
        finals: Finals::new(),
        w: BufWriter::with_capacity(64 << 10, out),
        buf: vec![0u8; 1 << 20],
        pending: Vec::new(),
        tail: Vec::new(),
        session: target.session.clone(),
        written: String::new(),
        turn: None,
        turn_at: None,
        owner,
        stop_at: Time::zero(),
        window: Vec::new(),
        dead: None,
    };
    s.session.size = end;
    s.write_session()?;
    if opts.until >= 0 {
        s.dead = Some(HashSet::new()); // read on past the window, for its abandoned events
    }
    s.read(end)?;
    s.flush_window()?;
    if opts.until < 0 {
        // The opening line has what agent sessions read of the transcript's
        // head and tail; the parser has read every line.
        s.take_meta();
        s.write_session_if_changed()?;
        s.provisional()?;
    }
    s.w.flush()?;
    if !opts.follow {
        return Ok(());
    }
    s.follow(bctx)
}

impl TranscriptStream<'_, '_> {
    /// Writes the session line (Go: writeSession).
    fn write_session(&mut self) -> anyhow::Result<()> {
        self.written = session_meta(&self.session);
        let line = if self.opts.shape.scrub {
            let mut session = self.session.clone();
            session.title = super::logs::redact_line(&session.title);
            typed_json_line("session", &session)?
        } else {
            typed_json_line("session", &self.session)?
        };
        self.w.write_all(line.as_bytes())?;
        Ok(())
    }

    /// Writes the session line if anything but the session's size and times
    /// changed since the last one (Go: writeSessionIfChanged).
    fn write_session_if_changed(&mut self) -> anyhow::Result<()> {
        if session_meta(&self.session) == self.written {
            return Ok(());
        }
        self.write_session()
    }

    /// Takes what the session says about itself from the stream's own parser,
    /// which has read every line where agent sessions reads a transcript's head
    /// and tail: a value it found replaces the session's, and a known value
    /// never becomes empty (Go: takeMeta).
    fn take_meta(&mut self) {
        let m = self.p.session();
        let s = &mut self.session;
        for (field, v) in [
            (&mut s.cwd, m.cwd),
            (&mut s.project, m.project),
            (&mut s.title, m.title),
            (&mut s.agent_name, m.agent_name),
            (&mut s.model, m.model),
            (&mut s.version, m.version),
            (&mut s.git_branch, m.git_branch),
            (&mut s.continued_in, m.continued_in),
        ] {
            if !v.is_empty() {
                *field = v;
            }
        }
    }

    /// Parses the transcript up to end, past a --until too (flush_window), and
    /// writes the events in the window (Go: read).
    fn read(&mut self, end: i64) -> anyhow::Result<()> {
        let mut off = self.read_to();
        while off < end {
            let want = (self.buf.len() as i64).min(end - off) as usize;
            let (n, err) = read_at_full(&self.f, &mut self.buf[..want], off as u64);
            off += n as i64;
            self.pending.extend_from_slice(&self.buf[..n]);
            self.tail.extend_from_slice(&self.buf[n.saturating_sub(TRANSCRIPT_TAIL)..n]);
            let drop = self.tail.len().saturating_sub(TRANSCRIPT_TAIL);
            self.tail.drain(..drop);
            let start = self.p.pos().at;
            let events = self.p.feed(&self.pending);
            for e in events {
                self.emit(e)?;
            }
            let consumed = (self.p.pos().at - start) as usize;
            self.pending.drain(..consumed);
            if let Some(e) = err {
                return Err(anyhow::Error::new(PathError::new("read", &self.target.path, e))
                    .context(format!("reading the transcript {}", self.target.path)));
            }
            if n == 0 {
                break;
            }
        }
        Ok(())
    }

    /// How far the stream has read the transcript: its whole lines, and a last
    /// line not yet whole (Go: readTo).
    fn read_to(&self) -> i64 {
        self.p.pos().at + self.pending.len() as i64
    }

    /// Writes a --until window's events, once the read has gone on, silently,
    /// to the transcript's end: those of a branch a later prompt abandoned,
    /// abandoned, as a whole read's fold (transcript::latest) has them.
    /// Nothing past the window is sent (Go: flushWindow).
    fn flush_window(&mut self) -> anyhow::Result<()> {
        for mut e in std::mem::take(&mut self.window) {
            e.abandoned = e.abandoned || self.dead.as_ref().is_some_and(|d| d.contains(&e.id));
            self.write_event(e)?;
        }
        Ok(())
    }

    /// Writes an event line, shaped by --talk and --results.
    fn write_event(&mut self, e: Event) -> anyhow::Result<()> {
        let Some(e) = self.opts.shape.apply(e) else { return Ok(()) };
        let line = typed_json_line("event", &e)?;
        self.w.write_all(line.as_bytes())?;
        Ok(())
    }

    /// Writes one event of the transcript's, if its line is in the window.
    /// Every event goes through Finals and the turn, so what the window holds
    /// is merged and turned as a whole read's is (Go: emit).
    fn emit(&mut self, e: Event) -> anyhow::Result<()> {
        let e = self.finals.merge(e);
        if e.kind != transcript::KIND_REQUEST
            && let Some(turn) = &e.turn
            && self.turn.as_ref().is_none_or(|t| t.id != turn.id)
        {
            self.turn = Some(turn.clone());
            self.turn_at = e.time();
        }
        if e.abandoned
            && let Some(dead) = &mut self.dead
        {
            dead.insert(e.id.clone());
        }
        if (self.opts.from >= 0 && e.at <= self.opts.from) || (self.opts.until >= 0 && e.at >= self.opts.until) {
            return Ok(());
        }
        if self.opts.until >= 0 {
            self.window.push(e);
            return Ok(());
        }
        self.write_event(e)
    }

    /// Writes the closing reply of the turn the transcript is in, if the
    /// agent's Stop hook has reported it and the transcript doesn't hold it
    /// yet. The hook stores it as the agent's _result; a new turn, and a Stop
    /// that delivers held messages (the turn goes on), empty it (Go:
    /// provisional).
    fn provisional(&mut self) -> anyhow::Result<()> {
        if self.owner.is_empty() || self.target.session.harness != discovery::HARNESS_CLAUDE {
            return Ok(());
        }
        let Some(turn) = self.turn.clone() else { return Ok(()) };
        let Ok(store) = self.ctx.store() else { return Ok(()) };
        let Ok(entries) = store.list_state(&self.owner) else {
            return Ok(()); // the next poll asks again
        };
        let mut result = None;
        let mut current = false;
        for e in entries {
            if e.key == STATE_KEY_RESULT {
                result = Some(e);
            } else if e.key == STATE_KEY_TRANSCRIPT {
                current = same_path(&e.value, &self.target.path);
            }
        }
        let Some(result) = result else { return Ok(()) };
        if result.value.is_empty() || !current || !result.updated_at.after(&self.stop_at) {
            return Ok(());
        }
        self.stop_at = result.updated_at;
        if let Some(turn_at) = self.turn_at
            && result.updated_at.timestamp() < turn_at
        {
            return Ok(()); // an earlier turn's
        }
        let pos = self.p.pos();
        let ts = result.updated_at.utc().format_rfc3339_nano();
        let Some(mut e) = self.finals.provisional(&turn.id, &result.value, &ts, pos) else {
            return Ok(());
        };
        // Not the transcript's: it shares the seq of the event that comes next.
        e.seq = pos.seq;
        self.write_event(e)
    }

    /// Writes what the transcript appends, and the session line again when the
    /// session changes, until bctx is done or the reader has gone.
    ///
    /// Status comes from checks that run beside the poll, one at a time, so a
    /// slow one never holds it up. A full check resolves the session as agent
    /// sessions does (every store, and the session registry for Claude): every
    /// status interval, the wait doubling up to the most while the transcript
    /// doesn't grow. For a session an agent of this store owns, a report check
    /// reads that agent's record and last report from the store alone, every
    /// session interval, and counts only when the agent has reported since: so
    /// a status the full check reconciled with the harness isn't undone by a
    /// report it already weighed (Go: follow).
    fn follow(&mut self, bctx: &Context) -> anyhow::Result<()> {
        let iv = self.opts.intervals;
        let now = Instant::now();
        let (mut wait, mut full_due, mut report_due) = (iv.status, now + iv.status, now + iv.session);
        // The owner's last report the session's status reflects.
        let mut reported: Option<Timestamp> = None;
        if !self.owner.is_empty()
            && let Ok(store) = self.ctx.store()
            && let Some(a) = own_agent(store, self.ctx, &self.owner, self.own_history())
        {
            reported = a.status_at;
        }
        let mut grown = self.read_to(); // how far the transcript had grown at the last full check
        let mut checking: Option<mpsc::Receiver<StatusCheck>> = None;
        let res = (|| -> anyhow::Result<()> {
            loop {
                if bctx.sleep_or_done(iv.poll).is_some() {
                    return Ok(());
                }
                let done = checking.as_ref().and_then(|rx| rx.try_recv().ok());
                if let Some(c) = done {
                    checking = None;
                    let mut ok = c.ok;
                    if c.full {
                        wait = iv.status;
                        if self.read_to() == grown {
                            wait = (2 * c.wait).min(iv.status_max);
                        }
                        grown = self.read_to();
                        full_due = Instant::now() + wait;
                    } else {
                        report_due = Instant::now() + iv.session;
                        ok = ok && after(c.reported, reported);
                    }
                    if after(c.reported, reported) {
                        reported = c.reported;
                    }
                    if ok {
                        self.session.status = c.status;
                        self.session.status_at = c.status_at;
                    }
                } else {
                    if self.opts.reader_gone.as_ref().is_some_and(|f| f()) {
                        return Ok(());
                    }
                    self.poll()?;
                    if checking.is_none() {
                        let now = Instant::now();
                        if now >= full_due {
                            checking = Some(self.start_check(true, wait)?);
                        } else if !self.owner.is_empty() && now >= report_due {
                            checking = Some(self.start_check(false, Duration::ZERO)?);
                        }
                    }
                }
                self.session.size = self.read_to();
                self.write_session_if_changed()?;
                self.w.flush()?;
            }
        })();
        // A check is finished before the stream returns, so none outlives it.
        if let Some(rx) = checking {
            let _ = rx.recv();
        }
        res
    }

    /// Reads what the transcript appended since the last poll, once it has
    /// checked the file is still the one the stream has read: not removed,
    /// replaced, or rewritten in place (Go: poll).
    fn poll(&mut self) -> anyhow::Result<()> {
        let path = &self.target.path;
        let info = match std::fs::metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                anyhow::bail!("the transcript {path} was removed: the stream ends here");
            }
            Err(e) => {
                return Err(anyhow::Error::new(PathError::new("stat", path, e))
                    .context(format!("reading the transcript {path}")));
            }
            Ok(info) => info,
        };
        match self.f.metadata() {
            Ok(open) if open.dev() == info.dev() && open.ino() == info.ino() => {}
            _ => anyhow::bail!(
                "the transcript {path} was replaced by another file: the stream ends here; run agent transcript again to read the new one"
            ),
        }
        let read_to = self.read_to();
        let shrank = |size: u64| {
            anyhow::anyhow!(
                "the transcript {path} shrank from {read_to} to {size} bytes: it was rewritten, so the events sent may no longer match it; run agent transcript again"
            )
        };
        if (info.len() as i64) < read_to {
            return Err(shrank(info.len()));
        }
        if self.rewritten() {
            // It may have shrunk since the stat above: say so if it did.
            if let Ok(now) = self.f.metadata()
                && (now.len() as i64) < read_to
            {
                return Err(shrank(now.len()));
            }
            anyhow::bail!(
                "the transcript {path} was rewritten: the bytes the stream read last are no longer there, so the events sent may no longer match it; run agent transcript again"
            );
        }
        self.read(info.len() as i64)?;
        self.session.mtime = info.modified().ok().and_then(|t| Timestamp::try_from(t).ok());
        self.take_meta();
        self.provisional()
    }

    /// Whether the last bytes the stream read have changed: the file was
    /// truncated and grew again between two polls (Go: rewritten).
    fn rewritten(&self) -> bool {
        let mut got = vec![0u8; self.tail.len()];
        let off = self.read_to() - self.tail.len() as i64;
        let (n, _) = read_at_full(&self.f, &mut got, off.max(0) as u64);
        n != got.len() || got != self.tail
    }

    /// The transcript, for an owner's report check: the agent's earlier
    /// session if it has moved on to another (/clear, a respawn). A subagent's
    /// session belongs to its parent's instead (Go: ownHistory).
    fn own_history(&self) -> Vec<String> {
        if self.target.session.parent_session.is_some() {
            return Vec::new();
        }
        vec![self.target.path.clone()]
    }

    /// Starts a status check, full or of the owner's report, and returns where
    /// its result arrives. It reads nothing the stream changes (Go:
    /// startCheck).
    fn start_check(&self, full: bool, wait: Duration) -> anyhow::Result<mpsc::Receiver<StatusCheck>> {
        let (tx, rx) = mpsc::channel();
        let share: CtxShare = self.ctx.share()?;
        let path = self.target.path.clone();
        let above = self.target.above.clone();
        let owner = self.owner.clone();
        let history = self.own_history();
        std::thread::spawn(move || {
            let ctx = share.quiet_ctx();
            let _ = tx.send(status_check(&ctx, full, wait, &path, &above, &owner, history));
        });
        Ok(rx)
    }
}

/// a after b, where None is Go's zero time.
fn after(a: Option<Timestamp>, b: Option<Timestamp>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        _ => false,
    }
}

/// What a status check found: the session's status and when it was set (ok
/// false if it couldn't be told), and the owner's last report at the time (Go:
/// statusCheck).
struct StatusCheck {
    full: bool,
    /// A full check's wait before it.
    wait: Duration,
    ok: bool,
    status: String,
    status_at: Option<Timestamp>,
    reported: Option<Timestamp>,
}

/// The body of start_check's thread.
fn status_check(
    ctx: &Ctx,
    full: bool,
    wait: Duration,
    path: &str,
    above: &[String],
    owner: &str,
    history: Vec<String>,
) -> StatusCheck {
    let mut check = StatusCheck {
        full,
        wait,
        ok: false,
        status: String::new(),
        status_at: None,
        reported: None,
    };
    let mut agents = Vec::new();
    if !owner.is_empty() {
        let Ok(store) = ctx.store() else { return check };
        let Some(a) = own_agent(store, ctx, owner, history) else {
            return check;
        };
        check.reported = a.status_at;
        agents.push(a);
    }
    let probed: Vec<Session> = std::iter::once(path.to_string())
        .chain(above.iter().cloned())
        .filter_map(|p| discovery::probe(&p))
        .collect();
    let sessions = if full {
        match resolve_sessions(ctx, probed) {
            Ok(s) => s,
            Err(_) => return check,
        }
    } else {
        discovery::resolve(
            probed,
            agents,
            Live {
                now: Some(Timestamp::now()),
                ..Live::default()
            },
        )
    };
    if let Some(i) = session_at(&sessions, path) {
        check.ok = true;
        check.status = sessions[i].status.clone();
        check.status_at = sessions[i].status_at;
    }
    check
}

/// The named agent of this store as the status rule (discovery::resolve)
/// needs it, read from the store alone, as export reads it: its record, and
/// the state its last report wrote. With no record it has departed. history is
/// the transcripts its name used. None if the store can't be read (Go:
/// ownAgent).
fn own_agent(st: &Store, ctx: &Ctx, name: &str, history: Vec<String>) -> Option<DiscoveryAgent> {
    let cfg = ctx.cfg();
    let mut a = DiscoveryAgent {
        name: name.to_string(),
        store: filepath::dir(&cfg.database_path),
        host: cfg.host.clone(),
        history,
        ..DiscoveryAgent::default()
    };
    let rec = st.get_agent(name).ok()?;
    let Some(rec) = rec else { return Some(a) };
    a.live = true;
    a.parent = rec.spawned_by;
    a.backend = rec.backend;
    a.created_at = utc_or_none(&rec.created_at);
    let entries = st.list_state(name).ok()?;
    for e in entries {
        match e.key.as_str() {
            STATE_KEY_STATUS => {
                a.status = e.value;
                a.status_at = utc_or_none(&e.updated_at);
            }
            STATE_KEY_EVENT => a.event = e.value,
            STATE_KEY_SESSION_ID => a.session_id = e.value,
            STATE_KEY_TRANSCRIPT => a.transcript = e.value,
            _ => {}
        }
    }
    Some(a)
}

/// What a session line says, but for the size and times that change with
/// every write (Go: sessionMeta).
fn session_meta(s: &Session) -> String {
    let mut s = s.clone();
    s.size = 0;
    s.mtime = None;
    s.status_at = None;
    serde_json::to_string(&s).unwrap_or_default()
}

/// An error unless the whole lines of the transcript's head (the first end
/// bytes, at most TRANSCRIPT_HEAD of them) hold a JSON object: no transcript
/// format any reader knows (Go: checkParseable).
pub(crate) fn check_parseable(f: &std::fs::File, end: i64) -> anyhow::Result<()> {
    let mut head = vec![0u8; (end.max(0) as usize).min(TRANSCRIPT_HEAD)];
    let (n, err) = read_at_full(f, &mut head, 0);
    if let Some(e) = err {
        return Err(e.into());
    }
    let head = &head[..n];
    let whole = head.iter().rposition(|&b| b == b'\n').unwrap_or(0);
    let mut lines = 0;
    for line in head[..whole].split(|&b| b == b'\n') {
        let line = line.trim_ascii();
        if line.is_empty() {
            continue;
        }
        if line[0] == b'{' {
            return Ok(());
        }
        lines += 1;
    }
    if lines > 0 {
        anyhow::bail!("none of its first {lines} lines is a JSON object");
    }
    Ok(())
}

/// An error unless from is -1 or the start of a whole line of the
/// transcript's first end bytes, as --from needs (Go: checkLineStart).
fn check_line_start(f: &std::fs::File, from: i64, end: i64) -> anyhow::Result<()> {
    check_line_start_with(f, from, end, "--from", None)
}

/// Validates `from` as a whole-line start inside `[0, end)`, using `label` in
/// error messages and checking `cancel` during the newline scan.
pub(crate) fn check_line_start_with(
    f: &std::fs::File,
    from: i64,
    end: i64,
    label: &str,
    cancel: Option<&Context>,
) -> anyhow::Result<()> {
    if from < 0 {
        return Ok(());
    }
    if from >= end {
        anyhow::bail!(
            "{label} {from} is past the transcript's end ({end} bytes): give the at of an event it sent"
        );
    }
    if from > 0 {
        let mut b = [0u8; 1];
        let (n, err) = read_at_full(f, &mut b, (from - 1) as u64);
        if let Some(e) = err {
            return Err(anyhow::Error::new(e).context("reading the transcript"));
        }
        if n == 0 {
            return Err(anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::UnexpectedEof))
                .context("reading the transcript"));
        }
        if b[0] != b'\n' {
            anyhow::bail!(
                "{label} {from} is not the start of a line of the transcript: give the at of an event it sent"
            );
        }
    }
    let mut buf = vec![0u8; 64 << 10];
    let mut off = from;
    while off < end {
        if let Some(c) = cancel
            && let Some(err) = c.err()
        {
            return Err(err.into());
        }
        let want = (buf.len() as i64).min(end - off) as usize;
        let (n, err) = read_at_full(f, &mut buf[..want], off as u64);
        if buf[..n].contains(&b'\n') {
            return Ok(());
        }
        off += n as i64;
        if let Some(e) = err {
            return Err(anyhow::Error::new(e).context("reading the transcript"));
        }
        if n == 0 {
            break;
        }
    }
    anyhow::bail!("{label} {from}: the line there has no end yet; resume from an earlier event's at")
}

/// Turns SIGINT and SIGTERM into a cancelled Context while it is held, as
/// Go's signal.NotifyContext does; dropping it restores what was there.
pub(crate) struct Interrupt {
    old: [(libc::c_int, libc::sigaction); 2],
    stop: Arc<std::sync::atomic::AtomicBool>,
    watcher: Option<std::thread::JoinHandle<()>>,
}

static INTERRUPTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

extern "C" fn on_interrupt(_: libc::c_int) {
    INTERRUPTED.store(true, std::sync::atomic::Ordering::SeqCst);
}

impl Interrupt {
    /// Cancels through cancel when SIGINT or SIGTERM arrives.
    pub(crate) fn notify(cancel: agent_bus::CancelFn) -> Interrupt {
        use std::sync::atomic::Ordering;
        INTERRUPTED.store(false, Ordering::SeqCst);
        let mut old = [(libc::SIGINT, unsafe { std::mem::zeroed::<libc::sigaction>() }), (libc::SIGTERM, unsafe {
            std::mem::zeroed::<libc::sigaction>()
        })];
        for (sig, prev) in old.iter_mut() {
            // SAFETY: a plain sigaction call with a handler that only stores to
            // an atomic, which is async-signal-safe.
            unsafe {
                let mut act: libc::sigaction = std::mem::zeroed();
                act.sa_sigaction = on_interrupt as *const () as usize;
                act.sa_flags = libc::SA_RESTART;
                libc::sigemptyset(&mut act.sa_mask);
                libc::sigaction(*sig, &act, prev);
            }
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watching = Arc::clone(&stop);
        let watcher = std::thread::spawn(move || {
            while !watching.load(Ordering::SeqCst) {
                if INTERRUPTED.load(Ordering::SeqCst) {
                    cancel.cancel();
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        Interrupt {
            old,
            stop,
            watcher: Some(watcher),
        }
    }
}

impl Drop for Interrupt {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(w) = self.watcher.take() {
            let _ = w.join();
        }
        for (sig, prev) in &self.old {
            // SAFETY: restores the action saved in notify.
            unsafe {
                libc::sigaction(*sig, prev, std::ptr::null_mut());
            }
        }
    }
}

/// Headroom reserved for the enclosing `RPCResponse` envelope
/// (`{"ok":true,"data":...}`) so the full bus message stays within
/// `MAX_TRANSCRIPT_REPLY` (matches `serve_logs`).
pub(crate) const RPC_WRAPPER_RESERVE: usize = 256;

/// Maximum raw byte length of one JSONL line buffered on the `OP_TRANSCRIPT`
/// serve path. Longer lines are discarded up to their terminating `\n` without
/// buffering or parsing and replaced by a byte-count marker at that `at`.
pub(crate) const MAX_SERVE_LINE_BYTES: usize = 8 << 20;

/// Chunk size (64 KiB) used for bounded backward scanning on `tail: true`
/// transcript reads and streams (never reading from byte 0 to find the tail).
pub(crate) const TAIL_SCAN_CHUNK: usize = 64 << 10;

/// Maximum raw bytes scanned backwards in a single `tail: true` request before
/// returning a bounded page with `has_earlier: true` so backward paging always
/// makes progress without unbounded I/O (e.g. multi-MB filtered regions).
pub(crate) const MAX_TAIL_SCAN_BYTES: usize = 16 << 20;

/// Default initial tail budget (`256 KiB`) for `stream.sock` `tail: true`
/// when `TranscriptStreamStart::max_bytes` is `0`.
pub(crate) const DEFAULT_STREAM_TAIL_BYTES: usize = 256 << 10;

/// Maximum number of parser checkpoints kept in memory across active
/// `OP_TRANSCRIPT` readers (LRU eviction; lock never held across I/O; no idle
/// TTL / no timers).
const MAX_CHECKPOINTS: usize = 16;

/// Maximum total estimated heap bytes pinned across `TRANSCRIPT_CHECKPOINTS`
/// (LRU eviction by byte budget as well as slot count).
const MAX_CHECKPOINT_CACHE_BYTES: usize = 16 << 20;

/// How many leading bytes of a transcript each checkpoint samples alongside
/// `TRANSCRIPT_TAIL` (64 bytes). Checkpoints assume append-only harness logs
/// and detect mutations by `(dev, ino)`, size, head, and tail only.
pub(crate) const TRANSCRIPT_HEAD_SAMPLE: usize = 64;

/// Maximum number of event IDs listed inline on a line-collapse marker before
/// switching to `omitted_first_id` / `omitted_last_id`.
const MAX_OMITTED_LINE_IDS: usize = 32;

/// Maximum serialized byte size of individual tool/system payload fields
/// (`tool.result.output`, `tool.input`, `tool.detail`, `tool.file.text`,
/// `tool.meta`, and `system.data`) on the bounded `OP_TRANSCRIPT` /
/// `control.sock` RPC shape. Larger fields are truncated with a
/// `"... [truncated N bytes]"` note so any missed image shape can at worst
/// produce a small fragment.
pub(crate) const MAX_RPC_TOOL_BYTES: usize = 8 << 10;

/// Maximum 0-based Stop index accepted in a provisional cursor token.
const MAX_PROVISIONAL_STOP_INDEX: usize = 10_000;

/// Domain separation prefix for `session_token` HMAC-SHA256 cursor tags.
const CURSOR_MAC_DOMAIN: &[u8] = b"rmux-transcript-cursor-v1\0";

/// Ephemeral per-process 256-bit key authenticating `session_token` provisional
/// cursors so callers cannot forge `Finals` / `stop_at` state.
static CURSOR_MAC_KEY: LazyLock<[u8; 32]> = LazyLock::new(generate_cursor_mac_key);

fn generate_cursor_mac_key() -> [u8; 32] {
    use std::io::Read;
    let mut key = [0u8; 32];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut key))
        .is_ok()
    {
        return key;
    }
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(uuid::Uuid::new_v4().as_bytes());
    h.update(uuid::Uuid::new_v4().as_bytes());
    key.copy_from_slice(&h.finalize());
    key
}

fn hmac_sha256_tag64(key: &[u8; 32], file_gen: &str, cursor_body: &str) -> u64 {
    use sha2::{Digest, Sha256};
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..key.len() {
        ipad[i] ^= key[i];
        opad[i] ^= key[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(CURSOR_MAC_DOMAIN);
    inner.update(file_gen.as_bytes());
    inner.update(b"\0");
    inner.update(cursor_body.as_bytes());
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let mac = outer.finalize();
    u64::from_be_bytes(mac[..8].try_into().expect("sha256 digest is 32 bytes"))
}

/// Truncates `s` on a UTF-8 char boundary so the result (including the
/// `"\n... [truncated N bytes]"` footer) fits within `max_bytes`.
fn cap_utf8_str(s: &str, max_bytes: usize) -> Option<String> {
    if s.len() <= max_bytes {
        return None;
    }
    let mut keep = max_bytes;
    for _ in 0..4 {
        let omitted = s.len().saturating_sub(keep);
        let suffix_len = format!("\n... [truncated {omitted} bytes]").len();
        let budget = max_bytes.saturating_sub(suffix_len);
        let next_keep = s.floor_char_boundary(budget);
        if next_keep == keep {
            break;
        }
        keep = next_keep;
    }
    let omitted = s.len().saturating_sub(keep);
    Some(format!("{}\n... [truncated {omitted} bytes]", &s[..keep]))
}

fn cap_utf8_in_place(s: &mut String, max_bytes: usize) {
    if let Some(capped) = cap_utf8_str(s, max_bytes) {
        *s = capped;
    }
}

fn cap_json_strings(v: &mut serde_json::Value, per_string_cap: usize) {
    match v {
        serde_json::Value::String(s) => cap_utf8_in_place(s, per_string_cap),
        serde_json::Value::Array(arr) => {
            for item in arr {
                cap_json_strings(item, per_string_cap);
            }
        }
        serde_json::Value::Object(map) => {
            for val in map.values_mut() {
                cap_json_strings(val, per_string_cap);
            }
        }
        _ => {}
    }
}

fn capped_json_fallback(src: &str, orig_len: usize, max_bytes: usize) -> transcript::RawJson {
    let mut preview_budget = (max_bytes / 2).min(src.len());
    loop {
        let keep = src.floor_char_boundary(preview_budget);
        let omitted = orig_len.saturating_sub(keep);
        let preview = format!("{}\n... [truncated {omitted} bytes]", &src[..keep]);
        let obj = serde_json::json!({
            "_truncated": true,
            "_omitted_bytes": omitted,
            "preview": preview,
        });
        if let Ok(s) = serde_json::to_string(&obj)
            && s.len() <= max_bytes
            && let Ok(raw) = transcript::RawJson::from_json_string(s)
        {
            return raw;
        }
        if preview_budget == 0 {
            let minimal = serde_json::json!({
                "_truncated": true,
                "_omitted_bytes": orig_len,
            })
            .to_string();
            return transcript::RawJson::from_json_string(minimal)
                .expect("valid minimal truncation json");
        }
        preview_budget /= 2;
    }
}

/// Bounds an arbitrary `RawJson` field (e.g., `tool.input` or `system.data`) to
/// `<= max_bytes`, preserving structured JSON keys whenever capping string
/// leaves brings the object within budget, and otherwise returning a compact
/// truncation summary object.
fn cap_rpc_json_field(raw: transcript::RawJson, max_bytes: usize) -> transcript::RawJson {
    let src = raw.as_str();
    if src.len() <= max_bytes {
        return raw;
    }
    let orig_len = src.len();
    if let Ok(orig_val) = serde_json::from_str::<serde_json::Value>(src) {
        for str_cap in [(max_bytes / 2).max(256), (max_bytes / 4).max(128)] {
            let mut candidate = orig_val.clone();
            cap_json_strings(&mut candidate, str_cap);
            if let Ok(compact) = serde_json::to_string(&candidate)
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
    }
    capped_json_fallback(src, orig_len, max_bytes)
}

/// Bounds `tool.meta` to `<= max_bytes`. For large `Edit` diffs where
/// `meta.patch` pushes `meta` over budget, strips `patch` (and `ranges` if
/// still oversized) while preserving numeric summary fields (`added`,
/// `removed`, `lines`, etc.) so wall badges remain intact.
fn cap_rpc_meta_field(raw: transcript::RawJson, max_bytes: usize) -> transcript::RawJson {
    let src = raw.as_str();
    if src.len() <= max_bytes {
        return raw;
    }
    if let Ok(serde_json::Value::Object(mut map)) = serde_json::from_str::<serde_json::Value>(src) {
        if let Some(patch) = map.remove("patch") {
            let patch_bytes = serde_json::to_string(&patch).map_or(0, |s| s.len());
            map.insert("patch_truncated".into(), serde_json::Value::Bool(true));
            map.insert("patch_omitted_bytes".into(), serde_json::json!(patch_bytes));
            if let Ok(compact) = serde_json::to_string(&serde_json::Value::Object(map.clone()))
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
        if map.remove("ranges").is_some() {
            map.insert("ranges_truncated".into(), serde_json::Value::Bool(true));
            if let Ok(compact) = serde_json::to_string(&serde_json::Value::Object(map))
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
    }
    cap_rpc_json_field(raw, max_bytes)
}

/// Applies the bounded RPC shape to an already-scrubbed event: drops request
/// blobs and `tool.result.structured`, and caps tool inputs, outputs,
/// `detail`, `file.text`, `meta`, and `system.data` at `MAX_RPC_TOOL_BYTES`.
fn bound_rpc_event(e: &mut Event) {
    e.request = None;
    if let Some(t) = &mut e.tool {
        cap_utf8_in_place(&mut t.tool_summary.detail, MAX_RPC_TOOL_BYTES);
        if let Some(input) = t.input.take() {
            t.input = Some(cap_rpc_json_field(input, MAX_RPC_TOOL_BYTES));
        }
        if let Some(meta) = t.tool_summary.meta.take() {
            t.tool_summary.meta = Some(cap_rpc_meta_field(meta, MAX_RPC_TOOL_BYTES));
        }
        if let Some(f) = &mut t.tool_summary.file {
            cap_utf8_in_place(&mut f.text, MAX_RPC_TOOL_BYTES);
        }
        if let Some(r) = &mut t.result {
            r.structured = None;
            cap_utf8_in_place(&mut r.output, MAX_RPC_TOOL_BYTES);
        }
    }
    if let Some(s) = &mut e.system
        && let Some(data) = s.data.take()
    {
        s.data = Some(cap_rpc_json_field(data, MAX_RPC_TOOL_BYTES));
    }
}

struct PendingProvisionalCommit {
    finals: Finals,
    stop_at: Time,
    active_pending: (String, String, PendingProvisional),
    cursor: ProvisionalCursor,
}

/// Per-reader unconfirmed Claude Stop-hook provisional state carried inside the
/// reader's opaque `session_token` so two concurrent readers never affect each
/// other and nothing global grows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingProvisional {
    pub(crate) pos_at: i64,
    pub(crate) n: usize,
    pub(crate) text_hash: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProvisionalCursor {
    pub(crate) pending: Option<PendingProvisional>,
    pub(crate) stop_ns: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CheckpointKey {
    dev: u64,
    ino: u64,
    origin_at: i64,
    from: i64,
    talk: bool,
    results: Results,
    max_bytes: usize,
    prov: Option<ProvisionalCursor>,
}

/// Cached parser state for sequential paging of an append-only transcript.
///
/// Assumes append-only harness logs: validity on resume is verified via
/// `(dev, ino)`, file size (`end >= after_pos_at`), a 64-byte sample starting
/// at `origin_at` (`head`, never reading byte 0 for mid-file tail checkpoints),
/// and a 64-byte `tail` sample ending at `after_pos_at`. An in-place rewrite
/// that preserves file identity, size, origin sample, and tail can serve stale
/// cached state; that trade-off is acceptable for append-only harness transcripts.
struct TranscriptCheckpoint {
    key: CheckpointKey,
    parser: Parser,
    finals: Finals,
    turn: Option<TurnRef>,
    turn_at: Option<Timestamp>,
    stop_at: Time,
    active_pending: Option<(String, String, PendingProvisional)>,
    /// Complete source line that triggered page overflow on the previous page,
    /// already parsed by `parser` and ready to be emitted first on resume.
    overflow_line: Option<BufferedLine>,
    /// Highest emitted event `seq` on the line at `key.from` when this
    /// checkpoint was stored: `Some(seq)` if that line was visited (with
    /// `Some(-1)` when all its events were filtered out under `(talk, results)`),
    /// or `None` when the line at `key.from` was skipped wholesale (`from_seq < 0`).
    last_line_seq: Option<i64>,
    /// File offset `parser.pos().at` is positioned at, plus origin and tail
    /// byte samples for append-only integrity checks.
    after_pos_at: i64,
    head: Vec<u8>,
    tail: Vec<u8>,
    approx_bytes: usize,
}

impl TranscriptCheckpoint {
    fn compute_approx_bytes(&self) -> usize {
        let overflow = self.overflow_line.as_ref().map_or(0, |l| {
            l.events.iter().map(BufferedEvent::approx_bytes).sum::<usize>()
        });
        let pending = self.active_pending.as_ref().map_or(0, |(p, id, _)| p.len() + id.len() + 64);
        self.parser
            .approx_bytes()
            .saturating_add(self.finals.approx_bytes())
            .saturating_add(overflow)
            .saturating_add(pending)
            .saturating_add(self.head.len())
            .saturating_add(self.tail.len())
            .saturating_add(512)
    }
}

static TRANSCRIPT_CHECKPOINTS: LazyLock<Mutex<Vec<TranscriptCheckpoint>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

pub(crate) struct FollowCheckpoint {
    pub(crate) parser: Parser,
    pub(crate) finals: Finals,
    pub(crate) turn: Option<TurnRef>,
    pub(crate) turn_at: Option<Timestamp>,
    pub(crate) stop_at: Time,
    pub(crate) active_pending: Option<(String, String, PendingProvisional)>,
    pub(crate) origin_at: i64,
    pub(crate) after_pos_at: i64,
    pub(crate) head: Vec<u8>,
    pub(crate) tail: Vec<u8>,
}

fn verify_checkpoint_samples(cp: &TranscriptCheckpoint, f: &std::fs::File, end: i64) -> bool {
    let origin = cp.key.origin_at.max(0);
    if cp.after_pos_at > end
        || origin > cp.after_pos_at
        || cp.after_pos_at - origin < cp.tail.len() as i64
        || origin.saturating_add(cp.head.len() as i64) > end
    {
        return false;
    }
    if !cp.head.is_empty() {
        let mut got_head = vec![0u8; cp.head.len()];
        let (n, err) = read_at_full(f, &mut got_head, origin as u64);
        if err.is_some() || n != got_head.len() || got_head != cp.head {
            return false;
        }
    }
    if !cp.tail.is_empty() {
        let mut got_tail = vec![0u8; cp.tail.len()];
        let off = (cp.after_pos_at - cp.tail.len() as i64) as u64;
        let (n, err) = read_at_full(f, &mut got_tail, off);
        if err.is_some() || n != got_tail.len() || got_tail != cp.tail {
            return false;
        }
    }
    true
}

fn checkpoint_matches_from_seq(cp_last_line_seq: Option<i64>, from_seq: i64) -> bool {
    if from_seq < 0 {
        true
    } else {
        cp_last_line_seq.is_some_and(|max_seq| from_seq >= max_seq)
    }
}

fn take_checkpoint(
    cache: &Mutex<Vec<TranscriptCheckpoint>>,
    key: &CheckpointKey,
    from_seq: i64,
    f: &std::fs::File,
    end: i64,
) -> Option<TranscriptCheckpoint> {
    let cp = {
        let mut guard = cache.lock().ok()?;
        let pos = guard
            .iter()
            .position(|c| &c.key == key && checkpoint_matches_from_seq(c.last_line_seq, from_seq))?;
        guard.remove(pos)
    };
    verify_checkpoint_samples(&cp, f, end).then_some(cp)
}

/// Takes a warm EOF (`overflow_line.is_none()`) parser checkpoint from the
/// shared `OP_TRANSCRIPT` cache when a live follower transitions directly from
/// `OP_TRANSCRIPT` paging to `stream.sock` at `(origin_at, from, from_seq)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn take_checkpoint_for_follow(
    dev: u64,
    ino: u64,
    origin_at: i64,
    from: i64,
    from_seq: i64,
    talk: bool,
    results: Results,
    prov: &Option<ProvisionalCursor>,
    f: &std::fs::File,
    end: i64,
) -> Option<FollowCheckpoint> {
    let cp = {
        let mut guard = TRANSCRIPT_CHECKPOINTS.lock().ok()?;
        let pos = guard.iter().position(|c| {
            c.overflow_line.is_none()
                && c.key.dev == dev
                && c.key.ino == ino
                && c.key.origin_at == origin_at
                && c.key.from == from
                && c.key.talk == talk
                && c.key.results == results
                && &c.key.prov == prov
                && checkpoint_matches_from_seq(c.last_line_seq, from_seq)
        })?;
        guard.remove(pos)
    };
    if !verify_checkpoint_samples(&cp, f, end) {
        return None;
    }
    Some(FollowCheckpoint {
        parser: cp.parser,
        finals: cp.finals,
        turn: cp.turn,
        turn_at: cp.turn_at,
        stop_at: cp.stop_at,
        active_pending: cp.active_pending,
        origin_at: cp.key.origin_at,
        after_pos_at: cp.after_pos_at,
        head: cp.head,
        tail: cp.tail,
    })
}

fn put_checkpoint(
    cache: &Mutex<Vec<TranscriptCheckpoint>>,
    mut cp: TranscriptCheckpoint,
    max_cache_bytes: usize,
) {
    let entry_bytes = cp.compute_approx_bytes();
    if entry_bytes > max_cache_bytes {
        return;
    }
    cp.approx_bytes = entry_bytes;
    let Ok(mut guard) = cache.lock() else {
        return;
    };
    if let Some(pos) = guard.iter().position(|c| c.key == cp.key) {
        guard.remove(pos);
    }
    let mut total_bytes: usize = guard.iter().map(|c| c.approx_bytes).sum();
    while !guard.is_empty()
        && (guard.len() >= MAX_CHECKPOINTS
            || total_bytes.saturating_add(entry_bytes) > max_cache_bytes)
    {
        let evicted = guard.remove(0);
        total_bytes = total_bytes.saturating_sub(evicted.approx_bytes);
    }
    if total_bytes.saturating_add(entry_bytes) <= max_cache_bytes {
        guard.push(cp);
    }
}

pub(crate) fn time_to_unix_nanos(t: Time) -> i64 {
    if t.is_zero() {
        0
    } else {
        i64::try_from(t.timestamp().as_nanosecond()).unwrap_or(0)
    }
}

pub(crate) fn time_from_unix_nanos(ns: i64) -> Time {
    if ns == 0 {
        Time::zero()
    } else {
        Time::from_utc(Timestamp::from_nanosecond(i128::from(ns)).unwrap_or(Timestamp::UNIX_EPOCH))
    }
}

/// Builds the opaque, path-free file-generation prefix of `session_token` from
/// `(dev, ino)` (never embedding or hashing host filesystem paths).
pub(crate) fn make_session_gen(dev: u64, ino: u64) -> String {
    format!("{dev:x}:{ino:x}")
}

/// Parsed components of an incoming `session_token`:
/// `<file_gen>[@<origin_hex>][;<prov_body>:<hmac64>]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParsedSessionToken<'a> {
    pub(crate) file_gen: &'a str,
    pub(crate) origin_at: i64,
    pub(crate) prov: Option<ProvisionalCursor>,
}

/// Encodes `file_gen`, optional mid-file tail `origin_at > 0` (`@<hex>`), and
/// optional authenticated per-reader provisional cursor state into an
/// ASCII-graphic token (`<= MAX_TRANSCRIPT_SESSION_TOKEN`).
pub(crate) fn format_session_token_at(
    file_gen: &str,
    origin_at: i64,
    prov: Option<&ProvisionalCursor>,
) -> String {
    format_session_token_with_key(file_gen, origin_at, prov, &CURSOR_MAC_KEY)
}

/// Encodes `file_gen` plus optional authenticated per-reader provisional cursor
/// state (for byte-0 reads with `origin_at == 0`).
#[allow(dead_code)]
pub(crate) fn format_session_token(file_gen: &str, prov: Option<&ProvisionalCursor>) -> String {
    format_session_token_at(file_gen, 0, prov)
}

fn format_session_token_with_key(
    file_gen: &str,
    origin_at: i64,
    prov: Option<&ProvisionalCursor>,
    key: &[u8; 32],
) -> String {
    let base = if origin_at > 0 {
        format!("{file_gen}@{:x}", origin_at as u64)
    } else {
        file_gen.to_string()
    };
    let Some(prov) = prov else {
        return base;
    };
    if prov.stop_ns <= 0 {
        return base;
    }
    let body = match &prov.pending {
        Some(p) if p.pos_at >= 0 && p.n <= MAX_PROVISIONAL_STOP_INDEX => format!(
            "p={:x}:{:x}:{:x}:{:x}",
            p.pos_at as u64, prov.stop_ns as u64, p.n, p.text_hash
        ),
        Some(_) => return base,
        None => format!("s={:x}", prov.stop_ns as u64),
    };
    let tag = hmac_sha256_tag64(key, &base, &body);
    format!("{base};{body}:{tag:016x}")
}

fn parse_strict_hex_u64(s: &str) -> anyhow::Result<u64> {
    if s.is_empty() || s.len() > 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    u64::from_str_radix(s, 16)
        .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))
}

fn parse_strict_tag_u64(s: &str) -> anyhow::Result<u64> {
    if s.len() != 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    u64::from_str_radix(s, 16)
        .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))
}

/// Parses and authenticates an incoming `session_token` into
/// `(file_gen, origin_at, provisional_cursor)`.
///
/// Rejects malformed tokens (non-graphic chars, > 192 bytes, empty `file_gen`,
/// non-positive `origin_at`, leading `+`, negative `pos_at`, `stop_ns <= 0`,
/// `n > 10_000`, or missing 16-hex-char tag). If the syntax is valid but the
/// HMAC tag does not match this process's ephemeral key (forged token or bus
/// restart), ONLY the provisional part is dropped (`prov = None`), while
/// `file_gen` (switch detection) and `origin_at` (file-validated via
/// `check_line_start_with`) are preserved so tail mid-line `(at, seq)` resume
/// survives bus restarts without reading from byte 0.
pub(crate) fn parse_session_token_full(tok: &str) -> anyhow::Result<ParsedSessionToken<'_>> {
    parse_session_token_full_with_key(tok, &CURSOR_MAC_KEY)
}

pub(crate) fn parse_session_token_full_with_key<'a>(
    tok: &'a str,
    key: &[u8; 32],
) -> anyhow::Result<ParsedSessionToken<'a>> {
    if tok.is_empty() {
        return Ok(ParsedSessionToken {
            file_gen: "",
            origin_at: 0,
            prov: None,
        });
    }
    if tok.len() > MAX_TRANSCRIPT_SESSION_TOKEN || !tok.bytes().all(|b| b.is_ascii_graphic()) {
        anyhow::bail!("transcript request's session_token is invalid");
    }
    let (base, rest_opt) = match tok.split_once(';') {
        Some((b, r)) => (b, Some(r)),
        None => (tok, None),
    };
    let (file_gen, origin_at) = match base.split_once('@') {
        Some((g, orig_hex)) => {
            if g.is_empty() || orig_hex.contains('@') {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            let orig_u64 = parse_strict_hex_u64(orig_hex)?;
            let orig_i64 = i64::try_from(orig_u64)
                .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
            if orig_i64 <= 0 {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            (g, orig_i64)
        }
        None => {
            if base.is_empty() {
                anyhow::bail!("transcript request's session_token is invalid");
            }
            (base, 0)
        }
    };
    let Some(rest) = rest_opt else {
        return Ok(ParsedSessionToken {
            file_gen,
            origin_at,
            prov: None,
        });
    };
    let (cursor_body, tag_hex) = rest
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("transcript request's session_token is invalid"))?;
    let got_tag = parse_strict_tag_u64(tag_hex)?;

    let cursor = if let Some(hex) = cursor_body.strip_prefix("s=") {
        let stop_u64 = parse_strict_hex_u64(hex)?;
        let stop_ns = i64::try_from(stop_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if stop_ns <= 0 {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        ProvisionalCursor {
            pending: None,
            stop_ns,
        }
    } else if let Some(parts) = cursor_body.strip_prefix("p=") {
        let mut it = parts.split(':');
        let (Some(a), Some(b), Some(c), Some(d), None) =
            (it.next(), it.next(), it.next(), it.next(), it.next())
        else {
            anyhow::bail!("transcript request's session_token is invalid");
        };
        let pos_u64 = parse_strict_hex_u64(a)?;
        let pos_at = i64::try_from(pos_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        let stop_u64 = parse_strict_hex_u64(b)?;
        let stop_ns = i64::try_from(stop_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if stop_ns <= 0 {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        let n_u64 = parse_strict_hex_u64(c)?;
        let n = usize::try_from(n_u64)
            .map_err(|_| anyhow::anyhow!("transcript request's session_token is invalid"))?;
        if n > MAX_PROVISIONAL_STOP_INDEX {
            anyhow::bail!("transcript request's session_token is invalid");
        }
        let text_hash = parse_strict_hex_u64(d)?;
        ProvisionalCursor {
            pending: Some(PendingProvisional {
                pos_at,
                n,
                text_hash,
            }),
            stop_ns,
        }
    } else {
        anyhow::bail!("transcript request's session_token is invalid");
    };

    let expected_tag = hmac_sha256_tag64(key, base, cursor_body);
    if (got_tag ^ expected_tag) != 0 {
        return Ok(ParsedSessionToken {
            file_gen,
            origin_at,
            prov: None,
        });
    }
    Ok(ParsedSessionToken {
        file_gen,
        origin_at,
        prov: Some(cursor),
    })
}

/// Reads an agent's current store status (`status`, `end_reason`, `status_at`,
/// `model`, `is_ended`) without scanning session directories.
pub(crate) fn store_agent_status(
    svc: &agent_service::AgentService,
    agent: &str,
) -> (String, String, agent_bus::Time, String, bool) {
    match svc.status_info(agent) {
        Ok(st) => {
            let status_str = st.status.to_string();
            let is_ended = status_str == discovery::STATUS_ENDED;
            let status_at = if st.updated_at.is_zero() {
                agent_bus::Time::zero()
            } else {
                agent_bus::Time::from_timestamp_offset(st.updated_at.timestamp(), st.updated_at.offset())
            };
            (
                status_str,
                st.end_reason.as_str().to_string(),
                status_at,
                st.model,
                is_ended,
            )
        }
        Err(_) => (
            discovery::STATUS_ENDED.to_string(),
            "closed".to_string(),
            agent_bus::Time::zero(),
            String::new(),
            true,
        ),
    }
}

fn is_home_dir(cwd: &str) -> bool {
    let clean_cwd = filepath::clean(cwd);
    let Ok(home) = std::env::var("HOME") else {
        return false;
    };
    if home.is_empty() {
        return false;
    }
    let clean_home = filepath::clean(&home);
    if clean_cwd == clean_home {
        return true;
    }
    if let (Ok(c1), Ok(c2)) = (
        std::fs::canonicalize(&clean_cwd),
        std::fs::canonicalize(&clean_home),
    ) && c1 == c2
    {
        return true;
    }
    false
}

fn safe_project_name(project: &str, cwd: &str) -> String {
    if !cwd.is_empty() && is_home_dir(cwd) {
        return String::new();
    }
    if !project.is_empty() && !project.contains('/') {
        return project.to_string();
    }
    if !cwd.is_empty() {
        let base = filepath::base(cwd);
        if base != "/" && base != "." && !base.contains('/') {
            return base;
        }
    }
    String::new()
}

/// Builds a path-free, scrubbed [`TranscriptSession`] shared by both
/// `OP_TRANSCRIPT` and `stream.sock` (`transcript/<agent>` and
/// `transcript-session/<id>`), merging optional resolved `discovery::Session`
/// metadata beneath `p.session()` so bounded mid-file tail reads preserve
/// `project`, `title`, `model`, `version`, `git_branch`, `parent_session`, and
/// `continued_in` without reading byte 0 or exposing any host filesystem path.
/// host filesystem path (`path`, `cwd`, `workgroup.store`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_transcript_session_with_indexed(
    p: &Parser,
    path: &str,
    reader_harness: &str,
    end: i64,
    mtime: agent_bus::Time,
    store_status: &str,
    store_end_reason: &str,
    store_status_at: agent_bus::Time,
    store_model: &str,
    indexed: Option<&Session>,
) -> TranscriptSession {
    let m = p.session();
    let pick = |parsed: String, fallback: Option<&str>| -> String {
        if !parsed.is_empty() {
            parsed
        } else {
            fallback.unwrap_or_default().to_string()
        }
    };
    let session_id = if let Some(s) = indexed
        && !s.session_id.is_empty()
    {
        s.session_id.clone()
    } else if !m.session_id.is_empty() {
        m.session_id
    } else {
        transcript::session_id_from_path(path)
    };
    let harness = if !m.harness.is_empty() {
        m.harness
    } else if let Some(s) = indexed
        && !s.harness.is_empty()
    {
        s.harness.clone()
    } else {
        reader_harness.to_string()
    };
    let mut project = safe_project_name(&m.project, &m.cwd);
    if project.is_empty()
        && m.cwd.is_empty()
        && let Some(s) = indexed
    {
        project = safe_project_name(&s.project, &s.cwd);
    }
    let model = if !m.model.is_empty() {
        m.model
    } else if !store_model.is_empty() {
        store_model.to_string()
    } else {
        indexed.map(|s| s.model.clone()).unwrap_or_default()
    };
    let title = pick(m.title, indexed.map(|s| s.title.as_str()));
    let agent_name = pick(m.agent_name, indexed.map(|s| s.agent_name.as_str()));
    let version = pick(m.version, indexed.map(|s| s.version.as_str()));
    let git_branch = pick(m.git_branch, indexed.map(|s| s.git_branch.as_str()));
    let continued_in = pick(m.continued_in, indexed.map(|s| s.continued_in.as_str()));
    let parent_session = match (
        m.parent_session,
        indexed.and_then(|s| s.parent_session.clone()),
    ) {
        (Some(mut mp), Some(ip)) => {
            if mp.session_id.is_empty() {
                mp.session_id = ip.session_id;
            }
            if mp.tool_id.is_empty() {
                mp.tool_id = ip.tool_id;
            }
            Some(TranscriptParentSession {
                session_id: mp.session_id,
                tool_id: mp.tool_id,
            })
        }
        (Some(p), None) | (None, Some(p)) => Some(TranscriptParentSession {
            session_id: p.session_id,
            tool_id: p.tool_id,
        }),
        (None, None) => None,
    };
    TranscriptSession {
        session_id,
        harness,
        size: end,
        mtime,
        project,
        title: super::logs::redact_line(&title),
        agent_name: super::logs::redact_line(&agent_name),
        model,
        version,
        git_branch,
        status: store_status.to_string(),
        end_reason: store_end_reason.to_string(),
        status_at: store_status_at,
        parent_session,
        continued_in,
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ServeMetrics {
    #[cfg_attr(not(test), allow(dead_code))]
    used_checkpoint: bool,
    #[cfg_attr(not(test), allow(dead_code))]
    bytes_read: u64,
}

/// Typed failure from [`open_regular_transcript_checked`] so callers can
/// classify missing files, containment/type/race refusals, and OS I/O errors
/// directly from the first open without re-statting or message matching.
#[derive(Debug)]
pub(crate) enum OpenTranscriptError {
    NotFound(String),
    Refused(String),
    Io(String),
}

impl std::fmt::Display for OpenTranscriptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) | Self::Refused(m) | Self::Io(m) => f.write_str(m),
        }
    }
}

/// Opens a transcript file without following a trailing symlink or blocking on
/// a FIFO, requiring a regular file and verifying `(dev, ino)` on the opened fd
/// against the checked path (and canonical containment under `containment_roots`
/// when provided) to close check-then-open races (M1). Errors never include paths.
pub(crate) fn open_regular_transcript_checked(
    label: &str,
    path: &str,
    containment_roots: Option<&[PathBuf]>,
) -> Result<(std::fs::File, std::fs::Metadata), OpenTranscriptError> {
    let lstat = std::fs::symlink_metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
        }
        _ => OpenTranscriptError::Io(format!(
            "can't stat transcript for {label}: {}",
            errno_text(&e)
        )),
    })?;
    if !lstat.file_type().is_file() {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    let (expected_dev, expected_ino) = if let Some(roots) = containment_roots {
        let canon = std::fs::canonicalize(path).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ => OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )),
        })?;
        if !roots.iter().any(|r| canon.starts_with(r)) {
            return Err(OpenTranscriptError::Refused(format!(
                "{label}'s transcript is outside configured session directories"
            )));
        }
        let canon_md = std::fs::metadata(&canon).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ => OpenTranscriptError::Io(format!(
                "can't stat transcript for {label}: {}",
                errno_text(&e)
            )),
        })?;
        if !canon_md.is_file() {
            return Err(OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )));
        }
        (canon_md.dev(), canon_md.ino())
    } else {
        (lstat.dev(), lstat.ino())
    };
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ if e.raw_os_error() == Some(libc::ELOOP) => OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )),
            _ => OpenTranscriptError::Io(format!(
                "can't read transcript for {label}: {}",
                errno_text(&e)
            )),
        })?;
    let info = f.metadata().map_err(|e| {
        OpenTranscriptError::Io(format!(
            "can't stat transcript for {label}: {}",
            errno_text(&e)
        ))
    })?;
    if !info.is_file() {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    if info.dev() != expected_dev || info.ino() != expected_ino {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript changed during open"
        )));
    }
    Ok((f, info))
}

/// Generic `not_found` message returned to remote callers for any nonexistent,
/// unavailable, or ownership-mismatched session id so existence is never
/// revealed across mismatch boundaries (L1).
pub(crate) fn generic_session_not_found(session_id: &str, host: &str) -> String {
    format!(
        "no session named {} on host {host}",
        strconv::quote(session_id)
    )
}

/// Logs an internal/OS error detail locally and returns a fixed generic message
/// to remote callers (L2); local callers receive the path-free detail directly.
pub(crate) fn sanitize_remote_internal(
    is_remote: bool,
    context: &str,
    detail: impl std::fmt::Display,
) -> String {
    if is_remote {
        eprintln!("agent: transcript internal error ({context}): {detail}");
        "internal error serving transcript".to_string()
    } else {
        detail.to_string()
    }
}

/// Typed resolution error for session-id and agent transcript targets (maps
/// cleanly to `StreamDialError` codes on `stream.sock` and path-free RPC errors
/// on `OP_TRANSCRIPT`).
#[derive(Debug)]
pub(crate) enum SessionResolveError {
    BadRequest(String),
    NotFound(String),
    AgentNotFound(anyhow::Error),
    Refused(String),
    Internal(anyhow::Error),
}

impl SessionResolveError {
    pub(crate) fn into_anyhow_for(self, is_remote: bool, context: &str) -> anyhow::Error {
        match self {
            Self::BadRequest(m) | Self::NotFound(m) | Self::Refused(m) => anyhow::anyhow!("{m}"),
            Self::AgentNotFound(e) => e,
            Self::Internal(e) => {
                if is_remote {
                    eprintln!("agent: transcript internal error ({context}): {e:#}");
                    anyhow::anyhow!("internal error serving transcript")
                } else {
                    e
                }
            }
        }
    }

    pub(crate) fn into_stream_error_for(
        self,
        is_remote: bool,
        context: &str,
    ) -> agent_bus::StreamDialError {
        match self {
            Self::BadRequest(m) => agent_bus::StreamDialError::new(StreamErrorCode::BadRequest, m),
            Self::NotFound(m) => agent_bus::StreamDialError::new(StreamErrorCode::NotFound, m),
            Self::AgentNotFound(e) => {
                agent_bus::StreamDialError::new(StreamErrorCode::NotFound, format!("{e:#}"))
            }
            Self::Refused(m) => agent_bus::StreamDialError::new(StreamErrorCode::Refused, m),
            Self::Internal(e) => {
                let msg = sanitize_remote_internal(is_remote, context, format!("{e:#}"));
                agent_bus::StreamDialError::new(StreamErrorCode::Refused, msg)
            }
        }
    }
}

/// Resolved transcript target shared between `OP_TRANSCRIPT` and `stream.sock`.
#[derive(Clone)]
pub(crate) struct ResolvedRpcTarget {
    /// Host-internal transcript file path (never serialized or returned in errors).
    pub(crate) path: String,
    /// Harness / backend name (`"claude"`, `"agy"`, `"kimi"`, or store backend).
    pub(crate) backend: String,
    /// Normalized agent name in THIS host's store if owned by one, else `""`.
    pub(crate) store_owner: String,
    /// Agent name placed in `TranscriptResponse::agent` (owning workgroup agent
    /// name, or `""` for unregistered terminal sessions).
    pub(crate) response_agent: String,
    /// Human-readable, path-free label for errors (`"agent foo"` or `"session \"bar\""`).
    pub(crate) label: String,
    /// True iff `store_owner` is non-empty and this is that agent's current transcript.
    pub(crate) allow_provisional: bool,
    /// Resolved `discovery::Session` metadata when resolved via the session index.
    pub(crate) indexed_session: Option<Session>,
    /// True when the target is a live session whose transcript file is not on disk yet.
    pub(crate) unwritten: bool,
    /// Canonical `session_dirs` roots enforced on every open (including after
    /// Phase 1 wait when a missing file appears) to block symlink swaps (M1/M2).
    pub(crate) containment_roots: Option<Vec<PathBuf>>,
}

fn split_harness_session_id(raw: &str) -> (Option<&str>, &str) {
    match raw.split_once(':') {
        Some((h, id))
            if matches!(
                h,
                discovery::HARNESS_CLAUDE | discovery::HARNESS_AGY | discovery::HARNESS_KIMI
            ) =>
        {
            (Some(h), id)
        }
        _ => (None, raw),
    }
}

/// Canonical path key matching `agent-discovery`'s `canonical(path)` so paths
/// can be indexed in O(1) hash maps instead of repeated `same_path` `stat` pairs.
fn canonical_path_key(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    filepath::eval_symlinks(path).unwrap_or_else(|_| filepath::clean(path))
}

fn session_canon_key(s: &Session) -> String {
    if !s.key.is_empty() {
        return s.key.clone();
    }
    canonical_path_key(&s.path)
}

/// Precomputed O(1) lookup map from canonical transcript/history paths to their
/// owning agent in THIS host's own store (`own_dir`), built once per request (M1).
struct OwnStoreIndex {
    clean_own_dir: String,
    canon_own_dir: String,
    /// Canonical transcript/history path -> owning agent name in THIS host's store.
    owner_by_path: HashMap<String, String>,
    /// Deterministic unique `(canon_path, owner)` entries mirroring `owner_by_path`,
    /// used to walk forward `continued_in` chains from own-store roots on
    /// `session_id`-only reads without touching personal/unowned stubs.
    owned_paths: Vec<(String, String)>,
    /// Live own-store agents with a recorded `session_id` but no `transcript`
    /// path yet: `(harness, session_id, owner)`.
    owned_session_ids: Vec<(String, String, String)>,
    /// Canonical transcript/history paths grouped per own-store agent (for targeted
    /// single-agent `continued_in` lookups when `agent` is explicitly supplied).
    paths_by_agent: HashMap<String, Vec<String>>,
    /// Canonical transcript/history paths owned by OTHER binaries' stores, so
    /// unresolved stubs in `Index` (whose `workgroup` is only filled on
    /// `resolve`) still enforce cross-store boundaries in O(1).
    other_store_paths: HashSet<String>,
    /// Live other-store agents with a recorded `session_id` but no `transcript`
    /// path yet: `(harness, session_id)`.
    other_store_session_ids: HashSet<(String, String)>,
}

impl OwnStoreIndex {
    fn build(own_dir: &str, agents: &[DiscoveryAgent]) -> Self {
        let clean_own_dir = filepath::clean(own_dir);
        let canon_own_dir = canonical_path_key(own_dir);
        let mut owner_by_path: HashMap<String, String> = HashMap::new();
        let mut path_order: Vec<String> = Vec::new();
        let mut owned_session_ids: Vec<(String, String, String)> = Vec::new();
        let mut paths_by_agent: HashMap<String, Vec<String>> = HashMap::new();
        let mut other_store_paths: HashSet<String> = HashSet::new();
        let mut other_store_session_ids: HashSet<(String, String)> = HashSet::new();
        let mut canon_cache: HashMap<String, String> = HashMap::new();
        let mut store_match_cache: HashMap<String, bool> = HashMap::new();

        for a in agents {
            let store_clean = filepath::clean(&a.store);
            let is_own = *store_match_cache.entry(store_clean.clone()).or_insert_with(|| {
                store_clean == clean_own_dir || canonical_path_key(&a.store) == canon_own_dir
            });
            let mut resolve_key = |raw: &str| -> Option<String> {
                if raw.is_empty() {
                    return None;
                }
                let cleaned = filepath::clean(raw);
                if let Some(k) = canon_cache.get(&cleaned) {
                    return Some(k.clone());
                }
                let k = canonical_path_key(&cleaned);
                canon_cache.insert(cleaned, k.clone());
                Some(k)
            };
            if !is_own {
                if a.live && a.transcript.is_empty() && !a.session_id.is_empty() {
                    other_store_session_ids.insert((a.backend.clone(), a.session_id.clone()));
                }
                for h in &a.history {
                    if let Some(k) = resolve_key(h) {
                        other_store_paths.insert(k);
                    }
                }
                if let Some(k) = resolve_key(&a.transcript) {
                    other_store_paths.insert(k);
                }
                continue;
            }
            if a.live && a.transcript.is_empty() && !a.session_id.is_empty() {
                owned_session_ids.push((
                    a.backend.clone(),
                    a.session_id.clone(),
                    a.name.clone(),
                ));
            }
            let agent_paths = paths_by_agent.entry(a.name.to_ascii_lowercase()).or_default();
            for h in &a.history {
                if let Some(k) = resolve_key(h) {
                    if !owner_by_path.contains_key(&k) {
                        owner_by_path.insert(k.clone(), a.name.clone());
                        path_order.push(k.clone());
                    }
                    if !agent_paths.contains(&k) {
                        agent_paths.push(k);
                    }
                }
            }
            if let Some(k) = resolve_key(&a.transcript) {
                // Current transcript takes precedence over older history entries.
                if owner_by_path.insert(k.clone(), a.name.clone()).is_none() {
                    path_order.push(k.clone());
                }
                if !agent_paths.contains(&k) {
                    agent_paths.push(k);
                }
            }
        }
        let owned_paths = path_order
            .into_iter()
            .filter_map(|k| owner_by_path.get(&k).cloned().map(|o| (k, o)))
            .collect();
        Self {
            clean_own_dir,
            canon_own_dir,
            owner_by_path,
            owned_paths,
            owned_session_ids,
            paths_by_agent,
            other_store_paths,
            other_store_session_ids,
        }
    }

    fn is_own_store(&self, store: &str) -> bool {
        if store.is_empty() {
            return false;
        }
        let cleaned = filepath::clean(store);
        cleaned == self.clean_own_dir || canonical_path_key(&cleaned) == self.canon_own_dir
    }

    fn is_other_store_session(&self, s: &Session) -> bool {
        if s.workgroup
            .as_ref()
            .is_some_and(|w| !w.store.is_empty() && !self.is_own_store(&w.store))
        {
            return true;
        }
        if !s.path.is_empty() && self.other_store_paths.contains(&session_canon_key(s)) {
            return true;
        }
        s.parent_session.is_none()
            && !s.session_id.is_empty()
            && self
                .other_store_session_ids
                .contains(&(s.harness.clone(), s.session_id.clone()))
    }

    fn contains_path(&self, path: &str) -> bool {
        !path.is_empty() && self.owner_by_path.contains_key(&canonical_path_key(path))
    }

    fn owner_for_session(&self, s: &Session) -> Option<String> {
        if let Some(w) = &s.workgroup
            && self.is_own_store(&w.store)
        {
            return Some(w.name.clone());
        }
        if !s.path.is_empty() {
            let key = session_canon_key(s);
            if let Some(owner) = self.owner_by_path.get(&key) {
                return Some(owner.clone());
            }
        }
        None
    }
}

fn canonical_session_roots(dirs: &[discovery::Dir]) -> Vec<PathBuf> {
    dirs.iter()
        .filter_map(|d| std::fs::canonicalize(&d.path).ok())
        .collect()
}

fn path_under_session_dirs(path: &str, dirs: &[discovery::Dir], roots: &[PathBuf]) -> bool {
    let p = Path::new(path);
    dirs.iter().any(|d| p.starts_with(Path::new(&d.path)))
        || roots.iter().any(|r| p.starts_with(r))
}

/// Checks that the nearest existing ancestor directory of a missing transcript
/// path resolves inside `roots` (M1: refuses missing files whose parent was
/// swapped for a symlink pointing outside `session_dirs`).
pub(crate) fn verify_missing_parent_containment(
    path: &str,
    roots: &[PathBuf],
    label: &str,
) -> Result<(), SessionResolveError> {
    let mut cur = Path::new(path).parent();
    while let Some(dir) = cur {
        match std::fs::symlink_metadata(dir) {
            Ok(_) => {
                let Ok(canon_dir) = std::fs::canonicalize(dir) else {
                    return Err(SessionResolveError::Refused(format!(
                        "{label}'s transcript is outside configured session directories"
                    )));
                };
                if !canon_dir.is_dir() || !roots.iter().any(|r| canon_dir.starts_with(r)) {
                    return Err(SessionResolveError::Refused(format!(
                        "{label}'s transcript is outside configured session directories"
                    )));
                }
                return Ok(());
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                cur = dir.parent();
            }
            Err(e) => {
                return Err(SessionResolveError::Refused(format!(
                    "can't stat transcript for {label}: {}",
                    errno_text(&e)
                )));
            }
        }
    }
    Err(SessionResolveError::Refused(format!(
        "{label}'s transcript is outside configured session directories"
    )))
}

/// Verifies transcript file type and canonical `session_dirs` containment (M1/M2).
/// Returns `(is_missing, containment_roots_to_enforce_on_open)`.
fn verify_session_path_containment_with_index(
    path: &str,
    dirs: &[discovery::Dir],
    own_index: &OwnStoreIndex,
    label: &str,
) -> Result<(bool, Option<Vec<PathBuf>>), SessionResolveError> {
    let roots = canonical_session_roots(dirs);
    let in_own_store = own_index.contains_path(path);
    let enforce_roots = !in_own_store || path_under_session_dirs(path, dirs, &roots);

    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if enforce_roots {
                verify_missing_parent_containment(path, &roots, label)?;
            }
            return Ok((true, enforce_roots.then_some(roots)));
        }
        Err(e) => {
            return Err(SessionResolveError::Refused(format!(
                "can't stat transcript for {label}: {}",
                errno_text(&e)
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    if !enforce_roots {
        return Ok((false, None));
    }
    let Ok(canon_file) = std::fs::canonicalize(path) else {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    };
    if !roots.iter().any(|r| canon_file.starts_with(r)) {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is outside configured session directories"
        )));
    }
    Ok((false, Some(roots)))
}

#[cfg(test)]
fn verify_session_path_containment(
    path: &str,
    dirs: &[discovery::Dir],
    own_dir: &str,
    agents: &[DiscoveryAgent],
    label: &str,
) -> Result<(bool, Option<Vec<PathBuf>>), SessionResolveError> {
    let own_index = OwnStoreIndex::build(own_dir, agents);
    verify_session_path_containment_with_index(path, dirs, &own_index, label)
}

const MAX_CONTINUED_IN_CACHE: usize = 4096;
const MAX_FORWARD_CONTINUATION_DEPTH: usize = 24;
const MAX_FORWARD_CONTINUATION_STEPS: usize = 256;

#[derive(Debug, Clone)]
struct ContinuedInEntry {
    size: i64,
    mtime_nanos: i64,
    continued_in: String,
    last_used: u64,
}

static CONTINUED_IN_CLOCK: AtomicU64 = AtomicU64::new(1);

fn next_continued_in_tick() -> u64 {
    CONTINUED_IN_CLOCK.fetch_add(1, Ordering::Relaxed)
}

/// Bounded process-local cache mapping canonical transcript path to
/// `(size, mtime_nanos, continued_in)` so repeated `session_id`-only reads of
/// personal/unowned Claude sessions do not re-open own-store Claude files on
/// every page. Evicts the least-recently-used half when full rather than
/// clearing wholesale.
static CONTINUED_IN_CACHE: LazyLock<Mutex<HashMap<String, ContinuedInEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn insert_continued_in_cache(
    map: &mut HashMap<String, ContinuedInEntry>,
    cap: usize,
    key: String,
    entry: ContinuedInEntry,
) {
    if map.len() >= cap && !map.contains_key(&key) {
        let mut ages: Vec<u64> = map.values().map(|e| e.last_used).collect();
        ages.sort_unstable();
        let drop_count = (ages.len() / 2).max(1);
        let cutoff = ages[drop_count - 1];
        map.retain(|_, e| e.last_used > cutoff);
        while map.len() >= cap {
            let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            map.remove(&oldest_key);
        }
    }
    map.insert(key, entry);
}

fn lookup_continued_in_cache(canon_key: &str, stub: &Session) -> Option<String> {
    if canon_key.is_empty() || stub.size <= 0 {
        return None;
    }
    let mtime_nanos = stub.mtime.and_then(|t| i64::try_from(t.as_nanosecond()).ok())?;
    let mut guard = CONTINUED_IN_CACHE.lock().ok()?;
    let entry = guard.get_mut(canon_key)?;
    if entry.size == stub.size && entry.mtime_nanos == mtime_nanos {
        entry.last_used = next_continued_in_tick();
        Some(entry.continued_in.clone())
    } else {
        None
    }
}

fn resolve_and_cache_continued_in(
    index: &mut Index,
    stub: &Session,
    canon_key: &str,
    live: &discovery::Live,
) -> String {
    let resolved = index.resolve(std::slice::from_ref(stub), live);
    let cur = if !stub.path.is_empty()
        && let Some(i) = session_at(&resolved, &stub.path)
    {
        resolved[i].clone()
    } else {
        resolved
            .into_iter()
            .find(|s| s.harness == stub.harness && s.session_id == stub.session_id)
            .unwrap_or_else(|| stub.clone())
    };
    let cid = cur.continued_in;
    if !canon_key.is_empty()
        && stub.size > 0
        && let Some(mtime_nanos) = stub.mtime.and_then(|t| i64::try_from(t.as_nanosecond()).ok())
        && let Ok(mut guard) = CONTINUED_IN_CACHE.lock()
    {
        insert_continued_in_cache(
            &mut guard,
            MAX_CONTINUED_IN_CACHE,
            canon_key.to_string(),
            ContinuedInEntry {
                size: stub.size,
                mtime_nanos,
                continued_in: cid.clone(),
                last_used: next_continued_in_tick(),
            },
        );
    }
    cid
}

/// Reports whether `session_id` has a top-level stub explicitly claimed by
/// another binary's store (and not by this host's own store). Forward and
/// outgoing ownership walks stop at these boundaries so continuations or
/// subagents past another store's session are never attributed to our store.
fn id_owned_by_other_store(
    own_index: &OwnStoreIndex,
    index: &Index,
    harness: &str,
    session_id: &str,
) -> bool {
    if own_index
        .other_store_session_ids
        .contains(&(harness.to_string(), session_id.to_string()))
    {
        return true;
    }
    index.get_all_by_id(harness, session_id).into_iter().any(|s| {
        s.parent_session.is_none()
            && own_index.owner_for_session(s).is_none()
            && own_index.is_other_store_session(s)
    })
}

/// Finds the owning agent name in THIS host's own store (`own_dir`) for `session`
/// or any ancestor/continuation (`parent_session`, `continued_in`, or own-store
/// agent transcript history). Returns `None` for unregistered terminal sessions
/// and for sessions belonging only to another binary's store (used to gate
/// `store_owner`, `allow_provisional`, store-owner-only unwritten waits, and
/// `agent` + `session_id` ownership verification).
///
/// Uses the precomputed O(1) `OwnStoreIndex` map and `Index::get_by_canonical_key`
/// / `Index::get_all_by_id` (never scanning or cloning unrelated personal stubs).
/// Also follows forward `continued_in` links from own-store Claude sessions on
/// both explicit `agent` reads and `session_id`-only reads (`agent == ""`) so an
/// unrecorded continuation (or its subagent) still attributes to its own-store
/// owner, stopping at any stub owned by another store.
fn find_own_store_owner(
    ctx: &Ctx,
    own_index: &OwnStoreIndex,
    index: &mut Index,
    session: &Session,
    hint_agent: Option<&str>,
) -> Option<String> {
    if let Some(owner) = own_index.owner_for_session(session) {
        return Some(owner);
    }
    // Never attribute a session explicitly claimed by another store to ours.
    if own_index.is_other_store_session(session) {
        return None;
    }

    // Walk `continued_in` and `parent_session` links (cycle-guarded, bounded) so
    // earlier sessions and subagents descended from an agent in THIS host's store
    // resolve to their own-store owner. `target_ids` holds only IDs reachable
    // without crossing another store's session.
    let mut queue: VecDeque<String> = VecDeque::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut target_ids: HashSet<String> = HashSet::new();
    seen.insert(session.session_id.clone());
    target_ids.insert(session.session_id.clone());
    if !session.continued_in.is_empty() && seen.insert(session.continued_in.clone()) {
        queue.push_back(session.continued_in.clone());
    }
    if let Some(ps) = &session.parent_session
        && !ps.session_id.is_empty()
        && seen.insert(ps.session_id.clone())
    {
        queue.push_back(ps.session_id.clone());
    }

    let hint = hint_agent.filter(|a| !a.is_empty());
    let hint_paths = hint.and_then(|a| own_index.paths_by_agent.get(&a.to_ascii_lowercase()));
    let hint_has_sid = hint.is_some_and(|want| {
        own_index
            .owned_session_ids
            .iter()
            .any(|(h, _, o)| h == &session.harness && o.eq_ignore_ascii_case(want))
    });
    // Only Claude emits `continued-in` records; skip the forward walk entirely
    // for other harnesses or when no candidate own-store roots exist.
    let can_walk_forward = session.harness == discovery::HARNESS_CLAUDE
        && match hint {
            Some(_) => hint_paths.is_some_and(|p| !p.is_empty()) || hint_has_sid,
            None => !own_index.owned_paths.is_empty() || !own_index.owned_session_ids.is_empty(),
        };
    if queue.is_empty() && !can_walk_forward {
        return None;
    }

    let live = live_for(ctx, &session.harness);

    if !queue.is_empty() {
        let mut steps = 0usize;
        while let Some(cur_id) = queue.pop_front() {
            if steps >= 24 {
                break;
            }
            steps += 1;
            let stubs: Vec<Session> = index
                .get_all_by_id(&session.harness, &cur_id)
                .into_iter()
                .cloned()
                .collect();
            if stubs.is_empty() {
                // Missing parent/continuation transcript on disk: attribute if
                // a live own-store agent claims `cur_id`, block if another store
                // claims it, otherwise keep `cur_id` in `target_ids` so a forward
                // `continued_in` walk from an own-store root can still match a
                // subagent whose parent transcript was deleted.
                if let Some((_, _, owner)) = own_index
                    .owned_session_ids
                    .iter()
                    .find(|(h, sid, _)| h == &session.harness && sid == &cur_id)
                {
                    return Some(owner.clone());
                }
                if !own_index
                    .other_store_session_ids
                    .contains(&(session.harness.clone(), cur_id.clone()))
                {
                    target_ids.insert(cur_id);
                }
                continue;
            }
            let mut crosses_other_store = false;
            let mut next_links: Vec<String> = Vec::new();
            for stub in &stubs {
                if let Some(owner) = own_index.owner_for_session(stub) {
                    return Some(owner);
                }
                if own_index.is_other_store_session(stub) {
                    crosses_other_store = true;
                    continue;
                }
                let resolved = index.resolve(std::slice::from_ref(stub), &live);
                let next = if !stub.path.is_empty()
                    && let Some(i) = session_at(&resolved, &stub.path)
                {
                    resolved[i].clone()
                } else {
                    resolved
                        .into_iter()
                        .find(|s| s.harness == stub.harness && s.session_id == cur_id)
                        .unwrap_or_else(|| stub.clone())
                };
                if let Some(owner) = own_index.owner_for_session(&next) {
                    return Some(owner);
                }
                if own_index.is_other_store_session(&next) {
                    crosses_other_store = true;
                    continue;
                }
                if !next.continued_in.is_empty() {
                    next_links.push(next.continued_in);
                }
                if let Some(ps) = next.parent_session
                    && !ps.session_id.is_empty()
                {
                    next_links.push(ps.session_id);
                }
            }
            if !crosses_other_store {
                target_ids.insert(cur_id);
                for link in next_links {
                    if seen.insert(link.clone()) {
                        queue.push_back(link);
                    }
                }
            }
        }
    }

    if !can_walk_forward {
        return None;
    }

    // Forward `continued_in` walk from own-store Claude roots (targeted to
    // `hint_agent`'s paths when supplied, or all own-store roots on
    // `session_id`-only reads) via O(1) `Index::get_by_canonical_key` /
    // `Index::get_all_by_id` and `(size, mtime)`-validated `CONTINUED_IN_CACHE`
    // — never touching unrelated personal stubs or crossing another store.
    let mut fwd_seen: HashSet<String> = HashSet::new();
    let mut fwd_queue: VecDeque<(String, String, usize)> = VecDeque::new();

    // Pre-seed every own-store root session id so agent A's older chain never
    // steals continuations past a session already directly owned by agent B
    // (for both explicit `hint_agent` and `session_id`-only reads).
    for (key, _) in &own_index.owned_paths {
        if let Some(stub) = index.get_by_canonical_key(key)
            && stub.harness == session.harness
            && stub.parent_session.is_none()
            && !stub.session_id.is_empty()
        {
            fwd_seen.insert(stub.session_id.clone());
        }
    }
    for (h, sid, _) in &own_index.owned_session_ids {
        if h == &session.harness && !sid.is_empty() {
            fwd_seen.insert(sid.clone());
        }
    }

    let mut visit_root =
        |index: &mut Index,
         lookup: &dyn Fn(&Index) -> Option<&Session>,
         canon_key: Option<&str>,
         owner: &str|
         -> Option<String> {
            let (key_owned, cached_or_stub) = {
                let stub = lookup(index)?;
                if stub.harness != session.harness || stub.parent_session.is_some() {
                    return None;
                }
                let key = match canon_key {
                    Some(k) if !k.is_empty() => k.to_string(),
                    _ => session_canon_key(stub),
                };
                let res = if !stub.continued_in.is_empty() {
                    Ok(stub.continued_in.clone())
                } else if let Some(cached) = lookup_continued_in_cache(&key, stub) {
                    Ok(cached)
                } else {
                    Err(stub.clone())
                };
                (key, res)
            };
            let next_id = match cached_or_stub {
                Ok(cid) => cid,
                Err(stub) => resolve_and_cache_continued_in(index, &stub, &key_owned, &live),
            };
            if !next_id.is_empty() {
                // Stop the forward chain at any stub claimed by another store.
                if id_owned_by_other_store(own_index, index, &session.harness, &next_id) {
                    return None;
                }
                if target_ids.contains(&next_id) {
                    return Some(owner.to_string());
                }
                if fwd_seen.insert(next_id.clone()) {
                    fwd_queue.push_back((next_id, owner.to_string(), 1));
                }
            }
            None
        };

    if let Some(want_agent) = hint {
        if let Some(agent_keys) = hint_paths {
            for key in agent_keys {
                if let Some(found) =
                    visit_root(index, &|idx| idx.get_by_canonical_key(key), Some(key), want_agent)
                {
                    return Some(found);
                }
            }
        }
        for (h, sid, owner) in &own_index.owned_session_ids {
            if h == &session.harness
                && owner.eq_ignore_ascii_case(want_agent)
                && let Some(found) = visit_root(index, &|idx| idx.get_by_id(h, sid), None, owner)
            {
                return Some(found);
            }
        }
    } else {
        for (key, owner) in &own_index.owned_paths {
            if let Some(found) = visit_root(
                index,
                &|idx| idx.get_by_canonical_key(key),
                Some(key),
                owner,
            ) {
                return Some(found);
            }
        }
        for (h, sid, owner) in &own_index.owned_session_ids {
            if h == &session.harness
                && let Some(found) = visit_root(index, &|idx| idx.get_by_id(h, sid), None, owner)
            {
                return Some(found);
            }
        }
    }

    if fwd_queue.is_empty() {
        return None;
    }

    // Multi-hop unrecorded continuation chain (`S1 -> S2 -> S3`) looked up via
    // `Index::get_all_by_id` without cloning unrelated stubs.
    let mut fwd_steps = 0usize;
    while let Some((cur_id, owner, depth)) = fwd_queue.pop_front() {
        if depth >= MAX_FORWARD_CONTINUATION_DEPTH || fwd_steps >= MAX_FORWARD_CONTINUATION_STEPS {
            break;
        }
        fwd_steps += 1;
        let stubs: Vec<Session> = index
            .get_all_by_id(&session.harness, &cur_id)
            .into_iter()
            .cloned()
            .collect();
        for stub in &stubs {
            if stub.parent_session.is_some()
                || (own_index.owner_for_session(stub).is_none()
                    && own_index.is_other_store_session(stub))
            {
                continue;
            }
            let key = session_canon_key(stub);
            let next_id = if !stub.continued_in.is_empty() {
                stub.continued_in.clone()
            } else if let Some(cached) = lookup_continued_in_cache(&key, stub) {
                cached
            } else {
                resolve_and_cache_continued_in(index, stub, &key, &live)
            };
            if !next_id.is_empty() {
                if id_owned_by_other_store(own_index, index, &session.harness, &next_id) {
                    continue;
                }
                if target_ids.contains(&next_id) {
                    return Some(owner);
                }
                if fwd_seen.insert(next_id.clone()) {
                    fwd_queue.push_back((next_id, owner.clone(), depth + 1));
                }
            }
        }
    }
    None
}

fn session_belongs_to_agent(
    svc: &agent_service::AgentService,
    session: &Session,
    own_store_owner: Option<&str>,
    want_agent: &str,
) -> bool {
    if own_store_owner.is_some_and(|o| o.eq_ignore_ascii_case(want_agent)) {
        return true;
    }
    !session.path.is_empty()
        && svc
            .transcripts(want_agent)
            .iter()
            .any(|t| same_path(&t.path, &session.path))
}

/// Validates and resolves an `OP_TRANSCRIPT` or `stream.sock` target named by
/// `agent`, `session_id`, or both.
///
/// - Agent-only (`session_id.is_empty()`): fast store-only lookup via
///   `svc.transcripts(agent)` (zero directory scans).
/// - Session-id (`!session_id.is_empty()`): strict exact-match lookup in the
///   serving host's session index (`session_dirs` + `workgroup_agents`) for both
///   local callers and linked remote peers, never accepting prefixes or raw
///   paths, refusing ambiguous matches (both across harnesses and within a
///   single harness), enforcing canonical `session_dirs` containment (M1/M2,
///   skipping containment only for paths registered in THIS host's own store),
///   allowing unwritten-file waits only when an own-store owner exists, and
///   returning uniform generic `not_found` / sanitized internal errors remotely
///   (L1/L2).
pub(crate) fn resolve_rpc_target(
    ctx: &Ctx,
    agent: &str,
    session_id: &str,
    allow_unwritten_live: bool,
    is_remote: bool,
) -> Result<ResolvedRpcTarget, SessionResolveError> {
    if agent.is_empty() && session_id.is_empty() {
        return Err(SessionResolveError::BadRequest(
            "transcript request must name an agent or session_id".into(),
        ));
    }
    if !agent.is_empty()
        && let Err(e) = agent_service::validate_agent_name(agent)
    {
        return Err(SessionResolveError::BadRequest(format!("{e:#}")));
    }
    let svc = ctx.service().map_err(SessionResolveError::Internal)?;

    if session_id.is_empty() {
        let refs = svc.transcripts(agent);
        if refs.is_empty() {
            return match svc.agent(agent) {
                Ok(_) => Err(SessionResolveError::NotFound(format!(
                    "agent {agent} has no transcript yet"
                ))),
                Err(e) if e.downcast_ref::<agent_service::AgentNotFoundError>().is_some() => {
                    Err(SessionResolveError::AgentNotFound(e))
                }
                Err(e) => Err(SessionResolveError::Internal(e)),
            };
        }
        let tref = refs.last().expect("non-empty refs");
        return Ok(ResolvedRpcTarget {
            path: tref.path.clone(),
            backend: tref.backend.clone(),
            store_owner: agent.to_string(),
            response_agent: agent.to_string(),
            label: format!("agent {agent}"),
            allow_provisional: true,
            indexed_session: None,
            unwritten: false,
            containment_roots: None,
        });
    }

    if let Err(e) = validate_transcript_session_id(session_id) {
        return Err(SessionResolveError::BadRequest(format!("{e}")));
    }
    let host = ctx.cfg().host.clone();
    let remote_nf = || SessionResolveError::NotFound(generic_session_not_found(session_id, &host));
    let label = format!("session {}", strconv::quote(session_id));
    let (want_harness, inner_id) = split_harness_session_id(session_id);
    if inner_id.is_empty() {
        return Err(SessionResolveError::BadRequest(format!(
            "invalid session_id {}",
            strconv::quote(session_id)
        )));
    }
    let dirs: Vec<discovery::Dir> = session_dirs(ctx)
        .into_iter()
        .filter(|d| want_harness.is_none_or(|h| d.harness == h))
        .collect();
    let agents = workgroup_agents(ctx).map_err(SessionResolveError::Internal)?;
    let own_dir = ctx.data_dir();
    let own_index = OwnStoreIndex::build(&own_dir, &agents);
    let mut index = discovery::new_index(&dirs, &agents);

    // Exact match only (never prefix matching, never raw path lookup).
    // Deduplicate only identical canonical file paths; keep distinct files within
    // the same harness so within-harness collisions are refused rather than
    // silently picking the newest (L6).
    let mut matched: Vec<Session> = Vec::new();
    let mut matched_keys: HashSet<String> = HashSet::new();
    for s in index.sessions() {
        if want_harness.is_some_and(|h| s.harness != h) || s.session_id != inner_id {
            continue;
        }
        if !s.path.is_empty() {
            let key = session_canon_key(&s);
            if !matched_keys.insert(key) {
                continue;
            }
        }
        matched.push(s);
    }
    if matched.is_empty() {
        return Err(remote_nf());
    }
    if matched.len() > 1 {
        let mut harnesses: HashSet<&str> = HashSet::new();
        for s in &matched {
            harnesses.insert(s.harness.as_str());
        }
        if harnesses.len() > 1 {
            return Err(SessionResolveError::BadRequest(format!(
                "session_id {} matches multiple harnesses; qualify as claude:<id>, agy:<id>, or kimi:<id>",
                strconv::quote(session_id)
            )));
        }
        return Err(SessionResolveError::BadRequest(format!(
            "session_id {} matches multiple sessions",
            strconv::quote(session_id)
        )));
    }
    let found = matched.remove(0);

    // Normalize owning agent upfront when caller supplied `agent` too so owner
    // resolution can target only that agent's stubs if needed.
    let norm_agent = if !agent.is_empty() {
        Some(match svc.agent(agent) {
            Ok(a) => a.name,
            Err(_) => svc
                .storage()
                .list_agents()
                .ok()
                .and_then(|all| {
                    all.into_iter()
                        .find(|a| a.name.eq_ignore_ascii_case(agent))
                        .map(|a| a.name)
                })
                .unwrap_or_else(|| agent.to_string()),
        })
    } else {
        None
    };

    // Resolve the matched stub and determine its owner in THIS host's store (used
    // for `store_owner`, `allow_provisional`, store-owner-only unwritten waits,
    // and `agent` + `session_id` ownership verification; linked peers may read
    // any indexed session on the serving host by id).
    let live = live_for(ctx, &found.harness);
    let resolved_list = index.resolve(std::slice::from_ref(&found), &live);
    let session = if !found.path.is_empty()
        && let Some(i) = session_at(&resolved_list, &found.path)
    {
        resolved_list[i].clone()
    } else {
        resolved_list
            .into_iter()
            .find(|s| s.harness == found.harness && s.session_id == found.session_id)
            .unwrap_or(found)
    };
    let own_store_owner =
        find_own_store_owner(ctx, &own_index, &mut index, &session, norm_agent.as_deref());

    // Verify ownership if caller supplied `agent` too.
    if let Some(ref want_agent) = norm_agent
        && !session_belongs_to_agent(svc, &session, own_store_owner.as_deref(), want_agent)
    {
        if is_remote {
            return Err(remote_nf());
        }
        return Err(SessionResolveError::NotFound(format!(
            "session {} does not belong to agent {} on host {host}",
            strconv::quote(session_id),
            strconv::quote(agent),
        )));
    }

    let (store_owner, response_agent) = match own_store_owner {
        Some(owner) => (owner.clone(), owner),
        None => match &session.workgroup {
            Some(w) => (String::new(), w.name.clone()),
            None => (String::new(), String::new()),
        },
    };

    if session.path.is_empty() {
        let can_wait = allow_unwritten_live
            && !store_owner.is_empty()
            && session.status != discovery::STATUS_ENDED
            && session.harness != "shell";
        if can_wait {
            return Ok(ResolvedRpcTarget {
                path: String::new(),
                backend: session.harness.clone(),
                store_owner,
                response_agent,
                label,
                allow_provisional: false,
                indexed_session: Some(session),
                unwritten: true,
                containment_roots: None,
            });
        }
        if is_remote {
            return Err(remote_nf());
        }
        return Err(SessionResolveError::NotFound(format!(
            "{label} has no transcript yet"
        )));
    }

    let (missing, containment_roots) =
        verify_session_path_containment_with_index(&session.path, &dirs, &own_index, &label)?;
    if missing {
        // M1: allow waiting for an unwritten transcript only when a store owner exists.
        let can_wait =
            allow_unwritten_live && !store_owner.is_empty() && session.status != discovery::STATUS_ENDED;
        if !can_wait {
            if is_remote {
                return Err(remote_nf());
            }
            return Err(SessionResolveError::NotFound(format!(
                "{label}'s transcript file is not available"
            )));
        }
    }

    let allow_provisional = !store_owner.is_empty()
        && session.parent_session.is_none()
        && svc
            .transcripts(&store_owner)
            .last()
            .is_some_and(|t| same_path(&t.path, &session.path));

    Ok(ResolvedRpcTarget {
        path: session.path.clone(),
        backend: session.harness.clone(),
        store_owner,
        response_agent,
        label,
        allow_provisional,
        indexed_session: Some(session),
        unwritten: missing,
        containment_roots,
    })
}

/// Serves `OP_TRANSCRIPT`: returns one bounded, serving-host-scrubbed page of
/// a store-registered agent's current transcript.
///
/// Consistent with `OP_LOGS`, cleaned-up agents whose transcripts remain
/// registered in the store continue to be served (with `status: "ended"`,
/// `end_reason: "closed"`).
///
/// Security and resource invariants:
/// - Agent name is validated via `validate_agent_name` and resolved strictly
///   through `svc.transcripts(&req.agent)` (never `resolve_transcript`, raw
///   paths, or session discovery).
/// - The transcript is opened with `O_NOFOLLOW | O_NONBLOCK` and checked with
///   `is_file()`, refusing symlinks, FIFOs, devices, and directories.
/// - Scrubbing (`Shape { scrub: true, rpc_bounded: true }`, `logs::redact_event`,
///   `logs::redact_line`) runs unconditionally on the serving host before
///   serialization, serving the same bounded shape for local (`control.sock`)
///   and remote (`OP_TRANSCRIPT`) callers: `requests: true` is refused,
///   `tool.result.structured` is dropped, and tool text/JSON fields
///   (`tool.result.output`, `tool.input`, `tool.detail`, `tool.file.text`,
///   `tool.meta`, `system.data`) are capped at `MAX_RPC_TOOL_BYTES` (8 KiB)
///   with a truncation note. Full shapes stay in local CLI commands only.
/// - No raw host filesystem path (`path`, `workgroup.store`, `cwd`, `PathError`)
///   appears in session metadata or errors (event content itself can still
///   contain paths and usernames from tool inputs or prompts).
/// - Serialized JSON size reserves `RPC_WRAPPER_RESERVE` (256 bytes) below
///   `MAX_TRANSCRIPT_REPLY` for the enclosing `RPCResponse`, and is strictly
///   `<= max_bytes`. Raw lines over `MAX_SERVE_LINE_BYTES` (8 MiB) are
///   discarded without buffering/parsing and replaced by a byte-count marker.
/// - Source lines are committed atomically; abandon-only rewind updates are
///   slimmed before budgeting, and oversized single events/lines emit compact
///   marker records so `next_from` always advances.
/// - Sequential paging reuses a bounded per-process parser checkpoint cache
///   (up to 16 entries and 16 MiB total, LRU eviction, no idle TTL) keyed by
///   `(dev, ino, from, talk, results, max_bytes, prov)`. Checkpoints assume
///   append-only harness transcripts, detect mutations by file identity, size,
///   64-byte head sample, and 64-byte tail sample, and are never stored from
///   caller-supplied seeded provisional state.
/// - Per-reader Claude provisional reply state is carried inside each reader's
///   HMAC-SHA256-authenticated `session_token` (per-process random key) so
///   concurrent readers never interfere with each other and callers cannot
///   forge cursor state.
pub fn serve_transcript(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
) -> anyhow::Result<TranscriptResponse> {
    Ok(serve_transcript_inner(
        ctx,
        c,
        req,
        MAX_SERVE_LINE_BYTES,
        &TRANSCRIPT_CHECKPOINTS,
        MAX_CHECKPOINT_CACHE_BYTES,
    )?
    .0)
}

#[cfg(test)]
pub(crate) fn serve_transcript_with_line_cap(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
    max_line_bytes: usize,
) -> anyhow::Result<TranscriptResponse> {
    Ok(serve_transcript_inner(
        ctx,
        c,
        req,
        max_line_bytes,
        &TRANSCRIPT_CHECKPOINTS,
        MAX_CHECKPOINT_CACHE_BYTES,
    )?
    .0)
}

fn serve_transcript_inner(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
    max_line_bytes: usize,
    checkpoints: &Mutex<Vec<TranscriptCheckpoint>>,
    max_cache_bytes: usize,
) -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
    if let Some(err) = c.err() {
        return Err(err.into());
    }
    if req.agent.is_empty() && req.session_id.is_empty() {
        anyhow::bail!("transcript request must name an agent or session_id");
    }
    if !req.agent.is_empty() {
        agent_service::validate_agent_name(&req.agent)?;
    }
    if !req.session_id.is_empty() {
        validate_transcript_session_id(&req.session_id)?;
    }
    if req.from < -1 {
        anyhow::bail!("transcript request's from ({}) must be -1 or more", req.from);
    }
    if req.from_seq < -1 {
        anyhow::bail!(
            "transcript request's from_seq ({}) must be -1 or more",
            req.from_seq
        );
    }
    if req.from < 0 && req.from_seq >= 0 {
        anyhow::bail!("transcript request's from_seq requires a non-negative from offset");
    }
    if req.until < -1 {
        anyhow::bail!("transcript request's until ({}) must be -1 or more", req.until);
    }
    if req.tail && (req.from >= 0 || req.from_seq >= 0) {
        anyhow::bail!("transcript request cannot set both tail and from");
    }
    if !req.tail && req.until >= 0 && req.until <= req.from {
        anyhow::bail!(
            "transcript request's until ({}) must be greater than from ({})",
            req.until,
            req.from
        );
    }
    if req.requests {
        anyhow::bail!(
            "transcript RPC does not serve request blobs; use local agent transcript --requests"
        );
    }
    let results = Results::parse_with_label(
        if req.results.is_empty() { "whole" } else { &req.results },
        req.talk && req.results.is_empty(),
        "transcript request's results",
    )?;
    let shape = Shape {
        talk: req.talk,
        results,
        scrub: true,
        rpc_bounded: true,
    };
    let wire_cap = MAX_TRANSCRIPT_REPLY.saturating_sub(RPC_WRAPPER_RESERVE);
    let max_bytes = if req.max_bytes == 0 {
        wire_cap
    } else {
        req.max_bytes.min(wire_cap)
    };

    let is_remote = c
        .caller()
        .is_some_and(|caller| !caller.host.eq_ignore_ascii_case(&ctx.cfg().host));
    let svc = ctx
        .service()
        .map_err(|e| anyhow::anyhow!("{}", sanitize_remote_internal(is_remote, "service", format!("{e:#}"))))?;
    let target = resolve_rpc_target(ctx, &req.agent, &req.session_id, false, is_remote)
        .map_err(|e| e.into_anyhow_for(is_remote, "resolve"))?;

    let (f, info) = open_regular_transcript_checked(
        &target.label,
        &target.path,
        target.containment_roots.as_deref(),
    )
    .map_err(|e| match e {
        OpenTranscriptError::NotFound(m) | OpenTranscriptError::Refused(m) => anyhow::anyhow!("{m}"),
        OpenTranscriptError::Io(m) => {
            anyhow::anyhow!("{}", sanitize_remote_internal(is_remote, &target.label, m))
        }
    })?;
    let end = info.len() as i64;
    let dev = info.dev();
    let ino = info.ino();
    let session_gen = make_session_gen(dev, ino);
    let parsed_tok = parse_session_token_full(&req.session_token)?;
    let req_gen = parsed_tok.file_gen;
    let req_origin = parsed_tok.origin_at;
    let req_prov = parsed_tok.prov;
    let mtime = info
        .modified()
        .ok()
        .and_then(|t| Timestamp::try_from(t).ok())
        .map(agent_bus::Time::from_utc)
        .unwrap_or_else(agent_bus::Time::zero);

    let boxed_reader = svc.transcript_reader(&target.backend);
    let reader: &dyn Reader = match boxed_reader.as_deref() {
        Some(r) => r,
        None => match harness_reader(&target.backend) {
            Some(r) => r,
            None => {
                let mut head = vec![0u8; (end.max(0) as usize).min(TRANSCRIPT_HEAD)];
                let (n, err) = read_at_full(&f, &mut head, 0);
                if let Some(e) = err {
                    let msg = format!("can't read transcript for {}: {}", target.label, errno_text(&e));
                    anyhow::bail!("{}", sanitize_remote_internal(is_remote, &target.label, msg));
                }
                transcript::detect(&head[..n])
            }
        },
    };

    // Status metadata: from resolved discovery::Session on session-id path, or
    // directly from the store (zero directory scan) on the agent-only fast path.
    let (store_status, store_end_reason, store_status_at, store_model) =
        if let Some(ref idx_sess) = target.indexed_session {
            let st_at = idx_sess
                .status_at
                .map(agent_bus::Time::from_utc)
                .unwrap_or_else(agent_bus::Time::zero);
            (
                idx_sess.status.clone(),
                idx_sess.end_reason.clone(),
                st_at,
                idx_sess.model.clone(),
            )
        } else {
            let (st, er, st_at, model, _) = store_agent_status(svc, &target.store_owner);
            (st, er, st_at, model)
        };

    let build_session_changed = || -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
        let switched_sess = if let Some(ref s) = target.indexed_session {
            TranscriptSession {
                session_id: if !s.session_id.is_empty() {
                    s.session_id.clone()
                } else {
                    transcript::session_id_from_path(&target.path)
                },
                harness: reader.harness().to_string(),
                size: end,
                mtime,
                project: safe_project_name(&s.project, &s.cwd),
                title: super::logs::redact_line(&s.title),
                agent_name: super::logs::redact_line(&s.agent_name),
                model: store_model.clone(),
                version: s.version.clone(),
                git_branch: s.git_branch.clone(),
                status: store_status.clone(),
                end_reason: store_end_reason.clone(),
                status_at: store_status_at,
                parent_session: s.parent_session.clone().map(|ps| TranscriptParentSession {
                    session_id: ps.session_id,
                    tool_id: ps.tool_id,
                }),
                continued_in: s.continued_in.clone(),
            }
        } else {
            TranscriptSession {
                session_id: transcript::session_id_from_path(&target.path),
                harness: reader.harness().to_string(),
                size: end,
                mtime,
                model: store_model.clone(),
                status: store_status.clone(),
                end_reason: store_end_reason.clone(),
                status_at: store_status_at,
                ..TranscriptSession::default()
            }
        };
        let resp = TranscriptResponse {
            agent: target.response_agent.clone(),
            session: switched_sess,
            events: Vec::new(),
            from: TRANSCRIPT_OFFSET_NONE,
            first_at: TRANSCRIPT_OFFSET_NONE,
            has_earlier: false,
            next_from: TRANSCRIPT_OFFSET_NONE,
            next_seq: TRANSCRIPT_OFFSET_NONE,
            size: end,
            truncated: false,
            eof: false,
            scrubbed: true,
            session_token: session_gen.clone(),
            session_changed: true,
        };
        let actual_len = serde_json::to_vec(&resp)?.len();
        if actual_len > max_bytes {
            anyhow::bail!(
                "transcript request's max_bytes ({max_bytes}) is too small for the response envelope ({actual_len} bytes)"
            );
        }
        Ok((resp, ServeMetrics::default()))
    };

    // Detect transcript switch (or file shrink past `until` on backward paging)
    // before validating cursors so callers get a typed `session_changed: true`.
    if !req_gen.is_empty() && (req_gen != session_gen || (req.tail && req.until > end)) {
        return build_session_changed();
    }

    let build_session = |p: &Parser| -> TranscriptSession {
        build_transcript_session_with_indexed(
            p,
            &target.path,
            reader.harness(),
            end,
            mtime,
            &store_status,
            &store_end_reason,
            store_status_at,
            &store_model,
            target.indexed_session.as_ref(),
        )
    };

    // Tail / backward paging path: scan backwards in bounded 64 KiB chunks,
    // never reading from byte 0 unless the tail reaches byte 0.
    if req.tail {
        let mut init_popts = transcript::file_options(reader.harness(), &target.path);
        init_popts.requests = false;
        init_popts.slim_rewind = true;
        let probe_parser = reader.new_parser(init_popts);
        let probe_token = format_session_token_at(&session_gen, end.max(1), None);
        let initial_envelope = empty_transcript_envelope(
            &target.response_agent,
            build_session(&probe_parser),
            TRANSCRIPT_OFFSET_NONE,
            end,
            &probe_token,
        )?;
        if initial_envelope > max_bytes {
            anyhow::bail!(
                "transcript request's max_bytes ({max_bytes}) is too small for the response envelope ({initial_envelope} bytes)"
            );
        }
        let working_event_budget = max_bytes.saturating_sub(initial_envelope);

        let tw = read_tail_window(
            &f,
            end,
            req.until,
            reader,
            &target.path,
            &target.label,
            &shape,
            max_bytes,
            working_event_budget,
            max_line_bytes,
            Some(c),
        )?;
        let p = tw.parser;
        let mut finals = tw.finals;
        let turn = tw.turn;
        let turn_at = tw.turn_at;
        let origin_at = tw.origin_at;
        let committed = tw.committed;
        let bytes_read = tw.bytes_read;
        let first_at = tw.first_at;
        let has_earlier = tw.has_earlier;
        let mut stop_at = Time::zero();
        let mut active_pending: Option<(String, String, PendingProvisional)> = None;

        // L6: backward pages (`until >= 0`) echo the caller's tail origin when
        // valid so any page's token remains safe to follow with from the tail.
        let token_origin = if req.until >= 0 && !req_gen.is_empty() && req_gen == session_gen && req_origin > 0 {
            req_origin
        } else {
            origin_at
        };
        let base_token = format_session_token_at(&session_gen, token_origin, None);
        let committed_event_count: usize = committed.iter().map(|l| l.events.len()).sum();
        let used_event_bytes: usize = committed
            .iter()
            .flat_map(|l| l.events.iter().map(|e| e.len))
            .sum::<usize>()
            .saturating_add(committed_event_count.saturating_sub(1));

        let mut provisional_ev: Option<BufferedEvent> = None;
        let mut pending_provisional: Option<PendingProvisionalCommit> = None;
        let mut prov_token: Option<String> = None;
        if req.until < 0
            && target.allow_provisional
            && !target.store_owner.is_empty()
            && reader.harness() == discovery::HARNESS_CLAUDE
        {
            let mut trial_finals = finals.clone();
            let mut trial_stop_at = stop_at;
            if let Some((prov, raw_text, prompt_id, updated_at)) = provisional_event_for_agent(
                ctx,
                &target.store_owner,
                &target.path,
                &mut trial_finals,
                &p,
                turn.as_ref(),
                turn_at,
                &mut trial_stop_at,
            ) {
                let prov_id = prov.id.clone();
                let prov_pos_at = prov.at;
                let n = transcript::final_id_index(&prov_id).unwrap_or(0);
                let text_hash = transcript::provisional_text_hash(&raw_text);
                let pend = PendingProvisional {
                    pos_at: prov_pos_at,
                    n,
                    text_hash,
                };
                let cursor = ProvisionalCursor {
                    pending: Some(pend.clone()),
                    stop_ns: time_to_unix_nanos(updated_at),
                };
                if let Some(shaped) = shape.apply(prov) {
                    let be = BufferedEvent::from_event(shaped, max_bytes)?;
                    let need = be.raw_bytes() + usize::from(committed_event_count > 0);
                    if (!be.is_oversized() && used_event_bytes + need <= working_event_budget)
                        || committed_event_count == 0
                    {
                        prov_token = Some(format_session_token_at(
                            &session_gen,
                            origin_at,
                            Some(&cursor),
                        ));
                        provisional_ev = Some(be);
                        pending_provisional = Some(PendingProvisionalCommit {
                            finals: trial_finals,
                            stop_at: trial_stop_at,
                            active_pending: (prompt_id, prov_id, pend),
                            cursor,
                        });
                    }
                }
            }
        }

        let session = build_session(&p);
        let (resp, emitted_provisional, popped_lines) = finalize_transcript_page(
            &target.response_agent,
            session,
            &base_token,
            prov_token.as_deref(),
            TRANSCRIPT_OFFSET_NONE,
            TRANSCRIPT_OFFSET_NONE,
            req.until,
            end,
            max_bytes,
            c,
            committed,
            provisional_ev,
            has_earlier,
            true,
            first_at,
            has_earlier,
        )?;

        let out_prov = if emitted_provisional
            && let Some(commit) = pending_provisional
        {
            finals = commit.finals;
            stop_at = commit.stop_at;
            active_pending = Some(commit.active_pending);
            Some(commit.cursor)
        } else {
            None
        };

        if req.until < 0 && !popped_lines && resp.next_from >= 0 {
            let after_pos_at = p.pos().at;
            let avail = (after_pos_at - origin_at).max(0) as usize;
            let head_len = avail.min(TRANSCRIPT_HEAD_SAMPLE);
            let mut head = vec![0u8; head_len];
            let head_ok = if head_len == 0 {
                true
            } else {
                let (n, err) = read_at_full(&f, &mut head, origin_at.max(0) as u64);
                err.is_none() && n == head_len
            };
            let tail_len = avail.min(TRANSCRIPT_TAIL);
            let mut tail = vec![0u8; tail_len];
            let tail_ok = if tail_len == 0 {
                true
            } else {
                let (n, err) = read_at_full(&f, &mut tail, (after_pos_at - tail_len as i64) as u64);
                err.is_none() && n == tail_len
            };
            if head_ok && tail_ok {
                put_checkpoint(
                    checkpoints,
                    TranscriptCheckpoint {
                        key: CheckpointKey {
                            dev,
                            ino,
                            origin_at,
                            from: resp.next_from,
                            talk: req.talk,
                            results,
                            max_bytes,
                            prov: out_prov,
                        },
                        parser: p,
                        finals,
                        turn,
                        turn_at,
                        stop_at,
                        active_pending,
                        overflow_line: None,
                        last_line_seq: Some(if resp.next_seq >= 0 {
                            resp.next_seq
                        } else {
                            TRANSCRIPT_OFFSET_NONE
                        }),
                        after_pos_at,
                        head,
                        tail,
                        approx_bytes: 0,
                    },
                    max_cache_bytes,
                );
            }
        }

        return Ok((
            resp,
            ServeMetrics {
                used_checkpoint: false,
                bytes_read,
            },
        ));
    }

    // Forward paging path: validate optional `@<origin_hex>` from a prior tail
    // token so forward polls after a tail open never re-read before `origin_at`.
    // When the caller holds a valid `session_token`, an invalidated offset
    // (in-place truncation, rewrite, or mid-line oversized-tail resume) returns
    // typed `session_changed: true` so the caller restarts cleanly.
    let effective_origin = if req.from >= 0 && req_origin > 0 {
        if req_origin > req.from {
            anyhow::bail!("transcript request's session_token origin is past from");
        }
        if let Err(e) = check_line_start_with(&f, req_origin, end, "session_token origin", Some(c))
        {
            if c.err().is_none()
                && !req_gen.is_empty()
                && e.downcast_ref::<std::io::Error>().is_none()
            {
                return build_session_changed();
            }
            return Err(e);
        }
        req_origin
    } else {
        0
    };

    if let Err(e) = check_line_start_with(&f, req.from, end, "from", Some(c)) {
        if c.err().is_none()
            && !req_gen.is_empty()
            && e.downcast_ref::<std::io::Error>().is_none()
        {
            return build_session_changed();
        }
        return Err(e);
    }
    if effective_origin == 0 {
        check_parseable(&f, end).map_err(|e| {
            anyhow::anyhow!("{}'s transcript is not parseable: {e:#}", target.label)
        })?;
    }

    // Only Claude transcripts support prompt rewinds (`docs/EVENTS.md`); agy and
    // Kimi `until` windows stop as soon as `p.pos().at >= req.until`.
    let needs_rewind_scan = req.until >= 0 && reader.harness() == discovery::HARNESS_CLAUDE;
    // A reader restarting from `-1` drops its old provisional state.
    let reader_prov = if req.from >= 0
        && target.allow_provisional
        && reader.harness() == discovery::HARNESS_CLAUDE
    {
        req_prov
    } else {
        None
    };
    let use_checkpoint = !req.requests && req.until < 0 && req.from >= 0;
    let checkpoint = if use_checkpoint {
        let key = CheckpointKey {
            dev,
            ino,
            origin_at: effective_origin,
            from: req.from,
            talk: req.talk,
            results,
            max_bytes,
            prov: reader_prov.clone(),
        };
        take_checkpoint(checkpoints, &key, req.from_seq, &f, end)
    } else {
        None
    };

    let used_checkpoint = checkpoint.is_some();
    let prev_cp_last_line_seq = checkpoint.as_ref().and_then(|cp| cp.last_line_seq);
    let (
        mut p,
        mut finals,
        mut turn,
        mut turn_at,
        mut stop_at,
        mut active_pending,
        mut off,
        initial_overflow,
    ) = match checkpoint {
        Some(cp) => (
            cp.parser,
            cp.finals,
            cp.turn,
            cp.turn_at,
            cp.stop_at,
            cp.active_pending,
            cp.after_pos_at,
            cp.overflow_line,
        ),
        None => {
            let mut popts = transcript::file_options(reader.harness(), &target.path);
            popts.requests = false;
            popts.slim_rewind = true;
            popts.start_at = effective_origin;
            (
                reader.new_parser(popts),
                Finals::new(),
                None,
                None,
                Time::zero(),
                None,
                effective_origin,
                None,
            )
        }
    };

    let mut seeded_cursor = used_checkpoint;
    let mut seeded_from_caller = false;

    // Measure initial empty response envelope to derive our working event budget.
    // Final exact verification after parsing re-checks against `max_bytes` with
    // the exact outgoing session_token and session metadata.
    let probe_token = format_session_token_at(&session_gen, effective_origin, reader_prov.as_ref());
    let initial_envelope = empty_transcript_envelope(
        &target.response_agent,
        build_session(&p),
        req.from,
        end,
        &probe_token,
    )?;
    if initial_envelope > max_bytes {
        anyhow::bail!(
            "transcript request's max_bytes ({max_bytes}) is too small for the response envelope ({initial_envelope} bytes)"
        );
    }
    let working_event_budget = max_bytes.saturating_sub(initial_envelope);

    let mut committed: Vec<CommittedLine> = Vec::new();
    let mut used_event_bytes: usize = 0;
    let mut committed_event_count: usize = 0;
    let mut truncated = false;
    let mut stopped_early = false;
    let mut next_overflow_line: Option<BufferedLine> = None;
    let mut bytes_read: u64 = 0;

    let mut dead: Option<HashSet<String>> = needs_rewind_scan.then(HashSet::new);
    let mut window_lines: Vec<BufferedLine> = Vec::new();
    let mut window_tail_bytes: usize = 0;
    let mut window_has_non_empty = false;
    let mut window_overflowed = false;

    if let Some(ov) = initial_overflow {
        match commit_buffered_line(
            ov,
            working_event_budget,
            c,
            &mut committed,
            &mut used_event_bytes,
            &mut committed_event_count,
        )? {
            LineFit::Committed => {}
            LineFit::Overflow(bline) => {
                truncated = true;
                stopped_early = true;
                next_overflow_line = Some(bline);
            }
        }
    }

    let mut buf = vec![0u8; 64 << 10];
    let mut scanner = BoundedLineScanner::new(max_line_bytes);

    let mut accept_line = |bline: BufferedLine,
                           window_overflowed: &mut bool,
                           stopped_early: &mut bool,
                           truncated: &mut bool,
                           next_overflow_line: &mut Option<BufferedLine>|
     -> anyhow::Result<()> {
        if needs_rewind_scan {
            push_window_line(
                bline,
                max_bytes,
                &mut window_lines,
                &mut window_tail_bytes,
                &mut window_has_non_empty,
                window_overflowed,
            );
        } else {
            match commit_buffered_line(
                bline,
                working_event_budget,
                c,
                &mut committed,
                &mut used_event_bytes,
                &mut committed_event_count,
            )? {
                LineFit::Committed => {}
                LineFit::Overflow(ov) => {
                    *truncated = true;
                    *stopped_early = true;
                    *next_overflow_line = Some(ov);
                }
            }
        }
        Ok(())
    };

    while off < end && !stopped_early {
        if let Some(err) = c.err() {
            return Err(err.into());
        }
        if req.until >= 0
            && !needs_rewind_scan
            && !scanner.is_discarding()
            && p.pos().at >= req.until
        {
            break;
        }
        let want = (buf.len() as i64).min(end - off) as usize;
        let (n, err) = read_at_full(&f, &mut buf[..want], off as u64);
        if let Some(e) = err {
            let msg = format!(
                "can't read transcript for {}: {}",
                target.label,
                errno_text(&e)
            );
            anyhow::bail!("{}", sanitize_remote_internal(is_remote, &target.label, msg));
        }
        if n == 0 {
            break;
        }
        off += n as i64;
        bytes_read += n as u64;

        let mut slice = &buf[..n];
        while !slice.is_empty() && !stopped_early {
            if let Some(err) = c.err() {
                return Err(err.into());
            }
            if req.until >= 0
                && !needs_rewind_scan
                && !scanner.is_discarding()
                && p.pos().at >= req.until
            {
                break;
            }
            let Some(step) = scanner.next_step(&mut slice) else {
                break;
            };
            match step {
                ScannedLine::Oversized { total_bytes, .. } => {
                    let pos = p.skip_raw_line(total_bytes);
                    let in_window = !should_skip_event(req.from, req.from_seq, pos.at, pos.seq)
                        && (req.until < 0 || pos.at < req.until);
                    if in_window && !(needs_rewind_scan && window_overflowed) {
                        let bline =
                            omitted_raw_line(pos, total_bytes, turn.as_ref(), p.is_mid_file());
                        accept_line(
                            bline,
                            &mut window_overflowed,
                            &mut stopped_early,
                            &mut truncated,
                            &mut next_overflow_line,
                        )?;
                    }
                }
                ScannedLine::Line(raw_line) => {
                    let line_start_at = p.pos().at;
                    if seed_provisional_cursor_at(
                        &mut seeded_cursor,
                        reader_prov.as_ref(),
                        line_start_at,
                        turn.as_ref(),
                        &mut finals,
                        &mut stop_at,
                        &mut active_pending,
                    ) {
                        seeded_from_caller = true;
                    }

                    let events = p.feed(&raw_line);
                    let abandon_suffix = abandon_suffix_start(&events);

                    let mut line_events: Vec<BufferedEvent> = Vec::new();
                    let mut saw_in_window_event = false;
                    for (idx, raw) in events.into_iter().enumerate() {
                        let e = merge_and_track_turn(&mut finals, raw, &mut turn, &mut turn_at);
                        if e.abandoned
                            && let Some(d) = &mut dead
                        {
                            d.insert(e.id.clone());
                        }
                        if should_skip_event(req.from, req.from_seq, e.at, e.seq)
                            || (req.until >= 0 && e.at >= req.until)
                        {
                            continue;
                        }
                        saw_in_window_event = true;
                        // Skip shaping and serializing once the window buffer
                        // already guarantees truncation; rewind scanning still
                        // collects `dead` IDs above.
                        if needs_rewind_scan && window_overflowed {
                            continue;
                        }
                        if let Some(ev) = shape_parsed_event(e, idx, abandon_suffix, &shape) {
                            line_events.push(BufferedEvent::from_event(ev, max_bytes)?);
                        }
                    }

                    if saw_in_window_event && !(needs_rewind_scan && window_overflowed) {
                        accept_line(
                            BufferedLine {
                                at: line_start_at,
                                events: line_events,
                            },
                            &mut window_overflowed,
                            &mut stopped_early,
                            &mut truncated,
                            &mut next_overflow_line,
                        )?;
                    }
                }
            }
        }
    }

    // For Claude `until` windows, apply `dead` (branches abandoned after `until`)
    // now that we've scanned to EOF, then pack lines against the page budget.
    if needs_rewind_scan {
        let dead = dead.unwrap_or_default();
        for mut line in window_lines {
            for ev in &mut line.events {
                if dead.contains(ev.id()) {
                    ev.mark_abandoned()?;
                }
            }
            if matches!(
                commit_buffered_line(
                    line,
                    working_event_budget,
                    c,
                    &mut committed,
                    &mut used_event_bytes,
                    &mut committed_event_count,
                )?,
                LineFit::Overflow(_)
            ) {
                truncated = true;
                break;
            }
        }
        if !truncated && window_overflowed {
            truncated = true;
        }
    }

    // On cache-miss polls that ended at EOF with no new lines after `from`,
    // apply this reader's provisional cursor at `p.pos().at` so `stop_at`
    // prevents re-emitting an already-served provisional reply.
    if !stopped_early
        && req.until < 0
        && seed_provisional_cursor_at(
            &mut seeded_cursor,
            reader_prov.as_ref(),
            p.pos().at,
            turn.as_ref(),
            &mut finals,
            &mut stop_at,
            &mut active_pending,
        )
    {
        seeded_from_caller = true;
    }

    // Clear `active_pending` once `finals.merge` confirmed its copy on this page.
    if let Some((ref pid, ref id, _)) = active_pending
        && !finals.has_waiting(pid, id)
    {
        active_pending = None;
    }

    let base_prov = if let Some((_, _, ref pend)) = active_pending {
        Some(ProvisionalCursor {
            pending: Some(pend.clone()),
            stop_ns: time_to_unix_nanos(stop_at),
        })
    } else if !stop_at.is_zero() {
        Some(ProvisionalCursor {
            pending: None,
            stop_ns: time_to_unix_nanos(stop_at),
        })
    } else {
        None
    };
    let base_token = format_session_token_at(&session_gen, effective_origin, base_prov.as_ref());

    // Include Claude Stop-hook provisional reply at EOF when reading without `until`.
    let mut provisional_ev: Option<BufferedEvent> = None;
    let mut pending_provisional: Option<PendingProvisionalCommit> = None;
    let mut prov_token: Option<String> = None;
    if req.until < 0
        && !truncated
        && target.allow_provisional
        && !target.store_owner.is_empty()
        && reader.harness() == discovery::HARNESS_CLAUDE
    {
        let mut trial_finals = finals.clone();
        let mut trial_stop_at = stop_at;
        if let Some((prov, raw_text, prompt_id, updated_at)) = provisional_event_for_agent(
            ctx,
            &target.store_owner,
            &target.path,
            &mut trial_finals,
            &p,
            turn.as_ref(),
            turn_at,
            &mut trial_stop_at,
        ) {
            let prov_id = prov.id.clone();
            let prov_pos_at = prov.at;
            let n = transcript::final_id_index(&prov_id).unwrap_or(0);
            let text_hash = transcript::provisional_text_hash(&raw_text);
            let pend = PendingProvisional {
                pos_at: prov_pos_at,
                n,
                text_hash,
            };
            let cursor = ProvisionalCursor {
                pending: Some(pend.clone()),
                stop_ns: time_to_unix_nanos(updated_at),
            };
            if let Some(shaped) = shape.apply(prov) {
                let be = BufferedEvent::from_event(shaped, max_bytes)?;
                let need = be.raw_bytes() + usize::from(committed_event_count > 0);
                if (!be.is_oversized() && used_event_bytes + need <= working_event_budget)
                    || committed_event_count == 0
                {
                    prov_token = Some(format_session_token_at(
                        &session_gen,
                        effective_origin,
                        Some(&cursor),
                    ));
                    provisional_ev = Some(be);
                    pending_provisional = Some(PendingProvisionalCommit {
                        finals: trial_finals,
                        stop_at: trial_stop_at,
                        active_pending: (prompt_id, prov_id, pend),
                        cursor,
                    });
                } else {
                    // Defer to a fresh page starting at `next_from` so we don't omit needlessly.
                    truncated = true;
                }
            }
        }
    }

    let fwd_first_at = if req.from < 0 {
        if committed.is_empty() {
            TRANSCRIPT_OFFSET_NONE
        } else {
            0
        }
    } else {
        committed
            .first()
            .map(|l| l.at)
            .unwrap_or(TRANSCRIPT_OFFSET_NONE)
    };
    let fwd_has_earlier = if fwd_first_at >= 0 {
        fwd_first_at > 0
    } else {
        req.from >= 0 && end > 0
    };

    let committed_was_empty = committed.is_empty();
    let session = build_session(&p);
    let (resp, emitted_provisional, popped_lines) = finalize_transcript_page(
        &target.response_agent,
        session,
        &base_token,
        prov_token.as_deref(),
        req.from,
        req.from_seq,
        req.until,
        end,
        max_bytes,
        c,
        committed,
        provisional_ev,
        truncated,
        false,
        fwd_first_at,
        fwd_has_earlier,
    )?;

    let out_prov = if emitted_provisional
        && let Some(commit) = pending_provisional
    {
        finals = commit.finals;
        stop_at = commit.stop_at;
        active_pending = Some(commit.active_pending);
        Some(commit.cursor)
    } else {
        base_prov
    };

    if req.until < 0 && !popped_lines && !seeded_from_caller && resp.next_from >= 0 {
        let overflow_bytes_ok = next_overflow_line.as_ref().is_none_or(|l| {
            l.events
                .iter()
                .map(|e| if e.is_oversized() { 0 } else { e.raw_bytes() })
                .sum::<usize>()
                <= max_bytes
        });
        if overflow_bytes_ok {
            let after_pos_at = p.pos().at;
            let avail = (after_pos_at - effective_origin).max(0) as usize;
            let head_len = avail.min(TRANSCRIPT_HEAD_SAMPLE);
            let mut head = vec![0u8; head_len];
            let head_ok = if head_len == 0 {
                true
            } else {
                let (n, err) = read_at_full(&f, &mut head, effective_origin.max(0) as u64);
                err.is_none() && n == head_len
            };
            let tail_len = avail.min(TRANSCRIPT_TAIL);
            let mut tail = vec![0u8; tail_len];
            let tail_ok = if tail_len == 0 {
                true
            } else {
                let (n, err) = read_at_full(&f, &mut tail, (after_pos_at - tail_len as i64) as u64);
                err.is_none() && n == tail_len
            };
            if head_ok && tail_ok {
                put_checkpoint(
                    checkpoints,
                    TranscriptCheckpoint {
                        key: CheckpointKey {
                            dev,
                            ino,
                            origin_at: effective_origin,
                            from: resp.next_from,
                            talk: req.talk,
                            results,
                            max_bytes,
                            prov: out_prov,
                        },
                        parser: p,
                        finals,
                        turn,
                        turn_at,
                        stop_at,
                        active_pending,
                        overflow_line: next_overflow_line,
                        last_line_seq: if !committed_was_empty {
                            Some(if resp.next_seq >= 0 {
                                resp.next_seq
                            } else {
                                TRANSCRIPT_OFFSET_NONE
                            })
                        } else {
                            prev_cp_last_line_seq
                                .or_else(|| (req.from_seq >= 0).then_some(req.from_seq))
                        },
                        after_pos_at,
                        head,
                        tail,
                        approx_bytes: 0,
                    },
                    max_cache_bytes,
                );
            }
        }
    }

    Ok((
        resp,
        ServeMetrics {
            used_checkpoint,
            bytes_read,
        },
    ))
}

/// Exact `(at, seq)` skip predicate shared by `OP_TRANSCRIPT` and `stream.sock`:
/// - `from < 0`: emit everything.
/// - `from >= 0 && from_seq < 0`: whole-line skip (`at <= from`).
/// - `from >= 0 && from_seq >= 0`: exact event skip (`at < from || (at == from && seq <= from_seq)`).
pub(crate) fn should_skip_event(from: i64, from_seq: i64, at: i64, seq: usize) -> bool {
    if from < 0 {
        return false;
    }
    if from_seq < 0 {
        return at <= from;
    }
    at < from || (at == from && (seq as i64) <= from_seq)
}

/// Result of a bounded backward tail scan and forward parse over `[origin_at, scan_end)`,
/// shared by both `OP_TRANSCRIPT { tail: true }` and `stream.sock { tail: true }`.
pub(crate) struct TailWindowResult {
    pub(crate) parser: Parser,
    pub(crate) finals: Finals,
    pub(crate) turn: Option<TurnRef>,
    pub(crate) turn_at: Option<Timestamp>,
    pub(crate) origin_at: i64,
    pub(crate) first_at: i64,
    pub(crate) has_earlier: bool,
    pub(crate) committed: Vec<CommittedLine>,
    pub(crate) bytes_read: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackwardNewline {
    Found(i64),
    ReachedBof,
    HitCap(i64),
}

/// Scans backwards from `limit` in `TAIL_SCAN_CHUNK` chunks for `\n`, capped at
/// `max_scan_bytes` (`MAX_SERVE_LINE_BYTES + TAIL_SCAN_CHUNK` in production) so
/// a huge newline-less line can never trigger an unbounded scan (M3).
fn find_last_newline_before(
    f: &std::fs::File,
    limit: i64,
    max_scan_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<BackwardNewline> {
    let mut pos = limit.max(0);
    let mut scanned = 0usize;
    let mut buf = vec![0u8; TAIL_SCAN_CHUNK];
    while pos > 0 {
        if let Some(c) = cancel
            && let Some(err) = c.err()
        {
            return Err(err.into());
        }
        let rem_cap = max_scan_bytes.saturating_sub(scanned);
        if rem_cap == 0 {
            return Ok(BackwardNewline::HitCap(pos));
        }
        let step = buf.len().min(rem_cap) as i64;
        let start = (pos - step).max(0);
        let want = (pos - start) as usize;
        let (n, err) = read_at_full(f, &mut buf[..want], start as u64);
        if let Some(e) = err {
            anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
        }
        *bytes_read += n as u64;
        scanned = scanned.saturating_add(n);
        if let Some(rel) = buf[..n].iter().rposition(|&b| b == b'\n') {
            return Ok(BackwardNewline::Found(start + rel as i64));
        }
        if n == 0 {
            break;
        }
        pos = start;
        if pos > 0 && scanned >= max_scan_bytes {
            return Ok(BackwardNewline::HitCap(pos));
        }
    }
    Ok(BackwardNewline::ReachedBof)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TailScanEnd {
    Empty,
    Offset(i64),
    /// A gigantic line without a newline exceeded `max_scan_bytes`; emit an
    /// omitted marker covering `[start_at, end_at)` at `start_at` (M3).
    UncappedLine { start_at: i64, end_at: i64 },
}

fn resolve_tail_scan_end(
    f: &std::fs::File,
    end: i64,
    until: i64,
    max_line_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<TailScanEnd> {
    let max_scan_bytes = max_line_bytes.saturating_add(TAIL_SCAN_CHUNK);
    if end <= 0 || until == 0 {
        return Ok(TailScanEnd::Empty);
    }
    if until < 0 || until >= end {
        return match find_last_newline_before(f, end, max_scan_bytes, cancel, bytes_read, label)? {
            BackwardNewline::Found(nl) => Ok(TailScanEnd::Offset(nl + 1)),
            BackwardNewline::ReachedBof => Ok(TailScanEnd::Empty),
            BackwardNewline::HitCap(cap_at) => Ok(TailScanEnd::UncappedLine {
                start_at: cap_at,
                end_at: end,
            }),
        };
    }
    // Common case: `until` is a line-start offset (`byte[until - 1] == '\n'`).
    let mut prev = [0u8; 1];
    let (n, err) = read_at_full(f, &mut prev, (until - 1) as u64);
    if let Some(e) = err {
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
    }
    *bytes_read += n as u64;
    if n == 1 && prev[0] == b'\n' {
        return Ok(TailScanEnd::Offset(until));
    }
    // Mid-line `until`: scan backward FIRST (capped at `max_scan_bytes`) to find
    // the line start. Only if the line's prefix before `until` fits within
    // `max_line_bytes` do we scan forward (capped at the remaining budget of
    // `max_line_bytes`) to finish a normal line starting `< until`. If the line
    // exceeds `max_line_bytes` (including a backward scroll continuing from an
    // earlier `UncappedLine` split), never scan past `until` — emit an omitted
    // marker covering `[start_at, until)` so `first_at` always strictly decreases
    // and total I/O stays bounded by `max_scan_bytes` (M3).
    let line_start =
        match find_last_newline_before(f, until, max_scan_bytes, cancel, bytes_read, label)? {
            BackwardNewline::Found(nl) => nl + 1,
            BackwardNewline::ReachedBof => 0,
            BackwardNewline::HitCap(cap_at) => {
                return Ok(TailScanEnd::UncappedLine {
                    start_at: cap_at,
                    end_at: until,
                });
            }
        };
    let prefix_len = (until - line_start).max(0) as usize;
    if prefix_len <= max_line_bytes {
        let fwd_cap = max_line_bytes.saturating_sub(prefix_len);
        let mut off = until;
        let mut scanned = 0usize;
        let mut buf = vec![0u8; TAIL_SCAN_CHUNK.min(fwd_cap.max(1))];
        while off < end && scanned < fwd_cap {
            if let Some(c) = cancel
                && let Some(err) = c.err()
            {
                return Err(err.into());
            }
            let rem_cap = fwd_cap.saturating_sub(scanned);
            let want = (buf.len().min(rem_cap) as i64).min(end - off) as usize;
            let (k, err) = read_at_full(f, &mut buf[..want], off as u64);
            if let Some(e) = err {
                anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
            }
            *bytes_read += k as u64;
            scanned = scanned.saturating_add(k);
            if let Some(rel) = buf[..k].iter().position(|&b| b == b'\n') {
                return Ok(TailScanEnd::Offset(off + rel as i64 + 1));
            }
            if k == 0 {
                break;
            }
            off += k as i64;
        }
    }
    Ok(TailScanEnd::UncappedLine {
        start_at: line_start,
        end_at: until,
    })
}

fn find_backward_window_start(
    f: &std::fs::File,
    scan_end: i64,
    target_raw_bytes: usize,
    max_scan_bytes: usize,
    cancel: Option<&Context>,
    bytes_read: &mut u64,
    label: &str,
) -> anyhow::Result<(i64, bool)> {
    let desired = scan_end.saturating_sub(target_raw_bytes as i64).max(0);
    if desired == 0 {
        return Ok((0, false));
    }
    let mut prev = [0u8; 1];
    let (n, err) = read_at_full(f, &mut prev, (desired - 1) as u64);
    if let Some(e) = err {
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
    }
    *bytes_read += n as u64;
    if n == 1 && prev[0] == b'\n' {
        return Ok((desired, false));
    }
    match find_last_newline_before(f, desired, max_scan_bytes, cancel, bytes_read, label)? {
        BackwardNewline::Found(nl) => Ok((nl + 1, false)),
        BackwardNewline::ReachedBof => Ok((0, false)),
        BackwardNewline::HitCap(cap_at) => Ok((cap_at, true)),
    }
}

/// Streaming bounded deque packer for tail scans (M3): drops whole source lines
/// from the front whenever pushing a new line exceeds `event_budget`, keeping
/// in-memory events proportional to `event_budget` rather than window size.
struct TailPageDeque {
    lines: VecDeque<CommittedLine>,
    /// Sum of `FittedEvent::len` across all queued events (excluding JSON commas).
    event_bytes: usize,
    event_count: usize,
    dropped_earlier: bool,
    event_budget: usize,
}

impl TailPageDeque {
    fn new(event_budget: usize) -> Self {
        Self {
            lines: VecDeque::new(),
            event_bytes: 0,
            event_count: 0,
            dropped_earlier: false,
            event_budget,
        }
    }

    fn serialized_bytes(event_bytes: usize, event_count: usize) -> usize {
        event_bytes.saturating_add(event_count.saturating_sub(1))
    }

    fn pop_front_line(&mut self) {
        if let Some(front) = self.lines.pop_front()
            && !front.events.is_empty()
        {
            let rem_bytes: usize = front.events.iter().map(|e| e.len).sum();
            self.event_bytes = self.event_bytes.saturating_sub(rem_bytes);
            self.event_count = self.event_count.saturating_sub(front.events.len());
            self.dropped_earlier = true;
        }
    }

    fn strip_leading_empties_if_dropped(&mut self) {
        if self.dropped_earlier {
            while self.lines.front().is_some_and(|l| l.events.is_empty()) {
                self.lines.pop_front();
            }
        }
    }

    fn push(&mut self, bline: BufferedLine, cancel: &Context) -> anyhow::Result<()> {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        if bline.events.is_empty() {
            // Collapse consecutive empty filtered lines so `lines` stays O(event_budget)
            // even across 16 MiB of filtered-out records.
            if self.lines.back().is_some_and(|l| l.events.is_empty()) {
                if let Some(last) = self.lines.back_mut() {
                    last.at = bline.at;
                }
            } else {
                self.lines.push_back(CommittedLine {
                    at: bline.at,
                    events: Vec::new(),
                });
            }
            return Ok(());
        }

        let any_oversized = bline.events.iter().any(BufferedEvent::is_oversized);
        let raw_sum: usize = bline.events.iter().map(BufferedEvent::raw_bytes).sum();
        let line_only_bytes = Self::serialized_bytes(raw_sum, bline.events.len());

        if any_oversized || line_only_bytes > self.event_budget {
            // This single line alone exceeds `event_budget`: drop all earlier
            // lines and emit compact omitted markers so paging always progresses.
            if self.event_count > 0 {
                self.dropped_earlier = true;
            }
            self.lines.clear();
            self.event_bytes = 0;
            self.event_count = 0;
            let (fitted, _) = fit_first_line(bline.events, self.event_budget, cancel)?;
            self.event_bytes = fitted.iter().map(|e| e.len).sum();
            self.event_count = fitted.len();
            self.lines.push_back(CommittedLine {
                at: bline.at,
                events: fitted,
            });
            return Ok(());
        }

        while self.event_count > 0
            && Self::serialized_bytes(
                self.event_bytes.saturating_add(raw_sum),
                self.event_count.saturating_add(bline.events.len()),
            ) > self.event_budget
        {
            self.pop_front_line();
        }
        self.strip_leading_empties_if_dropped();

        let fitted: Vec<FittedEvent> = bline
            .events
            .into_iter()
            .map(|be| match be {
                BufferedEvent::Full {
                    meta,
                    val,
                    raw_bytes,
                } => FittedEvent {
                    meta,
                    val,
                    len: raw_bytes,
                    raw_bytes,
                    is_marker: false,
                    collapsed_ids: Vec::new(),
                },
                BufferedEvent::Oversized { .. } | BufferedEvent::CollapsedLine { .. } => {
                    unreachable!()
                }
            })
            .collect();
        self.event_bytes = self.event_bytes.saturating_add(raw_sum);
        self.event_count = self.event_count.saturating_add(fitted.len());
        self.lines.push_back(CommittedLine {
            at: bline.at,
            events: fitted,
        });
        Ok(())
    }

    fn finish(mut self) -> (Vec<CommittedLine>, bool) {
        self.strip_leading_empties_if_dropped();
        (self.lines.into_iter().collect(), self.dropped_earlier)
    }
}

/// Scans backwards from `until` (or EOF when `until < 0`) in bounded 64 KiB
/// chunks (geometric window expansion capped at `MAX_TAIL_SCAN_BYTES`, newline
/// searches capped at `max_line_bytes + TAIL_SCAN_CHUNK`), parses
/// `[win_start, scan_end)` forward through `BoundedLineScanner` + `Shape`, and
/// packs the last page of whole events on the fly in a bounded deque without
/// ever reading from byte 0 unless the tail reaches byte 0.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_tail_window(
    f: &std::fs::File,
    end: i64,
    until: i64,
    reader: &dyn Reader,
    path: &str,
    label: &str,
    shape: &Shape,
    max_bytes: usize,
    event_budget: usize,
    max_line_bytes: usize,
    cancel: Option<&Context>,
) -> anyhow::Result<TailWindowResult> {
    let mut bytes_read: u64 = 0;
    let bg = Context::background();
    let eff_cancel = cancel.unwrap_or(&bg);
    let nl_scan_cap = max_line_bytes.saturating_add(TAIL_SCAN_CHUNK);

    let scan_end = match resolve_tail_scan_end(
        f,
        end,
        until,
        max_line_bytes,
        cancel,
        &mut bytes_read,
        label,
    )? {
        TailScanEnd::Empty => {
            let mut popts = transcript::file_options(reader.harness(), path);
            popts.requests = false;
            popts.slim_rewind = true;
            return Ok(TailWindowResult {
                parser: reader.new_parser(popts),
                finals: Finals::new(),
                turn: None,
                turn_at: None,
                origin_at: 0,
                first_at: if until == 0 {
                    0
                } else {
                    TRANSCRIPT_OFFSET_NONE
                },
                has_earlier: false,
                committed: Vec::new(),
                bytes_read,
            });
        }
        TailScanEnd::UncappedLine { start_at, end_at } => {
            let mut popts = transcript::file_options(reader.harness(), path);
            popts.requests = false;
            popts.slim_rewind = true;
            popts.start_at = start_at;
            let mut p = reader.new_parser(popts);
            let span = (end_at - start_at).max(0) as usize;
            let pos = p.skip_raw_line(span);
            let bline = omitted_raw_line(pos, span, None, start_at > 0);
            let mut deque = TailPageDeque::new(event_budget);
            deque.push(bline, eff_cancel)?;
            let (committed, _) = deque.finish();
            return Ok(TailWindowResult {
                parser: p,
                finals: Finals::new(),
                turn: None,
                turn_at: None,
                // Do not advertise a mid-line cap offset as a line-start `@origin`.
                origin_at: 0,
                first_at: start_at,
                has_earlier: start_at > 0,
                committed,
                bytes_read,
            });
        }
        TailScanEnd::Offset(off) => off,
    };

    let mut target_raw = max_bytes.clamp(TAIL_SCAN_CHUNK, 512 << 10);
    let mut buf = vec![0u8; TAIL_SCAN_CHUNK];

    loop {
        if let Some(err) = eff_cancel.err() {
            return Err(err.into());
        }
        let (win_start, hit_nl_cap) = find_backward_window_start(
            f,
            scan_end,
            target_raw,
            nl_scan_cap,
            cancel,
            &mut bytes_read,
            label,
        )?;

        let mut popts = transcript::file_options(reader.harness(), path);
        popts.requests = false;
        popts.slim_rewind = true;
        popts.start_at = win_start;
        let mut p = reader.new_parser(popts);
        let mut finals = Finals::new();
        let mut turn: Option<TurnRef> = None;
        let mut turn_at: Option<Timestamp> = None;
        let mut scanner = BoundedLineScanner::new(max_line_bytes);
        let mut deque = TailPageDeque::new(event_budget);
        let mut non_blank_lines: usize = 0;
        let mut saw_json_object = false;
        let mut leading_capped_fragment = hit_nl_cap;
        let mut first_real_line_at: Option<i64> = None;

        let mut off = win_start;
        while off < scan_end {
            if let Some(err) = eff_cancel.err() {
                return Err(err.into());
            }
            let want = (buf.len() as i64).min(scan_end - off) as usize;
            let (n, err) = read_at_full(f, &mut buf[..want], off as u64);
            if let Some(e) = err {
                anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
            }
            if n == 0 {
                break;
            }
            off += n as i64;
            bytes_read += n as u64;

            let mut slice = &buf[..n];
            while let Some(step) = scanner.next_step(&mut slice) {
                if leading_capped_fragment {
                    // `win_start` landed mid-line after hitting `nl_scan_cap`:
                    // treat the first fragment up to its `\n` as an omitted
                    // oversized raw line without tripping `saw_json_object`.
                    leading_capped_fragment = false;
                    let total_bytes = match step {
                        ScannedLine::Oversized { total_bytes, .. } => total_bytes,
                        ScannedLine::Line(raw_line) => raw_line.len(),
                    };
                    let pos = p.skip_raw_line(total_bytes);
                    deque.push(
                        omitted_raw_line(pos, total_bytes, turn.as_ref(), true),
                        eff_cancel,
                    )?;
                    continue;
                }
                if hit_nl_cap && first_real_line_at.is_none() {
                    first_real_line_at = Some(p.pos().at);
                }
                match step {
                    ScannedLine::Oversized {
                        total_bytes,
                        starts_with_brace,
                    } => {
                        non_blank_lines += 1;
                        if starts_with_brace {
                            saw_json_object = true;
                        }
                        let pos = p.skip_raw_line(total_bytes);
                        deque.push(
                            omitted_raw_line(pos, total_bytes, turn.as_ref(), p.is_mid_file()),
                            eff_cancel,
                        )?;
                    }
                    ScannedLine::Line(raw_line) => {
                        let trimmed = raw_line.trim_ascii();
                        if !trimmed.is_empty() {
                            non_blank_lines += 1;
                            if trimmed[0] == b'{' {
                                saw_json_object = true;
                            }
                        }
                        let line_start_at = p.pos().at;
                        let events = p.feed(&raw_line);
                        let abandon_suffix = abandon_suffix_start(&events);
                        let mut line_events: Vec<BufferedEvent> = Vec::new();
                        for (idx, raw) in events.into_iter().enumerate() {
                            let e = merge_and_track_turn(&mut finals, raw, &mut turn, &mut turn_at);
                            if let Some(ev) = shape_parsed_event(e, idx, abandon_suffix, shape) {
                                line_events.push(BufferedEvent::from_event(ev, max_bytes)?);
                            }
                        }
                        deque.push(
                            BufferedLine {
                                at: line_start_at,
                                events: line_events,
                            },
                            eff_cancel,
                        )?;
                    }
                }
            }
        }

        if non_blank_lines > 0 && !saw_json_object {
            anyhow::bail!(
                "{label}'s transcript is not parseable: none of its {non_blank_lines} lines is a JSON object"
            );
        }

        let (committed, dropped_earlier) = deque.finish();
        let reached_bof = win_start == 0;
        let hit_scan_cap = hit_nl_cap
            || target_raw >= MAX_TAIL_SCAN_BYTES
            || (scan_end - win_start) as usize >= MAX_TAIL_SCAN_BYTES;

        if dropped_earlier || reached_bof || hit_scan_cap {
            let first_at = if dropped_earlier {
                committed
                    .first()
                    .map(|l| l.at)
                    .unwrap_or(win_start)
            } else if reached_bof {
                0
            } else {
                win_start
            };
            let has_earlier = first_at > 0;
            // Only advertise `@origin_at` when we have a true line boundary: if
            // `hit_nl_cap` landed mid-line, advance origin to the first real line
            // after the leading fragment (when present) so forward polls stay
            // bounded without re-reading byte 0.
            let origin_at = if hit_nl_cap {
                first_real_line_at.unwrap_or(0)
            } else {
                win_start
            };
            return Ok(TailWindowResult {
                parser: p,
                finals,
                turn,
                turn_at,
                origin_at,
                first_at,
                has_earlier,
                committed,
                bytes_read,
            });
        }

        target_raw = target_raw.saturating_mul(2).min(MAX_TAIL_SCAN_BYTES);
    }
}

/// Bounded line scanner shared between `OP_TRANSCRIPT` (`serve_transcript_inner`)
/// and live `stream.sock` tailing (`transcript_stream.rs`). Buffers partial
/// lines up to `max_line_bytes` and discards longer lines without growing memory,
/// reporting their exact raw byte length once `\n` lands.
pub(crate) struct BoundedLineScanner {
    pending: Vec<u8>,
    discarding: Option<(usize, bool)>,
    max_line_bytes: usize,
}

pub(crate) enum ScannedLine<'a> {
    Line(std::borrow::Cow<'a, [u8]>),
    Oversized {
        total_bytes: usize,
        starts_with_brace: bool,
    },
}

fn first_non_ws_is_brace(first: &[u8], second: &[u8]) -> bool {
    for &b in first.iter().chain(second.iter()) {
        if !b.is_ascii_whitespace() {
            return b == b'{';
        }
    }
    false
}

impl BoundedLineScanner {
    pub(crate) fn new(max_line_bytes: usize) -> Self {
        Self {
            pending: Vec::new(),
            discarding: None,
            max_line_bytes,
        }
    }

    pub(crate) fn is_discarding(&self) -> bool {
        self.discarding.is_some()
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.pending
            .len()
            .saturating_add(self.discarding.map_or(0, |(n, _)| n))
    }

    /// Consumes bytes from `*slice` until either one complete line (or finished
    /// discarded oversized line) is produced, or `*slice` is fully buffered.
    pub(crate) fn next_step<'a>(&mut self, slice: &mut &'a [u8]) -> Option<ScannedLine<'a>> {
        if slice.is_empty() {
            return None;
        }
        if let Some((total, starts_with_brace)) = &mut self.discarding {
            return match slice.iter().position(|&b| b == b'\n') {
                None => {
                    *total = total.saturating_add(slice.len());
                    *slice = &[];
                    None
                }
                Some(nl) => {
                    let consume = nl + 1;
                    let finished = total.saturating_add(consume);
                    let brace = *starts_with_brace;
                    *slice = &slice[consume..];
                    self.discarding = None;
                    Some(ScannedLine::Oversized {
                        total_bytes: finished,
                        starts_with_brace: brace,
                    })
                }
            };
        }
        match slice.iter().position(|&b| b == b'\n') {
            None => {
                let next_len = self.pending.len().saturating_add(slice.len());
                if next_len > self.max_line_bytes {
                    let brace = first_non_ws_is_brace(&self.pending, slice);
                    self.pending.clear();
                    self.pending.shrink_to_fit();
                    self.discarding = Some((next_len, brace));
                } else {
                    self.pending.extend_from_slice(slice);
                }
                *slice = &[];
                None
            }
            Some(nl) => {
                let consume = nl + 1;
                let line_len = self.pending.len().saturating_add(consume);
                if line_len > self.max_line_bytes {
                    let brace = first_non_ws_is_brace(&self.pending, &slice[..consume]);
                    self.pending.clear();
                    self.pending.shrink_to_fit();
                    *slice = &slice[consume..];
                    return Some(ScannedLine::Oversized {
                        total_bytes: line_len,
                        starts_with_brace: brace,
                    });
                }
                let raw = if self.pending.is_empty() {
                    std::borrow::Cow::Borrowed(&slice[..consume])
                } else {
                    self.pending.extend_from_slice(&slice[..consume]);
                    std::borrow::Cow::Owned(std::mem::take(&mut self.pending))
                };
                *slice = &slice[consume..];
                Some(ScannedLine::Line(raw))
            }
        }
    }
}

/// Identifies the index where Claude rewind abandon-only updates begin in a
/// single parsed source line's emitted events.
pub(crate) fn abandon_suffix_start(events: &[Event]) -> Option<usize> {
    let has_prompt_add = events
        .iter()
        .any(|e| e.op == transcript::OP_ADD && e.kind == transcript::KIND_PROMPT);
    if has_prompt_add {
        events.iter().position(|e| {
            e.op == transcript::OP_UPDATE && e.abandoned && e.kind == transcript::KIND_PROMPT
        })
    } else {
        None
    }
}

/// Merges one parsed event through `Finals` and updates the current `(turn, turn_at)`.
pub(crate) fn merge_and_track_turn(
    finals: &mut Finals,
    raw: Event,
    turn: &mut Option<TurnRef>,
    turn_at: &mut Option<Timestamp>,
) -> Event {
    let e = finals.merge(raw);
    if e.kind != transcript::KIND_REQUEST
        && let Some(t) = &e.turn
        && turn.as_ref().is_none_or(|prev| prev.id != t.id)
    {
        *turn = Some(t.clone());
        *turn_at = e.time();
    }
    e
}

/// Applies slim-abandon stripping for rewind suffix updates or regular `Shape::apply`.
pub(crate) fn shape_parsed_event(
    e: Event,
    idx: usize,
    abandon_suffix: Option<usize>,
    shape: &Shape,
) -> Option<Event> {
    let is_slim_abandon = abandon_suffix.is_some_and(|start| idx >= start)
        && e.op == transcript::OP_UPDATE
        && e.abandoned;
    if is_slim_abandon {
        slim_abandon_event(e, shape.talk)
    } else {
        shape.apply(e)
    }
}

/// Seeds a caller's HMAC-verified [`ProvisionalCursor`] into `Finals` and
/// `stop_at` once parsing reaches `pend.pos_at` (or immediately for an idle
/// `stop_ns`-only cursor). Returns `true` when caller-supplied state was seeded.
pub(crate) fn seed_provisional_cursor_at(
    seeded: &mut bool,
    reader_prov: Option<&ProvisionalCursor>,
    pos_at: i64,
    turn: Option<&TurnRef>,
    finals: &mut Finals,
    stop_at: &mut Time,
    active_pending: &mut Option<(String, String, PendingProvisional)>,
) -> bool {
    if *seeded {
        return false;
    }
    let Some(rp) = reader_prov else {
        *seeded = true;
        return false;
    };
    match &rp.pending {
        Some(pend) => {
            if pos_at < pend.pos_at {
                return false;
            }
            *seeded = true;
            if let Some(t) = turn
                && let Some(id) = finals.seed_waiting_hash(&t.id, pend.n, pend.text_hash)
            {
                *active_pending = Some((t.id.clone(), id, pend.clone()));
            }
            let t_stop = time_from_unix_nanos(rp.stop_ns);
            if t_stop.after(stop_at) {
                *stop_at = t_stop;
            }
            true
        }
        None => {
            *seeded = true;
            let t_stop = time_from_unix_nanos(rp.stop_ns);
            if t_stop.after(stop_at) {
                *stop_at = t_stop;
            }
            true
        }
    }
}

pub(crate) fn omitted_raw_line_marker(
    pos: transcript::Pos,
    raw_bytes: usize,
    turn: Option<&TurnRef>,
    mid_file: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let id = if mid_file {
        format!("line-at-{}", pos.at)
    } else {
        format!("line-{}", pos.line)
    };
    let meta = EventMeta {
        id,
        op: transcript::OP_ADD.to_string(),
        seq: pos.seq,
        at: pos.at,
        line: pos.line,
        ts: String::new(),
        turn: turn.cloned(),
        agent: String::new(),
        abandoned: false,
        kind: "omitted".to_string(),
    };
    let (val, _) = meta.to_omitted_marker(raw_bytes);
    match val {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    }
}

fn omitted_raw_line(
    pos: transcript::Pos,
    raw_bytes: usize,
    turn: Option<&TurnRef>,
    mid_file: bool,
) -> BufferedLine {
    let id = if mid_file {
        format!("line-at-{}", pos.at)
    } else {
        format!("line-{}", pos.line)
    };
    let meta = EventMeta {
        id,
        op: transcript::OP_ADD.to_string(),
        seq: pos.seq,
        at: pos.at,
        line: pos.line,
        ts: String::new(),
        turn: turn.cloned(),
        agent: String::new(),
        abandoned: false,
        kind: "omitted".to_string(),
    };
    BufferedLine {
        at: pos.at,
        events: vec![BufferedEvent::Oversized { meta, raw_bytes }],
    }
}

/// Strips duplicated payload bodies from a rewind abandon-only update while
/// preserving its `id`, `op: "update"`, `abandoned: true`, `kind`, and framing
/// fields, applying the `talk` kind filter before clearing payloads.
pub(crate) fn slim_abandon_event(mut e: Event, talk: bool) -> Option<Event> {
    if talk
        && e.kind != transcript::KIND_PROMPT
        && e.kind != transcript::KIND_SAY
        && e.kind != transcript::KIND_TOOL
    {
        return None;
    }
    e.prompt = None;
    e.think = None;
    e.say = None;
    e.tool = None;
    e.system = None;
    e.request = None;
    Some(e)
}

/// Writes JSON bytes up to `cap`, then counts remaining bytes without growing
/// the buffer so oversized events are detected before building a `serde_json::Value`.
struct BoundedJsonBuf {
    buf: Vec<u8>,
    cap: usize,
    total: usize,
}

impl BoundedJsonBuf {
    fn new(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap.min(4096)),
            cap,
            total: 0,
        }
    }

    fn overflowed(&self) -> bool {
        self.total > self.cap
    }
}

impl Write for BoundedJsonBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let next = self.total.saturating_add(data.len());
        if next <= self.cap {
            self.buf.extend_from_slice(data);
        } else if !self.buf.is_empty() {
            self.buf.clear();
            self.buf.shrink_to_fit();
        }
        self.total = next;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum LineFit {
    Committed,
    Overflow(BufferedLine),
}

struct EventMeta {
    id: String,
    op: String,
    seq: usize,
    at: i64,
    line: usize,
    ts: String,
    turn: Option<TurnRef>,
    agent: String,
    abandoned: bool,
    kind: String,
}

impl EventMeta {
    fn from_event(e: &Event) -> Self {
        Self {
            id: e.id.clone(),
            op: e.op.clone(),
            seq: e.seq,
            at: e.at,
            line: e.line,
            ts: e.ts.clone(),
            turn: e.turn.clone(),
            agent: e.agent.clone(),
            abandoned: e.abandoned,
            kind: e.kind.clone(),
        }
    }

    fn base_map(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut obj = serde_json::Map::new();
        obj.insert("id".into(), serde_json::Value::String(self.id.clone()));
        obj.insert("op".into(), serde_json::Value::String(self.op.clone()));
        obj.insert("seq".into(), serde_json::json!(self.seq));
        obj.insert("at".into(), serde_json::json!(self.at));
        obj.insert("line".into(), serde_json::json!(self.line));
        if !self.ts.is_empty() {
            obj.insert("ts".into(), serde_json::Value::String(self.ts.clone()));
        }
        if let Some(turn) = &self.turn {
            obj.insert("turn".into(), serde_json::to_value(turn).unwrap_or(serde_json::Value::Null));
        }
        if !self.agent.is_empty() {
            obj.insert("agent".into(), serde_json::Value::String(self.agent.clone()));
        }
        if self.abandoned {
            obj.insert("abandoned".into(), serde_json::Value::Bool(true));
        }
        obj.insert("kind".into(), serde_json::Value::String(self.kind.clone()));
        obj
    }

    fn to_omitted_marker(&self, raw_bytes: usize) -> (serde_json::Value, usize) {
        let mut obj = self.base_map();
        obj.insert("omitted".into(), serde_json::Value::Bool(true));
        obj.insert("omitted_bytes".into(), serde_json::json!(raw_bytes));
        obj.insert(
            "omitted_reason".into(),
            serde_json::Value::String(TRANSCRIPT_OMITTED_REASON.to_string()),
        );
        let val = serde_json::Value::Object(obj);
        let len = serde_json::to_vec(&val).map_or(0, |b| b.len());
        (val, len)
    }

    fn to_omitted_line_marker(
        &self,
        ids: &[String],
        total_bytes: usize,
        event_budget: usize,
    ) -> (serde_json::Value, usize) {
        let build = |include_all: bool| -> (serde_json::Value, usize) {
            let mut obj = self.base_map();
            obj.insert("omitted".into(), serde_json::Value::Bool(true));
            obj.insert("omitted_events".into(), serde_json::json!(ids.len()));
            if include_all {
                obj.insert("omitted_ids".into(), serde_json::json!(ids));
            } else if let (Some(first), Some(last)) = (ids.first(), ids.last()) {
                obj.insert("omitted_first_id".into(), serde_json::Value::String(first.clone()));
                obj.insert("omitted_last_id".into(), serde_json::Value::String(last.clone()));
            }
            obj.insert("omitted_bytes".into(), serde_json::json!(total_bytes));
            obj.insert(
                "omitted_reason".into(),
                serde_json::Value::String(TRANSCRIPT_OMITTED_REASON.to_string()),
            );
            let val = serde_json::Value::Object(obj);
            let len = serde_json::to_vec(&val).map_or(0, |b| b.len());
            (val, len)
        };
        if ids.len() <= MAX_OMITTED_LINE_IDS {
            let (val, len) = build(true);
            if len <= event_budget {
                return (val, len);
            }
        }
        build(false)
    }
}

enum BufferedEvent {
    Full {
        meta: EventMeta,
        val: serde_json::Value,
        raw_bytes: usize,
    },
    Oversized {
        meta: EventMeta,
        raw_bytes: usize,
    },
    CollapsedLine {
        meta: EventMeta,
        ids: Vec<String>,
        raw_bytes: usize,
    },
}

impl BufferedEvent {
    fn from_event(e: Event, max_bytes: usize) -> anyhow::Result<Self> {
        let meta = EventMeta::from_event(&e);
        let mut w = BoundedJsonBuf::new(max_bytes);
        serde_json::to_writer(&mut w, &e)?;
        if w.overflowed() {
            return Ok(Self::Oversized {
                meta,
                raw_bytes: w.total,
            });
        }
        let mut val: serde_json::Value = serde_json::from_slice(&w.buf)?;
        // Post-shaping blunt backstop: ensure no serialized string value or
        // object key carries a >= 32 KiB base64 payload regardless of shape.
        let raw_bytes = if super::logs::scrub_value_base64_backstop(&mut val) {
            serde_json::to_vec(&val)?.len()
        } else {
            w.total
        };
        Ok(Self::Full {
            meta,
            val,
            raw_bytes,
        })
    }

    fn approx_bytes(&self) -> usize {
        match self {
            Self::Full { raw_bytes, .. } => raw_bytes.saturating_add(256),
            Self::Oversized { .. } => 256,
            Self::CollapsedLine { ids, .. } => {
                256 + ids.iter().map(|s| s.len() + 24).sum::<usize>()
            }
        }
    }

    fn id(&self) -> &str {
        match self {
            Self::Full { meta, .. }
            | Self::Oversized { meta, .. }
            | Self::CollapsedLine { meta, .. } => &meta.id,
        }
    }

    fn raw_bytes(&self) -> usize {
        match self {
            Self::Full { raw_bytes, .. }
            | Self::Oversized { raw_bytes, .. }
            | Self::CollapsedLine { raw_bytes, .. } => *raw_bytes,
        }
    }

    fn is_oversized(&self) -> bool {
        matches!(self, Self::Oversized { .. } | Self::CollapsedLine { .. })
    }

    fn mark_abandoned(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Full { meta, val, raw_bytes } => {
                if !meta.abandoned {
                    meta.abandoned = true;
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("abandoned".into(), serde_json::Value::Bool(true));
                    }
                    *raw_bytes = serde_json::to_vec(val)?.len();
                }
            }
            Self::Oversized { meta, .. } | Self::CollapsedLine { meta, .. } => {
                meta.abandoned = true;
            }
        }
        Ok(())
    }
}

struct BufferedLine {
    at: i64,
    events: Vec<BufferedEvent>,
}

pub(crate) struct FittedEvent {
    meta: EventMeta,
    pub(crate) val: serde_json::Value,
    len: usize,
    raw_bytes: usize,
    is_marker: bool,
    collapsed_ids: Vec<String>,
}

pub(crate) struct CommittedLine {
    pub(crate) at: i64,
    /// Events committed for this source line (may be empty if filtered out by
    /// `Shape::apply`; `at` still advances `next_from`).
    pub(crate) events: Vec<FittedEvent>,
}

fn push_window_line(
    line: BufferedLine,
    max_bytes: usize,
    window_lines: &mut Vec<BufferedLine>,
    window_tail_bytes: &mut usize,
    window_has_non_empty: &mut bool,
    window_overflowed: &mut bool,
) {
    if *window_overflowed {
        return;
    }
    let non_empty = !line.events.is_empty();
    if non_empty {
        if *window_has_non_empty {
            let line_bytes: usize = line.events.iter().map(BufferedEvent::raw_bytes).sum();
            *window_tail_bytes = window_tail_bytes.saturating_add(line_bytes);
            if *window_tail_bytes > max_bytes {
                // Lines after the first non-empty line already exceed max_bytes,
                // so the page is guaranteed to truncate inside `window_lines`.
                *window_overflowed = true;
                window_lines.push(line);
                return;
            }
        } else {
            *window_has_non_empty = true;
        }
    }
    window_lines.push(line);
}

fn commit_buffered_line(
    line: BufferedLine,
    event_budget: usize,
    cancel: &Context,
    committed: &mut Vec<CommittedLine>,
    used_event_bytes: &mut usize,
    committed_event_count: &mut usize,
) -> anyhow::Result<LineFit> {
    if line.events.is_empty() {
        committed.push(CommittedLine {
            at: line.at,
            events: Vec::new(),
        });
        return Ok(LineFit::Committed);
    }

    let any_oversized = line.events.iter().any(BufferedEvent::is_oversized);
    let commas = line.events.len() - usize::from(*committed_event_count == 0);
    let raw_sum: usize = line.events.iter().map(BufferedEvent::raw_bytes).sum();
    let need = raw_sum.saturating_add(commas);

    if !any_oversized && used_event_bytes.saturating_add(need) <= event_budget {
        let fitted = line
            .events
            .into_iter()
            .map(|be| match be {
                BufferedEvent::Full { meta, val, raw_bytes } => FittedEvent {
                    meta,
                    val,
                    len: raw_bytes,
                    raw_bytes,
                    is_marker: false,
                    collapsed_ids: Vec::new(),
                },
                BufferedEvent::Oversized { .. } | BufferedEvent::CollapsedLine { .. } => {
                    unreachable!()
                }
            })
            .collect::<Vec<_>>();
        *used_event_bytes += need;
        *committed_event_count += fitted.len();
        committed.push(CommittedLine {
            at: line.at,
            events: fitted,
        });
        return Ok(LineFit::Committed);
    }

    // If this page already holds at least one event, stop before this line so
    // it starts cleanly on the next page instead of omitting needlessly.
    if *committed_event_count > 0 {
        return Ok(LineFit::Overflow(line));
    }

    // First non-empty line on an empty page exceeds budget: replace the
    // oversized event(s) with compact omitted markers so paging always progresses.
    let (fitted, bytes) = fit_first_line(line.events, event_budget, cancel)?;
    *used_event_bytes += bytes;
    *committed_event_count += fitted.len();
    committed.push(CommittedLine {
        at: line.at,
        events: fitted,
    });
    Ok(LineFit::Committed)
}

/// Fits a single source line onto an otherwise empty page within `event_budget`,
/// replacing oversized events (largest first, in O(K log K) time with cancel
/// checks) with compact marker records so paging always progresses past large
/// events.
fn fit_first_line(
    events: Vec<BufferedEvent>,
    event_budget: usize,
    cancel: &Context,
) -> anyhow::Result<(Vec<FittedEvent>, usize)> {
    let raw_total: usize = events.iter().map(BufferedEvent::raw_bytes).sum();
    let mut items: Vec<FittedEvent> = Vec::with_capacity(events.len());
    let mut total: usize = 0;
    let mut convertible: Vec<usize> = Vec::new();
    for (idx, be) in events.into_iter().enumerate() {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        let fe = match be {
            BufferedEvent::Full { meta, val, raw_bytes } => {
                convertible.push(idx);
                FittedEvent {
                    meta,
                    val,
                    len: raw_bytes,
                    raw_bytes,
                    is_marker: false,
                    collapsed_ids: Vec::new(),
                }
            }
            BufferedEvent::Oversized { meta, raw_bytes } => {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                FittedEvent {
                    meta,
                    val: marker,
                    len: mlen,
                    raw_bytes,
                    is_marker: true,
                    collapsed_ids: Vec::new(),
                }
            }
            BufferedEvent::CollapsedLine { meta, ids, raw_bytes } => {
                let (marker, mlen) = meta.to_omitted_line_marker(&ids, raw_bytes, event_budget);
                FittedEvent {
                    meta,
                    val: marker,
                    len: mlen,
                    raw_bytes,
                    is_marker: true,
                    collapsed_ids: ids,
                }
            }
        };
        total = total.saturating_add(fe.len);
        items.push(fe);
    }
    total = total.saturating_add(items.len().saturating_sub(1));
    if total <= event_budget {
        return Ok((items, total));
    }

    convertible.sort_by(|&a, &b| items[b].len.cmp(&items[a].len));
    for idx in convertible {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        let old_len = items[idx].len;
        let raw_bytes = items[idx].raw_bytes;
        let (marker, mlen) = items[idx].meta.to_omitted_marker(raw_bytes);
        items[idx].val = marker;
        items[idx].len = mlen;
        items[idx].is_marker = true;
        total = total.saturating_sub(old_len).saturating_add(mlen);
        if total <= event_budget {
            return Ok((items, total));
        }
    }

    // Every event is already a marker and the line still has too many events to
    // fit: collapse the line to one marker record naming its event IDs (or
    // count + first/last ID).
    let ids: Vec<String> = items
        .iter()
        .flat_map(|e| {
            if e.collapsed_ids.is_empty() {
                vec![e.meta.id.clone()]
            } else {
                e.collapsed_ids.clone()
            }
        })
        .collect();
    let last_seq = items.last().map(|e| e.meta.seq).unwrap_or(0);
    let mut marker_meta = items.remove(0).meta;
    marker_meta.seq = last_seq;
    let (marker, mlen) = marker_meta.to_omitted_line_marker(&ids, raw_total, event_budget);
    if mlen > event_budget {
        anyhow::bail!(
            "transcript request's max_bytes is too small to fit one page record ({mlen} bytes needed)"
        );
    }
    Ok((
        vec![FittedEvent {
            meta: marker_meta,
            val: marker,
            len: mlen,
            raw_bytes: raw_total,
            is_marker: true,
            collapsed_ids: ids,
        }],
        mlen,
    ))
}

fn empty_transcript_envelope(
    agent: &str,
    session: TranscriptSession,
    from: i64,
    size: i64,
    session_token: &str,
) -> anyhow::Result<usize> {
    let probe = TranscriptResponse {
        agent: agent.to_string(),
        session,
        events: Vec::new(),
        from,
        first_at: size.max(from).max(0),
        has_earlier: true,
        next_from: size.max(from),
        next_seq: 1_000_000_000,
        size,
        truncated: true,
        eof: true,
        scrubbed: true,
        session_token: session_token.to_string(),
        session_changed: false,
    };
    Ok(serde_json::to_vec(&probe)?.len())
}

#[allow(clippy::too_many_arguments)]
fn finalize_transcript_page(
    agent: &str,
    session: TranscriptSession,
    base_token: &str,
    prov_token: Option<&str>,
    from: i64,
    from_seq: i64,
    until: i64,
    end: i64,
    max_bytes: usize,
    cancel: &Context,
    mut committed: Vec<CommittedLine>,
    mut provisional_ev: Option<BufferedEvent>,
    mut truncated: bool,
    tail_mode: bool,
    mut first_at: i64,
    mut has_earlier: bool,
) -> anyhow::Result<(TranscriptResponse, bool, bool)> {
    let build_resp = |committed: &[CommittedLine],
                      prov: Option<&serde_json::Value>,
                      truncated: bool,
                      first_at: i64,
                      has_earlier: bool|
     -> TranscriptResponse {
        let mut events: Vec<serde_json::Value> = committed
            .iter()
            .flat_map(|l| l.events.iter().map(|e| e.val.clone()))
            .collect();
        if let Some(p) = prov {
            events.push(p.clone());
        }
        let next_from = committed.last().map(|l| l.at).unwrap_or(from);
        let next_seq = match committed.last() {
            Some(last) => last
                .events
                .last()
                .map(|e| e.meta.seq as i64)
                .unwrap_or(TRANSCRIPT_OFFSET_NONE),
            None => {
                if tail_mode {
                    TRANSCRIPT_OFFSET_NONE
                } else {
                    from_seq
                }
            }
        };
        let eof = if tail_mode {
            until < 0 || until >= end
        } else {
            !truncated && (until < 0 || until >= end)
        };
        let tok = if prov.is_some() {
            prov_token.unwrap_or(base_token)
        } else {
            base_token
        };
        TranscriptResponse {
            agent: agent.to_string(),
            session: session.clone(),
            events,
            from,
            first_at,
            has_earlier,
            next_from,
            next_seq,
            size: end,
            truncated,
            eof,
            scrubbed: true,
            session_token: tok.to_string(),
            session_changed: false,
        }
    };

    let envelope_token = if provisional_ev.is_some() {
        prov_token.unwrap_or(base_token)
    } else {
        base_token
    };
    let empty_len = empty_transcript_envelope(agent, session.clone(), from, end, envelope_token)?;
    if empty_len > max_bytes {
        anyhow::bail!(
            "transcript request's max_bytes ({max_bytes}) is too small for the response envelope ({empty_len} bytes)"
        );
    }
    let exact_event_budget = max_bytes - empty_len;

    // Resolve provisional event (converting to marker if it's the sole item and oversized).
    let mut prov_val: Option<serde_json::Value> = match provisional_ev.take() {
        Some(BufferedEvent::Full { val, raw_bytes, meta }) => {
            if raw_bytes <= exact_event_budget {
                Some(val)
            } else if committed.iter().any(|l| !l.events.is_empty()) {
                if !tail_mode {
                    truncated = true;
                }
                None
            } else {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                if mlen > exact_event_budget {
                    anyhow::bail!(
                        "transcript request's max_bytes ({max_bytes}) is too small to fit one page record"
                    );
                }
                Some(marker)
            }
        }
        Some(BufferedEvent::Oversized { meta, raw_bytes }) => {
            if committed.iter().any(|l| !l.events.is_empty()) {
                if !tail_mode {
                    truncated = true;
                }
                None
            } else {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                if mlen > exact_event_budget {
                    anyhow::bail!(
                        "transcript request's max_bytes ({max_bytes}) is too small to fit one page record"
                    );
                }
                Some(marker)
            }
        }
        Some(BufferedEvent::CollapsedLine { .. }) | None => None,
    };

    // Exact serialized length check: if session metadata grew during parsing,
    // pop trailing whole lines (forward mode) or leading oldest lines (tail
    // mode) — or re-fit the sole remaining line once — until strictly `<= max_bytes`.
    let mut refitted_single = false;
    let mut popped_lines = false;
    loop {
        let resp = build_resp(&committed, prov_val.as_ref(), truncated, first_at, has_earlier);
        let actual_len = serde_json::to_vec(&resp)?.len();
        if actual_len <= max_bytes {
            return Ok((resp, prov_val.is_some(), popped_lines));
        }
        let non_empty_count = committed.iter().filter(|l| !l.events.is_empty()).count();
        if prov_val.is_some() && non_empty_count > 0 {
            prov_val = None;
            if !tail_mode {
                truncated = true;
            }
            continue;
        }
        if non_empty_count > 1 {
            popped_lines = true;
            if tail_mode {
                if let Some(first_idx) = committed.iter().position(|l| !l.events.is_empty()) {
                    committed.drain(..=first_idx);
                }
                if let Some(next_idx) = committed.iter().position(|l| !l.events.is_empty()) {
                    if next_idx > 0 {
                        committed.drain(..next_idx);
                    }
                    first_at = committed[0].at;
                    has_earlier = first_at > 0;
                }
            } else {
                while let Some(popped) = committed.pop() {
                    if !popped.events.is_empty() {
                        break;
                    }
                }
            }
            truncated = true;
            continue;
        }
        if non_empty_count == 1 && !refitted_single {
            refitted_single = true;
            let idx = committed.iter().position(|l| !l.events.is_empty()).unwrap();
            let line = std::mem::take(&mut committed[idx].events);
            let as_buf: Vec<BufferedEvent> = line
                .into_iter()
                .map(|e| {
                    if !e.collapsed_ids.is_empty() {
                        BufferedEvent::CollapsedLine {
                            meta: e.meta,
                            ids: e.collapsed_ids,
                            raw_bytes: e.raw_bytes,
                        }
                    } else if e.is_marker {
                        BufferedEvent::Oversized {
                            meta: e.meta,
                            raw_bytes: e.raw_bytes,
                        }
                    } else {
                        BufferedEvent::Full {
                            meta: e.meta,
                            val: e.val,
                            raw_bytes: e.raw_bytes,
                        }
                    }
                })
                .collect();
            let (refitted, _) = fit_first_line(as_buf, exact_event_budget, cancel)?;
            committed[idx].events = refitted;
            continue;
        }
        anyhow::bail!(
            "transcript request's max_bytes ({max_bytes}) is too small for the response envelope"
        );
    }
}

/// Serializes a shaped event using the exact same `OP_TRANSCRIPT` bounded
/// JSON + base64 backstop pipeline, returning a compact omitted marker map if
/// the event exceeds `max_bytes`.
/// Converts a shaped event into its bounded JSON object map (or compact omitted
/// marker when oversized or on unexpected serialization error, so no event is
/// ever silently dropped).
pub(crate) fn event_to_bounded_map(
    e: Event,
    max_bytes: usize,
) -> serde_json::Map<String, serde_json::Value> {
    let fallback_meta = EventMeta::from_event(&e);
    match BufferedEvent::from_event(e, max_bytes) {
        Ok(BufferedEvent::Full {
            val: serde_json::Value::Object(map),
            ..
        }) => map,
        Ok(BufferedEvent::Oversized { meta, raw_bytes }) => {
            let (val, _) = meta.to_omitted_marker(raw_bytes);
            match val {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
        Ok(_) => {
            eprintln!(
                "agent bus: transcript event (id={}) did not serialize as a JSON object",
                fallback_meta.id
            );
            match fallback_meta.to_omitted_marker(0).0 {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
        Err(err) => {
            eprintln!(
                "agent bus: transcript event (id={}) failed to serialize: {err:#}",
                fallback_meta.id
            );
            match fallback_meta.to_omitted_marker(0).0 {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn provisional_event_for_agent(
    ctx: &Ctx,
    agent: &str,
    path: &str,
    finals: &mut Finals,
    p: &Parser,
    turn: Option<&TurnRef>,
    turn_at: Option<Timestamp>,
    stop_at: &mut Time,
) -> Option<(Event, String, String, Time)> {
    let store = ctx.store().ok()?;
    provisional_event_for_store(store, agent, path, finals, p, turn, turn_at, stop_at)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn provisional_event_for_store(
    store: &Store,
    agent: &str,
    path: &str,
    finals: &mut Finals,
    p: &Parser,
    turn: Option<&TurnRef>,
    turn_at: Option<Timestamp>,
    stop_at: &mut Time,
) -> Option<(Event, String, String, Time)> {
    let turn = turn?;
    let entries = store.list_state(agent).ok()?;
    let mut result = None;
    let mut current = false;
    for e in entries {
        if e.key == STATE_KEY_RESULT {
            result = Some(e);
        } else if e.key == STATE_KEY_TRANSCRIPT {
            current = same_path(&e.value, path);
        }
    }
    let result = result?;
    if result.value.is_empty() || !current || !result.updated_at.after(stop_at) {
        return None;
    }
    *stop_at = result.updated_at;
    if let Some(turn_at) = turn_at
        && result.updated_at.timestamp() < turn_at
    {
        return None;
    }
    let pos = p.pos();
    let ts = result.updated_at.utc().format_rfc3339_nano();
    let mut e = finals.provisional(&turn.id, &result.value, &ts, pos)?;
    e.seq = pos.seq;
    Some((e, result.value, turn.id.clone(), result.updated_at))
}

const MAX_REMOTE_STREAM_FRAME_BYTES: usize = 2 * 1024 * 1024;

#[cfg(target_os = "linux")]
fn is_pipe_fd(fd: RawFd) -> bool {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid fstat on process fd into zeroed stat struct.
    unsafe { libc::fstat(fd, &mut st) == 0 && (st.st_mode & libc::S_IFMT) == libc::S_IFIFO }
}

#[cfg(not(target_os = "linux"))]
fn is_pipe_fd(_fd: RawFd) -> bool {
    false
}

fn run_remote_transcript(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    out: &mut dyn Write,
    out_pipe_fd: Option<RawFd>,
) -> anyhow::Result<()> {
    if opts.requests {
        anyhow::bail!(
            "remote transcript reads do not serve request blobs; run agent transcript --requests {} on {}",
            r.name,
            r.host
        );
    }
    if opts.follow {
        let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
        let sock_path = super::bus_stream::stream_socket_path(&bus_dir);
        run_remote_transcript_follow_on_sock(
            ctx,
            bctx,
            r,
            opts,
            &bus_dir,
            &sock_path,
            out,
            out_pipe_fd,
        )
    } else {
        run_remote_transcript_paged(ctx, bctx, r, opts, out)
    }
}

fn run_remote_transcript_paged(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let results_str = opts.shape.results.as_str().to_string();
    super::remote::call_remote(ctx, &r.host, |client| {
        let mut from = opts.from;
        let mut session_token = String::new();
        let mut last_session: Option<TranscriptStreamSession> = None;

        loop {
            if bctx.is_done() || opts.reader_gone.as_ref().is_some_and(|g| g()) {
                return Ok(());
            }
            let req = TranscriptRequest {
                agent: r.name.clone(),
                from,
                until: opts.until,
                talk: opts.shape.talk,
                results: results_str.clone(),
                requests: false,
                session_token: session_token.clone(),
                max_bytes: 0,
                ..TranscriptRequest::default()
            };
            let resp = client.transcript(bctx, r, req)?;
            if resp.session_changed {
                anyhow::bail!(
                    "remote transcript for {r} switched or was rewritten while reading; run agent transcript {r} again"
                );
            }
            let session_frame = TranscriptStreamSession {
                session: resp.session,
                session_token: resp.session_token.clone(),
                scrubbed: resp.scrubbed,
                ..TranscriptStreamSession::default()
            };
            if last_session.as_ref() != Some(&session_frame) {
                let line = typed_json_line("session", &session_frame)?;
                out.write_all(line.as_bytes())?;
                last_session = Some(session_frame);
            }
            for ev in resp.events {
                let mut map = match ev {
                    serde_json::Value::Object(m) => m,
                    other => anyhow::bail!(
                        "remote transcript for {r} returned non-object event: {other}"
                    ),
                };
                map.remove("type");
                let line = typed_json_line("event", &map)?;
                out.write_all(line.as_bytes())?;
            }
            out.flush()?;
            if !resp.truncated {
                return Ok(());
            }
            if resp.next_from <= from {
                anyhow::bail!(
                    "remote transcript page for {r} did not advance cursor (from={from}, next_from={})",
                    resp.next_from
                );
            }
            from = resp.next_from;
            session_token = resp.session_token;
        }
    })
}

fn encode_transcript_stream_start(
    from: i64,
    from_seq: i64,
    session_token: &str,
    opts: &StreamOptions,
) -> anyhow::Result<Vec<u8>> {
    let start = TranscriptStreamStart {
        from,
        from_seq,
        session_token: session_token.to_string(),
        talk: opts.shape.talk,
        results: opts.shape.results.as_str().to_string(),
        requests: false,
        ..TranscriptStreamStart::default()
    };
    let mut line = serde_json::to_vec(&start)?;
    line.push(b'\n');
    Ok(line)
}

fn format_transcript_dial_error(
    err: super::attach_stream::DialFailure,
    host: &str,
    agent: &str,
    sock_path: &Path,
) -> anyhow::Error {
    use super::attach_stream::{DialFailure, sanitize_one_line};
    match err {
        DialFailure::LocalSocketUnavailable(e) => anyhow::anyhow!(
            "local bus stream socket ({}) is not running ({e}); start or restart the bus with agent bus start / agent bus restart",
            sock_path.display()
        ),
        DialFailure::Interrupted => {
            anyhow::anyhow!("interrupted while dialing {host} (transcript/{agent})")
        }
        DialFailure::Io(e) => {
            e.context(format!("dialing transcript stream to {host} (transcript/{agent})"))
        }
        DialFailure::Rejected(e) => {
            let msg = sanitize_one_line(&e.message);
            match e.code {
                StreamErrorCode::NoHost => anyhow::anyhow!(
                    "{host} is not linked on the bus; link it with agent bus trust <{host}.pub.json> and agent bus restart"
                ),
                StreamErrorCode::HostOffline => anyhow::anyhow!(
                    "{host} is not linked on the bus (offline); check agent bus status or run agent bus start on {host}"
                ),
                StreamErrorCode::NotReady => anyhow::anyhow!(
                    "{host} is online on the bus but is not serving transcript streams ({msg}); ensure stream is in --remote-ops and update agent on {host}"
                ),
                StreamErrorCode::Refused => {
                    anyhow::anyhow!("{host} refused transcript stream for transcript/{agent}: {msg}")
                }
                StreamErrorCode::NotFound => {
                    anyhow::anyhow!("agent {agent:?} was not found on {host}: {msg}")
                }
                StreamErrorCode::TooMany => {
                    anyhow::anyhow!("{host} has too many open bus streams: {msg}")
                }
                StreamErrorCode::BusDown => anyhow::anyhow!(
                    "this host's bus is not connected ({msg}); check agent bus status"
                ),
                StreamErrorCode::Timeout => anyhow::anyhow!(
                    "timed out opening transcript stream to {host} (transcript/{agent}): {msg}"
                ),
                StreamErrorCode::Local | StreamErrorCode::BadRequest => anyhow::anyhow!(
                    "stream dial to {host} (transcript/{agent}) failed ({}): {msg}",
                    e.code
                ),
            }
        }
    }
}

enum FollowReadOutcome {
    Done,
    BareEof { made_progress: bool },
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_remote_transcript_follow_on_sock(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    bus_dir: &Path,
    sock_path: &Path,
    out: &mut dyn Write,
    out_pipe_fd: Option<RawFd>,
) -> anyhow::Result<()> {
    use super::attach_stream::{
        DialFailure, LinkWaitOutcome, MAX_IMMEDIATE_REDIALS, WatchLinksClient,
        dial_stream_sock_with_pipeline, is_link_wait_code,
    };

    let (stop_rd, stop_wr) = super::signals::nonblocking_pipe()?;
    let stop_flag = Arc::new(AtomicBool::new(bctx.is_done()));
    let stop_wr_fd = Arc::new(stop_wr);
    let flag_cl = Arc::clone(&stop_flag);
    let wr_cl = Arc::clone(&stop_wr_fd);
    let _on_cancel = bctx.on_done(move || {
        flag_cl.store(true, Ordering::SeqCst);
        super::bus_sock::wake_fd(wr_cl.as_raw_fd());
    });
    if bctx.is_done() {
        stop_flag.store(true, Ordering::SeqCst);
        super::bus_sock::wake_fd(stop_wr_fd.as_raw_fd());
        return Ok(());
    }

    let wake_fd = Some(stop_rd.as_raw_fd());
    let service = format!("transcript/{}", r.name);
    let mut last_at = opts.from;
    let mut last_seq = TRANSCRIPT_OFFSET_NONE;
    let mut session_token = String::new();
    let mut last_session: Option<TranscriptStreamSession> = None;

    // Open persistent watch_links BEFORE the initial dial so every subsequent
    // link transition is strictly ordered against `LinkTracker`'s mutex.
    let mut watcher =
        match WatchLinksClient::connect_with_stop(sock_path, &r.host, wake_fd, &stop_flag) {
            Ok(w) => w,
            Err(DialFailure::Interrupted) => return Ok(()),
            Err(e) => return Err(format_transcript_dial_error(e, &r.host, &r.name, sock_path)),
        };

    let start_line = encode_transcript_stream_start(last_at, last_seq, &session_token, opts)?;
    let mut sock = match dial_stream_sock_with_pipeline(
        sock_path,
        &r.host,
        &service,
        &start_line,
        false,
        wake_fd,
        &stop_flag,
    ) {
        Ok(s) => s,
        Err(DialFailure::Interrupted) => return Ok(()),
        Err(e) => return Err(format_transcript_dial_error(e, &r.host, &r.name, sock_path)),
    };

    watcher.drain_nonblocking();
    ctx.notice(format!("Following {r} (bounded, scrubbed). Ctrl-C stops."));

    let mut immediate_redials: u32 = 0;
    let mut last_transition_seq = watcher.transition_seq();

    loop {
        watcher.note_attached();
        let outcome = read_remote_stream_until_eof(
            r,
            &sock,
            &mut watcher,
            stop_rd.as_raw_fd(),
            &stop_flag,
            out,
            out_pipe_fd,
            opts.reader_gone.as_ref(),
            &mut last_at,
            &mut last_seq,
            &mut session_token,
            &mut last_session,
        )?;
        drop(sock);

        let made_progress = match outcome {
            FollowReadOutcome::Done => return Ok(()),
            FollowReadOutcome::BareEof { made_progress } => made_progress,
        };

        if stop_flag.load(Ordering::SeqCst) || opts.reader_gone.as_ref().is_some_and(|g| g()) {
            return Ok(());
        }

        watcher.drain_nonblocking();
        if made_progress || watcher.transition_seq() != last_transition_seq {
            immediate_redials = 0;
            last_transition_seq = watcher.transition_seq();
        }

        let start_line = encode_transcript_stream_start(last_at, last_seq, &session_token, opts)?;
        if watcher.can_immediate_redial() {
            if !made_progress {
                if immediate_redials >= MAX_IMMEDIATE_REDIALS {
                    anyhow::bail!(
                        "reached the immediate reconnect limit ({MAX_IMMEDIATE_REDIALS} reconnects to {} without progress or a link transition); run agent transcript {r} --follow again",
                        r.host
                    );
                }
                immediate_redials += 1;
            }
            match dial_stream_sock_with_pipeline(
                sock_path,
                &r.host,
                &service,
                &start_line,
                true,
                wake_fd,
                &stop_flag,
            ) {
                Ok(new_sock) => {
                    ctx.notice(format!("[{r}: stream interrupted; reconnected]"));
                    sock = new_sock;
                    continue;
                }
                Err(DialFailure::Interrupted) => return Ok(()),
                Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                    watcher.mark_link_down_from_dial(e.code.as_str());
                }
                Err(DialFailure::LocalSocketUnavailable(_)) => {
                    watcher.mark_bus_down_from_dial();
                }
                Err(other) => {
                    return Err(format_transcript_dial_error(
                        other, &r.host, &r.name, sock_path,
                    ));
                }
            }
        }

        // Link (or local bus) is down: wait purely event-driven on watch_links
        // (reconnecting via BusDirWatcher on local bus restart). Zero timers.
        ctx.notice(format!(
            "[{r}: connection lost ({}); waiting for {} link up — Ctrl-C to stop]",
            watcher.down_reason(),
            r.host
        ));

        loop {
            match watcher.wait_for_link_up_with_stop(
                bus_dir,
                sock_path,
                stop_rd.as_raw_fd(),
                &stop_flag,
            ) {
                LinkWaitOutcome::Interrupted(_) => return Ok(()),
                LinkWaitOutcome::Up => {
                    if opts.reader_gone.as_ref().is_some_and(|g| g()) {
                        return Ok(());
                    }
                    immediate_redials = 0;
                    last_transition_seq = watcher.transition_seq();
                    let start_line =
                        encode_transcript_stream_start(last_at, last_seq, &session_token, opts)?;
                    match dial_stream_sock_with_pipeline(
                        sock_path,
                        &r.host,
                        &service,
                        &start_line,
                        true,
                        wake_fd,
                        &stop_flag,
                    ) {
                        Ok(new_sock) => {
                            sock = new_sock;
                            break;
                        }
                        Err(DialFailure::Interrupted) => return Ok(()),
                        Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                            watcher.mark_link_down_from_dial(e.code.as_str());
                        }
                        Err(DialFailure::LocalSocketUnavailable(_)) => {
                            watcher.mark_bus_down_from_dial();
                        }
                        Err(other) => {
                            return Err(format_transcript_dial_error(
                                other, &r.host, &r.name, sock_path,
                            ));
                        }
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_remote_stream_until_eof(
    r: &AgentRef,
    sock: &std::os::unix::net::UnixStream,
    watcher: &mut super::attach_stream::WatchLinksClient,
    stop_rd: RawFd,
    stop_flag: &AtomicBool,
    out: &mut dyn Write,
    out_pipe_fd: Option<RawFd>,
    reader_gone: Option<&ReaderGone>,
    last_at: &mut i64,
    last_seq: &mut i64,
    session_token: &mut String,
    last_session: &mut Option<TranscriptStreamSession>,
) -> anyhow::Result<FollowReadOutcome> {
    sock.set_nonblocking(true)?;
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    let mut made_progress = false;

    loop {
        if stop_flag.load(Ordering::SeqCst) || reader_gone.is_some_and(|g| g()) {
            return Ok(FollowReadOutcome::Done);
        }

        // Drain all currently buffered bytes from the stream before polling so
        // an `end` / `session_changed` / `error` frame already in the kernel
        // buffer is always decoded before observing POLLHUP / EOF.
        let mut eof = false;
        loop {
            // SAFETY: non-blocking recv on owned UnixStream fd into stack buffer.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                let chunk = &tmp[..n as usize];
                for &b in chunk {
                    if b == b'\n' {
                        if buf.last() == Some(&b'\r') {
                            buf.pop();
                        }
                        if !buf.is_empty() {
                            let mut frame: TranscriptStreamFrame = serde_json::from_slice(&buf)
                                .map_err(|e| {
                                    anyhow::anyhow!(
                                        "invalid transcript stream frame from {r}: {e}"
                                    )
                                })?;
                            buf.clear();
                            clean_transcript_stream_frame(&mut frame);
                            match frame {
                                TranscriptStreamFrame::Session(s) => {
                                    if !s.session_token.is_empty()
                                        && s.session_token != *session_token
                                    {
                                        *session_token = s.session_token.clone();
                                        made_progress = true;
                                    }
                                    if last_session.as_ref() != Some(&s) {
                                        let line = typed_json_line("session", &s)?;
                                        out.write_all(line.as_bytes())?;
                                        out.flush()?;
                                        *last_session = Some(s);
                                    }
                                }
                                TranscriptStreamFrame::Event(mut map) => {
                                    let is_provisional = map
                                        .get("say")
                                        .and_then(|s| s.get("provisional"))
                                        .and_then(|v| v.as_bool())
                                        .unwrap_or(false)
                                        || map
                                            .get("provisional")
                                            .and_then(|v| v.as_bool())
                                            .unwrap_or(false);
                                    if !is_provisional
                                        && let Some(at) = map.get("at").and_then(|v| v.as_i64())
                                    {
                                        let seq = map
                                            .get("seq")
                                            .and_then(|v| v.as_i64())
                                            .unwrap_or(TRANSCRIPT_OFFSET_NONE);
                                        if at > *last_at {
                                            *last_at = at;
                                            *last_seq = seq;
                                            made_progress = true;
                                        } else if at == *last_at && seq > *last_seq {
                                            *last_seq = seq;
                                            made_progress = true;
                                        }
                                    }
                                    map.remove("type");
                                    let line = typed_json_line("event", &map)?;
                                    out.write_all(line.as_bytes())?;
                                    out.flush()?;
                                }
                                TranscriptStreamFrame::End(_) => {
                                    return Ok(FollowReadOutcome::Done);
                                }
                                TranscriptStreamFrame::SessionChanged(_) => {
                                    anyhow::bail!(
                                        "remote transcript for {r} switched or was rewritten; run agent transcript {r} --follow again"
                                    );
                                }
                                TranscriptStreamFrame::Error(e) => {
                                    anyhow::bail!(
                                        "remote transcript stream error ({}): {}",
                                        e.code,
                                        e.message
                                    );
                                }
                            }
                        }
                    } else if buf.len() < MAX_REMOTE_STREAM_FRAME_BYTES {
                        buf.push(b);
                    } else {
                        anyhow::bail!(
                            "remote transcript stream frame from {r} exceeded {MAX_REMOTE_STREAM_FRAME_BYTES} bytes"
                        );
                    }
                }
                continue;
            }
            if n == 0 {
                eof = true;
                break;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                if stop_flag.load(Ordering::SeqCst) {
                    return Ok(FollowReadOutcome::Done);
                }
                continue;
            }
            if err.kind() == std::io::ErrorKind::WouldBlock {
                break;
            }
            eof = true;
            break;
        }

        if eof {
            return Ok(FollowReadOutcome::BareEof { made_progress });
        }

        watcher.drain_nonblocking();

        let watch_fd = watcher.sock_fd();
        let mut fds = [
            libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: watch_fd,
                events: if watch_fd >= 0 { libc::POLLIN } else { 0 },
                revents: 0,
            },
            libc::pollfd {
                fd: out_pipe_fd.unwrap_or(-1),
                events: 0,
                revents: 0,
            },
        ];
        // SAFETY: valid 4-element pollfd array on owned/valid fds (negative fds ignored by poll).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Ok(FollowReadOutcome::BareEof { made_progress });
        }
        if fds[1].revents != 0 || stop_flag.load(Ordering::SeqCst) {
            return Ok(FollowReadOutcome::Done);
        }
        if out_pipe_fd.is_some() && (fds[3].revents & (libc::POLLERR | libc::POLLHUP)) != 0 {
            return Ok(FollowReadOutcome::Done);
        }
        if fds[2].revents != 0 {
            watcher.drain_nonblocking();
        }
    }
}

#[cfg(test)]
#[path = "transcript_test.rs"]
mod transcript_test;
