//! `agent transcript` (Go: internal/cli/transcript.go, and
//! transcript_poll.go in transcript_poll.rs).

mod local_stream;
mod open_meta;
mod ownership;
mod paging;
mod remote;
mod resolve;
mod rpc_target;
mod serve;
mod serve_forward;
mod shape;
mod tail;
mod token;
#[path = "transcript_poll.rs"]
mod transcript_poll;

use std::io::Write;
use std::os::fd::RawFd;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::Context;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::root::Ctx;

// Public & crate-internal API facade preserved for callers and tests.
pub use serve::serve_transcript;

pub(crate) use local_stream::{StreamOptions, TRANSCRIPT_TAIL, stream_transcript};
pub(crate) use open_meta::{
    OpenTranscriptError, ResolvedRpcTarget, SessionResolveError,
    build_transcript_session_with_indexed, open_regular_transcript_checked,
    sanitize_remote_internal, store_agent_status, verify_missing_parent_containment,
};
pub(crate) use paging::{
    MAX_SERVE_LINE_BYTES, RPC_WRAPPER_RESERVE, event_to_bounded_map, omitted_raw_line_marker,
};
#[cfg(test)]
pub(crate) use remote::run_remote_transcript_follow_on_sock;
pub(crate) use resolve::{
    Interrupt, TRANSCRIPT_HEAD, check_line_start_with, check_parseable, harness_reader, live_for,
    live_now, read_at_full, resolve_transcript, same_path, session_at, session_dirs, session_index,
};
pub(crate) use rpc_target::resolve_rpc_target;
#[cfg(test)]
pub(crate) use serve::serve_transcript_with_line_cap;
#[cfg(test)]
pub(crate) use shape::MAX_RPC_TOOL_BYTES;
pub(crate) use shape::{
    Results, Shape, abandon_suffix_start, merge_and_track_turn, provisional_event_for_store,
    seed_provisional_cursor_at, shape_parsed_event, should_skip_event,
};
pub(crate) use tail::{
    BoundedLineScanner, DEFAULT_STREAM_TAIL_BYTES, ScannedLine, read_tail_window,
};
pub(crate) use token::{
    PendingProvisional, ProvisionalCursor, TRANSCRIPT_HEAD_SAMPLE, format_session_token_at,
    make_session_gen, parse_session_token_full, take_checkpoint_for_follow, time_to_unix_nanos,
};
pub(crate) use transcript_poll::reader_gone;

// Test-only re-exports for `transcript_test.rs` (`use super::*;`).
#[cfg(test)]
use super::logs::typed_json_line;
#[cfg(test)]
use agent_base::gostd::filepath;
#[cfg(test)]
use agent_bus::{
    MAX_TRANSCRIPT_REPLY, TRANSCRIPT_OFFSET_NONE, TRANSCRIPT_OMITTED_REASON, TranscriptRequest,
    TranscriptResponse,
};
#[cfg(test)]
use agent_discovery::{self as discovery, Agent as DiscoveryAgent, Session};
#[cfg(test)]
use agent_service::{STATE_KEY_RESULT, STATE_KEY_TRANSCRIPT};
#[cfg(test)]
use agent_store::Time;
#[cfg(test)]
use agent_transcript::{self as transcript, Event, Reader};
#[cfg(test)]
use open_meta::{canonical_session_roots, safe_project_name, verify_session_path_containment};
#[cfg(test)]
use paging::{BufferedEvent, fit_first_line};
#[cfg(test)]
use resolve::TranscriptTarget;
#[cfg(test)]
use ownership::{ContinuedInEntry, OwnStoreIndex, find_own_store_owner, insert_continued_in_cache};
#[cfg(test)]
use serve::serve_transcript_inner;
#[cfg(test)]
use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::os::unix::fs::FileExt;
#[cfg(test)]
use std::path::PathBuf;
#[cfg(test)]
use std::sync::mpsc;
#[cfg(test)]
use tail::TAIL_SCAN_CHUNK;
#[cfg(test)]
use token::{
    CURSOR_MAC_KEY, MAX_CHECKPOINT_CACHE_BYTES, TranscriptCheckpoint, format_session_token_with_key,
};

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
    #[arg(
        long = "follow",
        help = "Keep reading as the transcript grows, until interrupted"
    )]
    pub follow: bool,
    #[arg(
        long = "from",
        value_name = "int",
        default_value = "-1",
        value_parser = flags::parse_int,
        help = "Resume after the line starting at this byte offset (the at of the last event you hold)",
    )]
    pub from: i64,
    #[arg(
        long = "requests",
        help = "Add the request channel: what each model call was sent"
    )]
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
    let out_pipe_fd = remote::is_pipe_fd(libc::STDOUT_FILENO).then_some(libc::STDOUT_FILENO);
    run_transcript_with_out_fd(
        ctx,
        args,
        &mut **out,
        Some(gone),
        out_pipe_fd,
        Intervals::default(),
    )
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
            return match remote::run_remote_transcript(ctx, &bctx, &r, &opts, out, out_pipe_fd) {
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
        match resolve::await_transcript(
            ctx,
            &bctx,
            arg,
            target,
            opts.reader_gone.as_ref(),
            &opts.intervals,
        )? {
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

#[cfg(test)]
#[path = "transcript_test.rs"]
mod transcript_test;
