//! `agent logs` (Go: internal/cli/logs.go), and what the logs op the bus
//! serves to other hosts prints (Go: serveLogs, in remote_ops.go).
use std::collections::HashMap;
use std::io::Write as _;

use agent_base::gostd::filepath;
use agent_base::gostd::os::{self as goos, PathError};
use agent_base::gostd::{strconv, time as gotime};
use agent_base::util;
use agent_bus::{Context, LogsRequest, LogsResponse, MAX_LOGS_REPLY};
use agent_service::AgentService;
use agent_transcript::{self as transcript, ErrUnparseable, Event, PromptEvent, SystemEvent, ToolEvent};
use chrono::Local;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::output::plural;
use super::remote_ops::{LogsChunk, fit_logs_head, fit_logs_tail, json_size};
use super::root::Ctx;

// `agent logs`

pub const DOC: Doc = Doc {
    use_line: "logs <name|session-id|path>",
    short: "Print what an agent or session did (transcript, terminal log, or live --screen)",
    long: r#"Logs prints an agent's last events, oldest first, one per line:

  12:04:31 prompt run the tests
  12:04:40 tool   Bash: go test ./... → ok (34 lines)
  12:05:02 say    All tests pass.
  12:05:02 system turn took 31.2s

Kinds: prompt (a message it got; one that didn't come from a person
typing says where it came from: queued, delivered, task-notification,
peer, command, system), think (its reasoning; a bare "think" where the CLI
kept none of its text), say (text it wrote), tool (a call and its result:
ok, error, interrupted, running in the background, or no result yet),
system (a record of the CLI's own: turn timing, compaction, API errors,
interrupts). Times are local. Text longer than a line is cut and marked
"…", a command or path in its middle so its end shows; --full prints it
whole, with each tool's output.

Instead of an agent's name, give a session id (or the start of one only
one session's id starts with; agent sessions lists them) or a
transcript's path, for any session on this host, an agent's or not: logs
then reads that one transcript.

For a long session, read it in parts rather than whole:
  --talk      only prompts, replies and tool calls, each call on one line
              and its output left out (--full then prints prompts and
              replies whole, still not tool output);
  --grep TEXT only the events whose text, tool call or output contains
              TEXT (ignoring case);
  --start N   from the Nth event (of those --talk and --grep keep), --lines
              of them, instead of the last --lines;
  --since T   only events written at or after T (2h, "2026-11-01 13:30",
              or an RFC 3339 time): what a session added since you last
              read it.
With any of these, each line starts with its number (#N), and a hint
says what part this is and the --start that reads on; --start N --lines
1 --full reads one event whole. --grep, --since and --start go with
--json too, picking the events it prints whole; --talk doesn't.

Another host's logs (NAME@HOST) come redacted by that host, as --scrub
prints them (its terminal log too).

--scrub redacts secrets in place, as agent transcript --scrub does
(tokens, keyed secrets, Authorization values, sign-in URLs, emails,
private keys become [redacted: ...]); nothing else is removed, and pasted
and harness-inserted blocks are labelled as data. With --full and more
than one event, a piece over 4000 characters is cut with a marker naming
the command that reads its event whole (--start N --lines 1 --full is
never cut). A dream's own agents always read logs this way.

--json prints the events as docs/EVENTS.md describes them, one JSON
object per line: for each transcript, a session line, then its events
(a tool's result is an update of its call, sent again whole).

The events come from the transcript the agent's CLI keeps of its session,
whose path the CLI's hooks report (claude and agy agents):
  claude: ~/.claude/projects/<project>/<session id>.jsonl
  agy:    ~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript_full.jsonl
Each path an agent used is listed in <name>.transcripts beside its terminal
log, so logs finds them after cleanup, and across /clear and respawns under
the same name (a line "--- session <id>" marks where one begins).

--terminal prints the terminal log instead, as does logs when there is no
transcript to read (another backend, no hook has fired yet, the file is
gone or unparseable; a hint says which). That log is everything the
agent's terminal showed, cleaned into text: escapes dropped, blank lines
and screen redraws left out; it has no timestamps. Log files are in the
data dir next to the agent binary, not in the working directory; here:
  {log_file}

For an agent on another host, agent logs name@host prints what agent logs
prints there, with the same flags, through the agent bus (its logs op,
which a host serves to peers by default). --since is resolved here, so
"2h" means two hours before this host's now. A bus message holds at most
512 KB: a longer answer keeps the newest events (whole events, whole JSON
lines) and says on stderr how much was left out; --lines asks for fewer.
Terminal controls are stripped from the text.

--screen prints the agent's live terminal screen and recent scrollback
(--lines, default 50) instead of its transcript: useful for dialogs, covered
input lines, or what a person sees now. With --screen, --raw keeps colors and
styling as SGR codes, and --json prints rows of style runs and the cursor."#,
    example: r#"  agent logs researcher
  agent logs researcher --screen --lines 100
  agent logs researcher@hub --screen --raw
  agent logs 3f3a9c --talk --lines 200
  agent logs 3f3a9c --grep "cargo test" --lines 20
  agent logs 3f3a9c --talk --start 201 --lines 200
  agent logs researcher@hub --lines 20
  agent logs researcher@hub --talk
  agent logs researcher --json --since 2h --grep "cargo test"
  agent logs researcher --lines 10 --full
  agent logs researcher --terminal --lines 100"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent logs`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(long = "full", help = "Print each event's text and tool output whole")]
    pub full: bool,
    #[arg(long = "json", help = "Print the sessions and their events as JSON lines")]
    pub json: bool,
    #[arg(
        long = "lines",
        alias = "limit",
        short_alias = 'n',
        value_name = "int",
        default_value = "50",
        value_parser = flags::parse_int,
        help = "Number of events (or terminal lines) to print",
    )]
    pub lines: i64,
    #[arg(long = "raw", help = "With --screen: keep colors and styling, as SGR escape codes")]
    pub raw: bool,
    #[arg(long = "screen", help = "Print the agent's live terminal screen and recent scrollback instead of its transcript")]
    pub screen: bool,
    #[arg(long = "terminal", help = "Print the terminal log instead of the transcript")]
    pub terminal: bool,
    #[arg(long = "talk", help = "Only prompts, replies and one-line tool calls, without tool output")]
    pub talk: bool,
    #[arg(
        long = "scrub",
        help = "Redact secrets in place, and cap long pieces under --full with a pointer to the whole (always, for a dream's agent)"
    )]
    pub scrub: bool,
    #[arg(
        long = "grep",
        value_name = "string",
        default_value = "",
        help = "Only events whose text, tool call or output contains this (ignoring case)"
    )]
    pub grep: String,
    #[arg(
        long = "start",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Print from the Nth event (1 is the first) instead of the last --lines",
    )]
    pub start: i64,
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only events written at or after this time (a duration back from now, a local date and time, or RFC 3339)"
    )]
    pub since: String,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let arg = &args.args[0];
    if args.screen {
        if in_dream(ctx) || in_act(ctx) {
            anyhow::bail!(
                "--screen reads the live terminal screen unscrubbed, so it is refused inside a confined dream or act run (read scrubbed logs only)"
            );
        }
        for (set, flag) in [
            (args.terminal, "--terminal"),
            (args.full, "--full"),
            (args.talk, "--talk"),
            (args.scrub, "--scrub"),
            (!args.grep.is_empty(), "--grep"),
            (args.start != 0, "--start"),
            (!args.since.is_empty(), "--since"),
        ] {
            if set {
                anyhow::bail!(
                    "--screen reads the live terminal screen, so it doesn't go with {flag}"
                );
            }
        }
        if args.raw && args.json {
            anyhow::bail!("--raw and --json don't go together with --screen");
        }
        return run_screen(ctx, arg, args.lines, args.raw, args.json);
    }
    if args.raw {
        anyhow::bail!("--raw goes with --screen: agent logs <name> --screen --raw");
    }
    // A transcript's path is a path, '@' in it or not; name@host otherwise.
    let (name, remote) = if is_path(arg) {
        (arg.clone(), None)
    } else {
        let (r, remote) = super::remote::parse_target(ctx, arg)?;
        (r.name.clone(), remote.then_some(r))
    };
    let opts = LogsOptions {
        lines: args.lines,
        full: args.full,
        json: args.json,
        terminal: args.terminal,
        talk: args.talk,
        grep: args.grep.clone(),
        start: args.start,
        since: if args.since.is_empty() {
            None
        } else {
            Some(super::sessions::parse_since(&args.since, Local::now())?)
        },
        sessions: true,
        scrub: args.scrub || in_dream(ctx),
    };
    // Another host's logs come scrubbed by that host (serve_logs), its terminal log as redacted
    // lines; only here does --terminal refuse --scrub (the raw log can't be).
    if remote.is_some() && opts.terminal {
        LogsOptions { scrub: false, ..opts.clone() }.check()?;
    } else {
        opts.check()?;
    }
    if let Some(r#ref) = remote {
        let req = LogsRequest {
            agent: String::new(),
            lines: opts.lines,
            full: opts.full,
            json: opts.json,
            terminal: opts.terminal,
            talk: opts.talk,
            grep: opts.grep.clone(),
            start: opts.start,
            // Resolved here: a duration or local time means this host's now and zone.
            since: opts
                .since
                .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
                .unwrap_or_default(),
        };
        return super::remote_ops::run_remote_logs(ctx, &r#ref, req, opts.scrub);
    }
    let (chunks, why) = build_logs(ctx, &name, &opts)?;
    if !why.is_empty() {
        ctx.hint(&why);
    }
    let mut out = ctx.out();
    for c in &chunks {
        out.write_all(c.text.as_bytes())?;
    }
    Ok(())
}

/// agent logs' flags (Go: logsOptions).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogsOptions {
    pub lines: i64,
    pub full: bool,
    pub json: bool,
    pub terminal: bool,
    /// Only prompts, replies and one-line tool calls.
    pub talk: bool,
    /// Only events containing this, ignoring case ("" for all).
    pub grep: String,
    /// Print from this event (1-based, of those kept), 0 for the last lines.
    pub start: i64,
    /// Only events written at or after this (an event with no time of its
    /// own goes with the last one before it that has one).
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    /// The argument may be a session id or a transcript's path, not only an
    /// agent's name: this host's own agent logs, never the bus's logs op.
    pub sessions: bool,
    /// Scrub what it prints (scrub_event): what a dream's agent, or a
    /// person mining transcripts, reads.
    pub scrub: bool,
}

impl LogsOptions {
    pub fn check(&self) -> anyhow::Result<()> {
        if self.lines < 1 {
            anyhow::bail!("--lines must be at least 1");
        }
        if self.start < 0 {
            anyhow::bail!("--start must be 1 or more (1 is the first event)");
        }
        if self.json && (self.terminal || self.full) {
            anyhow::bail!("--json prints transcript events whole; it doesn't go with --terminal or --full");
        }
        if self.scrub && self.terminal {
            anyhow::bail!("--terminal prints the raw terminal log, which can't be scrubbed: read the transcript instead");
        }
        if self.parts() && self.terminal {
            anyhow::bail!(
                "--talk, --grep, --start and --since pick transcript events; they don't go with --terminal, which prints the terminal log"
            );
        }
        if self.talk && self.json {
            anyhow::bail!(
                "--talk shortens events into lines to read (tool calls on one line, their output left out), and --json prints events whole: use one (--grep, --since and --start pick events with --json)"
            );
        }
        Ok(())
    }

    /// Whether it reads a transcript in parts (--talk, --grep, --start,
    /// --since): it reads the whole transcript then, and numbers the lines.
    pub fn parts(&self) -> bool {
        self.talk || !self.grep.is_empty() || self.start > 0 || self.since.is_some()
    }

    /// Whether long pieces are cut, each with a marker naming the command
    /// that reads its event whole: --full read for mining (--scrub, or a
    /// dream's agent), more than one event at a time.
    pub fn caps(&self) -> bool {
        self.scrub && self.full && self.lines > 1
    }
}

/// A chunk of a line of text: an event's line(s), a line of the terminal log,
/// or a message (Go: logsChunk{text: ...}).
fn text_chunk(text: String) -> LogsChunk {
    LogsChunk {
        text,
        session: false,
        n: 0,
    }
}

/// Works out what agent logs prints for name on this host: the chunks for
/// stdout, and a hint for stderr ("" for none). The bus's logs op serves the
/// same, so agent logs name@host prints what logs prints there (Go:
/// buildLogs).
pub fn build_logs(ctx: &Ctx, name: &str, o: &LogsOptions) -> anyhow::Result<(Vec<LogsChunk>, String)> {
    let svc: &AgentService = ctx.service()?;
    let an_agent = agent_service::validate_agent_name(name).is_ok()
        && (!svc.transcripts(name).is_empty() || svc.agent(name).is_ok() || log_exists(svc, name));
    if !an_agent && o.sessions {
        match session_logs(ctx, name, o) {
            // A name no agent and no session has: the agent's error, which
            // says what it might have meant.
            Err(e)
                if agent_service::validate_agent_name(name).is_ok()
                    && format!("{e:#}").starts_with("no agent or session matches") => {}
            // The start of several sessions' ids: say no agent has it either.
            Err(e) if agent_service::validate_agent_name(name).is_ok() && !is_path(name) => {
                return Err(anyhow::anyhow!(
                    "no agent named {} here (agent fleet lists them), and as a session: {e:#}",
                    strconv::quote(name)
                ));
            }
            res => return res,
        }
    }
    // The name becomes a path component.
    agent_service::validate_agent_name(name)?;
    if o.terminal {
        return Ok((terminal_log_chunks(svc, name, o.lines)?, String::new()));
    }

    let read = if o.parts() || o.caps() { ALL_EVENTS as i64 } else { o.lines };
    let (mut sessions, why) = read_transcripts(svc, name, read);
    if !why.is_empty() {
        if o.json {
            anyhow::bail!(
                "no transcript to print for {name}: {why}; agent logs {name} --terminal prints its terminal log"
            );
        }
        if !log_exists(svc, name) && svc.agent(name).is_err() {
            return Err(no_log(svc, name));
        }
        let mut chunks = terminal_log_chunks(svc, name, o.lines)?;
        if o.scrub {
            for c in &mut chunks {
                c.text = agent_dream::scrub::redact(&c.text);
            }
        }
        return Ok((chunks, format!("printing {name}'s terminal log: {why}")));
    }
    if o.json {
        return json_chunks(&mut sessions, o);
    }
    if o.scrub {
        redact_text_sessions(&mut sessions);
    }
    if sessions.len() == 1 && sessions[0].events.is_empty() {
        return Ok((
            vec![text_chunk(format!(
                "Agent {name}'s transcript has no events yet ({}).\n",
                sessions[0].file.session.path
            ))],
            String::new(),
        ));
    }
    if o.parts() {
        return Ok(part_chunks(&sessions, o));
    }
    Ok((tail_chunks(&sessions, o), String::new()))
}

/// The last --lines events of the sessions, oldest first, each session
/// after the first marked where it begins (and the first too when the tail
/// starts in a later one).
fn tail_chunks(sessions: &[LogsSession], o: &LogsOptions) -> Vec<LogsChunk> {
    let all: Vec<(usize, usize, &Event)> = sessions
        .iter()
        .enumerate()
        .flat_map(|(i, s)| s.events.iter().enumerate().map(move |(k, e)| (i, k, e)))
        .collect();
    let from = all.len().saturating_sub(o.lines as usize);
    let mut chunks = Vec::new();
    let mut session = None;
    for &(i, k, e) in &all[from..] {
        if session.is_some_and(|s| s != i) || (session.is_none() && i > 0) {
            chunks.push(session_chunk(&sessions[i]));
        }
        session = Some(i);
        chunks.push(text_chunk(event_line(e, o.full, o, &sessions[i], k) + "\n"));
    }
    chunks
}

/// Whether the caller is a worker of an open dream: what it reads of
/// transcripts is scrubbed, whatever it asks (the owner's rule: anything that
/// mines other sessions' transcripts scrubs them first).
///
/// It fails closed: only a caller that is clearly no dream's worker (a
/// person, or an agent the store says has no dream) reads unscrubbed. A
/// store it can't read, or a worker whose dream has just closed, scrubs.
pub(crate) fn in_dream(ctx: &Ctx) -> bool {
    let caller = ctx.caller_agent();
    if caller.is_empty() {
        return false;
    }
    let Ok(store) = ctx.store() else { return true };
    match store.get_state(&caller, super::dream::STATE_KEY_DREAM) {
        Ok(Some(_)) => return true,
        Ok(None) => {}
        Err(_) => return true,
    }
    !matches!(store.open_dream_worker(&caller), Ok(None))
}

/// Whether the caller is a worker of an open `dream act` run. Fails closed
/// on store errors so confined act workers cannot read unscrubbed screens.
fn in_act(ctx: &Ctx) -> bool {
    let caller = ctx.caller_agent();
    if caller.is_empty() {
        return false;
    }
    let Ok(store) = ctx.store() else { return true };
    match store.get_state(&caller, super::dream_act::STATE_KEY_ACT) {
        Ok(Some(_)) => return true,
        Ok(None) => {}
        Err(_) => return true,
    }
    !matches!(store.open_act_run_of(&caller), Ok(None))
}

/// Whether an argument names a transcript by its path rather than an agent
/// or a session id.
fn is_path(arg: &str) -> bool {
    arg.contains('/') || arg.ends_with(".jsonl")
}

/// Redacts each session's collapsed `events` for text output, leaving
/// `s.file.events` and `s.file.session.title` untouched (text output never
/// reads either).
fn redact_text_sessions(sessions: &mut [LogsSession]) {
    for s in sessions {
        s.events.iter_mut().for_each(redact_event);
    }
}

/// An event as whoever mines transcripts reads it (a dream's agent, or
/// --scrub), by the owner's rule as they set it on 2026-11-27: don't delete text a
/// dreamer reads; redact the secrets in it. Each secret (a token, a keyed
/// secret, an Authorization value, a sign-in URL, an email, a private key)
/// is replaced in place by a marker (agent_dream::scrub::redact), in its
/// text, tool call, input, output and structured result alike; a prompt's
/// pasted and harness-inserted blocks are labelled as data, never
/// instructions. Nothing else is removed.
pub(crate) fn redact_event(e: &mut Event) {
    use agent_dream::scrub::{label_blocks, redact};
    let redact_text = |s: &str| redact(&scrub_text_images(s));
    if let Some(p) = &mut e.prompt {
        p.text = redact_text(&label_blocks(&p.text));
        p.command = redact_text(&p.command);
        // A picture can't be redacted: say what it was instead.
        for i in &mut p.images {
            if !is_redacted_marker(&i.data) {
                i.data = redact_image_marker(&i.media_type, i.data.len());
            }
        }
    }
    if let Some(t) = &mut e.think {
        t.text = redact_text(&t.text);
    }
    if let Some(s) = &mut e.say {
        s.text = redact_text(&s.text);
    }
    if let Some(t) = &mut e.tool {
        t.tool_summary.target = redact_text(&t.tool_summary.target);
        t.tool_summary.detail = redact_text(&t.tool_summary.detail);
        t.input = t.input.take().and_then(redact_json);
        t.meta = t.meta.take().and_then(redact_json);
        if let Some(f) = &mut t.tool_summary.file {
            f.text = redact_text(&f.text);
        }
        if let Some(r) = &mut t.result {
            r.output = redact_text(&r.output);
            r.structured = r.structured.take().and_then(redact_json);
        }
    }
    if let Some(s) = &mut e.system {
        s.text = redact_text(&s.text);
        s.data = s.data.take().and_then(redact_json);
    }
    if let Some(r) = &mut e.request {
        // What a model call was sent: redact secrets and replace every image
        // payload across params and message blobs (fail-closed if a blob
        // cannot be re-encoded as JSON).
        r.model = redact_text(&r.model);
        r.params = r.params.take().and_then(redact_json);
        for blob in r.blobs.values_mut() {
            *blob = redact_json(blob.clone()).unwrap_or_else(|| {
                agent_transcript::RawJson::from_json_str(r#""[redacted: blob]""#)
                    .expect("valid json literal")
            });
        }
    }
}

/// Maximum recursion depth when parsing JSON-encoded strings inside JSON values
/// or text fields to scrub nested image payloads.
const MAX_NESTED_JSON_DEPTH: usize = 4;

/// Minimum length for the blunt base64-blob backstop. 32 KiB of base64 (~24 KiB
/// decoded) catches even small screenshots/thumbnails from any unrecognized
/// shape while staying well above normal identifiers, hashes, and code lines.
pub(crate) const BASE64_BACKSTOP_MIN_BYTES: usize = 32 << 10;

pub(crate) fn redact_image_marker(media_type: &str, bytes: usize) -> String {
    let mt = if media_type.is_empty() { "image" } else { media_type };
    format!("[redacted: image, {mt}, {bytes} bytes of base64]")
}

/// Reports whether `s` is already a complete, bounded redaction marker
/// (`[redacted:...]` under 128 bytes) so an attacker-controlled prefix like
/// `"[redacted..."` followed by a real payload cannot disable redaction.
fn is_redacted_marker(s: &str) -> bool {
    s.len() < 128 && s.starts_with("[redacted:") && s.ends_with(']')
}

/// ASCII case-insensitive substring check without allocating.
fn contains_ascii_ci(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return false;
    }
    h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

fn might_contain_data_uri(s: &str) -> bool {
    contains_ascii_ci(s, "data:") || contains_ascii_ci(s, "data%3a")
}

static DATA_URI_HEADER_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(
        r#"(?i)data(?::|%3a)(image(?:/|%2f)[A-Za-z0-9.+-]+)(?:(?:;|%3b)(?:[ \t]|%20)*(?:"[^"]*"|[^;,\s<>()"]+)*?)*(?:;|%3b)(?:[ \t]|%20)*base64(?:,|%2c)(?:[ \t]|%20)*"#,
    )
    .unwrap()
});

/// Consumes one contiguous run of base64 / percent-encoded bytes starting at
/// `s[0]`, returning its byte length.
fn scan_data_uri_b64_segment(s: &str) -> usize {
    let b = s.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        if is_base64_byte(b[i]) {
            i += 1;
        } else if b[i] == b'%'
            && i + 2 < b.len()
            && b[i + 1].is_ascii_hexdigit()
            && b[i + 2].is_ascii_hexdigit()
        {
            i += 3;
        } else {
            break;
        }
    }
    i
}

fn ends_with_b64_padding(seg: &str) -> bool {
    seg.ends_with('=')
        || (seg.len() >= 3 && seg.as_bytes()[seg.len() - 3..].eq_ignore_ascii_case(b"%3d"))
}

/// Replaces inline `data:image/*[;params];base64,...` data URIs in text
/// (matching literal or percent-encoded delimiters, `;base64,` in any case,
/// RFC 2397 parameters including quoted values, URL-safe base64, percent-encoded
/// padding, optional spaces after `,`, and indented wrapped lines without
/// swallowing subsequent `data:` URIs or `key=val` lines) with the standard
/// image redaction marker.
fn scrub_data_uri_images(s: &str) -> String {
    if !might_contain_data_uri(s) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len().min(4096));
    let mut pos = 0usize;
    let mut changed = false;
    while pos < s.len() {
        let Some(caps) = DATA_URI_HEADER_RE.captures(&s[pos..]) else {
            break;
        };
        let header = caps.get(0).unwrap();
        let header_start = pos + header.start();
        let payload_start = pos + header.end();
        let first_len = scan_data_uri_b64_segment(&s[payload_start..]);
        if first_len == 0 {
            out.push_str(&s[pos..payload_start]);
            pos = payload_start;
            continue;
        }
        let mut payload_end = payload_start + first_len;
        let mut last_seg = &s[payload_start..payload_end];
        // Consume wrapped / indented multiline base64 continuations while
        // stopping before padding termination, `key=val`, `label:`, or another
        // `data:` / `data%3a` URI on the next line.
        while !ends_with_b64_padding(last_seg) {
            let rem = &s[payload_end..];
            let nl_len = if rem.starts_with("\r\n") {
                2
            } else if rem.starts_with('\n') {
                1
            } else {
                break;
            };
            let after_nl = &rem[nl_len..];
            let indent = after_nl
                .bytes()
                .take_while(|&c| c == b' ' || c == b'\t')
                .count();
            let cand = &after_nl[indent..];
            let seg_len = scan_data_uri_b64_segment(cand);
            if seg_len == 0 {
                break;
            }
            let seg = &cand[..seg_len];
            let after_seg = &cand[seg_len..];
            if after_seg.starts_with(':')
                || contains_ascii_ci(seg, "data%3a")
                || seg.trim_end_matches('=').contains('=')
            {
                break;
            }
            payload_end += nl_len + indent + seg_len;
            last_seg = seg;
            if !after_seg.starts_with('\r') && !after_seg.starts_with('\n') {
                break;
            }
        }

        let raw_mt = &caps[1];
        let mt_owned;
        let mt = if raw_mt.len() > 8 && raw_mt.as_bytes()[5..8].eq_ignore_ascii_case(b"%2f") {
            mt_owned = format!("image/{}", &raw_mt[8..]);
            mt_owned.as_str()
        } else {
            raw_mt
        };
        out.push_str(&s[pos..header_start]);
        out.push_str(&redact_image_marker(mt, payload_end - payload_start));
        pos = payload_end;
        changed = true;
    }
    if !changed {
        return s.to_string();
    }
    out.push_str(&s[pos..]);
    out
}

fn is_base64_byte(b: u8) -> bool {
    matches!(
        b,
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' | b'=' | b'-' | b'_'
    )
}

/// Reports whether `s` is at least `BASE64_BACKSTOP_MIN_BYTES` long and at
/// least 98% of its non-line-break bytes (ignoring literal CR/LF and
/// JSON-escaped `\r`/`\n`) belong to the standard or URL-safe base64 alphabet.
pub(crate) fn is_mostly_base64(s: &str) -> bool {
    if s.len() < BASE64_BACKSTOP_MIN_BYTES {
        return false;
    }
    let bytes = s.as_bytes();
    let mut b64: usize = 0;
    let mut denom: usize = 0;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\r' || b == b'\n' {
            i += 1;
            continue;
        }
        if b == b'\\' && i + 1 < bytes.len() && matches!(bytes[i + 1], b'r' | b'n') {
            i += 2;
            continue;
        }
        if is_base64_byte(b) {
            b64 += 1;
        }
        denom += 1;
        i += 1;
    }
    denom >= BASE64_BACKSTOP_MIN_BYTES && b64.saturating_mul(100) >= denom.saturating_mul(98)
}

/// Blunt backstop: replaces a string that is mostly base64 (`>= 32 KiB`), or
/// any embedded contiguous base64 run of `>= 32 KiB` non-line-break bytes
/// (treating both literal CR/LF and JSON-escaped `\r`/`\n` as line breaks)
/// inside a larger string, with `[redacted: image, base64, <n> bytes of base64]`.
pub(crate) fn scrub_long_base64(s: &str) -> std::borrow::Cow<'_, str> {
    if s.len() < BASE64_BACKSTOP_MIN_BYTES {
        return std::borrow::Cow::Borrowed(s);
    }
    if is_mostly_base64(s) {
        return std::borrow::Cow::Owned(redact_image_marker("base64", s.len()));
    }
    let bytes = s.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if !is_base64_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        let mut last_b64 = i;
        let mut b64_count = 0usize;
        while i < bytes.len() {
            if is_base64_byte(bytes[i]) {
                b64_count += 1;
                last_b64 = i;
                i += 1;
            } else if bytes[i] == b'\r' || bytes[i] == b'\n' {
                i += 1;
            } else if bytes[i] == b'\\'
                && i + 1 < bytes.len()
                && matches!(bytes[i + 1], b'r' | b'n')
            {
                i += 2;
            } else {
                break;
            }
        }
        if b64_count >= BASE64_BACKSTOP_MIN_BYTES {
            let end = last_b64 + 1;
            let buf = out.get_or_insert_with(|| String::with_capacity(s.len().min(4096)));
            buf.push_str(&s[copied..start]);
            buf.push_str(&redact_image_marker("base64", end - start));
            copied = end;
        }
    }
    match out {
        Some(mut buf) => {
            buf.push_str(&s[copied..]);
            std::borrow::Cow::Owned(buf)
        }
        None => std::borrow::Cow::Borrowed(s),
    }
}

/// Scrubs image payloads in a plain-text field (including serialized JSON
/// strings, JSON lines embedded in tool output, `data:image/*` URIs, and the
/// blunt `>= 32 KiB` base64 backstop).
fn scrub_text_images(s: &str) -> String {
    let trimmed = s.trim();
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(mut val) = serde_json::from_str::<serde_json::Value>(trimmed)
        && scrub_json_images(&mut val, None, 0)
        && let Ok(out) = serde_json::to_string(&val)
    {
        return scrub_long_base64(&scrub_data_uri_images(&out)).into_owned();
    }
    if s.contains('\n')
        && (contains_ascii_ci(s, "base64")
            || contains_ascii_ci(s, "image")
            || contains_ascii_ci(s, "mediatype")
            || contains_ascii_ci(s, "contenttype")
            || contains_ascii_ci(s, "content_type"))
    {
        let mut any_changed = false;
        let mut rebuilt = String::with_capacity(s.len().min(4096));
        for segment in s.split_inclusive('\n') {
            let (body, nl) = match segment.strip_suffix('\n') {
                Some(b) => (b, "\n"),
                None => (segment, ""),
            };
            let t = body.trim();
            if ((t.starts_with('{') && t.ends_with('}'))
                || (t.starts_with('[') && t.ends_with(']')))
                && let Ok(mut val) = serde_json::from_str::<serde_json::Value>(t)
                && scrub_json_images(&mut val, None, 0)
                && let Ok(out) = serde_json::to_string(&val)
            {
                rebuilt.push_str(&out);
                rebuilt.push_str(nl);
                any_changed = true;
                continue;
            }
            rebuilt.push_str(segment);
        }
        if any_changed {
            return scrub_long_base64(&scrub_data_uri_images(&rebuilt)).into_owned();
        }
    }
    let after_uri = scrub_data_uri_images(s);
    scrub_long_base64(&after_uri).into_owned()
}

/// Walks a parsed JSON value and replaces every image / base64 media payload
/// in place with `[redacted: image, <media_type>, <n> bytes of base64]`:
/// - `"type": "base64"` source objects (`data`),
/// - Claude `toolUseResult` image objects (`file.base64`),
/// - any object whose `type` / `media_type` / `mediaType` / `mime_type` /
///   `mimeType` / `content_type` / `contentType` is `image/*` or `image`
///   (`data` or `base64`), propagating image-ness into child `source`, `image`,
///   and `file` objects,
/// - nested JSON strings (up to `MAX_NESTED_JSON_DEPTH` levels deep),
/// - inline `data:image/*[;params];base64,...` URIs,
/// - blunt `>= 32 KiB` base64-blob backstop.
///
/// Returns `true` if any string inside `v` was modified.
fn scrub_json_images(
    v: &mut serde_json::Value,
    inherited_media_type: Option<&str>,
    depth: usize,
) -> bool {
    match v {
        serde_json::Value::String(s) => {
            let mut changed = false;
            if depth < MAX_NESTED_JSON_DEPTH {
                let trimmed = s.trim();
                if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
                    || (trimmed.starts_with('[') && trimmed.ends_with(']')))
                    && let Ok(mut inner) = serde_json::from_str::<serde_json::Value>(trimmed)
                    && scrub_json_images(&mut inner, inherited_media_type, depth + 1)
                    && let Ok(reserialized) = serde_json::to_string(&inner)
                {
                    *s = reserialized;
                    changed = true;
                }
            }
            if might_contain_data_uri(s) {
                let next = scrub_data_uri_images(s);
                if next != *s {
                    *s = next;
                    changed = true;
                }
            }
            if let std::borrow::Cow::Owned(next) = scrub_long_base64(s) {
                *s = next;
                changed = true;
            }
            changed
        }
        serde_json::Value::Array(arr) => {
            let mut changed = false;
            for item in arr {
                if scrub_json_images(item, inherited_media_type, depth) {
                    changed = true;
                }
            }
            changed
        }
        serde_json::Value::Object(map) => {
            let mut changed = false;
            let ty = map
                .get("type")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let media_type = map
                .get("media_type")
                .or_else(|| map.get("mediaType"))
                .or_else(|| map.get("mime_type"))
                .or_else(|| map.get("mimeType"))
                .or_else(|| map.get("content_type"))
                .or_else(|| map.get("contentType"))
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let ty_is_image_mime = ty.to_ascii_lowercase().starts_with("image/");
            let media_is_image = media_type.to_ascii_lowercase().starts_with("image/");
            let is_base64_source = ty.eq_ignore_ascii_case("base64");
            let is_image_obj = inherited_media_type.is_some()
                || ty.eq_ignore_ascii_case("image")
                || ty_is_image_mime
                || media_is_image;
            let effective_mt = if !media_type.is_empty() {
                media_type.as_str()
            } else if ty_is_image_mime {
                ty.as_str()
            } else if let Some(inh) = inherited_media_type {
                inh
            } else if is_base64_source {
                "base64"
            } else {
                "image"
            };

            if is_base64_source || is_image_obj {
                for field in ["data", "blob", "b64_json"] {
                    if let Some(serde_json::Value::String(d)) = map.get_mut(field)
                        && !is_redacted_marker(d)
                    {
                        *d = redact_image_marker(effective_mt, d.len());
                        changed = true;
                    }
                }
            }
            if let Some(serde_json::Value::String(b)) = map.get_mut("base64")
                && !is_redacted_marker(b)
            {
                *b = redact_image_marker(effective_mt, b.len());
                changed = true;
            }
            for (key, val) in map.iter_mut() {
                let child_inherited = if (is_image_obj
                    && matches!(key.as_str(), "source" | "image" | "file" | "resource"))
                    || key == "image"
                {
                    Some(if is_image_obj { effective_mt } else { "image" })
                } else {
                    None
                };
                if scrub_json_images(val, child_inherited, depth) {
                    changed = true;
                }
            }
            changed
        }
        _ => false,
    }
}

/// Post-shaping backstop over an already-serialized `serde_json::Value`:
/// ensures no string value (or object key) anywhere in an outgoing event
/// carries an unrecognized `>= 32 KiB` base64 payload. Returns `true` if `v`
/// was modified.
pub(crate) fn scrub_value_base64_backstop(v: &mut serde_json::Value) -> bool {
    match v {
        serde_json::Value::String(s) => {
            if let std::borrow::Cow::Owned(next) = scrub_long_base64(s) {
                *s = next;
                return true;
            }
            false
        }
        serde_json::Value::Array(arr) => {
            let mut changed = false;
            for item in arr {
                if scrub_value_base64_backstop(item) {
                    changed = true;
                }
            }
            changed
        }
        serde_json::Value::Object(map) => {
            let mut changed = false;
            let has_long_key = map
                .keys()
                .any(|k| k.len() >= BASE64_BACKSTOP_MIN_BYTES);
            if has_long_key {
                let old = std::mem::take(map);
                for (k, mut val) in old {
                    let new_k = match scrub_long_base64(&k) {
                        std::borrow::Cow::Owned(next) => {
                            changed = true;
                            next
                        }
                        std::borrow::Cow::Borrowed(_) => k,
                    };
                    if scrub_value_base64_backstop(&mut val) {
                        changed = true;
                    }
                    map.insert(new_k, val);
                }
            } else {
                for val in map.values_mut() {
                    if scrub_value_base64_backstop(val) {
                        changed = true;
                    }
                }
            }
            changed
        }
        _ => false,
    }
}

/// A JSON value redacted as text: first replaces every image/base64 media
/// payload structurally (including nested JSON strings and the long-base64
/// backstop), then redacts secrets in place across the serialized JSON text
/// (catching JSON key-value secrets like `{"password":"..."}`). A marker holds
/// no quote or backslash, so it stays JSON; in the unlikely case it doesn't,
/// the redacted text is kept as a JSON string, so nothing is lost.
fn redact_json(j: agent_transcript::RawJson) -> Option<agent_transcript::RawJson> {
    let scrubbed = match serde_json::from_str::<serde_json::Value>(j.as_str()) {
        Ok(mut val) => {
            scrub_json_images(&mut val, None, 0);
            serde_json::to_string(&val).unwrap_or_else(|_| scrub_text_images(j.as_str()))
        }
        Err(_) => scrub_text_images(j.as_str()),
    };
    let r = agent_dream::scrub::redact(&scrubbed);
    if let Ok(v) = agent_transcript::RawJson::from_json_string(r.clone()) {
        return Some(v);
    }
    agent_transcript::RawJson::from_json_string(serde_json::to_string(&r).ok()?).ok()
}

/// One line's text redacted (a session's title, a recorded command's words):
/// strips inline `data:image/*` URIs / nested images / long base64 blobs, then
/// redacts secrets via `agent_dream::scrub::redact`, cutting nothing else.
pub(crate) fn redact_line(s: &str) -> String {
    agent_dream::scrub::redact(&scrub_text_images(s))
}

/// How many characters of one piece of an event (a prompt, a reply, a
/// tool's output) a capped read prints.
pub const CAP_CHARS: usize = 4000;

/// An event's line as logs prints it: format_event, with each long piece
/// cut and marked when the read caps (LogsOptions::caps). The marker names
/// the command that reads the event whole: `k` is its place in `s`'s
/// events, which hold the whole session when the read caps.
fn event_line(e: &Event, full: bool, o: &LogsOptions, s: &LogsSession, k: usize) -> String {
    if !(o.caps() && full) {
        return format_event(e, full);
    }
    // By its path, which always resolves (an id needs the session listed).
    let whole = format!(
        "agent logs {} --start {} --lines 1 --full",
        s.file.session.path,
        k + 1
    );
    let cap = |t: &mut String| {
        let n = t.chars().count();
        if n > CAP_CHARS {
            let kept: String = t.chars().take(CAP_CHARS).collect();
            *t = format!("{kept}\n[… {} more characters cut; the whole event: {whole}]", n - CAP_CHARS);
        }
    };
    let mut e = e.clone();
    if let Some(p) = &mut e.prompt {
        cap(&mut p.text);
    }
    if let Some(t) = &mut e.think {
        cap(&mut t.text);
    }
    if let Some(x) = &mut e.say {
        cap(&mut x.text);
    }
    if let Some(r) = e.tool.as_mut().and_then(|t| t.result.as_mut()) {
        cap(&mut r.output);
    }
    format_event(&e, full)
}

/// How many events a read in parts asks for: all of them.
const ALL_EVENTS: usize = 1 << 40;

/// The line that marks where a session begins, after the first.
fn session_chunk(s: &LogsSession) -> LogsChunk {
    LogsChunk {
        text: format!(
            "--- session {} ({})\n",
            s.file.session.session_id, s.file.session.harness
        ),
        session: true,
        n: 0,
    }
}

/// What agent logs prints for one session named by its id or its
/// transcript's path (agent transcript's resolve_transcript finds it): any
/// session on this host, an agent's or not.
fn session_logs(ctx: &Ctx, arg: &str, o: &LogsOptions) -> anyhow::Result<(Vec<LogsChunk>, String)> {
    if o.terminal {
        anyhow::bail!(
            "--terminal prints an agent's terminal log, and {} isn't an agent here: give the agent's name (agent fleet)",
            strconv::quote(arg)
        );
    }
    let target = super::transcript::resolve_transcript(ctx, arg)?;
    if target.unwritten {
        anyhow::bail!(
            "session {} has no transcript yet: {} isn't written (Claude Code writes it at the first prompt)",
            target.session.session_id,
            target.path
        );
    }
    let read = if o.parts() || o.caps() { ALL_EVENTS } else { o.lines as usize };
    let f = transcript::read_file(&target.path, Some(target.reader), read)
        .map_err(|e| anyhow::anyhow!("can't read {}: {}", target.path, read_error_text(&target.path, &e)))?;
    let mut events = transcript::latest(&f.events);
    if !o.parts() && !o.caps() && events.len() > o.lines as usize {
        events.drain(..events.len() - o.lines as usize);
    }
    let mut sessions = vec![LogsSession { file: f, events }];
    if o.json {
        return json_chunks(&mut sessions, o);
    }
    if o.scrub {
        redact_text_sessions(&mut sessions);
    }
    if sessions[0].events.is_empty() {
        return Ok((
            vec![text_chunk(format!(
                "Session {}'s transcript has no events yet ({}).\n",
                target.session.session_id, target.path
            ))],
            String::new(),
        ));
    }
    if o.parts() {
        return Ok(part_chunks(&sessions, o));
    }
    Ok((tail_chunks(&sessions, o), String::new()))
}

/// The part of a transcript read in parts: the events --talk, --grep and
/// --since keep, numbered from 1, and of those, --lines from --start (or the
/// last --lines). `kept[first..last]` is the part; the hint says which part
/// this is and how to read on.
struct Part<'a> {
    kept: Vec<(usize, usize, &'a Event)>,
    first: usize,
    last: usize,
    hint: String,
}

fn part_of<'a>(sessions: &'a [LogsSession], o: &LogsOptions) -> Part<'a> {
    let needle = o.grep.to_lowercase();
    let mut kept: Vec<(usize, usize, &Event)> = Vec::new();
    for (i, s) in sessions.iter().enumerate() {
        // The time of the last event that had one: an event without its own
        // goes with it.
        let mut when: Option<chrono::DateTime<chrono::Utc>> = None;
        for (k, e) in s.events.iter().enumerate() {
            if let Ok(t) = chrono::DateTime::parse_from_rfc3339(&e.ts) {
                when = Some(t.with_timezone(&chrono::Utc));
            }
            if let Some(since) = o.since
                && when.is_none_or(|t| t < since)
            {
                continue;
            }
            if o.talk && !is_talk(e) {
                continue;
            }
            if !needle.is_empty() && !event_text(e).to_lowercase().contains(&needle) {
                continue;
            }
            kept.push((i, k, e));
        }
    }
    let total = kept.len();
    let lines = o.lines as usize;
    let first = if o.start > 0 {
        (o.start as usize - 1).min(total)
    } else {
        total.saturating_sub(lines)
    };
    let last = (first + lines).min(total);
    let what = match (o.talk, needle.is_empty()) {
        (true, true) => "talk events".to_string(),
        (true, false) => format!("talk events matching {}", strconv::quote(&o.grep)),
        (false, false) => format!("events matching {}", strconv::quote(&o.grep)),
        (false, true) => "events".to_string(),
    };
    let hint = if total == 0 {
        format!("no {what}")
    } else if first >= total {
        format!("--start {} is past the last of {total} {what}", o.start)
    } else if last < total {
        format!(
            "{what} {}-{last} of {total}; --start {} reads on",
            first + 1,
            last + 1
        )
    } else {
        format!("{what} {}-{last} of {total}", first + 1)
    };
    Part {
        kept,
        first,
        last,
        hint,
    }
}

/// A transcript read in parts, as numbered lines.
fn part_chunks(sessions: &[LogsSession], o: &LogsOptions) -> (Vec<LogsChunk>, String) {
    let p = part_of(sessions, o);
    let mut chunks = Vec::new();
    let mut session = None;
    for (n, (i, k, e)) in p.kept[p.first..p.last].iter().enumerate() {
        // A window that starts in a later session says which one it is.
        if session.is_some_and(|s| s != *i) || (session.is_none() && *i > 0) {
            chunks.push(session_chunk(&sessions[*i]));
        }
        session = Some(*i);
        // --talk never prints tool output, --full or not.
        let full = o.full && !(o.talk && e.tool.is_some());
        let line = event_line(e, full, o, &sessions[*i], *k);
        let n = p.first + n + 1;
        chunks.push(LogsChunk {
            n,
            ..text_chunk(format!("#{n} {line}\n"))
        });
    }
    (chunks, p.hint)
}

/// What --json prints of the sessions read: their events, or with --grep,
/// --since or --start the part those pick. When `o.scrub` is set, only emitted
/// sessions and kept entries of `s.file.events` are redacted; `s.events` is
/// redacted first only when `--grep` is active so `--grep` cannot act as an
/// unredacted secret-existence oracle.
fn json_chunks(
    sessions: &mut [LogsSession],
    o: &LogsOptions,
) -> anyhow::Result<(Vec<LogsChunk>, String)> {
    if o.parts() {
        return part_json_chunks(sessions, o);
    }
    Ok((event_line_chunks(sessions, o.scrub)?, String::new()))
}

/// A transcript read in parts (--grep, --since, --start), as --json's event
/// stream: each session that holds an event of the part, then those events.
fn part_json_chunks(
    sessions: &mut [LogsSession],
    o: &LogsOptions,
) -> anyhow::Result<(Vec<LogsChunk>, String)> {
    if o.scrub && !o.grep.is_empty() {
        for s in sessions.iter_mut() {
            s.events.iter_mut().for_each(redact_event);
        }
    }
    let (ids, hint) = {
        let p = part_of(sessions, o);
        let mut ids: Vec<HashMap<String, usize>> = vec![HashMap::new(); sessions.len()];
        for (n, (i, _, e)) in p.kept[p.first..p.last].iter().enumerate() {
            ids[*i].insert(e.id.clone(), p.first + n + 1);
        }
        (ids, p.hint)
    };
    let mut chunks = Vec::new();
    for (s, kept) in sessions.iter_mut().zip(&ids) {
        if !kept.is_empty() {
            chunks.extend(session_json_chunks(&mut s.file, kept, o.scrub)?);
        }
    }
    Ok((chunks, hint))
}

/// Whether --talk keeps an event: what was said, and the calls made.
fn is_talk(e: &Event) -> bool {
    e.prompt.is_some() || e.say.is_some() || e.tool.is_some()
}

/// The text --grep looks in: an event's text, and a tool call's name,
/// target, detail and output.
fn event_text(e: &Event) -> String {
    if let Some(p) = &e.prompt {
        return p.text.clone();
    }
    if let Some(t) = &e.think {
        return t.text.clone();
    }
    if let Some(s) = &e.say {
        return s.text.clone();
    }
    if let Some(t) = &e.tool {
        let out = t.result.as_ref().map(|r| r.output.as_str()).unwrap_or("");
        return format!("{}\n{}\n{}\n{out}", t.name, t.target, t.detail);
    }
    if let Some(s) = &e.system {
        return s.text.clone();
    }
    String::new()
}

/// A transcript read for logs: the stream its lines make, and the events logs
/// prints, each in its latest state (Go: logsSession).
pub struct LogsSession {
    pub file: transcript::File,
    pub events: Vec<Event>,
}

/// Reads the last n events of the named agent's transcripts, newest
/// transcript first, going back to older ones while it has fewer than n. It
/// returns the sessions that hold them, oldest first, or why there is no
/// transcript to read: the newest must be readable, while an older one that
/// isn't just ends the search (Go: readTranscripts).
fn read_transcripts(svc: &AgentService, name: &str, n: i64) -> (Vec<LogsSession>, String) {
    let refs = svc.transcripts(name);
    if refs.is_empty() {
        return (Vec::new(), "no transcript recorded for it".to_string());
    }
    let mut sessions: Vec<LogsSession> = Vec::new();
    let mut seen_sessions: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut total: i64 = 0;
    for r in refs.iter().rev() {
        if total >= n {
            break;
        }
        let reader = svc.transcript_reader(&r.backend);
        let f = match transcript::read_file(&r.path, reader.as_deref(), (n - total) as usize) {
            Ok(f) => f,
            Err(e) => {
                if !sessions.is_empty() {
                    break;
                }
                if goos::is_not_exist(&e) {
                    return (Vec::new(), format!("its transcript {} is gone", r.path));
                }
                return (
                    Vec::new(),
                    format!("its transcript {} can't be read: {}", r.path, read_error_text(&r.path, &e)),
                );
            }
        };
        // Only deduplicate by `(harness, session_id)` for built-in transcript
        // readers (claude/agy/kimi), where `session_id` identifies one
        // conversation across sibling paths (e.g. agy's compact vs full logs).
        // Custom/unknown backends fall back to stem-based IDs that can collide
        // across distinct directories (e.g. `/a/chat.jsonl` vs `/b/chat.jsonl`),
        // so key them by `(backend, path)`.
        let dedupe_key = if reader.is_some() && !f.session.session_id.is_empty() {
            (f.session.harness.clone(), f.session.session_id.clone())
        } else {
            (r.backend.clone(), r.path.clone())
        };
        if !seen_sessions.insert(dedupe_key) {
            continue;
        }
        let mut events = transcript::latest(&f.events);
        let keep = (n - total) as usize;
        if events.len() > keep {
            events.drain(..events.len() - keep);
        }
        total += events.len() as i64;
        let empty = events.is_empty();
        sessions.push(LogsSession { file: f, events });
        if empty && sessions.len() > 1 {
            sessions.pop();
        }
    }
    sessions.reverse();
    (sessions, String::new())
}

/// The Go text of an error transcript::read_file returned: the unparseable
/// error's own message (Go wraps ErrUnparseable with %w, so its text comes
/// first), and an open's error as os.Open says it.
pub(crate) fn read_error_text(path: &str, e: &anyhow::Error) -> String {
    if e.downcast_ref::<ErrUnparseable>().is_some() || e.chain().any(|c| c.is::<ErrUnparseable>()) {
        return e.to_string();
    }
    if let Some(io) = e.downcast_ref::<std::io::Error>() {
        return format!("open {path}: {}", goos::errno_text(io));
    }
    format!("{e:#}")
}

/// Renders each session as docs/EVENTS.md frames it: a session line, then its
/// events, updates included, for the events logs would print (Go:
/// eventLineChunks).
fn event_line_chunks(sessions: &mut [LogsSession], scrub: bool) -> anyhow::Result<Vec<LogsChunk>> {
    let mut chunks = Vec::new();
    for s in sessions {
        let kept: HashMap<&str, usize> = s.events.iter().map(|e| (e.id.as_str(), 0)).collect();
        chunks.extend(session_json_chunks(&mut s.file, &kept, scrub)?);
    }
    Ok(chunks)
}

/// One session's session line, then its events whose ids are in kept,
/// updates included, each chunk numbered as kept says (0 for none).
fn session_json_chunks<K: std::borrow::Borrow<str> + Eq + std::hash::Hash>(
    file: &mut transcript::File,
    kept: &HashMap<K, usize>,
    scrub: bool,
) -> anyhow::Result<Vec<LogsChunk>> {
    if scrub {
        file.session.title = redact_line(&file.session.title);
    }
    let mut chunks = vec![LogsChunk {
        text: typed_json_line("session", &file.session)?,
        session: true,
        n: 0,
    }];
    for e in &mut file.events {
        if let Some(&n) = kept.get(e.id.as_str()) {
            if scrub {
                redact_event(e);
            }
            chunks.push(LogsChunk {
                n,
                ..text_chunk(typed_json_line("event", e)?)
            });
        }
    }
    Ok(chunks)
}

/// A line of an event stream: v's JSON object with a "type" field first, as
/// Go encodes a struct embedding v after a Type field, then a newline (Go:
/// sessionLine, eventLine, and their json.Encoder with SetEscapeHTML(false)).
pub(crate) fn typed_json_line<T: Serialize + ?Sized>(typ: &str, v: &T) -> anyhow::Result<String> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(b"{\"type\":");
    agent_base::gostd::json::to_writer(&mut out, typ, false)?;
    let body_start = out.len();
    agent_base::gostd::json::to_writer(&mut out, v, false)?;
    if out.get(body_start) != Some(&b'{') {
        anyhow::bail!("a {typ} line that isn't a JSON object");
    }
    if &out[body_start..] == b"{}" {
        out[body_start] = b'}';
        out.pop();
    } else {
        out[body_start] = b',';
    }
    out.push(b'\n');
    Ok(String::from_utf8(out)?)
}

/// v as Go's json.Encoder with SetEscapeHTML(false) writes it, without the
/// newline (agent_base::gostd::json: U+2028 and U+2029 escaped, <, > and &
/// left as they are, floats as Go formats them). Every JSON line a display
/// reads (logs, transcript, export, fleet, focus) goes through here.
pub(crate) fn go_json<T: Serialize + ?Sized>(v: &T) -> anyhow::Result<String> {
    Ok(agent_base::gostd::json::to_string(v, false)?)
}

// Widths of an event line: the head ("15:04:05 prompt "), and how much text a
// cut line keeps.
const EVENT_HEAD_WIDTH: usize = "15:04:05 prompt ".len();
const EVENT_TEXT_WIDTH: usize = 120;
const TOOL_TEXT_WIDTH: usize = 80;

/// Renders an event as one line, or with full, as the whole text and tool
/// output, continuation lines indented under the text (Go: formatEvent).
pub fn format_event(e: &Event, full: bool) -> String {
    let ts = match e.time() {
        Some(t) => t.with_timezone(&Local).format("%H:%M:%S").to_string(),
        None => "--:--:--".to_string(),
    };
    let mut head = format!("{ts} {:<6} ", e.kind);
    if e.abandoned {
        // A branch the conversation left: a prompt sent again edited.
        head.push_str("(abandoned) ");
    }
    let text = |s: &str| -> String {
        if full {
            indent(s)
        } else {
            cut_line(s, EVENT_TEXT_WIDTH)
        }
    };
    if let Some(p) = &e.prompt {
        let mut s = text(&p.text);
        let summary = notification_summary(p);
        if !summary.is_empty() && !full {
            // A task notification's markup says nothing at a glance.
            s = cut_line(&summary, EVENT_TEXT_WIDTH);
        }
        if let Some((_, messages)) = p.text.split_once('\n')
            && p.origin == transcript::ORIGIN_DELIVERED
            && !full
        {
            // Under rmuxai's head line, the messages delivered.
            s = cut_line(messages, EVENT_TEXT_WIDTH);
        }
        if p.origin != transcript::ORIGIN_HUMAN && p.origin != transcript::ORIGIN_COMMAND {
            s = format!("({}) {s}", p.origin);
        }
        if !p.images.is_empty() {
            s.push_str(&format!(" [{}]", plural(p.images.len(), "image")));
        }
        return head + &s;
    }
    if let Some(t) = &e.think {
        if t.redacted {
            // Its text isn't kept: the line just says it thought.
            return head.trim_end_matches(' ').to_string();
        }
        return head + &text(&t.text);
    }
    if let Some(s) = &e.say {
        return head + &text(&s.text);
    }
    if let Some(t) = &e.tool {
        return head + &format_tool(t, full);
    }
    if let Some(s) = &e.system {
        return head + &format_system(s, &text);
    }
    if let Some(r) = &e.request {
        return head + &format!("{}, {}", r.model, plural(r.tail.len(), "new message"));
    }
    head
}

/// The <summary> of each task notification a prompt holds, joined, or ""
/// (Go: notificationSummary).
fn notification_summary(p: &PromptEvent) -> String {
    if p.origin != transcript::ORIGIN_TASK_NOTIFICATION {
        return String::new();
    }
    let summaries: Vec<String> = transcript::task_notifications(&p.text)
        .into_iter()
        .filter(|n| !n.summary.is_empty())
        .map(|n| n.summary)
        .collect();
    summaries.join("; ")
}

/// Renders a tool call and its result: what it called, on what, and how it
/// went (Go: formatTool).
fn format_tool(c: &ToolEvent, full: bool) -> String {
    let mut call = c.name.clone();
    let about = if c.target.is_empty() { &c.detail } else { &c.target };
    if !about.is_empty() {
        if full {
            call += &format!(": {}", indent(about));
        } else {
            call += &format!(": {}", elide(about, TOOL_TEXT_WIDTH));
        }
    }
    let m = tool_meta(c);
    if !m.is_empty() {
        call += &format!(" ({m})");
    }
    let (status, output) = match &c.result {
        Some(r) => (r.status.as_str(), r.output.trim_end_matches('\n')),
        None => (transcript::STATUS_PENDING, ""),
    };
    let lines = if output.trim().is_empty() {
        0
    } else {
        output.matches('\n').count() + 1
    };
    let result = match status {
        transcript::STATUS_PENDING => "no result yet",
        transcript::STATUS_BACKGROUND => "running in the background",
        s => s,
    };
    if full && lines > 0 {
        return format!("{call} → {result} ({})\n{}", plural(lines, "line"), indent_all(output));
    }
    if status == transcript::STATUS_PENDING || status == transcript::STATUS_BACKGROUND || lines == 0 {
        return format!("{call} → {result}");
    }
    if lines == 1 || status == transcript::STATUS_ERROR {
        // An error's first line usually says what failed.
        let mut s = format!("{call} → {result}: {}", cut_line(output, TOOL_TEXT_WIDTH));
        if lines > 1 {
            s += &format!(" ({})", plural(lines, "line"));
        }
        return s;
    }
    format!("{call} → {result} ({})", plural(lines, "line"))
}

/// Decodes data into the named fields of a Go struct, as encoding/json does:
/// keys match a field's name ignoring case, the last one wins, and None means
/// the data isn't one (it doesn't decode, or a field's value isn't of its
/// type). null decodes as no fields.
fn go_fields(data: Option<&str>, names: &[&str]) -> Option<Vec<Option<serde_json::Value>>> {
    let v: serde_json::Value = serde_json::from_str(data?).ok()?;
    let mut out = vec![None; names.len()];
    match v {
        serde_json::Value::Null => {}
        serde_json::Value::Object(m) => {
            for (k, val) in m {
                if let Some(i) = names.iter().position(|n| n.eq_ignore_ascii_case(&k)) {
                    out[i] = Some(val);
                }
            }
        }
        _ => return None,
    }
    Some(out)
}

/// A Go int field's value: absent or null is 0; anything but a whole number
/// is an error (None).
fn go_int(v: &Option<serde_json::Value>) -> Option<i64> {
    match v {
        None | Some(serde_json::Value::Null) => Some(0),
        Some(serde_json::Value::Number(n)) => n.as_i64(),
        _ => None,
    }
}

/// A Go float64 field's value.
fn go_float(v: &Option<serde_json::Value>) -> Option<f64> {
    match v {
        None | Some(serde_json::Value::Null) => Some(0.0),
        Some(serde_json::Value::Number(n)) => n.as_f64(),
        _ => None,
    }
}

/// A Go string field's value.
fn go_string(v: &Option<serde_json::Value>) -> Option<String> {
    match v {
        None | Some(serde_json::Value::Null) => Some(String::new()),
        Some(serde_json::Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

/// The numbers of an edit worth a glance, "+3 -1", or "" (Go: toolMeta).
fn tool_meta(c: &ToolEvent) -> String {
    let Some(meta) = &c.meta else { return String::new() };
    if c.action != "edit" || meta.as_str().is_empty() {
        return String::new();
    }
    let Some(f) = go_fields(Some(meta.as_str()), &["added", "removed"]) else {
        return String::new();
    };
    match (go_int(&f[0]), go_int(&f[1])) {
        (Some(a), Some(r)) => format!("+{a} -{r}"),
        _ => String::new(),
    }
}

/// Renders a harness record: its text, or what its subtype says (Go:
/// formatSystem).
fn format_system(s: &SystemEvent, text: &dyn Fn(&str) -> String) -> String {
    let data = s.data.as_ref().map(|d| d.as_str());
    match s.subtype.as_str() {
        "turn_duration" => {
            if let Some(f) = go_fields(data, &["durationMs"])
                && let Some(ms) = go_float(&f[0])
                && ms > 0.0
            {
                let d = (ms * 1e6) as i64;
                return format!("turn took {}", gotime::format_duration_nanos(round_nanos(d, 100_000_000)));
            }
        }
        "interrupt" | "api_error" => return text(&s.text),
        "model_fallback" => {
            if let Some(f) = go_fields(data, &["From", "To"])
                && let (Some(from), Some(to)) = (go_string(&f[0]), go_string(&f[1]))
                && !from.is_empty()
                && !to.is_empty()
            {
                return format!("model fallback: {from} → {to}");
            }
        }
        _ => {}
    }
    if s.text.is_empty() {
        return s.subtype.clone();
    }
    format!("{}: {}", s.subtype, text(&s.text))
}

/// Go's Duration.Round(m) for a duration d of nanoseconds, m > 0: halfway
/// values round away from zero.
fn round_nanos(d: i64, m: i64) -> i64 {
    let mut r = d % m;
    if d < 0 {
        r = -r;
        if r + r < m {
            return d + r;
        }
        return d.checked_sub(m - r).unwrap_or(i64::MIN);
    }
    if r + r < m {
        return d - r;
    }
    d.checked_add(m - r).unwrap_or(i64::MAX)
}

/// s on one line (its lines and runs of spaces joined by one space), cut to
/// width runes in the middle, so a command's or a path's head and its telling
/// tail both show: "go test ./… -run TestSpin" (Go: elide).
pub fn elide(s: &str, width: usize) -> String {
    let r: Vec<char> = s.split_whitespace().collect::<Vec<_>>().join(" ").chars().collect();
    if r.len() <= width {
        return r.into_iter().collect();
    }
    let tail = (width - 1) / 2;
    let head: String = r[..width - 1 - tail].iter().collect();
    let end: String = r[r.len() - tail..].iter().collect();
    format!("{}…{}", head.trim(), end.trim())
}

/// The first non-blank line of s, cut to width runes; a cut (or dropped
/// lines) is marked "…" (Go: cutLine).
pub fn cut_line(s: &str, width: usize) -> String {
    let s = s.trim();
    let (line, rest) = s.split_once('\n').unwrap_or((s, ""));
    let mut line = line.trim().to_string();
    let mut cut = !rest.trim().is_empty();
    let r: Vec<char> = line.chars().collect();
    if r.len() > width {
        line = r[..width - 1].iter().collect::<String>().trim().to_string();
        cut = true;
    }
    if cut {
        line.push('…');
    }
    line
}

/// Indents the second and later lines of s under an event's text (Go:
/// indent).
fn indent(s: &str) -> String {
    s.trim().replace('\n', &format!("\n{}", " ".repeat(EVENT_HEAD_WIDTH)))
}

/// Indents every line of s under an event's text (Go: indentAll).
fn indent_all(s: &str) -> String {
    " ".repeat(EVENT_HEAD_WIDTH) + &indent(s)
}

/// Whether the named agent has a terminal log (Go: logExists).
fn log_exists(svc: &AgentService, name: &str) -> bool {
    std::fs::metadata(svc.config().log_path(name)).is_ok()
}

/// The last n lines of the agent's terminal log, or a line saying it has
/// logged nothing yet (Go: terminalLogChunks).
fn terminal_log_chunks(svc: &AgentService, name: &str, n: i64) -> anyhow::Result<Vec<LogsChunk>> {
    let cfg = svc.config();
    let n_us = n.max(0) as usize;
    let mut res = tail_log_lines(&cfg.log_path(name), n_us);
    let empty = |res: &anyhow::Result<Vec<String>>| match res {
        Err(e) => goos::is_not_exist(e),
        Ok(lines) => lines.is_empty(),
    };
    if empty(&res)
        && let Ok(captured) = svc.capture(name, n.clamp(0, i32::MAX as i64) as i32, false)
    {
        let live = util::terminal_lines(&captured);
        if !live.is_empty() {
            res = Ok(live[live.len().saturating_sub(n_us)..].to_vec());
        }
    }
    if empty(&res) {
        if svc.agent(name).is_err() {
            return Err(no_log(svc, name));
        }
        return Ok(vec![text_chunk(format!(
            "Agent {name} has logged no output yet ({}).\n",
            abs_path(&cfg.log_path(name))
        ))]);
    }
    Ok(res?.into_iter().map(|line| text_chunk(line + "\n")).collect())
}

/// The error for a name with neither a log nor an agent: it suggests close
/// names among both (Go: noLog).
fn no_log(svc: &AgentService, name: &str) -> anyhow::Error {
    let cfg = svc.config();
    let mut names: Vec<String> = Vec::new();
    if let Ok(rd) = std::fs::read_dir(&cfg.log_dir) {
        let mut files: Vec<String> = rd
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        files.sort();
        for f in files {
            if let Some(n) = f.strip_suffix(".log") {
                names.push(n.to_string());
            }
        }
    }
    if let Ok(agents) = svc.list() {
        for a in agents {
            if !names.contains(&a.name) {
                names.push(a.name);
            }
        }
    }
    let msg = format!(
        "no log for {}: no agent by that name has run on host {}",
        strconv::quote(name),
        cfg.host
    );
    let similar = util::similar(name, &names);
    if !similar.is_empty() {
        return anyhow::anyhow!("{msg}; did you mean {}?", util::or_list(&similar, None));
    }
    anyhow::anyhow!("{msg} (logs are in {})", abs_path(&cfg.log_dir))
}

/// path made absolute, or as it is if that fails (Go: absPath).
pub(crate) fn abs_path(path: &str) -> String {
    filepath::abs(path).unwrap_or_else(|_| path.to_string())
}

/// How much of the end of a log file tail_log_lines reads first. Logs grow to
/// megabytes, mostly escape sequences; the window doubles until it holds
/// enough lines of text.
const LOG_TAIL_CHUNK: u64 = 256 << 10;

/// The last n lines of text in the terminal log at path (Go: tailLogLines).
pub fn tail_log_lines(path: &str, n: usize) -> anyhow::Result<Vec<String>> {
    use std::os::unix::fs::FileExt;
    let f = std::fs::File::open(path).map_err(|e| anyhow::Error::new(PathError::new("open", path, e)))?;
    let size = f
        .metadata()
        .map_err(|e| anyhow::Error::new(PathError::new("stat", path, e)))?
        .len();
    let mut chunk = LOG_TAIL_CHUNK;
    loop {
        let off = size.saturating_sub(chunk);
        let mut buf = vec![0u8; (size - off) as usize];
        let mut read = 0;
        while read < buf.len() {
            match f.read_at(&mut buf[read..], off + read as u64) {
                Ok(0) => break,
                Ok(k) => read += k,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => {
                    return Err(anyhow::Error::new(PathError::new("read", path, e)).context("reading log"));
                }
            }
        }
        buf.truncate(read);
        let mut lines = util::terminal_lines(&String::from_utf8_lossy(&buf));
        if off > 0 && !lines.is_empty() {
            lines.remove(0); // may start mid-line, or mid-sequence
        }
        if lines.len() >= n || off == 0 {
            let from = lines.len().saturating_sub(n);
            return Ok(lines.split_off(from));
        }
        chunk *= 2;
    }
}

/// Answers another host's agent logs name@host: what agent logs --scrub
/// prints here, cut to fit a bus message (Go: serveLogs, in remote_ops.go).
/// The bus's handler (remote_ops::bus_handler) calls it with a quiet Ctx of
/// its own. What leaves this host is redacted where it is read, by the
/// machine's rule for reading transcripts: a transcript as --scrub prints it
/// (secrets replaced in place, pasted blocks labelled as data), and the
/// terminal log's lines (plain text, escapes already interpreted) with their
/// secrets replaced the same way.
pub fn serve_logs(ctx: &Ctx, _c: &Context, req: LogsRequest) -> anyhow::Result<LogsResponse> {
    // An agent's name only: a peer reads no session or path here.
    let since = if req.since.is_empty() {
        None
    } else {
        Some(
            chrono::DateTime::parse_from_rfc3339(&req.since)
                .map_err(|e| anyhow::anyhow!("--since {}: not an RFC 3339 time: {e}", strconv::quote(&req.since)))?
                .with_timezone(&chrono::Utc),
        )
    };
    let opts = LogsOptions {
        lines: req.lines,
        full: req.full,
        json: req.json,
        terminal: req.terminal,
        talk: req.talk,
        grep: req.grep.clone(),
        start: req.start,
        since,
        scrub: !req.terminal,
        ..Default::default()
    };
    opts.check()?;
    let (mut chunks, why) = build_logs(ctx, &req.agent, &opts)?;
    if req.terminal {
        for c in &mut chunks {
            c.text = agent_dream::scrub::redact(&c.text);
        }
    }
    // Room for the hint, and the sentence a cut adds to it.
    let budget = MAX_LOGS_REPLY as i64 - json_size(&why) as i64 - 256;
    // A page from --start keeps its start, so the next page goes on from
    // where it stops; otherwise the newest are kept, as for the last --lines.
    let fit = if opts.start > 0 {
        fit_logs_head(&chunks, budget, !opts.json)
    } else {
        fit_logs_tail(&chunks, budget, !opts.json)
    };
    let mut hint = why;
    let (mut first, mut last) = (0, 0);
    if fit.left_out > 0
        && let Some((a, b)) = fit.numbers(&chunks)
    {
        (first, last) = (a as i64, b as i64);
        // The part's own hint counted the window before the cut: its
        // "--start N reads on" would skip what was cut.
        if let Some((kept, _)) = hint.rsplit_once("; --start ") {
            hint = kept.to_string();
        }
        hint += &format!("; cut to fit a bus message: this holds #{a}-#{b}");
        if opts.start > 0 {
            hint += &format!(", --start {} reads on", b + 1);
        }
    }
    Ok(LogsResponse {
        output: fit.output,
        hint,
        truncated: fit.left_out as i64,
        scrubbed: true,
        first,
        last,
    })
}

/// Prints an agent's live terminal screen and recent scrollback (`agent logs --screen`).
fn run_screen(
    ctx: &Ctx,
    target: &str,
    lines: i64,
    raw: bool,
    json: bool,
) -> anyhow::Result<()> {
    let (r, remote) = super::remote::parse_target(ctx, target)?;

    if json {
        let grid = if remote {
            let raw_grid = super::remote::call_remote(ctx, &r.host, |c| {
                c.capture_grid(&Context::background(), &r, lines)
            })?;
            let mut g: g3d_wire::CaptureGridReply = serde_json::from_str(raw_grid.get()).map_err(
                |e| anyhow::anyhow!("malformed grid capture from {}: {e}", strconv::quote(&r.host)),
            )?;
            agent_termd::clean_grid(&mut g);
            g
        } else {
            ctx.service()?.capture_grid(&r.name, lines as i32)?
        };
        let mut out = serde_json::to_string(&grid)?;
        out.push('\n');
        return ctx.write_out(&out);
    }

    let output = if remote {
        if raw {
            let raw_grid = super::remote::call_remote(ctx, &r.host, |c| {
                c.capture_grid(&Context::background(), &r, lines)
            })?;
            let g: g3d_wire::CaptureGridReply = serde_json::from_str(raw_grid.get()).map_err(
                |e| anyhow::anyhow!("malformed grid capture from {}: {e}", strconv::quote(&r.host)),
            )?;
            agent_termd::grid_styled(&g)
        } else {
            super::remote::call_remote(ctx, &r.host, |c| {
                c.capture(&Context::background(), &r, lines)
            })?
        }
    } else {
        ctx.service()?.capture(&r.name, lines as i32, raw)?
    };

    ctx.write_out(&output)
}

#[cfg(test)]
mod screen_test {
    use std::time::{Duration, Instant};

    use crate::cli::testenv::TestEnv;

    #[test]
    fn logs_screen_prints_plain_raw_and_json() {
        crate::require_termd!();
        let mut env = TestEnv::setup_cli();
        let t = env.termd_ops();
        t.send_keys(
            "rpc-cli-worker",
            r"printf 'plain-%d \033[2mdim-text\033[0m\n' $((40+2)); printf 'gap-a\033[12Ggap-b\n'",
        )
        .unwrap();
        t.send_special_key("rpc-cli-worker", "Enter").unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !t
            .capture("rpc-cli-worker", 0)
            .unwrap_or_default()
            .contains("gap-a      gap-b")
        {
            assert!(Instant::now() < deadline, "the output never showed");
            std::thread::sleep(Duration::from_millis(20));
        }

        let (out, res) = env.run(&["logs", "worker", "--screen", "--lines", "10"]);
        res.unwrap();
        assert!(
            out.lines().any(|l| l.trim_end() == "plain-42 dim-text"),
            "logs --screen: {out:?}"
        );
        assert!(!out.contains('\x1b'), "plain screen kept escapes: {out:?}");

        let (raw, res) = env.run(&["logs", "worker", "--screen", "--raw", "--lines", "10"]);
        res.unwrap();
        let line = raw
            .lines()
            .find(|l| l.starts_with("plain-42"))
            .unwrap_or_else(|| panic!("logs --screen --raw: {raw:?}"));
        let dim = line.find("dim-text").unwrap();
        let before = &line[..dim];
        assert!(
            before.contains("\x1b[") && before.contains('2'),
            "logs --screen --raw lost the dim SGR before dim-text: {line:?}"
        );
        assert!(
            raw.lines().any(|l| l == "gap-a      gap-b"),
            "logs --screen --raw drew the gap other than as spaces: {raw:?}"
        );

        let (json, res) = env.run(&["logs", "worker", "--screen", "--json", "--lines", "10"]);
        res.unwrap();
        let g: g3d_wire::CaptureGridReply = serde_json::from_str(json.trim())
            .unwrap_or_else(|e| panic!("logs --screen --json: {e}: {json:?}"));
        let dim = g
            .grid
            .iter()
            .flat_map(|r| r.runs.iter())
            .find(|r| r.text.starts_with("dim-text"))
            .unwrap_or_else(|| panic!("logs --screen --json has no dim-text run: {json:?}"));
        assert_eq!(dim.attrs, vec![g3d_wire::GridAttr::Faint], "{json:?}");

        let (_, res) = env.run(&["logs", "ghost", "--screen"]);
        assert!(res.is_err(), "screen of no agent");

        // Flag validation: --raw needs --screen, and --screen refuses transcript flags.
        let (_, res) = env.run(&["logs", "worker", "--raw"]);
        assert!(format!("{:#}", res.unwrap_err()).contains("--raw goes with --screen"));
        let (_, res) = env.run(&["logs", "worker", "--screen", "--talk"]);
        assert!(format!("{:#}", res.unwrap_err()).contains("doesn't go with --talk"));
        let (_, res) = env.run(&["logs", "worker", "--screen", "--raw", "--json"]);
        assert!(format!("{:#}", res.unwrap_err()).contains("--raw and --json don't go together"));
    }

    #[test]
    fn remote_capture_grid_wire_compat_with_recorded_old_reply() {
        let recorded_old_reply = r##"{"output":"","grid":{"rows":2,"cols":80,"grid":[{"runs":[{"text":"plain    gap"}]},{"runs":[{"text":"red","fg":1,"attrs":["bold"]},{"text":"\u001b[2J\u0007x"}]}],"cursor":{"row":1,"col":4,"visible":true}}}"##;
        let resp: agent_bus::CaptureResponse = serde_json::from_str(recorded_old_reply).unwrap();
        let grid_raw = resp.grid.expect("expected grid JSON");
        let mut g: g3d_wire::CaptureGridReply = serde_json::from_str(grid_raw.get()).unwrap();
        assert_eq!(
            agent_termd::grid_styled(&g),
            "plain    gap\n\x1b[0;1;31mred\x1b[0m[2Jx\n"
        );
        agent_termd::clean_grid(&mut g);
        assert_eq!(g.grid[1].runs[1].text, "[2Jx");
        assert_eq!(g.grid[1].runs[0].attrs, vec![g3d_wire::GridAttr::Bold]);
        assert!(g.cursor.is_some());
    }
}

#[cfg(test)]
#[path = "logs_test.rs"]
pub(crate) mod logs_test;
