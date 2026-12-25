//! Local CLI transcript streaming (`--from`, `--until`, `--follow`) and
//! background status reconciliation.

use std::collections::HashSet;
use std::io::{BufWriter, Write};
use std::os::unix::fs::MetadataExt;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use agent_base::gostd::filepath;
use agent_base::gostd::os::PathError;
use agent_bus::Context;
use agent_discovery::{self as discovery, Agent as DiscoveryAgent, Live, Session};
use agent_service::{
    STATE_KEY_EVENT, STATE_KEY_RESULT, STATE_KEY_SESSION_ID, STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT,
};
use agent_store::{Store, Time};
use agent_transcript::{self as transcript, Event, Finals, Parser, TurnRef};
use jiff::Timestamp;

use super::super::logs::typed_json_line;
use super::super::root::{Ctx, CtxShare};
use super::resolve::{
    TranscriptTarget, check_line_start, check_parseable, read_at_full, resolve_sessions, same_path,
    session_at, transcript_gone, utc_or_none,
};
use super::shape::Shape;
use super::{Intervals, ReaderGone};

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
            session.title = super::super::logs::redact_line(&session.title);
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
            self.tail
                .extend_from_slice(&self.buf[n.saturating_sub(TRANSCRIPT_TAIL)..n]);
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
                return Err(
                    anyhow::Error::new(PathError::new("read", &self.target.path, e))
                        .context(format!("reading the transcript {}", self.target.path)),
                );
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
        let Some(e) = self.opts.shape.apply(e) else {
            return Ok(());
        };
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
        if (self.opts.from >= 0 && e.at <= self.opts.from)
            || (self.opts.until >= 0 && e.at >= self.opts.until)
        {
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
        let Some(turn) = self.turn.clone() else {
            return Ok(());
        };
        let Ok(store) = self.ctx.store() else {
            return Ok(());
        };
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
        let Some(result) = result else {
            return Ok(());
        };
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
        let (mut wait, mut full_due, mut report_due) =
            (iv.status, now + iv.status, now + iv.session);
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
        self.session.mtime = info
            .modified()
            .ok()
            .and_then(|t| Timestamp::try_from(t).ok());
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
        let req = StatusCheckRequest {
            full,
            wait,
            path: self.target.path.clone(),
            above: self.target.above.clone(),
            owner: self.owner.clone(),
            history: self.own_history(),
        };
        std::thread::spawn(move || {
            let ctx = share.quiet_ctx();
            let _ = tx.send(req.run(&ctx));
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

/// Parameters owned by one background status reconciliation task.
struct StatusCheckRequest {
    full: bool,
    wait: Duration,
    path: String,
    above: Vec<String>,
    owner: String,
    history: Vec<String>,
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

impl StatusCheckRequest {
    /// The body of start_check's thread.
    fn run(self, ctx: &Ctx) -> StatusCheck {
        let mut check = StatusCheck {
            full: self.full,
            wait: self.wait,
            ok: false,
            status: String::new(),
            status_at: None,
            reported: None,
        };
        let mut agents = Vec::new();
        if !self.owner.is_empty() {
            let Ok(store) = ctx.store() else {
                return check;
            };
            let Some(a) = own_agent(store, ctx, &self.owner, self.history) else {
                return check;
            };
            check.reported = a.status_at;
            agents.push(a);
        }
        let probed: Vec<Session> = std::iter::once(self.path.clone())
            .chain(self.above)
            .filter_map(|p| discovery::probe(&p))
            .collect();
        let sessions = if self.full {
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
        if let Some(i) = session_at(&sessions, &self.path) {
            check.ok = true;
            check.status = sessions[i].status.clone();
            check.status_at = sessions[i].status_at;
        }
        check
    }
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
