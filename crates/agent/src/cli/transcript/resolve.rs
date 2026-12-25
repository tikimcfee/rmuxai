//! Local CLI transcript target resolution, discovery helpers, file checks, and
//! interrupt signal handling.

use std::collections::{HashMap, HashSet};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_base::gostd::os::PathError;
use agent_base::gostd::{filepath, strconv};
use agent_bus::Context;
use agent_discovery::{self as discovery, Index, Live, Report, Session};
use agent_store::Time;
use agent_transcript::{self as transcript, Reader};
use jiff::Timestamp;

use super::super::logs::abs_path;
use super::super::root::Ctx;
use super::super::sessions::{claude_sessions, workgroup_agents};
use super::{Intervals, ReaderGone};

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
                if [
                    discovery::HARNESS_CLAUDE,
                    discovery::HARNESS_AGY,
                    discovery::HARNESS_KIMI,
                ]
                .contains(&h) =>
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
    let missing =
        matches!(std::fs::metadata(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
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
    let (r, remote) = super::super::remote::parse_target(ctx, arg)?;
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
            let ids: Vec<&str> = matches[..n.min(5)]
                .iter()
                .map(|s| s.session_id.as_str())
                .collect();
            let more = if n > 5 {
                format!(" and {} more", n - 5)
            } else {
                String::new()
            };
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
pub(super) fn await_transcript(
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
        let Some(c) = sessions.iter().find(|c| {
            c.harness == s.harness && c.session_id == parent.session_id && !c.path.is_empty()
        }) else {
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
    let mtime = info
        .modified()
        .ok()
        .and_then(|t| Timestamp::try_from(t).ok());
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
pub(crate) fn read_at_full(
    f: &std::fs::File,
    buf: &mut [u8],
    off: u64,
) -> (usize, Option<std::io::Error>) {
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
pub(super) fn transcript_gone(path: &str, err: std::io::Error) -> anyhow::Error {
    if err.kind() == std::io::ErrorKind::NotFound {
        return anyhow::anyhow!(
            "the transcript {path} is gone (agent sessions lists the sessions there are)"
        );
    }
    anyhow::Error::new(PathError::new("open", path, err))
        .context(format!("can't read the transcript {path}"))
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
pub(super) fn resolve_sessions(ctx: &Ctx, sessions: Vec<Session>) -> anyhow::Result<Vec<Session>> {
    let agents = workgroup_agents(ctx)?;
    let live = if sessions
        .iter()
        .any(|s| s.harness == discovery::HARNESS_CLAUDE)
    {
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
            live.claude = Some(
                statuses
                    .into_iter()
                    .map(|(id, st)| (id, st.to_string()))
                    .collect(),
            );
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
pub(super) fn check_line_start(f: &std::fs::File, from: i64, end: i64) -> anyhow::Result<()> {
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
            return Err(
                anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::UnexpectedEof))
                    .context("reading the transcript"),
            );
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
        let mut old = [
            (libc::SIGINT, unsafe {
                std::mem::zeroed::<libc::sigaction>()
            }),
            (libc::SIGTERM, unsafe {
                std::mem::zeroed::<libc::sigaction>()
            }),
        ];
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
