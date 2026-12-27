//! The query log (docs/INDEX-V2.md, "Usage"): one JSON line per search,
//! brief, show, tree and related call, appended to a file in the user's data
//! directory (`[log]` in the configuration), so `agent index usage` can say
//! who asks what, how often and how fast. Writing it never fails or slows a
//! command: one append, and any error is dropped.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

/// One logged call.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct Entry {
    /// When it ran (UTC, RFC 3339).
    pub time: String,
    /// The agent that asked (`AGENT_NAME`), else null.
    pub agent: Option<String>,
    /// search, brief, show, tree, related.
    pub command: String,
    /// The query, or the id or path asked about.
    pub query: String,
    /// The flags given, by name (defaults left out).
    pub flags: BTreeMap<String, serde_json::Value>,
    /// The first five results' paths.
    pub top: Vec<String>,
    /// Milliseconds the command took, start to answer.
    pub ms: f64,
    /// The configuration's fingerprint.
    pub fingerprint: String,
    /// sqlite or pg.
    pub store: String,
    /// What failed, when the command did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Where a search's query vector was made, when the embedder has a
    /// server: "gpu" (the server) or "cpu" (it didn't answer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embed_on: Option<String>,
    /// The host that asked: this one, or another over the bus (the `index`
    /// op), verified by the bus (historical entries from earlier releases can
    /// still carry `(host not verified)`); `agent` is as the asker claims it.
    /// Absent from entries written before hosts were logged.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub host: String,
    /// Why a search found nothing useful (`crate::remote::miss`): `no hits`,
    /// or a weak top score. Absent when it found something, or failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub miss: Option<String>,
    /// A grouped answer's first hit per side corpus (work, session,
    /// memory, pasted): what `top` (the flat list) can't show.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub corpus_top: BTreeMap<String, String>,
    /// The session that asked, when a hook asked for it (`agent hook`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session: String,
    /// The subagent that ran the search, when one did (its type, else id).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subagent: String,
    /// A probe's two sides (command `probe`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe: Option<Probe>,
}

/// A probe (`crate::probe`): an agent's own text search beside the index's
/// answer for the same words. `query` holds the words asked.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct Probe {
    /// rg, grep, git-grep, fd, find or Grep.
    pub tool: String,
    /// The pattern as the agent gave it.
    pub pattern: String,
    /// Where it ran.
    pub cwd: String,
    /// What its output said: files, empty, or unreadable (changed by a
    /// pipe, redirection or option, or text that names no file).
    #[serde(default)]
    pub seen: String,
    /// How many files its output named (up to the probe's cap).
    pub found: usize,
    /// The first of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub found_sample: Vec<String>,
    /// The answer's files that the search named too.
    pub overlap: usize,
    /// The answer's first files that the search didn't name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub index_only: Vec<String>,
    /// The index answered (the comparison means something).
    #[serde(default)]
    pub answered: bool,
    /// The agent was shown a hint.
    #[serde(default)]
    pub hinted: bool,
    /// Why no hint was shown, when none was (`docs/INDEX-V2.md`, "Probes").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub quiet: String,
}

impl Entry {
    /// An entry for a command now, from the environment's agent name.
    pub fn new(command: &str, query: &str) -> Entry {
        Entry {
            time: jiff::Timestamp::now()
                .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
                .to_string(),
            agent: std::env::var("AGENT_NAME").ok().filter(|a| !a.is_empty()),
            command: command.to_string(),
            query: query.to_string(),
            ..Default::default()
        }
    }

    /// Records a flag when it isn't its default.
    pub fn flag(&mut self, name: &str, value: impl Into<serde_json::Value>, default: bool) {
        if !default {
            self.flags.insert(name.to_string(), value.into());
        }
    }
}

/// Appends one entry as a line. Errors are dropped: the log must never cost
/// the command its answer.
pub fn append(path: &Path, e: &Entry) {
    let _ = try_append(path, e);
}

fn try_append(path: &Path, e: &Entry) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut line = serde_json::to_vec(e).map_err(std::io::Error::other)?;
    line.push(b'\n');
    // One write with O_APPEND: lines from processes logging at once don't
    // interleave.
    let mut o = std::fs::OpenOptions::new();
    o.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path)?.write_all(&line)
}

/// Counts by agent and command, by day, over the log.
#[derive(Debug, Clone, Serialize, Default)]
pub struct Usage {
    pub entries: usize,
    /// Lines that weren't an entry (skipped).
    pub unreadable: usize,
    pub first: String,
    pub last: String,
    /// (agent, command) → calls; "(none)" for a person or a script.
    pub by_agent: BTreeMap<String, BTreeMap<String, usize>>,
    /// Day (UTC) → command → calls.
    pub by_day: BTreeMap<String, BTreeMap<String, usize>>,
    /// Command → (median, p90) milliseconds.
    pub latency: BTreeMap<String, (f64, f64)>,
    pub errors: usize,
    /// Calls by the eval (agent `eval`), left out unless asked for.
    pub eval_left_out: usize,
    /// The probes' tally (agents' own text searches beside the index).
    pub probes: ProbeStats,
}

/// How agents' own text searches compared with the index's answers.
#[derive(Debug, Clone, Serialize, Default, PartialEq)]
pub struct ProbeStats {
    /// Probes logged.
    pub probes: usize,
    /// Probes the index answered.
    pub answered: usize,
    /// Of those, whose search named at least one file.
    pub found: usize,
    /// Of those, the index's answer held at least one of its files.
    pub agreed: usize,
    /// Of those, the index's answer held none of them (`agent index gaps`).
    pub gaps: usize,
    /// The index ranked files the search didn't name.
    pub index_added: usize,
    /// Hints shown.
    pub hinted: usize,
    /// Quiet probes by why.
    pub quiet: BTreeMap<String, usize>,
    /// Probes by tool.
    pub by_tool: BTreeMap<String, usize>,
}

/// The agent name an eval's searches go by: its calls aren't anyone's use.
pub const EVAL_AGENT: &str = "eval";

/// The searches that found nothing useful (an entry with `miss`), oldest
/// first: at or after `since` (a time as the log writes it, UTC RFC 3339,
/// compared as text, so a prefix such as a date works) when given, from `host`
/// (ignoring case) when given, the eval's only with `with_eval`. A missing
/// file has none; unreadable lines are skipped.
pub fn misses(
    path: &Path,
    since: Option<&str>,
    host: Option<&str>,
    with_eval: bool,
) -> std::io::Result<Vec<Entry>> {
    let f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for line in BufReader::new(f).lines() {
        let line = line?;
        let Ok(e) = serde_json::from_str::<Entry>(&line) else {
            continue;
        };
        // A probe's weak answer is no one's question: misses are what
        // people and agents asked the index.
        if e.miss.is_none()
            || e.probe.is_some()
            || since.is_some_and(|s| e.time.as_str() < s)
            || host.is_some_and(|h| !e.host.eq_ignore_ascii_case(h))
            || (!with_eval && e.agent.as_deref() == Some(EVAL_AGENT))
        {
            continue;
        }
        out.push(e);
    }
    Ok(out)
}

fn tally(t: &mut ProbeStats, p: &Probe) {
    t.probes += 1;
    *t.by_tool.entry(p.tool.clone()).or_default() += 1;
    if p.hinted {
        t.hinted += 1;
    } else if !p.quiet.is_empty() {
        *t.quiet.entry(p.quiet.clone()).or_default() += 1;
    }
    if !p.answered {
        return;
    }
    t.answered += 1;
    if p.found > 0 {
        t.found += 1;
        if p.overlap > 0 {
            t.agreed += 1;
        } else {
            t.gaps += 1;
        }
    }
    if !p.index_only.is_empty() {
        t.index_added += 1;
    }
}

/// The probes whose search named files and whose index answer held none of
/// them: what text search found and the index missed, oldest first, at or
/// after `since` when given. Only probes the index answered count.
pub fn gaps(path: &Path, since: Option<&str>) -> std::io::Result<Vec<Entry>> {
    let f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for line in BufReader::new(f).lines() {
        let line = line?;
        let Ok(e) = serde_json::from_str::<Entry>(&line) else {
            continue;
        };
        if since.is_some_and(|s| e.time.as_str() < s) {
            continue;
        }
        if e.probe
            .as_ref()
            .is_some_and(|p| p.answered && p.found > 0 && p.overlap == 0)
        {
            out.push(e);
        }
    }
    Ok(out)
}

/// The hints this session was shown, from the log's tail (the last
/// `window` bytes; the log is the record, no state of its own): how many,
/// and whether one was for these words.
pub fn session_hints(path: &Path, session: &str, query: &str, window: u64) -> (usize, bool) {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = std::fs::File::open(path) else {
        return (0, false);
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(window);
    if f.seek(SeekFrom::Start(start)).is_err() {
        return (0, false);
    }
    // To the end as it is now (lines appended since the length was read
    // count too).
    let mut bytes = Vec::new();
    if f.read_to_end(&mut bytes).is_err() {
        return (0, false);
    }
    // The window can start inside a line or a character: that line won't
    // parse and is skipped.
    let buf = String::from_utf8_lossy(&bytes);
    let (mut n, mut same) = (0, false);
    for e in buf
        .lines()
        .filter(|l| l.contains(session))
        .filter_map(|l| serde_json::from_str::<Entry>(l).ok())
        .filter(|e| e.session == session && e.probe.as_ref().is_some_and(|p| p.hinted))
    {
        n += 1;
        same |= e.query == query;
    }
    (n, same)
}

/// Reads the log (entries at or after `since`, as for [`misses`], when
/// given; the eval's calls only with `with_eval`). A missing
/// file is an empty log.
pub fn usage(path: &Path, since: Option<&str>, with_eval: bool) -> std::io::Result<Usage> {
    let mut u = Usage::default();
    let f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(u),
        Err(e) => return Err(e),
    };
    let mut ms: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for line in BufReader::new(f).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(e) = serde_json::from_str::<Entry>(&line) else {
            u.unreadable += 1;
            continue;
        };
        if since.is_some_and(|s| e.time.as_str() < s) {
            continue;
        }
        if !with_eval && e.agent.as_deref() == Some(EVAL_AGENT) {
            u.eval_left_out += 1;
            continue;
        }
        u.entries += 1;
        if u.first.is_empty() {
            u.first = e.time.clone();
        }
        u.last = e.time.clone();
        let agent = e.agent.clone().unwrap_or_else(|| "(none)".into());
        *u.by_agent
            .entry(agent)
            .or_default()
            .entry(e.command.clone())
            .or_default() += 1;
        let day = e.time.get(..10).unwrap_or("").to_string();
        *u.by_day
            .entry(day)
            .or_default()
            .entry(e.command.clone())
            .or_default() += 1;
        if let Some(p) = &e.probe {
            tally(&mut u.probes, p);
        }
        if e.error.is_some() {
            u.errors += 1;
        } else if e.probe.as_ref().is_none_or(|p| p.answered) {
            // An unanswered probe's time is no search's.
            ms.entry(e.command).or_default().push(e.ms);
        }
    }
    for (cmd, mut v) in ms {
        v.sort_by(|a, b| a.total_cmp(b));
        // Nearest rank: the smallest value with at least q of them at or below.
        let at = |q: f64| v[((v.len() as f64 * q).ceil() as usize).clamp(1, v.len()) - 1];
        u.latency.insert(cmd, (at(0.5), at(0.9)));
    }
    Ok(u)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_and_count() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub/q.jsonl");
        for (agent, cmd, ms, err) in [
            (Some("a1"), "search", 10.0, None),
            (Some("a1"), "search", 30.0, None),
            (None, "show", 5.0, None),
            (Some("a2"), "search", 20.0, Some("boom".to_string())),
            (Some(EVAL_AGENT), "search", 99.0, None),
        ] {
            let mut e = Entry::new(cmd, "numbat counter");
            e.agent = agent.map(str::to_string);
            e.ms = ms;
            e.error = err;
            e.flag("limit", 5, false);
            e.flag("json", false, true);
            append(&path, &e);
        }
        // A torn or foreign line is skipped, not an error.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"not json\n")
            .unwrap();
        let u = usage(&path, None, false).unwrap();
        assert_eq!((u.entries, u.unreadable, u.errors), (4, 1, 1));
        // The eval's calls are left out, unless asked for.
        assert_eq!(u.eval_left_out, 1);
        assert_eq!(usage(&path, None, true).unwrap().entries, 5);
        assert_eq!(u.by_agent["a1"]["search"], 2);
        assert_eq!(u.by_agent["(none)"]["show"], 1);
        assert_eq!(u.latency["search"], (10.0, 30.0));
        let first: Entry = serde_json::from_str(
            std::fs::read_to_string(&path)
                .unwrap()
                .lines()
                .next()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(first.flags.len(), 1, "a default flag isn't recorded");
        assert!(usage(&path, Some("2999"), false).unwrap().entries == 0);
        // Never fails: a path under a file can't be written, and nothing is said.
        append(&path.join("under-a-file"), &first);
        assert!(
            usage(&dir.path().join("none.jsonl"), None, false)
                .unwrap()
                .entries
                == 0
        );
    }
}

#[cfg(test)]
mod probe_log_tests {
    use super::*;

    fn probe(
        session: &str,
        query: &str,
        found: usize,
        overlap: usize,
        hinted: bool,
        quiet: &str,
    ) -> Entry {
        let mut e = Entry::new("probe", query);
        // Not the environment's name: the test's line lengths are its own.
        e.agent = Some("a".into());
        e.session = session.into();
        e.probe = Some(Probe {
            tool: "rg".into(),
            pattern: query.into(),
            found,
            overlap,
            index_only: if hinted { vec!["/x".into()] } else { vec![] },
            answered: quiet != "index server down",
            hinted,
            quiet: quiet.into(),
            ..Default::default()
        });
        e
    }

    #[test]
    fn probes_tally_gaps_and_dedupe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q.jsonl");
        append(&path, &probe("s1", "held", 3, 1, true, ""));
        append(&path, &probe("s1", "wall", 2, 0, false, "weak"));
        append(&path, &probe("s2", "zzz", 0, 0, false, "adds nothing"));
        // The index didn't answer: no gap, whatever the search found.
        append(
            &path,
            &probe("s2", "down", 4, 0, false, "index server down"),
        );
        append(&path, &Entry::new("search", "held"));
        let u = usage(&path, None, false).unwrap();
        let p = &u.probes;
        assert_eq!(
            (
                p.probes,
                p.answered,
                p.found,
                p.agreed,
                p.gaps,
                p.hinted,
                p.index_added
            ),
            (4, 3, 2, 1, 1, 1, 1)
        );
        assert_eq!(p.quiet["weak"], 1);
        assert_eq!(p.quiet["index server down"], 1);
        assert_eq!(
            u.by_agent
                .values()
                .map(|m| m.get("probe").copied().unwrap_or(0))
                .sum::<usize>(),
            4
        );
        // A probe's weak answer isn't a miss.
        let mut weak = probe("s4", "w", 1, 0, false, "weak");
        weak.miss = Some("weak: the reranker's best score is 0.1".into());
        append(&path, &weak);
        assert!(misses(&path, None, None, false).unwrap().is_empty());
        let g = gaps(&path, None).unwrap();
        assert_eq!(g.len(), 2, "wall, and the weak probe appended above");
        assert_eq!(g[0].query, "wall");
        assert_eq!(session_hints(&path, "s1", "held", 1 << 20), (1, true));
        assert_eq!(
            session_hints(&path, "s1", "wall", 1 << 20),
            (1, false),
            "not hinted, so not deduped"
        );
        assert_eq!(
            session_hints(&path, "s2", "held", 1 << 20),
            (0, false),
            "another session"
        );
        // A window that cuts the first line still finds later ones.
        append(&path, &probe("s3", "late", 1, 1, true, ""));
        let last = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .last()
            .unwrap()
            .len() as u64;
        assert_eq!(session_hints(&path, "s3", "late", last + 20), (1, true));
        assert_eq!(
            session_hints(&path, "s1", "held", last + 20),
            (0, false),
            "cut out of the window"
        );
        assert_eq!(
            session_hints(&dir.path().join("none"), "s1", "held", 1 << 20),
            (0, false)
        );
    }
}
