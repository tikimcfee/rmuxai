//! Canonical departed-agent and transcript metadata helpers shared by the
//! unified fleet/manage host-read builder and `agent sessions` discovery.
//!
//! One departed semantics:
//! - Latest ended run per departed name (excluding currently live names),
//!   selected by `(ended_at, created_at, id)`.
//! - Ordered `(ended_at DESC, created_at DESC, id DESC, name ASC)`.
//! - Normalized to `ended (closed)` unless an explicit `end_reason` was
//!   recorded alongside `status == "ended"`.
//! - Capped at `limit` (`> 0`), reporting how many departed names were omitted.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};

use agent_base::config::DEFAULT_TERMD_NAMESPACE;
use agent_base::gostd::filepath;
use agent_base::types::{END_CLOSED, Status};
use agent_store::{Run, SQLiteStorage};
use agent_transcript::session_id_from_path;
use agent_wire::Time;
use jiff::Timestamp;

/// One normalized ended run (departed agent or historical run for session
/// discovery).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DepartedAgent {
    pub name: String,
    pub run: i64,
    pub parent: String,
    pub backend: String,
    pub model: String,
    pub session: String,
    pub namespace: String,
    pub store: String,
    pub cwd: String,
    pub created_at: Time,
    pub ended_at: Time,
    pub status: String,
    pub end_reason: String,
    pub detail: String,
    pub event: String,
    pub tool: String,
    pub status_at: Time,
    pub session_id: String,
    pub transcript: String,
    pub harness: String,
    pub transcript_size: i64,
    pub transcript_mtime: Time,
    pub attached: Option<bool>,
    pub resumable: bool,
}

/// Bounded result of [`departed_agents`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DepartedAgents {
    pub agents: Vec<DepartedAgent>,
    pub omitted: usize,
}

/// Names the harness/dialect of a transcript path (or backend fallback).
pub fn transcript_harness(backend: &str, transcript: &str) -> &'static str {
    if transcript.is_empty() {
        ""
    } else if backend == "claude" || transcript.contains("/.claude/projects/") {
        "claude"
    } else if backend == "agy" || transcript.contains("/antigravity-cli/brain/") {
        "agy"
    } else if backend == "kimi" || transcript.contains("/.kimi/sessions/") {
        "kimi"
    } else {
        ""
    }
}

/// Returns a transcript file's `(size, mtime_utc)`, or `(0, Time::zero())` when
/// missing or empty.
pub fn stat_transcript(path: &str) -> (i64, Time) {
    if path.is_empty() {
        return (0, Time::zero());
    }
    if let Ok(info) = fs::metadata(path)
        && let Ok(modified) = info.modified()
        && let Ok(ts) = Timestamp::try_from(modified)
    {
        return (info.len() as i64, Time::from_utc(ts));
    }
    (0, Time::zero())
}

/// Reads departed (cleaned up) agents from `db`'s `runs` table using the
/// canonical departed semantics:
/// - excludes any name present in `live_names`
/// - keeps the latest ended run per name by `(ended_at, created_at, id)`
/// - sorts by `(ended_at DESC, created_at DESC, id DESC, name ASC)`
/// - normalizes status to `ended (closed)` unless an explicit `end_reason` was
///   already recorded with `status == "ended"`
/// - when `limit > 0`, caps to `limit` newest names and reports `omitted`.
pub fn departed_agents(
    db: &SQLiteStorage,
    store_dir: &str,
    namespace: &str,
    session_dirs: &[agent_discovery::Dir],
    live_names: &HashSet<&str>,
    limit: usize,
) -> anyhow::Result<DepartedAgents> {
    let ended = db.read_ended_runs()?;
    let ns = if namespace.is_empty() {
        DEFAULT_TERMD_NAMESPACE
    } else {
        namespace
    };
    let mut latest: BTreeMap<String, Run> = BTreeMap::new();
    for run in ended {
        if live_names.contains(run.name.as_str()) {
            continue;
        }
        let replace = match latest.get(&run.name) {
            None => true,
            Some(cur) => {
                (run.ended_at, run.created_at, run.id) > (cur.ended_at, cur.created_at, cur.id)
            }
        };
        if replace {
            latest.insert(run.name.clone(), run);
        }
    }
    let mut chosen: Vec<Run> = latest.into_values().collect();
    chosen.sort_by(|a, b| {
        b.ended_at
            .cmp(&a.ended_at)
            .then_with(|| b.created_at.cmp(&a.created_at))
            .then_with(|| b.id.cmp(&a.id))
            .then_with(|| a.name.cmp(&b.name))
    });
    let omitted = if limit > 0 && chosen.len() > limit {
        let om = chosen.len() - limit;
        chosen.truncate(limit);
        om
    } else {
        0
    };
    let agents = chosen
        .iter()
        .map(|run| departed_from_run(ns, session_dirs, store_dir, run))
        .collect();
    Ok(DepartedAgents { agents, omitted })
}

/// Reads every ended run in `db` (uncapped, including earlier runs of reused
/// agent names) for transcript ownership attribution in `agent sessions` and
/// `agent transcript`.
pub fn ended_runs_for_discovery(
    db: &SQLiteStorage,
    store_dir: &str,
    namespace: &str,
    session_dirs: &[agent_discovery::Dir],
) -> anyhow::Result<Vec<DepartedAgent>> {
    let ended = db.read_ended_runs()?;
    let ns = if namespace.is_empty() {
        DEFAULT_TERMD_NAMESPACE
    } else {
        namespace
    };
    let mut out: Vec<DepartedAgent> = ended
        .iter()
        .map(|run| departed_from_run(ns, session_dirs, store_dir, run))
        .collect();
    out.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.run.cmp(&b.run))
    });
    Ok(out)
}

fn departed_from_run(
    namespace: &str,
    session_dirs: &[agent_discovery::Dir],
    store_dir: &str,
    run: &Run,
) -> DepartedAgent {
    let mut transcript = run.transcript.clone();
    if transcript.is_empty() && run.id == 0 {
        // Spawned before runs: the transcripts list beside its log has the newest one.
        let list_path = filepath::join(&[store_dir, "logs", &format!("{}.transcripts", run.name)]);
        transcript = last_transcript(&list_path);
    }

    let mut status = run.status.clone();
    let mut end_reason = run.end_reason.clone();
    let attached = if !run.ended_at.is_zero() {
        // Cleanup closed its pane, whatever its last report said, unless
        // that report already said how its session ended.
        if status != Status::Ended.as_str() || end_reason.is_empty() {
            status = Status::Ended.as_str().to_string();
            end_reason = END_CLOSED.as_str().to_string();
        }
        Some(false)
    } else {
        None
    };

    let session_id = session_id_from_path(&transcript);
    let harness = transcript_harness(&run.backend, &transcript).to_string();
    let model_harness = if !harness.is_empty() {
        harness.as_str()
    } else {
        run.backend.as_str()
    };
    let model =
        agent_discovery::agent_model("", model_harness, &session_id, &transcript, session_dirs);
    let (transcript_size, transcript_mtime) = stat_transcript(&transcript);

    DepartedAgent {
        name: run.name.clone(),
        run: run.id,
        parent: run.parent.clone(),
        backend: run.backend.clone(),
        model,
        session: run.session.clone(),
        namespace: namespace.to_string(),
        store: store_dir.to_string(),
        cwd: run.cwd.clone(),
        created_at: Time::from_utc(run.created_at.timestamp()),
        ended_at: Time::from_utc(run.ended_at.timestamp()),
        status,
        end_reason,
        detail: String::new(),
        event: String::new(),
        tool: String::new(),
        status_at: Time::zero(),
        session_id,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        attached,
        resumable: false,
    }
}

/// Returns the newest path in a transcripts list (`"<backend>\t<path>"` lines),
/// or `""`.
fn last_transcript(list_path: &str) -> String {
    let Ok(file) = File::open(list_path) else {
        return String::new();
    };
    let mut last = String::new();
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        if let Some((_, p)) = line.split_once('\t')
            && !p.is_empty()
        {
            last = p.to_string();
        }
    }
    last
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use agent_store::SQLiteStorage;

    use super::*;

    fn insert_ended_run(
        db_path: &std::path::Path,
        name: &str,
        status: &str,
        end_reason: &str,
        created_at: &str,
        ended_at: &str,
    ) {
        let conn = rusqlite::Connection::open(db_path).unwrap();
        conn.execute(
            "INSERT INTO runs (name, parent, backend, session, cwd, created_at, ended_at, status, transcript, end_reason)
             VALUES (?1, '', 'claude', ?2, '', ?3, ?4, ?5, '', ?6)",
            rusqlite::params![name, format!("agent-{name}"), created_at, ended_at, status, end_reason],
        )
        .unwrap();
    }

    #[test]
    fn departed_semantics_dedup_exclude_live_sort_normalize_and_cap() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let db = SQLiteStorage::open(&db_path).unwrap();

        let t1 = "2026-12-08T10:00:00Z";
        let t2 = "2026-12-08T11:00:00Z";
        let t3 = "2026-12-08T12:00:00Z";
        let t4 = "2026-12-08T13:00:00Z";

        // "alpha" ended twice: first with idle (normalized to closed), second with explicit "quit".
        insert_ended_run(&db_path, "alpha", "idle", "", t1, t2);
        insert_ended_run(&db_path, "alpha", "ended", "quit", t2, t4);

        // "beta" ended while processing -> normalized to ended (closed).
        insert_ended_run(&db_path, "beta", "processing", "", t1, t3);

        // "gamma" ended with empty end_reason -> normalized to ended (closed), tied ended_at with beta.
        insert_ended_run(&db_path, "gamma", "ended", "", t2, t3);

        // "reborn" ended earlier, then became live again -> excluded from departed_agents.
        insert_ended_run(&db_path, "reborn", "idle", "", t1, t4);

        let live: HashSet<&str> = ["reborn"].into_iter().collect();
        let got =
            departed_agents(&db, dir.path().to_str().unwrap(), "agents", &[], &live, 0).unwrap();

        // Order: ended_at DESC (alpha@t4), then gamma@t3 (created t2 > beta created t1), then beta@t3.
        let names: Vec<&str> = got.agents.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "gamma", "beta"]);
        assert_eq!(got.omitted, 0);

        // Explicit end_reason preserved; non-ended or empty end_reason normalized to ended (closed).
        assert_eq!(
            (
                got.agents[0].status.as_str(),
                got.agents[0].end_reason.as_str()
            ),
            ("ended", "quit")
        );
        assert_eq!(
            (
                got.agents[1].status.as_str(),
                got.agents[1].end_reason.as_str()
            ),
            ("ended", "closed")
        );
        assert_eq!(
            (
                got.agents[2].status.as_str(),
                got.agents[2].end_reason.as_str()
            ),
            ("ended", "closed")
        );
        assert!(
            got.agents
                .iter()
                .all(|a| a.attached == Some(false) && !a.resumable)
        );

        // Cap keeps newest 2 and reports omitted = 1.
        let capped =
            departed_agents(&db, dir.path().to_str().unwrap(), "agents", &[], &live, 2).unwrap();
        let cap_names: Vec<&str> = capped.agents.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(cap_names, vec!["alpha", "gamma"]);
        assert_eq!(capped.omitted, 1);

        // ended_runs_for_discovery keeps every ended run uncapped (including earlier runs & reborn).
        let all_runs =
            ended_runs_for_discovery(&db, dir.path().to_str().unwrap(), "agents", &[]).unwrap();
        assert_eq!(all_runs.len(), 5);
        assert_eq!(all_runs.iter().filter(|a| a.name == "alpha").count(), 2);
        assert!(all_runs.iter().any(|a| a.name == "reborn"));
    }
}
