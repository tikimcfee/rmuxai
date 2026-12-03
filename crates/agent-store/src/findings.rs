//! Findings (docs/DREAMING.md, "Findings"): what a dream, an agent or a
//! person found wrong with the system as it is now (a doc that says what is
//! no longer so, work left uncommitted or unpushed, a stray worktree, an
//! install behind its repo), kept as numbered, cited work until it is
//! handled, as friction is for the agent tool itself.
//!
//! A dream files one with `agent dream finding`: it waits as `pending`
//! while its dream is open, opens when the dream commits (and is routed to
//! the project's owner), and is dropped if the dream is abandoned. Anyone
//! else files with `agent findings add`, open at once. The owner, or anyone,
//! closes it with `agent findings resolve`.

use anyhow::{Context, Result, bail};
use rusqlite::{Row, params};

use crate::dream_workers::{json_list, opt_time};
use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, int, parse_time, query_all, query_one, text};
use crate::tree::time_nanos;

/// Filed by an open dream: opens when it commits, goes if it is abandoned.
pub const FINDING_PENDING: &str = "pending";
/// Waiting to be handled.
pub const FINDING_OPEN: &str = "open";
/// Handled: the fix is in (its resolution says where).
pub const FINDING_FIXED: &str = "fixed";
/// Looked at, and left as it is on purpose (its resolution says why).
pub const FINDING_WONTFIX: &str = "wontfix";
/// The same as another finding (`duplicate_of`).
pub const FINDING_DUPLICATE: &str = "duplicate";
/// Filed by a dream that was abandoned.
pub const FINDING_DROPPED: &str = "dropped";

/// The statuses a finding is closed in.
pub const FINDING_CLOSED: &[&str] = &[FINDING_FIXED, FINDING_WONTFIX, FINDING_DUPLICATE];

pub(crate) const FINDINGS_SCHEMA: &str = r#"
	-- What was found wrong with the system as it is now. project: the scope
	-- dir it is about ('' for the machine). citations: a JSON list. status:
	-- pending, open, fixed, wontfix, duplicate, dropped. dream_id: the dream
	-- that filed it (0: filed by hand).
	CREATE TABLE IF NOT EXISTS findings (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		uid TEXT NOT NULL UNIQUE,
		host TEXT NOT NULL,
		dream_id INTEGER NOT NULL DEFAULT 0,
		filed_by TEXT NOT NULL,
		project TEXT NOT NULL,
		kind TEXT NOT NULL,
		summary TEXT NOT NULL,
		detail TEXT NOT NULL DEFAULT '',
		citations TEXT NOT NULL DEFAULT '[]',
		status TEXT NOT NULL,
		owner TEXT NOT NULL DEFAULT '',
		routed_at TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		resolved_by TEXT NOT NULL DEFAULT '',
		resolved_at TEXT NOT NULL DEFAULT '',
		resolution TEXT NOT NULL DEFAULT '',
		duplicate_of INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS idx_findings_status ON findings(status);
	CREATE INDEX IF NOT EXISTS idx_findings_dream ON findings(dream_id);
"#;

/// One finding.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct Finding {
    pub id: i64,
    pub uid: String,
    pub host: String,
    pub dream_id: i64,
    pub filed_by: String,
    pub project: String,
    pub kind: String,
    pub summary: String,
    pub detail: String,
    pub citations: Vec<String>,
    pub status: String,
    pub owner: String,
    pub routed_at: Time,
    pub created_at: Time,
    pub updated_at: Time,
    pub resolved_by: String,
    pub resolved_at: Time,
    pub resolution: String,
    pub duplicate_of: i64,
}

impl Finding {
    pub fn is_open(&self) -> bool {
        self.status == FINDING_OPEN
    }
}

/// What a finding list takes.
#[derive(Debug, Clone, Default)]
pub struct FindingFilter {
    /// Open ones only, unless all.
    pub all: bool,
    /// Only those about this project ("" for any).
    pub project: String,
    /// Only those owned by this agent ("" for any).
    pub owner: String,
    /// Only those this dream filed (0 for any).
    pub dream_id: i64,
}

const COLUMNS: &str = "id, uid, host, dream_id, filed_by, project, kind, summary, detail, citations, status, owner, routed_at, created_at, updated_at, resolved_by, resolved_at, resolution, duplicate_of";

fn scan(row: &Row<'_>) -> rusqlite::Result<Finding> {
    Ok(Finding {
        id: int(row, 0)?,
        uid: text(row, 1)?,
        host: text(row, 2)?,
        dream_id: int(row, 3)?,
        filed_by: text(row, 4)?,
        project: text(row, 5)?,
        kind: text(row, 6)?,
        summary: text(row, 7)?,
        detail: text(row, 8)?,
        citations: json_list(&text(row, 9)?),
        status: text(row, 10)?,
        owner: text(row, 11)?,
        routed_at: opt_time(text(row, 12)?),
        created_at: parse_time(&text(row, 13)?),
        updated_at: parse_time(&text(row, 14)?),
        resolved_by: text(row, 15)?,
        resolved_at: opt_time(text(row, 16)?),
        resolution: text(row, 17)?,
        duplicate_of: int(row, 18)?,
    })
}

impl Store {
    /// Files finding f (its uid, host, filed_by, project, kind, summary,
    /// detail, citations and dream_id as given): pending when a dream files
    /// it (the dream must be open), open otherwise. The same summary about
    /// the same project, pending or open, gets no second row: its id comes
    /// back, with false.
    pub fn add_finding(&self, f: &Finding) -> Result<(i64, bool)> {
        if f.summary.trim().is_empty() {
            bail!("a finding needs a summary: what is wrong, in one line");
        }
        self.in_tx(|tx| {
            if f.dream_id != 0 {
                crate::dreams::require_open(tx, f.dream_id)?;
            }
            // Without case. A dream's is a duplicate of an open one or one
            // pending with any dream; one filed by hand only of an open one
            // (a pending one could still be dropped with its dream).
            let statuses = if f.dream_id != 0 {
                "('pending', 'open')"
            } else {
                "('open')"
            };
            let same: Option<i64> = tx
                .query_row(
                    &format!(
                        "SELECT id FROM findings WHERE project = ? AND lower(summary) = lower(?) AND status IN {statuses}
					ORDER BY id LIMIT 1"
                    ),
                    params![f.project, f.summary],
                    |r| r.get(0),
                )
                .ok();
            if let Some(id) = same {
                return Ok((id, false));
            }
            let status = if f.dream_id != 0 {
                FINDING_PENDING
            } else {
                FINDING_OPEN
            };
            let now = time_nanos(&Time::now());
            tx.execute(
                "INSERT INTO findings (uid, host, dream_id, filed_by, project, kind, summary, detail, citations, status, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    f.uid,
                    f.host,
                    f.dream_id,
                    f.filed_by,
                    f.project,
                    f.kind,
                    f.summary,
                    f.detail,
                    serde_json::to_string(&f.citations)?,
                    status,
                    now,
                    now
                ],
            )
            .context("recording a finding")?;
            Ok((tx.last_insert_rowid(), true))
        })
    }

    /// The findings filter picks, oldest first.
    pub fn list_findings(&self, filter: &FindingFilter) -> Result<Vec<Finding>> {
        let conn = self.conn();
        if !has_table(self, &conn, "findings")? {
            return Ok(Vec::new());
        }
        let mut q = format!("SELECT {COLUMNS} FROM findings WHERE 1 = 1");
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        if !filter.all {
            q += " AND status = 'open'";
        }
        if !filter.project.is_empty() {
            q += " AND project = ?";
            args.push(filter.project.clone().into());
        }
        if !filter.owner.is_empty() {
            q += " AND owner = ?";
            args.push(filter.owner.clone().into());
        }
        if filter.dream_id != 0 {
            q += " AND dream_id = ?";
            args.push(filter.dream_id.into());
        }
        q += " ORDER BY id";
        query_all(&conn, &q, rusqlite::params_from_iter(args), scan).context("reading findings")
    }

    pub fn get_finding(&self, id: i64) -> Result<Option<Finding>> {
        let conn = self.conn();
        if !has_table(self, &conn, "findings")? {
            return Ok(None);
        }
        query_one(
            &conn,
            &format!("SELECT {COLUMNS} FROM findings WHERE id = ?"),
            [id],
            scan,
        )
        .context("reading a finding")
    }

    /// Records that open finding `id` was routed to owner (now). A dream's
    /// findings open with its commit and are dropped with its abandon
    /// (close_dream).
    pub fn route_finding(&self, id: i64, owner: &str) -> Result<()> {
        let now = time_nanos(&Time::now());
        let n = self.exec(
            "routing a finding",
            "UPDATE findings SET owner = ?, routed_at = ?, updated_at = ? WHERE id = ? AND status = 'open'",
            params![owner, now, now, id],
        )?;
        if n == 0 {
            bail!("finding #{id} isn't open (agent findings show {id})");
        }
        Ok(())
    }

    /// Closes open finding `id` as status (fixed, wontfix, or duplicate of
    /// `duplicate_of`), by `by`, with what was done.
    pub fn resolve_finding(
        &self,
        id: i64,
        status: &str,
        by: &str,
        resolution: &str,
        duplicate_of: i64,
    ) -> Result<()> {
        if !FINDING_CLOSED.contains(&status) {
            bail!("a finding closes as fixed, wontfix or duplicate, not {status:?}");
        }
        if status == FINDING_DUPLICATE {
            if duplicate_of == id || duplicate_of <= 0 {
                bail!("a duplicate names another finding");
            }
            if self.get_finding(duplicate_of)?.is_none() {
                bail!("no finding #{duplicate_of}");
            }
        }
        let now = time_nanos(&Time::now());
        let n = self.exec(
            "resolving a finding",
            "UPDATE findings SET status = ?, resolved_by = ?, resolved_at = ?, resolution = ?, duplicate_of = ?, updated_at = ?
			WHERE id = ? AND status = 'open'",
            params![status, by, now, resolution, duplicate_of, now, id],
        )?;
        if n == 0 {
            match self.get_finding(id)? {
                None => bail!("no finding #{id} (agent findings list shows them)"),
                Some(f) => bail!("finding #{id} is {}, not open", f.status),
            }
        }
        Ok(())
    }
}
