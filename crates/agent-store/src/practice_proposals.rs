//! Practice store change proposals (`practice_proposals` + `practice_proposal_notes`),
//! stored in the hub's SQLite task DB beside `friction`.

use anyhow::{Context, Result, bail};
use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};

use crate::commands::time_key;
use crate::gotime::Time;
use crate::sqlite::{Store, int, parse_time, query_all, query_one, text};
use crate::store_seq::{SEQ_SLICE_PRACTICE, STORE_SLICE_SEQ_TABLE};

pub const PRACTICE_PROPOSAL_OPEN: &str = "open";
pub const PRACTICE_PROPOSAL_ACCEPTED: &str = "accepted";
pub const PRACTICE_PROPOSAL_DECLINED: &str = "declined";
pub const PRACTICE_PROPOSAL_WITHDRAWN: &str = "withdrawn";

pub const PRACTICE_PROPOSAL_ACTION_ACCEPT: &str = "accept";
pub const PRACTICE_PROPOSAL_ACTION_DECLINE: &str = "decline";
pub const PRACTICE_PROPOSAL_ACTION_COMMENT: &str = "comment";
pub const PRACTICE_PROPOSAL_ACTION_WITHDRAW: &str = "withdraw";

pub(crate) const PRACTICE_PROPOSALS_SCHEMA: &str = r#"
	CREATE TABLE IF NOT EXISTS practice_proposals (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		status TEXT NOT NULL,
		path TEXT NOT NULL,
		what TEXT NOT NULL,
		why TEXT NOT NULL,
		patch TEXT NOT NULL DEFAULT '',
		base_blob TEXT NOT NULL DEFAULT '',
		proposed_by TEXT NOT NULL,
		proposed_host TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		loosens_boundary_candidate INTEGER NOT NULL DEFAULT 0,
		commit_rev TEXT NOT NULL DEFAULT ''
	);
	CREATE INDEX IF NOT EXISTS idx_practice_proposals_status
		ON practice_proposals(status, id DESC);
	CREATE INDEX IF NOT EXISTS idx_practice_proposals_path
		ON practice_proposals(path);

	CREATE TABLE IF NOT EXISTS practice_proposal_notes (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		proposal_id INTEGER NOT NULL REFERENCES practice_proposals(id) ON DELETE CASCADE,
		by TEXT NOT NULL,
		kind TEXT NOT NULL,
		text TEXT NOT NULL,
		created_at TEXT NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_practice_proposal_notes_proposal
		ON practice_proposal_notes(proposal_id, id ASC);
"#;

/// One comment or resolution note attached to a practice proposal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PracticeProposalNote {
    pub id: i64,
    pub proposal_id: i64,
    pub by: String,
    pub kind: String,
    pub text: String,
    pub created_at: Time,
}

/// One practice change proposal stored in `practice_proposals`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PracticeProposalRecord {
    pub id: i64,
    pub status: String,
    pub path: String,
    pub what: String,
    pub why: String,
    pub patch: String,
    pub base_blob: String,
    pub proposed_by: String,
    pub proposed_host: String,
    pub created_at: Time,
    pub updated_at: Time,
    pub loosens_boundary_candidate: bool,
    pub commit_rev: String,
    pub notes: Vec<PracticeProposalNote>,
}

/// Input for [`Store::add_practice_proposal`].
#[derive(Debug, Clone, Default)]
pub struct NewPracticeProposal {
    pub path: String,
    pub what: String,
    pub why: String,
    pub patch: String,
    pub base_blob: String,
    pub proposed_by: String,
    pub proposed_host: String,
    pub loosens_boundary_candidate: bool,
    pub now: Time,
}

const PROPOSAL_COLUMNS: &str = "id, status, path, what, why, patch, base_blob, proposed_by, \
    proposed_host, created_at, updated_at, loosens_boundary_candidate, commit_rev";

fn scan_proposal(row: &Row<'_>) -> rusqlite::Result<PracticeProposalRecord> {
    Ok(PracticeProposalRecord {
        id: int(row, 0)?,
        status: text(row, 1)?,
        path: text(row, 2)?,
        what: text(row, 3)?,
        why: text(row, 4)?,
        patch: text(row, 5)?,
        base_blob: text(row, 6)?,
        proposed_by: text(row, 7)?,
        proposed_host: text(row, 8)?,
        created_at: parse_time(&text(row, 9)?),
        updated_at: parse_time(&text(row, 10)?),
        loosens_boundary_candidate: int(row, 11)? != 0,
        commit_rev: text(row, 12)?,
        notes: Vec::new(),
    })
}

fn scan_note(row: &Row<'_>) -> rusqlite::Result<PracticeProposalNote> {
    Ok(PracticeProposalNote {
        id: int(row, 0)?,
        proposal_id: int(row, 1)?,
        by: text(row, 2)?,
        kind: text(row, 3)?,
        text: text(row, 4)?,
        created_at: parse_time(&text(row, 5)?),
    })
}

fn load_notes(conn: &rusqlite::Connection, proposal_id: i64) -> Result<Vec<PracticeProposalNote>> {
    query_all(
        conn,
        "SELECT id, proposal_id, by, kind, text, created_at \
         FROM practice_proposal_notes WHERE proposal_id = ? ORDER BY id ASC",
        [proposal_id],
        scan_note,
    )
    .context("loading practice proposal notes")
}

impl Store {
    /// Returns the monotonic write sequence for the `practice` slice
    /// (`practice_proposals` + `practice_proposal_notes`).
    pub fn practice_proposals_seq(&self) -> Result<u64> {
        let conn = self.conn();
        let seq: Option<i64> = conn
            .query_row(
                &format!("SELECT seq FROM {STORE_SLICE_SEQ_TABLE} WHERE slice = ?1"),
                [SEQ_SLICE_PRACTICE],
                |r| r.get(0),
            )
            .optional()
            .context("reading practice proposals sequence")?;
        Ok(seq.unwrap_or(0).max(0) as u64)
    }

    /// Inserts a new `open` practice proposal and returns the stored record.
    pub fn add_practice_proposal(
        &self,
        input: &NewPracticeProposal,
    ) -> Result<PracticeProposalRecord> {
        let now = if input.now.is_zero() {
            Time::now()
        } else {
            input.now
        };
        let ts = time_key(&now);
        let id = self.insert(
            "creating practice proposal",
            "INSERT INTO practice_proposals \
             (status, path, what, why, patch, base_blob, proposed_by, proposed_host, \
              created_at, updated_at, loosens_boundary_candidate, commit_rev) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '')",
            params![
                PRACTICE_PROPOSAL_OPEN,
                input.path,
                input.what,
                input.why,
                input.patch,
                input.base_blob,
                input.proposed_by,
                input.proposed_host,
                ts,
                ts,
                i64::from(input.loosens_boundary_candidate),
            ],
        )?;
        Ok(PracticeProposalRecord {
            id,
            status: PRACTICE_PROPOSAL_OPEN.to_string(),
            path: input.path.clone(),
            what: input.what.clone(),
            why: input.why.clone(),
            patch: input.patch.clone(),
            base_blob: input.base_blob.clone(),
            proposed_by: input.proposed_by.clone(),
            proposed_host: input.proposed_host.clone(),
            created_at: now,
            updated_at: now,
            loosens_boundary_candidate: input.loosens_boundary_candidate,
            commit_rev: String::new(),
            notes: Vec::new(),
        })
    }

    /// Fetches one practice proposal (with notes, oldest first) by ID.
    pub fn get_practice_proposal(&self, id: i64) -> Result<Option<PracticeProposalRecord>> {
        let conn = self.conn();
        let Some(mut rec) = query_one(
            &conn,
            &format!("SELECT {PROPOSAL_COLUMNS} FROM practice_proposals WHERE id = ?"),
            [id],
            scan_proposal,
        )
        .context("querying practice proposal")?
        else {
            return Ok(None);
        };
        rec.notes = load_notes(&conn, rec.id)?;
        Ok(Some(rec))
    }

    /// Lists open proposals (newest first), plus up to `limit_closed` newest
    /// closed proposals when `include_closed` is true.
    pub fn list_practice_proposals(
        &self,
        include_closed: bool,
        limit_closed: usize,
    ) -> Result<Vec<PracticeProposalRecord>> {
        let conn = self.conn();
        let mut out = query_all(
            &conn,
            &format!(
                "SELECT {PROPOSAL_COLUMNS} FROM practice_proposals \
                 WHERE status = ? ORDER BY id DESC"
            ),
            [PRACTICE_PROPOSAL_OPEN],
            scan_proposal,
        )
        .context("listing open practice proposals")?;
        if include_closed && limit_closed > 0 {
            let closed = query_all(
                &conn,
                &format!(
                    "SELECT {PROPOSAL_COLUMNS} FROM practice_proposals \
                     WHERE status <> ? ORDER BY id DESC LIMIT ?"
                ),
                params![PRACTICE_PROPOSAL_OPEN, limit_closed as i64],
                scan_proposal,
            )
            .context("listing closed practice proposals")?;
            out.extend(closed);
        }
        for rec in &mut out {
            rec.notes = load_notes(&conn, rec.id)?;
        }
        Ok(out)
    }

    /// Applies an answer (`accept`, `decline`, `comment`, `withdraw`) to a
    /// practice proposal atomically inside an `IMMEDIATE` transaction.
    pub fn answer_practice_proposal(
        &self,
        id: i64,
        action: &str,
        by: &str,
        note: &str,
        commit_rev: &str,
        now: Time,
    ) -> Result<PracticeProposalRecord> {
        let now = if now.is_zero() { Time::now() } else { now };
        let ts = time_key(&now);
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("beginning practice proposal answer tx")?;
        let Some(mut rec) = query_one(
            &tx,
            &format!("SELECT {PROPOSAL_COLUMNS} FROM practice_proposals WHERE id = ?"),
            [id],
            scan_proposal,
        )
        .context("loading practice proposal for answer")?
        else {
            bail!("practice proposal #{id} not found");
        };

        let next_status = match action {
            PRACTICE_PROPOSAL_ACTION_ACCEPT => {
                if rec.status != PRACTICE_PROPOSAL_OPEN {
                    bail!(
                        "practice proposal #{id} is already {:?}, cannot accept",
                        rec.status
                    );
                }
                Some(PRACTICE_PROPOSAL_ACCEPTED)
            }
            PRACTICE_PROPOSAL_ACTION_DECLINE => {
                if rec.status != PRACTICE_PROPOSAL_OPEN {
                    bail!(
                        "practice proposal #{id} is already {:?}, cannot decline",
                        rec.status
                    );
                }
                Some(PRACTICE_PROPOSAL_DECLINED)
            }
            PRACTICE_PROPOSAL_ACTION_WITHDRAW => {
                if rec.status != PRACTICE_PROPOSAL_OPEN {
                    bail!(
                        "practice proposal #{id} is already {:?}, cannot withdraw",
                        rec.status
                    );
                }
                Some(PRACTICE_PROPOSAL_WITHDRAWN)
            }
            PRACTICE_PROPOSAL_ACTION_COMMENT => {
                if note.trim().is_empty() {
                    bail!("comment on practice proposal #{id} requires a non-empty note");
                }
                None
            }
            other => bail!("invalid practice proposal action {other:?}"),
        };

        tx.execute(
            "INSERT INTO practice_proposal_notes (proposal_id, by, kind, text, created_at) \
             VALUES (?, ?, ?, ?, ?)",
            params![id, by, action, note, ts],
        )
        .context("inserting practice proposal note")?;

        if let Some(status) = next_status {
            let commit_val = if action == PRACTICE_PROPOSAL_ACTION_ACCEPT {
                commit_rev
            } else {
                ""
            };
            tx.execute(
                "UPDATE practice_proposals SET status = ?, updated_at = ?, commit_rev = ? WHERE id = ?",
                params![status, ts, commit_val, id],
            )
            .context("updating practice proposal status")?;
            rec.status = status.to_string();
            rec.commit_rev = commit_val.to_string();
        } else {
            tx.execute(
                "UPDATE practice_proposals SET updated_at = ? WHERE id = ?",
                params![ts, id],
            )
            .context("updating practice proposal timestamp")?;
        }
        rec.updated_at = now;
        rec.notes = load_notes(&tx, id)?;
        tx.commit().context("committing practice proposal answer")?;
        Ok(rec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn practice_proposal_lifecycle_and_seq_bump() {
        let store = Store::open(":memory:").unwrap();
        assert_eq!(store.practice_proposals_seq().unwrap(), 0);

        let p = store
            .add_practice_proposal(&NewPracticeProposal {
                path: "rules/10-how-to-work.md".into(),
                what: "Tighten batch note".into(),
                why: "Clarifies one-line reporting".into(),
                patch: String::new(),
                base_blob: "abc123".into(),
                proposed_by: "worker@hub".into(),
                proposed_host: "hub".into(),
                loosens_boundary_candidate: false,
                now: Time::now(),
            })
            .unwrap();
        assert_eq!(p.id, 1);
        assert_eq!(p.status, PRACTICE_PROPOSAL_OPEN);
        let seq1 = store.practice_proposals_seq().unwrap();
        assert!(seq1 > 0);

        let p = store
            .answer_practice_proposal(
                p.id,
                PRACTICE_PROPOSAL_ACTION_COMMENT,
                "person@hub",
                "looks good",
                "",
                Time::now(),
            )
            .unwrap();
        assert_eq!(p.status, PRACTICE_PROPOSAL_OPEN);
        assert_eq!(p.notes.len(), 1);
        assert_eq!(p.notes[0].kind, "comment");
        let seq2 = store.practice_proposals_seq().unwrap();
        assert!(seq2 > seq1);

        let p = store
            .answer_practice_proposal(
                p.id,
                PRACTICE_PROPOSAL_ACTION_ACCEPT,
                "person@hub",
                "applied",
                "deadbeef",
                Time::now(),
            )
            .unwrap();
        assert_eq!(p.status, PRACTICE_PROPOSAL_ACCEPTED);
        assert_eq!(p.commit_rev, "deadbeef");
        assert_eq!(p.notes.len(), 2);

        // Cannot decline an already-accepted proposal.
        assert!(
            store
                .answer_practice_proposal(
                    p.id,
                    PRACTICE_PROPOSAL_ACTION_DECLINE,
                    "person@hub",
                    "too late",
                    "",
                    Time::now(),
                )
                .is_err()
        );

        assert!(store.list_practice_proposals(false, 50).unwrap().is_empty());
        let all = store.list_practice_proposals(true, 50).unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].id, 1);
    }
}
