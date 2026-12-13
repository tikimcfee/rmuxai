use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use anyhow::Result;

use agent_base::config::Config;
use agent_bus::{
    CHANGED_TASKS, ChangedEvent, LegacyRecord, LegacySource, LegacyVote, OutboxAction,
    OutboxApplyRequest, OutboxEntry, OutboxOutcome, StatusEvent, TaskAction, TaskCreateRequest,
    TaskKind, TaskNoteKind, TaskOutcome, TaskReply, TaskRequest, TaskState, TaskVoteRequest,
    Time as BusTime,
};
use agent_store::{Store, TaskUpdateConflictError};
use agent_termd::{Ops, Session};

use super::agent_service::AgentService;
use super::events::EventPublisher;
use super::tasks::{TaskCaller, TaskNotFoundError};

#[derive(Clone, Default)]
struct RecordingEvents {
    changed: Arc<Mutex<Vec<ChangedEvent>>>,
}

impl EventPublisher for RecordingEvents {
    fn publish_status(&self, _: &StatusEvent) -> Result<()> {
        Ok(())
    }

    fn publish_changed(&self, ev: &ChangedEvent) -> Result<()> {
        self.changed.lock().unwrap().push(ev.clone());
        Ok(())
    }
}

struct NoTerm;
impl Ops for NoTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn create_session_in(&self, _: &str, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn kill_session(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn respawn_pane(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn session_exists(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    fn list_sessions(&self) -> Result<Vec<Session>> {
        unreachable!()
    }
    fn send_keys(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn paste_text(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn capture(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

fn new_hub() -> (tempfile::TempDir, Arc<Store>, AgentService) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("rmuxai.db");
    let store = Arc::new(Store::open(&db).unwrap());
    let cfg = Config {
        host: "hub".into(),
        database_path: db.to_string_lossy().into_owned(),
        ..Default::default()
    };
    let svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::new(NoTerm),
        Arc::new(agent_backend::new_registry()),
        "test-build",
    );
    (dir, store, svc)
}

#[test]
fn service_vote_appends_vote_note_and_enforces_rules() {
    let (_dir, _store, svc) = new_hub();
    let caller = TaskCaller::local("laptop-2", "lead", None);

    // Create a report and a plain task.
    let TaskReply::Item(report) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                title: "wait hangs".into(),
                kind: TaskKind::Report,
                source: "rmuxai".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!("expected Item");
    };
    let TaskReply::Item(task) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                title: "normal task".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!("expected Item");
    };

    // Voting on a non-report task is refused.
    let err = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Vote(TaskVoteRequest {
                id: task.id.clone(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("not a report"), "{err:#}");

    // Unverified caller is refused.
    let unv = TaskCaller::unverified("lead", None);
    let err = svc
        .tasks(
            &unv,
            TaskRequest::new(TaskAction::Vote(TaskVoteRequest {
                id: report.id.clone(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("verified caller host"),
        "{err:#}"
    );

    // Missing id returns typed TaskNotFoundError.
    let err = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Vote(TaskVoteRequest {
                id: "hub-t999".into(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err.downcast_ref::<TaskNotFoundError>().is_some(), "{err:#}");

    // Wrong expected_version returns TaskUpdateConflictError.
    let err = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Vote(TaskVoteRequest {
                id: report.id.clone(),
                expected_version: Some(42),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        err.downcast_ref::<TaskUpdateConflictError>().is_some(),
        "{err:#}"
    );

    // Valid vote appends a `vote` note and returns TaskReply::Detail.
    let TaskReply::Detail(detail) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Vote(TaskVoteRequest {
                id: report.id.clone(),
                note: "same on laptop-2".into(),
                error_signature: r#"{"args":["wait"],"exit_code":1}"#.into(),
                expected_version: Some(report.version),
            })),
        )
        .unwrap()
    else {
        panic!("expected Detail");
    };
    assert_eq!(detail.item.id, report.id);
    assert_eq!(detail.item.version, report.version);
    let votes: Vec<_> = detail
        .notes
        .iter()
        .filter(|n| n.kind == TaskNoteKind::Vote)
        .collect();
    assert_eq!(votes.len(), 1);
    assert_eq!(votes[0].author, "lead@laptop-2");
    assert_eq!(votes[0].body, "same on laptop-2");
    assert_eq!(
        votes[0]
            .meta
            .get("error_signature")
            .and_then(|v| v.as_str()),
        Some(r#"{"args":["wait"],"exit_code":1}"#)
    );
}

#[test]
fn service_outbox_apply_enforces_host_vouching_isolates_refusals_and_replays() {
    let (_dir, _store, svc) = new_hub();
    let leaf = TaskCaller::local("laptop-2", "bus", None);
    let t = BusTime::date_utc(2026, 12, 11, 8, 0, 0, 0);

    // Unverified caller is rejected at request level.
    let unv = TaskCaller::unverified("bus", None);
    let err = svc
        .tasks(
            &unv,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![],
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("verified caller host"),
        "{err:#}"
    );

    // Batch with:
    // 1. forged created_by host -> Refused
    // 2. valid report Create -> Applied (hub-t1)
    // 3. invalid non-report Create -> Refused (does not block later entries)
    // 4. valid Vote on hub-t1 -> Applied
    // 5. valid Note on hub-t1 -> Applied
    let entries = vec![
        OutboxEntry {
            idem_key: "laptop-2-0000000000000001".into(),
            created_by: "lead@other-host".into(),
            created_at: t,
            action: OutboxAction::Create(TaskCreateRequest {
                title: "forged host".into(),
                kind: TaskKind::Report,
                ..Default::default()
            }),
        },
        OutboxEntry {
            idem_key: "laptop-2-0000000000000002".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t,
            action: OutboxAction::Create(TaskCreateRequest {
                title: "real queued report".into(),
                kind: TaskKind::Report,
                source: "rmuxai".into(),
                ..Default::default()
            }),
        },
        OutboxEntry {
            idem_key: "laptop-2-0000000000000003".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t,
            action: OutboxAction::Create(TaskCreateRequest {
                title: "not a report".into(),
                kind: TaskKind::Task,
                ..Default::default()
            }),
        },
        OutboxEntry {
            idem_key: "laptop-2-0000000000000004".into(),
            created_by: "worker@laptop-2".into(),
            created_at: t,
            action: OutboxAction::Vote(TaskVoteRequest {
                id: "hub-t1".into(),
                note: "queued +1".into(),
                ..Default::default()
            }),
        },
        OutboxEntry {
            idem_key: "laptop-2-0000000000000005".into(),
            created_by: "worker@laptop-2".into(),
            created_at: t,
            action: OutboxAction::Note {
                id: "hub-t1".into(),
                note: "queued note".into(),
            },
        },
    ];

    let TaskReply::OutboxApplied(res) = svc
        .tasks(
            &leaf,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: entries.clone(),
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(res.len(), 5);
    assert_eq!(res[0].outcome, OutboxOutcome::Refused);
    assert!(
        res[0]
            .detail
            .contains("does not match verified caller host"),
        "{:?}",
        res[0]
    );
    assert_eq!(res[1].outcome, OutboxOutcome::Applied);
    assert_eq!(res[1].item_id, "hub-t1");
    assert_eq!(res[2].outcome, OutboxOutcome::Refused);
    assert!(res[2].detail.contains("kind=report"), "{:?}", res[2]);
    assert_eq!(res[3].outcome, OutboxOutcome::Applied);
    assert_eq!(res[3].item_id, "hub-t1");
    assert_eq!(res[4].outcome, OutboxOutcome::Applied);
    assert_eq!(res[4].item_id, "hub-t1");

    // Replaying the valid entries returns AlreadyApplied with original item_id
    // and adds zero duplicate notes or items.
    let TaskReply::OutboxApplied(replay) = svc
        .tasks(
            &leaf,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![entries[1].clone(), entries[3].clone(), entries[4].clone()],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    for r in &replay {
        assert_eq!(r.outcome, OutboxOutcome::AlreadyApplied, "{r:?}");
        assert_eq!(r.item_id, "hub-t1");
    }

    let TaskReply::Detail(detail) = svc
        .tasks(
            &leaf,
            TaskRequest::new(TaskAction::Show {
                id: "hub-t1".into(),
            }),
        )
        .unwrap()
    else {
        panic!("expected Detail");
    };
    assert_eq!(detail.item.origin_host, "laptop-2");
    assert_eq!(detail.item.created_by, "lead@laptop-2");
    assert_eq!(
        detail
            .notes
            .iter()
            .filter(|n| n.kind == TaskNoteKind::Vote)
            .count(),
        1
    );
    assert_eq!(
        detail
            .notes
            .iter()
            .filter(|n| n.kind == TaskNoteKind::Note)
            .count(),
        1
    );
}

#[test]
fn service_outbox_import_legacy_maps_all_statuses_preserves_timestamps_and_links_dups() {
    let (_hub_dir, hub_store, svc) = new_hub();

    // Seed a leaf store with legacy friction + votes + findings and enqueue
    // using `Store::enqueue_legacy_rows()` to prove end-to-end wire JSON compatibility.
    let leaf_dir = tempfile::tempdir().unwrap();
    let leaf_store = Store::open(leaf_dir.path().join("leaf.db")).unwrap();
    leaf_store
        .enqueue_legacy_rows()
        .expect("empty tables should be ok");
    // Drop-and-recreate legacy tables directly to seed every status.
    let leaf_conn = rusqlite::Connection::open(leaf_dir.path().join("leaf.db")).unwrap();
    leaf_conn
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS friction (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                uid TEXT NOT NULL UNIQUE,
                host TEXT NOT NULL,
                filed_by TEXT NOT NULL,
                parent TEXT NOT NULL,
                cwd TEXT NOT NULL,
                build TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                kind TEXT NOT NULL,
                summary TEXT NOT NULL,
                detail TEXT NOT NULL,
                command TEXT NOT NULL,
                status TEXT NOT NULL,
                accepted_by TEXT NOT NULL DEFAULT '',
                accepted_at TEXT NOT NULL DEFAULT '',
                accept_note TEXT NOT NULL DEFAULT '',
                resolved_by TEXT NOT NULL DEFAULT '',
                resolved_at TEXT NOT NULL DEFAULT '',
                resolution TEXT NOT NULL DEFAULT '',
                practice_path TEXT NOT NULL DEFAULT '',
                duplicate_of INTEGER
            );
            CREATE TABLE IF NOT EXISTS friction_votes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                friction_id INTEGER NOT NULL,
                uid TEXT NOT NULL UNIQUE,
                host TEXT NOT NULL,
                voter TEXT NOT NULL,
                parent TEXT NOT NULL,
                build TEXT NOT NULL,
                created_at TEXT NOT NULL,
                note TEXT NOT NULL,
                command TEXT NOT NULL
            );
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
            INSERT INTO friction (id, uid, host, filed_by, parent, cwd, build, created_at, updated_at, kind, summary, detail, command, status, accepted_by, accepted_at, accept_note, resolved_by, resolved_at, resolution, practice_path, duplicate_of) VALUES
                (1, 'l2-f1', 'laptop-2', 'lead', '', '/w', 'b1', '2026-11-01T10:00:00.000Z', '2026-11-01T10:00:00.000Z', 'bug', 'f open', 'd1', '{\"args\":[\"wait\"],\"exit_code\":1}', 'open', '', '', '', '', '', '', 'rules/30.md', NULL),
                (2, 'l2-f2', 'laptop-2', 'lead', '', '/w', 'b1', '2026-11-02T10:00:00.000Z', '2026-11-02T11:00:00.000Z', 'help', 'f accepted', '', '', 'accepted', 'worker', '2026-11-02T11:00:00.000Z', 'taking it', '', '', '', '', NULL),
                (3, 'l2-f3', 'laptop-2', 'user', '', '/w', 'b1', '2026-11-03T10:00:00.000Z', '2026-11-03T12:00:00.000Z', 'error', 'f resolved', '', '', 'resolved', '', '', '', 'lead', '2026-11-03T12:00:00.000Z', 'fixed in abc', '', NULL),
                (4, 'l2-f4', 'laptop-2', 'user', '', '/w', 'b1', '2026-11-04T10:00:00.000Z', '2026-11-04T12:00:00.000Z', 'other', 'f wontfix', '', '', 'wontfix', '', '', '', 'lead', '2026-11-04T12:00:00.000Z', 'by design', '', NULL),
                (5, 'l2-f5', 'laptop-2', 'user', '', '/w', 'b1', '2026-11-05T10:00:00.000Z', '2026-11-05T12:00:00.000Z', 'bug', 'f dup', '', '', 'duplicate', '', '', '', 'lead', '2026-11-05T12:00:00.000Z', 'dup of #1', '', 1);
            INSERT INTO friction_votes (id, friction_id, uid, host, voter, parent, build, created_at, note, command) VALUES
                (1, 1, 'l2-v1', 'laptop-2', 'tester', '', 'b1', '2026-11-01T12:00:00.000Z', 'hit it', '');
            INSERT INTO findings (id, uid, host, dream_id, filed_by, project, kind, summary, detail, citations, status, owner, routed_at, created_at, updated_at, resolved_by, resolved_at, resolution, duplicate_of) VALUES
                (1, 'l2-d1', 'laptop-2', 3, 'dream-1', 'rmuxai', 'stale-doc', 'find open', 'det', '[\"doc:a.md\"]', 'open', 'lead', '2026-11-06T10:05:00.000Z', '2026-11-06T10:00:00.000Z', '2026-11-06T10:05:00.000Z', '', '', '', 0),
                (2, 'l2-d2', 'laptop-2', 3, 'dream-1', 'rmuxai', 'bug', 'find pending', '', '[]', 'pending', '', '', '2026-11-07T10:00:00.000Z', '2026-11-07T10:00:00.000Z', '', '', '', 0),
                (3, 'l2-d3', 'laptop-2', 3, 'dream-1', 'rmuxai', 'stray', 'find fixed', '', '[]', 'fixed', 'lead', '', '2026-11-08T10:00:00.000Z', '2026-11-08T11:00:00.000Z', 'lead', '2026-11-08T11:00:00.000Z', 'cleaned', 0),
                (4, 'l2-d4', 'laptop-2', 3, 'dream-1', 'rmuxai', 'other', 'find wontfix', '', '[]', 'wontfix', '', '', '2026-11-09T10:00:00.000Z', '2026-11-09T11:00:00.000Z', 'lead', '2026-11-09T11:00:00.000Z', 'ok as-is', 0),
                (5, 'l2-d5', 'laptop-2', 3, 'dream-1', 'rmuxai', 'other', 'find dup', '', '[]', 'duplicate', '', '', '2026-11-10T10:00:00.000Z', '2026-11-10T11:00:00.000Z', 'lead', '2026-11-10T11:00:00.000Z', 'same', 1),
                (6, 'l2-d6', 'laptop-2', 3, 'dream-1', 'rmuxai', 'other', 'find dropped', '', '[]', 'dropped', '', '', '2026-11-11T10:00:00.000Z', '2026-11-11T11:00:00.000Z', '', '', '', 0);",
        )
        .unwrap();
    drop(leaf_conn);

    let count = leaf_store.enqueue_legacy_rows().unwrap();
    assert_eq!(count, 11);

    let pending = leaf_store.list_pending_task_outbox().unwrap();
    let entries: Vec<OutboxEntry> = pending
        .iter()
        .map(|row| OutboxEntry {
            idem_key: row.idem_key.clone(),
            created_by: row.created_by.clone(),
            created_at: BusTime(row.created_at.0),
            action: serde_json::from_str::<OutboxAction>(&row.action)
                .unwrap_or_else(|e| panic!("decoding outbox action {}: {e}", row.action)),
        })
        .collect();

    let caller = TaskCaller::local("laptop-2", "bus", None);
    let TaskReply::OutboxApplied(results) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: entries.clone(),
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(results.len(), 11);
    for r in &results {
        assert_eq!(r.outcome, OutboxOutcome::Applied, "{r:?}");
    }

    let by_ref = |lref: &str| {
        let id = hub_store
            .find_item_id_by_legacy_ref(lref)
            .unwrap()
            .unwrap_or_else(|| panic!("missing legacy_ref {lref}"));
        let TaskReply::Detail(d) = svc
            .tasks(&caller, TaskRequest::new(TaskAction::Show { id }))
            .unwrap()
        else {
            panic!("expected Detail");
        };
        d
    };

    // Friction mappings.
    let f1 = by_ref("friction:laptop-2#1");
    assert_eq!(f1.item.kind, TaskKind::Report);
    assert_eq!(f1.item.state, TaskState::Open);
    assert_eq!(f1.item.source, "rmuxai");
    assert_eq!(f1.item.origin_host, "laptop-2");
    // F2: imported body carries leading Kind: and Practice: headers.
    assert_eq!(f1.item.body, "Kind: bug\nPractice: rules/30.md\n\nd1");
    assert_eq!(
        f1.item.error_signature,
        r#"{"args":["wait"],"exit_code":1}"#
    );
    assert_eq!(
        f1.item.created_at,
        BusTime::date_utc(2026, 11, 1, 10, 0, 0, 0)
    );
    assert_eq!(
        f1.notes
            .iter()
            .filter(|n| n.kind == TaskNoteKind::Vote)
            .count(),
        1
    );
    let imp_note = f1
        .notes
        .iter()
        .find(|n| n.kind == TaskNoteKind::Import)
        .expect("import note");
    assert_eq!(
        imp_note.meta.get("kind").and_then(|v| v.as_str()),
        Some("bug")
    );
    assert_eq!(
        imp_note.meta.get("practice_path").and_then(|v| v.as_str()),
        Some("rules/30.md")
    );

    let f2 = by_ref("friction:laptop-2#2");
    assert_eq!(f2.item.state, TaskState::Active);
    assert_eq!(f2.item.owner, "worker@laptop-2");

    let f3 = by_ref("friction:laptop-2#3");
    assert_eq!(f3.item.state, TaskState::Done);
    assert_eq!(f3.item.outcome, Some(TaskOutcome::Note));
    assert_eq!(f3.item.resolution, "fixed in abc");
    assert_eq!(
        f3.item.closed_at,
        BusTime::date_utc(2026, 11, 3, 12, 0, 0, 0)
    );

    let f4 = by_ref("friction:laptop-2#4");
    assert_eq!(f4.item.state, TaskState::Done);
    assert_eq!(f4.item.outcome, Some(TaskOutcome::Wontfix));

    let f5 = by_ref("friction:laptop-2#5");
    assert_eq!(f5.item.state, TaskState::Done);
    assert_eq!(f5.item.outcome, Some(TaskOutcome::Duplicate));
    let f5_links = hub_store.list_task_links(&f5.item.id).unwrap();
    assert_eq!(f5_links.len(), 1);
    assert_eq!(f5_links[0].task_id, f5.item.id);
    assert_eq!(f5_links[0].report_id, f1.item.id);
    assert_eq!(f5_links[0].kind, "duplicate");

    // Finding mappings.
    let d1 = by_ref("finding:laptop-2#1");
    assert_eq!(d1.item.state, TaskState::Open);
    assert_eq!(d1.item.owner, "lead@laptop-2");
    assert_eq!(d1.item.source, "rmuxai");
    assert_eq!(d1.item.body, "Kind: stale-doc\n\ndet");

    let d2 = by_ref("finding:laptop-2#2");
    assert_eq!(d2.item.state, TaskState::Open);

    let d3 = by_ref("finding:laptop-2#3");
    assert_eq!(d3.item.state, TaskState::Done);
    assert_eq!(d3.item.outcome, Some(TaskOutcome::Note));
    assert_eq!(d3.item.resolution, "cleaned");

    let d4 = by_ref("finding:laptop-2#4");
    assert_eq!(d4.item.state, TaskState::Done);
    assert_eq!(d4.item.outcome, Some(TaskOutcome::Wontfix));

    let d5 = by_ref("finding:laptop-2#5");
    assert_eq!(d5.item.state, TaskState::Done);
    assert_eq!(d5.item.outcome, Some(TaskOutcome::Duplicate));
    let d5_links = hub_store.list_task_links(&d5.item.id).unwrap();
    assert_eq!(d5_links.len(), 1);
    assert_eq!(d5_links[0].report_id, d1.item.id);

    let d6 = by_ref("finding:laptop-2#6");
    assert_eq!(d6.item.state, TaskState::Cancelled);
    assert_eq!(d6.item.resolution, "dropped by dream");

    // Replay returns AlreadyApplied for every entry.
    let TaskReply::OutboxApplied(replay) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest { entries })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    for (orig, rep) in results.iter().zip(replay.iter()) {
        assert_eq!(rep.outcome, OutboxOutcome::AlreadyApplied);
        assert_eq!(rep.item_id, orig.item_id);
    }

    // O3: ImportLegacy is authorized by the verified delivering host (`laptop-2`);
    // a row from a historical unaliased host (`old-laptop`) is accepted and keeps
    // its own host in `legacy_ref` and `origin_host`.
    let historical = OutboxEntry {
        idem_key: "friction:old-1".into(),
        created_by: "lead@old-laptop".into(),
        created_at: BusTime::date_utc(2026, 12, 1, 0, 0, 0, 0),
        action: OutboxAction::ImportLegacy(Box::new(LegacyRecord {
            source: LegacySource::Friction,
            uid: "old-1".into(),
            host: "old-laptop".into(),
            number: 99,
            filed_by: "lead".into(),
            summary: "renamed machine report".into(),
            detail: String::new(),
            command: String::new(),
            status: "open".into(),
            owner: String::new(),
            resolved_by: String::new(),
            resolved_at: BusTime::zero(),
            resolution: String::new(),
            duplicate_of: String::new(),
            created_at: BusTime::date_utc(2026, 12, 1, 0, 0, 0, 0),
            updated_at: BusTime::date_utc(2026, 12, 1, 0, 0, 0, 0),
            meta: BTreeMap::new(),
            votes: vec![LegacyVote {
                uid: "v".into(),
                voter: "a".into(),
                note: String::new(),
                command: String::new(),
                created_at: BusTime::zero(),
            }],
        })),
    };
    let TaskReply::OutboxApplied(hist_res) = svc
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![historical],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(
        hist_res[0].outcome,
        OutboxOutcome::Applied,
        "{:?}",
        hist_res[0]
    );
    let hist = by_ref("friction:old-laptop#99");
    assert_eq!(hist.item.origin_host, "old-laptop");
    assert_eq!(hist.item.legacy_ref, "friction:old-laptop#99");
    assert_eq!(
        hub_store
            .get_task_applied("friction:old-1")
            .unwrap()
            .unwrap()
            .applied_by_host,
        "laptop-2"
    );
}

#[test]
fn service_outbox_enforces_o1_host_scoped_replay_o2_transient_errors_o6_dups_and_o7_actor() {
    let (hub_dir, hub_store, mut svc) = new_hub();
    let events = RecordingEvents::default();
    svc.set_event_publisher(Some(Box::new(events.clone())));
    let host_a = TaskCaller::local("laptop-2", "bus", None);
    let host_b = TaskCaller::local("workstation", "bus", None);
    let t = BusTime::date_utc(2026, 12, 11, 8, 0, 0, 0);

    // O7: invalid agent name in `created_by` is refused on Create/Vote/Note.
    let bad_actor = OutboxEntry {
        idem_key: "laptop-2-badactor00000001".into(),
        created_by: "bad actor!@laptop-2".into(),
        created_at: t,
        action: OutboxAction::Create(TaskCreateRequest {
            title: "bad actor".into(),
            kind: TaskKind::Report,
            ..Default::default()
        }),
    };
    let TaskReply::OutboxApplied(res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![bad_actor],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(res[0].outcome, OutboxOutcome::Refused);
    assert!(res[0].detail.contains("invalid agent name"), "{:?}", res[0]);

    // O6: out-of-order `[dup, orig]` batch links atomically and bumps orig version (S3);
    // a duplicate whose target is absent is refused with no orphan item created.
    let make_legacy = |uid: &str, num: i64, dup_of: &str| OutboxEntry {
        idem_key: format!("friction:{uid}"),
        created_by: "lead@laptop-2".into(),
        created_at: t,
        action: OutboxAction::ImportLegacy(Box::new(LegacyRecord {
            source: LegacySource::Friction,
            uid: uid.into(),
            host: "laptop-2".into(),
            number: num,
            filed_by: "lead".into(),
            summary: format!("item {uid}"),
            detail: String::new(),
            command: String::new(),
            status: if dup_of.is_empty() {
                "open".into()
            } else {
                "duplicate".into()
            },
            owner: String::new(),
            resolved_by: String::new(),
            resolved_at: BusTime::zero(),
            resolution: if dup_of.is_empty() {
                String::new()
            } else {
                "dup".into()
            },
            duplicate_of: dup_of.into(),
            created_at: t,
            updated_at: t,
            meta: BTreeMap::new(),
            votes: Vec::new(),
        })),
    };

    let TaskReply::OutboxApplied(o6_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![
                    make_legacy("uid-dup", 2, "uid-orig"),
                    make_legacy("uid-orig", 1, ""),
                    make_legacy("uid-missing-target", 3, "uid-never-imported"),
                ],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(o6_res[0].outcome, OutboxOutcome::Applied, "{:?}", o6_res[0]);
    assert_eq!(o6_res[1].outcome, OutboxOutcome::Applied, "{:?}", o6_res[1]);
    assert_eq!(o6_res[2].outcome, OutboxOutcome::Refused, "{:?}", o6_res[2]);
    assert!(
        o6_res[2].detail.contains("has not been imported yet"),
        "{:?}",
        o6_res[2]
    );
    assert!(
        hub_store
            .find_item_id_by_legacy_ref("friction:laptop-2#3")
            .unwrap()
            .is_none(),
        "refused duplicate with missing target must not create an orphan item"
    );
    let orig_id = &o6_res[1].item_id;
    let dup_id = &o6_res[0].item_id;
    let links = hub_store.list_task_links(dup_id).unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].report_id, *orig_id);
    // S3: both ends bumped version via `bump_item_tx` and both announced via `CHANGED_TASKS`.
    assert_eq!(
        hub_store.get_task_item(orig_id).unwrap().unwrap().version,
        2
    );
    assert_eq!(hub_store.get_task_item(dup_id).unwrap().unwrap().version, 2);
    let announced: Vec<String> = events
        .changed
        .lock()
        .unwrap()
        .iter()
        .filter(|ev| ev.what == CHANGED_TASKS)
        .map(|ev| ev.id.clone())
        .collect();
    assert!(
        announced.contains(orig_id) && announced.contains(dup_id),
        "expected CHANGED_TASKS for both {orig_id} and {dup_id}, got {announced:?}"
    );

    // Import a second independent report `uid-target2` for O1 forgery check.
    let TaskReply::OutboxApplied(t2_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![make_legacy("uid-target2", 4, "")],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    let target2_id = t2_res[0].item_id.clone();

    // O1: host B tries to replay host A's `friction:uid-orig` with a forged
    // `duplicate_of: uid-target2` -> MUST be refused and attach zero links!
    let mut forged_replay = make_legacy("uid-orig", 1, "uid-target2");
    forged_replay.created_by = "lead@workstation".into();
    let TaskReply::OutboxApplied(forged_res) = svc
        .tasks(
            &host_b,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![forged_replay],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(forged_res[0].outcome, OutboxOutcome::Refused);
    assert!(
        forged_res[0].detail.contains("already applied by host"),
        "{:?}",
        forged_res[0]
    );
    assert!(
        hub_store.list_task_links(&target2_id).unwrap().is_empty(),
        "cross-host replay must never attach a duplicate link"
    );

    // O1 (same-host replay): even host A replaying `friction:uid-orig` with a
    // new `duplicate_of` returns AlreadyApplied and NEVER attaches a link.
    let same_host_replay = make_legacy("uid-orig", 1, "uid-target2");
    let TaskReply::OutboxApplied(rep_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![same_host_replay],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(rep_res[0].outcome, OutboxOutcome::AlreadyApplied);
    assert!(
        hub_store.list_task_links(&target2_id).unwrap().is_empty(),
        "replay must never attach a new duplicate link"
    );

    // O2: a non-validation store failure (e.g. transient SQLite error) fails
    // the OutboxApply RPC with `Err` instead of returning `OutboxOutcome::Refused`.
    let raw = rusqlite::Connection::open(hub_dir.path().join("rmuxai.db")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER fail_insert_transient BEFORE INSERT ON task_items
         BEGIN
             SELECT RAISE(ABORT, 'simulated transient io error');
         END;",
    )
    .unwrap();
    let transient_err = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![OutboxEntry {
                    idem_key: "laptop-2-transient0000001".into(),
                    created_by: "lead@laptop-2".into(),
                    created_at: t,
                    action: OutboxAction::Create(TaskCreateRequest {
                        title: "must stay pending".into(),
                        kind: TaskKind::Report,
                        ..Default::default()
                    }),
                }],
            })),
        )
        .unwrap_err();
    assert!(
        format!("{transient_err:#}").contains("simulated transient io error"),
        "{transient_err:#}"
    );
    raw.execute_batch("DROP TRIGGER fail_insert_transient;")
        .unwrap();
}

/// Fix round 2 proofs:
/// - C4: outbox `Vote` and `Note` expand short ids `t<N>` against the hub's own store host.
/// - C7: requeued legacy original (fresh key) repairs its duplicates (same-batch out-of-order and later batch).
/// - C14: import owner check ignores non-import `task_applied` rows (votes/notes from other hosts).
/// - C15: mid-batch transient error still publishes `CHANGED_TASKS` for entries already committed.
#[test]
fn service_outbox_c4_short_ids_c7_requeued_dups_c14_owner_and_c15_partial_events() {
    let (hub_dir, hub_store, mut svc) = new_hub();
    let events = RecordingEvents::default();
    svc.set_event_publisher(Some(Box::new(events.clone())));
    let host_a = TaskCaller::local("laptop-2", "bus", None);
    let host_b = TaskCaller::local("workstation", "bus", None);
    let t = BusTime::date_utc(2026, 12, 12, 10, 0, 0, 0);

    // Seed report `hub-t1`.
    let TaskReply::OutboxApplied(seed) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![OutboxEntry {
                    idem_key: "laptop-2-seed000000000001".into(),
                    created_by: "lead@laptop-2".into(),
                    created_at: t,
                    action: OutboxAction::Create(TaskCreateRequest {
                        title: "target for short ids".into(),
                        kind: TaskKind::Report,
                        ..Default::default()
                    }),
                }],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(seed[0].item_id, "hub-t1");

    // C4: offline-queued Vote and Note with short id `t1` expand to `hub-t1`;
    // `t0`, `t01`, and `T1` are NOT expanded and stay refused.
    let TaskReply::OutboxApplied(c4_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![
                    OutboxEntry {
                        idem_key: "laptop-2-c4vote0000000001".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Vote(TaskVoteRequest {
                            id: "t1".into(),
                            note: "voted offline by short id".into(),
                            ..Default::default()
                        }),
                    },
                    OutboxEntry {
                        idem_key: "laptop-2-c4note0000000001".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Note {
                            id: "t1".into(),
                            note: "noted offline by short id".into(),
                        },
                    },
                    OutboxEntry {
                        idem_key: "laptop-2-c4bad00000000001".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Vote(TaskVoteRequest {
                            id: "t01".into(),
                            ..Default::default()
                        }),
                    },
                    OutboxEntry {
                        idem_key: "laptop-2-c4bad00000000002".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Note {
                            id: "T1".into(),
                            note: "wrong case".into(),
                        },
                    },
                ],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(c4_res[0].outcome, OutboxOutcome::Applied, "{:?}", c4_res[0]);
    assert_eq!(c4_res[0].item_id, "hub-t1");
    assert_eq!(c4_res[1].outcome, OutboxOutcome::Applied, "{:?}", c4_res[1]);
    assert_eq!(c4_res[1].item_id, "hub-t1");
    assert_eq!(c4_res[2].outcome, OutboxOutcome::Refused, "{:?}", c4_res[2]);
    assert_eq!(c4_res[3].outcome, OutboxOutcome::Refused, "{:?}", c4_res[3]);
    assert_eq!(
        hub_store
            .list_report_vote_counts()
            .unwrap()
            .get("hub-t1")
            .copied(),
        Some(1)
    );
    let TaskReply::Detail(detail) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::Show {
                id: "hub-t1".into(),
            }),
        )
        .unwrap()
    else {
        panic!("expected Detail");
    };
    assert!(
        detail
            .notes
            .iter()
            .any(|n| n.kind == TaskNoteKind::Note && n.body == "noted offline by short id"),
        "{:?}",
        detail.notes
    );

    // C7: requeued legacy original & duplicate (both carrying fresh `<host>-<hex>`
    // keys rather than `friction:<uid>`) resolve and link even when delivered
    // out of order (`[requeued_dup, requeued_orig]`) in the same batch.
    let make_requeued = |fresh_key: &str, uid: &str, num: i64, dup_of: &str| OutboxEntry {
        idem_key: fresh_key.into(),
        created_by: "lead@laptop-2".into(),
        created_at: t,
        action: OutboxAction::ImportLegacy(Box::new(LegacyRecord {
            source: LegacySource::Friction,
            uid: uid.into(),
            host: "laptop-2".into(),
            number: num,
            filed_by: "lead".into(),
            summary: format!("c7 {uid}"),
            detail: String::new(),
            command: String::new(),
            status: if dup_of.is_empty() {
                "open".into()
            } else {
                "duplicate".into()
            },
            owner: String::new(),
            resolved_by: String::new(),
            resolved_at: BusTime::zero(),
            resolution: if dup_of.is_empty() {
                String::new()
            } else {
                "dup".into()
            },
            duplicate_of: dup_of.into(),
            created_at: t,
            updated_at: t,
            meta: BTreeMap::new(),
            votes: Vec::new(),
        })),
    };
    let TaskReply::OutboxApplied(c7_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![
                    make_requeued("laptop-2-reqdup0000000001", "c7-dup", 22, "c7-orig"),
                    make_requeued("laptop-2-reqorig000000001", "c7-orig", 21, ""),
                ],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(c7_res[0].outcome, OutboxOutcome::Applied, "{:?}", c7_res[0]);
    assert_eq!(c7_res[1].outcome, OutboxOutcome::Applied, "{:?}", c7_res[1]);
    let c7_dup_id = c7_res[0].item_id.clone();
    let c7_orig_id = c7_res[1].item_id.clone();
    let links = hub_store.list_task_links(&c7_dup_id).unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].report_id, c7_orig_id);

    // C14: host B votes on `c7_orig_id` under a lexicographically-early key;
    // host A's re-import of `friction:laptop-2#21` under a new key still
    // succeeds with AlreadyApplied (not refused as "imported by host workstation").
    let TaskReply::OutboxApplied(v_res) = svc
        .tasks(
            &host_b,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![OutboxEntry {
                    idem_key: "000-workstation-vote-first".into(),
                    created_by: "dev@workstation".into(),
                    created_at: t,
                    action: OutboxAction::Vote(TaskVoteRequest {
                        id: c7_orig_id.clone(),
                        note: "from host b".into(),
                        ..Default::default()
                    }),
                }],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(v_res[0].outcome, OutboxOutcome::Applied);
    let TaskReply::OutboxApplied(c14_res) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![make_requeued(
                    "laptop-2-c14reimport0001",
                    "c7-orig-rekey",
                    21,
                    "",
                )],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(
        c14_res[0].outcome,
        OutboxOutcome::AlreadyApplied,
        "{:?}",
        c14_res[0]
    );
    assert_eq!(c14_res[0].item_id, c7_orig_id);

    // C15: mid-batch transient error MUST still publish `CHANGED_TASKS` for
    // entries that already committed before the failure.
    events.changed.lock().unwrap().clear();
    let raw = rusqlite::Connection::open(hub_dir.path().join("rmuxai.db")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER fail_second_entry BEFORE INSERT ON task_items
         WHEN NEW.title = 'boom mid-batch'
         BEGIN
             SELECT RAISE(ABORT, 'mid-batch transient io error');
         END;",
    )
    .unwrap();
    let err = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![
                    OutboxEntry {
                        idem_key: "laptop-2-c15ok00000000001".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Create(TaskCreateRequest {
                            title: "committed before boom".into(),
                            kind: TaskKind::Report,
                            ..Default::default()
                        }),
                    },
                    OutboxEntry {
                        idem_key: "laptop-2-c15boom000000001".into(),
                        created_by: "lead@laptop-2".into(),
                        created_at: t,
                        action: OutboxAction::Create(TaskCreateRequest {
                            title: "boom mid-batch".into(),
                            kind: TaskKind::Report,
                            ..Default::default()
                        }),
                    },
                ],
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("mid-batch transient io error"),
        "{err:#}"
    );
    raw.execute_batch("DROP TRIGGER fail_second_entry;")
        .unwrap();

    let committed = hub_store
        .get_task_applied("laptop-2-c15ok00000000001")
        .unwrap()
        .expect("entry 1 committed in its own tx");
    let announced: Vec<String> = events
        .changed
        .lock()
        .unwrap()
        .iter()
        .filter(|ev| ev.what == CHANGED_TASKS)
        .map(|ev| ev.id.clone())
        .collect();
    assert!(
        announced.contains(&committed.item_id),
        "C15: expected CHANGED_TASKS for already-committed {}, got {announced:?}",
        committed.item_id
    );
}
