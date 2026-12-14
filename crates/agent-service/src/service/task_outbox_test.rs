use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;

use agent_base::config::Config;
use agent_bus::{
    CHANGED_TASKS, ChangedEvent, OutboxAction, OutboxApplyRequest, OutboxEntry, OutboxOutcome,
    StatusEvent, TaskAction, TaskCreateRequest, TaskKind, TaskNoteKind, TaskReply, TaskRequest,
    TaskVoteRequest, Time as BusTime,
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
fn service_outbox_enforces_o1_host_scoped_replay_o2_transient_errors_and_o7_actor() {
    let (hub_dir, _hub_store, mut svc) = new_hub();
    let events = RecordingEvents::default();
    svc.set_event_publisher(Some(Box::new(events.clone())));
    let host_a = TaskCaller::local("laptop-2", "bus", None);
    let host_b = TaskCaller::local("other-host", "bus", None);
    let t = BusTime::date_utc(2026, 12, 11, 8, 0, 0, 0);

    // O1: applied idem_key replays as AlreadyApplied for the same host, and is
    // refused with "already applied by host" when replayed by a different host.
    let o1_entry = OutboxEntry {
        idem_key: "laptop-2-o1replay00000001".into(),
        created_by: "lead@laptop-2".into(),
        created_at: t,
        action: OutboxAction::Create(TaskCreateRequest {
            title: "host-scoped replay target".into(),
            kind: TaskKind::Report,
            ..Default::default()
        }),
    };
    let TaskReply::OutboxApplied(first) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![o1_entry.clone()],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(first[0].outcome, OutboxOutcome::Applied);

    let TaskReply::OutboxApplied(same_host_replay) = svc
        .tasks(
            &host_a,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![o1_entry.clone()],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(same_host_replay[0].outcome, OutboxOutcome::AlreadyApplied);
    assert_eq!(same_host_replay[0].item_id, first[0].item_id);

    let TaskReply::OutboxApplied(foreign_replay) = svc
        .tasks(
            &host_b,
            TaskRequest::new(TaskAction::OutboxApply(OutboxApplyRequest {
                entries: vec![o1_entry],
            })),
        )
        .unwrap()
    else {
        panic!("expected OutboxApplied");
    };
    assert_eq!(foreign_replay[0].outcome, OutboxOutcome::Refused);
    assert!(
        foreign_replay[0].detail.contains("already applied by host"),
        "expected foreign-host refusal, got {:?}",
        foreign_replay[0]
    );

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
