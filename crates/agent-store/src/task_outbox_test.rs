use crate::gotime::Time;
use crate::sqlite::Store;
use crate::task_items::TaskUpdateConflictError;
use crate::task_outbox::{
    OUTBOX_ACK_APPLIED, OUTBOX_ACK_REFUSED, OutboxApplyStoreOutcome, OutboxCreateReportInput,
    OutboxNoteInput, OutboxVoteInput, TaskOutboxCounts, TaskOutboxNotFoundError,
    is_outbox_validation_error,
};

fn test_store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("rmuxai.db");
    let s = Store::open(&db).unwrap();
    (dir, s)
}

#[test]
fn outbox_append_list_ack_and_counts() {
    let (_dir, s) = test_store();
    assert_eq!(s.count_task_outbox().unwrap(), TaskOutboxCounts::default());
    assert!(s.list_pending_task_outbox().unwrap().is_empty());

    let t1 = Time::date_utc(2026, 12, 10, 12, 0, 0, 0);
    let seq1 = s
        .append_task_outbox(
            "laptop-2-0123456789abcdef",
            r#"{"op":"create","title":"first","kind":"report"}"#,
            "lead@laptop-2",
            &t1,
        )
        .unwrap();
    let seq2 = s
        .append_task_outbox(
            "laptop-2-fedcba9876543210",
            r#"{"op":"note","id":"hub-t1","note":"hello"}"#,
            "lead@laptop-2",
            &t1,
        )
        .unwrap();
    assert!(seq2 > seq1);

    // Duplicate idem_key is rejected by UNIQUE constraint.
    assert!(
        s.append_task_outbox(
            "laptop-2-0123456789abcdef",
            r#"{"op":"create","title":"dup","kind":"report"}"#,
            "lead@laptop-2",
            &t1,
        )
        .is_err()
    );

    let pending = s.list_pending_task_outbox().unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].seq, seq1);
    assert_eq!(pending[1].seq, seq2);
    assert_eq!(
        s.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 2,
            refused: 0
        }
    );

    s.ack_task_outbox(seq1, OUTBOX_ACK_APPLIED, "hub-t1", "created hub-t1", &t1)
        .unwrap();
    s.ack_task_outbox(seq2, OUTBOX_ACK_REFUSED, "", "task not found", &t1)
        .unwrap();
    // Append-only: re-acking is a no-op and preserves the original ack.
    s.ack_task_outbox(seq2, OUTBOX_ACK_APPLIED, "hub-t9", "", &t1)
        .unwrap();

    assert!(s.list_pending_task_outbox().unwrap().is_empty());
    assert_eq!(
        s.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 0,
            refused: 1
        }
    );
    let shown = s.list_task_outbox_waiting_and_refused().unwrap();
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].entry.seq, seq2);
    let ack = shown[0].ack.as_ref().unwrap();
    assert_eq!(ack.outcome, OUTBOX_ACK_REFUSED);
    assert_eq!(ack.detail, "task not found");
}

#[test]
fn hub_outbox_apply_vote_and_replay_idempotency() {
    let (_dir, s) = test_store();
    let t1 = Time::date_utc(2026, 12, 10, 12, 0, 0, 0);

    // Create report via outbox.
    let c_in = OutboxCreateReportInput {
        store_host: "hub".into(),
        idem_key: "laptop-2-0000000000000001".into(),
        applied_by_host: "laptop-2".into(),
        title: "queued report".into(),
        body: "details".into(),
        source: "rmuxai".into(),
        owner: String::new(),
        claim_host: String::new(),
        claim_agent: String::new(),
        assigned_by: String::new(),
        priority: 2,
        created_by: "lead@laptop-2".into(),
        created_at: t1,
        error_signature: r#"{"args":["status"],"exit_code":1}"#.into(),
        origin_host: "laptop-2".into(),
    };
    let res1 = s.apply_outbox_create_report(&c_in).unwrap();
    let OutboxApplyStoreOutcome::Applied { item_id } = res1 else {
        panic!("expected Applied");
    };
    assert_eq!(item_id, "hub-t1");
    // Replay from the same host returns AlreadyApplied with the same item_id.
    let res2 = s.apply_outbox_create_report(&c_in).unwrap();
    assert!(matches!(
        res2,
        OutboxApplyStoreOutcome::AlreadyApplied { item_id: ref id, .. } if id == "hub-t1"
    ));
    // Replay from a different host is refused with OutboxValidationError (O1).
    let mut c_other = c_in.clone();
    c_other.applied_by_host = "other-host".into();
    let cross_err = s.apply_outbox_create_report(&c_other).unwrap_err();
    assert!(is_outbox_validation_error(&cross_err), "{cross_err:#}");

    // Vote on hub-t1 succeeds without bumping version; wrong expected_version fails.
    let err = s
        .record_report_vote(&OutboxVoteInput {
            target_id: "hub-t1".into(),
            voter: "lead@laptop-2".into(),
            note: "me too".into(),
            error_signature: String::new(),
            expected_version: Some(99),
            idem_key: None,
            applied_by_host: "laptop-2".into(),
            created_at: Some(t1),
        })
        .unwrap_err();
    let conflict = err.downcast_ref::<TaskUpdateConflictError>().unwrap();
    assert_eq!(conflict.expected, 99);
    assert_eq!(conflict.actual, Some(1));

    let v_res = s
        .record_report_vote(&OutboxVoteInput {
            target_id: "hub-t1".into(),
            voter: "lead@laptop-2".into(),
            note: "me too".into(),
            error_signature: String::new(),
            expected_version: Some(1),
            idem_key: Some("laptop-2-0000000000000002".into()),
            applied_by_host: "laptop-2".into(),
            created_at: Some(t1),
        })
        .unwrap();
    assert!(
        matches!(v_res, OutboxApplyStoreOutcome::Applied { ref item_id } if item_id == "hub-t1")
    );
    assert_eq!(s.get_task_item("hub-t1").unwrap().unwrap().version, 1);

    // Note on missing item returns typed not-found error.
    let nf = s
        .apply_outbox_note(&OutboxNoteInput {
            idem_key: "laptop-2-0000000000000003".into(),
            applied_by_host: "laptop-2".into(),
            target_id: "hub-t999".into(),
            author: "lead@laptop-2".into(),
            note: "hi".into(),
            created_at: t1,
        })
        .unwrap_err();
    assert!(nf.downcast_ref::<TaskOutboxNotFoundError>().is_some());
}

#[test]
fn requeue_task_outbox_clears_refused_count_and_stays_append_only() {
    let (_dir, s) = test_store();
    let t1 = Time::date_utc(2026, 12, 10, 12, 0, 0, 0);
    let seq1 = s
        .append_task_outbox(
            "laptop-2-0000000000000001",
            r#"{"op":"vote","id":"hub-t1","note":"retry me"}"#,
            "lead@laptop-2",
            &t1,
        )
        .unwrap();
    // Waiting entry cannot be requeued.
    assert!(
        s.requeue_task_outbox(seq1, "laptop-2-0000000000000002", &t1)
            .is_err()
    );

    s.ack_task_outbox(seq1, OUTBOX_ACK_REFUSED, "", "task not found", &t1)
        .unwrap();
    assert_eq!(
        s.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 0,
            refused: 1
        }
    );

    // Requeue appends a new waiting row pointing to seq1 and clears refused count.
    let req = s
        .requeue_task_outbox(seq1, "laptop-2-0000000000000002", &t1)
        .unwrap();
    assert_eq!(req.seq, seq1 + 1);
    assert_eq!(req.requeue_of, seq1);
    assert_eq!(req.idem_key, "laptop-2-0000000000000002");
    assert_eq!(req.created_by, "lead@laptop-2");
    assert_eq!(
        s.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 1,
            refused: 0
        }
    );
    let shown = s.list_task_outbox_waiting_and_refused().unwrap();
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].entry.seq, req.seq);
    assert!(shown[0].ack.is_none());

    // Requeuing the same refused seq twice is refused.
    assert!(
        s.requeue_task_outbox(seq1, "laptop-2-0000000000000003", &t1)
            .is_err()
    );

    // Once the requeued entry is applied, both counts drop to zero.
    s.ack_task_outbox(req.seq, OUTBOX_ACK_APPLIED, "hub-t1", "voted", &t1)
        .unwrap();
    assert_eq!(
        s.count_task_outbox().unwrap(),
        TaskOutboxCounts {
            waiting: 0,
            refused: 0
        }
    );
    assert!(s.list_task_outbox_waiting_and_refused().unwrap().is_empty());
}

#[test]
fn historical_applied_import_legacy_outbox_row_is_harmless_across_reads_and_requeue() {
    let (_dir, s) = test_store();
    let t1 = Time::date_utc(2026, 12, 10, 12, 0, 0, 0);
    let seq = s
        .append_task_outbox(
            "hub-legacy0000000001",
            r#"{"op":"import_legacy","legacy_ref":"friction:hub#1","title":"historical friction","kind":"report"}"#,
            "migration@hub",
            &t1,
        )
        .unwrap();
    s.ack_task_outbox(seq, OUTBOX_ACK_APPLIED, "hub-t1", "imported", &t1)
        .unwrap();

    assert!(s.list_pending_task_outbox().unwrap().is_empty());
    assert!(s.list_task_outbox_waiting_and_refused().unwrap().is_empty());
    assert_eq!(s.count_task_outbox().unwrap(), TaskOutboxCounts::default());

    let err = s
        .requeue_task_outbox(seq, "hub-legacy0000000002", &t1)
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("already applied"),
        "expected already-applied refusal, got: {err:#}"
    );
}
