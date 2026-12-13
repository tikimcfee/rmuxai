use std::collections::BTreeMap;

use serde_json::Value;

use crate::gotime::Time;
use crate::sqlite::Store;
use crate::task_items::TaskUpdateConflictError;
use crate::task_outbox::{
    LegacyImportInput, LegacyVoteInsert, OUTBOX_ACK_APPLIED, OUTBOX_ACK_REFUSED,
    OutboxApplyStoreOutcome, OutboxCreateReportInput, OutboxNoteInput, OutboxVoteInput,
    TaskOutboxCounts, TaskOutboxNotFoundError, enqueue_legacy_rows_tx, is_outbox_validation_error,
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
fn enqueue_legacy_rows_is_noop_without_legacy_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("raw.db");
    let conn = rusqlite::Connection::open(&db).unwrap();
    let n = enqueue_legacy_rows_tx(&conn).unwrap();
    assert_eq!(n, 0);
}

#[test]
fn enqueue_legacy_rows_reads_friction_votes_and_findings_with_own_sql() {
    let (_dir, s) = test_store();
    // Seed legacy friction, friction_votes, and findings directly via SQL (not
    // relying on deleted modules), including a duplicate whose target has a
    // higher id so we prove non-duplicates enqueue first and duplicate_of maps
    // to the target uid.
    s.in_tx(|tx| {
        tx.execute_batch(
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
            INSERT INTO friction (
                id, uid, host, filed_by, parent, cwd, build, created_at, updated_at,
                kind, summary, detail, command, status, resolved_by, resolved_at,
                resolution, practice_path, duplicate_of
            ) VALUES (
                1, 'laptop-2-dup001', 'laptop-2', 'helper', 'lead', '/repo', 'abc',
                '2026-12-01T10:00:00.000Z', '2026-12-01T11:00:00.000Z',
                'bug', 'duplicate report', 'more info', '', 'duplicate',
                'lead', '2026-12-01T11:00:00.000Z', 'same as #2', '', 2
            );
            INSERT INTO friction (
                id, uid, host, filed_by, parent, cwd, build, created_at, updated_at,
                kind, summary, detail, command, status, accepted_by, accepted_at,
                accept_note, practice_path, duplicate_of
            ) VALUES (
                2, 'laptop-2-orig02', 'laptop-2', 'lead', '', '/repo', 'abc',
                '2026-12-02T10:00:00.000Z', '2026-12-02T10:30:00.000Z',
                'missing', 'original report', 'body', '{\"args\":[\"wait\"],\"exit_code\":1}', 'accepted',
                'worker', '2026-12-02T10:30:00.000Z', 'on it', 'rules/30.md', NULL
            );
            INSERT INTO friction_votes (
                id, friction_id, uid, host, voter, parent, build, created_at, note, command
            ) VALUES (
                1, 2, 'laptop-2-vote01', 'laptop-2', 'tester', '', 'abc',
                '2026-12-02T12:00:00.000Z', 'hit it too', ''
            );
            INSERT INTO findings (
                id, uid, host, dream_id, filed_by, project, kind, summary, detail,
                citations, status, owner, created_at, updated_at, resolved_by,
                resolved_at, resolution, duplicate_of
            ) VALUES (
                5, 'laptop-2-f00005', 'laptop-2', 7, 'dream-1', 'rmuxai', 'stale-doc',
                'stale readme', 'line 10', '[\"doc:README.md\"]', 'fixed', 'lead',
                '2026-12-03T09:00:00.000Z', '2026-12-04T09:00:00.000Z',
                'lead', '2026-12-04T09:00:00.000Z', 'updated readme', 0
            );",
        )?;
        let n = enqueue_legacy_rows_tx(tx)?;
        assert_eq!(n, 3);
        // Re-running in the same tx is a no-op because idem_key is unique.
        let n2 = enqueue_legacy_rows_tx(tx)?;
        assert_eq!(n2, 0);
        Ok(())
    })
    .unwrap();

    let rows = s.list_pending_task_outbox().unwrap();
    assert_eq!(rows.len(), 3);
    // Original friction (#2) precedes duplicate (#1), then finding (#5).
    assert_eq!(rows[0].idem_key, "friction:laptop-2-orig02");
    assert_eq!(rows[1].idem_key, "friction:laptop-2-dup001");
    assert_eq!(rows[2].idem_key, "finding:laptop-2-f00005");

    let a0: Value = serde_json::from_str(&rows[0].action).unwrap();
    assert_eq!(a0["op"], "import_legacy");
    assert_eq!(a0["source"], "friction");
    assert_eq!(a0["number"], 2);
    assert_eq!(a0["owner"], "worker");
    assert_eq!(a0["meta"]["kind"], "missing");
    assert_eq!(a0["meta"]["practice_path"], "rules/30.md");
    assert_eq!(a0["votes"].as_array().unwrap().len(), 1);
    assert_eq!(a0["votes"][0]["voter"], "tester@laptop-2");

    let a1: Value = serde_json::from_str(&rows[1].action).unwrap();
    assert_eq!(a1["duplicate_of"], "laptop-2-orig02");

    let a2: Value = serde_json::from_str(&rows[2].action).unwrap();
    assert_eq!(a2["source"], "finding");
    assert_eq!(a2["meta"]["project"], "rmuxai");
    assert_eq!(a2["meta"]["dream_id"], "7");
}

#[test]
fn hub_outbox_apply_vote_import_and_replay_idempotency() {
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

    // Legacy import + atomic duplicate link + S3 version bump + vote count rollup.
    let imp_orig = LegacyImportInput {
        store_host: "hub".into(),
        idem_key: "friction:laptop-2-orig".into(),
        applied_by_host: "laptop-2".into(),
        legacy_ref: "friction:laptop-2#10".into(),
        duplicate_of_idem_key: None,
        title: "orig".into(),
        body: String::new(),
        state: "open".into(),
        outcome: String::new(),
        resolution: String::new(),
        source: "rmuxai".into(),
        owner: String::new(),
        claim_host: String::new(),
        claim_agent: String::new(),
        claimed_at: None,
        error_signature: String::new(),
        origin_host: "laptop-2".into(),
        created_by: "lead@laptop-2".into(),
        created_at: t1,
        updated_at: t1,
        closed_at: None,
        import_note_author: "lead@laptop-2".into(),
        import_note_body: "imported".into(),
        import_note_meta: BTreeMap::from([("kind".into(), Value::String("bug".into()))]),
        votes: vec![LegacyVoteInsert {
            author: "a@laptop-2".into(),
            body: "v1".into(),
            meta: BTreeMap::new(),
            created_at: t1,
        }],
    };
    let (OutboxApplyStoreOutcome::Applied { item_id: orig_id }, linked0) =
        s.apply_outbox_import_legacy(&imp_orig).unwrap()
    else {
        panic!("expected Applied");
    };
    assert!(linked0.is_none());
    assert_eq!(s.get_task_item(&orig_id).unwrap().unwrap().version, 1);

    // Importing a duplicate whose target hasn't been imported refuses cleanly
    // with OutboxValidationError and creates no orphan item (O6).
    let imp_missing_dup = LegacyImportInput {
        idem_key: "friction:laptop-2-missing-dup".into(),
        legacy_ref: "friction:laptop-2#12".into(),
        duplicate_of_idem_key: Some("friction:does-not-exist".into()),
        title: "orphan dup".into(),
        state: "done".into(),
        outcome: "duplicate".into(),
        resolution: "dup".into(),
        closed_at: Some(t1),
        votes: Vec::new(),
        ..imp_orig.clone()
    };
    let missing_err = s.apply_outbox_import_legacy(&imp_missing_dup).unwrap_err();
    assert!(is_outbox_validation_error(&missing_err), "{missing_err:#}");
    assert!(
        s.find_item_id_by_legacy_ref("friction:laptop-2#12")
            .unwrap()
            .is_none(),
        "refused duplicate import must not insert an orphan row"
    );

    let imp_dup = LegacyImportInput {
        idem_key: "friction:laptop-2-dup".into(),
        legacy_ref: "friction:laptop-2#11".into(),
        duplicate_of_idem_key: Some("friction:laptop-2-orig".into()),
        title: "dup".into(),
        state: "done".into(),
        outcome: "duplicate".into(),
        resolution: "same as #10".into(),
        closed_at: Some(t1),
        votes: vec![LegacyVoteInsert {
            author: "b@laptop-2".into(),
            body: "v2".into(),
            meta: BTreeMap::new(),
            created_at: t1,
        }],
        ..imp_orig.clone()
    };
    let (OutboxApplyStoreOutcome::Applied { item_id: dup_id }, linked) =
        s.apply_outbox_import_legacy(&imp_dup).unwrap()
    else {
        panic!("expected Applied");
    };
    assert_eq!(linked.as_deref(), Some(orig_id.as_str()));
    // Both ends bumped version when the duplicate link was attached (S3).
    assert_eq!(s.get_task_item(&orig_id).unwrap().unwrap().version, 2);
    assert_eq!(s.get_task_item(&dup_id).unwrap().unwrap().version, 2);

    // Bump orig once more so dup (v2) and orig (v3) have distinct versions, then
    // prove F6: `--if-version` on a vote against the duplicate checks the
    // duplicate's own version (v2), NOT the original's version (v3).
    s.in_tx(|tx| crate::task_items::bump_item_tx(tx, &orig_id, t1))
        .unwrap();
    assert_eq!(s.get_task_item(&orig_id).unwrap().unwrap().version, 3);
    let wrong_ver = s
        .record_report_vote(&OutboxVoteInput {
            target_id: dup_id.clone(),
            voter: "c@laptop-2".into(),
            note: "wrong ver".into(),
            error_signature: String::new(),
            expected_version: Some(3),
            idem_key: None,
            applied_by_host: "laptop-2".into(),
            created_at: Some(t1),
        })
        .unwrap_err();
    let conflict = wrong_ver.downcast_ref::<TaskUpdateConflictError>().unwrap();
    assert_eq!(conflict.id, dup_id);
    assert_eq!(conflict.expected, 3);
    assert_eq!(conflict.actual, Some(2));

    // Voting on the duplicate with its own version (v2) succeeds and redirects to the original.
    let v_dup = s
        .record_report_vote(&OutboxVoteInput {
            target_id: dup_id.clone(),
            voter: "c@laptop-2".into(),
            note: "via dup".into(),
            error_signature: String::new(),
            expected_version: Some(2),
            idem_key: None,
            applied_by_host: "laptop-2".into(),
            created_at: Some(t1),
        })
        .unwrap();
    assert!(
        matches!(v_dup, OutboxApplyStoreOutcome::Applied { ref item_id } if item_id == &orig_id)
    );

    // Effective vote count on orig = 1 own + 1 redirected + (1 dup vote + 1 dup filing) = 4.
    let counts = s.list_report_vote_counts().unwrap();
    assert_eq!(counts.get(&orig_id).copied(), Some(4));

    // Replaying with a different idem_key but same legacy_ref from the same host deduplicates.
    let mut imp_same_ref = imp_orig.clone();
    imp_same_ref.idem_key = "friction:different-key".into();
    let (replay_ref, _) = s.apply_outbox_import_legacy(&imp_same_ref).unwrap();
    assert!(matches!(
        replay_ref,
        OutboxApplyStoreOutcome::AlreadyApplied { ref item_id, .. } if item_id == &orig_id
    ));
    // Replaying the same legacy_ref from a DIFFERENT host is refused (O1).
    let mut imp_other_host = imp_orig;
    imp_other_host.idem_key = "friction:other-host-key".into();
    imp_other_host.applied_by_host = "other-host".into();
    let other_err = s.apply_outbox_import_legacy(&imp_other_host).unwrap_err();
    assert!(is_outbox_validation_error(&other_err), "{other_err:#}");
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
fn legacy_requeue_target_resolution_and_import_only_owner_check() {
    let (_dir, s) = test_store();
    let t1 = Time::date_utc(2026, 12, 11, 9, 0, 0, 0);

    // C7: Original imported under a fresh requeue key (not `friction:<uid>`).
    // Its import note records `legacy_source` and `legacy_uid`, so both
    // natural-key recording and import-note fallback resolve its duplicates.
    let mut orig_meta = BTreeMap::new();
    orig_meta.insert("legacy_source".into(), serde_json::json!("friction"));
    orig_meta.insert("legacy_uid".into(), serde_json::json!("uid-c7-orig"));
    let (orig_out, orig_link) = s
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "laptop-2-requeue00000001".into(),
            applied_by_host: "laptop-2".into(),
            legacy_ref: "friction:laptop-2#10".into(),
            duplicate_of_idem_key: None,
            title: "requeued orig".into(),
            body: String::new(),
            state: "open".into(),
            outcome: String::new(),
            resolution: String::new(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "laptop-2".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t1,
            updated_at: t1,
            closed_at: None,
            import_note_author: "lead@laptop-2".into(),
            import_note_body: "imported".into(),
            import_note_meta: orig_meta,
            votes: vec![],
        })
        .unwrap();
    let OutboxApplyStoreOutcome::Applied { item_id: orig_id } = orig_out else {
        panic!("expected Applied, got {orig_out:?}");
    };
    assert!(orig_link.is_none());

    // Duplicate (also requeued under a fresh key) resolves `friction:uid-c7-orig`
    // and links to `orig_id`, bumping both ends.
    let mut dup_meta = BTreeMap::new();
    dup_meta.insert("legacy_source".into(), serde_json::json!("friction"));
    dup_meta.insert("legacy_uid".into(), serde_json::json!("uid-c7-dup"));
    let (dup_out, dup_link) = s
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "laptop-2-requeue00000002".into(),
            applied_by_host: "laptop-2".into(),
            legacy_ref: "friction:laptop-2#11".into(),
            duplicate_of_idem_key: Some("friction:uid-c7-orig".into()),
            title: "requeued dup".into(),
            body: String::new(),
            state: "done".into(),
            outcome: "duplicate".into(),
            resolution: "dup".into(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "laptop-2".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t1,
            updated_at: t1,
            closed_at: Some(t1),
            import_note_author: "lead@laptop-2".into(),
            import_note_body: "imported".into(),
            import_note_meta: dup_meta,
            votes: vec![],
        })
        .unwrap();
    let OutboxApplyStoreOutcome::Applied { item_id: dup_id } = dup_out else {
        panic!("expected Applied, got {dup_out:?}");
    };
    assert_eq!(dup_link.as_deref(), Some(orig_id.as_str()));
    let links = s.list_task_links(&dup_id).unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].report_id, orig_id);

    // C14: A vote from ANOTHER host on a migrated/pre-applied_by_host legacy
    // item (where the original import row has empty `applied_by_host = ''`)
    // must NOT hijack the import owner check when the original host re-imports
    // the same `legacy_ref` under a new key.
    let (pre_o1_out, _) = s
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "friction:pre-o1-orig".into(),
            applied_by_host: String::new(),
            legacy_ref: "friction:laptop-2#12".into(),
            duplicate_of_idem_key: None,
            title: "pre-o1 imported orig".into(),
            body: String::new(),
            state: "open".into(),
            outcome: String::new(),
            resolution: String::new(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "laptop-2".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t1,
            updated_at: t1,
            closed_at: None,
            import_note_author: "lead@laptop-2".into(),
            import_note_body: "imported".into(),
            import_note_meta: BTreeMap::new(),
            votes: vec![],
        })
        .unwrap();
    let OutboxApplyStoreOutcome::Applied { item_id: pre_o1_id } = pre_o1_out else {
        panic!("expected Applied, got {pre_o1_out:?}");
    };
    s.record_report_vote(&OutboxVoteInput {
        target_id: pre_o1_id.clone(),
        voter: "dev@workstation".into(),
        note: "me too".into(),
        error_signature: String::new(),
        expected_version: None,
        idem_key: Some("workstation-vote-c14".into()),
        applied_by_host: "workstation".into(),
        created_at: Some(t1),
    })
    .unwrap();
    let (re_out, _) = s
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "laptop-2-requeue00000003".into(),
            applied_by_host: "laptop-2".into(),
            legacy_ref: "friction:laptop-2#12".into(),
            duplicate_of_idem_key: None,
            title: "pre-o1 imported orig".into(),
            body: String::new(),
            state: "open".into(),
            outcome: String::new(),
            resolution: String::new(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "laptop-2".into(),
            created_by: "lead@laptop-2".into(),
            created_at: t1,
            updated_at: t1,
            closed_at: None,
            import_note_author: "lead@laptop-2".into(),
            import_note_body: "imported".into(),
            import_note_meta: BTreeMap::new(),
            votes: vec![],
        })
        .unwrap();
    assert!(
        matches!(re_out, OutboxApplyStoreOutcome::AlreadyApplied { ref item_id, .. } if item_id == &pre_o1_id),
        "expected AlreadyApplied for original host even after another host voted, got {re_out:?}"
    );
}
