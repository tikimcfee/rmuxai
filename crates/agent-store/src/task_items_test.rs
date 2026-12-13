use std::sync::{Arc, Barrier};

use rusqlite::Connection;

use crate::task_items::*;
use crate::tree_test::{new_test_store, temp_dir};
use crate::{Store, Task, Time, open_read_only};

#[test]
fn hyphenated_host_id_parsing() {
    assert_eq!(parse_task_id("hub-t1").unwrap(), ("hub", 1));
    assert_eq!(parse_task_id("Mac-Studio-t14").unwrap(), ("Mac-Studio", 14));
    assert_eq!(
        parse_task_id("workstation-east-2-t99").unwrap(),
        ("workstation-east-2", 99)
    );
    // Parsed from the right: even a hostname containing "-t1" splits on the last "-t".
    assert_eq!(parse_task_id("host-t1-t2").unwrap(), ("host-t1", 2));

    assert_eq!(
        parse_decision_id("Mac-Studio-d7").unwrap(),
        ("Mac-Studio", 7)
    );
    assert_eq!(parse_decision_id("box-d1-d22").unwrap(), ("box-d1", 22));

    for bad in [
        "",
        "t1",
        "-t1",
        "hub-t",
        "hub-t0",
        "hub-t01",
        "hub-t-1",
        "hub-t+1",
        "hub-tabc",
        "hub-d1",
        "bad host-t1",
        "hub.local-t1",
    ] {
        assert!(parse_task_id(bad).is_err(), "accepted bad task id {bad:?}");
    }
    for bad in ["", "d1", "-d1", "hub-d0", "hub-d01", "hub-t1"] {
        assert!(
            parse_decision_id(bad).is_err(),
            "accepted bad decision id {bad:?}"
        );
    }
}

#[test]
fn legacy_tasks_table_untouched() {
    let (s, _, _dir) = new_test_store();
    let now = Time::date_utc(2026, 12, 4, 12, 0, 0, 0);
    s.set_task(&Task {
        name: "review".into(),
        content: "review prompt".into(),
        source_file: "tasks/review.md".into(),
        created_at: now,
    })
    .unwrap();

    let item = s
        .create_task_item(
            "Mac-Studio",
            &NewTaskItem {
                title: "Track fleet task".into(),
                priority: 2,
                created_by: "lead@Mac-Studio".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(item.id, "Mac-Studio-t1");

    let legacy = s.get_task("review").unwrap().unwrap();
    assert_eq!(legacy.content, "review prompt");
    assert_eq!(s.list_tasks().unwrap().len(), 1);
}

#[test]
fn two_thread_cas_claim_exactly_one_wins() {
    let (s, path, _dir) = new_test_store();
    let t1 = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Race without explicit version".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let t2 = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Race with explicit version".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    drop(s);

    for (task_id, expected_ver) in [(t1.id, None), (t2.id, Some(1))] {
        let barrier = Arc::new(Barrier::new(2));
        let results: Vec<_> = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for worker in ["worker-a", "worker-b"] {
                let b = Arc::clone(&barrier);
                let p = path.clone();
                let id = task_id.clone();
                handles.push(scope.spawn(move || {
                    let store = Store::open(&p).unwrap();
                    let owner = format!("{worker}@laptop");
                    b.wait();
                    store.claim_task_item(
                        &id,
                        &owner,
                        "laptop",
                        worker,
                        "",
                        true,
                        false,
                        expected_ver,
                        &owner,
                    )
                }));
            }
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let wins: Vec<_> = results.iter().filter(|r| r.is_ok()).collect();
        let losses: Vec<_> = results.iter().filter(|r| r.is_err()).collect();
        assert_eq!(wins.len(), 1, "expected exactly 1 winner, got {results:?}");
        assert_eq!(losses.len(), 1, "expected exactly 1 loser, got {results:?}");

        let won = wins[0].as_ref().unwrap();
        assert_eq!(won.state, "in_progress");
        assert_eq!(won.version, 2);
        assert!(won.owner == "worker-a@laptop" || won.owner == "worker-b@laptop");
    }
}

#[test]
fn dep_cycle_and_parent_cycle_rejected() {
    let (s, _, _dir) = new_test_store();
    let mk = |title: &str| {
        s.create_task_item(
            "hub",
            &NewTaskItem {
                title: title.into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let a = mk("A");
    let b = mk("B");
    let c = mk("C");

    // Self-dependency rejected.
    let err = s
        .mutate_task_item(&a.id, None, |ctx| add_dep_tx(ctx.tx, &a.id, &a.id, ctx.now))
        .unwrap_err();
    assert!(err.to_string().contains("itself"), "{err:#}");

    // A -> B -> C allowed.
    s.mutate_task_item(&a.id, None, |ctx| add_dep_tx(ctx.tx, &a.id, &b.id, ctx.now))
        .unwrap();
    s.mutate_task_item(&b.id, None, |ctx| add_dep_tx(ctx.tx, &b.id, &c.id, ctx.now))
        .unwrap();

    // Direct 2-cycle B -> A rejected.
    let err = s
        .mutate_task_item(&b.id, None, |ctx| add_dep_tx(ctx.tx, &b.id, &a.id, ctx.now))
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err:#}");

    // 3-cycle C -> A rejected.
    let err = s
        .mutate_task_item(&c.id, None, |ctx| add_dep_tx(ctx.tx, &c.id, &a.id, ctx.now))
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err:#}");

    // Parent cycle: B.parent = A, C.parent = B, then A.parent = C rejected.
    s.mutate_task_item(&b.id, None, |ctx| {
        check_parent_acyclic_tx(ctx.tx, &b.id, &a.id)?;
        ctx.item.parent_id = a.id.clone();
        Ok(())
    })
    .unwrap();
    s.mutate_task_item(&c.id, None, |ctx| {
        check_parent_acyclic_tx(ctx.tx, &c.id, &b.id)?;
        ctx.item.parent_id = b.id.clone();
        Ok(())
    })
    .unwrap();
    let err = s
        .mutate_task_item(&a.id, None, |ctx| {
            check_parent_acyclic_tx(ctx.tx, &a.id, &c.id)?;
            ctx.item.parent_id = c.id.clone();
            Ok(())
        })
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err:#}");
}

#[test]
fn two_refs_atomic_single_head_per_source() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Attach refs".into(),
                source: "rmuxai".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let sha1 = "1111111111111111111111111111111111111111";
    let sha2 = "2222222222222222222222222222222222222222";
    let sha3 = "3333333333333333333333333333333333333333";

    s.mutate_task_item(&item.id, None, |ctx| {
        attach_ref_tx(
            ctx.tx,
            &item.id,
            &NewTaskRef {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha1.into(),
                subject: "first".into(),
                verified_on: "laptop".into(),
                published: false,
                source_url: String::new(),
            },
            ctx.now,
        )?;
        Ok(())
    })
    .unwrap();

    s.mutate_task_item(&item.id, None, |ctx| {
        attach_ref_tx(
            ctx.tx,
            &item.id,
            &NewTaskRef {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha2.into(),
                subject: "second".into(),
                verified_on: "laptop".into(),
                published: true,
                source_url: String::new(),
            },
            ctx.now,
        )?;
        attach_ref_tx(
            ctx.tx,
            &item.id,
            &NewTaskRef {
                source: "glyph3d-rs".into(),
                line: "feat".into(),
                revision: sha3.into(),
                subject: "other source".into(),
                verified_on: "laptop".into(),
                published: false,
                source_url: String::new(),
            },
            ctx.now,
        )?;
        Ok(())
    })
    .unwrap();

    let detail = s.get_task_detail(&item.id).unwrap().unwrap();
    assert_eq!(detail.refs.len(), 3);
    let rmuxai_heads: Vec<_> = detail
        .refs
        .iter()
        .filter(|r| r.source == "rmuxai" && r.is_head)
        .collect();
    assert_eq!(rmuxai_heads.len(), 1);
    assert_eq!(rmuxai_heads[0].revision, sha2);

    let first_ref = detail.refs.iter().find(|r| r.revision == sha1).unwrap();
    assert!(!first_ref.is_head);

    let other_heads: Vec<_> = detail
        .refs
        .iter()
        .filter(|r| r.source == "glyph3d-rs" && r.is_head)
        .collect();
    assert_eq!(other_heads.len(), 1);
    assert_eq!(other_heads[0].revision, sha3);
}

#[test]
fn ready_queue_respects_blocking_decisions_and_deps() {
    let (s, _, _dir) = new_test_store();
    let mk = |title: &str, prio: i32, targets: Vec<&str>, deps: Vec<&str>| {
        s.create_task_item(
            "hub",
            &NewTaskItem {
                title: title.into(),
                priority: prio,
                target_hosts: targets.into_iter().map(String::from).collect(),
                depends_on: deps.into_iter().map(String::from).collect(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap()
    };

    let dep_open = mk("dep open", 2, vec![], vec![]);
    let dep_landed_with_target = mk("dep landed needs install", 2, vec!["laptop"], vec![]);
    let dep_landed_no_target = mk("dep landed no target", 2, vec![], vec![]);
    let dep_done = mk("dep done", 2, vec![], vec![]);

    for (id, st) in [
        (&dep_landed_with_target.id, "landed"),
        (&dep_landed_no_target.id, "landed"),
        (&dep_done.id, "done"),
    ] {
        s.mutate_task_item(id, None, |ctx| {
            ctx.item.state = st.into();
            Ok(())
        })
        .unwrap();
    }

    let t_nonblocking = mk("has non-blocking dec", 1, vec![], vec![&dep_done.id]);
    let t_blocking = mk("has blocking dec", 0, vec![], vec![]);
    let t_waiting_open_dep = mk("waits on open dep", 0, vec![], vec![&dep_open.id]);
    let t_waiting_install_dep = mk(
        "dep landed with target, not installed",
        2,
        vec![],
        vec![&dep_landed_with_target.id],
    );
    let t_dep_landed_ok = mk(
        "dep landed no target ok",
        2,
        vec![],
        vec![&dep_landed_no_target.id],
    );

    // Non-blocking decision does NOT exclude from ready queue.
    s.create_decision(
        "hub",
        &NewDecision {
            item_id: t_nonblocking.id.clone(),
            kind: "design".into(),
            blocking: false,
            question: "FYI?".into(),
            question_sha256: "aa".into(),
            needs: "relay".into(),
            asked_by: "lead@hub".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Blocking decision DOES exclude from ready queue until answered.
    let d_block = s
        .create_decision(
            "hub",
            &NewDecision {
                item_id: t_blocking.id.clone(),
                kind: "design".into(),
                blocking: true,
                question: "Block me?".into(),
                question_sha256: "bb".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let ready_ids = || -> Vec<String> {
        s.ready_task_items("", "")
            .unwrap()
            .into_iter()
            .map(|t| t.id)
            .collect()
    };

    let got = ready_ids();
    assert!(
        got.contains(&t_nonblocking.id),
        "non-blocking ready: {got:?}"
    );
    assert!(
        got.contains(&t_dep_landed_ok.id),
        "landed no-target dep ready: {got:?}"
    );
    assert!(got.contains(&dep_open.id), "dep_open ready: {got:?}");
    assert!(!got.contains(&t_blocking.id), "blocking excluded: {got:?}");
    assert!(
        !got.contains(&t_waiting_open_dep.id),
        "open dep excluded: {got:?}"
    );
    // A landed dependency is satisfied before its installs (friction #100).
    assert!(
        got.contains(&t_waiting_install_dep.id),
        "landed-with-target dep ready: {got:?}"
    );
    // Priority ordering: t_nonblocking (prio 1) comes before prio 2 items.
    assert_eq!(got[0], t_nonblocking.id);

    // Answering the blocking decision makes t_blocking ready (and prio 0 puts it first).
    s.answer_decision(
        &d_block.id,
        &DecisionAnswerUpdate {
            answer_verbatim: "Go ahead".into(),
            answered_by: "lead@hub".into(),
            answered_host: "hub".into(),
            proof_kind: "relayed".into(),
            relayed_msg_ref: "hub:1".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let after = ready_ids();
    assert_eq!(after[0], t_blocking.id);

    // And claimable: the claim's own dependency check agrees with the queue.
    let claim = |id: &str| {
        s.claim_task_item(
            id,
            "worker@hub",
            "hub",
            "worker",
            "",
            true,
            true,
            None,
            "worker@hub",
        )
    };
    claim(&t_waiting_install_dep.id).unwrap();
    // An open dependency still blocks a claim.
    let err = claim(&t_waiting_open_dep.id).unwrap_err();
    assert!(err.to_string().contains("unsatisfied dependenc"), "{err:#}");

    // Installing dep_landed_with_target keeps it satisfied.
    s.record_task_install(
        &dep_landed_with_target.id,
        "laptop",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "manual",
        "lead@hub",
        "hub",
    )
    .unwrap();
    let installed = s
        .get_task_item(&dep_landed_with_target.id)
        .unwrap()
        .unwrap();
    assert!(
        matches!(installed.state.as_str(), "landed" | "installed"),
        "{}",
        installed.state
    );
}

#[test]
fn schema_version_higher_refuses_writes_loudly() {
    let (s, path, _dir) = new_test_store();
    let future = TASK_STORE_SCHEMA_VERSION + 1;
    s.conn()
        .execute(
            "UPDATE task_meta SET value = ?1 WHERE key = 'schema_version'",
            [future.to_string()],
        )
        .unwrap();
    drop(s);

    // Re-opening does not overwrite a future schema_version, and writes refuse loudly
    // naming both the store version and binary version.
    let s = Store::open(&path).unwrap();
    let meta = s.task_meta("hub").unwrap();
    assert_eq!(meta.schema_version, future);

    let err = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "should fail".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains(&future.to_string()),
        "error should name store version: {msg}"
    );
    assert!(
        msg.contains(&TASK_STORE_SCHEMA_VERSION.to_string()),
        "error should name binary version: {msg}"
    );
}

#[test]
fn read_only_open_of_pre_task_store_succeeds() {
    let dir = temp_dir();
    let path = dir.path().join("rmuxai.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE agents (name TEXT PRIMARY KEY, session_name TEXT NOT NULL, backend TEXT NOT NULL, task_file TEXT, log_file TEXT, created_at TEXT NOT NULL, spawned_by TEXT);
         CREATE TABLE state (agent_name TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (agent_name, key));",
    )
    .unwrap();
    drop(db);

    let ro = open_read_only(&path).unwrap();
    assert_eq!(
        ro.task_meta("hub").unwrap().schema_version,
        TASK_STORE_SCHEMA_VERSION
    );
    assert!(ro.locate_task_or_decision("hub-t1").unwrap().is_none());
    assert!(ro.get_task_item("hub-t1").unwrap().is_none());
    assert!(
        ro.list_task_items(&TaskItemFilter::default())
            .unwrap()
            .is_empty()
    );
    assert!(ro.ready_task_items("", "").unwrap().is_empty());
    assert!(ro.get_task_detail("hub-t1").unwrap().is_none());
    assert!(
        ro.list_task_artifacts(&TaskArtifactFilter::default())
            .unwrap()
            .is_empty()
    );
    assert!(ro.get_decision("hub-d1").unwrap().is_none());
    assert!(
        ro.list_decisions(&DecisionFilter::default())
            .unwrap()
            .is_empty()
    );
    let snap = ro.export_task_snapshot("hub").unwrap();
    assert!(snap.items.is_empty());
    assert!(snap.decisions.is_empty());
}

#[test]
fn export_import_round_trip_keeps_ids_and_adds_prefix() {
    let (src, _, _dir1) = new_test_store();
    let parent = src
        .create_task_item(
            "hub-one",
            &NewTaskItem {
                title: "Epic".into(),
                source: "rmuxai".into(),
                priority: 1,
                created_by: "lead@hub-one".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let child = src
        .create_task_item(
            "hub-one",
            &NewTaskItem {
                title: "Child".into(),
                parent_id: parent.id.clone(),
                depends_on: vec![parent.id.clone()],
                source: "rmuxai".into(),
                priority: 2,
                created_by: "lead@hub-one".into(),
                ..Default::default()
            },
        )
        .unwrap();
    src.mutate_task_item(&child.id, None, |ctx| {
        attach_ref_tx(
            ctx.tx,
            &child.id,
            &NewTaskRef {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                subject: "init".into(),
                verified_on: "hub-one".into(),
                published: true,
                source_url: String::new(),
            },
            ctx.now,
        )?;
        add_artifact_tx(
            ctx.tx,
            &child.id,
            &NewTaskArtifact {
                kind: "line".into(),
                host: "hub-one".into(),
                ref_value: "feat".into(),
                created_by: "lead@hub-one".into(),
            },
            ctx.now,
        )?;
        Ok(())
    })
    .unwrap();
    let dec = src
        .create_decision(
            "hub-one",
            &NewDecision {
                item_id: parent.id.clone(),
                kind: "design".into(),
                blocking: false,
                question: "Approach?".into(),
                question_sha256: "cc".into(),
                needs: "relay".into(),
                asked_by: "lead@hub-one".into(),
                ..Default::default()
            },
        )
        .unwrap();
    src.add_decision_note(&dec.id, "lead@hub-one", "hub-one", "noted")
        .unwrap();

    let mut snap = src.export_task_snapshot("hub-one").unwrap();
    // Simulate a historical summary decision being imported too.
    snap.decisions[0].status = "answered".into();
    snap.decisions[0].answer_verbatim = "Decided option A".into();
    snap.decisions[0].answer_kind = "summary".into();
    snap.decisions[0].proof_kind = "relayed".into();

    let (dst, _, _dir2) = new_test_store();
    let counts = dst.import_task_snapshot("hub-two", &snap).unwrap();
    assert_eq!(counts.items, 2);
    assert_eq!(counts.deps, 1);
    assert_eq!(counts.refs, 1);
    assert_eq!(counts.artifacts, 1);
    assert_eq!(counts.decisions, 1);
    assert_eq!(counts.decision_notes, 1);
    assert_eq!(counts.prefixes_added, vec!["hub-one".to_string()]);

    let dst_meta = dst.task_meta("hub-two").unwrap();
    assert_eq!(dst_meta.store_host, "hub-two");
    assert!(dst_meta.prefixes.contains(&"hub-two".to_string()));
    assert!(dst_meta.prefixes.contains(&"hub-one".to_string()));

    // Original IDs preserved, including summary answer_kind and note_count.
    assert!(dst.get_task_item("hub-one-t1").unwrap().is_some());
    assert!(dst.get_task_item("hub-one-t2").unwrap().is_some());
    let imported_dec = dst.get_decision("hub-one-d1").unwrap().unwrap();
    assert_eq!(imported_dec.answer_kind, "summary");
    assert_eq!(imported_dec.note_count, 1);

    // New allocations on hub-two start at hub-two-t1 / hub-two-d1.
    let fresh = dst
        .create_task_item(
            "hub-two",
            &NewTaskItem {
                title: "Fresh on hub-two".into(),
                priority: 2,
                created_by: "lead@hub-two".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(fresh.id, "hub-two-t1");
}

#[test]
fn import_rejects_duplicate_head_refs() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Existing item".into(),
                source: "rmuxai".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let sha1 = "1111111111111111111111111111111111111111";
    let sha2 = "2222222222222222222222222222222222222222";
    s.mutate_task_item(&item.id, None, |ctx| {
        attach_ref_tx(
            ctx.tx,
            &item.id,
            &NewTaskRef {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: sha1.into(),
                subject: "first".into(),
                verified_on: "hub".into(),
                published: false,
                source_url: String::new(),
            },
            ctx.now,
        )?;
        Ok(())
    })
    .unwrap();

    // Importing a second is_head = true ref for the same (item, source) fails atomically.
    let bad_existing = TaskSnapshot {
        meta: TaskMeta {
            schema_version: TASK_STORE_SCHEMA_VERSION,
            ..Default::default()
        },
        refs: vec![TaskRefRow {
            item_id: item.id.clone(),
            source: "rmuxai".into(),
            line: "feat".into(),
            revision: sha2.into(),
            subject: "second head".into(),
            verified_on: "hub".into(),
            verified_at: Time::now(),
            published: false,
            source_url: String::new(),
            is_head: true,
            ..Default::default()
        }],
        ..Default::default()
    };
    let err = s.import_task_snapshot("hub", &bad_existing).unwrap_err();
    assert!(err.to_string().contains("head refs"), "{err:#}");
    assert_eq!(s.get_task_detail(&item.id).unwrap().unwrap().refs.len(), 1);

    // Two is_head = true refs in the same snapshot for a brand-new item also fail.
    let mut bad_pair = TaskSnapshot {
        meta: TaskMeta {
            schema_version: TASK_STORE_SCHEMA_VERSION,
            ..Default::default()
        },
        items: vec![TaskItemRow {
            id: "other-t1".into(),
            title: "Other".into(),
            state: "open".into(),
            priority: 2,
            created_by: "lead@other".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            version: 1,
            ..Default::default()
        }],
        refs: vec![
            TaskRefRow {
                item_id: "other-t1".into(),
                source: "rmuxai".into(),
                revision: sha1.into(),
                verified_on: "other".into(),
                verified_at: Time::now(),
                is_head: true,
                ..Default::default()
            },
            TaskRefRow {
                item_id: "other-t1".into(),
                source: "rmuxai".into(),
                revision: sha2.into(),
                verified_on: "other".into(),
                verified_at: Time::now(),
                is_head: true,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    assert!(s.import_task_snapshot("hub", &bad_pair).is_err());
    assert!(s.get_task_item("other-t1").unwrap().is_none());

    // Making the first ref non-head succeeds.
    bad_pair.refs[0].is_head = false;
    s.import_task_snapshot("hub", &bad_pair).unwrap();
    assert_eq!(
        s.get_task_detail("other-t1").unwrap().unwrap().refs.len(),
        2
    );
}

#[test]
fn answer_decision_if_needs_rejects_stale_needs() {
    let (s, _, _dir) = new_test_store();
    let d = s
        .create_decision(
            "hub",
            &NewDecision {
                kind: "design".into(),
                question: "Pick?".into(),
                question_sha256: "aa".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    s.set_decision_needs(&d.id, "person").unwrap();
    let err = s
        .answer_decision_if_needs(
            &d.id,
            "relay",
            &DecisionAnswerUpdate {
                answer_verbatim: "Relayed answer".into(),
                answered_by: "lead@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "relayed".into(),
                relayed_msg_ref: "hub:1".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("person"), "{err:#}");
    assert_eq!(s.get_decision(&d.id).unwrap().unwrap().status, "open");
}

#[test]
fn preassigned_owner_can_claim_own_item() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Assigned work".into(),
                owner: "worker@laptop".into(),
                claim_host: "laptop".into(),
                claim_agent: "worker".into(),
                assigned_by: "lead@hub".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Another worker cannot steal the pre-assigned task.
    let err = s
        .claim_task_item(
            &item.id,
            "other@laptop",
            "laptop",
            "other",
            "",
            true,
            false,
            None,
            "other@laptop",
        )
        .unwrap_err();
    assert!(err.to_string().contains("already owned"), "{err:#}");

    // The named assignee CAN claim its own task and preserves assigned_by.
    let claimed = s
        .claim_task_item(
            &item.id,
            "worker@laptop",
            "laptop",
            "worker",
            "",
            true,
            false,
            None,
            "worker@laptop",
        )
        .unwrap();
    assert_eq!(claimed.state, "in_progress");
    assert_eq!(claimed.owner, "worker@laptop");
    assert_eq!(claimed.assigned_by, "lead@hub");
}

#[test]
fn sequence_cap_and_overflow_guards() {
    let max_id = format!("hub-t{MAX_TASK_SEQ}");
    assert_eq!(parse_task_id(&max_id).unwrap(), ("hub", MAX_TASK_SEQ));
    let over_cap = format!("hub-t{}", MAX_TASK_SEQ + 1);
    assert!(parse_task_id(&over_cap).is_err());
    let i64_max_id = format!("hub-t{}", i64::MAX);
    assert!(parse_task_id(&i64_max_id).is_err());
    assert!(parse_decision_id(&format!("hub-d{}", i64::MAX)).is_err());

    let (s, _, _dir) = new_test_store();
    // Importing an i64::MAX id fails cleanly without panic or counter wrap.
    let bad_snap = TaskSnapshot {
        meta: TaskMeta {
            schema_version: TASK_STORE_SCHEMA_VERSION,
            ..Default::default()
        },
        items: vec![TaskItemRow {
            id: i64_max_id,
            title: "Overflow".into(),
            state: "open".into(),
            priority: 2,
            created_by: "lead@hub".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            version: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(s.import_task_snapshot("hub", &bad_snap).is_err());

    // Importing MAX_TASK_SEQ succeeds, setting next_task_seq = MAX_TASK_SEQ + 1;
    // the next allocation fails loudly instead of overflowing.
    let cap_snap = TaskSnapshot {
        meta: TaskMeta {
            schema_version: TASK_STORE_SCHEMA_VERSION,
            ..Default::default()
        },
        items: vec![TaskItemRow {
            id: max_id,
            title: "At cap".into(),
            state: "open".into(),
            priority: 2,
            created_by: "lead@hub".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            version: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    s.import_task_snapshot("hub", &cap_snap).unwrap();
    let err = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Past cap".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(err.to_string().contains("exceeds"), "{err:#}");
}

#[test]
fn record_install_rejects_non_target_host_and_records_checked_on() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Deploy laptop only".into(),
                target_hosts: vec!["laptop".into()],
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    s.mutate_task_item(&item.id, None, |ctx| {
        ctx.item.state = "landed".into();
        Ok(())
    })
    .unwrap();

    // Host not in target_hosts is refused.
    let err = s
        .record_task_install(
            &item.id,
            "phone",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "manual",
            "lead@hub",
            "hub",
        )
        .unwrap_err();
    assert!(err.to_string().contains("target_hosts"), "{err:#}");

    // Empty checked_on is refused.
    assert!(
        s.record_task_install(
            &item.id,
            "laptop",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "manual",
            "lead@hub",
            "",
        )
        .is_err()
    );

    // Valid target host succeeds and records checked_on in note meta.
    let updated = s
        .record_task_install(
            &item.id,
            "laptop",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "fleet_build",
            "lead@hub",
            "hub",
        )
        .unwrap();
    assert_eq!(updated.state, "installed");
    let detail = s.get_task_detail(&item.id).unwrap().unwrap();
    let note = detail.notes.last().unwrap();
    assert_eq!(note.meta.get("checked_on"), Some(&serde_json::json!("hub")));
}

#[test]
fn manual_block_does_not_auto_unblock_on_decision_answer() {
    let (s, _, _dir) = new_test_store();
    let manual = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Manual block".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (blk, _) = s
        .block_task_item(
            "hub",
            &manual.id,
            "waiting on hardware",
            "",
            None,
            "lead@hub",
        )
        .unwrap();
    assert!(!blk.blocked_by_decision);

    // Attaching a blocking decision later preserves blocked_by_decision = false.
    let (still_manual, dec_opt) = s
        .block_task_item(
            "hub",
            &manual.id,
            "",
            "",
            Some(&NewDecision {
                item_id: manual.id.clone(),
                kind: "design".into(),
                blocking: true,
                question: "Pick option?".into(),
                question_sha256: "aa".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            }),
            "lead@hub",
        )
        .unwrap();
    assert!(!still_manual.blocked_by_decision);
    let dec = dec_opt.unwrap();

    // Answering the decision does NOT auto-unblock the manually blocked task.
    let (_, unblocked) = s
        .answer_decision(
            &dec.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Option A".into(),
                answered_by: "lead@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "relayed".into(),
                relayed_msg_ref: "hub:1".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(unblocked.is_empty());
    assert_eq!(
        s.get_task_item(&manual.id).unwrap().unwrap().state,
        "blocked"
    );

    // In contrast, a task blocked through a decision DOES auto-unblock.
    let dec_blocked = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Decision block".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (blk2, dec2_opt) = s
        .block_task_item(
            "hub",
            &dec_blocked.id,
            "",
            "",
            Some(&NewDecision {
                item_id: dec_blocked.id.clone(),
                kind: "design".into(),
                blocking: true,
                question: "Proceed?".into(),
                question_sha256: "bb".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            }),
            "lead@hub",
        )
        .unwrap();
    assert!(blk2.blocked_by_decision);
    let (_, unblocked2) = s
        .answer_decision(
            &dec2_opt.unwrap().id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Yes".into(),
                answered_by: "lead@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "relayed".into(),
                relayed_msg_ref: "hub:2".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(unblocked2, vec![dec_blocked.id.clone()]);
    let after = s.get_task_item(&dec_blocked.id).unwrap().unwrap();
    assert_eq!(after.state, "open");
    assert!(!after.blocked_by_decision);

    // A pre-column task_items table (missing blocked_by_decision) still opens read-only
    // and defaults blocked_by_decision to false.
    let dir = temp_dir();
    let path = dir.path().join("legacy_task_items.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE agents (name TEXT PRIMARY KEY, session_name TEXT NOT NULL, backend TEXT NOT NULL, task_file TEXT, log_file TEXT, created_at TEXT NOT NULL, spawned_by TEXT);
         CREATE TABLE state (agent_name TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (agent_name, key));
         CREATE TABLE task_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
         INSERT INTO task_meta (key, value) VALUES ('schema_version', '1');
         CREATE TABLE task_items (
             id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '',
             state TEXT NOT NULL, prev_state TEXT NOT NULL DEFAULT '',
             blocked_reason TEXT NOT NULL DEFAULT '', parent_id TEXT,
             repo TEXT NOT NULL DEFAULT '', target_hosts TEXT NOT NULL DEFAULT '[]',
             owner TEXT NOT NULL DEFAULT '', claim_host TEXT NOT NULL DEFAULT '',
             claim_agent TEXT NOT NULL DEFAULT '', assigned_by TEXT NOT NULL DEFAULT '',
             claimed_at TEXT NOT NULL DEFAULT '', priority INTEGER NOT NULL DEFAULT 2,
             created_by TEXT NOT NULL, created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL, closed_at TEXT NOT NULL DEFAULT '',
             version INTEGER NOT NULL DEFAULT 1
         );
         INSERT INTO task_items (id, title, state, created_by, created_at, updated_at)
         VALUES ('hub-t1', 'Old row', 'open', 'lead@hub', '2026-12-04T12:00:00Z', '2026-12-04T12:00:00Z');",
    )
    .unwrap();
    drop(db);

    let ro = open_read_only(&path).unwrap();
    let old = ro.get_task_item("hub-t1").unwrap().unwrap();
    assert!(!old.blocked_by_decision);
    assert!(!old.self_claimed);
    assert_eq!(old.claim_run_id, 0);
    assert_eq!(
        ro.list_task_items(&TaskItemFilter::default())
            .unwrap()
            .len(),
        1
    );

    // Typed TaskUpdateConflictError is returned on version mismatch.
    let conflict = s
        .mutate_task_item(&dec_blocked.id, Some(999), |_| Ok(()))
        .unwrap_err();
    let typed = conflict
        .downcast_ref::<TaskUpdateConflictError>()
        .expect("expected TaskUpdateConflictError");
    assert_eq!(typed.id, dec_blocked.id);
    assert_eq!(typed.expected, 999);
    assert!(typed.actual.is_some());
}

#[test]
fn v1_to_v2_migration_preserves_refs_installs_checks_and_artifacts() {
    let dir = temp_dir();
    let path = dir.path().join("v1_tasks.db");
    let sha1 = "1111111111111111111111111111111111111111";
    let sha2 = "2222222222222222222222222222222222222222";
    let pin = "ab".repeat(32);

    // Construct an exact schema v1 database by hand.
    let db = Connection::open(&path).unwrap();
    db.execute_batch(&format!(
        r#"
        CREATE TABLE agents (name TEXT PRIMARY KEY, session_name TEXT NOT NULL, backend TEXT NOT NULL, task_file TEXT, log_file TEXT, created_at TEXT NOT NULL, spawned_by TEXT);
        CREATE TABLE state (agent_name TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (agent_name, key));
        CREATE TABLE task_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO task_meta (key, value) VALUES ('schema_version', '1');
        INSERT INTO task_meta (key, value) VALUES ('store_host', 'hub');
        INSERT INTO task_meta (key, value) VALUES ('prefixes', '["hub"]');
        INSERT INTO task_meta (key, value) VALUES ('next_task_seq', '2');
        INSERT INTO task_meta (key, value) VALUES ('next_decision_seq', '2');
        INSERT INTO task_meta (key, value) VALUES ('checks', '{{"rmuxai":{{"name":"rmuxai-check","sha256":"{pin}"}}}}');

        CREATE TABLE task_items (
            id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '',
            state TEXT NOT NULL, prev_state TEXT NOT NULL DEFAULT '',
            blocked_reason TEXT NOT NULL DEFAULT '', blocked_by_decision INTEGER NOT NULL DEFAULT 0,
            parent_id TEXT REFERENCES task_items(id) ON DELETE SET NULL,
            repo TEXT NOT NULL DEFAULT '', target_hosts TEXT NOT NULL DEFAULT '[]',
            owner TEXT NOT NULL DEFAULT '', claim_host TEXT NOT NULL DEFAULT '',
            claim_agent TEXT NOT NULL DEFAULT '', assigned_by TEXT NOT NULL DEFAULT '',
            claimed_at TEXT NOT NULL DEFAULT '', self_claimed INTEGER NOT NULL DEFAULT 0,
            claim_run_id INTEGER NOT NULL DEFAULT 0, green_revision TEXT NOT NULL DEFAULT '',
            priority INTEGER NOT NULL DEFAULT 2, created_by TEXT NOT NULL,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            closed_at TEXT NOT NULL DEFAULT '', version INTEGER NOT NULL DEFAULT 1
        );
        CREATE INDEX idx_task_items_repo ON task_items(repo, state);

        CREATE TABLE task_deps (
            item_id TEXT NOT NULL, depends_on TEXT NOT NULL, created_at TEXT NOT NULL,
            PRIMARY KEY (item_id, depends_on)
        );
        CREATE TABLE task_refs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
            repo TEXT NOT NULL, branch TEXT NOT NULL DEFAULT '',
            commit_sha TEXT NOT NULL, subject TEXT NOT NULL DEFAULT '',
            verified_on TEXT NOT NULL, verified_at TEXT NOT NULL,
            pushed_origin INTEGER NOT NULL DEFAULT 0, origin_url TEXT NOT NULL DEFAULT '',
            is_head INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE task_installs (
            item_id TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
            host TEXT NOT NULL, build_commit TEXT NOT NULL,
            installed_at TEXT NOT NULL, source TEXT NOT NULL,
            PRIMARY KEY (item_id, host)
        );
        CREATE TABLE task_notes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
            kind TEXT NOT NULL, author TEXT NOT NULL, body TEXT NOT NULL,
            meta TEXT NOT NULL DEFAULT '{{}}', created_at TEXT NOT NULL
        );
        CREATE TABLE task_artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
            kind TEXT NOT NULL, host TEXT NOT NULL, ref_value TEXT NOT NULL,
            created_by TEXT NOT NULL, created_at TEXT NOT NULL, cleaned_at TEXT NOT NULL DEFAULT '',
            UNIQUE (item_id, kind, host, ref_value)
        );
        CREATE TABLE decisions (
            id TEXT PRIMARY KEY, item_id TEXT, kind TEXT NOT NULL DEFAULT 'design',
            blocking INTEGER NOT NULL DEFAULT 0, question TEXT NOT NULL,
            question_sha256 TEXT NOT NULL, options TEXT NOT NULL DEFAULT '[]',
            recommendation TEXT NOT NULL DEFAULT '', needs TEXT NOT NULL DEFAULT 'relay',
            asked_by TEXT NOT NULL, asked_at TEXT NOT NULL, status TEXT NOT NULL,
            answer_verbatim TEXT NOT NULL DEFAULT '', answer_kind TEXT NOT NULL DEFAULT 'verbatim',
            chosen_option TEXT NOT NULL DEFAULT '', answered_by TEXT NOT NULL DEFAULT '',
            answered_host TEXT NOT NULL DEFAULT '', answered_at TEXT NOT NULL DEFAULT '',
            proof_kind TEXT NOT NULL DEFAULT '', relayed_from_host TEXT NOT NULL DEFAULT '',
            relayed_msg_ref TEXT NOT NULL DEFAULT '', proof_key_id TEXT NOT NULL DEFAULT '',
            proof_sig TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE decision_notes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            decision_id TEXT NOT NULL, author TEXT NOT NULL, host TEXT NOT NULL,
            body TEXT NOT NULL, created_at TEXT NOT NULL
        );

        INSERT INTO task_items (id, title, state, repo, target_hosts, green_revision, created_by, created_at, updated_at, version)
        VALUES ('hub-t1', 'Seeded v1 task', 'installed', 'rmuxai', '["laptop"]', '{sha1}', 'lead@hub', '2026-12-04T12:00:00Z', '2026-12-04T12:00:00Z', 4);
        INSERT INTO task_refs (item_id, repo, branch, commit_sha, subject, verified_on, verified_at, pushed_origin, origin_url, is_head)
        VALUES ('hub-t1', 'rmuxai', 'task-run', '{sha1}', 'v1 commit', 'hub', '2026-12-04T12:01:00Z', 1, 'github.com/org/rmuxai', 1);
        INSERT INTO task_installs (item_id, host, build_commit, installed_at, source)
        VALUES ('hub-t1', 'laptop', '{sha2}', '2026-12-04T12:02:00Z', 'fleet_build');
        INSERT INTO task_notes (item_id, kind, author, body, meta, created_at)
        VALUES ('hub-t1', 'check', 'worker@hub', 'check passed', '{{"job_id":7}}', '2026-12-04T12:01:30Z');
        INSERT INTO task_artifacts (item_id, kind, host, ref_value, created_by, created_at)
        VALUES ('hub-t1', 'branch', 'hub', 'task-run', 'worker@hub', '2026-12-04T12:01:00Z');
        INSERT INTO task_artifacts (item_id, kind, host, ref_value, created_by, created_at)
        VALUES ('hub-t1', 'worktree', 'hub', '/var/tmp/wt-run', 'worker@hub', '2026-12-04T12:01:05Z');
        INSERT INTO decisions (id, item_id, kind, blocking, question, question_sha256, needs, asked_by, asked_at, status)
        VALUES ('hub-d1', 'hub-t1', 'design', 0, 'Ship v1?', 'deadbeef', 'relay', 'lead@hub', '2026-12-04T12:00:00Z', 'open');
        "#
    ))
    .unwrap();
    drop(db);

    // 1. Read-only open BEFORE migration still reads every v1 row cleanly.
    let ro = open_read_only(&path).unwrap();
    assert_eq!(ro.task_meta("hub").unwrap().schema_version, 1);
    let ro_detail = ro.get_task_detail("hub-t1").unwrap().unwrap();
    assert_eq!(ro_detail.item.source, "rmuxai");
    assert_eq!(ro_detail.refs[0].source, "rmuxai");
    assert_eq!(ro_detail.refs[0].line, "task-run");
    assert_eq!(ro_detail.refs[0].revision, sha1);
    assert!(ro_detail.refs[0].published);
    assert_eq!(ro_detail.refs[0].source_url, "github.com/org/rmuxai");
    assert_eq!(ro_detail.installs[0].build_revision, sha2);
    assert!(!ro_detail.decisions[0].recorded_after_fact);
    drop(ro);

    // 2. Read-write open migrates v1 -> current schema atomically.
    let migrated = Store::open(&path).unwrap();
    assert_eq!(
        migrated.task_meta("hub").unwrap().schema_version,
        TASK_STORE_SCHEMA_VERSION
    );
    let detail = migrated.get_task_detail("hub-t1").unwrap().unwrap();
    assert_eq!(detail.item.source, "rmuxai");
    assert_eq!(detail.item.green_revision, sha1);
    assert_eq!(detail.refs[0].source, "rmuxai");
    assert_eq!(detail.refs[0].line, "task-run");
    assert_eq!(detail.refs[0].revision, sha1);
    assert!(detail.refs[0].published);
    assert_eq!(detail.refs[0].source_url, "github.com/org/rmuxai");
    assert_eq!(detail.installs[0].build_revision, sha2);
    assert_eq!(detail.notes.len(), 1);
    assert_eq!(detail.notes[0].kind, "check");
    // Legacy `branch` -> `line` and `worktree` -> `checkout` artifact kinds normalized.
    assert_eq!(detail.artifacts.len(), 2);
    assert_eq!(detail.artifacts[0].kind, "line");
    assert_eq!(detail.artifacts[0].ref_value, "task-run");
    assert_eq!(detail.artifacts[1].kind, "checkout");
    assert_eq!(detail.artifacts[1].ref_value, "/var/tmp/wt-run");
    // Registered checks in task_meta survived intact.
    let checks = migrated.get_task_checks().unwrap().unwrap();
    assert_eq!(checks["rmuxai"].name, "rmuxai-check");
    assert_eq!(checks["rmuxai"].sha256, pin);

    // Subsequent writes work on the migrated v2 store (including record_decision).
    let msg_at = Time::date_utc(2026, 12, 4, 11, 30, 0, 0);
    let (rec, shared1) = migrated
        .record_decision(
            "hub",
            &NewDecision {
                item_id: "hub-t1".into(),
                kind: "design".into(),
                blocking: false,
                question: "Neutral terms?".into(),
                question_sha256: "feedface".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
            &DecisionAnswerUpdate {
                answer_verbatim: "Abstract now.".into(),
                chosen_option: "A".into(),
                answered_by: "lead@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "relayed".into(),
                relayed_from_host: "hub".into(),
                relayed_msg_ref: "hub:5713".into(),
                relayed_msg_at: msg_at,
                ..Default::default()
            },
            Some(("lead@hub", "hub", "relayer's reading: abstract now")),
        )
        .unwrap();
    assert_eq!(rec.id, "hub-d2");
    assert_eq!(rec.status, "answered");
    assert!(rec.recorded_after_fact);
    assert_eq!(rec.relayed_msg_at, msg_at);
    assert!(shared1.is_empty());
    assert_eq!(rec.note_count, 1);

    // Re-opening migrated DB is idempotent.
    drop(migrated);
    let reopened = Store::open(&path).unwrap();
    assert_eq!(
        reopened.task_meta("hub").unwrap().schema_version,
        TASK_STORE_SCHEMA_VERSION
    );
}

fn run_be5976f_v1_migrate(path: &std::path::Path) -> rusqlite::Result<()> {
    let conn = Connection::open(path)?;
    conn.execute_batch(include_str!("../testdata/v1_migrate_be5976f.sql"))?;
    // Mirror be5976f's `TASK_ITEMS_ADDED_COLUMNS` `add_column` checks.
    for (table, column, def) in [
        (
            "task_items",
            "blocked_by_decision",
            "INTEGER NOT NULL DEFAULT 0",
        ),
        ("task_items", "self_claimed", "INTEGER NOT NULL DEFAULT 0"),
        ("task_items", "claim_run_id", "INTEGER NOT NULL DEFAULT 0"),
        ("task_items", "green_revision", "TEXT NOT NULL DEFAULT ''"),
    ] {
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?",
            [table, column],
            |r| r.get(0),
        )?;
        if n == 0 {
            conn.execute(
                &format!("ALTER TABLE {table} ADD COLUMN {column} {def}"),
                [],
            )?;
        }
    }
    Ok(())
}

#[test]
fn v1_binary_migrate_succeeds_on_migrated_and_fresh_v2_databases() {
    let dir = temp_dir();

    // 1. Fresh v2 database: rolling back to be5976f's migrate() succeeds cleanly.
    let fresh_path = dir.path().join("fresh_v2.db");
    let fresh = Store::open(&fresh_path).unwrap();
    fresh
        .create_agent(&crate::Agent {
            name: "lead".into(),
            session_name: "agent-lead".into(),
            backend: "claude".into(),
            ..Default::default()
        })
        .unwrap();
    drop(fresh);
    run_be5976f_v1_migrate(&fresh_path)
        .expect("v1 be5976f migrate() must succeed on a fresh v2 database");

    // 2. Migrated v1 -> v2 database: rolling back to be5976f's migrate() succeeds cleanly.
    let mig_path = dir.path().join("migrated_v2.db");
    let db = Connection::open(&mig_path).unwrap();
    db.execute_batch(include_str!("../testdata/v1_migrate_be5976f.sql"))
        .unwrap();
    db.execute_batch(
        "INSERT INTO task_items (id, title, state, repo, created_by, created_at, updated_at)
         VALUES ('hub-t1', 'Existing', 'open', 'rmuxai', 'lead@hub', '2026-12-04T00:00:00Z', '2026-12-04T00:00:00Z');",
    )
    .unwrap();
    drop(db);

    let migrated = Store::open(&mig_path).unwrap();
    assert_eq!(
        migrated.task_meta("hub").unwrap().schema_version,
        TASK_STORE_SCHEMA_VERSION
    );
    drop(migrated);
    run_be5976f_v1_migrate(&mig_path)
        .expect("v1 be5976f migrate() must succeed on a migrated v2 database");

    // 3. A v2 DB that had `idx_task_items_source` (earlier branch revision) is
    // healed to `idx_task_items_repo` on reopen so rollback works too.
    let raw = Connection::open(&mig_path).unwrap();
    raw.execute_batch(
        "DROP INDEX IF EXISTS idx_task_items_repo;
         CREATE INDEX idx_task_items_source ON task_items(source, state);",
    )
    .unwrap();
    drop(raw);
    let healed = Store::open(&mig_path).unwrap();
    drop(healed);
    run_be5976f_v1_migrate(&mig_path)
        .expect("healed v2 DB must pass be5976f migrate() after index repair");
    let check = Connection::open(&mig_path).unwrap();
    let idx_names: Vec<String> = check
        .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'task_items'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        idx_names.iter().any(|n| n == "idx_task_items_repo"),
        "expected idx_task_items_repo, got {idx_names:?}"
    );
    assert!(
        !idx_names.iter().any(|n| n == "idx_task_items_source"),
        "idx_task_items_source should be removed, got {idx_names:?}"
    );
}

#[test]
fn concurrent_v1_openers_serialize_migration_cleanly() {
    for round in 0..5 {
        let dir = temp_dir();
        let path = dir.path().join(format!("race_{round}.db"));
        let db = Connection::open(&path).unwrap();
        // Real v1 databases were created by Store::open and are already in WAL mode.
        db.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))
            .unwrap();
        db.execute_batch(include_str!("../testdata/v1_migrate_be5976f.sql"))
            .unwrap();
        db.execute_batch(
            "INSERT INTO task_items (id, title, state, repo, created_by, created_at, updated_at)
             VALUES ('hub-t1', 'Race item', 'open', 'rmuxai', 'lead@hub', '2026-12-04T00:00:00Z', '2026-12-04T00:00:00Z');
             INSERT INTO task_refs (item_id, repo, branch, commit_sha, verified_on, verified_at)
             VALUES ('hub-t1', 'rmuxai', 'main', '1111111111111111111111111111111111111111', 'hub', '2026-12-04T00:00:00Z');",
        )
        .unwrap();
        drop(db);

        let barrier = Arc::new(Barrier::new(4));
        let results: Vec<_> = std::thread::scope(|s| {
            (0..4)
                .map(|_| {
                    let b = Arc::clone(&barrier);
                    let p = path.clone();
                    s.spawn(move || {
                        b.wait();
                        let st = Store::open(&p)?;
                        let meta = st.task_meta("hub")?;
                        assert_eq!(meta.schema_version, TASK_STORE_SCHEMA_VERSION);
                        let det = st.get_task_detail("hub-t1")?.expect("item present");
                        assert_eq!(det.item.source, "rmuxai");
                        assert_eq!(det.refs[0].line, "main");
                        Ok::<_, anyhow::Error>(())
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect()
        });
        for (i, res) in results.into_iter().enumerate() {
            res.unwrap_or_else(|e| panic!("round {round} opener {i} failed: {e:#}"));
        }
    }
}

#[test]
fn unparsable_schema_version_allows_store_open_and_refuses_task_commands() {
    let dir = temp_dir();
    let path = dir.path().join("corrupt_ver.db");
    let store = Store::open(&path).unwrap();
    store
        .create_agent(&crate::Agent {
            name: "lead".into(),
            session_name: "agent-lead".into(),
            backend: "claude".into(),
            ..Default::default()
        })
        .unwrap();
    drop(store);

    let raw = Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE task_meta SET value = 'not-a-number' WHERE key = 'schema_version'",
        [],
    )
    .unwrap();
    drop(raw);

    // Opening the whole store must NOT fail (non-task commands keep working).
    let reopened = Store::open(&path).expect("Store::open must survive unparsable schema_version");
    assert!(reopened.get_agent("lead").unwrap().is_some());

    // Task commands refuse loudly with a clear error naming the corrupt value.
    let err = reopened.check_task_schema_parsable().unwrap_err();
    assert!(
        format!("{err:#}").contains("not-a-number"),
        "expected corrupt schema_version in error, got {err:#}"
    );
    let err2 = reopened.task_meta("hub").unwrap_err();
    assert!(format!("{err2:#}").contains("not-a-number"), "{err2:#}");
    let err3 = reopened
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Blocked".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err3:#}").contains("not-a-number"), "{err3:#}");
}

#[test]
fn record_install_normalizes_case_to_target_hosts_spelling() {
    let (s, _path, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Case target".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["Laptop".into(), "Phone".into()],
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let rev1 = "a".repeat(40);
    let rev2 = "b".repeat(40);
    s.mutate_task_item(&item.id, None, |ctx| {
        ctx.item.state = "landed".into();
        ctx.item.green_revision = rev1.clone();
        Ok(())
    })
    .unwrap();

    // Recording under lowercase then uppercase must NOT create duplicate rows;
    // both upsert under the matching target_hosts spelling `"Laptop"`.
    let after1 = s
        .record_task_install(&item.id, "laptop", &rev1, "manual", "lead@hub", "hub")
        .unwrap();
    assert_eq!(after1.state, "landed");
    assert_eq!(after1.installed_hosts, vec!["Laptop".to_string()]);

    let after2 = s
        .record_task_install(&item.id, "LAPTOP", &rev2, "manual", "lead@hub", "hub")
        .unwrap();
    assert_eq!(after2.state, "landed");
    assert_eq!(after2.installed_hosts, vec!["Laptop".to_string()]);

    let det = s.get_task_detail(&item.id).unwrap().unwrap();
    assert_eq!(
        det.installs.len(),
        1,
        "case variants must collapse into one row: {:?}",
        det.installs
    );
    assert_eq!(det.installs[0].host, "Laptop");
    assert_eq!(det.installs[0].build_revision, rev2);
}

#[test]
fn mark_task_artifacts_cleaned_by_ref_and_case_insensitive_filters() {
    let (s, _, _dir) = new_test_store();
    let t_open = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Active item".into(),
                source: "DemoApp".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let t_landed = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Landed item".into(),
                source: "DemoApp".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let t_other = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Other source done".into(),
                source: "OtherSrc".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // Move t_landed to landed and t_other to done.
    s.mutate_task_item(&t_landed.id, None, |m| {
        m.item.state = "landed".into();
        Ok(())
    })
    .unwrap();
    s.mutate_task_item(&t_other.id, None, |m| {
        m.item.state = "done".into();
        Ok(())
    })
    .unwrap();

    let art = |kind: &str, host: &str, ref_value: &str| NewTaskArtifact {
        kind: kind.into(),
        host: host.into(),
        ref_value: ref_value.into(),
        created_by: "lead@hub".into(),
    };

    // Attach artifacts across all three tasks, with mixed-case host on one agent row.
    s.mutate_task_item(&t_open.id, None, |m| {
        m.add_artifact(&art("agent", "laptop", "worker@laptop"))?;
        Ok(())
    })
    .unwrap();
    s.mutate_task_item(&t_landed.id, None, |m| {
        m.add_artifact(&art("agent", "Laptop", "worker@Laptop"))?;
        m.add_artifact(&art("checkout", "laptop", "/var/tmp/wt-1"))?;
        m.add_artifact(&art("line", "laptop", "feat-1"))?;
        m.add_artifact(&art("agent", "hub", "worker@hub"))?;
        m.add_artifact(&art("checkout", "laptop", "/var/tmp/wt-old"))?;
        Ok(())
    })
    .unwrap();
    let old_art = s
        .list_task_artifacts(&TaskArtifactFilter {
            item_id: t_landed.id.clone(),
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .find(|a| a.ref_value == "/var/tmp/wt-old")
        .unwrap();
    s.mark_task_artifact_cleaned(old_art.id).unwrap();
    s.mutate_task_item(&t_other.id, None, |m| {
        m.add_artifact(&art("checkout", "hub", "/var/tmp/wt-other"))?;
        Ok(())
    })
    .unwrap();

    // Case-insensitive host + source filtering with landed & uncleaned.
    let landed_laptop_demo = s
        .list_task_artifacts(&TaskArtifactFilter {
            landed: true,
            uncleaned: true,
            host: "LAPTOP".into(),
            source: "demoapp".into(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(landed_laptop_demo.len(), 3, "{landed_laptop_demo:?}");
    assert!(
        landed_laptop_demo
            .iter()
            .all(|a| a.item_id == t_landed.id && a.cleaned_at.is_zero()),
        "{landed_laptop_demo:?}"
    );

    // Mark worker@laptop agent artifacts cleaned across both t_open and t_landed in one call,
    // writing an audit note naming the actor on each affected task.
    let marked = s
        .mark_task_artifacts_cleaned_by_ref("agent", "laptop", "worker@laptop", true, "lead@laptop")
        .unwrap();
    assert_eq!(marked.len(), 2, "{marked:?}");
    let marked_items: Vec<&str> = marked.iter().map(|a| a.item_id.as_str()).collect();
    assert!(marked_items.contains(&t_open.id.as_str()));
    assert!(marked_items.contains(&t_landed.id.as_str()));
    assert!(marked.iter().all(|a| !a.cleaned_at.is_zero()));
    for id in [&t_open.id, &t_landed.id] {
        let det = s.get_task_detail(id).unwrap().unwrap();
        assert!(
            det.notes
                .iter()
                .any(|n| n.author == "lead@laptop" && n.body.contains("cleaned")),
            "missing cleanup audit note on {id}: {:?}",
            det.notes
        );
    }

    // Second call is idempotent and returns empty.
    let again = s
        .mark_task_artifacts_cleaned_by_ref("agent", "laptop", "worker@laptop", true, "lead@laptop")
        .unwrap();
    assert!(again.is_empty(), "{again:?}");

    // Other host's agent artifact and checkout/line artifacts stay uncleaned.
    let remaining = s
        .list_task_artifacts(&TaskArtifactFilter {
            landed: true,
            uncleaned: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(remaining.len(), 4, "{remaining:?}");
    assert!(
        remaining
            .iter()
            .any(|a| a.kind == "agent" && a.host == "hub" && a.ref_value == "worker@hub"),
        "other host's agent artifact must remain uncleaned: {remaining:?}"
    );
}

#[test]
fn add_artifact_upsert_reactivates_cleaned_row_and_keeps_version() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Re-spawned worker".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(item.version, 1);

    // Attach artifact via add_task_artifacts: task version must NOT bump.
    let after_add = s
        .add_task_artifacts(
            &item.id,
            Some(1),
            &[NewTaskArtifact {
                kind: "agent".into(),
                host: "hub".into(),
                ref_value: "worker@hub".into(),
                created_by: "lead@hub".into(),
            }],
        )
        .unwrap();
    assert_eq!(after_add.version, 1);

    // Mark it cleaned.
    let marked = s
        .mark_task_artifacts_cleaned_by_ref("agent", "hub", "worker@hub", true, "lead@hub")
        .unwrap();
    assert_eq!(marked.len(), 1);
    assert!(!marked[0].cleaned_at.is_zero());

    // Re-register the exact same (item_id, kind, host, ref_value) as when re-spawning
    // the same agent name: cleaned_at must reset to empty, created_by must update,
    // and task version must remain 1.
    let after_respawn = s
        .add_task_artifacts(
            &item.id,
            Some(1),
            &[NewTaskArtifact {
                kind: "agent".into(),
                host: "hub".into(),
                ref_value: "worker@hub".into(),
                created_by: "person@hub".into(),
            }],
        )
        .unwrap();
    assert_eq!(after_respawn.version, 1);
    let arts = s
        .list_task_artifacts(&TaskArtifactFilter {
            item_id: item.id.clone(),
            uncleaned: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        arts.len(),
        1,
        "re-spawned artifact must be uncleaned: {arts:?}"
    );
    assert!(arts[0].cleaned_at.is_zero());
    assert_eq!(arts[0].created_by, "person@hub");
}

#[test]
fn list_decisions_filters_asked_by_and_answered_after() {
    let (s, _, _dir) = new_test_store();
    let d1 = s
        .create_decision(
            "hub",
            &NewDecision {
                kind: "design".into(),
                question: "Early question?".into(),
                question_sha256: "11".into(),
                needs: "relay".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (d1_ans, _) = s
        .answer_decision(
            &d1.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Early answer".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let cutoff = d1_ans.answered_at;

    let d2 = s
        .create_decision(
            "hub",
            &NewDecision {
                kind: "design".into(),
                question: "Later question?".into(),
                question_sha256: "22".into(),
                needs: "relay".into(),
                asked_by: "lead@Hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (d2_ans, _) = s
        .answer_decision(
            &d2.id,
            &DecisionAnswerUpdate {
                answer_verbatim: "Later answer".into(),
                answered_by: "person@hub".into(),
                answered_host: "hub".into(),
                proof_kind: "cli_unverified_person".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(d2_ans.answered_at.0 > cutoff.0);

    let d_other = s
        .create_decision(
            "hub",
            &NewDecision {
                kind: "design".into(),
                question: "Other asker?".into(),
                question_sha256: "33".into(),
                needs: "relay".into(),
                asked_by: "other@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    s.answer_decision(
        &d_other.id,
        &DecisionAnswerUpdate {
            answer_verbatim: "Other answer".into(),
            answered_by: "person@hub".into(),
            answered_host: "hub".into(),
            proof_kind: "cli_unverified_person".into(),
            ..Default::default()
        },
    )
    .unwrap();

    // Open decision asked by lead@hub must not appear when answered_after is set.
    s.create_decision(
        "hub",
        &NewDecision {
            kind: "design".into(),
            question: "Still open?".into(),
            question_sha256: "44".into(),
            needs: "relay".into(),
            asked_by: "lead@hub".into(),
            ..Default::default()
        },
    )
    .unwrap();

    let rows = s
        .list_decisions(&DecisionFilter {
            all: true,
            asked_by: "lead@hub".into(),
            answered_after: Some(cutoff),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 1, "want only d2: {rows:?}");
    assert_eq!(rows[0].id, d2.id);
}

#[test]
fn landed_revision_column_migrates_additively_and_record_install_uses_effective_landed_revision() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("rmuxai.db");
    let green_sha = "1".repeat(40);
    let landed_sha = "2".repeat(40);
    let build_sha = "3".repeat(40);

    // Simulate a pre-landed_revision v2 database (schema_version = 2, no landed_revision column).
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE agents (name TEXT PRIMARY KEY);
            CREATE TABLE task_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO task_meta (key, value) VALUES ('schema_version', '2');
            INSERT INTO task_meta (key, value) VALUES ('store_host', 'hub');
            INSERT INTO task_meta (key, value) VALUES ('prefixes', '["hub"]');
            INSERT INTO task_meta (key, value) VALUES ('next_task_seq', '2');
            INSERT INTO task_meta (key, value) VALUES ('next_decision_seq', '1');
            CREATE TABLE task_items (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                body TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL,
                prev_state TEXT NOT NULL DEFAULT '',
                blocked_reason TEXT NOT NULL DEFAULT '',
                blocked_by_decision INTEGER NOT NULL DEFAULT 0,
                parent_id TEXT,
                source TEXT NOT NULL DEFAULT '',
                target_hosts TEXT NOT NULL DEFAULT '[]',
                owner TEXT NOT NULL DEFAULT '',
                claim_host TEXT NOT NULL DEFAULT '',
                claim_agent TEXT NOT NULL DEFAULT '',
                assigned_by TEXT NOT NULL DEFAULT '',
                claimed_at TEXT NOT NULL DEFAULT '',
                self_claimed INTEGER NOT NULL DEFAULT 0,
                claim_run_id INTEGER NOT NULL DEFAULT 0,
                green_revision TEXT NOT NULL DEFAULT '',
                priority INTEGER NOT NULL DEFAULT 2,
                created_by TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                closed_at TEXT NOT NULL DEFAULT '',
                version INTEGER NOT NULL DEFAULT 1
            );
            INSERT INTO task_items (
                id, title, state, source, target_hosts, green_revision,
                created_by, created_at, updated_at, version
            ) VALUES (
                'hub-t1', 'Pre-column task', 'landed', 'rmuxai', '["hub"]',
                '1111111111111111111111111111111111111111',
                'lead@hub', '2026-12-08T00:00:00Z', '2026-12-08T00:00:00Z', 1
            );
            "#,
        )
        .unwrap();
    }

    // Read-only open before migration defaults landed_revision to empty.
    let ro = Store::open_read_only(&db_path).unwrap();
    let pre = ro.get_task_item("hub-t1").unwrap().unwrap();
    assert_eq!(pre.green_revision, green_sha);
    assert_eq!(pre.landed_revision, "");
    assert_eq!(pre.effective_landed_revision(), green_sha);
    drop(ro);

    // Read-write open adds landed_revision additively and upgrades schema_version to current.
    let rw = Store::open(&db_path).unwrap();
    assert_eq!(
        rw.task_meta("hub").unwrap().schema_version,
        TASK_STORE_SCHEMA_VERSION
    );
    rw.mutate_task_item("hub-t1", None, |ctx| {
        ctx.item.landed_revision = landed_sha.clone();
        Ok(())
    })
    .unwrap();
    let updated = rw.get_task_item("hub-t1").unwrap().unwrap();
    assert_eq!(updated.landed_revision, landed_sha);
    assert_eq!(updated.effective_landed_revision(), landed_sha);

    // record_task_install_checked checks effective_landed_revision() (`landed_revision`),
    // rejecting stale `green_revision` and accepting `landed_revision`.
    let err = rw
        .record_task_install_checked(
            "hub-t1",
            "hub",
            &build_sha,
            "fleet_build",
            "install-watcher@hub",
            "hub",
            &green_sha,
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("changed concurrently"),
        "{err:#}"
    );

    let installed = rw
        .record_task_install_checked(
            "hub-t1",
            "hub",
            &build_sha,
            "fleet_build",
            "install-watcher@hub",
            "hub",
            &landed_sha,
        )
        .unwrap();
    assert_eq!(installed.state, "installed");
}

// Schema v3 (S0 C0): the new item columns are written on create and on every
// mutation, read back on every row read, and filter `list_task_items`.
#[test]
fn v3_columns_round_trip_and_filter() {
    let (s, _, _dir) = new_test_store();
    let report = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "wait --next returns at once".into(),
                created_by: "worker@laptop-2".into(),
                kind: "report".into(),
                error_signature: r#"{"cmd":"agent wait x --next","exit":2}"#.into(),
                origin_host: "laptop-2".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(report.kind, "report");
    assert_eq!(report.origin_host, "laptop-2");
    assert!(report.error_signature.contains("--next"));
    let task = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "fix wait".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(task.kind, "task", "an empty kind is stored as task");

    let (updated, ()) = s
        .mutate_task_item(&report.id, Some(report.version), |ctx| {
            ctx.item.resolution = "send records the turn it started".into();
            ctx.item.outcome = "commit".into();
            ctx.item.legacy_ref = "friction:laptop-2#13".into();
            ctx.item.check_rev = "abc1234".into();
            ctx.item.landed_rev = "def5678".into();
            Ok(())
        })
        .unwrap();
    let back = s.get_task_item(&report.id).unwrap().unwrap();
    assert_eq!(back, updated);
    assert_eq!(back.resolution, "send records the turn it started");
    assert_eq!(back.outcome, "commit");
    assert_eq!(back.legacy_ref, "friction:laptop-2#13");
    assert_eq!(back.check_rev, "abc1234");
    assert_eq!(back.landed_rev, "def5678");
    assert_eq!(back.kind, "report", "a mutation keeps the kind");

    let ids = |f: TaskItemFilter| -> Vec<String> {
        s.list_task_items(&f)
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect()
    };
    assert_eq!(
        ids(TaskItemFilter {
            kind: "report".into(),
            ..Default::default()
        }),
        vec![report.id.clone()]
    );
    assert_eq!(
        ids(TaskItemFilter {
            kind: "task".into(),
            ..Default::default()
        }),
        vec![task.id.clone()]
    );
    assert_eq!(
        ids(TaskItemFilter {
            origin_host: "laptop-2".into(),
            ..Default::default()
        }),
        vec![report.id.clone()]
    );
}
