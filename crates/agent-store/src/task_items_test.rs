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
                    store.claim_task_item(&id, &owner, "laptop", worker, "", expected_ver, &owner)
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
fn two_refs_atomic_single_head_per_repo() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Attach refs".into(),
                repo: "rmuxai".into(),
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
                repo: "rmuxai".into(),
                branch: "feat".into(),
                commit_sha: sha1.into(),
                subject: "first".into(),
                verified_on: "laptop".into(),
                pushed_origin: false,
                origin_url: String::new(),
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
                repo: "rmuxai".into(),
                branch: "feat".into(),
                commit_sha: sha2.into(),
                subject: "second".into(),
                verified_on: "laptop".into(),
                pushed_origin: true,
                origin_url: String::new(),
            },
            ctx.now,
        )?;
        attach_ref_tx(
            ctx.tx,
            &item.id,
            &NewTaskRef {
                repo: "glyph3d-rs".into(),
                branch: "feat".into(),
                commit_sha: sha3.into(),
                subject: "other repo".into(),
                verified_on: "laptop".into(),
                pushed_origin: false,
                origin_url: String::new(),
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
        .filter(|r| r.repo == "rmuxai" && r.is_head)
        .collect();
    assert_eq!(rmuxai_heads.len(), 1);
    assert_eq!(rmuxai_heads[0].commit_sha, sha2);

    let first_ref = detail.refs.iter().find(|r| r.commit_sha == sha1).unwrap();
    assert!(!first_ref.is_head);

    let other_heads: Vec<_> = detail
        .refs
        .iter()
        .filter(|r| r.repo == "glyph3d-rs" && r.is_head)
        .collect();
    assert_eq!(other_heads.len(), 1);
    assert_eq!(other_heads[0].commit_sha, sha3);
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
        "waits on landed with target",
        0,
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
    assert!(
        !got.contains(&t_waiting_install_dep.id),
        "landed-with-target dep excluded: {got:?}"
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

    // Installing dep_landed_with_target unlocks t_waiting_install_dep.
    s.record_task_install(
        &dep_landed_with_target.id,
        "laptop",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "manual",
        "lead@hub",
    )
    .unwrap();
    let after_install = ready_ids();
    assert!(after_install.contains(&t_waiting_install_dep.id));
}

#[test]
fn schema_version_higher_refuses_writes_loudly() {
    let (s, path, _dir) = new_test_store();
    s.conn()
        .execute(
            "UPDATE task_meta SET value = '2' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    drop(s);

    // Re-opening does not overwrite schema_version '2', and writes refuse loudly
    // naming both the store version and binary version.
    let s = Store::open(&path).unwrap();
    let meta = s.task_meta("hub").unwrap();
    assert_eq!(meta.schema_version, 2);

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
    assert!(msg.contains('2'), "error should name store version: {msg}");
    assert!(msg.contains('1'), "error should name binary version: {msg}");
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
    assert_eq!(ro.task_meta("hub").unwrap().schema_version, 1);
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
                repo: "rmuxai".into(),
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
                repo: "rmuxai".into(),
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
                repo: "rmuxai".into(),
                branch: "main".into(),
                commit_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                subject: "init".into(),
                verified_on: "hub-one".into(),
                pushed_origin: true,
                origin_url: String::new(),
            },
            ctx.now,
        )?;
        add_artifact_tx(
            ctx.tx,
            &child.id,
            &NewTaskArtifact {
                kind: "branch".into(),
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
