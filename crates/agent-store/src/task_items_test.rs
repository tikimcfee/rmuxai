use std::sync::{Arc, Barrier};

use rusqlite::Connection;

use crate::task_items::*;
use crate::tree_test::{new_test_store, temp_dir};
use crate::{Store, Time, open_read_only};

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
        assert_eq!(won.state, "active");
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
fn claim_requires_every_dependency_done() {
    // Schema v3: `task ready` is gone and its dependency rule lives in claim:
    // a dependency is satisfied once it is done (a landing is done; installs
    // are a badge, friction #100), never while open, active or blocked.
    let (s, _, _dir) = new_test_store();
    let mk = |title: &str, targets: Vec<&str>, deps: Vec<&str>| {
        s.create_task_item(
            "hub",
            &NewTaskItem {
                title: title.into(),
                priority: 2,
                target_hosts: targets.into_iter().map(String::from).collect(),
                depends_on: deps.into_iter().map(String::from).collect(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let set = |id: &str, st: &str, landed_rev: &str| {
        s.mutate_task_item(id, None, |ctx| {
            ctx.item.state = st.into();
            ctx.item.landed_rev = landed_rev.into();
            Ok(())
        })
        .unwrap();
    };

    let dep_open = mk("dep open", vec![], vec![]);
    let dep_active = mk("dep active", vec![], vec![]);
    let dep_blocked = mk("dep blocked", vec![], vec![]);
    let dep_cancelled = mk("dep cancelled", vec![], vec![]);
    let dep_landed_waiting_install = mk("dep landed, install pending", vec!["laptop"], vec![]);
    let dep_done = mk("dep done", vec![], vec![]);
    set(&dep_active.id, "active", "");
    set(&dep_blocked.id, "blocked", "");
    set(&dep_cancelled.id, "cancelled", "");
    set(
        &dep_landed_waiting_install.id,
        "done",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    );
    set(&dep_done.id, "done", "");

    let claim =
        |id: &str| s.claim_task_item(id, "worker@hub", "hub", "worker", "", None, "worker@hub");
    for (label, dep) in [
        ("open", &dep_open),
        ("active", &dep_active),
        ("blocked", &dep_blocked),
        ("cancelled", &dep_cancelled),
    ] {
        let t = mk("waits", vec![], vec![&dep.id]);
        let err = claim(&t.id).unwrap_err();
        assert!(
            err.to_string().contains("unsatisfied dependenc"),
            "a {label} dependency must block the claim: {err:#}"
        );
        assert_eq!(s.get_task_item(&t.id).unwrap().unwrap().state, "open");
    }
    for dep in [&dep_landed_waiting_install, &dep_done] {
        let t = mk("ready", vec![], vec![&dep.id]);
        let claimed = claim(&t.id).unwrap();
        assert_eq!(claimed.state, "active");
        assert_eq!(claimed.owner, "worker@hub");
    }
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
    assert!(ro.get_task_item("hub-t1").unwrap().is_none());
    assert!(
        ro.list_task_items(&TaskItemFilter::default())
            .unwrap()
            .is_empty()
    );
    assert!(ro.get_task_detail("hub-t1").unwrap().is_none());
    assert!(
        ro.list_task_artifacts(&TaskArtifactFilter::default())
            .unwrap()
            .is_empty()
    );
    let snap = ro.export_task_snapshot("hub").unwrap();
    assert!(snap.items.is_empty());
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
    let snap = src.export_task_snapshot("hub-one").unwrap();

    let (dst, _, _dir2) = new_test_store();
    let counts = dst.import_task_snapshot("hub-two", &snap).unwrap();
    assert_eq!(counts.items, 2);
    assert_eq!(counts.deps, 1);
    assert_eq!(counts.refs, 1);
    assert_eq!(counts.artifacts, 1);
    assert_eq!(counts.prefixes_added, vec!["hub-one".to_string()]);

    let dst_meta = dst.task_meta("hub-two").unwrap();
    assert_eq!(dst_meta.store_host, "hub-two");
    assert!(dst_meta.prefixes.contains(&"hub-two".to_string()));
    assert!(dst_meta.prefixes.contains(&"hub-one".to_string()));

    // Original IDs preserved.
    assert!(dst.get_task_item("hub-one-t1").unwrap().is_some());
    assert!(dst.get_task_item("hub-one-t2").unwrap().is_some());

    // New allocations on hub-two start at hub-two-t1.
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
            None,
            "worker@laptop",
        )
        .unwrap();
    assert_eq!(claimed.state, "active");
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
    // An install needs a landing: a done task without landed_rev refuses.
    s.mutate_task_item(&item.id, None, |ctx| {
        ctx.item.state = "done".into();
        Ok(())
    })
    .unwrap();
    let err = s
        .record_task_install(
            &item.id,
            "laptop",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "manual",
            "lead@hub",
            "hub",
        )
        .unwrap_err();
    assert!(err.to_string().contains("without a landing"), "{err:#}");
    s.mutate_task_item(&item.id, None, |ctx| {
        ctx.item.landed_rev = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into();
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
    // The install is a badge: the state stays done.
    assert_eq!(updated.state, "done");
    assert_eq!(updated.installed_hosts, vec!["laptop".to_string()]);
    let detail = s.get_task_detail(&item.id).unwrap().unwrap();
    let note = detail.notes.last().unwrap();
    assert_eq!(note.meta.get("checked_on"), Some(&serde_json::json!("hub")));
}

#[test]
fn block_keeps_prev_state_and_fences_on_version() {
    let (s, _, _dir) = new_test_store();
    let item = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Blockable".into(),
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let claimed = s
        .claim_task_item(
            &item.id,
            "worker@hub",
            "hub",
            "worker",
            "",
            None,
            "worker@hub",
        )
        .unwrap();
    assert_eq!(claimed.state, "active");

    // A stale --if-version refuses with the item's state and owner now.
    let err = s
        .block_task_item(&item.id, "waiting on a rebuild", Some(1), "worker@hub")
        .unwrap_err();
    let conflict = err
        .downcast_ref::<TaskUpdateConflictError>()
        .expect("a version conflict");
    assert_eq!(conflict.expected, 1);
    assert_eq!(conflict.actual, Some(claimed.version));
    assert_eq!(conflict.state, "active");
    assert_eq!(conflict.owner, "worker@hub");

    let blocked = s
        .block_task_item(
            &item.id,
            "waiting on a rebuild",
            Some(claimed.version),
            "worker@hub",
        )
        .unwrap();
    assert_eq!(blocked.state, "blocked");
    assert_eq!(blocked.prev_state, "active");
    assert_eq!(blocked.blocked_reason, "waiting on a rebuild");

    // Re-blocking keeps prev_state and takes the new reason.
    let reblocked = s
        .block_task_item(&item.id, "still waiting", None, "worker@hub")
        .unwrap();
    assert_eq!(reblocked.prev_state, "active");
    assert_eq!(reblocked.blocked_reason, "still waiting");

    // A closed item cannot be blocked.
    s.mutate_task_item(&item.id, None, |ctx| {
        ctx.item.state = "done".into();
        ctx.item.prev_state.clear();
        Ok(())
    })
    .unwrap();
    let err = s
        .block_task_item(&item.id, "too late", None, "worker@hub")
        .unwrap_err();
    assert!(err.to_string().contains("reopen it first"), "{err:#}");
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
        ctx.item.state = "done".into();
        ctx.item.landed_rev = rev1.clone();
        Ok(())
    })
    .unwrap();

    // Recording under lowercase then uppercase must NOT create duplicate rows;
    // both upsert under the matching target_hosts spelling `"Laptop"`.
    let after1 = s
        .record_task_install(&item.id, "laptop", &rev1, "manual", "lead@hub", "hub")
        .unwrap();
    assert_eq!(after1.state, "done");
    assert_eq!(after1.installed_hosts, vec!["Laptop".to_string()]);

    let after2 = s
        .record_task_install(&item.id, "LAPTOP", &rev2, "manual", "lead@hub", "hub")
        .unwrap();
    assert_eq!(after2.state, "done");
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

    // Land t_landed and move t_other to done.
    s.mutate_task_item(&t_landed.id, None, |m| {
        m.item.state = "done".into();
        m.item.landed_rev = "a".repeat(40);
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
            ctx.item.check_rev = "abc1234".into();
            ctx.item.landed_rev = "def5678".into();
            Ok(())
        })
        .unwrap();
    let back = s.get_task_item(&report.id).unwrap().unwrap();
    assert_eq!(back, updated);
    assert_eq!(back.resolution, "send records the turn it started");
    assert_eq!(back.outcome, "commit");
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

// ---------------------------------------------------------------------------
// Schema v3 startup and pre-v3 refusal.
// ---------------------------------------------------------------------------

fn column_exists(conn: &Connection, table: &str, column: &str) -> bool {
    let n: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = ?"),
            [column],
            |r| r.get(0),
        )
        .unwrap();
    n > 0
}

#[test]
fn fresh_store_starts_at_v3_without_a_backup() {
    let dir = temp_dir();
    let path = dir.path().join("rmuxai.db");
    let s = Store::open(&path).unwrap();
    assert_eq!(s.task_meta("hub").unwrap().schema_version, 3);
    s.check_task_schema_current().unwrap();
    assert!(!dir.path().join("rmuxai.db.pre-v3").exists());
    let conn = Connection::open(&path).unwrap();
    for col in ["self_claimed", "green_revision", "blocked_by_decision"] {
        assert!(!column_exists(&conn, "task_items", col), "{col}");
    }
}

#[test]
fn pre_v3_store_fails_open_with_clear_message() {
    for ver in ["2", "1"] {
        let dir = temp_dir();
        let path = dir.path().join("rmuxai.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE task_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO task_meta (key, value) VALUES ('schema_version', '{ver}');
             CREATE TABLE task_items (id TEXT PRIMARY KEY, title TEXT NOT NULL, state TEXT NOT NULL);"
        ))
        .unwrap();
        drop(conn);

        let want = format!(
            "task store ({}) is schema v{ver}; discard it, or drain it on rmuxai build f532c23 against an f532c23 hub before upgrading to v3",
            path.display()
        );
        let err = match Store::open(&path) {
            Ok(_) => panic!("expected Store::open to refuse v{ver} DB"),
            Err(e) => e,
        };
        let msg = format!("{err:#}");
        assert!(msg.contains(&want), "v{ver} open err = {msg}");

        let ro_err = match Store::open_read_only(&path) {
            Ok(_) => panic!("expected Store::open_read_only to refuse v{ver} DB"),
            Err(e) => e,
        };
        let ro_msg = format!("{ro_err:#}");
        assert!(
            ro_msg.contains(&want),
            "v{ver} open_read_only err = {ro_msg}"
        );
    }
}

#[test]
fn task_report_links_round_trip() {
    let (s, _, _dir) = new_test_store();
    let r = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "report".into(),
                kind: "report".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let t = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "fix".into(),
                created_by: "lead@hub".into(),
                resolves: vec![r.id.clone()],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(t.links.len(), 1);
    assert_eq!(t.links[0].report_id, r.id);
    assert_eq!(t.links[0].kind, "resolves");
    let listed = s
        .list_task_items(&TaskItemFilter {
            kind: "report".into(),
            ..Default::default()
        })
        .unwrap();
    let rr = listed.iter().find(|x| x.id == r.id).unwrap();
    assert_eq!(rr.links.len(), 1);
    assert_eq!(s.open_children_count(&t.id).unwrap(), 0);
}

#[test]
fn task_budget_evidence_check_runs_and_reconcile_alerts_roundtrip() {
    let (s, _, _dir) = new_test_store();
    let t = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Meter test".into(),
                source: "rmuxai".into(),
                created_by: "lead@hub".into(),
                budget_secs: 3600,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(t.budget_secs, 3600);
    assert_eq!(t.check_runs, 0);
    assert!(t.last_evidence_at.is_zero());

    let claimed = s
        .claim_task_item_with_budget(
            &t.id,
            "worker@hub",
            "hub",
            "worker",
            "lead@hub",
            None,
            Some(5400),
            "lead@hub",
        )
        .unwrap();
    assert_eq!(claimed.budget_secs, 5400);
    assert!(!claimed.last_evidence_at.is_zero());
    let v_after_claim = claimed.version;

    // Adding a note updates last_evidence_at without bumping version.
    let noted = s
        .add_task_note(
            &t.id,
            None,
            &NewTaskNote {
                kind: "note".into(),
                author: "worker@hub".into(),
                body: "progress update".into(),
                meta: Default::default(),
            },
        )
        .unwrap();
    assert_eq!(noted.version, v_after_claim);
    assert!(!noted.last_evidence_at.is_zero());

    // Attach head ref so check can pass on second run.
    let rev = "0123456789abcdef0123456789abcdef01234567";
    let _ = s
        .mutate_task_item(&t.id, None, |ctx| {
            attach_ref_tx(
                ctx.tx,
                &t.id,
                &NewTaskRef {
                    source: "rmuxai".into(),
                    line: "main".into(),
                    revision: rev.into(),
                    subject: "head".into(),
                    verified_on: "hub".into(),
                    published: false,
                    source_url: "github.com/example/rmuxai".into(),
                },
                ctx.now,
            )?;
            Ok(())
        })
        .unwrap();
    let v_after_ref = s.get_task_item(&t.id).unwrap().unwrap().version;

    // Record a failing check: increments check_runs without bumping version.
    let (after_fail, passed_fail, _) = s
        .record_task_check(
            &TaskCheckInput {
                item_id: t.id.clone(),
                job_id: 1,
                job_host: "hub".into(),
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "abc".into(),
                cwd: "/srv/rmuxai".into(),
                source_dir: "/srv/rmuxai".into(),
                source: "rmuxai".into(),
                revision: rev.into(),
                local_changes: 0,
                exit_code: Some(1),
                not_run: false,
                author: "worker@hub".into(),
                expected_version: None,
            },
            |_| {
                Some(RegisteredCheck {
                    name: "rmuxai-check",
                    sha256: "",
                })
            },
        )
        .unwrap();
    assert!(!passed_fail);
    assert_eq!(after_fail.check_runs, 1);
    assert_eq!(after_fail.version, v_after_ref);

    // Record a passing check: increments check_runs to 2 and stamps check_rev.
    let (after_pass, passed_ok, _) = s
        .record_task_check(
            &TaskCheckInput {
                item_id: t.id.clone(),
                job_id: 2,
                job_host: "hub".into(),
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "abc".into(),
                cwd: "/srv/rmuxai".into(),
                source_dir: "/srv/rmuxai".into(),
                source: "rmuxai".into(),
                revision: rev.into(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                author: "worker@hub".into(),
                expected_version: None,
            },
            |_| {
                Some(RegisteredCheck {
                    name: "rmuxai-check",
                    sha256: "",
                })
            },
        )
        .unwrap();
    assert!(passed_ok);
    assert_eq!(after_pass.check_runs, 2);

    // Reconcile alert keys persist, deduplicate, and auto-clear when no longer active.
    assert!(s.list_reconcile_alerts().unwrap().is_empty());
    let mut active = std::collections::BTreeSet::new();
    active.insert("budget:hub-t1:1:5400".to_string());
    active.insert("stale:hub-t1:100".to_string());
    s.sync_reconcile_alerts(&active, &["budget:hub-t1:1:5400".to_string()], Time::now())
        .unwrap();
    let got = s.list_reconcile_alerts().unwrap();
    assert_eq!(got.len(), 1);
    assert!(got.contains_key("budget:hub-t1:1:5400"));

    // When active drops the budget key, sync removes it cleanly.
    let active2 = std::collections::BTreeSet::new();
    s.sync_reconcile_alerts(&active2, &[], Time::now()).unwrap();
    assert!(s.list_reconcile_alerts().unwrap().is_empty());
}

#[test]
fn task_awaiting_review_persists_exports_imports_and_clears_on_claim() {
    let (s, _, _dir) = new_test_store();
    let created = s
        .create_task_item(
            "hub",
            &NewTaskItem {
                title: "Reviewable work".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!created.awaiting_review);

    let claimed = s
        .claim_task_item(
            &created.id,
            "worker@hub",
            "hub",
            "worker",
            "lead@hub",
            Some(created.version),
            "worker@hub",
        )
        .unwrap();
    assert!(!claimed.awaiting_review);

    let (marked, ()) = s
        .mutate_task_item(&claimed.id, Some(claimed.version), |ctx| {
            ctx.item.awaiting_review = true;
            Ok(())
        })
        .unwrap();
    assert!(marked.awaiting_review);
    assert!(
        s.get_task_item(&claimed.id)
            .unwrap()
            .unwrap()
            .awaiting_review
    );

    // Export + import into a fresh store preserves awaiting_review.
    let snap = s.export_task_snapshot("hub").unwrap();
    let (s2, _, _dir2) = new_test_store();
    s2.import_task_snapshot("hub", &snap).unwrap();
    assert!(
        s2.get_task_item(&claimed.id)
            .unwrap()
            .unwrap()
            .awaiting_review
    );

    // Releasing to open and reclaiming clears awaiting_review.
    let (released, ()) = s
        .mutate_task_item(&marked.id, Some(marked.version), |ctx| {
            ctx.item.state = "open".into();
            ctx.item.owner.clear();
            ctx.item.claim_host.clear();
            ctx.item.claim_agent.clear();
            Ok(())
        })
        .unwrap();
    let reclaimed = s
        .claim_task_item(
            &released.id,
            "worker2@hub",
            "hub",
            "worker2",
            "lead@hub",
            Some(released.version),
            "worker2@hub",
        )
        .unwrap();
    assert!(!reclaimed.awaiting_review);
}
