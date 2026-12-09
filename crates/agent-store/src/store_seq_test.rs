use std::collections::BTreeSet;

use rusqlite::Connection;
use tempfile::tempdir;

use crate::gotime::Time;
use crate::manage::UsageRow;
use crate::models::{Agent, Friction, StateEntry};
use crate::session_reports::{PUBLISHED_SESSION_EVENTS, SessionReport};
use crate::sqlite::Store;
use crate::store_seq::{STORE_META_TABLE, StoreSeqReader};
use crate::tree::open_read_only;

fn open_temp_store() -> (tempfile::TempDir, std::path::PathBuf, Store) {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("rmuxai.db");
    let store = Store::open(&db_path).unwrap();
    (dir, db_path, store)
}

#[test]
fn write_seq_advances_on_tracked_tables_and_rolls_back() {
    let (_dir, _db_path, store) = open_temp_store();
    assert_eq!(store.write_seq().unwrap(), Some(0));

    // Agent creation touches agents + runs + agent_events in one tx.
    store
        .create_agent(&Agent {
            name: "alpha".into(),
            session_name: "agent-alpha".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let after_agent = store.write_seq().unwrap().unwrap();
    assert!(after_agent > 0, "create_agent must advance store_meta.seq");

    // Friction add advances seq.
    let mut f = Friction {
        uid: "u1".into(),
        host: "workstation".into(),
        filed_by: "alpha".into(),
        summary: "test friction".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: Time::now(),
        updated_at: Time::now(),
        ..Default::default()
    };
    store.add_friction(&mut f).unwrap();
    let after_friction = store.write_seq().unwrap().unwrap();
    assert!(after_friction > after_agent);

    // State set, update, and delete advance seq.
    store
        .set_state(&StateEntry {
            agent_name: "alpha".into(),
            key: "k".into(),
            value: "v1".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    let after_set = store.write_seq().unwrap().unwrap();
    assert!(after_set > after_friction);
    store
        .set_state(&StateEntry {
            agent_name: "alpha".into(),
            key: "k".into(),
            value: "v2".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    let after_upd = store.write_seq().unwrap().unwrap();
    assert!(after_upd > after_set);
    store.delete_state_key("alpha", "k").unwrap();
    let after_del = store.write_seq().unwrap().unwrap();
    assert!(after_del > after_upd);

    // Rolled-back transaction must NOT advance seq.
    let res: anyhow::Result<()> = store.in_tx(|tx| {
        tx.execute(
            "INSERT INTO state (agent_name, key, value, updated_at) VALUES ('alpha', 'rb', '1', '2026-01-01T00:00:00Z')",
            [],
        )?;
        anyhow::bail!("intentional rollback")
    });
    assert!(res.is_err());
    assert_eq!(
        store.write_seq().unwrap(),
        Some(after_del),
        "rolled-back transaction must leave store_meta.seq unchanged"
    );
}

#[test]
fn write_seq_ignores_session_usage_checkpoint_reopen_and_non_published_session_reports() {
    let (_dir, db_path, store) = open_temp_store();
    let base = store.write_seq().unwrap().unwrap();

    // Read-side transcript scan cache must NOT advance seq.
    store
        .set_session_usage(&[UsageRow {
            path: "/tmp/t.jsonl".into(),
            size: 123,
            scan: "{}".into(),
        }])
        .unwrap();
    assert_eq!(store.write_seq().unwrap(), Some(base));

    store
        .forget_session_usage(&["/tmp/t.jsonl".to_string()])
        .unwrap();
    assert_eq!(store.write_seq().unwrap(), Some(base));

    // WAL checkpoint must NOT advance seq.
    {
        let conn = store.conn();
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
    }
    assert_eq!(store.write_seq().unwrap(), Some(base));

    // Reopening an already-migrated DB must NOT advance seq.
    let reopened = Store::open(&db_path).unwrap();
    assert_eq!(reopened.write_seq().unwrap(), Some(base));
    drop(reopened);

    // Non-published tool-call session_reports must NOT advance seq (insert or update).
    let t1 = Time::now();
    store
        .record_session_report(&SessionReport {
            session_id: "sess-1".into(),
            harness: "claude".into(),
            status: "processing".into(),
            event: "PreToolUse".into(),
            at: t1,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        store.write_seq().unwrap(),
        Some(base),
        "PreToolUse insert must not advance store_meta.seq"
    );

    store
        .record_session_report(&SessionReport {
            session_id: "sess-1".into(),
            harness: "claude".into(),
            status: "processing".into(),
            event: "PostToolUse".into(),
            at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        store.write_seq().unwrap(),
        Some(base),
        "PostToolUse update must not advance store_meta.seq"
    );

    // Every event in PUBLISHED_SESSION_EVENTS MUST advance seq (insert + update).
    let mut prev = base;
    for (i, ev) in PUBLISHED_SESSION_EVENTS.iter().enumerate() {
        store
            .record_session_report(&SessionReport {
                session_id: format!("pub-sess-{i}"),
                harness: "claude".into(),
                status: "processing".into(),
                event: (*ev).to_string(),
                at: Time::now(),
                ..Default::default()
            })
            .unwrap();
        let next = store.write_seq().unwrap().unwrap();
        assert!(
            next > prev,
            "insert of published event {ev} must advance seq"
        );
        prev = next;

        // Updating an existing row with a published event must also advance seq.
        store
            .record_session_report(&SessionReport {
                session_id: "sess-1".into(),
                harness: "claude".into(),
                status: "idle".into(),
                event: (*ev).to_string(),
                at: Time::now(),
                ..Default::default()
            })
            .unwrap();
        let next2 = store.write_seq().unwrap().unwrap();
        assert!(
            next2 > prev,
            "update with published event {ev} must advance seq"
        );
        prev = next2;
    }

    // DELETE on session_reports (e.g. manage prune) advances seq unconditionally.
    {
        let conn = store.conn();
        conn.execute(
            "DELETE FROM session_reports WHERE session_id = 'sess-1'",
            [],
        )
        .unwrap();
    }
    let after_del = store.write_seq().unwrap().unwrap();
    assert!(
        after_del > prev,
        "DELETE on session_reports must advance seq"
    );
}

#[test]
fn write_seq_covers_every_non_excluded_table_and_excludes_store_meta_from_counts() {
    let (_dir, _db_path, store) = open_temp_store();

    let counts = store.table_counts().unwrap();
    assert!(
        !counts.contains_key(STORE_META_TABLE),
        "table_counts must exclude internal store_meta table"
    );

    let conn = store.conn();
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap();
    let tables: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();

    let mut tstmt = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '_rmux_seq_%'",
        )
        .unwrap();
    let triggers: BTreeSet<String> = tstmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();

    for table in tables {
        if table == STORE_META_TABLE || table == "session_usage" {
            for tag in ["ins", "upd", "del"] {
                let trig = format!("_rmux_seq_{tag}_{table}");
                assert!(
                    !triggers.contains(&trig),
                    "excluded table {table} must not have trigger {trig}"
                );
            }
        } else {
            for tag in ["ins", "upd", "del"] {
                let trig = format!("_rmux_seq_{tag}_{table}");
                assert!(
                    triggers.contains(&trig),
                    "tracked table {table} missing trigger {trig}"
                );
            }
        }
    }
}

#[test]
fn store_seq_reader_sees_cross_connection_writes_replacement_and_legacy_db() {
    let (dir, db_path, store) = open_temp_store();
    let reader = StoreSeqReader::open(&db_path).unwrap();
    assert_eq!(reader.read_seq().unwrap(), Some(0));

    // Commit on a separate connection; dedicated read-only reader sees it immediately.
    let writer = Store::open(&db_path).unwrap();
    let mut f = Friction {
        uid: "u-cross".into(),
        host: "workstation".into(),
        filed_by: "a".into(),
        summary: "cross-conn".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: Time::now(),
        updated_at: Time::now(),
        ..Default::default()
    };
    writer.add_friction(&mut f).unwrap();
    let seq1 = reader.read_seq().unwrap().unwrap();
    assert!(seq1 > 0);
    assert_eq!(store.write_seq().unwrap(), Some(seq1));

    // Replacing db_path via atomic rename (different inode) causes StoreSeqReader
    // to reopen transparently and observe the new DB's seq.
    let alt_path = dir.path().join("replacement.db");
    {
        let alt = Store::open(&alt_path).unwrap();
        for i in 0..5 {
            let mut f = Friction {
                uid: format!("u-alt-{i}"),
                host: "workstation".into(),
                filed_by: "b".into(),
                summary: format!("alt-{i}"),
                kind: "bug".into(),
                status: "open".into(),
                created_at: Time::now(),
                updated_at: Time::now(),
                ..Default::default()
            };
            alt.add_friction(&mut f).unwrap();
        }
        assert!(alt.write_seq().unwrap().unwrap() >= 5);
    }
    drop(writer);
    drop(store);
    // Clean stale WAL/SHM sidecars when replacing the SQLite file atomically.
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
    std::fs::rename(&alt_path, &db_path).unwrap();
    let seq_replaced = reader.read_seq().unwrap().unwrap();
    assert!(
        seq_replaced >= 5,
        "reader must reopen after DB inode replacement (got {seq_replaced})"
    );

    // Pre-migration legacy DB lacking store_meta returns Ok(None) cleanly.
    let legacy_path = dir.path().join("legacy.db");
    {
        let c = Connection::open(&legacy_path).unwrap();
        c.execute_batch(
            "CREATE TABLE agents (name TEXT PRIMARY KEY, session_name TEXT NOT NULL, backend TEXT NOT NULL, created_at TEXT NOT NULL);",
        )
        .unwrap();
    }
    let legacy_ro = open_read_only(&legacy_path).unwrap();
    assert_eq!(legacy_ro.write_seq().unwrap(), None);
    let legacy_reader = StoreSeqReader::open(&legacy_path).unwrap();
    assert_eq!(legacy_reader.read_seq().unwrap(), None);
}

#[test]
fn migrate_upgrades_existing_db_past_end_reason_early_return() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("pre-seq.db");
    // Open once via Store::open (creates full schema including agent_events.end_reason),
    // then strip store_meta and _rmux_seq_* triggers to simulate an existing DB from
    // before t186 where `add_column("agent_events", "end_reason")` returns `false`.
    {
        let s = Store::open(&db_path).unwrap();
        let conn = s.conn();
        let triggers: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '_rmux_seq_%'",
            )
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for t in triggers {
            conn.execute_batch(&format!("DROP TRIGGER IF EXISTS \"{t}\";"))
                .unwrap();
        }
        conn.execute_batch("DROP TABLE IF EXISTS store_meta;")
            .unwrap();
    }

    // Reopening via Store::open must install store_meta + all triggers cleanly.
    let upgraded = Store::open(&db_path).unwrap();
    assert_eq!(upgraded.write_seq().unwrap(), Some(0));
    let mut f = Friction {
        uid: "u-upg".into(),
        host: "workstation".into(),
        filed_by: "a".into(),
        summary: "after upgrade".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: Time::now(),
        updated_at: Time::now(),
        ..Default::default()
    };
    upgraded.add_friction(&mut f).unwrap();
    assert!(upgraded.write_seq().unwrap().unwrap() > 0);
}
