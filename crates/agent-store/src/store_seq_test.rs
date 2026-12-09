use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use rusqlite::Connection;
use tempfile::tempdir;

use crate::findings::Finding;
use crate::gotime::Time;
use crate::manage::UsageRow;
use crate::models::{Agent, CommandRecord, Friction, StateEntry};
use crate::session_reports::{PUBLISHED_SESSION_EVENTS, SessionReport};
use crate::sqlite::Store;
use crate::store_seq::{
    SEQ_SLICE_AGENTS, SEQ_SLICE_DECISIONS, SEQ_SLICE_FINDINGS, SEQ_SLICE_FLEET, SEQ_SLICE_FRICTION,
    SEQ_SLICE_JOBS, SEQ_SLICE_PRACTICE, SEQ_SLICE_SESSIONS, SEQ_SLICE_TASKS, STORE_META_TABLE,
    STORE_SLICE_SEQ_TABLE, StoreSeqReader, StoreWriteBarrier, TRACKED_SEQ_SLICES,
    TRACKED_SEQ_TABLES, TRACKED_TABLE_SLICES, TRIGGER_SCHEMA_VERSION, canonicalize_db_path,
};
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
    assert_eq!(store.trigger_ver().unwrap(), Some(TRIGGER_SCHEMA_VERSION));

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
fn write_seq_ignores_command_log_session_usage_checkpoint_reopen_and_non_published_session_reports()
{
    let (_dir, db_path, store) = open_temp_store();
    let base = store.write_seq().unwrap().unwrap();

    // Per-CLI command_log rows (written on every read-only CLI invocation) must NOT advance seq.
    let mut rec = CommandRecord {
        started_at: Time::now(),
        duration_ms: 5,
        host: "workstation".into(),
        cwd: "/tmp".into(),
        args: vec!["list".into(), "--json".into()],
        ..Default::default()
    };
    store.log_command(&mut rec).unwrap();
    assert_eq!(
        store.write_seq().unwrap(),
        Some(base),
        "command_log insert must not advance store_meta.seq"
    );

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
    store.wal_checkpoint("TRUNCATE").unwrap();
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
fn write_seq_matches_explicit_allowlist_and_leaves_unlisted_tables_untracked() {
    let (_dir, db_path, store) = open_temp_store();

    let counts = store.table_counts().unwrap();
    assert!(
        !counts.contains_key(STORE_META_TABLE),
        "table_counts must exclude internal store_meta table"
    );
    assert!(
        !counts.contains_key(STORE_SLICE_SEQ_TABLE),
        "table_counts must exclude internal store_slice_seq table"
    );

    // TRACKED_SEQ_TABLES and TRACKED_TABLE_SLICES must stay in 1:1 sync.
    let tables_from_pairs: Vec<&str> = TRACKED_TABLE_SLICES.iter().map(|(t, _)| *t).collect();
    assert_eq!(tables_from_pairs, TRACKED_SEQ_TABLES);
    let known_slices: BTreeSet<&str> = TRACKED_SEQ_SLICES.iter().copied().collect();
    for &(table, slice) in TRACKED_TABLE_SLICES {
        assert!(
            known_slices.contains(slice),
            "table {table} maps to unknown slice {slice}"
        );
    }

    // Create an extra table not in TRACKED_SEQ_TABLES and reopen: it must stay untracked.
    {
        let conn = store.conn();
        conn.execute_batch("CREATE TABLE future_read_cache (k TEXT PRIMARY KEY, v TEXT);")
            .unwrap();
    }
    let _reopened = Store::open(&db_path).unwrap();

    let conn = store.conn();
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap();
    let tables: BTreeSet<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();

    // Every allowlisted table must actually exist in our migrated schema.
    for &t in TRACKED_SEQ_TABLES {
        assert!(
            tables.contains(t),
            "TRACKED_SEQ_TABLES lists unknown table {t}"
        );
    }

    let allowlist: BTreeSet<&str> = TRACKED_SEQ_TABLES.iter().copied().collect();
    assert!(!allowlist.contains("command_log"));
    assert!(!allowlist.contains("session_usage"));
    assert!(!allowlist.contains(STORE_META_TABLE));
    assert!(!allowlist.contains(STORE_SLICE_SEQ_TABLE));
    assert!(!allowlist.contains("future_read_cache"));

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

    let mut expected_triggers = BTreeSet::new();
    for &table in TRACKED_SEQ_TABLES {
        for tag in ["ins", "upd", "del"] {
            expected_triggers.insert(format!("_rmux_seq_{tag}_{table}"));
        }
    }
    assert_eq!(
        triggers, expected_triggers,
        "trigger set must match TRACKED_SEQ_TABLES exactly"
    );
}

#[test]
fn trigger_ver_upgrades_only_and_never_downgrades() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("ver.db");

    // 1. Simulate a v1 store_meta (no trigger_ver / no store_slice_seq, v1-only triggers)
    //    that also had a stale `_rmux_seq_ins_command_log` trigger.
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
        conn.execute_batch(
            "DROP TABLE store_meta;
             DROP TABLE IF EXISTS store_slice_seq;
             CREATE TABLE store_meta (id INTEGER PRIMARY KEY CHECK (id = 1), seq INTEGER NOT NULL DEFAULT 0);
             INSERT INTO store_meta (id, seq) VALUES (1, 42);
             CREATE TRIGGER \"_rmux_seq_ins_friction\" AFTER INSERT ON \"friction\"
                BEGIN UPDATE store_meta SET seq = seq + 1 WHERE id = 1; END;
             CREATE TRIGGER \"_rmux_seq_ins_command_log\" AFTER INSERT ON \"command_log\"
                BEGIN UPDATE store_meta SET seq = seq + 1 WHERE id = 1; END;",
        )
        .unwrap();
        // Pre-v2 read-only reader must fall back cleanly to total seq with empty slices.
        let ro = StoreSeqReader::open(&db_path).unwrap();
        let snap = ro.read_snapshot().unwrap().unwrap();
        assert_eq!(snap.total, 42);
        assert!(snap.slices.is_empty());
    }
    let upgraded = Store::open(&db_path).unwrap();
    assert_eq!(
        upgraded.write_seq().unwrap(),
        Some(42),
        "upgrading trigger_ver must preserve existing store_meta.seq"
    );
    assert_eq!(
        upgraded.trigger_ver().unwrap(),
        Some(TRIGGER_SCHEMA_VERSION)
    );
    let snap = upgraded.write_seq_snapshot().unwrap().unwrap();
    assert_eq!(snap.total, 42);
    for &slice in TRACKED_SEQ_SLICES {
        assert_eq!(
            snap.slices.get(slice),
            Some(&0),
            "upgrade to v2 must seed store_slice_seq[{slice}]"
        );
    }
    {
        let conn = upgraded.conn();
        let stale: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name = '_rmux_seq_ins_command_log'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            stale, 0,
            "stale non-allowlisted trigger must be dropped on upgrade"
        );
    }
    drop(upgraded);

    // 2. Simulate a newer binary bumping trigger_ver and adding a newer trigger.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(&format!(
            "UPDATE store_meta SET trigger_ver = {} WHERE id = 1;
             CREATE TABLE future_v2_tbl (id INTEGER PRIMARY KEY);
             CREATE TRIGGER \"_rmux_seq_ins_future_v2_tbl\" AFTER INSERT ON \"future_v2_tbl\"
                BEGIN UPDATE store_meta SET seq = seq + 1 WHERE id = 1; END;",
            TRIGGER_SCHEMA_VERSION + 10
        ))
        .unwrap();
    }
    // Reopening with this older binary must NOT downgrade trigger_ver or drop newer triggers.
    let older = Store::open(&db_path).unwrap();
    assert_eq!(
        older.trigger_ver().unwrap(),
        Some(TRIGGER_SCHEMA_VERSION + 10)
    );
    {
        let conn = older.conn();
        let kept: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name = '_rmux_seq_ins_future_v2_tbl'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            kept, 1,
            "older binary must never downgrade triggers from a newer trigger_ver"
        );
    }
}

#[test]
fn reopening_migrated_db_leaves_schema_version_and_data_version_unchanged() {
    let (_dir, db_path, _store) = open_temp_store();
    let observer = Connection::open(&db_path).unwrap();
    let sv_before: i64 = observer
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap();
    let dv_before: i64 = observer
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();

    // Reopening an already-migrated DB must perform zero writes.
    let _reopened = Store::open(&db_path).unwrap();
    let sv_after: i64 = observer
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap();
    let dv_after: i64 = observer
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();

    assert_eq!(
        sv_before, sv_after,
        "reopening a migrated DB must not bump PRAGMA schema_version"
    );
    assert_eq!(
        dv_before, dv_after,
        "reopening a migrated DB must not bump PRAGMA data_version"
    );
}

#[test]
fn write_barrier_waits_for_inflight_wal_commit_and_emits_zero_writes() {
    let (_dir, db_path, _store) = open_temp_store();
    let reader = StoreSeqReader::open(&db_path).unwrap();
    let barrier = StoreWriteBarrier::open(&db_path).unwrap();
    assert_eq!(reader.read_seq().unwrap(), Some(0));

    // Uncontested barrier leaves schema_version and data_version untouched.
    let observer = Connection::open(&db_path).unwrap();
    let sv0: i64 = observer
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap();
    let dv0: i64 = observer
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();
    barrier.wait().unwrap();
    let sv1: i64 = observer
        .query_row("PRAGMA schema_version", [], |r| r.get(0))
        .unwrap();
    let dv1: i64 = observer
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!((sv0, dv0), (sv1, dv1));

    // Hold an active write transaction in Thread 1, start barrier.wait() in Thread 2,
    // deterministically verify barrier enters `BEGIN IMMEDIATE` and contends on
    // WAL_WRITE_LOCK before Thread 1 commits, then verify reader immediately sees seq > 0.
    let (locked_tx, locked_rx) = mpsc::channel::<()>();
    let (contended_tx, contended_rx) = mpsc::channel::<()>();
    let (commit_tx, commit_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<anyhow::Result<()>>();
    let committed = Arc::new((Mutex::new(false), Condvar::new()));
    let committed_writer = Arc::clone(&committed);
    let committed_busy = Arc::clone(&committed);

    // Install a deterministic SQLite busy handler on the barrier connection so
    // the test proves `BEGIN IMMEDIATE` actually encountered WAL_WRITE_LOCK
    // contention before releasing the writer's COMMIT (zero sleeps).
    let contended_tx = Mutex::new(Some(contended_tx));
    barrier
        .set_busy_handler_for_test(Some(move |_retries: i32| {
            if let Some(tx) = contended_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let (lock, cvar) = &*committed_busy;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (next, res) = cvar.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = next;
                if res.timed_out() {
                    return false;
                }
            }
            true
        }))
        .unwrap();

    let db_writer = db_path.clone();
    let writer_thread = std::thread::spawn(move || {
        let conn = Connection::open(&db_writer).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        conn.execute(
            "INSERT INTO host_state (key, value, updated_at) VALUES ('focus', 'worker', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        locked_tx.send(()).unwrap();
        commit_rx.recv().unwrap();
        conn.execute_batch("COMMIT;").unwrap();
        let (lock, cvar) = &*committed_writer;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    });

    locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // Uncommitted write is not yet visible to readers.
    assert_eq!(reader.read_seq().unwrap(), Some(0));

    let barrier_thread = std::thread::spawn(move || {
        let res = barrier.wait();
        let _ = done_tx.send(res);
    });

    // Wait until SQLite invokes barrier's busy_handler — deterministic proof
    // that barrier.wait() is blocked inside `BEGIN IMMEDIATE` on WAL_WRITE_LOCK.
    contended_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("barrier must contend on WAL_WRITE_LOCK before writer commits");
    // Still uncommitted; barrier must still be waiting.
    assert!(done_rx.try_recv().is_err());

    // Release writer commit; barrier finishes cleanly once the WAL header is visible.
    commit_tx.send(()).unwrap();
    writer_thread.join().unwrap();
    let barrier_res = done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    barrier_thread.join().unwrap();
    barrier_res.unwrap();

    assert!(
        reader.read_seq().unwrap().unwrap() > 0,
        "reader must see committed seq immediately after write barrier returns"
    );
}

#[test]
fn per_slice_counters_track_all_five_slices_independently() {
    let (_dir, db_path, store) = open_temp_store();
    let reader = StoreSeqReader::open(&db_path).unwrap();

    let s0 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s0.total, 0);
    assert_eq!(
        s0.slices,
        BTreeMap::from([
            (SEQ_SLICE_AGENTS.to_string(), 0),
            (SEQ_SLICE_DECISIONS.to_string(), 0),
            (SEQ_SLICE_FINDINGS.to_string(), 0),
            (SEQ_SLICE_FLEET.to_string(), 0),
            (SEQ_SLICE_FRICTION.to_string(), 0),
            (SEQ_SLICE_JOBS.to_string(), 0),
            (SEQ_SLICE_PRACTICE.to_string(), 0),
            (SEQ_SLICE_SESSIONS.to_string(), 0),
            (SEQ_SLICE_TASKS.to_string(), 0),
        ])
    );

    // 1. Agents slice (`agents` + `runs` + `agent_events`).
    store
        .create_agent(&Agent {
            name: "alpha".into(),
            session_name: "agent-alpha".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let s1 = reader.read_snapshot().unwrap().unwrap();
    assert!(s1.slices[SEQ_SLICE_AGENTS] > 0);
    assert_eq!(s1.slices[SEQ_SLICE_SESSIONS], 0);
    assert_eq!(s1.slices[SEQ_SLICE_FRICTION], 0);
    assert_eq!(s1.slices[SEQ_SLICE_TASKS], 0);
    assert_eq!(s1.slices[SEQ_SLICE_DECISIONS], 0);

    // 2. Sessions slice (`session_reports` published event).
    store
        .record_session_report(&SessionReport {
            session_id: "sess-slice".into(),
            harness: "claude".into(),
            status: "idle".into(),
            event: "Stop".into(),
            at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let s2 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s2.slices[SEQ_SLICE_AGENTS], s1.slices[SEQ_SLICE_AGENTS]);
    assert!(s2.slices[SEQ_SLICE_SESSIONS] > 0);
    assert_eq!(s2.slices[SEQ_SLICE_FRICTION], 0);

    // 3. Friction slice (`friction`).
    let mut f = Friction {
        uid: "u-slice".into(),
        host: "workstation".into(),
        filed_by: "alpha".into(),
        summary: "slice test".into(),
        kind: "bug".into(),
        status: "open".into(),
        created_at: Time::now(),
        updated_at: Time::now(),
        ..Default::default()
    };
    store.add_friction(&mut f).unwrap();
    let s3 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s3.slices[SEQ_SLICE_AGENTS], s2.slices[SEQ_SLICE_AGENTS]);
    assert_eq!(s3.slices[SEQ_SLICE_SESSIONS], s2.slices[SEQ_SLICE_SESSIONS]);
    assert!(s3.slices[SEQ_SLICE_FRICTION] > 0);
    assert_eq!(s3.slices[SEQ_SLICE_TASKS], 0);
    assert_eq!(s3.slices[SEQ_SLICE_DECISIONS], 0);

    // 4. Tasks slice (`task_meta` / `task_items`).
    {
        let conn = store.conn();
        conn.execute(
            "INSERT OR REPLACE INTO task_meta (key, value) VALUES ('probe', '1')",
            [],
        )
        .unwrap();
    }
    let s4 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s4.slices[SEQ_SLICE_FRICTION], s3.slices[SEQ_SLICE_FRICTION]);
    assert!(s4.slices[SEQ_SLICE_TASKS] > 0);
    assert_eq!(s4.slices[SEQ_SLICE_DECISIONS], 0);

    // 5. Decisions slice (`decisions`).
    {
        let conn = store.conn();
        conn.execute(
            "INSERT INTO decisions (id, question, question_sha256, asked_by, asked_at, status) \
             VALUES ('h-d1', 'pick?', '00', 'alpha', '2026-01-01T00:00:00Z', 'open')",
            [],
        )
        .unwrap();
    }
    let s5 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s5.slices[SEQ_SLICE_TASKS], s4.slices[SEQ_SLICE_TASKS]);
    assert!(s5.slices[SEQ_SLICE_DECISIONS] > 0);
    assert_eq!(s5.slices[SEQ_SLICE_JOBS], 0);
    assert_eq!(s5.slices[SEQ_SLICE_FINDINGS], 0);
    assert_eq!(s5.slices[SEQ_SLICE_FLEET], 0);

    // 6. Jobs slice (`jobs`) moves independently of `agents`.
    let mut job = crate::jobs::Job {
        script: "/tmp/check.sh".into(),
        by: "alpha".into(),
        started_at: Time::now(),
        unit: "job-1.scope".into(),
        ..Default::default()
    };
    store.create_job(&mut job).unwrap();
    let s6 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s6.slices[SEQ_SLICE_AGENTS], s5.slices[SEQ_SLICE_AGENTS]);
    assert!(s6.slices[SEQ_SLICE_JOBS] > 0);
    assert_eq!(s6.slices[SEQ_SLICE_FINDINGS], 0);
    assert_eq!(s6.slices[SEQ_SLICE_FLEET], 0);

    // 7. Findings slice (`findings`) moves independently of `agents` and `jobs`.
    store
        .add_finding(&Finding {
            uid: "f-slice".into(),
            host: "workstation".into(),
            filed_by: "alpha".into(),
            project: "proj".into(),
            kind: "bug".into(),
            summary: "slice finding".into(),
            ..Default::default()
        })
        .unwrap();
    let s7 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s7.slices[SEQ_SLICE_AGENTS], s6.slices[SEQ_SLICE_AGENTS]);
    assert_eq!(s7.slices[SEQ_SLICE_JOBS], s6.slices[SEQ_SLICE_JOBS]);
    assert!(s7.slices[SEQ_SLICE_FINDINGS] > 0);
    assert_eq!(s7.slices[SEQ_SLICE_FLEET], 0);

    // 8. Fleet slice (`host_state`) moves independently of `agents`/`jobs`/`findings`.
    store.set_host_state("focus", "alpha").unwrap();
    let s8 = reader.read_snapshot().unwrap().unwrap();
    assert_eq!(s8.slices[SEQ_SLICE_AGENTS], s7.slices[SEQ_SLICE_AGENTS]);
    assert_eq!(s8.slices[SEQ_SLICE_FINDINGS], s7.slices[SEQ_SLICE_FINDINGS]);
    assert!(s8.slices[SEQ_SLICE_FLEET] > 0);
    assert_eq!(
        s8.total,
        s8.slices.values().sum::<i64>(),
        "total seq must equal sum of all per-slice counters on a fresh v3 store"
    );
}

#[test]
fn store_in_tx_immediate_waits_under_wal_contention_without_immediate_sqlite_busy() {
    let (_dir, db_path, store) = open_temp_store();

    // Verify `prune(..., dry_run = true)` remains read-safe on a read-only store.
    let ro = open_read_only(&db_path).unwrap();
    let dry = ro.prune(&Time::now(), true).unwrap();
    assert!(dry.rows.is_empty());
    drop(ro);

    // Hold WAL_WRITE_LOCK on an external connection (simulating a concurrent
    // writer or WAL write barrier).
    let (locked_tx, locked_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (contended_tx, contended_rx) = mpsc::channel::<()>();
    let released = Arc::new((Mutex::new(false), Condvar::new()));
    let released_holder = Arc::clone(&released);
    let released_waiter = Arc::clone(&released);

    let db_holder = db_path.clone();
    let holder = std::thread::spawn(move || {
        let conn = Connection::open(&db_holder).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        conn.execute_batch("ROLLBACK;").unwrap();
        let (lock, cvar) = &*released_holder;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    });

    locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Positive control: a raw `BEGIN DEFERRED` read-then-write upgrader FAILS
    // IMMEDIATELY with SQLITE_BUSY despite a 5000 ms busy_timeout!
    {
        let deferred = Connection::open(&db_path).unwrap();
        deferred.busy_timeout(Duration::from_secs(5)).unwrap();
        deferred.execute_batch("BEGIN DEFERRED;").unwrap();
        let _: i64 = deferred
            .query_row("SELECT COUNT(*) FROM findings", [], |r| r.get(0))
            .unwrap();
        let upgrade_err = deferred
            .execute(
                "INSERT INTO host_state (key, value, updated_at) VALUES ('k', 'v', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap_err();
        assert!(
            format!("{upgrade_err:#}").contains("database is locked"),
            "expected immediate SQLITE_BUSY on deferred upgrade, got: {upgrade_err:#}"
        );
        let _ = deferred.execute_batch("ROLLBACK;");
    }

    // Now exercise `Store::add_finding`, which executes SELECT then INSERT
    // inside `Store::in_tx`. Because `in_tx` uses `BEGIN IMMEDIATE`, SQLite
    // invokes the connection's busy handler / busy_timeout and waits cleanly
    // instead of failing immediately with SQLITE_BUSY!
    let contended_tx = Mutex::new(Some(contended_tx));
    {
        let mut conn = store.conn();
        conn.busy_handler(Some(move |_retries: i32| {
            if let Some(tx) = contended_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let (lock, cvar) = &*released_waiter;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (next, res) = cvar.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = next;
                if res.timed_out() {
                    return false;
                }
            }
            true
        }))
        .unwrap();
    }

    let writer_thread = std::thread::spawn(move || {
        store.add_finding(&Finding {
            uid: "f-contention".into(),
            host: "workstation".into(),
            filed_by: "alpha".into(),
            project: "proj".into(),
            kind: "bug".into(),
            summary: "concurrent immediate tx survives contention".into(),
            ..Default::default()
        })
    });

    // Wait until `Store::add_finding` actually hits WAL_WRITE_LOCK contention.
    contended_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("Store::in_tx must wait via busy handler on BEGIN IMMEDIATE");
    release_tx.send(()).unwrap();
    holder.join().unwrap();
    let (id, created) = writer_thread.join().unwrap().unwrap();
    assert!(id > 0);
    assert!(created);
}

#[test]
fn store_seq_reader_sees_cross_connection_writes_replacement_symlink_and_legacy_db() {
    let (dir, db_path, store) = open_temp_store();

    // Symlinked DB path canonicalizes to the real file.
    #[cfg(unix)]
    {
        let link_dir = tempdir().unwrap();
        let link_path = link_dir.path().join("linked.db");
        std::os::unix::fs::symlink(&db_path, &link_path).unwrap();
        assert_eq!(
            canonicalize_db_path(&link_path),
            std::fs::canonicalize(&db_path).unwrap()
        );
        let sym_reader = StoreSeqReader::open(&link_path).unwrap();
        assert_eq!(sym_reader.read_seq().unwrap(), Some(0));
    }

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

    let upgraded = Store::open(&db_path).unwrap();
    assert_eq!(upgraded.write_seq().unwrap(), Some(0));
    assert_eq!(
        upgraded.trigger_ver().unwrap(),
        Some(TRIGGER_SCHEMA_VERSION)
    );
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
