//! Tests for local-only control.sock manage ops (backup, prune, track, untrack, dedicated SQLite store).

use super::*;

#[test]
fn control_sock_manage_backup_and_prune_round_trip_and_bump_host_ver() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    // Seed one old command_log record (>60d ago) so prune has real rows to delete.
    let old_dt = jiff::Timestamp::now() - jiff::SignedDuration::from_hours(60 * 24);
    let old_ts = agent_store::Time::from_utc(old_dt);
    let mut old_cmd = agent_store::CommandRecord {
        id: 0,
        started_at: old_ts,
        duration_ms: 5,
        host: "hub".into(),
        agent: String::new(),
        parent: String::new(),
        cwd: "/tmp".into(),
        args: vec!["list".into()],
        exit_code: 0,
        error: String::new(),
        build: String::new(),
    };
    node.store.log_command(&mut old_cmd).unwrap();
    assert_eq!(
        node.store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap()
            .len(),
        1
    );

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(node_ctx_share(&node));
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe {
                hosts: vec!["hub".into()],
            },
        },
    );
    let sub_resp = read_response(&mut r, "events_subscribe");
    assert!(sub_resp.ok);
    let ver0 = sub_resp.host_ver;

    // Prime OP_MANAGE cache once before mutations.
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    let m1 = loop {
        let v = read_json(&mut r, "prime manage cache");
        if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    assert!(m1.ok);
    assert_eq!(node.handler.manage_calls.load(Ordering::SeqCst), 1);

    // 1. manage_backup creates backup file, returns structured Backup, bumps host_ver.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_BACKUP.into(),
                payload: Some(serde_json::json!({"keep": 0})),
            },
        },
    );
    let mut backup_resp: Option<ControlResponse> = None;
    let mut backup_ev: Option<ControlEvent> = None;
    while backup_resp.is_none() || backup_ev.is_none() {
        let v = read_json(&mut r, "backup resp/event");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_DATA) {
                backup_ev = Some(ev);
            }
        } else if v.get("id").and_then(|x| x.as_u64()) == Some(3) {
            backup_resp = Some(serde_json::from_value(v).unwrap());
        }
    }
    let resp = backup_resp.unwrap();
    assert!(resp.ok, "{resp:?}");
    let b: agent_wire::ManageBackupResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(
        Path::new(&b.backup.path).exists(),
        "backup file missing: {}",
        b.backup.path
    );
    assert!(b.backup.bytes > 0);
    assert!(b.output.contains("Backed up to"), "{}", b.output);
    let ver1 = backup_ev.unwrap().host_ver;
    assert!(ver1 > ver0, "expected host_ver bump: {ver0} -> {ver1}");

    // 1b. L3: manage_prune omitting `dry_run` (or omitting payload) is refused.
    for (req_id, payload) in [
        (40u64, Some(serde_json::json!({"older_than": "30d"}))),
        (41u64, None),
    ] {
        send_req(
            &mut w,
            &ControlRequest {
                id: req_id,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_PRUNE.into(),
                    payload,
                },
            },
        );
        let bad = loop {
            let v = read_json(&mut r, "prune missing dry_run");
            if v.get("id").and_then(|x| x.as_u64()) == Some(req_id) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(!bad.ok, "omitted dry_run must be refused: {bad:?}");
        assert!(
            bad.error.contains("dry_run"),
            "expected dry_run error, got: {}",
            bad.error
        );
    }

    // 2. manage_prune dry_run previews without deleting rows or bumping host_ver.
    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_PRUNE.into(),
                payload: Some(serde_json::json!({"older_than": "30d", "dry_run": true})),
            },
        },
    );
    let dry_resp = loop {
        let v = read_json(&mut r, "prune dry_run");
        if v.get("id").and_then(|x| x.as_u64()) == Some(4) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    assert!(dry_resp.ok, "{dry_resp:?}");
    let dry: agent_wire::ManagePruneResponse =
        serde_json::from_str(dry_resp.data.unwrap().get()).unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.total_rows, 1);
    assert!(dry.backup.is_none());
    assert!(dry.output.contains("Would delete"), "{}", dry.output);
    assert_eq!(
        node.store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap()
            .len(),
        1,
        "dry_run must not delete rows"
    );
    assert_eq!(
        node.host_ver.host_ver(),
        ver1,
        "dry_run must not bump host_ver"
    );

    // Prime manage cache again before real prune so we can prove invalidation.
    send_req(
        &mut w,
        &ControlRequest {
            id: 5,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    let _ = loop {
        let v = read_json(&mut r, "manage cache pre-prune");
        if v.get("id").and_then(|x| x.as_u64()) == Some(5) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    let calls_before_prune = node.handler.manage_calls.load(Ordering::SeqCst);

    // 3. Real manage_prune deletes old row, creates pre-prune backup,
    //    invalidates manage cache, and publishes CHANGED_DATA.
    send_req(
        &mut w,
        &ControlRequest {
            id: 6,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_PRUNE.into(),
                payload: Some(serde_json::json!({"older_than": "30d", "dry_run": false})),
            },
        },
    );
    let mut prune_resp: Option<ControlResponse> = None;
    let mut prune_ev: Option<ControlEvent> = None;
    while prune_resp.is_none() || prune_ev.is_none() {
        let v = read_json(&mut r, "prune real resp/event");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_DATA)
                && ev.host_ver > ver1
            {
                prune_ev = Some(ev);
            }
        } else if v.get("id").and_then(|x| x.as_u64()) == Some(6) {
            prune_resp = Some(serde_json::from_value(v).unwrap());
        }
    }
    let resp = prune_resp.unwrap();
    assert!(resp.ok, "{resp:?}");
    let pruned: agent_wire::ManagePruneResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert!(!pruned.dry_run);
    assert_eq!(pruned.total_rows, 1);
    assert!(pruned.backup.is_some(), "pre-prune backup expected");
    assert!(
        pruned.output.contains("Deleted 1 record"),
        "{}",
        pruned.output
    );
    assert!(
        node.store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap()
            .is_empty()
    );
    assert!(prune_ev.unwrap().host_ver > ver1);

    // Next OP_MANAGE misses the invalidated cache.
    send_req(
        &mut w,
        &ControlRequest {
            id: 7,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    let _ = loop {
        let v = read_json(&mut r, "manage cache post-prune");
        if v.get("id").and_then(|x| x.as_u64()) == Some(7) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    assert!(
        node.handler.manage_calls.load(Ordering::SeqCst) > calls_before_prune,
        "manage_prune must invalidate OP_MANAGE cache"
    );

    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_manage_untrack_and_track_enforce_force_and_publish_sessions_changed() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    // Seed a running session recorded in SQLite (session_report status "idle")
    // with a transcript file inside the isolated claude config dir. Hold the
    // shared env read lock so parallel `cargo test` runs that swap HOME /
    // CLAUDE_CONFIG_DIR cannot race this discovery scan.
    let _env_guard = crate::cli::testenv::TestEnv::reads_env();
    let share = node_ctx_share(&node);
    let iso = crate::cli::testenv::isolate();
    let proj_dir = iso
        .claude_config_dir
        .join("projects")
        .join("-tmp-ctl-untrack");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let sess_id = format!("ctl-run-{}", std::process::id());
    let transcript_path = proj_dir.join(format!("{sess_id}.jsonl"));
    std::fs::write(
        &transcript_path,
        format!(
            "{{\"type\":\"user\",\"sessionId\":\"{sess_id}\",\"cwd\":\"/tmp\",\"message\":{{\"role\":\"user\",\"content\":\"hello\"}}}}\n"
        ),
    )
    .unwrap();
    // Register this session as live via the per-DB `set_claude_sessions`
    // test seam so `live_now` classifies it as `SessionState::Running`.
    let db_path = node
        ._dir
        .path()
        .join("rmuxai.db")
        .to_string_lossy()
        .into_owned();
    let live_id = sess_id.clone();
    crate::cli::sessions::set_claude_sessions(
        &db_path,
        Arc::new(move || {
            Ok(HashMap::from([(
                live_id.clone(),
                agent_base::types::Status::Idle,
            )]))
        }),
    );
    node.store
        .record_session_report(&agent_store::SessionReport {
            session_id: sess_id.clone(),
            harness: "claude".into(),
            status: "idle".into(),
            end_reason: String::new(),
            event: "Stop".into(),
            detail: String::new(),
            transcript: transcript_path.to_string_lossy().into_owned(),
            at: agent_store::Time::now(),
        })
        .unwrap();
    let sess_key = format!("claude:{sess_id}");

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(share);
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    let (mut w, mut r) = connect_client(&sock_path);
    send_req(
        &mut w,
        &ControlRequest {
            id: 1,
            op: ControlOp::EventsSubscribe {
                hosts: vec!["hub".into()],
            },
        },
    );
    let sub_resp = read_response(&mut r, "events_subscribe");
    assert!(sub_resp.ok);
    let ver0 = sub_resp.host_ver;

    // 0. L3: manage_untrack omitting `dry_run` (or payload) is refused.
    for (req_id, payload) in [
        (
            20u64,
            Some(serde_json::json!({"keys": [&sess_key], "force": true})),
        ),
        (21u64, None),
    ] {
        send_req(
            &mut w,
            &ControlRequest {
                id: req_id,
                op: ControlOp::Rpc {
                    target: String::new(),
                    rpc: OP_MANAGE_UNTRACK.into(),
                    payload,
                },
            },
        );
        let bad = loop {
            let v = read_json(&mut r, "untrack missing dry_run");
            if v.get("id").and_then(|x| x.as_u64()) == Some(req_id) {
                break serde_json::from_value::<ControlResponse>(v).unwrap();
            }
        };
        assert!(!bad.ok, "omitted dry_run must be refused: {bad:?}");
        assert!(
            bad.error.contains("dry_run"),
            "expected dry_run error, got: {}",
            bad.error
        );
    }

    // 0b. L7: manage_untrack dry_run previews without modifying store or bumping host_ver.
    send_req(
        &mut w,
        &ControlRequest {
            id: 22,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_UNTRACK.into(),
                payload: Some(serde_json::json!({
                    "keys": [&sess_key],
                    "force": true,
                    "dry_run": true
                })),
            },
        },
    );
    let dry_resp = loop {
        let v = read_json(&mut r, "untrack dry_run");
        if v.get("id").and_then(|x| x.as_u64()) == Some(22) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    assert!(dry_resp.ok, "{dry_resp:?}");
    let dry_ur: agent_wire::ManageUntrackResponse =
        serde_json::from_str(dry_resp.data.unwrap().get()).unwrap();
    assert!(dry_ur.dry_run);
    assert_eq!(dry_ur.untracked, 1);
    assert!(dry_ur.output.contains("Would untrack"), "{}", dry_ur.output);
    assert!(
        node.store.untracked_sessions().unwrap().is_empty(),
        "dry_run untrack must leave store unchanged"
    );
    assert_eq!(
        node.host_ver.host_ver(),
        ver0,
        "dry_run untrack must not bump host_ver"
    );

    // 1. Running session refused without force: true.
    send_req(
        &mut w,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_UNTRACK.into(),
                payload: Some(serde_json::json!({
                    "keys": [&sess_key],
                    "force": false,
                    "dry_run": false
                })),
            },
        },
    );
    let resp = loop {
        let v = read_json(&mut r, "untrack running without force");
        if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
            break serde_json::from_value::<ControlResponse>(v).unwrap();
        }
    };
    assert!(!resp.ok, "running session must be refused without force");
    assert!(resp.error.contains("--force"), "{}", resp.error);

    // 2. Running session untracked with force: true; publishes CHANGED_SESSIONS.
    send_req(
        &mut w,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_UNTRACK.into(),
                payload: Some(serde_json::json!({
                    "keys": [&sess_key],
                    "force": true,
                    "dry_run": false
                })),
            },
        },
    );
    let mut untrack_resp: Option<ControlResponse> = None;
    let mut untrack_ev: Option<ControlEvent> = None;
    while untrack_resp.is_none() || untrack_ev.is_none() {
        let v = read_json(&mut r, "untrack force resp/event");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_SESSIONS)
                && ev.host_ver > ver0
            {
                untrack_ev = Some(ev);
            }
        } else if v.get("id").and_then(|x| x.as_u64()) == Some(3) {
            untrack_resp = Some(serde_json::from_value(v).unwrap());
        }
    }
    let resp = untrack_resp.unwrap();
    assert!(resp.ok, "{resp:?}");
    let ur: agent_wire::ManageUntrackResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(ur.untracked, 1);
    let untracked_rows = node.store.untracked_sessions().unwrap();
    assert_eq!(untracked_rows.len(), 1);
    assert_eq!(untracked_rows[0].by, "a person");
    let ver1 = untrack_ev.unwrap().host_ver;
    assert!(ver1 > ver0);

    // 3. manage_track restores it and publishes CHANGED_SESSIONS.
    send_req(
        &mut w,
        &ControlRequest {
            id: 4,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_TRACK.into(),
                payload: Some(serde_json::json!({"keys": [sess_key]})),
            },
        },
    );
    let mut track_resp: Option<ControlResponse> = None;
    let mut track_ev: Option<ControlEvent> = None;
    while track_resp.is_none() || track_ev.is_none() {
        let v = read_json(&mut r, "track resp/event");
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v).unwrap();
            if matches!(&ev.event, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_SESSIONS)
                && ev.host_ver > ver1
            {
                track_ev = Some(ev);
            }
        } else if v.get("id").and_then(|x| x.as_u64()) == Some(4) {
            track_resp = Some(serde_json::from_value(v).unwrap());
        }
    }
    let resp = track_resp.unwrap();
    assert!(resp.ok, "{resp:?}");
    let tr: agent_wire::ManageTrackResponse =
        serde_json::from_str(resp.data.unwrap().get()).unwrap();
    assert_eq!(tr.tracked, 1);
    assert!(node.store.untracked_sessions().unwrap().is_empty());
    assert!(track_ev.unwrap().host_ver > ver1);

    let _ = std::fs::remove_file(&transcript_path);
    drop(w);
    drop(r);
    srv.stop();
}

#[test]
fn control_sock_manage_backup_uses_dedicated_store_while_serving_concurrent_reads() {
    let busd = require_busd();
    let node = ControlTestNode::start_single("hub", busd);

    let sock_path = control_socket_path(&node.bus_dir);
    let lock_path = control_lock_path(&node.bus_dir);
    let mut cfg = node.control_cfg(DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES);
    cfg.ctx_share = Some(node_ctx_share(&node));
    let mut srv = ControlServer::start_with_lock(&sock_path, Some(&lock_path), cfg).unwrap();

    // Install a barrier inside `Store::backup_to` (invoked while the backup
    // store's SQLite connection mutex is held). If `manage_backup` mistakenly
    // used the bus's single shared `Store`, concurrent reads below would block
    // on that mutex and never complete before release.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let _hook = agent_store::manage::test_seams::set_backup_hook(move || {
        let _ = entered_tx.send(());
        let _ = release_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recv_timeout(TEST_TIMEOUT);
    });

    let (mut bw, mut br) = connect_client(&sock_path);
    let (mut cw, mut cr) = connect_client(&sock_path);

    // Start `manage_backup` on client A and wait deterministically until
    // it is inside `Store::backup_to` holding its SQLite connection.
    send_req(
        &mut bw,
        &ControlRequest {
            id: 1,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_MANAGE_BACKUP.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    entered_rx
        .recv_timeout(TEST_TIMEOUT)
        .expect("backup must reach Store::backup_to barrier");

    // While backup is parked holding its connection mutex, client B must
    // still be served both `fleet` and `view` on the bus's main Store.
    send_req(
        &mut cw,
        &ControlRequest {
            id: 2,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_FLEET.into(),
                payload: Some(serde_json::json!({})),
            },
        },
    );
    let fleet_resp = read_response(&mut cr, "concurrent fleet during backup");
    assert!(fleet_resp.ok, "{fleet_resp:?}");

    send_req(
        &mut cw,
        &ControlRequest {
            id: 3,
            op: ControlOp::Rpc {
                target: String::new(),
                rpc: OP_VIEW.into(),
                payload: Some(serde_json::json!({"local": true, "only": ["agents"]})),
            },
        },
    );
    let view_resp = read_response(&mut cr, "concurrent view during backup");
    assert!(view_resp.ok, "{view_resp:?}");

    // Release the backup barrier and verify backup succeeds cleanly.
    release_tx.send(()).unwrap();
    let backup_resp = read_response(&mut br, "backup after release");
    assert!(backup_resp.ok, "{backup_resp:?}");
    let br_data: agent_wire::ManageBackupResponse =
        serde_json::from_str(backup_resp.data.unwrap().get()).unwrap();
    assert!(std::path::Path::new(&br_data.backup.path).exists());

    drop(_hook);
    drop(cw);
    drop(cr);
    drop(bw);
    drop(br);
    srv.stop();
}
