//! End-to-end event-driven tests for Stage 3 fleet Practice Store sync:
//! `serves/practice`, `OP_PRACTICE`, `CHANGED_PRACTICE`, `PracticeWatcher`,
//! stale-agent flipping on synced leaves, tamper rejection, and `agent practice sync`.
//!
//! Uses real linked `agent-busd` hub <-> leaf daemons with zero wall-clock sleeps.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_backend::Registry;
use agent_bus::{
    ALL_OPS, CHANGED_PRACTICE, Context, DEFAULT_RPC_TIMEOUT, DaemonConfig, Handler, OP_PRACTICE,
    PracticeAction, PracticeBundle, PracticeMeta, PracticeReply, PracticeRequest,
    decode_changed_event, serve_rpc, start_daemon, subject_changed, subject_serves,
};
use agent_practice::snapshot::{
    HostPracticeConfig, load_active, load_active_meta, publish, save_host_config,
};
use agent_service::{AgentService, STATE_KEY_PRACTICE_VER, new_rpc_handler};
use agent_store::{Agent, StateEntry, Store, Time};
use agent_termd::{Ops, Session};
use tempfile::TempDir;

use super::bus_gone::stderr_log;
use super::bus_practice::{PracticeWatcher, publish_practice_changed, sync_practice_once};
use super::root::{Ctx, SharedBuf, run_words};
use super::testenv::{busd_binary, socket_temp_dir, test_config};

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

struct NoTerm;

impl Ops for NoTerm {
    fn namespace(&self) -> &str {
        "agents"
    }
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(true)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
    }
}

fn write_file(base: &Path, rel: &str, content: &str) {
    let p = base.join(rel);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&p, content).unwrap();
}

fn seed_store(root: &Path, rule_text: &str) {
    write_file(
        root,
        "practice.toml",
        "schema_version = 1\nstore_id = \"bus-test\"\n",
    );
    write_file(
        root,
        "rules/10-core.md",
        &format!(
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, aider, shell]\npriority: 10\n---\n\n# Core\n{rule_text}\n"
        ),
    );
    write_file(
        root,
        "hooks/policies.toml",
        "schema_version = 1\n\n[policies.stop-by-pid]\nenabled = true\naction = \"deny\"\nharnesses = [\"claude\", \"agy\"]\nreason = \"Use kill <pid>.\"\n",
    );
    write_file(
        root,
        "INDEX.md",
        "# Index\n- rules/10-core.md\n- stop-by-pid\n",
    );
}

struct LinkedPair {
    _hub_dir: TempDir,
    _leaf_dir: TempDir,
    hub_data: std::path::PathBuf,
    leaf_data: std::path::PathBuf,
    hub_cfg: agent_base::config::Config,
    leaf_cfg: agent_base::config::Config,
    _hub_d: agent_bus::Daemon,
    _leaf_d: agent_bus::Daemon,
    hub_conn: agent_bus::Conn,
    leaf_conn: agent_bus::Conn,
    hub_svc: Arc<AgentService>,
    leaf_svc: Arc<AgentService>,
    leaf_store: Arc<Store>,
}

fn start_linked_pair() -> Option<LinkedPair> {
    let busd = busd_binary()?;
    let hub_dir = socket_temp_dir("prh-", "data/bus/bus.sock");
    let leaf_dir = socket_temp_dir("prl-", "data/bus/bus.sock");
    let hub_data = hub_dir.path().join("data");
    let leaf_data = leaf_dir.path().join("data");

    let mut hub_cfg = test_config(&hub_data);
    hub_cfg.host = "hub".into();
    hub_cfg.ensure_dirs().unwrap();
    let mut leaf_cfg = test_config(&leaf_data);
    leaf_cfg.host = "leaf".into();
    leaf_cfg.ensure_dirs().unwrap();

    let hub_id = agent_bus::init_identity(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_id = agent_bus::init_identity(leaf_cfg.bus_dir(), "leaf").unwrap();
    agent_bus::trust_peer(hub_cfg.bus_dir(), leaf_id.public_bundle("")).unwrap();

    let remote_ops: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_cfg.bus_dir().into(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: Some(remote_ops.clone()),
        busd_path: Some(busd.clone()),
    })
    .expect("hub daemon");
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(leaf_cfg.bus_dir(), hub_id.public_bundle(&hub_url)).unwrap();

    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_cfg.bus_dir().into(),
        host: "leaf".into(),
        leaf_listen: String::new(),
        remote_ops: Some(remote_ops),
        busd_path: Some(busd),
    })
    .expect("leaf daemon");

    agent_base::await_::until("leaf linked to hub", || {
        let n = hub_d.linked_peers();
        (format!("{n} peers"), n == 1)
    });

    let hub_conn = agent_bus::connect_local(hub_cfg.bus_dir(), "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(leaf_cfg.bus_dir(), "leaf").unwrap();

    let hub_store = Arc::new(Store::open(&hub_cfg.database_path).unwrap());
    let hub_svc = Arc::new(AgentService::new(
        hub_cfg.clone(),
        hub_store,
        Arc::new(NoTerm),
        Arc::new(Registry::new()),
        "test-hub",
    ));
    let leaf_store = Arc::new(Store::open(&leaf_cfg.database_path).unwrap());
    let leaf_svc = Arc::new(AgentService::new(
        leaf_cfg.clone(),
        Arc::clone(&leaf_store),
        Arc::new(NoTerm),
        Arc::new(Registry::new()),
        "test-leaf",
    ));

    Some(LinkedPair {
        _hub_dir: hub_dir,
        _leaf_dir: leaf_dir,
        hub_data,
        leaf_data,
        hub_cfg,
        leaf_cfg,
        _hub_d: hub_d,
        _leaf_d: leaf_d,
        hub_conn,
        leaf_conn,
        hub_svc,
        leaf_svc,
        leaf_store,
    })
}

#[test]
fn watcher_syncs_on_liveliness_and_changed_events_and_flags_stale_agents() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Create a running leaf agent started before practice v1.
    let worker = Agent {
        name: "worker".into(),
        session_name: "agent-worker".into(),
        backend: "claude".into(),
        created_at: Time::now(),
        ..Default::default()
    };
    pair.leaf_store.create_agent(&worker).unwrap();
    assert!(!pair.leaf_svc.agent_staleness(&worker, false).practice_stale);

    // Prepare store on hub and publish v1.
    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Convention version 1.");
    publish(&store_src, &pair.hub_data, false).unwrap();

    // Start leaf's local changed subscriber BEFORE watcher so we observe the
    // leaf's own CHANGED_PRACTICE broadcast (zero sleeps).
    let mut leaf_changed = pair.leaf_conn.subscribe(&subject_changed("leaf")).unwrap();
    pair.leaf_conn.flush().unwrap();

    // Start PracticeWatcher on leaf (no practice dir exists yet on leaf!).
    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    assert!(!pair.leaf_data.join("practice").exists());

    // Serve real RpcHandler::practice on hub and declare serves/practice.
    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();

    // 1. Liveliness appearance alone triggers automatic v1 sync on leaf.
    assert!(
        watcher.wait_installed_ver(1, WAIT_TIMEOUT),
        "leaf watcher did not sync v1 on serves/practice Up"
    );
    let leaf_v1 = load_active(&pair.leaf_data).unwrap().unwrap();
    assert_eq!(leaf_v1.meta.store_id, "bus-test");
    assert_eq!(leaf_v1.meta.practice_ver, 1);

    // Leaf emitted its own CHANGED_PRACTICE event so local UI/fleet refresh immediately.
    let (ev_ctx, _c) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    let ev_msg = leaf_changed.next_msg_ctx(&ev_ctx).unwrap();
    let ev = decode_changed_event(&ev_msg).unwrap();
    assert_eq!(ev.host, "leaf");
    assert_eq!(ev.what, CHANGED_PRACTICE);
    assert_eq!(ev.id, "v1");

    // Existing leaf worker is immediately flagged stale!
    let st = pair.leaf_svc.agent_staleness(&worker, false);
    assert!(st.practice_stale);
    assert_eq!(st.practice_ver, 0);
    assert_eq!(st.active_practice_ver, 1);

    // Mark worker as updated to v1 -> no longer stale.
    pair.leaf_store
        .set_state(&StateEntry {
            agent_name: "worker".into(),
            key: STATE_KEY_PRACTICE_VER.into(),
            value: "1".into(),
            updated_at: Time::now(),
        })
        .unwrap();
    assert!(!pair.leaf_svc.agent_staleness(&worker, false).practice_stale);

    // 2. Hub publishes v2 and emits CHANGED_PRACTICE -> leaf auto-syncs v2!
    seed_store(&store_src, "Convention version 2.");
    let p2 = publish(&store_src, &pair.hub_data, false).unwrap();
    assert_eq!(p2.meta.practice_ver, 2);
    publish_practice_changed(&pair.hub_conn, "hub", 2);

    assert!(
        watcher.wait_installed_ver(2, WAIT_TIMEOUT),
        "leaf watcher did not sync v2 on CHANGED_PRACTICE"
    );
    let leaf_v2 = load_active(&pair.leaf_data).unwrap().unwrap();
    assert_eq!(leaf_v2.meta.practice_ver, 2);
    assert_eq!(leaf_v2.meta.content_sha256, p2.meta.content_sha256);

    // Leaf worker at v1 flips stale immediately!
    let st2 = pair.leaf_svc.agent_staleness(&worker, false);
    assert!(st2.practice_stale);
    assert_eq!(st2.practice_ver, 1);
    assert_eq!(st2.active_practice_ver, 2);

    watcher.stop();
}

#[test]
fn watcher_rejects_tampered_bundle_without_mutating_local_snapshot() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Seed leaf with valid v1 first.
    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Good v1.");
    let p1 = publish(&store_src, &pair.leaf_data, false).unwrap();
    assert_eq!(p1.meta.practice_ver, 1);

    // Rogue hub advertises v2 with tampered content_sha256.
    struct RogueHandler;
    impl Handler for RogueHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn practice(&self, _: &Context, req: PracticeRequest) -> anyhow::Result<PracticeReply> {
            let meta = PracticeMeta {
                schema_version: 1,
                store_id: "bus-test".into(),
                practice_ver: 2,
                content_sha256: "0000000000000000000000000000000000000000000000000000000000000000"
                    .into(),
                git_rev: String::new(),
                published_at: "2026-12-08T00:00:00Z".into(),
                file_count: 1,
                total_bytes: 6,
            };
            match req.action {
                PracticeAction::Meta => Ok(PracticeReply::Meta(Some(meta))),
                PracticeAction::Bundle { .. } => {
                    let mut files = BTreeMap::new();
                    files.insert("practice.toml".into(), "dGFtcGVy".into());
                    Ok(PracticeReply::Bundle(PracticeBundle { meta, files }))
                }
            }
        }
    }

    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();

    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", Arc::new(RogueHandler), ALL_OPS).unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();

    assert!(
        watcher.wait_sync_errors(1, WAIT_TIMEOUT),
        "watcher should reject tampered bundle and count a sync error"
    );
    let still = load_active_meta(&pair.leaf_data).unwrap();
    assert_eq!(still.practice_ver, 1);
    assert_eq!(still.content_sha256, p1.meta.content_sha256);

    watcher.stop();
}

#[test]
fn cli_practice_sync_pulls_once_is_idempotent_and_refuses_source_host() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Sync CLI rule v1.");
    publish(&store_src, &pair.hub_data, false).unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    let mut serves_sub = pair
        .leaf_conn
        .follow_alive(&subject_serves("*", OP_PRACTICE))
        .unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    let (wctx, _wc) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    loop {
        let msg = serves_sub.next_msg_ctx(&wctx).unwrap();
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_PRACTICE) {
            break;
        }
    }

    // One-shot sync pulls v1.
    let res1 = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        None,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert!(res1.changed);
    assert_eq!(res1.from_host, "hub");
    assert_eq!(res1.practice_ver, 1);

    // Repeat sync is a no-op (`changed == false`).
    let res2 = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        None,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert!(!res2.changed);
    assert_eq!(res2.practice_ver, 1);

    // Running `agent practice sync` CLI on a host with a configured source fails clearly.
    save_host_config(
        &pair.hub_data,
        &HostPracticeConfig {
            source: store_src.display().to_string(),
        },
    )
    .unwrap();
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut ctx = Ctx::new(out.writer(), err.writer());
    ctx.base_cfg = Some(pair.hub_cfg.clone());
    ctx.set_termd(Arc::new(NoTerm));
    let res = run_words(&mut ctx, &["practice", "sync"]);
    assert!(res.is_err());
    assert!(
        format!("{:#}", res.unwrap_err()).contains("configured as a practice store source"),
        "expected source host refusal"
    );
}

#[test]
fn multi_store_ambiguity_blocks_auto_sync_and_requires_from_flag() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Ambiguous store rule v1.");
    publish(&store_src, &pair.hub_data, false).unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    // Two distinct store hosts both declare serves/practice before the watcher starts.
    let mut serves_sub = pair
        .leaf_conn
        .follow_alive(&subject_serves("*", OP_PRACTICE))
        .unwrap();
    let _serves_hub = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    let _serves_other = pair
        .hub_conn
        .declare_alive(&subject_serves("hub2", OP_PRACTICE))
        .unwrap();

    let (wctx, _wc) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 2 {
        let msg = serves_sub.next_msg_ctx(&wctx).unwrap();
        if !msg.is_delete() {
            seen.insert(msg.subject);
        }
    }

    // Ambiguous auto-sync refuses to guess; no practice dir created.
    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    let err = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        None,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("pass --from <host>"),
        "expected ambiguity error, got: {err:#}"
    );
    assert!(
        !pair.leaf_data.join("practice").exists(),
        "ambiguous watcher must not silently install from either store"
    );

    // Explicit --from hub succeeds!
    let outcome = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        Some("hub"),
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert!(outcome.changed);
    assert_eq!(outcome.from_host, "hub");
    assert_eq!(outcome.practice_ver, 1);

    watcher.stop();
}

#[test]
fn unconfigured_bus_leaves_practice_dir_untouched() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    watcher.stop();
    assert!(
        !pair.leaf_data.join("practice").exists(),
        "watcher must be a strict no-op when no store host advertises serves/practice"
    );
}

#[test]
fn cli_publish_emits_changed_practice_and_cli_sync_json_works() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "CLI publish -> sync rule v1.");
    save_host_config(
        &pair.hub_data,
        &HostPracticeConfig {
            source: store_src.display().to_string(),
        },
    )
    .unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();

    // Subscribe on leaf to hub's changed events before running CLI publish on hub.
    let mut sub = pair.leaf_conn.subscribe(&subject_changed("hub")).unwrap();
    pair.leaf_conn.flush().unwrap();

    // Run `agent practice publish` on hub via CLI Ctx pointing at hub_cfg (with bus enabled).
    let (out, err) = (SharedBuf::default(), SharedBuf::default());
    let mut hub_ctx = Ctx::new(out.writer(), err.writer());
    hub_ctx.base_cfg = Some(pair.hub_cfg.clone());
    hub_ctx.set_termd(Arc::new(NoTerm));
    run_words(&mut hub_ctx, &["practice", "publish"]).unwrap();
    assert!(out.contents().contains("Published bus-test v1"));

    // Leaf receives CHANGED_PRACTICE v1 from hub!
    let (ev_ctx, _c) = Context::with_timeout(&Context::background(), WAIT_TIMEOUT);
    let msg = sub.next_msg_ctx(&ev_ctx).unwrap();
    let ev = decode_changed_event(&msg).unwrap();
    assert_eq!(ev.host, "hub");
    assert_eq!(ev.what, CHANGED_PRACTICE);
    assert_eq!(ev.id, "v1");

    // Run `agent practice sync --json` on leaf via CLI Ctx pointing at leaf_cfg.
    let (lout, lerr) = (SharedBuf::default(), SharedBuf::default());
    let mut leaf_ctx = Ctx::new(lout.writer(), lerr.writer());
    leaf_ctx.base_cfg = Some(pair.leaf_cfg.clone());
    leaf_ctx.set_termd(Arc::new(NoTerm));
    run_words(&mut leaf_ctx, &["practice", "sync", "--json"]).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&lout.contents()).unwrap();
    assert_eq!(parsed["from_host"], "hub");
    assert_eq!(parsed["store_id"], "bus-test");
    assert_eq!(parsed["practice_ver"], 1);
    assert_eq!(parsed["changed"], true);
}
