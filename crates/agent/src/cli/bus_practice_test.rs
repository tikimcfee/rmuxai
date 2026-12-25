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
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy, shell]\npriority: 10\n---\n\n# Core\n{rule_text}\n"
        ),
    );
}

/// Configures `src` as the practice store source of the host whose data
/// directory is `data`, so its handler serves snapshot reads (`meta`,
/// `bundle`); a host without a source answers only `status`.
fn make_store_host(data: &Path, src: &Path) {
    save_host_config(
        data,
        &HostPracticeConfig {
            source: src.display().to_string(),
        },
    )
    .unwrap();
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
    make_store_host(&pair.hub_data, &store_src);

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
        ) -> anyhow::Result<agent_bus::SendResponse> {
            anyhow::bail!("unused")
        }
        fn respond(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::RespondResponse> {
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
                PracticeAction::Status => anyhow::bail!("unused"),
                PracticeAction::Apply(_) => anyhow::bail!("unused"),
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
    make_store_host(&pair.hub_data, &store_src);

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
        false,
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
        false,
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
    make_store_host(&pair.hub_data, &store_src);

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
    // Wait until the watcher has processed both historical liveliness tokens so
    // we prove it did NOT race and auto-sync on the first token.
    assert!(
        watcher.wait_events_handled(2, WAIT_TIMEOUT),
        "watcher did not process both serves/practice events"
    );
    let err = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        None,
        false,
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
        false,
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

#[test]
fn leaf_pins_store_id_rejects_downgrade_and_same_ver_divergence_and_allows_explicit_switch() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Seed leaf at store "bus-test" v2.
    let leaf_src = pair.leaf_data.join("seed-v1v2");
    seed_store(&leaf_src, "Rule v1.");
    publish(&leaf_src, &pair.leaf_data, false).unwrap();
    seed_store(&leaf_src, "Rule v2.");
    let leaf_v2 = publish(&leaf_src, &pair.leaf_data, false).unwrap();
    assert_eq!(leaf_v2.meta.practice_ver, 2);

    // Hub serves same store "bus-test" at v1 (downgrade!).
    let hub_src = pair.hub_data.join("hub-store");
    seed_store(&hub_src, "Hub reset v1.");
    publish(&hub_src, &pair.hub_data, false).unwrap();
    make_store_host(&pair.hub_data, &hub_src);

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    // Watcher catches downgrade as a sync error (NOT silent up-to-date).
    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    assert!(
        watcher.wait_sync_errors(1, WAIT_TIMEOUT),
        "watcher must log an error on downgrade"
    );
    let err = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        Some("hub"),
        false,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("downgrade"),
        "expected downgrade error, got: {err:#}"
    );

    // Hub publishes v2 with DIFFERENT content -> same-version divergence must error too!
    seed_store(&hub_src, "Hub divergent v2.");
    let hub_v2 = publish(&hub_src, &pair.hub_data, false).unwrap();
    assert_eq!(hub_v2.meta.practice_ver, 2);
    assert_ne!(hub_v2.meta.content_sha256, leaf_v2.meta.content_sha256);
    publish_practice_changed(&pair.hub_conn, "hub", 2);
    assert!(
        watcher.wait_sync_errors(2, WAIT_TIMEOUT),
        "watcher must error on same-version sha divergence"
    );
    let div_err = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        Some("hub"),
        false,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap_err();
    assert!(
        format!("{div_err:#}").contains("divergence"),
        "expected divergence error, got: {div_err:#}"
    );

    // Hub switches to a different store_id ("other-store" v3) -> watcher refuses store switch!
    let other_src = pair.hub_data.join("other-store");
    write_file(
        &other_src,
        "practice.toml",
        "schema_version = 1\nstore_id = \"other-store\"\n",
    );
    write_file(
        &other_src,
        "rules/10-core.md",
        "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n# Other\nOther store.\n",
    );
    let p_other = publish(&other_src, &pair.hub_data, true).unwrap();
    assert_eq!(p_other.meta.store_id, "other-store");
    publish_practice_changed(&pair.hub_conn, "hub", p_other.meta.practice_ver);
    assert!(
        watcher.wait_sync_errors(3, WAIT_TIMEOUT),
        "watcher must refuse cross-store switch"
    );
    assert_eq!(
        load_active_meta(&pair.leaf_data).unwrap().store_id,
        "bus-test"
    );

    // CLI without --switch-store refuses; with --switch-store succeeds!
    let sw_err = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        Some("hub"),
        false,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap_err();
    assert!(format!("{sw_err:#}").contains("--switch-store"));
    let switched = sync_practice_once(
        &pair.leaf_conn,
        "leaf",
        &pair.leaf_data,
        Some("hub"),
        true,
        DEFAULT_RPC_TIMEOUT,
    )
    .unwrap()
    .unwrap();
    assert!(switched.changed);
    assert_eq!(switched.store_id, "other-store");

    watcher.stop();
}

#[test]
fn rejected_first_sync_leaves_no_practice_dir_and_corrupt_config_fails_closed() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Corrupt config.json causes watcher to fail closed (errors without syncing).
    let hub_src = pair.hub_data.join("hub-store");
    seed_store(&hub_src, "Good v1.");
    publish(&hub_src, &pair.hub_data, false).unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    write_file(&pair.leaf_data, "practice/config.json", "{not valid json");
    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    assert!(
        watcher.wait_sync_errors(1, WAIT_TIMEOUT),
        "corrupt config.json must fail closed"
    );
    assert!(load_active_meta(&pair.leaf_data).is_none());
    watcher.stop();

    // Missing-op warning (M3): None when unconfigured; Some when configured & op omitted.
    let scratch = TempDir::new().unwrap();
    let old_settings = super::bus_identity::BusSettings {
        listen: String::new(),
        remote_ops: vec!["fleet".into(), "status".into()],
        task_store: None,
        non_agent_namespaces: None,
        ..Default::default()
    };
    assert!(
        super::bus_identity::practice_store_missing_op_warning(scratch.path(), &old_settings)
            .is_none()
    );
    save_host_config(
        scratch.path(),
        &HostPracticeConfig {
            source: "/tmp/store".into(),
        },
    )
    .unwrap();
    let warn =
        super::bus_identity::practice_store_missing_op_warning(scratch.path(), &old_settings)
            .expect("expected warning when source configured without practice op");
    assert!(warn.contains("agent bus restart --remote-ops fleet,status,practice"));
    let ok_settings = super::bus_identity::BusSettings {
        remote_ops: vec!["fleet".into(), OP_PRACTICE.into()],
        ..old_settings
    };
    assert!(
        super::bus_identity::practice_store_missing_op_warning(scratch.path(), &ok_settings)
            .is_none()
    );

    // Rejected first sync (bad sha) leaves no `<data_dir>/practice/` directory behind (L5).
    let fresh = TempDir::new().unwrap();
    let bad_bundle = agent_practice::snapshot::SnapshotBundle {
        meta: agent_practice::snapshot::SnapshotMeta {
            schema_version: 1,
            store_id: "bus-test".into(),
            practice_ver: 1,
            content_sha256: "0".repeat(64),
            git_rev: String::new(),
            published_at: "2026-12-08T00:00:00Z".into(),
            file_count: 1,
            total_bytes: 6,
        },
        files: BTreeMap::from([("practice.toml".into(), b"tamper".to_vec())]),
    };
    assert!(agent_practice::snapshot::install_bundle(fresh.path(), &bad_bundle).is_err());
    assert!(
        !fresh.path().join("practice").exists(),
        "rejected first install must not create practice/ or .lock"
    );
}

#[test]
fn practice_status_host_reads_another_hosts_applied_state_over_the_bus() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    // Hub: v1 published, applied, with one repo overlay root in a scratch dir
    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Convention version 1.");
    publish(&store_src, &pair.hub_data, false).unwrap();
    seed_store(&store_src, "Convention version 2.");
    publish(&store_src, &pair.hub_data, false).unwrap();
    let applied = agent_practice::materialize::AppliedManifest {
        store_id: "bus-test".into(),
        practice_ver: 2,
        harnesses: BTreeMap::from([("claude".to_string(), 2)]),
        ..Default::default()
    };
    fs::write(
        agent_practice::applied_manifest_path(&pair.hub_data),
        serde_json::to_vec(&applied).unwrap(),
    )
    .unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    let leaf_run = |words: &[&str]| {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(pair.leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        let res = run_words(&mut ctx, words);
        (out.contents(), res)
    };

    let (json, res) = leaf_run(&["practice", "status", "--host", "hub", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["host"], "hub");
    assert_eq!(v["active_ver"], 2);
    assert_eq!(v["applied_ver"], 2);
    assert_eq!(v["harnesses"]["claude"], 2);

    let (text, res) = leaf_run(&["practice", "status", "--host", "hub"]);
    res.unwrap();
    assert!(text.starts_with("Practice on hub:\n"), "{text}");
    assert!(text.contains("applied:  v2 (claude=v2)"), "{text}");

    // A far side that answers with an error: the hint is worded as a
    // possibility, never as the cause.
    fs::write(pair.hub_data.join("practice/config.json"), b"not json").unwrap();
    let (_, res) = leaf_run(&["practice", "status", "--host", "hub"]);
    let msg = format!("{:#}", res.expect_err("hub's status fails"));
    assert!(
        msg.contains(
            "host hub refused practice status (if host hub's agent predates `practice status --host`, update it)"
        ),
        "{msg}"
    );
}

/// `agent bus run` on a host with no practice source (every leaf) still
/// declares the `practice` queryable when `practice` is in `--remote-ops`, so
/// it answers `status`; it refuses snapshot reads, and holds no
/// `serves/practice` token (discovery and auto-sync are store-only).
#[test]
fn serve_bus_answers_practice_status_on_a_host_without_a_source() {
    use super::bus::{BusRunArgs, BusStop, query_bus, serve_bus};

    let Some(busd) = busd_binary() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    let env = super::testenv::TestEnv::new();
    env.ctx.set_termd(Arc::new(NoTerm));
    env.ctx.set_caller_chain(|| Ok(Vec::new()));
    let cfg = env.ctx.cfg().clone();
    agent_bus::init_identity(cfg.bus_dir(), "local").unwrap();
    let args = BusRunArgs {
        listen: String::new(),
        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| s.to_string())
            .collect(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: false,
        args: Vec::new(),
        ..Default::default()
    };
    struct StopOnDrop<'a>(&'a BusStop);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.stop();
        }
    }
    let stop = BusStop::new().unwrap();
    std::thread::scope(|s| {
        let ctx = &env.ctx;
        let run = s.spawn(|| serve_bus(ctx, &args, Some(busd), &stop));
        let _stop_on_panic = StopOnDrop(&stop);
        // serve_bus has no ready event to wait on; this is the startup wait
        // every serve_bus test uses.
        agent_base::await_::until("bus status", || {
            match query_bus(ctx, Duration::from_secs(1)) {
                Ok(_) => ("ok".into(), true),
                Err(e) => (format!("{e:#}"), false),
            }
        });

        let nc = ctx.bus_connect().unwrap();
        let rpc = agent_bus::RpcClient::new(nc.clone(), DEFAULT_RPC_TIMEOUT);
        let bg = Context::background();
        let st = rpc
            .practice_status(&bg, "local")
            .expect("a host without a source answers practice status");
        assert_eq!(st.host, "local");
        assert!(st.source.is_empty());

        let err = rpc
            .practice(&bg, "local", &PracticeRequest::meta())
            .expect_err("a host without a source serves no snapshot");
        assert!(
            format!("{err:#}").contains("no practice store source configured"),
            "{err:#}"
        );
        let tokens = nc
            .alive_now(
                &subject_serves("local", OP_PRACTICE),
                agent_bus::FLEET_TIMEOUT,
            )
            .unwrap();
        assert!(tokens.is_empty(), "no serves/practice token: {tokens:?}");

        // OP_DOCTOR also answers over serve_bus without deadlocking on local/bus.
        let doc = rpc
            .doctor(&bg, "local", &agent_bus::DoctorRequest { strict: false })
            .expect("serve_bus answers OP_DOCTOR");
        assert_eq!(doc.host, "local");
        assert!(!doc.checks.is_empty());

        nc.close();

        stop.stop();
        run.join().unwrap().unwrap();
    });
}

/// Verifies that `PracticeWatcher` syncs snapshots on a leaf WITHOUT auto-applying,
/// while explicit `agent practice apply --host leaf` materializes the leaf's
/// harnesses over `OP_PRACTICE` (zero SSH), and `agent doctor --host leaf` +
/// `--fleet --json` work across hosts.
#[test]
fn explicit_remote_practice_apply_and_remote_doctor_work_across_linked_bus() {
    let Some(pair) = start_linked_pair() else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };

    // Publish v1 on hub and sync it to leaf via PracticeWatcher.
    let store_src = pair.hub_data.join("source-store");
    seed_store(&store_src, "Remote apply rule v1.");
    save_host_config(
        &pair.hub_data,
        &HostPracticeConfig {
            source: store_src.to_string_lossy().into_owned(),
        },
    )
    .unwrap();
    publish(&store_src, &pair.hub_data, false).unwrap();

    let hub_handler = Arc::new(new_rpc_handler(Arc::clone(&pair.hub_svc)));
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    // Serve leaf with full CLI RPC extras (including OP_DOCTOR and OP_PRACTICE apply).
    let leaf_ctx_holder = {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let ctx = Ctx::new(out.writer(), err.writer());
        ctx.set_cfg(pair.leaf_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        ctx
    };
    let leaf_handler = Arc::new(
        super::remote_ops::bus_handler_with(&leaf_ctx_holder, Arc::clone(&pair.leaf_svc)).unwrap(),
    );
    let _leaf_rpc = serve_rpc(&pair.leaf_conn, "leaf", leaf_handler, ALL_OPS).unwrap();

    let watcher = PracticeWatcher::start(
        pair.leaf_conn.clone(),
        "leaf".into(),
        pair.leaf_data.clone(),
        stderr_log(),
    )
    .unwrap();
    let _serves = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    assert!(
        watcher.wait_installed_ver(1, WAIT_TIMEOUT),
        "PracticeWatcher must sync v1 to leaf cache"
    );
    watcher.stop();

    // Confirm PracticeWatcher NEVER auto-applied on leaf.
    assert!(
        agent_practice::materialize::load_applied_manifest(&pair.leaf_data).is_none(),
        "PracticeWatcher must NOT auto-apply on leaf"
    );

    let hub_run = |words: &[&str]| {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(pair.hub_cfg.clone());
        ctx.set_termd(Arc::new(NoTerm));
        let res = run_words(&mut ctx, words);
        (out.contents(), res)
    };

    // Explicit remote dry-run over OP_PRACTICE from hub -> leaf.
    let (dry_json, res) = hub_run(&["practice", "apply", "--host", "leaf", "--dry-run", "--json"]);
    res.unwrap();
    let dry_rep: agent_bus::PracticeApplyResponse = serde_json::from_str(&dry_json).unwrap();
    assert_eq!(dry_rep.host, "leaf");
    assert!(dry_rep.dry_run);
    assert_eq!(dry_rep.practice_ver, 1);

    // Remote --force is refused both by the CLI and by the remote RPC handler directly.
    let (_, cli_force_res) = hub_run(&["practice", "apply", "--host", "leaf", "--force"]);
    assert!(
        cli_force_res.is_err(),
        "CLI must refuse --force on remote --host"
    );
    let hub_rpc = agent_bus::RpcClient::new(pair.hub_conn.clone(), WAIT_TIMEOUT);
    let direct_force_err = hub_rpc
        .practice_apply(
            &agent_bus::Context::background(),
            "leaf",
            &agent_bus::PracticeApplyRequest {
                dry_run: false,
                force: true,
            },
        )
        .expect_err("remote RPC handler must refuse force=true over the bus");
    assert!(
        format!("{direct_force_err:#}").contains("refuses --force"),
        "unexpected force refusal error: {direct_force_err:#}"
    );

    // Remote doctor --host leaf --json and --fleet --json.
    let (doc_json, _) = hub_run(&["doctor", "--host", "leaf", "--json"]);
    let doc_rep: agent_bus::DoctorReport = serde_json::from_str(&doc_json).unwrap();
    assert_eq!(doc_rep.host, "leaf");
    assert!(!doc_rep.checks.is_empty());

    let (fleet_json, _) = hub_run(&["doctor", "--fleet", "--json"]);
    let fleet_rep: agent_bus::FleetDoctorReport = serde_json::from_str(&fleet_json).unwrap();
    let hosts: Vec<&str> = fleet_rep.hosts.iter().map(|h| h.host.as_str()).collect();
    assert!(
        hosts.contains(&"hub") && hosts.contains(&"leaf"),
        "{hosts:?}"
    );
}
