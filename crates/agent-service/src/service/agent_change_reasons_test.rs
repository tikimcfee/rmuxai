//! End-to-end tests that real `AgentService` operations set `AgentChangeEvent.reason`.
//!
//! Moved here from `cli/bus_claims_test.rs` when `ClaimWatcher` was removed in schema v3:
//! this is the end-to-end proof that `cleanup`, failed-spawn rollback, and `resume`
//! (`publish_run_replaced`) populate `AgentChangeEvent.reason`, `namespace`, and `session`,
//! and omit empty `reason` on the wire.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use agent_backend::namedagents::{new_agy_backend, new_claude_backend, new_shell_backend};
use agent_backend::{END_QUIT, Registry};
use agent_base::config::Config;
use agent_bus::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REASON_REPLACED,
    AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, AgentChangeEvent, StatusEvent,
};
use agent_store::{Agent, Store, Time as StoreTime};
use agent_termd::{Ops, Session};

use super::{
    AGENT_STATUS_ENDED, AgentService, Context as SvcCtx, EventPublisher, ResumeOptions,
    SpawnOptions, StatusReport,
};

#[derive(Default)]
struct FakeTerm {
    sessions: Mutex<HashSet<String>>,
}

impl FakeTerm {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn add(&self, name: &str) {
        self.sessions.lock().unwrap().insert(name.to_string());
    }
}

impl Ops for FakeTerm {
    fn create_session(&self, name: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string());
        Ok(())
    }
    fn create_session_in(
        &self,
        name: &str,
        _: &str,
        _: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().insert(name.to_string());
        Ok(())
    }
    fn kill_session(&self, name: &str) -> anyhow::Result<()> {
        self.sessions.lock().unwrap().remove(name);
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, name: &str) -> anyhow::Result<bool> {
        Ok(self.sessions.lock().unwrap().contains(name))
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .map(|n| Session {
                name: n.clone(),
                ..Default::default()
            })
            .collect())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

#[derive(Clone, Default)]
struct RecordingEvents {
    changes: Arc<Mutex<Vec<AgentChangeEvent>>>,
}

impl RecordingEvents {
    fn take(&self) -> Vec<AgentChangeEvent> {
        std::mem::take(&mut *self.changes.lock().unwrap())
    }
}

impl EventPublisher for RecordingEvents {
    fn publish_status(&self, _ev: &StatusEvent) -> anyhow::Result<()> {
        Ok(())
    }

    fn publish_agent_change(&self, ev: &AgentChangeEvent) -> anyhow::Result<()> {
        self.changes.lock().unwrap().push(ev.clone());
        Ok(())
    }
}

fn make_service(
    dir: &tempfile::TempDir,
    agent_binary: Option<&str>,
) -> (AgentService, Arc<Store>, Arc<FakeTerm>, RecordingEvents) {
    let mut cfg = Config {
        host: "hub".into(),
        backend: "shell".into(),
        session_prefix: "agent-".into(),
        database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
        log_dir: dir.path().join("logs").to_string_lossy().into_owned(),
        state_dir: dir.path().join("state").to_string_lossy().into_owned(),
        ..Default::default()
    };
    if let Some(bin) = agent_binary {
        cfg.agent_binary = bin.into();
    }
    let store = Arc::new(Store::open(dir.path().join("rmuxai.db")).unwrap());
    let term = FakeTerm::new();
    let reg = Registry::new();
    reg.register(Arc::new(new_claude_backend()));
    reg.register(Arc::new(new_agy_backend()));
    reg.register(Arc::new(new_shell_backend()));
    let mut svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::clone(&term) as Arc<dyn Ops>,
        Arc::new(reg),
        "test-build",
    );
    let rec = RecordingEvents::default();
    svc.set_event_publisher(Some(Box::new(rec.clone())));
    (svc, store, term, rec)
}

/// Real `AgentService` operations emit the right `AgentChangeEvent.reason`:
/// - `spawn` emits `spawned` with empty reason (omitted on wire);
/// - failed-spawn rollback emits `removed` with `reason = "failed_spawn"`;
/// - `cleanup` emits `removed` with `reason = "cleanup"`;
/// - `publish_run_replaced` (resume/revive) emits `removed` with `reason = "replaced"`
///   followed by `spawned` with empty reason.
#[test]
fn agent_change_reasons_from_service_operations() {
    let dir = tempfile::tempdir().unwrap();
    let (svc, store, term, rec) = make_service(&dir, None);

    // 1. Real cleanup emits `removed` with `reason = "cleanup"`, `namespace`, and `session`.
    let clean_sess = svc.config().session_name("clean-me");
    term.add(&clean_sess);
    store
        .create_agent(&Agent {
            name: "clean-me".into(),
            session_name: clean_sess.clone(),
            backend: "shell".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    let expected_ns = svc.agent_namespace().to_string();
    assert!(!expected_ns.is_empty());
    let stored = store.get_agent("clean-me").unwrap().unwrap();
    let info = svc.agent_info(&stored);
    assert_eq!(info.namespace, expected_ns);
    assert_eq!(info.session, stored.session_name);

    svc.cleanup("clean-me").expect("cleanup");
    let evs = rec.take();
    assert_eq!(evs.len(), 1, "expected 1 cleanup event, got {evs:?}");
    let ev = &evs[0];
    assert_eq!(ev.agent, "clean-me");
    assert_eq!(ev.change, AGENT_CHANGE_REMOVED);
    assert_eq!(ev.reason, AGENT_CHANGE_REASON_CLEANUP);
    assert_eq!(ev.namespace, expected_ns);
    assert_eq!(ev.session, stored.session_name);

    // 2. Real failed-spawn rollback emits `spawned` (no reason on wire) then
    //    `removed` with `reason = "failed_spawn"`.
    // Setting `agent_binary` to a path without Claude hooks makes `claude`
    // fail inside `launch_command` right after `store_agent`, running `abort`.
    let fail_dir = tempfile::tempdir().unwrap();
    let (fail_svc, _fail_store, _fail_term, fail_rec) =
        make_service(&fail_dir, Some("/nonexistent/agent-bin-for-failed-spawn"));
    let err = fail_svc
        .spawn(
            &SvcCtx::background(),
            SpawnOptions {
                name: "boom".into(),
                backend: "claude".into(),
                cwd: fail_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            },
        )
        .expect_err("spawn must fail without Claude hooks installed");
    assert!(
        format!("{err:#}").contains("hooks"),
        "expected hooks check failure, got: {err:#}"
    );
    let fail_evs = fail_rec.take();
    assert_eq!(
        fail_evs.len(),
        2,
        "expected spawned + failed_spawn events, got {fail_evs:?}"
    );
    let ev_first = &fail_evs[0];
    let raw_first = serde_json::to_value(ev_first).unwrap();
    assert!(
        raw_first.get("reason").is_none(),
        "empty reason must be omitted on wire: {raw_first}"
    );
    let fail_ns = fail_svc.agent_namespace().to_string();
    let fail_sess = fail_svc.config().session_name("boom");
    assert_eq!(
        (
            ev_first.agent.as_str(),
            ev_first.change.as_str(),
            ev_first.reason.as_str(),
            ev_first.namespace.as_str(),
            ev_first.session.as_str(),
        ),
        (
            "boom",
            AGENT_CHANGE_SPAWNED,
            "",
            fail_ns.as_str(),
            fail_sess.as_str()
        )
    );
    let ev_second = &fail_evs[1];
    assert_eq!(
        (
            ev_second.agent.as_str(),
            ev_second.change.as_str(),
            ev_second.reason.as_str(),
            ev_second.namespace.as_str(),
            ev_second.session.as_str(),
        ),
        (
            "boom",
            AGENT_CHANGE_REMOVED,
            AGENT_CHANGE_REASON_FAILED_SPAWN,
            fail_ns.as_str(),
            fail_sess.as_str(),
        )
    );

    // 3. Real `resume` (`publish_run_replaced`) emits `removed` with
    //    `reason = "replaced"` followed by `spawned` with empty reason.
    // Use `agy` backend (no global hooks required) with a recorded session id.
    let resume_sess = svc.config().session_name("resumable");
    term.add(&resume_sess);
    store
        .create_agent(&Agent {
            name: "resumable".into(),
            session_name: resume_sess.clone(),
            backend: "agy".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            created_at: StoreTime::now(),
            ..Default::default()
        })
        .unwrap();
    svc.report(
        "resumable",
        StatusReport {
            status: AGENT_STATUS_ENDED,
            end_reason: END_QUIT,
            event: "SessionEnd".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let _ = svc.resume(
        &SvcCtx::background(),
        ResumeOptions {
            name: "resumable".into(),
            session_id: "conv-1234".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        },
    );
    let res_evs = rec.take();
    assert_eq!(
        res_evs.len(),
        2,
        "expected replaced + spawned events, got {res_evs:?}"
    );
    let ev_r1 = &res_evs[0];
    assert_eq!(
        (
            ev_r1.agent.as_str(),
            ev_r1.change.as_str(),
            ev_r1.reason.as_str(),
            ev_r1.namespace.as_str(),
            ev_r1.session.as_str(),
        ),
        (
            "resumable",
            AGENT_CHANGE_REMOVED,
            AGENT_CHANGE_REASON_REPLACED,
            expected_ns.as_str(),
            resume_sess.as_str(),
        )
    );
    let ev_r2 = &res_evs[1];
    let raw_r2 = serde_json::to_value(ev_r2).unwrap();
    assert!(
        raw_r2.get("reason").is_none(),
        "spawned must omit reason: {raw_r2}"
    );
    assert_eq!(
        (
            ev_r2.agent.as_str(),
            ev_r2.change.as_str(),
            ev_r2.reason.as_str(),
            ev_r2.namespace.as_str(),
            ev_r2.session.as_str(),
        ),
        (
            "resumable",
            AGENT_CHANGE_SPAWNED,
            "",
            expected_ns.as_str(),
            resume_sess.as_str(),
        )
    );
}
