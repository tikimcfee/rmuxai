//! Model-free, level-triggered hub reconciler (`agent bus run` + `agent task reconcile`).
//!
//! Runs inside `serve_bus` only while this host serves the fleet task store
//! (`serve_tasks` is true). Evaluates five deterministic predicates on a slow
//! supervision tick (60s) over live SQLite task state and cross-host `fleet`
//! snapshots, deduplicates alerts in `task_meta` (`reconcile_alert:<key>`),
//! auto-clears resolved keys, and delivers one-shot notifications to live agent
//! leads/parents via normal `send` (never `"person"`/`"user"`, never ended agents).
//! Zero LLM calls; instant `<1ms` shutdown via Condvar.

use std::collections::BTreeSet;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use agent_bus::{
    AgentRef, Conn, Context, DEFAULT_RPC_TIMEOUT, FleetView, RpcClient, SendRequest, TaskAction,
    TaskArtifactsRequest, TaskListRequest, TaskReply, TaskRequest, TaskState, Time,
};
use agent_fleet::fleet::{self, HostBuild, Options as FleetOptions};
pub use agent_fleet::reconcile::{DeliveredAlert, ReconcileRunResult};
use agent_fleet::reconcile::{
    ReconcileConfig, ReconcileFinding, ReconcilePlan, reconcile_plan_with_artifacts,
};
use agent_service::{AgentService, SendOptions, TaskCaller};

use super::bus_gone::Log;
use super::bus_installs::LocalBuildFn;

/// Caller agent name used when the reconciler reads tasks or sends alerts.
pub const RECONCILER_CALLER: &str = "reconciler";

/// Supervision tick interval for age/silence predicates (2m/5m/30m/2h).
pub const DEFAULT_RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

/// How long [`HubReconciler::stop`] waits for the worker thread after waking it.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Background level-triggered reconciler running on the task-store host.
pub struct HubReconciler {
    inner: Arc<Inner>,
}

struct Inner {
    local_host: String,
    svc: Arc<AgentService>,
    rpc: RpcClient,
    local_build: LocalBuildFn,
    interval: Duration,
    log: Log,
    wake: (Mutex<WakeState>, Condvar),
    state: Mutex<ReconcilerState>,
}

struct WakeState {
    stopped: bool,
    kick_seq: u64,
}

struct ReconcilerState {
    done: Option<mpsc::Receiver<()>>,
    stopped_reason: Option<String>,
}

impl HubReconciler {
    /// Starts the hub reconciler for `serve_bus`, logging any startup failure
    /// instead of aborting the bus.
    pub fn start_or_log(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
    ) -> (Option<Self>, Option<String>) {
        match Self::start_with(
            nc,
            Arc::clone(&svc),
            Arc::clone(&log),
            DEFAULT_RECONCILE_INTERVAL,
            DEFAULT_RPC_TIMEOUT,
            Arc::new(super::fleet::host_build),
        ) {
            Ok(r) => (Some(r), None),
            Err(e) => {
                let err_msg = format!("failed to start: {e:#}");
                log(&format!(
                    "agent bus: task reconciler failed to start (continuing without it): {e:#}"
                ));
                (None, Some(err_msg))
            }
        }
    }

    pub fn start_with(
        nc: Conn,
        svc: Arc<AgentService>,
        log: Log,
        interval: Duration,
        rpc_timeout: Duration,
        local_build: LocalBuildFn,
    ) -> anyhow::Result<Self> {
        let local_host = agent_bus::identity_host(svc.config().bus_dir())
            .unwrap_or_else(|| svc.config().host.clone());
        let (done_tx, done_rx) = mpsc::channel();
        let rpc = RpcClient::new(nc, rpc_timeout);
        let inner = Arc::new(Inner {
            local_host,
            svc,
            rpc,
            local_build,
            interval,
            log,
            wake: (
                Mutex::new(WakeState {
                    stopped: false,
                    kick_seq: 0,
                }),
                Condvar::new(),
            ),
            state: Mutex::new(ReconcilerState {
                done: Some(done_rx),
                stopped_reason: None,
            }),
        });
        let me = Arc::clone(&inner);
        let thread = std::thread::Builder::new()
            .name("agent-bus-reconcile".to_string())
            .spawn(move || {
                me.run();
                let _ = done_tx.send(());
            });
        if let Err(e) = thread {
            inner.state.lock().unwrap().done = None;
            return Err(anyhow::anyhow!("starting reconciler thread: {e}"));
        }
        Ok(Self { inner })
    }

    /// Live status label for `BusInfo` / `agent bus status`.
    pub fn status_label(&self) -> String {
        let st = self.inner.state.lock().unwrap();
        match &st.stopped_reason {
            Some(reason) => format!("stopped: {reason}"),
            None => "running".to_string(),
        }
    }

    /// Wakes the worker thread and waits up to [`STOP_WAIT`] for clean exit.
    pub fn stop(&self) {
        let done = {
            let mut wake = self.inner.wake.0.lock().unwrap();
            wake.stopped = true;
            self.inner.wake.1.notify_all();
            self.inner.state.lock().unwrap().done.take()
        };
        if let Some(done) = done {
            let _ = done.recv_timeout(STOP_WAIT);
        }
    }
}

impl Drop for HubReconciler {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Inner {
    fn run(self: &Arc<Self>) {
        let (lock, cvar) = &self.wake;
        let mut last_kick = 0u64;
        loop {
            {
                let mut guard = lock.lock().unwrap();
                if guard.stopped {
                    break;
                }
                if guard.kick_seq == last_kick {
                    let (g, _) = cvar.wait_timeout(guard, self.interval).unwrap();
                    guard = g;
                }
                if guard.stopped {
                    break;
                }
                last_kick = guard.kick_seq;
            }

            let now = agent_bus::time_now();
            let live_cfg = self.svc.live_config();
            let peers: Vec<String> = agent_bus::load_peers(live_cfg.bus_dir())
                .unwrap_or_default()
                .into_iter()
                .map(|p| p.host)
                .collect();
            let build = (self.local_build)();
            if let Err(e) = run_reconcile_pass(
                &self.local_host,
                &self.svc,
                Some(&self.rpc),
                &peers,
                &build,
                now,
                false,
                Some(&self.log),
            ) {
                (self.log)(&format!("agent bus: reconciler pass failed: {e:#}"));
            }
        }
    }
}

/// Runs one full reconciliation pass on a task-store host, gathering live
/// active tasks + local & peer fleet snapshots, evaluating [`reconcile_plan`],
/// delivering new alerts (when `!dry_run`), and syncing `reconcile_alert:*`
/// dedupe keys in SQLite.
#[allow(clippy::too_many_arguments)]
pub fn run_reconcile_pass(
    local_host: &str,
    svc: &AgentService,
    rpc: Option<&RpcClient>,
    peers: &[String],
    local_build: &HostBuild,
    now: Time,
    dry_run: bool,
    log: Option<&Log>,
) -> anyhow::Result<ReconcileRunResult> {
    let live_cfg = svc.live_config();
    let caller = TaskCaller::local(local_host, RECONCILER_CALLER, None);
    let reply = svc.tasks(
        &caller,
        TaskRequest::new(TaskAction::List(TaskListRequest {
            state: Some(TaskState::Active),
            ..Default::default()
        })),
    )?;
    let TaskReply::Items(mut tasks) = reply else {
        anyhow::bail!("unexpected task list reply in reconciler: {reply:?}");
    };
    let landed_uncleaned = match svc.tasks(
        &caller,
        TaskRequest::new(TaskAction::Artifacts(TaskArtifactsRequest {
            landed: true,
            uncleaned: true,
            ..Default::default()
        })),
    ) {
        Ok(TaskReply::Artifacts(arts)) => arts,
        _ => Vec::new(),
    };
    append_closed_tasks_for_artifacts(svc, &caller, &mut tasks, &landed_uncleaned);

    let fleet_opts = FleetOptions {
        report: false,
        now: Some(now),
        ..Default::default()
    };
    let local = fleet::local(svc, svc.storage(), &live_cfg, local_build, &fleet_opts)?;
    let view: FleetView = fleet::gather(local, rpc, peers, &fleet_opts);
    let alerted: BTreeSet<String> = svc.list_reconcile_alerts()?.into_keys().collect();
    let rec_cfg = ReconcileConfig {
        tasks: live_cfg.tasks.clone(),
        unsent_hosts: agent_bus::load_peers(live_cfg.bus_dir())?
            .into_iter()
            .filter(|p| p.one_way)
            .map(|p| p.host.to_ascii_lowercase())
            .collect(),
        ..Default::default()
    };
    let plan = reconcile_plan_with_artifacts(
        &tasks,
        &landed_uncleaned,
        &view.hosts,
        &alerted,
        now,
        &rec_cfg,
    );
    let store_now = agent_store::Time::from_timestamp_offset(now.timestamp(), now.offset());

    let result = deliver_and_sync_with(
        local_host,
        &plan,
        dry_run,
        |target, finding| send_alert(local_host, svc, rpc, target, finding),
        |active_keys, sent_keys| svc.sync_reconcile_alerts(active_keys, sent_keys, store_now),
    )?;
    if let Some(log) = log {
        for err in &result.errors {
            log(&format!("agent bus: reconciler: {err}"));
        }
    }
    Ok(result)
}

/// Pure delivery + dedupe-sync orchestration (tested with zero sleeps and
/// injected send/sync closures).
pub(crate) fn deliver_and_sync_with(
    _local_host: &str,
    plan: &ReconcilePlan,
    dry_run: bool,
    mut send_fn: impl FnMut(&str, &ReconcileFinding) -> anyhow::Result<()>,
    mut sync_fn: impl FnMut(&BTreeSet<String>, &[String]) -> anyhow::Result<()>,
) -> anyhow::Result<ReconcileRunResult> {
    let mut delivered = Vec::new();
    let mut sent_keys = Vec::new();
    let mut errors = Vec::new();

    if !dry_run {
        for finding in &plan.new_alerts {
            let Some(recipient) = finding.recipient.as_deref() else {
                continue;
            };
            match send_fn(recipient, finding) {
                Ok(()) => {
                    sent_keys.push(finding.key.clone());
                    delivered.push(DeliveredAlert {
                        key: finding.key.clone(),
                        recipient: recipient.to_string(),
                        summary: finding.summary.clone(),
                    });
                }
                Err(e) => {
                    // If the alert was already typed into the recipient's input
                    // box but Enter failed to submit it (`UnsubmittedError`),
                    // record the dedupe key so the next tick does not queue a
                    // duplicate behind the stranded text (t655).
                    let already_typed = e
                        .downcast_ref::<agent_service::UnsubmittedError>()
                        .is_some()
                        || format!("{e:#}").contains(agent_service::UNSUBMITTED_MARKER);
                    if already_typed {
                        sent_keys.push(finding.key.clone());
                    }
                    errors.push(format!("alert {} to {}: {e:#}", finding.key, recipient));
                }
            }
        }
        sync_fn(&plan.active_keys, &sent_keys)?;
    }

    Ok(ReconcileRunResult {
        dry_run,
        findings: plan.findings.clone(),
        delivered,
        errors,
    })
}

fn send_alert(
    local_host: &str,
    svc: &AgentService,
    rpc: Option<&RpcClient>,
    target: &str,
    finding: &ReconcileFinding,
) -> anyhow::Result<()> {
    let (agent_name, target_host) = target
        .rsplit_once('@')
        .ok_or_else(|| anyhow::anyhow!("invalid alert recipient {target:?}"))?;
    let body = format!(
        "[from {RECONCILER_CALLER}@{local_host}] {}",
        finding.summary
    );
    if target_host.eq_ignore_ascii_case(local_host) {
        svc.send(
            &Context::background(),
            agent_name,
            &body,
            SendOptions {
                from: RECONCILER_CALLER.to_string(),
                topic: finding.key.clone(),
                ..Default::default()
            },
        )?;
        Ok(())
    } else {
        let rpc = rpc.ok_or_else(|| {
            anyhow::anyhow!("no bus connection to reach remote recipient {target}")
        })?;
        let r = AgentRef {
            name: agent_name.to_string(),
            host: target_host.to_string(),
        };
        rpc.send_message(
            &Context::background(),
            &r,
            SendRequest {
                agent: String::new(),
                message: body,
                now: false,
                from: format!("{RECONCILER_CALLER}@{local_host}"),
                urgency: String::new(),
                replace: false,
                supersede: 0,
                topic: finding.key.clone(),
            },
        )?;
        Ok(())
    }
}

/// Looks up any closed tasks referenced by `artifacts` that are not already in
/// `tasks` so `reconcile_plan_with_artifacts` ages landed-uncleaned artifacts
/// from each task's real `closed_at` timestamp instead of `art.created_at`.
pub(crate) fn append_closed_tasks_for_artifacts(
    svc: &AgentService,
    caller: &TaskCaller,
    tasks: &mut Vec<agent_bus::TaskItem>,
    artifacts: &[agent_bus::TaskArtifact],
) {
    if artifacts.is_empty() {
        return;
    }
    let mut seen: BTreeSet<String> = tasks.iter().map(|t| t.id.clone()).collect();
    for art in artifacts {
        if art.item_id.is_empty() || !seen.insert(art.item_id.clone()) {
            continue;
        }
        if let Ok(TaskReply::Detail(detail)) = svc.tasks(
            caller,
            TaskRequest::new(TaskAction::Show {
                id: art.item_id.clone(),
            }),
        ) {
            tasks.push(detail.item);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    use agent_fleet::reconcile::{ReconcileFinding, ReconcileKind, ReconcilePlan};

    use super::*;

    fn finding(key: &str, recipient: Option<&str>) -> ReconcileFinding {
        ReconcileFinding {
            key: key.to_string(),
            kind: ReconcileKind::OverBudget,
            summary: format!("summary for {key}"),
            recipient: recipient.map(str::to_string),
            task_id: Some("hub-t1".to_string()),
            host: Some("hub".to_string()),
            agent: Some("worker".to_string()),
        }
    }

    #[test]
    fn deliver_and_sync_retries_failed_sends_and_skips_dry_run() {
        let f_ok = finding("budget:hub-t1:1:7200", Some("lead@hub"));
        let f_fail = finding("stale:hub-t2:200", Some("lead2@hub"));
        let f_none = finding("dead_owner:hub-t3:w@hub", None);
        let active: BTreeSet<String> = [f_ok.key.clone(), f_fail.key.clone(), f_none.key.clone()]
            .into_iter()
            .collect();
        let plan = ReconcilePlan {
            findings: vec![f_ok.clone(), f_fail.clone(), f_none.clone()],
            new_alerts: vec![f_ok.clone(), f_fail.clone(), f_none.clone()],
            active_keys: active.clone(),
        };

        // dry_run sends nothing and does not sync.
        let mut called_send = false;
        let mut called_sync = false;
        let dry = deliver_and_sync_with(
            "hub",
            &plan,
            true,
            |_, _| {
                called_send = true;
                Ok(())
            },
            |_, _| {
                called_sync = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.findings.len(), 3);
        assert!(dry.delivered.is_empty());
        assert!(!called_send);
        assert!(!called_sync);

        // Live run: f_ok succeeds and is persisted; f_fail errors and is NOT persisted (retries next tick);
        // f_none has no recipient and is not sent.
        let synced_active = Arc::new(Mutex::new(BTreeSet::new()));
        let synced_sent = Arc::new(Mutex::new(Vec::new()));
        let sa = Arc::clone(&synced_active);
        let ss = Arc::clone(&synced_sent);
        let live = deliver_and_sync_with(
            "hub",
            &plan,
            false,
            |target, _f| {
                if target == "lead@hub" {
                    Ok(())
                } else {
                    anyhow::bail!("transient rpc timeout")
                }
            },
            |act, sent| {
                *sa.lock().unwrap() = act.clone();
                *ss.lock().unwrap() = sent.to_vec();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(live.delivered.len(), 1);
        assert_eq!(live.delivered[0].recipient, "lead@hub");
        assert_eq!(live.errors.len(), 1);
        assert!(live.errors[0].contains("transient rpc timeout"));
        assert_eq!(*synced_active.lock().unwrap(), active);
        assert_eq!(*synced_sent.lock().unwrap(), vec!["budget:hub-t1:1:7200"]);

        // t655: UnsubmittedError means the alert was already typed into the
        // recipient's input box ("don't send it again"), so the reconciler
        // records the dedupe key alongside the error instead of re-queueing a
        // duplicate on the next tick.
        let unsub_sent = Arc::new(Mutex::new(Vec::new()));
        let us = Arc::clone(&unsub_sent);
        let unsub = deliver_and_sync_with(
            "hub",
            &plan,
            false,
            |_target, _f| {
                Err(agent_service::UnsubmittedError {
                    agent: "lead".into(),
                    session: "agent-lead".into(),
                    enters: 3,
                }
                .into())
            },
            |_act, sent| {
                *us.lock().unwrap() = sent.to_vec();
                Ok(())
            },
        )
        .unwrap();
        assert!(unsub.delivered.is_empty());
        assert_eq!(unsub.errors.len(), 2);
        assert_eq!(
            *unsub_sent.lock().unwrap(),
            vec!["budget:hub-t1:1:7200", "stale:hub-t2:200"]
        );

        // String-error fallback path: when `UnsubmittedError` crosses the bus
        // as a plain string error (no typed downcast), `UNSUBMITTED_MARKER`
        // still records the dedupe key so the reconciler never duplicates alerts.
        let rendered = agent_service::UnsubmittedError {
            agent: "lead".into(),
            session: "agent-lead".into(),
            enters: 3,
        }
        .to_string();
        assert!(rendered.contains(agent_service::UNSUBMITTED_MARKER));
        let str_sent = Arc::new(Mutex::new(Vec::new()));
        let ss_str = Arc::clone(&str_sent);
        let str_res = deliver_and_sync_with(
            "hub",
            &plan,
            false,
            |_target, _f| {
                let err = anyhow::anyhow!("remote rpc send failed: {rendered}");
                assert!(
                    err.downcast_ref::<agent_service::UnsubmittedError>()
                        .is_none()
                );
                Err(err)
            },
            |_act, sent| {
                *ss_str.lock().unwrap() = sent.to_vec();
                Ok(())
            },
        )
        .unwrap();
        assert!(str_res.delivered.is_empty());
        assert_eq!(str_res.errors.len(), 2);
        assert_eq!(
            *str_sent.lock().unwrap(),
            vec!["budget:hub-t1:1:7200", "stale:hub-t2:200"]
        );
    }

    #[test]
    fn run_reconcile_pass_uses_closed_at_not_created_at_for_landed_artifacts() {
        use agent_store::task_items::NewTaskArtifact;

        let mut env = crate::cli::testenv::TestEnv::new();
        env.ctx.set_termd(Arc::new(crate::cli::testenv::NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        env.no_bus();
        std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
        crate::cli::bus_identity::save_bus_settings(
            &env.ctx,
            &crate::cli::bus_identity::BusSettings {
                listen: "127.0.0.1:7422".into(),
                remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                task_store: Some(true),
                ..Default::default()
            },
        )
        .unwrap();

        let (out, res) = env.run(&["task", "create", "Landed task", "--claim", "--json"]);
        res.unwrap();
        let created: agent_bus::TaskItem = serde_json::from_str(&out).unwrap();

        // Attach a worktree artifact and close the task.
        let store = env.store();
        store
            .mutate_task_item(&created.id, None, |m| {
                m.add_artifact(&NewTaskArtifact {
                    kind: "checkout".into(),
                    host: "local".into(),
                    ref_value: "/var/tmp/repo-wt-old".into(),
                    created_by: "lead@local".into(),
                })?;
                Ok(())
            })
            .unwrap();

        let (done_out, res) = env.run(&[
            "task",
            "done",
            &created.id,
            "--resolution",
            "landed cleanly",
            "--json",
        ]);
        res.unwrap();
        let done: agent_bus::TaskItem = serde_json::from_str(&done_out).unwrap();
        let closed_secs = done.closed_at.timestamp().as_second();

        // Rewind artifact's created_at to 72h prior to close directly in SQLite.
        let old_created = jiff::Timestamp::from_second(closed_secs - 72 * 3600)
            .unwrap()
            .to_string();
        let conn = rusqlite::Connection::open(&env.ctx.cfg().database_path).unwrap();
        conn.execute(
            "UPDATE task_artifacts SET created_at = ?1 WHERE item_id = ?2",
            rusqlite::params![old_created, created.id],
        )
        .unwrap();
        drop(conn);

        let svc = env.ctx.service().unwrap();
        let build = crate::cli::fleet::host_build();

        // 2h after landing: artifact is 74h old since creation, but only 2h since
        // landing -> MUST NOT fire UncleanedArtifacts.
        let soon_after = agent_bus::Time::from_utc(
            jiff::Timestamp::from_second(closed_secs + 2 * 3600).unwrap(),
        );
        let res_soon =
            run_reconcile_pass("local", svc, None, &[], &build, soon_after, true, None).unwrap();
        assert!(
            !res_soon
                .findings
                .iter()
                .any(|f| f.kind == ReconcileKind::UncleanedArtifacts),
            "must age from closed_at (2h), not created_at (74h): {:?}",
            res_soon.findings
        );

        // 26h+ after landing: now past 24h landing window -> MUST fire with ~1d2h age
        // (not ~4d from created_at).
        let overdue = agent_bus::Time::from_utc(
            jiff::Timestamp::from_second(closed_secs + 26 * 3600 + 60).unwrap(),
        );
        let res_late =
            run_reconcile_pass("local", svc, None, &[], &build, overdue, true, None).unwrap();
        let art_f = res_late
            .findings
            .iter()
            .find(|f| f.kind == ReconcileKind::UncleanedArtifacts)
            .expect("expected UncleanedArtifacts once 26h past closed_at");
        assert!(
            art_f.summary.contains("oldest 1d2h"),
            "expected landing age 1d2h, got: {}",
            art_f.summary
        );
    }
}
