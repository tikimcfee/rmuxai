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
    TaskListRequest, TaskReply, TaskRequest, TaskState, Time,
};
use agent_fleet::fleet::{self, HostBuild, Options as FleetOptions};
use agent_fleet::reconcile::{ReconcileConfig, ReconcileFinding, ReconcilePlan, reconcile_plan};
use agent_service::{AgentService, SendOptions, TaskCaller};
use serde::Serialize;

use super::bus_gone::Log;
use super::bus_installs::LocalBuildFn;

/// Caller agent name used when the reconciler reads tasks or sends alerts.
pub const RECONCILER_CALLER: &str = "reconciler";

/// Supervision tick interval for age/silence predicates (2m/5m/30m/2h).
pub const DEFAULT_RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

/// How long [`HubReconciler::stop`] waits for the worker thread after waking it.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Structured output of one reconciliation pass (shared by background loop and
/// `agent task reconcile [--dry-run] [--json]`).
#[derive(Debug, Clone, Default, Serialize)]
pub struct ReconcileRunResult {
    pub dry_run: bool,
    pub findings: Vec<ReconcileFinding>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub delivered: Vec<DeliveredAlert>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeliveredAlert {
    pub key: String,
    pub recipient: String,
    pub summary: String,
}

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
    let TaskReply::Items(tasks) = reply else {
        anyhow::bail!("unexpected task list reply in reconciler: {reply:?}");
    };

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
        ..Default::default()
    };
    let plan = reconcile_plan(&tasks, &view.hosts, &alerted, now, &rec_cfg);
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
    }
}
