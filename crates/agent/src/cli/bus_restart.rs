//! Event-driven turn-boundary `RestartController` hosted inside `agent bus run`
//! (`OP_RESTART`).
//!
//! State-model guarantees (event-driven; no polling loops or periodic timers;
//! failure-bound timeouts only):
//! - **Single authority & single controller:** one `RestartController` per host
//!   inside `serve_bus`, serialized per agent via `in_flight` mutex and tracked
//!   with monotonic `_restart_gen` + `_restart_state` in SQLite, announcing
//!   every phase change via `CHANGED_RESTART` (`id: "<agent>:<phase>"`).
//! - **Startup reconciliation:** on `serve_bus` start, any non-terminal
//!   `_restart_state` left over from a prior bus process is marked
//!   `"interrupted"` and logged.
//! - **Zero-race `--self` / detached handoff:** subscribes to
//!   `subject_status(host, agent)` and `subject_lifecycle(host, agent)` AND
//!   flushes on the bus BEFORE inspecting current status or returning from
//!   `detach: true`.
//! - **Failure-safe ordering:** optional `--apply-practice` runs BEFORE stopping
//!   the agent; permission prompts (`waiting`) mid-turn keep waiting instead of
//!   silently cancelling; `idle` is re-verified immediately before typing `/exit`
//!   (looping back if new work arrived); once stopped, relaunch runs
//!   unconditionally with a dedicated spawn timeout; detached completions and
//!   failures notify `requested_by`.
//! - **OS-event CLI PID drain:** before sending `/exit`, opens `ExitWatch`
//!   (`pidfd_open` / `kqueue`) only on the agent's CLI/launch processes (not
//!   unrelated background jobs/MCP servers).

use std::collections::{HashMap, HashSet};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_backend::namedagents::agy_footer_running_tasks;
use agent_base::types::resumable_backend;
use agent_base::util::{ExitWatch, wait_exits};
use agent_bus::{
    AGENT_CHANGE_REMOVED, AgentRef, CHANGED_JOBS, CHANGED_RESTART, CHANGED_STORE, CancelFn,
    ChangedEvent, Conn, Context, ContextError, DEFAULT_RPC_TIMEOUT, RestartRequest,
    RestartResponse, RpcClient, SPAWN_TIMEOUT, SendRequest, StatusEvent, SubscribeKey,
    Subscription, Time as BusTime, decode_agent_change, decode_changed_event, decode_status_event,
    is_canceled, parse_agent_ref, publish_changed, publish_status, subject_changed,
    subject_lifecycle, subject_status,
};
pub use agent_bus::{
    DEFAULT_RESTART_TIMEOUT, RESTART_EXIT_WAIT_TIMEOUT as EXIT_WAIT_TIMEOUT,
    RESTART_PID_REAP_TIMEOUT as PID_REAP_TIMEOUT,
};
use agent_fleet::{handoff, run as fleet_run};
use agent_practice::materialize::{ApplyOptions, apply, is_harness_applied_at};
use agent_practice::snapshot::load_active;
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, AGENT_STATUS_WAITING, ExitBlockedError, InputBlock,
    SendOptions, one_line,
};
use agent_store::{Agent, StateEntry, Store, Time};
use anyhow::Context as _;

use super::bus_gone::Log;
use super::handoff::{handoff_prompt, resolve_handoff_target};
use super::revive::{format_sender_tag, resume_and_rebrief_after_stop, revive_agent_local};
use super::root::{Ctx, CtxShare};

/// Bounds the subscription flush before returning to a caller or checking status.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds waiting for a cancelled/superseded pre-exit generation to unwind.
const CANCEL_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Non-terminal phases that cannot outlive the `serve_bus` process owning them.
const NON_TERMINAL_PHASES: &[&str] = &[
    "waiting_turn_end",
    "waiting_jobs",
    "handoff",
    "stopping",
    "restarting",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelDisposition {
    /// Explicit `agent restart --cancel <name>`.
    UserCancelled,
    /// Superseded by a newer `agent restart --now <name>` request.
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelResult {
    Cancelled,
    AlreadyFinished,
    PointOfNoReturn(u64),
    TimedOut(u64),
}

struct SlotState {
    /// `true` while still in pre-exit phases (`waiting_turn_end`, `waiting_jobs`,
    /// `handoff`) and safe to cancel/supersede without stranding an exiting agent.
    cancellable: bool,
    disposition: Option<CancelDisposition>,
    finished: bool,
    aborted_by_cancel: bool,
}

struct InFlightSlot {
    generation: u64,
    cancel: CancelFn,
    state: Mutex<SlotState>,
    done: Condvar,
}

impl InFlightSlot {
    fn new(generation: u64, cancel: CancelFn) -> Self {
        Self {
            generation,
            cancel,
            state: Mutex::new(SlotState {
                cancellable: true,
                disposition: None,
                finished: false,
                aborted_by_cancel: false,
            }),
            done: Condvar::new(),
        }
    }

    /// Atomically transitions past the point of no return (right before `/exit`,
    /// `stop_session`, or reviving an already-ended agent). Returns `false` if
    /// another caller already cancelled or superseded this generation.
    fn try_enter_point_of_no_return(&self) -> bool {
        let mut st = self.state.lock().unwrap();
        if st.disposition.is_some() {
            return false;
        }
        st.cancellable = false;
        true
    }

    fn disposition(&self) -> Option<CancelDisposition> {
        self.state.lock().unwrap().disposition
    }

    fn mark_aborted_by_cancel(&self) {
        self.state.lock().unwrap().aborted_by_cancel = true;
    }

    /// Requests cancellation with `disp` and waits for the generation to unwind.
    /// Calls `cancel.cancel()` outside `self.state` to avoid any lock inversion
    /// with `Context::on_done` callbacks.
    fn cancel_and_wait(&self, disp: CancelDisposition, timeout: Duration) -> CancelResult {
        let should_cancel = {
            let mut st = self.state.lock().unwrap();
            if st.finished {
                return CancelResult::AlreadyFinished;
            }
            if !st.cancellable {
                return CancelResult::PointOfNoReturn(self.generation);
            }
            if st.disposition.is_none() {
                st.disposition = Some(disp);
                true
            } else {
                false
            }
        };
        if should_cancel {
            self.cancel.cancel();
        }
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap();
        while !st.finished {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return CancelResult::TimedOut(self.generation);
            }
            let (guard, _) = self.done.wait_timeout(st, left).unwrap();
            st = guard;
        }
        if st.aborted_by_cancel {
            CancelResult::Cancelled
        } else {
            CancelResult::AlreadyFinished
        }
    }
}

/// Host-local controller executing event-driven turn-boundary restarts (`OP_RESTART`).
pub struct RestartController {
    host: String,
    nc: Conn,
    share: CtxShare,
    in_flight: Mutex<HashMap<String, Arc<InFlightSlot>>>,
    stop_ctx: Context,
    stop_cancel: CancelFn,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
    log: Log,
}

struct CancelOnDrop(CancelFn);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct WakeAndCancelGuard<'a> {
    write_fd: RawFd,
    cancel: &'a CancelFn,
}

impl Drop for WakeAndCancelGuard<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
        let byte: u8 = 1;
        // SAFETY: `write_fd` is an open non-blocking pipe write end owned by
        // the enclosing frame (which outlives `std::thread::scope`); writing
        // here guarantees the scoped `poll(2)` thread wakes and joins cleanly
        // on both normal exit and panic unwind.
        let _ = unsafe { libc::write(self.write_fd, (&raw const byte).cast(), 1) };
    }
}

struct InFlightGuard {
    ctrl: Arc<RestartController>,
    agent: String,
    slot: Arc<InFlightSlot>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        // Cancel this generation's context on exit so no child context or
        // timeout task stays parked once the generation finishes.
        self.slot.cancel.cancel();
        // Remove from `in_flight` BEFORE waking waiters on `slot.done` so a
        // superseding `--now` caller sees an empty map slot immediately on wake.
        {
            let mut map = self.ctrl.in_flight.lock().unwrap();
            if map
                .get(&self.agent)
                .is_some_and(|s| s.generation == self.slot.generation)
            {
                map.remove(&self.agent);
            }
        }
        let mut st = self.slot.state.lock().unwrap();
        st.finished = true;
        self.slot.done.notify_all();
    }
}

impl RestartController {
    pub fn new(host: String, nc: Conn, share: CtxShare, log: Log) -> Arc<Self> {
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let ctrl = Arc::new(Self {
            host,
            nc,
            share,
            in_flight: Mutex::new(HashMap::new()),
            stop_ctx,
            stop_cancel,
            workers: Mutex::new(Vec::new()),
            log,
        });
        ctrl.reconcile_interrupted_on_start();
        ctrl
    }

    /// Marks any non-terminal `_restart_state` left behind by a previous bus
    /// process as `"interrupted"` so operators never see phantom in-flight phases.
    fn reconcile_interrupted_on_start(&self) {
        let qctx = self.share.quiet_ctx();
        let Ok(svc) = qctx.service() else { return };
        let Ok(agents) = svc.list() else { return };
        for a in agents {
            let phase = svc.restart_state(&a.name);
            if NON_TERMINAL_PHASES.contains(&phase.as_str()) {
                let _ = svc.set_restart_error(&a.name, "interrupted by previous bus exit");
                self.set_phase(svc, &a.name, "interrupted");
                (self.log)(&format!(
                    "restart {}: cleared orphaned non-terminal phase {phase:?} from previous bus run -> interrupted",
                    a.name
                ));
            }
        }
    }

    fn set_phase(&self, svc: &agent_service::AgentService, name: &str, phase: &str) {
        let _ = svc.set_restart_state(name, phase);
        let ev = ChangedEvent {
            host: self.host.clone(),
            what: CHANGED_RESTART.to_string(),
            id: format!("{name}:{phase}"),
            at: agent_bus::time_now(),
        };
        if publish_changed(&self.nc, &ev).is_ok() {
            let _ = self.nc.flush();
        }
    }

    /// Cancels all in-flight detached restart waits and joins worker threads
    /// cleanly when `serve_bus` shuts down.
    pub fn stop(&self) {
        self.stop_cancel.cancel();
        let handles: Vec<_> = {
            let mut w = self.workers.lock().unwrap();
            std::mem::take(&mut *w)
        };
        for h in handles {
            let _ = h.join();
        }
    }

    /// Cancels an in-flight pre-exit restart for `name` (`agent restart --cancel`).
    fn handle_cancel(
        &self,
        svc: &agent_service::AgentService,
        name: &str,
    ) -> anyhow::Result<RestartResponse> {
        let agent = svc.agent(name)?;
        let is_ended_now = svc
            .status_info(name)
            .is_ok_and(|i| i.status == AGENT_STATUS_ENDED);
        let before = svc.agent_staleness(&agent, is_ended_now);
        loop {
            let slot = self.in_flight.lock().unwrap().get(name).cloned();
            let Some(slot) = slot else {
                return Ok(skipped_response(
                    name.to_string(),
                    0,
                    "no restart in progress".to_string(),
                    String::new(),
                    before.practice_ver,
                    before.cli_version,
                ));
            };
            match slot.cancel_and_wait(CancelDisposition::UserCancelled, CANCEL_WAIT_TIMEOUT) {
                CancelResult::Cancelled => {
                    return Ok(RestartResponse {
                        name: name.to_string(),
                        generation: slot.generation,
                        phase: "cancelled".to_string(),
                        detached: false,
                        skipped: false,
                        skip_reason: String::new(),
                        handoff_path: String::new(),
                        old_practice_ver: before.practice_ver,
                        new_practice_ver: before.practice_ver,
                        old_cli_version: before.cli_version.clone(),
                        new_cli_version: before.cli_version,
                        error: String::new(),
                    });
                }
                CancelResult::AlreadyFinished => continue,
                CancelResult::PointOfNoReturn(active_gen) => {
                    anyhow::bail!(
                        "restart for {name} (gen {active_gen}) is already stopping/restarting and cannot be cancelled"
                    );
                }
                CancelResult::TimedOut(active_gen) => {
                    anyhow::bail!(
                        "timed out waiting for restart of {name} (gen {active_gen}) to cancel"
                    );
                }
            }
        }
    }

    /// Handles one `OP_RESTART` request on this host.
    pub fn handle(
        self: &Arc<Self>,
        rpc_ctx: &Context,
        mut req: RestartRequest,
    ) -> anyhow::Result<RestartResponse> {
        let name = req.agent.trim().to_string();
        let qctx = self.share.quiet_ctx();
        let svc = qctx.service()?;
        if req.cancel {
            return self.handle_cancel(svc, &name);
        }
        let agent = svc.agent(&name)?;
        if !resumable_backend(&agent.backend) {
            anyhow::bail!(
                "agent {name} uses backend {:?}, which is not resumable (stop and re-spawn instead)",
                agent.backend
            );
        }

        // Snapshot pre-restart staleness metrics.
        let is_ended_now = svc
            .status_info(&name)
            .is_ok_and(|i| i.status == AGENT_STATUS_ENDED);
        let before = svc.agent_staleness(&agent, is_ended_now);
        let old_practice_ver = before.practice_ver;
        let old_cli_version = before.cli_version.clone();

        // Never stop or schedule a restart for an agent whose resume working
        // directory no longer exists: `revive`/`resume` would fail and leave
        // the agent stranded. Clear any stale prior failure/interruption state
        // when no generation is currently in flight (L6).
        if let Some(reason) = restart_missing_cwd_reason(&qctx, &agent) {
            if !self.in_flight.lock().unwrap().contains_key(&name) {
                let _ = svc.set_restart_error(&name, "");
                self.set_phase(svc, &name, "skipped");
            }
            return Ok(skipped_response(
                name,
                0,
                reason,
                String::new(),
                old_practice_ver,
                old_cli_version,
            ));
        }

        // Validate explicit --handoff path up front before mutating state or arming watches.
        // With --with-handoff, the file does not need to exist yet (the agent will write it).
        let explicit_handoff = if req.handoff.trim().is_empty() {
            None
        } else {
            let raw = req.handoff.trim();
            if raw.contains('\n') || raw.contains('\r') {
                anyhow::bail!("--handoff path contains a line break");
            }
            let base = if agent.cwd.is_empty() {
                std::env::current_dir().unwrap_or_default()
            } else {
                PathBuf::from(&agent.cwd)
            };
            if req.with_handoff {
                let p = PathBuf::from(raw);
                let resolved = if p.is_absolute() { p } else { base.join(p) };
                Some(resolved.to_string_lossy().into_owned())
            } else {
                match handoff::regular_file(&base, raw) {
                    Ok(p) => Some(p.to_string_lossy().into_owned()),
                    Err(e) => anyhow::bail!("--handoff {raw}{e}"),
                }
            }
        };

        // Serialize per-agent restarts and allocate a monotonic generation.
        // `--now` cancels and supersedes any in-flight pre-exit wait through
        // its per-generation cancel context (M2).
        let (generation, slot, gen_ctx) = loop {
            let existing = {
                let mut map = self.in_flight.lock().unwrap();
                if let Some(active) = map.get(&name) {
                    Some(Arc::clone(active))
                } else {
                    let next = svc.bump_restart_gen(&name)?;
                    let (gen_ctx, gen_cancel) = Context::with_cancel(&self.stop_ctx);
                    let slot = Arc::new(InFlightSlot::new(next, gen_cancel));
                    map.insert(name.clone(), Arc::clone(&slot));
                    break (next, slot, gen_ctx);
                }
            };
            let active = existing.unwrap();
            if !req.now {
                anyhow::bail!(
                    "restart already in progress for {name} (gen {}); pass --now to supersede or --cancel to abort",
                    active.generation
                );
            }
            match active.cancel_and_wait(CancelDisposition::Superseded, CANCEL_WAIT_TIMEOUT) {
                CancelResult::Cancelled | CancelResult::AlreadyFinished => continue,
                CancelResult::PointOfNoReturn(active_gen) => {
                    anyhow::bail!(
                        "restart for {name} (gen {active_gen}) is already stopping/restarting and cannot be superseded"
                    );
                }
                CancelResult::TimedOut(active_gen) => {
                    anyhow::bail!(
                        "timed out waiting for superseded restart of {name} (gen {active_gen}) to cancel"
                    );
                }
            }
        };
        let guard = InFlightGuard {
            ctrl: Arc::clone(self),
            agent: name.clone(),
            slot: Arc::clone(&slot),
        };

        // Subscribe to status + lifecycle + changed (for CHANGED_JOBS) events
        // and flush BEFORE checking live status or returning for `detach: true`.
        // This guarantees a `--self` caller's `Stop -> idle` hook or a
        // finishing `agent run` job can NEVER slip past before the watch is armed.
        let keys = [
            SubscribeKey::Put(subject_status(&self.host, &name)),
            SubscribeKey::Put(subject_lifecycle(&self.host, &name)),
            SubscribeKey::Put(subject_changed(&self.host)),
        ];
        let sub = self.nc.subscribe_keys(&keys)?;
        self.nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)?;

        // Inspect live state once under the armed subscription so the controller
        // is the single authority deciding `detach_if_busy` (L2) and initial phase.
        let live_status = svc.status_info(&name).ok();
        let live_jobs = qctx
            .store()
            .ok()
            .map(|s| active_agent_jobs_with_hook(s, &self.nc, &self.host, &name))
            .unwrap_or_default();
        let needs_wait = !req.now
            && match live_status.as_ref().map(|s| &s.status) {
                Some(s) if *s == AGENT_STATUS_ENDED => false,
                Some(s) if *s == AGENT_STATUS_IDLE => !live_jobs.is_empty(),
                Some(_) => true,
                None => false,
            };
        let detach = req.detach || (req.detach_if_busy && needs_wait);
        req.detach = detach;

        // Clear any prior failed/interrupted error as this new generation takes over.
        let _ = svc.set_restart_error(&name, "");
        let initial_phase = if !req.now
            && live_status
                .as_ref()
                .is_some_and(|st| st.status == AGENT_STATUS_IDLE)
            && !live_jobs.is_empty()
        {
            "waiting_jobs"
        } else {
            "waiting_turn_end"
        };
        self.set_phase(svc, &name, initial_phase);

        let explicit_timeout = (req.timeout_ms > 0).then(|| Duration::from_millis(req.timeout_ms));

        if detach {
            let ctrl = Arc::clone(self);
            let req_cl = req.clone();
            let handoff_cl = explicit_handoff.clone();
            let old_cli_cl = old_cli_version.clone();
            let name_cl = name.clone();
            let slot_cl = Arc::clone(&slot);
            let handle = match std::thread::Builder::new()
                .name(format!("restart-{name}"))
                .spawn(move || {
                    let outcome = ctrl.drive_restart(
                        &gen_ctx,
                        None,
                        &slot_cl,
                        sub,
                        &req_cl,
                        generation,
                        handoff_cl,
                        old_practice_ver,
                        old_cli_cl,
                        explicit_timeout,
                    );
                    // Release the in-flight slot and wake any `--cancel`/`--now`
                    // waiter BEFORE notifying `requested_by`, so a slow remote
                    // notification RPC never stalls cancellation or supersede.
                    drop(guard);
                    match outcome {
                        Ok(resp) => {
                            let summary = if resp.skipped {
                                format!(
                                    "restart {name_cl} (gen {generation}): skipped ({})",
                                    resp.skip_reason
                                )
                            } else {
                                format!(
                                    "restart {name_cl} (gen {generation}): {} (practice v{} -> v{})",
                                    resp.phase, resp.old_practice_ver, resp.new_practice_ver
                                )
                            };
                            (ctrl.log)(&summary);
                            ctrl.notify_requester(
                                &req_cl.requested_by,
                                &name_cl,
                                &summary,
                                resp.skipped,
                            );
                        }
                        Err(e) => {
                            if is_canceled(&e) {
                                match slot_cl.disposition() {
                                    Some(CancelDisposition::Superseded) => {
                                        let summary = format!(
                                            "restart {name_cl} (gen {generation}) superseded by a newer --now request"
                                        );
                                        (ctrl.log)(&summary);
                                        ctrl.notify_requester(
                                            &req_cl.requested_by,
                                            &name_cl,
                                            &summary,
                                            false,
                                        );
                                    }
                                    Some(CancelDisposition::UserCancelled) => {
                                        let summary = format!(
                                            "restart {name_cl} (gen {generation}) cancelled"
                                        );
                                        (ctrl.log)(&summary);
                                        ctrl.notify_requester(
                                            &req_cl.requested_by,
                                            &name_cl,
                                            &summary,
                                            false,
                                        );
                                    }
                                    None => {
                                        (ctrl.log)(&format!(
                                            "restart {name_cl} (gen {generation}) interrupted by bus shutdown"
                                        ));
                                    }
                                }
                            } else {
                                let summary =
                                    format!("restart {name_cl} (gen {generation}) failed: {e:#}");
                                (ctrl.log)(&summary);
                                ctrl.notify_requester(
                                    &req_cl.requested_by,
                                    &name_cl,
                                    &summary,
                                    true,
                                );
                            }
                        }
                    }
                }) {
                Ok(h) => h,
                Err(e) => {
                    let reason = one_line(&format!("spawning restart worker: {e}"));
                    let _ = svc.set_restart_error(&name, &reason);
                    self.set_phase(svc, &name, "failed");
                    return Err(e.into());
                }
            };
            // Reap finished worker handles opportunistically so the vec stays bounded.
            let mut w = self.workers.lock().unwrap();
            let mut kept = Vec::with_capacity(w.len() + 1);
            for existing in w.drain(..) {
                if existing.is_finished() {
                    let _ = existing.join();
                } else {
                    kept.push(existing);
                }
            }
            kept.push(handle);
            *w = kept;

            return Ok(RestartResponse {
                name,
                generation,
                phase: initial_phase.to_string(),
                detached: true,
                skipped: false,
                skip_reason: String::new(),
                handoff_path: explicit_handoff.unwrap_or_default(),
                old_practice_ver,
                new_practice_ver: old_practice_ver,
                old_cli_version: old_cli_version.clone(),
                new_cli_version: old_cli_version,
                error: String::new(),
            });
        }

        // Synchronous path: cancelled by `rpc.stop()` / caller timeout (via
        // `rpc_ctx`), bus shutdown (`stop_ctx`), or `--cancel`/`--now` (`slot`).
        let _rpc_done = rpc_ctx.on_done({
            let cancel = slot.cancel.clone();
            move || cancel.cancel()
        });
        let _guard = guard;
        self.drive_restart(
            &gen_ctx,
            Some(rpc_ctx),
            &slot,
            sub,
            &req,
            generation,
            explicit_handoff,
            old_practice_ver,
            old_cli_version,
            explicit_timeout,
        )
        .with_context(|| format!("restart {name} (gen {generation}) failed"))
    }

    /// Notifies `requested_by` about detached restart outcomes (skipping self on
    /// success since a revived `--self` agent receives its re-brief directly).
    fn notify_requester(
        &self,
        requested_by: &str,
        target_name: &str,
        summary: &str,
        is_error: bool,
    ) {
        let trimmed = requested_by.trim();
        if trimmed.is_empty() {
            return;
        }
        let Ok(r) = parse_agent_ref(trimmed) else {
            return;
        };
        let target_self = r.name == target_name && (r.host.is_empty() || r.host == self.host);
        if target_self && !is_error {
            return;
        }
        let message = format!("[from rmuxai@{}] {summary}", self.host);
        if r.host.is_empty() || r.host == self.host {
            let qctx = self.share.quiet_ctx();
            if let Ok(svc) = qctx.service() {
                let _ = svc.send(
                    &Context::background(),
                    &r.name,
                    &message,
                    SendOptions {
                        from: format!("rmuxai@{}", self.host),
                        urgency: "soon".to_string(),
                        ..Default::default()
                    },
                );
            }
        } else {
            let rpc = RpcClient::new(self.nc.clone(), DEFAULT_RPC_TIMEOUT);
            let _ = rpc.send_message(
                &Context::background(),
                &AgentRef {
                    name: r.name.clone(),
                    host: r.host.clone(),
                },
                SendRequest {
                    agent: r.name,
                    message,
                    from: format!("rmuxai@{}", self.host),
                    urgency: "soon".to_string(),
                    ..Default::default()
                },
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn drive_restart(
        &self,
        parent_ctx: &Context,
        rpc_ctx: Option<&Context>,
        slot: &InFlightSlot,
        mut sub: Subscription,
        req: &RestartRequest,
        generation: u64,
        explicit_handoff: Option<String>,
        old_practice_ver: u64,
        old_cli_version: String,
        explicit_timeout: Option<Duration>,
    ) -> anyhow::Result<RestartResponse> {
        let qctx = self.share.quiet_ctx();
        let svc = qctx.service()?;
        let name = req.agent.trim();
        // Detached restarts without an explicit `--timeout` wait unbounded on
        // bus events (cancelled by `--cancel`, `--now`, bus shutdown, or agent
        // removal). Synchronous restarts stay bounded by `DEFAULT_RESTART_TIMEOUT`.
        let (bounded_ctx, _cancel);
        let turn_wait_ctx: &Context = if req.detach && explicit_timeout.is_none() {
            parent_ctx
        } else {
            let bound = explicit_timeout.unwrap_or(DEFAULT_RESTART_TIMEOUT);
            let pair = Context::with_timeout(parent_ctx, bound);
            bounded_ctx = pair.0;
            _cancel = CancelOnDrop(pair.1);
            &bounded_ctx
        };

        let res = self.drive_restart_inner(
            &qctx,
            parent_ctx,
            turn_wait_ctx,
            slot,
            &mut sub,
            req,
            generation,
            explicit_handoff,
            old_practice_ver,
            old_cli_version,
            explicit_timeout,
        );
        let _ = sub.unsubscribe();
        if let Err(ref e) = res {
            if is_canceled(e) {
                match slot.disposition() {
                    Some(CancelDisposition::Superseded) => {
                        // Mark terminal BEFORE releasing `InFlightGuard` (the
                        // superseding `--now` caller waits on `slot.done` before
                        // claiming the slot or mutating state, so this cannot
                        // overwrite the new generation and guarantees no phantom
                        // non-terminal phase remains if the new request bails).
                        slot.mark_aborted_by_cancel();
                        let _ = svc.set_restart_error(name, "");
                        self.set_phase(svc, name, "cancelled");
                    }
                    Some(CancelDisposition::UserCancelled) => {
                        slot.mark_aborted_by_cancel();
                        let _ = svc.set_restart_error(name, "");
                        self.set_phase(svc, name, "cancelled");
                    }
                    None => {
                        if rpc_ctx.is_some_and(|c| c.err() == Some(ContextError::DeadlineExceeded))
                        {
                            let _ = svc.set_restart_error(name, "caller RPC timed out");
                            self.set_phase(svc, name, "failed");
                        } else {
                            let _ = svc.set_restart_error(name, "interrupted by bus shutdown");
                            self.set_phase(svc, name, "interrupted");
                        }
                    }
                }
            } else {
                let reason = one_line(&format!("{e:#}"));
                let _ = svc.set_restart_error(name, &reason);
                self.set_phase(svc, name, "failed");
            }
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    fn drive_restart_inner(
        &self,
        qctx: &Ctx,
        parent_ctx: &Context,
        turn_wait_ctx: &Context,
        slot: &InFlightSlot,
        sub: &mut Subscription,
        req: &RestartRequest,
        generation: u64,
        explicit_handoff: Option<String>,
        old_practice_ver: u64,
        old_cli_version: String,
        explicit_timeout: Option<Duration>,
    ) -> anyhow::Result<RestartResponse> {
        let svc = qctx.service()?;
        let name = req.agent.trim();
        // Preserve full vouched `name@host` (M5) so remote requesters are never
        // rewritten as local agents.
        let caller = req.requested_by.trim();

        // 0. Run optional non-destructive practice apply BEFORE stopping the
        // agent (H1): if apply fails, the agent stays alive and untouched.
        if req.apply_practice {
            let agent_now = svc.agent(name)?;
            apply_active_practice_if_needed(qctx, &agent_now.backend)?;
        }

        // 1. Up-front waiting-prompt refusal for synchronous non-`--now` calls.
        let initial = svc.status_info(name)?;
        if initial.status == AGENT_STATUS_WAITING && !req.now && !req.detach {
            anyhow::bail!(
                "agent {name} is waiting on a permission prompt ({}); answer it first or pass --now",
                initial.detail
            );
        }

        // 2. Wait for turn end (re-verifying before optional handoff / `/exit`).
        let mut already_ended = false;
        let mut effective_handoff = explicit_handoff.clone();
        let mut handoff_done = !req.with_handoff;
        let mut stopped_by_controller = false;

        loop {
            let current = svc.status_info(name)?;
            if current.status == AGENT_STATUS_ENDED {
                already_ended = true;
                break;
            }

            if !req.now && current.status != AGENT_STATUS_IDLE {
                self.set_phase(svc, name, "waiting_turn_end");
                let guard_at = if current.updated_at.is_zero() {
                    agent_bus::time_now()
                } else {
                    BusTime::from_timestamp_offset(
                        current.updated_at.timestamp(),
                        current.updated_at.offset(),
                    )
                };
                if wait_for_turn_end(sub, turn_wait_ctx, name, &guard_at, &self.log)? {
                    already_ended = true;
                    break;
                }
                // Re-verify live status after waking: another caller's `send`
                // may have started a new turn in the gap (M3).
                continue;
            }

            if !req.now
                && let Ok(store) = qctx.store()
            {
                let jobs = active_agent_jobs_with_hook(store, &self.nc, &self.host, name);
                if !jobs.is_empty() {
                    let job_pairs: Vec<(i64, String)> =
                        jobs.iter().map(|j| (j.id, j.script.clone())).collect();
                    let desc = format_jobs_summary(&job_pairs);
                    self.set_phase(svc, name, "waiting_jobs");
                    (self.log)(&format!(
                        "restart {name} (gen {generation}): waiting on background work ({desc})"
                    ));
                    // Hold an OS ExitWatch (pidfd / kqueue) on each blocking job's
                    // process so a SIGKILLed runner wakes immediately (M3).
                    let (watches, primary_exited) = open_job_exit_watches(&jobs);
                    let after_jobs = active_agent_jobs_with_hook(store, &self.nc, &self.host, name);
                    if after_jobs.is_empty() {
                        continue;
                    }
                    if primary_exited
                        && (after_jobs.len() != jobs.len()
                            || after_jobs
                                .iter()
                                .zip(jobs.iter())
                                .any(|(a, b)| a.id != b.id))
                    {
                        continue;
                    }
                    let guard_at = if current.updated_at.is_zero() {
                        agent_bus::time_now()
                    } else {
                        BusTime::from_timestamp_offset(
                            current.updated_at.timestamp(),
                            current.updated_at.offset(),
                        )
                    };
                    if wait_for_background_clear(
                        sub,
                        turn_wait_ctx,
                        name,
                        &guard_at,
                        &watches,
                        &self.log,
                    )? {
                        already_ended = true;
                        break;
                    }
                    // Re-verify live status and remaining background jobs on wake.
                    continue;
                }
            }

            // Re-check resume working directory right before triggering a
            // handoff turn or sending `/exit`: if the agent's worktree was
            // deleted while we waited for its turn to end, skip cleanly rather
            // than stopping an agent we cannot bring back.
            let agent_now = svc.agent(name)?;
            if let Some(reason) = restart_missing_cwd_reason(qctx, &agent_now) {
                let _ = svc.set_restart_error(name, "");
                self.set_phase(svc, name, "skipped");
                return Ok(skipped_response(
                    name.to_string(),
                    generation,
                    reason,
                    effective_handoff.unwrap_or_default(),
                    old_practice_ver,
                    old_cli_version,
                ));
            }

            // 2b. Optional unattended handoff turn once idle (or `--now`).
            // Always bounded even when the prior detached turn-end wait was unbounded.
            if !handoff_done {
                if let Some(err) = parent_ctx.err() {
                    return Err(err.into());
                }
                self.set_phase(svc, name, "handoff");
                let handoff_bound = explicit_timeout.unwrap_or(DEFAULT_RESTART_TIMEOUT);
                let (handoff_ctx, handoff_cancel) =
                    Context::with_timeout(parent_ctx, handoff_bound);
                let _handoff_cancel = CancelOnDrop(handoff_cancel);
                let handoff_path =
                    resolve_handoff_target(qctx, name, explicit_handoff.as_deref().unwrap_or(""))?;
                let handoff_str = handoff_path.to_string_lossy().into_owned();
                let prompt = handoff_prompt(Some(&handoff_str));
                let msg = format_sender_tag(qctx, caller, &prompt);
                let sent_at = agent_bus::time_now();
                svc.send(
                    &handoff_ctx,
                    name,
                    &msg,
                    SendOptions {
                        from: if caller.is_empty() {
                            format!("rmuxai@{}", self.host)
                        } else {
                            caller.to_string()
                        },
                        urgency: "soon".to_string(),
                        ..Default::default()
                    },
                )?;
                let ended = wait_for_sent_turn_end(
                    sub,
                    &handoff_ctx,
                    name,
                    &sent_at,
                    "handoff",
                    &self.log,
                )?;
                if handoff_path.is_file() {
                    if qctx
                        .store()?
                        .set_state(&StateEntry {
                            agent_name: name.to_string(),
                            key: handoff::STATE_KEY_HANDOFF.to_string(),
                            value: handoff_str.clone(),
                            updated_at: Time::now(),
                        })
                        .is_ok()
                    {
                        qctx.publish_changed(agent_bus::CHANGED_STATE, name);
                    }
                    effective_handoff = Some(handoff_str);
                }
                handoff_done = true;
                if ended {
                    already_ended = true;
                    break;
                }
                // Re-verify idle before `/exit` (M3).
                continue;
            }

            // Never append `/exit` onto a person's unsent draft or type it into
            // a covered/unreadable input box or dialog (t479). Check BEFORE
            // crossing the point of no return so a refused restart leaves the
            // agent running and the draft intact.
            let input_block = svc.input_blocked_strict(name);
            if !req.now
                && let Some(block) = &input_block
            {
                let hint = match block {
                    InputBlock::HasText(_) => {
                        "clear or submit the draft first, or pass --now to force stop without sending /exit"
                    }
                    InputBlock::Unreadable(_) => {
                        "clear any dialog or check `agent logs --screen`, or pass --now to force stop without sending /exit"
                    }
                };
                anyhow::bail!("cannot restart {name}: {}; {hint}", block.describe());
            }

            // Point of no return: commit to stopping before issuing `/exit` or
            // `stop_session` so a concurrent `--cancel` / `--now` never races
            // with shutdown/relaunch (M2).
            if !slot.try_enter_point_of_no_return() {
                return Err(ContextError::Canceled.into());
            }

            // 3. Re-verified idle (or `--now`): perform graceful stop.
            self.set_phase(svc, name, "stopping");
            let watches = open_pid_watches(&svc.pane_cli_pids(name));

            if req.now && (current.status != AGENT_STATUS_IDLE || input_block.is_some()) {
                svc.stop_session(name)?;
                mark_session_stopped_if_gone(qctx, &self.nc, &self.host, name);
            } else {
                match svc.send_exit_command(name) {
                    Ok(_) => {
                        // Once `/exit` has been sent, wait on an independent context
                        // off `Context::background()` (bounded by `EXIT_WAIT_TIMEOUT`,
                        // matching step 4's H1 never-strand contract) so a concurrent
                        // bus stop or turn-wait deadline never strands an agent we
                        // already asked to exit.
                        let exit_bound = explicit_timeout.map_or(EXIT_WAIT_TIMEOUT, |t| {
                            EXIT_WAIT_TIMEOUT.min(t.max(Duration::from_secs(1)))
                        });
                        let (exit_ctx, exit_cancel) =
                            Context::with_timeout(&Context::background(), exit_bound);
                        let _exit_cancel = CancelOnDrop(exit_cancel);
                        match wait_for_ended(sub, &exit_ctx, name) {
                            Ok(()) => {}
                            Err(e) => {
                                // Check live status in case `ended` raced the timeout.
                                let ended_now = svc
                                    .status_info(name)
                                    .is_ok_and(|i| i.status == AGENT_STATUS_ENDED);
                                if !ended_now {
                                    if req.now {
                                        (self.log)(&format!(
                                            "restart {name} (gen {generation}): graceful exit timed out ({e:#}); stopping session (--now)"
                                        ));
                                        svc.stop_session(name)?;
                                        mark_session_stopped_if_gone(
                                            qctx, &self.nc, &self.host, name,
                                        );
                                    } else {
                                        return Err(e.context(format!(
                                            "agent {name} did not exit cleanly after /exit within {}s (pass --now to force stop)",
                                            exit_bound.as_secs()
                                        )));
                                    }
                                }
                            }
                        }
                    }
                    Err(e) if req.now && e.downcast_ref::<ExitBlockedError>().is_some() => {
                        // A draft, covered box, or dialog appeared between the pre-check
                        // and `send_exit_command` after entering `stopping`: honor `--now`
                        // by falling through cleanly to `stop_session` without typing `/exit`.
                        (self.log)(&format!(
                            "restart {name} (gen {generation}): /exit blocked ({e:#}); stopping session (--now)"
                        ));
                        svc.stop_session(name)?;
                        mark_session_stopped_if_gone(qctx, &self.nc, &self.host, name);
                    }
                    Err(e) => return Err(e),
                }
            }
            if !watches.is_empty()
                && let Ok(remaining_pids) = wait_exits(watches, PID_REAP_TIMEOUT)
                && !remaining_pids.is_empty()
            {
                let pids: Vec<i32> = remaining_pids.iter().map(ExitWatch::pid).collect();
                (self.log)(&format!(
                    "restart {name} (gen {generation}): CLI pid(s) {pids:?} still exiting after {}s reap bound",
                    PID_REAP_TIMEOUT.as_secs()
                ));
            }
            stopped_by_controller = true;
            break;
        }

        // If the agent was already ended and its working directory disappeared
        // before relaunch, skip cleanly rather than failing with a raw resume error.
        if !stopped_by_controller {
            let agent_now = svc.agent(name)?;
            if let Some(reason) = restart_missing_cwd_reason(qctx, &agent_now) {
                let _ = svc.set_restart_error(name, "");
                self.set_phase(svc, name, "skipped");
                return Ok(skipped_response(
                    name.to_string(),
                    generation,
                    reason,
                    effective_handoff.unwrap_or_default(),
                    old_practice_ver,
                    old_cli_version,
                ));
            }
            // Already-ended path skips step 3, so mark the point of no return
            // right before relaunch.
            if !slot.try_enter_point_of_no_return() {
                return Err(ContextError::Canceled.into());
            }
        }

        // 4. Relaunch unconditionally once stopped (H1): use an independent
        // spawn-bounded context so a turn-wait deadline or concurrent bus stop
        // never strands an agent we just asked to exit.
        self.set_phase(svc, name, "restarting");
        let (relaunch_ctx, relaunch_cancel) =
            Context::with_timeout(&Context::background(), SPAWN_TIMEOUT);
        let _relaunch_cancel = CancelOnDrop(relaunch_cancel);
        let revive_resp = if stopped_by_controller || !already_ended {
            resume_and_rebrief_after_stop(
                qctx,
                &relaunch_ctx,
                name,
                effective_handoff.as_deref(),
                req.no_brief,
                caller,
            )?
        } else {
            revive_agent_local(
                qctx,
                &relaunch_ctx,
                name,
                effective_handoff.as_deref(),
                req.no_brief,
                false,
                false,
                caller,
                false,
            )?
        };

        let after_agent = svc.agent(name)?;
        let after = svc.agent_staleness(&after_agent, false);
        let _ = svc.set_restart_error(name, "");
        self.set_phase(svc, name, "restarted");

        Ok(RestartResponse {
            name: name.to_string(),
            generation,
            phase: "restarted".to_string(),
            detached: false,
            skipped: false,
            skip_reason: String::new(),
            handoff_path: revive_resp.handoff_path,
            old_practice_ver,
            new_practice_ver: after.practice_ver,
            old_cli_version,
            new_cli_version: after.cli_version,
            error: String::new(),
        })
    }
}

fn skipped_response(
    name: String,
    generation: u64,
    skip_reason: String,
    handoff_path: String,
    old_practice_ver: u64,
    old_cli_version: String,
) -> RestartResponse {
    RestartResponse {
        name,
        generation,
        phase: "skipped".to_string(),
        detached: false,
        skipped: true,
        skip_reason,
        handoff_path,
        old_practice_ver,
        new_practice_ver: old_practice_ver,
        old_cli_version: old_cli_version.clone(),
        new_cli_version: old_cli_version,
        error: String::new(),
    }
}

/// Checks that the working directory `resume_session` will relaunch `agent` in
/// still exists on disk BEFORE sending `/exit`, so `agent restart` never
/// strands an agent whose worktree or folder was deleted.
///
/// Matches `resume_session` + `check_resumable`: prefers the transcript
/// session's recorded `cwd` when resolvable and non-empty, falling back to
/// `agent.cwd`. Returns `Some(reason)` when the directory is missing or not a
/// directory; `None` when it exists.
pub(crate) fn restart_missing_cwd_reason(ctx: &Ctx, agent: &Agent) -> Option<String> {
    let session_cwd = super::transcript::resolve_transcript(ctx, &agent.name)
        .ok()
        .map(|t| t.session.cwd)
        .filter(|s| !s.is_empty());
    let cwd = session_cwd.as_deref().unwrap_or(agent.cwd.as_str()).trim();
    if cwd.is_empty() {
        return Some(format!(
            "agent {} has no recorded working directory to resume in",
            agent.name
        ));
    }
    if !std::fs::metadata(cwd).is_ok_and(|m| m.is_dir()) {
        return Some(format!(
            "working directory {cwd} is no longer a directory (cannot resume; leaving agent untouched)"
        ));
    }
    None
}

/// One live `agent run` job blocking a restart, along with its OS process IDs
/// for `ExitWatch` wakeups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActiveJob {
    pub id: i64,
    pub script: String,
    /// Primary liveness PID checked by `agent_fleet::run::is_running`
    /// (`job.pid` once spawned, else `job.runner_pid`).
    pub primary_pid: Option<i32>,
    /// Runner PID when distinct from `primary_pid`, so SIGKILLing the runner
    /// also wakes the wait immediately.
    pub runner_pid: Option<i32>,
}

/// Formats one or more running `agent run` jobs compactly for logs and CLI output.
pub(crate) fn format_jobs_summary(jobs: &[(i64, String)]) -> String {
    let fmt_one = |(id, script): &(i64, String)| -> String {
        let label = Path::new(script)
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(script.as_str());
        if label.is_empty() {
            format!("job #{id}")
        } else {
            format!("job #{id} ({label})")
        }
    };
    match jobs {
        [] => String::new(),
        [one] => fmt_one(one),
        [a, b] => format!("2 jobs ({}, {})", fmt_one(a), fmt_one(b)),
        many => format!("{} jobs ({}, …)", many.len(), fmt_one(&many[0])),
    }
}

/// Returns live `agent run` jobs started by `name` (settled so dead runners do
/// not block restarts). Used by CLI dry-run / candidate inspection.
pub(crate) fn active_agent_jobs(store: &Store, name: &str) -> Vec<(i64, String)> {
    let Ok(jobs) = fleet_run::list(store, false) else {
        return Vec::new();
    };
    jobs.into_iter()
        .filter(|j| j.running() && j.by == name)
        .map(|j| (j.id, j.script))
        .collect()
}

/// Returns live `agent run` jobs started by `name`, settling any dead runners
/// through `list_with_hook` so `CHANGED_JOBS` is published on the bus for every
/// job found gone (M3).
fn active_agent_jobs_with_hook(store: &Store, nc: &Conn, host: &str, name: &str) -> Vec<ActiveJob> {
    let on_gone = |job_id: i64| {
        let ev = ChangedEvent {
            host: host.to_string(),
            what: CHANGED_JOBS.to_string(),
            id: job_id.to_string(),
            at: agent_bus::time_now(),
        };
        if publish_changed(nc, &ev).is_ok() {
            let _ = nc.flush();
        }
    };
    let Ok(jobs) = fleet_run::list_with_hook(store, false, Some(&on_gone)) else {
        return Vec::new();
    };
    jobs.into_iter()
        .filter(|j| j.running() && j.by == name)
        .map(|j| {
            let primary_pid = if j.pid > 0 {
                i32::try_from(j.pid).ok()
            } else if j.runner_pid > 0 {
                i32::try_from(j.runner_pid).ok()
            } else {
                None
            };
            let runner_pid = if j.runner_pid > 0 && Some(j.runner_pid) != primary_pid.map(i64::from)
            {
                i32::try_from(j.runner_pid).ok()
            } else {
                None
            };
            ActiveJob {
                id: j.id,
                script: j.script,
                primary_pid,
                runner_pid,
            }
        })
        .collect()
}

/// Opens non-exited OS `ExitWatch` handles (`pidfd` / `kqueue`) for each
/// blocking job's process. Returns `(live_watches, any_primary_already_exited)`.
fn open_job_exit_watches(jobs: &[ActiveJob]) -> (Vec<ExitWatch>, bool) {
    let mut watches = Vec::new();
    let mut seen = HashSet::new();
    let mut primary_exited = false;
    let now = Instant::now();
    for job in jobs {
        if let Some(pid) = job.primary_pid
            && seen.insert(pid)
        {
            match ExitWatch::open(pid) {
                Ok(Some(w)) => {
                    if w.wait_until(now).unwrap_or(false) {
                        primary_exited = true;
                    } else {
                        watches.push(w);
                    }
                }
                Ok(None) => primary_exited = true,
                Err(_) => {}
            }
        }
        if let Some(rpid) = job.runner_pid
            && seen.insert(rpid)
            && let Ok(Some(w)) = ExitWatch::open(rpid)
            && !w.wait_until(now).unwrap_or(false)
        {
            watches.push(w);
        }
    }
    (watches, primary_exited)
}

/// Returns the running background task count shown in an `agy` agent's visible
/// footer, or `0` for other backends / unreadable screens. Informational only
/// for CLI output (never blocks the controller, since agy emits no hook when a
/// background task ends without a new turn).
pub(crate) fn agy_screen_running_tasks(svc: &agent_service::AgentService, name: &str) -> usize {
    let Ok(agent) = svc.agent(name) else {
        return 0;
    };
    if agent.backend != "agy" {
        return 0;
    }
    let Ok(ops) = svc.ops_for(&agent) else {
        return 0;
    };
    let Ok(screen) = ops.capture(&agent.session_name, 0) else {
        return 0;
    };
    agy_footer_running_tasks(&screen).unwrap_or(0)
}

fn make_wake_pipe() -> std::io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-element array for pipe(2).
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: both descriptors were just created by pipe(2).
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [read_fd.as_raw_fd(), write_fd.as_raw_fd()] {
        // SAFETY: setting FD_CLOEXEC and O_NONBLOCK on freshly created pipe fds.
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFD);
            if flags >= 0 {
                let _ = libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC);
            }
            let fl = libc::fcntl(fd, libc::F_GETFL);
            if fl >= 0 {
                let _ = libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
            }
        }
    }
    Ok((read_fd, write_fd))
}

/// Waits on `sub` until `name` reports `idle` (returns `Ok(false)`) or `ended`
/// (returns `Ok(true)`). Permission prompts (`waiting`) keep waiting rather
/// than silently cancelling the scheduled restart (M1); stale `idle` events
/// stamped at or before `guard_at` are ignored unless `processing` was seen (M3).
fn wait_for_turn_end(
    sub: &mut Subscription,
    ctx: &Context,
    name: &str,
    guard_at: &BusTime,
    log: &Log,
) -> anyhow::Result<bool> {
    let mut seen_processing = false;
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .with_context(|| format!("waiting for {name}'s turn to end"))?;
        if msg.subject.ends_with("/status") {
            if let Ok(ev) = decode_status_event(&msg) {
                match ev.status.as_str() {
                    "processing" => seen_processing = true,
                    "idle" => {
                        if seen_processing
                            || ev.at.is_zero()
                            || ev.at.timestamp() > guard_at.timestamp()
                        {
                            return Ok(false);
                        }
                    }
                    "ended" => return Ok(true),
                    "waiting" => {
                        log(&format!(
                            "restart {name}: paused on permission prompt ({}); continuing to wait for turn end",
                            ev.detail
                        ));
                    }
                    _ => {}
                }
            }
        } else if msg.subject.ends_with("/lifecycle")
            && let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up while waiting to restart");
        }
    }
}

/// Waits event-driven on `sub` AND any `ExitWatch` descriptors for blocking
/// job processes until either a watched PID exits, `CHANGED_JOBS` /
/// `CHANGED_STORE` fires, `name`'s status changes (new turn or exit), or `name`
/// is removed. Returns `Ok(true)` if `name` ended, `Ok(false)` to re-verify
/// live state.
fn wait_for_background_clear(
    sub: &mut Subscription,
    ctx: &Context,
    name: &str,
    guard_at: &BusTime,
    watches: &[ExitWatch],
    log: &Log,
) -> anyhow::Result<bool> {
    if watches.is_empty() {
        return wait_for_background_events(sub, ctx, name, guard_at, log);
    }
    let Ok((read_fd, write_fd)) = make_wake_pipe() else {
        return wait_for_background_events(sub, ctx, name, guard_at, log);
    };
    let (wait_ctx, wait_cancel) = Context::with_cancel(ctx);
    let pid_exited = AtomicBool::new(false);
    let read_raw = read_fd.as_raw_fd();
    let watch_fds: Vec<RawFd> = watches.iter().map(ExitWatch::raw_fd).collect();

    std::thread::scope(|scope| {
        let pid_exited_ref = &pid_exited;
        let wait_cancel_ref = &wait_cancel;
        scope.spawn(move || {
            let mut pfds = Vec::with_capacity(1 + watch_fds.len());
            pfds.push(libc::pollfd {
                fd: read_raw,
                events: libc::POLLIN,
                revents: 0,
            });
            for &fd in &watch_fds {
                pfds.push(libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                });
            }
            loop {
                for p in &mut pfds {
                    p.revents = 0;
                }
                // SAFETY: `pfds` holds open descriptors that outlive this
                // scoped thread (`read_fd` and `watches`).
                let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, -1) };
                if rc < 0 {
                    if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    break;
                }
                if pfds[0].revents != 0 {
                    break;
                }
                if pfds[1..].iter().any(|p| p.revents != 0) {
                    pid_exited_ref.store(true, Ordering::Release);
                    wait_cancel_ref.cancel();
                    break;
                }
            }
        });

        let _wake_guard = WakeAndCancelGuard {
            write_fd: write_fd.as_raw_fd(),
            cancel: &wait_cancel,
        };
        match wait_for_background_events(sub, &wait_ctx, name, guard_at, log) {
            Ok(ended) => Ok(ended),
            Err(_) if pid_exited.load(Ordering::Acquire) && !ctx.is_done() => Ok(false),
            Err(e) => Err(e),
        }
    })
}

fn wait_for_background_events(
    sub: &mut Subscription,
    ctx: &Context,
    name: &str,
    guard_at: &BusTime,
    log: &Log,
) -> anyhow::Result<bool> {
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .with_context(|| format!("waiting for {name}'s background work to finish"))?;
        if msg.subject.ends_with("/changed") {
            if let Ok(ev) = decode_changed_event(&msg)
                && (ev.what == CHANGED_JOBS || ev.what == CHANGED_STORE)
            {
                return Ok(false);
            }
        } else if msg.subject.ends_with("/status") {
            if let Ok(ev) = decode_status_event(&msg) {
                match ev.status.as_str() {
                    "ended" => return Ok(true),
                    "processing" | "waiting" => {
                        if ev.status == "waiting" {
                            log(&format!(
                                "restart {name}: paused on prompt ({}); continuing to wait",
                                ev.detail
                            ));
                        }
                        return Ok(false);
                    }
                    "idle" if ev.at.is_zero() || ev.at.timestamp() > guard_at.timestamp() => {
                        return Ok(false);
                    }
                    _ => {}
                }
            }
        } else if msg.subject.ends_with("/lifecycle")
            && let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up while waiting to restart");
        }
    }
}

/// Shared event-driven turn-completion waiter for `restart --with-handoff`
/// and `agent compact --wait` (M8).
/// Ignores stale `idle` events stamped before `sent_at` unless `processing` has
/// been seen, continues waiting through mid-turn permission prompts (`waiting`),
/// and bails cleanly if the agent is removed.
pub(crate) fn wait_for_sent_turn_end(
    sub: &mut Subscription,
    ctx: &Context,
    name: &str,
    sent_at: &BusTime,
    action_label: &str,
    log: &Log,
) -> anyhow::Result<bool> {
    let mut seen_processing = false;
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .with_context(|| format!("waiting for {name}'s {action_label} turn to end"))?;
        if msg.subject.ends_with("/status") {
            if let Ok(ev) = decode_status_event(&msg) {
                match ev.status.as_str() {
                    "processing" => seen_processing = true,
                    "idle" => {
                        if seen_processing
                            || ev.at.is_zero()
                            || ev.at.timestamp() >= sent_at.timestamp()
                        {
                            return Ok(false);
                        }
                    }
                    "ended" => return Ok(true),
                    "waiting" => {
                        log(&format!(
                            "{action_label} {name}: paused on prompt ({}); continuing to wait for turn end",
                            ev.detail
                        ));
                    }
                    _ => {}
                }
            }
        } else if msg.subject.ends_with("/lifecycle")
            && let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up during {action_label}");
        }
    }
}

/// Waits on `sub` until `name` reports `ended`.
fn wait_for_ended(sub: &mut Subscription, ctx: &Context, name: &str) -> anyhow::Result<()> {
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .with_context(|| format!("waiting for {name} to exit"))?;
        if msg.subject.ends_with("/status") {
            if let Ok(ev) = decode_status_event(&msg)
                && ev.status == "ended"
            {
                return Ok(());
            }
        } else if msg.subject.ends_with("/lifecycle")
            && let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up during restart");
        }
    }
}

fn open_pid_watches(pids: &[i32]) -> Vec<ExitWatch> {
    pids.iter()
        .filter_map(|&pid| ExitWatch::open(pid).ok().flatten())
        .collect()
}

fn mark_session_stopped_if_gone(ctx: &Ctx, nc: &Conn, host: &str, name: &str) {
    let Ok(svc) = ctx.service() else { return };
    let Ok(agent) = svc.agent(name) else { return };
    if svc
        .ops_for(&agent)
        .ok()
        .and_then(|t| t.session_exists(&agent.session_name).ok())
        .unwrap_or(false)
    {
        return;
    }
    if let Ok(info) = svc.status_info(name)
        && info.status == AGENT_STATUS_ENDED
    {
        return;
    }
    let _ = ctx.store().and_then(|s| {
        s.set_state(&StateEntry {
            agent_name: name.to_string(),
            key: agent_service::STATE_KEY_STATUS.to_string(),
            value: AGENT_STATUS_ENDED.to_string(),
            updated_at: Time::now(),
        })
    });
    let _ = publish_status(
        nc,
        &StatusEvent {
            host: host.to_string(),
            agent: name.to_string(),
            status: AGENT_STATUS_ENDED.to_string(),
            end_reason: "gone".to_string(),
            event: "restart_stop".to_string(),
            at: agent_bus::time_now(),
            ..Default::default()
        },
    );
    let _ = nc.flush();
}

fn non_empty_env_path(val: Option<std::ffi::OsString>) -> Option<PathBuf> {
    val.filter(|s| !s.is_empty()).map(PathBuf::from)
}

fn apply_active_practice_at(
    data_dir: &Path,
    host: &str,
    agent_binary: &str,
    backend: &str,
    home: &Path,
    claude_dir: Option<&Path>,
) -> anyhow::Result<Option<u64>> {
    let Some(active) = load_active(data_dir)? else {
        return Ok(None);
    };
    if !matches!(backend, "claude" | "agy") {
        return Ok(None);
    }
    if is_harness_applied_at(backend, &active, home, claude_dir) {
        return Ok(None);
    }
    let agent_skill_markdown =
        (!agent_binary.is_empty()).then(|| agent_fleet::skill::skill_markdown(agent_binary));
    let outcome = apply(
        &active,
        data_dir,
        &ApplyOptions {
            host: host.to_string(),
            home: home.to_path_buf(),
            claude_config_dir: claude_dir.map(Path::to_path_buf),
            agent_skill_markdown,
            force: false,
            dry_run: false,
        },
    )?;
    Ok(Some(outcome.practice_ver))
}

fn apply_active_practice_if_needed(ctx: &Ctx, backend: &str) -> anyhow::Result<()> {
    let data_dir = PathBuf::from(ctx.data_dir());
    let home = non_empty_env_path(std::env::var_os("HOME"))
        .ok_or_else(|| anyhow::anyhow!("$HOME is not set"))?;
    let claude_dir = non_empty_env_path(std::env::var_os("CLAUDE_CONFIG_DIR"));
    if let Some(ver) = apply_active_practice_at(
        &data_dir,
        &ctx.cfg().host,
        &ctx.cfg().agent_binary,
        backend,
        &home,
        claude_dir.as_deref(),
    )? {
        ctx.publish_changed(agent_bus::CHANGED_PRACTICE, &format!("v{ver}"));
    }
    Ok(())
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn seed_min_practice(store_root: &Path, data_dir: &Path) {
        std::fs::create_dir_all(store_root.join("rules")).unwrap();
        std::fs::write(
            store_root.join("practice.toml"),
            "schema_version = 1\nstore_id = \"test-fleet\"\n\n[harnesses.agy]\nplugin_name = \"rmuxai-practice\"\n",
        )
        .unwrap();
        std::fs::write(
            store_root.join("rules/10-core.md"),
            "---\nid: 10-core\ntitle: Core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\nsummary: Core rules.\n---\n\n# Core\nFollow conventions.\n",
        )
        .unwrap();
        agent_practice::snapshot::publish(store_root, data_dir, false).unwrap();
    }

    #[test]
    fn non_empty_env_path_filters_empty_values() {
        assert_eq!(non_empty_env_path(None), None);
        assert_eq!(non_empty_env_path(Some(std::ffi::OsString::new())), None);
        assert_eq!(
            non_empty_env_path(Some(std::ffi::OsString::from("/var/empty/cfg-dir"))),
            Some(PathBuf::from("/var/empty/cfg-dir"))
        );
    }

    #[test]
    fn apply_active_practice_writes_frontmatter_skill_and_skips_when_already_applied() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store_root = tmp.path().join("store");
        let data_dir = tmp.path().join("data");
        let home = tmp.path().join("home");
        std::fs::create_dir_all(home.join(".claude")).unwrap();
        std::fs::create_dir_all(home.join(".gemini/config")).unwrap();
        seed_min_practice(&store_root, &data_dir);

        let bin = "/opt/test/agent";
        let expected_skill = agent_fleet::skill::skill_markdown(bin);
        assert!(
            expected_skill.starts_with("---\nname: agent\n"),
            "expected YAML frontmatter in agent skill"
        );

        // First call applies all detected harnesses (`claude` and `agy`) and writes
        // `agent/SKILL.md` with YAML frontmatter.
        let first = apply_active_practice_at(&data_dir, "hub", bin, "agy", &home, None).unwrap();
        assert_eq!(first, Some(1));
        let agy_skill =
            std::fs::read_to_string(home.join(".gemini/config/skills/agent/SKILL.md")).unwrap();
        assert_eq!(agy_skill, expected_skill);
        let claude_skill =
            std::fs::read_to_string(home.join(".claude/skills/agent/SKILL.md")).unwrap();
        assert_eq!(claude_skill, expected_skill);

        // Subsequent calls for either harness see disk already applied and skip re-applying.
        let second_agy =
            apply_active_practice_at(&data_dir, "hub", "/other/bin", "agy", &home, None).unwrap();
        assert_eq!(second_agy, None);
        let second_claude =
            apply_active_practice_at(&data_dir, "hub", "/other/bin", "claude", &home, None)
                .unwrap();
        assert_eq!(second_claude, None);
        let agy_skill_after =
            std::fs::read_to_string(home.join(".gemini/config/skills/agent/SKILL.md")).unwrap();
        assert_eq!(agy_skill_after, expected_skill);
    }

    #[test]
    fn wake_and_cancel_guard_unwinds_cleanly_on_panic_without_hanging() {
        let (read_fd, write_fd) = make_wake_pipe().unwrap();
        let read_raw = read_fd.as_raw_fd();
        let (wait_ctx, wait_cancel) = Context::with_cancel(&Context::background());

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    let mut pfd = libc::pollfd {
                        fd: read_raw,
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    loop {
                        // SAFETY: `read_fd` outlives `std::thread::scope`.
                        let rc = unsafe { libc::poll(&raw mut pfd, 1, -1) };
                        if rc < 0
                            && std::io::Error::last_os_error().kind()
                                == std::io::ErrorKind::Interrupted
                        {
                            continue;
                        }
                        break;
                    }
                });
                let _guard = WakeAndCancelGuard {
                    write_fd: write_fd.as_raw_fd(),
                    cancel: &wait_cancel,
                };
                panic!("simulated panic in background waiter");
            });
        }));
        assert!(panicked.is_err(), "expected inner panic to propagate");
        assert!(
            wait_ctx.is_done(),
            "WakeAndCancelGuard must cancel wait_ctx on unwind"
        );
    }
}
