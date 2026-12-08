//! Event-driven turn-boundary `RestartController` hosted inside `agent bus run`
//! (`OP_RESTART`).
//!
//! State-model guarantees (zero timers, zero polling, zero sleeps):
//! - **Single authority & single controller:** one `RestartController` per host
//!   inside `serve_bus`, serialized per agent via `in_flight` mutex and tracked
//!   with monotonic `_restart_gen` + `_restart_state` in SQLite.
//! - **Zero-race `--self` / detached handoff:** subscribes to
//!   `subject_status(host, agent)` and `subject_lifecycle(host, agent)` AND
//!   flushes on the bus BEFORE inspecting current status or returning from
//!   `detach: true`. A `--self` caller can finish its turn immediately after
//!   `agent restart --self` returns, and its `Stop -> idle` event wakes the
//!   already-armed controller thread with zero race.
//! - **OS-event PID drain:** before sending `/exit`, opens `ExitWatch`
//!   (`pidfd_open` / `kqueue`) on the pane's live descendant PIDs so relaunch
//!   waits for the exiting CLI process to reap cleanly without sleeping or
//!   accidentally taking over a dying CLI.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_base::types::resumable_backend;
use agent_base::util::{ExitWatch, wait_exits};
use agent_bus::{
    AGENT_CHANGE_REMOVED, CancelFn, Conn, Context, RestartRequest, RestartResponse, SubscribeKey,
    Subscription, decode_agent_change, decode_status_event, is_canceled, subject_lifecycle,
    subject_status,
};
use agent_fleet::handoff;
use agent_practice::materialize::{ApplyOptions, execute_apply, is_harness_applied_at};
use agent_practice::snapshot::load_active;
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_IDLE, AGENT_STATUS_PROCESSING, AGENT_STATUS_WAITING,
    SendOptions,
};
use agent_store::{StateEntry, Time};

use super::bus_gone::Log;
use super::handoff::{handoff_prompt, resolve_handoff_target};
use super::revive::{resume_and_rebrief_after_stop, revive_agent_local};
use super::root::{Ctx, CtxShare};
use super::send::mark_sender;

/// Default failure-bound timeout waiting for a busy turn to end (10 minutes).
pub const DEFAULT_RESTART_TIMEOUT: Duration = Duration::from_secs(600);

/// Failure-bound timeout waiting for `/exit` to produce `ended` / `gone`.
const EXIT_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Failure-bound timeout waiting for already-ended CLI descendants to reap via
/// OS `pidfd_open` / `kqueue` events.
const PID_REAP_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounds the subscription flush before returning to a caller or checking status.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Host-local controller executing event-driven turn-boundary restarts (`OP_RESTART`).
pub struct RestartController {
    host: String,
    nc: Conn,
    share: CtxShare,
    in_flight: Mutex<HashMap<String, u64>>,
    stop_ctx: Context,
    stop_cancel: CancelFn,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
    log: Log,
}

struct InFlightGuard {
    ctrl: Arc<RestartController>,
    agent: String,
    generation: u64,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut map = self.ctrl.in_flight.lock().unwrap();
        if map.get(&self.agent).copied() == Some(self.generation) {
            map.remove(&self.agent);
        }
    }
}

impl RestartController {
    pub fn new(host: String, nc: Conn, share: CtxShare, log: Log) -> Arc<Self> {
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        Arc::new(Self {
            host,
            nc,
            share,
            in_flight: Mutex::new(HashMap::new()),
            stop_ctx,
            stop_cancel,
            workers: Mutex::new(Vec::new()),
            log,
        })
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

    /// Handles one `OP_RESTART` request on this host.
    pub fn handle(
        self: &Arc<Self>,
        rpc_ctx: &Context,
        req: RestartRequest,
    ) -> anyhow::Result<RestartResponse> {
        let name = req.agent.trim().to_string();
        let qctx = self.share.quiet_ctx();
        let svc = qctx.service()?;
        let agent = svc.agent(&name)?;
        if agent.adopted {
            return Err(svc.adopted_resume_error(&agent));
        }
        if !resumable_backend(&agent.backend) {
            anyhow::bail!(
                "agent {name} uses backend {:?}, which is not resumable (stop and re-spawn instead)",
                agent.backend
            );
        }

        // Validate explicit --handoff path up front before mutating state or arming watches.
        let explicit_handoff = if req.handoff.trim().is_empty() {
            None
        } else {
            let base = if agent.cwd.is_empty() {
                std::env::current_dir().unwrap_or_default()
            } else {
                PathBuf::from(&agent.cwd)
            };
            match handoff::regular_file(&base, req.handoff.trim()) {
                Ok(p) => Some(p.to_string_lossy().into_owned()),
                Err(e) => anyhow::bail!("--handoff {}{e}", req.handoff.trim()),
            }
        };

        // Snapshot pre-restart staleness metrics.
        let is_ended_now = svc
            .status_info(&name)
            .is_ok_and(|i| i.status == AGENT_STATUS_ENDED);
        let before = svc.agent_staleness(&agent, is_ended_now);
        let old_practice_ver = before.practice_ver;
        let old_cli_version = before.cli_version.clone();

        // Serialize per-agent restarts and allocate a monotonic generation.
        let generation = {
            let mut map = self.in_flight.lock().unwrap();
            if let Some(&active_gen) = map.get(&name) {
                anyhow::bail!("restart already in progress for {name} (gen {active_gen})");
            }
            let next = svc.bump_restart_gen(&name)?;
            map.insert(name.clone(), next);
            next
        };
        let guard = InFlightGuard {
            ctrl: Arc::clone(self),
            agent: name.clone(),
            generation,
        };

        // Subscribe to status + lifecycle events and flush BEFORE checking live
        // status or returning for `detach: true`. This guarantees a `--self`
        // caller's `Stop -> idle` hook can NEVER slip past before the watch is armed.
        let keys = [
            SubscribeKey::Put(subject_status(&self.host, &name)),
            SubscribeKey::Put(subject_lifecycle(&self.host, &name)),
        ];
        let sub = self.nc.subscribe_keys(&keys)?;
        self.nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)?;

        let _ = svc.set_restart_state(&name, "waiting_turn_end");

        let timeout = if req.timeout_ms > 0 {
            Duration::from_millis(req.timeout_ms)
        } else {
            DEFAULT_RESTART_TIMEOUT
        };

        if req.detach {
            let ctrl = Arc::clone(self);
            let req_cl = req.clone();
            let handoff_cl = explicit_handoff.clone();
            let old_cli_cl = old_cli_version.clone();
            let name_cl = name.clone();
            let handle = std::thread::Builder::new()
                .name(format!("restart-{name}"))
                .spawn(move || {
                    let _guard = guard;
                    match ctrl.drive_restart(
                        &ctrl.stop_ctx,
                        sub,
                        &req_cl,
                        generation,
                        handoff_cl,
                        old_practice_ver,
                        old_cli_cl,
                        timeout,
                    ) {
                        Ok(resp) => {
                            (ctrl.log)(&format!(
                                "restart {name_cl} (gen {generation}): {} (practice v{} -> v{})",
                                resp.phase, resp.old_practice_ver, resp.new_practice_ver
                            ));
                        }
                        Err(e) => {
                            if !is_canceled(&e) {
                                (ctrl.log)(&format!(
                                    "restart {name_cl} (gen {generation}) failed: {e:#}"
                                ));
                            }
                        }
                    }
                })?;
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
                phase: "waiting_turn_end".to_string(),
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

        // Synchronous path: bind lifetime to both `rpc_ctx` and `stop_ctx` via
        // `rpc_ctx` + timeout (bus stop closes `nc`, waking `sub.next_msg_ctx`).
        let _guard = guard;
        self.drive_restart(
            rpc_ctx,
            sub,
            &req,
            generation,
            explicit_handoff,
            old_practice_ver,
            old_cli_version,
            timeout,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn drive_restart(
        &self,
        parent_ctx: &Context,
        mut sub: Subscription,
        req: &RestartRequest,
        generation: u64,
        explicit_handoff: Option<String>,
        old_practice_ver: u64,
        old_cli_version: String,
        timeout: Duration,
    ) -> anyhow::Result<RestartResponse> {
        let qctx = self.share.quiet_ctx();
        let svc = qctx.service()?;
        let name = req.agent.trim();
        let started = Instant::now();
        let (wait_ctx, _cancel) = Context::with_timeout(parent_ctx, timeout);

        let res = self.drive_restart_inner(
            &qctx,
            &wait_ctx,
            &mut sub,
            req,
            generation,
            explicit_handoff,
            old_practice_ver,
            old_cli_version,
            started,
            timeout,
        );
        let _ = sub.unsubscribe();
        if let Err(ref e) = res {
            let _ = svc.set_restart_state(name, "failed");
            let _ = e;
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    fn drive_restart_inner(
        &self,
        qctx: &Ctx,
        wait_ctx: &Context,
        sub: &mut Subscription,
        req: &RestartRequest,
        generation: u64,
        explicit_handoff: Option<String>,
        old_practice_ver: u64,
        old_cli_version: String,
        started: Instant,
        timeout: Duration,
    ) -> anyhow::Result<RestartResponse> {
        let svc = qctx.service()?;
        let name = req.agent.trim();
        let caller = caller_name_from(&req.requested_by);

        // 1. Inspect current status AFTER subscription is armed & flushed.
        let mut already_ended = false;
        let info = svc.status_info(name)?;
        match info.status.as_str() {
            s if s == AGENT_STATUS_ENDED.as_str() => {
                already_ended = true;
            }
            s if s == AGENT_STATUS_IDLE.as_str() => {}
            s if s == AGENT_STATUS_WAITING.as_str() => {
                if !req.now {
                    anyhow::bail!(
                        "agent {name} is waiting on a permission prompt ({}); answer it first or pass --now",
                        info.detail
                    );
                }
            }
            s if s == AGENT_STATUS_PROCESSING.as_str() => {
                if !req.now {
                    let _ = svc.set_restart_state(name, "waiting_turn_end");
                    already_ended = wait_for_turn_end(sub, wait_ctx, name)?;
                }
            }
            _ => {
                // Unknown / error: wait for turn end unless --now.
                if !req.now {
                    let _ = svc.set_restart_state(name, "waiting_turn_end");
                    already_ended = wait_for_turn_end(sub, wait_ctx, name)?;
                }
            }
        }

        // 2. Optional unattended handoff turn (only if still running).
        let mut effective_handoff = explicit_handoff.clone();
        if !already_ended && req.with_handoff {
            let _ = svc.set_restart_state(name, "handoff");
            let handoff_path =
                resolve_handoff_target(qctx, name, explicit_handoff.as_deref().unwrap_or(""))?;
            let handoff_str = handoff_path.to_string_lossy().into_owned();
            let prompt = handoff_prompt(Some(&handoff_str));
            let msg = mark_sender(qctx, &caller, &prompt);
            let sent_at = agent_bus::Time::now();
            svc.send(
                wait_ctx,
                name,
                &msg,
                SendOptions {
                    from: if caller.is_empty() {
                        "rmuxai".to_string()
                    } else {
                        caller.clone()
                    },
                    urgency: "soon".to_string(),
                    ..Default::default()
                },
            )?;
            already_ended = wait_for_handoff_turn_end(sub, wait_ctx, name, &sent_at)?;
            if handoff_path.is_file() {
                let _ = qctx.store()?.set_state(&StateEntry {
                    agent_name: name.to_string(),
                    key: handoff::STATE_KEY_HANDOFF.to_string(),
                    value: handoff_str.clone(),
                    updated_at: Time::now(),
                });
                effective_handoff = Some(handoff_str);
            }
        }

        // 3. Graceful stop (unless already ended).
        let mut stopped_by_controller = false;
        if !already_ended {
            let _ = svc.set_restart_state(name, "stopping");
            let current = svc.status_info(name)?;
            if current.status == AGENT_STATUS_ENDED {
                already_ended = true;
            } else {
                // Open OS-event PID watches BEFORE sending /exit so we wait cleanly
                // for the exiting CLI to reap after StatusEvent(ended) fires.
                let watches = open_pid_watches(&svc.pane_descendant_pids(name));

                if req.now && current.status != AGENT_STATUS_IDLE {
                    svc.stop_session(name)?;
                    mark_session_stopped_if_gone(qctx, name);
                } else {
                    svc.send_exit_command(name)?;
                    let remaining = timeout.saturating_sub(started.elapsed());
                    let exit_bound = EXIT_WAIT_TIMEOUT.min(remaining.max(Duration::from_secs(1)));
                    let (exit_ctx, _exit_cancel) = Context::with_timeout(wait_ctx, exit_bound);
                    match wait_for_ended(sub, &exit_ctx, name) {
                        Ok(()) => {}
                        Err(e) if req.now => {
                            (self.log)(&format!(
                                "restart {name} (gen {generation}): graceful exit timed out ({e:#}); stopping session (--now)"
                            ));
                            svc.stop_session(name)?;
                            mark_session_stopped_if_gone(qctx, name);
                        }
                        Err(e) => {
                            anyhow::bail!(
                                "agent {name} did not exit cleanly after /exit ({e:#}; pass --now to force stop)"
                            );
                        }
                    }
                }
                // Wait via OS pidfd/kqueue events for the exiting CLI process to finish reaping.
                if !watches.is_empty() {
                    let _ = wait_exits(watches, PID_REAP_TIMEOUT);
                }
                stopped_by_controller = true;
            }
        }

        // 4. Optional non-destructive local practice apply before relaunch.
        let _ = svc.set_restart_state(name, "restarting");
        if req.apply_practice {
            let agent_now = svc.agent(name)?;
            apply_active_practice_if_needed(qctx, &agent_now.backend)?;
        }

        // 5. Relaunch with preserved `_launch_spec` + latest practice/CLI + re-brief.
        let revive_resp = if stopped_by_controller || !already_ended {
            resume_and_rebrief_after_stop(
                qctx,
                wait_ctx,
                name,
                effective_handoff.as_deref(),
                req.no_brief,
                &caller,
            )?
        } else {
            revive_agent_local(
                qctx,
                wait_ctx,
                name,
                effective_handoff.as_deref(),
                req.no_brief,
                false,
                false,
                &caller,
                false,
            )?
        };

        let after_agent = svc.agent(name)?;
        let after = svc.agent_staleness(&after_agent, false);
        let _ = svc.set_restart_state(name, "restarted");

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

/// Waits on `sub` until `name` reports `idle` (returns `Ok(false)`) or
/// `ended`/`gone` (returns `Ok(true)`). Bails on `waiting` or `removed`.
fn wait_for_turn_end(sub: &mut Subscription, ctx: &Context, name: &str) -> anyhow::Result<bool> {
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .map_err(|e| anyhow::anyhow!("waiting for {name}'s turn to end: {e:#}"))?;
        if let Ok(ev) = decode_status_event(&msg) {
            match ev.status.as_str() {
                "idle" => return Ok(false),
                "ended" => return Ok(true),
                "waiting" => {
                    anyhow::bail!(
                        "agent {name} paused on a permission prompt while waiting for turn end ({})",
                        ev.detail
                    );
                }
                _ => {}
            }
        } else if let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up while waiting to restart");
        }
    }
}

/// Waits on `sub` until `name` finishes the handoff turn sent at `sent_at`
/// (ignoring stale `idle` events stamped before `sent_at` unless `processing`
/// has already been observed).
fn wait_for_handoff_turn_end(
    sub: &mut Subscription,
    ctx: &Context,
    name: &str,
    sent_at: &agent_bus::Time,
) -> anyhow::Result<bool> {
    let mut seen_processing = false;
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .map_err(|e| anyhow::anyhow!("waiting for {name}'s handoff turn to end: {e:#}"))?;
        if let Ok(ev) = decode_status_event(&msg) {
            match ev.status.as_str() {
                "processing" => seen_processing = true,
                "idle" => {
                    if seen_processing || ev.at.is_zero() || ev.at.0 >= sent_at.0 {
                        return Ok(false);
                    }
                }
                "ended" => return Ok(true),
                "waiting" => {
                    anyhow::bail!(
                        "agent {name} paused on a permission prompt during handoff ({})",
                        ev.detail
                    );
                }
                _ => {}
            }
        } else if let Ok(ev) = decode_agent_change(&msg)
            && ev.change == AGENT_CHANGE_REMOVED
        {
            anyhow::bail!("agent {name} was cleaned up during handoff");
        }
    }
}

/// Waits on `sub` until `name` reports `ended`.
fn wait_for_ended(sub: &mut Subscription, ctx: &Context, name: &str) -> anyhow::Result<()> {
    loop {
        let msg = sub
            .next_msg_ctx(ctx)
            .map_err(|e| anyhow::anyhow!("waiting for {name} to exit: {e:#}"))?;
        if let Ok(ev) = decode_status_event(&msg) {
            if ev.status == "ended" {
                return Ok(());
            }
        } else if let Ok(ev) = decode_agent_change(&msg)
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

fn mark_session_stopped_if_gone(ctx: &Ctx, name: &str) {
    let Ok(svc) = ctx.service() else { return };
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
}

fn caller_name_from(vouched: &str) -> String {
    let trimmed = vouched.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    trimmed
        .split_once('@')
        .map(|(n, _)| n.to_string())
        .unwrap_or_else(|| trimmed.to_string())
}

fn apply_active_practice_if_needed(ctx: &Ctx, backend: &str) -> anyhow::Result<()> {
    let data_dir = PathBuf::from(ctx.data_dir());
    let Some(active) = load_active(&data_dir)? else {
        return Ok(());
    };
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("$HOME is not set"))?;
    let claude_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".claude"));
    if is_harness_applied_at(
        backend,
        &ctx.cfg().host,
        &active,
        &home,
        Some(Path::new(&claude_dir)),
    ) {
        return Ok(());
    }
    let harnesses = match backend {
        "claude" | "agy" | "aider" => vec![backend.to_string()],
        _ => return Ok(()),
    };
    execute_apply(
        &active,
        &data_dir,
        &ApplyOptions {
            host: ctx.cfg().host.clone(),
            home,
            claude_config_dir: Some(claude_dir),
            agent_binary: ctx.cfg().agent_binary.clone(),
            agent_skill_markdown: Some(agent_service::skill_text(&ctx.cfg().agent_binary)),
            harnesses,
            repo_dir: None,
            adopt_existing: false,
            force: false,
        },
    )?;
    Ok(())
}
