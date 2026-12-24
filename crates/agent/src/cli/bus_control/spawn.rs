//! Off-slot `OP_SPAWN` tracking, person-only authorization, and worker
//! pipeline for `<bus_dir>/control.sock`.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};

use agent_base::util::sanitize_terminal;
#[cfg(test)]
use agent_bus::Context;
use agent_bus::{OP_TASKS, canonical_host, validate_host};
use agent_wire::{ControlResponse, OP_SPAWN, SpawnRequest, SpawnResponse};

use super::ControlShared;
use super::framing::{ConnInbox, encode_response_line};
use super::peer_caller::{ConnPeerCaller, PeerCaller};

/// Maximum concurrent off-slot `OP_SPAWN` workers bus-wide (independent of
/// `RpcServer` and per-connection `rpc_workers`). Full -> immediate error.
const MAX_IN_FLIGHT_SPAWNS: usize = 8;

/// Maximum total `bus-control-spawn` worker threads (including short workers
/// running off-thread auth/validation before slot reservation).
const MAX_SPAWN_WORKERS: usize = MAX_IN_FLIGHT_SPAWNS * 4;

/// Test-only hook replacing `exec_control_spawn` on a scratch `ControlServer`
/// so barrier/channel tests can exercise concurrency, off-slot non-blocking,
/// disconnect mid-spawn, and shutdown cancellation with zero sleeps.
#[cfg(test)]
pub(crate) type ControlSpawnHook =
    Arc<dyn Fn(&Context, &SpawnRequest, &str) -> Result<SpawnResponse, String> + Send + Sync>;

struct SpawnTrackerState {
    /// `(host_lower, name_lower) -> original_name` currently holding a spawn slot.
    in_flight: HashMap<(String, String), String>,
    /// Number of reserved spawn slots (capped at [`MAX_IN_FLIGHT_SPAWNS`]).
    active: usize,
    /// Number of live `bus-control-spawn` worker threads (drops strictly last,
    /// after `Arc<ControlShared>` is released).
    workers: usize,
    stopping: bool,
}

pub(super) struct SpawnTracker {
    mu: Mutex<SpawnTrackerState>,
    cv: Condvar,
}

enum SpawnReserveError {
    Stopping,
    Busy,
    Duplicate(String),
}

enum SpawnWorkerEnterError {
    Stopping,
    Busy,
}

struct SpawnWorkerTrackerGuard {
    tracker: Arc<SpawnTracker>,
}

impl Drop for SpawnWorkerTrackerGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.workers = st.workers.saturating_sub(1);
        if st.workers == 0 && st.active == 0 {
            self.tracker.cv.notify_all();
        }
    }
}

struct SpawnSlotGuard {
    tracker: Arc<SpawnTracker>,
    key: (String, String),
}

impl Drop for SpawnSlotGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.in_flight.remove(&self.key);
        st.active = st.active.saturating_sub(1);
        if st.workers == 0 && st.active == 0 {
            self.tracker.cv.notify_all();
        }
    }
}

impl SpawnTracker {
    pub(super) fn new() -> Self {
        Self {
            mu: Mutex::new(SpawnTrackerState {
                in_flight: HashMap::new(),
                active: 0,
                workers: 0,
                stopping: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn try_enter_worker(
        self: &Arc<Self>,
    ) -> Result<SpawnWorkerTrackerGuard, SpawnWorkerEnterError> {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.stopping {
            return Err(SpawnWorkerEnterError::Stopping);
        }
        if st.workers >= MAX_SPAWN_WORKERS {
            return Err(SpawnWorkerEnterError::Busy);
        }
        st.workers += 1;
        Ok(SpawnWorkerTrackerGuard {
            tracker: Arc::clone(self),
        })
    }

    fn try_reserve(
        self: &Arc<Self>,
        host: &str,
        name: &str,
    ) -> Result<SpawnSlotGuard, SpawnReserveError> {
        let key = (host.to_ascii_lowercase(), name.to_ascii_lowercase());
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.stopping {
            return Err(SpawnReserveError::Stopping);
        }
        if let Some(existing) = st.in_flight.get(&key) {
            return Err(SpawnReserveError::Duplicate(existing.clone()));
        }
        if st.active >= MAX_IN_FLIGHT_SPAWNS {
            return Err(SpawnReserveError::Busy);
        }
        st.in_flight.insert(key.clone(), name.to_string());
        st.active += 1;
        Ok(SpawnSlotGuard {
            tracker: Arc::clone(self),
            key,
        })
    }

    pub(super) fn begin_stop_and_wait(&self) {
        let mut st = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.stopping = true;
        while st.workers > 0 || st.active > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Off-slot handler for `control.sock` `OP_SPAWN`.
///
/// The connection poll thread performs only a pure in-memory worker-budget
/// check (zero I/O, zero termd/store/file reads) and never takes a connection
/// `rpc_workers` slot or an `RpcServer` `LocalSlotGuard`. The dedicated
/// `bus-control-spawn` worker runs under `shared.stop_ctx` (not `conn_ctx`),
/// enforces the person-only gate FIRST (before envelope `all`/`tasks` guards,
/// decode, validation, `canonical_host`, and `SpawnTracker` reservation), sets
/// a fallback reply before encoding, leaves remote-target envelope stamps empty,
/// and drops its tracker worker guard strictly LAST after releasing
/// `Arc<ControlShared>`.
pub(super) fn dispatch_control_spawn(
    req_id: u64,
    target: &str,
    payload: Option<&serde_json::Value>,
    shared: &Arc<ControlShared>,
    peer_caller: &Arc<ConnPeerCaller>,
    inbox: &Arc<ConnInbox>,
    out: &mut Vec<(Vec<u8>, bool)>,
) {
    let worker_guard = match shared.spawn_tracker.try_enter_worker() {
        Ok(g) => g,
        Err(SpawnWorkerEnterError::Stopping) => {
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    bus_instance,
                    host_ver,
                    error: "control server is shutting down".to_string(),
                    data: None,
                }),
                false,
            ));
            return;
        }
        Err(SpawnWorkerEnterError::Busy) => {
            let (bus_instance, host_ver) = shared.host_ver.snapshot();
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    bus_instance,
                    host_ver,
                    error: format!("busy: {MAX_SPAWN_WORKERS} spawn workers already active"),
                    data: None,
                }),
                false,
            ));
            return;
        }
    };

    inbox.begin_spawn();
    let shared_cl = Arc::clone(shared);
    let peer_cl = Arc::clone(peer_caller);
    let inbox_cl = Arc::clone(inbox);
    let target_owned = target.to_string();
    let payload_owned = payload.cloned();
    // Pre-encode fallback error reply so even a panic during response encoding
    // still answers `req_id` cleanly (F-L6).
    let fallback_reply = encode_response_line(&ControlResponse {
        id: req_id,
        ok: false,
        bus_instance: String::new(),
        host_ver: 0,
        error: "internal error during spawn".to_string(),
        data: None,
    });

    let spawn_res = std::thread::Builder::new()
        .name("bus-control-spawn".into())
        .spawn(move || {
            // Declared FIRST so it drops VERY LAST — strictly after `shared_cl`,
            // `peer_cl`, `inbox_cl`, and any `SpawnSlotGuard` have been dropped
            // (F-L7: when `stop()` returns, no worker still holds `ControlShared`).
            let _worker_guard = worker_guard;
            {
                struct SpawnReplyGuard {
                    inbox: Arc<ConnInbox>,
                    reply: Option<Vec<u8>>,
                }
                impl Drop for SpawnReplyGuard {
                    fn drop(&mut self) {
                        self.inbox.finish_spawn(self.reply.take());
                    }
                }
                let shared_cl = shared_cl;
                let peer_cl = peer_cl;
                let mut reply_guard = SpawnReplyGuard {
                    inbox: inbox_cl,
                    reply: Some(fallback_reply),
                };
                if let Ok(encoded) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_control_spawn_pipeline(
                        req_id,
                        &shared_cl,
                        &peer_cl,
                        &target_owned,
                        payload_owned.as_ref(),
                    )
                })) {
                    reply_guard.reply = Some(encoded);
                }
            }
        });

    if spawn_res.is_err() {
        inbox.finish_spawn(None);
        let (bus_instance, host_ver) = shared.host_ver.snapshot();
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: false,
                bus_instance,
                host_ver,
                error: "failed to spawn control spawn worker".to_string(),
                data: None,
            }),
            false,
        ));
    }
}

fn run_control_spawn_pipeline(
    req_id: u64,
    shared: &ControlShared,
    peer_caller: &ConnPeerCaller,
    target: &str,
    payload: Option<&serde_json::Value>,
) -> Vec<u8> {
    let err_line = |is_local: bool, msg: String| {
        let (bus_instance, host_ver) = if is_local {
            shared.host_ver.snapshot()
        } else {
            (String::new(), 0)
        };
        encode_response_line(&ControlResponse {
            id: req_id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&msg),
            data: None,
        })
    };

    // 1. Person-only gate FIRST (off the connection thread), before envelope
    //    `all`/`tasks` guards, payload decode, validation, or `canonical_host`.
    match peer_caller.resolve(shared) {
        PeerCaller::Person => {}
        PeerCaller::Agent(name) => {
            return err_line(
                true,
                format!("spawn over control.sock is person-only (caller is agent {name:?})"),
            );
        }
        PeerCaller::AiSession(label) => {
            return err_line(
                true,
                format!("spawn over control.sock is person-only (caller is {label})"),
            );
        }
        PeerCaller::Unknown(why) => {
            return err_line(
                true,
                format!(
                    "spawn over control.sock is person-only (caller identity unverified: {why})"
                ),
            );
        }
    }

    // 2. Envelope routing guards.
    if target.eq_ignore_ascii_case("all") {
        return err_line(
            true,
            format!("target \"all\" only allows read ops; \"{OP_SPAWN}\" is not allowed"),
        );
    }
    if target.eq_ignore_ascii_case("tasks") {
        return err_line(
            true,
            format!("target \"tasks\" only allows RPC op \"{OP_TASKS}\""),
        );
    }

    // 3. Decode & validate `SpawnRequest` using the single canonical validator.
    let spawn_req: SpawnRequest = match payload {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(r) => r,
            Err(e) => return err_line(true, format!("malformed {OP_SPAWN} request: {e}")),
        },
        None => return err_line(true, format!("missing {OP_SPAWN} payload")),
    };
    if let Err(e) = agent_wire::validate_spawn(&spawn_req) {
        return err_line(true, e);
    }

    // 4. Resolve canonical target host off the connection thread.
    let env_host = if target.is_empty() {
        None
    } else {
        if let Err(e) = validate_host(target) {
            return err_line(true, format!("{e:#}"));
        }
        Some(canonical_host(&shared.bus_dir, &shared.own_host, target))
    };
    let req_host = spawn_req
        .host
        .as_deref()
        .filter(|h| !h.is_empty())
        .map(|h| canonical_host(&shared.bus_dir, &shared.own_host, h));
    if let (Some(eh), Some(rh)) = (&env_host, &req_host)
        && !eh.eq_ignore_ascii_case(rh)
    {
        return err_line(
            true,
            format!("spawn target host mismatch: envelope says {eh:?} but payload says {rh:?}"),
        );
    }
    let target_host = req_host
        .or(env_host)
        .unwrap_or_else(|| shared.own_host.clone());
    let is_local = target_host.eq_ignore_ascii_case(&shared.own_host);
    if !is_local && (spawn_req.trust_workspace || spawn_req.skip_permissions) {
        return err_line(
            false,
            "trust_workspace and skip_permissions are local-only and cannot be set for remote spawns"
                .to_string(),
        );
    }

    // 5. Reserve `(target_host, name)` and a bus-wide spawn slot (immediate error).
    let slot_guard = match shared
        .spawn_tracker
        .try_reserve(&target_host, &spawn_req.name)
    {
        Ok(g) => g,
        Err(SpawnReserveError::Stopping) => {
            return err_line(is_local, "control server is shutting down".to_string());
        }
        Err(SpawnReserveError::Duplicate(existing)) => {
            let msg = if existing == spawn_req.name {
                format!(
                    "spawn already in progress for {} on {target_host}",
                    spawn_req.name
                )
            } else {
                format!(
                    "spawn already in progress for {existing} on {target_host} (name {:?} differs only by case)",
                    spawn_req.name
                )
            };
            return err_line(is_local, msg);
        }
        Err(SpawnReserveError::Busy) => {
            return err_line(
                is_local,
                format!("busy: {MAX_IN_FLIGHT_SPAWNS} spawns already in flight"),
            );
        }
    };

    // 6. Execute spawn, then drop `slot_guard` BEFORE returning the reply so the
    //    `(host, name)` key and slot are already free when the client receives it.
    let outcome = execute_control_spawn_worker(shared, &target_host, &spawn_req);
    drop(slot_guard);

    // Remote-target replies leave `(bus_instance, host_ver)` empty, matching
    // `dispatch_remote_response` so local and remote versions are never conflated.
    let (bus_instance, host_ver) = if is_local {
        shared.host_ver.snapshot()
    } else {
        (String::new(), 0)
    };
    let resp = match outcome {
        Ok(data) => match serde_json::value::to_raw_value(&data) {
            Ok(raw) => ControlResponse {
                id: req_id,
                ok: true,
                bus_instance,
                host_ver,
                error: String::new(),
                data: Some(raw),
            },
            Err(e) => ControlResponse {
                id: req_id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&format!("encoding {OP_SPAWN} reply: {e}")),
                data: None,
            },
        },
        Err(err) => ControlResponse {
            id: req_id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err),
            data: None,
        },
    };
    encode_response_line(&resp)
}

fn execute_control_spawn_worker(
    shared: &ControlShared,
    target_host: &str,
    req: &SpawnRequest,
) -> Result<SpawnResponse, String> {
    #[cfg(test)]
    if let Some(hook) = &shared.test_runtime.spawn_hook {
        return hook(&shared.stop_ctx, req, target_host);
    }

    let qctx = if let Some(share) = &shared.ctx_share {
        share.quiet_ctx()
    } else if let Some(svc) = &shared.focus.service {
        super::super::root::Ctx::quiet_from_service(Arc::clone(svc))
    } else {
        return Err("control server has no local service context for spawn".to_string());
    };
    super::super::spawn::exec_control_spawn(
        &qctx,
        &shared.stop_ctx,
        &shared.nc,
        &shared.own_host,
        shared.serves_tasks,
        target_host,
        req,
    )
    .map_err(|e| format!("{e:#}"))
}
