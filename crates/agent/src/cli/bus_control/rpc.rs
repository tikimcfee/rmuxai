//! Bus RPC worker spawning and target routing (`local`, remote host, `tasks`,
//! and parallel `all` fan-out) for `<bus_dir>/control.sock`.

use std::collections::{BTreeMap, BTreeSet};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use agent_bus::{
    Context, DEFAULT_RPC_TIMEOUT, FLEET_TIMEOUT, OP_FLEET, OP_ROSTER, OP_TASKS, RpcClient,
    canonical_host, load_peers, task_store_hosts_ctx, validate_host,
};
use agent_wire::{ControlHostResult, ControlResponse};

use super::super::bus_sock::wake_fd;
use super::dispatch::ConnSession;
use super::framing::encode_response_line;
use super::local_ops::dispatch_local_only_response;
use super::{
    CONTROL_ALL_TARGET_OPS, ControlShared, LOCAL_ONLY_OPS, MAX_ALL_FANOUT_PARALLELISM,
    MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN,
};

/// RAII tracker for a per-connection `bus-control-rpc` worker thread.
///
/// Decrements the connection's in-flight worker counter on drop and wakes the
/// connection loop when the count reaches zero so half-closed connections exit
/// cleanly after flushing the final reply.
struct RpcWorkerGuard {
    workers: Arc<(Mutex<usize>, Condvar)>,
    wake_wr: Arc<OwnedFd>,
    #[cfg(test)]
    global_active: Arc<AtomicUsize>,
}

impl Drop for RpcWorkerGuard {
    fn drop(&mut self) {
        #[cfg(test)]
        self.global_active.fetch_sub(1, Ordering::AcqRel);
        let (lock, cv) = &*self.workers;
        let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
        *n = n.saturating_sub(1);
        if *n == 0 {
            cv.notify_all();
            drop(n);
            wake_fd(self.wake_wr.as_raw_fd());
        }
    }
}

/// Spawns a bounded per-connection RPC worker thread to execute `rpc` against
/// `target`, queuing the encoded reply onto `session.inbox` upon completion.
pub(super) fn spawn_rpc_worker(
    session: &ConnSession,
    req_id: u64,
    target: String,
    rpc: String,
    payload: Option<serde_json::Value>,
    out: &mut Vec<(Vec<u8>, bool)>,
) {
    let shared = &session.shared;
    let conn_ctx = &session.conn_ctx;
    let inbox = &session.inbox;
    let rpc_workers = &session.rpc_workers;
    {
        let mut n = rpc_workers.0.lock().unwrap_or_else(|e| e.into_inner());
        if *n >= MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN {
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    error: format!(
                        "busy: {MAX_CONTROL_RPC_IN_FLIGHT_PER_CONN} RPC requests already in flight on this connection"
                    ),
                    ..Default::default()
                }),
                false,
            ));
            return;
        }
        *n += 1;
    }
    #[cfg(test)]
    shared
        .test_runtime
        .status
        .rpc_workers_active
        .fetch_add(1, Ordering::AcqRel);
    let shared_cl = Arc::clone(shared);
    let ctx_cl = conn_ctx.clone();
    let inbox_cl = Arc::clone(inbox);
    let workers_cl = Arc::clone(rpc_workers);
    if std::thread::Builder::new()
        .name("bus-control-rpc".into())
        .spawn(move || {
            let _guard = RpcWorkerGuard {
                workers: workers_cl,
                wake_wr: Arc::clone(&inbox_cl.wake_wr),
                #[cfg(test)]
                global_active: Arc::clone(&shared_cl.test_runtime.status.rpc_workers_active),
            };
            let resp =
                execute_control_rpc(req_id, &shared_cl, &ctx_cl, &target, &rpc, payload.as_ref());
            inbox_cl.push_rpc_reply(encode_response_line(&resp));
        })
        .is_err()
    {
        #[cfg(test)]
        shared
            .test_runtime
            .status
            .rpc_workers_active
            .fetch_sub(1, Ordering::AcqRel);
        let (lock, cv) = &**rpc_workers;
        let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
        *n = n.saturating_sub(1);
        if *n == 0 {
            cv.notify_all();
        }
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: false,
                error: "failed to spawn control RPC worker".to_string(),
                ..Default::default()
            }),
            false,
        ));
    }
}

fn execute_control_rpc(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    target: &str,
    rpc: &str,
    payload: Option<&serde_json::Value>,
) -> ControlResponse {
    let payload_bytes = match payload {
        Some(v) => match serde_json::to_vec(v) {
            Ok(b) => b,
            Err(e) => {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("encoding {rpc} payload: {e}")),
                    ..Default::default()
                };
            }
        },
        None => Vec::new(),
    };

    if LOCAL_ONLY_OPS.contains(&rpc) {
        if !target.is_empty() {
            if target == "all" || target == "tasks" {
                return ControlResponse {
                    id,
                    ok: false,
                    error: format!(
                        "RPC op {} is local-only; refusing target {}",
                        quote(rpc),
                        quote(target)
                    ),
                    ..Default::default()
                };
            }
            if let Err(e) = validate_host(target) {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("{e:#}")),
                    ..Default::default()
                };
            }
            let host = canonical_host(&shared.bus_dir, &shared.own_host, target);
            if !host.eq_ignore_ascii_case(&shared.own_host) {
                return ControlResponse {
                    id,
                    ok: false,
                    error: format!(
                        "RPC op {} is local-only; refusing remote target {}",
                        quote(rpc),
                        quote(&host)
                    ),
                    ..Default::default()
                };
            }
        }
        return dispatch_local_only_response(id, shared, ctx, rpc, &payload_bytes);
    }

    if target.is_empty() {
        return dispatch_local_response(id, shared, ctx, rpc, &payload_bytes);
    }

    if target == "tasks" {
        if rpc != OP_TASKS {
            return ControlResponse {
                id,
                ok: false,
                error: format!(
                    "target \"tasks\" only allows RPC op \"{OP_TASKS}\"; refusing {}",
                    quote(rpc)
                ),
                ..Default::default()
            };
        }
        let store_host = match resolve_tasks_target(shared, ctx, payload) {
            Ok(h) => h,
            Err(e) => {
                return ControlResponse {
                    id,
                    ok: false,
                    error: sanitize_terminal(&format!("{e:#}")),
                    ..Default::default()
                };
            }
        };
        if store_host.eq_ignore_ascii_case(&shared.own_host) {
            return dispatch_local_response(id, shared, ctx, rpc, &payload_bytes);
        }
        return dispatch_remote_response(id, shared, ctx, &store_host, rpc, &payload_bytes);
    }

    if target == "all" {
        if !CONTROL_ALL_TARGET_OPS.contains(&rpc) {
            return ControlResponse {
                id,
                ok: false,
                error: format!(
                    "target \"all\" only allows read ops ({}); refusing {}",
                    CONTROL_ALL_TARGET_OPS.join(", "),
                    quote(rpc)
                ),
                ..Default::default()
            };
        }
        return dispatch_all_response(id, shared, ctx, rpc, &payload_bytes);
    }

    if let Err(e) = validate_host(target) {
        return ControlResponse {
            id,
            ok: false,
            error: sanitize_terminal(&format!("{e:#}")),
            ..Default::default()
        };
    }
    let host = canonical_host(&shared.bus_dir, &shared.own_host, target);
    if host.eq_ignore_ascii_case(&shared.own_host) {
        dispatch_local_response(id, shared, ctx, rpc, &payload_bytes)
    } else {
        dispatch_remote_response(id, shared, ctx, &host, rpc, &payload_bytes)
    }
}

fn dispatch_local_response(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let (bus_instance, host_ver) = shared.host_ver.snapshot();
    match shared.rpc.dispatch_local(ctx, rpc, payload_bytes) {
        Ok(data) => ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data,
        },
        Err(err) => ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err),
            data: None,
        },
    }
}

fn dispatch_remote_response(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    host: &str,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
    // Remote replies omit envelope `(bus_instance, host_ver)` so local and
    // remote versions are never conflated; each host body carries its own stamp
    // where the op has one.
    match client.call_raw(ctx, host, rpc, payload_bytes) {
        Ok(data) => ControlResponse {
            id,
            ok: true,
            bus_instance: String::new(),
            host_ver: 0,
            error: String::new(),
            data,
        },
        Err(e) => ControlResponse {
            id,
            ok: false,
            bus_instance: String::new(),
            host_ver: 0,
            error: sanitize_terminal(&format!("{e:#}")),
            data: None,
        },
    }
}

fn resolve_tasks_target(
    shared: &ControlShared,
    ctx: &Context,
    payload: Option<&serde_json::Value>,
) -> anyhow::Result<String> {
    let hosts = task_store_hosts_ctx(&shared.nc, ctx)?;
    match hosts.as_slice() {
        [] => anyhow::bail!(
            "no host currently advertises serves/{OP_TASKS}: start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`) and ensure its bus/settings.json includes {OP_TASKS}"
        ),
        [only] => Ok(only.clone()),
        many => {
            let maybe_id = payload
                .and_then(|v| v.as_object())
                .and_then(|obj| obj.get("id").or_else(|| obj.get("task_id")))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            if let Some(item_id) = maybe_id {
                let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
                client.resolve_task_store_for_id(ctx, item_id, Some(many))
            } else {
                anyhow::bail!(
                    "more than one host advertises serves/{OP_TASKS} ({}): pass a specific target host",
                    many.join(", ")
                )
            }
        }
    }
}

fn dispatch_all_response(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    // Union of trusted peers + currently alive peers (excluding own host),
    // deduplicated by canonical host name.
    let mut peer_set: BTreeSet<String> = BTreeSet::new();
    if let Ok(trusted) = load_peers(&shared.bus_dir) {
        for p in trusted {
            let h = canonical_host(&shared.bus_dir, &shared.own_host, &p.host);
            if !h.eq_ignore_ascii_case(&shared.own_host) {
                peer_set.insert(h);
            }
        }
    }
    for h in shared.remote_hub.alive_hosts_snapshot() {
        let h = canonical_host(&shared.bus_dir, &shared.own_host, &h);
        if !h.eq_ignore_ascii_case(&shared.own_host) {
            peer_set.insert(h);
        }
    }
    let peers: Vec<String> = peer_set.into_iter().collect();
    let client = RpcClient::new(shared.nc.clone(), Duration::ZERO);
    let local_timeout = match rpc {
        OP_FLEET | OP_ROSTER => FLEET_TIMEOUT,
        _ => DEFAULT_RPC_TIMEOUT,
    };

    let peer_idx = AtomicUsize::new(0);
    let results_mu: Mutex<BTreeMap<String, ControlHostResult>> = Mutex::new(BTreeMap::new());
    let worker_count = peers.len().min(MAX_ALL_FANOUT_PARALLELISM);

    std::thread::scope(|s| {
        let local_handle = s.spawn(|| {
            let (local_ctx, local_cancel) = Context::with_timeout(ctx, local_timeout);
            let res = shared.rpc.dispatch_local(&local_ctx, rpc, payload_bytes);
            local_cancel.cancel();
            res
        });

        for _ in 0..worker_count {
            let peers_ref = &peers;
            let idx_ref = &peer_idx;
            let client_ref = &client;
            let results_ref = &results_mu;
            s.spawn(move || {
                loop {
                    let i = idx_ref.fetch_add(1, Ordering::Relaxed);
                    let Some(host) = peers_ref.get(i) else {
                        break;
                    };
                    let entry = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        client_ref.call_raw(ctx, host, rpc, payload_bytes)
                    })) {
                        Ok(Ok(data)) => ControlHostResult {
                            ok: true,
                            error: String::new(),
                            data,
                        },
                        Ok(Err(e)) => ControlHostResult {
                            ok: false,
                            error: sanitize_terminal(&format!("{e:#}")),
                            data: None,
                        },
                        Err(_) => ControlHostResult {
                            ok: false,
                            error: "remote dispatch panicked".to_string(),
                            data: None,
                        },
                    };
                    results_ref
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(host.clone(), entry);
                }
            });
        }

        let local_res = match local_handle.join() {
            Ok(Ok(data)) => ControlHostResult {
                ok: true,
                error: String::new(),
                data,
            },
            Ok(Err(err)) => ControlHostResult {
                ok: false,
                error: sanitize_terminal(&err),
                data: None,
            },
            Err(_) => ControlHostResult {
                ok: false,
                error: "local dispatch panicked".to_string(),
                data: None,
            },
        };
        results_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(shared.own_host.clone(), local_res);
    });
    let results = results_mu.into_inner().unwrap_or_else(|e| e.into_inner());

    match serde_json::value::to_raw_value(&results) {
        Ok(raw) => ControlResponse {
            id,
            ok: true,
            bus_instance: String::new(),
            host_ver: 0,
            error: String::new(),
            data: Some(raw),
        },
        Err(e) => ControlResponse {
            id,
            ok: false,
            bus_instance: String::new(),
            host_ver: 0,
            error: sanitize_terminal(&format!("encoding all-host response: {e}")),
            data: None,
        },
    }
}
