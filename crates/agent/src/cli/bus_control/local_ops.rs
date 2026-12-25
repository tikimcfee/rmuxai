//! Strictly local-only `control.sock` RPC operations (`OP_VIEW`,
//! `OP_MANAGE_BACKUP`, `OP_MANAGE_PRUNE`, `OP_MANAGE_TRACK`,
//! `OP_MANAGE_UNTRACK`, `OP_OUTBOX_APPENDED`).
//!
//! These ops run exclusively in-process on the local host and are never
//! registered in `agent_bus::ALL_OPS`, `RpcServer` queryables, or peer ACLs.

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use agent_bus::{Context, LocalSlotGuard};
use agent_wire::{
    ControlResponse, DEFAULT_VIEW_SESSIONS, DEFAULT_VIEW_USAGE_BUDGET_MS, ManageBackupRequest,
    ManagePruneRequest, ManageTrackRequest, ManageUntrackRequest, ManageViewRequest,
    OP_MANAGE_BACKUP, OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_OUTBOX_APPENDED,
    OP_VIEW,
};

use super::super::root::CtxShare;
use super::{ControlShared, MAX_CONTROL_RESP_LINE};

/// Bytes reserved for the `ControlResponse` JSON envelope + trailing newline
/// when checking a `view` payload against [`MAX_CONTROL_RESP_LINE`].
const VIEW_ENVELOPE_RESERVE: usize = 512;

pub(super) fn check_view_reply_limit(raw_len: usize, limit: usize) -> Result<(), String> {
    if raw_len.saturating_add(VIEW_ENVELOPE_RESERVE) > limit {
        return Err(format!(
            "view reply ({raw_len} bytes) exceeds control.sock {limit} byte limit; narrow `only`, `sessions`, or `history`"
        ));
    }
    Ok(())
}

pub(super) fn dispatch_local_only_response(
    id: u64,
    shared: &ControlShared,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
) -> ControlResponse {
    let (bus_instance, host_ver) = shared.host_ver.snapshot();
    if let Some(err) = ctx.err() {
        return ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err.to_string()),
            data: None,
        };
    }
    if rpc == OP_OUTBOX_APPENDED {
        if let Some(kick) = shared.outbox_kick.get() {
            kick();
        }
        return ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data: None,
        };
    }
    let Some(share) = shared.ctx_share.as_ref() else {
        return ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: format!(
                "local-only RPC op {} is not configured on this control server",
                quote(rpc)
            ),
            data: None,
        };
    };

    // Share the single local concurrency budget (MAX_LOCAL_IN_FLIGHT) and
    // shutdown drain owned by `RpcServer`.
    let slot = match shared.rpc.acquire_local_slot() {
        Ok(s) => s,
        Err(err) => {
            return ControlResponse {
                id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&err),
                data: None,
            };
        }
    };

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_local_only_op(
            shared,
            share,
            &slot,
            ctx,
            rpc,
            payload_bytes,
            (&bus_instance, host_ver),
        )
    }));
    match outcome {
        Ok(Ok(data)) => ControlResponse {
            id,
            ok: true,
            bus_instance,
            host_ver,
            error: String::new(),
            data,
        },
        Ok(Err(err)) => ControlResponse {
            id,
            ok: false,
            bus_instance,
            host_ver,
            error: sanitize_terminal(&err.message),
            data: err.data,
        },
        Err(panic) => {
            let msg = if let Some(s) = panic.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = panic.downcast_ref::<String>() {
                s.clone()
            } else {
                "panic".to_string()
            };
            ControlResponse {
                id,
                ok: false,
                bus_instance,
                host_ver,
                error: sanitize_terminal(&format!("local-only op {} panicked: {msg}", quote(rpc))),
                data: None,
            }
        }
    }
}

struct LocalOpError {
    message: String,
    data: Option<Box<serde_json::value::RawValue>>,
}

impl From<String> for LocalOpError {
    fn from(message: String) -> Self {
        Self {
            message,
            data: None,
        }
    }
}

/// Opens a dedicated SQLite `Store` connection for long-running maintenance
/// (`manage_backup` / `manage_prune`) so `VACUUM INTO`, `DELETE`, and `VACUUM`
/// never hold the bus's single shared `Store` mutex, and wires `ctx`
/// cancellation to `sqlite3_interrupt`.
///
/// The returned `DoneGuard` MUST be dropped before the returned `Store` (Rust
/// drops tuple elements / locals in reverse declaration order when destructured
/// as `let (store, _guard) = ...;`).
fn open_dedicated_store(
    db_path: &str,
    ctx: &Context,
) -> Result<(agent_store::Store, Option<agent_bus::DoneGuard>), LocalOpError> {
    if let Some(err) = ctx.err() {
        return Err(err.to_string().into());
    }
    let store = agent_store::Store::open(db_path)
        .map_err(|e| LocalOpError::from(format!("opening dedicated store: {e:#}")))?;
    let ih = store.interrupt_handle();
    let guard = ctx.on_done(move || ih.interrupt());
    if let Some(err) = ctx.err() {
        return Err(err.to_string().into());
    }
    Ok((store, guard))
}

fn decode_control_view_request(payload_bytes: &[u8]) -> Result<ManageViewRequest, String> {
    if payload_bytes.is_empty() {
        Ok(ManageViewRequest::default())
    } else {
        serde_json::from_slice(payload_bytes)
            .map_err(|e| format!("malformed {OP_VIEW} request: {e}"))
    }
}

fn run_local_only_op(
    shared: &ControlShared,
    share: &CtxShare,
    slot: &LocalSlotGuard<'_>,
    ctx: &Context,
    rpc: &str,
    payload_bytes: &[u8],
    version_stamp: (&str, u64),
) -> Result<Option<Box<serde_json::value::RawValue>>, LocalOpError> {
    let qctx = share.quiet_ctx();
    match rpc {
        OP_VIEW => {
            let mut req = decode_control_view_request(payload_bytes)?;
            // Bound omitted `sessions` and `usage_budget_ms` on the control.sock
            // `view` op so replies stay well under `MAX_CONTROL_RESP_LINE` and
            // cannot stall bus shutdown.
            if req.manage.sessions <= 0 {
                req.manage.sessions = DEFAULT_VIEW_SESSIONS;
            }
            if req.manage.usage_budget_ms <= 0 {
                req.manage.usage_budget_ms = DEFAULT_VIEW_USAGE_BUDGET_MS;
            }
            let alive_hosts = shared.remote_hub.alive_hosts_snapshot();
            let live_bus = super::super::manage::LiveViewBus {
                nc: &shared.nc,
                bus_ctx: ctx,
                own_host: &shared.own_host,
                serves_tasks: shared.serves_tasks,
                alive_hosts: &alive_hosts,
                version_stamp: Some(version_stamp),
                rpc: Some((shared.rpc.as_ref(), slot)),
            };
            let view = super::super::manage::assemble_view(&qctx, &req, None, Some(live_bus))
                .map_err(|e| format!("{e:#}"))?;
            let raw = serde_json::value::to_raw_value(&view)
                .map_err(|e| format!("encoding {OP_VIEW} reply: {e}"))?;
            check_view_reply_limit(raw.get().len(), MAX_CONTROL_RESP_LINE)?;
            Ok(Some(raw))
        }
        OP_MANAGE_BACKUP => {
            let req: ManageBackupRequest = if payload_bytes.is_empty() {
                ManageBackupRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_MANAGE_BACKUP} request: {e}"))?
            };
            let (dedicated, _interrupt_guard) =
                open_dedicated_store(&qctx.cfg().database_path, ctx)?;
            let resp = super::super::manage::exec_backup(
                &qctx,
                &dedicated,
                &req,
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            shared.rpc.invalidate_manage_cache();
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_BACKUP} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_PRUNE => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: ManagePruneRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_MANAGE_PRUNE} request: {e}"))?;
            let (dedicated, _interrupt_guard) =
                open_dedicated_store(&qctx.cfg().database_path, ctx)?;
            let resp = super::super::manage::exec_prune(
                &qctx,
                &dedicated,
                &req,
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            if !resp.dry_run && (resp.total_rows > 0 || resp.log_files > 0) {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_PRUNE} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_TRACK => {
            let req: ManageTrackRequest = if payload_bytes.is_empty() {
                ManageTrackRequest::default()
            } else {
                serde_json::from_slice(payload_bytes)
                    .map_err(|e| format!("malformed {OP_MANAGE_TRACK} request: {e}"))?
            };
            let resp = super::super::manage::exec_track(
                &qctx,
                &req,
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            if resp.tracked > 0 {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_TRACK} reply: {e}"))?;
            Ok(Some(raw))
        }
        OP_MANAGE_UNTRACK => {
            let slice = if payload_bytes.is_empty() {
                b"{}".as_slice()
            } else {
                payload_bytes
            };
            let req: ManageUntrackRequest = serde_json::from_slice(slice)
                .map_err(|e| format!("malformed {OP_MANAGE_UNTRACK} request: {e}"))?;
            let resp = super::super::manage::exec_untrack(
                &qctx,
                &req,
                Some("a person"),
                Some(&shared.nc),
                Some(&shared.own_host),
            )
            .map_err(|e| format!("{e:#}"))?;
            if !resp.dry_run && resp.untracked > 0 {
                shared.rpc.invalidate_manage_cache();
            }
            let raw = serde_json::value::to_raw_value(&resp)
                .map_err(|e| format!("encoding {OP_MANAGE_UNTRACK} reply: {e}"))?;
            Ok(Some(raw))
        }
        other => Err(format!("unknown local-only RPC op {}", quote(other)).into()),
    }
}
