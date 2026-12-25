//! Phase 0 (start-frame handshake & target pinning) and Phase 1 (event-driven
//! wait until an unwritten transcript file appears on disk) for `stream.sock`
//! transcript tailers.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use agent_bus::{
    TranscriptStreamEnd, TranscriptStreamFrame, TranscriptStreamStart,
    validate_transcript_session_id,
};
use agent_service::AgentService;
use agent_transcript as transcript;

use super::super::bus_sock::HeaderRead;
use super::super::root::CtxShare;
use super::super::transcript::{
    OpenTranscriptError, ProvisionalCursor, ResolvedRpcTarget, Results, SessionResolveError, Shape,
    open_regular_transcript_checked, parse_session_token_full, resolve_rpc_target,
    sanitize_remote_internal, store_agent_status, verify_missing_parent_containment,
};
#[cfg(test)]
use super::TailerTestHooks;
use super::io::{PollWake, StreamConn};
use super::status::{BusWakeState, LiveStatusQuery, TargetContext};
use super::watcher::TranscriptFileWatcher;
use super::{MAX_START_LINE, TailerInit, make_quiet_ctx};

/// Validated `TranscriptStreamStart` handshake parameters.
pub(super) struct ValidatedStart {
    pub(super) from: i64,
    pub(super) from_seq: i64,
    pub(super) tail: bool,
    pub(super) talk: bool,
    pub(super) max_bytes: usize,
    pub(super) session_id: String,
    pub(super) results: Results,
    pub(super) shape: Shape,
    pub(super) req_gen: String,
    pub(super) req_origin: i64,
    pub(super) req_prov: Option<ProvisionalCursor>,
}

/// Transcript file opened and verified after Phase 1 completes.
pub(super) struct OpenedTranscript {
    pub(super) file: std::fs::File,
    pub(super) info: std::fs::Metadata,
    pub(super) path: String,
    pub(super) backend: String,
}

/// Phase 0a: reads and validates the 1-line JSON `TranscriptStreamStart` frame.
pub(super) fn read_and_validate_start(conn: &mut StreamConn) -> Option<ValidatedStart> {
    let start_line = match conn.read_start_line(MAX_START_LINE) {
        HeaderRead::Line { line, leftover } => {
            if !leftover.is_empty() {
                conn.send_protocol_error_and_close();
                return None;
            }
            line
        }
        HeaderRead::TooLong => {
            conn.send_error_and_close(
                "bad_request",
                format!("transcript stream start frame exceeds {MAX_START_LINE} bytes"),
            );
            return None;
        }
        HeaderRead::Closed => return None,
    };
    let start: TranscriptStreamStart = match serde_json::from_slice(&start_line) {
        Ok(s) => s,
        Err(e) => {
            conn.send_error_and_close(
                "bad_request",
                format!("invalid transcript stream start frame: {e}"),
            );
            return None;
        }
    };
    if start.from < -1 {
        conn.send_error_and_close(
            "bad_request",
            format!(
                "transcript stream's from ({}) must be -1 or more",
                start.from
            ),
        );
        return None;
    }
    if start.from_seq < -1 {
        conn.send_error_and_close(
            "bad_request",
            format!(
                "transcript stream's from_seq ({}) must be -1 or more",
                start.from_seq
            ),
        );
        return None;
    }
    if start.from < 0 && start.from_seq >= 0 {
        conn.send_error_and_close(
            "bad_request",
            "transcript stream's from_seq requires a non-negative from offset",
        );
        return None;
    }
    if start.tail && (start.from >= 0 || start.from_seq >= 0) {
        conn.send_error_and_close(
            "bad_request",
            "transcript stream cannot set both tail and from",
        );
        return None;
    }
    if start.requests {
        conn.send_error_and_close(
            "bad_request",
            "transcript stream does not serve request blobs; use local agent transcript --requests",
        );
        return None;
    }
    if !start.session_id.is_empty()
        && let Err(e) = validate_transcript_session_id(&start.session_id)
    {
        conn.send_error_and_close("bad_request", format!("{e}"));
        return None;
    }
    let results = match Results::parse_with_label(
        if start.results.is_empty() {
            "whole"
        } else {
            &start.results
        },
        start.talk && start.results.is_empty(),
        "transcript stream's results",
    ) {
        Ok(r) => r,
        Err(e) => {
            conn.send_error_and_close("bad_request", format!("{e:#}"));
            return None;
        }
    };
    let (req_gen, req_origin, req_prov) = match parse_session_token_full(&start.session_token) {
        Ok(parsed) => (parsed.file_gen.to_string(), parsed.origin_at, parsed.prov),
        Err(e) => {
            conn.send_error_and_close("bad_request", format!("{e:#}"));
            return None;
        }
    };
    let shape = Shape {
        talk: start.talk,
        results,
        scrub: true,
        rpc_bounded: true,
    };
    Some(ValidatedStart {
        from: start.from,
        from_seq: start.from_seq,
        tail: start.tail,
        talk: start.talk,
        max_bytes: start.max_bytes,
        session_id: start.session_id,
        results,
        shape,
        req_gen,
        req_origin,
        req_prov,
    })
}

/// Phase 0b: resolves `TailerInit` + optional `start.session_id` pin into a
/// [`TargetContext`], initial `allow_provisional` flag, and optional pinned
/// [`ResolvedRpcTarget`].
pub(super) fn resolve_start_target(
    conn: &mut StreamConn,
    init: TailerInit,
    start_session_id: &str,
    svc: Arc<AgentService>,
    ctx_share: &Option<CtxShare>,
    is_remote: bool,
) -> Option<(TargetContext, bool, Option<ResolvedRpcTarget>)> {
    let (
        pinned_session,
        store_owner,
        label,
        allow_provisional,
        indexed_session,
        initial_pinned_target,
    ) = match init {
        TailerInit::Session { dialed_id, target } => {
            if !start_session_id.is_empty() && start_session_id != dialed_id {
                conn.send_error_and_close(
                    "bad_request",
                    "transcript stream start frame's session_id does not match dialed session",
                );
                return None;
            }
            (
                true,
                target.store_owner.clone(),
                target.label.clone(),
                target.allow_provisional,
                target.indexed_session.clone(),
                Some(*target),
            )
        }
        TailerInit::Agent { agent } => {
            if !start_session_id.is_empty() {
                let qctx = make_quiet_ctx(ctx_share, &svc);
                match resolve_rpc_target(&qctx, &agent, start_session_id, true, is_remote) {
                    Ok(target) => (
                        true,
                        target.store_owner.clone(),
                        target.label.clone(),
                        target.allow_provisional,
                        target.indexed_session.clone(),
                        Some(target),
                    ),
                    Err(e) => {
                        let (code, message) = match e {
                            SessionResolveError::BadRequest(m) => ("bad_request", m),
                            SessionResolveError::NotFound(m) => ("not_found", m),
                            SessionResolveError::AgentNotFound(err) => {
                                ("not_found", format!("{err:#}"))
                            }
                            SessionResolveError::Refused(m) => ("refused", m),
                            SessionResolveError::Internal(err) => (
                                "io",
                                sanitize_remote_internal(
                                    is_remote,
                                    &format!("agent {agent}"),
                                    format!("{err:#}"),
                                ),
                            ),
                        };
                        conn.send_error_and_close(code, message);
                        return None;
                    }
                }
            } else {
                (
                    false,
                    agent.clone(),
                    format!("agent {agent}"),
                    true,
                    None,
                    None,
                )
            }
        }
    };

    let is_subagent = indexed_session
        .as_ref()
        .is_some_and(|s| s.parent_session.is_some());
    let target_session_id = indexed_session
        .as_ref()
        .filter(|s| !s.session_id.is_empty())
        .map(|s| s.session_id.clone())
        .or_else(|| {
            initial_pinned_target
                .as_ref()
                .filter(|t| !t.path.is_empty())
                .map(|t| transcript::session_id_from_path(&t.path))
        })
        .unwrap_or_default();
    let parent_session_id = indexed_session
        .as_ref()
        .and_then(|s| s.parent_session.as_ref())
        .map(|p| p.session_id.clone())
        .unwrap_or_default();
    let containment_roots = initial_pinned_target
        .as_ref()
        .and_then(|t| t.containment_roots.clone());

    let target = TargetContext {
        svc,
        pinned_session,
        is_subagent,
        store_owner,
        label,
        indexed_session,
        containment_roots,
        target_session_id,
        parent_session_id,
        is_remote,
    };
    Some((target, allow_provisional, initial_pinned_target))
}

enum WatchArmOutcome {
    AlreadyArmed,
    ArmedNeedsRecheck,
    Closed,
}

/// Manages the directory/ancestor watcher and `poll(2)` parking loop shared by
/// both pinned-session and agent Phase 1 unwritten-file waits.
#[derive(Default)]
struct PendingFileWait {
    watcher: Option<(OsString, TranscriptFileWatcher)>,
}

impl PendingFileWait {
    fn ensure_watch(
        &mut self,
        dir: &Path,
        target_name: Option<&OsStr>,
        watch_key: OsString,
        conn: &mut StreamConn,
        target: &TargetContext,
    ) -> WatchArmOutcome {
        if self
            .watcher
            .as_ref()
            .is_none_or(|(k, w)| *k != watch_key || w.needs_upgrade())
        {
            match TranscriptFileWatcher::watch_dir(dir, target_name) {
                Ok(w) => {
                    self.watcher = Some((watch_key, w));
                    // L1: re-check immediately after installing a new
                    // watcher to close the arm-after-check race.
                    WatchArmOutcome::ArmedNeedsRecheck
                }
                Err(e) => {
                    conn.send_watcher_error_and_close(&target.label, &e, target.is_remote);
                    WatchArmOutcome::Closed
                }
            }
        } else {
            WatchArmOutcome::AlreadyArmed
        }
    }

    fn park_until_wake(
        &mut self,
        conn: &mut StreamConn,
        bus_wake: &BusWakeState,
        #[cfg(test)] hooks: &TailerTestHooks,
    ) -> bool {
        #[cfg(test)]
        if let Some(ref cb) = hooks.on_phase1_park
            && let Some((_, ref w)) = self.watcher
        {
            cb(w.watched_dir());
        }
        loop {
            let fs_fd = self.watcher.as_ref().map_or(-1, |(_, w)| w.raw_fd());
            match conn.poll_or_wake(true, false, fs_fd, bus_wake.raw_fd()) {
                PollWake::Stop => return false,
                PollWake::ProtocolError => {
                    conn.send_protocol_error_and_close();
                    return false;
                }
                PollWake::Continue => {}
                PollWake::Events {
                    fs_ready,
                    bus_ready,
                } => {
                    let mut wake_check = false;
                    if fs_ready && let Some((_, w)) = self.watcher.as_mut() {
                        let (relevant, dead) = w.drain();
                        if dead {
                            self.watcher = None;
                            wake_check = true;
                        } else if relevant {
                            wake_check = true;
                        }
                    }
                    if bus_ready {
                        bus_wake.drain();
                        wake_check = true;
                    }
                    if wake_check {
                        return true;
                    }
                }
            }
        }
    }
}

/// Phase 1: waits strictly event-driven until the target has a regular
/// transcript file on disk (or ends before writing one).
pub(super) fn await_transcript_file(
    conn: &mut StreamConn,
    target: &TargetContext,
    bus_wake: &BusWakeState,
    allow_provisional: bool,
    start_from: i64,
    initial_pinned_target: Option<ResolvedRpcTarget>,
    #[cfg(test)] hooks: &TailerTestHooks,
) -> Option<OpenedTranscript> {
    if let Some(pinned) = initial_pinned_target {
        await_pinned_transcript(
            conn,
            target,
            bus_wake,
            allow_provisional,
            start_from,
            pinned,
            #[cfg(test)]
            hooks,
        )
    } else {
        await_agent_transcript(
            conn,
            target,
            bus_wake,
            start_from,
            #[cfg(test)]
            hooks,
        )
    }
}

fn await_pinned_transcript(
    conn: &mut StreamConn,
    target: &TargetContext,
    bus_wake: &BusWakeState,
    allow_provisional: bool,
    start_from: i64,
    pinned: ResolvedRpcTarget,
    #[cfg(test)] hooks: &TailerTestHooks,
) -> Option<OpenedTranscript> {
    if !pinned.unwritten {
        return match open_regular_transcript_checked(
            &target.label,
            &pinned.path,
            target.containment_roots.as_deref(),
        ) {
            Ok((file, info)) => Some(OpenedTranscript {
                file,
                info,
                path: pinned.path,
                backend: pinned.backend,
            }),
            Err(e) => {
                let (code, message) = match e {
                    OpenTranscriptError::Refused(msg) => ("refused", msg),
                    OpenTranscriptError::NotFound(msg) => ("not_found", msg),
                    OpenTranscriptError::Io(msg) => (
                        "io",
                        sanitize_remote_internal(target.is_remote, &target.label, msg),
                    ),
                };
                conn.send_error_and_close(code, message);
                None
            }
        };
    }

    let transcripts_list_path = if !target.store_owner.is_empty() {
        Some(target.svc.config().transcripts_path(&target.store_owner))
    } else {
        None
    };
    let mut wait = PendingFileWait::default();
    loop {
        if conn.is_stopped() {
            return None;
        }
        let candidate: Option<(String, String)> = if !pinned.path.is_empty() {
            Some((pinned.path.clone(), pinned.backend.clone()))
        } else if !target.store_owner.is_empty() {
            target
                .svc
                .transcripts(&target.store_owner)
                .last()
                .map(|r| (r.path.clone(), r.backend.clone()))
        } else {
            None
        };

        if let Some((cand_path, cand_backend)) = candidate {
            let cand_roots = if !pinned.path.is_empty() {
                target.containment_roots.as_deref()
            } else {
                None
            };
            match open_regular_transcript_checked(&target.label, &cand_path, cand_roots) {
                Ok((file, info)) => {
                    return Some(OpenedTranscript {
                        file,
                        info,
                        path: cand_path,
                        backend: cand_backend,
                    });
                }
                Err(OpenTranscriptError::Refused(msg)) => {
                    conn.send_error_and_close("refused", msg);
                    return None;
                }
                Err(OpenTranscriptError::NotFound(_)) => {
                    // M1: re-check parent containment while waiting so a
                    // directory swapped for a symlink fails closed immediately.
                    if let Some(roots) = cand_roots
                        && let Err(SessionResolveError::Refused(m)) =
                            verify_missing_parent_containment(&cand_path, roots, &target.label)
                    {
                        conn.send_error_and_close("refused", m);
                        return None;
                    }
                    let live = target.resolve_live_status(
                        LiveStatusQuery {
                            allow_provisional,
                            replaced: false,
                            path: &cand_path,
                            harness: &cand_backend,
                            aux_path: None,
                            mtime: agent_bus::Time::zero(),
                        },
                        bus_wake,
                    );
                    if live.is_ended {
                        let reason = if live.end_reason.is_empty() {
                            "ended".to_string()
                        } else {
                            live.end_reason
                        };
                        conn.send_terminal_and_close(TranscriptStreamFrame::End(
                            TranscriptStreamEnd { reason },
                        ));
                        return None;
                    }
                    let tpath = Path::new(&cand_path);
                    let pdir = tpath.parent().unwrap_or_else(|| Path::new("/"));
                    let watch_key = tpath.as_os_str().to_os_string();
                    match wait.ensure_watch(pdir, tpath.file_name(), watch_key, conn, target) {
                        WatchArmOutcome::ArmedNeedsRecheck => continue,
                        WatchArmOutcome::Closed => return None,
                        WatchArmOutcome::AlreadyArmed => {}
                    }
                }
                Err(OpenTranscriptError::Io(msg)) => {
                    conn.send_error_and_close(
                        "io",
                        sanitize_remote_internal(target.is_remote, &target.label, msg),
                    );
                    return None;
                }
            }
        } else {
            if start_from >= 0 {
                conn.send_error_and_close(
                    "bad_request",
                    format!("{} has no transcript yet; start from -1", target.label),
                );
                return None;
            }
            let live = target.resolve_live_status(
                LiveStatusQuery {
                    allow_provisional,
                    replaced: false,
                    path: "",
                    harness: &pinned.backend,
                    aux_path: None,
                    mtime: agent_bus::Time::zero(),
                },
                bus_wake,
            );
            if live.is_ended {
                let reason = if live.end_reason.is_empty() {
                    "ended".to_string()
                } else {
                    live.end_reason
                };
                conn.send_terminal_and_close(TranscriptStreamFrame::End(TranscriptStreamEnd {
                    reason,
                }));
                return None;
            }
            if let Some(ref lp) = transcripts_list_path {
                let list_path_ref = Path::new(lp);
                let list_dir = list_path_ref.parent().unwrap_or_else(|| Path::new("."));
                let list_name = list_path_ref.file_name();
                let watch_key = OsString::from(lp);
                match wait.ensure_watch(list_dir, list_name, watch_key, conn, target) {
                    WatchArmOutcome::ArmedNeedsRecheck => continue,
                    WatchArmOutcome::Closed => return None,
                    WatchArmOutcome::AlreadyArmed => {}
                }
            } else {
                conn.send_error_and_close(
                    "not_found",
                    format!("{} has no transcript yet", target.label),
                );
                return None;
            }
        }

        if !wait.park_until_wake(
            conn,
            bus_wake,
            #[cfg(test)]
            hooks,
        ) {
            return None;
        }
    }
}

fn await_agent_transcript(
    conn: &mut StreamConn,
    target: &TargetContext,
    bus_wake: &BusWakeState,
    start_from: i64,
    #[cfg(test)] hooks: &TailerTestHooks,
) -> Option<OpenedTranscript> {
    let transcripts_list_path = target.svc.config().transcripts_path(&target.store_owner);
    let list_path_ref = Path::new(&transcripts_list_path);
    let list_dir = list_path_ref.parent().unwrap_or_else(|| Path::new("."));
    let list_name = list_path_ref.file_name();
    let mut wait = PendingFileWait::default();

    loop {
        if conn.is_stopped() {
            return None;
        }
        let refs = target.svc.transcripts(&target.store_owner);
        if let Some(tref) = refs.last().cloned() {
            match open_regular_transcript_checked(&target.label, &tref.path, None) {
                Ok((file, info)) => {
                    return Some(OpenedTranscript {
                        file,
                        info,
                        path: tref.path,
                        backend: tref.backend,
                    });
                }
                Err(OpenTranscriptError::NotFound(_)) => {
                    if send_end_if_agent_ended(conn, target, bus_wake) {
                        return None;
                    }
                    let tpath = Path::new(&tref.path);
                    let pdir = tpath.parent().unwrap_or_else(|| Path::new("/"));
                    let watch_key = tpath.as_os_str().to_os_string();
                    match wait.ensure_watch(pdir, tpath.file_name(), watch_key, conn, target) {
                        WatchArmOutcome::ArmedNeedsRecheck => continue,
                        WatchArmOutcome::Closed => return None,
                        WatchArmOutcome::AlreadyArmed => {}
                    }
                }
                Err(OpenTranscriptError::Refused(msg)) => {
                    conn.send_error_and_close("refused", msg);
                    return None;
                }
                Err(OpenTranscriptError::Io(msg)) => {
                    conn.send_error_and_close(
                        "io",
                        sanitize_remote_internal(target.is_remote, &target.label, msg),
                    );
                    return None;
                }
            }
        } else {
            if start_from >= 0 {
                conn.send_error_and_close(
                    "bad_request",
                    format!("{} has no transcript yet; start from -1", target.label),
                );
                return None;
            }
            if send_end_if_agent_ended(conn, target, bus_wake) {
                return None;
            }
            let watch_key = OsString::from(&transcripts_list_path);
            match wait.ensure_watch(list_dir, list_name, watch_key, conn, target) {
                WatchArmOutcome::ArmedNeedsRecheck => continue,
                WatchArmOutcome::Closed => return None,
                WatchArmOutcome::AlreadyArmed => {}
            }
        }

        if !wait.park_until_wake(
            conn,
            bus_wake,
            #[cfg(test)]
            hooks,
        ) {
            return None;
        }
    }
}

fn send_end_if_agent_ended(
    conn: &mut StreamConn,
    target: &TargetContext,
    bus_wake: &BusWakeState,
) -> bool {
    let (_, end_reason, _, _, is_ended) = store_agent_status(&target.svc, &target.store_owner);
    if is_ended
        || bus_wake.status_ended.load(Ordering::SeqCst)
        || bus_wake.lifecycle_removed.load(Ordering::SeqCst)
    {
        let reason = if bus_wake.lifecycle_removed.load(Ordering::SeqCst) {
            "removed".to_string()
        } else if end_reason.is_empty() {
            "ended".to_string()
        } else {
            end_reason
        };
        conn.send_terminal_and_close(TranscriptStreamFrame::End(TranscriptStreamEnd { reason }));
        return true;
    }
    false
}
