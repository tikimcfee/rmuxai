//! Phase 2 live event-driven transcript tailer: bootstrap (tail window,
//! warm checkpoint handoff, or forward parse), opening session emission,
//! append/rewrite/switch detection, provisional replies, and backpressured
//! `poll(2)` loop.

use std::collections::VecDeque;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(test)]
use std::sync::atomic::Ordering;

use agent_base::gostd::os::errno_text;
use agent_bus::{
    Conn, MAX_TRANSCRIPT_REPLY, TRANSCRIPT_OFFSET_NONE, TranscriptParentSession, TranscriptSession,
    TranscriptStreamEnd, TranscriptStreamFrame, TranscriptStreamSession,
    TranscriptStreamSessionChanged,
};
use agent_discovery as discovery;
use agent_service::AgentService;
use agent_store::Time;
use agent_transcript::{self as transcript, Finals, Parser, Reader, TurnRef};
use jiff::Timestamp;

use super::super::root::CtxShare;
use super::super::transcript::{
    BoundedLineScanner, PendingProvisional, ProvisionalCursor, RPC_WRAPPER_RESERVE, ScannedLine,
    Shape, abandon_suffix_start, build_transcript_session_with_indexed, event_to_bounded_map,
    format_session_token_at, make_session_gen, merge_and_track_turn, omitted_raw_line_marker,
    provisional_event_for_store, read_at_full, same_path, sanitize_remote_internal,
    seed_provisional_cursor_at, shape_parsed_event, should_skip_event, time_to_unix_nanos,
};
use super::TailerInit;
#[cfg(test)]
use super::TailerTestHooks;
use super::bootstrap::{BootstrapEnv, bootstrap_forward, bootstrap_tail};
use super::io::{FlushStatus, OUT_HIGH_WATER, PollWake, StreamConn};
use super::startup::{
    OpenedTranscript, ValidatedStart, await_transcript_file, read_and_validate_start,
    resolve_start_target,
};
use super::status::{
    BusWakeState, LiveStatusQuery, TargetContext, file_mtime, head_tail_mutated, refresh_head_tail,
    resolve_reader, session_dedup_key,
};
use super::watcher::TranscriptFileWatcher;

/// Inputs handed to the spawned transcript tailer worker thread.
pub(super) struct TailerParams {
    pub(super) svc_end: UnixStream,
    pub(super) stop_rd: OwnedFd,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) own_host: String,
    pub(super) init: TailerInit,
    pub(super) is_remote: bool,
    pub(super) svc: Arc<AgentService>,
    pub(super) ctx_share: Option<CtxShare>,
    pub(super) bus: Option<Conn>,
    pub(super) max_line_bytes: usize,
    #[cfg(test)]
    pub(super) hooks: TailerTestHooks,
}

/// Owns Phase 2 live tailing state for one opened transcript file.
///
/// Field drop order: `watcher` is declared BEFORE `file` so OS filesystem
/// watches are released before closing the transcript file descriptor.
struct LiveTailer<'r> {
    watcher: TranscriptFileWatcher,
    file: std::fs::File,
    path: String,
    backend: String,
    dev: u64,
    ino: u64,
    mtime: agent_bus::Time,
    session_gen: String,
    aux_path: Option<PathBuf>,
    reader: &'r dyn Reader,
    parser: Parser,
    finals: Finals,
    turn: Option<TurnRef>,
    turn_at: Option<Timestamp>,
    stop_at: Time,
    active_pending: Option<(String, String, PendingProvisional)>,
    off: i64,
    origin_at: i64,
    head_sample: Vec<u8>,
    tail_sample: Vec<u8>,
    tail_end_at: i64,
    seeded_cursor: bool,
    reader_prov: Option<ProvisionalCursor>,
    initial_tail: VecDeque<TranscriptStreamFrame>,
    last_session_key: String,
    read_buf: Vec<u8>,
    scanner: BoundedLineScanner,
    allow_provisional: bool,
    replaced: bool,
    need_disk_check: bool,
    need_rearm_watch: bool,
    shape: Shape,
    event_cap: usize,
    start_from: i64,
    start_from_seq: i64,
}

struct TailerOpenInput<'r> {
    opened: OpenedTranscript,
    reader: &'r dyn Reader,
    start: ValidatedStart,
    allow_provisional: bool,
    event_cap: usize,
    max_line_bytes: usize,
}

pub(super) fn run_transcript_tailer(params: TailerParams) {
    let mut conn = StreamConn::new(params.svc_end, params.stop_rd, params.stop);

    // 1. Read and validate the 1-line JSON `TranscriptStreamStart` frame.
    let Some(start) = read_and_validate_start(&mut conn) else {
        return;
    };

    // Resolve `TailerInit` + optional `start.session_id` pin.
    let Some((target, allow_provisional, initial_pinned_target)) = resolve_start_target(
        &mut conn,
        params.init,
        &start.session_id,
        params.svc,
        &params.ctx_share,
        params.is_remote,
    ) else {
        return;
    };

    let event_cap = MAX_TRANSCRIPT_REPLY.saturating_sub(RPC_WRAPPER_RESERVE);

    // 2. Arm bus status + lifecycle + session wake subscriptions BEFORE
    //    inspecting store or opening the transcript file so no Stop hook,
    //    transcript switch, SessionEnd, or agent-end transition can race setup.
    let Ok(bus_wake) = BusWakeState::arm(params.bus.as_ref(), &params.own_host, &target) else {
        return;
    };

    // 3. Phase 1: Wait event-driven until the target has a regular transcript
    //    file on disk (or ends before writing one).
    let Some(opened) = await_transcript_file(
        &mut conn,
        &target,
        &bus_wake,
        allow_provisional,
        start.from,
        initial_pinned_target,
        #[cfg(test)]
        &params.hooks,
    ) else {
        return;
    };

    // 4. Phase 2: Open validation, `session_changed` check, FS watcher setup.
    let end = opened.info.len() as i64;
    let mut boxed_reader = None;
    let reader = match resolve_reader(
        &target.svc,
        &mut boxed_reader,
        &opened.backend,
        &opened.file,
        end,
        &target.label,
    ) {
        Ok(r) => r,
        Err(e) => {
            conn.send_error_and_close(
                "io",
                sanitize_remote_internal(target.is_remote, &target.label, format!("{e:#}")),
            );
            return;
        }
    };

    let Some(mut tailer) = LiveTailer::open(
        &mut conn,
        &target,
        &bus_wake,
        TailerOpenInput {
            opened,
            reader,
            start,
            allow_provisional,
            event_cap,
            max_line_bytes: params.max_line_bytes,
        },
        #[cfg(test)]
        &params.hooks,
    ) else {
        return;
    };

    // 5. Event-driven tail loop (zero poll intervals, zero sleeps).
    tailer.run_loop(
        &mut conn,
        &target,
        &bus_wake,
        #[cfg(test)]
        &params.hooks,
    );
}

impl<'r> LiveTailer<'r> {
    fn open(
        conn: &mut StreamConn,
        target: &TargetContext,
        bus_wake: &BusWakeState,
        input: TailerOpenInput<'r>,
        #[cfg(test)] hooks: &TailerTestHooks,
    ) -> Option<Self> {
        let TailerOpenInput {
            opened,
            reader,
            start,
            allow_provisional,
            event_cap,
            max_line_bytes,
        } = input;
        let dev = opened.info.dev();
        let ino = opened.info.ino();
        let end = opened.info.len() as i64;
        let mtime = file_mtime(&opened.info);
        let session_gen = make_session_gen(dev, ino);
        let aux_path = target.resolve_aux_path(&opened.path, reader.harness());

        // Detect transcript switch BEFORE validating `start.from` against the new file.
        if !start.req_gen.is_empty() && start.req_gen != session_gen {
            let live = target.resolve_live_status(
                LiveStatusQuery {
                    allow_provisional,
                    replaced: false,
                    path: &opened.path,
                    harness: reader.harness(),
                    aux_path: aux_path.as_deref(),
                    mtime,
                },
                bus_wake,
            );
            conn.send_terminal_and_close(TranscriptStreamFrame::SessionChanged(
                TranscriptStreamSessionChanged {
                    session: TranscriptSession {
                        session_id: target
                            .indexed_session
                            .as_ref()
                            .filter(|s| !s.session_id.is_empty())
                            .map(|s| s.session_id.clone())
                            .unwrap_or_else(|| transcript::session_id_from_path(&opened.path)),
                        harness: reader.harness().to_string(),
                        size: end,
                        mtime,
                        model: live.model,
                        status: live.status,
                        end_reason: live.end_reason,
                        status_at: live.status_at,
                        parent_session: target.indexed_session.as_ref().and_then(|s| {
                            s.parent_session.clone().map(|ps| TranscriptParentSession {
                                session_id: ps.session_id,
                                tool_id: ps.tool_id,
                            })
                        }),
                        continued_in: target
                            .indexed_session
                            .as_ref()
                            .map(|s| s.continued_in.clone())
                            .unwrap_or_default(),
                        ..TranscriptSession::default()
                    },
                    session_token: session_gen,
                    from: TRANSCRIPT_OFFSET_NONE,
                    scrubbed: true,
                },
            ));
            return None;
        }

        let boot_env = BootstrapEnv {
            target,
            opened: &opened,
            dev,
            ino,
            end,
            session_gen: &session_gen,
            reader,
            aux_path: aux_path.as_deref(),
            start: &start,
            allow_provisional,
            event_cap,
            max_line_bytes,
        };
        let boot = if start.tail {
            bootstrap_tail(conn, &boot_env)?
        } else {
            bootstrap_forward(
                conn,
                &boot_env,
                #[cfg(test)]
                hooks,
            )?
        };

        // Emit the opening `"session"` line FIRST before any `"event"` line (required
        // by `docs/EVENTS.md` and `glyph3d-rs` `AgentSession::apply_line`).
        let last_session_key = {
            let live = target.resolve_live_status(
                LiveStatusQuery {
                    allow_provisional,
                    replaced: false,
                    path: &opened.path,
                    harness: reader.harness(),
                    aux_path: aux_path.as_deref(),
                    mtime,
                },
                bus_wake,
            );
            let opening_session = build_transcript_session_with_indexed(
                &boot.parser,
                &opened.path,
                reader.harness(),
                end,
                mtime,
                &live.status,
                &live.end_reason,
                live.status_at,
                &live.model,
                target.indexed_session.as_ref(),
            );
            let tok =
                format_session_token_at(&session_gen, boot.origin_at, boot.reader_prov.as_ref());
            let key = session_dedup_key(&opening_session, &tok);
            conn.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
                session: opening_session,
                session_token: tok,
                first_at: boot.opening_first_at,
                has_earlier: boot.opening_has_earlier,
                scrubbed: true,
            }));
            key
        };

        let need_rearm_watch = boot.watcher.needs_upgrade();
        Some(Self {
            watcher: boot.watcher,
            file: opened.file,
            path: opened.path,
            backend: opened.backend,
            dev,
            ino,
            mtime,
            session_gen,
            aux_path,
            reader,
            parser: boot.parser,
            finals: boot.finals,
            turn: boot.turn,
            turn_at: boot.turn_at,
            stop_at: boot.stop_at,
            active_pending: boot.active_pending,
            off: boot.off,
            origin_at: boot.origin_at,
            head_sample: boot.head_sample,
            tail_sample: boot.tail_sample,
            tail_end_at: boot.tail_end_at,
            seeded_cursor: boot.seeded_cursor,
            reader_prov: boot.reader_prov,
            initial_tail: boot.initial_tail,
            last_session_key,
            read_buf: vec![0u8; 64 << 10],
            scanner: BoundedLineScanner::new(max_line_bytes),
            allow_provisional,
            replaced: false,
            need_disk_check: true,
            need_rearm_watch,
            shape: start.shape,
            event_cap,
            start_from: start.from,
            start_from_seq: start.from_seq,
        })
    }

    fn current_token(&self) -> String {
        let cur = if let Some((_, _, ref pend)) = self.active_pending {
            Some(ProvisionalCursor {
                pending: Some(pend.clone()),
                stop_ns: time_to_unix_nanos(self.stop_at),
            })
        } else if !self.stop_at.is_zero() {
            Some(ProvisionalCursor {
                pending: None,
                stop_ns: time_to_unix_nanos(self.stop_at),
            })
        } else {
            None
        };
        format_session_token_at(&self.session_gen, self.origin_at, cur.as_ref())
    }

    fn run_loop(
        &mut self,
        conn: &mut StreamConn,
        target: &TargetContext,
        bus_wake: &BusWakeState,
        #[cfg(test)] hooks: &TailerTestHooks,
    ) {
        #[cfg(test)]
        let mut backpressured_reported = false;

        loop {
            if conn.is_stopped() {
                return;
            }
            if matches!(conn.flush(), FlushStatus::Closed) {
                return;
            }

            // Drain initial tail-window frames under `OUT_HIGH_WATER` backpressure
            // before running live disk checks or terminal `End` emission.
            while conn.out_bytes() < OUT_HIGH_WATER {
                let Some(frame) = self.initial_tail.pop_front() else {
                    break;
                };
                conn.push_frame(&frame);
            }

            let mut more_disk_work = !self.initial_tail.is_empty();
            if self.initial_tail.is_empty()
                && self.need_disk_check
                && conn.out_bytes() < OUT_HIGH_WATER
            {
                self.need_disk_check = false;
                #[cfg(test)]
                {
                    backpressured_reported = false;
                }
                #[cfg(test)]
                if let Some(ref cycles) = hooks.disk_cycles {
                    cycles.fetch_add(1, Ordering::Relaxed);
                }

                // 5a. Check for transcript switch via store.
                if self.check_store_switch(conn, target) {
                    return;
                }

                // 5b. Check file existence, regular-file type (no symlinks),
                //     identity `(dev, ino)`, size, and head/tail integrity.
                let Some(mut cur_len) = self.stat_and_verify_file(
                    conn,
                    target,
                    format!("transcript for {} is not a regular file", target.label),
                ) else {
                    return;
                };
                if self.need_rearm_watch {
                    let Some((next_len, still_upgrade)) = self.rearm_watch(
                        conn,
                        target,
                        #[cfg(test)]
                        hooks,
                    ) else {
                        return;
                    };
                    cur_len = next_len;
                    if still_upgrade {
                        self.need_disk_check = true;
                        more_disk_work = true;
                    }
                }
                let read_to = self.parser.pos().at + self.scanner.buffered_bytes() as i64;
                if cur_len < read_to
                    || head_tail_mutated(
                        &self.file,
                        self.origin_at,
                        &self.head_sample,
                        &self.tail_sample,
                        self.tail_end_at,
                    )
                {
                    let frame = target.quick_switch_frame(
                        &self.path,
                        &self.backend,
                        Some(self.session_gen.clone()),
                    );
                    conn.send_terminal_and_close(frame);
                    return;
                }

                // 5c. Read appended bytes in 64 KiB chunks until EOF or backpressure high-water.
                if !self.read_appended_chunks(conn, target, cur_len) {
                    return;
                }

                if self.off < cur_len {
                    more_disk_work = true;
                    self.need_disk_check = true;
                } else {
                    match self.handle_eof(conn, target, bus_wake, cur_len) {
                        EofAction::Continue => {}
                        EofAction::MoreWork => {
                            more_disk_work = true;
                            self.need_disk_check = true;
                        }
                        EofAction::Done => return,
                    }
                }
            }

            if matches!(conn.flush(), FlushStatus::Closed) {
                return;
            }
            if more_disk_work && conn.out_bytes() < OUT_HIGH_WATER {
                continue;
            }

            // 6. Park strictly event-driven in `poll(2)` (timeout = -1).
            let backpressured = conn.is_backpressured();
            if backpressured {
                self.need_disk_check = true;
                #[cfg(test)]
                if !backpressured_reported {
                    backpressured_reported = true;
                    if let Some(ref cb) = hooks.on_backpressure {
                        cb();
                    }
                }
            }
            match conn.poll_live(backpressured, self.watcher.raw_fd(), bus_wake.raw_fd()) {
                PollWake::Stop => return,
                PollWake::ProtocolError => {
                    conn.send_protocol_error_and_close();
                    return;
                }
                PollWake::Continue => {}
                PollWake::Events {
                    fs_ready,
                    bus_ready,
                } => {
                    if fs_ready {
                        let (relevant, watch_dead) = self.watcher.drain();
                        if watch_dead {
                            self.need_rearm_watch = true;
                            self.need_disk_check = true;
                        } else if relevant {
                            self.need_disk_check = true;
                        }
                    }
                    if bus_ready {
                        bus_wake.drain();
                        self.need_disk_check = true;
                    }
                }
            }
        }
    }

    /// Returns `true` if a terminal switch frame was sent and the tailer must exit.
    fn check_store_switch(&mut self, conn: &mut StreamConn, target: &TargetContext) -> bool {
        if !target.store_owner.is_empty()
            && !target.is_subagent
            && let Some(latest_ref) = target.svc.transcripts(&target.store_owner).last()
            && !same_path(&latest_ref.path, &self.path)
        {
            if !target.pinned_session {
                let frame = target.quick_switch_frame(&latest_ref.path, &latest_ref.backend, None);
                conn.send_terminal_and_close(frame);
                return true;
            }
            self.replaced = true;
            self.allow_provisional = false;
        }
        false
    }

    fn stat_and_verify_file(
        &mut self,
        conn: &mut StreamConn,
        target: &TargetContext,
        non_regular_msg: String,
    ) -> Option<i64> {
        let md = match std::fs::symlink_metadata(&self.path) {
            Ok(m) if !m.file_type().is_file() => {
                conn.send_error_and_close("refused", non_regular_msg);
                return None;
            }
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                conn.send_error_and_close(
                    "not_found",
                    format!("{}'s transcript file was removed", target.label),
                );
                return None;
            }
            Err(e) => {
                conn.send_error_and_close(
                    "io",
                    sanitize_remote_internal(
                        target.is_remote,
                        &target.label,
                        format!(
                            "can't stat transcript for {}: {}",
                            target.label,
                            errno_text(&e)
                        ),
                    ),
                );
                return None;
            }
        };
        if md.dev() != self.dev || md.ino() != self.ino {
            let frame = target.quick_switch_frame(&self.path, &self.backend, None);
            conn.send_terminal_and_close(frame);
            return None;
        }
        self.mtime = file_mtime(&md);
        Some(md.len() as i64)
    }

    fn rearm_watch(
        &mut self,
        conn: &mut StreamConn,
        target: &TargetContext,
        #[cfg(test)] hooks: &TailerTestHooks,
    ) -> Option<(i64, bool)> {
        let still_needs_upgrade = match TranscriptFileWatcher::watch_file(
            Path::new(&self.path),
            &self.file,
            self.aux_path.as_deref(),
        ) {
            Ok(w) => {
                let still_upgrade = w.needs_upgrade();
                self.watcher = w;
                self.need_rearm_watch = still_upgrade;
                still_upgrade
            }
            Err(e) => {
                conn.send_watcher_error_and_close(&target.label, &e, target.is_remote);
                return None;
            }
        };
        // Re-check store transcript list and file size after arming the
        // replacement watch so no switch or write between `5a`/`5b` and
        // re-arm can slip past.
        if self.check_store_switch(conn, target) {
            return None;
        }
        // Re-verify path regular-file type, existence, `(dev, ino)`
        // identity, and size after re-arming so a replacement, removal,
        // or symlink swap across `watch_file` is caught immediately.
        let cur_len = self.stat_and_verify_file(
            conn,
            target,
            format!("{}'s transcript is not a regular file", target.label),
        )?;
        #[cfg(test)]
        if let Some(ref cb) = hooks.on_rearm {
            cb();
        }
        Some((cur_len, still_needs_upgrade))
    }

    /// Returns `false` if the tailer stopped or hit a fatal I/O error.
    fn read_appended_chunks(
        &mut self,
        conn: &mut StreamConn,
        target: &TargetContext,
        cur_len: i64,
    ) -> bool {
        while self.off < cur_len && conn.out_bytes() < OUT_HIGH_WATER {
            if conn.is_stopped() {
                return false;
            }
            let want = (self.read_buf.len() as i64).min(cur_len - self.off) as usize;
            let (n, err) = read_at_full(&self.file, &mut self.read_buf[..want], self.off as u64);
            if let Some(e) = err {
                conn.send_error_and_close(
                    "io",
                    sanitize_remote_internal(
                        target.is_remote,
                        &target.label,
                        format!(
                            "can't read transcript for {}: {}",
                            target.label,
                            errno_text(&e)
                        ),
                    ),
                );
                return false;
            }
            if n == 0 {
                break;
            }
            self.off += n as i64;

            let mut slice = &self.read_buf[..n];
            while let Some(step) = self.scanner.next_step(&mut slice) {
                match step {
                    ScannedLine::Oversized { total_bytes, .. } => {
                        let pos = self.parser.skip_raw_line(total_bytes);
                        refresh_head_tail(
                            &self.file,
                            self.origin_at,
                            self.parser.pos().at,
                            &mut self.head_sample,
                            &mut self.tail_sample,
                            &mut self.tail_end_at,
                        );
                        if !should_skip_event(self.start_from, self.start_from_seq, pos.at, pos.seq)
                        {
                            let map = omitted_raw_line_marker(
                                pos,
                                total_bytes,
                                self.turn.as_ref(),
                                self.parser.is_mid_file(),
                            );
                            conn.push_frame(&TranscriptStreamFrame::Event(map));
                        }
                    }
                    ScannedLine::Line(raw_line) => {
                        let line_start_at = self.parser.pos().at;
                        seed_provisional_cursor_at(
                            &mut self.seeded_cursor,
                            self.reader_prov.as_ref(),
                            line_start_at,
                            self.turn.as_ref(),
                            &mut self.finals,
                            &mut self.stop_at,
                            &mut self.active_pending,
                        );
                        let events = self.parser.feed(&raw_line);
                        refresh_head_tail(
                            &self.file,
                            self.origin_at,
                            self.parser.pos().at,
                            &mut self.head_sample,
                            &mut self.tail_sample,
                            &mut self.tail_end_at,
                        );
                        let abandon_suffix = abandon_suffix_start(&events);
                        for (idx, raw) in events.into_iter().enumerate() {
                            let e = merge_and_track_turn(
                                &mut self.finals,
                                raw,
                                &mut self.turn,
                                &mut self.turn_at,
                            );
                            if should_skip_event(self.start_from, self.start_from_seq, e.at, e.seq)
                            {
                                continue;
                            }
                            if let Some(ev) =
                                shape_parsed_event(e, idx, abandon_suffix, &self.shape)
                            {
                                let map = event_to_bounded_map(ev, self.event_cap);
                                conn.push_frame(&TranscriptStreamFrame::Event(map));
                            }
                        }
                    }
                }
            }
        }
        true
    }

    fn handle_eof(
        &mut self,
        conn: &mut StreamConn,
        target: &TargetContext,
        bus_wake: &BusWakeState,
        cur_len: i64,
    ) -> EofAction {
        // Reached current EOF: apply deferred idle cursor seeding and
        // clear `active_pending` once confirmed.
        seed_provisional_cursor_at(
            &mut self.seeded_cursor,
            self.reader_prov.as_ref(),
            self.parser.pos().at,
            self.turn.as_ref(),
            &mut self.finals,
            &mut self.stop_at,
            &mut self.active_pending,
        );
        if let Some((ref pid, ref id, _)) = self.active_pending
            && !self.finals.has_waiting(pid, id)
        {
            self.active_pending = None;
        }

        // Check Claude Stop-hook provisional reply (emits event FIRST,
        // then updated session with new HMAC `session_token` IMMEDIATELY AFTER).
        if self.allow_provisional
            && !target.store_owner.is_empty()
            && !self.replaced
            && self.reader.harness() == discovery::HARNESS_CLAUDE
            && let Some((prov, raw_text, prompt_id, updated_at)) = provisional_event_for_store(
                target.svc.storage(),
                &target.store_owner,
                &self.path,
                &mut self.finals,
                &self.parser,
                self.turn.as_ref(),
                self.turn_at,
                &mut self.stop_at,
            )
        {
            let prov_id = prov.id.clone();
            let prov_pos_at = prov.at;
            let n = transcript::final_id_index(&prov_id).unwrap_or(0);
            let text_hash = transcript::provisional_text_hash(&raw_text);
            self.active_pending = Some((
                prompt_id,
                prov_id,
                PendingProvisional {
                    pos_at: prov_pos_at,
                    n,
                    text_hash,
                },
            ));
            self.stop_at = updated_at;
            if let Some(shaped) = self.shape.apply(prov) {
                let map = event_to_bounded_map(shaped, self.event_cap);
                conn.push_frame(&TranscriptStreamFrame::Event(map));
            }
        }

        // Emit updated `"session"` frame whenever session metadata or
        // `session_token` changed.
        let live = target.resolve_live_status(
            LiveStatusQuery {
                allow_provisional: self.allow_provisional,
                replaced: self.replaced,
                path: &self.path,
                harness: self.reader.harness(),
                aux_path: self.aux_path.as_deref(),
                mtime: self.mtime,
            },
            bus_wake,
        );
        let cur_session = build_transcript_session_with_indexed(
            &self.parser,
            &self.path,
            self.reader.harness(),
            cur_len,
            self.mtime,
            &live.status,
            &live.end_reason,
            live.status_at,
            &live.model,
            target.indexed_session.as_ref(),
        );
        let tok = self.current_token();
        let key = session_dedup_key(&cur_session, &tok);
        if key != self.last_session_key {
            self.last_session_key = key;
            conn.push_frame(&TranscriptStreamFrame::Session(TranscriptStreamSession {
                session: cur_session,
                session_token: tok,
                first_at: TRANSCRIPT_OFFSET_NONE,
                has_earlier: false,
                scrubbed: true,
            }));
        }

        // If the session/agent ended, was removed, or was replaced,
        // double-check file length once so a concurrent final write is
        // never clipped, then emit explicit `{"type":"end"}` and flush
        // cleanly to EOF (`FIN`).
        if live.is_ended {
            let grew = std::fs::symlink_metadata(&self.path).is_ok_and(|m| {
                m.file_type().is_file()
                    && m.dev() == self.dev
                    && m.ino() == self.ino
                    && m.len() as i64 > self.off
            });
            if grew {
                return EofAction::MoreWork;
            }
            conn.send_terminal_and_close(TranscriptStreamFrame::End(TranscriptStreamEnd {
                reason: live.end_reason,
            }));
            return EofAction::Done;
        }
        EofAction::Continue
    }
}

enum EofAction {
    Continue,
    MoreWork,
    Done,
}
