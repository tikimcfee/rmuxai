//! Phase 2 parser bootstrap for live transcript tailers: bounded tail-window
//! initialization, warm `OP_TRANSCRIPT` checkpoint handoff, and forward
//! cold-start validation + watcher arming.

use std::collections::VecDeque;
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::Ordering;

use agent_bus::{TRANSCRIPT_OFFSET_NONE, TranscriptStreamFrame};
use agent_discovery as discovery;
use agent_store::Time;
use agent_transcript::{self as transcript, Finals, Parser, Reader, TurnRef};
use jiff::Timestamp;

use super::super::transcript::{
    DEFAULT_STREAM_TAIL_BYTES, PendingProvisional, ProvisionalCursor, check_line_start_with,
    check_parseable, read_tail_window, sanitize_remote_internal, take_checkpoint_for_follow,
};
#[cfg(test)]
use super::TailerTestHooks;
use super::io::StreamConn;
use super::startup::{OpenedTranscript, ValidatedStart};
use super::status::{TargetContext, refresh_head_tail};
use super::watcher::TranscriptFileWatcher;

pub(super) struct BootstrapEnv<'a> {
    pub(super) target: &'a TargetContext,
    pub(super) opened: &'a OpenedTranscript,
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) end: i64,
    pub(super) session_gen: &'a str,
    pub(super) reader: &'a dyn Reader,
    pub(super) aux_path: Option<&'a Path>,
    pub(super) start: &'a ValidatedStart,
    pub(super) allow_provisional: bool,
    pub(super) event_cap: usize,
    pub(super) max_line_bytes: usize,
}

pub(super) struct BootstrapState {
    pub(super) watcher: TranscriptFileWatcher,
    pub(super) parser: Parser,
    pub(super) finals: Finals,
    pub(super) turn: Option<TurnRef>,
    pub(super) turn_at: Option<Timestamp>,
    pub(super) stop_at: Time,
    pub(super) active_pending: Option<(String, String, PendingProvisional)>,
    pub(super) off: i64,
    pub(super) origin_at: i64,
    pub(super) head_sample: Vec<u8>,
    pub(super) tail_sample: Vec<u8>,
    pub(super) tail_end_at: i64,
    pub(super) seeded_cursor: bool,
    pub(super) reader_prov: Option<ProvisionalCursor>,
    pub(super) initial_tail: VecDeque<TranscriptStreamFrame>,
    pub(super) opening_first_at: i64,
    pub(super) opening_has_earlier: bool,
}

pub(super) fn bootstrap_tail(
    conn: &mut StreamConn,
    env: &BootstrapEnv<'_>,
) -> Option<BootstrapState> {
    let BootstrapEnv {
        target,
        opened,
        end,
        reader,
        aux_path,
        start,
        event_cap,
        max_line_bytes,
        ..
    } = *env;
    // Arm the file watcher BEFORE reading the tail window so no append or
    // switch between `read_tail_window` and the live loop can slip past.
    let watcher =
        match TranscriptFileWatcher::watch_file(Path::new(&opened.path), &opened.file, aux_path) {
            Ok(w) => w,
            Err(e) => {
                conn.send_watcher_error_and_close(&target.label, &e, target.is_remote);
                return None;
            }
        };
    let tail_budget = if start.max_bytes == 0 {
        DEFAULT_STREAM_TAIL_BYTES.min(event_cap)
    } else {
        start.max_bytes.min(event_cap)
    };
    let tw = match read_tail_window(
        &opened.file,
        end,
        TRANSCRIPT_OFFSET_NONE,
        reader,
        &opened.path,
        &target.label,
        &start.shape,
        tail_budget,
        tail_budget,
        max_line_bytes,
        None,
    ) {
        Ok(tw) => tw,
        Err(e) => {
            let msg = format!("{e:#}");
            let (code, message) = if msg.contains("not parseable") {
                ("bad_request", msg)
            } else {
                (
                    "io",
                    sanitize_remote_internal(target.is_remote, &target.label, msg),
                )
            };
            conn.send_error_and_close(code, message);
            return None;
        }
    };
    let mut head_sample = Vec::new();
    let mut tail_sample = Vec::new();
    let mut tail_end_at = tw.origin_at;
    refresh_head_tail(
        &opened.file,
        tw.origin_at,
        tw.parser.pos().at,
        &mut head_sample,
        &mut tail_sample,
        &mut tail_end_at,
    );
    let mut initial_tail = VecDeque::new();
    for line in tw.committed {
        for ev in line.events {
            if let serde_json::Value::Object(map) = ev.val {
                initial_tail.push_back(TranscriptStreamFrame::Event(map));
            }
        }
    }
    let off = tw.parser.pos().at;
    Some(BootstrapState {
        watcher,
        parser: tw.parser,
        finals: tw.finals,
        turn: tw.turn,
        turn_at: tw.turn_at,
        stop_at: Time::zero(),
        active_pending: None,
        off,
        origin_at: tw.origin_at,
        head_sample,
        tail_sample,
        tail_end_at,
        seeded_cursor: true,
        reader_prov: None,
        initial_tail,
        opening_first_at: tw.first_at,
        opening_has_earlier: tw.has_earlier,
    })
}

pub(super) fn bootstrap_forward(
    conn: &mut StreamConn,
    env: &BootstrapEnv<'_>,
    #[cfg(test)] hooks: &TailerTestHooks,
) -> Option<BootstrapState> {
    let BootstrapEnv {
        target,
        opened,
        dev,
        ino,
        end,
        session_gen,
        reader,
        aux_path,
        start,
        allow_provisional,
        ..
    } = *env;
    let effective_origin = if start.from >= 0 && start.req_origin > 0 {
        if start.req_origin > start.from {
            conn.send_error_and_close(
                "bad_request",
                "transcript stream's session_token origin is past from",
            );
            return None;
        }
        if let Err(e) = check_line_start_with(
            &opened.file,
            start.req_origin,
            end,
            "session_token origin",
            None,
        ) {
            if !start.req_gen.is_empty() && e.downcast_ref::<std::io::Error>().is_none() {
                let frame = target.quick_switch_frame(
                    &opened.path,
                    &opened.backend,
                    Some(session_gen.to_string()),
                );
                conn.send_terminal_and_close(frame);
                return None;
            }
            conn.send_error_and_close("bad_request", format!("{e:#}"));
            return None;
        }
        start.req_origin
    } else {
        0
    };

    if let Err(e) = check_line_start_with(&opened.file, start.from, end, "from", None) {
        // If the caller holds a matching `session_token` and the cursor is
        // no longer a valid line boundary (in-place truncate/rewrite or
        // mid-line oversized-tail resume), report `session_changed` so the
        // follower restarts cleanly.
        if !start.req_gen.is_empty() && e.downcast_ref::<std::io::Error>().is_none() {
            let frame = target.quick_switch_frame(
                &opened.path,
                &opened.backend,
                Some(session_gen.to_string()),
            );
            conn.send_terminal_and_close(frame);
            return None;
        }
        conn.send_error_and_close("bad_request", format!("{e:#}"));
        return None;
    }
    if effective_origin == 0
        && let Err(e) = check_parseable(&opened.file, end)
    {
        conn.send_error_and_close(
            "bad_request",
            format!("{}'s transcript is not parseable: {e:#}", target.label),
        );
        return None;
    }

    // Arm the file watcher BEFORE reading so no append or `/clear` switch can
    // slip past catch-up. Fail loudly on watcher setup errors (L2).
    let watcher =
        match TranscriptFileWatcher::watch_file(Path::new(&opened.path), &opened.file, aux_path) {
            Ok(w) => w,
            Err(e) => {
                conn.send_watcher_error_and_close(&target.label, &e, target.is_remote);
                return None;
            }
        };

    let reader_prov =
        if start.from >= 0 && allow_provisional && reader.harness() == discovery::HARNESS_CLAUDE {
            start.req_prov.clone()
        } else {
            None
        };

    // Reuse a warm `OP_TRANSCRIPT` checkpoint whenever the caller resumes
    // on a whole-line boundary (`from_seq < 0`) OR at/after the last
    // emitted `seq` of the checkpointed line (`from_seq >= last_line_seq`);
    // true mid-line `(at, seq)` resumes fall back to a clean re-parse.
    let checkpoint = if start.from >= 0 {
        take_checkpoint_for_follow(
            dev,
            ino,
            effective_origin,
            start.from,
            start.from_seq,
            start.talk,
            start.results,
            &reader_prov,
            &opened.file,
            end,
        )
    } else {
        None
    };
    Some(match checkpoint {
        Some(cp) => {
            #[cfg(test)]
            if let Some(ref hit) = hooks.used_checkpoint {
                hit.store(true, Ordering::SeqCst);
            }
            let after = cp.after_pos_at;
            BootstrapState {
                watcher,
                parser: cp.parser,
                finals: cp.finals,
                turn: cp.turn,
                turn_at: cp.turn_at,
                stop_at: cp.stop_at,
                active_pending: cp.active_pending,
                off: after,
                origin_at: cp.origin_at,
                head_sample: cp.head,
                tail_sample: cp.tail,
                tail_end_at: after,
                seeded_cursor: true,
                reader_prov,
                initial_tail: VecDeque::new(),
                opening_first_at: TRANSCRIPT_OFFSET_NONE,
                opening_has_earlier: false,
            }
        }
        None => {
            let mut popts = transcript::file_options(reader.harness(), &opened.path);
            popts.requests = false;
            popts.slim_rewind = true;
            popts.start_at = effective_origin;
            BootstrapState {
                watcher,
                parser: reader.new_parser(popts),
                finals: Finals::new(),
                turn: None,
                turn_at: None,
                stop_at: Time::zero(),
                active_pending: None,
                off: effective_origin,
                origin_at: effective_origin,
                head_sample: Vec::new(),
                tail_sample: Vec::new(),
                tail_end_at: effective_origin,
                seeded_cursor: false,
                reader_prov,
                initial_tail: VecDeque::new(),
                opening_first_at: TRANSCRIPT_OFFSET_NONE,
                opening_has_earlier: false,
            }
        }
    })
}
