//! Forward paging path for `OP_TRANSCRIPT`: mid-file `@origin` and `from`
//! validation, parser checkpoint reuse, Claude `--until` rewind scanning,
//! provisional reply attachment, and checkpoint persistence.

use std::collections::HashSet;

use agent_base::gostd::os::errno_text;
use agent_bus::{TRANSCRIPT_OFFSET_NONE, TranscriptRequest, TranscriptResponse};
use agent_discovery as discovery;
use agent_store::Time;
use agent_transcript::{self as transcript, Finals};

use super::open_meta::sanitize_remote_internal;
use super::paging::{
    BufferedEvent, BufferedLine, LineFit, PageFinalizeArgs, PagePacker, RewindWindowBuffer,
    empty_transcript_envelope, finalize_transcript_page, omitted_raw_line,
};
use super::resolve::{check_line_start_with, check_parseable, read_at_full};
use super::serve::{
    CheckpointSaveState, ProvisionalOutcome, ProvisionalProbe, ServeMetrics, ServeSessionContext,
};
use super::shape::{
    abandon_suffix_start, merge_and_track_turn, seed_provisional_cursor_at, shape_parsed_event,
    should_skip_event,
};
use super::tail::{BoundedLineScanner, ScannedLine};
use super::token::{
    CheckpointKey, ProvisionalCursor, format_session_token_at, take_checkpoint, time_to_unix_nanos,
};

impl ServeSessionContext<'_> {
    /// Forward paging path: validates optional `@<origin_hex>` from a prior tail
    /// token so forward polls after a tail open never re-read before `origin_at`.
    /// When the caller holds a valid `session_token`, an invalidated offset
    /// (in-place truncation, rewrite, or mid-line oversized-tail resume) returns
    /// typed `session_changed: true` so the caller restarts cleanly.
    pub(super) fn serve_forward(
        &self,
        req: &TranscriptRequest,
        req_gen: &str,
        req_origin: i64,
        req_prov: Option<ProvisionalCursor>,
    ) -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
        let effective_origin = if req.from >= 0 && req_origin > 0 {
            if req_origin > req.from {
                anyhow::bail!("transcript request's session_token origin is past from");
            }
            if let Err(e) = check_line_start_with(
                &self.file,
                req_origin,
                self.end,
                "session_token origin",
                Some(self.c),
            ) {
                if self.c.err().is_none()
                    && !req_gen.is_empty()
                    && e.downcast_ref::<std::io::Error>().is_none()
                {
                    return self.build_session_changed();
                }
                return Err(e);
            }
            req_origin
        } else {
            0
        };

        if let Err(e) = check_line_start_with(&self.file, req.from, self.end, "from", Some(self.c))
        {
            if self.c.err().is_none()
                && !req_gen.is_empty()
                && e.downcast_ref::<std::io::Error>().is_none()
            {
                return self.build_session_changed();
            }
            return Err(e);
        }
        if effective_origin == 0 {
            check_parseable(&self.file, self.end).map_err(|e| {
                anyhow::anyhow!("{}'s transcript is not parseable: {e:#}", self.target.label)
            })?;
        }

        // Only Claude transcripts support prompt rewinds (`docs/EVENTS.md`); agy and
        // Kimi `until` windows stop as soon as `p.pos().at >= req.until`.
        let needs_rewind_scan = req.until >= 0 && self.reader.harness() == discovery::HARNESS_CLAUDE;
        // A reader restarting from `-1` drops its old provisional state.
        let reader_prov = if req.from >= 0
            && self.target.allow_provisional
            && self.reader.harness() == discovery::HARNESS_CLAUDE
        {
            req_prov
        } else {
            None
        };
        let use_checkpoint = !req.requests && req.until < 0 && req.from >= 0;
        let checkpoint = if use_checkpoint {
            let key = CheckpointKey {
                dev: self.dev,
                ino: self.ino,
                origin_at: effective_origin,
                from: req.from,
                talk: self.talk,
                results: self.results,
                max_bytes: self.max_bytes,
                prov: reader_prov.clone(),
            };
            take_checkpoint(self.checkpoints, &key, req.from_seq, &self.file, self.end)
        } else {
            None
        };

        let used_checkpoint = checkpoint.is_some();
        let prev_cp_last_line_seq = checkpoint.as_ref().and_then(|cp| cp.last_line_seq);
        let (
            mut p,
            mut finals,
            mut turn,
            mut turn_at,
            mut stop_at,
            mut active_pending,
            mut off,
            initial_overflow,
        ) = match checkpoint {
            Some(cp) => (
                cp.parser,
                cp.finals,
                cp.turn,
                cp.turn_at,
                cp.stop_at,
                cp.active_pending,
                cp.after_pos_at,
                cp.overflow_line,
            ),
            None => {
                let mut popts = transcript::file_options(self.reader.harness(), &self.target.path);
                popts.requests = false;
                popts.slim_rewind = true;
                popts.start_at = effective_origin;
                (
                    self.reader.new_parser(popts),
                    Finals::new(),
                    None,
                    None,
                    Time::zero(),
                    None,
                    effective_origin,
                    None,
                )
            }
        };

        let mut seeded_cursor = used_checkpoint;
        let mut seeded_from_caller = false;

        // Measure initial empty response envelope to derive our working event budget.
        // Final exact verification after parsing re-checks against `max_bytes` with
        // the exact outgoing session_token and session metadata.
        let probe_token =
            format_session_token_at(&self.session_gen, effective_origin, reader_prov.as_ref());
        let initial_envelope = empty_transcript_envelope(
            &self.target.response_agent,
            self.build_session(&p),
            req.from,
            self.end,
            &probe_token,
        )?;
        if initial_envelope > self.max_bytes {
            anyhow::bail!(
                "transcript request's max_bytes ({}) is too small for the response envelope ({initial_envelope} bytes)",
                self.max_bytes
            );
        }
        let working_event_budget = self.max_bytes.saturating_sub(initial_envelope);

        let mut packer = PagePacker::new(working_event_budget);
        let mut truncated = false;
        let mut stopped_early = false;
        let mut next_overflow_line: Option<BufferedLine> = None;
        let mut bytes_read: u64 = 0;

        let mut dead: Option<HashSet<String>> = needs_rewind_scan.then(HashSet::new);
        let mut rewind_window = RewindWindowBuffer::default();

        if let Some(ov) = initial_overflow {
            match packer.commit_line(ov, self.c)? {
                LineFit::Committed => {}
                LineFit::Overflow(bline) => {
                    truncated = true;
                    stopped_early = true;
                    next_overflow_line = Some(bline);
                }
            }
        }

        let mut buf = vec![0u8; 64 << 10];
        let mut scanner = BoundedLineScanner::new(self.max_line_bytes);

        let accept_line = |bline: BufferedLine,
                           rewind_window: &mut RewindWindowBuffer,
                           packer: &mut PagePacker,
                           stopped_early: &mut bool,
                           truncated: &mut bool,
                           next_overflow_line: &mut Option<BufferedLine>|
         -> anyhow::Result<()> {
            if needs_rewind_scan {
                rewind_window.push(bline, self.max_bytes);
            } else {
                match packer.commit_line(bline, self.c)? {
                    LineFit::Committed => {}
                    LineFit::Overflow(ov) => {
                        *truncated = true;
                        *stopped_early = true;
                        *next_overflow_line = Some(ov);
                    }
                }
            }
            Ok(())
        };

        while off < self.end && !stopped_early {
            if let Some(err) = self.c.err() {
                return Err(err.into());
            }
            if req.until >= 0
                && !needs_rewind_scan
                && !scanner.is_discarding()
                && p.pos().at >= req.until
            {
                break;
            }
            let want = (buf.len() as i64).min(self.end - off) as usize;
            let (n, err) = read_at_full(&self.file, &mut buf[..want], off as u64);
            if let Some(e) = err {
                let msg = format!(
                    "can't read transcript for {}: {}",
                    self.target.label,
                    errno_text(&e)
                );
                anyhow::bail!(
                    "{}",
                    sanitize_remote_internal(self.is_remote, &self.target.label, msg)
                );
            }
            if n == 0 {
                break;
            }
            off += n as i64;
            bytes_read += n as u64;

            let mut slice = &buf[..n];
            while !slice.is_empty() && !stopped_early {
                if let Some(err) = self.c.err() {
                    return Err(err.into());
                }
                if req.until >= 0
                    && !needs_rewind_scan
                    && !scanner.is_discarding()
                    && p.pos().at >= req.until
                {
                    break;
                }
                let Some(step) = scanner.next_step(&mut slice) else {
                    break;
                };
                match step {
                    ScannedLine::Oversized { total_bytes, .. } => {
                        let pos = p.skip_raw_line(total_bytes);
                        let in_window = !should_skip_event(req.from, req.from_seq, pos.at, pos.seq)
                            && (req.until < 0 || pos.at < req.until);
                        if in_window && !(needs_rewind_scan && rewind_window.overflowed) {
                            let bline =
                                omitted_raw_line(pos, total_bytes, turn.as_ref(), p.is_mid_file());
                            accept_line(
                                bline,
                                &mut rewind_window,
                                &mut packer,
                                &mut stopped_early,
                                &mut truncated,
                                &mut next_overflow_line,
                            )?;
                        }
                    }
                    ScannedLine::Line(raw_line) => {
                        let line_start_at = p.pos().at;
                        if seed_provisional_cursor_at(
                            &mut seeded_cursor,
                            reader_prov.as_ref(),
                            line_start_at,
                            turn.as_ref(),
                            &mut finals,
                            &mut stop_at,
                            &mut active_pending,
                        ) {
                            seeded_from_caller = true;
                        }

                        let events = p.feed(&raw_line);
                        let abandon_suffix = abandon_suffix_start(&events);

                        let mut line_events: Vec<BufferedEvent> = Vec::new();
                        let mut saw_in_window_event = false;
                        for (idx, raw) in events.into_iter().enumerate() {
                            let e = merge_and_track_turn(&mut finals, raw, &mut turn, &mut turn_at);
                            if e.abandoned
                                && let Some(d) = &mut dead
                            {
                                d.insert(e.id.clone());
                            }
                            if should_skip_event(req.from, req.from_seq, e.at, e.seq)
                                || (req.until >= 0 && e.at >= req.until)
                            {
                                continue;
                            }
                            saw_in_window_event = true;
                            // Skip shaping and serializing once the window buffer
                            // already guarantees truncation; rewind scanning still
                            // collects `dead` IDs above.
                            if needs_rewind_scan && rewind_window.overflowed {
                                continue;
                            }
                            if let Some(ev) =
                                shape_parsed_event(e, idx, abandon_suffix, &self.shape)
                            {
                                line_events.push(BufferedEvent::from_event(ev, self.max_bytes)?);
                            }
                        }

                        if saw_in_window_event && !(needs_rewind_scan && rewind_window.overflowed) {
                            accept_line(
                                BufferedLine {
                                    at: line_start_at,
                                    events: line_events,
                                },
                                &mut rewind_window,
                                &mut packer,
                                &mut stopped_early,
                                &mut truncated,
                                &mut next_overflow_line,
                            )?;
                        }
                    }
                }
            }
        }

        // For Claude `until` windows, apply `dead` (branches abandoned after `until`)
        // now that we've scanned to EOF, then pack lines against the page budget.
        if needs_rewind_scan {
            let dead = dead.unwrap_or_default();
            for mut line in rewind_window.lines {
                for ev in &mut line.events {
                    if dead.contains(ev.id()) {
                        ev.mark_abandoned()?;
                    }
                }
                if matches!(packer.commit_line(line, self.c)?, LineFit::Overflow(_)) {
                    truncated = true;
                    break;
                }
            }
            if !truncated && rewind_window.overflowed {
                truncated = true;
            }
        }

        // On cache-miss polls that ended at EOF with no new lines after `from`,
        // apply this reader's provisional cursor at `p.pos().at` so `stop_at`
        // prevents re-emitting an already-served provisional reply.
        if !stopped_early
            && req.until < 0
            && seed_provisional_cursor_at(
                &mut seeded_cursor,
                reader_prov.as_ref(),
                p.pos().at,
                turn.as_ref(),
                &mut finals,
                &mut stop_at,
                &mut active_pending,
            )
        {
            seeded_from_caller = true;
        }

        // Clear `active_pending` once `finals.merge` confirmed its copy on this page.
        if let Some((ref pid, ref id, _)) = active_pending
            && !finals.has_waiting(pid, id)
        {
            active_pending = None;
        }

        let base_prov = if let Some((_, _, ref pend)) = active_pending {
            Some(ProvisionalCursor {
                pending: Some(pend.clone()),
                stop_ns: time_to_unix_nanos(stop_at),
            })
        } else if !stop_at.is_zero() {
            Some(ProvisionalCursor {
                pending: None,
                stop_ns: time_to_unix_nanos(stop_at),
            })
        } else {
            None
        };
        let base_token =
            format_session_token_at(&self.session_gen, effective_origin, base_prov.as_ref());

        // Include Claude Stop-hook provisional reply at EOF when reading without `until`.
        let (provisional_ev, pending_provisional, prov_token) = if req.until < 0 && !truncated {
            match self.try_prepare_provisional(ProvisionalProbe {
                parser: &p,
                finals: &finals,
                turn: turn.as_ref(),
                turn_at,
                stop_at,
                origin_at: effective_origin,
                committed_event_count: packer.committed_event_count,
                used_event_bytes: packer.used_event_bytes,
                working_event_budget,
            })? {
                ProvisionalOutcome::Prepared(prep) => {
                    (Some(prep.event), Some(prep.commit), Some(prep.token))
                }
                ProvisionalOutcome::Deferred => {
                    // Defer to a fresh page starting at `next_from` so we don't omit needlessly.
                    truncated = true;
                    (None, None, None)
                }
                ProvisionalOutcome::None => (None, None, None),
            }
        } else {
            (None, None, None)
        };

        let committed = packer.committed;
        let fwd_first_at = if req.from < 0 {
            if committed.is_empty() {
                TRANSCRIPT_OFFSET_NONE
            } else {
                0
            }
        } else {
            committed
                .first()
                .map(|l| l.at)
                .unwrap_or(TRANSCRIPT_OFFSET_NONE)
        };
        let fwd_has_earlier = if fwd_first_at >= 0 {
            fwd_first_at > 0
        } else {
            req.from >= 0 && self.end > 0
        };

        let committed_was_empty = committed.is_empty();
        let session = self.build_session(&p);
        let (resp, emitted_provisional, popped_lines) = finalize_transcript_page(
            PageFinalizeArgs {
                agent: &self.target.response_agent,
                session,
                base_token: &base_token,
                prov_token: prov_token.as_deref(),
                from: req.from,
                from_seq: req.from_seq,
                until: req.until,
                end: self.end,
                max_bytes: self.max_bytes,
                cancel: self.c,
                truncated,
                tail_mode: false,
                first_at: fwd_first_at,
                has_earlier: fwd_has_earlier,
            },
            committed,
            provisional_ev,
        )?;

        let out_prov = if emitted_provisional
            && let Some(commit) = pending_provisional
        {
            finals = commit.finals;
            stop_at = commit.stop_at;
            active_pending = Some(commit.active_pending);
            Some(commit.cursor)
        } else {
            base_prov
        };

        if req.until < 0 && !popped_lines && !seeded_from_caller && resp.next_from >= 0 {
            let overflow_bytes_ok = next_overflow_line.as_ref().is_none_or(|l| {
                l.events
                    .iter()
                    .map(|e| if e.is_oversized() { 0 } else { e.raw_bytes() })
                    .sum::<usize>()
                    <= self.max_bytes
            });
            if overflow_bytes_ok {
                let last_line_seq = if !committed_was_empty {
                    Some(if resp.next_seq >= 0 {
                        resp.next_seq
                    } else {
                        TRANSCRIPT_OFFSET_NONE
                    })
                } else {
                    prev_cp_last_line_seq.or_else(|| (req.from_seq >= 0).then_some(req.from_seq))
                };
                self.save_checkpoint(
                    effective_origin,
                    resp.next_from,
                    out_prov,
                    CheckpointSaveState {
                        parser: p,
                        finals,
                        turn,
                        turn_at,
                        stop_at,
                        active_pending,
                        overflow_line: next_overflow_line,
                        last_line_seq,
                    },
                );
            }
        }

        Ok((
            resp,
            ServeMetrics {
                used_checkpoint,
                bytes_read,
            },
        ))
    }
}
