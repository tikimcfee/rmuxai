//! `OP_TRANSCRIPT` RPC serving: request validation, session-switch detection,
//! tail bounded page reads, Claude Stop-hook provisional replies, and parser
//! checkpoint persistence (forward paging lives in `serve_forward.rs`).

use std::os::unix::fs::MetadataExt;
use std::sync::Mutex;

use agent_base::gostd::os::errno_text;
use agent_bus::{
    Context, MAX_TRANSCRIPT_REPLY, TRANSCRIPT_OFFSET_NONE, TranscriptParentSession,
    TranscriptRequest, TranscriptResponse, TranscriptSession, validate_transcript_session_id,
};
use agent_discovery as discovery;
use agent_store::Time;
use agent_transcript::{self as transcript, Finals, Parser, Reader, TurnRef};
use jiff::Timestamp;

use super::super::root::Ctx;
use super::open_meta::{
    OpenTranscriptError, ResolvedRpcTarget, build_transcript_session_with_indexed,
    open_regular_transcript_checked, safe_project_name, sanitize_remote_internal,
    store_agent_status,
};
use super::paging::{
    BufferedEvent, BufferedLine, MAX_SERVE_LINE_BYTES, PageFinalizeArgs, RPC_WRAPPER_RESERVE,
    empty_transcript_envelope, finalize_transcript_page,
};
use super::resolve::{TRANSCRIPT_HEAD, harness_reader, read_at_full};
use super::rpc_target::resolve_rpc_target;
use super::shape::{Results, Shape, provisional_event_for_store};
use super::tail::read_tail_window;
use super::token::{
    CheckpointKey, MAX_CHECKPOINT_CACHE_BYTES, PendingProvisional, PendingProvisionalCommit,
    ProvisionalCursor, TRANSCRIPT_CHECKPOINTS, TranscriptCheckpoint, format_session_token_at,
    make_session_gen, parse_session_token_full, put_checkpoint, sample_checkpoint_head_tail,
    time_to_unix_nanos,
};

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ServeMetrics {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) used_checkpoint: bool,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) bytes_read: u64,
}

/// Serves `OP_TRANSCRIPT`: returns one bounded, serving-host-scrubbed page of
/// a store-registered agent's current transcript.
///
/// Consistent with `OP_LOGS`, cleaned-up agents whose transcripts remain
/// registered in the store continue to be served (with `status: "ended"`,
/// `end_reason: "closed"`).
///
/// Security and resource invariants:
/// - Agent name is validated via `validate_agent_name` and resolved strictly
///   through `svc.transcripts(&req.agent)` (never `resolve_transcript`, raw
///   paths, or session discovery).
/// - The transcript is opened with `O_NOFOLLOW | O_NONBLOCK` and checked with
///   `is_file()`, refusing symlinks, FIFOs, devices, and directories.
/// - Scrubbing (`Shape { scrub: true, rpc_bounded: true }`, `logs::redact_event`,
///   `logs::redact_line`) runs unconditionally on the serving host before
///   serialization, serving the same bounded shape for local (`control.sock`)
///   and remote (`OP_TRANSCRIPT`) callers: `requests: true` is refused,
///   `tool.result.structured` is dropped, and tool text/JSON fields
///   (`tool.result.output`, `tool.input`, `tool.detail`, `tool.file.text`,
///   `tool.meta`, `system.data`) are capped at `MAX_RPC_TOOL_BYTES` (8 KiB)
///   with a truncation note. Full shapes stay in local CLI commands only.
/// - No raw host filesystem path (`path`, `workgroup.store`, `cwd`, `PathError`)
///   appears in session metadata or errors (event content itself can still
///   contain paths and usernames from tool inputs or prompts).
/// - Serialized JSON size reserves `RPC_WRAPPER_RESERVE` (256 bytes) below
///   `MAX_TRANSCRIPT_REPLY` for the enclosing `RPCResponse`, and is strictly
///   `<= max_bytes`. Raw lines over `MAX_SERVE_LINE_BYTES` (8 MiB) are
///   discarded without buffering/parsing and replaced by a byte-count marker.
/// - Source lines are committed atomically; abandon-only rewind updates are
///   slimmed before budgeting, and oversized single events/lines emit compact
///   marker records so `next_from` always advances.
/// - Sequential paging reuses a bounded per-process parser checkpoint cache
///   (up to 16 entries and 16 MiB total, LRU eviction, no idle TTL) keyed by
///   `(dev, ino, from, talk, results, max_bytes, prov)`. Checkpoints assume
///   append-only harness transcripts, detect mutations by file identity, size,
///   64-byte head sample, and 64-byte tail sample, and are never stored from
///   caller-supplied seeded provisional state.
/// - Per-reader Claude provisional reply state is carried inside each reader's
///   HMAC-SHA256-authenticated `session_token` (per-process random key) so
///   concurrent readers never interfere with each other and callers cannot
///   forge cursor state.
pub fn serve_transcript(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
) -> anyhow::Result<TranscriptResponse> {
    Ok(serve_transcript_inner(
        ctx,
        c,
        req,
        MAX_SERVE_LINE_BYTES,
        &TRANSCRIPT_CHECKPOINTS,
        MAX_CHECKPOINT_CACHE_BYTES,
    )?
    .0)
}

#[cfg(test)]
pub(crate) fn serve_transcript_with_line_cap(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
    max_line_bytes: usize,
) -> anyhow::Result<TranscriptResponse> {
    Ok(serve_transcript_inner(
        ctx,
        c,
        req,
        max_line_bytes,
        &TRANSCRIPT_CHECKPOINTS,
        MAX_CHECKPOINT_CACHE_BYTES,
    )?
    .0)
}

struct ValidatedServeRequest {
    req: TranscriptRequest,
    results: Results,
    shape: Shape,
    max_bytes: usize,
    is_remote: bool,
}

fn validate_serve_request(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
) -> anyhow::Result<ValidatedServeRequest> {
    if let Some(err) = c.err() {
        return Err(err.into());
    }
    if req.agent.is_empty() && req.session_id.is_empty() {
        anyhow::bail!("transcript request must name an agent or session_id");
    }
    if !req.agent.is_empty() {
        agent_service::validate_agent_name(&req.agent)?;
    }
    if !req.session_id.is_empty() {
        validate_transcript_session_id(&req.session_id)?;
    }
    if req.from < -1 {
        anyhow::bail!("transcript request's from ({}) must be -1 or more", req.from);
    }
    if req.from_seq < -1 {
        anyhow::bail!(
            "transcript request's from_seq ({}) must be -1 or more",
            req.from_seq
        );
    }
    if req.from < 0 && req.from_seq >= 0 {
        anyhow::bail!("transcript request's from_seq requires a non-negative from offset");
    }
    if req.until < -1 {
        anyhow::bail!(
            "transcript request's until ({}) must be -1 or more",
            req.until
        );
    }
    if req.tail && (req.from >= 0 || req.from_seq >= 0) {
        anyhow::bail!("transcript request cannot set both tail and from");
    }
    if !req.tail && req.until >= 0 && req.until <= req.from {
        anyhow::bail!(
            "transcript request's until ({}) must be greater than from ({})",
            req.until,
            req.from
        );
    }
    if req.requests {
        anyhow::bail!(
            "transcript RPC does not serve request blobs; use local agent transcript --requests"
        );
    }
    let results = Results::parse_with_label(
        if req.results.is_empty() {
            "whole"
        } else {
            &req.results
        },
        req.talk && req.results.is_empty(),
        "transcript request's results",
    )?;
    let shape = Shape {
        talk: req.talk,
        results,
        scrub: true,
        rpc_bounded: true,
    };
    let wire_cap = MAX_TRANSCRIPT_REPLY.saturating_sub(RPC_WRAPPER_RESERVE);
    let max_bytes = if req.max_bytes == 0 {
        wire_cap
    } else {
        req.max_bytes.min(wire_cap)
    };
    let is_remote = c
        .caller()
        .is_some_and(|caller| !caller.host.eq_ignore_ascii_case(&ctx.cfg().host));

    Ok(ValidatedServeRequest {
        req,
        results,
        shape,
        max_bytes,
        is_remote,
    })
}

pub(super) struct PreparedProvisional {
    pub(super) event: BufferedEvent,
    pub(super) token: String,
    pub(super) commit: PendingProvisionalCommit,
}

pub(super) enum ProvisionalOutcome {
    None,
    Deferred,
    Prepared(Box<PreparedProvisional>),
}

pub(super) struct ProvisionalProbe<'a> {
    pub(super) parser: &'a Parser,
    pub(super) finals: &'a Finals,
    pub(super) turn: Option<&'a TurnRef>,
    pub(super) turn_at: Option<Timestamp>,
    pub(super) stop_at: Time,
    pub(super) origin_at: i64,
    pub(super) committed_event_count: usize,
    pub(super) used_event_bytes: usize,
    pub(super) working_event_budget: usize,
}

pub(super) struct CheckpointSaveState {
    pub(super) parser: Parser,
    pub(super) finals: Finals,
    pub(super) turn: Option<TurnRef>,
    pub(super) turn_at: Option<Timestamp>,
    pub(super) stop_at: Time,
    pub(super) active_pending: Option<(String, String, PendingProvisional)>,
    pub(super) overflow_line: Option<BufferedLine>,
    pub(super) last_line_seq: Option<i64>,
}

/// Resolved file, metadata, reader, and budget state shared across the tail and
/// forward branches of one `OP_TRANSCRIPT` RPC call.
pub(super) struct ServeSessionContext<'a> {
    pub(super) ctx: &'a Ctx,
    pub(super) c: &'a Context,
    pub(super) target: ResolvedRpcTarget,
    pub(super) file: std::fs::File,
    pub(super) end: i64,
    pub(super) dev: u64,
    pub(super) ino: u64,
    pub(super) mtime: agent_bus::Time,
    pub(super) session_gen: String,
    pub(super) reader: &'a dyn Reader,
    pub(super) store_status: String,
    pub(super) store_end_reason: String,
    pub(super) store_status_at: agent_bus::Time,
    pub(super) store_model: String,
    pub(super) shape: Shape,
    pub(super) results: Results,
    pub(super) talk: bool,
    pub(super) max_bytes: usize,
    pub(super) max_line_bytes: usize,
    pub(super) is_remote: bool,
    pub(super) checkpoints: &'a Mutex<Vec<TranscriptCheckpoint>>,
    pub(super) max_cache_bytes: usize,
}

impl ServeSessionContext<'_> {
    pub(super) fn build_session(&self, p: &Parser) -> TranscriptSession {
        build_transcript_session_with_indexed(
            p,
            &self.target.path,
            self.reader.harness(),
            self.end,
            self.mtime,
            &self.store_status,
            &self.store_end_reason,
            self.store_status_at,
            &self.store_model,
            self.target.indexed_session.as_ref(),
        )
    }

    pub(super) fn build_session_changed(&self) -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
        let switched_sess = if let Some(ref s) = self.target.indexed_session {
            TranscriptSession {
                session_id: if !s.session_id.is_empty() {
                    s.session_id.clone()
                } else {
                    transcript::session_id_from_path(&self.target.path)
                },
                harness: self.reader.harness().to_string(),
                size: self.end,
                mtime: self.mtime,
                project: safe_project_name(&s.project, &s.cwd),
                title: super::super::logs::redact_line(&s.title),
                agent_name: super::super::logs::redact_line(&s.agent_name),
                model: self.store_model.clone(),
                version: s.version.clone(),
                git_branch: s.git_branch.clone(),
                status: self.store_status.clone(),
                end_reason: self.store_end_reason.clone(),
                status_at: self.store_status_at,
                parent_session: s.parent_session.clone().map(|ps| TranscriptParentSession {
                    session_id: ps.session_id,
                    tool_id: ps.tool_id,
                }),
                continued_in: s.continued_in.clone(),
            }
        } else {
            TranscriptSession {
                session_id: transcript::session_id_from_path(&self.target.path),
                harness: self.reader.harness().to_string(),
                size: self.end,
                mtime: self.mtime,
                model: self.store_model.clone(),
                status: self.store_status.clone(),
                end_reason: self.store_end_reason.clone(),
                status_at: self.store_status_at,
                ..TranscriptSession::default()
            }
        };
        let resp = TranscriptResponse {
            agent: self.target.response_agent.clone(),
            session: switched_sess,
            events: Vec::new(),
            from: TRANSCRIPT_OFFSET_NONE,
            first_at: TRANSCRIPT_OFFSET_NONE,
            has_earlier: false,
            next_from: TRANSCRIPT_OFFSET_NONE,
            next_seq: TRANSCRIPT_OFFSET_NONE,
            size: self.end,
            truncated: false,
            eof: false,
            scrubbed: true,
            session_token: self.session_gen.clone(),
            session_changed: true,
        };
        let actual_len = serde_json::to_vec(&resp)?.len();
        if actual_len > self.max_bytes {
            anyhow::bail!(
                "transcript request's max_bytes ({}) is too small for the response envelope ({actual_len} bytes)",
                self.max_bytes
            );
        }
        Ok((resp, ServeMetrics::default()))
    }

    pub(super) fn try_prepare_provisional(
        &self,
        probe: ProvisionalProbe<'_>,
    ) -> anyhow::Result<ProvisionalOutcome> {
        if !self.target.allow_provisional
            || self.target.store_owner.is_empty()
            || self.reader.harness() != discovery::HARNESS_CLAUDE
        {
            return Ok(ProvisionalOutcome::None);
        }
        let Ok(store) = self.ctx.store() else {
            return Ok(ProvisionalOutcome::None);
        };
        let mut trial_finals = probe.finals.clone();
        let mut trial_stop_at = probe.stop_at;
        let Some((prov, raw_text, prompt_id, updated_at)) = provisional_event_for_store(
            store,
            &self.target.store_owner,
            &self.target.path,
            &mut trial_finals,
            probe.parser,
            probe.turn,
            probe.turn_at,
            &mut trial_stop_at,
        ) else {
            return Ok(ProvisionalOutcome::None);
        };
        let prov_id = prov.id.clone();
        let prov_pos_at = prov.at;
        let n = transcript::final_id_index(&prov_id).unwrap_or(0);
        let text_hash = transcript::provisional_text_hash(&raw_text);
        let pend = PendingProvisional {
            pos_at: prov_pos_at,
            n,
            text_hash,
        };
        let cursor = ProvisionalCursor {
            pending: Some(pend.clone()),
            stop_ns: time_to_unix_nanos(updated_at),
        };
        let Some(shaped) = self.shape.apply(prov) else {
            return Ok(ProvisionalOutcome::None);
        };
        let be = BufferedEvent::from_event(shaped, self.max_bytes)?;
        let need = be.raw_bytes() + usize::from(probe.committed_event_count > 0);
        if (!be.is_oversized() && probe.used_event_bytes + need <= probe.working_event_budget)
            || probe.committed_event_count == 0
        {
            Ok(ProvisionalOutcome::Prepared(Box::new(
                PreparedProvisional {
                    event: be,
                    token: format_session_token_at(&self.session_gen, probe.origin_at, Some(&cursor)),
                    commit: PendingProvisionalCommit {
                        finals: trial_finals,
                        stop_at: trial_stop_at,
                        active_pending: (prompt_id, prov_id, pend),
                        cursor,
                    },
                },
            )))
        } else {
            Ok(ProvisionalOutcome::Deferred)
        }
    }

    pub(super) fn save_checkpoint(
        &self,
        origin_at: i64,
        from: i64,
        prov: Option<ProvisionalCursor>,
        state: CheckpointSaveState,
    ) {
        let after_pos_at = state.parser.pos().at;
        let Some((head, tail)) = sample_checkpoint_head_tail(&self.file, origin_at, after_pos_at)
        else {
            return;
        };
        put_checkpoint(
            self.checkpoints,
            TranscriptCheckpoint {
                key: CheckpointKey {
                    dev: self.dev,
                    ino: self.ino,
                    origin_at,
                    from,
                    talk: self.talk,
                    results: self.results,
                    max_bytes: self.max_bytes,
                    prov,
                },
                parser: state.parser,
                finals: state.finals,
                turn: state.turn,
                turn_at: state.turn_at,
                stop_at: state.stop_at,
                active_pending: state.active_pending,
                overflow_line: state.overflow_line,
                last_line_seq: state.last_line_seq,
                after_pos_at,
                head,
                tail,
                approx_bytes: 0,
            },
            self.max_cache_bytes,
        );
    }

    /// Tail / backward paging path: scan backwards in bounded 64 KiB chunks,
    /// never reading from byte 0 unless the tail reaches byte 0.
    fn serve_tail(
        &self,
        req: &TranscriptRequest,
        req_gen: &str,
        req_origin: i64,
    ) -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
        let mut init_popts = transcript::file_options(self.reader.harness(), &self.target.path);
        init_popts.requests = false;
        init_popts.slim_rewind = true;
        let probe_parser = self.reader.new_parser(init_popts);
        let probe_token = format_session_token_at(&self.session_gen, self.end.max(1), None);
        let initial_envelope = empty_transcript_envelope(
            &self.target.response_agent,
            self.build_session(&probe_parser),
            TRANSCRIPT_OFFSET_NONE,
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

        let tw = read_tail_window(
            &self.file,
            self.end,
            req.until,
            self.reader,
            &self.target.path,
            &self.target.label,
            &self.shape,
            self.max_bytes,
            working_event_budget,
            self.max_line_bytes,
            Some(self.c),
        )?;
        let p = tw.parser;
        let mut finals = tw.finals;
        let turn = tw.turn;
        let turn_at = tw.turn_at;
        let origin_at = tw.origin_at;
        let committed = tw.committed;
        let bytes_read = tw.bytes_read;
        let first_at = tw.first_at;
        let has_earlier = tw.has_earlier;
        let mut stop_at = Time::zero();
        let mut active_pending: Option<(String, String, PendingProvisional)> = None;

        // L6: backward pages (`until >= 0`) echo the caller's tail origin when
        // valid so any page's token remains safe to follow with from the tail.
        let token_origin =
            if req.until >= 0 && !req_gen.is_empty() && req_gen == self.session_gen && req_origin > 0
            {
                req_origin
            } else {
                origin_at
            };
        let base_token = format_session_token_at(&self.session_gen, token_origin, None);
        let committed_event_count: usize = committed.iter().map(|l| l.events.len()).sum();
        let used_event_bytes: usize = committed
            .iter()
            .flat_map(|l| l.events.iter().map(|e| e.len))
            .sum::<usize>()
            .saturating_add(committed_event_count.saturating_sub(1));

        let (provisional_ev, pending_provisional, prov_token) = if req.until < 0 {
            match self.try_prepare_provisional(ProvisionalProbe {
                parser: &p,
                finals: &finals,
                turn: turn.as_ref(),
                turn_at,
                stop_at,
                origin_at,
                committed_event_count,
                used_event_bytes,
                working_event_budget,
            })? {
                ProvisionalOutcome::Prepared(prep) => {
                    (Some(prep.event), Some(prep.commit), Some(prep.token))
                }
                ProvisionalOutcome::None | ProvisionalOutcome::Deferred => (None, None, None),
            }
        } else {
            (None, None, None)
        };

        let session = self.build_session(&p);
        let (resp, emitted_provisional, popped_lines) = finalize_transcript_page(
            PageFinalizeArgs {
                agent: &self.target.response_agent,
                session,
                base_token: &base_token,
                prov_token: prov_token.as_deref(),
                from: TRANSCRIPT_OFFSET_NONE,
                from_seq: TRANSCRIPT_OFFSET_NONE,
                until: req.until,
                end: self.end,
                max_bytes: self.max_bytes,
                cancel: self.c,
                truncated: has_earlier,
                tail_mode: true,
                first_at,
                has_earlier,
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
            None
        };

        if req.until < 0 && !popped_lines && resp.next_from >= 0 {
            self.save_checkpoint(
                origin_at,
                resp.next_from,
                out_prov,
                CheckpointSaveState {
                    parser: p,
                    finals,
                    turn,
                    turn_at,
                    stop_at,
                    active_pending,
                    overflow_line: None,
                    last_line_seq: Some(if resp.next_seq >= 0 {
                        resp.next_seq
                    } else {
                        TRANSCRIPT_OFFSET_NONE
                    }),
                },
            );
        }

        Ok((
            resp,
            ServeMetrics {
                used_checkpoint: false,
                bytes_read,
            },
        ))
    }
}

pub(super) fn serve_transcript_inner(
    ctx: &Ctx,
    c: &Context,
    req: TranscriptRequest,
    max_line_bytes: usize,
    checkpoints: &Mutex<Vec<TranscriptCheckpoint>>,
    max_cache_bytes: usize,
) -> anyhow::Result<(TranscriptResponse, ServeMetrics)> {
    let ValidatedServeRequest {
        req,
        results,
        shape,
        max_bytes,
        is_remote,
    } = validate_serve_request(ctx, c, req)?;

    let svc = ctx.service().map_err(|e| {
        anyhow::anyhow!(
            "{}",
            sanitize_remote_internal(is_remote, "service", format!("{e:#}"))
        )
    })?;
    let target = resolve_rpc_target(ctx, &req.agent, &req.session_id, false, is_remote)
        .map_err(|e| e.into_anyhow_for(is_remote, "resolve"))?;

    let (file, info) = open_regular_transcript_checked(
        &target.label,
        &target.path,
        target.containment_roots.as_deref(),
    )
    .map_err(|e| match e {
        OpenTranscriptError::NotFound(m) | OpenTranscriptError::Refused(m) => {
            anyhow::anyhow!("{m}")
        }
        OpenTranscriptError::Io(m) => {
            anyhow::anyhow!("{}", sanitize_remote_internal(is_remote, &target.label, m))
        }
    })?;
    let end = info.len() as i64;
    let dev = info.dev();
    let ino = info.ino();
    let session_gen = make_session_gen(dev, ino);
    let parsed_tok = parse_session_token_full(&req.session_token)?;
    let req_gen = parsed_tok.file_gen;
    let req_origin = parsed_tok.origin_at;
    let req_prov = parsed_tok.prov;
    let mtime = info
        .modified()
        .ok()
        .and_then(|t| Timestamp::try_from(t).ok())
        .map(agent_bus::Time::from_utc)
        .unwrap_or_else(agent_bus::Time::zero);

    let boxed_reader = svc.transcript_reader(&target.backend);
    let reader: &dyn Reader = match boxed_reader.as_deref() {
        Some(r) => r,
        None => match harness_reader(&target.backend) {
            Some(r) => r,
            None => {
                let mut head = vec![0u8; (end.max(0) as usize).min(TRANSCRIPT_HEAD)];
                let (n, err) = read_at_full(&file, &mut head, 0);
                if let Some(e) = err {
                    let msg = format!(
                        "can't read transcript for {}: {}",
                        target.label,
                        errno_text(&e)
                    );
                    anyhow::bail!("{}", sanitize_remote_internal(is_remote, &target.label, msg));
                }
                transcript::detect(&head[..n])
            }
        },
    };

    // Status metadata: from resolved discovery::Session on session-id path, or
    // directly from the store (zero directory scan) on the agent-only fast path.
    let (store_status, store_end_reason, store_status_at, store_model) =
        if let Some(ref idx_sess) = target.indexed_session {
            let st_at = idx_sess
                .status_at
                .map(agent_bus::Time::from_utc)
                .unwrap_or_else(agent_bus::Time::zero);
            (
                idx_sess.status.clone(),
                idx_sess.end_reason.clone(),
                st_at,
                idx_sess.model.clone(),
            )
        } else {
            let (st, er, st_at, model, _) = store_agent_status(svc, &target.store_owner);
            (st, er, st_at, model)
        };

    let sctx = ServeSessionContext {
        ctx,
        c,
        target,
        file,
        end,
        dev,
        ino,
        mtime,
        session_gen,
        reader,
        store_status,
        store_end_reason,
        store_status_at,
        store_model,
        shape,
        results,
        talk: req.talk,
        max_bytes,
        max_line_bytes,
        is_remote,
        checkpoints,
        max_cache_bytes,
    };

    // Detect transcript switch (or file shrink past `until` on backward paging)
    // before validating cursors so callers get a typed `session_changed: true`.
    if !req_gen.is_empty() && (req_gen != sctx.session_gen || (req.tail && req.until > sctx.end)) {
        return sctx.build_session_changed();
    }

    if req.tail {
        sctx.serve_tail(&req, req_gen, req_origin)
    } else {
        sctx.serve_forward(&req, req_gen, req_origin, req_prov)
    }
}
