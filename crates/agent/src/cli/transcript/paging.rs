//! Bounded JSON event serialization, omission markers, atomic source-line
//! packing (`PagePacker`, `RewindWindowBuffer`), and final response sizing.

use std::io::Write;

use agent_bus::{
    Context, TRANSCRIPT_OFFSET_NONE, TRANSCRIPT_OMITTED_REASON, TranscriptResponse,
    TranscriptSession,
};
use agent_transcript::{self as transcript, Event, TurnRef};

/// Headroom reserved for the enclosing `RPCResponse` envelope
/// (`{"ok":true,"data":...}`) so the full bus message stays within
/// `MAX_TRANSCRIPT_REPLY` (matches `serve_logs`).
pub(crate) const RPC_WRAPPER_RESERVE: usize = 256;

/// Maximum raw byte length of one JSONL line buffered on the `OP_TRANSCRIPT`
/// serve path. Longer lines are discarded up to their terminating `\n` without
/// buffering or parsing and replaced by a byte-count marker at that `at`.
pub(crate) const MAX_SERVE_LINE_BYTES: usize = 8 << 20;

/// Maximum number of event IDs listed inline on a line-collapse marker before
/// switching to `omitted_first_id` / `omitted_last_id`.
const MAX_OMITTED_LINE_IDS: usize = 32;

pub(crate) fn omitted_raw_line_marker(
    pos: transcript::Pos,
    raw_bytes: usize,
    turn: Option<&TurnRef>,
    mid_file: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let id = if mid_file {
        format!("line-at-{}", pos.at)
    } else {
        format!("line-{}", pos.line)
    };
    let meta = EventMeta {
        id,
        op: transcript::OP_ADD.to_string(),
        seq: pos.seq,
        at: pos.at,
        line: pos.line,
        ts: String::new(),
        turn: turn.cloned(),
        agent: String::new(),
        abandoned: false,
        kind: "omitted".to_string(),
    };
    let (val, _) = meta.to_omitted_marker(raw_bytes);
    match val {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    }
}

pub(super) fn omitted_raw_line(
    pos: transcript::Pos,
    raw_bytes: usize,
    turn: Option<&TurnRef>,
    mid_file: bool,
) -> BufferedLine {
    let id = if mid_file {
        format!("line-at-{}", pos.at)
    } else {
        format!("line-{}", pos.line)
    };
    let meta = EventMeta {
        id,
        op: transcript::OP_ADD.to_string(),
        seq: pos.seq,
        at: pos.at,
        line: pos.line,
        ts: String::new(),
        turn: turn.cloned(),
        agent: String::new(),
        abandoned: false,
        kind: "omitted".to_string(),
    };
    BufferedLine {
        at: pos.at,
        events: vec![BufferedEvent::Oversized { meta, raw_bytes }],
    }
}

/// Writes JSON bytes up to `cap`, then counts remaining bytes without growing
/// the buffer so oversized events are detected before building a `serde_json::Value`.
struct BoundedJsonBuf {
    buf: Vec<u8>,
    cap: usize,
    total: usize,
}

impl BoundedJsonBuf {
    fn new(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap.min(4096)),
            cap,
            total: 0,
        }
    }

    fn overflowed(&self) -> bool {
        self.total > self.cap
    }
}

impl Write for BoundedJsonBuf {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let next = self.total.saturating_add(data.len());
        if next <= self.cap {
            self.buf.extend_from_slice(data);
        } else if !self.buf.is_empty() {
            self.buf.clear();
            self.buf.shrink_to_fit();
        }
        self.total = next;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) enum LineFit {
    Committed,
    Overflow(BufferedLine),
}

pub(super) struct EventMeta {
    id: String,
    op: String,
    seq: usize,
    at: i64,
    line: usize,
    ts: String,
    turn: Option<TurnRef>,
    agent: String,
    abandoned: bool,
    kind: String,
}

impl EventMeta {
    fn from_event(e: &Event) -> Self {
        Self {
            id: e.id.clone(),
            op: e.op.clone(),
            seq: e.seq,
            at: e.at,
            line: e.line,
            ts: e.ts.clone(),
            turn: e.turn.clone(),
            agent: e.agent.clone(),
            abandoned: e.abandoned,
            kind: e.kind.clone(),
        }
    }

    fn base_map(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut obj = serde_json::Map::new();
        obj.insert("id".into(), serde_json::Value::String(self.id.clone()));
        obj.insert("op".into(), serde_json::Value::String(self.op.clone()));
        obj.insert("seq".into(), serde_json::json!(self.seq));
        obj.insert("at".into(), serde_json::json!(self.at));
        obj.insert("line".into(), serde_json::json!(self.line));
        if !self.ts.is_empty() {
            obj.insert("ts".into(), serde_json::Value::String(self.ts.clone()));
        }
        if let Some(turn) = &self.turn {
            obj.insert(
                "turn".into(),
                serde_json::to_value(turn).unwrap_or(serde_json::Value::Null),
            );
        }
        if !self.agent.is_empty() {
            obj.insert(
                "agent".into(),
                serde_json::Value::String(self.agent.clone()),
            );
        }
        if self.abandoned {
            obj.insert("abandoned".into(), serde_json::Value::Bool(true));
        }
        obj.insert("kind".into(), serde_json::Value::String(self.kind.clone()));
        obj
    }

    fn to_omitted_marker(&self, raw_bytes: usize) -> (serde_json::Value, usize) {
        let mut obj = self.base_map();
        obj.insert("omitted".into(), serde_json::Value::Bool(true));
        obj.insert("omitted_bytes".into(), serde_json::json!(raw_bytes));
        obj.insert(
            "omitted_reason".into(),
            serde_json::Value::String(TRANSCRIPT_OMITTED_REASON.to_string()),
        );
        let val = serde_json::Value::Object(obj);
        let len = serde_json::to_vec(&val).map_or(0, |b| b.len());
        (val, len)
    }

    fn to_omitted_line_marker(
        &self,
        ids: &[String],
        total_bytes: usize,
        event_budget: usize,
    ) -> (serde_json::Value, usize) {
        let build = |include_all: bool| -> (serde_json::Value, usize) {
            let mut obj = self.base_map();
            obj.insert("omitted".into(), serde_json::Value::Bool(true));
            obj.insert("omitted_events".into(), serde_json::json!(ids.len()));
            if include_all {
                obj.insert("omitted_ids".into(), serde_json::json!(ids));
            } else if let (Some(first), Some(last)) = (ids.first(), ids.last()) {
                obj.insert(
                    "omitted_first_id".into(),
                    serde_json::Value::String(first.clone()),
                );
                obj.insert(
                    "omitted_last_id".into(),
                    serde_json::Value::String(last.clone()),
                );
            }
            obj.insert("omitted_bytes".into(), serde_json::json!(total_bytes));
            obj.insert(
                "omitted_reason".into(),
                serde_json::Value::String(TRANSCRIPT_OMITTED_REASON.to_string()),
            );
            let val = serde_json::Value::Object(obj);
            let len = serde_json::to_vec(&val).map_or(0, |b| b.len());
            (val, len)
        };
        if ids.len() <= MAX_OMITTED_LINE_IDS {
            let (val, len) = build(true);
            if len <= event_budget {
                return (val, len);
            }
        }
        build(false)
    }
}

pub(super) enum BufferedEvent {
    Full {
        meta: EventMeta,
        val: serde_json::Value,
        raw_bytes: usize,
    },
    Oversized {
        meta: EventMeta,
        raw_bytes: usize,
    },
    CollapsedLine {
        meta: EventMeta,
        ids: Vec<String>,
        raw_bytes: usize,
    },
}

impl BufferedEvent {
    pub(super) fn from_event(e: Event, max_bytes: usize) -> anyhow::Result<Self> {
        let meta = EventMeta::from_event(&e);
        let mut w = BoundedJsonBuf::new(max_bytes);
        serde_json::to_writer(&mut w, &e)?;
        if w.overflowed() {
            return Ok(Self::Oversized {
                meta,
                raw_bytes: w.total,
            });
        }
        let mut val: serde_json::Value = serde_json::from_slice(&w.buf)?;
        // Post-shaping blunt backstop: ensure no serialized string value or
        // object key carries a >= 32 KiB base64 payload regardless of shape.
        let raw_bytes = if super::super::logs::scrub_value_base64_backstop(&mut val) {
            serde_json::to_vec(&val)?.len()
        } else {
            w.total
        };
        Ok(Self::Full {
            meta,
            val,
            raw_bytes,
        })
    }

    pub(super) fn approx_bytes(&self) -> usize {
        match self {
            Self::Full { raw_bytes, .. } => raw_bytes.saturating_add(256),
            Self::Oversized { .. } => 256,
            Self::CollapsedLine { ids, .. } => {
                256 + ids.iter().map(|s| s.len() + 24).sum::<usize>()
            }
        }
    }

    pub(super) fn id(&self) -> &str {
        match self {
            Self::Full { meta, .. }
            | Self::Oversized { meta, .. }
            | Self::CollapsedLine { meta, .. } => &meta.id,
        }
    }

    pub(super) fn raw_bytes(&self) -> usize {
        match self {
            Self::Full { raw_bytes, .. }
            | Self::Oversized { raw_bytes, .. }
            | Self::CollapsedLine { raw_bytes, .. } => *raw_bytes,
        }
    }

    pub(super) fn is_oversized(&self) -> bool {
        matches!(self, Self::Oversized { .. } | Self::CollapsedLine { .. })
    }

    pub(super) fn mark_abandoned(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Full {
                meta,
                val,
                raw_bytes,
            } => {
                if !meta.abandoned {
                    meta.abandoned = true;
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("abandoned".into(), serde_json::Value::Bool(true));
                    }
                    *raw_bytes = serde_json::to_vec(val)?.len();
                }
            }
            Self::Oversized { meta, .. } | Self::CollapsedLine { meta, .. } => {
                meta.abandoned = true;
            }
        }
        Ok(())
    }
}

pub(super) struct BufferedLine {
    pub(super) at: i64,
    pub(super) events: Vec<BufferedEvent>,
}

pub(crate) struct FittedEvent {
    meta: EventMeta,
    pub(crate) val: serde_json::Value,
    pub(super) len: usize,
    raw_bytes: usize,
    is_marker: bool,
    collapsed_ids: Vec<String>,
}

impl FittedEvent {
    pub(super) fn full(meta: EventMeta, val: serde_json::Value, raw_bytes: usize) -> Self {
        Self {
            meta,
            val,
            len: raw_bytes,
            raw_bytes,
            is_marker: false,
            collapsed_ids: Vec::new(),
        }
    }
}

pub(crate) struct CommittedLine {
    pub(crate) at: i64,
    /// Events committed for this source line (may be empty if filtered out by
    /// `Shape::apply`; `at` still advances `next_from`).
    pub(crate) events: Vec<FittedEvent>,
}

/// Buffers lines inside a Claude `--until` window while scanning ahead to EOF
/// for abandoned branches, stopping once buffered lines after the first
/// non-empty line already guarantee truncation.
#[derive(Default)]
pub(super) struct RewindWindowBuffer {
    pub(super) lines: Vec<BufferedLine>,
    tail_bytes: usize,
    has_non_empty: bool,
    pub(super) overflowed: bool,
}

impl RewindWindowBuffer {
    pub(super) fn push(&mut self, line: BufferedLine, max_bytes: usize) {
        if self.overflowed {
            return;
        }
        let non_empty = !line.events.is_empty();
        if non_empty {
            if self.has_non_empty {
                let line_bytes: usize = line.events.iter().map(BufferedEvent::raw_bytes).sum();
                self.tail_bytes = self.tail_bytes.saturating_add(line_bytes);
                if self.tail_bytes > max_bytes {
                    // Lines after the first non-empty line already exceed max_bytes,
                    // so the page is guaranteed to truncate inside `window_lines`.
                    self.overflowed = true;
                    self.lines.push(line);
                    return;
                }
            } else {
                self.has_non_empty = true;
            }
        }
        self.lines.push(line);
    }
}

/// Accumulates whole committed source lines up to an `event_budget` for a
/// forward `OP_TRANSCRIPT` page.
pub(super) struct PagePacker {
    pub(super) committed: Vec<CommittedLine>,
    pub(super) used_event_bytes: usize,
    pub(super) committed_event_count: usize,
    event_budget: usize,
}

impl PagePacker {
    pub(super) fn new(event_budget: usize) -> Self {
        Self {
            committed: Vec::new(),
            used_event_bytes: 0,
            committed_event_count: 0,
            event_budget,
        }
    }

    pub(super) fn commit_line(
        &mut self,
        line: BufferedLine,
        cancel: &Context,
    ) -> anyhow::Result<LineFit> {
        if line.events.is_empty() {
            self.committed.push(CommittedLine {
                at: line.at,
                events: Vec::new(),
            });
            return Ok(LineFit::Committed);
        }

        let any_oversized = line.events.iter().any(BufferedEvent::is_oversized);
        let commas = line.events.len() - usize::from(self.committed_event_count == 0);
        let raw_sum: usize = line.events.iter().map(BufferedEvent::raw_bytes).sum();
        let need = raw_sum.saturating_add(commas);

        if !any_oversized && self.used_event_bytes.saturating_add(need) <= self.event_budget {
            let fitted = line
                .events
                .into_iter()
                .map(|be| match be {
                    BufferedEvent::Full {
                        meta,
                        val,
                        raw_bytes,
                    } => FittedEvent::full(meta, val, raw_bytes),
                    BufferedEvent::Oversized { .. } | BufferedEvent::CollapsedLine { .. } => {
                        unreachable!()
                    }
                })
                .collect::<Vec<_>>();
            self.used_event_bytes += need;
            self.committed_event_count += fitted.len();
            self.committed.push(CommittedLine {
                at: line.at,
                events: fitted,
            });
            return Ok(LineFit::Committed);
        }

        // If this page already holds at least one event, stop before this line so
        // it starts cleanly on the next page instead of omitting needlessly.
        if self.committed_event_count > 0 {
            return Ok(LineFit::Overflow(line));
        }

        // First non-empty line on an empty page exceeds budget: replace the
        // oversized event(s) with compact omitted markers so paging always progresses.
        let (fitted, bytes) = fit_first_line(line.events, self.event_budget, cancel)?;
        self.used_event_bytes += bytes;
        self.committed_event_count += fitted.len();
        self.committed.push(CommittedLine {
            at: line.at,
            events: fitted,
        });
        Ok(LineFit::Committed)
    }
}

/// Fits a single source line onto an otherwise empty page within `event_budget`,
/// replacing oversized events (largest first, in O(K log K) time with cancel
/// checks) with compact marker records so paging always progresses past large
/// events.
pub(super) fn fit_first_line(
    events: Vec<BufferedEvent>,
    event_budget: usize,
    cancel: &Context,
) -> anyhow::Result<(Vec<FittedEvent>, usize)> {
    let raw_total: usize = events.iter().map(BufferedEvent::raw_bytes).sum();
    let mut items: Vec<FittedEvent> = Vec::with_capacity(events.len());
    let mut total: usize = 0;
    let mut convertible: Vec<usize> = Vec::new();
    for (idx, be) in events.into_iter().enumerate() {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        let fe = match be {
            BufferedEvent::Full {
                meta,
                val,
                raw_bytes,
            } => {
                convertible.push(idx);
                FittedEvent::full(meta, val, raw_bytes)
            }
            BufferedEvent::Oversized { meta, raw_bytes } => {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                FittedEvent {
                    meta,
                    val: marker,
                    len: mlen,
                    raw_bytes,
                    is_marker: true,
                    collapsed_ids: Vec::new(),
                }
            }
            BufferedEvent::CollapsedLine {
                meta,
                ids,
                raw_bytes,
            } => {
                let (marker, mlen) = meta.to_omitted_line_marker(&ids, raw_bytes, event_budget);
                FittedEvent {
                    meta,
                    val: marker,
                    len: mlen,
                    raw_bytes,
                    is_marker: true,
                    collapsed_ids: ids,
                }
            }
        };
        total = total.saturating_add(fe.len);
        items.push(fe);
    }
    total = total.saturating_add(items.len().saturating_sub(1));
    if total <= event_budget {
        return Ok((items, total));
    }

    convertible.sort_by(|&a, &b| items[b].len.cmp(&items[a].len));
    for idx in convertible {
        if let Some(err) = cancel.err() {
            return Err(err.into());
        }
        let old_len = items[idx].len;
        let raw_bytes = items[idx].raw_bytes;
        let (marker, mlen) = items[idx].meta.to_omitted_marker(raw_bytes);
        items[idx].val = marker;
        items[idx].len = mlen;
        items[idx].is_marker = true;
        total = total.saturating_sub(old_len).saturating_add(mlen);
        if total <= event_budget {
            return Ok((items, total));
        }
    }

    // Every event is already a marker and the line still has too many events to
    // fit: collapse the line to one marker record naming its event IDs (or
    // count + first/last ID).
    let ids: Vec<String> = items
        .iter()
        .flat_map(|e| {
            if e.collapsed_ids.is_empty() {
                vec![e.meta.id.clone()]
            } else {
                e.collapsed_ids.clone()
            }
        })
        .collect();
    let last_seq = items.last().map(|e| e.meta.seq).unwrap_or(0);
    let mut marker_meta = items.remove(0).meta;
    marker_meta.seq = last_seq;
    let (marker, mlen) = marker_meta.to_omitted_line_marker(&ids, raw_total, event_budget);
    if mlen > event_budget {
        anyhow::bail!(
            "transcript request's max_bytes is too small to fit one page record ({mlen} bytes needed)"
        );
    }
    Ok((
        vec![FittedEvent {
            meta: marker_meta,
            val: marker,
            len: mlen,
            raw_bytes: raw_total,
            is_marker: true,
            collapsed_ids: ids,
        }],
        mlen,
    ))
}

pub(super) fn empty_transcript_envelope(
    agent: &str,
    session: TranscriptSession,
    from: i64,
    size: i64,
    session_token: &str,
) -> anyhow::Result<usize> {
    let probe = TranscriptResponse {
        agent: agent.to_string(),
        session,
        events: Vec::new(),
        from,
        first_at: size.max(from).max(0),
        has_earlier: true,
        next_from: size.max(from),
        next_seq: 1_000_000_000,
        size,
        truncated: true,
        eof: true,
        scrubbed: true,
        session_token: session_token.to_string(),
        session_changed: false,
    };
    Ok(serde_json::to_vec(&probe)?.len())
}

/// Parameters for [`finalize_transcript_page`] describing envelope metadata,
/// cursors, budgets, and mode.
pub(super) struct PageFinalizeArgs<'a> {
    pub(super) agent: &'a str,
    pub(super) session: TranscriptSession,
    pub(super) base_token: &'a str,
    pub(super) prov_token: Option<&'a str>,
    pub(super) from: i64,
    pub(super) from_seq: i64,
    pub(super) until: i64,
    pub(super) end: i64,
    pub(super) max_bytes: usize,
    pub(super) cancel: &'a Context,
    pub(super) truncated: bool,
    pub(super) tail_mode: bool,
    pub(super) first_at: i64,
    pub(super) has_earlier: bool,
}

pub(super) fn finalize_transcript_page(
    args: PageFinalizeArgs<'_>,
    mut committed: Vec<CommittedLine>,
    mut provisional_ev: Option<BufferedEvent>,
) -> anyhow::Result<(TranscriptResponse, bool, bool)> {
    let PageFinalizeArgs {
        agent,
        session,
        base_token,
        prov_token,
        from,
        from_seq,
        until,
        end,
        max_bytes,
        cancel,
        mut truncated,
        tail_mode,
        mut first_at,
        mut has_earlier,
    } = args;

    let build_resp = |committed: &[CommittedLine],
                      prov: Option<&serde_json::Value>,
                      truncated: bool,
                      first_at: i64,
                      has_earlier: bool|
     -> TranscriptResponse {
        let mut events: Vec<serde_json::Value> = committed
            .iter()
            .flat_map(|l| l.events.iter().map(|e| e.val.clone()))
            .collect();
        if let Some(p) = prov {
            events.push(p.clone());
        }
        let next_from = committed.last().map(|l| l.at).unwrap_or(from);
        let next_seq = match committed.last() {
            Some(last) => last
                .events
                .last()
                .map(|e| e.meta.seq as i64)
                .unwrap_or(TRANSCRIPT_OFFSET_NONE),
            None => {
                if tail_mode {
                    TRANSCRIPT_OFFSET_NONE
                } else {
                    from_seq
                }
            }
        };
        let eof = if tail_mode {
            until < 0 || until >= end
        } else {
            !truncated && (until < 0 || until >= end)
        };
        let tok = if prov.is_some() {
            prov_token.unwrap_or(base_token)
        } else {
            base_token
        };
        TranscriptResponse {
            agent: agent.to_string(),
            session: session.clone(),
            events,
            from,
            first_at,
            has_earlier,
            next_from,
            next_seq,
            size: end,
            truncated,
            eof,
            scrubbed: true,
            session_token: tok.to_string(),
            session_changed: false,
        }
    };

    let envelope_token = if provisional_ev.is_some() {
        prov_token.unwrap_or(base_token)
    } else {
        base_token
    };
    let empty_len = empty_transcript_envelope(agent, session.clone(), from, end, envelope_token)?;
    if empty_len > max_bytes {
        anyhow::bail!(
            "transcript request's max_bytes ({max_bytes}) is too small for the response envelope ({empty_len} bytes)"
        );
    }
    let exact_event_budget = max_bytes - empty_len;

    // Resolve provisional event (converting to marker if it's the sole item and oversized).
    let mut prov_val: Option<serde_json::Value> = match provisional_ev.take() {
        Some(BufferedEvent::Full {
            val,
            raw_bytes,
            meta,
        }) => {
            if raw_bytes <= exact_event_budget {
                Some(val)
            } else if committed.iter().any(|l| !l.events.is_empty()) {
                if !tail_mode {
                    truncated = true;
                }
                None
            } else {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                if mlen > exact_event_budget {
                    anyhow::bail!(
                        "transcript request's max_bytes ({max_bytes}) is too small to fit one page record"
                    );
                }
                Some(marker)
            }
        }
        Some(BufferedEvent::Oversized { meta, raw_bytes }) => {
            if committed.iter().any(|l| !l.events.is_empty()) {
                if !tail_mode {
                    truncated = true;
                }
                None
            } else {
                let (marker, mlen) = meta.to_omitted_marker(raw_bytes);
                if mlen > exact_event_budget {
                    anyhow::bail!(
                        "transcript request's max_bytes ({max_bytes}) is too small to fit one page record"
                    );
                }
                Some(marker)
            }
        }
        Some(BufferedEvent::CollapsedLine { .. }) | None => None,
    };

    // Exact serialized length check: if session metadata grew during parsing,
    // pop trailing whole lines (forward mode) or leading oldest lines (tail
    // mode) — or re-fit the sole remaining line once — until strictly `<= max_bytes`.
    let mut refitted_single = false;
    let mut popped_lines = false;
    loop {
        let resp = build_resp(&committed, prov_val.as_ref(), truncated, first_at, has_earlier);
        let actual_len = serde_json::to_vec(&resp)?.len();
        if actual_len <= max_bytes {
            return Ok((resp, prov_val.is_some(), popped_lines));
        }
        let non_empty_count = committed.iter().filter(|l| !l.events.is_empty()).count();
        if prov_val.is_some() && non_empty_count > 0 {
            prov_val = None;
            if !tail_mode {
                truncated = true;
            }
            continue;
        }
        if non_empty_count > 1 {
            popped_lines = true;
            if tail_mode {
                if let Some(first_idx) = committed.iter().position(|l| !l.events.is_empty()) {
                    committed.drain(..=first_idx);
                }
                if let Some(next_idx) = committed.iter().position(|l| !l.events.is_empty()) {
                    if next_idx > 0 {
                        committed.drain(..next_idx);
                    }
                    first_at = committed[0].at;
                    has_earlier = first_at > 0;
                }
            } else {
                while let Some(popped) = committed.pop() {
                    if !popped.events.is_empty() {
                        break;
                    }
                }
            }
            truncated = true;
            continue;
        }
        if non_empty_count == 1 && !refitted_single {
            refitted_single = true;
            let idx = committed.iter().position(|l| !l.events.is_empty()).unwrap();
            let line = std::mem::take(&mut committed[idx].events);
            let as_buf: Vec<BufferedEvent> = line
                .into_iter()
                .map(|e| {
                    if !e.collapsed_ids.is_empty() {
                        BufferedEvent::CollapsedLine {
                            meta: e.meta,
                            ids: e.collapsed_ids,
                            raw_bytes: e.raw_bytes,
                        }
                    } else if e.is_marker {
                        BufferedEvent::Oversized {
                            meta: e.meta,
                            raw_bytes: e.raw_bytes,
                        }
                    } else {
                        BufferedEvent::Full {
                            meta: e.meta,
                            val: e.val,
                            raw_bytes: e.raw_bytes,
                        }
                    }
                })
                .collect();
            let (refitted, _) = fit_first_line(as_buf, exact_event_budget, cancel)?;
            committed[idx].events = refitted;
            continue;
        }
        anyhow::bail!(
            "transcript request's max_bytes ({max_bytes}) is too small for the response envelope"
        );
    }
}

/// Serializes a shaped event using the exact same `OP_TRANSCRIPT` bounded
/// JSON + base64 backstop pipeline, returning a compact omitted marker map if
/// the event exceeds `max_bytes`.
/// Converts a shaped event into its bounded JSON object map (or compact omitted
/// marker when oversized or on unexpected serialization error, so no event is
/// ever silently dropped).
pub(crate) fn event_to_bounded_map(
    e: Event,
    max_bytes: usize,
) -> serde_json::Map<String, serde_json::Value> {
    let fallback_meta = EventMeta::from_event(&e);
    match BufferedEvent::from_event(e, max_bytes) {
        Ok(BufferedEvent::Full {
            val: serde_json::Value::Object(map),
            ..
        }) => map,
        Ok(BufferedEvent::Oversized { meta, raw_bytes }) => {
            let (val, _) = meta.to_omitted_marker(raw_bytes);
            match val {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
        Ok(_) => {
            eprintln!(
                "agent bus: transcript event (id={}) did not serialize as a JSON object",
                fallback_meta.id
            );
            match fallback_meta.to_omitted_marker(0).0 {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
        Err(err) => {
            eprintln!(
                "agent bus: transcript event (id={}) failed to serialize: {err:#}",
                fallback_meta.id
            );
            match fallback_meta.to_omitted_marker(0).0 {
                serde_json::Value::Object(map) => map,
                _ => serde_json::Map::new(),
            }
        }
    }
}
