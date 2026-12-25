//! Transcript event shaping (`--talk`, `--results`, `--scrub`, bounded RPC
//! field capping), cursor skip predicates, turn tracking, and Claude Stop-hook
//! provisional reply helpers.

use agent_base::gostd::strconv;
use agent_service::{STATE_KEY_RESULT, STATE_KEY_TRANSCRIPT};
use agent_store::{Store, Time};
use agent_transcript::{self as transcript, Event, Finals, Parser, TurnRef};
use jiff::Timestamp;

use super::resolve::same_path;
use super::token::{PendingProvisional, ProvisionalCursor, time_from_unix_nanos};

/// Maximum serialized byte size of individual tool/system payload fields
/// (`tool.result.output`, `tool.input`, `tool.detail`, `tool.file.text`,
/// `tool.meta`, and `system.data`) on the bounded `OP_TRANSCRIPT` /
/// `control.sock` RPC shape. Larger fields are truncated with a
/// `"... [truncated N bytes]"` note so any missed image shape can at worst
/// produce a small fragment.
pub(crate) const MAX_RPC_TOOL_BYTES: usize = 8 << 10;

/// What --talk, --results, --scrub, and bounded RPC shaping leave out of the stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    /// Only prompts, replies and tool calls.
    pub talk: bool,
    pub results: Results,
    /// Scrub each event (logs::redact_event).
    pub scrub: bool,
    /// Bounded RPC shape (`OP_TRANSCRIPT` / `control.sock`): drops request
    /// blobs and `tool.result.structured`, and caps tool text/JSON fields at
    /// `MAX_RPC_TOOL_BYTES`. Local CLI commands leave this `false`.
    pub rpc_bounded: bool,
}

/// How much of a tool's result an event carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Results {
    /// Its text and the harness's structured copy, as the transcript has them.
    #[default]
    Whole,
    /// Its text, or the structured copy when there is no text: each result
    /// once.
    Once,
    /// Its status only.
    None,
}

impl Results {
    /// --results' value; --talk alone means none.
    pub(crate) fn parse(v: &str, talk_default: bool) -> anyhow::Result<Results> {
        Self::parse_with_label(v, talk_default, "--results")
    }

    /// Parses a results retention value using `label` in error messages so RPC
    /// handlers report RPC field names rather than CLI flags.
    pub(crate) fn parse_with_label(
        v: &str,
        talk_default: bool,
        label: &str,
    ) -> anyhow::Result<Results> {
        if talk_default {
            return Ok(Results::None);
        }
        match v {
            "whole" => Ok(Results::Whole),
            "once" => Ok(Results::Once),
            "none" => Ok(Results::None),
            _ => anyhow::bail!("{label} {}: give whole, once or none", strconv::quote(v)),
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Results::Whole => "whole",
            Results::Once => "once",
            Results::None => "none",
        }
    }
}

impl Shape {
    /// e as the stream writes it, or None for an event it leaves out.
    pub(crate) fn apply(&self, mut e: Event) -> Option<Event> {
        if self.talk && e.prompt.is_none() && e.say.is_none() && e.tool.is_none() {
            return None;
        }
        if self.rpc_bounded {
            // OP_TRANSCRIPT never serves request blobs or `tool.result.structured`.
            // Drop them before redaction to avoid spending work on discarded blobs.
            if e.kind == transcript::KIND_REQUEST || e.request.is_some() {
                return None;
            }
            if let Some(r) = e.tool.as_mut().and_then(|t| t.result.as_mut()) {
                r.structured = None;
            }
        }
        if self.scrub {
            super::super::logs::redact_event(&mut e);
        }
        if self.talk
            && let Some(t) = &mut e.tool
        {
            // A call in one line: what it was about, not all it was sent.
            t.input = None;
        }
        if let Some(r) = e.tool.as_mut().and_then(|t| t.result.as_mut()) {
            match self.results {
                Results::Whole => {}
                Results::Once => {
                    if !r.output.is_empty() {
                        r.structured = None;
                    }
                }
                Results::None => {
                    r.output.clear();
                    r.structured = None;
                }
            }
        }
        if self.rpc_bounded {
            bound_rpc_event(&mut e);
        }
        Some(e)
    }
}

/// Truncates `s` on a UTF-8 char boundary so the result (including the
/// `"\n... [truncated N bytes]"` footer) fits within `max_bytes`.
fn cap_utf8_str(s: &str, max_bytes: usize) -> Option<String> {
    if s.len() <= max_bytes {
        return None;
    }
    let mut keep = max_bytes;
    for _ in 0..4 {
        let omitted = s.len().saturating_sub(keep);
        let suffix_len = format!("\n... [truncated {omitted} bytes]").len();
        let budget = max_bytes.saturating_sub(suffix_len);
        let next_keep = s.floor_char_boundary(budget);
        if next_keep == keep {
            break;
        }
        keep = next_keep;
    }
    let omitted = s.len().saturating_sub(keep);
    Some(format!("{}\n... [truncated {omitted} bytes]", &s[..keep]))
}

fn cap_utf8_in_place(s: &mut String, max_bytes: usize) {
    if let Some(capped) = cap_utf8_str(s, max_bytes) {
        *s = capped;
    }
}

fn cap_json_strings(v: &mut serde_json::Value, per_string_cap: usize) {
    match v {
        serde_json::Value::String(s) => cap_utf8_in_place(s, per_string_cap),
        serde_json::Value::Array(arr) => {
            for item in arr {
                cap_json_strings(item, per_string_cap);
            }
        }
        serde_json::Value::Object(map) => {
            for val in map.values_mut() {
                cap_json_strings(val, per_string_cap);
            }
        }
        _ => {}
    }
}

fn capped_json_fallback(src: &str, orig_len: usize, max_bytes: usize) -> transcript::RawJson {
    let mut preview_budget = (max_bytes / 2).min(src.len());
    loop {
        let keep = src.floor_char_boundary(preview_budget);
        let omitted = orig_len.saturating_sub(keep);
        let preview = format!("{}\n... [truncated {omitted} bytes]", &src[..keep]);
        let obj = serde_json::json!({
            "_truncated": true,
            "_omitted_bytes": omitted,
            "preview": preview,
        });
        if let Ok(s) = serde_json::to_string(&obj)
            && s.len() <= max_bytes
            && let Ok(raw) = transcript::RawJson::from_json_string(s)
        {
            return raw;
        }
        if preview_budget == 0 {
            let minimal = serde_json::json!({
                "_truncated": true,
                "_omitted_bytes": orig_len,
            })
            .to_string();
            return transcript::RawJson::from_json_string(minimal)
                .expect("valid minimal truncation json");
        }
        preview_budget /= 2;
    }
}

/// Bounds an arbitrary `RawJson` field (e.g., `tool.input` or `system.data`) to
/// `<= max_bytes`, preserving structured JSON keys whenever capping string
/// leaves brings the object within budget, and otherwise returning a compact
/// truncation summary object.
fn cap_rpc_json_field(raw: transcript::RawJson, max_bytes: usize) -> transcript::RawJson {
    let src = raw.as_str();
    if src.len() <= max_bytes {
        return raw;
    }
    let orig_len = src.len();
    if let Ok(orig_val) = serde_json::from_str::<serde_json::Value>(src) {
        for str_cap in [(max_bytes / 2).max(256), (max_bytes / 4).max(128)] {
            let mut candidate = orig_val.clone();
            cap_json_strings(&mut candidate, str_cap);
            if let Ok(compact) = serde_json::to_string(&candidate)
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
    }
    capped_json_fallback(src, orig_len, max_bytes)
}

/// Bounds `tool.meta` to `<= max_bytes`. For large `Edit` diffs where
/// `meta.patch` pushes `meta` over budget, strips `patch` (and `ranges` if
/// still oversized) while preserving numeric summary fields (`added`,
/// `removed`, `lines`, etc.) so wall badges remain intact.
fn cap_rpc_meta_field(raw: transcript::RawJson, max_bytes: usize) -> transcript::RawJson {
    let src = raw.as_str();
    if src.len() <= max_bytes {
        return raw;
    }
    if let Ok(serde_json::Value::Object(mut map)) = serde_json::from_str::<serde_json::Value>(src) {
        if let Some(patch) = map.remove("patch") {
            let patch_bytes = serde_json::to_string(&patch).map_or(0, |s| s.len());
            map.insert("patch_truncated".into(), serde_json::Value::Bool(true));
            map.insert("patch_omitted_bytes".into(), serde_json::json!(patch_bytes));
            if let Ok(compact) = serde_json::to_string(&serde_json::Value::Object(map.clone()))
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
        if map.remove("ranges").is_some() {
            map.insert("ranges_truncated".into(), serde_json::Value::Bool(true));
            if let Ok(compact) = serde_json::to_string(&serde_json::Value::Object(map))
                && compact.len() <= max_bytes
                && let Ok(out) = transcript::RawJson::from_json_string(compact)
            {
                return out;
            }
        }
    }
    cap_rpc_json_field(raw, max_bytes)
}

/// Applies the bounded RPC shape to an already-scrubbed event: drops request
/// blobs and `tool.result.structured`, and caps tool inputs, outputs,
/// `detail`, `file.text`, `meta`, and `system.data` at `MAX_RPC_TOOL_BYTES`.
fn bound_rpc_event(e: &mut Event) {
    e.request = None;
    if let Some(t) = &mut e.tool {
        cap_utf8_in_place(&mut t.tool_summary.detail, MAX_RPC_TOOL_BYTES);
        if let Some(input) = t.input.take() {
            t.input = Some(cap_rpc_json_field(input, MAX_RPC_TOOL_BYTES));
        }
        if let Some(meta) = t.tool_summary.meta.take() {
            t.tool_summary.meta = Some(cap_rpc_meta_field(meta, MAX_RPC_TOOL_BYTES));
        }
        if let Some(f) = &mut t.tool_summary.file {
            cap_utf8_in_place(&mut f.text, MAX_RPC_TOOL_BYTES);
        }
        if let Some(r) = &mut t.result {
            r.structured = None;
            cap_utf8_in_place(&mut r.output, MAX_RPC_TOOL_BYTES);
        }
    }
    if let Some(s) = &mut e.system
        && let Some(data) = s.data.take()
    {
        s.data = Some(cap_rpc_json_field(data, MAX_RPC_TOOL_BYTES));
    }
}

/// Exact `(at, seq)` skip predicate shared by `OP_TRANSCRIPT` and `stream.sock`:
/// - `from < 0`: emit everything.
/// - `from >= 0 && from_seq < 0`: whole-line skip (`at <= from`).
/// - `from >= 0 && from_seq >= 0`: exact event skip (`at < from || (at == from && seq <= from_seq)`).
pub(crate) fn should_skip_event(from: i64, from_seq: i64, at: i64, seq: usize) -> bool {
    if from < 0 {
        return false;
    }
    if from_seq < 0 {
        return at <= from;
    }
    at < from || (at == from && (seq as i64) <= from_seq)
}

/// Identifies the index where Claude rewind abandon-only updates begin in a
/// single parsed source line's emitted events.
pub(crate) fn abandon_suffix_start(events: &[Event]) -> Option<usize> {
    let has_prompt_add = events
        .iter()
        .any(|e| e.op == transcript::OP_ADD && e.kind == transcript::KIND_PROMPT);
    if has_prompt_add {
        events.iter().position(|e| {
            e.op == transcript::OP_UPDATE && e.abandoned && e.kind == transcript::KIND_PROMPT
        })
    } else {
        None
    }
}

/// Merges one parsed event through `Finals` and updates the current `(turn, turn_at)`.
pub(crate) fn merge_and_track_turn(
    finals: &mut Finals,
    raw: Event,
    turn: &mut Option<TurnRef>,
    turn_at: &mut Option<Timestamp>,
) -> Event {
    let e = finals.merge(raw);
    if e.kind != transcript::KIND_REQUEST
        && let Some(t) = &e.turn
        && turn.as_ref().is_none_or(|prev| prev.id != t.id)
    {
        *turn = Some(t.clone());
        *turn_at = e.time();
    }
    e
}

/// Applies slim-abandon stripping for rewind suffix updates or regular `Shape::apply`.
pub(crate) fn shape_parsed_event(
    e: Event,
    idx: usize,
    abandon_suffix: Option<usize>,
    shape: &Shape,
) -> Option<Event> {
    let is_slim_abandon = abandon_suffix.is_some_and(|start| idx >= start)
        && e.op == transcript::OP_UPDATE
        && e.abandoned;
    if is_slim_abandon {
        slim_abandon_event(e, shape.talk)
    } else {
        shape.apply(e)
    }
}

/// Seeds a caller's HMAC-verified [`ProvisionalCursor`] into `Finals` and
/// `stop_at` once parsing reaches `pend.pos_at` (or immediately for an idle
/// `stop_ns`-only cursor). Returns `true` when caller-supplied state was seeded.
pub(crate) fn seed_provisional_cursor_at(
    seeded: &mut bool,
    reader_prov: Option<&ProvisionalCursor>,
    pos_at: i64,
    turn: Option<&TurnRef>,
    finals: &mut Finals,
    stop_at: &mut Time,
    active_pending: &mut Option<(String, String, PendingProvisional)>,
) -> bool {
    if *seeded {
        return false;
    }
    let Some(rp) = reader_prov else {
        *seeded = true;
        return false;
    };
    match &rp.pending {
        Some(pend) => {
            if pos_at < pend.pos_at {
                return false;
            }
            *seeded = true;
            if let Some(t) = turn
                && let Some(id) = finals.seed_waiting_hash(&t.id, pend.n, pend.text_hash)
            {
                *active_pending = Some((t.id.clone(), id, pend.clone()));
            }
            let t_stop = time_from_unix_nanos(rp.stop_ns);
            if t_stop.after(stop_at) {
                *stop_at = t_stop;
            }
            true
        }
        None => {
            *seeded = true;
            let t_stop = time_from_unix_nanos(rp.stop_ns);
            if t_stop.after(stop_at) {
                *stop_at = t_stop;
            }
            true
        }
    }
}

/// Strips duplicated payload bodies from a rewind abandon-only update while
/// preserving its `id`, `op: "update"`, `abandoned: true`, `kind`, and framing
/// fields, applying the `talk` kind filter before clearing payloads.
pub(crate) fn slim_abandon_event(mut e: Event, talk: bool) -> Option<Event> {
    if talk
        && e.kind != transcript::KIND_PROMPT
        && e.kind != transcript::KIND_SAY
        && e.kind != transcript::KIND_TOOL
    {
        return None;
    }
    e.prompt = None;
    e.think = None;
    e.say = None;
    e.tool = None;
    e.system = None;
    e.request = None;
    Some(e)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn provisional_event_for_store(
    store: &Store,
    agent: &str,
    path: &str,
    finals: &mut Finals,
    p: &Parser,
    turn: Option<&TurnRef>,
    turn_at: Option<Timestamp>,
    stop_at: &mut Time,
) -> Option<(Event, String, String, Time)> {
    let turn = turn?;
    let entries = store.list_state(agent).ok()?;
    let mut result = None;
    let mut current = false;
    for e in entries {
        if e.key == STATE_KEY_RESULT {
            result = Some(e);
        } else if e.key == STATE_KEY_TRANSCRIPT {
            current = same_path(&e.value, path);
        }
    }
    let result = result?;
    if result.value.is_empty() || !current || !result.updated_at.after(stop_at) {
        return None;
    }
    *stop_at = result.updated_at;
    if let Some(turn_at) = turn_at
        && result.updated_at.timestamp() < turn_at
    {
        return None;
    }
    let pos = p.pos();
    let ts = result.updated_at.utc().format_rfc3339_nano();
    let mut e = finals.provisional(&turn.id, &result.value, &ts, pos)?;
    e.seq = pos.seq;
    Some((e, result.value, turn.id.clone(), result.updated_at))
}
