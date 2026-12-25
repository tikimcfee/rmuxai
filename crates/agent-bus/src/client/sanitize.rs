//! Terminal control-character sanitization for generic JSON documents,
//! nested `tool_input` payloads, scalar compile-time witnesses, and transcript
//! responses/stream frames.

use agent_wire::text::{needs_terminal_sanitize, sanitize_terminal, sanitize_terminal_in_place};

use crate::contract::{TranscriptResponse, TranscriptSession, TranscriptStreamFrame};

pub(super) fn clean(s: &str) -> String {
    sanitize_terminal(s)
}

/// Sanitizes every string in a JSON document in place, keys included. Clean
/// strings and objects whose keys are all clean incur zero allocations.
pub(crate) fn clean_json(v: &mut serde_json::Value) {
    clean_json_inner(v, false);
}

/// Single-pass variant of [`clean_json`] that also sanitizes nested
/// JSON-encoded `"tool_input"` string fields in place (for `fleet`, `manage`,
/// and `call_raw` replies).
pub(super) fn clean_json_with_tool_inputs(v: &mut serde_json::Value) {
    clean_json_inner(v, true);
}

fn clean_json_inner(v: &mut serde_json::Value, clean_tool_inputs: bool) {
    match v {
        serde_json::Value::String(s) => sanitize_terminal_in_place(s),
        serde_json::Value::Array(a) => {
            for item in a {
                clean_json_inner(item, clean_tool_inputs);
            }
        }
        serde_json::Value::Object(o) => clean_json_map(o, clean_tool_inputs),
        _ => {}
    }
}

fn clean_json_map(o: &mut serde_json::Map<String, serde_json::Value>, clean_tool_inputs: bool) {
    if o.keys().any(|k| needs_terminal_sanitize(k)) {
        let old = std::mem::take(o);
        for (mut k, mut val) in old {
            sanitize_terminal_in_place(&mut k);
            if clean_tool_inputs && k == "tool_input" {
                if let serde_json::Value::String(s) = &mut val {
                    clean_tool_input_in_place(s);
                } else {
                    clean_json_inner(&mut val, clean_tool_inputs);
                }
            } else {
                clean_json_inner(&mut val, clean_tool_inputs);
            }
            o.insert(k, val);
        }
    } else {
        for (k, val) in o.iter_mut() {
            if clean_tool_inputs
                && k == "tool_input"
                && let serde_json::Value::String(s) = val
            {
                clean_tool_input_in_place(s);
                continue;
            }
            clean_json_inner(val, clean_tool_inputs);
        }
    }
}

/// Sanitizes `tool_input` in place as raw text and — when it is JSON — inside
/// every decoded string value/key, so JSON-escaped control sequences
/// (`\u001b]52;...`) cannot survive into `format_tool_input` when the CLI
/// decodes `tool_input`. Fails closed (clears `s`) whenever strict `serde_json`
/// parsing fails on input that the more permissive `gojson` parser accepts (e.g.
/// lone surrogates, out-of-range numbers, or >128 nesting depth), while keeping
/// non-JSON / `… [truncated]` previews intact after raw control stripping.
pub(super) fn clean_tool_input_in_place(s: &mut String) {
    sanitize_terminal_in_place(s);
    if s.is_empty() {
        return;
    }
    match serde_json::from_str::<serde_json::Value>(s) {
        Ok(mut val) => {
            clean_json(&mut val);
            match serde_json::to_string(&val) {
                Ok(reencoded) => *s = reencoded,
                Err(_) => s.clear(),
            }
        }
        Err(_) if agent_base::gostd::json::valid(s.as_bytes()) => s.clear(),
        Err(_) => {}
    }
}

/// Compile-time witness that a wire field type cannot carry unsanitized strings.
///
/// Exhaustive struct destructuring in [`super::sanitize_wire::clean_host_view`]
/// and [`super::sanitize_wire::clean_fleet_host`] (zero `..` wildcards) paired
/// with [`assert_clean_scalar`] ensures adding a new field or changing a scalar
/// field's type to `String`/map fails to compile until explicitly sanitized.
pub(super) trait CleanScalar {}

impl CleanScalar for bool {}
impl CleanScalar for i32 {}
impl CleanScalar for i64 {}
impl CleanScalar for u32 {}
impl CleanScalar for u64 {}
impl CleanScalar for usize {}
impl CleanScalar for f64 {}
impl CleanScalar for agent_wire::Time {}
impl CleanScalar for agent_wire::Slice {}
impl CleanScalar for agent_wire::SessionState {}
impl CleanScalar for agent_wire::DoctorStatus {}
impl<T: CleanScalar> CleanScalar for Option<T> {}
impl<T: CleanScalar> CleanScalar for Vec<T> {}

const _: fn() = || {
    fn assert_copy<T: Copy>() {}
    assert_copy::<agent_wire::Time>();
    assert_copy::<agent_wire::Slice>();
    assert_copy::<agent_wire::SessionState>();
    assert_copy::<agent_wire::DoctorStatus>();
};

#[inline]
pub(super) fn assert_clean_scalar<T: CleanScalar>(_: &T) {}

#[inline]
pub(super) fn clean_opt_string(s: &mut Option<String>) {
    if let Some(inner) = s {
        sanitize_terminal_in_place(inner);
    }
}

#[inline]
pub(super) fn clean_vec_string(v: &mut [String]) {
    for s in v {
        sanitize_terminal_in_place(s);
    }
}

/// Sanitizes every key and value in a `BTreeMap<String, V>` in place.
/// Rebuilds the map only when at least one key needs sanitization (zero map
/// allocations on the clean fast path).
pub(super) fn clean_btree_keys<V>(
    map: &mut std::collections::BTreeMap<String, V>,
    mut clean_val: impl FnMut(&mut V),
) {
    if map.keys().any(|k| needs_terminal_sanitize(k)) {
        let old = std::mem::take(map);
        for (mut k, mut v) in old {
            sanitize_terminal_in_place(&mut k);
            clean_val(&mut v);
            map.insert(k, v);
        }
    } else {
        for v in map.values_mut() {
            clean_val(v);
        }
    }
}

fn clean_transcript_session(s: &mut TranscriptSession) {
    s.session_id = clean(&s.session_id);
    s.harness = clean(&s.harness);
    s.project = clean(&s.project);
    s.title = clean(&s.title);
    s.agent_name = clean(&s.agent_name);
    s.model = clean(&s.model);
    s.version = clean(&s.version);
    s.git_branch = clean(&s.git_branch);
    s.status = clean(&s.status);
    s.end_reason = clean(&s.end_reason);
    s.continued_in = clean(&s.continued_in);
    if let Some(p) = &mut s.parent_session {
        p.session_id = clean(&p.session_id);
        p.tool_id = clean(&p.tool_id);
    }
}

pub(super) fn clean_transcript_response(resp: &mut TranscriptResponse) {
    resp.agent = clean(&resp.agent);
    resp.session_token = clean(&resp.session_token);
    clean_transcript_session(&mut resp.session);
    for ev in &mut resp.events {
        clean_json(ev);
    }
}

/// Sanitizes every string field in a [`TranscriptStreamFrame`] received from
/// `stream.sock` `transcript/<agent>` (stripping terminal escapes and control
/// characters, matching [`super::RpcClient::transcript`]).
pub fn clean_transcript_stream_frame(frame: &mut TranscriptStreamFrame) {
    match frame {
        TranscriptStreamFrame::Session(s) => {
            clean_transcript_session(&mut s.session);
            s.session_token = clean(&s.session_token);
        }
        TranscriptStreamFrame::Event(map) => clean_json_map(map, false),
        TranscriptStreamFrame::SessionChanged(sc) => {
            clean_transcript_session(&mut sc.session);
            sc.session_token = clean(&sc.session_token);
        }
        TranscriptStreamFrame::End(end) => {
            end.reason = clean(&end.reason);
        }
        TranscriptStreamFrame::Error(err) => {
            err.code = clean(&err.code);
            err.message = clean(&err.message);
        }
    }
}
