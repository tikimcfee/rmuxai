//! Pure-ASCII wire name validation (zero regex / I/O dependencies).

use std::fmt;

/// Error returned when a wire field fails structural validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireError(pub String);

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WireError {}

/// Formats `s` as a double-quoted string matching Go's `strconv.Quote` for
/// ASCII and control characters in validation error messages.
pub(crate) fn quote_wire(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\x0b' => out.push_str("\\v"),
            c if c.is_control() => {
                let code = c as u32;
                if code < 0x100 {
                    out.push_str(&format!("\\x{code:02x}"));
                } else if code < 0x1_0000 {
                    out.push_str(&format!("\\u{code:04x}"));
                } else {
                    out.push_str(&format!("\\U{code:08x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Reports whether `s` matches `^[A-Za-z0-9][A-Za-z0-9_-]*$` (host/agent/bot name).
pub fn is_valid_name(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Reports whether `host` can be used as a host name on the wire.
pub fn validate_host(host: &str) -> Result<(), WireError> {
    if !is_valid_name(host) {
        return Err(WireError(format!(
            "invalid host name {}: use letters, digits, '-' and '_'",
            quote_wire(host)
        )));
    }
    Ok(())
}

/// Reports whether `name` can be used as an agent name on the wire.
pub fn validate_agent(name: &str) -> Result<(), WireError> {
    if !is_valid_name(name) {
        return Err(WireError(format!(
            "invalid agent name {}",
            quote_wire(name)
        )));
    }
    Ok(())
}

/// A display client's name: `^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`.
pub fn validate_client(name: &str) -> Result<(), WireError> {
    let valid = !name.is_empty() && name.len() <= 64 && is_valid_name(name);
    if !valid {
        return Err(WireError(format!(
            "invalid client name {} (a letter or digit, then letters, digits, _ or -; at most 64)",
            quote_wire(name)
        )));
    }
    Ok(())
}

/// A bot's name (`--for-bot`): checked as an agent name is.
pub fn validate_bot(name: &str) -> Result<(), WireError> {
    if !is_valid_name(name) {
        return Err(WireError(format!("invalid bot name {}", quote_wire(name))));
    }
    Ok(())
}

/// A termd terminal or namespace name: `^[A-Za-z0-9][A-Za-z0-9._@:-]{0,127}$`.
pub fn validate_terminal(name: &str, what: &str) -> Result<(), WireError> {
    let mut bytes = name.bytes();
    let valid = !name.is_empty()
        && name.len() <= 128
        && bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
        && bytes
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'@' | b':' | b'-'));
    if !valid {
        return Err(WireError(format!(
            "invalid {what} name {}",
            quote_wire(name)
        )));
    }
    Ok(())
}

/// Validates a transcript `session_id` (bare or `<harness>:<id>`, e.g. a
/// Claude/agy/Kimi UUID, Claude `agent-<id>`, or Kimi `<uuid>:<agent>`).
///
/// Enforces `1..=MAX_TRANSCRIPT_SESSION_ID` bytes of `[A-Za-z0-9._:-]` with
/// 1..=3 non-empty `:`-separated segments each starting with `[A-Za-z0-9]`,
/// no `..`, and no `.jsonl` filename suffix.
pub fn validate_transcript_session_id(id: &str) -> Result<(), WireError> {
    let max_len = crate::transcript::MAX_TRANSCRIPT_SESSION_ID;
    let chars_ok = !id.is_empty()
        && id.len() <= max_len
        && !id.contains("..")
        && !(id.len() >= 6 && id[id.len() - 6..].eq_ignore_ascii_case(".jsonl"))
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'));
    let segs_ok = chars_ok && {
        let mut count = 0usize;
        let mut ok = true;
        for seg in id.split(':') {
            count += 1;
            if count > 3 || seg.is_empty() || !seg.as_bytes()[0].is_ascii_alphanumeric() {
                ok = false;
                break;
            }
        }
        ok && count >= 1
    };
    if !segs_ok {
        return Err(WireError(format!(
            "invalid session_id {}: use 1 to {max_len} letters, digits, '.', '_', '-' or ':' (no paths)",
            quote_wire(id)
        )));
    }
    Ok(())
}
