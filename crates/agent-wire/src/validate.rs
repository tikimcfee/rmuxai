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

/// Reserved sender label used by the message log for long-message handover
/// copies; no new agent may take this name.
pub const HANDOVER_SENDER: &str = "send";

/// Valid reasoning effort levels accepted by `spawn --effort`, `config.json`
/// `spawn.effort`, and `agent-roster` (single canonical list).
pub const SPAWN_EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// Reports whether `name` can be used for a new agent (spawn, adopt):
/// `validate_agent` plus refusing the reserved handover sender `"send"`.
pub fn validate_new_agent_name(name: &str) -> Result<(), WireError> {
    if !is_valid_name(name) {
        return Err(WireError(format!(
            "invalid agent name {}: use letters, digits, '-' and '_', starting with a letter or digit",
            quote_wire(name)
        )));
    }
    if name == HANDOVER_SENDER {
        return Err(WireError(format!(
            "agent name {} is reserved: the message log stores a long message's handover copy as sent by it",
            quote_wire(name)
        )));
    }
    Ok(())
}

/// Validates a backend name for spawn: non-empty, no leading/trailing
/// whitespace, no control characters, and at most 128 raw bytes (accepts
/// built-in backends and custom `--backend-config` names).
pub fn validate_backend_name(backend: &str) -> Result<(), WireError> {
    if backend.is_empty()
        || backend.len() > 128
        || backend != backend.trim()
        || backend.chars().any(|c| c.is_control())
    {
        return Err(WireError(format!(
            "invalid backend name {}: must be non-empty, at most 128 bytes, without control characters or leading/trailing whitespace",
            quote_wire(backend)
        )));
    }
    Ok(())
}

/// Validates a model name or alias (`^[A-Za-z0-9][A-Za-z0-9._:/@\[\]+-]{0,127}$`).
pub fn validate_model(model: &str) -> Result<(), WireError> {
    let mut bytes = model.bytes();
    let valid = !model.is_empty()
        && model.len() <= 128
        && bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
        && bytes.all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'.' | b'_' | b':' | b'/' | b'@' | b'[' | b']' | b'+' | b'-'
                )
        });
    if !valid {
        return Err(WireError(format!(
            "invalid model {}: a model name is letters, digits and . _ : / @ [ ] + -, starting with a letter or digit",
            quote_wire(model)
        )));
    }
    Ok(())
}

/// Validates a reasoning effort level against [`SPAWN_EFFORTS`].
pub fn validate_effort(effort: &str) -> Result<(), WireError> {
    if !SPAWN_EFFORTS.contains(&effort) {
        return Err(WireError(format!(
            "invalid effort {}: use {}",
            quote_wire(effort),
            SPAWN_EFFORTS.join(", ")
        )));
    }
    Ok(())
}

/// Validates a fleet task item ID (`<host>-t<n>`, parsed from the rightmost
/// `-t` so hyphenated hostnames work), refusing control characters, leading
/// zeros, and invalid host prefixes.
pub fn validate_task_id(id: &str) -> Result<(&str, i64), WireError> {
    if id.is_empty() || id.chars().any(|c| c.is_control()) {
        return Err(WireError(format!(
            "invalid task id {id:?}: expected <host>-t<n>"
        )));
    }
    let Some((prefix, num_str)) = id.rsplit_once("-t") else {
        return Err(WireError(format!(
            "invalid task id {id:?}: expected <host>-t<n>"
        )));
    };
    if prefix.is_empty() || num_str.is_empty() {
        return Err(WireError(format!(
            "invalid task id {id:?}: expected <host>-t<n>"
        )));
    }
    validate_host(prefix)?;
    if num_str.starts_with('0') || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(WireError(format!(
            "invalid task id {id:?}: sequence must be a positive integer"
        )));
    }
    let seq: i64 = num_str
        .parse()
        .map_err(|_| WireError(format!("invalid task id {id:?}: sequence out of range")))?;
    if seq <= 0 {
        return Err(WireError(format!(
            "invalid task id {id:?}: sequence must be positive"
        )));
    }
    Ok((prefix, seq))
}

/// Validates a spawn working directory on the wire: must be an absolute path
/// (`/...`), `"~"`, or `"~/..."` (expanded to the target host's home dir on
/// that host); refuses `"~user/..."`, relative paths, and NUL bytes.
pub fn validate_spawn_cwd(cwd: &str) -> Result<(), WireError> {
    if cwd.is_empty() || cwd.bytes().any(|b| b == 0) {
        return Err(WireError(format!(
            "invalid cwd {}: give an absolute path or \"~/...\"",
            quote_wire(cwd)
        )));
    }
    if cwd.starts_with('/') || cwd == "~" || cwd.starts_with("~/") {
        return Ok(());
    }
    if cwd.starts_with('~') {
        return Err(WireError(format!(
            "invalid cwd {}: \"~user\" paths are not supported; use \"~\", \"~/...\", or an absolute path",
            quote_wire(cwd)
        )));
    }
    Err(WireError(format!(
        "invalid cwd {}: give an absolute path or \"~/...\"",
        quote_wire(cwd)
    )))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_new_agent_name_rules() {
        assert!(validate_new_agent_name("claude-1").is_ok());
        assert!(validate_new_agent_name("w_2").is_ok());
        assert!(validate_new_agent_name("Send").is_ok());
        assert!(validate_new_agent_name("send").is_err());
        assert!(validate_new_agent_name("").is_err());
        assert!(validate_new_agent_name("-bad").is_err());
        assert!(validate_new_agent_name("a/b").is_err());
    }

    #[test]
    fn validate_backend_name_rules() {
        for ok in ["claude", "agy", "aider", "shell", "my-custom_backend.v2"] {
            assert!(validate_backend_name(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "   ",
            " claude",
            "claude ",
            &format!("{}a", " ".repeat(200)),
            "bad\nname",
            "bad\0name",
            &"x".repeat(129),
        ] {
            assert!(validate_backend_name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn validate_model_and_effort_rules() {
        for ok in [
            "opus",
            "claude-opus-4-6[1m]",
            "anthropic/claude-3.7:sonnet+v1@2026",
        ] {
            assert!(validate_model(ok).is_ok(), "{ok}");
        }
        for bad in ["", "-bad", "bad model", "bad\n", &"a".repeat(129)] {
            assert!(validate_model(bad).is_err(), "{bad:?}");
        }
        for ok in SPAWN_EFFORTS {
            assert!(validate_effort(ok).is_ok(), "{ok}");
        }
        for bad in ["", "HIGH", "ultra", "none"] {
            assert!(validate_effort(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn validate_task_id_rules() {
        assert_eq!(validate_task_id("hub-t1").unwrap(), ("hub", 1));
        assert_eq!(validate_task_id("my-host-t42").unwrap(), ("my-host", 42));
        for bad in ["", "hub-t0", "hub-t01", "hub-1", "-t1", "hub-t", "hub-t1\n"] {
            assert!(validate_task_id(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn validate_spawn_cwd_rules() {
        for ok in ["/", "/home/user/dev", "~", "~/", "~/dev/proj"] {
            assert!(validate_spawn_cwd(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "relative/path",
            "./here",
            "~alice",
            "~alice/dev",
            "/bad\0path",
        ] {
            assert!(validate_spawn_cwd(bad).is_err(), "{bad:?}");
        }
    }
}
