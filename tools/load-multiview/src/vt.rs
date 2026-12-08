//! Streaming VT / UTF-8 / DEC-2026 / CRC32 tear validator and per-handle
//! protocol ordering verifier.

use serde_json::Value;

/// Expected g3d-termd 1.9 REPAINT recovery preamble (`P1-termd-1`).
pub const REPAINT_PREAMBLE: &[u8] = b"\x18\x1b\\\x1b[?2026l";

/// Standard IEEE CRC-32 (polynomial 0xedb88320) for marker integrity checks.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

/// Formats a verified steady-output marker line (`LD|<idx>|<seq>|<crc8>`).
/// At most ~22 ASCII bytes, so it never wraps even in a narrow 48-col transient PTY.
pub fn format_marker(term_idx: usize, seq: u64) -> String {
    let body = format!("LD|{term_idx}|{seq}");
    let cs = crc32(body.as_bytes());
    format!("{body}|{cs:08x}")
}

/// Validates a `LD|<idx>|<seq>|<crc8>` marker line; returns `Some(true)` if valid,
/// `Some(false)` if malformed/corrupted, or `None` if not a marker line.
pub fn check_marker(line: &str) -> Option<bool> {
    let trimmed = line.trim();
    if !trimmed.starts_with("LD|") {
        return None;
    }
    let mut parts = trimmed.split('|');
    let _tag = parts.next()?;
    let idx = parts.next();
    let seq = parts.next();
    let cs_hex = parts.next();
    if parts.next().is_some() {
        return Some(false);
    }
    let (Some(idx), Some(seq), Some(cs_hex)) = (idx, seq, cs_hex) else {
        return Some(false);
    };
    if idx.is_empty()
        || !idx.bytes().all(|b| b.is_ascii_digit())
        || seq.is_empty()
        || !seq.bytes().all(|b| b.is_ascii_digit())
        || cs_hex.len() != 8
    {
        return Some(false);
    }
    let Ok(got_cs) = u32::from_str_radix(cs_hex, 16) else {
        return Some(false);
    };
    let body = format!("LD|{idx}|{seq}");
    Some(crc32(body.as_bytes()) == got_cs)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VtState {
    Ground,
    Esc,
    EscIntermediate,
    Csi,
    Osc,
    OscEsc,
    Dcs,
    DcsEsc,
    SosPmApc,
    SosPmApcEsc,
}

/// Streaming VT, UTF-8, DEC 2026, and marker-CRC validator for a single handle.
#[derive(Debug)]
pub struct VtValidator {
    state: VtState,
    csi_buf: Vec<u8>,
    utf8_buf: Vec<u8>,
    line_buf: String,
    dec2026_depth: usize,
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub first_error: Option<String>,
}

impl Default for VtValidator {
    fn default() -> Self {
        Self::new()
    }
}

impl VtValidator {
    pub fn new() -> Self {
        Self {
            state: VtState::Ground,
            csi_buf: Vec::with_capacity(64),
            utf8_buf: Vec::with_capacity(4),
            line_buf: String::with_capacity(128),
            dec2026_depth: 0,
            frames_checked: 0,
            repaints_checked: 0,
            markers_checked: 0,
            torn_frames: 0,
            first_error: None,
        }
    }

    fn record_tear(&mut self, msg: impl Into<String>) {
        self.torn_frames += 1;
        if self.first_error.is_none() {
            self.first_error = Some(msg.into());
        }
    }

    /// Resets in-flight line/escape state on a lossy `EVENT lagged` or before `REPAINT`.
    pub fn reset_stream_state(&mut self) {
        self.state = VtState::Ground;
        self.csi_buf.clear();
        self.utf8_buf.clear();
        self.line_buf.clear();
        self.dec2026_depth = 0;
    }

    /// Validates an authoritative `REPAINT` frame.
    pub fn on_repaint(&mut self, bytes: &[u8]) {
        self.frames_checked += 1;
        self.repaints_checked += 1;
        self.reset_stream_state();
        if !bytes.starts_with(REPAINT_PREAMBLE) {
            self.record_tear(format!(
                "REPAINT missing 1.9 recovery preamble (got prefix {:?})",
                &bytes[..bytes.len().min(16)]
            ));
        }
        self.feed(bytes, true);
        if !self.utf8_buf.is_empty() {
            self.record_tear("REPAINT ended with truncated UTF-8 sequence");
            self.utf8_buf.clear();
        }
        if self.state != VtState::Ground {
            self.record_tear(format!(
                "REPAINT ended mid-escape in state {:?}",
                self.state
            ));
            self.state = VtState::Ground;
        }
        if self.dec2026_depth != 0 {
            self.record_tear(format!(
                "REPAINT ended with unbalanced DEC 2026 depth={}",
                self.dec2026_depth
            ));
            self.dec2026_depth = 0;
        }
        self.line_buf.clear();
    }

    /// Validates a live `OUTPUT` chunk.
    pub fn on_output(&mut self, bytes: &[u8]) {
        self.frames_checked += 1;
        self.feed(bytes, false);
    }

    fn flush_line(&mut self, is_repaint: bool) {
        if self.line_buf.is_empty() {
            return;
        }
        // On a REPAINT, libghostty-vt redraws the grid row-by-row; a line may
        // carry trailing spaces or an icon after `LD|...|crc8`. Extract the
        // marker token if present at the start of the row.
        let candidate = if let Some(rest) = self.line_buf.trim_start().strip_prefix("LD|") {
            let tok = rest.split_whitespace().next().unwrap_or("");
            Some(format!("LD|{tok}"))
        } else {
            None
        };
        if let Some(tok) = candidate {
            match check_marker(&tok) {
                Some(true) => self.markers_checked += 1,
                // During REPAINT, a row that was partially overwritten by a
                // narrow terminal resize could clip the tail; on live OUTPUT
                // any corrupted LD| marker is a definite tear.
                Some(false) if !is_repaint => {
                    self.record_tear(format!("corrupted marker in OUTPUT: {tok:?}"));
                }
                _ => {}
            }
        }
        self.line_buf.clear();
    }

    fn feed(&mut self, bytes: &[u8], is_repaint: bool) {
        for &b in bytes {
            // C0 CAN (0x18) / SUB (0x1a) abort any in-progress escape sequence.
            if b == 0x18 || b == 0x1a {
                self.state = VtState::Ground;
                self.csi_buf.clear();
                self.utf8_buf.clear();
                continue;
            }
            match self.state {
                VtState::Ground => self.feed_ground(b, is_repaint),
                VtState::Esc => match b {
                    b'[' => {
                        self.state = VtState::Csi;
                        self.csi_buf.clear();
                    }
                    b']' => self.state = VtState::Osc,
                    b'P' => self.state = VtState::Dcs,
                    b'X' | b'^' | b'_' => self.state = VtState::SosPmApc,
                    0x20..=0x2f => self.state = VtState::EscIntermediate,
                    0x30..=0x7e => self.state = VtState::Ground,
                    0x1b => self.state = VtState::Esc,
                    _ => self.state = VtState::Ground,
                },
                VtState::EscIntermediate => match b {
                    0x20..=0x2f => {}
                    0x30..=0x7e => self.state = VtState::Ground,
                    0x1b => self.state = VtState::Esc,
                    _ => self.state = VtState::Ground,
                },
                VtState::Csi => match b {
                    0x20..=0x3f => {
                        if self.csi_buf.len() < 64 {
                            self.csi_buf.push(b);
                        }
                    }
                    0x40..=0x7e => {
                        if self.csi_buf == b"?2026" {
                            if b == b'h' {
                                self.dec2026_depth += 1;
                            } else if b == b'l' {
                                self.dec2026_depth = self.dec2026_depth.saturating_sub(1);
                            }
                        } else if matches!(b, b'H' | b'f' | b'J' | b'K') {
                            // Cursor positioning or erase ends the current logical line.
                            self.flush_line(is_repaint);
                        }
                        self.csi_buf.clear();
                        self.state = VtState::Ground;
                    }
                    0x1b => {
                        self.csi_buf.clear();
                        self.state = VtState::Esc;
                    }
                    _ => {
                        // C0 inside CSI (e.g., NUL/BS/CR/LF) is ignored or executed in VT.
                        if b == b'\r' || b == b'\n' {
                            self.flush_line(is_repaint);
                        }
                    }
                },
                VtState::Osc => match b {
                    0x07 => self.state = VtState::Ground,
                    0x1b => self.state = VtState::OscEsc,
                    _ => {}
                },
                VtState::OscEsc => {
                    if b == b'\\' {
                        self.state = VtState::Ground;
                    } else if b == 0x1b {
                        self.state = VtState::OscEsc;
                    } else {
                        self.state = VtState::Ground;
                    }
                }
                VtState::Dcs => {
                    if b == 0x1b {
                        self.state = VtState::DcsEsc;
                    }
                }
                VtState::DcsEsc => {
                    if b == b'\\' {
                        self.state = VtState::Ground;
                    } else {
                        self.state = VtState::Dcs;
                    }
                }
                VtState::SosPmApc => {
                    if b == 0x1b {
                        self.state = VtState::SosPmApcEsc;
                    }
                }
                VtState::SosPmApcEsc => {
                    if b == b'\\' {
                        self.state = VtState::Ground;
                    } else {
                        self.state = VtState::SosPmApc;
                    }
                }
            }
        }
    }

    fn feed_ground(&mut self, b: u8, is_repaint: bool) {
        if b == 0x1b {
            if !self.utf8_buf.is_empty() {
                self.record_tear("truncated UTF-8 before ESC");
                self.utf8_buf.clear();
            }
            self.state = VtState::Esc;
            return;
        }
        if b < 0x80 {
            if !self.utf8_buf.is_empty() {
                self.record_tear("truncated UTF-8 before ASCII byte");
                self.utf8_buf.clear();
            }
            if b == b'\r' || b == b'\n' {
                self.flush_line(is_repaint);
            } else if (0x20..0x7f).contains(&b) && self.line_buf.len() < 512 {
                self.line_buf.push(b as char);
            }
            return;
        }
        // Incremental UTF-8 validation.
        self.utf8_buf.push(b);
        match std::str::from_utf8(&self.utf8_buf) {
            Ok(s) => {
                if self.line_buf.len() + s.len() <= 512 {
                    self.line_buf.push_str(s);
                }
                self.utf8_buf.clear();
            }
            Err(e) => {
                if e.error_len().is_some() || self.utf8_buf.len() >= 4 {
                    self.record_tear(format!("invalid UTF-8 sequence: {:?}", self.utf8_buf));
                    self.utf8_buf.clear();
                }
            }
        }
    }
}

/// High-level link state tracked for one mux subscription handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkPhase {
    Pending,
    Live {
        instance: String,
        generation: u64,
    },
    Reconnecting {
        reason: String,
    },
    Lost {
        reason: String,
    },
    Ended {
        ended_at_ms: Option<u64>,
        ended_at_approx: bool,
    },
}

/// Valid `EVENT link { state: "reconnecting", reason }` strings (`screen_mux.rs`).
pub const VALID_RECONNECT_REASONS: &[&str] = &[
    "host_offline",
    "waking",
    "network_changed",
    "bus_down",
    "termd_restart",
];

/// Valid `EVENT link { state: "lost", reason }` strings (`screen_mux.rs`, `t143`).
pub const VALID_LOST_REASONS: &[&str] = &["refused", "failed", "brain_failed", "namespace_reset"];

/// Checks protocol frame and event ordering invariants for a single mux handle.
#[derive(Debug)]
pub struct HandleOrderChecker {
    pub phase: LinkPhase,
    pub awaiting_repaint: bool,
    pub awaiting_upgrade_repaint: bool,
    pub saw_upgrade_role_before_repaint: bool,
    pub last_owner: Option<Value>,
    pub owner_seq_hwm: u64,
    pub owner_seq_checked: u64,
    pub last_role: Option<String>,
    pub saw_owner_since_last_size: bool,
    pub events_checked: u64,
    pub order_violations: u64,
    pub first_violation: Option<String>,
}

impl Default for HandleOrderChecker {
    fn default() -> Self {
        Self::new()
    }
}

impl HandleOrderChecker {
    pub fn new() -> Self {
        Self {
            phase: LinkPhase::Pending,
            awaiting_repaint: false,
            awaiting_upgrade_repaint: false,
            saw_upgrade_role_before_repaint: false,
            last_owner: None,
            owner_seq_hwm: 0,
            owner_seq_checked: 0,
            last_role: None,
            saw_owner_since_last_size: false,
            events_checked: 0,
            order_violations: 0,
            first_violation: None,
        }
    }

    fn violate(&mut self, msg: impl Into<String>) {
        self.order_violations += 1;
        if self.first_violation.is_none() {
            self.first_violation = Some(msg.into());
        }
    }

    pub fn on_event(&mut self, ev: &Value) {
        self.events_checked += 1;
        let kind = ev.get("ev").and_then(Value::as_str).unwrap_or("");
        match kind {
            "closed" => {
                self.violate("mux handle must never carry EVENT closed");
            }
            "link" => {
                let state = ev.get("state").and_then(Value::as_str).unwrap_or("");
                match state {
                    "live" => {
                        let instance = ev
                            .get("instance")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let generation = ev.get("generation").and_then(Value::as_u64).unwrap_or(0);
                        let (is_live_upgrade, reset_owner_seq) = match &self.phase {
                            LinkPhase::Live {
                                instance: prev_inst,
                                generation: prev_gen,
                            } => (
                                generation > *prev_gen,
                                generation != *prev_gen || instance != *prev_inst,
                            ),
                            _ => (false, true),
                        };
                        self.phase = LinkPhase::Live {
                            instance,
                            generation,
                        };
                        if reset_owner_seq {
                            self.owner_seq_hwm = 0;
                        }
                        self.awaiting_repaint = true;
                        if is_live_upgrade {
                            self.awaiting_upgrade_repaint = true;
                            // With t137 role-push, EVENT role {attach, reason:"upgrade"} may
                            // arrive either BEFORE link live (G+1) at the cut, or BETWEEN
                            // link live (G+1) and REPAINT. Preserve the flag if already seen.
                        } else {
                            self.awaiting_upgrade_repaint = false;
                            self.saw_upgrade_role_before_repaint = false;
                        }
                    }
                    "reconnecting" => {
                        let reason = ev
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        if !VALID_RECONNECT_REASONS.contains(&reason.as_str()) {
                            self.violate(format!(
                                "unexpected EVENT link reconnecting reason: {reason:?}"
                            ));
                        }
                        self.phase = LinkPhase::Reconnecting { reason };
                        self.awaiting_repaint = false;
                        self.awaiting_upgrade_repaint = false;
                        self.saw_upgrade_role_before_repaint = false;
                    }
                    "lost" => {
                        let reason = ev
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        if !VALID_LOST_REASONS.contains(&reason.as_str()) {
                            self.violate(format!("unexpected EVENT link lost reason: {reason:?}"));
                        }
                        self.phase = LinkPhase::Lost { reason };
                        self.awaiting_repaint = false;
                        self.awaiting_upgrade_repaint = false;
                    }
                    "ended" => {
                        let ended_at_ms = ev.get("ended_at_ms").and_then(Value::as_u64);
                        let ended_at_approx = ev
                            .get("ended_at_approx")
                            .and_then(Value::as_bool)
                            .unwrap_or(true);
                        self.phase = LinkPhase::Ended {
                            ended_at_ms,
                            ended_at_approx,
                        };
                        self.awaiting_repaint = false;
                        self.awaiting_upgrade_repaint = false;
                    }
                    other => self.violate(format!("unknown EVENT link state: {other:?}")),
                }
            }
            "role" => {
                // Accept t137/t145 roles: "watch" (downgrade), "attach" (upgrade or loss of
                // ownership), and "own" (take/recall/reinstatement), with optional reason
                // "upgrade" (only valid on downgrade from transient own at upgrade cut).
                let role = ev.get("role").and_then(Value::as_str).unwrap_or("");
                if !matches!(role, "watch" | "attach" | "own") {
                    self.violate(format!("unexpected EVENT role value: {role:?}"));
                } else {
                    self.last_role = Some(role.to_string());
                }
                if let Some(reason_val) = ev.get("reason")
                    && !reason_val.is_null()
                {
                    let reason = reason_val.as_str().unwrap_or("");
                    if reason != "upgrade" {
                        self.violate(format!("unexpected EVENT role reason: {reason:?}"));
                    } else if self.awaiting_upgrade_repaint
                        || matches!(self.phase, LinkPhase::Live { .. })
                    {
                        self.saw_upgrade_role_before_repaint = true;
                    }
                }
            }
            "owner" => {
                if !matches!(self.phase, LinkPhase::Live { .. }) {
                    self.violate(format!("EVENT owner arrived while {:?}", self.phase));
                }
                if let Some(seq_val) = ev.get("owner_seq")
                    && !seq_val.is_null()
                {
                    match seq_val.as_u64() {
                        Some(seq) if seq > 0 => {
                            self.owner_seq_checked += 1;
                            if seq < self.owner_seq_hwm {
                                self.violate(format!(
                                    "EVENT owner owner_seq regressed: {seq} < hwm {}",
                                    self.owner_seq_hwm
                                ));
                            } else {
                                self.owner_seq_hwm = seq;
                            }
                        }
                        Some(0) => {}
                        _ => {
                            self.violate(format!("invalid EVENT owner owner_seq: {seq_val}"));
                        }
                    }
                }
                self.last_owner = ev.get("owner").cloned();
                self.saw_owner_since_last_size = true;
            }
            "size" => {
                if !matches!(self.phase, LinkPhase::Live { .. }) {
                    self.violate(format!("EVENT size arrived while {:?}", self.phase));
                }
                self.saw_owner_since_last_size = false;
            }
            "error" => {
                // `unavailable` / `read_only` errors on handles are legal if input raced.
            }
            _ => {
                if !matches!(self.phase, LinkPhase::Live { .. }) {
                    self.violate(format!("EVENT {kind:?} arrived while {:?}", self.phase));
                }
            }
        }
    }

    pub fn on_repaint(&mut self) {
        self.events_checked += 1;
        if !matches!(self.phase, LinkPhase::Live { .. }) {
            self.violate(format!(
                "REPAINT arrived while {:?} (before EVENT link live)",
                self.phase
            ));
        }
        self.awaiting_repaint = false;
        self.awaiting_upgrade_repaint = false;
    }

    pub fn on_output(&mut self) {
        if !matches!(self.phase, LinkPhase::Live { .. }) {
            self.violate(format!("OUTPUT arrived while {:?}", self.phase));
        }
        if self.awaiting_repaint {
            self.violate("OUTPUT arrived after EVENT link live before REPAINT");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn marker_crc_roundtrip_and_corruption_detection() {
        let m = format_marker(7, 42);
        assert!(m.len() <= 24, "marker should stay compact: {m}");
        assert_eq!(check_marker(&m), Some(true));
        let mut bad = m.clone();
        bad.replace_range(m.len() - 1.., if m.ends_with('0') { "1" } else { "0" });
        assert_eq!(check_marker(&bad), Some(false));
        assert_eq!(check_marker("LD|7|42"), Some(false));
        assert_eq!(check_marker("plain text"), None);
    }

    #[test]
    fn vt_validator_accepts_valid_repaint_and_dec2026_output() {
        let mut v = VtValidator::new();
        let repaint = [REPAINT_PREAMBLE, b"\x1b[2J\x1b[Hhello \xe2\x97\x8f"].concat();
        v.on_repaint(&repaint);
        assert_eq!(v.torn_frames, 0, "{:?}", v.first_error);

        let m = format_marker(3, 100);
        let chunk = format!("\x1b[?2026h\x1b[38;5;42m{m}\x1b[0m \u{25cf}\r\n\x1b[?2026l");
        // Split across a multi-byte UTF-8 boundary and mid-CSI to test streaming.
        let bytes = chunk.as_bytes();
        v.on_output(&bytes[..10]);
        v.on_output(&bytes[10..bytes.len() - 6]);
        v.on_output(&bytes[bytes.len() - 6..]);
        assert_eq!(v.torn_frames, 0, "{:?}", v.first_error);
        assert_eq!(v.markers_checked, 1);
    }

    #[test]
    fn vt_validator_detects_missing_preamble_bad_utf8_and_bad_crc() {
        let mut v = VtValidator::new();
        v.on_repaint(b"no preamble here");
        assert_eq!(v.torn_frames, 1);

        let mut v2 = VtValidator::new();
        v2.on_output(&[0xff, 0xfe]);
        assert!(v2.torn_frames >= 1);

        let mut v3 = VtValidator::new();
        v3.on_output(b"LD|1|2|00000000\r\n");
        assert_eq!(v3.torn_frames, 1);
    }

    #[test]
    fn order_checker_accepts_both_upgrade_role_positions_and_rejects_violations() {
        // Position 1: link live (G+1) -> role attach (upgrade) -> REPAINT (current main)
        let mut c = HandleOrderChecker::new();
        c.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 1}));
        c.on_repaint();
        c.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 2}));
        c.on_event(&json!({"ev": "role", "role": "attach", "reason": "upgrade"}));
        c.on_repaint();
        assert_eq!(c.order_violations, 0, "{:?}", c.first_violation);
        assert!(c.saw_upgrade_role_before_repaint);

        // Position 2: role attach (upgrade) at cut -> link live (G+1) -> REPAINT (t137)
        let mut c2 = HandleOrderChecker::new();
        c2.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 1}));
        c2.on_repaint();
        c2.on_event(&json!({"ev": "role", "role": "attach", "reason": "upgrade"}));
        c2.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 2}));
        c2.on_repaint();
        assert_eq!(c2.order_violations, 0, "{:?}", c2.first_violation);
        assert!(c2.saw_upgrade_role_before_repaint);

        // Violations: REPAINT before link live, OUTPUT while reconnecting, EVENT closed
        let mut bad = HandleOrderChecker::new();
        bad.on_repaint();
        assert_eq!(bad.order_violations, 1);
        bad.on_event(&json!({"ev": "link", "state": "reconnecting", "reason": "host_offline"}));
        bad.on_output();
        assert_eq!(bad.order_violations, 2);
        bad.on_event(&json!({"ev": "closed"}));
        assert_eq!(bad.order_violations, 3);
    }

    #[test]
    fn order_checker_validates_owner_seq_hwm_role_transitions_and_link_reasons() {
        let mut c = HandleOrderChecker::new();
        c.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 1}));
        c.on_repaint();
        // t145 watch downgrade & attach upgrade
        c.on_event(&json!({"ev": "role", "role": "watch"}));
        c.on_event(&json!({"ev": "role", "role": "attach"}));
        c.on_event(&json!({"ev": "role", "role": "own"}));
        // Monotonic owner_seq
        c.on_event(&json!({"ev": "owner", "owner": {"conn": 2, "client": "a", "transient": false}, "owner_seq": 3}));
        c.on_event(&json!({"ev": "owner", "owner": null, "owner_seq": 4}));
        assert_eq!(c.order_violations, 0, "{:?}", c.first_violation);
        assert_eq!(c.owner_seq_checked, 2);
        assert_eq!(c.owner_seq_hwm, 4);

        // New generation resets owner_seq HWM so owner_seq=1 is legal again
        c.on_event(&json!({"ev": "link", "state": "live", "instance": "i1", "generation": 2}));
        c.on_repaint();
        c.on_event(&json!({"ev": "owner", "owner": null, "owner_seq": 1}));
        assert_eq!(c.order_violations, 0, "{:?}", c.first_violation);

        // Regressing owner_seq in same generation is a violation
        c.on_event(&json!({"ev": "owner", "owner": null, "owner_seq": 5}));
        c.on_event(&json!({"ev": "owner", "owner": null, "owner_seq": 4}));
        assert_eq!(c.order_violations, 1);

        // Unknown reconnecting/lost/role values are violations
        c.on_event(&json!({"ev": "link", "state": "reconnecting", "reason": "bogus_reason"}));
        assert_eq!(c.order_violations, 2);
        c.on_event(&json!({"ev": "link", "state": "lost", "reason": "mystery"}));
        assert_eq!(c.order_violations, 3);
        c.on_event(&json!({"ev": "role", "role": "admin"}));
        assert_eq!(c.order_violations, 4);
        c.on_event(&json!({"ev": "role", "role": "attach", "reason": "mystery"}));
        assert_eq!(c.order_violations, 5);
    }
}
