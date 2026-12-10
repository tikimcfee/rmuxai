//! Canonical zero-I/O fleet wire and display text sanitization.
//!
//! `rmuxai` (`agent-wire`) is the single authority for fleet identity and
//! display-text character filtering shared across `agent-base`, `agent-bus`,
//! `agent-service`, `agent-manager-core`, and display clients (`glyph3d-rs`).

/// Characters disallowed in identity and single-line store/display fields: all
/// Unicode control characters plus invisible, zero-width, bidi-reordering,
/// line/paragraph separator, and tag format characters that could forge or
/// disguise displayed text.
pub fn is_disallowed_identity_char(c: char) -> bool {
    if c.is_control() {
        return true;
    }
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{0600}'..='\u{0605}'
            | '\u{061C}'
            | '\u{06DD}'
            | '\u{070F}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08E2}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{2028}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{110BD}'
            | '\u{110CD}'
            | '\u{13430}'..='\u{1343F}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0000}'..='\u{E007F}'
    )
}

/// Returns true for C0 controls (`< 0x20`), DEL (`0x7F`), and C1 controls
/// (`0x80..=0x9F`).
#[inline]
pub fn is_terminal_control(c: char) -> bool {
    let u = c as u32;
    u < 0x20 || u == 0x7f || (0x80..=0x9f).contains(&u)
}

/// Characters unsafe in multiline display surfaces: every disallowed identity
/// character (C0/DEL/C1 controls plus invisible, zero-width, bidi-reordering,
/// line/paragraph separator, and tag format characters) except `\n` and `\t`.
#[inline]
pub fn is_unsafe_display_char(c: char) -> bool {
    c != '\n' && c != '\t' && is_disallowed_identity_char(c)
}

/// Fast check for whether `s` contains any character [`sanitize_terminal`]
/// would strip (C0 except `\n`/`\t`, DEL, or C1). Uses a byte scan on ASCII.
#[inline]
pub fn needs_terminal_sanitize(s: &str) -> bool {
    if s.is_ascii() {
        s.bytes()
            .any(|b| (b < 0x20 && b != b'\n' && b != b'\t') || b == 0x7f)
    } else {
        s.chars()
            .any(|r| r != '\n' && r != '\t' && is_terminal_control(r))
    }
}

/// Removes everything that could act on a terminal rather than print: ESC
/// (and so every escape sequence), other C0 controls except newline and tab,
/// carriage return, DEL, and C1 controls. For text from another host, which
/// may be hostile.
pub fn sanitize_terminal(s: &str) -> String {
    if !needs_terminal_sanitize(s) {
        return s.to_owned();
    }
    s.chars()
        .filter(|&r| r == '\n' || r == '\t' || !is_terminal_control(r))
        .collect()
}

/// In-place variant of [`sanitize_terminal`] that does zero allocation and
/// zero mutation when `s` is already clean.
pub fn sanitize_terminal_in_place(s: &mut String) {
    if needs_terminal_sanitize(s) {
        s.retain(|r| r == '\n' || r == '\t' || !is_terminal_control(r));
    }
}

/// Strips all [`is_disallowed_identity_char`] characters and clips `s` to at
/// most `max_bytes` UTF-8 bytes on a character boundary.
pub fn sanitize_single_line(s: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(s.len().min(max_bytes));
    for c in s.chars() {
        if is_disallowed_identity_char(c) {
            continue;
        }
        if out.len() + c.len_utf8() > max_bytes {
            break;
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_terminal_preserves_clean_and_strips_c0_del_c1() {
        assert_eq!(sanitize_terminal("hello\n\tworld"), "hello\n\tworld");
        assert!(!needs_terminal_sanitize("hello\n\tworld"));
        assert!(!needs_terminal_sanitize("héllo • → …"));

        let dirty = "a\x00b\x1b[31mc\rd\x7fe\u{0080}\u{009f}f\n\tg";
        assert!(needs_terminal_sanitize(dirty));
        assert_eq!(sanitize_terminal(dirty), "ab[31mcdef\n\tg");

        let mut owned = dirty.to_owned();
        sanitize_terminal_in_place(&mut owned);
        assert_eq!(owned, "ab[31mcdef\n\tg");
    }

    #[test]
    fn unsafe_display_char_keeps_newline_tab_strips_controls_and_bidi_cf() {
        assert!(!is_unsafe_display_char('\n'));
        assert!(!is_unsafe_display_char('\t'));
        assert!(!is_unsafe_display_char(' '));
        assert!(!is_unsafe_display_char('•'));

        for c in [
            '\r',
            '\x00',
            '\x1b',
            '\x7f',
            '\u{0085}',
            '\u{00AD}',
            '\u{034F}',
            '\u{200B}',
            '\u{2028}',
            '\u{202E}',
            '\u{2066}',
            '\u{FEFF}',
            '\u{E0001}',
        ] {
            assert!(
                is_unsafe_display_char(c),
                "expected unsafe: U+{:04X}",
                c as u32
            );
            assert!(
                is_disallowed_identity_char(c),
                "expected disallowed identity: U+{:04X}",
                c as u32
            );
        }
        assert!(is_disallowed_identity_char('\n'));
        assert!(is_disallowed_identity_char('\t'));
    }

    #[test]
    fn sanitize_single_line_strips_and_clips_on_char_boundary() {
        assert_eq!(
            sanitize_single_line("a\nb\tc\u{034F}\u{202E}d", 128),
            "abcd"
        );
        let wide = "漢".repeat(10); // 30 bytes
        assert_eq!(sanitize_single_line(&wide, 7), "漢漢");
        assert_eq!(sanitize_single_line(&wide, 0), "");
    }
}
