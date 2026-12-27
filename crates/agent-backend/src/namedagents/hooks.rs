//! Go `namedagents/hooks.go`: shared by the backends whose CLI reports
//! status through hooks (claude, agy).

use agent_base::types::PermissionResponse;
use agent_base::util::{strip_terminal_escapes, terminal_escape_len};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::gojson;

/// Bounds each hook; `agent report` is a local DB write.
pub(crate) const HOOK_TIMEOUT_SEC: i64 = 10;

/// Bounds Claude Code's `PostToolUse` hook, which also runs the index probe
/// (`[probe].timeout_ms`, default 20 s) so CPU reranking completes before the
/// harness kills the hook.
pub(crate) const POST_TOOL_USE_HOOK_TIMEOUT_SEC: i64 = 25;

/// A hook entry both CLIs' settings take.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct HookCommand {
    #[serde(rename = "type")]
    pub r#type: String,
    pub command: String,
    pub timeout: i64,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct HookMatcher {
    pub matcher: String,
    pub hooks: Vec<HookCommand>,
}

pub(crate) fn new_hook_command(command: String) -> HookCommand {
    HookCommand {
        r#type: "command".to_string(),
        command,
        timeout: HOOK_TIMEOUT_SEC,
    }
}

/// Keeps error details to a single readable line.
const MAX_DETAIL_LEN: usize = 120;

/// Bounds the tool input a report stores. Larger inputs (e.g. a Write of a
/// big file) aren't stored; the detail still names the call.
const MAX_TOOL_INPUT_LEN: usize = 64 << 10;

/// Renders a tool call as "tool: <what it's about>": the file, else the
/// most telling input, from the tool table. It is kept whole, line breaks
/// included, and paths stay absolute: for a permission prompt, it is what
/// an answer allows. `input` is the call's raw JSON (empty if none).
pub(crate) fn tool_summary(tool: &str, input: &[u8]) -> String {
    let s = agent_transcript::describe_tool(tool, input, "");
    let v = if !s.target.is_empty() {
        s.target
    } else {
        s.detail
    };
    if !v.is_empty() {
        return format!("{tool}: {v}");
    }
    tool.to_string()
}

/// Identifies a tool call by its tool and input, for `HookReport::call_key`.
/// It hashes the input, which may be too large to store.
pub(crate) fn call_key(tool: &str, input: &[u8]) -> String {
    let compacted = gojson::compact(input).unwrap_or_else(|| input.to_vec());
    let mut h = Sha256::new();
    h.update(tool.as_bytes());
    h.update([0u8]);
    h.update(&compacted);
    let sum = h.finalize();
    sum[..12].iter().map(|b| format!("{b:02x}")).collect()
}

/// Returns `input`, compacted, for `HookReport::tool_input`, or "" if it
/// isn't a JSON object or is too large to store.
pub(crate) fn tool_input(input: &[u8]) -> String {
    match gojson::compact(input) {
        Some(b) if b.len() <= MAX_TOOL_INPUT_LEN && b.starts_with(b"{") => {
            agent_base::gostd::json::lossy(&b).into_owned()
        }
        _ => String::new(),
    }
}

/// Returns the key that answers a numbered permission dialog: "1" approves
/// once, "2" approves always, Escape denies. `question_tools` raise a dialog
/// that asks the user something instead, where "1" would pick an answer.
pub(crate) fn permission_key(
    resp: PermissionResponse,
    tool: &str,
    question_tools: &[&str],
) -> anyhow::Result<String> {
    if question_tools.contains(&tool) {
        anyhow::bail!(
            "{tool} is a question for the user, not a permission prompt; answer it with agent respond <name> <reply> (see it with agent logs <name> --screen), or --force"
        );
    }
    Ok(match resp {
        PermissionResponse::Approve => "1",
        PermissionResponse::ApproveAlways => "2",
        PermissionResponse::Deny => "Escape",
    }
    .to_string())
}

/// Bounds dialog detection to the bottom of the screen, where the dialog
/// sits, so numbered options in an older reply can't match.
const DIALOG_TAIL_LINES: usize = 12;

/// Returns the last DIALOG_TAIL_LINES non-blank lines of `screen`, bottom
/// line first.
pub(crate) fn screen_tail(screen: &str) -> Vec<&str> {
    let mut tail = Vec::new();
    for line in screen.split('\n').rev() {
        if tail.len() >= DIALOG_TAIL_LINES {
            break;
        }
        if !line.trim().is_empty() {
            tail.push(line);
        }
    }
    tail
}

/// Bounds of a located input box: row range `[start, end)` (rules excluded) and
/// optional display-column right edge when a side-by-side pane (such as Claude
/// Code's companion/pet art) is drawn to the right of the box rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InputBox {
    start: usize,
    end: usize,
    max_cols: Option<usize>,
}

/// Finds the input box at the bottom of the screen (`lines`, as split from
/// it): lines between two consecutive rules of "─", the first starting with
/// `prompt`. The box is the bottom such region, or, with `panels` > 0, one
/// of up to that many regions above it: agy draws a panel of running
/// background tasks between rules of its own below its box. It returns the
/// box's indexes (start, end), rules excluded, or `None` if there is no such
/// box.
pub(crate) fn input_box<S: AsRef<str>>(
    lines: &[S],
    prompt: &str,
    panels: usize,
) -> Option<(usize, usize)> {
    input_box_layout(lines, prompt, panels).map(|b| (b.start, b.end))
}

fn input_box_layout<S: AsRef<str>>(lines: &[S], prompt: &str, panels: usize) -> Option<InputBox> {
    let mut rules: Vec<(usize, usize, bool)> = Vec::new();
    for i in (0..lines.len()).rev() {
        if rules.len() >= panels + 2 {
            break;
        }
        if let Some((width, has_right_art)) =
            rule_prefix(&strip_terminal_escapes(lines[i].as_ref()))
        {
            rules.push((i, width, has_right_art));
        }
    }
    let mut k = 0;
    while k + 1 < rules.len() {
        let (top, top_w, top_art) = rules[k + 1];
        let (bottom, bot_w, bot_art) = rules[k];
        k += 1;
        if bottom - top < 2 {
            continue; // an empty region is no box (and no panel)
        }
        // When either rule carries side-by-side right content (e.g. Claude Code's
        // companion/pet sprite drawn beside the input box), both rules share the
        // input box's column width, which distinguishes them from arbitrary prose
        // starting with dashes and bounds the box's right edge.
        if (top_art || bot_art) && top_w != bot_w {
            continue;
        }
        let max_cols = (top_art || bot_art).then_some(top_w);
        let first = strip_terminal_escapes(lines[top + 1].as_ref());
        let first_box = match max_cols {
            Some(cols) => clip_plain_cols(&first, cols),
            None => first.as_str(),
        };
        if first_box.trim_start_matches(' ').starts_with(prompt) {
            return Some(InputBox {
                start: top + 1,
                end: bottom,
                max_cols,
            });
        }
    }
    None
}

/// Finds `prompt` in `line` outside terminal escape sequences (so an OSC
/// hyperlink URI containing `>` before the prompt cannot match).
fn find_prompt_outside_escapes(line: &str, prompt: &str) -> Option<usize> {
    let mut i = 0;
    while i < line.len() {
        if let Some(len) = terminal_escape_len(&line[i..]) {
            i += len;
            continue;
        }
        if line[i..].starts_with(prompt) {
            return Some(i);
        }
        i += line[i..].chars().next()?.len_utf8();
    }
    None
}

/// Returns the text typed in the input box of `screen` (with its styling
/// escapes), whose first line starts with `prompt`, found as [`input_box`]
/// finds it. Text drawn faint (placeholders, hints, suggestions: unfaint)
/// is left out; the prompt itself may be drawn grey (Claude's, mid-turn).
/// When a side-by-side right pane is present beside the rules, each box line
/// is clipped to the rules' column width so right-aligned companion art is
/// excluded without ignoring real user draft text inside the box.
pub(crate) fn input_box_text(screen: &str, prompt: &str, panels: usize) -> Option<String> {
    let lines: Vec<&str> = screen.trim_end_matches('\n').split('\n').collect();
    let bx = input_box_layout(&lines, prompt, panels)?;
    let mut text = Vec::new();
    for (i, raw_line) in lines[bx.start..bx.end].iter().enumerate() {
        let clipped = match bx.max_cols {
            Some(cols) => clip_styled_cols(raw_line, cols),
            None => *raw_line,
        };
        let line = if i == 0 {
            let at = find_prompt_outside_escapes(clipped, prompt)?;
            if !strip_terminal_escapes(&clipped[..at]).trim().is_empty() {
                return None;
            }
            let (dim, grey) = faint_after(&clipped[..at + prompt.len()]);
            unfaint_from(&clipped[at + prompt.len()..], dim, grey)
        } else {
            unfaint(clipped)
        };
        let t = line.replace('\u{a0}', " ");
        let t = t.trim();
        if !t.is_empty() {
            text.push(t.to_string());
        }
    }
    Some(text.join("\n"))
}

/// Terminal cell width of one Unicode scalar value (0 for combining/zero-width,
/// 2 for East Asian wide / emoji blocks, 1 otherwise).
fn char_cols(c: char) -> usize {
    match c {
        '\u{0300}'..='\u{036f}'
        | '\u{1ab0}'..='\u{1aff}'
        | '\u{1dc0}'..='\u{1dff}'
        | '\u{200b}'..='\u{200f}'
        | '\u{20d0}'..='\u{20ff}'
        | '\u{fe00}'..='\u{fe0f}'
        | '\u{fe20}'..='\u{fe2f}' => 0,
        '\u{1100}'..='\u{115f}'
        | '\u{2e80}'..='\u{303e}'
        | '\u{3040}'..='\u{a4cf}'
        | '\u{ac00}'..='\u{d7a3}'
        | '\u{f900}'..='\u{faff}'
        | '\u{fe10}'..='\u{fe19}'
        | '\u{fe30}'..='\u{fe6f}'
        | '\u{ff00}'..='\u{ff60}'
        | '\u{ffe0}'..='\u{ffe6}'
        | '\u{1f300}'..='\u{1faff}'
        | '\u{20000}'..='\u{3fffd}' => 2,
        _ => 1,
    }
}

fn display_cols(s: &str) -> usize {
    s.chars().map(char_cols).sum()
}

/// Clips an ANSI-stripped line to at most `max_cols` terminal display columns.
fn clip_plain_cols(line: &str, max_cols: usize) -> &str {
    let mut col = 0;
    for (idx, ch) in line.char_indices() {
        let w = char_cols(ch);
        if col + w > max_cols && w > 0 {
            return &line[..idx];
        }
        col += w;
    }
    line
}

/// Clips a styled line (preserving escape sequences that precede the cut) to
/// at most `max_cols` visible terminal display columns.
fn clip_styled_cols(line: &str, max_cols: usize) -> &str {
    let mut i = 0;
    let mut col = 0;
    while i < line.len() {
        if let Some(len) = terminal_escape_len(&line[i..]) {
            i += len;
            continue;
        }
        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        let w = char_cols(ch);
        if col + w > max_cols && w > 0 {
            return &line[..i];
        }
        col += w;
        i += ch.len_utf8();
    }
    line
}

/// Parses an ANSI-stripped horizontal rule line, returning `(rule_end_col,
/// has_right_art)`:
/// - full-line [`is_rule`] returns `(display_cols(trimmed_end), false)`;
/// - a left-column rule followed by whitespace and right-column art (such as
///   Claude Code's companion sprite drawn beside the input box, even if the
///   art itself contains `─`) returns `(display_cols(rule_prefix), true)`.
fn rule_prefix(line: &str) -> Option<(usize, bool)> {
    let trimmed = line.trim_end_matches([' ', '\t', '\r', '\u{a0}']);
    if is_rule(trimmed) {
        return Some((display_cols(trimmed), false));
    }
    let lead_spaces = trimmed.len() - trimmed.trim_start_matches(' ').len();
    let after_indent = &trimmed[lead_spaces..];
    if !after_indent.starts_with('─') {
        return None;
    }
    let lead_end = after_indent
        .char_indices()
        .find(|&(_, c)| c != '─')
        .map_or(after_indent.len(), |(i, _)| i);
    let lead_dashes = after_indent[..lead_end].chars().count();
    let after_lead = &after_indent[lead_end..];

    // Named-session rule prefix: `─+ <label> ─+` followed by whitespace + right art.
    if let Some(after_sp) = after_lead.strip_prefix(' ')
        && !after_sp.is_empty()
        && !after_sp.starts_with([' ', '─'])
        && let Some(rel_dash) = after_sp.find('─')
        && rel_dash > 0
        && after_sp.as_bytes()[rel_dash - 1] == b' '
    {
        let close_start = lead_end + 1 + rel_dash;
        let close_end = after_indent[close_start..]
            .char_indices()
            .find(|&(_, c)| c != '─')
            .map_or(after_indent.len(), |(i, _)| close_start + i);
        let trail_dashes = after_indent[close_start..close_end].chars().count();
        let trailing = &after_indent[close_end..];
        if lead_dashes + trail_dashes >= 10
            && trailing.starts_with([' ', '\u{a0}'])
            && !trailing.trim_matches([' ', '\t', '\u{a0}']).is_empty()
        {
            let prefix = &trimmed[..lead_spaces + close_end];
            if is_rule(prefix) {
                return Some((display_cols(prefix), true));
            }
        }
    }

    // Plain rule prefix: `─{10,}` followed by whitespace + right art.
    if lead_dashes >= 10
        && after_lead.starts_with([' ', '\u{a0}'])
        && !after_lead.trim_matches([' ', '\t', '\u{a0}']).is_empty()
    {
        let prefix = &trimmed[..lead_spaces + lead_end];
        return Some((display_cols(prefix), true));
    }

    None
}

/// Reports whether `line` is a horizontal rule of "─", plain or with a
/// label set into it: Claude draws a named session's name (--name, /rename)
/// into its input box's top rule, as in "──────── worker ─".
pub(crate) fn is_rule(line: &str) -> bool {
    let line = line.trim();
    let rest = line.trim_start_matches('─');
    let label = rest.trim_end_matches('─');
    let dashes = line.chars().count() - label.chars().count();
    if dashes < 10 {
        return false;
    }
    if label.is_empty() {
        return true;
    }
    // A label: both ends of the rule, and a space either side of the text.
    let lb = label.as_bytes();
    rest != line
        && label != rest
        && lb.len() > 2
        && lb[0] == b' '
        && lb[lb.len() - 1] == b' '
        && !label.contains('─')
}

/// Returns `line`'s text without escapes, and without the text drawn faint:
/// dim (SGR 2, until 22 or a reset) or in a grey (bright black, 90; a grey
/// of the 256-color palette, 38;5;8 or 232-250; or an RGB grey, until
/// another foreground, 39, or a reset). That is how a CLI draws what sits in
/// its input box without having been typed: Claude's "Try ..." placeholder
/// and suggestions (dim), agy's mode hint, "Auto mode: edits & safe commands
/// auto-approved (shift+tab to cycle)", which 1.5.8 shows after every turn
/// (90). Typed text is drawn in the default foreground. Reading the style,
/// not the words, keeps working when a release changes the hint.
pub(crate) fn unfaint(line: &str) -> String {
    unfaint_from(line, false, false)
}

/// Returns whether text after `s` is drawn dim, and in a grey.
pub(crate) fn faint_after(s: &str) -> (bool, bool) {
    let (mut dim, mut grey) = (false, false);
    let mut i = 0;
    while i < s.len() {
        if let Some(len) = terminal_escape_len(&s[i..]) {
            let seq = &s[i..i + len];
            if let Some(inner) = seq.strip_prefix("\x1b[").and_then(|r| r.strip_suffix('m')) {
                (dim, grey) = sgr_faint(&params(inner.as_bytes()), dim, grey);
            }
            i += len;
            continue;
        }
        i += s[i..].chars().next().map_or(1, char::len_utf8);
    }
    (dim, grey)
}

fn params(b: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(b)
        .split(';')
        .map(str::to_string)
        .collect()
}

/// [`unfaint`] for text that starts drawn dim or grey.
pub(crate) fn unfaint_from(line: &str, mut dim: bool, mut grey: bool) -> String {
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < line.len() {
        if let Some(len) = terminal_escape_len(&line[i..]) {
            let seq = &line[i..i + len];
            if let Some(inner) = seq.strip_prefix("\x1b[").and_then(|r| r.strip_suffix('m')) {
                (dim, grey) = sgr_faint(&params(inner.as_bytes()), dim, grey);
            }
            i += len;
            continue;
        }
        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        if !dim && !grey && ch != '\x1b' {
            out.push(ch);
        }
        i += ch.len_utf8();
    }
    out
}

/// Applies one SGR sequence's parameters to whether text is drawn dim and
/// whether its foreground is a grey.
pub(crate) fn sgr_faint(params: &[String], mut dim: bool, mut grey: bool) -> (bool, bool) {
    // Go's strconv.Atoi, -1 for anything else.
    let num = |k: usize| -> i64 {
        params
            .get(k)
            .and_then(|p| p.parse::<i64>().ok())
            .unwrap_or(-1)
    };
    let mut k = 0;
    while k < params.len() {
        let n = num(k);
        if params[k].is_empty() || n == 0 {
            (dim, grey) = (false, false);
        } else if n == 2 {
            dim = true;
        } else if n == 22 {
            dim = false;
        } else if n == 39 || (30..=37).contains(&n) || (91..=97).contains(&n) {
            grey = false;
        } else if n == 90 {
            grey = true;
        } else if n == 38 && num(k + 1) == 5 {
            let c = num(k + 2);
            grey = c == 8 || (232..=250).contains(&c);
            k += 2;
        } else if n == 38 && num(k + 1) == 2 {
            let (r, g, b) = (num(k + 2), num(k + 3), num(k + 4));
            grey = r == g && g == b && (48..=200).contains(&r);
            k += 4;
        } else if n == 48 && num(k + 1) == 5 {
            k += 2;
        } else if n == 48 && num(k + 1) == 2 {
            k += 4;
        }
        k += 1;
    }
    (dim, grey)
}

pub(crate) fn truncate(s: &str) -> String {
    let joined = s.split_whitespace().collect::<Vec<_>>().join(" ");
    let runes: Vec<char> = joined.chars().collect();
    if runes.len() > MAX_DETAIL_LEN {
        let mut out: String = runes[..MAX_DETAIL_LEN - 1].iter().collect();
        out.push('…');
        return out;
    }
    joined
}

pub(crate) fn first_non_empty<'a>(values: &[&'a str]) -> &'a str {
    values.iter().copied().find(|v| !v.is_empty()).unwrap_or("")
}

/// Go's `json.Marshal` of a hook's output.
pub(crate) fn marshal<T: Serialize + ?Sized>(v: &T) -> Vec<u8> {
    gojson::marshal(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules() {
        assert!(is_rule(&"─".repeat(10)));
        assert!(!is_rule(&"─".repeat(9)));
        assert!(is_rule(&format!("{} worker ─", "─".repeat(10))));
        assert!(!is_rule(&format!("{} worker", "─".repeat(10))));
        assert!(!is_rule("─ worker ─"));
    }

    #[test]
    fn rule_prefixes_and_styled_clip() {
        let plain = "─".repeat(40);
        assert_eq!(rule_prefix(&plain), Some((40, false)));
        let named_with_art = format!("{} worker ─  ( ✦.✦ )(_ )", "─".repeat(31));
        assert_eq!(rule_prefix(&named_with_art), Some((40, true)));
        let plain_with_bubble = format!("{}  ╭─────╮", "─".repeat(40));
        assert_eq!(rule_prefix(&plain_with_bubble), Some((40, true)));
        assert_eq!(rule_prefix("─ worker ─  art"), None);

        let styled = "\x1b[39m❯\u{a0}hi    \x1b[33m(o.o)\x1b[0m";
        assert_eq!(clip_styled_cols(styled, 6), "\x1b[39m❯\u{a0}hi  ");
    }

    #[test]
    fn truncates_to_one_line() {
        assert_eq!(truncate("a\n  b"), "a b");
        let long = "é".repeat(200);
        let got = truncate(&long);
        assert_eq!(got.chars().count(), 120);
        assert!(got.ends_with('…'));
    }

    #[test]
    fn call_keys() {
        assert_eq!(
            call_key("Bash", br#"{"command": "x"}"#),
            call_key("Bash", br#"{"command":"x"}"#)
        );
        assert_ne!(
            call_key("Bash", br#"{"command":"x"}"#),
            call_key("Read", br#"{"command":"x"}"#)
        );
        assert_eq!(call_key("Bash", b"").len(), 24);
    }
}
