//! Deterministic linter that validates `agent ...` CLI commands and flags
//! referenced in practice rules, skills, and roles against a compiled
//! [`CliCommandSpec`] tree.

use std::collections::BTreeSet;
use std::fs;

use crate::store::{CheckIssue, IssueSeverity, PracticeStore};

/// Pure schema describing one CLI command node and its valid flags/subcommands.
///
/// Built from the live compiled CLI tree (`root_def()` + `clap::Command`) so
/// validation runs in-process with zero subprocesses and zero schema drift.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliCommandSpec {
    pub name: String,
    pub aliases: Vec<String>,
    pub long_flags: BTreeSet<String>,  // e.g. "--budget", "--no-lsp"
    pub short_flags: BTreeSet<String>, // e.g. "-q", "-v"
    pub subcommands: Vec<CliCommandSpec>,
    /// Long or short flags (e.g. `"--slot"`, `"-p"`) that consume the next
    /// token as their value when written without `=`.
    pub value_flags: BTreeSet<String>,
    /// True for leaf commands whose trailing positional arguments pass through
    /// flags to a child command/script (e.g. `agent run <script> [args...]`).
    pub passthrough_after_positional: bool,
    /// Flags valid only on this node and NOT inherited by descendant
    /// subcommands (e.g. root-only `--version` / `--json`).
    pub non_inherited_flags: BTreeSet<String>,
}

impl CliCommandSpec {
    fn find_subcommand(&self, word: &str) -> Option<&CliCommandSpec> {
        self.subcommands
            .iter()
            .find(|sub| sub.name == word || sub.aliases.iter().any(|a| a == word))
    }

    fn is_global_long_flag(&self, flag: &str) -> bool {
        self.long_flags.contains(flag) && !self.non_inherited_flags.contains(flag)
    }

    fn is_global_short_flag(&self, flag: &str) -> bool {
        self.short_flags.contains(flag) && !self.non_inherited_flags.contains(flag)
    }

    fn has_long_flag_anywhere(&self, flag: &str) -> bool {
        self.long_flags.contains(flag)
            || self
                .subcommands
                .iter()
                .any(|sub| sub.has_long_flag_anywhere(flag))
    }

    fn has_short_flag_anywhere(&self, flag: &str) -> bool {
        self.short_flags.contains(flag)
            || self
                .subcommands
                .iter()
                .any(|sub| sub.has_short_flag_anywhere(flag))
    }

    fn takes_value_anywhere(&self, flag: &str) -> bool {
        self.value_flags.contains(flag)
            || self
                .subcommands
                .iter()
                .any(|sub| sub.takes_value_anywhere(flag))
    }
}

/// Scans every rule, skill, and role body in `store` and validates backticked
/// and fenced `agent ...` CLI invocations against `root_spec`.
///
/// Returned [`CheckIssue`] entries carry exact 1-based `rel_path:line` paths
/// accounting for YAML frontmatter lines in the source file.
pub fn lint_store_cli_refs(store: &PracticeStore, root_spec: &CliCommandSpec) -> Vec<CheckIssue> {
    let mut issues = Vec::new();

    for rule in &store.rules {
        let raw_path = store.root.join(&rule.rel_path);
        match fs::read_to_string(&raw_path) {
            Ok(raw) => lint_markdown_document(&rule.rel_path, &raw, true, root_spec, &mut issues),
            Err(_) => {
                lint_markdown_document(&rule.rel_path, &rule.body, false, root_spec, &mut issues);
            }
        }
    }

    for skill in &store.skills {
        lint_markdown_document(
            &skill.rel_path,
            &skill.raw_markdown,
            true,
            root_spec,
            &mut issues,
        );
    }

    for role in &store.roles {
        if role.raw_markdown.is_empty() {
            lint_markdown_document(&role.rel_path, &role.body, false, root_spec, &mut issues);
        } else {
            lint_markdown_document(
                &role.rel_path,
                &role.raw_markdown,
                true,
                root_spec,
                &mut issues,
            );
        }
    }

    issues
}

/// Lints one Markdown document, optionally skipping leading YAML frontmatter
/// (`---` ... `---`) while keeping exact 1-based line numbers.
pub fn lint_markdown_document(
    rel_path: &str,
    content: &str,
    skip_frontmatter: bool,
    root_spec: &CliCommandSpec,
    issues: &mut Vec<CheckIssue>,
) {
    let normalized = content.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let start_idx = if skip_frontmatter {
        frontmatter_body_start_index(&lines)
    } else {
        0
    };

    let mut fence: Option<FenceState> = None;
    let mut cont_buf = String::new();
    let mut cont_start_line: usize = 0;
    let mut cont_skip = false;

    let flush_fenced_cmd = |buf: &mut String,
                            start_line: &mut usize,
                            skip: &mut bool,
                            issues: &mut Vec<CheckIssue>| {
        if !buf.is_empty() {
            if !*skip {
                lint_fenced_command_line(rel_path, *start_line, buf, root_spec, issues);
            }
            buf.clear();
            *start_line = 0;
            *skip = false;
        }
    };

    for (idx, &line) in lines.iter().enumerate().skip(start_idx) {
        let line_no = idx + 1;

        if let Some(ref f) = fence {
            if is_closing_fence(line, f.ch, f.len) {
                flush_fenced_cmd(&mut cont_buf, &mut cont_start_line, &mut cont_skip, issues);
                fence = None;
                continue;
            }
            if !f.is_shell {
                continue;
            }

            let trimmed_start = line.trim_start();
            if cont_buf.is_empty() && (trimmed_start.is_empty() || trimmed_start.starts_with('#')) {
                continue;
            }

            let (code_part, comment_part) = strip_shell_comment(line);
            if let Some(comment) = comment_part
                && is_anti_pattern_comment(comment)
            {
                cont_skip = true;
            }

            let code_trimmed_end = code_part.trim_end_matches([' ', '\t']);
            let continues = comment_part.is_none() && has_line_continuation(code_trimmed_end);
            let piece = if continues {
                &code_trimmed_end[..code_trimmed_end.len() - 1]
            } else {
                code_trimmed_end
            };

            if cont_buf.is_empty() {
                cont_start_line = line_no;
                cont_buf.push_str(piece.trim_start());
            } else {
                if !cont_buf.ends_with([' ', '\t']) && !piece.trim_start().is_empty() {
                    cont_buf.push(' ');
                }
                cont_buf.push_str(piece.trim_start());
            }

            if !continues {
                flush_fenced_cmd(&mut cont_buf, &mut cont_start_line, &mut cont_skip, issues);
            }
            continue;
        }

        if let Some(opening) = parse_opening_fence(line) {
            fence = Some(opening);
            continue;
        }

        lint_prose_line(rel_path, line_no, line, root_spec, issues);
    }

    flush_fenced_cmd(&mut cont_buf, &mut cont_start_line, &mut cont_skip, issues);
}

#[derive(Debug, Clone, Copy)]
struct FenceState {
    ch: char,
    len: usize,
    is_shell: bool,
}

fn frontmatter_body_start_index(lines: &[&str]) -> usize {
    if lines.first().is_none_or(|l| *l != "---") {
        return 0;
    }
    for (idx, line) in lines.iter().enumerate().skip(1) {
        if line.trim() == "---" {
            return idx + 1;
        }
    }
    0
}

fn parse_opening_fence(line: &str) -> Option<FenceState> {
    let trimmed = line.trim_start();
    let first = trimmed.chars().next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let len = trimmed.chars().take_while(|&c| c == first).count();
    if len < 3 {
        return None;
    }
    let rest = trimmed[len..].trim();
    // Backtick info strings in CommonMark cannot contain backticks (otherwise
    // it's an inline code span like ```foo```).
    if first == '`' && rest.contains('`') {
        return None;
    }
    let lang = rest
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let is_shell = matches!(
        lang.as_str(),
        "" | "bash" | "sh" | "shell" | "zsh" | "console"
    );
    Some(FenceState {
        ch: first,
        len,
        is_shell,
    })
}

fn is_closing_fence(line: &str, ch: char, min_len: usize) -> bool {
    let trimmed = line.trim_start();
    let count = trimmed.chars().take_while(|&c| c == ch).count();
    count >= min_len && trimmed[count..].trim().is_empty()
}

fn has_line_continuation(s: &str) -> bool {
    let trailing_bs = s.bytes().rev().take_while(|&b| b == b'\\').count();
    trailing_bs % 2 == 1
}

/// Strips a `# ...` shell comment outside single/double quotes when `#` is at
/// index 0 or immediately preceded by whitespace.
fn strip_shell_comment(line: &str) -> (&str, Option<&str>) {
    let bytes = line.as_bytes();
    let mut quote: Option<u8> = None;
    let mut escape = false;
    for (idx, &b) in bytes.iter().enumerate() {
        if escape {
            escape = false;
            continue;
        }
        if let Some(q) = quote {
            if b == b'\\' && q == b'"' {
                escape = true;
            } else if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'\\' => escape = true,
            b'"' | b'\'' => quote = Some(b),
            b'#' if idx == 0 || bytes[idx - 1].is_ascii_whitespace() => {
                return (&line[..idx], Some(&line[idx + 1..]));
            }
            _ => {}
        }
    }
    (line, None)
}

fn lint_fenced_command_line(
    rel_path: &str,
    line_no: usize,
    cmd_line: &str,
    root_spec: &CliCommandSpec,
    issues: &mut Vec<CheckIssue>,
) {
    let segments = tokenize_segments(cmd_line);
    for seg in segments {
        validate_segment(rel_path, line_no, &seg, root_spec, issues);
    }
}

#[derive(Debug)]
struct InlineSpan<'a> {
    start: usize,
    end: usize,
    content: &'a str,
}

fn extract_inline_code_spans(line: &str) -> Vec<InlineSpan<'_>> {
    let bytes = line.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] != b'`' {
            i += 1;
            continue;
        }
        let open_start = i;
        while i < bytes.len() && bytes[i] == b'`' {
            i += 1;
        }
        let ticks = i - open_start;
        let content_start = i;

        // Scan for a closing run of exact length `ticks`.
        let mut j = content_start;
        let mut found = None;
        while j < bytes.len() {
            if bytes[j] != b'`' {
                j += 1;
                continue;
            }
            let close_start = j;
            while j < bytes.len() && bytes[j] == b'`' {
                j += 1;
            }
            if j - close_start == ticks {
                found = Some((close_start, j));
                break;
            }
        }

        if let Some((close_start, close_end)) = found {
            spans.push(InlineSpan {
                start: open_start,
                end: close_end,
                content: &line[content_start..close_start],
            });
            i = close_end;
        }
    }

    spans
}

fn lint_prose_line(
    rel_path: &str,
    line_no: usize,
    line: &str,
    root_spec: &CliCommandSpec,
    issues: &mut Vec<CheckIssue>,
) {
    let spans = extract_inline_code_spans(line);
    let mut prev_span_end = 0usize;

    for span in spans {
        let before = &line[prev_span_end..span.start];
        let after = &line[span.end..];
        prev_span_end = span.end;

        if is_anti_pattern_context(before, after) {
            continue;
        }

        // Unescape GFM table pipe escapes (`\|` -> `|`) inside inline spans.
        let unescaped = unescape_markdown_pipes(span.content.trim());
        let segments = tokenize_segments(&unescaped);
        let Some(first) = segments.first() else {
            continue;
        };
        // Only treat an inline backtick span as an `agent` CLI invocation when
        // it actually begins with an `agent` command (skips prose templates
        // like `Use agent index brief once at start...`).
        if !segment_starts_with_agent(first) {
            continue;
        }

        for seg in segments {
            validate_segment(rel_path, line_no, &seg, root_spec, issues);
        }
    }
}

fn unescape_markdown_pipes(s: &str) -> String {
    if !s.contains("\\|") {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\\' && i + 1 < chars.len() && chars[i + 1] == '|' {
            out.push('|');
            i += 2;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// Checks if the local prose immediately before or after an inline code span
/// marks the span as a negative example / anti-pattern (e.g. "never run",
/// "don't use", "instead of", "not on", "no such", "removed", "invalid").
fn is_anti_pattern_context(before: &str, after: &str) -> bool {
    let clause = trailing_clause(before);
    let lower_before = clause.to_ascii_lowercase();

    const BEFORE_PHRASES: &[&str] = &[
        "never",
        "not on",
        "no such",
        "removed",
        "invalid",
        "don't",
        "do not",
        "instead of",
        "deprecated",
        "avoid",
        "wrong",
    ];

    if BEFORE_PHRASES
        .iter()
        .any(|p| contains_phrase_bounded(&lower_before, p))
    {
        return true;
    }

    // Also catch "(not `agent ...`)" / "not `agent ...`" right before the span.
    let trimmed_before = lower_before
        .trim_end_matches(|c: char| c.is_whitespace() || matches!(c, ':' | '(' | '[' | '"' | '\''));
    if trimmed_before == "not"
        || trimmed_before
            .strip_suffix("not")
            .is_some_and(|rest| rest.ends_with(|c: char| !c.is_ascii_alphanumeric()))
    {
        return true;
    }

    // Immediate trailing annotation like "`agent index status` (removed)" or
    // "`agent index status` is invalid".
    let after_clause = leading_clause(after).to_ascii_lowercase();
    const AFTER_PHRASES: &[&str] = &[
        "removed",
        "invalid",
        "does not exist",
        "no longer exists",
        "doesn't exist",
        "not a valid",
        "deprecated",
    ];
    AFTER_PHRASES
        .iter()
        .any(|p| contains_phrase_bounded(&after_clause, p))
}

fn is_anti_pattern_comment(comment: &str) -> bool {
    let lower = comment.to_ascii_lowercase();
    const COMMENT_PHRASES: &[&str] = &[
        "never",
        "not on",
        "no such",
        "removed",
        "invalid",
        "don't",
        "do not",
        "instead of",
        "wrong",
        "does not exist",
        "deprecated",
    ];
    COMMENT_PHRASES
        .iter()
        .any(|p| contains_phrase_bounded(&lower, p))
}

/// Extracts the local clause immediately preceding a backtick span by cutting
/// at the last sentence/parenthetical boundary (`. `, `; `, `—`, `–`, `)`).
fn trailing_clause(s: &str) -> &str {
    let mut cut = 0usize;
    let bytes = s.as_bytes();
    for (idx, ch) in s.char_indices() {
        let next = idx + ch.len_utf8();
        match ch {
            ';' | '—' | '–' | ')' => cut = next,
            '.' if next >= bytes.len() || bytes[next].is_ascii_whitespace() => cut = next,
            _ => {}
        }
    }
    &s[cut..]
}

/// Extracts the short immediate clause following a backtick span up to the
/// first sentence/clause break or next backtick.
fn leading_clause(s: &str) -> &str {
    let bytes = s.as_bytes();
    for (idx, ch) in s.char_indices() {
        match ch {
            '`' | ';' | '—' | '–' | ',' => return &s[..idx],
            '.' if idx + 1 >= bytes.len() || bytes[idx + 1].is_ascii_whitespace() => {
                return &s[..idx];
            }
            _ => {}
        }
    }
    s
}

fn contains_phrase_bounded(haystack: &str, phrase: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut start = 0usize;
    while let Some(rel) = haystack[start..].find(phrase) {
        let pos = start + rel;
        let end = pos + phrase.len();
        let left_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric();
        let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if left_ok && right_ok {
            return true;
        }
        start = pos + 1;
    }
    false
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Token {
    text: String,
    quoted: bool,
    was_bracketed: bool,
}

/// Splits a shell-like invocation string into command segments separated by
/// shell separators (`&&`, `||`, `;`, `|`, `→`, `->`, and redirections `>`,
/// `<`), preserving quoted strings and unwrapping optional `[...]` / `(...)`
/// usage groups.
fn tokenize_segments(input: &str) -> Vec<Vec<Token>> {
    let mut segments: Vec<Vec<Token>> = Vec::new();
    let mut cur_seg: Vec<Token> = Vec::new();

    let mut cur = String::new();
    let mut has_token = false;
    let mut cur_quoted = false;
    let mut cur_bracketed = false;
    let mut quote: Option<char> = None;
    let mut bracket_depth: usize = 0;
    let mut paren_depth: usize = 0;
    let mut skip_to_next_cmd = false;

    let flush_token = |cur: &mut String,
                       has_token: &mut bool,
                       cur_quoted: &mut bool,
                       cur_bracketed: &mut bool,
                       cur_seg: &mut Vec<Token>| {
        if *has_token {
            cur_seg.push(Token {
                text: std::mem::take(cur),
                quoted: *cur_quoted,
                was_bracketed: *cur_bracketed,
            });
            *has_token = false;
            *cur_quoted = false;
            *cur_bracketed = false;
        }
    };

    let finish_seg = |cur_seg: &mut Vec<Token>, segments: &mut Vec<Vec<Token>>| {
        if !cur_seg.is_empty() {
            segments.push(std::mem::take(cur_seg));
        }
    };

    let chars: Vec<(usize, char)> = input.char_indices().collect();
    let mut idx = 0usize;

    while idx < chars.len() {
        let (byte_pos, ch) = chars[idx];
        let rest = &input[byte_pos..];

        if let Some(q) = quote {
            if ch == '\\' && q == '"' && idx + 1 < chars.len() {
                cur.push(chars[idx + 1].1);
                idx += 2;
                continue;
            }
            if ch == q {
                quote = None;
            } else {
                cur.push(ch);
            }
            idx += 1;
            continue;
        }

        // Unquoted command separators always end the current segment (and reset
        // any redirection skip).
        if rest.starts_with("&&") || rest.starts_with("||") {
            flush_token(
                &mut cur,
                &mut has_token,
                &mut cur_quoted,
                &mut cur_bracketed,
                &mut cur_seg,
            );
            finish_seg(&mut cur_seg, &mut segments);
            bracket_depth = 0;
            paren_depth = 0;
            skip_to_next_cmd = false;
            idx += 2;
            continue;
        }
        if ch == ';' || ch == '→' {
            flush_token(
                &mut cur,
                &mut has_token,
                &mut cur_quoted,
                &mut cur_bracketed,
                &mut cur_seg,
            );
            finish_seg(&mut cur_seg, &mut segments);
            bracket_depth = 0;
            paren_depth = 0;
            skip_to_next_cmd = false;
            idx += 1;
            continue;
        }
        if !has_token
            && rest.starts_with("->")
            && (rest.len() == 2 || rest[2..].starts_with(char::is_whitespace))
        {
            finish_seg(&mut cur_seg, &mut segments);
            bracket_depth = 0;
            paren_depth = 0;
            skip_to_next_cmd = false;
            idx += 2;
            continue;
        }
        // Standalone `|` at top-level is a shell pipe separator; inside `[...]`
        // or `(...)` it separates usage alternatives whose flags all belong to
        // the same command.
        if ch == '|' && !has_token {
            if bracket_depth == 0 && paren_depth == 0 {
                finish_seg(&mut cur_seg, &mut segments);
                skip_to_next_cmd = false;
                idx += 1;
                continue;
            }
            idx += 1;
            continue;
        }

        if skip_to_next_cmd {
            if ch == '"' || ch == '\'' {
                quote = Some(ch);
            }
            idx += 1;
            continue;
        }

        if ch.is_whitespace() {
            flush_token(
                &mut cur,
                &mut has_token,
                &mut cur_quoted,
                &mut cur_bracketed,
                &mut cur_seg,
            );
            idx += 1;
            continue;
        }

        // Shell redirections (`>`, `>>`, `2>`, `2>&1`, `&>`, `1>`, or standalone
        // `<` followed by whitespace — NOT `<placeholder>`).
        if !has_token && is_redirection_start(rest) {
            skip_to_next_cmd = true;
            idx += 1;
            continue;
        }

        // Optional bracket `[...]` and grouping paren `(...)` wrappers when
        // opening a fresh token. Embedded `[...]` inside `<name>[@host]` stays
        // part of the token.
        if ch == '[' && !has_token {
            bracket_depth += 1;
            idx += 1;
            continue;
        }
        if ch == ']' && bracket_depth > 0 {
            flush_token(
                &mut cur,
                &mut has_token,
                &mut cur_quoted,
                &mut cur_bracketed,
                &mut cur_seg,
            );
            bracket_depth -= 1;
            idx += 1;
            continue;
        }
        if ch == '(' && !has_token {
            paren_depth += 1;
            idx += 1;
            continue;
        }
        if ch == ')' && paren_depth > 0 {
            flush_token(
                &mut cur,
                &mut has_token,
                &mut cur_quoted,
                &mut cur_bracketed,
                &mut cur_seg,
            );
            paren_depth -= 1;
            idx += 1;
            continue;
        }

        if ch == '"' || ch == '\'' {
            if !has_token {
                has_token = true;
                cur_quoted = true;
                cur_bracketed = bracket_depth > 0 || paren_depth > 0;
            }
            quote = Some(ch);
            idx += 1;
            continue;
        }

        if ch == '\\' && idx + 1 < chars.len() {
            if !has_token {
                has_token = true;
                cur_bracketed = bracket_depth > 0 || paren_depth > 0;
            }
            cur.push(chars[idx + 1].1);
            idx += 2;
            continue;
        }

        if !has_token {
            has_token = true;
            cur_bracketed = bracket_depth > 0 || paren_depth > 0;
        }
        cur.push(ch);
        idx += 1;
    }

    flush_token(
        &mut cur,
        &mut has_token,
        &mut cur_quoted,
        &mut cur_bracketed,
        &mut cur_seg,
    );
    finish_seg(&mut cur_seg, &mut segments);
    segments
}

fn is_redirection_start(rest: &str) -> bool {
    if rest.starts_with('>')
        || rest.starts_with("2>")
        || rest.starts_with("1>")
        || rest.starts_with("&>")
    {
        return true;
    }
    if let Some(after) = rest.strip_prefix('<') {
        // Standalone `<` or `<<` heredoc is redirection; `<id>` is a placeholder.
        return after.is_empty()
            || after.starts_with(char::is_whitespace)
            || after.starts_with('<');
    }
    false
}

/// Strips leading `$` prompt and `KEY=VAL` environment assignments and returns
/// the argument slice after the `agent` binary token if this segment invokes
/// `agent`.
fn strip_agent_prefix(tokens: &[Token]) -> Option<&[Token]> {
    let mut i = 0usize;
    while i < tokens.len() && !tokens[i].quoted && tokens[i].text == "$" {
        i += 1;
    }
    while i < tokens.len() && !tokens[i].quoted && is_env_assignment(&tokens[i].text) {
        i += 1;
    }
    let bin = tokens.get(i)?;
    if bin.quoted || bin.was_bracketed {
        return None;
    }
    if bin.text == "agent" || bin.text.ends_with("/agent") {
        Some(&tokens[i + 1..])
    } else {
        None
    }
}

fn segment_starts_with_agent(tokens: &[Token]) -> bool {
    strip_agent_prefix(tokens).is_some()
}

fn is_env_assignment(word: &str) -> bool {
    let Some((key, _)) = word.split_once('=') else {
        return false;
    };
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn validate_segment(
    rel_path: &str,
    line_no: usize,
    tokens: &[Token],
    root_spec: &CliCommandSpec,
    issues: &mut Vec<CheckIssue>,
) {
    let Some(args) = strip_agent_prefix(tokens) else {
        return;
    };
    if args.is_empty() {
        return;
    }

    let mut msgs = Vec::new();
    let path = vec![root_spec.name.as_str()];
    validate_from(root_spec, path, args, root_spec, false, &mut msgs);

    let issue_path = format!("{rel_path}:{line_no}");
    for msg in msgs {
        let already = issues
            .iter()
            .any(|existing| existing.path == issue_path && existing.message == msg);
        if !already {
            issues.push(CheckIssue {
                severity: IssueSeverity::Error,
                path: issue_path.clone(),
                message: msg,
            });
        }
    }
}

fn validate_from<'a>(
    mut cmd: &'a CliCommandSpec,
    mut path: Vec<&'a str>,
    args: &'a [Token],
    root_spec: &'a CliCommandSpec,
    mut unresolved_sub: bool,
    errors: &mut Vec<String>,
) {
    let mut idx = 0usize;

    // Phase 1: Subcommand descent while the current command accepts subcommands.
    while idx < args.len() && !unresolved_sub && !cmd.subcommands.is_empty() {
        let tok = &args[idx];
        let is_root = path.len() == 1;

        // 1a. Exact subcommand match (name or alias; checked first so commands
        // like `agent friction +1` match before punctuation/placeholder checks).
        if !tok.quoted
            && !tok.was_bracketed
            && let Some(child) = cmd.find_subcommand(&tok.text)
        {
            cmd = child;
            path.push(tok.text.as_str());
            idx += 1;
            continue;
        }

        // 1b. Leading global flag before a subcommand on root (e.g. `agent -q task list`).
        if is_root && !tok.quoted && is_flag_like(&tok.text) {
            if let Some(takes_val) = root_global_flag_match(root_spec, &tok.text) {
                idx += 1;
                if takes_val
                    && idx < args.len()
                    && (args[idx].quoted || !args[idx].text.starts_with("--"))
                {
                    idx += 1;
                }
                continue;
            }
            // Root-only flag (`--version`, `--json`), `--help`/`-h`, or unknown
            // flag -> leave subcommand descent and validate flags on root.
            break;
        }

        // 1c. Any flag on a non-root command stops subcommand descent cleanly
        // (e.g. `agent doctor [--fleet]`, `agent config --json -q`).
        if !tok.quoted && is_flag_like(&tok.text) {
            break;
        }

        // 1d. Pipe-separated subcommand alternatives:
        //   - `agent code outline|slice|inspect --no-lsp`
        //   - `agent task create|update`
        //   - `agent code <outline|inspect|slice|refs|diag>`
        if !tok.quoted && tok.text.contains('|') {
            let angle_wrapped = tok.text.starts_with('<') && tok.text.ends_with('>');
            let inner = if angle_wrapped {
                &tok.text[1..tok.text.len() - 1]
            } else {
                tok.text.as_str()
            };
            let parts: Vec<&str> = inner.split('|').collect();
            if parts.len() >= 2 && parts.iter().all(|p| !p.is_empty()) {
                let all_ident_or_sub = parts
                    .iter()
                    .all(|p| is_subcommand_ident(p) || cmd.find_subcommand(p).is_some());
                let any_real_sub = parts.iter().any(|p| cmd.find_subcommand(p).is_some());
                if angle_wrapped {
                    if all_ident_or_sub && any_real_sub {
                        for p in parts {
                            if let Some(child) = cmd.find_subcommand(p) {
                                let mut next_path = path.clone();
                                next_path.push(p);
                                validate_from(
                                    child,
                                    next_path,
                                    &args[idx + 1..],
                                    root_spec,
                                    false,
                                    errors,
                                );
                            } else {
                                errors.push(format!(
                                    "unknown agent subcommand {p:?} on `{}`",
                                    path.join(" ")
                                ));
                            }
                        }
                        return;
                    }
                    // Angle-bracket placeholder like `<subcmd|alias>` -> stop descent.
                    if is_root {
                        return;
                    }
                    unresolved_sub = true;
                    idx += 1;
                    break;
                } else if !tok.was_bracketed && all_ident_or_sub {
                    for p in parts {
                        if let Some(child) = cmd.find_subcommand(p) {
                            let mut next_path = path.clone();
                            next_path.push(p);
                            validate_from(
                                child,
                                next_path,
                                &args[idx + 1..],
                                root_spec,
                                false,
                                errors,
                            );
                        } else {
                            errors.push(format!(
                                "unknown agent subcommand {p:?} on `{}`",
                                path.join(" ")
                            ));
                        }
                    }
                    return;
                }
            }
        }

        // 1e. Quoted arg, bracketed placeholder, `<...>`, `...`, uppercase
        // meta-arg, or path stops subcommand descent cleanly.
        if tok.quoted || tok.was_bracketed || is_placeholder_or_non_subcommand(&tok.text) {
            if is_root {
                // Placeholder-only example like `agent <cmd>` or `agent …`.
                return;
            }
            unresolved_sub = true;
            idx += 1;
            break;
        }

        // 1f. Concrete lowercase identifier on a group command that does not
        // match any subcommand -> error.
        if is_subcommand_ident(&tok.text) {
            errors.push(format!(
                "unknown agent subcommand {:?} on `{}`",
                tok.text,
                path.join(" ")
            ));
            return;
        }

        // Any other punctuation/non-ident stops descent cleanly.
        break;
    }

    // Phase 2: Flag validation on the resolved command.
    let is_root = path.len() == 1;
    let mut j = idx;
    while j < args.len() {
        let tok = &args[j];

        if tok.quoted {
            if cmd.passthrough_after_positional {
                break;
            }
            j += 1;
            continue;
        }

        if tok.text == "--" {
            // End-of-options separator: everything after `--` is positional.
            break;
        }

        if tok.text == "-" || is_negative_number(&tok.text) {
            if cmd.passthrough_after_positional {
                break;
            }
            j += 1;
            continue;
        }

        if let Some(rest) = tok.text.strip_prefix("--") {
            let (flag_body, has_eq) = match rest.split_once('=') {
                Some((name, _)) => (name, true),
                None => (rest, false),
            };
            if is_concrete_long_flag(flag_body) {
                let flag = format!("--{flag_body}");
                let valid = if is_root {
                    root_spec.long_flags.contains(&flag)
                } else if unresolved_sub {
                    cmd.has_long_flag_anywhere(&flag) || root_spec.is_global_long_flag(&flag)
                } else {
                    cmd.long_flags.contains(&flag) || root_spec.is_global_long_flag(&flag)
                };
                if !valid {
                    errors.push(format!("unknown flag {flag} on `{}`", path.join(" ")));
                } else if !has_eq
                    && flag_takes_value(cmd, root_spec, unresolved_sub, &flag)
                    && j + 1 < args.len()
                    && (args[j + 1].quoted || !args[j + 1].text.starts_with("--"))
                {
                    j += 2;
                    continue;
                }
            }
            j += 1;
            continue;
        }

        if let Some(rest) = tok.text.strip_prefix('-')
            && !rest.is_empty()
        {
            let (short_body, has_eq) = match rest.split_once('=') {
                Some((name, _)) => (name, true),
                None => (rest, false),
            };

            // Skip attached-number short options like `-n5`, `-n20`.
            if is_short_flag_with_digits(short_body) {
                j += 1;
                continue;
            }

            if short_body.len() == 1 && short_body.as_bytes()[0].is_ascii_alphabetic() {
                let flag = format!("-{short_body}");
                let valid = if is_root {
                    root_spec.short_flags.contains(&flag)
                } else if unresolved_sub {
                    cmd.has_short_flag_anywhere(&flag) || root_spec.is_global_short_flag(&flag)
                } else {
                    cmd.short_flags.contains(&flag) || root_spec.is_global_short_flag(&flag)
                };
                if !valid {
                    errors.push(format!("unknown flag {flag} on `{}`", path.join(" ")));
                } else if !has_eq
                    && flag_takes_value(cmd, root_spec, unresolved_sub, &flag)
                    && j + 1 < args.len()
                    && (args[j + 1].quoted || !args[j + 1].text.starts_with("--"))
                {
                    j += 2;
                    continue;
                }
                j += 1;
                continue;
            }

            // Pure alphabetic short-flag cluster like `-qv` (validate each letter).
            if short_body.len() >= 2 && short_body.bytes().all(|b| b.is_ascii_alphabetic()) {
                let all_valid = short_body.chars().all(|c| {
                    let flag = format!("-{c}");
                    if is_root {
                        root_spec.short_flags.contains(&flag)
                    } else if unresolved_sub {
                        cmd.has_short_flag_anywhere(&flag) || root_spec.is_global_short_flag(&flag)
                    } else {
                        cmd.short_flags.contains(&flag) || root_spec.is_global_short_flag(&flag)
                    }
                });
                if !all_valid {
                    errors.push(format!(
                        "unknown flag -{short_body} on `{}`",
                        path.join(" ")
                    ));
                }
                j += 1;
                continue;
            }

            j += 1;
            continue;
        }

        // Ordinary positional argument.
        if cmd.passthrough_after_positional {
            break;
        }
        j += 1;
    }
}

/// If `word` is an inherited global flag on `root_spec` (excluding `--help` and
/// `-h` so `agent --help` stays on root), returns `Some(takes_separate_value)`.
fn root_global_flag_match(root_spec: &CliCommandSpec, word: &str) -> Option<bool> {
    if let Some(rest) = word.strip_prefix("--") {
        let (name, has_eq) = match rest.split_once('=') {
            Some((n, _)) => (n, true),
            None => (rest, false),
        };
        if name == "help" {
            return None;
        }
        let flag = format!("--{name}");
        if root_spec.is_global_long_flag(&flag) {
            return Some(!has_eq && root_spec.value_flags.contains(&flag));
        }
        return None;
    }
    if let Some(rest) = word.strip_prefix('-')
        && rest.len() == 1
    {
        if rest == "h" {
            return None;
        }
        let flag = format!("-{rest}");
        if root_spec.is_global_short_flag(&flag) {
            return Some(root_spec.value_flags.contains(&flag));
        }
    }
    None
}

fn flag_takes_value(
    cmd: &CliCommandSpec,
    root_spec: &CliCommandSpec,
    unresolved_sub: bool,
    flag: &str,
) -> bool {
    if unresolved_sub {
        cmd.takes_value_anywhere(flag) || root_spec.value_flags.contains(flag)
    } else {
        cmd.value_flags.contains(flag) || root_spec.value_flags.contains(flag)
    }
}

fn is_flag_like(word: &str) -> bool {
    word.starts_with('-') && word.len() >= 2 && !is_negative_number(word)
}

fn is_negative_number(word: &str) -> bool {
    let Some(rest) = word.strip_prefix('-') else {
        return false;
    };
    let mut chars = rest.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_digit() && chars.all(|c| c.is_ascii_digit() || c == '.' || c == '_')
}

fn is_short_flag_with_digits(body: &str) -> bool {
    let mut chars = body.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() {
        return false;
    }
    let mut saw_digit = false;
    for c in chars {
        if c.is_ascii_digit() {
            saw_digit = true;
        } else {
            return false;
        }
    }
    saw_digit
}

fn is_concrete_long_flag(body: &str) -> bool {
    if body.is_empty() {
        return false;
    }
    let bytes = body.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return false;
    }
    // Skip placeholder-only ALL-CAPS flags like `--FLAG` or `--OPT`.
    let has_alpha = bytes.iter().any(|b| b.is_ascii_alphabetic());
    let has_lower = bytes.iter().any(|b| b.is_ascii_lowercase());
    !has_alpha || has_lower
}

fn is_subcommand_ident(word: &str) -> bool {
    let bytes = word.as_bytes();
    !bytes.is_empty()
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

fn is_placeholder_or_non_subcommand(word: &str) -> bool {
    if word.is_empty() {
        return true;
    }
    if word.contains([
        '<', '>', '[', ']', '{', '}', '$', '/', '\\', '.', ':', '@', '=', '*', '…',
    ]) || word.contains("...")
    {
        return true;
    }
    // Uppercase meta-arguments like `NAME`, `ID`, `HOST`, `DIR`, `CMD`, `Query`.
    if word.as_bytes()[0].is_ascii_uppercase() {
        return true;
    }
    // Pure digits.
    if word.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{PracticeManifest, PracticeStore, RoleDoc, RuleDoc, SkillDoc};
    use std::path::PathBuf;

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn sample_spec() -> CliCommandSpec {
        CliCommandSpec {
            name: "agent".into(),
            aliases: vec![],
            long_flags: set(&[
                "--help",
                "--quiet",
                "--backend",
                "--termd-ns",
                "--version",
                "--json",
            ]),
            short_flags: set(&["-h", "-q"]),
            value_flags: set(&["--backend", "--termd-ns"]),
            non_inherited_flags: set(&["--version", "--json"]),
            passthrough_after_positional: false,
            subcommands: vec![
                CliCommandSpec {
                    name: "index".into(),
                    subcommands: vec![
                        CliCommandSpec {
                            name: "brief".into(),
                            long_flags: set(&["--project", "--json"]),
                            value_flags: set(&["--project"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "push".into(),
                            long_flags: set(&["--dry-run", "--project"]),
                            value_flags: set(&["--project"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "project".into(),
                            subcommands: vec![CliCommandSpec {
                                name: "add".into(),
                                ..Default::default()
                            }],
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "friction".into(),
                    subcommands: vec![
                        CliCommandSpec {
                            name: "add".into(),
                            long_flags: set(&["--kind"]),
                            value_flags: set(&["--kind"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "+1".into(),
                            aliases: vec!["vote".into()],
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "resolve".into(),
                            long_flags: set(&["--resolution", "--note", "--wontfix"]),
                            value_flags: set(&["--resolution", "--note"]),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "task".into(),
                    subcommands: vec![
                        CliCommandSpec {
                            name: "create".into(),
                            aliases: vec!["add".into()],
                            long_flags: set(&["--source", "--json"]),
                            value_flags: set(&["--source"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "update".into(),
                            long_flags: set(&["--revision", "--cwd", "--dir"]),
                            value_flags: set(&["--revision", "--cwd", "--dir"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "list".into(),
                            long_flags: set(&["--status", "--json"]),
                            value_flags: set(&["--status"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "claim".into(),
                            long_flags: set(&["--budget"]),
                            value_flags: set(&["--budget"]),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "practice".into(),
                    subcommands: vec![
                        CliCommandSpec {
                            name: "check".into(),
                            long_flags: set(&[
                                "--source",
                                "--repo",
                                "--all-repos",
                                "--docs",
                                "--json",
                            ]),
                            value_flags: set(&["--source", "--repo"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "apply".into(),
                            long_flags: set(&["--fleet", "--dry-run", "--force", "--json"]),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "spawn".into(),
                    long_flags: set(&["--backend", "--model", "--pick", "--dir"]),
                    value_flags: set(&["--backend", "--model", "--pick", "--dir"]),
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "code".into(),
                    subcommands: vec![
                        CliCommandSpec {
                            name: "outline".into(),
                            long_flags: set(&["--no-lsp", "--json"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "inspect".into(),
                            long_flags: set(&["--no-lsp", "--json"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "slice".into(),
                            long_flags: set(&["--no-lsp", "--context", "--json"]),
                            value_flags: set(&["--context"]),
                            ..Default::default()
                        },
                        CliCommandSpec {
                            name: "diag".into(),
                            long_flags: set(&["--package", "--all-targets", "--lsp", "--json"]),
                            short_flags: set(&["-p"]),
                            value_flags: set(&["--package", "-p"]),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "run".into(),
                    long_flags: set(&["--slot", "--task", "--dir", "--list", "--all"]),
                    value_flags: set(&["--slot", "--task", "--dir"]),
                    passthrough_after_positional: true,
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "send".into(),
                    long_flags: set(&["--now", "--later", "--file"]),
                    short_flags: set(&["-f"]),
                    value_flags: set(&["--file", "-f"]),
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "stage".into(),
                    long_flags: set(&["--run", "--host", "--id", "--cwd", "--list"]),
                    value_flags: set(&["--host", "--id", "--cwd"]),
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "logs".into(),
                    long_flags: set(&["--lines", "--talk", "--scrub"]),
                    short_flags: set(&["-n"]),
                    value_flags: set(&["--lines", "-n"]),
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "config".into(),
                    long_flags: set(&["--json"]),
                    subcommands: vec![CliCommandSpec {
                        name: "check".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                CliCommandSpec {
                    name: "fleet".into(),
                    long_flags: set(&["--json", "--host"]),
                    value_flags: set(&["--host"]),
                    ..Default::default()
                },
            ],
        }
    }

    fn lint_text(rel_path: &str, text: &str) -> Vec<CheckIssue> {
        let mut issues = Vec::new();
        lint_markdown_document(rel_path, text, true, &sample_spec(), &mut issues);
        issues
    }

    #[test]
    fn valid_complex_commands_produce_zero_issues() {
        let md = r#"---
id: 10-complex
scope: global
---

# Valid Complex Commands

- Optional bracketed flags: `agent practice apply --fleet [--dry-run]` and `agent practice check [--all-repos --docs]`
- Pipe subcommands: `agent task create|update`, `agent code outline|slice|inspect --no-lsp`, and `agent code <outline\|inspect\|slice\|diag>`
- Aliases & special names: `agent task add "new item"`, `agent friction +1 t1`, `agent friction vote t2`
- Global flags: `agent config --json -q`, `agent -q task list --status=open`, `agent --termd-ns work fleet --json`
- Root-only flags: `agent --version --json` and `agent --help`
- Child-script passthrough: `agent run script.sh --child-flag -x` and `agent run --slot heavy --task <ID> --dir <DIR> check-name --release`
- Quoted args & embedded flags: `agent send helper "text --not-a-flag && bogus"`, `agent stage "cargo test --release" --run --id dev`
- Negative numbers, short-with-digits, and `--`: `agent logs helper -n5`, `agent logs helper --lines -1`, `agent send helper -- --not-a-flag`
- Shell pipes & redirects: `agent fleet --json | jq .`, `agent task list > tasks.txt`
- Chained commands: `agent fleet && agent task list --json` and `agent practice check → agent practice apply --dry-run`
- Placeholders: `agent <cmd>`, `agent …`, `agent code <cmd> --help`, `agent`
- Prose template not starting with agent: `Use agent index brief once at start, and rg for exact lines.`
- Non-agent names: `agent-busd`, `agent-code`, `adhoc/<agent>/<proto>/v1`

   ```bash
   $ /usr/local/bin/agent index project add /path/to/repo   # inline comment with --fake-flag
   agent index push --dry-run
   agent task update t1 \
     --revision abc123 \
     --cwd ~/src/demo
   agent code diag -p agent-code --all-targets
   ```

```rust
// Non-shell code blocks must be ignored completely.
let s = "agent index status --bogus";
```
"#;

        let issues = lint_text("rules/10-complex.md", md);
        assert!(issues.is_empty(), "expected 0 issues, got: {issues:#?}");
    }

    #[test]
    fn catches_real_past_drift_bugs_with_exact_file_and_line() {
        let md = "\
---
id: 10-drift
scope: global
---

Line 6: check `agent index status`
Line 7: claim `agent friction claim t1`
Line 8: list `agent task list --limit 10`
Line 9: apply `agent practice apply --host hub`
Line 10: spawn `agent spawn helper --budget 2h`
";
        let issues = lint_text("rules/10-drift.md", md);
        assert_eq!(issues.len(), 5, "got: {issues:#?}");

        assert_eq!(issues[0].severity, IssueSeverity::Error);
        assert_eq!(issues[0].path, "rules/10-drift.md:6");
        assert!(
            issues[0].message.contains("status"),
            "{}",
            issues[0].message
        );
        assert!(
            issues[0].message.contains("agent index"),
            "{}",
            issues[0].message
        );

        assert_eq!(issues[1].severity, IssueSeverity::Error);
        assert_eq!(issues[1].path, "rules/10-drift.md:7");
        assert!(issues[1].message.contains("claim"), "{}", issues[1].message);
        assert!(
            issues[1].message.contains("agent friction"),
            "{}",
            issues[1].message
        );

        assert_eq!(issues[2].severity, IssueSeverity::Error);
        assert_eq!(issues[2].path, "rules/10-drift.md:8");
        assert!(
            issues[2].message.contains("--limit"),
            "{}",
            issues[2].message
        );

        assert_eq!(issues[3].severity, IssueSeverity::Error);
        assert_eq!(issues[3].path, "rules/10-drift.md:9");
        assert!(
            issues[3].message.contains("--host"),
            "{}",
            issues[3].message
        );

        assert_eq!(issues[4].severity, IssueSeverity::Error);
        assert_eq!(issues[4].path, "rules/10-drift.md:10");
        assert!(
            issues[4].message.contains("--budget"),
            "{}",
            issues[4].message
        );
    }

    #[test]
    fn skips_prose_anti_patterns_but_still_checks_positive_spans() {
        let md = "\
---
id: 20-anti
---

Never run `agent friction claim t1` — use `agent task claim t1` instead.
Don't use `agent index status`.
There is no such flag on `agent spawn helper --budget 2h`.
Use `agent task claim t1` instead of `agent friction claim t1`.
Invalid: `agent task list --limit 10`.
Removed: `agent index status`.
Not on `agent spawn --budget 2h`.
`agent index status` (removed).
Spawn a fresh reviewer (never a fork): run `agent index status` here.
";
        let issues = lint_text("rules/20-anti.md", md);
        // Only the final line (where "never" is inside an earlier parenthetical)
        // must be flagged!
        assert_eq!(issues.len(), 1, "got: {issues:#?}");
        assert_eq!(issues[0].path, "rules/20-anti.md:13");
        assert!(issues[0].message.contains("status"));
    }

    #[test]
    fn catches_bad_flags_in_brackets_pipes_continuations_and_pre_script_run() {
        let md = "\
---
name: demo
---

Line 5: `agent practice check [--all-repos --bogus]`
Line 6: `agent code outline|diag --no-lsp`
Line 7: `agent task create|bogus`
Line 8: `agent run --slot heavy --bogus script.sh --child-ok`
Line 9: `agent send helper \"hi\" --json`
Line 10: `agent code <outline\\|bogus>`
```bash
agent task list \\
  --limit 10
```
";
        let issues = lint_text("skills/demo/SKILL.md", md);
        assert_eq!(issues.len(), 7, "got: {issues:#?}");
        assert_eq!(issues[0].path, "skills/demo/SKILL.md:5");
        assert!(issues[0].message.contains("--bogus"));

        assert_eq!(issues[1].path, "skills/demo/SKILL.md:6");
        assert!(issues[1].message.contains("--no-lsp"));
        assert!(issues[1].message.contains("agent code diag"));

        assert_eq!(issues[2].path, "skills/demo/SKILL.md:7");
        assert!(issues[2].message.contains("bogus"));

        assert_eq!(issues[3].path, "skills/demo/SKILL.md:8");
        assert!(issues[3].message.contains("--bogus"));

        // `--json` is root-only on `agent` and must NOT leak to `agent send`.
        assert_eq!(issues[4].path, "skills/demo/SKILL.md:9");
        assert!(issues[4].message.contains("--json"));

        assert_eq!(issues[5].path, "skills/demo/SKILL.md:10");
        assert!(issues[5].message.contains("bogus"));

        assert_eq!(issues[6].path, "skills/demo/SKILL.md:12");
        assert!(issues[6].message.contains("--limit"));
    }

    #[test]
    fn lint_store_cli_refs_reads_rules_skills_and_roles_with_exact_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::create_dir_all(root.join("rules")).unwrap();
        fs::create_dir_all(root.join("skills/demo")).unwrap();
        fs::create_dir_all(root.join("roles")).unwrap();

        let rule_raw = "---\nid: 10-r\nscope: global\n---\n\nRun `agent index status`.\n";
        let skill_raw =
            "---\nname: demo\ndescription: demo skill\n---\n\nRun `agent task list --limit 5`.\n";
        let role_raw =
            "---\nname: builder\ndescription: builds\n---\n\nRun `agent spawn h --budget 1h`.\n";

        fs::write(root.join("rules/10-r.md"), rule_raw).unwrap();
        fs::write(root.join("skills/demo/SKILL.md"), skill_raw).unwrap();
        fs::write(root.join("roles/builder.md"), role_raw).unwrap();

        let store = PracticeStore {
            root: PathBuf::from(root),
            manifest: PracticeManifest {
                schema_version: 1,
                store_id: "test".into(),
                description: String::new(),
                budgets: Default::default(),
                defaults: Default::default(),
                harnesses: Default::default(),
                repos: Default::default(),
            },
            rules: vec![RuleDoc {
                rel_path: "rules/10-r.md".into(),
                id: "10-r".into(),
                title: "10-r".into(),
                scopes: vec![],
                trigger: "always".into(),
                harnesses: vec![],
                priority: 10,
                overrides: vec![],
                subagents: vec![],
                summary: String::new(),
                body: "Run `agent index status`.\n".into(),
                raw_bytes: rule_raw.len(),
            }],
            skills: vec![SkillDoc {
                rel_path: "skills/demo/SKILL.md".into(),
                dir_name: "demo".into(),
                name: "demo".into(),
                description: "demo skill".into(),
                scopes: vec![],
                raw_markdown: skill_raw.into(),
            }],
            roles: vec![RoleDoc {
                rel_path: "roles/builder.md".into(),
                name: "builder".into(),
                description: "builds".into(),
                body: "Run `agent spawn h --budget 1h`.\n".into(),
                raw_markdown: role_raw.into(),
            }],
        };

        let issues = lint_store_cli_refs(&store, &sample_spec());
        assert_eq!(issues.len(), 3, "got: {issues:#?}");
        assert_eq!(issues[0].path, "rules/10-r.md:6");
        assert_eq!(issues[1].path, "skills/demo/SKILL.md:6");
        assert_eq!(issues[2].path, "roles/builder.md:6");
    }
}
