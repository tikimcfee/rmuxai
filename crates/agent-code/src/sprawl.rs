//! Production-vs-test LOC sprawl analyzer for Rust workspaces (`agent code sprawl`).
//!
//! Separates production lines from `#[cfg(test)]` blocks, `#[test]` functions,
//! integration test targets (`tests/`), and external test-only module files declared
//! under `#[cfg(test)] mod <name>;` so genuinely large production files surface
//! accurately without being masked or inflated by unit tests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::parity::{
    is_cfg_test_attr, skip_quoted_string, try_skip_char_literal, try_skip_raw_string,
};

/// Default threshold (production lines) for flagging sprawling files.
pub const DEFAULT_THRESHOLD_LOC: usize = 800;

/// Default number of top files returned.
pub const DEFAULT_TOP: usize = 25;

/// Options controlling [`sprawl`] and [`analyze_sprawl`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SprawlOptions {
    /// Maximum number of file entries to return (0 = unlimited).
    pub top: usize,
    /// Production-LOC threshold used to mark `over_threshold` (default: 800).
    pub threshold: usize,
    /// When `Some(min)`, filter output entries to files with `prod_lines >= min`.
    pub filter_min_prod: Option<usize>,
}

impl Default for SprawlOptions {
    fn default() -> Self {
        Self {
            top: DEFAULT_TOP,
            threshold: DEFAULT_THRESHOLD_LOC,
            filter_min_prod: None,
        }
    }
}

/// Line breakdown for a single Rust source file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SprawlFile {
    pub path: String,
    pub total_lines: usize,
    pub prod_lines: usize,
    pub test_lines: usize,
    pub prod_code_lines: usize,
    pub test_code_lines: usize,
    pub is_test_only: bool,
    pub over_threshold: bool,
}

/// Typed sprawl report separating production LOC from test-only code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SprawlReport {
    pub repo: String,
    pub threshold: usize,
    pub top: usize,
    pub total_files: usize,
    pub prod_files: usize,
    pub test_only_files: usize,
    pub total_lines: usize,
    pub total_prod_lines: usize,
    pub total_test_lines: usize,
    pub over_threshold_count: usize,
    pub files: Vec<SprawlFile>,
}

/// Pure line breakdown of one Rust file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileLocBreakdown {
    pub total_lines: usize,
    pub prod_lines: usize,
    pub test_lines: usize,
    pub prod_code_lines: usize,
    pub test_code_lines: usize,
    pub is_test_only: bool,
}

/// Scans `repo` on disk and produces a deterministic [`SprawlReport`].
pub fn sprawl(repo: &Path, opts: &SprawlOptions) -> Result<SprawlReport> {
    let canonical = std::fs::canonicalize(repo)
        .with_context(|| format!("resolving repository {}", repo.display()))?;
    let mut files = BTreeMap::new();
    collect_rust_files(&canonical, &canonical, &mut files)?;
    Ok(analyze_sprawl(
        &canonical.display().to_string(),
        &files,
        opts,
    ))
}

/// Pure analyzer over a map of repo-relative `.rs` paths to file contents.
pub fn analyze_sprawl(
    repo: &str,
    files: &BTreeMap<String, String>,
    opts: &SprawlOptions,
) -> SprawlReport {
    let test_only_paths = discover_test_only_modules(files);
    let mut entries = Vec::with_capacity(files.len());

    let mut total_lines = 0usize;
    let mut total_prod_lines = 0usize;
    let mut total_test_lines = 0usize;
    let mut prod_files = 0usize;
    let mut test_only_files = 0usize;
    let mut over_threshold_count = 0usize;

    for (path, src) in files {
        let is_test_only_file = test_only_paths.contains(path);
        let loc = analyze_rust_file(src, is_test_only_file);
        total_lines += loc.total_lines;
        total_prod_lines += loc.prod_lines;
        total_test_lines += loc.test_lines;
        if loc.is_test_only {
            test_only_files += 1;
        } else {
            prod_files += 1;
        }
        let over_threshold = !loc.is_test_only && loc.prod_lines >= opts.threshold;
        if over_threshold {
            over_threshold_count += 1;
        }

        if let Some(min_prod) = opts.filter_min_prod
            && (loc.is_test_only || loc.prod_lines < min_prod)
        {
            continue;
        }
        entries.push(SprawlFile {
            path: path.clone(),
            total_lines: loc.total_lines,
            prod_lines: loc.prod_lines,
            test_lines: loc.test_lines,
            prod_code_lines: loc.prod_code_lines,
            test_code_lines: loc.test_code_lines,
            is_test_only: loc.is_test_only,
            over_threshold,
        });
    }

    entries.sort_by(|a, b| {
        b.prod_lines
            .cmp(&a.prod_lines)
            .then_with(|| b.total_lines.cmp(&a.total_lines))
            .then_with(|| a.path.cmp(&b.path))
    });
    if opts.top > 0 && entries.len() > opts.top {
        entries.truncate(opts.top);
    }

    SprawlReport {
        repo: repo.to_string(),
        threshold: opts.threshold,
        top: opts.top,
        total_files: files.len(),
        prod_files,
        test_only_files,
        total_lines,
        total_prod_lines,
        total_test_lines,
        over_threshold_count,
        files: entries,
    }
}

/// Renders a concise human-readable table for a [`SprawlReport`].
pub fn format_sprawl_text(r: &SprawlReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Sprawl report for {} (threshold: {} prod LOC, over threshold: {})",
        r.repo, r.threshold, r.over_threshold_count
    );
    let _ = writeln!(
        out,
        "Totals: {} files ({} prod, {} test-only), {} lines ({} prod, {} test)",
        r.total_files,
        r.prod_files,
        r.test_only_files,
        r.total_lines,
        r.total_prod_lines,
        r.total_test_lines,
    );
    if r.files.is_empty() {
        let _ = writeln!(out, "No files match.");
        return out;
    }
    let _ = writeln!(
        out,
        "{:>7} {:>7} {:>7} {:>4}  PATH",
        "PROD", "TEST", "TOTAL", "FLAG"
    );
    for f in &r.files {
        let flag = if f.over_threshold {
            "OVER"
        } else if f.is_test_only {
            "TEST"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "{:>7} {:>7} {:>7} {:>4}  {}",
            f.prod_lines, f.test_lines, f.total_lines, flag, f.path
        );
    }
    out
}

/// Discovers every `.rs` file in `files` that is purely test code:
/// - Integration test targets (`tests/*.rs`, `*/tests/*.rs`)
/// - Files carrying `#![cfg(test)]`
/// - External module files referenced by `#[cfg(test)] mod <name>;` (including `#[path = "..."]`)
/// - Submodules declared transitively inside any test-only module file.
#[derive(Debug, Clone)]
struct ExternalModDecl {
    is_cfg_test: bool,
    name: String,
    explicit_path: Option<String>,
}

pub fn discover_test_only_modules(files: &BTreeMap<String, String>) -> BTreeSet<String> {
    let mut test_only: BTreeSet<String> = BTreeSet::new();
    let mut mod_decls: BTreeMap<&str, Vec<ExternalModDecl>> = BTreeMap::new();

    for (path, src) in files {
        if is_integration_test_path(path) || has_inner_cfg_test(src) {
            test_only.insert(path.clone());
        }
        let decls = extract_external_mod_decls(src);
        for decl in &decls {
            if decl.is_cfg_test {
                for target in
                    resolve_child_module_paths(path, &decl.name, decl.explicit_path.as_deref())
                {
                    if files.contains_key(&target) {
                        test_only.insert(target);
                    }
                }
            }
        }
        mod_decls.insert(path.as_str(), decls);
    }

    // Fixed-point propagation: any child `mod foo;` inside a test-only module is test-only too.
    loop {
        let mut added = Vec::new();
        for parent in &test_only {
            if let Some(decls) = mod_decls.get(parent.as_str()) {
                for decl in decls {
                    for target in resolve_child_module_paths(
                        parent,
                        &decl.name,
                        decl.explicit_path.as_deref(),
                    ) {
                        if files.contains_key(&target) && !test_only.contains(&target) {
                            added.push(target);
                        }
                    }
                }
            }
        }
        if added.is_empty() {
            break;
        }
        test_only.extend(added);
    }

    test_only
}

fn is_integration_test_path(path: &str) -> bool {
    path.starts_with("tests/") || path.contains("/tests/")
}

pub(crate) fn resolve_child_module_paths(
    parent_file: &str,
    mod_name: &str,
    explicit_path: Option<&str>,
) -> Vec<String> {
    let parent = Path::new(parent_file);
    let parent_dir = parent.parent().unwrap_or_else(|| Path::new(""));

    if let Some(rel) = explicit_path {
        let joined = normalize_rel_path(&parent_dir.join(rel));
        return vec![joined];
    }

    let file_name = parent.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let stem = parent.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let mut candidates = Vec::new();

    if matches!(file_name, "lib.rs" | "main.rs" | "mod.rs") {
        candidates.push(normalize_rel_path(
            &parent_dir.join(format!("{mod_name}.rs")),
        ));
        candidates.push(normalize_rel_path(
            &parent_dir.join(mod_name).join("mod.rs"),
        ));
    } else {
        // Rust 2018+ module layout: `foo.rs` declares `mod bar;` at `foo/bar.rs` or `foo/bar/mod.rs`
        // (never sibling `bar.rs`, which would collide with an unrelated module).
        let sub_dir = parent_dir.join(stem);
        candidates.push(normalize_rel_path(&sub_dir.join(format!("{mod_name}.rs"))));
        candidates.push(normalize_rel_path(&sub_dir.join(mod_name).join("mod.rs")));
    }
    candidates
}

fn normalize_rel_path(p: &Path) -> String {
    let mut parts: Vec<String> = Vec::new();
    for comp in p.components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                parts.pop();
            }
            std::path::Component::Normal(s) => {
                parts.push(s.to_string_lossy().into_owned());
            }
            _ => {}
        }
    }
    parts.join("/")
}

/// Pure line-level classifier separating production lines from `#[cfg(test)]` / `#[test]` lines.
pub fn analyze_rust_file(src: &str, is_test_only_file: bool) -> FileLocBreakdown {
    let lines: Vec<&str> = src.lines().collect();
    let total_lines = lines.len();
    if total_lines == 0 {
        return FileLocBreakdown {
            is_test_only: is_test_only_file,
            ..Default::default()
        };
    }

    let code_mask = non_comment_code_line_mask(src, total_lines);

    if is_test_only_file || has_inner_cfg_test(src) {
        let test_code_lines = code_mask.iter().filter(|&&b| b).count();
        return FileLocBreakdown {
            total_lines,
            prod_lines: 0,
            test_lines: total_lines,
            prod_code_lines: 0,
            test_code_lines,
            is_test_only: true,
        };
    }

    let test_mask = find_test_line_mask(src, total_lines);
    let mut prod_lines = 0usize;
    let mut test_lines = 0usize;
    let mut prod_code_lines = 0usize;
    let mut test_code_lines = 0usize;

    for idx in 0..total_lines {
        if test_mask[idx] {
            test_lines += 1;
            if code_mask[idx] {
                test_code_lines += 1;
            }
        } else {
            prod_lines += 1;
            if code_mask[idx] {
                prod_code_lines += 1;
            }
        }
    }

    FileLocBreakdown {
        total_lines,
        prod_lines,
        test_lines,
        prod_code_lines,
        test_code_lines,
        is_test_only: prod_lines == 0 && test_lines > 0,
    }
}

/// Computes a boolean mask of lines containing at least one non-whitespace, non-comment token.
fn non_comment_code_line_mask(src: &str, line_count: usize) -> Vec<bool> {
    let mut mask = vec![false; line_count];
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    let mut line = 0usize;

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            i += 1;
            continue;
        }
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < n && depth > 0 {
                if bytes[i] == b'\n' {
                    line += 1;
                    i += 1;
                } else if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if line < line_count {
            mask[line] = true;
        }
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            for &ch in &bytes[i..next_i] {
                if ch == b'\n' {
                    line += 1;
                    if line < line_count {
                        mask[line] = true;
                    }
                }
            }
            i = next_i;
            continue;
        }
        if b == b'"' {
            let next_i = skip_quoted_string(bytes, i);
            for &ch in &bytes[i..next_i] {
                if ch == b'\n' {
                    line += 1;
                    if line < line_count {
                        mask[line] = true;
                    }
                }
            }
            i = next_i;
            continue;
        }
        if b == b'b'
            && i + 1 < n
            && bytes[i + 1] == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i + 1)
        {
            i = next_i;
            continue;
        }
        if b == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i)
        {
            i = next_i;
            continue;
        }
        i += 1;
    }
    mask
}

#[derive(Debug, Clone)]
enum SpanTok {
    Attr {
        inner: bool,
        text: String,
        start_line: usize,
        end_line: usize,
    },
    Ident {
        text: String,
        line: usize,
    },
    BraceOpen(usize),
    BraceClose(usize),
    ParenOpen(usize),
    ParenClose(usize),
    BracketOpen(usize),
    BracketClose(usize),
    AngleOpen(usize),
    AngleClose(usize),
    Comma(usize),
    Semi(usize),
}

fn scan_span_tokens(src: &str) -> Vec<SpanTok> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    let mut line = 0usize;
    let mut out = Vec::new();

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            i += 1;
            continue;
        }
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Nested block comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < n && depth > 0 {
                if bytes[i] == b'\n' {
                    line += 1;
                    i += 1;
                } else if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Raw string
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            line += bytes[i..next_i].iter().filter(|&&c| c == b'\n').count();
            i = next_i;
            continue;
        }
        // Byte/C string
        if (b == b'b' || b == b'c') && i + 1 < n && bytes[i + 1] == b'"' {
            let next_i = skip_quoted_string(bytes, i + 1);
            line += bytes[i..next_i].iter().filter(|&&c| c == b'\n').count();
            i = next_i;
            continue;
        }
        // Regular string
        if b == b'"' {
            let next_i = skip_quoted_string(bytes, i);
            line += bytes[i..next_i].iter().filter(|&&c| c == b'\n').count();
            i = next_i;
            continue;
        }
        // Char literal vs lifetime
        if b == b'b'
            && i + 1 < n
            && bytes[i + 1] == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i + 1)
        {
            i = next_i;
            continue;
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(bytes, i) {
                i = next_i;
                continue;
            }
            i += 1;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            continue;
        }
        // Attribute #[...] or #![...]
        if b == b'#' {
            let (inner, bpos) = if i + 2 < n && bytes[i + 1] == b'!' && bytes[i + 2] == b'[' {
                (true, Some(i + 2))
            } else if i + 1 < n && bytes[i + 1] == b'[' {
                (false, Some(i + 1))
            } else {
                (false, None)
            };
            if let Some(open) = bpos {
                let start_line = line;
                let mut j = open + 1;
                let mut depth = 1usize;
                while j < n && depth > 0 {
                    let cb = bytes[j];
                    if cb == b'\n' {
                        line += 1;
                        j += 1;
                    } else if let Some(next_j) = try_skip_raw_string(bytes, j) {
                        line += bytes[j..next_j].iter().filter(|&&c| c == b'\n').count();
                        j = next_j;
                    } else if cb == b'"' {
                        let next_j = skip_quoted_string(bytes, j);
                        line += bytes[j..next_j].iter().filter(|&&c| c == b'\n').count();
                        j = next_j;
                    } else if cb == b'[' {
                        depth += 1;
                        j += 1;
                    } else if cb == b']' {
                        depth -= 1;
                        j += 1;
                    } else {
                        j += 1;
                    }
                }
                let close_end = if depth == 0 && j > open + 1 { j - 1 } else { j };
                let text = src[open + 1..close_end]
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                out.push(SpanTok::Attr {
                    inner,
                    text,
                    start_line,
                    end_line: line,
                });
                i = j;
                continue;
            }
        }
        // Skip two-character arrow / comparison / shift operators so `->`, `=>`,
        // `<=`, `>=`, `<<`, `>>` never disturb generic `<>` depth tracking.
        if (b == b'-' || b == b'=') && i + 1 < n && bytes[i + 1] == b'>' {
            i += 2;
            continue;
        }
        if (b == b'<' || b == b'>') && i + 1 < n && (bytes[i + 1] == b'=' || bytes[i + 1] == b) {
            i += 2;
            continue;
        }
        match b {
            b'{' => {
                out.push(SpanTok::BraceOpen(line));
                i += 1;
                continue;
            }
            b'}' => {
                out.push(SpanTok::BraceClose(line));
                i += 1;
                continue;
            }
            b'(' => {
                out.push(SpanTok::ParenOpen(line));
                i += 1;
                continue;
            }
            b')' => {
                out.push(SpanTok::ParenClose(line));
                i += 1;
                continue;
            }
            b'[' => {
                out.push(SpanTok::BracketOpen(line));
                i += 1;
                continue;
            }
            b']' => {
                out.push(SpanTok::BracketClose(line));
                i += 1;
                continue;
            }
            b'<' => {
                out.push(SpanTok::AngleOpen(line));
                i += 1;
                continue;
            }
            b'>' => {
                out.push(SpanTok::AngleClose(line));
                i += 1;
                continue;
            }
            b',' => {
                out.push(SpanTok::Comma(line));
                i += 1;
                continue;
            }
            b';' => {
                out.push(SpanTok::Semi(line));
                i += 1;
                continue;
            }
            _ => {}
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(SpanTok::Ident {
                text: src[start..i].to_string(),
                line,
            });
            continue;
        }
        let ch_len = src[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
    }
    out
}

fn has_inner_cfg_test(src: &str) -> bool {
    scan_span_tokens(src)
        .into_iter()
        .any(|t| matches!(t, SpanTok::Attr { inner: true, text, .. } if is_cfg_test_attr(&text)))
}

fn parse_path_attr(attr_text: &str) -> Option<String> {
    let rest = attr_text.strip_prefix("path")?.trim();
    let rest = rest.strip_prefix('=')?.trim();
    let inner = rest.strip_prefix('"')?.strip_suffix('"')?;
    Some(inner.to_string())
}

/// Extracts external `mod <name>;` declarations with whether they are gated by `#[cfg(test)]`
/// and any attached `#[path = "..."]` attribute.
fn extract_external_mod_decls(src: &str) -> Vec<ExternalModDecl> {
    let toks = scan_span_tokens(src);
    let mut out = Vec::new();
    let mut brace_depth = 0usize;
    let mut pending_cfg_test = false;
    let mut pending_path: Option<String> = None;

    let mut i = 0;
    while i < toks.len() {
        match &toks[i] {
            SpanTok::Attr {
                inner: false, text, ..
            } => {
                if is_cfg_test_attr(text) {
                    pending_cfg_test = true;
                }
                if let Some(p) = parse_path_attr(text) {
                    pending_path = Some(p);
                }
            }
            SpanTok::Ident { text, .. } if text == "mod" && brace_depth == 0 => {
                if let Some(SpanTok::Ident { text: name, .. }) = toks.get(i + 1)
                    && matches!(toks.get(i + 2), Some(SpanTok::Semi(_)))
                {
                    out.push(ExternalModDecl {
                        is_cfg_test: pending_cfg_test,
                        name: name.clone(),
                        explicit_path: pending_path.take(),
                    });
                    pending_cfg_test = false;
                    i += 3;
                    continue;
                }
            }
            SpanTok::BraceOpen(_) => {
                brace_depth += 1;
                pending_cfg_test = false;
                pending_path = None;
            }
            SpanTok::BraceClose(_) => {
                brace_depth = brace_depth.saturating_sub(1);
                pending_cfg_test = false;
                pending_path = None;
            }
            SpanTok::Semi(_) => {
                pending_cfg_test = false;
                pending_path = None;
            }
            _ => {}
        }
        i += 1;
    }
    out
}

fn is_standalone_test_attr(attr_text: &str) -> bool {
    let head = attr_text
        .split(['(', '='])
        .next()
        .unwrap_or(attr_text)
        .trim();
    head == "test" || head.ends_with("::test") || head == "rstest" || head.ends_with("::rstest")
}

fn is_item_keyword(text: &str) -> bool {
    matches!(
        text,
        "fn" | "struct"
            | "enum"
            | "trait"
            | "impl"
            | "mod"
            | "type"
            | "const"
            | "static"
            | "use"
            | "extern"
            | "macro_rules"
    )
}

/// Marks every 0-indexed line belonging to a `#[cfg(test)]` item, field, variant, or `#[test]` fn.
fn find_test_line_mask(src: &str, line_count: usize) -> Vec<bool> {
    let toks = scan_span_tokens(src);
    let mut mask = vec![false; line_count];

    let mut brace_depth = 0usize;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut angle_depth = 0usize;
    // (start_line, armed_brace_depth, saw_item_keyword)
    let mut pending_test: Option<(usize, usize, bool)> = None;
    // (target_brace_depth, start_line)
    let mut active_test_block: Option<(usize, usize)> = None;
    let mut last_line = 0usize;

    for tok in &toks {
        match *tok {
            SpanTok::Attr {
                inner: false,
                ref text,
                start_line,
                end_line,
            } => {
                if active_test_block.is_none()
                    && (is_cfg_test_attr(text) || is_standalone_test_attr(text))
                    && pending_test.is_none()
                {
                    pending_test = Some((start_line, brace_depth, false));
                }
                last_line = end_line;
            }
            SpanTok::Attr {
                inner: true,
                end_line,
                ..
            } => {
                last_line = end_line;
            }
            SpanTok::Ident { ref text, line } => {
                if let Some((_, armed_depth, ref mut saw_item)) = pending_test
                    && brace_depth == armed_depth
                    && paren_depth == 0
                    && bracket_depth == 0
                    && angle_depth == 0
                    && is_item_keyword(text)
                {
                    *saw_item = true;
                }
                last_line = line;
            }
            SpanTok::ParenOpen(line) => {
                paren_depth += 1;
                last_line = line;
            }
            SpanTok::ParenClose(line) => {
                paren_depth = paren_depth.saturating_sub(1);
                last_line = line;
            }
            SpanTok::BracketOpen(line) => {
                bracket_depth += 1;
                last_line = line;
            }
            SpanTok::BracketClose(line) => {
                bracket_depth = bracket_depth.saturating_sub(1);
                last_line = line;
            }
            SpanTok::AngleOpen(line) => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth += 1;
                }
                last_line = line;
            }
            SpanTok::AngleClose(line) => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = angle_depth.saturating_sub(1);
                }
                last_line = line;
            }
            SpanTok::BraceOpen(line) => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                }
                if active_test_block.is_none()
                    && paren_depth == 0
                    && bracket_depth == 0
                    && let Some((start_line, armed_depth, _)) = pending_test
                    && brace_depth == armed_depth
                {
                    pending_test = None;
                    active_test_block = Some((brace_depth, start_line));
                }
                brace_depth += 1;
                last_line = line;
            }
            SpanTok::BraceClose(end_line) => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                }
                // Handle trailing `#[cfg(test)]` field/variant with no trailing comma before `}`.
                if active_test_block.is_none()
                    && paren_depth == 0
                    && bracket_depth == 0
                    && let Some((start_line, armed_depth, saw_item)) = pending_test
                    && brace_depth == armed_depth
                    && brace_depth > 0
                    && !saw_item
                {
                    mark_range(&mut mask, start_line, last_line.max(start_line));
                    pending_test = None;
                }
                brace_depth = brace_depth.saturating_sub(1);
                if let Some((target_depth, start_line)) = active_test_block
                    && brace_depth == target_depth
                {
                    mark_range(&mut mask, start_line, end_line);
                    active_test_block = None;
                }
                last_line = end_line;
            }
            SpanTok::Comma(end_line) => {
                // `#[cfg(test)]` struct field or enum variant ends at top-level `,` inside
                // struct/enum, NEVER inside generic `<A, B>` lists or on items (`fn`/`where`).
                if active_test_block.is_none()
                    && paren_depth == 0
                    && bracket_depth == 0
                    && angle_depth == 0
                    && let Some((start_line, armed_depth, saw_item)) = pending_test
                    && brace_depth == armed_depth
                    && brace_depth > 0
                    && !saw_item
                {
                    mark_range(&mut mask, start_line, end_line);
                    pending_test = None;
                }
                last_line = end_line;
            }
            SpanTok::Semi(end_line) => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                }
                // Ignore `;` inside `[T; N]` array types or parenthesized expressions.
                if active_test_block.is_none()
                    && paren_depth == 0
                    && bracket_depth == 0
                    && let Some((start_line, armed_depth, _)) = pending_test
                    && brace_depth == armed_depth
                {
                    mark_range(&mut mask, start_line, end_line);
                    pending_test = None;
                }
                last_line = end_line;
            }
        }
    }
    if let Some((_, start_line)) = active_test_block {
        mark_range(&mut mask, start_line, line_count.saturating_sub(1));
    }

    mask
}

fn mark_range(mask: &mut [bool], start: usize, end: usize) {
    let hi = end.min(mask.len().saturating_sub(1));
    for slot in mask.iter_mut().take(hi + 1).skip(start) {
        *slot = true;
    }
}

fn collect_rust_files(root: &Path, dir: &Path, out: &mut BTreeMap<String, String>) -> Result<()> {
    let entries =
        std::fs::read_dir(dir).with_context(|| format!("reading directory {}", dir.display()))?;
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry?;
        paths.push(entry.path());
    }
    paths.sort();

    for path in paths {
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(_) => continue,
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if meta.is_dir() {
            if matches!(name, ".git" | "target" | "vendor" | "node_modules")
                || name.starts_with('.')
            {
                continue;
            }
            collect_rust_files(root, &path, out)?;
        } else if meta.is_file() && path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if let Ok(content) = std::fs::read_to_string(&path) {
                out.insert(rel, content);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separates_inline_cfg_test_module_from_production_loc() {
        let src = "\
pub fn add(a: i32, b: i32) -> i32 {
    a + b
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds() {
        assert_eq!(add(1, 2), 3);
    }
}
";
        let loc = analyze_rust_file(src, false);
        assert_eq!(loc.total_lines, 13);
        assert_eq!(loc.prod_lines, 4);
        assert_eq!(loc.test_lines, 9);
        assert_eq!(loc.prod_code_lines, 3);
        assert!(!loc.is_test_only);
    }

    #[test]
    fn detects_external_cfg_test_modules_and_transitive_children() {
        let files = BTreeMap::from([
            (
                "src/lib.rs".into(),
                "pub mod core;\n#[cfg(test)]\nmod testenv;\n#[cfg(test)]\nmod suite;\n".into(),
            ),
            ("src/core.rs".into(), "pub fn work() {}\n".into()),
            ("src/testenv.rs".into(), "pub fn helper() {}\n".into()),
            ("src/suite.rs".into(), "mod cases;\n".into()),
            (
                "src/suite/cases.rs".into(),
                "#[test]\nfn case_one() {}\n".into(),
            ),
            (
                "tests/integration.rs".into(),
                "#[test]\nfn e2e() {}\n".into(),
            ),
        ]);

        let report = analyze_sprawl(
            "/repo",
            &files,
            &SprawlOptions {
                top: 20,
                threshold: 10,
                filter_min_prod: None,
            },
        );

        assert_eq!(report.total_files, 6);
        assert_eq!(report.prod_files, 2);
        assert_eq!(report.test_only_files, 4);
        let test_only: Vec<&str> = report
            .files
            .iter()
            .filter(|f| f.is_test_only)
            .map(|f| f.path.as_str())
            .collect();
        assert!(test_only.contains(&"src/testenv.rs"));
        assert!(test_only.contains(&"src/suite.rs"));
        assert!(test_only.contains(&"src/suite/cases.rs"));
        assert!(test_only.contains(&"tests/integration.rs"));
        assert_eq!(report.files[0].path, "src/lib.rs");
    }

    #[test]
    fn ranks_by_production_loc_not_total_loc_inflated_by_tests() {
        let big_tests = format!(
            "pub fn tiny() {{}}\n#[cfg(test)]\nmod tests {{\n{}\n}}\n",
            "    #[test]\n    fn t() {}\n".repeat(40)
        );
        let big_prod = format!("pub fn prod() {{\n{}}}\n", "    let _ = 1;\n".repeat(30));

        let files = BTreeMap::from([
            ("src/small_with_huge_tests.rs".into(), big_tests),
            ("src/big_prod.rs".into(), big_prod),
        ]);

        let report = analyze_sprawl(
            "/repo",
            &files,
            &SprawlOptions {
                top: 10,
                threshold: 25,
                filter_min_prod: None,
            },
        );

        assert_eq!(report.files[0].path, "src/big_prod.rs");
        assert!(report.files[0].over_threshold);
        assert_eq!(report.files[1].path, "src/small_with_huge_tests.rs");
        assert!(!report.files[1].over_threshold);
        assert_eq!(report.over_threshold_count, 1);

        let json = serde_json::to_string(&report).unwrap();
        let back: SprawlReport = serde_json::from_str(&json).unwrap();
        assert_eq!(report, back);
    }

    #[test]
    fn threshold_filter_excludes_test_only_and_small_files() {
        let files = BTreeMap::from([
            ("src/large.rs".into(), "fn a() {}\n".repeat(50)),
            ("src/small.rs".into(), "fn b() {}\n".repeat(5)),
            (
                "tests/huge_test.rs".into(),
                "#[test] fn c() {}\n".repeat(200),
            ),
        ]);

        let report = analyze_sprawl(
            "/repo",
            &files,
            &SprawlOptions {
                top: 10,
                threshold: 20,
                filter_min_prod: Some(20),
            },
        );
        assert_eq!(report.files.len(), 1);
        assert_eq!(report.files[0].path, "src/large.rs");
    }

    #[test]
    fn cfg_test_struct_field_does_not_swallow_following_impl_block() {
        let src = "\
pub struct Config {
    pub name: String,
    #[cfg(test)]
    pub test_hook: bool,
}

impl Config {
    pub fn run(&self) -> usize {
        self.name.len()
    }
}
";
        let loc = analyze_rust_file(src, false);
        assert_eq!(loc.test_lines, 2, "only #[cfg(test)] field lines are test");
        assert_eq!(loc.prod_lines, 9, "struct and impl remain production lines");
    }

    #[test]
    fn semicolon_inside_array_type_in_test_fn_signature_does_not_end_test_span() {
        let src = "\
pub fn prod() -> usize { 1 }

#[cfg(test)]
fn make_buf(input: [u8; 4]) -> [u8; 4] {
    let mut out = input;
    out[0] = 9;
    out
}
";
        let loc = analyze_rust_file(src, false);
        assert_eq!(loc.prod_lines, 2);
        assert_eq!(loc.test_lines, 6);
    }

    #[test]
    fn non_root_cfg_test_mod_does_not_mark_unrelated_sibling_file_as_test_only() {
        let files = BTreeMap::from([
            (
                "src/lib.rs".into(),
                "pub mod feature;\npub mod util;\n".into(),
            ),
            ("src/feature.rs".into(), "#[cfg(test)]\nmod util;\n".into()),
            ("src/feature/util.rs".into(), "pub fn helper() {}\n".into()),
            ("src/util.rs".into(), "pub fn real_prod() {}\n".into()),
        ]);
        let test_only = discover_test_only_modules(&files);
        assert!(test_only.contains("src/feature/util.rs"));
        assert!(
            !test_only.contains("src/util.rs"),
            "unrelated sibling src/util.rs must NOT be marked test-only"
        );
    }

    #[test]
    fn char_literal_quotes_do_not_corrupt_code_line_mask() {
        let src = "pub fn is_quote(c: char) -> bool {\n    c == '\"'\n}\n// trailing comment\n";
        let loc = analyze_rust_file(src, false);
        assert_eq!(loc.prod_lines, 4);
        assert_eq!(loc.prod_code_lines, 3);
    }

    #[test]
    fn cfg_test_generic_method_and_where_clause_inside_impl_are_counted_as_test() {
        let src = "\
pub struct S;
impl S {
    pub fn prod(&self) -> usize { 1 }
    #[cfg(test)]
    fn f<A, B>(a: A, b: B) -> (A, B)
    where
        A: Copy,
        B: Clone,
    {
        (a, b)
    }
}
";
        let loc = analyze_rust_file(src, false);
        assert_eq!(
            loc.test_lines, 8,
            "generic #[cfg(test)] fn with <A, B> and where clause must be counted as test"
        );
        assert_eq!(loc.prod_lines, 4);
    }

    #[test]
    fn cfg_test_generic_struct_field_does_not_end_early_inside_angle_brackets() {
        let src = "\
pub struct Holder {
    #[cfg(test)]
    pub map: std::collections::BTreeMap<String, u32>,
    pub real: usize,
}
";
        let loc = analyze_rust_file(src, false);
        assert_eq!(loc.test_lines, 2);
        assert_eq!(loc.prod_lines, 3);
    }

    #[test]
    fn unterminated_attribute_at_eof_does_not_panic() {
        let loc1 = analyze_rust_file("#[", false);
        assert_eq!(loc1.total_lines, 1);
        let loc2 = analyze_rust_file("#![", false);
        assert_eq!(loc2.total_lines, 1);
        let loc3 = analyze_rust_file("#[cfg(test", false);
        assert_eq!(loc3.total_lines, 1);
    }
}
