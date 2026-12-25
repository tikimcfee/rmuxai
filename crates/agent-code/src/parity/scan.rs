//! Lightweight comment/string/attribute-aware Rust lexical scanner for parity metrics.

use std::collections::{BTreeMap, BTreeSet};

use crate::sprawl::{discover_test_only_modules, resolve_child_module_paths};

#[derive(Debug, Clone)]
pub(super) struct TestRecord {
    pub(super) qualified: String,
    pub(super) bare: String,
    pub(super) body_hash: u64,
    pub(super) attrs: Vec<String>,
}

/// One external `mod <name>;` declaration resolved to its Rust 2018+ candidate paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExternalModMount {
    pub(super) parent_file: String,
    pub(super) mod_name: String,
    pub(super) is_cfg_test: bool,
    pub(super) candidate_paths: Vec<String>,
}

#[derive(Debug, Default)]
pub(super) struct RustSideMetrics {
    pub(super) tests: Vec<TestRecord>,
    pub(super) unsafe_count: usize,
    pub(super) unsafe_bodies: BTreeMap<String, usize>,
    pub(super) safety_comments: usize,
    pub(super) allows: BTreeMap<String, usize>,
    pub(super) expects: BTreeMap<String, usize>,
    pub(super) lint_guards: BTreeMap<String, usize>,
    pub(super) test_sleeps: usize,
    pub(super) pub_items: BTreeMap<String, usize>,
    pub(super) serde_attrs: BTreeMap<String, usize>,
    pub(super) cfg_attrs: BTreeMap<String, usize>,
    pub(super) external_mod_mounts: Vec<ExternalModMount>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TokKind {
    Ident(String),
    Punct(char),
    DoubleColon,
    Attr { inner: bool, text: String },
    Lit(String),
    Op(String),
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokKind,
}

pub(super) fn collect_rust_side(files: &BTreeMap<&str, &str>) -> RustSideMetrics {
    let owned: BTreeMap<String, String> = files
        .iter()
        .map(|(&k, &v)| (k.to_string(), v.to_string()))
        .collect();
    let discovered_test_only = discover_test_only_modules(&owned);

    let mut out = RustSideMetrics::default();
    for (&path, &src) in files {
        let is_external_test_mod = discovered_test_only.contains(path);
        scan_rust_file(path, src, is_external_test_mod, &mut out);
    }
    out
}

/// Tokenizes Rust source preserving real literals and operators while counting `SAFETY:` comments.
/// Handles line comments, nested block comments, strings, raw strings, byte/c strings,
/// char literals (without confusing lifetimes), and balanced `#[]`/`#![]` attributes.
fn tokenize_rust(src: &str) -> (Vec<Token>, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    let mut tokens = Vec::new();
    let mut safety_comments = 0usize;

    while i < n {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            let start = i;
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            if src[start..i].contains("SAFETY:") {
                safety_comments += 1;
            }
            continue;
        }
        // Nested block comment
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            let mut depth = 1usize;
            while i < n && depth > 0 {
                if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if src[start..i].contains("SAFETY:") {
                safety_comments += 1;
            }
            continue;
        }
        // Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            tokens.push(Token {
                kind: TokKind::Lit(src[i..next_i].to_string()),
            });
            i = next_i;
            continue;
        }
        // Byte/C string literal: b"...", c"..."
        if (b == b'b' || b == b'c') && i + 1 < n && bytes[i + 1] == b'"' {
            let next_i = skip_quoted_string(bytes, i + 1);
            tokens.push(Token {
                kind: TokKind::Lit(src[i..next_i].to_string()),
            });
            i = next_i;
            continue;
        }
        // Normal string literal
        if b == b'"' {
            let next_i = skip_quoted_string(bytes, i);
            tokens.push(Token {
                kind: TokKind::Lit(src[i..next_i].to_string()),
            });
            i = next_i;
            continue;
        }
        // Byte char literal b'x'
        if b == b'b'
            && i + 1 < n
            && bytes[i + 1] == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i + 1)
        {
            tokens.push(Token {
                kind: TokKind::Lit(src[i..next_i].to_string()),
            });
            i = next_i;
            continue;
        }
        // Char literal vs lifetime
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(bytes, i) {
                tokens.push(Token {
                    kind: TokKind::Lit(src[i..next_i].to_string()),
                });
                i = next_i;
                continue;
            }
            let start = i;
            i += 1;
            while i < n && is_ident_cont(bytes[i]) {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Op(src[start..i].to_string()),
            });
            continue;
        }
        // Numeric literal
        if b.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Lit(src[start..i].to_string()),
            });
            continue;
        }
        // Attribute: #[...] or #![...]
        if b == b'#' {
            let (inner, bracket_pos) = if i + 2 < n && bytes[i + 1] == b'!' && bytes[i + 2] == b'['
            {
                (true, Some(i + 2))
            } else if i + 1 < n && bytes[i + 1] == b'[' {
                (false, Some(i + 1))
            } else {
                (false, None)
            };
            if let Some(bpos) = bracket_pos {
                let (end, inner_safety, closed) = skip_balanced_bracket(src, bpos);
                safety_comments += inner_safety;
                let content_end = if closed && end > bpos + 1 {
                    end - 1
                } else {
                    end
                };
                let content = normalize_ws(&src[bpos + 1..content_end]);
                tokens.push(Token {
                    kind: TokKind::Attr {
                        inner,
                        text: content,
                    },
                });
                i = end;
                continue;
            }
        }
        if b == b':' && i + 1 < n && bytes[i + 1] == b':' {
            tokens.push(Token {
                kind: TokKind::DoubleColon,
            });
            i += 2;
            continue;
        }
        // Raw identifier r#foo
        if b == b'r'
            && i + 2 < n
            && bytes[i + 1] == b'#'
            && is_ident_start(bytes[i + 2])
            && !matches!(bytes[i + 2], b'"' | b'#')
        {
            let start = i;
            i += 2;
            while i < n && is_ident_cont(bytes[i]) {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Ident(src[start..i].to_string()),
            });
            continue;
        }
        if is_ident_start(b) {
            let start = i;
            i += 1;
            while i < n && is_ident_cont(bytes[i]) {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Ident(src[start..i].to_string()),
            });
            continue;
        }
        if matches!(
            b,
            b'{' | b'}' | b'(' | b')' | b'[' | b']' | b';' | b',' | b'<' | b'>'
        ) {
            tokens.push(Token {
                kind: TokKind::Punct(b as char),
            });
            i += 1;
            continue;
        }
        let ch_len = src[i..].chars().next().map_or(1, char::len_utf8);
        tokens.push(Token {
            kind: TokKind::Op(src[i..i + ch_len].to_string()),
        });
        i += ch_len;
    }

    (tokens, safety_comments)
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

pub(crate) fn try_skip_raw_string(bytes: &[u8], start: usize) -> Option<usize> {
    let n = bytes.len();
    let mut i = start;
    if i >= n {
        return None;
    }
    if bytes[i] == b'b' || bytes[i] == b'c' {
        i += 1;
    }
    if i >= n || bytes[i] != b'r' {
        return None;
    }
    i += 1;
    let mut hashes = 0usize;
    while i < n && bytes[i] == b'#' {
        hashes += 1;
        i += 1;
    }
    if i >= n || bytes[i] != b'"' {
        return None;
    }
    i += 1;
    while i < n {
        if bytes[i] == b'"' {
            let mut matched = 0usize;
            while matched < hashes && i + 1 + matched < n && bytes[i + 1 + matched] == b'#' {
                matched += 1;
            }
            if matched == hashes {
                return Some(i + 1 + hashes);
            }
        }
        i += 1;
    }
    Some(n)
}

pub(crate) fn skip_quoted_string(bytes: &[u8], quote_pos: usize) -> usize {
    let n = bytes.len();
    let mut i = quote_pos + 1;
    while i < n {
        match bytes[i] {
            b'\\' => i = (i + 2).min(n),
            b'"' => return i + 1,
            _ => i += 1,
        }
    }
    n
}

pub(crate) fn try_skip_char_literal(bytes: &[u8], quote_pos: usize) -> Option<usize> {
    let n = bytes.len();
    let i = quote_pos + 1;
    if i >= n {
        return None;
    }
    if bytes[i] == b'\\' {
        let mut j = i + 2;
        while j < n && j < quote_pos + 14 {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            if bytes[j] == b'\n' {
                return None;
            }
            j += 1;
        }
        return None;
    }
    let rest = std::str::from_utf8(&bytes[i..]).ok()?;
    let ch = rest.chars().next()?;
    let after = i + ch.len_utf8();
    if after < n && bytes[after] == b'\'' {
        return Some(after + 1);
    }
    None
}

fn skip_balanced_bracket(src: &str, open_pos: usize) -> (usize, usize, bool) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = open_pos + 1;
    let mut depth = 1usize;
    let mut safety = 0usize;
    while i < n && depth > 0 {
        let b = bytes[i];
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            let s = i;
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            if src[s..i].contains("SAFETY:") {
                safety += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            let s = i;
            i += 2;
            let mut cd = 1usize;
            while i < n && cd > 0 {
                if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    cd += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    cd -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if src[s..i].contains("SAFETY:") {
                safety += 1;
            }
            continue;
        }
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            i = next_i;
            continue;
        }
        if b == b'"' {
            i = skip_quoted_string(bytes, i);
            continue;
        }
        if b == b'[' {
            depth += 1;
        } else if b == b']' {
            depth -= 1;
        }
        i += 1;
    }
    (i, safety, depth == 0)
}

fn normalize_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_test_attr(attr_text: &str) -> bool {
    let head = attr_text
        .split(['(', '='])
        .next()
        .unwrap_or(attr_text)
        .trim();
    matches!(
        head,
        "test" | "bench" | "rstest" | "test_case" | "wasm_bindgen_test" | "proptest"
    ) || head.ends_with("::test")
        || head.ends_with("::bench")
        || head.ends_with("::rstest")
        || head.ends_with("::test_case")
        || head.ends_with("::wasm_bindgen_test")
        || head.ends_with("::proptest")
}

fn is_test_modifier_attr(attr_text: &str) -> bool {
    let head = attr_text
        .split(['(', '='])
        .next()
        .unwrap_or(attr_text)
        .trim();
    matches!(head, "ignore" | "should_panic")
}

pub(crate) fn is_cfg_test_attr(attr_text: &str) -> bool {
    let trimmed = attr_text.trim();
    let Some(inner) = trimmed
        .strip_prefix("cfg")
        .map(str::trim)
        .and_then(|s| s.strip_prefix('('))
        .and_then(|s| s.strip_suffix(')'))
    else {
        return false;
    };
    let inner = inner.trim();
    if inner == "test" {
        return true;
    }
    if let Some(all_body) = inner
        .strip_prefix("all")
        .map(str::trim)
        .and_then(|s| s.strip_prefix('('))
        .and_then(|s| s.strip_suffix(')'))
    {
        return all_body.split(',').any(|part| part.trim() == "test");
    }
    false
}

/// Splits top-level comma-separated arguments inside `(...)`, respecting nested delimiters and strings.
fn split_top_level_args(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < n {
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            i = next_i;
            continue;
        }
        if bytes[i] == b'"' {
            i = skip_quoted_string(bytes, i);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(s[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    let tail = s[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

fn is_test_only_path(path: &str) -> bool {
    path.starts_with("tests/")
        || path.contains("/tests/")
        || path.ends_with("_test.rs")
        || path.ends_with("_tests.rs")
        || path.ends_with("/tests.rs")
        || path == "tests.rs"
}

fn file_module_prefix(path: &str) -> String {
    let no_ext = path.strip_suffix(".rs").unwrap_or(path);
    let trimmed = no_ext
        .strip_suffix("/mod")
        .or_else(|| no_ext.strip_suffix("/lib"))
        .or_else(|| no_ext.strip_suffix("/main"))
        .unwrap_or(no_ext);
    trimmed.replace('/', "::")
}

fn crate_prefix(path: &str) -> String {
    if let Some(idx) = path.find("/src/") {
        return path[..idx].to_string();
    }
    if path.starts_with("src/") {
        return "root".to_string();
    }
    path.split('/').next().unwrap_or("root").to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PubContainerKind {
    Struct,
    Enum,
    Trait,
}

#[derive(Debug, Clone)]
struct ScopeFrame {
    mod_name: Option<String>,
    is_test_scope: bool,
}

#[derive(Debug, Default)]
struct PendingAttrs {
    test_attr: bool,
    test_modifiers: Vec<String>,
    cfg_test: bool,
    macro_export: bool,
    explicit_path: Option<String>,
}

impl PendingAttrs {
    fn clear(&mut self) {
        self.test_attr = false;
        self.test_modifiers.clear();
        self.cfg_test = false;
        self.macro_export = false;
        self.explicit_path = None;
    }
}

fn parse_path_attr(attr_text: &str) -> Option<String> {
    let rest = attr_text.strip_prefix("path")?.trim();
    let rest = rest.strip_prefix('=')?.trim();
    let inner = rest.strip_prefix('"')?.strip_suffix('"')?;
    Some(inner.to_string())
}

fn record_attribute(
    text: &str,
    out: &mut RustSideMetrics,
    pending: &mut PendingAttrs,
    depth: usize,
) {
    if depth > 4 {
        return;
    }
    let trimmed = text.trim();
    if trimmed.starts_with("allow(") || trimmed.starts_with("allow (") {
        *out.allows.entry(trimmed.to_string()).or_insert(0) += 1;
    } else if trimmed.starts_with("expect(") || trimmed.starts_with("expect (") {
        *out.expects.entry(trimmed.to_string()).or_insert(0) += 1;
    } else if trimmed.starts_with("forbid(")
        || trimmed.starts_with("forbid (")
        || trimmed.starts_with("deny(")
        || trimmed.starts_with("deny (")
        || trimmed.starts_with("warn(")
        || trimmed.starts_with("warn (")
    {
        *out.lint_guards.entry(trimmed.to_string()).or_insert(0) += 1;
    } else if trimmed.starts_with("serde(") || trimmed.starts_with("serde (") {
        *out.serde_attrs.entry(trimmed.to_string()).or_insert(0) += 1;
    } else if trimmed.starts_with("cfg_attr(") || trimmed.starts_with("cfg_attr (") {
        *out.cfg_attrs.entry(trimmed.to_string()).or_insert(0) += 1;
        if let Some(body) = trimmed
            .strip_prefix("cfg_attr")
            .map(str::trim)
            .and_then(|s| s.strip_prefix('('))
            .and_then(|s| s.strip_suffix(')'))
        {
            let args = split_top_level_args(body);
            // args[0] is the predicate; args[1..] are the conditionally-applied attributes.
            for inner_attr in args.into_iter().skip(1) {
                record_attribute(inner_attr, out, pending, depth + 1);
            }
        }
    } else if trimmed.starts_with("cfg(") || trimmed.starts_with("cfg (") {
        *out.cfg_attrs.entry(trimmed.to_string()).or_insert(0) += 1;
        if is_cfg_test_attr(trimmed) {
            pending.cfg_test = true;
        }
    } else if trimmed.starts_with("unsafe(") || trimmed.starts_with("unsafe (") {
        out.unsafe_count += 1;
        *out.unsafe_bodies
            .entry(format!("attr:{trimmed}"))
            .or_insert(0) += 1;
    } else if trimmed == "macro_export" {
        pending.macro_export = true;
    } else if let Some(p) = parse_path_attr(trimmed) {
        pending.explicit_path = Some(p);
    }

    if is_test_attr(trimmed) {
        pending.test_attr = true;
    }
    if is_test_modifier_attr(trimmed) {
        pending.test_modifiers.push(trimmed.to_string());
    }
}

#[derive(Debug, Default)]
struct ImportedSleeps {
    fn_names: BTreeSet<String>,
    /// Local alias -> canonical sleep namespace (`"thread"`, `"time"`, `"task"`, `"libc"`, `"Timer"`).
    ns_aliases: BTreeMap<String, String>,
}

/// Scans `use ...;` statements to detect imported bare sleep identifiers, aliases
/// (e.g. `use std::thread::sleep as nap;`, `use tokio::time::{Duration, sleep as snooze};`),
/// and module aliases (`use std::thread as th;`).
fn collect_imported_sleep_fns(tokens: &[Token]) -> ImportedSleeps {
    const SLEEP_FNS: &[&str] = &[
        "sleep",
        "sleep_ms",
        "sleep_until",
        "usleep",
        "nanosleep",
        "park_timeout",
    ];
    const SLEEP_NS: &[&str] = &["thread", "time", "task", "libc", "Timer"];

    let mut imported = ImportedSleeps::default();
    let mut i = 0;
    while i < tokens.len() {
        if matches!(&tokens[i].kind, TokKind::Ident(w) if w == "use") {
            let mut stmt = Vec::new();
            let mut j = i + 1;
            while j < tokens.len() {
                if matches!(tokens[j].kind, TokKind::Punct(';')) {
                    break;
                }
                stmt.push(&tokens[j].kind);
                j += 1;
            }
            let has_sleep_ns = stmt.iter().any(|k| {
                matches!(
                    k,
                    TokKind::Ident(s) if SLEEP_NS.contains(&s.as_str())
                )
            });
            if has_sleep_ns {
                for idx in 0..stmt.len() {
                    let TokKind::Ident(name) = stmt[idx] else {
                        continue;
                    };
                    if SLEEP_FNS.contains(&name.as_str()) {
                        if let Some(TokKind::Ident(kw)) = stmt.get(idx + 1)
                            && kw == "as"
                            && let Some(TokKind::Ident(alias)) = stmt.get(idx + 2)
                        {
                            imported.fn_names.insert(alias.clone());
                        } else {
                            imported.fn_names.insert(name.clone());
                        }
                    } else if SLEEP_NS.contains(&name.as_str())
                        && let Some(TokKind::Ident(kw)) = stmt.get(idx + 1)
                        && kw == "as"
                        && let Some(TokKind::Ident(alias)) = stmt.get(idx + 2)
                    {
                        imported.ns_aliases.insert(alias.clone(), name.clone());
                    }
                }
            }
            i = j + 1;
        } else {
            i += 1;
        }
    }
    imported
}

/// Collects private child `mod <name>;` names declared at file scope so pure facade
/// `pub use <child>::...;` re-exports are distinguished from brand-new external re-exports.
fn collect_private_child_mods(tokens: &[Token]) -> BTreeSet<String> {
    let mut mods = BTreeSet::new();
    let mut depth = 0usize;
    let mut i = 0;
    while i < tokens.len() {
        match &tokens[i].kind {
            TokKind::Punct('{') => depth += 1,
            TokKind::Punct('}') => depth = depth.saturating_sub(1),
            TokKind::Ident(w) if w == "mod" && depth == 0 => {
                let prev_is_pub =
                    i > 0 && matches!(&tokens[i - 1].kind, TokKind::Ident(p) if p == "pub");
                if !prev_is_pub
                    && let Some(TokKind::Ident(name)) = tokens.get(i + 1).map(|t| &t.kind)
                    && matches!(
                        tokens.get(i + 2).map(|t| &t.kind),
                        Some(TokKind::Punct(';'))
                    )
                {
                    mods.insert(name.clone());
                }
            }
            _ => {}
        }
        i += 1;
    }
    mods
}

fn virtual_parent_for_scopes(path: &str, scopes: &[ScopeFrame]) -> String {
    let inline_mods: Vec<&str> = scopes
        .iter()
        .filter_map(|s| s.mod_name.as_deref())
        .collect();
    if inline_mods.is_empty() {
        return path.to_string();
    }
    let p = std::path::Path::new(path);
    let parent_dir = p.parent().unwrap_or_else(|| std::path::Path::new(""));
    let file_name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let mut base = if matches!(file_name, "lib.rs" | "main.rs" | "mod.rs") {
        parent_dir.to_path_buf()
    } else {
        parent_dir.join(stem)
    };
    for m in inline_mods {
        base = base.join(m);
    }
    base.join("mod.rs").to_string_lossy().replace('\\', "/")
}

fn scan_rust_file(path: &str, src: &str, is_external_test_mod: bool, out: &mut RustSideMetrics) {
    let (tokens, safety_comments) = tokenize_rust(src);
    out.safety_comments += safety_comments;

    let file_mod = file_module_prefix(path);
    let crate_tag = crate_prefix(path);
    let imported_sleeps = collect_imported_sleep_fns(&tokens);
    let private_child_mods = collect_private_child_mods(&tokens);

    let file_is_test = is_external_test_mod
        || is_test_only_path(path)
        || tokens.iter().any(
            |t| matches!(&t.kind, TokKind::Attr { inner: true, text } if is_cfg_test_attr(text)),
        );

    let mut scopes: Vec<ScopeFrame> = Vec::new();
    let mut pending = PendingAttrs::default();
    let mut pending_mod_name: Option<String> = None;
    let mut pending_fn_test_body = false;
    let mut pending_pub_container: Option<(PubContainerKind, String)> = None;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut angle_depth = 0usize;

    let mut i = 0;
    let n = tokens.len();

    while i < n {
        let in_test_scope = file_is_test || scopes.iter().any(|s| s.is_test_scope);

        match &tokens[i].kind {
            TokKind::Attr { inner: _, text } => {
                record_attribute(text, out, &mut pending, 0);
                i += 1;
            }
            TokKind::Punct('(') => {
                if paren_depth == 0
                    && bracket_depth == 0
                    && angle_depth == 0
                    && let Some((PubContainerKind::Struct, name)) = pending_pub_container.take()
                {
                    scan_pub_tuple_struct_fields(&tokens, i, &crate_tag, &name, out);
                }
                paren_depth += 1;
                i += 1;
            }
            TokKind::Punct(')') => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            TokKind::Punct('[') => {
                bracket_depth += 1;
                i += 1;
            }
            TokKind::Punct(']') => {
                bracket_depth = bracket_depth.saturating_sub(1);
                i += 1;
            }
            TokKind::Punct('<') => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth += 1;
                }
                i += 1;
            }
            TokKind::Punct('>') => {
                let prev_is_arrow =
                    i > 0 && matches!(&tokens[i - 1].kind, TokKind::Op(s) if s == "-" || s == "=");
                if paren_depth == 0 && bracket_depth == 0 && !prev_is_arrow {
                    angle_depth = angle_depth.saturating_sub(1);
                }
                i += 1;
            }
            TokKind::Punct('{') => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                    if let Some((kind, name)) = pending_pub_container.take() {
                        match kind {
                            PubContainerKind::Struct => {
                                scan_pub_struct_fields(&tokens, i, &crate_tag, &name, out);
                            }
                            PubContainerKind::Enum => {
                                scan_pub_enum_variants(&tokens, i, &crate_tag, &name, out);
                            }
                            PubContainerKind::Trait => {
                                scan_pub_trait_items(&tokens, i, &crate_tag, &name, out);
                            }
                        }
                    }
                    let is_test_scope = pending.cfg_test || pending_fn_test_body;
                    scopes.push(ScopeFrame {
                        mod_name: pending_mod_name.take(),
                        is_test_scope,
                    });
                    pending.clear();
                    pending_fn_test_body = false;
                }
                i += 1;
            }
            TokKind::Punct('}') => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                    scopes.pop();
                    pending.clear();
                    pending_mod_name = None;
                    pending_fn_test_body = false;
                    pending_pub_container = None;
                }
                i += 1;
            }
            TokKind::Punct(';') => {
                if paren_depth == 0 && bracket_depth == 0 {
                    angle_depth = 0;
                    pending.clear();
                    pending_mod_name = None;
                    pending_fn_test_body = false;
                    pending_pub_container = None;
                }
                i += 1;
            }
            TokKind::Ident(word) => {
                if word == "unsafe" {
                    out.unsafe_count += 1;
                    let body_key = format!("code:{:016x}", hash_unsafe_construct(&tokens, i));
                    *out.unsafe_bodies.entry(body_key).or_insert(0) += 1;
                }
                if in_test_scope && is_sleep_call(&tokens, i, &imported_sleeps) {
                    out.test_sleeps += 1;
                }
                if word == "macro_rules"
                    && pending.macro_export
                    && let Some(name) = next_ident_after_bang(&tokens, i + 1)
                {
                    let key = format!("{crate_tag}:macro:{name}");
                    *out.pub_items.entry(key).or_insert(0) += 1;
                    pending.macro_export = false;
                }
                if word == "mod"
                    && paren_depth == 0
                    && bracket_depth == 0
                    && let Some(TokKind::Ident(mod_name)) = tokens.get(i + 1).map(|t| &t.kind)
                {
                    if matches!(
                        tokens.get(i + 2).map(|t| &t.kind),
                        Some(TokKind::Punct('{'))
                    ) {
                        pending_mod_name = Some(mod_name.clone());
                    } else if matches!(
                        tokens.get(i + 2).map(|t| &t.kind),
                        Some(TokKind::Punct(';'))
                    ) {
                        let vparent = virtual_parent_for_scopes(path, &scopes);
                        let candidate_paths = resolve_child_module_paths(
                            &vparent,
                            mod_name,
                            pending.explicit_path.as_deref(),
                        );
                        out.external_mod_mounts.push(ExternalModMount {
                            parent_file: path.to_string(),
                            mod_name: mod_name.clone(),
                            is_cfg_test: pending.cfg_test,
                            candidate_paths,
                        });
                    }
                }
                if word == "pub"
                    && paren_depth == 0
                    && bracket_depth == 0
                    && !matches!(
                        tokens.get(i + 1).map(|t| &t.kind),
                        Some(TokKind::Punct('('))
                    )
                {
                    if let Some(desc) =
                        extract_pub_item(&tokens, i + 1, &crate_tag, &private_child_mods)
                    {
                        *out.pub_items.entry(desc).or_insert(0) += 1;
                    }
                    if let Some(container) = detect_pub_container(&tokens, i + 1) {
                        pending_pub_container = Some(container);
                    }
                }
                if word == "fn"
                    && paren_depth == 0
                    && bracket_depth == 0
                    && pending.test_attr
                    && let Some(TokKind::Ident(fn_name)) = tokens.get(i + 1).map(|t| &t.kind)
                {
                    let mut parts = vec![file_mod.clone()];
                    for frame in &scopes {
                        if let Some(m) = &frame.mod_name {
                            parts.push(m.clone());
                        }
                    }
                    parts.push(fn_name.clone());
                    let qualified = parts.join("::");
                    let body_hash = hash_next_brace_body(&tokens, i + 2);
                    let mut attrs = std::mem::take(&mut pending.test_modifiers);
                    attrs.sort();
                    out.tests.push(TestRecord {
                        qualified,
                        bare: fn_name.clone(),
                        body_hash,
                        attrs,
                    });
                    pending.test_attr = false;
                    pending_fn_test_body = true;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
}

fn next_ident_after_bang(tokens: &[Token], mut i: usize) -> Option<&str> {
    if matches!(&tokens.get(i).map(|t| &t.kind), Some(TokKind::Op(s)) if s == "!") {
        i += 1;
    }
    match tokens.get(i).map(|t| &t.kind) {
        Some(TokKind::Ident(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Detects all common blocking/async sleep calls in test code without double-counting
/// qualified prefixes, including root-anchored `::std::thread::sleep`, `sleep_ms`,
/// and `use ... sleep as <alias>` / `use ... thread as <alias>` imports.
fn is_sleep_call(tokens: &[Token], i: usize, imported_sleeps: &ImportedSleeps) -> bool {
    let ident = |idx: usize| match tokens.get(idx).map(|t| &t.kind) {
        Some(TokKind::Ident(s)) => Some(s.as_str()),
        _ => None,
    };
    let is_dc = |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::DoubleColon));
    let is_lparen =
        |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::Punct('(')));
    let prev_is_dc = i > 0 && is_dc(i - 1);
    let prev_is_path_parent =
        i >= 2 && is_dc(i - 1) && matches!(tokens[i - 2].kind, TokKind::Ident(_));
    let prev_is_dot = i > 0 && matches!(&tokens[i - 1].kind, TokKind::Op(s) if s == ".");

    if prev_is_dot {
        return false;
    }

    // Root-crate forms (allow optional leading `::`, e.g. `::std::thread::sleep`,
    // but never when preceded by another path segment like `foo::std::...`):
    if !prev_is_path_parent {
        if ident(i) == Some("std")
            && is_dc(i + 1)
            && ident(i + 2) == Some("thread")
            && is_dc(i + 3)
            && matches!(ident(i + 4), Some("sleep" | "sleep_ms" | "park_timeout"))
            && is_lparen(i + 5)
        {
            return true;
        }
        if ident(i) == Some("tokio")
            && is_dc(i + 1)
            && ident(i + 2) == Some("time")
            && is_dc(i + 3)
            && matches!(ident(i + 4), Some("sleep" | "sleep_until"))
            && is_lparen(i + 5)
        {
            return true;
        }
        if ident(i) == Some("async_std")
            && is_dc(i + 1)
            && ident(i + 2) == Some("task")
            && is_dc(i + 3)
            && ident(i + 4) == Some("sleep")
            && is_lparen(i + 5)
        {
            return true;
        }
        if matches!(ident(i), Some("async_io" | "smol"))
            && is_dc(i + 1)
            && ident(i + 2) == Some("Timer")
            && is_dc(i + 3)
            && ident(i + 4) == Some("after")
            && is_lparen(i + 5)
        {
            return true;
        }
        if ident(i) == Some("libc")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "usleep" | "nanosleep"))
            && is_lparen(i + 3)
        {
            return true;
        }
    }

    // Relative 2-segment forms & bare imported calls (never after `::` so
    // `std::thread::sleep` is not double-counted as `thread::sleep`):
    if !prev_is_dc {
        let ns_head = ident(i).map(|w| {
            imported_sleeps
                .ns_aliases
                .get(w)
                .map(String::as_str)
                .unwrap_or(w)
        });
        if ns_head == Some("thread")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "sleep_ms" | "park_timeout"))
            && is_lparen(i + 3)
        {
            return true;
        }
        if ns_head == Some("time")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "sleep_until"))
            && is_lparen(i + 3)
        {
            return true;
        }
        if ns_head == Some("task")
            && is_dc(i + 1)
            && ident(i + 2) == Some("sleep")
            && is_lparen(i + 3)
        {
            return true;
        }
        if ns_head == Some("Timer")
            && is_dc(i + 1)
            && ident(i + 2) == Some("after")
            && is_lparen(i + 3)
        {
            return true;
        }
        if ns_head == Some("libc")
            && ident(i) != Some("libc")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "usleep" | "nanosleep"))
            && is_lparen(i + 3)
        {
            return true;
        }

        // Bare imported or aliased sleep call (e.g. `use std::thread::sleep as nap; nap(d);`),
        // never matching a `fn sleep(...)` declaration.
        let prev_is_fn = i > 0 && matches!(&tokens[i - 1].kind, TokKind::Ident(w) if w == "fn");
        if !prev_is_fn
            && let Some(name) = ident(i)
            && imported_sleeps.fn_names.contains(name)
            && is_lparen(i + 1)
        {
            return true;
        }
    }
    false
}

fn format_tok_compact(kind: &TokKind) -> &str {
    match kind {
        TokKind::Ident(s) | TokKind::Lit(s) | TokKind::Op(s) => s.as_str(),
        TokKind::DoubleColon => "::",
        TokKind::Punct('{') => "{",
        TokKind::Punct('}') => "}",
        TokKind::Punct('(') => "(",
        TokKind::Punct(')') => ")",
        TokKind::Punct('[') => "[",
        TokKind::Punct(']') => "]",
        TokKind::Punct(';') => ";",
        TokKind::Punct(',') => ",",
        TokKind::Punct('<') => "<",
        TokKind::Punct('>') => ">",
        TokKind::Punct(_) => "",
        TokKind::Attr { .. } => "",
    }
}

/// Extracts a normalized public-API signature for `pub <item>` declarations.
/// Skips pure intra-module facade re-exports (`pub use <private_child_mod>::...;`)
/// so splitting a file into private submodules with facade re-exports keeps API delta 0.
fn extract_pub_item(
    tokens: &[Token],
    start: usize,
    crate_tag: &str,
    private_child_mods: &BTreeSet<String>,
) -> Option<String> {
    let mut i = start;
    let mut qualifiers: Vec<&str> = Vec::new();
    while let Some(TokKind::Ident(w)) = tokens.get(i).map(|t| &t.kind) {
        match w.as_str() {
            "async" | "unsafe" | "default" => {
                qualifiers.push(w.as_str());
                i += 1;
            }
            "const" => {
                if matches!(
                    tokens.get(i + 1).map(|t| &t.kind),
                    Some(TokKind::Ident(next)) if matches!(next.as_str(), "fn" | "unsafe" | "extern")
                ) {
                    qualifiers.push("const");
                    i += 1;
                } else {
                    break;
                }
            }
            "extern" => {
                qualifiers.push("extern");
                i += 1;
                if let Some(TokKind::Lit(abi)) = tokens.get(i).map(|t| &t.kind) {
                    qualifiers.push(abi.as_str());
                    i += 1;
                }
            }
            _ => break,
        }
    }
    let kind = match tokens.get(i).map(|t| &t.kind) {
        Some(TokKind::Ident(w)) => w.as_str(),
        _ => return None,
    };
    match kind {
        "fn" | "struct" | "enum" | "trait" | "type" | "const" | "static" | "mod" => {
            // Capture normalized header/signature up to `{` or `;` at paren/bracket depth 0.
            let mut sig_parts: Vec<&str> = Vec::new();
            for q in qualifiers {
                sig_parts.push(q);
            }
            let mut j = i;
            let mut paren = 0usize;
            let mut bracket = 0usize;
            while j < tokens.len() && sig_parts.len() < 80 {
                match &tokens[j].kind {
                    TokKind::Punct('{') | TokKind::Punct(';') if paren == 0 && bracket == 0 => {
                        break;
                    }
                    TokKind::Punct('(') => {
                        paren += 1;
                        sig_parts.push("(");
                    }
                    TokKind::Punct(')') => {
                        paren = paren.saturating_sub(1);
                        sig_parts.push(")");
                    }
                    TokKind::Punct('[') => {
                        bracket += 1;
                        sig_parts.push("[");
                    }
                    TokKind::Punct(']') => {
                        bracket = bracket.saturating_sub(1);
                        sig_parts.push("]");
                    }
                    TokKind::Attr { .. } => {}
                    other => {
                        let s = format_tok_compact(other);
                        if !s.is_empty() {
                            sig_parts.push(s);
                        }
                    }
                }
                j += 1;
            }
            if sig_parts.len() < 2 {
                return None;
            }
            Some(format!("{crate_tag}:{kind}:{}", sig_parts.join(" ")))
        }
        "use" => {
            if let Some(TokKind::Ident(first)) = tokens.get(i + 1).map(|t| &t.kind)
                && private_child_mods.contains(first)
            {
                return None;
            }
            let mut parts = Vec::new();
            let mut j = i + 1;
            while j < tokens.len() {
                match &tokens[j].kind {
                    TokKind::Punct(';') => break,
                    TokKind::Attr { .. } => {}
                    other => {
                        let s = format_tok_compact(other);
                        if !s.is_empty() {
                            parts.push(s);
                        }
                    }
                }
                j += 1;
            }
            (!parts.is_empty()).then(|| format!("{crate_tag}:use:{}", parts.join("")))
        }
        _ => None,
    }
}

fn detect_pub_container(tokens: &[Token], start: usize) -> Option<(PubContainerKind, String)> {
    let mut i = start;
    while let Some(TokKind::Ident(w)) = tokens.get(i).map(|t| &t.kind) {
        if w == "unsafe" {
            i += 1;
        } else {
            break;
        }
    }
    let kind = match tokens.get(i).map(|t| &t.kind) {
        Some(TokKind::Ident(w)) if w == "struct" => PubContainerKind::Struct,
        Some(TokKind::Ident(w)) if w == "enum" => PubContainerKind::Enum,
        Some(TokKind::Ident(w)) if w == "trait" => PubContainerKind::Trait,
        _ => return None,
    };
    let Some(TokKind::Ident(name)) = tokens.get(i + 1).map(|t| &t.kind) else {
        return None;
    };
    Some((kind, name.clone()))
}

fn scan_pub_struct_fields(
    tokens: &[Token],
    open_brace: usize,
    crate_tag: &str,
    struct_name: &str,
    out: &mut RustSideMetrics,
) {
    let mut i = open_brace + 1;
    let mut brace = 1usize;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut angle = 0usize;
    while i < tokens.len() && brace > 0 {
        match &tokens[i].kind {
            TokKind::Punct('{') => brace += 1,
            TokKind::Punct('}') => brace -= 1,
            TokKind::Punct('(') => paren += 1,
            TokKind::Punct(')') => paren = paren.saturating_sub(1),
            TokKind::Punct('[') => bracket += 1,
            TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
            TokKind::Punct('<') if paren == 0 && bracket == 0 => angle += 1,
            TokKind::Punct('>') if paren == 0 && bracket == 0 => {
                angle = angle.saturating_sub(1);
            }
            TokKind::Ident(w)
                if w == "pub"
                    && brace == 1
                    && paren == 0
                    && bracket == 0
                    && angle == 0
                    && !matches!(
                        tokens.get(i + 1).map(|t| &t.kind),
                        Some(TokKind::Punct('('))
                    ) =>
            {
                if let Some(TokKind::Ident(field_name)) = tokens.get(i + 1).map(|t| &t.kind)
                    && matches!(&tokens.get(i + 2).map(|t| &t.kind), Some(TokKind::Op(op)) if op == ":")
                {
                    let mut ty_parts = Vec::new();
                    let mut j = i + 3;
                    let mut fp = 0usize;
                    let mut fb = 0usize;
                    let mut fa = 0usize;
                    let mut fbr = 0usize;
                    while j < tokens.len() && ty_parts.len() < 60 {
                        match &tokens[j].kind {
                            TokKind::Punct(',') | TokKind::Punct('}')
                                if fp == 0 && fb == 0 && fa == 0 && fbr == 0 =>
                            {
                                break;
                            }
                            TokKind::Punct('(') => {
                                fp += 1;
                                ty_parts.push("(");
                            }
                            TokKind::Punct(')') => {
                                fp = fp.saturating_sub(1);
                                ty_parts.push(")");
                            }
                            TokKind::Punct('[') => {
                                fb += 1;
                                ty_parts.push("[");
                            }
                            TokKind::Punct(']') => {
                                fb = fb.saturating_sub(1);
                                ty_parts.push("]");
                            }
                            TokKind::Punct('{') => {
                                fbr += 1;
                                ty_parts.push("{");
                            }
                            TokKind::Punct('}') => {
                                fbr = fbr.saturating_sub(1);
                                ty_parts.push("}");
                            }
                            TokKind::Punct('<') => {
                                fa += 1;
                                ty_parts.push("<");
                            }
                            TokKind::Punct('>') => {
                                fa = fa.saturating_sub(1);
                                ty_parts.push(">");
                            }
                            TokKind::Attr { .. } => {}
                            other => {
                                let s = format_tok_compact(other);
                                if !s.is_empty() {
                                    ty_parts.push(s);
                                }
                            }
                        }
                        j += 1;
                    }
                    let key = format!(
                        "{crate_tag}:field:{struct_name}.{field_name}: {}",
                        ty_parts.join(" ")
                    );
                    *out.pub_items.entry(key).or_insert(0) += 1;
                    i = j;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }
}

fn scan_pub_tuple_struct_fields(
    tokens: &[Token],
    open_paren: usize,
    crate_tag: &str,
    struct_name: &str,
    out: &mut RustSideMetrics,
) {
    let mut i = open_paren + 1;
    let mut paren = 1usize;
    let mut bracket = 0usize;
    let mut angle = 0usize;
    let mut field_idx = 0usize;
    let mut at_field_start = true;
    while i < tokens.len() && paren > 0 {
        match &tokens[i].kind {
            TokKind::Attr { .. } => {
                i += 1;
                continue;
            }
            TokKind::Punct('(') => {
                paren += 1;
                at_field_start = false;
            }
            TokKind::Punct(')') => {
                paren -= 1;
            }
            TokKind::Punct('[') => {
                bracket += 1;
                at_field_start = false;
            }
            TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
            TokKind::Punct('<') if paren == 1 && bracket == 0 => {
                angle += 1;
                at_field_start = false;
            }
            TokKind::Punct('>') if paren == 1 && bracket == 0 => {
                angle = angle.saturating_sub(1);
            }
            TokKind::Punct(',') if paren == 1 && bracket == 0 && angle == 0 => {
                field_idx += 1;
                at_field_start = true;
            }
            TokKind::Ident(w)
                if at_field_start
                    && w == "pub"
                    && paren == 1
                    && bracket == 0
                    && angle == 0
                    && !matches!(
                        tokens.get(i + 1).map(|t| &t.kind),
                        Some(TokKind::Punct('('))
                    ) =>
            {
                let mut ty_parts = Vec::new();
                let mut j = i + 1;
                let mut fp = 0usize;
                let mut fb = 0usize;
                let mut fa = 0usize;
                while j < tokens.len() && ty_parts.len() < 60 {
                    match &tokens[j].kind {
                        TokKind::Punct(',') | TokKind::Punct(')')
                            if fp == 0 && fb == 0 && fa == 0 =>
                        {
                            break;
                        }
                        TokKind::Punct('(') => {
                            fp += 1;
                            ty_parts.push("(");
                        }
                        TokKind::Punct(')') => {
                            fp = fp.saturating_sub(1);
                            ty_parts.push(")");
                        }
                        TokKind::Punct('[') => {
                            fb += 1;
                            ty_parts.push("[");
                        }
                        TokKind::Punct(']') => {
                            fb = fb.saturating_sub(1);
                            ty_parts.push("]");
                        }
                        TokKind::Punct('<') => {
                            fa += 1;
                            ty_parts.push("<");
                        }
                        TokKind::Punct('>') => {
                            fa = fa.saturating_sub(1);
                            ty_parts.push(">");
                        }
                        TokKind::Attr { .. } => {}
                        other => {
                            let s = format_tok_compact(other);
                            if !s.is_empty() {
                                ty_parts.push(s);
                            }
                        }
                    }
                    j += 1;
                }
                let key = format!(
                    "{crate_tag}:field:{struct_name}.{field_idx}: {}",
                    ty_parts.join(" ")
                );
                *out.pub_items.entry(key).or_insert(0) += 1;
                at_field_start = false;
                i = j;
                continue;
            }
            _ => {
                at_field_start = false;
            }
        }
        i += 1;
    }
}

fn scan_pub_enum_variants(
    tokens: &[Token],
    open_brace: usize,
    crate_tag: &str,
    enum_name: &str,
    out: &mut RustSideMetrics,
) {
    let mut i = open_brace + 1;
    let mut brace = 1usize;
    let mut at_variant_start = true;
    while i < tokens.len() && brace > 0 {
        match &tokens[i].kind {
            TokKind::Attr { .. } => {
                i += 1;
                continue;
            }
            TokKind::Punct('}') if brace == 1 => break,
            TokKind::Punct(',') if brace == 1 => {
                at_variant_start = true;
                i += 1;
                continue;
            }
            TokKind::Ident(_) if brace == 1 && at_variant_start => {
                let mut parts = Vec::new();
                let mut j = i;
                let mut vp = 0usize;
                let mut vb = 0usize;
                let mut vbr = 0usize;
                while j < tokens.len() && parts.len() < 80 {
                    match &tokens[j].kind {
                        TokKind::Punct(',') | TokKind::Punct('}')
                            if vp == 0 && vb == 0 && vbr == 0 =>
                        {
                            break;
                        }
                        TokKind::Punct('(') => {
                            vp += 1;
                            parts.push("(");
                        }
                        TokKind::Punct(')') => {
                            vp = vp.saturating_sub(1);
                            parts.push(")");
                        }
                        TokKind::Punct('[') => {
                            vb += 1;
                            parts.push("[");
                        }
                        TokKind::Punct(']') => {
                            vb = vb.saturating_sub(1);
                            parts.push("]");
                        }
                        TokKind::Punct('{') => {
                            vbr += 1;
                            parts.push("{");
                        }
                        TokKind::Punct('}') => {
                            vbr = vbr.saturating_sub(1);
                            parts.push("}");
                        }
                        TokKind::Attr { .. } => {}
                        other => {
                            let s = format_tok_compact(other);
                            if !s.is_empty() {
                                parts.push(s);
                            }
                        }
                    }
                    j += 1;
                }
                if !parts.is_empty() {
                    let key = format!("{crate_tag}:variant:{enum_name}::{}", parts.join(" "));
                    *out.pub_items.entry(key).or_insert(0) += 1;
                }
                at_variant_start = false;
                i = j;
                continue;
            }
            TokKind::Punct('{') => brace += 1,
            TokKind::Punct('}') => brace -= 1,
            _ => {}
        }
        i += 1;
    }
}

fn scan_pub_trait_items(
    tokens: &[Token],
    open_brace: usize,
    crate_tag: &str,
    trait_name: &str,
    out: &mut RustSideMetrics,
) {
    let mut i = open_brace + 1;
    let mut brace = 1usize;
    while i < tokens.len() && brace > 0 {
        match &tokens[i].kind {
            TokKind::Punct('{') => {
                brace += 1;
                i += 1;
            }
            TokKind::Punct('}') => {
                brace -= 1;
                i += 1;
            }
            TokKind::Ident(w)
                if brace == 1
                    && matches!(
                        w.as_str(),
                        "fn" | "const" | "type" | "async" | "unsafe" | "extern"
                    ) =>
            {
                let mut sig_parts = Vec::new();
                let mut j = i;
                let mut paren = 0usize;
                let mut bracket = 0usize;
                let mut saw_item_kw = false;
                while j < tokens.len() && sig_parts.len() < 80 {
                    match &tokens[j].kind {
                        TokKind::Punct('{') | TokKind::Punct(';') if paren == 0 && bracket == 0 => {
                            break;
                        }
                        TokKind::Punct('(') => {
                            paren += 1;
                            sig_parts.push("(");
                        }
                        TokKind::Punct(')') => {
                            paren = paren.saturating_sub(1);
                            sig_parts.push(")");
                        }
                        TokKind::Punct('[') => {
                            bracket += 1;
                            sig_parts.push("[");
                        }
                        TokKind::Punct(']') => {
                            bracket = bracket.saturating_sub(1);
                            sig_parts.push("]");
                        }
                        TokKind::Attr { .. } => {}
                        TokKind::Ident(kw) => {
                            if matches!(kw.as_str(), "fn" | "const" | "type") {
                                saw_item_kw = true;
                            }
                            sig_parts.push(kw.as_str());
                        }
                        other => {
                            let s = format_tok_compact(other);
                            if !s.is_empty() {
                                sig_parts.push(s);
                            }
                        }
                    }
                    j += 1;
                }
                if saw_item_kw && sig_parts.len() >= 2 {
                    let key = format!(
                        "{crate_tag}:trait_item:{trait_name}::{}",
                        sig_parts.join(" ")
                    );
                    *out.pub_items.entry(key).or_insert(0) += 1;
                }
                i = j;
            }
            _ => i += 1,
        }
    }
}

fn mix_fnv_token(hash: &mut u64, kind: &TokKind) {
    let mix = |h: &mut u64, tag: u8, bytes: &[u8]| {
        *h ^= u64::from(tag);
        *h = h.wrapping_mul(0x0100_0000_01b3);
        for &b in bytes {
            *h ^= u64::from(b);
            *h = h.wrapping_mul(0x0100_0000_01b3);
        }
        *h ^= 0xff;
        *h = h.wrapping_mul(0x0100_0000_01b3);
    };
    match kind {
        TokKind::Ident(s) => mix(hash, b'I', s.as_bytes()),
        TokKind::DoubleColon => mix(hash, b'D', b"::"),
        TokKind::Punct(c) => mix(hash, b'P', &[*c as u8]),
        TokKind::Attr { text, .. } => mix(hash, b'A', text.as_bytes()),
        TokKind::Lit(s) => mix(hash, b'L', s.as_bytes()),
        TokKind::Op(s) => mix(hash, b'O', s.as_bytes()),
    }
}

/// FNV-1a 64-bit hash of an `unsafe` construct (`unsafe { ... }`, `unsafe fn ... { ... }`,
/// `unsafe trait ... { ... }`, `unsafe impl ... { ... }`, or `unsafe fn ...;`).
fn hash_unsafe_construct(tokens: &[Token], unsafe_idx: usize) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut i = unsafe_idx;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut brace = 0usize;
    let mut entered_brace = false;
    while i < tokens.len() {
        mix_fnv_token(&mut hash, &tokens[i].kind);
        match tokens[i].kind {
            TokKind::Punct('(') => paren += 1,
            TokKind::Punct(')') => paren = paren.saturating_sub(1),
            TokKind::Punct('[') => bracket += 1,
            TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
            TokKind::Punct('{') if paren == 0 && bracket == 0 => {
                brace += 1;
                entered_brace = true;
            }
            TokKind::Punct('}') if paren == 0 && bracket == 0 && entered_brace => {
                brace = brace.saturating_sub(1);
                if brace == 0 {
                    break;
                }
            }
            TokKind::Punct(';') if !entered_brace && paren == 0 && bracket == 0 => {
                break;
            }
            _ => {}
        }
        i += 1;
    }
    hash
}

/// FNV-1a 64-bit hash of the next `{ ... }` body tokens including real literals and operators,
/// ignoring `;` inside `[T; N]` array types or parenthesized signature expressions.
fn hash_next_brace_body(tokens: &[Token], mut i: usize) -> u64 {
    let mut paren = 0usize;
    let mut bracket = 0usize;
    while i < tokens.len() {
        match tokens[i].kind {
            TokKind::Punct('(') => paren += 1,
            TokKind::Punct(')') => paren = paren.saturating_sub(1),
            TokKind::Punct('[') => bracket += 1,
            TokKind::Punct(']') => bracket = bracket.saturating_sub(1),
            TokKind::Punct('{') if paren == 0 && bracket == 0 => break,
            TokKind::Punct(';') if paren == 0 && bracket == 0 => return 0,
            _ => {}
        }
        i += 1;
    }
    if i >= tokens.len() {
        return 0;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut depth = 0usize;
    while i < tokens.len() {
        match &tokens[i].kind {
            TokKind::Punct('{') => {
                depth += 1;
                mix_fnv_token(&mut hash, &tokens[i].kind);
            }
            TokKind::Punct('}') => {
                mix_fnv_token(&mut hash, &tokens[i].kind);
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            other => mix_fnv_token(&mut hash, other),
        }
        i += 1;
    }
    hash
}
