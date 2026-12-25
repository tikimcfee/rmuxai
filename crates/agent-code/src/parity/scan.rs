//! Lightweight comment/string/attribute-aware Rust lexical scanner for parity metrics.

use std::collections::{BTreeMap, BTreeSet};

use crate::sprawl::discover_test_only_modules;

#[derive(Debug, Clone)]
pub(super) struct TestRecord {
    pub(super) qualified: String,
    pub(super) bare: String,
    pub(super) body_hash: u64,
    pub(super) attrs: Vec<String>,
}

#[derive(Debug, Default)]
pub(super) struct RustSideMetrics {
    pub(super) tests: Vec<TestRecord>,
    pub(super) unsafe_count: usize,
    pub(super) safety_comments: usize,
    pub(super) allows: BTreeMap<String, usize>,
    pub(super) expect_count: usize,
    pub(super) test_sleeps: usize,
    pub(super) pub_items: BTreeMap<String, usize>,
    pub(super) serde_attrs: BTreeMap<String, usize>,
    pub(super) cfg_attrs: BTreeMap<String, usize>,
    pub(super) test_mod_decls: BTreeMap<String, usize>,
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
                let (end, inner_safety) = skip_balanced_bracket(src, bpos);
                safety_comments += inner_safety;
                let content = normalize_ws(&src[bpos + 1..end.saturating_sub(1)]);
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

fn skip_balanced_bracket(src: &str, open_pos: usize) -> (usize, usize) {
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
    (i, safety)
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
}

impl PendingAttrs {
    fn clear(&mut self) {
        self.test_attr = false;
        self.test_modifiers.clear();
        self.cfg_test = false;
        self.macro_export = false;
    }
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
        out.expect_count += 1;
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
    } else if trimmed == "macro_export" {
        pending.macro_export = true;
    }

    if is_test_attr(trimmed) {
        pending.test_attr = true;
    }
    if is_test_modifier_attr(trimmed) {
        pending.test_modifiers.push(trimmed.to_string());
    }
}

/// Scans `use ...;` statements to detect imported bare sleep identifiers
/// (e.g. `use std::thread::sleep;` or `use tokio::time::{Duration, sleep};`).
fn collect_imported_sleep_fns(tokens: &[Token]) -> BTreeSet<String> {
    let mut imported = BTreeSet::new();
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
                    TokKind::Ident(s) if matches!(s.as_str(), "thread" | "time" | "task" | "libc")
                )
            });
            if has_sleep_ns {
                for name in [
                    "sleep",
                    "sleep_until",
                    "usleep",
                    "nanosleep",
                    "park_timeout",
                ] {
                    if stmt
                        .iter()
                        .any(|k| matches!(k, TokKind::Ident(s) if s == name))
                    {
                        imported.insert(name.to_string());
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

    let mut i = 0;
    let n = tokens.len();

    while i < n {
        let in_test_scope = file_is_test || scopes.iter().any(|s| s.is_test_scope);

        match &tokens[i].kind {
            TokKind::Attr { inner: _, text } => {
                record_attribute(text, out, &mut pending, 0);
                i += 1;
            }
            TokKind::Punct('{') => {
                let is_test_scope = pending.cfg_test || pending_fn_test_body;
                scopes.push(ScopeFrame {
                    mod_name: pending_mod_name.take(),
                    is_test_scope,
                });
                pending.clear();
                pending_fn_test_body = false;
                i += 1;
            }
            TokKind::Punct('}') => {
                scopes.pop();
                pending.clear();
                pending_mod_name = None;
                pending_fn_test_body = false;
                i += 1;
            }
            TokKind::Punct(';') => {
                pending.clear();
                pending_mod_name = None;
                pending_fn_test_body = false;
                i += 1;
            }
            TokKind::Ident(word) => {
                if word == "unsafe" {
                    out.unsafe_count += 1;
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
                    ) && pending.cfg_test
                    {
                        let decl_key = format!("{file_mod}::{mod_name}");
                        *out.test_mod_decls.entry(decl_key).or_insert(0) += 1;
                    }
                }
                if word == "pub"
                    && !matches!(
                        tokens.get(i + 1).map(|t| &t.kind),
                        Some(TokKind::Punct('('))
                    )
                    && let Some(desc) =
                        extract_pub_item(&tokens, i + 1, &crate_tag, &private_child_mods)
                {
                    *out.pub_items.entry(desc).or_insert(0) += 1;
                }
                if word == "fn"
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
/// qualified prefixes.
fn is_sleep_call(tokens: &[Token], i: usize, imported_sleeps: &BTreeSet<String>) -> bool {
    let ident = |idx: usize| match tokens.get(idx).map(|t| &t.kind) {
        Some(TokKind::Ident(s)) => Some(s.as_str()),
        _ => None,
    };
    let is_dc = |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::DoubleColon));
    let is_lparen =
        |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::Punct('(')));
    let prev_is_dc = i > 0 && is_dc(i - 1);
    let prev_is_dot = i > 0 && matches!(&tokens[i - 1].kind, TokKind::Op(s) if s == ".");

    // 3-segment forms:
    //   std::thread::sleep( | std::thread::park_timeout(
    //   tokio::time::sleep( | tokio::time::sleep_until(
    //   async_std::task::sleep(
    //   async_io::Timer::after( | smol::Timer::after(
    if !prev_is_dc && !prev_is_dot {
        if ident(i) == Some("std")
            && is_dc(i + 1)
            && ident(i + 2) == Some("thread")
            && is_dc(i + 3)
            && matches!(ident(i + 4), Some("sleep" | "park_timeout"))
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

        // 2-segment forms (only when not preceded by `::`):
        //   thread::sleep( | thread::park_timeout(
        //   time::sleep( | time::sleep_until(
        //   task::sleep(
        //   Timer::after(
        //   libc::sleep( | libc::usleep( | libc::nanosleep(
        if ident(i) == Some("thread")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "park_timeout"))
            && is_lparen(i + 3)
        {
            return true;
        }
        if ident(i) == Some("time")
            && is_dc(i + 1)
            && matches!(ident(i + 2), Some("sleep" | "sleep_until"))
            && is_lparen(i + 3)
        {
            return true;
        }
        if ident(i) == Some("task")
            && is_dc(i + 1)
            && ident(i + 2) == Some("sleep")
            && is_lparen(i + 3)
        {
            return true;
        }
        if ident(i) == Some("Timer")
            && is_dc(i + 1)
            && ident(i + 2) == Some("after")
            && is_lparen(i + 3)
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

        // Bare imported sleep call (e.g. `use std::thread::sleep; sleep(d);`)
        if let Some(name) = ident(i)
            && imported_sleeps.contains(name)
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

/// FNV-1a 64-bit hash of the next `{ ... }` body tokens including real literals and operators.
fn hash_next_brace_body(tokens: &[Token], mut i: usize) -> u64 {
    while i < tokens.len() {
        match tokens[i].kind {
            TokKind::Punct('{') => break,
            TokKind::Punct(';') => return 0,
            _ => i += 1,
        }
    }
    if i >= tokens.len() {
        return 0;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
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

    let mut depth = 0usize;
    while i < tokens.len() {
        match &tokens[i].kind {
            TokKind::Punct('{') => {
                depth += 1;
                mix(&mut hash, b'P', b"{");
            }
            TokKind::Punct('}') => {
                mix(&mut hash, b'P', b"}");
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            TokKind::Ident(s) => mix(&mut hash, b'I', s.as_bytes()),
            TokKind::DoubleColon => mix(&mut hash, b'D', b"::"),
            TokKind::Punct(c) => mix(&mut hash, b'P', &[*c as u8]),
            TokKind::Attr { text, .. } => mix(&mut hash, b'A', text.as_bytes()),
            TokKind::Lit(s) => mix(&mut hash, b'L', s.as_bytes()),
            TokKind::Op(s) => mix(&mut hash, b'O', s.as_bytes()),
        }
        i += 1;
    }
    hash
}
