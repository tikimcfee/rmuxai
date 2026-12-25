//! Lightweight comment/string/attribute-aware Rust lexical scanner for parity metrics.

use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub(super) struct TestRecord {
    pub(super) qualified: String,
    pub(super) bare: String,
    pub(super) body_hash: u64,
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TokKind {
    Ident(String),
    Punct(char),
    DoubleColon,
    Attr { inner: bool, text: String },
    Other,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokKind,
}

pub(super) fn collect_rust_side(files: &BTreeMap<&str, &str>) -> RustSideMetrics {
    let mut out = RustSideMetrics::default();
    for (&path, &src) in files {
        scan_rust_file(path, src, &mut out);
    }
    out
}

/// Tokenizes Rust source into lightweight tokens while counting `SAFETY:` comments.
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
                kind: TokKind::Other,
            });
            i = next_i;
            continue;
        }
        // Byte/C string literal: b"...", c"..."
        if (b == b'b' || b == b'c') && i + 1 < n && bytes[i + 1] == b'"' {
            i = skip_quoted_string(bytes, i + 1);
            tokens.push(Token {
                kind: TokKind::Other,
            });
            continue;
        }
        // Normal string literal
        if b == b'"' {
            i = skip_quoted_string(bytes, i);
            tokens.push(Token {
                kind: TokKind::Other,
            });
            continue;
        }
        // Byte char literal b'x'
        if b == b'b'
            && i + 1 < n
            && bytes[i + 1] == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i + 1)
        {
            i = next_i;
            tokens.push(Token {
                kind: TokKind::Other,
            });
            continue;
        }
        // Char literal vs lifetime
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(bytes, i) {
                i = next_i;
                tokens.push(Token {
                    kind: TokKind::Other,
                });
                continue;
            }
            i += 1;
            while i < n && is_ident_cont(bytes[i]) {
                i += 1;
            }
            tokens.push(Token {
                kind: TokKind::Other,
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
        if matches!(b, b'{' | b'}' | b'(' | b')' | b';' | b',' | b'<' | b'>') {
            tokens.push(Token {
                kind: TokKind::Punct(b as char),
            });
            i += 1;
            continue;
        }
        let ch_len = src[i..].chars().next().map_or(1, char::len_utf8);
        tokens.push(Token {
            kind: TokKind::Other,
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
    head == "test"
        || head.ends_with("::test")
        || head == "rstest"
        || head.ends_with("::rstest")
        || head == "test_case"
        || head.ends_with("::test_case")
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

fn scan_rust_file(path: &str, src: &str, out: &mut RustSideMetrics) {
    let (tokens, safety_comments) = tokenize_rust(src);
    out.safety_comments += safety_comments;

    let file_mod = file_module_prefix(path);
    let crate_tag = crate_prefix(path);
    let file_is_test = is_test_only_path(path)
        || tokens.iter().any(
            |t| matches!(&t.kind, TokKind::Attr { inner: true, text } if is_cfg_test_attr(text)),
        );

    let mut scopes: Vec<ScopeFrame> = Vec::new();
    let mut pending_test_attr = false;
    let mut pending_cfg_test = false;
    let mut pending_macro_export = false;
    let mut pending_mod_name: Option<String> = None;
    let mut pending_fn_test_body = false;

    let mut i = 0;
    let n = tokens.len();

    while i < n {
        let in_test_scope = file_is_test || scopes.iter().any(|s| s.is_test_scope);

        match &tokens[i].kind {
            TokKind::Attr { inner: _, text } => {
                if text.starts_with("allow(") || text.starts_with("allow (") {
                    *out.allows.entry(text.clone()).or_insert(0) += 1;
                } else if text.starts_with("expect(") || text.starts_with("expect (") {
                    out.expect_count += 1;
                } else if text.starts_with("serde(") || text.starts_with("serde (") {
                    *out.serde_attrs.entry(text.clone()).or_insert(0) += 1;
                } else if text.starts_with("cfg(")
                    || text.starts_with("cfg (")
                    || text.starts_with("cfg_attr(")
                    || text.starts_with("cfg_attr (")
                {
                    *out.cfg_attrs.entry(text.clone()).or_insert(0) += 1;
                    if is_cfg_test_attr(text) {
                        pending_cfg_test = true;
                    }
                } else if text.starts_with("unsafe(") || text.starts_with("unsafe (") {
                    out.unsafe_count += 1;
                } else if text == "macro_export" {
                    pending_macro_export = true;
                }
                if is_test_attr(text) {
                    pending_test_attr = true;
                }
                i += 1;
            }
            TokKind::Punct('{') => {
                let is_test_scope = pending_cfg_test || pending_fn_test_body;
                scopes.push(ScopeFrame {
                    mod_name: pending_mod_name.take(),
                    is_test_scope,
                });
                pending_cfg_test = false;
                pending_fn_test_body = false;
                pending_test_attr = false;
                pending_macro_export = false;
                i += 1;
            }
            TokKind::Punct('}') => {
                scopes.pop();
                pending_cfg_test = false;
                pending_test_attr = false;
                pending_macro_export = false;
                pending_mod_name = None;
                pending_fn_test_body = false;
                i += 1;
            }
            TokKind::Punct(';') => {
                pending_cfg_test = false;
                pending_test_attr = false;
                pending_macro_export = false;
                pending_mod_name = None;
                pending_fn_test_body = false;
                i += 1;
            }
            TokKind::Ident(word) => {
                if word == "unsafe" {
                    out.unsafe_count += 1;
                }
                if in_test_scope && is_sleep_call(&tokens, i) {
                    out.test_sleeps += 1;
                }
                if word == "macro_rules"
                    && pending_macro_export
                    && let Some(name) = next_ident_after_punct(&tokens, i + 1)
                {
                    let key = format!("{crate_tag}:macro:{name}");
                    *out.pub_items.entry(key).or_insert(0) += 1;
                    pending_macro_export = false;
                }
                if word == "mod"
                    && let Some(TokKind::Ident(mod_name)) = tokens.get(i + 1).map(|t| &t.kind)
                    && matches!(
                        tokens.get(i + 2).map(|t| &t.kind),
                        Some(TokKind::Punct('{'))
                    )
                {
                    pending_mod_name = Some(mod_name.clone());
                }
                if word == "pub"
                    && !matches!(
                        tokens.get(i + 1).map(|t| &t.kind),
                        Some(TokKind::Punct('('))
                    )
                    && let Some(desc) = extract_pub_item(&tokens, i + 1, &crate_tag)
                {
                    *out.pub_items.entry(desc).or_insert(0) += 1;
                }
                if word == "fn"
                    && pending_test_attr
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
                    out.tests.push(TestRecord {
                        qualified,
                        bare: fn_name.clone(),
                        body_hash,
                    });
                    pending_test_attr = false;
                    pending_fn_test_body = true;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
}

fn next_ident_after_punct(tokens: &[Token], mut i: usize) -> Option<&str> {
    if matches!(tokens.get(i).map(|t| &t.kind), Some(TokKind::Other)) {
        i += 1;
    }
    match tokens.get(i).map(|t| &t.kind) {
        Some(TokKind::Ident(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Checks for `std::thread::sleep`, `thread::sleep`, or `tokio::time::sleep` at token index `i`.
fn is_sleep_call(tokens: &[Token], i: usize) -> bool {
    let ident = |idx: usize| match tokens.get(idx).map(|t| &t.kind) {
        Some(TokKind::Ident(s)) => Some(s.as_str()),
        _ => None,
    };
    let is_dc = |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::DoubleColon));
    let is_lparen =
        |idx: usize| matches!(tokens.get(idx).map(|t| &t.kind), Some(TokKind::Punct('(')));

    (ident(i) == Some("std")
        && is_dc(i + 1)
        && ident(i + 2) == Some("thread")
        && is_dc(i + 3)
        && ident(i + 4) == Some("sleep")
        && is_lparen(i + 5))
        || (ident(i) == Some("thread")
            && !(i > 0 && is_dc(i - 1))
            && is_dc(i + 1)
            && ident(i + 2) == Some("sleep")
            && is_lparen(i + 3))
        || (ident(i) == Some("tokio")
            && is_dc(i + 1)
            && ident(i + 2) == Some("time")
            && is_dc(i + 3)
            && ident(i + 4) == Some("sleep")
            && is_lparen(i + 5))
}

fn extract_pub_item(tokens: &[Token], mut i: usize, crate_tag: &str) -> Option<String> {
    while let Some(TokKind::Ident(w)) = tokens.get(i).map(|t| &t.kind) {
        match w.as_str() {
            "async" | "unsafe" | "default" => i += 1,
            "const" => {
                if matches!(
                    tokens.get(i + 1).map(|t| &t.kind),
                    Some(TokKind::Ident(next)) if matches!(next.as_str(), "fn" | "unsafe" | "extern")
                ) {
                    i += 1;
                } else {
                    break;
                }
            }
            "extern" => {
                i += 1;
                if matches!(tokens.get(i).map(|t| &t.kind), Some(TokKind::Other)) {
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
        "fn" | "struct" | "enum" | "trait" | "type" | "const" | "mod" => {
            if let Some(TokKind::Ident(name)) = tokens.get(i + 1).map(|t| &t.kind) {
                return Some(format!("{crate_tag}:{kind}:{name}"));
            }
            None
        }
        "static" => {
            let mut j = i + 1;
            if matches!(tokens.get(j).map(|t| &t.kind), Some(TokKind::Ident(m)) if m == "mut") {
                j += 1;
            }
            if let Some(TokKind::Ident(name)) = tokens.get(j).map(|t| &t.kind) {
                return Some(format!("{crate_tag}:static:{name}"));
            }
            None
        }
        "use" => {
            let mut parts = Vec::new();
            let mut j = i + 1;
            while j < tokens.len() {
                match &tokens[j].kind {
                    TokKind::Punct(';') => break,
                    TokKind::Ident(s) => parts.push(s.as_str()),
                    TokKind::DoubleColon => parts.push("::"),
                    TokKind::Punct('{') => parts.push("{"),
                    TokKind::Punct('}') => parts.push("}"),
                    TokKind::Punct(',') => parts.push(","),
                    _ => {}
                }
                j += 1;
            }
            (!parts.is_empty()).then(|| format!("{crate_tag}:use:{}", parts.join("")))
        }
        _ => None,
    }
}

/// FNV-1a 64-bit hash of the next `{ ... }` body tokens for test-move detection.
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
    let mix = |h: &mut u64, bytes: &[u8]| {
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
                mix(&mut hash, b"{");
            }
            TokKind::Punct('}') => {
                mix(&mut hash, b"}");
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            TokKind::Ident(s) => mix(&mut hash, s.as_bytes()),
            TokKind::DoubleColon => mix(&mut hash, b"::"),
            TokKind::Punct(c) => mix(&mut hash, &[*c as u8]),
            TokKind::Attr { text, .. } => mix(&mut hash, text.as_bytes()),
            TokKind::Other => mix(&mut hash, b"."),
        }
        i += 1;
    }
    hash
}
