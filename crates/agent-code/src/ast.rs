//! Fast syntax-level AST outlines via `ast-grep` (with a zero-dependency Rust
//! fallback scanner when `ast-grep` is unavailable).

use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

/// One structural item in a file's syntax tree.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct OutlineItem {
    pub kind: String,
    pub name: String,
    pub signature: String,
    pub start_line: u32,
    pub end_line: u32,
    /// Selection line (the item's own declaration line, skipping leading doc/attrs).
    pub sel_line: u32,
    /// 1-indexed Unicode character column of the item's identifier on `sel_line`.
    pub sel_col: u32,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<OutlineItem>,
}

const RUST_OUTLINE_RULES: &str = r#"id: fn
language: rust
rule:
  any:
    - kind: function_item
    - kind: function_signature_item
---
id: struct
language: rust
rule:
  kind: struct_item
---
id: enum
language: rust
rule:
  kind: enum_item
---
id: trait
language: rust
rule:
  kind: trait_item
---
id: impl
language: rust
rule:
  kind: impl_item
---
id: mod
language: rust
rule:
  kind: mod_item
---
id: type
language: rust
rule:
  any:
    - kind: type_item
    - kind: associated_type
---
id: const
language: rust
rule:
  kind: const_item
---
id: static
language: rust
rule:
  kind: static_item
---
id: macro
language: rust
rule:
  kind: macro_definition
"#;

/// Outlines a Rust source file using `ast-grep` when installed, falling back
/// to a lightweight line scanner otherwise. Returns `(backend_name, items)`.
pub fn outline_file_with_backend(path: &Path) -> Result<(&'static str, Vec<OutlineItem>)> {
    if path.extension().and_then(|e| e.to_str()) == Some("rs")
        && let Some(items) = outline_rust_ast_grep(path)
    {
        return Ok(("ast-grep", items));
    }
    let text = std::fs::read_to_string(path)?;
    Ok(("fallback", outline_rust_fallback(&text)))
}

/// Outlines a Rust source file (convenience wrapper discarding backend name).
pub fn outline_file(path: &Path) -> Result<Vec<OutlineItem>> {
    Ok(outline_file_with_backend(path)?.1)
}

#[derive(Debug)]
struct RawMatch {
    kind: String,
    start_byte: usize,
    end_byte: usize,
    start_line: u32,
    start_col_chars: u32,
    end_line: u32,
    text: String,
}

#[derive(Debug)]
struct NestedNode {
    end_byte: usize,
    item: OutlineItem,
    children: Vec<NestedNode>,
}

impl NestedNode {
    fn into_outline(self) -> OutlineItem {
        let mut item = self.item;
        item.children = self
            .children
            .into_iter()
            .map(NestedNode::into_outline)
            .collect();
        item
    }
}

fn outline_rust_ast_grep(path: &Path) -> Option<Vec<OutlineItem>> {
    let out = Command::new("ast-grep")
        .stdin(Stdio::null())
        .args([
            "scan",
            "--inline-rules",
            RUST_OUTLINE_RULES,
            "--json=compact",
            "--",
        ])
        .arg(path)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let arr: Vec<Value> = serde_json::from_slice(&out.stdout).ok()?;
    let mut raw = Vec::with_capacity(arr.len());
    for m in arr {
        let kind = m.get("ruleId").and_then(Value::as_str)?.to_string();
        let text = m.get("text").and_then(Value::as_str)?.to_string();
        let start_byte = m
            .pointer("/range/byteOffset/start")
            .and_then(Value::as_u64)? as usize;
        let end_byte = m.pointer("/range/byteOffset/end").and_then(Value::as_u64)? as usize;
        let start_line0 = m.pointer("/range/start/line").and_then(Value::as_u64)? as usize;
        // `ast-grep` reports `/range/start/column` as a 0-based Unicode char count.
        let start_col_chars = m
            .pointer("/range/start/column")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let end_line = m.pointer("/range/end/line").and_then(Value::as_u64)? as u32 + 1;
        raw.push(RawMatch {
            kind,
            start_byte,
            end_byte,
            start_line: start_line0 as u32 + 1,
            start_col_chars,
            end_line,
            text,
        });
    }
    raw.sort_by(|a, b| {
        a.start_byte
            .cmp(&b.start_byte)
            .then_with(|| b.end_byte.cmp(&a.end_byte))
    });
    Some(nest_matches(&raw))
}

fn nest_matches(raw: &[RawMatch]) -> Vec<OutlineItem> {
    let mut roots: Vec<NestedNode> = Vec::new();
    for m in raw {
        let sig = extract_signature(&m.text);
        let (name, rel_col_chars, line_offset) = extract_name_and_col(&m.kind, &m.text);
        let sel_line = m.start_line + line_offset;
        // `m.text` starts at `m.start_col_chars` on line 0; subsequent lines start at col 0.
        let sel_col = if line_offset == 0 {
            m.start_col_chars + rel_col_chars
        } else {
            rel_col_chars
        };
        let node = NestedNode {
            end_byte: m.end_byte,
            item: OutlineItem {
                kind: m.kind.clone(),
                name,
                signature: sig,
                start_line: m.start_line,
                end_line: m.end_line,
                sel_line,
                sel_col,
                children: Vec::new(),
            },
            children: Vec::new(),
        };
        insert_node(&mut roots, m.start_byte, node);
    }
    roots.into_iter().map(NestedNode::into_outline).collect()
}

fn insert_node(list: &mut Vec<NestedNode>, start_byte: usize, node: NestedNode) {
    if let Some(last) = list.last_mut()
        && start_byte < last.end_byte
        && node.end_byte <= last.end_byte
    {
        insert_node(&mut last.children, start_byte, node);
        return;
    }
    list.push(node);
}

/// Extracts a compact single-line signature from a Rust item's source text
/// (everything up to its opening `{` or top-level `;`, respecting `[T; N]`
/// brackets and `(...)` parens, whitespace collapsed).
pub fn extract_signature(text: &str) -> String {
    let mut head = String::new();
    let mut bracket_depth = 0i32;
    let mut paren_depth = 0i32;
    let mut done = false;

    for line in text.lines() {
        let t = line.trim();
        if head.is_empty() && (t.starts_with("///") || t.starts_with("//!") || t.starts_with("#["))
        {
            continue;
        }
        if !head.is_empty() {
            head.push(' ');
        }
        for ch in t.chars() {
            match ch {
                '[' => {
                    bracket_depth += 1;
                    head.push(ch);
                }
                ']' => {
                    bracket_depth = (bracket_depth - 1).max(0);
                    head.push(ch);
                }
                '(' => {
                    paren_depth += 1;
                    head.push(ch);
                }
                ')' => {
                    paren_depth = (paren_depth - 1).max(0);
                    head.push(ch);
                }
                '{' if bracket_depth == 0 && paren_depth == 0 => {
                    done = true;
                    break;
                }
                ';' if bracket_depth == 0 && paren_depth == 0 => {
                    head.push(';');
                    done = true;
                    break;
                }
                _ => head.push(ch),
            }
        }
        if done || head.len() > 160 {
            break;
        }
    }
    let collapsed = head.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() > 140 {
        let mut s: String = collapsed.chars().take(137).collect();
        s.push_str("...");
        s
    } else {
        collapsed
    }
}

/// Returns `(name, 1-indexed char column on the declaration line, 0-indexed line offset)`.
fn extract_name_and_col(kind: &str, text: &str) -> (String, u32, u32) {
    let (line_offset, first) = text
        .lines()
        .enumerate()
        .find(|(_, l)| {
            let t = l.trim();
            !t.is_empty() && !t.starts_with("//") && !t.starts_with("#[")
        })
        .unwrap_or((0, ""));

    if kind == "impl" {
        let sig = extract_signature(text);
        let name = sig
            .strip_prefix("unsafe ")
            .unwrap_or(&sig)
            .strip_prefix("impl")
            .unwrap_or(&sig)
            .trim()
            .to_string();
        let col = first
            .find("impl")
            .map(|b| first[..b].chars().count() as u32 + 1)
            .unwrap_or(1);
        return (format!("impl {name}"), col, line_offset as u32);
    }

    let kw = match kind {
        "fn" => "fn ",
        "struct" => "struct ",
        "enum" => "enum ",
        "trait" => "trait ",
        "mod" => "mod ",
        "type" => "type ",
        "const" => "const ",
        "static" => "static ",
        "macro" => "macro_rules! ",
        _ => "",
    };
    if !kw.is_empty()
        && let Some(idx) = first.find(kw)
    {
        let mut byte_pos = idx + kw.len();
        let mut after = &first[byte_pos..];
        let ws = after.len() - after.trim_start().len();
        byte_pos += ws;
        after = &first[byte_pos..];
        // Handle `pub static mut FOO: ...`
        if kind == "static"
            && let Some(rest) = after.strip_prefix("mut ")
        {
            byte_pos += 4;
            let ws2 = rest.len() - rest.trim_start().len();
            byte_pos += ws2;
            after = &first[byte_pos..];
        }
        let name: String = after
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() {
            let col_chars = first[..byte_pos].chars().count() as u32 + 1;
            return (name, col_chars, line_offset as u32);
        }
    }
    (extract_signature(text), 1, line_offset as u32)
}

/// Zero-dependency fallback scanner for Rust items (used if `ast-grep` is
/// unavailable on a host). Preserves nesting so `Type::method` lookup works.
pub fn outline_rust_fallback(text: &str) -> Vec<OutlineItem> {
    let lines: Vec<&str> = text.lines().collect();
    let mut line_starts: Vec<usize> = Vec::with_capacity(lines.len() + 1);
    let mut off = 0usize;
    for l in &lines {
        line_starts.push(off);
        off += l.len() + 1;
    }
    line_starts.push(off);

    let mut raw = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        let kind = if contains_item_kw(trimmed, "fn ") {
            Some("fn")
        } else if contains_item_kw(trimmed, "struct ") {
            Some("struct")
        } else if contains_item_kw(trimmed, "enum ") {
            Some("enum")
        } else if contains_item_kw(trimmed, "trait ") {
            Some("trait")
        } else if trimmed.starts_with("impl ")
            || trimmed.starts_with("impl<")
            || trimmed.starts_with("unsafe impl")
        {
            Some("impl")
        } else if contains_item_kw(trimmed, "mod ") {
            Some("mod")
        } else if contains_item_kw(trimmed, "type ") {
            Some("type")
        } else if contains_item_kw(trimmed, "const ") {
            Some("const")
        } else if contains_item_kw(trimmed, "static ") {
            Some("static")
        } else if trimmed.starts_with("macro_rules!") {
            Some("macro")
        } else {
            None
        };
        let Some(kind) = kind else {
            continue;
        };
        let end_idx = find_block_end(&lines, idx);
        let slice_text = lines[idx..=end_idx].join("\n");
        let start_byte = line_starts[idx];
        let end_byte = line_starts[end_idx + 1];
        raw.push(RawMatch {
            kind: kind.to_string(),
            start_byte,
            end_byte,
            start_line: idx as u32 + 1,
            start_col_chars: 0,
            end_line: end_idx as u32 + 1,
            text: slice_text,
        });
    }
    nest_matches(&raw)
}

fn contains_item_kw(trimmed: &str, kw: &str) -> bool {
    if trimmed.starts_with("//") || trimmed.starts_with('*') || trimmed.starts_with('#') {
        return false;
    }
    let mut rest = trimmed;
    loop {
        if rest.starts_with(kw) {
            return true;
        }
        if let Some(r) = rest.strip_prefix("pub(") {
            if let Some((_, after)) = r.split_once(')') {
                rest = after.trim_start();
                continue;
            }
            return false;
        }
        let mut advanced = false;
        for prefix in ["pub ", "async ", "unsafe ", "const ", "extern "] {
            if let Some(r) = rest.strip_prefix(prefix) {
                rest = r.trim_start();
                advanced = true;
                break;
            }
        }
        if !advanced {
            return false;
        }
    }
}

fn find_block_end(lines: &[&str], start: usize) -> usize {
    let mut depth = 0i32;
    let mut bracket_depth = 0i32;
    let mut seen_brace = false;
    let mut in_str = false;
    let mut esc = false;
    for (i, line) in lines.iter().enumerate().skip(start) {
        let mut chars = line.chars().peekable();
        while let Some(ch) = chars.next() {
            if in_str {
                if esc {
                    esc = false;
                } else if ch == '\\' {
                    esc = true;
                } else if ch == '"' {
                    in_str = false;
                }
                continue;
            }
            if ch == '/' && chars.peek() == Some(&'/') {
                break;
            }
            match ch {
                '"' => in_str = true,
                '[' => bracket_depth += 1,
                ']' => bracket_depth = (bracket_depth - 1).max(0),
                '{' => {
                    depth += 1;
                    seen_brace = true;
                }
                '}' => {
                    depth -= 1;
                    if seen_brace && depth <= 0 {
                        return i;
                    }
                }
                ';' if !seen_brace && bracket_depth == 0 => {
                    return i;
                }
                _ => {}
            }
        }
    }
    start
}

/// Checks whether an impl/container header matches `container` as a whole word
/// (so `Foo` matches `impl Foo` or `impl Trait for Foo`, but NOT `impl FooBar`).
pub fn container_matches_word(header: &str, container: &str) -> bool {
    if header == container {
        return true;
    }
    header
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .any(|tok| tok == container)
}

/// Finds a matching [`OutlineItem`] by name (`key`, `Fingerprint::key`, or
/// `impl Fingerprint` child `key`) inside a hierarchical outline.
pub fn find_symbol_in_outline<'a>(
    items: &'a [OutlineItem],
    query: &str,
) -> Option<&'a OutlineItem> {
    if let Some((container, member)) = query.rsplit_once("::") {
        let parent = container.rsplit("::").next().unwrap_or(container);
        return find_member_in_outline(items, parent, member, true)
            .or_else(|| find_member_in_outline(items, parent, member, false));
    }
    find_exact_or_ci(items, query, true).or_else(|| find_exact_or_ci(items, query, false))
}

fn find_member_in_outline<'a>(
    items: &'a [OutlineItem],
    container: &str,
    member: &str,
    case_sensitive: bool,
) -> Option<&'a OutlineItem> {
    for item in items {
        let matches_container = container_matches_word(&item.name, container)
            || container_matches_word(&item.signature, container);
        if matches_container
            && let Some(child) = find_exact_or_ci(&item.children, member, case_sensitive)
        {
            return Some(child);
        }
        if let Some(found) =
            find_member_in_outline(&item.children, container, member, case_sensitive)
        {
            return Some(found);
        }
    }
    None
}

fn find_exact_or_ci<'a>(
    items: &'a [OutlineItem],
    query: &str,
    case_sensitive: bool,
) -> Option<&'a OutlineItem> {
    for item in items {
        let matched = if case_sensitive {
            item.name == query
        } else {
            item.name.eq_ignore_ascii_case(query)
        };
        if matched {
            return Some(item);
        }
        if let Some(found) = find_exact_or_ci(&item.children, query, case_sensitive) {
            return Some(found);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_nests_impl_methods_and_handles_arrays_and_static_mut() {
        let src = r#"pub struct Config {
    pub buf: [u8; 32],
}

pub static mut COUNTER: usize = 0;

impl Config {
    pub fn build(&self, buf: [u8; 16]) -> u32 {
        let _ = "};";
        self.buf[0] as u32 + buf[0] as u32
    }
}
"#;
        let items = outline_rust_fallback(src);
        let found = find_symbol_in_outline(&items, "Config::build").expect("Config::build");
        assert_eq!(found.name, "build");
        assert!(found.signature.contains("[u8; 16]"), "{}", found.signature);
        assert!(
            items
                .iter()
                .any(|i| i.kind == "static" && i.name == "COUNTER")
        );
    }

    #[test]
    fn ast_grep_captures_trait_signatures_indentation_and_same_line_siblings() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("demo.rs");
        std::fs::write(
            &f,
            "pub trait Processor {\n    fn process(&self, input: i32) -> i32;\n    type Output;\n}\npub struct FooBar;\nimpl FooBar { pub fn new() {} }\npub struct Foo;\nimpl Foo {\n    pub fn new() -> Self { Foo }\n}\nmod m { const A: i32 = 1; const B: i32 = 2; }\nconst C: &str = \"🦀\"; pub fn x() {}\n",
        )
        .unwrap();
        let items = outline_file(&f).unwrap();
        // Bodyless trait method + associated type present
        let proc_fn = find_symbol_in_outline(&items, "Processor::process").expect("trait method");
        assert_eq!(proc_fn.sel_line, 2);
        // `    fn process`: `p` is at 1-indexed char col 8 (4 spaces + "fn " = 7, +1 = 8)
        assert_eq!(proc_fn.sel_col, 8, "sel_col must include indentation");
        assert!(find_symbol_in_outline(&items, "Processor::Output").is_some());

        // `Foo::new` must NOT match `FooBar::new`!
        let foo_new = find_symbol_in_outline(&items, "Foo::new").expect("Foo::new");
        assert_eq!(foo_new.start_line, 9);

        // Same-line siblings `A` and `B` must both be direct children of `mod m`!
        let m_item = items.iter().find(|i| i.name == "m").expect("mod m");
        assert_eq!(m_item.children.len(), 2, "siblings: {:?}", m_item.children);

        // Astral char before item on same line: `const C: &str = "🦀"; pub fn x() {}`
        // `x` is at 1-indexed Unicode char column 29.
        let expected_x_col = "const C: &str = \"🦀\"; pub fn x() {}"
            .chars()
            .position(|c| c == 'x')
            .unwrap() as u32
            + 1;
        let x_item = find_symbol_in_outline(&items, "x").expect("fn x after emoji");
        assert_eq!(x_item.sel_col, expected_x_col, "sel_col after astral char");
    }
}
