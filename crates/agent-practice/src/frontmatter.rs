//! Strict flat-YAML frontmatter parser for Markdown practice files
//! (`rules/*.md`, `skills/*/SKILL.md`, `roles/*.md`).
//!
//! Avoids pulling a full YAML parser into the workspace while supporting every
//! construct used by Claude Code and `agy` frontmatter:
//! - `key: bare value` (with optional trailing `# comment`)
//! - `key: "quoted value"` or `'single quoted'`
//! - `key: [item1, item2, ...]` and block lists (`- item`)
//! - block scalars (`|`, `|-`, `>`, `>-`)
//! - blank lines, `#` comments, and duplicate-key rejection

use std::collections::BTreeMap;

use anyhow::{Result, bail};

/// Parsed frontmatter key-value fields alongside the Markdown body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedMarkdown {
    pub fields: BTreeMap<String, Value>,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Scalar(String),
    List(Vec<String>),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Scalar(s) => Some(s.as_str()),
            Value::List(_) => None,
        }
    }

    pub fn as_list(&self) -> Option<&[String]> {
        match self {
            Value::List(v) => Some(v.as_slice()),
            Value::Scalar(_) => None,
        }
    }
}

impl ParsedMarkdown {
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.fields.get(key).and_then(Value::as_str)
    }

    pub fn get_list(&self, key: &str) -> Option<Vec<String>> {
        match self.fields.get(key)? {
            Value::List(v) => Some(v.clone()),
            Value::Scalar(s) => {
                let items: Vec<String> = s
                    .split(',')
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty())
                    .collect();
                Some(items)
            }
        }
    }

    pub fn get_i64(&self, key: &str) -> Result<Option<i64>> {
        let Some(val) = self.fields.get(key) else {
            return Ok(None);
        };
        let Some(s) = val.as_str() else {
            bail!("frontmatter field {key:?} must be an integer");
        };
        let n = s
            .parse::<i64>()
            .map_err(|_| anyhow::anyhow!("frontmatter field {key:?}: invalid integer {s:?}"))?;
        Ok(Some(n))
    }
}

/// Parses optional leading `---` YAML frontmatter from `text`.
///
/// If the document does not start with a `---` fence line, returns empty
/// fields and the original text as `body`. If an opening `---` is present
/// without a closing `---`, returns an error.
pub fn parse(text: &str) -> Result<ParsedMarkdown> {
    let normalized = text.replace("\r\n", "\n");
    let Some(rest) = normalized
        .strip_prefix("---\n")
        .or_else(|| (normalized == "---").then_some(""))
    else {
        return Ok(ParsedMarkdown {
            fields: BTreeMap::new(),
            body: normalized,
        });
    };

    // Locate closing `---` fence first so unterminated frontmatter always fails clearly.
    let mut header_end = None;
    let mut body_start = 0usize;
    let mut offset = 0usize;
    for line in rest.lines() {
        let next_offset = (offset + line.len() + 1).min(rest.len());
        if line.trim() == "---" {
            header_end = Some(offset);
            body_start = next_offset;
            break;
        }
        offset = next_offset;
    }
    let Some(header_end) = header_end else {
        bail!("unterminated frontmatter: missing closing `---`");
    };

    let mut fields = BTreeMap::new();
    let header_lines: Vec<&str> = rest[..header_end].lines().collect();
    let mut i = 0usize;
    let mut current_list_key: Option<String> = None;

    while i < header_lines.len() {
        let line = header_lines[i];
        let line_no = i + 2; // 1-based, after opening `---`
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        if let Some(item) = trimmed.strip_prefix("- ") {
            let Some(ref key) = current_list_key else {
                bail!("frontmatter line {line_no}: list item without a preceding key");
            };
            let item = unquote(strip_inline_comment(item.trim()))?;
            if let Some(Value::List(v)) = fields.get_mut(key) {
                v.push(item);
            }
            i += 1;
            continue;
        }

        current_list_key = None;
        let Some((raw_key, raw_val)) = line.split_once(':') else {
            bail!("frontmatter line {line_no}: expected `key: value`, got {line:?}");
        };
        let key = raw_key.trim();
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            bail!("frontmatter line {line_no}: invalid key {key:?}");
        }
        if fields.contains_key(key) {
            bail!("frontmatter line {line_no}: duplicate key {key:?}");
        }
        let val = strip_inline_comment(raw_val.trim());
        if val.is_empty() {
            fields.insert(key.to_string(), Value::List(Vec::new()));
            current_list_key = Some(key.to_string());
            i += 1;
        } else if matches!(val, "|" | "|-" | ">" | ">-") {
            let folded = val.starts_with('>');
            let strip_trailing = val.ends_with('-');
            let mut block_lines: Vec<&str> = Vec::new();
            let mut indent: Option<usize> = None;
            i += 1;
            while i < header_lines.len() {
                let bl = header_lines[i];
                if bl.trim().is_empty() {
                    block_lines.push("");
                    i += 1;
                    continue;
                }
                let leading = bl.len() - bl.trim_start_matches(' ').len();
                if leading == 0 {
                    break;
                }
                let base_indent = *indent.get_or_insert(leading);
                let cut = leading.min(base_indent);
                block_lines.push(&bl[cut..]);
                i += 1;
            }
            // Drop trailing blank lines when chomping (`|-` / `>-`).
            while block_lines.last().is_some_and(|l| l.is_empty()) {
                block_lines.pop();
            }
            let mut scalar = if folded {
                fold_block_lines(&block_lines)
            } else {
                block_lines.join("\n")
            };
            if !strip_trailing && !scalar.is_empty() {
                scalar.push('\n');
            }
            fields.insert(key.to_string(), Value::Scalar(scalar));
        } else if val.starts_with('[') {
            if !val.ends_with(']') {
                bail!("frontmatter line {line_no}: unterminated list for {key:?}");
            }
            let inner = &val[1..val.len() - 1];
            let items = parse_inline_list(inner, line_no)?;
            fields.insert(key.to_string(), Value::List(items));
            i += 1;
        } else {
            let scalar = unquote(val)?;
            fields.insert(key.to_string(), Value::Scalar(scalar));
            i += 1;
        }
    }

    let body = rest[body_start..].trim_start_matches('\n').to_string();
    Ok(ParsedMarkdown { fields, body })
}

fn fold_block_lines(lines: &[&str]) -> String {
    let mut out = String::new();
    let mut prev_blank = false;
    for (idx, line) in lines.iter().enumerate() {
        if line.is_empty() {
            out.push('\n');
            prev_blank = true;
            continue;
        }
        if idx > 0 && !prev_blank {
            out.push(' ');
        }
        out.push_str(line.trim());
        prev_blank = false;
    }
    out
}

/// Strips a trailing `# comment` when preceded by whitespace outside quotes.
fn strip_inline_comment(s: &str) -> &str {
    let bytes = s.as_bytes();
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
            b'"' | b'\'' => quote = Some(b),
            b'#' if idx > 0 && bytes[idx - 1].is_ascii_whitespace() => {
                return s[..idx].trim_end();
            }
            _ => {}
        }
    }
    s
}

fn parse_inline_list(inner: &str, line_no: usize) -> Result<Vec<String>> {
    let mut items = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut escape = false;

    for ch in inner.chars() {
        if escape {
            cur.push(ch);
            escape = false;
            continue;
        }
        if let Some(q) = quote {
            if ch == '\\' && q == '"' {
                escape = true;
            } else if ch == q {
                quote = None;
            } else {
                cur.push(ch);
            }
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            ',' => {
                let item = cur.trim();
                if !item.is_empty() {
                    items.push(item.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if quote.is_some() {
        bail!("frontmatter line {line_no}: unterminated quote in list");
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        items.push(tail.to_string());
    }
    Ok(items)
}

fn unquote(s: &str) -> Result<String> {
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        let mut out = String::with_capacity(s.len() - 2);
        let mut chars = s[1..s.len() - 1].chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some(other) => {
                        out.push('\\');
                        out.push(other);
                    }
                    None => bail!("trailing backslash in quoted string"),
                }
            } else {
                out.push(c);
            }
        }
        return Ok(out);
    }
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        return Ok(s[1..s.len() - 1].replace("''", "'"));
    }
    Ok(s.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_scalars_lists_and_body() {
        let md = "---\nid: 10-how\ntitle: \"How: to work\"\npriority: 10\nharnesses: [claude, agy]\noverrides:\n  - 00-base\n---\n\n# Body\n\nLine 2.\n";
        let parsed = parse(md).unwrap();
        assert_eq!(parsed.get_str("id"), Some("10-how"));
        assert_eq!(parsed.get_str("title"), Some("How: to work"));
        assert_eq!(parsed.get_i64("priority").unwrap(), Some(10));
        assert_eq!(
            parsed.get_list("harnesses"),
            Some(vec!["claude".into(), "agy".into()])
        );
        assert_eq!(parsed.get_list("overrides"), Some(vec!["00-base".into()]));
        assert_eq!(parsed.body, "# Body\n\nLine 2.\n");
    }

    #[test]
    fn plain_markdown_without_frontmatter() {
        let md = "# Just Markdown\nHello\n";
        let parsed = parse(md).unwrap();
        assert!(parsed.fields.is_empty());
        assert_eq!(parsed.body, md);
    }

    #[test]
    fn rejects_unterminated_frontmatter() {
        let err = parse("---\nid: foo\nbody without end").unwrap_err();
        assert!(err.to_string().contains("unterminated"));
    }

    #[test]
    fn parses_block_scalars_strips_comments_and_rejects_duplicates() {
        let md = "---\nname: my-skill # trailing comment\ndescription: >-\n  First line\n  second line.\nnotes: |-\n  line a\n  line b\n---\nBody\n";
        let parsed = parse(md).unwrap();
        assert_eq!(parsed.get_str("name"), Some("my-skill"));
        assert_eq!(
            parsed.get_str("description"),
            Some("First line second line.")
        );
        assert_eq!(parsed.get_str("notes"), Some("line a\nline b"));

        let dup = "---\nid: a\nid: b\n---\n";
        assert!(parse(dup).is_err());
    }
}
