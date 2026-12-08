//! Strict flat-YAML frontmatter parser for Markdown practice files
//! (`rules/*.md`, `skills/*/SKILL.md`, `roles/*.md`).
//!
//! Avoids pulling a full YAML parser into the workspace while supporting every
//! construct used by Claude Code and `agy` frontmatter:
//! - `key: bare value`
//! - `key: "quoted value"` or `'single quoted'`
//! - `key: [item1, item2, ...]`
//! - blank lines and `#` comments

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
    let mut current_list_key: Option<String> = None;

    for (idx, line) in rest[..header_end].lines().enumerate() {
        let line_no = idx + 2; // 1-based, after opening `---`
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(item) = trimmed.strip_prefix("- ") {
            let Some(ref key) = current_list_key else {
                bail!("frontmatter line {line_no}: list item without a preceding key");
            };
            let item = unquote(item.trim())?;
            if let Some(Value::List(v)) = fields.get_mut(key) {
                v.push(item);
            }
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
        let val = raw_val.trim();
        if val.is_empty() {
            fields.insert(key.to_string(), Value::List(Vec::new()));
            current_list_key = Some(key.to_string());
        } else if val.starts_with('[') {
            if !val.ends_with(']') {
                bail!("frontmatter line {line_no}: unterminated list for {key:?}");
            }
            let inner = &val[1..val.len() - 1];
            let items = parse_inline_list(inner, line_no)?;
            fields.insert(key.to_string(), Value::List(items));
        } else {
            let scalar = unquote(val)?;
            fields.insert(key.to_string(), Value::Scalar(scalar));
        }
    }

    let body = rest[body_start..].trim_start_matches('\n').to_string();
    Ok(ParsedMarkdown { fields, body })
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
}
