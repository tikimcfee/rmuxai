//! Structured compiler diagnostics from `cargo check --message-format=json`
//! and LSP (`textDocument/diagnostic` / `publishDiagnostics`).

use std::collections::HashSet;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde_json::Value;

use crate::workspace::rel_path;

/// One deduplicated compiler or LSP diagnostic.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Diagnostic {
    pub severity: String,
    pub code: String,
    pub path: String,
    pub line: u32,
    pub col: u32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
    pub source: String,
}

/// Options for `cargo check` diagnostics.
#[derive(Debug, Clone, Default)]
pub struct CargoDiagOptions {
    pub package: Option<String>,
    pub all_targets: bool,
    pub include_warnings: bool,
    pub filter_rel: Option<String>,
}

/// Runs `cargo check --message-format=json` in `root` and returns structured,
/// deduplicated diagnostics. Propagates cargo invocation errors (e.g. unknown
/// `-p` package or broken `Cargo.toml`) instead of reporting a false clean run.
pub fn cargo_check(root: &Path, opts: &CargoDiagOptions) -> Result<Vec<Diagnostic>> {
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .stdin(Stdio::null())
        .args(["check", "--message-format=json", "--quiet"]);
    if let Some(pkg) = opts.package.as_deref().filter(|s| !s.is_empty()) {
        cmd.arg(format!("--package={pkg}"));
    }
    if opts.all_targets {
        cmd.arg("--all-targets");
    }
    let out = cmd
        .output()
        .with_context(|| format!("running cargo check in {}", root.display()))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut diags = parse_cargo_json(&stdout, root, opts.include_warnings);

    // If cargo exited non-zero without emitting any compiler errors on stdout,
    // surface stderr (e.g. bad `-p` name, manifest parse error, missing toolchain).
    let has_compiler_error = diags.iter().any(|d| d.severity == "error");
    if !out.status.success() && !has_compiler_error {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        if stderr.is_empty() {
            bail!("cargo check failed with status {}", out.status);
        }
        bail!("cargo check failed: {stderr}");
    }

    if let Some(prefix) = opts.filter_rel.as_deref().filter(|s| !s.is_empty()) {
        diags.retain(|d| d.path == prefix || d.path.starts_with(&format!("{prefix}/")));
    }
    Ok(diags)
}

/// Parses newline-delimited JSON from `cargo check --message-format=json`.
pub fn parse_cargo_json(stdout: &str, root: &Path, include_warnings: bool) -> Vec<Diagnostic> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for line in stdout.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if v.get("reason").and_then(Value::as_str) != Some("compiler-message") {
            continue;
        }
        let Some(msg) = v.get("message") else {
            continue;
        };
        let level = msg.get("level").and_then(Value::as_str).unwrap_or("");
        if level != "error" && !(include_warnings && level == "warning") {
            continue;
        }
        let text = msg
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if text.is_empty()
            || text.starts_with("aborting due to")
            || text.ends_with("warning emitted")
            || text.ends_with("warnings emitted")
        {
            continue;
        }
        let code = msg
            .pointer("/code/code")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let spans = msg.get("spans").and_then(Value::as_array);
        let primary = spans.and_then(|arr| {
            arr.iter()
                .find(|s| s.get("is_primary").and_then(Value::as_bool) == Some(true))
                .or_else(|| arr.first())
        });
        let (path, line_num, col_num, label) = match primary {
            Some(sp) => {
                let raw_file = sp.get("file_name").and_then(Value::as_str).unwrap_or("");
                let full = if Path::new(raw_file).is_absolute() {
                    Path::new(raw_file).to_path_buf()
                } else {
                    root.join(raw_file)
                };
                let rel = rel_path(root, &full);
                let l = sp.get("line_start").and_then(Value::as_u64).unwrap_or(0) as u32;
                let c = sp.get("column_start").and_then(Value::as_u64).unwrap_or(0) as u32;
                let lbl = sp
                    .get("label")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from);
                (rel, l, c, lbl)
            }
            None => (String::new(), 0, 0, None),
        };
        let help = msg
            .get("children")
            .and_then(Value::as_array)
            .and_then(|kids| {
                kids.iter().find_map(|k| {
                    let kl = k.get("level").and_then(Value::as_str)?;
                    if kl == "help" {
                        k.get("message")
                            .and_then(Value::as_str)
                            .map(|s| s.trim().to_string())
                    } else {
                        None
                    }
                })
            });
        let key = (path.clone(), line_num, col_num, code.clone(), text.clone());
        if seen.insert(key) {
            out.push(Diagnostic {
                severity: level.to_string(),
                code,
                path,
                line: line_num,
                col: col_num,
                message: text,
                label,
                help,
                source: "rustc".into(),
            });
        }
    }
    out
}

/// Converts raw LSP diagnostic JSON objects for a file into [`Diagnostic`]s.
pub fn from_lsp_diagnostics(rel: &str, items: &[Value], include_warnings: bool) -> Vec<Diagnostic> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for d in items {
        let sev_num = d.get("severity").and_then(Value::as_u64).unwrap_or(1);
        let severity = match sev_num {
            1 => "error",
            2 => "warning",
            3 => "info",
            _ => "hint",
        };
        if severity != "error" && !(include_warnings && severity == "warning") {
            continue;
        }
        let message = d
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if message.is_empty() {
            continue;
        }
        let code = match d.get("code") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            _ => String::new(),
        };
        let line = d
            .pointer("/range/start/line")
            .and_then(Value::as_u64)
            .map(|n| n as u32 + 1)
            .unwrap_or(0);
        let col = d
            .pointer("/range/start/character")
            .and_then(Value::as_u64)
            .map(|n| n as u32 + 1)
            .unwrap_or(0);
        let source = d
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("rust-analyzer")
            .to_string();
        let key = (rel.to_string(), line, col, code.clone(), message.clone());
        if seen.insert(key) {
            out.push(Diagnostic {
                severity: severity.to_string(),
                code,
                path: rel.to_string(),
                line,
                col,
                message,
                label: None,
                help: None,
                source,
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dedups_and_drops_singular_warning_summary() {
        let root = Path::new("/tmp/demo");
        let err_line = r#"{"reason":"compiler-message","message":{"message":"cannot find value `x`","code":{"code":"E0425"},"level":"error","spans":[{"file_name":"src/lib.rs","line_start":14,"column_start":5,"is_primary":true,"label":"not found in this scope"}],"children":[{"level":"help","message":"a local variable with a similar name exists: `y`"}]}}"#;
        let summary_line = r#"{"reason":"compiler-message","message":{"message":"`demo` (lib) generated 1 warning emitted","level":"warning","spans":[],"children":[]}}"#;
        let input = format!("{err_line}\n{err_line}\n{summary_line}\n");
        let diags = parse_cargo_json(&input, root, true);
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].code, "E0425");
        assert_eq!(diags[0].path, "src/lib.rs");
        assert_eq!(diags[0].line, 14);
        assert_eq!(diags[0].label.as_deref(), Some("not found in this scope"));
        assert_eq!(
            diags[0].help.as_deref(),
            Some("a local variable with a similar name exists: `y`")
        );
    }
}
