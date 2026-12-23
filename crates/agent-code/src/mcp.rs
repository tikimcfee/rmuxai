//! Minimal MCP (Model Context Protocol) JSON-RPC 2.0 server over stdio,
//! exposing the five deterministic `agent-code` lenses (`code_inspect`,
//! `code_outline`, `code_slice`, `code_refs`, `code_diag`) while reusing one
//! warm [`Session`] across tool calls.

use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};

use crate::format;
use crate::lsp::LspMode;
use crate::ops::{self, InspectOptions, Options, RefsOptions, Session};

const SUPPORTED_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";

/// Runs the newline-delimited JSON-RPC 2.0 MCP server on `reader` / `writer`
/// until EOF.
pub fn serve_stdio(
    reader: impl BufRead,
    mut writer: impl Write,
    default_root: Option<PathBuf>,
    lsp_mode: LspMode,
    timeout: Duration,
) -> Result<()> {
    let mut session = Session::new(lsp_mode, timeout);
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            let err = json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": "parse error" }
            });
            writeln!(writer, "{err}")?;
            writer.flush()?;
            continue;
        };
        let Some(resp) = handle_message(
            &msg,
            &mut session,
            &cwd,
            default_root.as_ref(),
            lsp_mode,
            timeout,
        ) else {
            continue;
        };
        writeln!(writer, "{resp}")?;
        writer.flush()?;
    }
    Ok(())
}

pub fn handle_message(
    msg: &Value,
    session: &mut Session,
    cwd: &Path,
    default_root: Option<&PathBuf>,
    lsp_mode: LspMode,
    timeout: Duration,
) -> Option<Value> {
    let id = msg.get("id").cloned()?;
    let Some(method) = msg.get("method").and_then(Value::as_str) else {
        return Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32600, "message": "invalid request: missing method" }
        }));
    };

    let result = match method {
        "initialize" => {
            let requested = msg
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL_VERSION);
            let negotiated = if SUPPORTED_VERSIONS.contains(&requested) {
                requested
            } else {
                DEFAULT_PROTOCOL_VERSION
            };
            Ok(json!({
                "protocolVersion": negotiated,
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": {
                    "name": "agent-code",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }))
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_schemas() })),
        "tools/call" => {
            let name = msg
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = msg
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            call_tool(name, &args, session, cwd, default_root, lsp_mode, timeout)
        }
        other => Err((-32601, format!("method not found: {other}"))),
    };

    Some(match result {
        Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
        Err((code, message)) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message }
        }),
    })
}

fn call_tool(
    name: &str,
    args: &Value,
    session: &mut Session,
    cwd: &Path,
    default_root: Option<&PathBuf>,
    lsp_mode: LspMode,
    timeout: Duration,
) -> std::result::Result<Value, (i32, String)> {
    let root = args
        .get("root")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(expand_tilde)
        .or_else(|| default_root.cloned());
    let no_lsp = args.get("no_lsp").and_then(Value::as_bool).unwrap_or(false);
    let opts = Options {
        root,
        cwd: cwd.to_path_buf(),
        lsp: if no_lsp { LspMode::Off } else { lsp_mode },
        timeout,
    };

    let outcome: Result<(String, Value)> = match name {
        "code_inspect" => {
            let target = args.get("target").and_then(Value::as_str).unwrap_or("");
            let iopts = InspectOptions {
                max_refs: args
                    .get("max_refs")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize)
                    .unwrap_or(25),
                include_git: !args.get("no_git").and_then(Value::as_bool).unwrap_or(false),
                include_diag: !args
                    .get("no_diag")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                git_limit: 3,
            };
            ops::inspect(session, &opts, target, &iopts).map(|r| {
                (
                    format::inspect_text(&r),
                    serde_json::to_value(&r).unwrap_or(Value::Null),
                )
            })
        }
        "code_outline" => {
            let path = args.get("path").and_then(Value::as_str).unwrap_or(".");
            let max_files = args
                .get("max_files")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(40);
            ops::outline(session, &opts, path, max_files).map(|r| {
                (
                    format::outline_text(&r),
                    serde_json::to_value(&r).unwrap_or(Value::Null),
                )
            })
        }
        "code_slice" => {
            let target = args.get("target").and_then(Value::as_str).unwrap_or("");
            let ctx = args
                .get("context_lines")
                .and_then(Value::as_u64)
                .map(|n| n as u32)
                .unwrap_or(0);
            ops::slice(session, &opts, target, ctx).map(|r| {
                (
                    format::slice_text(&r),
                    serde_json::to_value(&r).unwrap_or(Value::Null),
                )
            })
        }
        "code_refs" => {
            let target = args.get("target").and_then(Value::as_str).unwrap_or("");
            let ropts = RefsOptions {
                callers_only: args
                    .get("callers_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                impls_only: args
                    .get("impls_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                include_declaration: false,
                limit: args
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize)
                    .unwrap_or(60),
            };
            ops::refs(session, &opts, target, &ropts).map(|r| {
                (
                    format::refs_text(&r),
                    serde_json::to_value(&r).unwrap_or(Value::Null),
                )
            })
        }
        "code_diag" => {
            let path = args.get("path").and_then(Value::as_str);
            let pkg = args.get("package").and_then(Value::as_str);
            let all_targets = args
                .get("all_targets")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let warnings = args
                .get("warnings")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let prefer_lsp = args.get("lsp").and_then(Value::as_bool).unwrap_or(false);
            ops::diag(session, &opts, path, pkg, all_targets, warnings, prefer_lsp).map(|r| {
                (
                    format::diag_text(&r),
                    serde_json::to_value(&r).unwrap_or(Value::Null),
                )
            })
        }
        other => return Err((-32602, format!("unknown tool: {other}"))),
    };

    Ok(match outcome {
        Ok((text, structured)) => json!({
            "content": [{ "type": "text", "text": text }],
            "structuredContent": structured,
            "isError": false
        }),
        Err(e) => json!({
            "content": [{ "type": "text", "text": format!("{e:#}") }],
            "isError": true
        }),
    })
}

fn expand_tilde(s: &str) -> PathBuf {
    if let Some(rest) = s.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(s)
}

/// JSON Schema definitions for the 5 MCP tools.
pub fn tool_schemas() -> Value {
    json!([
        {
            "name": "code_inspect",
            "description": "4-in-1 deterministic inspection of a Rust symbol or file:line — definition, resolved type/doc, AST structure & trait impls, callers & cross-crate references, live diagnostics, and symbol-scoped git history.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "target": { "type": "string", "description": "Symbol (`Fingerprint::key`, `apply_rerank`), `file:line`, `file:line:col`, `file:Symbol`, or `sym://...` handle" },
                    "root": { "type": "string", "description": "Optional workspace root directory" },
                    "max_refs": { "type": "integer", "description": "Maximum references to show (default 25)" },
                    "no_git": { "type": "boolean", "description": "Omit symbol-scoped git commit history" },
                    "no_diag": { "type": "boolean", "description": "Omit LSP diagnostics" }
                },
                "required": ["target"]
            }
        },
        {
            "name": "code_outline",
            "description": "Progressive-disclosure symbol skeleton of a file or directory with exact line spans and signatures, omitting function bodies.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "File or directory path (default '.')" },
                    "root": { "type": "string", "description": "Optional workspace root directory" },
                    "max_files": { "type": "integer", "description": "Max files for a directory outline (default 40)" },
                    "no_lsp": { "type": "boolean", "description": "Use fast syntax-only AST scan without LSP" }
                }
            }
        },
        {
            "name": "code_slice",
            "description": "Read just one symbol's exact body (`file:Symbol`, `Symbol`) or explicit line range (`file:10-45`, `slice://...`) with line numbers.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "target": { "type": "string", "description": "`file:Symbol`, `file:start-end`, `file:line`, `Symbol`, or `slice://...` handle" },
                    "root": { "type": "string", "description": "Optional workspace root directory" },
                    "context_lines": { "type": "integer", "description": "Extra surrounding lines (default 0)" }
                },
                "required": ["target"]
            }
        },
        {
            "name": "code_refs",
            "description": "Compiler-exact callers, cross-crate references, and trait implementations for a symbol or file:line.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "target": { "type": "string", "description": "Symbol (`PanelConnState::Lost`), `file:line`, or `file:Symbol`" },
                    "root": { "type": "string", "description": "Optional workspace root directory" },
                    "callers_only": { "type": "boolean", "description": "Only return incoming call-hierarchy callers" },
                    "impls_only": { "type": "boolean", "description": "Only return trait/type implementations" },
                    "limit": { "type": "integer", "description": "Maximum sites to return (default 60)" }
                },
                "required": ["target"]
            }
        },
        {
            "name": "code_diag",
            "description": "Structured, deduplicated compiler errors and warnings via `cargo check --message-format=json` (or warm LSP for one file).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Optional file or directory to scope diagnostics" },
                    "package": { "type": "string", "description": "Optional Cargo package (-p)" },
                    "root": { "type": "string", "description": "Optional workspace root directory" },
                    "all_targets": { "type": "boolean", "description": "Check tests/benches/examples too" },
                    "warnings": { "type": "boolean", "description": "Include warnings (default true)" },
                    "lsp": { "type": "boolean", "description": "Use instant warm LSP diagnostics for a single file" }
                }
            }
        }
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_initialize_negotiation_and_errors() {
        let input = concat!(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nope"}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":4}"#,
            "\n"
        );
        let mut out = Vec::new();
        serve_stdio(
            input.as_bytes(),
            &mut out,
            None,
            LspMode::Off,
            Duration::from_secs(5),
        )
        .unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0]["id"], 1);
        assert_eq!(lines[0]["result"]["protocolVersion"], "2025-03-26");
        assert_eq!(lines[1]["result"]["tools"].as_array().unwrap().len(), 5);
        assert_eq!(lines[2]["error"]["code"], -32602);
        assert_eq!(lines[3]["error"]["code"], -32600);
    }
}
