//! Compact, token-budgeted plain-text renderers for coding agents.

use std::fmt::Write as _;

use crate::ast::OutlineItem;
use crate::ops::{
    DiagResult, InspectResult, OutlineResult, RefsResult, SliceResult, group_refs_by_file,
};

/// Formats an [`InspectResult`] as a scannable 4-in-1 agent briefing.
pub fn inspect_text(r: &InspectResult) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{}  [{} {}]  ({} ms via {})",
        r.handle, r.kind, r.name, r.ms, r.backend
    );
    let _ = writeln!(o, "  {}:{}-{}", r.abs_path, r.start_line, r.end_line);
    if !r.signature.is_empty() {
        let _ = writeln!(o, "  {}", r.signature);
    }

    if let Some(hover) = &r.hover {
        let clean = compact_hover(hover, 10);
        if !clean.is_empty() {
            let _ = writeln!(o, "\nType / Doc:");
            for line in clean.lines() {
                let _ = writeln!(o, "  {line}");
            }
        }
    }

    if !r.members.is_empty() {
        let _ = writeln!(o, "\nStructure ({}):", r.members.len());
        for m in r.members.iter().take(25) {
            let _ = writeln!(
                o,
                "  L{}-{}  {:7}  {}",
                m.start_line,
                m.end_line,
                m.kind,
                if m.signature.is_empty() {
                    &m.name
                } else {
                    &m.signature
                }
            );
        }
        if r.members.len() > 25 {
            let _ = writeln!(o, "  ... (+{} more)", r.members.len() - 25);
        }
    }

    if !r.implementations.is_empty() {
        let _ = writeln!(o, "\nImplementations ({}):", r.implementations.len());
        for im in &r.implementations {
            let _ = writeln!(o, "  {}:{}  {}", im.path, im.line, im.snippet);
        }
    }

    if !r.callers.is_empty() {
        let _ = writeln!(o, "\nCallers ({}):", r.callers.len());
        for c in &r.callers {
            let _ = writeln!(o, "  {}:{}  {} — {}", c.path, c.line, c.caller, c.snippet);
        }
    }

    if r.total_refs > 0 {
        let shown = r.references.len();
        let extra = r.total_refs.saturating_sub(shown);
        let suffix = if extra > 0 {
            format!(" (showing {shown}, +{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(o, "\nReferences ({}){suffix}:", r.total_refs);
        for (file, sites) in group_refs_by_file(&r.references) {
            if sites.len() == 1 {
                let s = sites[0];
                let _ = writeln!(o, "  {file}:{}  {}", s.line, s.snippet);
            } else {
                let _ = writeln!(o, "  {file} ({}):", sites.len());
                for s in sites {
                    let _ = writeln!(o, "    L{}: {}", s.line, s.snippet);
                }
            }
        }
    }

    if !r.diagnostics.is_empty() {
        let _ = writeln!(o, "\nDiagnostics ({}):", r.diagnostics.len());
        for d in &r.diagnostics {
            let code = if d.code.is_empty() {
                String::new()
            } else {
                format!("[{}] ", d.code)
            };
            let _ = writeln!(
                o,
                "  {}:{}  {}: {code}{}",
                d.path, d.line, d.severity, d.message
            );
        }
    }

    if !r.commits.is_empty() {
        let _ = writeln!(o, "\nRecent history:");
        for c in &r.commits {
            let _ = writeln!(o, "  {}  {}  {}  {}", c.sha, c.date, c.author, c.subject);
        }
    }

    if !r.other_candidates.is_empty() {
        let _ = writeln!(o, "\nOther matches:");
        for c in &r.other_candidates {
            let _ = writeln!(o, "  {}  ({} at {}:{})", c.handle, c.kind, c.path, c.line);
        }
    }
    o
}

/// Formats an [`OutlineResult`] as a compact, indented symbol skeleton.
pub fn outline_text(r: &OutlineResult) -> String {
    let mut o = String::new();
    let count_label = if r.truncated {
        format!("{} of {} files", r.files.len(), r.total_files)
    } else {
        format!(
            "{} file{}",
            r.files.len(),
            if r.files.len() == 1 { "" } else { "s" }
        )
    };
    let _ = writeln!(
        o,
        "{}  ({}, {} ms via {})",
        r.handle, count_label, r.ms, r.backend
    );
    for f in &r.files {
        let _ = writeln!(o, "\n{}  ({} lines)", f.path, f.lines);
        if f.items.is_empty() {
            let _ = writeln!(o, "  (no top-level items)");
        } else {
            write_outline_items(&mut o, &f.items, 1);
        }
    }
    if r.truncated {
        let _ = writeln!(
            o,
            "\n... truncated: showing {} of {} Rust files (narrow the path or pass --max-files {}).",
            r.files.len(),
            r.total_files,
            r.total_files
        );
    }
    o
}

fn write_outline_items(o: &mut String, items: &[OutlineItem], depth: usize) {
    let indent = "  ".repeat(depth);
    for it in items {
        let span = if it.start_line == it.end_line {
            format!("L{}", it.start_line)
        } else {
            format!("L{}-{}", it.start_line, it.end_line)
        };
        let body = if it.signature.is_empty() {
            &it.name
        } else {
            &it.signature
        };
        let _ = writeln!(o, "{indent}{span:10}  {body}");
        if !it.children.is_empty() {
            write_outline_items(o, &it.children, depth + 1);
        }
    }
}

/// Formats a [`SliceResult`] with 1-indexed line numbers.
pub fn slice_text(r: &SliceResult) -> String {
    let mut o = String::new();
    let sym = r
        .symbol
        .as_deref()
        .map(|s| format!("  [{s}]"))
        .unwrap_or_default();
    let _ = writeln!(
        o,
        "{}{sym}  ({}/{} lines, {} ms)",
        r.handle,
        r.end_line - r.start_line + 1,
        r.total_lines,
        r.ms
    );
    let _ = writeln!(o, "  {}:{}-{}", r.abs_path, r.start_line, r.end_line);
    for (i, line) in r.code.split('\n').enumerate() {
        let ln = r.start_line + i as u32;
        let _ = writeln!(o, "{ln:>5} | {line}");
    }
    o
}

/// Formats a [`RefsResult`].
pub fn refs_text(r: &RefsResult) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{}  ({}:{}, {} ms via {})",
        r.handle, r.path, r.line, r.ms, r.backend
    );
    if !r.implementations.is_empty() {
        let _ = writeln!(o, "\nImplementations ({}):", r.implementations.len());
        for im in &r.implementations {
            let _ = writeln!(o, "  {}:{}  {}", im.path, im.line, im.snippet);
        }
    }
    if !r.callers.is_empty() {
        let _ = writeln!(o, "\nCallers ({}):", r.callers.len());
        for c in &r.callers {
            let _ = writeln!(o, "  {}:{}  {} — {}", c.path, c.line, c.caller, c.snippet);
        }
    }
    if r.total_refs > 0 {
        let shown = r.references.len();
        let extra = r.total_refs.saturating_sub(shown);
        let suffix = if extra > 0 {
            format!(" (showing {shown}, +{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(o, "\nReferences ({}){suffix}:", r.total_refs);
        for (file, sites) in group_refs_by_file(&r.references) {
            if sites.len() == 1 {
                let s = sites[0];
                let _ = writeln!(o, "  {file}:{}  {}", s.line, s.snippet);
            } else {
                let _ = writeln!(o, "  {file} ({}):", sites.len());
                for s in sites {
                    let _ = writeln!(o, "    L{}: {}", s.line, s.snippet);
                }
            }
        }
    }
    if r.callers.is_empty() && r.implementations.is_empty() && r.total_refs == 0 {
        let _ = writeln!(o, "  No references found.");
    }
    if !r.other_candidates.is_empty() {
        let _ = writeln!(o, "\nOther matches:");
        for c in &r.other_candidates {
            let _ = writeln!(o, "  {}  ({} at {}:{})", c.handle, c.kind, c.path, c.line);
        }
    }
    o
}

/// Formats a [`DiagResult`].
pub fn diag_text(r: &DiagResult) -> String {
    let mut o = String::new();
    let lsp_only = r.backend != "cargo";
    let mode_tag = if lsp_only { ", LSP-only" } else { "" };
    let _ = writeln!(
        o,
        "{}  ({} errors, {} warnings, {} ms via {}{mode_tag})",
        r.handle, r.errors, r.warnings, r.ms, r.backend
    );
    if r.diagnostics.is_empty() {
        if lsp_only {
            let _ = writeln!(
                o,
                "  clean: no LSP diagnostics (run without --lsp for full cargo check)."
            );
        } else {
            let _ = writeln!(o, "  clean: no diagnostics.");
        }
        return o;
    }
    for d in &r.diagnostics {
        let code = if d.code.is_empty() {
            String::new()
        } else {
            format!("[{}] ", d.code)
        };
        let loc = if d.path.is_empty() {
            String::from("(workspace)")
        } else if d.col > 0 {
            format!("{}:{}:{}", d.path, d.line, d.col)
        } else {
            format!("{}:{}", d.path, d.line)
        };
        let _ = writeln!(o, "  {loc}  {}: {code}{}", d.severity, d.message);
        if let Some(lbl) = &d.label {
            let _ = writeln!(o, "    note: {lbl}");
        }
        if let Some(help) = &d.help {
            let _ = writeln!(o, "    help: {help}");
        }
    }
    o
}

fn compact_hover(raw: &str, max_lines: usize) -> String {
    let mut out = Vec::new();
    for line in raw.lines() {
        let t = line.trim();
        if t.starts_with("```") {
            continue;
        }
        if t == "---" {
            continue;
        }
        if t.is_empty() && out.last().is_some_and(|l: &String| l.is_empty()) {
            continue;
        }
        out.push(line.trim_end().to_string());
        if out.len() >= max_lines {
            break;
        }
    }
    while out.last().is_some_and(|l| l.is_empty()) {
        out.pop();
    }
    out.join("\n")
}
