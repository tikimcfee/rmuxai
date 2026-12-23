//! Stable, typed context handles for Slice 1 (`agent code`) and future
//! Context Compiler / mutable-frame layers (`brief`, `mount`, `swap`).
//!
//! Handle shapes:
//! - `sym://<project>/<rel>#<symbol>` (or `sym://<project>/<rel>:L<line>`)
//! - `outline://<project>/<rel>`
//! - `slice://<project>/<rel>:L<start>-L<end>`
//! - `diag://<project>/<scope>`

use std::path::Path;

/// Derives a clean project name from a workspace root path.
pub fn project_name(root: &Path) -> String {
    root.file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("workspace")
        .to_string()
}

/// Normalizes a relative path to forward slashes without leading `./`.
pub fn norm_rel(rel: &str) -> String {
    let s = rel.replace('\\', "/");
    s.strip_prefix("./")
        .unwrap_or(&s)
        .trim_matches('/')
        .to_string()
}

/// Stable handle for a code symbol.
pub fn sym_handle(project: &str, rel: &str, symbol: &str, line: u32) -> String {
    let rel = norm_rel(rel);
    if symbol.is_empty() {
        format!("sym://{project}/{rel}:L{line}")
    } else {
        format!("sym://{project}/{rel}#{symbol}")
    }
}

/// Stable handle for an outline of a file, directory, or workspace.
pub fn outline_handle(project: &str, rel: &str) -> String {
    let rel = norm_rel(rel);
    if rel.is_empty() {
        format!("outline://{project}")
    } else {
        format!("outline://{project}/{rel}")
    }
}

/// Stable handle for a line-bounded code slice.
pub fn slice_handle(project: &str, rel: &str, start_line: u32, end_line: u32) -> String {
    let rel = norm_rel(rel);
    format!("slice://{project}/{rel}:L{start_line}-L{end_line}")
}

/// Stable handle for diagnostics over a crate, path, or workspace.
pub fn diag_handle(project: &str, scope: &str) -> String {
    let scope = norm_rel(scope);
    if scope.is_empty() {
        format!("diag://{project}")
    } else {
        format!("diag://{project}/{scope}")
    }
}

/// Parsed typed context handle emitted by `agent code`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Handle {
    Sym { project: String, target: String },
    Slice { project: String, target: String },
    Outline { project: String, rel: String },
    Diag { project: String, scope: String },
}

/// Parses a `sym://`, `slice://`, `outline://`, or `diag://` handle URI.
pub fn parse_handle(raw: &str) -> Option<Handle> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("sym://") {
        let (project, target) = rest.split_once('/')?;
        if project.is_empty() || target.is_empty() {
            return None;
        }
        return Some(Handle::Sym {
            project: project.to_string(),
            target: target.to_string(),
        });
    }
    if let Some(rest) = trimmed.strip_prefix("slice://") {
        let (project, target) = rest.split_once('/')?;
        if project.is_empty() || target.is_empty() {
            return None;
        }
        return Some(Handle::Slice {
            project: project.to_string(),
            target: target.to_string(),
        });
    }
    if let Some(rest) = trimmed.strip_prefix("outline://") {
        if rest.is_empty() {
            return None;
        }
        let (project, rel) = match rest.split_once('/') {
            Some((p, r)) => (p, r.trim_matches('/')),
            None => (rest, ""),
        };
        if project.is_empty() {
            return None;
        }
        return Some(Handle::Outline {
            project: project.to_string(),
            rel: rel.to_string(),
        });
    }
    if let Some(rest) = trimmed.strip_prefix("diag://") {
        if rest.is_empty() {
            return None;
        }
        let (project, scope) = match rest.split_once('/') {
            Some((p, s)) => (p, s.trim_matches('/')),
            None => (rest, ""),
        };
        if project.is_empty() {
            return None;
        }
        return Some(Handle::Diag {
            project: project.to_string(),
            scope: scope.to_string(),
        });
    }
    None
}

/// Extracts the relative file path from the target portion of a `sym://` or
/// `slice://` handle (e.g. `src/lib.rs#Foo::bar`, `src/lib.rs:L10-L20`, or
/// `src/lib.rs:L42:10`).
pub fn target_file_part(target: &str) -> &str {
    let mut cur = target.split_once('#').map_or(target, |(f, _)| f);
    // Strip trailing `:col`, `:Lline`, or `:Lstart-Lend` suffixes (handles `:L42:10`).
    while let Some((file, suffix)) = cur.rsplit_once(':') {
        let n = suffix.strip_prefix('L').unwrap_or(suffix);
        if n.chars().next().is_some_and(|c| c.is_ascii_digit()) {
            cur = file;
        } else {
            break;
        }
    }
    cur
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_handles_consistently() {
        assert_eq!(
            sym_handle(
                "rmuxai",
                "crates/agent-index/src/summarize.rs",
                "Fingerprint::key",
                1345
            ),
            "sym://rmuxai/crates/agent-index/src/summarize.rs#Fingerprint::key"
        );
        assert_eq!(
            sym_handle("rmuxai", "./src/lib.rs", "", 42),
            "sym://rmuxai/src/lib.rs:L42"
        );
        assert_eq!(outline_handle("rmuxai", ""), "outline://rmuxai");
        assert_eq!(
            outline_handle("rmuxai", "crates/agent-code/src/lsp.rs"),
            "outline://rmuxai/crates/agent-code/src/lsp.rs"
        );
        assert_eq!(
            slice_handle("rmuxai", "src/main.rs", 10, 45),
            "slice://rmuxai/src/main.rs:L10-L45"
        );
        assert_eq!(
            diag_handle("rmuxai", "agent-code"),
            "diag://rmuxai/agent-code"
        );
    }

    #[test]
    fn parses_all_four_handle_schemes() {
        assert_eq!(
            parse_handle("sym://rmuxai/src/lib.rs#Foo::bar"),
            Some(Handle::Sym {
                project: "rmuxai".into(),
                target: "src/lib.rs#Foo::bar".into(),
            })
        );
        assert_eq!(
            parse_handle("slice://rmuxai/src/lsp.rs:L115-L127"),
            Some(Handle::Slice {
                project: "rmuxai".into(),
                target: "src/lsp.rs:L115-L127".into(),
            })
        );
        assert_eq!(
            parse_handle("outline://rmuxai"),
            Some(Handle::Outline {
                project: "rmuxai".into(),
                rel: String::new(),
            })
        );
        assert_eq!(
            parse_handle("outline://rmuxai/crates/agent-code/src"),
            Some(Handle::Outline {
                project: "rmuxai".into(),
                rel: "crates/agent-code/src".into(),
            })
        );
        assert_eq!(
            parse_handle("diag://rmuxai/agent-code"),
            Some(Handle::Diag {
                project: "rmuxai".into(),
                scope: "agent-code".into(),
            })
        );
        assert_eq!(target_file_part("src/lib.rs#Foo::bar"), "src/lib.rs");
        assert_eq!(target_file_part("src/lsp.rs:L115-L127"), "src/lsp.rs");
        assert_eq!(target_file_part("src/lib.rs:L42"), "src/lib.rs");
        assert_eq!(target_file_part("src/lib.rs:L42:10"), "src/lib.rs");
        assert_eq!(target_file_part("src/lib.rs:42:10"), "src/lib.rs");
    }
}
