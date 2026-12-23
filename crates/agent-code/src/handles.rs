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
}
