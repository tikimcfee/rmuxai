//! Deterministic Rust code intelligence for coding agents (`agent code`):
//! - Shared warm `rust-analyzer` via `lspmux` (with direct `rust-analyzer` fallback)
//! - Fast AST outlines via `ast-grep`
//! - Deduplicated compiler diagnostics via `cargo check --message-format=json` and LSP
//! - Symbol-scoped git history via `git log -L`
//! - Stable typed context handles (`sym://`, `outline://`, `slice://`, `diag://`)
//! - Optional stateless/warm-LSP MCP server (`agent code mcp`)

pub mod ast;
pub mod diag;
pub mod format;
pub mod git;
pub mod handles;
pub mod lsp;
pub mod mcp;
pub mod ops;
pub mod workspace;

pub use lsp::{BackendKind, LspMode};
pub use ops::{
    DiagResult, InspectOptions, InspectResult, Options, OutlineResult, RefsOptions, RefsResult,
    Session, SliceResult, diag, inspect, outline, refs, slice,
};
