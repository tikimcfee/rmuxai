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
pub mod parity;
pub mod sprawl;
pub mod workspace;

pub use lsp::{BackendKind, LspMode};
pub use ops::{
    DiagResult, InspectOptions, InspectResult, Options, OutlineResult, RefsOptions, RefsResult,
    Session, SliceResult, diag, inspect, outline, refs, slice,
};
pub use parity::{
    ApiSurfaceDelta, ChangeKind, ChangedFile, CountDelta, DepChange, DepEntry, DependencyDelta,
    ItemSetDelta, LockPackage, LockPackageChange, ModifiedTest, MoveAnalysis, ParityInput,
    ParityReport, RenamedTest, SafetyLintDelta, TestDelta, analyze_parity, format_parity_text,
    parity, parse_rev_range,
};
pub use sprawl::{
    DEFAULT_THRESHOLD_LOC, DEFAULT_TOP, FileLocBreakdown, SprawlFile, SprawlOptions, SprawlReport,
    analyze_rust_file, analyze_sprawl, discover_test_only_modules, format_sprawl_text, sprawl,
};
