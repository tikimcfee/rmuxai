//! `agent code` and its subcommands: deterministic Rust code intelligence
//! backed by `lspmux` + `rust-analyzer`, `ast-grep`, `cargo check`, and `git`.

use std::io;
use std::path::PathBuf;
use std::time::Duration;

use agent_code::{InspectOptions, LspMode, Options, RefsOptions, Session, format, mcp};

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

// `agent code`

pub const DOC: Doc = Doc {
    use_line: "code",
    short: "Deterministic Rust code intelligence: inspect, outline, slice, refs, diag, mcp",
    long: r#"Code gives coding agents compiler-accurate and AST-accurate views of Rust
workspaces without dumping whole files or relying on regex guesses.

It connects to a shared warm rust-analyzer via lspmux when running (falling
back to direct rust-analyzer otherwise), uses ast-grep for instant syntax
outlines, cargo check --message-format=json (or LSP) for deduplicated
compiler diagnostics, and git log -L for symbol-scoped commit history.

Every command prints compact, token-budgeted text with stable context handles
(sym://, outline://, slice://, diag://) and supports --json for tools and
the Context Compiler. `agent code mcp` exposes the same five lenses over
stdio as an MCP server reusing one warm LSP session."#,
    example: r#"  agent code inspect Fingerprint::key
  agent code inspect crates/agent-index/src/summarize.rs:1345
  agent code outline crates/agent-index/src/pg/search.rs
  agent code slice crates/agent-index/src/pg/rerank.rs:texts
  agent code refs apply_rerank
  agent code diag -p agent-code
  agent code mcp"#,
    args: ArgRule::Any,
    skip_setup: true,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            inspect_def(),
            outline_def(),
            slice_def(),
            refs_def(),
            diag_def(),
            mcp_def(),
        ],
    )
}

fn lsp_mode(no_lsp: bool, direct: bool) -> LspMode {
    if no_lsp {
        LspMode::Off
    } else if direct {
        LspMode::Direct
    } else {
        LspMode::Auto
    }
}

fn base_options(root: &str, no_lsp: bool, direct: bool, timeout_s: u64) -> Options {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let root = (!root.trim().is_empty()).then(|| PathBuf::from(root));
    Options {
        root,
        cwd,
        lsp: lsp_mode(no_lsp, direct),
        timeout: Duration::from_secs(timeout_s.max(1)),
    }
}

// `agent code inspect`

const INSPECT_DOC: Doc = Doc {
    use_line: "inspect <target>",
    short: "4-in-1 symbol lens: definition/type, AST structure, callers/refs, diagnostics, history",
    long: r#"Inspect resolves a symbol (`Fingerprint::key`, `apply_rerank`), a file line
(`path/file.rs:42` or `path/file.rs:42:10`), a file symbol (`file.rs:foo`),
or a `sym://` handle and prints one compact multi-lens view:

  1. Exact declaration, resolved type signature, and doc comment (LSP hover)
  2. AST structure and trait implementations
  3. Incoming callers and cross-crate references grouped by file
  4. Live diagnostics touching the file/symbol
  5. Recent git commits touching that symbol's line range"#,
    example: r#"  agent code inspect Fingerprint::key
  agent code inspect crates/agent-index/src/pg/search.rs:apply_rerank
  agent code inspect crates/agent-index/src/summarize.rs:1345 --json"#,
    args: ArgRule::Exact(1),
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct InspectArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Workspace root directory (default: auto-detected)")]
    root: String,
    #[arg(long = "max-refs", value_name = "int", default_value_t = 25, help = "Maximum references/callers to display")]
    max_refs: usize,
    #[arg(long = "no-git", help = "Skip symbol-scoped git commit history")]
    no_git: bool,
    #[arg(long = "no-diag", help = "Skip LSP diagnostics")]
    no_diag: bool,
    #[arg(long = "no-lsp", help = "Syntax-only mode (do not connect to lspmux or rust-analyzer)")]
    no_lsp: bool,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(long = "json", help = "Print the inspection result as JSON")]
    json: bool,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn inspect_def() -> Def {
    leaf!(INSPECT_DOC, InspectArgs, run_inspect)
}

fn run_inspect(ctx: &Ctx, args: &InspectArgs) -> anyhow::Result<()> {
    let opts = base_options(&args.root, args.no_lsp, args.direct, args.timeout);
    let mut session = Session::new(opts.lsp, opts.timeout);
    let iopts = InspectOptions {
        max_refs: args.max_refs,
        include_git: !args.no_git,
        include_diag: !args.no_diag,
        git_limit: 3,
    };
    let res = agent_code::inspect(&mut session, &opts, &args.args[0], &iopts)?;
    if args.json {
        ctx.print_json(&res)
    } else {
        ctx.write_out(&format::inspect_text(&res))
    }
}

// `agent code outline`

const OUTLINE_DOC: Doc = Doc {
    use_line: "outline [path]",
    short: "Progressive-disclosure symbol skeleton with exact line spans (no bodies)",
    long: r#"Outline prints the structural skeleton of a Rust file or directory: modules,
structs, enums, traits, impl blocks, functions, and methods with exact
1-indexed line spans and signatures, omitting function bodies.

For a single file, it prefers LSP documentSymbol when warm and falls back to
ast-grep. For directories, it scans Rust files with ast-grep in milliseconds."#,
    example: r#"  agent code outline crates/agent-index/src/pg/rerank.rs
  agent code outline crates/agent-code/src
  agent code outline src/lib.rs --no-lsp --json"#,
    args: ArgRule::Max(1),
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct OutlineArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Workspace root directory (default: auto-detected)")]
    root: String,
    #[arg(long = "max-files", value_name = "int", default_value_t = 40, help = "Maximum Rust files to outline in a directory")]
    max_files: usize,
    #[arg(long = "no-lsp", help = "Always use fast syntax-only ast-grep without LSP")]
    no_lsp: bool,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(long = "json", help = "Print the outline as JSON")]
    json: bool,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn outline_def() -> Def {
    leaf!(OUTLINE_DOC, OutlineArgs, run_outline)
}

fn run_outline(ctx: &Ctx, args: &OutlineArgs) -> anyhow::Result<()> {
    let opts = base_options(&args.root, args.no_lsp, args.direct, args.timeout);
    let mut session = Session::new(opts.lsp, opts.timeout);
    let path = args.args.first().map(String::as_str).unwrap_or(".");
    let res = agent_code::outline(&mut session, &opts, path, args.max_files)?;
    if args.json {
        ctx.print_json(&res)
    } else {
        ctx.write_out(&format::outline_text(&res))
    }
}

// `agent code slice`

const SLICE_DOC: Doc = Doc {
    use_line: "slice <target>",
    short: "Read one symbol's exact body or an explicit line range with line numbers",
    long: r#"Slice extracts just the requested symbol body (including attached doc
comments and attributes) or an explicit line range, returning a stable
`slice://` handle and line-numbered source code.

Targets: `file.rs:Symbol`, `file.rs:Type::method`, `file.rs:10-45`,
`file.rs:42` (enclosing item), a bare workspace `Symbol`, or a `slice://`
or `sym://` handle."#,
    example: r#"  agent code slice crates/agent-index/src/pg/rerank.rs:texts
  agent code slice crates/agent-index/src/summarize.rs:Fingerprint::key
  agent code slice crates/agent-code/src/handles.rs:1-40 --json"#,
    args: ArgRule::Exact(1),
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct SliceArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Workspace root directory (default: auto-detected)")]
    root: String,
    #[arg(long = "context", value_name = "int", default_value_t = 0, help = "Extra lines of context above and below the slice")]
    context: u32,
    #[arg(long = "no-lsp", help = "Resolve file targets via AST only without LSP")]
    no_lsp: bool,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(long = "json", help = "Print the slice as JSON")]
    json: bool,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn slice_def() -> Def {
    leaf!(SLICE_DOC, SliceArgs, run_slice)
}

fn run_slice(ctx: &Ctx, args: &SliceArgs) -> anyhow::Result<()> {
    let opts = base_options(&args.root, args.no_lsp, args.direct, args.timeout);
    let mut session = Session::new(opts.lsp, opts.timeout);
    let res = agent_code::slice(&mut session, &opts, &args.args[0], args.context)?;
    if args.json {
        ctx.print_json(&res)
    } else {
        ctx.write_out(&format::slice_text(&res))
    }
}

// `agent code refs`

const REFS_DOC: Doc = Doc {
    use_line: "refs <target>",
    short: "Compiler-exact callers, cross-crate references, and trait implementations",
    long: r#"Refs queries rust-analyzer (via lspmux when available) for incoming call
hierarchy callers, trait/type implementations, and cross-crate references
for a symbol, file:line, or file:Symbol."#,
    example: r#"  agent code refs apply_rerank
  agent code refs crates/agent-index/src/summarize.rs:Fingerprint::key --callers
  agent code refs RpcClient --impls --json"#,
    args: ArgRule::Exact(1),
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct RefsArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Workspace root directory (default: auto-detected)")]
    root: String,
    #[arg(long = "callers", help = "Only show incoming call-hierarchy callers")]
    callers: bool,
    #[arg(long = "impls", help = "Only show trait or type implementations")]
    impls: bool,
    #[arg(long = "include-decl", help = "Include the declaration site in references")]
    include_decl: bool,
    #[arg(long = "limit", value_name = "int", default_value_t = 60, help = "Maximum reference sites to return")]
    limit: usize,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(long = "json", help = "Print references as JSON")]
    json: bool,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn refs_def() -> Def {
    leaf!(REFS_DOC, RefsArgs, run_refs)
}

fn run_refs(ctx: &Ctx, args: &RefsArgs) -> anyhow::Result<()> {
    let opts = base_options(&args.root, false, args.direct, args.timeout);
    let mut session = Session::new(opts.lsp, opts.timeout);
    let ropts = RefsOptions {
        callers_only: args.callers,
        impls_only: args.impls,
        include_declaration: args.include_decl,
        limit: args.limit,
    };
    let res = agent_code::refs(&mut session, &opts, &args.args[0], &ropts)?;
    if args.json {
        ctx.print_json(&res)
    } else {
        ctx.write_out(&format::refs_text(&res))
    }
}

// `agent code diag`

const DIAG_DOC: Doc = Doc {
    use_line: "diag [path]",
    short: "Structured, deduplicated compiler errors and warnings",
    long: r#"Diag returns compact, deduplicated compiler errors and warnings with exact
path:line:col locations, codes, labels, and help suggestions. Exits 1 when
errors are found and 0 otherwise.

By default it runs `cargo check --message-format=json` scoped to `-p` or the
nearest Cargo package for `path` (passing a file path filters output to that
file; use `-p` for the whole package). Pass `--lsp` on a single file for fast
rust-analyzer diagnostics (note: LSP-only checks miss some rustc errors; run
without `--lsp` for the full compiler verdict)."#,
    example: r#"  agent code diag -p agent-code
  agent code diag crates/agent-code/src/lsp.rs --lsp
  agent code diag --errors-only --json"#,
    args: ArgRule::Max(1),
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct DiagArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Workspace root directory (default: auto-detected)")]
    root: String,
    #[arg(short = 'p', long = "package", value_name = "string", default_value = "", help = "Cargo package to check (-p)")]
    package: String,
    #[arg(long = "all-targets", help = "Check tests, examples, and benches too")]
    all_targets: bool,
    #[arg(long = "errors-only", help = "Show errors only (hide warnings)")]
    errors_only: bool,
    #[arg(long = "lsp", help = "Query warm LSP diagnostics for a single file instead of cargo check")]
    lsp: bool,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(long = "json", help = "Print diagnostics as JSON")]
    json: bool,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn diag_def() -> Def {
    leaf!(DIAG_DOC, DiagArgs, run_diag)
}

fn run_diag(ctx: &Ctx, args: &DiagArgs) -> anyhow::Result<()> {
    let opts = base_options(&args.root, false, args.direct, args.timeout);
    let mut session = Session::new(opts.lsp, opts.timeout);
    let path = args.args.first().map(String::as_str);
    let pkg = (!args.package.is_empty()).then_some(args.package.as_str());
    let res = agent_code::diag(
        &mut session,
        &opts,
        path,
        pkg,
        args.all_targets,
        !args.errors_only,
        args.lsp,
    )?;
    if args.json {
        ctx.print_json(&res)?;
    } else {
        ctx.write_out(&format::diag_text(&res))?;
    }
    if res.errors > 0 {
        return Err(anyhow::Error::new(crate::cli::exit::ExitError::silent(
            1,
            anyhow::anyhow!("{} compiler error(s)", res.errors),
        )));
    }
    Ok(())
}

// `agent code mcp`

const MCP_DOC: Doc = Doc {
    use_line: "mcp",
    short: "Run a stdio MCP server exposing code_inspect, code_outline, code_slice, code_refs, code_diag",
    long: r#"Serves the five deterministic code-intelligence lenses as Model Context
Protocol (MCP) tools over stdio (newline-delimited JSON-RPC 2.0), keeping
one warm LSP connection per workspace across calls."#,
    example: r#"  agent code mcp
  agent code mcp --root ~/dev/rmuxai"#,
    args: ArgRule::None,
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
struct McpArgs {
    #[arg(long = "root", value_name = "string", default_value = "", help = "Default workspace root directory")]
    root: String,
    #[arg(long = "no-lsp", help = "Run syntax/cargo/git only without LSP")]
    no_lsp: bool,
    #[arg(long = "direct", help = "Spawn rust-analyzer directly instead of connecting via lspmux")]
    direct: bool,
    #[arg(long = "timeout", value_name = "int", default_value_t = 30, help = "LSP request/startup timeout in seconds")]
    timeout: u64,
    #[arg(hide = true)]
    args: Vec<String>,
}

fn mcp_def() -> Def {
    leaf!(MCP_DOC, McpArgs, run_mcp)
}

fn run_mcp(_ctx: &Ctx, args: &McpArgs) -> anyhow::Result<()> {
    let root = (!args.root.trim().is_empty()).then(|| PathBuf::from(&args.root));
    let mode = lsp_mode(args.no_lsp, args.direct);
    let timeout = Duration::from_secs(args.timeout.max(1));
    let stdin = io::stdin();
    let stdout = io::stdout();
    mcp::serve_stdio(stdin.lock(), stdout.lock(), root, mode, timeout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::exit;

    #[test]
    fn diag_exits_1_silently_when_compiler_errors_exist() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"broken_diag_cli\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("src/lib.rs"),
            "pub fn bad() -> i32 { \"nope\" }\n",
        )
        .unwrap();

        let (ctx, out, _err) = Ctx::for_test();
        let args = DiagArgs {
            root: dir.path().to_string_lossy().into_owned(),
            package: String::new(),
            all_targets: false,
            errors_only: false,
            lsp: false,
            direct: false,
            timeout: 30,
            json: true,
            args: Vec::new(),
        };
        let err = run_diag(&ctx, &args).expect_err("expected exit 1 on compiler errors");
        assert_eq!(exit::exit_code(&err), 1);
        assert!(exit::is_silent(&err));
        let printed = out.contents();
        let parsed: serde_json::Value = serde_json::from_str(&printed).expect("valid JSON stdout");
        assert!(parsed["errors"].as_u64().unwrap_or(0) >= 1, "{printed}");
    }
}
