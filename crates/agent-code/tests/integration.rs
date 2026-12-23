//! End-to-end integration tests for `agent-code` against real temporary Rust
//! crates using `rust-analyzer` (direct mode, isolated from `lspmux`),
//! `ast-grep`, `cargo check`, `git`, and piped MCP `serve_stdio`.

use std::process::Command;
use std::time::Duration;

use agent_code::lsp::LspMode;
use agent_code::ops::{InspectOptions, Options, RefsOptions, Session};
use agent_code::{format, mcp};
use serde_json::{Value, json};

fn build_fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();

    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(
        root.join("Cargo.toml"),
        r#"[package]
name = "fixture_demo" # inline comment
version = "0.1.0"
edition = "2024"
"#,
    )
    .unwrap();

    std::fs::write(
        root.join("src/lib.rs"),
        r#"pub mod math;
pub mod worker;

/// Processes numeric payloads.
pub trait Processor {
    fn process(&self, input: i32) -> i32;
}

/// Core calculation engine.
pub struct Engine {
    pub factor: i32,
}

pub struct Alpha;
pub struct Beta;
impl Beta {
    pub fn new() -> Self {
        Beta
    }
}

impl Processor for Engine {
    fn process(&self, input: i32) -> i32 {
        self.run(input)
    }
}

impl Engine {
    /// Runs the engine over `input`.
    pub fn run(&self, input: i32) -> i32 {
        math::compute_total(input, self.factor)
    }
}
"#,
    )
    .unwrap();

    std::fs::write(
        root.join("src/math.rs"),
        r#"/// Multiplies and adds a constant offset.
pub fn compute_total(a: i32, b: i32) -> i32 {
    a * b + 1
}
"#,
    )
    .unwrap();

    std::fs::write(
        root.join("src/worker.rs"),
        r#"use crate::{Engine, Processor, math};

pub fn execute_job(x: i32) -> i32 {
    let unused_flag = true;
    let eng = Engine { factor: 3 };
    let a = eng.run(x);
    let b = eng.process(a);
    math::compute_total(b, 2)
}
"#,
    )
    .unwrap();

    let run_git = |args: &[&str]| {
        let status = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .status()
            .expect("running git");
        assert!(status.success(), "git {args:?} failed with {status}");
    };
    run_git(&["init", "-q"]);
    run_git(&["config", "user.email", "test"]);
    run_git(&["config", "user.name", "Test"]);
    run_git(&["add", "."]);
    run_git(&[
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-q",
        "-m",
        "init fixture crate",
    ]);

    dir
}

fn has_tool(name: &str) -> bool {
    Command::new(name)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

#[test]
fn outline_slice_diag_root_precedence_and_bounds_work_without_lsp() {
    let dir = build_fixture();
    let other_cwd = tempfile::tempdir().unwrap();
    // Create a decoy `src/lib.rs` in `other_cwd` to prove explicit `--root` wins!
    std::fs::create_dir_all(other_cwd.path().join("src")).unwrap();
    std::fs::write(other_cwd.path().join("src/lib.rs"), "pub fn decoy() {}\n").unwrap();

    let root = std::fs::canonicalize(dir.path()).unwrap();
    let cwd = std::fs::canonicalize(other_cwd.path()).unwrap();
    let opts = Options {
        root: Some(root.clone()),
        cwd: cwd.clone(),
        lsp: LspMode::Off,
        timeout: Duration::from_secs(15),
    };
    let mut session = Session::new(LspMode::Off, Duration::from_secs(15));

    // Default "." outline with explicit `--root` must outline `root`, NOT `other_cwd`!
    let out = agent_code::outline(&mut session, &opts, ".", 20).unwrap();
    assert_eq!(out.files.len(), 3);
    assert!(out.handle.starts_with("outline://"));
    let text = format::outline_text(&out);
    assert!(text.contains("compute_total"), "{text}");
    assert!(
        !text.contains("decoy"),
        "explicit --root leaked cwd: {text}"
    );

    // Relative `src/lib.rs` slice with explicit `--root` reads `root`, not `other_cwd`.
    let sl_root = agent_code::slice(&mut session, &opts, "src/lib.rs:4-8", 0).unwrap();
    assert!(
        sl_root.code.contains("pub trait Processor"),
        "{}",
        sl_root.code
    );

    // Out-of-bounds slice must return an Err cleanly (including within 15 lines of EOF), NEVER panic!
    let oob = agent_code::slice(&mut session, &opts, "src/math.rs:999-1000", 0);
    assert!(oob.is_err(), "expected OOB error, got: {oob:?}");
    let oob_near = agent_code::slice(&mut session, &opts, "src/math.rs:10", 0);
    assert!(
        oob_near
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("line 10")),
        "expected OOB line 10 error, got: {oob_near:?}"
    );
    let oob_line = agent_code::slice(&mut session, &opts, "src/math.rs:999", 0);
    assert!(
        oob_line
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("line 999")),
        "expected OOB line 999 error, got: {oob_line:?}"
    );

    // Nonexistent explicit `--root` must error cleanly rather than returning 0 files.
    let bad_root_opts = Options {
        root: Some(root.join("does_not_exist_dir")),
        cwd: root.clone(),
        lsp: LspMode::Off,
        timeout: Duration::from_secs(10),
    };
    assert!(
        agent_code::outline(&mut session, &bad_root_opts, ".", 20).is_err(),
        "expected error for nonexistent --root"
    );

    // Symbol slice (includes attached doc comment!)
    let sl = agent_code::slice(&mut session, &opts, "src/math.rs:compute_total", 0).unwrap();
    assert_eq!(sl.symbol.as_deref(), Some("compute_total"));
    assert!(sl.code.contains("/// Multiplies"), "{}", sl.code);
    assert!(sl.code.contains("a * b + 1"), "{}", sl.code);

    // Truncated directory outline surfaces total_files + explicit notice (t584).
    let trunc = agent_code::outline(&mut session, &opts, ".", 2).unwrap();
    assert!(trunc.truncated);
    assert_eq!(trunc.files.len(), 2);
    assert_eq!(trunc.total_files, 3);
    let trunc_text = agent_code::format::outline_text(&trunc);
    assert!(trunc_text.contains("2 of 3 files"), "{trunc_text}");
    assert!(trunc_text.contains("truncated:"), "{trunc_text}");

    // Handle round-tripping across outline://, diag://, and slice:// (t585),
    // including when `--root` is omitted and `cwd` is a nested subdir.
    let out_full = agent_code::outline(&mut session, &opts, ".", 20).unwrap();
    let sub_cwd_opts = Options {
        root: None,
        cwd: root.join("src"),
        lsp: LspMode::Off,
        timeout: Duration::from_secs(10),
    };
    let rt_dir = agent_code::outline(&mut session, &sub_cwd_opts, &out_full.handle, 20).unwrap();
    assert_eq!(rt_dir.total_files, 3);
    let rt_file =
        agent_code::outline(&mut session, &sub_cwd_opts, &out_full.files[0].handle, 20).unwrap();
    assert_eq!(rt_file.files.len(), 1);
    assert_eq!(rt_file.files[0].path, out_full.files[0].path);

    // Nonexistent path-shaped diag:// scope errors immediately without invoking cargo.
    let bad_diag_path = agent_code::diag(
        &mut session,
        &opts,
        Some(&format!("diag://{}/no/such/file.rs", out_full.project)),
        None,
        false,
        true,
        false,
    );
    assert!(
        bad_diag_path
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("not found")),
        "expected path-not-found error, got: {bad_diag_path:?}"
    );

    // Conflicting `-p` + `diag://proj/pkg` errors with a conflict message (not `--lsp`).
    let conflict_diag = agent_code::diag(
        &mut session,
        &opts,
        Some(&format!("diag://{}/fixture_demo", out_full.project)),
        Some("other_pkg"),
        false,
        true,
        false,
    );
    assert!(
        conflict_diag
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("conflicting package scopes")),
        "expected conflicting package error, got: {conflict_diag:?}"
    );

    // `slice://` whose start_line is a `///` doc comment resolves the declaration inside the range,
    // NEVER a bogus word from the doc comment!
    let ins_slice =
        agent_code::inspect(&mut session, &opts, &sl.handle, &InspectOptions::default())
            .expect("inspect slice:// handle (AST-only)");
    assert_eq!(ins_slice.name, "compute_total");

    // Wrong-verb handles fail clearly instead of searching workspace symbols.
    let bad_outline_in_inspect = agent_code::inspect(
        &mut session,
        &opts,
        &out_full.handle,
        &InspectOptions::default(),
    );
    assert!(
        bad_outline_in_inspect
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("agent code outline")),
        "expected outline:// error, got: {bad_outline_in_inspect:?}"
    );

    // Cargo check diagnostics: exactly 1 warning (no phantom "1 warning emitted"!).
    let diags = agent_code::diag(&mut session, &opts, None, None, false, true, false).unwrap();
    assert_eq!(diags.errors, 0);
    assert_eq!(
        diags.warnings, 1,
        "unexpected diagnostics: {:?}",
        diags.diagnostics
    );
    assert!(diags.diagnostics[0].message.contains("unused_flag"));

    // `diag://` handle round-trips for both package scope and file scope.
    let pkg_diag = agent_code::diag(
        &mut session,
        &opts,
        None,
        Some("fixture_demo"),
        false,
        true,
        false,
    )
    .unwrap();
    let rt_pkg_diag = agent_code::diag(
        &mut session,
        &opts,
        Some(&pkg_diag.handle),
        None,
        false,
        true,
        false,
    )
    .expect("diag:// package round-trip");
    assert_eq!(rt_pkg_diag.warnings, 1);
    let rt_file_diag = agent_code::diag(
        &mut session,
        &opts,
        Some(&format!("diag://{}/src/worker.rs", diags.project)),
        None,
        false,
        true,
        false,
    )
    .expect("diag:// file round-trip");
    assert_eq!(rt_file_diag.warnings, 1);

    let bad_diag_in_inspect = agent_code::inspect(
        &mut session,
        &opts,
        &pkg_diag.handle,
        &InspectOptions::default(),
    );
    assert!(
        bad_diag_in_inspect
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("agent code diag")),
        "expected diag:// error, got: {bad_diag_in_inspect:?}"
    );

    // Bad `-p` package must return an Err, NEVER fake "clean: no diagnostics."!
    let bad_pkg = agent_code::diag(
        &mut session,
        &opts,
        None,
        Some("no_such_pkg_xyz"),
        false,
        true,
        false,
    );
    assert!(bad_pkg.is_err(), "expected cargo error on bad package");

    // `--lsp` without a file path must fail cleanly.
    let lsp_no_file = agent_code::diag(&mut session, &opts, None, None, false, true, true);
    assert!(lsp_no_file.is_err());
}

#[test]
fn full_lsp_inspect_refs_didchange_and_piped_mcp_roundtrip() {
    if !has_tool("rust-analyzer") {
        eprintln!("skipping LSP integration test: rust-analyzer not on PATH");
        return;
    }
    let dir = build_fixture();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let opts = Options {
        root: Some(root.clone()),
        cwd: root.clone(),
        lsp: LspMode::Direct,
        timeout: Duration::from_secs(45),
    };
    let mut session = Session::new(LspMode::Direct, Duration::from_secs(45));

    // 1. Inspect `Engine::run` by qualified symbol name.
    let ins = agent_code::inspect(
        &mut session,
        &opts,
        "Engine::run",
        &InspectOptions::default(),
    )
    .expect("inspect Engine::run");
    assert_eq!(ins.path, "src/lib.rs");
    assert!(ins.handle.starts_with("sym://"), "{}", ins.handle);
    assert!(
        ins.hover
            .as_deref()
            .is_some_and(|h| h.contains("fn run") || h.contains("i32")),
        "hover: {:?}",
        ins.hover
    );
    assert!(
        ins.references.iter().any(|r| r.path == "src/worker.rs"),
        "expected cross-file ref in src/worker.rs, got: {:?}",
        ins.references
    );
    assert!(
        !ins.commits.is_empty() && ins.commits[0].subject.contains("init fixture crate"),
        "expected git commit history, got: {:?}",
        ins.commits
    );

    // 1b. `Alpha::new` does NOT exist — must NOT silently return `Beta::new`!
    let missing = agent_code::inspect(
        &mut session,
        &opts,
        "Alpha::new",
        &InspectOptions::default(),
    );
    assert!(
        missing.is_err(),
        "Alpha::new should not match Beta::new: {missing:?}"
    );

    // 1c. `slice://` handle starting on a `///` doc comment resolves the declaration
    //     inside the range via LSP as well, never a doc-comment word (t585).
    let sl_math = agent_code::slice(&mut session, &opts, "src/math.rs:compute_total", 0).unwrap();
    let ins_sl = agent_code::inspect(
        &mut session,
        &opts,
        &sl_math.handle,
        &InspectOptions::default(),
    )
    .expect("inspect slice:// via LSP");
    assert_eq!(ins_sl.name, "compute_total");

    // 2. Refs on `compute_total` finds both `src/lib.rs` and `src/worker.rs`.
    let r = agent_code::refs(
        &mut session,
        &opts,
        "compute_total",
        &RefsOptions::default(),
    )
    .expect("refs compute_total");
    let ref_files: Vec<&str> = r.references.iter().map(|s| s.path.as_str()).collect();
    assert!(
        ref_files.contains(&"src/lib.rs") && ref_files.contains(&"src/worker.rs"),
        "expected refs in lib.rs & worker.rs, got: {ref_files:?}"
    );

    // 3. Implementations of trait `Processor` finds `Engine`; passing both
    //    `--callers` and `--impls` returns the union, not empty.
    let proc_refs = agent_code::refs(
        &mut session,
        &opts,
        "src/lib.rs:Processor",
        &RefsOptions {
            callers_only: true,
            impls_only: true,
            ..RefsOptions::default()
        },
    )
    .expect("impls Processor");
    assert!(
        !proc_refs.implementations.is_empty(),
        "expected Engine impl for Processor"
    );

    // 3b. Struct-field refs via rg declaration fallback + rust-analyzer.
    let field_refs = agent_code::refs(&mut session, &opts, "factor", &RefsOptions::default())
        .expect("refs struct field factor");
    assert!(
        field_refs
            .references
            .iter()
            .any(|s| s.path == "src/worker.rs"),
        "expected struct field ref in worker.rs, got: {:?}",
        field_refs.references
    );

    // 3c. Editing a file on disk triggers `didChange`, updates LSP documentSymbol,
    //     and clears stale pre-edit diagnostics once fixed.
    let math_path = root.join("src/math.rs");
    std::fs::write(
        &math_path,
        "pub fn compute_total(a: i32, b: i32) -> i32 { a * b + 1 }\npub fn broken_fn() -> i32 { \"not an int\" }\n",
    )
    .unwrap();
    let d_broken = agent_code::diag(
        &mut session,
        &opts,
        Some("src/math.rs"),
        None,
        false,
        true,
        true,
    )
    .expect("lsp diag on broken math.rs");
    assert!(
        d_broken.errors >= 1,
        "expected LSP type error on broken_fn, got: {:?}",
        d_broken.diagnostics
    );

    std::fs::write(
        &math_path,
        "pub fn compute_total(a: i32, b: i32) -> i32 { a * b + 1 }\npub fn newly_added_fn() -> i32 { 7 }\n",
    )
    .unwrap();
    let out_after = agent_code::outline(&mut session, &opts, "src/math.rs", 1).unwrap();
    assert!(
        out_after.files[0]
            .items
            .iter()
            .any(|i| i.name == "newly_added_fn"),
        "expected didChange to reflect newly_added_fn: {:?}",
        out_after.files[0].items
    );
    let d_fixed = agent_code::diag(
        &mut session,
        &opts,
        Some("src/math.rs"),
        None,
        false,
        true,
        true,
    )
    .expect("lsp diag on fixed math.rs");
    assert_eq!(
        d_fixed.errors, 0,
        "stale diagnostics leaked after didChange fix: {:?}",
        d_fixed.diagnostics
    );
    let d_fixed_txt = agent_code::format::diag_text(&d_fixed);
    assert!(
        d_fixed_txt.contains("LSP-only") && d_fixed_txt.contains("full cargo check"),
        "expected LSP-only caveat in diag_text: {d_fixed_txt}"
    );

    // 4. End-to-end piped MCP `serve_stdio` calling `code_refs` on struct field `factor`
    //    (proves `rg` never hangs reading MCP stdin!).
    let mcp_input = format!(
        "{}\n{}\n",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"code_refs","arguments":{"target":"factor","root":root.to_string_lossy()}}})
    );
    let mut mcp_out = Vec::new();
    mcp::serve_stdio(
        mcp_input.as_bytes(),
        &mut mcp_out,
        Some(root.clone()),
        LspMode::Direct,
        Duration::from_secs(45),
    )
    .expect("piped serve_stdio");
    let mcp_lines: Vec<Value> = String::from_utf8(mcp_out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(mcp_lines.len(), 2);
    assert_eq!(mcp_lines[1]["result"]["isError"], false);
    let body_text = mcp_lines[1]["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("");
    assert!(body_text.contains("src/worker.rs"), "{body_text}");
}
