//! The five deterministic code-intelligence lenses:
//! - [`inspect`] — 4-in-1 symbol view (definition + hover/type, AST structure & impls,
//!   callers & cross-crate references, live diagnostics, symbol-scoped git history)
//! - [`outline`] — progressive-disclosure file/directory skeleton (no function bodies)
//! - [`slice`]   — bounded body extraction for one symbol or explicit line range
//! - [`refs`]    — compiler-exact callers, references, and trait implementations
//! - [`diag`]    — structured, deduplicated compiler errors & warnings
//!
//! [`Session`] caches one open [`LspClient`] per workspace root so MCP servers
//! and multi-query callers reuse a single warm connection (and automatically
//! reconnect if a server exits).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;

use crate::ast::{self, OutlineItem};
use crate::diag::{self, CargoDiagOptions, Diagnostic};
use crate::git::{self, Commit};
use crate::handles;
use crate::lsp::{DocSymbol, LspClient, LspMode, WorkspaceSymbol};
use crate::workspace::{
    Target, find_root, is_ephemeral_tmp_root, parse_target, rel_path, resolve_existing_path,
};

/// Shared options for `agent-code` operations.
#[derive(Debug, Clone)]
pub struct Options {
    pub root: Option<PathBuf>,
    pub cwd: PathBuf,
    pub lsp: LspMode,
    pub timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            root: None,
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            lsp: LspMode::Auto,
            timeout: Duration::from_secs(30),
        }
    }
}

/// Reusable session holding a warm LSP client per workspace root.
pub struct Session {
    lsp_mode: LspMode,
    timeout: Duration,
    clients: HashMap<PathBuf, LspClient>,
}

impl Session {
    pub fn new(lsp_mode: LspMode, timeout: Duration) -> Self {
        Session {
            lsp_mode,
            timeout,
            clients: HashMap::new(),
        }
    }

    pub fn client(&mut self, root: &Path) -> Result<&mut LspClient> {
        let canon = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        if self.clients.get(&canon).is_some_and(LspClient::is_closed) {
            self.clients.remove(&canon);
        }
        if !self.clients.contains_key(&canon) {
            let c = LspClient::start(&canon, self.lsp_mode, self.timeout)?;
            self.clients.insert(canon.clone(), c);
        }
        Ok(self.clients.get_mut(&canon).expect("inserted"))
    }
}

/// Options for [`inspect`].
#[derive(Debug, Clone)]
pub struct InspectOptions {
    pub max_refs: usize,
    pub include_git: bool,
    pub include_diag: bool,
    pub git_limit: usize,
}

impl Default for InspectOptions {
    fn default() -> Self {
        InspectOptions {
            max_refs: 25,
            include_git: true,
            include_diag: true,
            git_limit: 3,
        }
    }
}

/// One resolved reference / caller / implementation site.
#[derive(Debug, Clone, Serialize)]
pub struct RefSite {
    pub path: String,
    pub abs_path: String,
    pub line: u32,
    pub col: u32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub caller: String,
    pub snippet: String,
}

/// Other candidate definitions when a bare symbol query matched more than one item.
#[derive(Debug, Clone, Serialize)]
pub struct CandidateMatch {
    pub name: String,
    pub kind: String,
    pub path: String,
    pub line: u32,
    pub handle: String,
}

/// Result of [`inspect`].
#[derive(Debug, Clone, Serialize)]
pub struct InspectResult {
    pub handle: String,
    pub project: String,
    pub backend: String,
    pub name: String,
    pub kind: String,
    pub path: String,
    pub abs_path: String,
    pub start_line: u32,
    pub end_line: u32,
    pub sel_line: u32,
    pub sel_col: u32,
    pub signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hover: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<OutlineItem>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub implementations: Vec<RefSite>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub callers: Vec<RefSite>,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub total_callers: usize,
    pub total_refs: usize,
    pub references: Vec<RefSite>,
    pub diagnostics: Vec<Diagnostic>,
    pub commits: Vec<Commit>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub other_candidates: Vec<CandidateMatch>,
    pub ms: u64,
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// One file's outline inside an [`OutlineResult`].
#[derive(Debug, Clone, Serialize)]
pub struct FileOutline {
    pub path: String,
    pub abs_path: String,
    pub handle: String,
    pub lines: usize,
    pub items: Vec<OutlineItem>,
}

/// Result of [`outline`].
#[derive(Debug, Clone, Serialize)]
pub struct OutlineResult {
    pub handle: String,
    pub project: String,
    pub backend: String,
    pub files: Vec<FileOutline>,
    pub total_files: usize,
    pub truncated: bool,
    pub ms: u64,
}

/// Result of [`slice`].
#[derive(Debug, Clone, Serialize)]
pub struct SliceResult {
    pub handle: String,
    pub sym_handle: Option<String>,
    pub project: String,
    pub path: String,
    pub abs_path: String,
    pub symbol: Option<String>,
    pub start_line: u32,
    pub end_line: u32,
    pub total_lines: usize,
    pub code: String,
    pub ms: u64,
}

/// Options for [`refs`].
#[derive(Debug, Clone)]
pub struct RefsOptions {
    pub callers_only: bool,
    pub impls_only: bool,
    pub include_declaration: bool,
    pub limit: usize,
}

impl Default for RefsOptions {
    fn default() -> Self {
        RefsOptions {
            callers_only: false,
            impls_only: false,
            include_declaration: false,
            limit: 60,
        }
    }
}

/// Result of [`refs`].
#[derive(Debug, Clone, Serialize)]
pub struct RefsResult {
    pub handle: String,
    pub project: String,
    pub backend: String,
    pub name: String,
    pub path: String,
    pub line: u32,
    pub total_refs: usize,
    pub callers: Vec<RefSite>,
    pub implementations: Vec<RefSite>,
    pub references: Vec<RefSite>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub other_candidates: Vec<CandidateMatch>,
    pub ms: u64,
}

/// Result of [`diag`].
#[derive(Debug, Clone, Serialize)]
pub struct DiagResult {
    pub handle: String,
    pub project: String,
    pub scope: String,
    pub backend: String,
    pub errors: usize,
    pub warnings: usize,
    pub diagnostics: Vec<Diagnostic>,
    pub ms: u64,
}

#[derive(Debug, Clone)]
struct ResolvedSymbol {
    path: PathBuf,
    sel_line: u32,
    sel_col: u32,
    start_line: u32,
    end_line: u32,
    name: String,
    kind: String,
    signature: String,
    members: Vec<OutlineItem>,
    others: Vec<CandidateMatch>,
}

/// Resolves the effective [`LspMode`] for `root`. In [`LspMode::Auto`],
/// ephemeral temporary roots automatically fall back to [`LspMode::Off`] (the
/// instant AST-only path) so `lspmux` / `rust-analyzer` is never cold-started
/// on scratch worktrees or temporary exports. Explicit [`LspMode::Direct`]
/// remains enabled everywhere.
fn effective_lsp_mode(mode: LspMode, root: &Path) -> LspMode {
    if mode == LspMode::Auto && is_ephemeral_tmp_root(root) {
        LspMode::Off
    } else {
        mode
    }
}

fn resolve_workspace_root(opts: &Options, path_hint: Option<&Path>) -> Result<PathBuf> {
    if let Some(r) = &opts.root {
        let expanded = expand_tilde_path(r);
        if !expanded.exists() {
            bail!("workspace root does not exist: {}", expanded.display());
        }
        return Ok(std::fs::canonicalize(&expanded).unwrap_or(expanded));
    }
    if let Some(p) = path_hint {
        return find_root(p);
    }
    find_root(&opts.cwd)
}

fn expand_tilde_path(p: &Path) -> PathBuf {
    if let Some(s) = p.to_str()
        && let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    p.to_path_buf()
}

/// Runs the 4-in-1 deterministic [`inspect`] lens on `target_raw`.
pub fn inspect(
    session: &mut Session,
    opts: &Options,
    target_raw: &str,
    iopts: &InspectOptions,
) -> Result<InspectResult> {
    let t0 = Instant::now();
    let prefer_root = opts.root.is_some();
    let probe_root = resolve_workspace_root(opts, None)?;
    let target = parse_target(target_raw, &opts.cwd, &probe_root, prefer_root)?;
    let root = match &target {
        Target::FileLine { path, .. }
        | Target::FileRange { path, .. }
        | Target::FileSymbol { path, .. } => resolve_workspace_root(opts, Some(path))?,
        Target::Symbol { .. } => probe_root,
    };
    let project = handles::project_name(&root);
    let lsp_mode = effective_lsp_mode(opts.lsp, &root);

    let (
        backend_name,
        mut resolved,
        hover,
        impls,
        callers,
        total_callers,
        total_refs,
        references,
        diagnostics,
    ) = if lsp_mode != LspMode::Off {
        let client = session.client(&root)?;
        let backend = client.backend().as_str().to_string();
        let mut res = resolve_symbol_lsp(client, &root, &project, &target)?;

        // Jump to canonical definition if the user pointed at a call-site.
        if matches!(target, Target::FileLine { .. })
            && let Ok(defs) = client.definitions(&res.path, res.sel_line, res.sel_col)
            && let Some(def) = defs.first()
            && (def.path != res.path || def.start_line != res.sel_line)
            && def.path.starts_with(&root)
        {
            let def_syms = client.document_symbols(&def.path).unwrap_or_default();
            let mut refreshed =
                enrich_from_doc_symbols(&def.path, def.start_line, def.start_col, &def_syms);
            refreshed.others = res.others;
            res = refreshed;
        }

        let hover = client
            .hover(&res.path, res.sel_line, res.sel_col)
            .ok()
            .flatten();
        let raw_impls = client
            .implementations(&res.path, res.sel_line, res.sel_col)
            .unwrap_or_default();
        let mut seen_impls = HashSet::new();
        let impls = raw_impls
            .into_iter()
            .filter(|l| !(l.path == res.path && l.start_line == res.sel_line))
            .filter(|l| seen_impls.insert((l.path.clone(), l.start_line)))
            .take(15)
            .map(|l| to_ref_site(&root, &l.path, l.start_line, l.start_col, String::new()))
            .collect::<Vec<_>>();

        let raw_calls = client
            .incoming_calls(&res.path, res.sel_line, res.sel_col)
            .unwrap_or_default();
        let total_callers = raw_calls.len();
        let callers = raw_calls
            .into_iter()
            .take(iopts.max_refs)
            .map(|c| to_ref_site(&root, &c.path, c.line, c.col, c.name))
            .collect::<Vec<_>>();

        let raw_refs = client
            .references(&res.path, res.sel_line, res.sel_col, false)
            .unwrap_or_default();
        let mut dedup_refs: Vec<crate::lsp::Location> = Vec::new();
        let mut seen_refs = HashSet::new();
        for r in raw_refs {
            if r.path == res.path && r.start_line == res.sel_line && r.start_col == res.sel_col {
                continue;
            }
            if seen_refs.insert((r.path.clone(), r.start_line, r.start_col)) {
                dedup_refs.push(r);
            }
        }
        let total_refs = dedup_refs.len();
        let references = dedup_refs
            .into_iter()
            .take(iopts.max_refs)
            .map(|l| to_ref_site(&root, &l.path, l.start_line, l.start_col, String::new()))
            .collect::<Vec<_>>();

        let diagnostics = if iopts.include_diag {
            let rel = rel_path(&root, &res.path);
            let raw = client.file_diagnostics(&res.path).unwrap_or_default();
            let mut d = diag::from_lsp_diagnostics(&rel, &raw, true);
            d.sort_by_key(|x| {
                let in_span = x.line >= res.start_line && x.line <= res.end_line;
                (!in_span, x.severity != "error", x.line)
            });
            d.truncate(10);
            d
        } else {
            Vec::new()
        };

        (
            backend,
            res,
            hover,
            impls,
            callers,
            total_callers,
            total_refs,
            references,
            diagnostics,
        )
    } else {
        let res = resolve_symbol_ast_only(&root, &target)?;
        (
            "ast-only".to_string(),
            res,
            None,
            Vec::new(),
            Vec::new(),
            0,
            0,
            Vec::new(),
            Vec::new(),
        )
    };

    if resolved.signature.is_empty() {
        resolved.signature =
            read_signature_at(&resolved.path, resolved.sel_line, resolved.end_line);
    }

    let rel = rel_path(&root, &resolved.path);
    let commits = if iopts.include_git {
        git::line_history(
            &root,
            &rel,
            resolved.start_line,
            resolved.end_line,
            iopts.git_limit,
        )
    } else {
        Vec::new()
    };

    let handle = handles::sym_handle(&project, &rel, &resolved.name, resolved.sel_line);
    Ok(InspectResult {
        handle,
        project,
        backend: backend_name,
        name: resolved.name,
        kind: resolved.kind,
        path: rel,
        abs_path: resolved.path.to_string_lossy().into_owned(),
        start_line: resolved.start_line,
        end_line: resolved.end_line,
        sel_line: resolved.sel_line,
        sel_col: resolved.sel_col,
        signature: resolved.signature,
        hover,
        members: resolved.members,
        implementations: impls,
        callers,
        total_callers,
        total_refs,
        references,
        diagnostics,
        commits,
        other_candidates: resolved.others,
        ms: t0.elapsed().as_millis() as u64,
    })
}

/// Runs [`outline`] on a file or directory (progressive disclosure, no bodies).
pub fn outline(
    session: &mut Session,
    opts: &Options,
    path_raw: &str,
    max_files: usize,
) -> Result<OutlineResult> {
    let t0 = Instant::now();
    let prefer_root = opts.root.is_some();
    let probe_root = resolve_workspace_root(opts, None)?;
    let (normalized_path, from_handle): (String, bool) = match handles::parse_handle(path_raw) {
        Some(handles::Handle::Outline { rel, .. }) => (rel, true),
        Some(handles::Handle::Sym { target, .. } | handles::Handle::Slice { target, .. }) => {
            (handles::target_file_part(&target).to_string(), true)
        }
        Some(handles::Handle::Diag { .. }) => {
            bail!("diag:// handle {path_raw:?} is for `agent code diag`, not `outline`")
        }
        None => (path_raw.to_string(), false),
    };
    let target_path = if normalized_path.trim().is_empty() || normalized_path == "." {
        if prefer_root || from_handle {
            probe_root.clone()
        } else {
            opts.cwd.clone()
        }
    } else {
        resolve_existing_path(
            &normalized_path,
            &opts.cwd,
            &probe_root,
            prefer_root || from_handle,
        )?
    };
    let root = resolve_workspace_root(opts, Some(&target_path))?;
    let project = handles::project_name(&root);
    let rel_target = rel_path(&root, &target_path);
    let handle = handles::outline_handle(&project, &rel_target);
    let lsp_mode = effective_lsp_mode(opts.lsp, &root);

    if target_path.is_file() {
        let lines = count_lines(&target_path);
        let (backend, items) = if lsp_mode != LspMode::Off
            && target_path.extension().and_then(|e| e.to_str()) == Some("rs")
            && let Ok(client) = session.client(&root)
            && let Ok(syms) = client.document_symbols(&target_path)
            && !syms.is_empty()
        {
            let b = client.backend().as_str().to_string();
            let src = std::fs::read_to_string(&target_path).unwrap_or_default();
            (b, doc_symbols_to_outline(&syms, &src))
        } else {
            let (b, items) = ast::outline_file_with_backend(&target_path)?;
            (b.to_string(), items)
        };
        let rel = rel_path(&root, &target_path);
        let file_handle = handles::outline_handle(&project, &rel);
        return Ok(OutlineResult {
            handle,
            project,
            backend,
            files: vec![FileOutline {
                path: rel,
                abs_path: target_path.to_string_lossy().into_owned(),
                handle: file_handle,
                lines,
                items,
            }],
            total_files: 1,
            truncated: false,
            ms: t0.elapsed().as_millis() as u64,
        });
    }

    let mut rs_files = Vec::new();
    collect_rust_files(&target_path, &mut rs_files);
    rs_files.sort();
    let cap = if max_files == 0 { 40 } else { max_files };
    let total_files = rs_files.len();
    let truncated = total_files > cap;
    rs_files.truncate(cap);

    let mut files = Vec::with_capacity(rs_files.len());
    let mut backend = "ast-grep";
    for f in rs_files {
        let lines = count_lines(&f);
        let (b, items) = ast::outline_file_with_backend(&f).unwrap_or(("fallback", Vec::new()));
        if b == "fallback" {
            backend = "fallback";
        }
        let rel = rel_path(&root, &f);
        let fh = handles::outline_handle(&project, &rel);
        files.push(FileOutline {
            path: rel,
            abs_path: f.to_string_lossy().into_owned(),
            handle: fh,
            lines,
            items,
        });
    }

    Ok(OutlineResult {
        handle,
        project,
        backend: backend.into(),
        files,
        total_files,
        truncated,
        ms: t0.elapsed().as_millis() as u64,
    })
}

/// Runs [`slice`] to read a single symbol's exact body or explicit line range.
pub fn slice(
    session: &mut Session,
    opts: &Options,
    target_raw: &str,
    context_lines: u32,
) -> Result<SliceResult> {
    let t0 = Instant::now();
    let prefer_root = opts.root.is_some();
    let probe_root = resolve_workspace_root(opts, None)?;
    let target = parse_target(target_raw, &opts.cwd, &probe_root, prefer_root)?;
    let root = match &target {
        Target::FileLine { path, .. }
        | Target::FileRange { path, .. }
        | Target::FileSymbol { path, .. } => resolve_workspace_root(opts, Some(path))?,
        Target::Symbol { .. } => probe_root,
    };
    let project = handles::project_name(&root);
    let lsp_mode = effective_lsp_mode(opts.lsp, &root);

    let requested_line = match &target {
        Target::FileLine { line, .. } => Some(*line),
        _ => None,
    };
    let (path, start, end, symbol_name) = match &target {
        Target::FileRange {
            path,
            start_line,
            end_line,
        } => (path.clone(), *start_line, *end_line, None),
        Target::FileSymbol { path, symbol } => {
            let items = ast::outline_file(path)?;
            if let Some(found) = ast::find_symbol_in_outline(&items, symbol) {
                (
                    path.clone(),
                    expand_leading_docs(path, found.start_line),
                    found.end_line,
                    Some(found.name.clone()),
                )
            } else if lsp_mode != LspMode::Off {
                let client = session.client(&root)?;
                let syms = client.document_symbols(path)?;
                let found = find_doc_symbol(&syms, symbol)
                    .ok_or_else(|| anyhow!("symbol {symbol:?} not found in {}", path.display()))?;
                (
                    path.clone(),
                    expand_leading_docs(path, found.start_line),
                    found.end_line,
                    Some(found.name.clone()),
                )
            } else {
                bail!("symbol {symbol:?} not found in {}", path.display());
            }
        }
        Target::FileLine { path, line, .. } => {
            let items = ast::outline_file(path)?;
            if let Some(found) = deepest_enclosing_outline(&items, *line) {
                (
                    path.clone(),
                    expand_leading_docs(path, found.start_line),
                    found.end_line,
                    Some(found.name.clone()),
                )
            } else {
                let s = line.saturating_sub(15).max(1);
                let e = line.saturating_add(25);
                (path.clone(), s, e, None)
            }
        }
        Target::Symbol { .. } => {
            if lsp_mode == LspMode::Off {
                bail!("bare symbol slice requires LSP (or specify file:symbol)");
            }
            let client = session.client(&root)?;
            let res = resolve_symbol_lsp(client, &root, &project, &target)?;
            (
                res.path.clone(),
                expand_leading_docs(&res.path, res.start_line),
                res.end_line,
                Some(res.name),
            )
        }
    };

    let text =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    let all_lines: Vec<&str> = text.lines().collect();
    let total_lines = all_lines.len();
    if total_lines == 0 {
        bail!("file is empty: {}", path.display());
    }
    if let Some(rl) = requested_line
        && (rl == 0 || (rl as usize) > total_lines)
    {
        bail!(
            "line {rl} is out of bounds for {} ({total_lines} lines)",
            rel_path(&root, &path)
        );
    }
    if start == 0 || (start as usize) > total_lines {
        bail!(
            "line {start} is out of bounds for {} ({total_lines} lines)",
            rel_path(&root, &path)
        );
    }
    let s = start.saturating_sub(context_lines).max(1);
    let e = end
        .saturating_add(context_lines)
        .min(total_lines as u32)
        .max(s);
    let code = all_lines[(s - 1) as usize..e as usize].join("\n");
    let rel = rel_path(&root, &path);
    let handle = handles::slice_handle(&project, &rel, s, e);
    let sym_handle = symbol_name
        .as_deref()
        .map(|n| handles::sym_handle(&project, &rel, n, start));

    Ok(SliceResult {
        handle,
        sym_handle,
        project,
        path: rel,
        abs_path: path.to_string_lossy().into_owned(),
        symbol: symbol_name,
        start_line: s,
        end_line: e,
        total_lines,
        code,
        ms: t0.elapsed().as_millis() as u64,
    })
}

/// Runs [`refs`] — compiler-exact callers, references, and trait implementations.
pub fn refs(
    session: &mut Session,
    opts: &Options,
    target_raw: &str,
    ropts: &RefsOptions,
) -> Result<RefsResult> {
    let t0 = Instant::now();
    if opts.lsp == LspMode::Off {
        bail!("`agent code refs` requires LSP (`rust-analyzer` / `lspmux`)");
    }
    let prefer_root = opts.root.is_some();
    let probe_root = resolve_workspace_root(opts, None)?;
    let target = parse_target(target_raw, &opts.cwd, &probe_root, prefer_root)?;
    let root = match &target {
        Target::FileLine { path, .. }
        | Target::FileRange { path, .. }
        | Target::FileSymbol { path, .. } => resolve_workspace_root(opts, Some(path))?,
        Target::Symbol { .. } => probe_root,
    };
    let project = handles::project_name(&root);
    let client = session.client(&root)?;
    let backend = client.backend().as_str().to_string();
    let res = resolve_symbol_lsp(client, &root, &project, &target)?;

    // When neither filter flag is set, return all three sections; when one or
    // both are set, return the union of requested sections.
    let all_sections = !ropts.callers_only && !ropts.impls_only;
    let want_callers = all_sections || ropts.callers_only;
    let want_impls = all_sections || ropts.impls_only;
    let want_refs = all_sections;

    let callers = if want_callers {
        client
            .incoming_calls(&res.path, res.sel_line, res.sel_col)
            .unwrap_or_default()
            .into_iter()
            .take(ropts.limit)
            .map(|c| to_ref_site(&root, &c.path, c.line, c.col, c.name))
            .collect()
    } else {
        Vec::new()
    };

    let implementations = if want_impls {
        let mut seen_impls = HashSet::new();
        client
            .implementations(&res.path, res.sel_line, res.sel_col)
            .unwrap_or_default()
            .into_iter()
            .filter(|l| !(l.path == res.path && l.start_line == res.sel_line))
            .filter(|l| seen_impls.insert((l.path.clone(), l.start_line)))
            .take(ropts.limit)
            .map(|l| to_ref_site(&root, &l.path, l.start_line, l.start_col, String::new()))
            .collect()
    } else {
        Vec::new()
    };

    let (total_refs, references) = if want_refs {
        let raw = client
            .references(
                &res.path,
                res.sel_line,
                res.sel_col,
                ropts.include_declaration,
            )
            .unwrap_or_default();
        let mut seen = HashSet::new();
        let mut uniq = Vec::new();
        for r in raw {
            if !ropts.include_declaration
                && r.path == res.path
                && r.start_line == res.sel_line
                && r.start_col == res.sel_col
            {
                continue;
            }
            if seen.insert((r.path.clone(), r.start_line, r.start_col)) {
                uniq.push(r);
            }
        }
        let total = uniq.len();
        let limited = uniq
            .into_iter()
            .take(ropts.limit)
            .map(|l| to_ref_site(&root, &l.path, l.start_line, l.start_col, String::new()))
            .collect();
        (total, limited)
    } else {
        (0, Vec::new())
    };

    let rel = rel_path(&root, &res.path);
    let handle = handles::sym_handle(&project, &rel, &res.name, res.sel_line);
    Ok(RefsResult {
        handle,
        project,
        backend,
        name: res.name,
        path: rel,
        line: res.sel_line,
        total_refs,
        callers,
        implementations,
        references,
        other_candidates: res.others,
        ms: t0.elapsed().as_millis() as u64,
    })
}

/// Runs [`diag`] — structured compiler diagnostics via `cargo check --message-format=json`
/// (or LSP pull diagnostics when targeting a single file with `--lsp`).
pub fn diag(
    session: &mut Session,
    opts: &Options,
    path_raw: Option<&str>,
    package: Option<&str>,
    all_targets: bool,
    include_warnings: bool,
    prefer_lsp_file: bool,
) -> Result<DiagResult> {
    let t0 = Instant::now();
    let prefer_root = opts.root.is_some();
    let probe_root = resolve_workspace_root(opts, None)?;
    let mut effective_pkg: Option<String> = package.filter(|s| !s.is_empty()).map(String::from);
    let target_path = match path_raw.filter(|s| !s.is_empty()) {
        Some(raw) => match handles::parse_handle(raw) {
            Some(handles::Handle::Diag { scope, .. }) => {
                if scope.is_empty() {
                    None
                } else {
                    // Handles always carry workspace-root-relative paths; only
                    // check `probe_root` so a same-named dir in `cwd` never shadows
                    // a Cargo package name like `diag://proj/agent-code`.
                    let candidate = probe_root.join(&scope);
                    if candidate.exists() {
                        Some(std::fs::canonicalize(&candidate).unwrap_or(candidate))
                    } else if scope.contains('/') {
                        bail!("path {scope:?} not found under {}", probe_root.display());
                    } else if prefer_lsp_file {
                        bail!(
                            "diag:// scope {scope:?} is a package, not a file (omit --lsp to check Cargo package)"
                        );
                    } else if let Some(pkg) = &effective_pkg {
                        bail!("conflicting package scopes: -p {pkg:?} and diag:// scope {scope:?}");
                    } else {
                        effective_pkg = Some(scope);
                        None
                    }
                }
            }
            Some(handles::Handle::Outline { rel, .. }) => {
                if rel.is_empty() {
                    None
                } else {
                    Some(resolve_existing_path(&rel, &opts.cwd, &probe_root, true)?)
                }
            }
            Some(handles::Handle::Sym { target, .. } | handles::Handle::Slice { target, .. }) => {
                let file = handles::target_file_part(&target);
                Some(resolve_existing_path(file, &opts.cwd, &probe_root, true)?)
            }
            None => Some(resolve_existing_path(
                raw,
                &opts.cwd,
                &probe_root,
                prefer_root,
            )?),
        },
        None => None,
    };
    let root = resolve_workspace_root(opts, target_path.as_deref())?;
    let project = handles::project_name(&root);

    let filter_rel = target_path.as_ref().map(|p| rel_path(&root, p));
    let scope = effective_pkg
        .clone()
        .or_else(|| filter_rel.clone())
        .unwrap_or_default();
    let handle = handles::diag_handle(&project, &scope);

    if prefer_lsp_file {
        if opts.lsp == LspMode::Off {
            bail!("--lsp diagnostics require LSP to be enabled");
        }
        let Some(p) = target_path.as_deref() else {
            bail!("--lsp requires a file path (e.g. `agent code diag src/lib.rs --lsp`)");
        };
        if !p.is_file() {
            bail!(
                "--lsp diagnostics require a single file, not directory {}",
                p.display()
            );
        }
        let client = session.client(&root)?;
        let backend = client.backend().as_str().to_string();
        let rel = rel_path(&root, p);
        let raw = client.file_diagnostics(p)?;
        let diags = diag::from_lsp_diagnostics(&rel, &raw, include_warnings);
        let errors = diags.iter().filter(|d| d.severity == "error").count();
        let warnings = diags.iter().filter(|d| d.severity == "warning").count();
        return Ok(DiagResult {
            handle,
            project,
            scope,
            backend,
            errors,
            warnings,
            diagnostics: diags,
            ms: t0.elapsed().as_millis() as u64,
        });
    }

    let inferred_pkg = if effective_pkg.is_some() {
        effective_pkg
    } else {
        target_path
            .as_deref()
            .and_then(|p| nearest_package_name(p, &root))
    };

    let diags = diag::cargo_check(
        &root,
        &CargoDiagOptions {
            package: inferred_pkg,
            all_targets,
            include_warnings,
            filter_rel,
        },
    )?;
    let errors = diags.iter().filter(|d| d.severity == "error").count();
    let warnings = diags.iter().filter(|d| d.severity == "warning").count();
    Ok(DiagResult {
        handle,
        project,
        scope,
        backend: "cargo".into(),
        errors,
        warnings,
        diagnostics: diags,
        ms: t0.elapsed().as_millis() as u64,
    })
}

// ---------------------------------------------------------------------------
// Resolution helpers

fn resolve_symbol_lsp(
    client: &mut LspClient,
    root: &Path,
    project: &str,
    target: &Target,
) -> Result<ResolvedSymbol> {
    match target {
        Target::FileLine { path, line, col } => {
            let syms = client.document_symbols(path).unwrap_or_default();
            let chosen_col = col.unwrap_or_else(|| pick_col_on_line(path, *line, &syms));
            Ok(enrich_from_doc_symbols(path, *line, chosen_col, &syms))
        }
        Target::FileRange {
            path,
            start_line,
            end_line,
        } => {
            let syms = client.document_symbols(path).unwrap_or_default();
            if let Some(found) = first_doc_symbol_in_range(&syms, *start_line, *end_line) {
                return Ok(resolved_from_doc_symbol(path, found));
            }
            let code_line = first_code_line_in_range(path, *start_line, *end_line);
            let chosen_col = pick_col_on_line(path, code_line, &syms);
            Ok(enrich_from_doc_symbols(path, code_line, chosen_col, &syms))
        }
        Target::FileSymbol { path, symbol } => {
            let syms = client.document_symbols(path).unwrap_or_default();
            if let Some(found) = find_doc_symbol(&syms, symbol) {
                return Ok(resolved_from_doc_symbol(path, found));
            }
            let items = ast::outline_file(path)?;
            if let Some(found) = ast::find_symbol_in_outline(&items, symbol) {
                return Ok(enrich_from_doc_symbols(
                    path,
                    found.sel_line,
                    found.sel_col,
                    &syms,
                ));
            }
            bail!("symbol {symbol:?} not found in {}", path.display())
        }
        Target::Symbol { query } => resolve_workspace_symbol(client, root, project, query),
    }
}

fn query_workspace_symbols_all(client: &LspClient, name: &str) -> Result<Vec<WorkspaceSymbol>> {
    // In rust-analyzer, a trailing `#` expands `workspace/symbol` from types
    // only to all symbols (functions, methods, consts, statics, modules).
    let mut hits = client
        .workspace_symbols(&format!("{name}#"))
        .unwrap_or_default();
    if hits.is_empty() {
        hits = client.workspace_symbols(name)?;
    }
    Ok(hits)
}

fn resolve_workspace_symbol(
    client: &mut LspClient,
    root: &Path,
    project: &str,
    query: &str,
) -> Result<ResolvedSymbol> {
    // Support `Container::member` (e.g. `Fingerprint::key`, `PanelConnState::Lost`,
    // `pg::search::apply_rerank`).
    if let Some((container, member)) = query.rsplit_once("::") {
        let leaf = member.trim();
        let parent_hint = container.rsplit("::").next().unwrap_or(container).trim();

        // 1. Resolve `Container` first and look ONLY for `Container::member`
        //    inside its file's documentSymbol hierarchy (never fall back to an
        //    unrelated type's identically named method in the same file!).
        if !parent_hint.is_empty() {
            let parent_hits = query_workspace_symbols_all(client, parent_hint)?;
            let parent_ranked = rank_workspace_symbols(parent_hits, root, parent_hint, None);
            let mut visited_files = HashSet::new();
            for p in parent_ranked.into_iter().take(6) {
                if !visited_files.insert(p.location.path.clone()) {
                    continue;
                }
                let syms = client
                    .document_symbols(&p.location.path)
                    .unwrap_or_default();
                if let Some(found) = find_doc_symbol(&syms, &format!("{parent_hint}::{leaf}")) {
                    let mut res = resolved_from_doc_symbol(&p.location.path, found);
                    if !res.name.contains("::") {
                        res.name = format!("{parent_hint}::{}", res.name);
                    }
                    return Ok(res);
                }
                // If `p` is a module file (`search.rs` or `search/mod.rs` for
                // `search::apply_rerank`), top-level symbols belong to it.
                if file_matches_module(&p.location.path, parent_hint)
                    && let Some(found) = syms.iter().find(|s| s.name == leaf)
                {
                    let mut res = resolved_from_doc_symbol(&p.location.path, found);
                    if !res.name.contains("::") {
                        res.name = format!("{parent_hint}::{}", res.name);
                    }
                    return Ok(res);
                }
            }
        }

        // 2. Search all workspace symbols for `leaf` that actually belong to
        //    `parent_hint` (exact containerName or file-path match).
        let hits = query_workspace_symbols_all(client, leaf)?;
        let mut ranked = rank_workspace_symbols(hits, root, leaf, Some(parent_hint));
        ranked.retain(|h| matches_container(h, parent_hint));
        if !ranked.is_empty() {
            let top = ranked.remove(0);
            let syms = client
                .document_symbols(&top.location.path)
                .unwrap_or_default();
            let mut res = enrich_from_doc_symbols(
                &top.location.path,
                top.location.start_line,
                top.location.start_col,
                &syms,
            );
            if !parent_hint.is_empty() && !res.name.contains("::") {
                res.name = format!("{parent_hint}::{}", res.name);
            }
            res.others = to_candidates(root, project, ranked);
            return Ok(res);
        }

        // 3. Fallback via rg declaration search (handles enum variants / fields /
        //    impls defined in a separate file from the type), strictly verifying
        //    that the matched declaration belongs to `parent_hint`.
        let mut checked_files = HashSet::new();
        for (path, _line, _col) in rg_find_declarations(root, leaf, Some(parent_hint))
            .into_iter()
            .take(12)
        {
            if !checked_files.insert(path.clone()) {
                continue;
            }
            let syms = client.document_symbols(&path).unwrap_or_default();
            if let Some(found) = find_doc_symbol(&syms, &format!("{parent_hint}::{leaf}")) {
                let mut res = resolved_from_doc_symbol(&path, found);
                if !parent_hint.is_empty() && !res.name.contains("::") {
                    res.name = format!("{parent_hint}::{}", res.name);
                }
                return Ok(res);
            }
            if file_matches_module(&path, parent_hint)
                && let Some(found) = syms.iter().find(|s| s.name == leaf)
            {
                let mut res = resolved_from_doc_symbol(&path, found);
                if !parent_hint.is_empty() && !res.name.contains("::") {
                    res.name = format!("{parent_hint}::{}", res.name);
                }
                return Ok(res);
            }
        }

        bail!(
            "no symbol matching {query:?} found in workspace {}",
            root.display()
        );
    }

    let hits = query_workspace_symbols_all(client, query)?;
    let mut ranked = rank_workspace_symbols(hits, root, query, None);

    let has_exact = ranked
        .first()
        .is_some_and(|h| h.name == query || h.name.eq_ignore_ascii_case(query));
    if !has_exact
        && let Some((path, line, col)) = rg_find_declarations(root, query, None).into_iter().next()
    {
        let syms = client.document_symbols(&path).unwrap_or_default();
        let mut res = enrich_from_doc_symbols(&path, line, col, &syms);
        if res.name.is_empty() {
            res.name = query.to_string();
        }
        res.others = to_candidates(root, project, ranked);
        return Ok(res);
    }

    if ranked.is_empty() {
        bail!(
            "no symbol matching {query:?} found in workspace {}",
            root.display()
        );
    }
    let top = ranked.remove(0);
    let syms = client
        .document_symbols(&top.location.path)
        .unwrap_or_default();
    let mut res = enrich_from_doc_symbols(
        &top.location.path,
        top.location.start_line,
        top.location.start_col,
        &syms,
    );
    if res.name.is_empty() {
        res.name = top.name;
        res.kind = top.kind;
    }
    let q_lower = query.to_ascii_lowercase();
    ranked.retain(|h| {
        let nl = h.name.to_ascii_lowercase();
        nl == q_lower || nl.starts_with(&q_lower)
    });
    res.others = to_candidates(root, project, ranked);
    Ok(res)
}

fn file_matches_module(path: &Path, module_hint: &str) -> bool {
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    if stem == module_hint {
        return true;
    }
    if stem == "mod" {
        let parent = path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("");
        if parent == module_hint {
            return true;
        }
    }
    false
}

fn matches_container(h: &WorkspaceSymbol, parent_hint: &str) -> bool {
    if parent_hint.is_empty() {
        return true;
    }
    if !h.container.is_empty() {
        if ast::container_matches_word(&h.container, parent_hint) {
            return true;
        }
        let ch = parent_hint.to_ascii_lowercase();
        let hc = h.container.to_ascii_lowercase();
        return hc == ch || hc.ends_with(&format!("::{ch}"));
    }
    file_matches_module(&h.location.path, parent_hint)
}

/// Fast deterministic `rg` fallback for declarations that `workspace/symbol`
/// omits (struct fields like `flat_depth`, enum variants, re-exported items).
fn rg_find_declarations(
    root: &Path,
    name: &str,
    container_hint: Option<&str>,
) -> Vec<(PathBuf, u32, u32)> {
    let esc = regex::escape(name);
    let pat = format!(
        r"(?:\b(?:pub(?:\([^)]*\))?\s+)?(?:async\s+|unsafe\s+|const\s+)?(?:fn|struct|enum|trait|type|const|static|mod)\s+{esc}\b|\b(?:pub(?:\([^)]*\))?\s+)?{esc}\s*:|\b{esc}\s*(?:\{{|\(|,|\s*=))"
    );
    let Ok(out) = Command::new("rg")
        .current_dir(root)
        .stdin(Stdio::null())
        .args([
            "--no-config",
            "--color=never",
            "--with-filename",
            "--no-heading",
            "--line-number",
            "--column",
            "--glob",
            "*.rs",
            "--glob",
            "!target/**",
            "--glob",
            "!vendor/**",
            "-e",
            &pat,
            "--",
            ".",
        ])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut hits: Vec<(i32, PathBuf, u32, u32)> = Vec::new();
    let hint_lower = container_hint.map(|s| s.to_ascii_lowercase());
    for line in stdout.lines() {
        let mut parts = line.splitn(4, ':');
        let (Some(raw_rel), Some(ln_s), Some(_col_s), Some(text)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let rel = raw_rel.strip_prefix("./").unwrap_or(raw_rel);
        let Ok(ln) = ln_s.parse::<u32>() else {
            continue;
        };
        let trimmed = text.trim();
        if trimmed.starts_with("//") || trimmed.starts_with('*') {
            continue;
        }
        let Some(col0) = find_whole_word(text, name) else {
            continue;
        };
        let mut score = 0i32;
        if trimmed.contains(&format!("fn {name}"))
            || trimmed.contains(&format!("struct {name}"))
            || trimmed.contains(&format!("enum {name}"))
            || trimmed.contains(&format!("trait {name}"))
            || trimmed.contains(&format!("type {name}"))
            || trimmed.contains(&format!("const {name}"))
        {
            score += 80;
        } else if trimmed.starts_with("pub ") || trimmed.starts_with("pub(") {
            score += 60;
        } else if trimmed.starts_with(&format!("{name}:")) {
            score += 30;
        } else {
            score += 10;
        }
        if !rel.contains("/tests/") && !rel.ends_with("_test.rs") {
            score += 20;
        }
        if let Some(hl) = &hint_lower
            && rel.to_ascii_lowercase().contains(hl)
        {
            score += 50;
        }
        let abs = std::fs::canonicalize(root.join(rel)).unwrap_or_else(|_| root.join(rel));
        hits.push((score, abs, ln, col0 as u32 + 1));
    }
    hits.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut seen = HashSet::new();
    hits.into_iter()
        .filter(|(_, p, l, _)| seen.insert((p.clone(), *l)))
        .map(|(_, p, l, c)| (p, l, c))
        .collect()
}

fn find_whole_word(haystack: &str, needle: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(idx) = haystack[from..].find(needle) {
        let start = from + idx;
        let end = start + needle.len();
        let before = haystack[..start].chars().next_back();
        let after = haystack[end..].chars().next();
        let ok = |c: Option<char>| c.is_none_or(|ch| !(ch.is_alphanumeric() || ch == '_'));
        if ok(before) && ok(after) {
            return Some(haystack[..start].chars().count());
        }
        from = end;
    }
    None
}

fn rank_workspace_symbols(
    hits: Vec<WorkspaceSymbol>,
    root: &Path,
    leaf: &str,
    container_hint: Option<&str>,
) -> Vec<WorkspaceSymbol> {
    let leaf_lower = leaf.to_ascii_lowercase();
    let container_lower = container_hint.map(|s| s.to_ascii_lowercase());
    let mut scored: Vec<(i32, WorkspaceSymbol)> = hits
        .into_iter()
        .filter(|h| h.location.path.starts_with(root))
        .filter_map(|h| {
            let nl = h.name.to_ascii_lowercase();
            let base = if h.name == leaf {
                100
            } else if nl == leaf_lower {
                80
            } else if nl.starts_with(&leaf_lower) {
                45
            } else if nl.contains(&leaf_lower) {
                25
            } else {
                return None;
            };
            let mut s = base;
            if let Some(ch) = &container_lower {
                let hc = h.container.to_ascii_lowercase();
                let rel = rel_path(root, &h.location.path).to_ascii_lowercase();
                if hc == *ch || hc.ends_with(&format!("::{ch}")) || hc.contains(ch) {
                    s += 80;
                } else if rel.contains(ch) {
                    s += 30;
                }
            }
            let rel = rel_path(root, &h.location.path);
            if !rel.contains("/tests/") && !rel.ends_with("_test.rs") {
                s += 15;
            }
            if matches!(
                h.kind.as_str(),
                "struct" | "enum" | "trait" | "fn" | "method" | "type_param" | "const"
            ) {
                s += 10;
            }
            Some((s, h))
        })
        .collect();
    scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.location.path.cmp(&b.1.location.path))
            .then_with(|| a.1.location.start_line.cmp(&b.1.location.start_line))
    });
    let mut seen = HashSet::new();
    scored
        .into_iter()
        .map(|(_, h)| h)
        .filter(|h| {
            seen.insert((
                h.location.path.clone(),
                h.location.start_line,
                h.name.clone(),
            ))
        })
        .collect()
}

fn to_candidates(root: &Path, project: &str, rest: Vec<WorkspaceSymbol>) -> Vec<CandidateMatch> {
    rest.into_iter()
        .take(5)
        .map(|h| {
            let rel = rel_path(root, &h.location.path);
            let display = if h.container.is_empty() {
                h.name
            } else {
                format!("{}::{}", h.container, h.name)
            };
            let handle = handles::sym_handle(project, &rel, &display, h.location.start_line);
            CandidateMatch {
                name: display,
                kind: h.kind,
                path: rel,
                line: h.location.start_line,
                handle,
            }
        })
        .collect()
}

fn resolve_symbol_ast_only(root: &Path, target: &Target) -> Result<ResolvedSymbol> {
    let (path, line, col, cached_items) = match target {
        Target::FileLine { path, line, col } => (path, *line, *col, None),
        Target::FileRange {
            path,
            start_line,
            end_line,
        } => {
            let items = ast::outline_file(path)?;
            if let Some(found) = first_outline_item_in_range(&items, *start_line, *end_line) {
                return Ok(ResolvedSymbol {
                    path: path.clone(),
                    sel_line: found.sel_line,
                    sel_col: found.sel_col,
                    start_line: found.start_line,
                    end_line: found.end_line,
                    name: found.name.clone(),
                    kind: found.kind.clone(),
                    signature: found.signature.clone(),
                    members: found.children.clone(),
                    others: Vec::new(),
                });
            }
            let code_line = first_code_line_in_range(path, *start_line, *end_line);
            let chosen_col = pick_col_on_line(path, code_line, &[]);
            (path, code_line, Some(chosen_col), Some(items))
        }
        Target::FileSymbol { path, symbol } => {
            let items = ast::outline_file(path)?;
            let found = ast::find_symbol_in_outline(&items, symbol)
                .ok_or_else(|| anyhow!("symbol {symbol:?} not found in {}", path.display()))?;
            return Ok(ResolvedSymbol {
                path: path.clone(),
                sel_line: found.sel_line,
                sel_col: found.sel_col,
                start_line: found.start_line,
                end_line: found.end_line,
                name: found.name.clone(),
                kind: found.kind.clone(),
                signature: found.signature.clone(),
                members: found.children.clone(),
                others: Vec::new(),
            });
        }
        Target::Symbol { query } => {
            bail!(
                "workspace symbol lookup for {query:?} requires LSP (or pass file:symbol; root {})",
                root.display()
            )
        }
    };
    let items = match cached_items {
        Some(v) => v,
        None => ast::outline_file(path)?,
    };
    if let Some(found) = deepest_enclosing_outline(&items, line)
        && found.sel_line == line
    {
        return Ok(ResolvedSymbol {
            path: path.clone(),
            sel_line: found.sel_line,
            sel_col: found.sel_col,
            start_line: found.start_line,
            end_line: found.end_line,
            name: found.name.clone(),
            kind: found.kind.clone(),
            signature: found.signature.clone(),
            members: found.children.clone(),
            others: Vec::new(),
        });
    }
    let c = col.unwrap_or(1);
    Ok(ResolvedSymbol {
        path: path.clone(),
        sel_line: line,
        sel_col: c,
        start_line: line,
        end_line: line,
        name: read_ident_at(path, line, c),
        kind: "symbol".into(),
        signature: read_line_trimmed(path, line),
        members: Vec::new(),
        others: Vec::new(),
    })
}

fn enrich_from_doc_symbols(path: &Path, line: u32, col: u32, syms: &[DocSymbol]) -> ResolvedSymbol {
    // Only bind full symbol span/members when `line` is the symbol's own
    // declaration line; inspecting an arbitrary call/type inside a body keeps
    // its own line span and identifier instead of mixing in the enclosing fn.
    if let Some(found) = deepest_doc_symbol_at_line(syms, line)
        && found.sel_line == line
    {
        return resolved_from_doc_symbol(path, found);
    }
    ResolvedSymbol {
        path: path.to_path_buf(),
        sel_line: line,
        sel_col: col,
        start_line: line,
        end_line: line,
        name: read_ident_at(path, line, col),
        kind: "symbol".into(),
        signature: read_line_trimmed(path, line),
        members: Vec::new(),
        others: Vec::new(),
    }
}

fn resolved_from_doc_symbol(path: &Path, s: &DocSymbol) -> ResolvedSymbol {
    let src = std::fs::read_to_string(path).unwrap_or_default();
    let members = doc_symbols_to_outline(&s.children, &src);
    let sig = if !s.detail.is_empty() && s.detail.contains(&s.name) {
        s.detail.clone()
    } else {
        read_signature_at(path, s.sel_line, s.end_line)
    };
    ResolvedSymbol {
        path: path.to_path_buf(),
        sel_line: s.sel_line,
        sel_col: s.sel_col,
        start_line: s.start_line,
        end_line: s.end_line,
        name: s.name.clone(),
        kind: s.kind.clone(),
        signature: sig,
        members,
        others: Vec::new(),
    }
}

fn find_doc_symbol<'a>(syms: &'a [DocSymbol], query: &str) -> Option<&'a DocSymbol> {
    if let Some((container, member)) = query.rsplit_once("::") {
        let parent = container.rsplit("::").next().unwrap_or(container);
        return find_doc_member(syms, parent, member, true)
            .or_else(|| find_doc_member(syms, parent, member, false));
    }
    find_doc_name(syms, query, true).or_else(|| find_doc_name(syms, query, false))
}

fn find_doc_member<'a>(
    syms: &'a [DocSymbol],
    container: &str,
    member: &str,
    case_sensitive: bool,
) -> Option<&'a DocSymbol> {
    for s in syms {
        let matches_container = ast::container_matches_word(&s.name, container)
            || ast::container_matches_word(&s.detail, container);
        if matches_container && let Some(found) = find_doc_name(&s.children, member, case_sensitive)
        {
            return Some(found);
        }
        if let Some(found) = find_doc_member(&s.children, container, member, case_sensitive) {
            return Some(found);
        }
    }
    None
}

fn find_doc_name<'a>(
    syms: &'a [DocSymbol],
    query: &str,
    case_sensitive: bool,
) -> Option<&'a DocSymbol> {
    for s in syms {
        let matched = if case_sensitive {
            s.name == query
        } else {
            s.name.eq_ignore_ascii_case(query)
        };
        if matched {
            return Some(s);
        }
        if let Some(found) = find_doc_name(&s.children, query, case_sensitive) {
            return Some(found);
        }
    }
    None
}

fn deepest_doc_symbol_at_line(syms: &[DocSymbol], line: u32) -> Option<&DocSymbol> {
    for s in syms {
        if s.sel_line == line {
            return Some(s);
        }
        if let Some(child) = deepest_doc_symbol_at_line(&s.children, line)
            && child.sel_line == line
        {
            return Some(child);
        }
    }
    for s in syms {
        if line >= s.start_line && line <= s.end_line {
            if let Some(child) = deepest_doc_symbol_at_line(&s.children, line) {
                return Some(child);
            }
            return Some(s);
        }
    }
    None
}

fn deepest_enclosing_outline(items: &[OutlineItem], line: u32) -> Option<&OutlineItem> {
    for item in items {
        if line >= item.start_line && line <= item.end_line {
            if let Some(child) = deepest_enclosing_outline(&item.children, line) {
                return Some(child);
            }
            return Some(item);
        }
    }
    None
}

fn doc_symbols_to_outline(syms: &[DocSymbol], src: &str) -> Vec<OutlineItem> {
    let lines: Vec<&str> = src.lines().collect();
    syms.iter()
        .map(|s| {
            let sig = if !s.detail.is_empty() && s.detail.contains(&s.name) {
                s.detail.clone()
            } else {
                extract_sig_from_lines(&lines, s.sel_line, s.end_line)
            };
            OutlineItem {
                kind: s.kind.clone(),
                name: s.name.clone(),
                signature: sig,
                start_line: s.start_line,
                end_line: s.end_line,
                sel_line: s.sel_line,
                sel_col: s.sel_col,
                children: doc_symbols_to_outline(&s.children, src),
            }
        })
        .collect()
}

fn extract_sig_from_lines(lines: &[&str], sel_line: u32, end_line: u32) -> String {
    if sel_line == 0 || (sel_line as usize) > lines.len() {
        return String::new();
    }
    let start = (sel_line - 1) as usize;
    let end = (end_line as usize).min(lines.len()).min(start + 8);
    let snippet = lines[start..end].join("\n");
    ast::extract_signature(&snippet)
}

fn read_signature_at(path: &Path, sel_line: u32, end_line: u32) -> String {
    let Ok(src) = std::fs::read_to_string(path) else {
        return String::new();
    };
    let lines: Vec<&str> = src.lines().collect();
    extract_sig_from_lines(&lines, sel_line, end_line)
}

fn first_doc_symbol_in_range(
    syms: &[DocSymbol],
    start_line: u32,
    end_line: u32,
) -> Option<&DocSymbol> {
    let mut best: Option<&DocSymbol> = None;
    for s in syms {
        if s.sel_line >= start_line && s.sel_line <= end_line {
            if best.is_none_or(|b| s.sel_line < b.sel_line) {
                best = Some(s);
            }
        } else if s.start_line <= end_line
            && s.end_line >= start_line
            && let Some(child) = first_doc_symbol_in_range(&s.children, start_line, end_line)
            && best.is_none_or(|b| child.sel_line < b.sel_line)
        {
            best = Some(child);
        }
    }
    best
}

fn first_outline_item_in_range(
    items: &[OutlineItem],
    start_line: u32,
    end_line: u32,
) -> Option<&OutlineItem> {
    let mut best: Option<&OutlineItem> = None;
    for it in items {
        if it.sel_line >= start_line && it.sel_line <= end_line {
            if best.is_none_or(|b| it.sel_line < b.sel_line) {
                best = Some(it);
            }
        } else if it.start_line <= end_line
            && it.end_line >= start_line
            && let Some(child) = first_outline_item_in_range(&it.children, start_line, end_line)
            && best.is_none_or(|b| child.sel_line < b.sel_line)
        {
            best = Some(child);
        }
    }
    best
}

fn first_code_line_in_range(path: &Path, start_line: u32, end_line: u32) -> u32 {
    let Ok(src) = std::fs::read_to_string(path) else {
        return start_line;
    };
    let lines: Vec<&str> = src.lines().collect();
    for ln in start_line..=end_line {
        let Some(l) = lines.get(ln.saturating_sub(1) as usize) else {
            break;
        };
        let t = l.trim();
        if t.is_empty()
            || t.starts_with("//")
            || t.starts_with("/*")
            || t.starts_with('*')
            || t.starts_with("#[")
            || t.starts_with("#![")
        {
            continue;
        }
        return ln;
    }
    start_line
}

fn strip_line_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_str = false;
    let mut i = 0;
    while i < bytes.len() {
        if in_str {
            if bytes[i] == b'\\' {
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                in_str = false;
            }
            i += 1;
        } else if bytes[i] == b'"' {
            in_str = true;
            i += 1;
        } else if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            return &line[..i];
        } else {
            i += 1;
        }
    }
    line
}

fn pick_col_on_line(path: &Path, line: u32, syms: &[DocSymbol]) -> u32 {
    if let Some(s) = deepest_doc_symbol_at_line(syms, line)
        && s.sel_line == line
    {
        return s.sel_col;
    }
    let Ok(src) = std::fs::read_to_string(path) else {
        return 1;
    };
    let Some(l) = src.lines().nth(line.saturating_sub(1) as usize) else {
        return 1;
    };
    let trimmed = l.trim();
    if trimmed.starts_with("//")
        || trimmed.starts_with("/*")
        || trimmed.starts_with('*')
        || trimmed.starts_with("#[")
        || trimmed.starts_with("#![")
    {
        return 1;
    }
    let code_only = strip_line_comment(l);
    const KEYWORDS: &[&str] = &[
        "pub", "crate", "super", "self", "fn", "async", "unsafe", "const", "static", "struct",
        "enum", "trait", "impl", "mod", "type", "use", "let", "mut", "ref", "return", "match",
        "if", "else", "for", "while", "loop", "in", "where", "as", "extern", "dyn", "move",
    ];
    let chars: Vec<char> = code_only.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i].is_alphabetic() || chars[i] == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            if !KEYWORDS.contains(&word.as_str()) {
                return start as u32 + 1;
            }
        } else {
            i += 1;
        }
    }
    1
}

fn read_ident_at(path: &Path, line: u32, col: u32) -> String {
    let Ok(src) = std::fs::read_to_string(path) else {
        return String::new();
    };
    let Some(l) = src.lines().nth(line.saturating_sub(1) as usize) else {
        return String::new();
    };
    let chars: Vec<char> = l.chars().collect();
    let idx = col.saturating_sub(1) as usize;
    if idx >= chars.len() {
        return String::new();
    }
    let mut start = idx;
    while start > 0 && (chars[start - 1].is_alphanumeric() || chars[start - 1] == '_') {
        start -= 1;
    }
    let mut end = idx;
    while end < chars.len() && (chars[end].is_alphanumeric() || chars[end] == '_') {
        end += 1;
    }
    chars[start..end].iter().collect()
}

fn read_line_trimmed(path: &Path, line: u32) -> String {
    let Ok(src) = std::fs::read_to_string(path) else {
        return String::new();
    };
    src.lines()
        .nth(line.saturating_sub(1) as usize)
        .map(|l| l.trim().to_string())
        .unwrap_or_default()
}

fn to_ref_site(root: &Path, path: &Path, line: u32, col: u32, caller: String) -> RefSite {
    let snippet = read_line_trimmed(path, line);
    let snippet = if snippet.chars().count() > 140 {
        let mut s: String = snippet.chars().take(137).collect();
        s.push_str("...");
        s
    } else {
        snippet
    };
    RefSite {
        path: rel_path(root, path),
        abs_path: path.to_string_lossy().into_owned(),
        line,
        col,
        caller,
        snippet,
    }
}

/// Walks backwards from `start_line` to include immediately attached doc
/// comments (`///`) and attributes (`#[...]`) when slicing a symbol.
fn expand_leading_docs(path: &Path, start_line: u32) -> u32 {
    if start_line <= 1 {
        return start_line;
    }
    let Ok(src) = std::fs::read_to_string(path) else {
        return start_line;
    };
    let lines: Vec<&str> = src.lines().collect();
    let mut cur = start_line.min(lines.len() as u32 + 1);
    while cur > 1 {
        let idx = (cur - 2) as usize;
        if idx >= lines.len() {
            break;
        }
        let prev = lines[idx].trim();
        if prev.starts_with("///") || prev.starts_with("#[") {
            cur -= 1;
        } else {
            break;
        }
    }
    cur
}

fn count_lines(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        let p = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || matches!(name.as_ref(), "target" | "vendor" | "node_modules") {
            continue;
        }
        // Check `ft.is_dir()` (does not follow symlinks) to avoid symlink cycles.
        if ft.is_dir() {
            collect_rust_files(&p, out);
        } else if ft.is_file() && p.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(p);
        }
    }
}

fn nearest_package_name(path: &Path, root: &Path) -> Option<String> {
    let mut cur = if path.is_file() {
        path.parent()
    } else {
        Some(path)
    };
    while let Some(dir) = cur {
        if !dir.starts_with(root) {
            break;
        }
        let cargo = dir.join("Cargo.toml");
        if cargo.is_file()
            && let Ok(text) = std::fs::read_to_string(&cargo)
        {
            let mut in_pkg = false;
            for raw_line in text.lines() {
                let line = raw_line.split('#').next().unwrap_or("").trim();
                if line == "[package]" {
                    in_pkg = true;
                    continue;
                }
                if line.starts_with('[') {
                    in_pkg = false;
                }
                if in_pkg
                    && let Some(rest) = line.strip_prefix("name")
                    && let Some(val) = rest.trim_start().strip_prefix('=')
                {
                    let name = val.trim().trim_matches('"').trim_matches('\'');
                    if !name.is_empty() {
                        return Some(name.to_string());
                    }
                }
            }
        }
        cur = dir.parent();
    }
    None
}

/// Groups reference sites by file path for compact rendering.
pub fn group_refs_by_file(refs: &[RefSite]) -> BTreeMap<&str, Vec<&RefSite>> {
    let mut by_file: BTreeMap<&str, Vec<&RefSite>> = BTreeMap::new();
    for r in refs {
        by_file.entry(r.path.as_str()).or_default().push(r);
    }
    by_file
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_tmp_rust_crate() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"tmp_demo\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
        )
        .unwrap();
        std::fs::write(
            root.join("src/lib.rs"),
            "/// Adds one.\npub fn compute(x: i32) -> i32 {\n    x + 1\n}\n\npub struct Demo {\n    pub val: i32,\n}\n",
        )
        .unwrap();
        (dir, root)
    }

    #[test]
    fn effective_lsp_mode_disables_auto_on_ephemeral_tmp_but_keeps_direct() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(effective_lsp_mode(LspMode::Auto, tmp.path()), LspMode::Off);
        assert_eq!(
            effective_lsp_mode(LspMode::Direct, tmp.path()),
            LspMode::Direct
        );
        assert_eq!(
            effective_lsp_mode(LspMode::Lspmux, tmp.path()),
            LspMode::Lspmux
        );
        assert_eq!(effective_lsp_mode(LspMode::Off, tmp.path()), LspMode::Off);
        assert_eq!(
            effective_lsp_mode(LspMode::Auto, Path::new("/srv/repo")),
            LspMode::Auto
        );
    }

    #[test]
    fn outline_slice_and_inspect_use_ast_fallback_in_auto_mode_on_tempdir() {
        let (_dir, root) = make_tmp_rust_crate();
        let opts = Options {
            root: Some(root.clone()),
            cwd: root.clone(),
            lsp: LspMode::Auto,
            timeout: Duration::from_secs(5),
        };
        let mut session = Session::new(LspMode::Auto, Duration::from_secs(5));

        let out = outline(&mut session, &opts, "src/lib.rs", 10).unwrap();
        assert!(
            matches!(out.backend.as_str(), "ast-grep" | "fallback"),
            "expected AST backend, got: {}",
            out.backend
        );
        assert!(
            out.files[0].items.iter().any(|i| i.name == "compute"),
            "expected compute in outline: {:?}",
            out.files[0].items
        );
        assert!(session.clients.is_empty());

        let sl = slice(&mut session, &opts, "src/lib.rs:compute", 0).unwrap();
        assert_eq!(sl.symbol.as_deref(), Some("compute"));
        assert!(sl.code.contains("/// Adds one."), "{}", sl.code);
        assert!(sl.code.contains("x + 1"), "{}", sl.code);
        assert!(session.clients.is_empty());

        let missing = slice(&mut session, &opts, "src/lib.rs:no_such_symbol", 0)
            .expect_err("missing symbol must fail");
        let missing_msg = format!("{missing:#}");
        assert!(
            missing_msg.contains("not found") && !missing_msg.contains("ephemeral"),
            "slice should not touch LSP on AST miss in Auto mode on tempdir: {missing_msg}"
        );
        assert!(session.clients.is_empty());

        let bare_slice =
            slice(&mut session, &opts, "compute", 0).expect_err("bare symbol slice requires LSP");
        let bare_msg = format!("{bare_slice:#}");
        assert!(
            bare_msg.contains("requires LSP") && !bare_msg.contains("ephemeral"),
            "bare symbol slice should take AST-only branch on tempdir: {bare_msg}"
        );
        assert!(session.clients.is_empty());

        let ins = inspect(
            &mut session,
            &opts,
            "src/lib.rs:compute",
            &InspectOptions {
                include_git: false,
                include_diag: false,
                ..InspectOptions::default()
            },
        )
        .unwrap();
        assert_eq!(ins.backend, "ast-only");
        assert_eq!(ins.name, "compute");
        assert!(session.clients.is_empty());
    }

    #[test]
    fn refs_and_lsp_diag_fail_fast_in_auto_mode_on_tempdir() {
        let (_dir, root) = make_tmp_rust_crate();
        let opts = Options {
            root: Some(root.clone()),
            cwd: root.clone(),
            lsp: LspMode::Auto,
            timeout: Duration::from_secs(5),
        };
        let mut session = Session::new(LspMode::Auto, Duration::from_secs(5));

        let refs_err = refs(
            &mut session,
            &opts,
            "src/lib.rs:compute",
            &RefsOptions::default(),
        )
        .expect_err("refs on tempdir in Auto mode must fail fast");
        let refs_msg = format!("{refs_err:#}");
        assert!(
            refs_msg.contains("ephemeral")
                && refs_msg.contains("--direct")
                && refs_msg.contains("standing checkout")
                && !refs_msg.contains("--no-lsp"),
            "unexpected refs error: {refs_msg}"
        );
        assert!(session.clients.is_empty());

        let diag_err = diag(
            &mut session,
            &opts,
            Some("src/lib.rs"),
            None,
            false,
            true,
            true,
        )
        .expect_err("diag --lsp on tempdir in Auto mode must fail fast");
        let diag_msg = format!("{diag_err:#}");
        assert!(
            diag_msg.contains("ephemeral")
                && diag_msg.contains("--direct")
                && diag_msg.contains("standing checkout")
                && !diag_msg.contains("--no-lsp"),
            "unexpected diag --lsp error: {diag_msg}"
        );
        assert!(session.clients.is_empty());
    }
}
