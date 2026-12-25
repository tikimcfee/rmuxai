//! Deterministic git-range parity analysis for Rust workspaces (`agent code parity`).
//!
//! Compares `<base>..<head>` across changed Rust files, `Cargo.toml`, and `Cargo.lock`
//! to produce a typed, `Serialize + Deserialize` [`ParityReport`] covering:
//! - `#[test]` counts plus added, removed, and renamed/moved tests
//! - `unsafe`, `SAFETY:`, `#[allow]`, `#[expect]`, and test sleep deltas
//! - `Cargo.toml` and `Cargo.lock` dependency deltas
//! - `pub` item, `#[serde]`, and `#[cfg]` surface deltas
//! - Pure-move vs. rewrite classification
//!
//! All analysis functions are pure over in-memory file maps; git I/O is isolated
//! to [`parity`] and `parity::git`.

mod diff;
mod git;
mod scan;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

pub(crate) use scan::{
    is_cfg_test_attr, skip_quoted_string, try_skip_char_literal, try_skip_raw_string,
};

/// Signed integer delta between a `base` and `head` metric count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountDelta {
    pub base: usize,
    pub head: usize,
    pub delta: isize,
}

impl CountDelta {
    pub fn from_counts(base: usize, head: usize) -> Self {
        Self {
            base,
            head,
            delta: head as isize - base as isize,
        }
    }
}

/// One changed file between `base` and `head`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedFile {
    /// Git status letter: `A`, `M`, `D`, `R`, `C`, etc.
    pub status: String,
    /// Current path (or deleted path for `D`).
    pub path: String,
    /// Previous path for renames/copies (`R` / `C`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub added_lines: usize,
    pub removed_lines: usize,
}

/// A test that was renamed or moved to a different module path between `base` and `head`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenamedTest {
    pub from: String,
    pub to: String,
    /// True when the test's token-normalized body is identical.
    pub same_body: bool,
}

/// A test whose name stayed the same while its body or attributes changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModifiedTest {
    pub name: String,
    pub body_changed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attrs_added: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attrs_removed: Vec<String>,
}

/// Delta of `#[test]` functions across changed Rust files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestDelta {
    pub base_count: usize,
    pub head_count: usize,
    pub delta: isize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub renamed: Vec<RenamedTest>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub modified: Vec<ModifiedTest>,
}

/// Delta of safety, lint suppression, and test-sleep markers across changed Rust files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SafetyLintDelta {
    pub unsafe_usages: CountDelta,
    pub safety_comments: CountDelta,
    pub allow_attrs: CountDelta,
    pub expect_attrs: CountDelta,
    pub test_sleeps: CountDelta,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_allows: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_allows: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_expects: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_expects: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_lint_guards: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_lint_guards: Vec<String>,
}

/// One dependency entry in a `Cargo.toml` manifest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DepEntry {
    pub manifest: String,
    pub section: String,
    pub name: String,
    pub spec: String,
}

/// A modified dependency entry in a `Cargo.toml` manifest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DepChange {
    pub manifest: String,
    pub section: String,
    pub name: String,
    pub before: String,
    pub after: String,
}

/// One package entry in `Cargo.lock`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LockPackage {
    pub name: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
}

/// A version, source, or checksum change for a package in `Cargo.lock`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LockPackageChange {
    pub name: String,
    pub before_version: String,
    pub after_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_checksum: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_checksum: Option<String>,
}

/// Delta of `Cargo.toml` and `Cargo.lock` dependencies/metadata between `base` and `head`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyDelta {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_toml_added: Vec<DepEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_toml_removed: Vec<DepEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_toml_changed: Vec<DepChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_lock_added: Vec<LockPackage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_lock_removed: Vec<LockPackage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cargo_lock_changed: Vec<LockPackageChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parse_errors: Vec<String>,
}

impl DependencyDelta {
    pub fn is_empty(&self) -> bool {
        self.cargo_toml_added.is_empty()
            && self.cargo_toml_removed.is_empty()
            && self.cargo_toml_changed.is_empty()
            && self.cargo_lock_added.is_empty()
            && self.cargo_lock_removed.is_empty()
            && self.cargo_lock_changed.is_empty()
            && self.parse_errors.is_empty()
    }
}

/// Multiset diff of items or attributes between `base` and `head`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemSetDelta {
    pub base_count: usize,
    pub head_count: usize,
    pub delta: isize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
}

impl ItemSetDelta {
    pub fn is_neutral(&self) -> bool {
        self.delta == 0 && self.added.is_empty() && self.removed.is_empty()
    }
}

/// Public API, `#[serde]`, and `#[cfg]` surface deltas across changed Rust files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiSurfaceDelta {
    pub pub_items: ItemSetDelta,
    pub serde_attrs: ItemSetDelta,
    pub cfg_attrs: ItemSetDelta,
}

/// High-level structural classification of a Rust diff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    /// No Rust source files changed.
    NoRustChanges,
    /// Pure move / file split: nearly all changed Rust lines match verbatim across
    /// files, with zero test, safety/lint, dependency, serde, or non-test cfg drift.
    PureMove,
    /// Predominantly code relocation with minor glue/signature edits.
    MostlyMove,
    /// Substantive behavioral edit, rewrite, or new feature.
    Rewrite,
}

impl ChangeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            ChangeKind::NoRustChanges => "no_rust_changes",
            ChangeKind::PureMove => "pure_move",
            ChangeKind::MostlyMove => "mostly_move",
            ChangeKind::Rewrite => "rewrite",
        }
    }
}

/// Quantified pure-move vs. rewrite analysis over changed Rust code lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveAnalysis {
    pub kind: ChangeKind,
    /// Non-blank, non-comment, non-import/mod Rust lines removed per file.
    pub removed_code_lines: usize,
    /// Non-blank, non-comment, non-import/mod Rust lines added per file.
    pub added_code_lines: usize,
    /// Removed code lines matched identically (after trimming) in added code lines.
    pub matched_moved_lines: usize,
    /// `matched_moved_lines * 100 / max(removed_code_lines, added_code_lines)`.
    pub move_ratio_pct: u8,
    /// Short factual reasons explaining [`Self::kind`].
    pub reasons: Vec<String>,
}

/// Full typed parity report comparing `<base>..<head>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParityReport {
    pub repo: String,
    pub base: String,
    pub head: String,
    pub base_sha: String,
    pub head_sha: String,
    pub files_changed: Vec<ChangedFile>,
    pub rust_files_base: usize,
    pub rust_files_head: usize,
    pub tests: TestDelta,
    pub safety_and_lint: SafetyLintDelta,
    pub dependencies: DependencyDelta,
    pub api_surface: ApiSurfaceDelta,
    pub move_analysis: MoveAnalysis,
}

/// Pure input bundle for [`analyze_parity`].
#[derive(Debug, Clone, Default)]
pub struct ParityInput {
    pub repo: String,
    pub base: String,
    pub head: String,
    pub base_sha: String,
    pub head_sha: String,
    pub files_changed: Vec<ChangedFile>,
    /// File contents at `base` for changed Rust / Cargo files.
    pub base_files: BTreeMap<String, String>,
    /// File contents at `head` for changed Rust / Cargo files.
    pub head_files: BTreeMap<String, String>,
}

/// Parsed revision range (`<base>..<head>` or `<base>...<head>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevRange {
    pub base: String,
    pub head: String,
    pub three_dot: bool,
}

/// Parses `<base>..<head>` or `<base>...<head>`. Empty `head` defaults to `"HEAD"`.
pub fn parse_rev_range(spec: &str) -> Result<RevRange> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("revision range cannot be empty (expected <base>..<head>)");
    }
    if let Some((b, h)) = trimmed.split_once("...") {
        let base = b.trim();
        let head = h.trim();
        if base.is_empty() {
            bail!("missing base revision in {spec:?} (expected <base>...<head>)");
        }
        return Ok(RevRange {
            base: base.to_string(),
            head: if head.is_empty() {
                "HEAD".to_string()
            } else {
                head.to_string()
            },
            three_dot: true,
        });
    }
    if let Some((b, h)) = trimmed.split_once("..") {
        let base = b.trim();
        let head = h.trim();
        if base.is_empty() {
            bail!("missing base revision in {spec:?} (expected <base>..<head>)");
        }
        return Ok(RevRange {
            base: base.to_string(),
            head: if head.is_empty() {
                "HEAD".to_string()
            } else {
                head.to_string()
            },
            three_dot: false,
        });
    }
    bail!("invalid revision range {spec:?}: expected <base>..<head> (or <base>...<head>)");
}

/// Computes a deterministic [`ParityReport`] for `<base>..<head>` in git repository `repo`.
pub fn parity(repo: &Path, rev_range: &str) -> Result<ParityReport> {
    let parsed = parse_rev_range(rev_range)?;
    let canonical_repo = std::fs::canonicalize(repo).unwrap_or_else(|_| repo.to_path_buf());
    let raw_base_sha = git::git_resolve_commit(&canonical_repo, &parsed.base)?;
    let head_sha = git::git_resolve_commit(&canonical_repo, &parsed.head)?;
    let base_sha = if parsed.three_dot {
        git::git_merge_base(&canonical_repo, &raw_base_sha, &head_sha)?
    } else {
        raw_base_sha
    };

    let files_changed = git::git_changed_files(&canonical_repo, &base_sha, &head_sha)?;

    let mut base_requests: BTreeSet<String> = BTreeSet::new();
    let mut head_requests: BTreeSet<String> = BTreeSet::new();
    for f in &files_changed {
        let status_ch = f.status.chars().next().unwrap_or('M');
        let old_p = f.old_path.as_deref().unwrap_or(&f.path);
        let new_p = f.path.as_str();
        if status_ch != 'A' && is_parity_file(old_p) {
            base_requests.insert(old_p.to_string());
        }
        if status_ch != 'D' && is_parity_file(new_p) {
            head_requests.insert(new_p.to_string());
        }
    }

    let mut blob_specs: Vec<(String, String)> =
        Vec::with_capacity(base_requests.len() + head_requests.len());
    for p in &base_requests {
        blob_specs.push((base_sha.clone(), p.clone()));
    }
    for p in &head_requests {
        blob_specs.push((head_sha.clone(), p.clone()));
    }
    let blobs = git::read_git_blobs(&canonical_repo, &blob_specs)?;

    let mut base_files = BTreeMap::new();
    for p in base_requests {
        if let Some(content) = blobs.get(&(base_sha.clone(), p.clone())) {
            base_files.insert(p, content.clone());
        }
    }
    let mut head_files = BTreeMap::new();
    for p in head_requests {
        if let Some(content) = blobs.get(&(head_sha.clone(), p.clone())) {
            head_files.insert(p, content.clone());
        }
    }

    Ok(analyze_parity(&ParityInput {
        repo: canonical_repo.display().to_string(),
        base: parsed.base,
        head: parsed.head,
        base_sha,
        head_sha,
        files_changed,
        base_files,
        head_files,
    }))
}

/// Pure parity analyzer over in-memory `base_files` and `head_files`.
pub fn analyze_parity(input: &ParityInput) -> ParityReport {
    let base_rs: BTreeMap<&str, &str> = input
        .base_files
        .iter()
        .filter(|(p, _)| p.ends_with(".rs"))
        .map(|(p, c)| (p.as_str(), c.as_str()))
        .collect();
    let head_rs: BTreeMap<&str, &str> = input
        .head_files
        .iter()
        .filter(|(p, _)| p.ends_with(".rs"))
        .map(|(p, c)| (p.as_str(), c.as_str()))
        .collect();

    let base_metrics = scan::collect_rust_side(&base_rs);
    let head_metrics = scan::collect_rust_side(&head_rs);

    let tests = diff::diff_tests(&base_metrics.tests, &head_metrics.tests);

    let allows_delta = diff::diff_multiset(&base_metrics.allows, &head_metrics.allows);
    let expects_delta = diff::diff_multiset(&base_metrics.expects, &head_metrics.expects);
    let lint_guards_delta =
        diff::diff_multiset(&base_metrics.lint_guards, &head_metrics.lint_guards);
    let unsafe_bodies_neutral =
        diff::diff_multiset(&base_metrics.unsafe_bodies, &head_metrics.unsafe_bodies).is_neutral();

    let safety_and_lint = SafetyLintDelta {
        unsafe_usages: CountDelta::from_counts(
            base_metrics.unsafe_count,
            head_metrics.unsafe_count,
        ),
        safety_comments: CountDelta::from_counts(
            base_metrics.safety_comments,
            head_metrics.safety_comments,
        ),
        allow_attrs: CountDelta::from_counts(allows_delta.base_count, allows_delta.head_count),
        expect_attrs: CountDelta::from_counts(expects_delta.base_count, expects_delta.head_count),
        test_sleeps: CountDelta::from_counts(base_metrics.test_sleeps, head_metrics.test_sleeps),
        added_allows: allows_delta.added,
        removed_allows: allows_delta.removed,
        added_expects: expects_delta.added,
        removed_expects: expects_delta.removed,
        added_lint_guards: lint_guards_delta.added,
        removed_lint_guards: lint_guards_delta.removed,
    };

    let dependencies = diff::diff_dependencies(&input.base_files, &input.head_files);

    let api_surface = ApiSurfaceDelta {
        pub_items: diff::diff_multiset(&base_metrics.pub_items, &head_metrics.pub_items),
        serde_attrs: diff::diff_multiset(&base_metrics.serde_attrs, &head_metrics.serde_attrs),
        cfg_attrs: diff::diff_multiset(&base_metrics.cfg_attrs, &head_metrics.cfg_attrs),
    };

    let move_analysis = diff::classify_move_vs_rewrite(&diff::MoveCheckInputs {
        base_rs: &base_rs,
        head_rs: &head_rs,
        tests: &tests,
        safety: &safety_and_lint,
        unsafe_bodies_neutral,
        deps: &dependencies,
        api: &api_surface,
        base_mounts: &base_metrics.external_mod_mounts,
        head_mounts: &head_metrics.external_mod_mounts,
    });

    ParityReport {
        repo: input.repo.clone(),
        base: input.base.clone(),
        head: input.head.clone(),
        base_sha: input.base_sha.clone(),
        head_sha: input.head_sha.clone(),
        files_changed: input.files_changed.clone(),
        rust_files_base: base_rs.len(),
        rust_files_head: head_rs.len(),
        tests,
        safety_and_lint,
        dependencies,
        api_surface,
        move_analysis,
    }
}

/// Renders a concise human-readable text summary of a [`ParityReport`].
pub fn format_parity_text(r: &ParityReport) -> String {
    fn short(s: &str) -> &str {
        &s[..s.len().min(12)]
    }
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Parity {}..{} ({}..{})",
        r.base,
        r.head,
        short(&r.base_sha),
        short(&r.head_sha)
    );
    let _ = writeln!(
        out,
        "Classification: {} (move ratio {}%, moved {}/max({}, {}) code lines)",
        r.move_analysis.kind.as_str(),
        r.move_analysis.move_ratio_pct,
        r.move_analysis.matched_moved_lines,
        r.move_analysis.removed_code_lines,
        r.move_analysis.added_code_lines,
    );
    for reason in &r.move_analysis.reasons {
        let _ = writeln!(out, "  - {reason}");
    }
    let _ = writeln!(
        out,
        "Files: {} changed ({} -> {} Rust files compared)",
        r.files_changed.len(),
        r.rust_files_base,
        r.rust_files_head,
    );
    let _ = writeln!(
        out,
        "Tests: {} -> {} ({:+}) [added {}, removed {}, renamed/moved {}, modified {}]",
        r.tests.base_count,
        r.tests.head_count,
        r.tests.delta,
        r.tests.added.len(),
        r.tests.removed.len(),
        r.tests.renamed.len(),
        r.tests.modified.len(),
    );
    for t in &r.tests.added {
        let _ = writeln!(out, "  + test {t}");
    }
    for t in &r.tests.removed {
        let _ = writeln!(out, "  - test {t}");
    }
    for rn in &r.tests.renamed {
        let tag = if rn.same_body {
            "same body"
        } else {
            "edited body"
        };
        let _ = writeln!(out, "  ~ test {} -> {} ({tag})", rn.from, rn.to);
    }
    for m in &r.tests.modified {
        let mut parts = Vec::new();
        if m.body_changed {
            parts.push("body changed".to_string());
        }
        if !m.attrs_added.is_empty() {
            parts.push(format!("+attr {}", m.attrs_added.join(",")));
        }
        if !m.attrs_removed.is_empty() {
            parts.push(format!("-attr {}", m.attrs_removed.join(",")));
        }
        let _ = writeln!(out, "  ! test {} ({})", m.name, parts.join("; "));
    }
    let sl = &r.safety_and_lint;
    let _ = writeln!(
        out,
        "Safety & lint: unsafe {:+} ({}->{}), SAFETY: {:+} ({}->{}), #[allow] {:+} ({}->{}), #[expect] {:+} ({}->{}), test sleep {:+} ({}->{})",
        sl.unsafe_usages.delta,
        sl.unsafe_usages.base,
        sl.unsafe_usages.head,
        sl.safety_comments.delta,
        sl.safety_comments.base,
        sl.safety_comments.head,
        sl.allow_attrs.delta,
        sl.allow_attrs.base,
        sl.allow_attrs.head,
        sl.expect_attrs.delta,
        sl.expect_attrs.base,
        sl.expect_attrs.head,
        sl.test_sleeps.delta,
        sl.test_sleeps.base,
        sl.test_sleeps.head,
    );
    let api = &r.api_surface;
    let _ = writeln!(
        out,
        "API surface: pub {:+} (+{}/-{}), #[serde] {:+} (+{}/-{}), #[cfg] {:+} (+{}/-{})",
        api.pub_items.delta,
        api.pub_items.added.len(),
        api.pub_items.removed.len(),
        api.serde_attrs.delta,
        api.serde_attrs.added.len(),
        api.serde_attrs.removed.len(),
        api.cfg_attrs.delta,
        api.cfg_attrs.added.len(),
        api.cfg_attrs.removed.len(),
    );
    let dep = &r.dependencies;
    if dep.is_empty() {
        let _ = writeln!(out, "Dependencies: unchanged");
    } else {
        let _ = writeln!(
            out,
            "Dependencies: Cargo.toml (+{}/-{}/~{}), Cargo.lock (+{}/-{}/~{})",
            dep.cargo_toml_added.len(),
            dep.cargo_toml_removed.len(),
            dep.cargo_toml_changed.len(),
            dep.cargo_lock_added.len(),
            dep.cargo_lock_removed.len(),
            dep.cargo_lock_changed.len(),
        );
    }
    out
}

fn is_parity_file(path: &str) -> bool {
    path.ends_with(".rs")
        || path == "Cargo.toml"
        || path.ends_with("/Cargo.toml")
        || path == "Cargo.lock"
        || path.ends_with("/Cargo.lock")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn parses_two_dot_and_three_dot_ranges() {
        assert_eq!(
            parse_rev_range("main..HEAD").unwrap(),
            RevRange {
                base: "main".into(),
                head: "HEAD".into(),
                three_dot: false,
            }
        );
        assert_eq!(
            parse_rev_range("origin/main...").unwrap(),
            RevRange {
                base: "origin/main".into(),
                head: "HEAD".into(),
                three_dot: true,
            }
        );
        assert!(parse_rev_range("not-a-range").is_err());
        assert!(parse_rev_range("..HEAD").is_err());
    }

    #[test]
    fn detects_pure_module_split_with_exact_test_parity() {
        let base_big = r#"
use std::fmt;

#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub struct Widget {
    pub id: u32,
}

#[cfg(unix)]
pub fn render(w: &Widget) -> String {
    let label = format!("w-{}", w.id);
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_widget() {
        let w = Widget { id: 7 };
        assert_eq!(render(&w), "w-7");
    }
}
"#;
        let head_mod = r#"
mod render;
#[cfg(test)]
mod tests;
pub use render::{Widget, render};
"#;
        let head_render = r#"
#[derive(serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub struct Widget {
    pub id: u32,
}

#[cfg(unix)]
pub fn render(w: &Widget) -> String {
    let label = format!("w-{}", w.id);
    label
}
"#;
        let head_tests = r#"
use super::*;

#[test]
fn renders_widget() {
    let w = Widget { id: 7 };
    assert_eq!(render(&w), "w-7");
}
"#;

        let mut base_files = BTreeMap::new();
        base_files.insert("crates/ui/src/widget.rs".into(), base_big.into());

        let mut head_files = BTreeMap::new();
        head_files.insert("crates/ui/src/widget/mod.rs".into(), head_mod.into());
        head_files.insert("crates/ui/src/widget/render.rs".into(), head_render.into());
        head_files.insert("crates/ui/src/widget/tests.rs".into(), head_tests.into());

        let report = analyze_parity(&ParityInput {
            repo: "/repo".into(),
            base: "base".into(),
            head: "head".into(),
            base_sha: "111111111111".into(),
            head_sha: "222222222222".into(),
            files_changed: Vec::new(),
            base_files,
            head_files,
        });

        assert_eq!(report.tests.base_count, 1);
        assert_eq!(report.tests.head_count, 1);
        assert_eq!(report.tests.delta, 0);
        assert!(report.tests.added.is_empty());
        assert!(report.tests.removed.is_empty());
        assert!(report.tests.renamed.is_empty());
        assert!(report.api_surface.serde_attrs.is_neutral());
        assert!(report.api_surface.cfg_attrs.is_neutral());
        assert_eq!(report.move_analysis.kind, ChangeKind::PureMove);
        assert!(report.move_analysis.move_ratio_pct >= 95);
    }

    #[test]
    fn tracks_renamed_added_and_removed_tests() {
        let base = r#"
#[cfg(test)]
mod tests {
    #[test]
    fn old_name() {
        let x = 1 + 2;
        assert_eq!(x, 3);
    }
    #[test]
    fn deleted_test() {
        assert!(true);
    }
}
"#;
        let head = r#"
#[cfg(test)]
mod tests {
    #[test]
    fn new_name() {
        let x = 1 + 2;
        assert_eq!(x, 3);
    }
    #[tokio::test]
    async fn brand_new() {
        assert_eq!(2 * 2, 4);
    }
}
"#;
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/lib.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/lib.rs".into(), head.into())]),
            ..Default::default()
        });

        assert_eq!(report.tests.base_count, 2);
        assert_eq!(report.tests.head_count, 2);
        assert_eq!(report.tests.delta, 0);
        assert_eq!(report.tests.added, vec!["src::tests::brand_new"]);
        assert_eq!(report.tests.removed, vec!["src::tests::deleted_test"]);
        assert_eq!(
            report.tests.renamed,
            vec![RenamedTest {
                from: "src::tests::old_name".into(),
                to: "src::tests::new_name".into(),
                same_body: true,
            }]
        );
    }

    #[test]
    fn tracks_safety_lint_and_test_sleep_deltas_ignoring_strings_and_prod_sleeps() {
        let base = r#"
pub fn safe_fn() {
    let _msg = "unsafe { } // SAFETY: fake #[allow(dead_code)] std::thread::sleep(d)";
    std::thread::sleep(std::time::Duration::from_millis(1));
}
"#;
        let head = r#"
#[allow(dead_code)]
#[expect(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub fn risky_fn(p: *const u8) -> u8 {
    // SAFETY: caller guarantees valid pointer
    unsafe { *p }
}

#[cfg(test)]
mod tests {
    #[test]
    fn sleepy() {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}
"#;
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/lib.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/lib.rs".into(), head.into())]),
            ..Default::default()
        });

        assert_eq!(
            report.safety_and_lint.unsafe_usages,
            CountDelta::from_counts(0, 2)
        );
        assert_eq!(
            report.safety_and_lint.safety_comments,
            CountDelta::from_counts(0, 1)
        );
        assert_eq!(
            report.safety_and_lint.allow_attrs,
            CountDelta::from_counts(0, 1)
        );
        assert_eq!(
            report.safety_and_lint.expect_attrs,
            CountDelta::from_counts(0, 1)
        );
        assert_eq!(
            report.safety_and_lint.test_sleeps,
            CountDelta::from_counts(0, 1)
        );
        assert_eq!(report.move_analysis.kind, ChangeKind::Rewrite);
    }

    #[test]
    fn excludes_restricted_pub_crate_and_tracks_serde_and_cfg_removals() {
        let base = r#"
#[serde(rename_all = "snake_case")]
#[cfg(target_os = "linux")]
pub struct Exported;

pub(crate) fn internal_only() {}
"#;
        let head = r#"
pub struct Exported;
pub(crate) fn internal_only() {}
pub(super) fn also_internal() {}
"#;
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("crates/a/src/lib.rs".into(), base.into())]),
            head_files: BTreeMap::from([("crates/a/src/lib.rs".into(), head.into())]),
            ..Default::default()
        });

        assert!(report.api_surface.pub_items.is_neutral());
        assert_eq!(report.api_surface.serde_attrs.delta, -1);
        assert_eq!(
            report.api_surface.serde_attrs.removed,
            vec!["serde(rename_all = \"snake_case\")"]
        );
        assert_eq!(report.api_surface.cfg_attrs.delta, -1);
        assert_eq!(
            report.api_surface.cfg_attrs.removed,
            vec!["cfg(target_os = \"linux\")"]
        );
    }

    #[test]
    fn tracks_cargo_toml_and_cargo_lock_dependency_deltas() {
        let base_toml = r#"
[dependencies]
serde = "1.0"
old_dep = "0.1"
"#;
        let head_toml = r#"
[dependencies]
serde = { version = "1.0", features = ["derive"] }
new_dep = "0.2"
"#;
        let base_lock = r#"
[[package]]
name = "alpha"
version = "0.1.0"
source = "registry+https://github.com/rust-lang/crates.io-index"

[[package]]
name = "removed_pkg"
version = "1.0.0"
"#;
        let head_lock = r#"
[[package]]
name = "alpha"
version = "0.2.0"
source = "registry+https://github.com/rust-lang/crates.io-index"

[[package]]
name = "added_pkg"
version = "2.0.0"
"#;
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("Cargo.toml".into(), base_toml.into()),
                ("Cargo.lock".into(), base_lock.into()),
            ]),
            head_files: BTreeMap::from([
                ("Cargo.toml".into(), head_toml.into()),
                ("Cargo.lock".into(), head_lock.into()),
            ]),
            ..Default::default()
        });

        assert_eq!(report.dependencies.cargo_toml_added.len(), 1);
        assert_eq!(report.dependencies.cargo_toml_added[0].name, "new_dep");
        assert_eq!(report.dependencies.cargo_toml_removed.len(), 1);
        assert_eq!(report.dependencies.cargo_toml_removed[0].name, "old_dep");
        assert_eq!(report.dependencies.cargo_toml_changed.len(), 1);
        assert_eq!(report.dependencies.cargo_toml_changed[0].name, "serde");
        assert_eq!(report.dependencies.cargo_lock_added[0].name, "added_pkg");
        assert_eq!(
            report.dependencies.cargo_lock_removed[0].name,
            "removed_pkg"
        );
        assert_eq!(report.dependencies.cargo_lock_changed[0].name, "alpha");
        assert_eq!(
            report.dependencies.cargo_lock_changed[0].after_version,
            "0.2.0"
        );
    }

    #[test]
    fn parity_roundtrips_through_serde_json_on_real_git_repo() {
        let dir = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(dir.path())
                .args(args)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "noreply@example.invalid")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "noreply@example.invalid")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run(&["init", "-b", "main"]);
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::write(
            dir.path().join("src/lib.rs"),
            "pub fn a() -> i32 { 1 }\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn t1() { assert_eq!(super::a(), 1); }\n}\n",
        )
        .unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "init"]);

        std::fs::write(
            dir.path().join("src/lib.rs"),
            "pub fn a() -> i32 { 1 }\npub fn b() -> i32 { 2 }\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn t1() { assert_eq!(super::a(), 1); }\n    #[test]\n    fn t2() { assert_eq!(super::b(), 2); }\n}\n",
        )
        .unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "add b"]);

        let report = parity(dir.path(), "HEAD~1..HEAD").unwrap();
        assert_eq!(report.tests.base_count, 1);
        assert_eq!(report.tests.head_count, 2);
        assert_eq!(report.tests.delta, 1);
        assert_eq!(report.api_surface.pub_items.delta, 1);

        let json = serde_json::to_string(&report).unwrap();
        let back: ParityReport = serde_json::from_str(&json).unwrap();
        assert_eq!(report, back);
    }

    #[test]
    fn deref_line_starting_with_star_is_not_dropped_as_comment() {
        let base = "pub fn bump(x: &mut i32) {\n    *x += 1;\n}\n";
        let head = "pub fn bump(x: &mut i32) {\n    *x += 2;\n    *x = 99;\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/lib.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/lib.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_eq!(report.move_analysis.kind, ChangeKind::Rewrite);
        assert!(report.move_analysis.removed_code_lines >= 1);
        assert!(report.move_analysis.added_code_lines >= 2);
    }

    #[test]
    fn removing_cfg_test_mod_decl_or_adding_pub_or_swapping_allow_never_reports_pure_move() {
        // 1. Removing `#[cfg(test)] mod tests;` orphans a test file -> never PureMove.
        let report_orphan = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([(
                "src/lib.rs".into(),
                "#[cfg(test)]\nmod tests;\n".into(),
            )]),
            head_files: BTreeMap::from([("src/lib.rs".into(), String::new())]),
            ..Default::default()
        });
        assert_ne!(report_orphan.move_analysis.kind, ChangeKind::PureMove);

        // 2. Large move + new `pub fn` + swapped `#[allow]` -> never PureMove.
        let body = (0..120)
            .map(|i| format!("    let v_{i} = {i};"))
            .collect::<Vec<_>>()
            .join("\n");
        let base = format!("#[allow(dead_code)]\npub fn f() {{\n{body}\n}}\n");
        let head = format!(
            "#[allow(unused_variables)]\npub fn f() {{\n{body}\n}}\npub fn brand_new() {{}}\n"
        );
        let report_mixed = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head)]),
            ..Default::default()
        });
        assert_ne!(report_mixed.move_analysis.kind, ChangeKind::PureMove);
        assert_eq!(report_mixed.api_surface.pub_items.delta, 1);
        assert_eq!(
            report_mixed.safety_and_lint.added_allows,
            vec!["allow(unused_variables)"]
        );
        assert_eq!(
            report_mixed.safety_and_lint.removed_allows,
            vec!["allow(dead_code)"]
        );
    }

    #[test]
    fn catches_gutted_test_body_added_ignore_and_unrelated_literal_collision() {
        let base = r#"
#[cfg(test)]
mod tests {
    #[test]
    fn stays_same_name() {
        assert_eq!(1 + 2, 3);
    }
    #[test]
    fn removed_one() {
        assert_eq!(10, 10);
    }
}
"#;
        let head = r#"
#[cfg(test)]
mod tests {
    #[test]
    #[ignore]
    fn stays_same_name() {}
    #[test]
    fn unrelated_new() {
        assert_eq!(99, 99);
    }
}
"#;
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/lib.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/lib.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_eq!(report.tests.modified.len(), 1);
        assert!(report.tests.modified[0].body_changed);
        assert_eq!(report.tests.modified[0].attrs_added, vec!["ignore"]);
        // Distinct literals must NOT pair `removed_one` with `unrelated_new` as a same-body rename!
        assert!(report.tests.renamed.is_empty());
        assert_eq!(report.tests.removed, vec!["src::tests::removed_one"]);
        assert_eq!(report.tests.added, vec!["src::tests::unrelated_new"]);
        assert_ne!(report.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn catches_external_test_mod_sleeps_cfg_attr_allows_and_cargo_metadata_and_parse_errors() {
        let head_lib = "#[cfg(test)]\nmod extra_helpers;\n#[cfg_attr(unix, allow(dead_code))]\n#[cfg_attr(unix, expect(clippy::all))]\n#[cfg_attr(all(), unsafe(no_mangle))]\npub fn g() {}\n";
        let head_helper = "use std::thread::sleep;\n#[bench]\nfn b1() { sleep(std::time::Duration::from_millis(1)); tokio::time::sleep(d); libc::usleep(1); async_io::Timer::after(d); }\n";
        let base_toml = "[package]\nname = \"x\"\nautotests = true\n[features]\na = []\n";
        let head_toml = "[package]\nname = \"x\"\nautotests = false\n[features]\na = [\"b\"]\n[patch.crates-io]\nfoo = { path = \"../foo\" }\n";
        let bad_toml = "[broken = ";
        let base_lock = "[[package]]\nname = \"p\"\nversion = \"1.0.0\"\nchecksum = \"aaa\"\n";
        let head_lock = "[[package]]\nname = \"p\"\nversion = \"1.0.0\"\nchecksum = \"bbb\"\n";

        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("Cargo.toml".into(), base_toml.into()),
                ("Cargo.lock".into(), base_lock.into()),
            ]),
            head_files: BTreeMap::from([
                ("src/lib.rs".into(), head_lib.into()),
                ("src/extra_helpers.rs".into(), head_helper.into()),
                ("Cargo.toml".into(), head_toml.into()),
                ("crates/bad/Cargo.toml".into(), bad_toml.into()),
                ("Cargo.lock".into(), head_lock.into()),
            ]),
            ..Default::default()
        });
        assert_eq!(report.tests.head_count, 1);
        assert_eq!(report.safety_and_lint.test_sleeps.head, 4);
        assert_eq!(report.safety_and_lint.allow_attrs.head, 1);
        assert_eq!(report.safety_and_lint.expect_attrs.head, 1);
        assert_eq!(report.safety_and_lint.unsafe_usages.head, 1);
        assert!(!report.dependencies.cargo_toml_changed.is_empty());
        assert!(!report.dependencies.cargo_toml_added.is_empty());
        assert_eq!(report.dependencies.cargo_lock_changed.len(), 1);
        assert_eq!(
            report.dependencies.cargo_lock_changed[0]
                .after_checksum
                .as_deref(),
            Some("bbb")
        );
        assert_eq!(report.dependencies.parse_errors.len(), 1);
    }

    #[test]
    fn parity_handles_three_dot_merge_base_and_numstat_directions() {
        let dir = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| {
            let out = Command::new("git")
                .arg("-C")
                .arg(dir.path())
                .args(args)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "noreply@example.invalid")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "noreply@example.invalid")
                .output()
                .unwrap();
            assert!(out.status.success(), "{args:?}: {:?}", out);
        };
        run(&["init", "-b", "main"]);
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/lib.rs"), "pub fn base() {}\n").unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "base"]);

        run(&["checkout", "-b", "feat"]);
        std::fs::write(
            dir.path().join("src/lib.rs"),
            "pub fn base() {}\npub fn feat() {}\npub fn feat2() {}\n",
        )
        .unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "feat"]);

        run(&["checkout", "main"]);
        std::fs::write(dir.path().join("src/main_only.rs"), "pub fn m() {}\n").unwrap();
        run(&["add", "."]);
        run(&["commit", "-m", "main diverge"]);

        // Three-dot `main...feat` compares merge-base..feat (excludes `main_only.rs`!).
        let three = parity(dir.path(), "main...feat").unwrap();
        assert!(
            three
                .files_changed
                .iter()
                .all(|f| f.path != "src/main_only.rs")
        );
        assert_eq!(three.files_changed[0].added_lines, 2);
        assert_eq!(three.files_changed[0].removed_lines, 0);
    }

    #[test]
    fn honest_module_and_submod_rename_is_pure_move_and_unmounted_rename_is_rewrite() {
        let mod_src = "#[cfg(test)]\nmod tests;\npub fn compute(v: i32) -> i32 {\n    v + 1\n}\n";
        let tests_src = "use super::compute;\n#[test]\nfn checks_compute() {\n    assert_eq!(compute(2), 3);\n}\n";

        // Honest byte-identical rename: src/a.rs + src/a/tests.rs -> src/b.rs + src/b/tests.rs
        let renamed = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("src/a.rs".into(), mod_src.into()),
                ("src/a/tests.rs".into(), tests_src.into()),
            ]),
            head_files: BTreeMap::from([
                ("src/b.rs".into(), mod_src.into()),
                ("src/b/tests.rs".into(), tests_src.into()),
            ]),
            ..Default::default()
        });
        assert_eq!(
            renamed.move_analysis.kind,
            ChangeKind::PureMove,
            "honest module + test submodule rename must be PureMove: {:?}",
            renamed.move_analysis
        );

        // Dropping `#[cfg(test)] mod tests;` in src/b.rs leaves src/b/tests.rs unmounted -> Rewrite!
        let unmounted_mod_src = "pub fn compute(v: i32) -> i32 {\n    v + 1\n}\n";
        let unmounted = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("src/a.rs".into(), mod_src.into()),
                ("src/a/tests.rs".into(), tests_src.into()),
            ]),
            head_files: BTreeMap::from([
                ("src/b.rs".into(), unmounted_mod_src.into()),
                ("src/b/tests.rs".into(), tests_src.into()),
            ]),
            ..Default::default()
        });
        assert_eq!(unmounted.move_analysis.kind, ChangeKind::Rewrite);
    }

    #[test]
    fn dropped_plain_mod_decl_vetoes_pure_move_even_with_100pct_matched_body() {
        let moved_body = "pub fn stable() -> i32 {\n    let a = 1;\n    let b = 2;\n    a + b\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("src/a.rs".into(), moved_body.into()),
                (
                    "tests/integration/main.rs".into(),
                    "mod foo;\nmod bar;\n".into(),
                ),
            ]),
            head_files: BTreeMap::from([
                ("src/b.rs".into(), moved_body.into()),
                ("tests/integration/main.rs".into(), "mod foo;\n".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(report.move_analysis.move_ratio_pct, 100);
        assert_eq!(report.move_analysis.kind, ChangeKind::Rewrite);
        assert!(
            report
                .move_analysis
                .reasons
                .iter()
                .any(|r| r.contains("dropped mod `bar`")),
            "{:?}",
            report.move_analysis.reasons
        );
    }

    #[test]
    fn large_move_with_small_body_edit_is_never_pure_move() {
        let filler = (0..400)
            .map(|i| format!("    let v_{i} = {i};"))
            .collect::<Vec<_>>()
            .join("\n");
        let base_deref = format!("pub fn bump(x: &mut i32) {{\n    *x += 1;\n{filler}\n}}\n");
        let head_deref =
            format!("pub fn bump(x: &mut i32) {{\n    *x += 2;\n    *x += 3;\n{filler}\n}}\n");
        let deref_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_deref)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_deref)]),
            ..Default::default()
        });
        assert!(deref_rep.move_analysis.move_ratio_pct >= 95);
        assert_ne!(deref_rep.move_analysis.kind, ChangeKind::PureMove);

        let base_branch =
            format!("pub fn cond(x: i32) {{\n    if x > 0 {{\n{filler}\n    }}\n}}\n");
        let head_branch =
            format!("pub fn cond(x: i32) {{\n    if x >= 0 {{ other(); }}\n{filler}\n}}\n");
        let branch_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_branch)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_branch)]),
            ..Default::default()
        });
        assert!(branch_rep.move_analysis.move_ratio_pct >= 95);
        assert_ne!(branch_rep.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_dep_drift() {
        let body = "pub fn f() -> i32 {\n    let x = 1;\n    x + 1\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("src/a.rs".into(), body.into()),
                (
                    "Cargo.toml".into(),
                    "[dependencies]\nserde = \"1\"\n".into(),
                ),
            ]),
            head_files: BTreeMap::from([
                ("src/b.rs".into(), body.into()),
                (
                    "Cargo.toml".into(),
                    "[dependencies]\nserde = \"1\"\nanyhow = \"1\"\n".into(),
                ),
            ]),
            ..Default::default()
        });
        assert_eq!(report.move_analysis.move_ratio_pct, 100);
        assert_ne!(report.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_pub_drift_and_pub_fields_variants_trait_items() {
        // Isolated 100%-body-matched move where ONLY a glue `pub use` external re-export changes.
        let body = "pub fn f() -> i32 {\n    let x = 1;\n    x + 1\n}\n";
        let isolated = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), body.into())]),
            head_files: BTreeMap::from([(
                "src/b.rs".into(),
                format!("pub use ext_crate::Thing;\n{body}"),
            )]),
            ..Default::default()
        });
        assert_eq!(isolated.move_analysis.move_ratio_pct, 100);
        assert_eq!(isolated.api_surface.pub_items.delta, 1);
        assert_ne!(isolated.move_analysis.kind, ChangeKind::PureMove);

        // Pub struct field addition, pub enum variant addition, pub trait method addition.
        let base_api = "\
pub struct S {
    pub a: u32,
}
pub enum E {
    One,
}
pub trait T {
    fn first(&self);
}
";
        let head_api = "\
pub struct S {
    pub a: u32,
    pub b: String,
}
pub enum E {
    One,
    Two(u8),
}
pub trait T {
    fn first(&self);
    fn second(&self) -> bool;
}
";
        let api_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/lib.rs".into(), base_api.into())]),
            head_files: BTreeMap::from([("src/lib.rs".into(), head_api.into())]),
            ..Default::default()
        });
        assert_eq!(api_rep.api_surface.pub_items.delta, 3);
        assert_ne!(api_rep.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_attr_drift_expect_swap_and_forbid_removal() {
        // Isolated 100%-body-matched move where ONLY glue `#[cfg(test)]` is dropped.
        let base = "#[cfg(test)]\nfn helper() -> i32 {\n    42\n}\n";
        let head = "fn helper() -> i32 {\n    42\n}\n";
        let isolated = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/b.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_eq!(isolated.move_analysis.move_ratio_pct, 100);
        assert_eq!(isolated.api_surface.cfg_attrs.delta, -1);
        assert_ne!(isolated.move_analysis.kind, ChangeKind::PureMove);

        // `#[expect(a)]` -> `#[expect(b)]` swap and `#![forbid(unsafe_code)]` removal.
        let filler = (0..100)
            .map(|i| format!("    let x_{i} = {i};"))
            .collect::<Vec<_>>()
            .join("\n");
        let base_lint =
            format!("#![forbid(unsafe_code)]\n#[expect(dead_code)]\npub fn f() {{\n{filler}\n}}\n");
        let head_lint = format!("#[expect(unused_variables)]\npub fn f() {{\n{filler}\n}}\n");
        let lint_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_lint)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_lint)]),
            ..Default::default()
        });
        assert_eq!(
            lint_rep.safety_and_lint.added_expects,
            vec!["expect(unused_variables)"]
        );
        assert_eq!(
            lint_rep.safety_and_lint.removed_expects,
            vec!["expect(dead_code)"]
        );
        assert_eq!(
            lint_rep.safety_and_lint.removed_lint_guards,
            vec!["forbid(unsafe_code)"]
        );
        assert!(
            lint_rep
                .move_analysis
                .reasons
                .iter()
                .any(|r| r.contains("unsafe_code"))
        );
        assert!(
            lint_rep
                .move_analysis
                .reasons
                .iter()
                .any(|r| r.contains("lint attributes"))
        );
        assert_ne!(lint_rep.move_analysis.kind, ChangeKind::PureMove);

        // Isolated `#[expect(a)]` -> `#[expect(b)]` swap (count 1 -> 1) must also trigger lint-attr reason.
        let base_exp = format!("#[expect(dead_code)]\npub fn f() {{\n{filler}\n}}\n");
        let head_exp = format!("#[expect(unused_variables)]\npub fn f() {{\n{filler}\n}}\n");
        let exp_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_exp)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_exp)]),
            ..Default::default()
        });
        assert_eq!(exp_rep.safety_and_lint.expect_attrs.delta, 0);
        assert!(
            exp_rep
                .move_analysis
                .reasons
                .iter()
                .any(|r| r.contains("lint attributes")),
            "{:?}",
            exp_rep.move_analysis.reasons
        );
        assert_ne!(exp_rep.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_safety_drift_and_unsafe_body_edit() {
        // Isolated 100%-body-matched move where ONLY a `// SAFETY:` comment is removed.
        let base =
            "// SAFETY: valid pointer\npub fn read(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n";
        let head = "pub fn read(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n";
        let isolated = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/b.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_eq!(isolated.move_analysis.move_ratio_pct, 100);
        assert_eq!(isolated.safety_and_lint.safety_comments.delta, -1);
        assert_ne!(isolated.move_analysis.kind, ChangeKind::PureMove);

        // Moving a statement into `unsafe { ... }` keeps body lines 100% matched AND unsafe count
        // 1->1, so ONLY `unsafe_bodies_neutral` catches the widened unsafe block!
        let base_widen = "pub fn f(p: *const u8) -> u8 {\n    let a = 1u8;\n    unsafe {\n        *p + a\n    }\n}\n";
        let head_widen = "pub fn f(p: *const u8) -> u8 {\n    unsafe {\n        let a = 1u8;\n        *p + a\n    }\n}\n";
        let widen_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_widen.into())]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_widen.into())]),
            ..Default::default()
        });
        assert_eq!(widen_rep.move_analysis.move_ratio_pct, 100);
        assert_eq!(widen_rep.safety_and_lint.unsafe_usages.delta, 0);
        assert_ne!(widen_rep.move_analysis.kind, ChangeKind::PureMove);

        // Changing `unsafe { *p }` -> `unsafe { *q }` keeps unsafe count 1->1, yet must veto PureMove!
        let filler = (0..100)
            .map(|i| format!("    let x_{i} = {i};"))
            .collect::<Vec<_>>()
            .join("\n");
        let base_u = format!(
            "pub fn read(p: *const u8, q: *const u8) -> u8 {{\n{filler}\n    let _ = q;\n    unsafe {{ *p }}\n}}\n"
        );
        let head_u = format!(
            "pub fn read(p: *const u8, q: *const u8) -> u8 {{\n{filler}\n    let _ = p;\n    unsafe {{ *q }}\n}}\n"
        );
        let u_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_u)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_u)]),
            ..Default::default()
        });
        assert_eq!(u_rep.safety_and_lint.unsafe_usages.delta, 0);
        assert_ne!(u_rep.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_sleep_drift() {
        // Adding `use std::thread::sleep;` (skipped as glue!) turns `sleep(d);` in a test file
        // into a real test sleep while keeping body lines 100% matched!
        let base = "fn sleep(_d: u64) {}\n#[test]\nfn t() {\n    sleep(1);\n}\n";
        let head =
            "use std::thread::sleep;\nfn sleep(_d: u64) {}\n#[test]\nfn t() {\n    sleep(1);\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("tests/a.rs".into(), base.into())]),
            head_files: BTreeMap::from([("tests/b.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_eq!(report.move_analysis.move_ratio_pct, 100);
        assert_eq!(report.safety_and_lint.test_sleeps.delta, 1);
        assert_ne!(report.move_analysis.kind, ChangeKind::PureMove);
    }

    #[test]
    fn isolated_pure_move_veto_zero_test_drift_moved_gutted_ignored_and_semi_sig() {
        // 1a. Moving `#[test]` from `fn t1` to `fn helper` keeps body lines 100% matched ->
        // ONLY `zero_test_drift` catches it!
        let base_move_attr = "\
#[test]
fn t1() {
    assert_eq!(1, 1);
}
fn helper() {
    assert_eq!(2, 2);
}
";
        let head_move_attr = "\
fn t1() {
    assert_eq!(1, 1);
}
#[test]
fn helper() {
    assert_eq!(2, 2);
}
";
        let attr_move_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("tests/a.rs".into(), base_move_attr.into())]),
            head_files: BTreeMap::from([("tests/b.rs".into(), head_move_attr.into())]),
            ..Default::default()
        });
        assert_eq!(attr_move_rep.move_analysis.move_ratio_pct, 100);
        assert_eq!(attr_move_rep.tests.delta, 0);
        assert_ne!(attr_move_rep.move_analysis.kind, ChangeKind::PureMove);

        // 1b. Swapping interior line between `#[test] fn t1` and `fn helper` keeps body lines
        // 100% matched and tests delta 0, so ONLY `renamed[].same_body == false` catches it!
        let base_same_body = "\
#[test]
fn t1() {
    assert_eq!(1, 1);
}
fn helper() {
    assert_eq!(2, 2);
}
";
        let head_same_body = "\
#[test]
fn t1() {
    assert_eq!(2, 2);
}
fn helper() {
    assert_eq!(1, 1);
}
";
        let same_body_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("tests/a.rs".into(), base_same_body.into())]),
            head_files: BTreeMap::from([("tests/b.rs".into(), head_same_body.into())]),
            ..Default::default()
        });
        assert_eq!(same_body_rep.move_analysis.move_ratio_pct, 100);
        assert!(same_body_rep.tests.added.is_empty());
        assert!(same_body_rep.tests.removed.is_empty());
        assert!(same_body_rep.tests.modified.is_empty());
        assert!(same_body_rep.tests.renamed.iter().any(|r| !r.same_body));
        assert_ne!(same_body_rep.move_analysis.kind, ChangeKind::PureMove);

        // 2. Test moved AND gutted (`same_body == false`) -> NOT PureMove.
        let filler = (0..100)
            .map(|i| format!("pub fn f_{i}() -> i32 {{ {i} }}"))
            .collect::<Vec<_>>()
            .join("\n");
        let base_gut =
            format!("{filler}\n#[test]\nfn checks() {{\n    assert_eq!(f_0(), 0);\n}}\n");
        let head_gut = format!("{filler}\n#[test]\nfn checks() {{}}\n");
        let gut_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_gut)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_gut)]),
            ..Default::default()
        });
        assert!(gut_rep.tests.renamed.iter().any(|r| !r.same_body));
        assert_ne!(gut_rep.move_analysis.kind, ChangeKind::PureMove);

        // 3. Test moved AND given `#[ignore]` -> NOT PureMove, flagged in `tests.modified`.
        let base_ign =
            format!("{filler}\n#[test]\nfn checks() {{\n    assert_eq!(f_0(), 0);\n}}\n");
        let head_ign = format!(
            "{filler}\n#[test]\n#[ignore]\nfn checks() {{\n    assert_eq!(f_0(), 0);\n}}\n"
        );
        let ign_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base_ign)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_ign)]),
            ..Default::default()
        });
        assert!(
            ign_rep
                .tests
                .modified
                .iter()
                .any(|m| m.attrs_added.iter().any(|a| a == "ignore")),
            "{:?}",
            ign_rep.tests
        );
        assert_ne!(ign_rep.move_analysis.kind, ChangeKind::PureMove);

        // 4. Test whose signature contains `;` (`[u8; 4]`) gutted in place -> body hash != 0,
        // so gutting is caught in `tests.modified`!
        let base_arr = "#[test]\nfn with_arr() {\n    let _: [u8; 4] = [0; 4];\n}\n#[test]\nfn sig_arr(_x: [u8; 4]) {\n    assert_eq!(1 + 1, 2);\n}\n";
        let head_arr = "#[test]\nfn with_arr() {\n    let _: [u8; 4] = [0; 4];\n}\n#[test]\nfn sig_arr(_x: [u8; 4]) {}\n";
        let arr_rep = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("tests/arr.rs".into(), base_arr.into())]),
            head_files: BTreeMap::from([("tests/arr.rs".into(), head_arr.into())]),
            ..Default::default()
        });
        assert_eq!(arr_rep.tests.modified.len(), 1);
        assert!(arr_rep.tests.modified[0].body_changed);
        assert_eq!(arr_rep.tests.modified[0].name, "tests::arr::sig_arr");
    }

    #[test]
    fn detects_d9_sleep_forms_cargo_metadata_and_eof_attr_without_panicking() {
        let head_test = "\
use std::thread::sleep as nap;
#[test]
fn sleeps_every_way(_arr: [u8; 4]) {
    ::std::thread::sleep(d);
    std::thread::sleep_ms(5);
    nap(d);
    std::thread::sleep(d);
}
";
        let base_toml = "\
[package]
name = \"demo\"
edition = \"2021\"

[workspace]
members = [\"a\"]
default-members = [\"a\"]

[lib]
test = true

[[bench]]
name = \"perf\"
harness = true

[profile.release]
opt-level = 3
";
        let head_toml = "\
[package]
name = \"demo\"
edition = \"2024\"

[workspace]
members = [\"a\"]
default-members = [\"b\"]

[lib]
test = false

[[bench]]
name = \"perf\"
harness = false

[profile.release]
opt-level = 2
";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                ("Cargo.toml".into(), base_toml.into()),
                ("src/eof.rs".into(), "#[".into()),
            ]),
            head_files: BTreeMap::from([
                ("src/lib.rs".into(), head_test.into()),
                ("Cargo.toml".into(), head_toml.into()),
                ("src/eof.rs".into(), "#![".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(report.safety_and_lint.test_sleeps.head, 4);
        let changed_sections: BTreeSet<&str> = report
            .dependencies
            .cargo_toml_changed
            .iter()
            .map(|c| c.section.as_str())
            .collect();
        for expected in ["package", "workspace", "lib", "bench", "profile.release"] {
            assert!(
                changed_sections.contains(expected),
                "missing Cargo.toml delta for section {expected:?}; got {changed_sections:?}"
            );
        }
    }

    #[test]
    fn dropping_mod_and_moving_file_into_unmounted_subdir_is_not_pure_move() {
        // R1: dropping `mod repo_budget;` in `tests/integration/main.rs` while moving
        // `tests/integration/repo_budget.rs` into an unmounted subdir (`attic/`) must NOT
        // pass as PureMove.
        let test_src = "#[test]\nfn checks_budget() {\n    assert_eq!(1 + 1, 2);\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([
                (
                    "tests/integration/main.rs".into(),
                    "mod repo_budget;\n".into(),
                ),
                ("tests/integration/repo_budget.rs".into(), test_src.into()),
            ]),
            head_files: BTreeMap::from([
                ("tests/integration/main.rs".into(), String::new()),
                (
                    "tests/integration/attic/repo_budget.rs".into(),
                    test_src.into(),
                ),
            ]),
            ..Default::default()
        });
        assert_ne!(
            report.move_analysis.kind,
            ChangeKind::PureMove,
            "moving a dropped submodule into an unmounted subdir must not be PureMove: {:?}",
            report.move_analysis
        );
        assert!(
            report
                .move_analysis
                .reasons
                .iter()
                .any(|r| r.contains("unmounted new Rust module")),
            "expected unmounted module reason, got {:?}",
            report.move_analysis.reasons
        );
    }

    #[test]
    fn multiline_string_starting_with_use_does_not_hide_edits() {
        // R2: a line inside a multi-line string literal starting with `use ` (with no `;`)
        // must NOT trigger multi-line import glue skipping and hide subsequent edits.
        let base = "pub fn doc() -> &'static str {\n    let s = \"\nuse the force\n\";\n    let x = 1;\n    let _ = x;\n    s\n}\n";
        let head = "pub fn doc() -> &'static str {\n    let s = \"\nuse the force\n\";\n    let x = 2;\n    let _ = x;\n    s\n}\n";
        let report = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base.into())]),
            head_files: BTreeMap::from([("src/b.rs".into(), head.into())]),
            ..Default::default()
        });
        assert_ne!(
            report.move_analysis.kind,
            ChangeKind::PureMove,
            "edit after multiline string line starting with `use ` must not be PureMove: {:?}",
            report.move_analysis
        );
    }

    #[test]
    fn pure_move_vetoes_isolated_added_or_removed_body_line_individually() {
        // Individually pins `unmatched_added == 0` (pure addition) and `unmatched_removed == 0`
        // (pure deletion) on a large move so neither guard can be mutated away independently.
        let body: String = (0..60).map(|i| format!("    let v_{i} = {i};\n")).collect();
        let base = format!("pub fn f() {{\n{body}}}\n");
        let head_added = format!("pub fn f() {{\n{body}    let extra = 999;\n}}\n");
        let rep_added = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base.clone())]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_added)]),
            ..Default::default()
        });
        assert_ne!(
            rep_added.move_analysis.kind,
            ChangeKind::PureMove,
            "single added body line must veto PureMove: {:?}",
            rep_added.move_analysis
        );

        let body_minus_one: String = (0..59).map(|i| format!("    let v_{i} = {i};\n")).collect();
        let head_removed = format!("pub fn f() {{\n{body_minus_one}}}\n");
        let rep_removed = analyze_parity(&ParityInput {
            base_files: BTreeMap::from([("src/a.rs".into(), base)]),
            head_files: BTreeMap::from([("src/b.rs".into(), head_removed)]),
            ..Default::default()
        });
        assert_ne!(
            rep_removed.move_analysis.kind,
            ChangeKind::PureMove,
            "single removed body line must veto PureMove: {:?}",
            rep_removed.move_analysis
        );
    }
}
