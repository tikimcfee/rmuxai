//! Practice View builder, CHANGELOG parser/appender, pure-Rust unified diff
//! applier, boundary-baseline check, and live-checkout-safe `edit_and_commit`
//! controller over [`agent_source::GitSource`].

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use agent_source::{BlobEntry, GitSource, PlumbingFileUpdate};
use agent_wire::{
    ChangelogEntry, PracticeBaseline, PracticeEditResponse, PracticeItem, PracticeView,
    RenderedSet, StoreCommit,
};
use anyhow::{Context, Result, bail};
use chrono::Utc;

use crate::render::{render_always_on, render_repo_overlay_for_identity};
use crate::repo_id::RepoIdentity;
use crate::snapshot::{PracticeLock, load_active_meta};
use crate::store::{IssueSeverity, PracticeStore, RuleScope};
use crate::validate_store_rel_path;

/// Git tag marking the security/approval boundary baseline.
pub const BOUNDARY_BASELINE_TAG: &str = "boundary-baseline-2026-12-09";

/// Maximum number of unpublished commits returned in [`PracticeView::unpublished`].
const MAX_UNPUBLISHED_COMMITS: usize = 50;

/// Reports whether `rel_path` touches the security/approval boundary
/// (`rules/30*` or `hooks/*`).
pub fn is_boundary_path(rel_path: &str) -> bool {
    let p = rel_path.trim().trim_start_matches("./");
    p.starts_with("rules/30") || p == "hooks" || p.starts_with("hooks/")
}

/// Reports whether `rel_path` is a safe, text-editable store path.
pub fn is_editable_store_path(rel_path: &str) -> bool {
    if validate_store_rel_path("practice path", rel_path).is_err() {
        return false;
    }
    if Path::new(rel_path)
        .components()
        .any(|c| c.as_os_str().to_str().is_none_or(|s| s.starts_with('.')))
    {
        return false;
    }
    matches!(
        Path::new(rel_path).extension().and_then(|e| e.to_str()),
        Some("md" | "toml")
    )
}

fn scope_label(scope: &RuleScope) -> String {
    match scope {
        RuleScope::Global => "global".to_string(),
        RuleScope::Host(h) => format!("host:{h}"),
        RuleScope::Repo(r) => format!("repo:{r}"),
        RuleScope::Place(p) => format!("place:{p}"),
    }
}

/// Parses `CHANGELOG.md` into structured [`ChangelogEntry`] records (file order).
pub fn parse_changelog(markdown: &str) -> Vec<ChangelogEntry> {
    let mut entries = Vec::new();
    let mut current_heading: Option<String> = None;
    let mut current_lines: Vec<&str> = Vec::new();

    let flush = |heading: String, lines: &[&str], out: &mut Vec<ChangelogEntry>| {
        let body = lines.join("\n").trim().to_string();
        let (version, date) = parse_heading_meta(&heading);
        let mut what = String::new();
        let mut why = String::new();
        let mut hypothesis = String::new();
        let mut measure = String::new();
        let mut results: Vec<String> = Vec::new();
        let mut active_field: Option<&'static str> = None;

        for line in lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix("- **")
                && let Some((raw_key, val)) = rest.split_once("**")
            {
                let key = raw_key.trim().trim_end_matches(':').to_ascii_lowercase();
                let val = val.trim_start_matches(':').trim();
                active_field = match key.as_str() {
                    "what" => {
                        push_field(&mut what, val);
                        Some("what")
                    }
                    "why" => {
                        push_field(&mut why, val);
                        Some("why")
                    }
                    "hypothesis" => {
                        push_field(&mut hypothesis, val);
                        Some("hypothesis")
                    }
                    "measure" => {
                        push_field(&mut measure, val);
                        Some("measure")
                    }
                    k if is_changelog_result_key(k) => {
                        if !val.is_empty() {
                            results.push(val.to_string());
                        }
                        Some("result")
                    }
                    _ => None,
                };
                continue;
            }
            // Continuation / nested bullet belonging to the preceding bold field.
            if line.starts_with("  ")
                && let Some(field) = active_field
            {
                let piece = trimmed.strip_prefix("- ").unwrap_or(trimmed);
                match field {
                    "what" => push_field(&mut what, piece),
                    "why" => push_field(&mut why, piece),
                    "hypothesis" => push_field(&mut hypothesis, piece),
                    "measure" => push_field(&mut measure, piece),
                    "result" => {
                        if let Some(last) = results.last_mut() {
                            push_field(last, piece);
                        } else if !piece.is_empty() {
                            results.push(piece.to_string());
                        }
                    }
                    _ => {}
                }
            } else if trimmed.starts_with("- ") {
                active_field = None;
            }
        }

        let result = results.join("\n");
        let measure_open = !measure.is_empty() && result.is_empty();
        out.push(ChangelogEntry {
            heading,
            version,
            date,
            what,
            why,
            hypothesis,
            measure,
            result,
            measure_open,
            body,
        });
    };

    for line in markdown.lines() {
        if let Some(h) = line.strip_prefix("## ") {
            if let Some(prev) = current_heading.take() {
                flush(prev, &current_lines, &mut entries);
                current_lines.clear();
            }
            current_heading = Some(h.trim().to_string());
        } else if current_heading.is_some() {
            current_lines.push(line);
        }
    }
    if let Some(prev) = current_heading {
        flush(prev, &current_lines, &mut entries);
    }
    entries
}

fn is_changelog_result_key(key: &str) -> bool {
    let base = key.split('(').next().unwrap_or(key).trim();
    base.split(|c: char| !c.is_ascii_alphanumeric())
        .any(|w| w == "result" || w == "results")
}

fn push_field(dst: &mut String, piece: &str) {
    let piece = piece.trim();
    if piece.is_empty() {
        return;
    }
    if !dst.is_empty() {
        dst.push('\n');
    }
    dst.push_str(piece);
}

fn parse_heading_meta(heading: &str) -> (String, String) {
    let mut version = String::new();
    let mut date = String::new();
    let head = heading.trim();
    if let Some((before, rest)) = head.split_once('(')
        && let Some((inside, _)) = rest.split_once(')')
    {
        date = inside.trim().to_string();
        let b = before.trim();
        if b.starts_with('v') && b[1..].chars().all(|c| c.is_ascii_digit()) && b.len() > 1 {
            version = b.to_string();
        }
    } else if head.starts_with('v')
        && head[1..].chars().all(|c| c.is_ascii_digit())
        && head.len() > 1
    {
        version = head.to_string();
    }
    (version, date)
}

/// Appends `- <person>, <date>: <rel_path>: <why>` under a trailing `## Unreleased`
/// section (creating `## Unreleased` when the last `## ` section is different).
pub fn append_changelog_stub(
    existing: &str,
    person: &str,
    date: &str,
    rel_path: &str,
    why: &str,
) -> String {
    let last_heading = existing
        .lines()
        .filter_map(|l| l.strip_prefix("## ").map(str::trim))
        .next_back();
    let stub = format!("- {person}, {date}: {rel_path}: {why}\n");
    let mut out = existing.to_string();
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    if last_heading.is_some_and(|h| h.eq_ignore_ascii_case("unreleased")) {
        out.push_str(&stub);
    } else {
        if !out.is_empty() && !out.ends_with("\n\n") {
            out.push('\n');
        }
        out.push_str("## Unreleased\n");
        out.push_str(&stub);
    }
    out
}

/// Pure-Rust unified diff applier for `practice_proposal_answer { action: "accept" }`.
/// Returns an error prefixed with `"patch:"` when the diff is malformed or any
/// hunk does not match `original`.
pub fn apply_unified_diff(original: &str, patch: &str) -> Result<String> {
    #[derive(Debug, Clone, Copy)]
    enum Op<'a> {
        Context(&'a str, bool),
        Remove(&'a str, bool),
        Add(&'a str, bool),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum LastOp {
        Context,
        Remove,
        Add,
    }

    struct Hunk<'a> {
        old_start: usize,
        ops: Vec<Op<'a>>,
    }

    let mut hunks: Vec<Hunk<'_>> = Vec::new();
    let mut cur: Option<Hunk<'_>> = None;
    let mut last_op: Option<LastOp> = None;

    for raw_line in patch.split_inclusive('\n') {
        let had_nl = raw_line.ends_with('\n');
        let without_nl = raw_line.strip_suffix('\n').unwrap_or(raw_line);
        let line = without_nl.strip_suffix('\r').unwrap_or(without_nl);
        if let Some(rest) = line.strip_prefix("@@ ") {
            if let Some(h) = cur.take() {
                hunks.push(h);
            }
            let Some((range_part, _)) = rest.split_once(" @@") else {
                bail!("patch: malformed hunk header {line:?}");
            };
            let mut parts = range_part.split_whitespace();
            let old_part = parts
                .next()
                .and_then(|s| s.strip_prefix('-'))
                .ok_or_else(|| anyhow::anyhow!("patch: missing old range in {line:?}"))?;
            let old_start_str = old_part.split(',').next().unwrap_or(old_part);
            let old_start: usize = old_start_str
                .parse()
                .map_err(|_| anyhow::anyhow!("patch: invalid old line number in {line:?}"))?;
            cur = Some(Hunk {
                old_start,
                ops: Vec::new(),
            });
            last_op = None;
            continue;
        }
        if let Some(ref mut h) = cur {
            if let Some(s) = line.strip_prefix(' ') {
                h.ops.push(Op::Context(s, true));
                last_op = Some(LastOp::Context);
            } else if let Some(s) = line.strip_prefix('-') {
                h.ops.push(Op::Remove(s, true));
                last_op = Some(LastOp::Remove);
            } else if let Some(s) = line.strip_prefix('+') {
                h.ops.push(Op::Add(s, true));
                last_op = Some(LastOp::Add);
            } else if line.starts_with('\\') {
                // `\ No newline at end of file` applies to the immediately preceding
                // context, remove, or add line in this hunk.
                if let (Some(_), Some(prev)) = (last_op, h.ops.last_mut()) {
                    match prev {
                        Op::Context(_, has_nl) | Op::Remove(_, has_nl) | Op::Add(_, has_nl) => {
                            *has_nl = false;
                        }
                    }
                }
            } else if line.is_empty() && !had_nl {
                // Trailing empty slice at end of patch string: ignore.
            } else if line.is_empty() {
                // Treat blank line inside hunk as empty context line.
                h.ops.push(Op::Context("", true));
                last_op = Some(LastOp::Context);
            } else {
                bail!("patch: unexpected hunk line {line:?}");
            }
        }
    }
    if let Some(h) = cur.take() {
        hunks.push(h);
    }
    if hunks.is_empty() {
        bail!("patch: no unified diff hunks found");
    }

    let line_ending = if original.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    let orig_lines: Vec<&str> = original.split_inclusive('\n').collect();
    fn split_line(raw: &str) -> (&str, bool) {
        if let Some(s) = raw.strip_suffix("\r\n") {
            (s, true)
        } else if let Some(s) = raw.strip_suffix('\n') {
            (s, true)
        } else {
            (raw, false)
        }
    }

    let mut out = String::with_capacity(original.len());
    let mut cursor = 0usize;

    for hunk in &hunks {
        let target_idx = hunk.old_start.saturating_sub(1);
        if target_idx < cursor {
            bail!(
                "patch: overlapping hunk at line {} (cursor already at {})",
                hunk.old_start,
                cursor + 1
            );
        }
        if target_idx > orig_lines.len() {
            bail!(
                "patch: hunk line {} past end of file ({} lines)",
                hunk.old_start,
                orig_lines.len()
            );
        }
        for raw in &orig_lines[cursor..target_idx] {
            out.push_str(raw);
        }
        cursor = target_idx;

        for op in &hunk.ops {
            match *op {
                Op::Context(expected, expected_nl) => {
                    let Some(&actual_raw) = orig_lines.get(cursor) else {
                        bail!("patch: context mismatch at EOF (expected {expected:?})");
                    };
                    let (actual_text, actual_nl) = split_line(actual_raw);
                    if actual_text != expected {
                        bail!(
                            "patch: context mismatch at line {}: expected {expected:?}, got {actual_text:?}",
                            cursor + 1
                        );
                    }
                    if !expected_nl && actual_nl {
                        bail!(
                            "patch: context newline mismatch at line {} (patch expected no trailing newline)",
                            cursor + 1
                        );
                    }
                    out.push_str(actual_raw);
                    cursor += 1;
                }
                Op::Remove(expected, expected_nl) => {
                    let Some(&actual_raw) = orig_lines.get(cursor) else {
                        bail!("patch: deletion mismatch at EOF (expected {expected:?})");
                    };
                    let (actual_text, actual_nl) = split_line(actual_raw);
                    if actual_text != expected {
                        bail!(
                            "patch: deletion mismatch at line {}: expected {expected:?}, got {actual_text:?}",
                            cursor + 1
                        );
                    }
                    if !expected_nl && actual_nl {
                        bail!(
                            "patch: deletion newline mismatch at line {} (patch expected no trailing newline)",
                            cursor + 1
                        );
                    }
                    cursor += 1;
                }
                Op::Add(added, with_nl) => {
                    out.push_str(added);
                    if with_nl {
                        out.push_str(line_ending);
                    }
                }
            }
        }
    }
    for raw in &orig_lines[cursor..] {
        out.push_str(raw);
    }
    Ok(out)
}

/// Builds the store-derived portion of [`PracticeView`] from `store_root` and
/// `data_dir` (caller fills `proposals`, `proposals_seq`, and `rubbing`).
pub fn build_store_view(
    store_root: &Path,
    data_dir: &Path,
    editable: bool,
) -> Result<PracticeView> {
    let store = PracticeStore::load(store_root)?;
    let active_meta = load_active_meta(data_dir);
    let published_ver = active_meta.as_ref().map_or(0, |m| m.practice_ver);
    let published_rev = active_meta
        .as_ref()
        .map_or_else(String::new, |m| m.git_rev.clone());

    let git = GitSource::open_if_present(store_root)?;
    let head = git
        .as_ref()
        .and_then(|g| g.head().ok().flatten())
        .unwrap_or_default();
    let head_entries: BTreeMap<String, BlobEntry> = if let Some(ref g) = git
        && !head.is_empty()
    {
        g.blob_entries_at(&head)
            .map(|m| m.into_iter().collect())
            .unwrap_or_default()
    } else {
        BTreeMap::new()
    };

    let baseline_rev = git
        .as_ref()
        .and_then(|g| g.resolve_commit(BOUNDARY_BASELINE_TAG).ok().flatten())
        .unwrap_or_default();
    let changed_since_baseline_set: BTreeSet<String> = if let Some(ref g) = git
        && !baseline_rev.is_empty()
        && !head.is_empty()
    {
        g.diff_names_between(&baseline_rev, &head, &[])
            .unwrap_or_default()
            .into_iter()
            .collect()
    } else {
        BTreeSet::new()
    };
    let changed_boundary_paths: Vec<String> = changed_since_baseline_set
        .iter()
        .filter(|p| is_boundary_path(p))
        .cloned()
        .collect();

    let published_full = if let Some(ref g) = git
        && !published_rev.is_empty()
    {
        g.resolve_commit(&published_rev)
            .ok()
            .flatten()
            .unwrap_or_default()
    } else {
        String::new()
    };
    let unpublished: Vec<StoreCommit> = if let Some(ref g) = git
        && !published_full.is_empty()
        && !head.is_empty()
        && !published_full.eq_ignore_ascii_case(&head)
    {
        g.commits_between(&published_full, &head, MAX_UNPUBLISHED_COMMITS)
            .unwrap_or_default()
            .into_iter()
            .map(|c| StoreCommit {
                sha: c.sha,
                by: c.author,
                at: c.at,
                subject: c.subject,
            })
            .collect()
    } else {
        Vec::new()
    };

    // Compute always-on rendered totals per set (global, host:<h>, repo:<r>).
    let rendered = compute_rendered_sets(&store, active_meta.as_ref());

    // Collect items across rules, overlays, hooks, skills, roles, profiles, and top-level docs.
    // Read file content AND blob OIDs from the same HEAD tree so `item.content`
    // and `item.blob` never skew against working-tree edits (fallback to disk
    // only when the store is not a git repo).
    let mut items: Vec<PracticeItem> = Vec::new();
    let read_file_content = |rel: &str| -> String {
        if let Some(ref g) = git {
            if let Some(entry) = head_entries.get(rel)
                && entry.mode == "100644"
                && let Ok(bytes) = g.read_blob(&entry.oid)
            {
                return String::from_utf8_lossy(&bytes).into_owned();
            }
            return String::new();
        }
        fs::read_to_string(store_root.join(rel)).unwrap_or_default()
    };
    let blob_of = |rel: &str| -> String {
        head_entries
            .get(rel)
            .filter(|e| e.mode == "100644")
            .map(|e| e.oid.clone())
            .unwrap_or_default()
    };
    let item_editable = |rel: &str| -> bool {
        editable
            && is_editable_store_path(rel)
            && (git.is_none() || head_entries.get(rel).is_some_and(|e| e.mode == "100644"))
    };

    for rule in &store.rules {
        let is_overlay = rule.rel_path.starts_with(&format!(
            "{}/",
            store.manifest.defaults.places_dir.trim_end_matches('/')
        ));
        let content = read_file_content(&rule.rel_path);
        let bytes = content.len() as u64;
        let rendered_bytes = if rule.trigger == "always" {
            rule.body.trim_end().len() as u64 + 2
        } else {
            0
        };
        items.push(PracticeItem {
            path: rule.rel_path.clone(),
            kind: if is_overlay {
                "overlay".to_string()
            } else {
                "rule".to_string()
            },
            title: if rule.title.is_empty() {
                rule.id.clone()
            } else {
                rule.title.clone()
            },
            scopes: rule.scopes.iter().map(scope_label).collect(),
            harnesses: rule.harnesses.clone(),
            priority: rule.priority,
            summary: rule.summary.clone(),
            bytes,
            rendered_bytes,
            content,
            blob: blob_of(&rule.rel_path),
            boundary: is_boundary_path(&rule.rel_path),
            changed_since_baseline: changed_since_baseline_set.contains(&rule.rel_path),
            editable: item_editable(&rule.rel_path),
        });
    }

    let hooks_rel = store.manifest.defaults.hooks_policy.clone();
    if store_root.join(&hooks_rel).is_file() {
        let content = read_file_content(&hooks_rel);
        let bytes = content.len() as u64;
        let summary = store
            .hooks
            .policies
            .iter()
            .map(|(id, p)| {
                format!(
                    "{id} ({}, {})",
                    p.action,
                    if p.enabled { "enabled" } else { "opt-in" }
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        let mut harnesses: BTreeSet<String> = BTreeSet::new();
        for p in store.hooks.policies.values() {
            for h in &p.harnesses {
                harnesses.insert(h.clone());
            }
        }
        items.push(PracticeItem {
            path: hooks_rel.clone(),
            kind: "hook".to_string(),
            title: "Declarative Hook Guardrails".to_string(),
            scopes: vec!["global".to_string()],
            harnesses: harnesses.into_iter().collect(),
            priority: 0,
            summary,
            bytes,
            rendered_bytes: 0,
            content,
            blob: blob_of(&hooks_rel),
            boundary: is_boundary_path(&hooks_rel),
            changed_since_baseline: changed_since_baseline_set.contains(&hooks_rel),
            editable: item_editable(&hooks_rel),
        });
    }

    for skill in &store.skills {
        let content = read_file_content(&skill.rel_path);
        let bytes = content.len() as u64;
        items.push(PracticeItem {
            path: skill.rel_path.clone(),
            kind: "skill".to_string(),
            title: skill.name.clone(),
            scopes: skill.scopes.iter().map(scope_label).collect(),
            harnesses: vec!["claude".to_string(), "agy".to_string()],
            priority: 0,
            summary: skill.description.clone(),
            bytes,
            rendered_bytes: 0,
            content,
            blob: blob_of(&skill.rel_path),
            boundary: is_boundary_path(&skill.rel_path),
            changed_since_baseline: changed_since_baseline_set.contains(&skill.rel_path),
            editable: item_editable(&skill.rel_path),
        });
    }

    for role in &store.roles {
        let content = read_file_content(&role.rel_path);
        let bytes = content.len() as u64;
        items.push(PracticeItem {
            path: role.rel_path.clone(),
            kind: "role".to_string(),
            title: role.name.clone(),
            scopes: vec!["global".to_string()],
            harnesses: vec!["claude".to_string(), "agy".to_string(), "aider".to_string()],
            priority: 0,
            summary: role.description.clone(),
            bytes,
            rendered_bytes: 0,
            content,
            blob: blob_of(&role.rel_path),
            boundary: is_boundary_path(&role.rel_path),
            changed_since_baseline: changed_since_baseline_set.contains(&role.rel_path),
            editable: item_editable(&role.rel_path),
        });
    }

    for profile in &store.profiles {
        let content = read_file_content(&profile.rel_path);
        let bytes = content.len() as u64;
        items.push(PracticeItem {
            path: profile.rel_path.clone(),
            kind: "doc".to_string(),
            title: profile.name.clone(),
            scopes: vec!["global".to_string()],
            harnesses: profile.harnesses.clone(),
            priority: 0,
            summary: profile.description.clone(),
            bytes,
            rendered_bytes: 0,
            content,
            blob: blob_of(&profile.rel_path),
            boundary: is_boundary_path(&profile.rel_path),
            changed_since_baseline: changed_since_baseline_set.contains(&profile.rel_path),
            editable: item_editable(&profile.rel_path),
        });
    }

    for (rel, title, summary) in [
        (
            store.manifest.defaults.index_file.as_str(),
            "Store Master Index",
            "Two-way verified catalog of every rule, overlay, hook, skill, and role",
        ),
        (
            "CHANGELOG.md",
            "Practice Changelog",
            "Append-only log of practice changes, hypotheses, measures, and results",
        ),
        (
            "README.md",
            "Practice Store README",
            "Store layout, ownership, and edit rules",
        ),
        (
            "practice.toml",
            "Practice Store Manifest",
            "Schema, budgets, places, repo aliases, and harness configuration",
        ),
    ] {
        if store_root.join(rel).is_file() {
            let content = read_file_content(rel);
            let bytes = content.len() as u64;
            items.push(PracticeItem {
                path: rel.to_string(),
                kind: "doc".to_string(),
                title: title.to_string(),
                scopes: vec!["global".to_string()],
                harnesses: Vec::new(),
                priority: 0,
                summary: summary.to_string(),
                bytes,
                rendered_bytes: 0,
                content,
                blob: blob_of(rel),
                boundary: is_boundary_path(rel),
                changed_since_baseline: changed_since_baseline_set.contains(rel),
                editable: item_editable(rel),
            });
        }
    }

    // Include every remaining editable/proposable store file (e.g. `places/README.md`
    // or other `.md`/`.toml` docs not covered by the structured loaders above) so
    // any file a proposal can target is also served as an item in the Practice view.
    let mut seen_paths: BTreeSet<String> = items.iter().map(|i| i.path.clone()).collect();
    let extra_paths: Vec<String> = if git.is_some() {
        head_entries
            .iter()
            .filter(|(rel, entry)| {
                entry.mode == "100644"
                    && is_editable_store_path(rel)
                    && !seen_paths.contains(rel.as_str())
            })
            .map(|(rel, _)| rel.clone())
            .collect()
    } else {
        let mut disk_paths = BTreeSet::new();
        collect_disk_editable_paths(store_root, store_root, &mut disk_paths);
        disk_paths
            .into_iter()
            .filter(|rel| !seen_paths.contains(rel.as_str()))
            .collect()
    };
    for rel in extra_paths {
        if !seen_paths.insert(rel.clone()) {
            continue;
        }
        let content = read_file_content(&rel);
        let bytes = content.len() as u64;
        let (title, summary) = extract_doc_title_and_summary(&rel, &content);
        items.push(PracticeItem {
            path: rel.clone(),
            kind: "doc".to_string(),
            title,
            scopes: vec!["global".to_string()],
            harnesses: Vec::new(),
            priority: 0,
            summary,
            bytes,
            rendered_bytes: 0,
            content,
            blob: blob_of(&rel),
            boundary: is_boundary_path(&rel),
            changed_since_baseline: changed_since_baseline_set.contains(&rel),
            editable: item_editable(&rel),
        });
    }

    // Order items by appearance in INDEX.md where present, then by kind & path.
    let index_text = store.index_markdown.as_deref().unwrap_or("");
    items.sort_by(|a, b| {
        let kind_rank = |k: &str| match k {
            "rule" => 0,
            "overlay" => 1,
            "hook" => 2,
            "skill" => 3,
            "role" => 4,
            _ => 5,
        };
        let pos_a = index_text.find(&a.path).unwrap_or(usize::MAX);
        let pos_b = index_text.find(&b.path).unwrap_or(usize::MAX);
        kind_rank(&a.kind)
            .cmp(&kind_rank(&b.kind))
            .then_with(|| pos_a.cmp(&pos_b))
            .then_with(|| a.priority.cmp(&b.priority))
            .then_with(|| a.path.cmp(&b.path))
    });

    let changelog_md = read_file_content("CHANGELOG.md");
    let changelog = parse_changelog(&changelog_md);

    Ok(PracticeView {
        store_id: store.manifest.store_id,
        head,
        proposals_seq: 0,
        published_ver,
        published_rev,
        unpublished,
        editable,
        budget_bytes: store.manifest.budgets.max_always_on_bytes as u64,
        rendered,
        items,
        changelog,
        baseline: PracticeBaseline {
            tag: BOUNDARY_BASELINE_TAG.to_string(),
            rev: baseline_rev,
            changed_boundary_paths,
        },
        proposals: Vec::new(),
        rubbing: Vec::new(),
    })
}

fn collect_disk_editable_paths(root: &Path, dir: &Path, out: &mut BTreeSet<String>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_disk_editable_paths(root, &path, out);
        } else if meta.is_file()
            && let Ok(rel) = path.strip_prefix(root)
            && let Some(rel_str) = rel.to_str()
        {
            let norm = rel_str.replace('\\', "/");
            if is_editable_store_path(&norm) {
                out.insert(norm);
            }
        }
    }
}

fn extract_doc_title_and_summary(rel: &str, content: &str) -> (String, String) {
    let mut title = String::new();
    let mut summary = String::new();
    let mut lines = content.lines().peekable();
    // Skip optional YAML frontmatter (`---` ... `---`).
    if lines.peek().is_some_and(|l| l.trim() == "---") {
        let _ = lines.next();
        for l in lines.by_ref() {
            if l.trim() == "---" {
                break;
            }
        }
    }
    for raw in lines {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if title.is_empty()
            && let Some(h) = line.strip_prefix("# ")
        {
            let h = h.trim();
            if !h.is_empty() {
                title = h.to_string();
                continue;
            }
        }
        if summary.is_empty() && !line.starts_with('#') && !line.starts_with("```") {
            summary = line.to_string();
            if !title.is_empty() {
                break;
            }
        }
    }
    if title.is_empty() {
        title = rel.to_string();
    }
    (title, summary)
}

fn compute_rendered_sets(
    store: &PracticeStore,
    meta: Option<&crate::snapshot::SnapshotMeta>,
) -> Vec<RenderedSet> {
    let mut out = Vec::new();
    let harness = "claude";
    let global = render_always_on(store, "", harness, meta);
    out.push(RenderedSet {
        set: "global".to_string(),
        harness: harness.to_string(),
        bytes: global.byte_len as u64,
    });

    let mut hosts: BTreeSet<String> = BTreeSet::new();
    let mut repos: BTreeSet<String> = BTreeSet::new();
    for rule in &store.rules {
        for s in &rule.scopes {
            if let Some(h) = s.host_name() {
                hosts.insert(h.to_string());
            }
            if let Some(r) = s.repo_name() {
                repos.insert(r.to_string());
            }
        }
    }
    for place in store.manifest.places.values() {
        for r in &place.repos {
            repos.insert(r.clone());
        }
    }
    for r in store.manifest.repos.keys() {
        repos.insert(r.clone());
    }

    for h in &hosts {
        let r = render_always_on(store, h, harness, meta);
        out.push(RenderedSet {
            set: format!("host:{h}"),
            harness: harness.to_string(),
            bytes: r.byte_len as u64,
        });
    }
    let ref_host = hosts.iter().next().map(String::as_str).unwrap_or("");
    let base_host_bytes = render_always_on(store, ref_host, harness, meta).byte_len;
    for repo in &repos {
        let id = RepoIdentity {
            repo_root: std::path::PathBuf::new(),
            git_common_dir: None,
            origin_slug: None,
            canonical_name: repo.clone(),
            candidates: vec![repo.clone()],
        };
        let ov = render_repo_overlay_for_identity(store, ref_host, harness, &id, meta);
        if ov.byte_len > 0 {
            out.push(RenderedSet {
                set: format!("repo:{repo}"),
                harness: harness.to_string(),
                bytes: (base_host_bytes + ov.byte_len) as u64,
            });
        }
    }
    out
}

/// Input to [`edit_and_commit`].
#[derive(Debug, Clone, Default)]
pub struct EditCommitInput {
    pub path: String,
    pub content: String,
    pub why: String,
    pub base_blob: String,
    /// Optional display name for the CHANGELOG stub and git commit attribution
    /// (falls back to the store repo's `git config user.name`, then `"person"`).
    pub author_name: String,
    /// Git author/committer email (optional; falls back to repo `user.email`).
    pub author_email: String,
    /// Optional proposer attribution (`agent@host` or `person@host`); when
    /// non-empty, appended as a `Proposed-by:` trailer on the commit message.
    pub proposed_by: String,
}

fn has_symlink_component(root: &Path, rel_path: &str) -> bool {
    let mut cur = root.to_path_buf();
    for comp in Path::new(rel_path).components() {
        cur.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&cur)
            && meta.file_type().is_symlink()
        {
            return true;
        }
    }
    false
}

/// Reads an editable store file's blob OID and UTF-8 content directly from
/// `HEAD` (never following working-tree symlinks or reading uncommitted text).
pub fn read_head_file(store_root: &Path, rel_path: &str) -> Result<(String, String)> {
    let rel_path = rel_path.trim();
    if !is_editable_store_path(rel_path) {
        bail!("path: {rel_path:?} is not an editable practice store file");
    }
    let git = GitSource::open(store_root).with_context(|| {
        format!(
            "not-store-host: {} is not a git practice store",
            store_root.display()
        )
    })?;
    let Some(head) = git.head()? else {
        bail!("path: practice store has no HEAD commit");
    };
    let entries = git.blob_entries_at(&head)?;
    let Some(entry) = entries.get(rel_path) else {
        bail!("path: {rel_path:?} is not tracked at HEAD");
    };
    if entry.mode != "100644" {
        bail!(
            "symlink: {rel_path:?} has git mode {} (expected regular file 100644)",
            entry.mode
        );
    }
    let bytes = git.read_blob(&entry.oid)?;
    let text = String::from_utf8(bytes)
        .with_context(|| format!("path: {rel_path:?} at HEAD is not valid UTF-8"))?;
    Ok((entry.oid.clone(), text))
}

/// Single commit controller for `practice_edit` and `practice_proposal_answer { accept }`.
///
/// Commits via pure git plumbing ([`agent_source::GitWriter::commit_files_cas`]):
/// 1. Validates editable store-relative path (`path:`), single-line `why:`, non-empty `base_blob`.
/// 2. Acquires `practice/.lock` (serialized with `publish`).
/// 3. Checks `HEAD` is on `main` (`branch:`), no symlink components (`symlink:`),
///    and touched paths (`<path>` and `CHANGELOG.md`) are clean (`dirty:`).
/// 4. Verifies `<path>` at `HEAD` has mode `100644` and blob OID == `base_blob` (`conflict:`).
/// 5. Resolves person attribution from `input.author_name` / store `git config user.name`.
/// 6. Builds the candidate tree in a temporary index, exports it to a temporary directory,
///    and runs full `PracticeStore::load` + `validate()` (`check:`) BEFORE moving `refs/heads/main`.
/// 7. Atomically advances `refs/heads/main` with compare-and-swap `update-ref` (`conflict:` if
///    `main` moved concurrently), then refreshes touched paths in the live checkout ONLY where
///    both index and working tree still match the pre-commit blobs (reporting any skipped
///    concurrently-edited path in `warning`). Never runs `publish` or git hooks.
pub fn edit_and_commit(
    store_root: &Path,
    data_dir: &Path,
    input: &EditCommitInput,
) -> Result<PracticeEditResponse> {
    let rel_path = input.path.trim();
    if !is_editable_store_path(rel_path) {
        bail!("path: {rel_path:?} is not an editable practice store file");
    }
    let why = input.why.trim();
    if why.is_empty() || why.contains('\n') || why.contains('\r') {
        bail!("why: practice edit requires a non-empty single-line reason");
    }
    let base_blob = input.base_blob.trim();
    if base_blob.is_empty() {
        bail!("conflict: base_blob is required");
    }

    let _lock = PracticeLock::acquire(data_dir)?;
    let git = GitSource::open(store_root).with_context(|| {
        format!(
            "not-store-host: {} is not a git practice store",
            store_root.display()
        )
    })?;

    let branch = git.current_line()?.unwrap_or_default();
    if branch != "main" {
        bail!(
            "branch: practice store HEAD is on {:?}, expected \"main\" (switch to main before editing)",
            if branch.is_empty() {
                "(detached)"
            } else {
                branch.as_str()
            }
        );
    }
    let Some(parent_head) = git.head()? else {
        bail!("path: practice store has no HEAD commit");
    };

    let editing_changelog = rel_path.eq_ignore_ascii_case("CHANGELOG.md");
    let touched: Vec<&str> = if editing_changelog {
        vec![rel_path]
    } else {
        vec![rel_path, "CHANGELOG.md"]
    };

    for p in &touched {
        if has_symlink_component(store_root, p) {
            bail!("symlink: {p:?} traverses or targets a symbolic link");
        }
    }

    let dirty = git.dirty_paths(&touched)?;
    if !dirty.is_empty() {
        bail!(
            "dirty: practice store has uncommitted changes in {} — commit or resolve them first",
            dirty.join(", ")
        );
    }

    let head_entries = git.blob_entries_at(&parent_head)?;
    let Some(target_entry) = head_entries.get(rel_path) else {
        bail!("path: {rel_path:?} is not tracked at HEAD");
    };
    if target_entry.mode != "100644" {
        bail!(
            "symlink: {rel_path:?} has git mode {} (expected regular file 100644)",
            target_entry.mode
        );
    }
    if !target_entry.oid.eq_ignore_ascii_case(base_blob) {
        bail!(
            "conflict: {rel_path} changed at HEAD (expected blob {}, store has {})",
            &base_blob[..base_blob.len().min(12)],
            &target_entry.oid[..target_entry.oid.len().min(12)],
        );
    }

    let (repo_name, repo_email) = git.user_identity()?;
    let author_name = if !input.author_name.trim().is_empty() {
        input.author_name.trim().to_string()
    } else if let Some(name) = repo_name {
        name
    } else {
        "person".to_string()
    };
    let author_email = if !input.author_email.trim().is_empty() {
        input.author_email.trim().to_string()
    } else {
        repo_email.unwrap_or_default()
    };

    let next_changelog: Option<(String, String)> = if !editing_changelog {
        let (old_cl_oid, existing_cl) = if let Some(cl_entry) = head_entries.get("CHANGELOG.md") {
            if cl_entry.mode != "100644" {
                bail!(
                    "symlink: CHANGELOG.md has git mode {} (expected regular file 100644)",
                    cl_entry.mode
                );
            }
            let bytes = git.read_blob(&cl_entry.oid)?;
            (
                cl_entry.oid.clone(),
                String::from_utf8_lossy(&bytes).into_owned(),
            )
        } else {
            (String::new(), String::new())
        };
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let updated = append_changelog_stub(&existing_cl, &author_name, &today, rel_path, why);
        Some((old_cl_oid, updated))
    } else {
        None
    };

    let mut updates = vec![PlumbingFileUpdate {
        rel_path,
        content: input.content.as_bytes(),
        expected_old_blob: Some(&target_entry.oid),
    }];
    if let Some((ref old_cl_oid, ref cl_text)) = next_changelog {
        updates.push(PlumbingFileUpdate {
            rel_path: "CHANGELOG.md",
            content: cl_text.as_bytes(),
            expected_old_blob: Some(old_cl_oid.as_str()),
        });
    }

    let mut commit_msg = format!("practice({rel_path}): {why}");
    let proposed_by = input.proposed_by.trim();
    if !proposed_by.is_empty() && !proposed_by.contains(['\n', '\r']) {
        commit_msg.push_str("\n\nProposed-by: ");
        commit_msg.push_str(proposed_by);
    }

    let outcome = git.writer().commit_files_cas(
        "main",
        &parent_head,
        &updates,
        &commit_msg,
        &author_name,
        &author_email,
        |export_dir| {
            let store = PracticeStore::load(export_dir).map_err(|e| {
                let msg = format!("{e:#}");
                if msg.starts_with("check:") {
                    anyhow::anyhow!(msg)
                } else {
                    anyhow::anyhow!("check: {msg}")
                }
            })?;
            let errs: Vec<String> = store
                .validate()
                .into_iter()
                .filter(|i| i.severity == IssueSeverity::Error)
                .map(|i| format!("{}: {}", i.path, i.message))
                .collect();
            if !errs.is_empty() {
                bail!("check: {}", errs.join("; "));
            }
            Ok(())
        },
    )?;

    let commit = outcome.commit;
    let warning = if outcome.skipped_worktree_paths.is_empty() {
        String::new()
    } else {
        format!(
            "commit {} landed on main, but left checkout untouched for {} (concurrently modified or symlink)",
            &commit[..commit.len().min(12)],
            outcome.skipped_worktree_paths.join(", ")
        )
    };

    let loosens_boundary_candidate = if is_boundary_path(rel_path) {
        match git.resolve_commit(BOUNDARY_BASELINE_TAG)? {
            Some(base_rev) => git
                .diff_names_between(&base_rev, &commit, &[rel_path])
                .map(|paths| !paths.is_empty())
                .unwrap_or(true),
            None => true,
        }
    } else {
        false
    };

    Ok(PracticeEditResponse {
        head: commit.clone(),
        commit,
        loosens_boundary_candidate,
        warning,
    })
}

/// Validates that `rel_path` exists in `store_root` (or in the active published
/// snapshot under `data_dir` on a leaf host).
pub fn validate_existing_store_path(
    store_root: Option<&Path>,
    data_dir: &Path,
    rel_path: &str,
) -> Result<()> {
    let rel_path = rel_path.trim();
    validate_store_rel_path("practice path", rel_path)?;
    if let Some(root) = store_root {
        if root.join(rel_path).is_file() {
            return Ok(());
        }
        bail!(
            "path: {rel_path:?} does not exist in practice store {}",
            root.display()
        );
    }
    let active_dir = crate::current_link(data_dir);
    if active_dir.is_dir() {
        if active_dir.join(rel_path).is_file() {
            return Ok(());
        }
        bail!("path: {rel_path:?} does not exist in active practice snapshot");
    }
    Ok(())
}

/// Resolves the current git blob SHA of `rel_path` at HEAD in `store_root` (empty if absent).
pub fn current_blob_at_head(store_root: &Path, rel_path: &str) -> Result<String> {
    let Some(git) = GitSource::open_if_present(store_root)? else {
        return Ok(String::new());
    };
    let ids = git.blob_ids()?;
    Ok(ids.get(rel_path).cloned().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test")
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn init_sample_store() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let store_dir = tmp.path().join("store");
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(store_dir.join("rules")).unwrap();
        fs::create_dir_all(store_dir.join("hooks")).unwrap();
        fs::create_dir_all(&data_dir).unwrap();

        fs::write(
            store_dir.join("practice.toml"),
            "schema_version = 1\nstore_id = \"test-practice\"\n",
        )
        .unwrap();
        fs::write(
            store_dir.join("INDEX.md"),
            "# Index\n\n- `rules/10-work.md`\n- `rules/30-security.md`\n- `hooks/policies.toml`\n- `stop-by-pid`\n",
        )
        .unwrap();
        fs::write(
            store_dir.join("rules/10-work.md"),
            "---\nid: work\ntitle: How to work\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\nsummary: Work rules\n---\n\n# How to work\n\nKeep batches small.\n",
        )
        .unwrap();
        fs::write(
            store_dir.join("rules/30-security.md"),
            "---\nid: security\ntitle: Security\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 30\nsummary: Security boundaries\n---\n\n# Security\n\nAsk before pushing.\n",
        )
        .unwrap();
        fs::write(
            store_dir.join("hooks/policies.toml"),
            "schema_version = 1\n\n[policies.stop-by-pid]\nenabled = true\naction = \"deny\"\nharnesses = [\"claude\", \"agy\"]\nkind = \"shell_deny_patterns\"\nsummary = \"Stop by PID only\"\n",
        )
        .unwrap();
        fs::write(
            store_dir.join("CHANGELOG.md"),
            "# Changelog\n\n## v7 (2026-12-09)\n- **What:** batching\n- **Hypothesis:** faster\n- **Measure:** time\n- **Early result (2026-12-09):** 1h\n\n## v8 (2026-12-09)\n- **What:** live smoke\n- **Hypothesis:** fewer bugs\n- **Measure:** post-landing bugs\n",
        )
        .unwrap();

        git(&store_dir, &["init", "-b", "main"]);
        git(&store_dir, &["add", "-A"]);
        git(&store_dir, &["commit", "-m", "initial store"]);
        git(&store_dir, &["tag", BOUNDARY_BASELINE_TAG]);
        (tmp, store_dir, data_dir)
    }

    #[test]
    fn changelog_parse_flags_open_measure_and_stub_appends_under_unreleased() {
        let md = "# Changelog\n\n## v7 (2026-12-09)\n- **What:** a\n- **Measure:** m1\n- **Early result (2026-12-09):** good\n\n## v8 (2026-12-09)\n- **What:**\n  - item 1\n  - item 2\n- **Hypothesis:** h2\n- **Measure:** m2\n- **Resulting:** incidental detail that is not a result\n- **Note (see result):** parenthetical mention is not a result\n\n## v9 (2026-12-09)\n- **What:** live smoke\n- **Measure:** post-landing bugs\n- **First result (2026-12-09, practice-view batch):** caught t230 before wall landed.\n\n## v10 (2026-12-09)\n- **What:** plain result test\n- **Measure:** latency\n- **Result:** 12ms p95.\n";
        let entries = parse_changelog(md);
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].version, "v7");
        assert!(!entries[0].measure_open);
        assert_eq!(entries[0].result, "good");
        assert_eq!(entries[1].version, "v8");
        assert_eq!(entries[1].what, "item 1\nitem 2");
        assert!(
            entries[1].measure_open,
            "Resulting: and Note (see result): must not close measure_open"
        );
        assert!(entries[1].result.is_empty());
        assert_eq!(entries[2].version, "v9");
        assert!(!entries[2].measure_open);
        assert_eq!(entries[2].result, "caught t230 before wall landed.");
        assert_eq!(entries[3].version, "v10");
        assert!(!entries[3].measure_open);
        assert_eq!(entries[3].result, "12ms p95.");

        let with_stub =
            append_changelog_stub(md, "person", "2026-12-09", "rules/10-work.md", "clarify");
        assert!(
            with_stub.contains("## Unreleased\n- person, 2026-12-09: rules/10-work.md: clarify\n")
        );
        let with_two = append_changelog_stub(
            &with_stub,
            "person",
            "2026-12-09",
            "rules/30-sec.md",
            "tighten",
        );
        assert_eq!(with_two.matches("## Unreleased").count(), 1);
        assert!(with_two.contains("- person, 2026-12-09: rules/30-sec.md: tighten\n"));
    }

    #[test]
    fn build_store_view_serves_every_proposable_file_including_places_readme() {
        let (_tmp, store_dir, data_dir) = init_sample_store();
        fs::create_dir_all(store_dir.join("places")).unwrap();
        fs::write(
            store_dir.join("places/README.md"),
            "# Place Overlays\n\nRepo-scoped rules live here.\n",
        )
        .unwrap();
        fs::write(store_dir.join(".hidden.md"), "# Ignored dotfile\n").unwrap();
        git(&store_dir, &["add", "places/README.md", ".hidden.md"]);
        git(&store_dir, &["commit", "-m", "add places README"]);

        let view = build_store_view(&store_dir, &data_dir, true).unwrap();
        let readme = view
            .items
            .iter()
            .find(|i| i.path == "places/README.md")
            .expect("places/README.md must be served as a PracticeItem");
        assert_eq!(readme.kind, "doc");
        assert_eq!(readme.title, "Place Overlays");
        assert_eq!(readme.summary, "Repo-scoped rules live here.");
        assert!(readme.editable);
        assert!(!readme.blob.is_empty());
        assert!(readme.content.contains("Repo-scoped rules live here."));
        assert!(
            !view.items.iter().any(|i| i.path == ".hidden.md"),
            "dotfiles are not editable/proposable and must not be served"
        );
    }

    #[test]
    fn unified_diff_applies_cleanly_and_rejects_mismatch() {
        let orig = "line1\nline2\nline3\nline4\n";
        let patch = "--- a/f.md\n+++ b/f.md\n@@ -1,4 +1,4 @@\n line1\n-line2\n+line2-edited\n line3\n line4\n";
        let got = apply_unified_diff(orig, patch).unwrap();
        assert_eq!(got, "line1\nline2-edited\nline3\nline4\n");

        // CRLF line endings are preserved even when the unified diff itself uses LF.
        let crlf_orig = "line1\r\nline2\r\nline3\r\n";
        let crlf_patch = "@@ -1,3 +1,3 @@\n line1\n-line2\n+line2-edited\n line3\n";
        assert_eq!(
            apply_unified_diff(crlf_orig, crlf_patch).unwrap(),
            "line1\r\nline2-edited\r\nline3\r\n"
        );

        // `\ No newline at end of file` on removed line -> replacement gets trailing newline.
        let no_nl = "a\nb";
        let add_nl_patch = "@@ -1,2 +1,2 @@\n a\n-b\n\\ No newline at end of file\n+c\n";
        assert_eq!(apply_unified_diff(no_nl, add_nl_patch).unwrap(), "a\nc\n");

        // `\ No newline at end of file` on added line -> strips trailing newline.
        let with_nl = "a\nb\n";
        let strip_nl_patch = "@@ -1,2 +1,2 @@\n a\n-b\n+c\n\\ No newline at end of file\n";
        assert_eq!(apply_unified_diff(with_nl, strip_nl_patch).unwrap(), "a\nc");

        // `\ No newline at end of file` on context line preserves missing trailing newline.
        let ctx_no_nl_patch = "@@ -1,2 +1,2 @@\n-a\n+x\n b\n\\ No newline at end of file\n";
        assert_eq!(apply_unified_diff(no_nl, ctx_no_nl_patch).unwrap(), "x\nb");

        let bad_patch = "@@ -1,3 +1,3 @@\n line1\n-wrong\n+new\n line3\n";
        let err = apply_unified_diff(orig, bad_patch).unwrap_err();
        assert!(format!("{err:#}").starts_with("patch:"), "{err:#}");
    }

    #[test]
    fn build_store_view_and_edit_and_commit_enforces_branch_dirty_conflict_and_check() {
        let (_tmp, store_dir, data_dir) = init_sample_store();
        let pub_res = crate::snapshot::publish(&store_dir, &data_dir, false).unwrap();
        assert_eq!(pub_res.meta.practice_ver, 1);

        let v0 = build_store_view(&store_dir, &data_dir, true).unwrap();
        assert_eq!(v0.store_id, "test-practice");
        assert_eq!(v0.published_ver, 1);
        assert!(v0.unpublished.is_empty());
        assert_eq!(v0.baseline.tag, BOUNDARY_BASELINE_TAG);
        assert!(v0.baseline.changed_boundary_paths.is_empty());
        assert_eq!(v0.changelog.len(), 2);
        assert!(!v0.changelog[0].measure_open);
        assert!(v0.changelog[1].measure_open);

        let work_item = v0
            .items
            .iter()
            .find(|i| i.path == "rules/10-work.md")
            .unwrap();
        assert!(!work_item.blob.is_empty());
        assert!(!work_item.boundary);
        let sec_item = v0
            .items
            .iter()
            .find(|i| i.path == "rules/30-security.md")
            .unwrap();
        assert!(sec_item.boundary);

        // 1. Stale base_blob -> conflict:
        let err = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/10-work.md".into(),
                content: work_item.content.clone(),
                why: "test conflict".into(),
                base_blob: "0000000000000000000000000000000000000000".into(),
                author_name: "Test".into(),
                author_email: "test".into(),
                proposed_by: String::new(),
            },
        )
        .unwrap_err();
        assert!(format!("{err:#}").starts_with("conflict:"), "{err:#}");

        // 2. Dirty touched file -> dirty:
        fs::write(store_dir.join("rules/10-work.md"), "dirty").unwrap();
        let err = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/10-work.md".into(),
                content: work_item.content.clone(),
                why: "test dirty".into(),
                base_blob: work_item.blob.clone(),
                author_name: "Test".into(),
                author_email: "test".into(),
                proposed_by: String::new(),
            },
        )
        .unwrap_err();
        assert!(format!("{err:#}").starts_with("dirty:"), "{err:#}");
        fs::write(store_dir.join("rules/10-work.md"), &work_item.content).unwrap();

        // 3. Invalid frontmatter -> check: and working tree restored cleanly!
        let err = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/10-work.md".into(),
                content: "---\nid: work\nscope: bogus:invalid\n---\nbody\n".into(),
                why: "broken".into(),
                base_blob: work_item.blob.clone(),
                author_name: "Test".into(),
                author_email: "test".into(),
                proposed_by: String::new(),
            },
        )
        .unwrap_err();
        assert!(format!("{err:#}").starts_with("check:"), "{err:#}");
        assert_eq!(
            fs::read_to_string(store_dir.join("rules/10-work.md")).unwrap(),
            work_item.content
        );

        // 4. Non-main branch -> branch:
        git(&store_dir, &["checkout", "-b", "other"]);
        let err = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/10-work.md".into(),
                content: work_item
                    .content
                    .replace("Keep batches small.", "Keep batches crisp."),
                why: "on wrong branch".into(),
                base_blob: work_item.blob.clone(),
                author_name: "Test".into(),
                author_email: "test".into(),
                proposed_by: String::new(),
            },
        )
        .unwrap_err();
        assert!(format!("{err:#}").starts_with("branch:"), "{err:#}");
        git(&store_dir, &["checkout", "main"]);

        // 5. Unrelated staged file stays untouched when editing rules/30-security.md!
        fs::write(store_dir.join("scratch.txt"), "unrelated\n").unwrap();
        git(&store_dir, &["add", "scratch.txt"]);

        let edited = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/30-security.md".into(),
                content: sec_item
                    .content
                    .replace("Ask before pushing.", "Always ask before pushing."),
                why: "clarify push approval".into(),
                base_blob: sec_item.blob.clone(),
                author_name: "Test".into(),
                author_email: "test".into(),
                proposed_by: String::new(),
            },
        )
        .unwrap();
        assert!(edited.loosens_boundary_candidate);
        assert_ne!(edited.head, v0.head);

        // Verify scratch.txt was NOT included in the commit!
        let committed_files = git(
            &store_dir,
            &["show", "--name-only", "--format=", &edited.commit],
        );
        assert!(
            committed_files.contains("rules/30-security.md"),
            "{committed_files}"
        );
        assert!(
            committed_files.contains("CHANGELOG.md"),
            "{committed_files}"
        );
        assert!(
            !committed_files.contains("scratch.txt"),
            "{committed_files}"
        );

        // View now shows 1 unpublished commit and rules/30-security.md changed since baseline!
        let v1 = build_store_view(&store_dir, &data_dir, true).unwrap();
        assert_eq!(v1.head, edited.head);
        assert_eq!(v1.unpublished.len(), 1);
        assert_eq!(v1.unpublished[0].sha, edited.commit);
        assert_eq!(
            v1.baseline.changed_boundary_paths,
            vec!["rules/30-security.md"]
        );

        // Remote view marks every item editable=false (Fable L4).
        let remote_v1 = build_store_view(&store_dir, &data_dir, false).unwrap();
        assert!(!remote_v1.editable);
        assert!(remote_v1.items.iter().all(|i| !i.editable));

        // Working-tree edit does NOT skew item.content vs item.blob (both come from HEAD, Fable L5).
        let committed_work = v1
            .items
            .iter()
            .find(|i| i.path == "rules/10-work.md")
            .unwrap()
            .content
            .clone();
        fs::write(store_dir.join("rules/10-work.md"), "uncommitted draft\n").unwrap();
        let v_dirty = build_store_view(&store_dir, &data_dir, true).unwrap();
        let dirty_item = v_dirty
            .items
            .iter()
            .find(|i| i.path == "rules/10-work.md")
            .unwrap();
        assert_eq!(dirty_item.content, committed_work);
        fs::write(store_dir.join("rules/10-work.md"), &committed_work).unwrap();
    }

    #[test]
    fn plumbing_cas_attribution_proposed_by_symlink_and_concurrent_worktree_protection() {
        let (_tmp, store_dir, data_dir) = init_sample_store();
        git(&store_dir, &["config", "user.name", "Store Maintainer"]);
        git(&store_dir, &["config", "user.email", "maintainer"]);

        let v0 = build_store_view(&store_dir, &data_dir, true).unwrap();
        let work_item = v0
            .items
            .iter()
            .find(|i| i.path == "rules/10-work.md")
            .unwrap();

        // 1. Empty author_name falls back to store git config user.name; proposed_by adds trailer.
        // Set an explicit 0644 mode first (independent of test runner umask) so
        // we verify N5 preserves existing permissions instead of NamedTempFile's 0600.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(
                store_dir.join("rules/10-work.md"),
                fs::Permissions::from_mode(0o644),
            )
            .unwrap();
        }
        let edited = edit_and_commit(
            &store_dir,
            &data_dir,
            &EditCommitInput {
                path: "rules/10-work.md".into(),
                content: work_item
                    .content
                    .replace("Keep batches small.", "Keep batches focused."),
                why: "tighten wording".into(),
                base_blob: work_item.blob.clone(),
                author_name: String::new(),
                author_email: String::new(),
                proposed_by: "worker@laptop".into(),
            },
        )
        .unwrap();
        assert!(edited.warning.is_empty(), "{}", edited.warning);
        let log_meta = git(
            &store_dir,
            &["show", "-s", "--format=%an<%ae>%n%B", &edited.commit],
        );
        assert!(
            log_meta.contains("Store Maintainer<maintainer>"),
            "{log_meta}"
        );
        assert!(
            log_meta.contains("Proposed-by: worker@laptop"),
            "{log_meta}"
        );
        let cl = fs::read_to_string(store_dir.join("CHANGELOG.md")).unwrap();
        assert!(
            cl.contains("- Store Maintainer, "),
            "CHANGELOG stub should use repo user.name: {cl}"
        );
        // N5: refreshed files keep original mode (not NamedTempFile's 0600).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let work_mode = fs::metadata(store_dir.join("rules/10-work.md"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                work_mode, 0o644,
                "refreshed checkout file must preserve 0644 mode rather than 0600"
            );
        }

        // 2. Concurrent HEAD move during plumbing CAS fails with conflict: without mutating tree.
        let src = GitSource::open(&store_dir).unwrap();
        let head1 = src.head().unwrap().unwrap();
        let (_, head_content) = read_head_file(&store_dir, "rules/10-work.md").unwrap();
        let next_content = head_content.replace("Keep batches focused.", "Keep batches tiny.");
        let err = src
            .writer()
            .commit_files_cas(
                "main",
                &head1,
                &[PlumbingFileUpdate {
                    rel_path: "rules/10-work.md",
                    content: next_content.as_bytes(),
                    expected_old_blob: None,
                }],
                "practice(rules/10-work.md): concurrent test",
                "Store Maintainer",
                "maintainer",
                |_export_dir| {
                    // Simulate another commit advancing refs/heads/main while validating!
                    fs::write(store_dir.join("README.md"), "# Concurrent\n").unwrap();
                    git(&store_dir, &["add", "README.md"]);
                    git(&store_dir, &["commit", "-m", "concurrent commit"]);
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").starts_with("conflict:"),
            "expected CAS conflict:, got: {err:#}"
        );

        // 3. Concurrent working-tree edit during commit leaves person's file untouched & reports skipped path.
        let head2 = src.head().unwrap().unwrap();
        let outcome = src
            .writer()
            .commit_files_cas(
                "main",
                &head2,
                &[PlumbingFileUpdate {
                    rel_path: "rules/10-work.md",
                    content: next_content.as_bytes(),
                    expected_old_blob: None,
                }],
                "practice(rules/10-work.md): preserve concurrent edit",
                "Store Maintainer",
                "maintainer",
                |_export_dir| {
                    // Simulate person saving a concurrent edit right before update-ref finishes.
                    fs::write(store_dir.join("rules/10-work.md"), "person local draft\n").unwrap();
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            outcome.skipped_worktree_paths,
            vec!["rules/10-work.md".to_string()]
        );
        assert_eq!(
            fs::read_to_string(store_dir.join("rules/10-work.md")).unwrap(),
            "person local draft\n",
            "person's concurrent working-tree text must never be overwritten"
        );

        // 4. Symlink target in checkout is refused with symlink: (Unix).
        #[cfg(unix)]
        {
            let outside = _tmp.path().join("outside.md");
            fs::write(&outside, "secret").unwrap();
            fs::remove_file(store_dir.join("rules/10-work.md")).unwrap();
            std::os::unix::fs::symlink(&outside, store_dir.join("rules/10-work.md")).unwrap();
            let err = edit_and_commit(
                &store_dir,
                &data_dir,
                &EditCommitInput {
                    path: "rules/10-work.md".into(),
                    content: next_content.clone(),
                    why: "should refuse symlink".into(),
                    base_blob: "deadbeef".into(),
                    ..Default::default()
                },
            )
            .unwrap_err();
            assert!(
                format!("{err:#}").starts_with("symlink:"),
                "expected symlink: refusal, got: {err:#}"
            );
        }
    }
}
