//! Cross-repo `Cargo.toml` git-rev pin lag and stale adjacent SHA comment detector.
//!
//! Uses `toml` AST parsing across `[dependencies]`, `[dev-dependencies]`,
//! `[build-dependencies]`, `[workspace.dependencies]`, `[target.<cfg>.*]`, and
//! `[patch.*]`, validates hex SHAs, matches upstream repos strictly by normalized
//! `(host, owner, repo)` / canonical path identity (never cross-owner slug matches),
//! distinguishes `Behind` / `Ahead` / `UnknownRev` / `InvalidRev` / `Diverged` / `Current`,
//! and explicitly tracks compared vs. unchecked pins.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use agent_source::{GitSource, Source as _, normalize_remote};
use serde::{Deserialize, Serialize};

use super::{GROUND_GIT_TIMEOUT, PinDrift, PinRelation, RepoGroundState, StaleCommentSha};

/// A `Cargo.toml` git pin that could not be compared against a local upstream repo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UncheckedPin {
    pub consumer_repo: String,
    pub manifest_path: String,
    pub line: usize,
    pub dependency: String,
    pub git_url: String,
    pub pinned_rev: String,
    pub reason: String,
}

/// Summary accounting for every git-rev pin scanned across manifests.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinCheckSummary {
    pub total_pins: usize,
    pub compared_pins: usize,
    pub unchecked_pins: usize,
    pub drifted_pins: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchecked: Vec<UncheckedPin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parse_errors: Vec<String>,
}

/// Result of comparing a validated hex pin against an upstream repo's local `origin/main`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevCompareOutcome {
    Current,
    Behind(usize),
    Ahead(usize),
    UnknownRev,
    Diverged,
    /// Git comparison failed (corrupt object, timeout, unreadable repo, etc.).
    Unchecked(String),
}

/// One `git = "...", rev = "..."` dependency entry extracted from a `Cargo.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CargoGitPin {
    pub manifest_path: String,
    pub section: String,
    pub line: usize,
    pub dependency: String,
    pub git_url: String,
    pub pinned_rev: String,
    /// `(1-indexed line, comment text)` immediately above or trailing on this entry.
    pub adjacent_comments: Vec<(usize, String)>,
}

/// Returns true iff `rev` is a valid lowercase/uppercase hex git SHA prefix/full hash (7..=40 chars).
pub fn is_valid_hex_sha(rev: &str) -> bool {
    let trimmed = rev.trim();
    (7..=40).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Parses `Cargo.toml` using the `toml` crate and locates each git-rev pin's source line
/// and adjacent `#` comments (preceding contiguous block and inline comment).
///
/// Covers `[dependencies]`, `[dev-dependencies]`, `[build-dependencies]`,
/// `[workspace.dependencies]`, `[target.<cfg>.{dependencies,dev-dependencies,build-dependencies}]`,
/// and `[patch.<source>]` — handling inline tables, multi-line tables, dotted keys,
/// sub-tables, and nested arrays without ever fabricating pins across unrelated tables.
pub fn extract_cargo_git_pins_checked(
    manifest_path: &str,
    content: &str,
) -> Result<Vec<CargoGitPin>, String> {
    let val = toml::from_str::<toml::Value>(content)
        .map_err(|e| format!("parsing {manifest_path}: {e}"))?;
    let Some(root) = val.as_table() else {
        return Ok(Vec::new());
    };

    let mut raw_pins: Vec<(String, String, String, String)> = Vec::new(); // (section, dep, git, rev)
    let mut collect_table = |section: &str, tbl: &toml::map::Map<String, toml::Value>| {
        for (dep_name, spec) in tbl {
            if let Some(st) = spec.as_table()
                && let (Some(git), Some(rev)) = (
                    st.get("git").and_then(toml::Value::as_str),
                    st.get("rev").and_then(toml::Value::as_str),
                )
            {
                raw_pins.push((
                    section.to_string(),
                    dep_name.clone(),
                    git.to_string(),
                    rev.to_string(),
                ));
            }
        }
    };

    for sec in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(tbl) = root.get(sec).and_then(toml::Value::as_table) {
            collect_table(sec, tbl);
        }
    }
    if let Some(ws) = root.get("workspace").and_then(toml::Value::as_table)
        && let Some(tbl) = ws.get("dependencies").and_then(toml::Value::as_table)
    {
        collect_table("workspace.dependencies", tbl);
    }
    if let Some(targets) = root.get("target").and_then(toml::Value::as_table) {
        for (cfg, cfg_val) in targets {
            let Some(cfg_tbl) = cfg_val.as_table() else {
                continue;
            };
            for sec in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(tbl) = cfg_tbl.get(sec).and_then(toml::Value::as_table) {
                    collect_table(&format!("target.{cfg}.{sec}"), tbl);
                }
            }
        }
    }
    if let Some(patches) = root.get("patch").and_then(toml::Value::as_table) {
        for (source, patch_val) in patches {
            if let Some(tbl) = patch_val.as_table() {
                collect_table(&format!("patch.{source}"), tbl);
            }
        }
    }

    let lines: Vec<&str> = content.lines().collect();
    let mut pins = Vec::with_capacity(raw_pins.len());
    for (section, dependency, git_url, pinned_rev) in raw_pins {
        let (line, adjacent_comments) =
            locate_pin_line_and_comments(&lines, &section, &dependency, &pinned_rev);
        pins.push(CargoGitPin {
            manifest_path: manifest_path.to_string(),
            section,
            line,
            dependency,
            git_url,
            pinned_rev,
            adjacent_comments,
        });
    }
    pins.sort_by(|a, b| {
        a.line
            .cmp(&b.line)
            .then_with(|| a.dependency.cmp(&b.dependency))
    });
    Ok(pins)
}

/// Convenience wrapper discarding parse errors (for callers that only inspect valid pins).
pub fn extract_cargo_git_pins(manifest_path: &str, content: &str) -> Vec<CargoGitPin> {
    extract_cargo_git_pins_checked(manifest_path, content).unwrap_or_default()
}

/// Locates the 1-indexed line of `(section, dep, rev)` in `Cargo.toml` and collects
/// contiguous `#` comment lines immediately above the entry (or subtable header) plus
/// any trailing inline comment on the entry/rev line.
fn locate_pin_line_and_comments(
    lines: &[&str],
    section: &str,
    dep: &str,
    rev: &str,
) -> (usize, Vec<(usize, String)>) {
    let subtable_header = format!("{section}.{dep}");
    let quoted_rev = format!("\"{rev}\"");
    let single_rev = format!("'{rev}'");

    // Pass 1: find subtable header `[<section>.<dep>]` (also matching quoted keys).
    let mut cur_header = String::new();
    let mut in_matching_subtable = false;
    let mut subtable_start_idx: Option<usize> = None;

    for (idx, raw) in lines.iter().enumerate() {
        let trimmed = raw.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            let hdr = trimmed
                .split('#')
                .next()
                .unwrap_or("")
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim();
            cur_header = hdr.to_string();
            let norm_hdr = hdr.replace(['"', '\''], "");
            if norm_hdr == subtable_header {
                in_matching_subtable = true;
                subtable_start_idx = Some(idx);
            } else {
                in_matching_subtable = false;
                subtable_start_idx = None;
            }
            continue;
        }
        if trimmed.starts_with("[[") {
            in_matching_subtable = false;
            subtable_start_idx = None;
            cur_header.clear();
            continue;
        }
        let Some((code, inline_comment)) = split_toml_comment(raw) else {
            continue;
        };
        if in_matching_subtable && (code.contains(&quoted_rev) || code.contains(&single_rev)) {
            let mut comments = subtable_start_idx
                .map(|s| collect_preceding_comments(lines, s))
                .unwrap_or_default();
            if let Some(c) = inline_comment {
                comments.push((idx + 1, c));
            }
            return (idx + 1, comments);
        }

        // Inline table, multi-line inline table, or dotted key under matching `[section]`.
        let norm_cur = cur_header.replace(['"', '\''], "");
        let norm_sec = section.replace(['"', '\''], "");
        if norm_cur == norm_sec && matches_dep_key_line(code, dep) {
            // Check this line or subsequent lines (for multi-line inline tables / dotted keys) for `rev`.
            let mut comments = collect_preceding_comments(lines, idx);
            if let Some(c) = inline_comment {
                comments.push((idx + 1, c));
            }
            if code.contains(&quoted_rev) || code.contains(&single_rev) {
                return (idx + 1, comments);
            }
            for (j, next_raw) in lines.iter().enumerate().skip(idx + 1).take(12) {
                let nt = next_raw.trim();
                if nt.starts_with('[') {
                    break;
                }
                if let Some((ncode, ncomment)) = split_toml_comment(next_raw)
                    && (ncode.contains(&quoted_rev) || ncode.contains(&single_rev))
                {
                    if let Some(c) = ncomment {
                        comments.push((j + 1, c));
                    }
                    return (j + 1, comments);
                }
            }
        }
    }

    // Fallback: locate the first line containing `rev = "<rev>"` inside the file.
    for (idx, raw) in lines.iter().enumerate() {
        if let Some((code, inline_comment)) = split_toml_comment(raw)
            && (code.contains(&quoted_rev) || code.contains(&single_rev))
        {
            let mut comments = collect_preceding_comments(lines, idx);
            if let Some(c) = inline_comment {
                comments.push((idx + 1, c));
            }
            return (idx + 1, comments);
        }
    }

    (1, Vec::new())
}

fn matches_dep_key_line(code: &str, dep: &str) -> bool {
    let Some((lhs, _)) = code.split_once('=') else {
        return false;
    };
    let lhs = lhs.trim();
    let head = lhs
        .split('.')
        .next()
        .unwrap_or("")
        .trim()
        .trim_matches(['"', '\'']);
    head == dep
}

fn collect_preceding_comments(lines: &[&str], idx: usize) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    let mut j = idx;
    while j > 0 && out.len() < 6 {
        j -= 1;
        let trimmed = lines[j].trim();
        if let Some(comment) = trimmed.strip_prefix('#') {
            out.push((j + 1, comment.trim().to_string()));
        } else {
            break;
        }
    }
    out.reverse();
    out
}

fn split_toml_comment(line: &str) -> Option<(&str, Option<String>)> {
    let bytes = line.as_bytes();
    let mut in_double = false;
    let mut in_single = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if in_double => {
                i += 2;
                continue;
            }
            b'"' if !in_single => in_double = !in_double,
            b'\'' if !in_double => in_single = !in_single,
            b'#' if !in_double && !in_single => {
                return Some((line[..i].trim(), Some(line[i + 1..].trim().to_string())));
            }
            _ => {}
        }
        i += 1;
    }
    Some((line.trim(), None))
}

/// Finds commit-SHA references in adjacent comments that disagree with `pinned_rev`.
///
/// - Recognizes `.../commit/<sha>`, `@<sha>`, and SHA-contextual/standalone hex SHAs
///   (case-insensitive, normalized to lowercase).
/// - Ignores UUIDs, checksums/digests, prose/leetspeak words without SHA context
///   (`decade2`, `c0ffee1`), and the old SHA in transition phrases (`from X to Y`,
///   `X -> Y`, `X..Y`) when `Y` matches `pinned_rev`.
pub fn find_stale_comment_shas(
    pinned_rev: &str,
    comments: &[(usize, String)],
) -> Vec<StaleCommentSha> {
    let pinned_lower = pinned_rev.to_ascii_lowercase();
    let mut stale = Vec::new();

    for (line_no, text) in comments {
        let candidates = extract_comment_sha_refs(text);
        let ignored_old = transition_explained_old_shas(text, &candidates, &pinned_lower);

        for cand in candidates {
            if ignored_old.contains(&cand) {
                continue;
            }
            if !sha_matches(&pinned_lower, &cand) {
                stale.push(StaleCommentSha {
                    line: *line_no,
                    sha: cand,
                    comment: text.clone(),
                });
            }
        }
    }
    stale
}

fn sha_matches(pinned_lower: &str, cand_lower: &str) -> bool {
    pinned_lower.starts_with(cand_lower) || cand_lower.starts_with(pinned_lower)
}

/// Identifies old SHAs that are explicitly explained as superseded in phrases like
/// `from <old> to <new>`, `<old> -> <new>`, `<old> => <new>`, or `<old>..<new>`
/// whenever `<new>` matches `pinned_lower`.
fn transition_explained_old_shas(
    text: &str,
    candidates: &[String],
    pinned_lower: &str,
) -> Vec<String> {
    if candidates.len() < 2 {
        return Vec::new();
    }
    let lower = text.to_ascii_lowercase();
    let mut explained = Vec::new();
    for pair in candidates.windows(2) {
        let old = &pair[0];
        let new = &pair[1];
        if !sha_matches(pinned_lower, new) {
            continue;
        }
        if let Some(oi) = lower.find(old.as_str()) {
            let after_old = &lower[oi + old.len()..];
            if let Some(ni) = after_old.find(new.as_str()) {
                let between = after_old[..ni].trim();
                let is_transition = between == "->"
                    || between == "=>"
                    || between == ".."
                    || between == "..."
                    || between == "to"
                    || between.ends_with(" to")
                    || between.contains("->")
                    || between.contains("=>");
                if is_transition {
                    explained.push(old.clone());
                }
            }
        }
    }
    explained
}

/// Extracts candidate git commit SHAs (lowercased) from one comment line.
fn extract_comment_sha_refs(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = text.as_bytes();
    let n = bytes.len();
    let mut i = 0;

    while i < n {
        if !bytes[i].is_ascii_hexdigit() {
            i += 1;
            continue;
        }
        let start = i;
        while i < n && bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let end = i;
        let tok = &text[start..end];

        // Skip 0x hex literals.
        if tok.starts_with("0x") || tok.starts_with("0X") {
            continue;
        }
        let len = tok.len();
        if !(7..=40).contains(&len) {
            continue;
        }
        if !tok.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }

        // Skip UUID fragments (`8-4-4-4-12` hex hyphenated pattern).
        if is_inside_uuid(bytes, start, end) {
            continue;
        }

        // Determine preceding context.
        let before = &text[..start];
        let before_lower = before.to_ascii_lowercase();
        let is_commit_url = before_lower.ends_with("/commit/");
        let is_at_ref = before.ends_with('@');

        // Skip checksums / digests (e.g. `sha256: <hex>`, `checksum = <hex>`).
        let trimmed_before = before_lower.trim_end_matches([' ', '\t', ':', '=', '"', '\'']);
        if trimmed_before.ends_with("sha256")
            || trimmed_before.ends_with("sha512")
            || trimmed_before.ends_with("sha1")
            || trimmed_before.ends_with("md5")
            || trimmed_before.ends_with("checksum")
            || trimmed_before.ends_with("digest")
        {
            continue;
        }

        let prev = start.checked_sub(1).map(|p| bytes[p]);
        let next = (end < n).then(|| bytes[end]);
        // Allow `/commit/<sha>` and `@<sha>` even though prev is `/` or `@`;
        // skip other path/identifier embeds like `foo/1234abcd/bar` or `foo_1234abcd`.
        if !is_commit_url
            && !is_at_ref
            && (matches!(prev, Some(b'/' | b'_' | b'-')) || matches!(next, Some(b'/' | b'_')))
        {
            continue;
        }
        // Skip `.` unless it's `..` range syntax (`abc1234..def5678`).
        if prev == Some(b'.') && !before.ends_with("..") {
            continue;
        }

        let lower = tok.to_ascii_lowercase();
        let has_digit = lower.bytes().any(|b| b.is_ascii_digit());
        let has_hex_letter = lower.bytes().any(|b| (b'a'..=b'f').contains(&b));
        if !(has_digit && has_hex_letter) && len != 40 {
            continue;
        }

        let explicit_ctx = is_commit_url || is_at_ref || has_explicit_sha_context(trimmed_before);

        // Guard against prose/leetspeak tokens (`decade2`, `c0ffee1`, `deadbeef1`) unless
        // introduced by an explicit SHA context (`@`, `/commit/`, `rev`, `commit`, `pin`, etc.).
        if !explicit_ctx && looks_like_prose_or_leetspeak(&lower) {
            continue;
        }

        out.push(lower);
    }
    out
}

fn is_inside_uuid(bytes: &[u8], start: usize, end: usize) -> bool {
    // A UUID has `-<4 hex>-` right after an 8-hex group or right before a 12-hex group.
    let len = end - start;
    if len == 8 && end + 6 <= bytes.len() && bytes[end] == b'-' {
        let g2 = &bytes[end + 1..end + 5];
        if g2.iter().all(|b| b.is_ascii_hexdigit()) && bytes[end + 5] == b'-' {
            return true;
        }
    }
    if len == 12 && start >= 6 && bytes[start - 1] == b'-' {
        let prev_g = &bytes[start - 5..start - 1];
        if prev_g.iter().all(|b| b.is_ascii_hexdigit()) && bytes[start - 6] == b'-' {
            return true;
        }
    }
    false
}

fn has_explicit_sha_context(trimmed_before_lower: &str) -> bool {
    let last_word = trimmed_before_lower
        .rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '/' || c == '-'))
        .next()
        .unwrap_or("");
    matches!(
        last_word,
        "rev"
            | "commit"
            | "sha"
            | "pin"
            | "pinned"
            | "at"
            | "to"
            | "from"
            | "main"
            | "head"
            | "origin/main"
            | "tag"
            | "base"
            | "old"
            | "new"
            | "bumped"
            | "bump"
            | "matches"
    ) || trimmed_before_lower.ends_with("->")
        || trimmed_before_lower.ends_with("=>")
        || trimmed_before_lower.ends_with("..")
}

fn looks_like_prose_or_leetspeak(lower: &str) -> bool {
    if lower.len() >= 12 {
        return false;
    }
    // Single trailing digit appended to an all-letter hex word (e.g. `decade2`, `facade1`).
    let bytes = lower.as_bytes();
    if bytes[..bytes.len() - 1]
        .iter()
        .all(|b| (b'a'..=b'f').contains(b))
        && bytes[bytes.len() - 1].is_ascii_digit()
    {
        return true;
    }
    // Known leetspeak placeholder words (e.g. `c0ffee1`, `deadbeef`, `cafebabe`, `f00dbabe`).
    for leet in [
        "c0ffee", "c0de", "babe", "dead", "beef", "cafe", "f00d", "feedface",
    ] {
        if lower.contains(leet) && lower.len() <= 9 {
            return true;
        }
    }
    false
}

/// Canonical remote identity for matching a `Cargo.toml` git URL to a local repo
/// without ever cross-matching different hosts or owners (`github.com/other/foo` != `github.com/me/foo`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum RepoIdentity {
    /// Remote repository `(host, path_without_dot_git)`, all lowercased (e.g. `("github.com", "org/repo")`).
    Remote { host: String, path: String },
    /// Local filesystem repository path (canonicalized if possible).
    LocalPath(String),
}

fn canonical_repo_identity(url: &str) -> Option<RepoIdentity> {
    let norm = normalize_remote(url);
    let trimmed = norm.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    // Local path (starts with `/` or `file://`)
    if let Some(p) = trimmed.strip_prefix("file://") {
        let p = p.trim_end_matches('/');
        let canon = std::fs::canonicalize(p)
            .map(|c| c.display().to_string())
            .unwrap_or_else(|_| p.to_string());
        return Some(RepoIdentity::LocalPath(
            canon.trim_end_matches(".git").to_string(),
        ));
    }
    if trimmed.starts_with('/') {
        let canon = std::fs::canonicalize(trimmed)
            .map(|c| c.display().to_string())
            .unwrap_or_else(|_| trimmed.to_string());
        return Some(RepoIdentity::LocalPath(
            canon.trim_end_matches(".git").to_string(),
        ));
    }

    // Strip scheme (`https://`, `http://`, `ssh://`, `git://`)
    let rest = trimmed.split_once("://").map(|(_, r)| r).unwrap_or(trimmed);
    // Strip optional `user@`
    let rest = rest.split_once('@').map(|(_, r)| r).unwrap_or(rest);
    // Split host from owner/repo path (supports `host/path` and scp-style `host:path`)
    let (host, path) = rest.split_once(['/', ':'])?;
    let host = host.trim().to_ascii_lowercase();
    let path = path
        .trim()
        .trim_start_matches('/')
        .trim_end_matches('/')
        .strip_suffix(".git")
        .unwrap_or(path.trim().trim_start_matches('/').trim_end_matches('/'))
        .to_ascii_lowercase();
    if host.is_empty() || path.is_empty() {
        return None;
    }
    Some(RepoIdentity::Remote { host, path })
}

/// Compares a validated hex `pinned_rev` against `origin_main_sha` using `git`,
/// failing closed into [`RevCompareOutcome::Unchecked`] on any git error or
/// timeout (never silently mapping errors to `Diverged` or `Current`).
pub fn compare_git_pin(
    git: &GitSource,
    pinned_rev: &str,
    origin_main_sha: &str,
) -> RevCompareOutcome {
    let full_pin = match git.resolve_commit(pinned_rev) {
        Ok(Some(sha)) => sha,
        Ok(None) => return RevCompareOutcome::UnknownRev,
        Err(e) => {
            return RevCompareOutcome::Unchecked(format!("git resolve_commit failed: {e:#}"));
        }
    };
    if full_pin.eq_ignore_ascii_case(origin_main_sha) {
        return RevCompareOutcome::Current;
    }
    match git.contains(&full_pin, origin_main_sha) {
        Ok(true) => match git.count_between(&full_pin, origin_main_sha) {
            Ok(n) if n > 0 => return RevCompareOutcome::Behind(n),
            Ok(_) => return RevCompareOutcome::Current,
            Err(e) => {
                return RevCompareOutcome::Unchecked(format!(
                    "git count_between (behind) failed: {e:#}"
                ));
            }
        },
        Ok(false) => {}
        Err(e) => {
            return RevCompareOutcome::Unchecked(format!("git contains (behind) failed: {e:#}"));
        }
    }
    match git.contains(origin_main_sha, &full_pin) {
        Ok(true) => match git.count_between(origin_main_sha, &full_pin) {
            Ok(n) if n > 0 => return RevCompareOutcome::Ahead(n),
            Ok(_) => return RevCompareOutcome::Current,
            Err(e) => {
                return RevCompareOutcome::Unchecked(format!(
                    "git count_between (ahead) failed: {e:#}"
                ));
            }
        },
        Ok(false) => {}
        Err(e) => {
            return RevCompareOutcome::Unchecked(format!("git contains (ahead) failed: {e:#}"));
        }
    }
    RevCompareOutcome::Diverged
}

/// Computes cross-repo `Cargo.toml` pin lag, unchecked pin inventory, and stale adjacent
/// SHA comments for `repos`.
pub fn detect_pin_drift(repos: &[RepoGroundState]) -> (Vec<PinDrift>, PinCheckSummary) {
    let mut manifests: Vec<(String, String, String)> = Vec::new();
    for repo in repos {
        let root = Path::new(&repo.path);
        let root_toml = root.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&root_toml) {
            manifests.push((repo.name.clone(), root_toml.display().to_string(), text));
        }
        let crates_dir = root.join("crates");
        if let Ok(rd) = std::fs::read_dir(&crates_dir) {
            let mut sub_tomls: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path().join("Cargo.toml"))
                .filter(|p| p.is_file())
                .collect();
            sub_tomls.sort();
            for p in sub_tomls {
                if let Ok(text) = std::fs::read_to_string(&p) {
                    manifests.push((repo.name.clone(), p.display().to_string(), text));
                }
            }
        }
    }

    let git_handles: BTreeMap<&str, Result<GitSource, String>> = repos
        .iter()
        .map(|r| {
            let res = GitSource::open_with_timeout(Path::new(&r.path), GROUND_GIT_TIMEOUT)
                .map_err(|e| format!("opening upstream git repo {}: {e:#}", r.name));
            (r.path.as_str(), res)
        })
        .collect();

    compute_pin_drift_with(
        &manifests,
        repos,
        |target_repo_path, pinned_rev, origin_main_sha| match git_handles.get(target_repo_path) {
            Some(Ok(git)) => compare_git_pin(git, pinned_rev, origin_main_sha),
            Some(Err(err)) => RevCompareOutcome::Unchecked(err.clone()),
            None => RevCompareOutcome::Unchecked(format!(
                "upstream repo handle missing for {target_repo_path}"
            )),
        },
    )
}

/// Pure core of cross-repo pin-drift evaluation, taking a revision-comparison oracle
/// `(target_repo_path, validated_hex_rev, target_origin_main_sha) -> RevCompareOutcome`.
pub fn compute_pin_drift_with<F>(
    manifests: &[(String, String, String)],
    repos: &[RepoGroundState],
    mut compare_rev: F,
) -> (Vec<PinDrift>, PinCheckSummary)
where
    F: FnMut(&str, &str, &str) -> RevCompareOutcome,
{
    let mut by_identity: BTreeMap<RepoIdentity, &RepoGroundState> = BTreeMap::new();
    for r in repos {
        if let Some(ref url) = r.remote_url
            && let Some(id) = canonical_repo_identity(url)
        {
            by_identity.insert(id, r);
        }
        if let Some(local_id) = canonical_repo_identity(&r.path) {
            by_identity.entry(local_id).or_insert(r);
        }
    }

    let mut drifts = Vec::new();
    let mut summary = PinCheckSummary::default();

    for (consumer_repo, manifest_path, content) in manifests {
        let pins = match extract_cargo_git_pins_checked(manifest_path, content) {
            Ok(p) => p,
            Err(err) => {
                summary.parse_errors.push(err);
                continue;
            }
        };

        for pin in pins {
            summary.total_pins += 1;
            let stale_comment_shas =
                find_stale_comment_shas(&pin.pinned_rev, &pin.adjacent_comments);

            if !is_valid_hex_sha(&pin.pinned_rev) {
                summary.compared_pins += 1;
                drifts.push(PinDrift {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path,
                    line: pin.line,
                    dependency: pin.dependency,
                    git_url: pin.git_url,
                    pinned_rev: pin.pinned_rev,
                    target_repo: None,
                    target_origin_main_sha: None,
                    relation: PinRelation::InvalidRev,
                    commits_behind: None,
                    commits_ahead: None,
                    behind_origin_main: false,
                    diverged: false,
                    stale_comment_shas,
                });
                continue;
            }

            let matched_repo =
                canonical_repo_identity(&pin.git_url).and_then(|id| by_identity.get(&id).copied());

            let Some(target) = matched_repo else {
                summary.unchecked_pins += 1;
                summary.unchecked.push(UncheckedPin {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path.clone(),
                    line: pin.line,
                    dependency: pin.dependency.clone(),
                    git_url: pin.git_url.clone(),
                    pinned_rev: pin.pinned_rev.clone(),
                    reason: "upstream repository not in inspected set".to_string(),
                });
                if !stale_comment_shas.is_empty() {
                    drifts.push(PinDrift {
                        consumer_repo: consumer_repo.clone(),
                        manifest_path: pin.manifest_path,
                        line: pin.line,
                        dependency: pin.dependency,
                        git_url: pin.git_url,
                        pinned_rev: pin.pinned_rev,
                        target_repo: None,
                        target_origin_main_sha: None,
                        relation: PinRelation::Unchecked,
                        commits_behind: None,
                        commits_ahead: None,
                        behind_origin_main: false,
                        diverged: false,
                        stale_comment_shas,
                    });
                }
                continue;
            };

            let Some(ref om_sha) = target.origin_main_sha else {
                summary.unchecked_pins += 1;
                summary.unchecked.push(UncheckedPin {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path.clone(),
                    line: pin.line,
                    dependency: pin.dependency.clone(),
                    git_url: pin.git_url.clone(),
                    pinned_rev: pin.pinned_rev.clone(),
                    reason: format!("upstream repo {} has no origin/main SHA", target.name),
                });
                if !stale_comment_shas.is_empty() {
                    drifts.push(PinDrift {
                        consumer_repo: consumer_repo.clone(),
                        manifest_path: pin.manifest_path,
                        line: pin.line,
                        dependency: pin.dependency,
                        git_url: pin.git_url,
                        pinned_rev: pin.pinned_rev,
                        target_repo: Some(target.name.clone()),
                        target_origin_main_sha: None,
                        relation: PinRelation::Unchecked,
                        commits_behind: None,
                        commits_ahead: None,
                        behind_origin_main: false,
                        diverged: false,
                        stale_comment_shas,
                    });
                }
                continue;
            };

            let pinned_l = pin.pinned_rev.to_ascii_lowercase();
            let om_l = om_sha.to_ascii_lowercase();
            let outcome = if om_l.starts_with(&pinned_l) || pinned_l.starts_with(&om_l) {
                RevCompareOutcome::Current
            } else {
                compare_rev(&target.path, &pin.pinned_rev, om_sha)
            };

            if let RevCompareOutcome::Unchecked(reason) = outcome {
                summary.unchecked_pins += 1;
                summary.unchecked.push(UncheckedPin {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path.clone(),
                    line: pin.line,
                    dependency: pin.dependency.clone(),
                    git_url: pin.git_url.clone(),
                    pinned_rev: pin.pinned_rev.clone(),
                    reason,
                });
                if !stale_comment_shas.is_empty() {
                    drifts.push(PinDrift {
                        consumer_repo: consumer_repo.clone(),
                        manifest_path: pin.manifest_path,
                        line: pin.line,
                        dependency: pin.dependency,
                        git_url: pin.git_url,
                        pinned_rev: pin.pinned_rev,
                        target_repo: Some(target.name.clone()),
                        target_origin_main_sha: Some(om_sha.clone()),
                        relation: PinRelation::Unchecked,
                        commits_behind: None,
                        commits_ahead: None,
                        behind_origin_main: false,
                        diverged: false,
                        stale_comment_shas,
                    });
                }
                continue;
            }

            summary.compared_pins += 1;
            let (relation, commits_behind, commits_ahead, behind_origin_main, diverged) =
                match outcome {
                    RevCompareOutcome::Current => (PinRelation::Current, None, None, false, false),
                    RevCompareOutcome::Behind(n) => {
                        (PinRelation::Behind, Some(n), None, true, false)
                    }
                    RevCompareOutcome::Ahead(n) => {
                        (PinRelation::Ahead, None, Some(n), false, false)
                    }
                    RevCompareOutcome::UnknownRev => {
                        (PinRelation::UnknownRev, None, None, false, false)
                    }
                    RevCompareOutcome::Diverged => (PinRelation::Diverged, None, None, false, true),
                    RevCompareOutcome::Unchecked(_) => unreachable!("handled above"),
                };

            if relation != PinRelation::Current || !stale_comment_shas.is_empty() {
                drifts.push(PinDrift {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path,
                    line: pin.line,
                    dependency: pin.dependency,
                    git_url: pin.git_url,
                    pinned_rev: pin.pinned_rev,
                    target_repo: Some(target.name.clone()),
                    target_origin_main_sha: Some(om_sha.clone()),
                    relation,
                    commits_behind,
                    commits_ahead,
                    behind_origin_main,
                    diverged,
                    stale_comment_shas,
                });
            }
        }
    }

    drifts.sort_by(|a, b| {
        a.consumer_repo
            .cmp(&b.consumer_repo)
            .then_with(|| a.manifest_path.cmp(&b.manifest_path))
            .then_with(|| a.line.cmp(&b.line))
            .then_with(|| a.dependency.cmp(&b.dependency))
    });
    summary.unchecked.sort_by(|a, b| {
        a.consumer_repo
            .cmp(&b.consumer_repo)
            .then_with(|| a.manifest_path.cmp(&b.manifest_path))
            .then_with(|| a.line.cmp(&b.line))
    });
    summary.drifted_pins = drifts.len();
    (drifts, summary)
}
