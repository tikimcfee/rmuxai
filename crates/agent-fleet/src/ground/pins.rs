//! Cross-repo `Cargo.toml` git-rev pin lag and stale adjacent SHA comment detector.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use agent_source::{GitSource, Source as _, normalize_remote};

use super::{GROUND_GIT_TIMEOUT, PinDrift, RepoGroundState, StaleCommentSha};

/// One `git = "...", rev = "..."` dependency entry extracted from a `Cargo.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CargoGitPin {
    pub manifest_path: String,
    pub line: usize,
    pub dependency: String,
    pub git_url: String,
    pub pinned_rev: String,
    /// `(1-indexed line, comment text)` immediately above or trailing on this entry.
    pub adjacent_comments: Vec<(usize, String)>,
}

/// Pure line-aware extractor for `git = "..."` + `rev = "..."` dependencies in a `Cargo.toml`,
/// preserving adjacent `#` comments (preceding contiguous block and inline comment) so stale
/// SHA comments can be detected alongside pin lag.
pub fn extract_cargo_git_pins(manifest_path: &str, content: &str) -> Vec<CargoGitPin> {
    let lines: Vec<&str> = content.lines().collect();
    let mut pins = Vec::new();

    let mut section = String::new();
    let mut pending_table_dep: Option<String> = None;
    let mut pending_git: Option<String> = None;
    let mut pending_rev: Option<(usize, String)> = None;
    let mut pending_comments: Vec<(usize, String)> = Vec::new();

    let flush_table_dep = |pins: &mut Vec<CargoGitPin>,
                           dep: &mut Option<String>,
                           git: &mut Option<String>,
                           rev: &mut Option<(usize, String)>,
                           comments: &mut Vec<(usize, String)>| {
        if let (Some(dep_name), Some(git_url), Some((rev_line, pinned_rev))) =
            (dep.take(), git.take(), rev.take())
        {
            pins.push(CargoGitPin {
                manifest_path: manifest_path.to_string(),
                line: rev_line,
                dependency: dep_name,
                git_url,
                pinned_rev,
                adjacent_comments: std::mem::take(comments),
            });
        } else {
            *dep = None;
            *git = None;
            *rev = None;
            comments.clear();
        }
    };

    for (idx, raw) in lines.iter().enumerate() {
        let line_no = idx + 1;
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            flush_table_dep(
                &mut pins,
                &mut pending_table_dep,
                &mut pending_git,
                &mut pending_rev,
                &mut pending_comments,
            );
            let header = trimmed
                .split('#')
                .next()
                .unwrap_or("")
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim();
            section = header.to_string();
            if let Some(dep_name) = subtable_dependency_name(&section) {
                pending_table_dep = Some(dep_name.to_string());
                pending_comments = collect_preceding_comments(&lines, idx);
            }
            continue;
        }

        if pending_table_dep.is_some() {
            if let Some((code, inline_comment)) = split_toml_comment(raw) {
                if let Some(c) = inline_comment {
                    pending_comments.push((line_no, c));
                }
                if let Some(val) = parse_kv_string(code, "git") {
                    pending_git = Some(val);
                } else if let Some(val) = parse_kv_string(code, "rev") {
                    pending_rev = Some((line_no, val));
                }
            }
            continue;
        }

        if is_dependency_table_section(&section)
            && let Some((code, inline_comment)) = split_toml_comment(raw)
            && let Some((lhs, rhs)) = code.split_once('=')
        {
            let dep_name = lhs.trim().trim_matches('"');
            let rhs = rhs.trim();
            if !dep_name.is_empty() && rhs.starts_with('{') {
                let synthetic = format!("entry = {rhs}");
                if let Ok(val) = toml::from_str::<toml::Value>(&synthetic)
                    && let Some(tbl) = val.get("entry").and_then(toml::Value::as_table)
                    && let (Some(git_url), Some(pinned_rev)) = (
                        tbl.get("git").and_then(toml::Value::as_str),
                        tbl.get("rev").and_then(toml::Value::as_str),
                    )
                {
                    let mut comments = collect_preceding_comments(&lines, idx);
                    if let Some(c) = inline_comment {
                        comments.push((line_no, c));
                    }
                    pins.push(CargoGitPin {
                        manifest_path: manifest_path.to_string(),
                        line: line_no,
                        dependency: dep_name.to_string(),
                        git_url: git_url.to_string(),
                        pinned_rev: pinned_rev.to_string(),
                        adjacent_comments: comments,
                    });
                }
            }
        }
    }

    flush_table_dep(
        &mut pins,
        &mut pending_table_dep,
        &mut pending_git,
        &mut pending_rev,
        &mut pending_comments,
    );

    pins
}

fn is_dependency_table_section(section: &str) -> bool {
    matches!(
        section,
        "dependencies" | "dev-dependencies" | "build-dependencies" | "workspace.dependencies"
    ) || (section.starts_with("target.")
        && (section.ends_with(".dependencies")
            || section.ends_with(".dev-dependencies")
            || section.ends_with(".build-dependencies")))
}

fn subtable_dependency_name(section: &str) -> Option<&str> {
    for prefix in [
        "workspace.dependencies.",
        "dependencies.",
        "dev-dependencies.",
        "build-dependencies.",
    ] {
        if let Some(rest) = section.strip_prefix(prefix)
            && !rest.is_empty()
            && !rest.contains('.')
        {
            return Some(rest);
        }
    }
    None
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

fn parse_kv_string(code: &str, key: &str) -> Option<String> {
    let (lhs, rhs) = code.split_once('=')?;
    if lhs.trim() != key {
        return None;
    }
    let synthetic = format!("v = {}", rhs.trim());
    let val = toml::from_str::<toml::Value>(&synthetic).ok()?;
    val.get("v")?.as_str().map(ToString::to_string)
}

/// Finds commit-SHA-like hex tokens in adjacent comments that do not match `pinned_rev`.
pub fn find_stale_comment_shas(
    pinned_rev: &str,
    comments: &[(usize, String)],
) -> Vec<StaleCommentSha> {
    let pinned_lower = pinned_rev.to_ascii_lowercase();
    let mut stale = Vec::new();

    for (line_no, text) in comments {
        for tok in extract_hex_sha_tokens(text) {
            if !pinned_lower.starts_with(&tok) && !tok.starts_with(&pinned_lower) {
                stale.push(StaleCommentSha {
                    line: *line_no,
                    sha: tok,
                    comment: text.clone(),
                });
            }
        }
    }
    stale
}

fn extract_hex_sha_tokens(text: &str) -> Vec<String> {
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

        let prev = start.checked_sub(1).map(|p| bytes[p]);
        let next = (end < n).then(|| bytes[end]);
        if matches!(prev, Some(b'/' | b'_' | b'-' | b'.')) || matches!(next, Some(b'/' | b'_')) {
            continue;
        }
        if tok.starts_with("0x") || tok.starts_with("0X") {
            continue;
        }

        let len = tok.len();
        if !(7..=40).contains(&len) {
            continue;
        }
        if !tok
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            continue;
        }
        let has_digit = tok.bytes().any(|b| b.is_ascii_digit());
        let has_hex_letter = tok.bytes().any(|b| (b'a'..=b'f').contains(&b));
        if (has_digit && has_hex_letter) || len == 40 {
            out.push(tok.to_string());
        }
    }
    out
}

fn git_url_slug(url: &str) -> Option<String> {
    let trimmed = url.trim().trim_end_matches('/');
    let tail = trimmed.rsplit(['/', ':']).next()?;
    let slug = tail.strip_suffix(".git").unwrap_or(tail);
    (!slug.is_empty()).then(|| slug.to_ascii_lowercase())
}

/// Computes cross-repo `Cargo.toml` pin lag and stale adjacent SHA comments for `repos`.
pub fn detect_pin_drift(repos: &[RepoGroundState]) -> Vec<PinDrift> {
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

    let git_handles: BTreeMap<&str, GitSource> = repos
        .iter()
        .filter_map(|r| {
            GitSource::open_with_timeout(Path::new(&r.path), GROUND_GIT_TIMEOUT)
                .ok()
                .map(|g| (r.path.as_str(), g))
        })
        .collect();

    compute_pin_drift_with(
        &manifests,
        repos,
        |target_repo_path, pinned_rev, origin_main_sha| {
            let Some(git) = git_handles.get(target_repo_path) else {
                return (None, false);
            };
            let is_anc = git.contains(pinned_rev, origin_main_sha).unwrap_or(false);
            if is_anc {
                let behind = git.count_between(pinned_rev, origin_main_sha).ok();
                (behind, false)
            } else {
                (None, true)
            }
        },
    )
}

/// Pure core of cross-repo pin-drift evaluation, taking a revision-distance oracle
/// `(target_repo_path, pinned_rev, target_origin_main_sha) -> (commits_behind, diverged)`.
pub fn compute_pin_drift_with<F>(
    manifests: &[(String, String, String)],
    repos: &[RepoGroundState],
    mut rev_distance: F,
) -> Vec<PinDrift>
where
    F: FnMut(&str, &str, &str) -> (Option<usize>, bool),
{
    let mut by_remote: BTreeMap<String, &RepoGroundState> = BTreeMap::new();
    let mut by_slug: BTreeMap<String, &RepoGroundState> = BTreeMap::new();
    for r in repos {
        if let Some(ref url) = r.remote_url {
            let norm = normalize_remote(url);
            if !norm.is_empty() {
                by_remote.insert(norm, r);
            }
        }
        by_slug.insert(r.name.to_ascii_lowercase(), r);
    }

    let mut drifts = Vec::new();
    for (consumer_repo, manifest_path, content) in manifests {
        for pin in extract_cargo_git_pins(manifest_path, content) {
            let stale_comment_shas =
                find_stale_comment_shas(&pin.pinned_rev, &pin.adjacent_comments);

            let norm_url = normalize_remote(&pin.git_url);
            let matched_repo = by_remote
                .get(&norm_url)
                .copied()
                .or_else(|| git_url_slug(&pin.git_url).and_then(|s| by_slug.get(&s).copied()));

            let mut target_repo = None;
            let mut target_origin_main_sha = None;
            let mut commits_behind = None;
            let mut behind_origin_main = false;
            let mut diverged = false;

            if let Some(target) = matched_repo {
                target_repo = Some(target.name.clone());
                if let Some(ref om_sha) = target.origin_main_sha {
                    target_origin_main_sha = Some(om_sha.clone());
                    let pinned_l = pin.pinned_rev.to_ascii_lowercase();
                    let om_l = om_sha.to_ascii_lowercase();
                    if !om_l.starts_with(&pinned_l) && !pinned_l.starts_with(&om_l) {
                        let (behind, is_div) = rev_distance(&target.path, &pin.pinned_rev, om_sha);
                        commits_behind = behind;
                        behind_origin_main = behind.is_some_and(|n| n > 0);
                        diverged = is_div || (!behind_origin_main && behind.is_none());
                    }
                }
            }

            if behind_origin_main || diverged || !stale_comment_shas.is_empty() {
                drifts.push(PinDrift {
                    consumer_repo: consumer_repo.clone(),
                    manifest_path: pin.manifest_path,
                    line: pin.line,
                    dependency: pin.dependency,
                    git_url: pin.git_url,
                    pinned_rev: pin.pinned_rev,
                    target_repo,
                    target_origin_main_sha,
                    commits_behind,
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
    drifts
}
