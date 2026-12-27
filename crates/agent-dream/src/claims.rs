//! Deterministic claim checks against live host state, rendered as the
//! digest's `## leads` section. Report-only and pure (no I/O): the CLI gathers
//! docs, memory files, live agents, `git grep` output, unit files, and disk
//! existence in `dream_claims.rs` and hands them here.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

/// Per-group caps for `format()` / `format_with_seed()`.
pub const MAX_AGENT_LEADS: usize = 15;
pub const MAX_BUILD_LEADS: usize = 15;
pub const MAX_RETIRED_LEADS: usize = 15;
pub const MAX_UNIT_LEADS: usize = 15;
pub const MAX_PATH_LEADS: usize = 15;
pub const MAX_NOTES_SHOWN: usize = 10;

/// Per-project cap applied before the overall group cap when multiple projects
/// have leads in the same group.
pub const MAX_LEADS_PER_PROJECT: usize = 3;

/// Maximum examples shown per retired-name lead.
pub const MAX_RETIRED_EXAMPLES: usize = 3;

/// One rule in the host-state `dream.renames` JSON list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameRule {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub keep: Vec<String>,
}

/// Default rename map when host state `dream.renames` is absent.
pub fn default_renames() -> Vec<RenameRule> {
    vec![RenameRule {
        from: "gomuxai".to_string(),
        to: "rmuxai".to_string(),
        keep: Vec::new(),
    }]
}

/// One doc, handoff, or memory file passed into the pure claim matchers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DocText {
    /// Path to the file on disk.
    pub path: String,
    /// Project directory this doc or memory belongs to, if known.
    pub project: Option<String>,
    /// True when the file comes from a memory directory.
    pub is_memory: bool,
    /// The memory directory containing this file, if `is_memory`.
    pub memory_dir: Option<String>,
    /// Full text of the file.
    pub text: String,
}

/// All deterministic claim leads checked against live state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Leads {
    pub agents: Vec<AgentLead>,
    pub builds: Vec<BuildLead>,
    pub retired: Vec<RetiredLead>,
    pub units: Vec<UnitLead>,
    pub paths: Vec<PathLead>,
    pub notes: Vec<String>,
}

impl Leads {
    pub fn is_empty(&self) -> bool {
        self.agents.is_empty()
            && self.builds.is_empty()
            && self.retired.is_empty()
            && self.units.is_empty()
            && self.paths.is_empty()
            && self.notes.is_empty()
    }
}

/// A doc or memory file names a known agent that is no longer live.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentLead {
    pub path: String,
    pub line: usize,
    pub mentions: usize,
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default)]
    pub live_in_project: Vec<String>,
}

/// A doc or memory file names a build/bundle id superseded at repo HEAD.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildLead {
    pub path: String,
    pub line: usize,
    pub repo: String,
    pub prefix: String,
    pub claimed: String,
    pub claimed_num: u64,
    pub repo_token: String,
    pub repo_num: u64,
    pub repo_path: String,
    pub repo_line: usize,
}

/// A scoped repo or memory dir still mentions a retired name.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredLead {
    pub target: String,
    /// `"repo"` or `"memory"`.
    pub target_kind: String,
    /// Project directory this memory dir belongs to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    pub from: String,
    pub to: String,
    pub count: usize,
    #[serde(default)]
    pub examples: Vec<String>,
}

/// A doc or memory file names a systemd user unit that `list-unit-files` does not list.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitLead {
    pub path: String,
    pub line: usize,
    pub unit: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

/// A doc or memory file names a backticked absolute or `~/` path that does not exist on disk.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathLead {
    pub path: String,
    pub line: usize,
    pub claimed: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

/// A parsed `<prefix>-<N>` or `<prefix>-<N>-<hex 6+>` build/bundle token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildId {
    pub raw: String,
    pub prefix: String,
    pub num: u64,
    pub hex: Option<String>,
}

/// One build/bundle hit parsed from `git grep -n -E` on non-doc repo files at HEAD.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepoBuildHit {
    pub token: String,
    pub prefix: String,
    pub num: u64,
    pub rel_path: String,
    pub line: usize,
}

// ---------------------------------------------------------------------------
// Append-only historical record paths
// ---------------------------------------------------------------------------

/// Directory segments that mark a file as an append-only historical record
/// rather than a living doc (compared case-insensitively after `\` -> `/`).
const APPEND_ONLY_DIR_SEGMENTS: &[&str] = &["history", "archive", "archives", "retro", "retros"];

/// Exact lowercase markdown basenames treated as append-only historical records.
const APPEND_ONLY_BASENAMES: &[&str] = &["changelog.md", "history.md"];

/// Lowercase markdown basename suffixes treated as append-only historical records.
const APPEND_ONLY_BASENAME_SUFFIXES: &[&str] = &["_retro.md", "-retro.md"];

/// Case-sensitive uppercase report suffixes (`STAGE_REPORT.md`, `FOO-REPORT.md`),
/// avoiding living lowercase templates like `bug-report.md` or `change-report.md`.
const APPEND_ONLY_UPPER_REPORT_SUFFIXES: &[&str] = &["_REPORT.md", "-REPORT.md"];

/// Lowercase markdown basename prefixes treated as append-only historical logs
/// (e.g. `history_2026-12-04.md`, `history-2026.md`).
const APPEND_ONLY_BASENAME_PREFIXES: &[&str] = &["history_", "history-"];

/// Returns `true` when `path` names an append-only historical record rather
/// than a living doc or memory file.
///
/// Paths are normalized (`\` -> `/`). Directory segments and retro/changelog/history
/// basenames are matched ASCII case-insensitively; report suffixes require uppercase
/// `_REPORT.md` / `-REPORT.md` so living lowercase templates (`bug-report.md`,
/// `change-report.md`) remain checked.
pub fn is_append_only_record_path(path: &str) -> bool {
    if path.is_empty() {
        return false;
    }
    let norm_raw = path.replace('\\', "/");
    let raw_base = norm_raw
        .rsplit_once('/')
        .map(|(_, file)| file)
        .unwrap_or(norm_raw.as_str());
    let norm = norm_raw.to_ascii_lowercase();
    let (dir_part, base) = match norm.rsplit_once('/') {
        Some((dir, file)) => (dir, file),
        None => ("", norm.as_str()),
    };
    if dir_part
        .split('/')
        .any(|seg| APPEND_ONLY_DIR_SEGMENTS.contains(&seg))
    {
        return true;
    }
    if APPEND_ONLY_BASENAMES.contains(&base)
        || APPEND_ONLY_BASENAME_SUFFIXES
            .iter()
            .any(|suf| base.ends_with(suf))
        || (base.ends_with(".md")
            && APPEND_ONLY_BASENAME_PREFIXES
                .iter()
                .any(|pre| base.starts_with(pre)))
    {
        return true;
    }
    APPEND_ONLY_UPPER_REPORT_SUFFIXES
        .iter()
        .any(|suf| raw_base.ends_with(suf))
}

/// Like [`is_append_only_record_path`], but strips `doc.memory_dir` (for memory
/// files) or `doc.project` when present so ancestor directories outside the
/// project/memory root (e.g. `/srv/archive/proj/AGENTS.md`) never exempt
/// living docs.
pub fn is_append_only_record_for_doc(doc: &DocText) -> bool {
    let norm_path = doc.path.replace('\\', "/");
    let root = if doc.is_memory {
        doc.memory_dir.as_deref().or(doc.project.as_deref())
    } else {
        doc.project.as_deref().or(doc.memory_dir.as_deref())
    };
    if let Some(r) = root {
        let norm_root = r.replace('\\', "/");
        let trimmed = norm_root.trim_end_matches('/');
        if !trimmed.is_empty()
            && let Some(rest) = norm_path.strip_prefix(trimmed)
            && let Some(rel) = rest.strip_prefix('/')
        {
            return is_append_only_record_path(rel);
        }
    }
    is_append_only_record_path(&norm_path)
}

// ---------------------------------------------------------------------------
// Check 1: Agent names
// ---------------------------------------------------------------------------

/// Small list of words that clearly mark a line as history rather than a live claim.
const HISTORY_WORDS: &[&str] = &["retired", "was", "former", "formerly", "ended", "history"];

/// Whether `line` contains a standalone history marker word (case-insensitive).
/// Treats `-` as part of an identifier so agent names like `ended-worker` do not
/// suppress themselves.
pub fn has_history_marker(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    HISTORY_WORDS
        .iter()
        .any(|w| contains_word_with(&lower, w, is_ident_byte))
}

/// Strips `[source: ...]` provenance tags so citations aren't flagged as live claims.
fn strip_source_brackets(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(start) = rest.find("[source:") {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        if let Some(end) = after.find(']') {
            rest = &after[end + 1..];
        } else {
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

fn is_distinctive_agent_name(s: &str) -> bool {
    s.bytes()
        .any(|b| b == b'-' || b == b'_' || b.is_ascii_digit())
}

/// Finds whole-token mentions of known-but-not-live agent names in `doc`.
/// Skips append-only historical records (`is_append_only_record_path`),
/// single plain lowercase words (names without `-`, `_`, or a digit,
/// such as `export` or `survey`, which collide with prose and subcommands),
/// `name@host`, path segments (`/name`, `name/`), filenames (`name.ext`),
/// `[source: ...]` provenance brackets, and lines with history markers.
pub fn find_departed_agent_mentions(
    doc: &DocText,
    departed: &BTreeSet<String>,
    live_in_project: &[String],
) -> Vec<AgentLead> {
    if departed.is_empty() || is_append_only_record_for_doc(doc) {
        return Vec::new();
    }
    // agent_name -> (first_line, count)
    let mut hits: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    for (idx, line) in doc.text.lines().enumerate() {
        if has_history_marker(line) {
            continue;
        }
        let scan = strip_source_brackets(line);
        let bytes = scan.as_bytes();
        let mut i = 0;
        let mut seen_on_line: BTreeSet<&str> = BTreeSet::new();
        while i < bytes.len() {
            if !is_ident_byte(bytes[i]) {
                i += 1;
                continue;
            }
            let start = i;
            while i < bytes.len() && is_ident_byte(bytes[i]) {
                i += 1;
            }
            let end = i;
            let tok = &scan[start..end];
            if tok.len() < 3 || !is_distinctive_agent_name(tok) || !departed.contains(tok) {
                continue;
            }
            // Leave names with @host (or user@name) alone, and skip path segments.
            if start > 0 && matches!(bytes[start - 1], b'@' | b'/') {
                continue;
            }
            if end < bytes.len() && matches!(bytes[end], b'@' | b'/') {
                continue;
            }
            // Skip filenames like `name.md` or `name.service`, but allow trailing sentence period.
            if end + 1 < bytes.len() && bytes[end] == b'.' && bytes[end + 1].is_ascii_alphanumeric()
            {
                continue;
            }
            if seen_on_line.insert(tok) {
                let lineno = idx + 1;
                hits.entry(tok.to_string())
                    .and_modify(|(_, count)| *count += 1)
                    .or_insert((lineno, 1));
            }
        }
    }

    let mut live: Vec<String> = live_in_project.to_vec();
    live.sort();
    live.dedup();

    let mut out: Vec<AgentLead> = hits
        .into_iter()
        .map(|(agent, (line, mentions))| AgentLead {
            path: doc.path.clone(),
            line,
            mentions,
            agent,
            project: doc.project.clone(),
            live_in_project: live.clone(),
        })
        .collect();
    out.sort_by(|a, b| a.line.cmp(&b.line).then_with(|| a.agent.cmp(&b.agent)));
    out
}

// ---------------------------------------------------------------------------
// Check 2: Build and bundle ids
// ---------------------------------------------------------------------------

/// Prefixes that are standard encodings, protocols, or ephemeral dream/act ids
/// rather than build/bundle ids.
const NON_BUILD_PREFIXES: &[&str] = &[
    "utf", "sha", "iso", "rfc", "http", "https", "tls", "dream", "act",
];

/// Generic single-word counter nouns (5+ letters) that collide with prose or JS
/// identifiers like `phase-1` / `round-2` when used without a hyphenated prefix
/// or commit-hash suffix.
const GENERIC_BARE_BUILD_WORDS: &[&str] = &[
    "phase", "stage", "round", "level", "group", "batch", "frame", "event", "state", "entry",
    "block", "check", "issue", "point", "index", "retry", "error", "value", "field", "query",
    "queue", "label",
];

/// Minimum prefix length for bare `<word>-<N>` tokens (no hyphen in prefix and
/// no `-<hex 6+>` suffix): keeps `layer-43` and `speakerd-10`, skips short
/// generic words like `tick-1`, `step-2`, `item-3`, `node-4`.
const MIN_BARE_BUILD_PREFIX_LEN: usize = 5;

/// Maximum numeric id treated as a monotonic build/bundle counter (keeps unix
/// timestamps and random hashes out).
const MAX_BUILD_NUM: u64 = 999_999;

/// Extracts `<prefix>-<N>` and `<prefix>-<N>-<hex 6+>` tokens from one line.
/// `<prefix>` is 3+ lowercase ASCII letters and hyphens (starting/ending with a
/// letter, no `--`); bare unhyphenated `<word>-<N>` without a hex suffix also
/// requires at least 5 letters and excludes generic counter words.
pub fn extract_build_ids(line: &str) -> Vec<BuildId> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if !is_ident_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_ident_byte(bytes[i]) {
            i += 1;
        }
        let tok = &line[start..i];
        if let Some(id) = parse_build_id(tok) {
            out.push(id);
        }
    }
    out
}

fn parse_build_id(tok: &str) -> Option<BuildId> {
    if tok.contains('_') || !tok.contains('-') {
        return None;
    }
    let parts: Vec<&str> = tok.split('-').collect();
    if parts.len() < 2 {
        return None;
    }

    // Try `<prefix>-<N>-<hex 6+>` first.
    if parts.len() >= 3 {
        let last = parts[parts.len() - 1];
        let prev = parts[parts.len() - 2];
        if is_hex_suffix(last) && is_build_num(prev) {
            let prefix_parts = &parts[..parts.len() - 2];
            if let Some(prefix) = valid_prefix(prefix_parts, true) {
                let num = prev.parse::<u64>().ok()?;
                if num <= MAX_BUILD_NUM {
                    return Some(BuildId {
                        raw: tok.to_string(),
                        prefix,
                        num,
                        hex: Some(last.to_string()),
                    });
                }
            }
        }
    }

    // Otherwise `<prefix>-<N>`.
    let last = parts[parts.len() - 1];
    if is_build_num(last) {
        let prefix_parts = &parts[..parts.len() - 1];
        if let Some(prefix) = valid_prefix(prefix_parts, false) {
            let num = last.parse::<u64>().ok()?;
            if num <= MAX_BUILD_NUM {
                return Some(BuildId {
                    raw: tok.to_string(),
                    prefix,
                    num,
                    hex: None,
                });
            }
        }
    }

    None
}

fn is_hex_suffix(s: &str) -> bool {
    s.len() >= 6
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_build_num(s: &str) -> bool {
    !s.is_empty() && s.len() <= 6 && s.bytes().all(|b| b.is_ascii_digit())
}

fn valid_prefix(parts: &[&str], has_hex: bool) -> Option<String> {
    if parts.is_empty() {
        return None;
    }
    for p in parts {
        if p.is_empty() || !p.bytes().all(|b| b.is_ascii_lowercase()) {
            return None;
        }
    }
    let joined = parts.join("-");
    if joined.len() < 3 || NON_BUILD_PREFIXES.contains(&joined.as_str()) {
        return None;
    }
    if !has_hex
        && parts.len() == 1
        && (joined.len() < MIN_BARE_BUILD_PREFIX_LEN
            || GENERIC_BARE_BUILD_WORDS.contains(&joined.as_str()))
    {
        return None;
    }
    Some(joined)
}

/// Parses `git grep -n -E ... HEAD` output into per-prefix build hits, skipping
/// markdown docs (`*.md`).
pub fn parse_git_grep_builds(output: &str) -> HashMap<String, Vec<RepoBuildHit>> {
    let mut map: HashMap<String, Vec<RepoBuildHit>> = HashMap::new();
    for raw_line in output.lines() {
        let Some((rel_path, lineno, text)) = parse_git_grep_line(raw_line) else {
            continue;
        };
        if rel_path.to_ascii_lowercase().ends_with(".md") {
            continue;
        }
        for id in extract_build_ids(text) {
            map.entry(id.prefix.clone())
                .or_default()
                .push(RepoBuildHit {
                    token: id.raw,
                    prefix: id.prefix,
                    num: id.num,
                    rel_path: rel_path.to_string(),
                    line: lineno,
                });
        }
    }
    map
}

/// Compares build/bundle ids claimed in `docs` against `repo_hits` from non-doc
/// files at `repo` HEAD. Skips append-only historical records
/// (`is_append_only_record_path`). Emits a lead when a doc's claimed `N` is not
/// among the repo's numbers and the repo has a strictly higher one (and the doc
/// does not already mention any current or higher `N` for that prefix).
pub fn match_build_leads(
    docs: &[&DocText],
    repo: &str,
    repo_hits: &HashMap<String, Vec<RepoBuildHit>>,
) -> Vec<BuildLead> {
    if repo_hits.is_empty() {
        return Vec::new();
    }

    // Precompute (all_nums, best_hit) per prefix.
    let mut best_by_prefix: HashMap<&str, (BTreeSet<u64>, &RepoBuildHit)> = HashMap::new();
    for (prefix, hits) in repo_hits {
        let mut nums = BTreeSet::new();
        let mut best: Option<&RepoBuildHit> = None;
        for h in hits {
            nums.insert(h.num);
            best = match best {
                None => Some(h),
                Some(cur) => {
                    let cmp = h
                        .num
                        .cmp(&cur.num)
                        .then_with(|| cur.rel_path.cmp(&h.rel_path))
                        .then_with(|| cur.line.cmp(&h.line));
                    if cmp.is_gt() { Some(h) } else { Some(cur) }
                }
            };
        }
        if let Some(b) = best {
            best_by_prefix.insert(prefix.as_str(), (nums, b));
        }
    }

    let mut out = Vec::new();
    for doc in docs {
        if is_append_only_record_for_doc(doc) {
            continue;
        }
        // prefix -> Vec<(lineno, BuildId)>
        let mut by_prefix: BTreeMap<String, Vec<(usize, BuildId)>> = BTreeMap::new();
        for (idx, line) in doc.text.lines().enumerate() {
            for id in extract_build_ids(line) {
                if best_by_prefix.contains_key(id.prefix.as_str()) {
                    by_prefix
                        .entry(id.prefix.clone())
                        .or_default()
                        .push((idx + 1, id));
                }
            }
        }
        for (prefix, mentions) in by_prefix {
            let Some((repo_nums, best)) = best_by_prefix.get(prefix.as_str()) else {
                continue;
            };
            // If the doc already mentions any number present at HEAD (or higher),
            // earlier mentions are history/changelogs rather than a stale claim.
            if mentions
                .iter()
                .any(|(_, id)| repo_nums.contains(&id.num) || id.num >= best.num)
            {
                continue;
            }
            // Pick the doc's highest claimed N (earliest line on ties).
            let Some((line, claimed)) = mentions.into_iter().max_by(|(la, a), (lb, b)| {
                a.num
                    .cmp(&b.num)
                    .then_with(|| lb.cmp(la))
                    .then_with(|| a.raw.len().cmp(&b.raw.len()))
            }) else {
                continue;
            };
            if claimed.num < best.num && !repo_nums.contains(&claimed.num) {
                out.push(BuildLead {
                    path: doc.path.clone(),
                    line,
                    repo: repo.to_string(),
                    prefix,
                    claimed: claimed.raw,
                    claimed_num: claimed.num,
                    repo_token: best.token.clone(),
                    repo_num: best.num,
                    repo_path: best.rel_path.clone(),
                    repo_line: best.line,
                });
            }
        }
    }

    out.sort_by(|a, b| {
        let gap_a = a.repo_num.saturating_sub(a.claimed_num);
        let gap_b = b.repo_num.saturating_sub(b.claimed_num);
        gap_b
            .cmp(&gap_a)
            .then_with(|| a.path.cmp(&b.path))
            .then_with(|| a.line.cmp(&b.line))
            .then_with(|| a.prefix.cmp(&b.prefix))
    });
    out
}

// ---------------------------------------------------------------------------
// Check 3: Retired names
// ---------------------------------------------------------------------------

/// Whether `line` explains a rename ("renamed", "formerly", "was called").
pub fn has_rename_context(line: &str) -> bool {
    if contains_any_word_ci(line, &["renamed", "formerly"]) {
        return true;
    }
    contains_phrase_ci(line, "was called")
}

/// Whether `path` matches any non-empty `keep` substring in `rule`.
pub fn is_kept_path(path: &str, rule: &RenameRule) -> bool {
    rule.keep
        .iter()
        .any(|k| !k.is_empty() && path.contains(k.as_str()))
}

/// Counts retired-name hits from `git grep -n -i -w <from> HEAD`, skipping
/// `rule.keep` paths and rename-context lines, returning `(count, examples)`.
pub fn parse_git_grep_retired(output: &str, rule: &RenameRule) -> (usize, Vec<String>) {
    let mut count = 0usize;
    let mut examples = Vec::new();
    for raw_line in output.lines() {
        let Some((rel_path, lineno, text)) = parse_git_grep_line(raw_line) else {
            continue;
        };
        if is_kept_path(rel_path, rule) || has_rename_context(text) {
            continue;
        }
        count += 1;
        if examples.len() < MAX_RETIRED_EXAMPLES {
            examples.push(format!("{rel_path}:{lineno}"));
        }
    }
    (count, examples)
}

/// Counts lines naming `rule.from` (case-insensitive whole word) in `docs`,
/// skipping `rule.keep` paths and rename-context lines.
pub fn count_retired_in_docs(docs: &[&DocText], rule: &RenameRule) -> (usize, Vec<String>) {
    if rule.from.is_empty() {
        return (0, Vec::new());
    }
    let needle = rule.from.to_ascii_lowercase();
    let mut count = 0usize;
    let mut examples = Vec::new();
    for doc in docs {
        if is_kept_path(&doc.path, rule) {
            continue;
        }
        let label = doc.path.rsplit('/').next().unwrap_or(&doc.path);
        for (idx, line) in doc.text.lines().enumerate() {
            if has_rename_context(line) {
                continue;
            }
            if contains_word_ci(line, &needle) {
                count += 1;
                if examples.len() < MAX_RETIRED_EXAMPLES {
                    examples.push(format!("{label}:{}", idx + 1));
                }
            }
        }
    }
    (count, examples)
}

// ---------------------------------------------------------------------------
// Check 4: Units and absolute / home paths
// ---------------------------------------------------------------------------

const UNIT_SUFFIXES: &[&str] = &[".service", ".timer", ".socket"];

/// Common hyphenated English modifiers that can precede "unit" without naming a systemd unit.
const BARE_UNIT_STOP_PREFIXES: &[&str] = &[
    "per-", "non-", "multi-", "single-", "user-", "system-", "read-", "write-", "long-", "short-",
    "self-", "auto-", "one-", "two-", "sub-", "pre-", "post-", "cross-", "in-", "out-", "no-",
    "all-", "half-", "full-", "test-", "each-", "every-",
];

/// Placeholder or glob characters that disqualify a unit or path token.
const PLACEHOLDER_CHARS: &[char] = &['<', '>', '*', '?', '[', ']', '{', '}', '$', '|', '=', '%'];

/// Extracts systemd unit names from markdown `text` (outside fenced code blocks):
/// - `<name>.service`, `<name>.timer`, `<name>.socket` (not preceded by `/`, no globs/placeholders)
/// - bare hyphenated `<name>` followed by the word `"unit"` (e.g. `` `gomuxai-bus` unit ``).
///
/// Deduplicates by unit name, keeping the earliest 1-based line number.
pub fn extract_unit_names(text: &str) -> Vec<(usize, String)> {
    let mut first_line: BTreeMap<String, usize> = BTreeMap::new();
    let mut fence = false;

    for (idx, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            fence = !fence;
            continue;
        }
        if fence {
            continue;
        }
        let lineno = idx + 1;

        // Pass 1: explicit <name>.service|.timer|.socket
        for unit in extract_suffixed_units(line) {
            first_line.entry(unit).or_insert(lineno);
        }

        // Pass 2: bare hyphenated name immediately followed by "unit"
        for unit in extract_bare_units(line) {
            // Avoid double-reporting if `<unit>.service`/`.timer`/`.socket` is also on the doc.
            let already_suffixed = UNIT_SUFFIXES
                .iter()
                .any(|suf| first_line.contains_key(&format!("{unit}{suf}")));
            if !already_suffixed {
                first_line.entry(unit).or_insert(lineno);
            }
        }
    }

    let mut out: Vec<(usize, String)> = first_line
        .into_iter()
        .map(|(unit, line)| (line, unit))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    out
}

fn extract_suffixed_units(line: &str) -> Vec<String> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if !is_unit_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_unit_byte(bytes[i]) {
            i += 1;
        }
        let end = i;
        // Skip paths like `/etc/systemd/system/foo.service` or `systemd/foo.service`,
        // and skip tokens abutting glob/placeholder syntax like `rmuxai-*.service`.
        if start > 0
            && matches!(
                bytes[start - 1],
                b'/' | b'*' | b'<' | b'$' | b'{' | b'[' | b'?'
            )
        {
            continue;
        }
        if end < bytes.len() && matches!(bytes[end], b'/' | b'*' | b'>' | b'}' | b']') {
            continue;
        }
        let tok = line[start..end].trim_end_matches('.');
        let Some(suf) = UNIT_SUFFIXES.iter().find(|s| tok.ends_with(*s)) else {
            continue;
        };
        let stem = &tok[..tok.len() - suf.len()];
        if stem.len() < 2
            || !stem.as_bytes()[0].is_ascii_alphanumeric()
            || stem.contains("..")
            || tok.contains(PLACEHOLDER_CHARS)
        {
            continue;
        }
        out.push(tok.to_string());
    }
    out
}

fn extract_bare_units(line: &str) -> Vec<String> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let mut out = Vec::new();
    for pair in words.windows(2) {
        let prev_raw = pair[0];
        let next_raw = pair[1];
        let next_clean = next_raw.trim_matches(|c: char| {
            matches!(
                c,
                '`' | '\'' | '"' | '(' | ')' | '[' | ']' | ',' | '.' | ';' | ':' | '?'
            )
        });
        if !next_clean.eq_ignore_ascii_case("unit") {
            continue;
        }
        // Do not cross sentence/clause punctuation between prev and "unit".
        if prev_raw.ends_with(['.', ',', ';', ':', ')', ']', '—', '!']) {
            continue;
        }
        let cand = prev_raw.trim_matches(|c: char| matches!(c, '`' | '\'' | '"' | '(' | '['));
        if !is_valid_bare_unit(cand) {
            continue;
        }
        out.push(cand.to_string());
    }
    out
}

fn is_valid_bare_unit(s: &str) -> bool {
    if s.len() < 4 || !s.contains('-') || s.contains('/') || s.contains('.') {
        return false;
    }
    if s.contains(PLACEHOLDER_CHARS) || s.contains("--") {
        return false;
    }
    let bytes = s.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return false;
    }
    if !bytes[bytes.len() - 1].is_ascii_alphanumeric() {
        return false;
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return false;
    }
    if BARE_UNIT_STOP_PREFIXES.iter().any(|p| s.starts_with(p)) {
        return false;
    }
    true
}

/// Whether `unit` (either `<name>.<type>` or bare `<name>`) is present in the
/// `systemctl --user list-unit-files` set (accounting for `@` template units).
pub fn unit_exists(unit: &str, known_units: &BTreeSet<String>) -> bool {
    if let Some(suf) = UNIT_SUFFIXES.iter().find(|s| unit.ends_with(*s)) {
        if known_units.contains(unit) {
            return true;
        }
        let stem = &unit[..unit.len() - suf.len()];
        if let Some((prefix, _)) = stem.split_once('@')
            && known_units.contains(&format!("{prefix}@{suf}"))
        {
            return true;
        }
        return false;
    }
    UNIT_SUFFIXES.iter().any(|suf| {
        known_units.contains(&format!("{unit}{suf}"))
            || known_units.contains(&format!("{unit}@{suf}"))
    })
}

/// Real Unix filesystem root prefixes checked for backticked absolute paths
/// (excluding `/tmp`, `/proc`, `/sys`, mount/runtime roots `/mnt`, `/media`,
/// `/Volumes`, `/run` that can block on dead mounts or hold ephemeral sockets,
/// and slash-commands like `/clear`).
const ABS_PATH_ROOTS: &[&str] = &[
    "/home/",
    "/Users/",
    "/var/",
    "/etc/",
    "/opt/",
    "/usr/",
    "/srv/",
    "/Library/",
    "/Applications/",
    "/private/",
    "/root/",
    "/bin/",
    "/sbin/",
    "/lib/",
    "/lib64/",
];

/// Host-state configurable phrases (`dream.remote_cues`) that mark a line,
/// markdown heading/header, or file basename as describing another host rather
/// than this machine.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteCues {
    /// Case-insensitive phrases on a line marking another host.
    #[serde(default)]
    pub lines: Vec<String>,
    /// Case-insensitive phrases in a markdown heading or frontmatter header marking another host.
    #[serde(default)]
    pub headings: Vec<String>,
    /// Case-insensitive substrings in a file basename marking a file about another host.
    #[serde(default)]
    pub files: Vec<String>,
}

/// Short, generic default remote-host cues used when host state
/// `dream.remote_cues` is absent. Machine-specific terms (such as OS names,
/// deployment tools, or file patterns) belong in host state.
pub fn default_remote_cues() -> RemoteCues {
    RemoteCues {
        lines: vec![
            "on another host".into(),
            "on the other host".into(),
            "remote host".into(),
            "remote machine".into(),
        ],
        headings: vec![
            "remote host".into(),
            "remote machine".into(),
            "other hosts".into(),
        ],
        files: Vec::new(),
    }
}

/// Extracts backticked absolute paths and `~/` paths from markdown `text`
/// (outside fenced code blocks), skipping `/tmp`, `/proc`, `/sys`, `/mnt`,
/// `/media`, `/Volumes`, `/run`, globs, non-line-ref colons, and
/// `<placeholder>` paths. Deduplicates by path, keeping the earliest line.
pub fn extract_abs_and_home_paths(text: &str) -> Vec<(usize, String)> {
    extract_local_abs_and_home_paths("", text, "", &[], &RemoteCues::default())
}

/// Like [`extract_abs_and_home_paths`], but also skips append-only historical
/// records (`is_append_only_record_path`) and paths whose file, active
/// markdown section heading, or line explicitly names another host (`other_hosts`
/// or `cues`), unless the prose names `this_host`. Backticked spans and tokens
/// containing `/` are stripped before matching host names so paths cannot mark
/// themselves as remote.
pub fn extract_local_abs_and_home_paths(
    doc_path: &str,
    text: &str,
    this_host: &str,
    other_hosts: &[String],
    cues: &RemoteCues,
) -> Vec<(usize, String)> {
    if is_append_only_record_path(doc_path)
        || file_is_other_host(doc_path, text, this_host, other_hosts, cues)
    {
        return Vec::new();
    }
    let mut first_line: BTreeMap<String, usize> = BTreeMap::new();
    let mut fence = false;
    let mut heading_other_host = false;

    for (idx, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            fence = !fence;
            continue;
        }
        if fence {
            continue;
        }
        if let Some(heading) = markdown_heading(trimmed) {
            heading_other_host =
                text_names_other_host(heading, this_host, other_hosts, &cues.headings);
        }
        if heading_other_host || text_names_other_host(line, this_host, other_hosts, &cues.lines) {
            continue;
        }
        let lineno = idx + 1;
        for span in backtick_spans(line) {
            if let Some(path) = normalize_abs_or_home_path(span) {
                first_line.entry(path).or_insert(lineno);
            }
        }
    }

    let mut out: Vec<(usize, String)> = first_line
        .into_iter()
        .map(|(path, line)| (line, path))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    out
}

fn markdown_heading(trimmed: &str) -> Option<&str> {
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    if !(1..=6).contains(&hashes) {
        return None;
    }
    let rest = &trimmed[hashes..];
    rest.strip_prefix(' ').map(str::trim)
}

fn file_is_other_host(
    doc_path: &str,
    text: &str,
    this_host: &str,
    other_hosts: &[String],
    cues: &RemoteCues,
) -> bool {
    let base = doc_path.rsplit('/').next().unwrap_or(doc_path);
    let base_lower = base.to_ascii_lowercase();
    let this_lower = this_host.trim().to_ascii_lowercase();
    if !base_lower.is_empty() {
        let base_mentions_this = !this_lower.is_empty() && base_lower.contains(&this_lower);
        if !base_mentions_this {
            if names_peer_host(&base_lower, &this_lower, other_hosts) {
                return true;
            }
            for pat in &cues.files {
                let p = pat.trim().to_ascii_lowercase();
                if !p.is_empty() && base_lower.contains(&p) {
                    return true;
                }
            }
        }
    }

    // Inspect YAML frontmatter (name/description) and an H1 document title at
    // the top of the file; H2+ sections and body lines are checked per section/line.
    let mut header = String::new();
    let mut lines = text.lines().peekable();
    if lines.peek().is_some_and(|l| l.trim() == "---") {
        lines.next();
        for line in lines.by_ref().take(20) {
            if line.trim() == "---" {
                break;
            }
            header.push_str(line);
            header.push('\n');
        }
    }
    for line in lines.take(8) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(h1) = trimmed.strip_prefix("# ") {
            header.push_str(h1.trim());
            header.push('\n');
        }
        break;
    }
    if header.is_empty() {
        return false;
    }
    text_names_other_host(&header, this_host, other_hosts, &cues.headings)
}

/// Strips inline backticked spans (`...`) and any whitespace-delimited token
/// containing `/` so path tokens cannot match as peer host names.
fn prose_without_paths(text: &str) -> String {
    let mut no_ticks = String::with_capacity(text.len());
    for line in text.lines() {
        let mut rest = line;
        while let Some(i) = rest.find('`') {
            no_ticks.push_str(&rest[..i]);
            let after = &rest[i + 1..];
            let Some(j) = after.find('`') else {
                no_ticks.push_str(&rest[i..]);
                rest = "";
                break;
            };
            no_ticks.push(' ');
            rest = &after[j + 1..];
        }
        no_ticks.push_str(rest);
        no_ticks.push('\n');
    }
    let mut out = String::with_capacity(no_ticks.len());
    for word in no_ticks.split_whitespace() {
        if !word.contains('/') {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(word);
        }
    }
    out
}

fn text_names_other_host(
    text: &str,
    this_host: &str,
    other_hosts: &[String],
    phrases: &[String],
) -> bool {
    let prose = prose_without_paths(text);
    let lower = prose.to_ascii_lowercase();
    let this_lower = this_host.trim().to_ascii_lowercase();
    if !this_lower.is_empty() && contains_word_with(&lower, &this_lower, is_ident_byte) {
        return false;
    }
    if names_peer_host(&lower, &this_lower, other_hosts) {
        return true;
    }
    phrases.iter().any(|p| {
        let pl = p.trim().to_ascii_lowercase();
        !pl.is_empty() && contains_phrase_lower(&lower, &pl)
    })
}

fn names_peer_host(lower: &str, this_lower: &str, other_hosts: &[String]) -> bool {
    for h in other_hosts {
        let hl = h.trim().to_ascii_lowercase();
        if hl.len() < 3 || hl == this_lower {
            continue;
        }
        if contains_word_with(lower, &hl, is_ident_byte) {
            return true;
        }
    }
    false
}

fn backtick_spans(line: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = line;
    while let Some(i) = rest.find('`') {
        let after = &rest[i + 1..];
        let Some(j) = after.find('`') else { break };
        let s = after[..j].trim();
        if !s.is_empty() {
            out.push(s);
        }
        rest = &after[j + 1..];
    }
    out
}

fn is_line_ref(tail: &str) -> bool {
    if tail.is_empty() {
        return false;
    }
    if tail.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    if let Some((a, b)) = tail.split_once(':') {
        return !a.is_empty()
            && !b.is_empty()
            && a.bytes().all(|c| c.is_ascii_digit())
            && b.bytes().all(|c| c.is_ascii_digit());
    }
    if let Some((a, b)) = tail.split_once('-') {
        return !a.is_empty()
            && !b.is_empty()
            && a.bytes().all(|c| c.is_ascii_digit())
            && b.bytes().all(|c| c.is_ascii_digit());
    }
    false
}

fn normalize_abs_or_home_path(span: &str) -> Option<String> {
    if span.is_empty() || span.chars().any(char::is_whitespace) {
        return None;
    }
    // Strip trailing prose punctuation (keep `/.` intact if present).
    let mut t = span.trim_end_matches([',', ';', ')']);
    if t.ends_with('.') && !t.ends_with("/.") && !t.ends_with("..") {
        t = t.trim_end_matches('.');
    }
    // Strip `:12`, `:12-34`, `:12:3` line references; skip any other `:`
    // (such as PATH lists like `/usr/bin:/bin` or URLs).
    if let Some((head, tail)) = t.split_once(':') {
        if is_line_ref(tail) {
            t = head;
        } else {
            return None;
        }
    }
    if t.is_empty()
        || t.contains(PLACEHOLDER_CHARS)
        || t.contains("...")
        || t.contains('…')
        || t.contains("://")
        || t.contains('@')
        || t.contains('"')
        || t.contains('\'')
    {
        return None;
    }
    if let Some(rest) = t.strip_prefix("~/") {
        let clean_rest = rest.trim_matches('/');
        if clean_rest.is_empty() {
            return None;
        }
        return Some(t.trim_end_matches('/').to_string());
    }
    // Skip /tmp, /proc, /sys explicitly.
    if t == "/tmp"
        || t.starts_with("/tmp/")
        || t == "/proc"
        || t.starts_with("/proc/")
        || t == "/sys"
        || t.starts_with("/sys/")
    {
        return None;
    }
    for root in ABS_PATH_ROOTS {
        if let Some(rest) = t.strip_prefix(root) {
            let clean_rest = rest.trim_matches('/');
            if !clean_rest.is_empty() {
                return Some(t.trim_end_matches('/').to_string());
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Formatting (`## leads`)
// ---------------------------------------------------------------------------

/// Renders `Leads` as the digest's `## leads` section (with `seed = 0`).
pub fn format(leads: &Leads) -> String {
    format_with_seed(leads, 0)
}

/// Renders `Leads` as the digest's `## leads` section, starting with
/// `\n## leads\n\n`. Each signal is one line naming what's claimed, where,
/// what live state says, and a command a dream can run to check it. Each group
/// caps per project (`MAX_LEADS_PER_PROJECT`) before the overall group cap and
/// rotates the cut deterministically by `seed` (pass the dream id so later
/// dreams see different slices).
pub fn format_with_seed(leads: &Leads, seed: u64) -> String {
    let mut b = String::from(
        "\n## leads\n\nClaims in docs and memory that differ from live state (report-only leads; check before acting).\n\n",
    );
    if leads.is_empty() {
        b += "- none\n";
        return b;
    }

    let mut wrote_section = false;

    if !leads.agents.is_empty() {
        wrote_section = true;
        b += "### departed agents\n\n";
        let shown = select_capped(
            &leads.agents,
            MAX_AGENT_LEADS,
            MAX_LEADS_PER_PROJECT,
            seed,
            |a| a.project.clone().unwrap_or_else(|| parent_bucket(&a.path)),
        );
        for a in &shown {
            let extra = if a.mentions > 1 {
                format!(" (+{} more)", a.mentions - 1)
            } else {
                String::new()
            };
            let live = if a.live_in_project.is_empty() {
                "none".to_string()
            } else {
                a.live_in_project
                    .iter()
                    .map(|n| format!("`{n}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let _ = writeln!(
                b,
                "- `{}:{}`{extra} names `{}` (not live; live in project: {live}) — `agent fleet`",
                a.path, a.line, a.agent
            );
        }
        if leads.agents.len() > shown.len() {
            let rem = leads.agents.len() - shown.len();
            let _ = writeln!(
                b,
                "- ({rem} more departed-agent leads — `agent dream claims`)"
            );
        }
    }

    if !leads.builds.is_empty() {
        if wrote_section {
            b.push('\n');
        }
        wrote_section = true;
        b += "### build and bundle ids\n\n";
        let shown = select_capped(
            &leads.builds,
            MAX_BUILD_LEADS,
            MAX_LEADS_PER_PROJECT,
            seed,
            |item| item.repo.clone(),
        );
        for item in &shown {
            let _ = writeln!(
                b,
                "- `{}:{}` says `{}`; `{}:{}` pins `{}` — `git -C {} grep -n {}- HEAD -- ':!*.md'`",
                item.path,
                item.line,
                item.claimed,
                item.repo_path,
                item.repo_line,
                item.repo_token,
                item.repo,
                item.prefix
            );
        }
        if leads.builds.len() > shown.len() {
            let rem = leads.builds.len() - shown.len();
            let _ = writeln!(b, "- ({rem} more build-id leads — `agent dream claims`)");
        }
    }

    if !leads.retired.is_empty() {
        if wrote_section {
            b.push('\n');
        }
        wrote_section = true;
        b += "### retired names\n\n";
        let shown = select_capped(
            &leads.retired,
            MAX_RETIRED_LEADS,
            MAX_LEADS_PER_PROJECT,
            seed,
            |r| r.project.clone().unwrap_or_else(|| r.target.clone()),
        );
        for r in &shown {
            let ex = if r.examples.is_empty() {
                String::new()
            } else {
                let joined = r
                    .examples
                    .iter()
                    .map(|e| format!("`{e}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(", e.g. {joined}")
            };
            let cmd = if r.target_kind == "repo" {
                format!("git -C {} grep -n -i -w {} HEAD", r.target, r.from)
            } else if let Some(proj) = &r.project {
                format!("agent dream claims --project {proj}")
            } else {
                format!("agent dream read {}", r.target)
            };
            let _ = writeln!(
                b,
                "- `{}`: {} mention{} of `{}` (renamed `{}`){ex} — `{cmd}`",
                r.target,
                r.count,
                if r.count == 1 { "" } else { "s" },
                r.from,
                r.to
            );
        }
        if leads.retired.len() > shown.len() {
            let rem = leads.retired.len() - shown.len();
            let _ = writeln!(
                b,
                "- ({rem} more retired-name leads — `agent dream claims`)"
            );
        }
    }

    if !leads.units.is_empty() {
        if wrote_section {
            b.push('\n');
        }
        wrote_section = true;
        b += "### missing units\n\n";
        let shown = select_capped(
            &leads.units,
            MAX_UNIT_LEADS,
            MAX_LEADS_PER_PROJECT,
            seed,
            |u| u.project.clone().unwrap_or_else(|| parent_bucket(&u.path)),
        );
        for u in &shown {
            let _ = writeln!(
                b,
                "- `{}:{}` names unit `{}` (not in systemd user unit files) — `agent dream state`",
                u.path, u.line, u.unit
            );
        }
        if leads.units.len() > shown.len() {
            let rem = leads.units.len() - shown.len();
            let _ = writeln!(
                b,
                "- ({rem} more missing-unit leads — `agent dream claims`)"
            );
        }
    }

    if !leads.paths.is_empty() {
        if wrote_section {
            b.push('\n');
        }
        wrote_section = true;
        b += "### missing paths\n\n";
        let shown = select_capped(
            &leads.paths,
            MAX_PATH_LEADS,
            MAX_LEADS_PER_PROJECT,
            seed,
            |p| p.project.clone().unwrap_or_else(|| parent_bucket(&p.path)),
        );
        for p in &shown {
            let _ = writeln!(
                b,
                "- `{}:{}` names `{}` (not found on disk) — `agent dream read {}`",
                p.path, p.line, p.claimed, p.claimed
            );
        }
        if leads.paths.len() > shown.len() {
            let rem = leads.paths.len() - shown.len();
            let _ = writeln!(
                b,
                "- ({rem} more missing-path leads — `agent dream claims`)"
            );
        }
    }

    if !leads.notes.is_empty() {
        if wrote_section {
            b.push('\n');
        }
        b += "### notes\n\n";
        for n in leads.notes.iter().take(MAX_NOTES_SHOWN) {
            let _ = writeln!(b, "- {n}");
        }
        if leads.notes.len() > MAX_NOTES_SHOWN {
            let rem = leads.notes.len() - MAX_NOTES_SHOWN;
            let _ = writeln!(b, "- ({rem} more notes)");
        }
    }

    b
}

fn parent_bucket(path: &str) -> String {
    match path.rsplit_once('/') {
        Some((dir, _)) if !dir.is_empty() => dir.to_string(),
        _ => "(machine)".to_string(),
    }
}

/// Selects up to `group_cap` items, capping each project bucket at
/// `per_project_cap` when multiple buckets exist, and rotating bucket order and
/// within-bucket slices deterministically by `seed`.
fn select_capped<'a, T>(
    items: &'a [T],
    group_cap: usize,
    per_project_cap: usize,
    seed: u64,
    bucket_of: impl Fn(&T) -> String,
) -> Vec<&'a T> {
    if items.is_empty() || group_cap == 0 {
        return Vec::new();
    }
    let mut bucket_map: BTreeMap<String, Vec<&'a T>> = BTreeMap::new();
    for item in items {
        bucket_map.entry(bucket_of(item)).or_default().push(item);
    }
    if bucket_map.len() == 1 {
        let mut only: Vec<&'a T> = bucket_map.into_values().next().unwrap();
        if only.len() > group_cap && seed > 0 {
            let rot = (seed as usize).wrapping_mul(group_cap) % only.len();
            only.rotate_left(rot);
        }
        only.truncate(group_cap);
        return only;
    }

    let mut buckets: Vec<Vec<&'a T>> = bucket_map.into_values().collect();
    let nb = buckets.len();
    if seed > 0 {
        buckets.rotate_left((seed as usize) % nb);
        for b in &mut buckets {
            if b.len() > per_project_cap {
                let step = (seed as usize).wrapping_mul(per_project_cap) % b.len();
                b.rotate_left(step);
            }
        }
    }

    let mut out = Vec::with_capacity(group_cap.min(items.len()));
    for round in 0..per_project_cap {
        for b in &buckets {
            if out.len() >= group_cap {
                return out;
            }
            if let Some(item) = b.get(round) {
                out.push(*item);
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Shared pure parsing helpers
// ---------------------------------------------------------------------------

/// Parses one `git grep -n ... HEAD` output line: `HEAD:<path>:<line>:<text>`.
pub fn parse_git_grep_line(raw: &str) -> Option<(&str, usize, &str)> {
    let raw = raw.trim_end_matches('\r');
    let rest = raw.strip_prefix("HEAD:").unwrap_or(raw);
    let (path, after_path) = rest.split_once(':')?;
    let (line_str, text) = after_path.split_once(':')?;
    let lineno = line_str.parse::<usize>().ok()?;
    if path.is_empty() || lineno == 0 {
        return None;
    }
    Some((path, lineno, text))
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')
}

fn is_unit_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'@' | b'.')
}

fn contains_any_word_ci(line: &str, words: &[&str]) -> bool {
    let lower = line.to_ascii_lowercase();
    words.iter().any(|w| contains_word_lower(&lower, w))
}

fn contains_word_ci(line: &str, word_lower: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    contains_word_lower(&lower, word_lower)
}

fn contains_word_lower(haystack_lower: &str, needle_lower: &str) -> bool {
    contains_word_with(haystack_lower, needle_lower, is_word_byte)
}

fn contains_word_with(haystack_lower: &str, needle_lower: &str, is_inner: fn(u8) -> bool) -> bool {
    if needle_lower.is_empty() {
        return false;
    }
    let bytes = haystack_lower.as_bytes();
    let nlen = needle_lower.len();
    let mut start = 0;
    while let Some(rel) = haystack_lower[start..].find(needle_lower) {
        let pos = start + rel;
        let end = pos + nlen;
        let left_ok = pos == 0 || !is_inner(bytes[pos - 1]);
        let right_ok = end == bytes.len() || !is_inner(bytes[end]);
        if left_ok && right_ok {
            return true;
        }
        start = pos
            + haystack_lower[pos..]
                .chars()
                .next()
                .map_or(1, char::len_utf8);
    }
    false
}

fn contains_phrase_ci(line: &str, phrase_lower: &str) -> bool {
    contains_phrase_lower(&line.to_ascii_lowercase(), phrase_lower)
}

fn contains_phrase_lower(lower: &str, phrase_lower: &str) -> bool {
    if phrase_lower.is_empty() {
        return false;
    }
    let bytes = lower.as_bytes();
    let pbytes = phrase_lower.as_bytes();
    let plen = pbytes.len();
    let left_need = pbytes.first().is_some_and(|b| is_word_byte(*b));
    let right_need = pbytes.last().is_some_and(|b| is_word_byte(*b));
    let mut start = 0;
    while let Some(rel) = lower[start..].find(phrase_lower) {
        let pos = start + rel;
        let end = pos + plen;
        let left_ok = !left_need || pos == 0 || !is_word_byte(bytes[pos - 1]);
        let right_ok = !right_need || end == bytes.len() || !is_word_byte(bytes[end]);
        if left_ok && right_ok {
            return true;
        }
        start = pos + lower[pos..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
#[path = "claims_test.rs"]
mod tests;
