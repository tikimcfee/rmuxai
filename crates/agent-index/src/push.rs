//! Edge regex crawl, mandatory pre-wire hygiene, checkpointed resume, and
//! `index.sync/v1` push client (`PLAN.md §4.4C`, Phase 2b-3).
//!
//! Fleet-wide trust (`PLAN.md §7.1` #5): NO bespoke `index-export.toml`
//! ceremony and NO visibility ACL tiers. Reuses existing `agent-index` project
//! discovery (`roots::list_projects` / `crawl::crawl`), `.gitignore`, and
//! `skip-dirs.txt`, with optional per-repo opt-out (`[sync].skip_projects` or
//! a `.rmuxai-no-index` marker file in a project root).
//!
//! Mandatory pre-wire hygiene enforced BEFORE serialization:
//! - Hard-skip secrets (`files::is_secret`: `.env*`, SSH keys, `*.pem`, `*.key`,
//!   `*.p12`, `*.pfx`, `*.keystore`, `*.jks`)
//! - Respect `.gitignore` and `skip-dirs.txt` (`files::skipped`)
//! - Strict symlink escape guard (`crawl::read_inside`)
//! - `MAX_CONTENT = 1 MiB` + `files::is_binary` skip (no blob, no chunks)
//! - Session & memory `agent_dream::scrub::redact` + `label_blocks`
//! - Hard drop of `#pasted` / `corpus == "pasted"` and `<pasted_content>` blocks

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use agent_dream::scrub;
use agent_source::GitSource;
use anyhow::{Context, Result, bail};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::crawl::{self, CrawlOptions};
use crate::db::Index;
use crate::files;
use crate::ingest::compute_project_tree_digest;
use crate::model::{ENTITY_COLS, Entity};
use crate::pg::sessions::{self, SessionRef};
use crate::pg::side;
use crate::pg::sync::{CHUNK_META_VERSION, SideNote, chunk_text, corpus_of};
use crate::remote::is_pasted_id;
use crate::roots::{self, Project};
use crate::sync_wire::{
    BandwidthPacer, BatchItem, BlobBatch, Codec, DEFAULT_BANDWIDTH_CAP_BPS, Hello,
    MAX_INFLIGHT_BATCHES, MAX_SINGLE_BATCH_UNCOMPRESSED, MAX_WIRE_FRAME, Manifest, ManifestFile,
    ProjectCommit, SCRUB_VERSION, SyncMsg, TARGET_BATCH_BYTES, WireAlias, WireChunk,
    WireChunkEntry, WireDangling, WireEdge, WireEntity, WireLabel, WireProjectSummary, WireRoot,
    encode_batch_items, new_sync_id, read_msg, sha256_hex, write_msg,
};

/// Optional per-repo opt-out marker file placed in a project's root directory.
pub const NO_INDEX_MARKER: &str = ".rmuxai-no-index";

/// Options for an edge push (`agent index push`).
#[derive(Debug, Clone)]
pub struct PushOptions {
    /// Target hub host name (key for checkpoint storage and logging).
    pub hub_host: String,
    /// Optional single project to push (None = all discovered projects).
    pub project: Option<String>,
    /// Max bytes/sec for wire writes (`0` = uncapped; default `4 MiB/s`).
    pub bandwidth_cap_bps: u64,
    /// Preferred compression codec for `BLOB_BATCH` payloads.
    pub codec: Codec,
    /// Run `crawl::crawl` before scanning ledger state.
    pub run_crawl: bool,
    /// Preview projects, blobs/chunks needed, memories/sessions, and remote
    /// prunes via read-only `HELLO` + `MANIFEST`/`WANT` without sending blobs,
    /// committing on the hub, or writing local checkpoint/session cache.
    pub dry_run: bool,
    /// Optional checkpoint file path for `resume_sync_id` persistence.
    pub checkpoint_path: Option<PathBuf>,
    /// Optional local memory directories to scrub and push.
    pub memory_dirs: Vec<PathBuf>,
    /// Local data dir (for `note_project` naming of machine memory).
    pub data_dir: PathBuf,
    /// Optional local sessions to scrub (with `#pasted` hard-dropped) and push.
    pub sessions: Vec<SessionRef>,
}

impl Default for PushOptions {
    fn default() -> Self {
        Self {
            hub_host: String::new(),
            project: None,
            bandwidth_cap_bps: DEFAULT_BANDWIDTH_CAP_BPS,
            codec: Codec::Lz4,
            run_crawl: true,
            dry_run: false,
            checkpoint_path: None,
            memory_dirs: Vec::new(),
            data_dir: PathBuf::new(),
            sessions: Vec::new(),
        }
    }
}

/// Persistent checkpoint saved on the edge to enable exact `resume_sync_id`
/// recovery across disconnects or dropped `COMMIT_ACK`s.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PushCheckpoint {
    pub hub_host: String,
    pub sync_id: String,
    #[serde(default)]
    pub completed_projects: Vec<String>,
}

impl PushCheckpoint {
    pub fn load(path: &Path, hub_host: &str) -> Option<Self> {
        let bytes = std::fs::read(path).ok()?;
        let cp: Self = serde_json::from_slice(&bytes).ok()?;
        (cp.hub_host == hub_host && !cp.sync_id.is_empty()).then_some(cp)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn clear(path: &Path) {
        let _ = std::fs::remove_file(path);
    }
}

/// Cached metadata for one unchanged local session so `agent index push` passes
/// known session keys into `sessions::session_notes` and avoids re-parsing
/// unchanged JSONL transcripts on every push (`I11`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CachedSession {
    /// Raw `sessions::key_of(s, cfg)` (path + size + mtime + reader config).
    pub raw_key: String,
    /// `SCRUB_VERSION` under which `entity` was computed.
    pub scrub_version: String,
    /// Pre-scrubbed `WireEntity` metadata (no chunks / transcript body stored).
    pub entity: WireEntity,
}

/// Per-hub local cache of unchanged session keys & wire metadata (`I11`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SessionCache {
    pub hub_host: String,
    #[serde(default)]
    pub entries: HashMap<String, CachedSession>,
}

impl SessionCache {
    pub fn path_for_checkpoint(cp_path: &Path) -> PathBuf {
        PathBuf::from(format!("{}.sessions.json", cp_path.display()))
    }

    pub fn load(path: &Path, hub_host: &str) -> Self {
        let Ok(bytes) = std::fs::read(path) else {
            return Self {
                hub_host: hub_host.to_string(),
                entries: HashMap::new(),
            };
        };
        match serde_json::from_slice::<Self>(&bytes) {
            Ok(c) if c.hub_host == hub_host => c,
            _ => Self {
                hub_host: hub_host.to_string(),
                entries: HashMap::new(),
            },
        }
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = PathBuf::from(format!("{}.tmp", path.display()));
        std::fs::write(&tmp, serde_json::to_vec(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Per-project preview populated when [`PushOptions::dry_run`] is set.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DryRunProjectPreview {
    pub name: String,
    pub tree_digest: String,
    pub entities: usize,
    pub blobs_wanted: usize,
    pub chunks_wanted: usize,
    pub donor_hits: usize,
}

/// Report returned by [`push_over_stream`].
#[derive(Debug, Clone, Default, Serialize)]
pub struct PushReport {
    pub hub_host: String,
    pub sync_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    pub already_committed: bool,
    pub resume_accepted: bool,
    pub projects_total: usize,
    pub projects_unchanged: usize,
    pub projects_pushed: usize,
    pub entities_written: usize,
    pub entities_deleted: usize,
    pub blobs_sent: usize,
    pub chunks_sent: usize,
    pub donor_hits: usize,
    pub batches_sent: usize,
    pub wire_bytes_sent: usize,
    pub secret_files_blocked: usize,
    pub pasted_blocks_dropped: usize,
    /// Number of project files whose bytes were lazily read for `WANT`.
    pub files_loaded: usize,
    /// Number of project files lazily chunked for `WANT`.
    pub files_chunked: usize,
    /// Number of local session transcripts actually parsed from disk.
    pub sessions_parsed: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dry_run_projects_to_push: Vec<DryRunProjectPreview>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dry_run_projects_unchanged: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dry_run_projects_to_prune: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dry_run_memory_entities: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run_memory_changed: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dry_run_session_entities: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run_sessions_changed: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dry_run_side_chunks_wanted: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dry_run_blobs_wanted: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dry_run_chunks_wanted: usize,
}

/// Lightweight ledger-only snapshot of one project computed BEFORE `HELLO`
/// (`I11`): holds NO file bytes and NO chunks in RAM.
#[derive(Debug, Clone)]
pub struct PreparedProjectMeta {
    pub project: Project,
    pub summary: WireProjectSummary,
    pub manifest: Manifest,
    pub secret_files_blocked: usize,
}

/// Snapshot of one project ready to stream over `index.sync/v1`, with
/// pre-wire hygiene already enforced.
#[derive(Debug, Clone)]
pub struct PreparedProject {
    pub summary: WireProjectSummary,
    pub manifest: Manifest,
    /// Hygiene-checked file bytes by `content_key` (never contains secrets,
    /// ignored files, symlink escapes, binaries, or > 1 MiB files).
    pub blobs: HashMap<String, Vec<u8>>,
    /// Hygiene-checked pre-cut chunks by raw `entity_id`.
    pub chunks: HashMap<String, WireChunkEntry>,
    pub secret_files_blocked: usize,
}

/// Snapshot of edge side notes (scrubbed memory + sessions with `#pasted` hard-dropped).
#[derive(Debug, Clone, Default)]
pub struct PreparedSide {
    pub memory_digest: String,
    pub session_digest: String,
    pub manifest: Manifest,
    pub chunks: HashMap<String, WireChunkEntry>,
    pub pasted_blocks_dropped: usize,
}

/// Checks whether a relative path violates edge hygiene (secret filename or
/// skipped directory component).
pub fn path_is_hygiene_blocked(rel: &str) -> bool {
    let base = rel.rsplit('/').next().unwrap_or(rel);
    if files::is_secret(base) {
        return true;
    }
    let parts: Vec<&str> = rel.split('/').collect();
    // Check directory components against `skip-dirs.txt` / default skip list.
    for dir in &parts[..parts.len().saturating_sub(1)] {
        if *dir == ".git" || files::skipped(dir) {
            return true;
        }
    }
    false
}

/// Scrubs `<pasted_content ...>...</pasted_content>` blocks and inline
/// `⟦pasted content ...⟧` markers completely, then applies
/// `agent_dream::scrub::label_blocks` + `agent_dream::scrub::redact` before
/// wire serialization.
pub fn scrub_text_drop_pasted(text: &str) -> (String, usize) {
    const OPEN: &str = "<pasted_content";
    const CLOSE: &str = "</pasted_content>";
    const MARKER_OPEN: &str = "⟦pasted content ";
    const MARKER_CLOSE: &str = "⟧";
    let mut cleaned = String::with_capacity(text.len());
    let mut dropped = 0usize;
    let mut rest = text;
    while let Some(i) = rest.find(OPEN) {
        let after = &rest[i + OPEN.len()..];
        if !after.starts_with(|c: char| c == '>' || c.is_whitespace()) {
            cleaned.push_str(&rest[..i + OPEN.len()]);
            rest = after;
            continue;
        }
        cleaned.push_str(&rest[..i]);
        dropped += 1;
        rest = match after.find(CLOSE) {
            Some(j) => &after[j + CLOSE.len()..],
            None => "",
        };
    }
    cleaned.push_str(rest);
    // Strip any `⟦pasted content N: kept apart, in ...#pasted⟧` marker emitted by `sessions::read_one`.
    let mut no_markers = String::with_capacity(cleaned.len());
    let mut mrest = cleaned.as_str();
    while let Some(i) = mrest.find(MARKER_OPEN) {
        no_markers.push_str(&mrest[..i]);
        let after = &mrest[i + MARKER_OPEN.len()..];
        mrest = match after.find(MARKER_CLOSE) {
            Some(j) => &after[j + MARKER_CLOSE.len()..],
            None => "",
        };
    }
    no_markers.push_str(mrest);
    let labelled = scrub::label_blocks(&no_markers);
    (scrub::redact(&labelled), dropped)
}

/// Whether `project` is opted out via `[sync].skip_projects` or `.rmuxai-no-index`.
pub fn is_project_opted_out(p: &Project, cfg: &Config) -> bool {
    if cfg.sync.skip_projects.iter().any(|s| s == &p.name) {
        return true;
    }
    Path::new(&p.path).join(NO_INDEX_MARKER).exists()
}

/// Builds a lightweight ledger-only snapshot of one project BEFORE `HELLO` (`I11`):
/// reads SQLite metadata and git ignore/HEAD state (fail-closed on git errors, `M8`),
/// and NEVER reads project file bytes from disk or chunks any file.
pub fn prepare_project_summary(
    sq: &Connection,
    p: &Project,
    cfg: &Config,
    sync_id: &str,
) -> Result<PreparedProjectMeta> {
    let dir = Path::new(&p.path);
    let git_src =
        if p.is_git {
            Some(GitSource::open(dir).with_context(|| {
                format!("opening git repo for project {} (fail-closed)", p.name)
            })?)
        } else {
            None
        };
    let (branch, head_commit) = match &git_src {
        Some(src) => {
            let head = src.head().ok().flatten().unwrap_or_default();
            let branch = src.current_line().ok().flatten().unwrap_or_else(|| {
                if head.is_empty() {
                    String::new()
                } else {
                    "HEAD".to_string()
                }
            });
            (branch, head)
        }
        None => (String::new(), p.last_commit.clone()),
    };

    // Read all entities for this project from the SQLite crawl ledger.
    let ents: Vec<Entity> = {
        let mut st = sq.prepare(&format!(
            "SELECT {ENTITY_COLS} FROM entities WHERE project = ?1 ORDER BY id"
        ))?;
        st.query_map([&p.name], Entity::from_row)?
            .collect::<rusqlite::Result<_>>()?
    };

    // Read file mtimes, seeds, and labels for this project.
    let mut mtimes: HashMap<String, i64> = HashMap::new();
    {
        let mut st =
            sq.prepare("SELECT id, mtime FROM entities WHERE project = ?1 AND kind = 'file'")?;
        let mut rows = st.query([&p.name])?;
        while let Some(r) = rows.next()? {
            mtimes.insert(r.get(0)?, r.get(1)?);
        }
    }
    let mut seeds: HashMap<String, String> = HashMap::new();
    {
        let mut st = sq.prepare(
            "SELECT s.entity, s.text FROM summaries s
             JOIN entities e ON e.id = s.entity
             WHERE e.project = ?1 AND s.status = 'live' AND s.text != ''
             ORDER BY s.entity, (s.writer = 'seed'), s.seq DESC",
        )?;
        let mut rows = st.query([&p.name])?;
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            seeds.entry(id).or_insert(r.get(1)?);
        }
    }
    let mut labels_by_ent: HashMap<String, Vec<WireLabel>> = HashMap::new();
    {
        let mut st = sq.prepare(
            "SELECT l.entity, l.label, l.norm, l.compact, l.kind, l.origin, l.weight, l.evidence
             FROM labels l JOIN entities e ON e.id = l.entity
             WHERE e.project = ?1 ORDER BY l.entity, l.label, l.kind",
        )?;
        let mut rows = st.query([&p.name])?;
        while let Some(r) = rows.next()? {
            labels_by_ent.entry(r.get(0)?).or_default().push(WireLabel {
                label: r.get(1)?,
                norm: r.get(2)?,
                compact: r.get(3)?,
                kind: r.get(4)?,
                origin: r.get(5)?,
                weight: r.get(6)?,
                evidence: r.get(7)?,
            });
        }
    }

    // Batch-check `.gitignore` for git repos (fail-closed per `M8`: never silently
    // treat files as non-ignored if `git check-ignore` fails).
    let ignored_rels: HashSet<String> = if let Some(src) = &git_src {
        let abs_paths: Vec<PathBuf> = ents
            .iter()
            .filter(|e| e.kind == "file" && !e.rel.is_empty())
            .map(|e| dir.join(&e.rel))
            .collect();
        if abs_paths.is_empty() {
            HashSet::new()
        } else {
            src.check_ignored_batch(&abs_paths)
                .with_context(|| {
                    format!("checking .gitignore for project {} (fail-closed)", p.name)
                })?
                .into_iter()
                .filter_map(|p| {
                    p.strip_prefix(dir)
                        .ok()
                        .map(|r| r.to_string_lossy().into_owned())
                })
                .collect()
        }
    } else {
        HashSet::new()
    };

    let full_project = p.crawled_depth == "full";

    let mut blocked_files: HashSet<String> = HashSet::new();
    let mut secret_files_blocked = 0usize;
    let mut manifest_files = Vec::new();
    let mut chunk_eligible_ids: HashSet<String> = HashSet::new();

    // First pass: check every file entity against mandatory pre-wire hygiene
    // using ledger metadata ONLY (zero file byte reads before HELLO!).
    for e in ents.iter().filter(|e| e.kind == "file") {
        if path_is_hygiene_blocked(&e.rel) || ignored_rels.contains(&e.rel) {
            blocked_files.insert(e.id.clone());
            secret_files_blocked += 1;
            continue;
        }
        let has_blob = e.no_content.is_empty()
            && !e.content_key.is_empty()
            && (e.size as u64) <= files::MAX_CONTENT;
        let wants_chunks = has_blob
            && e.size > 0
            && full_project
            && cfg.chunks.file_kinds.iter().any(|k| k == &e.file_kind);
        if wants_chunks {
            chunk_eligible_ids.insert(e.id.clone());
        }
        manifest_files.push(ManifestFile {
            rel: e.rel.clone(),
            entity_id: e.id.clone(),
            content_key: e.content_key.clone(),
            size: e.size,
            mtime: mtimes.get(&e.id).copied().unwrap_or(0),
            lang: e.lang.clone(),
            file_kind: e.file_kind.clone(),
            untracked: e.untracked,
            no_content: e.no_content.clone(),
            has_blob,
            wants_chunks,
            sha256: String::new(),
        });
    }

    // Second pass: emit all non-blocked entities (files, dirs, project, symbols, sections).
    let mut wire_entities = Vec::with_capacity(ents.len());
    let mut kept_ids: HashSet<String> = HashSet::with_capacity(ents.len());
    for e in &ents {
        let file_id = crate::model::file_of(&e.id);
        if blocked_files.contains(file_id) || (!e.rel.is_empty() && path_is_hygiene_blocked(&e.rel))
        {
            continue;
        }
        kept_ids.insert(e.id.clone());
        wire_entities.push(WireEntity {
            id: e.id.clone(),
            corpus: corpus_of(&e.kind, &e.file_kind).to_string(),
            kind: e.kind.clone(),
            project: e.project.clone(),
            parent: e.parent.clone(),
            rel: e.rel.clone(),
            name: e.name.clone(),
            path: e.path.clone(),
            file_kind: e.file_kind.clone(),
            lang: e.lang.clone(),
            size: e.size,
            lines: e.lines,
            line: e.line,
            content_key: e.content_key.clone(),
            mtime: mtimes.get(&e.id).copied().unwrap_or(0),
            title: e.title.clone(),
            signature: e.signature.clone(),
            untracked: e.untracked,
            no_content: e.no_content.clone(),
            importance: e.importance,
            seed: seeds.remove(&e.id).unwrap_or_default(),
            labels: labels_by_ent.remove(&e.id).unwrap_or_default(),
            wants_chunks: chunk_eligible_ids.contains(&e.id),
        });
    }

    // Edges originating in this project (excluding blocked files).
    let proj_prefix = format!("{}:", p.name);
    let mut wire_edges = Vec::new();
    {
        let mut st = sq.prepare(
            "SELECT source, target, kind, weight, origin, evidence, source_key, target_key
             FROM edges WHERE source = ?1 OR substr(source, 1, length(?2)) = ?2
             ORDER BY source, target, kind",
        )?;
        let mut rows = st.query([&p.name, &proj_prefix])?;
        while let Some(r) = rows.next()? {
            let src: String = r.get(0)?;
            let dst: String = r.get(1)?;
            if blocked_files.contains(crate::model::file_of(&src))
                || blocked_files.contains(crate::model::file_of(&dst))
            {
                continue;
            }
            wire_edges.push(WireEdge {
                src,
                dst,
                kind: r.get(2)?,
                weight: r.get(3)?,
                origin: r.get(4)?,
                evidence: r.get(5)?,
                src_key: r.get(6)?,
                dst_key: r.get(7)?,
            });
        }
    }

    let mut wire_aliases = Vec::new();
    {
        let mut st = sq.prepare(
            "SELECT old_id, new_id FROM aliases
             WHERE new_id = ?1 OR substr(new_id, 1, length(?2)) = ?2 ORDER BY old_id",
        )?;
        let mut rows = st.query([&p.name, &proj_prefix])?;
        while let Some(r) = rows.next()? {
            let old_id: String = r.get(0)?;
            let new_id: String = r.get(1)?;
            if kept_ids.contains(&new_id) {
                wire_aliases.push(WireAlias { old_id, new_id });
            }
        }
    }

    let mut wire_dangling = Vec::new();
    {
        let mut st = sq.prepare(
            "SELECT doc, ref, line FROM dangling
             WHERE doc = ?1 OR substr(doc, 1, length(?2)) = ?2 ORDER BY doc, ref",
        )?;
        let mut rows = st.query([&p.name, &proj_prefix])?;
        while let Some(r) = rows.next()? {
            let doc: String = r.get(0)?;
            if kept_ids.contains(&doc) {
                wire_dangling.push(WireDangling {
                    doc,
                    reference: r.get(1)?,
                    line: r.get(2)?,
                });
            }
        }
    }

    let mut summary = WireProjectSummary {
        name: p.name.clone(),
        path: p.path.clone(),
        root: p.root.clone(),
        explicit: p.explicit,
        depth: p.depth.clone(),
        is_git: p.is_git,
        identity: p.root_commit.clone(),
        remote: p.remote.clone(),
        branch,
        head_commit,
        crawled_commit: p.last_commit.clone(),
        crawled_at: p.last_crawled_at.clone(),
        crawled_depth: p.crawled_depth.clone(),
        tree_digest: String::new(),
    };
    let mut manifest = Manifest {
        sync_id: sync_id.to_string(),
        project: p.name.clone(),
        tree_digest: String::new(),
        part: 0,
        final_part: true,
        files: manifest_files,
        entities: wire_entities,
        edges: wire_edges,
        aliases: wire_aliases,
        dangling: wire_dangling,
    };
    let digest = compute_project_tree_digest(&summary, &manifest, SCRUB_VERSION);
    summary.tree_digest = digest.clone();
    manifest.tree_digest = digest;

    Ok(PreparedProjectMeta {
        project: p.clone(),
        summary,
        manifest,
        secret_files_blocked,
    })
}

/// Streams each eligible file of a CHANGED project in 8 KiB slices to populate
/// `ManifestFile.sha256` (for `I10` verified cross-host donor dedup) and verify
/// symlink/size/binary hygiene WITHOUT retaining any file bytes or chunks in RAM.
pub fn hydrate_manifest_hashes(meta: &mut PreparedProjectMeta) {
    let dir = Path::new(&meta.project.path);
    let mut dropped_chunk_ids: HashSet<String> = HashSet::new();
    for f in &mut meta.manifest.files {
        if !f.has_blob {
            continue;
        }
        match crawl::hash_inside(dir, &f.rel) {
            Some(sha) => {
                f.sha256 = sha;
            }
            None => {
                f.has_blob = false;
                if f.wants_chunks {
                    f.wants_chunks = false;
                    dropped_chunk_ids.insert(f.entity_id.clone());
                }
            }
        }
    }
    if !dropped_chunk_ids.is_empty() {
        for e in &mut meta.manifest.entities {
            if dropped_chunk_ids.contains(&e.id) {
                e.wants_chunks = false;
            }
        }
    }
}

/// Lazily loads file bytes and cuts chunks ONLY for files explicitly requested
/// in `want` (`I11`), returning `(blobs, chunks, files_loaded, files_chunked)`.
pub fn load_wanted_project_items(
    meta: &PreparedProjectMeta,
    want: &crate::sync_wire::Want,
    cfg: &Config,
) -> (
    HashMap<String, Vec<u8>>,
    HashMap<String, WireChunkEntry>,
    usize,
    usize,
) {
    let dir = Path::new(&meta.project.path);
    let want_blobs: HashSet<&str> = want.want_blobs.iter().map(String::as_str).collect();
    let want_chunks: HashSet<&str> = want.want_chunks.iter().map(String::as_str).collect();
    let cut = if cfg.default_chunking() {
        String::new()
    } else {
        format!("@{}x{}", cfg.chunks.max_lines, cfg.chunks.max_bytes)
    };
    let full_project = meta.project.crawled_depth == "full";

    let mut blobs: HashMap<String, Vec<u8>> = HashMap::new();
    let mut chunks: HashMap<String, WireChunkEntry> = HashMap::new();
    let mut files_loaded = 0usize;
    let mut files_chunked = 0usize;

    for f in &meta.manifest.files {
        if !f.has_blob || f.content_key.is_empty() {
            continue;
        }
        let need_blob =
            want_blobs.contains(f.content_key.as_str()) && !blobs.contains_key(&f.content_key);
        let need_chunks = full_project
            && f.wants_chunks
            && want_chunks.contains(f.entity_id.as_str())
            && cfg.chunks.file_kinds.iter().any(|k| k == &f.file_kind);
        if !need_blob && !need_chunks {
            continue;
        }
        let Some(bytes) = crawl::read_inside(dir, &f.rel) else {
            continue;
        };
        if (bytes.len() as u64) > files::MAX_CONTENT || files::is_binary(&bytes) {
            continue;
        }
        files_loaded += 1;
        if need_chunks {
            let text = String::from_utf8_lossy(&bytes);
            let markdown = f.lang == "markdown";
            let corpus = corpus_of("file", &f.file_kind).to_string();
            let wire_chunks: Vec<WireChunk> = chunk_text(&text, markdown, &cfg.chunks)
                .into_iter()
                .enumerate()
                .map(|(i, ch)| WireChunk {
                    ord: i as i32,
                    line_start: ch.line_start as i32,
                    line_end: ch.line_end as i32,
                    heading: ch.heading,
                    text: ch.text,
                    meta: serde_json::json!({"corpus": corpus, "headings": ch.path}),
                })
                .collect();
            if !wire_chunks.is_empty() {
                files_chunked += 1;
                chunks.insert(
                    f.entity_id.clone(),
                    WireChunkEntry {
                        entity_id: f.entity_id.clone(),
                        content_key: f.content_key.clone(),
                        chunk_key: format!("{}{cut}|{CHUNK_META_VERSION}", f.content_key),
                        corpus,
                        chunks: wire_chunks,
                        part: 0,
                        total_parts: 1,
                    },
                );
            }
        }
        if need_blob {
            blobs.insert(f.content_key.clone(), bytes);
        }
    }

    (blobs, chunks, files_loaded, files_chunked)
}

/// Builds a full hygiene-checked snapshot of one project (including all blobs
/// and chunks) from the edge's SQLite crawl ledger and working tree.
pub fn prepare_project(
    sq: &Connection,
    p: &Project,
    cfg: &Config,
    sync_id: &str,
) -> Result<PreparedProject> {
    let mut meta = prepare_project_summary(sq, p, cfg, sync_id)?;
    hydrate_manifest_hashes(&mut meta);
    let all_want = crate::sync_wire::Want {
        project: p.name.clone(),
        want_blobs: meta
            .manifest
            .files
            .iter()
            .filter(|f| f.has_blob && !f.content_key.is_empty())
            .map(|f| f.content_key.clone())
            .collect(),
        want_chunks: meta
            .manifest
            .files
            .iter()
            .filter(|f| f.wants_chunks)
            .map(|f| f.entity_id.clone())
            .collect(),
        donor_hits: 0,
    };
    let (blobs, chunks, _, _) = load_wanted_project_items(&meta, &all_want, cfg);
    for f in &mut meta.manifest.files {
        if f.wants_chunks && !chunks.contains_key(&f.entity_id) {
            f.wants_chunks = false;
        }
    }
    for e in &mut meta.manifest.entities {
        if e.wants_chunks && !chunks.contains_key(&e.id) {
            e.wants_chunks = false;
        }
    }
    Ok(PreparedProject {
        summary: meta.summary,
        manifest: meta.manifest,
        blobs,
        chunks,
        secret_files_blocked: meta.secret_files_blocked,
    })
}

/// Prepares edge memory notes and sessions with mandatory pre-wire redaction
/// (`agent_dream::scrub::redact`) and hard drop of `#pasted` blocks/entities.
pub fn prepare_side(
    cfg: &Config,
    projects: &[(String, String)],
    memory_dirs: &[PathBuf],
    data_dir: &Path,
    session_refs: &[SessionRef],
    sync_id: &str,
) -> PreparedSide {
    prepare_side_with_cache(
        cfg,
        projects,
        memory_dirs,
        data_dir,
        session_refs,
        sync_id,
        "",
        None,
    )
    .0
}

/// Same as [`prepare_side`], passing cached known session keys from `cache` into
/// `sessions::session_notes` so unchanged session transcripts are never re-parsed (`I11`).
#[allow(clippy::too_many_arguments)]
pub fn prepare_side_with_cache(
    cfg: &Config,
    projects: &[(String, String)],
    memory_dirs: &[PathBuf],
    data_dir: &Path,
    session_refs: &[SessionRef],
    sync_id: &str,
    hub_host: &str,
    cache: Option<&SessionCache>,
) -> (PreparedSide, SessionCache, usize) {
    let mut out = PreparedSide {
        manifest: Manifest {
            sync_id: sync_id.to_string(),
            project: String::new(),
            tree_digest: String::new(),
            part: 0,
            final_part: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut next_cache = SessionCache {
        hub_host: hub_host.to_string(),
        entries: HashMap::new(),
    };
    let mut sessions_parsed = 0usize;

    let mut raw_notes: Vec<(SideNote, Option<String>)> = Vec::new();
    let mut mem_digests: Vec<String> = Vec::new();
    let mut sess_digests: Vec<String> = Vec::new();

    if cfg.sync.include_memory && !memory_dirs.is_empty() {
        for mut note in side::memory_notes(memory_dirs, data_dir, projects) {
            let (title, d1) = scrub_text_drop_pasted(&note.title);
            let (seed, d2) = scrub_text_drop_pasted(&note.seed);
            let (body, d3) = scrub_text_drop_pasted(&note.body);
            out.pasted_blocks_dropped += d1 + d2 + d3;
            note.title = title;
            note.seed = seed;
            note.body = body;
            for ch in &mut note.chunks {
                let (clean_heading, dh) = scrub_text_drop_pasted(&ch.heading);
                let (clean_text, dt) = scrub_text_drop_pasted(&ch.text);
                out.pasted_blocks_dropped += dh + dt;
                ch.heading = clean_heading;
                ch.text = clean_text;
            }
            note.key = sha256_hex(
                format!(
                    "{}\0{}\0{}\0{}\0{}",
                    note.id, note.title, note.seed, note.body, SCRUB_VERSION
                )
                .as_bytes(),
            )[..20]
                .to_string();
            mem_digests.push(format!("{}:{}", note.id, note.key));
            raw_notes.push((note, None));
        }
    }

    if cfg.sync.include_sessions && !session_refs.is_empty() {
        let mut known: HashMap<String, String> = HashMap::new();
        if let Some(c) = cache {
            for (id, entry) in &c.entries {
                if entry.scrub_version == SCRUB_VERSION && !entry.raw_key.is_empty() {
                    known.insert(id.clone(), entry.raw_key.clone());
                }
            }
        }
        let (notes, srep) = sessions::session_notes(session_refs, &known, projects, &cfg.sessions);
        sessions_parsed = srep.read;
        out.pasted_blocks_dropped += srep.pasted_blocks;
        for mut note in notes {
            // Hard drop `#pasted` entities — NEVER enter wire bytes!
            if note.corpus == "pasted" || is_pasted_id(&note.id) {
                continue;
            }
            if note.keep {
                if let Some(cached) = cache.and_then(|c| c.entries.get(&note.id)) {
                    sess_digests.push(format!(
                        "{}:{}",
                        cached.entity.id, cached.entity.content_key
                    ));
                    out.manifest.entities.push(cached.entity.clone());
                    next_cache.entries.insert(note.id.clone(), cached.clone());
                }
                continue;
            }
            let raw_key = note.key.clone();
            let (title, d1) = scrub_text_drop_pasted(&note.title);
            let (seed, d2) = scrub_text_drop_pasted(&note.seed);
            let (body, d3) = scrub_text_drop_pasted(&note.body);
            out.pasted_blocks_dropped += d1 + d2 + d3;
            note.title = title;
            note.seed = seed;
            note.body = body;
            // Scrub every chunk's heading and text and strip any `#pasted` markers.
            for ch in &mut note.chunks {
                let (clean_heading, dh) = scrub_text_drop_pasted(&ch.heading);
                let (clean_text, dt) = scrub_text_drop_pasted(&ch.text);
                out.pasted_blocks_dropped += dh + dt;
                ch.heading = clean_heading;
                ch.text = clean_text;
            }
            note.key = sha256_hex(
                format!(
                    "{}\0{}\0{}\0{}",
                    note.id,
                    raw_key,
                    note.chunks.len(),
                    SCRUB_VERSION
                )
                .as_bytes(),
            )[..20]
                .to_string();
            sess_digests.push(format!("{}:{}", note.id, note.key));
            raw_notes.push((note, Some(raw_key)));
        }
    }

    mem_digests.sort();
    sess_digests.sort();
    if !mem_digests.is_empty() {
        out.memory_digest = sha256_hex(mem_digests.join("\n").as_bytes());
    }
    if !sess_digests.is_empty() {
        out.session_digest = sha256_hex(sess_digests.join("\n").as_bytes());
    }

    for (note, raw_session_key) in raw_notes {
        if note.corpus == "pasted" || is_pasted_id(&note.id) {
            continue;
        }
        let wire_chunks: Vec<WireChunk> = if !note.chunks.is_empty() {
            note.chunks
                .iter()
                .enumerate()
                .map(|(i, ch)| {
                    let mut meta = ch.meta.clone();
                    if let Some(obj) = meta.as_object_mut() {
                        obj.insert("corpus".into(), serde_json::json!(note.corpus));
                    } else {
                        meta = serde_json::json!({"corpus": note.corpus});
                    }
                    let (heading, _) = scrub_text_drop_pasted(&ch.heading);
                    let (text, _) = scrub_text_drop_pasted(&ch.text);
                    WireChunk {
                        ord: i as i32,
                        line_start: ch.line_start as i32,
                        line_end: ch.line_end as i32,
                        heading,
                        text,
                        meta,
                    }
                })
                .collect()
        } else if !note.body.trim().is_empty() {
            let (clean_body, _) = scrub_text_drop_pasted(&note.body);
            chunk_text(&clean_body, true, &cfg.chunks)
                .into_iter()
                .enumerate()
                .map(|(i, ch)| {
                    let (heading, _) = scrub_text_drop_pasted(&ch.heading);
                    WireChunk {
                        ord: i as i32,
                        line_start: ch.line_start as i32,
                        line_end: ch.line_end as i32,
                        heading,
                        text: ch.text,
                        meta: serde_json::json!({"corpus": note.corpus, "headings": ch.path}),
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let has_chunks = !wire_chunks.is_empty();
        if has_chunks {
            out.chunks.insert(
                note.id.clone(),
                WireChunkEntry {
                    entity_id: note.id.clone(),
                    content_key: note.key.clone(),
                    chunk_key: format!("{}|{CHUNK_META_VERSION}", note.key),
                    corpus: note.corpus.clone(),
                    chunks: wire_chunks,
                    part: 0,
                    total_parts: 1,
                },
            );
        }
        let wire_entity = WireEntity {
            id: note.id.clone(),
            corpus: note.corpus.clone(),
            kind: note.kind,
            project: note.project,
            parent: String::new(),
            rel: note.name.clone(),
            name: note.name,
            path: note.path,
            file_kind: note.corpus.clone(),
            lang: String::new(),
            size: note.body.len() as i64,
            lines: note.body.lines().count() as i64,
            line: 0,
            content_key: note.key,
            mtime: 0,
            title: note.title,
            signature: note.status,
            untracked: false,
            no_content: String::new(),
            importance: 0.0,
            seed: note.seed,
            labels: Vec::new(),
            wants_chunks: has_chunks,
        };
        if let Some(raw_key) = raw_session_key {
            next_cache.entries.insert(
                note.id,
                CachedSession {
                    raw_key,
                    scrub_version: SCRUB_VERSION.to_string(),
                    entity: wire_entity.clone(),
                },
            );
        }
        out.manifest.entities.push(wire_entity);
    }

    out.manifest.entities.sort_by(|a, b| a.id.cmp(&b.id));
    out.manifest.tree_digest =
        sha256_hex(format!("mem:{}\nsess:{}", out.memory_digest, out.session_digest).as_bytes());
    (out, next_cache, sessions_parsed)
}

/// Splits a [`Manifest`] into `<= max_part_bytes` JSON parts (`part = 0, 1, ...`,
/// `final_part = true` on the last part) per `PLAN.md §4.4C` so large repositories
/// never exceed `MAX_WIRE_FRAME` (`4 MiB`).
pub fn split_manifest_parts(manifest: &Manifest, max_part_bytes: usize) -> Result<Vec<Manifest>> {
    let limit = if max_part_bytes == 0 {
        TARGET_BATCH_BYTES
    } else {
        max_part_bytes.min(MAX_WIRE_FRAME.saturating_sub(64))
    };

    let full_len = serde_json::to_vec(manifest)?.len();
    if full_len <= limit {
        let mut single = manifest.clone();
        single.part = 0;
        single.final_part = true;
        return Ok(vec![single]);
    }

    let make_empty = |part: u32| Manifest {
        sync_id: manifest.sync_id.clone(),
        project: manifest.project.clone(),
        tree_digest: manifest.tree_digest.clone(),
        part,
        final_part: false,
        files: Vec::new(),
        entities: Vec::new(),
        edges: Vec::new(),
        aliases: Vec::new(),
        dangling: Vec::new(),
    };
    let base_overhead = serde_json::to_vec(&make_empty(999_999))?.len() + 16;

    let mut parts: Vec<Manifest> = Vec::new();
    let mut cur = make_empty(0);
    let mut cur_bytes = base_overhead;
    let mut cur_items = 0usize;

    let flush_cur = |parts: &mut Vec<Manifest>,
                     cur: &mut Manifest,
                     cur_bytes: &mut usize,
                     cur_items: &mut usize| {
        let next_part = (parts.len() + 1) as u32;
        let done = std::mem::replace(cur, make_empty(next_part));
        parts.push(done);
        *cur_bytes = base_overhead;
        *cur_items = 0;
    };

    macro_rules! push_items {
        ($src:expr, $field:ident) => {
            for item in $src {
                let item_bytes = serde_json::to_vec(item)?.len() + 1;
                if cur_items > 0 && cur_bytes + item_bytes > limit {
                    flush_cur(&mut parts, &mut cur, &mut cur_bytes, &mut cur_items);
                }
                cur.$field.push(item.clone());
                cur_bytes += item_bytes;
                cur_items += 1;
            }
        };
    }

    push_items!(&manifest.files, files);
    push_items!(&manifest.entities, entities);
    push_items!(&manifest.edges, edges);
    push_items!(&manifest.aliases, aliases);
    push_items!(&manifest.dangling, dangling);

    if cur_items > 0 || parts.is_empty() {
        parts.push(cur);
    }
    if let Some(last) = parts.last_mut() {
        last.final_part = true;
    }
    Ok(parts)
}

/// Splits any oversized `WireChunkEntry` (e.g. a large session transcript whose
/// chunks exceed `TARGET_BATCH_BYTES` or `MAX_SINGLE_BATCH_UNCOMPRESSED`) across
/// multiple numbered parts (`part = 0..total_parts`) so `BlobBatch::pack` never
/// exceeds `MAX_SINGLE_BATCH_UNCOMPRESSED`.
fn split_chunk_entry(entry: &WireChunkEntry, max_item_bytes: usize) -> Result<Vec<WireChunkEntry>> {
    let target = max_item_bytes.min(MAX_SINGLE_BATCH_UNCOMPRESSED.saturating_sub(64));
    let single_max_text = (target / 2).clamp(32 * 1024, MAX_SINGLE_BATCH_UNCOMPRESSED / 4);

    // Ensure no single chunk's text by itself can blow `MAX_SINGLE_BATCH_UNCOMPRESSED`.
    let mut normalized_chunks: Vec<WireChunk> = Vec::with_capacity(entry.chunks.len());
    let mut split_any_chunk = false;
    for ch in &entry.chunks {
        if serde_json::to_vec(ch)?.len() <= single_max_text {
            normalized_chunks.push(ch.clone());
            continue;
        }
        split_any_chunk = true;
        let mut rest = ch.text.as_str();
        while !rest.is_empty() {
            let cut = if rest.len() <= single_max_text / 2 {
                rest.len()
            } else {
                let mut idx = single_max_text / 2;
                while idx > 0 && !rest.is_char_boundary(idx) {
                    idx -= 1;
                }
                if idx == 0 {
                    rest.chars().next().map_or(rest.len(), char::len_utf8)
                } else {
                    idx
                }
            };
            let (head, tail) = rest.split_at(cut);
            normalized_chunks.push(WireChunk {
                ord: normalized_chunks.len() as i32,
                line_start: ch.line_start,
                line_end: ch.line_end,
                heading: ch.heading.clone(),
                text: head.to_string(),
                meta: ch.meta.clone(),
            });
            rest = tail;
        }
    }
    if split_any_chunk {
        for (i, ch) in normalized_chunks.iter_mut().enumerate() {
            ch.ord = i as i32;
        }
    }

    let mut whole = entry.clone();
    whole.chunks = normalized_chunks;
    whole.part = 0;
    whole.total_parts = 1;
    let whole_encoded = encode_batch_items(&[BatchItem::Chunks(whole.clone())])?.len();
    if whole_encoded <= target {
        return Ok(vec![whole]);
    }

    let make_shell = |part: u32, total_parts: u32| WireChunkEntry {
        entity_id: whole.entity_id.clone(),
        content_key: whole.content_key.clone(),
        chunk_key: whole.chunk_key.clone(),
        corpus: whole.corpus.clone(),
        chunks: Vec::new(),
        part,
        total_parts,
    };
    let shell_overhead =
        encode_batch_items(&[BatchItem::Chunks(make_shell(999_999, 999_999))])?.len() + 16;

    let mut parts: Vec<WireChunkEntry> = Vec::new();
    let mut cur_chunks: Vec<WireChunk> = Vec::new();
    let mut cur_bytes = shell_overhead;

    for ch in whole.chunks {
        let ch_bytes = serde_json::to_vec(&ch)?.len() + 1;
        if !cur_chunks.is_empty() && cur_bytes + ch_bytes > target {
            let mut part_entry = make_shell(parts.len() as u32, 0);
            part_entry.chunks = std::mem::take(&mut cur_chunks);
            parts.push(part_entry);
            cur_bytes = shell_overhead;
        }
        cur_chunks.push(ch);
        cur_bytes += ch_bytes;
    }
    if !cur_chunks.is_empty() || parts.is_empty() {
        let mut part_entry = make_shell(parts.len() as u32, 0);
        part_entry.chunks = cur_chunks;
        parts.push(part_entry);
    }
    let total = parts.len() as u32;
    for (i, p) in parts.iter_mut().enumerate() {
        p.part = i as u32;
        p.total_parts = total;
    }
    Ok(parts)
}

fn exact_batch_item_bytes(item: &BatchItem) -> Result<usize> {
    match item {
        BatchItem::Blob {
            content_key,
            sha256,
            bytes,
        } => Ok(1 + 2 + content_key.len() + 2 + sha256.len() + 4 + bytes.len()),
        BatchItem::Chunks(entry) => Ok(1 + 4 + serde_json::to_vec(entry)?.len()),
    }
}

/// Packs wanted blobs and chunks for a project into `<= 256 KiB` uncompressed
/// `BlobBatch`es with deterministic `batch_seq` ordering, splitting any oversized
/// `WireChunkEntry` safely across batches so `MAX_SINGLE_BATCH_UNCOMPRESSED` (`2 MiB`)
/// is never exceeded.
pub fn pack_wanted_batches(
    sync_id: &str,
    project: &str,
    want: &crate::sync_wire::Want,
    blobs: &HashMap<String, Vec<u8>>,
    chunks: &HashMap<String, WireChunkEntry>,
    codec: Codec,
    start_seq: u32,
) -> Result<(Vec<BlobBatch>, usize, usize)> {
    let mut items: Vec<(BatchItem, usize)> = Vec::new();
    let mut blobs_count = 0usize;
    let mut chunks_count = 0usize;

    let mut want_blobs = want.want_blobs.clone();
    want_blobs.sort();
    want_blobs.dedup();
    for ck in want_blobs {
        if let Some(bytes) = blobs.get(&ck) {
            blobs_count += 1;
            let item = BatchItem::Blob {
                content_key: ck,
                sha256: sha256_hex(bytes),
                bytes: bytes.clone(),
            };
            let sz = exact_batch_item_bytes(&item)?;
            items.push((item, sz));
        }
    }

    let mut want_chunks = want.want_chunks.clone();
    want_chunks.sort();
    want_chunks.dedup();
    for eid in want_chunks {
        if let Some(entry) = chunks.get(&eid) {
            let parts = split_chunk_entry(entry, TARGET_BATCH_BYTES)?;
            for part_entry in parts {
                chunks_count += part_entry.chunks.len();
                let item = BatchItem::Chunks(part_entry);
                let sz = exact_batch_item_bytes(&item)?;
                items.push((item, sz));
            }
        }
    }

    let mut batches = Vec::new();
    let mut cur: Vec<BatchItem> = Vec::new();
    let mut cur_bytes = 4usize; // 4-byte item count header in `encode_batch_items`.
    let mut seq = start_seq;

    for (item, item_bytes) in items {
        if !cur.is_empty()
            && (cur_bytes + item_bytes > TARGET_BATCH_BYTES
                || cur_bytes + item_bytes > MAX_SINGLE_BATCH_UNCOMPRESSED)
        {
            batches.push(BlobBatch::pack(sync_id, project, seq, &cur, codec)?);
            seq += 1;
            cur.clear();
            cur_bytes = 4;
        }
        cur_bytes += item_bytes;
        cur.push(item);
    }
    if !cur.is_empty() {
        batches.push(BlobBatch::pack(sync_id, project, seq, &cur, codec)?);
    }

    Ok((batches, blobs_count, chunks_count))
}

/// Runs a complete `index.sync/v1` push over `stream` (e.g., an upgraded
/// `<bus_dir>/data.sock` `UnixStream`, or an in-memory/loopback stream in tests).
pub fn push_over_stream<S: Read + Write>(
    ix: &mut Index,
    cfg: &Config,
    opts: &PushOptions,
    stream: &mut S,
) -> Result<PushReport> {
    if opts.run_crawl {
        crawl::crawl(
            ix,
            &CrawlOptions {
                project: opts.project.clone(),
                ..Default::default()
            },
        )?;
    }

    let all_roots = roots::list_roots(&ix.conn)?;
    let all_projects = roots::list_projects(&ix.conn)?;
    let selected: Vec<Project> = all_projects
        .into_iter()
        .filter(|p| {
            if let Some(ref only) = opts.project {
                &p.name == only
            } else {
                !is_project_opted_out(p, cfg)
            }
        })
        .collect();
    if let Some(ref only) = opts.project
        && selected.is_empty()
    {
        bail!("no project {only:?} found in local index");
    }

    let prev_cp = opts
        .checkpoint_path
        .as_deref()
        .and_then(|p| PushCheckpoint::load(p, &opts.hub_host));
    let sync_id = prev_cp
        .as_ref()
        .map(|c| c.sync_id.clone())
        .unwrap_or_else(new_sync_id);
    let resume_sync_id = prev_cp.as_ref().map(|c| c.sync_id.clone());

    // I11: Compute lightweight ledger-only summaries & `tree_digest` BEFORE `HELLO`
    // (ZERO project file bytes loaded or chunked before hub confirms what changed!).
    let mut project_metas = Vec::with_capacity(selected.len());
    let mut secret_files_blocked = 0usize;
    for p in &selected {
        let meta = prepare_project_summary(&ix.conn, p, cfg, &sync_id)?;
        secret_files_blocked += meta.secret_files_blocked;
        project_metas.push(meta);
    }

    let proj_pairs: Vec<(String, String)> = selected
        .iter()
        .map(|p| (p.name.clone(), p.path.clone()))
        .collect();
    let sess_cache_path = opts
        .checkpoint_path
        .as_deref()
        .map(SessionCache::path_for_checkpoint);
    let prev_sess_cache = sess_cache_path
        .as_deref()
        .map(|p| SessionCache::load(p, &opts.hub_host));

    let (mut prepared_side, next_sess_cache, mut sessions_parsed) = if opts.project.is_none() {
        prepare_side_with_cache(
            cfg,
            &proj_pairs,
            &opts.memory_dirs,
            &opts.data_dir,
            &opts.sessions,
            &sync_id,
            &opts.hub_host,
            prev_sess_cache.as_ref(),
        )
    } else {
        (PreparedSide::default(), SessionCache::default(), 0)
    };

    let wire_roots: Vec<WireRoot> = all_roots
        .into_iter()
        .map(|r| WireRoot {
            id: r.id,
            path: r.path,
            depth: r.depth,
            added_at: r.added_at,
        })
        .collect();

    let mut report = PushReport {
        hub_host: opts.hub_host.clone(),
        sync_id: sync_id.clone(),
        dry_run: opts.dry_run,
        projects_total: project_metas.len(),
        secret_files_blocked,
        pasted_blocks_dropped: prepared_side.pasted_blocks_dropped,
        sessions_parsed,
        ..Default::default()
    };

    let mut pacer = BandwidthPacer::new(opts.bandwidth_cap_bps);

    // 1. Send 0x01 HELLO.
    let hello = Hello {
        sync_id: sync_id.clone(),
        resume_sync_id,
        scrub_version: SCRUB_VERSION.to_string(),
        roots: wire_roots,
        projects: project_metas.iter().map(|p| p.summary.clone()).collect(),
        memory_digest: prepared_side.memory_digest.clone(),
        session_digest: prepared_side.session_digest.clone(),
        dry_run: opts.dry_run,
    };
    report.wire_bytes_sent += write_msg(stream, &SyncMsg::Hello(hello))?;

    // 2. Read 0x02 HELLO_ACK.
    let hello_ack = match read_msg(stream)? {
        Some(SyncMsg::HelloAck(a)) => a,
        Some(SyncMsg::Error(e)) => bail!("hub rejected HELLO ({}): {}", e.code, e.message),
        other => bail!("expected HELLO_ACK from hub, got {other:?}"),
    };
    if !hello_ack.accepted {
        bail!("hub refused sync: {}", hello_ack.message);
    }
    report.already_committed = hello_ack.already_committed;
    report.resume_accepted = hello_ack.resume_accepted;
    report.projects_unchanged = hello_ack.unchanged_projects.len();

    let save_sess_cache = |cache: &SessionCache| {
        if opts.project.is_none()
            && let Some(p) = sess_cache_path.as_deref()
        {
            let _ = cache.save(p);
        }
    };

    if hello_ack.already_committed {
        if opts.dry_run {
            let mut unchanged = hello_ack.unchanged_projects;
            unchanged.sort();
            report.dry_run_projects_unchanged = unchanged;
            if opts.project.is_none() {
                report.dry_run_memory_entities = prepared_side
                    .manifest
                    .entities
                    .iter()
                    .filter(|e| e.corpus == "memory")
                    .count();
                report.dry_run_session_entities = prepared_side
                    .manifest
                    .entities
                    .iter()
                    .filter(|e| e.corpus == "session")
                    .count();
            }
            return Ok(report);
        }
        save_sess_cache(&next_sess_cache);
        if let Some(cp_path) = opts.checkpoint_path.as_deref() {
            PushCheckpoint::clear(cp_path);
        }
        return Ok(report);
    }

    let unchanged_set: HashSet<&str> = hello_ack
        .unchanged_projects
        .iter()
        .map(String::as_str)
        .collect();

    // Reconcile `prev_cp.completed_projects` with hub's `unchanged_projects` (`I11`, `M8`):
    // keep only deduplicated projects still confirmed unchanged by the hub, and
    // prioritize not-yet-completed projects first on resume.
    let prev_completed: HashSet<String> = prev_cp
        .as_ref()
        .map(|c| c.completed_projects.iter().cloned().collect())
        .unwrap_or_default();
    let mut reconciled_completed: Vec<String> = prev_completed
        .iter()
        .filter(|name| unchanged_set.contains(name.as_str()))
        .cloned()
        .collect();
    reconciled_completed.sort();

    let mut changed_projects: Vec<PreparedProjectMeta> = project_metas
        .into_iter()
        .filter(|p| !unchanged_set.contains(p.summary.name.as_str()))
        .collect();
    changed_projects.sort_by_key(|p| prev_completed.contains(&p.summary.name));

    // M8: on full-host syncs, send side commit whenever memory or sessions changed
    // OR were disabled (so hub prunes stale remote memory/session rows cleanly).
    let push_side =
        opts.project.is_none() && (!hello_ack.unchanged_memory || !hello_ack.unchanged_sessions);
    let need_prune_commit = opts.project.is_none()
        && !hello_ack.removed_projects.is_empty()
        && changed_projects.is_empty()
        && !push_side;

    if opts.dry_run {
        let mut unchanged = hello_ack.unchanged_projects;
        unchanged.sort();
        report.dry_run_projects_unchanged = unchanged;
        if opts.project.is_none() {
            let mut to_prune = hello_ack.removed_projects;
            to_prune.sort();
            report.dry_run_projects_to_prune = to_prune;
            report.dry_run_memory_entities = prepared_side
                .manifest
                .entities
                .iter()
                .filter(|e| e.corpus == "memory")
                .count();
            report.dry_run_session_entities = prepared_side
                .manifest
                .entities
                .iter()
                .filter(|e| e.corpus == "session")
                .count();
            report.dry_run_memory_changed = !hello_ack.unchanged_memory;
            report.dry_run_sessions_changed = !hello_ack.unchanged_sessions;
        }
        changed_projects.sort_by(|a, b| a.summary.name.cmp(&b.summary.name));
        for mut meta in changed_projects {
            hydrate_manifest_hashes(&mut meta);
            let want = send_manifest_and_want(stream, &meta.manifest, &mut report)?;
            let blobs_wanted = want.want_blobs.len();
            let chunks_wanted = want.want_chunks.len();
            report.dry_run_blobs_wanted += blobs_wanted;
            report.dry_run_chunks_wanted += chunks_wanted;
            report.dry_run_projects_to_push.push(DryRunProjectPreview {
                name: meta.summary.name,
                tree_digest: meta.summary.tree_digest,
                entities: meta.manifest.entities.len(),
                blobs_wanted,
                chunks_wanted,
                donor_hits: want.donor_hits,
            });
        }
        if push_side {
            let want = send_manifest_and_want(stream, &prepared_side.manifest, &mut report)?;
            report.dry_run_side_chunks_wanted = want.want_chunks.len();
            report.dry_run_chunks_wanted += want.want_chunks.len();
        }
        return Ok(report);
    }

    // 1-RTT merkle short-circuit: nothing changed and nothing to prune -> done!
    if changed_projects.is_empty() && !push_side && !need_prune_commit {
        save_sess_cache(&next_sess_cache);
        if let Some(cp_path) = opts.checkpoint_path.as_deref() {
            PushCheckpoint::clear(cp_path);
        }
        return Ok(report);
    }

    // Save checkpoint before streaming batches so interrupted mid-sync resumes cleanly.
    let mut cp = PushCheckpoint {
        hub_host: opts.hub_host.clone(),
        sync_id: sync_id.clone(),
        completed_projects: reconciled_completed,
    };
    if let Some(cp_path) = opts.checkpoint_path.as_deref() {
        cp.save(cp_path)?;
    }

    // Start new batch sequence numbers past any already-staged batches on resume
    // (hub's WANT already excluded every key present in `ingest_stage`).
    let mut next_seq: u32 = if hello_ack.resume_accepted {
        hello_ack
            .acked_batches
            .iter()
            .copied()
            .max()
            .map_or(0, |m| m.saturating_add(1))
    } else {
        0
    };
    let total_commits =
        changed_projects.len() + usize::from(push_side) + usize::from(need_prune_commit);
    let mut commit_idx = 0usize;

    for mut meta in changed_projects {
        commit_idx += 1;
        let is_final = commit_idx == total_commits;
        let prune_missing = opts.project.is_none() && is_final;
        // Stream SHA-256 hashes for this changed project ONLY (zero bytes held in RAM).
        hydrate_manifest_hashes(&mut meta);
        let want = send_manifest_and_want(stream, &meta.manifest, &mut report)?;
        // Load & chunk ONLY the files requested in `WANT`, then drop after commit!
        let (blobs, chunks, loaded, chunked) = load_wanted_project_items(&meta, &want, cfg);
        report.files_loaded += loaded;
        report.files_chunked += chunked;
        stream_batches_and_commit(
            stream,
            &sync_id,
            &meta.manifest,
            &want,
            &blobs,
            &chunks,
            opts,
            &mut pacer,
            &mut next_seq,
            &mut cp,
            &mut report,
            is_final,
            prune_missing,
        )?;
    }

    if push_side {
        commit_idx += 1;
        let is_final = commit_idx == total_commits;
        let prune_missing = opts.project.is_none() && is_final;
        let want = send_manifest_and_want(stream, &prepared_side.manifest, &mut report)?;
        // If hub requested chunks for any cached session whose chunks were not parsed
        // upfront (e.g. after a hub `--rebuild --all-hosts`), parse ONLY those on demand.
        let missing_sessions: Vec<SessionRef> = want
            .want_chunks
            .iter()
            .filter(|id| id.starts_with("session:") && !prepared_side.chunks.contains_key(*id))
            .filter_map(|id| {
                opts.sessions
                    .iter()
                    .find(|s| sessions::session_id(s) == *id)
                    .cloned()
            })
            .collect();
        if !missing_sessions.is_empty() {
            let (hydrated, _, extra_parsed) = prepare_side_with_cache(
                cfg,
                &proj_pairs,
                &[],
                &opts.data_dir,
                &missing_sessions,
                &sync_id,
                &opts.hub_host,
                None,
            );
            sessions_parsed += extra_parsed;
            report.sessions_parsed = sessions_parsed;
            prepared_side.chunks.extend(hydrated.chunks);
        }
        let empty_blobs = HashMap::new();
        stream_batches_and_commit(
            stream,
            &sync_id,
            &prepared_side.manifest,
            &want,
            &empty_blobs,
            &prepared_side.chunks,
            opts,
            &mut pacer,
            &mut next_seq,
            &mut cp,
            &mut report,
            is_final,
            prune_missing,
        )?;
    }

    if need_prune_commit {
        let commit = ProjectCommit {
            sync_id: sync_id.clone(),
            project: String::new(),
            tree_digest: String::new(),
            is_final: true,
            prune_missing: true,
        };
        report.wire_bytes_sent += write_msg(stream, &SyncMsg::ProjectCommit(commit))?;
        match read_msg(stream)? {
            Some(SyncMsg::CommitAck(cack)) => {
                report.entities_deleted += cack.entities_deleted;
            }
            Some(SyncMsg::Error(e)) => {
                bail!(
                    "hub error on prune PROJECT_COMMIT ({}): {}",
                    e.code,
                    e.message
                )
            }
            other => bail!("expected COMMIT_ACK from hub, got {other:?}"),
        }
    }

    save_sess_cache(&next_sess_cache);
    if let Some(cp_path) = opts.checkpoint_path.as_deref() {
        PushCheckpoint::clear(cp_path);
    }

    Ok(report)
}

fn send_manifest_and_want<S: Read + Write>(
    stream: &mut S,
    manifest: &Manifest,
    report: &mut PushReport,
) -> Result<crate::sync_wire::Want> {
    for part in split_manifest_parts(manifest, TARGET_BATCH_BYTES)? {
        report.wire_bytes_sent += write_msg(stream, &SyncMsg::Manifest(part))?;
    }
    let want = match read_msg(stream)? {
        Some(SyncMsg::Want(w)) => w,
        Some(SyncMsg::Error(e)) => bail!("hub error on MANIFEST ({}): {}", e.code, e.message),
        other => bail!("expected WANT from hub, got {other:?}"),
    };
    report.donor_hits += want.donor_hits;
    Ok(want)
}

#[allow(clippy::too_many_arguments)]
fn stream_batches_and_commit<S: Read + Write>(
    stream: &mut S,
    sync_id: &str,
    manifest: &Manifest,
    want: &crate::sync_wire::Want,
    blobs: &HashMap<String, Vec<u8>>,
    chunks: &HashMap<String, WireChunkEntry>,
    opts: &PushOptions,
    pacer: &mut BandwidthPacer,
    next_seq: &mut u32,
    cp: &mut PushCheckpoint,
    report: &mut PushReport,
    is_final: bool,
    prune_missing: bool,
) -> Result<()> {
    let (batches, n_blobs, n_chunks) = pack_wanted_batches(
        sync_id,
        &manifest.project,
        want,
        blobs,
        chunks,
        opts.codec,
        *next_seq,
    )?;
    *next_seq = next_seq.saturating_add(batches.len() as u32);
    report.blobs_sent += n_blobs;
    report.chunks_sent += n_chunks;

    // Pipelined BLOB_BATCH <-> BATCH_ACK (up to MAX_INFLIGHT_BATCHES in flight).
    let mut inflight = 0usize;
    for batch in batches {
        let sent = write_msg(stream, &SyncMsg::BlobBatch(batch))?;
        report.wire_bytes_sent += sent;
        report.batches_sent += 1;
        pacer.pace(sent);
        inflight += 1;
        if inflight >= MAX_INFLIGHT_BATCHES {
            read_batch_ack(stream)?;
            inflight -= 1;
        }
    }
    while inflight > 0 {
        read_batch_ack(stream)?;
        inflight -= 1;
    }

    // Send 0x07 PROJECT_COMMIT -> await 0x08 COMMIT_ACK.
    let commit = ProjectCommit {
        sync_id: sync_id.to_string(),
        project: manifest.project.clone(),
        tree_digest: manifest.tree_digest.clone(),
        is_final,
        prune_missing,
    };
    report.wire_bytes_sent += write_msg(stream, &SyncMsg::ProjectCommit(commit))?;
    let cack = match read_msg(stream)? {
        Some(SyncMsg::CommitAck(a)) => a,
        Some(SyncMsg::Error(e)) => {
            bail!("hub error on PROJECT_COMMIT ({}): {}", e.code, e.message)
        }
        other => bail!("expected COMMIT_ACK from hub, got {other:?}"),
    };
    if !manifest.project.is_empty() {
        report.projects_pushed += 1;
        if !cp.completed_projects.contains(&manifest.project) {
            cp.completed_projects.push(manifest.project.clone());
        }
        if let Some(cp_path) = opts.checkpoint_path.as_deref() {
            let _ = cp.save(cp_path);
        }
    }
    report.entities_written += cack.entities_written;
    report.entities_deleted += cack.entities_deleted;
    Ok(())
}

fn read_batch_ack<R: Read>(stream: &mut R) -> Result<()> {
    match read_msg(stream)? {
        Some(SyncMsg::BatchAck(_)) => Ok(()),
        Some(SyncMsg::Error(e)) => bail!("hub error on BLOB_BATCH ({}): {}", e.code, e.message),
        other => bail!("expected BATCH_ACK from hub, got {other:?}"),
    }
}
