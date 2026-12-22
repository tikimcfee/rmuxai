//! Watcher-owned per-project Postgres ingest for `index.sync/v1`
//! (`PLAN.md §4.4C`, `OPUS-REVIEW.md J7`, Phase 2b-2).
//!
//! Runs inside `agent index watch` (single Postgres schema writer) over
//! `<bus_dir>/data.sock` (`capability: "index.sync/v1"`, `reliable_stream`,
//! `len_u32`). Each remote peer's `origin_host` comes strictly from mTLS SPKI
//! verification (`ListenerAcceptNotice.caller`) — never from any self-claimed
//! wire field.
//!
//! Key guarantees:
//! - 1-RTT merkle short-circuit on `HELLO` -> `HELLO_ACK` (`projects.tree_digest`)
//! - 1-RTT recovery on dropped `COMMIT_ACK` (`sync_state.last_committed_sync_id`)
//! - Clean fallback when `UNLOGGED ingest_stage` was cleared (`resume_accepted: false`)
//! - Fleet-wide cross-host donor dedup (`blobs` + `idx_entities_content_key`)
//! - Idempotent staging (`ON CONFLICT (origin_host, sync_id, batch_seq, key) DO NOTHING`)
//!   with hard `512 MiB`/host cap
//! - Per-project atomic commit under the exact same Postgres advisory lock as
//!   `pg/sync.rs` (`hashtext('agent-index sync ' || $1)`), touching ONLY rows of
//!   `origin_host = $verified_caller`
//! - Hard server-side refusal of `#pasted` / `corpus == "pasted"` as defense-in-depth

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};

use anyhow::{Context, Result, bail};

use crate::crawl::hash;
use crate::model::{self, Entity};
use crate::names;
use crate::pg::sync::{
    CHUNK_COLS, CHUNK_META_VERSION, EDGE_COLS, camel_terms, card, chunk_text, copy_in,
    delete_entities, gc_orphan_blobs, name_terms_of, path_terms, pg_array, read_overlay,
};
use crate::pg::{Pg, copy_row};
use crate::remote::is_pasted_id;
use crate::sync_wire::{
    BatchAck, BatchItem, BlobBatch, CommitAck, Hello, HelloAck, MAX_MANIFEST_BYTES,
    MAX_MANIFEST_PARTS, MAX_STAGE_BYTES_PER_HOST, Manifest, ProjectCommit, SCRUB_VERSION,
    SyncError, SyncMsg, TARGET_BATCH_BYTES, Want, WireChunkEntry, WireEntity, WireProjectSummary,
    read_msg_with_len, sha256_hex, write_msg,
};

/// Server-side bounds enforced during `MANIFEST` reassembly (`I9`).
#[derive(Debug, Clone, Copy)]
pub struct IngestLimits {
    pub max_manifest_parts: usize,
    pub max_manifest_bytes: usize,
}

impl Default for IngestLimits {
    fn default() -> Self {
        Self {
            max_manifest_parts: MAX_MANIFEST_PARTS,
            max_manifest_bytes: MAX_MANIFEST_BYTES,
        }
    }
}

struct PendingManifest {
    manifest: Manifest,
    seen_parts: HashSet<u32>,
    final_part_idx: Option<u32>,
    total_bytes: usize,
    complete: bool,
}

/// Summary of one completed `index.sync/v1` session on the hub watcher.
#[derive(Debug, Clone, Default)]
pub struct IngestSummary {
    pub origin_host: String,
    pub sync_id: String,
    pub already_committed: bool,
    pub resume_accepted: bool,
    pub unchanged_projects: usize,
    pub projects_committed: usize,
    pub entities_written: usize,
    pub entities_deleted: usize,
    pub chunks_written: usize,
    pub blobs_written: usize,
    pub donor_reused: usize,
    pub queued_for_embed: usize,
    pub batches_staged: usize,
}

/// Serves one `index.sync/v1` channel stream for `verified_caller` (mTLS SPKI
/// host from `agent-busd`), refusing self-ingest (`verified_caller == hub_host`),
/// committing each project atomically into Postgres, and invoking
/// `on_project_commit` after each commit (to poke `watch::Request { embed_catchup: true }`).
pub fn serve_sync_stream<S: Read + Write>(
    pg: &Pg,
    verified_caller: &str,
    hub_host: &str,
    stream: &mut S,
    on_project_commit: impl FnMut(&str),
) -> Result<IngestSummary> {
    serve_sync_stream_with_limits(
        pg,
        verified_caller,
        hub_host,
        IngestLimits::default(),
        stream,
        on_project_commit,
    )
}

/// Same as [`serve_sync_stream`], with explicit [`IngestLimits`] (used in tests
/// to exercise manifest part/byte caps without multi-megabyte fixtures).
pub fn serve_sync_stream_with_limits<S: Read + Write>(
    pg: &Pg,
    verified_caller: &str,
    hub_host: &str,
    limits: IngestLimits,
    stream: &mut S,
    mut on_project_commit: impl FnMut(&str),
) -> Result<IngestSummary> {
    let origin_host = verified_caller.trim();
    if origin_host.is_empty() {
        let _ = send_err(stream, "refused", "missing verified caller host");
        bail!("index.sync/v1 ingest requires non-empty verified_caller");
    }
    let hub_host = hub_host.trim();
    if !hub_host.is_empty() && origin_host.eq_ignore_ascii_case(hub_host) {
        let _ = send_err(
            stream,
            "refused",
            &format!(
                "caller host {origin_host:?} matches hub host {hub_host:?}; hub indexes locally"
            ),
        );
        bail!("index.sync/v1 refused self-ingest from hub host {origin_host:?}");
    }

    // 1. Read 0x01 HELLO.
    let Some((first, _)) = read_msg_with_len(stream)? else {
        bail!("index.sync/v1 peer {origin_host} closed before HELLO");
    };
    let SyncMsg::Hello(hello) = first else {
        let _ = send_err(stream, "bad_request", "expected HELLO as first message");
        bail!("expected HELLO from {origin_host}");
    };
    if hello.sync_id.trim().is_empty() {
        let _ = send_err(stream, "bad_request", "HELLO missing sync_id");
        bail!("HELLO from {origin_host} missing sync_id");
    }
    if hello.scrub_version != SCRUB_VERSION {
        let msg = format!(
            "unsupported scrub_version {:?} (hub requires {:?}); upgrade edge agent",
            hello.scrub_version, SCRUB_VERSION
        );
        let _ = send_err(stream, "refused", &msg);
        bail!("{msg}");
    }
    for r in &hello.roots {
        if r.id.contains('/') {
            let msg = format!("invalid wire root id {:?}: must not contain '/'", r.id);
            let _ = send_err(stream, "bad_request", &msg);
            bail!("{msg}");
        }
    }
    for p in &hello.projects {
        if let Err(e) = crate::roots::check_project_name(&p.name) {
            let msg = format!("invalid wire project name {:?}: {e}", p.name);
            let _ = send_err(stream, "bad_request", &msg);
            bail!("{msg}");
        }
    }

    let dry_run = hello.dry_run;
    // Opportunistically expire staged rows older than 24 h (skipped on dry-run
    // so previews remain strictly read-only on Postgres).
    if !dry_run {
        let _ = pg.execute(
            "DELETE FROM ingest_stage WHERE created_at < now() - interval '24 hours'",
            &[],
        );
    }

    let mut summary = IngestSummary {
        origin_host: origin_host.to_string(),
        sync_id: hello.sync_id.clone(),
        ..Default::default()
    };

    // 1-RTT merkle short-circuit: compare `tree_digest` per project and side digests
    // BEFORE checking `already_committed` so edits arriving after a dropped `COMMIT_ACK`
    // are never skipped!
    let stored_projects: HashMap<String, String> = pg
        .query(
            "SELECT name, tree_digest FROM projects WHERE origin_host = $1",
            &[&origin_host],
        )?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();

    let mut unchanged_projects = Vec::new();
    let mut hello_ns_projects: HashSet<String> = HashSet::new();
    let mut hello_projects_by_name: HashMap<String, WireProjectSummary> = HashMap::new();
    for p in &hello.projects {
        let ns = model::namespaced_project(origin_host, &p.name);
        hello_ns_projects.insert(ns.clone());
        hello_projects_by_name.insert(p.name.clone(), p.clone());
        if !p.tree_digest.is_empty()
            && stored_projects.get(&ns).map(String::as_str) == Some(p.tree_digest.as_str())
        {
            unchanged_projects.push(p.name.clone());
        }
    }
    summary.unchanged_projects = unchanged_projects.len();

    let mut removed_projects: Vec<String> = stored_projects
        .keys()
        .filter(|ns| !hello_ns_projects.contains(*ns))
        .map(|ns| model::display_project(ns, origin_host).to_string())
        .collect();
    removed_projects.sort();

    // Check side-corpus digests stored in `meta` AND whether any remote side rows
    // still exist (so disabling memory/sessions on an edge signals `unchanged_* = false`
    // and triggers a clean side prune).
    let mem_meta_key = format!("sync:{origin_host}:memory_digest");
    let sess_meta_key = format!("sync:{origin_host}:session_digest");
    let stored_mem_digest = meta_get_pg(pg, &mem_meta_key)?;
    let stored_sess_digest = meta_get_pg(pg, &sess_meta_key)?;
    let has_remote_memory = !pg
        .query(
            "SELECT 1 FROM entities WHERE origin_host = $1 AND corpus = 'memory' LIMIT 1",
            &[&origin_host],
        )?
        .is_empty();
    let has_remote_sessions = !pg
        .query(
            "SELECT 1 FROM entities WHERE origin_host = $1 AND corpus = 'session' LIMIT 1",
            &[&origin_host],
        )?
        .is_empty();
    let unchanged_memory = if hello.memory_digest.is_empty() {
        stored_mem_digest.is_empty() && !has_remote_memory
    } else {
        stored_mem_digest == hello.memory_digest
    };
    let unchanged_sessions = if hello.session_digest.is_empty() {
        stored_sess_digest.is_empty() && !has_remote_sessions
    } else {
        stored_sess_digest == hello.session_digest
    };

    // Check `sync_state` for 1-RTT recovery of dropped COMMIT_ACK, ONLY when every
    // project and side digest still matches what was committed!
    let last_committed: Option<String> = pg
        .query_opt(
            "SELECT last_committed_sync_id FROM sync_state WHERE origin_host = $1",
            &[&origin_host],
        )?
        .map(|r| r.get(0));

    let all_projects_match =
        unchanged_projects.len() == hello.projects.len() && removed_projects.is_empty();
    let side_matches = unchanged_memory && unchanged_sessions;

    let same_as_last_committed = hello
        .resume_sync_id
        .as_deref()
        .is_some_and(|rid| !rid.is_empty() && last_committed.as_deref() == Some(rid));

    if same_as_last_committed && all_projects_match && side_matches {
        let rid = hello.resume_sync_id.clone().unwrap_or_default();
        summary.sync_id = rid;
        summary.already_committed = true;
        let ack = HelloAck {
            accepted: true,
            already_committed: true,
            resume_accepted: false,
            acked_batches: Vec::new(),
            unchanged_projects: hello.projects.iter().map(|p| p.name.clone()).collect(),
            unchanged_memory: true,
            unchanged_sessions: true,
            removed_projects: Vec::new(),
            max_batch_bytes: TARGET_BATCH_BYTES,
            message: String::new(),
        };
        write_msg(stream, &SyncMsg::HelloAck(ack))?;
        return Ok(summary);
    }

    // Check `UNLOGGED ingest_stage` for resume of an interrupted sync (skipping
    // resume if `rid` was already committed previously and digests moved since).
    let mut active_sync_id = hello.sync_id.clone();
    let mut resume_accepted = false;
    let mut acked_batches: Vec<u32> = Vec::new();
    let mut staged_keys: HashSet<String> = HashSet::new();
    let mut staged_blob_shas: HashMap<String, String> = HashMap::new();
    if let Some(ref rid) = hello.resume_sync_id
        && !rid.is_empty()
        && !same_as_last_committed
    {
        let seqs: Vec<u32> = pg
            .query(
                "SELECT DISTINCT batch_seq FROM ingest_stage WHERE origin_host = $1 AND sync_id = $2 ORDER BY batch_seq",
                &[&origin_host, rid],
            )?
            .into_iter()
            .map(|r| r.get::<_, i32>(0) as u32)
            .collect();
        if !seqs.is_empty() {
            resume_accepted = true;
            acked_batches = seqs;
            active_sync_id = rid.clone();
            for r in pg.query(
                "SELECT key, CASE WHEN starts_with(key, 'blob:') AND octet_length(payload) >= 64
                                  THEN convert_from(substring(payload from 1 for 64), 'UTF8')
                                  ELSE '' END
                 FROM ingest_stage WHERE origin_host = $1 AND sync_id = $2
                 ORDER BY batch_seq ASC",
                &[&origin_host, rid],
            )? {
                let k: String = r.get(0);
                let sha: String = r.get(1);
                if let Some(ck) = k.strip_prefix("blob:")
                    && !sha.is_empty()
                {
                    staged_blob_shas.insert(ck.to_string(), sha);
                }
                staged_keys.insert(k);
            }
        }
    }
    summary.sync_id = active_sync_id.clone();
    summary.resume_accepted = resume_accepted;

    let ack = HelloAck {
        accepted: true,
        already_committed: false,
        resume_accepted,
        acked_batches,
        unchanged_projects,
        unchanged_memory,
        unchanged_sessions,
        removed_projects,
        max_batch_bytes: TARGET_BATCH_BYTES,
        message: String::new(),
    };
    write_msg(stream, &SyncMsg::HelloAck(ack))?;

    // 2. Session message loop: MANIFEST -> WANT -> BLOB_BATCH* -> PROJECT_COMMIT.
    let mut pending_manifests: HashMap<String, PendingManifest> = HashMap::new();
    let mut total_pending_bytes: usize = 0;
    let mut last_donor_hits: HashMap<String, usize> = HashMap::new();

    while let Some((msg, frame_bytes)) = read_msg_with_len(stream)? {
        match msg {
            SyncMsg::Manifest(part) => {
                if part.sync_id != active_sync_id {
                    let _ = send_err(
                        stream,
                        "bad_request",
                        &format!(
                            "manifest sync_id {:?} does not match active {:?}",
                            part.sync_id, active_sync_id
                        ),
                    );
                    bail!("manifest sync_id mismatch from {origin_host}");
                }
                if !part.project.is_empty()
                    && let Err(e) = crate::roots::check_project_name(&part.project)
                {
                    let msg = format!("invalid manifest project name {:?}: {e}", part.project);
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if let Err(e) = validate_manifest_part(&part) {
                    let msg = format!("{e:#}");
                    let _ = send_err(stream, "refused", &msg);
                    return Err(e);
                }
                if part.part as usize >= limits.max_manifest_parts {
                    let msg = format!(
                        "manifest part index {} out of range (max {})",
                        part.part, limits.max_manifest_parts
                    );
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if total_pending_bytes.saturating_add(frame_bytes) > limits.max_manifest_bytes {
                    let msg = format!(
                        "manifest cumulative size {} + {} exceeds limit {}",
                        total_pending_bytes, frame_bytes, limits.max_manifest_bytes
                    );
                    let _ = send_err(stream, "too_many", &msg);
                    bail!("{msg}");
                }

                let final_part = part.final_part;
                let part_idx = part.part;
                let proj_key = part.project.clone();
                let acc = pending_manifests
                    .entry(proj_key.clone())
                    .or_insert_with(|| PendingManifest {
                        manifest: Manifest {
                            sync_id: part.sync_id.clone(),
                            project: part.project.clone(),
                            tree_digest: part.tree_digest.clone(),
                            part: 0,
                            final_part: false,
                            ..Default::default()
                        },
                        seen_parts: HashSet::new(),
                        final_part_idx: None,
                        total_bytes: 0,
                        complete: false,
                    });

                if acc.complete {
                    let msg = format!("manifest for {:?} is already complete", proj_key);
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if acc.seen_parts.contains(&part_idx) {
                    let msg = format!(
                        "duplicate manifest part {} for project {:?}",
                        part_idx, proj_key
                    );
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if let Some(fin) = acc.final_part_idx
                    && (final_part || part_idx > fin)
                {
                    let msg = format!(
                        "invalid manifest part {} after final_part {}",
                        part_idx, fin
                    );
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if acc.seen_parts.len() + 1 > limits.max_manifest_parts {
                    let msg = format!(
                        "manifest for {:?} exceeds max part count {}",
                        proj_key, limits.max_manifest_parts
                    );
                    let _ = send_err(stream, "too_many", &msg);
                    bail!("{msg}");
                }
                if acc.total_bytes.saturating_add(frame_bytes) > limits.max_manifest_bytes {
                    let msg = format!(
                        "manifest for {:?} exceeds max byte limit {}",
                        proj_key, limits.max_manifest_bytes
                    );
                    let _ = send_err(stream, "too_many", &msg);
                    bail!("{msg}");
                }
                if !acc.seen_parts.is_empty() && acc.manifest.tree_digest != part.tree_digest {
                    let msg = format!(
                        "manifest tree_digest mismatch across parts for {:?}",
                        proj_key
                    );
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                if final_part && acc.seen_parts.iter().any(|&p| p > part_idx) {
                    let msg = format!(
                        "manifest final_part {} is smaller than previously seen part",
                        part_idx
                    );
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }

                acc.seen_parts.insert(part_idx);
                acc.total_bytes = acc.total_bytes.saturating_add(frame_bytes);
                total_pending_bytes = total_pending_bytes.saturating_add(frame_bytes);
                acc.manifest.tree_digest = part.tree_digest;
                acc.manifest.files.extend(part.files);
                acc.manifest.entities.extend(part.entities);
                acc.manifest.edges.extend(part.edges);
                acc.manifest.aliases.extend(part.aliases);
                acc.manifest.dangling.extend(part.dangling);
                if final_part {
                    acc.final_part_idx = Some(part_idx);
                    let expected_count = part_idx as usize + 1;
                    if acc.seen_parts.len() != expected_count
                        || !(0..=part_idx).all(|i| acc.seen_parts.contains(&i))
                    {
                        let msg = format!(
                            "incomplete manifest for {:?}: missing parts before final_part {}",
                            proj_key, part_idx
                        );
                        let _ = send_err(stream, "bad_request", &msg);
                        bail!("{msg}");
                    }
                    acc.manifest.final_part = true;
                    acc.complete = true;
                    let want = compute_want(
                        pg,
                        origin_host,
                        &staged_keys,
                        &staged_blob_shas,
                        &acc.manifest,
                    )?;
                    if dry_run {
                        // Release dry-run manifest immediately after WANT so large
                        // whole-host previews never hit the 64 MiB cumulative pending cap
                        // or retain manifests in hub RAM.
                        if let Some(p) = pending_manifests.remove(&proj_key) {
                            total_pending_bytes = total_pending_bytes.saturating_sub(p.total_bytes);
                        }
                    } else {
                        last_donor_hits.insert(proj_key, want.donor_hits);
                    }
                    write_msg(stream, &SyncMsg::Want(want))?;
                }
            }
            SyncMsg::BlobBatch(batch) => {
                if dry_run {
                    let _ = send_err(stream, "bad_request", "dry-run session is read-only");
                    bail!("unexpected BLOB_BATCH on dry-run session from {origin_host}");
                }
                if batch.header.sync_id != active_sync_id {
                    let _ = send_err(stream, "bad_request", "batch sync_id mismatch");
                    bail!("batch sync_id mismatch from {origin_host}");
                }
                match stage_batch_inner(
                    pg,
                    origin_host,
                    &batch,
                    &mut staged_keys,
                    Some(&mut staged_blob_shas),
                ) {
                    Ok(staged_bytes) => {
                        summary.batches_staged += 1;
                        write_msg(
                            stream,
                            &SyncMsg::BatchAck(BatchAck {
                                sync_id: active_sync_id.clone(),
                                project: batch.header.project,
                                batch_seq: batch.header.batch_seq,
                                staged_bytes,
                            }),
                        )?;
                    }
                    Err(e) => {
                        let msg = format!("{e:#}");
                        let code = if msg.contains("stage limit") {
                            "too_many"
                        } else if msg.contains("refused") {
                            "refused"
                        } else {
                            "bad_request"
                        };
                        let _ = send_err(stream, code, &msg);
                        return Err(e);
                    }
                }
            }
            SyncMsg::ProjectCommit(commit) => {
                if dry_run {
                    let _ = send_err(stream, "bad_request", "dry-run session is read-only");
                    bail!("unexpected PROJECT_COMMIT on dry-run session from {origin_host}");
                }
                if commit.sync_id != active_sync_id {
                    let _ = send_err(stream, "bad_request", "commit sync_id mismatch");
                    bail!("commit sync_id mismatch from {origin_host}");
                }
                if !commit.project.is_empty()
                    && let Err(e) = crate::roots::check_project_name(&commit.project)
                {
                    let msg = format!("invalid commit project name {:?}: {e}", commit.project);
                    let _ = send_err(stream, "bad_request", &msg);
                    bail!("{msg}");
                }
                let pending = pending_manifests.remove(&commit.project);
                if let Some(ref p) = pending {
                    total_pending_bytes = total_pending_bytes.saturating_sub(p.total_bytes);
                }
                let manifest: Option<Manifest> = match pending {
                    Some(p) => {
                        if !p.complete {
                            let msg = format!(
                                "refusing PROJECT_COMMIT for {:?}: incomplete manifest (missing final_part or parts 0..=final_part)",
                                commit.project
                            );
                            let _ = send_err(stream, "bad_request", &msg);
                            bail!("{msg}");
                        }
                        if p.manifest.tree_digest != commit.tree_digest {
                            let msg = format!(
                                "refusing PROJECT_COMMIT for {:?}: tree_digest does not match manifest",
                                commit.project
                            );
                            let _ = send_err(stream, "bad_request", &msg);
                            bail!("{msg}");
                        }
                        Some(p.manifest)
                    }
                    None => {
                        let is_prune_only = commit.project.is_empty()
                            && commit.is_final
                            && commit.prune_missing
                            && commit.tree_digest.is_empty();
                        if !is_prune_only {
                            let msg = format!(
                                "refusing PROJECT_COMMIT for {:?}: no complete manifest received",
                                commit.project
                            );
                            let _ = send_err(stream, "bad_request", &msg);
                            bail!("{msg}");
                        }
                        None
                    }
                };
                let donor_hint = last_donor_hits.remove(&commit.project).unwrap_or(0);
                let proj_meta = hello_projects_by_name.get(&commit.project);
                let ack = match commit_project(
                    pg,
                    origin_host,
                    &hello,
                    proj_meta,
                    manifest.as_ref(),
                    &commit,
                    &hello_ns_projects,
                    donor_hint,
                ) {
                    Ok(ack) => ack,
                    Err(e) => {
                        let _ = send_err(stream, "bad_request", &format!("{e:#}"));
                        return Err(e);
                    }
                };
                summary.projects_committed += 1;
                summary.entities_written += ack.entities_written;
                summary.entities_deleted += ack.entities_deleted;
                summary.chunks_written += ack.chunks_written;
                summary.blobs_written += ack.blobs_written;
                summary.donor_reused += ack.donor_reused;
                summary.queued_for_embed += ack.queued_for_embed;

                let committed_name = if commit.project.is_empty() {
                    format!("{origin_host}/__side__")
                } else {
                    model::namespaced_project(origin_host, &commit.project)
                };
                on_project_commit(&committed_name);
                write_msg(stream, &SyncMsg::CommitAck(ack))?;
            }
            SyncMsg::Error(e) => {
                bail!(
                    "peer {origin_host} reported sync error ({}): {}",
                    e.code,
                    e.message
                );
            }
            other => {
                let _ = send_err(
                    stream,
                    "bad_request",
                    &format!("unexpected message during sync session: {other:?}"),
                );
                bail!("unexpected message from {origin_host}");
            }
        }
    }

    Ok(summary)
}

fn send_err<W: Write>(w: &mut W, code: &str, msg: &str) -> Result<()> {
    let _ = write_msg(
        w,
        &SyncMsg::Error(SyncError {
            code: code.to_string(),
            message: msg.to_string(),
        }),
    )?;
    Ok(())
}

fn meta_get_pg(pg: &Pg, key: &str) -> Result<String> {
    Ok(pg
        .query_opt("SELECT value FROM meta WHERE key = $1", &[&key])?
        .map(|r| r.get(0))
        .unwrap_or_default())
}

/// Computes `0x04 WANT` for a project's manifest, performing verified
/// `(content_key, sha256)` cross-host donor dedup against `blobs` and
/// `entities(content_key)` (`M8`, `I10`) as well as already-staged keys in
/// `ingest_stage`.
fn compute_want(
    pg: &Pg,
    origin_host: &str,
    staged_keys: &HashSet<String>,
    staged_blob_shas: &HashMap<String, String>,
    manifest: &Manifest,
) -> Result<Want> {
    let mut blob_keys: Vec<String> = manifest
        .files
        .iter()
        .filter(|f| f.has_blob && !f.content_key.is_empty())
        .map(|f| f.content_key.clone())
        .collect();
    blob_keys.sort();
    blob_keys.dedup();

    // Per-host blobs keyed by `(origin_host, content_key)` plus cross-host donor
    // `(content_key -> set<sha256>)` for verified SHA-256 donor dedup (`I10`).
    let mut own_blobs: HashMap<String, String> = HashMap::new();
    let mut donor_blob_shas: HashMap<String, HashSet<String>> = HashMap::new();
    if !blob_keys.is_empty() {
        for r in pg.query(
            "SELECT origin_host, content_key, sha256 FROM blobs WHERE content_key = ANY($1)",
            &[&blob_keys],
        )? {
            let host: String = r.get(0);
            let ck: String = r.get(1);
            let sha: String = r.get(2);
            if host == origin_host {
                own_blobs.insert(ck, sha);
            } else {
                donor_blob_shas.entry(ck).or_default().insert(sha);
            }
        }
    }

    let mut chunk_keys: Vec<String> = manifest
        .files
        .iter()
        .filter(|f| f.wants_chunks && !f.content_key.is_empty())
        .map(|f| f.content_key.clone())
        .collect();
    chunk_keys.sort();
    chunk_keys.dedup();

    // Verified donor chunk lookup via `idx_entities_content_key` joined with
    // `blobs(origin_host, content_key)` so autocrlf/LFS/smudge mismatches never
    // reuse chunks from mismatched bytes (`I10`).
    let mut own_chunk_pairs: HashSet<(String, String)> = HashSet::new();
    let mut donor_chunk_pairs: HashSet<(String, String)> = HashSet::new();
    if !chunk_keys.is_empty() {
        for r in pg.query(
            "SELECT DISTINCT e.origin_host, e.content_key, b.sha256
             FROM entities e
             JOIN blobs b ON b.origin_host = e.origin_host AND b.content_key = e.content_key
             WHERE e.content_key = ANY($1) AND e.kind = 'file'
               AND EXISTS (SELECT 1 FROM chunks c WHERE c.entity_id = e.id)",
            &[&chunk_keys],
        )? {
            let host: String = r.get(0);
            let ck: String = r.get(1);
            let sha: String = r.get(2);
            if host == origin_host {
                own_chunk_pairs.insert((ck, sha));
            } else {
                donor_chunk_pairs.insert((ck, sha));
            }
        }
    }

    let mut donor_hits = 0usize;
    let mut want_blobs = Vec::new();
    let mut checked_blob_keys: HashSet<(String, String)> = HashSet::new();
    for f in &manifest.files {
        if !f.has_blob || f.content_key.is_empty() {
            continue;
        }
        if !checked_blob_keys.insert((f.content_key.clone(), f.sha256.clone())) {
            continue;
        }
        if let Some(own_sha) = own_blobs.get(&f.content_key)
            && (f.sha256.is_empty() || own_sha == &f.sha256)
        {
            continue;
        }
        if !f.sha256.is_empty()
            && donor_blob_shas
                .get(&f.content_key)
                .is_some_and(|shas| shas.contains(&f.sha256))
        {
            donor_hits += 1;
            continue;
        }
        if staged_keys.contains(&format!("blob:{}", f.content_key))
            && (f.sha256.is_empty()
                || staged_blob_shas.get(&f.content_key).map(String::as_str)
                    == Some(f.sha256.as_str()))
        {
            continue;
        }
        want_blobs.push(f.content_key.clone());
    }

    let cut = if pg.cfg.default_chunking() {
        String::new()
    } else {
        format!("@{}x{}", pg.cfg.chunks.max_lines, pg.cfg.chunks.max_bytes)
    };

    let mut want_chunks = Vec::new();
    for f in &manifest.files {
        if !f.wants_chunks || f.content_key.is_empty() {
            continue;
        }
        if !f.sha256.is_empty() {
            let pair = (f.content_key.clone(), f.sha256.clone());
            if own_chunk_pairs.contains(&pair) {
                continue;
            }
            if donor_chunk_pairs.contains(&pair) {
                donor_hits += 1;
                continue;
            }
        }
        let ns_id = model::namespaced_entity_id(origin_host, &f.entity_id);
        let expected_ck = format!("{}{cut}|{CHUNK_META_VERSION}", f.content_key);
        if has_complete_staged_chunks(staged_keys, &ns_id, &expected_ck) {
            continue;
        }
        want_chunks.push(f.entity_id.clone());
    }

    // Side notes (memory/sessions) carrying chunks (skip any side entity hub
    // already holds with the exact `expected_ck` and live chunks).
    if manifest.project.is_empty() {
        let existing_side_ck: HashMap<String, String> = pg
            .query(
                "SELECT e.id, e.chunk_key FROM entities e
                 WHERE e.origin_host = $1 AND e.corpus IN ('memory', 'session')
                   AND EXISTS (SELECT 1 FROM chunks c WHERE c.entity_id = e.id)",
                &[&origin_host],
            )?
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        for e in &manifest.entities {
            if e.wants_chunks && !is_forbidden_remote_entity(&e.corpus, &e.id) {
                let ns_id = model::namespaced_entity_id(origin_host, &e.id);
                let expected_ck = format!("{}|{CHUNK_META_VERSION}", e.content_key);
                if existing_side_ck.get(&ns_id).map(String::as_str) == Some(expected_ck.as_str()) {
                    continue;
                }
                if !has_complete_staged_chunks(staged_keys, &ns_id, &expected_ck) {
                    want_chunks.push(e.id.clone());
                }
            }
        }
    }

    want_blobs.sort();
    want_blobs.dedup();
    want_chunks.sort();
    want_chunks.dedup();

    Ok(Want {
        project: manifest.project.clone(),
        want_blobs,
        want_chunks,
        donor_hits,
    })
}

/// Validates, decompresses, and idempotently stages one `0x05 BLOB_BATCH` into
/// `UNLOGGED ingest_stage` (`ON CONFLICT DO NOTHING`), enforcing the
/// `512 MiB`/host cap.
pub fn stage_batch(
    pg: &Pg,
    origin_host: &str,
    batch: &BlobBatch,
    staged_keys: &mut HashSet<String>,
) -> Result<u64> {
    stage_batch_inner(pg, origin_host, batch, staged_keys, None)
}

fn stage_batch_inner(
    pg: &Pg,
    origin_host: &str,
    batch: &BlobBatch,
    staged_keys: &mut HashSet<String>,
    mut staged_blob_shas: Option<&mut HashMap<String, String>>,
) -> Result<u64> {
    let items = batch.unpack().context("unpacking BLOB_BATCH")?;

    // Defense-in-depth: forbid `#pasted`, hub-global corpora (`work`/`concept`/`friction`),
    // and secret-named files from ever entering ingest_stage.
    for item in &items {
        if let BatchItem::Chunks(entry) = item {
            if is_forbidden_remote_entity(&entry.corpus, &entry.entity_id) {
                bail!(
                    "refused forbidden remote corpus/entity on index.sync/v1 ({}: {})",
                    entry.corpus,
                    entry.entity_id
                );
            }
            if entity_id_is_secret(&entry.entity_id) {
                bail!(
                    "refused secret-named file chunks on index.sync/v1 ({})",
                    entry.entity_id
                );
            }
        }
    }

    // Prepare serialized payloads for each item.
    struct StagedRow {
        key: String,
        payload: Vec<u8>,
        blob_meta: Option<(String, String)>,
    }
    let mut rows: Vec<StagedRow> = Vec::with_capacity(items.len());
    let mut added_bytes: usize = 0;
    for item in &items {
        let key = item.stage_key(origin_host);
        let (payload, blob_meta) = match item {
            BatchItem::Blob {
                content_key,
                sha256,
                bytes,
            } => {
                let actual = sha256_hex(bytes);
                if actual != *sha256 {
                    bail!("blob {content_key} sha256 mismatch: header={sha256}, actual={actual}");
                }
                // Prefix with 64-byte hex sha256 so commit verifies without recomputing.
                let mut buf = Vec::with_capacity(64 + bytes.len());
                buf.extend_from_slice(sha256.as_bytes());
                buf.extend_from_slice(bytes);
                (buf, Some((content_key.clone(), sha256.clone())))
            }
            BatchItem::Chunks(entry) => (serde_json::to_vec(entry)?, None),
        };
        added_bytes = added_bytes.saturating_add(payload.len());
        rows.push(StagedRow {
            key,
            payload,
            blob_meta,
        });
    }

    let current_staged: i64 = pg
        .query(
            "SELECT coalesce(sum(octet_length(payload)), 0)::bigint FROM ingest_stage WHERE origin_host = $1",
            &[&origin_host],
        )?
        .first()
        .map(|r| r.get(0))
        .unwrap_or(0);
    if current_staged.saturating_add(added_bytes as i64) > MAX_STAGE_BYTES_PER_HOST as i64 {
        bail!(
            "host {origin_host} exceeded ingest_stage limit ({} + {} > {MAX_STAGE_BYTES_PER_HOST})",
            current_staged,
            added_bytes
        );
    }

    let mut c = pg.client();
    let mut tx = c.transaction()?;
    let sync_id = &batch.header.sync_id;
    let seq = batch.header.batch_seq as i32;
    for row in &rows {
        tx.execute(
            "INSERT INTO ingest_stage (origin_host, sync_id, batch_seq, key, payload)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (origin_host, sync_id, batch_seq, key) DO NOTHING",
            &[&origin_host, sync_id, &seq, &row.key, &row.payload],
        )?;
        staged_keys.insert(row.key.clone());
        if let (Some(shas), Some((ck, sha))) = (staged_blob_shas.as_deref_mut(), &row.blob_meta) {
            shas.insert(ck.clone(), sha.clone());
        }
    }
    let total: i64 = tx
        .query_one(
            "SELECT coalesce(sum(octet_length(payload)), 0)::bigint FROM ingest_stage WHERE origin_host = $1",
            &[&origin_host],
        )?
        .get(0);
    tx.commit()?;
    Ok(total.max(0) as u64)
}

/// Atomically commits one remote project (or side corpus / final prune) under
/// the same Postgres advisory lock as `pg/sync.rs`.
#[allow(clippy::too_many_arguments)]
fn commit_project(
    pg: &Pg,
    origin_host: &str,
    hello: &Hello,
    proj_meta: Option<&WireProjectSummary>,
    manifest: Option<&Manifest>,
    commit: &ProjectCommit,
    hello_ns_projects: &HashSet<String>,
    _donor_hint: usize,
) -> Result<CommitAck> {
    let cfg = &pg.cfg;
    let overlay = read_overlay(pg)?;
    let mut by_key: HashMap<&str, &crate::pg::sync::OverlayRow> = HashMap::new();
    {
        let mut owners: Vec<&String> = overlay.keys().collect();
        owners.sort();
        for id in owners {
            let row = &overlay[id];
            if !row.0.is_empty() {
                by_key.entry(row.0.as_str()).or_insert(row);
            }
        }
    }

    let mut c = pg.client();
    let mut tx = c.transaction()?;
    // Exact same advisory lock as `pg/sync.rs:1156,1444` (`I14`).
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtext('agent-index sync ' || $1))",
        &[&pg.schema],
    )?;

    // Ensure remote roots from HELLO are upserted under `origin_host` (in both
    // `roots` and `entities` so `@<host>/<root>` resolves cleanly in `show`/`tree`).
    for r in &hello.roots {
        let ns_root = model::namespaced_root(origin_host, &r.id);
        tx.execute(
            "INSERT INTO roots (id, path, depth, added_at, origin_host)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (id) DO UPDATE SET path = excluded.path, depth = excluded.depth,
                 added_at = excluded.added_at, origin_host = excluded.origin_host
             WHERE roots.origin_host = $5",
            &[&ns_root, &r.path, &r.depth, &r.added_at, &origin_host],
        )?;
        let root_name = ns_root.trim_start_matches('@').to_string();
        tx.execute(
            "INSERT INTO entities (id, corpus, kind, project, parent, rel, name, path, origin_host)
             VALUES ($1, 'code', 'root', '', '', '', $2, $3, $4)
             ON CONFLICT (id) DO UPDATE SET name = excluded.name, path = excluded.path, updated_at = now()
             WHERE entities.origin_host = excluded.origin_host",
            &[&ns_root, &root_name, &r.path, &origin_host],
        )?;
    }

    let mut ack = CommitAck {
        sync_id: commit.sync_id.clone(),
        project: commit.project.clone(),
        ..Default::default()
    };

    // Load staged items for `(origin_host, sync_id)` needed by this commit,
    // strictly matching `(ns_id, expected_chunk_key)` and assembling multi-part
    // split chunk entries when present.
    let mut staged_blobs: HashMap<String, (String, Vec<u8>)> = HashMap::new();
    let mut staged_chunks: HashMap<(String, String), WireChunkEntry> = HashMap::new();
    let mut consumed_stage_keys: Vec<String> = Vec::new();

    if let Some(m) = manifest {
        let cut = if cfg.default_chunking() {
            String::new()
        } else {
            format!("@{}x{}", cfg.chunks.max_lines, cfg.chunks.max_bytes)
        };
        let mut wanted_blob_keys: Vec<String> = Vec::new();
        let mut wanted_chunk_pairs: HashSet<(String, String)> = HashSet::new();
        for f in &m.files {
            if !f.content_key.is_empty() {
                wanted_blob_keys.push(format!("blob:{}", f.content_key));
                let ns_id = model::namespaced_entity_id(origin_host, &f.entity_id);
                let expected_ck = format!("{}{cut}|{CHUNK_META_VERSION}", f.content_key);
                wanted_chunk_pairs.insert((ns_id, expected_ck));
            }
        }
        for e in &m.entities {
            if e.wants_chunks && !is_forbidden_remote_entity(&e.corpus, &e.id) {
                let ns_id = model::namespaced_entity_id(origin_host, &e.id);
                let expected_ck = format!("{}|{CHUNK_META_VERSION}", e.content_key);
                wanted_chunk_pairs.insert((ns_id, expected_ck));
            }
        }
        wanted_blob_keys.sort();
        wanted_blob_keys.dedup();

        if !wanted_blob_keys.is_empty() || !wanted_chunk_pairs.is_empty() {
            let mut chunk_parts: HashMap<(String, String), Vec<WireChunkEntry>> = HashMap::new();
            for r in tx.query(
                "SELECT key, payload FROM ingest_stage
                 WHERE origin_host = $1 AND sync_id = $2
                   AND (key = ANY($3) OR starts_with(key, 'chunks:'))
                 ORDER BY batch_seq ASC",
                &[&origin_host, &commit.sync_id, &wanted_blob_keys],
            )? {
                let key: String = r.get(0);
                let payload: Vec<u8> = r.get(1);
                if let Some(ck) = key.strip_prefix("blob:") {
                    consumed_stage_keys.push(key.clone());
                    if payload.len() >= 64 {
                        let sha = String::from_utf8_lossy(&payload[..64]).into_owned();
                        let body = payload[64..].to_vec();
                        staged_blobs.insert(ck.to_string(), (sha, body));
                    }
                } else if key.starts_with("chunks:")
                    && let Ok(entry) = serde_json::from_slice::<WireChunkEntry>(&payload)
                {
                    let ns_id = model::namespaced_entity_id(origin_host, &entry.entity_id);
                    let pair = (ns_id, entry.chunk_key.clone());
                    if wanted_chunk_pairs.contains(&pair) {
                        consumed_stage_keys.push(key);
                        chunk_parts.entry(pair).or_default().push(entry);
                    }
                }
            }
            for (pair, mut parts) in chunk_parts {
                if let Some(assembled) = assemble_staged_chunks(&mut parts) {
                    staged_chunks.insert(pair, assembled);
                }
            }
        }
    }

    // Write novel blobs into per-host `blobs(origin_host, content_key)` (`I10`),
    // never letting one host overwrite another host's bytes for the same `content_key`.
    for (ck, (sha, body)) in &staged_blobs {
        let n = tx.execute(
            "INSERT INTO blobs (origin_host, content_key, body, sha256, updated_at)
             VALUES ($1, $2, $3, $4, now())
             ON CONFLICT (origin_host, content_key) DO UPDATE
             SET body = excluded.body, sha256 = excluded.sha256, updated_at = now()
             WHERE blobs.sha256 <> excluded.sha256",
            &[&origin_host, ck, body, sha],
        )?;
        ack.blobs_written += n as usize;
    }

    // Clone verified cross-host donor blobs into `origin_host`'s own `blobs` rows
    // (strictly matching BOTH `content_key` and `sha256`, `I10`), so each host owns
    // its blob independently for summaries and GC.
    let mut file_shas: HashMap<String, String> = HashMap::new();
    if let Some(m) = manifest {
        let mut cloned_keys: HashSet<&str> = HashSet::new();
        for f in &m.files {
            if !f.sha256.is_empty() {
                let ns_id = model::namespaced_entity_id(origin_host, &f.entity_id);
                file_shas.insert(ns_id, f.sha256.clone());
            }
            if f.has_blob
                && !f.content_key.is_empty()
                && !f.sha256.is_empty()
                && !staged_blobs.contains_key(&f.content_key)
                && cloned_keys.insert(f.content_key.as_str())
            {
                let n = tx.execute(
                    "INSERT INTO blobs (origin_host, content_key, body, sha256, updated_at)
                     SELECT $1, b.content_key, b.body, b.sha256, now()
                     FROM blobs b
                     WHERE b.content_key = $2 AND b.sha256 = $3
                     LIMIT 1
                     ON CONFLICT (origin_host, content_key) DO UPDATE
                     SET body = excluded.body, sha256 = excluded.sha256, updated_at = now()
                     WHERE blobs.sha256 <> excluded.sha256",
                    &[&origin_host, &f.content_key, &f.sha256],
                )?;
                ack.blobs_written += n as usize;
            }
        }
    }

    if let Some(m) = manifest {
        let is_side = commit.project.is_empty();
        let ns_project = if is_side {
            String::new()
        } else {
            model::namespaced_project(origin_host, &commit.project)
        };

        // Upsert the `projects` row for a regular project commit.
        if !is_side && let Some(pm) = proj_meta {
            let ns_root = model::namespaced_root(origin_host, &pm.root);
            tx.execute(
                "INSERT INTO projects (name, path, root, explicit, depth, is_git, identity, remote,
                                       crawled_commit, crawled_at, crawled_depth, origin_host, branch, head_commit, tree_digest)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
                 ON CONFLICT (name) DO UPDATE SET
                     path = excluded.path, root = excluded.root, explicit = excluded.explicit,
                     depth = excluded.depth, is_git = excluded.is_git, identity = excluded.identity,
                     remote = excluded.remote, crawled_commit = excluded.crawled_commit,
                     crawled_at = excluded.crawled_at, crawled_depth = excluded.crawled_depth,
                     origin_host = excluded.origin_host, branch = excluded.branch,
                     head_commit = excluded.head_commit, tree_digest = excluded.tree_digest
                 WHERE projects.origin_host = $12",
                &[
                    &ns_project,
                    &pm.path,
                    &ns_root,
                    &pm.explicit,
                    &pm.depth,
                    &pm.is_git,
                    &pm.identity,
                    &pm.remote,
                    &pm.crawled_commit,
                    &pm.crawled_at,
                    &pm.crawled_depth,
                    &origin_host,
                    &pm.branch,
                    &pm.head_commit,
                    &commit.tree_digest,
                ],
            )?;
        }

        // Build child-name lists for card symbols, namespacing all entity ids.
        let mut kids: HashMap<String, Vec<(f64, String)>> = HashMap::new();
        let mut clean_entities: Vec<&WireEntity> = Vec::with_capacity(m.entities.len());
        for e in &m.entities {
            // Hard server-side defense against `#pasted` and hub-global corpora
            // (`work`, `concept`, `friction`), which are un-namespaced hub tables.
            if is_forbidden_remote_entity(&e.corpus, &e.id) {
                continue;
            }
            clean_entities.push(e);
            if matches!(e.kind.as_str(), "symbol" | "file" | "dir") && !e.parent.is_empty() {
                let ns_parent = model::namespaced_entity_id(origin_host, &e.parent);
                kids.entry(ns_parent)
                    .or_default()
                    .push((e.importance, e.name.clone()));
            }
        }
        for v in kids.values_mut() {
            v.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            v.truncate(cfg.cards.children);
        }

        let cut = if cfg.default_chunking() {
            String::new()
        } else {
            format!("@{}x{}", cfg.chunks.max_lines, cfg.chunks.max_bytes)
        };
        let is_full_project = proj_meta.is_some_and(|pm| pm.crawled_depth == "full");

        // Prepare rows for staging into `entities`.
        struct PreparedRow {
            id: String,
            corpus: String,
            kind: String,
            project: String,
            parent: String,
            rel: String,
            name: String,
            path: String,
            file_kind: String,
            lang: String,
            size: i64,
            lines: i64,
            line: i64,
            content_key: String,
            mtime: i64,
            title: String,
            signature: String,
            untracked: bool,
            no_content: String,
            importance: f64,
            seed: String,
            summary: String,
            why: String,
            summary_key: String,
            summary_writer: String,
            summary_at: String,
            asks: Vec<String>,
            terms: String,
            labels_text: String,
            symbols: String,
            embed: bool,
            text_key: String,
            chunk_key: String,
            sync_key: String,
            labels: Vec<crate::sync_wire::WireLabel>,
        }

        let mut prepared: Vec<PreparedRow> = Vec::with_capacity(clean_entities.len());
        let mut new_ids: HashSet<String> = HashSet::with_capacity(clean_entities.len());

        for we in &clean_entities {
            let ns_id = model::namespaced_entity_id(origin_host, &we.id);
            if !new_ids.insert(ns_id.clone()) {
                continue;
            }
            let ns_parent = model::namespaced_entity_id(origin_host, &we.parent);
            let ns_proj = if we.project.is_empty() {
                String::new()
            } else {
                model::namespaced_project(origin_host, &we.project)
            };
            let entity_for_terms = Entity {
                id: ns_id.clone(),
                kind: we.kind.clone(),
                parent: ns_parent.clone(),
                project: ns_proj.clone(),
                rel: we.rel.clone(),
                name: we.name.clone(),
                path: we.path.clone(),
                file_kind: we.file_kind.clone(),
                lang: we.lang.clone(),
                size: we.size,
                lines: we.lines,
                line: we.line,
                content_key: we.content_key.clone(),
                title: we.title.clone(),
                signature: we.signature.clone(),
                untracked: we.untracked,
                no_content: we.no_content.clone(),
                importance: we.importance,
            };

            let mut stext = we.seed.clone();
            let mut why = String::new();
            let mut writer = if we.seed.is_empty() {
                String::new()
            } else {
                "seed".to_string()
            };
            let mut skey = if we.seed.is_empty() {
                String::new()
            } else {
                we.content_key.clone()
            };
            let mut sat = String::new();
            let mut asks = Vec::new();

            let withheld = cfg
                .summaries
                .withhold
                .iter()
                .any(|p| !p.is_empty() && ns_id.starts_with(p.as_str()));
            let mine = overlay
                .get(&ns_id)
                .filter(|o| o.0 == we.content_key)
                .or_else(|| by_key.get(we.content_key.as_str()).copied());
            if !withheld
                && let Some((key, s, w, a, wr, at)) = mine
                && !we.content_key.is_empty()
                && *key == we.content_key
            {
                stext = s.clone();
                why = w.clone();
                writer = wr.clone();
                skey = key.clone();
                sat = at.clone();
                if cfg.cards.asks {
                    asks = a.clone();
                }
            }
            let summary = if writer == "seed" {
                String::new()
            } else {
                stext.clone()
            };

            let mut label_names: Vec<&str> = we.labels.iter().map(|l| l.label.as_str()).collect();
            label_names.sort();
            label_names.dedup();
            let labels_text = label_names.join(" | ");

            let symbols = kids
                .get(&ns_id)
                .map(|v| {
                    v.iter()
                        .map(|(_, k)| names::whole_and_split(k))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .unwrap_or_default();
            let rel_or_proj = if we.rel.is_empty() {
                ns_proj.as_str()
            } else {
                we.rel.as_str()
            };
            let terms = format!(
                "{} {}",
                name_terms_of(&entity_for_terms),
                path_terms(rel_or_proj)
            );
            let card_text = card(
                &ns_proj, &we.rel, &we.title, &stext, &why, &symbols, &asks, &cfg.cards,
            );
            let text_key = hash(&[card_text.as_bytes()]);
            let embed = if is_side {
                true
            } else {
                we.kind != "root" && crate::crawl::wants_embedding(&we.kind, &we.rel, &we.file_kind)
            };
            let chunk_key = if is_side {
                if we.wants_chunks {
                    format!("{}|{CHUNK_META_VERSION}", we.content_key)
                } else {
                    String::new()
                }
            } else if we.kind == "file"
                && is_full_project
                && we.no_content.is_empty()
                && cfg.chunks.file_kinds.iter().any(|k| k == &we.file_kind)
            {
                format!("{}{cut}|{CHUNK_META_VERSION}", we.content_key)
            } else {
                String::new()
            };

            let mut sync_hash_buf = String::new();
            let asks_sql = pg_array(&asks);
            let size_s = we.size.to_string();
            let lines_s = we.lines.to_string();
            let line_s = we.line.to_string();
            let imp_s = we.importance.to_string();
            copy_row(
                &mut sync_hash_buf,
                &[
                    &ns_id,
                    &we.kind,
                    &ns_proj,
                    &ns_parent,
                    &we.rel,
                    &we.name,
                    &we.path,
                    &we.file_kind,
                    &we.lang,
                    &size_s,
                    &lines_s,
                    &line_s,
                    &we.content_key,
                    &we.title,
                    &we.signature,
                    if we.untracked { "t" } else { "f" },
                    &we.no_content,
                    &imp_s,
                    &we.seed,
                    &summary,
                    &why,
                    &skey,
                    &writer,
                    &sat,
                    &asks_sql,
                    &terms,
                    &labels_text,
                    &symbols,
                    if embed { "t" } else { "f" },
                    &text_key,
                    &chunk_key,
                    &we.corpus,
                    origin_host,
                ],
            );
            let mut lrows = String::new();
            for l in &we.labels {
                lrows.push_str(&format!(
                    "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\n",
                    l.label, l.kind, l.origin, l.weight, l.evidence
                ));
            }
            let sync_key = hash(&[sync_hash_buf.as_bytes(), lrows.as_bytes()]);

            prepared.push(PreparedRow {
                id: ns_id,
                corpus: we.corpus.clone(),
                kind: we.kind.clone(),
                project: ns_proj,
                parent: ns_parent,
                rel: we.rel.clone(),
                name: we.name.clone(),
                path: we.path.clone(),
                file_kind: we.file_kind.clone(),
                lang: we.lang.clone(),
                size: we.size,
                lines: we.lines,
                line: we.line,
                content_key: we.content_key.clone(),
                mtime: we.mtime,
                title: we.title.clone(),
                signature: we.signature.clone(),
                untracked: we.untracked,
                no_content: we.no_content.clone(),
                importance: we.importance,
                seed: we.seed.clone(),
                summary,
                why,
                summary_key: skey,
                summary_writer: writer,
                summary_at: sat,
                asks,
                terms,
                labels_text,
                symbols,
                embed,
                text_key,
                chunk_key,
                sync_key,
                labels: we.labels.clone(),
            });
        }

        // Compare against existing rows strictly scoped to `(origin_host, project)` (or side corpora).
        // B1: project commits MUST exclude side corpora (`memory`, `session`), which carry a
        // namespaced `project` and are owned by the side commit!
        let have_rows = if is_side {
            tx.query(
                "SELECT id, sync_key FROM entities WHERE origin_host = $1 AND corpus IN ('memory', 'session')",
                &[&origin_host],
            )?
        } else {
            tx.query(
                "SELECT id, sync_key FROM entities WHERE origin_host = $1 AND project = $2 AND corpus NOT IN ('memory', 'session')",
                &[&origin_host, &ns_project],
            )?
        };
        let have: HashMap<String, String> = have_rows
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();

        // Delete ONLY removed rows of `(origin_host, project)`.
        let gone: Vec<String> = have
            .keys()
            .filter(|id| !new_ids.contains(*id))
            .cloned()
            .collect();
        delete_entities(&mut tx, &pg.schema, &gone)?;
        ack.entities_deleted += gone.len();

        // Upsert new/changed entities via temp staging table.
        let changed: Vec<&PreparedRow> = prepared
            .iter()
            .filter(|r| have.get(&r.id) != Some(&r.sync_key))
            .collect();
        ack.entities_written += changed.len();

        const INGEST_STAGE_COLS: &str = "id, kind, project, parent, rel, name, path, file_kind, lang, size, lines, line, \
             content_key, title, signature, untracked, no_content, importance, seed, summary, why, summary_key, \
             summary_writer, summary_at, asks, terms, labels_text, symbols, embed, text_key, chunk_key, sync_key, \
             corpus, mtime, origin_host";

        let mut rechunk: Vec<(String, String)> = Vec::new();
        if !changed.is_empty() {
            tx.batch_execute(&format!(
                "CREATE TEMP TABLE stage_remote_entities ON COMMIT DROP AS SELECT {INGEST_STAGE_COLS} FROM entities WITH NO DATA"
            ))?;
            let mut buf = String::new();
            for r in &changed {
                let asks_sql = pg_array(&r.asks);
                let size_s = r.size.to_string();
                let lines_s = r.lines.to_string();
                let line_s = r.line.to_string();
                let imp_s = r.importance.to_string();
                let mtime_s = r.mtime.to_string();
                copy_row(
                    &mut buf,
                    &[
                        &r.id,
                        &r.kind,
                        &r.project,
                        &r.parent,
                        &r.rel,
                        &r.name,
                        &r.path,
                        &r.file_kind,
                        &r.lang,
                        &size_s,
                        &lines_s,
                        &line_s,
                        &r.content_key,
                        &r.title,
                        &r.signature,
                        if r.untracked { "t" } else { "f" },
                        &r.no_content,
                        &imp_s,
                        &r.seed,
                        &r.summary,
                        &r.why,
                        &r.summary_key,
                        &r.summary_writer,
                        &r.summary_at,
                        &asks_sql,
                        &r.terms,
                        &r.labels_text,
                        &r.symbols,
                        if r.embed { "t" } else { "f" },
                        &r.text_key,
                        &r.chunk_key,
                        &r.sync_key,
                        &r.corpus,
                        &mtime_s,
                        origin_host,
                    ],
                );
                if buf.len() > 8 << 20 {
                    copy_in(&mut tx, "stage_remote_entities", INGEST_STAGE_COLS, &buf)?;
                    buf.clear();
                }
            }
            copy_in(&mut tx, "stage_remote_entities", INGEST_STAGE_COLS, &buf)?;

            let sets = INGEST_STAGE_COLS
                .split(", ")
                .filter(|col| *col != "id")
                .map(|col| format!("{col} = excluded.{col}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "WITH up AS (
                     INSERT INTO entities ({INGEST_STAGE_COLS}) SELECT {INGEST_STAGE_COLS} FROM stage_remote_entities
                     ON CONFLICT (id) DO UPDATE SET {sets}, updated_at = now()
                     WHERE entities.origin_host = excluded.origin_host
                     RETURNING new.id AS id, new.embed AS embed, (old.id IS NULL) AS fresh,
                               old.text_key AS old_tk, new.text_key AS new_tk,
                               coalesce(old.chunk_key, '') AS old_ck, new.chunk_key AS new_ck
                 ), dq AS (
                     DELETE FROM embed_queue q USING up WHERE q.entity_id = up.id AND NOT up.embed
                     RETURNING q.entity_id
                 ), q AS (
                     INSERT INTO embed_queue (entity_id, text_key, reason)
                     SELECT id, new_tk, CASE WHEN fresh THEN 'new' ELSE 'changed' END FROM up
                     WHERE embed AND (fresh OR old_tk IS DISTINCT FROM new_tk)
                     ON CONFLICT (entity_id) DO UPDATE SET text_key = excluded.text_key,
                         reason = excluded.reason, queued_at = now()
                     RETURNING entity_id
                 )
                 SELECT id, new_ck, (old_ck <> new_ck) AS needs_rechunk, (SELECT count(*) FROM q) FROM up"
            );
            let out = tx.query(&sql, &[])?;
            let mut up_ids: HashSet<String> = HashSet::with_capacity(out.len());
            for r in &out {
                let id: String = r.get(0);
                let new_ck: String = r.get(1);
                let needs_rechunk: bool = r.get(2);
                up_ids.insert(id.clone());
                if needs_rechunk {
                    rechunk.push((id, new_ck));
                }
            }
            ack.queued_for_embed += out.first().map_or(0, |r| r.get::<_, i64>(3) as usize);

            // Rewrite labels ONLY for entity IDs actually returned by `up` (those
            // passing `WHERE entities.origin_host = excluded.origin_host`) so a
            // remote manifest can never touch hub-local or other-host labels.
            if !up_ids.is_empty() {
                let ids: Vec<String> = up_ids.iter().cloned().collect();
                tx.execute("DELETE FROM labels WHERE entity_id = ANY($1)", &[&ids])?;
                let mut lbuf = String::new();
                for r in &changed {
                    if !up_ids.contains(&r.id) {
                        continue;
                    }
                    for l in &r.labels {
                        let w = l.weight.to_string();
                        copy_row(
                            &mut lbuf,
                            &[
                                &r.id,
                                &l.label,
                                &l.norm,
                                &l.compact,
                                &l.kind,
                                &l.origin,
                                &w,
                                &l.evidence,
                            ],
                        );
                    }
                }
                copy_in(
                    &mut tx,
                    "labels",
                    "entity_id, label, norm, compact, kind, origin, weight, evidence",
                    &lbuf,
                )?;
            }
        }

        // Write chunks for rechunked entities: staged -> fleet donor clone -> blobs re-cut.
        if !rechunk.is_empty() {
            let ids: Vec<String> = rechunk.iter().map(|(id, _)| id.clone()).collect();
            tx.execute("DELETE FROM chunks WHERE entity_id = ANY($1)", &[&ids])?;
            let by_id: HashMap<&str, &PreparedRow> =
                prepared.iter().map(|r| (r.id.as_str(), r)).collect();
            let mut cbuf = String::new();

            for (id, ck) in &rechunk {
                if ck.is_empty() {
                    continue;
                }
                let Some(row) = by_id.get(id.as_str()) else {
                    continue;
                };
                if let Some(entry) = staged_chunks.get(&(id.clone(), ck.clone()))
                    && entry.chunk_key == row.chunk_key
                    && entry.content_key == row.content_key
                {
                    for ch in &entry.chunks {
                        let ord_s = ch.ord.to_string();
                        let a_s = ch.line_start.to_string();
                        let b_s = ch.line_end.to_string();
                        let terms = camel_terms(&ch.text);
                        let mut meta = ch.meta.clone();
                        if let Some(obj) = meta.as_object_mut() {
                            obj.entry("corpus".to_string())
                                .or_insert_with(|| serde_json::json!(row.corpus));
                        } else {
                            meta = serde_json::json!({"corpus": row.corpus});
                        }
                        let meta_s = meta.to_string();
                        copy_row(
                            &mut cbuf,
                            &[
                                id,
                                &ord_s,
                                &a_s,
                                &b_s,
                                &ch.heading,
                                &ch.text,
                                &terms,
                                &meta_s,
                            ],
                        );
                        ack.chunks_written += 1;
                    }
                    continue;
                }

                // Try verified donor chunk clone via `idx_entities_content_key` joined with
                // `blobs(origin_host, content_key)` requiring an exact `sha256` match (`I10`).
                let expected_sha = file_shas
                    .get(id)
                    .map(String::as_str)
                    .or_else(|| staged_blobs.get(&row.content_key).map(|(s, _)| s.as_str()))
                    .unwrap_or("");
                if !row.content_key.is_empty()
                    && !expected_sha.is_empty()
                    && let Some(donor_row) = tx.query_opt(
                        "SELECT e.id FROM entities e
                         JOIN blobs b ON b.origin_host = e.origin_host AND b.content_key = e.content_key
                         WHERE e.content_key = $1 AND b.sha256 = $2 AND e.kind = 'file' AND e.id <> $3
                           AND EXISTS (SELECT 1 FROM chunks c WHERE c.entity_id = e.id)
                         ORDER BY (e.origin_host <> $4), e.id LIMIT 1",
                        &[&row.content_key, &expected_sha, id, &origin_host],
                    )?
                {
                    let donor_id: String = donor_row.get(0);
                    let cloned = tx.execute(
                        "INSERT INTO chunks (entity_id, ord, line_start, line_end, heading, text, terms, meta)
                         SELECT $1, ord, line_start, line_end, heading, text, terms,
                                jsonb_set(coalesce(meta, '{}'::jsonb), '{corpus}', to_jsonb($2::text), true)
                         FROM chunks WHERE entity_id = $3 ORDER BY ord",
                        &[id, &row.corpus, &donor_id],
                    )?;
                    if cloned > 0 {
                        ack.chunks_written += cloned as usize;
                        ack.donor_reused += 1;
                        continue;
                    }
                }

                // Fallback: re-cut chunks from this host's own `blobs` row (`I10`).
                if !row.content_key.is_empty()
                    && let Some(blob_row) = tx.query_opt(
                        "SELECT body FROM blobs WHERE origin_host = $1 AND content_key = $2",
                        &[&origin_host, &row.content_key],
                    )?
                {
                    let bytes: Vec<u8> = blob_row.get(0);
                    if !crate::files::is_binary(&bytes) {
                        let text = String::from_utf8_lossy(&bytes);
                        let markdown = row.lang == "markdown";
                        for (i, ch) in chunk_text(&text, markdown, &cfg.chunks).iter().enumerate() {
                            let ord_s = i.to_string();
                            let a_s = ch.line_start.to_string();
                            let b_s = ch.line_end.to_string();
                            let terms = camel_terms(&ch.text);
                            let meta_s =
                                serde_json::json!({"corpus": row.corpus, "headings": ch.path})
                                    .to_string();
                            copy_row(
                                &mut cbuf,
                                &[
                                    id,
                                    &ord_s,
                                    &a_s,
                                    &b_s,
                                    &ch.heading,
                                    &ch.text,
                                    &terms,
                                    &meta_s,
                                ],
                            );
                            ack.chunks_written += 1;
                        }
                    }
                }
            }
            copy_in(&mut tx, "chunks", CHUNK_COLS, &cbuf)?;
            if ack.chunks_written > 0 {
                tx.execute("DELETE FROM meta WHERE key = 'lexeme_floor'", &[])?;
            }
        }

        // Replace edges, aliases, dangling scoped strictly to `(origin_host, project)` (or side).
        if is_side {
            tx.execute(
                "DELETE FROM edges WHERE origin_host = $1 AND origin IN ('memory', 'session')",
                &[&origin_host],
            )?;
        } else {
            let proj_prefix = format!("{ns_project}:");
            tx.execute(
                "DELETE FROM edges WHERE origin_host = $1 AND origin NOT IN ('memory', 'session') AND (src = $2 OR starts_with(src, $3))",
                &[&origin_host, &ns_project, &proj_prefix],
            )?;
            tx.execute(
                "DELETE FROM aliases WHERE origin_host = $1 AND (old_id = $2 OR starts_with(old_id, $3) OR new_id = $2 OR starts_with(new_id, $3))",
                &[&origin_host, &ns_project, &proj_prefix],
            )?;
            tx.execute(
                "DELETE FROM dangling WHERE origin_host = $1 AND (doc = $2 OR starts_with(doc, $3))",
                &[&origin_host, &ns_project, &proj_prefix],
            )?;
        }

        if !m.edges.is_empty() {
            let mut ebuf = String::new();
            let mut seen_edges: HashSet<(String, String, String)> = HashSet::new();
            for e in &m.edges {
                if is_forbidden_remote_entity("", &e.src) || is_forbidden_remote_entity("", &e.dst)
                {
                    continue;
                }
                let src = model::namespaced_entity_id(origin_host, &e.src);
                let dst = model::namespaced_entity_id(origin_host, &e.dst);
                if !seen_edges.insert((src.clone(), dst.clone(), e.kind.clone())) {
                    continue;
                }
                let w = e.weight.to_string();
                copy_row(
                    &mut ebuf,
                    &[
                        &src,
                        &dst,
                        &e.kind,
                        &w,
                        &e.origin,
                        &e.evidence,
                        &e.src_key,
                        &e.dst_key,
                        origin_host,
                    ],
                );
            }
            if !ebuf.is_empty() {
                tx.batch_execute(&format!(
                    "CREATE TEMP TABLE stage_remote_edges ON COMMIT DROP AS SELECT {EDGE_COLS}, origin_host FROM edges WITH NO DATA"
                ))?;
                copy_in(
                    &mut tx,
                    "stage_remote_edges",
                    &format!("{EDGE_COLS}, origin_host"),
                    &ebuf,
                )?;
                tx.batch_execute(&format!(
                    "INSERT INTO edges ({EDGE_COLS}, origin_host)
                     SELECT {EDGE_COLS}, origin_host FROM stage_remote_edges
                     ON CONFLICT (src, dst, kind) DO UPDATE SET
                         weight = excluded.weight, origin = excluded.origin,
                         evidence = excluded.evidence, src_key = excluded.src_key,
                         dst_key = excluded.dst_key
                     WHERE edges.origin_host = excluded.origin_host"
                ))?;
            }
        }

        for a in &m.aliases {
            if is_forbidden_remote_entity("", &a.old_id)
                || is_forbidden_remote_entity("", &a.new_id)
            {
                bail!(
                    "refused forbidden alias id on index.sync/v1 ({} -> {})",
                    a.old_id,
                    a.new_id
                );
            }
            let old_id = model::namespaced_entity_id(origin_host, &a.old_id);
            let new_id = model::namespaced_entity_id(origin_host, &a.new_id);
            tx.execute(
                "INSERT INTO aliases (old_id, new_id, origin_host) VALUES ($1, $2, $3)
                 ON CONFLICT (old_id) DO UPDATE SET new_id = excluded.new_id
                 WHERE aliases.origin_host = excluded.origin_host",
                &[&old_id, &new_id, &origin_host],
            )?;
        }

        for d in &m.dangling {
            if is_forbidden_remote_entity("", &d.doc) {
                bail!(
                    "refused forbidden dangling doc id on index.sync/v1 ({})",
                    d.doc
                );
            }
            let doc = model::namespaced_entity_id(origin_host, &d.doc);
            tx.execute(
                "INSERT INTO dangling (doc, ref, line, origin_host) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (doc, ref) DO UPDATE SET line = excluded.line
                 WHERE dangling.origin_host = excluded.origin_host",
                &[&doc, &d.reference, &d.line, &origin_host],
            )?;
        }

        // Update (or clear when disabled) side digests when side commit ran.
        if is_side {
            let mem_k = format!("sync:{origin_host}:memory_digest");
            if hello.memory_digest.is_empty() {
                tx.execute("DELETE FROM meta WHERE key = $1", &[&mem_k])?;
            } else {
                tx.execute(
                    "INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    &[&mem_k, &hello.memory_digest],
                )?;
            }
            let sess_k = format!("sync:{origin_host}:session_digest");
            if hello.session_digest.is_empty() {
                tx.execute("DELETE FROM meta WHERE key = $1", &[&sess_k])?;
            } else {
                tx.execute(
                    "INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    &[&sess_k, &hello.session_digest],
                )?;
            }
        }
    }

    // Clear staged rows consumed by this project commit.
    if !consumed_stage_keys.is_empty() {
        tx.execute(
            "DELETE FROM ingest_stage WHERE origin_host = $1 AND sync_id = $2 AND key = ANY($3)",
            &[&origin_host, &commit.sync_id, &consumed_stage_keys],
        )?;
    }

    // On final commit of the sync session: optionally prune deleted remote
    // projects/roots (only on full-host syncs with `prune_missing = true`),
    // record `sync_state.last_committed_sync_id`, and clean remaining stage rows.
    if commit.is_final {
        if commit.prune_missing {
            let existing_remote_projects: Vec<String> = tx
                .query(
                    "SELECT name FROM projects WHERE origin_host = $1",
                    &[&origin_host],
                )?
                .into_iter()
                .map(|r| r.get(0))
                .collect();
            for ns_proj in existing_remote_projects {
                if hello_ns_projects.contains(&ns_proj) {
                    continue;
                }
                let gone: Vec<String> = tx
                    .query(
                        "SELECT id FROM entities WHERE origin_host = $1 AND project = $2 AND corpus NOT IN ('memory', 'session')",
                        &[&origin_host, &ns_proj],
                    )?
                    .into_iter()
                    .map(|r| r.get(0))
                    .collect();
                delete_entities(&mut tx, &pg.schema, &gone)?;
                ack.entities_deleted += gone.len();
                let prefix = format!("{ns_proj}:");
                tx.execute(
                    "DELETE FROM edges WHERE origin_host = $1 AND (src = $2 OR starts_with(src, $3) OR dst = $2 OR starts_with(dst, $3))",
                    &[&origin_host, &ns_proj, &prefix],
                )?;
                tx.execute(
                    "DELETE FROM aliases WHERE origin_host = $1 AND (old_id = $2 OR starts_with(old_id, $3) OR new_id = $2 OR starts_with(new_id, $3))",
                    &[&origin_host, &ns_proj, &prefix],
                )?;
                tx.execute(
                    "DELETE FROM dangling WHERE origin_host = $1 AND (doc = $2 OR starts_with(doc, $3))",
                    &[&origin_host, &ns_proj, &prefix],
                )?;
                tx.execute(
                    "DELETE FROM projects WHERE origin_host = $1 AND name = $2",
                    &[&origin_host, &ns_proj],
                )?;
            }

            let keep_roots: Vec<String> = hello
                .roots
                .iter()
                .map(|r| model::namespaced_root(origin_host, &r.id))
                .collect();
            tx.execute(
                "DELETE FROM roots WHERE origin_host = $1 AND NOT (id = ANY($2))",
                &[&origin_host, &keep_roots],
            )?;
            let stale_root_ents: Vec<String> = tx
                .query(
                    "SELECT id FROM entities WHERE origin_host = $1 AND kind = 'root' AND NOT (id = ANY($2))",
                    &[&origin_host, &keep_roots],
                )?
                .into_iter()
                .map(|r| r.get(0))
                .collect();
            delete_entities(&mut tx, &pg.schema, &stale_root_ents)?;
        }

        tx.execute(
            "INSERT INTO sync_state (origin_host, last_committed_sync_id, committed_at)
             VALUES ($1, $2, now())
             ON CONFLICT (origin_host) DO UPDATE
             SET last_committed_sync_id = excluded.last_committed_sync_id,
                 committed_at = now()",
            &[&origin_host, &commit.sync_id],
        )?;
        tx.execute(
            "DELETE FROM ingest_stage WHERE origin_host = $1 AND sync_id = $2",
            &[&origin_host, &commit.sync_id],
        )?;
    }

    // Garbage-collect orphaned `blobs` rows belonging to `origin_host` (`I12`).
    gc_orphan_blobs(&mut tx, Some(origin_host))?;

    tx.commit()?;
    Ok(ack)
}

/// Computes a deterministic bottom-up SHA-256 digest of a project's wire state
/// (shared between edge push and tests).
pub fn compute_project_tree_digest(
    summary: &WireProjectSummary,
    manifest: &Manifest,
    scrub_version: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    let feed = |h: &mut Sha256, tag: &[u8], val: &[u8]| {
        h.update(tag);
        h.update((val.len() as u64).to_le_bytes());
        h.update(val);
    };
    feed(&mut h, b"scrub:", scrub_version.as_bytes());
    feed(&mut h, b"proj:", summary.name.as_bytes());
    feed(&mut h, b"branch:", summary.branch.as_bytes());
    feed(&mut h, b"head:", summary.head_commit.as_bytes());
    feed(&mut h, b"depth:", summary.crawled_depth.as_bytes());

    let mut files: Vec<_> = manifest.files.iter().collect();
    files.sort_by(|a, b| a.rel.cmp(&b.rel));
    for f in files {
        feed(&mut h, b"f:", f.rel.as_bytes());
        feed(&mut h, b"fk:", f.content_key.as_bytes());
        feed(&mut h, b"fs:", &f.size.to_le_bytes());
        feed(&mut h, b"fnc:", f.no_content.as_bytes());
    }

    let mut ents: Vec<_> = manifest.entities.iter().collect();
    ents.sort_by(|a, b| a.id.cmp(&b.id));
    for e in ents {
        feed(&mut h, b"e:", e.id.as_bytes());
        feed(&mut h, b"ek:", e.kind.as_bytes());
        feed(&mut h, b"eck:", e.content_key.as_bytes());
        feed(&mut h, b"et:", e.title.as_bytes());
        feed(&mut h, b"es:", e.seed.as_bytes());
        feed(&mut h, b"el:", &e.line.to_le_bytes());
        let mut ls: BTreeMap<(&str, &str), &str> = BTreeMap::new();
        for l in &e.labels {
            ls.insert((l.label.as_str(), l.kind.as_str()), l.origin.as_str());
        }
        for ((lbl, k), orig) in ls {
            feed(&mut h, b"lbl:", lbl.as_bytes());
            feed(&mut h, b"lblk:", k.as_bytes());
            feed(&mut h, b"lblo:", orig.as_bytes());
        }
    }

    let mut edges: Vec<_> = manifest.edges.iter().collect();
    edges.sort_by(|a, b| (&a.src, &a.dst, &a.kind).cmp(&(&b.src, &b.dst, &b.kind)));
    for ed in edges {
        feed(&mut h, b"ed:", ed.src.as_bytes());
        feed(&mut h, b"edd:", ed.dst.as_bytes());
        feed(&mut h, b"edk:", ed.kind.as_bytes());
        feed(&mut h, b"ede:", ed.evidence.as_bytes());
    }

    let digest = h.finalize();
    let mut s = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Server-side defense-in-depth gate: blocks `#pasted` blocks/entities and
/// hub-global un-namespaced corpora (`work`, `concept`, `friction`).
fn is_forbidden_remote_entity(corpus: &str, id: &str) -> bool {
    matches!(corpus, "pasted" | "work" | "concept" | "friction")
        || is_pasted_id(id)
        || id.starts_with("work:")
        || id.starts_with("concept:")
        || id.starts_with("friction:")
}

fn rel_is_secret(rel: &str) -> bool {
    let base = rel.rsplit('/').next().unwrap_or(rel);
    !base.is_empty() && crate::files::is_secret(base)
}

fn entity_id_is_secret(id: &str) -> bool {
    let file_id = model::file_of(id);
    if let Some((_, rel)) = file_id.split_once(':') {
        rel_is_secret(rel)
    } else {
        false
    }
}

/// Server-side manifest-part gate (`M8` + `I8`): refuses secret-named files,
/// invalid project names, and forbidden `work:`/`concept:`/`friction:`/`#pasted`
/// prefixes in aliases and dangling rows.
fn validate_manifest_part(part: &Manifest) -> Result<()> {
    for f in &part.files {
        if rel_is_secret(&f.rel) || entity_id_is_secret(&f.entity_id) {
            bail!(
                "refused secret-named file in manifest ({:?}, {:?})",
                f.entity_id,
                f.rel
            );
        }
    }
    for e in &part.entities {
        if !e.project.is_empty() {
            crate::roots::check_project_name(&e.project)
                .with_context(|| format!("invalid wire entity project {:?}", e.project))?;
        }
        if rel_is_secret(&e.rel) || rel_is_secret(&e.path) || entity_id_is_secret(&e.id) {
            bail!(
                "refused secret-named entity in manifest ({:?}, {:?})",
                e.id,
                e.rel
            );
        }
    }
    for ed in &part.edges {
        if entity_id_is_secret(&ed.src) || entity_id_is_secret(&ed.dst) {
            bail!(
                "refused secret-named edge in manifest ({:?} -> {:?})",
                ed.src,
                ed.dst
            );
        }
    }
    for a in &part.aliases {
        if is_forbidden_remote_entity("", &a.old_id) || is_forbidden_remote_entity("", &a.new_id) {
            bail!(
                "refused forbidden prefix in remote alias ({:?} -> {:?})",
                a.old_id,
                a.new_id
            );
        }
        if entity_id_is_secret(&a.old_id) || entity_id_is_secret(&a.new_id) {
            bail!(
                "refused secret-named file in remote alias ({:?} -> {:?})",
                a.old_id,
                a.new_id
            );
        }
    }
    for d in &part.dangling {
        if is_forbidden_remote_entity("", &d.doc) {
            bail!(
                "refused forbidden prefix in remote dangling row ({:?})",
                d.doc
            );
        }
        if entity_id_is_secret(&d.doc) {
            bail!(
                "refused secret-named file in remote dangling row ({:?})",
                d.doc
            );
        }
    }
    Ok(())
}

/// Checks whether `staged_keys` already holds a complete chunk set for
/// `(ns_id, chunk_key)` (either a single-part `chunks:<ns_id>:<chunk_key>`
/// key or every part `0..total` of a split multi-part chunk entry).
fn has_complete_staged_chunks(staged_keys: &HashSet<String>, ns_id: &str, chunk_key: &str) -> bool {
    let exact = format!("chunks:{ns_id}:{chunk_key}");
    if staged_keys.contains(&exact) {
        return true;
    }
    let part0_prefix = format!("{exact}:p0/");
    for k in staged_keys {
        if let Some(rest) = k.strip_prefix(&part0_prefix)
            && let Ok(total) = rest.parse::<u32>()
            && total > 1
            && (1..total).all(|i| staged_keys.contains(&format!("{exact}:p{i}/{total}")))
        {
            return true;
        }
    }
    false
}

/// Validates and merges staged `WireChunkEntry` parts for a single `(ns_id, chunk_key)`.
/// Returns `None` if a multi-part chunk entry is missing any part.
fn assemble_staged_chunks(parts: &mut [WireChunkEntry]) -> Option<WireChunkEntry> {
    if parts.is_empty() {
        return None;
    }
    if let Some(single) = parts.iter().find(|p| p.total_parts <= 1) {
        return Some(single.clone());
    }
    let total = parts[0].total_parts;
    if total == 0 {
        return None;
    }
    let mut by_part: BTreeMap<u32, &WireChunkEntry> = BTreeMap::new();
    for p in parts.iter() {
        if p.total_parts == total && p.part < total {
            by_part.entry(p.part).or_insert(p);
        }
    }
    if by_part.len() != total as usize {
        return None;
    }
    let first = by_part.get(&0)?;
    let mut all_chunks = Vec::new();
    for i in 0..total {
        all_chunks.extend(by_part.get(&i)?.chunks.iter().cloned());
    }
    all_chunks.sort_by_key(|c| c.ord);
    all_chunks.dedup_by_key(|c| c.ord);
    Some(WireChunkEntry {
        entity_id: first.entity_id.clone(),
        content_key: first.content_key.clone(),
        chunk_key: first.chunk_key.clone(),
        corpus: first.corpus.clone(),
        chunks: all_chunks,
        part: 0,
        total_parts: 1,
    })
}
