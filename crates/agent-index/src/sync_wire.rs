//! Wire protocol framing, compression codecs, and local `<bus_dir>/data.sock`
//! dial helper for `index.sync/v1` (`PLAN.md §4.4C`, Phase 2b-2).
//!
//! Runs over `<bus_dir>/data.sock` (`capability: "index.sync/v1"`,
//! `mode: "reliable_stream"`, `framing: "len_u32"`, Priority `-10`).
//!
//! Frame layout on the stream:
//! `[frame_len: u32 LE][msg_type: u8][payload...]`
//! where `frame_len = 1 + payload.len()`.
//!
//! Compression codecs (`codec: u8`) for `0x05 BLOB_BATCH` payloads:
//! - `0`: raw (uncompressed)
//! - `1`: LZ4 (`lz4_flex` 0.10, size-prepended, strictly bounded)
//! - `2`: raw Deflate (`flate2` fast level, zip-bomb bounded)
//! - `3`: reserved for future `zstd` (rejected with a clear error until implemented)

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Data-plane capability name registered by `agent index watch` on `data.sock`.
pub const CAPABILITY_INDEX_SYNC_V1: &str = "index.sync/v1";

/// Version tag of the mandatory pre-wire edge hygiene & scrub pipeline.
pub const SCRUB_VERSION: &str = "edge-scrub-v1";

/// Target uncompressed packing size per `BLOB_BATCH` (`256 KiB`).
pub const TARGET_BATCH_BYTES: usize = 256 * 1024;

/// Maximum uncompressed payload allowed for a single `BLOB_BATCH` (large enough
/// to carry one `MAX_CONTENT = 1 MiB` file blob plus framing overhead).
pub const MAX_SINGLE_BATCH_UNCOMPRESSED: usize = 2 * 1024 * 1024;

/// Hard maximum byte length of a single wire frame (`4 MiB`).
pub const MAX_WIRE_FRAME: usize = 4 * 1024 * 1024;

/// Per-host staging cap in Postgres `UNLOGGED ingest_stage` (`512 MiB`).
pub const MAX_STAGE_BYTES_PER_HOST: usize = 512 * 1024 * 1024;

/// Maximum number of `MANIFEST` parts accepted for a single project/side commit.
pub const MAX_MANIFEST_PARTS: usize = 512;

/// Maximum cumulative wire bytes accepted across pending `MANIFEST` parts (`64 MiB`).
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;

/// Default edge push bandwidth cap (`4 MiB/s` = Wi-Fi / tailnet safe).
pub const DEFAULT_BANDWIDTH_CAP_BPS: u64 = 4 * 1024 * 1024;

/// Maximum pipelined `BLOB_BATCH` frames in flight awaiting `BATCH_ACK`.
pub const MAX_INFLIGHT_BATCHES: usize = 4;

/// Message type tags (`PLAN.md §4.4C`).
pub const MSG_HELLO: u8 = 0x01;
pub const MSG_HELLO_ACK: u8 = 0x02;
pub const MSG_MANIFEST: u8 = 0x03;
pub const MSG_WANT: u8 = 0x04;
pub const MSG_BLOB_BATCH: u8 = 0x05;
pub const MSG_BATCH_ACK: u8 = 0x06;
pub const MSG_PROJECT_COMMIT: u8 = 0x07;
pub const MSG_COMMIT_ACK: u8 = 0x08;
pub const MSG_ERROR: u8 = 0xFF;

/// Compression codec identifier carried in `BLOB_BATCH` headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Codec {
    Raw = 0,
    Lz4 = 1,
    Deflate = 2,
    ZstdReserved = 3,
}

impl Codec {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Deflate),
            3 => Ok(Self::ZstdReserved),
            other => bail!("unknown index.sync/v1 compression codec {other}"),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut s = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Generates an RFC 9562 UUIDv7 string (48-bit Unix ms timestamp + cryptographic
/// random payload) without requiring extra `uuid` crate features.
pub fn new_sync_id() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut bytes = *uuid::Uuid::new_v4().as_bytes();
    bytes[0] = ((ms >> 40) & 0xff) as u8;
    bytes[1] = ((ms >> 32) & 0xff) as u8;
    bytes[2] = ((ms >> 24) & 0xff) as u8;
    bytes[3] = ((ms >> 16) & 0xff) as u8;
    bytes[4] = ((ms >> 8) & 0xff) as u8;
    bytes[5] = (ms & 0xff) as u8;
    // Version 7 (0111) and RFC 4122/9562 variant (10).
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

/// Compresses `raw` with `preferred`, falling back to `Codec::Raw` if
/// compression doesn't shrink the payload.
pub fn compress_payload(raw: &[u8], preferred: Codec) -> Result<(Codec, Vec<u8>)> {
    if raw.is_empty() || preferred == Codec::Raw {
        return Ok((Codec::Raw, raw.to_vec()));
    }
    let compressed = match preferred {
        Codec::Raw => return Ok((Codec::Raw, raw.to_vec())),
        Codec::Lz4 => lz4_flex::block::compress_prepend_size(raw),
        Codec::Deflate => {
            let mut enc = DeflateEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(raw)?;
            enc.finish()?
        }
        Codec::ZstdReserved => bail!("codec 3 (zstd) is reserved and not enabled in this build"),
    };
    if compressed.len() >= raw.len() {
        Ok((Codec::Raw, raw.to_vec()))
    } else {
        Ok((preferred, compressed))
    }
}

/// Decompresses `data` according to `codec`, strictly bounding output to
/// `max_bytes` to prevent zip-bombs or corrupt size prefixes from OOMing the hub.
pub fn decompress_payload(codec: u8, data: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
    match Codec::from_u8(codec)? {
        Codec::Raw => {
            if data.len() > max_bytes {
                bail!("raw payload {} bytes exceeds limit {max_bytes}", data.len());
            }
            Ok(data.to_vec())
        }
        Codec::Lz4 => {
            if data.len() < 4 {
                bail!("truncated lz4 payload (missing 4-byte uncompressed length)");
            }
            let declared = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
            if declared > max_bytes {
                bail!("lz4 declared size {declared} exceeds limit {max_bytes}");
            }
            lz4_flex::block::decompress(&data[4..], declared)
                .map_err(|e| anyhow!("lz4 decompress failed: {e}"))
        }
        Codec::Deflate => {
            let mut dec = DeflateDecoder::new(data).take(max_bytes as u64 + 1);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .context("deflate decompress failed")?;
            if out.len() > max_bytes {
                bail!("deflate output exceeds limit {max_bytes}");
            }
            Ok(out)
        }
        Codec::ZstdReserved => {
            bail!("codec 3 (zstd) is reserved and not supported by this build")
        }
    }
}

// ---------------------------------------------------------------------------
// Wire message structs (`0x01..=0x08`, `0xFF`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WireRoot {
    pub id: String,
    pub path: String,
    pub depth: String,
    #[serde(default)]
    pub added_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WireProjectSummary {
    /// Raw display project name on the edge (hub namespaces as `<origin>/<name>`).
    pub name: String,
    pub path: String,
    #[serde(default)]
    pub root: String,
    #[serde(default)]
    pub explicit: bool,
    #[serde(default)]
    pub depth: String,
    #[serde(default)]
    pub is_git: bool,
    #[serde(default)]
    pub identity: String,
    #[serde(default)]
    pub remote: String,
    #[serde(default)]
    pub branch: String,
    #[serde(default)]
    pub head_commit: String,
    #[serde(default)]
    pub crawled_commit: String,
    #[serde(default)]
    pub crawled_at: String,
    #[serde(default)]
    pub crawled_depth: String,
    /// Bottom-up SHA-256 digest of the project's crawled state for 1-RTT merkle short-circuit.
    pub tree_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Hello {
    pub sync_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_sync_id: Option<String>,
    pub scrub_version: String,
    #[serde(default)]
    pub roots: Vec<WireRoot>,
    #[serde(default)]
    pub projects: Vec<WireProjectSummary>,
    #[serde(default)]
    pub memory_digest: String,
    #[serde(default)]
    pub session_digest: String,
    /// When true, this session is a read-only `--dry-run` preview: the hub
    /// answers `HELLO_ACK` and per-project/side `WANT` without mutating state
    /// and releases each manifest immediately after sending `WANT`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct HelloAck {
    pub accepted: bool,
    /// True when `resume_sync_id == sync_state.last_committed_sync_id` (1-RTT recovery).
    #[serde(default)]
    pub already_committed: bool,
    /// True when `resume_sync_id` still has live staged batches in `UNLOGGED ingest_stage`.
    /// False if `ingest_stage` was cleared (e.g. Postgres restart) or no batches were staged.
    #[serde(default)]
    pub resume_accepted: bool,
    /// Batch sequence numbers already present in `ingest_stage` for `resume_sync_id`.
    #[serde(default)]
    pub acked_batches: Vec<u32>,
    /// Raw project names whose `tree_digest` already matches hub's stored value (skip completely).
    #[serde(default)]
    pub unchanged_projects: Vec<String>,
    #[serde(default)]
    pub unchanged_memory: bool,
    #[serde(default)]
    pub unchanged_sessions: bool,
    /// Previously indexed raw project names on hub no longer present in `HELLO.projects`.
    #[serde(default)]
    pub removed_projects: Vec<String>,
    pub max_batch_bytes: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ManifestFile {
    pub rel: String,
    /// Raw entity id (`<project>:<rel>`) before hub namespacing.
    pub entity_id: String,
    pub content_key: String,
    pub size: i64,
    #[serde(default)]
    pub mtime: i64,
    #[serde(default)]
    pub lang: String,
    #[serde(default)]
    pub file_kind: String,
    #[serde(default)]
    pub untracked: bool,
    #[serde(default)]
    pub no_content: String,
    /// Whether this file has readable non-binary bytes (`<= MAX_CONTENT`) eligible for `blobs`.
    #[serde(default)]
    pub has_blob: bool,
    /// Whether this file should have text chunks on the hub.
    #[serde(default)]
    pub wants_chunks: bool,
    /// Lowercase hex SHA-256 of the edge's actual working-tree bytes (guards
    /// cross-host donor dedup against autocrlf/LFS/smudge mismatches on the
    /// same git `content_key`).
    #[serde(default)]
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct WireLabel {
    pub label: String,
    pub norm: String,
    pub compact: String,
    pub kind: String,
    pub origin: String,
    pub weight: f64,
    #[serde(default)]
    pub evidence: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct WireEntity {
    pub id: String,
    pub corpus: String,
    pub kind: String,
    pub project: String,
    #[serde(default)]
    pub parent: String,
    #[serde(default)]
    pub rel: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub file_kind: String,
    #[serde(default)]
    pub lang: String,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub lines: i64,
    #[serde(default)]
    pub line: i64,
    #[serde(default)]
    pub content_key: String,
    #[serde(default)]
    pub mtime: i64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub signature: String,
    #[serde(default)]
    pub untracked: bool,
    #[serde(default)]
    pub no_content: String,
    #[serde(default)]
    pub importance: f64,
    #[serde(default)]
    pub seed: String,
    #[serde(default)]
    pub labels: Vec<WireLabel>,
    /// True for side notes (memory/session) whose chunks will be shipped in `BLOB_BATCH`.
    #[serde(default)]
    pub wants_chunks: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct WireEdge {
    pub src: String,
    pub dst: String,
    pub kind: String,
    pub weight: f64,
    pub origin: String,
    #[serde(default)]
    pub evidence: String,
    #[serde(default)]
    pub src_key: String,
    #[serde(default)]
    pub dst_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WireAlias {
    pub old_id: String,
    pub new_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct WireDangling {
    pub doc: String,
    pub reference: String,
    pub line: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Manifest {
    pub sync_id: String,
    /// Raw project name (`""` for edge side corpora: memory/sessions).
    pub project: String,
    pub tree_digest: String,
    #[serde(default)]
    pub part: u32,
    #[serde(default = "default_true")]
    pub final_part: bool,
    #[serde(default)]
    pub files: Vec<ManifestFile>,
    #[serde(default)]
    pub entities: Vec<WireEntity>,
    #[serde(default)]
    pub edges: Vec<WireEdge>,
    #[serde(default)]
    pub aliases: Vec<WireAlias>,
    #[serde(default)]
    pub dangling: Vec<WireDangling>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct Want {
    pub project: String,
    /// `content_key`s not already present in fleet `blobs` or `ingest_stage`.
    #[serde(default)]
    pub want_blobs: Vec<String>,
    /// Raw `entity_id`s needing chunks (no fleet donor chunks and not already staged).
    #[serde(default)]
    pub want_chunks: Vec<String>,
    /// Count of files/blobs satisfied by fleet-wide cross-host donors without wire transfer.
    #[serde(default)]
    pub donor_hits: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct WireChunk {
    pub ord: i32,
    pub line_start: i32,
    pub line_end: i32,
    #[serde(default)]
    pub heading: String,
    pub text: String,
    #[serde(default)]
    pub meta: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct WireChunkEntry {
    /// Raw entity id before hub namespacing.
    pub entity_id: String,
    pub content_key: String,
    pub chunk_key: String,
    pub corpus: String,
    pub chunks: Vec<WireChunk>,
    /// Zero-based part index when a large entity's chunks are split across batches.
    #[serde(default)]
    pub part: u32,
    /// Total parts for this entity (`0` or `1` = single unsplit entry).
    #[serde(default)]
    pub total_parts: u32,
}

/// One item inside a `0x05 BLOB_BATCH` payload.
#[derive(Debug, Clone, PartialEq)]
pub enum BatchItem {
    Blob {
        content_key: String,
        sha256: String,
        bytes: Vec<u8>,
    },
    Chunks(WireChunkEntry),
}

impl BatchItem {
    /// Logical staging key (paired with `(origin_host, sync_id, batch_seq)` in `ingest_stage`).
    ///
    /// Chunk items include `chunk_key` (and part suffix when split across batches) so a
    /// file edited between an interrupted stage and resume can never match stale v1 chunks.
    pub fn stage_key(&self, origin_host: &str) -> String {
        match self {
            BatchItem::Blob { content_key, .. } => format!("blob:{content_key}"),
            BatchItem::Chunks(c) => {
                let ns_id = crate::model::namespaced_entity_id(origin_host, &c.entity_id);
                if c.total_parts > 1 {
                    format!(
                        "chunks:{ns_id}:{}:p{}/{}",
                        c.chunk_key, c.part, c.total_parts
                    )
                } else {
                    format!("chunks:{ns_id}:{}", c.chunk_key)
                }
            }
        }
    }

    /// Approximate uncompressed size in bytes (for 256 KiB batch packing).
    pub fn approx_bytes(&self) -> usize {
        match self {
            BatchItem::Blob {
                content_key, bytes, ..
            } => 16 + content_key.len() + 64 + bytes.len(),
            BatchItem::Chunks(c) => {
                64 + c.entity_id.len()
                    + c.chunks
                        .iter()
                        .map(|ch| 32 + ch.heading.len() + ch.text.len())
                        .sum::<usize>()
            }
        }
    }
}

/// Binary encoding of `Vec<BatchItem>` (avoids JSON integer-array bloat for raw bytes).
pub fn encode_batch_items(items: &[BatchItem]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(items.iter().map(BatchItem::approx_bytes).sum::<usize>() + 16);
    let count = u32::try_from(items.len()).context("too many items in batch")?;
    out.extend_from_slice(&count.to_le_bytes());
    for item in items {
        match item {
            BatchItem::Blob {
                content_key,
                sha256,
                bytes,
            } => {
                out.push(1);
                let kl = u16::try_from(content_key.len()).context("content_key too long")?;
                let sl = u16::try_from(sha256.len()).context("sha256 too long")?;
                let bl = u32::try_from(bytes.len()).context("blob too large")?;
                out.extend_from_slice(&kl.to_le_bytes());
                out.extend_from_slice(content_key.as_bytes());
                out.extend_from_slice(&sl.to_le_bytes());
                out.extend_from_slice(sha256.as_bytes());
                out.extend_from_slice(&bl.to_le_bytes());
                out.extend_from_slice(bytes);
            }
            BatchItem::Chunks(entry) => {
                out.push(2);
                let json = serde_json::to_vec(entry)?;
                let jl = u32::try_from(json.len()).context("chunks entry too large")?;
                out.extend_from_slice(&jl.to_le_bytes());
                out.extend_from_slice(&json);
            }
        }
    }
    Ok(out)
}

/// Decodes binary-encoded `Vec<BatchItem>` produced by [`encode_batch_items`].
pub fn decode_batch_items(raw: &[u8]) -> Result<Vec<BatchItem>> {
    fn take<'a>(cur: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
        if cur.len() < n {
            bail!("truncated batch item payload");
        }
        let (head, tail) = cur.split_at(n);
        *cur = tail;
        Ok(head)
    }
    fn take_u16(cur: &mut &[u8]) -> Result<usize> {
        let b = take(cur, 2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]) as usize)
    }
    fn take_u32(cur: &mut &[u8]) -> Result<usize> {
        let b = take(cur, 4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
    }
    let mut cur = raw;
    let count = take_u32(&mut cur)?;
    let mut items = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let kind = take(&mut cur, 1)?[0];
        match kind {
            1 => {
                let kl = take_u16(&mut cur)?;
                let key = std::str::from_utf8(take(&mut cur, kl)?)
                    .context("blob key not UTF-8")?
                    .to_string();
                let sl = take_u16(&mut cur)?;
                let sha = std::str::from_utf8(take(&mut cur, sl)?)
                    .context("blob sha256 not UTF-8")?
                    .to_string();
                let bl = take_u32(&mut cur)?;
                let bytes = take(&mut cur, bl)?.to_vec();
                items.push(BatchItem::Blob {
                    content_key: key,
                    sha256: sha,
                    bytes,
                });
            }
            2 => {
                let jl = take_u32(&mut cur)?;
                let json = take(&mut cur, jl)?;
                let entry: WireChunkEntry =
                    serde_json::from_slice(json).context("decoding chunks batch item")?;
                items.push(BatchItem::Chunks(entry));
            }
            other => bail!("unknown batch item kind {other}"),
        }
    }
    if !cur.is_empty() {
        bail!("{} trailing bytes in batch item payload", cur.len());
    }
    Ok(items)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlobBatchHeader {
    pub sync_id: String,
    pub project: String,
    pub batch_seq: u32,
    pub codec: u8,
    pub uncompressed_len: u32,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobBatch {
    pub header: BlobBatchHeader,
    pub compressed: Vec<u8>,
}

impl BlobBatch {
    /// Packs `items` into a `BlobBatch`, compressing with `preferred`.
    pub fn pack(
        sync_id: &str,
        project: &str,
        batch_seq: u32,
        items: &[BatchItem],
        preferred: Codec,
    ) -> Result<Self> {
        let raw = encode_batch_items(items)?;
        if raw.len() > MAX_SINGLE_BATCH_UNCOMPRESSED {
            bail!(
                "batch uncompressed size {} exceeds max {MAX_SINGLE_BATCH_UNCOMPRESSED}",
                raw.len()
            );
        }
        let sha256 = sha256_hex(&raw);
        let (codec, compressed) = compress_payload(&raw, preferred)?;
        Ok(Self {
            header: BlobBatchHeader {
                sync_id: sync_id.to_string(),
                project: project.to_string(),
                batch_seq,
                codec: codec.as_u8(),
                uncompressed_len: raw.len() as u32,
                sha256,
            },
            compressed,
        })
    }

    /// Decompresses, checks `uncompressed_len` + `sha256`, and decodes items.
    pub fn unpack(&self) -> Result<Vec<BatchItem>> {
        let declared = self.header.uncompressed_len as usize;
        if declared > MAX_SINGLE_BATCH_UNCOMPRESSED {
            bail!(
                "batch declared uncompressed_len {declared} exceeds max {MAX_SINGLE_BATCH_UNCOMPRESSED}"
            );
        }
        let raw = decompress_payload(
            self.header.codec,
            &self.compressed,
            MAX_SINGLE_BATCH_UNCOMPRESSED,
        )?;
        if raw.len() != declared {
            bail!(
                "batch uncompressed length mismatch: header={declared}, actual={}",
                raw.len()
            );
        }
        let actual_sha = sha256_hex(&raw);
        if actual_sha != self.header.sha256 {
            bail!(
                "batch sha256 mismatch: header={}, actual={actual_sha}",
                self.header.sha256
            );
        }
        decode_batch_items(&raw)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct BatchAck {
    pub sync_id: String,
    pub project: String,
    pub batch_seq: u32,
    pub staged_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ProjectCommit {
    pub sync_id: String,
    /// Raw project name (`""` for side-corpus / final prune-only commit).
    pub project: String,
    pub tree_digest: String,
    /// True on the last commit of a sync session: updates `sync_state` and
    /// cleans remaining `ingest_stage` rows for `(origin_host, sync_id)`.
    #[serde(default = "default_true")]
    pub is_final: bool,
    /// True on a full-host sync's final commit: prunes remote projects/roots
    /// of `origin_host` absent from `HELLO`. False on single-`--project` pushes.
    #[serde(default)]
    pub prune_missing: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CommitAck {
    pub sync_id: String,
    pub project: String,
    pub entities_written: usize,
    pub entities_deleted: usize,
    pub chunks_written: usize,
    pub blobs_written: usize,
    pub donor_reused: usize,
    pub queued_for_embed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct SyncError {
    pub code: String,
    pub message: String,
}

/// Typed `index.sync/v1` protocol message.
#[derive(Debug, Clone, PartialEq)]
pub enum SyncMsg {
    Hello(Hello),
    HelloAck(HelloAck),
    Manifest(Manifest),
    Want(Want),
    BlobBatch(BlobBatch),
    BatchAck(BatchAck),
    ProjectCommit(ProjectCommit),
    CommitAck(CommitAck),
    Error(SyncError),
}

/// Writes one `len_u32`-framed `index.sync/v1` message, returning total wire
/// bytes written (including the 4-byte length prefix and 1-byte type tag).
pub fn write_msg<W: Write>(w: &mut W, msg: &SyncMsg) -> Result<usize> {
    let (tag, payload): (u8, Vec<u8>) = match msg {
        SyncMsg::Hello(m) => (MSG_HELLO, serde_json::to_vec(m)?),
        SyncMsg::HelloAck(m) => (MSG_HELLO_ACK, serde_json::to_vec(m)?),
        SyncMsg::Manifest(m) => (MSG_MANIFEST, serde_json::to_vec(m)?),
        SyncMsg::Want(m) => (MSG_WANT, serde_json::to_vec(m)?),
        SyncMsg::BlobBatch(b) => {
            let hdr = serde_json::to_vec(&b.header)?;
            let mut buf = Vec::with_capacity(4 + hdr.len() + b.compressed.len());
            buf.extend_from_slice(&(hdr.len() as u32).to_le_bytes());
            buf.extend_from_slice(&hdr);
            buf.extend_from_slice(&b.compressed);
            (MSG_BLOB_BATCH, buf)
        }
        SyncMsg::BatchAck(m) => (MSG_BATCH_ACK, serde_json::to_vec(m)?),
        SyncMsg::ProjectCommit(m) => (MSG_PROJECT_COMMIT, serde_json::to_vec(m)?),
        SyncMsg::CommitAck(m) => (MSG_COMMIT_ACK, serde_json::to_vec(m)?),
        SyncMsg::Error(m) => (MSG_ERROR, serde_json::to_vec(m)?),
    };
    let frame_len = 1 + payload.len();
    if frame_len > MAX_WIRE_FRAME {
        bail!("index.sync/v1 frame {frame_len} bytes exceeds max {MAX_WIRE_FRAME}");
    }
    w.write_all(&(frame_len as u32).to_le_bytes())?;
    w.write_all(&[tag])?;
    w.write_all(&payload)?;
    w.flush()?;
    Ok(4 + frame_len)
}

/// Reads one `len_u32`-framed `index.sync/v1` message. Returns `Ok(None)` on
/// clean EOF at a frame boundary.
pub fn read_msg<R: Read>(r: &mut R) -> Result<Option<SyncMsg>> {
    Ok(read_msg_with_len(r)?.map(|(msg, _)| msg))
}

/// Reads one `len_u32`-framed `index.sync/v1` message along with its total wire
/// frame size (`4 + frame_len`). Returns `Ok(None)` on clean EOF at a frame boundary.
pub fn read_msg_with_len<R: Read>(r: &mut R) -> Result<Option<(SyncMsg, usize)>> {
    let mut len_buf = [0u8; 4];
    if !read_exact_or_eof(r, &mut len_buf)? {
        return Ok(None);
    }
    let frame_len = u32::from_le_bytes(len_buf) as usize;
    if frame_len == 0 || frame_len > MAX_WIRE_FRAME {
        bail!("invalid index.sync/v1 frame length {frame_len}");
    }
    let mut body = vec![0u8; frame_len];
    r.read_exact(&mut body)
        .context("truncated index.sync/v1 frame body")?;
    let tag = body[0];
    let payload = &body[1..];
    let msg = match tag {
        MSG_HELLO => SyncMsg::Hello(serde_json::from_slice(payload)?),
        MSG_HELLO_ACK => SyncMsg::HelloAck(serde_json::from_slice(payload)?),
        MSG_MANIFEST => SyncMsg::Manifest(serde_json::from_slice(payload)?),
        MSG_WANT => SyncMsg::Want(serde_json::from_slice(payload)?),
        MSG_BLOB_BATCH => {
            if payload.len() < 4 {
                bail!("truncated BLOB_BATCH header length");
            }
            let hdr_len =
                u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
            if 4 + hdr_len > payload.len() {
                bail!("truncated BLOB_BATCH header ({hdr_len} bytes)");
            }
            let header: BlobBatchHeader = serde_json::from_slice(&payload[4..4 + hdr_len])?;
            let compressed = payload[4 + hdr_len..].to_vec();
            SyncMsg::BlobBatch(BlobBatch { header, compressed })
        }
        MSG_BATCH_ACK => SyncMsg::BatchAck(serde_json::from_slice(payload)?),
        MSG_PROJECT_COMMIT => SyncMsg::ProjectCommit(serde_json::from_slice(payload)?),
        MSG_COMMIT_ACK => SyncMsg::CommitAck(serde_json::from_slice(payload)?),
        MSG_ERROR => SyncMsg::Error(serde_json::from_slice(payload)?),
        other => bail!("unknown index.sync/v1 message type 0x{other:02x}"),
    };
    Ok(Some((msg, 4 + frame_len)))
}

fn read_exact_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<bool> {
    let mut off = 0;
    while off < buf.len() {
        match r.read(&mut buf[off..]) {
            Ok(0) if off == 0 => return Ok(false),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF mid-frame length",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

// ---------------------------------------------------------------------------
// Blocking `<bus_dir>/data.sock` dial helper (Tokio-free, in-place upgrade)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct DataSockReply {
    ok: bool,
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

/// Opens a `reliable_stream` (`framing: "len_u32"`) channel for
/// [`CAPABILITY_INDEX_SYNC_V1`] to `hub_host` over `<bus_dir>/data.sock`.
///
/// Uses the in-place upgrade path of `data.sock` (`paired_control: false`,
/// zero `SCM_RIGHTS` required on the caller side) and stays 100% Tokio-free.
pub fn open_data_sock_sync_channel(
    data_sock: &Path,
    hub_host: &str,
    bandwidth_cap_bps: Option<u64>,
    timeout: Duration,
) -> Result<UnixStream> {
    let mut stream = UnixStream::connect(data_sock).with_context(|| {
        format!(
            "connecting to {} (is `agent bus run` / `agent-busd` running with data plane enabled?)",
            data_sock.display()
        )
    })?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;

    let req = serde_json::json!({
        "op": "open",
        "host": hub_host,
        "capability": CAPABILITY_INDEX_SYNC_V1,
        "mode": "reliable_stream",
        "paired_control": false,
        "framing": "len_u32",
        "max_bandwidth_bps": bandwidth_cap_bps.filter(|&b| b > 0).map(|b| b.saturating_mul(8)),
    });
    let mut line = serde_json::to_vec(&req)?;
    line.push(b'\n');
    stream
        .write_all(&line)
        .context("writing data.sock open request")?;
    stream.flush()?;

    // Read the 1-line JSON reply byte-by-byte so zero pipelined stream bytes are consumed.
    let mut reply_buf = Vec::with_capacity(256);
    let mut byte = [0u8; 1];
    loop {
        match stream.read(&mut byte) {
            Ok(0) => bail!("data.sock closed before open reply"),
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                if reply_buf.len() >= 4096 {
                    bail!("data.sock open reply exceeded 4096 bytes");
                }
                reply_buf.push(byte[0]);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e).context("reading data.sock open reply"),
        }
    }
    let reply: DataSockReply =
        serde_json::from_slice(&reply_buf).context("parsing data.sock open reply")?;
    if !reply.ok {
        bail!(
            "opening {CAPABILITY_INDEX_SYNC_V1} to {hub_host} failed ({}): {}",
            reply.code,
            reply.message
        );
    }
    Ok(stream)
}

// ---------------------------------------------------------------------------
// Token-bucket bandwidth pacer for edge push streaming
// ---------------------------------------------------------------------------

/// Byte-rate pacer for edge push (`bytes_per_sec == 0` disables pacing).
#[derive(Debug, Clone)]
pub struct BandwidthPacer {
    bytes_per_sec: u64,
    burst_bytes: f64,
    tokens: f64,
    last: Instant,
}

impl BandwidthPacer {
    pub fn new(bytes_per_sec: u64) -> Self {
        Self::new_at(bytes_per_sec, Instant::now())
    }

    pub fn new_at(bytes_per_sec: u64, now: Instant) -> Self {
        let burst = if bytes_per_sec == 0 {
            0.0
        } else {
            // Allow at least one 256 KiB batch burst, capped at 0.5 s of cap or 256 KiB.
            ((bytes_per_sec as f64) * 0.25).max(TARGET_BATCH_BYTES as f64)
        };
        Self {
            bytes_per_sec,
            burst_bytes: burst,
            tokens: burst,
            last: now,
        }
    }

    /// Computes how long the caller must wait before sending `bytes` at `now`
    /// (zero if within budget or uncapped) and advances the bucket state.
    pub fn consume_at(&mut self, bytes: usize, now: Instant) -> Duration {
        if self.bytes_per_sec == 0 || bytes == 0 {
            return Duration::ZERO;
        }
        let dt = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + dt * self.bytes_per_sec as f64).min(self.burst_bytes);
        self.last = now;
        let cost = bytes as f64;
        if self.tokens >= cost {
            self.tokens -= cost;
            Duration::ZERO
        } else {
            let deficit = cost - self.tokens;
            self.tokens = 0.0;
            let wait_secs = deficit / (self.bytes_per_sec as f64);
            Duration::from_secs_f64(wait_secs)
        }
    }

    /// Consumes `bytes` and sleeps if needed to honor `bytes_per_sec`.
    pub fn pace(&mut self, bytes: usize) {
        let wait = self.consume_at(bytes, Instant::now());
        if !wait.is_zero() {
            std::thread::sleep(wait);
            self.last = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_roundtrip_and_bounds() {
        let sample = "fn verify_token(x: &str) -> bool { x.len() > 8 }\n".repeat(400);
        let raw = sample.as_bytes();
        for codec in [Codec::Raw, Codec::Lz4, Codec::Deflate] {
            let (used, comp) = compress_payload(raw, codec).unwrap();
            if codec != Codec::Raw {
                assert_eq!(used, codec);
                assert!(comp.len() < raw.len());
            }
            let dec = decompress_payload(used.as_u8(), &comp, raw.len() + 16).unwrap();
            assert_eq!(dec, raw);
        }
        // Reserved zstd codec (3) is explicitly refused.
        assert!(compress_payload(raw, Codec::ZstdReserved).is_err());
        assert!(decompress_payload(3, raw, 1024 * 1024).is_err());
        // Zip-bomb / declared-size bound enforced for both LZ4 and Deflate.
        let (_, lz4_comp) = compress_payload(raw, Codec::Lz4).unwrap();
        assert!(decompress_payload(Codec::Lz4.as_u8(), &lz4_comp, 100).is_err());
        let (_, def_comp) = compress_payload(raw, Codec::Deflate).unwrap();
        assert!(decompress_payload(Codec::Deflate.as_u8(), &def_comp, 100).is_err());
    }

    #[test]
    fn batch_pack_unpack_and_wire_framing() {
        let items = vec![
            BatchItem::Blob {
                content_key: "abc123".into(),
                sha256: sha256_hex(b"hello world"),
                bytes: b"hello world".to_vec(),
            },
            BatchItem::Chunks(WireChunkEntry {
                entity_id: "alpha:src/lib.rs".into(),
                content_key: "abc123".into(),
                chunk_key: "abc123|m1".into(),
                corpus: "code".into(),
                chunks: vec![WireChunk {
                    ord: 0,
                    line_start: 1,
                    line_end: 3,
                    heading: String::new(),
                    text: "pub fn hi() {}".into(),
                    meta: serde_json::json!({"corpus": "code"}),
                }],
                part: 0,
                total_parts: 1,
            }),
        ];
        let batch = BlobBatch::pack("s1", "alpha", 0, &items, Codec::Lz4).unwrap();
        let mut wire = Vec::new();
        write_msg(&mut wire, &SyncMsg::BlobBatch(batch.clone())).unwrap();
        let mut rd = wire.as_slice();
        let decoded = read_msg(&mut rd).unwrap().unwrap();
        assert_eq!(decoded, SyncMsg::BlobBatch(batch.clone()));
        assert_eq!(batch.unpack().unwrap(), items);
        assert!(read_msg(&mut rd).unwrap().is_none());
    }

    #[test]
    fn uuidv7_format_and_pacer_math() {
        let id = new_sync_id();
        let parsed = uuid::Uuid::parse_str(&id).unwrap();
        assert_eq!(parsed.get_version_num(), 7);
        let t0 = Instant::now();
        let mut p = BandwidthPacer::new_at(1_000_000, t0);
        // First 256 KiB fits in burst -> zero wait.
        assert_eq!(p.consume_at(256 * 1024, t0), Duration::ZERO);
        // Another 256 KiB immediately requires ~262 ms wait.
        let w = p.consume_at(256 * 1024, t0);
        assert!(w >= Duration::from_millis(250) && w <= Duration::from_millis(280));
        // Uncapped pacer never waits.
        let mut uncapped = BandwidthPacer::new_at(0, t0);
        assert_eq!(uncapped.consume_at(10_000_000, t0), Duration::ZERO);
    }
}
