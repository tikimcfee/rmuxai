//! Wire conversions between [`agent_practice::snapshot`] types and
//! [`agent_bus`] `OP_PRACTICE` payloads (base64-encoded file bytes with hard
//! size bounds).

use std::collections::BTreeMap;

use agent_bus::{MAX_PRACTICE_BUNDLE_BYTES, PracticeBundle, PracticeMeta};
use agent_practice::snapshot::{SnapshotBundle, SnapshotMeta};
use anyhow::{Context, Result, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

/// Converts local [`SnapshotMeta`] into wire [`PracticeMeta`].
pub fn practice_meta_from_snapshot(m: &SnapshotMeta) -> PracticeMeta {
    PracticeMeta {
        schema_version: m.schema_version,
        store_id: m.store_id.clone(),
        practice_ver: m.practice_ver,
        content_sha256: m.content_sha256.clone(),
        git_rev: m.git_rev.clone(),
        published_at: m.published_at.clone(),
        file_count: m.file_count,
        total_bytes: m.total_bytes,
    }
}

/// Converts wire [`PracticeMeta`] into local [`SnapshotMeta`].
pub fn snapshot_meta_from_wire(m: &PracticeMeta) -> SnapshotMeta {
    SnapshotMeta {
        schema_version: m.schema_version,
        store_id: m.store_id.clone(),
        practice_ver: m.practice_ver,
        content_sha256: m.content_sha256.clone(),
        git_rev: m.git_rev.clone(),
        published_at: m.published_at.clone(),
        file_count: m.file_count,
        total_bytes: m.total_bytes,
    }
}

/// Encodes a local [`SnapshotBundle`] into a wire [`PracticeBundle`], enforcing
/// [`MAX_PRACTICE_BUNDLE_BYTES`].
pub fn practice_bundle_from_snapshot(bundle: &SnapshotBundle) -> Result<PracticeBundle> {
    let mut total = 0usize;
    let mut files = BTreeMap::new();
    for (rel, bytes) in &bundle.files {
        total = total.saturating_add(bytes.len());
        if total > MAX_PRACTICE_BUNDLE_BYTES {
            bail!("practice snapshot exceeds {MAX_PRACTICE_BUNDLE_BYTES} B wire limit ({total} B)");
        }
        files.insert(rel.clone(), BASE64.encode(bytes));
    }
    Ok(PracticeBundle {
        meta: practice_meta_from_snapshot(&bundle.meta),
        files,
    })
}

/// Decodes a wire [`PracticeBundle`] back into a [`SnapshotBundle`], enforcing
/// [`MAX_PRACTICE_BUNDLE_BYTES`] and verifying metadata counts before handing
/// it to [`agent_practice::snapshot::install_bundle`].
pub fn snapshot_bundle_from_wire(wire: &PracticeBundle) -> Result<SnapshotBundle> {
    let mut total = 0usize;
    let mut files = BTreeMap::new();
    for (rel, b64) in &wire.files {
        // Bound encoded size before allocating/decoding (base64 expands 3 B -> 4 B).
        let max_remaining_decoded = MAX_PRACTICE_BUNDLE_BYTES.saturating_sub(total);
        let max_b64_len = max_remaining_decoded.div_ceil(3).saturating_mul(4);
        if b64.len() > max_b64_len {
            bail!(
                "incoming practice bundle exceeds {MAX_PRACTICE_BUNDLE_BYTES} B wire limit (file {rel:?} encoded {} B)",
                b64.len()
            );
        }
        let bytes = BASE64
            .decode(b64.as_bytes())
            .with_context(|| format!("decoding base64 payload for practice file {rel:?}"))?;
        total = total.saturating_add(bytes.len());
        if total > MAX_PRACTICE_BUNDLE_BYTES {
            bail!(
                "incoming practice bundle exceeds {MAX_PRACTICE_BUNDLE_BYTES} B wire limit ({total} B)"
            );
        }
        files.insert(rel.clone(), bytes);
    }
    if wire.meta.file_count != files.len() {
        bail!(
            "incoming practice bundle file_count mismatch: meta says {}, got {}",
            wire.meta.file_count,
            files.len()
        );
    }
    if wire.meta.total_bytes != total {
        bail!(
            "incoming practice bundle total_bytes mismatch: meta says {}, got {total}",
            wire.meta.total_bytes
        );
    }
    Ok(SnapshotBundle {
        meta: snapshot_meta_from_wire(&wire.meta),
        files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta(file_count: usize, total_bytes: usize) -> SnapshotMeta {
        SnapshotMeta {
            schema_version: 1,
            store_id: "wire-test".into(),
            practice_ver: 1,
            content_sha256: "a".repeat(64),
            git_rev: String::new(),
            published_at: "2026-12-08T00:00:00Z".into(),
            file_count,
            total_bytes,
        }
    }

    #[test]
    fn wire_bundle_round_trip_and_bounds() {
        let mut files = BTreeMap::new();
        files.insert("practice.toml".into(), b"schema_version = 1\n".to_vec());
        let snap = SnapshotBundle {
            meta: sample_meta(1, 19),
            files,
        };
        let wire = practice_bundle_from_snapshot(&snap).unwrap();
        let back = snapshot_bundle_from_wire(&wire).unwrap();
        assert_eq!(back.meta, snap.meta);
        assert_eq!(back.files, snap.files);

        // Wrong file_count rejected.
        let mut bad_count = wire.clone();
        bad_count.meta.file_count = 2;
        assert!(snapshot_bundle_from_wire(&bad_count).is_err());

        // Wrong total_bytes rejected.
        let mut bad_bytes = wire.clone();
        bad_bytes.meta.total_bytes = 99;
        assert!(snapshot_bundle_from_wire(&bad_bytes).is_err());

        // Oversized base64 rejected prior to full decode.
        let mut huge = wire;
        huge.files
            .insert("huge.bin".into(), "A".repeat(MAX_PRACTICE_BUNDLE_BYTES * 2));
        let err = snapshot_bundle_from_wire(&huge).unwrap_err();
        assert!(format!("{err:#}").contains("wire limit"));
    }
}
