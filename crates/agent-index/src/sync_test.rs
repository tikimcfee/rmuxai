//! Comprehensive hermetic non-sleep tests for Phase 2b (`index.sync/v1`,
//! Migration 5, `B4` tidy/rebuild safeguard, remote disk-read guards, pre-wire
//! edge hygiene, cross-host donor dedup, resumable staging, and multi-host
//! `--origin` / `--under` search & dedup).
//!
//! Pure tests always run; Postgres tests run against throwaway schemas dropped
//! on `Drop` whenever `AGENT_INDEX_PG` is set.

use std::collections::{HashMap, HashSet};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::config::Config;
use crate::crawl::{CrawlOptions, crawl};
use crate::db::Index;
use crate::ingest::serve_sync_stream;
use crate::model;
use crate::pg::Pg;
use crate::pg::search::{Lexical, search};
use crate::pg::sessions::SessionRef;
use crate::pg::sync::SideNote;
use crate::push::{
    NO_INDEX_MARKER, PushCheckpoint, PushOptions, is_project_opted_out, pack_wanted_batches,
    prepare_project, prepare_side, push_over_stream,
};
use crate::query::SearchOptions;
use crate::roots::{add_root, check_project_name, list_projects};
use crate::sync_wire::{BlobBatch, Codec, SyncMsg, Want, sha256_hex, write_msg};

struct Throwaway(Pg);

impl Drop for Throwaway {
    fn drop(&mut self) {
        let _ = self.0.drop_schema();
    }
}

fn throwaway(tag: &str) -> Option<Throwaway> {
    let (url, _) = Pg::from_env()?;
    let schema = format!(
        "idx_test_{tag}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    );
    Some(Throwaway(Pg::connect(&url, &schema).expect("connect")))
}

fn write_file(base: &Path, rel: &str, bytes: &[u8]) {
    let p = base.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes).unwrap();
}

fn run_git(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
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
}

fn init_git_repo(dir: &Path, branch: &str) {
    std::fs::create_dir_all(dir).unwrap();
    run_git(dir, &["init", "-b", branch]);
    run_git(dir, &["config", "user.name", "tester"]);
    run_git(dir, &["config", "user.email", "noreply@example.invalid"]);
}

/// Pure unit test (no Postgres required): verifies ID namespacing, relaxed
/// `check_project_name`, and `looks_like_entity_id` (`I14`, `2b-4`).
#[test]
fn id_namespacing_and_check_project_name_and_looks_like_id() {
    // check_project_name accepts plain and `<origin_host>/<project>`.
    assert!(check_project_name("alpha").is_ok());
    assert!(check_project_name("laptop-2/work-api").is_ok());
    assert!(check_project_name("workstation/alpha").is_ok());
    for bad in [
        "",
        "@dev",
        ".hidden",
        "concept",
        "a:b",
        "a#b",
        "a b",
        "a/b/c",
        "/alpha",
        "alpha/",
        "laptop-2/.hidden",
        "laptop-2/@root",
        "laptop-2/concept",
    ] {
        assert!(check_project_name(bad).is_err(), "should reject {bad:?}");
    }

    // looks_like_entity_id supports both hub-local and remote-namespaced IDs.
    for id in [
        "@dev",
        "@laptop-2/dev",
        "alpha:src/lib.rs",
        "laptop-2/work-api:src/auth.rs",
        "laptop-2/work-api:src/auth.rs#verify",
        "memory:laptop-2/work-api/note.md",
        "session:laptop-2:claude:abc123",
    ] {
        assert!(model::looks_like_entity_id(id), "should recognize {id:?}");
    }
    for non_id in [
        "/tmp/foo:bar",
        "./foo/bar:10",
        "a/b/c:10",
        "plain_file.rs",
        "/usr/local/bin",
    ] {
        assert!(
            !model::looks_like_entity_id(non_id),
            "should not treat {non_id:?} as entity id"
        );
    }

    // Hub-local (`origin_host == ""`) IDs stay 100% unchanged.
    assert_eq!(model::namespaced_project("", "alpha"), "alpha");
    assert_eq!(model::namespaced_root("", "@dev"), "@dev");
    assert_eq!(
        model::namespaced_entity_id("", "alpha:src/lib.rs#fn"),
        "alpha:src/lib.rs#fn"
    );

    // Remote-origin IDs namespace cleanly and idempotently.
    assert_eq!(
        model::namespaced_project("laptop-2", "work-api"),
        "laptop-2/work-api"
    );
    assert_eq!(
        model::namespaced_project("laptop-2", "laptop-2/work-api"),
        "laptop-2/work-api"
    );
    assert_eq!(
        model::display_project("laptop-2/work-api", "laptop-2"),
        "work-api"
    );
    assert_eq!(model::namespaced_root("laptop-2", "@dev"), "@laptop-2/dev");
    assert_eq!(
        model::namespaced_root("laptop-2", "@laptop-2/dev"),
        "@laptop-2/dev"
    );
    assert_eq!(
        model::namespaced_entity_id("laptop-2", "work-api:src/auth.rs#verify"),
        "laptop-2/work-api:src/auth.rs#verify"
    );
    assert_eq!(
        model::namespaced_entity_id("laptop-2", "memory:work-api/note.md"),
        "memory:laptop-2/work-api/note.md"
    );
    assert_eq!(
        model::namespaced_entity_id("laptop-2", "session:claude:abc"),
        "session:laptop-2:claude:abc"
    );
    // `project_of_id` and `file_of` align naturally with `<origin>/<project>:...`.
    assert_eq!(
        model::project_of_id("laptop-2/work-api:src/auth.rs#verify"),
        "laptop-2/work-api"
    );
    assert_eq!(
        model::file_of("laptop-2/work-api:src/auth.rs#verify"),
        "laptop-2/work-api:src/auth.rs"
    );
}

/// Pure unit test (no Postgres required): proves `.env`, SSH keys, `*.pem`,
/// `*.key`, `.gitignore`d files, `skip-dirs.txt`, symlink escapes, binaries,
/// oversized files, and `#pasted` blocks NEVER enter `MANIFEST` or `BLOB_BATCH`
/// wire bytes (`2b-3` mandatory pre-wire edge hygiene).
#[test]
fn pre_wire_edge_hygiene_blocks_secrets_ignored_symlinks_and_pasted() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("dev");
    let repo = root.join("work-api");
    init_git_repo(&repo, "main");

    let outside_secret = t.path().join("outside_secret.txt");
    std::fs::write(&outside_secret, b"OUTSIDE_SYMLINK_SECRET_MARKER").unwrap();

    // Legitimate file.
    write_file(
        &repo,
        "src/auth.rs",
        b"//! Authentication helper.\npub fn verify_signature(token: &str) -> bool { !token.is_empty() }\n",
    );
    // Secret files (even if tracked or untracked).
    write_file(&repo, ".env", b"ENV_SECRET_MARKER=supersecret");
    write_file(&repo, ".env.local", b"ENV_LOCAL_SECRET_MARKER=123");
    write_file(&repo, "id_ed25519", b"SSH_PRIVATE_KEY_MARKER");
    write_file(&repo, "id_rsa.pub", b"SSH_PUB_KEY_MARKER");
    write_file(&repo, "certs/server.pem", b"PEM_CERT_SECRET_MARKER");
    write_file(&repo, "certs/private.key", b"KEY_FILE_SECRET_MARKER");
    write_file(&repo, "certs/bundle.p12", b"P12_SECRET_MARKER");
    // `.gitignore`d file.
    write_file(&repo, ".gitignore", b"ignored_secret.txt\n");
    write_file(&repo, "ignored_secret.txt", b"GITIGNORED_SECRET_MARKER");
    // `skip-dirs.txt` directory (`target/`).
    write_file(&repo, "target/gen.rs", b"SKIP_DIR_SECRET_MARKER");
    // Binary file with NUL byte.
    write_file(&repo, "assets/data.bin", b"BIN_SECRET_MARKER\0\x01\x02");
    // Oversized file (> 1 MiB).
    let mut big = b"OVERSIZED_SECRET_MARKER\n".to_vec();
    big.resize((crate::files::MAX_CONTENT as usize) + 64, b'A');
    write_file(&repo, "big.txt", &big);
    // Symlink escaping project directory.
    std::os::unix::fs::symlink(&outside_secret, repo.join("src/escape.rs")).unwrap();

    // Track everything git allows (including secret files so we prove pre-wire
    // hygiene blocks them even if accidentally committed!).
    run_git(&repo, &["add", "-A"]);
    run_git(&repo, &["commit", "-m", "initial"]);

    // Opted-out repo via `.rmuxai-no-index`.
    let opted_out = root.join("private-scratch");
    write_file(&opted_out, "src/lib.rs", b"pub fn private_fn() {}\n");
    write_file(&opted_out, NO_INDEX_MARKER, b"");

    let mut ix = Index::open(&t.path().join("index.db")).unwrap();
    add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();

    let cfg = Config::default();
    let projects = list_projects(&ix.conn).unwrap();
    let work_api = projects.iter().find(|p| p.name == "work-api").unwrap();
    let scratch = projects
        .iter()
        .find(|p| p.name == "private-scratch")
        .unwrap();
    assert!(!is_project_opted_out(work_api, &cfg));
    assert!(is_project_opted_out(scratch, &cfg));

    // Also test `[sync].skip_projects` opt-out.
    let mut cfg_skip = cfg.clone();
    cfg_skip.sync.skip_projects.push("work-api".into());
    assert!(is_project_opted_out(work_api, &cfg_skip));

    // Prepare project and serialize MANIFEST + BLOB_BATCH with `Codec::Raw`
    // so we can inspect raw wire bytes directly for zero leaks!
    let prep = prepare_project(&ix.conn, work_api, &cfg, "sync-hygiene-1").unwrap();
    assert_eq!(prep.summary.branch, "main");
    assert!(!prep.summary.head_commit.is_empty());

    let want = Want {
        project: prep.summary.name.clone(),
        want_blobs: prep.blobs.keys().cloned().collect(),
        want_chunks: prep.chunks.keys().cloned().collect(),
        donor_hits: 0,
    };
    let (batches, _, _) = pack_wanted_batches(
        "sync-hygiene-1",
        &prep.summary.name,
        &want,
        &prep.blobs,
        &prep.chunks,
        Codec::Raw,
        0,
    )
    .unwrap();

    let mut wire = Vec::new();
    write_msg(&mut wire, &SyncMsg::Manifest(prep.manifest.clone())).unwrap();
    for b in &batches {
        write_msg(&mut wire, &SyncMsg::BlobBatch(b.clone())).unwrap();
    }
    let wire_str = String::from_utf8_lossy(&wire);

    // Legitimate code IS present on the wire.
    assert!(wire_str.contains("verify_signature"), "legit code missing");
    // ZERO secrets, ignored files, skipped dirs, symlink targets, binaries, or >1MiB bodies on wire!
    for forbidden in [
        "ENV_SECRET_MARKER",
        "ENV_LOCAL_SECRET_MARKER",
        "SSH_PRIVATE_KEY_MARKER",
        "SSH_PUB_KEY_MARKER",
        "PEM_CERT_SECRET_MARKER",
        "KEY_FILE_SECRET_MARKER",
        "P12_SECRET_MARKER",
        "GITIGNORED_SECRET_MARKER",
        "SKIP_DIR_SECRET_MARKER",
        "OUTSIDE_SYMLINK_SECRET_MARKER",
        "BIN_SECRET_MARKER",
        "OVERSIZED_SECRET_MARKER",
    ] {
        assert!(
            !wire_str.contains(forbidden),
            "forbidden content {forbidden} leaked into wire bytes!"
        );
    }

    // Memory note + Session transcript with API key and `<pasted_content>` -> scrubbed & `#pasted` hard-dropped!
    let mem_dir = t.path().join("mem");
    let fake_token = format!(
        "{}{}",
        "sk-ant-api03-", "ABCDEF1234567890abcdefghij1234567890"
    );
    write_file(
        &mem_dir,
        "auth-note.md",
        format!(
            "# Auth Note\n\nToken was {fake_token}.\n<pasted_content>MEMORY_PASTED_SECRET</pasted_content>\n"
        )
        .as_bytes(),
    );

    let sess_file = t.path().join("session-1.jsonl");
    let session_jsonl = format!(
        "{{\"type\":\"user\",\"timestamp\":\"2026-12-21T00:00:00Z\",\"message\":{{\"role\":\"user\",\"content\":\"Check {fake_token} <pasted_content>SESSION_PASTED_SECRET_NEVER_ON_WIRE</pasted_content>\"}}}}\n\
         {{\"type\":\"assistant\",\"timestamp\":\"2026-12-21T00:00:01Z\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"Reviewed auth flow.\"}}]}}}}\n"
    );
    std::fs::write(&sess_file, session_jsonl).unwrap();

    let sess_ref = SessionRef {
        harness: "claude".into(),
        session_id: "sess-hygiene-1".into(),
        path: sess_file.to_string_lossy().into_owned(),
        cwd: repo.to_string_lossy().into_owned(),
        title: "Auth review".into(),
        size: 512,
        mtime: "2026-12-21T00:00:01Z".into(),
        parent: String::new(),
    };
    let proj_pairs = vec![("work-api".into(), repo.to_string_lossy().into_owned())];
    let side = prepare_side(
        &cfg,
        &proj_pairs,
        &[mem_dir],
        t.path(),
        &[sess_ref],
        "sync-hygiene-1",
    );
    assert!(side.pasted_blocks_dropped >= 2);
    assert!(
        side.manifest
            .entities
            .iter()
            .all(|e| e.corpus != "pasted" && !crate::remote::is_pasted_id(&e.id)),
        "no #pasted entity may ever enter side manifest"
    );

    let side_want = Want {
        project: String::new(),
        want_blobs: Vec::new(),
        want_chunks: side.chunks.keys().cloned().collect(),
        donor_hits: 0,
    };
    let (side_batches, _, _) = pack_wanted_batches(
        "sync-hygiene-1",
        "",
        &side_want,
        &HashMap::new(),
        &side.chunks,
        Codec::Raw,
        0,
    )
    .unwrap();
    let mut side_wire = Vec::new();
    write_msg(&mut side_wire, &SyncMsg::Manifest(side.manifest.clone())).unwrap();
    for b in &side_batches {
        write_msg(&mut side_wire, &SyncMsg::BlobBatch(b.clone())).unwrap();
    }
    let side_str = String::from_utf8_lossy(&side_wire);
    assert!(side_str.contains("Reviewed auth flow"), "session kept");
    assert!(side_str.contains("[redacted:"), "secret redacted in place");
    assert!(
        !side_str.contains(&fake_token),
        "raw secret leaked on wire!"
    );
    assert!(
        !side_str.contains("MEMORY_PASTED_SECRET"),
        "memory pasted block leaked!"
    );
    assert!(
        !side_str.contains("SESSION_PASTED_SECRET_NEVER_ON_WIRE"),
        "session pasted block leaked!"
    );
    assert!(!side_str.contains("#pasted"), "#pasted id leaked on wire!");
}

/// Runs a push <-> ingest pair over `UnixStream::pair()` against `pg`.
fn sync_pair(
    pg: &Pg,
    origin_host: &str,
    ix: &mut Index,
    cfg: &Config,
    opts: &PushOptions,
    poked: Arc<Mutex<Vec<String>>>,
) -> (crate::push::PushReport, crate::ingest::IngestSummary) {
    let (mut cli, mut srv) = UnixStream::pair().unwrap();
    let opts_c = opts.clone();
    let cfg_c = cfg.clone();
    let cli_handle = std::thread::spawn(move || {
        // Push needs `&mut Index`; open the same sqlite file on the client thread.
        let mut ix_cli =
            Index::open(Path::new(&opts_c.data_dir).join("index.db").as_path()).unwrap();
        let rep = push_over_stream(&mut ix_cli, &cfg_c, &opts_c, &mut cli);
        let _ = cli.shutdown(std::net::Shutdown::Both);
        rep
    });
    let _ = ix; // Caller ensures ledger flushed before calling sync_pair.
    let ingest = serve_sync_stream(pg, origin_host, &mut srv, |proj| {
        poked.lock().unwrap().push(proj.to_string());
    })
    .unwrap();
    let push = cli_handle.join().unwrap().unwrap();
    (push, ingest)
}

/// Mandatory `B4` revert-proving test: verifies that hub watcher periodic tidy
/// (`sync_with(..., Some(&side))`), `sync_side_ids`, AND hub-local `rebuild`
/// preserve 100% of remote-origin rows (`entities`, `chunks`, `labels`, `edges`,
/// `aliases`, `dangling`, `projects`, `roots`, `blobs`, `sync_state`, `vec_*`),
/// while `--rebuild --all-hosts` wipes them when explicitly asked!
#[test]
fn b4_revert_proving_hub_tidy_and_rebuild_preserve_remote_rows() {
    let Some(t) = throwaway("b4guard") else {
        return;
    };
    let pg = &t.0;

    // 1. Set up hub-local repo + crawl.
    let hub_dir = tempfile::tempdir().unwrap();
    let hub_root = hub_dir.path().join("dev");
    write_file(
        &hub_root,
        "alpha/Cargo.toml",
        b"[package]\nname = \"alpha\"\ndescription = \"Hub alpha\"\n",
    );
    write_file(
        &hub_root,
        "alpha/src/lib.rs",
        b"//! Hub alpha.\npub fn hub_local_fn() {}\n",
    );
    let mut hub_ix = Index::open(&hub_dir.path().join("index.db")).unwrap();
    add_root(&hub_ix, &hub_root, "full").unwrap();
    crawl(&mut hub_ix, &CrawlOptions::default()).unwrap();

    let hub_side = vec![SideNote {
        id: "memory:alpha/hub-note.md".into(),
        corpus: "memory".into(),
        kind: "note".into(),
        project: "alpha".into(),
        name: "hub-note.md".into(),
        path: "/hub/mem/hub-note.md".into(),
        title: "Hub note".into(),
        seed: "Hub memory note".into(),
        body: "Hub memory note referencing `src/lib.rs`.".into(),
        refs: vec!["src/lib.rs".into()],
        ..Default::default()
    }];
    crate::pg::sync::sync_with(&hub_ix.conn, pg, false, Some(&hub_side)).unwrap();

    // 2. Set up remote `laptop-2` repo and ingest via `index.sync/v1`.
    let edge_dir = tempfile::tempdir().unwrap();
    let edge_root = edge_dir.path().join("dev");
    write_file(
        &edge_root,
        "work-api/Cargo.toml",
        b"[package]\nname = \"work-api\"\ndescription = \"Remote work API\"\n",
    );
    write_file(
        &edge_root,
        "work-api/src/auth.rs",
        b"//! Remote auth.\npub fn verify_remote_token() {}\n",
    );
    write_file(
        &edge_root,
        "work-api/docs/NOTE.md",
        b"# Note\n\nSee `src/auth.rs` and `missing/file.rs`.\n",
    );
    let mut edge_ix = Index::open(&edge_dir.path().join("index.db")).unwrap();
    add_root(&edge_ix, &edge_root, "full").unwrap();
    crawl(&mut edge_ix, &CrawlOptions::default()).unwrap();

    let poked = Arc::new(Mutex::new(Vec::new()));
    let opts = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        data_dir: edge_dir.path().to_path_buf(),
        ..Default::default()
    };
    let (push_rep, ingest_rep) = sync_pair(
        pg,
        "laptop-2",
        &mut edge_ix,
        &Config::default(),
        &opts,
        Arc::clone(&poked),
    );
    assert_eq!(push_rep.projects_pushed, 1);
    assert!(ingest_rep.entities_written > 0);
    assert!(ingest_rep.chunks_written > 0);
    assert!(ingest_rep.blobs_written > 0);
    assert_eq!(poked.lock().unwrap().as_slice(), &["laptop-2/work-api"]);

    // Add a remote alias and a synthetic `vec_cards_test` row for `laptop-2` to prove
    // ALL tables (including `aliases` and `vec_*`) survive hub tidy & rebuild!
    pg.execute(
        "INSERT INTO aliases (old_id, new_id, origin_host)
         VALUES ('laptop-2/work-api:src/old.rs', 'laptop-2/work-api:src/auth.rs', 'laptop-2')",
        &[],
    )
    .unwrap();
    let model =
        crate::pg::vecs::Model::of(&Config::default().embedder, "qwen3-embedding-0.6b").unwrap();
    crate::pg::vecs::ensure_tables(pg, &model).unwrap();
    let vec_tbl = model.cards_table();
    let zeros = crate::pg::vec_text(&vec![0.0f32; model.dims]);
    pg.execute(
        &format!(
            "INSERT INTO {vec_tbl} (entity_id, kind, file_kind, project, path, corpus, origin_host, text_key, vec)
             VALUES ('laptop-2/work-api:src/auth.rs', 'file', 'source', 'laptop-2/work-api',
                     '/edge/work-api/src/auth.rs', 'code', 'laptop-2', 'tk1', $1::text::halfvec({}))",
            model.dims
        ),
        &[&zeros],
    )
    .unwrap();

    let remote_counts = || -> (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64) {
        let q = |sql: &str| -> i64 { pg.query(sql, &[]).unwrap()[0].get(0) };
        (
            q("SELECT count(*) FROM entities WHERE origin_host = 'laptop-2'"),
            q(
                "SELECT count(*) FROM chunks c JOIN entities e ON e.id = c.entity_id WHERE e.origin_host = 'laptop-2'",
            ),
            q(
                "SELECT count(*) FROM labels l JOIN entities e ON e.id = l.entity_id WHERE e.origin_host = 'laptop-2'",
            ),
            q("SELECT count(*) FROM edges WHERE origin_host = 'laptop-2'"),
            q("SELECT count(*) FROM aliases WHERE origin_host = 'laptop-2'"),
            q("SELECT count(*) FROM dangling WHERE origin_host = 'laptop-2'"),
            q("SELECT count(*) FROM projects WHERE origin_host = 'laptop-2'"),
            q("SELECT count(*) FROM roots WHERE origin_host = 'laptop-2'"),
            q("SELECT count(*) FROM blobs"),
            q(&format!(
                "SELECT count(*) FROM {vec_tbl} WHERE origin_host = 'laptop-2'"
            )),
        )
    };
    let before = remote_counts();
    assert!(before.0 >= 4, "remote entities: {before:?}");
    assert!(before.1 >= 2, "remote chunks: {before:?}");
    assert!(before.3 >= 1, "remote edges: {before:?}");
    assert_eq!(before.4, 1, "remote aliases");
    assert!(before.5 >= 1, "remote dangling: {before:?}");
    assert_eq!(before.6, 1, "remote projects");
    assert_eq!(before.7, 1, "remote roots");
    assert!(before.8 >= 2, "remote blobs");
    assert_eq!(before.9, 1, "remote vec_cards");

    // 3. Run hub watcher's EXACT periodic tidy path: full `sync_with(..., Some(&side))`!
    // Before the B4 fix, `(true, None) => SELECT id, sync_key FROM entities` wiped every remote row!
    crate::pg::sync::sync_with(&hub_ix.conn, pg, false, Some(&hub_side)).unwrap();
    assert_eq!(
        remote_counts(),
        before,
        "B4 VIOLATION: hub periodic tidy wiped remote rows!"
    );

    // 4. Run `sync_side_ids` (full corpus replacement for `memory`) on hub.
    crate::pg::sync::sync_side_ids(pg, "memory", &hub_side, None).unwrap();
    assert_eq!(
        remote_counts(),
        before,
        "B4 VIOLATION: hub sync_side_ids wiped remote rows!"
    );

    // 5. Run hub-local `rebuild` (`all_hosts = false`).
    crate::pg::sync::sync_with(&hub_ix.conn, pg, true, Some(&hub_side)).unwrap();
    assert_eq!(
        remote_counts(),
        before,
        "B4 VIOLATION: hub rebuild (without --all-hosts) wiped remote rows!"
    );

    // 6. Verify `--rebuild --all-hosts` explicitly wipes remote rows when requested.
    crate::pg::sync::sync_with_all_hosts(&hub_ix.conn, pg, true, true, Some(&hub_side)).unwrap();
    let after_all = remote_counts();
    assert_eq!(after_all.0, 0, "all-hosts rebuild wipes remote entities");
    assert_eq!(after_all.6, 0, "all-hosts rebuild wipes remote projects");
    assert_eq!(after_all.8, 0, "all-hosts rebuild wipes blobs");
    assert_eq!(after_all.9, 0, "all-hosts rebuild wipes vec_cards");
}

/// Verifies Migration 5 `idx_entities_content_key`, automatic BM25 rebuild
/// adding `(origin_host)::pdb.literal` (`M8`), and `vec_*` table backfill.
#[test]
fn migration_5_bm25_origin_rebuild_and_vec_backfill() {
    let Some(t) = throwaway("mig5") else {
        return;
    };
    let pg = &t.0;

    // idx_entities_content_key exists.
    let has_ck_idx: bool = !pg
        .query(
            "SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = 'idx_entities_content_key'",
            &[&pg.schema],
        )
        .unwrap()
        .is_empty();
    assert!(
        has_ck_idx,
        "Migration 5 must create idx_entities_content_key"
    );

    // Simulate a pre-Mig-5 `vec_cards_old` table lacking `origin_host` and verify backfill.
    pg.batch(
        "CREATE TABLE vec_cards_old (entity_id text PRIMARY KEY, kind text NOT NULL,
             file_kind text NOT NULL, project text NOT NULL, path text NOT NULL,
             corpus text NOT NULL, text_key text NOT NULL, vec halfvec(384) NOT NULL)",
    )
    .unwrap();
    // Re-run Migration 5's vec backfill via schema version reset on a fresh test of migrate.
    pg.execute("DELETE FROM migrations WHERE version = 5", &[])
        .unwrap();
    crate::pg::schema::migrate(pg).unwrap();
    let has_vec_origin = !pg
        .query(
            "SELECT 1 FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = 'vec_cards_old' AND column_name = 'origin_host'",
            &[&pg.schema],
        )
        .unwrap()
        .is_empty();
    assert!(
        has_vec_origin,
        "Migration 5 must backfill origin_host on existing vec_* tables"
    );

    // If pg_search is installed, verify entities_bm25 has `(origin_host)::pdb.literal`
    // AND simulating a pre-Mig-5 index without origin_host triggers automatic rebuild!
    if crate::pg::schema::has_bm25(pg).unwrap() {
        assert!(crate::pg::schema::bm25_fields(pg).unwrap());
        pg.batch(
            "DROP INDEX entities_bm25;
             CREATE INDEX entities_bm25 ON entities USING paradedb (
                 id, (terms::pdb.source_code), (project::pdb.literal));",
        )
        .unwrap();
        assert!(
            !crate::pg::schema::bm25_fields(pg).unwrap(),
            "stale index lacking origin_host must be detected"
        );
        crate::pg::schema::migrate(pg).unwrap();
        assert!(
            crate::pg::schema::bm25_fields(pg).unwrap(),
            "migrate must rebuild entities_bm25 with origin_host::pdb.literal"
        );
    }
}

/// Verifies remote disk-read guards (`pg/fresh.rs`, `pg/summ.rs`, `pg/dirsum.rs`,
/// `remote.rs::project_provenance`) work cleanly when the remote project's path
/// does not exist on hub disk.
#[test]
fn remote_disk_read_guards_fresh_summ_dirsum_provenance() {
    let Some(t) = throwaway("remguard") else {
        return;
    };
    let pg = &t.0;

    let edge_dir = tempfile::tempdir().unwrap();
    let edge_root = edge_dir.path().join("dev");
    let repo = edge_root.join("work-api");
    init_git_repo(&repo, "feat-auth");
    write_file(
        &repo,
        "Cargo.toml",
        b"[package]\nname = \"work-api\"\ndescription = \"Remote API\"\n",
    );
    write_file(
        &repo,
        "README.md",
        b"# Work API\n\nHandles fleet token validation cleanly.\n",
    );
    write_file(
        &repo,
        "src/auth.rs",
        b"//! Token validation.\n/// Validates a signed fleet token.\npub fn validate_fleet_token(s: &str) -> bool {\n    let trimmed = s.trim();\n    !trimmed.is_empty() && trimmed.len() >= 8\n}\n",
    );
    run_git(&repo, &["add", "-A"]);
    run_git(&repo, &["commit", "-m", "init"]);

    let mut edge_ix = Index::open(&edge_dir.path().join("index.db")).unwrap();
    add_root(&edge_ix, &edge_root, "full").unwrap();
    crawl(&mut edge_ix, &CrawlOptions::default()).unwrap();

    let opts = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        data_dir: edge_dir.path().to_path_buf(),
        ..Default::default()
    };
    let poked = Arc::new(Mutex::new(Vec::new()));
    sync_pair(
        pg,
        "laptop-2",
        &mut edge_ix,
        &Config::default(),
        &opts,
        poked,
    );

    // Delete the edge checkout from disk so it is 100% impossible for hub to read it from disk!
    drop(edge_ix);
    drop(edge_dir);

    // 1. Search + `fresh::check`: remote hit MUST NOT be marked `stale: "gone"`.
    let mut sr = search(
        pg,
        &SearchOptions {
            query: "validate_fleet_token".into(),
            ..Default::default()
        },
        None,
        Lexical::Fts,
        None,
    )
    .unwrap();
    assert!(!sr.hits.is_empty());
    let stale_paths = crate::pg::fresh::check(pg, &mut sr).unwrap();
    assert!(
        stale_paths.is_empty(),
        "remote hits must not trigger stale paths"
    );
    assert!(
        sr.hits.iter().all(|h| h.stale.is_empty()),
        "remote hits must never be marked stale=gone: {:?}",
        sr.hits
    );

    // 2. `remote::provenance`: returns stored `branch = "feat-auth"` & non-empty `head` without opening disk!
    let prov = crate::remote::provenance(pg, &mut sr).unwrap();
    assert_eq!(prov.len(), 1);
    assert_eq!(prov[0].origin_host, "laptop-2");
    assert_eq!(prov[0].branch, "feat-auth");
    assert!(!prov[0].head.is_empty());

    // 3. `pg::summ`: reads remote file text from `blobs`, AND when `blobs` is removed,
    //    reconstructs from `chunks` skipping exact `b.len() != c.size`!
    let cands = crate::pg::summ::candidates(pg, &crate::pg::summ::Options::default()).unwrap();
    let auth = cands
        .iter()
        .find(|c| c.id == "laptop-2/work-api:src/auth.rs")
        .expect("remote candidate found");
    assert_eq!(auth.origin_host, "laptop-2");
    assert!(!auth.remote_from_chunks);
    assert!(
        auth.remote_text
            .as_deref()
            .unwrap_or("")
            .contains("validate_fleet_token")
    );
    let (kept, _) = crate::pg::summ::select(&cands, &Config::default().llm.summaries);
    assert!(
        kept.iter().any(|c| c.id == "laptop-2/work-api:src/auth.rs"),
        "remote file from blobs selected for summarization"
    );

    // Remove blobs and inflate entity.size to prove chunk-reconstruction skips `b.len() != c.size`.
    pg.execute("DELETE FROM blobs", &[]).unwrap();
    pg.execute(
        "UPDATE entities SET size = size + 50 WHERE id = 'laptop-2/work-api:src/auth.rs'",
        &[],
    )
    .unwrap();
    let cands2 = crate::pg::summ::candidates(pg, &crate::pg::summ::Options::default()).unwrap();
    let auth2 = cands2
        .iter()
        .find(|c| c.id == "laptop-2/work-api:src/auth.rs")
        .unwrap();
    assert!(auth2.remote_from_chunks);
    let (kept2, _) = crate::pg::summ::select(&cands2, &Config::default().llm.summaries);
    assert!(
        kept2
            .iter()
            .any(|c| c.id == "laptop-2/work-api:src/auth.rs"),
        "chunk-reconstructed remote file selected despite size difference"
    );
}

/// End-to-end `index.sync/v1` protocol tests against real Postgres 18:
/// 1. 1-RTT merkle short-circuit (`0` blob/chunk bytes on unchanged projects)
/// 2. Fleet-wide cross-host `content_key` donor dedup (`0` blob/chunk bytes for shared files)
/// 3. Interrupted mid-sync resume (`resume_sync_id` + `ON CONFLICT DO NOTHING`)
/// 4. Dropped `COMMIT_ACK` 1-RTT `already_committed: true` recovery
/// 5. Cleared `UNLOGGED ingest_stage` -> `resume_accepted: false` clean fallback
#[test]
fn sync_protocol_merkle_donor_dedup_resume_and_unlogged_fallback() {
    let Some(t) = throwaway("syncproto") else {
        return;
    };
    let pg = &t.0;

    let edge1 = tempfile::tempdir().unwrap();
    let e1_root = edge1.path().join("dev");
    let shared_src =
        b"//! Shared core library.\npub fn shared_fleet_routine(x: i32) -> i32 { x + 1 }\n";
    write_file(&e1_root, "shared-lib/src/lib.rs", shared_src);
    write_file(
        &e1_root,
        "shared-lib/src/extra.rs",
        b"//! Extra module.\npub fn laptop_only_helper() -> &'static str { \"ok\" }\n",
    );
    let mut ix1 = Index::open(&edge1.path().join("index.db")).unwrap();
    add_root(&ix1, &e1_root, "full").unwrap();
    crawl(&mut ix1, &CrawlOptions::default()).unwrap();

    let cp1 = edge1.path().join("cp.json");
    let opts1 = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        checkpoint_path: Some(cp1.clone()),
        data_dir: edge1.path().to_path_buf(),
        ..Default::default()
    };

    // 1. Initial push from `laptop-2`.
    let (p1, i1) = sync_pair(
        pg,
        "laptop-2",
        &mut ix1,
        &Config::default(),
        &opts1,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert_eq!(p1.projects_pushed, 1);
    assert_eq!(p1.blobs_sent, 2);
    assert!(p1.chunks_sent >= 2);
    assert!(!cp1.exists(), "checkpoint cleared after commit");
    let committed_sync_id = i1.sync_id.clone();

    // 2. Second push unchanged -> 1-RTT merkle short-circuit (0 blobs, 0 batches!).
    let (p2, i2) = sync_pair(
        pg,
        "laptop-2",
        &mut ix1,
        &Config::default(),
        &opts1,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert_eq!(p2.projects_unchanged, 1);
    assert_eq!(p2.projects_pushed, 0);
    assert_eq!(p2.blobs_sent, 0);
    assert_eq!(p2.chunks_sent, 0);
    assert_eq!(p2.batches_sent, 0);
    assert_eq!(i2.unchanged_projects, 1);

    // 3. Dropped COMMIT_ACK recovery: simulate edge still holding `committed_sync_id` in checkpoint.
    PushCheckpoint {
        hub_host: "hub".into(),
        sync_id: committed_sync_id.clone(),
        completed_projects: Vec::new(),
    }
    .save(&cp1)
    .unwrap();
    let (p_rec, i_rec) = sync_pair(
        pg,
        "laptop-2",
        &mut ix1,
        &Config::default(),
        &opts1,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert!(p_rec.already_committed);
    assert!(i_rec.already_committed);
    assert_eq!(p_rec.batches_sent, 0);
    assert!(!cp1.exists(), "checkpoint cleared on already_committed");

    // 4. Cross-host donor dedup: `workstation` pushes the EXACT SAME `shared_src` file + 1 novel file.
    let edge2 = tempfile::tempdir().unwrap();
    let e2_root = edge2.path().join("dev");
    write_file(&e2_root, "shared-lib/src/lib.rs", shared_src);
    write_file(
        &e2_root,
        "shared-lib/src/ws_only.rs",
        b"//! Workstation helper.\npub fn workstation_only_fn() {}\n",
    );
    let mut ix2 = Index::open(&edge2.path().join("index.db")).unwrap();
    add_root(&ix2, &e2_root, "full").unwrap();
    crawl(&mut ix2, &CrawlOptions::default()).unwrap();
    let opts2 = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        data_dir: edge2.path().to_path_buf(),
        ..Default::default()
    };
    let (p_ws, i_ws) = sync_pair(
        pg,
        "workstation",
        &mut ix2,
        &Config::default(),
        &opts2,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert_eq!(p_ws.projects_pushed, 1);
    assert!(
        p_ws.donor_hits >= 2,
        "expected blob+chunk donor hits: {p_ws:?}"
    );
    assert_eq!(p_ws.blobs_sent, 1, "only ws_only.rs blob should be sent");
    assert_eq!(
        i_ws.donor_reused, 1,
        "shared lib.rs chunks cloned from laptop-2 donor"
    );

    // 5. Interrupted mid-sync resume (`resume_accepted: true` + `ON CONFLICT DO NOTHING`):
    //    Modify `extra.rs` on `laptop-2`, pre-stage its blob under `S_RESUME`, and resume!
    let updated_extra = b"//! Updated extra module.\npub fn laptop_updated_v2() {}\n";
    write_file(&e1_root, "shared-lib/src/extra.rs", updated_extra);
    crawl(&mut ix1, &CrawlOptions::default()).unwrap();
    let proj1 = list_projects(&ix1.conn).unwrap().pop().unwrap();
    let prep1 = prepare_project(&ix1.conn, &proj1, &Config::default(), "S_RESUME").unwrap();
    let extra_file = prep1
        .manifest
        .files
        .iter()
        .find(|f| f.rel == "src/extra.rs")
        .unwrap();
    let pre_batch = BlobBatch::pack(
        "S_RESUME",
        "shared-lib",
        0,
        &[crate::sync_wire::BatchItem::Blob {
            content_key: extra_file.content_key.clone(),
            sha256: sha256_hex(updated_extra),
            bytes: updated_extra.to_vec(),
        }],
        Codec::Lz4,
    )
    .unwrap();
    let mut staged = HashSet::new();
    // Stage TWICE to verify `ON CONFLICT (origin_host, sync_id, batch_seq, key) DO NOTHING`.
    crate::ingest::stage_batch(pg, "laptop-2", &pre_batch, &mut staged).unwrap();
    crate::ingest::stage_batch(pg, "laptop-2", &pre_batch, &mut staged).unwrap();

    PushCheckpoint {
        hub_host: "hub".into(),
        sync_id: "S_RESUME".into(),
        completed_projects: Vec::new(),
    }
    .save(&cp1)
    .unwrap();
    let (p_res, i_res) = sync_pair(
        pg,
        "laptop-2",
        &mut ix1,
        &Config::default(),
        &opts1,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert!(
        p_res.resume_accepted,
        "hub should accept live ingest_stage resume"
    );
    assert!(i_res.resume_accepted);
    assert_eq!(
        p_res.blobs_sent, 0,
        "already-staged blob must not be resent"
    );
    assert_eq!(p_res.projects_pushed, 1);

    // 6. Cleared `UNLOGGED ingest_stage` fallback (`resume_accepted: false`):
    //    Modify `extra.rs` again, save an unknown checkpoint `S_WIPED` with empty `ingest_stage`.
    write_file(
        &e1_root,
        "shared-lib/src/extra.rs",
        b"//! Updated v3.\npub fn laptop_updated_v3() {}\n",
    );
    crawl(&mut ix1, &CrawlOptions::default()).unwrap();
    PushCheckpoint {
        hub_host: "hub".into(),
        sync_id: "S_WIPED".into(),
        completed_projects: Vec::new(),
    }
    .save(&cp1)
    .unwrap();
    let (p_fb, i_fb) = sync_pair(
        pg,
        "laptop-2",
        &mut ix1,
        &Config::default(),
        &opts1,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert!(
        !p_fb.resume_accepted,
        "cleared ingest_stage must report resume_accepted=false"
    );
    assert!(!i_fb.resume_accepted);
    assert_eq!(
        p_fb.blobs_sent, 1,
        "clean full transfer of changed blob after UNLOGGED clear"
    );
    assert_eq!(p_fb.projects_pushed, 1);
}

/// Verifies multi-host search (`--origin`, caller-host boost, identical
/// `(display_project, rel, content_key)` dedup vs diverged edits distinct,
/// and `--under` + `entity_at_path` path-gate isolation across identical
/// `/dev/shared-repo` paths, `I14`, `2b-4`) under BOTH FTS and BM25!
#[test]
fn multihost_search_origin_boost_dedup_and_under_path_gate() {
    let Some(t) = throwaway("mhsearch") else {
        return;
    };
    let pg = &t.0;

    // Hub indexes `shared-repo` at a real path `/tmp/.../shared-repo`.
    let hub_t = tempfile::tempdir().unwrap();
    let hub_root = hub_t.path().join("dev");
    let identical = b"//! Identical across devices.\npub fn identical_beacon_fn() {}\n";
    let hub_div =
        b"//! Hub branch version.\npub fn diverged_beacon_fn() -> &'static str { \"hub\" }\n";
    write_file(&hub_root, "shared-repo/src/same.rs", identical);
    write_file(&hub_root, "shared-repo/src/diverged.rs", hub_div);
    let mut hub_ix = Index::open(&hub_t.path().join("index.db")).unwrap();
    add_root(&hub_ix, &hub_root, "full").unwrap();
    crawl(&mut hub_ix, &CrawlOptions::default()).unwrap();
    crate::pg::sync::sync(&hub_ix.conn, pg, false).unwrap();

    // `laptop-2` indexes `shared-repo` with the EXACT SAME `same.rs`, a DIVERGED
    // `diverged.rs`, and a laptop-only file — and we rewrite its stored path to
    // match hub's exact path so we explicitly test identical-path collision (`I14`)!
    let edge_t = tempfile::tempdir().unwrap();
    let edge_root = edge_t.path().join("dev");
    let edge_div =
        b"//! Laptop branch version.\npub fn diverged_beacon_fn() -> &'static str { \"laptop\" }\n";
    write_file(&edge_root, "shared-repo/src/same.rs", identical);
    write_file(&edge_root, "shared-repo/src/diverged.rs", edge_div);
    write_file(
        &edge_root,
        "shared-repo/src/laptop_only.rs",
        b"//! Only on laptop.\npub fn quux_laptop_only_token() {}\n",
    );
    let mut edge_ix = Index::open(&edge_t.path().join("index.db")).unwrap();
    add_root(&edge_ix, &edge_root, "full").unwrap();
    crawl(&mut edge_ix, &CrawlOptions::default()).unwrap();
    let opts = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        data_dir: edge_t.path().to_path_buf(),
        ..Default::default()
    };
    sync_pair(
        pg,
        "laptop-2",
        &mut edge_ix,
        &Config::default(),
        &opts,
        Arc::new(Mutex::new(Vec::new())),
    );

    // Force `laptop-2`'s stored paths to collide 1-to-1 with hub's `/dev/shared-repo` path!
    let hub_repo_path = hub_root.join("shared-repo").to_string_lossy().into_owned();
    let edge_repo_path = edge_root.join("shared-repo").to_string_lossy().into_owned();
    pg.execute(
        "UPDATE projects SET path = $1 WHERE origin_host = 'laptop-2' AND name = 'laptop-2/shared-repo'",
        &[&hub_repo_path],
    )
    .unwrap();
    pg.execute(
        "UPDATE entities SET path = replace(path, $1, $2) WHERE origin_host = 'laptop-2'",
        &[&edge_repo_path, &hub_repo_path],
    )
    .unwrap();

    // Test path resolution isolation (`pg/view.rs`): `entity_at_path` only returns hub-local.
    let same_abs = format!("{hub_repo_path}/src/same.rs");
    let resolved_local = crate::pg::view::resolve(pg, &same_abs, Path::new("/")).unwrap();
    assert_eq!(resolved_local.id, "shared-repo:src/same.rs");
    assert_eq!(
        crate::pg::view::entity_at_path_for_origin(pg, &same_abs, "laptop-2").unwrap(),
        Some("laptop-2/shared-repo:src/same.rs".into())
    );

    let lexicals = if crate::pg::schema::has_bm25(pg).unwrap() {
        vec![Lexical::Fts, Lexical::Bm25]
    } else {
        vec![Lexical::Fts]
    };

    for lex in lexicals {
        // 1. `--origin laptop-2` returns ONLY laptop-2 hits.
        let r = search(
            pg,
            &SearchOptions {
                query: "diverged_beacon_fn".into(),
                origin: "laptop-2".into(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            lex,
            None,
        )
        .unwrap();
        assert!(!r.hits.is_empty(), "{lex:?}");
        assert!(
            r.hits.iter().all(|h| h.origin_host == "laptop-2"),
            "{lex:?}: {:?}",
            r.hits
        );

        // 2. `--origin local` (and `--origin hub`) returns ONLY hub-local hits.
        for orig in ["local", "hub"] {
            let r = search(
                pg,
                &SearchOptions {
                    query: "quux_laptop_only_token".into(),
                    origin: orig.into(),
                    local_host: "hub".into(),
                    ..Default::default()
                },
                None,
                lex,
                None,
            )
            .unwrap();
            assert!(
                r.hits.is_empty(),
                "{lex:?} --origin {orig} must exclude laptop-2 hits: {:?}",
                r.hits
            );
            // Querying a shared term with `--origin local` returns ONLY `origin_host == ""`.
            let r_shared = search(
                pg,
                &SearchOptions {
                    query: "diverged_beacon_fn".into(),
                    origin: orig.into(),
                    local_host: "hub".into(),
                    ..Default::default()
                },
                None,
                lex,
                None,
            )
            .unwrap();
            assert!(
                !r_shared.hits.is_empty(),
                "{lex:?} --origin {orig} finds hub hits"
            );
            assert!(
                r_shared.hits.iter().all(|h| h.origin_host.is_empty()),
                "{lex:?} --origin {orig} must return only hub-local rows: {:?}",
                r_shared.hits
            );
        }

        // 3. `--under <hub_repo_path>` WITHOUT `--origin` (caller on hub) MUST NOT leak laptop-2 hits!
        let r = search(
            pg,
            &SearchOptions {
                query: "quux_laptop_only_token".into(),
                under: hub_repo_path.clone(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            lex,
            None,
        )
        .unwrap();
        assert!(
            r.hits.is_empty(),
            "{lex:?} --under on hub must isolate identical remote paths: {:?}",
            r.hits
        );

        // 4. `--under <hub_repo_path> --origin laptop-2` finds laptop-2's hit at that path!
        let r = search(
            pg,
            &SearchOptions {
                query: "quux_laptop_only_token".into(),
                under: hub_repo_path.clone(),
                origin: "laptop-2".into(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            lex,
            None,
        )
        .unwrap();
        assert!(
            r.hits.iter().any(|h| h.origin_host == "laptop-2"),
            "{lex:?} --under with --origin laptop-2 must match laptop-2"
        );

        // 5. Cross-host dedup: identical `(display_project, rel, content_key)` deduplicates to 1 copy
        //    per entity, preferring caller_host (`laptop-2` wins when `caller_host = "laptop-2"`!).
        let r_from_laptop = search(
            pg,
            &SearchOptions {
                query: "identical_beacon_fn".into(),
                kind: "file".into(),
                caller_host: "laptop-2".into(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            lex,
            None,
        )
        .unwrap();
        let same_files: Vec<_> = r_from_laptop
            .hits
            .iter()
            .filter(|h| h.id.ends_with(":src/same.rs"))
            .collect();
        assert_eq!(
            same_files.len(),
            1,
            "{lex:?}: identical files across devices must deduplicate: {same_files:?}"
        );
        assert_eq!(
            same_files[0].origin_host, "laptop-2",
            "{lex:?}: caller-host boost must prefer laptop-2 copy"
        );

        // 6. Diverged branch/edit: `src/diverged.rs` has DIFFERENT `content_key` -> BOTH kept distinct!
        let r_div = search(
            pg,
            &SearchOptions {
                query: "diverged_beacon_fn".into(),
                kind: "file".into(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            lex,
            None,
        )
        .unwrap();
        let div_origins: HashSet<&str> = r_div
            .hits
            .iter()
            .filter(|h| h.id.ends_with(":src/diverged.rs"))
            .map(|h| h.origin_host.as_str())
            .collect();
        assert!(
            div_origins.contains("") && div_origins.contains("laptop-2"),
            "{lex:?}: diverged files must stay distinct across devices: {:?}",
            r_div.hits
        );
    }
}

/// Regression test for Defect #4:
/// 1. `split_manifest_parts` splits manifests > `TARGET_BATCH_BYTES` (`256 KiB`) into
///    `part = 0, 1, ..., final_part = true` frames, each `<= TARGET_BATCH_BYTES`, and
///    round-trips cleanly over `write_msg`/`read_msg` (never exceeding `MAX_WIRE_FRAME`).
/// 2. `pack_wanted_batches` splits an oversized single `WireChunkEntry` (`> 2 MiB`)
///    safely across multiple `BlobBatch`es so `MAX_SINGLE_BATCH_UNCOMPRESSED` is never
///    exceeded, and `ingest.rs` reassembles all parts cleanly on commit.
#[test]
fn multipart_manifest_splitting_and_oversized_chunk_entry_guard() {
    use crate::push::split_manifest_parts;
    use crate::sync_wire::{
        MAX_SINGLE_BATCH_UNCOMPRESSED, Manifest, ManifestFile, TARGET_BATCH_BYTES, WireChunk,
        WireChunkEntry, WireEntity, read_msg,
    };

    // Part A: Build a > 350 KiB Manifest (exceeding 256 KiB TARGET_BATCH_BYTES).
    let mut big = Manifest {
        sync_id: "sync-multipart-1".into(),
        project: "mega-repo".into(),
        tree_digest: "deadbeef".repeat(8),
        part: 0,
        final_part: true,
        ..Default::default()
    };
    for i in 0..900usize {
        let rel = format!("src/module_{i:04}/handler_impl_{i:04}.rs");
        let eid = format!("mega-repo:{rel}");
        big.files.push(ManifestFile {
            rel: rel.clone(),
            entity_id: eid.clone(),
            content_key: format!("ck-{i:06}-{}", "a".repeat(24)),
            size: 1024,
            mtime: 1_700_000_000,
            lang: "rust".into(),
            file_kind: "source".into(),
            has_blob: true,
            wants_chunks: true,
            ..Default::default()
        });
        big.entities.push(WireEntity {
            id: eid,
            corpus: "code".into(),
            kind: "file".into(),
            project: "mega-repo".into(),
            parent: "mega-repo".into(),
            rel: rel.clone(),
            name: format!("handler_impl_{i:04}.rs"),
            path: format!("/repo/{rel}"),
            file_kind: "source".into(),
            lang: "rust".into(),
            size: 1024,
            lines: 40,
            content_key: format!("ck-{i:06}-{}", "a".repeat(24)),
            title: format!("Handler module {i}"),
            seed: "Detailed module summary seed text for manifest size growth.".into(),
            wants_chunks: true,
            ..Default::default()
        });
    }
    let full_json_len = serde_json::to_vec(&big).unwrap().len();
    assert!(
        full_json_len > TARGET_BATCH_BYTES * 2,
        "test manifest must exceed 2x TARGET_BATCH_BYTES, got {full_json_len}"
    );

    let parts = split_manifest_parts(&big, TARGET_BATCH_BYTES).unwrap();
    assert!(parts.len() >= 3, "expected >= 3 parts, got {}", parts.len());
    let mut reassembled_files = 0usize;
    let mut reassembled_entities = 0usize;
    let mut wire = Vec::new();
    for (idx, p) in parts.iter().enumerate() {
        assert_eq!(p.part, idx as u32);
        assert_eq!(p.final_part, idx + 1 == parts.len());
        let encoded_len = serde_json::to_vec(p).unwrap().len();
        assert!(
            encoded_len <= TARGET_BATCH_BYTES,
            "part {idx} json len {encoded_len} > TARGET_BATCH_BYTES ({TARGET_BATCH_BYTES})"
        );
        write_msg(&mut wire, &SyncMsg::Manifest(p.clone())).unwrap();
    }
    let mut cur = &wire[..];
    while let Some(SyncMsg::Manifest(p)) = read_msg(&mut cur).unwrap() {
        reassembled_files += p.files.len();
        reassembled_entities += p.entities.len();
    }
    assert_eq!(reassembled_files, big.files.len());
    assert_eq!(reassembled_entities, big.entities.len());

    // Part B: Single oversized `WireChunkEntry` (> 2 MiB MAX_SINGLE_BATCH_UNCOMPRESSED).
    let mut huge_chunks = Vec::new();
    let chunk_body = "x".repeat(4096);
    for i in 0..600i32 {
        huge_chunks.push(WireChunk {
            ord: i,
            line_start: i * 10 + 1,
            line_end: i * 10 + 10,
            heading: format!("Turn {i}"),
            text: format!("chunk-{i:04}: {chunk_body}"),
            meta: serde_json::json!({"corpus": "session"}),
        });
    }
    let huge_entry = WireChunkEntry {
        entity_id: "session:huge-session-1".into(),
        content_key: "hugeck001".into(),
        chunk_key: format!("hugeck001|{}", crate::pg::sync::CHUNK_META_VERSION),
        corpus: "session".into(),
        chunks: huge_chunks,
        part: 0,
        total_parts: 1,
    };
    let raw_single_len = serde_json::to_vec(&huge_entry).unwrap().len();
    assert!(
        raw_single_len > MAX_SINGLE_BATCH_UNCOMPRESSED,
        "test WireChunkEntry must exceed 2 MiB, got {raw_single_len}"
    );
    let mut chunk_map = HashMap::new();
    chunk_map.insert(huge_entry.entity_id.clone(), huge_entry.clone());
    let want = Want {
        project: String::new(),
        want_blobs: Vec::new(),
        want_chunks: vec![huge_entry.entity_id.clone()],
        donor_hits: 0,
    };
    let (batches, n_blobs, n_chunks) = pack_wanted_batches(
        "sync-huge-1",
        "",
        &want,
        &HashMap::new(),
        &chunk_map,
        Codec::Lz4,
        0,
    )
    .expect("oversized WireChunkEntry must split cleanly across batches");
    assert_eq!(n_blobs, 0);
    assert_eq!(n_chunks, 600);
    assert!(
        batches.len() >= 8,
        "expected >= 8 ~256 KiB batches, got {}",
        batches.len()
    );
    let mut unpacked_ords = Vec::new();
    for b in &batches {
        assert!((b.header.uncompressed_len as usize) <= MAX_SINGLE_BATCH_UNCOMPRESSED);
        for item in b.unpack().unwrap() {
            if let crate::sync_wire::BatchItem::Chunks(part_entry) = item {
                assert!(part_entry.total_parts > 1);
                for ch in part_entry.chunks {
                    unpacked_ords.push(ch.ord);
                }
            }
        }
    }
    unpacked_ords.sort();
    assert_eq!(unpacked_ords, (0..600).collect::<Vec<_>>());

    // Part C (when live Postgres is configured): verify multi-part Manifest + multi-part
    // split WireChunkEntry reassemble and commit completely into Postgres!
    if let Some(t) = throwaway("multipart") {
        let pg = &t.0;
        let (mut cli, mut srv) = UnixStream::pair().unwrap();
        let batches_send = batches.clone();
        let huge_id = huge_entry.entity_id.clone();
        let huge_ck = huge_entry.content_key.clone();
        let cli_t = std::thread::spawn(move || {
            let hello = crate::sync_wire::Hello {
                sync_id: "sync-huge-1".into(),
                resume_sync_id: None,
                scrub_version: crate::sync_wire::SCRUB_VERSION.into(),
                roots: Vec::new(),
                projects: Vec::new(),
                memory_digest: String::new(),
                session_digest: "sess-digest-huge".into(),
            };
            write_msg(&mut cli, &SyncMsg::Hello(hello)).unwrap();
            let Some(SyncMsg::HelloAck(ack)) = read_msg(&mut cli).unwrap() else {
                panic!("expected HelloAck");
            };
            assert!(ack.accepted);

            // Send side manifest in 2 explicit parts (part 0 + part 1 final).
            let m0 = Manifest {
                sync_id: "sync-huge-1".into(),
                project: String::new(),
                tree_digest: "side-dig".into(),
                part: 0,
                final_part: false,
                entities: Vec::new(),
                ..Default::default()
            };
            let m1 = Manifest {
                sync_id: "sync-huge-1".into(),
                project: String::new(),
                tree_digest: "side-dig".into(),
                part: 1,
                final_part: true,
                entities: vec![WireEntity {
                    id: huge_id.clone(),
                    corpus: "session".into(),
                    kind: "session".into(),
                    name: "huge-session-1".into(),
                    content_key: huge_ck,
                    title: "Huge Session".into(),
                    wants_chunks: true,
                    ..Default::default()
                }],
                ..Default::default()
            };
            write_msg(&mut cli, &SyncMsg::Manifest(m0)).unwrap();
            write_msg(&mut cli, &SyncMsg::Manifest(m1)).unwrap();
            let Some(SyncMsg::Want(w)) = read_msg(&mut cli).unwrap() else {
                panic!("expected Want");
            };
            assert_eq!(w.want_chunks, vec![huge_id]);
            for b in batches_send {
                write_msg(&mut cli, &SyncMsg::BlobBatch(b)).unwrap();
                let Some(SyncMsg::BatchAck(_)) = read_msg(&mut cli).unwrap() else {
                    panic!("expected BatchAck");
                };
            }
            write_msg(
                &mut cli,
                &SyncMsg::ProjectCommit(crate::sync_wire::ProjectCommit {
                    sync_id: "sync-huge-1".into(),
                    project: String::new(),
                    tree_digest: "side-dig".into(),
                    is_final: true,
                    prune_missing: false,
                }),
            )
            .unwrap();
            let Some(SyncMsg::CommitAck(cack)) = read_msg(&mut cli).unwrap() else {
                panic!("expected CommitAck");
            };
            assert_eq!(cack.chunks_written, 600);
            let _ = cli.shutdown(std::net::Shutdown::Both);
        });
        let ingest = serve_sync_stream(pg, "laptop-2", &mut srv, |_| {}).unwrap();
        cli_t.join().unwrap();
        assert_eq!(ingest.chunks_written, 600);
        let cnt: i64 = pg
            .query(
                "SELECT count(*) FROM chunks WHERE entity_id = 'session:laptop-2:huge-session-1'",
                &[],
            )
            .unwrap()[0]
            .get(0);
        assert_eq!(
            cnt, 600,
            "all 600 split chunks must reassemble into Postgres"
        );
    }
}

/// Regression test for Defect #8:
/// 1. If a file is edited between interrupted staging and resume (same `sync_id`),
///    hub MUST NOT reuse stale v1 chunks — it must request and commit v2 chunks!
/// 2. If a file is edited after a dropped `COMMIT_ACK` (same `resume_sync_id ==
///    last_committed_sync_id`), hub MUST NOT short-circuit `already_committed: true`
///    — it must sync the new deltas!
#[test]
fn resume_rejects_stale_v1_chunks_and_already_committed_checks_digests() {
    let Some(t) = throwaway("resumestale") else {
        return;
    };
    let pg = &t.0;

    let edge = tempfile::tempdir().unwrap();
    let root = edge.path().join("dev");
    write_file(
        &root,
        "alpha/src/app.rs",
        b"//! V1 initial.\npub fn version_one_initial() {}\n",
    );
    let mut ix = Index::open(&edge.path().join("index.db")).unwrap();
    add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();

    let cp = edge.path().join("cp.json");
    let opts = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        run_crawl: false,
        checkpoint_path: Some(cp.clone()),
        data_dir: edge.path().to_path_buf(),
        ..Default::default()
    };

    // Initial push commits v1.
    let (p0, i0) = sync_pair(
        pg,
        "laptop-2",
        &mut ix,
        &Config::default(),
        &opts,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert_eq!(p0.projects_pushed, 1);
    let committed_id = i0.sync_id.clone();

    // Part A: Edit to v1_staged, pre-stage v1_staged's chunks under `S_STALE_TEST`,
    // then edit to v2 BEFORE resuming with `S_STALE_TEST`!
    write_file(
        &root,
        "alpha/src/app.rs",
        b"//! V1 staged.\npub fn stale_v1_must_not_appear() {}\n",
    );
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    let proj = list_projects(&ix.conn).unwrap().pop().unwrap();
    let prep_v1 = prepare_project(&ix.conn, &proj, &Config::default(), "S_STALE_TEST").unwrap();
    let v1_chunk_entry = prep_v1.chunks.get("alpha:src/app.rs").unwrap().clone();
    let v1_batch = BlobBatch::pack(
        "S_STALE_TEST",
        "alpha",
        0,
        &[crate::sync_wire::BatchItem::Chunks(v1_chunk_entry)],
        Codec::Lz4,
    )
    .unwrap();
    let mut staged = HashSet::new();
    crate::ingest::stage_batch(pg, "laptop-2", &v1_batch, &mut staged).unwrap();

    // Now edit file to v2 before resuming with the SAME `S_STALE_TEST` sync_id!
    write_file(
        &root,
        "alpha/src/app.rs",
        b"//! V2 fresh.\npub fn fresh_v2_must_be_stored() {}\n",
    );
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    PushCheckpoint {
        hub_host: "hub".into(),
        sync_id: "S_STALE_TEST".into(),
        completed_projects: Vec::new(),
    }
    .save(&cp)
    .unwrap();

    let (p_res, i_res) = sync_pair(
        pg,
        "laptop-2",
        &mut ix,
        &Config::default(),
        &opts,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert!(p_res.resume_accepted);
    assert!(i_res.resume_accepted);
    assert!(
        p_res.chunks_sent >= 1,
        "hub MUST request v2 chunks instead of reusing stale v1 staged chunks!"
    );

    let stored_chunks: Vec<String> = pg
        .query(
            "SELECT text FROM chunks WHERE entity_id = 'laptop-2/alpha:src/app.rs'",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    let joined = stored_chunks.join("\n");
    assert!(
        joined.contains("fresh_v2_must_be_stored"),
        "expected v2 chunks in Postgres, got: {joined}"
    );
    assert!(
        !joined.contains("stale_v1_must_not_appear"),
        "stale v1 chunks leaked into Postgres under v2 chunk_key! {joined}"
    );

    // Part B: Simulate dropped COMMIT_ACK (`resume_sync_id == last_committed_sync_id`)
    // followed by a local edit to v3 before retrying!
    let last_committed = i_res.sync_id.clone();
    assert_ne!(last_committed, committed_id);
    write_file(
        &root,
        "alpha/src/app.rs",
        b"//! V3 after dropped commit ack.\npub fn v3_post_dropped_ack() {}\n",
    );
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    PushCheckpoint {
        hub_host: "hub".into(),
        sync_id: last_committed,
        completed_projects: Vec::new(),
    }
    .save(&cp)
    .unwrap();

    let (p_v3, i_v3) = sync_pair(
        pg,
        "laptop-2",
        &mut ix,
        &Config::default(),
        &opts,
        Arc::new(Mutex::new(Vec::new())),
    );
    assert!(
        !p_v3.already_committed,
        "must NOT short-circuit already_committed when project tree_digest moved!"
    );
    assert!(!i_v3.already_committed);
    assert_eq!(p_v3.projects_pushed, 1);

    let v3_text: String = pg
        .query(
            "SELECT string_agg(text, '\n') FROM chunks WHERE entity_id = 'laptop-2/alpha:src/app.rs'",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert!(
        v3_text.contains("v3_post_dropped_ack"),
        "v3 edit after dropped COMMIT_ACK was lost! {v3_text}"
    );
}

/// Regression test for Defect #10:
/// 1. `prepare_side` scrubs `ch.heading` and fallback `note.body` (in addition to
///    `title`/`seed`/`ch.text`).
/// 2. `ingest.rs` rejects `work`/`concept`/`friction` corpora and deletes `labels`
///    ONLY for `up`-updated entity IDs so a remote manifest can never erase hub
///    `work:`/`concept:`/`friction:` (or any other hub-owned entity's) labels.
#[test]
fn side_corpus_scrubs_heading_and_body_and_ingest_protects_hub_labels() {
    use crate::sync_wire::{
        Hello, Manifest, ProjectCommit, SCRUB_VERSION, WireChunkEntry, WireEntity, WireLabel,
        read_msg,
    };

    // Part A: Pure scrub test for `ch.heading` & fallback `note.body`.
    let t = tempfile::tempdir().unwrap();
    let fake_tok_h = format!(
        "{}{}",
        "sk-ant-api03-", "HEADINGSECRET1234567890abcdefghij12"
    );
    let fake_tok_b = format!(
        "{}{}",
        "sk-ant-api03-", "BODYSECRET1234567890abcdefghij12345"
    );
    let mem_dir = t.path().join("mem");
    write_file(
        &mem_dir,
        "heading-secret.md",
        format!("# Heading with {fake_tok_h}\n\nBody with {fake_tok_b}.\n").as_bytes(),
    );
    let side = prepare_side(
        &Config::default(),
        &[],
        &[mem_dir],
        t.path(),
        &[],
        "sync-scrub-10",
    );
    let mut wire = Vec::new();
    write_msg(&mut wire, &SyncMsg::Manifest(side.manifest.clone())).unwrap();
    for entry in side.chunks.values() {
        let b = BlobBatch::pack(
            "sync-scrub-10",
            "",
            0,
            &[crate::sync_wire::BatchItem::Chunks(entry.clone())],
            Codec::Raw,
        )
        .unwrap();
        write_msg(&mut wire, &SyncMsg::BlobBatch(b)).unwrap();
    }
    let wire_s = String::from_utf8_lossy(&wire);
    assert!(
        !wire_s.contains(&fake_tok_h),
        "secret leaked in chunk heading!"
    );
    assert!(!wire_s.contains(&fake_tok_b), "secret leaked in note body!");
    assert!(wire_s.contains("[redacted:"), "expected redaction markers");

    // Part B (Postgres): Hub `work:`/`concept:`/`friction:` entities & labels must be
    // 100% untouchable by any remote manifest or BLOB_BATCH!
    let Some(tw) = throwaway("labeliso") else {
        return;
    };
    let pg = &tw.0;

    // Seed hub-local `work:hub-t1` and `concept:auth` with labels.
    pg.execute(
        "INSERT INTO entities (id, corpus, kind, project, name, origin_host)
         VALUES ('work:hub-t1', 'work', 'task', '', 'hub-t1', ''),
                ('concept:auth', 'concept', 'concept', '', 'auth', ''),
                ('friction:hub-f1', 'friction', 'report', '', 'hub-f1', '')",
        &[],
    )
    .unwrap();
    pg.execute(
        "INSERT INTO labels (entity_id, label, norm, compact, kind, origin, weight, evidence)
         VALUES ('work:hub-t1', 'hub-task-label', 'hub task label', 'hubtasklabel', 'tag', 'hub', 1.0, ''),
                ('concept:auth', 'hub-concept-label', 'hub concept label', 'hubconceptlabel', 'tag', 'hub', 1.0, ''),
                ('friction:hub-f1', 'hub-friction-label', 'hub friction label', 'hubfrictionlabel', 'tag', 'hub', 1.0, '')",
        &[],
    )
    .unwrap();

    // `stage_batch` must refuse `work`/`concept`/`friction` chunks.
    let bad_batch = BlobBatch::pack(
        "sync-bad-corpus",
        "",
        0,
        &[crate::sync_wire::BatchItem::Chunks(WireChunkEntry {
            entity_id: "work:hub-t1".into(),
            content_key: "ck1".into(),
            chunk_key: "ck1|v1".into(),
            corpus: "work".into(),
            chunks: Vec::new(),
            part: 0,
            total_parts: 1,
        })],
        Codec::Raw,
    )
    .unwrap();
    let mut sk = HashSet::new();
    assert!(
        crate::ingest::stage_batch(pg, "laptop-2", &bad_batch, &mut sk).is_err(),
        "stage_batch must refuse work corpus chunks"
    );

    // Crafted remote manifest attempts to overwrite `work:hub-t1`, `concept:auth`, `friction:hub-f1`
    // and wipe their labels while legitimately pushing a valid memory note.
    let (mut cli, mut srv) = UnixStream::pair().unwrap();
    let cli_t = std::thread::spawn(move || {
        write_msg(
            &mut cli,
            &SyncMsg::Hello(Hello {
                sync_id: "sync-attack-1".into(),
                resume_sync_id: None,
                scrub_version: SCRUB_VERSION.into(),
                roots: Vec::new(),
                projects: Vec::new(),
                memory_digest: "m1".into(),
                session_digest: String::new(),
            }),
        )
        .unwrap();
        let Some(SyncMsg::HelloAck(_)) = read_msg(&mut cli).unwrap() else {
            panic!("expected HelloAck");
        };
        let attack = Manifest {
            sync_id: "sync-attack-1".into(),
            project: String::new(),
            tree_digest: "t1".into(),
            part: 0,
            final_part: true,
            entities: vec![
                WireEntity {
                    id: "work:hub-t1".into(),
                    corpus: "work".into(),
                    kind: "task".into(),
                    name: "spoofed".into(),
                    labels: vec![WireLabel {
                        label: "spoofed-label".into(),
                        norm: "spoofed label".into(),
                        compact: "spoofedlabel".into(),
                        kind: "tag".into(),
                        origin: "remote".into(),
                        weight: 1.0,
                        evidence: String::new(),
                    }],
                    ..Default::default()
                },
                WireEntity {
                    id: "concept:auth".into(),
                    corpus: "concept".into(),
                    kind: "concept".into(),
                    name: "spoofed".into(),
                    ..Default::default()
                },
                WireEntity {
                    id: "friction:hub-f1".into(),
                    corpus: "friction".into(),
                    kind: "report".into(),
                    name: "spoofed".into(),
                    ..Default::default()
                },
                // Also try spoofing corpus="memory" with id="work:hub-t1"!
                WireEntity {
                    id: "work:hub-t1".into(),
                    corpus: "memory".into(),
                    kind: "note".into(),
                    name: "disguised".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        write_msg(&mut cli, &SyncMsg::Manifest(attack)).unwrap();
        let Some(SyncMsg::Want(_)) = read_msg(&mut cli).unwrap() else {
            panic!("expected Want");
        };
        write_msg(
            &mut cli,
            &SyncMsg::ProjectCommit(ProjectCommit {
                sync_id: "sync-attack-1".into(),
                project: String::new(),
                tree_digest: "t1".into(),
                is_final: true,
                prune_missing: false,
            }),
        )
        .unwrap();
        let Some(SyncMsg::CommitAck(_)) = read_msg(&mut cli).unwrap() else {
            panic!("expected CommitAck");
        };
        let _ = cli.shutdown(std::net::Shutdown::Both);
    });
    serve_sync_stream(pg, "laptop-2", &mut srv, |_| {}).unwrap();
    cli_t.join().unwrap();

    // Every single hub label must still be intact!
    let labels: Vec<(String, String)> = pg
        .query(
            "SELECT entity_id, label FROM labels ORDER BY entity_id",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        labels,
        vec![
            ("concept:auth".to_string(), "hub-concept-label".to_string()),
            (
                "friction:hub-f1".to_string(),
                "hub-friction-label".to_string()
            ),
            ("work:hub-t1".to_string(), "hub-task-label".to_string()),
        ],
        "remote manifest tampered with hub labels!"
    );
}
