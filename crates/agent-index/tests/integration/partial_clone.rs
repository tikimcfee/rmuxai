//! Crawling partial clones: reads never fetch, and a project whose old
//! history isn't local is still read.

use std::path::Path;
use std::process::Command;

use agent_index::crawl::{CrawlOptions, crawl};
use agent_index::db::Index;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "noreply@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "noreply@example.com")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A repo with history (a pure rename, an edited rename, files that change
/// together), served with filters allowed.
fn source(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-q", "-b", "main"]);
    git(dir, &["config", "uploadpack.allowFilter", "true"]);
    git(dir, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    for i in 1..=3 {
        let text: String = (0..200).map(|n| format!("line {i} {n}\n")).collect();
        std::fs::write(dir.join(format!("f{i}.rs")), text).unwrap();
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "first"]);
    for i in 0..3 {
        std::fs::write(dir.join("a.rs"), format!("pub fn a() {{ {i}; }}\n")).unwrap();
        std::fs::write(dir.join("b.rs"), format!("pub fn b() {{ {i}; }}\n")).unwrap();
        git(dir, &["add", "."]);
        git(dir, &["commit", "-q", "-m", &format!("change {i}")]);
    }
}

/// Clones `src` into `dst` with `filter`.
fn clone(src: &Path, dst: &Path, filter: &str) {
    let url = format!("file://{}", src.display());
    git(
        dst.parent().unwrap(),
        &[
            "clone",
            "-q",
            &format!("--filter={filter}"),
            &url,
            dst.to_str().unwrap(),
        ],
    );
}

/// Blobless and treeless clones crawl with no error and nothing fetched
/// (their promisor is gone before the crawls that rename): a pure rename
/// is followed, an edited one reads as removed and added.
#[test]
fn partial_clones_crawl_without_fetching() {
    let _path_guard = crate::PATH_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(tmp.path()).unwrap();
    let up = base.join("upstream");
    source(&up);
    let root = base.join("dev");
    std::fs::create_dir_all(&root).unwrap();
    let blobless = root.join("blobless");
    let treeless = root.join("treeless");
    clone(&up, &blobless, "blob:none");
    clone(&up, &treeless, "tree:0");

    let mut ix = Index::open(&base.join("index.db")).unwrap();
    agent_index::roots::add_root(&ix, &root, "full").unwrap();
    let rebuild = CrawlOptions {
        rebuild: true,
        ..Default::default()
    };
    let r = crawl(&mut ix, &rebuild).unwrap();
    for p in &r.projects {
        assert!(p.error.is_empty() && p.files > 0, "{p:#?}");
    }

    // Upstream renames f1 (as is) and f2 (edited); the clones pull it, then
    // the promisor goes, so any fetch from here on fails.
    git(&up, &["mv", "f1.rs", "g1.rs"]);
    git(&up, &["mv", "f2.rs", "g2.rs"]);
    let mut g2 = std::fs::read_to_string(up.join("g2.rs")).unwrap();
    g2.push_str("// an edit\n");
    std::fs::write(up.join("g2.rs"), g2).unwrap();
    git(&up, &["add", "."]);
    git(&up, &["commit", "-q", "-m", "renames"]);
    for c in [&blobless, &treeless] {
        git(c, &["pull", "-q", "--ff-only"]);
    }
    std::fs::rename(&up, base.join("gone")).unwrap();

    let r = crawl(&mut ix, &rebuild).unwrap();
    for name in ["blobless", "treeless"] {
        let p = r.projects.iter().find(|p| p.name == name).unwrap();
        assert!(p.error.is_empty(), "{p:#?}");
        assert!(p.commits_since > 0, "{p:#?}");
    }
    let b = r.projects.iter().find(|p| p.name == "blobless").unwrap();
    assert_eq!(b.renamed, 1, "only the exact rename: {b:#?}");
    assert!(b.cochange && !b.history_missing, "{b:#?}");
    // The treeless clone lacks old trees: its co-change waits, said so.
    let t = r.projects.iter().find(|p| p.name == "treeless").unwrap();
    assert!(t.history_missing && !t.cochange, "{t:#?}");
    // Stamped, so the next crawl doesn't run the failing history again.
    let r = crawl(&mut ix, &CrawlOptions::default()).unwrap();
    let t = r.projects.iter().find(|p| p.name == "treeless").unwrap();
    assert!(t.error.is_empty() && !t.history_missing, "{t:#?}");
    for id in ["blobless:g1.rs", "blobless:g2.rs", "treeless:g2.rs"] {
        assert!(
            agent_index::model::get(&ix.conn, id).unwrap().is_some(),
            "{id}"
        );
    }
}
