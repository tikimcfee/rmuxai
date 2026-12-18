//! A project whose git fails mid-crawl is left as it was.
//!
//! Serialized via `crate::PATH_LOCK` and restored on drop so the fake `git`
//! shim on `PATH` never leaks into sibling integration tests.

use std::path::Path;
use std::process::Command;

use agent_index::crawl::{CrawlOptions, CrawlReport, crawl};
use agent_index::db::Index;
use rusqlite::params;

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

fn write(dir: &Path, rel: &str, text: &str) {
    let p = dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, text).unwrap();
}

fn commit(dir: &Path, msg: &str) {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", msg]);
}

struct PathGuard(std::ffi::OsString);

impl Drop for PathGuard {
    fn drop(&mut self) {
        // SAFETY: caller holds `crate::PATH_LOCK` for the lifetime of this guard.
        unsafe { std::env::set_var("PATH", &self.0) };
    }
}

/// Puts a fake `git` first on PATH until the returned guard is dropped: in `dir`
/// (named after `-C`) it fails (exit 2) a call whose arguments include the
/// word in `fail_arg` (the file; empty: none), and runs the real git for
/// every other call.
fn install_shim(shim_dir: &Path, dir: &Path, fail_arg: &Path) -> PathGuard {
    use std::os::unix::fs::PermissionsExt as _;
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let real = std::env::split_paths(&old_path)
        .map(|d| d.join("git"))
        .find(|p| p.is_file())
        .expect("git on PATH");
    let script = shim_dir.join("git");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n\
             arg=$(cat {fail_arg:?} 2>/dev/null)\n\
             if [ -n \"$arg\" ]; then\n\
               case \" $* \" in *\" {dir} \"*)\n\
                 case \" $* \" in *\" $arg \"*) echo 'shim: failing' >&2; exit 2 ;; esac ;;\n\
               esac\n\
             fi\n\
             exec {real:?} \"$@\"\n",
            dir = dir.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut paths = vec![shim_dir.to_path_buf()];
    paths.extend(std::env::split_paths(&old_path));
    // SAFETY: serialized via `crate::PATH_LOCK` across all tests in this binary.
    unsafe { std::env::set_var("PATH", std::env::join_paths(paths).unwrap()) };
    PathGuard(old_path)
}

/// What the index holds of a project: its row, its entities' keys and its
/// co-change edges.
fn held(ix: &Index, project: &str) -> String {
    let c = &ix.conn;
    let row: String = c
        .query_row(
            "SELECT is_git || '|' || root_commit || '|' || remote || '|' || last_commit || '|' || cochange_commit || '|' || crawled_depth FROM projects WHERE name = ?",
            params![project],
            |r| r.get(0),
        )
        .unwrap();
    let keys: String = c
        .query_row(
            "SELECT coalesce(group_concat(id || '=' || content_key, ','), '') FROM (SELECT id, content_key FROM entities WHERE project = ? ORDER BY id)",
            params![project],
            |r| r.get(0),
        )
        .unwrap();
    let cochange: i64 = c
        .query_row(
            "SELECT count(*) FROM edges WHERE kind = 'co-changes' AND source LIKE ? || ':%'",
            params![project],
            |r| r.get(0),
        )
        .unwrap();
    format!("{row}\n{keys}\nco-changes {cochange}")
}

fn rebuild(ix: &mut Index) -> CrawlReport {
    crawl(
        ix,
        &CrawlOptions {
            rebuild: true,
            ..Default::default()
        },
    )
    .unwrap()
}

/// A project whose git fails mid-crawl (a timeout reads the same) is left
/// exactly as it was and named in the report; the others are crawled; once
/// git answers again, the next crawl reads it.
#[test]
fn a_project_git_cannot_read_is_left_as_it_was() {
    let _path_lock = crate::PATH_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(tmp.path()).unwrap();
    let root = base.join("dev");
    let alpha = root.join("alpha");
    let gamma = root.join("gamma");
    for (dir, name) in [(&alpha, "alpha"), (&gamma, "gamma")] {
        std::fs::create_dir_all(dir).unwrap();
        git(dir, &["init", "-q", "-b", "main"]);
        git(
            dir,
            &[
                "remote",
                "add",
                "origin",
                &format!("https://example.invalid/{name}.git"),
            ],
        );
        write(
            dir,
            "README.md",
            &format!("# {name}\n\nThe {name} project.\n"),
        );
        write(dir, "src/a.rs", "pub fn a() {}\n");
        write(dir, "src/b.rs", "pub fn b() {}\n");
        commit(dir, "first");
        // Files that change together, for co-change edges.
        for i in 0..3 {
            write(dir, "src/a.rs", &format!("pub fn a() {{ {i}; }}\n"));
            write(dir, "src/b.rs", &format!("pub fn b() {{ {i}; }}\n"));
            commit(dir, &format!("change {i}"));
        }
    }
    let mut ix = Index::open(&base.join("index.db")).unwrap();
    agent_index::roots::add_root(&ix, &root, "full").unwrap();
    rebuild(&mut ix);

    // Changes a crawl would write: a commit, and an edit not committed.
    write(&alpha, "src/c.rs", "pub fn c() {}\n");
    commit(&alpha, "second");
    write(&alpha, "src/a.rs", "pub fn edited() {}\n");
    let before = held(&ix, "alpha");

    let shim = base.join("shim");
    std::fs::create_dir_all(&shim).unwrap();
    let fail_arg = base.join("fail-arg");
    let _path_guard = install_shim(&shim, &alpha, &fail_arg);
    // Each git call the crawl makes, failing in turn (a rebuild makes the
    // co-change history due too).
    for arg in [
        "--show-toplevel",
        "ls-files",
        "hash-object",
        "--verify",
        "diff",
        "ls-tree",
        "config",
        "rev-list",
        "log",
    ] {
        std::fs::write(&fail_arg, arg).unwrap();
        write(&gamma, "src/extra.rs", &format!("// {arg}\n"));
        let r = rebuild(&mut ix);
        let a = r.projects.iter().find(|p| p.name == "alpha").unwrap();
        assert!(
            a.error.contains("shim: failing"),
            "a failing `git {arg}`: {a:#?}"
        );
        assert_eq!(
            held(&ix, "alpha"),
            before,
            "a failing `git {arg}` wrote alpha"
        );
        let g = r.projects.iter().find(|p| p.name == "gamma").unwrap();
        assert!(g.error.is_empty() && g.files > 0, "{g:#?}");
    }

    // git answers again: alpha is read.
    std::fs::write(&fail_arg, "").unwrap();
    let r = rebuild(&mut ix);
    let a = r.projects.iter().find(|p| p.name == "alpha").unwrap();
    assert!(a.error.is_empty(), "{a:#?}");
    assert_ne!(held(&ix, "alpha"), before);
    assert_eq!(
        agent_index::roots::get_project(&ix.conn, "alpha")
            .unwrap()
            .unwrap()
            .last_commit,
        git(&alpha, &["rev-parse", "HEAD"])
    );
}
