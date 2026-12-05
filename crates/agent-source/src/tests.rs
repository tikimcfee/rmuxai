use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use tempfile::TempDir;

use crate::{BackendKind, GitSource, PersonOnly, Source, normalize_remote, open};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn run_git(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    let out = cmd.arg("-C").arg(dir).args(args).output().expect("run git");
    assert!(
        out.status.success(),
        "git {} failed in {}: {}",
        args.join(" "),
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_scratch_repo() -> (TempDir, PathBuf, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let bare = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    run_git(&bare, &["init", "--bare", "-b", "main"]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(&work, &["config", "user.email", "test@example.invalid"]);
    run_git(&work, &["config", "user.name", "Test User"]);
    run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
    std::fs::write(work.join("README.md"), "hello\n").unwrap();
    std::fs::write(work.join(".gitignore"), "ignored.tmp\n").unwrap();
    run_git(&work, &["add", "README.md", ".gitignore"]);
    run_git(&work, &["commit", "-m", "initial revision"]);
    run_git(&work, &["push", "-u", "origin", "main"]);
    run_git(
        &work,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
        ],
    );
    (tmp, bare, work)
}

#[test]
fn env_scrubbing_ignores_poisoned_git_env_vars() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let bogus = TempDir::new().unwrap();

    // Poison every critical GIT_* variable in the process environment.
    // SAFETY: serialized via ENV_LOCK across all env-mutating tests in this crate.
    unsafe {
        std::env::set_var("GIT_DIR", bogus.path().join("nope.git"));
        std::env::set_var("GIT_WORK_TREE", bogus.path());
        std::env::set_var("GIT_INDEX_FILE", bogus.path().join("bad-index"));
        std::env::set_var("GIT_CONFIG_GLOBAL", bogus.path().join("bad-config"));
        std::env::set_var("GIT_COMMON_DIR", bogus.path().join("bad-common"));
    }

    let result = (|| -> anyhow::Result<()> {
        let src = open(&work)?;
        assert_eq!(src.backend(), BackendKind::Git);
        let head = src.resolve_revision("HEAD")?;
        assert_eq!(head.id.len(), 40);
        assert_eq!(head.subject, "initial revision");
        let wt = src.worktree_state()?;
        assert_eq!(wt.revision, head.id);
        assert!(!wt.has_local_changes);
        assert!(src.is_published(&head.id)?);
        let def = src.published_default_line()?;
        assert_eq!(def.name, "origin/main");
        assert_eq!(def.tip, head.id);
        Ok(())
    })();

    unsafe {
        std::env::remove_var("GIT_DIR");
        std::env::remove_var("GIT_WORK_TREE");
        std::env::remove_var("GIT_INDEX_FILE");
        std::env::remove_var("GIT_CONFIG_GLOBAL");
        std::env::remove_var("GIT_COMMON_DIR");
    }
    result.unwrap();
}

#[test]
fn end_of_options_and_line_validation_refuse_flags_and_rev_expressions() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = open(&work).unwrap();
    let head = src.resolve_revision("HEAD").unwrap();

    // Option-like revision specs must be refused.
    for bad_rev in [
        "",
        "--all",
        "--help",
        "-n1",
        "--exec=touch /tmp/pwn",
        "nonexistent-rev",
    ] {
        assert!(
            src.resolve_revision(bad_rev).is_err(),
            "resolve_revision should refuse {bad_rev:?}"
        );
    }

    // Option-like ancestor/descendant must be refused.
    assert!(src.contains("--all", &head.id).is_err());
    assert!(src.contains(&head.id, "--all").is_err());

    // Line validation refuses rev expressions and option-like names.
    for bad_line in [
        "", "-foo", "--delete", "main~5", "HEAD^", "a..b", "bad name", "foo@{0}",
    ] {
        assert!(
            src.validate_line(bad_line).is_err(),
            "validate_line should refuse {bad_line:?}"
        );
        assert!(
            src.revision_on_line(&head.id, bad_line).is_err(),
            "revision_on_line should refuse {bad_line:?}"
        );
    }

    // Valid line names pass.
    src.validate_line("main").unwrap();
    src.validate_line("feat/source-interface").unwrap();
    assert!(src.revision_on_line(&head.id, "main").unwrap());
}

#[test]
fn refresh_requires_person_only_capability_and_fetches_remote_updates() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, bare, work) = init_scratch_repo();

    // Agent path cannot construct PersonOnly.
    let err = PersonOnly::from_person_check(false).unwrap_err();
    assert!(err.to_string().contains("person-only"));

    // Clone a second checkout and push a new revision to origin/main.
    let other = tmp.path().join("other");
    run_git(
        tmp.path(),
        &["clone", bare.to_str().unwrap(), other.to_str().unwrap()],
    );
    run_git(&other, &["config", "user.email", "test@example.invalid"]);
    run_git(&other, &["config", "user.name", "Test User"]);
    std::fs::write(other.join("README.md"), "updated remotely\n").unwrap();
    run_git(&other, &["add", "README.md"]);
    run_git(&other, &["commit", "-m", "remote update"]);
    run_git(&other, &["push", "origin", "main"]);
    let remote_tip = run_git(&other, &["rev-parse", "HEAD"]);

    let src = open(&work).unwrap();
    let before = src.published_default_line().unwrap();
    assert_ne!(before.tip, remote_tip, "no implicit fetch before refresh");

    // Person-verified capability refreshes origin tracking refs.
    let person = PersonOnly::from_person_check(true).unwrap();
    src.refresh(&person).unwrap();
    let after = src.published_default_line().unwrap();
    assert_eq!(after.name, "origin/main");
    assert_eq!(after.tip, remote_tip);
    assert!(src.contains(&before.tip, &after.tip).unwrap());
}

#[test]
fn worktree_state_counts_skip_worktree_assume_unchanged_and_untracked_as_local_changes() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = open(&work).unwrap();

    // Clean start (even with a .gitignored file present).
    std::fs::write(work.join("ignored.tmp"), "build cache\n").unwrap();
    assert!(!src.worktree_state().unwrap().has_local_changes);
    assert!(src.is_ignored(Path::new("ignored.tmp")));
    assert!(!src.is_ignored(Path::new("README.md")));

    // Untracked non-ignored file -> local changes.
    std::fs::write(work.join("stray.txt"), "new\n").unwrap();
    assert!(src.worktree_state().unwrap().has_local_changes);
    std::fs::remove_file(work.join("stray.txt")).unwrap();
    assert!(!src.worktree_state().unwrap().has_local_changes);

    // Tracked edit -> local changes.
    std::fs::write(work.join("README.md"), "edited\n").unwrap();
    assert!(src.worktree_state().unwrap().has_local_changes);

    // skip-worktree hides edit from `git status`, MUST still count as local changes.
    run_git(&work, &["update-index", "--skip-worktree", "README.md"]);
    assert!(
        src.worktree_state().unwrap().has_local_changes,
        "skip-worktree must be detected as local changes"
    );
    run_git(&work, &["update-index", "--no-skip-worktree", "README.md"]);

    // assume-unchanged hides edit from `git status`, MUST still count as local changes.
    run_git(&work, &["update-index", "--assume-unchanged", "README.md"]);
    assert!(
        src.worktree_state().unwrap().has_local_changes,
        "assume-unchanged must be detected as local changes"
    );
    run_git(
        &work,
        &["update-index", "--no-assume-unchanged", "README.md"],
    );
    run_git(&work, &["checkout", "--", "README.md"]);
    assert!(!src.worktree_state().unwrap().has_local_changes);
}

#[test]
fn published_line_fallback_and_index_dream_helpers_work() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    // Remove origin/HEAD so fallback to origin/main is exercised.
    run_git(&work, &["symbolic-ref", "-d", "refs/remotes/origin/HEAD"]);

    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();
    let head = src.resolve_revision("HEAD").unwrap();
    let def = src.published_default_line().unwrap();
    assert_eq!(def.name, "origin/main");
    assert_eq!(def.tip, head.id);

    // Create a local unpushed line and revision.
    run_git(&work, &["checkout", "-b", "feat-local"]);
    std::fs::write(work.join("feature.txt"), "feature\n").unwrap();
    run_git(&work, &["add", "feature.txt"]);
    run_git(&work, &["commit", "-m", "local feature"]);
    let feat_rev = src.resolve_revision("HEAD").unwrap();
    assert_eq!(feat_rev.subject, "local feature");
    assert!(src.revision_on_line(&feat_rev.id, "feat-local").unwrap());
    assert!(!src.revision_on_line(&feat_rev.id, "main").unwrap());
    assert!(!src.is_published(&feat_rev.id).unwrap());
    assert!(src.contains(&head.id, &feat_rev.id).unwrap());
    assert!(!src.contains(&feat_rev.id, &head.id).unwrap());
    assert!(src.has_revision(&feat_rev.id));
    assert!(!src.has_revision("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"));

    // Index & dream helper parity.
    assert!(GitSource::is_toplevel(&work));
    assert_eq!(GitSource::worktree_of(&work), None);
    assert_eq!(git.current_line().as_deref(), Some("feat-local"));
    assert_eq!(git.root_revision().as_deref(), Some(head.id.as_str()));
    assert_eq!(git.revisions_between(&head.id, &feat_rev.id), 1);
    let files = git.list_files().unwrap();
    assert!(files.iter().any(|f| f.rel == "feature.txt"));
    let hashes = git.hash_paths_no_filters(&["feature.txt".to_string()]);
    assert_eq!(hashes.len(), 1);
    assert_eq!(hashes[0].len(), 40);
    assert_eq!(
        git.hash_file_with_filters(Path::new("feature.txt")),
        Some(hashes[0].clone())
    );
    let ignored =
        git.check_ignored_batch(&[PathBuf::from("ignored.tmp"), PathBuf::from("feature.txt")]);
    assert!(ignored.contains(&PathBuf::from("ignored.tmp")));
    assert!(!ignored.contains(&PathBuf::from("feature.txt")));

    // Linked worktree detection.
    let wt_dir = tmp.path().join("linked-wt");
    run_git(
        &work,
        &["worktree", "add", wt_dir.to_str().unwrap(), "main"],
    );
    assert!(GitSource::is_toplevel(&wt_dir));
    assert_eq!(
        GitSource::worktree_of(&wt_dir),
        Some(std::fs::canonicalize(&work).unwrap())
    );

    // Remote URL normalization.
    assert_eq!(
        normalize_remote("git@github.com:org/repo.git"),
        "github.com/org/repo"
    );
    assert_eq!(
        normalize_remote("https://github.com/Org/Repo.git/"),
        "github.com/org/repo"
    );
    assert_eq!(
        normalize_remote("ssh://git@host:2222/team/proj.git"),
        "host/team/proj"
    );
    assert_eq!(
        normalize_remote("git@host:1password/cli.git"),
        "host/1password/cli"
    );
}
