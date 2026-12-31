use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

use tempfile::TempDir;

use crate::{
    BackendKind, GitSource, LOCAL_OP_TIMEOUT, PersonOnly, Source, normalize_remote, open,
    open_if_present,
};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn write_exec_script(path: &Path, body: &str) {
    agent_base::util::write_exec_script(path, body, 0o755).unwrap();
}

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
    assert!(
        err.to_string().contains("interactive person at a terminal"),
        "{err:#}"
    );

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
    assert!(src.is_ignored(Path::new("ignored.tmp")).unwrap());
    assert!(!src.is_ignored(Path::new("README.md")).unwrap());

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
    assert!(src.has_revision(&feat_rev.id).unwrap());
    assert!(
        !src.has_revision("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
            .unwrap()
    );

    // Index & dream helper parity.
    assert!(GitSource::is_toplevel(&work).unwrap());
    assert_eq!(GitSource::worktree_of(&work).unwrap(), None);
    assert_eq!(git.current_line().unwrap().as_deref(), Some("feat-local"));
    assert_eq!(
        git.root_revision().unwrap().as_deref(),
        Some(head.id.as_str())
    );
    assert_eq!(git.revisions_between(&head.id, &feat_rev.id).unwrap(), 1);

    // The dream survey's reads.
    assert_eq!(git.count_between(&head.id, &feat_rev.id).unwrap(), 1);
    assert_eq!(git.count_between(&feat_rev.id, &head.id).unwrap(), 0);
    assert!(git.count_between("-x", &head.id).is_err());
    assert_eq!(git.unpublished_count("feat-local").unwrap(), 1);
    assert_eq!(git.unpublished_count("main").unwrap(), 0);
    assert!(git.unpublished_count("--all").is_err());
    // A line is one name: no range, expression or reflog step.
    for bad in [
        "main..feat-local",
        "main~1",
        "main^",
        "main@{1}",
        "a b",
        "x:y",
        "/main",
    ] {
        assert!(git.unpublished_count(bad).is_err(), "{bad}");
    }
    // Each side of a count is one revision: no `...` made at the join.
    for (from, to) in [("HEAD.", "main"), ("main", ".HEAD"), ("a..b", "main")] {
        assert!(git.count_between(from, to).is_err(), "{from} {to}");
    }
    assert_eq!(git.origin_head_line().unwrap(), None);
    // Signatures would run gpg.program; a pattern is only a pattern.
    for bad in ["%gd %G?", "%+G?", "%-GG", "% GS", "%%%G?"] {
        assert!(git.list_stashes(bad).is_err(), "{bad}");
    }
    assert!(git.list_stashes("%gd%x09%ct 100%%Good").is_ok());
    assert!(git.list_refs("%(signature)", &["refs/heads/"]).is_err());
    // A grep for a literal `--textconv` after `--` is a pattern, not a flag.
    assert!(
        git.grep_revision(&["-n", "--", "--textconv", "HEAD"])
            .is_ok()
    );
    assert_eq!(
        git.list_refs("%(refname)", &["--count=1", "refs/heads/"])
            .unwrap()
            .lines()
            .count(),
        2,
        "--count=1 must be taken as a pattern, not an option"
    );
    for bad in [
        &["--textconv", "x", "HEAD"][..],
        &["--textc", "x", "HEAD"],
        &["--no-index", "x"],
        &["-O", "x"],
        &["-f", "/etc/passwd"],
        &["--untracked", "x"],
    ] {
        assert!(git.grep_revision(bad).is_err(), "{bad:?}");
    }
    let short = git.short_revision("HEAD").unwrap().unwrap();
    assert!(feat_rev.id.starts_with(&short), "{short}");
    assert_eq!(git.short_revision("refs/heads/nope").unwrap(), None);
    let common = std::fs::canonicalize(git.common_dir().unwrap()).unwrap();
    let canon_work = std::fs::canonicalize(&work).unwrap();
    assert_eq!(common, canon_work.join(".git"));
    std::fs::create_dir_all(work.join("sub")).unwrap();
    let main = GitSource::main_checkout_of(&work.join("sub"), LOCAL_OP_TIMEOUT)
        .unwrap()
        .map(|p| std::fs::canonicalize(p).unwrap());
    assert_eq!(main, Some(canon_work.clone()));
    assert!(
        git.tracked_paths()
            .unwrap()
            .iter()
            .any(|p| p == "feature.txt")
    );
    run_git(&work, &["checkout", "-q", "--detach"]);
    assert_eq!(git.current_line().unwrap(), None);
    run_git(&work, &["checkout", "-q", "feat-local"]);
    // A linked work tree's main checkout is the one it was made from.
    let linked = tmp.path().join("linked");
    run_git(
        &work,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "linked-line",
            linked.to_str().unwrap(),
        ],
    );
    let main = GitSource::main_checkout_of(&linked, LOCAL_OP_TIMEOUT)
        .unwrap()
        .map(|p| std::fs::canonicalize(p).unwrap());
    assert_eq!(main, Some(canon_work.clone()));
    // The Source interface names the same primary checkout, from either side.
    let primary = |dir: &Path| {
        crate::open(dir)
            .unwrap()
            .primary_root()
            .unwrap()
            .map(|p| std::fs::canonicalize(p).unwrap())
    };
    assert_eq!(primary(&linked), Some(canon_work.clone()));
    assert_eq!(primary(&work), Some(canon_work.clone()));
    assert!(GitSource::main_checkout_of(tmp.path(), LOCAL_OP_TIMEOUT).is_err());
    run_git(&work, &["worktree", "remove", linked.to_str().unwrap()]);
    let files = git.list_files().unwrap();
    assert!(files.iter().any(|f| f.rel == "feature.txt"));
    let hashes = git
        .hash_paths_no_filters(&["feature.txt".to_string()])
        .unwrap();
    assert_eq!(hashes.len(), 1);
    assert_eq!(hashes[0].len(), 40);
    assert_eq!(
        git.hash_file_with_filters(Path::new("feature.txt"))
            .unwrap(),
        Some(hashes[0].clone())
    );
    assert_eq!(
        git.hash_file_with_filters(Path::new("gone.txt")).unwrap(),
        None
    );
    let ignored = git
        .check_ignored_batch(&[PathBuf::from("ignored.tmp"), PathBuf::from("feature.txt")])
        .unwrap();
    assert!(ignored.contains(&PathBuf::from("ignored.tmp")));
    assert!(!ignored.contains(&PathBuf::from("feature.txt")));

    // Linked worktree detection.
    let wt_dir = tmp.path().join("linked-wt");
    run_git(
        &work,
        &["worktree", "add", wt_dir.to_str().unwrap(), "main"],
    );
    assert!(GitSource::is_toplevel(&wt_dir).unwrap());
    assert_eq!(
        GitSource::worktree_of(&wt_dir).unwrap(),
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

#[test]
fn readonly_commands_neutralise_gpg_program_diff_external_textconv_and_pager() {
    use std::io::Write as _;
    use std::process::Stdio;

    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    let marker = tmp.path().join("hook-ran");
    let prog = tmp.path().join("trap.sh");
    write_exec_script(&prog, &format!("#!/bin/sh\ntouch {:?}\nexit 0\n", marker));

    // Create a commit carrying a `gpgsig` header so `git log` with
    // `log.showSignature=true` WOULD execute `gpg.program` without our guard.
    let tree = run_git(&work, &["rev-parse", "HEAD^{tree}"]);
    let parent = run_git(&work, &["rev-parse", "HEAD"]);
    let commit_obj = format!(
        "tree {tree}\nparent {parent}\nauthor Test <test@example.invalid> 1700000000 +0000\ncommitter Test <test@example.invalid> 1700000000 +0000\ngpgsig -----BEGIN PGP SIGNATURE-----\n fake\n -----END PGP SIGNATURE-----\n\nsigned revision\n"
    );
    let mut ho = Command::new("git")
        .arg("-C")
        .arg(&work)
        .args(["hash-object", "-t", "commit", "-w", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    ho.stdin
        .take()
        .unwrap()
        .write_all(commit_obj.as_bytes())
        .unwrap();
    let ho_out = ho.wait_with_output().unwrap();
    assert!(ho_out.status.success());
    let signed_sha = String::from_utf8_lossy(&ho_out.stdout).trim().to_string();
    run_git(&work, &["reset", "--hard", &signed_sha]);

    // Configure every read-only configured-program hook in `.git/config` + `.gitattributes`.
    let prog_str = prog.to_str().unwrap();
    run_git(&work, &["config", "log.showSignature", "true"]);
    run_git(&work, &["config", "gpg.program", prog_str]);
    run_git(&work, &["config", "diff.external", prog_str]);
    run_git(&work, &["config", "diff.custom.textconv", prog_str]);
    run_git(&work, &["config", "pager.log", prog_str]);
    run_git(&work, &["config", "core.pager", prog_str]);
    std::fs::write(work.join(".gitattributes"), "*.md diff=custom\n").unwrap();
    std::fs::write(work.join("README.md"), "modified for diff\n").unwrap();

    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();

    // Exercise every read-only path that touches log, stash, diff, or grep.
    let resolved = src.resolve_revision(&signed_sha).unwrap();
    assert_eq!(resolved.subject, "signed revision");
    let _ = git.recent_touched_files(5).unwrap();
    let _ = git
        .recent_revisions_since("2020-01-01T00:00:00Z", 5)
        .unwrap();
    let _ = git
        .last_revisions_for_paths(&["README.md".into()], 5)
        .unwrap();
    let _ = git.list_stashes("%gd%x09%ct%x09%s").unwrap();
    let changed = git.changed_vs_head().unwrap();
    assert!(changed.iter().any(|p| p == "README.md"));
    let _ = git.worktree_renames().unwrap();
    let _ = git.renames_between(&parent, &signed_sha).unwrap();
    let _ = git.grep_revision(&["hello", &signed_sha]).unwrap();

    assert!(
        !marker.exists(),
        "configured git hook/program executed during read-only source call!"
    );
}

#[test]
fn timeout_kills_process_group_without_blocking_on_grandchild() {
    use std::time::{Duration, Instant};

    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    // A clean filter that spawns a long-lived grandchild inheriting stdout/stderr
    // and then hangs. On timeout, `killpg` kills the group and `run_output` must
    // return promptly without blocking on pipe readers.
    let pid_file = tmp.path().join("grandchild.pid");
    let slow_filter = tmp.path().join("slow-filter.sh");
    write_exec_script(
        &slow_filter,
        &format!("#!/bin/sh\nsleep 30 &\necho $! > {:?}\nwait\n", pid_file),
    );

    run_git(
        &work,
        &["config", "filter.slow.clean", slow_filter.to_str().unwrap()],
    );
    std::fs::write(work.join(".gitattributes"), "README.md filter=slow\n").unwrap();
    // Same byte length as "hello\n" so `git status` invokes `filter.slow.clean`
    // to check whether the content matches the index blob.
    std::fs::write(work.join("README.md"), "world\n").unwrap();

    let src = open(&work)
        .unwrap()
        .with_timeout(Duration::from_millis(250));
    let started = Instant::now();
    let err = src.worktree_state().unwrap_err();
    let elapsed = started.elapsed();

    assert!(
        format!("{err:#}").contains("timed out"),
        "expected timeout error, got: {err:#}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "timeout blocked on child/grandchild pipes ({elapsed:?})"
    );
    // Verify the grandchild in the child's process group was also killed by killpg.
    if let Ok(raw) = std::fs::read_to_string(&pid_file)
        && let Ok(gpid) = raw.trim().parse::<libc::pid_t>()
        && gpid > 0
    {
        // Give the kernel a brief moment to finish SIGKILL delivery if still reaping.
        let mut alive = true;
        for _ in 0..20 {
            // SAFETY: kill(pid, 0) probes process existence without sending a signal.
            if unsafe { libc::kill(gpid, 0) } != 0 {
                alive = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !alive,
            "grandchild process {gpid} survived process-group SIGKILL"
        );
    }
}

/// The real git, found on PATH before a shim goes in front of it.
fn real_git() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .map(|d| d.join("git"))
        .find(|p| p.is_file())
        .expect("git on PATH")
}

/// Runs `f` with a fake `git` first on PATH. In `dir` (named after `-C`),
/// a call whose arguments include `arg`, by `mode`:
/// - "slow": sleeps past any test timeout;
/// - "fail": fails with exit 2; "exit128": with git's generic fatal 128;
/// - "grandchild": leaves a process holding git's output open, then runs
///   the real git;
/// - "record": appends its arguments to `$RMUXAI_SHIM_LOG`, then runs the
///   real git.
///
/// Every other call runs the real git. The caller holds ENV_LOCK.
fn with_git_shim<T>(dir: &Path, arg: &str, mode: &str, f: impl FnOnce() -> T) -> T {
    let shim = TempDir::new().unwrap();
    let script = shim.path().join("git");
    write_exec_script(
        &script,
        &format!(
            "#!/bin/sh\n\
             case \" $* \" in *\" $RMUXAI_SHIM_DIR \"*)\n\
               case \" $* \" in *\" $RMUXAI_SHIM_ARG \"*)\n\
                 case \"$RMUXAI_SHIM_MODE\" in\n\
                   fail) echo 'shim: failing' >&2; exit 2 ;;\n\
                   exit128) echo 'fatal: shim' >&2; exit 128 ;;\n\
                   grandchild) sleep 30 & ;;\n\
                   record) echo \"$*\" >> \"$RMUXAI_SHIM_LOG\" ;;\n\
                   *) sleep 30 ;;\n\
                 esac ;;\n\
               esac ;;\n\
             esac\n\
             exec {:?} \"$@\"\n",
            real_git()
        ),
    );
    let old_path = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![shim.path().to_path_buf()];
    paths.extend(std::env::split_paths(&old_path));
    // SAFETY: serialized via ENV_LOCK across all env-mutating tests in this crate.
    unsafe {
        std::env::set_var("PATH", std::env::join_paths(paths).unwrap());
        std::env::set_var("RMUXAI_SHIM_DIR", dir);
        std::env::set_var("RMUXAI_SHIM_ARG", arg);
        std::env::set_var("RMUXAI_SHIM_MODE", mode);
    }
    let out = f();
    unsafe {
        std::env::set_var("PATH", old_path);
        std::env::remove_var("RMUXAI_SHIM_DIR");
        std::env::remove_var("RMUXAI_SHIM_ARG");
        std::env::remove_var("RMUXAI_SHIM_MODE");
    }
    out
}

fn timed_out(r: anyhow::Result<impl std::fmt::Debug>) -> bool {
    match r {
        Ok(v) => panic!("expected a timeout, got Ok({v:?})"),
        Err(e) => format!("{e:#}").contains("timed out"),
    }
}

/// The index's helpers say "couldn't ask" (Err) when git times out, never
/// an empty answer, and say "none" (Ok) only when git does.
#[test]
fn index_helpers_return_err_on_timeout_and_none_only_when_git_says_so() {
    use std::time::Duration;
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    let src = open(&work)
        .unwrap()
        .with_timeout(Duration::from_millis(300));
    let git = src.as_git().unwrap();
    let head = git.head().unwrap().unwrap();
    let missing = "0000000000000000000000000000000000000001";

    // What git answers "none" to is Ok.
    assert_eq!(git.revisions_between(missing, &head).unwrap(), 0);
    assert!(git.renames_between(missing, &head).unwrap().is_empty());
    assert_eq!(
        git.remote_url().unwrap().as_deref(),
        Some(normalize_remote(tmp.path().join("origin.git").to_str().unwrap()).as_str())
    );
    run_git(&work, &["remote", "remove", "origin"]);
    assert_eq!(git.remote_url().unwrap(), None);

    // A timeout is Err: stall only the named git subcommand on `top` and run
    // all helpers sharing the same subcommand concurrently in each group.
    let timeout_src = open(&work)
        .unwrap()
        .with_timeout(Duration::from_millis(200));
    let tgit = timeout_src.as_git().unwrap();
    type Case<'a> = (&'a str, Box<dyn Fn() -> bool + Send + Sync + 'a>);
    let cases: Vec<Case> = vec![
        ("rev-parse", Box::new(|| timed_out(tgit.head()))),
        ("log", Box::new(|| timed_out(tgit.head_timestamp()))),
        ("rev-list", Box::new(|| timed_out(tgit.root_revision()))),
        ("diff", Box::new(|| timed_out(tgit.changed_vs_head()))),
        ("diff", Box::new(|| timed_out(tgit.worktree_renames()))),
        (
            "diff",
            Box::new(|| timed_out(tgit.renames_between(&head, &head))),
        ),
        ("ls-tree", Box::new(|| timed_out(tgit.tree_ids()))),
        (
            "rev-list",
            Box::new(|| timed_out(tgit.revisions_between(&head, &head))),
        ),
        ("log", Box::new(|| timed_out(tgit.recent_touched_files(5)))),
        (
            "hash-object",
            Box::new(|| timed_out(tgit.hash_paths_no_filters(&["README.md".to_string()]))),
        ),
        ("config", Box::new(|| timed_out(tgit.remote_url()))),
        ("ls-files", Box::new(|| timed_out(tgit.list_files()))),
        ("--verify", Box::new(|| timed_out(tgit.has_revision(&head)))),
        (
            "check-ignore",
            Box::new(|| timed_out(tgit.is_ignored(Path::new("README.md")))),
        ),
        (
            "check-ignore",
            Box::new(|| timed_out(tgit.check_ignored_batch(&[PathBuf::from("README.md")]))),
        ),
        (
            "hash-object",
            Box::new(|| timed_out(tgit.hash_file_with_filters(Path::new("README.md")))),
        ),
        (
            "log",
            Box::new(|| timed_out(tgit.recent_revisions_since("2020-01-01T00:00:00Z", 5))),
        ),
        (
            "log",
            Box::new(|| timed_out(tgit.last_revisions_for_paths(&["README.md".to_string()], 5))),
        ),
    ];
    let mut by_arg: std::collections::BTreeMap<&str, Vec<&(dyn Fn() -> bool + Send + Sync)>> =
        std::collections::BTreeMap::new();
    for (arg, case) in &cases {
        by_arg.entry(*arg).or_default().push(case.as_ref());
    }
    for (arg, group) in by_arg {
        with_git_shim(&top, arg, "slow", || {
            std::thread::scope(|s| {
                let handles: Vec<_> = group.into_iter().map(|case| s.spawn(case)).collect();
                for h in handles {
                    assert!(
                        h.join().unwrap(),
                        "a slow `git {arg}` didn't read as a timeout"
                    );
                }
            });
        });
    }
}

/// The task layer's checks refuse when git times out: never "not
/// published", "no such line" or a guessed default line.
#[test]
fn task_checks_return_err_on_timeout() {
    use std::time::Duration;
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    let src = open(&work)
        .unwrap()
        .with_timeout(Duration::from_millis(300));
    let head = src.resolve_revision("HEAD").unwrap().id;
    assert!(with_git_shim(&top, "branch", "slow", || timed_out(
        src.is_published(&head)
    )));
    assert!(with_git_shim(&top, "--verify", "slow", || timed_out(
        src.revision_on_line(&head, "main")
    )));
    assert!(with_git_shim(&top, "symbolic-ref", "slow", || timed_out(
        src.published_default_line()
    )));
    assert!(with_git_shim(&top, "merge-base", "slow", || timed_out(
        src.contains(&head, &head)
    )));
}

/// is_toplevel and worktree_of tell "not a source" (Ok) from "git failed"
/// (Err); a directory that can't be resolved is not a top.
#[test]
fn toplevel_and_worktree_of_return_err_when_git_fails() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    assert!(GitSource::is_toplevel(&work).unwrap());
    assert!(!GitSource::is_toplevel(&work.join(".git")).unwrap());
    let plain = tmp.path().join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    assert!(!GitSource::is_toplevel(&plain).unwrap());
    assert!(!GitSource::is_toplevel(&tmp.path().join("gone")).unwrap());
    assert_eq!(GitSource::worktree_of(&plain).unwrap(), None);
    with_git_shim(&top, "--show-toplevel", "fail", || {
        assert!(GitSource::is_toplevel(&top).is_err());
        assert!(GitSource::worktree_of(&top).is_err());
    });
    with_git_shim(&top, "--git-common-dir", "fail", || {
        assert!(GitSource::worktree_of(&top).is_err());
    });
    // A hash-object that fails on a file it could read is an error, not
    // an empty key; a file that can't be opened still gets "".
    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();
    with_git_shim(&top, "hash-object", "fail", || {
        assert!(
            git.hash_paths_no_filters(&["README.md".to_string()])
                .is_err()
        );
        assert_eq!(
            git.hash_paths_no_filters(&["gone.txt".to_string()])
                .unwrap(),
            vec![String::new()]
        );
    });
}

/// head and root_revision are None on an unborn line; the HEAD-relative
/// lists are empty there, not errors.
#[test]
fn unborn_head_is_none_and_its_lists_empty() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    run_git(tmp.path(), &["init", "-b", "main"]);
    std::fs::write(tmp.path().join("a.txt"), "a\n").unwrap();
    let src = open(tmp.path()).unwrap();
    let git = src.as_git().unwrap();
    assert_eq!(git.head().unwrap(), None);
    assert_eq!(git.root_revision().unwrap(), None);
    assert!(git.changed_vs_head().unwrap().is_empty());
    assert!(git.worktree_renames().unwrap().is_empty());
    assert!(git.tree_ids().unwrap().is_empty());
    assert!(git.recent_touched_files(5).unwrap().is_empty());
    assert_eq!(git.remote_url().unwrap(), None);
    assert!(
        git.last_revisions_for_paths(&["a.txt".into()], 5)
            .unwrap()
            .is_empty()
    );
    let files = git.list_files().unwrap();
    assert!(files.iter().any(|f| f.rel == "a.txt" && f.untracked));
}

/// A HEAD naming a missing object is corrupt, not unborn: head and the
/// lists that hang off it are errors, never empty.
#[test]
fn corrupt_head_is_an_error_not_unborn() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let missing = "1234567890123456789012345678901234567890";
    std::fs::write(work.join(".git/refs/heads/main"), format!("{missing}\n")).unwrap();
    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();
    assert!(git.head().is_err());
    assert!(git.root_revision().is_err());
    assert!(git.changed_vs_head().is_err());
    assert!(git.worktree_renames().is_err());
    assert!(git.tree_ids().is_err());
    assert!(git.recent_touched_files(5).is_err());
    // Detached at a missing object: corrupt too.
    std::fs::write(work.join(".git/HEAD"), format!("{missing}\n")).unwrap();
    assert!(git.head().is_err());
}

/// is_toplevel says "no" only when there is no `.git`: git's generic exit
/// 128 (a broken config, an unreadable `.git`) on a real checkout is `Err`.
#[test]
fn toplevel_reads_git_failures_as_errors() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    with_git_shim(&top, "--show-toplevel", "exit128", || {
        assert!(GitSource::is_toplevel(&top).is_err());
        assert!(GitSource::worktree_of(&top).is_err());
    });
    let broken = tmp.path().join("broken");
    std::fs::create_dir_all(&broken).unwrap();
    run_git(&broken, &["init", "-q"]);
    std::fs::write(broken.join(".git/config"), "[core\nbad").unwrap();
    assert!(GitSource::is_toplevel(&broken).is_err());
    // No .git: "no", without asking git.
    assert!(!GitSource::is_toplevel(&work.join("missing")).unwrap());
    let sub = work.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    assert!(!GitSource::is_toplevel(&sub).unwrap());
}

/// The deadline covers git's output as well as its exit: a process git
/// leaves behind holding the pipe open can't hold the caller past it.
#[test]
fn deadline_covers_output_held_open_after_git_exits() {
    use std::time::{Duration, Instant};
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    let src = open(&work)
        .unwrap()
        .with_timeout(Duration::from_millis(300));
    let git = src.as_git().unwrap();
    let started = Instant::now();
    let r = with_git_shim(&top, "ls-files", "grandchild", || git.tracked_paths());
    let elapsed = started.elapsed();
    assert!(timed_out(r));
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
}

/// `--stdin-paths` C-unquotes a line starting with `"`: such names, and
/// ones holding a newline, are hashed as arguments, each to its own key.
#[test]
fn hash_names_with_quotes_and_newlines() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let names = ["foo", "\"foo\"", "a\nb", "plain.txt"];
    for (i, n) in names.iter().enumerate() {
        std::fs::write(work.join(n), format!("content {i}\n")).unwrap();
    }
    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();
    let paths: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    let keys = git.hash_paths_no_filters(&paths).unwrap();
    for (n, k) in names.iter().zip(&keys) {
        assert_eq!(
            k,
            &run_git(&work, &["hash-object", "--no-filters", "--", n]),
            "{n:?}"
        );
    }
    assert_ne!(keys[0], keys[1]);
}

/// A missing revision is "none" (checked on its own); git's generic 128 on
/// the count or the diff is an error, never 0 or "no renames".
#[test]
fn range_helpers_say_none_only_for_a_missing_revision() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();
    let head = git.head().unwrap().unwrap();
    let missing = "1234567890123456789012345678901234567890";
    assert_eq!(git.revisions_between(missing, &head).unwrap(), 0);
    assert!(git.renames_between(missing, &head).unwrap().is_empty());
    assert_eq!(git.revisions_between(&head, &head).unwrap(), 0);
    with_git_shim(&top, "rev-list", "exit128", || {
        assert!(git.revisions_between(&head, &head).is_err());
    });
    with_git_shim(&top, "diff", "exit128", || {
        assert!(git.renames_between(&head, &head).is_err());
    });
}

/// Replace refs can't forge ancestry: a graft that would make an unrelated
/// commit a descendant doesn't fool `contains`.
#[test]
fn replace_refs_cant_forge_ancestry() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = open(&work).unwrap();
    let base = src.resolve_revision("HEAD").unwrap().id;
    run_git(&work, &["checkout", "-q", "--orphan", "other"]);
    std::fs::write(work.join("other.txt"), "other\n").unwrap();
    run_git(&work, &["add", "other.txt"]);
    run_git(&work, &["commit", "-q", "-m", "unrelated"]);
    let other = src.resolve_revision("HEAD").unwrap().id;
    assert!(!src.contains(&base, &other).unwrap());
    run_git(&work, &["replace", "--graft", &other, &base]);
    // git itself now says yes; the source doesn't.
    run_git(&work, &["merge-base", "--is-ancestor", &base, &other]);
    assert!(!src.contains(&base, &other).unwrap());
}

/// A dangling origin/HEAD (its line pruned) is an error, not a fallback.
#[test]
fn dangling_origin_head_is_an_error() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = open(&work).unwrap();
    assert_eq!(src.published_default_line().unwrap().name, "origin/main");
    run_git(
        &work,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/gone",
        ],
    );
    let err = src.published_default_line().unwrap_err();
    assert!(format!("{err:#}").contains("doesn't exist"), "{err:#}");
}

/// A refresh runs ssh in batch mode (no prompt can reach it), unless the
/// person configured their own ssh command.
#[test]
fn refresh_runs_ssh_in_batch_mode() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    let top = std::fs::canonicalize(&work).unwrap();
    let src = open(&work).unwrap();
    let person = PersonOnly::from_person_check(true).unwrap();
    let log = tmp.path().join("shim.log");
    // SAFETY: serialized via ENV_LOCK.
    unsafe { std::env::set_var("RMUXAI_SHIM_LOG", &log) };
    with_git_shim(&top, "fetch", "record", || src.refresh(&person).unwrap());
    let args = std::fs::read_to_string(&log).unwrap();
    assert!(
        args.contains("core.sshCommand=ssh -o BatchMode=yes"),
        "{args}"
    );
    std::fs::remove_file(&log).unwrap();
    run_git(&work, &["config", "core.sshCommand", "ssh -i key"]);
    with_git_shim(&top, "fetch", "record", || src.refresh(&person).unwrap());
    let args = std::fs::read_to_string(&log).unwrap();
    assert!(!args.contains("BatchMode"), "{args}");
    unsafe { std::env::remove_var("RMUXAI_SHIM_LOG") };
}

#[test]
fn hash_objects_batch_checks_exit_status_and_handles_missing_path() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    std::fs::write(work.join("second.txt"), "second\n").unwrap();
    let src = open(&work).unwrap();
    let git = src.as_git().unwrap();

    // Direct batch call on a missing path fails with Err (exit status checked).
    assert!(
        git.hash_objects_batch(&["does-not-exist.txt".into()])
            .is_err()
    );

    // `hash_paths_no_filters` returns verified 40-hex hashes for valid files and ""
    // only for the missing path.
    let keys = git
        .hash_paths_no_filters(&[
            "README.md".into(),
            "does-not-exist.txt".into(),
            "second.txt".into(),
        ])
        .unwrap();
    assert_eq!(keys.len(), 3);
    assert_eq!(keys[0].len(), 40);
    assert_eq!(keys[1], "");
    assert_eq!(keys[2].len(), 40);
}

#[test]
fn person_only_from_person_check_has_single_reviewed_call_site() {
    fn collect_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                collect_rs(&p, out);
            } else if p.extension().is_some_and(|e| e == "rs") {
                out.push(p);
            }
        }
    }

    let crates_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir");
    let mut files = Vec::new();
    collect_rs(crates_dir, &mut files);

    let mut sites = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(crates_dir)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        // Skip the capability definition and its own unit test file.
        if rel == "agent-source/src/lib.rs" || rel == "agent-source/src/tests.rs" {
            continue;
        }
        let body = std::fs::read_to_string(&path).unwrap();
        if body.contains("PersonOnly::from_person_check") {
            sites.push(rel);
        }
    }
    sites.sort();
    // If t14, t15, or a future person-only path needs network refresh, review
    // that its caller enforces interactive person proof and add its path here.
    assert_eq!(
        sites,
        vec!["agent/src/cli/task.rs".to_string()],
        "unexpected PersonOnly::from_person_check call site(s); review interactive person proof before adding a new site"
    );
}

#[test]
fn a_capped_listing_keeps_whole_lines() {
    use crate::git::{asks_signature, drain_capped};
    let text = b"?? a.txt\n?? bb.txt\n?? ccc.txt\n";
    // Under the cap: everything, as it came.
    assert_eq!(drain_capped(&text[..], 1024), text.to_vec());
    // Cut inside `?? ccc.txt`: back to the end of the last whole line, so
    // no `??` fragment reads as a dirty file.
    assert_eq!(
        drain_capped(&text[..], 22),
        b"?? a.txt\n?? bb.txt\n".to_vec()
    );
    // Cut inside the first line: nothing.
    assert_eq!(drain_capped(&text[..], 4), Vec::<u8>::new());
    assert!(!asks_signature("%gd%x09%ct%x09%s 100%% %%G"));
    assert!(asks_signature("x %+G?"));
}

#[test]
fn head_timestamp_returns_secs_none_for_unborn_and_err_for_corrupt_head() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-b", "main"]);
    run_git(&repo, &["config", "user.email", "test@example.invalid"]);
    run_git(&repo, &["config", "user.name", "Test User"]);

    // 1. Unborn repo (no commits yet) -> Ok(None).
    let src = open(&repo).unwrap();
    assert_eq!(src.head_timestamp().unwrap(), None);

    // 2. Commit with explicit committer timestamp -> Ok(Some(secs)).
    std::fs::write(repo.join("a.txt"), "hello\n").unwrap();
    run_git(&repo, &["add", "a.txt"]);
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    let out = cmd
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-m", "dated commit"])
        .env("GIT_AUTHOR_DATE", "1762000600 +0000")
        .env("GIT_COMMITTER_DATE", "1762000600 +0000")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(src.head_timestamp().unwrap(), Some(1_762_000_600));

    // 3. Corrupt detached HEAD naming a missing object -> Err (never None).
    std::fs::write(
        repo.join(".git/HEAD"),
        "0000000000000000000000000000000000000001\n",
    )
    .unwrap();
    let err = src.head_timestamp().unwrap_err();
    assert!(
        format!("{err:#}").contains("detached"),
        "expected corrupt detached HEAD error, got: {err:#}"
    );

    // 4. Symbolic HEAD whose branch ref points to a missing object -> Err (never None).
    std::fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        repo.join(".git/refs/heads/main"),
        "0000000000000000000000000000000000000001\n",
    )
    .unwrap();
    let err2 = src.head_timestamp().unwrap_err();
    assert!(
        format!("{err2:#}").contains("refs/heads/main"),
        "expected corrupt branch ref error, got: {err2:#}"
    );
}

#[test]
fn head_timestamp_for_path_scopes_to_subdir_and_fails_closed() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("notes");
    std::fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-b", "main"]);
    run_git(&repo, &["config", "user.email", "noreply@example.com"]);
    run_git(&repo, &["config", "user.name", "Test User"]);

    let commit_at = |rel: &str, body: &str, secs: i64| {
        let p = repo.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, body).unwrap();
        run_git(&repo, &["add", rel]);
        let mut cmd = Command::new("git");
        for (k, _) in std::env::vars_os() {
            if k.to_string_lossy().starts_with("GIT_") {
                cmd.env_remove(k);
            }
        }
        let date = format!("{secs} +0000");
        let out = cmd
            .arg("-C")
            .arg(&repo)
            .args(["commit", "-m", rel])
            .env("GIT_AUTHOR_DATE", &date)
            .env("GIT_COMMITTER_DATE", &date)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    };

    let src = open(&repo).unwrap();
    // Unborn repo -> Ok(None).
    assert_eq!(
        src.head_timestamp_for_path(Path::new("lead-a")).unwrap(),
        None
    );

    // Reject absolute and traversal paths before running git.
    assert!(src.head_timestamp_for_path(Path::new("../escape")).is_err());
    assert!(src.head_timestamp_for_path(Path::new("/abs/path")).is_err());

    // Commit in lead-a, then a later commit in lead-b, then a literal glob-like dir.
    commit_at("lead-a/handoff.md", "a1\n", 1_762_001_000);
    commit_at("lead-b/handoff.md", "b1\n", 1_762_002_000);
    commit_at("lead-a/topic/sub.md", "sub1\n", 1_762_001_500);
    commit_at("lead-c[1]/handoff.md", "c1\n", 1_762_003_000);

    // Empty and "." delegate to full HEAD.
    assert_eq!(
        src.head_timestamp_for_path(Path::new("")).unwrap(),
        Some(1_762_003_000)
    );
    assert_eq!(
        src.head_timestamp_for_path(Path::new(".")).unwrap(),
        Some(1_762_003_000)
    );
    // Subdirs only see commits under their own subtree.
    assert_eq!(
        src.head_timestamp_for_path(Path::new("lead-a")).unwrap(),
        Some(1_762_001_500)
    );
    assert_eq!(
        src.head_timestamp_for_path(Path::new("lead-a/topic"))
            .unwrap(),
        Some(1_762_001_500)
    );
    assert_eq!(
        src.head_timestamp_for_path(Path::new("lead-b")).unwrap(),
        Some(1_762_002_000)
    );
    // Literal pathspec matches glob metacharacters literally.
    assert_eq!(
        src.head_timestamp_for_path(Path::new("lead-c[1]")).unwrap(),
        Some(1_762_003_000)
    );
    // Untouched directory -> Ok(None).
    assert_eq!(
        src.head_timestamp_for_path(Path::new("untouched")).unwrap(),
        None
    );

    // Corrupt HEAD still fails closed with Err (never None).
    std::fs::write(
        repo.join(".git/HEAD"),
        "0000000000000000000000000000000000000001\n",
    )
    .unwrap();
    let err = src
        .head_timestamp_for_path(Path::new("lead-a"))
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("detached"),
        "expected corrupt HEAD error, got: {err:#}"
    );
}

/// Commits `name` with `text` in `dir`, by hand (the scene, not the subject).
fn commit_file(dir: &Path, name: &str, text: &str) -> String {
    std::fs::write(dir.join(name), text).unwrap();
    run_git(dir, &["add", name]);
    run_git(dir, &["commit", "-q", "-m", name]);
    run_git(dir, &["rev-parse", "HEAD"])
}

#[test]
fn writes_stage_commit_and_move_lines() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = GitSource::open(&work).unwrap();
    let w = src.writer();

    // Stage and commit, with a message that starts like an option.
    std::fs::write(work.join("a.txt"), "a\n").unwrap();
    std::fs::remove_file(work.join("README.md")).unwrap();
    assert!(!src.has_staged_changes().unwrap());
    w.stage_all().unwrap();
    assert!(src.has_staged_changes().unwrap());
    let id = w
        .commit_staged("--amend is just words\n\nAct-Run: 1\n")
        .unwrap();
    assert_eq!(src.head().unwrap().as_deref(), Some(id.as_str()));
    assert_eq!(
        run_git(&work, &["log", "-1", "--format=%s"]),
        "--amend is just words"
    );
    assert!(!work.join("README.md").exists());
    assert!(!src.has_staged_changes().unwrap());
    assert!(w.commit_staged("nothing").is_err(), "nothing staged");
    assert!(w.commit_staged("  ").is_err(), "no message");

    // Lines: made at a start, refused when already there or not a name.
    let first = run_git(&work, &["rev-parse", "HEAD~1"]);
    w.create_line("act/landed", &first).unwrap();
    assert_eq!(src.line_tip("act/landed").unwrap(), Some(first.clone()));
    assert_eq!(src.line_tip("act/none").unwrap(), None);
    assert!(src.line_tip("main..x").is_err());
    assert!(w.create_line("act/landed", "HEAD").is_err(), "exists");
    for bad in ["-x", "a..b", "x~1", "x y"] {
        assert!(w.create_line(bad, "HEAD").is_err(), "{bad}");
    }
    assert!(w.create_line("ok", "--all").is_err(), "start is no option");

    // A move only from where the line still is.
    w.move_line("act/landed", &id, &first).unwrap();
    assert_eq!(src.line_tip("act/landed").unwrap(), Some(id.clone()));
    assert!(
        w.move_line("act/landed", &first, &first).is_err(),
        "stale old"
    );
    assert!(
        w.move_line("act/landed", "HEAD", &id).is_err(),
        "full ids only"
    );

    // Delete: merged only, never forced.
    w.create_line("merged", "HEAD").unwrap();
    w.delete_merged_line("merged").unwrap();
    assert_eq!(src.line_tip("merged").unwrap(), None);
    run_git(&work, &["checkout", "-q", "-b", "ahead"]);
    commit_file(&work, "b.txt", "b\n");
    run_git(&work, &["checkout", "-q", "main"]);
    assert!(w.delete_merged_line("ahead").is_err(), "not merged");
    assert!(src.line_tip("ahead").unwrap().is_some());
}

#[test]
fn writes_make_remove_and_rebase_worktrees() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    let src = GitSource::open(&work).unwrap();
    let w = src.writer();
    let base = run_git(&work, &["rev-parse", "HEAD"]);
    commit_file(&work, "README.md", "main's\n");

    // A linked work tree on a new line, from an absolute path only.
    let wt = tmp.path().join("wt");
    assert!(w.add_worktree(Path::new("rel/wt"), "x", &base).is_err());
    w.add_worktree(&wt, "act/1-fix", &base).unwrap();
    assert_eq!(
        GitSource::worktree_of(&wt)
            .unwrap()
            .map(|p| std::fs::canonicalize(p).unwrap()),
        Some(std::fs::canonicalize(&work).unwrap())
    );
    let wsrc = GitSource::open(&wt).unwrap();
    assert_eq!(wsrc.current_line().unwrap().as_deref(), Some("act/1-fix"));

    // Rebase with no conflict: onto main, ahead of it after.
    commit_file(&wt, "fix.txt", "fix\n");
    wsrc.writer().rebase_onto("main").unwrap();
    let main = src.line_tip("main").unwrap().unwrap();
    assert!(wsrc.contains(&main, "HEAD").unwrap());

    // A conflict: aborted, the work tree as it was, no rebase left open.
    let wt2 = tmp.path().join("wt2");
    w.add_worktree(&wt2, "act/2-clash", &base).unwrap();
    let before = commit_file(&wt2, "README.md", "theirs\n");
    let w2 = GitSource::open(&wt2).unwrap();
    let err = w2.writer().rebase_onto("main").unwrap_err();
    assert!(
        !format!("{err:#}").contains("aborting the rebase failed"),
        "{err:#}"
    );
    assert_eq!(w2.head().unwrap().as_deref(), Some(before.as_str()));
    assert!(!w2.git_path("rebase-merge").unwrap().exists());
    assert!(w2.status_porcelain().unwrap().is_empty());
    // One that never began has nothing to abort.
    let err = w2.writer().rebase_onto("no-such-line").unwrap_err();
    assert!(!format!("{err:#}").contains("aborting"), "{err:#}");

    // Remove: never forced, so a dirty one stays.
    std::fs::write(wt2.join("README.md"), "dirty\n").unwrap();
    assert!(w.remove_worktree(&wt2).is_err());
    assert!(wt2.exists());
    run_git(&wt2, &["checkout", "--", "README.md"]);
    w.remove_worktree(&wt2).unwrap();
    assert!(!wt2.exists());
}

#[test]
fn a_commit_runs_the_repos_own_hooks() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (_tmp, _bare, work) = init_scratch_repo();
    let hook = work.join(".git/hooks/pre-commit");
    write_exec_script(&hook, "#!/bin/sh\necho no commits today >&2\nexit 1\n");
    let src = GitSource::open(&work).unwrap();
    std::fs::write(work.join("a.txt"), "a\n").unwrap();
    src.writer().stage_all().unwrap();
    let err = src.writer().commit_staged("blocked").unwrap_err();
    assert!(format!("{err:#}").contains("no commits today"), "{err:#}");
    assert!(src.has_staged_changes().unwrap(), "still staged");
}

#[test]
fn a_write_never_signs() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    // A signer that would fail loudly if it ran.
    let signer = tmp.path().join("signer.sh");
    write_exec_script(&signer, "#!/bin/sh\necho signer ran >&2\nexit 1\n");
    run_git(&work, &["config", "commit.gpgSign", "true"]);
    run_git(&work, &["config", "gpg.program", signer.to_str().unwrap()]);
    let src = GitSource::open(&work).unwrap();
    std::fs::write(work.join("a.txt"), "a\n").unwrap();
    src.writer().stage_all().unwrap();
    src.writer().commit_staged("unsigned").unwrap();
}

#[test]
fn a_linked_worktree_is_a_claim_its_repo_confirms() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    let src = GitSource::open(&work).unwrap();
    let wt = tmp.path().join("wt");
    src.writer().add_worktree(&wt, "wt-line", "HEAD").unwrap();
    let canon_work = std::fs::canonicalize(&work).unwrap();
    let claim =
        |d: &Path| crate::claimed_main_checkout(d).map(|p| std::fs::canonicalize(p).unwrap());

    // The real one: claimed, and listed.
    assert_eq!(claim(&wt), Some(canon_work.clone()));
    assert!(src.lists_worktree(&wt).unwrap());
    // The main checkout has a .git directory: no claim, and not "listed".
    assert_eq!(claim(&work), None);
    assert!(!src.lists_worktree(&work).unwrap());
    // Forged .git files: one pointing at the repo's own .git claims
    // nothing; one pointing at the real worktree's entry claims the repo,
    // which doesn't list it.
    let fake_main = tmp.path().join("fake-main");
    std::fs::create_dir_all(&fake_main).unwrap();
    std::fs::write(
        fake_main.join(".git"),
        format!("gitdir: {}\n", work.join(".git").display()),
    )
    .unwrap();
    assert_eq!(claim(&fake_main), None);
    let fake_wt = tmp.path().join("fake-wt");
    std::fs::create_dir_all(&fake_wt).unwrap();
    std::fs::write(
        fake_wt.join(".git"),
        format!("gitdir: {}\n", work.join(".git/worktrees/wt").display()),
    )
    .unwrap();
    assert_eq!(claim(&fake_wt), Some(canon_work.clone()));
    assert!(!src.lists_worktree(&fake_wt).unwrap());
    // A relative gitdir resolves from where the directory really is, also
    // when reached through a symlink whose own parents differ.
    let rel = tmp.path().join("rel");
    std::fs::create_dir_all(&rel).unwrap();
    std::fs::write(rel.join(".git"), "gitdir: ../work/.git/worktrees/wt\n").unwrap();
    assert_eq!(claim(&rel), Some(canon_work.clone()));
    #[cfg(unix)]
    {
        let links = tmp.path().join("links/deeper");
        std::fs::create_dir_all(&links).unwrap();
        let link = links.join("rel-link");
        std::os::unix::fs::symlink(&rel, &link).unwrap();
        assert_eq!(claim(&link), Some(canon_work.clone()));
    }
    // As git reads it: the first line, from its start.
    let spaced = tmp.path().join("spaced");
    std::fs::create_dir_all(&spaced).unwrap();
    std::fs::write(
        spaced.join(".git"),
        format!("x\ngitdir: {}\n", work.join(".git/worktrees/wt").display()),
    )
    .unwrap();
    assert_eq!(claim(&spaced), None);
    // Asked from a linked worktree, the main checkout still isn't one.
    let from_wt = GitSource::open(&wt).unwrap();
    assert!(!from_wt.lists_worktree(&work).unwrap());
    assert!(from_wt.lists_worktree(&wt).unwrap());
}

#[test]
fn a_rebase_already_stopped_is_left_alone() {
    let _guard = ENV_LOCK.lock().unwrap();
    let (tmp, _bare, work) = init_scratch_repo();
    let base = run_git(&work, &["rev-parse", "HEAD"]);
    commit_file(&work, "README.md", "main's\n");
    let src = GitSource::open(&work).unwrap();
    let wt = tmp.path().join("wt");
    src.writer().add_worktree(&wt, "clash", &base).unwrap();
    commit_file(&wt, "README.md", "theirs\n");
    // Someone's rebase, stopped on a conflict.
    let out = Command::new("git")
        .arg("-C")
        .arg(&wt)
        .args(["rebase", "main"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let w = GitSource::open(&wt).unwrap();
    assert!(w.git_path("rebase-merge").unwrap().exists());
    let err = w.writer().rebase_onto("main").unwrap_err();
    assert!(format!("{err:#}").contains("already stopped"), "{err:#}");
    assert!(w.git_path("rebase-merge").unwrap().exists(), "theirs, kept");
}

/// A repo served with filters allowed, holding a pure rename (f1 -> g1) and
/// an edited one (f2 -> g2), and a partial clone of it (`filter`) checked
/// out at main. Returns (tmp, source dir, clone dir, the commit before the
/// renames, the commit with them).
fn partial_clone(filter: &str) -> (TempDir, PathBuf, PathBuf, String, String) {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    run_git(&src, &["init", "-q", "-b", "main"]);
    run_git(&src, &["config", "user.email", "test@example.invalid"]);
    run_git(&src, &["config", "user.name", "Test User"]);
    run_git(&src, &["config", "uploadpack.allowFilter", "true"]);
    run_git(&src, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    for i in 1..=3 {
        let text: String = (0..200).map(|n| format!("line {i} {n}\n")).collect();
        std::fs::write(src.join(format!("f{i}.txt")), text).unwrap();
    }
    run_git(&src, &["add", "."]);
    run_git(&src, &["commit", "-q", "-m", "first"]);
    let before = run_git(&src, &["rev-parse", "HEAD"]);
    run_git(&src, &["mv", "f1.txt", "g1.txt"]);
    run_git(&src, &["mv", "f2.txt", "g2.txt"]);
    let mut g2 = std::fs::read_to_string(src.join("g2.txt")).unwrap();
    g2.push_str("an edit\n");
    std::fs::write(src.join("g2.txt"), g2).unwrap();
    run_git(&src, &["add", "."]);
    run_git(&src, &["commit", "-q", "-m", "renames"]);
    let after = run_git(&src, &["rev-parse", "HEAD"]);
    let clone = tmp.path().join("clone");
    let url = format!("file://{}", src.display());
    run_git(
        tmp.path(),
        &[
            "clone",
            "-q",
            &format!("--filter={filter}"),
            &url,
            clone.to_str().unwrap(),
        ],
    );
    (tmp, src, clone, before, after)
}

/// On a blobless partial clone no read fetches: rename detection finds
/// the exact rename and reads the edited one as a delete plus an add, the
/// history reads need no blobs, and a commit the clone lacks is an error
/// (the task layer's checks refuse) though its promisor could serve it.
#[test]
fn partial_clone_reads_never_fetch() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, src_dir, clone, before, after) = partial_clone("blob:none");
    let src = open(&clone).unwrap();
    let git = src.as_git().unwrap();
    assert!(git.is_partial());

    // A commit made upstream after the clone: lazy fetching would get it.
    std::fs::write(src_dir.join("new.txt"), "new\n").unwrap();
    run_git(&src_dir, &["add", "new.txt"]);
    run_git(&src_dir, &["commit", "-q", "-m", "upstream"]);
    let upstream = run_git(&src_dir, &["rev-parse", "HEAD"]);
    assert!(src.resolve_revision(&upstream).is_err());
    assert!(src.contains(&upstream, &after).is_err());
    assert!(src.is_published(&upstream).is_err());
    assert!(!git.has_revision(&upstream).unwrap());

    // From here, any fetch fails: the promisor is gone.
    std::fs::rename(&src_dir, tmp.path().join("gone")).unwrap();
    let renames = git.renames_between(&before, &after).unwrap();
    assert_eq!(
        renames,
        vec![("f1.txt".to_string(), "g1.txt".to_string())],
        "only the exact rename"
    );
    let touched = git.recent_touched_files(5).unwrap();
    assert!(
        touched
            .iter()
            .any(|c| c.iter().any(|p| p == "f2.txt") && c.iter().any(|p| p == "g2.txt")),
        "{touched:?}"
    );
    assert!(
        !git.last_revisions_for_paths(&["g2.txt".into()], 5)
            .unwrap()
            .is_empty()
    );
    assert!(git.worktree_renames().unwrap().is_empty());
    assert!(git.list_files().unwrap().iter().any(|f| f.rel == "g2.txt"));
    // A blob the clone lacks is an error, never fetched.
    assert!(git.grep_revision(&["-n", "line 2 5", &before]).is_err());
}

/// git's version is read from `git --version`, and one older than 2.45.0
/// (which ignores GIT_NO_LAZY_FETCH) is refused for a partial clone.
#[test]
fn git_version_gate_for_partial_clones() {
    use crate::git::{honours_no_lazy_fetch, parse_git_version};
    assert_eq!(parse_git_version("git version 2.56.1\n"), Some((2, 56, 1)));
    assert_eq!(
        parse_git_version("git version 2.54.0 (Apple Git-154)"),
        Some((2, 54, 0))
    );
    assert_eq!(
        parse_git_version("git version 2.45.0.windows.1"),
        Some((2, 45, 0))
    );
    assert_eq!(parse_git_version("git version 2.45"), Some((2, 45, 0)));
    // Digits after the version word aren't the version's.
    assert_eq!(
        parse_git_version("git version 2.45 (Apple Git-154)"),
        Some((2, 45, 0))
    );
    assert_eq!(parse_git_version("git version 2.rc1"), None);
    assert_eq!(parse_git_version("nope"), None);
    assert!(honours_no_lazy_fetch((2, 45, 0)).is_ok());
    assert!(honours_no_lazy_fetch((2, 56, 1)).is_ok());
    assert!(honours_no_lazy_fetch((2, 44, 1)).is_err());
    assert!(honours_no_lazy_fetch((1, 99, 99)).is_err());
}

/// A complete clone isn't partial, and a promisor set false doesn't make it
/// one.
#[test]
fn complete_clone_is_not_partial() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_tmp, _bare, work) = init_scratch_repo();
    let src = open(&work).unwrap();
    assert!(!src.as_git().unwrap().is_partial());
    run_git(&work, &["config", "remote.origin.promisor", "false"]);
    assert!(!open(&work).unwrap().as_git().unwrap().is_partial());
}

/// Partial-clone detection reads config as git does: the last value of a
/// key wins across files, an empty promisor is false and one with no value
/// true, a remote's name may hold a space, and only a repo-local, non-empty
/// extensions.partialClone counts.
#[test]
fn partial_detection_reads_config_as_git_does() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, _bare, work) = init_scratch_repo();
    let partial = || open(&work).unwrap().as_git().unwrap().is_partial();
    let config = work.join(".git/config");
    let base = std::fs::read_to_string(&config).unwrap();
    let with = |extra: &str| std::fs::write(&config, format!("{base}{extra}")).unwrap();

    with("[remote \"origin\"]\n\tpromisor =\n");
    assert!(!partial(), "empty is false");
    with("[remote \"origin\"]\n\tpromisor\n");
    assert!(partial(), "no value is true");
    with("[remote \"origin\"]\n\tpromisor = true\n\tpromisor = false\n");
    assert!(!partial(), "the last value wins");
    with("[remote \"my remote\"]\n\turl = x\n\tpromisor = yes\n");
    assert!(partial(), "a remote with a space in its name");
    with("[extensions]\n\tpartialClone =\n");
    assert!(!partial(), "an empty extensions.partialClone");
    with("[core]\n\trepositoryformatversion = 1\n[extensions]\n\tpartialClone = origin\n");
    assert!(partial(), "a local extensions.partialClone");

    // A global extensions.partialClone flags no repo; a local promisor =
    // false wins over a global true.
    std::fs::write(&config, &base).unwrap();
    let home = tmp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join(".gitconfig"),
        "[extensions]\n\tpartialClone = origin\n[remote \"origin\"]\n\tpromisor = true\n",
    )
    .unwrap();
    let old_home = std::env::var_os("HOME");
    // SAFETY: serialized via ENV_LOCK.
    unsafe { std::env::set_var("HOME", &home) };
    let global_true = partial();
    with("[remote \"origin\"]\n\tpromisor = false\n");
    let local_false = partial();
    unsafe {
        match old_home {
            Some(h) => std::env::set_var("HOME", h),
            None => std::env::remove_var("HOME"),
        }
    }
    assert!(
        global_true,
        "a global promisor = true is git's promisor too"
    );
    assert!(!local_false, "the local false wins");
}

/// A read that fails for an object a partial clone lacks is told from any
/// other failure: a timeout or another exit 128 is not "missing".
#[test]
fn missing_objects_are_told_from_other_failures() {
    use crate::is_missing_object_err;
    use std::time::Duration;
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, src_dir, blobless, before, _after) = partial_clone("blob:none");
    let treeless = tmp.path().join("treeless");
    run_git(
        tmp.path(),
        &[
            "clone",
            "-q",
            "--filter=tree:0",
            &format!("file://{}", src_dir.display()),
            treeless.to_str().unwrap(),
        ],
    );
    std::fs::rename(&src_dir, tmp.path().join("gone")).unwrap();
    let b = open(&blobless).unwrap();
    let err = b
        .as_git()
        .unwrap()
        .grep_revision(&["-n", "line 2 5", &before])
        .unwrap_err();
    assert!(is_missing_object_err(&err), "a blob: {err:#}");
    let t = open(&treeless).unwrap();
    let err = t.as_git().unwrap().recent_touched_files(5).unwrap_err();
    assert!(is_missing_object_err(&err), "a tree: {err:#}");

    let top = std::fs::canonicalize(&blobless).unwrap();
    let slow = open(&blobless)
        .unwrap()
        .with_timeout(Duration::from_millis(300));
    let err = with_git_shim(&top, "ls-files", "slow", || {
        slow.as_git().unwrap().tracked_paths().unwrap_err()
    });
    assert!(!is_missing_object_err(&err), "a timeout: {err:#}");
    let err = with_git_shim(&top, "ls-files", "exit128", || {
        b.as_git().unwrap().tracked_paths().unwrap_err()
    });
    assert!(!is_missing_object_err(&err), "another fatal: {err:#}");
}

/// Regression (t189): Apple Git 2.54.0 under `GIT_NO_LAZY_FETCH=1` does not
/// lazy-fetch, but `git grep` logs `error: '<rev>:<path>': unable to read <oid>`
/// on stderr and exits 1 (or 0 if another blob matched) instead of 128.
/// `parse_grep_output` must classify both as missing-object errors on every
/// platform while keeping plain exit 1 ("no match") as `Ok(None)`.
#[test]
fn grep_missing_object_on_exit_1_or_0_is_reported() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::{ExitStatus, Output};

    use crate::git::parse_grep_output;
    use crate::is_missing_object_err;

    let captured_stderr = b"error: '77738ec3065857e3eefcd297e1d0fcf4545e3b1b:f2.txt': unable to read 39bb6432f07f4dae0e18fff993b85cf341c9d24b\n";
    let dir = Path::new("/tmp/repo");

    let mk = |code: i32, stdout: &[u8], stderr: &[u8]| Output {
        status: ExitStatus::from_raw(code << 8),
        stdout: stdout.to_vec(),
        stderr: stderr.to_vec(),
    };

    // Exit 1 with Apple Git's missing-blob stderr -> MissingObject error.
    let err1 = parse_grep_output("git grep", dir, &mk(1, b"", captured_stderr)).unwrap_err();
    assert!(
        is_missing_object_err(&err1),
        "exit 1 missing blob: {err1:#}"
    );

    // Exit 0 (matched another file) with missing-blob stderr -> MissingObject error.
    let err0 =
        parse_grep_output("git grep", dir, &mk(0, b"f1.txt:1:hit\n", captured_stderr)).unwrap_err();
    assert!(is_missing_object_err(&err0), "exit 0 partial hit: {err0:#}");

    // Plain exit 1 with empty stderr -> Ok(None) (normal "no match").
    assert_eq!(
        parse_grep_output("git grep", dir, &mk(1, b"", b"")).unwrap(),
        None
    );

    // Plain exit 0 with empty stderr -> Ok(Some(stdout)).
    assert_eq!(
        parse_grep_output("git grep", dir, &mk(0, b"f1.txt:1:hit\n", b"")).unwrap(),
        Some("f1.txt:1:hit\n".to_string())
    );

    // Exit 128 with unrelated fatal stderr -> plain Err, not MissingObject.
    let other =
        parse_grep_output("git grep", dir, &mk(128, b"", b"fatal: bad revision\n")).unwrap_err();
    assert!(!is_missing_object_err(&other), "unrelated 128: {other:#}");
}

/// On a partial clone, status reads no blobs: a staged delete of a file the
/// sparse clone never fetched, with a like file added, would send rename
/// detection after the missing blob. It still counts as local changes, so a
/// task check on such a tree refuses rather than passes.
#[test]
fn partial_clone_status_reads_no_blobs() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    let up = tmp.path().join("up");
    std::fs::create_dir_all(up.join("a")).unwrap();
    std::fs::create_dir_all(up.join("b")).unwrap();
    run_git(&up, &["init", "-q", "-b", "main"]);
    run_git(&up, &["config", "user.email", "test@example.invalid"]);
    run_git(&up, &["config", "user.name", "Test User"]);
    run_git(&up, &["config", "uploadpack.allowFilter", "true"]);
    run_git(&up, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
    let text: String = (0..200).map(|n| format!("x {n}\n")).collect();
    std::fs::write(up.join("b/x.txt"), &text).unwrap();
    std::fs::write(up.join("a/k.txt"), "a\n").unwrap();
    run_git(&up, &["add", "."]);
    run_git(&up, &["commit", "-q", "-m", "first"]);
    let cl = tmp.path().join("cl");
    run_git(
        tmp.path(),
        &[
            "clone",
            "-q",
            "--filter=blob:none",
            "--sparse",
            &format!("file://{}", up.display()),
            cl.to_str().unwrap(),
        ],
    );
    run_git(&cl, &["sparse-checkout", "set", "a"]);
    run_git(&cl, &["rm", "-q", "--cached", "--sparse", "b/x.txt"]);
    std::fs::write(cl.join("a/y.txt"), format!("{text}edit\n")).unwrap();
    run_git(&cl, &["add", "a/y.txt"]);
    std::fs::rename(&up, tmp.path().join("gone")).unwrap();
    let src = open(&cl).unwrap();
    assert!(src.as_git().unwrap().is_partial());
    assert!(src.worktree_state().unwrap().has_local_changes);
    let status = src.as_git().unwrap().status_porcelain().unwrap();
    assert!(
        status.contains("D  b/x.txt") && status.contains("A  a/y.txt"),
        "{status}"
    );
}

/// A configured log.follow doesn't send a history read after blobs.
#[test]
fn log_follow_config_reads_no_blobs() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (tmp, src_dir, clone, _before, _after) = partial_clone("blob:none");
    std::fs::rename(&src_dir, tmp.path().join("gone")).unwrap();
    run_git(&clone, &["config", "log.follow", "true"]);
    let src = open(&clone).unwrap();
    let last = src
        .as_git()
        .unwrap()
        .last_revisions_for_paths(&["g2.txt".into()], 5)
        .unwrap();
    assert!(last.contains_key("g2.txt"), "{last:?}");
}

#[test]
fn merge_base_range_commits_and_patch_id_helpers_handle_cherry_pick_squash_empty_and_errors() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-q", "-b", "main"]);
    run_git(&repo, &["config", "user.email", "noreply@example.com"]);
    run_git(&repo, &["config", "user.name", "Test User"]);

    std::fs::write(repo.join("a.txt"), "base\n").unwrap();
    run_git(&repo, &["add", "a.txt"]);
    run_git(&repo, &["commit", "-q", "-m", "init"]);
    let base = run_git(&repo, &["rev-parse", "HEAD"]);

    // Feature branch: two real commits (one with a hostile commit message
    // containing fake `commit <40-hex>` and `diff --git` text) + one empty commit.
    run_git(&repo, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(repo.join("a.txt"), "base\nfeat1\n").unwrap();
    run_git(&repo, &["add", "a.txt"]);
    run_git(
        &repo,
        &[
            "commit",
            "-q",
            "-m",
            "feat 1\n\ncommit 0000000000000000000000000000000000000000\ndiff --git a/fake b/fake\n+fake",
        ],
    );
    let c1 = run_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("b.txt"), "feat2\n").unwrap();
    run_git(&repo, &["add", "b.txt"]);
    run_git(&repo, &["commit", "-q", "-m", "feat 2"]);
    let c2 = run_git(&repo, &["rev-parse", "HEAD"]);
    run_git(&repo, &["commit", "-q", "--allow-empty", "-m", "empty"]);
    let c_empty = run_git(&repo, &["rev-parse", "HEAD"]);

    // Advance main independently.
    run_git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join("other.txt"), "other\n").unwrap();
    run_git(&repo, &["add", "other.txt"]);
    run_git(&repo, &["commit", "-q", "-m", "main advance"]);

    // Branch 1: cherry-pick c1 and c2.
    run_git(&repo, &["checkout", "-q", "-b", "main-cp"]);
    run_git(&repo, &["cherry-pick", &c1, &c2]);
    let cp_tip = run_git(&repo, &["rev-parse", "HEAD"]);

    // Branch 2: squash feat into one commit.
    run_git(&repo, &["checkout", "-q", "-b", "main-sq", "main"]);
    run_git(&repo, &["merge", "-q", "--squash", "feat"]);
    run_git(&repo, &["commit", "-q", "-m", "squash feat"]);
    let sq_tip = run_git(&repo, &["rev-parse", "HEAD"]);

    // Branch 3: disjoint orphan branch (no merge-base).
    run_git(&repo, &["checkout", "-q", "--orphan", "orphan"]);
    run_git(&repo, &["rm", "-rf", "-q", "."]);
    std::fs::write(repo.join("o.txt"), "orphan\n").unwrap();
    run_git(&repo, &["add", "o.txt"]);
    run_git(&repo, &["commit", "-q", "-m", "orphan"]);
    let orphan_rev = run_git(&repo, &["rev-parse", "HEAD"]);

    let src = open(&repo).unwrap();
    assert_eq!(
        src.merge_base(&c_empty, &cp_tip).unwrap().as_deref(),
        Some(base.as_str())
    );
    assert_eq!(src.merge_base(&c_empty, &orphan_rev).unwrap(), None);

    // range_commits respects cap and reports has_merges.
    let rc_full = src.range_commits(&cp_tip, &c_empty, 10).unwrap();
    assert!(!rc_full.exceeded_cap);
    assert!(!rc_full.has_merges);
    assert_eq!(rc_full.commits.len(), 3);

    let rc_capped = src.range_commits(&cp_tip, &c_empty, 2).unwrap();
    assert!(rc_capped.exceeded_cap);
    assert_eq!(rc_capped.commits.len(), 2);

    // Per-commit patch-id matches cherry-picked commits and maps empty commit to None.
    let task_pids = src
        .patch_ids_for_revisions(&[c1.clone(), c2.clone(), c_empty.clone()])
        .unwrap();
    assert!(task_pids[&c1].is_some());
    assert!(task_pids[&c2].is_some());
    assert_eq!(task_pids[&c_empty], None);

    let cp_range = src.range_commits(&c_empty, &cp_tip, 10).unwrap();
    let cp_ids: Vec<String> = cp_range.commits.iter().map(|c| c.id.clone()).collect();
    let cp_pids = src.patch_ids_for_revisions(&cp_ids).unwrap();
    let cp_pid_vals: Vec<&str> = cp_pids.values().flatten().map(String::as_str).collect();
    assert!(cp_pid_vals.contains(&task_pids[&c1].as_deref().unwrap()));
    assert!(cp_pid_vals.contains(&task_pids[&c2].as_deref().unwrap()));

    // Cumulative diff matches the squashed commit's patch-id.
    let cum_pid = src.cumulative_patch_id(&base, &c_empty).unwrap().unwrap();
    let sq_pids = src
        .patch_ids_for_revisions(std::slice::from_ref(&sq_tip))
        .unwrap();
    assert_eq!(sq_pids[&sq_tip].as_deref(), Some(cum_pid.as_str()));
    // Identical endpoints produce None (empty diff).
    assert_eq!(src.cumulative_patch_id(&base, &base).unwrap(), None);

    // color.ui=always and color.diff=always in repo config must NEVER break
    // patch-id extraction (ANSI escapes would otherwise make git patch-id emit empty output).
    run_git(&repo, &["config", "color.ui", "always"]);
    run_git(&repo, &["config", "color.diff", "always"]);
    let colored_task_pids = src
        .patch_ids_for_revisions(&[c1.clone(), c2.clone()])
        .unwrap();
    assert_eq!(colored_task_pids[&c1], task_pids[&c1]);
    assert_eq!(colored_task_pids[&c2], task_pids[&c2]);
    assert_eq!(
        src.cumulative_patch_id(&base, &c_empty).unwrap().as_deref(),
        Some(cum_pid.as_str())
    );

    // Invalid / unknown revision returns Err, never an empty map.
    let fake_sha = "f".repeat(40);
    assert!(
        src.patch_ids_for_revisions(std::slice::from_ref(&fake_sha))
            .is_err()
    );
    assert!(src.cumulative_patch_id(&base, &fake_sha).is_err());
    assert!(src.merge_base(&base, &fake_sha).is_err());

    // Timeout returns Err, never None/empty.
    let timed = open(&repo)
        .unwrap()
        .with_timeout(std::time::Duration::from_nanos(1));
    assert!(timed.patch_ids_for_revisions(&[c1]).is_err());
    assert!(timed.cumulative_patch_id(&base, &c2).is_err());
}

#[test]
fn open_if_present_distinguishes_plain_dir_from_broken_git_repo() {
    let tmp = TempDir::new().unwrap();

    // Plain directory outside any git repo -> Ok(None).
    let plain = tmp.path().join("plain");
    let plain_sub = plain.join("nested");
    std::fs::create_dir_all(&plain_sub).unwrap();
    assert!(open_if_present(&plain).unwrap().is_none());
    assert!(open_if_present(&plain_sub).unwrap().is_none());

    // Nonexistent path and regular file -> Err.
    assert!(open_if_present(&tmp.path().join("missing")).is_err());
    let file = tmp.path().join("not-a-dir");
    std::fs::write(&file, "x").unwrap();
    assert!(open_if_present(&file).is_err());

    // Real repo root, subdirectory, and linked worktree -> Ok(Some(_)).
    let repo = tmp.path().join("repo");
    let sub = repo.join("a/b");
    std::fs::create_dir_all(&sub).unwrap();
    run_git(&repo, &["init", "-b", "main"]);
    run_git(&repo, &["config", "user.email", "test"]);
    run_git(&repo, &["config", "user.name", "Test User"]);
    commit_file(&repo, "f.txt", "hello\n");
    let wt = tmp.path().join("wt-linked");
    run_git(
        &repo,
        &["worktree", "add", "-b", "wt", wt.to_str().unwrap()],
    );
    let canon_repo = std::fs::canonicalize(&repo).unwrap();
    let canon_wt = std::fs::canonicalize(&wt).unwrap();
    assert_eq!(
        std::fs::canonicalize(open_if_present(&repo).unwrap().unwrap().root()).unwrap(),
        canon_repo
    );
    assert_eq!(
        std::fs::canonicalize(open_if_present(&sub).unwrap().unwrap().root()).unwrap(),
        canon_repo
    );
    assert_eq!(
        std::fs::canonicalize(open_if_present(&wt).unwrap().unwrap().root()).unwrap(),
        canon_wt
    );

    // Broken `.git` pointer file -> Err (never read as "not a repo").
    let broken_ptr = tmp.path().join("broken-ptr");
    std::fs::create_dir_all(&broken_ptr).unwrap();
    std::fs::write(broken_ptr.join(".git"), "gitdir: /nonexistent/gitdir\n").unwrap();
    assert!(open_if_present(&broken_ptr).is_err());

    // Corrupt `.git/config` -> Err (never read as "not a repo").
    let broken_cfg = tmp.path().join("broken-cfg");
    std::fs::create_dir_all(&broken_cfg).unwrap();
    run_git(&broken_cfg, &["init", "-b", "main"]);
    std::fs::write(broken_cfg.join(".git/config"), "[core\n\tbroken =\n").unwrap();
    assert!(open_if_present(&broken_cfg).is_err());

    // Stray non-repository `.git/` directory (no HEAD) in an ancestor does NOT
    // turn a plain directory into an error (F1), and inside a real enclosing
    // repo git skips the stray `.git/` and finds the real repo above it.
    let stray_root = tmp.path().join("stray");
    let stray_sub = stray_root.join("store");
    std::fs::create_dir_all(stray_root.join(".git")).unwrap();
    std::fs::create_dir_all(&stray_sub).unwrap();
    assert!(open_if_present(&stray_sub).unwrap().is_none());

    let nested_stray = repo.join("nested-stray");
    let nested_sub = nested_stray.join("leaf");
    std::fs::create_dir_all(nested_stray.join(".git")).unwrap();
    std::fs::create_dir_all(&nested_sub).unwrap();
    assert_eq!(
        std::fs::canonicalize(open_if_present(&nested_sub).unwrap().unwrap().root()).unwrap(),
        canon_repo
    );

    // Dangling `.git` symlink -> Err (never read as "not a repo").
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let dangling = tmp.path().join("dangling-git");
        std::fs::create_dir_all(&dangling).unwrap();
        std::os::unix::fs::symlink(tmp.path().join("no-such-target"), dangling.join(".git"))
            .unwrap();
        assert!(open_if_present(&dangling).is_err());

        // Unreadable `.git/` directory -> Err (never read as "not a repo"),
        // unless running as root which bypasses mode 000.
        if unsafe { libc::geteuid() } != 0 {
            let unreadable = tmp.path().join("unreadable-git");
            std::fs::create_dir_all(&unreadable).unwrap();
            run_git(&unreadable, &["init", "-b", "main"]);
            let dot_git = unreadable.join(".git");
            std::fs::set_permissions(&dot_git, std::fs::Permissions::from_mode(0o000)).unwrap();
            let res = open_if_present(&unreadable);
            let _ = std::fs::set_permissions(&dot_git, std::fs::Permissions::from_mode(0o700));
            assert!(res.is_err(), "unreadable .git dir must error");
        }
    }
}

/// upstream() reads where HEAD's line stands against its upstream, as the
/// repository's refs know it: a push from a worktree moves the upstream, so
/// the main checkout reads behind with no fetch.
#[test]
fn upstream_reads_behind_ahead_and_gone() {
    use crate::Upstream;
    let (tmp, _bare, work) = init_scratch_repo();
    let src = GitSource::open(&work).unwrap();
    let up = |ahead, behind, gone| {
        Some(Upstream {
            name: "origin/main".into(),
            ahead,
            behind,
            gone,
        })
    };
    assert_eq!(src.upstream().unwrap(), up(0, 0, false));

    // A worktree's push moves origin/main: the checkout is behind.
    let wt = tmp.path().join("wt");
    run_git(
        &work,
        &["worktree", "add", "-b", "lane", wt.to_str().unwrap()],
    );
    std::fs::write(wt.join("lane.txt"), "lane\n").unwrap();
    run_git(&wt, &["add", "lane.txt"]);
    run_git(&wt, &["commit", "-m", "lane work"]);
    run_git(&wt, &["push", "origin", "lane:main"]);
    assert_eq!(src.upstream().unwrap(), up(0, 1, false));

    // A local commit too: diverged.
    std::fs::write(work.join("local.txt"), "local\n").unwrap();
    run_git(&work, &["add", "local.txt"]);
    run_git(&work, &["commit", "-m", "local work"]);
    assert_eq!(src.upstream().unwrap(), up(1, 1, false));

    // An upstream ref naming a revision git doesn't have is an error, not
    // gone (git's own track says "gone" for it).
    let good = run_git(&work, &["rev-parse", "refs/remotes/origin/main"]);
    let loose = work.join(".git/refs/remotes/origin/main");
    std::fs::create_dir_all(loose.parent().unwrap()).unwrap();
    std::fs::write(&loose, "1111111111111111111111111111111111111111\n").unwrap();
    assert!(src.upstream().is_err(), "{:?}", src.upstream());
    // A ref file git can't parse, and a ref naming a blob: errors too.
    std::fs::write(&loose, "not-a-sha\n").unwrap();
    assert!(src.upstream().is_err(), "{:?}", src.upstream());
    let blob = run_git(&work, &["rev-parse", "HEAD:README.md"]);
    std::fs::write(&loose, format!("{blob}\n")).unwrap();
    assert!(src.upstream().is_err(), "{:?}", src.upstream());
    run_git(&work, &["update-ref", "refs/remotes/origin/main", &good]);

    // The upstream's ref gone.
    run_git(&work, &["update-ref", "-d", "refs/remotes/origin/main"]);
    assert_eq!(src.upstream().unwrap(), up(0, 0, true));

    // A local line as the upstream.
    run_git(&work, &["switch", "-c", "follower", "--track", "lane"]);
    assert_eq!(
        src.upstream().unwrap(),
        Some(Upstream {
            name: "lane".into(),
            ahead: 0,
            behind: 0,
            gone: false,
        })
    );

    // No upstream, a detached HEAD, an unborn line: nothing to say.
    run_git(&work, &["switch", "-c", "solo"]);
    assert_eq!(src.upstream().unwrap(), None);
    run_git(&work, &["switch", "--detach", "HEAD"]);
    assert_eq!(src.upstream().unwrap(), None);
    // A detached HEAD naming a revision git doesn't have: an error.
    let head = run_git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(
        work.join(".git/HEAD"),
        "2222222222222222222222222222222222222222\n",
    )
    .unwrap();
    assert!(src.upstream().is_err());
    std::fs::write(work.join(".git/HEAD"), format!("{head}\n")).unwrap();
    run_git(&work, &["switch", "--orphan", "fresh"]);
    assert_eq!(src.upstream().unwrap(), None);
}

#[test]
fn commit_messages_split_subject_body_and_trailers_and_fail_loudly() {
    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-q", "-b", "main"]);
    run_git(&repo, &["config", "user.email", "noreply@example.com"]);
    run_git(&repo, &["config", "user.name", "Test User"]);
    let commit = |file: &str, msg: &str, date: &str| {
        std::fs::write(repo.join(file), msg).unwrap();
        run_git(&repo, &["add", file]);
        let mut cmd = Command::new("git");
        for (k, _) in std::env::vars_os() {
            if k.to_string_lossy().starts_with("GIT_") {
                cmd.env_remove(k);
            }
        }
        let out = cmd
            .arg("-C")
            .arg(&repo)
            .args(["commit", "-q", "-m", msg])
            .env("GIT_AUTHOR_DATE", date)
            .env("GIT_COMMITTER_DATE", date)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        run_git(&repo, &["rev-parse", "HEAD"])
    };
    let c0 = commit("a.txt", "init", "2026-12-01T00:00:00Z");
    let c1 = commit(
        "b.txt",
        "fix the scan range\n\nFirst run scans from the oldest open item.\nIt logs what it skipped.\n\nTask: t12\nResolves: t7\nCo-Authored-By: A Model <noreply@example.com>",
        "2026-12-02T00:00:00Z",
    );
    let c2 = commit("c.txt", "subject only", "2026-12-03T00:00:00Z");
    let c3 = commit(
        "d.txt",
        "folded trailer\n\nTask: t13,\n t14",
        "2026-12-04T00:00:00Z",
    );
    let src = open(&repo).unwrap();

    let all = src.commit_messages(Some(&c0), &c3, None, 10).unwrap();
    assert!(!all.exceeded_cap);
    let ids: Vec<&str> = all.commits.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, [c3.as_str(), c2.as_str(), c1.as_str()], "newest first");
    let m1 = &all.commits[2];
    assert_eq!(m1.subject, "fix the scan range");
    assert_eq!(
        m1.body,
        "First run scans from the oldest open item.\nIt logs what it skipped."
    );
    assert_eq!(
        m1.trailers,
        vec![
            ("Task".to_string(), "t12".to_string()),
            ("Resolves".to_string(), "t7".to_string()),
            (
                "Co-Authored-By".to_string(),
                "A Model <noreply@example.com>".to_string()
            ),
        ]
    );
    let m2 = &all.commits[1];
    assert_eq!(m2.subject, "subject only");
    assert!(m2.body.is_empty());
    assert!(m2.trailers.is_empty());
    // A folded trailer comes back unfolded, and is cut from the body.
    let m3 = &all.commits[0];
    assert_eq!(
        m3.trailers,
        vec![("Task".to_string(), "t13, t14".to_string())]
    );
    assert!(m3.body.is_empty(), "{:?}", m3.body);

    // The cap keeps the newest and says it cut.
    let capped = src.commit_messages(None, &c3, None, 2).unwrap();
    assert!(capped.exceeded_cap);
    assert_eq!(capped.commits.len(), 2);
    assert_eq!(capped.commits[0].id, c3);

    // `since` keeps only newer commits.
    let since = 1_796_256_000 - 1; // just before 2026-12-03T00:00:00Z
    let newer = src.commit_messages(None, &c3, Some(since), 10).unwrap();
    let ids: Vec<&str> = newer.commits.iter().map(|c| c.id.as_str()).collect();
    assert_eq!(ids, [c3.as_str(), c2.as_str()]);

    // A revision the source lacks is an error, never an empty answer.
    let missing = "0123456789abcdef0123456789abcdef01234567";
    assert!(src.commit_messages(Some(missing), &c3, None, 10).is_err());
    assert!(src.commit_messages(None, missing, None, 10).is_err());
    assert!(
        src.commit_messages(None, "not-a-revision", None, 10)
            .is_err()
    );

    // Bytes 0x1E and 0x1F in a message are text, not separators; the newest
    // commit has no trailers (its last field is empty).
    let c4 = commit(
        "e.txt",
        "odd \u{1e} bytes \u{1f} here\n\nbody \u{1f}\u{1e} too",
        "2026-12-05T00:00:00Z",
    );
    let odd = src.commit_messages(Some(&c3), &c4, None, 10).unwrap();
    assert_eq!(odd.commits.len(), 1);
    assert_eq!(odd.commits[0].id, c4);
    assert_eq!(odd.commits[0].subject, "odd \u{1e} bytes \u{1f} here");
    assert_eq!(odd.commits[0].body, "body \u{1f}\u{1e} too");
    assert!(odd.commits[0].trailers.is_empty());
    let both = src.commit_messages(Some(&c2), &c4, None, 10).unwrap();
    assert_eq!(both.commits.len(), 2);
    assert_eq!(both.commits[1].trailers.len(), 1);
}
