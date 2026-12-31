//! Worktrees in throwaway repositories, targets and all under one temporary directory.

use super::*;
use std::collections::BTreeSet;
use tempfile::TempDir;

struct Lab {
    _dir: TempDir,
    root: PathBuf,
    repo: Repo,
}

fn git_ok(dir: &Path, args: &[&str]) {
    let identity = [
        "-c",
        "user.name=test",
        "-c",
        "user.email=noreply@example.com",
    ];
    let out = git(dir).args(identity).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn commit(dir: &Path, file: &str, text: &str) {
    let path = dir.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
    git_ok(dir, &["add", file]);
    git_ok(dir, &["commit", "-q", "-m", file]);
}

impl Lab {
    /// A bare origin and a main checkout `demo` with one pushed commit.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        // git answers with resolved paths, and macOS's temporary directory is behind a link.
        let root = fs::canonicalize(dir.path()).unwrap();
        let main = root.join("demo");
        git_ok(&root, &["init", "-q", "--bare", "-b", "main", "origin.git"]);
        git_ok(&root, &["init", "-q", "-b", "main", "demo"]);
        git_ok(&main, &["remote", "add", "origin", "../origin.git"]);
        commit(&main, "README.md", "hello\n");
        git_ok(&main, &["push", "-q", "-u", "origin", "main"]);
        let targets = root.join("targets");
        fs::create_dir_all(&targets).unwrap();
        let repo = Repo::of(&main, &targets).unwrap();
        assert_eq!(repo.main, main);
        Self {
            _dir: dir,
            root,
            repo,
        }
    }

    /// A seed target and its vendored crates' one, each holding a file and a stale incremental dir.
    fn seed(&self) -> PathBuf {
        let seed = self.root.join("seed");
        for (dir, text) in [("seed/debug", "warm"), ("seed-vendor/debug", "warm vendor")] {
            fs::create_dir_all(self.root.join(dir).join("incremental/old-session")).unwrap();
            fs::write(
                self.root.join(dir).join("incremental/old-session/blob"),
                "stale",
            )
            .unwrap();
            fs::write(self.root.join(dir).join("marker"), text).unwrap();
        }
        seed
    }

    fn start(&self, name: &str, seed: Option<&Path>) -> Result<String, String> {
        let mut out = Vec::new();
        self.repo.start(name, None, seed, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn clean(&self, name: &str, force: bool) -> Result<String, String> {
        let mut out = Vec::new();
        self.repo.clean(name, force, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    fn wt(&self, name: &str) -> Worktree {
        self.repo.worktree(name).unwrap()
    }

    fn has_branch(&self, name: &str) -> bool {
        self.repo.has_ref(&format!("refs/heads/{name}"))
    }
}

#[test]
fn a_start_without_a_seed_is_cold_and_refuses_what_is_there() {
    let lab = Lab::new();
    let wt = lab.wt("cold");
    assert_eq!(wt.dir, lab.root.join("demo-wt-cold"));
    let said = lab.start("cold", None).unwrap();
    assert!(said.contains("No seed at"), "{said}");
    assert!(
        said.contains(&format!("\ncd {}\n", wt.dir.display())),
        "{said}"
    );
    let export = format!("\nexport CARGO_TARGET_DIR={}\n", wt.target.display());
    assert!(said.contains(&export), "{said}");
    assert!(wt.dir.join("README.md").is_file() && !wt.target.exists());

    assert!(lab.start("cold", None).unwrap_err().contains("branch cold"));
    let taken = lab.wt("taken");
    fs::create_dir_all(&taken.vendor_target).unwrap();
    assert!(
        lab.start("taken", None)
            .unwrap_err()
            .contains("already exists")
    );
    assert!(!lab.has_branch("taken") && !taken.dir.exists());
    let mut out = Vec::new();
    let nowhere = lab.repo.start("x", Some("no-such"), None, &mut out);
    assert!(nowhere.unwrap_err().contains("no commit"));
}

#[test]
fn a_seeded_worktree_with_unmerged_work_keeps_its_branch() {
    let lab = Lab::new();
    let wt = lab.wt("feat");
    let said = lab.start("feat", Some(&lab.seed())).unwrap();
    assert_eq!(said.matches("Seeded ").count(), 2, "{said}");
    let marker = |dir: &Path| fs::read_to_string(dir.join("debug/marker")).unwrap();
    assert_eq!(marker(&wt.target), "warm");
    assert_eq!(marker(&wt.vendor_target), "warm vendor");
    assert!(
        !wt.target.join("debug/incremental").exists()
            && !wt.vendor_target.join("debug/incremental").exists(),
        "stale incremental dirs must be stripped from cloned seed targets"
    );

    commit(&wt.dir, "feat.txt", "feature\n");
    fs::write(wt.dir.join("dirty.txt"), "dirty\n").unwrap();
    assert!(
        lab.clean("feat", false)
            .unwrap_err()
            .contains("uncommitted")
    );
    assert!(wt.dir.is_dir() && wt.target.is_dir());

    let said = lab.clean("feat", true).unwrap();
    assert!(said.contains("not merged into origin/main"), "{said}");
    assert!(!wt.dir.exists() && !wt.target.exists() && !wt.vendor_target.exists());
    assert!(lab.has_branch("feat"));
}

#[test]
fn a_failed_start_leaves_nothing_behind() {
    let lab = Lab::new();
    let wt = lab.wt("feat");
    // git refuses a branch under a name that is already a branch directory.
    git_ok(&lab.repo.main, &["branch", "feat/part"]);
    lab.start("feat", Some(&lab.seed())).unwrap_err();
    assert!(!wt.dir.exists() && !wt.target.exists() && !wt.vendor_target.exists());
}

#[test]
fn a_merged_branch_goes_with_its_worktree_and_its_remote_stays() {
    let lab = Lab::new();
    let wt = lab.wt("merged");
    lab.start("merged", None).unwrap();
    commit(&wt.dir, "merged.txt", "merged\n");
    git_ok(&wt.dir, &["push", "-q", "origin", "merged"]);
    git_ok(&lab.repo.main, &["merge", "-q", "--ff-only", "merged"]);
    git_ok(&lab.repo.main, &["push", "-q", "origin", "main"]);
    // Asked from inside the worktree that is about to go, as a person does.
    let inside = Repo::of(&wt.dir, &lab.repo.target_root).unwrap();
    assert_eq!(inside.main, lab.repo.main);
    let mut out = Vec::new();
    inside.clean("merged", false, &mut out).unwrap();
    let said = String::from_utf8(out).unwrap();
    assert!(said.contains("git push origin --delete merged"), "{said}");
    assert!(!wt.dir.exists() && !lab.has_branch("merged"));
    git_ok(
        &lab.root.join("origin.git"),
        &["show-ref", "--verify", "refs/heads/merged"],
    );
}

#[test]
fn an_orphaned_target_is_removed_and_nothing_at_all_is_an_error() {
    let lab = Lab::new();
    let wt = lab.wt("gone");
    fs::create_dir_all(&wt.vendor_target).unwrap();
    let said = lab.clean("gone", false).unwrap();
    assert!(said.contains("Removed target dir"), "{said}");
    assert!(!wt.vendor_target.exists());
    assert!(
        lab.clean("gone", false)
            .unwrap_err()
            .contains("nothing to clean")
    );

    let stranger = lab.wt("stranger").dir;
    fs::create_dir_all(&stranger).unwrap();
    assert!(
        lab.clean("stranger", true)
            .unwrap_err()
            .contains("not a worktree")
    );
    assert!(stranger.is_dir());
}

#[test]
fn main_and_a_branch_the_worktree_left_are_kept() {
    let lab = Lab::new();
    let main = &lab.repo.main;
    assert!(
        lab.clean("main", false)
            .unwrap()
            .contains("Kept protected branch main")
    );
    git_ok(main, &["checkout", "-q", "--detach", "HEAD"]);
    let wt = lab.wt("main");
    git_ok(
        main,
        &["worktree", "add", "-q", wt.dir.to_str().unwrap(), "main"],
    );
    let said = lab.clean("main", false).unwrap();
    assert!(said.contains("Removed worktree") && said.contains("Kept protected branch main"));
    assert!(lab.has_branch("main"));
    git_ok(main, &["checkout", "-q", "main"]);

    lab.start("left", None).unwrap();
    git_ok(&lab.wt("left").dir, &["checkout", "-q", "--detach", "HEAD"]);
    assert!(lab.clean("left", false).unwrap().contains("was not on it"));
    assert!(lab.has_branch("left"));
}

#[test]
fn names_that_are_no_folder_or_no_branch_are_refused() {
    for bad in [
        "", "-bad", ".hidden", "a/b", "a..b", "a.", "foo.lock", "a b", "é",
    ] {
        assert!(check_name(bad).is_err(), "{bad:?}");
    }
    for good in ["a", "t12-fix", "v1.2_x"] {
        assert!(check_name(good).is_ok(), "{good:?}");
    }
    assert_eq!(quoted(Path::new("/a/b-c")), "/a/b-c");
    assert_eq!(quoted(Path::new("/a b/it's")), r"'/a b/it'\''s'");
}

/// Cargo reuses the seed but rebuilds the workspace's own crates: no test program of the new
/// worktree holds the seed's path, or the main checkout's other than as the start of its own.
#[test]
fn a_seeded_build_names_neither_the_seed_nor_the_main_checkout() {
    let lab = Lab::new();
    let main = &lab.repo.main;
    let manifest =
        "[package]\nname = \"seeddemo\"\nversion = \"0.1.0\"\nedition = \"2024\"\n[workspace]\n";
    commit(main, "Cargo.toml", manifest);
    commit(
        main,
        "src/lib.rs",
        "pub const DIR: &str = env!(\"CARGO_MANIFEST_DIR\");\n#[test]\nfn dir() {\n    println!(\"{DIR}\");\n}\n",
    );
    commit(
        main,
        "tests/paths.rs",
        "#[test]\nfn baked() {\n    println!(\"{}{}\", env!(\"CARGO_MANIFEST_DIR\"), env!(\"CARGO_TARGET_TMPDIR\"));\n}\n",
    );
    let build = |dir: &Path, target: &Path| -> BTreeSet<PathBuf> {
        let out = Command::new("cargo")
            .args(["test", "--no-run", "--offline", "--message-format=json"])
            .current_dir(dir)
            .env("CARGO_TARGET_DIR", target)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter_map(|message| message["executable"].as_str().map(PathBuf::from))
            .collect()
    };
    let seed = lab.root.join("cargo-seed");
    build(main, &seed);
    commit(
        main,
        "Cargo.lock",
        &fs::read_to_string(main.join("Cargo.lock")).unwrap(),
    );
    git_ok(main, &["push", "-q", "origin", "main"]);

    lab.start("seeded", Some(&seed)).unwrap();
    let wt = lab.wt("seeded");
    let programs = build(&wt.dir, &wt.target);
    assert_eq!(programs.len(), 2, "{programs:?}");
    let (seed, own) = (seed.display().to_string(), wt.dir.display().to_string());
    let main = main.display().to_string();
    for program in &programs {
        let bytes = fs::read(program).unwrap();
        let holds = |path: &str| memchr::memmem::find_iter(&bytes, path.as_bytes()).count();
        assert!(
            holds(&own) > 0,
            "{}: the check sees paths",
            program.display()
        );
        assert_eq!(holds(&seed), 0, "{}: the seed's path", program.display());
        assert_eq!(
            holds(&main),
            holds(&own),
            "{}: the main checkout's",
            program.display()
        );
    }
}
