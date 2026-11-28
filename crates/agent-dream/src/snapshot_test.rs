use super::*;
use std::process::Command;

const CONF: &str = "
# dream-snapshot
dir = /home/.dream-snapshots
keep = 3
floor_gib = 100   # GiB
owner = 1000
source.dev = /home/user/dev
source.research = /home/user/research
source.data = /home/user/dev/inner
";

#[test]
fn the_configuration_reads_like_the_helper_reads_it() {
    let c = Config::parse(CONF).unwrap();
    assert_eq!(c.dir, PathBuf::from("/home/.dream-snapshots"));
    assert_eq!((c.keep, c.floor_gib), (3, 100));
    assert_eq!(c.sources.len(), 3);
    assert_eq!(
        c.snapshot_dir(12),
        PathBuf::from("/home/.dream-snapshots/12")
    );
    assert!(
        Config::parse("keep = 3\nsource.dev = /x").is_err(),
        "no dir"
    );
    assert!(Config::parse("dir = /s").is_err(), "no source");
    assert!(Config::parse("dir = /s\nsource.dev = relative").is_err());
    assert!(Config::parse("dir = /s\nsource.dev = /x\nbogus = 1").is_err());
}

#[test]
fn a_path_belongs_to_the_deepest_source_holding_it() {
    let c = Config::parse(CONF).unwrap();
    let (name, root, rel) = c
        .locate(Path::new("/home/user/dev/rmuxai/src/a.rs"))
        .unwrap();
    assert_eq!((name, root), ("dev", Path::new("/home/user/dev")));
    assert_eq!(rel, PathBuf::from("rmuxai/src/a.rs"));
    assert_eq!(
        c.locate(Path::new("/home/user/dev/inner/x")).unwrap().0,
        "data"
    );
    assert_eq!(
        c.locate(Path::new("/home/user/dev")).unwrap().2,
        PathBuf::new()
    );
    assert!(c.locate(Path::new("/home/user/devx/a")).is_none());
    assert!(c.locate(Path::new("/home/user/dev/../.ssh/id")).is_none());
    assert!(c.locate(Path::new("dev/a")).is_none());
}

#[test]
fn moved_refs_are_named_with_both_ends() {
    let m = |v: &[(&str, &str)]| -> BTreeMap<String, String> {
        v.iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    };
    let before = m(&[
        ("refs/heads/main", "a1"),
        ("refs/heads/old", "b1"),
        ("refs/tags/v1", "c1"),
    ]);
    let after = m(&[
        ("refs/heads/main", "a2"),
        ("refs/heads/dream/5/x", "d1"),
        ("refs/tags/v1", "c1"),
    ]);
    let got = ref_changes(&before, &after);
    let names: Vec<&str> = got.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(
        names,
        ["refs/heads/dream/5/x", "refs/heads/main", "refs/heads/old"]
    );
    assert_eq!(got[0].before, None);
    assert_eq!(got[1].after.as_deref(), Some("a2"));
    assert_eq!(got[2].after, None);
}

fn write(p: &Path, s: &str) {
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(p, s).unwrap();
}

/// A "snapshot" made of hard links: the same inodes, as a btrfs snapshot
/// keeps them, so untouched files match and replaced ones don't.
fn linked_copy(from: &Path, to: &Path) {
    assert!(
        Command::new("cp")
            .arg("-al")
            .arg(from)
            .arg(to)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn changes_lists_what_was_added_deleted_and_replaced() {
    let t = tempfile::tempdir().unwrap();
    let live = t.path().join("live");
    write(&live.join("keep.txt"), "same");
    write(&live.join("gone.txt"), "x");
    write(&live.join("swap.txt"), "old");
    write(&live.join("olddir/a"), "x");
    write(&live.join("repo/.git/HEAD"), "ref: refs/heads/main\n");
    write(&live.join("repo/src/a.rs"), "fn a() {}");
    let snap = t.path().join("snap");
    linked_copy(&live, &snap);

    fs::remove_file(live.join("gone.txt")).unwrap();
    fs::remove_dir_all(live.join("olddir")).unwrap();
    // An editor's save: a new file renamed over the old one.
    write(&live.join("swap.new"), "new");
    fs::rename(live.join("swap.new"), live.join("swap.txt")).unwrap();
    write(&live.join("newdir/b"), "x");
    write(&live.join("repo/src/b.rs"), "fn b() {}");
    write(&live.join("repo/.git/objects/zz"), "not listed");

    let got = changes("dev", &snap, &live).unwrap();
    let lines: Vec<String> = got
        .files
        .iter()
        .map(|c| format!("{} {}", c.kind.letter(), c.path))
        .collect();
    assert_eq!(
        lines,
        [
            "D gone.txt",
            "A newdir/",
            "D olddir/",
            "A repo/src/b.rs",
            "M swap.txt"
        ]
    );
}

fn btrfs_here() -> Option<tempfile::TempDir> {
    let t = tempfile::tempdir_in("/var/tmp").ok()?;
    let ok = Command::new("btrfs")
        .args(["subvolume", "create"])
        .arg(t.path().join("probe"))
        .output()
        .is_ok_and(|o| o.status.success());
    if !ok {
        eprintln!("skipping: /var/tmp isn't btrfs, or no btrfs command");
        return None;
    }
    let _ = fs::remove_dir(t.path().join("probe"));
    Some(t)
}

fn btrfs(args: &[&str], paths: &[&Path]) {
    let mut c = Command::new("btrfs");
    c.args(args);
    for p in paths {
        c.arg(p);
    }
    assert!(
        c.output().unwrap().status.success(),
        "btrfs {args:?} {paths:?}"
    );
}

/// Removes a read-only snapshot as an ordinary user may: writable, then
/// emptied.
fn drop_snapshot(p: &Path) {
    btrfs(
        &["property", "set", "-ts"],
        &[p, Path::new("ro"), Path::new("false")],
    );
    fs::remove_dir_all(p).unwrap();
}

#[test]
fn a_real_snapshot_shows_edits_in_place_and_leaves_build_output_out() {
    let Some(t) = btrfs_here() else { return };
    let live = t.path().join("dev");
    btrfs(&["subvolume", "create"], &[&live]);
    write(&live.join("repo/src/a.rs"), "fn a() {}");
    write(&live.join("repo/notes.md"), "same");
    btrfs(&["subvolume", "create"], &[&live.join("repo/target")]);
    write(&live.join("repo/target/out.bin"), "built");
    assert!(
        Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(live.join("repo"))
            .status()
            .unwrap()
            .success()
    );
    let git = |args: &[&str]| {
        assert!(
            Command::new("git")
                .args(["-c", "user.name=t", "-c", "user.email=t@example.invalid"])
                .args(args)
                .current_dir(live.join("repo"))
                .output()
                .unwrap()
                .status
                .success(),
            "git {args:?}"
        )
    };
    git(&["add", "src", "notes.md"]);
    git(&["commit", "-qm", "one"]);
    let snaps = t.path().join("snaps");
    fs::create_dir(&snaps).unwrap();
    let snap = snaps.join("dev");
    btrfs(&["subvolume", "snapshot", "-r"], &[&live, &snap]);

    // In place: same inode, new contents.
    fs::OpenOptions::new()
        .append(true)
        .open(live.join("repo/src/a.rs"))
        .and_then(|mut f| std::io::Write::write_all(&mut f, b"\nfn b() {}"))
        .unwrap();
    write(&live.join("repo/target/more.bin"), "rebuilt");
    git(&["checkout", "-qb", "dream/7/fix"]);
    git(&["commit", "-qam", "two"]);

    let got = changes("dev", &snap, &live).unwrap();
    let lines: Vec<String> = got
        .files
        .iter()
        .map(|c| format!("{} {}", c.kind.letter(), c.path))
        .collect();
    assert_eq!(lines, ["M repo/src/a.rs"]);
    assert_eq!(got.repos.len(), 1);
    let names: Vec<&str> = got.repos[0].refs.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["refs/heads/dream/7/fix"]);

    // Undo the file, then the whole repo directory: build output comes back
    // into the restored tree, and nothing is deleted.
    let conf = Config {
        dir: t.path().to_path_buf(),
        keep: 3,
        floor_gib: 0,
        sources: vec![("dev".into(), live.clone())],
    };
    // The snapshot directory for id 0 is <dir>/0/dev.
    fs::create_dir(t.path().join("0")).unwrap();
    btrfs(
        &["subvolume", "snapshot", "-r"],
        &[&snap, &t.path().join("0/dev")],
    );
    let u = plan_undo(&conf, 0, &live.join("repo/src/a.rs")).unwrap();
    assert!(u.from.is_some() && u.aside.is_some());
    apply_undo(&u).unwrap();
    assert_eq!(
        fs::read_to_string(live.join("repo/src/a.rs")).unwrap(),
        "fn a() {}"
    );
    assert!(live.join("repo/src/a.rs.undone-0").exists());
    assert!(
        plan_undo(&conf, 0, &live.join("repo/src/a.rs")).is_err(),
        "aside is taken"
    );

    let u = plan_undo(&conf, 0, &live.join("repo")).unwrap();
    let notes = apply_undo(&u).unwrap();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(
        fs::read_to_string(live.join("repo/target/more.bin")).unwrap(),
        "rebuilt"
    );
    assert!(live.join("repo.undone-0/src/a.rs").exists());
    assert!(
        plan_undo(&conf, 0, &live.join("repo/target/out.bin")).is_err(),
        "build output"
    );
    assert!(plan_undo(&conf, 0, &live).is_err(), "the whole tree");

    let added = live.join("new.txt");
    write(&added, "x");
    let u = plan_undo(&conf, 0, &added).unwrap();
    assert!(u.from.is_none());
    apply_undo(&u).unwrap();
    assert!(!added.exists() && live.join("new.txt.undone-0").exists());

    drop_snapshot(&t.path().join("0/dev"));
    drop_snapshot(&snap);
    let _ = fs::remove_dir_all(live.join("repo.undone-0/target"));
    fs::remove_dir_all(&live).unwrap();
}

/// The helper itself, in its test mode (an ordinary user, a configuration
/// the user owns), over subvolumes in /var/tmp.
fn helper_in(t: &Path, keep: u32, min_age_hours: u32, args: &[&str]) -> (bool, String) {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packaging/dream-snapshot/dream-snapshot");
    let conf = t.join("conf");
    let me = Command::new("id").arg("-u").output().unwrap();
    let me = String::from_utf8_lossy(&me.stdout).trim().to_string();
    fs::write(
        &conf,
        format!(
            "dir = {}\nkeep = {keep}\nmin_age_hours = {min_age_hours}\nfloor_gib = 0\nowner = {me}\nsource.dev = {}\n",
            t.join("snaps").display(),
            t.join("dev").display()
        ),
    )
    .unwrap();
    let out = Command::new("bash")
        .arg(&script)
        .args(args)
        .env("DREAM_SNAPSHOT_TEST", "1")
        .env("DREAM_SNAPSHOT_CONF", &conf)
        .output()
        .unwrap();
    let text =
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    (out.status.success(), text)
}

fn snapshot_ids(t: &Path) -> Vec<String> {
    let mut v: Vec<String> = fs::read_dir(t.join("snaps"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    v.sort_by_key(|s| s.parse::<u64>().unwrap_or(u64::MAX));
    v
}

#[test]
fn a_run_of_takes_never_prunes_a_young_snapshot() {
    let Some(t) = btrfs_here() else { return };
    let t = t.path();
    btrfs(&["subvolume", "create"], &[&t.join("dev")]);
    write(&t.join("dev/a.txt"), "a");
    fs::create_dir(t.join("snaps")).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(t.join("snaps"), fs::Permissions::from_mode(0o755)).unwrap();

    // A dream's own snapshot, then three quick takes, as a dream might try:
    // keep is 3, but none of them is a day old, so all four stay.
    for id in ["5", "6", "7", "8"] {
        let (ok, text) = helper_in(t, 3, 24, &["take", id]);
        assert!(ok, "take {id}: {text}");
    }
    assert_eq!(snapshot_ids(t), ["5", "6", "7", "8"]);
    let (_, text) = helper_in(t, 3, 24, &["prune"]);
    assert!(text.contains("under 24 hours old"), "{text}");
    assert_eq!(snapshot_ids(t), ["5", "6", "7", "8"]);

    // With no minimum age, keep is kept: the oldest go.
    let (ok, text) = helper_in(t, 3, 0, &["prune"]);
    assert!(ok, "{text}");
    assert_eq!(snapshot_ids(t), ["6", "7", "8"]);

    // Taking needs a number, and never overwrites.
    assert!(!helper_in(t, 3, 0, &["take", "9;id"]).0);
    assert!(!helper_in(t, 3, 0, &["take", "8"]).0);

    for id in snapshot_ids(t) {
        drop_snapshot(&t.join("snaps").join(&id).join("dev"));
        fs::remove_dir_all(t.join("snaps").join(&id)).unwrap();
    }
    fs::remove_dir_all(t.join("dev")).unwrap();
}
