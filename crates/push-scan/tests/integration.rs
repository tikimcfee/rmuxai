//! Hermetic integration tests for the standalone zero-DB `push-scan` binary.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_push-scan"))
}

const OWNER_EMAIL: &str = concat!("owner", "@example.com");

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Repo Owner")
        .env("GIT_AUTHOR_EMAIL", OWNER_EMAIL)
        .env("GIT_COMMITTER_NAME", "Repo Owner")
        .env("GIT_COMMITTER_EMAIL", OWNER_EMAIL)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn run_scan_cmd(dir: &Path, args: &[&str], env: &[(&str, Option<&str>)]) -> Output {
    let mut cmd = Command::new(bin());
    cmd.current_dir(dir).args(args);
    for (k, v) in env {
        match v {
            Some(val) => {
                cmd.env(k, val);
            }
            None => {
                cmd.env_remove(k);
            }
        }
    }
    cmd.output().expect("spawn push-scan")
}

struct Fixture {
    _tmp: TempDir,
    repo: PathBuf,
    patterns: PathBuf,
    empty_home: PathBuf,
    empty_patterns: PathBuf,
}

fn setup_fixture() -> Fixture {
    let tmp = TempDir::new().expect("tempdir");
    let origin = tmp.path().join("origin.git");
    let repo = tmp.path().join("repo");
    let empty_home = tmp.path().join("empty-home");
    fs::create_dir_all(&empty_home).unwrap();

    git(
        tmp.path(),
        &[
            "init",
            "-q",
            "--bare",
            "-b",
            "main",
            origin.to_str().unwrap(),
        ],
    );
    git(
        tmp.path(),
        &["init", "-q", "-b", "main", repo.to_str().unwrap()],
    );
    git(&repo, &["config", "user.name", "Repo Owner"]);
    git(&repo, &["config", "user.email", OWNER_EMAIL]);
    git(
        &repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    fs::write(repo.join("base.txt"), "clean base\n").unwrap();
    git(&repo, &["add", "base.txt"]);
    git(&repo, &["commit", "-q", "-m", "initial commit"]);
    git(&repo, &["push", "-q", "-u", "origin", "main"]);

    let priv_host = concat!("secret", "host99");
    let patterns = tmp.path().join("patterns.txt");
    fs::write(
        &patterns,
        format!("# Comment line\r\n{priv_host}   \r\n\r\ncustom-token-[0-9]+  \t\r\n"),
    )
    .unwrap();

    let empty_patterns = tmp.path().join("empty-patterns.txt");
    fs::write(&empty_patterns, "# only comments\n\n   # indented\n   \n").unwrap();

    Fixture {
        _tmp: tmp,
        repo,
        patterns,
        empty_home,
        empty_patterns,
    }
}

#[test]
fn range_mode_matches_full_contract() {
    let fx = setup_fixture();
    let pat = fx.patterns.to_str().unwrap();
    let empty_home = fx.empty_home.to_str().unwrap();
    let empty_pat = fx.empty_patterns.to_str().unwrap();

    let fake_home = concat!("/home/", "alice");
    let fake_home2 = concat!("/home/", "user2");
    let fake_mac = concat!("/", "Users", "/", "bob");
    let fake_email = concat!("alice", "@example.com");
    let fake_email2 = concat!("not-noreply", "@example.com");
    let fake_key = concat!("-----BEGIN ", "OPENSSH PRIVATE KEY-----");
    let priv_host = concat!("secret", "host99");

    // 1. Clean branch with safe placeholders passes (exit 0).
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "clean-br", "origin/main"],
    );
    fs::write(
        fx.repo.join("safe.txt"),
        "Path: /home/user/dev/project\nCo-Authored-By: Helper <noreply@example.com>\n",
    )
    .unwrap();
    git(&fx.repo, &["add", "safe.txt"]);
    git(
        &fx.repo,
        &[
            "commit",
            "-q",
            "-m",
            "safe docs using /home/user and noreply@example.com",
        ],
    );
    let out = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("push-scan: clean"));

    // 2. Missing or comment-only patterns exit 2 unless --builtin-only or --skip-if-no-patterns.
    let missing = run_scan_cmd(
        &fx.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", None), ("HOME", Some(empty_home))],
    );
    assert_eq!(missing.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("private patterns file not found"));

    let empty = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(empty_pat))]);
    assert_eq!(empty.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&empty.stderr).contains("no active patterns"));

    let builtin = run_scan_cmd(
        &fx.repo,
        &["--builtin-only"],
        &[("PUSH_SCAN_PATTERNS", None), ("HOME", Some(empty_home))],
    );
    assert_eq!(builtin.status.code(), Some(0));

    let skipped = run_scan_cmd(
        &fx.repo,
        &["--skip-if-no-patterns"],
        &[("PUSH_SCAN_PATTERNS", None), ("HOME", Some(empty_home))],
    );
    assert_eq!(skipped.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&skipped.stdout).contains("skipped"));

    // 3. Added lines: home paths, macOS path, emails, private key, case-insensitive private pattern.
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "bad-lines", "origin/main"],
    );
    fs::write(
        fx.repo.join("leaks.txt"),
        format!(
            "ok line\n\
             both /home/user/ok and {fake_home}/secret and /home/user{fake_home}\n\
             mac path {fake_mac}/work\n\
             contact {fake_email} (and noreply@example.com and {fake_email2})\n\
             {fake_key}\n\
             UPPERCASE HOST: {}\n\
             prefix check {fake_home2}/work\n",
            priv_host.to_ascii_uppercase()
        ),
    )
    .unwrap();
    git(&fx.repo, &["add", "leaks.txt"]);
    git(&fx.repo, &["commit", "-q", "-m", "add sample file"]);

    let hit = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(hit.status.code(), Some(1));
    let s = String::from_utf8_lossy(&hit.stdout);
    assert!(s.contains(&format!("leaks.txt:2: {fake_home}")), "{s}");
    assert!(s.contains(&format!("leaks.txt:3: {fake_mac}")), "{s}");
    assert!(s.contains(&format!("leaks.txt:4: {fake_email}")), "{s}");
    assert!(s.contains(&format!("leaks.txt:4: {fake_email2}")), "{s}");
    assert!(s.contains(&format!("leaks.txt:5: {fake_key}")), "{s}");
    assert!(s.contains("leaks.txt:6: "), "{s}");
    assert!(s.contains(&format!("leaks.txt:7: {fake_home2}")), "{s}");

    // 3b. --redact never echoes matched private text.
    let red = run_scan_cmd(
        &fx.repo,
        &["--redact"],
        &[("PUSH_SCAN_PATTERNS", Some(pat))],
    );
    assert_eq!(red.status.code(), Some(1));
    let rs = String::from_utf8_lossy(&red.stdout);
    let re = String::from_utf8_lossy(&red.stderr);
    assert!(rs.contains("leaks.txt:2 (non-generic home path)"), "{rs}");
    assert!(rs.contains("leaks.txt:6 (private pattern)"), "{rs}");
    assert!(!rs.to_ascii_lowercase().contains(priv_host), "{rs}");
    assert!(!rs.contains("alice"), "{rs}");
    assert!(!re.to_ascii_lowercase().contains(priv_host), "{re}");

    // 4. Commit message only + --head scanning an unmerged branch from main.
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "bad-msg", "origin/main"],
    );
    fs::write(fx.repo.join("harmless.txt"), "harmless\n").unwrap();
    git(&fx.repo, &["add", "harmless.txt"]);
    git(
        &fx.repo,
        &[
            "commit",
            "-q",
            "-m",
            &format!("mention {priv_host} in commit log"),
        ],
    );
    let sha = git(&fx.repo, &["rev-parse", "--short", "HEAD"]);
    git(&fx.repo, &["checkout", "-q", "main"]);

    let msg_hit = run_scan_cmd(
        &fx.repo,
        &["--base", "origin/main", "--head", "bad-msg"],
        &[("PUSH_SCAN_PATTERNS", Some(pat))],
    );
    assert_eq!(msg_hit.status.code(), Some(1));
    let ms = String::from_utf8_lossy(&msg_hit.stdout);
    assert!(ms.contains(&format!("commit {sha}: {priv_host}")), "{ms}");

    // 5. Add-then-remove content & add-then-rename filename still caught per commit.
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "ephemeral", "origin/main"],
    );
    let bad_fname = format!("{priv_host}-temp.txt");
    fs::write(fx.repo.join(&bad_fname), format!("leaked {priv_host}\n")).unwrap();
    git(&fx.repo, &["add", &bad_fname]);
    git(&fx.repo, &["commit", "-q", "-m", "add secret"]);
    fs::write(fx.repo.join(&bad_fname), "clean now\n").unwrap();
    git(&fx.repo, &["mv", &bad_fname, "clean-name.txt"]);
    git(&fx.repo, &["commit", "-q", "-am", "scrub and rename"]);

    let eph = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(eph.status.code(), Some(1));
    let es = String::from_utf8_lossy(&eph.stdout);
    assert!(es.contains(&format!("{bad_fname}:1: {priv_host}")), "{es}");
    assert!(es.contains(&format!("{bad_fname}:0: {priv_host}")), "{es}");

    // 6. diff.noprefix=true, quoted filename, and added line starting with "++ ".
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "header-edges", "origin/main"],
    );
    git(&fx.repo, &["config", "diff.noprefix", "true"]);
    let quoted = "weird\"quote.txt";
    fs::write(
        fx.repo.join(quoted),
        format!("++ {priv_host} on plus-plus line\nsecond line {fake_home}\n"),
    )
    .unwrap();
    git(&fx.repo, &["add", "--", quoted]);
    git(&fx.repo, &["commit", "-q", "-m", "edge headers"]);
    let edge = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(edge.status.code(), Some(1));
    let edges = String::from_utf8_lossy(&edge.stdout);
    assert!(edges.contains(&format!(":1: {priv_host}")), "{edges}");
    assert!(edges.contains(&format!(":2: {fake_home}")), "{edges}");
    git(&fx.repo, &["config", "--unset", "diff.noprefix"]);

    // 7. Binary file with NUL bytes and ESC control chars is scanned and sanitized.
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "bad-binary", "origin/main"],
    );
    let mut bin_data = b"\x00\x01\x1b[31m".to_vec();
    bin_data.extend_from_slice(priv_host.as_bytes());
    bin_data.extend_from_slice(b"\x1b[0m\x00\xff\n");
    fs::write(fx.repo.join("blob.bin"), &bin_data).unwrap();
    git(&fx.repo, &["add", "blob.bin"]);
    git(&fx.repo, &["commit", "-q", "-m", "add binary"]);

    let bhit = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(bhit.status.code(), Some(1));
    let bs = String::from_utf8_lossy(&bhit.stdout);
    assert!(bs.contains(&format!("blob.bin:1: {priv_host}")), "{bs}");
    assert!(!bhit.stdout.contains(&0x1b), "ESC must be stripped");

    // 8. Copies with diff.renames=copies and merged orphan root with log.showRoot=false.
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "bad-copy", "origin/main"],
    );
    git(&fx.repo, &["config", "diff.renames", "copies"]);
    let copy_name = format!("{priv_host}-copy.txt");
    fs::copy(fx.repo.join("base.txt"), fx.repo.join(&copy_name)).unwrap();
    git(&fx.repo, &["add", &copy_name]);
    git(&fx.repo, &["commit", "-q", "-m", "copy file"]);
    let chit = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(chit.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&chit.stdout).contains(&format!("{copy_name}:0: {priv_host}")));
    git(&fx.repo, &["config", "--unset", "diff.renames"]);

    git(&fx.repo, &["checkout", "-q", "--orphan", "orphan-root"]);
    git(&fx.repo, &["rm", "-rf", "-q", "."]);
    let root_name = format!("{priv_host}-root.txt");
    fs::write(fx.repo.join(&root_name), format!("root leak {priv_host}\n")).unwrap();
    git(&fx.repo, &["add", &root_name]);
    git(&fx.repo, &["commit", "-q", "-m", "orphan root"]);
    git(
        &fx.repo,
        &["checkout", "-q", "-b", "merged-root", "origin/main"],
    );
    git(
        &fx.repo,
        &[
            "merge",
            "-q",
            "--allow-unrelated-histories",
            "-m",
            "merge orphan",
            "orphan-root",
        ],
    );
    git(&fx.repo, &["config", "log.showRoot", "false"]);
    let rhit = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(rhit.status.code(), Some(1));
    let rs = String::from_utf8_lossy(&rhit.stdout);
    assert!(rs.contains(&format!("{root_name}:1: {priv_host}")), "{rs}");
    assert!(rs.contains(&format!("{root_name}:0: {priv_host}")), "{rs}");
}

#[test]
fn streams_unbounded_past_two_mib_without_truncation() {
    let fx = setup_fixture();
    let pat = fx.patterns.to_str().unwrap();
    let priv_host = concat!("secret", "host99");

    git(
        &fx.repo,
        &["checkout", "-q", "-b", "huge-diff", "origin/main"],
    );
    // Write > 3 MiB of clean lines before the leak at the very end to prove no 2 MiB cap exists.
    let mut big = String::with_capacity(3_400_000);
    let pad = "clean-padding-line-without-any-sensitive-content-0123456789abcdef\n";
    while big.len() < 3_200_000 {
        big.push_str(pad);
    }
    big.push_str(&format!("tail leak {priv_host}\n"));
    fs::write(fx.repo.join("huge.txt"), &big).unwrap();
    git(&fx.repo, &["add", "huge.txt"]);
    git(&fx.repo, &["commit", "-q", "-m", "add large file"]);

    let out = run_scan_cmd(&fx.repo, &[], &[("PUSH_SCAN_PATTERNS", Some(pat))]);
    assert_eq!(out.status.code(), Some(1));
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(s.contains(priv_host), "leak past 3 MiB must be caught: {s}");
}

#[test]
fn tracked_mode_excludes_skips_binary_and_bad_regex_never_leaks_pattern() {
    let fx = setup_fixture();
    let pat = fx.patterns.to_str().unwrap();
    let priv_host = concat!("secret", "host99");

    fs::create_dir_all(fx.repo.join("out")).unwrap();
    fs::write(fx.repo.join("out/ignored.txt"), format!("{priv_host}\n")).unwrap();
    fs::write(
        fx.repo.join("bin.dat"),
        format!("\0{priv_host}\n").as_bytes(),
    )
    .unwrap();
    fs::write(fx.repo.join("live.txt"), format!("bad {priv_host}\n")).unwrap();
    git(&fx.repo, &["add", "out/ignored.txt", "bin.dat", "live.txt"]);
    git(&fx.repo, &["commit", "-q", "-m", "tracked fixture"]);

    let hit = run_scan_cmd(
        &fx.repo,
        &[
            "--tracked",
            "--redact",
            "--exclude",
            "out/",
            "--patterns",
            pat,
        ],
        &[],
    );
    assert_eq!(hit.status.code(), Some(1));
    let out = String::from_utf8_lossy(&hit.stdout);
    assert!(out.contains("live.txt:1 (private pattern)"), "{out}");
    assert!(!out.contains("out/ignored.txt"), "{out}");
    assert!(!out.contains("bin.dat"), "{out}");
    assert!(
        !out.contains(priv_host),
        "redacted tracked hit must not echo match: {out}"
    );

    // Scrubbing makes --tracked clean.
    fs::write(fx.repo.join("live.txt"), "clean\n").unwrap();
    let clean = run_scan_cmd(
        &fx.repo,
        &["--tracked", "--exclude", "out/", "--patterns", pat],
        &[],
    );
    assert_eq!(clean.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&clean.stdout).contains("clean ("));

    // Invalid regex exits 2 and never echoes raw private text.
    let bad_pat = fx._tmp.path().join("bad.txt");
    fs::write(&bad_pat, "[unclosed-secret-pattern\n").unwrap();
    let bad = run_scan_cmd(
        &fx.repo,
        &["--tracked", "--patterns", bad_pat.to_str().unwrap()],
        &[],
    );
    assert_eq!(bad.status.code(), Some(2));
    let err = String::from_utf8_lossy(&bad.stderr);
    assert!(err.contains("line 1"), "{err}");
    assert!(
        !err.contains("unclosed-secret-pattern"),
        "must not echo raw pattern: {err}"
    );

    // Unset/empty HOME must never resolve a CWD-relative `.config/push-scan/patterns.txt`.
    let cwd_trap = TempDir::new().unwrap();
    fs::create_dir_all(cwd_trap.path().join(".config/push-scan")).unwrap();
    fs::write(
        cwd_trap.path().join(".config/push-scan/patterns.txt"),
        "clean\n",
    )
    .unwrap();
    for home_val in [None, Some("")] {
        let fail_no_home = run_scan_cmd(
            cwd_trap.path(),
            &["--tracked", "--repo", fx.repo.to_str().unwrap()],
            &[("PUSH_SCAN_PATTERNS", None), ("HOME", home_val)],
        );
        assert_eq!(
            fail_no_home.status.code(),
            Some(2),
            "unset/empty HOME must exit 2 instead of reading CWD-relative patterns; home={home_val:?}"
        );
        let skip_no_home = run_scan_cmd(
            cwd_trap.path(),
            &[
                "--tracked",
                "--skip-if-no-patterns",
                "--repo",
                fx.repo.to_str().unwrap(),
            ],
            &[("PUSH_SCAN_PATTERNS", None), ("HOME", home_val)],
        );
        assert_eq!(
            skip_no_home.status.code(),
            Some(0),
            "unset/empty HOME with --skip-if-no-patterns must skip cleanly; home={home_val:?}"
        );
        assert!(String::from_utf8_lossy(&skip_no_home.stdout).contains("skipped"));
    }

    // Tracked symlinks (valid & broken): scan symlink target without following external bodies.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = TempDir::new().unwrap();
        let outside_named = outside.path().join(format!("{priv_host}-target.txt"));
        fs::write(&outside_named, "clean body\n").unwrap();
        symlink(&outside_named, fx.repo.join("valid_link")).unwrap();

        let fake_home = concat!("/home/", "alice");
        symlink(format!("{fake_home}/missing"), fx.repo.join("broken_link")).unwrap();

        let outside_secret_body = outside.path().join("neutral.txt");
        fs::write(&outside_secret_body, format!("{priv_host}\n")).unwrap();
        symlink(&outside_secret_body, fx.repo.join("neutral_link")).unwrap();

        git(
            &fx.repo,
            &["add", "valid_link", "broken_link", "neutral_link"],
        );

        let link_res = run_scan_cmd(
            &fx.repo,
            &["--tracked", "--exclude", "out/", "--patterns", pat],
            &[],
        );
        assert_eq!(link_res.status.code(), Some(1));
        let lout = String::from_utf8_lossy(&link_res.stdout);
        assert!(
            lout.contains(&format!("valid_link:1: {priv_host}")),
            "valid symlink target must be scanned: {lout}"
        );
        assert!(
            lout.contains(&format!("broken_link:1: {fake_home}")),
            "broken symlink target must be scanned: {lout}"
        );
        assert!(
            !lout.contains("neutral_link"),
            "symlink must not follow outside file body: {lout}"
        );
    }
}

#[test]
fn binary_consecutive_dot_gibberish_passes_while_real_binary_leaks_fail() {
    let fixture = setup_fixture();
    let patterns_path = fixture.patterns.to_str().unwrap();
    let fake_email = concat!("alice", "@example.com");
    let fake_home = concat!("/home/", "secretuser");
    let fake_key = concat!("-----BEGIN ", "OPENSSH PRIVATE KEY-----");
    let private_host = concat!("secret", "host99");

    // Binary containing consecutive-dot font-table gibberish (`P@pV0.SqDDrS..Sr`) exits 0.
    git(
        &fixture.repo,
        &["checkout", "-q", "-b", "binary-gibberish", "origin/main"],
    );
    let mut benign_binary = b"\x00\x01\x02c\x86P@pV0.SqDDrS..Sr\x00\xff\n".to_vec();
    benign_binary.extend_from_slice(b"22@pV0.SqDDrS..Sr\x00\x04\n");
    fs::write(fixture.repo.join("font.ttf"), &benign_binary).unwrap();
    git(&fixture.repo, &["add", "font.ttf"]);
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "add benign font binary"],
    );

    let clean = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(
        clean.status.code(),
        Some(0),
        "consecutive-dot binary gibberish must pass: stdout={} stderr={}",
        String::from_utf8_lossy(&clean.stdout),
        String::from_utf8_lossy(&clean.stderr)
    );

    // Binary containing a real email, non-generic home path, private key, or private pattern
    // still exits 1 (binaries are NEVER skipped in Range mode).
    for (branch_name, payload, expected_substring) in [
        ("bin-email", fake_email, fake_email),
        ("bin-home", fake_home, fake_home),
        ("bin-key", fake_key, fake_key),
        ("bin-private", private_host, private_host),
    ] {
        git(
            &fixture.repo,
            &["checkout", "-q", "-b", branch_name, "origin/main"],
        );
        let mut leaking_binary = b"\x00\x01\x02".to_vec();
        leaking_binary.extend_from_slice(payload.as_bytes());
        leaking_binary.extend_from_slice(b"\x00\xff\n");
        fs::write(fixture.repo.join("payload.bin"), &leaking_binary).unwrap();
        git(&fixture.repo, &["add", "payload.bin"]);
        git(&fixture.repo, &["commit", "-q", "-m", "add leaking binary"]);

        let result = run_scan_cmd(
            &fixture.repo,
            &[],
            &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
        );
        assert_eq!(
            result.status.code(),
            Some(1),
            "binary with {branch_name} must exit 1"
        );
        let stdout = String::from_utf8_lossy(&result.stdout);
        assert!(
            stdout.contains(expected_substring),
            "expected {expected_substring} in stdout for {branch_name}: {stdout}"
        );
    }
}

#[test]
fn allowlist_pins_exact_blob_sha256_for_email_only_and_fails_closed() {
    let fixture = setup_fixture();
    let patterns_path = fixture.patterns.to_str().unwrap();
    let accidental_email = concat!("foo", "@bar.io");
    let fake_home = concat!("/home/", "secretuser");
    let fake_key = concat!("-----BEGIN ", "OPENSSH PRIVATE KEY-----");
    let private_host = concat!("secret", "host99");

    let mut email_binary = b"\x00\x01binary-header\x00".to_vec();
    email_binary.extend_from_slice(accidental_email.as_bytes());
    email_binary.extend_from_slice(b"\x00tail\n");
    let email_binary_sha256 = sha256_hex(&email_binary);

    // 1. Without `.push-scan-allow`, an accidental email token in a binary exits 1.
    git(
        &fixture.repo,
        &["checkout", "-q", "-b", "allowlist-pin", "origin/main"],
    );
    fs::create_dir_all(fixture.repo.join("assets")).unwrap();
    fs::write(fixture.repo.join("assets/font.bin"), &email_binary).unwrap();
    git(&fixture.repo, &["add", "assets/font.bin"]);
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "add binary with email"],
    );

    let unpinned = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(unpinned.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&unpinned.stdout).contains(accidental_email));

    // 2. Pinning exact `<sha256> email assets/font.bin` in `.push-scan-allow` exits 0.
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!("# Pinned binary asset\n{email_binary_sha256} email assets/font.bin\n"),
    )
    .unwrap();
    git(&fixture.repo, &["add", ".push-scan-allow"]);
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "pin font binary digest"],
    );

    let pinned = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(
        pinned.status.code(),
        Some(0),
        "exact SHA-256 allowlist pin must pass: stdout={} stderr={}",
        String::from_utf8_lossy(&pinned.stdout),
        String::from_utf8_lossy(&pinned.stderr)
    );

    // 2b. Space-containing paths (where `git log -p` appends trailing `\t` to `+++ b/...`) and
    //     subdirectory `Range` invocations resolve repo-root `.push-scan-allow` and blobs cleanly.
    let spaced_directory = fixture.repo.join("assets/with spaces");
    fs::create_dir_all(&spaced_directory).unwrap();
    fs::write(spaced_directory.join("font file.bin"), &email_binary).unwrap();
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!(
            "# Pinned binary assets\n{email_binary_sha256} email assets/font.bin\n{email_binary_sha256} email assets/with spaces/font file.bin\n"
        ),
    )
    .unwrap();
    let nested_subdir = fixture.repo.join("nested/sub");
    fs::create_dir_all(&nested_subdir).unwrap();
    fs::write(nested_subdir.join("readme.txt"), "clean subdir\n").unwrap();
    git(
        &fixture.repo,
        &[
            "add",
            "assets/with spaces/font file.bin",
            ".push-scan-allow",
            "nested/sub/readme.txt",
        ],
    );
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "pin spaced path and add subdir"],
    );

    let spaced_root_scan = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(
        spaced_root_scan.status.code(),
        Some(0),
        "space-containing allowlist path must pass in range mode: stdout={} stderr={}",
        String::from_utf8_lossy(&spaced_root_scan.stdout),
        String::from_utf8_lossy(&spaced_root_scan.stderr)
    );

    let subdir_scan = run_scan_cmd(
        &nested_subdir,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(
        subdir_scan.status.code(),
        Some(0),
        "range scan from nested subdirectory must resolve repo-root allowlist and blobs: stdout={} stderr={}",
        String::from_utf8_lossy(&subdir_scan.stdout),
        String::from_utf8_lossy(&subdir_scan.stderr)
    );

    // Subdirectory invocation still catches unpinned blobs in the same range.
    let mut unpinned_subdir_blob = email_binary.clone();
    unpinned_subdir_blob[0] ^= 0x02;
    fs::write(
        spaced_directory.join("unpinned file.bin"),
        &unpinned_subdir_blob,
    )
    .unwrap();
    git(
        &fixture.repo,
        &["add", "assets/with spaces/unpinned file.bin"],
    );
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "add unpinned spaced binary"],
    );
    let subdir_unpinned = run_scan_cmd(
        &nested_subdir,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(subdir_unpinned.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&subdir_unpinned.stdout).contains(accidental_email));

    // 3. Changing 1 byte invalidates the pin and exits 1.
    git(
        &fixture.repo,
        &["checkout", "-q", "-b", "allowlist-tampered", "origin/main"],
    );
    let mut tampered_binary = email_binary.clone();
    tampered_binary[0] ^= 0x01;
    fs::create_dir_all(fixture.repo.join("assets")).unwrap();
    fs::write(fixture.repo.join("assets/font.bin"), &tampered_binary).unwrap();
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!("{email_binary_sha256} email assets/font.bin\n"),
    )
    .unwrap();
    git(
        &fixture.repo,
        &["add", "assets/font.bin", ".push-scan-allow"],
    );
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "1-byte altered binary"],
    );

    let tampered = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(tampered.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&tampered.stdout).contains(accidental_email));

    // 4. Even when a binary's exact SHA-256 IS pinned in `.push-scan-allow`, private keys,
    //    non-generic home paths, and private patterns MUST STILL fire (exit 1).
    for (branch_name, extra_secret) in [
        ("pinned-plus-key", fake_key),
        ("pinned-plus-home", fake_home),
        ("pinned-plus-private", private_host),
    ] {
        git(
            &fixture.repo,
            &["checkout", "-q", "-b", branch_name, "origin/main"],
        );
        let mut mixed_binary = email_binary.clone();
        mixed_binary.extend_from_slice(extra_secret.as_bytes());
        mixed_binary.push(b'\n');
        let mixed_sha256 = sha256_hex(&mixed_binary);
        fs::create_dir_all(fixture.repo.join("assets")).unwrap();
        fs::write(fixture.repo.join("assets/font.bin"), &mixed_binary).unwrap();
        fs::write(
            fixture.repo.join(".push-scan-allow"),
            format!("{mixed_sha256} email assets/font.bin\n"),
        )
        .unwrap();
        git(
            &fixture.repo,
            &["add", "assets/font.bin", ".push-scan-allow"],
        );
        git(
            &fixture.repo,
            &["commit", "-q", "-m", "pinned binary with non-email secret"],
        );

        let mixed_result = run_scan_cmd(
            &fixture.repo,
            &[],
            &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
        );
        assert_eq!(
            mixed_result.status.code(),
            Some(1),
            "pinned binary containing {branch_name} must still exit 1"
        );
        let stdout = String::from_utf8_lossy(&mixed_result.stdout);
        assert!(
            stdout.contains(extra_secret),
            "expected {extra_secret} in stdout: {stdout}"
        );
        assert!(
            !stdout.contains(accidental_email),
            "pinned email itself should be suppressed while secret still fires: {stdout}"
        );
    }

    // 5. Multi-commit range: commit 1 leaks unpinned email blob; commit 2 replaces it with a
    //    different blob pinned in `.push-scan-allow` -> STILL exits 1 on commit 1!
    git(
        &fixture.repo,
        &["checkout", "-q", "-b", "multi-commit-leak", "origin/main"],
    );
    fs::create_dir_all(fixture.repo.join("assets")).unwrap();
    let mut leaked_blob = b"\x00commit1\x00".to_vec();
    leaked_blob.extend_from_slice(accidental_email.as_bytes());
    leaked_blob.push(b'\n');
    fs::write(fixture.repo.join("assets/font.bin"), &leaked_blob).unwrap();
    git(&fixture.repo, &["add", "assets/font.bin"]);
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "commit 1 unpinned leak"],
    );

    fs::write(fixture.repo.join("assets/font.bin"), &email_binary).unwrap();
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!("{email_binary_sha256} email assets/font.bin\n"),
    )
    .unwrap();
    git(
        &fixture.repo,
        &["add", "assets/font.bin", ".push-scan-allow"],
    );
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "commit 2 replace with pinned blob"],
    );

    let multi = run_scan_cmd(
        &fixture.repo,
        &[],
        &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
    );
    assert_eq!(
        multi.status.code(),
        Some(1),
        "unpinned blob in earlier commit must still be caught"
    );
    assert!(String::from_utf8_lossy(&multi.stdout).contains(accidental_email));

    // 6. Tracked mode `.push-scan-allow`: pins exact text file SHA-256, fails on 1-byte tamper,
    //    and still catches private keys on the pinned file.
    git(
        &fixture.repo,
        &["checkout", "-q", "-b", "tracked-allowlist", "origin/main"],
    );
    let tracked_text = format!("accidental token {accidental_email}\n");
    let tracked_sha256 = sha256_hex(tracked_text.as_bytes());
    fs::write(fixture.repo.join("fixture.txt"), &tracked_text).unwrap();
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!("{tracked_sha256} email fixture.txt\n"),
    )
    .unwrap();
    git(&fixture.repo, &["add", "fixture.txt", ".push-scan-allow"]);
    git(
        &fixture.repo,
        &["commit", "-q", "-m", "tracked allowlist test"],
    );

    let tracked_ok = run_scan_cmd(
        &fixture.repo,
        &["--tracked", "--patterns", patterns_path],
        &[],
    );
    assert_eq!(tracked_ok.status.code(), Some(0));

    fs::write(fixture.repo.join("fixture.txt"), format!("{tracked_text}x")).unwrap();
    let tracked_tampered = run_scan_cmd(
        &fixture.repo,
        &["--tracked", "--patterns", patterns_path],
        &[],
    );
    assert_eq!(tracked_tampered.status.code(), Some(1));

    // Pinned tracked file containing a private key still exits 1.
    let tracked_with_key = format!("accidental token {accidental_email}\n{fake_key}\n");
    let tracked_with_key_sha256 = sha256_hex(tracked_with_key.as_bytes());
    fs::write(fixture.repo.join("fixture.txt"), &tracked_with_key).unwrap();
    fs::write(
        fixture.repo.join(".push-scan-allow"),
        format!("{tracked_with_key_sha256} email fixture.txt\n"),
    )
    .unwrap();
    let tracked_key_hit = run_scan_cmd(
        &fixture.repo,
        &["--tracked", "--patterns", patterns_path],
        &[],
    );
    assert_eq!(tracked_key_hit.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&tracked_key_hit.stdout).contains(fake_key));
    git(
        &fixture.repo,
        &["checkout", "-q", "--", "fixture.txt", ".push-scan-allow"],
    );

    // 7. Malformed `.push-scan-allow` entries fail closed with exit 2 in Range and Tracked modes.
    let valid_sha = "0123456789abcdef".repeat(4);
    for (index, bad_allowlist) in [
        "not-a-sha256 email assets/font.bin\n".to_string(),
        format!("{valid_sha} private_key assets/font.bin\n"),
        format!("{valid_sha} private_pattern assets/font.bin\n"),
        format!("{valid_sha} home_path assets/font.bin\n"),
        format!("{valid_sha} email ../outside.bin\n"),
        format!("{valid_sha} email /absolute/path.bin\n"),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = format!("bad-allowlist-{index}");
        git(
            &fixture.repo,
            &["checkout", "-q", "-b", &branch, "origin/main"],
        );
        fs::write(fixture.repo.join(".push-scan-allow"), &bad_allowlist).unwrap();
        git(&fixture.repo, &["add", ".push-scan-allow"]);
        git(
            &fixture.repo,
            &["commit", "-q", "-m", "add malformed allowlist"],
        );

        let range_err = run_scan_cmd(
            &fixture.repo,
            &[],
            &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
        );
        assert_eq!(
            range_err.status.code(),
            Some(2),
            "malformed allowlist must exit 2 in range mode: {bad_allowlist:?}"
        );
        let tracked_err = run_scan_cmd(
            &fixture.repo,
            &["--tracked", "--patterns", patterns_path],
            &[],
        );
        assert_eq!(
            tracked_err.status.code(),
            Some(2),
            "malformed allowlist must exit 2 in tracked mode: {bad_allowlist:?}"
        );
    }

    // 8. Symlink `.push-scan-allow` fails closed with exit 2 in both Range and Tracked modes.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        git(
            &fixture.repo,
            &["checkout", "-q", "-b", "symlink-allowlist", "origin/main"],
        );
        symlink("base.txt", fixture.repo.join(".push-scan-allow")).unwrap();
        git(&fixture.repo, &["add", ".push-scan-allow"]);
        git(
            &fixture.repo,
            &["commit", "-q", "-m", "add symlink allowlist"],
        );

        let range_err = run_scan_cmd(
            &fixture.repo,
            &[],
            &[("PUSH_SCAN_PATTERNS", Some(patterns_path))],
        );
        assert_eq!(range_err.status.code(), Some(2));
        let tracked_err = run_scan_cmd(
            &fixture.repo,
            &["--tracked", "--patterns", patterns_path],
            &[],
        );
        assert_eq!(tracked_err.status.code(), Some(2));
    }
}
