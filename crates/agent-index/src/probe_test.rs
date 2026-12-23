use super::*;
use crate::query::{Group, Hit, SearchResult};

/// A tree to run commands against: src/ (a.rs, b.rs), docs/x.md.
fn tree() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::create_dir_all(root.join("docs")).unwrap();
    std::fs::write(root.join("src/a.rs"), "x").unwrap();
    std::fs::write(root.join("src/b.rs"), "x").unwrap();
    std::fs::write(root.join("docs/x.md"), "x").unwrap();
    let cwd = root.to_string_lossy().into_owned();
    (dir, cwd)
}

fn d(cmd: &str, cwd: &str) -> Option<(String, String)> {
    discovery(cmd, cwd).map(|d| (d.tool, d.pattern))
}

fn asked(cmd: &str, cwd: &str) -> Option<String> {
    discovery(cmd, cwd).map(|d| words(&d.pattern).join(" "))
}

#[test]
fn finds_tree_searches() {
    let (_t, cwd) = tree();
    let c = cwd.as_str();
    assert_eq!(
        d("rg -n held_messages src/", c),
        Some(("rg".into(), "held_messages".into()))
    );
    assert_eq!(
        d("rg -l 'fn deliver' | head -5", c),
        Some(("rg".into(), "fn deliver".into()))
    );
    assert_eq!(
        d("grep -rn \"word wall\" src", c),
        Some(("grep".into(), "word wall".into()))
    );
    assert_eq!(
        d("git grep -n PromptChange", c),
        Some(("git-grep".into(), "PromptChange".into()))
    );
    assert_eq!(
        d("rg -g '*.rs' -A3 -e reconnect_backoff", c),
        Some(("rg".into(), "reconnect_backoff".into()))
    );
    assert_eq!(
        d("rg -tgo --max-count 2 heldDelivery .", c),
        Some(("rg".into(), "heldDelivery".into()))
    );
    assert_eq!(
        d("fd stream_sock src", c),
        Some(("fd".into(), "stream_sock".into()))
    );
    assert_eq!(
        d("find . -name '*watch*.rs'", c),
        Some(("find".into(), "*watch*.rs".into()))
    );
    assert_eq!(
        d("FOO=1 rg -i friction_resolve 2>/dev/null", c),
        Some(("rg".into(), "friction_resolve".into()))
    );
}

#[test]
fn asks_the_right_words() {
    let (_t, cwd) = tree();
    let c = cwd.as_str();
    // Valued short options last in a bundle, glued values, grep's --color.
    for (cmd, want) in [
        ("rg -nt rust foo_bar", "foo_bar"),
        ("rg -lg '*.toml' foo_bar", "foo_bar"),
        ("rg -nC 3 foo_bar", "foo_bar"),
        ("grep -rnA 3 foo_bar src", "foo_bar"),
        ("rg -ttypescript foo_bar", "foo_bar"),
        ("rg -g'!node_modules' foo_bar", "foo_bar"),
        ("grep -rn --color foo_bar src", "foo_bar"),
        ("find . -path ./target -prune -o -name '*watch*'", "watch"),
        (
            "find . -not -path '*/node_modules/*' -name '*watch*'",
            "watch",
        ),
        ("rg '[a-z_]+_held'", "held"),
        ("cd src && rg -n foo_bar", "foo_bar"),
        ("git -C src grep -n foo_bar", "foo_bar"),
        ("git grep -m 5 foo_bar", "foo_bar"),
        ("grep -d recurse foo_bar src", "foo_bar"),
        ("rg -nα foo_bar", "foo_bar"),
    ] {
        assert_eq!(asked(cmd, c).as_deref(), Some(want), "{cmd}");
    }
    // A file of patterns, an unexpanded variable, extension-only globs.
    for cmd in [
        "rg -f pats.txt src",
        "rg \"$PAT\" src",
        "find . -name '*.toml'",
        "find . -name '*.json'",
        "find . -name '*.log' -delete",
        "fd -e rs .rs",
    ] {
        assert_eq!(asked(cmd, c), None, "{cmd}");
    }
}

#[test]
fn leaves_filters_captures_and_text_alone() {
    let (_t, cwd) = tree();
    let c = cwd.as_str();
    for cmd in [
        "ps aux | grep agent-busd",
        "cargo test 2>&1 | rg FAILED",
        "cargo test |& rg FAILED",
        "cargo test 2>&1 |\n  rg FAILED",
        "grep -n foo Cargo.toml",
        "rg -n foo_bar src/a.rs",
        "rg foo_bar src/a.rs src/b.rs",
        "rg --files src | wc -l",
        "V=$(rg -l foo_bar)",
        "echo `rg -l foo_bar`",
        "cat > n.md <<'EOF'\nrg foo_bar src\nEOF",
        "git commit -F - <<EOF\nsee rg held_messages\nEOF",
        "# what's here\necho hi",
        "rg -n 42",
        "rg 'a|b'",
        "cd $X && rg foo_bar",
        "cd - && rg foo_bar",
        "rg foo_bar < notes.txt",
        "rg foo_bar <<< \"some text\"",
        "rg foo_bar <<'EOF'\nfoo_bar here\nEOF",
        "grep -n word_wall src",
        "(rg foo_bar) > out.txt",
        "(rg foo_bar) | grep -v y",
        "cmd | (rg FAILED)",
        "diff <(rg foo_bar) <(rg baz_qux)",
        "mapfile -t a < <(rg -l foo_bar)",
        "rg foo_bar $(git ls-files) > out",
        "rg <<< \"hello world\" foo_bar_baz src/a.rs",
    ] {
        assert_eq!(d(cmd, c), None, "{cmd:?}");
    }
    // A search after a heredoc and after a comment is still read.
    assert_eq!(
        asked("cat > n <<'EOF'\nx\nEOF\nrg held_messages src", c).as_deref(),
        Some("held_messages")
    );
    assert_eq!(
        asked("# what's here\nrg held_messages", c).as_deref(),
        Some("held_messages")
    );
}

#[test]
fn knows_when_output_is_the_search_own() {
    let (_t, cwd) = tree();
    let c = cwd.as_str();
    let direct = |cmd: &str| discovery(cmd, c).map(|d| d.direct);
    assert_eq!(direct("rg foo_bar"), Some(true));
    assert_eq!(direct("rg foo_bar | head -20"), Some(true));
    assert_eq!(direct("rg foo_bar 2>/dev/null | tail -3"), Some(true));
    assert_eq!(direct("rg foo_bar | wc -l"), Some(false));
    assert_eq!(direct("rg -o foo_bar | sort | uniq -c"), Some(false));
    assert_eq!(direct("rg -h foo_bar"), Some(false));
    assert_eq!(direct("rg -q foo_bar && echo yes"), Some(false));
    assert_eq!(direct("rg foo_bar > out.txt"), Some(false));
    assert_eq!(direct("grep -rc foo_bar ."), Some(false));
    assert_eq!(direct("rg foo_bar | head | sort"), Some(false));
    assert_eq!(direct("rg foo_bar &> out.txt"), Some(false));
    assert_eq!(direct("rg foo_bar >&2"), Some(false));
    assert_eq!(direct("rg foo_bar >& out.txt"), Some(false));
    assert_eq!(direct("rg foo_bar 2>&1 | head"), Some(true));
    assert_eq!(
        direct("rg foo_bar > \"out file.txt\" && echo done"),
        Some(false)
    );
    assert_eq!(direct("rg foo_bar | tail -n +50"), Some(false));
    assert_eq!(
        direct("rg foo_bar; ls"),
        Some(false),
        "another command prints too"
    );
    assert_eq!(direct("ls; rg foo_bar"), Some(false));
    assert_eq!(direct("cd src && rg foo_bar; echo ---"), Some(true));
    assert_eq!(direct("rg -L foo_bar"), Some(true), "rg -L follows links");
    assert_eq!(direct("rg -I foo_bar"), Some(false), "rg -I drops names");
}

#[test]
fn regex_patterns_become_words() {
    assert_eq!(words(r"fn\s+deliver_held"), vec!["deliver_held"]);
    assert_eq!(
        words("held_message|HeldMessage|held messages"),
        vec!["held_message", "HeldMessage", "held", "messages"]
    );
    assert_eq!(words(r"\bstream\.sock\b"), vec!["stream", "sock"]);
    assert_eq!(words("reconnect.*backoff"), vec!["reconnect", "backoff"]);
    assert_eq!(words("AGENTS.md"), vec!["AGENTS.md"]);
    assert_eq!(words("agent_index::qlog"), vec!["agent_index::qlog"]);
    assert_eq!(words("retry{2,3}_count"), vec!["retry", "count"]);
    assert_eq!(words("foo.12345"), vec!["foo"]);
    assert!(words("[0-9]+").is_empty());
    assert!(words(&"x".repeat(300)).is_empty());
    assert_eq!(
        words("pub struct (ComposeStats|GpuStats)"),
        vec!["ComposeStats", "GpuStats"]
    );
    assert!(words("pub fn").is_empty());
}

#[test]
fn seen_reads_output() {
    let (t, cwd) = tree();
    // Files are named canonically (as the index keeps them).
    let root = std::fs::canonicalize(t.path()).unwrap();
    let abs = |p: &str| root.join(p).to_string_lossy().into_owned();
    let disc = |cmd: &str| discovery(cmd, &cwd).unwrap();
    let out = "src/a.rs:12:let x = \"a:b\";\nsrc/a.rs:14:more\n--\nsrc/b.rs-3-context\n./src/b.rs\nnot/a/file:3:x\n";
    assert_eq!(
        seen(&disc("rg foo_bar"), out, 10),
        Seen::Files(vec![abs("src/a.rs"), abs("src/b.rs")])
    );
    assert_eq!(seen(&disc("rg foo_bar"), "", 10), Seen::Empty);
    assert_eq!(
        seen(&disc("rg foo_bar"), "41:text with no path\n", 10),
        Seen::Unreadable
    );
    assert_eq!(
        seen(&disc("rg foo_bar | wc -l"), "", 10),
        Seen::Unreadable,
        "empty, but not its own output"
    );
    assert_eq!(
        seen(&disc("rg foo_bar | wc -l"), "3\n", 10),
        Seen::Unreadable,
        "wc output isn't readable files"
    );
    // Line-preserving pipes (cut, grep -v, sort, tail +N, sed): non-empty
    // stdout still names real matched files; empty stdout stays unreadable.
    for cmd in [
        "rg foo_bar | cut -c1-140 | head -20",
        "rg foo_bar | grep -v _test.rs | head -20",
        "rg foo_bar | sort -u | head -20",
        "rg foo_bar | tail -n +5",
        "rg foo_bar | sed -n '1,20p'",
        "rg foo_bar | rg -v test",
        "rg -l foo_bar | grep -v b.rs",
    ] {
        let d = disc(cmd);
        assert!(!d.direct, "{cmd} is filtered, not direct");
        assert!(d.readable_files, "{cmd} should still read files");
        assert_eq!(seen(&d, "", 10), Seen::Unreadable, "{cmd} empty");
        assert_eq!(
            seen(&d, "src/a.rs:3:foo_bar\n", 10),
            Seen::Files(vec![abs("src/a.rs")]),
            "{cmd} non-empty"
        );
    }
    assert_eq!(
        seen(
            &disc("rg foo_bar | cut -d: -f1 | sort -u"),
            "src/a.rs\nsrc/b.rs\n",
            10
        ),
        Seen::Files(vec![abs("src/a.rs"), abs("src/b.rs")]),
        "alone pipeline allows bare paths from cut -d: -f1"
    );
    // Batched commands: `path:...` lines still read, while bare filenames from
    // `ls` or other commands are ignored (and redirected / bare-only searches
    // stay unreadable).
    assert_eq!(
        seen(
            &disc("rg -n foo_bar src/ | head; cat docs/x.md"),
            "src/a.rs:3:foo_bar\njust prose\n",
            10
        ),
        Seen::Files(vec![abs("src/a.rs")])
    );
    assert_eq!(
        seen(
            &disc("sed -n 1,5p src/b.rs; rg -n foo_bar src/ | cut -c1-120"),
            "fn hi() {}\nsrc/a.rs:3:foo_bar\n",
            10
        ),
        Seen::Files(vec![abs("src/a.rs")])
    );
    assert_eq!(
        seen(&disc("rg foo_bar; ls"), "src/a.rs\n", 10),
        Seen::Unreadable,
        "bare ls filename is not taken for an rg match"
    );
    assert_eq!(
        seen(
            &disc("rg foo_bar; ls"),
            "src/a.rs:3:foo_bar\nsrc/b.rs\n",
            10
        ),
        Seen::Files(vec![abs("src/a.rs")]),
        "only colon-prefixed match lines count when batched"
    );
    assert_eq!(
        seen(&disc("rg -l foo_bar; ls"), "src/a.rs\n", 10),
        Seen::Unreadable,
        "bare-only search batched with another command stays unreadable"
    );
    assert_eq!(
        seen(
            &disc("rg foo_bar > out.txt; ls"),
            "src/a.rs:3:foo_bar\n",
            10
        ),
        Seen::Unreadable,
        "redirected search output cannot be read from stdout"
    );
    assert_eq!(
        seen(
            &disc("rg foo_bar | head -5 > out.txt; cat docs/x.md"),
            "src/a.rs:3:foo_bar\n",
            10
        ),
        Seen::Unreadable,
        "redirected pipeline output cannot be read from stdout"
    );
    assert_eq!(
        seen(
            &disc("rg -l foo_bar | xargs grep baz"),
            "src/a.rs:1:baz\n",
            10
        ),
        Seen::Unreadable,
        "xargs pipe output is not this search's"
    );
    // Batched multi-search commands stay unreadable so the second search's
    // hits aren't attributed to the first search.
    for cmd in [
        "rg -n foo_bar src/; rg -n baz_qux docs/",
        "rg -n foo_bar src/ || rg -n baz_qux docs/",
        "rg -n foo_bar src/ && grep -rn baz_qux docs/",
        "rg -n foo_bar src/; git -C docs grep baz_qux",
        "rg -n foo_bar src/; git --no-pager grep baz_qux",
        "rg -n foo_bar src/; git -P -c color.ui=never -Cdocs grep baz_qux",
        "rg -n foo_bar src/; if [ -d docs ]; then rg -n baz_qux docs/; fi",
        "rg -n foo_bar src/ || ! rg -n baz_qux docs/",
    ] {
        assert_eq!(
            seen(&disc(cmd), "docs/x.md:1:baz_qux\n", 10),
            Seen::Unreadable,
            "second search's output must not leak into first: {cmd}"
        );
    }
    // Non-search git commands beside `rg` still allow reading `rg`'s hits.
    assert_eq!(
        seen(
            &disc("rg -n foo_bar src/; git log -S grep -1"),
            "src/a.rs:3:foo_bar\n",
            10
        ),
        Seen::Files(vec![abs("src/a.rs")])
    );
    // Grouped or substituted pipeline stages drop trailing redirections/pipes,
    // so neither passthrough (`direct`) nor line_preserving_pipe trusts them.
    for cmd in [
        "rg -n foo_bar | (head -20) > out.txt",
        "rg -n foo_bar | (cut -c1-80) > out.txt; ls",
        "rg -n foo_bar | head -n $(cat n) > out.txt",
        "rg -n foo_bar | grep -v $(cat pat) | wc -l",
        "rg -n foo_bar | $(cat cmd) > out.txt",
        "rg -n foo_bar | `cat cmd` > out.txt",
        "rg -n foo_bar | $(cat cmd) | wc -l",
    ] {
        let d = disc(cmd);
        assert!(!d.direct, "{cmd} must not be direct");
        assert!(!d.readable_files, "{cmd} must not be readable_files");
        assert_eq!(seen(&d, "", 10), Seen::Unreadable, "{cmd} empty");
        assert_eq!(
            seen(&d, "src/a.rs:1:foo_bar\n", 10),
            Seen::Unreadable,
            "{cmd} non-empty"
        );
    }
    // A relative `cd` that leads nowhere was already applied (the payload's
    // directory is after it): the search runs where the payload says.
    let in_src = format!("{cwd}/src");
    assert_eq!(
        discovery("cd src && rg foo_bar", &in_src).unwrap().cwd,
        abs("src")
    );
    // `git -C` moves only its own git; a subshell's `cd` stays in it.
    let top = root.to_string_lossy().into_owned();
    assert_eq!(
        discovery("git -C src status && rg foo_bar", &cwd)
            .unwrap()
            .cwd,
        top
    );
    assert_eq!(
        discovery("(cd src && ls) && rg foo_bar", &cwd).unwrap().cwd,
        top
    );
    // What it searched: its operands, else its directory.
    assert_eq!(
        discovery("rg foo_bar src docs", &cwd).unwrap().roots,
        vec![abs("src"), abs("docs")]
    );
    assert_eq!(
        discovery("find src -name '*watch*'", &cwd).unwrap().roots,
        vec![abs("src")]
    );
    // After `cd`, names are read against the new directory; `..` folds.
    assert_eq!(
        seen(
            &disc("cd src && rg foo_bar"),
            "a.rs:1:x\n../docs/x.md:2:y\n",
            10
        )
        .files(),
        &[abs("src/a.rs"), abs("docs/x.md")]
    );
    assert_eq!(seen(&disc("rg foo_bar"), out, 1).files().len(), 1);
    // A long line with many colons is cut at PATH_MAX, not tried whole.
    let long = format!("{}\n", ":x".repeat(500_000));
    let t0 = std::time::Instant::now();
    assert_eq!(seen(&disc("rg foo_bar"), &long, 10), Seen::Unreadable);
    assert!(t0.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn worktrees_map_to_their_main_checkout() {
    let dir = tempfile::tempdir().unwrap();
    // A checkout's paths are resolved, and macOS's temp dir is behind a symlink.
    let root = dir.path().canonicalize().unwrap();
    let main = root.join("repo");
    let wt = root.join("repo-wt-x");
    std::fs::create_dir_all(main.join(".git/worktrees/repo-wt-x")).unwrap();
    std::fs::create_dir_all(wt.join("src")).unwrap();
    std::fs::write(
        wt.join(".git"),
        format!(
            "gitdir: {}\n",
            main.join(".git/worktrees/repo-wt-x").display()
        ),
    )
    .unwrap();
    let c = Checkout::of(&wt.join("src")).unwrap();
    assert_eq!(
        (c.worktree.as_path(), c.main.as_path()),
        (wt.as_path(), main.as_path())
    );
    let in_wt = wt.join("src/a.rs").to_string_lossy().into_owned();
    let in_main = main.join("src/a.rs").to_string_lossy().into_owned();
    assert_eq!(c.to_main(&in_wt), in_main);
    assert_eq!(c.to_worktree(&in_main), in_wt);
    assert_eq!(c.to_main("/elsewhere/x"), "/elsewhere/x");
    assert!(
        Checkout::of(&main).is_none(),
        "the main checkout is no work tree"
    );
}

fn hit(path: &str, summary: &str) -> Hit {
    serde_json::from_value(serde_json::json!({
        "rank": 1, "id": format!("p:{path}"), "kind": "file", "file_kind": "source",
        "project": "p", "freshness": "seed", "path": path, "line": 0, "title": path,
        "summary": summary, "why": "", "untracked": false, "matched": [], "score": 0.5,
        "explain": [], "rerank": 0.9
    }))
    .unwrap()
}

fn result(paths: &[(&str, &str)]) -> SearchResult {
    let mut r = crate::remote::empty_result("q");
    r.hits = paths.iter().map(|(p, s)| hit(p, s)).collect();
    r
}

fn files(f: &[&str]) -> Seen {
    Seen::Files(f.iter().map(|s| s.to_string()).collect())
}

fn same(p: &str) -> String {
    p.to_string()
}

#[test]
fn grep_tool_discovery_and_seen() {
    let (t, cwd) = tree();
    let root = std::fs::canonicalize(t.path()).unwrap();
    // Place a same-named file at the repo root too so path-relative resolution
    // under `src` proves it prefers `d.roots[0]` over `d.cwd`.
    std::fs::write(root.join("b.rs"), "root copy").unwrap();
    let abs = |p: &str| root.join(p).to_string_lossy().into_owned();

    // Skips empty words, single files, and missing paths.
    assert!(grep_discovery("pub fn", "", &cwd).is_none());
    assert!(grep_discovery("foo_bar", "src/a.rs", &cwd).is_none());
    assert!(grep_discovery("foo_bar", "does/not/exist", &cwd).is_none());

    let d = grep_discovery("foo_bar", "src", &cwd).unwrap();
    assert_eq!(d.tool, "Grep");
    assert_eq!(d.roots, vec![abs("src")]);

    // files_with_matches resolves path-relative names against root before cwd,
    // while still resolving cwd-relative names via fallback.
    let fnames = vec!["src/a.rs".to_string(), "b.rs".to_string()];
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "files_with_matches",
                filenames: &fnames,
                ..Default::default()
            },
            10,
        ),
        Seen::Files(vec![abs("src/a.rs"), abs("src/b.rs")])
    );
    // content mode parses path:line:text lines.
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "content",
                content: "src/a.rs:4:let foo_bar = 1;\nb.rs:9:foo_bar()\n",
                ..Default::default()
            },
            10,
        ),
        Seen::Files(vec![abs("src/a.rs"), abs("src/b.rs")])
    );
    // count mode parses path:count lines.
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "count",
                content: "src/a.rs:3\nsrc/b.rs:1\n",
                ..Default::default()
            },
            10,
        ),
        Seen::Files(vec![abs("src/a.rs"), abs("src/b.rs")])
    );
    // Empty responses in known modes -> Empty (unless offset > 0 or counts > 0).
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "files_with_matches",
                ..Default::default()
            },
            10,
        ),
        Seen::Empty
    );
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "content",
                content: "No files found\n",
                ..Default::default()
            },
            10,
        ),
        Seen::Empty
    );
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "",
                content: "No files found\n",
                ..Default::default()
            },
            10,
        ),
        Seen::Unreadable,
        "unknown mode sentinel is unreadable"
    );
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "content",
                offset: 20,
                ..Default::default()
            },
            10,
        ),
        Seen::Unreadable,
        "offset past end is not empty"
    );
    assert_eq!(
        seen_grep(
            &d,
            GrepResponse {
                mode: "files_with_matches",
                has_counts: true,
                ..Default::default()
            },
            10,
        ),
        Seen::Unreadable,
        "non-zero counts with empty body is unreadable"
    );
    assert_eq!(
        seen_grep(&d, GrepResponse::default(), 10),
        Seen::Unreadable,
        "unknown mode is unreadable"
    );
}

#[test]
fn rust_symbol_and_cargo_workspace_detection() {
    assert_eq!(rust_symbol("apply_rerank"), Some("apply_rerank"));
    assert_eq!(rust_symbol("Fingerprint::key"), Some("Fingerprint::key"));
    assert_eq!(rust_symbol("held_messages"), Some("held_messages"));
    assert_eq!(rust_symbol("agent_index::qlog"), None);
    assert_eq!(rust_symbol("A::B::C"), None);
    assert_eq!(rust_symbol("AGENTS.md"), None);
    assert_eq!(rust_symbol("foo-bar"), None);
    assert_eq!(rust_symbol("held messages"), None);
    assert_eq!(rust_symbol("123abc"), None);
    assert_eq!(rust_symbol("struct"), None);
    assert_eq!(rust_symbol("unsafe"), None);
    assert_eq!(rust_symbol("match"), None);
    assert_eq!(rust_symbol("Self"), None);
    assert_eq!(rust_symbol("___"), None);

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let rust_repo = root.join("rust_repo");
    std::fs::create_dir_all(rust_repo.join(".git")).unwrap();
    std::fs::create_dir_all(rust_repo.join("crates/a/src")).unwrap();
    std::fs::write(rust_repo.join("Cargo.toml"), "[workspace]\n").unwrap();
    std::fs::write(rust_repo.join("crates/a/Cargo.toml"), "[package]\n").unwrap();
    assert_eq!(
        cargo_workspace_root(&rust_repo.join("crates/a/src")),
        Some(rust_repo.clone())
    );
    assert_eq!(cargo_workspace_root(&rust_repo), Some(rust_repo.clone()));
    assert!(in_cargo_workspace(&rust_repo.join("crates/a/src")));

    // A non-Rust git repo stops at its own `.git` even if an ancestor has Cargo.toml.
    let nested_js = rust_repo.join("sub_js");
    std::fs::create_dir_all(nested_js.join(".git")).unwrap();
    std::fs::create_dir_all(nested_js.join("src")).unwrap();
    assert!(!in_cargo_workspace(&nested_js.join("src")));
    assert!(!in_cargo_workspace(root));
}

#[test]
fn compare_and_hint() {
    let r = result(&[
        ("/r/a.rs", "Held messages. More text."),
        ("/r/c.rs", ""),
        ("/r/a.rs", "dup"),
    ]);
    let found = files(&["/r/a.rs", "/r/b.rs"]);
    let c = compare(&r, found.files(), 5);
    assert_eq!(c.index_files, vec!["/r/a.rs", "/r/c.rs"]);
    assert_eq!(c.overlap, 1);
    assert_eq!(c.index_only, vec!["/r/c.rs"]);
    let h = hint(&r, &c, &found, "held", 3, None, same).unwrap();
    assert!(h.contains("- /r/c.rs"), "{h}");
    assert!(h.contains("agent index brief \"held\""), "{h}");
    assert!(!h.contains("agent code inspect"), "{h}");
    assert!(
        !h.contains("/r/a.rs"),
        "a file the search listed isn't repeated: {h}"
    );
    // Rust symbol in a Cargo workspace routes to agent code inspect + brief.
    let h_code = hint(
        &r,
        &c,
        &found,
        "held_messages",
        3,
        Some("held_messages"),
        same,
    )
    .unwrap();
    assert!(
        h_code.contains("agent code inspect \"held_messages\"")
            && h_code.contains("agent index brief \"held_messages\""),
        "{h_code}"
    );
    // Paths are said as the agent's work tree has them.
    let h = hint(&r, &c, &found, "held", 3, None, |p| {
        p.replace("/r/", "/wt/")
    })
    .unwrap();
    assert!(h.contains("- /wt/c.rs"), "{h}");
    // The search found nothing: the answer is worth saying.
    let none = compare(&r, &[], 5);
    assert!(hint(&r, &none, &Seen::Empty, "held", 3, None, same).is_ok());
    // Output that can't say what it found isn't taken for empty.
    assert_eq!(
        hint(&r, &none, &Seen::Unreadable, "held", 3, None, same),
        Err("disagrees")
    );
    // Disagreeing entirely, or adding nothing, says nothing.
    let other = files(&["/r/zzz.rs"]);
    assert_eq!(
        hint(
            &r,
            &compare(&r, other.files(), 5),
            &other,
            "held",
            3,
            None,
            same
        ),
        Err("disagrees")
    );
    let all = files(&["/r/a.rs", "/r/c.rs"]);
    let ca = compare(&r, all.files(), 5);
    assert_eq!(
        hint(&r, &ca, &all, "held", 3, None, same),
        Err("adds nothing")
    );
    // A hit the reranker scored low isn't said, unless a pin put it up.
    let mut low = r.clone();
    low.hits[1].rerank = Some(0.05);
    assert_eq!(
        hint(&low, &c, &found, "held", 3, None, same),
        Err("below the bar")
    );
    low.hits[1].pinned = true;
    assert!(hint(&low, &c, &found, "held", 3, None, same).is_ok());
    // A directory or project never counts: a search can't name one.
    let mut dirs = result(&[("/r", ""), ("/r/c.rs", "")]);
    dirs.hits[0].kind = "dir".into();
    assert_eq!(compare(&dirs, &[], 5).index_files, vec!["/r/c.rs"]);
    // One doc at most, a doc's section counting as a doc.
    let mut docs = result(&[
        ("/r/a.md", "One."),
        ("/r/b.md", "Two."),
        ("/r/c.rs", "Three."),
    ]);
    docs.hits[0].file_kind = "doc".into();
    docs.hits[1].kind = "section".into();
    let dc = compare(&docs, &[], 5);
    let h = hint(&docs, &dc, &Seen::Empty, "q", 3, None, same).unwrap();
    assert!(
        h.contains("/r/a.md") && !h.contains("/r/b.md") && h.contains("/r/c.rs"),
        "{h}"
    );
    // A closed task that ranks is worth a line on its own, even when the
    // search named every file; an open report is not closed work.
    let mut with_work = r.clone();
    let mut w = hit("", "");
    w.id = "work:hub-t296".into();
    w.title = "[DONE:note] capture --raw dropped colours".into();
    w.rerank = Some(0.95);
    with_work.groups = Some(vec![Group {
        corpus: "work".into(),
        hits: vec![w.clone()],
        ..Default::default()
    }]);
    let h = hint(&with_work, &ca, &all, "held", 3, None, same).unwrap();
    assert!(
        h.contains("work:hub-t296 [DONE:note] capture --raw dropped colours"),
        "{h}"
    );
    w.title = "[OPEN:report] capture --raw dropped colours".into();
    with_work.groups.as_mut().unwrap()[0].hits = vec![w];
    assert_eq!(
        hint(&with_work, &ca, &all, "held", 3, None, same),
        Err("adds nothing")
    );
}
