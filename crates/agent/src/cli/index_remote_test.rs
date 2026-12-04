//! `agent index search` across hosts, and the `index` op's answer.

use std::path::Path;
use std::process::Command;

use super::*;
use crate::cli::testenv::TestEnv;

fn fails(env: &mut TestEnv, words: &[&str]) -> String {
    let (_, res) = env.run(words);
    match res {
        Ok(()) => panic!("agent {} succeeded", words.join(" ")),
        Err(e) => format!("{e:#}"),
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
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

/// With no index here and no other host to ask, search says both and how
/// to index this host.
#[test]
fn test_search_with_no_index_and_no_peers() {
    let mut env = TestEnv::new();
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(err.contains("nothing is indexed on this host"), "{err}");
    assert!(err.contains("agent index root add"), "{err}");
}

/// --under is a path here: refused for another host's index.
#[test]
fn test_search_refuses_under_for_another_host() {
    let mut env = TestEnv::new();
    let err = fails(
        &mut env,
        &[
            "index",
            "search",
            "word wall",
            "--host",
            "h1",
            "--under",
            "/tmp",
        ],
    );
    assert!(err.contains("--under"), "{err}");
}

/// Over the bus: a host with no index answers so, and search says which
/// host had none; a host that doesn't serve the op is named as unanswered.
#[test]
fn test_search_asks_a_host_without_an_index() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd();
    crate::require_bus!(env.serve_as_h1());
    let err = fails(&mut env, &["index", "search", "word wall", "--host", "h1"]);
    assert!(err.contains("no index on h1"), "{err}");
    crate::require_bus!(env.serve_as_h1_with(&TestEnv::ops_without(&[agent_bus::OP_INDEX])));
    let err = fails(&mut env, &["index", "search", "word wall", "--host", "h1"]);
    assert!(err.contains("h1"), "{err}");
}

/// With no --host, the hosts asked are those holding rmux/HOST/serves/index:
/// none holding one is said, and a holder is asked (h1, here, has no
/// index, and says so).
#[test]
fn test_search_finds_hosts_by_their_serves_token() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd();
    crate::require_bus!(env.serve_as_h1());
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(
        err.contains("no host on the bus says it serves an index"),
        "{err}"
    );
    let conn = env.bus().expect("the test bus").conn.clone();
    let mut token = conn
        .declare_alive(&agent_bus::subject_serves("h1", agent_bus::OP_INDEX))
        .unwrap();
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(err.contains("no index on h1"), "{err}");
    token.undeclare().unwrap();
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(
        err.contains("no host on the bus says it serves an index"),
        "{err}"
    );
}

/// What a host's index answers another: its provenance (branch, commit,
/// when synced), each file hit's blob id as git has it, pasted blocks left
/// out when asked for, and the search logged with the host that asked,
/// as a miss when it found nothing. Needs AGENT_INDEX_PG.
#[test]
fn test_answer_for_another_host() {
    let Some((url, _)) = agent_index::pg::Pg::from_env() else {
        return;
    };
    let mut env = TestEnv::new();
    let root = std::fs::canonicalize(env.dir.path()).unwrap().join("dev");
    let alpha = root.join("alpha");
    std::fs::create_dir_all(alpha.join("word-wall")).unwrap();
    git(&alpha, &["init", "-q", "-b", "main"]);
    std::fs::write(
        alpha.join("README.md"),
        "# Alpha\n\nAlpha draws the word wall.\n",
    )
    .unwrap();
    std::fs::write(
        alpha.join("word-wall/wall.rs"),
        "//! Lays out the word wall.\n\n/// Places each word.\npub fn place_words() {}\n",
    )
    .unwrap();
    git(&alpha, &["add", "-A"]);
    git(&alpha, &["commit", "-q", "-m", "first"]);
    let head = git(&alpha, &["rev-parse", "HEAD"]);
    let blob = git(&alpha, &["rev-parse", "HEAD:word-wall/wall.rs"]);
    let (_, res) = env.run(&["index", "root", "add", root.to_str().unwrap()]);
    res.unwrap();
    let (_, res) = env.run(&["index", "crawl"]);
    res.unwrap();

    let schema = format!(
        "idx_test_remote_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    );
    let log = env.dir.path().join("queries.jsonl");
    let mut cfg = Config::default();
    cfg.store.kind = "pg".into();
    cfg.store.url = url.clone();
    cfg.store.schema = schema.clone();
    cfg.log.path = log.to_string_lossy().into_owned();
    struct Drop_(agent_index::pg::Pg);
    impl Drop for Drop_ {
        fn drop(&mut self) {
            let _ = self.0.drop_schema();
        }
    }
    let pg = Drop_(agent_index::pg::Pg::connect_with(&url, &schema, cfg.clone()).unwrap());
    let ledger = cfg.ledger_path(agent_index::path_beside(&env.ctx.cfg().database_path));
    let ix = agent_index::Index::open(&ledger).unwrap();
    agent_index::pg::sync::sync(&ix.conn, &pg.0, false).unwrap();

    let ask = Ask {
        query: "place words on the word wall".into(),
        corpus: "code,prose,pasted".into(),
        caller_project: "alpha".into(),
        who: "tester".into(),
        host: "laptop".into(),
        ..Default::default()
    };
    let ans = answer_ask(&env.ctx, &cfg, &ask).unwrap();
    assert!(ans.indexed);
    assert_eq!(ans.left_out, vec!["pasted".to_string()]);
    let r = ans.result.as_ref().unwrap();
    let all: Vec<&agent_index::query::Hit> = r
        .hits
        .iter()
        .chain(r.groups.iter().flatten().flat_map(|g| g.hits.iter()))
        .collect();
    assert!(!all.is_empty(), "{r:#?}");
    assert!(all.iter().all(|h| h.corpus != "pasted"));
    let wall = all
        .iter()
        .find(|h| agent_index::model::file_of(&h.id) == "alpha:word-wall/wall.rs")
        .unwrap_or_else(|| panic!("the wall file: {all:#?}"));
    assert_eq!(wall.blob, blob, "the blob id git gives the file");
    let p = ans
        .projects
        .iter()
        .find(|p| p.project == "alpha")
        .unwrap_or_else(|| panic!("{:#?}", ans.projects));
    assert_eq!(
        (p.branch.as_str(), p.head.as_str()),
        ("main", head.as_str())
    );
    assert_eq!(p.rel, "alpha");
    assert!(!p.synced_at.is_empty(), "{p:#?}");
    assert_eq!(ans.miss, None);

    // Read back as the asker would: with its root mapped to where the tree
    // is "here" (the same dir), the file is the same here.
    let mut a2 = ans.clone();
    a2.host = "hub".into();
    let mut here = cfg.clone();
    here.remote
        .roots
        .insert(p.root.clone(), root.to_string_lossy().into_owned());
    mark_here(&here, &mut a2, Path::new("/nonexistent-home"));
    let r2 = a2.result.as_ref().unwrap();
    let w2 = r2
        .hits
        .iter()
        .chain(r2.groups.iter().flatten().flat_map(|g| g.hits.iter()))
        .find(|h| h.id == wall.id)
        .unwrap();
    assert_eq!(w2.here, "same here");
    assert_eq!(w2.path, alpha.join("word-wall/wall.rs").to_string_lossy());
    let text = header(&a2);
    assert!(text.starts_with("Answered by hub's index"), "{text}");
    assert!(
        text.contains(&format!("alpha: main at {}", &head[..9])),
        "{text}"
    );
    assert!(text.contains("pasted stays on hub"), "{text}");

    // Asking for pasted blocks alone searches nothing (an empty list of
    // corpora would be every corpus, pasted ones too), and says so.
    for kind in ["", "file"] {
        let pasted = Ask {
            query: "word wall".into(),
            corpus: "pasted".into(),
            kind: kind.into(),
            host: "laptop".into(),
            ..Default::default()
        };
        let ans = answer_ask(&env.ctx, &cfg, &pasted).unwrap();
        assert!(ans.indexed);
        assert_eq!(ans.left_out, vec!["pasted".to_string()]);
        let r = ans.result.as_ref().unwrap();
        assert!(
            r.hits.is_empty() && r.groups.is_none(),
            "--kind {kind:?}: {r:#?}"
        );
    }

    // A search that finds nothing is a miss, logged with the host that asked.
    let none = Ask {
        query: "zqxjv kwyzzpt".into(),
        who: "tester".into(),
        host: "laptop".into(),
        ..Default::default()
    };
    let ans = answer_ask(&env.ctx, &cfg, &none).unwrap();
    assert_eq!(ans.miss.as_deref(), Some("no hits"));
    let misses = agent_index::qlog::misses(&log, None, Some("laptop"), false).unwrap();
    assert_eq!(misses.len(), 1, "{misses:#?}");
    assert_eq!(misses[0].query, "zqxjv kwyzzpt");
    assert_eq!(misses[0].agent.as_deref(), Some("tester"));
    // Both searches were logged, with the asking host.
    let lines = std::fs::read_to_string(&log).unwrap();
    assert_eq!(lines.lines().count(), 2, "{lines}");
    assert!(
        lines.lines().all(|l| l.contains("\"host\":\"laptop\"")),
        "{lines}"
    );
}

/// The caller's project, by the name the other index knows: a project
/// [remote].projects maps (the deepest holding the current directory),
/// else the first directory under a mapped root.
/// `index misses --since` takes a duration or a local date, as `agent
/// sessions` does: "2h" was once compared to the log's times as text and
/// left every miss out.
#[test]
fn test_misses_since() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("q.jsonl");
    let mut e = agent_index::qlog::Entry::new("search", "zqxjv");
    e.miss = Some("no hits".into());
    e.host = "laptop".into();
    std::fs::write(&log, format!("{}\n", serde_json::to_string(&e).unwrap())).unwrap();
    for (since, want) in [
        ("", 1),
        ("2h", 1),
        ("1w", 1),
        ("2000-01-01", 1),
        ("2999-01-01", 0),
    ] {
        let cut = crate::cli::index::log_since(since).unwrap();
        let got = agent_index::qlog::misses(&log, cut.as_deref(), None, false).unwrap();
        assert_eq!(got.len(), want, "--since {since:?} ({cut:?}): {got:#?}");
    }
    let bad = format!(
        "{:#}",
        crate::cli::index::log_since("yesterday").unwrap_err()
    );
    assert!(bad.contains("2h"), "{bad}");

    // The same through the command.
    let mut env = TestEnv::new();
    let cfg = dir.path().join("index.toml");
    std::fs::write(
        &cfg,
        format!("[log]\npath = {:?}\n", log.display().to_string()),
    )
    .unwrap();
    let (out, res) = env.run(&[
        "index",
        "misses",
        "--since",
        "2h",
        "--config",
        cfg.to_str().unwrap(),
    ]);
    res.unwrap();
    assert!(out.contains("zqxjv") && out.contains("@laptop"), "{out}");
}

#[test]
fn test_caller_project_mapping() {
    let t = tempfile::tempdir().unwrap();
    let home = std::fs::canonicalize(t.path()).unwrap();
    let dev = home.join("localdev");
    for d in [
        "viz-web/glyph3d-js/src",
        "glyph3d-js-copy",
        "llm_experiments/a",
        "plain/b",
    ] {
        std::fs::create_dir_all(dev.join(d)).unwrap();
    }
    let mut cfg = Config::default();
    cfg.remote.roots.insert("@dev".into(), "~/localdev".into());
    cfg.remote
        .projects
        .insert("glyph3d-js".into(), "viz-web/glyph3d-js".into());
    cfg.remote
        .projects
        .insert("llm-experiments".into(), "llm_experiments".into());
    let at = |p: &str| caller_project_at(&cfg, &dev.join(p), &home);
    assert_eq!(at("viz-web/glyph3d-js/src"), "glyph3d-js");
    assert_eq!(at("llm_experiments/a"), "llm-experiments");
    // A directory that only shares the leaf name isn't that project.
    assert_eq!(at("glyph3d-js-copy"), "glyph3d-js-copy");
    assert_eq!(at("viz-web"), "viz-web");
    assert_eq!(at("plain/b"), "plain");
}

/// Friction has no path: shown as on its host, never "HOST:". The
/// checkout line says what git said, and outside git says so.
#[test]
fn test_mark_here_and_header_lines() {
    use agent_index::remote::Provenance;
    let mut friction = agent_index::query::Hit {
        rank: 1,
        id: "friction:hub-1".into(),
        corpus: "friction".into(),
        kind: "friction".into(),
        file_kind: String::new(),
        project: String::new(),
        freshness: String::new(),
        path: String::new(),
        line: 0,
        title: String::new(),
        summary: String::new(),
        why: String::new(),
        untracked: false,
        matched: Vec::new(),
        score: 1.0,
        explain: Vec::new(),
        stale: String::new(),
        archived: false,
        blob: String::new(),
        here: String::new(),
        pinned: false,
    };
    let mut memory = friction.clone();
    memory.id = "memory:x".into();
    memory.corpus = "memory".into();
    memory.path = "/srv/notes/x.md".into();
    friction.rank = 1;
    let mut r = agent_index::remote::empty_result("q");
    r.hits = vec![friction, memory];
    let p = |name: &str, git: bool, branch: &str, head: &str| Provenance {
        project: name.into(),
        git,
        branch: branch.into(),
        head: head.into(),
        synced_at: "2026-12-03T00:00:00Z".into(),
        ..Default::default()
    };
    let mut ans = Answer {
        host: "hub".into(),
        indexed: true,
        result: Some(r),
        projects: vec![
            p("plain", false, "", ""),
            p("unread", true, "", ""),
            p("unborn", true, "main", ""),
            p("loose", true, "HEAD", "abcdef1234567"),
            p("usual", true, "main", "abcdef1234567"),
        ],
        ..Default::default()
    };
    mark_here(&Config::default(), &mut ans, Path::new("/nonexistent"));
    let r = ans.result.as_ref().unwrap();
    assert_eq!(
        (r.hits[0].path.as_str(), r.hits[0].here.as_str()),
        ("", "on hub")
    );
    assert_eq!(r.hits[1].path, "hub:/srv/notes/x.md");
    let text = header(&ans);
    for want in [
        "plain: not a git checkout,",
        "unread: a git checkout git couldn't read there,",
        "unborn: main, with no commit yet,",
        "loose: detached at abcdef123,",
        "usual: main at abcdef123,",
    ] {
        assert!(text.contains(want), "{want}: {text}");
    }
}
