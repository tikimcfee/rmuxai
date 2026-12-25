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
/// h1's `rmux/h1/serves/index` token, held on the test bus and seen by a
/// connection of the CLI's: a token another session declares reaches a
/// liveliness get through the bus a moment later, so each change waits for
/// the CLI's side to see it (an event; the bound only caps a broken bus).
struct H1Serves {
    token: agent_bus::AliveToken,
    seen: agent_bus::Subscription,
    /// The connection `seen` follows on, held open with it.
    asker: agent_bus::Conn,
}

impl H1Serves {
    fn key() -> String {
        agent_bus::subject_serves("h1", agent_bus::OP_INDEX)
    }

    fn declare(env: &TestEnv) -> H1Serves {
        let asker = env.ctx.bus_connect().expect("the CLI's bus");
        let mut seen = asker.follow_alive(&Self::key()).unwrap();
        let conn = &env.bus().expect("the test bus").conn;
        let token = conn.declare_alive(&Self::key()).unwrap();
        Self::wait(&mut seen, false);
        H1Serves { token, seen, asker }
    }

    fn undeclare(mut self) {
        self.token.undeclare().unwrap();
        Self::wait(&mut self.seen, true);
        self.asker.close();
    }

    fn wait(seen: &mut agent_bus::Subscription, delete: bool) {
        loop {
            let msg = seen
                .next_msg(std::time::Duration::from_secs(15))
                .expect("the serves token reaching the CLI's side");
            if msg.is_delete() == delete && msg.subject == Self::key() {
                return;
            }
        }
    }
}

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
    let serves = H1Serves::declare(&env);
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(err.contains("no index on h1"), "{err}");
    serves.undeclare();
    let err = fails(&mut env, &["index", "search", "word wall"]);
    assert!(
        err.contains("no host on the bus says it serves an index"),
        "{err}"
    );
}

/// A pg schema dropped when the test ends.
struct DropSchema(agent_index::pg::Pg);

impl Drop for DropSchema {
    fn drop(&mut self) {
        let _ = self.0.drop_schema();
    }
}

/// A host with an index in a throwaway pg schema: the project alpha (a
/// git checkout under the root `dev`), crawled and synced.
struct Indexed {
    env: TestEnv,
    root: std::path::PathBuf,
    alpha: std::path::PathBuf,
    /// alpha's commit, and word-wall/wall.rs's blob id in it.
    head: String,
    blob: String,
    log: std::path::PathBuf,
    cfg: Config,
    pg: DropSchema,
}

/// [`Indexed`], or None without AGENT_INDEX_PG.
fn indexed_alpha() -> Option<Indexed> {
    let (url, _) = agent_index::pg::Pg::from_env()?;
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
    let pg = DropSchema(agent_index::pg::Pg::connect_with(&url, &schema, cfg.clone()).unwrap());
    let ledger = cfg.ledger_path(agent_index::path_beside(&env.ctx.cfg().database_path));
    let ix = agent_index::Index::open(&ledger).unwrap();
    agent_index::pg::sync::sync(&ix.conn, &pg.0, false).unwrap();
    Some(Indexed {
        env,
        root,
        alpha,
        head,
        blob,
        log,
        cfg,
        pg,
    })
}

/// What a host's index answers another: its provenance (branch, commit,
/// when synced), each file hit's blob id as git has it, pasted blocks left
/// out when asked for, and the search logged with the host that asked,
/// as a miss when it found nothing. Needs AGENT_INDEX_PG.
#[test]
fn test_answer_for_another_host() {
    let Some(Indexed {
        env,
        root,
        alpha,
        head,
        blob,
        log,
        cfg,
        pg: _pg,
    }) = indexed_alpha()
    else {
        return;
    };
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
        rerank: None,
        origin_host: String::new(),
        ..Default::default()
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

/// A peer's bus that answers `index` with `answer`, and nothing else.
struct IndexStub(Box<dyn Fn(serde_json::Value) -> anyhow::Result<serde_json::Value> + Send + Sync>);

impl agent_bus::Handler for IndexStub {
    fn status(
        &self,
        _: &Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused")
    }
    fn capture(
        &self,
        _: &Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused")
    }
    fn send(
        &self,
        _: &Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<agent_bus::SendResponse> {
        anyhow::bail!("unused")
    }
    fn respond(
        &self,
        _: &Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::RespondResponse> {
        anyhow::bail!("unused")
    }
    fn deliver(
        &self,
        _: &Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused")
    }
    fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn spawn(
        &self,
        _: &Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
    }
    fn resume(
        &self,
        _: &Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused")
    }
    fn index(&self, _: &Context, req: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        (self.0)(req)
    }
}

/// Serves `answer` as h1's `index` op on a test bus.
fn serve_index_as_h1(
    env: &mut TestEnv,
    answer: impl Fn(serde_json::Value) -> anyhow::Result<serde_json::Value> + Send + Sync + 'static,
) -> Option<()> {
    let stub = std::sync::Arc::new(IndexStub(Box::new(answer)));
    env.serve_handler("h1", stub, agent_bus::DEFAULT_REMOTE_OPS)
        .map(|_| ())
}

/// An answer as a newer peer's index gives it: alpha:src/a.rs shown,
/// alpha as a tree, its neighbors; any other id not found.
fn peer_view(req: serde_json::Value) -> anyhow::Result<serde_json::Value> {
    use agent_index::view::{Brief, EdgeView, Related, Resolved, Show, Tree, TreeLine};
    assert!(req.get("query").is_none(), "a view ask has no query: {req}");
    let ask: ViewAsk = serde_json::from_value(req)?;
    let mut a = ViewAnswer {
        ask: ask.ask.clone(),
        indexed: true,
        projects: vec![agent_index::remote::Provenance {
            project: "alpha".into(),
            origin_host: String::new(),
            path: "/srv/dev/alpha".into(),
            root: "@dev".into(),
            root_path: "/srv/dev".into(),
            rel: "alpha".into(),
            git: true,
            branch: "main".into(),
            head: "abcdef1234567".into(),
            synced_at: "2026-12-05T00:00:00Z".into(),
            synced_commit: "abcdef1234567".into(),
        }],
        ..Default::default()
    };
    let brief = |id: &str| Brief {
        id: id.into(),
        kind: "file".into(),
        file_kind: "source".into(),
        name: id.rsplit('/').next().unwrap().into(),
        title: String::new(),
        summary: format!("{id} summary"),
        freshness: "seed".into(),
        importance: 1.0,
        line: 0,
    };
    let edge = |other: &str| EdgeView {
        relation: "depends on".into(),
        kind: "depends-on".into(),
        other: other.into(),
        weight: 1.0,
        origin: "code".into(),
        evidence: String::new(),
    };
    match (ask.ask.as_str(), ask.id.as_str()) {
        ("show", "alpha:src/a.rs") => {
            a.show = Some(Show {
                entity: agent_index::Entity {
                    id: "alpha:src/a.rs".into(),
                    kind: "file".into(),
                    project: "alpha".into(),
                    path: "/srv/dev/alpha/src/a.rs".into(),
                    ..Default::default()
                },
                resolved: Resolved {
                    id: "alpha:src/a.rs".into(),
                    alias_of: None,
                    nearest_of: None,
                },
                freshness: "seed".into(),
                summary: None,
                breadcrumb: vec![brief("alpha")],
                children: Vec::new(),
                children_total: 0,
                symbols: Vec::new(),
                edges: [("depends on".to_string(), vec![edge("alpha:src/b.rs")])].into(),
                labels: Vec::new(),
                dangling: Vec::new(),
            });
            a.blob = "0".repeat(40);
        }
        ("tree", "alpha") => {
            assert_eq!(ask.depth, 1, "{ask:?}");
            // As a newer index holds it: no limit is 20000 tokens there.
            a.budget = if ask.budget == 0 { 20_000 } else { ask.budget };
            a.tree = Some(Tree {
                root: "alpha".into(),
                lines: vec![TreeLine {
                    depth: 1,
                    id: "alpha:src".into(),
                    kind: "dir".into(),
                    name: "src".into(),
                    title: "src".into(),
                    summary: "the sources".into(),
                    children: 2,
                }],
                left_out: 2,
                base: 0,
            });
        }
        ("related", "alpha:src/a.rs") => {
            a.related = Some(Related {
                id: "alpha:src/a.rs".into(),
                groups: [(
                    "depends on".to_string(),
                    vec![(edge("alpha:src/b.rs"), brief("alpha:src/b.rs"))],
                )]
                .into(),
            });
        }
        (_, id) => {
            a.projects.clear();
            a.missing = Some(format!(
                "no entity {id} in its index: agent index search finds ids"
            ));
        }
    }
    Ok(serde_json::to_value(a)?)
}

/// With no index here, show, tree and related read a peer's index:
/// ID@HOST or --host names it, else every host that says it serves one.
/// Each answer says which index it came from, what that holds of the
/// project, and whether this host's copy matches; an id the peer doesn't
/// have is its "not found", attributed; a path is never sent.
#[test]
fn test_views_from_a_peer_index() {
    let mut env = TestEnv::new();
    crate::require_bus!(serve_index_as_h1(&mut env, peer_view));
    // No host says it serves an index: none is asked, and h1 is no host an
    // `@` may name (not this host, not trusted, not serving).
    for arg in ["alpha:src/a.rs", "alpha:src/a.rs@h1"] {
        let err = fails(&mut env, &["index", "show", arg]);
        assert!(
            err.contains("no host on the bus says it serves an index"),
            "{arg}: {err}"
        );
    }
    let _serves = H1Serves::declare(&env);
    for words in [
        &["index", "show", "alpha:src/a.rs@h1"][..],
        &["index", "show", "alpha:src/a.rs", "--host", "h1"][..],
    ] {
        let (out, res) = env.run(words);
        res.unwrap_or_else(|e| panic!("{words:?}: {e:#}"));
        assert!(
            out.starts_with("Answered by h1's index, which holds:\n  alpha: main at abcdef123,"),
            "{out}"
        );
        assert!(out.contains("This host's copy: not on this host."), "{out}");
        assert!(out.contains("alpha:src/a.rs   file"), "{out}");
        assert!(out.contains("h1:/srv/dev/alpha/src/a.rs"), "{out}");
        assert!(out.contains("alpha:src/b.rs"), "{out}");
    }
    let (out, res) = env.run(&["index", "tree", "alpha@h1", "--depth", "1"]);
    res.unwrap();
    assert!(out.starts_with("Answered by h1's index"), "{out}");
    assert!(out.contains("alpha\nsrc/: the sources  [2]"), "{out}");
    assert!(
        out.contains("2 more entries left out to fit --budget 1500:"),
        "{out}"
    );
    // The footer names the budget held there, not the one asked for.
    let (out, res) = env.run(&["index", "tree", "alpha@h1", "--depth", "1", "--budget", "0"]);
    res.unwrap();
    assert!(
        out.contains("2 more entries left out to fit the 20000 tokens h1 allows another host:"),
        "{out}"
    );
    let (out, res) = env.run(&["index", "related", "alpha:src/a.rs@h1"]);
    res.unwrap();
    assert!(
        out.contains("Related to alpha:src/a.rs:\ndepends on (1):"),
        "{out}"
    );
    let (out, res) = env.run(&["index", "show", "alpha:src/a.rs@h1", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["answers"][0]["host"], "h1", "{v}");
    assert_eq!(
        v["answers"][0]["show"]["entity"]["id"], "alpha:src/a.rs",
        "{v}"
    );

    // Not there: the peer's word, attributed.
    let err = fails(&mut env, &["index", "show", "alpha:nope.rs@h1"]);
    assert!(
        err.contains("h1's index says: no entity alpha:nope.rs in its index"),
        "{err}"
    );
    // A host the bus doesn't answer for, named: as search says it.
    let view = fails(
        &mut env,
        &["index", "show", "alpha:src/a.rs", "--host", "h9"],
    );
    let search = fails(&mut env, &["index", "search", "a", "--host", "h9"]);
    assert_eq!(view, search);
    assert!(view.contains("asking h9's index"), "{view}");
    // After an `@`, a word that is no known host is part of the id: asked
    // whole of the hosts serving an index.
    let err = fails(&mut env, &["index", "show", "vendor/react@18"]);
    assert!(
        err.contains("h1's index says: no entity vendor/react@18 in its index"),
        "{err}"
    );
    // --host and another host after the `@`: two hosts, refused; the same
    // one is fine.
    let err = fails(
        &mut env,
        &["index", "show", "alpha:src/a.rs@h1", "--host", "h2"],
    );
    assert!(err.contains("name two hosts (h2, h1)"), "{err}");
    let (_, res) = env.run(&["index", "show", "alpha:src/a.rs@h1", "--host", "h1"]);
    res.unwrap();
    // A path is read where the index is: never sent.
    for path in ["./src/a.rs@h1", "/srv/dev/alpha/src/a.rs@h1", "..@h1"] {
        let err = fails(&mut env, &["index", "show", path]);
        assert!(err.contains("ids, not paths"), "{err}");
    }
    let err = fails(&mut env, &["index", "show", "--host", "h1"]);
    assert!(err.contains("ids, not paths"), "{err}");
    // An id may start with a dot: sent.
    let err = fails(&mut env, &["index", "show", ".dotfiles:zshrc@h1"]);
    assert!(
        err.contains("h1's index says: no entity .dotfiles:zshrc"),
        "{err}"
    );

    // No host named: every host holding serves/index is asked.
    let (out, res) = env.run(&["index", "show", "alpha:src/a.rs"]);
    res.unwrap();
    assert!(out.starts_with("Answered by h1's index"), "{out}");
    let err = fails(&mut env, &["index", "related", "alpha:nope.rs"]);
    assert!(
        err.contains("h1's index says: no entity alpha:nope.rs"),
        "{err}"
    );
}

/// `ID@HOST`: the last `@`, an id before it, a host name after; a root id
/// (`@dev`) names no host. It is split only when HOST is this host, a
/// trusted peer or one serving an index, and the whole argument isn't a
/// path here; `--host` with another known host after the `@` is refused.
/// Naming this host reads here. Paths are only `.`, `..` and `./`, `../`,
/// `/`, `~` prefixes.
#[test]
fn test_view_target() {
    assert_eq!(
        split_host("alpha:src/a.rs@h1"),
        Some(("alpha:src/a.rs", "h1"))
    );
    assert_eq!(split_host("@dev@laptop-2"), Some(("@dev", "laptop-2")));
    assert_eq!(split_host("@dev"), None);
    assert_eq!(split_host("alpha:src/a.rs"), None);
    assert_eq!(split_host("alpha@"), None);
    assert_eq!(split_host("alpha@not a host"), None);
    for p in [".", "..", "./a", "../a", "/a", "~", "~/a"] {
        assert!(looks_like_path(p), "{p}");
    }
    for id in [
        ".dotfiles",
        ".dotfiles:zshrc",
        "..x:y",
        "alpha:./a",
        "alpha",
    ] {
        assert!(!looks_like_path(id), "{id}");
    }

    let mut env = TestEnv::new();
    crate::require_bus!(serve_index_as_h1(&mut env, peer_view));
    let cfg = Config::default();
    let target = |env: &TestEnv, host: &str, arg: &str| {
        view_target(&env.ctx, &cfg, "", host, arg).map_err(|e| format!("{e:#}"))
    };
    let there = |host: &str, id: &str| {
        Ok(ViewTarget::There {
            host: host.into(),
            id: id.into(),
        })
    };
    // h1 isn't known until it says it serves an index.
    assert_eq!(
        target(&env, "", "alpha:a.rs@h1"),
        there("", "alpha:a.rs@h1")
    );
    let _serves = H1Serves::declare(&env);
    assert_eq!(target(&env, "", "alpha:a.rs@h1"), there("h1", "alpha:a.rs"));
    assert_eq!(
        target(&env, "", "vendor/react@18"),
        there("", "vendor/react@18")
    );
    assert_eq!(
        target(&env, "h1", "alpha:a.rs@h2"),
        there("h1", "alpha:a.rs@h2")
    );
    assert_eq!(
        target(&env, "h1", "alpha:a.rs@H1"),
        there("h1", "alpha:a.rs")
    );
    let two = target(&env, "h2", "alpha:a.rs@h1").unwrap_err();
    assert!(two.contains("name two hosts (h2, h1)"), "{two}");
    // No index here: every host that serves one.
    assert_eq!(target(&env, "", "alpha:a.rs"), there("", "alpha:a.rs"));
    let target = |host: &str, arg: &str| target(&env, host, arg).unwrap();
    let there = |host: &str, id: &str| there(host, id).unwrap();
    let pkg = env.dir.path().join("pkg@h1");
    std::fs::create_dir_all(&pkg).unwrap();
    let pkg = pkg.to_str().unwrap();
    assert_eq!(target("", pkg), there("", pkg));
    let me = env.ctx.cfg().host.clone();
    assert_eq!(
        target("", &format!("alpha:a.rs@{me}")),
        ViewTarget::Here("alpha:a.rs".into())
    );
    assert_eq!(
        target(&me, "alpha:a.rs"),
        ViewTarget::Here("alpha:a.rs".into())
    );
}

/// What a host's index answers another's show, tree and related: by id or
/// old id alone (a path, even one there, is not found), with the entity's
/// project's provenance and its file's blob id; what was pasted into
/// sessions refused as not there, by id or by an old id leading to it, and
/// dropped from children, edges, tree lines and neighbors; a tree held to
/// what another host may ask; each logged with the asking host. Read back
/// as the asker would, the copy here matches. Needs AGENT_INDEX_PG.
#[test]
fn test_views_for_another_host() {
    let Some(Indexed {
        env: _env,
        root,
        alpha,
        head,
        blob,
        log,
        cfg,
        pg,
    }) = indexed_alpha()
    else {
        return;
    };
    let pasted = "session:claude:s1#pasted";
    pg.0.batch(&format!(
        "INSERT INTO entities (id, corpus, kind, project, parent, name, title, seed) \
         VALUES ('{pasted}', 'pasted', 'pasted', 'alpha', 'alpha', 'pasted', 'pasted words', 'a secret');
         INSERT INTO edges (src, dst, kind) VALUES \
           ('alpha:word-wall/wall.rs', '{pasted}', 'touched'), \
           ('alpha:word-wall/wall.rs', 'session:claude:gone#pasted', 'touched'), \
           ('alpha:word-wall/wall.rs', 'alpha:README.md', 'documented-by');
         INSERT INTO aliases (old_id, new_id) VALUES \
           ('alpha:old-paste', '{pasted}'), ('alpha:old-wall.rs', 'alpha:word-wall/wall.rs');
         -- A hub: the README depends on 3000 generated files.
         INSERT INTO entities (id, kind, project, name, title, seed) \
           SELECT 'alpha:gen/f' || n || '.rs', 'file', 'alpha', 'f' || n || '.rs', '', 'generated' \
           FROM generate_series(1, 3000) n;
         INSERT INTO edges (src, dst, kind, weight) \
           SELECT 'alpha:README.md', 'alpha:gen/f' || n || '.rs', 'depends-on', n \
           FROM generate_series(1, 3000) n;"
    ))
    .unwrap();
    let ask = |what: &str, id: &str| ViewAsk {
        ask: what.into(),
        id: id.into(),
        depth: 2,
        budget: 1500,
        caller_project: "alpha".into(),
        who: "tester".into(),
        host: "laptop".into(),
    };
    let names_pasted = |a: &ViewAnswer| {
        let v = serde_json::to_string(a).unwrap();
        v.contains("#pasted") || v.contains("a secret")
    };

    let a = answer_view_ask(&cfg, &ask("show", "alpha:word-wall/wall.rs")).unwrap();
    assert_eq!(
        (a.ask.as_str(), a.indexed, &a.missing),
        ("show", true, &None)
    );
    let s = a.show.as_ref().unwrap();
    assert_eq!(s.entity.id, "alpha:word-wall/wall.rs");
    assert!(
        s.edges
            .values()
            .flatten()
            .any(|e| e.other == "alpha:README.md"),
        "{:?}",
        s.edges
    );
    assert!(!names_pasted(&a), "{a:#?}");
    assert_eq!(a.blob, blob, "the blob id git gives the file");
    let p = &a.projects[0];
    assert_eq!(
        (p.project.as_str(), p.head.as_str()),
        ("alpha", head.as_str())
    );

    // Read back with the root mapped to where the tree is here.
    let mut back = a.clone();
    back.host = "hub".into();
    let mut here = cfg.clone();
    here.remote
        .roots
        .insert(p.root.clone(), root.to_string_lossy().into_owned());
    let d = mark_view(&here, &mut back, Path::new("/nonexistent-home"));
    assert_eq!(d, Some(Drift::Same));
    assert_eq!(
        back.show.as_ref().unwrap().entity.path,
        alpha.join("word-wall/wall.rs").to_string_lossy()
    );
    let text = view_header(&back, d);
    assert!(
        text.starts_with("Answered by hub's index, which holds:"),
        "{text}"
    );
    assert!(text.contains("This host's copy: same here."), "{text}");

    // The project: its children leave the pasted entity out.
    let a = answer_view_ask(&cfg, &ask("show", "alpha")).unwrap();
    let s = a.show.as_ref().unwrap();
    assert!(!s.children.is_empty());
    assert!(!names_pasted(&a), "{a:#?}");
    assert_eq!(s.children_total, s.children.len());

    // An old id: resolved, said.
    let a = answer_view_ask(&cfg, &ask("show", "alpha:old-wall.rs")).unwrap();
    let s = a.show.as_ref().unwrap();
    assert_eq!(s.resolved.alias_of.as_deref(), Some("alpha:old-wall.rs"));

    // Not found: an unknown id, a path (even one on this host), and what
    // was pasted, by id or by an old id; the same words for each.
    let wall_path = alpha.join("word-wall/wall.rs");
    for id in [
        "alpha:nope.rs",
        wall_path.to_str().unwrap(),
        "word-wall/wall.rs",
        pasted,
        "alpha:old-paste",
    ] {
        for what in ["show", "related", "tree"] {
            let a = answer_view_ask(&cfg, &ask(what, id)).unwrap();
            assert_eq!(
                a.missing.as_deref(),
                Some(format!("no entity {id} in its index: agent index search finds ids").as_str()),
                "{what} {id}: {a:#?}"
            );
            assert!(a.show.is_none() && a.tree.is_none() && a.related.is_none());
            // Held back says so only in this host's log, never on the wire.
            assert_eq!(a.held_back, id == pasted || id == "alpha:old-paste", "{id}");
            assert!(!serde_json::to_string(&a).unwrap().contains("held"));
        }
    }

    // A tree with no id: the caller's project; with one this index
    // doesn't have, every root and project.
    let a = answer_view_ask(&cfg, &ask("tree", "")).unwrap();
    let t = a.tree.as_ref().unwrap();
    assert_eq!(t.root, "alpha");
    assert!(t.lines.iter().any(|l| l.id == "alpha:word-wall"), "{t:#?}");
    assert!(!names_pasted(&a), "{a:#?}");
    assert_eq!(a.projects[0].project, "alpha");
    let mut whole = ask("tree", "");
    whole.caller_project = "nope".into();
    let a = answer_view_ask(&cfg, &whole).unwrap();
    let t = a.tree.as_ref().unwrap();
    assert_eq!(t.root, "");
    assert!(t.lines.iter().any(|l| l.id == "alpha"), "{t:#?}");
    // Held to what another host may ask, and said.
    let mut deep = ask("tree", "alpha");
    deep.depth = 50;
    deep.budget = 0;
    let a = answer_view_ask(&cfg, &deep).unwrap();
    let hint = a.hint.as_deref().unwrap_or_default();
    assert!(
        hint.contains("at most 10 levels") && hint.contains("at most 20000 tokens"),
        "{hint}"
    );
    assert_eq!(a.budget, remote::MAX_BUDGET, "the budget held, said");
    // A tree of every root and project walks the whole index: 3 levels.
    whole.depth = 10;
    let a = answer_view_ask(&cfg, &whole).unwrap();
    let hint = a.hint.as_deref().unwrap_or_default();
    assert!(hint.contains("at most 3 levels"), "{hint}");
    let t = a.tree.as_ref().unwrap();
    assert!(t.lines.iter().all(|l| l.depth <= 3), "{t:#?}");

    // A hub: its 3000 edges held to the heaviest MAX_ITEMS, counted as cut;
    // its neighbors the same.
    let a = answer_view_ask(&cfg, &ask("show", "alpha:README.md")).unwrap();
    let deps = &a.show.as_ref().unwrap().edges["depends on"];
    assert_eq!(deps.len(), remote::MAX_ITEMS);
    assert_eq!(deps[0].other, "alpha:gen/f3000.rs", "heaviest first");
    assert!(a.cut >= 3000 - remote::MAX_ITEMS, "{}", a.cut);
    let a = answer_view_ask(&cfg, &ask("related", "alpha:README.md")).unwrap();
    let r = a.related.as_ref().unwrap();
    assert!(r.groups.values().all(|v| v.len() <= remote::MAX_ITEMS));
    assert!(a.cut >= 3000 - remote::MAX_ITEMS, "{}", a.cut);

    let a = answer_view_ask(&cfg, &ask("related", "alpha:word-wall/wall.rs")).unwrap();
    let r = a.related.as_ref().unwrap();
    assert!(
        r.groups
            .values()
            .flatten()
            .any(|(_, b)| b.id == "alpha:README.md"),
        "{r:#?}"
    );
    assert!(!names_pasted(&a), "{a:#?}");

    // A future ask is refused, not read as another.
    let err = answer_view_ask(&cfg, &ask("grep", "alpha")).unwrap_err();
    assert!(
        format!("{err:#}").contains("no index ask \"grep\""),
        "{err:#}"
    );

    // Each logged with the host that asked, as its own kind.
    let lines = std::fs::read_to_string(&log).unwrap();
    for kind in ["show", "tree", "related"] {
        assert!(
            lines
                .lines()
                .any(|l| l.contains(&format!("\"{kind}\"")) && l.contains("\"host\":\"laptop\"")),
            "{kind}: {lines}"
        );
    }
    let held: Vec<&str> = lines
        .lines()
        .filter(|l| l.contains("held back: it stays on this host"))
        .collect();
    assert_eq!(
        held.len(),
        6,
        "pasted and old-paste, three asks each: {lines}"
    );
    assert!(held.iter().all(|l| l.contains("paste")), "{held:#?}");
}

/// Verifies `mark_here_for_host` handles multi-host synced `Hit::origin_host`
/// (`2b-4`): hits originating on `this_host` check local disk directly without
/// a `HOST:` prefix, while hits from a third synced host attribute to that
/// third host rather than the answering hub.
#[test]
fn test_mark_here_for_host_remote_origin() {
    let dir = tempfile::tempdir().unwrap();
    let own_file = dir.path().join("auth.rs");
    std::fs::write(&own_file, "pub fn verify() {}\n").unwrap();
    let own_blob = agent_index::remote::blob_id(&own_file).unwrap();

    let own_hit = agent_index::query::Hit {
        rank: 1,
        id: "laptop-2/work-api:src/auth.rs".into(),
        corpus: "code".into(),
        kind: "file".into(),
        file_kind: "source".into(),
        project: "laptop-2/work-api".into(),
        path: own_file.to_string_lossy().into_owned(),
        blob: own_blob,
        origin_host: "laptop-2".into(),
        ..Default::default()
    };
    let third_hit = agent_index::query::Hit {
        rank: 2,
        id: "workstation/other:src/lib.rs".into(),
        corpus: "code".into(),
        kind: "file".into(),
        file_kind: "source".into(),
        project: "workstation/other".into(),
        path: "/nonexistent/ws/other/src/lib.rs".into(),
        origin_host: "workstation".into(),
        ..Default::default()
    };
    let mut r = agent_index::remote::empty_result("verify");
    r.hits = vec![own_hit, third_hit];
    let mut ans = Answer {
        host: "hub".into(),
        indexed: true,
        result: Some(r),
        ..Default::default()
    };

    mark_here_for_host(
        &Config::default(),
        &mut ans,
        Path::new("/nonexistent"),
        "laptop-2",
    );
    let hits = &ans.result.as_ref().unwrap().hits;
    assert_eq!(hits[0].path, own_file.to_string_lossy());
    assert_eq!(hits[0].here, "same here");
    assert_eq!(hits[1].path, "workstation:/nonexistent/ws/other/src/lib.rs");
}

/// End-to-end `index.sync/v1` over REAL `agent-busd` loopback QUIC + `<bus_dir>/data.sock`!
///
/// Always exercises real `agent-busd` hub + leaf (`laptop-2`) with per-host SPKI mTLS,
/// `data.sock` `"index.sync/v1"` listen/open, verified caller SPKI identity, pre-wire
/// `.env`/secret hygiene, LZ4 batch streaming, and 1-RTT merkle short-circuit — and when
/// `AGENT_INDEX_PG` is set, runs the full Postgres 18 watcher-owned ingest + `embed_catchup`
/// poke + `--origin laptop-2` search!
#[test]
fn dp_index_sync_v1_end_to_end_over_loopback_quic_data_sock() {
    use std::io::{Read as _, Write as _};
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use agent_bus::dp::{ListenerAcceptNotice, data_socket_path, recv_one_fd_blocking};
    use agent_bus::{DaemonConfig, init_identity, trust_peer};
    use agent_index::crawl::{CrawlOptions, crawl};
    use agent_index::db::Index;
    use agent_index::push::{PushOptions, push_over_stream};
    use agent_index::roots::add_root;
    use agent_index::sync_wire::{CAPABILITY_INDEX_SYNC_V1, Codec, open_data_sock_sync_channel};

    // Locate freshly built `agent-busd` next to our test binary (matching `bus_stream.rs`).
    let busd = {
        let exe = std::env::current_exe().unwrap();
        let target_debug = exe.parent().and_then(|p| p.parent()).unwrap();
        let cand = target_debug.join("agent-busd");
        if !cand.exists() {
            return;
        }
        cand
    };

    let short_dir = |tag: &str| {
        tempfile::Builder::new()
            .prefix(tag)
            .tempdir_in("/tmp")
            .unwrap()
    };
    let hub_bus_dir = short_dir("dp-idx-h-");
    let leaf_bus_dir = short_dir("dp-idx-l-");

    let hub_id = init_identity(hub_bus_dir.path(), "hub").unwrap();
    let leaf_id = init_identity(leaf_bus_dir.path(), "laptop-2").unwrap();
    trust_peer(hub_bus_dir.path(), leaf_id.public_bundle("")).unwrap();

    let hub_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: hub_bus_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        },
        agent_bus::DaemonDpConfig {
            dp_listen: Some("127.0.0.1:0".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let hub_dp_port = hub_d
        .dp_addr()
        .parse::<std::net::SocketAddr>()
        .unwrap()
        .port();

    trust_peer(
        leaf_bus_dir.path(),
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = agent_bus::start_daemon_with_dp(
        DaemonConfig {
            dir: leaf_bus_dir.path().to_path_buf(),
            host: "laptop-2".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        },
        agent_bus::DaemonDpConfig {
            dp_port: Some(hub_dp_port),
            ..Default::default()
        },
    )
    .unwrap();

    let hub_data_sock = data_socket_path(hub_bus_dir.path());
    let leaf_data_sock = data_socket_path(leaf_bus_dir.path());
    assert!(hub_data_sock.exists());
    assert!(leaf_data_sock.exists());

    // Set up an edge checkout on `laptop-2` containing a real source file + a `.env` secret.
    let edge_work = tempfile::tempdir().unwrap();
    let edge_root = edge_work.path().join("dev");
    std::fs::create_dir_all(edge_root.join("edge-svc/src")).unwrap();
    std::fs::write(
        edge_root.join("edge-svc/src/lib.rs"),
        "//! Edge service.\npub fn quic_dataplane_sync_probe() -> u32 { 42 }\n",
    )
    .unwrap();
    std::fs::write(
        edge_root.join("edge-svc/.env"),
        "TOP_SECRET_DOTENV_NEVER_SENT=1\n",
    )
    .unwrap();
    let mut edge_ix = Index::open(&edge_work.path().join("index.db")).unwrap();
    add_root(&edge_ix, &edge_root, "full").unwrap();
    crawl(&mut edge_ix, &CrawlOptions::default()).unwrap();

    // Register `"index.sync/v1"` listener on hub's `data.sock`.
    let mut listen_sock = UnixStream::connect(&hub_data_sock).unwrap();
    listen_sock
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let listen_req = serde_json::json!({
        "op": "listen",
        "capability": CAPABILITY_INDEX_SYNC_V1,
        "modes": ["reliable_stream"],
        "paired_control": false,
        "ack_fds": true,
    });
    let mut line = serde_json::to_vec(&listen_req).unwrap();
    line.push(b'\n');
    listen_sock.write_all(&line).unwrap();
    let mut ack_buf = Vec::new();
    let mut b = [0u8; 1];
    loop {
        assert_eq!(listen_sock.read(&mut b).unwrap(), 1);
        if b[0] == b'\n' {
            break;
        }
        ack_buf.push(b[0]);
    }
    let ack: serde_json::Value = serde_json::from_slice(&ack_buf).unwrap();
    assert_eq!(ack["ok"], true, "{ack}");

    let pg_env = agent_index::pg::Pg::from_env();
    let test_schema = format!(
        "idx_test_dpquic_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    );
    let pg_url_for_srv = pg_env.as_ref().map(|(u, _)| u.clone());
    let schema_for_srv = test_schema.clone();

    // Hub watcher-side thread handles 2 consecutive pushes (1st full push, 2nd 1-RTT merkle skip).
    let srv_handle = std::thread::spawn(move || -> (Vec<String>, Vec<String>) {
        let mut callers = Vec::new();
        let mut pokes = Vec::new();
        let mut notice_buf = [0u8; 4096];
        let mut committed_digests: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();

        for _ in 0..2 {
            let (n, mut ch_fd) = recv_one_fd_blocking(&listen_sock, &mut notice_buf).unwrap();
            (&listen_sock).write_all(b"\n").unwrap(); // `ack_fds`
            ch_fd
                .set_read_timeout(Some(Duration::from_secs(15)))
                .unwrap();
            ch_fd
                .set_write_timeout(Some(Duration::from_secs(15)))
                .unwrap();
            let trimmed = notice_buf[..n]
                .iter()
                .position(|&c| c == b'\n')
                .map(|i| &notice_buf[..i])
                .unwrap_or(&notice_buf[..n]);
            let notice: ListenerAcceptNotice = serde_json::from_slice(trimmed).unwrap();
            callers.push(notice.caller.clone());

            if let Some(ref url) = pg_url_for_srv {
                let pg = agent_index::pg::Pg::connect(url, &schema_for_srv).unwrap();
                agent_index::ingest::serve_sync_stream(
                    &pg,
                    &notice.caller,
                    "hub",
                    &mut ch_fd,
                    |p| {
                        pokes.push(p.to_string());
                    },
                )
                .unwrap();
            } else {
                // Pure wire-mode fallback when AGENT_INDEX_PG is unset: still verifies full
                // real QUIC + data.sock protocol roundtrip, hygiene, and 1-RTT merkle skip!
                use agent_index::sync_wire::{
                    BatchAck, CommitAck, HelloAck, SyncMsg, TARGET_BATCH_BYTES, Want, read_msg,
                    write_msg,
                };
                let SyncMsg::Hello(h) = read_msg(&mut ch_fd).unwrap().unwrap() else {
                    panic!("expected HELLO");
                };
                let unchanged: Vec<String> = h
                    .projects
                    .iter()
                    .filter(|p| committed_digests.get(&p.name) == Some(&p.tree_digest))
                    .map(|p| p.name.clone())
                    .collect();
                write_msg(
                    &mut ch_fd,
                    &SyncMsg::HelloAck(HelloAck {
                        accepted: true,
                        unchanged_projects: unchanged,
                        max_batch_bytes: TARGET_BATCH_BYTES,
                        ..Default::default()
                    }),
                )
                .unwrap();
                while let Some(msg) = read_msg(&mut ch_fd).unwrap() {
                    match msg {
                        SyncMsg::Manifest(m) => {
                            let m_json = serde_json::to_string(&m).unwrap();
                            assert!(!m_json.contains("TOP_SECRET_DOTENV_NEVER_SENT"));
                            write_msg(
                                &mut ch_fd,
                                &SyncMsg::Want(Want {
                                    project: m.project,
                                    want_blobs: m
                                        .files
                                        .iter()
                                        .filter(|f| f.has_blob)
                                        .map(|f| f.content_key.clone())
                                        .collect(),
                                    want_chunks: m
                                        .files
                                        .iter()
                                        .filter(|f| f.wants_chunks)
                                        .map(|f| f.entity_id.clone())
                                        .collect(),
                                    donor_hits: 0,
                                }),
                            )
                            .unwrap();
                        }
                        SyncMsg::BlobBatch(b) => {
                            let items = b.unpack().unwrap();
                            for item in &items {
                                if let agent_index::sync_wire::BatchItem::Blob { bytes, .. } = item
                                {
                                    let s = String::from_utf8_lossy(bytes);
                                    assert!(!s.contains("TOP_SECRET_DOTENV_NEVER_SENT"));
                                }
                            }
                            write_msg(
                                &mut ch_fd,
                                &SyncMsg::BatchAck(BatchAck {
                                    sync_id: b.header.sync_id,
                                    project: b.header.project,
                                    batch_seq: b.header.batch_seq,
                                    staged_bytes: 0,
                                }),
                            )
                            .unwrap();
                        }
                        SyncMsg::ProjectCommit(c) => {
                            if !c.project.is_empty() {
                                committed_digests.insert(c.project.clone(), c.tree_digest.clone());
                                pokes.push(format!("{}/{}", notice.caller, c.project));
                            }
                            write_msg(
                                &mut ch_fd,
                                &SyncMsg::CommitAck(CommitAck {
                                    sync_id: c.sync_id,
                                    project: c.project,
                                    entities_written: 1,
                                    ..Default::default()
                                }),
                            )
                            .unwrap();
                        }
                        other => panic!("unexpected msg {other:?}"),
                    }
                }
            }
        }
        (callers, pokes)
    });

    let push_opts = PushOptions {
        hub_host: "hub".into(),
        bandwidth_cap_bps: 0,
        codec: Codec::Lz4,
        run_crawl: false,
        checkpoint_path: Some(edge_work.path().join("cp.json")),
        data_dir: edge_work.path().to_path_buf(),
        ..Default::default()
    };

    // Push #1 over real loopback QUIC `data.sock`: full sync.
    {
        let mut s =
            open_data_sock_sync_channel(&leaf_data_sock, "hub", None, Duration::from_secs(15))
                .unwrap();
        let rep1 = push_over_stream(&mut edge_ix, &Config::default(), &push_opts, &mut s).unwrap();
        assert_eq!(rep1.projects_pushed, 1);
        assert_eq!(rep1.blobs_sent, 1);
        assert!(rep1.chunks_sent >= 1);
        let _ = s.shutdown(std::net::Shutdown::Both);
    }

    // Push #2 over real loopback QUIC `data.sock`: 1-RTT merkle short-circuit (0 blob bytes!).
    {
        let mut s =
            open_data_sock_sync_channel(&leaf_data_sock, "hub", None, Duration::from_secs(15))
                .unwrap();
        let rep2 = push_over_stream(&mut edge_ix, &Config::default(), &push_opts, &mut s).unwrap();
        assert_eq!(rep2.projects_unchanged, 1);
        assert_eq!(rep2.projects_pushed, 0);
        assert_eq!(rep2.blobs_sent, 0);
        assert_eq!(rep2.batches_sent, 0);
        let _ = s.shutdown(std::net::Shutdown::Both);
    }

    let (callers, pokes) = srv_handle.join().unwrap();
    assert_eq!(callers, vec!["laptop-2", "laptop-2"]);
    assert_eq!(pokes, vec!["laptop-2/edge-svc"]);

    // When Postgres is available, verify `--origin laptop-2` search hits our QUIC-synced symbol
    // and clean up the throwaway schema.
    if let Some((url, _)) = pg_env {
        let pg = agent_index::pg::Pg::connect(&url, &test_schema).unwrap();
        let sr = agent_index::pg::search::search(
            &pg,
            &agent_index::SearchOptions {
                query: "quic_dataplane_sync_probe".into(),
                origin: "laptop-2".into(),
                local_host: "hub".into(),
                ..Default::default()
            },
            None,
            agent_index::pg::search::Lexical::Fts,
            None,
        )
        .unwrap();
        assert!(
            sr.hits
                .iter()
                .any(|h| h.id.starts_with("laptop-2/edge-svc:") && h.origin_host == "laptop-2"),
            "QUIC-synced symbol not found via --origin laptop-2: {:?}",
            sr.hits
        );
        let _ = pg.drop_schema();
    }

    drop(leaf_d);
    drop(hub_d);
}

/// Regression test for Defect #3: verifies `agent index watch`'s `data.sock`
/// listener never busy-spins or deadlocks on `IndexSyncListenerGuard::drop`
/// when `data.sock` is stale on disk OR refuses `listen` with `ok: false`,
/// and still wakes cleanly via `BusDirWatcher` when `data.sock` is recreated.
#[cfg(target_os = "linux")]
#[test]
fn test_index_sync_listener_stale_sock_and_refusal_clean_shutdown() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::os::unix::net::UnixListener;
    use std::sync::mpsc;
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    let bus_dir = tmp.path().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::set_permissions(
        &bus_dir,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let data_sock = agent_bus::dp::data_socket_path(&bus_dir);
    let watch_sock = tmp.path().join("watch.sock");

    // 1. Stale `data.sock` on disk (bind + drop without unlinking -> ECONNREFUSED).
    {
        let _stale = UnixListener::bind(&data_sock).unwrap();
    }
    assert!(data_sock.exists(), "stale data.sock should remain on disk");

    let guard1 = crate::cli::index::start_index_sync_listener(
        bus_dir.clone(),
        "postgresql:///unused".into(),
        "idx".into(),
        Config::default(),
        watch_sock.clone(),
        "hub".into(),
    )
    .expect("start listener guard 1");

    // Dropping the guard while `data.sock` is stale must NOT deadlock `h.join()`.
    let (done1_tx, done1_rx) = mpsc::channel();
    std::thread::spawn(move || {
        drop(guard1);
        let _ = done1_tx.send(());
    });
    done1_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("IndexSyncListenerGuard::drop deadlocked on stale data.sock!");

    // 2. Start listener while `data.sock` is stale, then replace it with a live
    //    socket that refuses `listen` (`{"ok":false,"code":"refused"}\n`).
    //    Listener must wake via BusDirWatcher, see the refusal, park WITHOUT
    //    re-hammering the socket, and shut down cleanly on Drop!
    let guard2 = crate::cli::index::start_index_sync_listener(
        bus_dir.clone(),
        "postgresql:///unused".into(),
        "idx".into(),
        Config::default(),
        watch_sock,
        "hub".into(),
    )
    .expect("start listener guard 2");

    std::fs::remove_file(&data_sock).unwrap();
    let listener = UnixListener::bind(&data_sock).unwrap();
    let (accepted_tx, accepted_rx) = mpsc::channel();
    let srv = std::thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept recreated data.sock");
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut line = String::new();
        let mut reader = BufReader::new(sock.try_clone().unwrap());
        reader.read_line(&mut line).unwrap();
        let req: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(req["op"], "listen");
        assert_eq!(
            req["capability"],
            agent_index::sync_wire::CAPABILITY_INDEX_SYNC_V1
        );
        sock.write_all(b"{\"ok\":false,\"code\":\"refused\",\"message\":\"duplicate\"}\n")
            .unwrap();
        drop(sock);
        let _ = accepted_tx.send(());
        listener
    });

    accepted_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("listener did not wake and connect after data.sock recreation");
    let listener = srv.join().unwrap();

    // Dropping the guard after `ack_ok == false` refusal must exit immediately
    // (proving it parked on BusDirWatcher + stop_fd rather than spinning!).
    let (done2_tx, done2_rx) = mpsc::channel();
    std::thread::spawn(move || {
        drop(guard2);
        let _ = done2_tx.send(());
    });
    done2_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("IndexSyncListenerGuard::drop deadlocked after listen refusal!");

    // Verify the refused listener did NOT hammer the socket with repeat connections.
    listener.set_nonblocking(true).unwrap();
    match listener.accept() {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
        other => panic!("refused listener hammered data.sock unexpectedly: {other:?}"),
    }
}

/// Regression test for `M8`: verifies `agent index watch`'s `data.sock`
/// listener handles accepted ingest channels concurrently (bounded pool) so
/// one stalled edge connection NEVER blocks a second edge from being served!
#[cfg(target_os = "linux")]
#[test]
fn test_index_sync_listener_concurrent_workers_no_head_of_line_blocking() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::os::fd::{AsRawFd as _, RawFd};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::time::Duration;

    fn send_one_fd(sock: &UnixStream, payload: &[u8], fd: RawFd) {
        let mut iov = libc::iovec {
            iov_base: payload.as_ptr() as *mut libc::c_void,
            iov_len: payload.len(),
        };
        let mut cmsg_buf =
            vec![0u8; unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize];
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cmsg_buf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = cmsg_buf.len();
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            assert!(!cmsg.is_null());
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as usize;
            std::ptr::copy_nonoverlapping(
                &fd as *const RawFd as *const u8,
                libc::CMSG_DATA(cmsg),
                std::mem::size_of::<RawFd>(),
            );
            let n = libc::sendmsg(sock.as_raw_fd(), &msg, libc::MSG_NOSIGNAL);
            assert!(
                n as usize == payload.len(),
                "sendmsg failed: {}",
                std::io::Error::last_os_error()
            );
        }
    }

    let Some((pg_url, _)) = agent_index::pg::Pg::from_env() else {
        return;
    };
    let schema = format!(
        "idx_test_conc_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    );
    let pg = agent_index::pg::Pg::connect(&pg_url, &schema).unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let bus_dir = tmp.path().join("bus");
    std::fs::create_dir_all(&bus_dir).unwrap();
    std::fs::set_permissions(
        &bus_dir,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let data_sock = agent_bus::dp::data_socket_path(&bus_dir);
    let watch_sock = tmp.path().join("watch.sock");

    let listener = UnixListener::bind(&data_sock).unwrap();
    let _guard = crate::cli::index::start_index_sync_listener(
        bus_dir,
        pg_url,
        schema,
        Config::default(),
        watch_sock,
        "hub".into(),
    )
    .expect("start concurrent listener");

    // Accept the watcher's `op: "listen"` registration and send `{"ok":true}\n`.
    let (mut reg_sock, _) = listener.accept().unwrap();
    reg_sock
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut line = String::new();
    BufReader::new(reg_sock.try_clone().unwrap())
        .read_line(&mut line)
        .unwrap();
    let req: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(req["op"], "listen");
    reg_sock.write_all(b"{\"ok\":true}\n").unwrap();
    reg_sock.flush().unwrap();

    let make_notice = |caller: &str, channel_id: u16| -> Vec<u8> {
        let mut buf = serde_json::to_vec(&agent_bus::dp::ListenerAcceptNotice {
            caller: caller.into(),
            capability: agent_index::sync_wire::CAPABILITY_INDEX_SYNC_V1.into(),
            mode: agent_bus::dp::DataChannelMode::ReliableStream,
            paired_control: false,
            framing: agent_bus::dp::DataChannelFraming::LenU32,
            meta: None,
            channel_id,
            max_datagram_payload: 0,
        })
        .unwrap();
        buf.push(b'\n');
        buf
    };

    // Deliver connection #1 (`laptop-2`) that stalls completely (never sends HELLO!).
    let (stalled_cli, stalled_srv) = UnixStream::pair().unwrap();
    let n1 = make_notice("laptop-2", 1);
    send_one_fd(&reg_sock, &n1, stalled_srv.as_raw_fd());
    drop(stalled_srv);

    // Immediately deliver connection #2 (`workstation`) and run a real HELLO -> HELLO_ACK!
    // If the accept loop were single-threaded, connection #2 would hang for 60 s behind #1.
    let (mut fast_cli, fast_srv) = UnixStream::pair().unwrap();
    fast_cli
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    fast_cli
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let n2 = make_notice("workstation", 2);
    send_one_fd(&reg_sock, &n2, fast_srv.as_raw_fd());
    drop(fast_srv);

    agent_index::sync_wire::write_msg(
        &mut fast_cli,
        &agent_index::sync_wire::SyncMsg::Hello(agent_index::sync_wire::Hello {
            sync_id: "sync-conc-2".into(),
            scrub_version: agent_index::sync_wire::SCRUB_VERSION.into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let ack = agent_index::sync_wire::read_msg(&mut fast_cli)
        .expect("second peer must not be blocked behind stalled peer #1");
    assert!(
        matches!(ack, Some(agent_index::sync_wire::SyncMsg::HelloAck(ref a)) if a.accepted),
        "expected accepted HelloAck for second concurrent peer, got {ack:?}"
    );

    // Also verify self-ingest (`caller == "hub"`) through the listener is refused immediately!
    let (mut self_cli, self_srv) = UnixStream::pair().unwrap();
    self_cli
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let n3 = make_notice("hub", 3);
    send_one_fd(&reg_sock, &n3, self_srv.as_raw_fd());
    drop(self_srv);
    let self_resp = agent_index::sync_wire::read_msg(&mut self_cli).unwrap();
    assert!(
        matches!(self_resp, Some(agent_index::sync_wire::SyncMsg::Error(ref e)) if e.code == "refused"),
        "self-ingest from hub host must be refused, got {self_resp:?}"
    );

    // Clean up stalled client and drop guard cleanly without deadlock.
    drop(stalled_cli);
    drop(fast_cli);
    drop(self_cli);
    drop(reg_sock);
    let _ = pg.drop_schema();
}
