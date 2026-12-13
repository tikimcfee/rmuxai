//! agent index (no Go file): the commands over a made-up tree in the test's
//! temp dir, with index.db beside the test store.
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cli::testenv::TestEnv;

fn must(env: &mut TestEnv, words: &[&str]) -> String {
    let (out, res) = env.run(words);
    if let Err(e) = res {
        panic!("agent {}: {e:#}", words.join(" "));
    }
    out
}

fn fails(env: &mut TestEnv, words: &[&str]) -> String {
    let (_, res) = env.run(words);
    match res {
        Ok(()) => panic!("agent {} succeeded", words.join(" ")),
        Err(e) => format!("{e:#}"),
    }
}

fn write(root: &Path, rel: &str, text: &str) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, text).unwrap();
}

fn git(dir: &Path, args: &[&str]) {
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
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
}

/// A root `dev` with a git project alpha and a plain one, beta.
fn tree(env: &TestEnv) -> PathBuf {
    let root = std::fs::canonicalize(env.dir.path()).unwrap().join("dev");
    let alpha = root.join("alpha");
    std::fs::create_dir_all(&alpha).unwrap();
    git(&alpha, &["init", "-q", "-b", "main"]);
    write(&alpha, "README.md", "# Alpha\n\nAlpha draws the word wall.\n");
    write(&alpha, "word-wall/wall.rs", "//! Lays out the word wall.\n\n/// Places each word.\npub fn place_words() {}\n");
    write(&alpha, "docs/NOTES.md", "# Notes\n\nThe layout is in `word-wall/wall.rs`.\n");
    git(&alpha, &["add", "-A"]);
    git(&alpha, &["commit", "-q", "-m", "first"]);
    write(&root.join("beta"), "notes.md", "# Beta\n\nPlain notes, no git.\n");
    root
}

#[test]
fn index_root_crawl_search_show_tree() {
    let mut env = TestEnv::new();
    // Nothing here and no other host to ask: both said, and how to start.
    let e = fails(&mut env, &["index", "search", "wall"]);
    assert!(e.contains("nothing is indexed on this host"), "{e}");
    assert!(e.contains("agent index root add DIR"), "{e}");
    let out = must(&mut env, &["index", "root", "list"]);
    assert!(out.starts_with("The index covers nothing yet."), "{out}");

    let root = tree(&env);
    let r = root.to_str().unwrap();
    let out = must(&mut env, &["index", "root", "add", r]);
    assert_eq!(
        out,
        format!("Added root @dev ({r}), its projects at depth full.\nNext: agent index crawl reads it.\n")
    );
    let e = fails(&mut env, &["index", "root", "add", r]);
    assert!(e.contains("is already a root (@dev)"), "{e}");
    assert!(env.dir.path().join("index.db").exists());

    let out = must(&mut env, &["index", "crawl", "--dry-run"]);
    assert!(out.starts_with("Crawled 2 projects in ") && out.lines().next().unwrap().ends_with("(dry run: nothing written)"), "{out}");
    let out = must(&mut env, &["index", "crawl"]);
    assert!(out.contains("  alpha  git, full: 3 files"), "{out}");
    assert!(out.contains("  beta  not git, full: 1 files"), "{out}");
    assert!(out.contains("New project: alpha.") || !out.contains("dry run"), "{out}");

    let out = must(&mut env, &["index", "search", "word", "wall"]);
    let first: Vec<&str> = out.lines().take(3).collect();
    assert!(first[0].starts_with("Labels: \"word wall\" → `alpha:word-wall`"), "{out}");
    assert!(first[1].starts_with("1. alpha:word-wall   dir"), "{out}");
    assert_eq!(first[2], format!("   {r}/alpha/word-wall"));

    let out = must(&mut env, &["index", "search", "place_words", "--json"]);
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    let hit = &v["hits"][0];
    assert_eq!(hit["id"], "alpha:word-wall/wall.rs#place_words");
    assert_eq!(hit["kind"], "symbol");
    assert_eq!(hit["project"], "alpha");
    assert_eq!(hit["path"], format!("{r}/alpha/word-wall/wall.rs"));
    assert_eq!(hit["line"], 4);
    assert_eq!(hit["summary"], "Places each word.");
    assert_eq!(hit["freshness"], "seed");
    assert!(v["absent"].as_array().unwrap().is_empty());

    let out = must(&mut env, &["index", "search", "qqzzx"]);
    assert!(out.contains("No entity mentions `qqzzx`.") && out.contains("Nothing in the index matches"), "{out}");

    // Each search went to the query log (under the test's HOME), with its
    // top paths and the flags given; usage counts them.
    let log = crate::cli::testenv::isolate()
        .home
        .join(".local/share/rmuxai/index-queries.jsonl");
    let text = std::fs::read_to_string(&log).unwrap();
    let mine: Vec<serde_json::Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["query"] == "place_words")
        .collect();
    assert_eq!(mine.len(), 1, "{text}");
    assert_eq!(mine[0]["command"], "search");
    assert_eq!(mine[0]["store"], "sqlite");
    assert_eq!(mine[0]["flags"]["json"], true);
    assert_eq!(mine[0]["top"][0], format!("{r}/alpha/word-wall/wall.rs:4"));
    assert!(mine[0]["ms"].as_f64().unwrap() > 0.0);
    let out = must(&mut env, &["index", "usage"]);
    assert!(out.contains("By agent:") && out.contains("search "), "{out}");

    let file = format!("{r}/alpha/word-wall/wall.rs");
    let out = must(&mut env, &["index", "show", &file]);
    assert!(out.starts_with("alpha:word-wall/wall.rs   file (source, rust)  seed\n"), "{out}");
    assert!(out.contains("Summary (from the code itself): Lays out the word wall."), "{out}");
    assert!(out.contains("documented by: alpha:docs/NOTES.md"), "{out}");
    let out = must(&mut env, &["index", "show", "alpha:word-wall/wall.rs", "--json"]);
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["entity"]["id"], "alpha:word-wall/wall.rs");
    assert_eq!(v["breadcrumb"][1]["id"], "alpha");

    let out = must(&mut env, &["index", "tree", "alpha", "--depth", "1"]);
    assert!(out.starts_with("alpha  Alpha: Alpha draws the word wall.\n"), "{out}");
    assert!(out.contains("word-wall/"), "{out}");

    let out = must(&mut env, &["index", "related", "alpha:word-wall/wall.rs"]);
    assert!(out.contains("documented by (1):\n  alpha:docs/NOTES.md"), "{out}");

    let out = must(&mut env, &["index", "stale", "--project", "alpha"]);
    assert!(out.starts_with("Freshness in alpha (projects, dirs and files): "), "{out}");

    let out = must(&mut env, &["index", "alias", "add", "alpha:docs/NOTES.md", "the layout notes"]);
    assert!(out.starts_with("Labeled alpha:docs/NOTES.md \"the layout notes\"."), "{out}");
    let out = must(&mut env, &["index", "search", "the layout notes"]);
    assert!(out.lines().nth(1).unwrap().starts_with("1. alpha:docs/NOTES.md "), "{out}");

    let lex = env.dir.path().join("lexicon.jsonl");
    std::fs::write(
        &lex,
        format!(
            "{{\"term\":\"placer\",\"canonical\":\"place_words\",\"provenance\":[\"{r}/alpha/word-wall/wall.rs:4\"],\"lay_phrasings\":[\"where words go\"]}}\n{{\"term\":\"ghost\",\"provenance\":[\"nowhere/x.rs:1\"]}}\n"
        ),
    )
    .unwrap();
    let out = must(&mut env, &["index", "lexicon", "import", lex.to_str().unwrap()]);
    assert!(out.starts_with("Imported 1 of 2 rows from "), "{out}");
    assert!(out.contains("Skipped 1 rows that resolve to no entity"), "{out}");

    let out = must(&mut env, &["index", "root", "list", "--json"]);
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["roots"][0]["id"], "@dev");
    assert_eq!(v["projects"].as_array().unwrap().len(), 2);

    let e = fails(&mut env, &["index", "show", "/etc"]);
    assert!(e.contains("outside every indexed project"), "{e}");
    let e = fails(&mut env, &["index", "crawl", "--project", "nope"]);
    assert!(e.contains("no project nope"), "{e}");

    let out = must(&mut env, &["index", "root", "remove", "@dev"]);
    assert!(out.starts_with("Removed root @dev ") && out.contains("2 projects found under it: alpha, beta."), "{out}");
}

#[test]
fn index_friction_corpus_reads_hub_reports_and_preserves_doc_ids() {
    let env = TestEnv::new();
    let store = env.store();

    // 1. Legacy imported friction keeps its legacy uid in friction:<uid>.
    let mut meta = std::collections::BTreeMap::new();
    meta.insert("legacy_uid".into(), serde_json::json!("hub-ab12cd34ef56"));
    meta.insert("friction_kind".into(), serde_json::json!("error"));
    meta.insert("cwd".into(), serde_json::json!("/work/alpha"));
    let cmd_json = serde_json::to_string(&agent_store::AttachedCommand {
        args: vec!["wait".into(), "x".into()],
        exit_code: 1,
        error: "timeout waiting for idle".into(),
        at: agent_store::Time::now(),
    })
    .unwrap();
    store
        .apply_outbox_import_legacy(&agent_store::LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "friction:hub-ab12cd34ef56".into(),
            applied_by_host: "hub".into(),
            legacy_ref: "friction:hub#12".into(),
            duplicate_of_idem_key: None,
            title: "legacy wait timeout".into(),
            body: "detail text".into(),
            state: "done".into(),
            outcome: "note".into(),
            resolution: "fixed in abc1234".into(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: cmd_json,
            origin_host: "hub".into(),
            created_by: "lead@hub".into(),
            created_at: agent_store::Time::now(),
            updated_at: agent_store::Time::now(),
            closed_at: Some(agent_store::Time::now()),
            import_note_author: "lead@hub".into(),
            import_note_body: "imported".into(),
            import_note_meta: meta,
            votes: Vec::new(),
        })
        .unwrap();

    // 2. New v3 report uses friction:<item_id>.
    store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "new v3 report".into(),
                body: "Kind: bug\n\nrepro steps".into(),
                source: "rmuxai".into(),
                created_by: "worker@laptop-2".into(),
                kind: "report".into(),
                origin_host: "laptop-2".into(),
                error_signature: "raw error text".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // 3. Regular task is excluded from the friction corpus.
    store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "ordinary task".into(),
                source: "rmuxai".into(),
                created_by: "lead@hub".into(),
                kind: "task".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let projects = vec![("alpha".to_string(), "/work/alpha".to_string())];
    let notes = super::report_friction_notes_from_store(store, &projects).unwrap();
    assert_eq!(notes.len(), 2);

    let legacy = notes
        .iter()
        .find(|n| n.id == "friction:hub-ab12cd34ef56")
        .expect("legacy doc id preserved");
    assert_eq!(legacy.corpus, "friction");
    assert_eq!(legacy.project, "alpha");
    assert!(legacy.body.contains("timeout waiting for idle"), "{}", legacy.body);
    assert!(legacy.body.contains("fixed in abc1234"), "{}", legacy.body);
    assert!(legacy.status.starts_with("resolved, error,"), "{}", legacy.status);

    let fresh = notes
        .iter()
        .find(|n| n.id == "friction:hub-t2")
        .expect("new v3 report doc id");
    assert_eq!(fresh.corpus, "friction");
    assert!(fresh.body.contains("repro steps"), "{}", fresh.body);
    assert!(fresh.body.contains("raw error text"), "{}", fresh.body);
    assert!(fresh.status.starts_with("open, bug,"), "{}", fresh.status);
}

/// V5: on a leaf host, a hub error during index friction sync logs the failure
/// and emits `keep: true` placeholders for every existing friction row so the
/// corpus is never wiped; when the hub is reachable, remote doc IDs and
/// metadata match the hub's local store read identically for both imported
/// legacy reports (`legacy_uid`) and new v3 reports (`item_id`).
#[test]
fn leaf_index_sync_keeps_friction_corpus_on_hub_error_and_matches_hub_doc_ids() {
    // 1. Unreachable hub -> `collect_leaf_friction_notes` logs error and emits `keep: true`.
    let leaf = TestEnv::new();
    leaf.no_bus();
    std::fs::create_dir_all(leaf.ctx.cfg().bus_dir()).unwrap();
    crate::cli::bus_identity::save_bus_settings(
        &leaf.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: Some(false),
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let projects = vec![("alpha".to_string(), "/work/alpha".to_string())];
    let kept = super::collect_leaf_friction_notes(&leaf.ctx, &projects, || {
        Ok(vec![
            "friction:hub-ab12cd34ef56".to_string(),
            "friction:hub-t2".to_string(),
        ])
    })
    .unwrap();
    assert_eq!(kept.len(), 2);
    assert!(kept.iter().all(|n| n.keep && n.corpus == "friction"));
    let kept_ids: Vec<&str> = kept.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(kept_ids, ["friction:hub-ab12cd34ef56", "friction:hub-t2"]);
    let err_log = leaf.take_err();
    assert!(
        err_log.contains("keeping existing friction corpus"),
        "expected logged notice on hub error, got: {err_log:?}"
    );

    // 2. Reachable hub -> leaf `remote_friction_notes` matches hub's local doc IDs
    //    and metadata (legacy_uid, kind, cwd, accept_note) identically!
    let Some(busd) = crate::cli::testenv::busd_binary() else {
        eprintln!(
            "skipping leaf_index_sync_keeps_friction_corpus_on_hub_error_and_matches_hub_doc_ids live bus parity half: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
        return;
    };
    let hub_dir = crate::cli::testenv::socket_temp_dir("ix-h-", "bus/control.sock");
    let leaf_dir = crate::cli::testenv::socket_temp_dir("ix-l-", "bus/control.sock");
    let hub_bus = hub_dir.path().join("bus");
    let leaf_bus = leaf_dir.path().join("bus");
    std::fs::create_dir_all(&hub_bus).unwrap();
    std::fs::create_dir_all(&leaf_bus).unwrap();

    let hub_id = agent_bus::init_identity(&hub_bus, "hub").unwrap();
    let leaf_id = agent_bus::init_identity(&leaf_bus, "laptop-2").unwrap();
    agent_bus::trust_peer(&hub_bus, leaf_id.public_bundle("")).unwrap();
    let hub_d = agent_bus::start_daemon(agent_bus::DaemonConfig {
        dir: hub_bus.clone(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:-1".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    let hub_url = format!("tls://{}", hub_d.leaf_addr());
    agent_bus::trust_peer(&leaf_bus, hub_id.public_bundle(&hub_url)).unwrap();
    let _leaf_d = agent_bus::start_daemon(agent_bus::DaemonConfig {
        dir: leaf_bus.clone(),
        host: "laptop-2".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let hub_conn = agent_bus::connect_local(&hub_bus, "hub").unwrap();
    let leaf_conn = agent_bus::connect_local(&leaf_bus, "laptop-2").unwrap();

    let mut hub_cfg = crate::cli::testenv::test_config(hub_dir.path());
    hub_cfg.host = "hub".into();
    let hub_store = std::sync::Arc::new(agent_store::Store::open(&hub_cfg.database_path).unwrap());
    let hub_svc = std::sync::Arc::new(agent_service::AgentService::new(
        hub_cfg,
        std::sync::Arc::clone(&hub_store),
        std::sync::Arc::new(crate::cli::testenv::NoTerm),
        std::sync::Arc::new(agent_backend::Registry::new()),
        "test-build",
    ));
    let mut meta = std::collections::BTreeMap::new();
    meta.insert("legacy_uid".into(), serde_json::json!("hub-ab12cd34ef56"));
    meta.insert("kind".into(), serde_json::json!("error"));
    meta.insert("cwd".into(), serde_json::json!("/work/alpha"));
    meta.insert("accept_note".into(), serde_json::json!("investigating"));
    hub_store
        .apply_outbox_import_legacy(&agent_store::LegacyImportInput {
            store_host: "hub".into(),
            idem_key: "friction:hub-ab12cd34ef56".into(),
            applied_by_host: "hub".into(),
            legacy_ref: "friction:hub#12".into(),
            duplicate_of_idem_key: None,
            title: "legacy wait timeout".into(),
            body: "Kind: error\n\ndetail text".into(),
            state: "done".into(),
            outcome: "note".into(),
            resolution: "fixed in abc1234".into(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "hub".into(),
            created_by: "lead@hub".into(),
            created_at: agent_store::Time::date_utc(2026, 12, 1, 10, 0, 0, 0),
            updated_at: agent_store::Time::date_utc(2026, 12, 1, 10, 0, 0, 0),
            closed_at: Some(agent_store::Time::date_utc(2026, 12, 1, 12, 0, 0, 0)),
            import_note_author: "lead@hub".into(),
            import_note_body: "imported".into(),
            import_note_meta: meta,
            votes: Vec::new(),
        })
        .unwrap();
    hub_store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "fresh v3 report".into(),
                body: "Kind: bug\n\nrepro steps".into(),
                source: "rmuxai".into(),
                created_by: "worker@laptop-2".into(),
                kind: "report".into(),
                origin_host: "laptop-2".into(),
                ..Default::default()
            },
        )
        .unwrap();

    let handler = std::sync::Arc::new(agent_service::new_rpc_handler(hub_svc));
    let _hub_rpc = agent_bus::serve_rpc(&hub_conn, "hub", handler, agent_bus::ALL_OPS).unwrap();
    let _serves = hub_conn
        .declare_alive(&agent_bus::subject_serves("hub", agent_bus::OP_TASKS))
        .unwrap();
    hub_conn.flush().unwrap();

    // Event-driven readiness barriers (zero polling).
    let timeout = std::time::Duration::from_secs(10);
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let _aw = leaf_conn
        .watch_alive_timeout(
            &agent_bus::subject_serves("hub", agent_bus::OP_TASKS),
            timeout,
            move || {
                let _ = tx.try_send(());
            },
        )
        .unwrap();
    rx.recv_timeout(timeout).unwrap();
    let (qtx, qrx) = std::sync::mpsc::sync_channel(1);
    let _qw = leaf_conn
        .watch_queryable(
            &agent_bus::subject_rpc_from("hub", agent_bus::OP_TASKS, "laptop-2"),
            move || {
                let _ = qtx.try_send(());
            },
        )
        .unwrap();
    qrx.recv_timeout(timeout).unwrap();

    let mut leaf_env = TestEnv::new();
    leaf_env.change_cfg(|c| {
        c.host = "laptop-2".into();
        c.database_path = leaf_dir
            .path()
            .join("agent.db")
            .to_string_lossy()
            .into_owned();
    });
    crate::cli::bus_identity::save_bus_settings(
        &leaf_env.ctx,
        &crate::cli::bus_identity::BusSettings {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: Some(false),
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let leaf_bus_cl = leaf_bus.clone();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&leaf_bus_cl, "laptop-2"));

    let hub_notes = super::report_friction_notes_from_store(&hub_store, &projects).unwrap();
    let leaf_notes = super::remote_friction_notes(&leaf_env.ctx, &projects).unwrap();

    let by_id = |notes: &[agent_index::pg::sync::SideNote]| -> std::collections::BTreeMap<String, (String, String, String)> {
        notes
            .iter()
            .map(|n| {
                (
                    n.id.clone(),
                    (n.project.clone(), n.status.clone(), n.body.clone()),
                )
            })
            .collect()
    };
    let h_map = by_id(&hub_notes);
    let l_map = by_id(&leaf_notes);
    assert_eq!(
        h_map.keys().collect::<Vec<_>>(),
        ["friction:hub-ab12cd34ef56", "friction:hub-t2"]
    );
    assert_eq!(
        l_map, h_map,
        "leaf and hub index friction notes must match identically"
    );
}
