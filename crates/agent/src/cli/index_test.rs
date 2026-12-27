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

/// `agent index stale --config FILE` reads `[ledger].path` from `FILE` on
/// sqlite instead of opening the default `index.db` beside `rmuxai.db`.
#[test]
fn index_stale_respects_config_on_sqlite() {
    let mut env = TestEnv::new();
    let root = tree(&env);

    // Populate a separate sqlite ledger named by `--config`; leave the default
    // `index.db` beside `rmuxai.db` absent.
    let alt_dir = env.dir.path().join("alt");
    std::fs::create_dir_all(&alt_dir).unwrap();
    let alt_db = alt_dir.join("custom-index.db");
    let ix = agent_index::Index::open(&alt_db).unwrap();
    agent_index::roots::add_root(&ix, &root, "full").unwrap();
    drop(ix);

    let cfg_path = env.dir.path().join("index.toml");
    let alt_db_toml = serde_json::to_string(&alt_db.to_string_lossy()).unwrap();
    std::fs::write(
        &cfg_path,
        format!("[store]\nkind = \"sqlite\"\n\n[ledger]\npath = {alt_db_toml}\n"),
    )
    .unwrap();
    let cfg_str = cfg_path.to_str().unwrap();

    must(&mut env, &["index", "crawl", "--config", cfg_str]);
    let out = must(
        &mut env,
        &[
            "index",
            "stale",
            "--config",
            cfg_str,
            "--project",
            "alpha",
            "--json",
        ],
    );
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(
        v["counts"]["seed"].as_u64().unwrap_or(0) > 0,
        "expected seed freshness counts from configured ledger, got: {out}"
    );
    assert!(
        !env.dir.path().join("index.db").exists(),
        "stale --config must not open or create the default index.db"
    );
}

/// The work corpus from the task store: every report (an imported one keeps
/// its legacy record in its text), closed tasks only, human notes only
/// (no transitions or claims), the task → report link as a note edge; read
/// by id, an item out of the corpus gives nothing.
#[test]
fn index_work_corpus_reads_reports_closed_tasks_and_human_notes() {
    let env = TestEnv::new();
    let store = env.store();

    // 1. An imported report keeps its legacy record in its text.
    let mut meta = std::collections::BTreeMap::new();
    meta.insert("legacy_uid".into(), serde_json::json!("hub-ab12cd34ef56"));
    meta.insert("friction_kind".into(), serde_json::json!("error"));
    meta.insert("cwd".into(), serde_json::json!("/home/user/alpha"));
    let cmd_json = serde_json::to_string(&agent_store::AttachedCommand {
        args: vec!["wait".into(), "x".into()],
        exit_code: 1,
        error: "timeout waiting for idle".into(),
        at: agent_store::Time::now(),
    })
    .unwrap();
    let imported = store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "legacy wait timeout".into(),
                body: "detail text".into(),
                source: "rmuxai".into(),
                created_by: "lead@hub".into(),
                kind: "report".into(),
                origin_host: "hub".into(),
                error_signature: cmd_json,
                ..Default::default()
            },
        )
        .unwrap();
    store
        .mutate_task_item(&imported.id, None, |c| {
            c.item.state = "done".into();
            c.item.outcome = "note".into();
            c.item.resolution = "fixed in abc1234".into();
            Ok(())
        })
        .unwrap();
    store
        .add_task_note(
            &imported.id,
            None,
            &agent_store::task_items::NewTaskNote {
                kind: "import".into(),
                author: "lead@hub".into(),
                body: "imported".into(),
                meta,
            },
        )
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

    // 4. A done task that resolves the v3 report, with a human note, a
    //    transition and a claim.
    let done = store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "make the wombat flag work".into(),
                body: "See `src/deliver.rs`.".into(),
                source: "rmuxai".into(),
                created_by: "lead@hub".into(),
                kind: "task".into(),
                resolves: vec!["hub-t2".into()],
                ..Default::default()
            },
        )
        .unwrap();
    for (kind, body) in [
        ("note", "the flag was read before the config"),
        ("transition", "open -> active"),
        ("claim", "claimed by worker@hub"),
    ] {
        store
            .add_task_note(
                &done.id,
                None,
                &agent_store::task_items::NewTaskNote {
                    kind: kind.into(),
                    author: "worker@hub".into(),
                    body: body.into(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    store
        .mutate_task_item(&done.id, None, |c| {
            c.item.state = "done".into();
            c.item.outcome = "commit".into();
            c.item.resolution = "deliver reads the flag after the config".into();
            c.item.landed_rev = "0123456789abcdef".into();
            Ok(())
        })
        .unwrap();

    let projects = vec![("alpha".to_string(), "/home/user/alpha".to_string())];
    let notes = super::work_notes_from_store(store, &projects, None).unwrap();
    let ids: Vec<&str> = notes.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(ids.len(), 3, "{ids:?}");
    assert!(!ids.contains(&"work:hub-t3"), "an open task is left out: {ids:?}");

    let legacy = notes.iter().find(|n| n.id == "work:hub-t1").expect("the imported report");
    assert_eq!((legacy.corpus.as_str(), legacy.kind.as_str()), ("work", "report"));
    assert_eq!(legacy.project, "alpha", "from the import note's cwd");
    assert!(legacy.title.starts_with("[DONE:note] hub-t1 (rmuxai): "), "{}", legacy.title);
    assert!(legacy.body.contains("timeout waiting for idle"), "{}", legacy.body);
    assert!(legacy.seed.ends_with("Fix: fixed in abc1234"), "{}", legacy.seed);

    let fresh = notes.iter().find(|n| n.id == "work:hub-t2").expect("the v3 report");
    // Closed by the store when the task that resolves it was done.
    assert!(fresh.title.starts_with("[DONE:"), "{}", fresh.title);
    assert!(fresh.body.contains("repro steps") && fresh.body.contains("raw error text"));
    assert!(!fresh.body.contains("Kind: bug"), "the kind header is left out: {}", fresh.body);

    let task = notes.iter().find(|n| n.id == format!("work:{}", done.id)).expect("the done task");
    assert_eq!(
        task.seed,
        "Problem: make the wombat flag work. See `src/deliver.rs`. Fix: deliver reads the flag after the config (0123456789ab)"
    );
    assert!(task.body.contains("the flag was read before the config"), "{}", task.body);
    assert!(
        !task.body.contains("open -> active") && !task.body.contains("claimed by"),
        "human notes only: {}",
        task.body
    );
    let edge = (
        format!("work:{}", done.id),
        "work:hub-t2".to_string(),
        "resolves".to_string(),
    );
    assert_eq!(task.note_edges, std::slice::from_ref(&edge));
    assert_eq!(fresh.note_edges, [edge]);

    // By id: an open task gives nothing; a report gives its note.
    let by_id = |ids: &[&str]| -> Vec<String> {
        let ids: Vec<String> = ids.iter().map(|s| s.to_string()).collect();
        super::work_notes_from_store(store, &projects, Some(&ids))
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect()
    };
    assert!(by_id(&["hub-t3"]).is_empty());
    assert_eq!(by_id(&["hub-t2", "hub-t9"]), ["work:hub-t2"]);
}

/// On a leaf host, a hub error during the index's work read logs the
/// failure and keeps every row the corpus has (`work`, and `friction` ones
/// from before S2), so it is never wiped; when the hub is reachable, the
/// leaf's notes (one list, no notes read) have the hub's ids, titles and
/// seeds.
#[test]
fn leaf_index_sync_keeps_work_corpus_on_hub_error_and_matches_hub_doc_ids() {
    // 1. Unreachable hub -> `collect_leaf_work_notes` logs error and emits `keep: true`.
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
            ..Default::default()
        },
    )
    .unwrap();
    let projects = vec![("alpha".to_string(), "/home/user/alpha".to_string())];
    let kept = super::collect_leaf_work_notes(&leaf.ctx, &projects, || {
        Ok(vec![
            "friction:hub-ab12cd34ef56".to_string(),
            "work:hub-t2".to_string(),
        ])
    })
    .unwrap();
    assert_eq!(kept.len(), 2);
    assert!(kept.iter().all(|n| n.keep));
    let kept_ids: Vec<&str> = kept.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(kept_ids, ["friction:hub-ab12cd34ef56", "work:hub-t2"]);
    let err_log = leaf.take_err();
    assert!(
        err_log.contains("keeping the work corpus as it is"),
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
    meta.insert("cwd".into(), serde_json::json!("/home/user/alpha"));
    meta.insert("accept_note".into(), serde_json::json!("investigating"));
    let imported = hub_store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "legacy wait timeout".into(),
                body: "Kind: error\n\ndetail text".into(),
                source: "rmuxai".into(),
                created_by: "lead@hub".into(),
                kind: "report".into(),
                origin_host: "hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    hub_store
        .mutate_task_item(&imported.id, None, |c| {
            c.item.state = "done".into();
            c.item.outcome = "note".into();
            c.item.resolution = "fixed in abc1234".into();
            Ok(())
        })
        .unwrap();
    hub_store
        .add_task_note(
            &imported.id,
            None,
            &agent_store::task_items::NewTaskNote {
                kind: "import".into(),
                author: "lead@hub".into(),
                body: "imported".into(),
                meta,
            },
        )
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
            ..Default::default()
        },
    )
    .unwrap();
    let leaf_bus_cl = leaf_bus.clone();
    leaf_env
        .ctx
        .set_bus_connect(move || agent_bus::connect_local(&leaf_bus_cl, "laptop-2"));

    let hub_notes = super::work_notes_from_store(&hub_store, &projects, None).unwrap();
    let leaf_notes = super::remote_work_notes(&leaf_env.ctx, &projects, None).unwrap();

    let by_id = |notes: &[agent_index::pg::sync::SideNote]| -> std::collections::BTreeMap<String, (String, String, String)> {
        notes
            .iter()
            .map(|n| {
                (
                    n.id.clone(),
                    (n.title.clone(), n.seed.clone(), n.status.clone()),
                )
            })
            .collect()
    };
    let h_map = by_id(&hub_notes);
    let l_map = by_id(&leaf_notes);
    assert_eq!(h_map.keys().collect::<Vec<_>>(), ["work:hub-t1", "work:hub-t2"]);
    assert_eq!(l_map, h_map, "the leaf's notes read as the hub's");
    // By id over the bus: one show each, an id the hub doesn't have gives none.
    let ids = vec!["hub-t2".to_string(), "hub-t99".to_string()];
    let one = super::remote_work_notes(&leaf_env.ctx, &projects, Some(&ids)).unwrap();
    assert_eq!(by_id(&one).keys().collect::<Vec<_>>(), ["work:hub-t2"]);
    assert_eq!(by_id(&one)["work:hub-t2"], h_map["work:hub-t2"]);
}

/// The work corpus's source is read without opening the agent's store for
/// writing: a leaf with no store file reads the hub's (and makes no file);
/// a store file holding items is opened read only; one holding none (and
/// not the task store) means the hub's.
#[test]
fn work_source_never_opens_the_store_for_writing() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::cli::testenv::test_config(dir.path());
    let fresh_ctx = || {
        let ctx = super::Ctx::new(Box::new(Vec::<u8>::new()), Box::new(Vec::<u8>::new()));
        ctx.set_cfg(cfg.clone());
        ctx
    };
    let index_cfg = agent_index::config::Config::default();
    let db = std::path::PathBuf::from(&cfg.database_path);

    // No store file: the hub's, and still no file.
    let ctx = fresh_ctx();
    let src = super::work_source(&ctx, &index_cfg).unwrap();
    assert!(matches!(src, Some(super::WorkSource::Hub)));
    assert!(!db.exists(), "work_source made a store file");
    assert!(ctx.opened_store().is_none());

    // A store with no items: the hub's.
    drop(agent_store::Store::open(&cfg.database_path).unwrap());
    let ctx = fresh_ctx();
    assert!(matches!(
        super::work_source(&ctx, &index_cfg).unwrap(),
        Some(super::WorkSource::Hub)
    ));

    // A store holding an item: opened read only, not through ctx.store().
    let store = agent_store::Store::open(&cfg.database_path).unwrap();
    store
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "a report".into(),
                kind: "report".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    drop(store);
    let ctx = fresh_ctx();
    let src = super::work_source(&ctx, &index_cfg).unwrap();
    assert!(matches!(src, Some(super::WorkSource::Opened(_))));
    assert!(ctx.opened_store().is_none(), "the agent's store wasn't opened");
}

/// An upsert by id: the ids as asked plus each note's own id (a short id
/// or a legacy ref reads as the full one), each once; two notes for one
/// item written once.
#[test]
fn work_upsert_ids_add_note_ids_and_drop_duplicates() {
    let note = |id: &str, title: &str| agent_index::pg::sync::SideNote {
        id: id.into(),
        corpus: "work".into(),
        title: title.into(),
        ..Default::default()
    };
    let asked = vec![
        "t42".to_string(),
        "friction:hub#12".to_string(),
        "hub-t12".to_string(),
    ];
    let notes = vec![
        note("work:hub-t42", "first"),
        note("work:hub-t12", "by its legacy ref"),
        note("work:hub-t12", "by its id"),
    ];
    let (notes, ids) = super::work_upsert_ids(notes, &asked);
    let titles: Vec<(&str, &str)> = notes
        .iter()
        .map(|n| (n.id.as_str(), n.title.as_str()))
        .collect();
    assert_eq!(
        titles,
        [("work:hub-t42", "first"), ("work:hub-t12", "by its id")]
    );
    assert_eq!(
        ids,
        [
            "work:friction:hub#12",
            "work:hub-t12",
            "work:hub-t42",
            "work:t42"
        ]
    );
}

/// Separate test tree for `index brief` tests so their query-log entries never
/// collide with `index_root_crawl_search_show_tree`'s `place_words` assertion.
fn brief_tree(env: &TestEnv) -> PathBuf {
    let root = std::fs::canonicalize(env.dir.path())
        .unwrap()
        .join("brief-dev");
    let alpha = root.join("alpha");
    std::fs::create_dir_all(&alpha).unwrap();
    git(&alpha, &["init", "-q", "-b", "main"]);
    write(
        &alpha,
        "README.md",
        "# Alpha\n\nAlpha builds the brief anchor.\n",
    );
    write(
        &alpha,
        "src/anchor.rs",
        "//! Brief anchor helpers.\n\n/// Renders the brief anchor.\npub fn render_brief_anchor() {}\n",
    );
    git(&alpha, &["add", "-A"]);
    git(&alpha, &["commit", "-q", "-m", "first"]);
    write(
        &root.join("beta"),
        "notes.md",
        "# Beta\n\nPlain notes, no git.\n",
    );
    root
}

#[test]
fn index_brief_sqlite_notice_quiet_and_offline_fallback_behavior() {
    let mut env = TestEnv::new();
    env.no_bus();

    // 1. No local index and no bus: routes to remote (like search) without
    //    creating an empty index.db.
    let err = fails(&mut env, &["index", "brief", "brief anchor"]);
    assert!(err.contains("nothing is indexed on this host"), "{err}");
    assert!(
        !env.dir.path().join("index.db").exists(),
        "brief with no local index must not create index.db"
    );

    // 2. Explicit remote --host without bus, and --under rejection.
    let err = fails(&mut env, &["index", "brief", "brief anchor", "--host", "hub"]);
    assert!(
        err.contains("asking hub's index needs the agent bus"),
        "{err}"
    );
    let err = fails(
        &mut env,
        &[
            "index",
            "brief",
            "brief anchor",
            "--host",
            "hub",
            "--under",
            "/tmp",
        ],
    );
    assert!(err.contains("--under"), "{err}");

    // 3. Populate local SQLite with alpha and beta.
    let root = brief_tree(&env);
    must(&mut env, &["index", "root", "add", root.to_str().unwrap()]);
    must(&mut env, &["index", "crawl"]);

    // Local SQLite hit emits a single stderr notice naming projects & --host <hub>.
    let _ = env.take_err();
    let out = must(
        &mut env,
        &["index", "brief", "render_brief_anchor", "--no-lsp", "--no-git"],
    );
    let err_out = env.take_err();
    assert!(out.contains("Brief: \"render_brief_anchor\""), "{out}");
    assert!(!out.contains("Host:"), "{out}");
    assert!(
        err_out.contains(
            "Local SQLite index covers 2 projects (alpha, beta); use --host <hub> to query fleet repos."
        ),
        "expected local sqlite notice on stderr, got: {err_out:?}"
    );

    // --quiet suppresses the notice.
    let out_q = must(
        &mut env,
        &[
            "index",
            "brief",
            "render_brief_anchor",
            "--no-lsp",
            "--no-git",
            "--quiet",
        ],
    );
    let err_q = env.take_err();
    assert!(out_q.contains("Brief: \"render_brief_anchor\""), "{out_q}");
    assert!(
        !err_q.contains("Local SQLite index covers"),
        "expected --quiet to suppress notice, got: {err_q:?}"
    );

    // --json omits source_host locally while still writing the notice to stderr.
    let out_json = must(
        &mut env,
        &[
            "index",
            "brief",
            "render_brief_anchor",
            "--no-lsp",
            "--no-git",
            "--json",
        ],
    );
    let err_json = env.take_err();
    let v: serde_json::Value = serde_json::from_str(&out_json).unwrap();
    assert!(v.get("source_host").is_none(), "{v}");
    assert!(
        err_json.contains("Local SQLite index covers 2 projects"),
        "{err_json:?}"
    );

    // Missing --project with no bus keeps local empty behavior (no error, no notice).
    let out_missing = must(
        &mut env,
        &[
            "index",
            "brief",
            "render_brief_anchor",
            "--project",
            "nope",
            "--no-lsp",
            "--no-git",
        ],
    );
    let err_missing = env.take_err();
    assert!(out_missing.contains("No strong matches"), "{out_missing}");
    assert!(
        !err_missing.contains("Local SQLite index covers"),
        "{err_missing:?}"
    );

    // 0 local hits with no bus keeps local empty behavior (no error, no notice).
    let out_empty = must(
        &mut env,
        &["index", "brief", "qqzzx_brief", "--no-lsp", "--no-git"],
    );
    let err_empty = env.take_err();
    assert!(out_empty.contains("No strong matches"), "{out_empty}");
    assert!(
        !err_empty.contains("Local SQLite index covers"),
        "{err_empty:?}"
    );
}

/// Minimal `agent_bus::Handler` answering `OP_INDEX` for end-to-end remote brief tests.
struct BriefIndexStub(
    Box<dyn Fn(serde_json::Value) -> anyhow::Result<serde_json::Value> + Send + Sync>,
);

impl agent_bus::Handler for BriefIndexStub {
    fn status(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused")
    }
    fn capture(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused")
    }
    fn send(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<agent_bus::SendResponse> {
        anyhow::bail!("unused")
    }
    fn respond(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::RespondResponse> {
        anyhow::bail!("unused")
    }
    fn deliver(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused")
    }
    fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn spawn(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
    }
    fn resume(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused")
    }
    fn index(
        &self,
        _: &agent_bus::Context,
        req: serde_json::Value,
    ) -> anyhow::Result<serde_json::Value> {
        (self.0)(req)
    }
}

#[test]
fn index_brief_remote_bus_fallback_and_explicit_host() {
    let mut env = TestEnv::new();
    let stub = std::sync::Arc::new(BriefIndexStub(Box::new(|req| {
        let ask: agent_index::remote::Ask = serde_json::from_value(req)?;
        let mut res = agent_index::remote::empty_result(&ask.query);
        let proj = if ask.project.is_empty() {
            "gamma".to_string()
        } else {
            ask.project.clone()
        };
        res.candidates = 1;
        res.groups = Some(vec![agent_index::query::Group {
            corpus: "code".into(),
            hits: vec![agent_index::query::Hit {
                rank: 1,
                id: format!("{proj}:src/remote_mod.rs"),
                corpus: "code".into(),
                kind: "file".into(),
                project: proj.clone(),
                path: format!("/srv/dev/{proj}/src/remote_mod.rs"),
                snippet: format!("pub fn matched_{}() {{}}", ask.query.replace(' ', "_")),
                snippet_start: 10,
                snippet_end: 12,
                rerank: Some(0.91),
                ..Default::default()
            }],
            candidates: 1,
            budget: 500,
            note: None,
        }]);
        Ok(serde_json::to_value(agent_index::remote::Answer {
            indexed: true,
            result: Some(res),
            limit: 10,
            ..Default::default()
        })?)
    })));
    crate::require_bus!(env.serve_handler("h1", stub, agent_bus::DEFAULT_REMOTE_OPS));

    // Advertise h1 as serving index and wait for the CLI connection to see it.
    let key = agent_bus::subject_serves("h1", agent_bus::OP_INDEX);
    let asker = env.ctx.bus_connect().expect("CLI bus");
    let mut seen = asker.follow_alive(&key).unwrap();
    let _token = env
        .bus()
        .expect("test bus")
        .conn
        .declare_alive(&key)
        .unwrap();
    loop {
        let msg = seen
            .next_msg(std::time::Duration::from_secs(15))
            .expect("serves token");
        if !msg.is_delete() && msg.subject == key {
            break;
        }
    }

    // 1. No local index -> auto-routes to h1 over the bus and sets Host: h1.
    let out = must(&mut env, &["index", "brief", "remote_topic", "--no-git"]);
    assert!(out.contains("Host: h1\n"), "{out}");
    assert!(out.contains("slice://gamma/src/remote_mod.rs:L10-L12"), "{out}");

    let out_json = must(
        &mut env,
        &["index", "brief", "remote_topic", "--no-git", "--json"],
    );
    let v: serde_json::Value = serde_json::from_str(&out_json).unwrap();
    assert_eq!(v["source_host"], "h1", "{v}");

    // 2. Add local SQLite index (alpha, beta).
    let root = brief_tree(&env);
    must(&mut env, &["index", "root", "add", root.to_str().unwrap()]);
    must(&mut env, &["index", "crawl"]);

    // 2a. Missing --project gamma falls back to h1 over the bus.
    let _ = env.take_err();
    let out_proj = must(
        &mut env,
        &[
            "index",
            "brief",
            "remote_topic",
            "--project",
            "gamma",
            "--no-git",
        ],
    );
    let err_proj = env.take_err();
    assert!(out_proj.contains("Host: h1\n"), "{out_proj}");
    assert!(
        !err_proj.contains("Local SQLite index covers"),
        "{err_proj:?}"
    );

    // 2b. 0 local hits falls back to h1 over the bus.
    let out_zero = must(&mut env, &["index", "brief", "only_on_hub", "--no-git"]);
    let err_zero = env.take_err();
    assert!(out_zero.contains("Host: h1\n"), "{out_zero}");
    assert!(
        !err_zero.contains("Local SQLite index covers"),
        "{err_zero:?}"
    );

    // 2c. Explicit --host h1 bypasses local SQLite even when local has hits.
    let out_host = must(
        &mut env,
        &[
            "index",
            "brief",
            "render_brief_anchor",
            "--host",
            "h1",
            "--no-git",
        ],
    );
    assert!(out_host.contains("Host: h1\n"), "{out_host}");
    assert!(
        out_host.contains("matched_render_brief_anchor"),
        "expected remote hit from h1, got: {out_host}"
    );

    asker.close();
}
