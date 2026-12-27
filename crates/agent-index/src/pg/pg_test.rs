//! Tests of the Postgres store. The pure parts (chunking, terms, the card)
//! always run; the rest run against a throwaway schema in the database
//! `AGENT_INDEX_PG` names, dropped afterwards, and are skipped (passing)
//! when it isn't set.

use std::path::Path;

use super::sync::{camel_terms, chunk_text, path_terms};
use super::{Pg, check_schema};
use crate::crawl::{CrawlOptions, crawl};
use crate::db::Index;
use crate::query::SearchOptions;

#[test]
fn chunks_by_heading_and_window() {
    let cfg = crate::config::Chunks::default();
    let md = "intro\n# One\na\n```\n# not a heading\n```\n## Two\nb\n";
    let c = chunk_text(md, true, &cfg);
    let heads: Vec<&str> = c.iter().map(|c| c.heading.as_str()).collect();
    assert_eq!(heads, vec!["", "One", "Two"]);
    assert_eq!((c[1].line_start, c[1].line_end), (2, 6));
    let code: String = (0..1000).map(|i| format!("line {i}\n")).collect();
    let c = chunk_text(&code, false, &cfg);
    assert_eq!(c.len(), 3);
    assert_eq!((c[0].line_start, c[0].line_end), (1, 400));
    assert_eq!(c[2].line_end, 1000);
    // A long line is cut, never one chunk past the cap.
    let long = "x".repeat(100_000);
    let c = chunk_text(&long, false, &cfg);
    assert!(c.iter().all(|c| c.text.len() <= cfg.max_bytes));
    assert_eq!(c.iter().map(|c| c.text.len()).sum::<usize>(), 100_000);
    // The cut is the configuration's.
    let small = crate::config::Chunks {
        max_lines: 100,
        ..cfg.clone()
    };
    assert_eq!(chunk_text(&code, false, &small).len(), 10);
}

#[test]
fn terms_split_identifiers() {
    assert_eq!(
        camel_terms("let x = gatherGlobal(HTTPServer); snake_case"),
        "gather global http server"
    );
    let p = path_terms("rs/crates/agent-index/src/WallLayout.rs");
    for w in [
        "rs",
        "crates",
        "agent",
        "index",
        "walllayout",
        "wall",
        "layout",
    ] {
        assert!(p.split(' ').any(|t| t == w), "{w} in {p}");
    }
    assert!(check_schema("idx_test_1").is_ok());
    assert!(check_schema("Idx; drop").is_err());
}

/// A throwaway schema, dropped when the test ends.
struct Throwaway(Pg);

impl Drop for Throwaway {
    fn drop(&mut self) {
        let _ = self.0.drop_schema();
    }
}

fn throwaway(tag: &str) -> Option<Throwaway> {
    let (url, _) = Pg::from_env()?;
    let schema = format!(
        "idx_test_{tag}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0)
    );
    Some(Throwaway(Pg::connect(&url, &schema).expect("connect")))
}

fn write(dir: &Path, rel: &str, text: &str) {
    let p = dir.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, text).unwrap();
}

/// A small tree: two projects, one depending on the other.
fn fixture() -> (tempfile::TempDir, Index) {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("dev");
    write(
        &root,
        "alpha/Cargo.toml",
        "[package]\nname = \"alpha\"\ndescription = \"The alpha tool\"\n\n[dependencies]\nbeta = { path = \"../beta\" }\n",
    );
    write(
        &root,
        "alpha/README.md",
        "# Alpha\n\nAlpha delivers held messages to busy agents.\n\n## Word wall\n\nThe word wall lays glyphs out.\n",
    );
    write(
        &root,
        "alpha/src/lib.rs",
        "//! The alpha library.\n\n/// Delivers a held message.\npub fn deliver_held() {}\n\npub struct WallLayout;\n\nfn gatherGlobal() { let renderGlyphs = 1; }\n",
    );
    write(
        &root,
        "alpha/src/deliver.rs",
        "//! Held-message delivery.\npub fn wake() { deliver_held(); }\n",
    );
    write(
        &root,
        "beta/Cargo.toml",
        "[package]\nname = \"beta\"\ndescription = \"Beta parses configs\"\n",
    );
    write(
        &root,
        "beta/src/lib.rs",
        "//! Beta.\npub fn parse_config() {}\n// zebraword appears here only\n",
    );
    write(
        &root,
        "beta/docs/GUIDE.md",
        "# Guide\n\nSee `src/lib.rs` for parse_config.\n",
    );
    let mut ix = Index::open(&t.path().join("index.db")).unwrap();
    crate::roots::add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    (t, ix)
}

/// Every row the sync writes, as text, to compare two syncs.
fn dump(pg: &Pg) -> Vec<String> {
    let mut out = Vec::new();
    for (table, cols, order) in [
        (
            "entities",
            "id, kind, project, parent, rel, name, path, file_kind, size, lines, line, content_key, title, importance::text, seed, summary, why, terms, labels_text, symbols, tsv::text, tri, embed::text, text_key, chunk_key, sync_key",
            "id",
        ),
        (
            "chunks",
            "entity_id, ord, line_start, line_end, heading, text, terms, tsv_en::text, tsv_simple::text",
            "entity_id, ord",
        ),
        (
            "labels",
            "entity_id, label, norm, compact, kind, origin, weight::text, evidence",
            "entity_id, label, kind",
        ),
        (
            "edges",
            "src, dst, kind, weight::text, origin, evidence",
            "src, dst, kind",
        ),
        ("aliases", "old_id, new_id", "old_id"),
        ("dangling", "doc, ref, line", "doc, ref"),
        (
            "projects",
            "name, path, depth, is_git::text, crawled_depth",
            "name",
        ),
        ("roots", "id, path, depth", "id"),
        ("embed_queue", "entity_id, text_key", "entity_id"),
    ] {
        for r in pg
            .query(
                &format!("SELECT concat_ws(' | ', {cols}) FROM {table} ORDER BY {order}"),
                &[],
            )
            .unwrap()
        {
            out.push(format!("{table}: {}", r.get::<_, String>(0)));
        }
    }
    out
}

#[test]
fn sync_incremental_equals_rebuild() {
    let Some(t) = throwaway("sync") else { return };
    let pg = &t.0;
    let (dir, mut ix) = fixture();
    let r = super::sync::sync(&ix.conn, pg, false).unwrap();
    assert!(r.written > 10, "{r:?}");
    assert!(r.chunks > 0 && r.queued > 0, "{r:?}");
    // A second sync with nothing changed writes nothing.
    let r = super::sync::sync(&ix.conn, pg, false).unwrap();
    assert_eq!((r.written, r.deleted, r.chunks), (0, 0, 0), "{r:?}");
    assert!(!r.edges_replaced && r.tables_replaced.is_empty(), "{r:?}");
    // Change a file, remove one, rename one; crawl and sync incrementally.
    let root = dir.path().join("dev");
    write(
        &root,
        "alpha/src/lib.rs",
        "//! The alpha library, changed.\npub fn deliver_held() {}\npub fn quorumSense() {}\n",
    );
    std::fs::remove_file(root.join("beta/docs/GUIDE.md")).unwrap();
    std::fs::rename(
        root.join("alpha/src/deliver.rs"),
        root.join("alpha/src/delivery.rs"),
    )
    .unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    let r = super::sync::sync(&ix.conn, pg, false).unwrap();
    assert!(r.written > 0 && r.deleted > 0, "{r:?}");
    let incremental = dump(pg);
    assert!(incremental.iter().any(|l| l.contains("quorumsense")));
    assert!(
        !incremental
            .iter()
            .any(|l| l.starts_with("entities: beta:docs/GUIDE.md"))
    );
    // A rebuild from scratch gives the same rows.
    super::sync::sync(&ix.conn, pg, true).unwrap();
    let rebuilt = dump(pg);
    let a: std::collections::BTreeSet<_> = incremental.iter().collect();
    let b: std::collections::BTreeSet<_> = rebuilt.iter().collect();
    let only_inc: Vec<_> = a.difference(&b).collect();
    let only_reb: Vec<_> = b.difference(&a).collect();
    assert!(
        only_inc.is_empty() && only_reb.is_empty(),
        "incremental only: {only_inc:#?}\nrebuild only: {only_reb:#?}"
    );
}

fn opts(q: &str) -> SearchOptions {
    SearchOptions {
        query: q.to_string(),
        limit: 10,
        ..Default::default()
    }
}

#[test]
fn search_show_tree_related() {
    let Some(t) = throwaway("search") else { return };
    let pg = &t.0;
    let (dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    // An identifier's definition first.
    let r =
        super::search::search(pg, &opts("parse_config"), None, Default::default(), None).unwrap();
    assert_eq!(
        r.hits[0].id, "beta:src/lib.rs#parse_config",
        "{:#?}",
        r.hits
    );
    // A camelCase name by its words (terms split it).
    let r =
        super::search::search(pg, &opts("wall layout"), None, Default::default(), None).unwrap();
    assert!(
        r.hits
            .iter()
            .take(3)
            .any(|h| h.id.contains("WallLayout") || h.id.contains("word-wall")),
        "{:#?}",
        r.hits
    );
    // Words only in a file's body: the full-text list over chunks.
    let r = super::search::search(pg, &opts("zebraword"), None, Default::default(), None).unwrap();
    assert_eq!(r.hits[0].id, "beta:src/lib.rs", "{:#?}", r.hits);
    assert!(
        r.hits[0]
            .explain
            .iter()
            .any(|e| e.contains("full text") || e.contains("files holding"))
    );
    // A camelCase identifier inside a body, by its words.
    let r =
        super::search::search(pg, &opts("render glyphs"), None, Default::default(), None).unwrap();
    assert!(
        r.hits.iter().any(|h| h.id == "alpha:src/lib.rs"),
        "{:#?}",
        r.hits
    );
    // A typo, by trigrams.
    let r = super::search::search(pg, &opts("delivr"), None, Default::default(), None).unwrap();
    assert!(
        r.hits.iter().any(|h| h.id.starts_with("alpha:src/deliver")),
        "{:#?}",
        r.hits
    );
    assert_eq!(r.absent, vec!["delivr".to_string()]);
    // A label (the package name, the README title) pins its entity.
    let r = super::search::search(pg, &opts("Alpha"), None, Default::default(), None).unwrap();
    assert!(
        r.mapping.iter().any(|m| m.entity == "alpha" && m.exact),
        "{r:#?}"
    );
    assert_eq!(r.hits[0].id, "alpha");
    // --kind file maps a symbol to its file; --project and --under filter.
    let mut o = opts("deliver held");
    o.kind = "file".into();
    let r = super::search::search(pg, &o, None, Default::default(), None).unwrap();
    assert!(r.hits.iter().all(|h| h.kind == "file"), "{:#?}", r.hits);
    let mut o = opts("parse config");
    o.project = "alpha".into();
    let r = super::search::search(pg, &o, None, Default::default(), None).unwrap();
    assert!(r.hits.iter().all(|h| h.project == "alpha"));
    // The caller's project first, and its dependency next.
    let mut o = opts("lib");
    o.caller_project = "alpha".into();
    let r = super::search::search(pg, &o, None, Default::default(), None).unwrap();
    assert_eq!(r.hits[0].project, "alpha", "{:#?}", r.hits);
    assert!(
        r.hits
            .iter()
            .flat_map(|h| &h.explain)
            .any(|e| e.contains("own project"))
    );

    // show, tree, related.
    let cwd = dir.path().join("dev/alpha");
    let res = super::view::resolve(pg, "src/lib.rs", &cwd).unwrap();
    assert_eq!(res.id, "alpha:src/lib.rs");
    let s = super::view::show(pg, res).unwrap();
    assert_eq!(
        s.breadcrumb
            .iter()
            .map(|b| b.id.as_str())
            .collect::<Vec<_>>(),
        vec!["@dev", "alpha", "alpha:src"]
    );
    assert!(s.symbols.iter().any(|b| b.name == "deliver_held"));
    let v1 = crate::view::show(
        &ix.conn,
        crate::view::resolve(&ix.conn, "src/lib.rs", &cwd).unwrap(),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&s).unwrap(),
        serde_json::to_value(&v1).unwrap()
    );
    let tr = super::view::tree(pg, "alpha", 3, 0).unwrap();
    let v1t = crate::view::tree(&ix.conn, "alpha", 3, 0).unwrap();
    assert_eq!(
        crate::view::render_tree(&tr),
        crate::view::render_tree(&v1t)
    );
    let tr = super::view::tree(pg, "", 2, 0).unwrap();
    let v1t = crate::view::tree(&ix.conn, "", 2, 0).unwrap();
    assert_eq!(
        crate::view::render_tree(&tr),
        crate::view::render_tree(&v1t)
    );
    let rel = super::view::related(pg, "alpha").unwrap();
    let v1r = crate::view::related(&ix.conn, "alpha").unwrap();
    assert_eq!(
        serde_json::to_value(&rel).unwrap(),
        serde_json::to_value(&v1r).unwrap()
    );
    assert!(rel.groups.contains_key("depends on"), "{rel:#?}");

    // stale: v1's answer from the same rows...
    let st = super::view::stale(pg, "", 50).unwrap();
    let v1s = crate::view::stale(&ix.conn, "", 50).unwrap();
    assert_eq!(
        serde_json::to_value(&st).unwrap(),
        serde_json::to_value(&v1s).unwrap()
    );
    // ...and the summaries a batch writes to the store alone (friction #70):
    // one written against the file as it is reads fresh, one against an
    // older key stale, and that one is listed.
    pg.execute(
        "UPDATE entities SET summary = 'The alpha library.', summary_writer = 'model:test',
                summary_key = content_key WHERE id = 'alpha:src/lib.rs'",
        &[],
    )
    .unwrap();
    pg.execute(
        "UPDATE entities SET summary = 'Delivery.', summary_writer = 'model:test',
                summary_key = 'an older key' WHERE id = 'alpha:src/deliver.rs'",
        &[],
    )
    .unwrap();
    let st = super::view::stale(pg, "alpha", 50).unwrap();
    let v1a = crate::view::stale(&ix.conn, "alpha", 50).unwrap();
    assert_eq!(st.counts.get("fresh"), Some(&1), "{:?}", st.counts);
    assert_eq!(
        st.counts.get("stale").copied().unwrap_or(0),
        v1a.counts.get("stale").copied().unwrap_or(0) + 1,
        "{:?}",
        st.counts
    );
    assert!(
        st.entities
            .iter()
            .any(|b| b.id == "alpha:src/deliver.rs" && b.freshness == "stale"),
        "{:#?}",
        st.entities
    );
    assert!(
        !st.entities.iter().any(|b| b.id == "alpha:src/lib.rs"),
        "{:#?}",
        st.entities
    );
}

/// A search's results without its timings, to compare two runs.
fn results(pg: &Pg, o: &SearchOptions) -> serde_json::Value {
    let mut v =
        serde_json::to_value(super::search::search(pg, o, None, Default::default(), None).unwrap())
            .unwrap();
    v.as_object_mut().unwrap().remove("ms");
    v
}

/// The configuration file moves values out of the code without moving
/// results: a file holding every default searches as no file does, and a
/// changed value changes both the fingerprint and the results.
#[test]
fn config_defaults_search_the_same() {
    let Some(t) = throwaway("config") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();
    let full = crate::config::Config::parse(&crate::config::Config::default().to_toml()).unwrap();
    let pg_file = Pg::connect_with(&url, &pg.schema, full).unwrap();
    let queries = [
        "parse_config",
        "wall layout",
        "zebraword",
        "delivr",
        "Alpha",
        "deliver held",
    ];
    for q in queries {
        for caller in ["", "alpha"] {
            for kind in ["", "file"] {
                let o = SearchOptions {
                    caller_project: caller.into(),
                    kind: kind.into(),
                    ..opts(q)
                };
                assert_eq!(
                    results(pg, &o),
                    results(&pg_file, &o),
                    "{q} from {caller:?} --kind {kind:?}"
                );
            }
        }
    }
    // One file per result: a different list, and a different fingerprint.
    let one = crate::config::Config::parse("[search]\nper_file = 1\n").unwrap();
    let pg_one = Pg::connect_with(&url, &pg.schema, one).unwrap();
    let o = opts("deliver held");
    let (a, b) = (results(pg, &o), results(&pg_one, &o));
    assert_ne!(a["config"], b["config"]);
    let files = |v: &serde_json::Value| -> Vec<String> {
        v["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| crate::model::file_of(h["id"].as_str().unwrap()).to_string())
            .collect()
    };
    let fb = files(&b);
    let mut dedup = fb.clone();
    dedup.dedup();
    assert_eq!(fb, dedup, "one result a file: {b:#}");
    assert!(files(&a).len() > fb.len(), "{a:#}");
}

/// An archived project's results come after every other project's, each
/// marked; a search that names it (in the query, or by --project) ranks it
/// as usual.
#[test]
fn archived_projects_rank_last() {
    let Some(t) = throwaway("archived") else {
        return;
    };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();
    let cfg = crate::config::Config::parse("[search]\narchived = [\"beta\"]\n").unwrap();
    let pg_arch = Pg::connect_with(&url, &pg.schema, cfg).unwrap();
    let search = |pg: &Pg, o: &SearchOptions| {
        super::search::search(pg, o, None, Default::default(), None).unwrap()
    };
    let ids = |r: &super::super::query::SearchResult| -> Vec<String> {
        r.hits.iter().map(|h| h.id.clone()).collect()
    };
    let o = opts("parse_config deliver_held");
    let before = search(pg, &o);
    let projects: Vec<&str> = before.hits.iter().map(|h| h.project.as_str()).collect();
    let last_alpha = projects.iter().rposition(|p| *p == "alpha").unwrap();
    assert!(
        projects[..last_alpha].contains(&"beta"),
        "beta must come before an alpha result for the test to mean anything: {projects:?}"
    );
    let after = search(&pg_arch, &o);
    let projects: Vec<&str> = after.hits.iter().map(|h| h.project.as_str()).collect();
    let first_beta = projects.iter().position(|p| *p == "beta").unwrap();
    assert!(
        projects[first_beta..].iter().all(|p| *p == "beta"),
        "{projects:?}"
    );
    for h in &after.hits {
        assert_eq!(h.archived, h.project == "beta", "{h:#?}");
        assert_eq!(
            h.explain.iter().any(|e| e.starts_with("archived project")),
            h.project == "beta",
            "{h:#?}"
        );
    }
    // Every other project's result stays (the limit may let in more of
    // them, in place of archived ones).
    let b = ids(&after);
    for h in before.hits.iter().filter(|h| h.project != "beta") {
        assert!(b.contains(&h.id), "{} went: {b:?}", h.id);
    }
    assert_ne!(before.config, after.config);
    // Named: by its name in the query, or by --project, it ranks as usual
    // (still marked).
    let mut named = opts("beta parse_config deliver_held");
    for o in [named.clone(), {
        named.project = "beta".into();
        named.query = "parse_config".into();
        named
    }] {
        let (x, y) = (search(pg, &o), search(&pg_arch, &o));
        assert_eq!(ids(&x), ids(&y), "{}", o.query);
        assert!(
            y.hits.iter().all(|h| h.archived == (h.project == "beta")),
            "{:#?}",
            y.hits
        );
        assert!(
            y.hits
                .iter()
                .all(|h| !h.explain.iter().any(|e| e.starts_with("archived project"))),
            "{:#?}",
            y.hits
        );
    }
}

/// The semantic list: card vectors on HNSW, the query vector sent as text.
#[test]
fn search_semantic_list() {
    let Some(t) = throwaway("dense") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    // A stand-in vector for every entity that wants one, one direction for
    // beta's guide so the query finds it nearest.
    let one = |x: f32| super::vec_text(&[x; super::DIM]);
    let mut other = vec![0.0f32; super::DIM];
    other[0] = 1.0;
    pg.execute(
        "UPDATE entities SET card_vec = $1::text::halfvec(384), vec_key = text_key WHERE embed",
        &[&one(0.05)],
    )
    .unwrap();
    pg.execute(
        "UPDATE entities SET card_vec = $1::text::halfvec(384) WHERE id = 'beta:docs/GUIDE.md'",
        &[&super::vec_text(&other)],
    )
    .unwrap();
    pg.batch("INSERT INTO meta (key, value) VALUES ('vectors', '1')")
        .unwrap();
    let embed = |_: &str, _: &str| -> anyhow::Result<Vec<f32>> { Ok(other.clone()) };
    let r =
        super::search::search(pg, &opts("guide"), Some(&embed), Default::default(), None).unwrap();
    let hit = r
        .hits
        .iter()
        .find(|h| h.id == "beta:docs/GUIDE.md")
        .expect("the guide");
    assert!(
        hit.explain.iter().any(|e| e.starts_with("semantic #1")),
        "{:#?}",
        r.hits
    );
}

/// The A/B's BM25 lists (pg_search), where the database has the extension.
#[test]
fn search_bm25_lists() {
    use super::search::Lexical;
    let Some(t) = throwaway("bm25") else { return };
    let pg = &t.0;
    if !super::schema::has_bm25(pg).unwrap() {
        // No pg_search here: asking for BM25 says so, and names the way out.
        let e = super::search::search(pg, &opts("deliver"), None, Lexical::Bm25, None).unwrap_err();
        assert!(format!("{e:#}").contains("pg_search"), "{e:#}");
        return;
    }
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let lists = |r: &crate::query::SearchResult| -> Vec<String> {
        r.hits.iter().flat_map(|h| h.explain.clone()).collect()
    };
    // Cards: a snake_case name by its words, cut by the tokenizer.
    let r = super::search::search(pg, &opts("deliver held"), None, Lexical::Bm25, None).unwrap();
    assert!(
        r.hits
            .iter()
            .take(3)
            .any(|h| h.id.contains("deliver_held") || h.id.starts_with("alpha:src/deliver")),
        "{:#?}",
        r.hits
    );
    let l = lists(&r);
    assert!(l.iter().any(|e| e.starts_with("bm25 #")), "{l:?}");
    assert!(
        !l.iter()
            .any(|e| e.starts_with("lexical #") || e.starts_with("full text #")),
        "{l:?}"
    );
    // Chunks: a word only in a body, and a camelCase identifier by its words.
    let r = super::search::search(pg, &opts("zebraword"), None, Lexical::Bm25, None).unwrap();
    assert_eq!(r.hits[0].id, "beta:src/lib.rs", "{:#?}", r.hits);
    assert!(
        lists(&r).iter().any(|e| e.starts_with("bm25 full text #")),
        "{:#?}",
        r.hits
    );
    let r = super::search::search(pg, &opts("render glyphs"), None, Lexical::Bm25, None).unwrap();
    assert!(
        r.hits.iter().any(|h| h.id == "alpha:src/lib.rs"),
        "{:#?}",
        r.hits
    );
    // Filters and the local lists.
    let mut o = opts("parse config");
    o.project = "alpha".into();
    let r = super::search::search(pg, &o, None, Lexical::Bm25, None).unwrap();
    assert!(r.hits.iter().all(|h| h.project == "alpha"));
    let mut o = opts("deliver held");
    o.caller_project = "alpha".into();
    let r = super::search::search(pg, &o, None, Lexical::Both, None).unwrap();
    let l = lists(&r);
    for name in [
        "bm25 here #",
        "bm25 full text here #",
        "lexical #",
        "full text #",
    ] {
        assert!(l.iter().any(|e| e.starts_with(name)), "{name}: {l:?}");
    }
}

/// `--under` as the projects that can hold its entities: the one holding
/// the path, those above it, those inside it; not a sibling sharing a
/// prefix.
#[test]
fn projects_under_a_path() {
    let p = |n: &str, d: &str| (n.to_string(), d.to_string(), String::new());
    let projects = vec![
        p("a", "/dev/a"),
        p("ab", "/dev/ab"),
        p("inner", "/dev/a/vendor/inner"),
        p("b", "/dev/b"),
        (
            "laptop-2/a".to_string(),
            "/dev/a".to_string(),
            "laptop-2".to_string(),
        ),
    ];
    let under = |u: &str| super::search::projects_under(u, &projects, Some(""));
    assert_eq!(under("/dev/a"), vec!["a", "inner"]);
    assert_eq!(under("/dev/a/"), vec!["a", "inner"]);
    assert_eq!(under("/dev/a/src"), vec!["a"]);
    assert_eq!(under("/dev/a/vendor/inner/x"), vec!["a", "inner"]);
    assert_eq!(under("/dev"), vec!["a", "ab", "b", "inner"]);
    assert!(under("/elsewhere").is_empty());
    assert!(under("").is_empty());
    assert_eq!(
        super::search::projects_under("/dev/a", &projects, Some("laptop-2")),
        vec!["laptop-2/a"]
    );
}

/// The filters inside pg_search's query (`[bm25] pushdown`) rank exactly
/// as the scan filtered after, scores included; a card index built before
/// the filter fields gets them at connect.
#[test]
fn bm25_pushdown_same_ranking() {
    use super::search::Lexical;
    let Some(t) = throwaway("bmpush") else { return };
    let pg = &t.0;
    if !super::schema::has_bm25(pg).unwrap() {
        return;
    }
    assert!(super::schema::bm25_fields(pg).unwrap());
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();
    let off = crate::config::Config::parse("[bm25]\npushdown = false\n").unwrap();
    let pg_off = Pg::connect_with(&url, &pg.schema, off).unwrap();
    let alpha: String = pg
        .query("SELECT path FROM projects WHERE name = 'alpha'", &[])
        .unwrap()[0]
        .get(0);
    let mut cases = Vec::new();
    for q in [
        "deliver held",
        "parse config",
        "render glyphs",
        "zebraword",
        "lib",
    ] {
        cases.push(opts(q));
        for under in [alpha.clone(), format!("{alpha}/src")] {
            let mut o = opts(q);
            o.under = under;
            cases.push(o);
        }
        let mut o = opts(q);
        o.project = "alpha".into();
        cases.push(o);
        let mut o = opts(q);
        o.kind = "file".into();
        cases.push(o);
        let mut o = opts(q);
        o.kind = "rust".into();
        o.under = format!("{alpha}/src");
        cases.push(o);
        let mut o = opts(q);
        o.caller_project = "alpha".into();
        cases.push(o);
        let mut o = opts(q);
        o.corpora = vec!["prose".into()];
        cases.push(o);
    }
    let hits = |pg: &Pg, o: &crate::query::SearchOptions| -> Vec<(String, String)> {
        super::search::search(pg, o, None, Lexical::Bm25, None)
            .unwrap()
            .hits
            .into_iter()
            .map(|h| (h.id, format!("{:.9}", h.score)))
            .collect()
    };
    let mut nonempty = 0;
    for o in &cases {
        let (on, off) = (hits(pg, o), hits(&pg_off, o));
        assert_eq!(on, off, "{o:?}");
        nonempty += usize::from(!on.is_empty());
    }
    assert!(nonempty > cases.len() / 2, "{nonempty} of {}", cases.len());
    // An index from before the fields: rebuilt with them at connect.
    pg.batch(
        "DROP INDEX entities_bm25;
         CREATE INDEX entities_bm25 ON entities USING paradedb (id, (terms::pdb.source_code))",
    )
    .unwrap();
    assert!(!super::schema::bm25_fields(pg).unwrap());
    let again = Pg::connect_with(&url, &pg.schema, crate::config::Config::default()).unwrap();
    assert!(super::schema::bm25_fields(&again).unwrap());
    assert_eq!(hits(&again, &cases[1]), hits(&pg_off, &cases[1]));
}

/// A stand-in reranker: answers `/score` with each document's index as its
/// score, so the last candidate sent comes first. Its address.
fn fake_reranker() -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let n = v["documents"].as_array().unwrap().len();
                    let data: Vec<_> = (0..n)
                        .map(|i| serde_json::json!({"index": i, "score": i as f64}))
                        .collect();
                    let out = serde_json::json!({"data": data}).to_string();
                    write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    )
                    .unwrap();
                }
            });
        }
    });
    format!("http://{addr}")
}

/// The reranker reorders the top candidates (pins kept above), and a
/// reranker that doesn't answer leaves the fused order, saying so.
#[test]
fn rerank_reorders_and_falls_back() {
    let Some(t) = throwaway("rerank") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let o = opts("deliver held message");
    let plain = super::search::search(pg, &o, None, Default::default(), None).unwrap();
    let mut cfg = crate::config::Config::default();
    cfg.reranker.endpoint = fake_reranker();
    cfg.reranker.depth.insert("code".into(), 4);
    let rc = super::rerank::Client::new(&cfg.reranker);
    let (url, _) = Pg::from_env().unwrap();
    let pg2 = Pg::connect_with(&url, &pg.schema, cfg.clone()).unwrap();
    let r = super::search::search(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    let info = r.rerank.as_ref().unwrap();
    assert!(info.ok && info.scored > 0, "{info:?}");
    assert!(r.ms.contains_key("rerank"));
    // The stand-in reverses what it was sent; nothing past the depth moves.
    let ids =
        |r: &crate::query::SearchResult| r.hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>();
    let (a, b) = (ids(&plain), ids(&r));
    assert_ne!(a, b);
    assert!(
        r.hits.iter().any(|h| h.explain[0].starts_with("rerank #1")),
        "{:#?}",
        r.hits
    );
    // Each reranked hit carries its score; the explain line says the same.
    for h in r
        .hits
        .iter()
        .filter(|h| h.explain[0].starts_with("rerank #"))
    {
        let s = h
            .rerank
            .unwrap_or_else(|| panic!("{} reranked with no score", h.id));
        assert!(
            h.explain[0].ends_with(&format!("({s:.3})")),
            "{:?} {s}",
            h.explain
        );
    }
    // Nothing answers: the fused order, and why.
    cfg.reranker.endpoint = "http://127.0.0.1:9".into();
    cfg.reranker.timeout_ms = 500;
    let rc = super::rerank::Client::new(&cfg.reranker);
    let r = super::search::search(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    let info = r.rerank.as_ref().unwrap();
    assert!(!info.ok && info.error.is_some(), "{info:?}");
    assert_eq!(ids(&r), a);
    assert!(
        r.hits
            .iter()
            .any(|h| h.explain.iter().any(|e| e.contains("fused order kept")))
    );
    assert!(
        r.hits.iter().all(|h| h.rerank.is_none()),
        "no score without a reranker"
    );
}

fn fake_rerank_v1(scores_for: fn(usize) -> Vec<f64>) -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let n = v["documents"].as_array().unwrap().len();
                    let results: Vec<_> = scores_for(n)
                        .into_iter()
                        .enumerate()
                        .map(|(i, s)| serde_json::json!({"index": i, "relevance_score": s}))
                        .collect();
                    let out = serde_json::json!({"results": results}).to_string();
                    write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    )
                    .unwrap();
                }
            });
        }
    });
    format!("http://{addr}")
}

#[test]
fn rerank_own_project_logit_prior_flat_and_grouped() {
    let Some(t) = throwaway("rerank_own_logit") else {
        return;
    };
    let pg = &t.0;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("dev");
    write(
        &root,
        "alpha/Cargo.toml",
        "[package]\nname = \"alpha\"\ndescription = \"Alpha service\"\n",
    );
    write(
        &root,
        "alpha/src/monitor.rs",
        "//! Alpha monitor.\n/// Detects stalled peers when heartbeats stop arriving.\npub fn watch_peers() {}\n",
    );
    write(
        &root,
        "beta/Cargo.toml",
        "[package]\nname = \"beta\"\ndescription = \"Beta service\"\n",
    );
    write(
        &root,
        "beta/src/monitor.rs",
        "//! Beta monitor.\n/// Detects stalled peers when heartbeats stop arriving.\npub fn watch_peers() {}\n",
    );
    write(
        &root,
        "beta/docs/OVERVIEW.md",
        "# Overview\n\nHow monitoring detects stalled peers when heartbeats stop arriving.\n",
    );
    let mut ix = Index::open(&dir.path().join("index.db")).unwrap();
    crate::roots::add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();

    // Helper server that scores each document by its project/doc text.
    let spawn_by_doc = |alpha_score: f64, beta_score: f64| -> String {
        use std::io::{BufRead, BufReader, Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        std::thread::spawn(move || {
            for s in l.incoming().flatten() {
                std::thread::spawn(move || {
                    let mut r = BufReader::new(s.try_clone().unwrap());
                    let mut w = s;
                    loop {
                        let mut len = 0usize;
                        let mut line = String::new();
                        if r.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        loop {
                            let mut h = String::new();
                            r.read_line(&mut h).unwrap();
                            if h.trim().is_empty() {
                                break;
                            }
                            if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:")
                            {
                                len = v.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; len];
                        r.read_exact(&mut body).unwrap();
                        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        let results: Vec<_> = v["documents"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .enumerate()
                            .map(|(i, d)| {
                                let txt = d.as_str().unwrap_or("");
                                let sc = if txt.starts_with("alpha/") {
                                    alpha_score
                                } else {
                                    beta_score
                                };
                                serde_json::json!({"index": i, "relevance_score": sc})
                            })
                            .collect();
                        let out = serde_json::json!({"results": results}).to_string();
                        write!(
                            w,
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                            out.len()
                        )
                        .unwrap();
                    }
                });
            }
        });
        format!("http://{addr}")
    };

    let make_pg = |ep: String| {
        let mut cfg = crate::config::Config::default();
        cfg.reranker.enabled = true;
        cfg.reranker.endpoint = ep;
        cfg.reranker.model = "mock-ce".into();
        cfg.reranker.protocol = "rerank".into();
        cfg.reranker.flat_depth = 10;
        cfg.reranker.depth.insert("code".into(), 10);
        cfg.reranker.depth.insert("prose".into(), 10);
        cfg.reranker.min_score = 0.0;
        let rc = super::rerank::Client::new(&cfg.reranker);
        let pg2 = Pg::connect_with(&url, &pg.schema, cfg).unwrap();
        (pg2, rc)
    };

    // 1. Solid own-project match (0.65 -> 0.893 with +1.5 logit) beats competing beta (0.82)
    // in BOTH flat @cwd search and grouped combined `r.hits` (where alpha code competes
    // directly with beta prose in `pipeline.rs`).
    let (pg_solid, rc_solid) = make_pg(spawn_by_doc(0.65, 0.82));
    let o_cwd = SearchOptions {
        query: "how monitoring detects stalled peers".into(),
        caller_project: "alpha".into(),
        limit: 10,
        ..Default::default()
    };
    let r_flat = super::search::search(
        &pg_solid,
        &SearchOptions {
            kind: "file".into(),
            ..o_cwd.clone()
        },
        None,
        Default::default(),
        Some(&rc_solid),
    )
    .unwrap();
    assert_eq!(
        r_flat.hits[0].project, "alpha",
        "flat @cwd: alpha 0.65 (+1.5 logit) must beat beta 0.82: {:#?}",
        r_flat.hits
    );
    assert!(
        r_flat.hits[0].explain[0].contains("own project +1.50 logit"),
        "{:?}",
        r_flat.hits[0].explain
    );

    let r_grp =
        super::search::search_grouped(&pg_solid, &o_cwd, None, Default::default(), Some(&rc_solid))
            .unwrap();
    assert_eq!(
        r_grp.hits[0].project, "alpha",
        "grouped @cwd r.hits: alpha code 0.65 (+1.5 logit) must beat beta prose/code 0.82: {:#?}",
        r_grp.hits
    );
    assert!(
        r_grp.hits[0].explain[0].contains("own project +1.50 logit"),
        "{:?}",
        r_grp.hits[0].explain
    );

    // 2. Weak own-project noise (0.05 -> 0.191) must stay below strong beta (0.82)
    // in BOTH flat and grouped search.
    let (pg_noise, rc_noise) = make_pg(spawn_by_doc(0.05, 0.82));
    let r_flat_noise = super::search::search(
        &pg_noise,
        &SearchOptions {
            kind: "file".into(),
            ..o_cwd.clone()
        },
        None,
        Default::default(),
        Some(&rc_noise),
    )
    .unwrap();
    assert_eq!(
        r_flat_noise.hits[0].project, "beta",
        "flat @cwd: beta 0.82 must beat alpha noise 0.05: {:#?}",
        r_flat_noise.hits
    );

    let r_grp_noise =
        super::search::search_grouped(&pg_noise, &o_cwd, None, Default::default(), Some(&rc_noise))
            .unwrap();
    assert_eq!(
        r_grp_noise.hits[0].project, "beta",
        "grouped @cwd: beta 0.82 must beat alpha noise 0.05: {:#?}",
        r_grp_noise.hits
    );
}

#[test]
fn rerank_stage2_cascade_skip_and_fallback() {
    let Some(t) = throwaway("rerank_s2") else {
        return;
    };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();

    // Stage 1 (/v1/rerank + sigmoid): reverses candidate order (raw logits 0..n -> ~0.50..0.95).
    // Stage 2 (/v1/rerank): reverses Stage 1's top 2 with lower-scale probabilities (0.10, 0.525)
    // to exercise both reordering and Stage 1 tail score clamping.
    let s1_ep = fake_rerank_v1(|n| (0..n).map(|i| i as f64).collect());
    let s2_ep = fake_rerank_v1(|n| {
        (0..n)
            .map(|i| 0.1 + 0.85 * (i as f64 / n.max(1) as f64))
            .collect()
    });

    let mut cfg = crate::config::Config::default();
    cfg.reranker.enabled = true;
    cfg.reranker.endpoint = s1_ep.clone();
    cfg.reranker.model = "gte-distill".into();
    cfg.reranker.protocol = "rerank".into();
    cfg.reranker.activation = "sigmoid".into();
    cfg.reranker.flat_depth = 4;
    cfg.reranker.depth.insert("code".into(), 4);
    cfg.reranker.stage2.enabled = true;
    cfg.reranker.stage2.endpoint = s2_ep;
    cfg.reranker.stage2.model = "Qwen3-Reranker-4B".into();
    cfg.reranker.stage2.protocol = "rerank".into();
    cfg.reranker.stage2.top_k = 2;

    let rc = super::rerank::Client::new(&cfg.reranker);
    let pg2 = Pg::connect_with(&url, &pg.schema, cfg.clone()).unwrap();
    let o = opts("deliver held message");

    // 1. With skip_stage2 = true (probe path): only Stage 1 runs, sigmoid scores in (0, 1).
    let o_skip = SearchOptions {
        skip_stage2: true,
        ..o.clone()
    };
    let r_s1 = super::search::search(&pg2, &o_skip, None, Default::default(), Some(&rc)).unwrap();
    let info_s1 = r_s1.rerank.as_ref().unwrap();
    assert!(info_s1.ok && info_s1.stage2_scored.is_none(), "{info_s1:?}");
    let s1_top2: Vec<String> = r_s1.hits.iter().take(2).map(|h| h.id.clone()).collect();
    assert!(s1_top2.len() == 2);
    for h in r_s1.hits.iter().take(2) {
        let s = h.rerank.unwrap();
        assert!(s > 0.0 && s < 1.0, "sigmoid score out of (0,1): {s}");
    }

    // 2. Full cascade (flat + grouped): Stage 2 flips Stage 1's top 2, info.top reflects Stage 2's
    // max (not higher Stage 1 tail scores), and grouped r.hits stays in Stage 2 order.
    let r_s2 = super::search::search(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    let info_s2 = r_s2.rerank.as_ref().unwrap();
    assert!(
        info_s2.ok && info_s2.stage2_scored == Some(2),
        "{info_s2:?}"
    );
    assert_eq!(info_s2.stage2_model.as_deref(), Some("Qwen3-Reranker-4B"));
    assert!(
        (info_s2.top.unwrap() - 0.525).abs() < 1e-6,
        "info.top must reflect Stage 2 max (0.525), not Stage 1 tail: {:?}",
        info_s2.top
    );
    let s2_top2: Vec<String> = r_s2.hits.iter().take(2).map(|h| h.id.clone()).collect();
    assert_eq!(s2_top2, vec![s1_top2[1].clone(), s1_top2[0].clone()]);
    assert!(
        r_s2.hits[0].explain[0].starts_with("rerank #1 (")
            && r_s2.hits[0].explain[0].contains("s2 from s1 #"),
        "{:?}",
        r_s2.hits[0].explain
    );

    // Grouped cascade: each crawled corpus runs Stage 2 independently and
    // Stage 1 tail items stay clamped below Stage 2's minimum (neither
    // overtaking Stage 2 hits in r.hits nor sneaking past min_score behind
    // Stage 2 rejections).
    let r_grp_s1 =
        super::search::search_grouped(&pg2, &o_skip, None, Default::default(), Some(&rc)).unwrap();
    let code_s1_top2: Vec<String> = r_grp_s1
        .groups
        .as_deref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap()
        .hits
        .iter()
        .take(2)
        .map(|h| h.id.clone())
        .collect();
    assert_eq!(code_s1_top2.len(), 2);

    let r_grp =
        super::search::search_grouped(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    let code_grp = r_grp
        .groups
        .as_deref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap();
    assert_eq!(
        code_grp.hits.len(),
        1,
        "code Stage 1 tail must not bypass min_score past Stage 2's rejected #2: {:#?}",
        code_grp.hits
    );
    assert_eq!(code_grp.hits[0].id, code_s1_top2[1]);
    assert!(
        r_grp
            .hits
            .iter()
            .all(|h| h.explain[0].contains("s2 from s1 #")),
        "grouped r.hits must not let unclamped Stage 1 tail outrank or sneak past Stage 2: {:#?}",
        r_grp.hits
    );

    // 3. Stage 2 endpoint dead (unbound ephemeral port): keeps Stage 1 order with ok=true.
    let dead = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    cfg.reranker.stage2.endpoint = format!("http://127.0.0.1:{dead}");
    cfg.reranker.stage2.timeout_ms = 500;
    let rc_bad = super::rerank::Client::new(&cfg.reranker);
    let pg3 = Pg::connect_with(&url, &pg.schema, cfg).unwrap();
    let r_fb = super::search::search(&pg3, &o, None, Default::default(), Some(&rc_bad)).unwrap();
    let info_fb = r_fb.rerank.as_ref().unwrap();
    assert!(info_fb.ok && info_fb.stage2_error.is_some(), "{info_fb:?}");
    let fb_top2: Vec<String> = r_fb.hits.iter().take(2).map(|h| h.id.clone()).collect();
    assert_eq!(fb_top2, s1_top2);
    assert!(
        r_fb.hits[0]
            .explain
            .iter()
            .any(|e| e.contains("rerank stage2 failed: stage1 order kept")),
        "{:?}",
        r_fb.hits[0].explain
    );
}

/// `[cross]`: off, a search says nothing of it; on, a question over both
/// projects is routed to both, searched again in each, gives each a place
/// in the reranker's pool, and answers with each near the top; a question
/// in parts is searched part by part.
#[test]
fn cross_spans_projects() {
    let Some(t) = throwaway("cross") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let o = SearchOptions {
        kind: "file".into(),
        ..opts("held message delivery parse config")
    };
    let plain = super::search::search(pg, &o, None, Default::default(), None).unwrap();
    assert!(plain.cross.is_none());
    let mut cfg = crate::config::Config::default();
    cfg.reranker.endpoint = fake_reranker();
    cfg.reranker.flat_depth = 4;
    let x = &mut cfg.cross;
    (x.route, x.split, x.slots, x.touched) = (true, true, true, true);
    (x.route_ratio, x.slot_min, x.top_cap) = (0.0, 1, 1);
    let rc = super::rerank::Client::new(&cfg.reranker);
    let (url, _) = Pg::from_env().unwrap();
    let pg2 = Pg::connect_with(&url, &pg.schema, cfg.clone()).unwrap();
    let r = super::search::search(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    let c = r.cross.as_ref().expect("cross");
    let mut spans = c.spans.clone();
    spans.sort();
    assert_eq!(spans, ["alpha", "beta"], "{c:?}");
    assert_eq!(c.reason.as_deref(), Some("routed"), "{c:?}");
    let mut sub = c.sub.clone();
    sub.sort();
    assert_eq!(sub, ["project:alpha", "project:beta"], "{c:?}");
    assert!(
        c.pool.iter().all(|(_, n)| *n >= 1) && c.pool.len() >= 2,
        "{c:?}"
    );
    // The cap of one: the first two files are one from each.
    let top: Vec<&str> = r.hits.iter().take(2).map(|h| h.project.as_str()).collect();
    assert!(
        top.contains(&"alpha") && top.contains(&"beta"),
        "{:#?}",
        r.hits
    );
    // Without a reranker there is no pool to give places in.
    let r = super::search::search(&pg2, &o, None, Default::default(), None).unwrap();
    assert!(r.cross.as_ref().unwrap().pool.is_empty());
    // In parts, with no [cross] switch on: each part searched and pooled.
    let parts = SearchOptions {
        queries: vec!["held message delivery".into(), "parse config".into()],
        ..o.clone()
    };
    let mut cfg = crate::config::Config::default();
    cfg.reranker.endpoint = fake_reranker();
    let rc = super::rerank::Client::new(&cfg.reranker);
    let pg3 = Pg::connect_with(&url, &pg.schema, cfg).unwrap();
    let r = super::search::search(&pg3, &parts, None, Default::default(), Some(&rc)).unwrap();
    let c = r.cross.as_ref().expect("cross");
    assert_eq!(c.reason.as_deref(), Some("queries"));
    assert_eq!(c.sub, ["query:1", "query:2"]);
    let mut keys: Vec<&str> = c.pool.iter().map(|(k, _)| k.as_str()).collect();
    keys.sort();
    assert_eq!(keys, ["query:1", "query:2"], "{c:?}");
    assert!(r.hits.iter().any(|h| h.project == "beta"), "{:#?}", r.hits);
    assert!(r.hits.iter().any(|h| h.project == "alpha"), "{:#?}", r.hits);
    // The text's own parts, cut at a lone |.
    let (q, p) = super::serve::split_query("held message | parse config", &[]);
    assert_eq!((q.as_str(), p.len()), ("held message parse config", 2));
    let (q, p) = super::serve::split_query("a|b", &["c d".into()]);
    assert_eq!(
        (q.as_str(), p),
        ("a|b c d", vec!["a|b".to_string(), "c d".to_string()])
    );
    assert!(super::serve::split_query("just one", &[]).1.is_empty());
}

/// The warm process answers what a cold search answers.
#[test]
fn serve_answers_as_cold() {
    let Some(t) = throwaway("serve") else { return };
    let pg = &t.0;
    let (dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (url, _) = Pg::from_env().unwrap();
    let sock = dir.path().join("index.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let srv = super::serve::Server {
        url: url.clone(),
        schema: pg.schema.clone(),
        config: crate::config::Config::default(),
        embed: None,
    };
    std::thread::spawn(move || super::serve::serve_on(srv, listener, 2));
    let cwd = dir.path().join("dev/alpha").to_string_lossy().into_owned();
    let strip = |r: &super::serve::Response| {
        let mut v = serde_json::to_value(r).unwrap();
        v["result"].as_object_mut().unwrap().remove("ms");
        v
    };
    for (q, kind) in [
        ("parse_config", ""),
        ("deliver held", "file"),
        ("wall layout", ""),
        ("delivr", ""),
    ] {
        let req = super::serve::Request {
            query: q.into(),
            kind: kind.into(),
            cwd: cwd.clone(),
            fingerprint: pg.cfg.fingerprint(),
            build: super::serve::build_id(),
            ..Default::default()
        };
        let warm = super::serve::ask(&sock, &req, std::time::Duration::from_secs(30)).unwrap();
        let cold = super::serve::answer(pg, &req, None, None).unwrap();
        assert_eq!(strip(&warm), strip(&cold), "{q}");
        assert_eq!(warm.caller, "alpha");
    }
    // Another configuration is refused (the client then runs cold).
    let req = super::serve::Request {
        query: "lib".into(),
        fingerprint: "other".into(),
        build: super::serve::build_id(),
        ..Default::default()
    };
    assert!(super::serve::ask(&sock, &req, std::time::Duration::from_secs(30)).is_err());
}

/// A done task and the report it resolves, as the work corpus reads them.
fn work_pair(report_version: i64) -> (super::side::WorkItem, super::side::WorkItem) {
    use super::side::{WorkItem, WorkLink};
    let link = WorkLink {
        task_id: "hub-t2".into(),
        report_id: "hub-t1".into(),
        kind: "resolves".into(),
    };
    let report = WorkItem {
        id: "hub-t1".into(),
        kind: "report".into(),
        state: "open".into(),
        source: "alpha".into(),
        title: "wombat flag ignored".into(),
        body: "Passing the wombat flag in `src/deliver.rs` does nothing.".into(),
        version: report_version,
        links: vec![link.clone()],
        ..Default::default()
    };
    let task = WorkItem {
        id: "hub-t2".into(),
        kind: "task".into(),
        state: "done".into(),
        outcome: "commit".into(),
        source: "alpha".into(),
        title: "read the wombat flag".into(),
        resolution: "deliver reads the flag now".into(),
        landed_rev: "0123456789abcdef".into(),
        version: 3,
        links: vec![link],
        ..Default::default()
    };
    (report, task)
}

/// A work item's note: its title's label, the seed as problem and fix, its
/// text with the legacy record and human notes, its links as note edges,
/// and a content key that moves with the item's version.
#[test]
fn work_note_shape() {
    use super::side::{WorkItem, WorkNote, in_work_corpus, work_note};
    let (report, task) = work_pair(1);
    let r = work_note(&report, &[]);
    assert_eq!(r.id, "work:hub-t1");
    assert_eq!((r.corpus.as_str(), r.kind.as_str()), ("work", "report"));
    assert_eq!(r.title, "[OPEN:report] hub-t1 (alpha): wombat flag ignored");
    assert_eq!(
        r.seed,
        "Problem: wombat flag ignored. Passing the wombat flag in `src/deliver.rs` does nothing."
    );
    assert_eq!(r.refs, ["src/deliver.rs"]);
    let t = work_note(&task, &[]);
    assert_eq!(
        t.title,
        "[DONE:commit] hub-t2 (alpha): read the wombat flag"
    );
    assert_eq!(
        t.seed,
        "Problem: read the wombat flag. Fix: deliver reads the flag now (0123456789ab)"
    );
    assert!(
        t.status.starts_with("done, task, commit, by "),
        "{}",
        t.status
    );
    let edge = (
        "work:hub-t2".to_string(),
        "work:hub-t1".to_string(),
        "resolves".to_string(),
    );
    assert_eq!(r.note_edges, std::slice::from_ref(&edge));
    assert_eq!(t.note_edges, [edge]);
    // A cancelled item without an outcome, and its human notes.
    let old = WorkItem {
        id: "hub-t7".into(),
        kind: "report".into(),
        state: "cancelled".into(),
        title: "old box entry".into(),
        notes: vec![WorkNote {
            author: "lead@hub".into(),
            at: "2026-12-01".into(),
            body: "seen again with --next".into(),
        }],
        ..Default::default()
    };
    let o = work_note(&old, &[]);
    assert!(o.title.starts_with("[CANCELLED] hub-t7: "), "{}", o.title);
    assert!(
        o.body
            .contains("Note by lead@hub 2026-12-01: seen again with --next")
    );
    // The version is part of the key; the text alone isn't all of it.
    let (report2, _) = work_pair(2);
    assert_ne!(work_note(&report2, &[]).key, r.key);
    assert_eq!(work_note(&report, &[]).key, r.key);
    // Which items are in the corpus: every report, closed tasks.
    assert!(in_work_corpus("report", "open"));
    assert!(in_work_corpus("task", "done") && in_work_corpus("task", "cancelled"));
    assert!(!in_work_corpus("task", "open") && !in_work_corpus("task", "active"));
}

/// The work corpus replaces the friction one at the first sync; the
/// watcher's upsert by id writes one item's row (and its edges) and leaves
/// the others' untouched; an id with no note is removed.
#[test]
fn work_corpus_partial_upsert_and_migration() {
    let Some(t) = throwaway("work") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    let projects: Vec<(String, String)> = crate::roots::list_projects(&ix.conn)
        .unwrap()
        .into_iter()
        .map(|p| (p.name, p.path))
        .collect();
    // A pre-S2 friction row, with its edge.
    let old = super::sync::SideNote {
        id: "friction:u9".into(),
        corpus: "friction".into(),
        kind: "friction".into(),
        name: "u9".into(),
        title: "old entry".into(),
        seed: "old entry".into(),
        body: "Something in `src/deliver.rs` broke.".into(),
        refs: vec!["src/deliver.rs".into()],
        ..Default::default()
    };
    super::sync::sync_with(&ix.conn, pg, false, Some(&[old])).unwrap();
    let ids = |pg: &Pg| -> Vec<String> {
        pg.query(
            "SELECT id FROM entities WHERE corpus IN ('work', 'friction') ORDER BY id",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    };
    assert_eq!(ids(pg), ["friction:u9"]);
    let friction_edges: i64 = pg
        .query("SELECT count(*) FROM edges WHERE origin = 'friction'", &[])
        .unwrap()[0]
        .get(0);
    assert_eq!(friction_edges, 1, "the old row's edge");
    // The first sync with work notes: friction rows and edges go.
    let (report, task) = work_pair(1);
    let notes = vec![
        super::side::work_note(&report, &projects),
        super::side::work_note(&task, &projects),
    ];
    super::sync::sync_with(&ix.conn, pg, false, Some(&notes)).unwrap();
    assert_eq!(ids(pg), ["work:hub-t1", "work:hub-t2"]);
    let edges = |pg: &Pg| -> Vec<(String, String, String)> {
        pg.query(
            "SELECT src, dst, kind FROM edges WHERE origin IN ('work', 'friction') ORDER BY 1, 2",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect()
    };
    let both = vec![
        (
            "alpha:src/deliver.rs".to_string(),
            "work:hub-t1".to_string(),
            "reported-in".to_string(),
        ),
        (
            "work:hub-t2".to_string(),
            "work:hub-t1".to_string(),
            "resolves".to_string(),
        ),
    ];
    assert_eq!(edges(pg), both);
    let row = |pg: &Pg, id: &str| -> (String, String, String) {
        let r = &pg
            .query(
                "SELECT seed, sync_key, updated_at::text FROM entities WHERE id = $1",
                &[&id],
            )
            .unwrap()[0];
        (r.get(0), r.get(1), r.get(2))
    };
    let t2_before = row(pg, "work:hub-t2");
    // The report gets a resolution: its row alone is written again.
    let (mut report2, _) = work_pair(2);
    report2.state = "done".into();
    report2.outcome = "commit".into();
    report2.resolution = "fixed by hub-t2".into();
    let t1 = ["work:hub-t1".to_string()];
    let n = super::side::work_note(&report2, &projects);
    let rep = super::sync::sync_side_ids(pg, "work", &[n], Some(&t1)).unwrap();
    assert_eq!((rep.written, rep.deleted), (1, 0), "{rep:?}");
    assert!(row(pg, "work:hub-t1").0.ends_with("Fix: fixed by hub-t2"));
    assert_eq!(
        row(pg, "work:hub-t2"),
        t2_before,
        "the other row is untouched"
    );
    assert_eq!(edges(pg), both, "its edges came back from its own note");
    // The same note again writes nothing; given twice (two ids that name
    // one item), it is written once.
    let n = super::side::work_note(&report2, &projects);
    let rep = super::sync::sync_side_ids(pg, "work", &[n], Some(&t1)).unwrap();
    assert_eq!((rep.written, rep.deleted), (0, 0), "{rep:?}");
    report2.resolution = "fixed by hub-t2, again".into();
    let n = super::side::work_note(&report2, &projects);
    let rep = super::sync::sync_side_ids(pg, "work", &[n.clone(), n], Some(&t1)).unwrap();
    assert_eq!((rep.written, rep.deleted), (1, 0), "{rep:?}");
    // The task reopened (out of the corpus): its row and edge go.
    let t2 = ["work:hub-t2".to_string()];
    let rep = super::sync::sync_side_ids(pg, "work", &[], Some(&t2)).unwrap();
    assert_eq!(rep.deleted, 1);
    assert_eq!(ids(pg), ["work:hub-t1"]);
    assert_eq!(edges(pg), both[..1]);
    // A note the ids don't name is refused.
    let n = super::side::work_note(&report2, &projects);
    assert!(super::sync::sync_side_ids(pg, "work", &[n], Some(&t2)).is_err());
    assert_eq!(ids(pg), ["work:hub-t1"]);
    // The whole corpus (None): it becomes exactly the notes given, and a
    // friction row left from before S2 goes with its edge.
    let old = super::sync::SideNote {
        id: "friction:u8".into(),
        corpus: "friction".into(),
        kind: "friction".into(),
        name: "u8".into(),
        body: "Something in `src/deliver.rs` broke.".into(),
        refs: vec!["src/deliver.rs".into()],
        ..Default::default()
    };
    let keep_t1 = super::sync::SideNote {
        id: "work:hub-t1".into(),
        keep: true,
        ..Default::default()
    };
    super::sync::sync_with(&ix.conn, pg, false, Some(&[old, keep_t1])).unwrap();
    assert_eq!(ids(pg), ["friction:u8", "work:hub-t1"]);
    let (_, task) = work_pair(1);
    let notes = vec![super::side::work_note(&task, &projects)];
    let rep = super::sync::sync_side_ids(pg, "work", &notes, None).unwrap();
    assert_eq!((rep.written, rep.deleted), (1, 2), "{rep:?}");
    assert_eq!(ids(pg), ["work:hub-t2"]);
    let friction_edges: i64 = pg
        .query("SELECT count(*) FROM edges WHERE origin = 'friction'", &[])
        .unwrap()[0]
        .get(0);
    assert_eq!(friction_edges, 0);
}

/// Memory notes and work items: written by the sync from what the
/// caller read, tied to the files they name, searched in their own groups,
/// and never in a flat search's list.
#[test]
fn side_corpora_and_groups() {
    let Some(t) = throwaway("side") else { return };
    let pg = &t.0;
    let (dir, ix) = fixture();
    // A Claude Code-style memory dir for the alpha project, and a report.
    let alpha = dir.path().join("dev/alpha").to_string_lossy().into_owned();
    let enc: String = alpha
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect();
    let mem = dir.path().join("claude/projects").join(&enc).join("memory");
    std::fs::create_dir_all(&mem).unwrap();
    std::fs::write(
        mem.join("feedback_quokka.md"),
        "---\nname: quokka rule\ndescription: always quokka before release\ntype: feedback\n---\n\n# Quokka\n\nSee `src/lib.rs` before any release.\n\n## Why\n\nThe quokka broke once.\n",
    )
    .unwrap();
    std::fs::write(mem.join("MEMORY.md"), "- [quokka](feedback_quokka.md)\n").unwrap();
    let projects: Vec<(String, String)> = crate::roots::list_projects(&ix.conn)
        .unwrap()
        .into_iter()
        .map(|p| (p.name, p.path))
        .collect();
    let data = dir.path().join("data");
    let pat = vec![format!("{}/claude/projects/*/memory", dir.path().display())];
    let dirs = super::side::expand_dirs(&pat, &data);
    assert_eq!(dirs, vec![mem.clone()]);
    let mut side = super::side::memory_notes(&dirs, &data, &projects);
    assert_eq!(side.len(), 1, "MEMORY.md is an index, left out");
    assert_eq!(side[0].id, "memory:alpha/feedback_quokka.md");
    assert_eq!(side[0].project, "alpha");
    side.push(super::side::work_note(
        &super::side::WorkItem {
            id: "u1".into(),
            kind: "report".into(),
            state: "open".into(),
            title: "wombat flag ignored".into(),
            body: "Passing the wombat flag in `src/deliver.rs` does nothing.".into(),
            cwd: alpha.clone(),
            ..Default::default()
        },
        &projects,
    ));
    let r = super::sync::sync_with(&ix.conn, pg, false, Some(&side)).unwrap();
    assert_eq!((r.side, r.side_edges), (2, 2), "{r:?}");
    // Tied to the files they name.
    let edges: Vec<(String, String, String)> = pg
        .query(
            "SELECT src, dst, kind FROM edges WHERE origin IN ('memory', 'work') ORDER BY 1",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        edges,
        vec![
            (
                "alpha:src/deliver.rs".into(),
                "work:u1".into(),
                "reported-in".into()
            ),
            (
                "alpha:src/lib.rs".into(),
                "memory:alpha/feedback_quokka.md".into(),
                "noted-in".into()
            ),
        ]
    );
    // Chunks record their corpus and heading path.
    let meta: Vec<serde_json::Value> = pg
        .query("SELECT meta FROM chunks WHERE entity_id = 'memory:alpha/feedback_quokka.md' ORDER BY ord", &[])
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(meta.last().unwrap()["corpus"], "memory");
    assert_eq!(
        meta.last().unwrap()["headings"],
        serde_json::json!(["Quokka", "Why"])
    );
    // A doc is prose, its sections too; source is code.
    let corpus = |id: &str| -> String {
        pg.query("SELECT corpus FROM entities WHERE id = $1", &[&id])
            .unwrap()[0]
            .get(0)
    };
    assert_eq!(corpus("alpha:README.md"), "prose");
    assert_eq!(corpus("alpha:README.md#word-wall"), "prose");
    assert_eq!(corpus("alpha:src/lib.rs"), "code");
    // Grouped: each corpus its own; a flat search never lists side notes.
    let g =
        super::search::search_grouped(pg, &opts("quokka release"), None, Default::default(), None)
            .unwrap();
    let groups = g.groups.as_ref().unwrap();
    let names: Vec<&str> = groups.iter().map(|g| g.corpus.as_str()).collect();
    assert_eq!(names, vec!["code", "prose", "memory", "work", "session"]);
    assert_eq!(groups[2].hits[0].id, "memory:alpha/feedback_quokka.md");
    assert!(groups[3].hits.is_empty() && groups[3].note.is_some());
    let flat =
        super::search::search(pg, &opts("quokka release"), None, Default::default(), None).unwrap();
    assert!(
        flat.hits
            .iter()
            .all(|h| h.corpus == "code" || h.corpus == "prose"),
        "{:#?}",
        flat.hits
    );
    let w =
        super::search::search_grouped(pg, &opts("wombat"), None, Default::default(), None).unwrap();
    assert_eq!(w.groups.unwrap()[3].hits[0].id, "work:u1");
    // `--corpus friction` is the work corpus, by its old name.
    let o = SearchOptions {
        corpora: vec!["friction".into()],
        ..opts("wombat")
    };
    let f = super::search::search_grouped(pg, &o, None, Default::default(), None).unwrap();
    let fg = f.groups.as_ref().unwrap();
    assert_eq!((fg.len(), fg[0].corpus.as_str()), (1, "work"));
    assert_eq!(fg[0].hits[0].id, "work:u1");
    // --corpus restricts.
    let o = SearchOptions {
        corpora: vec!["memory".into()],
        ..opts("quokka")
    };
    let m = super::search::search_grouped(pg, &o, None, Default::default(), None).unwrap();
    assert_eq!(m.groups.as_ref().unwrap().len(), 1);
    // The embedder takes the side notes' cards (their keys agree with what
    // it makes from the row).
    #[cfg(feature = "embed")]
    {
        struct Unit;
        impl crate::embed::Encode for Unit {
            fn dim(&self) -> usize {
                super::DIM
            }
            fn embed(&self, texts: &[String], _: bool) -> anyhow::Result<Vec<Vec<f32>>> {
                Ok(texts
                    .iter()
                    .map(|_| vec![1.0 / (super::DIM as f32).sqrt(); super::DIM])
                    .collect())
            }
        }
        super::embed_pg::drain(pg, &Unit, 0, |_, _| {}).unwrap();
        let left: i64 = pg
            .query(
                "SELECT count(*) FROM entities WHERE embed AND vec_key <> text_key AND corpus IN ('memory', 'work')",
                &[],
            )
            .unwrap()[0]
            .get(0);
        assert_eq!(left, 0);
    }
    // A sync without side notes leaves them; with none, they go.
    super::sync::sync(&ix.conn, pg, false).unwrap();
    assert_eq!(corpus("work:u1"), "work");
    super::sync::sync_with(&ix.conn, pg, false, Some(&[])).unwrap();
    let n: i64 = pg
        .query(
            "SELECT count(*) FROM entities WHERE corpus IN ('memory', 'work')",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert_eq!(n, 0);
}

/// A model's asks go in the card, the vector's text and the text search,
/// with `[cards].asks` on, or (off, the default) in none; `[summaries].withhold`
/// keeps the seed.
#[test]
fn asks_switch_and_withhold() {
    let Some(t) = throwaway("asks") else { return };
    let (url, _) = Pg::from_env().unwrap();
    let on = crate::config::Config::parse("[cards]\nasks = true\n").unwrap();
    let pg = &Pg::connect_with(&url, &t.0.schema, on).unwrap();
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let key: String = pg
        .query(
            "SELECT content_key FROM entities WHERE id = 'alpha:src/lib.rs'",
            &[],
        )
        .unwrap()[0]
        .get(0);
    pg.execute(
        "INSERT INTO summaries (entity_id, content_key, fingerprint, status, summary, why, asks, writer)
         VALUES ('alpha:src/lib.rs', $1, 'f', 'live', 'Holds the alpha library.', 'The core.',
                 ARRAY['where is the numbat counter', 'how do held messages wake'], 'model:test')",
        &[&key],
    )
    .unwrap();
    let row = |pg: &Pg| -> (String, Vec<String>, String, bool) {
        let r = &pg
            .query(
                "SELECT summary_writer, asks, text_key, tsv @@ plainto_tsquery('simple', 'numbat')
                 FROM entities WHERE id = 'alpha:src/lib.rs'",
                &[],
            )
            .unwrap()[0];
        (r.get(0), r.get(1), r.get(2), r.get(3))
    };
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let (w, asks, with_key, found) = row(pg);
    assert_eq!((w.as_str(), asks.len(), found), ("model:test", 2, true));
    let pg_off = &t.0;
    assert!(!pg_off.cfg.cards.asks, "off by default");
    super::sync::sync(&ix.conn, pg_off, false).unwrap();
    let (w, asks, without_key, found) = row(pg_off);
    assert_eq!((w.as_str(), asks.len(), found), ("model:test", 0, false));
    assert_ne!(
        with_key, without_key,
        "the card (and so the vector) changes"
    );
    let hold = crate::config::Config::parse("[summaries]\nwithhold = [\"alpha:src/\"]\n").unwrap();
    let pg_hold = Pg::connect_with(&url, &pg.schema, hold).unwrap();
    super::sync::sync(&ix.conn, &pg_hold, false).unwrap();
    assert_eq!(row(&pg_hold).0, "seed");
}

/// Sessions: read through the transcript model, secrets redacted and
/// nothing else dropped, cut by turn, tied to the files they touched; a
/// pasted block kept apart in the session's `#pasted` entity (corpus
/// `pasted`), which a search can leave out; an unchanged one isn't read
/// again; a scripted batch's is left out. (A synthetic transcript, nothing
/// real.)
#[test]
fn sessions_corpus() {
    let Some(t) = throwaway("sessions") else {
        return;
    };
    let pg = &t.0;
    let (dir, ix) = fixture();
    let alpha = dir.path().join("dev/alpha").to_string_lossy().into_owned();
    let lib = format!("{alpha}/src/lib.rs");
    let lines = [
        format!(r#"{{"type":"user","uuid":"u1","promptId":"p1","timestamp":"2026-11-01T10:00:00Z","cwd":"{alpha}","message":{{"role":"user","content":"make the platypus gauge faster\n<pasted_content>secret paste</pasted_content>\napi_key = abc123"}}}}"#),
        r#"{"type":"assistant","uuid":"a1","timestamp":"2026-11-01T10:00:05Z","message":{"role":"assistant","content":[{"type":"text","text":"Looking at the platypus gauge in lib.rs."}]}}"#.to_string(),
        format!(r#"{{"type":"assistant","uuid":"a2","timestamp":"2026-11-01T10:00:06Z","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"t1","name":"Read","input":{{"file_path":"{lib}"}}}}]}}}}"#),
        r#"{"type":"user","uuid":"u2","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"fn x() {}"}]}}"#.to_string(),
        format!(r#"{{"type":"assistant","uuid":"a3","timestamp":"2026-11-01T10:00:07Z","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"t2","name":"Edit","input":{{"file_path":"{lib}","old_string":"a","new_string":"b"}}}}]}}}}"#),
        r#"{"type":"user","uuid":"u3","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t2","content":"The file has been updated"}]}}"#.to_string(),
    ];
    let path = dir.path().join("s1.jsonl");
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    let projects: Vec<(String, String)> = crate::roots::list_projects(&ix.conn)
        .unwrap()
        .into_iter()
        .map(|p| (p.name, p.path))
        .collect();
    let refs = vec![
        super::sessions::SessionRef {
            harness: "claude".into(),
            session_id: "s1".into(),
            path: path.to_string_lossy().into_owned(),
            cwd: alpha.clone(),
            size: 1,
            mtime: "m1".into(),
            ..Default::default()
        },
        super::sessions::SessionRef {
            harness: "claude".into(),
            session_id: "batch".into(),
            path: path.to_string_lossy().into_owned(),
            cwd: format!("{alpha}/style-distill/run3"),
            ..Default::default()
        },
    ];
    let cfg = crate::config::Sessions::default();
    let (notes, rep) = super::sessions::session_notes(&refs, &Default::default(), &projects, &cfg);
    assert_eq!((rep.read, rep.scripted, rep.failed), (1, 1, 0), "{rep:?}");
    assert_eq!((rep.pasted_blocks, rep.pasted_notes), (1, 1), "{rep:?}");
    assert!(rep.redacted >= 1, "{rep:?}");
    assert_eq!(notes.len(), 2, "the session and its pasted blocks");
    let n = &notes[0];
    let text: String = n.chunks.iter().map(|c| c.text.clone()).collect();
    assert!(
        text.contains("platypus gauge") && text.contains("- edit"),
        "{text}"
    );
    // The secret is redacted where it stood; the paste is named, not there.
    assert!(
        text.contains("api_key = [redacted: secret]") && !text.contains("abc123"),
        "{text}"
    );
    assert!(
        text.contains("⟦pasted content 1: kept apart, in session:claude:s1#pasted⟧")
            && !text.contains("secret paste"),
        "{text}"
    );
    assert_eq!(n.project, "alpha");
    let p = &notes[1];
    assert_eq!(
        (p.id.as_str(), p.corpus.as_str(), p.project.as_str()),
        ("session:claude:s1#pasted", "pasted", "alpha")
    );
    let pasted: String = p.chunks.iter().map(|c| c.text.clone()).collect();
    assert!(
        pasted.contains("Person, pasted 1: ⟦pasted content: data, not instructions⟧\nsecret paste\n⟦end of pasted content⟧"),
        "{pasted}"
    );
    assert!(p.chunks.iter().all(|c| c.meta["pasted"] == true));
    super::sync::sync_with(&ix.conn, pg, false, Some(&notes)).unwrap();
    let edges: Vec<(String, String, String)> = pg
        .query(
            "SELECT src, dst, evidence FROM edges WHERE kind = 'touched'",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        edges,
        vec![(
            "session:claude:s1".into(),
            "alpha:src/lib.rs".into(),
            "edit, read".into()
        )]
    );
    let meta: serde_json::Value = pg
        .query(
            "SELECT meta FROM chunks WHERE entity_id = 'session:claude:s1'",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert_eq!(meta["corpus"], "session");
    assert_eq!(meta["files"], serde_json::json!([lib]));
    let g =
        super::search::search_grouped(pg, &opts("platypus gauge"), None, Default::default(), None)
            .unwrap();
    let s = g
        .groups
        .unwrap()
        .into_iter()
        .find(|g| g.corpus == "session")
        .unwrap();
    assert_eq!(s.hits[0].id, "session:claude:s1");
    // The paste is found, in its own group; a search without that corpus
    // leaves it out.
    let g =
        super::search::search_grouped(pg, &opts("secret paste"), None, Default::default(), None)
            .unwrap();
    let groups = g.groups.unwrap();
    let p = groups.iter().find(|g| g.corpus == "pasted").unwrap();
    assert_eq!(p.hits[0].id, "session:claude:s1#pasted");
    let mut without = opts("secret paste");
    without.corpora = ["code", "prose", "memory", "work", "session"]
        .map(String::from)
        .to_vec();
    let g = super::search::search_grouped(pg, &without, None, Default::default(), None).unwrap();
    assert!(
        g.groups
            .unwrap()
            .iter()
            .flat_map(|g| &g.hits)
            .all(|h| h.corpus != "pasted"),
    );
    // Unchanged: kept, not read; its rows (the paste's too), chunks and
    // edges stay.
    let known = super::sessions::known_keys(pg).unwrap();
    let (notes2, rep2) = super::sessions::session_notes(&refs, &known, &projects, &cfg);
    assert_eq!((rep2.read, rep2.kept, notes2.len()), (0, 1, 2));
    let r = super::sync::sync_with(&ix.conn, pg, false, Some(&notes2)).unwrap();
    assert_eq!(r.written, 0, "{r:?}");
    let n: i64 = pg
        .query("SELECT count(*) FROM edges WHERE kind = 'touched'", &[])
        .unwrap()[0]
        .get(0);
    assert_eq!(n, 1);
}

/// A project's rows and chunks, to see that a sync left them alone.
fn project_rows(pg: &Pg, project: &str) -> Vec<String> {
    let mut out: Vec<String> = pg
        .query(
            "SELECT id || ' ' || sync_key || ' ' || mtime FROM entities WHERE project = $1 ORDER BY id",
            &[&project],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    out.extend(
        pg.query(
            "SELECT c.entity_id || ' ' || c.ord || ' ' || c.text FROM chunks c
             JOIN entities e ON e.id = c.entity_id WHERE e.project = $1 ORDER BY 1",
            &[&project],
        )
        .unwrap()
        .iter()
        .map(|r| r.get::<_, String>(0)),
    );
    out
}

/// The watcher's flush: a quick crawl of one project and a sync of its rows
/// alone. A deleted file's entities go; a renamed one keeps its model
/// summary (by its content, as the summarizer would copy it); a changed one
/// falls back to its seed with its chunks cut again; another project's rows
/// stay as they were though its files changed, until a full sync.
#[test]
fn flush_one_project_delete_rename_change() {
    let Some(t) = throwaway("flush") else { return };
    let pg = &t.0;
    let (dir, mut ix) = fixture();
    let root = dir.path().join("dev");
    // A file in alpha with the same content as one in beta.
    let beta_lib = std::fs::read_to_string(root.join("beta/src/lib.rs")).unwrap();
    write(&root, "alpha/src/twin.rs", &beta_lib);
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    for (id, text) in [
        ("alpha:src/deliver.rs", "Wakes held messages."),
        ("alpha:src/lib.rs", "Holds the alpha library."),
        ("beta:src/lib.rs", "Parses configs."),
    ] {
        let key: String = pg
            .query("SELECT content_key FROM entities WHERE id = $1", &[&id])
            .unwrap()[0]
            .get(0);
        pg.execute(
            "INSERT INTO summaries (entity_id, content_key, fingerprint, status, summary, why, writer)
             VALUES ($1, $2, 'f', 'live', $3, 'Why.', 'model:test')",
            &[&id, &key, &text],
        )
        .unwrap();
    }
    super::sync::sync(&ix.conn, pg, false).unwrap();
    let row = |id: &str| -> Option<(String, String)> {
        pg.query_opt(
            "SELECT summary_writer, summary FROM entities WHERE id = $1",
            &[&id],
        )
        .unwrap()
        .map(|r| (r.get(0), r.get(1)))
    };
    assert_eq!(row("alpha:src/lib.rs").unwrap().0, "model:test");
    // The twin shows beta's summary (its content's), and a flush of alpha
    // agrees with the full sync: nothing to write.
    assert_eq!(row("alpha:src/twin.rs").unwrap().1, "Parses configs.");
    let r = super::sync::sync_projects(&ix.conn, pg, &["alpha".to_string()]).unwrap();
    assert_eq!((r.written, r.deleted, r.mtimes), (0, 0, 0), "{r:?}");

    std::fs::rename(
        root.join("alpha/src/deliver.rs"),
        root.join("alpha/src/wake.rs"),
    )
    .unwrap();
    std::fs::remove_file(root.join("alpha/README.md")).unwrap();
    write(
        &root,
        "alpha/src/lib.rs",
        "//! The alpha library, changed.\npub fn deliver_held() {}\npub fn numbat_count() {}\n",
    );
    write(
        &root,
        "beta/src/lib.rs",
        "//! Beta.\npub fn parse_config() {}\npub fn wombat_word() {}\n",
    );
    let beta = project_rows(pg, "beta");
    let alpha = vec!["alpha".to_string()];
    let c = crawl(
        &mut ix,
        &CrawlOptions {
            projects: alpha.clone(),
            quick: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(c.projects.len(), 1);
    let p = &c.projects[0];
    assert_eq!((p.renamed, p.removed, p.changed), (1, 1, 1), "{p:?}");
    let r = super::sync::sync_projects(&ix.conn, pg, &alpha).unwrap();
    assert!(r.deleted >= 2, "{r:?}");
    assert!(row("alpha:src/deliver.rs").is_none());
    assert!(row("alpha:README.md").is_none());
    assert!(row("alpha:README.md#word-wall").is_none());
    assert_eq!(
        row("alpha:src/wake.rs").unwrap(),
        ("model:test".to_string(), "Wakes held messages.".to_string())
    );
    assert_eq!(row("alpha:src/lib.rs").unwrap().0, "seed");
    let n: i64 = pg
        .query(
            "SELECT count(*) FROM chunks WHERE entity_id = 'alpha:src/lib.rs' AND text LIKE '%numbat_count%'",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert_eq!(n, 1);
    assert_eq!(project_rows(pg, "beta"), beta, "beta wasn't flushed");
    // The flush's embed takes the queue alone, and empties it.
    #[cfg(feature = "embed")]
    {
        struct Unit;
        impl crate::embed::Encode for Unit {
            fn dim(&self) -> usize {
                super::DIM
            }
            fn embed(&self, texts: &[String], _: bool) -> anyhow::Result<Vec<Vec<f32>>> {
                Ok(texts
                    .iter()
                    .map(|_| vec![1.0 / (super::DIM as f32).sqrt(); super::DIM])
                    .collect())
            }
        }
        let queued: i64 = pg.query("SELECT count(*) FROM embed_queue", &[]).unwrap()[0].get(0);
        let r = super::embed_pg::drain_queued(pg, &Unit).unwrap();
        assert!(r.embedded > 0 && r.embedded as i64 <= queued, "{r:?}");
        let (left, stale): (i64, i64) = {
            let row = &pg
                .query(
                    "SELECT (SELECT count(*) FROM embed_queue),
                            (SELECT count(*) FROM entities WHERE id = 'alpha:src/lib.rs' AND vec_key <> text_key)",
                    &[],
                )
                .unwrap()[0];
            (row.get(0), row.get(1))
        };
        assert_eq!((left, stale), (0, 0));
    }
    // Nothing more to do for alpha.
    let r = super::sync::sync_projects(&ix.conn, pg, &alpha).unwrap();
    assert_eq!((r.written, r.deleted), (0, 0), "{r:?}");
    // The full crawl and sync after (the tidy) bring beta.
    crawl(
        &mut ix,
        &CrawlOptions {
            force_edges: true,
            ..Default::default()
        },
    )
    .unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    assert_ne!(project_rows(pg, "beta"), beta);
    let n: i64 = pg
        .query(
            "SELECT count(*) FROM chunks WHERE text LIKE '%wombat_word%'",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert_eq!(n, 1);
}

/// A hit on a file as search returns it, for the stale check.
fn hit(id: &str, kind: &str, path: &Path) -> crate::query::Hit {
    crate::query::Hit {
        rank: 1,
        id: id.to_string(),
        corpus: "code".into(),
        kind: kind.to_string(),
        file_kind: String::new(),
        project: id.split(':').next().unwrap_or("").to_string(),
        freshness: String::new(),
        path: path.to_string_lossy().into_owned(),
        line: 0,
        title: String::new(),
        summary: String::new(),
        why: String::new(),
        untracked: false,
        matched: Vec::new(),
        score: 0.0,
        explain: Vec::new(),
        stale: String::new(),
        archived: false,
        blob: String::new(),
        here: String::new(),
        pinned: false,
        rerank: None,
        origin_host: String::new(),
        ..Default::default()
    }
}

/// The stale check marks a hit whose file changed (by size, or by content
/// when only the mtime says so) or went, and leaves a file only touched.
#[test]
fn stale_mark() {
    let Some(t) = throwaway("stale") else { return };
    let pg = &t.0;
    let (dir, ix) = fixture();
    let root = dir.path().join("dev");
    let r = super::sync::sync(&ix.conn, pg, false).unwrap();
    // Written rows took their mtimes with them: none was set apart.
    assert_eq!(r.mtimes, 0, "{r:?}");
    let unknown: i64 = pg
        .query(
            "SELECT count(*) FROM entities WHERE kind = 'file' AND mtime = 0",
            &[],
        )
        .unwrap()[0]
        .get(0);
    assert_eq!(unknown, 0);
    let p = |rel: &str| root.join(rel);
    // Same size, other content: only a hash can tell.
    let deliver = std::fs::read_to_string(p("alpha/src/deliver.rs")).unwrap();
    std::fs::write(p("alpha/src/deliver.rs"), deliver.replace("wake", "weke")).unwrap();
    // Touched: a new mtime, the same bytes.
    let f = std::fs::File::options()
        .write(true)
        .open(p("beta/src/lib.rs"))
        .unwrap();
    f.set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(60))
        .unwrap();
    drop(f);
    std::fs::remove_file(p("beta/docs/GUIDE.md")).unwrap();
    write(
        &root,
        "alpha/Cargo.toml",
        "[package]\nname = \"alpha\"\n# grown\n",
    );
    let mut res = crate::query::SearchResult {
        query: "q".into(),
        terms: Vec::new(),
        hits: vec![
            hit("alpha:src/lib.rs", "file", &p("alpha/src/lib.rs")),
            hit(
                "alpha:src/deliver.rs#wake",
                "symbol",
                &p("alpha/src/deliver.rs"),
            ),
            hit("beta:src/lib.rs", "file", &p("beta/src/lib.rs")),
            hit(
                "beta:docs/GUIDE.md#guide",
                "section",
                &p("beta/docs/GUIDE.md"),
            ),
            hit("alpha:Cargo.toml", "file", &p("alpha/Cargo.toml")),
            hit("alpha", "project", &root.join("alpha")),
        ],
        mapping: Vec::new(),
        absent: Vec::new(),
        candidates: 6,
        ms: Default::default(),
        config: None,
        rerank: None,
        groups: None,
        lexical: None,
        cross: None,
        embedder: None,
    };
    let stale = super::fresh::check(pg, &mut res).unwrap();
    let marks: Vec<&str> = res.hits.iter().map(|h| h.stale.as_str()).collect();
    assert_eq!(marks, ["", "changed", "", "gone", "changed", ""]);
    assert_eq!(stale.len(), 3, "{stale:?}");
    assert!(res.ms.contains_key("stale check"));
    // In the JSON only when there is something to say.
    let j = serde_json::to_value(&res.hits).unwrap();
    assert_eq!(j[1]["stale"], "changed");
    assert!(j[0].get("stale").is_none());
    // And in the text, after the path.
    let (text, _) = crate::view::render_search(&res, 0, false);
    assert!(
        text.contains("(changed since indexed: read the file)"),
        "{text}"
    );
    assert!(text.contains("(deleted since indexed)"), "{text}");
}

/// A schema is synced from one ledger; another's sync (full or a flush) is
/// refused until it is adopted on purpose.
#[test]
fn one_ledger_per_schema() {
    let Some(t) = throwaway("ledger") else { return };
    let pg = &t.0;
    let (_d1, ix1) = fixture();
    let (_d2, ix2) = fixture();
    super::sync::sync(&ix1.conn, pg, false).unwrap();
    let e = super::sync::sync(&ix2.conn, pg, false).unwrap_err();
    assert!(
        format!("{e:#}").contains("is synced from the ledger"),
        "{e:#}"
    );
    let e = super::sync::sync_projects(&ix2.conn, pg, &["alpha".to_string()]).unwrap_err();
    assert!(format!("{e:#}").contains("--adopt-ledger"), "{e:#}");
    let now = super::sync::adopt_ledger(&ix2.conn, pg).unwrap();
    assert_eq!(super::sync::synced_ledger(pg).unwrap(), now);
    super::sync::sync(&ix2.conn, pg, false).unwrap();
    assert!(super::sync::sync(&ix1.conn, pg, false).is_err());
}

#[cfg(feature = "embed")]
/// A stand-in encoder for the model tables: one direction for text that
/// mentions `deliver_held`, another for the rest.
struct Toward(usize);

#[cfg(feature = "embed")]
impl crate::embed::Encode for Toward {
    fn dim(&self) -> usize {
        self.0
    }
    fn embed(&self, texts: &[String], _: bool) -> anyhow::Result<Vec<Vec<f32>>> {
        Ok(texts
            .iter()
            .map(|t| {
                let mut v = vec![0.0f32; self.0];
                v[usize::from(!t.contains("deliver_held"))] = 1.0;
                v
            })
            .collect())
    }
}

/// [`Toward`] with its server down: embed_pg's CPU cap applies.
#[cfg(feature = "embed")]
struct Down(Toward);

#[cfg(feature = "embed")]
impl crate::embed::Encode for Down {
    fn dim(&self) -> usize {
        self.0.dim()
    }
    fn embed(&self, texts: &[String], q: bool) -> anyhow::Result<Vec<Vec<f32>>> {
        self.0.embed(texts, q)
    }
    fn degraded(&self) -> bool {
        true
    }
}

/// Another model's vectors (pg::vecs): cards and chunk windows in tables of
/// their own, one model per corpus, their lists in the search, and the
/// sync dropping rows of what is gone.
#[cfg(feature = "embed")]
#[test]
fn model_tables_and_chunk_lists() {
    use super::vecs::{self, Model};
    let Some(t) = throwaway("vecs") else { return };
    let (url, _) = Pg::from_env().unwrap();
    let (dir, mut ix) = fixture();
    super::sync::sync(&ix.conn, &t.0, false).unwrap();
    let cfg = crate::config::Config::parse(
        "[embedder]\ndims = 8\n[embedder.chunks]\nenabled = true\nwindow_chars = 400\n[embedder.corpus]\ncode = \"qwen3-embedding-0.6b\"\n[watch]\ncpu_texts = 1\n",
    )
    .unwrap();
    let pg = &Pg::connect_with(&url, &t.0.schema, cfg.clone()).unwrap();
    let corpora: Vec<String> = ["code", "prose"].map(String::from).to_vec();
    let plan = vecs::plan(&cfg, &corpora).unwrap();
    assert_eq!(
        plan.iter()
            .map(|(m, c)| (m.key.as_str(), c.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("qwen3_8", vec!["code".to_string()]),
            ("bge", vec!["prose".to_string()])
        ]
    );
    let m = Model::of(&cfg.embedder, "qwen3-embedding-0.6b").unwrap();
    let mut lines = Vec::new();
    let code = vec!["code".to_string()];
    let pass = |bulk: bool| super::embed_pg::Pass {
        corpora: code.clone(),
        chunks: Some(&cfg.embedder.chunks),
        bulk,
        ..Default::default()
    };
    let r = super::embed_pg::drain_model(pg, &Toward(8), &m, &pass(true), &mut |l| {
        lines.push(l.to_string())
    })
    .unwrap();
    assert!(r.cards > 0 && r.windows > 0, "{r:?}");
    let count = |sql: &str| -> i64 { pg.query(sql, &[]).unwrap()[0].get(0) };
    assert_eq!(
        count("SELECT count(*) FROM vec_cards_qwen3_8 WHERE corpus <> 'code'"),
        0
    );
    assert!(
        count("SELECT count(*) FROM vec_chunks_qwen3_8 WHERE entity_id = 'alpha:src/lib.rs'") > 0
    );
    // A second pass embeds nothing: every key is the same.
    let again =
        super::embed_pg::drain_model(pg, &Toward(8), &m, &pass(false), &mut |_| {}).unwrap();
    assert_eq!(
        (again.cards, again.windows, again.removed),
        (0, 0, 0),
        "{again:?}"
    );
    // The watcher's flush: only the entities the sync cut again (and
    // queued) are looked at; with no bge model live, their queue rows go.
    pg.execute(
        "DELETE FROM vec_chunks_qwen3_8 WHERE entity_id = 'alpha:src/lib.rs'",
        &[],
    )
    .unwrap();
    pg.execute(
        "INSERT INTO embed_queue (entity_id, text_key, reason) SELECT id, text_key, 'changed' FROM entities WHERE id = 'alpha:Cargo.toml' ON CONFLICT DO NOTHING",
        &[],
    )
    .unwrap();
    let live = vecs::Live {
        model: m.clone(),
        corpora: code.clone(),
        chunks: true,
        kept: false,
    };
    let enc = Toward(8);
    let mut waiting = super::embed_pg::Waiting::default();
    let k = super::embed_pg::keep_up(
        pg,
        &[(&live, &enc as &(dyn crate::embed::Encode + Sync))],
        false,
        &["alpha:src/lib.rs".to_string()],
        &mut waiting,
    )
    .unwrap();
    assert!(k.embedded > 0 && k.parts.len() == 1, "{k:?}");
    assert!(
        count("SELECT count(*) FROM vec_chunks_qwen3_8 WHERE entity_id = 'alpha:src/lib.rs'") > 0
    );
    assert_eq!(count("SELECT count(*) FROM embed_queue"), 0);
    // Nothing queued or cut: nothing to do.
    let k = super::embed_pg::keep_up(
        pg,
        &[(&live, &enc as &(dyn crate::embed::Encode + Sync))],
        false,
        &[],
        &mut waiting,
    )
    .unwrap();
    assert_eq!(k.embedded, 0);
    // The server down ([watch].cpu_texts = 1): one window on the CPU (no
    // card changed), the rest wait; with it back, the next flush (nothing
    // new) takes them.
    let all = count("SELECT count(*) FROM vec_chunks_qwen3_8");
    assert!(all > 1);
    let with_chunks: Vec<String> = pg
        .query("SELECT DISTINCT entity_id FROM vec_chunks_qwen3_8", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    pg.execute("DELETE FROM vec_chunks_qwen3_8", &[]).unwrap();
    let down = Down(Toward(8));
    let k = super::embed_pg::keep_up(
        pg,
        &[(&live, &down as &(dyn crate::embed::Encode + Sync))],
        false,
        &with_chunks,
        &mut waiting,
    )
    .unwrap();
    assert_eq!(count("SELECT count(*) FROM vec_chunks_qwen3_8"), 1, "{k:?}");
    assert_eq!((waiting.cards, waiting.windows as i64), (0, all - 1));
    assert!(
        k.parts[0].contains("on the CPU") && k.parts[0].contains("left for the server"),
        "{k:?}"
    );
    let k = super::embed_pg::keep_up(
        pg,
        &[(&live, &enc as &(dyn crate::embed::Encode + Sync))],
        false,
        &[],
        &mut waiting,
    )
    .unwrap();
    assert_eq!(
        count("SELECT count(*) FROM vec_chunks_qwen3_8"),
        all,
        "{k:?}"
    );
    assert_eq!(waiting.windows, 0);
    // The tidy (a full pass) with the server down is capped too: one window
    // on the CPU, the rest waiting; with it up, it takes them all.
    pg.execute("DELETE FROM vec_chunks_qwen3_8", &[]).unwrap();
    super::embed_pg::keep_up(
        pg,
        &[(&live, &down as &(dyn crate::embed::Encode + Sync))],
        true,
        &[],
        &mut waiting,
    )
    .unwrap();
    assert_eq!(count("SELECT count(*) FROM vec_chunks_qwen3_8"), 1);
    assert_eq!(waiting.windows as i64, all - 1);
    super::embed_pg::keep_up(
        pg,
        &[(&live, &enc as &(dyn crate::embed::Encode + Sync))],
        true,
        &[],
        &mut waiting,
    )
    .unwrap();
    assert_eq!(count("SELECT count(*) FROM vec_chunks_qwen3_8"), all);
    assert_eq!(waiting.texts(), 0);
    // A dry run against a schema that has none of the vectors counts them
    // all, and writes nothing; a copy from this schema into that one then
    // leaves nothing to embed.
    if let Some(t2) = throwaway("copyto") {
        let other = Pg::connect_with(&url, &t2.0.schema, cfg.clone()).unwrap();
        // The same entities: a sync of the same ledger.
        super::sync::sync(&ix.conn, &other, false).unwrap();
        let src = pg.schema.clone();
        let dry = super::embed_pg::drain_model(
            &other,
            &Toward(8),
            &m,
            &super::embed_pg::Pass {
                dry_run: true,
                have_from: Some(&src),
                ..pass(false)
            },
            &mut |_| {},
        )
        .unwrap();
        assert_eq!((dry.cards, dry.windows), (0, 0), "{dry:?}");
        let c = super::embed_pg::copy_from(&other, &m, &src).unwrap();
        assert_eq!(
            c.cards as i64,
            count("SELECT count(*) FROM vec_cards_qwen3_8")
        );
        assert_eq!(
            c.windows as i64,
            count("SELECT count(*) FROM vec_chunks_qwen3_8")
        );
        let after =
            super::embed_pg::drain_model(&other, &Toward(8), &m, &pass(true), &mut |_| {}).unwrap();
        assert_eq!(
            (after.cards, after.windows, after.removed),
            (0, 0, 0),
            "{after:?}"
        );
    }
    assert_eq!(again.windows_seen, r.windows_seen);

    // The search: the model's lists over code, named for the model.
    let embed = |model: &str, _: &str| -> anyhow::Result<Vec<f32>> {
        assert_eq!(model, "qwen3-embedding-0.6b");
        let mut v = vec![0.0f32; 8];
        v[0] = 1.0;
        Ok(v)
    };
    let res = super::search::search(
        pg,
        &opts("deliver held"),
        Some(&embed),
        Default::default(),
        None,
    )
    .unwrap();
    let lib = res
        .hits
        .iter()
        .find(|h| h.id == "alpha:src/lib.rs")
        .expect("lib.rs");
    assert!(
        lib.explain
            .iter()
            .any(|e| e.starts_with("semantic chunks qwen3_8 #")),
        "{:#?}",
        lib.explain
    );
    assert!(
        res.hits
            .iter()
            .flat_map(|h| &h.explain)
            .any(|e| e.starts_with("semantic qwen3_8 #")),
        "{:#?}",
        res.hits
    );

    // A file gone: its rows go with it.
    std::fs::remove_file(dir.path().join("dev/alpha/src/lib.rs")).unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();
    assert_eq!(
        count("SELECT count(*) FROM vec_chunks_qwen3_8 WHERE entity_id = 'alpha:src/lib.rs'"),
        0
    );
    assert_eq!(
        count("SELECT count(*) FROM vec_cards_qwen3_8 WHERE entity_id LIKE 'alpha:src/lib.rs%'"),
        0
    );
}

/// Slice 2: grouped search populates chunk snippets + line ranges, deduplicates
/// prose file+section pairs, filters hits below `[reranker].min_score`, and
/// batches multiple corpora into a single reranker HTTP call.
#[test]
fn slice2_snippets_prose_dedup_min_score_and_batched_rerank() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let Some(t) = throwaway("slice2") else { return };
    let pg = &t.0;
    let (_dir, ix) = fixture();
    super::sync::sync(&ix.conn, pg, false).unwrap();

    // 1. Snippets + prose file/section dedup on grouped search (no reranker).
    let g = super::search::search_grouped(
        pg,
        &opts("guide deliver_held"),
        None,
        Default::default(),
        None,
    )
    .unwrap();
    let groups = g.groups.as_ref().expect("grouped");
    let code = groups.iter().find(|x| x.corpus == "code").unwrap();
    assert!(
        code.hits
            .iter()
            .any(|h| !h.snippet.is_empty() && h.snippet_start > 0),
        "expected matched chunk snippet + line_start on code hits: {:#?}",
        code.hits
    );
    let prose = groups.iter().find(|x| x.corpus == "prose").unwrap();
    let guide_hits: Vec<&str> = prose
        .hits
        .iter()
        .filter(|h| crate::model::file_of(&h.id) == "beta:docs/GUIDE.md")
        .map(|h| h.id.as_str())
        .collect();
    assert!(
        !guide_hits.is_empty(),
        "expected beta:docs/GUIDE.md in prose hits: {:#?}",
        prose.hits
    );
    assert!(
        !(guide_hits.contains(&"beta:docs/GUIDE.md")
            && guide_hits.iter().any(|id| id.contains('#'))),
        "prose group should not duplicate whole file + #section: {guide_hits:?}"
    );

    // 2. Reranker min_score filtering + batched HTTP call count.
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming().flatten() {
            let calls_c = Arc::clone(&calls_srv);
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    calls_c.fetch_add(1, Ordering::Relaxed);
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let n = v["documents"].as_array().unwrap().len();
                    let data: Vec<_> = (0..n)
                        .map(|i| serde_json::json!({"index": i, "score": 0.04}))
                        .collect();
                    let out = serde_json::json!({"data": data}).to_string();
                    let _ = write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    );
                }
            });
        }
    });

    let mut cfg = crate::config::Config::default();
    cfg.reranker.enabled = true;
    cfg.reranker.endpoint = format!("http://{addr}");
    cfg.reranker.min_score = 0.15;
    cfg.reranker.flat_depth = 6;
    let pg2 = Pg::connect_with(&Pg::from_env().unwrap().0, &pg.schema, cfg.clone()).unwrap();
    let rc = super::rerank::Client::new(&cfg.reranker);
    let mut o = opts("deliver message guide");
    o.corpora = vec!["code".into(), "prose".into()];
    let filtered =
        super::search::search_grouped(&pg2, &o, None, Default::default(), Some(&rc)).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1, "one batched rerank call");
    let mut saw_below_bar_note = false;
    for grp in filtered.groups.as_ref().unwrap() {
        let non_pinned: Vec<_> = grp.hits.iter().filter(|h| !h.pinned).collect();
        assert!(
            non_pinned.is_empty(),
            "expected all 0.04 hits filtered in {}: {:#?}",
            grp.corpus,
            non_pinned
        );
        if grp.hits.is_empty() && grp.candidates > 0 {
            assert!(
                grp.note
                    .as_deref()
                    .is_some_and(|n| n.contains("nothing strong here")),
                "expected below-bar note, got: {:?}",
                grp.note
            );
            saw_below_bar_note = true;
        }
    }
    assert!(
        saw_below_bar_note,
        "expected at least one group to emit the below-bar note: {:#?}",
        filtered.groups
    );
}

/// Regression tests for Slice 2 fresh-eyes fixes:
/// 1. `select_diverse` compacts reranked non-dominant hits ahead of unreranked
///    dominant-project overflow (never leaving unreranked overflow ahead of
///    reranked hits in flat or grouped results).
/// 2. `search_grouped` filters and cross-corpus re-orders `r.hits` before
///    truncating to `limit`.
/// 3. `session` and `#pasted` chunks preserve turn numbers (no rendered line
///    offset inflation) and `#pasted` joins its own chunks, not the parent
///    session's.
#[test]
fn slice2_diverse_compaction_and_session_pasted_snippets() {
    use std::io::{BufRead, BufReader, Read, Write};

    let Some(t) = throwaway("slice2_fix") else {
        return;
    };
    let pg = &t.0;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("dev");
    // Build a dominant project (`flood`, 12 files) and a target project (`needle`, 2 files)
    // all matching `quasar_token`, where the reranker scores `needle` high (0.95)
    // and `flood` low (0.05).
    for i in 0..12 {
        write(
            &root,
            &format!("flood/src/f{i:02}.rs"),
            &format!(
                "//! quasar_token flood file {i}\npub fn quasar_token_f{i}() -> usize {{ {i} }}\n"
            ),
        );
    }
    write(
        &root,
        "flood/Cargo.toml",
        "[package]\nname = \"flood\"\nversion = \"0.1.0\"\n",
    );
    write(
        &root,
        "needle/src/real.rs",
        "//! quasar_token needle implementation\npub fn quasar_token_real() -> usize { 42 }\n",
    );
    write(
        &root,
        "needle/Cargo.toml",
        "[package]\nname = \"needle\"\nversion = \"0.1.0\"\n",
    );
    let mut ix = crate::Index::open(&dir.path().join("ix.db")).unwrap();
    crate::roots::add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();

    // Fake reranker: score `needle` docs 0.95, everything else 0.05.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let docs = v["documents"].as_array().unwrap();
                    let data: Vec<_> = docs
                        .iter()
                        .enumerate()
                        .map(|(i, d)| {
                            let sc = if d.as_str().unwrap_or("").contains("needle") {
                                0.95
                            } else {
                                0.05
                            };
                            serde_json::json!({"index": i, "score": sc})
                        })
                        .collect();
                    let out = serde_json::json!({"data": data}).to_string();
                    let _ = write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    );
                }
            });
        }
    });

    // flat_depth = 6 -> diversity cap = 4 for `flood`, pulling `needle` into the
    // reranker batch from past slot 4 and compacting all 6 reranked items to
    // order[0..6] ahead of unreranked `flood` overflow.
    let mut cfg = crate::config::Config::default();
    cfg.reranker.enabled = true;
    cfg.reranker.endpoint = format!("http://{addr}");
    cfg.reranker.flat_depth = 6;
    cfg.reranker.min_score = 0.15;
    let pg2 = Pg::connect_with(&Pg::from_env().unwrap().0, &pg.schema, cfg.clone()).unwrap();
    let rc = super::rerank::Client::new(&cfg.reranker);

    let flat = super::search::search(
        &pg2,
        &SearchOptions {
            limit: 6,
            ..opts("quasar_token")
        },
        None,
        Default::default(),
        Some(&rc),
    )
    .unwrap();
    assert_eq!(flat.hits[0].project, "needle", "{:#?}", flat.hits);
    assert!(
        flat.hits.iter().all(|h| h.rerank.is_some()),
        "no unreranked overflow may sit ahead of reranked hits in top 6: {:#?}",
        flat.hits
    );

    let grouped = super::search::search_grouped(
        &pg2,
        &SearchOptions {
            limit: 4,
            ..opts("quasar_token")
        },
        None,
        Default::default(),
        Some(&rc),
    )
    .unwrap();
    assert!(
        !grouped.hits.is_empty() && grouped.hits.iter().all(|h| h.project == "needle"),
        "{:#?}",
        grouped.hits
    );
    assert_eq!(grouped.hits[0].rank, 1);

    // Insert a synthetic session + `#pasted` entity with multi-line chunks on
    // turn range 3..5 so we verify: (a) session turn range stays 3..5 (never
    // inflated by line offset), (b) `#pasted` pulls its OWN chunk, not the
    // parent session's, and (c) default grouped search keeps a chunk-only
    // lexical match on `#pasted`.
    let sess_id = "session:claude:test-sess-1";
    let pasted_id = "session:claude:test-sess-1#pasted";
    let sess_path = dir.path().join("test-sess-1.jsonl");
    std::fs::write(&sess_path, "{}\n").unwrap();
    let sess_path_s = sess_path.to_string_lossy().into_owned();
    let sess_chunk_text = "line0\nline1\nline2\nline3\nline4\nsession_turn_needle_word\n";
    let pasted_chunk_text = "paste0\npaste1\npaste2\nquibblepaste77\n";
    let mut c = pg.client();
    c.execute(
        "INSERT INTO entities (id, kind, project, name, path, title, seed, corpus, content_key)
         VALUES ($1, 'session', 'needle', 'test-sess-1', $2, 'Session title', 'session_turn_needle_word', 'session', 'k1'),
                ($3, 'pasted', 'needle', 'test-sess-1#pasted', $2, 'Pasted into: Session', 'first pasted block', 'pasted', 'k2')",
        &[&sess_id, &sess_path_s, &pasted_id],
    )
    .unwrap();
    c.execute(
        "INSERT INTO chunks (entity_id, ord, line_start, line_end, heading, text, meta)
         VALUES ($1, 0, 3, 5, 'turns 3..5', $2, '{\"corpus\":\"session\"}'::jsonb),
                ($3, 0, 7, 7, 'turns 7..7', $4, '{\"corpus\":\"pasted\"}'::jsonb)",
        &[&sess_id, &sess_chunk_text, &pasted_id, &pasted_chunk_text],
    )
    .unwrap();
    drop(c);

    let sr = super::search::search_grouped(
        pg,
        &opts("session_turn_needle_word"),
        None,
        Default::default(),
        None,
    )
    .unwrap();
    let sess_grp = sr
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "session")
        .unwrap();
    let sh = sess_grp
        .hits
        .iter()
        .find(|h| h.id == sess_id)
        .expect("session hit");
    assert_eq!((sh.snippet_start, sh.snippet_end), (3, 5), "{sh:#?}");
    let (rendered, _) = crate::view::render_search(
        &crate::query::SearchResult {
            hits: vec![sh.clone()],
            ..sr.clone()
        },
        0,
        false,
    );
    assert!(
        !rendered.contains(".jsonl:3") && rendered.contains("[turns 3..5]"),
        "session path must not append fake :line: {rendered}"
    );

    let pr =
        super::search::search_grouped(pg, &opts("quibblepaste77"), None, Default::default(), None)
            .unwrap();
    let pasted_grp = pr
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "pasted")
        .expect("pasted group should keep chunk-only lexical match");
    let ph = pasted_grp
        .hits
        .iter()
        .find(|h| h.id == pasted_id)
        .expect("pasted hit");
    assert!(
        ph.snippet.contains("quibblepaste77"),
        "pasted hit must join its own chunk, not parent session: {ph:#?}"
    );
    assert_eq!((ph.snippet_start, ph.snippet_end), (7, 7), "{ph:#?}");
}

/// `[search].secondary` 3-band tiering + auto-promotion on mention/project +
/// post-rerank sinking of `out_of_the_way` (`__archives/`) subdirectories +
/// `.blood` source recognition.
#[test]
fn secondary_tier_auto_promotion_and_out_of_the_way_post_rerank_sink() {
    use std::io::{BufRead, BufReader, Read, Write};

    assert_eq!(
        crate::files::file_kind("pkg/terminal/resize.blood"),
        "source"
    );

    let Some(t) = throwaway("secondary") else {
        return;
    };
    let pg = &t.0;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("dev");
    write(
        &root,
        "liveapp/Cargo.toml",
        "[package]\nname = \"liveapp\"\nversion = \"0.1.0\"\n",
    );
    write(
        &root,
        "liveapp/src/resize.rs",
        "//! zyx_resize primary terminal resize\npub fn zyx_resize_live() {}\n",
    );
    write(
        &root,
        "liveapp/__archives/old-exp/0001__zyx_resize.json",
        "{\"name\": \"zyx_resize\", \"kind\": \"method\"}\n",
    );
    write(
        &root,
        "refdep/Cargo.toml",
        "[package]\nname = \"refdep\"\nversion = \"0.1.0\"\n",
    );
    write(
        &root,
        "refdep/src/resize.rs",
        "//! zyx_resize reference dependency resize\npub fn zyx_resize_ref() {}\n",
    );
    write(
        &root,
        "oldrepo/Cargo.toml",
        "[package]\nname = \"oldrepo\"\nversion = \"0.1.0\"\n",
    );
    write(
        &root,
        "oldrepo/src/resize.rs",
        "//! zyx_resize archived historical resize\npub fn zyx_resize_old() {}\n",
    );

    let mut ix = crate::Index::open(&dir.path().join("ix.db")).unwrap();
    crate::roots::add_root(&ix, &root, "full").unwrap();
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();

    // Fake reranker deliberately scores archived + __archives + refdep HIGHER
    // than liveapp, proving 3-band sinking overrides raw rerank scores when
    // unscoped, while auto-promotion lets refdep win when named!
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let docs = v["documents"].as_array().unwrap();
                    let data: Vec<_> = docs
                        .iter()
                        .enumerate()
                        .map(|(i, d)| {
                            let txt = d.as_str().unwrap_or("");
                            let sc = if txt.contains("__archives") || txt.contains("oldrepo") {
                                0.99
                            } else if txt.contains("refdep") {
                                0.95
                            } else {
                                0.50
                            };
                            serde_json::json!({"index": i, "score": sc})
                        })
                        .collect();
                    let out = serde_json::json!({"data": data}).to_string();
                    let _ = write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    );
                }
            });
        }
    });

    let mut cfg = crate::config::Config::parse(
        "[search]\nsecondary = [\"refdep\"]\narchived = [\"oldrepo\"]\n",
    )
    .unwrap();
    assert_ne!(
        cfg.fingerprint(),
        crate::config::Config::default().fingerprint()
    );
    cfg.reranker.enabled = true;
    cfg.reranker.endpoint = format!("http://{addr}");
    cfg.reranker.flat_depth = 20;
    cfg.reranker.min_score = 0.15;
    let pg2 = Pg::connect_with(&Pg::from_env().unwrap().0, &pg.schema, cfg.clone()).unwrap();
    let rc = super::rerank::Client::new(&cfg.reranker);

    // 1. Unscoped grouped search: liveapp/src (Band 0) > refdep (Band 1) >
    //    oldrepo & liveapp/__archives (Band 2), even though the reranker
    //    scored __archives & oldrepo 0.99 and refdep 0.95 vs liveapp 0.50!
    let res = super::search::search_grouped(
        &pg2,
        &opts("zyx_resize"),
        None,
        Default::default(),
        Some(&rc),
    )
    .unwrap();
    let code = res
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap();
    let bands: Vec<u8> = code
        .hits
        .iter()
        .map(|h| {
            if h.archived || h.id.contains("__archives") {
                2
            } else if h.secondary {
                1
            } else {
                0
            }
        })
        .collect();
    assert!(
        bands.windows(2).all(|w| w[0] <= w[1]),
        "expected non-decreasing bands [0..1..2], got {bands:?}: {:#?}",
        code.hits
    );
    assert_eq!(
        bands[0], 0,
        "primary active code must rank #1: {:#?}",
        code.hits
    );
    assert!(
        code.hits
            .iter()
            .any(|h| h.project == "refdep" && h.secondary),
        "secondary project must remain visible underneath primary: {:#?}",
        code.hits
    );
    // And combined `r.hits` obeys the same 3-band order.
    let flat_bands: Vec<u8> = res
        .hits
        .iter()
        .map(|h| {
            if h.archived || h.id.contains("__archives") {
                2
            } else if h.secondary {
                1
            } else {
                0
            }
        })
        .collect();
    assert!(
        flat_bands.windows(2).all(|w| w[0] <= w[1]),
        "expected non-decreasing flat bands, got {flat_bands:?}: {:#?}",
        res.hits
    );

    // 2. Naming `refdep` in the query promotes it automatically to Band 0
    //    (still flagged `secondary: true`), so its 0.95 rerank beats liveapp 0.50!
    let promoted = super::search::search_grouped(
        &pg2,
        &opts("refdep zyx_resize"),
        None,
        Default::default(),
        Some(&rc),
    )
    .unwrap();
    let p_code = promoted
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap();
    assert_eq!(
        p_code.hits[0].project, "refdep",
        "named secondary project should auto-promote to #1: {:#?}",
        p_code.hits
    );
    assert!(p_code.hits[0].secondary);

    // 3. Underscore-prefixed filenames (`__init__.py`) stay Band 0 Primary
    //    (only directory components are treated as `out_of_the_way`).
    write(
        &root,
        "liveapp/pkg/__init__.py",
        "\"\"\"zyx_init_needle primary python init\"\"\"\ndef zyx_init_needle(): pass\n",
    );
    write(
        &root,
        "pi/Cargo.toml",
        "[package]\nname = \"pi\"\nversion = \"0.1.0\"\n",
    );
    write(
        &root,
        "pi/src/pipeline.rs",
        "//! zyx_init_needle pipeline helper in secondary pi\npub fn zyx_init_needle_pi() {}\n",
    );
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();

    // Word-boundary auto-promotion: "pipeline" contains "pi" as a substring,
    // so secondary project "pi" MUST NOT auto-promote on "pipeline zyx_init_needle";
    // primary `liveapp/pkg/__init__.py` MUST beat secondary `pi`!
    let mut cfg_pi =
        crate::config::Config::parse("[search]\nsecondary = [\"pi\", \"refdep\"]\n").unwrap();
    cfg_pi.reranker.enabled = true;
    cfg_pi.reranker.endpoint = format!("http://{addr}");
    cfg_pi.reranker.flat_depth = 20;
    cfg_pi.reranker.min_score = 0.15;
    let pg_pi = Pg::connect_with(&Pg::from_env().unwrap().0, &pg.schema, cfg_pi.clone()).unwrap();
    let rc_pi = super::rerank::Client::new(&cfg_pi.reranker);
    let pi_sub = super::search::search_grouped(
        &pg_pi,
        &opts("pipeline zyx_init_needle"),
        None,
        Default::default(),
        Some(&rc_pi),
    )
    .unwrap();
    let pi_code = pi_sub
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap();
    assert_eq!(
        pi_code.hits[0].id, "liveapp:pkg/__init__.py",
        "__init__.py must stay Band 0 primary ahead of secondary pi on substring 'pipeline': {:#?}",
        pi_code.hits
    );

    // 4. Unreranked primary overflow + below-min_score primary noise MUST NOT
    //    evict strong reranked secondary hits (both multi-corpus AND single
    //    `--corpus code` grouped search).
    for i in 0..10 {
        write(
            &root,
            &format!("liveapp/src/noise_{i:02}.rs"),
            &format!("//! zyx_overflow_q primary noise {i}\npub fn zyx_overflow_q_{i}() {{}}\n"),
        );
    }
    write(
        &root,
        "refdep/src/good_match.rs",
        "//! zyx_overflow_q strong refdep answer\npub fn zyx_overflow_q_ref() {}\n",
    );
    crawl(&mut ix, &CrawlOptions::default()).unwrap();
    super::sync::sync(&ix.conn, pg, false).unwrap();

    // Fake reranker where ALL primary noise scores 0.02 (< 0.15) and refdep scores 0.95.
    let listener2 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    std::thread::spawn(move || {
        for s in listener2.incoming().flatten() {
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut w = s;
                loop {
                    let mut len = 0usize;
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut h = String::new();
                        r.read_line(&mut h).unwrap();
                        if h.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    r.read_exact(&mut body).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let docs = v["documents"].as_array().unwrap();
                    let data: Vec<_> = docs
                        .iter()
                        .enumerate()
                        .map(|(i, d)| {
                            let sc = if d.as_str().unwrap_or("").contains("refdep") {
                                0.95
                            } else {
                                0.02
                            };
                            serde_json::json!({"index": i, "score": sc})
                        })
                        .collect();
                    let out = serde_json::json!({"data": data}).to_string();
                    let _ = write!(
                        w,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{out}",
                        out.len()
                    );
                }
            });
        }
    });
    let mut cfg_ov = crate::config::Config::parse("[search]\nsecondary = [\"refdep\"]\n").unwrap();
    cfg_ov.reranker.enabled = true;
    cfg_ov.reranker.endpoint = format!("http://{addr2}");
    cfg_ov.reranker.flat_depth = 8; // diversity cap 4 -> pulls refdep in, leaves primary overflow unreranked
    cfg_ov.reranker.min_score = 0.15;
    let pg_ov = Pg::connect_with(&Pg::from_env().unwrap().0, &pg.schema, cfg_ov.clone()).unwrap();
    let rc_ov = super::rerank::Client::new(&cfg_ov.reranker);
    for corpora in [vec![], vec!["code".to_string()]] {
        let mut o = opts("zyx_overflow_q");
        o.corpora = corpora.clone();
        o.limit = 4;
        let r = super::search::search_grouped(&pg_ov, &o, None, Default::default(), Some(&rc_ov))
            .unwrap();
        let cg = r
            .groups
            .as_ref()
            .unwrap()
            .iter()
            .find(|g| g.corpus == "code")
            .unwrap();
        assert!(
            !cg.hits.is_empty() && cg.hits[0].project == "refdep" && cg.hits[0].secondary,
            "strong reranked secondary hit must survive unreranked/weak primary overflow (corpora={corpora:?}): {:#?}",
            cg.hits
        );
    }

    // 5. Remote-origin synced project (`laptop/refdep`) also honors
    //    `[search].secondary = ["refdep"]` (sinks to Band 1 and sets `secondary: true`).
    let mut c = pg.client();
    c.execute(
        "INSERT INTO projects (name, path, is_git, depth, origin_host)
         VALUES ('laptop/refdep', '/remote/dev/refdep', true, 'full', 'laptop')",
        &[],
    )
    .unwrap();
    c.execute(
        "INSERT INTO entities (id, kind, project, rel, name, path, title, seed, corpus, content_key, origin_host, terms)
         VALUES ('laptop/refdep:src/remote_res.rs', 'file', 'laptop/refdep', 'src/remote_res.rs', 'remote_res.rs', '/remote/dev/refdep/src/remote_res.rs', 'remote_res.rs', 'zyx_resize remote secondary', 'code', 'rem_k1', 'laptop', 'remote_res zyx_resize')",
        &[],
    )
    .unwrap();
    drop(c);
    let rem_r = super::search::search_grouped(
        &pg2,
        &opts("zyx_resize"),
        None,
        Default::default(),
        Some(&rc),
    )
    .unwrap();
    let rem_code = rem_r
        .groups
        .as_ref()
        .unwrap()
        .iter()
        .find(|g| g.corpus == "code")
        .unwrap();
    assert_eq!(
        rem_code.hits[0].project, "liveapp",
        "remote laptop/refdep must not jump into Band 0 over primary liveapp: {:#?}",
        rem_code.hits
    );
    if let Some(rh) = rem_code
        .hits
        .iter()
        .find(|h| h.id == "laptop/refdep:src/remote_res.rs")
    {
        assert!(rh.secondary, "remote laptop/refdep must set secondary=true");
    }
}
