//! Search on Postgres (docs/INDEX-V2.md, "The pipeline", steps 2 and 3): the
//! candidate lists and their fusion in one statement, then v1's priors.
//!
//! Round trips: the context (projects near the caller, whether vectors
//! exist), the label n-grams, the fused statement, and the hits' details.
//! The fused statement holds every list as a CTE, each also fetched scoped to
//! the caller's project and the projects it depends on (v1's evaluation
//! showed a global cut, before the prior, loses local results):
//!
//! - `lexical`: the entity cards' weighted `tsvector` (names, terms and
//!   labels with `simple` at A; title and summary with `english` at B; seed
//!   and why at C; children's names at D), by `ts_rank_cd`, any word;
//! - `all words`: the same, every word;
//! - `full text`: chunks of files' text (`english` and `simple`), each file
//!   ranked by its best chunk;
//! - `trigram`: `word_similarity` of each term in names, paths and labels;
//! - `semantic`: `card_vec` by cosine on HNSW, iterative scan in relaxed
//!   order, re-sorted through a `MATERIALIZED` CTE;
//! - `label`: the label n-grams that matched part of the query;
//!
//! each ranked `ROW_NUMBER() OVER (ORDER BY score DESC, id)`, then `UNION
//! ALL` and `GROUP BY` for reciprocal rank fusion (k = 60). The same
//! statement finds the pins v1 has (an identifier's definitions, the few
//! files that hold a rare identifier) and the query terms nothing mentions.
//! v1's priors (the caller's project and its dependencies, kind, importance,
//! tests, fixtures, kept-out-of-the-way dirs) and its at-most-two-per-file
//! rule apply in Rust, on the fused list, so `--explain` and `--json` read
//! as v1's.

mod cross_plan;
mod pipeline;
mod rerank;
mod results;
mod retrieve;
mod scoring;
mod sql;

use std::collections::BTreeMap;
use std::time::Instant;

use anyhow::{Result, bail};

use super::Pg;
use crate::query::{FILE_KINDS, SearchOptions, SearchResult};

pub use pipeline::search_grouped;
pub use retrieve::DenseSpec;
pub use sql::{Push, bm25_ctes, fused_sql, projects_under};

// Every number a search tunes on is in crate::config (the runtime TOML):
// the lists' depth, the rarest-term budgets (ranking a chunk detoasts its
// tsvectors, and a common word's 20,000 chunks took most of a second; a
// word common in files' text is common in names and seeds too, so the
// cards' budget reads the same chunk frequencies), the trigram terms, the
// rank weights, RRF's k and each list's weight, and the priors.

/// Normalizes an origin host argument: `"local"` or the hub's own host name
/// maps to `""` (hub-local rows); any other host stays as-is.
pub fn normalize_origin(origin: &str, local_host: &str) -> String {
    let o = origin.trim();
    if o.eq_ignore_ascii_case("local")
        || (!local_host.is_empty() && o.eq_ignore_ascii_case(local_host))
    {
        String::new()
    } else {
        o.to_string()
    }
}

/// The effective `origin_host` SQL gate (`None` = all fleet hosts, `Some("")`
/// = hub-local only, `Some(host)` = synced rows from `host`).
///
/// Explicit `--origin` always wins. Otherwise, `--under` (a filesystem path)
/// automatically qualifies by the caller's origin (`""` for local hub searches,
/// or `caller_host`) so identical `~/dev` trees across devices never
/// collide (`I14`).
pub fn effective_origin(o: &SearchOptions) -> Option<String> {
    if !o.origin.trim().is_empty() {
        return Some(normalize_origin(&o.origin, &o.local_host));
    }
    if !o.under.trim().is_empty() {
        return Some(normalize_origin(&o.caller_host, &o.local_host));
    }
    None
}

/// The corpora a search covers when it names none: what the crawl found.
pub const CRAWLED: &[&str] = &["code", "prose"];

/// The corpora a search covers: its own, else [`CRAWLED`].
fn corpora_of(o: &SearchOptions) -> Vec<String> {
    if o.corpora.is_empty() {
        CRAWLED.iter().map(|s| s.to_string()).collect()
    } else {
        o.corpora.clone()
    }
}

/// Which lexical lists a search fuses: native full text (`fts`, the
/// default), BM25 (`bm25`, ParadeDB's `pg_search`, for the A/B in
/// docs/INDEX-V2.md), or both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Lexical {
    #[default]
    Fts,
    Bm25,
    Both,
}

impl Lexical {
    pub fn parse(s: &str) -> Result<Lexical> {
        Ok(match s {
            "" | "fts" => Lexical::Fts,
            "bm25" => Lexical::Bm25,
            "both" => Lexical::Both,
            _ => bail!("--lexical takes fts, bm25 or both, not {s:?}"),
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Lexical::Fts => "fts",
            Lexical::Bm25 => "bm25",
            Lexical::Both => "both",
        }
    }

    /// What a search runs: `asked` (`--lexical`, `AGENT_INDEX_LEXICAL`) when
    /// given, else `[search].lexical`; `auto` or nothing is bm25 where the
    /// schema has its indexes, fts elsewhere.
    pub fn resolve(pg: &Pg, asked: &str) -> Result<Lexical> {
        let s = if asked.is_empty() {
            pg.cfg.search.lexical.as_str()
        } else {
            asked
        };
        match s {
            "" | "auto" => Ok(if super::schema::has_bm25(pg)? {
                Lexical::Bm25
            } else {
                Lexical::Fts
            }),
            s => Lexical::parse(s),
        }
    }
}

/// The query embedder: (the model's name, the query) to the model's query
/// vector. Called only for a model whose vectors the store has.
pub type QueryEmbed<'a> = &'a dyn Fn(&str, &str) -> Result<Vec<f32>>;

/// A search. `rerank`, when given, reorders each corpus's top candidates
/// after fusion and the priors (crate::config's `[reranker]`).
pub fn search(
    pg: &Pg,
    o: &SearchOptions,
    embed: Option<QueryEmbed>,
    lexical: Lexical,
    rerank: Option<&super::rerank::Client>,
) -> Result<SearchResult> {
    if o.kind == "file" || FILE_KINDS.contains(&o.kind.as_str()) {
        return results::search_files(pg, o, embed, lexical, rerank);
    }
    pipeline::search_entities(pg, o, embed, lexical, rerank, false, None)
}

/// Records a search in `queries` (what was asked, the ids returned, the
/// stages' milliseconds), without waiting for the disk.
pub fn log_query(pg: &Pg, caller: &str, r: &SearchResult) -> Result<()> {
    let ids: Vec<&str> = r.hits.iter().map(|h| h.id.as_str()).collect();
    let mut c = pg.client();
    let mut tx = c.transaction()?;
    tx.batch_execute("SET LOCAL synchronous_commit TO off")?;
    tx.execute(
        // The configuration's fingerprint rides in `ms` (a column of its own
        // would be a migration older binaries refuse).
        "INSERT INTO queries (caller, text, results, ms) VALUES ($1, $2, $3, $4::jsonb || jsonb_build_object('config', $5::text))",
        &[
            &caller,
            &r.query,
            &serde_json::to_value(&ids)?,
            &serde_json::to_value(&r.ms)?,
            &r.config.clone().unwrap_or_default(),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn round1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

/// Accumulates elapsed milliseconds per named search stage.
struct StageTimer {
    ms: BTreeMap<String, f64>,
    t0: Instant,
}

impl StageTimer {
    fn new() -> Self {
        Self {
            ms: BTreeMap::new(),
            t0: Instant::now(),
        }
    }

    fn lap(&mut self, name: &str) {
        *self.ms.entry(name.to_string()).or_insert(0.0) +=
            round1(self.t0.elapsed().as_secs_f64() * 1000.0);
        self.t0 = Instant::now();
    }

    fn into_map(self) -> BTreeMap<String, f64> {
        self.ms
    }
}
