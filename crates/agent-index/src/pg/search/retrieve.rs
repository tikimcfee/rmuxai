//! Retrieval setup and execution for Postgres search: search context, label
//! n-gram matching, dense model specs and query embeddings, and executing the
//! fused statement.

use std::collections::{HashMap, HashSet};

use anyhow::Result;
use serde_json::Value;

use crate::model;
use crate::names;
use crate::pg::{Pg, schema, vec_text, vecs};
use crate::query::{Mapping, SearchOptions};

use super::sql::{FILTER, Push, fused_sql, projects_under};
use super::{Lexical, QueryEmbed, corpora_of, effective_origin};

/// A candidate as the fused statement returns it.
pub(super) struct Cand {
    pub(super) corpus: String,
    pub(super) kind: String,
    pub(super) project: String,
    pub(super) rel: String,
    pub(super) importance: f64,
    pub(super) rrf: f64,
    pub(super) lists: Vec<(String, i64, f64)>,
    pub(super) origin_host: String,
    pub(super) file_content_key: String,
}

/// What a search needs to know before its lists: the projects the caller's
/// depends on, whether any vectors exist, the largest importance, and the
/// projects (to read `--under`, with their `origin_host`).
pub(super) struct Context {
    pub(super) near: HashMap<String, f64>,
    /// bge's card vectors exist (`entities.card_vec`).
    pub(super) vectors: bool,
    /// The search's dense lists (set once the corpora are known).
    pub(super) dense: Vec<DenseSpec>,
    pub(super) max_imp: f64,
    pub(super) projects: Vec<(String, String, String)>,
    /// The projects crawled at full depth (the others hold no files).
    pub(super) full: HashSet<String>,
}

pub(super) fn context(pg: &Pg, caller: &str) -> Result<Context> {
    let lo = format!("{caller}:");
    let hi = format!("{caller};");
    let r = pg
        .query(
            "SELECT ARRAY(SELECT DISTINCT dst FROM edges WHERE kind = 'depends-on'
                          AND $1 <> '' AND (src = $1 OR (src >= $2 AND src < $3))),
                    EXISTS (SELECT 1 FROM meta WHERE key = 'vectors' AND value <> '0'),
                    (SELECT coalesce(max(importance), 0) FROM entities),
                    ARRAY(SELECT name FROM projects ORDER BY name),
                    ARRAY(SELECT path FROM projects ORDER BY name),
                    ARRAY(SELECT name FROM projects WHERE depth <> 'shallow'),
                    ARRAY(SELECT origin_host FROM projects ORDER BY name)",
            &[&caller, &lo, &hi],
        )?
        .into_iter()
        .next()
        .expect("one row");
    let deps: Vec<String> = r.get(0);
    let mut near = HashMap::new();
    if !caller.is_empty() {
        for t in deps {
            let p = model::project_of_id(&t);
            if !p.is_empty() && p != caller {
                near.insert(p.to_string(), pg.cfg.priors.dependency);
            }
        }
        near.insert(caller.to_string(), pg.cfg.priors.own_project);
    }
    let names: Vec<String> = r.get(3);
    let paths: Vec<String> = r.get(4);
    let origins: Vec<String> = r.get(6);
    Ok(Context {
        near,
        vectors: r.get(1),
        dense: Vec::new(),
        max_imp: r.get(2),
        projects: names
            .into_iter()
            .zip(paths)
            .zip(origins)
            .map(|((n, p), o)| (n, p, o))
            .collect(),
        full: r.get::<_, Vec<String>>(5).into_iter().collect(),
    })
}

/// v1's stage 1: labels the query, or a run of its words, answers to. The
/// n-grams go to the database in one statement; the choice (longest first,
/// one row per entity, 25 a gram, words a longer match covered skipped) is
/// v1's.
pub(super) fn label_matches(pg: &Pg, query: &str, o: &SearchOptions) -> Result<Vec<Mapping>> {
    let words: Vec<String> = names::norm(query)
        .split(' ')
        .filter(|w| !w.is_empty())
        .map(str::to_string)
        .collect();
    let mut out: Vec<Mapping> = Vec::new();
    if words.is_empty() {
        return Ok(out);
    }
    let lengths: Vec<usize> = (1..=words.len())
        .rev()
        .filter(|&n| n <= pg.cfg.search.label_max_words || n == words.len())
        .collect();
    let mut grams: Vec<(usize, usize, String, String)> = Vec::new();
    for &n in &lengths {
        for i in 0..=words.len() - n {
            let gram = &words[i..i + n];
            if n == 1 && (words.len() > 1 || names::is_stop(&gram[0]) || gram[0].len() < 3) {
                continue;
            }
            if gram.iter().all(|w| names::is_stop(w)) {
                continue;
            }
            grams.push((i, n, gram.join(" "), gram.concat()));
        }
    }
    if grams.is_empty() {
        return Ok(out);
    }
    let phrases: Vec<String> = grams.iter().map(|g| g.2.clone()).collect();
    let compacts: Vec<String> = grams.iter().map(|g| g.3.clone()).collect();
    let origin_filter = effective_origin(o);
    let rows = pg.query(
        &format!(
            "SELECT g.ord::int8, l.entity_id, l.label, l.kind, l.origin, l.weight, e.importance
             FROM unnest($1::text[], $5::text[]) WITH ORDINALITY AS g(phrase, compact, ord)
             JOIN labels l ON l.norm = g.phrase OR l.compact = g.compact
             JOIN entities e ON e.id = l.entity_id
             WHERE {}
             ORDER BY g.ord, l.entity_id, l.weight DESC, l.label",
            FILTER.replace("$13", "$6").replace("$14", "$7")
        ),
        &[
            &phrases,
            &o.kind,
            &o.project,
            &o.under,
            &compacts,
            &corpora_of(o),
            &origin_filter,
        ],
    )?;
    // Per gram: one row per entity (its best label), by weight then importance.
    // (entity, label, kind, origin, weight, importance) by gram.
    type Hit = (String, String, String, String, f64, f64);
    let mut per: HashMap<usize, Vec<Hit>> = HashMap::new();
    for r in rows {
        let g = r.get::<_, i64>(0) as usize - 1;
        let v = per.entry(g).or_default();
        let id: String = r.get(1);
        if v.iter().any(|x| x.0 == id) {
            continue;
        }
        v.push((id, r.get(2), r.get(3), r.get(4), r.get(5), r.get(6)));
    }
    let mut covered: HashSet<usize> = HashSet::new();
    for (gi, (i, n, phrase, _)) in grams.iter().enumerate() {
        if (*i..i + n).all(|j| covered.contains(&j)) {
            continue;
        }
        let Some(rows) = per.get_mut(&gi) else {
            continue;
        };
        rows.sort_by(|a, b| b.4.total_cmp(&a.4).then_with(|| b.5.total_cmp(&a.5)));
        rows.truncate(pg.cfg.search.labels_per_run);
        if rows.is_empty() {
            continue;
        }
        for j in *i..i + n {
            covered.insert(j);
        }
        let exact = *n == words.len();
        let mut seen = HashSet::new();
        for (entity, label, kind, origin, _, _) in rows.iter() {
            if !seen.insert(entity.clone()) {
                continue;
            }
            out.push(Mapping {
                phrase: phrase.clone(),
                label: label.clone(),
                kind: kind.clone(),
                origin: origin.clone(),
                entity: entity.clone(),
                exact,
            });
        }
    }
    Ok(out)
}

/// Whether a query is one identifier (v1's rule).
pub(super) fn is_identifier(q: &str) -> bool {
    let q = q.trim();
    !q.is_empty()
        && q.chars()
            .next()
            .is_some_and(|c| c.is_alphabetic() || c == '_')
        && q.chars().all(|c| c.is_alphanumeric() || c == '_')
}

/// A dense list of the fused statement: one model's card or chunk vectors
/// over the corpora it serves (crate::pg::vecs).
#[derive(Debug, Clone)]
pub struct DenseSpec {
    /// The model's name (what the query embedder takes).
    pub model: String,
    pub key: String,
    pub dims: usize,
    /// None: bge's card vectors in `entities.card_vec`; else the table.
    pub table: Option<String>,
    pub chunks: bool,
    /// The corpora this list serves, when they aren't all the search's
    /// (one model per corpus); empty otherwise.
    pub only: Vec<String>,
    /// The list's name and its CTE's.
    pub list: String,
    pub cte: String,
}

/// The dense lists a search over `corpora` has: for each model serving
/// some of them, its cards and (with `[embedder.chunks]`) its chunk
/// windows, where the store holds them.
pub(super) fn dense_specs(
    pg: &Pg,
    corpora: &[String],
    legacy_vectors: bool,
) -> Result<Vec<DenseSpec>> {
    let plan = vecs::plan(&pg.cfg, corpora)?;
    let several = plan.len() > 1;
    let mut out = Vec::new();
    for (m, served) in &plan {
        let only = if several { served.clone() } else { Vec::new() };
        let tag = if several {
            format!(" {}", m.key)
        } else {
            String::new()
        };
        let cards = if m.legacy_cards {
            legacy_vectors.then_some(None)
        } else {
            let t = m.cards_table();
            vecs::has_rows(pg, &t)?.then_some(Some(t))
        };
        if let Some(table) = cards {
            let first = out.is_empty();
            out.push(DenseSpec {
                model: m.name.clone(),
                key: m.key.clone(),
                dims: m.dims,
                table,
                chunks: false,
                only: only.clone(),
                list: format!("semantic{tag}"),
                cte: if first {
                    "dense".into()
                } else {
                    format!("dense_{}", m.key)
                },
            });
        }
        if pg.cfg.embedder.chunks.enabled {
            let t = m.chunks_table();
            if vecs::has_rows(pg, &t)? {
                out.push(DenseSpec {
                    model: m.name.clone(),
                    key: m.key.clone(),
                    dims: m.dims,
                    table: Some(t),
                    chunks: true,
                    only: only.clone(),
                    list: format!("semantic chunks{tag}"),
                    cte: format!("dchunk_{}", m.key),
                });
            }
        }
    }
    Ok(out)
}

/// The query's vector for each dense list (one embedding per model).
pub(super) fn query_vecs(
    embed: Option<QueryEmbed>,
    specs: &[DenseSpec],
    q: &str,
) -> Result<Vec<String>> {
    let Some(f) = embed else {
        return Ok(Vec::new());
    };
    let mut by_model: HashMap<&str, String> = HashMap::new();
    let mut out = Vec::new();
    for s in specs {
        if !by_model.contains_key(s.model.as_str()) {
            by_model.insert(&s.model, vec_text(&f(&s.model, q)?));
        }
        out.push(by_model[s.model.as_str()].clone());
    }
    Ok(out)
}

/// A query's content words: its terms less stop words (all of them when
/// nothing else is left).
pub(super) fn content_of(terms: &[String]) -> Vec<String> {
    let c: Vec<String> = terms
        .iter()
        .filter(|t| !names::is_stop(t))
        .cloned()
        .collect();
    if c.is_empty() { terms.to_vec() } else { c }
}

/// What one fused statement is asked: the query as its lists read it.
pub(super) struct Ask<'a> {
    pub(super) content: &'a [String],
    pub(super) tri: &'a [String],
    pub(super) exact_name: &'a str,
    pub(super) ident: bool,
    pub(super) partial: &'a [String],
    pub(super) pinned: &'a [String],
    pub(super) check: &'a [String],
    /// The query's vector for each of the search's dense lists (none: no
    /// dense list).
    pub(super) qvecs: &'a [String],
}

impl<'a> Ask<'a> {
    /// A sub-query's ask: the lists only, no pins, labels or absent terms.
    pub(super) fn lists_only(
        content: &'a [String],
        tri: &'a [String],
        qvecs: &'a [String],
    ) -> Ask<'a> {
        Ask {
            content,
            tri,
            exact_name: "",
            ident: false,
            partial: &[],
            pinned: &[],
            check: &[],
            qvecs,
        }
    }
}

/// The fused statement's answer: the candidates, the pins it found and the
/// terms nothing mentions.
pub(super) struct Fused {
    pub(super) cands: HashMap<String, Cand>,
    pub(super) exact: Vec<String>,
    pub(super) rare_here: Vec<String>,
    pub(super) rare_all: Vec<String>,
    pub(super) absent: Vec<String>,
}

/// Execution parameters for a single fused Postgres statement.
pub(super) struct FusedRun<'a> {
    pub(super) o: &'a SearchOptions,
    pub(super) lexical: Lexical,
    pub(super) local: bool,
    pub(super) near_names: &'a [String],
    pub(super) ctx: &'a Context,
}

impl FusedRun<'_> {
    /// Runs the fused statement for `self.o`'s filters and `a`'s query.
    pub(super) fn execute(&self, pg: &Pg, a: &Ask<'_>) -> Result<Fused> {
        let o = self.o;
        let ctx = self.ctx;
        let cfg = &pg.cfg;
        let origin_filter = effective_origin(o);
        let filtered = !(o.kind.is_empty()
            && o.project.is_empty()
            && o.under.is_empty()
            && origin_filter.is_none());
        let project_matches: Vec<String> = if o.project.is_empty() {
            Vec::new()
        } else {
            let mut ms: Vec<String> = ctx
                .projects
                .iter()
                .filter(|(_, _, oh)| origin_filter.as_deref().is_none_or(|want| oh == want))
                .filter(|(name, _, oh)| {
                    name == &o.project || model::display_project(name, oh) == o.project
                })
                .map(|(name, _, _)| name.clone())
                .collect();
            if !ms.contains(&o.project) {
                ms.push(o.project.clone());
            }
            ms.sort();
            ms.dedup();
            ms
        };
        let push = if self.lexical != Lexical::Fts && cfg.bm25.pushdown && schema::bm25_fields(pg)?
        {
            Some(Push {
                kind: !o.kind.is_empty(),
                project: !o.project.is_empty(),
                project_matches,
                under: !o.under.is_empty(),
                under_projects: projects_under(&o.under, &ctx.projects, origin_filter.as_deref()),
                origin: origin_filter.is_some(),
            })
        } else {
            None
        };
        let dense: &[DenseSpec] = if !a.qvecs.is_empty() && a.qvecs.len() == ctx.dense.len() {
            &ctx.dense
        } else {
            &[]
        };
        let sql = fused_sql(
            a.content.len() > 1,
            self.local,
            dense,
            self.lexical,
            filtered,
            push.as_ref(),
            cfg,
        )?;
        let lim = cfg.search.list_depth;
        let corpora = corpora_of(o);
        let near_names = self.near_names.to_vec();
        let (content, tri, partial, pinned, check) = (
            a.content.to_vec(),
            a.tri.to_vec(),
            a.partial.to_vec(),
            a.pinned.to_vec(),
            a.check.to_vec(),
        );
        let exact_name = a.exact_name.to_string();
        let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![
            &content,
            &o.kind,
            &o.project,
            &o.under,
            &near_names,
            &tri,
            &exact_name,
            &a.ident,
            &partial,
            &pinned,
            &check,
            &lim,
            &corpora,
            &origin_filter,
        ];
        if !dense.is_empty() {
            for v in a.qvecs {
                params.push(v);
            }
        }
        // AGENT_INDEX_EXPLAIN=1 prints the fused statement's plan, run, on
        // stderr (for tuning; the search then runs as usual).
        if std::env::var_os("AGENT_INDEX_EXPLAIN").is_some_and(|v| !v.is_empty() && v != "0") {
            for r in pg.query(&format!("EXPLAIN (ANALYZE, BUFFERS) {sql}"), &params)? {
                eprintln!("{}", r.get::<_, String>(0));
            }
        }
        let row = pg
            .query(&sql, &params)?
            .into_iter()
            .next()
            .expect("one row");
        let cands = decode_candidates(row.get(0));
        Ok(Fused {
            cands,
            exact: serde_json::from_value(row.get(1))?,
            rare_here: serde_json::from_value(row.get(2))?,
            rare_all: serde_json::from_value(row.get(3))?,
            absent: serde_json::from_value(row.get(4))?,
        })
    }
}

fn decode_candidates(cands_v: Value) -> HashMap<String, Cand> {
    let mut cands: HashMap<String, Cand> = HashMap::new();
    for c in cands_v.as_array().into_iter().flatten() {
        let a = c.as_array().map(Vec::as_slice).unwrap_or(&[]);
        let s = |i: usize| a.get(i).and_then(Value::as_str).unwrap_or("").to_string();
        let lists = a
            .get(7)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|l| {
                let l = l.as_array()?;
                Some((
                    l.first()?.as_str()?.to_string(),
                    l.get(1)?.as_i64()?,
                    l.get(2).and_then(Value::as_f64).unwrap_or(0.0),
                ))
            })
            .collect();
        cands.insert(
            s(0),
            Cand {
                corpus: s(8),
                kind: s(1),
                project: s(3),
                rel: s(4),
                importance: a.get(5).and_then(Value::as_f64).unwrap_or(0.0),
                rrf: a.get(6).and_then(Value::as_f64).unwrap_or(0.0),
                lists,
                origin_host: s(9),
                file_content_key: s(10),
            },
        );
    }
    cands
}
