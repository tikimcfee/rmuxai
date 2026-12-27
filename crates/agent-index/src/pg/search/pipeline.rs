//! Top-level entity search pipeline and multi-corpus grouped search.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Result, bail};

use crate::config::CORPORA;
use crate::model;
use crate::names;
use crate::pg::{Pg, rerank as pg_rerank, schema, vecs};
use crate::query::{Hit, SearchOptions, SearchResult};

use super::cross_plan::{CrossRunCtx, CrossState};
use super::rerank::{RerankRequest, RerankTarget};
use super::results::HitBuildContext;
use super::retrieve::{
    Ask, Fused, FusedRun, content_of, context, dense_specs, is_identifier, label_matches,
    query_vecs,
};
use super::scoring::{
    GlobalRerankBias, PinInputs, PriorScope, RerankFloor, ScoredPool, SelectionConfig, TierPolicy,
};
use super::{CRAWLED, Lexical, QueryEmbed, StageTimer, corpora_of, round1};

/// A grouped search (docs/INDEX-V2.md, "Corpora, composed"): one answer per
/// corpus asked for (`o.corpora`; empty: every one), in [`CORPORA`] order,
/// each with its own limit and share of the budget (`[corpora.NAME]`), and
/// a one-line note for a corpus with nothing.
///
/// Two fused statements: the crawled corpora (code and prose) as one flat
/// search, whose first `o.limit` are `hits` exactly as a flat search gives
/// them and whose order the code and prose groups take; and the side
/// corpora (memory, work) as another, each reranked on its own.
pub fn search_grouped(
    pg: &Pg,
    o: &SearchOptions,
    embed: Option<QueryEmbed>,
    lexical: Lexical,
    rerank: Option<&pg_rerank::Client>,
) -> Result<SearchResult> {
    let cfg = &pg.cfg;
    let asked: Vec<String> = if o.corpora.is_empty() {
        CORPORA.iter().map(|s| s.to_string()).collect()
    } else {
        let mut cs: Vec<String> = Vec::new();
        for c in &o.corpora {
            let c = crate::config::corpus_name(c).to_string();
            if !cs.contains(&c) {
                cs.push(c);
            }
        }
        cs
    };
    for c in &asked {
        if !CORPORA.contains(&c.as_str()) {
            bail!("--corpus takes {}, not {c:?}", CORPORA.join(", "));
        }
    }
    let limit = if o.limit == 0 {
        cfg.search.limit
    } else {
        o.limit
    };
    let crawled: Vec<String> = asked
        .iter()
        .filter(|c| CRAWLED.contains(&c.as_str()))
        .cloned()
        .collect();
    let side: Vec<String> = asked
        .iter()
        .filter(|c| !CRAWLED.contains(&c.as_str()))
        .cloned()
        .collect();
    // One corpus asked for with a limit (intake's `--corpus work`): the
    // limit is that group's, not the corpus's default share.
    let group_len = |c: &str| {
        if asked.len() == 1 && o.limit > 0 {
            o.limit
        } else {
            cfg.corpus_group(c).0
        }
    };
    let group_limit = |cs: &[String]| cs.iter().map(|c| group_len(c)).sum::<usize>();
    let mut out: Option<SearchResult> = None;
    let mut by_corpus: BTreeMap<String, (Vec<Hit>, usize)> = BTreeMap::new();
    // Memoize query embeddings across the crawled and side passes so the same
    // `(model, query)` pair is embedded once per grouped search instead of twice.
    let embed_cache: std::cell::RefCell<HashMap<(String, String), Vec<f32>>> =
        std::cell::RefCell::new(HashMap::new());
    let memo_embed = |model: &str, text: &str| -> Result<Vec<f32>> {
        let key = (model.to_string(), text.to_string());
        if let Some(v) = embed_cache.borrow().get(&key) {
            return Ok(v.clone());
        }
        let f = embed.expect("memo_embed used only when embed is Some");
        let v = f(model, text)?;
        embed_cache.borrow_mut().insert(key, v.clone());
        Ok(v)
    };
    let cached_embed: Option<QueryEmbed> = embed.map(|_| &memo_embed as QueryEmbed);
    if !crawled.is_empty() {
        // Deep enough for both groups and the flat list; cap per corpus when
        // searching multiple crawled corpora so prose cannot starve code (or
        // vice versa) out of the reranker pool or final selection.
        let crawled_caps: Option<HashMap<String, usize>> = (crawled.len() > 1).then(|| {
            crawled
                .iter()
                .map(|c| (c.clone(), (2 * group_len(c)).max(limit)))
                .collect()
        });
        let o2 = SearchOptions {
            corpora: crawled.clone(),
            limit: limit.max(2 * group_limit(&crawled)),
            ..o.clone()
        };
        let r = search_entities(
            pg,
            &o2,
            cached_embed,
            lexical,
            rerank,
            true,
            crawled_caps.as_ref(),
        )?;
        for h in &r.hits {
            by_corpus
                .entry(h.corpus.clone())
                .or_default()
                .0
                .push(h.clone());
        }
        out = Some(r);
    }
    if !side.is_empty() {
        let side_caps: Option<HashMap<String, usize>> = (side.len() > 1).then(|| {
            side.iter()
                .map(|c| (c.clone(), (2 * group_len(c)).max(6)))
                .collect()
        });
        let o2 = SearchOptions {
            corpora: side.clone(),
            limit: 2 * group_limit(&side),
            ..o.clone()
        };
        let r = search_entities(
            pg,
            &o2,
            cached_embed,
            lexical,
            rerank,
            true,
            side_caps.as_ref(),
        )?;
        for h in &r.hits {
            by_corpus
                .entry(h.corpus.clone())
                .or_default()
                .0
                .push(h.clone());
        }
        match &mut out {
            Some(main) => {
                for (k, v) in r.ms {
                    *main.ms.entry(format!("{k} (memory, work)")).or_insert(0.0) += v;
                }
                main.absent.retain(|t| r.absent.contains(t));
                for m in r.mapping {
                    main.mapping.push(m);
                }
                // The best score over every group, and a failure in either:
                // a group the reranker never read can't be called weak.
                if let (Some(a), Some(b)) = (main.rerank.as_mut(), r.rerank.as_ref()) {
                    a.scored += b.scored;
                    a.ms = round1(a.ms + b.ms);
                    if a.model.is_empty() {
                        a.model = b.model.clone();
                    }
                    if let Some(t) = b.top {
                        a.top = Some(a.top.map_or(t, |x| x.max(t)));
                    }
                    if !b.ok {
                        a.ok = false;
                        if a.error.is_none() {
                            a.error = b.error.clone();
                        }
                    }
                    if a.stage2_model.is_none() {
                        a.stage2_model = b.stage2_model.clone();
                    }
                    if let Some(n) = b.stage2_scored {
                        a.stage2_scored = Some(a.stage2_scored.unwrap_or(0) + n);
                    }
                    if let Some(ms) = b.stage2_ms {
                        a.stage2_ms = Some(round1(a.stage2_ms.unwrap_or(0.0) + ms));
                    }
                    if a.stage2_error.is_none() {
                        a.stage2_error = b.stage2_error.clone();
                    }
                }
            }
            None => {
                let mut r = r;
                r.hits.clear();
                out = Some(r);
            }
        }
    }
    let mut r = out.expect("a corpus at least");
    let rerank_ok = r
        .rerank
        .as_ref()
        .is_some_and(|ri| ri.ok && ri.error.is_none());
    let min_score = if rerank_ok {
        cfg.reranker.min_score
    } else {
        0.0
    };
    for (hits, n) in by_corpus.values_mut() {
        *n = hits.len();
    }
    let mut groups = Vec::new();
    for c in &asked {
        let budget = cfg.corpus_group(c).1;
        let (mut hits, n) = by_corpus.remove(c).unwrap_or_default();
        let mut best_dropped: Option<f64> = None;
        let group_reranked = hits.iter().any(|h| h.rerank.is_some());
        if min_score > 0.0 && group_reranked {
            hits.retain(|h| {
                if h.pinned {
                    return true;
                }
                match h.rerank {
                    Some(s) if s >= min_score => true,
                    Some(s) => {
                        best_dropped = Some(best_dropped.map_or(s, |b| b.max(s)));
                        false
                    }
                    // Never let unreranked tail candidates (past `flat_depth` /
                    // corpus `depth`) leak in above or after filtered reranked hits.
                    None => false,
                }
            });
        }
        if c == "prose" {
            dedup_prose_file_and_sections(&mut hits);
        }
        // What was pasted into sessions is not reranked by default, so on a
        // default grouped search require a lexical match (card or chunk, never
        // dense-only drift) before truncation/ranking, and hide when empty.
        if c == "pasted" && o.corpora.is_empty() {
            hits.retain(|h| h.pinned || h.rerank.is_some() || has_lexical_hit(h));
            if hits.is_empty() {
                continue;
            }
        }
        hits.truncate(group_len(c));
        for (i, h) in hits.iter_mut().enumerate() {
            h.rank = i + 1;
        }
        let note = if hits.is_empty() {
            match best_dropped {
                Some(best) => {
                    let b_str = if format!("{best:.2}") == format!("{min_score:.2}") {
                        format!("{best:.3}")
                    } else {
                        format!("{best:.2}")
                    };
                    Some(format!(
                        "nothing strong here (best {c} rerank {b_str} < {min_score:.2})"
                    ))
                }
                None => Some(format!("nothing good here: no {c} matched")),
            }
        } else {
            None
        };
        groups.push(crate::query::Group {
            corpus: c.clone(),
            hits,
            candidates: n,
            budget,
            note,
        });
    }
    if r.hits.iter().any(|h| h.rerank.is_some()) {
        if min_score > 0.0 {
            r.hits
                .retain(|h| h.pinned || h.rerank.is_some_and(|s| s >= min_score));
        }
        // Re-order combined crawled hits (`code` + `prose`) by cross-encoder
        // score (with the same bounded Bayesian log-odds own-project prior when
        // present) before truncating to `limit`, so per-corpus reranking cannot
        // leave a low-scoring prose hit ahead of a high-scoring code hit.
        let own_delta = super::rerank::own_project_logit_delta(cfg.priors.own_project);
        let keep_pins = cfg.reranker.keep_pins;
        let hit_band = |h: &Hit| -> u8 {
            if h.explain.iter().any(|e| {
                e == "archived project: after the others" || e == "kept-out-of-the-way dir −"
            }) {
                2
            } else if h
                .explain
                .iter()
                .any(|e| e == "secondary project: after primary")
            {
                1
            } else {
                0
            }
        };
        r.hits.sort_by(|a, b| {
            hit_band(a)
                .cmp(&hit_band(b))
                .then_with(|| (keep_pins && b.pinned).cmp(&(keep_pins && a.pinned)))
                .then_with(|| {
                    let eff = |h: &Hit| -> f64 {
                        let base = h.rerank.unwrap_or(-1.0);
                        if own_delta > 0.0
                            && h.explain.iter().any(|e| {
                                e.starts_with("rerank #")
                                    && e.contains(super::rerank::OWN_PROJECT_EXPLAIN_TAG)
                                    && !e.contains("s1 tail")
                            })
                        {
                            super::rerank::apply_own_project_prior(base, own_delta)
                        } else {
                            base
                        }
                    };
                    eff(b).total_cmp(&eff(a))
                })
                .then_with(|| b.score.total_cmp(&a.score))
        });
    }
    r.hits.truncate(limit);
    for (i, h) in r.hits.iter_mut().enumerate() {
        h.rank = i + 1;
    }
    r.groups = Some(groups);
    Ok(r)
}

fn has_lexical_hit(h: &Hit) -> bool {
    if !h.matched.is_empty() {
        return true;
    }
    h.explain.iter().any(|e| {
        let base = e.rsplit_once(": ").map_or(e.as_str(), |(_, t)| t);
        base.contains(" #") && !base.starts_with("semantic") && !base.starts_with("rerank ")
    })
}

/// In grouped `prose` results, when both a whole document (`proj:doc.md`) and
/// a specific `#section` of that same document appear, keep the `#section` (in
/// the higher slot) and drop the redundant whole-file wrapper.
fn dedup_prose_file_and_sections(hits: &mut Vec<Hit>) {
    let mut out: Vec<Hit> = Vec::with_capacity(hits.len());
    let mut file_pos: HashMap<String, usize> = HashMap::new();
    let mut has_section: HashSet<String> = HashSet::new();
    for h in std::mem::take(hits) {
        let fid = model::file_of(&h.id).to_string();
        if h.kind == "file" && has_section.contains(&fid) {
            continue;
        }
        if h.kind == "section"
            && let Some(pos) = file_pos.remove(&fid)
        {
            out[pos] = h;
            has_section.insert(fid);
            continue;
        }
        if h.kind == "file" {
            file_pos.insert(fid, out.len());
        } else if h.kind == "section" {
            has_section.insert(fid);
        }
        out.push(h);
    }
    *hits = out;
}

pub(super) fn search_entities(
    pg: &Pg,
    o: &SearchOptions,
    embed: Option<QueryEmbed>,
    lexical: Lexical,
    rerank: Option<&pg_rerank::Client>,
    grouped: bool,
    grouped_caps: Option<&HashMap<String, usize>>,
) -> Result<SearchResult> {
    let terms = names::query_terms(&o.query);
    if terms.is_empty() {
        bail!(
            "nothing to search for in {:?}: give words, a name or a path",
            o.query
        );
    }
    let cfg = &pg.cfg;
    let limit = if o.limit == 0 {
        cfg.search.limit
    } else {
        o.limit
    };
    let content = content_of(&terms);
    let mut timer = StageTimer::new();
    let mut ctx = context(pg, &o.caller_project)?;
    let corpora = corpora_of(o);
    ctx.dense = if embed.is_some() {
        dense_specs(pg, &corpora, ctx.vectors)?
    } else {
        Vec::new()
    };
    let mut cross_state = CrossState::new(cfg, o, &ctx, &corpora, &terms);
    timer.lap("context");

    let mapping = label_matches(pg, &o.query, o)?;
    timer.lap("labels");

    vecs::take_embed_on();
    let qvecs = query_vecs(embed, &ctx.dense, &o.query)?;
    // Where the query's vector was made (the embedder's server, or the CPU
    // when it didn't answer): the search says so.
    let embedded_on = vecs::take_embed_on();
    // [cross] routing compares with bge's card vectors: the query's, when
    // bge serves the cards.
    let qvec: Option<String> = ctx
        .dense
        .iter()
        .position(|d| d.table.is_none())
        .map(|i| qvecs[i].clone());
    timer.lap("embed query");

    let pinned: Vec<String> = mapping
        .iter()
        .filter(|m| m.exact)
        .map(|m| m.entity.clone())
        .collect();
    let partial: Vec<String> = {
        let mut seen = HashSet::new();
        mapping
            .iter()
            .filter(|m| !m.exact)
            .map(|m| m.entity.clone())
            .filter(|e| seen.insert(e.clone()))
            .collect()
    };
    // A term a label match covers isn't checked for absence (v1).
    let check: Vec<String> = content
        .iter()
        .filter(|t| {
            !mapping.iter().any(|m| {
                m.phrase.split(' ').any(|w| w == t.as_str()) || m.phrase.replace(' ', "") == **t
            })
        })
        .cloned()
        .collect();
    let tri: Vec<String> = content
        .iter()
        .filter(|t| t.chars().count() >= 3)
        .cloned()
        .collect();
    let q = o.query.trim();
    let exact_name = if q.is_empty() || q.chars().any(char::is_whitespace) {
        ""
    } else {
        q
    };
    let ident = is_identifier(&o.query);
    if lexical != Lexical::Fts {
        // A schema migrated before the database had pg_search gets its
        // BM25 indexes now, or the search says what's missing.
        schema::ensure_bm25(pg)?;
    }
    let ask = Ask {
        content: &content,
        tri: &tri,
        exact_name,
        ident,
        partial: &partial,
        pinned: &pinned,
        check: &check,
        qvecs: &qvecs,
    };
    let initial_run = FusedRun {
        o,
        lexical,
        local: cross_state.local,
        near_names: &cross_state.near_names,
        ctx: &ctx,
    };
    let mut fused = initial_run.execute(pg, &ask)?;
    timer.lap("fused statement");

    let run_ctx = CrossRunCtx {
        o,
        content: &content,
        lexical,
        ctx: &ctx,
    };
    cross_state.route_and_soften(pg, &run_ctx, &ask, qvec.as_ref(), &mut fused, &mut timer)?;
    let Fused {
        mut cands,
        exact,
        rare_here,
        rare_all,
        absent,
    } = fused;
    cross_state.run_subqueries(pg, &run_ctx, &ask, embed, &mut cands, &mut timer)?;

    // The rare identifier's files: nearby ones first (v1).
    let rare: Vec<String> = if exact.is_empty() && ident {
        let mut f = if cross_state.local {
            rare_here
        } else {
            Vec::new()
        };
        let most = cfg.search.rare_files;
        if f.is_empty() || f.len() > most {
            f = rare_all;
        }
        if f.len() <= most { f } else { Vec::new() }
    } else {
        Vec::new()
    };

    let pin_inputs = PinInputs {
        exact: &exact,
        pinned: &pinned,
        rare: &rare,
        mapping: &mapping,
    };
    let mut scored = ScoredPool::from_fused(cfg, o, &cands, &cross_state.near, &pin_inputs);
    let prior_scope = PriorScope::from_options(o, &ctx, &cands);
    scored.apply_priors(cfg, o, &cands, &cross_state.near, &prior_scope);
    timer.lap("fuse and priors");

    cross_state.expand_touched(pg, o, &corpora, &mut cands, &mut scored, &mut timer)?;

    let mut order = scored.sorted_order();
    // Partition into Primary -> Secondary -> Archived / out-of-the-way before
    // the reranker pool is chosen, so primary active code fills reranker slots
    // first unless a secondary/archived project or out-of-the-way dir was asked for.
    let tier_policy = TierPolicy::new(cfg, o, &ctx, &prior_scope);
    tier_policy.sink_tiers(&mut order, &cands, None);
    cross_state.sort_own_candidates(&scored.score);

    let (keys, flat_pool) =
        cross_state.allocate_slots(cfg, rerank.is_some(), &cands, &mut order, &mut timer);
    let query_of = cross_state.query_of();
    let global_bias = GlobalRerankBias::compute(
        cfg,
        o,
        &cands,
        &tier_policy,
        &prior_scope,
        &cross_state.full_names,
        cross_state.local && keys.len() < 2 && rerank.is_some(),
    );

    // Pre-rerank per-project diversity cap for unscoped cross-project pools:
    // prevent any single large non-caller repo from taking every reranker slot
    // before the cross-encoder gets to judge other repos on equal footing.
    let max_per_project: Option<usize> =
        if o.project.is_empty() && o.under.is_empty() && o.scope.is_empty() && keys.len() < 2 {
            Some((flat_pool / 3).clamp(4, 8))
        } else {
            None
        };

    // The reranker, on each corpus's top candidates; each one's score.
    let mut rerank_of: HashMap<String, f64> = HashMap::new();
    let empty_pins = HashSet::new();
    let rerank_info = rerank.map(|rc| {
        let req = RerankRequest {
            query: &o.query,
            query_of: &query_of,
            terms: &content,
            pins: if cfg.reranker.keep_pins {
                &scored.pinned_ids
            } else {
                &empty_pins
            },
            // Flat searches rerank crawled corpora as one shared pool; multi-corpus
            // grouped searches rerank each corpus in its own slots (capped at
            // `flat_pool` for crawled corpora) in a single batched `/score` call so
            // prose never starves code or vice versa.
            pool: (grouped_caps.is_none() && corpora.iter().all(|c| CRAWLED.contains(&c.as_str())))
                .then_some(flat_pool),
            crawled_cap: flat_pool,
            global_scores: (!global_bias.global_scores.is_empty())
                .then_some(&global_bias.global_scores),
            rerank_near: (!global_bias.rerank_near.is_empty()).then_some(&global_bias.rerank_near),
            caller_project: &o.caller_project,
            max_per_project,
            corpora: &corpora,
            skip_stage2: o.skip_stage2,
        };
        let mut target = RerankTarget {
            order: &mut order,
            cands: &cands,
            explain: &mut scored.explain,
            rerank_of: &mut rerank_of,
        };
        let info = req.apply(pg, rc, &mut target);
        timer.lap("rerank");
        info
    });

    // A pool the slots filled may hold a secondary, archived, or out-of-the-way
    // candidate that the reranker moved up: partition back into bands (keeping
    // below-min_score AND unreranked tail items inside reranked corpora in
    // band 3 on grouped searches so discarded primary noise/overflow never
    // evicts strong secondary hits from `chosen` or bypasses `min_score`).
    let reranked_corpora: HashSet<&str> = rerank_of
        .keys()
        .filter_map(|id| cands.get(id).map(|c| c.corpus.as_str()))
        .collect();
    let post_floor = (grouped
        && rerank_info
            .as_ref()
            .is_some_and(|ri| ri.ok && ri.error.is_none())
        && cfg.reranker.min_score > 0.0
        && !reranked_corpora.is_empty())
    .then_some(RerankFloor {
        scores: &rerank_of,
        corpora: &reranked_corpora,
        min_score: cfg.reranker.min_score,
        pins: &scored.pinned_ids,
    });
    tier_policy.sink_tiers(&mut order, &cands, post_floor.as_ref());

    let selection = SelectionConfig {
        per_file: cfg.search.per_file,
        limit,
        grouped_caps,
        has_multi_origin: prior_scope.has_multi_origin,
        origin_filter: prior_scope.origin_filter.as_deref(),
    };
    let chosen = selection.select_chosen(order, &cands);
    // (Added to the stage's time before the reranker.)
    timer.lap("fuse and priors");

    let hit_ctx = HitBuildContext {
        cfg,
        content: &content,
        mapping: &mapping,
        tier_policy: &tier_policy,
        pinned_ids: &scored.pinned_ids,
        rerank_of: &rerank_of,
    };
    let hits = hit_ctx.build_hits(pg, chosen, &mut scored.explain)?;
    timer.lap("results");

    Ok(SearchResult {
        query: o.query.clone(),
        terms,
        hits,
        mapping,
        absent,
        candidates: scored.candidates,
        ms: timer.into_map(),
        config: Some(cfg.fingerprint()),
        rerank: rerank_info,
        groups: None,
        lexical: None,
        cross: cross_state.into_info(),
        embedder: embedded_on,
    })
}
