//! Cross-encoder reranking over top candidates per corpus (or one shared flat
//! pool), batched into a single text fetch and Stage 1 call per query, with an
//! optional Stage 2 cascade reranker over the top `top_k` candidates of
//! eligible corpora.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use anyhow::Result;

use crate::config::{Reranker, RerankerStage2};
use crate::pg::{Pg, rerank as pg_rerank};
use crate::query::RerankInfo;

use super::retrieve::Cand;
use super::{CRAWLED, round1};

/// Per-corpus indices selected for reranking and the target slots in `order`
/// where the reranked candidates will be placed.
struct CorpusSlots {
    chosen: Vec<usize>,
    target: Vec<usize>,
}

/// Reranked scores paired with one corpus's chosen and target slots.
struct ScoredCorpus {
    corpus: String,
    slots: Vec<usize>,
    target_slots: Vec<usize>,
    scores: Vec<f64>,
}

/// Mutable search buffers updated in place by [`RerankRequest::apply`].
pub(super) struct RerankTarget<'a> {
    pub(super) order: &'a mut [(String, f64)],
    pub(super) cands: &'a HashMap<String, Cand>,
    pub(super) explain: &'a mut HashMap<String, Vec<String>>,
    pub(super) rerank_of: &'a mut HashMap<String, f64>,
}

/// Configuration and read-only inputs for cross-encoder reranking.
pub(super) struct RerankRequest<'a> {
    pub(super) query: &'a str,
    pub(super) query_of: &'a HashMap<String, String>,
    pub(super) terms: &'a [String],
    pub(super) pins: &'a HashSet<String>,
    pub(super) pool: Option<usize>,
    pub(super) crawled_cap: usize,
    pub(super) global_scores: Option<&'a HashMap<String, f64>>,
    pub(super) rerank_near: Option<&'a HashMap<String, f64>>,
    pub(super) caller_project: &'a str,
    pub(super) max_per_project: Option<usize>,
    pub(super) corpora: &'a [String],
    pub(super) skip_stage2: bool,
}

/// Default log-odds prior added to calibrated `(0, 1)` reranker scores for the
/// caller's own project when `[priors].own_project > 1.0`.
///
/// Empirically tuned on 177 paired queries (in-project `@cwd`, wrong-`cwd`, and
/// cross-project-from-`P0`): `+1.5` log-odds sits at the Pareto knee — genuine
/// own-project matches pull ahead (`0.65 -> 0.89`) while weak own-project noise
/// stays low (`0.05 -> 0.19`) and near-certain cross-project hits (`0.97`)
/// still beat mediocre own-project hits (`0.75 -> 0.93`) without starving the
/// second project on cross-project queries.
pub(super) const OWN_PROJECT_LOGIT_PRIOR: f64 = 1.5;

/// Substring emitted in rerank explain notes (and checked when re-sorting
/// combined grouped hits in [`super::pipeline`]) for own-project boosted items.
pub(super) const OWN_PROJECT_EXPLAIN_TAG: &str = "own project +";

/// Derives the reranker own-project log-odds prior from `[priors].own_project`.
/// Returns `0.0` when own-project boosting is disabled (`<= 1.0`), scales
/// linearly over `(1.0, 3.0]` up to [`OWN_PROJECT_LOGIT_PRIOR`], and caps at
/// [`OWN_PROJECT_LOGIT_PRIOR`] so cross-project escape hatches stay intact.
pub(super) fn own_project_logit_delta(own_project: f64) -> f64 {
    if !own_project.is_finite() || own_project <= 1.0 {
        0.0
    } else {
        (((own_project - 1.0) / 2.0) * OWN_PROJECT_LOGIT_PRIOR).clamp(0.0, OWN_PROJECT_LOGIT_PRIOR)
    }
}

/// Applies a Bayesian log-odds prior (`sigmoid(logit(raw) + logit_delta)`) to
/// calibrated `(0, 1)` reranker scores when `logit_delta > 0.0`.
///
/// Uses the exact algebraic form `(raw * e^delta) / (raw * e^delta + 1 - raw)`
/// so it is continuous and strictly monotone across the entire real line with
/// no `ln`/clamp discontinuity at `0.0` or `1.0`. Scores `<= 0.0` (rejected /
/// negative logits) and `>= 1.0` (saturated or uncalibrated scores) pass through
/// unchanged.
pub(super) fn apply_own_project_prior(raw: f64, logit_delta: f64) -> f64 {
    if !raw.is_finite() || !logit_delta.is_finite() || logit_delta <= 0.0 {
        return raw;
    }
    if raw > 0.0 && raw < 1.0 {
        let odds = raw * logit_delta.exp();
        odds / (odds + (1.0 - raw))
    } else {
        raw
    }
}

/// One candidate's ranked state inside a corpus before placement.
#[derive(Debug, Clone)]
struct RankedEntry {
    /// Index into `target.order`.
    order_idx: usize,
    /// Stage 1 raw calibrated score (`[0, 1]`).
    s1_raw: f64,
    /// Stage 1 rank within this corpus (1-indexed).
    s1_rank: usize,
    /// Effective score (`apply_own_project_prior(raw, own_logit_delta)`) used to order slots.
    effective: f64,
    /// Own-project log-odds prior applied on top of raw score (`0.0` if none).
    own_logit_delta: f64,
    /// Final raw score (Stage 2 when rescored, else Stage 1).
    final_raw: f64,
    /// Whether Stage 2 scored this entry.
    stage2: bool,
}

impl RerankRequest<'_> {
    /// Reorders each corpus's top `[reranker].depth` candidates by the
    /// reranker's scores, in the places they held (another corpus's candidates
    /// keep theirs); pins, when kept, keep their places and aren't sent. When
    /// `[reranker.stage2]` is enabled (and `!self.skip_stage2`), re-scores the
    /// top `top_k` candidates of eligible corpora with Stage 2 in a single
    /// batched call; on a Stage 2 error Stage 1's order stands and
    /// `stage2_error` records why. On a Stage 1 error nothing moves.
    pub(super) fn apply(
        &self,
        pg: &Pg,
        rc: &pg_rerank::Client,
        target: &mut RerankTarget<'_>,
    ) -> RerankInfo {
        let cfg = &pg.cfg.reranker;
        let mut info = RerankInfo {
            model: if cfg.model.is_empty() {
                cfg.endpoint.clone()
            } else {
                cfg.model.clone()
            },
            depth: self.depth_report(cfg),
            ..Default::default()
        };
        let by_corpus = self.plan_corpus_slots(cfg, target.order, target.cands);
        let t0 = Instant::now();
        let result = self.score_batches(pg, rc, &by_corpus, target.order);
        info.ms = round1(t0.elapsed().as_secs_f64() * 1000.0);
        match result {
            Ok((scored, doc_texts)) => {
                self.apply_scored(cfg, rc, scored, &doc_texts, target, &mut info);
                info.ok = true;
            }
            Err(e) => {
                info.error = Some(format!("{e:#}"));
                for slots in by_corpus.values() {
                    for &i in &slots.chosen {
                        target
                            .explain
                            .entry(target.order[i].0.clone())
                            .or_default()
                            .push("rerank failed: fused order kept".into());
                    }
                }
            }
        }
        info
    }

    fn effective_depth(&self, cfg: &Reranker, corpus: &str) -> usize {
        self.pool.unwrap_or_else(|| {
            let d = cfg.depth.get(corpus).copied().unwrap_or(0);
            if CRAWLED.contains(&corpus) && self.crawled_cap > 0 {
                d.min(self.crawled_cap)
            } else {
                d
            }
        })
    }

    fn depth_report(&self, cfg: &Reranker) -> BTreeMap<String, usize> {
        match self.pool {
            Some(d) => [("flat".to_string(), d)].into(),
            None => cfg
                .depth
                .iter()
                .map(|(c, &d)| {
                    let eff = if CRAWLED.contains(&c.as_str()) && self.crawled_cap > 0 {
                        d.min(self.crawled_cap)
                    } else {
                        d
                    };
                    (c.clone(), eff)
                })
                .collect(),
        }
    }

    fn select_diverse(
        &self,
        non_pinned: &[usize],
        budget: usize,
        order: &[(String, f64)],
        cands: &HashMap<String, Cand>,
    ) -> Vec<usize> {
        let Some(cap) = self.max_per_project else {
            return non_pinned.iter().copied().take(budget).collect();
        };
        let mut chosen = Vec::with_capacity(budget.min(non_pinned.len()));
        let mut overflow = Vec::new();
        let mut per_proj: HashMap<&str, usize> = HashMap::new();
        for &i in non_pinned {
            let proj = cands
                .get(&order[i].0)
                .map(|c| c.project.as_str())
                .unwrap_or("");
            if !proj.is_empty() && proj != self.caller_project {
                let n = per_proj.entry(proj).or_insert(0);
                if *n >= cap {
                    overflow.push(i);
                    continue;
                }
                *n += 1;
            }
            chosen.push(i);
            if chosen.len() >= budget {
                break;
            }
        }
        for i in overflow {
            if chosen.len() >= budget {
                break;
            }
            chosen.push(i);
        }
        chosen
    }

    /// Selects each corpus's top places (indexes into `order`), leaving pins out;
    /// one pool of `self.pool` across corpora for a flat search. When `local_lists`
    /// boosted the caller's project (`global_scores` is Some), keeps the full
    /// `budget` of boosted candidates (with per-project diversity cap on
    /// non-caller projects) and appends up to `min(budget / 2, 12)` top
    /// unboosted global candidates into the same reranker batch.
    ///
    /// Each corpus maps to [`CorpusSlots`] where `chosen` are the candidates
    /// selected for reranking (potentially non-contiguous when `select_diverse`
    /// skips dominant-project overflow) and `target` are the corpus's top
    /// `chosen.len()` non-pinned indices in `order`. Writing reranked candidates
    /// into `target` (and moving displaced unreranked overflow into vacated slots)
    /// guarantees every reranked item ranks ahead of every unreranked overflow
    /// item.
    fn plan_corpus_slots(
        &self,
        cfg: &Reranker,
        order: &[(String, f64)],
        cands: &HashMap<String, Cand>,
    ) -> BTreeMap<String, CorpusSlots> {
        let mut by_corpus: BTreeMap<String, CorpusSlots> = BTreeMap::new();
        let mut all_by_corpus: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (i, (id, _)) in order.iter().enumerate() {
            let corpus = match self.pool {
                Some(_) => "flat",
                None => cands.get(id).map(|c| c.corpus.as_str()).unwrap_or("code"),
            };
            all_by_corpus.entry(corpus.to_string()).or_default().push(i);
        }
        for (corpus, idxs) in all_by_corpus {
            let depth = self.effective_depth(cfg, &corpus);
            if depth == 0 {
                continue;
            }
            let non_pinned: Vec<usize> = idxs
                .iter()
                .copied()
                .filter(|&i| !self.pins.contains(&order[i].0))
                .collect();
            let pinned_in_top = idxs
                .iter()
                .take(depth)
                .filter(|&&i| self.pins.contains(&order[i].0))
                .count();
            let budget = depth.saturating_sub(pinned_in_top);
            if budget == 0 || non_pinned.is_empty() {
                continue;
            }
            let mut chosen = self.select_diverse(&non_pinned, budget, order, cands);
            if let Some(gscores) = self.global_scores {
                let global_extra = (budget / 2).clamp(1, 12);
                let mut picked: HashSet<usize> = chosen.iter().copied().collect();
                let mut by_global: Vec<(usize, f64)> = non_pinned
                    .iter()
                    .copied()
                    .filter(|i| !picked.contains(i))
                    .filter_map(|i| gscores.get(&order[i].0).copied().map(|gs| (i, gs)))
                    .collect();
                by_global.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let global_order: Vec<usize> = by_global.into_iter().map(|(i, _)| i).collect();
                for i in self.select_diverse(&global_order, global_extra, order, cands) {
                    if picked.insert(i) {
                        chosen.push(i);
                    }
                }
            }
            chosen.sort_unstable();
            if !chosen.is_empty() {
                let target: Vec<usize> = non_pinned.iter().copied().take(chosen.len()).collect();
                by_corpus.insert(corpus, CorpusSlots { chosen, target });
            }
        }
        by_corpus
    }

    /// Batches all candidates across corpora that share the same query into ONE
    /// SQL text fetch + ONE Stage 1 reranker HTTP call (collapses 4 serial
    /// side-corpus round-trips into 1 while keeping per-corpus slot sorting).
    /// Returns the per-corpus Stage 1 scores and the fetched candidate texts
    /// (reused by Stage 2 without a second SQL query).
    fn score_batches(
        &self,
        pg: &Pg,
        rc: &pg_rerank::Client,
        by_corpus: &BTreeMap<String, CorpusSlots>,
        order: &[(String, f64)],
    ) -> Result<(Vec<ScoredCorpus>, HashMap<usize, String>)> {
        let mut by_query: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for slots in by_corpus.values() {
            for &i in &slots.chosen {
                let q = self
                    .query_of
                    .get(&order[i].0)
                    .map_or(self.query, String::as_str);
                by_query.entry(q).or_default().push(i);
            }
        }
        let s1_chars = pg.cfg.reranker.doc_chars;
        let fetch_chars = rc
            .stage2_cfg()
            .filter(|_| !self.skip_stage2)
            .map_or(s1_chars, |s2| s1_chars.max(s2.doc_chars));
        let mut scores: HashMap<usize, f64> = HashMap::new();
        let mut doc_texts: HashMap<usize, String> = HashMap::new();
        for (q, qs) in &by_query {
            let ids: Vec<String> = qs.iter().map(|&i| order[i].0.clone()).collect();
            let raw_docs = pg_rerank::texts_clipped(pg, &ids, self.terms, fetch_chars)?;
            let s1_docs: Vec<String> = if fetch_chars > s1_chars {
                raw_docs
                    .iter()
                    .map(|d| d.chars().take(s1_chars).collect())
                    .collect()
            } else {
                raw_docs.clone()
            };
            for ((&i, s), doc) in qs.iter().zip(rc.score(q, &s1_docs)?).zip(raw_docs) {
                scores.insert(i, s);
                doc_texts.insert(i, doc);
            }
        }
        let mut out = Vec::with_capacity(by_corpus.len());
        for (corpus, slots) in by_corpus {
            let s: Vec<f64> = slots.chosen.iter().map(|i| scores[i]).collect();
            out.push(ScoredCorpus {
                corpus: corpus.clone(),
                slots: slots.chosen.clone(),
                target_slots: slots.target.clone(),
                scores: s,
            });
        }
        Ok((out, doc_texts))
    }

    fn apply_scored(
        &self,
        cfg: &Reranker,
        rc: &pg_rerank::Client,
        scored: Vec<ScoredCorpus>,
        doc_texts: &HashMap<usize, String>,
        target: &mut RerankTarget<'_>,
        info: &mut RerankInfo,
    ) {
        // 1. Build Stage 1 ranked entries per corpus.
        let mut ranked_corpora: Vec<(ScoredCorpus, Vec<RankedEntry>)> =
            Vec::with_capacity(scored.len());
        for sc in scored {
            info.scored += sc.slots.len();
            let mut ranked: Vec<RankedEntry> = sc
                .slots
                .iter()
                .copied()
                .zip(&sc.scores)
                .map(|(i, &raw)| {
                    let own_logit_delta = self
                        .rerank_near
                        .and_then(|near| {
                            target
                                .cands
                                .get(&target.order[i].0)
                                .and_then(|c| near.get(&c.project))
                        })
                        .copied()
                        .unwrap_or(0.0);
                    RankedEntry {
                        order_idx: i,
                        s1_raw: raw,
                        s1_rank: 0,
                        effective: apply_own_project_prior(raw, own_logit_delta),
                        own_logit_delta,
                        final_raw: raw,
                        stage2: false,
                    }
                })
                .collect();
            ranked.sort_by(|a, b| {
                b.effective
                    .total_cmp(&a.effective)
                    .then(a.order_idx.cmp(&b.order_idx))
            });
            for (k, e) in ranked.iter_mut().enumerate() {
                e.s1_rank = k + 1;
            }
            ranked_corpora.push((sc, ranked));
        }

        // 2. Optional Stage 2 cascade over the top `top_k` of eligible corpora.
        let mut s2_failed_indices: HashSet<usize> = HashSet::new();
        let mut s2_applied_k: Vec<usize> = vec![0; ranked_corpora.len()];
        if !self.skip_stage2
            && let Some(s2_cfg) = rc.stage2_cfg()
        {
            let mut s2_by_query: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
            let mut eligible_k: Vec<usize> = Vec::with_capacity(ranked_corpora.len());
            for (sc, ranked) in &ranked_corpora {
                let s1_best = ranked
                    .iter()
                    .map(|e| e.s1_raw)
                    .fold(f64::NEG_INFINITY, f64::max);
                let k = if stage2_eligible(&sc.corpus, self.corpora, s2_cfg, s1_best, cfg.min_score)
                {
                    s2_cfg.top_k.min(ranked.len())
                } else {
                    0
                };
                eligible_k.push(k);
                for e in ranked.iter().take(k) {
                    let q = self
                        .query_of
                        .get(&target.order[e.order_idx].0)
                        .map_or(self.query, String::as_str);
                    s2_by_query.entry(q).or_default().push(e.order_idx);
                }
            }
            if !s2_by_query.is_empty() {
                let s2_chars = if s2_cfg.doc_chars == 0 {
                    cfg.doc_chars
                } else {
                    s2_cfg.doc_chars
                };
                let t2 = Instant::now();
                let mut s2_scores: HashMap<usize, f64> = HashMap::new();
                let mut s2_err: Option<String> = None;
                let mut total_s2 = 0usize;
                for (q, idxs) in &s2_by_query {
                    let docs: Vec<String> = idxs
                        .iter()
                        .map(|i| {
                            let d = doc_texts
                                .get(i)
                                .map(String::as_str)
                                .unwrap_or(target.order[*i].0.as_str());
                            d.chars().take(s2_chars).collect()
                        })
                        .collect();
                    total_s2 += docs.len();
                    match rc.score_stage2(q, &docs) {
                        Ok(scores) => {
                            for (&i, s) in idxs.iter().zip(scores) {
                                s2_scores.insert(i, s);
                            }
                        }
                        Err(e) => {
                            s2_err = Some(format!("{e:#}"));
                            break;
                        }
                    }
                }
                let s2_ms = round1(t2.elapsed().as_secs_f64() * 1000.0);
                info.stage2_model = Some(if s2_cfg.model.is_empty() {
                    s2_cfg.endpoint.clone()
                } else {
                    s2_cfg.model.clone()
                });
                info.stage2_ms = Some(s2_ms);
                match s2_err {
                    None => {
                        info.stage2_scored = Some(total_s2);
                        for (((_, ranked), k), applied) in ranked_corpora
                            .iter_mut()
                            .zip(eligible_k)
                            .zip(s2_applied_k.iter_mut())
                        {
                            if k == 0 {
                                continue;
                            }
                            apply_stage2_slice(ranked, k, &s2_scores);
                            *applied = k;
                        }
                    }
                    Some(err) => {
                        info.stage2_error = Some(err);
                        for idxs in s2_by_query.values() {
                            s2_failed_indices.extend(idxs.iter().copied());
                        }
                    }
                }
            }
        }

        // 3. Write final ranked candidates into target slots and record calibrated scores.
        for ((sc, ranked), s2_k) in ranked_corpora.into_iter().zip(s2_applied_k) {
            // For corpora where Stage 2 ran, `info.top` reflects Stage 2's
            // calibrated top score rather than un-rescored Stage 1 tail scores.
            let top_slice = if s2_k > 0 {
                &ranked[..s2_k]
            } else {
                &ranked[..]
            };
            for e in top_slice {
                info.top = Some(info.top.map_or(e.final_raw, |t: f64| t.max(e.final_raw)));
            }
            let moved: Vec<(String, f64)> = ranked
                .iter()
                .map(|e| target.order[e.order_idx].clone())
                .collect();
            let chosen_set: HashSet<usize> = sc.slots.iter().copied().collect();
            let target_set: HashSet<usize> = sc.target_slots.iter().copied().collect();
            let displaced: Vec<(String, f64)> = sc
                .target_slots
                .iter()
                .filter(|i| !chosen_set.contains(i))
                .map(|&i| target.order[i].clone())
                .collect();
            let vacated: Vec<usize> = sc
                .slots
                .iter()
                .copied()
                .filter(|i| !target_set.contains(i))
                .collect();
            debug_assert_eq!(displaced.len(), vacated.len());
            for (k, (&dst, (id_score, entry))) in sc
                .target_slots
                .iter()
                .zip(moved.into_iter().zip(&ranked))
                .enumerate()
            {
                let note = if entry.stage2 {
                    if entry.own_logit_delta > 0.0 {
                        format!(
                            "rerank #{} ({:.3}, s2 from s1 #{} {:.3}, {OWN_PROJECT_EXPLAIN_TAG}{:.2} logit)",
                            k + 1,
                            entry.final_raw,
                            entry.s1_rank,
                            entry.s1_raw,
                            entry.own_logit_delta
                        )
                    } else {
                        format!(
                            "rerank #{} ({:.3}, s2 from s1 #{} {:.3})",
                            k + 1,
                            entry.final_raw,
                            entry.s1_rank,
                            entry.s1_raw
                        )
                    }
                } else if s2_k > 0 {
                    if entry.own_logit_delta > 0.0 {
                        format!(
                            "rerank #{} ({:.3}, s1 tail, {OWN_PROJECT_EXPLAIN_TAG}{:.2} logit)",
                            k + 1,
                            entry.final_raw,
                            entry.own_logit_delta
                        )
                    } else {
                        format!("rerank #{} ({:.3}, s1 tail)", k + 1, entry.final_raw)
                    }
                } else if entry.own_logit_delta > 0.0 {
                    format!(
                        "rerank #{} ({:.3}, {OWN_PROJECT_EXPLAIN_TAG}{:.2} logit)",
                        k + 1,
                        entry.final_raw,
                        entry.own_logit_delta
                    )
                } else {
                    format!("rerank #{} ({:.3})", k + 1, entry.final_raw)
                };
                let exp = target.explain.entry(id_score.0.clone()).or_default();
                if s2_failed_indices.contains(&entry.order_idx) {
                    exp.insert(0, "rerank stage2 failed: stage1 order kept".into());
                }
                exp.insert(0, note);
                target.rerank_of.insert(id_score.0.clone(), entry.final_raw);
                target.order[dst] = id_score;
            }
            for (dst, val) in vacated.into_iter().zip(displaced) {
                target.order[dst] = val;
            }
        }
    }
}

/// Whether `corpus` runs Stage 2. When `corpus == "flat"`, eligibility is
/// checked against `active_corpora` so `[reranker.stage2].corpora` is honored
/// on single-corpus (`--corpus prose`) and `--kind` searches too. Side corpora
/// (`session`, `memory`, `work`) short-circuit when Stage 1's best score is
/// already below `min_score`.
fn stage2_eligible(
    corpus: &str,
    active_corpora: &[String],
    s2: &RerankerStage2,
    s1_best: f64,
    min_score: f64,
) -> bool {
    let eligible_name = |c: &str| {
        if s2.corpora.is_empty() {
            CRAWLED.contains(&c)
        } else {
            s2.corpora.iter().any(|x| x == c)
        }
    };
    if corpus == "flat" {
        return active_corpora.iter().any(|c| eligible_name(c));
    }
    if !eligible_name(corpus) {
        return false;
    }
    if !CRAWLED.contains(&corpus) && min_score > 0.0 && s1_best < min_score {
        return false;
    }
    true
}

/// Reorders the top-`k` slice in place by Stage 2 effective score, preserving
/// Stage 1 rank on ties, and clamps un-rescored Stage 1 tail scores (`ranked[k..]`)
/// strictly descending below `s2_min` (preserving Stage 1 rank order without
/// ties or `min_score` inversions against Stage 2 hits).
fn apply_stage2_slice(ranked: &mut [RankedEntry], k: usize, s2_scores: &HashMap<usize, f64>) {
    let (head, tail) = ranked.split_at_mut(k.min(ranked.len()));
    for e in head.iter_mut() {
        if let Some(&s2) = s2_scores.get(&e.order_idx) {
            e.final_raw = s2;
            e.effective = apply_own_project_prior(s2, e.own_logit_delta);
            e.stage2 = true;
        }
    }
    head.sort_by(|a, b| {
        b.effective
            .total_cmp(&a.effective)
            .then(a.s1_rank.cmp(&b.s1_rank))
    });
    if tail.is_empty() || head.is_empty() {
        return;
    }
    let s2_min = head
        .iter()
        .map(|e| e.final_raw)
        .fold(f64::INFINITY, f64::min);
    let mut prev = s2_min;
    for e in tail.iter_mut() {
        let step = 1e-5_f64.max(prev.abs() * 1e-9);
        let ceil = prev - step;
        let clamped = e.s1_raw.min(ceil);
        e.final_raw = clamped;
        prev = clamped;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage2_eligibility_honors_corpora_on_flat_and_short_circuits_weak_side() {
        let code_prose = vec!["code".to_string(), "prose".to_string()];
        let prose_only = vec!["prose".to_string()];
        let s2 = RerankerStage2 {
            enabled: true,
            ..Default::default()
        };
        assert!(stage2_eligible("flat", &code_prose, &s2, 0.05, 0.15));
        assert!(stage2_eligible("code", &code_prose, &s2, 0.05, 0.15));
        assert!(stage2_eligible("prose", &code_prose, &s2, 0.05, 0.15));
        assert!(!stage2_eligible("session", &code_prose, &s2, 0.9, 0.15));
        assert!(!stage2_eligible("memory", &code_prose, &s2, 0.9, 0.15));

        let s2_side = RerankerStage2 {
            enabled: true,
            corpora: vec!["code".into(), "memory".into()],
            ..Default::default()
        };
        assert!(!stage2_eligible("flat", &prose_only, &s2_side, 0.9, 0.15));
        assert!(stage2_eligible("flat", &code_prose, &s2_side, 0.9, 0.15));
        assert!(!stage2_eligible("prose", &code_prose, &s2_side, 0.9, 0.15));
        assert!(!stage2_eligible(
            "memory",
            &code_prose,
            &s2_side,
            0.10,
            0.15
        ));
        assert!(stage2_eligible("memory", &code_prose, &s2_side, 0.40, 0.15));
    }

    #[test]
    fn own_project_logit_prior_is_monotone_calibrated_and_bounded() {
        // Delta derivation from [priors].own_project
        assert_eq!(own_project_logit_delta(0.0), 0.0);
        assert_eq!(own_project_logit_delta(1.0), 0.0);
        assert_eq!(own_project_logit_delta(f64::NAN), 0.0);
        assert!((own_project_logit_delta(2.0) - 0.75).abs() < 1e-12);
        assert!((own_project_logit_delta(3.0) - OWN_PROJECT_LOGIT_PRIOR).abs() < 1e-12);
        assert!((own_project_logit_delta(10.0) - OWN_PROJECT_LOGIT_PRIOR).abs() < 1e-12);

        let d = OWN_PROJECT_LOGIT_PRIOR;
        // Weak own-project noise stays low; never overtakes a strong cross-project hit (0.80).
        let weak = apply_own_project_prior(0.05, d);
        assert!((weak - 0.1909).abs() < 1e-3, "weak={weak}");
        assert!(weak < 0.80);

        // Solid own-project match (0.65) pulls ahead of a strong competing hit (0.82).
        let solid = apply_own_project_prior(0.65, d);
        assert!((solid - 0.8927).abs() < 1e-3, "solid={solid}");
        assert!(solid > 0.82);

        // Near-certain cross-project hit (0.97) still beats a mediocre own-project hit (0.75).
        let med = apply_own_project_prior(0.75, d);
        assert!((med - 0.9308).abs() < 1e-3, "med={med}");
        assert!(med < 0.97);

        // Strictly monotone across negative, zero, probability interior, and >=1.0 endpoints.
        let grid = [-2.0, -0.5, 0.0, 1e-9, 0.05, 0.5, 0.999999, 1.0, 2.5];
        let mapped: Vec<f64> = grid
            .iter()
            .map(|&x| apply_own_project_prior(x, d))
            .collect();
        for w in mapped.windows(2) {
            assert!(w[0] < w[1], "not strictly monotone: {} >= {}", w[0], w[1]);
        }
        assert_eq!(apply_own_project_prior(-0.5, d), -0.5);
        assert_eq!(apply_own_project_prior(0.0, d), 0.0);
        assert_eq!(apply_own_project_prior(1.0, d), 1.0);
        assert_eq!(apply_own_project_prior(2.5, d), 2.5);
        assert_eq!(apply_own_project_prior(0.65, 0.0), 0.65);
        assert!(apply_own_project_prior(f64::NAN, d).is_nan());
    }

    #[test]
    fn stage2_reorders_top_k_and_clamps_stage1_tail_scales() {
        let make = || {
            [
                RankedEntry {
                    order_idx: 0,
                    s1_raw: 0.95,
                    s1_rank: 1,
                    effective: 0.95,
                    own_logit_delta: 0.0,
                    final_raw: 0.95,
                    stage2: false,
                },
                RankedEntry {
                    order_idx: 1,
                    s1_raw: 0.88,
                    s1_rank: 2,
                    effective: 0.88,
                    own_logit_delta: 0.0,
                    final_raw: 0.88,
                    stage2: false,
                },
                RankedEntry {
                    order_idx: 2,
                    s1_raw: 0.73,
                    s1_rank: 3,
                    effective: 0.73,
                    own_logit_delta: 0.0,
                    final_raw: 0.73,
                    stage2: false,
                },
            ]
        };

        // Case 1: Stage 2 has a passing hit (0.525) and a rejected hit (0.10).
        // Tail item (s1=0.73) must be clamped below s2_min (0.10) so it cannot
        // invert r.hits or sneak past min_score ahead of Stage 2's rejected #2.
        let mut entries = make();
        let s2_scores = HashMap::from([(0usize, 0.10), (1usize, 0.525)]);
        apply_stage2_slice(&mut entries, 2, &s2_scores);
        assert_eq!(entries[0].order_idx, 1);
        assert!(entries[0].stage2);
        assert!((entries[0].final_raw - 0.525).abs() < 1e-9);
        assert_eq!(entries[1].order_idx, 0);
        assert!((entries[1].final_raw - 0.10).abs() < 1e-9);
        assert_eq!(entries[2].order_idx, 2);
        assert!(!entries[2].stage2);
        assert!(
            entries[2].final_raw < entries[1].final_raw,
            "tail {} must stay below Stage 2 min {}",
            entries[2].final_raw,
            entries[1].final_raw
        );

        // Case 2: Own-project tail hit above min_score is NOT penalized below
        // min_score, and multiple clamped tail items stay strictly descending
        // in Stage 1 order (no ties falling back to pre-rerank RRF order).
        let mut multi_tail = vec![
            make()[0].clone(),
            make()[1].clone(),
            RankedEntry {
                order_idx: 2,
                s1_raw: 0.80,
                s1_rank: 3,
                effective: apply_own_project_prior(0.80, OWN_PROJECT_LOGIT_PRIOR),
                own_logit_delta: OWN_PROJECT_LOGIT_PRIOR,
                final_raw: 0.80,
                stage2: false,
            },
            RankedEntry {
                order_idx: 3,
                s1_raw: 0.70,
                s1_rank: 4,
                effective: 0.70,
                own_logit_delta: 0.0,
                final_raw: 0.70,
                stage2: false,
            },
        ];
        let s2_pass = HashMap::from([(0usize, 0.17), (1usize, 0.50)]);
        apply_stage2_slice(&mut multi_tail, 2, &s2_pass);
        assert!(multi_tail[2].final_raw >= 0.15 && multi_tail[2].final_raw < 0.17);
        assert!(multi_tail[3].final_raw < multi_tail[2].final_raw);

        // Case 3: Stage 2 rejects ALL top-k (including <= 0.0 raw logits).
        // Tail items stay strictly below s2_min with no ties.
        let mut rejected = make();
        let s2_rej = HashMap::from([(0usize, 0.0), (1usize, -0.5)]);
        apply_stage2_slice(&mut rejected, 2, &s2_rej);
        assert!(rejected[2].final_raw < -0.5);

        // Case 4: Stage 2 respects own-project Bayesian log-odds prior (0.65 own > 0.82 other,
        // while 0.05 own noise < 0.82 other).
        let mut own_s2 = vec![
            RankedEntry {
                order_idx: 0,
                s1_raw: 0.90,
                s1_rank: 1,
                effective: 0.90,
                own_logit_delta: 0.0,
                final_raw: 0.90,
                stage2: false,
            },
            RankedEntry {
                order_idx: 1,
                s1_raw: 0.80,
                s1_rank: 2,
                effective: apply_own_project_prior(0.80, OWN_PROJECT_LOGIT_PRIOR),
                own_logit_delta: OWN_PROJECT_LOGIT_PRIOR,
                final_raw: 0.80,
                stage2: false,
            },
        ];
        apply_stage2_slice(
            &mut own_s2,
            2,
            &HashMap::from([(0usize, 0.82), (1usize, 0.65)]),
        );
        assert_eq!(
            own_s2[0].order_idx, 1,
            "own-project 0.65 (+1.5 logit -> 0.893) should beat other 0.82"
        );

        let mut own_noise = vec![own_s2[1].clone(), own_s2[0].clone()];
        own_noise[0].order_idx = 0;
        own_noise[0].own_logit_delta = 0.0;
        own_noise[1].order_idx = 1;
        own_noise[1].own_logit_delta = OWN_PROJECT_LOGIT_PRIOR;
        apply_stage2_slice(
            &mut own_noise,
            2,
            &HashMap::from([(0usize, 0.82), (1usize, 0.05)]),
        );
        assert_eq!(
            own_noise[0].order_idx, 0,
            "own-project noise 0.05 (+1.5 logit -> 0.191) must stay below other 0.82"
        );
    }
}
