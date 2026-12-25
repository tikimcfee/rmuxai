//! Cross-encoder reranking over top candidates per corpus (or one shared flat
//! pool), batched into a single text fetch and `/score` round-trip per query.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use anyhow::Result;

use crate::config::Reranker;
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
}

impl RerankRequest<'_> {
    /// Reorders each corpus's top `[reranker].depth` candidates by the
    /// reranker's scores, in the places they held (another corpus's candidates
    /// keep theirs); pins, when kept, keep their places and aren't sent. On a
    /// timeout or an error nothing moves, and the report says why.
    pub(super) fn apply(
        &self,
        pg: &Pg,
        rc: &pg_rerank::Client,
        target: &mut RerankTarget<'_>,
    ) -> RerankInfo {
        let cfg = &pg.cfg.reranker;
        let mut info = RerankInfo {
            model: cfg.model.clone(),
            depth: self.depth_report(cfg),
            ..Default::default()
        };
        let by_corpus = self.plan_corpus_slots(cfg, target.order, target.cands);
        let t0 = Instant::now();
        let result = self.score_batches(pg, rc, &by_corpus, target.order);
        info.ms = round1(t0.elapsed().as_secs_f64() * 1000.0);
        match result {
            Ok(scored) => {
                self.apply_scored(scored, target, &mut info);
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
    /// SQL text fetch + ONE reranker HTTP `/score` call (collapses 4 serial
    /// side-corpus round-trips into 1 while keeping per-corpus slot sorting).
    fn score_batches(
        &self,
        pg: &Pg,
        rc: &pg_rerank::Client,
        by_corpus: &BTreeMap<String, CorpusSlots>,
        order: &[(String, f64)],
    ) -> Result<Vec<ScoredCorpus>> {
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
        let mut scores: HashMap<usize, f64> = HashMap::new();
        for (q, qs) in &by_query {
            let ids: Vec<String> = qs.iter().map(|&i| order[i].0.clone()).collect();
            let docs = pg_rerank::texts(pg, &ids, self.terms)?;
            for (&i, s) in qs.iter().zip(rc.score(q, &docs)?) {
                scores.insert(i, s);
            }
        }
        let mut out = Vec::with_capacity(by_corpus.len());
        for slots in by_corpus.values() {
            let s: Vec<f64> = slots.chosen.iter().map(|i| scores[i]).collect();
            out.push(ScoredCorpus {
                slots: slots.chosen.clone(),
                target_slots: slots.target.clone(),
                scores: s,
            });
        }
        Ok(out)
    }

    fn apply_scored(
        &self,
        scored: Vec<ScoredCorpus>,
        target: &mut RerankTarget<'_>,
        info: &mut RerankInfo,
    ) {
        for ScoredCorpus {
            slots,
            target_slots,
            scores,
        } in scored
        {
            info.scored += slots.len();
            for &s in &scores {
                info.top = Some(info.top.map_or(s, |t: f64| t.max(s)));
            }
            // The slots' entities, best effective rerank score first (ties by fused place).
            // Raw reranker probability is preserved in `rerank_of` and `--explain`.
            let mut ranked: Vec<(usize, f64, f64, f64)> = slots
                .iter()
                .copied()
                .zip(scores)
                .map(|(i, raw)| {
                    let mult = self
                        .rerank_near
                        .and_then(|near| {
                            target
                                .cands
                                .get(&target.order[i].0)
                                .and_then(|c| near.get(&c.project))
                        })
                        .copied()
                        .unwrap_or(1.0);
                    (i, raw, raw * mult, mult)
                })
                .collect();
            ranked.sort_by(|a, b| b.2.total_cmp(&a.2).then(a.0.cmp(&b.0)));
            let moved: Vec<(String, f64)> = ranked
                .iter()
                .map(|(i, _, _, _)| target.order[*i].clone())
                .collect();
            let chosen_set: HashSet<usize> = slots.iter().copied().collect();
            let target_set: HashSet<usize> = target_slots.iter().copied().collect();
            let displaced: Vec<(String, f64)> = target_slots
                .iter()
                .filter(|i| !chosen_set.contains(i))
                .map(|&i| target.order[i].clone())
                .collect();
            let vacated: Vec<usize> = slots
                .iter()
                .copied()
                .filter(|i| !target_set.contains(i))
                .collect();
            debug_assert_eq!(displaced.len(), vacated.len());
            for (k, (&dst, (id_score, (_, s, _, mult)))) in target_slots
                .iter()
                .zip(moved.into_iter().zip(&ranked))
                .enumerate()
            {
                let note = if *mult > 1.0 {
                    format!("rerank #{} ({s:.3}, own project ×{mult})", k + 1)
                } else {
                    format!("rerank #{} ({s:.3})", k + 1)
                };
                target
                    .explain
                    .entry(id_score.0.clone())
                    .or_default()
                    .insert(0, note);
                target.rerank_of.insert(id_score.0.clone(), *s);
                target.order[dst] = id_score;
            }
            for (dst, val) in vacated.into_iter().zip(displaced) {
                target.order[dst] = val;
            }
        }
    }
}
