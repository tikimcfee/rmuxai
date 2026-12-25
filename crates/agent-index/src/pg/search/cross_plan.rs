//! Cross-project search orchestration (`[cross]`): routing, own-project
//! softening, per-project and per-part sub-query pooling, co-touched session
//! expansion, and reranker pool slot allocation.

use std::collections::{HashMap, HashSet};

use anyhow::Result;

use crate::config::Config;
use crate::model;
use crate::names;
use crate::pg::{Pg, cross};
use crate::query::{CrossInfo, SearchOptions};

use super::retrieve::{Ask, Cand, Context, Fused, FusedRun, content_of, query_vecs};
use super::scoring::ScoredPool;
use super::{CRAWLED, Lexical, QueryEmbed, StageTimer};

/// Shared read-only context passed into cross-project routing and sub-query stages.
pub(super) struct CrossRunCtx<'a> {
    pub(super) o: &'a SearchOptions,
    pub(super) content: &'a [String],
    pub(super) lexical: Lexical,
    pub(super) ctx: &'a Context,
}

/// Owns `[cross]` state across the search pipeline, including local-list
/// scoping, routed project spans, sub-query origins, and diagnostics.
pub(super) struct CrossState {
    pub(super) crossing: bool,
    pub(super) parts: Vec<String>,
    pub(super) full_names: Vec<String>,
    named: Vec<String>,
    can_soften: bool,
    spans: Vec<String>,
    pub(super) info: CrossInfo,
    origin: HashMap<String, (String, f64)>,
    own: HashMap<String, Vec<String>>,
    part_text: HashMap<String, String>,
    pub(super) near: HashMap<String, f64>,
    pub(super) local: bool,
    pub(super) near_names: Vec<String>,
}

impl CrossState {
    pub(super) fn new(
        cfg: &Config,
        o: &SearchOptions,
        ctx: &Context,
        corpora: &[String],
        terms: &[String],
    ) -> Self {
        let x = &cfg.cross;
        // [cross]: a search over the whole tree, of the crawled corpora, may
        // span projects; the caller's parts of a query (`o.queries`) are
        // searched each on their own.
        let spans_tree = o.project.is_empty()
            && o.under.is_empty()
            && o.scope.is_empty()
            && corpora.iter().all(|c| CRAWLED.contains(&c.as_str()));
        let parts: Vec<String> = if o.queries.len() >= 2 && spans_tree {
            o.queries.clone()
        } else {
            Vec::new()
        };
        let crossing = spans_tree && (x.any() || !parts.is_empty());
        let mut info = CrossInfo::default();
        let mut near = ctx.near.clone();
        let full_names: Vec<String> = {
            let mut v: Vec<String> = ctx.full.iter().cloned().collect();
            v.sort();
            v
        };
        let named = if crossing {
            cross::named_projects(&o.query, &full_names, &o.caller_project)
        } else {
            Vec::new()
        };
        // Why the query reads as spanning projects, known before any list: it
        // comes in parts, compares, or names another project (with routing on,
        // a name counts once the route agrees).
        if crossing {
            info.reason = if !parts.is_empty() {
                Some("queries".into())
            } else if cross::compares(terms) {
                Some("compares".into())
            } else if !named.is_empty() && !x.route {
                Some(format!("names {}", named.join(", ")))
            } else {
                None
            };
        }
        let can_soften = crossing && x.own_project > 0.0 && !o.caller_project.is_empty();
        if can_soften && info.reason.is_some() {
            soften_near(&mut near, x.own_project);
            info.softened = true;
        }
        // Scope `HERE` local lists strictly to the caller's own project (never
        // every depended-on workspace), so a large dependency like `makepad`
        // cannot flood the local lists with thousands of unrelated files.
        let local = cfg.search.local_lists
            && !o.caller_project.is_empty()
            && near.contains_key(&o.caller_project)
            && o.project.is_empty()
            && o.scope.is_empty()
            && !info.softened;
        let near_names: Vec<String> = if local {
            vec![o.caller_project.clone()]
        } else {
            Vec::new()
        };
        Self {
            crossing,
            parts,
            full_names,
            named,
            can_soften,
            spans: Vec::new(),
            info,
            origin: HashMap::new(),
            own: HashMap::new(),
            part_text: HashMap::new(),
            near,
            local,
            near_names,
        }
    }

    pub(super) fn pool_depth(cfg: &Config) -> usize {
        if cfg.cross.pool_depth > 0 {
            cfg.cross.pool_depth
        } else {
            cfg.reranker.flat_depth
        }
    }

    /// Runs `[cross]` project routing and late own-project softening (re-running
    /// the fused statement without local lists when softened late).
    pub(super) fn route_and_soften(
        &mut self,
        pg: &Pg,
        run_ctx: &CrossRunCtx<'_>,
        ask: &Ask<'_>,
        qvec: Option<&String>,
        fused: &mut Fused,
        timer: &mut StageTimer,
    ) -> Result<()> {
        let x = &pg.cfg.cross;
        let o = run_ctx.o;
        let ctx = run_ctx.ctx;
        let mass = |cands: &HashMap<String, Cand>| -> Vec<(String, f64)> {
            let mut m: Vec<(&String, &Cand)> =
                cands.iter().filter(|(_, c)| !c.lists.is_empty()).collect();
            m.sort_by(|a, b| b.1.rrf.total_cmp(&a.1.rrf).then_with(|| a.0.cmp(b.0)));
            m.into_iter()
                .map(|(_, c)| (c.project.clone(), c.rrf))
                .collect()
        };
        if self.crossing && x.route {
            let scores = cross::route(
                pg,
                run_ctx.content,
                qvec,
                &mass(&fused.cands),
                &self.named,
                &ctx.full,
                run_ctx.lexical,
            )?;
            let routed = cross::routed(&scores, x.route_projects, x.route_ratio);
            let top: Vec<&String> = scores.iter().take(x.route_projects).map(|s| &s.0).collect();
            let confirmed: Vec<String> = self
                .named
                .iter()
                .filter(|n| top.contains(n))
                .cloned()
                .collect();
            if self.info.reason.is_none() {
                if !confirmed.is_empty() {
                    self.info.reason = Some(format!("names {}", confirmed.join(", ")));
                } else if routed.len() >= 2 && (o.caller_project.is_empty() || x.route_caller) {
                    // From inside a project the route alone doesn't say the
                    // query spans projects (unless `route_caller`): almost any
                    // query has a second project with some mass.
                    self.info.reason = Some("routed".into());
                }
            }
            if self.parts.is_empty() && self.info.reason.is_some() {
                // The routed projects, the confirmed names, and for a
                // comparison routed to one project, the next one too.
                self.spans = routed;
                for n in &confirmed {
                    if !self.spans.contains(n) {
                        self.spans.push(n.clone());
                    }
                }
                if self.spans.len() < 2
                    && let Some(next) = scores
                        .iter()
                        .map(|s| &s.0)
                        .find(|p| !self.spans.contains(p))
                {
                    self.spans.push(next.clone());
                }
            }
            self.info.routed = scores
                .iter()
                .take(8)
                .map(|(p, s)| (p.clone(), (s * 1000.0).round() / 1000.0))
                .collect();
            timer.lap("route");
        } else if self.crossing
            && self.parts.is_empty()
            && self.info.reason.is_some()
            && !self.named.is_empty()
        {
            self.spans = self.named.clone();
        }
        // Softened late (the route said so): the lists scoped to the caller's
        // project ran, so the statement runs again without them.
        if self.can_soften && !self.info.softened && self.info.reason.is_some() {
            soften_near(&mut self.near, x.own_project);
            self.info.softened = true;
            if self.local {
                self.local = false;
                self.near_names = self.near.keys().cloned().collect();
                self.near_names.sort();
                let run = FusedRun {
                    o,
                    lexical: run_ctx.lexical,
                    local: self.local,
                    near_names: &self.near_names,
                    ctx,
                };
                *fused = run.execute(pg, ask)?;
                timer.lap("fused statement");
            }
        }
        Ok(())
    }

    /// Runs `[cross]` per-project split sub-queries and multi-part sub-queries,
    /// pooling each into `cands`.
    pub(super) fn run_subqueries(
        &mut self,
        pg: &Pg,
        run_ctx: &CrossRunCtx<'_>,
        ask: &Ask<'_>,
        embed: Option<QueryEmbed>,
        cands: &mut HashMap<String, Cand>,
        timer: &mut StageTimer,
    ) -> Result<()> {
        let cfg = &pg.cfg;
        let x = &cfg.cross;
        let o = run_ctx.o;
        let ctx = run_ctx.ctx;
        // [cross] sub-queries: each spanned project searched on its own, and
        // each of the caller's parts; pooled into the candidates.
        if self.crossing && x.split && self.spans.len() >= 2 {
            for p in &self.spans {
                let sub_o = SearchOptions {
                    project: p.clone(),
                    ..o.clone()
                };
                // The whole ask (labels and pins too), inside the project.
                let run = FusedRun {
                    o: &sub_o,
                    lexical: run_ctx.lexical,
                    local: false,
                    near_names: &[],
                    ctx,
                };
                let mut sub = run.execute(pg, ask)?;
                for c in sub.cands.values_mut() {
                    c.rrf *= x.split_raise;
                }
                let ids = pool_sub(
                    cands,
                    sub,
                    x.split_depth,
                    &format!("in {p}"),
                    p,
                    &mut self.origin,
                );
                self.own.insert(p.clone(), ids);
                self.info.sub.push(format!("project:{p}"));
            }
            timer.lap("split");
        }
        for (i, part) in self.parts.iter().enumerate() {
            let pt = names::query_terms(part);
            if pt.is_empty() {
                continue;
            }
            let pc = content_of(&pt);
            let ptri: Vec<String> = pc
                .iter()
                .filter(|t| t.chars().count() >= 3)
                .cloned()
                .collect();
            let pv = query_vecs(embed, &ctx.dense, part)?;
            let key = format!("query:{}", i + 1);
            let a = Ask::lists_only(&pc, &ptri, &pv);
            let run = FusedRun {
                o,
                lexical: run_ctx.lexical,
                local: self.local,
                near_names: &self.near_names,
                ctx,
            };
            let sub = run.execute(pg, &a)?;
            let ids = pool_sub(
                cands,
                sub,
                cfg.search.list_depth as usize,
                &format!("query {}", i + 1),
                &key,
                &mut self.origin,
            );
            self.own.insert(key.clone(), ids);
            self.part_text.insert(key.clone(), part.clone());
            self.info.sub.push(key);
        }
        if !self.parts.is_empty() {
            timer.lap("parts");
        }
        self.info.spans = self.spans.clone();
        Ok(())
    }

    /// `[cross] touched`: pulls in files sessions touched alongside the top files.
    pub(super) fn expand_touched(
        &mut self,
        pg: &Pg,
        o: &SearchOptions,
        corpora: &[String],
        cands: &mut HashMap<String, Cand>,
        scored: &mut ScoredPool,
        timer: &mut StageTimer,
    ) -> Result<()> {
        let x = &pg.cfg.cross;
        if !(self.crossing && x.touched && o.kind.is_empty()) {
            return Ok(());
        }
        let pool_depth = Self::pool_depth(&pg.cfg);
        let order = scored.sorted_order();
        let mut seeds: Vec<String> = Vec::new();
        for (id, _) in &order {
            let f = model::file_of(id).to_string();
            if !seeds.contains(&f) {
                seeds.push(f);
            }
            if seeds.len() >= x.touched_seeds {
                break;
            }
        }
        let nbrs = cross::touched(pg, &seeds)?;
        let cutoff = order
            .get(pool_depth.saturating_sub(1))
            .or(order.last())
            .map(|s| s.1.max(0.0))
            .unwrap_or(0.0);
        let strongest = nbrs.first().map(|n| n.strength).unwrap_or(0.0);
        let missing: Vec<String> = nbrs
            .iter()
            .filter(|n| !cands.contains_key(&n.id))
            .map(|n| n.id.clone())
            .collect();
        if !missing.is_empty() {
            for r in pg.query(
                "SELECT e.id, e.kind, e.project, e.rel, e.importance, e.corpus, e.origin_host,
                        coalesce(pf.content_key, e.content_key)
                 FROM entities e LEFT JOIN entities pf ON pf.id = split_part(e.id, '#', 1)
                 WHERE e.id = ANY($1) AND e.corpus = ANY($2)",
                &[&missing, &corpora],
            )? {
                cands.insert(
                    r.get(0),
                    Cand {
                        kind: r.get(1),
                        project: r.get(2),
                        rel: r.get(3),
                        importance: r.get(4),
                        corpus: r.get(5),
                        rrf: 0.0,
                        lists: Vec::new(),
                        origin_host: r.get(6),
                        file_content_key: r.get(7),
                    },
                );
            }
        }
        for n in &nbrs {
            if !cands.contains_key(&n.id) || strongest <= 0.0 {
                continue;
            }
            let bonus = x.touched_weight * n.strength / strongest * cutoff;
            *scored.score.entry(n.id.clone()).or_insert(0.0) += bonus;
            scored
                .explain
                .entry(n.id.clone())
                .or_default()
                .push(format!(
                    "touched in {} session{} with {} +{bonus:.4}",
                    n.sessions,
                    if n.sessions == 1 { "" } else { "s" },
                    n.via
                ));
            self.info.touched += 1;
        }
        timer.lap("touched");
        Ok(())
    }

    /// Re-sorts each key's own candidates by their post-prior scores.
    pub(super) fn sort_own_candidates(&mut self, score: &HashMap<String, f64>) {
        // Each key's own candidates by their scores after the priors (a
        // project's tests and fixtures down, as in its own search).
        for ids in self.own.values_mut() {
            ids.sort_by(|a, b| {
                let (sa, sb) = (score.get(a).copied(), score.get(b).copied());
                sb.unwrap_or(f64::MIN)
                    .total_cmp(&sa.unwrap_or(f64::MIN))
                    .then_with(|| a.cmp(b))
            });
        }
    }

    /// `[cross] slots`: reserves places in the reranker pool for each spanned
    /// project or query part, returning `(keys, flat_pool)`.
    pub(super) fn allocate_slots(
        &mut self,
        cfg: &Config,
        rerank_enabled: bool,
        cands: &HashMap<String, Cand>,
        order: &mut Vec<(String, f64)>,
        timer: &mut StageTimer,
    ) -> (Vec<String>, usize) {
        let x = &cfg.cross;
        let pool_depth = Self::pool_depth(cfg);
        let mut flat_pool = cfg.reranker.flat_depth;
        let keys: Vec<String> = if !rerank_enabled {
            // No reranker, no pool.
            Vec::new()
        } else if !self.parts.is_empty() {
            self.info.sub.clone()
        } else if self.crossing && x.slots && self.spans.len() >= 2 {
            self.spans.clone()
        } else if self.crossing && x.slots && !x.route {
            // No route: the projects with the most fused mass.
            let mut m: Vec<(String, f64)> = Vec::new();
            for (id, s) in order.iter() {
                let Some(c) = cands.get(id) else { continue };
                match m.iter_mut().find(|(p, _)| *p == c.project) {
                    Some(e) => e.1 += s.max(0.0),
                    None => m.push((c.project.clone(), s.max(0.0))),
                }
                if m.len() > 4 * x.slot_projects.max(1) {
                    break;
                }
            }
            m.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            cross::routed(&m, x.slot_projects, x.route_ratio)
        } else {
            Vec::new()
        };
        if keys.len() >= 2 {
            let cap = x
                .slot_min
                .max((x.slot_cap * pool_depth as f64).ceil() as usize);
            let key_of = |id: &str| -> String {
                if self.parts.is_empty() {
                    cands.get(id).map(|c| c.project.clone()).unwrap_or_default()
                } else {
                    self.origin.get(id).map(|o| o.0.clone()).unwrap_or_default()
                }
            };
            let file_of = |id: &str| model::file_of(id).to_string();
            let chosen = cross::pool(
                order,
                &keys,
                &self.own,
                cross::Slots {
                    depth: pool_depth,
                    min: x.slot_min,
                    cap,
                    per_file: cfg.search.per_file,
                },
                &key_of,
                &file_of,
            );
            let mut counts: Vec<(String, usize)> = Vec::new();
            for &i in &chosen {
                let k = key_of(&order[i].0);
                match counts.iter_mut().find(|(p, _)| *p == k) {
                    Some(e) => e.1 += 1,
                    None => counts.push((k, 1)),
                }
            }
            self.info.pool = counts;
            *order = cross::pool_first(order, &chosen);
            flat_pool = pool_depth;
            timer.lap("slots");
        }
        (keys, flat_pool)
    }

    /// Each part's candidates are reranked against that part.
    pub(super) fn query_of(&self) -> HashMap<String, String> {
        self.origin
            .iter()
            .filter_map(|(id, (k, _))| self.part_text.get(k).map(|t| (id.clone(), t.clone())))
            .collect()
    }

    pub(super) fn into_info(self) -> Option<CrossInfo> {
        self.crossing.then_some(self.info)
    }
}

fn soften_near(near: &mut HashMap<String, f64>, own_project: f64) {
    for f in near.values_mut() {
        *f = f.min(own_project);
    }
}

/// A sub-query's candidates pooled into `cands` (`[cross]`): its best
/// `take` by fusion score; each scores the better of its two fusion scores,
/// its lists named after `label` (`in alpha: bm25`). `origin` keeps,
/// for each candidate, the sub-query that scored it best and that score.
fn pool_sub(
    cands: &mut HashMap<String, Cand>,
    sub: Fused,
    take: usize,
    label: &str,
    key: &str,
    origin: &mut HashMap<String, (String, f64)>,
) -> Vec<String> {
    let mut ranked: Vec<(String, Cand)> = sub
        .cands
        .into_iter()
        .filter(|(_, c)| !c.lists.is_empty())
        .collect();
    ranked.sort_by(|a, b| b.1.rrf.total_cmp(&a.1.rrf).then_with(|| a.0.cmp(&b.0)));
    // Its best `take` files' candidates, in its order.
    let mut files: HashSet<String> = HashSet::new();
    let ranked: Vec<(String, Cand)> = ranked
        .into_iter()
        .take_while(|(id, _)| {
            files.insert(model::file_of(id).to_string());
            files.len() <= take
        })
        .collect();
    let own: Vec<String> = ranked.iter().map(|(id, _)| id.clone()).collect();
    for (id, mut c) in ranked {
        let lists: Vec<(String, i64, f64)> = c
            .lists
            .iter()
            .map(|(n, r, s)| (format!("{label}: {n}"), *r, *s))
            .collect();
        let better = origin.get(&id).is_none_or(|(_, s)| c.rrf > *s);
        if better {
            origin.insert(id.clone(), (key.to_string(), c.rrf));
        }
        match cands.get_mut(&id) {
            Some(e) => {
                e.rrf = e.rrf.max(c.rrf);
                e.lists.extend(lists);
            }
            None => {
                c.lists = lists;
                cands.insert(id, c);
            }
        }
    }
    own
}
