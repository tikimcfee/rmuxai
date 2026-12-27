//! Candidate scoring, pin application, priors, tier partitioning, unboosted
//! global rerank bias, and final per-file / cross-device candidate selection.

use std::collections::{HashMap, HashSet};

use crate::config::Config;
use crate::files;
use crate::model;
use crate::pg::cross;
use crate::query::{Mapping, SearchOptions};

use super::retrieve::{Cand, Context};
use super::{effective_origin, normalize_origin};

/// Whether a project name appears as a whole word/token in `query_lower` (so a
/// short secondary name like `"pi"` matches `"pi roam plugin"` or `"pi/apps"`,
/// never `"pipeline"`, `"api"`, `"compile"`, or `"snippet"`). Handles both bare
/// names and origin-qualified `<host>/<project>` entries.
fn query_mentions_project(query_lower: &str, project_lower: &str) -> bool {
    if project_lower.is_empty() {
        return false;
    }
    if project_lower.contains('/') {
        let prefix = format!("{project_lower}/");
        return query_lower
            .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-' || c == '.' || c == '/'))
            .any(|tok| tok == project_lower || tok.starts_with(&prefix));
    }
    query_lower
        .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-' || c == '.'))
        .any(|tok| tok == project_lower)
}

/// Projects from `list` that this search does NOT explicitly name (by
/// `--project`, `--scope`, `--under`, the caller working in it, or as a
/// word-bounded token in the query). Matches both bare project names and
/// remote-synced `<origin>/<name>` display names.
pub(super) fn unnamed_projects(
    list: &[String],
    o: &SearchOptions,
    ctx: &Context,
) -> HashSet<String> {
    if list.is_empty() {
        return HashSet::new();
    }
    let query_lower = o.query.to_lowercase();
    let eff_origin = effective_origin(o);
    let matches_arg = |arg: &str, entry: &str| -> bool {
        !arg.is_empty()
            && (arg == entry || arg.rsplit_once('/').is_some_and(|(_, bare)| bare == entry))
    };
    list.iter()
        .filter(|p| {
            let under = ctx
                .projects
                .iter()
                .filter(|(name, _, oh)| {
                    (name == *p || model::display_project(name, oh) == p.as_str())
                        && eff_origin.as_deref().is_none_or(|want| oh == want)
                })
                .any(|(_, path, _)| o.under == *path || o.under.starts_with(&format!("{path}/")));
            let named = matches_arg(&o.project, p)
                || matches_arg(&o.caller_project, p)
                || o.scope.contains(&format!("\"{p}\""))
                || under
                || query_mentions_project(&query_lower, &p.to_lowercase());
            !named
        })
        .cloned()
        .collect()
}

pub(super) fn project_matches_set(project: &str, origin_host: &str, set: &HashSet<String>) -> bool {
    set.contains(project) || set.contains(model::display_project(project, origin_host))
}

pub(super) fn project_matches_list(project: &str, origin_host: &str, list: &[String]) -> bool {
    let disp = model::display_project(project, origin_host);
    list.iter().any(|p| p == project || p == disp)
}

/// Whether a path lives inside a kept-out-of-the-way *directory* (`__archives/`,
/// `archive/`, `old/`, `legacy/`, `deprecated/`, `attic/`). Checks only
/// directory components (never filenames like `__init__.py` or `_layout.tsx`),
/// and does not treat `__tests__` as out-of-the-way when `asks_tests` is true.
pub(super) fn is_out_of_the_way_path(rel: &str, kind: &str, asks_tests: bool) -> bool {
    let dir_part = if kind == "dir" {
        rel
    } else {
        rel.rsplit_once('/').map_or("", |(dirs, _)| dirs)
    };
    if dir_part.is_empty() {
        return false;
    }
    dir_part.split('/').any(|c| {
        if asks_tests && c.eq_ignore_ascii_case("__tests__") {
            return false;
        }
        files::is_out_of_the_way(c)
    })
}

/// Precomputed path, origin, and importance scope for applying v1 priors.
pub(super) struct PriorScope {
    pub(super) origin_filter: Option<String>,
    pub(super) has_multi_origin: bool,
    pub(super) caller_origin: String,
    pub(super) under_targets: bool,
    pub(super) asks_tests: bool,
    pub(super) max_imp: f64,
}

impl PriorScope {
    pub(super) fn from_options(
        o: &SearchOptions,
        ctx: &Context,
        cands: &HashMap<String, Cand>,
    ) -> Self {
        let origin_filter = effective_origin(o);
        let under_parts: Vec<String> = if o.under.is_empty() {
            Vec::new()
        } else {
            ctx.projects
                .iter()
                .filter(|(_, _, oh)| origin_filter.as_deref().is_none_or(|want| oh == want))
                .filter(|(_, p, _)| o.under == *p || o.under.starts_with(&format!("{p}/")))
                .max_by_key(|(_, p, _)| p.len())
                .map(|(_, p, _)| {
                    o.under[p.len()..]
                        .split('/')
                        .filter(|c| !c.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        let has_multi_origin = cands.values().any(|c| !c.origin_host.is_empty());
        let caller_origin = normalize_origin(&o.caller_host, &o.local_host);
        let under_targets = under_parts.iter().any(|c| files::is_out_of_the_way(c));
        let asks_tests = matches!(o.kind.as_str(), "test" | "fixture")
            || under_parts.iter().any(|c| {
                files::FIXTURE_DIRS.contains(&c.as_str())
                    || matches!(c.as_str(), "tests" | "test" | "__tests__")
            });
        Self {
            origin_filter,
            has_multi_origin,
            caller_origin,
            under_targets,
            asks_tests,
            max_imp: ctx.max_imp,
        }
    }
}

pub(super) struct RerankFloor<'a> {
    pub(super) scores: &'a HashMap<String, f64>,
    pub(super) corpora: &'a HashSet<&'a str>,
    pub(super) min_score: f64,
    pub(super) pins: &'a HashSet<String>,
}

/// Partitioning rules for primary, secondary, archived, and out-of-the-way bands.
pub(super) struct TierPolicy {
    pub(super) sunk_secondary: HashSet<String>,
    pub(super) sunk_archived: HashSet<String>,
    pub(super) sink_oow: bool,
    pub(super) asks_tests: bool,
}

impl TierPolicy {
    pub(super) fn new(cfg: &Config, o: &SearchOptions, ctx: &Context, scope: &PriorScope) -> Self {
        let sunk_archived = unnamed_projects(&cfg.search.archived, o, ctx);
        let mut sunk_secondary = unnamed_projects(&cfg.search.secondary, o, ctx);
        sunk_secondary.retain(|p| !sunk_archived.contains(p));
        Self {
            sunk_secondary,
            sunk_archived,
            sink_oow: !scope.under_targets,
            asks_tests: scope.asks_tests,
        }
    }

    /// Ranking band for a candidate:
    /// - `0`: primary active project/file
    /// - `1`: sunk `[search].secondary` (reference/dependency) project
    /// - `2`: sunk `[search].archived` project or `out_of_the_way` directory
    ///   (`__archives/`, `archive/`, `old/`, `legacy/`, `deprecated/`, `attic/`)
    ///   when `--under` did not target it
    pub(super) fn band(&self, c: &Cand) -> u8 {
        if project_matches_set(&c.project, &c.origin_host, &self.sunk_archived)
            || (self.sink_oow && is_out_of_the_way_path(&c.rel, &c.kind, self.asks_tests))
        {
            2
        } else if project_matches_set(&c.project, &c.origin_host, &self.sunk_secondary) {
            1
        } else {
            0
        }
    }

    /// Stable tier partition: primary (`0`), sunk secondary (`1`), sunk archived /
    /// out-of-the-way (`2`), and optionally below-rerank-floor or unreranked tail
    /// noise inside reranked corpora (`3`, so discarded primary noise/overflow
    /// never evicts strong secondary hits from `chosen` in grouped search),
    /// preserving relative order within each band.
    pub(super) fn sink_tiers(
        &self,
        order: &mut Vec<(String, f64)>,
        cands: &HashMap<String, Cand>,
        below_floor: Option<&RerankFloor<'_>>,
    ) {
        if self.sunk_secondary.is_empty()
            && self.sunk_archived.is_empty()
            && !self.sink_oow
            && below_floor.is_none()
        {
            return;
        }
        let mut b0 = Vec::with_capacity(order.len());
        let mut b1 = Vec::new();
        let mut b2 = Vec::new();
        let mut b3 = Vec::new();
        for item in std::mem::take(order) {
            if let Some(rf) = below_floor
                && rf.min_score > 0.0
                && !rf.pins.contains(&item.0)
                && cands
                    .get(&item.0)
                    .is_some_and(|c| rf.corpora.contains(c.corpus.as_str()))
                && rf.scores.get(&item.0).is_none_or(|&s| s < rf.min_score)
            {
                b3.push(item);
                continue;
            }
            let band = cands.get(&item.0).map_or(0, |c| self.band(c));
            match band {
                0 => b0.push(item),
                1 => b1.push(item),
                _ => b2.push(item),
            }
        }
        b0.extend(b1);
        b0.extend(b2);
        b0.extend(b3);
        *order = b0;
    }
}

/// Pin candidate sets passed into [`ScoredPool::from_fused`].
pub(super) struct PinInputs<'a> {
    pub(super) exact: &'a [String],
    pub(super) pinned: &'a [String],
    pub(super) rare: &'a [String],
    pub(super) mapping: &'a [Mapping],
}

/// Candidate scores, explanations, and pinned ids accumulated through fusion,
/// pins, priors, and touched expansion.
pub(super) struct ScoredPool {
    pub(super) score: HashMap<String, f64>,
    pub(super) explain: HashMap<String, Vec<String>>,
    pub(super) pinned_ids: HashSet<String>,
    pub(super) candidates: usize,
}

impl ScoredPool {
    /// Seeds scores and explanations from fused lists and applies v1's pin tiers.
    pub(super) fn from_fused(
        cfg: &Config,
        o: &SearchOptions,
        cands: &HashMap<String, Cand>,
        near: &HashMap<String, f64>,
        pins: &PinInputs<'_>,
    ) -> Self {
        let pri = &cfg.priors;
        // Fusion's scores, and what each list said.
        let mut score: HashMap<String, f64> = HashMap::new();
        let mut explain: HashMap<String, Vec<String>> = HashMap::new();
        for (id, c) in cands {
            if c.lists.is_empty() {
                continue;
            }
            score.insert(id.clone(), c.rrf);
            let ex = explain.entry(id.clone()).or_default();
            for (name, r, s) in &c.lists {
                if name.starts_with("semantic") {
                    ex.push(format!("{name} #{r} ({s:.3})"));
                } else {
                    ex.push(format!("{name} #{r}"));
                }
            }
        }
        // v1's pins and tiers.
        // Only lexical/exact/label/rare matches (never dense `semantic*`, fuzzy
        // `trigram*`, or `typo` lists) establish a nearer tier that suppresses
        // pins in other projects. A `project` entity matching the query name stays
        // pinned unless the caller's own project has a tier-0 exact match, and a
        // specific code-shaped/compound exact name (e.g. `refresh_hidden_terminals`,
        // `WallLayout`, `deliver.rs`) stays pinned at its nearest exact-match tier
        // so weak split-word own-project noise cannot demote the only definition.
        let tier = |id: &str| -> u8 {
            let p = model::project_of_id(id);
            if !o.caller_project.is_empty() && p == o.caller_project {
                0
            } else if near.contains_key(p) {
                1
            } else {
                2
            }
        };
        let has_lexical = |id: &str| -> bool {
            cands.get(id).is_some_and(|c| {
                c.lists.iter().any(|(name, _, _)| {
                    let base = name.rsplit_once(": ").map_or(name.as_str(), |(_, t)| t);
                    !base.starts_with("semantic") && !base.starts_with("trigram") && base != "typo"
                })
            })
        };
        let best_tier = pins
            .exact
            .iter()
            .chain(pins.pinned.iter())
            .chain(pins.rare.iter())
            .chain(score.keys().filter(|id| has_lexical(id)))
            .map(|id| tier(id))
            .min()
            .unwrap_or(2);
        let exact_project_pin_ok = !pins.exact.iter().any(|id| tier(id) == 0);
        let exact_project_ids: HashSet<String> = if exact_project_pin_ok {
            pins.exact
                .iter()
                .filter(|id| cands.get(*id).is_some_and(|c| c.kind == "project"))
                .cloned()
                .collect()
        } else {
            HashSet::new()
        };
        let specific_exact = crate::names::is_specific_exact_name(&o.query);
        let best_exact_tier = pins.exact.iter().map(|id| tier(id)).min().unwrap_or(2);
        let best_rare_tier = pins.rare.iter().map(|id| tier(id)).min().unwrap_or(2);
        let pin_counts = |id: &str| tier(id) <= best_tier || exact_project_ids.contains(id);
        let exact_pin_counts =
            |id: &str| pin_counts(id) || (specific_exact && tier(id) <= best_exact_tier);
        let rare_pin_counts =
            |id: &str| pin_counts(id) || (specific_exact && tier(id) <= best_rare_tier);
        // The entities a pin put up (`Hit::pinned`): a rare identifier's files,
        // a name's definitions, a whole-query label's entities.
        let mut pinned_ids: HashSet<String> = HashSet::new();
        for (i, id) in pins.rare.iter().enumerate() {
            if !rare_pin_counts(id) {
                continue;
            }
            pinned_ids.insert(id.clone());
            *score.entry(id.clone()).or_insert(0.0) += pri.pin_rare - i as f64 * 0.001;
            explain.entry(id.clone()).or_default().insert(
                0,
                format!(
                    "one of {} files holding \"{}\"",
                    pins.rare.len(),
                    o.query.trim()
                ),
            );
        }
        for (i, id) in pins.exact.iter().enumerate() {
            if !exact_pin_counts(id) {
                explain
                    .entry(id.clone())
                    .or_default()
                    .push(format!("named \"{}\", in another project", o.query.trim()));
                continue;
            }
            pinned_ids.insert(id.clone());
            // A project entity whose own name matches the query ranks ahead of a
            // nested dir or symbol with the same name (even across origins).
            let proj_bonus = if cands.get(id).is_some_and(|c| c.kind == "project") {
                0.5
            } else {
                0.0
            };
            *score.entry(id.clone()).or_insert(0.0) +=
                pri.pin_exact + proj_bonus - i as f64 * 0.001;
            explain
                .entry(id.clone())
                .or_default()
                .insert(0, format!("named \"{}\"", o.query.trim()));
        }
        for (i, id) in pins.pinned.iter().enumerate() {
            if !pin_counts(id) {
                continue;
            }
            pinned_ids.insert(id.clone());
            *score.entry(id.clone()).or_insert(0.0) += pri.pin_label - i as f64 * 0.001;
            if let Some(m) = pins.mapping.iter().find(|m| &m.entity == id) {
                explain.entry(id.clone()).or_default().insert(
                    0,
                    format!("label \"{}\" ({}, {})", m.label, m.kind, m.origin),
                );
            }
        }
        for m in pins.mapping.iter().filter(|m| !m.exact) {
            if let Some(e) = explain.get_mut(&m.entity) {
                e.push(format!(
                    "label \"{}\" for \"{}\" ({}, {})",
                    m.label, m.phrase, m.kind, m.origin
                ));
            }
        }
        let candidates = score.len();
        Self {
            score,
            explain,
            pinned_ids,
            candidates,
        }
    }

    /// Applies v1's priors (section, importance, out-of-the-way, fixture/test,
    /// corpus boost, project proximity, and multi-host caller-origin boost).
    pub(super) fn apply_priors(
        &mut self,
        cfg: &Config,
        o: &SearchOptions,
        cands: &HashMap<String, Cand>,
        near: &HashMap<String, f64>,
        scope: &PriorScope,
    ) {
        let pri = &cfg.priors;
        let ids: Vec<String> = self.score.keys().cloned().collect();
        for id in ids {
            let Some(e) = cands.get(&id) else {
                self.score.remove(&id);
                continue;
            };
            let mut s = self.score[&id];
            let ex = self.explain.entry(id.clone()).or_default();
            if o.kind.is_empty() && e.kind == "section" {
                s += pri.section;
                ex.push("section −".into());
            }
            if e.importance > 0.0 && scope.max_imp > 0.0 {
                s += pri.importance * (1.0 + e.importance).ln() / (1.0 + scope.max_imp).ln();
                ex.push(format!("importance {:.1} +", e.importance));
            }
            let out_of_way = is_out_of_the_way_path(&e.rel, &e.kind, scope.asks_tests);
            if out_of_way && !scope.under_targets {
                s += pri.out_of_the_way;
                ex.push("kept-out-of-the-way dir −".into());
            }
            if !e.rel.is_empty() && !scope.asks_tests {
                if e.kind != "dir" && files::is_fixture(&e.rel) {
                    s += pri.fixture;
                    ex.push("fixture −".into());
                } else if files::is_test(&e.rel) || files::is_fixture(&format!("{}/x", e.rel)) {
                    s += pri.test;
                    ex.push("test −".into());
                }
            }
            let boost = cfg.corpus_boost(&e.corpus);
            if boost != 1.0 && s > 0.0 {
                s *= boost;
                ex.push(format!("{} corpus ×{boost}", e.corpus));
            }
            if let Some(f) = near.get(e.project.as_str()) {
                if s > 0.0 {
                    s *= f;
                }
                ex.push(if e.project == o.caller_project {
                    format!("own project ×{f}")
                } else {
                    format!("a project yours depends on ×{f}")
                });
            }
            // Multi-host caller-origin boost: prefer the asking host's own synced
            // or local copy when ranking across origins.
            if scope.has_multi_origin && e.origin_host == scope.caller_origin {
                if s > 0.0 {
                    s *= 1.15;
                }
                ex.push(if scope.caller_origin.is_empty() {
                    "local host ×1.15".into()
                } else {
                    format!("caller host {} ×1.15", scope.caller_origin)
                });
            }
            self.score.insert(id, s);
        }
    }

    pub(super) fn sorted_order(&self) -> Vec<(String, f64)> {
        let mut order: Vec<(String, f64)> =
            self.score.iter().map(|(k, v)| (k.clone(), *v)).collect();
        order.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        order
    }
}

/// Unboosted global scores and bounded own-project rerank tie-breaker computed
/// when `local_lists` is active.
pub(super) struct GlobalRerankBias {
    pub(super) global_scores: HashMap<String, f64>,
    pub(super) rerank_near: HashMap<String, f64>,
}

impl GlobalRerankBias {
    pub(super) fn compute(
        cfg: &Config,
        o: &SearchOptions,
        cands: &HashMap<String, Cand>,
        tier_policy: &TierPolicy,
        scope: &PriorScope,
        full_names: &[String],
        active: bool,
    ) -> Self {
        let pri = &cfg.priors;
        // Unboosted global score (global non-`here` RRF + kind/test/importance priors,
        // no `own_project`/`dependency`/`local_host` boost), used only to keep strong
        // cross-project / remote hits from being starved out of the reranker pool when
        // `local_lists` is active.
        let global_scores: HashMap<String, f64> = if active {
            let rrf_k = cfg.search.rrf_k;
            cands
                .iter()
                .filter_map(|(id, e)| {
                    if tier_policy.band(e) > 0 {
                        return None;
                    }
                    let mut gs: f64 = e
                        .lists
                        .iter()
                        .filter(|(name, _, _)| !name.ends_with(" here"))
                        .map(|(name, r, _)| cfg.list_weight(name) / (rrf_k + *r as f64))
                        .sum();
                    if gs <= 0.0 {
                        return None;
                    }
                    if o.kind.is_empty() && e.kind == "section" {
                        gs += pri.section;
                    }
                    if e.importance > 0.0 && scope.max_imp > 0.0 {
                        gs +=
                            pri.importance * (1.0 + e.importance).ln() / (1.0 + scope.max_imp).ln();
                    }
                    if !e.rel.is_empty() && !scope.asks_tests {
                        if e.kind != "dir" && files::is_fixture(&e.rel) {
                            gs += pri.fixture;
                        } else if files::is_test(&e.rel)
                            || files::is_fixture(&format!("{}/x", e.rel))
                        {
                            gs += pri.test;
                        }
                    }
                    let boost = cfg.corpus_boost(&e.corpus);
                    if boost != 1.0 && gs > 0.0 {
                        gs *= boost;
                    }
                    Some((id.clone(), gs))
                })
                .collect()
        } else {
            HashMap::new()
        };
        let named_other = if !global_scores.is_empty() && !o.caller_project.is_empty() {
            cross::named_projects(&o.query, full_names, &o.caller_project)
        } else {
            Vec::new()
        };
        // When `local_lists` is active and the query did not name another project,
        // apply a bounded Bayesian log-odds prior (capped at +1.5 logit) during
        // rerank sorting so genuine cwd matches pull ahead without letting weak
        // own-project noise (0.05 -> 0.19) overtake strong cross-project matches
        // (0.80) or starving the second project on cross-project queries.
        let rerank_near: HashMap<String, f64> = if !global_scores.is_empty()
            && named_other.is_empty()
            && !o.caller_project.is_empty()
        {
            let delta = super::rerank::own_project_logit_delta(cfg.priors.own_project);
            let mut m = HashMap::new();
            if delta > 0.0 {
                m.insert(o.caller_project.clone(), delta);
            }
            m
        } else {
            HashMap::new()
        };
        Self {
            global_scores,
            rerank_near,
        }
    }
}

/// Parameters controlling final selection from the ordered candidate list.
pub(super) struct SelectionConfig<'a> {
    pub(super) per_file: usize,
    pub(super) limit: usize,
    pub(super) grouped_caps: Option<&'a HashMap<String, usize>>,
    pub(super) has_multi_origin: bool,
    pub(super) origin_filter: Option<&'a str>,
}

impl SelectionConfig<'_> {
    /// Applies per-file caps, grouped per-corpus caps, and cross-device dedup
    /// for identical `(display_project, rel, file_content_key)` while keeping
    /// diverged branches/edits distinct (`2b-4`).
    pub(super) fn select_chosen(
        &self,
        order: Vec<(String, f64)>,
        cands: &HashMap<String, Cand>,
    ) -> Vec<(String, f64)> {
        let mut per_file: HashMap<String, usize> = HashMap::new();
        let mut per_corpus: HashMap<String, usize> = HashMap::new();
        let mut seen_cross_device: HashSet<(String, String, String, String, String)> =
            HashSet::new();
        let mut chosen: Vec<(String, f64)> = Vec::new();
        for (id, s) in order {
            let corpus_name = cands.get(&id).map(|c| c.corpus.as_str()).unwrap_or("");
            if let Some(caps) = self.grouped_caps {
                let Some(&cap) = caps.get(corpus_name) else {
                    continue;
                };
                if per_corpus.get(corpus_name).copied().unwrap_or(0) >= cap {
                    continue;
                }
            }
            if self.has_multi_origin
                && self.origin_filter.is_none()
                && let Some(c) = cands.get(&id)
                && !c.rel.is_empty()
                && !c.file_content_key.is_empty()
            {
                let disp = model::display_project(&c.project, &c.origin_host).to_string();
                let frag = id
                    .split_once('#')
                    .map(|(_, f)| f.to_string())
                    .unwrap_or_default();
                if !seen_cross_device.insert((
                    disp,
                    c.rel.clone(),
                    c.file_content_key.clone(),
                    c.kind.clone(),
                    frag,
                )) {
                    continue;
                }
            }
            let n = per_file.entry(model::file_of(&id).to_string()).or_insert(0);
            if *n >= self.per_file {
                continue;
            }
            *n += 1;
            if self.grouped_caps.is_some() {
                *per_corpus.entry(corpus_name.to_string()).or_insert(0) += 1;
            }
            chosen.push((id, s));
            if let Some(caps) = self.grouped_caps {
                if caps
                    .iter()
                    .all(|(c, &cap)| per_corpus.get(c).copied().unwrap_or(0) >= cap)
                {
                    break;
                }
            } else if chosen.len() >= self.limit {
                break;
            }
        }
        chosen
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(project: &str, kind: &str, rel: &str, rrf: f64, lists: &[(&str, i64, f64)]) -> Cand {
        Cand {
            corpus: "code".into(),
            kind: kind.into(),
            project: project.into(),
            rel: rel.into(),
            importance: 1.0,
            rrf,
            lists: lists
                .iter()
                .map(|(n, r, s)| ((*n).to_string(), *r, *s))
                .collect(),
            origin_host: String::new(),
            file_content_key: String::new(),
        }
    }

    #[test]
    fn exact_symbol_pin_in_other_project_beats_weak_own_project_noise() {
        let cfg = Config::default();
        let mut near = HashMap::new();
        near.insert("proj_a".to_string(), cfg.priors.own_project);

        let o = SearchOptions {
            query: "refresh_hidden_terminals".into(),
            caller_project: "proj_a".into(),
            limit: 10,
            ..Default::default()
        };

        let mut cands = HashMap::new();
        // Project A (caller's own project): weak split-word BM25 + trigram hits on
        // "refresh" and "terminals", NO exact definition of `refresh_hidden_terminals`.
        cands.insert(
            "proj_a:src/terminals.rs#refresh_terminals".into(),
            cand(
                "proj_a",
                "symbol",
                "src/terminals.rs",
                0.045,
                &[
                    ("bm25 here", 1, 2.1),
                    ("lexical here", 1, 0.3),
                    ("trigram here", 1, 0.4),
                ],
            ),
        );
        // Project B (another project): the ONLY exact definition of `refresh_hidden_terminals`.
        let exact_id = "proj_b:src/app.rs#refresh_hidden_terminals".to_string();
        cands.insert(
            exact_id.clone(),
            cand("proj_b", "symbol", "src/app.rs", 0.032, &[("bm25", 1, 8.5)]),
        );

        let exact = vec![exact_id.clone()];
        let pins = PinInputs {
            exact: &exact,
            pinned: &[],
            rare: &[],
            mapping: &[],
        };
        let mut scored = ScoredPool::from_fused(&cfg, &o, &cands, &near, &pins);
        let scope = PriorScope {
            origin_filter: None,
            has_multi_origin: false,
            caller_origin: String::new(),
            under_targets: false,
            asks_tests: false,
            max_imp: 1.0,
        };
        scored.apply_priors(&cfg, &o, &cands, &near, &scope);

        assert!(
            scored.pinned_ids.contains(&exact_id),
            "exact symbol in proj_b must stay pinned despite weak proj_a lexical noise"
        );
        let order = scored.sorted_order();
        assert_eq!(
            order[0].0, exact_id,
            "pinned exact symbol in proj_b must outrank weak own-project hits: {order:?}"
        );
    }

    #[test]
    fn exact_symbol_in_own_project_still_suppresses_other_project_pin() {
        let cfg = Config::default();
        let mut near = HashMap::new();
        near.insert("proj_a".to_string(), cfg.priors.own_project);

        let o = SearchOptions {
            query: "refresh_hidden_terminals".into(),
            caller_project: "proj_a".into(),
            limit: 10,
            ..Default::default()
        };

        let a_id = "proj_a:src/app.rs#refresh_hidden_terminals".to_string();
        let b_id = "proj_b:src/app.rs#refresh_hidden_terminals".to_string();
        let mut cands = HashMap::new();
        cands.insert(
            a_id.clone(),
            cand("proj_a", "symbol", "src/app.rs", 0.03, &[("bm25", 2, 5.0)]),
        );
        cands.insert(
            b_id.clone(),
            cand("proj_b", "symbol", "src/app.rs", 0.04, &[("bm25", 1, 6.0)]),
        );

        let exact = vec![b_id.clone(), a_id.clone()];
        let pins = PinInputs {
            exact: &exact,
            pinned: &[],
            rare: &[],
            mapping: &[],
        };
        let mut scored = ScoredPool::from_fused(&cfg, &o, &cands, &near, &pins);
        let scope = PriorScope {
            origin_filter: None,
            has_multi_origin: false,
            caller_origin: String::new(),
            under_targets: false,
            asks_tests: false,
            max_imp: 1.0,
        };
        scored.apply_priors(&cfg, &o, &cands, &near, &scope);

        assert!(scored.pinned_ids.contains(&a_id));
        assert!(!scored.pinned_ids.contains(&b_id));
        let order = scored.sorted_order();
        assert_eq!(order[0].0, a_id, "{order:?}");
    }

    #[test]
    fn trigram_only_noise_in_own_project_does_not_suppress_single_word_exact_pin() {
        let cfg = Config::default();
        let mut near = HashMap::new();
        near.insert("proj_a".to_string(), cfg.priors.own_project);

        let o = SearchOptions {
            query: "zebra".into(),
            caller_project: "proj_a".into(),
            limit: 10,
            ..Default::default()
        };

        let b_id = "proj_b:src/zoo.rs#zebra".to_string();
        let mut cands = HashMap::new();
        cands.insert(
            "proj_a:src/math.rs#algebra".into(),
            cand(
                "proj_a",
                "symbol",
                "src/math.rs",
                0.02,
                &[("trigram here", 1, 0.35)],
            ),
        );
        cands.insert(
            b_id.clone(),
            cand("proj_b", "symbol", "src/zoo.rs", 0.03, &[("bm25", 1, 4.0)]),
        );

        let exact = vec![b_id.clone()];
        let pins = PinInputs {
            exact: &exact,
            pinned: &[],
            rare: &[],
            mapping: &[],
        };
        let scored = ScoredPool::from_fused(&cfg, &o, &cands, &near, &pins);
        assert!(
            scored.pinned_ids.contains(&b_id),
            "fuzzy trigram-only hit in proj_a must not suppress exact pin in proj_b"
        );
    }
}
