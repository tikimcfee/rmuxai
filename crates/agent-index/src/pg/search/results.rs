//! Hit hydration from Postgres entity details and best-matching chunks,
//! matched-field explanations, and `--kind file` projection.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use anyhow::Result;

use crate::config::Config;
use crate::model::{self, Summary};
use crate::pg::{Pg, rerank as pg_rerank, sync, view};
use crate::query::{Hit, Mapping, SearchOptions, SearchResult};

use super::pipeline::search_entities;
use super::scoring::{
    TierPolicy, is_out_of_the_way_path, project_matches_list, project_matches_set,
};
use super::{Lexical, QueryEmbed, round1};

/// Details of the hits, by id.
pub(super) struct Detail {
    pub(super) e: model::Entity,
    pub(super) seed: String,
    pub(super) summary: String,
    pub(super) why: String,
    pub(super) writer: String,
    pub(super) summary_key: String,
    pub(super) labels_text: String,
    pub(super) symbols: String,
    pub(super) corpus: String,
    pub(super) origin_host: String,
}

impl Detail {
    pub(super) fn shown(&self) -> Option<Summary> {
        if self.writer.is_empty() {
            return None;
        }
        Some(Summary {
            text: if self.summary.is_empty() {
                self.seed.clone()
            } else {
                self.summary.clone()
            },
            why: self.why.clone(),
            writer: self.writer.clone(),
            content_key: self.summary_key.clone(),
            written_at: String::new(),
        })
    }
}

const DETAIL_COLS: &str = "id, kind, parent, project, rel, name, path, file_kind, lang, size, lines, line, \
     content_key, title, signature, untracked, no_content, importance, seed, summary, why, summary_writer, \
     summary_key, labels_text, symbols, corpus, origin_host";

pub(super) fn details(pg: &Pg, ids: &[String]) -> Result<HashMap<String, Detail>> {
    let rows = pg.query(
        &format!("SELECT {DETAIL_COLS} FROM entities WHERE id = ANY($1)"),
        &[&ids],
    )?;
    Ok(rows
        .into_iter()
        .map(|r| {
            let e = view::entity_of(&r);
            (
                e.id.clone(),
                Detail {
                    e,
                    seed: r.get(18),
                    summary: r.get(19),
                    why: r.get(20),
                    writer: r.get(21),
                    summary_key: r.get(22),
                    labels_text: r.get(23),
                    symbols: r.get(24),
                    corpus: r.get(25),
                    origin_host: r.get(26),
                },
            )
        })
        .collect())
}

struct MatchedChunk {
    snippet: String,
    line_start: i64,
    line_end: i64,
    heading: String,
}

/// Fetches the best-matching chunk per entity id (for the final chosen hits),
/// narrowing each chunk to the exact matching line window and compact excerpt.
fn best_chunks(pg: &Pg, ids: &[String], terms: &[String]) -> Result<HashMap<String, MatchedChunk>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = pg.query(
        "WITH q AS (
            SELECT tsq_or(plainto_tsquery('simple', t)) AS s,
                   tsq_or(plainto_tsquery('english', t)) AS e
            FROM unnest($2::text[]) AS t
         )
         SELECT e.id, e.corpus, c.line_start, c.line_end, c.heading, c.text
         FROM entities e
         CROSS JOIN q
         JOIN LATERAL (
            SELECT c.line_start, c.line_end, c.heading, c.text
            FROM chunks c
            WHERE c.entity_id = CASE
                    WHEN e.kind IN ('symbol', 'section') THEN split_part(e.id, '#', 1)
                    ELSE e.id
                  END
              AND (e.kind NOT IN ('symbol', 'section')
                   OR e.line <= 0
                   OR (e.line BETWEEN c.line_start AND c.line_end))
            ORDER BY greatest(ts_rank_cd(c.tsv_simple, q.s), ts_rank_cd(c.tsv_en, q.e)) DESC, c.ord
            LIMIT 1
         ) c ON true
         WHERE e.id = ANY($1)",
        &[&ids, &terms],
    )?;
    let mut out = HashMap::with_capacity(rows.len());
    for r in rows {
        let id: String = r.get(0);
        let corpus: String = r.get(1);
        let chunk_start: i32 = r.get(2);
        let chunk_end: i32 = r.get(3);
        let heading: String = r.get(4);
        let text: String = r.get(5);
        // Session and pasted chunks store turn numbers in `line_start..line_end`,
        // not file line numbers — preserve the turn range instead of adding a
        // rendered text line offset.
        let is_turns = matches!(corpus.as_str(), "session" | "pasted");
        let (snippet, line_start, line_end) = compact_snippet(
            &text,
            i64::from(chunk_start),
            i64::from(chunk_end),
            terms,
            240,
            is_turns,
        );
        if !snippet.is_empty() {
            out.insert(
                id,
                MatchedChunk {
                    snippet,
                    line_start,
                    line_end,
                    heading: heading.trim().to_string(),
                },
            );
        }
    }
    Ok(out)
}

/// Extracts a compact 1-3 line excerpt centered on the line inside `text` that
/// matches the most query terms, returning `(excerpt, start_line, end_line)`.
fn compact_snippet(
    text: &str,
    chunk_start: i64,
    chunk_end: i64,
    terms: &[String],
    max_chars: usize,
    is_turns: bool,
) -> (String, i64, i64) {
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return (String::new(), 0, 0);
    }
    let lowered_terms: Vec<String> = terms
        .iter()
        .map(|t| t.to_ascii_lowercase())
        .filter(|t| t.len() >= 2)
        .collect();
    let mut best_idx = 0usize;
    let mut best_hits = 0usize;
    if !lowered_terms.is_empty() {
        for (idx, line) in lines.iter().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let low = trimmed.to_ascii_lowercase();
            let hits = lowered_terms
                .iter()
                .filter(|t| low.contains(t.as_str()))
                .count();
            if hits > best_hits {
                best_hits = hits;
                best_idx = idx;
            }
        }
    }
    // If no literal term hit, start at the first non-blank line.
    if best_hits == 0 {
        best_idx = lines.iter().position(|l| !l.trim().is_empty()).unwrap_or(0);
    }
    // Collect up to 3 compact lines starting at `best_idx` (or 1 line before if
    // `best_idx` is short and preceded by a non-blank context line).
    let mut parts: Vec<String> = Vec::new();
    let mut start_idx = best_idx;
    let mut end_idx = best_idx;
    let mut len = 0usize;
    for (offset, raw) in lines[best_idx..].iter().take(4).enumerate() {
        let cleaned = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        if cleaned.is_empty() {
            if !parts.is_empty() {
                break;
            }
            continue;
        }
        if parts.is_empty() {
            start_idx = best_idx + offset;
        } else if len + cleaned.chars().count() + 3 > max_chars {
            break;
        }
        len += cleaned.chars().count() + 3;
        end_idx = best_idx + offset;
        parts.push(cleaned);
        if parts.len() >= 3 || len >= max_chars {
            break;
        }
    }
    let joined = crate::extract::clip(&parts.join(" | "), max_chars);
    let (s_line, e_line) = if is_turns {
        (chunk_start, chunk_end.max(chunk_start))
    } else if chunk_start > 0 {
        let s = chunk_start + start_idx as i64;
        let e = (chunk_start + end_idx as i64).min(chunk_end.max(s));
        (s, e)
    } else {
        (0, 0)
    };
    (joined, s_line, e_line)
}

/// v1's stemming test for `matched`.
fn same_stem(w: &str, term: &str) -> bool {
    let alpha = |s: &str| s.chars().all(|c| c.is_alphabetic());
    if !alpha(w) || !alpha(term) {
        return false;
    }
    let (short, long) = if w.len() <= term.len() {
        (w, term)
    } else {
        (term, w)
    };
    short.len() >= 4 && long.starts_with(short) && long.len() - short.len() <= 3
}

/// Which of an entity's fields hold which terms (v1's fields).
fn matched_fields(d: &Detail, terms: &[String]) -> Vec<String> {
    let e = &d.e;
    let title = if e.kind == "symbol" {
        String::new()
    } else {
        e.title.clone()
    };
    let name = sync::name_terms_of(e);
    let rel = if e.rel.is_empty() {
        e.project.as_str()
    } else {
        e.rel.as_str()
    };
    let path = format!("{rel} {}", sync::path_terms(rel));
    let summary = if d.summary.is_empty() {
        d.seed.clone()
    } else {
        d.summary.clone()
    };
    let fields: [(&str, &str); 7] = [
        ("title", &title),
        ("name", &name),
        ("path", &path),
        ("summary", &summary),
        ("symbols", &d.symbols),
        ("why", &d.why),
        ("labels", &d.labels_text),
    ];
    let mut by_field: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for term in terms {
        for (i, (_, text)) in fields.iter().enumerate() {
            let lower = text.to_lowercase();
            let hit = lower
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .any(|w| w == term.as_str() || same_stem(w, term));
            if hit {
                by_field.entry(i).or_default().push(format!("\"{term}\""));
                break;
            }
        }
    }
    by_field
        .into_iter()
        .map(|(i, ts)| format!("{} {}", fields[i].0, ts.join(", ")))
        .collect()
}

/// Inputs used to hydrate chosen entity ids into final [`Hit`] rows.
pub(super) struct HitBuildContext<'a> {
    pub(super) cfg: &'a Config,
    pub(super) content: &'a [String],
    pub(super) mapping: &'a [Mapping],
    pub(super) tier_policy: &'a TierPolicy,
    pub(super) pinned_ids: &'a HashSet<String>,
    pub(super) rerank_of: &'a HashMap<String, f64>,
}

impl HitBuildContext<'_> {
    pub(super) fn build_hits(
        &self,
        pg: &Pg,
        chosen: Vec<(String, f64)>,
        explain: &mut HashMap<String, Vec<String>>,
    ) -> Result<Vec<Hit>> {
        let ids: Vec<String> = chosen.iter().map(|(i, _)| i.clone()).collect();
        let det = details(pg, &ids)?;
        let snippets = best_chunks(pg, &ids, self.content).unwrap_or_default();
        let mut hits = Vec::new();
        for (id, s) in chosen {
            let Some(d) = det.get(&id) else { continue };
            let e = &d.e;
            let summ = d.shown();
            let mut matched = matched_fields(d, self.content);
            for m in self.mapping.iter().filter(|m| m.entity == id) {
                matched.push(format!("label \"{}\"", m.label));
            }
            let mut ex = explain.remove(&id).unwrap_or_default();
            if project_matches_set(&e.project, &d.origin_host, &self.tier_policy.sunk_archived) {
                ex.push("archived project: after the others".into());
            } else if project_matches_set(
                &e.project,
                &d.origin_host,
                &self.tier_policy.sunk_secondary,
            ) {
                ex.push("secondary project: after primary".into());
            }
            if self.tier_policy.sink_oow
                && is_out_of_the_way_path(&e.rel, &e.kind, self.tier_policy.asks_tests)
                && !ex.iter().any(|s| s == "kept-out-of-the-way dir −")
            {
                ex.push("kept-out-of-the-way dir −".into());
            }
            let snip = snippets.get(&id);
            let is_archived =
                project_matches_list(&e.project, &d.origin_host, &self.cfg.search.archived);
            let is_secondary =
                project_matches_list(&e.project, &d.origin_host, &self.cfg.search.secondary)
                    && !is_archived;
            hits.push(Hit {
                rank: hits.len() + 1,
                id: id.clone(),
                corpus: d.corpus.clone(),
                kind: e.kind.clone(),
                file_kind: e.file_kind.clone(),
                project: e.project.clone(),
                freshness: model::freshness(&e.content_key, summ.as_ref()).to_string(),
                path: e.path.clone(),
                line: e.line,
                title: e.display_title().to_string(),
                summary: summ.as_ref().map(|s| s.text.clone()).unwrap_or_default(),
                why: summ.map(|s| s.why).unwrap_or_default(),
                untracked: e.untracked,
                matched,
                score: (s * 10000.0).round() / 10000.0,
                explain: ex,
                stale: String::new(),
                secondary: is_secondary,
                archived: is_archived,
                blob: String::new(),
                here: String::new(),
                pinned: self.pinned_ids.contains(&id),
                rerank: self.rerank_of.get(&id).copied(),
                origin_host: d.origin_host.clone(),
                snippet: snip.map(|c| c.snippet.clone()).unwrap_or_default(),
                snippet_start: snip.map_or(0, |c| c.line_start),
                snippet_end: snip.map_or(0, |c| c.line_end),
                snippet_heading: snip.map(|c| c.heading.clone()).unwrap_or_default(),
            });
        }
        Ok(hits)
    }
}

/// v1's `--kind file`: every kind searched, a symbol or section counting for
/// its file, one row per file.
pub(super) fn search_files(
    pg: &Pg,
    o: &SearchOptions,
    embed: Option<QueryEmbed>,
    lexical: Lexical,
    rerank: Option<&pg_rerank::Client>,
) -> Result<SearchResult> {
    let limit = if o.limit == 0 {
        pg.cfg.search.limit
    } else {
        o.limit
    };
    let inner = SearchOptions {
        kind: String::new(),
        limit: limit * pg.cfg.search.files_depth_factor,
        ..o.clone()
    };
    let mut r = search_entities(pg, &inner, embed, lexical, rerank, false, None)?;
    let t0 = Instant::now();
    let capped = pg.cfg.cross.top_cap > 0 && r.cross.as_ref().is_some_and(|c| c.spans.len() >= 2);
    let file_ids: Vec<String> = r
        .hits
        .iter()
        .map(|h| model::file_of(&h.id).to_string())
        .collect();
    let det = details(pg, &file_ids)?;
    let mut seen: HashSet<String> = HashSet::new();
    let mut hits: Vec<Hit> = Vec::new();
    for h in std::mem::take(&mut r.hits) {
        let file_id = match h.kind.as_str() {
            "file" => h.id.clone(),
            "symbol" | "section" => model::file_of(&h.id).to_string(),
            _ => continue,
        };
        if seen.contains(&file_id) {
            continue;
        }
        let Some(d) = det.get(&file_id) else { continue };
        let e = &d.e;
        if o.kind != "file" && e.file_kind != o.kind {
            continue;
        }
        seen.insert(file_id.clone());
        let hit = if h.kind == "file" {
            h
        } else {
            let summ = d.shown();
            let mut explain = h.explain.clone();
            explain.insert(0, format!("by {}", h.id));
            let mut matched = h.matched.clone();
            matched.insert(0, format!("{} {}", h.kind, h.title));
            Hit {
                rank: 0,
                id: file_id.clone(),
                corpus: d.corpus.clone(),
                kind: e.kind.clone(),
                file_kind: e.file_kind.clone(),
                project: e.project.clone(),
                freshness: model::freshness(&e.content_key, summ.as_ref()).to_string(),
                path: e.path.clone(),
                line: h.line,
                title: e.display_title().to_string(),
                summary: summ.as_ref().map(|s| s.text.clone()).unwrap_or_default(),
                why: summ.map(|s| s.why).unwrap_or_default(),
                untracked: e.untracked,
                matched,
                score: h.score,
                explain,
                stale: String::new(),
                secondary: h.secondary,
                archived: h.archived,
                blob: String::new(),
                here: String::new(),
                // A pinned symbol or section pins its file.
                pinned: h.pinned,
                rerank: h.rerank,
                origin_host: d.origin_host.clone(),
                snippet: h.snippet,
                snippet_start: h.snippet_start,
                snippet_end: h.snippet_end,
                snippet_heading: h.snippet_heading,
            }
        };
        hits.push(Hit {
            rank: hits.len() + 1,
            ..hit
        });
        if hits.len() >= limit && !capped {
            break;
        }
    }
    // [cross] top_cap: one project's share of the first `limit`.
    if capped {
        let projects: Vec<String> = hits.iter().map(|h| h.project.clone()).collect();
        let spans = &r.cross.as_ref().expect("capped").spans;
        let new = crate::pg::cross::cap_top(&projects, spans, limit, pg.cfg.cross.top_cap);
        let mut old: Vec<Option<Hit>> = hits.into_iter().map(Some).collect();
        hits = new
            .into_iter()
            .filter_map(|i| old[i].take())
            .take(limit)
            .enumerate()
            .map(|(i, h)| {
                let mut h = h;
                h.rank = i + 1;
                h
            })
            .collect();
    }
    r.hits = hits;
    *r.ms.entry("files".into()).or_insert(0.0) += round1(t0.elapsed().as_secs_f64() * 1000.0);
    Ok(r)
}
