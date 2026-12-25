//! SQL construction for Postgres fused search (native FTS, BM25 pushdown,
//! trigram, dense HNSW, pins, absent terms, and RRF fusion).

use anyhow::{Result, bail};

use crate::config::{CORPORA, Config};

use super::Lexical;
use super::retrieve::DenseSpec;

/// A number as SQL text that reads back exactly (`1` for 1.0).
fn num(x: f64) -> String {
    format!("{x}")
}

/// The filter of kind, project, under, corpus and origin_host on entity/vector
/// alias `e`: parameters $2, $3, $4, $13 (the corpora searched) and $14
/// (`Option<String>` origin_host gate: NULL for all origins, `""` for local).
pub(super) const FILTER: &str = "($2 = '' OR e.kind = $2 OR e.file_kind = $2) \
     AND ($3 = '' OR e.project = $3 OR (e.origin_host <> '' AND e.project = e.origin_host || '/' || $3)) \
     AND ($4 = '' OR e.path = $4 OR starts_with(e.path, $4 || '/')) \
     AND e.corpus = ANY($13::text[]) \
     AND ($14::text IS NULL OR e.origin_host = $14)";

/// The corpus filter on chunk alias `c`, which records its entity's corpus
/// in its meta (no join; a chunk from before records nothing: code).
pub(super) const CHUNK_CORPUS: &str = "coalesce(c.meta->>'corpus', 'code') = ANY($13::text[])";

/// The local scope: parameter $5, the caller's project and its dependencies.
pub(super) const HERE: &str = "e.project = ANY($5::text[])";

/// The query's terms as one string for `pg_search`'s match operator.
const BM25_QUERY: &str = "array_to_string($1::text[], ' ')";

/// What a BM25 card scan filters inside pg_search's query (`[bm25]
/// pushdown`, on an index with the filter fields, `schema::bm25_fields`):
/// which filters were asked for, since one not asked for is left out of
/// the query rather than matched against ''.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Push {
    pub kind: bool,
    pub project: bool,
    /// Expanded project names matching `$3` (including `<origin>/<project>`
    /// forms when `$3` is an unprefixed display name).
    pub project_matches: Vec<String>,
    pub under: bool,
    /// With `under`: the projects an entity at or under that path can be
    /// in (the one holding it, those above it, those inside it), pushed as
    /// a term set before the path is checked on the rows kept. Empty: the
    /// path alone (it is in no project).
    pub under_projects: Vec<String>,
    /// Push `e.origin_host === $14::text::pdb.const(0)` into ParadeDB (`M8`).
    pub origin: bool,
}

/// The projects an entity at or under `under` can belong to (qualified by
/// `origin` when given, so identical `~/dev` paths on another host
/// don't collide, `I14`): a project's entities lie under its directory, so
/// only one whose directory holds `under`, or lies inside it.
pub fn projects_under(
    under: &str,
    projects: &[(String, String, String)],
    origin: Option<&str>,
) -> Vec<String> {
    let under = under.trim_end_matches('/');
    if under.is_empty() {
        return Vec::new();
    }
    let mut out: Vec<String> = projects
        .iter()
        .filter(|(_, _, oh)| origin.is_none_or(|want| oh == want))
        .filter(|(_, p, _)| {
            let p = p.trim_end_matches('/');
            !p.is_empty()
                && (under == p
                    || under.starts_with(&format!("{p}/"))
                    || p.starts_with(&format!("{under}/")))
        })
        .map(|(n, _, _)| n.clone())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Text as a SQL array literal (each element quoted, `'` doubled).
fn text_array(v: &[String]) -> String {
    let items: Vec<String> = v
        .iter()
        .map(|s| format!("'{}'", s.replace('\'', "''")))
        .collect();
    format!("ARRAY[{}]::text[]", items.join(", "))
}

/// THE BM25 HOOK. The A/B's lists over the same card text and chunks, by
/// `pg_search`'s BM25: (CTEs, lists as `name:cte`). The indexes are
/// migration 2 in schema.rs, built only where the database has `pg_search`:
/// `schema::ensure_bm25` builds them later, or says the extension is
/// missing. Each CTE yields `(id, s)`, best first, at most `$12` rows, with
/// [`FILTER`] on entity alias `e` (and [`HERE`] for the `_here` ones when
/// `local`); the query's terms are `$1::text[]` (content words,
/// lowercased), the whole query is `$7` when it is one word. Name the lists
/// `bm25` / `bm25 here` (cards) and `bm25 full text` / `bm25 full text here`
/// (chunks, an entity ranked by its best chunk), so `--explain` tells them
/// from the native ones. With `push`, the cards' kind, project and corpus
/// filters (and `--under` as the projects it can hold) are terms of the
/// query itself; the local scope is read off the scan's rows.
pub fn bm25_ctes(
    local: bool,
    push: Option<&Push>,
    cfg: &Config,
) -> Option<(Vec<String>, Vec<String>)> {
    let f = FILTER;
    let here = format!(" AND {HERE}");
    // Any term in any card field, each field boosted (`[bm25]` in the
    // configuration; by default in the ratio of the native list's weights,
    // A 1.0, B 0.4, C 0.2, D 0.1). `|||` cuts the query with each field's
    // own tokenizer, so `held_messages` and `running` meet the indexed
    // `held`, `messag` and `run`.
    let b = &cfg.bm25;
    let fields = [
        ("e.terms", b.terms),
        ("e.labels_text", b.labels),
        ("e.title", b.title),
        ("e.summary", b.summary),
        ("words_of(e.asks)", b.asks),
        ("e.seed", b.seed),
        ("e.why", b.why),
        ("e.symbols", b.symbols),
    ];
    let matches = fields
        .iter()
        .map(|(col, boost)| format!("{col} ||| {BM25_QUERY}::pdb.boost({})", num(*boost)))
        .collect::<Vec<_>>()
        .join(" OR ");
    let mut ctes = Vec::new();
    let mut lists = Vec::new();
    if let Some(p) = push {
        // The filters as terms on the index's literal fields, each
        // `pdb.const(0)`: a term query would add its own score, and a plain
        // `=` here is pushed down as one too (it adds about 2.4). Under (a
        // path prefix) stays a filter on the rows kept, and so does the
        // local scope: a second scan limited to the caller's projects cost
        // more (24 ms median against 16) than reading `project` off the
        // one scan's rows.
        let mut w = String::from(" AND e.corpus === $13::text[]::pdb.const(0)");
        if p.kind {
            w.push_str(
                " AND (e.kind === $2::text::pdb.const(0) OR e.file_kind === $2::text::pdb.const(0))",
            );
        }
        if p.project {
            if !p.project_matches.is_empty() {
                w.push_str(&format!(
                    " AND e.project === {}::pdb.const(0)",
                    text_array(&p.project_matches)
                ));
            } else {
                w.push_str(" AND e.project === $3::text::pdb.const(0)");
            }
        }
        if p.under && !p.under_projects.is_empty() {
            w.push_str(&format!(
                " AND e.project === {}::pdb.const(0)",
                text_array(&p.under_projects)
            ));
        }
        if p.origin {
            w.push_str(" AND e.origin_host === $14::text::pdb.const(0)");
        }
        let mut cols = String::new();
        if p.under {
            cols.push_str(", e.path");
        }
        if local {
            cols.push_str(", e.project");
        }
        ctes.push(format!(
            "bm25_hits AS MATERIALIZED (SELECT e.id, pdb.score(e.id)::float8 AS s{cols} \
             FROM entities e WHERE ({matches}){w})"
        ));
        let under = if p.under {
            "($4 = '' OR e.path = $4 OR starts_with(e.path, $4 || '/'))"
        } else {
            "true"
        };
        let card = |name: &str, scope: &str| {
            format!(
                "{name} AS (SELECT e.id, e.s FROM bm25_hits e WHERE {under}{scope} ORDER BY e.s DESC, e.id LIMIT $12)"
            )
        };
        ctes.push(card("bm25_cards", ""));
        lists.push("bm25:bm25_cards".to_string());
        if local {
            ctes.push(card("bm25_cards_here", &here));
            lists.push("bm25 here:bm25_cards_here".into());
        }
    } else {
        // One unfiltered scan, then the filters on its rows: given in the
        // same WHERE as plain conditions, pg_search checks them against
        // every row of the table (690 ms with --under or --kind, against
        // 17 ms this way; same ranking).
        ctes.push(format!(
            "bm25_hits AS MATERIALIZED (SELECT e.id, pdb.score(e.id)::float8 AS s, e.project, e.kind, e.file_kind, e.path, e.corpus, e.origin_host \
             FROM entities e WHERE ({matches}))"
        ));
        let card = |name: &str, scope: &str| {
            format!(
                "{name} AS (SELECT e.id, e.s FROM bm25_hits e WHERE {f}{scope} ORDER BY e.s DESC, e.id LIMIT $12)"
            )
        };
        ctes.push(card("bm25_cards", ""));
        lists.push("bm25:bm25_cards".to_string());
        if local {
            ctes.push(card("bm25_cards_here", &here));
            lists.push("bm25 here:bm25_cards_here".into());
        }
    }
    // An entity by its best chunk; the chunks' filters stay on their
    // entities' rows (a chunk holds no project of its own).
    let full = |name: &str, scope: &str| {
        format!(
            "{name} AS (SELECT bch.id, bch.s FROM bch JOIN entities e ON e.id = bch.id \
             WHERE {f}{scope} ORDER BY bch.s DESC, bch.id LIMIT $12)"
        )
    };
    ctes.push(format!(
        "bch AS (SELECT c.entity_id AS id, max(pdb.score(c.entity_id))::float8 AS s FROM chunks c \
         WHERE c.text ||| {BM25_QUERY} GROUP BY c.entity_id)"
    ));
    ctes.push(full("bm25_full", ""));
    lists.push("bm25 full text:bm25_full".into());
    if local {
        ctes.push(full("bm25_full_here", &here));
        lists.push("bm25 full text here:bm25_full_here".into());
    }
    Some((ctes, lists))
}

/// Accumulates CTE clauses and `(list_name:cte_name)` descriptors for [`fused_sql`].
struct FusedSqlBuilder<'a> {
    cfg: &'a Config,
    filtered: bool,
    weights: String,
    here: String,
    ctes: Vec<String>,
    lists: Vec<String>,
}

impl<'a> FusedSqlBuilder<'a> {
    fn new(cfg: &'a Config, filtered: bool) -> Self {
        Self {
            cfg,
            filtered,
            weights: cfg.search.rank_weights.map(num).join(","),
            here: format!(" AND {HERE}"),
            ctes: Vec::new(),
            lists: Vec::new(),
        }
    }

    /// A list keyed by entity id (alias `x`): joined to its entity only to
    /// filter; scoped locally by the id's project otherwise.
    fn by_id(&self, x: &str, local: bool) -> (String, String) {
        let join = if self.filtered {
            format!(" JOIN entities e ON e.id = {x}.id")
        } else {
            String::new()
        };
        let mut cond: Vec<String> = Vec::new();
        if self.filtered {
            cond.push(FILTER.to_string());
        }
        if local {
            cond.push(format!("split_part({x}.id, ':', 1) = ANY($5::text[])"));
        }
        let wher = if cond.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", cond.join(" AND "))
        };
        (join, wher)
    }

    fn card_cte(&self, name: &str, cond: &str, scope: &str) -> String {
        let f = FILTER;
        let weights = &self.weights;
        let norm = self.cfg.search.rank_normalization;
        format!(
            "{name} AS (SELECT e.id, ts_rank_cd('{{{weights}}}'::float4[], e.tsv, q.{cond}, {norm})::float8 AS s \
             FROM entities e, q WHERE e.tsv @@ q.{cond} AND {f}{scope} ORDER BY s DESC, e.id LIMIT $12)"
        )
    }

    fn push_query_terms(&mut self) {
        let s = &self.cfg.search;
        let (chunk_budget, card_budget) = (s.chunk_budget, s.card_budget);
        // Each term's document frequency in the chunks (0 when rarer than the
        // lexemes table counts; a term of several lexemes, its rarest): the
        // chunk list takes the rarest terms until their chunks add up to
        // CHUNK_BUDGET, and always the rarest one. The card lists take every term.
        let df = |cfg: &str| {
            format!(
                "coalesce((SELECT CASE WHEN count(l.word) < cardinality(a.w) THEN 0 ELSE min(l.ndoc) END \
                 FROM (SELECT tsvector_to_array(to_tsvector('{cfg}', t)) AS w) a \
                 LEFT JOIN lexemes l ON l.config = '{cfg}' AND l.word = ANY(a.w) GROUP BY a.w), 0)"
            )
        };
        self.ctes.push(format!(
            "qt AS (SELECT t, plainto_tsquery('simple', t) AS qs, plainto_tsquery('english', t) AS qe, \
             greatest({}, {}) AS df FROM unnest($1::text[]) AS t)",
            df("simple"),
            df("english")
        ));
        self.ctes.push(format!(
            "q AS (SELECT tsq_or(qs || qe) FILTER (WHERE n = 1 OR cum <= {card_budget}) AS any_c, \
             tsq_and(qs || qe) AS all_q, \
             tsq_or(qs) FILTER (WHERE n = 1 OR cum <= {chunk_budget}) AS any_s, \
             tsq_or(qe) FILTER (WHERE n = 1 OR cum <= {chunk_budget}) AS any_e \
             FROM (SELECT *, sum(df) OVER (ORDER BY df, t) AS cum, row_number() OVER (ORDER BY df, t) AS n FROM qt) x)"
        ));
    }

    fn push_lexical_and_trigram(
        &mut self,
        several_terms: bool,
        local: bool,
        lexical: Lexical,
        push: Option<&Push>,
    ) -> Result<()> {
        let f = FILTER;
        let here = self.here.clone();
        let norm = self.cfg.search.rank_normalization;
        let trigram_terms = self.cfg.search.trigram_terms;
        let native = lexical != Lexical::Bm25;

        if native {
            self.ctes.push(self.card_cte("cards", "any_c", ""));
            self.lists.push("lexical:cards".into());
        }
        if native && local {
            self.ctes.push(self.card_cte("cards_here", "any_c", &here));
            self.lists.push("lexical here:cards_here".into());
        }
        if native && several_terms {
            self.ctes.push(self.card_cte("cards_all", "all_q", ""));
            self.lists.push("all words:cards_all".into());
            if local {
                self.ctes
                    .push(self.card_cte("cards_all_here", "all_q", &here));
                self.lists.push("all words here:cards_all_here".into());
            }
        }
        // Trigrams for the query's rarest few terms (a typo counts as rare):
        // each term is a probe, and a long question's common words took most of
        // its time while matching most names.
        self.ctes.push(format!(
            "tri_hits AS (SELECT e.id, sum(word_similarity(t, e.tri))::float8 AS s, e.project, e.kind, e.file_kind, e.path, e.corpus, e.origin_host \
             FROM (SELECT t FROM unnest($6::text[]) AS t JOIN qt USING (t) ORDER BY qt.df, t LIMIT {trigram_terms}) tt \
             JOIN entities e ON e.tri %> tt.t GROUP BY e.id)"
        ));
        self.ctes.push(format!(
            "tri AS (SELECT e.id, e.s FROM tri_hits e WHERE {f} ORDER BY e.s DESC, e.id LIMIT $12)"
        ));
        self.lists.push("trigram:tri".into());
        if local {
            self.ctes.push(format!(
                "tri_here AS (SELECT e.id, e.s FROM tri_hits e WHERE {f}{here} ORDER BY e.s DESC, e.id LIMIT $12)"
            ));
            self.lists.push("trigram here:tri_here".into());
        }
        if native {
            self.ctes.push(format!(
                "ch AS (SELECT c.entity_id AS id, max(greatest(ts_rank_cd(c.tsv_simple, q.any_s, {norm}), \
                 ts_rank_cd(c.tsv_en, q.any_e, {norm})))::float8 AS s \
                 FROM chunks c, q WHERE (c.tsv_simple @@ q.any_s OR c.tsv_en @@ q.any_e) AND {CHUNK_CORPUS} \
                 GROUP BY c.entity_id)"
            ));
            let (j, w) = self.by_id("ch", false);
            self.ctes.push(format!(
                "full_text AS (SELECT ch.id, ch.s FROM ch{j}{w} ORDER BY ch.s DESC, ch.id LIMIT $12)"
            ));
            self.lists.push("full text:full_text".into());
            if local {
                let (j, w) = self.by_id("ch", true);
                self.ctes.push(format!(
                    "full_here AS (SELECT ch.id, ch.s FROM ch{j}{w} ORDER BY ch.s DESC, ch.id LIMIT $12)"
                ));
                self.lists.push("full text here:full_here".into());
            }
        }
        if lexical != Lexical::Fts {
            let Some((c, l)) = bm25_ctes(local, push, self.cfg) else {
                bail!(
                    "--lexical {}: this schema has no BM25 index yet (pg_search); --lexical fts uses native full text",
                    if lexical == Lexical::Bm25 {
                        "bm25"
                    } else {
                        "both"
                    }
                );
            };
            self.ctes.extend(c);
            self.lists.extend(l);
        }
        Ok(())
    }

    fn push_dense(&mut self, local: bool, dense: &[DenseSpec]) {
        let f = FILTER;
        let here = &self.here;
        // The dense lists, each with its query vector at $15, $16, ... ($14 is origin_host).
        for (i, d) in dense.iter().enumerate() {
            let p = 15 + i;
            let dims = d.dims;
            let only = if d.only.is_empty() {
                String::new()
            } else {
                let names: Vec<String> = d
                    .only
                    .iter()
                    .filter(|c| CORPORA.contains(&c.as_str()))
                    .map(|c| format!("'{c}'"))
                    .collect();
                format!(" AND e.corpus IN ({})", names.join(", "))
            };
            let sql = |name: &str, scope: &str| -> String {
                match (&d.table, d.chunks) {
                    (None, _) => format!(
                        "{name}_0 AS MATERIALIZED (SELECT e.id, (e.card_vec <=> ${p}::text::halfvec(384))::float8 AS d FROM entities e \
                         WHERE e.card_vec IS NOT NULL AND {f}{scope}{only} ORDER BY e.card_vec <=> ${p}::text::halfvec(384) LIMIT $12), \
                         {name} AS (SELECT id, 1 - d AS s FROM {name}_0 ORDER BY d + 0, id)"
                    ),
                    (Some(t), false) => format!(
                        "{name}_0 AS MATERIALIZED (SELECT e.entity_id AS id, (e.vec <=> ${p}::text::halfvec({dims}))::float8 AS d FROM {t} e \
                         WHERE {f}{scope}{only} ORDER BY e.vec <=> ${p}::text::halfvec({dims}) LIMIT $12), \
                         {name} AS (SELECT id, 1 - d AS s FROM {name}_0 ORDER BY d + 0, id)"
                    ),
                    // A chunk list: the nearest windows, each entity by its best.
                    (Some(t), true) => format!(
                        "{name}_0 AS MATERIALIZED (SELECT e.entity_id AS id, (e.vec <=> ${p}::text::halfvec({dims}))::float8 AS d FROM {t} e \
                         WHERE {f}{scope}{only} ORDER BY e.vec <=> ${p}::text::halfvec({dims}) LIMIT $12 * 4), \
                         {name} AS (SELECT id, 1 - min(d) AS s FROM {name}_0 GROUP BY id ORDER BY 1 - min(d) DESC, id LIMIT $12)"
                    ),
                }
            };
            self.ctes.push(sql(&d.cte, ""));
            self.lists.push(format!("{}:{}", d.list, d.cte));
            if local {
                self.ctes.push(sql(&format!("{}_here", d.cte), here));
                self.lists.push(format!("{} here:{}_here", d.list, d.cte));
            }
        }
    }

    fn push_pins_absent_and_fuse(&mut self) {
        let f = FILTER;
        let s = &self.cfg.search;
        let norm = s.rank_normalization;
        let k = num(s.rrf_k);
        // Pins: an identifier's definitions, exact name first, else ignoring case.
        // A project whose name matches ignoring case always qualifies alongside
        // case-sensitive exact hits (and ranks first) without suppressing other
        // case-insensitive matches when `exact_cs` is empty (e.g. query `CASCADE`).
        let exact = |name: &str, cmp: &str, extra: &str| {
            format!(
                "{name} AS (SELECT e.id, e.kind, e.importance FROM entities e WHERE $7 <> '' AND {cmp} \
                 AND e.kind IN ('symbol', 'file', 'dir', 'project') AND e.file_kind <> 'impl' AND {f}{extra})"
            )
        };
        self.ctes.push(exact("exact_cs", "e.name = $7", ""));
        self.ctes.push(exact(
            "exact_proj_ci",
            "e.kind = 'project' AND lower(e.name) = lower($7) AND e.name <> $7",
            "",
        ));
        self.ctes.push(exact(
            "exact_ci",
            "lower(e.name) = lower($7)",
            " AND NOT EXISTS (SELECT 1 FROM exact_cs) AND e.kind <> 'project'",
        ));
        self.ctes.push(format!(
            "exact_all AS (SELECT id, kind, importance FROM exact_cs \
             UNION ALL SELECT id, kind, importance FROM exact_proj_ci \
             UNION ALL SELECT id, kind, importance FROM exact_ci), \
             exact_ranked AS (SELECT id, row_number() OVER (ORDER BY CASE kind WHEN 'project' THEN 0 WHEN 'symbol' THEN 1 WHEN 'file' THEN 2 ELSE 3 END, \
             importance DESC, id) AS r FROM exact_all), \
             exact AS (SELECT id, r FROM exact_ranked WHERE r <= {el})",
            el = s.exact_limit
        ));
        // A rare identifier no definition answers to: the few files holding it.
        self.ctes.push(format!(
            "rare_ch AS (SELECT c.entity_id AS id, max(ts_rank_cd(c.tsv_simple, rq.q, {norm}))::float8 AS s \
             FROM chunks c, (SELECT phraseto_tsquery('simple', $7) AS q) rq \
             WHERE $8 AND NOT EXISTS (SELECT 1 FROM exact) AND c.tsv_simple @@ rq.q AND {CHUNK_CORPUS} \
             GROUP BY c.entity_id)"
        ));
        // One more than the rare identifier's files may number, to tell too many.
        let rare_limit = s.rare_files + 1;
        let (j, w) = self.by_id("r", true);
        self.ctes.push(format!(
            "rare_here AS (SELECT r.id, row_number() OVER (ORDER BY r.s DESC, r.id) AS n FROM rare_ch r{j}{w} \
             ORDER BY r.s DESC, r.id LIMIT {rare_limit})"
        ));
        let (j, w) = self.by_id("r", false);
        self.ctes.push(format!(
            "rare_all AS (SELECT r.id, row_number() OVER (ORDER BY r.s DESC, r.id) AS n FROM rare_ch r{j}{w} \
             ORDER BY r.s DESC, r.id LIMIT {rare_limit})"
        ));
        // Terms nothing the search may return mentions: each test in turn (a
        // CASE runs them in order, so a word the cards hold costs one probe).
        let (cj, cw) = if self.filtered {
            (
                " JOIN entities e ON e.id = c.entity_id".to_string(),
                format!(" AND {f}"),
            )
        } else {
            (String::new(), format!(" AND {CHUNK_CORPUS}"))
        };
        self.ctes.push(format!(
            "absent AS (SELECT u.t FROM unnest($11::text[]) WITH ORDINALITY AS u(t, n) WHERE CASE \
             WHEN EXISTS (SELECT 1 FROM entities e WHERE e.tsv @@ (plainto_tsquery('simple', u.t) || plainto_tsquery('english', u.t)) AND {f}) THEN false \
             WHEN EXISTS (SELECT 1 FROM chunks c{cj} WHERE (c.tsv_simple @@ plainto_tsquery('simple', u.t) \
                 OR c.tsv_en @@ plainto_tsquery('english', u.t)){cw}) THEN false \
             WHEN length(u.t) >= 3 AND EXISTS (SELECT 1 FROM entities e WHERE e.tri LIKE '%' || replace(u.t, '_', '\\_') || '%' AND {f}) THEN false \
             ELSE true END ORDER BY u.n)"
        ));
        let mut union: Vec<String> = self
            .lists
            .iter()
            .map(|l| {
                let (name, cte) = l.split_once(':').expect("name:cte");
                let w = num(self.cfg.list_weight(name));
                format!(
                    "SELECT '{name}'::text AS list, id, s, row_number() OVER (ORDER BY s DESC, id) AS r, {w}::numeric AS w FROM {cte}"
                )
            })
            .collect();
        union.push(format!(
            "SELECT 'label'::text, u.id, 0::float8, u.ord, {}::numeric FROM unnest($9::text[]) WITH ORDINALITY AS u(id, ord)",
            num(self.cfg.list_weight("label"))
        ));
        self.ctes
            .push(format!("lists AS ({})", union.join(" UNION ALL ")));
        self.ctes.push(format!(
            "fused AS (SELECT id, sum(w * (1.0 / ({k} + r)))::float8 AS rrf, \
             jsonb_agg(jsonb_build_array(list, r, round(s::numeric, 3)) ORDER BY r, list) AS lists FROM lists GROUP BY id)"
        ));
        self.ctes.push(
            "cand AS (SELECT id FROM fused UNION SELECT id FROM exact UNION SELECT id FROM rare_here \
             UNION SELECT id FROM rare_all UNION SELECT unnest($10::text[]))"
                .to_string(),
        );
    }

    fn finish(self) -> String {
        format!(
            "WITH {} SELECT \
             (SELECT coalesce(jsonb_agg(jsonb_build_array(e.id, e.kind, e.file_kind, e.project, e.rel, e.importance, \
                 coalesce(f.rrf, 0), coalesce(f.lists, '[]'::jsonb), e.corpus, e.origin_host, \
                 coalesce(pf.content_key, e.content_key))), '[]'::jsonb) \
              FROM cand c JOIN entities e ON e.id = c.id \
              LEFT JOIN entities pf ON pf.id = split_part(e.id, '#', 1) \
              LEFT JOIN fused f ON f.id = c.id), \
             (SELECT coalesce(jsonb_agg(id ORDER BY r), '[]'::jsonb) FROM exact), \
             (SELECT coalesce(jsonb_agg(id ORDER BY n), '[]'::jsonb) FROM rare_here), \
             (SELECT coalesce(jsonb_agg(id ORDER BY n), '[]'::jsonb) FROM rare_all), \
             (SELECT coalesce(jsonb_agg(t), '[]'::jsonb) FROM absent)",
            self.ctes.join(",\n")
        )
    }
}

/// The statement's text: which lists it holds depends on the query (every
/// word only for several terms, the local lists only with a caller project,
/// the semantic list only with a query vector) and on `lexical`.
///
/// `filtered` (a kind, project or under asked for) joins the lists made
/// from chunks to their entities to filter them; without it they don't
/// touch `entities` at all, and their local scope is the project an id
/// names (`alpha:src/x.rs` → `alpha`; a project name holds no `:`).
pub fn fused_sql(
    several_terms: bool,
    local: bool,
    dense: &[DenseSpec],
    lexical: Lexical,
    filtered: bool,
    push: Option<&Push>,
    cfg: &Config,
) -> Result<String> {
    let mut b = FusedSqlBuilder::new(cfg, filtered);
    b.push_query_terms();
    b.push_lexical_and_trigram(several_terms, local, lexical, push)?;
    b.push_dense(local, dense);
    b.push_pins_absent_and_fuse();
    Ok(b.finish())
}
