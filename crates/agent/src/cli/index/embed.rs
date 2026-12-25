//! `agent index embed` and query/semantic embedding helpers (`feature = "embed"`).

#[cfg(feature = "embed")]
use std::fmt::Write as _;
#[cfg(feature = "embed")]
use std::path::PathBuf;

use agent_index::Index;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

#[cfg(feature = "embed")]
use super::{int_flag, open_with, pg_store, require_projects};

// `agent index embed`

pub const EMBED: Doc = Doc {
    use_line: "embed",
    short: "Embed the index's entities, so search ranks by meaning as well as words",
    long: r#"Embed gives every project, directory, file, doc section and concept a
vector of its card: its path, title, summary or seed, why, and symbol
names. Search then adds a third ranked list, the entities whose cards are
nearest the query's meaning, to the two word lists (names and summaries,
and files' full text), fused by rank. Symbols and fixture files get no
vector.

The model is bge-small-en-v1.5, run on the CPU (no GPU, no server), from
the Hugging Face cache (~/.cache/huggingface/hub) or --model-dir, which
holds config.json, tokenizer.json and model.safetensors. Only entities
whose card text changed since their vector was made are embedded, so after
the first run it takes seconds. The first run over a large tree takes a
while (about 60 cards a second on 16 cores); --limit N stops after N, and
the next run goes on from there.

This agent embeds only when built with the cargo feature embed; without
it, search ranks by words alone."#,
    example: r#"  agent index crawl
  agent index embed
  agent index embed --limit 2000"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct EmbedArgs {
    #[arg(
        long = "limit",
        value_name = "int",
        default_value_t = 0,
        help = "Stop after this many entities (0: all)"
    )]
    pub limit: i64,
    #[arg(
        long = "model-dir",
        value_name = "string",
        default_value = "",
        help = "The model's directory (default: the Hugging Face cache's bge-small-en-v1.5)"
    )]
    pub model_dir: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite)"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "model",
        value_name = "string",
        default_value = "",
        help = "Only this model's vectors (pg store; default: every model the configuration names)"
    )]
    pub model: String,
    #[arg(
        long = "endpoint",
        value_name = "string",
        default_value = "",
        help = "Embed with this OpenAI-compatible server (a GPU's /v1/embeddings) instead of the CPU; with --model"
    )]
    pub endpoint: String,
    #[arg(
        long = "served",
        value_name = "string",
        default_value = "",
        help = "The model's name on --endpoint (default: the model's)"
    )]
    pub served: String,
    #[arg(
        long = "bulk",
        help = "Build the vector indexes after the rows instead of into them (a first pass)"
    )]
    pub bulk: bool,
    #[arg(
        long = "workers",
        value_name = "int",
        default_value_t = 0,
        help = "The CPU embedder's threads (0: half the logical CPUs)"
    )]
    pub workers: i64,
    #[arg(
        long = "copy-from",
        value_name = "string",
        default_value = "",
        help = "First copy the model's vectors from this schema of the same database, where they still match (pg store; with --model)"
    )]
    pub copy_from: String,
    #[arg(
        long = "dry-run",
        help = "Count what would be copied, embedded and removed; write nothing (pg store)"
    )]
    pub dry_run: bool,
    #[arg(
        long = "refit-long",
        help = "Embed again the windows longer than the model reads, whose vectors a server cut by its own rule (pg store)"
    )]
    pub refit_long: bool,
    #[arg(long = "json", help = "Print the report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn embed_def() -> Def {
    leaf!(EMBED, EmbedArgs, run_embed)
}

#[cfg(feature = "embed")]
fn run_embed(ctx: &Ctx, a: &EmbedArgs) -> anyhow::Result<()> {
    use agent_index::embed;
    // SAFETY: first thing in the command, before anything starts a thread
    // (main goes straight to the command); the workers each run their matrix
    // products on one thread (see embed::single_threaded_products).
    unsafe { embed::single_threaded_products() };
    let pg = pg_store(&a.store, &a.config)?;
    let mut ix = open_with(ctx, &a.config)?;
    match &pg {
        Some(pg) => {
            if agent_index::pg::view::project_count(pg)? == 0 {
                anyhow::bail!(
                    "nothing is in the pg store yet: agent index crawl --store pg fills it"
                );
            }
        }
        None => require_projects(&ix)?,
    }
    if let Some(pg) = &pg {
        check_embedder(&pg.cfg)?;
        if !a.model.is_empty() {
            agent_index::pg::vecs::spec(&a.model)?;
        }
        if !a.endpoint.is_empty() && a.model.is_empty() {
            anyhow::bail!("--endpoint serves one model: name it with --model");
        }
        if !a.copy_from.is_empty() && a.model.is_empty() {
            anyhow::bail!("--copy-from copies one model's vectors: name it with --model");
        }
        // Only bge's cards, as before: the report as it was.
        let e = &pg.cfg.embedder;
        let bge_only = e.model == "bge-small-en-v1.5"
            && e.corpus.values().all(|m| m == "bge-small-en-v1.5")
            && !e.chunks.enabled
            && e.backend != "http";
        if !bge_only
            || !e.keep.is_empty()
            || !a.model.is_empty()
            || !a.endpoint.is_empty()
            || a.dry_run
        {
            let workers = usize::try_from(a.workers.max(0)).unwrap_or(0);
            return embed_models_pg(ctx, a, pg, workers);
        }
    } else if !a.model.is_empty() || !a.endpoint.is_empty() || !a.copy_from.is_empty() || a.dry_run
    {
        anyhow::bail!(
            "--model, --endpoint, --copy-from and --dry-run need the pg store (--store pg)"
        );
    }
    // --model-dir, else the pg store's configured one, else the cache's.
    let mut given = (!a.model_dir.is_empty()).then(|| PathBuf::from(&a.model_dir));
    if let Some(pg) = &pg
        && given.is_none()
        && !pg.cfg.embedder.model_dir.is_empty()
    {
        given = Some(PathBuf::from(&pg.cfg.embedder.model_dir));
    }
    let dir = embed::model_dir(given.as_deref())?;
    let emb = embed::Embedder::load(&dir)?;
    let mut last = 0;
    let progress = |done: usize, total: usize| {
        if done >= last + 1000 && done < total {
            last = done;
            eprintln!("embedded {done} of {total}");
        }
    };
    let r = match &pg {
        Some(pg) => {
            agent_index::pg::embed_pg::drain(pg, &emb, int_flag(a.limit, "limit")?, progress)?
        }
        None => embed::drain(&mut ix.conn, &emb, int_flag(a.limit, "limit")?, progress)?,
    };
    if a.json {
        return ctx.print_json(&serde_json::json!({
            "model": embed::MODEL_ID,
            "embedded": r.embedded,
            "removed": r.removed,
            "settled": r.settled,
            "remaining": r.remaining,
            "secs": r.secs,
        }));
    }
    let mut o = format!(
        "Embedded {} entities in {:.1}s with {}",
        r.embedded,
        r.secs,
        embed::MODEL_ID
    );
    if r.removed > 0 {
        let _ = write!(o, "; dropped {} vectors of entities gone", r.removed);
    }
    o.push_str(".\n");
    if r.remaining > 0 {
        let _ = writeln!(
            o,
            "{} left: agent index embed goes on from there.",
            r.remaining
        );
    }
    ctx.write_out(&o)
}

/// A dry run's encoder: it is never asked.
#[cfg(feature = "embed")]
struct NoEncoder;

#[cfg(feature = "embed")]
impl agent_index::embed::Encode for NoEncoder {
    fn dim(&self) -> usize {
        0
    }
    fn embed(&self, _: &[String], _: bool) -> anyhow::Result<Vec<Vec<f32>>> {
        anyhow::bail!("a dry run embeds nothing")
    }
}

/// `agent index embed` on the pg store: every live model (vecs::live):
/// bge's card vectors (when bge serves a corpus or is kept), then each
/// other model's cards and chunk windows ([embedder.chunks]), for the
/// corpora each serves.
#[cfg(feature = "embed")]
fn embed_models_pg(
    ctx: &Ctx,
    a: &EmbedArgs,
    pg: &agent_index::pg::Pg,
    workers: usize,
) -> anyhow::Result<()> {
    use agent_index::embed_models;
    use agent_index::pg::{embed_pg, vecs};
    let plan = vecs::live(&pg.cfg)?;
    let wanted = |name: &str| a.model.is_empty() || a.model == name;
    let mut reports: Vec<serde_json::Value> = Vec::new();
    let mut o = String::new();
    let mut ecfg = pg.cfg.embedder.clone();
    if !a.model_dir.is_empty() {
        ecfg.model_dir = a.model_dir.clone();
    }
    if !a.endpoint.is_empty() {
        ecfg.backend = "http".into();
        ecfg.endpoint = a
            .endpoint
            .trim_end_matches('/')
            .trim_end_matches("/v1")
            .to_string();
        ecfg.served = if a.served.is_empty() {
            a.model.clone()
        } else {
            a.served.clone()
        };
    }
    if !a.model.is_empty() && !plan.iter().any(|l| l.model.name == a.model) {
        anyhow::bail!(
            "the configuration doesn't embed with {} ([embedder].model, [embedder.corpus] or [embedder].keep)",
            a.model
        );
    }
    let dry = a.dry_run;
    for l in &plan {
        let (m, served) = (&l.model, &l.corpora);
        if !wanted(&m.name) {
            continue;
        }
        if !a.copy_from.is_empty() {
            if dry {
                let _ = writeln!(
                    o,
                    "{}: compared with schema {}'s vectors (a copy from it leaves what follows to do)",
                    m.name, a.copy_from
                );
            } else {
                let c = embed_pg::copy_from(pg, m, &a.copy_from)?;
                let _ = writeln!(
                    o,
                    "{}: copied from {} {} card vectors ({} left there: entity gone or card changed) and {} window vectors ({} left there: entity gone or no chunks now)",
                    m.name, c.from, c.cards, c.cards_left, c.windows, c.windows_left
                );
                reports.push(serde_json::to_value(&c)?);
            }
        }
        // A dry run loads no model.
        let enc: embed_models::Shared = if dry {
            std::sync::Arc::new(NoEncoder)
        } else {
            embed_models::load_model(&ecfg, &m.name, workers)?
        };
        if m.legacy_cards {
            if dry {
                let n: i64 = pg.query(
                    "SELECT count(*) FROM entities WHERE embed AND vec_key <> text_key",
                    &[],
                )?[0]
                    .get(0);
                let _ = writeln!(o, "{}: {n} card vectors to embed (dry run)", m.name);
                reports.push(
                    serde_json::json!({"model": m.name, "key": m.key, "cards": n, "dry_run": true}),
                );
            } else {
                let mut last = 0;
                let r = embed_pg::drain(
                    pg,
                    enc.as_ref(),
                    int_flag(a.limit, "limit")?,
                    |done, total| {
                        if done >= last + 1000 && done < total {
                            last = done;
                            eprintln!("{}: cards {done} of {total}", m.name);
                        }
                    },
                )?;
                let _ = writeln!(
                    o,
                    "{}: {} card vectors in {:.1}s ({} left)",
                    m.name, r.embedded, r.secs, r.remaining
                );
                reports.push(
                    serde_json::json!({"model": m.name, "key": m.key, "cards": r.embedded,
                    "removed": r.removed, "remaining": r.remaining, "secs": r.secs}),
                );
            }
            if !l.chunks {
                continue;
            }
        }
        let over = if a.refit_long && l.chunks {
            Some(embed_models::over_cut(&ecfg, &m.name)?)
        } else {
            None
        };
        let refit = over.as_ref().map(|f| f as &dyn Fn(&str) -> bool);
        let r = embed_pg::drain_model(
            pg,
            enc.as_ref(),
            m,
            &embed_pg::Pass {
                corpora: served.clone(),
                chunks: l.chunks.then_some(&pg.cfg.embedder.chunks),
                bulk: a.bulk || !a.copy_from.is_empty(),
                dry_run: dry,
                have_from: (dry && !a.copy_from.is_empty()).then_some(a.copy_from.as_str()),
                refit,
                ..Default::default()
            },
            &mut |line| eprintln!("{line}"),
        )?;
        let _ = writeln!(
            o,
            "{} ({}): {} card vectors, {} window vectors of {} windows{}{}, {} lines moved, {} dropped, in {:.1}s",
            m.name,
            served.join(", "),
            r.cards,
            r.windows,
            r.windows_seen,
            if dry { " to embed (dry run)" } else { "" },
            if a.refit_long {
                format!(" ({} of them over the token cut, again)", r.refit)
            } else {
                String::new()
            },
            r.moved,
            r.removed,
            r.secs
        );
        reports.push(serde_json::to_value(&r)?);
    }
    if a.json {
        return ctx.print_json(&serde_json::json!({ "models": reports }));
    }
    ctx.write_out(&o)
}

#[cfg(not(feature = "embed"))]
fn run_embed(_: &Ctx, _: &EmbedArgs) -> anyhow::Result<()> {
    anyhow::bail!(
        "this agent was built without the embedder: build it with the cargo feature embed (cargo build --features embed)"
    )
}

/// The semantic list, when this agent has the embedder and the index has
/// vectors. A broken store or a missing model is said, and search goes on
/// with the word lists alone.
#[cfg(feature = "embed")]
pub(super) fn semantic(ctx: &Ctx, ix: &Index) -> Option<Box<dyn agent_index::Semantic>> {
    use agent_index::embed;
    let dir = match embed::model_dir(None) {
        Ok(d) => d,
        Err(e) => {
            let has: bool = ix
                .conn
                .query_row("SELECT EXISTS (SELECT 1 FROM vectors)", [], |r| r.get(0))
                .unwrap_or(false);
            if has {
                ctx.hint(format!(
                    "searching by words only: the embedding model isn't here ({e:#})"
                ));
            }
            return None;
        }
    };
    match embed::VectorSemantic::open(&ix.conn, &dir) {
        Ok(Some(s)) => Some(Box::new(s)),
        Ok(None) => None,
        Err(e) => {
            ctx.hint(format!(
                "searching by words only: the vectors couldn't be used ({e:#})"
            ));
            None
        }
    }
}

#[cfg(not(feature = "embed"))]
pub(super) fn semantic(_: &Ctx, _: &Index) -> Option<Box<dyn agent_index::Semantic>> {
    None
}

/// A query embedder: (model, text) to a unit vector, shareable between
/// threads.
pub(super) type QueryEmbedder = agent_index::pg::serve::Embed;

/// The models a configuration embeds with: `[embedder].model` and each
/// `[embedder.corpus]` choice, each once.
pub(super) fn embedder_models(cfg: &agent_index::config::Config) -> Vec<String> {
    let mut out = vec![cfg.embedder.model.clone()];
    for m in cfg.embedder.corpus.values() {
        if !out.contains(m) {
            out.push(m.clone());
        }
    }
    out
}

/// The query embedder for the pg store: each model loads on the first query
/// that needs it (only for models whose vectors the store has). None
/// without the embedder or a model it names.
#[cfg(feature = "embed")]
pub(super) fn query_embedder(
    ctx: &Ctx,
    cfg: &agent_index::config::Config,
) -> Option<QueryEmbedder> {
    use agent_index::embed_models;
    if let Err(e) = check_embedder(cfg) {
        ctx.hint(format!("searching without the semantic list: {e:#}"));
        return None;
    }
    if cfg.embedder.backend != "http" {
        for m in embedder_models(cfg) {
            let Ok(spec) = embed_models::spec(&m) else {
                continue;
            };
            let given = (m == cfg.embedder.model && !cfg.embedder.model_dir.is_empty())
                .then(|| PathBuf::from(&cfg.embedder.model_dir));
            if let Err(e) = embed_models::model_dir(spec.repo, given.as_deref()) {
                ctx.hint(format!(
                    "searching without the semantic list: the embedding model {m} isn't here ({e:#})"
                ));
                return None;
            }
        }
    }
    let ecfg = cfg.embedder.clone();
    type Loaded = Result<embed_models::Shared, String>;
    let cells: std::sync::Mutex<std::collections::HashMap<String, Loaded>> = Default::default();
    Some(std::sync::Arc::new(move |model: &str, q: &str| {
        let enc = {
            let mut c = cells
                .lock()
                .map_err(|_| anyhow::anyhow!("the embedder's lock"))?;
            c.entry(model.to_string())
                .or_insert_with(|| {
                    embed_models::load_model(&ecfg, model, 1).map_err(|e| format!("{e:#}"))
                })
                .clone()
                .map_err(|e| anyhow::anyhow!("loading the embedding model {model}: {e}"))?
        };
        Ok(enc.embed(&[q.to_string()], true)?.remove(0))
    }))
}

#[cfg(not(feature = "embed"))]
pub(super) fn query_embedder(_: &Ctx, _: &agent_index::config::Config) -> Option<QueryEmbedder> {
    None
}

/// Every model the configuration names must be one this build embeds
/// with: another is refused rather than silently replaced.
#[cfg(feature = "embed")]
pub(super) fn check_embedder(cfg: &agent_index::config::Config) -> anyhow::Result<()> {
    for m in embedder_models(cfg) {
        agent_index::pg::vecs::spec(&m)?;
    }
    Ok(())
}
