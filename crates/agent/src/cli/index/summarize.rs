//! `agent index summarize` — local-LLM file and bottom-up directory summarization.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::Context as _;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;

use super::side_work::sync_pg;
use super::{int_flag, open_cfg, pg_store};

// `agent index summarize`

pub const SUMMARIZE: Doc = Doc {
    use_line: "summarize",
    short: "Write file summaries and asks with a local model (the pg store)",
    long: r#"Summarize asks a local OpenAI-compatible model server ([llm.summaries]
endpoint in the index configuration; agent never starts one) for a summary,
a why and three to five plain asks for each file of the full-depth projects
that gets one, checks each answer in code, and keeps it in Postgres keyed
by the file's content key and the run's fingerprint (the model and its
snapshot, the server, the prompt, sampling, clipping, filters, checks and
this build). A sync then shows a summary over the file's seed while the
file is unchanged and queues the changed cards for agent index embed.

Skipped, before any read: sensitive names, files with no content, fixture,
data and asset kinds, vendored code, program output directories (outputs,
results, snapshots, runs, logs), directories of 50+ numbered files, lock and
checksum files, licenses and ignore files, JSON that isn't a manifest or a
small hand-written file; after reading: trivial files and generated ones.
--coverage prints what would be summarized and what is skipped and why, by
project and kind, and the 20 directories with the most skipped, without
calling the model.

A run resumes: files already summarized (or failed) under the same
fingerprint are skipped; files the server didn't answer in time (5xx,
timeouts, past --file-timeout) get no row, so a resume asks again. It
stops cleanly and exits 1 when the server stops answering (8 connection
errors in a row, or /health failing), when no file finished for --stall,
after --max-time, or when over --max-error-rate of the last --error-window
files failed; its stats (done, remaining, skipped, errors, rate, ETA) are
saved in its runs row and --stats FILE as it goes. --skip-project leaves a
project out; --own-files PROJECT=FILE keeps only a fork's own files."#,
    example: r#"  agent index summarize --coverage --project rmuxai
  agent index summarize --project rmuxai --limit 100 --stats run.json
  agent index summarize --prefix 'lab:research/' --limit 50
  agent index summarize --skip-project vendor-fork --max-time 4h --stats status.json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SummarizeArgs {
    #[arg(
        long = "project",
        value_name = "stringArray",
        help = "Only this project (repeatable); default every full-depth project"
    )]
    pub project: Vec<String>,
    #[arg(
        long = "corpus",
        value_name = "stringArray",
        help = "Files of this corpus (code, prose; repeatable); default code"
    )]
    pub corpus: Vec<String>,
    #[arg(
        long = "prefix",
        value_name = "stringArray",
        help = "Only files whose id starts so, as project:dir/ (repeatable)"
    )]
    pub prefix: Vec<String>,
    #[arg(
        long = "limit",
        value_name = "int",
        default_value_t = 0,
        help = "At most this many files per project (or prefix), sampled evenly; 0 is all"
    )]
    pub limit: i64,
    #[arg(
        long = "coverage",
        help = "Print what would be summarized and what is skipped, and why; call no model"
    )]
    pub coverage: bool,
    #[arg(
        long = "dirs",
        help = "The bottom-up pass: summarize the directories holding the selected files, deepest first, then their projects, from their README, listing and children's summaries (run it after the files); --limit N samples N of them"
    )]
    pub dirs: bool,
    #[arg(
        long = "out",
        value_name = "string",
        default_value = "",
        help = "Write the coverage report (or the run's stats) as JSON here"
    )]
    pub out: String,
    #[arg(
        long = "stats",
        value_name = "string",
        default_value = "",
        help = "Rewrite the run's stats here as it goes (with --dirs: the whole pass's status)"
    )]
    pub stats: String,
    #[arg(
        long = "skip-project",
        value_name = "stringArray",
        help = "Leave this project out (repeatable); its files count as skipped"
    )]
    pub skip_project: Vec<String>,
    #[arg(
        long = "skip-prefix",
        value_name = "stringArray",
        help = "Leave files whose id starts so out, as project:dir/ (repeatable); they count as skipped"
    )]
    pub skip_prefix: Vec<String>,
    #[arg(
        long = "own-files",
        value_name = "stringArray",
        help = "PROJECT=FILE: summarize only the files FILE lists (paths in the project, one a line) of that fork; its others count as upstream (repeatable)"
    )]
    pub own_files: Vec<String>,
    #[arg(
        long = "file-timeout",
        value_name = "duration",
        default_value = "10m",
        help = "One file's deadline, all its requests and retries together; past it the file gets no row, so a resume asks again"
    )]
    pub file_timeout: String,
    #[arg(
        long = "stall",
        value_name = "duration",
        default_value = "10m",
        help = "Stop the run when no file finished for this long (0: never; with --dirs, over the whole pass)"
    )]
    pub stall: String,
    #[arg(
        long = "max-time",
        value_name = "duration",
        default_value = "0",
        help = "Stop the run cleanly after this long (0: no cap; with --dirs, counted from the pass's start)"
    )]
    pub max_time: String,
    #[arg(
        long = "error-window",
        value_name = "int",
        default_value_t = 200,
        help = "Stop the run when over --max-error-rate of this many latest files failed (0: never)"
    )]
    pub error_window: i64,
    #[arg(
        long = "max-error-rate",
        value_name = "string",
        default_value = "0.2",
        help = "The failed share of --error-window files that stops the run"
    )]
    pub max_error_rate: String,
    #[arg(
        long = "retry-failed",
        help = "Ask again for files that failed under this fingerprint"
    )]
    pub retry_failed: bool,
    #[arg(
        long = "no-sync",
        help = "Don't sync afterwards (the summaries show after the next sync)"
    )]
    pub no_sync: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "json",
        help = "Print the coverage report or the run's stats as JSON"
    )]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn summarize_def() -> Def {
    leaf!(SUMMARIZE, SummarizeArgs, run_summarize)
}

fn coverage_text(c: &agent_index::pg::summ::Coverage) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "{} files in full-depth projects: {} to summarize, {} skipped ({} selected after --limit).",
        c.files, c.summarize, c.skipped, c.selected
    );
    let _ = writeln!(
        s,
        "A bottom-up pass over them: {} directories, {} projects.",
        c.bottom_up_dirs, c.bottom_up_projects
    );
    let mut reasons: Vec<_> = c.by_reason.iter().collect();
    reasons.sort_by(|a, b| b.1.cmp(a.1));
    let _ = writeln!(s, "\nSkipped, by reason:");
    for (r, n) in reasons {
        let _ = writeln!(s, "  {n:>7}  {r}");
    }
    for (title, groups) in [("project", &c.by_project), ("kind", &c.by_kind)] {
        let _ = writeln!(s, "\nBy {title} (summarize / skipped: top reasons):");
        for (k, g) in groups {
            let mut rs: Vec<_> = g.skipped.iter().collect();
            rs.sort_by(|a, b| b.1.cmp(a.1));
            let top: Vec<String> = rs.iter().take(4).map(|(r, n)| format!("{r} {n}")).collect();
            let _ = writeln!(
                s,
                "  {k:<28} {:>6} / {:>6}  {}",
                g.summarize,
                g.skipped.values().sum::<usize>(),
                top.join(", ")
            );
        }
    }
    if c.copied_files > 0 {
        let _ = writeln!(
            s,
            "\nIn crates copied from elsewhere (their manifest names another repository; summarized, marked): {} files in {} crates:",
            c.copied_files,
            c.copied.len()
        );
        let mut cs: Vec<_> = c.copied.iter().collect();
        cs.sort_by(|a, b| b.1.files.cmp(&a.1.files).then(a.0.cmp(b.0)));
        for (d, x) in cs.iter().take(25) {
            let _ = writeln!(s, "  {:>6}  {d}  ({})", x.files, x.repository);
        }
    }
    let _ = writeln!(s, "\nDirectories with the most skipped files:");
    for (d, n, r) in &c.top_skipped_dirs {
        let _ = writeln!(s, "  {n:>6}  {d}  ({r})");
    }
    s
}

/// `--own-files PROJECT=FILE`: each project's list of its own files.
fn own_files(args: &[String]) -> anyhow::Result<BTreeMap<String, HashSet<String>>> {
    let mut out = BTreeMap::new();
    for a in args {
        let Some((project, file)) = a.split_once('=') else {
            anyhow::bail!("--own-files takes PROJECT=FILE, not {a:?}");
        };
        let text = std::fs::read_to_string(file).with_context(|| format!("reading {file}"))?;
        let set: HashSet<String> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();
        out.insert(project.to_string(), set);
    }
    Ok(out)
}

/// A duration flag; "0" or empty is none.
fn dur(s: &str, name: &str) -> anyhow::Result<Option<std::time::Duration>> {
    if s.is_empty() || s == "0" {
        return Ok(None);
    }
    let d = flags::parse_duration(s).map_err(|e| anyhow::anyhow!("--{name}: {e}"))?;
    Ok((!d.is_zero()).then_some(d))
}

/// `summarize --dirs`: the bottom-up pass over the directories holding
/// `files` (the selection after the filters), or its coverage.
fn run_dirs(
    ctx: &Ctx,
    a: &SummarizeArgs,
    pg: &agent_index::pg::Pg,
    o: &agent_index::pg::summ::Options,
    files: Vec<agent_index::summarize::Candidate>,
) -> anyhow::Result<()> {
    use agent_index::pg::dirsum;
    // The scope is the whole selection's, a sample's too: a sampled
    // parent whose children weren't sampled is written provisional.
    let scope = dirsum::scope(&files);
    let units = dirsum::sample(dirsum::units(pg, &files, o)?, o.limit);
    if units.is_empty() {
        anyhow::bail!(
            "no directories hold a selected file (check --project, --prefix and --skip-prefix)"
        );
    }
    if a.coverage {
        let cov = dirsum::coverage(pg, &units, &scope, o)?;
        if !a.out.is_empty() {
            let v = serde_json::json!({"coverage": cov, "units": units});
            std::fs::write(&a.out, serde_json::to_string_pretty(&v)?)
                .with_context(|| format!("writing {}", a.out))?;
        }
        if a.json {
            return ctx.print_json(&cov);
        }
        let depths: Vec<String> = cov
            .by_depth
            .iter()
            .rev()
            .map(|(d, n)| format!("{d}: {n}"))
            .collect();
        return ctx.write_out(&format!(
            "{} units ({} projects) over {} selected files; by depth (0: projects) {}.\n{} large enough to be cut into parts ({} parts); {} with no child summarized yet (seeds only); composed input {:.1}M characters.\n",
            cov.units,
            cov.projects,
            files.len(),
            depths.join(", "),
            cov.large,
            cov.parts,
            cov.seeds_only,
            cov.chars as f64 / 1e6
        ));
    }
    let cfg = &pg.cfg.llm.summaries;
    ctx.notice(format!(
        "Summarizing {} directories and projects, deepest first, with {} at {}, {} at a time.",
        units.len(),
        if cfg.model.is_empty() {
            "the server's model"
        } else {
            cfg.model.as_str()
        },
        cfg.endpoint,
        cfg.concurrency
    ));
    let res = dirsum::run(pg, units, &scope, o, &mut |label, s| {
        let failed: usize = s.failed.values().sum();
        ctx.notice(format!(
            "  {label}: {} written, {} failed, {} not answered of {} in {:.0}s: {:.2} units/s, {:.0} prefill tok/s",
            s.written, failed, s.not_answered, s.todo, s.wall_s, s.files_per_s, s.prefill_tok_s
        ));
    });
    if !a.no_sync {
        let ix = open_cfg(ctx, &pg.cfg)?;
        sync_pg(ctx, &ix, pg, false)?;
    }
    let runs = res?;
    if !a.out.is_empty() {
        let v: Vec<_> = runs
            .iter()
            .map(|(l, s)| serde_json::json!({"wave": l, "stats": s}))
            .collect();
        std::fs::write(&a.out, serde_json::to_string_pretty(&v)?)
            .with_context(|| format!("writing {}", a.out))?;
    }
    if a.json {
        let v: Vec<_> = runs
            .iter()
            .map(|(l, s)| serde_json::json!({"wave": l, "stats": s}))
            .collect();
        return ctx.print_json(&v);
    }
    let mut out = String::new();
    let (mut w, mut f, mut d) = (0, 0, 0);
    for (l, s) in &runs {
        let failed: usize = s.failed.values().sum();
        w += s.written;
        f += failed;
        d += s.done_before;
        out.push_str(&format!(
            "  {l}: run {}, {} selected, {} done before, {} written, {} failed, {:.0}s\n",
            s.run_id, s.selected, s.done_before, s.written, failed, s.wall_s
        ));
    }
    ctx.write_out(&format!(
        "Bottom-up pass: {} runs, {w} written, {f} failed, {d} done before.\n{out}",
        runs.len()
    ))
}

fn run_summarize(ctx: &Ctx, a: &SummarizeArgs) -> anyhow::Result<()> {
    let Some(pg) = pg_store("pg", &a.config)? else {
        unreachable!("pg asked")
    };
    let o = agent_index::pg::summ::Options {
        projects: a.project.clone(),
        corpora: a.corpus.clone(),
        prefixes: a.prefix.clone(),
        limit: int_flag(a.limit, "limit")?,
        retry_failed: a.retry_failed,
        code: agent_buildinfo::id(),
        stats_path: (!a.stats.is_empty()).then(|| PathBuf::from(&a.stats)),
        skip_projects: a.skip_project.clone(),
        skip_prefixes: a.skip_prefix.clone(),
        dirs: false,
        own_files: own_files(&a.own_files)?,
        file_timeout: dur(&a.file_timeout, "file-timeout")?,
        stall: dur(&a.stall, "stall")?,
        max_wall: dur(&a.max_time, "max-time")?,
        error_window: int_flag(a.error_window, "error-window")?,
        max_error_rate: a
            .max_error_rate
            .parse::<f64>()
            .ok()
            .filter(|r| (0.0..=1.0).contains(r))
            .context("--max-error-rate takes a number from 0 to 1")?,
        ..Default::default()
    };
    let cfg = pg.cfg.llm.summaries.clone();
    let cands = agent_index::pg::summ::candidates(&pg, &o)?;
    if cands.is_empty() {
        anyhow::bail!(
            "no files of a full-depth project match (check --project and --prefix, and that a crawl and sync ran)"
        );
    }
    let (files, mut cov) = agent_index::pg::summ::select_with(&cands, &cfg, &o);
    if a.dirs {
        return run_dirs(ctx, a, &pg, &o, files);
    }
    let files = agent_index::pg::summ::sample(files, &o);
    cov.selected = files.len();
    (cov.bottom_up_dirs, cov.bottom_up_projects) = agent_index::pg::summ::bottom_up(&files);
    if a.coverage {
        if !a.out.is_empty() {
            let mut cov = cov.clone();
            cov.kept = files.iter().map(|c| c.id.clone()).collect();
            std::fs::write(&a.out, serde_json::to_string_pretty(&cov)?)
                .with_context(|| format!("writing {}", a.out))?;
        }
        if a.json {
            return ctx.print_json(&cov);
        }
        return ctx.write_out(&coverage_text(&cov));
    }
    ctx.notice(format!(
        "Summarizing {} files ({} skipped by the filters) with {} at {}, {} at a time.",
        files.len(),
        cov.skipped,
        if cfg.model.is_empty() {
            "the server's model"
        } else {
            cfg.model.as_str()
        },
        cfg.endpoint,
        cfg.concurrency
    ));
    let res = agent_index::pg::summ::run(&pg, files, &o, &cov, &mut |s| {
        let failed: usize = s.failed.values().sum();
        ctx.notice(format!(
            "  {} written, {} failed, {} not answered of {} in {:.0}s: {:.2} files/s, {:.0} prefill tok/s, ETA {:.0} min",
            s.written,
            failed,
            s.not_answered,
            s.todo,
            s.wall_s,
            s.files_per_s,
            s.prefill_tok_s,
            s.eta_s / 60.0
        ));
    });
    // What was written shows after a sync, whether or not the run finished.
    if !a.no_sync {
        let ix = open_cfg(ctx, &pg.cfg)?;
        sync_pg(ctx, &ix, &pg, false)?;
    }
    let stats = res?;
    if !a.out.is_empty() {
        std::fs::write(&a.out, serde_json::to_string_pretty(&stats)?)
            .with_context(|| format!("writing {}", a.out))?;
    }
    if a.json {
        return ctx.print_json(&stats);
    }
    let failed: Vec<String> = stats
        .failed
        .iter()
        .map(|(r, n)| format!("{r} {n}"))
        .collect();
    ctx.write_out(&format!(
        "Run {} (fingerprint {}, {}): {} selected, {} done before, {} copied, {} written, {} failed{}; {} clipped, {} salvaged, {} second attempts, {} asks stripped, {} repeated asks dropped; {:.0}s, {:.2} files/s, {:.0} prefill tok/s.\n",
        stats.run_id,
        stats.fingerprint,
        stats.writer,
        stats.selected,
        stats.done_before,
        stats.copied,
        stats.written,
        stats.failed.values().sum::<usize>(),
        if failed.is_empty() {
            String::new()
        } else {
            format!(" ({})", failed.join(", "))
        },
        stats.clipped,
        stats.salvaged,
        stats.second_attempts,
        stats.asks_stripped,
        stats.asks_repeated_dropped,
        stats.wall_s,
        stats.files_per_s,
        stats.prefill_tok_s
    ))
}
