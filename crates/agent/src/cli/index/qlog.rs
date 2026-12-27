//! Query-log inspection (`usage`, `misses`, `gaps`) and read-call logging helpers.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

use super::load_config;

// `agent index usage`

pub const USAGE: Doc = Doc {
    use_line: "usage",
    short: "Count the logged searches, briefs, shows, trees and relateds, by agent and by day",
    long: r#"Usage reads the query log (one JSON line per search, brief, show, tree and
related: when, which agent from AGENT_NAME, the command, query and flags,
the top five paths, the time taken and the configuration's fingerprint),
and counts the calls by agent and command and by day, with each
command's median and 90th percentile time. Probes (the hook's check of a
Claude agent's own rg, grep -r, git grep, fd, find -name or Grep beside the
index's answer for the same words; [probe] in the configuration) are
tallied too: how often the answer held a file the search named, how
often it held none (agent index gaps lists those), and hints shown. The log is
~/.local/share/rmuxai/index-queries.jsonl ($XDG_DATA_HOME), or [log].path
in the index configuration; [log].enabled = false stops it."#,
    example: r#"  agent index usage
  agent index usage --since 2026-11-24 --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct UsageArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only calls in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-11-24, \"2026-11-24 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "all",
        help = "Count the eval's own searches too (agent eval; left out by default)"
    )]
    pub all: bool,
    #[arg(long = "json", help = "Print the counts as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn usage_def() -> Def {
    leaf!(USAGE, UsageArgs, run_usage)
}

fn run_usage(ctx: &Ctx, a: &UsageArgs) -> anyhow::Result<()> {
    let cfg = load_config(&a.config)?.config;
    let mut log = cfg.clone();
    log.log.enabled = true;
    let Some(path) = log.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let u = agent_index::qlog::usage(&path, since.as_deref(), a.all)
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx
            .print_json(&serde_json::json!({"log": path, "enabled": cfg.log.enabled, "usage": u}));
    }
    let mut o = String::new();
    let counts = |m: &BTreeMap<String, usize>| {
        m.iter()
            .map(|(k, n)| format!("{k} {n}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let _ = writeln!(
        o,
        "{} logged calls{} in {}{}.",
        u.entries,
        if u.entries > 0 {
            format!(" from {} to {}", u.first, u.last)
        } else {
            String::new()
        },
        path.display(),
        if u.errors > 0 {
            format!(", {} of them failed", u.errors)
        } else {
            String::new()
        }
    );
    if !cfg.log.enabled {
        let _ = writeln!(o, "The log is off ([log].enabled = false).");
    }
    if !u.by_agent.is_empty() {
        let w = u.by_agent.keys().map(String::len).max().unwrap_or(0);
        let _ = writeln!(o, "By agent:");
        for (agent, m) in &u.by_agent {
            let _ = writeln!(o, "  {agent:<w$}  {}", counts(m));
        }
        let _ = writeln!(o, "By day (UTC):");
        for (day, m) in &u.by_day {
            let _ = writeln!(o, "  {day}  {}", counts(m));
        }
        let lat: Vec<String> = u
            .latency
            .iter()
            .map(|(c, (p50, p90))| format!("{c} {p50:.0} / {p90:.0}"))
            .collect();
        let _ = writeln!(o, "Time, median / 90th percentile ms: {}.", lat.join("; "));
    }
    let pr = &u.probes;
    if pr.probes > 0 {
        let pct = |n: usize, of: usize| (n * 100 + of / 2).checked_div(of).unwrap_or(0);
        let _ = writeln!(
            o,
            "Probes (agents' own text searches beside the index): {} ({}).",
            pr.probes,
            counts(&pr.by_tool)
        );
        let _ = writeln!(
            o,
            "  The index answered {}; of {} that named files, its answer held one of them for {} ({}%) and none for {} (agent index gaps lists them).",
            pr.answered,
            pr.found,
            pr.agreed,
            pct(pr.agreed, pr.found),
            pr.gaps
        );
        let _ = writeln!(
            o,
            "  The index ranked files the search didn't name {} times; hints shown {}{}.",
            pr.index_added,
            pr.hinted,
            if pr.quiet.is_empty() {
                String::new()
            } else {
                format!("; quiet: {}", counts(&pr.quiet))
            }
        );
    }
    if u.unreadable > 0 {
        let _ = writeln!(o, "{} lines weren't entries (skipped).", u.unreadable);
    }
    if u.eval_left_out > 0 {
        let _ = writeln!(
            o,
            "{} calls by the eval (agent eval) left out: --all counts them.",
            u.eval_left_out
        );
    }
    ctx.write_out(&o)
}

// `agent index misses`

pub const MISSES: Doc = Doc {
    use_line: "misses",
    short: "List the searches that found nothing useful, with the host that asked",
    long: r#"Misses lists the searches this host's index answered (for this host, or
for another over the agent bus) that found nothing useful: no hits, or a
weak answer, when the reranker's best score was under 0.5 and nothing was
pinned (a name defined, a rare identifier's files, a label). The
reranker scores how likely a result answers the question: on questions
the index answers its best is 0.88 or more, and on ones about what it
doesn't hold, 0.002 or less, so half splits them. Each line: when, the
host that asked (verified by the bus; historical entries can still carry
"(host not verified)"), the agent that asked (as the asker claims it), why,
and the query. They come from the query log (agent index usage), oldest
first."#,
    example: r#"  agent index misses
  agent index misses --since 2h
  agent index misses --since 2026-12-01 --host laptop
  agent index misses --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct MissesArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only searches in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-12-01, \"2026-12-01 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Only searches this host asked"
    )]
    pub host: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "all",
        help = "List the eval's own searches too (agent eval; left out by default)"
    )]
    pub all: bool,
    #[arg(long = "json", help = "Print the misses as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// Reads `--since` for the query log as `agent sessions` does (a duration
/// back from now, or a local date or date and time), as the log writes its
/// times (UTC, RFC 3339 with milliseconds), so the log's text comparison
/// holds. Empty is no bound.
pub(crate) fn log_since(v: &str) -> anyhow::Result<Option<String>> {
    if v.trim().is_empty() {
        return Ok(None);
    }
    let t = crate::cli::sessions::parse_since(v, jiff::ZonedDateTime::now())?;
    Ok(Some(t.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()))
}

pub(super) fn misses_def() -> Def {
    leaf!(MISSES, MissesArgs, run_misses)
}

/// Replaces control characters (escapes, newlines) with spaces so remote log
/// fields print cleanly on one line without terminal control sequences.
fn sanitize_log_text(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn run_misses(ctx: &Ctx, a: &MissesArgs) -> anyhow::Result<()> {
    let mut cfg = load_config(&a.config)?.config;
    cfg.log.enabled = true;
    let Some(path) = cfg.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let host = (!a.host.is_empty()).then_some(a.host.as_str());
    let misses = agent_index::qlog::misses(&path, since.as_deref(), host, a.all)
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx.print_json(&serde_json::json!({"log": path, "misses": misses}));
    }
    let mut o = String::new();
    if misses.is_empty() {
        let _ = writeln!(o, "No misses logged in {}.", path.display());
        return ctx.write_out(&o);
    }
    let _ = writeln!(o, "{} searches found nothing useful:", misses.len());
    // What another host sent is printed one line each, never as terminal
    // control: a control character (an escape, a newline) shows as a space.
    for e in &misses {
        let who = match (e.agent.as_deref(), e.host.as_str()) {
            (Some(ag), "") => ag.to_string(),
            (Some(ag), h) => format!("{ag}@{h}"),
            (None, "") => "(someone)".to_string(),
            (None, h) => format!("(someone)@{h}"),
        };
        let _ = writeln!(
            o,
            "  {}  {}  {}  \"{}\"",
            sanitize_log_text(e.time.get(..16).unwrap_or(&e.time)).replace('T', " "),
            sanitize_log_text(&who),
            sanitize_log_text(e.miss.as_deref().unwrap_or("")),
            sanitize_log_text(&e.query)
        );
    }
    ctx.write_out(&o)
}

// `agent index gaps`

pub const GAPS: Doc = Doc {
    use_line: "gaps",
    short: "List the text searches that found files the index's answer missed",
    long: r#"Gaps lists the probes where an agent's own text search (rg, grep -r, git
grep, fd, find -name, Grep) named files and the index's answer for the same
words held none of them: what text search finds that the index doesn't,
the list to tune the index against. A probe is logged by the hook on a
Claude agent's search (agent hook; [probe] in the index configuration):
the words asked, the search's pattern and tool, the first files it named,
and the files the index ranked instead. Many gaps are right for rg (an
exact string in a log, a number, a line of output): read them for the ones
that ask what something is or where it lives. Oldest first."#,
    example: r#"  agent index gaps
  agent index gaps --since 1d
  agent index gaps --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct GapsArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only probes in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-12-01, \"2026-12-01 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the gaps as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn gaps_def() -> Def {
    leaf!(GAPS, GapsArgs, run_gaps)
}

fn run_gaps(ctx: &Ctx, a: &GapsArgs) -> anyhow::Result<()> {
    let mut cfg = load_config(&a.config)?.config;
    cfg.log.enabled = true;
    let Some(path) = cfg.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let gaps = agent_index::qlog::gaps(&path, since.as_deref())
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx.print_json(&serde_json::json!({"log": path, "gaps": gaps}));
    }
    let mut o = String::new();
    if gaps.is_empty() {
        let _ = writeln!(o, "No gaps logged in {}.", path.display());
        return ctx.write_out(&o);
    }
    let _ = writeln!(
        o,
        "{} text searches named files the index's answer missed:",
        gaps.len()
    );
    let home = std::env::var("HOME").unwrap_or_default();
    let short = |p: &str| -> String {
        match p.strip_prefix(&home) {
            Some(rest) if !home.is_empty() && rest.starts_with('/') => format!("~{rest}"),
            _ => p.to_string(),
        }
    };
    for e in &gaps {
        let Some(p) = &e.probe else { continue };
        let who = e.agent.clone().unwrap_or_else(|| "(someone)".into());
        let who = if e.subagent.is_empty() {
            who
        } else {
            format!("{who} ({})", e.subagent)
        };
        let _ = writeln!(
            o,
            "  {}  {}  {} {:?} → \"{}\"",
            sanitize_log_text(e.time.get(..16).unwrap_or(&e.time)).replace('T', " "),
            sanitize_log_text(&who),
            sanitize_log_text(&p.tool),
            sanitize_log_text(&p.pattern),
            sanitize_log_text(&e.query)
        );
        let found: Vec<String> = p.found_sample.iter().take(3).map(|f| short(f)).collect();
        let _ = writeln!(
            o,
            "      search found {}: {}",
            p.found,
            sanitize_log_text(&found.join(", "))
        );
        let ranked: Vec<String> = e.top.iter().take(3).map(|f| short(f)).collect();
        if !ranked.is_empty() {
            let _ = writeln!(
                o,
                "      index ranked: {}",
                sanitize_log_text(&ranked.join(", "))
            );
        }
    }
    ctx.write_out(&o)
}

/// Logs one read command to the query log ([log]; agent_index::qlog):
/// how long it took, its top paths or its error. Never fails.
pub(crate) fn log_call(
    cfg: &agent_index::config::Config,
    mut e: agent_index::qlog::Entry,
    t0: std::time::Instant,
    pg: bool,
    res: &anyhow::Result<Vec<String>>,
) {
    let Some(path) = cfg.log_path() else {
        return;
    };
    e.ms = (t0.elapsed().as_secs_f64() * 1e4).round() / 10.0;
    e.fingerprint = cfg.fingerprint();
    e.store = if pg { "pg" } else { "sqlite" }.to_string();
    match res {
        Ok(top) => e.top = top.iter().take(5).cloned().collect(),
        Err(err) => e.error = Some(format!("{err:#}")),
    }
    agent_index::qlog::append(&path, &e);
}

/// The first paths of a search's answer (its flat list).
pub(crate) fn top_paths(r: &agent_index::SearchResult) -> Vec<String> {
    r.hits
        .iter()
        .take(5)
        .map(|h| {
            if h.line > 0 {
                format!("{}:{}", h.path, h.line)
            } else {
                h.path.clone()
            }
        })
        .collect()
}

/// A grouped answer's first hit per side corpus (work, session, memory,
/// pasted): its id, which the flat list's paths can't show.
pub(crate) fn corpus_tops(r: &agent_index::SearchResult) -> BTreeMap<String, String> {
    r.groups
        .iter()
        .flatten()
        .filter(|g| !matches!(g.corpus.as_str(), "code" | "prose"))
        .filter_map(|g| g.hits.first().map(|h| (g.corpus.clone(), h.id.clone())))
        .collect()
}

/// The flags every read command shares, for the log.
pub(crate) fn log_common(e: &mut agent_index::qlog::Entry, store: &str, config: &str, json: bool) {
    e.flag("store", store, store.is_empty());
    e.flag("config", config, config.is_empty());
    e.flag("json", json, !json);
}
