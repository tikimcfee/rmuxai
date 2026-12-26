//! The hook's probe (`agent_index::probe`, docs/INDEX-V2.md, "Probes"): on
//! a Claude agent's PostToolUse of Bash or Grep that ran a text search over
//! a tree, ask the warm index server the same words, log both sides to the
//! query log, and hand the agent a few lines of what the index ranks that the
//! search didn't name. Only the warm server is asked (never a cold search
//! from a hook); a probe that panics or fails leaves the hook's output as it
//! was, and a failure goes to the hook's error log.

use std::path::Path;
use std::time::{Duration, Instant};

use agent_index::config::Config;
use agent_index::pg::serve;
use agent_index::probe::{self, Checkout, Seen};
use agent_index::qlog::{self, Entry, Probe};
use serde::Deserialize;

use super::root::Ctx;

/// How far back in the query log a session's earlier hints are looked for
/// (best effort: the log is shared by every agent on the host).
const DEDUPE_WINDOW: u64 = 512 * 1024;
/// At most this many files are read from a search's output.
const MAX_FOUND: usize = 200;
/// The answer's first files compared with the search's.
const DEPTH: usize = 8;
/// The corpora a probe asks: files, and closed work for the history line.
const CORPORA: &str = "code,prose,work";

/// The fields of a PostToolUse payload the probe reads (decoded as Go's
/// json.Unmarshal would: a null is the zero value).
#[derive(Deserialize, Default)]
#[serde(default)]
struct Payload {
    hook_event_name: String,
    session_id: String,
    cwd: String,
    tool_name: String,
    tool_input: ToolInput,
    tool_response: ToolResponse,
    agent_id: String,
    agent_type: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ToolInput {
    // Bash
    command: String,
    /// Run in the background: the call returns before the search printed.
    run_in_background: bool,
    // Grep
    pattern: String,
    path: String,
    offset: usize,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ToolResponse {
    // Bash
    stdout: String,
    /// Stopped before it finished: its output is part of it.
    interrupted: bool,
    // Grep
    mode: String,
    filenames: Vec<String>,
    content: String,
    #[serde(rename = "numFiles")]
    num_files: usize,
    #[serde(rename = "numLines")]
    num_lines: usize,
    #[serde(rename = "numMatches")]
    num_matches: usize,
    #[serde(rename = "appliedOffset")]
    applied_offset: usize,
}

/// The hook's output for a PostToolUse of Bash or Grep that searched a tree
/// (its additionalContext), when the index adds something; None otherwise,
/// and for every other event. `owner` is the agent whose session it is. Never
/// panics out: a panic is caught and reported as an error.
pub(crate) fn post_tool(ctx: &Ctx, payload: &[u8], owner: &str) -> anyhow::Result<Option<Vec<u8>>> {
    // Cheap first: most hook events aren't a Bash or Grep PostToolUse.
    if !holds(payload, b"\"PostToolUse\"")
        || (!holds(payload, b"\"Bash\"") && !holds(payload, b"\"Grep\""))
    {
        return Ok(None);
    }
    let probe = std::panic::AssertUnwindSafe(|| -> anyhow::Result<Option<Vec<u8>>> {
        let loaded = Config::load(None).map_err(|e| e.context("the index configuration"))?;
        let cfg = loaded.config;
        if !cfg.probe.enabled || !cfg.wants_pg("").unwrap_or(false) {
            return Ok(None);
        }
        // Without the log there is no dedupe, no cap and no record: no probe.
        let Some(log) = cfg.log_path() else {
            return Ok(None);
        };
        let socket = super::index::serve_socket(ctx, &cfg);
        let Some(o) = run(&cfg, &socket, &log, payload, owner, &ctx.cfg().host) else {
            return Ok(None);
        };
        super::index::nudge_watcher(ctx, &cfg, &o.stale);
        Ok(o.output)
    });
    std::panic::catch_unwind(probe).unwrap_or_else(|_| {
        Err(anyhow::anyhow!(
            "the index probe panicked (its output dropped)"
        ))
    })
}

fn holds(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// What a probe did: the hook's output, and the files behind hits that
/// changed since they were indexed (for the watcher).
struct Outcome {
    output: Option<Vec<u8>>,
    stale: Vec<String>,
}

/// One probe, logged to `log`: None when the payload is no tree search.
fn run(
    cfg: &Config,
    socket: &Path,
    log: &Path,
    payload: &[u8],
    owner: &str,
    host: &str,
) -> Option<Outcome> {
    let p: Payload = agent_base::gostd::json::from_slice(payload).ok()?;
    if p.hook_event_name != "PostToolUse" || p.session_id.is_empty() {
        return None;
    }
    let cwd = std::fs::canonicalize(&p.cwd)
        .map(|c| c.to_string_lossy().into_owned())
        .unwrap_or_else(|_| p.cwd.clone());
    let (d, seen) = match p.tool_name.as_str() {
        "Bash" => {
            if p.tool_input.run_in_background {
                return None;
            }
            let d = probe::discovery(&p.tool_input.command, &cwd)?;
            let seen = if p.tool_response.interrupted {
                Seen::Unreadable
            } else {
                probe::seen(&d, &p.tool_response.stdout, MAX_FOUND)
            };
            (d, seen)
        }
        "Grep" => {
            let d = probe::grep_discovery(&p.tool_input.pattern, &p.tool_input.path, &cwd)?;
            let seen = if p.tool_response.interrupted {
                Seen::Unreadable
            } else {
                probe::seen_grep(
                    &d,
                    probe::GrepResponse {
                        mode: &p.tool_response.mode,
                        filenames: &p.tool_response.filenames,
                        content: &p.tool_response.content,
                        offset: p.tool_response.applied_offset.max(p.tool_input.offset),
                        has_counts: p.tool_response.num_files > 0
                            || p.tool_response.num_lines > 0
                            || p.tool_response.num_matches > 0,
                    },
                    MAX_FOUND,
                )
            };
            (d, seen)
        }
        _ => return None,
    };
    // A pattern shaped like a secret is never logged or asked.
    if agent_index::summarize::scrub_hit(&d.pattern, &[]) {
        return None;
    }
    let t0 = Instant::now();
    let query = probe::words(&d.pattern).join(" ");
    // The index holds main checkouts: a search of a work tree asks and
    // compares as its main checkout, and hears the work tree's paths back;
    // each file found is read as its own checkout's.
    let checkout = d.roots.first().and_then(|r| Checkout::of(Path::new(r)));
    let mut checkouts: Vec<Checkout> = checkout.iter().cloned().collect();
    let found: Vec<String> = seen
        .files()
        .iter()
        .map(|f| {
            if let Some(c) = checkouts
                .iter()
                .find(|c| Path::new(f).starts_with(&c.worktree))
            {
                return c.to_main(f);
            }
            match Path::new(f).parent().and_then(Checkout::of) {
                Some(c) => {
                    let m = c.to_main(f);
                    checkouts.push(c);
                    m
                }
                None => f.clone(),
            }
        })
        .collect();

    let mut e = Entry::new("probe", &query);
    e.agent = Some(owner.to_string());
    e.host = host.to_string();
    e.session = p.session_id.clone();
    e.subagent = if p.agent_type.is_empty() {
        p.agent_id.clone()
    } else {
        p.agent_type.clone()
    };
    e.store = "pg".into();
    e.fingerprint = cfg.fingerprint();
    let mut pr = Probe {
        tool: d.tool.clone(),
        pattern: d.pattern.clone(),
        cwd: d.cwd.clone(),
        seen: seen.word().into(),
        found: found.len(),
        found_sample: found.iter().take(5).cloned().collect(),
        ..Default::default()
    };
    let ask_cwd = d.roots.first().unwrap_or(&d.cwd);
    let same_cargo_ws = d.tool != "fd"
        && d.tool != "find"
        && probe::cargo_workspace_root(Path::new(&cwd)).is_some_and(|root| {
            probe::cargo_workspace_root(Path::new(ask_cwd)).as_ref() == Some(&root)
        });
    let rust_symbol = same_cargo_ws.then(|| probe::rust_symbol(&query)).flatten();
    let mut ask = Ask {
        cfg,
        socket,
        log,
        session: &p.session_id,
        cwd: ask_cwd,
        seen: &seen,
        found: &found,
        query: &query,
        rust_symbol,
        checkout: checkout.as_ref(),
        stale: Vec::new(),
    };
    let output = ask.run(&mut e, &mut pr);
    e.ms = (t0.elapsed().as_secs_f64() * 1e4).round() / 10.0;
    e.probe = Some(pr);
    qlog::append(log, &e);
    Some(Outcome {
        output,
        stale: ask.stale,
    })
}

/// A probe's ask of the index and its hint.
struct Ask<'a> {
    cfg: &'a Config,
    socket: &'a Path,
    log: &'a Path,
    session: &'a str,
    cwd: &'a str,
    seen: &'a Seen,
    found: &'a [String],
    query: &'a str,
    rust_symbol: Option<&'a str>,
    checkout: Option<&'a Checkout>,
    stale: Vec<String>,
}

impl Ask<'_> {
    fn run(&mut self, e: &mut Entry, pr: &mut Probe) -> Option<Vec<u8>> {
        // Output that can't say what it found can't be compared: not worth
        // the agent's wait.
        if *self.seen == Seen::Unreadable {
            pr.quiet = "unreadable output".into();
            return None;
        }
        let (hints, same) = qlog::session_hints(self.log, self.session, self.query, DEDUPE_WINDOW);
        if same {
            pr.quiet = "already hinted".into();
            return None;
        }
        let req = serve::Request {
            query: self.query.to_string(),
            limit: DEPTH,
            // Where the search looked (its first root, else its directory),
            // as the main checkout has it: the project the answer favours.
            cwd: self
                .checkout
                .map_or_else(|| self.cwd.to_string(), |c| c.to_main(self.cwd)),
            corpus: CORPORA.into(),
            who: format!("probe:{}", e.agent.as_deref().unwrap_or_default()),
            fingerprint: self.cfg.fingerprint(),
            build: serve::build_id(),
            skip_stage2: true,
            ..Default::default()
        };
        let timeout = Duration::from_millis(self.cfg.probe.timeout_ms.max(1));
        let resp = match serve::ask(self.socket, &req, timeout) {
            Ok(r) => r,
            Err(err) => {
                let down = err.chain().any(|c| {
                    c.downcast_ref::<std::io::Error>().is_some_and(|io| {
                        matches!(
                            io.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                        )
                    })
                });
                if down {
                    pr.quiet = "index server down".into();
                } else {
                    pr.quiet = "index error".into();
                    e.error = Some(format!("{err:#}"));
                }
                return None;
            }
        };
        self.stale = resp.stale;
        let Some(r) = resp.result else {
            pr.quiet = "index error".into();
            e.error = Some(
                resp.error
                    .unwrap_or_else(|| "the search gave no result".into()),
            );
            return None;
        };
        pr.answered = true;
        e.top = super::index::top_paths(&r);
        e.corpus_top = super::index::corpus_tops(&r);
        e.embed_on = r.embedder.as_ref().map(|x| x.on.clone());
        e.miss = agent_index::remote::miss(&r);
        let c = probe::compare(&r, self.found, DEPTH);
        pr.overlap = c.overlap;
        pr.index_only = c.index_only.iter().take(5).cloned().collect();
        if !self.cfg.probe.hint {
            pr.quiet = "hints off".into();
            return None;
        }
        if e.miss.is_some() {
            pr.quiet = "weak".into();
            return None;
        }
        let checkout = self.checkout;
        let shown = |s: &str| checkout.map_or_else(|| s.to_string(), |c| c.to_worktree(s));
        let max = self.cfg.probe.max_files.max(1);
        let text = match probe::hint(&r, &c, self.seen, self.query, max, self.rust_symbol, shown) {
            Ok(t) => t,
            Err(why) => {
                pr.quiet = why.into();
                return None;
            }
        };
        if hints >= self.cfg.probe.max_per_session {
            pr.quiet = "session cap".into();
            return None;
        }
        pr.hinted = true;
        serde_json::to_vec(&serde_json::json!({
            "hookSpecificOutput": {
                "hookEventName": "PostToolUse",
                "additionalContext": text,
            }
        }))
        .ok()
    }
}

#[cfg(test)]
#[path = "index_probe_test.rs"]
mod index_probe_test;
