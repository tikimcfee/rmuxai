//! The digest's `## wander` section: a few picks made at random and by
//! staleness across everything a dream may read (files in the scoped
//! repos, memory files, sessions older than the dream's window, closed
//! friction and findings), so a dream looks where nobody pointed it. The
//! owner, 2026-12-02: "A dream doesn't limit itself to what the brain saw in
//! the last 10 minutes... it brings up any and anything, sometimes the
//! weirdest of things." The picks are leads; each says how to read it, with
//! the index as the map of what a file is.

use std::fmt::Write as _;
use std::path::Path;

use agent_store::{DREAM_KIND_GLOBAL, Dream, FINDING_FIXED, FindingFilter, FrictionFilter};
use chrono::{DateTime, Utc};

use agent_dream::gather::{self, Gathered};

use super::root::Ctx;

/// How many of each a global dream's wander picks (a project dream's, in
/// parentheses): files in the repos, memory files at random, the oldest
/// memory files, old sessions, closed friction, fixed findings.
const FILES: (usize, usize) = (8, 4);
const MEMORY: (usize, usize) = (4, 2);
const OLDEST_MEMORY: (usize, usize) = (2, 1);
const OLD_SESSIONS: (usize, usize) = (3, 1);
const CLOSED_FRICTION: usize = 2;
const FIXED_FINDINGS: usize = 2;
/// The most files one repo offers (its `git ls-files`, first lines).
const FILES_PER_REPO: usize = 20_000;

/// A small deterministic generator (xorshift64*), seeded per dream, so a
/// dream's picks can be made again.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Rng {
        Rng(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }

    /// n distinct items of items, in the order picked (fewer if it has fewer).
    pub(crate) fn pick<T: Clone>(&mut self, items: &[T], n: usize) -> Vec<T> {
        let mut idx: Vec<usize> = (0..items.len()).collect();
        let n = n.min(idx.len());
        for i in 0..n {
            let j = i + self.below(idx.len() - i);
            idx.swap(i, j);
        }
        idx[..n].iter().map(|&i| items[i].clone()).collect()
    }
}

/// The wander section for dream d, gathered g, over projects.
pub(crate) fn format(ctx: &Ctx, d: &Dream, g: &Gathered, projects: &[String]) -> String {
    let global = d.kind == DREAM_KIND_GLOBAL || d.project.is_empty();
    let n = |pair: (usize, usize)| if global { pair.0 } else { pair.1 };
    // Seeded by the dream: its id and when it started.
    let mut rng = Rng::new(
        (d.id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ d.started_at.unix_nano() as u64,
    );
    let mut b = String::from(
        "\n## wander\n\nPicks made at random and by staleness across everything you may read, so you look \
         where nobody pointed you. Leads, not tasks: look at each, follow what surprises you, and file \
         what is wrong (agent dream finding).\n\n",
    );

    // Files in the repos: a repo at random, then a file in it.
    let mut repo_files: Vec<(String, Vec<String>)> = Vec::new();
    for p in projects {
        let files = ls_files(p);
        if !files.is_empty() {
            repo_files.push((p.clone(), files));
        }
    }
    let mut files = Vec::new();
    for _ in 0..n(FILES) * 3 {
        if files.len() >= n(FILES) || repo_files.is_empty() {
            break;
        }
        let (repo, list) = &repo_files[rng.below(repo_files.len())];
        let f = format!("{repo}/{}", list[rng.below(list.len())]);
        if !files.contains(&f) {
            files.push(f);
        }
    }
    for f in &files {
        let _ = writeln!(
            b,
            "- file `{f}`\n  read: `agent index show {f}`, then the file itself"
        );
    }

    // Memory files: at random, and the ones left alone longest.
    let mut mem_files: Vec<(std::time::SystemTime, String)> = Vec::new();
    for i in g.items.iter().filter(|i| i.kind == gather::KIND_MEMORY) {
        let Ok(rd) = std::fs::read_dir(&i.key) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.extension().is_some_and(|x| x == "md")
                && let Ok(md) = e.metadata()
            {
                mem_files.push((
                    md.modified().unwrap_or(std::time::UNIX_EPOCH),
                    p.to_string_lossy().into_owned(),
                ));
            }
        }
    }
    let random_mem = rng.pick(&mem_files, n(MEMORY));
    for (_, f) in &random_mem {
        let _ = writeln!(b, "- memory `{f}` (at random)\n  read: your Read tool");
    }
    mem_files.sort();
    for (at, f) in mem_files
        .iter()
        .filter(|(_, f)| !random_mem.iter().any(|(_, r)| r == f))
        .take(n(OLDEST_MEMORY))
    {
        let age = std::time::SystemTime::now()
            .duration_since(*at)
            .map(|d| agent_dream::state::format_age(d.as_secs()))
            .unwrap_or_default();
        let _ = writeln!(
            b,
            "- memory `{f}` (unchanged for {age}: is it still so?)\n  read: your Read tool"
        );
    }

    // Sessions older than the dream's window.
    if let Ok(rows) = super::manage::all_rows(ctx) {
        let since = g.since.unwrap_or_else(Utc::now);
        // As gather takes evidence: tracked, no dream's own, in scope (or a
        // scope root itself, for the global dream).
        let dream_agents = ctx
            .store()
            .ok()
            .and_then(|s| s.dream_agents().ok())
            .unwrap_or_default();
        let roots = if global {
            super::dream::read_roots(ctx).unwrap_or_default()
        } else {
            Vec::new()
        };
        // A session in the window [floor, since) no dream has read yet is a
        // project dream's to take, not wander's: picking it would mark it
        // read whether or not this dream opens it.
        let floor = super::dream::read_floor(ctx).ok().flatten();
        let reviewed = ctx
            .store()
            .ok()
            .and_then(|s| s.reviewed_fingerprints().ok())
            .unwrap_or_default();
        let old: Vec<(String, String, String)> = rows
            .into_iter()
            .filter(|r| r.parent_session.is_empty() && !r.path.is_empty() && !r.untracked)
            .filter(|r| !dream_agents.contains(&r.agent))
            .filter(|r| {
                gather::in_scope(&r.cwd, projects)
                    || roots
                        .iter()
                        .any(|root| root.trim_end_matches('/') == r.cwd.trim_end_matches('/'))
            })
            .filter_map(|r| {
                let at = DateTime::parse_from_rfc3339(&r.mtime)
                    .ok()?
                    .with_timezone(&Utc);
                if at >= since {
                    return None;
                }
                let key = format!("{}:{}", r.harness, r.session_id);
                let fp = gather::session_fingerprint_of(r.size, Some(at));
                // Unread: never reviewed, or grown since it was.
                let unread_in_window = floor.is_some_and(|f| at >= f)
                    && reviewed.get(&(gather::KIND_SESSION.to_string(), key.clone())) != Some(&fp);
                // One gather took already is the dream's as it is.
                let taken = g
                    .items
                    .iter()
                    .any(|i| i.kind == gather::KIND_SESSION && i.key == key);
                if unread_in_window || taken {
                    return None;
                }
                // Its fingerprint as gather writes one.
                Some((key, r.title, fp))
            })
            .collect();
        for (key, title, fingerprint) in rng.pick(&old, n(OLD_SESSIONS)) {
            let title = if title.is_empty() {
                String::new()
            } else {
                format!(": {}", gather::one_line(&title, 80))
            };
            // A pick is one of the dream's items, so what it shows can be
            // cited; said only when it was recorded.
            let recorded = ctx.store().is_ok_and(|store| {
                store
                    .set_dream_item(
                        d.id,
                        &agent_store::DreamItem {
                            kind: gather::KIND_SESSION.to_string(),
                            key: key.clone(),
                            fingerprint,
                            summary: format!("a wander pick, from before the window{title}"),
                            read: format!("agent logs {key} --talk"),
                        },
                    )
                    .is_ok()
            });
            let cite = if recorded {
                "; one of this dream's items, so you may cite it"
            } else {
                "; not recorded as an item, so it can't be cited: what it shows goes to the diary"
            };
            let _ = writeln!(
                b,
                "- session `{key}` (from before this dream's window{title}{cite})\n  read: `agent logs {key} --talk`"
            );
        }
    }

    if global && let Ok(store) = ctx.store() {
        // Closed friction: was it really fixed?
        if let Ok(all) = store.list_friction(&FrictionFilter::default()) {
            let closed: Vec<(i64, String)> = all
                .into_iter()
                .filter(|f| f.status == agent_store::FRICTION_RESOLVED)
                .map(|f| (f.id, f.summary))
                .collect();
            for (id, summary) in rng.pick(&closed, CLOSED_FRICTION) {
                let _ = writeln!(
                    b,
                    "- friction #{id}, resolved: {} (does it still hold?)\n  read: `agent friction show {id}`",
                    gather::one_line(&summary, 100)
                );
            }
        }
        // Fixed findings: is the fix still in?
        if let Ok(all) = store.list_findings(&FindingFilter {
            all: true,
            ..Default::default()
        }) {
            let fixed: Vec<(i64, String)> = all
                .into_iter()
                .filter(|f| f.status == FINDING_FIXED)
                .map(|f| (f.id, f.summary))
                .collect();
            for (id, summary) in rng.pick(&fixed, FIXED_FINDINGS) {
                let _ = writeln!(
                    b,
                    "- finding #{id}, fixed: {} (is the fix still in?)\n  read: `agent findings show {id}`",
                    gather::one_line(&summary, 100)
                );
            }
        }
    }
    b
}

/// The files git tracks in repo dir (at most FILES_PER_REPO); none for a
/// directory that isn't a repo's top.
fn ls_files(dir: &str) -> Vec<String> {
    if !Path::new(dir).join(".git").exists() {
        return Vec::new();
    }
    let Ok(out) = std::process::Command::new("git")
        .args(["-C", dir, "ls-files"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .take(FILES_PER_REPO)
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_are_distinct_bounded_and_repeatable() {
        let items: Vec<u32> = (0..50).collect();
        let a = Rng::new(7).pick(&items, 10);
        let b = Rng::new(7).pick(&items, 10);
        assert_eq!(a, b, "the same seed picks the same");
        assert_eq!(a.len(), 10);
        let mut sorted = a.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), 10, "distinct");
        assert_ne!(
            Rng::new(8).pick(&items, 10),
            a,
            "another seed picks otherwise"
        );
        assert_eq!(
            Rng::new(1).pick(&items[..3], 10).len(),
            3,
            "no more than there are"
        );
        assert!(Rng::new(1).pick::<u32>(&[], 4).is_empty());
        assert_eq!(Rng::new(0).below(0), 0);
    }
}
