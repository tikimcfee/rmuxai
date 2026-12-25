//! Dream worker ownership checks, memory snapshot/commit guards, and the
//! `note`, `commit`, and `abandon` dream verbs.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::Path;

use agent_dream::{gather, memory, review};
use agent_source::Source as _;
use agent_store::{
    DREAM_COMMITTED, DREAM_OPEN, Dream, DreamItem, DreamWorker, ROLE_CRITIC, ROLE_DREAMER,
    ROLE_GENERATOR, ROLE_SWEEPER, Time,
};
use anyhow::Context as _;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::dream_memory::snapshot_dir_for;
use crate::cli::root::Ctx;

use super::STATE_KEY_DREAM;
use super::scope::read_scope;
use super::sources::source_at;

// The dream agent's own dream.

/// Every worker role: for the verbs any dream agent runs (note, abandon,
/// limitation, ideas).
pub(crate) const ANY_ROLE: &[&str] = &[ROLE_DREAMER, ROLE_SWEEPER, ROLE_GENERATOR, ROLE_CRITIC];
/// The verbs that write memory, triage friction, note the roster and commit
/// are a dreamer's: in the global dream code does those from approved ideas.
pub(crate) const DREAMER: &[&str] = &[ROLE_DREAMER];

/// The open dream the calling agent is a worker of, or why it has none.
pub(crate) fn own_open_dream(ctx: &Ctx, verb: &str) -> anyhow::Result<Dream> {
    Ok(own_worker(ctx, verb, ANY_ROLE)?.0)
}

/// The open dream the calling agent is a worker of, and its worker, if its
/// role is one of `roles`; or why not.
pub(crate) fn own_worker(
    ctx: &Ctx,
    verb: &str,
    roles: &[&str],
) -> anyhow::Result<(Dream, DreamWorker)> {
    let caller = ctx.caller_agent();
    let refuse = |why: String| {
        anyhow::anyhow!("agent dream {verb} is for a dream's own agent, on its open dream: {why}")
    };
    if caller.is_empty() {
        return Err(refuse("you aren't an agent".to_string()));
    }
    let store = ctx.store()?;
    let by_state = store
        .get_state(&caller, STATE_KEY_DREAM)?
        .and_then(|e| e.value.parse::<i64>().ok());
    let found = match by_state {
        Some(id) => match (store.get_dream(id)?, store.dream_worker(id, &caller)?) {
            (Some(d), Some(w)) => Some((d, w)),
            _ => None,
        },
        None => store.open_dream_worker(&caller)?,
    };
    let (d, w) = match found {
        // A worker given up (failed) acts no more, though its dream goes on.
        Some((d, w)) if d.status == DREAM_OPEN && w.status == agent_store::WORKER_FAILED => {
            return Err(refuse(format!(
                "{caller} was given up in dream #{} (agent dream show {})",
                d.id, d.id
            )));
        }
        Some((d, w)) if d.status == DREAM_OPEN => (d, w),
        Some((d, _)) => return Err(refuse(format!("dream #{} is {}", d.id, d.status))),
        None => return Err(refuse(format!("{caller} has no open dream"))),
    };
    if !roles.contains(&w.role.as_str()) {
        let want = roles.join(" or ");
        return Err(anyhow::anyhow!(
            "agent dream {verb} is for a dream's {want}; {caller} is dream #{}'s {}{}",
            d.id,
            w.role,
            role_hint(&w.role)
        ));
    }
    Ok((d, w))
}

/// What a worker of `role` does instead, for a refusal.
fn role_hint(role: &str) -> &'static str {
    match role {
        ROLE_GENERATOR => {
            " (it proposes changes with agent dream idea; code applies what the critic approves)"
        }
        ROLE_CRITIC => " (it judges ideas with agent dream judge)",
        _ => "",
    }
}

// `agent dream note`

pub const NOTE: Doc = Doc {
    use_line: "note \"text\"",
    short: "Add a line to your dream's diary",
    long: r#"Note appends to the diary of the dream you dream, stamped with the time:
what you reviewed, what you changed and why, what you left for later.
Only a dream's own agent runs it."#,
    example: r#"  agent dream note "merged two entries on held messages; sources cited""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct NoteArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn note_def() -> Def {
    leaf!(NOTE, NoteArgs, run_note)
}

pub fn run_note(ctx: &Ctx, args: &NoteArgs) -> anyhow::Result<()> {
    let d = own_open_dream(ctx, "note")?;
    let text = args.args[0].trim();
    if text.is_empty() {
        anyhow::bail!("the note is empty");
    }
    ctx.store()?.append_dream_diary(
        d.id,
        &format!("{} {text}", Time::now().utc().format_rfc3339()),
    )?;
    ctx.write_out(&format!("Noted in dream #{}'s diary.\n", d.id))
}

// `agent dream commit`

pub const COMMIT: Doc = Doc {
    use_line: "commit",
    short: "Finish your dream: what it was given counts as reviewed",
    long: r#"Commit closes the dream you dream: every item it was given counts as
reviewed, at the version it had, and the next dream leaves it out until it
changes. Only a dream's own agent runs it.

It refuses, listing why, while a memory directory the dream wrote has lost
more than a quarter of its files or a source citation it had when the dream
opened, or a file the dream changed cites a session, friction entry or
commit that is no item of this dream and none a committed dream reviewed,
and that the file didn't already cite when the dream opened."#,
    example: "  agent dream commit",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CommitArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn commit_def() -> Def {
    leaf!(COMMIT, CommitArgs, run_commit)
}

pub fn run_commit(ctx: &Ctx, _args: &CommitArgs) -> anyhow::Result<()> {
    let d = own_worker(ctx, "commit", DREAMER)?.0;
    let problems = memory_problems(ctx, &d)?;
    if !problems.is_empty() {
        let mut out = format!(
            "Not committed: dream #{}'s memory changes break {} rule{}:\n",
            d.id,
            problems.len(),
            if problems.len() == 1 { "" } else { "s" }
        );
        for p in &problems {
            let _ = writeln!(out, "  {p}");
        }
        ctx.write_out(&out)?;
        anyhow::bail!(
            "fix them with agent dream memory put (cite sources the digest lists), or agent dream abandon \"why\""
        );
    }
    ctx.store()?.commit_dream(d.id)?;
    ctx.write_out(&format!(
        "Committed dream #{}: its {} item{} count as reviewed.\n",
        d.id,
        d.items,
        if d.items == 1 { "" } else { "s" }
    ))?;
    Ok(())
}

/// What stands in the way of committing dream d, one line each: for every
/// memory dir it has a snapshot of, the whole-dir guard (files gone, source
/// citations lost), and citations in the files it changed that name no item
/// of the dream and none a committed dream reviewed.
pub(crate) fn memory_problems(ctx: &Ctx, d: &Dream) -> anyhow::Result<Vec<String>> {
    let k = Known::of(ctx, d)?;
    let known = |kind: &str, key: &str| k.knows(kind, key);
    let items = &k.items;
    let data_dir = ctx.data_dir();
    let mut out = Vec::new();
    for i in items.iter().filter(|i| i.kind == gather::KIND_MEMORY) {
        let dir = Path::new(&i.key);
        let snap = snapshot_dir_for(&data_dir, &d.id.to_string(), dir);
        if !snap.join("MANIFEST").exists() || !dir.is_dir() {
            continue;
        }
        for v in memory::guard(dir, &snap)? {
            out.push(format!("{}: {v}", i.key));
        }
        for u in review::unknown_citations(dir, &snap, &known)? {
            out.push(format!("{}/{u}", i.key));
        }
    }
    Ok(out)
}

/// What a citation of dream d may name, by the rules commit checks: an item
/// of the dream, an item a committed dream reviewed, any committed dream,
/// and any commit of a scoped project.
pub(crate) struct Known {
    pub(crate) items: Vec<DreamItem>,
    reviewed: HashMap<(String, String), String>,
    scope: Vec<String>,
    committed: HashSet<i64>,
}

impl Known {
    pub(crate) fn of(ctx: &Ctx, d: &Dream) -> anyhow::Result<Known> {
        let store = ctx.store()?;
        Ok(Known {
            items: store.dream_items(d.id)?,
            reviewed: store.reviewed_fingerprints()?,
            scope: read_scope(ctx)?,
            committed: store
                .list_dreams(0)?
                .into_iter()
                .filter(|d| d.status == DREAM_COMMITTED)
                .map(|d| d.id)
                .collect(),
        })
    }

    /// Whether the item kind/key (from review::citation_item) is one a
    /// citation may name.
    pub(crate) fn knows(&self, kind: &str, key: &str) -> bool {
        if kind == gather::KIND_COMMIT {
            return self
                .items
                .iter()
                .map(|i| (i.kind.as_str(), i.key.as_str()))
                .chain(self.reviewed.keys().map(|(k, v)| (k.as_str(), v.as_str())))
                .any(|(k, item)| k == kind && review::commit_matches(key, item))
                || self.scope.iter().any(|repo| commit_in_repo(repo, key));
        }
        if kind == gather::KIND_DREAM {
            // Any committed dream: the global dream cites the project dreams
            // a lesson came from, given or reviewed earlier.
            return key
                .parse::<i64>()
                .ok()
                .is_some_and(|id| self.committed.contains(&id));
        }
        self.items.iter().any(|i| i.kind == kind && i.key == key)
            || self
                .reviewed
                .contains_key(&(kind.to_string(), key.to_string()))
    }
}

/// Whether `hash` (7 or more hex digits) names a commit in the git repo at
/// `repo`: a dream may cite any commit of a scoped project it checked
/// memory against, not only the new ones its digest listed.
pub(crate) fn commit_in_repo(repo: &str, hash: &str) -> bool {
    if hash.len() < 7 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    // git couldn't say (a timeout): not shown to be in the repo, so the
    // citation isn't accepted on it.
    source_at(repo).is_some_and(|src| src.has_revision(hash).unwrap_or(false))
}

/// Puts back what dream d wrote in each memory dir, from the snapshot taken
/// when it opened: an abandoned dream leaves memory as it found it, except
/// files someone else changed after the dream wrote them, which are kept
/// (memory::restore_own). Returns one sentence per file.
pub(crate) fn restore_memory(ctx: &Ctx, d: &Dream) -> anyhow::Result<Vec<String>> {
    let data_dir = ctx.data_dir();
    let mut out = Vec::new();
    for i in ctx.store()?.dream_items(d.id)? {
        if i.kind != gather::KIND_MEMORY {
            continue;
        }
        let dir = Path::new(&i.key);
        let snap = snapshot_dir_for(&data_dir, &d.id.to_string(), dir);
        if !snap.join("MANIFEST").exists() || !dir.is_dir() {
            continue;
        }
        let r = memory::restore_own(dir, &snap)
            .with_context(|| format!("restoring {} from dream #{}'s snapshot", i.key, d.id))?;
        for f in r.put_back {
            out.push(format!(
                "Put back {}/{f} as dream #{} found it.",
                i.key, d.id
            ));
        }
        for f in r.kept {
            out.push(format!(
                "Kept {}/{f}: someone changed it after dream #{} wrote it.",
                i.key, d.id
            ));
        }
    }
    Ok(out)
}

/// Records memory dir `dir` in dream d at its fingerprint now, taking the
/// dream's snapshot of it first if it has none: `memory put` and `remove`
/// call it before they write (the snapshot) and after (the fingerprint), so
/// commit guards every dir the dream wrote and the next gather doesn't take
/// the dream's own write for news.
pub(crate) fn record_memory(ctx: &Ctx, d: &Dream, dir: &Path) -> anyhow::Result<()> {
    let snap = snapshot_dir_for(&ctx.data_dir(), &d.id.to_string(), dir);
    if !snap.join("MANIFEST").exists() {
        memory::take_snapshot(dir, &snap)
            .with_context(|| format!("taking a snapshot of {}", dir.display()))?;
    }
    let Some((files, fingerprint)) = gather::memory_fingerprint(dir) else {
        return Ok(());
    };
    let key = dir.to_string_lossy().into_owned();
    ctx.store()?.set_dream_item(
        d.id,
        &DreamItem {
            kind: gather::KIND_MEMORY.to_string(),
            read: key.clone(),
            key,
            fingerprint,
            summary: format!("memory ({files} file{})", if files == 1 { "" } else { "s" }),
        },
    )
}

// `agent dream abandon`

pub const ABANDON: Doc = Doc {
    use_line: "abandon [\"why\"]",
    short: "Give up your dream: its items wait for the next one",
    long: r#"Abandon closes the dream you dream without reviewing anything: its items
wait for the next dream, and every memory directory it wrote is put back as
it found it, from the snapshot taken before its first write. The reason, if
given, goes in its diary. Only a dream's own agent runs it; agent dream run
does the same for a dream whose agent is gone."#,
    example: r#"  agent dream abandon "the transcripts were too large to read in one pass""#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AbandonArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn abandon_def() -> Def {
    leaf!(ABANDON, AbandonArgs, run_abandon)
}

pub fn run_abandon(ctx: &Ctx, args: &AbandonArgs) -> anyhow::Result<()> {
    let d = own_open_dream(ctx, "abandon")?;
    let why = args.args.first().map(|s| s.trim()).unwrap_or_default();
    let why = if why.is_empty() {
        "abandoned".to_string()
    } else {
        format!("abandoned: {why}")
    };
    let put_back = restore_memory(ctx, &d)?;
    ctx.store()?.abandon_dream(d.id, &why)?;
    for f in &put_back {
        ctx.write_out(&format!("{f}\n"))?;
    }
    ctx.write_out(&format!(
        "Abandoned dream #{}: its items wait for the next dream, and memory is as it found it.\n",
        d.id
    ))
}
