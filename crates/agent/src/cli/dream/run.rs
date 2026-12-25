//! `agent dream run`, dream startup, worker spawning, and confinement tool rules.

use std::path::{Path, PathBuf};

use agent_bus::Context;
use agent_dream::gather::{self, Gathered};
use agent_dream::memory;
use agent_service::SpawnOptions;
use agent_store::{
    DREAM_KIND_GLOBAL, DREAM_OPEN, Dream, DreamItem, DreamWorker, ROLE_CRITIC, ROLE_DREAMER,
    ROLE_GENERATOR, ROLE_SWEEPER, StateEntry, Time,
};
use anyhow::Context as _;
use jiff::Timestamp;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::dream_claims;
use crate::cli::dream_memory::snapshot_dir_for;
use crate::cli::dream_state;
use crate::cli::dream_steps;
use crate::cli::dream_wander;
use crate::cli::root::Ctx;
use crate::cli::transcript;

use super::digest::{
    format_brief, format_digest, format_machine, format_memory_checks, format_scope,
};
use super::gather::{Target, describe_counts, describe_plan, gather_host, target_arg};
use super::scope::{HOST_KEY_FLOOR, NO_SCOPE, read_floor, read_scope};
use super::sources::{claude_projects_dir, ensure_machine_memory, machine_memory_dir};
use super::verbs::restore_memory;
use super::{STATE_KEY_DREAM, dream_agent_name};

// `agent dream run`

pub const RUN: Doc = Doc {
    use_line: "run",
    short: "Start a dream: gather, record it, and spawn its agent",
    long: r#"Run starts a dream: a project dream over one directory of the dream scope,
or with --global the machine's. With nothing in the dream scope (agent
dream scope) it starts nothing and says so. The first run sets the floor,
7 days back: sessions last written before it are never taken.

A project dream covers the directory --project names, or else the scoped
directory with something new (or due: its last committed dream 7 days old)
whose last committed dream is oldest. The global dream reviews the project
dreams committed since the last global one, every scoped project's memory
and the machine memory (<data dir>/memory, created empty by the first
global dream), the host's friction, and the evidence pooled across the
scope. Only one dream is open at a time.

1. An open dream whose agent is gone (ended, or its record removed) is
   closed as abandoned, and the agents of dreams that have closed are
   cleaned up. If a dream's agent is still at work, run starts nothing. An
   open global dream takes its next step if one is due: its critic, if
   the synthesizer is done and no critic started; applying and
   committing, if both are done; abandoning, if either is gone, has sat
   idle without saying done for over 30 minutes, or has run for over 90.
2. It gathers (see agent dream gather). With nothing new, it records a
   quiet dream, starts no agent, and says so.
3. Otherwise it records the dream and its items, writes the digest
   (.rmuxai/dreams/<id>/digest.md: each item with its key, one line, and
   how to read it), saves each memory directory as it is (commit checks
   the dream's changes against it), and spawns a Claude agent dream-<id>
   with the dream's brief, its state key dream set to the id. The agent
   works in .rmuxai/dreams, whose workspace trust run answers. It may read
   Claude Code's projects (transcripts and memory), the scoped projects,
   the machine memory, the repos its commits are in and its handoff docs,
   edit files only in its dream's directory, read anything else with agent
   dream read (secrets redacted), and run git -C <repo> that reads (log,
   show, diff, status, ls-files, ls-tree, grep, rev-list, for-each-ref,
   shortlog, branch, worktree list, stash list, rev-parse, blame) in those
   repos, without a prompt. The global dream spawns its sweeper,
   dream-<id>-sweep, instead: agy's gemini-4-neon at high, a wide cheap
   read that files findings and leaves notes. Its agent dream done starts
   the synthesizer, dream-<id>-synth, on claude-opus-5-5 at effort xhigh
   or claude-fable-5-2, picked at random; the synthesizer's done starts
   the critic on another family, agy's gemini-4-neon at xhigh (high when
   the roster turns xhigh off; it edits nothing), and the critic's done
   applies what it approved (agent dream done).

--dry-run says what it would do and changes nothing."#,
    example: r#"  agent dream run --dry-run
  agent dream run
  agent dream run --project ~/src/app
  agent dream run --global"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RunArgs {
    #[arg(long = "dry-run", help = "Say what it would do, and change nothing")]
    pub dry_run: bool,
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Dream over this scope directory"
    )]
    pub project: String,
    #[arg(long = "global", help = "Dream the global dream")]
    pub global: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn run_def() -> Def {
    leaf!(RUN, RunArgs, run_run)
}

/// On-disk workspace paths for a single dream under `<data dir>/dreams/<id>`.
struct DreamPaths {
    base: PathBuf,
    dir: PathBuf,
}

impl DreamPaths {
    fn for_dream(ctx: &Ctx, dream_id: i64) -> Self {
        let base = Path::new(&ctx.data_dir()).join("dreams");
        let dir = base.join(dream_id.to_string());
        Self { base, dir }
    }

    fn digest(&self) -> PathBuf {
        self.dir.join("digest.md")
    }

    fn brief_for_role(&self, role: &str) -> PathBuf {
        self.dir.join(match role {
            ROLE_CRITIC => "brief-critic.md",
            ROLE_GENERATOR => "brief-synth.md",
            ROLE_SWEEPER => "brief-sweep.md",
            _ => "brief.md",
        })
    }
}

/// Whether an agent is gone: no record, or ended. Its status otherwise.
pub(crate) fn agent_alive(ctx: &Ctx, name: &str) -> anyhow::Result<Option<String>> {
    let svc = ctx.service()?;
    if ctx.store()?.get_agent(name)?.is_none() {
        return Ok(None);
    }
    match svc.status(name) {
        Ok(st) if st.as_str() == "ended" => Ok(None),
        Ok(st) => Ok(Some(st.as_str().to_string())),
        // A status that can't be read isn't proof it's gone.
        Err(_) => Ok(Some("unknown".to_string())),
    }
}

pub fn run_run(ctx: &Ctx, args: &RunArgs) -> anyhow::Result<()> {
    let store = ctx.store()?;
    if read_scope(ctx)?.is_empty() {
        ctx.write_out(NO_SCOPE)?;
        return ctx.write_out("No dream started.\n");
    }
    let want = target_arg(ctx, &args.project, args.global)?;
    let would = if args.dry_run {
        "Would close"
    } else {
        "Closed"
    };
    // The first run fixes the floor: nothing last written before it is ever
    // evidence, for this dream or a later one.
    if !args.dry_run && read_floor(ctx)?.is_none() {
        let floor = Timestamp::now() - gather::DUE_AFTER;
        store.set_host_state(
            HOST_KEY_FLOOR,
            &floor.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
        )?;
    }

    // Open dreams: abandon those whose agent is gone; leave one at work. A
    // staged (global) dream takes its next step if one is due.
    for d in store.open_dreams()? {
        if dream_steps::is_staged(&store.dream_workers(d.id)?) {
            let a = dream_steps::advance(ctx, &d, args.dry_run)?;
            ctx.write_out(&a.said)?;
            if a.open {
                return Ok(());
            }
            continue;
        }
        if let Some(status) = agent_alive(ctx, &d.agent)? {
            return ctx.write_out(&format!(
                "Dream #{} is still open: {} is {status}. Nothing started.\n",
                d.id, d.agent
            ));
        }
        if !args.dry_run {
            let put_back = restore_memory(ctx, &d)?;
            store.abandon_dream(d.id, &format!("abandoned: its agent {} is gone", d.agent))?;
            for f in put_back {
                ctx.write_out(&format!("{f}\n"))?;
            }
        }
        ctx.write_out(&format!(
            "{would} dream #{} as abandoned: its agent {} is gone.\n",
            d.id, d.agent
        ))?;
    }
    // The agents of closed dreams still recorded: every worker.
    for d in store.list_dreams(0)? {
        if d.status == DREAM_OPEN {
            continue;
        }
        let mut agents: Vec<String> = store
            .dream_workers(d.id)?
            .into_iter()
            .map(|w| w.agent)
            .collect();
        if !d.agent.is_empty() && !agents.contains(&d.agent) {
            agents.push(d.agent.clone());
        }
        for agent in agents {
            if store.get_agent(&agent)?.is_none() {
                continue;
            }
            if args.dry_run {
                ctx.write_out(&format!(
                    "Would clean up {agent} (dream #{} is {}).\n",
                    d.id, d.status
                ))?;
                continue;
            }
            match ctx.service()?.cleanup(&agent) {
                Ok(()) => ctx.write_out(&format!(
                    "Cleaned up {agent} (dream #{} is {}).\n",
                    d.id, d.status
                ))?,
                Err(e) => ctx.write_out(&format!("Couldn't clean up {agent}: {e:#}\n"))?,
            }
        }
    }

    // The first global dream opens over an empty machine memory, made
    // before gathering so the dream is given it as it is.
    if !args.dry_run && want == Some(Target::Global) {
        ensure_machine_memory(ctx)?;
    }
    let plan = gather_host(ctx, want)?;
    let g = &plan.g;
    let host = ctx.cfg().host.clone();
    if g.quiet {
        let over = if plan.quiet.is_empty() {
            format!(" {}", plan.target.over())
        } else {
            String::new()
        };
        if args.dry_run {
            return ctx.write_out(&format!(
                "Would record a quiet dream{over}: {}. No agent would start.\n",
                g.reason
            ));
        }
        let d = store.record_quiet_dream(&host, &plan.target.of(), &g.reason)?;
        return ctx.write_out(&format!(
            "Dream #{} is quiet{over}: {}. No agent started.\n",
            d.id, g.reason
        ));
    }
    if args.dry_run {
        let mut out = String::from("Would start a dream: ");
        out += &describe_plan(&plan);
        return ctx.write_out(&out);
    }

    let items: Vec<DreamItem> = g
        .items
        .iter()
        .map(|i| DreamItem {
            kind: i.kind.clone(),
            key: i.key.clone(),
            fingerprint: i.fingerprint.clone(),
            summary: i.summary.clone(),
            read: i.read.clone(),
        })
        .collect();
    // The global dream is staged: a sweeper first (a wide, cheap read), then
    // a generator, then its critic, each when the one before is done. A
    // project dream is one dreamer.
    let d = if plan.target == Target::Global {
        store.open_dream_with(&host, &plan.target.of(), &items, |id| {
            dream_steps::sweeper_worker(id)
        })?
    } else {
        store.open_dream_of_kind(&host, &plan.target.of(), &items, dream_agent_name)?
    };
    match start_dream(ctx, &d, g) {
        Ok(digest) => {
            let who = match store.dream_worker(d.id, &d.agent)? {
                Some(w) if w.role == ROLE_GENERATOR => {
                    format!("its synthesizer {}", describe_worker(&w))
                }
                Some(w) if w.role == ROLE_SWEEPER => {
                    format!("its sweeper {}", describe_worker(&w))
                }
                _ => format!("agent {}", d.agent),
            };
            ctx.write_out(&format!(
                "Started dream #{} {} with {}: {who} (its digest is {digest}).\n",
                d.id,
                plan.target.over(),
                describe_counts(g),
            ))
        }
        Err(e) => {
            let _ = store.abandon_dream(d.id, &format!("abandoned: couldn't start: {e:#}"));
            Err(e.context(format!("starting dream #{} (abandoned)", d.id)))
        }
    }
}

/// Writes dream d's digest and brief, and spawns its agent. Returns the
/// digest's path.
fn start_dream(ctx: &Ctx, d: &Dream, g: &Gathered) -> anyhow::Result<String> {
    let paths = DreamPaths::for_dream(ctx, d.id);
    std::fs::create_dir_all(&paths.dir)
        .map_err(|e| anyhow::anyhow!("creating {}: {e}", paths.dir.display()))?;
    let digest = paths.digest();
    let digest_s = digest.to_string_lossy().into_owned();
    let mut text = format_digest(d, g);
    // A project dream checks memory against its own project; the global
    // dream against every one.
    let projects = if d.kind == DREAM_KIND_GLOBAL || d.project.is_empty() {
        read_scope(ctx)?
    } else {
        vec![d.project.clone()]
    };
    // The system as it is now, surveyed before the dream starts: its
    // projects' repos (and, for the global dream, the host's scratch,
    // installs and units). Leads that only add: nothing here narrows what
    // the dream may read.
    let mut state = dream_state::survey(ctx, &projects);
    if d.kind != DREAM_KIND_GLOBAL && !d.project.is_empty() {
        // A project dream's own slice: its scratch and installs; the
        // host's units are the global dream's.
        state
            .scratch
            .retain(|s| s.project.as_deref() == Some(d.project.as_str()));
        state
            .installed
            .retain(|i| i.repo.as_deref() == Some(d.project.as_str()));
        state.units = Default::default();
    }
    text.push_str(&agent_dream::state::format(&state));
    // What docs and memory claim that live state contradicts: leads only.
    // Seeded by the dream, so each shows a different cut of a long list.
    text.push_str(&agent_dream::claims::format_with_seed(
        &dream_claims::check(ctx, &g.items, &projects),
        d.id as u64,
    ));
    text.push_str(&dream_wander::format(ctx, d, g, &projects));
    text.push_str(&format_scope(&projects));
    if d.kind == DREAM_KIND_GLOBAL {
        text.push_str(&format_machine(&machine_memory_dir(ctx).to_string_lossy()));
    }
    text.push_str(&format_memory_checks(g, &projects));
    std::fs::write(&digest, text).map_err(|e| anyhow::anyhow!("writing {digest_s}: {e}"))?;

    // Each memory dir as the dream found it: commit guards against it.
    let data_dir = ctx.data_dir();
    for i in g.items.iter().filter(|i| i.kind == gather::KIND_MEMORY) {
        let mem = Path::new(&i.key);
        let snap = snapshot_dir_for(&data_dir, &d.id.to_string(), mem);
        memory::take_snapshot(mem, &snap)
            .with_context(|| format!("taking a snapshot of {}", i.key))?;
    }

    let w = ctx
        .store()?
        .dream_worker(d.id, &d.agent)?
        .with_context(|| format!("dream #{} has no worker {}", d.id, d.agent))?;
    spawn_worker(ctx, d, &w, &ctx.caller_agent())?;
    Ok(digest_s)
}

/// Writes worker w's brief and spawns it for dream d (whose digest is
/// written): a Claude agent in `.rmuxai/dreams`, confined, on w's model
/// and effort, its state keys naming the dream and what it may read.
/// `spawned_by` is the dream's starter, whichever worker's step spawns it.
pub(crate) fn spawn_worker(
    ctx: &Ctx,
    d: &Dream,
    w: &DreamWorker,
    spawned_by: &str,
) -> anyhow::Result<()> {
    let paths = DreamPaths::for_dream(ctx, d.id);
    let digest = paths.digest().to_string_lossy().into_owned();
    let brief = paths.brief_for_role(w.role.as_str());
    let brief_s = brief.to_string_lossy().into_owned();
    std::fs::write(&brief, format_brief(d, w, &digest))
        .map_err(|e| anyhow::anyhow!("writing {brief_s}: {e}"))?;

    let items = ctx.store()?.dream_items(d.id)?;
    // A critic and a sweeper only read: they edit no drafts.
    let edit = w.role != ROLE_CRITIC && w.role != ROLE_SWEEPER;
    let (allow_tools, deny_tools) = dream_tool_rules(ctx, &paths.dir, &items, edit);
    let read_roots = rule_paths(&allow_tools);
    let opts = SpawnOptions {
        name: w.agent.clone(),
        backend: dream_steps::backend_for(&w.model).to_string(),
        task_file: brief_s,
        trust_workspace: true,
        spawned_by: spawned_by.to_string(),
        cwd: paths.base.to_string_lossy().into_owned(),
        model: w.model.clone(),
        effort: w.effort.clone(),
        allow_tools,
        deny_tools,
        // Nobody watches a dream: what its rules and the hook don't
        // allow is refused, not judged by the person's own mode (auto
        // mode let dream #8 run a plain friction accept).
        permission_mode: "dontAsk".to_string(),
        // Reading only, of the general commands: no send, no friction add.
        agent_commands: Some(agent_service::DREAM_READ_COMMANDS.to_vec()),
        confined: true,
        // What a dream agent on a hook-decided backend (agy) may read: the
        // paths its Read and Edit rules name (confine.rs). Spawn writes them
        // before the CLI starts: agy's first call reads the brief, and dream
        // #10's critic was refused it when they were written after.
        state: vec![
            (
                agent_service::STATE_KEY_DREAM_READ.to_string(),
                serde_json::to_string(&read_roots)?,
            ),
            (STATE_KEY_DREAM.to_string(), d.id.to_string()),
        ],
        ..Default::default()
    };
    match &ctx.dream_spawns {
        Some(rec) => {
            ctx.store()?.create_agent(&agent_store::Agent {
                name: w.agent.clone(),
                session_name: format!("rpc-cli-{}", w.agent),
                backend: "shell".into(),
                spawned_by: spawned_by.to_string(),
                namespace: ctx.cfg().termd_namespace.clone(),
                created_at: Time::now(),
                ..Default::default()
            })?;
            for (k, v) in &opts.state {
                ctx.store()?.set_state(&StateEntry {
                    agent_name: w.agent.clone(),
                    key: k.clone(),
                    value: v.clone(),
                    updated_at: Time::now(),
                })?;
            }
            rec.lock().unwrap_or_else(|e| e.into_inner()).push(opts);
        }
        None => {
            ctx.service()?.spawn(&Context::background(), opts)?;
        }
    }
    if w.role != ROLE_DREAMER {
        ctx.store()?.append_dream_diary(
            d.id,
            &format!("{} started {}", stamp_now(), describe_worker(w)),
        )?;
    }
    Ok(())
}

/// The time now, as diary lines start.
pub(crate) fn stamp_now() -> String {
    Time::now().utc().format_rfc3339()
}

/// A worker in a few words: its name, role, model and effort.
pub(crate) fn describe_worker(w: &DreamWorker) -> String {
    let model = if w.model.is_empty() {
        "its default model".to_string()
    } else {
        w.model.clone()
    };
    let effort = if w.effort.is_empty() {
        String::new()
    } else {
        format!(" at effort {}", w.effort)
    };
    let lens = if w.lens.is_empty() {
        String::new()
    } else {
        format!(", lens {}", w.lens)
    };
    format!("{} ({}, {model}{effort}{lens})", w.agent, w.role)
}

/// Claude's rule for a path and everything under it ("//" is the root).
/// The paths a dream's Read and Edit rules name (`Read(//srv/app/**)` is
/// /srv/app), for a backend whose hook checks each read itself.
pub(crate) fn rule_paths(rules: &[String]) -> Vec<String> {
    let mut out: Vec<String> = rules
        .iter()
        .filter_map(|r| {
            let inner = r
                .strip_prefix("Read(")
                .or_else(|| r.strip_prefix("Edit("))?;
            let inner = inner.strip_suffix(')')?;
            let inner = inner.strip_suffix("/**").unwrap_or(inner);
            // read_rule writes an absolute path as //path.
            Some(inner.strip_prefix('/').unwrap_or(inner).to_string())
        })
        .filter(|p| p.starts_with('/'))
        .collect();
    out.sort();
    out.dedup();
    out
}

fn read_rule(tool: &str, path: &str, tree: bool) -> String {
    let path = path.trim_end_matches('/');
    if tree {
        format!("{tool}(/{path}/**)")
    } else {
        format!("{tool}(/{path})")
    }
}

/// The dream agent's launch rules. It reads without a prompt: Claude Code's
/// projects dirs (transcripts and memory), the repos its commits are in, and
/// its handoff docs. It edits only its own dream directory (drafts for
/// `memory put --from`); notebooks are refused. Bash beyond the agent verbs
/// goes through the PreToolUse hook (`git -C <repo>` that reads).
fn dream_tool_rules(
    ctx: &Ctx,
    dream_dir: &Path,
    items: &[DreamItem],
    edit: bool,
) -> (Vec<String>, Vec<String>) {
    let mut allow: Vec<String> = Vec::new();
    for dir in transcript::session_dirs(ctx) {
        if dir.harness == agent_discovery::HARNESS_CLAUDE && !dir.path.is_empty() {
            allow.push(read_rule("Read", &dir.path, true));
        }
    }
    for i in items {
        match i.kind.as_str() {
            gather::KIND_COMMIT => {
                if let Some((repo, _)) = i.key.rsplit_once('@') {
                    allow.push(read_rule("Read", repo, true));
                }
            }
            // A handoff doc can be anywhere an agent's state key names:
            // never a secret store (agent dream read refuses it too).
            // A doc lies in its project; a handoff only when it is in scope
            // gets a Read rule: one kept anywhere else is read with agent
            // dream read, redacted (its item's read line says so). Never a
            // secret store either way.
            gather::KIND_HANDOFF | gather::KIND_DOC
                if (i.kind == gather::KIND_DOC
                    || gather::in_scope(&i.key, &read_scope(ctx).unwrap_or_default()))
                    && agent_dream::secrets::refused(
                        Path::new(&i.key),
                        &agent_dream::secrets::home(),
                    )
                    .is_none() =>
            {
                allow.push(read_rule("Read", &i.key, false))
            }
            _ => {}
        }
    }
    // The scoped projects themselves, so a dream can check what memory says
    // against the repo as it is now, even with no new commits.
    for dir in read_scope(ctx).unwrap_or_default() {
        allow.push(read_rule("Read", &dir, true));
    }
    // The machine memory: the global dream keeps it, and a project dream
    // reads it to leave what is machine-wide there.
    allow.push(read_rule(
        "Read",
        &machine_memory_dir(ctx).to_string_lossy(),
        true,
    ));
    if edit {
        allow.push(read_rule("Edit", &dream_dir.to_string_lossy(), true));
    } else {
        // A worker that edits nothing still reads its dream's directory
        // (the digest, the generator's drafts).
        allow.push(read_rule("Read", &dream_dir.to_string_lossy(), true));
    }
    allow.sort();
    allow.dedup();
    // Nobody approves anything in a dream (dontAsk), so these are refused
    // anyway; saying so keeps a person's own allow rules from reaching them.
    let mut deny: Vec<String> = ["NotebookEdit", "WebFetch", "WebSearch", "Agent", "Task"]
        .iter()
        .map(|t| t.to_string())
        .collect();
    // What a dream never reads with its Read tool, inside what it may:
    // secret stores and key files, and raw transcripts (agent logs reads
    // those, redacted). A deny rule wins over an allow.
    deny.extend(agent_dream::secrets::deny_rules(
        &agent_dream::secrets::home(),
        &claude_projects_dir(ctx).unwrap_or_default(),
    ));
    (allow, deny)
}
