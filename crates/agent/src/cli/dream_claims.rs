//! `agent dream claims`: deterministic check of what docs and memory claim
//! against live host state (departed agents, superseded build/bundle ids,
//! retired names, missing systemd user units, and missing backticked absolute
//! or `~/` paths). Report-only and bounded by timeouts.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
// The bounded subprocess helpers below run `systemctl`, which only the Linux
// unit check calls.
#[cfg(target_os = "linux")]
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use agent_base::gostd::filepath;
use agent_dream::claims::{
    DocText, Leads, PathLead, RemoteCues, RenameRule, RetiredLead, UnitLead, count_retired_in_docs,
    default_remote_cues, default_renames, extract_build_ids, extract_local_abs_and_home_paths,
    extract_unit_names, find_departed_agent_mentions, format, is_append_only_record_for_doc,
    match_build_leads, parse_git_grep_builds, parse_git_grep_retired, unit_exists,
};
use agent_dream::gather::{self, Item, KIND_DOC, KIND_HANDOFF, KIND_MEMORY};
use agent_fleet::handoff::STATE_KEY_HANDOFF;
use anyhow::Context as _;

use super::command::{ArgRule, Def, Doc};
use super::dream::{docs_of, machine_memory_dir, read_roots, read_scope};
use super::dream_state::{Git, GitOut};
use super::root::Ctx;

/// Host state key holding the rename map: JSON array of
/// `{"from","to","keep":[path substrings left alone]}`.
pub const HOST_KEY_RENAMES: &str = "dream.renames";

/// Host state key holding other-host phrase cues for the path check: JSON
/// object `{"lines":[...],"headings":[...],"files":[...]}`.
pub const HOST_KEY_REMOTE_CUES: &str = "dream.remote_cues";

/// Overall wall-clock budget for the claims check.
pub const CLAIMS_BUDGET: Duration = Duration::from_secs(30);
/// Per-call timeout for `git` and `systemctl`.
pub const CMD_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum bytes buffered per stream from a subprocess.
#[cfg(target_os = "linux")]
const MAX_CMD_BYTES: usize = 2 * 1024 * 1024;
/// Maximum bytes read from any single doc or memory file.
const MAX_FILE_BYTES: u64 = 512 * 1024;
/// Maximum distinct build prefixes queried per repo in one `git grep`.
const MAX_PREFIXES_PER_REPO: usize = 40;
/// Maximum concurrent worker threads for per-repo git greps.
const MAX_REPO_WORKERS: usize = 6;

/// `agent dream claims`
pub const DOC: Doc = Doc {
    use_line: "claims",
    short: "Check what docs and memory claim against live state (report-only leads)",
    long: r#"Claims checks docs and memory against this host's live state, read-only
and bounded by timeouts (about 30s overall), and prints leads to verify:

  agents   known-but-not-live agent names named in docs or memory, listed
           with the live agents working in the same project
  builds   build and bundle ids (<prefix>-<N> or <prefix>-<N>-<hex>) that
           non-doc files at repo HEAD have moved past
  retired  mentions of retired names (host state dream.renames; defaults to
           gomuxai -> rmuxai) across scoped repos and memory dirs
  units    systemd user unit names not in list-unit-files (skipped with a
           note where systemctl isn't available)
  paths    backticked absolute and ~/ paths that do not exist on disk

Nothing is fetched over the network and nothing is modified. With no
--project, claims covers the whole dream scope (agent dream scope list)."#,
    example: r#"  agent dream claims
  agent dream claims --project ~/src/app
  agent dream claims --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ClaimsArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Check only this directory (defaults to the dream scope)"
    )]
    pub project: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, ClaimsArgs, run_claims)
}

fn run_claims(ctx: &Ctx, args: &ClaimsArgs) -> anyhow::Result<()> {
    let (projects, include_global) = if args.project.is_empty() {
        (read_scope(ctx)?, true)
    } else {
        let dir = clean_dir(&args.project)?;
        super::dream_state::check_dream_project_scope(ctx, &dir)?;
        if !Path::new(&dir).is_dir() {
            anyhow::bail!("{dir} isn't a directory");
        }
        (vec![dir], false)
    };
    let items = collect_standalone_items(ctx, &projects, include_global);
    let leads = check(ctx, &items, &projects);
    if args.json {
        let out = serde_json::to_string_pretty(&leads)?;
        return ctx.write_out(&format!("{out}\n"));
    }
    let rendered = format(&leads);
    ctx.write_out(rendered.trim_start_matches('\n'))
}

fn clean_dir(dir: &str) -> anyhow::Result<String> {
    let expanded = if let Some(rest) = dir.strip_prefix("~/") {
        let home = super::root::getenv("HOME");
        if home.is_empty() {
            dir.to_string()
        } else {
            format!("{home}/{rest}")
        }
    } else if dir == "~" {
        let home = super::root::getenv("HOME");
        if home.is_empty() {
            dir.to_string()
        } else {
            home
        }
    } else {
        dir.to_string()
    };
    let abs = std::path::absolute(&expanded).with_context(|| format!("making {dir} absolute"))?;
    Ok(filepath::clean(&abs.to_string_lossy()))
}

/// Collects the doc, handoff, and memory items for standalone `agent dream claims`,
/// matching gather's item kinds and paths without mutating host state.
pub(crate) fn collect_standalone_items(
    ctx: &Ctx,
    projects: &[String],
    include_global: bool,
) -> Vec<Item> {
    let mut items = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    let mut push = |kind: &str, key: String, summary: String| {
        if seen.insert((kind.to_string(), key.clone())) {
            items.push(Item {
                kind: kind.to_string(),
                key: key.clone(),
                fingerprint: String::new(),
                summary,
                read: key,
                new: true,
            });
        }
    };

    // 1. Agent-facing docs of each project (same discovery as gather).
    for dir in projects {
        for p in docs_of(Path::new(dir)) {
            let path = p.to_string_lossy().into_owned();
            push(KIND_DOC, path, format!("agent-facing doc of {dir}"));
        }
    }

    // 2. Project memory dirs (plus root memory dirs and machine memory for whole scope).
    let claude_projects = agent_dream::start_here::projects_dir(
        ctx.cfg().claude_projects_dir.as_deref(),
        &super::root::getenv("CLAUDE_CONFIG_DIR"),
        &super::root::getenv("HOME"),
    );
    let roots = if include_global {
        read_roots(ctx).unwrap_or_default()
    } else {
        Vec::new()
    };
    if let Some(cp) = &claude_projects {
        for dir in projects.iter().chain(roots.iter()) {
            let mem = Path::new(cp)
                .join(agent_dream::start_here::project_folder(dir))
                .join("memory");
            if mem.is_dir() {
                push(
                    KIND_MEMORY,
                    mem.to_string_lossy().into_owned(),
                    format!("memory of {dir}"),
                );
            }
        }
    }
    if include_global {
        let machine_mem = machine_memory_dir(ctx);
        if machine_mem.is_dir() {
            push(
                KIND_MEMORY,
                machine_mem.to_string_lossy().into_owned(),
                "the machine memory".to_string(),
            );
        }
    }

    // 3. Handoff docs recorded in live agents' state keys, when in scope.
    if let Ok(store) = ctx.store()
        && let Ok(agents) = store.list_agents()
    {
        for a in agents {
            let Ok(Some(e)) = store.get_state(&a.name, STATE_KEY_HANDOFF) else {
                continue;
            };
            if e.value.is_empty() || !Path::new(&e.value).is_file() {
                continue;
            }
            let ours = gather::in_scope(&e.value, projects)
                || gather::in_scope(&a.cwd, projects)
                || roots
                    .iter()
                    .any(|r| r.trim_end_matches('/') == a.cwd.trim_end_matches('/'));
            if ours {
                push(
                    KIND_HANDOFF,
                    e.value,
                    format!("handoff doc of agent {}", a.name),
                );
            }
        }
    }

    items
}

/// Configurable inputs for `check_with` so tests never touch the live machine's
/// `$HOME`, `systemctl`, `termd`, or live repos.
#[derive(Clone, Debug)]
pub(crate) struct ClaimsOpts {
    pub home_dir: Option<PathBuf>,
    pub this_host: Option<String>,
    pub other_hosts: Option<Vec<String>>,
    pub installed_units: Option<BTreeSet<String>>,
    pub check_units: bool,
    pub check_workgroups: bool,
    pub renames: Option<Vec<RenameRule>>,
    pub remote_cues: Option<RemoteCues>,
    pub total_budget: Duration,
    pub cmd_timeout: Duration,
}

impl Default for ClaimsOpts {
    fn default() -> Self {
        ClaimsOpts {
            home_dir: None,
            this_host: None,
            other_hosts: None,
            installed_units: None,
            check_units: true,
            check_workgroups: true,
            renames: None,
            remote_cues: None,
            total_budget: CLAIMS_BUDGET,
            cmd_timeout: CMD_TIMEOUT,
        }
    }
}

/// Deterministic claim check over a dream's items (`memory`, `doc`, `handoff`)
/// and scoped `projects`. Report-only and bounded by timeouts.
pub(crate) fn check(ctx: &Ctx, items: &[Item], projects: &[String]) -> Leads {
    check_with(ctx, items, projects, &ClaimsOpts::default())
}

/// Claim check with explicit test/override hooks.
pub(crate) fn check_with(
    ctx: &Ctx,
    items: &[Item],
    projects: &[String],
    opts: &ClaimsOpts,
) -> Leads {
    let deadline = Instant::now() + opts.total_budget;
    let mut leads = Leads::default();

    let home_dir = opts.home_dir.clone().or_else(|| {
        let h = agent_dream::secrets::home();
        (!h.is_empty()).then(|| PathBuf::from(h))
    });
    let home_str = home_dir
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();

    let (docs, memory_dirs) =
        load_docs(ctx, items, projects, &home_str, opts.cmd_timeout, deadline);

    // 1. Departed agent names.
    let (departed, live_agents) =
        collect_agent_roster(ctx, opts.check_workgroups, opts.cmd_timeout, deadline);
    if !departed.is_empty() && !docs.is_empty() {
        let live_by_project = map_live_by_project(projects, &live_agents);
        let all_live: Vec<String> = {
            let mut v: Vec<String> = live_agents.iter().map(|a| a.name.clone()).collect();
            v.sort();
            v.dedup();
            v
        };
        for doc in &docs {
            let live_here = match &doc.project {
                Some(p) => live_by_project.get(p).map(Vec::as_slice).unwrap_or(&[]),
                None => all_live.as_slice(),
            };
            leads
                .agents
                .extend(find_departed_agent_mentions(doc, &departed, live_here));
        }
        leads.agents.sort_by(|a, b| {
            (!b.live_in_project.is_empty())
                .cmp(&(!a.live_in_project.is_empty()))
                .then_with(|| b.mentions.cmp(&a.mentions))
                .then_with(|| a.path.cmp(&b.path))
                .then_with(|| a.line.cmp(&b.line))
                .then_with(|| a.agent.cmp(&b.agent))
        });
    }

    // 2. Build and bundle ids vs non-doc files at repo HEAD.
    let (builds, build_notes) = check_builds(&docs, opts.cmd_timeout, deadline);
    leads.builds = builds;
    leads.notes.extend(build_notes);

    // 3. Retired names across scoped repos and memory dirs.
    let (renames, rename_notes) = load_renames(ctx, opts.renames.as_deref());
    leads.notes.extend(rename_notes);
    if !renames.is_empty() {
        let (retired, retired_notes) = check_retired(
            projects,
            &memory_dirs,
            &docs,
            &renames,
            opts.cmd_timeout,
            deadline,
        );
        leads.retired = retired;
        leads.notes.extend(retired_notes);
    }

    // 4a. Systemd user unit names.
    let (known_units, unit_notes) = resolve_known_units(
        opts.installed_units.as_ref(),
        opts.check_units,
        opts.cmd_timeout,
        deadline,
    );
    leads.notes.extend(unit_notes);
    if let Some(known) = known_units {
        for doc in &docs {
            if is_append_only_record_for_doc(doc) {
                continue;
            }
            for (line, unit) in extract_unit_names(&doc.text) {
                if !unit_exists(&unit, &known) {
                    leads.units.push(UnitLead {
                        path: doc.path.clone(),
                        line,
                        unit,
                        project: doc.project.clone(),
                    });
                }
            }
        }
        leads.units.sort_by(|a, b| {
            a.path
                .cmp(&b.path)
                .then_with(|| a.line.cmp(&b.line))
                .then_with(|| a.unit.cmp(&b.unit))
        });
    }

    // 4b. Backticked absolute and `~/` paths on disk (skipping other-host lines/files
    //     and mount/runtime roots, bounded by the overall survey deadline).
    let (remote_cues, cue_notes) = load_remote_cues(ctx, opts.remote_cues.as_ref());
    leads.notes.extend(cue_notes);
    let this_host = opts
        .this_host
        .clone()
        .unwrap_or_else(|| ctx.cfg().host.clone());
    let project_folders: HashSet<String> = projects
        .iter()
        .cloned()
        .chain(read_scope(ctx).unwrap_or_default())
        .filter_map(|p| {
            Path::new(&p)
                .file_name()
                .map(|n| n.to_string_lossy().to_ascii_lowercase())
        })
        .collect();
    let other_hosts: Vec<String> = opts
        .other_hosts
        .clone()
        .unwrap_or_else(|| super::remote::trusted_hosts(ctx))
        .into_iter()
        .filter(|h| !project_folders.contains(&h.trim().to_ascii_lowercase()))
        .collect();
    let mut path_budget_hit = false;
    'docs: for doc in &docs {
        // A cue that is the doc's own project's folder name (a device named
        // like the project built for it) doesn't mark that project's own
        // lines as another host's: they are where its stale paths are.
        let own = doc
            .project
            .as_deref()
            .and_then(|p| Path::new(p).file_name())
            .map(|n| n.to_string_lossy().to_ascii_lowercase())
            .unwrap_or_default();
        let not_own = |v: &Vec<String>| -> Vec<String> {
            v.iter()
                .filter(|c| own.is_empty() || c.trim().to_ascii_lowercase() != own)
                .cloned()
                .collect()
        };
        let cues = RemoteCues {
            lines: not_own(&remote_cues.lines),
            headings: not_own(&remote_cues.headings),
            files: not_own(&remote_cues.files),
        };
        if is_append_only_record_for_doc(doc) {
            continue;
        }
        let rel_doc_path = doc
            .memory_dir
            .as_deref()
            .filter(|_| doc.is_memory)
            .or(doc.project.as_deref())
            .and_then(|r| doc.path.strip_prefix(r.trim_end_matches('/')))
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or(&doc.path);
        for (line, claimed) in extract_local_abs_and_home_paths(
            rel_doc_path,
            &doc.text,
            &this_host,
            &other_hosts,
            &cues,
        ) {
            if Instant::now() >= deadline {
                path_budget_hit = true;
                break 'docs;
            }
            let Some(expanded) = expand_claimed_path(&claimed, home_dir.as_deref()) else {
                continue;
            };
            if !expanded.exists() {
                leads.paths.push(PathLead {
                    path: doc.path.clone(),
                    line,
                    claimed,
                    project: doc.project.clone(),
                });
            }
        }
    }
    if path_budget_hit {
        leads
            .notes
            .push("paths: skipped remaining path checks (budget exhausted)".into());
    }
    leads.paths.sort_by(|a, b| {
        a.path
            .cmp(&b.path)
            .then_with(|| a.line.cmp(&b.line))
            .then_with(|| a.claimed.cmp(&b.claimed))
    });

    leads.notes.sort();
    leads.notes.dedup();
    leads
}

// ---------------------------------------------------------------------------
// Input loading: docs, handoffs, memory files
// ---------------------------------------------------------------------------

fn load_docs(
    ctx: &Ctx,
    items: &[Item],
    projects: &[String],
    home: &str,
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Vec<DocText>, Vec<String>) {
    let mut known_dirs: Vec<String> = projects.to_vec();
    if let Ok(roots) = read_roots(ctx) {
        for r in roots {
            if !known_dirs.contains(&r) {
                known_dirs.push(r);
            }
        }
    }
    let project_canons: Vec<(String, PathBuf)> =
        projects.iter().map(|p| (p.clone(), canonical(p))).collect();

    let mut folder_to_project: HashMap<String, String> = HashMap::new();
    for dir in &known_dirs {
        folder_to_project.insert(agent_dream::start_here::project_folder(dir), dir.clone());
    }

    let agent_cwds: HashMap<String, String> = ctx
        .store()
        .ok()
        .and_then(|s| s.list_agents().ok())
        .map(|agents| agents.into_iter().map(|a| (a.name, a.cwd)).collect())
        .unwrap_or_default();

    let mut docs = Vec::new();
    let mut seen_files: HashSet<String> = HashSet::new();
    let mut memory_dirs: BTreeSet<String> = BTreeSet::new();

    for item in items {
        match item.kind.as_str() {
            KIND_DOC | KIND_HANDOFF => {
                let path = filepath::clean(&item.key);
                if !seen_files.insert(path.clone()) {
                    continue;
                }
                if agent_dream::secrets::refused(Path::new(&path), home).is_some() {
                    continue;
                }
                let Some(text) = read_bounded_file(Path::new(&path)) else {
                    continue;
                };
                let mut project = match_path_to_project(&path, &project_canons);
                if project.is_none()
                    && item.kind == KIND_HANDOFF
                    && let Some(agent_name) = item.summary.strip_prefix("handoff doc of agent ")
                    && let Some(cwd) = agent_cwds.get(agent_name.trim())
                {
                    project = match_path_to_project(cwd, &project_canons).or_else(|| {
                        main_checkout_timeout(cwd, cmd_timeout, deadline)
                            .and_then(|m| match_path_to_project(&m, &project_canons))
                    });
                }
                docs.push(DocText {
                    path,
                    project,
                    is_memory: false,
                    memory_dir: None,
                    text,
                });
            }
            KIND_MEMORY => {
                let mem_dir = filepath::clean(&item.key);
                let mem_path = Path::new(&mem_dir);
                if !mem_path.is_dir() {
                    continue;
                }
                memory_dirs.insert(mem_dir.clone());
                let project = mem_path
                    .parent()
                    .and_then(|p| p.file_name())
                    .map(|n| n.to_string_lossy().into_owned())
                    .and_then(|folder| folder_to_project.get(&folder).cloned())
                    .filter(|d| projects.contains(d));
                let Ok(rd) = std::fs::read_dir(mem_path) else {
                    continue;
                };
                let mut md_files: Vec<PathBuf> = rd
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| {
                        p.is_file()
                            && p.extension()
                                .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
                    })
                    .collect();
                md_files.sort();
                for file in md_files {
                    let fpath = filepath::clean(&file.to_string_lossy());
                    if !seen_files.insert(fpath.clone()) {
                        continue;
                    }
                    if agent_dream::secrets::refused(&file, home).is_some() {
                        continue;
                    }
                    let Some(text) = read_bounded_file(&file) else {
                        continue;
                    };
                    docs.push(DocText {
                        path: fpath,
                        project: project.clone(),
                        is_memory: true,
                        memory_dir: Some(mem_dir.clone()),
                        text,
                    });
                }
            }
            _ => {}
        }
    }

    docs.sort_by(|a, b| a.path.cmp(&b.path));
    (docs, memory_dirs.into_iter().collect())
}

fn match_path_to_project(path: &str, projects: &[(String, PathBuf)]) -> Option<String> {
    let target_canon = canonical(path);
    projects
        .iter()
        .filter(|(raw, canon)| {
            gather::in_scope(path, std::slice::from_ref(raw)) || target_canon.starts_with(canon)
        })
        .max_by_key(|(raw, _)| raw.len())
        .map(|(raw, _)| raw.clone())
}

fn read_bounded_file(path: &Path) -> Option<String> {
    let mut f = std::fs::File::open(path).ok()?;
    let mut buf = Vec::new();
    f.by_ref().take(MAX_FILE_BYTES).read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

// ---------------------------------------------------------------------------
// Check 1 I/O: live vs departed agent names
// ---------------------------------------------------------------------------

struct LiveAgent {
    name: String,
    cwd: String,
    main_checkout: Option<String>,
}

fn collect_agent_roster(
    ctx: &Ctx,
    check_workgroups: bool,
    cmd_timeout: Duration,
    deadline: Instant,
) -> (BTreeSet<String>, Vec<LiveAgent>) {
    let mut live_names: BTreeSet<String> = BTreeSet::new();
    let mut live_agents: Vec<LiveAgent> = Vec::new();
    let mut departed: BTreeSet<String> = BTreeSet::new();

    let Ok(store) = ctx.store() else {
        return (departed, live_agents);
    };
    let dream_agents = store.dream_agents().unwrap_or_default();

    if let Ok(tree) = store.read_tree(true) {
        let mut status_of: HashMap<&str, &str> = HashMap::new();
        for s in &tree.state {
            if s.key == "_status" {
                status_of.insert(s.agent_name.as_str(), s.value.as_str());
            }
        }
        for a in &tree.agents {
            if dream_agents.contains(&a.name) {
                continue;
            }
            let status = status_of.get(a.name.as_str()).copied().unwrap_or("");
            if status == "ended" {
                departed.insert(a.name.clone());
            } else {
                live_names.insert(a.name.clone());
                let main = if a.cwd.is_empty() || Instant::now() >= deadline {
                    None
                } else {
                    main_checkout_timeout(&a.cwd, cmd_timeout, deadline)
                };
                live_agents.push(LiveAgent {
                    name: a.name.clone(),
                    cwd: a.cwd.clone(),
                    main_checkout: main,
                });
            }
        }
        for r in &tree.ended {
            if !dream_agents.contains(&r.name) && !live_names.contains(&r.name) {
                departed.insert(r.name.clone());
            }
        }
    }

    if check_workgroups
        && Instant::now() < deadline
        && let Ok(wg) = super::sessions::workgroup_agents(ctx)
    {
        let pairs: Vec<(String, bool)> = wg.into_iter().map(|a| (a.name, a.live)).collect();
        merge_workgroup_roster(&mut live_names, &mut departed, &dream_agents, &pairs);
    }

    // A live agent that also has historical ended runs is live, not departed.
    for name in &live_names {
        departed.remove(name);
    }

    (departed, live_agents)
}

/// Folds workgroup records `(name, live)` into `live_names` and `departed`:
/// any name with a live workgroup record is treated as live and removed from
/// `departed`, even if another store or earlier run recorded it as ended.
pub(crate) fn merge_workgroup_roster(
    live_names: &mut BTreeSet<String>,
    departed: &mut BTreeSet<String>,
    dream_agents: &HashSet<String>,
    wg: &[(String, bool)],
) {
    for (name, live) in wg {
        if *live && !dream_agents.contains(name) {
            live_names.insert(name.clone());
        }
    }
    for (name, live) in wg {
        if !*live && !dream_agents.contains(name) && !live_names.contains(name) {
            departed.insert(name.clone());
        }
    }
    for name in live_names.iter() {
        departed.remove(name);
    }
}

fn map_live_by_project(
    projects: &[String],
    live_agents: &[LiveAgent],
) -> HashMap<String, Vec<String>> {
    let mut map: HashMap<String, Vec<String>> = HashMap::new();
    for p in projects {
        let p_canon = canonical(p);
        let mut names = Vec::new();
        for a in live_agents {
            if a.cwd.is_empty() {
                continue;
            }
            let in_proj = gather::in_scope(&a.cwd, std::slice::from_ref(p))
                || canonical(&a.cwd).starts_with(&p_canon)
                || a.main_checkout
                    .as_deref()
                    .is_some_and(|m| m == p || canonical(m) == p_canon);
            if in_proj {
                names.push(a.name.clone());
            }
        }
        names.sort();
        names.dedup();
        map.insert(p.clone(), names);
    }
    map
}

// ---------------------------------------------------------------------------
// Check 2 I/O: build and bundle ids vs git grep at HEAD
// ---------------------------------------------------------------------------

fn check_builds(
    docs: &[DocText],
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Vec<agent_dream::claims::BuildLead>, Vec<String>) {
    let mut by_repo: BTreeMap<String, Vec<&DocText>> = BTreeMap::new();
    for doc in docs {
        if is_append_only_record_for_doc(doc) {
            continue;
        }
        if let Some(repo) = &doc.project {
            by_repo.entry(repo.clone()).or_default().push(doc);
        }
    }
    let work: Vec<(String, Vec<&DocText>, Vec<String>)> = by_repo
        .into_iter()
        .filter_map(|(repo, rdocs)| {
            let mut prefixes: BTreeSet<String> = BTreeSet::new();
            for d in &rdocs {
                for line in d.text.lines() {
                    for id in extract_build_ids(line) {
                        prefixes.insert(id.prefix);
                    }
                }
            }
            if prefixes.is_empty() || !is_git_dir(&repo) {
                return None;
            }
            let plist: Vec<String> = prefixes.into_iter().take(MAX_PREFIXES_PER_REPO).collect();
            Some((repo, rdocs, plist))
        })
        .collect();

    if work.is_empty() {
        return (Vec::new(), Vec::new());
    }

    let next = AtomicUsize::new(0);
    let results: Mutex<Vec<agent_dream::claims::BuildLead>> = Mutex::new(Vec::new());
    let notes: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let workers = work.len().min(MAX_REPO_WORKERS);

    thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= work.len() {
                        break;
                    }
                    if Instant::now() >= deadline {
                        notes
                            .lock()
                            .unwrap()
                            .push(format!("builds: skipped {} (budget exhausted)", work[i].0));
                        continue;
                    }
                    let (repo, rdocs, prefixes) = &work[i];
                    let mut patterns: Vec<String> = Vec::with_capacity(prefixes.len());
                    for p in prefixes {
                        patterns.push(format!("{p}-[0-9]+"));
                    }
                    let mut args: Vec<&str> = Vec::with_capacity(6 + patterns.len() * 2);
                    args.extend(["-I", "-n", "-E"]);
                    for pat in &patterns {
                        args.push("-e");
                        args.push(pat.as_str());
                    }
                    args.extend(["HEAD", "--", ":(exclude)*.md"]);

                    let grep = match Git::open(repo, cmd_timeout, deadline) {
                        GitOut::Ok(git) => git_grep(&git, &args),
                        GitOut::Failed => GitGrepOut::Error,
                        GitOut::TimedOut => GitGrepOut::TimedOut,
                    };
                    match grep {
                        GitGrepOut::Matches(stdout) => {
                            let hits = parse_git_grep_builds(&stdout);
                            let found = match_build_leads(rdocs, repo, &hits);
                            if !found.is_empty() {
                                results.lock().unwrap().extend(found);
                            }
                        }
                        GitGrepOut::NoMatches => {}
                        GitGrepOut::TimedOut => {
                            notes
                                .lock()
                                .unwrap()
                                .push(format!("{repo}: git grep for build ids timed out"));
                        }
                        GitGrepOut::Error => {}
                    }
                }
            });
        }
    });

    let mut out = results.into_inner().unwrap();
    out.sort_by(|a, b| {
        let gap_a = a.repo_num.saturating_sub(a.claimed_num);
        let gap_b = b.repo_num.saturating_sub(b.claimed_num);
        gap_b
            .cmp(&gap_a)
            .then_with(|| a.path.cmp(&b.path))
            .then_with(|| a.line.cmp(&b.line))
            .then_with(|| a.prefix.cmp(&b.prefix))
    });
    let notes = notes.into_inner().unwrap();
    (out, notes)
}

// ---------------------------------------------------------------------------
// Check 3 I/O: retired names across scoped repos and memory dirs
// ---------------------------------------------------------------------------

fn load_remote_cues(ctx: &Ctx, override_cues: Option<&RemoteCues>) -> (RemoteCues, Vec<String>) {
    if let Some(cues) = override_cues {
        return (cues.clone(), Vec::new());
    }
    let mut notes = Vec::new();
    let Ok(store) = ctx.store() else {
        return (default_remote_cues(), notes);
    };
    match store.get_host_state(HOST_KEY_REMOTE_CUES) {
        Ok(Some(raw)) if !raw.trim().is_empty() => match serde_json::from_str::<RemoteCues>(&raw) {
            Ok(cues) => (cues, notes),
            // A bad value keeps the defaults, rather than turning every
            // cue off.
            Err(e) => {
                notes.push(format!(
                    "paths: bad host state {HOST_KEY_REMOTE_CUES} ({e}); using the defaults"
                ));
                (default_remote_cues(), notes)
            }
        },
        Ok(_) => (default_remote_cues(), notes),
        Err(e) => {
            notes.push(format!("paths: could not read {HOST_KEY_REMOTE_CUES}: {e}"));
            (default_remote_cues(), notes)
        }
    }
}

fn load_renames(
    ctx: &Ctx,
    override_rules: Option<&[RenameRule]>,
) -> (Vec<RenameRule>, Vec<String>) {
    if let Some(rules) = override_rules {
        return (
            rules
                .iter()
                .filter(|r| !r.from.trim().is_empty())
                .cloned()
                .collect(),
            Vec::new(),
        );
    }
    let mut notes = Vec::new();
    let Ok(store) = ctx.store() else {
        return (default_renames(), notes);
    };
    match store.get_host_state(HOST_KEY_RENAMES) {
        Ok(Some(raw)) if !raw.trim().is_empty() => {
            match serde_json::from_str::<Vec<RenameRule>>(&raw) {
                Ok(rules) => (
                    rules
                        .into_iter()
                        .filter(|r| !r.from.trim().is_empty())
                        .collect(),
                    notes,
                ),
                Err(e) => {
                    notes.push(format!("retired: bad host state {HOST_KEY_RENAMES}: {e}"));
                    (Vec::new(), notes)
                }
            }
        }
        Ok(_) => (default_renames(), notes),
        Err(e) => {
            notes.push(format!("retired: could not read {HOST_KEY_RENAMES}: {e}"));
            (default_renames(), notes)
        }
    }
}

fn check_retired(
    projects: &[String],
    memory_dirs: &[String],
    docs: &[DocText],
    rules: &[RenameRule],
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Vec<RetiredLead>, Vec<String>) {
    let git_repos = fold_worktrees_to_main(projects, cmd_timeout, deadline);
    let results: Mutex<Vec<RetiredLead>> = Mutex::new(Vec::new());
    let notes: Mutex<Vec<String>> = Mutex::new(Vec::new());

    // Scoped git repos in parallel.
    if !git_repos.is_empty() {
        let next = AtomicUsize::new(0);
        let workers = git_repos.len().min(MAX_REPO_WORKERS);
        thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= git_repos.len() {
                            break;
                        }
                        let repo = &git_repos[i];
                        if Instant::now() >= deadline {
                            notes
                                .lock()
                                .unwrap()
                                .push(format!("retired: skipped {repo} (budget exhausted)"));
                            continue;
                        }
                        let git = match Git::open(repo, cmd_timeout, deadline) {
                            GitOut::Ok(g) => g,
                            GitOut::Failed => continue,
                            GitOut::TimedOut => {
                                notes
                                    .lock()
                                    .unwrap()
                                    .push(format!("{repo}: git rev-parse timed out"));
                                continue;
                            }
                        };
                        for rule in rules {
                            if Instant::now() >= deadline {
                                notes.lock().unwrap().push(format!(
                                    "retired: skipped {repo} for {} (budget exhausted)",
                                    rule.from
                                ));
                                break;
                            }
                            let args = ["-I", "-n", "-i", "-w", "--", rule.from.as_str(), "HEAD"];
                            match git_grep(&git, &args) {
                                GitGrepOut::Matches(stdout) => {
                                    let (count, examples) = parse_git_grep_retired(&stdout, rule);
                                    if count > 0 {
                                        results.lock().unwrap().push(RetiredLead {
                                            target: repo.clone(),
                                            target_kind: "repo".to_string(),
                                            project: Some(repo.clone()),
                                            from: rule.from.clone(),
                                            to: rule.to.clone(),
                                            count,
                                            examples,
                                        });
                                    }
                                }
                                GitGrepOut::NoMatches | GitGrepOut::Error => {}
                                GitGrepOut::TimedOut => {
                                    notes.lock().unwrap().push(format!(
                                        "{repo}: git grep for {} timed out",
                                        rule.from
                                    ));
                                }
                            }
                        }
                    }
                });
            }
        });
    }

    let mut out = results.into_inner().unwrap();

    // Memory directories.
    for mem_dir in memory_dirs {
        let mem_docs: Vec<&DocText> = docs
            .iter()
            .filter(|d| d.memory_dir.as_deref() == Some(mem_dir.as_str()))
            .collect();
        if mem_docs.is_empty() {
            continue;
        }
        let project = mem_docs.iter().find_map(|d| d.project.clone());
        for rule in rules {
            let (count, examples) = count_retired_in_docs(&mem_docs, rule);
            if count > 0 {
                out.push(RetiredLead {
                    target: mem_dir.clone(),
                    target_kind: "memory".to_string(),
                    project: project.clone(),
                    from: rule.from.clone(),
                    to: rule.to.clone(),
                    count,
                    examples,
                });
            }
        }
    }

    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.target.cmp(&b.target))
            .then_with(|| a.from.cmp(&b.from))
    });
    (out, notes.into_inner().unwrap())
}

/// Deduplicates scoped git repos for rename counts by folding linked worktrees
/// (such as `rmuxai-wt-*`) into their main checkout when multiple projects are
/// checked. A single explicit `--project <worktree>` keeps its own checkout so
/// its HEAD is checked directly.
fn fold_worktrees_to_main(
    projects: &[String],
    cmd_timeout: Duration,
    deadline: Instant,
) -> Vec<String> {
    let git_dirs: Vec<&String> = projects.iter().filter(|p| is_git_dir(p)).collect();
    if git_dirs.len() <= 1 {
        return git_dirs.into_iter().cloned().collect();
    }
    let mut out = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();

    // Pass 1: main checkouts (`.git` is a directory) always win as the target path.
    for p in &git_dirs {
        if Path::new(p).join(".git").is_dir() && seen.insert(canonical(p)) {
            out.push((*p).clone());
        }
    }
    // Pass 2: linked worktrees (`.git` is a file) fold into their main checkout.
    for p in &git_dirs {
        if Path::new(p).join(".git").is_file() {
            if let Some(main) = main_checkout_timeout(p, cmd_timeout, deadline)
                && Path::new(&main).is_dir()
            {
                if seen.insert(canonical(&main)) {
                    out.push(main);
                }
            } else if seen.insert(canonical(p)) {
                out.push((*p).clone());
            }
        }
    }
    out.sort();
    out
}

// ---------------------------------------------------------------------------
// Check 4 I/O: systemd user unit files and path expansion
// ---------------------------------------------------------------------------

fn resolve_known_units(
    override_units: Option<&BTreeSet<String>>,
    check_units: bool,
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Option<BTreeSet<String>>, Vec<String>) {
    if let Some(set) = override_units {
        return (Some(set.clone()), Vec::new());
    }
    if !check_units {
        return (None, Vec::new());
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (cmd_timeout, deadline);
        (
            None,
            vec!["units: systemctl is unavailable on this platform".to_string()],
        )
    }

    #[cfg(target_os = "linux")]
    {
        let args = [
            "--user",
            "list-unit-files",
            "--plain",
            "--no-legend",
            "--no-pager",
        ];
        match run_cmd_timeout(
            "systemctl",
            &args,
            &[],
            remaining_for(cmd_timeout, deadline),
        ) {
            CmdOut::Done { status, stdout, .. } if status.success() => {
                let text = String::from_utf8_lossy(&stdout);
                let mut set = BTreeSet::new();
                for line in text.lines() {
                    if let Some(first) = line.split_whitespace().next()
                        && !first.is_empty()
                    {
                        set.insert(first.to_string());
                    }
                }
                (Some(set), Vec::new())
            }
            CmdOut::SpawnErr(e) if e.kind() == std::io::ErrorKind::NotFound => {
                (None, vec!["units: systemctl not found".into()])
            }
            CmdOut::SpawnErr(e) => (None, vec![format!("units: could not run systemctl ({e})")]),
            CmdOut::TimedOut => (
                None,
                vec!["units: systemctl --user list-unit-files timed out".into()],
            ),
            CmdOut::Done { status, stderr, .. } => {
                let err = String::from_utf8_lossy(&stderr);
                let first = err.lines().next().unwrap_or("").trim();
                let detail = if first.is_empty() {
                    format!("exit {:?}", status.code())
                } else {
                    first.to_string()
                };
                (
                    None,
                    vec![format!("units: systemctl --user unavailable ({detail})")],
                )
            }
        }
    }
}

fn expand_claimed_path(claimed: &str, home_dir: Option<&Path>) -> Option<PathBuf> {
    if let Some(rest) = claimed.strip_prefix("~/") {
        let home = home_dir?;
        return Some(home.join(rest));
    }
    // Public-repo documentation placeholder `/home/user/...` when the user's
    // actual home directory is something else and `/home/user` doesn't exist.
    if (claimed == "/home/user" || claimed.starts_with("/home/user/"))
        && home_dir.is_none_or(|h| h != Path::new("/home/user"))
        && !Path::new("/home/user").exists()
    {
        return None;
    }
    Some(PathBuf::from(claimed))
}

// ---------------------------------------------------------------------------
// Bounded subprocess and path helpers
// ---------------------------------------------------------------------------

// The subprocess helpers serve only the Linux `systemctl` unit check (on other
// platforms the unit check returns "unavailable" before running anything), so
// they are compiled on Linux alone.
#[cfg(target_os = "linux")]
enum CmdOut {
    Done {
        status: ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
    TimedOut,
    SpawnErr(std::io::Error),
}

#[cfg(target_os = "linux")]
fn drain_bounded<R: std::io::Read>(mut r: R, cap: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match r.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if out.len() < cap {
                    let take = n.min(cap - out.len());
                    out.extend_from_slice(&buf[..take]);
                }
            }
        }
    }
    out
}

#[cfg(target_os = "linux")]
fn run_cmd_timeout(
    program: &str,
    args: &[&str],
    envs: &[(&str, &str)],
    timeout: Duration,
) -> CmdOut {
    if timeout.is_zero() {
        return CmdOut::TimedOut;
    }
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return CmdOut::SpawnErr(e),
    };
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let out_thread = thread::spawn(move || {
        stdout_pipe
            .map(|p| drain_bounded(p, MAX_CMD_BYTES))
            .unwrap_or_default()
    });
    let err_thread = thread::spawn(move || {
        stderr_pipe
            .map(|p| drain_bounded(p, MAX_CMD_BYTES))
            .unwrap_or_default()
    });

    let deadline = Instant::now() + timeout;
    let mut sleep_ms = 5u64;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                let now = Instant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                let rem = deadline.saturating_duration_since(now);
                thread::sleep(rem.min(Duration::from_millis(sleep_ms)));
                sleep_ms = (sleep_ms * 2).min(25);
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };

    let stdout = out_thread.join().unwrap_or_default();
    let stderr = err_thread.join().unwrap_or_default();
    match status {
        Some(status) => CmdOut::Done {
            status,
            stdout,
            stderr,
        },
        None => CmdOut::TimedOut,
    }
}

fn remaining_for(per_call: Duration, deadline: Instant) -> Duration {
    per_call.min(deadline.saturating_duration_since(Instant::now()))
}

enum GitGrepOut {
    Matches(String),
    NoMatches,
    TimedOut,
    Error,
}

/// `git grep <grep_args>` in an opened repo (agent-source's grep, which
/// adds `--no-textconv`), within the budget.
fn git_grep(git: &Git, grep_args: &[&str]) -> GitGrepOut {
    match git.call(|s| s.grep_revision(grep_args)) {
        GitOut::Ok(Some(stdout)) => GitGrepOut::Matches(stdout),
        GitOut::Ok(None) => GitGrepOut::NoMatches,
        GitOut::TimedOut => GitGrepOut::TimedOut,
        GitOut::Failed => GitGrepOut::Error,
    }
}

fn main_checkout_timeout(dir: &str, per_call: Duration, deadline: Instant) -> Option<String> {
    let left = remaining_for(per_call, deadline);
    if !Path::new(dir).is_dir() || left.is_zero() {
        return None;
    }
    let main = agent_source::GitSource::main_checkout_of(Path::new(dir), left).ok()??;
    Some(filepath::clean(&main.to_string_lossy()))
}

fn is_git_dir(dir: &str) -> bool {
    let p = Path::new(dir);
    p.is_dir() && p.join(".git").exists()
}

fn canonical(p: &str) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(filepath::clean(p)))
}
