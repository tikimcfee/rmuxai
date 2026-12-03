//! `agent dream state`: deterministic current-state survey of this host
//! (scoped git repos, `/var/tmp` scratch owned by this user, installed binaries
//! vs their repo, and systemd user units). Read-only and bounded by timeouts.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_base::gostd::filepath;
use agent_dream::state::{
    BranchState, CurrentState, Installed, MAX_DIRTY_LINES, MAX_UNTRACKED_SAMPLE, RepoState,
    ScratchEntry, Stash, Units, WorktreeState, format, match_agent_hint, match_project_hint,
    parse_porcelain_status, parse_track_counts, parse_version_commit, parse_worktree_porcelain,
    repo_from_gitdir,
};
use anyhow::Context as _;
use chrono::{DateTime, Utc};

use super::command::{ArgRule, Def, Doc};
use super::dream::{read_scope, scope_holds};
use super::root::Ctx;

/// Host state key holding extra installed binary paths to inspect (JSON array
/// of path strings). Never run a binary that isn't on the default list or here.
pub const HOST_KEY_INSTALLED: &str = "dream.installed";

/// The host state key listing repos with no remote on purpose (a JSON list
/// of absolute directories): the survey doesn't raise their commits as
/// unpushed.
pub const HOST_KEY_LOCAL_REPOS: &str = "dream.local_repos";

/// The repos `dream.local_repos` lists, as given.
fn local_repos(ctx: &Ctx) -> Vec<String> {
    ctx.store()
        .ok()
        .and_then(|s| s.get_host_state(HOST_KEY_LOCAL_REPOS).ok().flatten())
        .and_then(|v| serde_json::from_str::<Vec<String>>(&v).ok())
        .unwrap_or_default()
}

/// Whether dir is one of local, by where both lead.
fn is_local_repo(dir: &str, local: &[String]) -> bool {
    let resolved = |p: &str| std::fs::canonicalize(p).unwrap_or_else(|_| p.into());
    let want = resolved(dir);
    local
        .iter()
        .any(|l| resolved(l.trim_end_matches('/')) == want)
}

/// Overall wall-clock budget for the whole survey.
pub const SURVEY_BUDGET: Duration = Duration::from_secs(30);
/// Per-call timeout for git, `--version`, and `systemctl`.
pub const CMD_TIMEOUT: Duration = Duration::from_secs(5);
/// Shared wall-clock budget for parallel `du` calls on scratch entries.
pub const DU_BUDGET: Duration = Duration::from_secs(20);
/// Maximum bytes buffered per stream from a subprocess so output stays bounded.
const MAX_CMD_BYTES: usize = 1024 * 1024;
/// Maximum concurrent worker threads for repo / scratch phases.
const MAX_REPO_WORKERS: usize = 6;
const MAX_DU_WORKERS: usize = 8;

/// `agent dream state`
pub const DOC: Doc = Doc {
    use_line: "state",
    short: "Survey this host's current state (repos, /var/tmp, installed binaries, units)",
    long: r#"State surveys what is on this host right now, read-only and bounded by
timeouts (about 30s overall):

  repos      each scoped git repo's dirty changes, untracked files, stashes,
             unpushed or ahead branches, worktrees (missing or prunable), and
             last fetch time; clean repos collapse into one line
  scratch    /var/tmp entries owned by this user, with size, age, owner hints
             (project or agent), and stray git worktrees no longer listed by
             their repo
  installed  agent beside the running binary (plus any paths in host state
             dream.installed), matched by commit against scoped repos
  units      failed and enabled systemd --user units (empty with a note where
             systemctl isn't available)

Nothing is fetched over the network and nothing is modified. With no --project,
state covers the whole dream scope (agent dream scope list)."#,
    example: r#"  agent dream state
  agent dream state --project ~/src/app
  agent dream state --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct StateArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Survey only this directory (defaults to the dream scope)"
    )]
    pub project: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, StateArgs, run_state)
}

fn run_state(ctx: &Ctx, args: &StateArgs) -> anyhow::Result<()> {
    let projects = if args.project.is_empty() {
        read_scope(ctx)?
    } else {
        let dir = clean_dir(&args.project)?;
        check_dream_project_scope(ctx, &dir)?;
        if !Path::new(&dir).is_dir() {
            anyhow::bail!("{dir} isn't a directory");
        }
        vec![dir]
    };
    let s = survey(ctx, &projects);
    if args.json {
        let out = serde_json::to_string_pretty(&s)?;
        return ctx.write_out(&format!("{out}\n"));
    }
    let rendered = format(&s);
    ctx.write_out(rendered.trim_start_matches('\n'))
}

/// When the caller is a dream worker (`logs::in_dream`), `--project DIR` must
/// be a scoped directory or a genuine linked worktree of one. Fails closed
/// without ever running `git` inside an unverified directory.
pub(crate) fn check_dream_project_scope(ctx: &Ctx, dir: &str) -> anyhow::Result<()> {
    if !super::logs::in_dream(ctx) {
        return Ok(());
    }
    let scope = read_scope(ctx)?;
    if is_scoped_or_worktree(&scope, dir) {
        return Ok(());
    }
    anyhow::bail!(
        "{dir} isn't in the dream scope (or a worktree of a scoped repo): a dream worker's --project is limited to scoped directories"
    )
}

fn is_scoped_or_worktree(scope: &[String], dir: &str) -> bool {
    if scope_holds(scope, dir) {
        return true;
    }
    // Verify linked worktrees without running git inside `dir`: read `dir/.git`,
    // check that the main repo it points at is in scope, then confirm that
    // scoped repo's own `git worktree list` actually lists `dir`.
    let Some(repo) = linked_worktree_repo(Path::new(dir)) else {
        return false;
    };
    if !scope_holds(scope, &repo) {
        return false;
    }
    let deadline = Instant::now() + CMD_TIMEOUT;
    let GitOut::Ok(out) = git_cmd(
        &repo,
        &["worktree", "list", "--porcelain"],
        CMD_TIMEOUT,
        deadline,
    ) else {
        return false;
    };
    let dir_canon = canonical(dir);
    parse_worktree_porcelain(&out)
        .into_iter()
        .any(|(wt, _, _, _)| canonical(&wt) == dir_canon)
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

/// Configurable inputs for `survey_with` so tests never touch the live `/var/tmp`,
/// live binaries, or live `systemctl`.
#[derive(Clone, Debug)]
pub(crate) struct SurveyOpts {
    pub scratch_root: Option<PathBuf>,
    pub installed: Option<Vec<PathBuf>>,
    pub check_units: bool,
    pub total_budget: Duration,
    pub cmd_timeout: Duration,
    pub du_budget: Duration,
}

impl Default for SurveyOpts {
    fn default() -> Self {
        SurveyOpts {
            scratch_root: Some(PathBuf::from("/var/tmp")),
            installed: None,
            check_units: true,
            total_budget: SURVEY_BUDGET,
            cmd_timeout: CMD_TIMEOUT,
            du_budget: DU_BUDGET,
        }
    }
}

/// Deterministic current-state survey of this host for `projects` (the dream
/// scope's directories; non-git directories are skipped quietly).
pub(crate) fn survey(ctx: &Ctx, projects: &[String]) -> CurrentState {
    survey_with(ctx, projects, &SurveyOpts::default())
}

/// Survey with explicit scratch root, installed binary list, unit check toggle,
/// and timeout budgets.
pub(crate) fn survey_with(ctx: &Ctx, projects: &[String], opts: &SurveyOpts) -> CurrentState {
    let deadline = Instant::now() + opts.total_budget;
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut state = CurrentState::default();

    // 1. Scoped git repos (fast, parallel; also provides worktree tables and
    //    repo list for installed binary matching).
    let (mut repos, repo_notes) = survey_repos(projects, now_unix, opts.cmd_timeout, deadline);
    // Repos with no remote on purpose (a person's list): their commits are
    // where they belong, so none is raised as unpushed.
    let local = local_repos(ctx);
    for r in repos.iter_mut() {
        if is_local_repo(&r.dir, &local) {
            r.branches.retain(|b| !b.no_remote);
        }
    }
    state.repos = repos;
    state.notes.extend(repo_notes);

    // 2. Installed binaries vs scoped repos.
    let (installed, inst_notes) = survey_installed(
        ctx,
        &state.repos,
        opts.installed.as_deref(),
        opts.cmd_timeout,
        deadline,
    );
    state.installed = installed;
    state.notes.extend(inst_notes);

    // 3. Systemd user units.
    if opts.check_units {
        let (units, unit_notes) = survey_units(opts.cmd_timeout, deadline);
        state.units = units;
        state.notes.extend(unit_notes);
    }

    // 4. Scratch entries under scratch_root (usually /var/tmp) owned by this user.
    if let Some(root) = &opts.scratch_root {
        let (scratch, scratch_notes) = survey_scratch(
            ctx,
            root,
            projects,
            &state.repos,
            now_unix,
            opts.cmd_timeout,
            opts.du_budget,
            deadline,
        );
        state.scratch = scratch;
        state.notes.extend(scratch_notes);
    }

    state
}

// Subprocess execution with strict wall-clock timeout and non-blocking pipe drain.

enum CmdOut {
    Done {
        status: ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
    TimedOut,
    SpawnErr(std::io::Error),
}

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

enum GitOut {
    Ok(String),
    Failed,
    TimedOut,
}

fn git_cmd(dir: &str, args: &[&str], per_call: Duration, deadline: Instant) -> GitOut {
    let mut full = Vec::with_capacity(args.len() + 5);
    full.extend([
        "--no-optional-locks",
        "-c",
        "core.fsmonitor=false",
        "-C",
        dir,
    ]);
    full.extend_from_slice(args);
    match run_cmd_timeout(
        "git",
        &full,
        &[("GIT_TERMINAL_PROMPT", "0")],
        remaining_for(per_call, deadline),
    ) {
        CmdOut::Done { status, stdout, .. } if status.success() => {
            GitOut::Ok(String::from_utf8_lossy(&stdout).into_owned())
        }
        CmdOut::TimedOut => GitOut::TimedOut,
        CmdOut::Done { .. } | CmdOut::SpawnErr(_) => GitOut::Failed,
    }
}

// 1. Scoped git repos.

fn survey_repos(
    projects: &[String],
    now_unix: u64,
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Vec<RepoState>, Vec<String>) {
    if projects.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let next = AtomicUsize::new(0);
    let skipped_budget = AtomicUsize::new(0);
    let results: Mutex<Vec<RepoState>> = Mutex::new(Vec::new());
    let notes: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let workers = projects.len().min(MAX_REPO_WORKERS);

    thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= projects.len() {
                        break;
                    }
                    if Instant::now() >= deadline {
                        skipped_budget.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    let dir = &projects[i];
                    let mut local_notes = Vec::new();
                    if let Some(repo) =
                        survey_one_repo(dir, now_unix, cmd_timeout, deadline, &mut local_notes)
                    {
                        results.lock().unwrap().push(repo);
                    }
                    if !local_notes.is_empty() {
                        notes.lock().unwrap().extend(local_notes);
                    }
                }
            });
        }
    });

    let mut repos = results.into_inner().unwrap();
    repos.sort_by(|a, b| a.dir.cmp(&b.dir));
    let mut notes = notes.into_inner().unwrap();
    let skipped = skipped_budget.load(Ordering::Relaxed);
    if skipped > 0 {
        notes.push(format!(
            "repos: {skipped} director{} skipped (survey budget exhausted)",
            if skipped == 1 { "y" } else { "ies" }
        ));
    }
    notes.sort();
    (repos, notes)
}

fn survey_one_repo(
    dir: &str,
    now_unix: u64,
    cmd_timeout: Duration,
    deadline: Instant,
    notes: &mut Vec<String>,
) -> Option<RepoState> {
    if !Path::new(dir).is_dir() {
        return None;
    }
    let common_git_dir = match git_cmd(
        dir,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s.trim().to_string(),
        GitOut::Failed => return None, // not a git repo: skip quietly
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git rev-parse timed out"));
            return None;
        }
    };

    let branch = match git_cmd(
        dir,
        &["symbolic-ref", "--quiet", "--short", "HEAD"],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s.trim().to_string(),
        GitOut::Failed => "(detached)".to_string(),
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git symbolic-ref timed out"));
            String::new()
        }
    };

    let head = match git_cmd(
        dir,
        &["rev-parse", "--short", "HEAD"],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s.trim().to_string(),
        GitOut::Failed => String::new(),
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git rev-parse HEAD timed out"));
            String::new()
        }
    };

    let (dirty, dirty_total, untracked, untracked_count) =
        match git_cmd(dir, &["status", "--porcelain=v1"], cmd_timeout, deadline) {
            GitOut::Ok(s) => parse_porcelain_status(&s, MAX_DIRTY_LINES, MAX_UNTRACKED_SAMPLE),
            GitOut::Failed => (Vec::new(), 0, Vec::new(), 0),
            GitOut::TimedOut => {
                notes.push(format!("{dir}: git status timed out"));
                (Vec::new(), 0, Vec::new(), 0)
            }
        };

    let stashes = survey_stashes(dir, now_unix, cmd_timeout, deadline, notes);
    let branches = survey_branches(dir, now_unix, cmd_timeout, deadline, notes);
    let worktrees = survey_worktrees(dir, cmd_timeout, deadline, notes);
    let last_fetch = fetch_head_time(&common_git_dir);

    Some(RepoState {
        dir: dir.to_string(),
        branch,
        head,
        dirty,
        dirty_total,
        untracked_count,
        untracked,
        stashes,
        branches,
        worktrees,
        last_fetch,
    })
}

fn survey_stashes(
    dir: &str,
    now_unix: u64,
    cmd_timeout: Duration,
    deadline: Instant,
    notes: &mut Vec<String>,
) -> Vec<Stash> {
    let out = match git_cmd(
        dir,
        &["stash", "list", "--format=%gd%x09%ct%x09%s"],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s,
        GitOut::Failed => return Vec::new(),
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git stash list timed out"));
            return Vec::new();
        }
    };
    let mut stashes = Vec::new();
    for line in out.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(3, '\t');
        let name = parts.next().unwrap_or_default().to_string();
        let ts = parts.next().and_then(|s| s.trim().parse::<u64>().ok());
        let subject = parts.next().unwrap_or_default().to_string();
        if !name.is_empty() {
            stashes.push(Stash {
                name,
                age_secs: ts.map(|t| now_unix.saturating_sub(t)),
                subject,
            });
        }
    }
    stashes
}

fn survey_branches(
    dir: &str,
    now_unix: u64,
    cmd_timeout: Duration,
    deadline: Instant,
    notes: &mut Vec<String>,
) -> Vec<BranchState> {
    let out = match git_cmd(
        dir,
        &[
            "for-each-ref",
            "--format=%(refname:short)%09%(upstream:short)%09%(upstream:track,nobracket)%09%(committerdate:unix)",
            "refs/heads/",
        ],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s,
        GitOut::Failed => return Vec::new(),
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git for-each-ref timed out"));
            return Vec::new();
        }
    };

    let mut branches = Vec::new();
    for line in out.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(4, '\t');
        let name = parts.next().unwrap_or_default().to_string();
        let upstream = parts.next().unwrap_or_default().to_string();
        let track = parts.next().unwrap_or_default();
        let ts = parts.next().and_then(|s| s.trim().parse::<u64>().ok());
        if name.is_empty() {
            continue;
        }
        let age_secs = ts.map(|t| now_unix.saturating_sub(t));
        let (ahead, behind, gone) = parse_track_counts(track);

        if !upstream.is_empty() && !gone {
            if ahead > 0 {
                branches.push(BranchState {
                    name,
                    upstream: Some(upstream),
                    ahead,
                    behind,
                    no_remote: false,
                    age_secs,
                });
                continue;
            }
            // Tracking a remote ref with 0 ahead: nothing unpushed.
            if upstream.contains('/') {
                continue;
            }
        }

        // No upstream, upstream gone, or local-only upstream: check whether the
        // branch has commits reachable from no remote (`git log <b> --not --remotes`).
        let full_ref = format!("refs/heads/{name}");
        match git_cmd(
            dir,
            &["rev-list", "--count", &full_ref, "--not", "--remotes"],
            cmd_timeout,
            deadline,
        ) {
            GitOut::Ok(s) => {
                let count = s.trim().parse::<usize>().unwrap_or(0);
                if count > 0 {
                    branches.push(BranchState {
                        name,
                        upstream: (!upstream.is_empty()).then_some(upstream),
                        ahead: count,
                        behind,
                        no_remote: true,
                        age_secs,
                    });
                }
            }
            GitOut::Failed => {}
            GitOut::TimedOut => {
                notes.push(format!("{dir}: git rev-list for branch {name} timed out"));
            }
        }
    }
    branches
}

fn survey_worktrees(
    dir: &str,
    cmd_timeout: Duration,
    deadline: Instant,
    notes: &mut Vec<String>,
) -> Vec<WorktreeState> {
    let out = match git_cmd(
        dir,
        &["worktree", "list", "--porcelain"],
        cmd_timeout,
        deadline,
    ) {
        GitOut::Ok(s) => s,
        GitOut::Failed => return Vec::new(),
        GitOut::TimedOut => {
            notes.push(format!("{dir}: git worktree list timed out"));
            return Vec::new();
        }
    };
    parse_worktree_porcelain(&out)
        .into_iter()
        .map(|(path, branch, prunable, main)| {
            let exists = Path::new(&path).exists();
            WorktreeState {
                path,
                branch,
                exists,
                prunable,
                main,
            }
        })
        .collect()
}

fn fetch_head_time(common_git_dir: &str) -> Option<DateTime<Utc>> {
    let mtime = std::fs::metadata(Path::new(common_git_dir).join("FETCH_HEAD"))
        .ok()?
        .modified()
        .ok()?;
    Some(DateTime::<Utc>::from(mtime))
}

// 2. Installed binaries vs scoped repos.

fn default_installed_paths(ctx: &Ctx, notes: &mut Vec<String>) -> Vec<(PathBuf, bool)> {
    let mut paths: Vec<(PathBuf, bool)> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut push = |p: PathBuf, explicit: bool| {
        if seen.insert(p.clone()) {
            paths.push((p, explicit));
        }
    };

    let primary = if !ctx.cfg().agent_binary.is_empty() {
        Some(PathBuf::from(&ctx.cfg().agent_binary))
    } else {
        std::env::current_exe()
            .ok()
            .filter(|p| !is_cargo_test_exe(p))
    };

    if let Some(p) = primary {
        if let Some(dir) = p.parent() {
            let agent = dir.join("agent");
            if agent.exists() {
                push(agent, false);
            } else if p.exists() {
                push(p.clone(), false);
            }
            // agent-busd has no --version (agent bus status says what it
            // runs); a path in dream.installed adds any binary that has one.
        } else if p.exists() {
            push(p, false);
        }
    }

    if let Ok(store) = ctx.store()
        && let Ok(Some(raw)) = store.get_host_state(HOST_KEY_INSTALLED)
        && !raw.trim().is_empty()
    {
        match serde_json::from_str::<Vec<String>>(&raw) {
            Ok(extra) => {
                for p in extra {
                    let p = p.trim();
                    if !p.is_empty() {
                        push(PathBuf::from(p), true);
                    }
                }
            }
            Err(e) => {
                notes.push(format!(
                    "installed: bad host state {HOST_KEY_INSTALLED}: {e}"
                ));
            }
        }
    }
    paths
}

fn is_cargo_test_exe(p: &Path) -> bool {
    p.parent()
        .and_then(|d| d.file_name())
        .and_then(|n| n.to_str())
        == Some("deps")
}

fn survey_installed(
    ctx: &Ctx,
    repos: &[RepoState],
    override_paths: Option<&[PathBuf]>,
    cmd_timeout: Duration,
    deadline: Instant,
) -> (Vec<Installed>, Vec<String>) {
    let mut notes = Vec::new();
    let targets: Vec<(PathBuf, bool)> = match override_paths {
        Some(list) => list.iter().cloned().map(|p| (p, true)).collect(),
        None => default_installed_paths(ctx, &mut notes),
    };

    let mut installed = Vec::new();
    // Cache each repo's (default_branch, default_head) once.
    let mut default_cache: HashMap<String, Option<(String, String)>> = HashMap::new();

    for (path, explicit) in targets {
        if Instant::now() >= deadline {
            notes.push("installed: skipped remaining binaries (survey budget exhausted)".into());
            break;
        }
        let path_str = path.to_string_lossy().into_owned();
        if !path.exists() {
            if explicit {
                notes.push(format!("installed: {path_str} does not exist"));
            }
            continue;
        }
        let version_line = match run_cmd_timeout(
            &path_str,
            &["--version"],
            &[],
            remaining_for(cmd_timeout, deadline),
        ) {
            CmdOut::Done {
                status,
                stdout,
                stderr,
            } if status.success() => {
                let s = String::from_utf8_lossy(&stdout);
                s.lines()
                    .map(str::trim)
                    .find(|l| !l.is_empty())
                    .map(String::from)
                    .or_else(|| {
                        String::from_utf8_lossy(&stderr)
                            .lines()
                            .map(str::trim)
                            .find(|l| !l.is_empty())
                            .map(String::from)
                    })
                    .unwrap_or_default()
            }
            CmdOut::Done { status, .. } => {
                let code = status
                    .code()
                    .map(|c| format!("exit {c}"))
                    .unwrap_or_else(|| "killed by signal".into());
                notes.push(format!("installed: {path_str} --version failed ({code})"));
                continue;
            }
            CmdOut::TimedOut => {
                notes.push(format!("installed: {path_str} --version timed out"));
                continue;
            }
            CmdOut::SpawnErr(e) => {
                notes.push(format!(
                    "installed: could not run {path_str} --version ({e})"
                ));
                continue;
            }
        };

        let parsed = parse_version_commit(&version_line);
        let (commit, dirty) = match parsed {
            Some((c, d)) => (Some(c), d),
            None => (None, false),
        };

        let mut entry = Installed {
            path: path_str,
            version_line,
            commit: commit.clone(),
            dirty,
            ..Default::default()
        };

        if let Some(hash) = &commit {
            let spec = format!("{hash}^{{commit}}");
            for r in repos {
                if Instant::now() >= deadline {
                    break;
                }
                if matches!(
                    git_cmd(&r.dir, &["cat-file", "-e", &spec], cmd_timeout, deadline),
                    GitOut::Ok(_)
                ) {
                    entry.repo = Some(r.dir.clone());
                    let def = default_cache
                        .entry(r.dir.clone())
                        .or_insert_with(|| repo_default_branch(&r.dir, cmd_timeout, deadline))
                        .clone();
                    if let Some((br, head)) = def {
                        let br_ref = format!("refs/heads/{br}");
                        let behind_range = format!("{hash}..{br_ref}");
                        let ahead_range = format!("{br_ref}..{hash}");
                        let behind = match git_cmd(
                            &r.dir,
                            &["rev-list", "--count", &behind_range],
                            cmd_timeout,
                            deadline,
                        ) {
                            GitOut::Ok(s) => s.trim().parse::<usize>().ok(),
                            _ => None,
                        };
                        let ahead = match git_cmd(
                            &r.dir,
                            &["rev-list", "--count", &ahead_range],
                            cmd_timeout,
                            deadline,
                        ) {
                            GitOut::Ok(s) => s.trim().parse::<usize>().ok(),
                            _ => None,
                        };
                        entry.default_branch = Some(br);
                        entry.default_head = Some(head);
                        entry.behind = behind;
                        entry.ahead = ahead;
                    }
                    break;
                }
            }
        }
        installed.push(entry);
    }

    (installed, notes)
}

fn repo_default_branch(
    repo: &str,
    cmd_timeout: Duration,
    deadline: Instant,
) -> Option<(String, String)> {
    let mut candidates = Vec::new();
    if let GitOut::Ok(s) = git_cmd(
        repo,
        &[
            "symbolic-ref",
            "--quiet",
            "--short",
            "refs/remotes/origin/HEAD",
        ],
        cmd_timeout,
        deadline,
    ) {
        let name = s.trim();
        let stripped = name.strip_prefix("origin/").unwrap_or(name);
        if !stripped.is_empty() {
            candidates.push(stripped.to_string());
        }
    }
    for b in ["main", "master"] {
        if !candidates.iter().any(|c| c == b) {
            candidates.push(b.to_string());
        }
    }
    for b in candidates {
        let full = format!("refs/heads/{b}");
        if let GitOut::Ok(head) = git_cmd(
            repo,
            &["rev-parse", "--short", "--verify", "--quiet", &full],
            cmd_timeout,
            deadline,
        ) {
            let head = head.trim().to_string();
            if !head.is_empty() {
                return Some((b, head));
            }
        }
    }
    None
}

// 3. Systemd user units.

fn survey_units(cmd_timeout: Duration, deadline: Instant) -> (Units, Vec<String>) {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (cmd_timeout, deadline);
        return (
            Units::default(),
            vec!["units: systemctl is unavailable on this platform".to_string()],
        );
    }

    #[cfg(target_os = "linux")]
    {
        let mut units = Units::default();
        let mut notes = Vec::new();
        let failed_args = ["--user", "--failed", "--plain", "--no-legend", "--no-pager"];
        match run_cmd_timeout(
            "systemctl",
            &failed_args,
            &[],
            remaining_for(cmd_timeout, deadline),
        ) {
            CmdOut::Done { status, stdout, .. } if status.success() => {
                units.failed = parse_unit_names(&String::from_utf8_lossy(&stdout));
            }
            CmdOut::SpawnErr(e) if e.kind() == std::io::ErrorKind::NotFound => {
                notes.push("units: systemctl not found".into());
                return (units, notes);
            }
            CmdOut::SpawnErr(e) => {
                notes.push(format!("units: could not run systemctl ({e})"));
                return (units, notes);
            }
            CmdOut::TimedOut => {
                notes.push("units: systemctl --user --failed timed out".into());
            }
            CmdOut::Done { status, stderr, .. } => {
                let err = String::from_utf8_lossy(&stderr);
                let first = err.lines().next().unwrap_or("").trim();
                let detail = if first.is_empty() {
                    format!("exit {:?}", status.code())
                } else {
                    first.to_string()
                };
                notes.push(format!("units: systemctl --user unavailable ({detail})"));
                return (units, notes);
            }
        }

        let enabled_args = [
            "--user",
            "list-unit-files",
            "--state=enabled",
            "--plain",
            "--no-legend",
            "--no-pager",
        ];
        match run_cmd_timeout(
            "systemctl",
            &enabled_args,
            &[],
            remaining_for(cmd_timeout, deadline),
        ) {
            CmdOut::Done { status, stdout, .. } if status.success() => {
                units.enabled = parse_unit_names(&String::from_utf8_lossy(&stdout));
            }
            CmdOut::TimedOut => {
                notes.push("units: systemctl --user list-unit-files timed out".into());
            }
            CmdOut::Done { status, .. } => {
                notes.push(format!(
                    "units: systemctl --user list-unit-files failed (exit {:?})",
                    status.code()
                ));
            }
            CmdOut::SpawnErr(e) => {
                notes.push(format!("units: could not run systemctl ({e})"));
            }
        }
        (units, notes)
    }
}

#[cfg(target_os = "linux")]
fn parse_unit_names(out: &str) -> Vec<String> {
    let mut names: BTreeSet<String> = BTreeSet::new();
    for line in out.lines() {
        if let Some(first) = line.split_whitespace().next()
            && !first.is_empty()
        {
            names.insert(first.to_string());
        }
    }
    names.into_iter().collect()
}

// 4. Scratch entries (/var/tmp) owned by this user.

#[allow(clippy::too_many_arguments)]
fn survey_scratch(
    ctx: &Ctx,
    scratch_root: &Path,
    projects: &[String],
    repos: &[RepoState],
    now_unix: u64,
    cmd_timeout: Duration,
    du_budget: Duration,
    deadline: Instant,
) -> (Vec<ScratchEntry>, Vec<String>) {
    let mut notes = Vec::new();
    let rd = match std::fs::read_dir(scratch_root) {
        Ok(rd) => rd,
        Err(e) => {
            notes.push(format!(
                "scratch: could not read {}: {e}",
                scratch_root.display()
            ));
            return (Vec::new(), notes);
        }
    };

    let agent_names = known_agent_names(ctx);

    // Pre-seed known repo worktree lists (canonicalized paths) from surveyed repos.
    let mut repo_wts: HashMap<PathBuf, HashSet<PathBuf>> = HashMap::new();
    for r in repos {
        let key = canonical(&r.dir);
        let set = repo_wts.entry(key).or_default();
        for w in &r.worktrees {
            set.insert(canonical(&w.path));
        }
    }

    let my_uid = current_uid();
    let mut entries = Vec::new();

    for item in rd.flatten() {
        let path = item.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !owned_by(&meta, my_uid) {
            continue;
        }
        let name = item.file_name().to_string_lossy().into_owned();
        let age_secs = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| now_unix.saturating_sub(d.as_secs()));
        let project = match_project_hint(&name, projects);
        let agent = match_agent_hint(&name, &agent_names);

        let mut worktree_repo = None;
        let mut stray_worktree = false;
        if meta.is_dir()
            && let Some(repo) = linked_worktree_repo(&path)
        {
            let repo_canon = canonical(&repo);
            let listed = repo_wts.entry(repo_canon).or_insert_with(|| {
                if !Path::new(&repo).is_dir() || Instant::now() >= deadline {
                    return HashSet::new();
                }
                match git_cmd(
                    &repo,
                    &["worktree", "list", "--porcelain"],
                    cmd_timeout,
                    deadline,
                ) {
                    GitOut::Ok(s) => parse_worktree_porcelain(&s)
                        .into_iter()
                        .map(|(p, _, _, _)| canonical(&p))
                        .collect(),
                    _ => HashSet::new(),
                }
            });
            let self_canon = canonical(&path.to_string_lossy());
            stray_worktree = !listed.contains(&self_canon);
            worktree_repo = Some(repo);
        }

        entries.push(ScratchEntry {
            path: filepath::clean(&path.to_string_lossy()),
            size_bytes: None,
            age_secs,
            project,
            agent,
            worktree_repo,
            stray_worktree,
        });
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));

    // Measure sizes in parallel with `du`, sharing `du_budget` (capped by overall deadline).
    let du_deadline =
        Instant::now() + du_budget.min(deadline.saturating_duration_since(Instant::now()));
    let next = AtomicUsize::new(0);
    let timed_out = AtomicUsize::new(0);
    let sizes: Vec<Mutex<Option<u64>>> = (0..entries.len()).map(|_| Mutex::new(None)).collect();
    let workers = entries.len().min(MAX_DU_WORKERS);

    if workers > 0 {
        thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= entries.len() {
                            break;
                        }
                        let rem = du_deadline.saturating_duration_since(Instant::now());
                        if rem.is_zero() {
                            timed_out.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        match du_bytes(&entries[i].path, rem) {
                            DuOut::Bytes(n) => {
                                *sizes[i].lock().unwrap() = Some(n);
                            }
                            DuOut::TimedOut => {
                                timed_out.fetch_add(1, Ordering::Relaxed);
                            }
                            DuOut::Failed => {}
                        }
                    }
                });
            }
        });
    }

    for (entry, sz) in entries.iter_mut().zip(sizes) {
        entry.size_bytes = sz.into_inner().unwrap();
    }

    let n_to = timed_out.load(Ordering::Relaxed);
    if n_to > 0 {
        notes.push(format!(
            "scratch: {n_to} entr{} timed out in du ({}s budget)",
            if n_to == 1 { "y" } else { "ies" },
            du_budget.as_secs()
        ));
    }

    (entries, notes)
}

enum DuOut {
    Bytes(u64),
    TimedOut,
    Failed,
}

fn du_bytes(path: &str, timeout: Duration) -> DuOut {
    #[cfg(target_os = "linux")]
    let (args, mult) = (["-s", "-x", "--block-size=1", path], 1u64);
    #[cfg(not(target_os = "linux"))]
    let (args, mult) = (["-s", "-x", "-k", path], 1024u64);

    match run_cmd_timeout("du", &args, &[], timeout) {
        CmdOut::Done { status, stdout, .. } if status.success() => {
            let s = String::from_utf8_lossy(&stdout);
            match s
                .split_whitespace()
                .next()
                .and_then(|tok| tok.parse::<u64>().ok())
            {
                Some(n) => DuOut::Bytes(n.saturating_mul(mult)),
                None => DuOut::Failed,
            }
        }
        CmdOut::TimedOut => DuOut::TimedOut,
        CmdOut::Done { .. } | CmdOut::SpawnErr(_) => DuOut::Failed,
    }
}

/// If `dir` is a git linked worktree (its `.git` is a regular file with a
/// `gitdir:` line pointing into `<repo>/.git/worktrees/<name>`), returns `<repo>`.
fn linked_worktree_repo(dir: &Path) -> Option<String> {
    let dot_git = dir.join(".git");
    if !dot_git.is_file() {
        return None;
    }
    let mut f = std::fs::File::open(&dot_git).ok()?;
    let mut buf = Vec::new();
    f.by_ref().take(4096).read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let target = text
        .lines()
        .find_map(|l| l.trim().strip_prefix("gitdir:"))?
        .trim();
    if target.is_empty() {
        return None;
    }
    let full = if Path::new(target).is_absolute() {
        PathBuf::from(target)
    } else {
        dir.join(target)
    };
    let cleaned = filepath::clean(&full.to_string_lossy());
    repo_from_gitdir(&cleaned)
}

fn known_agent_names(ctx: &Ctx) -> Vec<String> {
    let Ok(store) = ctx.store() else {
        return Vec::new();
    };
    let mut names: BTreeSet<String> = BTreeSet::new();
    if let Ok(tree) = store.read_tree(true) {
        for a in tree.agents {
            names.insert(a.name);
        }
        for r in tree.ended {
            names.insert(r.name);
        }
    } else if let Ok(agents) = store.list_agents() {
        for a in agents {
            names.insert(a.name);
        }
    }
    names.into_iter().collect()
}

fn canonical(p: &str) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(filepath::clean(p)))
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: libc::geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

#[cfg(not(unix))]
fn current_uid() -> u32 {
    0
}

#[cfg(unix)]
fn owned_by(meta: &std::fs::Metadata, uid: u32) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    meta.uid() == uid
}

#[cfg(not(unix))]
fn owned_by(_meta: &std::fs::Metadata, _uid: u32) -> bool {
    true
}
