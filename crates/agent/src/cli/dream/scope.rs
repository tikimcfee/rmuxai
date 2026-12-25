//! Dream scope, roots, exclusions, worktree prefixes, floor state, and
//! `agent dream scope` (`add`, `remove`, `list`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use agent_store::gojson;
use anyhow::Context as _;
use jiff::Timestamp;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

/// The host state key holding the dream scope: a JSON list of absolute
/// directories.
pub const HOST_KEY_SCOPE: &str = agent_store::dreams::HOST_KEY_DREAM_SCOPE;
/// The host state key holding the floor (RFC 3339): sessions last written
/// before it are never evidence. The first `dream run` records it.
pub const HOST_KEY_FLOOR: &str = "dream.floor";

pub(crate) fn read_scope(ctx: &Ctx) -> anyhow::Result<Vec<String>> {
    ctx.store()?.dream_scope()
}

/// Whether `dir` is one of the scope's directories, by where both lead: the scope keeps a
/// directory as it was added, and git names a repo by its resolved path (a checkout reached
/// through a symlink, or macOS's /var, which is /private/var).
pub(crate) fn scope_holds(scope: &[String], dir: &str) -> bool {
    let resolved = |p: &str| std::fs::canonicalize(p).unwrap_or_else(|_| p.into());
    let want = resolved(dir);
    scope.iter().any(|s| resolved(s) == want)
}

/// The host state key holding the dream's roots: directories each of whose
/// folders is a project in scope (agent dream scope add --root).
pub const HOST_KEY_ROOTS: &str = "dream.roots";
/// The host state key holding the directories added one by one; the scope
/// (HOST_KEY_SCOPE) is these and the roots' folders. Before roots, the
/// scope itself was this list.
pub const HOST_KEY_ADDED: &str = "dream.scope.added";
/// The host state key listing a root's folders a person took out of the
/// scope (an archived project); scope add puts one back.
pub const HOST_KEY_EXCLUDED: &str = "dream.scope.excluded";

/// The host state key mapping a worktree path prefix to the scoped repo
/// its worktrees belong to (agent dream scope add --worktrees).
pub const HOST_KEY_WORKTREES: &str = "dream.worktrees";

/// What gather and run say when the scope is empty.
pub(super) const NO_SCOPE: &str = "Nothing is in scope for dreaming. agent dream scope add <dir> adds a project directory: sessions run in it or below it are reviewed, with their memory and commits.\n";

fn read_list(ctx: &Ctx, key: &str) -> anyhow::Result<Option<Vec<String>>> {
    match ctx.store()?.get_host_state(key)? {
        None => Ok(None),
        Some(v) if v.is_empty() => Ok(Some(Vec::new())),
        Some(v) => Ok(Some(
            serde_json::from_str(&v).with_context(|| format!("reading host state {key}"))?,
        )),
    }
}

fn write_list(ctx: &Ctx, key: &str, list: &[String]) -> anyhow::Result<()> {
    ctx.store()?
        .set_host_state(key, &serde_json::to_string(list)?)
}

pub(crate) fn read_roots(ctx: &Ctx) -> anyhow::Result<Vec<String>> {
    Ok(read_list(ctx, HOST_KEY_ROOTS)?.unwrap_or_default())
}

/// The directories added one by one (the scope as it was, before any root).
fn read_added(ctx: &Ctx) -> anyhow::Result<Vec<String>> {
    match read_list(ctx, HOST_KEY_ADDED)? {
        Some(l) => Ok(l),
        None => read_scope(ctx),
    }
}

/// The projects a root holds: each folder directly under it, but hidden
/// ones, those the skip list names, and git worktrees (a `.git` file: a
/// worktree is its main repo's).
pub(crate) fn root_projects(root: &str) -> Vec<String> {
    let Ok(rd) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut out: Vec<String> = rd
        .flatten()
        .filter(|e| e.path().is_dir())
        .filter(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            !name.starts_with('.')
                && !agent_dream::skip::contains(&name)
                && !e.path().join(".git").is_file()
        })
        .map(|e| agent_base::gostd::filepath::clean(&e.path().to_string_lossy()))
        .collect();
    out.sort();
    out
}

/// Writes the scope from what was added and the roots' folders as they are
/// now (a folder made under a root is in scope from the next dream on);
/// returns it.
pub(crate) fn refresh_scope(ctx: &Ctx) -> anyhow::Result<Vec<String>> {
    let roots = read_roots(ctx)?;
    if roots.is_empty() && read_list(ctx, HOST_KEY_ADDED)?.is_none() {
        return read_scope(ctx); // no root was ever added: the scope is as added
    }
    let mut scope: BTreeSet<String> = read_added(ctx)?.into_iter().collect();
    // A root's folder a person took out (an archived project) stays out.
    let excluded: BTreeSet<String> = read_list(ctx, HOST_KEY_EXCLUDED)?
        .unwrap_or_default()
        .into_iter()
        .collect();
    for r in &roots {
        scope.extend(
            root_projects(r)
                .into_iter()
                .filter(|p| !excluded.contains(p)),
        );
    }
    let scope: Vec<String> = scope.into_iter().collect();
    if scope != read_scope(ctx)? {
        write_scope(ctx, &scope)?;
    }
    Ok(scope)
}

fn write_scope(ctx: &Ctx, scope: &[String]) -> anyhow::Result<()> {
    ctx.store()?
        .set_host_state(HOST_KEY_SCOPE, &serde_json::to_string(scope)?)
}

pub(crate) fn read_floor(ctx: &Ctx) -> anyhow::Result<Option<Timestamp>> {
    let Some(v) = ctx.store()?.get_host_state(HOST_KEY_FLOOR)? else {
        return Ok(None);
    };
    let t: Timestamp = v
        .parse()
        .with_context(|| format!("reading the dream floor (host state {HOST_KEY_FLOOR}: {v:?})"))?;
    Ok(Some(t))
}

pub(crate) fn read_worktrees(ctx: &Ctx) -> anyhow::Result<BTreeMap<String, String>> {
    match ctx.store()?.get_host_state(HOST_KEY_WORKTREES)? {
        None => Ok(Default::default()),
        Some(v) if v.is_empty() => Ok(Default::default()),
        Some(v) => serde_json::from_str(&v)
            .with_context(|| format!("reading host state {HOST_KEY_WORKTREES}")),
    }
}

fn write_worktrees(ctx: &Ctx, wt: &BTreeMap<String, String>) -> anyhow::Result<()> {
    ctx.store()?
        .set_host_state(HOST_KEY_WORKTREES, &serde_json::to_string(wt)?)
}

/// dir made absolute (from the current directory) and cleaned, as sessions
/// record their cwd: symlinks are left as they are.
pub(super) fn scope_dir(dir: &str) -> anyhow::Result<String> {
    let abs = std::path::absolute(dir).with_context(|| format!("making {dir} absolute"))?;
    let s = agent_base::gostd::filepath::clean(&abs.to_string_lossy());
    Ok(s)
}

// `agent dream scope`

pub const SCOPE: Doc = Doc {
    use_line: "scope",
    short: "Choose the project directories dreaming covers",
    long: r#"Dreaming is opt-in by directory. Only sessions run in a scoped directory,
or below one, are reviewed, with the memory directories, commits and
handoff docs that go with them. The friction box is the host's whatever
the scope: it is about agent itself. With nothing in scope, gather finds
nothing and run starts nothing.

  add <dir>      add a directory (made absolute from here)
  remove <dir>   remove one
  list           list them

The scope is kept in this host's store (host state dream.scope)."#,
    example: r#"  agent dream scope add ~/src/app
  agent dream scope list
  agent dream scope remove ~/src/app"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn scope_def() -> Def {
    Def::group(
        &SCOPE,
        vec![scope_add_def(), scope_remove_def(), scope_list_def()],
    )
}

#[derive(clap::Args, Debug, Clone)]
pub struct ScopeDirArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

#[derive(clap::Args, Debug, Clone)]
pub struct ScopeAddArgs {
    #[arg(
        long = "worktrees",
        value_name = "string",
        default_value = "",
        help = "A path prefix the repo's worktrees are made under (e.g. /var/tmp/app-wt-)"
    )]
    pub worktrees: String,
    #[arg(
        long = "root",
        help = "Add a tree: each folder directly under it is a project (but hidden ones, skipped names and worktrees)"
    )]
    pub root: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub const SCOPE_ADD: Doc = Doc {
    use_line: "add <dir>",
    short: "Add a directory to the dream scope",
    long: r#"Add puts a directory in the dream scope: sessions run in it or below it are
reviewed from the next dream on (back to the floor the first dream set,
7 days before it). A session in a git worktree of a repo in scope counts
too, with the repo's memory and commits, while the worktree exists.

--worktrees names the path prefix the repo's worktrees are made under
(say /var/tmp/app-wt-): a session whose directory starts with it belongs
to the repo even after its worktree was removed, as helpers' worktrees
usually are. Add again with another --worktrees to change it.

--root adds a tree instead: each folder directly under it is a project
in scope, as it is in the index (agent index root add), but hidden
folders, the names on the skip list (agent index skip list) and git
worktrees. A folder made under it later is in scope from the next dream
on, and one removed drops out."#,
    example: "  agent dream scope add ~/src/app\n  agent dream scope add ~/src/app --worktrees /var/tmp/app-wt-\n  agent dream scope add ~/dev --root",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

pub fn scope_add_def() -> Def {
    leaf!(SCOPE_ADD, ScopeAddArgs, run_scope_add)
}

pub fn run_scope_add(ctx: &Ctx, args: &ScopeAddArgs) -> anyhow::Result<()> {
    let dir = scope_dir(&args.args[0])?;
    if !Path::new(&dir).is_dir() {
        anyhow::bail!("{dir} isn't a directory");
    }
    // A root's folder taken out comes back in. When a root still holds it
    // and nothing else is asked, that is the whole of it; otherwise the add
    // goes on as for any directory.
    let mut excluded = read_list(ctx, HOST_KEY_EXCLUDED)?.unwrap_or_default();
    if excluded.contains(&dir) {
        excluded.retain(|d| *d != dir);
        write_list(ctx, HOST_KEY_EXCLUDED, &excluded)?;
        let held = read_roots(ctx)?
            .iter()
            .any(|r| root_projects(r).contains(&dir));
        if held && !args.root && args.worktrees.is_empty() {
            refresh_scope(ctx)?;
            return ctx.write_out(&format!("Added {dir} back to the dream scope.\n"));
        }
    }
    if args.root {
        if !args.worktrees.is_empty() {
            anyhow::bail!(
                "--worktrees is a repo's, and --root adds a tree of them: add the repo on its own for --worktrees"
            );
        }
        // Keep what was added one by one, now that a root joins it.
        let added = read_added(ctx)?;
        write_list(ctx, HOST_KEY_ADDED, &added)?;
        let mut roots = read_roots(ctx)?;
        if roots.contains(&dir) {
            refresh_scope(ctx)?;
            return ctx.write_out(&format!("{dir} is already a dream root.\n"));
        }
        roots.push(dir.clone());
        roots.sort();
        write_list(ctx, HOST_KEY_ROOTS, &roots)?;
        refresh_scope(ctx)?;
        let n = root_projects(&dir)
            .iter()
            .filter(|p| !excluded.contains(*p))
            .count();
        return ctx.write_out(&format!(
            "Added {dir} as a dream root: its {n} projects are in scope (agent dream scope list shows them).\n"
        ));
    }
    if !args.worktrees.is_empty() {
        let prefix = &args.worktrees;
        if !Path::new(prefix).is_absolute() || prefix.contains('*') {
            anyhow::bail!(
                "--worktrees takes an absolute path prefix, like /var/tmp/app-wt- (no *), not {prefix:?}"
            );
        }
        let mut wt = read_worktrees(ctx)?;
        wt.retain(|_, d| *d != dir);
        wt.insert(prefix.clone(), dir.clone());
        write_worktrees(ctx, &wt)?;
    }
    let mut added = read_added(ctx)?;
    if added.contains(&dir) {
        if !args.worktrees.is_empty() {
            return ctx.write_out(&format!(
                "{dir} is in the dream scope; its worktrees are under {}.\n",
                args.worktrees
            ));
        }
        return ctx.write_out(&format!("{dir} is already in the dream scope.\n"));
    }
    added.push(dir.clone());
    added.sort();
    if read_roots(ctx)?.is_empty() && read_list(ctx, HOST_KEY_ADDED)?.is_none() {
        write_scope(ctx, &added)?;
    } else {
        write_list(ctx, HOST_KEY_ADDED, &added)?;
        refresh_scope(ctx)?;
    }
    ctx.write_out(&format!("Added {dir} to the dream scope.\n"))
}

pub const SCOPE_REMOVE: Doc = Doc {
    use_line: "remove <dir>",
    short: "Remove a directory from the dream scope",
    long: r#"Remove takes a directory out of the dream scope: later dreams leave its
sessions out. What earlier dreams wrote stays. Given a root, it removes the
root (its folders leave the scope, but those added on their own); given a
folder a root holds (an archived project, say), it takes that folder out
and keeps it out (host state dream.scope.excluded) until scope add puts it
back."#,
    example: "  agent dream scope remove ~/src/app",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

pub fn scope_remove_def() -> Def {
    leaf!(SCOPE_REMOVE, ScopeDirArgs, run_scope_remove)
}

pub fn run_scope_remove(ctx: &Ctx, args: &ScopeDirArgs) -> anyhow::Result<()> {
    let dir = scope_dir(&args.args[0])?;
    let mut roots = read_roots(ctx)?;
    if roots.contains(&dir) {
        roots.retain(|r| *r != dir);
        write_list(ctx, HOST_KEY_ROOTS, &roots)?;
        refresh_scope(ctx)?;
        return ctx.write_out(&format!("Removed the dream root {dir}.\n"));
    }
    let mut added = read_added(ctx)?;
    let before = added.len();
    added.retain(|d| *d != dir);
    // A root's folder is taken out for good (an archived project): the
    // root would bring it back at the next refresh otherwise. scope add
    // puts it back.
    if let Some(root) = roots.iter().find(|r| root_projects(r).contains(&dir)) {
        let mut excluded = read_list(ctx, HOST_KEY_EXCLUDED)?.unwrap_or_default();
        if excluded.contains(&dir) && added.len() == before {
            anyhow::bail!(
                "{dir} isn't in the dream scope: it was taken out already (agent dream scope add {dir} puts it back)"
            );
        }
        if !excluded.contains(&dir) {
            excluded.push(dir.clone());
            excluded.sort();
            write_list(ctx, HOST_KEY_EXCLUDED, &excluded)?;
        }
        if added.len() != before {
            write_list(ctx, HOST_KEY_ADDED, &added)?;
        }
        refresh_scope(ctx)?;
        forget_worktrees(ctx, &dir)?;
        return ctx.write_out(&format!(
            "Removed {dir} from the dream scope: a folder of the root {root}, it stays out until agent dream scope add {dir}.\n"
        ));
    }
    if added.len() == before {
        anyhow::bail!("{dir} isn't in the dream scope (agent dream scope list shows it)");
    }
    if read_roots(ctx)?.is_empty() && read_list(ctx, HOST_KEY_ADDED)?.is_none() {
        write_scope(ctx, &added)?;
    } else {
        write_list(ctx, HOST_KEY_ADDED, &added)?;
        refresh_scope(ctx)?;
    }
    forget_worktrees(ctx, &dir)?;
    ctx.write_out(&format!("Removed {dir} from the dream scope.\n"))
}

/// Drops the worktree prefixes recorded for dir, a project leaving scope.
fn forget_worktrees(ctx: &Ctx, dir: &str) -> anyhow::Result<()> {
    let mut wt = read_worktrees(ctx)?;
    let had = wt.len();
    wt.retain(|_, d| *d != dir);
    if wt.len() != had {
        write_worktrees(ctx, &wt)?;
    }
    Ok(())
}

pub const SCOPE_LIST: Doc = Doc {
    use_line: "list",
    short: "List the directories in the dream scope",
    long: "List prints the directories in the dream scope, one per line.",
    example: "  agent dream scope list\n  agent dream scope list --json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ScopeListArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn scope_list_def() -> Def {
    leaf!(SCOPE_LIST, ScopeListArgs, run_scope_list)
}

pub fn run_scope_list(ctx: &Ctx, args: &ScopeListArgs) -> anyhow::Result<()> {
    let scope = refresh_scope(ctx)?;
    if args.json {
        return ctx.write_out(&format!("{}\n", gojson::marshal(&scope)?));
    }
    if scope.is_empty() {
        return ctx.write_out(NO_SCOPE);
    }
    let wt = read_worktrees(ctx)?;
    let roots = read_roots(ctx)?;
    let mut out = String::new();
    for r in &roots {
        out += &format!("{r}/*  (a root: each folder under it, but hidden and skipped ones)\n");
    }
    for d in &scope {
        out += d;
        if let Some(r) = roots
            .iter()
            .find(|r| Path::new(d).parent() == Some(Path::new(r.as_str())))
        {
            out += &format!("  (under the root {r})");
        }
        for (prefix, _) in wt.iter().filter(|(_, root)| *root == d) {
            out += &format!("  (worktrees under {prefix})");
        }
        out.push('\n');
    }
    for d in read_list(ctx, HOST_KEY_EXCLUDED)?.unwrap_or_default() {
        out += &format!("{d}  (taken out of its root; agent dream scope add {d} puts it back)\n");
    }
    ctx.write_out(&out)
}
