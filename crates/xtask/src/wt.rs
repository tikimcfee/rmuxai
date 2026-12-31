//! Worktrees with a cargo target directory of their own, seeded from a warm one.
//!
//! `wt start NAME` makes `<parent>/<repo>-wt-NAME` on a new branch NAME and copies the seed
//! target (copy-on-write where the filesystem can) to `/var/tmp/<repo>-wt-NAME-target`, and the
//! vendored crates' to `...-target-vendor`. `wt clean NAME` takes all of it away again, and keeps
//! the branch unless origin/main has everything on it.

use crate::run::{capture, run as run_program};
use clap::Subcommand;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{fs, io};

const TARGET_ROOT: &str = "/var/tmp";

#[derive(Subcommand, Debug)]
pub enum WtCmd {
    /// Create a worktree, its branch and its seeded target directory; prints the `cd` and
    /// `export CARGO_TARGET_DIR` lines to paste.
    Start {
        name: String,
        /// What to branch from (default: origin/main, fetched first).
        base: Option<String>,
        /// Target directory to copy (default: /var/tmp/<repo>-target).
        #[arg(long, value_name = "DIR")]
        seed: Option<PathBuf>,
    },
    /// Remove a worktree and its target directories, and its branch when origin/main has it.
    Clean {
        name: String,
        /// Remove it with uncommitted changes in it.
        #[arg(long)]
        force: bool,
    },
}

/// The main checkout and where a worktree's parts go.
struct Repo {
    main: PathBuf,
    name: String,
    target_root: PathBuf,
}

/// One worktree's name and paths, whether or not they exist.
struct Worktree {
    branch: String,
    dir: PathBuf,
    target: PathBuf,
    vendor_target: PathBuf,
}

fn git(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(dir);
    cmd
}

fn exists(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}

/// A directory name and a branch name at once, so stricter than git is.
fn check_name(name: &str) -> Result<(), String> {
    let ok = name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
        && !name.contains("..")
        && !name.ends_with('.')
        && !name.ends_with(".lock");
    if ok {
        Ok(())
    } else {
        Err(format!(
            "invalid worktree name {name:?}: letters, digits, '.', '_' and '-', starting with a \
             letter or digit, with no '..' and no '.' or '.lock' at the end"
        ))
    }
}

/// `path` as a word of a shell command.
fn quoted(path: &Path) -> String {
    let text = path.display().to_string();
    if text
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "/._-+,@".contains(c))
    {
        text
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// Copies a directory tree with its times, sharing blocks where the filesystem can.
pub(crate) fn clone_tree(src: &Path, dst: &Path) -> Result<(), String> {
    let src = fs::canonicalize(src).map_err(|e| format!("{}: {e}", src.display()))?;
    let cp =
        |flags: &[&str]| run_program(Command::new("cp").args(flags).arg("--").args([&src, dst]));
    if !cfg!(target_os = "macos") {
        return cp(&["-a", "--reflink=auto"]);
    }
    cp(&["-a", "-c"]).or_else(|e| {
        eprintln!("xtask: {e}; copying without clones");
        remove_tree(dst)?;
        cp(&["-a"])
    })
}

/// Removes `incremental/` directories inside a freshly cloned target dir (at depth 1
/// `<target>/<profile>/incremental` and depth 2 `<target>/<triple>/<profile>/incremental`)
/// so a worktree does not inherit multi-GB stale incremental sessions from the seed.
pub(crate) fn strip_incremental_dirs(target: &Path) -> Result<(), String> {
    let Ok(entries) = fs::read_dir(target) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let direct = path.join("incremental");
        if direct.is_dir() && !direct.is_symlink() {
            remove_tree(&direct)?;
        }
        if let Ok(sub_entries) = fs::read_dir(&path) {
            for sub in sub_entries.flatten() {
                if !sub.file_type().is_ok_and(|t| t.is_dir()) {
                    continue;
                }
                let nested = sub.path().join("incremental");
                if nested.is_dir() && !nested.is_symlink() {
                    remove_tree(&nested)?;
                }
            }
        }
    }
    Ok(())
}

fn remove_tree(dir: &Path) -> Result<bool, String> {
    match fs::remove_dir_all(dir) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("cannot remove {}: {e}", dir.display())),
    }
}

impl Repo {
    /// The repository `from` is in; from a worktree, its main checkout.
    fn of(from: &Path, target_root: &Path) -> Result<Self, String> {
        let listed = capture(git(from).args(["worktree", "list", "--porcelain"]))
            .map_err(|_| "run this inside a git checkout or one of its worktrees".to_owned())?;
        let mut lines = listed.lines();
        let main = lines
            .next()
            .and_then(|line| line.strip_prefix("worktree "))
            .map(PathBuf::from)
            .ok_or("git worktree list names no main checkout")?;
        if lines.next() == Some("bare") {
            return Err("the main repository is bare: it has no checkout to start from".to_owned());
        }
        let name = main
            .file_name()
            .ok_or("the main checkout is /")?
            .to_string_lossy()
            .into_owned();
        Ok(Self {
            main,
            name,
            target_root: target_root.to_path_buf(),
        })
    }

    fn worktree(&self, name: &str) -> Result<Worktree, String> {
        check_name(name)?;
        let folder = format!("{}-wt-{name}", self.name);
        Ok(Worktree {
            branch: name.to_owned(),
            dir: self.main.with_file_name(&folder),
            target: self.target_root.join(format!("{folder}-target")),
            vendor_target: self.target_root.join(format!("{folder}-target-vendor")),
        })
    }

    fn git(&self, args: &[&str]) -> Command {
        let mut cmd = git(&self.main);
        cmd.args(args);
        cmd
    }

    /// Whether a git question with a yes-or-no exit status is answered yes.
    fn asks(&self, args: &[&str]) -> bool {
        self.git(args).output().is_ok_and(|o| o.status.success())
    }

    fn has_ref(&self, name: &str) -> bool {
        self.asks(&["show-ref", "--verify", "--quiet", name])
    }

    fn is_registered(&self, dir: &Path) -> Result<bool, String> {
        let real = |p: &Path| fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        let listed = capture(&mut self.git(&["worktree", "list", "--porcelain"]))?;
        Ok(listed
            .lines()
            .filter_map(|line| line.strip_prefix("worktree "))
            .any(|path| real(Path::new(path)) == real(dir)))
    }

    /// The branch the main checkout is on, and the remote's default one (main or master when the
    /// remote does not say), are never deleted.
    fn is_protected(&self, branch: &str) -> bool {
        let head = |of: &str| {
            capture(&mut self.git(&["symbolic-ref", "--quiet", "--short", of]))
                .ok()
                .map(|name| name.trim().to_owned())
        };
        head("HEAD").as_deref() == Some(branch)
            || match head("refs/remotes/origin/HEAD") {
                Some(default) => default.strip_prefix("origin/") == Some(branch),
                None => matches!(branch, "main" | "master"),
            }
    }

    fn start(
        &self,
        name: &str,
        base: Option<&str>,
        seed: Option<&Path>,
        out: &mut dyn Write,
    ) -> Result<(), String> {
        let wt = self.worktree(name)?;
        let base = base.unwrap_or("origin/main");
        if base.is_empty() || base.starts_with('-') {
            return Err(format!("invalid base {base:?}"));
        }
        if self.has_ref(&format!("refs/heads/{name}")) {
            return Err(format!("branch {name} already exists"));
        }
        if self.is_registered(&wt.dir)? {
            return Err(format!("worktree {} already exists", wt.dir.display()));
        }
        for path in [&wt.dir, &wt.target, &wt.vendor_target] {
            if exists(path) {
                return Err(format!("{} already exists", path.display()));
            }
        }
        if base.starts_with("origin/") {
            run_program(&mut self.git(&["fetch", "origin"]))?;
        }
        let commit = format!("{base}^{{commit}}");
        if !self.asks(&["rev-parse", "--verify", "--quiet", &commit]) {
            return Err(format!("{base} is no commit"));
        }

        // Seeded before the worktree is added, for two reasons: a failed copy leaves no worktree
        // or branch, and git then writes every file later than anything in the seed, so cargo
        // rebuilds the workspace's own crates (a unit it finds fresh keeps the seed checkout's
        // path in its `env!()`s) and reuses only the third-party ones.
        let seed = seed.map_or_else(
            || self.target_root.join(format!("{}-target", self.name)),
            Path::to_path_buf,
        );
        let mut vendor_seed = seed.clone().into_os_string();
        vendor_seed.push("-vendor");
        let pairs = [
            (seed.as_path(), &wt.target),
            (Path::new(&vendor_seed), &wt.vendor_target),
        ];
        let made = pairs
            .iter()
            .filter(|(from, _)| from.is_dir())
            .try_for_each(|(from, to)| {
                clone_tree(from, to)?;
                strip_incremental_dirs(to)
            })
            .and_then(|()| {
                run_program(
                    self.git(&["worktree", "add", "-b", name, "--"])
                        .arg(&wt.dir)
                        .arg(base),
                )
            });
        if let Err(e) = made {
            for (_, copy) in pairs {
                remove_tree(copy)?;
            }
            return Err(e);
        }

        let mut say = |line: String| writeln!(out, "{line}").map_err(|e| e.to_string());
        for (from, to) in pairs {
            if from.is_dir() {
                say(format!("Seeded {} from {}", to.display(), from.display()))?;
            }
        }
        if !seed.is_dir() {
            say(format!("No seed at {}: a cold build", seed.display()))?;
        }
        say(format!("cd {}", quoted(&wt.dir)))?;
        say(format!("export CARGO_TARGET_DIR={}", quoted(&wt.target)))
    }

    /// Deletes `wt`'s branch if that loses nothing, and says what became of it.
    fn retire_branch(&self, wt: &Worktree, was_on: Option<&str>) -> String {
        let branch = &wt.branch;
        let full = format!("refs/heads/{branch}");
        let origin_main = "refs/remotes/origin/main";
        if !self.has_ref(&full) {
            format!("Branch already absent: {branch}")
        } else if self.is_protected(branch) {
            format!("Kept protected branch {branch}")
        } else if was_on.is_none() {
            format!("Kept branch {branch} (it had no worktree)")
        } else if was_on != Some(&full) {
            format!("Kept branch {branch} (the worktree was not on it)")
        } else if self.has_ref(origin_main)
            && !self.asks(&["merge-base", "--is-ancestor", &full, origin_main])
        {
            format!("Kept branch {branch} (not merged into origin/main)")
        } else if self.asks(&["branch", "-d", "--", branch]) {
            format!(
                "Deleted merged branch: {branch}\nIts remote is not touched; if it was pushed: \
                 git push origin --delete {branch}"
            )
        } else {
            format!("Kept branch {branch} (not merged into the current HEAD)")
        }
    }

    fn clean(&self, name: &str, force: bool, out: &mut dyn Write) -> Result<(), String> {
        let wt = self.worktree(name)?;
        let registered = self.is_registered(&wt.dir)?;
        if !registered && exists(&wt.dir) {
            return Err(format!(
                "{} is not a worktree of this repository",
                wt.dir.display()
            ));
        }
        let targets = [&wt.target, &wt.vendor_target];
        if !registered
            && !self.has_ref(&format!("refs/heads/{name}"))
            && !targets.iter().any(|t| exists(t))
        {
            return Err(format!(
                "nothing to clean for {name}: no worktree, branch or target directory"
            ));
        }
        let mut say = |line: String| writeln!(out, "{line}").map_err(|e| e.to_string());

        let mut was_on = None;
        if registered {
            was_on = Some(String::new());
            if wt.dir.is_dir() {
                let head = git(&wt.dir)
                    .args(["symbolic-ref", "--quiet", "HEAD"])
                    .output();
                let head = head.map_err(|e| format!("cannot run git: {e}"))?;
                was_on = Some(String::from_utf8_lossy(&head.stdout).trim().to_owned());
                let changes = capture(git(&wt.dir).args(["status", "--porcelain"]))?;
                if !force && !changes.is_empty() {
                    return Err(format!(
                        "{} has uncommitted changes (commit or stash them, or pass --force)",
                        wt.dir.display()
                    ));
                }
            }
            let mut remove = self.git(&["worktree", "remove"]);
            if force {
                remove.arg("--force");
            }
            run_program(remove.arg("--").arg(&wt.dir))?;
            say(format!("Removed worktree: {}", wt.dir.display()))?;
        }
        say(self.retire_branch(&wt, was_on.as_deref()))?;
        for target in targets {
            if remove_tree(target)? {
                say(format!("Removed target dir: {}", target.display()))?;
            }
        }
        Ok(())
    }
}

pub fn run(cmd: WtCmd) -> Result<(), String> {
    // The worktree being removed may be the current directory: git runs in the main checkout.
    let here = std::env::current_dir().map_err(|e| format!("no current directory: {e}"))?;
    let repo = Repo::of(&here, Path::new(TARGET_ROOT))?;
    let mut out = io::stdout();
    match cmd {
        WtCmd::Start { name, base, seed } => {
            let seed = seed.map(|s| here.join(s));
            repo.start(&name, base.as_deref(), seed.as_deref(), &mut out)
        }
        WtCmd::Clean { name, force } => repo.clean(&name, force, &mut out),
    }
}

#[cfg(test)]
#[path = "wt_tests.rs"]
mod tests;
