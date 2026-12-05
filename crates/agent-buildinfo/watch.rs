use std::path::{Path, PathBuf};
use std::process::Command;

pub fn git_raw(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub fn git(dir: &Path, args: &[&str]) -> Option<String> {
    git_raw(dir, args)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Returns the existing git metadata files that `build.rs` should watch so it
/// reruns when HEAD moves (a commit, a checkout) or the index changes (an add),
/// so the revision and the dirty flag follow the tree.
///
/// An edit not yet added doesn't rerun the script: rerunning on every build
/// would rerun the script and relink `agent` on every build, and an unstaged
/// edit can't be seen without running `git status` each time. So a build from
/// a tree with only unstaged edits can still claim to be clean.
///
/// Only watches what this checkout's HEAD actually reads so another worktree's
/// `git fetch` or `packed-refs` rewrite doesn't invalidate this build:
/// - detached HEAD: `HEAD` itself holds the revision, so skip `packed-refs`.
/// - symbolic HEAD (a branch): watch the loose ref if it exists. When the loose
///   ref is absent (a packed-only branch), watch `packed-refs` and the loose
///   ref's nearest existing ancestor directory under `refs/heads/` so an
///   index-preserving ref move (`commit --amend -m`, `reset --soft`,
///   `commit --allow-empty`) that creates the loose ref still triggers a rerun.
pub fn watch_paths(dir: &Path) -> Vec<PathBuf> {
    let abs = |p: String| {
        let p = PathBuf::from(p);
        if p.is_absolute() { p } else { dir.join(p) }
    };
    let Some(git_dir) = git(dir, &["rev-parse", "--git-dir"]).map(abs) else {
        return Vec::new();
    };
    let common = git(dir, &["rev-parse", "--git-common-dir"])
        .map(abs)
        .unwrap_or_else(|| git_dir.clone());
    let mut watch = vec![git_dir.join("HEAD"), git_dir.join("index")];
    if let Some(head_ref) = git(dir, &["symbolic-ref", "-q", "HEAD"]) {
        let loose = common.join(head_ref);
        if loose.exists() {
            watch.push(loose);
        } else {
            watch.push(common.join("packed-refs"));
            let refs_heads = common.join("refs/heads");
            let mut anc = loose.parent();
            while let Some(parent) = anc {
                if !parent.starts_with(&refs_heads) {
                    break;
                }
                if parent.exists() {
                    watch.push(parent.to_path_buf());
                    break;
                }
                anc = parent.parent();
            }
        }
    }
    watch.into_iter().filter(|p| p.exists()).collect()
}
