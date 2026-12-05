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
/// without watching `packed-refs` unless HEAD is a packed-only branch:
/// - detached HEAD: `HEAD` itself holds the revision, so skip `packed-refs`.
/// - symbolic HEAD (a branch): watch the loose ref if it exists, and
///   `packed-refs` only when the loose ref doesn't exist (a packed-only branch).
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
        }
    }
    watch.into_iter().filter(|p| p.exists()).collect()
}
