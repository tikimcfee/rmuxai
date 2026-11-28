//! The undo for a dream (docs/DREAMING-SLEEP.md): a read-only btrfs
//! snapshot of the trees a dream may change, taken when it starts by the
//! root-owned helper `dream-snapshot` (packaging/dream-snapshot), which
//! nothing the dream runs can delete. This module reads the helper's
//! configuration, says what changed since a snapshot, and puts paths back
//! from one. Reading a snapshot needs no root: its directory is world
//! readable and its files keep their owners.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs::{self, Metadata};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{Context as _, bail};
use serde::Serialize;

/// Where the helper's configuration lives.
pub const CONF_PATH: &str = "/etc/dream-snapshot.conf";

/// Where the helper is installed; run through `sudo -n`.
pub const HELPER_PATH: &str = "/usr/local/sbin/dream-snapshot";

/// The helper's configuration: where snapshots go and what they cover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Config {
    pub dir: PathBuf,
    pub keep: u32,
    pub floor_gib: u64,
    /// (name, path), in the file's order.
    pub sources: Vec<(String, PathBuf)>,
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Config> {
        let text = fs::read_to_string(path).with_context(|| {
            format!(
                "dream snapshots aren't set up here: no {} (docs/DREAMING-SLEEP.md says how)",
                path.display()
            )
        })?;
        Config::parse(&text)
    }

    /// The same `key = value` lines the helper reads; `#` starts a comment.
    pub fn parse(text: &str) -> anyhow::Result<Config> {
        let mut dir = None;
        let mut keep = 3;
        let mut floor_gib = 100;
        let mut sources = Vec::new();
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let Some((k, v)) = line.split_once('=') else {
                bail!("not key = value: {line}");
            };
            let (k, v) = (k.trim(), v.trim());
            match k {
                "dir" => dir = Some(PathBuf::from(v)),
                "keep" => keep = v.parse().with_context(|| format!("keep = {v}"))?,
                "floor_gib" => floor_gib = v.parse().with_context(|| format!("floor_gib = {v}"))?,
                // The helper's own business.
                "owner" | "min_age_hours" => {}
                _ => match k.strip_prefix("source.") {
                    Some(name) if !name.is_empty() && v.starts_with('/') => {
                        sources.push((name.to_string(), PathBuf::from(v)))
                    }
                    _ => bail!("unknown key or bad source: {k} = {v}"),
                },
            }
        }
        let Some(dir) = dir else {
            bail!("no dir = <path>")
        };
        if sources.is_empty() {
            bail!("no source.<name> = <path>");
        }
        Ok(Config {
            dir,
            keep,
            floor_gib,
            sources,
        })
    }

    /// Snapshot `id`'s directory.
    pub fn snapshot_dir(&self, id: i64) -> PathBuf {
        self.dir.join(id.to_string())
    }

    /// The source a path lies in: its name, its root, and the path relative
    /// to that root (empty for the root itself). The path must be absolute
    /// and plain (no `..`).
    pub fn locate(&self, path: &Path) -> Option<(&str, &Path, PathBuf)> {
        if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
            return None;
        }
        self.sources
            .iter()
            .filter_map(|(name, root)| {
                path.strip_prefix(root)
                    .ok()
                    .map(|rel| (name.as_str(), root.as_path(), rel.to_path_buf()))
            })
            .max_by_key(|(_, root, _)| root.as_os_str().len())
    }
}

/// When the helper says snapshot `id` was taken (its `taken` file), if it
/// says.
pub fn taken_at(conf: &Config, id: i64) -> Option<String> {
    fs::read_to_string(conf.snapshot_dir(id).join("taken"))
        .ok()
        .map(|s| s.trim().to_string())
}

/// Runs the helper through sudo with `args`, returning what it printed.
pub fn helper(args: &[&str]) -> anyhow::Result<String> {
    let out = Command::new("sudo")
        .arg("-n")
        .arg(HELPER_PATH)
        .args(args)
        .output()
        .context("couldn't run sudo")?;
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr = stderr.trim();
        if stderr.contains("a password is required") || stderr.contains("not allowed") {
            bail!(
                "sudo won't run {HELPER_PATH} without a password: its sudoers line isn't installed (docs/DREAMING-SLEEP.md)"
            );
        }
        bail!(
            "{}{}",
            stdout,
            if stderr.is_empty() {
                "dream-snapshot failed"
            } else {
                stderr
            }
        );
    }
    Ok(stdout)
}

// What changed.

/// How a path differs between a snapshot and now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Added,
    Deleted,
    Modified,
}

impl Kind {
    pub fn letter(self) -> char {
        match self {
            Kind::Added => 'A',
            Kind::Deleted => 'D',
            Kind::Modified => 'M',
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Change {
    pub kind: Kind,
    /// Relative to the source's root; a directory ends in `/` (added or
    /// deleted whole).
    pub path: String,
}

/// A git ref that moved: before and after are object ids, None when absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RefChange {
    pub name: String,
    pub before: Option<String>,
    pub after: Option<String>,
}

/// A repository whose refs changed (its `.git` directory isn't listed file
/// by file).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RepoChange {
    /// The repository's directory, relative to the source's root ("" for
    /// the root).
    pub path: String,
    pub refs: Vec<RefChange>,
}

/// What changed in one source since its snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TreeChanges {
    pub name: String,
    pub files: Vec<Change>,
    pub repos: Vec<RepoChange>,
}

fn entries(dir: &Path) -> BTreeMap<OsString, Metadata> {
    let mut m = BTreeMap::new();
    if let Ok(rd) = fs::read_dir(dir) {
        for e in rd.flatten() {
            if let Ok(md) = fs::symlink_metadata(e.path()) {
                m.insert(e.file_name(), md);
            }
        }
    }
    m
}

/// The same file as it was: same inode, size, and change and modify times.
/// A snapshot keeps inode numbers and times, so an untouched file matches.
fn same(a: &Metadata, b: &Metadata) -> bool {
    a.file_type() == b.file_type()
        && a.ino() == b.ino()
        && a.size() == b.size()
        && (a.mtime(), a.mtime_nsec()) == (b.mtime(), b.mtime_nsec())
        && (a.ctime(), a.ctime_nsec()) == (b.ctime(), b.ctime_nsec())
}

fn join_rel(rel: &str, name: &str) -> String {
    if rel.is_empty() {
        name.to_string()
    } else {
        format!("{rel}/{name}")
    }
}

struct Walk<'a> {
    snap_dev: u64,
    live_dev: u64,
    out: &'a mut Vec<Change>,
    repos: &'a mut Vec<String>,
}

impl Walk<'_> {
    fn dir(&mut self, snap: &Path, live: &Path, rel: &str) {
        let a = entries(snap);
        let b = entries(live);
        let names: BTreeSet<&OsString> = a.keys().chain(b.keys()).collect();
        for name in names {
            let n = name.to_string_lossy();
            let r = join_rel(rel, &n);
            let (sa, sb) = (a.get(name), b.get(name));
            // A directory on another device is a subvolume of its own (build
            // output, kept out of snapshots), and in the snapshot an empty
            // stand-in for one: neither is compared.
            let other_dev =
                |m: Option<&Metadata>, dev| m.is_some_and(|m| m.is_dir() && m.dev() != dev);
            if other_dev(sa, self.snap_dev) || other_dev(sb, self.live_dev) {
                continue;
            }
            if n == ".git" && (sa.is_some_and(|m| m.is_dir()) || sb.is_some_and(|m| m.is_dir())) {
                self.repos.push(rel.to_string());
                continue;
            }
            match (sa, sb) {
                (Some(x), Some(y)) if x.is_dir() && y.is_dir() => {
                    self.dir(&snap.join(name), &live.join(name), &r)
                }
                (Some(x), Some(y)) => {
                    if !same(x, y) {
                        self.out.push(Change {
                            kind: Kind::Modified,
                            path: r,
                        });
                    }
                }
                (Some(x), None) => self.out.push(Change {
                    kind: Kind::Deleted,
                    path: if x.is_dir() { r + "/" } else { r },
                }),
                (None, Some(y)) => self.out.push(Change {
                    kind: Kind::Added,
                    path: if y.is_dir() { r + "/" } else { r },
                }),
                (None, None) => {}
            }
        }
    }
}

/// The refs of the repository whose git directory is `git_dir`, name to
/// object id: branches, tags and the rest, but not remote-tracking ones.
pub fn refs(git_dir: &Path) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    let Ok(out) = Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["for-each-ref", "--format=%(objectname) %(refname)"])
        .output()
    else {
        return m;
    };
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        if let Some((oid, name)) = line.split_once(' ')
            && !name.starts_with("refs/remotes/")
        {
            m.insert(name.to_string(), oid.to_string());
        }
    }
    m
}

fn ref_changes(
    before: &BTreeMap<String, String>,
    after: &BTreeMap<String, String>,
) -> Vec<RefChange> {
    let names: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    names
        .into_iter()
        .filter(|n| before.get(*n) != after.get(*n))
        .map(|n| RefChange {
            name: n.clone(),
            before: before.get(n).cloned(),
            after: after.get(n).cloned(),
        })
        .collect()
}

/// What changed in the tree at `live` since its snapshot at `snap`: files
/// added, deleted and modified (by anyone), and the refs of each repository
/// in it. Build output kept out of the snapshot (subvolumes of its own) and
/// the insides of `.git` directories aren't listed.
pub fn changes(name: &str, snap: &Path, live: &Path) -> anyhow::Result<TreeChanges> {
    let sm = fs::metadata(snap).with_context(|| format!("no snapshot at {}", snap.display()))?;
    let lm = fs::metadata(live).with_context(|| format!("{} is gone", live.display()))?;
    let mut files = Vec::new();
    let mut repo_dirs = Vec::new();
    Walk {
        snap_dev: sm.dev(),
        live_dev: lm.dev(),
        out: &mut files,
        repos: &mut repo_dirs,
    }
    .dir(snap, live, "");
    let mut repos = Vec::new();
    for rel in repo_dirs {
        let before = refs(&snap.join(&rel).join(".git"));
        let after = refs(&live.join(&rel).join(".git"));
        let moved = ref_changes(&before, &after);
        if !moved.is_empty() {
            repos.push(RepoChange {
                path: rel,
                refs: moved,
            });
        }
    }
    Ok(TreeChanges {
        name: name.to_string(),
        files,
        repos,
    })
}

// Putting things back.

/// What undoing one path does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Undo {
    /// The path now.
    pub live: PathBuf,
    /// The same path in the snapshot, when it was there.
    pub from: Option<PathBuf>,
    /// Where what is there now goes, when anything is.
    pub aside: Option<PathBuf>,
}

impl Undo {
    pub fn describe(&self) -> String {
        match (&self.from, &self.aside) {
            (Some(_), Some(a)) => format!(
                "{}: put back as it was; what is there now goes to {}",
                self.live.display(),
                a.display()
            ),
            (Some(_), None) => format!("{}: put back (it was deleted)", self.live.display()),
            (None, Some(a)) => format!(
                "{}: it wasn't there; it goes to {}",
                self.live.display(),
                a.display()
            ),
            (None, None) => format!("{}: nothing to do", self.live.display()),
        }
    }
}

/// Plans undoing `path` (absolute) from snapshot `id`. Nothing is lost:
/// what is there now is moved aside to `<path>.undone-<id>`, never deleted.
pub fn plan_undo(conf: &Config, id: i64, path: &Path) -> anyhow::Result<Undo> {
    let Some((name, root, rel)) = conf.locate(path) else {
        bail!(
            "{} isn't in a tree the snapshots cover ({})",
            path.display(),
            conf.sources
                .iter()
                .map(|(_, p)| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    };
    if rel.as_os_str().is_empty() {
        bail!(
            "undo puts back paths inside {root}, not the whole tree at once: name what's in it (agent dream undo {id} {root}/*)",
            root = root.display()
        );
    }
    let snap_root = conf.snapshot_dir(id).join(name);
    if !snap_root.is_dir() {
        bail!(
            "no snapshot {id} of {name} ({} isn't there)",
            snap_root.display()
        );
    }
    // A path inside build output kept out of snapshots has nothing to come
    // back from.
    let root_dev = fs::metadata(root)?.dev();
    let mut probe = path.to_path_buf();
    while !probe.exists() && probe.pop() {}
    if fs::metadata(&probe)?.dev() != root_dev {
        bail!(
            "{} is in build output, which snapshots leave out",
            path.display()
        );
    }
    let from = snap_root.join(&rel);
    let from = fs::symlink_metadata(&from).is_ok().then_some(from);
    let aside = if fs::symlink_metadata(path).is_ok() {
        let mut a = path.as_os_str().to_os_string();
        a.push(format!(".undone-{id}"));
        let a = PathBuf::from(a);
        if fs::symlink_metadata(&a).is_ok() {
            bail!(
                "{} is there from an earlier undo: look at it and move it first",
                a.display()
            );
        }
        Some(a)
    } else {
        None
    };
    if from.is_none() && aside.is_none() {
        bail!(
            "{} isn't there now and wasn't in snapshot {id}",
            path.display()
        );
    }
    Ok(Undo {
        live: path.to_path_buf(),
        from,
        aside,
    })
}

/// Subvolumes inside `dir` (not `dir` itself), relative to it, without
/// looking inside them.
fn subvolumes_in(dir: &Path) -> Vec<PathBuf> {
    let Ok(md) = fs::symlink_metadata(dir) else {
        return Vec::new();
    };
    if !md.is_dir() {
        return Vec::new();
    }
    let dev = md.dev();
    let mut found = Vec::new();
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        for (name, m) in entries(&dir.join(&rel)) {
            if !m.is_dir() {
                continue;
            }
            let r = rel.join(name);
            if m.dev() != dev {
                found.push(r);
            } else {
                stack.push(r);
            }
        }
    }
    found.sort();
    found
}

/// Does an undo. Returns a line for each build-output subvolume it moved
/// back from the aside copy into the restored tree.
pub fn apply_undo(u: &Undo) -> anyhow::Result<Vec<String>> {
    if let Some(a) = &u.aside {
        fs::rename(&u.live, a)
            .with_context(|| format!("couldn't move {} to {}", u.live.display(), a.display()))?;
    }
    let mut notes = Vec::new();
    if let Some(from) = &u.from {
        let st = Command::new("cp")
            .args(["-a", "--reflink=auto", "--"])
            .arg(from)
            .arg(&u.live)
            .status()
            .context("couldn't run cp")?;
        if !st.success() {
            bail!(
                "cp from {} failed; what was there is at {}",
                from.display(),
                u.aside
                    .as_deref()
                    .unwrap_or(Path::new("(nothing)"))
                    .display()
            );
        }
        // Build output in the aside copy goes back where it was, so an undo
        // doesn't cost a rebuild.
        if let Some(a) = &u.aside {
            for rel in subvolumes_in(a) {
                let dst = u.live.join(&rel);
                let empty = fs::read_dir(&dst).is_ok_and(|mut d| d.next().is_none());
                if empty && fs::remove_dir(&dst).is_ok() && fs::rename(a.join(&rel), &dst).is_ok() {
                    notes.push(format!("moved build output {} back", dst.display()));
                }
            }
        }
    }
    Ok(notes)
}

#[cfg(test)]
#[path = "snapshot_test.rs"]
mod tests;
