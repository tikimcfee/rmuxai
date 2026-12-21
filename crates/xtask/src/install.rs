//! Installs built binaries over the ones this machine runs.
//!
//! `agent`'s store, `.rmuxai/`, lives beside the real file, so a second install location would
//! also be a second, empty store: the default is wherever the `agent` on PATH really is, through
//! any symlink, else `~/.local/bin`. The hooks run `agent` on every event, and a rename never
//! shows them a half-written file.

use crate::release::{AGENT_BINS, Machine, TOOL_BINS};
use crate::run::replace_file;
use clap::Args;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Args, Debug)]
pub struct InstallArgs {
    /// Install the standalone helpers instead of `agent` and `agent-busd`.
    #[arg(long)]
    pub tools: bool,
    /// Where the built binaries are.
    #[arg(long, value_name = "DIR", default_value = "bin")]
    pub from: PathBuf,
    /// Where they go (default: beside the `agent` on PATH, else ~/.local/bin).
    #[arg(long, value_name = "DIR")]
    pub bindir: Option<PathBuf>,
}

/// The directory the `agent` on `path` really is in.
fn installed_dir(path: &std::ffi::OsStr) -> Option<PathBuf> {
    std::env::split_paths(path)
        .map(|dir| dir.join("agent"))
        .find(|agent| agent.is_file())
        .and_then(|agent| fs::canonicalize(agent).ok())
        .and_then(|agent| agent.parent().map(Path::to_path_buf))
}

/// Puts `src` at `dst`. With `keep`, a different binary there is kept as `<name>.prev`, one copy
/// only: installing the same binary again leaves the older `.prev`.
fn put(src: &Path, dst: &Path, keep: bool) -> Result<(), String> {
    let read =
        |path: &Path| fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()));
    if keep && dst.is_file() && read(src)? != read(dst)? {
        let mut prev = dst.file_name().unwrap_or_default().to_owned();
        prev.push(".prev");
        replace_file(dst, &dst.with_file_name(prev))?;
    }
    replace_file(src, dst)
}

pub fn install(args: &InstallArgs) -> Result<(), String> {
    let (bins, keep): (&[&str], bool) = if args.tools {
        (&TOOL_BINS, false)
    } else {
        (&AGENT_BINS, true)
    };
    let sources: Vec<PathBuf> = bins.iter().map(|bin| args.from.join(bin)).collect();
    if let Some(missing) = sources.iter().find(|src| !src.is_file()) {
        let first = if cfg!(target_os = "macos") && !args.tools {
            "make macos (it builds and signs it)"
        } else {
            "the build"
        };
        return Err(format!("no {}: run {first} first", missing.display()));
    }
    // They may be an older build's.
    Machine::discover()?.read_back(&sources)?;
    let bindir = args
        .bindir
        .clone()
        .or_else(|| installed_dir(&std::env::var_os("PATH")?))
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".local/bin")))
        .ok_or("no agent on PATH and no HOME: name a directory with --bindir")?;
    fs::create_dir_all(&bindir).map_err(|e| format!("cannot create {}: {e}", bindir.display()))?;
    for (src, bin) in sources.iter().zip(bins) {
        put(src, &bindir.join(bin), keep)?;
        println!("installed {}", bindir.join(bin).display());
    }
    if keep {
        println!(
            "store: {}; a binary this replaced is beside it as <name>.prev",
            bindir.join(".rmuxai").display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    #[test]
    fn a_replaced_binary_is_kept_once() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("src"), dir.path().join("agent"));
        let prev = dir.path().join("agent.prev");
        let build = |text: &str| {
            fs::write(&src, text).unwrap();
            fs::set_permissions(&src, fs::Permissions::from_mode(0o755)).unwrap();
        };
        build("one");
        put(&src, &dst, true).unwrap();
        assert!(!prev.exists(), "nothing was replaced");
        build("two");
        put(&src, &dst, true).unwrap();
        put(&src, &dst, true).unwrap();
        assert_eq!(fs::read_to_string(&dst).unwrap(), "two");
        assert_eq!(fs::read_to_string(&prev).unwrap(), "one");
        assert_eq!(dst.metadata().unwrap().permissions().mode() & 0o777, 0o755);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);
    }

    #[test]
    fn the_install_goes_where_the_agent_on_path_really_is() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let (real, links) = (root.join("real"), root.join("links"));
        fs::create_dir_all(&real).unwrap();
        fs::create_dir_all(&links).unwrap();
        fs::write(real.join("agent"), "").unwrap();
        symlink(real.join("agent"), links.join("agent")).unwrap();
        let path = std::env::join_paths([root.join("none"), links]).unwrap();
        assert_eq!(installed_dir(&path), Some(real));
        assert_eq!(installed_dir(root.join("none").as_os_str()), None);
    }
}
