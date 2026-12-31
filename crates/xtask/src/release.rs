//! Release builds whose binaries name no path into the machine that built them.
//!
//! The panic locations of registry and git dependencies are absolute paths, so one installed
//! `agent` held the build user's home directory 1143 times and one `agent-busd` 803 (measured
//! 2026-12-21; none of them a path this code reads). Every release build here remaps the home
//! directory, cargo's home, this checkout and the target directory with `--remap-path-prefix`,
//! and the toolchain's own sources to the name its prebuilt standard library already gives them
//! (`/rustc/<commit hash>`; the release, for a toolchain built without one). The flags go in as
//! a `--config`: cargo joins `target.*.rustflags` with a host's own (a `build.rustflags` beside
//! one is dropped whole), while RUSTFLAGS in the environment would replace them, so it is unset
//! for these builds.
//!
//! Then each binary is read back, and nothing is copied when one still names where a source file
//! sits on this machine: cargo's `registry/` and `git/`, this checkout's `crates/` and `vendor/`,
//! the target directory, the toolchain's `library/`. It looks for those and not for the bare home
//! directory, because a short one is in every binary: built as root, `agent` holds "/root" in its
//! own `cli/root.rs`.

use crate::run::{capture, replace_file, run};
use crate::signing;
use clap::{Args, ValueEnum};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const AGENT_BINS: [&str; 2] = ["agent", "agent-busd"];
pub const TOOL_BINS: [&str; 3] = ["push-scan", "disk-sweep", "fleet-deploy"];
const ARM64_TARGET: &str = "aarch64-unknown-linux-musl";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum What {
    /// `agent` and `agent-busd` for this machine.
    Agent,
    /// The standalone helpers: `push-scan`, `disk-sweep`, `fleet-deploy`.
    Tools,
    /// `agent` and `agent-busd` with an embedded Info.plist and an Apple-issued signature: the
    /// process that dials the LAN needs both to hold its own Local Network permission.
    Macos,
    /// Static arm64 Linux `agent` and `agent-busd` (needs cargo-zigbuild).
    Arm64,
}

#[derive(Args, Debug)]
pub struct BuildArgs {
    pub what: What,
    /// Where the finished binaries go.
    #[arg(long, value_name = "DIR", default_value = "bin")]
    pub out: PathBuf,
    /// Cargo features of `agent` (with `agent` or `macos`), separated by spaces or commas.
    #[arg(long, value_name = "LIST", default_value = "")]
    pub features: String,
    /// macOS: codesign identity (default: the keychain's first valid one).
    #[arg(long, value_name = "IDENTITY")]
    pub identity: Option<String>,
}

/// The places on this machine a source file can sit.
pub struct Machine {
    home: PathBuf,
    cargo_home: PathBuf,
    checkout: PathBuf,
    target: PathBuf,
    /// The toolchain's own sources, when they are installed.
    rust_src: Option<PathBuf>,
    /// rustc's commit hash, or its release.
    rust_id: String,
}

/// What `rustc -vV` calls this toolchain.
fn rust_id(version: &str) -> Option<&str> {
    ["commit-hash: ", "release: "]
        .iter()
        .filter_map(|key| version.lines().find_map(|line| line.strip_prefix(key)))
        .map(str::trim)
        .find(|id| !id.is_empty() && *id != "unknown")
}

impl Machine {
    /// Without a home directory there is nothing to remap, and without rustc the toolchain's
    /// sources (Homebrew keeps them outside the home directory) would go in unremapped and
    /// unchecked, so both are errors.
    pub fn discover() -> Result<Self, String> {
        let var = |name: &str| std::env::var_os(name).filter(|v| !v.is_empty());
        let home = var("HOME")
            .map(PathBuf::from)
            .filter(|home| home.parent().is_some())
            .ok_or("HOME is unset or /, so there is no home directory to keep out of a binary")?;
        let checkout = PathBuf::from(
            capture(Command::new("git").args(["rev-parse", "--show-toplevel"]))?.trim_end(),
        );
        let rustc =
            |args: &[&str]| capture(Command::new("rustc").args(args).current_dir(&checkout));
        let version = rustc(&["-vV"])?;
        let rust_src =
            PathBuf::from(rustc(&["--print", "sysroot"])?.trim_end()).join("lib/rustlib/src/rust");
        Ok(Self {
            cargo_home: var("CARGO_HOME").map_or_else(|| home.join(".cargo"), PathBuf::from),
            target: checkout.join(var("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into())),
            rust_src: rust_src.is_dir().then_some(rust_src),
            rust_id: rust_id(&version)
                .ok_or("rustc -vV names no version")?
                .to_owned(),
            home,
            checkout,
        })
    }

    /// `--config` for the remapped build. rustc applies the last prefix that matches, so the
    /// widest path comes first.
    fn remap_config(&self) -> String {
        let mut pairs = vec![
            (self.home.as_path(), "~".to_owned()),
            (&self.cargo_home, "~/.cargo".to_owned()),
        ];
        if let Some(src) = &self.rust_src {
            pairs.push((src, format!("/rustc/{}", self.rust_id)));
        }
        pairs.push((&self.target, "target".to_owned()));
        pairs.push((&self.checkout, ".".to_owned()));
        let flags: Vec<String> = pairs
            .iter()
            .map(|(from, to)| {
                let flag = format!("--remap-path-prefix={}={to}", from.display());
                format!("\"{}\"", flag.replace('\\', "\\\\").replace('"', "\\\""))
            })
            .collect();
        format!("target.\"cfg(all())\".rustflags=[{}]", flags.join(", "))
    }

    /// The path prefixes no release binary may hold.
    fn source_prefixes(&self) -> Vec<String> {
        let dir = |path: PathBuf| format!("{}/", path.display());
        let mut found = vec![
            dir(self.cargo_home.join("registry")),
            dir(self.cargo_home.join("git")),
            dir(self.checkout.join("crates")),
            dir(self.checkout.join("vendor")),
            dir(self.target.clone()),
        ];
        found.extend(self.rust_src.as_ref().map(|src| dir(src.join("library"))));
        found
    }

    /// `Err` names each file that cannot be read or holds a source path, and what it holds.
    pub fn read_back(&self, files: &[PathBuf]) -> Result<(), String> {
        let prefixes = self.source_prefixes();
        for file in files {
            let bytes = fs::read(file)
                .map_err(|e| format!("cannot read {} to check it: {e}", file.display()))?;
            let held: BTreeSet<&str> = prefixes
                .iter()
                .filter(|p| memchr::memmem::find(&bytes, p.as_bytes()).is_some())
                .map(String::as_str)
                .collect();
            if !held.is_empty() {
                let held: Vec<&str> = held.into_iter().collect();
                return Err(format!(
                    "{} names where a source file sits on this machine: {}",
                    file.display(),
                    held.join(", ")
                ));
            }
        }
        Ok(())
    }

    /// A cargo release command with every path remapped.
    fn cargo(&self, subcommand: &str) -> Command {
        for name in ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"] {
            if std::env::var_os(name).is_some_and(|v| !v.is_empty()) {
                eprintln!("xtask: {name} is set and is not applied to a release build");
            }
        }
        let mut cmd = Command::new("cargo");
        cmd.current_dir(&self.checkout)
            .env_remove("RUSTFLAGS")
            .env_remove("CARGO_ENCODED_RUSTFLAGS")
            .env("CARGO_TARGET_DIR", &self.target)
            .args([
                subcommand,
                "--profile",
                "dist",
                "--config",
                &self.remap_config(),
            ]);
        cmd
    }
}

/// `--features agent/a,agent/b`, from a list with spaces or commas.
fn feature_flags(list: &str) -> Option<String> {
    let features: Vec<String> = list
        .split([' ', ','])
        .filter(|f| !f.is_empty())
        .map(|f| format!("agent/{f}"))
        .collect();
    (!features.is_empty()).then(|| format!("--features={}", features.join(",")))
}

/// zig, for cargo-zigbuild: uv puts it inside the tool's own environment, where cargo-zigbuild
/// does not look.
fn uv_zig(home: &Path) -> Option<PathBuf> {
    let mut dirs = vec![home.join(".local/share/uv/tools/cargo-zigbuild")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => dirs.push(path),
                Ok(kind) if kind.is_file() && path.file_name() == Some(OsStr::new("zig")) => {
                    return Some(path);
                }
                _ => {}
            }
        }
    }
    None
}

fn on_path(program: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|path| std::env::split_paths(&path).any(|dir| dir.join(program).is_file()))
}

fn macos_rustc_command(machine: &Machine, bin: &str, features: &str, plist: &Path) -> Command {
    let mut cmd = machine.cargo("rustc");
    cmd.args(["-p", bin, "--bin", bin]);
    if bin == "agent" {
        cmd.args(feature_flags(features));
    }
    cmd.args(["--", "-C"]).arg(format!(
        "link-arg=-Wl,-sectcreate,__TEXT,__info_plist,{}",
        plist.display()
    ));
    cmd
}

/// Builds `args.what`, reads the binaries back, and only then copies them out.
pub fn build(args: &BuildArgs) -> Result<(), String> {
    let machine = Machine::discover()?;
    let mut from = machine.target.join("dist");
    let bins: &[&str] = match args.what {
        What::Tools => &TOOL_BINS,
        _ => &AGENT_BINS,
    };
    let packages = bins.iter().flat_map(|bin| ["-p", bin]);
    match args.what {
        What::Agent | What::Tools => {
            let features = feature_flags(&args.features).filter(|_| args.what == What::Agent);
            run(machine.cargo("build").args(packages).args(features))?;
        }
        What::Macos => {
            if !cfg!(target_os = "macos") {
                return Err("a macOS build needs a Mac: its linker and codesign".to_owned());
            }
            let plist = machine.checkout.join("packaging/macos/Info.plist");
            for bin in bins {
                run(&mut macos_rustc_command(
                    &machine,
                    bin,
                    &args.features,
                    &plist,
                ))?;
            }
        }
        What::Arm64 => {
            let mut cargo = machine.cargo("zigbuild");
            if std::env::var_os("CARGO_ZIGBUILD_ZIG_PATH").is_none() && !on_path("zig") {
                cargo.envs(uv_zig(&machine.home).map(|zig| ("CARGO_ZIGBUILD_ZIG_PATH", zig)));
            }
            run(cargo.args(packages).args(["--target", ARM64_TARGET]))?;
            from = machine.target.join(ARM64_TARGET).join("dist");
        }
    }

    let built: Vec<PathBuf> = bins.iter().map(|bin| from.join(bin)).collect();
    machine.read_back(&built)?;
    // Signed before they are copied, so an unsigned binary never reaches the output directory,
    // where `make install` would take it.
    if args.what == What::Macos {
        let identity = signing::identity(args.identity.as_deref())?;
        for bin in &built {
            signing::sign(bin, &identity)?;
        }
    }
    fs::create_dir_all(&args.out)
        .map_err(|e| format!("cannot create {}: {e}", args.out.display()))?;
    let copied: Vec<PathBuf> = bins.iter().map(|bin| args.out.join(bin)).collect();
    for (src, dst) in built.iter().zip(&copied) {
        replace_file(src, dst)?;
    }
    for bin in &copied {
        println!("built {}", bin.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn machine() -> Machine {
        Machine {
            home: "/srv/me".into(),
            cargo_home: "/srv/me/.cargo".into(),
            checkout: "/srv/me/repo".into(),
            target: "/var/tmp/repo-target".into(),
            rust_src: Some("/opt/rust/lib/rustlib/src/rust".into()),
            rust_id: "abc123".to_owned(),
        }
    }

    /// A file holding one source path of each kind is refused; the same paths remapped pass.
    #[test]
    fn a_binary_that_names_a_source_path_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("bin");
        let clean = "/root/cli ~/.cargo/registry/src/x.rs ./crates/a.rs target/x.rs /rustc/abc123/library/a.rs /srv/me";
        fs::write(&file, clean).unwrap();
        machine().read_back(std::slice::from_ref(&file)).unwrap();
        for source in [
            "/srv/me/.cargo/registry/src/x/lib.rs",
            "/srv/me/.cargo/git/checkouts/x/lib.rs",
            "/srv/me/repo/crates/agent/src/main.rs",
            "/srv/me/repo/vendor/zenoh/src/lib.rs",
            "/var/tmp/repo-target/release/build/x/out/gen.rs",
            "/opt/rust/lib/rustlib/src/rust/library/core/src/lib.rs",
        ] {
            // Not UTF-8, as a binary is not.
            let bytes = [b"\xff\0", source.as_bytes(), b"\0\xfe"].concat();
            fs::write(&file, bytes).unwrap();
            let refused = machine()
                .read_back(std::slice::from_ref(&file))
                .unwrap_err();
            assert!(refused.contains("names where a source file"), "{source}");
        }
        let missing = machine().read_back(&[dir.path().join("none")]);
        assert!(missing.unwrap_err().contains("cannot read"));
    }

    #[test]
    fn the_widest_path_is_remapped_first() {
        assert_eq!(
            machine().remap_config(),
            "target.\"cfg(all())\".rustflags=[\"--remap-path-prefix=/srv/me=~\", \
             \"--remap-path-prefix=/srv/me/.cargo=~/.cargo\", \
             \"--remap-path-prefix=/opt/rust/lib/rustlib/src/rust=/rustc/abc123\", \
             \"--remap-path-prefix=/var/tmp/repo-target=target\", \
             \"--remap-path-prefix=/srv/me/repo=.\"]"
        );
    }

    #[test]
    fn a_toolchain_is_named_by_its_commit_or_its_release() {
        let rustup = "rustc 1.98.0\ncommit-hash: 88d9e12ae\nrelease: 1.98.0\n";
        assert_eq!(rust_id(rustup), Some("88d9e12ae"));
        assert_eq!(
            rust_id("commit-hash: unknown\nrelease: 1.98.0\n"),
            Some("1.98.0")
        );
        assert_eq!(rust_id(""), None);
    }

    #[test]
    fn features_are_the_agents_own() {
        assert_eq!(
            feature_flags("embed other,third").as_deref(),
            Some("--features=agent/embed,agent/other,agent/third")
        );
        assert_eq!(feature_flags(" "), None);
    }

    #[test]
    fn macos_rustc_passes_agent_features_only_to_agent_before_rustc_separator() {
        let m = machine();
        let plist = Path::new("/srv/me/repo/packaging/macos/Info.plist");
        let argv = |bin: &str, features: &str| -> Vec<String> {
            macos_rustc_command(&m, bin, features, plist)
                .get_args()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        };

        let agent_embed = argv("agent", "embed");
        let feat_pos = agent_embed
            .iter()
            .position(|a| a == "--features=agent/embed")
            .expect("agent build must receive --features=agent/embed");
        let sep_pos = agent_embed
            .iter()
            .position(|a| a == "--")
            .expect("cargo rustc must include -- separator");
        assert!(
            feat_pos < sep_pos,
            "--features must precede --: {agent_embed:?}"
        );

        let agent_multi = argv("agent", "embed,extra");
        assert!(
            agent_multi.contains(&"--features=agent/embed,agent/extra".to_owned()),
            "{agent_multi:?}"
        );

        let agent_none = argv("agent", "");
        assert!(
            !agent_none.iter().any(|a| a.starts_with("--features")),
            "empty features must omit --features: {agent_none:?}"
        );

        let busd = argv("agent-busd", "embed");
        assert!(
            !busd.iter().any(|a| a.starts_with("--features")),
            "agent-busd must not receive agent features: {busd:?}"
        );
    }
}
