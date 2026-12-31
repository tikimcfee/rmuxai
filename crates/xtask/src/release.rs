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
const X86_64_LINUX_RUSTFLAGS_ENV: &str = "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS";

const ELF_MAGIC: [u8; 4] = *b"\x7fELF";
const ELFCLASS64: u8 = 2;
const ELFDATA2LSB: u8 = 1;
const EM_X86_64: u16 = 62;
const PT_NOTE: u32 = 4;
const PT_GNU_PROPERTY: u32 = 0x6474_e553;
const NT_GNU_PROPERTY_TYPE_0: u32 = 5;
const GNU_PROPERTY_X86_ISA_1_NEEDED: u32 = 0xc000_8002;
const X86_ISA_1_V3: u32 = 1 << 2;
const X86_ISA_1_V4: u32 = 1 << 3;
const FORBIDDEN_X86_ISA_MASK: u32 = X86_ISA_1_V3 | X86_ISA_1_V4;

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

    /// `Err` names each file that cannot be read, holds a source path, or requires a non-portable
    /// x86-64 ISA level (`x86-64-v3`/`x86-64-v4`).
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
            check_portable_x86_64_isa(&bytes).map_err(|e| format!("{}: {e}", file.display()))?;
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

fn align_up(value: usize, align: usize) -> Option<usize> {
    debug_assert!(align.is_power_of_two());
    let mask = align - 1;
    value.checked_add(mask).map(|v| v & !mask)
}

fn read_u16_le(bytes: &[u8], offset: usize) -> Option<u16> {
    let slice = bytes.get(offset..offset.checked_add(2)?)?;
    Some(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    let slice = bytes.get(offset..offset.checked_add(4)?)?;
    Some(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64_le(bytes: &[u8], offset: usize) -> Option<u64> {
    let slice = bytes.get(offset..offset.checked_add(8)?)?;
    Some(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn check_gnu_properties(desc: &[u8]) -> Result<(), String> {
    let mut pos = 0usize;
    while let Some(hdr) = desc.get(pos..).and_then(|s| s.get(..8)) {
        let Some(pr_type) = read_u32_le(hdr, 0) else {
            break;
        };
        let Some(pr_datasz_u32) = read_u32_le(hdr, 4) else {
            break;
        };
        let pr_datasz = pr_datasz_u32 as usize;
        let Some(data_start) = pos.checked_add(8) else {
            break;
        };
        let Some(data_end) = data_start.checked_add(pr_datasz) else {
            break;
        };
        let Some(data) = desc.get(data_start..data_end) else {
            break;
        };
        if pr_type == GNU_PROPERTY_X86_ISA_1_NEEDED
            && let Some(mask) = read_u32_le(data, 0)
        {
            let bad = mask & FORBIDDEN_X86_ISA_MASK;
            if bad != 0 {
                let mut levels = Vec::new();
                if bad & X86_ISA_1_V3 != 0 {
                    levels.push("x86-64-v3");
                }
                if bad & X86_ISA_1_V4 != 0 {
                    levels.push("x86-64-v4");
                }
                return Err(format!(
                    "ELF requires non-portable ISA level(s) {} \
                     (GNU_PROPERTY_X86_ISA_1_NEEDED={mask:#x}); link with ld.lld so \
                     host CRT startup objects do not stamp x86-64-v3/v4 notes onto portable \
                     x86-64-v2 fleet binaries",
                    levels.join(", ")
                ));
            }
        }
        let Some(next) = align_up(data_end, 8) else {
            break;
        };
        if next <= pos {
            break;
        }
        pos = next;
    }
    Ok(())
}

fn check_note_segment(seg: &[u8], align: usize) -> Result<(), String> {
    let mut pos = 0usize;
    while let Some(hdr) = seg.get(pos..).and_then(|s| s.get(..12)) {
        let namesz = read_u32_le(hdr, 0)
            .ok_or_else(|| format!("malformed PT_NOTE header at offset {pos}"))?
            as usize;
        let descsz = read_u32_le(hdr, 4)
            .ok_or_else(|| format!("malformed PT_NOTE header at offset {pos}"))?
            as usize;
        let ntype = read_u32_le(hdr, 8).unwrap_or(0);
        if namesz == 0 && descsz == 0 && ntype == 0 {
            break;
        }
        let name_start = pos
            .checked_add(12)
            .ok_or_else(|| format!("PT_NOTE offset overflow at {pos}"))?;
        let name_end = name_start
            .checked_add(namesz)
            .ok_or_else(|| format!("PT_NOTE name size overflow at {pos}"))?;
        let name = seg
            .get(name_start..name_end)
            .ok_or_else(|| format!("truncated PT_NOTE name at offset {pos}"))?;
        let desc_start = align_up(name_end, align)
            .filter(|&s| s <= seg.len())
            .ok_or_else(|| format!("truncated PT_NOTE name padding at offset {pos}"))?;
        let desc_end = desc_start
            .checked_add(descsz)
            .ok_or_else(|| format!("PT_NOTE descriptor size overflow at {pos}"))?;
        let desc = seg
            .get(desc_start..desc_end)
            .ok_or_else(|| format!("truncated PT_NOTE descriptor at offset {pos}"))?;
        if ntype == NT_GNU_PROPERTY_TYPE_0 && name == b"GNU\0" {
            check_gnu_properties(desc)?;
        }
        let Some(next) = align_up(desc_end, align) else {
            break;
        };
        if next <= pos {
            break;
        }
        pos = next;
    }
    Ok(())
}

/// Checks that a little-endian ELF64 `x86_64` binary does not declare a forbidden
/// `GNU_PROPERTY_X86_ISA_1_NEEDED` level (`x86-64-v3` or `x86-64-v4`).
///
/// Non-ELF, non-ELF64, non-LSB, and non-`EM_X86_64` (e.g. macOS Mach-O or arm64 ELFs) pass
/// cleanly without panicking. Truncated or malformed `EM_X86_64` program headers or
/// `PT_NOTE`/`PT_GNU_PROPERTY` segments fail closed with `Err`.
pub fn check_portable_x86_64_isa(bytes: &[u8]) -> Result<(), String> {
    if bytes.len() < 64
        || bytes[0..4] != ELF_MAGIC
        || bytes[4] != ELFCLASS64
        || bytes[5] != ELFDATA2LSB
    {
        return Ok(());
    }
    let Some(e_machine) = read_u16_le(bytes, 18) else {
        return Ok(());
    };
    if e_machine != EM_X86_64 {
        return Ok(());
    }
    let phoff_raw = read_u64_le(bytes, 32).unwrap_or(0);
    let phentsize = read_u16_le(bytes, 54).map(usize::from).unwrap_or(0);
    let phnum = read_u16_le(bytes, 56).map(usize::from).unwrap_or(0);
    if phoff_raw == 0 || phnum == 0 {
        return Ok(());
    }
    if phentsize < 56 {
        return Err(format!(
            "malformed ELF64 x86_64 program header entry size ({phentsize} < 56)"
        ));
    }
    let phoff = usize::try_from(phoff_raw)
        .map_err(|_| format!("ELF64 x86_64 e_phoff ({phoff_raw}) overflows usize"))?;
    let _ph_table_end = phnum
        .checked_mul(phentsize)
        .and_then(|sz| phoff.checked_add(sz))
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| {
            format!(
                "truncated ELF64 x86_64 program header table (phoff={phoff}, phnum={phnum}, \
                 phentsize={phentsize}, len={})",
                bytes.len()
            )
        })?;
    for i in 0..phnum {
        let off = phoff + i * phentsize;
        let ph = &bytes[off..off + 56];
        let p_type = read_u32_le(ph, 0).unwrap_or(0);
        if p_type != PT_NOTE && p_type != PT_GNU_PROPERTY {
            continue;
        }
        let p_offset_raw = read_u64_le(ph, 8).unwrap_or(0);
        let p_filesz_raw = read_u64_le(ph, 32).unwrap_or(0);
        let p_align = read_u64_le(ph, 48).unwrap_or(4);
        let p_offset = usize::try_from(p_offset_raw).map_err(|_| {
            format!("ELF64 note segment[{i}] offset ({p_offset_raw}) overflows usize")
        })?;
        let p_filesz = usize::try_from(p_filesz_raw).map_err(|_| {
            format!("ELF64 note segment[{i}] size ({p_filesz_raw}) overflows usize")
        })?;
        let seg_end = p_offset
            .checked_add(p_filesz)
            .filter(|&end| end <= bytes.len())
            .ok_or_else(|| {
                format!(
                    "truncated ELF64 x86_64 note segment[{i}] (offset={p_offset}, \
                     size={p_filesz}, len={})",
                    bytes.len()
                )
            })?;
        let align = if p_align == 8 { 8 } else { 4 };
        check_note_segment(&bytes[p_offset..seg_end], align)?;
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_executable_in_dirs(program: &str, path_var: Option<&OsStr>) -> Option<PathBuf> {
    let path_var = path_var?;
    std::env::split_paths(path_var)
        .map(|dir| dir.join(program))
        .find(|candidate| is_executable_file(candidate))
}

/// Probes `PATH` for an executable file named `program`.
pub fn find_executable_in_path(program: &str) -> Option<PathBuf> {
    find_executable_in_dirs(program, std::env::var_os("PATH").as_deref())
}

fn on_path(program: &str) -> bool {
    find_executable_in_path(program).is_some()
}

/// Builds `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS` so native Linux `x86_64` release
/// builds override host `Wild`/`ld.bfd` settings with `ld.lld`.
///
/// Cargo appends `CARGO_TARGET_<TRIPLE>_RUSTFLAGS` after `~/.cargo/config.toml`'s
/// `[target.<triple>].rustflags`, so `-C linker=clang -C link-arg=--ld-path=<ld.lld>` overrides
/// an earlier `--ld-path=/usr/bin/wild` without duplicating `--jobs-frontend=8` and also works on
/// gcc-default hosts. On gcc-only hosts where `clang` is not on `PATH`, `-C link-arg=-fuse-ld=lld`
/// selects LLD through `gcc` (clang's `--ld-path=` outranks `-fuse-ld=`, and `read_back` fails
/// closed if any host-configured non-LLD linker still emits a v3/v4 ISA note).
fn portable_x86_64_lld_rustflags(
    existing: Option<&str>,
    ld_lld: Option<&Path>,
    has_clang: bool,
) -> Option<String> {
    let ld_lld = ld_lld?;
    let override_flags = if has_clang {
        format!("-C linker=clang -C link-arg=--ld-path={}", ld_lld.display())
    } else {
        "-C link-arg=-fuse-ld=lld".to_owned()
    };
    match existing.map(str::trim).filter(|s| !s.is_empty()) {
        Some(prev) => Some(format!("{prev} {override_flags}")),
        None => Some(override_flags),
    }
}

fn apply_portable_linux_x86_64_lld(cmd: &mut Command) {
    if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        return;
    }
    let existing = std::env::var(X86_64_LINUX_RUSTFLAGS_ENV).ok();
    let ld_lld = find_executable_in_path("ld.lld");
    let has_clang = find_executable_in_path("clang").is_some();
    if let Some(flags) =
        portable_x86_64_lld_rustflags(existing.as_deref(), ld_lld.as_deref(), has_clang)
    {
        if let Some(lld) = &ld_lld {
            let driver = if has_clang {
                "clang"
            } else {
                "cc -fuse-ld=lld"
            };
            eprintln!(
                "xtask: portable Linux x86_64 link via {driver} ({})",
                lld.display()
            );
        }
        cmd.env(X86_64_LINUX_RUSTFLAGS_ENV, flags);
    }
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
            let mut cmd = machine.cargo("build");
            apply_portable_linux_x86_64_lld(&mut cmd);
            run(cmd.args(packages).args(features))?;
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

    fn encode_note_segment(p_align: u64, notes: &[(&[u8], u32, Vec<u8>)]) -> Vec<u8> {
        let align = if p_align == 8 { 8usize } else { 4usize };
        let mut seg = Vec::new();
        for (name, ntype, desc) in notes {
            seg.extend_from_slice(&(name.len() as u32).to_le_bytes());
            seg.extend_from_slice(&(desc.len() as u32).to_le_bytes());
            seg.extend_from_slice(&ntype.to_le_bytes());
            seg.extend_from_slice(name);
            while seg.len() % align != 0 {
                seg.push(0);
            }
            seg.extend_from_slice(desc);
            while seg.len() % align != 0 {
                seg.push(0);
            }
        }
        seg
    }

    fn build_synthetic_elf64_segments(e_machine: u16, segments: &[(u32, u64, Vec<u8>)]) -> Vec<u8> {
        let ehdr_len = 64usize;
        let phdr_len = 56usize;
        let ph_table_end = align_up(ehdr_len + phdr_len * segments.len(), 8).unwrap();

        let mut elf = vec![0u8; ph_table_end];
        elf[0..4].copy_from_slice(&ELF_MAGIC);
        elf[4] = ELFCLASS64;
        elf[5] = ELFDATA2LSB;
        elf[6] = 1;
        elf[16..18].copy_from_slice(&3u16.to_le_bytes()); // ET_DYN
        elf[18..20].copy_from_slice(&e_machine.to_le_bytes());
        elf[20..24].copy_from_slice(&1u32.to_le_bytes());
        elf[32..40].copy_from_slice(&(ehdr_len as u64).to_le_bytes()); // e_phoff
        elf[52..54].copy_from_slice(&(ehdr_len as u16).to_le_bytes()); // e_ehsize
        elf[54..56].copy_from_slice(&(phdr_len as u16).to_le_bytes()); // e_phentsize
        elf[56..58].copy_from_slice(&(segments.len() as u16).to_le_bytes()); // e_phnum

        for (i, (p_type, p_align, payload)) in segments.iter().enumerate() {
            while elf.len() % 8 != 0 {
                elf.push(0);
            }
            let seg_offset = elf.len();
            elf.extend_from_slice(payload);
            let ph_off = ehdr_len + i * phdr_len;
            let ph = &mut elf[ph_off..ph_off + phdr_len];
            ph[0..4].copy_from_slice(&p_type.to_le_bytes());
            ph[4..8].copy_from_slice(&4u32.to_le_bytes()); // PF_R
            ph[8..16].copy_from_slice(&(seg_offset as u64).to_le_bytes());
            ph[32..40].copy_from_slice(&(payload.len() as u64).to_le_bytes());
            ph[40..48].copy_from_slice(&(payload.len() as u64).to_le_bytes());
            ph[48..56].copy_from_slice(&p_align.to_le_bytes());
        }
        elf
    }

    fn build_synthetic_elf64(
        e_machine: u16,
        p_align: u64,
        notes: &[(&[u8], u32, Vec<u8>)],
    ) -> Vec<u8> {
        let seg = encode_note_segment(p_align, notes);
        build_synthetic_elf64_segments(e_machine, &[(PT_NOTE, p_align, seg)])
    }

    fn gnu_property_desc(props: &[(u32, &[u8])]) -> Vec<u8> {
        let mut desc = Vec::new();
        for (pr_type, data) in props {
            desc.extend_from_slice(&pr_type.to_le_bytes());
            desc.extend_from_slice(&(data.len() as u32).to_le_bytes());
            desc.extend_from_slice(data);
            while desc.len() % 8 != 0 {
                desc.push(0);
            }
        }
        desc
    }

    #[test]
    fn elf_isa_guard_allows_baseline_and_v2_and_rejects_v3_and_v4() {
        let baseline = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0x1u32.to_le_bytes())]),
            )],
        );
        check_portable_x86_64_isa(&baseline).unwrap();

        // Multiple notes (build-id before property) + multiple properties (feature, ISA needed v2,
        // and ISA *used* v4 which is informational and allowed).
        let v2_multi = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[
                (b"GNU\0", 3, vec![0xaa; 20]),
                (
                    b"GNU\0",
                    NT_GNU_PROPERTY_TYPE_0,
                    gnu_property_desc(&[
                        (0xc000_0002, &0x3u32.to_le_bytes()),
                        (GNU_PROPERTY_X86_ISA_1_NEEDED, &0x3u32.to_le_bytes()),
                        (0xc001_0002, &0xfu32.to_le_bytes()),
                    ]),
                ),
            ],
        );
        check_portable_x86_64_isa(&v2_multi).unwrap();

        let v3 = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0x7u32.to_le_bytes())]),
            )],
        );
        let err_v3 = check_portable_x86_64_isa(&v3).unwrap_err();
        assert!(err_v3.contains("ISA level(s) x86-64-v3 ("), "{err_v3}");
        assert!(err_v3.contains("ld.lld"), "{err_v3}");

        let v4 = build_synthetic_elf64(
            EM_X86_64,
            4,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0xfu32.to_le_bytes())]),
            )],
        );
        let err_v4 = check_portable_x86_64_isa(&v4).unwrap_err();
        assert!(
            err_v4.contains("ISA level(s) x86-64-v3, x86-64-v4 ("),
            "{err_v4}"
        );
        assert!(err_v4.contains("ld.lld"), "{err_v4}");
    }

    #[test]
    fn elf_isa_guard_skips_non_x86_64_non_elf_and_handles_truncated_safely() {
        // EM_AARCH64 (183) with a v4 property note passes untouched.
        let arm64 = build_synthetic_elf64(
            183,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0xfu32.to_le_bytes())]),
            )],
        );
        check_portable_x86_64_isa(&arm64).unwrap();

        // Non-ELF (Mach-O 64-bit magic and plain text).
        check_portable_x86_64_isa(&[0xcf, 0xfa, 0xed, 0xfe, 0x00, 0x00]).unwrap();
        check_portable_x86_64_isa(b"not an elf binary").unwrap();

        // Every prefix truncation of a real v4 ELF must never panic.
        let v4 = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0xfu32.to_le_bytes())]),
            )],
        );
        for len in 0..v4.len() {
            let _ = check_portable_x86_64_isa(&v4[..len]);
        }

        // Truncating inside a PT_NOTE segment fails closed rather than silently passing.
        assert!(check_portable_x86_64_isa(&v4[..v4.len() - 4]).is_err());

        // Adversarial huge offsets / sizes must not overflow or panic, and must fail closed.
        let mut bogus = vec![0u8; 128];
        bogus[0..4].copy_from_slice(&ELF_MAGIC);
        bogus[4] = ELFCLASS64;
        bogus[5] = ELFDATA2LSB;
        bogus[18..20].copy_from_slice(&EM_X86_64.to_le_bytes());
        bogus[32..40].copy_from_slice(&u64::MAX.to_le_bytes());
        bogus[54..56].copy_from_slice(&56u16.to_le_bytes());
        bogus[56..58].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(check_portable_x86_64_isa(&bogus).is_err());
    }

    #[test]
    fn elf_isa_guard_exercises_alignment_multi_note_multi_prop_multi_phdr_and_gnu_property() {
        let v4_desc = gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0x8u32.to_le_bytes())]);

        // 1. 20-byte build-id ahead of v4 property in p_align=4 and p_align=8 segments:
        //    kills hardcoded align=8, hardcoded align=4, and stopping after the first note.
        let align4_multi = build_synthetic_elf64(
            EM_X86_64,
            4,
            &[
                (b"GNU\0", 3, vec![0xaa; 20]),
                (b"GNU\0", NT_GNU_PROPERTY_TYPE_0, v4_desc.clone()),
            ],
        );
        assert!(
            check_portable_x86_64_isa(&align4_multi)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        let align8_multi = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[
                (b"GNU\0", 3, vec![0xaa; 20]),
                (b"GNU\0", NT_GNU_PROPERTY_TYPE_0, v4_desc.clone()),
            ],
        );
        assert!(
            check_portable_x86_64_isa(&align8_multi)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        // 2. Preceding note with a 5-byte name (12+5=17 -> padded to 24 at align=8) and 4-byte
        //    descriptor ahead of v4 note: kills dropping descriptor-start alignment.
        let odd_name_align8 = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[
                (b"TEST\0", 1, vec![0x11; 4]),
                (b"GNU\0", NT_GNU_PROPERTY_TYPE_0, v4_desc.clone()),
            ],
        );
        assert!(
            check_portable_x86_64_isa(&odd_name_align8)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        // 3. Forbidden ISA as the third property in a single note (after two 4-byte properties
        //    padded to 8 bytes): kills stopping after the first property or 4-byte property pad.
        let third_prop = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[
                    (0xc000_0002, &0x3u32.to_le_bytes()),
                    (0xc001_0002, &0x3u32.to_le_bytes()),
                    (GNU_PROPERTY_X86_ISA_1_NEEDED, &0x8u32.to_le_bytes()),
                ]),
            )],
        );
        assert!(
            check_portable_x86_64_isa(&third_prop)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        // 4. Multi-segment ELF (PT_LOAD + ABI PT_NOTE + second PT_NOTE carrying v4):
        //    kills reading only the first program header.
        let multi_phdr = build_synthetic_elf64_segments(
            EM_X86_64,
            &[
                (1 /* PT_LOAD */, 4096, vec![0u8; 16]),
                (
                    PT_NOTE,
                    4,
                    encode_note_segment(4, &[(b"GNU\0", 1, vec![0u8; 16])]),
                ),
                (
                    PT_NOTE,
                    8,
                    encode_note_segment(8, &[(b"GNU\0", NT_GNU_PROPERTY_TYPE_0, v4_desc.clone())]),
                ),
            ],
        );
        assert!(
            check_portable_x86_64_isa(&multi_phdr)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        // 5. Forbidden ISA reachable ONLY via PT_GNU_PROPERTY (no PT_NOTE carries it):
        //    kills ignoring PT_GNU_PROPERTY.
        let gnu_prop_only = build_synthetic_elf64_segments(
            EM_X86_64,
            &[
                (1 /* PT_LOAD */, 4096, vec![0u8; 16]),
                (
                    PT_GNU_PROPERTY,
                    8,
                    encode_note_segment(8, &[(b"GNU\0", NT_GNU_PROPERTY_TYPE_0, v4_desc.clone())]),
                ),
            ],
        );
        assert!(
            check_portable_x86_64_isa(&gnu_prop_only)
                .unwrap_err()
                .contains("x86-64-v4")
        );

        // 6. Foreign note sharing ntype=NT_GNU_PROPERTY_TYPE_0 with name != b"GNU\0" must pass.
        let foreign_note =
            build_synthetic_elf64(EM_X86_64, 8, &[(b"FOO\0", NT_GNU_PROPERTY_TYPE_0, v4_desc)]);
        check_portable_x86_64_isa(&foreign_note).unwrap();
    }

    #[test]
    fn read_back_rejects_synthetic_v4_elf_and_accepts_v2_elf() {
        let dir = tempfile::tempdir().unwrap();
        let v2_path = dir.path().join("portable");
        let v4_path = dir.path().join("nonportable");

        let v2 = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0x3u32.to_le_bytes())]),
            )],
        );
        let v4 = build_synthetic_elf64(
            EM_X86_64,
            8,
            &[(
                b"GNU\0",
                NT_GNU_PROPERTY_TYPE_0,
                gnu_property_desc(&[(GNU_PROPERTY_X86_ISA_1_NEEDED, &0x8u32.to_le_bytes())]),
            )],
        );
        fs::write(&v2_path, v2).unwrap();
        fs::write(&v4_path, v4).unwrap();

        machine().read_back(&[v2_path]).unwrap();
        let err = machine().read_back(&[v4_path]).unwrap_err();
        assert!(err.contains("nonportable"), "{err}");
        assert!(err.contains("x86-64-v4"), "{err}");
        assert!(err.contains("ld.lld"), "{err}");
    }

    #[test]
    fn lld_override_rustflags_and_path_probing() {
        let dir = tempfile::tempdir().unwrap();
        let bin_a = dir.path().join("a");
        let bin_b = dir.path().join("b");
        fs::create_dir_all(&bin_a).unwrap();
        fs::create_dir_all(&bin_b).unwrap();

        // Non-executable file in `a` must be skipped in favor of executable file in `b`.
        let non_exec = bin_a.join("ld.lld");
        let exec = bin_b.join("ld.lld");
        fs::write(&non_exec, b"#!/bin/sh\n").unwrap();
        fs::write(&exec, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).unwrap();
            fs::set_permissions(&exec, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let joined = std::env::join_paths([&bin_a, &bin_b]).unwrap();
        assert_eq!(find_executable_in_dirs("ld.lld", Some(&joined)), Some(exec));
        assert_eq!(find_executable_in_dirs("missing-tool", Some(&joined)), None);

        let lld = Path::new("/usr/bin/ld.lld");
        assert_eq!(
            portable_x86_64_lld_rustflags(None, Some(lld), true).as_deref(),
            Some("-C linker=clang -C link-arg=--ld-path=/usr/bin/ld.lld")
        );
        assert_eq!(
            portable_x86_64_lld_rustflags(Some("-C target-cpu=x86-64-v2"), Some(lld), true)
                .as_deref(),
            Some("-C target-cpu=x86-64-v2 -C linker=clang -C link-arg=--ld-path=/usr/bin/ld.lld")
        );
        assert_eq!(
            portable_x86_64_lld_rustflags(None, Some(lld), false).as_deref(),
            Some("-C link-arg=-fuse-ld=lld")
        );
        assert_eq!(portable_x86_64_lld_rustflags(None, None, true), None);
    }
}
