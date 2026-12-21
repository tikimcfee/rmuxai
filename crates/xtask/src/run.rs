//! Running other programs, and replacing files other programs may be running.

use std::path::Path;
use std::process::Command;
use std::{fs, io};

/// Runs `cmd` on this terminal; an error names the program.
pub fn run(cmd: &mut Command) -> Result<(), String> {
    let name = cmd.get_program().to_string_lossy().into_owned();
    match cmd.status() {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => Err(format!("{name} failed ({status})")),
        Err(e) => Err(format!("cannot run {name}: {e}")),
    }
}

/// Runs `cmd` and returns its stdout; an error carries its stderr.
pub fn capture(cmd: &mut Command) -> Result<String, String> {
    let name = cmd.get_program().to_string_lossy().into_owned();
    let out = cmd
        .output()
        .map_err(|e| format!("cannot run {name}: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        let stderr = String::from_utf8_lossy(&out.stderr);
        Err(format!("{name} failed ({}): {}", out.status, stderr.trim()))
    }
}

/// Copies `src` beside `dst` and renames it over, so nothing ever runs or reads half a file.
/// The mode is `src`'s.
pub fn replace_file(src: &Path, dst: &Path) -> Result<(), String> {
    let mut name = dst.file_name().unwrap_or_default().to_owned();
    name.push(".new");
    let new = dst.with_file_name(name);
    let copied = match fs::remove_file(&new) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => fs::copy(src, &new).and_then(|_| fs::rename(&new, dst)),
    };
    copied.map_err(|e| {
        let _ = fs::remove_file(&new);
        format!("cannot copy {} to {}: {e}", src.display(), dst.display())
    })
}
