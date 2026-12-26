//! Real OS / SSH / Aqua `g3d` transport implementation of [`crate::runner::Runner`].
//!
//! Remote work runs through one non-interactive, multiplexed `ssh` per call.
//! Shell text sent to a remote host is built by the pure `*_script` functions
//! below, so tests can run the exact same scripts against a local `sh`.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

use crate::config::{
    Transport, expand_tilde, validate_ssh_dest, validate_sudo_bin_dir, validate_sudo_mode,
};
use crate::runner::{CmdOutput, ExecMode, FileTransfer, Runner, TargetHost, sha256_file};

/// Production [`Runner`] backed by local processes, multiplexed SSH, and
/// `g3d --ns <ns> new --clean` FIFO barriers on macOS Aqua hosts.
#[derive(Debug, Default)]
pub struct SystemRunner;

impl SystemRunner {
    pub fn new() -> Self {
        Self
    }
}

/// What an `ssh` child reads on stdin.
enum SshStdin<'a> {
    Bytes(&'a [u8]),
    File(&'a Path),
}

impl Runner for SystemRunner {
    fn run_local(&self, cmd: &str, cwd: Option<&Path>) -> Result<CmdOutput> {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd).stdin(Stdio::null());
        if let Some(dir) = cwd {
            c.current_dir(dir);
        }
        let out = c
            .output()
            .with_context(|| format!("running local command {cmd:?}"))?;
        Ok(to_cmd_output(out))
    }

    fn run_on_target(
        &self,
        target: &TargetHost,
        mode: &ExecMode,
        cmd: &str,
        cwd: Option<&str>,
    ) -> Result<CmdOutput> {
        match mode {
            ExecMode::Local => {
                let mut c = Command::new("sh");
                c.arg("-c").arg(cmd).stdin(Stdio::null());
                if let Some(dir) = cwd {
                    c.current_dir(expand_tilde(dir));
                }
                if let Some(prefix) = target.path_prefix.as_deref().filter(|p| !p.is_empty()) {
                    c.env("PATH", local_path_with_prefix(prefix));
                }
                let out = c
                    .output()
                    .with_context(|| format!("running {cmd:?} on {}", target.name))?;
                Ok(to_cmd_output(out))
            }
            ExecMode::Ssh | ExecMode::G3dAqua { .. } => {
                let script = remote_exec_script(target, mode, cmd, cwd)?;
                run_ssh(target, &["sh", "-s"], SshStdin::Bytes(script.as_bytes()))
                    .with_context(|| format!("running {cmd:?} on {} over ssh", target.name))
            }
        }
    }

    fn probe_reachable(&self, target: &TargetHost) -> Result<bool> {
        if target.transport == Transport::Local {
            return Ok(true);
        }
        let mut c = Command::new("ssh");
        c.args(ssh_base_args(target)?)
            .arg("true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let out = c
            .output()
            .with_context(|| format!("spawning ssh to probe {}", target.name))?;
        if out.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        if let Some(last) = stderr.lines().rev().find(|l| !l.trim().is_empty()) {
            bail!("{}", last.trim());
        }
        Ok(false)
    }

    fn read_file_sha256(
        &self,
        target: &TargetHost,
        bin_dir: &str,
        dst_rel: &str,
    ) -> Result<Option<String>> {
        if target.transport == Transport::Local {
            let path = expand_tilde(bin_dir).join(dst_rel);
            return match std::fs::metadata(&path) {
                Ok(_) => Ok(Some(sha256_file(&path)?)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
            };
        }
        let script = sha256_probe_script(bin_dir, dst_rel);
        let out = self.run_on_target(target, &ExecMode::Ssh, &script, None)?;
        if !out.success() {
            bail!(
                "hashing {bin_dir}/{dst_rel} on {} exited {}: {}",
                target.name,
                out.exit_code,
                out.stderr.trim()
            );
        }
        parse_sha256_output(&out.stdout)
            .with_context(|| format!("hashing {bin_dir}/{dst_rel} on {}", target.name))
    }

    fn install_file(&self, target: &TargetHost, transfer: &FileTransfer) -> Result<()> {
        if target.transport == Transport::Local {
            return install_local(transfer);
        }
        let script = install_script(transfer)?;
        let remote_cmd = ssh_install_command(&script);
        let out = run_ssh(target, &[&remote_cmd], SshStdin::File(&transfer.local_src))
            .with_context(|| {
                format!(
                    "installing {} on {}",
                    transfer.local_src.display(),
                    target.name
                )
            })?;
        if !out.success() {
            bail!(
                "installing {}/{} on {} exited {}: {}",
                transfer.remote_bin_dir,
                transfer.remote_dst_rel,
                target.name,
                out.exit_code,
                out.stderr.trim()
            );
        }
        Ok(())
    }

    fn touch_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()> {
        if target.transport == Transport::Local {
            let dir = expand_tilde(bin_dir);
            std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            let path = dir.join(rel);
            std::fs::write(&path, b"pending\n")
                .with_context(|| format!("writing marker {}", path.display()))?;
            return Ok(());
        }
        let script = format!(
            "{}mkdir -p \"$dir\" && printf 'pending\\n' > \"$dir\"/{}\n",
            remote_dir_assign(bin_dir),
            sh_quote(rel)
        );
        let out = self.run_on_target(target, &ExecMode::Ssh, &script, None)?;
        if !out.success() {
            bail!(
                "writing marker {bin_dir}/{rel} on {} exited {}: {}",
                target.name,
                out.exit_code,
                out.stderr.trim()
            );
        }
        Ok(())
    }

    fn remove_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()> {
        if target.transport == Transport::Local {
            let path = expand_tilde(bin_dir).join(rel);
            match std::fs::remove_file(&path) {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e).with_context(|| format!("removing {}", path.display())),
            }
        }
        let script = format!(
            "{}rm -f \"$dir\"/{}\n",
            remote_dir_assign(bin_dir),
            sh_quote(rel)
        );
        let out = self.run_on_target(target, &ExecMode::Ssh, &script, None)?;
        if !out.success() {
            bail!(
                "removing marker {bin_dir}/{rel} on {} exited {}: {}",
                target.name,
                out.exit_code,
                out.stderr.trim()
            );
        }
        Ok(())
    }
}

fn to_cmd_output(out: std::process::Output) -> CmdOutput {
    CmdOutput {
        exit_code: out.status.code().unwrap_or(1),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

fn local_path_with_prefix(prefix: &str) -> String {
    let expanded: Vec<String> = prefix
        .split(':')
        .map(|seg| expand_local_home(seg).to_string_lossy().into_owned())
        .collect();
    let mut path = expanded.join(":");
    if let Some(existing) = std::env::var_os("PATH").filter(|p| !p.is_empty()) {
        path.push(':');
        path.push_str(&existing.to_string_lossy());
    }
    path
}

fn expand_local_home(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("$HOME/") {
        return expand_tilde(&format!("~/{rest}"));
    }
    if path == "$HOME" {
        return expand_tilde("~");
    }
    expand_tilde(path)
}

/// Builds the remote command string passed to `ssh` for [`install_script`].
/// Because OpenSSH joins remote argv with spaces and hands the result to the
/// remote login shell, the inner script must be single-quoted for that outer
/// shell so `$dst`, `$tmp`, and newlines are parsed only by `sh -c`.
pub fn ssh_install_command(script: &str) -> String {
    format!("sh -c {}", sh_quote(script))
}

/// Runs `ssh <base args> <dest> <remote_argv...>` feeding `stdin` to the
/// remote command, with stdin written on its own thread so large stdout/stderr
/// can never deadlock against it.
fn run_ssh(target: &TargetHost, remote_argv: &[&str], stdin: SshStdin<'_>) -> Result<CmdOutput> {
    let mut c = Command::new("ssh");
    c.args(ssh_base_args(target)?)
        .args(remote_argv)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = c
        .spawn()
        .with_context(|| format!("spawning ssh to {}", target.ssh_dest))?;
    let mut child_stdin = child.stdin.take().expect("piped stdin");
    std::thread::scope(|s| {
        let writer = s.spawn(move || -> Result<()> {
            // A remote that exits early closes its stdin: a broken pipe here is
            // reported through the exit status, not as a write error.
            let res = match stdin {
                SshStdin::Bytes(b) => child_stdin.write_all(b),
                SshStdin::File(p) => {
                    let mut f = std::fs::File::open(p)
                        .with_context(|| format!("opening {}", p.display()))?;
                    std::io::copy(&mut f, &mut child_stdin).map(|_| ())
                }
            };
            match res {
                Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe => {
                    Err(e).context("writing ssh stdin")
                }
                _ => Ok(()),
            }
        });
        let out = child.wait_with_output().context("waiting for ssh")?;
        writer.join().expect("ssh stdin writer panicked")?;
        Ok(to_cmd_output(out))
    })
}

/// Directory holding SSH `ControlPath` sockets, created `0700`.
fn control_dir() -> Result<PathBuf> {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    let dir = match std::env::var_os("XDG_RUNTIME_DIR").filter(|d| !d.is_empty()) {
        Some(run) => PathBuf::from(run).join("fleet-deploy-ssh"),
        None => expand_tilde("~/.ssh/fleet-deploy-cm"),
    };
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .with_context(|| format!("creating ssh control dir {}", dir.display()))?;
    let meta = std::fs::metadata(&dir)?;
    if meta.permissions().mode() & 0o077 != 0 {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    Ok(dir)
}

/// The `ssh` options and destination shared by every remote call (no `--` or
/// remote command).
pub fn ssh_base_args(target: &TargetHost) -> Result<Vec<String>> {
    validate_ssh_dest(&target.ssh_dest)
        .with_context(|| format!("endpoint {} ssh destination", target.name))?;
    let control = control_dir()?.join("%C");
    Ok(vec![
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        format!("ConnectTimeout={}", target.ssh_connect_timeout_secs),
        "-o".into(),
        "ServerAliveInterval=15".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ControlMaster=auto".into(),
        "-o".into(),
        "ControlPersist=30s".into(),
        "-o".into(),
        format!("ControlPath={}", control.display()),
        "--".into(),
        target.ssh_dest.clone(),
    ])
}

/// Single-quotes `s` for a POSIX shell.
pub fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// A shell word for a remote path, expanding a leading `~` or `$HOME` through
/// `$HOME` (never inside single quotes).
fn remote_path_word(path: &str) -> String {
    if path == "~" || path == "$HOME" {
        "\"$HOME\"".to_string()
    } else if let Some(rest) = path
        .strip_prefix("~/")
        .or_else(|| path.strip_prefix("$HOME/"))
    {
        format!("\"$HOME\"/{}", sh_quote(rest))
    } else {
        sh_quote(path)
    }
}

/// `export PATH=<prefix>:"$PATH"` with each `~` segment expanded remotely.
fn remote_path_export(prefix: Option<&str>) -> Option<String> {
    let prefix = prefix.filter(|p| !p.is_empty())?;
    let segs: Vec<String> = prefix.split(':').map(remote_path_word).collect();
    Some(format!("export PATH={}:\"$PATH\"", segs.join(":")))
}

fn validate_ns(ns: &str) -> Result<()> {
    if ns.is_empty()
        || ns.starts_with('-')
        || !ns
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        bail!("invalid g3d namespace {ns:?}");
    }
    Ok(())
}

/// The script piped to a remote `sh -s` for `ExecMode::Ssh` or
/// `ExecMode::G3dAqua`. The whole body is one `{ ...; } </dev/null` group, so
/// the remote shell reads it entirely before running anything and the user's
/// command can never consume the rest of the script from stdin.
pub fn remote_exec_script(
    target: &TargetHost,
    mode: &ExecMode,
    cmd: &str,
    cwd: Option<&str>,
) -> Result<String> {
    let path_export = remote_path_export(target.path_prefix.as_deref());
    let cd = cwd
        .filter(|c| !c.is_empty())
        .map(|c| format!("cd {} || exit 1", remote_path_word(c)));
    let mut body = String::new();
    match mode {
        ExecMode::Local => bail!("remote_exec_script called with ExecMode::Local"),
        ExecMode::Ssh => {
            for line in path_export.iter().chain(cd.iter()) {
                body.push_str(line);
                body.push('\n');
            }
            body.push_str(cmd);
            body.push('\n');
        }
        ExecMode::G3dAqua { ns } => {
            validate_ns(ns)?;
            // run.sh runs inside the Aqua session, which `--clean` starts from
            // the desktop environment: PATH and cwd are applied there too.
            let mut run_sh = String::from("#!/bin/sh\n");
            // On macOS, verify the daemon is genuinely in the Aqua GUI security
            // session so codesign never fails obscurely in a Background daemon.
            run_sh.push_str(
                "if command -v launchctl >/dev/null 2>&1; then\n\
                 mgr=$(launchctl managername 2>/dev/null || true)\n\
                 if [ -n \"$mgr\" ] && [ \"$mgr\" != \"Aqua\" ]; then\n\
                 echo \"g3d-aqua: g3d-termd session is in '$mgr', not 'Aqua' (see tools/macsign/README.md)\" >&2\n\
                 exit 1\n\
                 fi\n\
                 fi\n",
            );
            for line in path_export.iter().chain(cd.iter()) {
                run_sh.push_str(line);
                run_sh.push('\n');
            }
            run_sh.push_str(cmd);
            run_sh.push('\n');

            // Redirect run.sh stdin from /dev/null so unexpected prompts never
            // stall invisibly on the PTY, and emit the exit code on EXIT.
            let inner = r#"trap 'printf "%s\n" "${rc:-137}" >"$4"' EXIT; "$1" </dev/null >"$2" 2>"$3"; rc=$?"#;
            if let Some(export) = &path_export {
                body.push_str(export);
                body.push('\n');
            }
            // Refuse to auto-start a Background daemon over SSH: check g3d is on
            // PATH first (R6), then require an already-running daemon in `ns` (D3).
            body.push_str(
                "command -v g3d >/dev/null 2>&1 || { echo \"g3d-aqua: g3d not found on PATH (check endpoint path_prefix)\" >&2; exit 127; }\n",
            );
            body.push_str(&format!(
                "g3d --ns {} ls >/dev/null 2>&1 || {{ echo \"g3d-aqua: no running g3d-termd daemon in namespace {} (start Aqua LaunchAgent per tools/macsign/README.md)\" >&2; exit 1; }}\n",
                sh_quote(ns),
                ns
            ));
            body.push_str("d=$(mktemp -d) || exit 1\n");
            body.push_str("trap 'rm -rf \"$d\"' EXIT\n");
            body.push_str("mkfifo \"$d/done\" || exit 1\n");
            body.push_str(&format!(
                "printf '%s' {} >\"$d/run.sh\" || exit 1\n",
                sh_quote(&run_sh)
            ));
            body.push_str("chmod 700 \"$d/run.sh\" || exit 1\n");
            // Suppress `g3d new`'s own terminal-creation status line on stdout.
            body.push_str(&format!(
                "g3d --ns {} new --clean \"fleet-deploy-$$\" -- /bin/bash -c {} _ \"$d/run.sh\" \"$d/out\" \"$d/err\" \"$d/done\" >/dev/null || exit $?\n",
                sh_quote(ns),
                sh_quote(inner)
            ));
            // Blocks on the FIFO until the session's EXIT trap writes the code.
            body.push_str("rc=$(cat \"$d/done\")\n");
            body.push_str("cat \"$d/out\"\n");
            body.push_str("cat \"$d/err\" >&2\n");
            body.push_str("exit \"${rc:-1}\"\n");
        }
    }
    Ok(format!("{{\n{body}}} </dev/null\n"))
}

/// Shell snippet defining `fd_sha256 FILE`, printing `<hex>  FILE` with
/// `sha256sum` (GNU, BusyBox) or `shasum -a 256` (macOS).
const SHA256_FN: &str = "fd_sha256() { if command -v sha256sum >/dev/null 2>&1; then sha256sum \"$1\"; elif command -v shasum >/dev/null 2>&1; then shasum -a 256 \"$1\"; else echo 'neither sha256sum nor shasum found' >&2; return 127; fi; }\n";

/// `dir=<bin_dir>` with a leading `~` expanded via `$HOME`.
fn remote_dir_assign(bin_dir: &str) -> String {
    format!(
        "dir={}\ncase \"$dir\" in \"~\") dir=\"$HOME\";; \"~/\"*) dir=\"$HOME/${{dir#\"~/\"}}\";; esac\n",
        sh_quote(bin_dir)
    )
}

/// Remote script printing `__MISSING__` or the file's SHA-256 line.
pub fn sha256_probe_script(bin_dir: &str, dst_rel: &str) -> String {
    let mut s = String::new();
    s.push_str(SHA256_FN);
    s.push_str(&remote_dir_assign(bin_dir));
    s.push_str(&format!("f=\"$dir\"/{}\n", sh_quote(dst_rel)));
    s.push_str("if [ ! -e \"$f\" ]; then echo __MISSING__; exit 0; fi\n");
    s.push_str("fd_sha256 \"$f\"\n");
    s
}

/// Parses [`sha256_probe_script`] output.
pub fn parse_sha256_output(stdout: &str) -> Result<Option<String>> {
    let trimmed = stdout.trim();
    if trimmed == "__MISSING__" {
        return Ok(None);
    }
    let hex = trimmed
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !is_sha256_hex(&hex) {
        bail!("unexpected sha256 output {trimmed:?}");
    }
    Ok(Some(hex))
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn validate_mode(mode: &str) -> Result<u32> {
    if !(3..=4).contains(&mode.len()) || !mode.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
        bail!("invalid octal mode {mode:?}");
    }
    Ok(u32::from_str_radix(mode, 8)?)
}

/// Remote `sh -c` script installing stdin atomically at
/// `<remote_bin_dir>/<remote_dst_rel>`:
/// - When `!transfer.use_sudo`: write `<dst>.new`, verify its SHA-256 (removing
///   it on mismatch), `chmod`, back up a differing `<dst>` to `<dst>.prev`
///   (via `<dst>.prev.new`), then `mv -f <dst>.new <dst>`.
/// - When `transfer.use_sudo`: stage stdin in a private temp dir and verify its
///   SHA-256 BEFORE invoking `sudo -n`, then `sudo -n mkdir -p`, `sudo -n
///   install -m <mode>` to `<dst>.new`, `.prev` backup via `sudo -n cp -p` +
///   `sudo -n mv -f`, and atomic `sudo -n mv -f <dst>.new <dst>`.
pub fn install_script(transfer: &FileTransfer) -> Result<String> {
    let want = transfer.sha256.to_ascii_lowercase();
    if !is_sha256_hex(&want) {
        bail!("invalid sha256 {:?}", transfer.sha256);
    }
    if transfer.use_sudo {
        validate_sudo_mode(&transfer.mode)?;
        validate_sudo_bin_dir(&transfer.remote_bin_dir)?;
    } else {
        validate_mode(&transfer.mode)?;
    }
    let mut s = String::new();
    s.push_str(SHA256_FN);
    s.push_str(&remote_dir_assign(&transfer.remote_bin_dir));
    s.push_str(&format!(
        "dst=\"$dir\"/{}\n",
        sh_quote(&transfer.remote_dst_rel)
    ));
    s.push_str(&format!("want={}\n", sh_quote(&want)));
    if !transfer.use_sudo {
        s.push_str(
            r#"tmp="$dst.new"
fail() { rm -f "$tmp" "$dst.prev.new"; echo "$1" >&2; exit 1; }
mkdir -p "$(dirname "$dst")" || fail "cannot create directory for $dst"
cat >"$tmp" || fail "cannot write $tmp"
got=$(fd_sha256 "$tmp") || fail "cannot hash $tmp"
got=${got%% *}
[ "$got" = "$want" ] || fail "sha256 mismatch on $tmp: got $got, want $want"
"#,
        );
        s.push_str(&format!(
            "chmod {} \"$tmp\" || fail \"cannot chmod $tmp\"\n",
            transfer.mode
        ));
        s.push_str(
            r#"if [ -e "$dst" ]; then
  cur=$(fd_sha256 "$dst") || cur=
  cur=${cur%% *}
  if [ "$cur" != "$want" ]; then
    cp -p "$dst" "$dst.prev.new" || fail "cannot back up $dst"
    mv -f "$dst.prev.new" "$dst.prev" || fail "cannot back up $dst"
  fi
fi
mv -f "$tmp" "$dst" || fail "cannot move $tmp into place"
"#,
        );
        return Ok(s);
    }

    s.push_str(
        r#"stage_dir=$(mktemp -d) || { echo "cannot create staging dir" >&2; exit 1; }
stage="$stage_dir/payload"
cleanup_stage() { rm -rf "$stage_dir"; }
trap cleanup_stage EXIT
tmp="$dst.new"
staged_dest=0
fail() {
  if [ "$staged_dest" = "1" ]; then
    sudo -n rm -f "$tmp" "$dst.prev.new" 2>/dev/null || true
  fi
  echo "$1" >&2
  exit 1
}
cat >"$stage" || fail "cannot write staging file"
got=$(fd_sha256 "$stage") || fail "cannot hash staging file"
got=${got%% *}
[ "$got" = "$want" ] || fail "sha256 mismatch on staged payload for $dst: got $got, want $want"
sudo -n mkdir -p "$(dirname "$dst")" || fail "cannot create directory for $dst"
staged_dest=1
"#,
    );
    s.push_str(&format!(
        "sudo -n install -m {} \"$stage\" \"$tmp\" || fail \"cannot install $tmp\"\n",
        transfer.mode
    ));
    s.push_str(
        r#"if [ -e "$dst" ]; then
  cur=$(fd_sha256 "$dst") || cur=
  cur=${cur%% *}
  if [ "$cur" != "$want" ]; then
    sudo -n cp -p "$dst" "$dst.prev.new" || fail "cannot back up $dst"
    sudo -n mv -f "$dst.prev.new" "$dst.prev" || fail "cannot back up $dst"
  fi
fi
sudo -n mv -f "$tmp" "$dst" || fail "cannot move $tmp into place"
"#,
    );
    Ok(s)
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

fn install_local(transfer: &FileTransfer) -> Result<()> {
    if transfer.use_sudo {
        return install_local_with_sudo(transfer, std::ffi::OsStr::new("sudo"));
    }
    use std::os::unix::fs::PermissionsExt as _;
    let mode = validate_mode(&transfer.mode)?;
    let want = transfer.sha256.to_ascii_lowercase();
    let bin_dir = expand_tilde(&transfer.remote_bin_dir);
    std::fs::create_dir_all(&bin_dir).with_context(|| format!("creating {}", bin_dir.display()))?;
    let dst = bin_dir.join(&transfer.remote_dst_rel);
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }

    let tmp = with_suffix(&dst, ".new");
    let staged = (|| -> Result<()> {
        std::fs::copy(&transfer.local_src, &tmp).with_context(|| {
            format!(
                "copying {} to {}",
                transfer.local_src.display(),
                tmp.display()
            )
        })?;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(mode))
            .with_context(|| format!("chmod {} {}", transfer.mode, tmp.display()))?;
        let got = sha256_file(&tmp)?;
        if got != want {
            bail!(
                "sha256 mismatch on {}: got {got}, want {want}",
                tmp.display()
            );
        }
        if dst.exists() && sha256_file(&dst)? != want {
            let prev_new = with_suffix(&dst, ".prev.new");
            let prev = with_suffix(&dst, ".prev");
            std::fs::copy(&dst, &prev_new)
                .with_context(|| format!("backing up {}", dst.display()))?;
            std::fs::rename(&prev_new, &prev)
                .with_context(|| format!("renaming backup to {}", prev.display()))?;
        }
        std::fs::rename(&tmp, &dst)
            .with_context(|| format!("renaming {} to {}", tmp.display(), dst.display()))
    })();
    if staged.is_err() {
        let _ = std::fs::remove_file(&tmp);
        let _ = std::fs::remove_file(with_suffix(&dst, ".prev.new"));
    }
    staged
}

/// Local atomic install using non-interactive `sudo -n` (`sudo_bin` is
/// parameterized so unit tests can exercise it with a mock `sudo` binary).
///
/// Stages `transfer.local_src` into a private `0700` temp directory first,
/// hashes and verifies that staged copy, and passes the verified staged copy
/// to `sudo -n install` so a concurrent rebuild of `local_src` cannot cause
/// TOCTOU installation of unverified bytes.
pub fn install_local_with_sudo(transfer: &FileTransfer, sudo_bin: &std::ffi::OsStr) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt as _;

    let want = transfer.sha256.to_ascii_lowercase();
    if !is_sha256_hex(&want) {
        bail!("invalid sha256 {:?}", transfer.sha256);
    }
    validate_sudo_mode(&transfer.mode)?;
    validate_sudo_bin_dir(&transfer.remote_bin_dir)?;

    let stage_dir = tempfile::Builder::new()
        .prefix("fleet-deploy-stage-")
        .tempdir()
        .context("creating private local staging dir")?;
    let stage_payload = stage_dir.path().join("payload");
    {
        let mut src = std::fs::File::open(&transfer.local_src)
            .with_context(|| format!("opening {} for staging", transfer.local_src.display()))?;
        let mut dst_stage = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&stage_payload)
            .with_context(|| format!("creating staging file {}", stage_payload.display()))?;
        std::io::copy(&mut src, &mut dst_stage).with_context(|| {
            format!(
                "staging {} into {}",
                transfer.local_src.display(),
                stage_payload.display()
            )
        })?;
        dst_stage.flush()?;
    }

    let got = sha256_file(&stage_payload)?;
    if got != want {
        bail!(
            "sha256 mismatch on staged payload for {}: got {got}, want {want}",
            transfer.local_src.display()
        );
    }

    let bin_dir = PathBuf::from(&transfer.remote_bin_dir);
    let dst = bin_dir.join(&transfer.remote_dst_rel);
    let tmp = with_suffix(&dst, ".new");
    let prev_new = with_suffix(&dst, ".prev.new");
    let prev = with_suffix(&dst, ".prev");

    let run_sudo = |args: &[&std::ffi::OsStr], desc: &str| -> Result<()> {
        let out = Command::new(sudo_bin)
            .arg("-n")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .with_context(|| format!("spawning sudo -n for {desc}"))?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            bail!(
                "sudo -n {desc} failed (exit {}): {}",
                out.status.code().unwrap_or(1),
                err.trim()
            );
        }
        Ok(())
    };

    if let Some(parent) = dst.parent() {
        run_sudo(
            &[
                std::ffi::OsStr::new("mkdir"),
                std::ffi::OsStr::new("-p"),
                parent.as_os_str(),
            ],
            &format!("mkdir -p {}", parent.display()),
        )?;
    }

    let staged = (|| -> Result<()> {
        run_sudo(
            &[
                std::ffi::OsStr::new("install"),
                std::ffi::OsStr::new("-m"),
                std::ffi::OsStr::new(&transfer.mode),
                stage_payload.as_os_str(),
                tmp.as_os_str(),
            ],
            &format!("install -m {} {}", transfer.mode, tmp.display()),
        )?;
        if dst.exists() && sha256_file(&dst)? != want {
            run_sudo(
                &[
                    std::ffi::OsStr::new("cp"),
                    std::ffi::OsStr::new("-p"),
                    dst.as_os_str(),
                    prev_new.as_os_str(),
                ],
                &format!("cp -p {} {}", dst.display(), prev_new.display()),
            )?;
            run_sudo(
                &[
                    std::ffi::OsStr::new("mv"),
                    std::ffi::OsStr::new("-f"),
                    prev_new.as_os_str(),
                    prev.as_os_str(),
                ],
                &format!("mv -f {} {}", prev_new.display(), prev.display()),
            )?;
        }
        run_sudo(
            &[
                std::ffi::OsStr::new("mv"),
                std::ffi::OsStr::new("-f"),
                tmp.as_os_str(),
                dst.as_os_str(),
            ],
            &format!("mv -f {} {}", tmp.display(), dst.display()),
        )
    })();

    if staged.is_err() {
        let _ = Command::new(sudo_bin)
            .args(["-n", "rm", "-f"])
            .arg(&tmp)
            .arg(&prev_new)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    drop(stage_dir);
    staged
}
