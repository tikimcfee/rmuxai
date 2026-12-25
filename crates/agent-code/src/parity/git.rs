//! Read-only git plumbing helpers for `agent code parity`.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write as IoWrite};
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

use super::ChangedFile;

fn git_cmd(repo: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(repo)
        .args([
            "--no-pager",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.quotePath=false",
            "-c",
            "diff.external=",
        ])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0");
    cmd
}

pub(super) fn git_resolve_commit(repo: &Path, rev: &str) -> Result<String> {
    let spec = format!("{rev}^{{commit}}");
    let out = git_cmd(repo)
        .stdin(Stdio::null())
        .args(["rev-parse", "--verify", "--end-of-options", &spec])
        .output()
        .with_context(|| format!("running git rev-parse {rev:?}"))?;
    if !out.status.success() {
        bail!(
            "cannot resolve revision {rev:?} in {}: {}",
            repo.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub(super) fn git_merge_base(repo: &Path, a: &str, b: &str) -> Result<String> {
    let out = git_cmd(repo)
        .stdin(Stdio::null())
        .args(["merge-base", "--end-of-options", a, b])
        .output()
        .with_context(|| format!("running git merge-base {a} {b}"))?;
    if !out.status.success() {
        bail!(
            "cannot find merge-base of {a} and {b}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub(super) fn git_changed_files(
    repo: &Path,
    base_sha: &str,
    head_sha: &str,
) -> Result<Vec<ChangedFile>> {
    let status_out = git_cmd(repo)
        .stdin(Stdio::null())
        .args([
            "diff",
            "--name-status",
            "-M",
            "--no-ext-diff",
            "--no-textconv",
            "-z",
            "--end-of-options",
            base_sha,
            head_sha,
        ])
        .output()
        .context("running git diff --name-status")?;
    if !status_out.status.success() {
        bail!(
            "git diff --name-status failed: {}",
            String::from_utf8_lossy(&status_out.stderr).trim()
        );
    }

    let numstat_out = git_cmd(repo)
        .stdin(Stdio::null())
        .args([
            "diff",
            "--numstat",
            "-M",
            "--no-ext-diff",
            "--no-textconv",
            "-z",
            "--end-of-options",
            base_sha,
            head_sha,
        ])
        .output()
        .context("running git diff --numstat")?;
    if !numstat_out.status.success() {
        bail!(
            "git diff --numstat failed: {}",
            String::from_utf8_lossy(&numstat_out.stderr).trim()
        );
    }

    let mut files = parse_name_status_z(&status_out.stdout);
    let counts = parse_numstat_z(&numstat_out.stdout);
    for f in &mut files {
        if let Some(&(add, rem)) = counts.get(&f.path) {
            f.added_lines = add;
            f.removed_lines = rem;
        }
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

fn parse_name_status_z(raw: &[u8]) -> Vec<ChangedFile> {
    let mut parts = raw
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned());
    let mut out = Vec::new();
    while let Some(status) = parts.next() {
        let ch = status.chars().next().unwrap_or('M');
        if ch == 'R' || ch == 'C' {
            let Some(old_path) = parts.next() else {
                break;
            };
            let Some(new_path) = parts.next() else {
                break;
            };
            out.push(ChangedFile {
                status: ch.to_string(),
                path: new_path,
                old_path: Some(old_path),
                added_lines: 0,
                removed_lines: 0,
            });
        } else {
            let Some(path) = parts.next() else {
                break;
            };
            out.push(ChangedFile {
                status: ch.to_string(),
                path,
                old_path: None,
                added_lines: 0,
                removed_lines: 0,
            });
        }
    }
    out
}

fn parse_numstat_z(raw: &[u8]) -> BTreeMap<String, (usize, usize)> {
    let mut map = BTreeMap::new();
    let mut i = 0;
    let n = raw.len();
    while i < n {
        let Some(nul) = raw[i..].iter().position(|&b| b == 0) else {
            break;
        };
        let entry = String::from_utf8_lossy(&raw[i..i + nul]).into_owned();
        i += nul + 1;
        let mut cols = entry.splitn(3, '\t');
        let (Some(add_s), Some(rem_s), Some(path_part)) = (cols.next(), cols.next(), cols.next())
        else {
            continue;
        };
        let add = add_s.parse::<usize>().unwrap_or(0);
        let rem = rem_s.parse::<usize>().unwrap_or(0);
        if path_part.is_empty() {
            let Some(nul1) = raw[i..].iter().position(|&b| b == 0) else {
                break;
            };
            i += nul1 + 1;
            let Some(nul2) = raw[i..].iter().position(|&b| b == 0) else {
                break;
            };
            let new_path = String::from_utf8_lossy(&raw[i..i + nul2]).into_owned();
            i += nul2 + 1;
            map.insert(new_path, (add, rem));
        } else {
            map.insert(path_part.to_string(), (add, rem));
        }
    }
    map
}

/// Reads multiple `<sha>:<path>` blobs in a single `git cat-file --batch -Z` invocation.
/// Uses NUL-delimited protocol (`-Z`) so filenames containing newlines can never desync
/// framing, and drains stderr on a background thread so pipes can never deadlock.
pub(super) fn read_git_blobs(
    repo: &Path,
    specs: &[(String, String)],
) -> Result<BTreeMap<(String, String), String>> {
    if specs.is_empty() {
        return Ok(BTreeMap::new());
    }
    for (sha, path) in specs {
        if sha.contains('\0') || path.contains('\0') {
            bail!("git blob spec contains NUL byte: {sha:?}:{path:?}");
        }
    }

    let mut child = git_cmd(repo)
        .args(["cat-file", "--batch", "-Z"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawning git cat-file --batch -Z")?;

    let mut stdin = child.stdin.take().context("opening git cat-file stdin")?;
    let specs_owned: Vec<(String, String)> = specs.to_vec();
    let writer = std::thread::spawn(move || -> std::io::Result<()> {
        for (sha, path) in &specs_owned {
            stdin.write_all(sha.as_bytes())?;
            stdin.write_all(b":")?;
            stdin.write_all(path.as_bytes())?;
            stdin.write_all(&[0u8])?;
        }
        stdin.flush()?;
        Ok(())
    });

    let mut stderr = child.stderr.take().context("opening git cat-file stderr")?;
    let err_reader = std::thread::spawn(move || -> String {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        String::from_utf8_lossy(&buf).into_owned()
    });

    let stdout = child.stdout.take().context("opening git cat-file stdout")?;
    let mut reader = BufReader::new(stdout);
    let mut out = BTreeMap::new();
    let mut header_bytes = Vec::new();

    for (sha, path) in specs {
        header_bytes.clear();
        let read = reader
            .read_until(0, &mut header_bytes)
            .context("reading git cat-file -Z header")?;
        if read == 0 {
            break;
        }
        if header_bytes.last() == Some(&0) {
            header_bytes.pop();
        }
        let header = String::from_utf8_lossy(&header_bytes);
        if header.ends_with(" missing") {
            continue;
        }
        let mut parts = header.split_whitespace();
        let _oid = parts.next();
        let kind = parts.next().unwrap_or("");
        let size: usize = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
        let mut buf = vec![0u8; size];
        reader
            .read_exact(&mut buf)
            .context("reading git cat-file blob")?;
        // `-Z` terminates the blob payload with a single NUL byte.
        let mut nul = [0u8; 1];
        reader
            .read_exact(&mut nul)
            .context("reading git cat-file -Z trailer NUL")?;
        if kind == "blob" {
            out.insert(
                (sha.clone(), path.clone()),
                String::from_utf8_lossy(&buf).into_owned(),
            );
        }
    }

    let _ = writer.join();
    let err_text = err_reader.join().unwrap_or_default();
    let status = child.wait().context("waiting for git cat-file")?;
    if !status.success() {
        bail!(
            "git cat-file --batch -Z exited with {status}: {}",
            err_text.trim()
        );
    }
    Ok(out)
}
