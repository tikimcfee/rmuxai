//! `agent dream read`: a dream's agent reads anything on this machine, a
//! file with its secrets redacted in place, or a directory listed with
//! sizes and ages (docs/DREAMING.md, "Reading anything"). Ivan, 2026-12-02:
//! the more a dream is kept from reading, the more it misses what it was
//! meant to find; secrets are still redacted at read time.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use super::command::{ArgRule, Def, Doc};
use super::dream::{ANY_ROLE, own_worker};
use super::root::Ctx;

/// The most lines one read prints.
const MAX_LINES: usize = 400;
/// A line longer than this is cut (with how much was cut).
const MAX_LINE: usize = 2000;
/// The most entries a directory listing prints.
const MAX_ENTRIES: usize = 300;

pub const READ: Doc = Doc {
    use_line: "read <path>",
    short: "Read any file (secrets redacted) or list any directory (a dream's agent)",
    long: r#"Read prints a file anywhere on this machine with each secret in it
redacted in place (tokens, keyed secrets, sign-in URLs, emails, private
keys become [redacted: ...]), its lines numbered; --start N and --lines M
page through a long one. A directory is listed instead: each entry with
its kind, size and age, newest first.

Secret stores are refused, and a dream never needs them: ssh and gpg
keys, cloud and git credentials, the bus's keys, .env files and the
like. A session's transcript is refused too: agent logs reads it, with
its secrets redacted and its pasted blocks labelled. Only a dream's own
agent runs it."#,
    example: "  agent dream read /var/tmp\n  agent dream read ~/.config/systemd/user/rmuxai-bus.service\n  agent dream read /srv/app/docs/HANDOFF.md --start 200 --lines 100",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ReadArgs {
    #[arg(
        long = "start",
        value_name = "int",
        default_value_t = 1,
        help = "The first line to print (1 is the first)"
    )]
    pub start: usize,
    #[arg(
        long = "lines",
        value_name = "int",
        default_value_t = MAX_LINES,
        help = "How many lines to print (at most 400)"
    )]
    pub lines: usize,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn read_def() -> Def {
    leaf!(READ, ReadArgs, run_read)
}

pub fn run_read(ctx: &Ctx, args: &ReadArgs) -> anyhow::Result<()> {
    own_worker(ctx, "read", ANY_ROLE)?;
    let home = std::env::var("HOME").unwrap_or_default();
    let path = expand(&args.args[0], &home)?;
    let bus_dir = Path::new(&ctx.data_dir()).join("bus");
    if let Some(why) = refused(&path, &home, &bus_dir) {
        anyhow::bail!("{} is {why}: a dream doesn't read it", path.display());
    }
    let md = std::fs::metadata(&path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    if md.is_dir() {
        return ctx.write_out(&list_dir(&path, &home, &bus_dir)?);
    }
    ctx.write_out(&read_file(
        &path,
        args.start.max(1),
        args.lines.clamp(1, MAX_LINES),
    )?)
}

/// path made absolute, `~` expanded, `.` and `..` resolved by name.
fn expand(arg: &str, home: &str) -> anyhow::Result<PathBuf> {
    let s = match arg.strip_prefix("~/") {
        Some(rest) => format!("{home}/{rest}"),
        None if arg == "~" => home.to_string(),
        None => arg.to_string(),
    };
    let abs = std::path::absolute(&s)?;
    Ok(PathBuf::from(agent_base::gostd::filepath::clean(
        &abs.to_string_lossy(),
    )))
}

/// Why a dream may not read path, or None: a secret store (resolved through
/// symlinks too), or a transcript, which agent logs reads redacted.
pub(crate) fn refused(path: &Path, home: &str, bus_dir: &Path) -> Option<&'static str> {
    let real = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    for p in [path, real.as_path()] {
        if let Some(why) = refused_by_name(p, home, bus_dir) {
            return Some(why);
        }
    }
    None
}

fn refused_by_name(p: &Path, home: &str, bus_dir: &Path) -> Option<&'static str> {
    let s = p.to_string_lossy();
    let under = |dir: &str| {
        let d = format!("{home}/{dir}");
        s == d.as_str() || s.starts_with(&format!("{d}/"))
    };
    const SECRET_DIRS: &[&str] = &[
        ".ssh",
        ".gnupg",
        ".aws",
        ".azure",
        ".kube",
        ".password-store",
        ".config/gh",
        ".config/gcloud",
        ".config/op",
        ".local/share/keyrings",
        ".mozilla",
        ".config/google-chrome",
        ".config/chromium",
    ];
    if !home.is_empty() && SECRET_DIRS.iter().any(|d| under(d)) {
        return Some("a secret store");
    }
    if p.starts_with(bus_dir) {
        return Some("the bus's keys and identity");
    }
    let name = p
        .file_name()
        .map(|n| n.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();
    const SECRET_NAMES: &[&str] = &[
        ".netrc",
        ".git-credentials",
        ".credentials.json",
        "credentials",
        "credentials.json",
        ".pgpass",
        ".npmrc",
        ".pypirc",
        "id_rsa",
        "id_ed25519",
        "id_ecdsa",
    ];
    if SECRET_NAMES.contains(&name.as_str())
        || name == ".env"
        || name.starts_with(".env.")
        || [".pem", ".key", ".p12", ".pfx", ".kdbx", ".keystore"]
            .iter()
            .any(|x| name.ends_with(x))
        || (s.contains("/.docker/") && name == "config.json")
    {
        return Some("a credentials or key file");
    }
    if name.ends_with(".jsonl")
        && (s.contains("/.claude/projects/") || s.contains("/antigravity-cli/brain/"))
    {
        return Some("a session transcript (agent logs reads it, redacted)");
    }
    None
}

/// A directory's entries, newest first: kind, size, age, name. Secret
/// stores inside it are listed, marked, never opened.
fn list_dir(dir: &Path, home: &str, bus_dir: &Path) -> anyhow::Result<String> {
    let rd = std::fs::read_dir(dir).map_err(|e| anyhow::anyhow!("{}: {e}", dir.display()))?;
    let now = std::time::SystemTime::now();
    let mut entries: Vec<(std::time::SystemTime, String)> = Vec::new();
    for e in rd.flatten() {
        let Ok(md) = std::fs::symlink_metadata(e.path()) else {
            continue;
        };
        let kind = if md.is_dir() {
            "dir "
        } else if md.file_type().is_symlink() {
            "link"
        } else {
            "file"
        };
        let size = if md.is_dir() {
            "-".to_string()
        } else {
            agent_dream::state::human_bytes(md.len())
        };
        let at = md.modified().unwrap_or(std::time::UNIX_EPOCH);
        let age = now
            .duration_since(at)
            .map(|d| agent_dream::state::format_age(d.as_secs()))
            .unwrap_or_else(|_| "0s".to_string());
        let mark = if refused(&e.path(), home, bus_dir).is_some() {
            "  (not read: secret)"
        } else {
            ""
        };
        entries.push((
            at,
            format!(
                "{kind} {size:>9} {age:>5}  {}{mark}",
                e.file_name().to_string_lossy()
            ),
        ));
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let mut b = format!(
        "{} ({} entries, newest first)\n",
        dir.display(),
        entries.len()
    );
    for (_, line) in entries.iter().take(MAX_ENTRIES) {
        let _ = writeln!(b, "{line}");
    }
    if entries.len() > MAX_ENTRIES {
        let _ = writeln!(b, "({} more)", entries.len() - MAX_ENTRIES);
    }
    Ok(b)
}

/// Lines start.. of a text file, numbered, each secret redacted in place.
fn read_file(path: &Path, start: usize, lines: usize) -> anyhow::Result<String> {
    let bytes = std::fs::read(path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    if bytes.iter().take(8192).any(|&b| b == 0) {
        return Ok(format!(
            "{}: a binary file ({}), not printed\n",
            path.display(),
            agent_dream::state::human_bytes(bytes.len() as u64)
        ));
    }
    let text = String::from_utf8_lossy(&bytes);
    let redacted = agent_dream::scrub::redact(&text);
    let all: Vec<&str> = redacted.lines().collect();
    let total = all.len();
    let from = (start - 1).min(total);
    let to = (from + lines).min(total);
    let mut b = String::new();
    for (i, line) in all[from..to].iter().enumerate() {
        let n = from + i + 1;
        if line.chars().count() > MAX_LINE {
            let cut: String = line.chars().take(MAX_LINE).collect();
            let _ = writeln!(
                b,
                "{n:>6}  {cut} [… {} more characters]",
                line.chars().count() - MAX_LINE
            );
        } else {
            let _ = writeln!(b, "{n:>6}  {line}");
        }
    }
    if to < total {
        let _ = writeln!(
            b,
            "(lines {}-{to} of {total}; --start {} reads on)",
            from + 1,
            to + 1
        );
    } else if total == 0 {
        let _ = writeln!(b, "({} is empty)", path.display());
    }
    Ok(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_stores_and_transcripts_are_refused() {
        let home = "/home/user";
        let bus = Path::new("/home/user/.local/bin/.rmuxai/bus");
        for p in [
            "/home/user/.ssh/id_ed25519",
            "/home/user/.ssh",
            "/home/user/.gnupg/pubring.kbx",
            "/home/user/.aws/credentials",
            "/home/user/.config/gh/hosts.yml",
            "/home/user/.git-credentials",
            "/home/user/.netrc",
            "/home/user/.claude/.credentials.json",
            "/home/user/.local/bin/.rmuxai/bus/key.pem",
            "/srv/app/.env",
            "/srv/app/.env.local",
            "/srv/app/certs/server.key",
            "/srv/app/tls.pem",
            "/home/user/.docker/config.json",
            "/home/user/.claude/projects/-srv-app/3f3a9c.jsonl",
        ] {
            assert!(
                refused(Path::new(p), home, bus).is_some(),
                "{p}: want refused"
            );
        }
        for p in [
            "/var/tmp/rmuxai-wt-x",
            "/home/user/.config/systemd/user/rmuxai-bus.service",
            "/home/user/.claude/projects/-srv-app/memory/MEMORY.md",
            "/srv/app/docs/HANDOFF.md",
            "/srv/app/.envrc.example.md",
            "/home/user/.sshrc",
            "/srv/app/package.json",
        ] {
            assert!(refused(Path::new(p), home, bus).is_none(), "{p}: want read");
        }
    }

    #[test]
    fn a_file_is_redacted_numbered_and_paged() {
        let dir = std::env::temp_dir().join(format!("dream-read-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("unit.conf");
        std::fs::write(
            &f,
            "[Service]\nEnvironment=API_KEY=sk-ant-abcdefabcdefabcdefabcdef0123\nExecStart=/usr/bin/x\n",
        )
        .unwrap();
        let out = read_file(&f, 1, 400).unwrap();
        assert!(out.contains("     1  [Service]\n"), "{out}");
        assert!(
            !out.contains("sk-ant-abcdef"),
            "a secret is redacted:\n{out}"
        );
        assert!(out.contains("[redacted"), "{out}");
        let out = read_file(&f, 2, 1).unwrap();
        assert!(out.starts_with("     2  "), "{out}");
        assert!(
            out.contains("(lines 2-2 of 3; --start 3 reads on)"),
            "{out}"
        );
        std::fs::write(dir.join("bin"), [0u8, 1, 2, 3]).unwrap();
        assert!(
            read_file(&dir.join("bin"), 1, 10)
                .unwrap()
                .contains("a binary file")
        );
        let listing = list_dir(&dir, "/home/user", Path::new("/nonexistent")).unwrap();
        assert!(listing.contains("unit.conf"), "{listing}");
        assert!(listing.contains("(2 entries, newest first)"), "{listing}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
