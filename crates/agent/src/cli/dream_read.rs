//! `agent dream read`: a dream's agent reads anything on this machine, a
//! file with its secrets redacted in place, or a directory listed with
//! sizes and ages (docs/DREAMING.md, "The dream agent and its narrow
//! toolset"). The owner, 2026-12-02: the more a dream is kept from reading,
//! the more it misses what it was meant to find; secrets are still redacted
//! at read time. What it never reads is agent_dream::secrets'.

use std::fmt::Write as _;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use agent_dream::secrets;

use super::command::{ArgRule, Def, Doc};
use super::dream::{ANY_ROLE, own_worker};
use super::root::Ctx;

/// The most lines one read prints.
const MAX_LINES: usize = 400;
/// A line longer than this is cut (with how much was cut).
const MAX_LINE: usize = 2000;
/// The most entries a directory listing prints.
const MAX_ENTRIES: usize = 300;
/// The most of a file one read takes in; the rest is said, not read.
const MAX_BYTES: u64 = 4 << 20;
/// How much of a file is looked at to tell text from binary.
const SNIFF: usize = 8192;

pub const READ: Doc = Doc {
    use_line: "read <path>",
    short: "Read any file (secrets redacted) or list any directory (a dream's agent)",
    long: r#"Read prints a regular file anywhere on this machine with each secret in
it redacted in place (tokens, keyed secrets, sign-in URLs, emails,
private keys become [redacted: ...]), its lines numbered; --start N and
--lines M page through a long one, and only its first 4 MB are read. A
directory is listed instead: each entry with its kind, size and age,
newest first. A device, pipe or socket is refused.

Secret stores are refused, and a dream never needs them: ssh and gpg
keys, cloud and git credentials, browser profiles, the bus's keys, .env
and key files and the like. A session's transcript is refused too: agent
logs reads it, with its secrets redacted and its pasted blocks labelled.
These refusals are this verb's own; a dream's Read tool has deny rules
for the same stores. Only a dream's own agent runs it."#,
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
    let home = secrets::home();
    let path = expand(&args.args[0], &home)?;
    if let Some(why) = secrets::refused(&path, &home) {
        anyhow::bail!("{} is {why}: a dream doesn't read it", path.display());
    }
    // Where it leads, for its kind: a device, pipe or socket never ends.
    let md = std::fs::metadata(&path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    if md.is_dir() {
        return ctx.write_out(&list_dir(&path, &home)?);
    }
    if !md.is_file() {
        anyhow::bail!(
            "{} isn't a regular file or a directory (a device, pipe or socket): a dream doesn't read it",
            path.display()
        );
    }
    ctx.write_out(&read_file(
        &path,
        md.len(),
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

/// A directory's entries, newest first: kind, size, age, name. Secret
/// stores inside it are listed, marked, never opened.
fn list_dir(dir: &Path, home: &str) -> anyhow::Result<String> {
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
        } else if md.is_file() {
            "file"
        } else {
            "othr"
        };
        let size = if md.is_file() {
            agent_dream::state::human_bytes(md.len())
        } else {
            "-".to_string()
        };
        let at = md.modified().unwrap_or(std::time::UNIX_EPOCH);
        let age = now
            .duration_since(at)
            .map(|d| agent_dream::state::format_age(d.as_secs()))
            .unwrap_or_else(|_| "0s".to_string());
        let mark = if secrets::refused(&e.path(), home).is_some() {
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

/// Lines start.. of a regular text file of `size` bytes, numbered, each
/// secret redacted in place: its first SNIFF bytes tell text from binary,
/// and at most MAX_BYTES are read.
fn read_file(path: &Path, size: u64, start: usize, lines: usize) -> anyhow::Result<String> {
    let f = std::fs::File::open(path).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    let mut bytes = Vec::new();
    f.take(MAX_BYTES)
        .read_to_end(&mut bytes)
        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    if bytes.iter().take(SNIFF).any(|&b| b == 0) {
        return Ok(format!(
            "{}: a binary file ({}), not printed\n",
            path.display(),
            agent_dream::state::human_bytes(size)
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
    if size > MAX_BYTES {
        let _ = writeln!(
            b,
            "(read the first {} of {}; the rest was left out)",
            agent_dream::state::human_bytes(MAX_BYTES),
            agent_dream::state::human_bytes(size)
        );
    }
    Ok(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_redacted_numbered_paged_and_bounded() {
        let dir = std::env::temp_dir().join(format!("dream-read-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("unit.conf");
        std::fs::write(
            &f,
            "[Service]\nEnvironment=API_KEY=sk-ant-abcdefabcdefabcdefabcdef0123\nExecStart=/usr/bin/x\n",
        )
        .unwrap();
        let size = std::fs::metadata(&f).unwrap().len();
        let out = read_file(&f, size, 1, 400).unwrap();
        assert!(out.contains("     1  [Service]\n"), "{out}");
        assert!(
            !out.contains("sk-ant-abcdef"),
            "a secret is redacted:\n{out}"
        );
        assert!(out.contains("[redacted"), "{out}");
        let out = read_file(&f, size, 2, 1).unwrap();
        assert!(out.starts_with("     2  "), "{out}");
        assert!(
            out.contains("(lines 2-2 of 3; --start 3 reads on)"),
            "{out}"
        );
        std::fs::write(dir.join("bin"), [0u8, 1, 2, 3]).unwrap();
        assert!(
            read_file(&dir.join("bin"), 4, 1, 10)
                .unwrap()
                .contains("a binary file")
        );
        // A file bigger than the bound is read only so far, and says so.
        let big = dir.join("big.txt");
        let line = "x".repeat(99) + "\n";
        std::fs::write(&big, line.repeat(50_000)).unwrap();
        let size = std::fs::metadata(&big).unwrap().len();
        assert!(size > MAX_BYTES);
        let out = read_file(&big, size, 1, 1).unwrap();
        assert!(out.contains("the rest was left out"), "{out}");
        let listing = list_dir(&dir, "/home/user").unwrap();
        assert!(listing.contains("unit.conf"), "{listing}");
        assert!(listing.contains("(3 entries, newest first)"), "{listing}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
