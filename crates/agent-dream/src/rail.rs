//! The light rail for a sleep dream (docs/DREAMING-SLEEP.md): the few
//! things a dreaming agent, or a helper it spawned, is refused even though
//! it runs without permission prompts. Everything else is its own judgment;
//! the snapshot taken when the dream started is the undo.
//!
//! The rail reads a shell command's text, so it is a guard against
//! accidents, not a sandbox: it splits the line into simple commands
//! (through `;`, `&&`, `|`, `$(...)`, `bash -c '...'`, `env`, `timeout` and
//! the like), follows `cd`, and checks each against what is refused:
//!
//! - root: `sudo`, `su`, `doas`, `pkexec`;
//! - the undo: `btrfs`, `snapper`, `dream-snapshot`;
//! - the live machine: `systemctl`/`loginctl` verbs that change units,
//!   `reboot`, `shutdown`, `pkill`, `killall`;
//! - a default branch (main, master): commit, merge, rebase, reset, pull,
//!   cherry-pick, revert or am while on one, and forcing, deleting or
//!   renaming one;
//! - pushes other than of `dream/<id>/...` branches (those are scanned by
//!   the caller);
//! - installs: `make install*`, `cargo install`, `agent hooks|skill install`,
//!   and writing under the protected paths (the installed binaries, system
//!   directories, systemd units, Claude's settings);
//! - the bus and other hosts: `agent bus` (but `status`), and `agent`
//!   commands aimed at `name@host` or `--host`;
//! - a person's calls: `agent approve|deny|keys|key`, `agent manage`, and
//!   starting, scheduling or snapshotting dreams.

use std::path::{Component, Path, PathBuf};

/// What the rail needs to know about the caller and the machine.
pub struct Rail<'a> {
    /// The sleep dream's id: its branches are `dream/<id>/...`.
    pub dream_id: i64,
    /// The directory the command runs in.
    pub cwd: &'a str,
    /// The home directory, for `~`.
    pub home: &'a str,
    /// Paths no write may land under.
    pub protected: &'a [String],
    /// Paths under a protected one that may still be written (the agent
    /// data directory next to the installed binary).
    pub writable: &'a [String],
}

/// What the rail asks of the repositories a command touches.
pub trait Repos {
    /// The branch checked out in the repository at `dir`, if any.
    fn current_branch(&self, dir: &Path) -> Option<String>;
    /// Why pushing `refs` from the repository at `dir` is refused (the push
    /// scan found something, or there is no scan), or None to let it go.
    fn push_refused(&self, dir: &Path, refs: &[String]) -> Option<String>;
}

const DEFAULT_BRANCHES: &[&str] = &["main", "master"];

fn is_default(branch: &str) -> bool {
    let b = branch
        .strip_prefix("refs/heads/")
        .unwrap_or(branch)
        .trim_start_matches('+');
    DEFAULT_BRANCHES.contains(&b)
}

// Splitting a command line.

/// One simple command: its words, the targets of its output redirections,
/// and whether it was found inside `$(...)` or backticks.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Simple {
    pub words: Vec<String>,
    pub writes: Vec<String>,
}

/// Splits a command line into simple commands, quotes removed. It knows
/// quoting (single, double, backslash), the operators that join commands,
/// `$(...)`, backticks and output redirections; it doesn't expand anything.
pub fn split(line: &str) -> Vec<Simple> {
    let mut out = Vec::new();
    let mut cur = Simple::default();
    let mut word = String::new();
    let mut in_word = false;
    let mut redirect = false;
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0;
    let finish_word =
        |cur: &mut Simple, word: &mut String, in_word: &mut bool, redirect: &mut bool| {
            if *in_word {
                if *redirect {
                    cur.writes.push(std::mem::take(word));
                    *redirect = false;
                } else {
                    cur.words.push(std::mem::take(word));
                }
                *in_word = false;
            }
        };
    let finish_cmd = |out: &mut Vec<Simple>, cur: &mut Simple| {
        if !cur.words.is_empty() || !cur.writes.is_empty() {
            out.push(std::mem::take(cur));
        }
    };
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\'' => {
                in_word = true;
                i += 1;
                while i < chars.len() && chars[i] != '\'' {
                    word.push(chars[i]);
                    i += 1;
                }
            }
            '"' => {
                in_word = true;
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == '\\' && i + 1 < chars.len() {
                        i += 1;
                    }
                    // A $( inside double quotes is still a command.
                    if chars[i] == '$' && chars.get(i + 1) == Some(&'(') {
                        let (inner, end) = balanced(&chars, i + 2);
                        out.extend(split(&inner));
                        i = end;
                        continue;
                    }
                    word.push(chars[i]);
                    i += 1;
                }
            }
            '\\' => {
                if i + 1 < chars.len() && chars[i + 1] != '\n' {
                    word.push(chars[i + 1]);
                    in_word = true;
                }
                i += 1;
            }
            '$' if chars.get(i + 1) == Some(&'(') => {
                let (inner, end) = balanced(&chars, i + 2);
                out.extend(split(&inner));
                i = end;
                continue;
            }
            '`' => {
                let start = i + 1;
                let mut end = start;
                while end < chars.len() && chars[end] != '`' {
                    end += 1;
                }
                out.extend(split(&chars[start..end].iter().collect::<String>()));
                i = end;
            }
            ' ' | '\t' => finish_word(&mut cur, &mut word, &mut in_word, &mut redirect),
            ';' | '&' | '|' | '\n' | '(' | ')' | '{' | '}' if !in_word || c != '{' && c != '}' => {
                // `&>` and `>&` are redirections, not operators.
                if c == '&' && chars.get(i + 1) == Some(&'>') {
                    finish_word(&mut cur, &mut word, &mut in_word, &mut redirect);
                    redirect = true;
                    i += 2;
                    if chars.get(i) == Some(&'>') {
                        i += 1;
                    }
                    continue;
                }
                finish_word(&mut cur, &mut word, &mut in_word, &mut redirect);
                finish_cmd(&mut out, &mut cur);
            }
            '>' => {
                // A leading fd number (2>) belongs to the redirection.
                if in_word && word.chars().all(|d| d.is_ascii_digit()) {
                    word.clear();
                    in_word = false;
                }
                finish_word(&mut cur, &mut word, &mut in_word, &mut redirect);
                i += 1;
                if chars.get(i) == Some(&'>') {
                    i += 1;
                }
                if chars.get(i) == Some(&'&') {
                    // 2>&1: a descriptor, not a file.
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                    continue;
                }
                redirect = true;
                continue;
            }
            '<' => {
                finish_word(&mut cur, &mut word, &mut in_word, &mut redirect);
                // An input redirection's file is read, not written: skip it.
                i += 1;
                while i < chars.len() && (chars[i] == '<' || chars[i] == ' ') {
                    i += 1;
                }
                while i < chars.len() && !" \t;&|\n".contains(chars[i]) {
                    i += 1;
                }
                continue;
            }
            _ => {
                word.push(c);
                in_word = true;
            }
        }
        i += 1;
    }
    finish_word(&mut cur, &mut word, &mut in_word, &mut redirect);
    finish_cmd(&mut out, &mut cur);
    out
}

/// The text inside a `$(`...`)` whose body starts at `start`, and the index
/// just past its closing parenthesis.
fn balanced(chars: &[char], start: usize) -> (String, usize) {
    let mut depth = 1;
    let mut i = start;
    while i < chars.len() {
        match chars[i] {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return (chars[start..i].iter().collect(), i + 1);
                }
            }
            _ => {}
        }
        i += 1;
    }
    (chars[start..].iter().collect(), chars.len())
}

fn base(word: &str) -> &str {
    word.rsplit('/').next().unwrap_or(word)
}

/// Strips what only wraps a command (`env A=1`, `timeout 5`, `nohup`, ...)
/// and leading assignments; returns the command's words, or the inner
/// command line of `bash -c '...'` / `eval ...` to split again.
enum Unwrapped {
    Words(Vec<String>),
    Line(String),
}

fn unwrap(words: &[String]) -> Unwrapped {
    let mut w: Vec<String> = words.to_vec();
    loop {
        while w.first().is_some_and(|x| is_assignment(x)) {
            w.remove(0);
        }
        let Some(first) = w.first().cloned() else {
            return Unwrapped::Words(w);
        };
        match base(&first) {
            "env" => {
                w.remove(0);
                while w
                    .first()
                    .is_some_and(|x| x.starts_with('-') || is_assignment(x))
                {
                    let flag = w.remove(0);
                    if (flag == "-u" || flag == "-C" || flag == "-S") && !w.is_empty() {
                        w.remove(0);
                    }
                }
            }
            "command" | "builtin" | "exec" | "nohup" | "setsid" | "time" | "chronic" => {
                w.remove(0);
                while w.first().is_some_and(|x| x.starts_with('-')) {
                    w.remove(0);
                }
            }
            "nice" | "ionice" | "stdbuf" | "taskset" => {
                w.remove(0);
                while w.first().is_some_and(|x| x.starts_with('-')) {
                    let flag = w.remove(0);
                    if flag.len() == 2 && !w.is_empty() && base(&first) != "stdbuf" {
                        w.remove(0);
                    }
                }
                if base(&first) == "taskset" && !w.is_empty() {
                    w.remove(0);
                }
            }
            "timeout" => {
                w.remove(0);
                while w.first().is_some_and(|x| x.starts_with('-')) {
                    let flag = w.remove(0);
                    if (flag == "-s"
                        || flag == "-k"
                        || flag == "--signal"
                        || flag == "--kill-after")
                        && !w.is_empty()
                    {
                        w.remove(0);
                    }
                }
                if !w.is_empty() {
                    w.remove(0); // the duration
                }
            }
            "xargs" => {
                w.remove(0);
                while w.first().is_some_and(|x| x.starts_with('-')) {
                    let flag = w.remove(0);
                    if ["-I", "-n", "-P", "-d", "-L", "-s", "-E"].contains(&flag.as_str())
                        && !w.is_empty()
                    {
                        w.remove(0);
                    }
                }
            }
            "bash" | "sh" | "zsh" | "dash" | "fish" => {
                if let Some(pos) = w
                    .iter()
                    .position(|x| x.starts_with('-') && !x.starts_with("--") && x.contains('c'))
                    && let Some(line) = w.get(pos + 1)
                {
                    return Unwrapped::Line(line.clone());
                }
                return Unwrapped::Words(w);
            }
            "eval" => return Unwrapped::Line(w[1..].join(" ")),
            _ => return Unwrapped::Words(w),
        }
    }
}

fn is_assignment(w: &str) -> bool {
    match w.split_once('=') {
        Some((k, _)) => {
            !k.is_empty()
                && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !k.starts_with(|c: char| c.is_ascii_digit())
        }
        None => false,
    }
}

// Paths.

fn expand(rail: &Rail, cwd: &Path, p: &str) -> PathBuf {
    let p = if p == "~" {
        PathBuf::from(rail.home)
    } else if let Some(rest) = p.strip_prefix("~/") {
        Path::new(rail.home).join(rest)
    } else {
        PathBuf::from(p)
    };
    let p = if p.is_absolute() { p } else { cwd.join(p) };
    // Lexically: `..` pops, `.` goes.
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

/// Why writing `path` is refused, or None.
pub fn path_refused(rail: &Rail, path: &str) -> Option<String> {
    let p = expand(rail, Path::new(rail.cwd), path);
    let under = |root: &str| {
        let r = Path::new(root.trim_end_matches('/'));
        p == r || p.starts_with(r)
    };
    if rail.writable.iter().any(|w| under(w)) {
        return None;
    }
    rail.protected.iter().find(|r| under(r)).map(|r| {
        format!(
            "{} is under {r}, where installed binaries, services and settings live; a dream doesn't install (it leaves what it built on its branch, and the morning report says how to install it)",
            p.display()
        )
    })
}

// The checks.

/// Why `line` is refused to a sleep dream's agent, or None to let it run.
pub fn refused(rail: &Rail, repos: &dyn Repos, line: &str) -> Option<String> {
    let mut cwd = PathBuf::from(rail.cwd);
    refused_in(rail, repos, line, &mut cwd, 0)
}

fn refused_in(
    rail: &Rail,
    repos: &dyn Repos,
    line: &str,
    cwd: &mut PathBuf,
    depth: u32,
) -> Option<String> {
    if depth > 4 {
        return Some("a command nested this deep can't be checked; run it plainly".into());
    }
    for s in split(line) {
        for w in &s.writes {
            if w != "/dev/null"
                && let Some(why) = path_refused(
                    &Rail {
                        cwd: &cwd.to_string_lossy(),
                        ..*rail
                    },
                    w,
                )
            {
                return Some(why);
            }
        }
        let words = match unwrap(&s.words) {
            Unwrapped::Line(inner) => {
                if let Some(why) = refused_in(rail, repos, &inner, cwd, depth + 1) {
                    return Some(why);
                }
                continue;
            }
            Unwrapped::Words(w) => w,
        };
        let Some(first) = words.first() else { continue };
        let args = &words[1..];
        let here = Rail {
            cwd: &cwd.to_string_lossy(),
            ..*rail
        };
        let why = match base(first) {
            "cd" | "pushd" => {
                let to = args.iter().find(|a| !a.starts_with('-')).map(String::as_str).unwrap_or("~");
                *cwd = expand(rail, cwd, to);
                None
            }
            "sudo" | "su" | "doas" | "pkexec" | "run0" => Some(
                "no root in a dream: the snapshots that undo it, and the machine itself, stay out of reach".to_string(),
            ),
            "btrfs" | "snapper" | "dream-snapshot" => Some(
                "the snapshots are the undo for this dream: leave them be (agent dream changes and undo read them)".to_string(),
            ),
            "reboot" | "shutdown" | "poweroff" | "halt" => Some("the machine stays up while a dream runs".to_string()),
            "pkill" | "killall" => Some(
                "a pattern kill can hit live agents (and has); kill your own processes by pid".to_string(),
            ),
            "systemctl" | "loginctl" => systemctl(args),
            "crontab" => (!args.iter().any(|a| a == "-l")).then(|| {
                "the schedule stays off: a dream doesn't add timers".to_string()
            }),
            "systemd-run" => args.iter().any(|a| a.starts_with("--on-")).then(|| {
                "the schedule stays off: a dream doesn't add timers".to_string()
            }),
            "make" => args
                .iter()
                .any(|a| a.starts_with("install") || a.starts_with("uninstall"))
                .then(install_refused),
            "cargo" => args.first().is_some_and(|a| a == "install" || a == "uninstall").then(install_refused),
            "git" => git(&here, repos, cwd, args),
            "agent" | "agent-busd" | "nats" | "nats-server" => agent(rail.dream_id, first, args),
            "cp" | "mv" | "install" | "ln" | "rsync" | "dd" | "tee" | "rm" | "chmod" | "chown" | "truncate" | "touch"
            | "mkdir" | "rmdir" | "unlink" | "sed" | "perl" => writes_refused(&here, base(first), args),
            _ => None,
        };
        if why.is_some() {
            return why;
        }
    }
    None
}

fn install_refused() -> String {
    "a dream doesn't install: leave what you built on your dream branch, and the morning report says how to install it".to_string()
}

fn systemctl(args: &[String]) -> Option<String> {
    const CHANGES: &[&str] = &[
        "start",
        "stop",
        "restart",
        "reload",
        "try-restart",
        "reload-or-restart",
        "kill",
        "enable",
        "disable",
        "reenable",
        "mask",
        "unmask",
        "edit",
        "set-property",
        "isolate",
        "daemon-reload",
        "link",
        "revert",
        "preset",
        "poweroff",
        "reboot",
        "suspend",
        "hibernate",
        "terminate-session",
        "kill-session",
        "kill-user",
        "terminate-user",
        "enable-linger",
        "disable-linger",
        "set-environment",
    ];
    args.iter()
        .find(|a| CHANGES.contains(&a.as_str()))
        .map(|v| format!("systemctl {v} would change the live services other agents depend on; read their state instead (status, list-units)"))
}

/// The paths a writing command writes, roughly: every argument that isn't
/// an option, except for `sed` and `perl`, whose writes come with -i.
fn writes_refused(rail: &Rail, cmd: &str, args: &[String]) -> Option<String> {
    if (cmd == "sed" || cmd == "perl")
        && !args
            .iter()
            .any(|a| a.starts_with("-i") || a == "--in-place")
    {
        return None;
    }
    let mut skip_next = false;
    for a in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if cmd == "dd" {
            if let Some(of) = a.strip_prefix("of=")
                && let Some(why) = path_refused(rail, of)
            {
                return Some(why);
            }
            continue;
        }
        if let Some(t) = a.strip_prefix("--target-directory=") {
            if let Some(why) = path_refused(rail, t) {
                return Some(why);
            }
            continue;
        }
        if a == "-t" {
            skip_next = false;
            continue;
        }
        if a.starts_with('-') {
            continue;
        }
        if let Some(why) = path_refused(rail, a) {
            return Some(why);
        }
    }
    None
}

/// The repository directory a git command acts in: its `-C` options
/// applied to the working directory.
fn git(rail: &Rail, repos: &dyn Repos, cwd: &Path, args: &[String]) -> Option<String> {
    let mut dir = cwd.to_path_buf();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        match a {
            "-C" => {
                if let Some(d) = args.get(i + 1) {
                    dir = expand(rail, &dir, d);
                }
                i += 2;
            }
            "-c" | "--git-dir" | "--work-tree" | "--namespace" | "--exec-path" => i += 2,
            _ if a.starts_with('-') => i += 1,
            _ => break,
        }
    }
    let verb = args.get(i)?;
    let rest = &args[i + 1..];
    let branch_rule = || {
        format!(
            "a default branch moves only by a person's merge: make a branch for this first (git switch -c dream/{}/<topic>)",
            rail.dream_id
        )
    };
    match verb.as_str() {
        "push" => push(rail, repos, &dir, rest),
        "commit" | "merge" | "rebase" | "reset" | "pull" | "cherry-pick" | "revert" | "am" => {
            if rest.iter().any(|a| a == "-h" || a == "--help") {
                return None;
            }
            repos
                .current_branch(&dir)
                .filter(|b| is_default(b))
                .map(|b| format!("{} is on {b}: {}", dir.display(), branch_rule()))
        }
        "branch" => {
            let changes = rest.iter().any(|a| {
                matches!(
                    a.as_str(),
                    "-f" | "--force"
                        | "-d"
                        | "-D"
                        | "--delete"
                        | "-m"
                        | "-M"
                        | "--move"
                        | "-c"
                        | "-C"
                        | "--copy"
                )
            });
            (changes && rest.iter().any(|a| is_default(a))).then(branch_rule)
        }
        "checkout" | "switch" => {
            let forces = rest.windows(2).any(|w| {
                matches!(w[0].as_str(), "-B" | "-C" | "--force-create") && is_default(&w[1])
            });
            forces.then(branch_rule)
        }
        "update-ref" | "symbolic-ref" => rest
            .iter()
            .any(|a| is_default(a) && a.starts_with("refs/heads/"))
            .then(branch_rule),
        _ => None,
    }
}

fn push(rail: &Rail, repos: &dyn Repos, dir: &Path, args: &[String]) -> Option<String> {
    let own = format!("dream/{}/", rail.dream_id);
    let rule = format!(
        "a dream pushes only its own branches, named {own}<topic> (git push origin {own}<topic>); a default branch moves only by a person's merge"
    );
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        match a {
            "--all" | "--mirror" | "--tags" | "--follow-tags" | "--prune" => {
                return Some(format!(
                    "git push {a} pushes more than this dream's branches: {rule}"
                ));
            }
            "--repo" | "-o" | "--push-option" | "--receive-pack" | "--exec" => i += 2,
            _ if a.starts_with('-') => i += 1,
            _ => {
                positional.push(a.to_string());
                i += 1;
            }
        }
    }
    if positional.len() < 2 {
        return Some(format!("name what to push: {rule}"));
    }
    let mut srcs = Vec::new();
    for spec in &positional[1..] {
        let spec = spec.trim_start_matches('+');
        let (src, dst) = match spec.split_once(':') {
            Some((s, d)) => (s, d),
            None => (spec, spec),
        };
        let dst = dst.strip_prefix("refs/heads/").unwrap_or(dst);
        if !dst.starts_with(&own) || dst.len() == own.len() {
            return Some(format!("{spec} isn't one of this dream's branches: {rule}"));
        }
        if !src.is_empty() {
            srcs.push(src.to_string());
        }
    }
    if srcs.is_empty() {
        return None; // only deleting this dream's own branches
    }
    repos.push_refused(dir, &srcs)
}

fn agent(dream_id: i64, first: &str, args: &[String]) -> Option<String> {
    if base(first) != "agent" {
        return Some("nothing on the bus from a dream".to_string());
    }
    // Root flags may come before the subcommand.
    let words: Vec<&str> = args
        .iter()
        .map(String::as_str)
        .filter(|a| !matches!(*a, "-q" | "--quiet"))
        .collect();
    let &verb = words.first()?;
    let rest = &words[1..];
    let sub = rest.first().copied().unwrap_or("");
    let remote = rest
        .iter()
        .any(|a| *a == "--host" || a.starts_with("--host=") || looks_remote(a));
    let person = "that's a person's call, not a dream's";
    match verb {
        "bus" if sub != "status" => {
            Some("nothing on the bus from a dream: it stays as it is".to_string())
        }
        "approve" | "deny" | "keys" | "key" | "manage" | "template" | "attach" => Some(format!(
            "agent {verb}: {person} (helpers you spawn with --skip-permissions don't ask)"
        )),
        "hooks" | "skill" if sub == "install" || sub == "remove" || sub == "uninstall" => {
            Some(install_refused())
        }
        "dream" => match sub {
            "run" | "sleep" | "schedule" | "proposals" | "scope" => Some(format!(
                "agent dream {sub}: one dream at a time, and starting or scheduling dreams is {person}"
            )),
            "snapshot" if rest.get(1).is_some_and(|v| *v == "take") => Some(format!(
                "dream #{dream_id}'s snapshot was taken when it started: it is the undo"
            )),
            _ => None,
        },
        _ if remote => Some(format!(
            "agent {verb} aimed at another host: nothing goes over the bus from a dream"
        )),
        _ => None,
    }
}

/// `name@host`, as an agent on another host is named.
fn looks_remote(a: &str) -> bool {
    match a.split_once('@') {
        Some((n, h)) => {
            !n.is_empty()
                && !h.is_empty()
                && !a.contains('/')
                && !a.contains(' ')
                && n.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
                && h.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        }
        None => false,
    }
}

#[cfg(test)]
#[path = "rail_test.rs"]
mod tests;
