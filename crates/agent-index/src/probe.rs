//! Probes (docs/INDEX-V2.md, "Probes"): what an agent's own text search
//! (`rg`, `grep -r`, `git grep`, `fd`, `find -name`, or Claude's `Grep` tool)
//! found, set beside what the index answers for the same words. The hook
//! (`agent hook`, on a Claude agent's PostToolUse of Bash or Grep) runs the
//! probe: it logs both sides (`qlog::Probe`), so `agent index gaps` can list
//! what text search found and the index missed, and, when the index adds
//! something worth it, says so in a few lines.
//!
//! Everything here is pure (the file system is only read): a command line,
//! a search's output and an answer. The hook does the asking. Anything the
//! command-line reader isn't sure of (a variable, a captured or redirected
//! search, an option it doesn't know to take a value) gives no probe: a
//! missed probe costs nothing, a wrong one a wait and a false line.

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

use crate::query::{Hit, SearchResult};

/// A text search an agent ran over a tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discovery {
    /// rg, grep, git-grep, fd, find or Grep.
    pub tool: String,
    /// The pattern as given.
    pub pattern: String,
    /// The directory it ran in: the payload's, after a leading `cd DIR &&`.
    pub cwd: String,
    /// What it searched, absolute: its path operands, else `cwd`.
    pub roots: Vec<String>,
    /// Its stdout is the search's own lines (alone, or through head, tail,
    /// cat or less, beside nothing else that prints): the files it names
    /// are the files it found, and empty is empty. False when a pipe, a
    /// redirection, an option (`-c`, `-o`, `-q`, `-h`, `--json`) or another
    /// command's output could change them.
    pub direct: bool,
    /// Whether non-empty stdout can still be scanned for matched file paths
    /// (e.g. piped through line filters like `cut`/`grep -v`/`sort`, or
    /// batched alongside non-search commands). False when stdout was
    /// redirected away, piped to an arbitrary command (`wc`, `xargs`),
    /// batched with another search command, or an option dropped/inverted
    /// file names (`-q`, `-h`, `-c`, grep/git-grep `-L`, `--files-without-match`,
    /// `--json`, `-0`).
    pub readable_files: bool,
    /// Whether bare file paths (lines without `:`) in stdout belong to this
    /// search. True when no other printing command shares stdout; false in
    /// batched commands (`rg foo; ls`) so another command's bare filenames
    /// aren't taken for search hits.
    pub bare_paths: bool,
}

/// Commands that print nothing a search's output could be taken for:
/// another command beside a search makes its output not its own.
const QUIET: &[&str] = &[
    "cd", "pushd", "popd", "export", "unset", "set", "true", ":", "echo",
];

/// Pipeline stages that preserve or filter search lines without replacing
/// them with unrelated commands' output: non-empty stdout still names files
/// the search matched, while empty stdout stays unreadable unless `direct`.
const LINE_FILTERS: &[&str] = &[
    "head", "tail", "cat", "less", "grep", "egrep", "fgrep", "rg", "cut", "sort", "uniq", "sed",
    "awk", "tr", "tee",
];

/// The first text search in a shell command line that searches a tree: a
/// command run on its own or at the head of a pipe (`rg x | head`), never a
/// filter fed by a pipe (`ps | grep x`), a capture (`$(rg -l x)`,
/// `<(rg x)`), a subshell (`(rg x) > f`), one whose words run on past a
/// `$(` or backtick, a heredoc's text or a comment. `rg` and `git grep`
/// search a tree unless every path given is a file; `grep` only with
/// `-r`/`-R` or a directory operand; `fd` always; `find` only with
/// `-name`/`-iname` (or a `-path` that isn't negated or pruned). `cwd` is
/// the shell's directory; a `cd` or `git -C` before the search moves it (a
/// relative one that leads nowhere is taken as already applied). None for
/// anything else, or a pattern with no words to ask.
pub fn discovery(cmd: &str, cwd: &str) -> Option<Discovery> {
    let segs = segments(cmd);
    let mut dir = PathBuf::from(cwd);
    let move_to = |dir: &Path, to: &str| -> PathBuf {
        let r = resolve(dir, to);
        if r.is_dir() { r } else { dir.to_path_buf() }
    };
    for (i, seg) in segs.iter().enumerate() {
        if seg.piped_in || seg.captured {
            continue;
        }
        let argv = command_words(&seg.words);
        let Some(head) = argv.first() else { continue };
        let tool = head.rsplit('/').next().unwrap_or(head);
        if matches!(tool, "cd" | "pushd") {
            // A subshell's `cd` stays in it.
            if seg.grouped {
                continue;
            }
            match argv.get(1) {
                Some(to) if !to.contains('$') && !to.starts_with('-') => dir = move_to(&dir, to),
                // `cd` alone, `cd -`, `cd -P x`, `cd $X`: where it went is unknown.
                _ => return None,
            }
            continue;
        }
        let (mut c, bare_only) = match tool {
            "rg" => grep_like(Tool::Rg, &argv[1..], &dir)?,
            "grep" | "egrep" | "fgrep" => grep_like(Tool::Grep, &argv[1..], &dir)?,
            "git" => {
                // git -C DIR grep ...: the search runs in DIR (only that git).
                let mut rest = &argv[1..];
                let mut at = dir.clone();
                while rest.first().map(String::as_str) == Some("-C") {
                    let Some(to) = rest.get(1) else { break };
                    at = if to.contains('$') {
                        PathBuf::new()
                    } else {
                        move_to(&at, to)
                    };
                    rest = &rest[2..];
                }
                if rest.first().map(String::as_str) != Some("grep") {
                    continue;
                }
                if at.as_os_str().is_empty() {
                    return None;
                }
                dir = at;
                grep_like(Tool::GitGrep, &rest[1..], &dir)?
            }
            "fd" | "fdfind" => (fd(&argv[1..])?, true),
            "find" => (find(&argv[1..])?, true),
            _ => continue,
        };
        // Only the first command that runs a search is read.
        if seg.cut
            || seg.grouped
            || seg.stdin
            || words(&c.pattern).is_empty()
            || c.pattern.contains('$')
        {
            return None;
        }
        // Its pipeline: the commands its output feeds.
        let mut end = i;
        while end + 1 < segs.len() && segs[end].piped_out {
            end += 1;
        }
        let alone = segs.iter().enumerate().all(|(k, s)| {
            (i..=end).contains(&k) || s.captured || {
                let w = command_words(&s.words);
                w.first().is_none_or(|h| QUIET.contains(&h.as_str()))
            }
        });
        let other_search = segs
            .iter()
            .enumerate()
            .any(|(k, s)| !(i..=end).contains(&k) && is_path_search_segment(s));
        let flags_ok = c.direct;
        let pipe = &segs[i + 1..=end];
        c.direct = flags_ok && alone && !seg.redirected && passthrough(pipe);
        let pipe_ok = flags_ok && !seg.redirected && line_preserving_pipe(pipe);
        c.readable_files = pipe_ok && (alone || (!bare_only && !other_search));
        c.bare_paths = c.readable_files && alone;
        let canon = |p: PathBuf| {
            std::fs::canonicalize(&p)
                .unwrap_or(p)
                .to_string_lossy()
                .into_owned()
        };
        c.roots = if c.roots.is_empty() {
            vec![canon(dir.clone())]
        } else {
            c.roots.iter().map(|p| canon(resolve(&dir, p))).collect()
        };
        c.cwd = canon(dir);
        return Some(c);
    }
    None
}

/// A native `Grep` tool call over a tree: returns None when the pattern has
/// no words to ask, or `path` is given and isn't a directory (a single file
/// or missing path, matching `rg`).
pub fn grep_discovery(pattern: &str, path: &str, cwd: &str) -> Option<Discovery> {
    if words(pattern).is_empty() {
        return None;
    }
    let cwd_path = Path::new(cwd);
    let root = if path.is_empty() {
        cwd_path.to_path_buf()
    } else {
        let r = resolve(cwd_path, path);
        if !r.is_dir() {
            return None;
        }
        r
    };
    let canon = |p: PathBuf| {
        std::fs::canonicalize(&p)
            .unwrap_or(p)
            .to_string_lossy()
            .into_owned()
    };
    Some(Discovery {
        tool: "Grep".into(),
        pattern: pattern.into(),
        cwd: canon(cwd_path.to_path_buf()),
        roots: vec![canon(root)],
        direct: true,
        readable_files: true,
        bare_paths: true,
    })
}

/// A command's words past leading assignments and plain wrappers
/// (`FOO=1 rg x`, `command rg x`).
fn command_words(words: &[String]) -> &[String] {
    let mut argv = words;
    while let Some(first) = argv.first() {
        let assignment = first.contains('=') && !first.starts_with('-') && !first.starts_with('=');
        if assignment || matches!(first.as_str(), "command" | "nice" | "time" | "env") {
            argv = &argv[1..];
        } else {
            break;
        }
    }
    argv
}

/// Whether the commands a search's output is piped through leave its lines
/// as they are: head, tail (not `+N`), cat or less, none redirected,
/// grouped in a subshell, cut by a command substitution, or detached by
/// command substitution (`rg x | $(cat cmd)`).
fn passthrough(pipe: &[Segment]) -> bool {
    pipe.iter().all(|seg| {
        // `tail -n +N` starts late: it can be empty when there were matches.
        let ok = seg
            .words
            .first()
            .is_some_and(|w| matches!(w.as_str(), "head" | "tail" | "cat" | "less"))
            && !seg.words.iter().any(|w| w.starts_with('+'));
        ok && seg.piped_in && !seg.captured && !seg.redirected && !seg.grouped && !seg.cut
    })
}

/// Whether the pipeline stages preserve or filter lines without redirecting
/// stdout away, entering a subshell/substitution whose trailing redirection
/// or pipe is unseen, or running arbitrary commands (`wc`, `xargs`, ...).
fn line_preserving_pipe(pipe: &[Segment]) -> bool {
    pipe.iter().all(|seg| {
        let cmd = command_words(&seg.words)
            .first()
            .map(|h| h.rsplit('/').next().unwrap_or(h));
        cmd.is_some_and(|w| LINE_FILTERS.contains(&w))
            && seg.piped_in
            && !seg.captured
            && !seg.redirected
            && !seg.grouped
            && !seg.cut
    })
}

/// Whether a segment runs a `path:`-emitting search command (`rg`, `grep`,
/// `egrep`, `fgrep`, or `git [global-opts] grep`) whose stdout would mix
/// with an earlier search in the same Bash call.
fn is_path_search_segment(seg: &Segment) -> bool {
    if seg.captured || seg.piped_in {
        return false;
    }
    let mut argv = seg.words.as_slice();
    loop {
        let before = argv.len();
        while let Some(first) = argv.first() {
            if matches!(
                first.as_str(),
                "!" | "if" | "then" | "elif" | "else" | "do" | "while" | "until"
            ) {
                argv = &argv[1..];
            } else {
                break;
            }
        }
        argv = command_words(argv);
        if argv.len() == before {
            break;
        }
    }
    let Some(head) = argv.first() else {
        return false;
    };
    let tool = head.rsplit('/').next().unwrap_or(head);
    match tool {
        "rg" | "grep" | "egrep" | "fgrep" => true,
        "git" => git_subcommand(&argv[1..]) == Some("grep"),
        _ => false,
    }
}

/// The git subcommand past global options (`-C dir`, `-Cdir`, `-c k=v`,
/// `--no-pager`, `-P`, `--git-dir dir`, ...).
fn git_subcommand(args: &[String]) -> Option<&str> {
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if !a.starts_with('-') || a == "-" {
            return Some(a);
        }
        if a == "--" {
            return args.get(i + 1).map(String::as_str);
        }
        if matches!(
            a,
            "-C" | "-c"
                | "--git-dir"
                | "--work-tree"
                | "--namespace"
                | "--super-prefix"
                | "--config-env"
                | "--list-cmds"
        ) {
            i += 2;
        } else {
            i += 1;
        }
    }
    None
}

/// The words an index search is asked for a pattern: a regex's literal runs
/// (alternations become separate words; character classes, counts and
/// escapes dropped), names split no further (the index matches names
/// itself), code keywords and anything under three characters dropped, at
/// most eight words. Empty when nothing worth asking is left.
pub fn words(pattern: &str) -> Vec<String> {
    if pattern.len() > 200 {
        return Vec::new();
    }
    let mut out: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut chars = pattern.chars().peekable();
    let flush = |cur: &mut String, out: &mut Vec<String>| {
        let w = cur.trim_matches(|c: char| c == '_' || c == '-' || c == '.' || c == ':');
        if w.chars().count() >= 3
            && w.chars().any(|c| c.is_alphabetic())
            && !out.iter().any(|o| o == w)
        {
            out.push(w.to_string());
        }
        cur.clear();
    };
    while let Some(c) = chars.next() {
        match c {
            // A regex escape: \b, \s, \w, \d are classes, not text; an
            // escaped punctuation mark is a separator.
            '\\' => {
                chars.next();
                flush(&mut cur, &mut out);
            }
            // A character class or a count is no word: skip it whole.
            '[' | '{' => {
                flush(&mut cur, &mut out);
                let close = if c == '[' { ']' } else { '}' };
                while let Some(n) = chars.next() {
                    if n == '\\' {
                        chars.next();
                    } else if n == close {
                        break;
                    }
                }
            }
            c if c.is_alphanumeric() || c == '_' || c == '-' || c == ':' || c == '.' => cur.push(c),
            _ => flush(&mut cur, &mut out),
        }
    }
    flush(&mut cur, &mut out);
    // `.` inside a word is usually a regex wildcard (`foo.*bar`): split it
    // unless it reads as a file name (`lib.rs`, `AGENTS.md`).
    let mut split = Vec::new();
    for w in out {
        let file_like = w.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty()
                && (1..=4).contains(&ext.len())
                && ext.chars().all(|c| c.is_ascii_alphanumeric())
        });
        if !file_like && w.contains('.') {
            for part in w.split('.') {
                let p = part.trim_matches(|c: char| c == '-' || c == '_');
                if p.chars().count() >= 3
                    && p.chars().any(char::is_alphabetic)
                    && !split.iter().any(|s: &String| s == p)
                {
                    split.push(p.to_string());
                }
            }
        } else if !split.contains(&w) {
            split.push(w);
        }
    }
    split.retain(|w| !KEYWORDS.contains(&w.as_str()));
    split.truncate(8);
    split
}

/// Code keywords a pattern often holds (`fn deliver`, `pub struct X`): no
/// help to an index search, which finds definitions by name.
const KEYWORDS: &[&str] = &[
    "fn",
    "pub",
    "struct",
    "enum",
    "impl",
    "trait",
    "type",
    "mod",
    "use",
    "let",
    "const",
    "static",
    "mut",
    "async",
    "def",
    "class",
    "func",
    "function",
    "var",
    "self",
    "return",
    "crate",
    "super",
    "where",
    "export",
    "import",
    "from",
    "interface",
    "package",
];

/// What a search's stdout says it found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// The files it named (absolute, each once, in order).
    Files(Vec<String>),
    /// Nothing: its own output was empty.
    Empty,
    /// Its output can't say: changed by a pipe, redirection or option, or
    /// text that names no file.
    Unreadable,
}

impl Seen {
    pub fn word(&self) -> &'static str {
        match self {
            Seen::Files(_) => "files",
            Seen::Empty => "empty",
            Seen::Unreadable => "unreadable",
        }
    }

    pub fn files(&self) -> &[String] {
        match self {
            Seen::Files(f) => f,
            _ => &[],
        }
    }
}

/// What a search found, from its stdout: up to `max` files (absolute, in
/// order, each once), as `path:line:text`, `path:text` or a bare path
/// (`-l`, `fd`, `find`) name them; only names that exist as files count,
/// so text that happens to hold a colon isn't taken for one. Empty stdout
/// counts as `Empty` only when `d.direct` is true; non-empty stdout is
/// parsed whenever `d.readable_files` is true (with bare paths allowed only
/// when `d.bare_paths` is true).
pub fn seen(d: &Discovery, stdout: &str, max: usize) -> Seen {
    if stdout.trim().is_empty() {
        return if d.direct {
            Seen::Empty
        } else {
            Seen::Unreadable
        };
    }
    if !d.readable_files {
        return Seen::Unreadable;
    }
    let out = seen_lines(stdout, &[d.cwd.as_str()], max, d.bare_paths);
    if out.is_empty() {
        Seen::Unreadable
    } else {
        Seen::Files(out)
    }
}

/// Structured fields from Claude's `Grep` `PostToolUse` response (plus the
/// request's `offset`, in case the response omits `appliedOffset`).
#[derive(Debug, Clone, Copy, Default)]
pub struct GrepResponse<'a> {
    pub mode: &'a str,
    pub filenames: &'a [String],
    pub content: &'a str,
    pub offset: usize,
    pub has_counts: bool,
}

/// What a native `Grep` tool call found from its structured `tool_response`:
/// `filenames` when populated, else lines parsed from `content`, else `Empty`
/// when a known mode returned nothing with no offset or non-zero counts.
/// Relative paths try `d.roots[0]` before `d.cwd` so path-relative results
/// (`Grep(path="crates/foo")` returning `"Cargo.toml"`) resolve inside the
/// searched directory rather than matching a same-named file in `cwd`.
pub fn seen_grep(d: &Discovery, resp: GrepResponse<'_>, max: usize) -> Seen {
    let mut dirs: Vec<&str> = Vec::with_capacity(2);
    if let Some(root) = d.roots.first() {
        dirs.push(root.as_str());
    }
    if dirs.first().copied() != Some(d.cwd.as_str()) {
        dirs.push(d.cwd.as_str());
    }
    let known_mode = matches!(resp.mode, "files_with_matches" | "content" | "count");
    if !resp.filenames.is_empty() {
        let mut uniq = BTreeSet::new();
        let mut out = Vec::new();
        for name in resp.filenames {
            if out.len() >= max {
                break;
            }
            if let Some(p) = existing_file_in(name.trim(), &dirs)
                && uniq.insert(p.clone())
            {
                out.push(p);
            }
        }
        return if out.is_empty() {
            Seen::Unreadable
        } else {
            Seen::Files(out)
        };
    }
    let trimmed = resp.content.trim();
    if !trimmed.is_empty() {
        if trimmed.eq_ignore_ascii_case("no files found")
            || trimmed.eq_ignore_ascii_case("no matches found")
        {
            return if known_mode && resp.offset == 0 && !resp.has_counts {
                Seen::Empty
            } else {
                Seen::Unreadable
            };
        }
        let out = seen_lines(resp.content, &dirs, max, true);
        return if out.is_empty() {
            Seen::Unreadable
        } else {
            Seen::Files(out)
        };
    }
    if known_mode && resp.offset == 0 && !resp.has_counts {
        Seen::Empty
    } else {
        Seen::Unreadable
    }
}

/// Extracts up to `max` unique existing files (canonical, in order) named by
/// lines in `stdout`, resolving relative paths against each directory in
/// `dirs` in order. When `bare_ok` is false, only `path:...` lines count.
pub fn seen_lines(stdout: &str, dirs: &[&str], max: usize, bare_ok: bool) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for line in stdout.lines().take(MAX_LINES) {
        if out.len() >= max {
            break;
        }
        let line = line.trim_end();
        if line.is_empty() || line == "--" {
            continue;
        }
        let Some(p) = line_file_in(line, dirs, bare_ok) else {
            continue;
        };
        if seen.insert(p.clone()) {
            out.push(p);
        }
    }
    out
}

/// A path's longest possible length: no prefix past it is tried.
const PATH_MAX: usize = 4096;
/// At most this many lines of a search's output are read.
const MAX_LINES: usize = 2000;
/// At most this many `:`-ended prefixes of a line are tried as a file.
const MAX_PREFIXES: usize = 4;

fn existing_file_in(p: &str, dirs: &[&str]) -> Option<String> {
    if p.is_empty() {
        return None;
    }
    for dir in dirs {
        let abs = resolve(Path::new(dir), p);
        if abs.is_file() {
            let canon = std::fs::canonicalize(&abs).unwrap_or(abs);
            return Some(canon.to_string_lossy().into_owned());
        }
    }
    None
}

fn line_file_in(line: &str, dirs: &[&str], bare_ok: bool) -> Option<String> {
    if bare_ok
        && line.len() <= PATH_MAX
        && let Some(f) = existing_file_in(line, dirs)
    {
        return Some(f);
    }
    // The shortest prefix before a ':' that is a file (a path rarely holds
    // one; a match's text often does).
    for (i, _) in line.match_indices(':').take(MAX_PREFIXES) {
        if i > PATH_MAX {
            break;
        }
        if let Some(f) = existing_file_in(&line[..i], dirs) {
            return Some(f);
        }
    }
    None
}

/// `p` against `dir`, lexically normalized (`.` and `..` folded, `~/` the
/// home directory); no link is followed.
fn resolve(dir: &Path, p: &str) -> PathBuf {
    let joined = if let Some(rest) = p.strip_prefix("~/") {
        PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(rest)
    } else if p == "~" {
        PathBuf::from(std::env::var("HOME").unwrap_or_default())
    } else {
        dir.join(p)
    };
    let mut out = PathBuf::new();
    for c in joined.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out
}

/// A linked git work tree and its main work tree: the index holds main
/// checkouts only, so a probe in a work tree asks and compares as if in the
/// main one, and says the work tree's paths. Read from the files git keeps
/// (`.git` is a file naming `<main>/.git/worktrees/<name>`), no git run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkout {
    pub worktree: PathBuf,
    pub main: PathBuf,
}

impl Checkout {
    /// The checkout `dir` is in, when that is a linked work tree.
    pub fn of(dir: &Path) -> Option<Checkout> {
        let mut at = Some(dir);
        while let Some(d) = at {
            let dotgit = d.join(".git");
            if dotgit.is_dir() {
                return None;
            }
            if dotgit.is_file() {
                let text = std::fs::read_to_string(&dotgit).ok()?;
                let gitdir = text.trim().strip_prefix("gitdir:")?.trim();
                let gitdir = resolve(d, gitdir);
                // <main>/.git/worktrees/<name> (a bare repository's work
                // trees, and a submodule's .git file, are no such thing).
                let worktrees = gitdir.parent()?;
                let dotgit = worktrees.parent()?;
                if worktrees.file_name()? != "worktrees" || dotgit.file_name()? != ".git" {
                    return None;
                }
                let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
                return Some(Checkout {
                    worktree: canon(d),
                    main: canon(dotgit.parent()?),
                });
            }
            at = d.parent();
        }
        None
    }

    /// A path under the work tree as the main checkout's.
    pub fn to_main(&self, p: &str) -> String {
        swap(p, &self.worktree, &self.main)
    }

    /// A path under the main checkout as the work tree's.
    pub fn to_worktree(&self, p: &str) -> String {
        swap(p, &self.main, &self.worktree)
    }
}

fn swap(p: &str, from: &Path, to: &Path) -> String {
    match Path::new(p).strip_prefix(from) {
        Ok(rest) if rest.as_os_str().is_empty() => to.to_string_lossy().into_owned(),
        Ok(rest) => to.join(rest).to_string_lossy().into_owned(),
        Err(_) => p.to_string(),
    }
}

/// The probe's comparison: which of the index's answer files the search
/// named, and which it didn't.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Compared {
    /// Files of the answer (its flat list, code and prose), each once, in
    /// rank order.
    pub index_files: Vec<String>,
    /// How many of `index_files` the search named too.
    pub overlap: usize,
    /// The answer's files the search didn't name, in rank order.
    pub index_only: Vec<String>,
}

/// The reranker's score a file hit needs to go in a hint (a pinned one,
/// a name's definition, always may).
pub const HINT_MIN_RERANK: f64 = 0.3;
/// The score a closed task or report needs to go in one.
pub const HISTORY_MIN_RERANK: f64 = 0.5;

/// Whether a hit stands for a file (a file, or a symbol or section in one):
/// a directory or project can't be in a search's output.
fn is_file_hit(h: &Hit) -> bool {
    matches!(h.kind.as_str(), "file" | "symbol" | "section") && !h.path.is_empty()
}

/// Whether a hit is prose: a doc, or a section of one.
fn is_doc(h: &Hit) -> bool {
    h.file_kind == "doc" || h.kind == "section" || h.corpus == "prose"
}

/// Whether a hit is good enough to show an agent unasked.
fn strong(h: &Hit, min: f64) -> bool {
    h.pinned || h.rerank.is_some_and(|s| s >= min)
}

/// Sets an answer's files (path without line) beside the search's.
pub fn compare(r: &SearchResult, found: &[String], depth: usize) -> Compared {
    let found: BTreeSet<&str> = found.iter().map(String::as_str).collect();
    let mut c = Compared::default();
    for h in r.hits.iter().filter(|h| is_file_hit(h)).take(depth) {
        if c.index_files.contains(&h.path) {
            continue;
        }
        c.index_files.push(h.path.clone());
        if found.contains(h.path.as_str()) {
            c.overlap += 1;
        } else {
            c.index_only.push(h.path.clone());
        }
    }
    c
}

/// The enclosing Cargo workspace/package root for `dir` (the outermost
/// directory up to the enclosing git checkout root that holds a `Cargo.toml`),
/// or `None` when `dir` is not inside a Cargo project.
pub fn cargo_workspace_root(dir: &Path) -> Option<PathBuf> {
    let mut found = None;
    let mut at = Some(dir);
    while let Some(d) = at {
        if d.join("Cargo.toml").is_file() {
            found = Some(d.to_path_buf());
        }
        if d.join(".git").exists() {
            break;
        }
        at = d.parent();
    }
    found
}

/// Whether `dir` sits inside a Cargo project/workspace.
pub fn in_cargo_workspace(dir: &Path) -> bool {
    cargo_workspace_root(dir).is_some()
}

/// Additional Rust reserved/contextual keywords not in `KEYWORDS` that are
/// never useful targets for `agent code inspect`.
const RUST_ONLY_KEYWORDS: &[&str] = &[
    "Self", "as", "await", "box", "break", "continue", "dyn", "else", "extern", "false", "for",
    "if", "in", "loop", "match", "move", "ref", "true", "try", "unsafe", "while", "yield",
];

/// A single Rust identifier (`apply_rerank`, `ProbeStats`) or `Type::member`
/// path (`Fingerprint::key`) suitable for `agent code inspect`.
pub fn rust_symbol(query: &str) -> Option<&str> {
    let q = query.trim();
    if q.is_empty() || q.contains(char::is_whitespace) {
        return None;
    }
    let is_ident = |s: &str| {
        let mut cs = s.chars();
        cs.next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && cs.all(|c| c.is_ascii_alphanumeric() || c == '_')
            && s.chars().any(|c| c.is_ascii_alphabetic())
            && !KEYWORDS.contains(&s)
            && !RUST_ONLY_KEYWORDS.contains(&s)
    };
    match q.split_once("::") {
        None => is_ident(q).then_some(q),
        Some((container, member)) => (!member.contains("::")
            && is_ident(container)
            && container.starts_with(|c: char| c.is_ascii_uppercase())
            && is_ident(member))
        .then_some(q),
    }
}

/// The few lines the agent reads after its search, or why there are none.
///
/// File lines: up to `max` of the answer's files the search didn't name,
/// each pinned or reranked [`HINT_MIN_RERANK`] or more, at most one doc,
/// with its summary's first sentence; only when the search found nothing,
/// or the answer holds one of its files (when the two disagree entirely the
/// search usually asked for exact text, where rg is right). A history line:
/// the first closed task or report the reranker scored
/// [`HISTORY_MIN_RERANK`] or more. `path` writes a path as the agent should
/// read it (its work tree's). When `rust_symbol` is `Some`, the footer also
/// routes to `agent code inspect` for compiler-exact def/callers/refs.
pub fn hint(
    r: &SearchResult,
    c: &Compared,
    seen: &Seen,
    query: &str,
    max: usize,
    rust_symbol: Option<&str>,
    path: impl Fn(&str) -> String,
) -> Result<String, &'static str> {
    let files_ok = !c.index_only.is_empty() && (*seen == Seen::Empty || c.overlap > 0);
    let mut lines: Vec<(String, String)> = Vec::new();
    if files_ok {
        let mut docs = 0;
        for h in &r.hits {
            if lines.len() >= max {
                break;
            }
            if !is_file_hit(h)
                || !c.index_only.contains(&h.path)
                || !strong(h, HINT_MIN_RERANK)
                || lines.iter().any(|(p, _)| *p == h.path)
            {
                continue;
            }
            // One note or doc at most: a text search mostly asks where code
            // is, and notes that name every symbol would crowd it out.
            if is_doc(h) {
                if docs > 0 {
                    continue;
                }
                docs += 1;
            }
            let shown = path(&h.path);
            let at = if h.line > 0 {
                format!("{shown}:{}", h.line)
            } else {
                shown
            };
            lines.push((h.path.clone(), format!("- {at}{}", gist(&h.summary))));
        }
    }
    let history = r
        .groups
        .iter()
        .flatten()
        .filter(|g| g.corpus == "work")
        .flat_map(|g| g.hits.first())
        .find(|h| strong(h, HISTORY_MIN_RERANK) && h.title.starts_with("[DONE"))
        .map(|h| format!("- {} {}", h.id, clip(&h.title, 110)));
    if lines.is_empty() && history.is_none() {
        return Err(if c.index_only.is_empty() {
            "adds nothing"
        } else if !files_ok {
            "disagrees"
        } else {
            "below the bar"
        });
    }
    let mut out = if lines.is_empty() {
        format!("agent index, for the same words (\"{query}\"):")
    } else if c.overlap == 0 {
        format!("agent index, for the same words (\"{query}\"), ranks:")
    } else {
        format!(
            "agent index, for the same words (\"{query}\"), also ranks what this search didn't list:"
        )
    };
    for (_, l) in &lines {
        out.push('\n');
        out.push_str(l);
    }
    if let Some(h) = history {
        out.push_str("\nSeen before (closed work):\n");
        out.push_str(&h);
    }
    if let Some(sym) = rust_symbol {
        out.push_str(&format!(
            "\nMore: agent code inspect \"{sym}\" (def/callers/refs) or agent index brief \"{query}\" (context/history)."
        ));
    } else {
        out.push_str(&format!(
            "\nMore: agent index brief \"{query}\" (context and history; rg stays right for exact text)."
        ));
    }
    Ok(out)
}

fn gist(summary: &str) -> String {
    let s = summary.trim();
    if s.is_empty() {
        return String::new();
    }
    let first = s.split_inclusive(". ").next().unwrap_or(s).trim();
    format!(": {}", clip(first, 120))
}

fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        return s.to_string();
    }
    let mut out: String = s.chars().take(n - 1).collect();
    out.push('…');
    out
}

// ---------------------------------------------------------------------------
// Command lines

struct Segment {
    words: Vec<String>,
    /// Fed by a pipe (`a | b`: b).
    piped_in: bool,
    /// Feeds a pipe (`a | b`: a).
    piped_out: bool,
    /// Inside `$(...)` or backticks: its output is captured.
    captured: bool,
    /// Has an output redirection (`> f`, `&> f`, `>&2`; `2>&1` aside).
    redirected: bool,
    /// Its words go on past a `$(`, `<(` or backtick: some are unseen.
    cut: bool,
    /// Inside plain parentheses (a subshell): what follows them isn't seen
    /// as its own.
    grouped: bool,
    /// Reads stdin from a file, a here-string or a heredoc (`< f`, `<<<`,
    /// `<<EOF`): a search of it searches no tree.
    stdin: bool,
}

/// Splits a command line into simple commands at `|`, `|&`, `||`, `&&`,
/// `;`, `&`, newlines and parentheses, unquoting words (single, double,
/// backslash). Skips comments and heredoc bodies; marks commands inside
/// `$(...)` or backticks as captured.
#[allow(unused_assignments)] // the macros' last resets go unread at the end
fn segments(cmd: &str) -> Vec<Segment> {
    let mut out: Vec<Segment> = Vec::new();
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut piped_in = false;
    let mut redirected = false;
    let mut stdin = false;
    // Open `$(` levels (a plain `(` subshell isn't a capture), and whether
    // inside backticks.
    let mut parens: Vec<bool> = Vec::new();
    let mut backtick = false;
    let mut heredocs: Vec<(String, bool)> = Vec::new();
    let mut chars = cmd.chars().peekable();
    macro_rules! end_word {
        () => {
            if in_word {
                words.push(std::mem::take(&mut cur));
                in_word = false;
            }
        };
    }
    macro_rules! end_segment {
        ($pipe_out:expr) => {
            end_segment!($pipe_out, false)
        };
        ($pipe_out:expr, $cut:expr) => {
            if !words.is_empty() {
                out.push(Segment {
                    words: std::mem::take(&mut words),
                    piped_in,
                    piped_out: $pipe_out,
                    captured: backtick || parens.iter().any(|c| *c),
                    redirected,
                    cut: $cut,
                    grouped: parens.iter().any(|c| !*c),
                    stdin,
                });
            }
            redirected = false;
            stdin = false;
        };
    }
    while let Some(c) = chars.next() {
        match c {
            '#' if !in_word => {
                while chars.peek().is_some_and(|c| *c != '\n') {
                    chars.next();
                }
            }
            '\'' => {
                in_word = true;
                for q in chars.by_ref() {
                    if q == '\'' {
                        break;
                    }
                    cur.push(q);
                }
            }
            '"' => {
                in_word = true;
                while let Some(q) = chars.next() {
                    match q {
                        '"' => break,
                        '\\' => {
                            if let Some(&n) = chars.peek()
                                && matches!(n, '"' | '\\' | '$' | '`')
                            {
                                cur.push(n);
                                chars.next();
                                continue;
                            }
                            cur.push('\\');
                        }
                        _ => cur.push(q),
                    }
                }
            }
            '\\' => {
                in_word = true;
                if let Some(n) = chars.next()
                    && n != '\n'
                {
                    cur.push(n);
                }
            }
            '$' if chars.peek() == Some(&'(') => {
                chars.next();
                end_word!();
                end_segment!(false, true);
                parens.push(true);
                piped_in = false;
            }
            '`' => {
                end_word!();
                end_segment!(false, !backtick);
                backtick = !backtick;
                piped_in = false;
            }
            '(' | ')' => {
                end_word!();
                end_segment!(false);
                if c == '(' {
                    parens.push(false);
                } else {
                    parens.pop();
                }
                piped_in = false;
            }
            '&' if chars.peek() == Some(&'>') => {
                // `&> f`, `&>> f`: both streams to a file.
                end_word!();
                chars.next();
                if chars.peek() == Some(&'>') {
                    chars.next();
                }
                redirected = true;
                while chars.peek().is_some_and(|c| *c == ' ') {
                    chars.next();
                }
                skip_word(&mut chars);
            }
            '<' | '>' if chars.peek() == Some(&'(') => {
                // Process substitution: what runs inside is captured.
                chars.next();
                end_word!();
                end_segment!(false, true);
                parens.push(true);
                piped_in = false;
            }
            '|' | ';' | '&' | '\n' => {
                end_word!();
                let pipe = c == '|' && chars.peek() != Some(&'|');
                if (c == '|' || c == '&') && chars.peek() == Some(&c) {
                    chars.next();
                } else if pipe && chars.peek() == Some(&'&') {
                    chars.next(); // |&
                }
                // A newline right after a pipe continues it.
                if c == '\n'
                    && words.is_empty()
                    && piped_in
                    && out.last().is_some_and(|s| s.piped_out)
                {
                    continue;
                }
                end_segment!(pipe);
                piped_in = pipe;
                if c == '\n' {
                    // Heredoc bodies start on the next line.
                    for (delim, strip) in std::mem::take(&mut heredocs) {
                        skip_heredoc(&mut chars, &delim, strip);
                    }
                }
            }
            '<' if chars.peek() == Some(&'<') => {
                chars.next();
                end_word!();
                stdin = true;
                if chars.peek() == Some(&'<') {
                    // A here-string: its word is data.
                    chars.next();
                    skip_word(&mut chars);
                    continue;
                }
                let strip = chars.peek() == Some(&'-');
                if strip {
                    chars.next();
                }
                while chars.peek().is_some_and(|c| *c == ' ' || *c == '\t') {
                    chars.next();
                }
                let delim: String = take_word(&mut chars)
                    .chars()
                    .filter(|c| *c != '\'' && *c != '"' && *c != '\\')
                    .collect();
                heredocs.push((delim, strip));
            }
            '>' | '<' => {
                // A stream number glued on (`2>`, `1>`) says which stream.
                let fd = (in_word && (cur == "1" || cur == "2")).then(|| cur.clone());
                if fd.is_some() {
                    cur.clear();
                    in_word = false;
                }
                end_word!();
                // `2>&1` and `>&2` move a stream; anything else names a file.
                let dup = chars.peek() == Some(&'&');
                if dup {
                    chars.next();
                }
                if c == '>' && chars.peek() == Some(&'>') {
                    chars.next();
                }
                while chars.peek().is_some_and(|c| *c == ' ') {
                    chars.next();
                }
                let target = take_word(&mut chars);
                // Only stdout going elsewhere hides what it found: to a file,
                // or onto stderr (`>&2`).
                // `>& f` names a file; `>&2` moves stdout onto stderr.
                let to_stream = dup && target.chars().all(|c| c.is_ascii_digit());
                if c == '>' && fd.as_deref() != Some("2") && (!to_stream || target == "2") {
                    redirected = true;
                }
                if c == '<' {
                    stdin = true;
                }
            }
            c if c.is_whitespace() => end_word!(),
            _ => {
                in_word = true;
                cur.push(c);
            }
        }
    }
    end_word!();
    end_segment!(false);
    out
}

/// The next word, unquoted (a quoted part may hold spaces), after any
/// blanks.
fn take_word(chars: &mut std::iter::Peekable<std::str::Chars>) -> String {
    while chars.peek().is_some_and(|c| *c == ' ' || *c == '\t') {
        chars.next();
    }
    let mut w = String::new();
    while let Some(&c) = chars.peek() {
        if c == '\'' || c == '"' {
            chars.next();
            for q in chars.by_ref() {
                if q == c {
                    break;
                }
                w.push(q);
            }
            continue;
        }
        if c.is_whitespace() || "|;&()<>".contains(c) {
            break;
        }
        w.push(c);
        chars.next();
    }
    w
}

fn skip_word(chars: &mut std::iter::Peekable<std::str::Chars>) {
    let _ = take_word(chars);
}

/// Skips a heredoc's lines up to and including its delimiter line.
fn skip_heredoc(chars: &mut std::iter::Peekable<std::str::Chars>, delim: &str, strip: bool) {
    loop {
        let mut line = String::new();
        let mut ended = true;
        for c in chars.by_ref() {
            if c == '\n' {
                ended = false;
                break;
            }
            line.push(c);
        }
        let l = if strip {
            line.trim_start_matches('\t')
        } else {
            &line
        };
        if l == delim || ended {
            return;
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Tool {
    Rg,
    Grep,
    GitGrep,
}

/// rg, grep and git grep: options, a pattern (the first operand, or -e's),
/// then paths. Returns `(discovery, bare_only)` where `bare_only` is true
/// when `-l` / `--files-with-matches` / `--name-only` was given. Short
/// options are walked left to right: one that takes a value takes the rest
/// of its word, else the next word.
fn grep_like(tool: Tool, args: &[String], dir: &Path) -> Option<(Discovery, bool)> {
    // Short options that take a value.
    let short_valued: &str = match tool {
        Tool::Rg => "ABCMEefgjmrTtd",
        Tool::Grep => "ABCDdefm",
        Tool::GitGrep => "ABCefm",
    };
    // Long options that take the next word as their value (when not `=`).
    let long_valued: &[&str] = match tool {
        Tool::Rg => &[
            "--after-context",
            "--before-context",
            "--context",
            "--glob",
            "--iglob",
            "--type",
            "--type-not",
            "--type-add",
            "--type-clear",
            "--max-count",
            "--max-depth",
            "--max-columns",
            "--max-filesize",
            "--threads",
            "--sort",
            "--sortr",
            "--color",
            "--colors",
            "--encoding",
            "--replace",
            "--path-separator",
            "--pre",
            "--pre-glob",
            "--context-separator",
            "--field-match-separator",
            "--field-context-separator",
            "--engine",
            "--dfa-size-limit",
            "--regex-size-limit",
            "--ignore-file",
        ],
        Tool::Grep => &[
            "--after-context",
            "--before-context",
            "--context",
            "--max-count",
            "--include",
            "--exclude",
            "--exclude-dir",
            "--exclude-from",
            "--devices",
            "--directories",
            "--binary-files",
            "--label",
            "--group-separator",
        ],
        Tool::GitGrep => &[
            "--after-context",
            "--before-context",
            "--context",
            "--max-count",
            "--max-depth",
            "--threads",
            "--open-files-in-pager",
        ],
    };
    let mut pattern: Option<String> = None;
    let mut paths: Vec<String> = Vec::new();
    let mut recursive = tool != Tool::Grep;
    let mut direct = true;
    let mut bare_only = false;
    let mut operands_only = false;
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        i += 1;
        if operands_only || !a.starts_with('-') || a == "-" {
            if pattern.is_none() {
                pattern = Some(a.clone());
            } else {
                paths.push(a.clone());
            }
            continue;
        }
        if a == "--" {
            operands_only = true;
            continue;
        }
        if let Some(long) = a.strip_prefix("--") {
            let (name, value) = match long.split_once('=') {
                Some((n, v)) => (n, Some(v)),
                None => (long, None),
            };
            match name {
                "regexp" => {
                    let v = value.map(str::to_string).or_else(|| args.get(i).cloned());
                    if value.is_none() {
                        i += 1;
                    }
                    pattern = pattern.or(v);
                    continue;
                }
                // A file of patterns, or rg listing files: no words to ask.
                "file" | "files" => return None,
                "recursive" | "dereference-recursive" => recursive = true,
                "directories" if value == Some("recurse") => recursive = true,
                "files-with-matches" | "name-only" => bare_only = true,
                "count"
                | "count-matches"
                | "only-matching"
                | "quiet"
                | "silent"
                | "no-filename"
                | "json"
                | "files-without-match"
                | "null"
                | "null-data"
                | "vimgrep"
                | "replace" => direct = false,
                _ => {}
            }
            if value.is_none() && long_valued.contains(&format!("--{name}").as_str()) {
                i += 1;
            }
            continue;
        }
        // Short options, bundled: -rn, -iC3, -nt rust, -ttypescript.
        let flags: Vec<char> = a[1..].chars().collect();
        for (k, &f) in flags.iter().enumerate() {
            if tool == Tool::Grep && (f == 'r' || f == 'R') {
                recursive = true;
            }
            if f == 'l' {
                bare_only = true;
            }
            // Options that change the lines: counts, only-matching, quiet,
            // no file names, NUL separators, rg's --replace.
            let changes: &str = match tool {
                Tool::Rg => "coqhI0r",
                Tool::Grep => "coqhLzZ",
                Tool::GitGrep => "coqhLz",
            };
            if changes.contains(f) {
                direct = false;
            }
            if short_valued.contains(f) {
                let rest: String = flags[k + 1..].iter().collect();
                let value = if rest.is_empty() {
                    let v = args.get(i).cloned();
                    i += 1;
                    v
                } else {
                    Some(rest)
                };
                match f {
                    'e' => pattern = pattern.or(value),
                    'f' => return None,
                    'd' if tool == Tool::Grep && value.as_deref() == Some("recurse") => {
                        recursive = true
                    }
                    _ => {}
                }
                break;
            }
        }
    }
    let pattern = pattern?;
    let is_dir = |p: &str| resolve(dir, p).is_dir();
    match tool {
        // rg and git grep search a tree unless every path given is a file.
        Tool::Rg | Tool::GitGrep => {
            if !paths.is_empty() && paths.iter().all(|p| !is_dir(p)) {
                return None;
            }
        }
        // grep on a directory without -r fails (`Is a directory`): no search.
        Tool::Grep => {
            if !recursive {
                return None;
            }
        }
    }
    let name = match tool {
        Tool::Rg => "rg",
        Tool::Grep => "grep",
        Tool::GitGrep => "git-grep",
    };
    Some((
        Discovery {
            tool: name.into(),
            pattern,
            cwd: String::new(),
            roots: paths,
            direct,
            readable_files: direct,
            bare_paths: direct,
        },
        bare_only,
    ))
}

/// Whether a file-name pattern is an extension alone (`*.toml`, `.rs`):
/// every file of a kind, nothing to ask the index.
fn extension_only(p: &str) -> bool {
    let p = p.trim_start_matches('*');
    p.strip_prefix('.')
        .is_some_and(|ext| !ext.is_empty() && ext.chars().all(|c| c.is_ascii_alphanumeric()))
}

/// fd PATTERN [PATH...]
fn fd(args: &[String]) -> Option<Discovery> {
    const VALUED: &[&str] = &[
        "-e",
        "-t",
        "-E",
        "-d",
        "-x",
        "-X",
        "-j",
        "-S",
        "-c",
        "--extension",
        "--type",
        "--exclude",
        "--max-depth",
        "--min-depth",
        "--exec",
        "--exec-batch",
        "--size",
        "--changed-within",
        "--changed-before",
        "--base-directory",
        "--color",
        "--threads",
        "--max-results",
        "--owner",
    ];
    let mut pattern = None;
    let mut roots = Vec::new();
    let mut direct = true;
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if a.starts_with('-') {
            if matches!(a.as_str(), "-x" | "-X" | "--exec" | "--exec-batch") {
                direct = false;
            }
            if VALUED.contains(&a.as_str()) {
                i += 1;
            }
        } else if pattern.is_none() {
            pattern = Some(a.clone());
        } else {
            roots.push(a.clone());
        }
        i += 1;
    }
    let pattern = pattern?;
    if extension_only(&pattern) {
        return None;
    }
    Some(Discovery {
        tool: "fd".into(),
        pattern,
        cwd: String::new(),
        roots,
        direct,
        readable_files: direct,
        bare_paths: direct,
    })
}

/// find PATH... -name PAT: -name or -iname first; else a -path or -ipath
/// that isn't negated (`-not`, `!`) or pruned (`-prune` after it).
fn find(args: &[String]) -> Option<Discovery> {
    let mut name = None;
    let mut path = None;
    let mut direct = true;
    // The starting points: the words before the first expression.
    let roots: Vec<String> = args
        .iter()
        .take_while(|a| !a.starts_with('-') && *a != "!" && *a != "(")
        .cloned()
        .collect();
    for (i, a) in args.iter().enumerate() {
        let negated = i > 0 && matches!(args[i - 1].as_str(), "-not" | "!");
        let next = args.get(i + 1);
        match a.as_str() {
            "-name" | "-iname" if !negated => {
                if name.is_none() {
                    name = next.cloned();
                }
            }
            "-path" | "-ipath" if !negated => {
                let pruned = args.get(i + 2).is_some_and(|p| p == "-prune");
                if !pruned && path.is_none() {
                    path = next.cloned();
                }
            }
            "-exec" | "-execdir" | "-delete" | "-printf" | "-ls" | "-fprint" => direct = false,
            _ => {}
        }
    }
    let pattern = name.or(path)?;
    if extension_only(&pattern) {
        return None;
    }
    Some(Discovery {
        tool: "find".into(),
        pattern,
        cwd: String::new(),
        roots,
        direct,
        readable_files: direct,
        bare_paths: direct,
    })
}

#[cfg(test)]
#[path = "probe_test.rs"]
mod probe_test;
