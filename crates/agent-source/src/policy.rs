//! The read-only git policy for confined agents (a dream's agent in its
//! scoped repos, an act run's agent in its own work tree): which verbs they
//! may run and which arguments only read. `agent-service`'s `git_read`
//! checks an agent's shell command against it (one plain `git -C <dir>
//! <verb> ...`); this module decides the verb and its arguments.
//!
//! Reading only means three things here: nothing that changes the repo
//! (commit, checkout, reset, branch creation, worktree add or remove, fetch,
//! push, stash, gc, config, ...), nothing that writes a file (`--output`),
//! and nothing that reads a file outside the repo (`diff --no-index`, which
//! git also does unasked when a path is outside the work tree; `blame
//! --contents`; an order or exclude file).
//!
//! The list is git's own, verbs and flags: another backend would bring its
//! own list.

/// The verbs a dream's agent may run in its repos. `branch` only lists,
/// `worktree` takes only `list`, and `stash` only `list` and `show`.
pub const DREAM_READ_GIT_VERBS: &[&str] = &[
    "log",
    "show",
    "diff",
    "status",
    "ls-files",
    "branch",
    "worktree",
    "rev-parse",
    "blame",
    // Friction #74: what a dream needs to read a repo as it is now.
    "ls-tree",
    "grep",
    "rev-list",
    "for-each-ref",
    "shortlog",
    "stash",
];

/// The verbs an act run's agent may run in its own work tree to read (it
/// writes there through its act verbs).
pub const ACT_READ_GIT_VERBS: &[&str] = &["status", "diff", "log", "show"];

/// Read-only git commands that can run a locally configured clean filter
/// (`filter.<name>.clean` in the repo's own `.git/config`, never one from
/// tracked content). `status` is on the dream's list: an agent can't change
/// the config (no `config` verb), so only a filter the owner set up runs.
pub const FILTER_CAPABLE_READ_COMMANDS: &[&str] = &["status", "hash-object"];

/// Whether `args` (what follows `verb`) only read. `verb` must already be
/// on the caller's list: this judges the arguments, not the verb.
pub fn read_only_args(verb: &str, args: &[String]) -> bool {
    match verb {
        "branch" => return branch_lists(args),
        "worktree" => return worktree_lists(args),
        "stash" => {
            // list or show, nothing else: every other stash verb changes it.
            let Some((sub, rest)) = args.split_first() else {
                return false;
            };
            return (sub == "list" || sub == "show") && read_only_args("show", rest);
        }
        _ => {}
    }
    let mut options_done = false;
    for a in args {
        if options_done || a == "-" || !a.starts_with('-') {
            if verb == "diff" && path_outside(a) {
                return false;
            }
            continue;
        }
        if a == "--" {
            options_done = true;
            continue;
        }
        if let Some(long) = a.strip_prefix("--") {
            let name = long.split('=').next().unwrap_or_default();
            if exact_allowed_long_options(verb).contains(&name) {
                continue;
            }
            if refused_long_options(verb)
                .iter()
                .any(|r| r.starts_with(name) || name.starts_with(r))
            {
                return false;
            }
            continue;
        }
        if !short_ok(verb, &a[1..]) {
            return false;
        }
    }
    true
}

/// Long options (without `--`) refused for a verb, as themselves or by any
/// abbreviation git might take for them: each writes a file, runs a
/// program, or reads a file outside the repo.
pub fn refused_long_options(verb: &str) -> &'static [&'static str] {
    match verb {
        "log" | "show" | "diff" => &["output", "ext-diff", "no-index"],
        "blame" => &["contents", "ignore-revs-file"],
        "ls-files" => &["exclude-from"],
        // --no-index reads outside the repo, -O runs a pager program on the
        // files, -f reads a pattern file; --untracked and
        // --no-exclude-standard would read ignored files (a .env);
        // --textconv runs a configured textconv program on each file.
        "grep" => &[
            "no-index",
            "open-files-in-pager",
            "file",
            "ext-grep",
            "untracked",
            "no-exclude-standard",
            "textconv",
        ],
        "shortlog" | "rev-list" => &["output", "ext-diff", "no-index"],
        _ => &[],
    }
}

/// Real options that are a prefix of a refused one, and so would be taken
/// for its abbreviation: git matches an exact name first.
pub fn exact_allowed_long_options(verb: &str) -> &'static [&'static str] {
    match verb {
        "blame" => &["ignore-rev"],
        "ls-files" => &["exclude"],
        // --text (binary files as text) is not --textconv.
        "grep" => &["files-with-matches", "files-without-match", "text"],
        _ => &[],
    }
}

/// Whether a cluster of short options (the text after `-`) only reads:
/// `-o` (log, show, diff: taken for `--output` by older code) and `-O
/// <orderfile>` read or write files, `blame -S <revs-file>` and `ls-files
/// -X <file>` read one. A letter that takes a value takes the rest of the
/// cluster, so `-Sfoo` (pickaxe) is fine for log; a cluster is refused when
/// the letter could be an option rather than a value.
fn short_ok(verb: &str, cluster: &str) -> bool {
    match verb {
        "log" | "show" | "diff" => {
            // -S<string> and -G<regex> take the rest as their value.
            let opts = match cluster.find(['S', 'G']) {
                Some(i) => &cluster[..i],
                None => cluster,
            };
            cluster != "o" && !opts.contains('O')
        }
        "blame" => !cluster.contains('S'),
        "ls-files" => !cluster.contains('X'),
        // -O<pager> runs a program; -f <file> reads patterns from a file.
        // -e takes the rest of the cluster as the pattern.
        "grep" => {
            let opts = match cluster.find('e') {
                Some(i) => &cluster[..i],
                None => cluster,
            };
            !opts.contains('O') && !opts.contains('f')
        }
        _ => true,
    }
}

/// Whether `a` names a path outside the repo: `git diff` with one compares
/// files as `--no-index` would, reading anything on the machine.
fn path_outside(a: &str) -> bool {
    a.starts_with('/')
        || a.starts_with('~')
        || a == ".."
        || a.starts_with("../")
        || a.contains("/../")
        || a.ends_with("/..")
}

/// Whether `git branch <args>` only lists: options from a list that never
/// changes a branch, and a name only where git takes it for a pattern or a
/// commit (with `--list`, `-l`, or a filter that implies it); a bare name
/// would create a branch.
fn branch_lists(args: &[String]) -> bool {
    const LONG: &[&str] = &[
        "list",
        "all",
        "remotes",
        "verbose",
        "show-current",
        "contains",
        "no-contains",
        "merged",
        "no-merged",
        "points-at",
        "sort",
        "format",
        "color",
        "no-color",
        "column",
        "no-column",
        "abbrev",
        "no-abbrev",
        "ignore-case",
        "omit-empty",
    ];
    // These put branch in list mode, where a name is a pattern or commit.
    const LISTING: &[&str] = &[
        "list",
        "contains",
        "no-contains",
        "merged",
        "no-merged",
        "points-at",
    ];
    let mut listing = false;
    let mut names = 0;
    let mut options_done = false;
    for a in args {
        if options_done || !a.starts_with('-') {
            names += 1;
            continue;
        }
        if a == "--" {
            options_done = true;
            continue;
        }
        if let Some(long) = a.strip_prefix("--") {
            let name = long.split('=').next().unwrap_or_default();
            if !LONG.contains(&name) {
                return false;
            }
            listing |= LISTING.contains(&name);
            continue;
        }
        let cluster = &a[1..];
        if cluster.is_empty() || !cluster.chars().all(|c| "arvli".contains(c)) {
            return false;
        }
        listing |= cluster.contains('l');
    }
    names == 0 || listing
}

/// Whether `git worktree <args>` is `list` with its own options only.
fn worktree_lists(args: &[String]) -> bool {
    let Some((sub, rest)) = args.split_first() else {
        return false;
    };
    if sub != "list" {
        return false;
    }
    let mut i = 0;
    while i < rest.len() {
        match rest[i].as_str() {
            "--porcelain" | "-v" | "--verbose" | "-z" => {}
            // --expire only marks what is prunable; it prunes nothing.
            "--expire" => i += 1,
            a if a.starts_with("--expire=") => {}
            _ => return false,
        }
        i += 1;
    }
    i == rest.len()
}

// The whole-command cases (shape, directory, every verb) are in
// agent-service's git_read.rs; these keep the argument rules honest here.
#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn arguments_that_only_read_pass() {
        for (verb, a) in [
            ("log", "--oneline -n 20 -S needle"),
            ("diff", "HEAD --stat -- crates"),
            ("grep", "-n -i -e x -- src"),
            ("grep", "--files-with-matches x"),
            ("grep", "--text x"),
            ("grep", "-n -- --textconv HEAD"),
            ("blame", "-w --ignore-rev abc x.rs"),
            ("ls-files", "-o --exclude=*.o"),
            ("branch", "--list dream-*"),
            ("worktree", "list --porcelain"),
            ("stash", "show -p"),
        ] {
            assert!(read_only_args(verb, &args(a)), "{verb} {a}");
        }
    }

    #[test]
    fn arguments_that_write_run_or_reach_out_are_refused() {
        for (verb, a) in [
            ("log", "--output=/tmp/x"),
            ("log", "--outp=/tmp/x"),
            ("log", "-o /tmp/x"),
            ("diff", "/etc/passwd /dev/null"),
            ("diff", "--no-ind a b"),
            ("show", "--ext-diff HEAD"),
            ("grep", "--no-index x /etc"),
            ("grep", "-Ovi x"),
            ("grep", "-nf /etc/passwd"),
            ("grep", "--untracked x"),
            ("grep", "--textconv x"),
            ("grep", "--textc x"),
            ("blame", "--contents /etc/passwd x"),
            ("blame", "-wS/etc/passwd x"),
            ("ls-files", "-oiX /etc/passwd"),
            ("branch", "newbranch"),
            ("branch", "-d old"),
            ("worktree", "add /tmp/x"),
            ("worktree", "list --expire"),
            ("stash", "drop"),
            ("stash", ""),
        ] {
            assert!(!read_only_args(verb, &args(a)), "{verb} {a}");
        }
    }
}
