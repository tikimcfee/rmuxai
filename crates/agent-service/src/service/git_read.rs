//! The git a dream's (or an act run's) agent may run without a prompt:
//! one plain `git -C <dir> <verb> ...`, in a directory it was given, with a
//! verb and arguments that only read. Claude's PreToolUse hook approves
//! what passes (anything else is refused by dontAsk), and a confined agy
//! agent's hook denies the rest (confine.rs), so this is the one check.
//!
//! Reading only means three things here: nothing that changes the repo
//! (commit, checkout, reset, branch creation, worktree add or remove, fetch,
//! push, stash, gc, config, ...), nothing that writes a file (`--output`),
//! and nothing that reads a file outside the repo (`diff --no-index`, which
//! git also does unasked when a path is outside the work tree; `blame
//! --contents`; an order or exclude file). git is taken by name only, off
//! PATH; `-c` and other options before the verb are refused, since `-C`
//! must come first.

/// The verbs a dream's agent may run in its repos. `branch` only lists, and
/// `worktree` takes only `list`.
pub const DREAM_GIT_VERBS: &[&str] = &[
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
    // `stash` takes only list and show.
    "stash",
];

/// The verbs an act run's agent may run in its own worktree to read (it
/// writes there through its act verbs).
pub const ACT_WORKTREE_GIT_VERBS: &[&str] = &["status", "diff", "log", "show"];

/// Whether `command` is one plain `git -C <dir> <verb> ...` with `dir` (a
/// trailing slash ignored) one `dir_ok` accepts, `verb` in `verbs`, and
/// arguments that only read.
pub(crate) fn git_read_allowed(
    command: &str,
    verbs: &[&str],
    dir_ok: impl Fn(&str) -> bool,
) -> bool {
    let Ok(w) = agent_allowcmd::literal_words(command) else {
        return false;
    };
    w.len() >= 4
        && w[0] == "git"
        && w[1] == "-C"
        && dir_ok(w[2].trim_end_matches('/'))
        && verbs.contains(&w[3].as_str())
        && args_read_only(&w[3], &w[4..])
}

/// Long options (without `--`) refused for a verb, as themselves or by any
/// abbreviation git might take for them: each writes a file, runs a
/// program, or reads a file outside the repo.
fn refused_long(verb: &str) -> &'static [&'static str] {
    match verb {
        "log" | "show" | "diff" => &["output", "ext-diff", "no-index"],
        "blame" => &["contents", "ignore-revs-file"],
        "ls-files" => &["exclude-from"],
        // --no-index reads outside the repo, -O runs a pager program on the
        // files, -f reads a pattern file; --untracked and
        // --no-exclude-standard would read ignored files (a .env).
        "grep" => &[
            "no-index",
            "open-files-in-pager",
            "file",
            "ext-grep",
            "untracked",
            "no-exclude-standard",
        ],
        "shortlog" | "rev-list" => &["output", "ext-diff", "no-index"],
        _ => &[],
    }
}

/// Real options that are a prefix of a refused one, and so would be taken
/// for its abbreviation: git matches an exact name first.
fn exact_long(verb: &str) -> &'static [&'static str] {
    match verb {
        "blame" => &["ignore-rev"],
        "ls-files" => &["exclude"],
        "grep" => &["files-with-matches", "files-without-match"],
        _ => &[],
    }
}

/// Whether `args` (what follows the verb) only read.
fn args_read_only(verb: &str, args: &[String]) -> bool {
    match verb {
        "branch" => return branch_lists(args),
        "worktree" => return worktree_lists(args),
        "stash" => {
            // list or show, nothing else: every other stash verb changes it.
            let Some((sub, rest)) = args.split_first() else {
                return false;
            };
            return (sub == "list" || sub == "show") && args_read_only("show", rest);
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
            if exact_long(verb).contains(&name) {
                continue;
            }
            if refused_long(verb)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn dream(cmd: &str) -> bool {
        git_read_allowed(cmd, DREAM_GIT_VERBS, |d| d == "/srv/app")
    }

    #[test]
    fn a_dream_reads_its_repos() {
        for cmd in [
            "git -C /srv/app log --oneline -n 20",
            "git -C /srv/app/ show abc123 --stat",
            "git -C '/srv/app' show abc123",
            "git -C /srv/app log -S needle --oneline",
            "git -C /srv/app log -SOpen -p",
            "git -C /srv/app log --no-ext-diff -p -- src/main.rs",
            "git -C /srv/app log main..feature/x",
            // allowcmd refuses an unquoted ~ or ^ (the shell expands them).
            "git -C /srv/app diff 'HEAD~3' --stat",
            "git -C /srv/app diff main...HEAD -- crates",
            "git -C /srv/app diff --name-only",
            "git -C /srv/app status",
            "git -C /srv/app status --short --branch",
            "git -C /srv/app ls-files",
            "git -C /srv/app ls-files -co --exclude-standard crates",
            "git -C /srv/app ls-files -o '--exclude=*.o'",
            "git -C /srv/app branch",
            "git -C /srv/app branch -a",
            "git -C /srv/app branch -vv --sort=-committerdate",
            "git -C /srv/app branch --show-current",
            "git -C /srv/app branch --list 'dream-*'",
            "git -C /srv/app branch -l 'dream-*'",
            "git -C /srv/app branch --contains abc123",
            "git -C /srv/app branch --merged main -a",
            "git -C /srv/app branch '--format=%(refname:short)'",
            "git -C /srv/app worktree list",
            "git -C /srv/app worktree list --porcelain",
            "git -C /srv/app worktree list -v --expire 2.weeks.ago",
            "git -C /srv/app rev-parse HEAD",
            "git -C /srv/app rev-parse --show-toplevel --abbrev-ref HEAD",
            "git -C /srv/app blame -L 10,20 src/main.rs",
            "git -C /srv/app blame -w --ignore-rev abc123 src/main.rs",
            // Friction #74's verbs.
            "git -C /srv/app ls-tree -r --name-only HEAD",
            "git -C /srv/app grep -n -i -w gomuxai",
            "git -C /srv/app grep -n -e tb-shell -e speakerd -- port/",
            "git -C /srv/app grep -nE 'layer-[0-9]+' HEAD",
            "git -C /srv/app rev-list --count abc123..HEAD",
            "git -C /srv/app for-each-ref '--format=%(refname)' refs/heads",
            "git -C /srv/app shortlog -sn --since=2.weeks",
            "git -C /srv/app stash list",
            "git -C /srv/app stash show -p 'stash@{0}'",
        ] {
            assert!(dream(cmd), "{cmd}: want allowed");
        }
    }

    #[test]
    fn the_new_verbs_read_only() {
        for cmd in [
            "git -C /srv/app stash",
            "git -C /srv/app stash drop",
            "git -C /srv/app stash pop",
            "git -C /srv/app stash push -m x",
            "git -C /srv/app stash clear",
            "git -C /srv/app stash show --output=/tmp/x",
            "git -C /srv/app grep --no-index secret /etc",
            "git -C /srv/app grep -O vi pattern",
            "git -C /srv/app grep -Ovi pattern",
            "git -C /srv/app grep --open-files-in-pager=sh x",
            "git -C /srv/app grep -f /etc/passwd",
            "git -C /srv/app grep -nf /etc/passwd",
            "git -C /srv/app grep --file=/etc/passwd",
            "git -C /srv/app grep --untracked -e . -- .env",
            "git -C /srv/app grep --no-exclude-standard -n x",
        ] {
            assert!(!dream(cmd), "{cmd}: want refused");
        }
        for cmd in [
            "git -C /srv/app grep --files-with-matches gomuxai",
            "git -C /srv/app grep --files-without-match rmuxai",
        ] {
            assert!(dream(cmd), "{cmd}: want allowed");
        }
    }

    #[test]
    fn a_dream_writes_nothing_with_git() {
        for cmd in [
            // Verbs that write, or that aren't on the list.
            "git -C /srv/app commit -m x",
            "git -C /srv/app commit --amend --no-edit",
            "git -C /srv/app checkout main",
            "git -C /srv/app switch main",
            "git -C /srv/app restore src/main.rs",
            "git -C /srv/app reset --hard HEAD~1",
            "git -C /srv/app fetch origin",
            "git -C /srv/app pull",
            "git -C /srv/app push origin main",
            "git -C /srv/app stash",
            "git -C /srv/app gc",
            "git -C /srv/app config user.name x",
            "git -C /srv/app config --get user.name",
            "git -C /srv/app add .",
            "git -C /srv/app rm src/main.rs",
            "git -C /srv/app merge feature",
            "git -C /srv/app rebase main",
            "git -C /srv/app tag v1",
            "git -C /srv/app clean -fdx",
            "git -C /srv/app update-ref refs/heads/x HEAD",
            "git -C /srv/app format-patch -1",
            // worktree: list only.
            "git -C /srv/app worktree add /tmp/x",
            "git -C /srv/app worktree remove /tmp/x",
            "git -C /srv/app worktree prune",
            "git -C /srv/app worktree move a b",
            "git -C /srv/app worktree lock a",
            "git -C /srv/app worktree",
            "git -C /srv/app worktree list; git -C /srv/app worktree prune",
            "git -C /srv/app worktree list --bogus",
            // branch: listing only.
            "git -C /srv/app branch newbranch",
            "git -C /srv/app branch newbranch abc123",
            "git -C /srv/app branch -- newbranch",
            "git -C /srv/app branch -a newbranch",
            "git -C /srv/app branch -d old",
            "git -C /srv/app branch -D old",
            "git -C /srv/app branch --delete old",
            "git -C /srv/app branch -m old new",
            "git -C /srv/app branch -M new",
            "git -C /srv/app branch -c old new",
            "git -C /srv/app branch -f main abc123",
            "git -C /srv/app branch -u origin/main",
            "git -C /srv/app branch --set-upstream-to=origin/main",
            "git -C /srv/app branch --unset-upstream",
            "git -C /srv/app branch --edit-description",
            "git -C /srv/app branch --track x origin/x",
            "git -C /srv/app branch -av -d old",
            "git -C /srv/app branch --lis x",
            // Writing a file, or running a program.
            "git -C /srv/app log --output=/tmp/x",
            "git -C /srv/app log --output /tmp/x",
            "git -C /srv/app log --outp=/tmp/x",
            "git -C /srv/app diff --output=/tmp/x",
            "git -C /srv/app show --ext-diff abc",
            "git -C /srv/app diff --ext-diff",
            "git -C /srv/app log -o /tmp/x",
            // Reading a file outside the repo.
            "git -C /srv/app diff --no-index /etc/passwd /dev/null",
            "git -C /srv/app diff --no-ind /etc/passwd /dev/null",
            "git -C /srv/app diff /etc/passwd /dev/null",
            "git -C /srv/app diff -- /etc/passwd /dev/null",
            "git -C /srv/app diff ../other/secret x",
            "git -C /srv/app diff src/../../other/secret x",
            "git -C /srv/app diff ~/.ssh/id_ed25519 x",
            "git -C /srv/app diff -O/etc/passwd",
            "git -C /srv/app log -p -O /etc/passwd",
            "git -C /srv/app log -pO/etc/passwd",
            "git -C /srv/app blame --contents /etc/passwd src/main.rs",
            "git -C /srv/app blame --content=/etc/passwd src/main.rs",
            "git -C /srv/app blame -S /etc/passwd src/main.rs",
            "git -C /srv/app blame -wS/etc/passwd src/main.rs",
            "git -C /srv/app blame --ignore-revs-file /etc/passwd x",
            "git -C /srv/app ls-files -o -i --exclude-from=/etc/passwd",
            "git -C /srv/app ls-files -oiX /etc/passwd",
            // Not one plain git in a repo of the dream.
            "git -C /srv/other log",
            "git -C /srv/app2 log",
            "git log",
            "git status",
            "git -C /srv/app",
            "git -C /srv/app -c core.pager=sh log",
            "git -c core.pager=sh -C /srv/app log",
            "git -C /srv/app log; rm -rf /",
            "git -C /srv/app log && git -C /srv/app push",
            "git -C /srv/app log | sh",
            "git -C /srv/app log > /tmp/x",
            "git -C /srv/app log $(rm -rf /)",
            "/usr/bin/git -C /srv/app log",
            "GIT_PAGER=sh git -C /srv/app log",
            "git -C $HOME log",
        ] {
            assert!(!dream(cmd), "{cmd}: want refused");
        }
    }

    #[test]
    fn an_act_run_reads_its_worktree_with_fewer_verbs() {
        let act = |cmd: &str| git_read_allowed(cmd, ACT_WORKTREE_GIT_VERBS, |d| d == "/var/tmp/wt");
        assert!(act("git -C /var/tmp/wt status"));
        assert!(act("git -C /var/tmp/wt diff --stat"));
        assert!(!act("git -C /var/tmp/wt blame x"));
        assert!(!act("git -C /var/tmp/wt diff /etc/passwd /dev/null"));
        assert!(!act("git -C /var/tmp/wt diff --no-index a b"));
        assert!(!act("git -C /var/tmp/wt commit -m x"));
    }
}
