//! Shared read-only git command safety policy for confined agents (dreamers and
//! act workers) and documentation of filter-capable commands.
//!
//! Exposed here so `agent-service`'s dream allowlist (task t15) can share one
//! authoritative verb/option policy with `agent-source`.

/// Read-only git verbs safe for a confined dream agent in its scoped repos
/// (`branch` only lists, `worktree` takes only `list`, `stash` takes only
/// `list` and `show`).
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
    "ls-tree",
    "grep",
    "rev-list",
    "for-each-ref",
    "shortlog",
    "stash",
];

/// Read-only git verbs safe for an act worker in its own work tree.
pub const ACT_READ_GIT_VERBS: &[&str] = &["status", "diff", "log", "show"];

/// Read-only git commands that can invoke locally configured clean/smudge
/// filters (`filter.<name>.clean` in local `.git/config`, never from tracked
/// repo content unless locally configured).
pub const FILTER_CAPABLE_READ_COMMANDS: &[&str] = &["status", "hash-object"];

/// Long options (without `--`) refused for a read-only git verb (as themselves
/// or any unambiguous abbreviation) because they write a file, run a program,
/// or read outside the repo.
pub fn refused_long_options(verb: &str) -> &'static [&'static str] {
    match verb {
        "log" | "show" | "diff" => &["output", "ext-diff", "no-index"],
        "blame" => &["contents", "ignore-revs-file"],
        "ls-files" => &["exclude-from"],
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

/// Exact long options that are prefixes of a refused option and must not be
/// mistaken for an abbreviation of the refused one.
pub fn exact_allowed_long_options(verb: &str) -> &'static [&'static str] {
    match verb {
        "blame" => &["ignore-rev"],
        "ls-files" => &["exclude"],
        "grep" => &["files-with-matches", "files-without-match"],
        _ => &[],
    }
}
