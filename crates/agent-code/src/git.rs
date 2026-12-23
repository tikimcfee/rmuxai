//! Symbol-scoped git commit history (`git log -L <start>,<end>:<rel>`).

use std::path::Path;
use std::process::{Command, Stdio};

use serde::Serialize;

/// One commit that touched the target symbol's line range.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Commit {
    pub sha: String,
    pub date: String,
    pub author: String,
    pub subject: String,
}

/// Returns up to `limit` most recent commits touching `start_line..=end_line`
/// of `rel_path` inside `root`. Returns empty cleanly if not a git repo or the
/// file is untracked.
pub fn line_history(
    root: &Path,
    rel_path: &str,
    start_line: u32,
    end_line: u32,
    limit: usize,
) -> Vec<Commit> {
    if limit == 0 || start_line == 0 || end_line < start_line {
        return Vec::new();
    }
    let spec = format!("{start_line},{end_line}:{rel_path}");
    let out = Command::new("git")
        .stdin(Stdio::null())
        .arg("-C")
        .arg(root)
        .args([
            "log",
            "-L",
            &spec,
            "-n",
            &limit.to_string(),
            "--no-patch",
            "--format=%h\t%cs\t%an\t%s",
        ])
        .output();
    let Ok(out) = out else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    parse_commits(&String::from_utf8_lossy(&out.stdout))
}

fn parse_commits(stdout: &str) -> Vec<Commit> {
    let mut commits = Vec::new();
    for line in stdout.lines() {
        let mut parts = line.splitn(4, '\t');
        let (Some(sha), Some(date), Some(author), Some(subject)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if sha.is_empty() {
            continue;
        }
        commits.push(Commit {
            sha: sha.to_string(),
            date: date.to_string(),
            author: author.to_string(),
            subject: subject.to_string(),
        });
    }
    commits
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_git_log_lines() {
        let raw =
            "c19caa0\t2026-12-22\tAlice\tdp & index polish\nabc1234\t2026-12-20\tAlice\tinitial\n";
        let got = parse_commits(raw);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].sha, "c19caa0");
        assert_eq!(got[0].date, "2026-12-22");
        assert_eq!(got[0].subject, "dp & index polish");
    }
}
