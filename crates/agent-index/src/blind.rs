//! What the index can't see, said where it matters: a project whose checkout
//! is behind its upstream (the index reads the checkout, so what landed
//! upstream isn't in it), and a search for exact names that no hit names
//! (rg finds exact text; the index ranks meaning).
//!
//! Both are read when asked (`agent index root list`, a search's answer):
//! no stored state to go stale, no timer.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::Result;
use serde::Serialize;

use crate::query::{Hit, SearchResult};
use crate::roots::Project;

/// A project whose checkout is behind its upstream, or whose upstream is
/// gone.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Behind {
    pub project: String,
    pub path: String,
    /// The upstream, as git names it (`origin/main`).
    pub upstream: String,
    /// Revisions the upstream has that the checkout lacks.
    pub behind: usize,
    /// Revisions the checkout has that the upstream lacks: with `behind`,
    /// diverged, and a fast-forward can't bring it level.
    pub ahead: usize,
    /// The upstream's ref is missing: what landed upstream can't be told.
    pub gone: bool,
}

impl Behind {
    /// One line: what is behind, why it matters, and the fix when there is
    /// a safe one.
    pub fn line(&self) -> String {
        let (p, path, up) = (&self.project, &self.path, &self.upstream);
        if self.gone {
            return format!(
                "{p}'s checkout ({path}) tracks {up}, whose ref is gone: whether what landed upstream is indexed can't be told"
            );
        }
        let n = revisions(self.behind);
        if self.ahead > 0 {
            return format!(
                "{p}'s checkout ({path}) is {n} behind {up} and {} ahead of it: the index reads the checkout, so what landed upstream isn't indexed, and a fast-forward can't bring it level (whoever owns the checkout decides)",
                revisions(self.ahead)
            );
        }
        format!(
            "{p}'s checkout ({path}) is {n} behind {up}: the index reads the checkout, so what landed there isn't indexed (git -C {} merge --ff-only {} when the checkout is clean)",
            shell_word(path),
            shell_word(up)
        )
    }
}

fn revisions(n: usize) -> String {
    if n == 1 {
        "1 revision".into()
    } else {
        format!("{n} revisions")
    }
}

/// Whether `p`'s checkout is behind its upstream, or its upstream is gone
/// (as its refs know it: no fetch). `None` for a project that isn't git, has
/// no upstream, or is level with it or only ahead; `Err` when git couldn't
/// say.
pub fn behind(p: &Project) -> Result<Option<Behind>> {
    if !p.is_git {
        return Ok(None);
    }
    let src = agent_source::GitSource::open(Path::new(&p.path))?;
    Ok(src
        .upstream()?
        .filter(|u| u.behind > 0 || u.gone)
        .map(|u| Behind {
            project: p.name.clone(),
            path: p.path.clone(),
            upstream: u.name,
            behind: u.behind,
            ahead: u.ahead,
            gone: u.gone,
        }))
}

/// The words of `query` that look like exact names (an id, a code, a file
/// or symbol name), in the query's order, when they are at least a third of
/// its words: a query mostly of such names wants rg. Empty otherwise.
pub fn exact_names(query: &str) -> Vec<String> {
    let words: Vec<&str> = query
        .split_whitespace()
        .map(|w| {
            // Brackets and quotes, then sentence ends, then brackets again:
            // "(t259)." is t259.
            let brackets = |c: char| "\"'`,;()[]{}".contains(c);
            w.trim_matches(brackets)
                .trim_end_matches(['?', '!', '.', ':'])
                .trim_matches(brackets)
        })
        .filter(|w| !w.is_empty() && !matches!(*w, "OR" | "AND"))
        .collect();
    let mut seen = BTreeSet::new();
    let names: Vec<String> = words
        .iter()
        .filter(|w| looks_like_a_name(w) && seen.insert(w.to_string()))
        .map(|w| w.to_string())
        .collect();
    if names.is_empty() || names.len() * 3 < words.len() {
        return Vec::new();
    }
    names
}

/// An id or code (`t259`, `muxt132`, `0x86`, `M3-L2`, a number of four
/// digits or more), a file name (`git.rs`), a symbol (`snake_case`, `a::b`,
/// `camelCase`, `ModelFeed`), or an acronym of three letters or more
/// (`TCEL`). Not a plain word, a short number (`Stage 2`), a path (a lookup,
/// not a name), or a word cased like `macOS`.
fn looks_like_a_name(w: &str) -> bool {
    if w.contains('/') {
        return false;
    }
    let has_alpha = w.chars().any(|c| c.is_alphabetic());
    let digits = w.chars().filter(|c| c.is_ascii_digit()).count();
    if digits > 0 {
        return has_alpha || digits >= 4;
    }
    if !has_alpha {
        return false;
    }
    if w.contains('_') || w.contains("::") {
        return true;
    }
    // A file name: a stem of two or more and a short extension with a letter.
    if let Some((stem, ext)) = w.rsplit_once('.')
        && stem.chars().count() >= 2
        && (1..=5).contains(&ext.len())
        && ext.chars().all(|c| c.is_ascii_alphanumeric())
        && ext.chars().any(|c| c.is_ascii_alphabetic())
    {
        return true;
    }
    let letters: Vec<char> = w.chars().filter(|c| c.is_alphabetic()).collect();
    // An acronym.
    if letters.len() >= 3 && letters.iter().all(|c| c.is_uppercase()) {
        return true;
    }
    // camelCase or PascalCase: a lower letter, then an upper one that a lower
    // one follows (ModelFeed, parseConfig; not macOS or iOS).
    let cs: Vec<char> = w.chars().collect();
    (1..cs.len()).any(|i| {
        cs[i - 1].is_lowercase()
            && cs[i].is_uppercase()
            && cs[i + 1..].iter().any(|c| c.is_lowercase())
    })
}

/// Every hit of an answer, the flat list's and each group's.
fn all_hits(r: &SearchResult) -> impl Iterator<Item = &Hit> {
    r.hits
        .iter()
        .chain(r.groups.iter().flatten().flat_map(|g| g.hits.iter()))
}

/// Whether any hit of the answer belongs to a project: only then is there
/// a checkout to ask about.
pub fn has_hit_projects(r: &SearchResult) -> bool {
    all_hits(r).any(|h| !h.project.is_empty())
}

/// The notes a search's answer needs, besides its hits: each project among
/// the hits whose checkout is behind its upstream (`projects`: the ledger's;
/// `behind_checks` false skips the git reads), and, when the query is mostly
/// exact names and no hit names any of them or the answer found nothing
/// good (`miss`), a pointer to rg. (The reranker can score a wrong hit high
/// on a name's digits: `muxt137` against a `P137` constant.) A project git
/// can't read is left unsaid here: root list says it.
pub fn search_notes(
    projects: &[Project],
    behind_checks: bool,
    r: &SearchResult,
    miss: Option<&str>,
) -> Vec<String> {
    let mut notes = Vec::new();
    let hits: Vec<&Hit> = all_hits(r).collect();
    if behind_checks {
        let hit_projects: BTreeSet<&str> = hits
            .iter()
            .map(|h| h.project.as_str())
            .filter(|p| !p.is_empty())
            .collect();
        for p in projects
            .iter()
            .filter(|p| hit_projects.contains(p.name.as_str()))
        {
            if let Ok(Some(b)) = behind(p) {
                notes.push(format!("Note: {}.", b.line()));
            }
        }
    }
    let names: Vec<String> = exact_names(&r.query).into_iter().take(4).collect();
    if names.is_empty() {
        return notes;
    }
    let named = hits.iter().any(|h| names_any(h, &names));
    let why = match (named, miss) {
        (false, _) => "and no hit names them",
        (true, Some(_)) => "and the answer found nothing good",
        (true, None) => return notes,
    };
    let args: Vec<String> = names
        .iter()
        .map(|n| format!("-e {}", shell_word(n)))
        .collect();
    notes.push(format!(
        "Note: the query is mostly exact names ({}) {why}: the index ranks meaning; rg -nF {} in the folder to look in finds the exact text.",
        names.join(", "),
        args.join(" ")
    ));
    notes
}

/// Whether a hit names any of `names` (case aside) as a whole word in what
/// it shows: its id, path, title, summary, why or matched terms. A whole
/// word: `a1` isn't named by `a12`, nor `2` by `v2.rs`.
fn names_any(h: &Hit, names: &[String]) -> bool {
    let shown: Vec<&String> = [&h.id, &h.path, &h.title, &h.summary, &h.why]
        .into_iter()
        .chain(h.matched.iter())
        .collect();
    // As typed first (a camelCase edge needs the case), then case aside.
    names.iter().any(|n| {
        let lower = n.to_lowercase();
        shown
            .iter()
            .any(|s| has_word(s, n) || has_word(&s.to_lowercase(), &lower))
    })
}

/// Whether `word` occurs in `s` as a whole word, or as the head or tail of
/// an identifier: the next or last character on each side is none, or not a
/// letter, digit or `_`, or is an `_` edge (`parse_config` in
/// `parse_config_file`), or a camelCase edge (`ModelFeed` in `ModelFeedView`).
/// Not inside a longer token: `a1` isn't named by `a12`, nor `muxt13` by
/// `muxt137`.
fn has_word(s: &str, word: &str) -> bool {
    let inner = |c: char| c.is_alphanumeric() || c == '_';
    let (first, last) = (word.chars().next(), word.chars().next_back());
    s.match_indices(word).any(|(i, _)| {
        let before = s[..i].chars().next_back();
        let after = s[i + word.len()..].chars().next();
        let left = match before {
            None => true,
            Some(c) => !inner(c) || c == '_' || first == Some('_'),
        };
        let right = match after {
            None => true,
            Some(c) => {
                !inner(c)
                    || c == '_'
                    || (c.is_uppercase() && last.is_some_and(|l| l.is_lowercase()))
            }
        };
        left && right
    })
}

/// `w` as one shell word: bare when it is plain, else single-quoted.
fn shell_word(w: &str) -> String {
    if !w.is_empty()
        && w.chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-:/".contains(c))
    {
        w.to_string()
    } else {
        format!("'{}'", w.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_names_are_told_from_questions() {
        for (q, want) in [
            (
                "muxt132 muxt137 muxt141 muxt142",
                vec!["muxt132", "muxt137", "muxt141", "muxt142"],
            ),
            (
                "t22 re-review nits git.rs 1285 mass-commit",
                vec!["t22", "git.rs", "1285"],
            ),
            ("TCEL packed cells 0x86 protocol", vec!["TCEL", "0x86"]),
            (
                "t259 ModelFeed fleet-client task",
                vec!["t259", "ModelFeed"],
            ),
            (
                "test_bus_leaf_rejects_an_impostor_hub?",
                vec!["test_bus_leaf_rejects_an_impostor_hub"],
            ),
            (
                "neon agent waiting until stages are done for a centralization pass",
                vec![],
            ),
            ("wall new agent command menu spawn agent UI", vec![]),
            (
                "how is rmuxai installed on hosts, bus restart on install",
                vec![],
            ),
            // Short numbers, macOS-style casing, e.g and paths are not names.
            ("rmux-bus restart friction 143 macOS", vec![]),
            ("the wall cutover in Stage 2, e.g. on iOS", vec![]),
            ("/home/someone/dev/x/src/lib.rs", vec![]),
            // Each would make the query "mostly names" if it counted.
            ("Stage 2 cutover", vec![]),
            ("see (t259).", vec!["t259"]),
            ("macOS iOS build", vec![]),
        ] {
            assert_eq!(exact_names(q), want, "{q}");
        }
    }

    fn result(query: &str, ids: &[&str]) -> SearchResult {
        let mut r = crate::remote::empty_result(query);
        r.hits = ids
            .iter()
            .map(|id| Hit {
                id: id.to_string(),
                path: id.to_string(),
                ..Default::default()
            })
            .collect();
        r
    }

    #[test]
    fn exact_names_no_hit_names_point_to_rg() {
        // A confident wrong hit (the reranker liked P137 for muxt137).
        let r = result("muxt132 muxt137", &["makepad:consts.rs#P137"]);
        let n = search_notes(&[], true, &r, None);
        assert_eq!(n.len(), 1, "{n:?}");
        assert!(n[0].contains("no hit names them"), "{}", n[0]);
        assert!(n[0].contains("rg -nF -e muxt132 -e muxt137 "), "{}", n[0]);
        // A hit that names one: nothing to say, unless the answer was weak,
        // and then it says so (not that no hit names them).
        let r = result("muxt132 muxt137", &["g3d-termd:tests/muxt137.rs"]);
        assert!(search_notes(&[], true, &r, None).is_empty());
        let n = search_notes(&[], true, &r, Some("weak"));
        assert_eq!(n.len(), 1, "{n:?}");
        assert!(n[0].contains("found nothing good"), "{}", n[0]);
        // A whole word only: muxt13 isn't named by muxt137.rs.
        let r = result("muxt13 muxt14", &["g3d-termd:tests/muxt137.rs"]);
        assert_eq!(search_notes(&[], true, &r, None).len(), 1);
        // An identifier's head names it: parse_config in parse_config_file,
        // ModelFeed in ModelFeedView.
        assert!(has_word("src/parse_config_file.rs", "parse_config"));
        assert!(has_word("src/parse_config_file.rs", "config_file"));
        assert!(!has_word("modelfeedview", "modelfeed"));
        assert!(has_word("struct ModelFeedView", "ModelFeed"));
        assert!(!has_word("muxt137", "muxt13"));
        let r = result(
            "ModelFeed t259",
            &["glyph3d-rs:crates/fleet-client/src/ModelFeedView.rs"],
        );
        assert!(search_notes(&[], true, &r, None).is_empty());
        // A question in words: never.
        let r = result("how the wall draws its menus", &[]);
        assert!(search_notes(&[], true, &r, Some("no hits")).is_empty());
    }

    #[test]
    fn behind_lines_say_the_fix_only_when_it_is_safe() {
        let b = |behind, ahead, gone| Behind {
            project: "p".into(),
            path: "/x/my repo".into(),
            upstream: "origin/main".into(),
            behind,
            ahead,
            gone,
        };
        let l = b(3, 0, false).line();
        assert!(l.contains("is 3 revisions behind origin/main"), "{l}");
        assert!(
            l.contains("git -C '/x/my repo' merge --ff-only origin/main"),
            "{l}"
        );
        let l = b(3, 1, false).line();
        assert!(
            l.contains("1 revision ahead") && !l.contains("merge --ff-only"),
            "{l}"
        );
        let l = b(0, 0, true).line();
        assert!(
            l.contains("whose ref is gone") && !l.contains("merge"),
            "{l}"
        );
    }

    /// behind() reads a real checkout: level says nothing; behind says so.
    #[test]
    fn behind_reads_a_checkout() {
        let t = tempfile::tempdir().unwrap();
        let git = |dir: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(["-c", "user.email=t@example.invalid", "-c", "user.name=T"])
                .args(args)
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let (bare, work) = (t.path().join("o.git"), t.path().join("work"));
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        git(&bare, &["init", "-q", "--bare", "-b", "main"]);
        git(&work, &["init", "-q", "-b", "main"]);
        git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        git(&work, &["commit", "-q", "--allow-empty", "-m", "one"]);
        git(&work, &["push", "-q", "-u", "origin", "main"]);
        let p = Project {
            name: "w".into(),
            path: work.to_string_lossy().into_owned(),
            is_git: true,
            ..Default::default()
        };
        assert_eq!(behind(&p).unwrap(), None);
        let wt = t.path().join("wt");
        git(
            &work,
            &["worktree", "add", "-q", "-b", "lane", wt.to_str().unwrap()],
        );
        git(&wt, &["commit", "-q", "--allow-empty", "-m", "two"]);
        git(&wt, &["push", "-q", "origin", "lane:main"]);
        let b = behind(&p).unwrap().expect("behind");
        assert_eq!(
            (b.upstream.as_str(), b.behind, b.ahead, b.gone),
            ("origin/main", 1, 0, false)
        );
        let r = result("anything", &["w:README.md"]);
        let mut r = r;
        r.hits[0].project = "w".into();
        let n = search_notes(std::slice::from_ref(&p), true, &r, None);
        assert!(
            n.len() == 1 && n[0].contains("1 revision behind origin/main"),
            "{n:?}"
        );
        assert!(search_notes(std::slice::from_ref(&p), false, &r, None).is_empty());
    }

    #[test]
    fn shell_words_quote_what_needs_it() {
        assert_eq!(shell_word("git.rs"), "git.rs");
        assert_eq!(shell_word("a b"), "'a b'");
        assert_eq!(shell_word("it's"), r"'it'\''s'");
        assert_eq!(shell_word(""), "''");
    }
}
