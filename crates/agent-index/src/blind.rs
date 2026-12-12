//! What the index can't see, said where it matters: a project whose checkout
//! is behind its upstream (the index reads the checkout, so what landed
//! upstream isn't in it), and a search for exact names that found nothing
//! good (rg finds exact text; the index ranks meaning).
//!
//! Both are read when asked (`agent index root list`, a search's answer):
//! no stored state to go stale, no timer.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::Result;
use serde::Serialize;

use crate::query::SearchResult;
use crate::roots::Project;

/// A project whose checkout is behind its upstream branch.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Behind {
    pub project: String,
    pub path: String,
    /// The upstream, as git names it (`origin/main`).
    pub upstream: String,
    /// Revisions the upstream has that the checkout lacks.
    pub behind: usize,
}

impl Behind {
    /// One line: what is behind, why it matters, and the fix.
    pub fn line(&self) -> String {
        format!(
            "{}'s checkout ({}) is {} behind {}: the index reads the checkout, so what landed there isn't indexed (git -C {} merge --ff-only {} when the checkout is clean)",
            self.project,
            self.path,
            revisions(self.behind),
            self.upstream,
            self.path,
            self.upstream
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

/// Whether `p`'s checkout is behind its upstream (as its refs know it: no
/// fetch). `None` for a project that isn't git, has no upstream, or is
/// level with it; `Err` when git couldn't say.
pub fn behind(p: &Project) -> Result<Option<Behind>> {
    if !p.is_git {
        return Ok(None);
    }
    let src = agent_source::GitSource::open(Path::new(&p.path))?;
    Ok(src
        .behind_upstream()?
        .filter(|(_, n)| *n > 0)
        .map(|(upstream, behind)| Behind {
            project: p.name.clone(),
            path: p.path.clone(),
            upstream,
            behind,
        }))
}

/// The tokens of `query` that look like exact names (an id, a code, a file
/// or symbol name), when they are at least a third of its words: a query
/// mostly of such names wants rg. Empty otherwise.
pub fn exact_names(query: &str) -> Vec<String> {
    let words: Vec<&str> = query
        .split_whitespace()
        .map(|w| w.trim_matches(|c: char| "\"'`,;()[]{}".contains(c)))
        .filter(|w| !w.is_empty() && !matches!(*w, "OR" | "AND"))
        .collect();
    let names: Vec<String> = words
        .iter()
        .filter(|w| looks_like_a_name(w))
        .map(|w| w.to_string())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if names.is_empty() || names.len() * 3 < words.len() {
        return Vec::new();
    }
    names
}

/// An id or code (`t259`, `muxt132`, `0x86`, `M3-L2`), a file name
/// (`git.rs`), a symbol (`snake_case`, `a::b`, `camelCase`, `ModelFeed`), or
/// an acronym of three letters or more (`TCEL`). Not a plain word.
fn looks_like_a_name(w: &str) -> bool {
    let has_digit = w.chars().any(|c| c.is_ascii_digit());
    let has_alpha = w.chars().any(|c| c.is_alphabetic());
    if has_digit {
        return true;
    }
    if !has_alpha {
        return false;
    }
    if w.contains('_') || w.contains("::") {
        return true;
    }
    // A file name: a stem and a short extension.
    if let Some((stem, ext)) = w.rsplit_once('.')
        && !stem.is_empty()
        && (1..=5).contains(&ext.len())
        && ext.chars().all(|c| c.is_ascii_alphanumeric())
    {
        return true;
    }
    let letters: Vec<char> = w.chars().filter(|c| c.is_alphabetic()).collect();
    // An acronym.
    if letters.len() >= 3 && letters.iter().all(|c| c.is_uppercase()) {
        return true;
    }
    // camelCase or PascalCase: an upper letter after a lower one.
    w.chars()
        .zip(w.chars().skip(1))
        .any(|(a, b)| a.is_lowercase() && b.is_uppercase())
}

/// The notes a search's answer needs, besides its hits: each project among
/// the hits whose checkout is behind its upstream, and, when the query is
/// mostly exact names and the answer found nothing good (`miss`) or no hit
/// names any of them, a pointer to rg. (The reranker can score a wrong hit
/// high on a name's digits: `muxt137` against a `P137` constant.) A project
/// git can't read is left unsaid here (root list says it).
pub fn search_notes(projects: &[Project], r: &SearchResult, miss: Option<&str>) -> Vec<String> {
    let mut notes = Vec::new();
    let hits: Vec<&crate::query::Hit> = r
        .hits
        .iter()
        .chain(r.groups.iter().flatten().flat_map(|g| g.hits.iter()))
        .collect();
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
    let names = exact_names(&r.query);
    if !names.is_empty() && (miss.is_some() || !hits.iter().any(|h| names_any(h, &names))) {
        let args: Vec<String> = names
            .iter()
            .take(4)
            .map(|n| format!("-e {}", shell_word(n)))
            .collect();
        notes.push(format!(
            "Note: the query is mostly exact names ({}) and no hit names them: the index ranks meaning; rg -nF {} finds the exact text.",
            names.join(", "),
            args.join(" ")
        ));
    }
    notes
}

/// Whether a hit names any of `names` (case aside) in what it shows: its id,
/// path, title, summary, why or matched terms.
fn names_any(h: &crate::query::Hit, names: &[String]) -> bool {
    let shown = [&h.id, &h.path, &h.title, &h.summary, &h.why]
        .into_iter()
        .chain(h.matched.iter())
        .map(|s| s.to_lowercase())
        .collect::<Vec<_>>();
    names.iter().any(|n| {
        let n = n.to_lowercase();
        shown.iter().any(|s| s.contains(&n))
    })
}

/// `w` as one shell word: bare when it is plain, else single-quoted.
fn shell_word(w: &str) -> String {
    if w.chars()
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
                vec!["1285", "git.rs", "t22"],
            ),
            ("TCEL packed cells 0x86 protocol", vec!["0x86", "TCEL"]),
            (
                "t259 ModelFeed fleet-client task",
                vec!["ModelFeed", "t259"],
            ),
            (
                "test_bus_leaf_rejects_an_impostor_hub",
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
        ] {
            assert_eq!(exact_names(q), want, "{q}");
        }
    }

    fn result(query: &str, ids: &[&str]) -> SearchResult {
        let mut r = crate::remote::empty_result(query);
        r.hits = ids
            .iter()
            .map(|id| crate::query::Hit {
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
        let n = search_notes(&[], &r, None);
        assert_eq!(n.len(), 1, "{n:?}");
        assert!(n[0].contains("rg -nF -e muxt132 -e muxt137"), "{}", n[0]);
        // A hit that names one: nothing to say, unless the answer was weak.
        let r = result("muxt132 muxt137", &["g3d-termd:tests/muxt137.rs"]);
        assert!(search_notes(&[], &r, None).is_empty());
        assert_eq!(search_notes(&[], &r, Some("weak")).len(), 1);
        // A question in words: never.
        let r = result("how the wall draws its menus", &[]);
        assert!(search_notes(&[], &r, Some("no hits")).is_empty());
    }

    #[test]
    fn shell_words_quote_what_needs_it() {
        assert_eq!(shell_word("git.rs"), "git.rs");
        assert_eq!(shell_word("a b"), "'a b'");
        assert_eq!(shell_word("it's"), r"'it'\''s'");
    }
}
