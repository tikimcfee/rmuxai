//! What `agent dream commit` checks of the memory a dream changed
//! (docs/DREAMING.md, "Evidence rules"): every session, friction entry or
//! commit a changed memory file cites must be one the file already cited
//! when the dream opened, or one the store knows, an item of this dream or
//! one a committed dream reviewed. The three-session rule
//! for a preference stays in the brief: a preference can't be told from a
//! fact mechanically.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;

use crate::gather::{KIND_COMMIT, KIND_DREAM, KIND_FRICTION, KIND_SESSION};
use crate::memory;

/// The session harnesses a citation can name (`claude:<session-id>`).
pub const SESSION_KINDS: &[&str] = &["claude", "agy", "kimi"];

/// The kind of a citation naming a person (`person:<name>`): a fact that
/// person set themselves, not one a dream inferred. A dream may keep such a
/// citation where a file already has it, and may never add one.
pub const KIND_PERSON: &str = "person";

/// A citation in a changed memory file that names nothing the store knows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Uncited {
    pub file: String,
    pub citation: String,
}

impl std::fmt::Display for Uncited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: cites {}, which is no item of this dream and no reviewed one",
            self.file, self.citation
        )
    }
}

/// What a citation must resolve to: a dream item's kind, and its key (for
/// a commit, the hash or its start, matched against `repo@hash` keys).
/// None for a kind no item has (a doc, say): it isn't checked.
pub fn citation_item(citation: &str) -> Option<(&'static str, String)> {
    let (kind, id) = citation.split_once(':')?;
    if SESSION_KINDS.contains(&kind) {
        return Some((KIND_SESSION, citation.to_string()));
    }
    match kind {
        "friction" => Some((KIND_FRICTION, id.to_string())),
        "commit" => Some((KIND_COMMIT, id.to_string())),
        // A committed dream (the global dream cites the project dreams it
        // learned from).
        "dream" => Some((KIND_DREAM, id.to_string())),
        "person" => Some((KIND_PERSON, id.to_string())),
        _ => None,
    }
}

/// The citations the memory file at `path` carries, in any source bracket,
/// parsed or not (memory::cited_anywhere); none if it is missing.
pub fn file_citations(path: &Path) -> BTreeSet<String> {
    let Ok(content) = fs::read_to_string(path) else {
        return Default::default();
    };
    memory::cited_anywhere(&content)
}

/// Whether citation c, in a memory file a dream changes, names nothing the
/// dream may cite. A citation the file already had (`had`) stands, reviewed
/// or not: the dream keeps what it inherited unchanged, as `memory put`
/// makes it (friction #75). A new one must be something `known(kind, key)`
/// resolves, and a new person's citation never is: a dream never adds one.
/// A kind no item has (a doc, say) isn't checked.
pub fn is_unknown(c: &str, had: &BTreeSet<String>, known: &dyn Fn(&str, &str) -> bool) -> bool {
    if had.contains(c) {
        return false;
    }
    match citation_item(c) {
        Some((KIND_PERSON, _)) => true,
        Some((kind, key)) => !known(kind, &key),
        None => false,
    }
}

/// Whether a commit citation (a hash, or its first 7 or more characters)
/// names the commit item key `repo@hash`.
pub fn commit_matches(cited: &str, key: &str) -> bool {
    let Some((_, hash)) = key.rsplit_once('@') else {
        return false;
    };
    cited.len() >= 7 && hash.starts_with(cited)
}

/// The top-level `.md` files of dir that differ from the snapshot taken when
/// the dream opened (`snapshot_dir/files/`), or that it didn't have.
pub fn changed_files(dir: &Path, snapshot_dir: &Path) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for e in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let e = e?;
        let name = e.file_name().to_string_lossy().into_owned();
        if !e.file_type()?.is_file() || memory::check_file_name(&name).is_err() {
            continue;
        }
        let now = fs::read(e.path()).with_context(|| format!("reading {name}"))?;
        let before = fs::read(snapshot_dir.join("files").join(&name)).ok();
        if before.as_deref() != Some(now.as_slice()) {
            out.push(name);
        }
    }
    out.sort();
    Ok(out)
}

/// The citations in dir's changed files that the file didn't have when the
/// dream opened and `known` doesn't resolve (`is_unknown`). `known(kind,
/// key)` says whether the store knows the item.
pub fn unknown_citations(
    dir: &Path,
    snapshot_dir: &Path,
    known: &dyn Fn(&str, &str) -> bool,
) -> Result<Vec<Uncited>> {
    let mut out = Vec::new();
    for name in changed_files(dir, snapshot_dir)? {
        let content =
            fs::read_to_string(dir.join(&name)).with_context(|| format!("reading {name}"))?;
        let had = file_citations(&snapshot_dir.join("files").join(&name));
        // Every citation in it, as cited_anywhere reads them: one in a line
        // that doesn't parse (put doesn't parse the index's) is checked too.
        for c in memory::cited_anywhere(&content) {
            if is_unknown(&c, &had, known) {
                out.push(Uncited {
                    file: name.clone(),
                    citation: c,
                });
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FACT: &str = "---\nname: a\ndescription: d\nmetadata:\n  type: feedback\n---\nRun tests first.\n[source: claude:s1, friction:h-1, commit:abcdef12, doc:README; added: 2026-11-01]\n";

    #[test]
    fn citation_items() {
        assert_eq!(
            citation_item("claude:s1"),
            Some(("session", "claude:s1".into()))
        );
        assert_eq!(
            citation_item("friction:h-1"),
            Some(("friction", "h-1".into()))
        );
        assert_eq!(citation_item("commit:abc"), Some(("commit", "abc".into())));
        assert_eq!(citation_item("dream:7"), Some(("dream", "7".into())));
        assert_eq!(citation_item("doc:README"), None);
        assert_eq!(citation_item("person:sam"), Some(("person", "sam".into())));
        assert!(commit_matches("abcdef1", "/srv/app@abcdef1234"));
        assert!(!commit_matches("abc", "/srv/app@abcdef1234"), "too short");
        assert!(!commit_matches("abcdef9", "/srv/app@abcdef1234"));
    }

    #[test]
    fn a_person_citation_is_kept_never_added() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("memory");
        let snap = tmp.path().join("snap");
        fs::create_dir_all(&dir).unwrap();
        let person = "---\nname: a\ndescription: d\nmetadata:\n  type: feedback\n---\nA rule.\n[source: person:sam; added: 2026-11-22]\n";
        fs::write(dir.join("a.md"), person).unwrap();
        fs::write(dir.join("b.md"), FACT).unwrap();
        memory::take_snapshot(&dir, &snap).unwrap();
        let known = |_: &str, _: &str| true;

        // a.md keeps its person citation while the dream changes the fact's words.
        fs::write(
            dir.join("a.md"),
            person.replace("A rule.", "A rule, reworded."),
        )
        .unwrap();
        assert!(unknown_citations(&dir, &snap, &known).unwrap().is_empty());

        // b.md gains one: refused, whatever else is known.
        fs::write(
            dir.join("b.md"),
            FACT.replace("claude:s1", "claude:s1, person:sam"),
        )
        .unwrap();
        let got = unknown_citations(&dir, &snap, &known).unwrap();
        assert_eq!(
            got,
            [Uncited {
                file: "b.md".into(),
                citation: "person:sam".into()
            }]
        );
    }

    #[test]
    fn an_inherited_citation_is_kept_unreviewed_a_new_one_is_checked() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("memory");
        let snap = tmp.path().join("snap");
        fs::create_dir_all(&dir).unwrap();
        // Nothing here is known: a person or a lead wrote these, no dream
        // reviewed their sources (friction #75).
        let old = FACT.replace("claude:s1", "claude:live");
        fs::write(dir.join("a.md"), &old).unwrap();
        fs::write(dir.join("b.md"), FACT).unwrap();
        memory::take_snapshot(&dir, &snap).unwrap();
        let known = |kind: &str, key: &str| kind == "dream" && key == "3";

        // a.md reworded, a known dream added: every inherited one stands.
        fs::write(
            dir.join("a.md"),
            old.replace("Run tests first.", "Run the tests first.")
                .replace("claude:live", "claude:live, dream:3"),
        )
        .unwrap();
        assert!(unknown_citations(&dir, &snap, &known).unwrap().is_empty());

        // An unknown one added to a.md is refused; so is a.md's own
        // inherited citation carried into b.md, which never had it.
        fs::write(
            dir.join("a.md"),
            old.replace("claude:live", "claude:live, claude:other"),
        )
        .unwrap();
        fs::write(
            dir.join("b.md"),
            FACT.replace("claude:s1", "claude:s1, claude:live"),
        )
        .unwrap();
        let got: Vec<String> = unknown_citations(&dir, &snap, &known)
            .unwrap()
            .iter()
            .map(|u| u.to_string())
            .collect();
        assert_eq!(
            got,
            [
                "a.md: cites claude:other, which is no item of this dream and no reviewed one",
                "b.md: cites claude:live, which is no item of this dream and no reviewed one",
            ]
        );
    }

    #[test]
    fn a_line_that_doesnt_parse_neither_hides_nor_loses_a_citation() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("memory");
        let snap = tmp.path().join("snap");
        fs::create_dir_all(&dir).unwrap();
        // A good line beside one that doesn't parse, and a line with a
        // second date: each one's citations are the file's own.
        let old = "---\nname: a\ndescription: d\nmetadata:\n  type: feedback\n---\nA rule.\n[source: claude:lead-live; added: 2026-11-01]\n[source: claude:s1 (a note); added: 2026-11-02]\n[source: person:sam, commit:5275632; added: 2026-11-22; changed: 2026-11-24]\n";
        fs::write(dir.join("a.md"), old).unwrap();
        fs::write(dir.join(memory::INDEX), "# Memory Index\n").unwrap();
        memory::take_snapshot(&dir, &snap).unwrap();
        let known = |_: &str, _: &str| false;

        // Repaired and split as the hint says: every citation is inherited.
        fs::write(
            dir.join("a.md"),
            old.replace(" (a note)", "").replace(
                "; changed: 2026-11-24]",
                "]\n[source: person:sam, commit:5275632; added: 2026-11-24]",
            ),
        )
        .unwrap();
        assert!(unknown_citations(&dir, &snap, &known).unwrap().is_empty());

        // An index line beside a source line that doesn't parse: what it
        // cites is still checked.
        fs::write(
            dir.join(memory::INDEX),
            "# Memory Index\n\n- [A](a.md) — a rule\n[source: person:sam, claude:unreviewed; added: 2026-11-30]\n[source: bad; added: 2026-11-30]\n",
        )
        .unwrap();
        let got: Vec<String> = unknown_citations(&dir, &snap, &known)
            .unwrap()
            .into_iter()
            .map(|u| u.citation)
            .collect();
        assert_eq!(got, ["claude:unreviewed", "person:sam"]);
    }

    #[test]
    fn only_changed_files_are_checked() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("memory");
        let snap = tmp.path().join("snap");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("old.md"), FACT.replace("claude:s1", "claude:gone")).unwrap();
        memory::take_snapshot(&dir, &snap).unwrap();
        fs::write(dir.join("new.md"), FACT).unwrap();
        assert_eq!(changed_files(&dir, &snap).unwrap(), ["new.md"]);

        let known = |kind: &str, key: &str| match kind {
            "session" => key == "claude:s1",
            "friction" => key == "h-1",
            "commit" => commit_matches(key, "/srv/app@abcdef1234"),
            _ => false,
        };
        assert!(unknown_citations(&dir, &snap, &known).unwrap().is_empty());

        fs::write(
            dir.join("new.md"),
            FACT.replace("friction:h-1", "friction:h-9"),
        )
        .unwrap();
        let got = unknown_citations(&dir, &snap, &known).unwrap();
        assert_eq!(
            got,
            [Uncited {
                file: "new.md".into(),
                citation: "friction:h-9".into()
            }]
        );
        assert_eq!(
            got[0].to_string(),
            "new.md: cites friction:h-9, which is no item of this dream and no reviewed one"
        );
    }
}
