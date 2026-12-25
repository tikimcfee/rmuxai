//! `[budgets.repo_agents_md]`: a per-repo AGENTS.md cap that `check_repo`
//! honours and reports.

use std::fs;
use std::path::Path;
use std::process::Command;

use agent_practice::store::{IssueSeverity, PracticeManifest, PracticeStore, check_repo};
use serde::Deserialize;
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) {
    let st = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=test"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        st.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&st.stderr)
    );
}

/// A git repo at `<tmp>/upstream-checkout` whose origin names it `makepad`,
/// with an AGENTS.md of `agents_md_bytes` bytes and a CLAUDE.md bridge.
fn seed_repo(tmp: &Path, agents_md_bytes: usize) -> std::path::PathBuf {
    let repo = tmp.join("upstream-checkout");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    git(
        &repo,
        &[
            "remote",
            "add",
            "origin",
            "https://example.invalid/acme/makepad.git",
        ],
    );
    fs::write(repo.join("AGENTS.md"), "x".repeat(agents_md_bytes)).unwrap();
    fs::write(repo.join("CLAUDE.md"), "@AGENTS.md\n").unwrap();
    repo
}

fn manifest(budgets_extra: &str) -> PracticeManifest {
    toml::from_str(&format!(
        r#"schema_version = 1
store_id = "test-fleet"

[budgets]
max_repo_agents_md_bytes = 20000
{budgets_extra}
"#
    ))
    .unwrap()
}

const OVERRIDE_50K: &str = r#"[budgets.repo_agents_md]
makepad = { max_bytes = 50000, reason = "upstream-owned AGENTS.md" }"#;

#[test]
fn override_lets_an_upstream_agents_md_pass_and_says_so() {
    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 30_000);
    let found = check_repo(&repo, &manifest(OVERRIDE_50K));
    assert!(
        !found
            .issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Error),
        "override must let a 30000 B AGENTS.md pass: {:?}",
        found.issues
    );
    assert_eq!(found.notes.len(), 1, "one note for the override: {found:?}");
    let note = &found.notes[0].message;
    assert!(
        note.contains("30000 B")
            && note.contains("default 20000 B")
            && note.contains("50000 B")
            && note.contains("[budgets.repo_agents_md] makepad")
            && note.contains("(upstream-owned AGENTS.md)"),
        "note names the sizes, the table and the reason: {note}"
    );
}

#[test]
fn override_matches_a_linked_worktree_by_its_origin() {
    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 30_000);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "seed"]);
    let wt = tmp.path().join("some-lane-wt");
    git(&repo, &["worktree", "add", "-q", wt.to_str().unwrap()]);
    let found = check_repo(&wt, &manifest(OVERRIDE_50K));
    assert!(
        found
            .issues
            .iter()
            .all(|i| i.severity != IssueSeverity::Error),
        "worktree of makepad gets its override: {:?}",
        found.issues
    );
    assert_eq!(found.notes.len(), 1, "{found:?}");
}

#[test]
fn file_over_the_override_is_an_error_naming_the_override() {
    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 30_000);
    let found = check_repo(
        &repo,
        &manifest("[budgets.repo_agents_md]\nmakepad = { max_bytes = 25000 }"),
    );
    let err = found
        .issues
        .iter()
        .find(|i| i.severity == IssueSeverity::Error)
        .expect("30000 B over a 25000 B override is an error");
    assert!(
        err.message
            .contains("25000 B allowed by practice.toml [budgets.repo_agents_md] makepad"),
        "{}",
        err.message
    );
    assert!(found.notes.is_empty());
}

#[test]
fn no_override_keeps_the_default_cap() {
    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 30_000);
    let found = check_repo(
        &repo,
        &manifest("[budgets.repo_agents_md]\nother-repo = { max_bytes = 50000 }"),
    );
    let err = found
        .issues
        .iter()
        .find(|i| i.severity == IssueSeverity::Error)
        .expect("no matching override: the default cap applies");
    assert!(err.message.contains("exceeding 20000 B"), "{}", err.message);
    assert!(found.notes.is_empty());
}

#[test]
fn file_under_the_default_gets_no_note() {
    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 1_000);
    let found = check_repo(&repo, &manifest(OVERRIDE_50K));
    assert!(found.issues.is_empty(), "{:?}", found.issues);
    assert!(found.notes.is_empty(), "{:?}", found.notes);
}

/// An older `agent` reads `[budgets]` with today's struct, which has no
/// `repo_agents_md`; it must still load a store carrying the new table.
#[test]
fn older_budgets_struct_still_parses_a_store_with_overrides() {
    #[allow(dead_code)]
    #[derive(Deserialize)]
    struct OldBudgets {
        #[serde(default)]
        max_always_on_bytes: usize,
        #[serde(default)]
        max_repo_agents_md_bytes: usize,
        #[serde(default)]
        max_start_here_bytes: usize,
    }
    #[allow(dead_code)]
    #[derive(Deserialize)]
    struct OldManifest {
        schema_version: u32,
        store_id: String,
        #[serde(default)]
        budgets: Option<OldBudgets>,
    }
    let text = format!(
        "schema_version = 1\nstore_id = \"s\"\n\n[budgets]\nmax_repo_agents_md_bytes = 20000\n{OVERRIDE_50K}\n"
    );
    let old: OldManifest = toml::from_str(&text).expect("old struct ignores the new table");
    assert_eq!(old.budgets.unwrap().max_repo_agents_md_bytes, 20000);
}

#[test]
fn validate_flags_invalid_repo_name_and_zero_cap() {
    let tmp = TempDir::new().unwrap();
    let src = tmp.path().join("store");
    fs::create_dir_all(&src).unwrap();
    fs::write(
        src.join("practice.toml"),
        "schema_version = 1\nstore_id = \"s\"\n\n[budgets.repo_agents_md]\n\"bad/repo\" = { max_bytes = 0 }\n",
    )
    .unwrap();
    let store = PracticeStore::load(&src).unwrap();
    let issues = store.validate();
    assert!(
        issues.iter().any(|i| i.severity == IssueSeverity::Error
            && i.message.contains("bad/repo: max_bytes must be above 0")),
        "{issues:?}"
    );
    assert!(
        issues.iter().any(|i| i.severity == IssueSeverity::Error
            && i.message.contains("expected safe repository identifier")),
        "{issues:?}"
    );
}

#[test]
fn enforces_max_start_here_bytes_and_claude_md_bridge_and_round_trips_report() {
    use agent_practice::store::{
        DocsClaimCategory, DocsClaimFinding, DocsClaimsReport, PracticeCheckReport,
        check_repo_with_start_here, check_start_here_file, claude_md_bridges_agents,
    };

    assert!(!claude_md_bridges_agents("Do not use @AGENTS.md here.\n"));
    assert!(!claude_md_bridges_agents("See `@AGENTS.md` for details.\n"));
    assert!(claude_md_bridges_agents("@AGENTS.md\n"));
    assert!(claude_md_bridges_agents("# Title\n  @AGENTS.md  \n"));

    let tmp = TempDir::new().unwrap();
    let repo = seed_repo(tmp.path(), 500);
    // Replace CLAUDE.md with prose mentioning `@AGENTS.md` without a real directive line.
    fs::write(
        repo.join("CLAUDE.md"),
        "# Divergent Claude instructions\nDo not use @AGENTS.md here.\n",
    )
    .unwrap();

    let start_here = tmp.path().join("start_here.md");
    fs::write(&start_here, "a".repeat(5_000)).unwrap();

    let m = manifest("max_start_here_bytes = 4500");
    let found = check_repo_with_start_here(&repo, &m, Some(&start_here));
    assert!(
        found
            .issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Warning
                && i.message
                    .contains("does not include an `@AGENTS.md` bridge")),
        "missing @AGENTS.md bridge must warn: {:?}",
        found.issues
    );
    assert!(
        found
            .issues
            .iter()
            .any(|i| i.severity == IssueSeverity::Error
                && i.message.contains("max_start_here_bytes (4500 B)")),
        "oversized start_here.md must error: {:?}",
        found.issues
    );

    // Under budget passes cleanly.
    fs::write(&start_here, "a".repeat(4_500)).unwrap();
    assert!(check_start_here_file(&start_here, 4_500).is_none());

    // Store validation rejects max_start_here_bytes = 0.
    let store_dir = tmp.path().join("zero-sh-store");
    fs::create_dir_all(&store_dir).unwrap();
    fs::write(
        store_dir.join("practice.toml"),
        "schema_version = 1\nstore_id = \"s\"\n\n[budgets]\nmax_start_here_bytes = 0\n",
    )
    .unwrap();
    let store = PracticeStore::load(&store_dir).unwrap();
    assert!(
        store
            .validate()
            .iter()
            .any(|i| i.severity == IssueSeverity::Error
                && i.message.contains("max_start_here_bytes must be above 0")),
    );

    // Typed PracticeCheckReport round-trips Serialize + Deserialize.
    let rep = PracticeCheckReport {
        store_root: "/srv/practice".into(),
        errors: 1,
        warnings: 1,
        repos_checked: vec!["/srv/repo-a".into()],
        issues: found.issues,
        notes: found.notes,
        docs_claims: Some(DocsClaimsReport {
            total: 1,
            findings: vec![DocsClaimFinding {
                category: DocsClaimCategory::Path,
                path: "/srv/repo-a/AGENTS.md".into(),
                line: 3,
                message: "stale doc ref: missing path".into(),
            }],
            notes: Vec::new(),
        }),
    };
    let raw = serde_json::to_string(&rep).unwrap();
    assert_eq!(
        serde_json::from_str::<PracticeCheckReport>(&raw).unwrap(),
        rep
    );
}
