//! applied.json's repo records: gone roots are forgotten at apply time, and
//! each overlay root records the practice version it was applied at.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use agent_practice::applied_manifest_path;
use agent_practice::materialize::{
    ApplyOptions, OverlayVerSource, PlanAction, execute_apply, load_applied_manifest_checked,
    plan_apply, repo_overlay_statuses,
};
use agent_practice::snapshot::{load_active, publish};
use tempfile::TempDir;

fn write(base: &Path, rel: &str, body: &str) {
    let p = base.join(rel);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, body).unwrap();
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=test"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

struct Fixture {
    tmp: TempDir,
    src: PathBuf,
    data: PathBuf,
    home: PathBuf,
}

impl Fixture {
    /// A store whose `ui-stack` place covers repo `widget-app`, published at v1,
    /// and a `widget-app` git repo with linked worktrees `wt-a` and `wt-b`.
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let src = tmp.path().join("store");
        let data = tmp.path().join("data");
        let home = tmp.path().join("home");
        fs::create_dir_all(home.join(".claude")).unwrap();
        write(
            &src,
            "practice.toml",
            "schema_version = 1\nstore_id = \"t263-store\"\n\n[places.ui-stack]\nrepos = [\"widget-app\"]\n",
        );
        Self::write_rule(&src, "v1");
        write(
            &src,
            "places/ui-stack.md",
            "---\nid: place-ui-stack\nscope: place:ui-stack\ntrigger: always\nharnesses: [claude]\npriority: 40\n---\n\n# UI Stack Overlay\n",
        );
        write(
            &src,
            "INDEX.md",
            "# Index\n- rules/10-core.md\n- places/ui-stack.md\n",
        );
        publish(&src, &data, false).unwrap();

        let repo = tmp.path().join("widget-app");
        fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q"]);
        write(&repo, "README.md", "# widget-app\n");
        git(&repo, &["add", "README.md"]);
        git(&repo, &["commit", "-q", "-m", "init"]);
        for wt in ["wt-a", "wt-b"] {
            let path = tmp.path().join(wt);
            git(
                &repo,
                &["worktree", "add", "-q", "-b", wt, path.to_str().unwrap()],
            );
        }
        Self {
            tmp,
            src,
            data,
            home,
        }
    }

    fn write_rule(src: &Path, body: &str) {
        write(
            src,
            "rules/10-core.md",
            &format!(
                "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude]\npriority: 10\n---\n\n# Core {body}\n"
            ),
        );
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.tmp.path().join(rel)
    }

    /// Options for an unfiltered apply (every detected harness; the store's
    /// rules name only claude, so only claude overlays are written).
    fn opts(&self, repo: Option<&str>) -> ApplyOptions {
        self.opts_for(repo, &[])
    }

    fn opts_for(&self, repo: Option<&str>, harnesses: &[&str]) -> ApplyOptions {
        ApplyOptions {
            host: "hub".into(),
            home: self.home.clone(),
            agent_binary: "/usr/local/bin/agent".into(),
            harnesses: harnesses.iter().map(|h| h.to_string()).collect(),
            repo_dir: repo.map(|r| self.path(r)),
            ..Default::default()
        }
    }

    fn apply(&self, repo: Option<&str>) -> agent_practice::materialize::ApplyPlan {
        let active = load_active(&self.data).unwrap().unwrap();
        execute_apply(&active, &self.data, &self.opts(repo)).unwrap()
    }

    fn apply_filtered(&self, repo: &str, harness: &str) {
        let active = load_active(&self.data).unwrap().unwrap();
        execute_apply(&active, &self.data, &self.opts_for(Some(repo), &[harness])).unwrap();
    }

    fn canonical(&self, rel: &str) -> String {
        fs::canonicalize(self.path(rel))
            .unwrap()
            .display()
            .to_string()
    }
}

#[test]
fn apply_forgets_a_repo_root_whose_directory_is_gone() {
    let f = Fixture::new();
    f.apply(Some("wt-a"));
    f.apply(Some("wt-b"));
    let (a, b) = (f.canonical("wt-a"), f.canonical("wt-b"));
    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert!(m.repo_overlays.contains_key(&a) && m.repo_overlays.contains_key(&b));

    fs::remove_dir_all(f.path("wt-b")).unwrap();
    let plan = f.apply(None);
    let forgets: Vec<&String> = plan
        .actions
        .iter()
        .filter_map(|a| match a {
            PlanAction::ForgetRepo { repo_root } => Some(repo_root),
            _ => None,
        })
        .collect();
    assert_eq!(forgets, vec![&b], "one forget, for the gone root");

    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert!(
        !m.repo_overlays.contains_key(&b),
        "gone root's overlays forgotten"
    );
    assert!(
        !m.repo_bridges.contains_key(&b),
        "gone root's bridges forgotten"
    );
    assert!(
        !m.repo_overlay_vers.contains_key(&b),
        "gone root's version forgotten"
    );
    assert!(m.repo_overlays.contains_key(&a), "live root kept");
    assert_eq!(m.repo_overlay_vers.get(&a), Some(&1));
}

#[test]
fn a_root_that_cannot_be_checked_is_kept_with_a_note() {
    let f = Fixture::new();
    f.apply(Some("wt-a"));
    // Record a root under a directory this user can't search: its existence
    // can't be checked (EACCES, not NotFound), so it must be kept.
    let locked = f.path("locked");
    let hidden_root = locked.join("inner").display().to_string();
    fs::create_dir_all(locked.join("inner")).unwrap();
    let mut m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    m.repo_overlays
        .entry(hidden_root.clone())
        .or_default()
        .insert(format!("{hidden_root}/.claude/rules/99-rmuxai-practice.md"));
    fs::write(
        applied_manifest_path(&f.data),
        serde_json::to_vec_pretty(&m).unwrap(),
    )
    .unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();

    let active = load_active(&f.data).unwrap().unwrap();
    let plan = plan_apply(&active, &f.data, &f.opts(None));
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
    let plan = plan.unwrap();
    assert!(
        !plan
            .actions
            .iter()
            .any(|a| matches!(a, PlanAction::ForgetRepo { .. })),
        "an unreadable root is not gone: {:?}",
        plan.actions
    );
    assert!(
        plan.notes
            .iter()
            .any(|n| n.contains(&hidden_root) && n.contains("couldn't check")),
        "a note says why it was kept: {:?}",
        plan.notes
    );
}

#[test]
fn plan_only_does_not_write_applied_json() {
    let f = Fixture::new();
    f.apply(Some("wt-a"));
    fs::remove_dir_all(f.path("wt-a")).unwrap();
    let before = fs::read(applied_manifest_path(&f.data)).unwrap();
    let active = load_active(&f.data).unwrap().unwrap();
    let plan = plan_apply(&active, &f.data, &f.opts(None)).unwrap();
    assert!(
        plan.actions
            .iter()
            .any(|a| matches!(a, PlanAction::ForgetRepo { .. }))
    );
    assert!(plan.mutation_count() > 0, "a forget counts as a change");
    assert_eq!(fs::read(applied_manifest_path(&f.data)).unwrap(), before);
}

#[test]
fn status_shows_an_overlay_left_at_an_older_version_as_stale() {
    let f = Fixture::new();
    f.apply(None);
    f.apply(Some("wt-a"));
    let a = f.canonical("wt-a");
    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert_eq!(
        m.repo_overlay_vers.get(&a),
        Some(&1),
        "apply --repo records v1"
    );

    // v2 published and applied globally only: wt-a's overlay stays at v1.
    Fixture::write_rule(&f.src, "v2");
    publish(&f.src, &f.data, false).unwrap();
    f.apply(None);
    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert_eq!(m.practice_ver, 2);
    let st = repo_overlay_statuses(&m, 2);
    let wt = st.iter().find(|s| s.root == a).expect("wt-a listed");
    assert_eq!(
        (wt.practice_ver, wt.ver_source, wt.stale, wt.missing),
        (1, OverlayVerSource::Applied, true, false)
    );

    // Re-applying the repo brings it to v2.
    f.apply(Some("wt-a"));
    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert_eq!(m.repo_overlay_vers.get(&a), Some(&2));
    assert!(!repo_overlay_statuses(&m, 2)[0].stale);
}

#[test]
fn applied_json_without_versions_loads_and_status_reads_the_header() {
    let f = Fixture::new();
    f.apply(Some("wt-a"));
    let a = f.canonical("wt-a");
    // An applied.json written before repo_overlay_vers existed.
    let path = applied_manifest_path(&f.data);
    let mut raw: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(
        raw.as_object_mut()
            .unwrap()
            .remove("repo_overlay_vers")
            .is_some()
    );
    fs::write(&path, serde_json::to_vec_pretty(&raw).unwrap()).unwrap();

    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert!(m.repo_overlay_vers.is_empty());
    let st = repo_overlay_statuses(&m, 3);
    let wt = st.iter().find(|s| s.root == a).expect("wt-a listed");
    assert_eq!(
        (wt.practice_ver, wt.ver_source, wt.stale),
        (1, OverlayVerSource::Header, true)
    );

    fs::remove_dir_all(f.path("wt-a")).unwrap();
    let st = repo_overlay_statuses(&m, 3);
    assert!(st[0].missing, "a gone root shows as missing");
    assert_eq!(st[0].ver_source, OverlayVerSource::Unknown);
    assert!(!st[0].stale, "a gone root is gone, not also stale");
}

#[test]
fn a_harness_filtered_repo_apply_keeps_the_recorded_version() {
    let f = Fixture::new();
    f.apply(None);
    f.apply(Some("wt-a"));
    let a = f.canonical("wt-a");
    Fixture::write_rule(&f.src, "v2");
    publish(&f.src, &f.data, false).unwrap();
    f.apply(None);

    // Only claude's overlays are rewritten; others (had there been any) stay
    // at v1, so the root must not claim v2.
    f.apply_filtered("wt-a", "claude");
    let m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    assert_eq!(
        m.repo_overlay_vers.get(&a),
        Some(&1),
        "a --harness filtered apply leaves the root's version as it was"
    );
    assert!(repo_overlay_statuses(&m, 2)[0].stale);
}

#[test]
fn a_root_whose_parent_is_missing_too_is_kept_with_a_note() {
    let f = Fixture::new();
    f.apply(Some("wt-a"));
    // A root on a volume that isn't mounted: its parent is missing as well.
    let unmounted_root = f.path("not-mounted/vol/repo").display().to_string();
    let mut m = load_applied_manifest_checked(&f.data).unwrap().unwrap();
    m.repo_overlays
        .entry(unmounted_root.clone())
        .or_default()
        .insert(format!(
            "{unmounted_root}/.claude/rules/99-rmuxai-practice.md"
        ));
    fs::write(
        applied_manifest_path(&f.data),
        serde_json::to_vec_pretty(&m).unwrap(),
    )
    .unwrap();

    let active = load_active(&f.data).unwrap().unwrap();
    let plan = plan_apply(&active, &f.data, &f.opts(None)).unwrap();
    assert!(
        !plan
            .actions
            .iter()
            .any(|a| matches!(a, PlanAction::ForgetRepo { .. })),
        "a root whose parent is missing is not forgotten: {:?}",
        plan.actions
    );
    assert!(
        plan.notes
            .iter()
            .any(|n| n.contains(&unmounted_root) && n.contains("unmounted volume")),
        "{:?}",
        plan.notes
    );

    // Status says the same: gone, but kept because its parent is gone too;
    // a gone root whose parent exists is the one apply forgets.
    let a = f.canonical("wt-a");
    fs::remove_dir_all(f.path("wt-a")).unwrap();
    let st = repo_overlay_statuses(&m, 1);
    let kept = st.iter().find(|s| s.root == unmounted_root).unwrap();
    assert!(kept.missing && kept.parent_missing, "{kept:?}");
    let gone = st.iter().find(|s| s.root == a).unwrap();
    assert!(gone.missing && !gone.parent_missing, "{gone:?}");
}
