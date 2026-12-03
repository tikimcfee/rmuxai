use crate::tree_test::new_test_store;
use crate::*;

fn finding(project: &str, summary: &str, dream_id: i64) -> Finding {
    Finding {
        uid: format!("h-{project}-{summary}-{dream_id}"),
        host: "h".into(),
        dream_id,
        filed_by: "someone".into(),
        project: project.into(),
        kind: "stale-doc".into(),
        summary: summary.into(),
        detail: "the doc names a retired agent".into(),
        citations: vec!["commit:abc".into()],
        ..Default::default()
    }
}

#[test]
fn a_finding_filed_by_hand_is_open_and_a_dreams_waits_for_its_commit() {
    let (s, _, _dir) = new_test_store();
    assert!(
        s.list_findings(&FindingFilter::default())
            .unwrap()
            .is_empty()
    );

    // By hand: open at once.
    let (id, new) = s
        .add_finding(&finding("/srv/app", "HANDOFF names gone agents", 0))
        .unwrap();
    assert!(new);
    let f = s.get_finding(id).unwrap().unwrap();
    assert_eq!(f.status, FINDING_OPEN);
    assert_eq!(f.citations, ["commit:abc"]);
    // The same summary about the same project: no second row.
    assert_eq!(
        s.add_finding(&finding("/srv/app", "HANDOFF names gone agents", 0))
            .unwrap(),
        (id, false)
    );
    // Another project: its own.
    let (other, new) = s
        .add_finding(&finding("/srv/tools", "HANDOFF names gone agents", 0))
        .unwrap();
    assert!(new && other != id);

    // A dream's: pending while the dream is open, then open on commit.
    let d = s.open_dream("h", &[], |id| format!("dream-{id}")).unwrap();
    let (fd, _) = s
        .add_finding(&finding("/srv/app", "work left unpushed", d.id))
        .unwrap();
    assert_eq!(s.get_finding(fd).unwrap().unwrap().status, FINDING_PENDING);
    let open = s.list_findings(&FindingFilter::default()).unwrap();
    assert_eq!(
        open.iter().map(|f| f.id).collect::<Vec<_>>(),
        [id, other],
        "pending isn't open"
    );
    s.commit_dream(d.id).unwrap();
    assert_eq!(s.get_finding(fd).unwrap().unwrap().status, FINDING_OPEN);

    // A dream that isn't open files nothing.
    let err = s
        .add_finding(&finding("/srv/app", "late", d.id))
        .unwrap_err();
    assert!(format!("{err:#}").contains(&d.id.to_string()), "{err:#}");

    // An abandoned dream's are dropped.
    let d2 = s.open_dream("h", &[], |id| format!("dream-{id}")).unwrap();
    let (fd2, _) = s
        .add_finding(&finding("/srv/app", "a guess", d2.id))
        .unwrap();
    s.abandon_dream(d2.id, "gone").unwrap();
    assert_eq!(s.get_finding(fd2).unwrap().unwrap().status, FINDING_DROPPED);

    // Filters.
    let by_project = FindingFilter {
        project: "/srv/tools".into(),
        ..Default::default()
    };
    assert_eq!(s.list_findings(&by_project).unwrap().len(), 1);
    let all = FindingFilter {
        all: true,
        ..Default::default()
    };
    assert_eq!(s.list_findings(&all).unwrap().len(), 4);
    let of_dream = FindingFilter {
        all: true,
        dream_id: d.id,
        ..Default::default()
    };
    assert_eq!(s.list_findings(&of_dream).unwrap().len(), 1);
}

#[test]
fn a_finding_is_routed_then_resolved() {
    let (s, _, _dir) = new_test_store();
    let (id, _) = s
        .add_finding(&finding("/srv/app", "stray worktree", 0))
        .unwrap();
    let (dup, _) = s
        .add_finding(&finding("/srv/app", "a stray worktree again", 0))
        .unwrap();

    s.route_finding(id, "app-lead").unwrap();
    let f = s.get_finding(id).unwrap().unwrap();
    assert_eq!(f.owner, "app-lead");
    assert!(!f.routed_at.is_zero());
    let mine = FindingFilter {
        owner: "app-lead".into(),
        ..Default::default()
    };
    assert_eq!(s.list_findings(&mine).unwrap().len(), 1);

    let err = s
        .resolve_finding(id, "done", "app-lead", "x", 0)
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("fixed, wontfix or duplicate"),
        "{err:#}"
    );
    let err = s
        .resolve_finding(dup, FINDING_DUPLICATE, "app-lead", "", dup)
        .unwrap_err();
    assert!(format!("{err:#}").contains("another finding"), "{err:#}");
    s.resolve_finding(dup, FINDING_DUPLICATE, "app-lead", "", id)
        .unwrap();
    assert_eq!(s.get_finding(dup).unwrap().unwrap().duplicate_of, id);

    s.resolve_finding(
        id,
        FINDING_FIXED,
        "app-lead",
        "removed it (git worktree prune)",
        0,
    )
    .unwrap();
    let f = s.get_finding(id).unwrap().unwrap();
    assert_eq!(
        (f.status.as_str(), f.resolved_by.as_str()),
        (FINDING_FIXED, "app-lead")
    );
    assert_eq!(f.resolution, "removed it (git worktree prune)");
    let err = s
        .resolve_finding(id, FINDING_WONTFIX, "app-lead", "", 0)
        .unwrap_err();
    assert!(format!("{err:#}").contains("is fixed, not open"), "{err:#}");
    let err = s.route_finding(id, "other").unwrap_err();
    assert!(format!("{err:#}").contains("isn't open"), "{err:#}");
    let err = s
        .resolve_finding(77, FINDING_FIXED, "x", "", 0)
        .unwrap_err();
    assert!(format!("{err:#}").contains("no finding #77"), "{err:#}");
    assert!(
        s.list_findings(&FindingFilter::default())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_duplicate_is_told_without_case_and_by_hand_only_against_open_ones() {
    let (s, _, _dir) = new_test_store();
    let (id, _) = s
        .add_finding(&finding("/srv/app", "Stray worktree", 0))
        .unwrap();
    assert_eq!(
        s.add_finding(&finding("/srv/app", "stray WORKTREE", 0))
            .unwrap(),
        (id, false)
    );
    // A pending one (its dream still open) doesn't swallow one filed by hand.
    let d = s.open_dream("h", &[], |id| format!("dream-{id}")).unwrap();
    let (p, _) = s
        .add_finding(&finding("/srv/app", "work left unpushed", d.id))
        .unwrap();
    let (h, new) = s
        .add_finding(&finding("/srv/app", "Work left unpushed", 0))
        .unwrap();
    assert!(new && h != p, "filed by hand while the dream's waits");
}
