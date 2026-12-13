use crate::tree_test::new_test_store;
use crate::*;

/// A peer renamed old -> new: agents it spawned here follow it; other hosts'
/// references stay.
#[test]
fn rename_host() {
    let (s, _, _dir) = new_test_store();
    let now = Time::date_utc(2026, 11, 8, 10, 0, 0, 0);

    for (name, parent) in [
        ("h1", "lead@Old-Mac"),
        ("h2", "lead@old-macro"), // another host
        ("h3", "h1"),             // local parent
    ] {
        s.create_agent(&Agent {
            name: name.into(),
            session_name: format!("agent-{name}"),
            backend: "claude".into(),
            spawned_by: parent.into(),
            created_at: now,
            ..Default::default()
        })
        .unwrap();
    }

    let n = s.rename_host("OLD-MAC", "new-mac").unwrap();
    assert_eq!(n.agents, 1, "renamed = {n:?}, want 1 agent");
    for (name, parent) in [
        ("h1", "lead@new-mac"),
        ("h2", "lead@old-macro"),
        ("h3", "h1"),
    ] {
        let a = s.get_agent(name).unwrap().unwrap();
        assert_eq!(a.spawned_by, parent, "{name} spawned_by");
    }
    let tree = s.read_tree(false).unwrap();
    let r = tree.runs.get("h1");
    assert!(
        r.is_some_and(|r| r.parent == "lead@new-mac"),
        "h1's run = {r:?}, want parent lead@new-mac"
    );
}
