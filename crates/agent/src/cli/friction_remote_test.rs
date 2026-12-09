use agent_bus::{FrictionEntry, FrictionRef};
use agent_store::Time;

use super::*;

fn at(s: &str) -> agent_bus::Time {
    agent_bus::Time(Time::parse_rfc3339(s).unwrap().0)
}

fn entry(id: i64, status: &str, summary: &str) -> FrictionEntry {
    FrictionEntry {
        host: "laptop-2".into(),
        id,
        uid: format!("laptop-2-{id}"),
        status: status.into(),
        kind: "bug".into(),
        summary: summary.into(),
        votes: 2,
        filed_by: "lead".into(),
        created_at: at("2026-12-01T10:00:00Z"),
        ..Default::default()
    }
}

#[test]
fn split_remote_id_reads_n_at_host() {
    assert_eq!(split_remote_id("12").unwrap(), None);
    assert_eq!(split_remote_id("#12").unwrap(), None);
    assert_eq!(split_remote_id("12@laptop-2").unwrap(), Some((12, "laptop-2")));
    assert_eq!(split_remote_id("#7@hub").unwrap(), Some((7, "hub")));
    for bad in ["x@hub", "0@hub", "12@", "@hub", "-3@hub"] {
        let err = split_remote_id(bad).unwrap_err().to_string();
        assert!(err.contains("N@HOST"), "{bad}: {err}");
    }
}

#[test]
fn remote_list_names_the_host_marks_links_and_counts_the_rest() {
    let mut a = entry(4, "open", "status reads idle at the trust prompt");
    a.links = vec![FrictionRef {
        host: "workstation".into(),
        id: 63,
        uid: String::new(),
    }];
    let b = entry(9, "accepted", "send --now times out");
    let now = Time::parse_rfc3339("2026-12-08T10:00:00Z").unwrap();
    let out = format_remote_list("laptop-2", &[a, b], 3, false, &now);
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(
        lines[0],
        "Friction on host laptop-2 (agent friction show N@laptop-2 shows one):"
    );
    assert!(lines[1].starts_with("ID"), "{out}");
    assert!(lines[2].starts_with("#4 "), "{out}");
    assert!(lines[2].contains("  7d lead "), "{out}");
    assert!(
        lines[2].ends_with("status reads idle at the trust prompt [= #63@workstation]"),
        "{out}"
    );
    assert!(lines[3].contains("accepted"), "{out}");
    assert!(lines[3].ends_with("send --now times out"), "{out}");
    assert_eq!(
        lines[4],
        "(3 more not shown: narrow it with --status, --kind or --by)"
    );
    let empty = format_remote_list("laptop-2", &[], 0, false, &now);
    assert!(empty.starts_with("No entries on host laptop-2 match"), "{empty}");
    assert_eq!(
        format_remote_list("laptop-2", &[], 0, true, &now),
        "The friction box on host laptop-2 is empty.\n"
    );
}

/// An entry from a host that doesn't send who filed it or when (older than
/// friction list) shows without that line, and a zero time is never printed.
#[test]
fn remote_show_without_filer_or_time() {
    let mut e = entry(5, "open", "old host entry");
    e.filed_by = String::new();
    e.created_at = agent_bus::Time::default();
    let out = format_remote_show(5, "laptop-2", &e);
    assert!(!out.contains("Filed by"), "{out}");
    e.filed_by = "lead".into();
    let out = format_remote_show(5, "laptop-2", &e);
    assert!(out.contains("\nFiled by lead on laptop-2\n"), "{out}");
}

#[test]
fn remote_show_prints_what_the_host_serves() {
    let mut e = entry(5, "resolved", "logs can't show one turn");
    e.resolved_by = "dev".into();
    e.resolved_at = at("2026-12-02T09:00:00Z");
    e.resolution = "logs --turn (abc1234)".into();
    e.links = vec![FrictionRef {
        host: "workstation".into(),
        id: 12,
        uid: String::new(),
    }];
    let out = format_remote_show(5, "laptop-2", &e);
    assert!(
        out.starts_with("#5@laptop-2 bug, resolved, +2: logs can't show one turn\n"),
        "{out}"
    );
    assert!(out.contains("\nFiled by lead on laptop-2, "), "{out}");
    assert!(out.contains("\nResolved by dev, "), "{out}");
    assert!(out.contains("logs --turn (abc1234)"), "{out}");
    assert!(out.contains("\nLinked there to: #12@workstation\n"), "{out}");
    assert!(
        out.ends_with("its detail, attached command and who voted stay there.)\n"),
        "{out}"
    );

    let mut dup = entry(8, "open", "original");
    dup.requested = Some(FrictionRef {
        host: "laptop-2".into(),
        id: 11,
        uid: String::new(),
    });
    let out = format_remote_show(11, "laptop-2", &dup);
    assert!(
        out.starts_with("#11@laptop-2 was closed as a duplicate of this entry:\n#8@laptop-2 "),
        "{out}"
    );
}
