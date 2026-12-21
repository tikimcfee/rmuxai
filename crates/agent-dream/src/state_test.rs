use jiff::civil::date;
use jiff::tz::Offset;

use super::*;

fn clean_repo(dir: &str) -> RepoState {
    RepoState {
        dir: dir.into(),
        branch: "main".into(),
        head: "abc1234".into(),
        worktrees: vec![WorktreeState {
            path: dir.into(),
            branch: "main".into(),
            exists: true,
            prunable: false,
            main: true,
        }],
        ..Default::default()
    }
}

#[test]
fn empty_state_renders_section_header_and_none() {
    let out = format(&CurrentState::default());
    assert!(out.starts_with("\n## current state\n\n"), "{out}");
    assert!(out.contains("### repos\n\n- none\n"), "{out}");
    assert!(out.contains("### scratch (/var/tmp)\n\n- none\n"), "{out}");
    assert!(out.contains("### installed\n\n- none\n"), "{out}");
    assert!(out.contains("### units\n\n- none\n"), "{out}");
    assert!(!out.contains("### notes"), "{out}");
}

#[test]
fn clean_repos_collapse_and_actionable_order_leads_with_dirty_unpushed_stray() {
    let mut dirty = clean_repo("/home/user/dev/z-dirty");
    dirty.dirty = vec![" M src/lib.rs".into()];
    dirty.dirty_total = 1;
    dirty.untracked = vec!["tmp.txt".into()];
    dirty.untracked_count = 1;
    dirty.last_fetch = Some(
        Offset::UTC
            .to_timestamp(date(2026, 12, 1).at(14, 0, 0, 0))
            .unwrap(),
    );

    let mut unpushed = clean_repo("/home/user/dev/a-unpushed");
    unpushed.branches = vec![
        BranchState {
            name: "feat-remote".into(),
            upstream: Some("origin/feat-remote".into()),
            ahead: 2,
            behind: 1,
            no_remote: false,
            age_secs: Some(3600),
        },
        BranchState {
            name: "local-only".into(),
            upstream: None,
            ahead: 3,
            behind: 0,
            no_remote: true,
            age_secs: Some(90_000),
        },
    ];

    let mut stray = clean_repo("/home/user/dev/m-stray");
    stray.worktrees.push(WorktreeState {
        path: "/var/tmp/m-stray-wt".into(),
        branch: "wip".into(),
        exists: false,
        prunable: true,
        main: false,
    });

    let mut stashed = clean_repo("/home/user/dev/b-stashed");
    stashed.stashes = vec![Stash {
        name: "stash@{0}".into(),
        age_secs: Some(120),
        subject: "WIP on main: notes".into(),
    }];

    let s = CurrentState {
        repos: vec![
            clean_repo("/home/user/dev/clean-b"),
            stashed,
            stray,
            unpushed,
            clean_repo("/home/user/dev/clean-a"),
            dirty,
        ],
        ..Default::default()
    };

    let out = format(&s);
    let i_dirty = out.find("/home/user/dev/z-dirty").unwrap();
    let i_unpushed = out.find("/home/user/dev/a-unpushed").unwrap();
    let i_stray = out.find("/home/user/dev/m-stray").unwrap();
    let i_stashed = out.find("/home/user/dev/b-stashed").unwrap();
    let i_clean = out.find("- Clean repos (2):").unwrap();
    assert!(
        i_dirty < i_unpushed && i_unpushed < i_stray && i_stray < i_stashed && i_stashed < i_clean,
        "wrong repo ordering:\n{out}"
    );
    assert!(
        out.contains("- Clean repos (2): `/home/user/dev/clean-a`, `/home/user/dev/clean-b`\n"),
        "{out}"
    );
    // Read commands are present for each signal kind.
    assert!(
        out.contains("git -C /home/user/dev/z-dirty status -sb"),
        "{out}"
    );
    assert!(
        out.contains("git -C /home/user/dev/z-dirty status -u"),
        "{out}"
    );
    assert!(
        out.contains("git -C /home/user/dev/a-unpushed log local-only --not --remotes --oneline"),
        "{out}"
    );
    assert!(
        out.contains(
            "git -C /home/user/dev/a-unpushed log origin/feat-remote..feat-remote --oneline"
        ),
        "{out}"
    );
    assert!(
        out.contains("git -C /home/user/dev/m-stray worktree list"),
        "{out}"
    );
    assert!(
        out.contains("git -C /home/user/dev/b-stashed stash list"),
        "{out}"
    );
    // Within unpushed, no-remote branch precedes upstream-tracked branch.
    let i_local = out.find("unpushed branch `local-only`").unwrap();
    let i_remote = out.find("unpushed branch `feat-remote`").unwrap();
    assert!(i_local < i_remote, "{out}");
}

#[test]
fn scratch_installed_and_units_order_actionable_first() {
    let s = CurrentState {
        scratch: vec![
            ScratchEntry {
                path: "/var/tmp/small-cache".into(),
                size_bytes: Some(2048),
                age_secs: Some(300),
                ..Default::default()
            },
            ScratchEntry {
                path: "/var/tmp/app-target".into(),
                size_bytes: Some(5 * 1024 * 1024 * 1024),
                age_secs: Some(86_400 * 3),
                project: Some("/home/user/dev/app".into()),
                ..Default::default()
            },
            ScratchEntry {
                path: "/var/tmp/app-wt-stray".into(),
                size_bytes: None,
                age_secs: Some(86_400 * 5),
                project: Some("/home/user/dev/app".into()),
                agent: Some("helper-1".into()),
                worktree_repo: Some("/home/user/dev/app".into()),
                stray_worktree: true,
            },
        ],
        installed: vec![
            Installed {
                path: "/home/user/.local/bin/fresh".into(),
                version_line: "fresh 0.2.0 abc1234".into(),
                commit: Some("abc1234".into()),
                repo: Some("/home/user/dev/app".into()),
                default_branch: Some("main".into()),
                default_head: Some("abc1234".into()),
                behind: Some(0),
                ahead: Some(0),
                dirty: false,
            },
            Installed {
                path: "/home/user/.local/bin/agent".into(),
                version_line: "agent 0.2.0 1111111".into(),
                commit: Some("1111111".into()),
                repo: Some("/home/user/dev/app".into()),
                default_branch: Some("main".into()),
                default_head: Some("abc1234".into()),
                behind: Some(4),
                ahead: Some(0),
                dirty: false,
            },
        ],
        units: Units {
            failed: vec!["broken.service".into()],
            enabled: vec!["rmuxai-bus.service".into()],
        },
        notes: vec!["scratch: 1 entry timed out in du".into()],
        ..Default::default()
    };

    let out = format(&s);
    // Stray scratch comes before large normal target, which comes before small cache.
    let i_stray = out.find("/var/tmp/app-wt-stray").unwrap();
    let i_big = out.find("/var/tmp/app-target").unwrap();
    let i_small = out.find("/var/tmp/small-cache").unwrap();
    assert!(i_stray < i_big && i_big < i_small, "{out}");
    assert!(out.contains("size timed out"), "{out}");
    assert!(
        out.contains("stray worktree of `/home/user/dev/app`"),
        "{out}"
    );
    assert!(out.contains("5.0 GB"), "{out}");

    // Behind binary precedes up-to-date binary.
    let i_behind = out.find("/home/user/.local/bin/agent").unwrap();
    let i_fresh = out.find("/home/user/.local/bin/fresh").unwrap();
    assert!(i_behind < i_fresh, "{out}");
    assert!(out.contains("4 behind `main` (`abc1234`)"), "{out}");

    // Failed units precede enabled units.
    let i_failed = out.find("- failed (1): `broken.service`").unwrap();
    let i_enabled = out.find("- enabled (1): `rmuxai-bus.service`").unwrap();
    assert!(i_failed < i_enabled, "{out}");
    assert!(
        out.contains("— `agent dream read /var/tmp/app-target`"),
        "scratch entries should name agent dream read:\n{out}"
    );
    assert!(
        out.contains("— `agent dream state`"),
        "units and up-to-date installs should name agent dream state:\n{out}"
    );
    assert!(
        !out.contains("ls -la") && !out.contains("systemctl"),
        "state.rs should not emit commands a dream cannot run:\n{out}"
    );
    assert!(
        out.contains("### notes\n\n- scratch: 1 entry timed out in du\n"),
        "{out}"
    );
}

#[test]
fn lists_are_capped_and_report_remaining_counts() {
    let mut big = clean_repo("/home/user/dev/big");
    big.dirty = (0..MAX_DIRTY_LINES + 4)
        .map(|i| format!(" M f{i}.rs"))
        .collect();
    big.dirty_total = MAX_DIRTY_LINES + 10;
    big.untracked = (0..MAX_UNTRACKED_SAMPLE + 2)
        .map(|i| format!("u{i}.txt"))
        .collect();
    big.untracked_count = MAX_UNTRACKED_SAMPLE + 7;
    big.branches = (0..MAX_BRANCHES_SHOWN + 3)
        .map(|i| BranchState {
            name: format!("b{i:02}"),
            ahead: 1,
            no_remote: true,
            ..Default::default()
        })
        .collect();
    big.stashes = (0..MAX_STASHES_SHOWN + 2)
        .map(|i| Stash {
            name: format!("stash@{{{i}}}"),
            age_secs: Some(60),
            subject: format!("wip {i}"),
        })
        .collect();
    for i in 0..MAX_WORKTREES_SHOWN + 2 {
        big.worktrees.push(WorktreeState {
            path: format!("/var/tmp/wt-{i:02}"),
            branch: format!("wt-{i:02}"),
            exists: true,
            prunable: false,
            main: false,
        });
    }

    let mut repos = vec![big];
    for i in 0..MAX_CLEAN_REPOS_SHOWN + 3 {
        repos.push(clean_repo(&format!("/home/user/dev/clean-{i:02}")));
    }

    let scratch: Vec<ScratchEntry> = (0..MAX_SCRATCH_SHOWN + 4)
        .map(|i| ScratchEntry {
            path: format!("/var/tmp/entry-{i:02}"),
            size_bytes: Some(1024),
            ..Default::default()
        })
        .collect();

    let units = Units {
        failed: (0..MAX_UNITS_SHOWN + 2)
            .map(|i| format!("f{i:02}.service"))
            .collect(),
        enabled: (0..MAX_UNITS_SHOWN + 5)
            .map(|i| format!("e{i:02}.service"))
            .collect(),
    };

    let notes: Vec<String> = (0..MAX_NOTES_SHOWN + 3)
        .map(|i| format!("note {i}"))
        .collect();

    let out = format(&CurrentState {
        repos,
        scratch,
        installed: Vec::new(),
        units,
        notes,
    });
    assert!(out.contains("+10 more"), "dirty cap: {out}");
    assert!(out.contains("+7 more"), "untracked cap: {out}");
    assert!(
        out.contains("(3 more unpushed branches"),
        "branch cap: {out}"
    );
    assert!(out.contains("(2 more worktrees"), "worktree cap: {out}");
    assert!(out.contains("(2 more stashes"), "stash cap: {out}");
    assert!(out.contains("(+3 more)"), "clean repos cap: {out}");
    assert!(
        out.contains("(4 more scratch entries"),
        "scratch cap: {out}"
    );
    assert!(out.contains("(+2 more)"), "failed units cap: {out}");
    assert!(out.contains("(+5 more)"), "enabled units cap: {out}");
    assert!(out.contains("(3 more notes)"), "notes cap: {out}");
}

#[test]
fn pure_parsers_handle_git_version_and_owner_hints() {
    assert_eq!(
        parse_version_commit("agent 0.2.0 fbdfb2f 2026-12-02T05:44:52Z rustc 1.98.1 linux/amd64"),
        Some(("fbdfb2f".into(), false))
    );
    assert_eq!(
        parse_version_commit("agent 0.2.0 c7253f9-dirty 2026-10-24T21:18:44Z rustc 1.98.1"),
        Some(("c7253f9".into(), true))
    );
    assert_eq!(
        parse_version_commit("agent 0.2.0 (no VCS info) rustc 1.98.1 linux/amd64"),
        None
    );
    assert_eq!(parse_version_commit("tool 1.0 20261202 release"), None);

    let (dirty, d_tot, unt, u_tot) =
        parse_porcelain_status(" M src/a.rs\nA  src/b.rs\n?? c.txt\n?? d.txt\n", 1, 1);
    assert_eq!(dirty, vec![" M src/a.rs"]);
    assert_eq!(d_tot, 2);
    assert_eq!(unt, vec!["c.txt"]);
    assert_eq!(u_tot, 2);

    assert_eq!(parse_track_counts("ahead 3, behind 2"), (3, 2, false));
    assert_eq!(parse_track_counts("ahead 1"), (1, 0, false));
    assert_eq!(parse_track_counts("behind 4"), (0, 4, false));
    assert_eq!(parse_track_counts("gone"), (0, 0, true));

    let wt = parse_worktree_porcelain(
        "worktree /home/user/dev/app\nHEAD aaa\nbranch refs/heads/main\n\n\
         worktree /var/tmp/app-wt\nHEAD bbb\ndetached\nprunable gitdir file points to non-existent location\n",
    );
    assert_eq!(
        wt,
        vec![
            ("/home/user/dev/app".into(), "main".into(), false, true),
            ("/var/tmp/app-wt".into(), "(detached)".into(), true, false),
        ]
    );

    assert_eq!(
        repo_from_gitdir("/home/user/dev/app/.git/worktrees/app-wt"),
        Some("/home/user/dev/app".into())
    );
    assert_eq!(repo_from_gitdir("/home/user/dev/app/.git"), None);

    let projects = vec!["/home/user/dev/app".into(), "/home/user/dev/app-cli".into()];
    assert_eq!(
        match_project_hint("app-cli-target", &projects),
        Some("/home/user/dev/app-cli".into())
    );
    assert_eq!(
        match_project_hint("app-wt-fix", &projects),
        Some("/home/user/dev/app".into())
    );
    assert_eq!(match_project_hint("application", &projects), None);

    let agents = vec!["a".into(), "lead".into(), "dream-lead".into()];
    assert_eq!(
        match_agent_hint("rmuxai-dream-lead-target", &agents),
        Some("dream-lead".into())
    );
    assert_eq!(match_agent_hint("leader-cache", &agents), None);
}
