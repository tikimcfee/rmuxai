//! Unit tests for pure claim extraction, matching, and `## leads` rendering.

use std::collections::BTreeSet;

use super::*;

#[test]
fn empty_leads_renders_section_header_and_none() {
    let out = format(&Leads::default());
    assert!(out.starts_with("\n## leads\n\n"), "{out}");
    assert!(out.contains("- none\n"), "{out}");
    assert!(!out.contains("### "), "{out}");
}

#[test]
fn departed_agent_matching_respects_boundaries_remote_and_history() {
    let departed: BTreeSet<String> = [
        "old-builder",
        "stale-lead",
        "retired-bot",
        "export",
        "survey",
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let doc = DocText {
        path: "/srvser/dev/app/HANDOFF.md".into(),
        project: Some("/srvser/dev/app".into()),
        is_memory: false,
        memory_dir: None,
        text: [
            "Current owners (export and survey are plain words, not distinctive agent names):",
            "- `old-builder` runs the nightly builds.",
            "- Ask old-builder again before release.",
            "- Remote peer stale-lead@laptop-2 owns the Mac build.",
            "- old-builder-2 is a different agent name.",
            "- File /var/tmp/old-builder/notes.md and stale-lead.md are paths.",
            "- stale-lead was retired after the rewrite.",
            "- Former owner retired-bot handled CI.",
            "- retired-bot ended last week.",
            "- History: retired-bot wrote the first draft.",
            "- Fact about watchdog [source: claude:abc, relayed by stale-lead].",
            "- The watchdog checks status; stale-lead owns deploy.",
        ]
        .join("\n"),
    };

    let leads = find_departed_agent_mentions(
        &doc,
        &departed,
        &["new-lead".to_string(), "app-worker".to_string()],
    );

    assert_eq!(leads.len(), 2, "leads: {leads:?}");

    // old-builder matched lines 2 and 3 (not line 5 old-builder-2, not line 6 /var/tmp/old-builder/)
    assert_eq!(leads[0].agent, "old-builder");
    assert_eq!(leads[0].line, 2);
    assert_eq!(leads[0].mentions, 2);
    assert_eq!(leads[0].live_in_project, vec!["app-worker", "new-lead"]);

    // stale-lead matched ONLY line 12 (not @laptop-2, not .md, not history lines 7-10, not [source: ...])
    assert_eq!(leads[1].agent, "stale-lead");
    assert_eq!(leads[1].line, 12);
    assert_eq!(leads[1].mentions, 1);

    // Verify history words are whole-word only ("watchdog" does NOT trigger "was",
    // and hyphenated names like "ended-worker" do NOT trigger "ended").
    assert!(!has_history_marker("watchdog owns deploy"));
    assert!(!has_history_marker("ask ended-worker to check logs"));
    assert!(has_history_marker("stale-lead WAS the owner"));
    assert!(has_history_marker("Retired after release"));
    assert!(has_history_marker("former lead"));
    assert!(has_history_marker("session ended"));
    assert!(has_history_marker("History note"));
}

#[test]
fn build_id_extraction_and_head_matching() {
    let ids = extract_build_ids(
        "Pinned tb-shell-36-6e0b2eb9c, speakerd-10, layer-43, app-agent-3-93a8f4e; \
         ignore tick-1, step-2, item-3, node-4, phase-1, stage-2, round-3, \
         utf-8, sha-256, dream-17, x-1, 2026-12-02, claude-3-5-sonnet, foo-2-dev.",
    );
    let pairs: Vec<(&str, u64, Option<&str>)> = ids
        .iter()
        .map(|i| (i.prefix.as_str(), i.num, i.hex.as_deref()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("tb-shell", 36, Some("6e0b2eb9c")),
            ("speakerd", 10, None),
            ("layer", 43, None),
            ("app-agent", 3, Some("93a8f4e")),
        ]
    );

    let grep_out = "\
HEAD:port/rootfs/pinned-base.manifest:12:tb-shell-61-abcdef123.tar.zst\n\
HEAD:port/audio/manifest.txt:5:speakerd-10\n\
HEAD:port/rootfs/layers.txt:8:layer-45\n\
HEAD:docs/OLD.md:2:tb-shell-999\n";
    let repo_hits = parse_git_grep_builds(grep_out);
    assert!(
        !repo_hits["tb-shell"].iter().any(|h| h.num == 999),
        "markdown docs must be excluded from repo hits"
    );

    let doc_stale = DocText {
        path: "/srvser/dev/app/HANDOFF.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: [
            "Current stack:",
            "line 2: tb-shell-36-6e0b2eb9c",
            "line 3: speakerd-10",
            "line 4: layer-40 then layer-43",
        ]
        .join("\n"),
        ..Default::default()
    };
    let doc_current = DocText {
        path: "/srvser/dev/app/CHANGELOG.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: "Upgraded from tb-shell-36 to tb-shell-61-abcdef123.\n".into(),
        ..Default::default()
    };

    let leads = match_build_leads(&[&doc_stale, &doc_current], "/srvser/dev/app", &repo_hits);
    assert_eq!(leads.len(), 2, "leads: {leads:?}");

    // Sorted by largest gap first: tb-shell (61 - 36 = 25), then layer (45 - 43 = 2).
    assert_eq!(leads[0].prefix, "tb-shell");
    assert_eq!(leads[0].path, "/srvser/dev/app/HANDOFF.md");
    assert_eq!(leads[0].line, 2);
    assert_eq!(leads[0].claimed, "tb-shell-36-6e0b2eb9c");
    assert_eq!(leads[0].repo_token, "tb-shell-61-abcdef123");
    assert_eq!(leads[0].repo_path, "port/rootfs/pinned-base.manifest");
    assert_eq!(leads[0].repo_line, 12);

    // layer picks the doc's highest N (43, not 40) against repo's 45.
    assert_eq!(leads[1].prefix, "layer");
    assert_eq!(leads[1].claimed, "layer-43");
    assert_eq!(leads[1].repo_token, "layer-45");

    // speakerd-10 matches HEAD (not reported); CHANGELOG.md already names tb-shell-61 (not reported).
}

#[test]
fn retired_names_skip_rename_context_and_keep_paths() {
    let rule = RenameRule {
        from: "gomuxai".into(),
        to: "rmuxai".into(),
        keep: vec!["CHANGELOG".into(), "archive/".into()],
    };
    let grep_out = "\
HEAD:src/main.rs:10:let dir = \".gomuxai\";\n\
HEAD:src/config.rs:4:// Renamed from gomuxai to rmuxai.\n\
HEAD:src/legacy.rs:8:// formerly gomuxai\n\
HEAD:src/old.rs:2:// was called gomuxai before the move\n\
HEAD:CHANGELOG.md:99:gomuxai v0.1\n\
HEAD:archive/old.sh:3:gomuxai start\n\
HEAD:Makefile:5:GOMUXAI_DIR ?= .gomuxai\n\
HEAD:docs/guide.md:20:run gomuxai-bus\n\
HEAD:docs/extra.md:7:gomuxai status\n";

    let (count, examples) = parse_git_grep_retired(grep_out, &rule);
    assert_eq!(count, 4);
    assert_eq!(
        examples,
        vec!["src/main.rs:10", "Makefile:5", "docs/guide.md:20"]
    );

    let mem1 = DocText {
        path: "/srvser/memory/notes.md".into(),
        is_memory: true,
        memory_dir: Some("/srvser/memory".into()),
        text: "Still uses gomuxai here.\nWas called gomuxai.\nRenamed from gomuxai.\nFormerly gomuxai.\nAnd GOMUXAI-bus.\n".into(),
        ..Default::default()
    };
    let mem2 = DocText {
        path: "/srvser/memory/archive/old.md".into(),
        is_memory: true,
        memory_dir: Some("/srvser/memory".into()),
        text: "gomuxai kept by keep rule\n".into(),
        ..Default::default()
    };
    let (mcount, mex) = count_retired_in_docs(&[&mem1, &mem2], &rule);
    assert_eq!(mcount, 2);
    assert_eq!(mex, vec!["notes.md:1", "notes.md:5"]);
}

#[test]
fn unit_and_path_extraction_filters_fences_globs_tmp_proc_and_slash_commands() {
    let md = [
        "Active units: `rmuxai-bus.service`, old-sync.timer, and `gomuxai-bus` unit.",
        "Skip plain English: the user unit, a per-host unit, and foo-bar. Unit tests pass.",
        "Skip globs & repo paths: `rmuxai-*.service`, `<name>.service`, `systemd/template.service`.",
        "Template instance: `worker@prod.service`.",
        "Paths: `/var/tmp/old-dir/data.json:12-34`, `~/.config/app/live.conf:12`, `/etc/app.conf:10:4`.",
        "Skip: `/tmp/scratch`, `/proc/self/status`, `/sys/fs/cgroup`, `/mnt/nas/x`, `/media/usb/y`, `/Volumes/Ext/z`, `/run/app/sock`, `/clear`, `/compact`.",
        "Skip PATH and non-line-ref colons: `/usr/bin:/bin`, `/usr/local/bin:/usr/bin:/bin`, `/opt/app:bar`, `/etc/app.conf:`.",
        "Skip placeholders: `/var/tmp/<name>-target`, `~/dev/app-*`, `~/dev/{a,b}`, `/var/tmp/$USER`.",
        "Skip repo-relative: `crates/agent/src/main.rs`, `docs/README.md`.",
        "```sh",
        "ignored-in-fence.service",
        "`/var/tmp/inside-fence`",
        "```",
    ]
    .join("\n");

    let units = extract_unit_names(&md);
    assert_eq!(
        units,
        vec![
            (1, "gomuxai-bus".to_string()),
            (1, "old-sync.timer".to_string()),
            (1, "rmuxai-bus.service".to_string()),
            (4, "worker@prod.service".to_string()),
        ]
    );

    let known: BTreeSet<String> = ["rmuxai-bus.service", "worker@.service"]
        .into_iter()
        .map(String::from)
        .collect();
    assert!(unit_exists("rmuxai-bus.service", &known));
    assert!(unit_exists("rmuxai-bus", &known));
    assert!(unit_exists("worker@prod.service", &known));
    assert!(!unit_exists("old-sync.timer", &known));
    assert!(!unit_exists("gomuxai-bus", &known));

    let paths = extract_abs_and_home_paths(&md);
    assert_eq!(
        paths,
        vec![
            (5, "/etc/app.conf".to_string()),
            (5, "/var/tmp/old-dir/data.json".to_string()),
            (5, "~/.config/app/live.conf".to_string()),
        ]
    );
}

#[test]
fn format_caps_each_group_and_names_read_commands() {
    let mut leads = Leads::default();
    for i in 0..(MAX_AGENT_LEADS + 2) {
        leads.agents.push(AgentLead {
            path: "/srvser/app/HANDOFF.md".into(),
            line: i + 1,
            mentions: if i == 0 { 3 } else { 1 },
            agent: format!("old-{i}"),
            project: Some("/srvser/app".into()),
            live_in_project: vec!["live-lead".into()],
        });
    }
    for i in 0..(MAX_BUILD_LEADS + 1) {
        leads.builds.push(BuildLead {
            path: "/srvser/app/HANDOFF.md".into(),
            line: i + 1,
            repo: "/srvser/app".into(),
            prefix: format!("pkg-{i}"),
            claimed: format!("pkg-{i}-1"),
            claimed_num: 1,
            repo_token: format!("pkg-{i}-5"),
            repo_num: 5,
            repo_path: "manifest.txt".into(),
            repo_line: 10,
        });
    }
    leads.retired.push(RetiredLead {
        target: "/srvser/app".into(),
        target_kind: "repo".into(),
        project: Some("/srvser/app".into()),
        from: "gomuxai".into(),
        to: "rmuxai".into(),
        count: 3,
        examples: vec!["src/a.rs:1".into(), "src/b.rs:2".into()],
    });
    leads.retired.push(RetiredLead {
        target: "/srvser/.claude/projects/-home-user-app/memory".into(),
        target_kind: "memory".into(),
        project: Some("/srvser/app".into()),
        from: "gomuxai".into(),
        to: "rmuxai".into(),
        count: 2,
        examples: vec!["notes.md:4".into()],
    });
    leads.units.push(UnitLead {
        path: "/srvser/app/README.md".into(),
        line: 9,
        unit: "old-bus.service".into(),
        project: Some("/srvser/app".into()),
    });
    leads.paths.push(PathLead {
        path: "/srvser/app/README.md".into(),
        line: 14,
        claimed: "~/.config/app/missing.conf".into(),
        project: Some("/srvser/app".into()),
    });
    leads.notes.push("units: systemctl not found".into());

    let out = format(&leads);
    assert!(out.starts_with("\n## leads\n\n"), "{out}");
    for want in [
        "### departed agents",
        "(+2 more) names `old-0` (not live; live in project: `live-lead`) — `agent fleet`",
        "(2 more departed-agent leads — `agent dream claims`)",
        "### build and bundle ids",
        "says `pkg-0-1`; `manifest.txt:10` pins `pkg-0-5` — `git -C /srvser/app grep -n pkg-0- HEAD -- ':!*.md'`",
        "(1 more build-id leads — `agent dream claims`)",
        "### retired names",
        "3 mentions of `gomuxai` (renamed `rmuxai`), e.g. `src/a.rs:1`, `src/b.rs:2` — `git -C /srvser/app grep -n -i -w gomuxai HEAD`",
        "2 mentions of `gomuxai` (renamed `rmuxai`), e.g. `notes.md:4` — `agent dream claims --project /srvser/app`",
        "### missing units",
        "names unit `old-bus.service` (not in systemd user unit files) — `agent dream state`",
        "### missing paths",
        "names `~/.config/app/missing.conf` (not found on disk) — `agent dream read ~/.config/app/missing.conf`",
        "### notes",
        "units: systemctl not found",
    ] {
        assert!(out.contains(want), "missing {want:?} in:\n{out}");
    }
    assert!(
        !out.contains("ls -la") && !out.contains("rg -n") && !out.contains("systemctl --user"),
        "leads should only name commands a dream can run:\n{out}"
    );
}

#[test]
fn per_project_cap_and_seed_rotation_spread_and_rotate_leads() {
    // 4 projects with 6 missing-path leads each (24 total).
    let mut leads = Leads::default();
    for p in ["alpha", "beta", "gamma", "delta"] {
        for i in 0..6 {
            leads.paths.push(PathLead {
                path: format!("/srvser/dev/{p}/README.md"),
                line: i + 1,
                claimed: format!("/var/tmp/{p}-missing-{i}"),
                project: Some(format!("/srvser/dev/{p}")),
            });
        }
    }

    let out0 = format_with_seed(&leads, 0);
    // Each project capped at MAX_LEADS_PER_PROJECT (3): 4 * 3 = 12 shown, 12 more.
    for p in ["alpha", "beta", "gamma", "delta"] {
        let count = out0.matches(&format!("/var/tmp/{p}-missing-")).count();
        // Each line prints the claimed path twice (once as name, once in `agent dream read <path>`).
        assert_eq!(
            count,
            MAX_LEADS_PER_PROJECT * 2,
            "expected {MAX_LEADS_PER_PROJECT} leads for {p}:\n{out0}"
        );
    }
    assert!(
        out0.contains("(12 more missing-path leads — `agent dream claims`)"),
        "{out0}"
    );

    // Rotating the seed surfaces the next disjoint slice within each bucket and
    // rotates bucket order so consecutive dreams cover the full set.
    let out1 = format_with_seed(&leads, 1);
    assert_ne!(out0, out1, "seed 1 should rotate the slice");
    for p in ["alpha", "beta", "gamma", "delta"] {
        for i in 0..3 {
            assert!(
                out0.contains(&format!("/var/tmp/{p}-missing-{i}")),
                "seed 0 should include {p}-{i}:\n{out0}"
            );
        }
        for i in 3..6 {
            assert!(
                out1.contains(&format!("/var/tmp/{p}-missing-{i}")),
                "seed 1 should surface {p}-{i}:\n{out1}"
            );
        }
    }
}

#[test]
fn other_host_lines_headings_and_files_are_skipped_for_paths() {
    let other_hosts = vec!["laptop-2".to_string(), "phone-box".to_string()];
    let defaults = default_remote_cues();

    // Mixed file: skips other-host prose lines and sections, keeps local paths
    // even when a peer host name appears inside a backticked or `/` path token.
    let mixed = [
        "# Machine notes for workstation",
        "Local path: `/var/tmp/local-missing.json`.",
        "On another host: `~/localdev/other-host-only`.",
        "Over on laptop-2: `~/localdev/laptop-only`.",
        "Path with peer name in backticks: `~/dev/laptop-2/HANDOFF.md`.",
        "Path with peer name in slash token /opt/laptop-2/bin and `~/localdev/after-slash`.",
        "## Deployment",
        "- `/var/tmp/local-deploy.conf`",
        "## Mac (laptop-2)",
        "- `~/localdev/under-mac-heading`",
        "## workstation",
        "- `/var/tmp/under-workstation-heading`",
        "## `~/dev/laptop-2/docs`",
        "- `/var/tmp/under-backticked-heading`",
    ]
    .join("\n");

    let got = extract_local_abs_and_home_paths(
        "/srvser/memory/machines.md",
        &mixed,
        "workstation",
        &other_hosts,
        &defaults,
    );
    assert_eq!(
        got,
        vec![
            (2, "/var/tmp/local-missing.json".to_string()),
            (5, "~/dev/laptop-2/HANDOFF.md".to_string()),
            (6, "~/localdev/after-slash".to_string()),
            (8, "/var/tmp/local-deploy.conf".to_string()),
            (12, "/var/tmp/under-workstation-heading".to_string()),
            (13, "~/dev/laptop-2/docs".to_string()),
            (14, "/var/tmp/under-backticked-heading".to_string()),
        ]
    );

    // Whole file whose frontmatter names a peer host in prose is skipped under defaults.
    let remote_file = "---\nname: mac-access\ndescription: Accessing laptop-2 remotely\n---\nPath: `~/localdev/foo`.\n";
    assert!(
        extract_local_abs_and_home_paths(
            "/srvser/memory/notes.md",
            remote_file,
            "workstation",
            &other_hosts,
            &defaults,
        )
        .is_empty()
    );

    // Machine-specific terms like `deployment` / `caddy` / `over ssh` / file patterns
    // are NOT skipped under defaults, and ARE skipped when configured in RemoteCues.
    let deploy_file = [
        "## Deployment",
        "- `/etc/caddy/Caddyfile`",
        "## Local",
        "Over ssh: `~/localdev/over-ssh`.",
        "Local: `/var/tmp/local-only`.",
    ]
    .join("\n");
    let got_default = extract_local_abs_and_home_paths(
        "/srvser/memory/reference_deployment.md",
        &deploy_file,
        "workstation",
        &other_hosts,
        &defaults,
    );
    assert_eq!(
        got_default,
        vec![
            (2, "/etc/caddy/Caddyfile".to_string()),
            (4, "~/localdev/over-ssh".to_string()),
            (5, "/var/tmp/local-only".to_string()),
        ]
    );

    let custom_cues = RemoteCues {
        lines: vec!["over ssh".into()],
        headings: vec!["deployment".into(), "caddy".into()],
        files: vec!["remote-access".into(), "deployment".into()],
    };
    assert!(
        extract_local_abs_and_home_paths(
            "/srvser/memory/reference_deployment.md",
            &deploy_file,
            "workstation",
            &other_hosts,
            &custom_cues,
        )
        .is_empty(),
        "custom file cue should skip matching basename"
    );
    let got_custom = extract_local_abs_and_home_paths(
        "/srvser/memory/plain.md",
        &deploy_file,
        "workstation",
        &other_hosts,
        &custom_cues,
    );
    assert_eq!(
        got_custom,
        vec![(5, "/var/tmp/local-only".to_string())],
        "custom heading and line cues should skip Deployment and over ssh"
    );
}

#[test]
fn append_only_record_path_matches_history_records_and_keeps_living_docs() {
    for path in [
        "out/history/foo.md",
        "/srvser/dev/app/out/history/2026-12/foo.md",
        r"out\history\foo.md",
        "docs/history/v1.md",
        "/srvser/dev/app/docs/history/v1.md",
        "history/log.md",
        "/srvser/dev/app/history/log.md",
        "archive/old.md",
        "docs/archive/old.md",
        "/srvser/dev/app/docs/archive/old.md",
        "archives/old.md",
        "/srvser/dev/app/archives/2025/old.md",
        "retros/2026-12.md",
        "retro/sprint-1.md",
        "/srvser/dev/app/docs/retros/q4.md",
        r"docs\RETRO\sprint.md",
        "CHANGELOG.md",
        "changelog.md",
        "/srvser/dev/app/CHANGELOG.md",
        "docs/Changelog.MD",
        "HISTORY.md",
        "docs/history.md",
        "out/STAGE_REPORT.md",
        "docs/Q4-REPORT.md",
        "docs/sprint_retro.md",
        "docs/2026-12-retro.md",
        "memory/archive/old.md",
        "memory/history/log.md",
        "memory/changelog.md",
        "memory/sprint_retro.md",
    ] {
        assert!(
            is_append_only_record_path(path),
            "expected append-only record path to be skipped: {path}"
        );
    }

    for path in [
        "",
        "AGENTS.md",
        "/srvser/dev/app/AGENTS.md",
        "CLAUDE.md",
        "/srvser/dev/app/CLAUDE.md",
        "README.md",
        "/srvser/dev/app/README.md",
        "start_here.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/start_here.md",
        "MEMORY.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/MEMORY.md",
        "docs/CLI-REFERENCE.md",
        "docs/ARCHITECTURE.md",
        "notes.md",
        "memory/notes.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/notes.md",
        "skills/agent/SKILL.md",
        "/srvser/dev/app/skills/deploy/SKILL.md",
        "HANDOFF.md",
        "docs/my_history/notes.md",
        "docs/retrospective/notes.md",
        "docs/archived/notes.md",
        "docs/changelog_guide.md",
        "docs/report.md",
        "docs/retro.md",
    ] {
        assert!(
            !is_append_only_record_path(path),
            "expected living doc path NOT to be skipped: {path}"
        );
    }
}

#[test]
fn departed_agent_mentions_skips_append_only_records_but_flags_living_docs() {
    let departed: BTreeSet<String> = ["old-builder"].into_iter().map(String::from).collect();
    let live = vec!["new-lead".to_string()];
    let body = "Ask `old-builder` to run the release checklist.\n";

    for path in [
        "/srvser/dev/app/out/history/2026-12-run.md",
        "out/history/session.md",
        "/srvser/dev/app/CHANGELOG.md",
        "/srvser/dev/app/out/FOO_REPORT.md",
        "/srvser/dev/app/docs/archive/old.md",
        "/srvser/dev/app/retros/2026-12.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/archive/old.md",
    ] {
        let doc = DocText {
            path: path.into(),
            project: Some("/srvser/dev/app".into()),
            text: body.into(),
            ..Default::default()
        };
        let leads = find_departed_agent_mentions(&doc, &departed, &live);
        assert!(
            leads.is_empty(),
            "append-only record {path} must be skipped, got: {leads:?}"
        );
    }

    for path in [
        "/srvser/dev/app/AGENTS.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/start_here.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/MEMORY.md",
        "/srvser/dev/app/docs/CLI-REFERENCE.md",
    ] {
        let doc = DocText {
            path: path.into(),
            project: Some("/srvser/dev/app".into()),
            text: body.into(),
            ..Default::default()
        };
        let leads = find_departed_agent_mentions(&doc, &departed, &live);
        assert_eq!(
            leads.len(),
            1,
            "living doc {path} must be flagged: {leads:?}"
        );
        assert_eq!(leads[0].agent, "old-builder");
        assert_eq!(leads[0].path, path);
    }
}

#[test]
fn local_paths_and_build_leads_skip_append_only_records_but_flag_living_docs() {
    let defaults = default_remote_cues();
    let body = "Stale config: `/var/tmp/old-missing.json` and `~/.config/app/old.conf`.\n";

    for path in [
        "out/history/foo.md",
        "/srvser/dev/app/CHANGELOG.md",
        "/srvser/dev/app/out/STAGE_REPORT.md",
        "/srvser/dev/app/docs/archive/old.md",
        "/srvser/dev/app/retros/2026-12.md",
    ] {
        let got = extract_local_abs_and_home_paths(path, body, "workstation", &[], &defaults);
        assert!(
            got.is_empty(),
            "append-only record {path} must skip stale paths, got: {got:?}"
        );
    }

    for path in [
        "/srvser/dev/app/AGENTS.md",
        "/srvser/dev/app/README.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/start_here.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/MEMORY.md",
        "/srvser/.claude/projects/-home-user-dev-app/memory/notes.md",
    ] {
        let got = extract_local_abs_and_home_paths(path, body, "workstation", &[], &defaults);
        assert_eq!(
            got,
            vec![
                (1, "/var/tmp/old-missing.json".to_string()),
                (1, "~/.config/app/old.conf".to_string()),
            ],
            "living doc {path} must still extract local paths"
        );
    }

    // Build leads also skip append-only records while keeping living-doc checks intact.
    let repo_hits =
        parse_git_grep_builds("HEAD:port/rootfs/pinned-base.manifest:12:tb-shell-61-abcdef123\n");
    let hist_report = DocText {
        path: "/srvser/dev/app/out/STAGE_REPORT.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: "Tested `tb-shell-36-6e0b2eb9c` during stage 1.\n".into(),
        ..Default::default()
    };
    let hist_changelog = DocText {
        path: "/srvser/dev/app/CHANGELOG.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: "Initial release pinned `tb-shell-36-6e0b2eb9c`.\n".into(),
        ..Default::default()
    };
    let living_current = DocText {
        path: "/srvser/dev/app/docs/NOTES.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: "Upgraded from `tb-shell-36` to `tb-shell-61-abcdef123`.\n".into(),
        ..Default::default()
    };
    let living_stale = DocText {
        path: "/srvser/dev/app/HANDOFF.md".into(),
        project: Some("/srvser/dev/app".into()),
        text: "Current bundle: `tb-shell-36-6e0b2eb9c`.\n".into(),
        ..Default::default()
    };

    let leads = match_build_leads(
        &[
            &hist_report,
            &hist_changelog,
            &living_current,
            &living_stale,
        ],
        "/srvser/dev/app",
        &repo_hits,
    );
    assert_eq!(leads.len(), 1, "expected only HANDOFF.md lead: {leads:?}");
    assert_eq!(leads[0].path, "/srvser/dev/app/HANDOFF.md");
    assert_eq!(leads[0].claimed, "tb-shell-36-6e0b2eb9c");
}

#[test]
fn append_only_for_doc_ignores_ancestor_dirs_and_matches_history_logs() {
    let living_under_archive_root = DocText {
        path: "/srv/archive/proj/AGENTS.md".into(),
        project: Some("/srv/archive/proj".into()),
        text: "See old-worker for details.".into(),
        ..Default::default()
    };
    assert!(
        !is_append_only_record_for_doc(&living_under_archive_root),
        "ancestor archive/ above project root must not exempt living AGENTS.md"
    );
    let departed: BTreeSet<String> = ["old-worker".to_string()].into_iter().collect();
    let leads = find_departed_agent_mentions(&living_under_archive_root, &departed, &[]);
    assert_eq!(leads.len(), 1);

    let dated_history = DocText {
        path: "/srv/.claude/projects/proj/memory/history_2026-12-04.md".into(),
        is_memory: true,
        memory_dir: Some("/srv/.claude/projects/proj/memory".into()),
        text: "old-worker finished stage 4.".into(),
        ..Default::default()
    };
    assert!(is_append_only_record_for_doc(&dated_history));
    assert!(find_departed_agent_mentions(&dated_history, &departed, &[]).is_empty());

    assert!(!is_append_only_record_path("docs/agents/change-report.md"));
    assert!(!is_append_only_record_path(
        ".github/ISSUE_TEMPLATE/bug_report.md"
    ));
    assert!(is_append_only_record_path("out/STAGE_REPORT.md"));
}
