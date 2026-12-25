//! Unit tests for agent/session/friction/maintenance/task offers, confirms,
//! typed action round-trips, and command [`Output`] formatting.

use agent_manage::{AgentRow, SessionState, View};
use agent_wire::{OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_TASKS};

use super::*;
use crate::fixture;
use crate::sessions::{self, Filter, Order, SessionLine};

fn v() -> View {
    fixture::view(fixture::default_now())
}

fn idx(v: &View, host: usize, name: &str) -> usize {
    v.hosts[host]
        .agents
        .iter()
        .position(|a| a.name == name)
        .unwrap()
}

fn assert_action(cmd: &Command, expected: Action) {
    assert_eq!(cmd.action(), Some(&expected));
    assert_eq!(expected.to_command(), *cmd);
}

#[test]
fn agent_offers_follow_status_backend_and_host() {
    let v = v();
    let docs = agent_offers(&v, 0, idx(&v, 0, "lead-docs"));
    assert_eq!(
        docs.resume.command().unwrap().line(),
        "agent resume lead-docs"
    );
    assert_eq!(
        docs.revive.command().unwrap().line(),
        "rpc revive lead-docs"
    );
    assert_eq!(
        docs.cleanup.command().unwrap().line(),
        "agent cleanup lead-docs"
    );
    assert_eq!(
        docs.logs.command().unwrap().line(),
        "agent logs lead-docs --lines 40"
    );

    let lead = agent_offers(&v, 0, idx(&v, 0, "lead"));
    assert_eq!(lead.resume.why_off(), Some("it is idle: nothing to resume"));
    assert!(
        lead.cleanup.command().is_some(),
        "offered, but the confirm says it runs"
    );

    let watcher = agent_offers(&v, 0, idx(&v, 0, "watcher"));
    assert!(watcher.revive.why_off().is_some());

    // phone is another host: resume by name@host, the rest off with why.
    let ui = agent_offers(&v, 2, idx(&v, 2, "phone-shell-ui"));
    assert!(ui.resume.why_off().unwrap().contains("not kimi"));
    let shell = agent_offers(&v, 2, idx(&v, 2, "phone-shell"));
    assert!(shell.cleanup.why_off().unwrap().contains("this host only"));
    assert!(shell.revive.why_off().unwrap().contains("phone"));
    assert_eq!(
        shell.logs.command().unwrap().line(),
        "agent logs phone-shell@phone --lines 40"
    );
    let mut v2 = v.clone();
    v2.hosts[2].agents[1].backend = "claude".into();
    v2.hosts[2].agents[1].resumable = true;
    let ui = agent_offers(&v2, 2, 1);
    assert_eq!(
        ui.resume.command().unwrap().line(),
        "agent resume phone-shell-ui@phone"
    );
}

#[test]
fn cleanup_confirm_names_what_goes() {
    let v = v();
    let c = cleanup_confirm(&v, 0, idx(&v, 0, "lead-gui")).unwrap();
    assert!(c.body.contains("running now (processing)"), "{}", c.body);
    assert!(c.body.contains("agent-lead-gui"));
    assert!(
        c.body
            .contains("helpers are not cleaned up with it: lead-gui-review")
    );
    let b = cleanup_confirm(&v, 0, idx(&v, 0, "builder")).unwrap();
    assert!(b.body.contains("3 held messages") && !b.body.contains("running now"));
    let n = cleanup_confirm(&v, 0, idx(&v, 0, "notes-pane")).unwrap();
    assert!(n.body.contains("agent-notes-pane"));
    assert!(cleanup_confirm(&v, 2, 0).is_none(), "another host");
}

#[test]
fn untrack_says_running_and_leaves_other_hosts_out() {
    let v = v();
    let ls = sessions::lines(&v, &Filter::default(), &Order::default());
    let running: Vec<SessionLine> = ls
        .iter()
        .filter(|l| l.row(&v).state == SessionState::Running)
        .copied()
        .collect();
    let c = untrack_confirm(&v, &running, "Stop tracking 1?").unwrap();
    assert!(c.body.contains("RUNNING now"), "{}", c.body);
    assert!(c.body.contains("on other hosts are left out"));
    assert_eq!(&c.command.args[..3], ["rpc", OP_MANAGE_UNTRACK, "--force"]);
    assert!(c.command.args[3..].iter().all(|k| k.contains(':')));

    let nr = not_running(&v, &ls);
    assert!(
        nr.iter().any(|l| l.host == 2),
        "other hosts are asked about too"
    );
    let c = untrack_confirm(&v, &nr, "x").unwrap();
    assert!(!c.body.contains("RUNNING"));
    assert!(c.body.contains("on other hosts are left out"));
    assert!(!c.command.args.contains(&"--force".to_string()));
    assert_eq!(
        c.command.args.len() - 2,
        nr.iter().filter(|l| l.host == 0).count()
    );

    // A parent alone takes its subagents along, and says so.
    let parent: Vec<SessionLine> = ls
        .iter()
        .filter(|l| l.host == 0 && l.row(&v).usage_with_subagents.is_some())
        .filter(|l| l.row(&v).state != SessionState::Running)
        .take(1)
        .copied()
        .collect();
    let c = untrack_confirm(&v, &parent, "x").unwrap();
    assert!(c.body.contains("subagent sessions with them"), "{}", c.body);

    let remote: Vec<SessionLine> = ls.iter().filter(|l| l.host == 2).copied().collect();
    assert!(
        untrack_confirm(&v, &remote, "x")
            .unwrap_err()
            .contains("this host only")
    );
}

#[test]
fn track_takes_untracked_ones() {
    let v = v();
    let f = Filter {
        show_untracked: true,
        ..Filter::default()
    };
    let ls = sessions::lines(&v, &f, &Order::default());
    let Offer::Ready(c) = track(&v, &ls) else {
        panic!()
    };
    assert_eq!(c.args[1], OP_MANAGE_TRACK);
    assert!(track(&v, &ls[..0]).why_off().is_some());
}

#[test]
fn friction_resolve_requires_resolution_and_open_row() {
    let v = v();
    let i34 = v.hosts[0].friction.iter().position(|f| f.id == 34).unwrap();
    assert!(friction_resolve(&v, 0, i34, " ").why_off().is_some());
    let too_long = "x".repeat(MAX_RESOLUTION_CHARS + 1);
    assert!(
        friction_resolve(&v, 0, i34, &too_long)
            .why_off()
            .unwrap()
            .contains("2000")
    );
    let Offer::Ready(c) = friction_resolve(&v, 0, i34, "fixed in abc") else {
        panic!()
    };
    assert_eq!(
        c.line(),
        "agent friction resolve '--resolution=fixed in abc' -- hub-t134"
    );
    // Reports live on the hub, so a row from another host with an item_id resolves via OP_TASKS.
    let Offer::Ready(remote_c) = friction_resolve(&v, 2, 0, "resolved on hub") else {
        panic!()
    };
    assert_eq!(
        remote_c.line(),
        "agent friction resolve '--resolution=resolved on hub' -- hub-t104"
    );
    // Resolved row is rejected.
    let i21 = v.hosts[0].friction.iter().position(|f| f.id == 21).unwrap();
    assert!(
        friction_resolve(&v, 0, i21, "x")
            .why_off()
            .unwrap()
            .contains("already")
    );
}

#[test]
fn prune_runs_dry_first() {
    assert_eq!(
        prune_dry_run(30).line(),
        "rpc manage_prune --older-than 30d --dry-run"
    );
    let c = prune_confirm(&v(), 30, "would delete 12 rows\n");
    assert!(c.body.contains("would delete 12 rows"));
    assert_eq!(c.command.line(), "rpc manage_prune --older-than 30d");
    assert_eq!(backup(&v()).command().unwrap().line(), "rpc manage_backup");
}

#[test]
fn task_offers_cover_claim_release_update_state_and_block() {
    let v = v();
    let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();

    // Open, unblocked task can be claimed, blocked, or closed (done/cancelled) with resolution.
    let open_i = find_t("hub-t3");
    assert_eq!(
        task_claim(&v, open_i, "").command().unwrap().line(),
        "agent task claim -- hub-t3"
    );
    assert_eq!(
        task_claim(&v, open_i, "builder@hub")
            .command()
            .unwrap()
            .line(),
        "agent task claim --as=builder@hub -- hub-t3"
    );
    assert!(
        task_release(&v, open_i, "")
            .why_off()
            .unwrap()
            .contains("no owner")
    );
    assert!(
        task_block(&v, open_i, " ")
            .why_off()
            .unwrap()
            .contains("reason")
    );
    assert_eq!(
        task_block(&v, open_i, "waiting on upstream")
            .command()
            .unwrap()
            .line(),
        "agent task block '--reason=waiting on upstream' -- hub-t3"
    );
    assert!(
        task_done(&v, open_i, " ")
            .why_off()
            .unwrap()
            .contains("resolution")
    );
    assert_eq!(
        task_done(&v, open_i, "closed directly")
            .command()
            .unwrap()
            .line(),
        "agent task done '--resolution=closed directly' -- hub-t3"
    );

    // Active task can be released, done (with resolution), cancelled (with resolution), or blocked.
    let active_i = find_t("hub-t2");
    assert!(
        task_claim(&v, active_i, "")
            .why_off()
            .unwrap()
            .contains("active")
    );
    assert_eq!(
        task_release(&v, active_i, "handing off")
            .command()
            .unwrap()
            .line(),
        "agent task update --release '--note=handing off' -- hub-t2"
    );
    assert_eq!(
        task_done(&v, active_i, "shipped in abc1234")
            .command()
            .unwrap()
            .line(),
        "agent task done '--resolution=shipped in abc1234' -- hub-t2"
    );
    // Removed v2 states (review / green / landed / installed) are refused with v3 guidance.
    for removed in ["review", "green", "landed", "installed"] {
        assert!(
            task_update_state(&v, active_i, removed, "", "")
                .why_off()
                .unwrap()
                .contains("badges now"),
            "expected v3 state hint for {removed}"
        );
    }
    assert!(
        task_update_state(&v, open_i, "in_progress", "", "")
            .why_off()
            .unwrap()
            .contains("active")
    );

    // Blocked task allows --unblock, done (with resolution), and cancelled (with resolution).
    let blk_i = find_t("hub-t4");
    assert_eq!(
        task_update_state(&v, blk_i, "unblock", "", "")
            .command()
            .unwrap()
            .line(),
        "agent task update --unblock -- hub-t4"
    );
    assert_eq!(
        task_done(&v, blk_i, "resolved upstream")
            .command()
            .unwrap()
            .line(),
        "agent task done '--resolution=resolved upstream' -- hub-t4"
    );

    // Done task can be reopened to open, not released or blocked.
    let done_i = find_t("hub-t5");
    assert_eq!(
        task_update_state(&v, done_i, "open", "", "")
            .command()
            .unwrap()
            .line(),
        "agent task update --state=open -- hub-t5"
    );
    assert!(
        task_block(&v, done_i, "x")
            .why_off()
            .unwrap()
            .contains("done")
    );
    // Cancel requires a non-empty resolution.
    assert!(task_cancel_confirm(&v, active_i, "").is_none());
    assert!(task_cancel_confirm(&v, active_i, "superseded by t9").is_some());

    // Free text starting with `-` / `--` uses `--flag=<v>` and `--` before positionals.
    let dash_block = task_block(&v, open_i, "--help").command().unwrap().clone();
    assert_eq!(
        dash_block.args,
        vec!["task", "block", "--reason=--help", "--", "hub-t3"]
    );
    let dash_res = task_update_state(&v, active_i, "cancelled", "-weird", "--note-flag")
        .command()
        .unwrap()
        .clone();
    assert_eq!(
        dash_res.args,
        vec![
            "task",
            "update",
            "--state=cancelled",
            "--resolution=-weird",
            "--note=--note-flag",
            "--",
            "hub-t2"
        ]
    );
}

#[test]
fn task_update_state_maps_open_active_to_claim_and_active_open_to_release() {
    let v = v();
    let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();
    let open_i = find_t("hub-t3");
    let active_i = find_t("hub-t2");
    let done_i = find_t("hub-t5");

    let to_active = task_update_state(&v, open_i, "active", "", "");
    assert_action(
        to_active.command().unwrap(),
        Action::TaskClaim {
            id: "hub-t3".into(),
            as_owner: None,
        },
    );
    assert_eq!(
        to_active.command().unwrap().line(),
        "agent task claim -- hub-t3"
    );

    let to_open = task_update_state(&v, active_i, "open", "", "pausing");
    assert_action(
        to_open.command().unwrap(),
        Action::TaskRelease {
            id: "hub-t2".into(),
            note: Some("pausing".into()),
        },
    );
    assert_eq!(
        to_open.command().unwrap().line(),
        "agent task update --release --note=pausing -- hub-t2"
    );

    // Reopen from terminal still uses TaskUpdateState(open).
    let reopen = task_update_state(&v, done_i, "open", "", "regression");
    assert_action(
        reopen.command().unwrap(),
        Action::TaskUpdateState {
            id: "hub-t5".into(),
            state: "open".into(),
            resolution: None,
            note: Some("regression".into()),
        },
    );
}

#[test]
fn report_rows_close_via_friction_resolve_and_refuse_cancel() {
    let mut v = v();
    let open_i = v.tasks.iter().position(|t| t.id == "hub-t3").unwrap();
    v.tasks[open_i].kind = "report".into();

    // done on a report emits FrictionResolve (staged CLI is `agent friction resolve`,
    // RPC is `OP_TASKS` / `TaskAction::Done`).
    let done_offer = task_done(&v, open_i, "fixed in abc1234");
    assert_action(
        done_offer.command().unwrap(),
        Action::FrictionResolve {
            id: "hub-t3".into(),
            resolution: "fixed in abc1234".into(),
        },
    );
    assert_eq!(
        done_offer.command().unwrap().line(),
        "agent friction resolve '--resolution=fixed in abc1234' -- hub-t3"
    );
    let rpc = done_offer.action().unwrap().to_rpc().unwrap();
    assert_eq!(rpc.op, OP_TASKS);
    assert_eq!(rpc.target, RpcTarget::Tasks);

    // cancelled on a report is refused with guidance.
    let cancel_offer = task_update_state(&v, open_i, "cancelled", "wontfix", "");
    assert_eq!(
        cancel_offer.why_off(),
        Some("close a report with friction resolve (it takes --wontfix)")
    );
    assert!(task_cancel_confirm(&v, open_i, "wontfix").is_none());
}

#[test]
fn departed_agent_offers_disable_mutations_and_ignore_departed_helpers() {
    let mut v = fixture::view(fixture::default_now());
    v.hosts[0].agents.push(AgentRow {
        name: "gone-helper".into(),
        parent: "lead".into(),
        backend: "claude".into(),
        status: "ended".into(),
        end_reason: "closed".into(),
        ended_at: "2026-12-04T10:00:00Z".into(),
        live: false,
        attached: Some(false),
        resumable: true, // even if set, departed must refuse resume
        ..Default::default()
    });
    let dep_idx = v.hosts[0].agents.len() - 1;
    let offers = agent_offers(&v, 0, dep_idx);
    assert!(offers.resume.why_off().unwrap().contains("departed"));
    assert!(offers.revive.why_off().unwrap().contains("departed"));
    assert!(offers.cleanup.why_off().unwrap().contains("departed"));
    assert!(offers.logs.command().is_some());
    assert!(cleanup_confirm(&v, 0, dep_idx).is_none());

    // Cleanup confirm for `lead` must NOT list departed `gone-helper` among active helpers.
    let lead_idx = v.hosts[0]
        .agents
        .iter()
        .position(|a| a.name == "lead")
        .unwrap();
    let confirm = cleanup_confirm(&v, 0, lead_idx).unwrap();
    assert!(
        !confirm.body.contains("gone-helper"),
        "departed helper leaked into cleanup confirm: {}",
        confirm.body
    );
}

#[test]
fn typed_actions_cover_every_offer_confirm_and_builder_with_round_trip_args() {
    let v = v();
    assert_eq!(Command::new(&["list"]).action(), None);
    assert_eq!(Offer::Off("nope".into()).action(), None);

    // 1. Agent offers (local + remote) + cleanup_confirm.
    let docs = agent_offers(&v, 0, idx(&v, 0, "lead-docs"));
    assert_action(
        docs.resume.command().unwrap(),
        Action::Resume {
            host: None,
            agent: "lead-docs".into(),
        },
    );
    assert_action(
        docs.revive.command().unwrap(),
        Action::Revive {
            agent: "lead-docs".into(),
        },
    );
    assert_action(
        docs.cleanup.command().unwrap(),
        Action::Cleanup {
            agent: "lead-docs".into(),
        },
    );
    assert_action(
        docs.logs.command().unwrap(),
        Action::Logs {
            host: None,
            agent: "lead-docs".into(),
            lines: 40,
        },
    );
    let cc = cleanup_confirm(&v, 0, idx(&v, 0, "lead-docs")).unwrap();
    assert_action(
        &cc.command,
        Action::Cleanup {
            agent: "lead-docs".into(),
        },
    );
    assert_eq!(cc.action(), docs.cleanup.action());

    let mut v_remote = v.clone();
    v_remote.hosts[2].agents[1].backend = "claude".into();
    v_remote.hosts[2].agents[1].resumable = true;
    let remote_o = agent_offers(&v_remote, 2, 1);
    assert_action(
        remote_o.resume.command().unwrap(),
        Action::Resume {
            host: Some("phone".into()),
            agent: "phone-shell-ui".into(),
        },
    );
    assert_action(
        remote_o.logs.command().unwrap(),
        Action::Logs {
            host: Some("phone".into()),
            agent: "phone-shell-ui".into(),
            lines: 40,
        },
    );
    assert_eq!(
        remote_o.resume.action().unwrap().to_command().line(),
        "agent resume phone-shell-ui@phone"
    );
    assert_eq!(
        remote_o.logs.action().unwrap().to_command().line(),
        "agent logs phone-shell-ui@phone --lines 40"
    );

    // 2. Sessions: untrack_confirm (with & without --force) and track.
    let ls = sessions::lines(&v, &Filter::default(), &Order::default());
    let running: Vec<SessionLine> = ls
        .iter()
        .filter(|l| l.row(&v).state == SessionState::Running)
        .copied()
        .collect();
    let uc_force = untrack_confirm(&v, &running, "Stop?").unwrap();
    let Some(Action::Untrack {
        keys: force_keys,
        force: true,
    }) = uc_force.action().cloned()
    else {
        panic!("expected force untrack action: {:?}", uc_force.action());
    };
    assert!(!force_keys.is_empty());
    assert_action(
        &uc_force.command,
        Action::Untrack {
            keys: force_keys,
            force: true,
        },
    );

    let nr = not_running(&v, &ls);
    let uc_plain = untrack_confirm(&v, &nr, "Stop?").unwrap();
    let Some(Action::Untrack {
        keys: plain_keys,
        force: false,
    }) = uc_plain.action().cloned()
    else {
        panic!("expected plain untrack action: {:?}", uc_plain.action());
    };
    assert!(!plain_keys.is_empty());
    assert_action(
        &uc_plain.command,
        Action::Untrack {
            keys: plain_keys,
            force: false,
        },
    );

    let untracked_ls = sessions::lines(
        &v,
        &Filter {
            show_untracked: true,
            ..Filter::default()
        },
        &Order::default(),
    );
    let tr = track(&v, &untracked_ls);
    let Some(Action::Track { keys: track_keys }) = tr.action().cloned() else {
        panic!("expected track action: {:?}", tr.action());
    };
    assert!(!track_keys.is_empty());
    assert_action(tr.command().unwrap(), Action::Track { keys: track_keys });

    // 3. Friction resolve (report done over OP_TASKS).
    let i34 = v.hosts[0].friction.iter().position(|f| f.id == 34).unwrap();
    let fr = friction_resolve(&v, 0, i34, "  fixed in abc  ");
    assert_action(
        fr.command().unwrap(),
        Action::FrictionResolve {
            id: "hub-t134".into(),
            resolution: "fixed in abc".into(),
        },
    );

    // 4. Backup, prune_dry_run, prune, prune_confirm.
    let bk = backup(&v);
    assert_action(bk.command().unwrap(), Action::Backup);
    assert_eq!(
        bk.action().unwrap().to_command().line(),
        "rpc manage_backup"
    );

    let pd = prune_dry_run(30);
    assert_action(
        &pd,
        Action::Prune {
            days: 30,
            dry_run: true,
        },
    );
    let pr = prune(30);
    assert_action(
        &pr,
        Action::Prune {
            days: 30,
            dry_run: false,
        },
    );
    let pc = prune_confirm(&v, 30, "rows");
    assert_action(
        &pc.command,
        Action::Prune {
            days: 30,
            dry_run: false,
        },
    );
    assert_eq!(pc.action(), pr.action());

    // 5. Tasks: task_offers, claim, release (with & without note), unblock, done,
    //    update_state (including blocked -> cancelled), block, cancel_confirm.
    let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();
    let open_i = find_t("hub-t3");
    let active_i = find_t("hub-t2");
    let blk_i = find_t("hub-t4");
    let done_i = find_t("hub-t5");

    let open_offers = task_offers(&v, open_i);
    assert_action(
        open_offers.claim.command().unwrap(),
        Action::TaskClaim {
            id: "hub-t3".into(),
            as_owner: None,
        },
    );
    assert!(open_offers.reopen.why_off().is_some());

    let active_offers = task_offers(&v, active_i);
    assert_action(
        active_offers.release.command().unwrap(),
        Action::TaskRelease {
            id: "hub-t2".into(),
            note: None,
        },
    );
    assert!(active_offers.claim.why_off().is_some());

    let done_offers = task_offers(&v, done_i);
    assert_action(
        done_offers.reopen.command().unwrap(),
        Action::TaskUpdateState {
            id: "hub-t5".into(),
            state: "open".into(),
            resolution: None,
            note: None,
        },
    );

    assert_action(
        task_claim(&v, open_i, " builder@hub ").command().unwrap(),
        Action::TaskClaim {
            id: "hub-t3".into(),
            as_owner: Some("builder@hub".into()),
        },
    );
    assert_action(
        task_release(&v, active_i, " handing off ")
            .command()
            .unwrap(),
        Action::TaskRelease {
            id: "hub-t2".into(),
            note: Some("handing off".into()),
        },
    );
    assert_action(
        task_done(&v, active_i, "shipped").command().unwrap(),
        Action::TaskDone {
            id: "hub-t2".into(),
            resolution: "shipped".into(),
        },
    );
    assert_action(
        task_block(&v, open_i, "waiting on upstream")
            .command()
            .unwrap(),
        Action::TaskBlock {
            id: "hub-t3".into(),
            reason: "waiting on upstream".into(),
        },
    );
    let tcc = task_cancel_confirm(&v, active_i, "superseded").unwrap();
    assert_action(
        &tcc.command,
        Action::TaskUpdateState {
            id: "hub-t2".into(),
            state: "cancelled".into(),
            resolution: Some("superseded".into()),
            note: None,
        },
    );

    // Blocked -> cancelled (with resolution) + unblock.
    assert_action(
        task_update_state(&v, blk_i, "cancelled", "dropped", "per lead")
            .command()
            .unwrap(),
        Action::TaskUpdateState {
            id: "hub-t4".into(),
            state: "cancelled".into(),
            resolution: Some("dropped".into()),
            note: Some("per lead".into()),
        },
    );
    let unblk_offers = task_offers(&v, blk_i);
    assert_action(
        unblk_offers.unblock.command().unwrap(),
        Action::TaskUnblock {
            id: "hub-t4".into(),
            note: None,
        },
    );
    let tu = task_update_state(&v, blk_i, "unblock", "", "ready");
    assert_action(
        tu.command().unwrap(),
        Action::TaskUnblock {
            id: "hub-t4".into(),
            note: Some("ready".into()),
        },
    );
    assert_eq!(
        tu.action().unwrap().to_command().line(),
        "agent task update --unblock --note=ready -- hub-t4"
    );
}

#[test]
fn output_formats_ok_summary_headline_and_text() {
    let cmd = Command::from_action(Action::Backup);
    let ok = Output {
        command: cmd.clone(),
        code: Some(0),
        stdout: "saved\n".into(),
        stderr: String::new(),
        elapsed_ms: 12,
        error: String::new(),
    };
    assert!(ok.ok());
    assert_eq!(ok.summary(), "rpc manage_backup → exit 0 (12ms)");
    assert_eq!(ok.headline(), "done: rpc manage_backup");
    assert_eq!(ok.text(), "saved\n");

    let fail = Output {
        command: cmd.clone(),
        code: Some(2),
        stdout: "out\n".into(),
        stderr: "err\n".into(),
        elapsed_ms: 5,
        error: String::new(),
    };
    assert!(!fail.ok());
    assert_eq!(fail.summary(), "rpc manage_backup → exit 2 (5ms)");
    assert_eq!(fail.headline(), "failed (exit 2): rpc manage_backup");
    assert_eq!(fail.text(), "out\n\nerr\n");

    let killed = Output {
        command: cmd.clone(),
        code: None,
        stdout: String::new(),
        stderr: String::new(),
        elapsed_ms: 3,
        error: String::new(),
    };
    assert!(!killed.ok());
    assert_eq!(killed.summary(), "rpc manage_backup → killed (3ms)");
    assert_eq!(killed.headline(), "killed: rpc manage_backup");
    assert_eq!(killed.text(), "(no output)\n");

    let not_run = Output {
        command: cmd.clone(),
        code: None,
        stdout: String::new(),
        stderr: String::new(),
        elapsed_ms: 0,
        error: "not run: fixture".into(),
    };
    assert!(!not_run.ok());
    assert_eq!(not_run.headline(), "not run: rpc manage_backup");
    assert_eq!(not_run.text(), "not run: fixture\n");

    let cant_run = Output {
        command: cmd,
        code: None,
        stdout: String::new(),
        stderr: String::new(),
        elapsed_ms: 1,
        error: "couldn't run agent: ENOENT".into(),
    };
    assert!(!cant_run.ok());
    assert_eq!(cant_run.headline(), "couldn't run: rpc manage_backup");
    assert_eq!(
        cant_run.summary(),
        "rpc manage_backup → couldn't run agent: ENOENT (1ms)"
    );
}
