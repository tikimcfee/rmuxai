use super::test_support::*;
use super::*;
use crate::fixture;
use crate::follow::{BusLine, ItemAnswer};
use agent_manage::{AgentRow, MessageLine, SessionState};

#[test]
fn selecting_an_agent_reads_its_logs_and_cleanup_asks() {
    let mut m = model();
    let i = line_of(&m, "builder");
    let Effect::Run(job) = m.select_agent_line(i) else {
        panic!()
    };
    assert_eq!(job.command.line(), "agent logs builder --lines 40");
    assert_eq!(
        m.finished(job.clone(), ok(&job.command, "log line\n")),
        Effect::None
    );
    assert_eq!(m.agent_logs.as_ref().unwrap().1, "log line\n");
    assert!(
        m.running.is_none(),
        "logs don't count as the running action"
    );

    assert_eq!(m.cleanup(), Effect::None);
    let Some(Dialog::Confirm(c)) = &m.dialog else {
        panic!()
    };
    assert_eq!(c.command.line(), "agent cleanup builder");
    let Effect::Run(job) = m.confirmed() else {
        panic!()
    };
    assert!(m.dialog.is_none());
    assert_eq!(
        m.finished(job.clone(), ok(&job.command, "cleaned up")),
        Effect::Refresh {
            slices: Slice::ALL.to_vec(),
            fresh: true,
        }
    );
    assert!(matches!(m.dialog, Some(Dialog::Result(_))));
    assert!(
        m.status_line()
            .contains("last: agent cleanup builder → exit 0")
    );
}

#[test]
fn one_action_at_a_time_and_off_says_why() {
    let mut m = model();
    m.select_agent_line(line_of(&m, "lead-docs"));
    let Effect::Run(_) = m.resume() else { panic!() };
    assert_eq!(m.revive(), Effect::None);
    assert!(m.last_action.as_ref().unwrap().starts_with("wait:"));
    let mut m = model();
    m.select_agent_line(line_of(&m, "lead"));
    assert_eq!(m.resume(), Effect::None);
    assert_eq!(
        m.last_action.as_deref(),
        Some("it is idle: nothing to resume")
    );
}

#[test]
fn selection_survives_a_reload_and_drops_gone_rows() {
    let mut m = model();
    m.toggle_session_line(0);
    m.toggle_session_line(1);
    m.toggle_session_line(1);
    assert_eq!(m.selected_sessions.len(), 1);
    let kept = m.selected_sessions.iter().next().unwrap().clone();
    let mut v = m.view.clone();
    m.set_view(v.clone(), fixture::default_now());
    assert!(m.selected_sessions.contains(&kept));
    for h in &mut v.hosts {
        h.sessions.retain(|s| s.key() != kept.key);
    }
    m.set_view(v, fixture::default_now());
    assert!(m.selected_sessions.is_empty());
}

#[test]
fn untrack_not_running_asks_with_the_count() {
    let mut m = model();
    m.filter.state = Some(SessionState::Dormant);
    m.refilter();
    let n = m.not_running_count();
    assert!(n > 0);
    m.untrack_not_running();
    let Some(Dialog::Confirm(c)) = &m.dialog else {
        panic!()
    };
    assert_eq!(
        c.title,
        format!("Stop tracking all {n} shown that aren't running?")
    );
}

#[test]
fn prune_dry_run_then_confirm() {
    let mut m = model();
    m.prune_days = "nope".into();
    assert_eq!(m.prune(), Effect::None);
    m.prune_days = "45".into();
    let Effect::Run(job) = m.prune() else {
        panic!()
    };
    assert_eq!(
        job.command.line(),
        "rpc manage_prune --older-than 45d --dry-run"
    );
    m.finished(
        job.clone(),
        ok(&job.command, "would delete 812 history rows\n"),
    );
    let Some(Dialog::Confirm(c)) = &m.dialog else {
        panic!()
    };
    assert!(c.body.contains("812 history rows"));
    let Effect::Run(job) = m.confirmed() else {
        panic!()
    };
    assert_eq!(job.command.line(), "rpc manage_prune --older-than 45d");
}

#[test]
fn status_line_names_unreachable_and_pending() {
    let m = model();
    let s = m.status_line();
    assert!(s.contains("read "), "{s}");
    assert!(s.contains("unreachable: laptop"));
    assert!(s.contains("tokens not counted yet: 14 on phone"));
}

#[test]
fn sorting_by_header_survives_a_reload_and_resets() {
    let mut m = model();
    let default_lines = m.session_lines.clone();
    // Column 9 is tokens; 4 is state.
    m.sort_click(SortList::Sessions, 9, false);
    assert_eq!(m.order(SortList::Sessions).header(9), "↓ tokens Σ+subs");
    assert_ne!(m.session_lines, default_lines);
    m.sort_click(SortList::Sessions, 4, true);
    assert_eq!(
        m.order(SortList::Sessions).words(),
        "tokens Σ+subs largest first, then state running first"
    );
    assert_eq!(m.order(SortList::Sessions).header(4), "2↑ state");
    let sorted = m.session_lines.clone();
    m.set_view(m.view.clone(), fixture::default_now());
    assert_eq!(m.session_lines, sorted);
    m.sort_remove(SortList::Sessions, 0);
    assert_eq!(m.order(SortList::Sessions).words(), "state running first");
    m.sort_reset(SortList::Sessions);
    assert!(m.order(SortList::Sessions).is_default());
    assert_eq!(m.session_lines, default_lines);
    // Each list keeps its own order.
    m.sort_click(SortList::History, 4, false);
    m.sort_click(SortList::Agents, 1, false);
    m.sort_click(SortList::Tasks, 1, false);
    m.sort_click(SortList::Friction, 0, false);
    assert!(m.order(SortList::Sessions).is_default());
    for l in SortList::ALL {
        assert_eq!(m.order(l).is_default(), l == SortList::Sessions);
    }
    let first = m.history_lines[0];
    assert_ne!(m.view.hosts[first.host].history[first.index].exit_code, 0);
}

#[test]
fn friction_resolve_runs_report_done_over_tasks() {
    let mut m = model();
    let i = m
        .friction_lines
        .iter()
        .position(|l| matches!(l, FrictionLine::Entry { host: 0, index } if m.view.hosts[0].friction[*index].id == 34))
        .unwrap();
    m.select_friction_line(i);
    assert!(m.resolve_offer("").why_off().is_some());
    let Effect::Run(job) = m.resolve("fixed in abc") else {
        panic!("expected Run effect for friction resolve");
    };
    assert_eq!(
        job.command.line(),
        "agent friction resolve '--resolution=fixed in abc' -- hub-t134"
    );
    assert_eq!(
        job.command.action().unwrap().to_rpc().unwrap().op,
        agent_wire::OP_TASKS
    );
}

#[test]
fn history_selection_toggles_and_survives_a_refresh() {
    let mut m = model();
    assert_eq!(m.history_line(), None);
    m.select_history_line(2);
    let l = m.history_line().unwrap();
    assert_eq!(l, m.history_lines[2]);
    m.set_view(
        fixture::view(fixture::default_now()),
        fixture::default_now(),
    );
    assert_eq!(m.history_line(), Some(l), "the same command after a read");
    m.select_history_line(2);
    assert_eq!(m.history_line(), None, "clicking it again hides it");
}

#[test]
fn layout_is_part_of_the_model() {
    let mut m = model();
    m.layout.toggle_detail(Page::Friction);
    m.set_view(
        fixture::view(fixture::default_now()),
        fixture::default_now(),
    );
    assert!(
        !m.layout.detail_open(Page::Friction),
        "a read leaves it alone"
    );
}

#[test]
fn task_page_actions_and_confirm() {
    let mut m = model();

    // Selecting an open task (hub-t3) emits one ItemRead when uncached, None once cached.
    let t3_line = m
        .task_lines
        .iter()
        .position(|l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t3"))
        .unwrap();
    let read = one_item_read(m.select_task_line(t3_line));
    assert_eq!((read.kind, read.id.as_str()), (ItemKind::Task, "hub-t3"));
    let t3_row = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t3")
        .unwrap()
        .clone();
    assert_eq!(
        m.item_read_done(
            &read,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t3_row,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    assert_eq!(m.select_task_line(t3_line), Effect::None, "detail cached");

    // Claim open task hub-t3.
    let Effect::Run(job) = m.claim_task("builder@hub") else {
        panic!("expected claim job");
    };
    assert_eq!(
        job.command.line(),
        "agent task claim --as=builder@hub -- hub-t3"
    );
    let _ = m.finished(job.clone(), ok(&job.command, "claimed"));
    m.dismiss();

    // Block hub-t3 with reason.
    let Effect::Run(job) = m.block_task("waiting on hub-d1") else {
        panic!("expected block job");
    };
    assert_eq!(
        job.command.line(),
        "agent task block '--reason=waiting on hub-d1' -- hub-t3"
    );
    let _ = m.finished(job.clone(), ok(&job.command, "blocked"));
    m.dismiss();

    // Cancel asks for confirmation first (requires resolution).
    assert_eq!(
        m.update_task_state("cancelled", "superseded", ""),
        Effect::None
    );
    let Some(Dialog::Confirm(c)) = &m.dialog else {
        panic!("expected cancel confirm");
    };
    assert_eq!(
        c.command.line(),
        "agent task update --state=cancelled --resolution=superseded -- hub-t3"
    );
    m.dismiss();

    // Selecting active task hub-t1 allows release and done (with resolution).
    let t1_line = m
        .task_lines
        .iter()
        .position(|l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"))
        .unwrap();
    let _ = m.select_task_line(t1_line);
    let Effect::Run(job) = m.release_task("") else {
        panic!("expected release job");
    };
    assert_eq!(job.command.line(), "agent task update --release -- hub-t1");
    let _ = m.finished(job.clone(), ok(&job.command, "released"));
    m.dismiss();

    let Effect::Run(job) = m.done_task("shipped in abc") else {
        panic!("expected done task job");
    };
    assert_eq!(
        job.command.line(),
        "agent task done '--resolution=shipped in abc' -- hub-t1"
    );
    let _ = m.finished(job.clone(), ok(&job.command, "done"));
    m.dismiss();
}

#[test]
fn task_draft_inputs_clear_when_selection_changes() {
    let mut m = model();

    let t1_line = m
        .task_lines
        .iter()
        .position(|l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"))
        .unwrap();
    let t2_line = m
        .task_lines
        .iter()
        .position(|l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t2"))
        .unwrap();
    let _ = m.select_task_line(t1_line);
    m.set_task_block_reason("waiting on review");
    // Re-selecting the same task keeps the draft.
    let _ = m.select_task_line(t1_line);
    assert_eq!(m.task_block_reason, "waiting on review");
    // Selecting a different task clears the draft.
    let _ = m.select_task_line(t2_line);
    assert_eq!(m.task_block_reason, "");

    // If the selected task vanishes on reload, drafts clear too.
    m.set_task_block_reason("temporary");
    let mut gone = m.view.clone();
    gone.tasks.clear();
    m.set_view(gone, now());
    assert_eq!(m.selected_task, None);
    assert_eq!(m.task_block_reason, "");
}

#[test]
fn model_keeps_departed_rows_apart_from_live_rows_and_running_counts() {
    let mut m = following();
    let running_before = m.running_agents_count();
    let live_before = m.live_agents("hub").len();
    assert!(m.departed_agents("hub").is_empty());

    // Inject a departed row (including one with non-ended status) into hub's view.
    let mut v = m.view.clone();
    v.hosts[0].agents.push(AgentRow {
        name: "gone".into(),
        backend: "claude".into(),
        status: "ended".into(),
        end_reason: "closed".into(),
        ended_at: "2026-12-04T10:00:00Z".into(),
        live: false,
        attached: Some(false),
        resumable: false,
        ..Default::default()
    });
    v.hosts[0].agents.push(AgentRow {
        name: "gone-stale-status".into(),
        backend: "agy".into(),
        status: "processing".into(),
        ended_at: "2026-12-04T10:05:00Z".into(),
        live: false,
        attached: Some(false),
        resumable: false,
        ..Default::default()
    });
    m.set_view(v, now());

    assert_eq!(m.live_agents("hub").len(), live_before);
    assert_eq!(m.departed_agents("hub").len(), 2);
    assert_eq!(
        m.running_agents_count(),
        running_before,
        "departed rows must never count as running"
    );
    assert!(
        !m.agent_lines.iter().any(|l| matches!(
            l,
            AgentLine::Agent { host, agent, .. }
                if matches!(m.view.hosts[*host].agents[*agent].name.as_str(), "gone" | "gone-stale-status")
        )),
        "departed rows must not appear in agent_lines"
    );
    let gone = m.find_departed_agent("hub", "gone").unwrap();
    assert!(!gone.live && !gone.ended_at.is_empty() && !gone.resumable);
    // Recorded-ended agent (`builder`) stays live, NOT departed.
    assert!(m.find_departed_agent("hub", "builder").is_none());
    assert!(
        m.live_agents("hub")
            .iter()
            .any(|a| a.name == "builder" && a.live && a.status == "ended")
    );

    // Late status event or message event for a departed agent must NOT mutate or revive it.
    let _ = m.on_bus(&status("hub", "gone", "PreToolUse"));
    let gone_after = m.find_departed_agent("hub", "gone").unwrap();
    assert!(!gone_after.live && gone_after.status == "ended");

    let late_msg = BusLine::Message(MessageLine {
        r#type: String::new(),
        id: 999,
        msg: "hub:999".into(),
        origin: "hub".into(),
        from: "lead@hub".into(),
        to: "gone@hub".into(),
        at: agent_manage::Time::parse_rfc3339("2026-12-04T10:10:00Z").unwrap(),
        state: "held".into(),
        via: "local".into(),
        preview: "too late".into(),
    });
    assert_eq!(m.on_bus(&late_msg), Effect::None);
    assert_eq!(m.find_departed_agent("hub", "gone").unwrap().held, 0);

    // Removing a selected live agent flips it to departed, removes it from agent_lines,
    // and clears selected_agent.
    let lead_line = m
        .agent_lines
        .iter()
        .position(|l| {
            matches!(l, AgentLine::Agent { host, agent, .. } if m.view.hosts[*host].agents[*agent].name == "lead")
        })
        .unwrap();
    let _ = m.select_agent_line(lead_line);
    assert_eq!(
        m.selected_agent.as_ref().map(|k| k.name.as_str()),
        Some("lead")
    );
    let removed = BusLine::Agent {
        host: "hub".into(),
        agent: "lead".into(),
        change: "removed".into(),
        reason: "cleanup".into(),
    };
    let _ = m.on_bus(&removed);
    assert_eq!(m.selected_agent, None);
    assert!(!m.live_agents("hub").iter().any(|a| a.name == "lead"));
    let dep_lead = m.find_departed_agent("hub", "lead").unwrap();
    assert!(!dep_lead.live && dep_lead.attached == Some(false) && !dep_lead.resumable);
}

#[test]
fn departed_reads_run_only_on_full_and_removed_and_routine_reads_keep_departed() {
    let mut m = following();
    let mut v = m.view.clone();
    v.hosts[0].agents.push(AgentRow {
        name: "gone".into(),
        backend: "claude".into(),
        status: "ended".into(),
        end_reason: "closed".into(),
        ended_at: "2026-12-04T10:00:00Z".into(),
        live: false,
        attached: Some(false),
        resumable: false,
        ..Default::default()
    });
    v.hosts[0].departed_omitted = 4;
    m.set_view(v, now());

    // 1. Stop, SessionStart, and waiting status reads all have departed == false,
    //    and merging their live-only replies preserves existing departed rows and omitted count.
    for ev in [
        status("hub", "lead", "Stop"),
        status("hub", "lead", "SessionStart"),
        BusLine::Status(crate::follow::StatusEvent {
            host: "hub".into(),
            agent: "lead".into(),
            status: "waiting".into(),
            event: "PermissionRequest".into(),
            ..Default::default()
        }),
    ] {
        let r = one_read(m.on_bus(&ev));
        assert!(
            !r.departed,
            "routine status/turn read must not ask for --departed: {ev:?} -> {r:?}"
        );
        let mut reply = m.view.clone();
        reply.hosts[0].agents.retain(|a| a.live);
        reply.hosts[0].departed_omitted = 0;
        let _ = m.host_read_done(&r, Ok(reply), now());
        assert!(
            m.find_departed_agent("hub", "gone").is_some(),
            "routine read must keep existing departed rows"
        );
        assert_eq!(m.view.hosts[0].departed_omitted, 4);
    }

    // 2. Spawning an agent whose name was departed has departed == false and drops the
    //    stale departed row for that name once the live agent appears.
    let spawn_read = one_read(m.on_bus(&BusLine::Agent {
        host: "hub".into(),
        agent: "gone".into(),
        change: "spawned".into(),
        reason: String::new(),
    }));
    assert!(!spawn_read.departed);
    let mut live_again = m.view.clone();
    live_again.hosts[0].agents.retain(|a| a.live);
    live_again.hosts[0].agents.push(AgentRow {
        name: "gone".into(),
        backend: "claude".into(),
        status: "idle".into(),
        live: true,
        attached: Some(true),
        ..Default::default()
    });
    let _ = m.host_read_done(&spawn_read, Ok(live_again), now());
    assert!(m.find_departed_agent("hub", "gone").is_none());
    assert!(
        m.live_agents("hub")
            .iter()
            .any(|a| a.name == "gone" && a.live)
    );

    // 3. `removed` asks with departed == true and replaces departed rows + omitted count.
    let rem_read = one_read(m.on_bus(&BusLine::Agent {
        host: "hub".into(),
        agent: "gone".into(),
        change: "removed".into(),
        reason: "cleanup".into(),
    }));
    assert!(rem_read.departed, "removed event must set departed = true");
    let mut dep_reply = m.view.clone();
    dep_reply.hosts[0].agents.retain(|a| a.name != "gone");
    dep_reply.hosts[0].agents.push(AgentRow {
        name: "gone".into(),
        backend: "claude".into(),
        status: "ended".into(),
        end_reason: "closed".into(),
        ended_at: "2026-12-05T01:00:00Z".into(),
        live: false,
        attached: Some(false),
        resumable: false,
        ..Default::default()
    });
    dep_reply.hosts[0].departed_omitted = 6;
    let _ = m.host_read_done(&rem_read, Ok(dep_reply), now());
    assert_eq!(
        m.find_departed_agent("hub", "gone")
            .unwrap()
            .ended_at
            .as_str(),
        "2026-12-05T01:00:00Z"
    );
    assert_eq!(m.view.hosts[0].departed_omitted, 6);

    // 4. `removed` arriving while a routine read is in flight queues stale_departed, so the
    //    drained follow-up HostRead asks with departed == true.
    let in_flight = one_read(m.on_bus(&status("hub", "lead", "Stop")));
    assert!(!in_flight.departed);
    assert_eq!(
        m.on_bus(&BusLine::Agent {
            host: "hub".into(),
            agent: "lead".into(),
            change: "removed".into(),
            reason: "cleanup".into(),
        }),
        Effect::None
    );
    let mut live_only = m.view.clone();
    live_only.hosts[0].agents.retain(|a| a.live);
    let follow_up = one_read(m.host_read_done(&in_flight, Ok(live_only), now()));
    assert!(
        follow_up.departed,
        "follow-up after queued removed must set departed = true"
    );
}
