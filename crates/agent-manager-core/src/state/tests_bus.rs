use super::test_support::*;
use super::*;
use crate::follow::BusLine;
use agent_manage::{FrictionRow, HostView, MessageLine};

#[test]
fn an_in_turn_status_line_updates_its_row_and_reads_nothing() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
        a.session_id = "s1".into();
        a.end_reason = "quit".into();
    }
    let line = status(&host, &agent, "PreToolUse");
    assert_eq!(m.on_bus(&line), Effect::None);
    let a = agent_row(&m, &host, &agent);
    assert_eq!(
        (a.status.as_str(), a.detail.as_str(), a.tool.as_str()),
        ("processing", "Bash: ls", "Bash")
    );
    assert_eq!(
        a.end_reason, "",
        "an agent back at work is no longer ended (quit)"
    );
    assert_eq!(a.since, "2026-12-03T15:00:00-06:00");
    assert_eq!(a.status_at, "2026-12-03T15:00:00-06:00");
    assert_eq!(a.event, "PreToolUse");
    assert!(!m.reads.busy());
}

#[test]
fn stop_and_session_start_read_wanted_slices_fresh_while_user_prompt_stays_in_place() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let sid = agent_row(&m, &host, &agent).session_id.clone();
    assert!(!sid.is_empty());

    // UserPromptSubmit moves agent and session to processing in place without a host read.
    let prompt = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "processing".into(),
        event: "UserPromptSubmit".into(),
        at: "2026-12-04T10:01:00Z".into(),
        ..Default::default()
    });
    assert_eq!(m.on_bus(&prompt), Effect::None);
    assert_eq!(agent_row(&m, &host, &agent).status, "processing");
    assert_eq!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.session_id == sid)
            .unwrap()
            .status,
        "processing"
    );
    assert!(!m.reads.busy());

    // Stop updates agent/session status immediately AND triggers a fresh read of wanted slices
    // so turn-end token counts stay fresh.
    let stop = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "idle".into(),
        event: "Stop".into(),
        at: "2026-12-04T10:02:00Z".into(),
        ..Default::default()
    });
    let read = one_read(m.on_bus(&stop));
    assert_eq!(read.host, host);
    assert_eq!(read.slices, Slice::HOST_ALL.to_vec());
    assert!(read.fresh, "Stop read must bypass manage cache");
    let a = agent_row(&m, &host, &agent);
    assert_eq!((a.status.as_str(), a.event.as_str()), ("idle", "Stop"));
    assert_eq!(a.tool_input, "");
    assert_eq!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.session_id == sid)
            .unwrap()
            .status,
        "idle"
    );
    assert_eq!(
        m.host_read_done(&read, Ok(host_view(&host)), now()),
        Effect::None
    );

    // SessionStart updates session_id/transcript in place and reads only wanted slices (fresh).
    m.set_wanted_slices([Slice::Agents]);
    let start = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "idle".into(),
        event: "SessionStart".into(),
        session_id: "sess-fresh-1".into(),
        transcript: "/home/user/.claude/projects/shop/sess-fresh-1.jsonl".into(),
        at: "2026-12-04T10:03:00Z".into(),
        ..Default::default()
    });
    let read = one_read(m.on_bus(&start));
    assert_eq!(read.host, host);
    assert_eq!(read.slices, vec![Slice::Agents]);
    assert!(read.fresh, "SessionStart read must bypass manage cache");
    let a = agent_row(&m, &host, &agent);
    assert_eq!(a.session_id, "sess-fresh-1");
    assert_eq!(
        a.transcript,
        "/home/user/.claude/projects/shop/sess-fresh-1.jsonl"
    );
    assert_eq!(a.harness, "claude");
}

#[test]
fn waiting_status_reads_agents_slice_fresh_and_leaving_waiting_clears_tool_input() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let sid = agent_row(&m, &host, &agent).session_id.clone();

    // PermissionRequest / waiting reads only Slice::Agents (fresh) for redacted tool_input.
    let waiting = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "waiting".into(),
        event: "PermissionRequest".into(),
        tool: "Bash".into(),
        detail: "permission: Bash".into(),
        at: "2026-12-04T10:00:00Z".into(),
        ..Default::default()
    });
    let read = one_read(m.on_bus(&waiting));
    assert_eq!(read.host, host);
    assert_eq!(read.slices, vec![Slice::Agents]);
    assert!(read.fresh);
    assert_eq!(agent_row(&m, &host, &agent).status, "waiting");
    assert_eq!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.session_id == sid)
            .unwrap()
            .status,
        "waiting"
    );

    let mut hv = host_view(&host);
    hv.hosts[0].retain_slices(&[Slice::Agents]);
    hv.hosts[0]
        .agents
        .iter_mut()
        .find(|a| a.name == agent)
        .unwrap()
        .tool_input = r#"{"command":"echo [redacted: token]"}"#.into();
    assert_eq!(m.host_read_done(&read, Ok(hv), now()), Effect::None);
    assert!(
        agent_row(&m, &host, &agent)
            .tool_input
            .contains("[redacted:")
    );

    // Moving back to processing clears tool_input in place without another read.
    assert_eq!(m.on_bus(&status(&host, &agent, "PreToolUse")), Effect::None);
    assert_eq!(agent_row(&m, &host, &agent).tool_input, "");
}

#[test]
fn held_count_follows_message_events_in_place() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        h.agents.iter_mut().find(|a| a.name == agent).unwrap().held = 0;
    }
    let mk = |id: i64, n: i64, state: &str, at: &str| {
        BusLine::Message(MessageLine {
            r#type: String::new(),
            id,
            msg: format!("{host}:{n}"),
            origin: host.clone(),
            from: format!("lead@{host}"),
            to: format!("{agent}@{host}"),
            at: agent_manage::Time::parse_rfc3339(at).unwrap(),
            state: state.into(),
            via: "local".into(),
            preview: "hi".into(),
        })
    };

    assert_eq!(
        m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 1);
    // Duplicate held event for the same msg does not double-count.
    assert_eq!(
        m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 1);

    assert_eq!(
        m.on_bus(&mk(11, 2, "held", "2026-12-04T10:00:01Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 2);

    // Delivering msg 1 decrements held; replaying delivered or older held does not change it.
    assert_eq!(
        m.on_bus(&mk(12, 1, "delivered", "2026-12-04T10:00:02Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 1);
    assert_eq!(
        m.on_bus(&mk(12, 1, "delivered", "2026-12-04T10:00:02Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 1);
    assert_eq!(
        m.on_bus(&mk(10, 1, "held", "2026-12-04T10:00:00Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 1);

    // Unsending msg 2 drops held to 0; extra unsent/delivered clamps at 0.
    assert_eq!(
        m.on_bus(&mk(13, 2, "unsent", "2026-12-04T10:00:03Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 0);
    assert_eq!(
        m.on_bus(&mk(14, 99, "delivered", "2026-12-04T10:00:04Z")),
        Effect::None
    );
    assert_eq!(agent_row(&m, &host, &agent).held, 0);
}

#[test]
fn session_or_transcript_change_in_place_zeroes_size_and_mtime() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
        a.session_id = "s-old".into();
        a.transcript = "/tmp/s-old.jsonl".into();
        a.transcript_size = 8192;
        a.transcript_mtime = "2026-12-04T09:00:00Z".into();
    }
    // Unchanged session/transcript keeps existing size and mtime.
    let same = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "processing".into(),
        event: "PreToolUse".into(),
        session_id: "s-old".into(),
        transcript: "/tmp/s-old.jsonl".into(),
        at: "2026-12-04T10:00:00Z".into(),
        ..Default::default()
    });
    assert_eq!(m.on_bus(&same), Effect::None);
    assert_eq!(agent_row(&m, &host, &agent).transcript_size, 8192);
    assert_eq!(
        agent_row(&m, &host, &agent).transcript_mtime,
        "2026-12-04T09:00:00Z"
    );

    // Changing session_id zeroes transcript_size and clears transcript_mtime.
    let new_session = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "processing".into(),
        event: "PreToolUse".into(),
        session_id: "s-new".into(),
        transcript: "/tmp/s-new.jsonl".into(),
        at: "2026-12-04T10:01:00Z".into(),
        ..Default::default()
    });
    assert_eq!(m.on_bus(&new_session), Effect::None);
    let a = agent_row(&m, &host, &agent);
    assert_eq!(a.session_id, "s-new");
    assert_eq!(a.transcript, "/tmp/s-new.jsonl");
    assert_eq!(a.transcript_size, 0);
    assert_eq!(a.transcript_mtime, "");

    // Changing only transcript path also zeroes size and mtime.
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
        a.transcript_size = 4096;
        a.transcript_mtime = "2026-12-04T10:02:00Z".into();
    }
    let moved_transcript = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "processing".into(),
        event: "PostToolUse".into(),
        session_id: "s-new".into(),
        transcript: "/tmp/s-new-2.jsonl".into(),
        at: "2026-12-04T10:03:00Z".into(),
        ..Default::default()
    });
    assert_eq!(m.on_bus(&moved_transcript), Effect::None);
    let a = agent_row(&m, &host, &agent);
    assert_eq!(a.transcript, "/tmp/s-new-2.jsonl");
    assert_eq!(a.transcript_size, 0);
    assert_eq!(a.transcript_mtime, "");
}

#[test]
fn sessions_wanted_without_agents_updates_in_place_without_heavy_read() {
    let mut m = Model::with_slices([Slice::Sessions]);
    let Effect::Refresh { slices, fresh } = m.start_follow() else {
        panic!("expected refresh");
    };
    assert_eq!(slices, vec![Slice::Sessions]);
    assert!(fresh);
    let read = m.begin_refresh_with(&slices, fresh).unwrap();
    let mut v = quiet_view();
    for h in &mut v.hosts {
        h.retain_slices(&[Slice::Sessions]);
    }
    assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);

    // Pick an owned live session from the loaded sessions-only view.
    let (host, agent, sid) = {
        let h = m
            .view
            .hosts
            .iter()
            .find(|h| h.reachable && !h.sessions.is_empty())
            .unwrap();
        assert!(h.agents.is_empty(), "agents slice was not loaded");
        let s = h
            .sessions
            .iter()
            .find(|s| !s.agent.is_empty() && !s.session_id.is_empty())
            .unwrap();
        (h.host.clone(), s.agent.clone(), s.session_id.clone())
    };

    // Tool-level hooks and UserPromptSubmit update the SessionRow by session_id in place.
    let hook = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "processing".into(),
        event: "PreToolUse".into(),
        session_id: sid.clone(),
        at: "2026-12-04T10:00:00Z".into(),
        ..Default::default()
    });
    assert_eq!(m.on_bus(&hook), Effect::None);
    let s = m
        .view
        .hosts
        .iter()
        .find(|h| h.host == host)
        .unwrap()
        .sessions
        .iter()
        .find(|s| s.session_id == sid)
        .unwrap();
    assert_eq!(s.status, "processing");
    assert!(!m.reads.busy());

    // Stop still refreshes only Slice::Sessions (fresh) for turn-end token counts.
    let stop = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent,
        status: "idle".into(),
        event: "Stop".into(),
        session_id: sid,
        at: "2026-12-04T10:01:00Z".into(),
        ..Default::default()
    });
    let hr = one_read(m.on_bus(&stop));
    assert_eq!(hr.host, host);
    assert_eq!(hr.slices, vec![Slice::Sessions]);
    assert!(hr.fresh);
}

#[test]
fn status_events_never_clear_live_only_agent_removed_does() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        h.agents.iter_mut().find(|a| a.name == agent).unwrap().live = true;
    }
    // SessionEnd / status="ended" must not flip live to false.
    let end = BusLine::Status(crate::follow::StatusEvent {
        host: host.clone(),
        agent: agent.clone(),
        status: "ended".into(),
        end_reason: "quit".into(),
        event: "SessionEnd".into(),
        at: "2026-12-04T10:00:00Z".into(),
        ..Default::default()
    });
    let read = one_read(m.on_bus(&end));
    assert!(
        agent_row(&m, &host, &agent).live,
        "status event must never clear live"
    );
    let mut hv = host_view(&host);
    hv.hosts[0]
        .agents
        .iter_mut()
        .find(|a| a.name == agent)
        .unwrap()
        .live = true;
    assert_eq!(m.host_read_done(&read, Ok(hv), now()), Effect::None);

    // Agent removed clears live immediately.
    let removed = BusLine::Agent {
        host: host.clone(),
        agent: agent.clone(),
        change: "removed".into(),
        reason: "cleanup".into(),
    };
    let read = one_read(m.on_bus(&removed));
    assert_eq!(read.host, host);
    assert!(
        !agent_row(&m, &host, &agent).live,
        "agent removed clears live"
    );
}

#[test]
fn selective_refresh_on_changed_event() {
    let mut m = following();
    let orig_agents = m.view.hosts[0].agents.clone();
    let orig_sessions = m.view.hosts[0].sessions.clone();
    let orig_history = m.view.hosts[0].history.clone();

    // friction change refreshes ONLY Slice::Friction on hub.
    let r = one_read(m.on_bus(&changed("hub", "friction")));
    assert_eq!(r.host, "hub");
    assert_eq!(r.slices, vec![Slice::Friction]);

    let mut partial = host_view("hub");
    partial.hosts[0].retain_slices(&[Slice::Friction]);
    partial.hosts[0].friction = vec![FrictionRow {
        id: 99,
        kind: "bug".into(),
        status: "open".into(),
        summary: "new friction".into(),
        ..FrictionRow::default()
    }];
    assert_eq!(m.host_read_done(&r, Ok(partial), now()), Effect::None);
    assert_eq!(m.view.hosts[0].friction.len(), 1);
    assert_eq!(m.view.hosts[0].friction[0].id, 99);
    assert_eq!(m.view.hosts[0].agents, orig_agents, "agents preserved");
    assert_eq!(
        m.view.hosts[0].sessions, orig_sessions,
        "sessions preserved"
    );
    assert_eq!(m.view.hosts[0].history, orig_history, "history preserved");

    // history change refreshes ONLY Slice::History.
    let r = one_read(m.on_bus(&changed("hub", "history")));
    assert_eq!(r.slices, vec![Slice::History]);
    m.host_read_done(&r, Ok(host_view("hub")), now());

    // tasks with empty id refreshes the fleet Tasks slice AND the compat Friction host slice when both are wanted.
    let tasks_and_fric = m.on_bus(&changed("hub", "tasks"));
    assert_eq!(
        refresh_effects(&tasks_and_fric),
        vec![(vec![Slice::Tasks], true)]
    );
    assert_eq!(read_hosts(&tasks_and_fric), vec!["hub"]);
    let Effect::Batch(parts) = tasks_and_fric else {
        panic!("expected Batch(Refresh(Tasks), ReadHosts(Friction)), got {tasks_and_fric:?}");
    };
    let fric_read = parts
        .into_iter()
        .find_map(|e| match e {
            Effect::ReadHosts(mut rs) => Some(rs.remove(0)),
            _ => None,
        })
        .expect("expected Friction host read");
    assert_eq!(fric_read.slices, vec![Slice::Friction]);
    m.host_read_done(&fric_read, Ok(host_view("hub")), now());

    // Without Slice::Friction wanted, tasks refreshes ONLY Slice::Tasks.
    m.unwant_slice(Slice::Friction);
    assert_eq!(
        m.on_bus(&changed("hub", "tasks")),
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: true,
        }
    );

    // roster is opt-in (ignored until wanted), and unknown kinds trigger no read.
    for what in ["roster", "future_kind"] {
        assert_eq!(m.on_bus(&changed("hub", what)), Effect::None, "{what}");
    }
    // Once Slice::Roster is wanted, changed(roster) triggers a host read for Roster.
    assert_eq!(
        m.want_slice(Slice::Roster),
        Effect::Refresh {
            slices: vec![Slice::Roster],
            fresh: false,
        }
    );
    let roster_read = one_read(m.on_bus(&changed("hub", "roster")));
    assert_eq!(roster_read.host, "hub");
    assert_eq!(roster_read.slices, vec![Slice::Roster]);
    // Merging a Roster read updates hv.roster without dropping existing agents.
    let before_agents = m.view.hosts[0].agents.len();
    m.host_read_done(
        &roster_read,
        Ok(View {
            host: "hub".to_string(),
            hosts: vec![HostView {
                host: "hub".to_string(),
                reachable: true,
                slices: vec![Slice::Roster],
                roster: Some(agent_manage::RosterView {
                    harnesses: vec!["claude".to_string(), "shell".to_string()],
                    ..Default::default()
                }),
                bus_instance: "bus-r1".to_string(),
                host_ver: 50,
                ..HostView::default()
            }],
            ..View::default()
        }),
        now(),
    );
    assert_eq!(m.view.hosts[0].agents.len(), before_agents);
    assert_eq!(
        m.view.hosts[0]
            .roster
            .as_ref()
            .map(|r| r.harnesses.as_slice()),
        Some(&["claude".to_string(), "shell".to_string()][..])
    );
    // Versioned changed(roster) at <= 50 is skipped; at 51 triggers a Roster read.
    let ev_stale = agent_wire::KindedEvent::Changed(agent_wire::ChangedEvent {
        host: "hub".to_string(),
        what: "roster".to_string(),
        id: "config".to_string(),
        at: agent_wire::Time::default(),
    });
    assert_eq!(m.on_event_at(&ev_stale, "bus-r1", 50), Effect::None);
    let r_next = one_read(m.on_event_at(&ev_stale, "bus-r1", 51));
    assert_eq!(r_next.host, "hub");
    assert_eq!(r_next.slices, vec![Slice::Roster]);
    // Clear pending read before subsequent checks.
    m.host_read_done(&r_next, Err("cancelled".to_string()), now());

    // When only Agents is wanted (wall default), friction, history, and tasks
    // changes do nothing.
    m.set_wanted_slices([Slice::Agents]);
    assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
    assert_eq!(m.on_bus(&changed("hub", "history")), Effect::None);
    assert_eq!(m.on_bus(&changed("hub", "tasks")), Effect::None);
    assert_eq!(
        m.on_bus(&BusLine::Changed {
            host: "hub".into(),
            what: "tasks".into(),
            id: "hub-t1".into(),
        }),
        Effect::None
    );
    let r = one_read(m.on_bus(&BusLine::Agent {
        host: "hub".into(),
        agent: "new-helper".into(),
        change: "spawned".into(),
        reason: String::new(),
    }));
    assert_eq!(r.slices, vec![Slice::Agents]);
}

#[test]
fn start_follow_and_stop_follow_control_reads_and_slices() {
    let mut m = Model::new();
    assert!(!m.follow);
    assert_eq!(m.following, Follow::Off);
    assert_eq!(m.wanted_slices_vec(), vec![Slice::Agents]);
    assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);

    // Starting follow requests a fresh Connected-style read of only active slices.
    assert_eq!(
        m.start_follow(),
        Effect::Refresh {
            slices: vec![Slice::Agents],
            fresh: true,
        }
    );
    assert!(m.follow);
    assert_eq!(m.following, Follow::On);
    let read = m.begin_refresh_with(&[Slice::Agents], true).unwrap();
    assert!(read.fresh);
    let mut agents_only = quiet_view();
    for h in &mut agents_only.hosts {
        h.retain_slices(&[Slice::Agents]);
    }
    assert_eq!(
        m.full_read_done(&read, Ok(agents_only), now()),
        Effect::None
    );

    // Opening the Sessions tab adds Slice::Sessions and fetches only Sessions (cached OK).
    assert_eq!(
        m.want_slice(Slice::Sessions),
        Effect::Refresh {
            slices: vec![Slice::Sessions],
            fresh: false,
        }
    );
    let s_read = m.begin_refresh(&[Slice::Sessions]).unwrap();
    assert!(!s_read.fresh, "plain refresh uses reply cache");
    let mut sess_only = quiet_view();
    for h in &mut sess_only.hosts {
        h.retain_slices(&[Slice::Sessions]);
    }
    assert_eq!(
        m.full_read_done(&s_read, Ok(sess_only), now()),
        Effect::None
    );
    assert!(!m.view.hosts[0].agents.is_empty(), "agents kept");
    assert!(!m.view.hosts[0].sessions.is_empty(), "sessions merged");
    // Wanting an already-loaded slice is a no-op.
    assert_eq!(m.want_slice(Slice::Sessions), Effect::None);

    // Closing the Sessions tab drops it; re-opening it refreshes it.
    m.unwant_slice(Slice::Sessions);
    assert_eq!(
        m.on_bus(&BusLine::Session {
            host: "hub".into(),
            agent: None,
            harness: "claude".into(),
            session_id: "brand-new".into(),
            event: "SessionStart".into(),
            status: "idle".into(),
        }),
        Effect::None
    );
    assert_eq!(
        m.want_slice(Slice::Sessions),
        Effect::Refresh {
            slices: vec![Slice::Sessions],
            fresh: false,
        }
    );

    // Stopping follow prevents an in-flight read from cascading follow-up reads.
    let inflight = m.begin_refresh(&[Slice::Agents]).unwrap();
    assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
    m.stop_follow();
    assert!(!m.follow);
    assert_eq!(m.following, Follow::Off);
    assert_eq!(
        m.full_read_done(&inflight, Ok(quiet_view()), now()),
        Effect::None
    );
    assert_eq!(m.on_bus(&changed("hub", "")), Effect::None);
}

#[test]
fn overlapping_full_read_keeps_newer_slice_read() {
    let mut m = following();

    // Overlapping full read (seq N) and newer friction read (seq N+1):
    // full read landing later updates Agents but keeps the newer Friction.
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    let f_read = m.start_host_read("hub", &[Slice::Friction], false);
    let mut f_view = host_view("hub");
    f_view.hosts[0].retain_slices(&[Slice::Friction]);
    f_view.hosts[0].friction = vec![FrictionRow {
        id: 88,
        summary: "newer friction".into(),
        ..FrictionRow::default()
    }];
    assert_eq!(m.host_read_done(&f_read, Ok(f_view), now()), Effect::None);

    let mut full_v = quiet_view();
    full_v.hosts[0].agents.truncate(1);
    full_v.hosts[0].friction.clear();
    assert_eq!(m.full_read_done(&full, Ok(full_v), now()), Effect::None);
    assert_eq!(
        m.view.hosts[0].agents.len(),
        1,
        "agents updated from full read"
    );
    assert_eq!(
        m.view.hosts[0].friction.len(),
        1,
        "newer friction preserved"
    );
    assert_eq!(m.view.hosts[0].friction[0].id, 88);
}

#[test]
fn message_backlog_and_live_events_deduplicate_by_msg_key() {
    let mut m = Model::with_slices([Slice::Agents]);
    let _ = m.start_follow();
    let read = m.begin_refresh(&[Slice::Agents]).unwrap();
    let mut v = quiet_view();
    v.hosts[0].messages = vec![
        MessageLine {
            r#type: String::new(),
            id: 1,
            msg: "hub:1".into(),
            origin: "hub".into(),
            from: "lead@hub".into(),
            to: "builder@hub".into(),
            at: agent_manage::Time::parse_rfc3339("2026-12-04T10:00:00Z").unwrap(),
            state: "held".into(),
            via: "local".into(),
            preview: "build it".into(),
        },
        MessageLine {
            r#type: String::new(),
            id: 2,
            msg: "hub:1".into(),
            origin: "hub".into(),
            from: "lead@hub".into(),
            to: "builder@hub".into(),
            at: agent_manage::Time::parse_rfc3339("2026-12-04T10:00:05Z").unwrap(),
            state: "delivered".into(),
            via: "local".into(),
            preview: "build it".into(),
        },
    ];
    assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);
    assert_eq!(m.host_messages("hub").len(), 1);
    assert_eq!(m.host_messages("hub")[0].state, "delivered");
    assert_eq!(m.host_messages("phone").len(), 1);
    let first = m.take_messages();
    assert_eq!(
        first.len(),
        2,
        "one deduplicated hub msg plus one phone msg"
    );
    assert_eq!((first[0].0.msg.as_str(), first[0].1), ("hub:1", false));
    assert_eq!((first[1].0.msg.as_str(), first[1].1), ("phone:1", false));

    // Live message arrives, followed by its delivered step and a repeat in a refresh.
    let held = MessageLine {
        r#type: String::new(),
        id: 3,
        msg: "hub:2".into(),
        origin: "phone".into(),
        from: "phone-shell@phone".into(),
        to: "lead@hub".into(),
        at: agent_manage::Time::parse_rfc3339("2026-12-04T10:01:00Z").unwrap(),
        state: "held".into(),
        via: "bus".into(),
        preview: "ping".into(),
    };
    let delivered = MessageLine {
        id: 4,
        state: "delivered".into(),
        at: agent_manage::Time::parse_rfc3339("2026-12-04T10:01:02Z").unwrap(),
        ..held.clone()
    };
    assert_eq!(m.on_bus(&BusLine::Message(held)), Effect::None);
    assert_eq!(m.on_bus(&BusLine::Message(delivered.clone())), Effect::None);
    assert!(!m.reads.busy());
    assert_eq!(m.host_messages("hub").len(), 2);
    assert_eq!(m.host_messages("hub")[1].state, "delivered");

    let live = m.take_messages();
    assert_eq!(live.len(), 1);
    assert_eq!((live[0].0.msg.as_str(), live[0].1), ("hub:2", true));

    // A subsequent host read repeating hub:2 produces no duplicate emission.
    let r = m.start_host_read("hub", &[Slice::Agents], false);
    let mut hv = host_view("hub");
    hv.hosts[0].retain_slices(&[Slice::Agents]);
    hv.hosts[0].messages = vec![delivered];
    assert_eq!(m.host_read_done(&r, Ok(hv), now()), Effect::None);
    assert!(m.take_messages().is_empty());
}

#[test]
fn a_non_in_place_event_or_unknown_agent_reads_that_host_once_more_at_most() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let first = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    assert_eq!(first.slices, vec![Slice::Agents, Slice::Sessions]);
    // More changes while it runs wait for it, then one more read covers them all.
    assert_eq!(
        m.on_bus(&status(&host, "newcomer", "PreToolUse")),
        Effect::None
    );
    assert_eq!(m.on_bus(&changed(&host, "friction")), Effect::None);
    let second = one_read(m.host_read_done(&first, Ok(host_view(&host)), now()));
    assert!(second.seq > first.seq);
    assert!(second.fresh);
    assert_eq!(
        second.slices,
        vec![Slice::Agents, Slice::Sessions, Slice::Friction]
    );
    assert_eq!(
        m.host_read_done(&second, Ok(host_view(&host)), now()),
        Effect::None
    );
    assert!(!m.reads.busy() && m.reads.stale.is_empty());
}
