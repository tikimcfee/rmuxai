use super::test_support::*;
use super::*;
use crate::follow::BusLine;
use agent_manage::HostView;

#[test]
fn a_host_read_replaces_only_that_host() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let others: Vec<HostView> = m
        .view
        .hosts
        .iter()
        .filter(|h| h.host != host)
        .cloned()
        .collect();
    let read = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    let mut v = host_view(&host);
    v.hosts[0].agents.clear();
    assert_eq!(m.host_read_done(&read, Ok(v), now()), Effect::None);
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    assert!(h.agents.is_empty());
    let rest: Vec<HostView> = m
        .view
        .hosts
        .iter()
        .filter(|h| h.host != host)
        .cloned()
        .collect();
    assert_eq!(rest, others);
}

#[test]
fn an_older_answer_never_overwrites_a_newer_one() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let old = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    // A person refreshes while that host read runs; the host changes again meanwhile.
    let full = m.begin_refresh(&Slice::ALL).expect("a whole read");
    assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
    let mut newer = quiet_view();
    newer
        .hosts
        .iter_mut()
        .find(|h| h.host == host)
        .unwrap()
        .agents
        .clear();
    // The whole view comes first: the host whose own read still runs waits for it.
    assert_eq!(m.full_read_done(&full, Ok(newer), now()), Effect::None);
    assert!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .agents
            .is_empty()
    );
    // The older host read lands after: dropped, and the change it missed is read now.
    let again = one_read(m.host_read_done(&old, Ok(host_view(&host)), now()));
    assert!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .agents
            .is_empty()
    );
    assert!(again.seq > full.seq);
}

#[test]
fn a_whole_view_older_than_a_host_answer_keeps_that_answer() {
    let mut m = following();
    let (host, _) = first_agent(&m);
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    // The host changes after the whole read started; that read runs once it's in…
    assert_eq!(m.on_bus(&changed(&host, "")), Effect::None);
    // …so drive one directly: a host read numbered after the whole one lands first.
    let read = m.start_host_read(&host, &Slice::ALL, false);
    m.reads.stale.remove(&host);
    let mut fresh = host_view(&host);
    fresh.hosts[0].agents.clear();
    assert_eq!(m.host_read_done(&read, Ok(fresh), now()), Effect::None);
    m.full_read_done(&full, Ok(quiet_view()), now());
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    assert!(
        h.agents.is_empty(),
        "the older whole view didn't put the old rows back"
    );
}

#[test]
fn a_new_connection_during_a_whole_read_reads_everything_after_it() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
    assert_eq!(
        m.full_read_done(&read, Ok(quiet_view()), now()),
        Effect::Refresh {
            slices: Slice::ALL.to_vec(),
            fresh: true,
        }
    );
    assert_eq!(
        m.on_bus(&BusLine::Connected),
        Effect::Refresh {
            slices: Slice::ALL.to_vec(),
            fresh: true,
        }
    );
}

#[test]
fn a_link_up_reads_only_a_host_not_shown_live() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    // Connecting names every live host during the first read.
    let v = quiet_view();
    let down: Vec<String> = v
        .hosts
        .iter()
        .filter(|h| !h.reachable)
        .map(|h| h.host.clone())
        .collect();
    for h in v
        .hosts
        .iter()
        .map(|h| h.host.clone())
        .chain(["elsewhere".to_string()])
    {
        assert_eq!(
            m.on_bus(&BusLine::Alive { host: h, up: true }),
            Effect::None
        );
    }
    let mut want: Vec<String> = down.clone();
    want.push("elsewhere".into());
    want.sort();
    assert_eq!(read_hosts(&m.full_read_done(&read, Ok(v), now())), want);
    // After it, a live host coming up (again) missed nothing.
    let (host, _) = first_agent(&m);
    assert_eq!(m.on_bus(&BusLine::Alive { host, up: true }), Effect::None);
}

#[test]
fn a_link_drop_marks_the_host_everywhere_and_outranks_a_running_read() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let running = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    assert_eq!(
        m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: false
        }),
        Effect::None
    );
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    assert!(!h.reachable);
    assert_eq!(
        m.agent_lines,
        agents::lines(&m.view, &m.agent_order),
        "the Agents page too"
    );
    assert_eq!(
        m.friction_lines,
        friction::lines(&m.view, &m.friction_order)
    );
    // The read that started before the drop answers live: its answer is older.
    assert_eq!(
        m.host_read_done(&running, Ok(host_view(&host)), now()),
        Effect::None
    );
    assert!(
        !m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .reachable
    );
    // The link coming back reads it.
    assert_eq!(
        read_hosts(&m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: true
        })),
        vec![host]
    );
}

#[test]
fn a_session_line_updates_known_sessions_in_place_and_reads_only_sessions_when_new() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let owned = BusLine::Session {
        host: host.clone(),
        agent: Some(agent),
        harness: "claude".into(),
        session_id: String::new(),
        event: "Stop".into(),
        status: "idle".into(),
    };
    assert_eq!(
        m.on_bus(&owned),
        Effect::None,
        "its own status line decides"
    );

    // An unowned session already in the view updates in place on Stop/UserPromptSubmit.
    let known_sid = m
        .view
        .hosts
        .iter()
        .find(|h| h.host == host)
        .unwrap()
        .sessions
        .iter()
        .find(|s| s.agent.is_empty() && s.status != "ended")
        .unwrap()
        .session_id
        .clone();
    let known_unowned = BusLine::Session {
        host: host.clone(),
        agent: None,
        harness: "claude".into(),
        session_id: known_sid.clone(),
        event: "UserPromptSubmit".into(),
        status: "processing".into(),
    };
    assert_eq!(m.on_bus(&known_unowned), Effect::None);
    assert_eq!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .sessions
            .iter()
            .find(|s| s.session_id == known_sid)
            .unwrap()
            .status,
        "processing"
    );

    // A brand-new unowned session reads ONLY Slice::Sessions for that host.
    let new_unowned = BusLine::Session {
        host: host.clone(),
        agent: None,
        harness: "claude".into(),
        session_id: "brand-new-sess".into(),
        event: "SessionStart".into(),
        status: "idle".into(),
    };
    let r = one_read(m.on_bus(&new_unowned));
    assert_eq!(r.host, host);
    assert_eq!(r.slices, vec![Slice::Sessions]);
}

#[test]
fn a_host_whose_read_fails_shows_why_and_is_not_read_on_every_line() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let read = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    assert_eq!(
        m.on_bus(&status(&host, "stranger", "PreToolUse")),
        Effect::None
    );
    assert_eq!(
        m.host_read_done(&read, Err("manage isn't allowed".into()), now()),
        Effect::None,
        "no read straight after a failure"
    );
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    assert!(!h.reachable && h.error == "manage isn't allowed");
    for _ in 0..3 {
        assert_eq!(
            m.on_bus(&status(&host, "stranger", "PreToolUse")),
            Effect::None
        );
    }
    // Another host's answer doesn't hide it.
    let other = m
        .view
        .hosts
        .iter()
        .find(|h| h.host != host)
        .unwrap()
        .host
        .clone();
    let r = one_read(m.on_bus(&changed(&other, "friction")));
    m.host_read_done(&r, Ok(host_view(&other)), now());
    assert!(
        !m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .reachable
    );
    // Its link coming up, or a person's refresh, reads it again.
    assert_eq!(
        read_hosts(&m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: true
        })),
        vec![host]
    );
}

#[test]
fn nothing_is_read_host_by_host_before_a_whole_view() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(
        m.full_read_done(&read, Err("bus: not running".into()), now()),
        Effect::None
    );
    // No host's answer has anywhere to go yet (and none may stand in for this host).
    for line in [
        changed("phone", "friction"),
        status("phone", "api", "PreToolUse"),
        BusLine::Alive {
            host: "phone".into(),
            up: true,
        },
    ] {
        assert_eq!(m.on_bus(&line), Effect::None, "{line:?}");
    }
    assert!(m.view.hosts.is_empty());
    assert_eq!(m.load_error.as_deref(), Some("bus: not running"));
    // A person's refresh reads everything.
    assert!(m.begin_refresh(&Slice::ALL).is_some());
}

#[test]
fn an_old_failure_mutes_nothing_and_a_whole_read_unmutes() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    // A host read starts, then a whole read; the host changes during the whole read.
    let old = one_read(m.on_bus(&status(&host, &agent, "SessionEnd")));
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
    m.full_read_done(&full, Ok(quiet_view()), now());
    // The older read fails after: the host stays live and the change is read.
    let again = one_read(m.host_read_done(&old, Err("timeout".into()), now()));
    assert_eq!(again.host, host);
    assert!(
        m.view
            .hosts
            .iter()
            .find(|h| h.host == host)
            .unwrap()
            .reachable
    );
    // A host read fails for real, then a whole read finds it live: lines read it again.
    let failed = m.host_read_done(&again, Err("timeout".into()), now());
    assert_eq!(failed, Effect::None);
    assert_eq!(
        m.on_bus(&status(&host, &agent, "SessionEnd")),
        Effect::None,
        "muted"
    );
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    m.full_read_done(&full, Ok(quiet_view()), now());
    assert_eq!(
        read_hosts(&m.on_bus(&status(&host, &agent, "SessionEnd"))),
        vec![host]
    );
}

#[test]
fn a_link_drop_before_a_host_is_shown_shows_it_dropped() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    let v = quiet_view();
    let host = v.hosts.iter().find(|h| h.reachable).unwrap().host.clone();
    m.on_bus(&BusLine::Alive {
        host: host.clone(),
        up: false,
    });
    m.full_read_done(&read, Ok(v.clone()), now());
    assert_eq!(m.view.hosts.len(), v.hosts.len(), "no host vanished");
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    assert!(!h.reachable && h.error == "its link dropped");
}

#[test]
fn an_ended_agent_starting_again_reads_its_host() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    {
        let h = m.view.hosts.iter_mut().find(|h| h.host == host).unwrap();
        let a = h.agents.iter_mut().find(|a| a.name == agent).unwrap();
        a.session_id = "s1".into();
        a.status = "ended".into();
    }
    assert_eq!(
        read_hosts(&m.on_bus(&status(&host, &agent, "PreInvocation"))),
        vec![host]
    );
}

#[test]
fn a_second_whole_read_takes_what_waited_on_the_first() {
    let mut m = following();
    let (host, agent) = first_agent(&m);
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(m.on_bus(&status(&host, &agent, "SessionEnd")), Effect::None);
    assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
    assert_eq!(
        m.full_read_done(&full, Ok(quiet_view()), now()),
        Effect::Refresh {
            slices: Slice::ALL.to_vec(),
            fresh: true,
        }
    );
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(
        m.full_read_done(&full, Ok(quiet_view()), now()),
        Effect::None
    );
}

#[test]
fn tokens_on_an_unreachable_host_are_not_read_again() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    let mut v = quiet_view();
    let i = v
        .hosts
        .iter()
        .position(|h| !h.reachable)
        .expect("an unreachable host");
    v.hosts[i].usage_pending = 5;
    assert_eq!(m.full_read_done(&read, Ok(v), now()), Effect::None);
}

#[test]
fn tokens_still_counting_are_read_again_only_for_sessions_slice() {
    let mut m = Model::with_slices(Slice::ALL);
    let _ = m.start_follow();
    let read = m.begin_refresh(&Slice::ALL).unwrap();
    let mut v = quiet_view();
    let host = v.hosts[0].host.clone();
    v.hosts[0].usage_pending = 9;
    let hr = one_read(m.full_read_done(&read, Ok(v), now()));
    assert_eq!(hr.host, host);
    assert_eq!(hr.slices, vec![Slice::Sessions]);
    let mut fewer = host_view(&host);
    fewer.hosts[0].retain_slices(&[Slice::Sessions]);
    fewer.hosts[0].usage_pending = 4;
    let hr = one_read(m.host_read_done(&hr, Ok(fewer.clone()), now()));
    assert_eq!(hr.slices, vec![Slice::Sessions]);
    assert_eq!(
        m.host_read_done(&hr, Ok(fewer), now()),
        Effect::None,
        "stuck: stop"
    );
}

#[test]
fn a_stream_that_keeps_dropping_is_restarted_once_then_stops() {
    let mut m = following();
    m.bus_started();
    assert!(m.bus_ended(&end(true)), "one restart");
    // The restarted stream says connected and names live hosts, then drops again.
    m.on_bus(&BusLine::Connected);
    let (host, _) = first_agent(&m);
    m.on_bus(&BusLine::Alive { host, up: true });
    assert!(!m.bus_ended(&end(true)), "no second restart");
    assert_eq!(m.following, Follow::Ended(end(true).why));
    // A person's refresh starts it, and it may restart once again.
    m.bus_started();
    assert!(m.bus_ended(&end(true)));
}

#[test]
fn this_hosts_bus_going_down_doesnt_renew_the_restart() {
    let mut m = following();
    m.bus_started();
    let host = m.view.host.clone();
    {
        assert!(m.bus_ended(&end(true)));
        m.on_bus(&BusLine::Connected);
        m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: true,
        });
        m.on_bus(&BusLine::Alive {
            host: host.clone(),
            up: false,
        });
        m.on_bus(&BusLine::Waiting);
    }
    assert!(
        !m.bus_ended(&end(true)),
        "connect, bus down, close: no second restart"
    );
}

#[test]
fn a_stream_that_delivered_events_may_restart_again() {
    let mut m = following();
    m.bus_started();
    let (host, agent) = first_agent(&m);
    for _ in 0..3 {
        assert!(m.bus_ended(&end(true)));
        m.on_bus(&BusLine::Connected);
        m.on_bus(&status(&host, &agent, "PreToolUse"));
    }
    // One that never connected isn't restarted at all.
    assert!(!m.bus_ended(&end(false)));
    assert!(matches!(m.following, Follow::Ended(_)));
    // Switched off: no restart, and not shown as stopped.
    m.bus_started();
    m.stop_follow();
    assert!(!m.bus_ended(&end(true)));
    assert_eq!(m.following, Follow::Off);
}

#[test]
fn waiting_for_the_bus_shows_until_it_connects() {
    let mut m = following();
    m.bus_started();
    assert_eq!(m.on_bus(&BusLine::Waiting), Effect::None);
    assert!(m.status_line().contains("waiting for the bus"));
    assert_eq!(
        m.on_bus(&BusLine::Connected),
        Effect::Refresh {
            slices: Slice::ALL.to_vec(),
            fresh: true,
        }
    );
    assert!(!m.status_line().contains("waiting"));
    // Waiting proves nothing: a stream that only waited isn't restarted twice.
    assert!(m.bus_ended(&end(true)));
    m.on_bus(&BusLine::Waiting);
    assert!(!m.bus_ended(&end(true)));
}

#[test]
fn not_following_ignores_the_bus() {
    let mut m = following();
    m.stop_follow();
    assert_eq!(m.on_bus(&BusLine::Connected), Effect::None);
    assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
    assert!(m.status_line().contains("not following the bus"));
    m.follow = true;
    m.following = Follow::Ended("the stream ended; it last said: Error: bus: not running".into());
    assert!(m.status_line().contains(
        "stopped following the bus (the stream ended; it last said: Error: bus: not running); refresh to follow again"
    ));
}
