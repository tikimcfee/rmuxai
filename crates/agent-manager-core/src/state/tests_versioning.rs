use super::test_support::*;
use super::view_merge::merge_host_slices;
use super::*;
use crate::fixture;
use crate::follow::BusLine;
use agent_manage::HostView;

#[test]
fn hosts_filter_follows_tasks_host_for_fleet_slices_and_restarts_on_change() {
    let mut m = Model::with_slices([Slice::Agents, Slice::Tasks]).with_hosts(["laptop"]);
    assert_eq!(m.follow_hosts(), vec!["laptop"]);

    let _ = m.start_follow();
    let read = m
        .begin_refresh_with(&[Slice::Agents, Slice::Tasks], true)
        .unwrap();

    // First full read returns only laptop as a host row, with tasks_host = "hub".
    let mut initial = fixture::view(now());
    initial.hosts.retain(|h| h.host == "laptop");
    initial.tasks_host = "hub".into();
    let eff = m.full_read_done(&read, Ok(initial.clone()), now());
    assert_eq!(m.follow_hosts(), vec!["laptop", "hub"]);
    assert!(
        matches!(&eff, Effect::RestartFollow { hosts } if hosts == &vec!["laptop".to_string(), "hub".to_string()]),
        "discovering tasks_host outside hosts must restart follow: {eff:?}"
    );

    // Re-reading with the same tasks_host must NOT restart follow again.
    let read2 = m
        .begin_refresh_with(&[Slice::Agents, Slice::Tasks], true)
        .unwrap();
    let eff2 = m.full_read_done(&read2, Ok(initial.clone()), now());
    assert_eq!(eff2, Effect::None);

    // A `changed tasks` event from hub (store host) still refreshes tasks!
    let item_eff = m.on_bus(&BusLine::Changed {
        host: "hub".into(),
        what: "tasks".into(),
        id: "hub-t9".into(),
    });
    assert!(
        matches!(item_eff, Effect::ReadItems(ref items) if items.len() == 1 && items[0].id == "hub-t9"),
        "changed tasks on store host must refresh task: {item_eff:?}"
    );
    let fleet_eff = m.on_bus(&BusLine::Changed {
        host: "hub".into(),
        what: "tasks".into(),
        id: String::new(),
    });
    assert_eq!(
        fleet_eff,
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: true,
        }
    );

    // Non-fleet events from hub (status, agent, alive up) must NOT add hub or read hub's host slices.
    assert_eq!(m.on_bus(&status("hub", "lead", "Stop")), Effect::None);
    assert_eq!(
        m.on_bus(&BusLine::Agent {
            host: "hub".into(),
            agent: "lead".into(),
            change: "spawned".into(),
            reason: String::new(),
        }),
        Effect::None
    );
    assert_eq!(
        m.on_bus(&BusLine::Alive {
            host: "hub".into(),
            up: true,
        }),
        Effect::None
    );
    assert_eq!(m.host_names(), vec!["laptop"]);

    // Dropping fleet slices removes hub from follow_hosts and restarts follow.
    let drop_fleet = m.set_wanted_slices([Slice::Agents]);
    assert_eq!(m.follow_hosts(), vec!["laptop"]);
    assert_eq!(
        drop_fleet,
        Effect::RestartFollow {
            hosts: vec!["laptop".into()],
        }
    );

    // Re-enabling Tasks adds hub back and restarts follow + refreshes Tasks.
    let add_tasks = m.set_wanted_slices([Slice::Agents, Slice::Tasks]);
    assert_eq!(m.follow_hosts(), vec!["laptop", "hub"]);
    let has_restart = matches!(
        &add_tasks,
        Effect::Batch(es) if es.contains(&Effect::RestartFollow { hosts: vec!["laptop".into(), "hub".into()] })
    );
    assert!(has_restart, "expected RestartFollow in {add_tasks:?}");
    assert!(
        !refresh_effects(&add_tasks).is_empty(),
        "expected Refresh for Tasks in {add_tasks:?}"
    );

    // Changing tasks_host to hub2 restarts follow with [laptop, hub2].
    let read3 = m.begin_refresh_with(&[Slice::Tasks], false).unwrap();
    let mut moved = initial;
    moved.tasks_host = "hub2".into();
    let eff3 = m.full_read_done(&read3, Ok(moved), now());
    assert_eq!(m.follow_hosts(), vec!["laptop", "hub2"]);
    assert_eq!(
        eff3,
        Effect::RestartFollow {
            hosts: vec!["laptop".into(), "hub2".into()],
        }
    );
}

#[test]
fn set_hosts_prunes_view_drops_in_flight_reads_and_restarts_follow() {
    let mut m = following();
    assert!(m.host_names().contains(&"hub".to_string()));
    assert!(m.host_names().contains(&"laptop".to_string()));
    assert!(m.host_names().contains(&"phone".to_string()));

    // Select an agent on phone and start an in-flight per-host read for phone.
    let phone_line = m
        .agent_lines
        .iter()
        .position(
            |l| matches!(l, AgentLine::Agent { host, .. } if m.view.hosts[*host].host == "phone"),
        )
        .unwrap();
    let _ = m.select_agent_line(phone_line);
    assert_eq!(
        m.selected_agent.as_ref().map(|k| k.host.as_str()),
        Some("phone")
    );
    let phone_read = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
    assert_eq!(phone_read.host, "phone");

    // Switch host filter to ["laptop"] only: prunes view.hosts immediately, clears
    // phone's selection, and returns RestartFollow + Refresh.
    let eff = m.set_hosts(["laptop"]);
    assert_eq!(m.host_names(), vec!["laptop"]);
    assert_eq!(m.selected_agent, None);
    let has_restart = matches!(
        &eff,
        Effect::Batch(es) if es.iter().any(|e| matches!(e, Effect::RestartFollow { hosts } if hosts.first().map(String::as_str) == Some("laptop")))
    );
    assert!(has_restart, "expected RestartFollow in {eff:?}");
    assert!(
        !refresh_effects(&eff).is_empty(),
        "expected Refresh in {eff:?}"
    );

    // No-op when called again with the same host list.
    assert_eq!(m.set_hosts(["laptop"]), Effect::None);

    // In-flight per-host read for removed host "phone" is dropped when it lands.
    let full_fix = fixture::view(now());
    assert_eq!(
        m.host_read_done(&phone_read, Ok(full_fix.clone()), now()),
        Effect::None
    );
    assert_eq!(
        m.host_names(),
        vec!["laptop"],
        "removed host must not reappear from in-flight HostRead"
    );

    // Even an older full read containing all hosts is pruned to ["laptop"].
    let r = m.begin_refresh_with(&Slice::ALL, true).unwrap();
    let _ = m.full_read_done(&r, Ok(full_fix), now());
    assert_eq!(m.host_names(), vec!["laptop"]);
}

#[test]
fn per_slice_backstop_refreshes_exact_slices_and_gates_per_slice_on_host_ver() {
    let mut m = following();
    m.set_wanted_slices([
        Slice::Agents,
        Slice::Sessions,
        Slice::Friction,
        Slice::Data,
        Slice::Tasks,
    ]);

    // Seed all wanted slices on hub at ("inst-1", 10) via a completed full read.
    let r0 = m.begin_refresh(&Slice::ALL).unwrap();
    let mut init = quiet_view();
    init.tasks_host = "hub".into();
    for h in &mut init.hosts {
        if h.host == "hub" {
            h.bus_instance = "inst-1".into();
            h.host_ver = 10;
        }
    }
    assert_eq!(m.full_read_done(&r0, Ok(init), now()), Effect::None);

    // 1. Every host slice (`agents`, `sessions`, `friction`) refreshes ONLY its
    //    own slice with `fresh = false` when newer, and skips when `<= shown`.
    for (what, slice) in [
        ("agents", Slice::Agents),
        ("sessions", Slice::Sessions),
        ("friction", Slice::Friction),
    ] {
        let ev = changed("hub", what);
        assert_eq!(m.on_bus_at(&ev, "inst-1", 9), Effect::None);
        assert_eq!(m.on_bus_at(&ev, "inst-1", 10), Effect::None);

        let r1 = one_read(m.on_bus_at(&ev, "inst-1", 11));
        assert_eq!(r1.host, "hub");
        assert_eq!(r1.slices, vec![slice]);
        assert!(!r1.fresh, "stamped {what} backstop must keep fresh=false");
        assert!(!r1.departed);

        // Coalesce while in flight: answer landing at >= pending emits zero follow-up.
        assert_eq!(m.on_bus_at(&ev, "inst-1", 12), Effect::None);
        let mut hv1 = host_view("hub");
        hv1.hosts[0].slices = vec![slice];
        hv1.hosts[0].bus_instance = "inst-1".into();
        hv1.hosts[0].host_ver = 12;
        assert_eq!(
            m.host_read_done(&r1, Ok(hv1), now()),
            Effect::None,
            "in-flight {what} read landing at >= pending must coalesce"
        );

        // In-flight answer landing OLDER than pending emits one follow-up for that slice.
        let r2 = one_read(m.on_bus_at(&ev, "inst-1", 13));
        assert_eq!(m.on_bus_at(&ev, "inst-1", 14), Effect::None);
        let mut hv2 = host_view("hub");
        hv2.hosts[0].slices = vec![slice];
        hv2.hosts[0].bus_instance = "inst-1".into();
        hv2.hosts[0].host_ver = 13;
        let follow = one_read(m.host_read_done(&r2, Ok(hv2), now()));
        assert_eq!(follow.slices, vec![slice]);
        assert!(!follow.fresh);
        let mut hv3 = host_view("hub");
        hv3.hosts[0].slices = vec![slice];
        hv3.hosts[0].bus_instance = "inst-1".into();
        hv3.hosts[0].host_ver = 14;
        assert_eq!(m.host_read_done(&follow, Ok(hv3), now()), Effect::None);
    }

    // 2. `changed(state)` refreshes `Slice::Agents` (per-slice `host_ver`-gated),
    //    while OP_FLEET-only backstop slices (`jobs`, `findings`, `fleet`) emit
    //    no unnecessary `Slice::Agents` reads.
    assert_eq!(
        m.on_bus_at(&changed("hub", "state"), "inst-1", 14),
        Effect::None
    );
    let r_state = one_read(m.on_bus_at(&changed("hub", "state"), "inst-1", 15));
    assert_eq!(r_state.slices, vec![Slice::Agents]);
    assert!(!r_state.fresh);
    let mut hv_state = host_view("hub");
    hv_state.hosts[0].slices = vec![Slice::Agents];
    hv_state.hosts[0].bus_instance = "inst-1".into();
    hv_state.hosts[0].host_ver = 15;
    assert_eq!(
        m.host_read_done(&r_state, Ok(hv_state), now()),
        Effect::None
    );
    for fleet_only in ["jobs", "findings", "fleet"] {
        assert_eq!(
            m.on_bus_at(&changed("hub", fleet_only), "inst-1", 16),
            Effect::None,
            "OP_FLEET-only changed({fleet_only}) must not trigger Slice::Agents read"
        );
    }

    // 3. Fleet slice (`tasks`) gates on `host_ver` and refreshes ONLY that fleet slice.
    let ev = changed("hub", "tasks");
    assert_eq!(m.on_bus_at(&ev, "inst-1", 10), Effect::None);
    assert_eq!(
        m.on_bus_at(&ev, "inst-1", 11),
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: false,
        }
    );

    // 3. Fresh bus_instance (after bus restart) with lower host_ver is NOT skipped.
    let r_restart = one_read(m.on_bus_at(&changed("hub", "agents"), "inst-2", 2));
    assert_eq!(r_restart.slices, vec![Slice::Agents]);
    assert!(!r_restart.fresh);
    let mut hv_restart = host_view("hub");
    hv_restart.hosts[0].slices = vec![Slice::Agents];
    hv_restart.hosts[0].bus_instance = "inst-2".into();
    hv_restart.hosts[0].host_ver = 2;
    assert_eq!(
        m.host_read_done(&r_restart, Ok(hv_restart), now()),
        Effect::None
    );

    // 4. Fallback `changed(store)` refreshes non-Agents wanted views too (never blind).
    let mut sessions_only = following();
    sessions_only.set_wanted_slices([Slice::Sessions]);
    let r_sess = one_read(sessions_only.on_bus_at(&changed("hub", "store"), "inst-1", 5));
    assert_eq!(r_sess.slices, vec![Slice::Sessions]);
    assert!(!r_sess.fresh);

    let mut tasks_only = following();
    tasks_only.set_wanted_slices([Slice::Tasks]);
    tasks_only.view.tasks_host = "hub".into();
    assert_eq!(
        tasks_only.on_bus_at(&changed("hub", "store"), "inst-1", 5),
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: false,
        }
    );
}

#[test]
fn per_slice_gating_avoids_cross_slice_suppression_preserves_read_again_and_clears_on_err() {
    let mut m = following();
    m.set_wanted_slices([Slice::Agents, Slice::Friction, Slice::Sessions]);

    // Seed all 3 host slices at ("inst-1", 10).
    let r0 = m
        .begin_refresh(&[Slice::Agents, Slice::Friction, Slice::Sessions])
        .unwrap();
    let mut init = quiet_view();
    for h in &mut init.hosts {
        if h.host == "hub" {
            h.bus_instance = "inst-1".into();
            h.host_ver = 10;
        }
    }
    assert_eq!(m.full_read_done(&r0, Ok(init), now()), Effect::None);

    // 1. No cross-slice suppression: an in-flight `Friction` read landing at
    //    `host_ver = 12` must NOT suppress a pending `Agents` refresh at `12`!
    let r_fric = one_read(m.on_bus(&changed("hub", "friction")));
    assert_eq!(r_fric.slices, vec![Slice::Friction]);
    assert_eq!(
        m.on_bus_at(&changed("hub", "agents"), "inst-1", 12),
        Effect::None
    );
    let mut hv_fric = host_view("hub");
    hv_fric.hosts[0].slices = vec![Slice::Friction];
    hv_fric.hosts[0].bus_instance = "inst-1".into();
    hv_fric.hosts[0].host_ver = 12;
    let r_agents = one_read(m.host_read_done(&r_fric, Ok(hv_fric), now()));
    assert_eq!(
        r_agents.slices,
        vec![Slice::Agents],
        "Friction landing at v12 must not suppress pending Agents at v12"
    );
    assert!(!r_agents.fresh);

    // 2. `read_again` merges BOTH `stale` (Friction) AND unsatisfied
    //    `pending_slice_vers` (Sessions at v15) without dropping either!
    assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
    assert_eq!(
        m.on_bus_at(&changed("hub", "sessions"), "inst-1", 15),
        Effect::None
    );
    let mut hv_agents = host_view("hub");
    hv_agents.hosts[0].slices = vec![Slice::Agents];
    hv_agents.hosts[0].bus_instance = "inst-1".into();
    hv_agents.hosts[0].host_ver = 12;
    let merged = one_read(m.host_read_done(&r_agents, Ok(hv_agents), now()));
    assert_eq!(
        merged.slices,
        vec![Slice::Sessions, Slice::Friction],
        "read_again must merge stale slices with pending version-gated slices"
    );
    assert!(
        merged.fresh,
        "merged read including unstamped stale stays fresh=true"
    );
    let mut hv_merged = host_view("hub");
    hv_merged.hosts[0].slices = vec![Slice::Sessions, Slice::Friction];
    hv_merged.hosts[0].bus_instance = "inst-1".into();
    hv_merged.hosts[0].host_ver = 15;
    assert_eq!(
        m.host_read_done(&merged, Ok(hv_merged), now()),
        Effect::None
    );

    // 3. Low #4: `host_read_done` Err path clears pending host-slice entries for that host.
    let r_err = one_read(m.on_bus_at(&changed("hub", "agents"), "inst-1", 20));
    assert_eq!(
        m.on_bus_at(&changed("hub", "friction"), "inst-1", 21),
        Effect::None
    );
    assert!(
        m.reads
            .pending_slice_vers
            .contains_key(&("hub".to_string(), Slice::Friction))
    );
    assert_eq!(
        m.host_read_done(&r_err, Err("timed out".into()), now()),
        Effect::None
    );
    assert!(
        !m.reads
            .pending_slice_vers
            .keys()
            .any(|(h, s)| h == "hub" && s.is_host()),
        "host_read_done Err must clear host pending_slice_vers entries"
    );

    // 4. Stamped `changed(tasks)` arriving while a non-Tasks full read is in
    //    flight stays queued and triggers `Refresh { slices: [Tasks], fresh: false }`
    //    when that full read finishes without Tasks.
    let mut mf = following();
    mf.set_wanted_slices([Slice::Agents, Slice::Tasks]);
    mf.view.tasks_host = "hub".into();
    let full_agents = mf.begin_refresh(&[Slice::Agents]).unwrap();
    assert_eq!(
        mf.on_bus_at(&changed("hub", "tasks"), "inst-1", 30),
        Effect::None
    );
    let mut ans = quiet_view();
    ans.tasks_host = "hub".into();
    for h in &mut ans.hosts {
        if h.host == "hub" {
            h.slices = vec![Slice::Agents];
            h.bus_instance = "inst-1".into();
            h.host_ver = 30;
        }
    }
    assert_eq!(
        mf.full_read_done(&full_agents, Ok(ans), now()),
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: false,
        }
    );
}

#[test]
fn on_event_at_handles_kinded_events_ignores_focus_and_feeds_item_read_answer() {
    use agent_wire::{
        ChangedEvent, ClientFocus, FocusEvent, KindedEvent, TaskItem, TaskReply, TaskState, Time,
        tasks as wire_tasks,
    };

    let at = Time::date_utc(2026, 12, 9, 12, 0, 0, 0);
    let mut m = following();
    m.set_wanted_slices([Slice::Agents, Slice::Tasks]);
    m.may_restart = false;

    // Focus and ClientFocus map to None and must not set `may_restart` or trigger reads.
    assert_eq!(
        m.on_event_at(
            &KindedEvent::Focus(FocusEvent {
                host: "hub".into(),
                agent: "lead".into(),
                at,
                ..Default::default()
            }),
            "inst-1",
            10,
        ),
        Effect::None
    );
    assert_eq!(
        m.on_event_at(
            &KindedEvent::ClientFocus(ClientFocus {
                client: "wall".into(),
                target_host: "hub".into(),
                ns: "agents".into(),
                terminal: "agent-lead".into(),
                session: "agent-lead".into(),
                agent: Some("lead".into()),
                for_bot: None,
                at,
                ..Default::default()
            }),
            "inst-1",
            11,
        ),
        Effect::None
    );
    assert!(
        !m.may_restart,
        "ignored Focus/ClientFocus events must not mark the stream proven"
    );

    // Stamped `KindedEvent::Changed(agents)` gates per-slice refresh identically to on_bus_at.
    let r1 = one_read(m.on_event_at(
        &KindedEvent::Changed(ChangedEvent {
            host: "hub".into(),
            what: "agents".into(),
            id: String::new(),
            at,
        }),
        "inst-1",
        12,
    ));
    assert!(m.may_restart);
    assert_eq!(r1.slices, vec![Slice::Agents]);
    let mut hv = host_view("hub");
    hv.hosts[0].slices = vec![Slice::Agents];
    hv.hosts[0].bus_instance = "inst-1".into();
    hv.hosts[0].host_ver = 15;
    assert_eq!(m.host_read_done(&r1, Ok(hv), now()), Effect::None);
    assert_eq!(
        m.on_event_at(
            &KindedEvent::Changed(ChangedEvent {
                host: "hub".into(),
                what: "agents".into(),
                id: String::new(),
                at,
            }),
            "inst-1",
            15,
        ),
        Effect::None,
        "snapshot already at host_ver 15 must suppress redundant refresh"
    );

    // Changed(tasks, id) -> ItemRead -> ItemRead::answer(TaskReply::Detail) -> item_read_done.
    let eff = m.on_event_at(
        &KindedEvent::Changed(ChangedEvent {
            host: "hub".into(),
            what: "tasks".into(),
            id: "hub-t77".into(),
            at,
        }),
        "inst-1",
        16,
    );
    let item_read = match eff {
        Effect::ReadItems(mut xs) => {
            assert_eq!(xs.len(), 1);
            xs.pop().unwrap()
        }
        other => panic!("expected ReadItems, got {other:?}"),
    };
    let reply = TaskReply::Detail(wire_tasks::TaskDetail {
        item: TaskItem {
            id: "hub-t77".into(),
            title: "from rpc".into(),
            state: TaskState::Active,
            created_at: at,
            updated_at: at,
            version: 3,
            ..Default::default()
        },
        ..Default::default()
    });
    let ans = item_read.answer(reply);
    assert_eq!(m.item_read_done(&item_read, ans, now()), Effect::None);
    assert_eq!(
        m.task_details
            .get("hub-t77")
            .map(|d| (d.item.title.as_str(), d.item.state.as_str())),
        Some(("from rpc", "active"))
    );
}

#[test]
fn merge_host_slices_updates_and_preserves_termd_namespaces() {
    let mut slot = HostView {
        host: "hub".into(),
        reachable: true,
        slices: vec![Slice::Agents],
        termd_namespaces: vec!["agents".into(), "default".into()],
        ..HostView::default()
    };

    // A non-Agents slice merge (e.g. Friction) must preserve existing termd_namespaces.
    merge_host_slices(
        &mut slot,
        HostView {
            host: "hub".into(),
            reachable: true,
            slices: vec![Slice::Friction],
            termd_namespaces: Vec::new(),
            ..HostView::default()
        },
        &[Slice::Friction],
        false,
    );
    assert_eq!(slot.termd_namespaces, vec!["agents", "default"]);

    // An Agents slice merge updates termd_namespaces to the fresh list.
    merge_host_slices(
        &mut slot,
        HostView {
            host: "hub".into(),
            reachable: true,
            slices: vec![Slice::Agents],
            termd_namespaces: vec!["agents".into(), "rs-stage".into()],
            ..HostView::default()
        },
        &[Slice::Agents],
        false,
    );
    assert_eq!(slot.termd_namespaces, vec!["agents", "rs-stage"]);
}
