use super::test_support::*;
use super::*;
use crate::follow::{BusLine, ItemAnswer, MAX_IN_FLIGHT_ITEM_READS};

#[test]
fn changed_tasks_with_id_re_read_only_that_item() {
    let mut m = following();
    m.unwant_slice(Slice::Friction);
    let orig_hosts = m.view.hosts.clone();
    let orig_t1 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t1")
        .unwrap()
        .clone();

    // Changed{what: "tasks", id: "hub-t2"} requests a single-item read for hub-t2 only.
    let r = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    assert_eq!(r.kind, ItemKind::Task);
    assert_eq!(r.id, "hub-t2");
    assert!(m.reads.busy());

    let mut updated_t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    updated_t2.state = "active".into();
    updated_t2.owner = "builder@hub".into();
    updated_t2.version += 1;
    let detail = TaskDetail {
        item: updated_t2.clone(),
        notes: vec![agent_manage::TaskNoteRow {
            id: 1,
            item_id: "hub-t2".into(),
            kind: "progress".into(),
            created_at: "2026-12-04T10:15:00Z".into(),
            author: "builder@hub".into(),
            body: "claimed and started".into(),
        }],
        ..TaskDetail::default()
    };
    assert_eq!(
        m.item_read_done(&r, Ok(ItemAnswer::Task(Box::new(detail))), now()),
        Effect::None
    );
    assert!(!m.reads.busy());
    assert_eq!(m.view.hosts, orig_hosts, "hosts untouched");
    assert_eq!(
        m.view.tasks.iter().find(|t| t.id == "hub-t1").unwrap(),
        &orig_t1,
        "other tasks untouched"
    );
    let t2 = m.view.tasks.iter().find(|t| t.id == "hub-t2").unwrap();
    assert_eq!(t2.state, "active");
    assert_eq!(t2.owner, "builder@hub");
    assert_eq!(
        m.task_details.get("hub-t2").unwrap().notes[0].body,
        "claimed and started"
    );

    // Brand-new task id upserts cleanly into view.tasks.
    let r_new = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t99")));
    assert_eq!(r_new.id, "hub-t99");
    let new_task = TaskDetail {
        item: agent_manage::TaskRow {
            id: "hub-t99".into(),
            title: "Newly created task".into(),
            state: "open".into(),
            source: "rmuxai".into(),
            version: 1,
            ..agent_manage::TaskRow::default()
        },
        ..TaskDetail::default()
    };
    assert_eq!(
        m.item_read_done(&r_new, Ok(ItemAnswer::Task(Box::new(new_task))), now()),
        Effect::None
    );
    assert!(m.view.tasks.iter().any(|t| t.id == "hub-t99"));
}

#[test]
fn single_item_and_full_fleet_read_sequence_ordering() {
    let mut m = following();
    m.unwant_slice(Slice::Friction);
    let orig_hosts = m.view.hosts.clone();

    // Fleet-only refresh preserves existing hosts untouched.
    let fleet = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    let v_tasks = View {
        tasks_host: "hub".into(),
        tasks: quiet_view().tasks,
        ..View::default()
    };
    assert_eq!(m.full_read_done(&fleet, Ok(v_tasks), now()), Effect::None);
    assert_eq!(m.view.hosts, orig_hosts, "fleet read kept hosts");

    // Second event for the same task while the first item read is in flight queues one
    // follow-up item read when the first completes.
    let first = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    assert_eq!(
        m.on_bus(&changed_id("hub", "tasks", "hub-t2")),
        Effect::None
    );
    let t2_row = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    let follow_up = one_item_read(m.item_read_done(
        &first,
        Ok(ItemAnswer::Task(Box::new(TaskDetail {
            item: t2_row.clone(),
            ..TaskDetail::default()
        }))),
        now(),
    ));
    assert!(follow_up.seq > first.seq);
    assert_eq!(follow_up.id, "hub-t2");
    assert_eq!(
        m.item_read_done(
            &follow_up,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2_row,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );

    // Overlapping full read (older seq) and single-item read (newer seq):
    // full read landing later keeps the newer single-item update (and brand-new task).
    let old_full = m.begin_refresh(&Slice::ALL).unwrap();
    let newer_existing = m.start_item_read(ItemKind::Task, "hub-t2");
    let newer_created = m.start_item_read(ItemKind::Task, "hub-t77");

    let mut new_t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    new_t2.state = "done".into();
    new_t2.version = 99;
    assert_eq!(
        m.item_read_done(
            &newer_existing,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: new_t2,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    let new_t77 = agent_manage::TaskRow {
        id: "hub-t77".into(),
        title: "Created during full read".into(),
        state: "open".into(),
        version: 1,
        ..agent_manage::TaskRow::default()
    };
    assert_eq!(
        m.item_read_done(
            &newer_created,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: new_t77,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );

    // Older full read lands now: hub-t2 keeps state="done" and hub-t77 is preserved.
    assert_eq!(
        m.full_read_done(&old_full, Ok(quiet_view()), now()),
        Effect::None
    );
    assert_eq!(
        m.view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .state,
        "done"
    );
    assert!(m.view.tasks.iter().any(|t| t.id == "hub-t77"));

    // Older single-item read landing after a newer full read is dropped.
    let stale_item = m.start_item_read(ItemKind::Task, "hub-t1");
    let newer_full = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(
        m.full_read_done(&newer_full, Ok(quiet_view()), now()),
        Effect::None
    );
    let mut stale_t1 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t1")
        .unwrap()
        .clone();
    stale_t1.title = "STALE OVERWRITE".into();
    assert_eq!(
        m.item_read_done(
            &stale_item,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: stale_t1,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    assert_ne!(
        m.view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t1")
            .unwrap()
            .title,
        "STALE OVERWRITE"
    );
}

#[test]
fn store_host_alive_up_and_came_up_refresh_fleet_slices_and_keep_stale_rows_on_error() {
    let mut m = following();
    assert_eq!(m.view.tasks_host, "hub");
    let orig_tasks = m.view.tasks.clone();

    // 1) Store host drops and comes back: both host read and fleet refresh fire.
    assert_eq!(
        m.on_bus(&BusLine::Alive {
            host: "hub".into(),
            up: false
        }),
        Effect::None
    );
    let up_eff = m.on_bus(&BusLine::Alive {
        host: "hub".into(),
        up: true,
    });
    assert_eq!(read_hosts(&up_eff), vec!["hub"]);
    assert_eq!(refresh_effects(&up_eff), vec![(vec![Slice::Tasks], true)]);

    // 2) Failed fleet read keeps existing rows marked stale.
    let fleet_read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    let err_view = View {
        tasks_host: "hub".into(),
        tasks_error: "task store unreachable".into(),
        tasks: Vec::new(),
        ..View::default()
    };
    assert_eq!(
        m.full_read_done(&fleet_read, Ok(err_view), now()),
        Effect::None
    );
    assert_eq!(
        m.view.tasks, orig_tasks,
        "existing task rows must stay visible beside stale error"
    );
    assert_eq!(m.view.tasks_error, "task store unreachable");
    assert!(matches!(
        m.task_lines.first(),
        Some(TaskLine::Note { text }) if text.contains("stale") && text.contains("task store unreachable")
    ));

    // 3) Single-item read succeeding MUST NOT clear tasks_error over the stale list.
    let item_r = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    let t2 = orig_tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    assert_eq!(
        m.item_read_done(
            &item_r,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    assert_eq!(
        m.view.tasks_error, "task store unreachable",
        "item read must never clear fleet slice error"
    );

    // 4) Alive up while a fleet slice holds an error refreshes Tasks even for a
    // host already shown live.
    let err_up = m.on_bus(&BusLine::Alive {
        host: "phone".into(),
        up: true,
    });
    assert_eq!(refresh_effects(&err_up), vec![(vec![Slice::Tasks], true)]);

    // 5) came_up during a full read when tasks_host is empty refreshes Tasks too.
    let read2 = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    assert_eq!(
        m.on_bus(&BusLine::Alive {
            host: "hub".into(),
            up: true
        }),
        Effect::None
    );
    let empty_store = View {
        tasks_host: String::new(),
        tasks_error: String::new(),
        tasks: orig_tasks.clone(),
        ..View::default()
    };
    let came_up_eff = m.full_read_done(&read2, Ok(empty_store), now());
    assert_eq!(
        refresh_effects(&came_up_eff),
        vec![(vec![Slice::Tasks], true)]
    );
    assert_eq!(m.view.tasks_error, "");
}

#[test]
fn queued_item_refreshes_drain_on_host_error_and_skip_the_full_read() {
    let mut m = following();

    // 1) A full read runs while BOTH a host slice (friction) and a task item (hub-t2)
    // change. The host slice waits for the full read; the item is read at once, and the
    // full read finishing starts only the host read.
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(m.on_bus(&changed("hub", "friction")), Effect::None);
    let item = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    assert_eq!((item.kind, item.id.as_str()), (ItemKind::Task, "hub-t2"));
    let eff = m.full_read_done(&full, Ok(quiet_view()), now());
    assert_eq!(read_hosts(&eff), vec!["hub"]);
    assert!(read_items(&eff).is_empty());
    assert!(m.reads.items_stale.is_empty());

    // Complete the in-flight item read before testing the host-error drain path.
    let t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    assert_eq!(
        m.item_read_done(
            &item,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );

    // 2) If items_stale has a queued item and an in-flight host read FAILS, the error
    // path drains items_stale instead of returning Effect::None and stranding it.
    let hr = one_read(eff);
    m.reads
        .items_stale
        .insert((ItemKind::Task, "hub-t1".into()));
    let err_drain = m.host_read_done(&hr, Err("peer timeout".into()), now());
    let drained = read_items(&err_drain);
    assert_eq!(drained.len(), 1);
    assert_eq!(
        (drained[0].kind, drained[0].id.as_str()),
        (ItemKind::Task, "hub-t1")
    );
}

#[test]
fn item_read_isnt_held_by_another_hosts_slow_full_read() {
    let mut m = following();
    m.unwant_slice(Slice::Friction);

    // A whole read runs (waiting on its slowest host) when hub-t2 changes: its item read
    // starts at once, and answers first.
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    let item = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    assert_eq!((item.kind, item.id.as_str()), (ItemKind::Task, "hub-t2"));
    let mut t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    let old_state = t2.state.clone();
    t2.state = "done".into();
    assert_ne!(old_state, "done");
    assert_eq!(
        m.item_read_done(
            &item,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: t2,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    let state = |m: &Model| {
        m.view
            .tasks
            .iter()
            .find(|t| t.id == "hub-t2")
            .unwrap()
            .state
            .clone()
    };
    assert_eq!(state(&m), "done");

    // The whole read lands later, with the row as it was when it started: the item
    // read's newer answer stays.
    assert_eq!(
        m.full_read_done(&full, Ok(quiet_view()), now()),
        Effect::None
    );
    assert_eq!(state(&m), "done");

    // A second change while the item's own read runs waits for that read, not for a
    // whole read; a whole read failing meanwhile doesn't drop it.
    let full = m.begin_refresh(&Slice::ALL).unwrap();
    let first = one_item_read(m.on_bus(&changed_id("hub", "tasks", "hub-t2")));
    assert_eq!(
        m.on_bus(&changed_id("hub", "tasks", "hub-t2")),
        Effect::None
    );
    assert_eq!(
        m.full_read_done(&full, Err("phone timed out".into()), now()),
        Effect::None
    );
    let t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    let again = one_item_read(m.item_read_done(
        &first,
        Ok(ItemAnswer::Task(Box::new(TaskDetail {
            item: t2,
            ..TaskDetail::default()
        }))),
        now(),
    ));
    assert_eq!(again.id, "hub-t2");
    assert!(again.seq > first.seq);
}

#[test]
fn changed_usage_reads_that_hosts_usage_fresh_only_while_wanted() {
    let mut m = following();

    // Wanted: one read, of that host's usage alone, bypassing peers' reply cache.
    let read = one_read(m.on_bus(&changed("phone", "usage")));
    assert_eq!(read.host, "phone");
    assert_eq!(read.slices, vec![Slice::Usage]);
    assert!(read.fresh);
    assert!(!read.departed);
    assert_eq!(
        m.host_read_done(&read, Ok(host_view("phone")), now()),
        Effect::None
    );

    // A turn ending reads that host's wanted slices, usage among them: the fallback for
    // a host whose widget doesn't announce.
    let turn = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
    assert_eq!(turn.slices, Slice::HOST_ALL.to_vec());
    assert_eq!(
        m.host_read_done(&turn, Ok(host_view("phone")), now()),
        Effect::None
    );

    // A usage read failing (a transient timeout) leaves the host as it was: reachable,
    // not given up on, and read again on the next change.
    let read = one_read(m.on_bus(&changed("phone", "usage")));
    assert_eq!(
        m.host_read_done(&read, Err("peer timeout".into()), now()),
        Effect::None
    );
    let phone = m.view.hosts.iter().find(|h| h.host == "phone").unwrap();
    assert!(phone.reachable, "{phone:?}");
    assert_eq!(phone.error, "");
    assert!(!m.reads.failed.contains("phone"));
    let again = one_read(m.on_bus(&changed("phone", "usage")));
    assert_eq!(again.slices, vec![Slice::Usage]);
    assert_eq!(
        m.host_read_done(&again, Ok(host_view("phone")), now()),
        Effect::None
    );

    // A read with agents failing still marks the host unreachable.
    let turn = one_read(m.on_bus(&status("phone", "phone-shell", "Stop")));
    assert_eq!(
        m.host_read_done(&turn, Err("peer timeout".into()), now()),
        Effect::None
    );
    let phone = m.view.hosts.iter().find(|h| h.host == "phone").unwrap();
    assert!(!phone.reachable);
    assert!(m.reads.failed.contains("phone"));

    // Unwanted: no read; the slice is no longer loaded, so wanting it again reads it,
    // past peers' reply cache.
    m.unwant_slice(Slice::Usage);
    assert_eq!(m.on_bus(&changed("phone", "usage")), Effect::None);
    assert!(!m.reads.busy());
    assert_eq!(
        m.want_slice(Slice::Usage),
        Effect::Refresh {
            slices: vec![Slice::Usage],
            fresh: true,
        }
    );
}

#[test]
fn rewanted_tasks_read_fresh() {
    let mut m = following();

    m.unwant_slice(Slice::Tasks);
    assert_eq!(
        m.want_slice(Slice::Tasks),
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: true,
        }
    );
    let read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    assert_eq!(
        m.full_read_done(&read, Ok(quiet_view()), now()),
        Effect::None
    );

    // Wanted again while a whole read without it runs: the read queued after it is
    // fresh too.
    m.unwant_slice(Slice::Tasks);
    let agents = m.begin_refresh(&[Slice::Agents]).unwrap();
    assert_eq!(m.want_slice(Slice::Tasks), Effect::None);
    assert_eq!(
        refresh_effects(&m.full_read_done(&agents, Ok(quiet_view()), now())),
        vec![(vec![Slice::Tasks], true)]
    );
    let read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    assert_eq!(
        m.full_read_done(&read, Ok(quiet_view()), now()),
        Effect::None
    );

    // Wanted again while a whole read covering it runs: one that may answer from peers'
    // cache is followed by a fresh read of it; a fresh one does.
    m.unwant_slice(Slice::Tasks);
    let cached = m.begin_refresh(&Slice::ALL).unwrap();
    assert_eq!(m.want_slice(Slice::Tasks), Effect::None);
    assert_eq!(
        refresh_effects(&m.full_read_done(&cached, Ok(quiet_view()), now())),
        vec![(vec![Slice::Tasks], true)]
    );
    let read = m.begin_refresh_with(&[Slice::Tasks], true).unwrap();
    assert_eq!(
        m.full_read_done(&read, Ok(quiet_view()), now()),
        Effect::None
    );
    m.unwant_slice(Slice::Tasks);
    let fresh = m.begin_refresh_with(&Slice::ALL, true).unwrap();
    assert_eq!(m.want_slice(Slice::Tasks), Effect::None);
    assert_eq!(
        m.full_read_done(&fresh, Ok(quiet_view()), now()),
        Effect::None
    );

    // A host slice wanted again alone still takes peers' reply cache.
    m.unwant_slice(Slice::Friction);
    assert_eq!(
        m.want_slice(Slice::Friction),
        Effect::Refresh {
            slices: vec![Slice::Friction],
            fresh: false,
        }
    );
}

#[test]
fn changed_item_id_validation_concurrency_cap_and_mismatched_reply_drop() {
    let mut m = following();
    m.unwant_slice(Slice::Friction);

    // 1) Invalid ChangedEvent.id shapes are ignored (never spawn item reads).
    for bad in [
        "--help",
        "--json",
        "../hub-t1",
        "hub-d1", // decision id on tasks event
        "hub-t0",
        "hub-tabc",
        "hub-t1 extra",
    ] {
        assert_eq!(
            m.on_bus(&changed_id("hub", "tasks", bad)),
            Effect::None,
            "bad task id {bad:?} must be rejected"
        );
    }
    assert!(m.reads.items_in_flight.is_empty());

    // 2) Concurrent item reads are capped at MAX_IN_FLIGHT_ITEM_READS; the next falls
    // back to a single slice refresh.
    let mut in_flight = Vec::new();
    for n in 1..=MAX_IN_FLIGHT_ITEM_READS {
        let id = format!("hub-t{n}");
        let r = one_item_read(m.on_bus(&changed_id("hub", "tasks", &id)));
        assert_eq!(r.id, id);
        in_flight.push(r);
    }
    assert_eq!(m.reads.items_in_flight.len(), MAX_IN_FLIGHT_ITEM_READS);
    let overflow = m.on_bus(&changed_id(
        "hub",
        "tasks",
        &format!("hub-t{}", MAX_IN_FLIGHT_ITEM_READS + 1),
    ));
    assert_eq!(
        overflow,
        Effect::Refresh {
            slices: vec![Slice::Tasks],
            fresh: true,
        }
    );

    // 3) Reply whose row.id differs from requested read.id is dropped cleanly.
    let req = &in_flight[0]; // requested hub-t1
    let orig_t2 = m
        .view
        .tasks
        .iter()
        .find(|t| t.id == "hub-t2")
        .unwrap()
        .clone();
    let mut wrong = orig_t2.clone();
    wrong.title = "SPOOFED OVERWRITE".into();
    assert_eq!(
        m.item_read_done(
            req,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: wrong,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    assert_eq!(
        m.view.tasks.iter().find(|t| t.id == "hub-t2").unwrap(),
        &orig_t2,
        "mismatched reply must not mutate hub-t2"
    );
    assert!(!m.task_details.contains_key("hub-t1"));
    assert!(!m.task_details.contains_key("hub-t2"));
}

#[test]
fn failed_item_read_surfaces_reason_on_selected_row() {
    let mut m = model();
    let t1_line = m
        .task_lines
        .iter()
        .position(|l| matches!(l, TaskLine::Item { index } if m.view.tasks[*index].id == "hub-t1"))
        .unwrap();
    let read = one_item_read(m.select_task_line(t1_line));
    assert_eq!(
        m.item_read_done(&read, Err("store bus timeout\nsecond line".into()), now()),
        Effect::None
    );
    assert_eq!(m.task_detail_error(), Some("store bus timeout second line"));
    let i = m.task().unwrap();
    let detail = tasks::detail(&m.view, i, m.task_detail(), m.task_detail_error(), now());
    assert!(
        detail.contains("unavailable: store bus timeout second line"),
        "{detail}"
    );

    // A subsequent successful detail read clears the row error.
    let read2 = one_item_read(m.select_task_line(t1_line));
    let row = m.view.tasks[i].clone();
    assert_eq!(
        m.item_read_done(
            &read2,
            Ok(ItemAnswer::Task(Box::new(TaskDetail {
                item: row,
                ..TaskDetail::default()
            }))),
            now(),
        ),
        Effect::None
    );
    assert_eq!(m.task_detail_error(), None);
}

#[test]
fn changed_tasks_refreshes_compat_friction_slice_when_wanted() {
    // 1. Friction wanted WITHOUT Tasks: Changed("tasks") still refreshes Slice::Friction.
    let mut m = following();
    m.set_wanted_slices([Slice::Agents, Slice::Friction]);
    let r = one_read(m.on_bus(&changed_id("hub", "tasks", "hub-t42")));
    assert_eq!(r.host, "hub");
    assert_eq!(r.slices, vec![Slice::Friction]);
    assert!(r.fresh);
    assert_eq!(
        m.host_read_done(&r, Ok(host_view("hub")), now()),
        Effect::None
    );

    let r_empty = one_read(m.on_bus(&changed("hub", "tasks")));
    assert_eq!(r_empty.host, "hub");
    assert_eq!(r_empty.slices, vec![Slice::Friction]);
    assert_eq!(
        m.host_read_done(&r_empty, Ok(host_view("hub")), now()),
        Effect::None
    );

    // 2. BOTH Tasks and Friction wanted: Changed("tasks", id) emits BOTH ItemRead and Friction host read.
    let mut both = following();
    both.set_wanted_slices([Slice::Tasks, Slice::Friction]);
    let eff = both.on_bus(&changed_id("hub", "tasks", "hub-t2"));
    let items = read_items(&eff);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].id, "hub-t2");
    assert_eq!(read_hosts(&eff), vec!["hub"]);
    let Effect::Batch(parts) = eff else {
        panic!("expected Batch(ReadItems, ReadHosts), got {eff:?}");
    };
    let fric_read = parts
        .into_iter()
        .find_map(|e| match e {
            Effect::ReadHosts(mut rs) => Some(rs.remove(0)),
            _ => None,
        })
        .expect("expected Friction host read");
    assert_eq!(fric_read.slices, vec![Slice::Friction]);
    assert_eq!(
        both.host_read_done(&fric_read, Ok(host_view("hub")), now()),
        Effect::None
    );

    // Empty id refreshes BOTH fleet Tasks and host Friction.
    let eff_all = both.on_bus(&changed("hub", "tasks"));
    assert_eq!(refresh_effects(&eff_all), vec![(vec![Slice::Tasks], true)]);
    assert_eq!(read_hosts(&eff_all), vec!["hub"]);

    // 3. Stamped host_ver gates Slice::Friction refresh on Changed("tasks").
    let mut ver_m = following();
    ver_m.set_wanted_slices([Slice::Friction]);
    let r0 = ver_m.begin_refresh(&[Slice::Friction]).unwrap();
    let mut init = quiet_view();
    for h in &mut init.hosts {
        if h.host == "hub" {
            h.bus_instance = "inst-f".into();
            h.host_ver = 20;
        }
    }
    assert_eq!(ver_m.full_read_done(&r0, Ok(init), now()), Effect::None);
    assert_eq!(
        ver_m.on_bus_at(&changed_id("hub", "tasks", "hub-t7"), "inst-f", 20),
        Effect::None
    );
    let r_v = one_read(ver_m.on_bus_at(&changed_id("hub", "tasks", "hub-t7"), "inst-f", 21));
    assert_eq!(r_v.slices, vec![Slice::Friction]);
    assert!(!r_v.fresh);

    // 4. Neither Tasks nor Friction wanted -> Effect::None.
    let mut agents_only = following();
    agents_only.set_wanted_slices([Slice::Agents]);
    assert_eq!(
        agents_only.on_bus(&changed_id("hub", "tasks", "hub-t2")),
        Effect::None
    );

    // 5. Malformed task id on Changed("tasks") must NOT trigger a Friction refresh either.
    let mut fric_only = following();
    fric_only.set_wanted_slices([Slice::Friction]);
    assert_eq!(
        fric_only.on_bus(&changed_id("hub", "tasks", "--help")),
        Effect::None
    );

    // 6. Changed("tasks") arriving during an in-flight full read marks Friction stale
    //    and triggers a follow-up Friction host read once the full read lands.
    let full = fric_only.begin_refresh(&[Slice::Friction]).unwrap();
    assert_eq!(
        fric_only.on_bus(&changed_id("hub", "tasks", "hub-t9")),
        Effect::None
    );
    let follow = one_read(fric_only.full_read_done(&full, Ok(quiet_view()), now()));
    assert_eq!(follow.host, "hub");
    assert_eq!(follow.slices, vec![Slice::Friction]);
}
