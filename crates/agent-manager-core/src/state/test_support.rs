use agent_manage::{Slice, View};
use jiff::Timestamp;

use crate::agents::AgentLine;
use crate::commands::{Command, Output};
use crate::fixture;
use crate::follow::{BusLine, Ended, HostRead, ItemRead};

use super::{Effect, Model};

pub(super) fn model() -> Model {
    let mut m = Model::with_slices(Slice::ALL);
    m.set_view(
        fixture::view(fixture::default_now()),
        fixture::default_now(),
    );
    m
}

pub(super) fn status(host: &str, agent: &str, event: &str) -> BusLine {
    BusLine::Status(crate::follow::StatusEvent {
        host: host.into(),
        agent: agent.into(),
        status: "processing".into(),
        event: event.into(),
        detail: "Bash: ls".into(),
        tool: "Bash".into(),
        at: "2026-12-03T15:00:00-06:00".into(),
        ..Default::default()
    })
}

pub(super) fn changed(host: &str, what: &str) -> BusLine {
    BusLine::Changed {
        host: host.into(),
        what: what.into(),
        id: String::new(),
    }
}

pub(super) fn now() -> Timestamp {
    fixture::default_now()
}

/// A model whose whole view came in through a read, following all slices.
pub(super) fn following() -> Model {
    let mut m = Model::with_slices(Slice::ALL);
    let Effect::Refresh { slices, fresh } = m.start_follow() else {
        panic!("start_follow should request a refresh");
    };
    assert!(fresh, "start_follow refresh should bypass cache");
    let read = m.begin_refresh_with(&slices, fresh).expect("a read");
    assert_eq!(
        m.full_read_done(&read, Ok(quiet_view()), now()),
        Effect::None
    );
    m
}

/// The fixture with every host's tokens counted, so no read follows on its own.
pub(super) fn quiet_view() -> View {
    let mut v = fixture::view(now());
    for h in &mut v.hosts {
        h.usage_pending = 0;
    }
    v
}

pub(super) fn host_view(host: &str) -> View {
    let mut v = quiet_view();
    v.hosts.retain(|h| h.host == host);
    v
}

pub(super) fn one_read(e: Effect) -> HostRead {
    match e {
        Effect::ReadHosts(mut r) if r.len() == 1 => r.remove(0),
        other => panic!("expected one host read, got {other:?}"),
    }
}

pub(super) fn read_hosts(e: &Effect) -> Vec<String> {
    match e {
        Effect::ReadHosts(r) => r.iter().map(|r| r.host.clone()).collect(),
        Effect::Batch(items) => items.iter().flat_map(read_hosts).collect(),
        _ => Vec::new(),
    }
}

pub(super) fn read_items(e: &Effect) -> Vec<ItemRead> {
    match e {
        Effect::ReadItems(r) => r.clone(),
        Effect::Batch(items) => items.iter().flat_map(read_items).collect(),
        _ => Vec::new(),
    }
}

pub(super) fn refresh_effects(e: &Effect) -> Vec<(Vec<Slice>, bool)> {
    match e {
        Effect::Refresh { slices, fresh } => vec![(slices.clone(), *fresh)],
        Effect::Batch(items) => items.iter().flat_map(refresh_effects).collect(),
        _ => Vec::new(),
    }
}

pub(super) fn first_agent(m: &Model) -> (String, String) {
    let h = m
        .view
        .hosts
        .iter()
        .find(|h| h.reachable && !h.agents.is_empty())
        .unwrap();
    (h.host.clone(), h.agents[0].name.clone())
}

pub(super) fn agent_row<'a>(m: &'a Model, host: &str, agent: &str) -> &'a crate::AgentRow {
    let h = m.view.hosts.iter().find(|h| h.host == host).unwrap();
    h.agents.iter().find(|a| a.name == agent).unwrap()
}

pub(super) fn end(connected: bool) -> Ended {
    Ended {
        why: "the stream ended; it last said: Error: subscription closed".into(),
        connected,
    }
}

pub(super) fn line_of(m: &Model, name: &str) -> usize {
    m.agent_lines
        .iter()
        .position(|l| match l {
            AgentLine::Agent { host, agent, .. } => m.view.hosts[*host].agents[*agent].name == name,
            _ => false,
        })
        .unwrap()
}

pub(super) fn ok(command: &Command, stdout: &str) -> Output {
    Output {
        command: command.clone(),
        code: Some(0),
        stdout: stdout.to_string(),
        stderr: String::new(),
        elapsed_ms: 5,
        error: String::new(),
    }
}

pub(super) fn one_item_read(e: Effect) -> ItemRead {
    match e {
        Effect::ReadItems(mut r) if r.len() == 1 => r.remove(0),
        other => panic!("expected one item read, got {other:?}"),
    }
}

pub(super) fn changed_id(host: &str, what: &str, id: &str) -> BusLine {
    BusLine::Changed {
        host: host.into(),
        what: what.into(),
        id: id.into(),
    }
}
