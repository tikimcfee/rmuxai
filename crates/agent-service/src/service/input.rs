//! Typing into an agent's terminal for a view of it: the bus's `input` op,
//! and `agent screen NAME`'s own relay for an agent on this host. Each
//! session's open and close goes in this host's command log (who asked, for
//! which agent, and why it closed), never what it typed.

use std::sync::Arc;
use std::time::Duration;

use agent_bus::{
    INPUT_IDLE, InputFailed, InputItem, InputSent, MAX_INPUT_BATCH, MAX_INPUT_SESSIONS,
};
use agent_store::{CommandRecord, Store, Time};
use agent_termd::input::{Item, Label, Limits, Opened, Relay, Sent};
use anyhow::Result;

use super::agent_service::AgentService;

/// The bus's bounds for `input` sessions.
pub fn input_limits() -> Limits {
    Limits {
        max_sessions: MAX_INPUT_SESSIONS,
        idle: INPUT_IDLE,
        max_batch: MAX_INPUT_BATCH,
    }
}

/// A relay whose sessions' closes go in `svc`'s command log.
pub fn input_relay(svc: &AgentService) -> Relay {
    input_relay_with_close(svc, |_| {})
}

/// A relay whose sessions' closes go in `svc`'s command log and notify
/// `on_close` with the closed session id (covering explicit close, idle reap,
/// `close_all`, and terminal-gone removal inside `Relay::with`).
pub(crate) fn input_relay_with_close(
    svc: &AgentService,
    on_close: impl Fn(&str) + Send + Sync + 'static,
) -> Relay {
    let store = Arc::clone(svc.storage());
    let host = svc.cfg.host.clone();
    let build_id = svc.build_id.clone();
    let events = svc.events.clone();
    Relay::with_hook(
        input_limits(),
        Some(Box::new(move |c| {
            on_close(c.session);
            let mut args = vec!["input".into(), "close".into(), c.label.agent.clone()];
            args.extend(["--from".into(), c.label.from.clone()]);
            args.extend(["--why".into(), c.why.to_string()]);
            log(
                &store,
                &host,
                &build_id,
                events.as_deref(),
                args,
                c.open_for,
            );
        })),
    )
}

/// Opens a session typing into agent `name`'s terminal for `from`
/// (`name@host`, `user@host`), logging it.
pub fn open_input(svc: &AgentService, relay: &Relay, name: &str, from: &str) -> Result<Opened> {
    open_input_with_viewport(svc, relay, name, from, None)
}

/// [`open_input`] with an optional 1.9 advisory `viewport`.
pub fn open_input_with_viewport(
    svc: &AgentService,
    relay: &Relay,
    name: &str,
    from: &str,
    viewport: Option<agent_termd::input::Size>,
) -> Result<Opened> {
    let (ns, id) = svc.screen_target(name)?;
    open_input_target(
        svc,
        relay,
        &ns,
        &id,
        name,
        from,
        &svc.cfg.host,
        viewport,
        false,
    )
}

/// Opens a session typing into terminal `(ns, id)` for `from`, logging it
/// under `target_label` (an agent name, or `"<ns>/<terminal>"`). `device` is
/// the host the viewer is on (used in `HELLO.client` as `rmuxai-input/<device>`).
/// When `watched` is true, the session is exempt from the 60s idle reaper
/// because a viewer liveliness token controls its lifetime.
#[allow(clippy::too_many_arguments)]
pub fn open_input_target(
    svc: &AgentService,
    relay: &Relay,
    ns: &str,
    id: &str,
    target_label: &str,
    from: &str,
    device: &str,
    viewport: Option<agent_termd::input::Size>,
    watched: bool,
) -> Result<Opened> {
    let from = if from.is_empty() { "remote" } else { from };
    let label = Label {
        agent: target_label.to_owned(),
        from: from.to_owned(),
    };
    let o = relay.open_with_options(ns, id, label, device, viewport, !watched)?;
    let args = vec![
        "input".into(),
        "open".into(),
        target_label.to_owned(),
        "--from".into(),
        from.to_owned(),
    ];
    log(
        svc.storage(),
        &svc.cfg.host,
        &svc.build_id,
        svc.events.as_deref(),
        args,
        Duration::ZERO,
    );
    Ok(o)
}

/// What a batch did, as the `input` op answers it.
pub fn input_sent(s: Sent) -> InputSent {
    InputSent {
        seq: s.seq,
        written: s.written,
        duplicate: s.duplicate,
        failed: s.failed.map(|f| InputFailed {
            item: f.item,
            code: f.code,
            message: f.message,
        }),
        owner: Some(s.owner),
        generation: s.generation,
        role_reason: s.role_reason.unwrap_or_default(),
        conn: s.conn,
        owner_seq: s.owner_seq,
    }
}

/// A `send`'s items as the relay applies them.
pub fn input_items(items: &[InputItem]) -> Result<Vec<Item>> {
    items
        .iter()
        .enumerate()
        .map(|(i, it)| {
            it.check()
                .map_err(|e| anyhow::anyhow!("input item {i}: {e}"))?;
            Ok(if let Some(b) = it.decoded()? {
                Item::Bytes(b)
            } else if let Some(k) = &it.key {
                Item::Key(k.to_wire(0))
            } else if let Some(m) = &it.mouse {
                Item::Mouse(m.to_wire(0))
            } else {
                Item::Paste {
                    text: it.paste.clone().unwrap_or_default(),
                    allow_unsafe: it.allow_unsafe,
                }
            })
        })
        .collect()
}

/// Writes a row in the command log and publishes `CHANGED_HISTORY`, best effort.
fn log(
    store: &Store,
    host: &str,
    build_id: &str,
    events: Option<&dyn super::events::EventPublisher>,
    args: Vec<String>,
    took: Duration,
) {
    let mut rec = CommandRecord {
        started_at: Time::now(),
        duration_ms: took.as_millis() as i64,
        host: host.to_owned(),
        args,
        build: build_id.to_owned(),
        ..Default::default()
    };
    if store.log_command(&mut rec).is_ok()
        && let Some(events) = events
    {
        let _ = events.publish_changed(&agent_bus::ChangedEvent {
            host: host.to_owned(),
            what: agent_bus::CHANGED_HISTORY.to_string(),
            id: String::new(),
            at: agent_bus::Time::now(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_store::CommandFilter;

    #[test]
    fn log_records_supplied_build_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("rmuxai.db")).unwrap();
        log(
            &store,
            "hub",
            "abc1234-dirty",
            None,
            vec!["input".into(), "open".into(), "worker".into()],
            Duration::from_millis(5),
        );
        let rows = store.list_commands(&CommandFilter::default()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].host, "hub");
        assert_eq!(rows[0].build, "abc1234-dirty");
    }
}
