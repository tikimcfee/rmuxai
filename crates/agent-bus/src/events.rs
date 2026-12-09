//! Status events and `wait` (`internal/natsbus/events.go`).

use std::sync::Mutex;
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use agent_base::gostd::time::format_duration;
use agent_base::util::sanitize_terminal;

use crate::client::{Conn, LocalConnector, Msg, SubscribeKey, Subscription};
use crate::contract::{
    AgentChangeEvent, ChangedEvent, ErrNoBus, FocusEvent, LINE_MESSAGE, MESSAGE_PREVIEW_CHARS,
    MessageLine, SessionEvent, StatusEvent, host_of_key, is_no_bus, is_valid_name, subject_alive,
    subject_changed, subject_focus, subject_lifecycle, subject_message, subject_session,
    subject_status, validate_agent, validate_host,
};
use crate::gotime::Time;
use crate::runtime::{Context, block_on};

/// Bounds how long a short-lived process waits for its buffered events to reach
/// the bus before it exits.
pub const DEFAULT_FLUSH_TIMEOUT: Duration = Duration::from_millis(200);

const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);
const EVENT_RECHECK_DELAY: Duration = Duration::from_millis(1500);

/// Publishes `ev` on `subject_status(ev.host, ev.agent)`. Like any put it only
/// queues: flush before the process exits.
pub fn publish_status(nc: &Conn, ev: &StatusEvent) -> anyhow::Result<()> {
    validate_host(&ev.host)?;
    validate_agent(&ev.agent)?;
    let data = serde_json::to_vec(ev).map_err(|e| anyhow::anyhow!("encoding status event: {e}"))?;
    nc.publish(&subject_status(&ev.host, &ev.agent), data)
}

/// Publishes `ev` on `subject_focus(ev.host)`. `ev.agent` may be `""` when
/// clearing focus (`agent focus --clear`), otherwise it must be a valid agent
/// name. Like any put it only queues: flush before exiting.
pub fn publish_focus(nc: &Conn, ev: &FocusEvent) -> anyhow::Result<()> {
    validate_host(&ev.host)?;
    if !ev.agent.is_empty() {
        validate_agent(&ev.agent)?;
    }
    let data = serde_json::to_vec(ev).map_err(|e| anyhow::anyhow!("encoding focus event: {e}"))?;
    nc.publish(&subject_focus(&ev.host), data)
}

/// Publishes `line` on `subject_message(host)`, `host` being the one its
/// `msg` names: the recording host. Like any put it only queues: flush
/// before exiting.
pub fn publish_message_line(nc: &Conn, line: &MessageLine) -> anyhow::Result<()> {
    let host = line.host();
    validate_host(host)?;
    let data =
        serde_json::to_vec(line).map_err(|e| anyhow::anyhow!("encoding message line: {e}"))?;
    nc.publish(&subject_message(host), data)
}

/// Publishes `ev` on `subject_lifecycle(ev.host, ev.agent)`. Like any put it only queues: flush
/// before exiting.
pub fn publish_agent_change(nc: &Conn, ev: &AgentChangeEvent) -> anyhow::Result<()> {
    validate_host(&ev.host)?;
    validate_agent(&ev.agent)?;
    let data = serde_json::to_vec(ev).map_err(|e| anyhow::anyhow!("encoding agent change: {e}"))?;
    nc.publish(&subject_lifecycle(&ev.host, &ev.agent), data)
}

/// Publishes `ev` on `subject_session(ev.host)`. Like any put it only queues: flush before
/// exiting.
pub fn publish_session(nc: &Conn, ev: &SessionEvent) -> anyhow::Result<()> {
    validate_host(&ev.host)?;
    if !ev.agent.is_empty() {
        validate_agent(&ev.agent)?;
    }
    let data =
        serde_json::to_vec(ev).map_err(|e| anyhow::anyhow!("encoding session event: {e}"))?;
    nc.publish(&subject_session(&ev.host), data)
}

/// Publishes `ev` on `subject_changed(ev.host)`. Like any put it only queues: flush before
/// exiting.
pub fn publish_changed(nc: &Conn, ev: &ChangedEvent) -> anyhow::Result<()> {
    validate_host(&ev.host)?;
    let data =
        serde_json::to_vec(ev).map_err(|e| anyhow::anyhow!("encoding changed event: {e}"))?;
    nc.publish(&subject_changed(&ev.host), data)
}

/// Parses an agent change published on `rmux/<host>/agent/<name>/lifecycle`
/// ([`subject_lifecycle`]), rejecting any whose host
/// or agent isn't the key's, and sanitizing its text.
pub fn decode_agent_change(msg: &Msg) -> anyhow::Result<AgentChangeEvent> {
    let mut ev: AgentChangeEvent = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding agent change on {}: {e}", msg.subject))?;
    if !is_valid_name(&ev.host)
        || !is_valid_name(&ev.agent)
        || msg.subject != subject_lifecycle(&ev.host, &ev.agent)
    {
        anyhow::bail!(
            "agent change on {} claims to be from {}@{}",
            msg.subject,
            quote(&ev.agent),
            quote(&ev.host)
        );
    }
    ev.change = sanitize_terminal(&ev.change);
    ev.reason = sanitize_terminal(&ev.reason);
    ev.namespace = sanitize_terminal(&ev.namespace);
    ev.session = sanitize_terminal(&ev.session);
    Ok(ev)
}

/// Parses a session event published on `rmux/<host>/session`, rejecting any whose host isn't
/// the key's or whose agent isn't a name, and sanitizing its text.
pub fn decode_session_event(msg: &Msg) -> anyhow::Result<SessionEvent> {
    let mut ev: SessionEvent = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding session event on {}: {e}", msg.subject))?;
    if !is_valid_name(&ev.host) || msg.subject != subject_session(&ev.host) {
        anyhow::bail!(
            "session event on {} claims to be from host {}",
            msg.subject,
            quote(&ev.host)
        );
    }
    if !ev.agent.is_empty() && !is_valid_name(&ev.agent) {
        anyhow::bail!(
            "session event on {} has invalid agent name {}",
            msg.subject,
            quote(&ev.agent)
        );
    }
    ev.harness = sanitize_terminal(&ev.harness);
    ev.session_id = sanitize_terminal(&ev.session_id);
    ev.event = sanitize_terminal(&ev.event);
    ev.status = sanitize_terminal(&ev.status);
    Ok(ev)
}

/// Parses a changed event published on `rmux/<host>/changed`, rejecting any whose host isn't
/// the key's, and sanitizing its text.
pub fn decode_changed_event(msg: &Msg) -> anyhow::Result<ChangedEvent> {
    let mut ev: ChangedEvent = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding changed event on {}: {e}", msg.subject))?;
    if !is_valid_name(&ev.host) || msg.subject != subject_changed(&ev.host) {
        anyhow::bail!(
            "changed event on {} claims to be from host {}",
            msg.subject,
            quote(&ev.host)
        );
    }
    ev.what = sanitize_terminal(&ev.what);
    ev.id = sanitize_terminal(&ev.id);
    Ok(ev)
}

pub use agent_wire::{BusEvent, CONNECTED_DROPPED, CONNECTED_RECONNECTED, CONNECTED_START};

fn waiting(host: &str) -> BusEvent {
    BusEvent::Waiting {
        host: host.to_string(),
        at: crate::gotime::now(),
    }
}

fn connected(reason: &str) -> BusEvent {
    BusEvent::Connected {
        reason: reason.to_string(),
        at: crate::gotime::now(),
    }
}

enum HostFilter {
    All,
    List(Vec<String>),
}

impl HostFilter {
    fn matches(&self, host: &str) -> bool {
        match self {
            HostFilter::All => true,
            HostFilter::List(list) => list.iter().any(|h| h == host),
        }
    }
}

/// Every kind of event the subscribed hosts' buses carry, decoded and checked, from
/// [`subscribe_all_kinds`] or [`subscribe_all_kinds_hosts`].
pub struct AllKinds {
    sub: Subscription,
    own_host: String,
    hosts: HostFilter,
    agent: String,
    /// Whether this host's own alive token is held, as last seen: `None` before it was
    /// seen. Its going and coming back is this process's link to its bus coming back.
    own_up: Option<bool>,
    /// Connected (start) was emitted: this host's own alive token came over the
    /// subscription.
    started: bool,
    pending: std::collections::VecDeque<BusEvent>,
}

/// Builds the exact [`SubscribeKey`] list for `subscribe_all_kinds` / `subscribe_all_kinds_hosts`.
///
/// For `hosts == &["*"]`, subscribes to wildcard keys including `rmux/*/alive`.
/// For an explicit host list, subscribes only to each named host's exact keys
/// (`status`, `lifecycle`, `session`, `changed`, `message`, `alive`), plus `own_host`'s
/// exact alive token if `own_host` is not already listed (needed for `connected` start/reconnect).
pub fn all_kinds_keys(hosts: &[&str], own_host: &str, agent: &str) -> Vec<SubscribeKey> {
    if hosts == ["*"] {
        return vec![
            SubscribeKey::Put(subject_status("*", agent)),
            SubscribeKey::Put(subject_lifecycle("*", agent)),
            SubscribeKey::Put(subject_session("*")),
            SubscribeKey::Put(subject_changed("*")),
            SubscribeKey::Put(subject_message("*")),
            SubscribeKey::Alive(subject_alive("*")),
        ];
    }
    let mut seen: Vec<&str> = Vec::with_capacity(hosts.len());
    let mut keys = Vec::with_capacity(hosts.len() * 6 + 1);
    for &h in hosts {
        if seen.contains(&h) {
            continue;
        }
        seen.push(h);
        keys.push(SubscribeKey::Put(subject_status(h, agent)));
        keys.push(SubscribeKey::Put(subject_lifecycle(h, agent)));
        keys.push(SubscribeKey::Put(subject_session(h)));
        keys.push(SubscribeKey::Put(subject_changed(h)));
        keys.push(SubscribeKey::Put(subject_message(h)));
        keys.push(SubscribeKey::Alive(subject_alive(h)));
    }
    if !own_host.is_empty() && !seen.contains(&own_host) {
        keys.push(SubscribeKey::Alive(subject_alive(own_host)));
    }
    keys
}

/// Subscribes to every event kind `host` publishes (`"*"`: every host): status and agent
/// changes for `agent` (`"*"`: every agent), its session events (with an agent named, only
/// those the agent owns), what changed in its store, and its `agent bus run`'s liveliness.
///
/// [`BusEvent::Connected`] (start) comes when this host's own alive token first arrives over
/// the subscription (from the liveliness history at once, or when `agent bus run` comes up):
/// that proves the subscription delivers end to end and this host's bus runs. Until then
/// none comes (with no `bus run` here, the stream waits); events that come before it are
/// covered by the re-read it asks for. It comes again (reconnected) each time this host's
/// own token comes back after going (its bus restarted, or this process's link to it).
pub fn subscribe_all_kinds(nc: &Conn, host: &str, agent: &str) -> anyhow::Result<AllKinds> {
    subscribe_all_kinds_with(nc, host, agent, crate::client::QUEUE_CAPACITY)
}

/// [`subscribe_all_kinds`] with a queue of `capacity` events (tests: a small one drops).
pub fn subscribe_all_kinds_with(
    nc: &Conn,
    host: &str,
    agent: &str,
    capacity: usize,
) -> anyhow::Result<AllKinds> {
    if host == "*" {
        if agent != "*" {
            validate_agent(agent)?;
        }
        let own_host = nc.host().to_string();
        let keys = all_kinds_keys(&["*"], &own_host, agent);
        return open_all_kinds(nc, own_host, HostFilter::All, agent, &keys, capacity);
    }
    subscribe_all_kinds_hosts_with(nc, &[host], agent, capacity)
}

/// Subscribes to every event kind for only the exact hosts listed in `hosts`: each host's
/// status, lifecycle, session, changed, message, and alive keys, plus this host's own alive
/// token (so [`BusEvent::Connected`] start/reconnect works even when this host isn't listed).
pub fn subscribe_all_kinds_hosts(
    nc: &Conn,
    hosts: &[&str],
    agent: &str,
) -> anyhow::Result<AllKinds> {
    subscribe_all_kinds_hosts_with(nc, hosts, agent, crate::client::QUEUE_CAPACITY)
}

/// [`subscribe_all_kinds_hosts`] with a queue of `capacity` events.
pub fn subscribe_all_kinds_hosts_with(
    nc: &Conn,
    hosts: &[&str],
    agent: &str,
    capacity: usize,
) -> anyhow::Result<AllKinds> {
    if hosts.is_empty() {
        anyhow::bail!("subscribing to events: expected at least one host name");
    }
    let mut dedup: Vec<String> = Vec::with_capacity(hosts.len());
    for &h in hosts {
        validate_host(h)?;
        if !dedup.iter().any(|x| x == h) {
            dedup.push(h.to_string());
        }
    }
    if agent != "*" {
        validate_agent(agent)?;
    }
    let own_host = nc.host().to_string();
    let refs: Vec<&str> = dedup.iter().map(String::as_str).collect();
    let keys = all_kinds_keys(&refs, &own_host, agent);
    open_all_kinds(
        nc,
        own_host,
        HostFilter::List(dedup),
        agent,
        &keys,
        capacity,
    )
}

fn open_all_kinds(
    nc: &Conn,
    own_host: String,
    hosts: HostFilter,
    agent: &str,
    keys: &[SubscribeKey],
    capacity: usize,
) -> anyhow::Result<AllKinds> {
    let sub = nc
        .subscribe_keys_with(keys, capacity)
        .map_err(|e| anyhow::anyhow!("subscribing to events: {e}"))?;
    nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
        .map_err(|e| anyhow::anyhow!("subscribing to events: {e}"))?;
    // Ask once whether this host's bus run holds its token: a get that ends with no reply,
    // or times out before this host's token arrives, says it doesn't so the stream says it
    // waits rather than failing or looking hung. (If this host's token already arrived in
    // the partial keys before a timeout, treat it as up; the live subscription still starts
    // it if it arrives later.)
    let pending = start_pending(
        &own_host,
        own_alive_from_check(nc.alive_now(&subject_alive(&own_host), SUBSCRIBE_FLUSH_TIMEOUT)),
    )?;
    Ok(AllKinds {
        sub,
        own_host,
        hosts,
        agent: agent.to_string(),
        own_up: None,
        started: false,
        pending,
    })
}

/// Interprets the initial own-host [`Conn::alive_now`] check for [`open_all_kinds`]:
/// a liveliness query timeout preserves any partial keys already collected (treating
/// empty partial keys as not yet up so the stream emits `waiting`), while a real
/// session/bus failure is propagated to fail the subscription.
fn own_alive_from_check(res: anyhow::Result<Vec<String>>) -> anyhow::Result<bool> {
    match res {
        Ok(held) => Ok(!held.is_empty()),
        Err(e) => match e.downcast_ref::<crate::client::AliveTimeoutError>() {
            Some(t) => Ok(!t.partial_keys.is_empty()),
            None => Err(e),
        },
    }
}

/// The events a stream starts with, from whether this host's alive token is held now
/// (`alive`): waiting when it isn't. A failed check (the session died while subscribing)
/// fails the subscription.
fn start_pending(
    own_host: &str,
    alive: anyhow::Result<bool>,
) -> anyhow::Result<std::collections::VecDeque<BusEvent>> {
    let alive = alive.map_err(|e| anyhow::anyhow!("subscribing to events: {e:#}"))?;
    let mut pending = std::collections::VecDeque::new();
    if !alive {
        pending.push_back(waiting(own_host));
    }
    Ok(pending)
}

/// What this host's own alive token coming (`up`) or going says, given what was seen
/// before: the connected reason to emit, if any, and whether to say waiting. Waiting only
/// when the token was up: a delete before start, or a second one, says nothing new (the
/// start's waiting comes from the liveliness get).
fn own_token_seen(
    up: bool,
    own_up: &mut Option<bool>,
    started: &mut bool,
) -> (Option<&'static str>, bool) {
    let connected = if up && !*started {
        *started = true;
        Some(CONNECTED_START)
    } else if up && *own_up == Some(false) {
        Some(CONNECTED_RECONNECTED)
    } else {
        None
    };
    let waiting = !up && *own_up == Some(true);
    *own_up = Some(up);
    (connected, waiting)
}

impl AllKinds {
    /// The next event, waiting up to `timeout`: `Ok(None)` when none came, `Err` when the
    /// subscription closed. A message that doesn't decode, or speaks for another host than
    /// its key, comes as `Some(Err(..))`, to report and go on. Events this reader's queue
    /// dropped come as one [`CONNECTED_DROPPED`] (per time it fell behind), ahead of the
    /// events after them; before start, none (start's re-read covers them).
    #[allow(clippy::type_complexity)]
    pub fn next(&mut self, timeout: Duration) -> anyhow::Result<Option<anyhow::Result<BusEvent>>> {
        if let Some(ev) = self.pending.pop_front() {
            return Ok(Some(Ok(ev)));
        }
        if self.sub.take_dropped() && self.started {
            return Ok(Some(Ok(connected(CONNECTED_DROPPED))));
        }
        let msg = match self.sub.next_msg(timeout) {
            Ok(m) => m,
            Err(e) if format!("{e:#}") == "bus: timeout" => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(self.decode(&msg))
    }

    fn decode(&mut self, msg: &Msg) -> Option<anyhow::Result<BusEvent>> {
        let alive_host = host_of_key(&msg.subject, "alive");
        if !alive_host.is_empty() {
            let up = !msg.is_delete();
            let (connected, own_down) = if alive_host == self.own_host {
                own_token_seen(up, &mut self.own_up, &mut self.started)
            } else {
                (None, false)
            };
            let line = self.hosts.matches(alive_host).then(|| BusEvent::Alive {
                host: alive_host.to_string(),
                up,
                at: crate::gotime::now(),
            });
            // Connected goes ahead of the alive line that brought it; waiting after the
            // alive line that says this host's bus went.
            let mut out: Vec<BusEvent> = Vec::new();
            if let Some(why) = connected {
                out.push(self::connected(why));
            }
            out.extend(line);
            if own_down {
                out.push(waiting(&self.own_host));
            }
            let mut out = out.into_iter();
            let first = out.next()?;
            self.pending.extend(out);
            return Some(Ok(first));
        }
        if msg.subject.ends_with("/status") {
            return Some(decode_status_event(msg).map(BusEvent::Status));
        }
        if !host_of_key(&msg.subject, "session").is_empty() {
            return match decode_session_event(msg) {
                Ok(ev) if self.agent != "*" && ev.agent != self.agent => None,
                r => Some(r.map(BusEvent::Session)),
            };
        }
        if !host_of_key(&msg.subject, "changed").is_empty() {
            return Some(decode_changed_event(msg).map(BusEvent::Changed));
        }
        if !host_of_key(&msg.subject, "message").is_empty() {
            return match decode_message_line(msg) {
                Ok(line)
                    if self.agent != "*"
                        && line
                            .to
                            .rsplit_once('@')
                            .is_none_or(|(name, _)| name != self.agent) =>
                {
                    None
                }
                r => Some(r.map(BusEvent::Message)),
            };
        }
        // The lifecycle key, the only one left.
        Some(decode_agent_change(msg).map(BusEvent::Agent))
    }

    /// Unsubscribes from every key.
    pub fn unsubscribe(&mut self) -> anyhow::Result<()> {
        self.sub.unsubscribe()
    }
}

/// Decodes any of the eight bus event subjects into a validated, sanitized
/// [`agent_wire::KindedEvent`]:
///
/// - `rmux/<host>/alive` -> [`agent_wire::KindedEvent::Alive`]
/// - `rmux/<host>/agent/<name>/status` -> [`agent_wire::KindedEvent::Status`]
/// - `rmux/<host>/agent/<name>/lifecycle` -> [`agent_wire::KindedEvent::Agent`]
/// - `rmux/<host>/session` -> [`agent_wire::KindedEvent::Session`]
/// - `rmux/<host>/changed` -> [`agent_wire::KindedEvent::Changed`]
/// - `rmux/<host>/message` -> [`agent_wire::KindedEvent::Message`]
/// - `rmux/<host>/focus` -> [`agent_wire::KindedEvent::Focus`]
/// - `rmux/<host>/focus/<client>` -> [`agent_wire::KindedEvent::ClientFocus`]
///
/// Returns `None` for any subject outside those eight event shapes.
pub fn decode_kinded_event(msg: &Msg) -> Option<anyhow::Result<agent_wire::KindedEvent>> {
    let parts: Vec<&str> = msg.subject.split('/').collect();
    if parts.first().copied() != Some(crate::contract::SUBJECT_ROOT) {
        return None;
    }
    match parts.as_slice() {
        [_, host, "alive"] if is_valid_name(host) => Some(Ok(agent_wire::KindedEvent::Alive {
            host: (*host).to_string(),
            up: !msg.is_delete(),
            at: crate::gotime::now(),
        })),
        [_, _, "agent", _, "status"] => {
            Some(decode_status_event(msg).map(agent_wire::KindedEvent::Status))
        }
        [_, _, "agent", _, "lifecycle"] => {
            Some(decode_agent_change(msg).map(agent_wire::KindedEvent::Agent))
        }
        [_, _, "session"] => Some(decode_session_event(msg).map(agent_wire::KindedEvent::Session)),
        [_, _, "changed"] => Some(decode_changed_event(msg).map(agent_wire::KindedEvent::Changed)),
        [_, _, "message"] => Some(decode_message_line(msg).map(agent_wire::KindedEvent::Message)),
        [_, _, "focus"] => Some(decode_focus_event(msg).map(agent_wire::KindedEvent::Focus)),
        [_, _, "focus", _] => Some(
            crate::client_focus::decode_client_focus(&msg.subject, &msg.data)
                .map(agent_wire::KindedEvent::ClientFocus),
        ),
        _ => None,
    }
}

/// Returns the originating host of a [`agent_wire::KindedEvent`], or `None` for
/// connection-level [`agent_wire::KindedEvent::Connected`] notices.
pub fn kinded_event_host(ev: &agent_wire::KindedEvent) -> Option<&str> {
    match ev {
        agent_wire::KindedEvent::Waiting { host, .. }
        | agent_wire::KindedEvent::Alive { host, .. } => Some(host.as_str()),
        agent_wire::KindedEvent::Status(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::Agent(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::Session(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::Changed(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::Message(e) => Some(e.host()),
        agent_wire::KindedEvent::Focus(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::ClientFocus(e) => Some(e.host.as_str()),
        agent_wire::KindedEvent::Connected { .. } => None,
    }
}

/// Checks a message line another host sent (published on `subject`, or in
/// its `list` reply when `subject` is `None`) and returns it with its text
/// fields sanitized: its `msg` and `to` must name `host`, and a published one
/// must have come on `host`'s own key, so a host can't speak for another.
pub fn check_message_line(
    mut line: MessageLine,
    host: &str,
    subject: Option<&str>,
) -> anyhow::Result<MessageLine> {
    let recorded = line.host().to_string();
    let to_host = line.to.rsplit_once('@').map_or("", |(_, h)| h);
    let to_name = line.to.rsplit_once('@').map_or("", |(n, _)| n);
    if line.r#type != LINE_MESSAGE
        || !is_valid_name(&recorded)
        || recorded != host
        || to_host != host
        || !is_valid_name(to_name)
        || subject.is_some_and(|s| s != subject_message(host))
    {
        anyhow::bail!(
            "message line {} for {} claims to be from host {}",
            quote(&line.msg),
            quote(&line.to),
            quote(host)
        );
    }
    line.origin = sanitize_terminal(&line.origin);
    line.from = sanitize_terminal(&line.from);
    line.state = sanitize_terminal(&line.state);
    line.via = sanitize_terminal(&line.via);
    line.preview = sanitize_terminal(&line.preview)
        .chars()
        .take(MESSAGE_PREVIEW_CHARS)
        .collect();
    Ok(line)
}

/// Parses a message line published on a message key
/// (`rmux/<host>/message`), rejecting any whose `msg` or `to` names another
/// host than the key (see [`check_message_line`]).
pub fn decode_message_line(msg: &Msg) -> anyhow::Result<MessageLine> {
    let line: MessageLine = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding message line on {}: {e}", msg.subject))?;
    let host = msg
        .subject
        .strip_prefix(&format!("{}/", crate::contract::SUBJECT_ROOT))
        .and_then(|rest| rest.strip_suffix("/message"))
        .unwrap_or("")
        .to_string();
    check_message_line(line, &host, Some(&msg.subject))
}

/// Subscribes to the message lines `host` publishes (`"*"` for every host)
/// and flushes, so lines published afterwards are guaranteed to arrive.
/// Decode each with [`decode_message_line`].
pub fn subscribe_message_lines(nc: &Conn, host: &str) -> anyhow::Result<Subscription> {
    if host != "*" {
        validate_host(host)?;
    }
    subscribe_flushed(nc, &subject_message(host), "message lines")
}

#[derive(Clone)]
enum SavedConnectError {
    NoBus,
    Closed,
    Other(String),
}

impl SavedConnectError {
    fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::NoBus => ErrNoBus.into(),
            Self::Closed => anyhow::anyhow!("bus: connection closed"),
            Self::Other(msg) => anyhow::anyhow!("{msg}"),
        }
    }
}

struct PublisherState {
    tried: bool,
    nc: Option<Conn>,
    err: Option<SavedConnectError>,
    last_kind: &'static str,
}

/// Publishes status and focus events over a connection it opens on first use,
/// so a process that never publishes never touches the bus.
pub struct Publisher {
    connect: LocalConnector,
    state: Mutex<PublisherState>,
}

impl Publisher {
    pub fn new(connect: impl Fn() -> anyhow::Result<Conn> + Send + Sync + 'static) -> Self {
        Self {
            connect: Box::new(connect),
            state: Mutex::new(PublisherState {
                tried: false,
                nc: None,
                err: None,
                last_kind: "events",
            }),
        }
    }

    pub fn publish_status(&self, ev: &StatusEvent) -> anyhow::Result<()> {
        let nc = self.conn_for("status events")?;
        publish_status(&nc, ev)
    }

    pub fn publish_focus(&self, ev: &FocusEvent) -> anyhow::Result<()> {
        let nc = self.conn_for("focus events")?;
        publish_focus(&nc, ev)
    }

    pub fn publish_message_line(&self, line: &MessageLine) -> anyhow::Result<()> {
        let nc = self.conn_for("message lines")?;
        publish_message_line(&nc, line)
    }

    pub fn publish_client_focus(&self, rec: &crate::ClientFocus) -> anyhow::Result<()> {
        let nc = self.conn_for("client focus")?;
        crate::publish_client_focus(&nc, rec)
    }

    pub fn publish_agent_change(&self, ev: &AgentChangeEvent) -> anyhow::Result<()> {
        let nc = self.conn_for("agent changes")?;
        publish_agent_change(&nc, ev)
    }

    pub fn publish_session(&self, ev: &SessionEvent) -> anyhow::Result<()> {
        let nc = self.conn_for("session events")?;
        publish_session(&nc, ev)
    }

    pub fn publish_changed(&self, ev: &ChangedEvent) -> anyhow::Result<()> {
        let nc = self.conn_for("changed events")?;
        publish_changed(&nc, ev)
    }

    fn conn_for(&self, kind: &'static str) -> anyhow::Result<Conn> {
        let mut st = self.state.lock().unwrap();
        st.last_kind = kind;
        if !st.tried {
            st.tried = true;
            match (self.connect)() {
                Ok(c) => st.nc = Some(c),
                Err(e) => {
                    st.err = Some(if is_no_bus(&e) {
                        SavedConnectError::NoBus
                    } else {
                        SavedConnectError::Other(format!("{e:#}"))
                    });
                }
            }
        }
        if let Some(ref nc) = st.nc {
            return Ok(nc.clone());
        }
        Err(st
            .err
            .clone()
            .unwrap_or(SavedConnectError::NoBus)
            .into_anyhow())
    }

    /// Waits up to `timeout` until the bus has received everything published so
    /// far. No-op if nothing was published.
    pub fn flush(&self, timeout: Duration) -> anyhow::Result<()> {
        let (nc, kind) = {
            let st = self.state.lock().unwrap();
            (st.nc.clone(), st.last_kind)
        };
        let Some(nc) = nc else {
            return Ok(());
        };
        nc.flush_timeout(timeout)
            .map_err(|e| anyhow::anyhow!("flushing {kind}: {e}"))
    }

    /// Flushes (bounded by [`DEFAULT_FLUSH_TIMEOUT`]) and closes the connection.
    /// Later publishes fail.
    pub fn close(&self) -> anyhow::Result<()> {
        let flush_res = self.flush(DEFAULT_FLUSH_TIMEOUT);
        let mut st = self.state.lock().unwrap();
        if let Some(nc) = st.nc.take() {
            nc.close();
        }
        st.tried = true;
        st.err = Some(SavedConnectError::Closed);
        flush_res
    }
}

/// Bounds `StatusEvent::session_id` decoded from remote hosts.
pub const MAX_STATUS_SESSION_ID_CHARS: usize = 256;
/// Bounds `StatusEvent::transcript` decoded from remote hosts.
pub const MAX_STATUS_TRANSCRIPT_CHARS: usize = 4096;

fn clean_status_field(s: &str, max_chars: usize) -> String {
    sanitize_terminal(&agent_base::util::strip_ansi(s))
        .chars()
        .filter(|c| !c.is_control())
        .take(max_chars)
        .collect()
}

/// Parses a message published on a status subject, rejecting any body whose
/// host or agent does not match the subject, and sanitizing/bounding remote
/// `session_id` and `transcript` fields.
pub fn decode_status_event(msg: &Msg) -> anyhow::Result<StatusEvent> {
    let mut ev: StatusEvent = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding status event on {}: {e}", msg.subject))?;
    if !is_valid_name(&ev.host)
        || !is_valid_name(&ev.agent)
        || msg.subject != subject_status(&ev.host, &ev.agent)
    {
        anyhow::bail!(
            "status event on {} claims to be from {}@{}",
            msg.subject,
            quote(&ev.agent),
            quote(&ev.host)
        );
    }
    ev.session_id = clean_status_field(&ev.session_id, MAX_STATUS_SESSION_ID_CHARS);
    ev.transcript = clean_status_field(&ev.transcript, MAX_STATUS_TRANSCRIPT_CHARS);
    Ok(ev)
}

/// Parses a message published on a focus subject (`rmux/<host>/focus`),
/// rejecting any body whose host does not match the subject or whose non-empty
/// agent name is invalid, and sanitizing remote text fields.
pub fn decode_focus_event(msg: &Msg) -> anyhow::Result<FocusEvent> {
    let mut ev: FocusEvent = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding focus event on {}: {e}", msg.subject))?;
    if !is_valid_name(&ev.host) || msg.subject != subject_focus(&ev.host) {
        anyhow::bail!(
            "focus event on {} claims to be from host {}",
            msg.subject,
            quote(&ev.host)
        );
    }
    if !ev.agent.is_empty() && !is_valid_name(&ev.agent) {
        anyhow::bail!(
            "focus event on {} has invalid agent name {}",
            msg.subject,
            quote(&ev.agent)
        );
    }
    ev.session = sanitize_terminal(&ev.session);
    ev.by = sanitize_terminal(&ev.by);
    Ok(ev)
}

/// Blocking subscription yielding decoded, subject-verified [`FocusEvent`]s.
pub struct FocusSubscription {
    sub: Option<Subscription>,
}

impl FocusSubscription {
    /// Blocks until the next valid [`FocusEvent`] arrives, `ctx` ends, or the
    /// subscription closes. Malformed or forged messages are ignored.
    pub fn next(&mut self, ctx: &Context) -> anyhow::Result<FocusEvent> {
        let Some(sub) = self.sub.as_mut() else {
            anyhow::bail!("bus: subscription closed");
        };
        loop {
            let msg = block_on(async {
                tokio::select! {
                    biased;
                    cerr = ctx.done() => Err(anyhow::Error::new(cerr)),
                    maybe_msg = sub.recv() => match maybe_msg {
                        Some(m) => Ok(m),
                        None => Err(anyhow::anyhow!("bus: subscription closed")),
                    },
                }
            })?;
            if let Ok(ev) = decode_focus_event(&msg) {
                return Ok(ev);
            }
        }
    }

    /// Waits up to `timeout` for the next valid [`FocusEvent`], returning
    /// `Ok(None)` if `timeout` elapses before one arrives.
    pub fn next_timeout(&mut self, timeout: Duration) -> anyhow::Result<Option<FocusEvent>> {
        let (ctx, _cancel) = Context::with_timeout(&Context::background(), timeout);
        match self.next(&ctx) {
            Ok(ev) => Ok(Some(ev)),
            Err(e) if crate::runtime::is_deadline_exceeded(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Unsubscribes from focus events.
    pub fn unsubscribe(&mut self) -> anyhow::Result<()> {
        if let Some(mut sub) = self.sub.take() {
            sub.unsubscribe()?;
        }
        Ok(())
    }
}

/// Subscribes to `subj` and flushes, so the bus has the subscription before
/// this returns: events published afterwards are guaranteed to arrive.
fn subscribe_flushed(nc: &Conn, subj: &str, what: &str) -> anyhow::Result<Subscription> {
    let sub = nc
        .subscribe(subj)
        .map_err(|e| anyhow::anyhow!("subscribing to {what}: {e}"))?;
    nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)
        .map_err(|e| anyhow::anyhow!("subscribing to {what}: {e}"))?;
    Ok(sub)
}

/// Subscribes to focus events on `host` (`Some("hub")` -> `rmux/hub/focus`,
/// `None` / `Some("")` / `Some("*")` -> `rmux/*/focus`) and flushes so events
/// published afterwards are guaranteed to arrive.
pub fn subscribe_focus(nc: &Conn, host: Option<&str>) -> anyhow::Result<FocusSubscription> {
    let subj = match host {
        None | Some("") | Some("*") => subject_focus("*"),
        Some(h) => {
            validate_host(h)?;
            subject_focus(h)
        }
    };
    let sub = subscribe_flushed(nc, &subj, "focus events")?;
    Ok(FocusSubscription { sub: Some(sub) })
}

/// One real status check returned by [`WaitOptions::current`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Observation {
    pub status: String,
    pub detail: String,
    pub reported_status: String,
    pub reported_at: Time,
    pub sent_at: Time,
    pub turn_at: Time,
}

/// Authoritative ground-truth check callback for [`WaitOptions`].
pub type CheckFn<'a> = Box<dyn FnMut(&Context) -> anyhow::Result<Observation> + 'a>;

/// Configures [`wait`] and [`wait_observation`].
pub struct WaitOptions<'a> {
    pub host: String,
    pub agent: String,
    pub for_statuses: Vec<String>,
    pub fail_statuses: Vec<String>,
    pub next: bool,
    pub after: Time,
    pub current: Option<CheckFn<'a>>,
    pub interval: Duration,
}

impl WaitOptions<'_> {
    fn arrived_since(&self, obs: &Observation) -> bool {
        if !self.for_statuses.iter().any(|s| s == &obs.reported_status) {
            return false;
        }
        if !self.after.is_zero() {
            return obs.reported_at.after(&self.after);
        }
        !obs.sent_at.is_zero()
            && obs.turn_at.after(&obs.sent_at)
            && obs.reported_at.after(&obs.turn_at)
    }
}

/// Blocks until the agent's status is one of `opts.for_statuses` and returns it,
/// or `(last_status, error)` on failure (matching Go's `(string, error)` return).
/// `nc` may be `None` (no bus), in which case `wait` only polls `opts.current`.
pub fn wait(
    ctx: &Context,
    nc: Option<&Conn>,
    opts: WaitOptions<'_>,
) -> Result<String, (String, anyhow::Error)> {
    match wait_observation(ctx, nc, opts) {
        Ok(obs) => Ok(obs.status),
        Err((obs, err)) => Err((obs.status, err)),
    }
}

/// Like [`wait`], returning the full [`Observation`] that ended the wait (or
/// `(last_observation, error)` on failure, matching Go's `(Observation, error)`).
#[allow(clippy::result_large_err)]
pub fn wait_observation(
    ctx: &Context,
    nc: Option<&Conn>,
    mut opts: WaitOptions<'_>,
) -> Result<Observation, (Observation, anyhow::Error)> {
    if opts.for_statuses.is_empty() {
        return Err((
            Observation::default(),
            anyhow::anyhow!("no statuses to wait for"),
        ));
    }
    if opts.current.is_none() {
        return Err((
            Observation::default(),
            anyhow::anyhow!("no current-status check"),
        ));
    }
    if opts.interval.is_zero() {
        return Err((
            Observation::default(),
            anyhow::anyhow!(
                "check interval must be positive, got {}",
                format_duration(opts.interval)
            ),
        ));
    }

    let mut subscriber: Option<Subscription> = if let Some(conn) = nc {
        let subj = subject_status(&opts.host, &opts.agent);
        match subscribe_flushed(conn, &subj, "status events") {
            Ok(s) => Some(s),
            Err(e) => return Err((Observation::default(), e)),
        }
    } else {
        None
    };

    // Unsubscribe cleanly on all exit paths.
    struct SubCleanup<'s>(&'s mut Option<Subscription>);
    impl Drop for SubCleanup<'_> {
        fn drop(&mut self) {
            if let Some(mut sub) = self.0.take() {
                let _ = sub.unsubscribe();
            }
        }
    }
    let cleanup = SubCleanup(&mut subscriber);

    let mut last = Observation::default();
    let mut armed = !opts.next;
    let mut first: Option<Observation> = None;

    let check = |opts: &mut WaitOptions<'_>,
                 last: &mut Observation,
                 armed: &mut bool,
                 first: &mut Option<Observation>|
     -> (bool, Option<anyhow::Error>) {
        let current_fn = opts.current.as_mut().unwrap();
        let obs = match current_fn(ctx) {
            Ok(o) => o,
            Err(e) => {
                if let Some(cerr) = ctx.err() {
                    return (
                        true,
                        Some(
                            anyhow::Error::new(cerr).context(format!("waiting for {}", opts.agent)),
                        ),
                    );
                }
                return (true, Some(e));
            }
        };
        *last = obs.clone();
        match first {
            None => *first = Some(obs.clone()),
            Some(f) => {
                if !*armed
                    && obs.reported_at.after(&f.reported_at)
                    && opts.for_statuses.iter().any(|s| s == &obs.reported_status)
                {
                    *armed = true;
                }
            }
        }
        if !*armed && opts.arrived_since(&obs) {
            *armed = true;
        }
        if opts.for_statuses.iter().any(|s| s == &obs.status) {
            return (*armed, None);
        }
        if opts.fail_statuses.iter().any(|s| s == &obs.status) {
            return (
                true,
                Some(anyhow::anyhow!(
                    "agent {}: status is {}, so it won't become {}",
                    opts.agent,
                    obs.status,
                    opts.for_statuses.join(" or ")
                )),
            );
        }
        *armed = true;
        (false, None)
    };

    let (done, err) = check(&mut opts, &mut last, &mut armed, &mut first);
    if done {
        drop(cleanup);
        return match err {
            None => Ok(last),
            Some(e) => Err((last, e)),
        };
    }

    let interval = opts.interval;
    let mut next_tick = Instant::now() + interval;
    let mut recheck_at: Option<Instant> = None;

    enum Wake {
        Ctx(crate::runtime::ContextError),
        Msg(Box<Msg>),
        Recheck,
        Tick,
    }

    loop {
        let wake = block_on(async {
            let sub = cleanup.0.as_mut();
            let tick_sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(next_tick));
            let recheck_fut = async {
                match recheck_at {
                    Some(at) => tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await,
                    None => std::future::pending().await,
                }
            };
            let msg_fut = async {
                match sub {
                    Some(s) => match s.recv().await {
                        Some(m) => m,
                        None => std::future::pending().await,
                    },
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                cerr = ctx.done() => Wake::Ctx(cerr),
                m = msg_fut => Wake::Msg(Box::new(m)),
                () = recheck_fut => Wake::Recheck,
                () = tick_sleep => Wake::Tick,
            }
        });

        match wake {
            Wake::Ctx(cerr) => {
                let err = anyhow::Error::new(cerr).context(format!("waiting for {}", opts.agent));
                drop(cleanup);
                return Err((last, err));
            }
            Wake::Msg(msg) => {
                let Ok(ev) = decode_status_event(&msg) else {
                    continue;
                };
                if opts.for_statuses.iter().any(|s| s == &ev.status)
                    || opts.fail_statuses.iter().any(|s| s == &ev.status)
                {
                    let (done, err) = check(&mut opts, &mut last, &mut armed, &mut first);
                    if done {
                        drop(cleanup);
                        return match err {
                            None => Ok(last),
                            Some(e) => Err((last, e)),
                        };
                    }
                    recheck_at = Some(Instant::now() + EVENT_RECHECK_DELAY);
                    continue;
                }
                if !armed {
                    let (done, err) = check(&mut opts, &mut last, &mut armed, &mut first);
                    if done {
                        drop(cleanup);
                        return match err {
                            None => Ok(last),
                            Some(e) => Err((last, e)),
                        };
                    }
                }
            }
            Wake::Recheck => {
                recheck_at = None;
                let (done, err) = check(&mut opts, &mut last, &mut armed, &mut first);
                if done {
                    drop(cleanup);
                    return match err {
                        None => Ok(last),
                        Some(e) => Err((last, e)),
                    };
                }
            }
            Wake::Tick => {
                let now = Instant::now();
                while next_tick <= now {
                    next_tick += interval;
                }
                let (done, err) = check(&mut opts, &mut last, &mut armed, &mut first);
                if done {
                    drop(cleanup);
                    return match err {
                        None => Ok(last),
                        Some(e) => Err((last, e)),
                    };
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Waiting on this host's token going comes only when it was up: not for a delete
    // before start, and not twice for a repeated one.
    #[test]
    fn own_token_waits_only_when_it_was_up() {
        let (mut own_up, mut started) = (None, false);
        let mut see = |up| own_token_seen(up, &mut own_up, &mut started);
        assert_eq!(see(false), (None, false), "a delete before start");
        assert_eq!(see(false), (None, false), "and again");
        assert_eq!(see(true), (Some(CONNECTED_START), false));
        assert_eq!(see(true), (None, false), "a repeated put");
        assert_eq!(see(false), (None, true), "down after up: waiting");
        assert_eq!(
            see(false),
            (None, false),
            "a repeated delete: no second waiting"
        );
        assert_eq!(see(true), (Some(CONNECTED_RECONNECTED), false));
    }

    #[test]
    fn decode_status_event_sanitizes_and_bounds_session_and_transcript() {
        let dirty_sid = format!("sess\x1b[31m\x07\n{}", "a".repeat(400));
        let dirty_tr = format!("/home/user/\x1b]0;pwn\x07\r\n{}.jsonl", "b".repeat(5000));
        let payload = serde_json::json!({
            "host": "hub",
            "agent": "worker",
            "status": "idle",
            "event": "SessionStart",
            "session_id": dirty_sid,
            "transcript": dirty_tr,
        });
        let msg = Msg::new(subject_status("hub", "worker"), payload.to_string());
        let ev = decode_status_event(&msg).unwrap();
        assert!(
            !ev.session_id.contains(['\x1b', '\x07', '\r', '\n']),
            "control chars in session_id: {:?}",
            ev.session_id
        );
        assert!(
            !ev.transcript.contains(['\x1b', '\x07', '\r', '\n']),
            "control chars in transcript: {:?}",
            ev.transcript
        );
        assert_eq!(ev.session_id.chars().count(), MAX_STATUS_SESSION_ID_CHARS);
        assert_eq!(ev.transcript.chars().count(), MAX_STATUS_TRANSCRIPT_CHARS);
    }

    // The start's waiting comes from the liveliness get; a get that failed fails the
    // subscription rather than passing for "up".
    #[test]
    fn start_pending_propagates_a_failed_check() {
        let got = start_pending("h", Ok(false)).unwrap();
        assert!(
            matches!(got.front(), Some(BusEvent::Waiting { host, .. }) if host == "h"),
            "{got:?}"
        );
        assert!(start_pending("h", Ok(true)).unwrap().is_empty());
        let err = start_pending("h", Err(anyhow::anyhow!("session closed"))).unwrap_err();
        assert_eq!(format!("{err:#}"), "subscribing to events: session closed");

        // A liveliness-get timeout without this host's token emits Waiting rather than
        // failing the subscription; partial keys that already contain it count as up.
        let timed_out_empty = Err(crate::client::AliveTimeoutError {
            key: subject_alive("h"),
            detail: "Timeout".into(),
            partial_keys: vec![],
        }
        .into());
        let waiting_evs = start_pending("h", own_alive_from_check(timed_out_empty)).unwrap();
        assert!(
            matches!(waiting_evs.front(), Some(BusEvent::Waiting { host, .. }) if host == "h"),
            "{waiting_evs:?}"
        );

        let timed_out_partial = Err(crate::client::AliveTimeoutError {
            key: subject_alive("h"),
            detail: "Timeout".into(),
            partial_keys: vec![subject_alive("h")],
        }
        .into());
        assert!(
            start_pending("h", own_alive_from_check(timed_out_partial))
                .unwrap()
                .is_empty()
        );

        let non_timeout = Err(anyhow::anyhow!("session closed"));
        let err = start_pending("h", own_alive_from_check(non_timeout)).unwrap_err();
        assert_eq!(format!("{err:#}"), "subscribing to events: session closed");
    }

    #[test]
    fn decode_kinded_event_all_eight_subjects_and_rejects_spoofs() {
        let at = crate::gotime::now();
        // 1. alive (put and delete)
        let alive_put = Msg::new(subject_alive("hub"), "");
        assert!(matches!(
            decode_kinded_event(&alive_put),
            Some(Ok(agent_wire::KindedEvent::Alive { ref host, up: true, .. })) if host == "hub"
        ));
        let alive_del = Msg::new_delete(subject_alive("hub"));
        assert!(matches!(
            decode_kinded_event(&alive_del),
            Some(Ok(agent_wire::KindedEvent::Alive { ref host, up: false, .. })) if host == "hub"
        ));
        // 2. status
        let status_msg = Msg::new(
            subject_status("hub", "w1"),
            serde_json::to_vec(&StatusEvent {
                host: "hub".into(),
                agent: "w1".into(),
                status: "idle".into(),
                at,
                ..Default::default()
            })
            .unwrap(),
        );
        let st_ev = decode_kinded_event(&status_msg).unwrap().unwrap();
        assert_eq!(kinded_event_host(&st_ev), Some("hub"));
        assert!(matches!(st_ev, agent_wire::KindedEvent::Status(_)));
        // 3. lifecycle
        let lc_msg = Msg::new(
            subject_lifecycle("hub", "w1"),
            serde_json::to_vec(&AgentChangeEvent {
                host: "hub".into(),
                agent: "w1".into(),
                change: crate::contract::AGENT_CHANGE_SPAWNED.into(),
                at,
                ..Default::default()
            })
            .unwrap(),
        );
        assert!(matches!(
            decode_kinded_event(&lc_msg).unwrap().unwrap(),
            agent_wire::KindedEvent::Agent(_)
        ));
        // 4. session
        let sess_msg = Msg::new(
            subject_session("hub"),
            serde_json::to_vec(&SessionEvent {
                host: "hub".into(),
                harness: "claude".into(),
                session_id: "s1".into(),
                event: "Stop".into(),
                status: "idle".into(),
                agent: "w1".into(),
                at,
            })
            .unwrap(),
        );
        assert!(matches!(
            decode_kinded_event(&sess_msg).unwrap().unwrap(),
            agent_wire::KindedEvent::Session(_)
        ));
        // 5. changed
        let ch_msg = Msg::new(
            subject_changed("hub"),
            serde_json::to_vec(&ChangedEvent {
                host: "hub".into(),
                what: crate::contract::CHANGED_FRICTION.into(),
                id: "7".into(),
                at,
            })
            .unwrap(),
        );
        assert!(matches!(
            decode_kinded_event(&ch_msg).unwrap().unwrap(),
            agent_wire::KindedEvent::Changed(_)
        ));
        // 6. message
        let m_msg = Msg::new(
            subject_message("hub"),
            serde_json::to_vec(&MessageLine {
                r#type: LINE_MESSAGE.into(),
                id: 1,
                msg: "hub:1".into(),
                origin: "hub".into(),
                from: "person@hub".into(),
                to: "w1@hub".into(),
                at,
                state: crate::contract::MESSAGE_TYPED.into(),
                via: crate::contract::VIA_LOCAL.into(),
                preview: "hi".into(),
            })
            .unwrap(),
        );
        let m_ev = decode_kinded_event(&m_msg).unwrap().unwrap();
        assert_eq!(kinded_event_host(&m_ev), Some("hub"));
        assert!(matches!(m_ev, agent_wire::KindedEvent::Message(_)));
        // 7. host focus
        let f_msg = Msg::new(
            subject_focus("hub"),
            serde_json::to_vec(&FocusEvent {
                host: "hub".into(),
                agent: "w1".into(),
                session: "agent-w1".into(),
                at,
                by: "person".into(),
            })
            .unwrap(),
        );
        assert!(matches!(
            decode_kinded_event(&f_msg).unwrap().unwrap(),
            agent_wire::KindedEvent::Focus(_)
        ));
        // 8. client focus
        let cf_msg = Msg::new(
            crate::contract::subject_client_focus("hub", "wall"),
            serde_json::to_vec(&crate::ClientFocus {
                host: "hub".into(),
                target_host: "hub".into(),
                client: "wall".into(),
                ns: "agents".into(),
                terminal: "agent-w1".into(),
                session: "agent-w1".into(),
                agent: Some("w1".into()),
                for_bot: None,
                at,
                cleared: false,
            })
            .unwrap(),
        );
        let cf_ev = decode_kinded_event(&cf_msg).unwrap().unwrap();
        assert_eq!(kinded_event_host(&cf_ev), Some("hub"));
        assert!(matches!(cf_ev, agent_wire::KindedEvent::ClientFocus(_)));

        // Non-event subject returns None; spoofed host returns Some(Err).
        assert!(decode_kinded_event(&Msg::new("rmux/hub/local/bus", "{}")).is_none());
        let spoof = Msg::new(
            subject_changed("laptop"),
            serde_json::to_vec(&ChangedEvent {
                host: "hub".into(),
                what: crate::contract::CHANGED_TASKS.into(),
                id: String::new(),
                at,
            })
            .unwrap(),
        );
        assert!(decode_kinded_event(&spoof).unwrap().is_err());
    }
}
