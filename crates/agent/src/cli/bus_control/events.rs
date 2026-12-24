//! Local and remote event hubs for `<bus_dir>/control.sock`.
//!
//! - [`LocalEventsHub`] attaches a single shared listener to
//!   [`FunnelFanout`] so own-host events are encoded once (and skipped when no
//!   subscribers are attached) strictly after `host_ver` bumps.
//! - [`RemoteEventsHub`] owns the single shared Zenoh subscription for remote
//!   hosts and fleet liveliness (`rmux/*/alive`), explicitly excluding own-host
//!   `Put` keys.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use agent_bus::{
    CONNECTED_DROPPED, Conn, Context, FunnelEvent, FunnelFanout, FunnelGuard, SubscribeKey,
    decode_kinded_event, host_of_key, kinded_event_host, subject_alive, subject_all_status,
    subject_changed, subject_client_focus, subject_focus, subject_lifecycle, subject_message,
    subject_session,
};
use agent_wire::{CONTROL_EV_BUS, ControlEvent, KindedEvent};

use super::SUBSCRIBE_FLUSH_TIMEOUT;
use super::framing::encode_event_line;
use super::server::ControlStatusHandle;

pub(super) type LocalEventListener = Arc<dyn Fn(&Arc<[u8]>) + Send + Sync>;

struct LocalEventsInner {
    next_id: AtomicU64,
    listeners: Mutex<HashMap<u64, LocalEventListener>>,
}

pub(super) struct LocalEventGuard {
    inner: Arc<LocalEventsInner>,
    id: u64,
}

impl Drop for LocalEventGuard {
    fn drop(&mut self) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// Single shared listener on [`FunnelFanout`] that encodes each post-bump
/// own-host [`ControlEvent`] once (and skips encoding completely when zero
/// control subscribers are attached) before sharing the `Arc<[u8]>` line across
/// every registered subscriber.
pub(super) struct LocalEventsHub {
    inner: Arc<LocalEventsInner>,
    _funnel_guard: FunnelGuard,
}

impl LocalEventsHub {
    pub(super) fn new(funnel_fanout: &FunnelFanout) -> Self {
        let inner = Arc::new(LocalEventsInner {
            next_id: AtomicU64::new(1),
            listeners: Mutex::new(HashMap::new()),
        });
        let inner_bg = Arc::clone(&inner);
        let guard = funnel_fanout.register(Arc::new(move |ev: &FunnelEvent| {
            let snapshot: Vec<LocalEventListener> = inner_bg
                .listeners
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect();
            if snapshot.is_empty() {
                return;
            }
            let ce = ControlEvent {
                ev: CONTROL_EV_BUS.to_string(),
                bus_instance: ev.bus_instance.clone(),
                host_ver: ev.host_ver,
                event: ev.event.clone(),
            };
            let Some(line) = encode_event_line(&ce) else {
                return;
            };
            let line: Arc<[u8]> = Arc::from(line);
            for cb in snapshot {
                cb(&line);
            }
        }));
        Self {
            inner,
            _funnel_guard: guard,
        }
    }

    pub(super) fn register(&self, listener: LocalEventListener) -> LocalEventGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        LocalEventGuard {
            inner: Arc::clone(&self.inner),
            id,
        }
    }
}

pub(super) type RemoteEventListener = Arc<dyn Fn(Option<&str>, &Arc<[u8]>) + Send + Sync>;

struct RemoteEventsInner {
    next_id: AtomicU64,
    listeners: Mutex<HashMap<u64, RemoteEventListener>>,
    alive_hosts: Mutex<BTreeSet<String>>,
}

pub(super) struct RemoteEventGuard {
    inner: Arc<RemoteEventsInner>,
    id: u64,
}

impl Drop for RemoteEventGuard {
    fn drop(&mut self) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// Extracts initial alive host names from [`Conn::alive_now`], keeping any
/// hosts already received in [`agent_bus::AliveTimeoutError::partial_keys`]
/// when a slow route causes the liveliness query to time out.
pub(super) fn initial_alive_hosts_from_check(res: anyhow::Result<Vec<String>>) -> BTreeSet<String> {
    let alive_keys = match res {
        Ok(keys) => keys,
        Err(e) => e
            .downcast_ref::<agent_bus::AliveTimeoutError>()
            .map(|t| t.partial_keys.clone())
            .unwrap_or_default(),
    };
    let mut initial_alive = BTreeSet::new();
    for k in alive_keys {
        let h = host_of_key(&k, "alive");
        if !h.is_empty() {
            initial_alive.insert(h.to_string());
        }
    }
    initial_alive
}

/// Single shared Zenoh subscription for remote-host events and fleet
/// liveliness (`rmux/*/alive`). Own-host `Put` messages are explicitly
/// excluded so own-host events originate exclusively from `HostVersionFunnel`
/// strictly after `host_ver` bumps.
pub(super) struct RemoteEventsHub {
    inner: Arc<RemoteEventsInner>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl RemoteEventsHub {
    pub(super) fn start(
        nc: &Conn,
        own_host: &str,
        stop_ctx: Context,
        status: ControlStatusHandle,
    ) -> anyhow::Result<Self> {
        let keys = vec![
            SubscribeKey::Put(subject_all_status("*")),
            SubscribeKey::Put(subject_lifecycle("*", "*")),
            SubscribeKey::Put(subject_focus("*")),
            SubscribeKey::Put(subject_client_focus("*", "*")),
            SubscribeKey::Put(subject_message("*")),
            SubscribeKey::Put(subject_session("*")),
            SubscribeKey::Put(subject_changed("*")),
            SubscribeKey::Alive(subject_alive("*")),
        ];
        let mut sub = nc.subscribe_keys(&keys)?;
        nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT)?;

        let initial_alive = initial_alive_hosts_from_check(
            nc.alive_now(&subject_alive("*"), SUBSCRIBE_FLUSH_TIMEOUT),
        );

        let inner = Arc::new(RemoteEventsInner {
            next_id: AtomicU64::new(1),
            listeners: Mutex::new(HashMap::new()),
            alive_hosts: Mutex::new(initial_alive),
        });
        let inner_bg = Arc::clone(&inner);
        let own_prefix = format!("rmux/{own_host}/");
        let own_alive = subject_alive(own_host);
        let thread = std::thread::Builder::new()
            .name("bus-control-events".into())
            .spawn(move || {
                loop {
                    match sub.next_msg_ctx(&stop_ctx) {
                        Ok(msg) => {
                            if sub.take_dropped() {
                                emit_remote(
                                    &inner_bg,
                                    &ControlEvent {
                                        ev: CONTROL_EV_BUS.to_string(),
                                        bus_instance: String::new(),
                                        host_ver: 0,
                                        event: KindedEvent::Connected {
                                            reason: CONNECTED_DROPPED.to_string(),
                                            at: agent_bus::time_now(),
                                        },
                                    },
                                );
                            }
                            // Exclude all own-host Put subjects; only own-host
                            // liveliness (`rmux/<own>/alive`) and remote hosts
                            // pass through this subscription.
                            if msg.subject != own_alive && msg.subject.starts_with(&own_prefix) {
                                continue;
                            }
                            let Some(Ok(event)) = decode_kinded_event(&msg) else {
                                continue;
                            };
                            if let KindedEvent::Alive { ref host, up, .. } = event {
                                let mut alive = inner_bg
                                    .alive_hosts
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                if up {
                                    alive.insert(host.clone());
                                } else {
                                    alive.remove(host);
                                }
                            }
                            emit_remote(
                                &inner_bg,
                                &ControlEvent {
                                    ev: CONTROL_EV_BUS.to_string(),
                                    bus_instance: String::new(),
                                    host_ver: 0,
                                    event,
                                },
                            );
                        }
                        Err(e) => {
                            if !stop_ctx.is_done() {
                                let reason = format!("{e:#}");
                                eprintln!(
                                    "agent bus: control remote events subscription stopped unexpectedly: {reason}"
                                );
                                status.set_remote_events_err(reason);
                                emit_remote(
                                    &inner_bg,
                                    &ControlEvent {
                                        ev: CONTROL_EV_BUS.to_string(),
                                        bus_instance: String::new(),
                                        host_ver: 0,
                                        event: KindedEvent::Connected {
                                            reason: CONNECTED_DROPPED.to_string(),
                                            at: agent_bus::time_now(),
                                        },
                                    },
                                );
                            }
                            break;
                        }
                    }
                }
                let _ = sub.unsubscribe();
            })
            .map_err(|e| anyhow::anyhow!("spawning bus control event hub thread: {e}"))?;

        Ok(Self {
            inner,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub(super) fn register(&self, listener: RemoteEventListener) -> RemoteEventGuard {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        RemoteEventGuard {
            inner: Arc::clone(&self.inner),
            id,
        }
    }

    pub(super) fn alive_hosts_snapshot(&self) -> Vec<String> {
        self.inner
            .alive_hosts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    pub(super) fn join(&self) {
        if let Some(t) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = t.join();
        }
    }
}

fn emit_remote(inner: &RemoteEventsInner, ev: &ControlEvent) {
    let snapshot: Vec<RemoteEventListener> = inner
        .listeners
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .values()
        .cloned()
        .collect();
    if snapshot.is_empty() {
        return;
    }
    let Some(line) = encode_event_line(ev) else {
        return;
    };
    let line: Arc<[u8]> = Arc::from(line);
    let host = kinded_event_host(&ev.event);
    for cb in snapshot {
        cb(host, &line);
    }
}
