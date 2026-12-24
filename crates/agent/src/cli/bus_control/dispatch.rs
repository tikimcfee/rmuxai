//! Per-connection logical session state and `ControlOp` dispatch for
//! `<bus_dir>/control.sock`.

use std::collections::HashSet;
use std::sync::{Arc, Condvar, Mutex};

use agent_base::util::sanitize_terminal;
use agent_bus::{CONNECTED_START, Context, OP_STREAM, canonical_host, validate_host};
use agent_wire::{
    CONTROL_EV_BUS, ControlEvent, ControlHelloData, ControlOp, ControlRequest, ControlResponse,
    KindedEvent, OP_SPAWN,
};

use super::events::{LocalEventGuard, RemoteEventGuard};
use super::focus::FocusSetParams;
use super::framing::{ConnInbox, encode_event_line, encode_response_line};
use super::peer_caller::ConnPeerCaller;
use super::rpc::spawn_rpc_worker;
use super::spawn::dispatch_control_spawn;
use super::{CONTROL_CAPABILITIES, ControlShared};

/// Output produced synchronously while handling one NDJSON request line.
pub(super) struct DispatchOutput {
    /// `(encoded_line, is_event)` pairs to push onto the outbound queue.
    pub(super) frames: Vec<(Vec<u8>, bool)>,
    /// Set on `events_unsubscribe` so the connection loop drops unsent queued
    /// event frames while preserving replies and partially-written frames.
    pub(super) drop_unsent_events: bool,
}

/// Logical per-connection state shared between the socket loop and `ControlOp`
/// dispatch (independent of socket I/O so unit tests can exercise dispatch
/// directly).
pub(super) struct ConnSession {
    pub(super) conn_id: u64,
    pub(super) shared: Arc<ControlShared>,
    pub(super) peer_caller: Arc<ConnPeerCaller>,
    pub(super) conn_ctx: Context,
    pub(super) inbox: Arc<ConnInbox>,
    pub(super) rpc_workers: Arc<(Mutex<usize>, Condvar)>,
    pub(super) owned_focus_clients: HashSet<String>,
    pub(super) local_guard: Option<LocalEventGuard>,
    pub(super) remote_guard: Option<RemoteEventGuard>,
}

impl ConnSession {
    pub(super) fn drop_event_guards(&mut self) {
        self.local_guard = None;
        self.remote_guard = None;
    }

    pub(super) fn wait_rpc_workers(&self) {
        let (lock, cvar) = &*self.rpc_workers;
        let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *active > 0 {
            active = cvar.wait(active).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn dispatch_line(&mut self, line: &[u8]) -> DispatchOutput {
        let mut out = Vec::new();
        let mut drop_unsent_events = false;

        let req: ControlRequest = match serde_json::from_slice(line) {
            Ok(r) => r,
            Err(e) => {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: 0,
                        ok: false,
                        error: sanitize_terminal(&format!("invalid control.sock request: {e}")),
                        ..Default::default()
                    }),
                    false,
                ));
                return DispatchOutput {
                    frames: out,
                    drop_unsent_events,
                };
            }
        };

        match req.op {
            ControlOp::Hello { client: _ } => self.handle_hello(req.id, &mut out),
            ControlOp::Rpc {
                target,
                rpc,
                payload,
            } => self.handle_rpc(req.id, target, rpc, payload, &mut out),
            ControlOp::EventsSubscribe { hosts } => {
                self.handle_events_subscribe(req.id, hosts, &mut out);
            }
            ControlOp::EventsUnsubscribe => {
                drop_unsent_events = self.handle_events_unsubscribe(req.id, &mut out);
            }
            ControlOp::FocusSet {
                client,
                target_host,
                ns,
                terminal,
                session,
                agent,
                for_bot,
            } => self.handle_focus_set(
                req.id,
                FocusSetParams {
                    client,
                    target_host,
                    ns,
                    terminal,
                    session,
                    agent,
                    for_bot,
                },
                &mut out,
            ),
            ControlOp::FocusClear { client } => self.handle_focus_clear(req.id, client, &mut out),
        }

        DispatchOutput {
            frames: out,
            drop_unsent_events,
        }
    }

    fn handle_hello(&self, req_id: u64, out: &mut Vec<(Vec<u8>, bool)>) {
        let (bus_instance, host_ver) = self.shared.host_ver.snapshot();
        let hello = ControlHelloData {
            local_host: self.shared.own_host.clone(),
            bus_instance: bus_instance.clone(),
            host_ver,
            stream_socket: self.shared.stream_socket.clone(),
            data_socket: self.shared.data_socket.clone(),
            capabilities: CONTROL_CAPABILITIES
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        };
        let data = serde_json::value::to_raw_value(&hello).ok();
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: true,
                bus_instance,
                host_ver,
                error: String::new(),
                data,
            }),
            false,
        ));
    }

    fn handle_rpc(
        &self,
        req_id: u64,
        target: String,
        rpc: String,
        payload: Option<serde_json::Value>,
        out: &mut Vec<(Vec<u8>, bool)>,
    ) {
        if rpc == OP_STREAM {
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    error: "RPC op \"stream\" is not served over control.sock (use stream.sock)"
                        .to_string(),
                    ..Default::default()
                }),
                false,
            ));
            return;
        }
        if rpc == OP_SPAWN {
            dispatch_control_spawn(
                req_id,
                &target,
                payload.as_ref(),
                &self.shared,
                &self.peer_caller,
                &self.inbox,
                out,
            );
            return;
        }
        if rpc.is_empty() {
            out.push((
                encode_response_line(&ControlResponse {
                    id: req_id,
                    ok: false,
                    error: "missing RPC op name".to_string(),
                    ..Default::default()
                }),
                false,
            ));
            return;
        }
        spawn_rpc_worker(self, req_id, target, rpc, payload, out);
    }

    fn handle_events_subscribe(
        &mut self,
        req_id: u64,
        hosts: Vec<String>,
        out: &mut Vec<(Vec<u8>, bool)>,
    ) {
        let mut canonical_hosts = HashSet::new();
        for h in &hosts {
            if let Err(e) = validate_host(h) {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: false,
                        error: sanitize_terminal(&format!("{e:#}")),
                        ..Default::default()
                    }),
                    false,
                ));
                return;
            }
            canonical_hosts.insert(canonical_host(
                &self.shared.bus_dir,
                &self.shared.own_host,
                h,
            ));
        }
        let hosts_filter = if canonical_hosts.is_empty() {
            None
        } else {
            Some(canonical_hosts)
        };
        let own_host_subscribed = match &hosts_filter {
            None => true,
            Some(set) => set
                .iter()
                .any(|h| h.eq_ignore_ascii_case(&self.shared.own_host)),
        };

        // Update filter and register listeners BEFORE taking `host_ver.snapshot()`
        // so no own-host event after the reply's `host_ver` can be missed.
        // Never reset `slow_overflow`: once overflow has latched on this
        // connection, the main loop transitions to slow-subscriber close.
        {
            let mut st = self.inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            if st.slow_overflow {
                return;
            }
            st.hosts_filter = hosts_filter.clone();
            st.own_host_subscribed = own_host_subscribed;
            st.subscribed = true;
        }
        if own_host_subscribed {
            if self.local_guard.is_none() {
                let inbox_cl = Arc::clone(&self.inbox);
                self.local_guard = Some(self.shared.local_hub.register(Arc::new(
                    move |line: &Arc<[u8]>| {
                        let subscribed = {
                            let st = inbox_cl.mu.lock().unwrap_or_else(|e| e.into_inner());
                            st.subscribed && !st.slow_overflow && st.own_host_subscribed
                        };
                        if !subscribed {
                            return;
                        }
                        inbox_cl.push_event_line(Arc::clone(line));
                    },
                )));
            }
        } else {
            self.local_guard = None;
        }
        if self.remote_guard.is_none() {
            let inbox_cl = Arc::clone(&self.inbox);
            self.remote_guard = Some(self.shared.remote_hub.register(Arc::new(
                move |host: Option<&str>, line: &Arc<[u8]>| {
                    let wants = {
                        let st = inbox_cl.mu.lock().unwrap_or_else(|e| e.into_inner());
                        st.subscribed && !st.slow_overflow && st.matches_host(host)
                    };
                    if !wants {
                        return;
                    }
                    inbox_cl.push_event_line(Arc::clone(line));
                },
            )));
        }

        let (bus_instance, host_ver) = self.shared.host_ver.snapshot();
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: true,
                bus_instance,
                host_ver,
                error: String::new(),
                data: None,
            }),
            false,
        ));

        // Push initial `connected(start)` and current `alive` snapshot for
        // matching hosts right after the OK reply.
        let now = agent_bus::time_now();
        if let Some(line) = encode_event_line(&ControlEvent {
            ev: CONTROL_EV_BUS.to_string(),
            bus_instance: String::new(),
            host_ver: 0,
            event: KindedEvent::Connected {
                reason: CONNECTED_START.to_string(),
                at: now,
            },
        }) {
            out.push((line, true));
        }
        for host in self.shared.remote_hub.alive_hosts_snapshot() {
            let matches = match &hosts_filter {
                None => true,
                Some(set) => set.iter().any(|w| w.eq_ignore_ascii_case(&host)),
            };
            if matches
                && let Some(line) = encode_event_line(&ControlEvent {
                    ev: CONTROL_EV_BUS.to_string(),
                    bus_instance: String::new(),
                    host_ver: 0,
                    event: KindedEvent::Alive {
                        host,
                        up: true,
                        at: now,
                    },
                })
            {
                out.push((line, true));
            }
        }
    }

    fn handle_events_unsubscribe(&mut self, req_id: u64, out: &mut Vec<(Vec<u8>, bool)>) -> bool {
        // Drop event subscriptions and clear queued unsent events while
        // keeping the connection open and `owned_focus_clients` intact.
        // Never reset `slow_overflow`: once overflow has latched on this
        // connection, the main loop transitions to slow-subscriber close.
        {
            let mut st = self.inbox.mu.lock().unwrap_or_else(|e| e.into_inner());
            if st.slow_overflow {
                return false;
            }
            st.subscribed = false;
            st.hosts_filter = None;
            st.own_host_subscribed = false;
            st.events.clear();
            st.event_bytes = 0;
        }
        self.drop_event_guards();
        let (bus_instance, host_ver) = self.shared.host_ver.snapshot();
        out.push((
            encode_response_line(&ControlResponse {
                id: req_id,
                ok: true,
                bus_instance,
                host_ver,
                error: String::new(),
                data: None,
            }),
            false,
        ));
        true
    }

    fn handle_focus_set(
        &mut self,
        req_id: u64,
        params: FocusSetParams,
        out: &mut Vec<(Vec<u8>, bool)>,
    ) {
        let res = self.shared.focus.set(self.conn_id, params);
        let (bus_instance, host_ver) = self.shared.host_ver.snapshot();
        match res {
            Ok(rec) => {
                self.owned_focus_clients.insert(rec.client.clone());
                let data = serde_json::value::to_raw_value(&rec).ok();
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: true,
                        bus_instance,
                        host_ver,
                        error: String::new(),
                        data,
                    }),
                    false,
                ));
            }
            Err(e) => {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: false,
                        bus_instance,
                        host_ver,
                        error: sanitize_terminal(&format!("{e:#}")),
                        data: None,
                    }),
                    false,
                ));
            }
        }
    }

    fn handle_focus_clear(&mut self, req_id: u64, client: String, out: &mut Vec<(Vec<u8>, bool)>) {
        let res = self.shared.focus.clear(&client);
        let (bus_instance, host_ver) = self.shared.host_ver.snapshot();
        match res {
            Ok(rec) => {
                self.owned_focus_clients.remove(&rec.client);
                let data = serde_json::value::to_raw_value(&rec).ok();
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: true,
                        bus_instance,
                        host_ver,
                        error: String::new(),
                        data,
                    }),
                    false,
                ));
            }
            Err(e) => {
                out.push((
                    encode_response_line(&ControlResponse {
                        id: req_id,
                        ok: false,
                        bus_instance,
                        host_ver,
                        error: sanitize_terminal(&format!("{e:#}")),
                        data: None,
                    }),
                    false,
                ));
            }
        }
    }
}
