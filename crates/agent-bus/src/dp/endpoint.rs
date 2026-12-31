//! QUIC Data Plane endpoint (`B1`, `B3`, `I6`, `J2`, `J8`, `J9`, `M7`).
//!
//! Runs on Tokio inside `agent-busd`:
//! - Manages one `quinn::Endpoint` and per-peer connections (`PeerConn`).
//! - Supports symmetric bidirectional streams over a single leaf-dialed QUIC
//!   connection (`leaf -> hub` AND `hub -> leaf`).
//! - Event-driven hub->leaf inbound connection waiters (`oneshot`, zero polling)
//!   paired with a pluggable [`NudgeSender`] hook for `rmux/<leaf>/rpc/dp_nudge/<hub>`.
//! - Event-driven idle close (`J9`): tracks pending opens + active streams
//!   (holding stream count until `SendStream::stopped()` resolves) and closes
//!   the QUIC connection immediately when idle (zero linger timers).
//! - Single automatic retry on `ConnectionLost` (`I6`).
//! - Bounded connect timeout with per-peer `udp_failed` cache + `DpStats`,
//!   cleared strictly by `on_probe_event()` / `on_peer_link_up(host)` (never a timer).
//! - Leaf-only `rebind_on_network_change()` (`M7`: strict no-op when `is_hub = true`).
//! - Live peer-trust reload ([`DpEndpoint::reload_peers`]): swaps the trust
//!   table in place and closes every connection whose peer is no longer
//!   trusted under the name it was admitted as. Admission re-verifies against
//!   the live table inside `peers.lock()`, so a handshake that raced a reload
//!   is refused rather than installed.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use quinn::VarInt;
use serde::{Deserialize, Serialize};
use tokio::io::Interest;
use tokio::net::UnixStream;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::contract::{
    PROBE_REASON_NETWORK, PROBE_REASON_WAKE, STREAM_ERR_BAD_REQUEST, STREAM_ERR_HOST_OFFLINE,
    STREAM_ERR_NO_HOST, STREAM_ERR_NOT_FOUND, STREAM_ERR_NOT_READY, STREAM_ERR_REFUSED,
    STREAM_ERR_TIMEOUT, STREAM_ERR_TOO_MANY, StreamOpenReply,
};
use crate::dp::channel::{
    ChannelAuditSink, ChannelInboundEvent, ChannelMux, ListenerAcceptNotice, ListenerRegistry,
    ListenerSpec, SplitChannelPumpParams, run_split_channel_data_fd_pump, usable_datagram_payload,
};
use crate::dp::close::{
    BridgeExitReason, BridgeOutcome, BridgeRole, ERR_BRIDGE_ERROR, ERR_CLIENT_CLOSED,
    ERR_CONN_IDLE, ERR_PREAMBLE_REJECTED, ERR_SHUTDOWN, bridge_stream,
};
use crate::dp::config::{DpConfig, peer_dp_addr, priority_for_capability, priority_for_service};
use crate::dp::ipc::{hand_over_split_pair, send_with_fds_async};
use crate::dp::preamble::{
    DataChannelMode, DpChannelOpenReply, DpChannelOpenReq, DpInboundOpenReq, MAX_PREAMBLE_LINE,
    PreambleError, is_adhoc_capability, read_channel_open_reply, read_inbound_open_req,
    read_open_reply, write_channel_open_reply, write_channel_open_req, write_open_reply,
    write_open_req,
};
use crate::dp::tls::{PeerTrustTable, sni_for_host, verified_peer_host};
use crate::identity::{Identity, PeerBundle};
use crate::stream::{StreamDialError, StreamErrorCode};

/// Observed kernel `(SO_RCVBUF, SO_SNDBUF)` byte sizes on a bound UDP socket.
pub(crate) type UdpSocketBuffers = (Option<usize>, Option<usize>);

/// Close audit callback invoked once when an inbound target stream finishes.
pub type TargetCloseHook = Box<dyn FnOnce(&str, Duration) + Send + 'static>;

/// Connected local service socket returned by [`TargetResolver::resolve`].
pub struct ResolvedTarget {
    pub stream: UnixStream,
    /// Optional audit hook invoked once when the bridged stream ends (reason
    /// and open duration; never receives stream payload bytes).
    pub on_close: Option<TargetCloseHook>,
}

/// Pluggable async target resolver for inbound QUIC bi-streams (`I3`).
///
/// Slice 1B plugs in an IPC-backed resolver that delegates to `agent bus run`'s
/// `ServiceResolver::connect(verified_caller, service)` over `<bus_dir>/dp.sock`.
pub trait TargetResolver: Send + Sync + 'static {
    fn resolve(
        &self,
        verified_caller: String,
        service: String,
    ) -> Pin<Box<dyn Future<Output = Result<ResolvedTarget, StreamDialError>> + Send + '_>>;
}

/// Pluggable async hook for triggering a one-shot hub -> leaf Control Plane
/// wakeup (`rmux/<leaf>/rpc/dp_nudge/<hub>`) when the hub needs to open a
/// stream to an outbound-only leaf with no open QUIC connection (`I6`, `J2`).
pub trait NudgeSender: Send + Sync + 'static {
    fn send_nudge(
        &self,
        leaf_host: String,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + '_>>;
}

/// Snapshot of live Data Plane state and fallback counters for `agent bus status` (`B3`, `J8`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpStats {
    pub listening: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub listen_addr: String,
    pub active_connections: usize,
    pub active_streams_in: usize,
    pub active_streams_out: usize,
    #[serde(default)]
    pub active_channels_in: usize,
    #[serde(default)]
    pub active_channels_out: usize,
    #[serde(default)]
    pub active_listeners: usize,
    pub streams_opened_total: u64,
    pub fallback_zenoh_total: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub udp_failed_peers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_host: BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_caller: BTreeMap<String, usize>,
}

/// Parameters for dialing and bridging a remote service over [`DpEndpoint::dial_and_bridge`]
/// or [`crate::dp::ipc::DpIpcClient::dial`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DpDialParams {
    pub host: String,
    pub service: String,
    pub peer_addr: Option<String>,
    pub priority: Option<i32>,
    /// When `true` (default for `stream.sock`), `busd` writes `{"ok":true}\n`
    /// to the viewer socket before spawning [`bridge_stream`].
    pub write_ok_reply: bool,
    /// Optional pipelined bytes already read from the viewer after its initial line.
    pub initial_bytes: Vec<u8>,
}

impl DpDialParams {
    pub fn new(host: impl Into<String>, service: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            service: service.into(),
            peer_addr: None,
            priority: None,
            write_ok_reply: true,
            initial_bytes: Vec::new(),
        }
    }

    pub fn with_peer_addr(mut self, addr: impl Into<String>) -> Self {
        self.peer_addr = Some(addr.into());
        self
    }

    pub fn with_priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    pub fn with_write_ok_reply(mut self, write_ok_reply: bool) -> Self {
        self.write_ok_reply = write_ok_reply;
        self
    }

    pub fn with_initial_bytes(mut self, bytes: Vec<u8>) -> Self {
        self.initial_bytes = bytes;
        self
    }
}

/// Outcome of dialing a remote service over the Data Plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DpDialOutcome {
    /// QUIC bi-stream opened and accepted by target; local socket is now being
    /// bridged asynchronously.
    Connected,
    /// Target explicitly rejected the stream open over QUIC (`refused`,
    /// `not_found`, `too_many`, `bad_request`, etc.) — do NOT fall back to Zenoh.
    RemoteRejected(StreamOpenReply),
    /// QUIC path failed or is cached UDP-failed; caller should fall back to
    /// legacy Zenoh `BusStream` (viewer socket was left untouched).
    FallbackZenoh { reason: String },
}

/// Result of opening a raw QUIC bi-stream (preamble completed, ready for data).
pub struct OpenedDpBiStream {
    pub send: quinn::SendStream,
    pub recv: quinn::RecvStream,
    pub initial_from_peer: Vec<u8>,
    pub guard: ActiveStreamGuard,
}

/// Errors returned by [`DpEndpoint::open_bi_stream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DpOpenError {
    RemoteRejected(StreamOpenReply),
    FallbackZenoh { reason: String },
    BadRequest(String),
}

/// What [`DpEndpoint::reload_peers`] applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DpReload {
    /// Canonical host names trusted after the reload (sorted).
    pub trusted: Vec<String>,
    /// Live connections force-closed because their peer is no longer trusted
    /// under the name it was admitted as.
    pub closed: usize,
}

/// Close reason sent to a peer whose trust was revoked or renamed.
const TRUST_REVOKED: &[u8] = b"trust_revoked";

struct PeerConnCounters {
    pending_opens: usize,
    active_streams: usize,
    awaiting_first_stream: bool,
    awaiting_first_gen: u64,
    closing: bool,
}

struct PeerConn {
    host: String,
    host_key: String,
    is_server_side: bool,
    conn: quinn::Connection,
    channels: Arc<ChannelMux>,
    counters: Mutex<PeerConnCounters>,
    awaiting_first_notify: Notify,
    endpoint: Arc<DpEndpointInner>,
}

impl PeerConn {
    fn new(
        host: String,
        conn: quinn::Connection,
        is_server_side: bool,
        pending_opens: usize,
        awaiting_first_stream: bool,
        endpoint: Arc<DpEndpointInner>,
    ) -> Arc<Self> {
        let host_key = host.to_ascii_lowercase();
        let initial_gen = u64::from(awaiting_first_stream);
        let peer = Arc::new(Self {
            host,
            host_key,
            is_server_side,
            conn,
            channels: ChannelMux::new(is_server_side),
            counters: Mutex::new(PeerConnCounters {
                pending_opens,
                active_streams: 0,
                awaiting_first_stream,
                awaiting_first_gen: initial_gen,
                closing: false,
            }),
            awaiting_first_notify: Notify::new(),
            endpoint,
        });
        peer.endpoint.register_conn(&peer);
        if awaiting_first_stream {
            spawn_awaiting_first_stream_watchdog(Arc::clone(&peer), initial_gen);
        }
        peer
    }

    /// Reports whether this connection's peer certificate still maps to the
    /// exact host it was admitted as in the endpoint's live trust table.
    fn still_trusted(&self) -> bool {
        verified_peer_host(&self.conn, &self.endpoint.trust).as_deref() == Some(self.host.as_str())
    }

    fn try_begin_open(self: &Arc<Self>) -> Option<PendingOpenGuard> {
        let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
        if st.closing || self.conn.close_reason().is_some() {
            return None;
        }
        st.pending_opens += 1;
        drop(st);
        Some(PendingOpenGuard {
            peer: Arc::clone(self),
            active: true,
        })
    }

    fn mark_awaiting_inbound(self: &Arc<Self>) -> bool {
        let epoch = {
            let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
            if st.closing || self.conn.close_reason().is_some() {
                return false;
            }
            st.awaiting_first_stream = true;
            st.awaiting_first_gen = st.awaiting_first_gen.wrapping_add(1);
            st.awaiting_first_gen
        };
        self.awaiting_first_notify.notify_waiters();
        spawn_awaiting_first_stream_watchdog(Arc::clone(self), epoch);
        true
    }

    fn accept_inbound_stream(self: &Arc<Self>) -> Option<ActiveStreamGuard> {
        let cleared_awaiting = {
            let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
            if st.closing {
                return None;
            }
            let was = st.awaiting_first_stream;
            st.awaiting_first_stream = false;
            st.active_streams += 1;
            was
        };
        if cleared_awaiting {
            self.awaiting_first_notify.notify_waiters();
        }
        Some(ActiveStreamGuard {
            peer: Arc::clone(self),
            _service_slot: None,
            _outbound_channel_slot: None,
        })
    }

    fn mark_superseded(&self) {
        {
            let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.awaiting_first_stream = false;
            st.awaiting_first_gen = st.awaiting_first_gen.wrapping_add(1);
        }
        self.awaiting_first_notify.notify_waiters();
        self.maybe_close_idle();
    }

    fn maybe_close_idle(&self) {
        let should_close = {
            let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
            if !st.closing
                && st.pending_opens == 0
                && st.active_streams == 0
                && !st.awaiting_first_stream
            {
                st.closing = true;
                true
            } else {
                false
            }
        };
        if should_close {
            self.awaiting_first_notify.notify_waiters();
            self.endpoint
                .evict_peer_conn(&self.host_key, self.conn.stable_id());
            self.conn.close(VarInt::from_u32(ERR_CONN_IDLE), b"idle");
            self.endpoint.conn_change_notify.notify_waiters();
        }
    }

    fn force_close(&self, code: u32, reason: &[u8]) {
        {
            let mut st = self.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.closing = true;
            st.awaiting_first_stream = false;
        }
        self.awaiting_first_notify.notify_waiters();
        self.endpoint
            .evict_peer_conn(&self.host_key, self.conn.stable_id());
        self.conn.close(VarInt::from_u32(code), reason);
        self.endpoint.conn_change_notify.notify_waiters();
    }
}

struct PendingOpenGuard {
    peer: Arc<PeerConn>,
    active: bool,
}

impl PendingOpenGuard {
    fn promote_to_outbound_service_stream(mut self) -> ActiveStreamGuard {
        self.active = false;
        {
            let mut st = self.peer.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_opens = st.pending_opens.saturating_sub(1);
            st.active_streams += 1;
        }
        let slot = self
            .peer
            .endpoint
            .acquire_outbound_service_slot(&self.peer.host);
        ActiveStreamGuard {
            peer: Arc::clone(&self.peer),
            _service_slot: Some(slot),
            _outbound_channel_slot: None,
        }
    }

    fn promote_to_outbound_channel_stream(mut self) -> ActiveStreamGuard {
        self.active = false;
        {
            let mut st = self.peer.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_opens = st.pending_opens.saturating_sub(1);
            st.active_streams += 1;
        }
        self.peer
            .endpoint
            .streams_opened_total
            .fetch_add(1, Ordering::Relaxed);
        let ch_slot = self.peer.endpoint.acquire_outbound_channel_slot();
        ActiveStreamGuard {
            peer: Arc::clone(&self.peer),
            _service_slot: None,
            _outbound_channel_slot: Some(ch_slot),
        }
    }
}

impl Drop for PendingOpenGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        {
            let mut st = self.peer.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_opens = st.pending_opens.saturating_sub(1);
        }
        self.peer.maybe_close_idle();
    }
}

struct ServiceStreamSlotGuard {
    endpoint: Arc<DpEndpointInner>,
    inbound: bool,
    peer_host: String,
}

impl Drop for ServiceStreamSlotGuard {
    fn drop(&mut self) {
        self.endpoint
            .record_stream_ended(self.inbound, &self.peer_host);
    }
}

/// RAII guard holding one active QUIC stream against event-driven idle close (`J9`).
///
/// Must stay alive until `bridge_stream` returns (after `SendStream::stopped()`
/// resolves) so `Connection::close()` can never race ahead of unacknowledged `FIN` bytes.
pub struct ActiveStreamGuard {
    peer: Arc<PeerConn>,
    _service_slot: Option<ServiceStreamSlotGuard>,
    _outbound_channel_slot: Option<OutboundChannelSlotGuard>,
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self._service_slot.take();
        self._outbound_channel_slot.take();
        {
            let mut st = self.peer.counters.lock().unwrap_or_else(|e| e.into_inner());
            st.active_streams = st.active_streams.saturating_sub(1);
        }
        self.peer.maybe_close_idle();
    }
}

struct StreamAccounting {
    active_in: usize,
    active_out: usize,
    by_host: BTreeMap<String, usize>,
    by_caller: BTreeMap<String, usize>,
}

impl StreamAccounting {
    fn new() -> Self {
        Self {
            active_in: 0,
            active_out: 0,
            by_host: BTreeMap::new(),
            by_caller: BTreeMap::new(),
        }
    }
}

struct ChannelAccounting {
    active_total: usize,
    active_out: usize,
    by_caller: HashMap<String, usize>,
    adhoc_by_caller: HashMap<String, usize>,
}

impl ChannelAccounting {
    fn new() -> Self {
        Self {
            active_total: 0,
            active_out: 0,
            by_caller: HashMap::new(),
            adhoc_by_caller: HashMap::new(),
        }
    }
}

struct OutboundChannelSlotGuard {
    endpoint: Arc<DpEndpointInner>,
}

impl Drop for OutboundChannelSlotGuard {
    fn drop(&mut self) {
        let mut acc = self
            .endpoint
            .channel_accounting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        acc.active_out = acc.active_out.saturating_sub(1);
    }
}

struct ChannelSlotGuard {
    endpoint: Arc<DpEndpointInner>,
    caller_key: String,
    is_adhoc: bool,
}

impl Drop for ChannelSlotGuard {
    fn drop(&mut self) {
        let mut acc = self
            .endpoint
            .channel_accounting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        acc.active_total = acc.active_total.saturating_sub(1);
        if let Some(c) = acc.by_caller.get_mut(&self.caller_key) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                acc.by_caller.remove(&self.caller_key);
            }
        }
        if self.is_adhoc
            && let Some(c) = acc.adhoc_by_caller.get_mut(&self.caller_key)
        {
            *c = c.saturating_sub(1);
            if *c == 0 {
                acc.adhoc_by_caller.remove(&self.caller_key);
            }
        }
    }
}

type InboundWaiter = oneshot::Sender<(Arc<PeerConn>, PendingOpenGuard)>;
type OutboundDialOutcome = Option<Result<Arc<PeerConn>, String>>;

struct OutboundDialEntry {
    id: u64,
    rx: watch::Receiver<OutboundDialOutcome>,
}

struct OutboundDialGuard {
    inner: Arc<DpEndpointInner>,
    host_key: String,
    id: u64,
    tx: Option<watch::Sender<OutboundDialOutcome>>,
}

impl OutboundDialGuard {
    fn finish_err(mut self, err: String) {
        {
            let mut dials = self
                .inner
                .outbound_dials
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if dials.get(&self.host_key).is_some_and(|e| e.id == self.id) {
                dials.remove(&self.host_key);
            }
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Err(err)));
        }
    }

    /// Installs a freshly dialed `peer`, re-verifying it against the live trust
    /// table inside `peers.lock()` so a reload that revoked or renamed the host
    /// while the handshake was in flight refuses it instead (the reload either
    /// saw it installed and closed it, or this check sees the new table).
    fn finish_ok(mut self, peer: Arc<PeerConn>) -> Result<(), String> {
        let new_id = peer.conn.stable_id();
        let old = {
            let mut peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
            let mut dials = self
                .inner
                .outbound_dials
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if dials.get(&self.host_key).is_some_and(|e| e.id == self.id) {
                dials.remove(&self.host_key);
            }
            if !peer.still_trusted() {
                drop(dials);
                drop(peers);
                peer.force_close(ERR_SHUTDOWN, TRUST_REVOKED);
                let msg = format!(
                    "data plane peer {} is no longer trusted (trust reloaded during the dial)",
                    peer.host
                );
                if let Some(tx) = self.tx.take() {
                    let _ = tx.send(Some(Err(msg.clone())));
                }
                return Err(msg);
            }
            peers.insert(peer.host_key.clone(), Arc::clone(&peer))
        };
        if let Some(prev) = old
            && prev.conn.stable_id() != new_id
        {
            prev.mark_superseded();
        }
        self.inner.conn_change_notify.notify_waiters();
        spawn_peer_loops(Arc::clone(&peer));
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Ok(peer)));
        }
        Ok(())
    }
}

impl Drop for OutboundDialGuard {
    fn drop(&mut self) {
        if self.tx.is_some() {
            let mut dials = self
                .inner
                .outbound_dials
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if dials.get(&self.host_key).is_some_and(|e| e.id == self.id) {
                dials.remove(&self.host_key);
            }
            self.tx.take();
        }
    }
}

struct DpEndpointInner {
    own_host: String,
    config: DpConfig,
    trust: PeerTrustTable,
    endpoint: quinn::Endpoint,
    listen_addr: Option<SocketAddr>,
    udp_socket_buffers: Mutex<UdpSocketBuffers>,
    peers: Mutex<HashMap<String, Arc<PeerConn>>>,
    /// Every `PeerConn` ever built and still alive, including superseded ones
    /// no longer in `peers` that may still carry streams, so a trust reload
    /// can close them all. Lock order: `peers -> conns`.
    conns: Mutex<Vec<Weak<PeerConn>>>,
    outbound_dials: Mutex<HashMap<String, OutboundDialEntry>>,
    next_dial_id: AtomicU64,
    peer_addrs: RwLock<HashMap<String, String>>,
    inbound_waiters: Mutex<HashMap<String, Vec<InboundWaiter>>>,
    udp_failed: RwLock<HashMap<String, String>>,
    resolver: RwLock<Option<Arc<dyn TargetResolver>>>,
    nudge: RwLock<Option<Arc<dyn NudgeSender>>>,
    channel_audit: RwLock<Option<Arc<dyn ChannelAuditSink>>>,
    listeners: Arc<ListenerRegistry>,
    accounting: Mutex<StreamAccounting>,
    channel_accounting: Mutex<ChannelAccounting>,
    streams_opened_total: AtomicU64,
    fallback_zenoh_total: AtomicU64,
    shutdown_tx: watch::Sender<bool>,
    conn_change_notify: Notify,
}

impl DpEndpointInner {
    fn try_acquire_channel_slot(
        self: &Arc<Self>,
        verified_caller: &str,
        capability: &str,
    ) -> Result<ChannelSlotGuard, (String, String)> {
        let caller_key = verified_caller.to_ascii_lowercase();
        let is_adhoc = is_adhoc_capability(capability);
        let mut acc = self
            .channel_accounting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if acc.active_total >= self.config.max_channels_per_host {
            return Err((
                STREAM_ERR_TOO_MANY.to_string(),
                format!(
                    "data plane channel limit ({}) reached on {}",
                    self.config.max_channels_per_host, self.own_host
                ),
            ));
        }
        let caller_cur = acc.by_caller.get(&caller_key).copied().unwrap_or(0);
        if caller_cur >= self.config.max_channels_per_caller {
            return Err((
                STREAM_ERR_TOO_MANY.to_string(),
                format!(
                    "data plane per-caller channel limit ({}) reached for {verified_caller}",
                    self.config.max_channels_per_caller
                ),
            ));
        }
        if is_adhoc {
            let adhoc_cur = acc.adhoc_by_caller.get(&caller_key).copied().unwrap_or(0);
            if adhoc_cur >= self.config.max_adhoc_per_caller {
                return Err((
                    STREAM_ERR_TOO_MANY.to_string(),
                    format!(
                        "data plane per-caller adhoc channel limit ({}) reached for {verified_caller}",
                        self.config.max_adhoc_per_caller
                    ),
                ));
            }
            *acc.adhoc_by_caller.entry(caller_key.clone()).or_insert(0) += 1;
        }
        acc.active_total += 1;
        *acc.by_caller.entry(caller_key.clone()).or_insert(0) += 1;
        drop(acc);
        self.streams_opened_total.fetch_add(1, Ordering::Relaxed);
        Ok(ChannelSlotGuard {
            endpoint: Arc::clone(self),
            caller_key,
            is_adhoc,
        })
    }

    fn audit_channel_open(&self, caller: &str, capability: &str, mode: DataChannelMode) {
        if let Some(sink) = self
            .channel_audit
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            sink.on_channel_open(caller, capability, mode);
        }
    }

    fn audit_channel_close(
        &self,
        caller: &str,
        capability: &str,
        mode: DataChannelMode,
        reason: &str,
        duration: Duration,
    ) {
        if let Some(sink) = self
            .channel_audit
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            sink.on_channel_close(caller, capability, mode, reason, duration);
        }
    }
    fn acquire_outbound_channel_slot(self: &Arc<Self>) -> OutboundChannelSlotGuard {
        let mut acc = self
            .channel_accounting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        acc.active_out += 1;
        drop(acc);
        OutboundChannelSlotGuard {
            endpoint: Arc::clone(self),
        }
    }

    fn acquire_outbound_service_slot(self: &Arc<Self>, peer_host: &str) -> ServiceStreamSlotGuard {
        self.streams_opened_total.fetch_add(1, Ordering::Relaxed);
        let mut acc = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
        acc.active_out += 1;
        *acc.by_host.entry(peer_host.to_string()).or_insert(0) += 1;
        drop(acc);
        ServiceStreamSlotGuard {
            endpoint: Arc::clone(self),
            inbound: false,
            peer_host: peer_host.to_string(),
        }
    }

    fn record_stream_ended(&self, inbound: bool, peer_host: &str) {
        let mut acc = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
        if inbound {
            acc.active_in = acc.active_in.saturating_sub(1);
            if let Some(c) = acc.by_caller.get_mut(peer_host) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    acc.by_caller.remove(peer_host);
                }
            }
        } else {
            acc.active_out = acc.active_out.saturating_sub(1);
            if let Some(c) = acc.by_host.get_mut(peer_host) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    acc.by_host.remove(peer_host);
                }
            }
        }
    }

    fn try_acquire_inbound_service_slot(
        self: &Arc<Self>,
        verified_caller: &str,
    ) -> Result<ServiceStreamSlotGuard, StreamDialError> {
        let mut acc = self.accounting.lock().unwrap_or_else(|e| e.into_inner());
        if acc.active_in >= self.config.max_streams_per_host {
            return Err(StreamDialError::new(
                StreamErrorCode::TooMany,
                format!(
                    "data plane incoming stream limit ({}) reached on {}",
                    self.config.max_streams_per_host, self.own_host
                ),
            ));
        }
        let caller_count = acc.by_caller.get(verified_caller).copied().unwrap_or(0);
        if caller_count >= self.config.max_streams_per_caller {
            return Err(StreamDialError::new(
                StreamErrorCode::TooMany,
                format!(
                    "data plane per-caller stream limit ({}) reached for {verified_caller}",
                    self.config.max_streams_per_caller
                ),
            ));
        }
        acc.active_in += 1;
        *acc.by_caller
            .entry(verified_caller.to_string())
            .or_insert(0) += 1;
        drop(acc);
        self.streams_opened_total.fetch_add(1, Ordering::Relaxed);
        Ok(ServiceStreamSlotGuard {
            endpoint: Arc::clone(self),
            inbound: true,
            peer_host: verified_caller.to_string(),
        })
    }

    fn register_conn(&self, peer: &Arc<PeerConn>) {
        let mut conns = self.conns.lock().unwrap_or_else(|e| e.into_inner());
        conns.retain(|w| w.strong_count() > 0);
        conns.push(Arc::downgrade(peer));
    }

    fn evict_peer_conn(&self, host_key: &str, stable_id: usize) {
        let mut peers = self.peers.lock().unwrap_or_else(|e| e.into_inner());
        if peers
            .get(host_key)
            .is_some_and(|p| p.conn.stable_id() == stable_id)
        {
            peers.remove(host_key);
        }
    }

    fn record_udp_failure(&self, host: &str, reason: &str) {
        // Never pin an untrusted/revoked host into `udp_failed`: revocation
        // mid-open is not a UDP transport outage and must not poison a later
        // re-enrollment.
        let Some(canon) = self.trust.canonical_host(host) else {
            return;
        };
        let key = canon.to_ascii_lowercase();
        let mut failed = self.udp_failed.write().unwrap_or_else(|e| e.into_inner());
        failed.insert(key, reason.to_string());
        self.fallback_zenoh_total.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            peer = %canon,
            reason = %reason,
            "data plane UDP dial failed; falling back to Zenoh BusStream until probe/link-up event"
        );
    }

    fn clear_udp_failure(&self, host: &str) {
        let key = host.to_ascii_lowercase();
        self.udp_failed
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
    }

    fn get_udp_failure(&self, host: &str) -> Option<String> {
        let key = host.to_ascii_lowercase();
        self.udp_failed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
    }
}

/// Handle to a running QUIC Data Plane endpoint (cheaply `Clone`).
#[derive(Clone)]
pub struct DpEndpoint {
    inner: Arc<DpEndpointInner>,
}

impl DpEndpoint {
    /// Creates and starts a Data Plane QUIC endpoint on the current Tokio runtime.
    ///
    /// When `config.listen_addr` is `Some(addr)`, binds that UDP address and
    /// spawns the inbound connection accept loop. When `None`, binds an
    /// ephemeral outbound-only UDP socket (`[::]:0` dual-stack with fallback to
    /// `0.0.0.0:0`).
    pub fn bind(id: &Identity, trust: PeerTrustTable, config: DpConfig) -> anyhow::Result<Self> {
        let client_cfg = config.build_client_config(id, trust.clone())?;
        let endpoint_cfg = config.build_endpoint_config();

        let udp_buf_bytes = config.udp_socket_buffer_bytes();
        let ((udp_sock, udp_bufs), server_cfg, listening) = match config.listen_addr {
            Some(addr) => {
                let server_cfg = config.build_server_config(id, trust.clone())?;
                let bound = bind_udp_socket(addr, udp_buf_bytes)?;
                (bound, Some(server_cfg), true)
            }
            None => {
                let bound = bind_ephemeral_udp_socket(udp_buf_bytes)?;
                (bound, None, false)
            }
        };

        let bound_addr = udp_sock.local_addr()?;
        let mut endpoint = quinn::Endpoint::new(
            endpoint_cfg,
            server_cfg,
            udp_sock,
            Arc::new(quinn::TokioRuntime),
        )?;
        endpoint.set_default_client_config(client_cfg);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let inner = Arc::new(DpEndpointInner {
            own_host: id.host.clone(),
            config,
            trust,
            endpoint,
            listen_addr: listening.then_some(bound_addr),
            udp_socket_buffers: Mutex::new(udp_bufs),
            peers: Mutex::new(HashMap::new()),
            conns: Mutex::new(Vec::new()),
            outbound_dials: Mutex::new(HashMap::new()),
            next_dial_id: AtomicU64::new(1),
            peer_addrs: RwLock::new(HashMap::new()),
            inbound_waiters: Mutex::new(HashMap::new()),
            udp_failed: RwLock::new(HashMap::new()),
            resolver: RwLock::new(None),
            nudge: RwLock::new(None),
            channel_audit: RwLock::new(None),
            listeners: ListenerRegistry::new(),
            accounting: Mutex::new(StreamAccounting::new()),
            channel_accounting: Mutex::new(ChannelAccounting::new()),
            streams_opened_total: AtomicU64::new(0),
            fallback_zenoh_total: AtomicU64::new(0),
            shutdown_tx,
            conn_change_notify: Notify::new(),
        });

        if listening {
            spawn_accept_loop(Arc::clone(&inner), shutdown_rx);
        }

        Ok(Self { inner })
    }

    /// Returns the local UDP socket address bound by this endpoint.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.endpoint.local_addr()
    }

    /// Returns the shared [`PeerTrustTable`] backing this endpoint's mTLS verifiers.
    pub fn trust_table(&self) -> &PeerTrustTable {
        &self.inner.trust
    }

    /// Returns this host's own canonical name.
    pub fn own_host(&self) -> &str {
        &self.inner.own_host
    }

    /// Returns this endpoint's configuration.
    pub fn config(&self) -> &DpConfig {
        &self.inner.config
    }

    /// Reports whether this endpoint runs as the fleet hub (trusts every peer
    /// bundle) rather than a leaf (trusts only bundles carrying a `url`).
    pub fn is_hub(&self) -> bool {
        self.inner.config.is_hub
    }

    /// The bundles this endpoint trusts out of `peers`: a hub trusts every
    /// bundle, a leaf only its hub bundle(s) carrying a `url` (matching
    /// `zconfig` and `agent-busd`'s startup).
    fn trusted_bundles(&self, peers: &[PeerBundle]) -> Vec<PeerBundle> {
        peers
            .iter()
            .filter(|p| self.is_hub() || !p.url.is_empty())
            .cloned()
            .collect()
    }

    /// Validates `peers` exactly as [`Self::reload_peers`] would, without
    /// changing anything, so a caller can check every subsystem before
    /// applying any.
    pub fn check_peers(&self, peers: &[PeerBundle]) -> anyhow::Result<()> {
        PeerTrustTable::from_peers(&self.trusted_bundles(peers)).map(|_| ())
    }

    /// Applies a new trusted peer set live, without rebinding the endpoint.
    ///
    /// Validates first ([`Self::check_peers`]; on error nothing changes), then
    /// swaps the trust table in place (the mTLS verifiers share it), rebuilds
    /// the dial addresses from bundle URLs on `default_port`, force-closes
    /// (`ERR_SHUTDOWN`, `trust_revoked`) every live connection whose peer
    /// certificate no longer maps to the exact host it was admitted as
    /// (untrusted, renamed even with the same key, or re-keyed) or whose host
    /// just became one-way (it may have streams open here), including
    /// superseded ones still carrying streams, drops inbound waiters for hosts
    /// no longer trusted, and drops UDP-failed marks for hosts no longer
    /// trusted or whose pin or dial address changed.
    ///
    /// Callers serialize calls: the trust swap and the dial-address swap are
    /// two steps, and two reloads interleaving them could leave one's table
    /// with the other's addresses (`agent-busd` runs one reload at a time).
    pub fn reload_peers(
        &self,
        peers: &[PeerBundle],
        default_port: u16,
    ) -> anyhow::Result<DpReload> {
        self.check_peers(peers)?;
        let trusted = self.trusted_bundles(peers);
        let addrs: HashMap<String, String> = peers
            .iter()
            .filter(|p| !p.url.is_empty())
            .filter_map(|p| {
                let addr = peer_dp_addr(&p.url, default_port).ok()?;
                Some((p.host.to_ascii_lowercase(), addr))
            })
            .collect();

        let inner = &self.inner;
        // Each host's pin and dial address before the swap: a UDP-failed mark
        // is kept only for a host trusted under the same pin at the same
        // address, since a mark made against a stale key or url says nothing
        // about the fixed one.
        let before: HashMap<String, (Option<String>, Option<String>)> = {
            let old_addrs = inner.peer_addrs.read().unwrap_or_else(|e| e.into_inner());
            inner
                .trust
                .hosts()
                .into_iter()
                .map(|h| {
                    let key = h.to_ascii_lowercase();
                    let pin = inner.trust.spki_for_host(&key);
                    let addr = old_addrs.get(&key).cloned();
                    (key, (pin, addr))
                })
                .collect()
        };
        let newly_one_way: std::collections::HashSet<String> = trusted
            .iter()
            .filter(|p| p.one_way && !inner.trust.is_one_way(&p.host))
            .map(|p| p.host.to_ascii_lowercase())
            .collect();
        inner.trust.replace_peers(&trusted)?;
        *inner.peer_addrs.write().unwrap_or_else(|e| e.into_inner()) = addrs;

        // Hosts whose configured dial address changed (same host/key, new hub URL):
        // existing outbound connections target the old address and must close so
        // the next open dials the new address.
        let addr_changed: std::collections::HashSet<String> = {
            let new_addrs = inner.peer_addrs.read().unwrap_or_else(|e| e.into_inner());
            before
                .iter()
                .filter(|(host_key, (_, old_addr))| old_addr.as_ref() != new_addrs.get(*host_key))
                .map(|(host_key, _)| host_key.clone())
                .collect()
        };
        let keep_conn = |p: &PeerConn| {
            p.still_trusted()
                && !newly_one_way.contains(&p.host_key)
                && (p.is_server_side || !addr_changed.contains(&p.host_key))
        };

        // Scan under `peers.lock()` AFTER the swap: any admission that checked
        // the old table finished inside this lock earlier, so it is in `peers`
        // and `conns` here; any later one re-verifies against the new table.
        // `live` holds a strong ref to every conn (each one in `peers` is also
        // registered in `conns`), so none is dropped while a lock is held.
        let live: Vec<Arc<PeerConn>> = {
            let mut map = inner.peers.lock().unwrap_or_else(|e| e.into_inner());
            let live: Vec<Arc<PeerConn>> = inner
                .conns
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter_map(Weak::upgrade)
                .collect();
            map.retain(|_, p| keep_conn(p));
            inner
                .inbound_waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|host_key, _| inner.trust.contains_host(host_key));
            live
        };
        let revoked: Vec<Arc<PeerConn>> = live
            .into_iter()
            .filter(|p| p.conn.close_reason().is_none() && !keep_conn(p))
            .collect();
        {
            let addrs = inner.peer_addrs.read().unwrap_or_else(|e| e.into_inner());
            inner
                .udp_failed
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|host_key, _| {
                    let now = (
                        inner.trust.spki_for_host(host_key),
                        addrs.get(host_key).cloned(),
                    );
                    now.0.is_some() && before.get(host_key) == Some(&now)
                });
        }

        for peer in &revoked {
            tracing::info!(
                peer = %peer.host,
                "closing data plane connection: peer trust revoked, renamed, made one-way, or address changed"
            );
            peer.force_close(ERR_SHUTDOWN, TRUST_REVOKED);
        }
        inner.conn_change_notify.notify_waiters();
        Ok(DpReload {
            trusted: inner.trust.hosts(),
            closed: revoked.len(),
        })
    }

    /// Runs the open path's connection acquisition for `host` (already resolved
    /// to its canonical name) and drops what it got, so a test can drive the
    /// step after the caller's trust check on its own.
    #[cfg(test)]
    pub(crate) async fn acquire_for_test(
        &self,
        canon_host: &str,
        peer_addr: Option<&str>,
    ) -> Result<(), String> {
        let host_key = canon_host.to_ascii_lowercase();
        self.acquire_or_connect(canon_host, &host_key, peer_addr)
            .await
            .map(|_| ())
    }

    /// Returns the `(SO_RCVBUF, SO_SNDBUF)` sizes read back from this endpoint's
    /// active UDP socket (used by transport verification tests).
    #[cfg(test)]
    pub(crate) fn udp_socket_buffers(&self) -> UdpSocketBuffers {
        *self
            .inner
            .udp_socket_buffers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Registers a peer's Data Plane `host:port` dial address (used on leaves
    /// dialing their hub from `<bus_dir>/data.sock`, or in tests).
    pub fn set_peer_addr(&self, host: &str, addr: impl Into<String>) {
        self.inner
            .peer_addrs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(host.to_ascii_lowercase(), addr.into());
    }

    /// Looks up the configured Data Plane `host:port` dial address for `host`.
    pub fn peer_addr_for(&self, host: &str) -> Option<String> {
        self.inner
            .peer_addrs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&host.to_ascii_lowercase())
            .cloned()
    }

    /// Installs or clears the inbound stream [`TargetResolver`].
    pub fn set_resolver(&self, resolver: Option<Arc<dyn TargetResolver>>) {
        *self
            .inner
            .resolver
            .write()
            .unwrap_or_else(|e| e.into_inner()) = resolver;
    }

    /// Installs or clears the hub->leaf [`NudgeSender`] hook (`I6`).
    pub fn set_nudge_sender(&self, nudge: Option<Arc<dyn NudgeSender>>) {
        *self.inner.nudge.write().unwrap_or_else(|e| e.into_inner()) = nudge;
    }

    /// Installs or clears the metadata-only `data.sock` channel audit sink (`command_log`).
    pub fn set_channel_audit_sink(&self, sink: Option<Arc<dyn ChannelAuditSink>>) {
        *self
            .inner
            .channel_audit
            .write()
            .unwrap_or_else(|e| e.into_inner()) = sink;
    }

    /// Returns the ephemeral FD-bound `data.sock` capability listener registry.
    pub fn listeners(&self) -> &Arc<ListenerRegistry> {
        &self.inner.listeners
    }

    /// Registers an ephemeral FD-bound listener on `data.sock` (ZERO `ttl_s` timers, `J9`).
    ///
    /// On failure before ack (including concurrent duplicate capability collision),
    /// writes the JSON error reply to `listener_sock` before dropping it.
    pub async fn register_listener(
        &self,
        spec: ListenerSpec,
        listener_sock: UnixStream,
    ) -> Result<(), (&'static str, String)> {
        let shutdown_rx = self.inner.shutdown_tx.subscribe();
        self.inner
            .listeners
            .register(spec, listener_sock, shutdown_rx)
            .await
    }

    /// Returns whether `host` is currently marked UDP-failed (along with the
    /// recorded failure reason).
    pub fn is_udp_failed(&self, host: &str) -> Option<String> {
        self.inner.get_udp_failure(host)
    }

    /// Returns a point-in-time stats snapshot for `agent bus status` (`B3`, `J8`).
    pub fn stats(&self) -> DpStats {
        let acc = self
            .inner
            .accounting
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let active_connections = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        let udp_failed_peers = self
            .inner
            .udp_failed
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(k, v)| {
                let name = self
                    .inner
                    .trust
                    .canonical_host(k)
                    .unwrap_or_else(|| k.clone());
                (name, v.clone())
            })
            .collect();
        let (active_channels_in, active_channels_out) = {
            let ch = self
                .inner
                .channel_accounting
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (ch.active_total, ch.active_out)
        };
        let active_listeners = self.inner.listeners.len();
        DpStats {
            listening: self.inner.listen_addr.is_some(),
            listen_addr: self
                .inner
                .listen_addr
                .map(|a| a.to_string())
                .unwrap_or_default(),
            active_connections,
            active_streams_in: acc.active_in,
            active_streams_out: acc.active_out,
            active_channels_in,
            active_channels_out,
            active_listeners,
            streams_opened_total: self.inner.streams_opened_total.load(Ordering::Relaxed),
            fallback_zenoh_total: self.inner.fallback_zenoh_total.load(Ordering::Relaxed),
            udp_failed_peers,
            by_host: acc.by_host.clone(),
            by_caller: acc.by_caller.clone(),
        }
    }

    /// Event-driven probe handler wired to `agent-busd`'s OS wake / network
    /// change probes (`B3`, `M7`):
    /// - Clears the per-peer UDP-failed cache (never timer-cleared).
    /// - On `"wake"`, closes existing connections immediately so the next open
    ///   re-dials in 1 RTT.
    /// - On `"network"`, calls [`Self::rebind_on_network_change`] (leaf-only).
    pub fn on_probe_event(&self, reason: &str) {
        self.inner
            .udp_failed
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();

        if reason == PROBE_REASON_WAKE {
            let conns: Vec<Arc<PeerConn>> = {
                let mut peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
                peers.drain().map(|(_, p)| p).collect()
            };
            for peer in conns {
                peer.force_close(ERR_SHUTDOWN, b"wake_reset");
            }
        } else if reason == PROBE_REASON_NETWORK
            && let Err(err) = self.rebind_on_network_change()
        {
            tracing::warn!(error = %err, "data plane leaf UDP rebind failed");
        }
    }

    /// Event-driven handler invoked when a peer's Control Plane link comes up (`B3`).
    pub fn on_peer_link_up(&self, host: &str) {
        self.inner.clear_udp_failure(host);
    }

    /// Leaf-only UDP socket rebind on network/interface churn (`M7`).
    ///
    /// Strictly a no-op returning `Ok(false)` when `config.is_hub == true` so
    /// the hub never shifts source address and breaks outbound-only edges'
    /// conntrack entries.
    pub fn rebind_on_network_change(&self) -> anyhow::Result<bool> {
        if self.inner.config.is_hub {
            return Ok(false);
        }
        let (sock, bufs) = bind_ephemeral_udp_socket(self.inner.config.udp_socket_buffer_bytes())?;
        self.inner.endpoint.rebind(sock)?;
        *self
            .inner
            .udp_socket_buffers
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = bufs;
        Ok(true)
    }

    /// Dials a fresh peer QUIC connection proactively without opening an outbound
    /// stream yet (used on a leaf when it receives `rmux/<leaf>/rpc/dp_nudge/<hub>`
    /// so the hub can open bi-streams back to the leaf, `I6`).
    ///
    /// Always dials fresh (`force_fresh = true`), evicting any stale cached
    /// connection non-destructively via `mark_superseded`, because a hub nudge
    /// means the hub has no usable connection to this leaf.
    pub async fn dial_peer(&self, host: &str, peer_addr: &str) -> anyhow::Result<()> {
        self.dial_peer_with_options(host, peer_addr, true).await
    }

    /// Proactive peer dial with explicit `force_fresh` control (`I6`).
    pub async fn dial_peer_with_options(
        &self,
        host: &str,
        peer_addr: &str,
        force_fresh: bool,
    ) -> anyhow::Result<()> {
        let canon = self
            .inner
            .trust
            .canonical_host(host)
            .ok_or_else(|| anyhow::anyhow!("untrusted peer host {host:?}"))?;
        let host_key = canon.to_ascii_lowercase();
        let deadline = tokio::time::Instant::now() + self.inner.config.connect_timeout;

        loop {
            enum DialAction {
                Reused,
                Wait(watch::Receiver<OutboundDialOutcome>),
                Lead(OutboundDialGuard, Option<Arc<PeerConn>>),
            }
            let action = {
                let mut peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
                if !self.inner.trust.contains_host(&host_key) {
                    anyhow::bail!("{canon} is no longer a trusted data plane peer");
                }
                if !force_fresh
                    && let Some(existing) = peers.get(&host_key).cloned()
                    && existing.mark_awaiting_inbound()
                {
                    DialAction::Reused
                } else {
                    let evicted = if force_fresh {
                        peers.remove(&host_key)
                    } else {
                        None
                    };
                    let mut dials = self
                        .inner
                        .outbound_dials
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = dials.get(&host_key) {
                        let rx = entry.rx.clone();
                        drop(dials);
                        drop(peers);
                        if let Some(prev) = evicted {
                            prev.mark_superseded();
                        }
                        DialAction::Wait(rx)
                    } else {
                        let id = self.inner.next_dial_id.fetch_add(1, Ordering::Relaxed);
                        let (tx, rx) = watch::channel(None);
                        dials.insert(host_key.clone(), OutboundDialEntry { id, rx });
                        DialAction::Lead(
                            OutboundDialGuard {
                                inner: Arc::clone(&self.inner),
                                host_key: host_key.clone(),
                                id,
                                tx: Some(tx),
                            },
                            evicted,
                        )
                    }
                }
            };

            match action {
                DialAction::Reused => return Ok(()),
                DialAction::Wait(mut rx) => {
                    match wait_single_flight_dial(&mut rx, deadline).await {
                        Ok(Some(peer)) => {
                            if peer.mark_awaiting_inbound() {
                                return Ok(());
                            }
                            continue;
                        }
                        Ok(None) => continue,
                        Err(msg) => anyhow::bail!("{msg}"),
                    }
                }
                DialAction::Lead(dial_guard, evicted) => {
                    if let Some(prev) = evicted {
                        prev.mark_superseded();
                    }
                    let remaining = deadline
                        .saturating_duration_since(tokio::time::Instant::now())
                        .max(Duration::from_millis(1));
                    match connect_with_timeout(&self.inner, &canon, peer_addr, remaining).await {
                        Ok(conn) => {
                            self.inner.clear_udp_failure(&canon);
                            let peer =
                                PeerConn::new(canon, conn, false, 0, true, Arc::clone(&self.inner));
                            return dial_guard
                                .finish_ok(peer)
                                .map_err(|msg| anyhow::anyhow!(msg));
                        }
                        Err(e) => {
                            let msg = e.to_string();
                            dial_guard.finish_err(msg);
                            return Err(e);
                        }
                    }
                }
            }
        }
    }

    /// Opens an authenticated bidirectional stream to `host` for `service`,
    /// completing the `rmux-dp/1` 1-line JSON preamble exchange.
    ///
    /// - If `peer_addr` is `Some(addr)`, dials `addr` directly if no connection
    ///   is open (leaf -> hub).
    /// - If `peer_addr` is `None`, registers an event-driven inbound waiter and
    ///   invokes [`NudgeSender::send_nudge`] (hub -> leaf, `I6`).
    /// - Retries once on `ConnectionLost` (`I6`).
    pub async fn open_bi_stream(
        &self,
        host: &str,
        service: &str,
        peer_addr: Option<&str>,
        priority: Option<i32>,
    ) -> Result<OpenedDpBiStream, DpOpenError> {
        if let Err(e) = crate::contract::validate_stream_service(service) {
            return Err(DpOpenError::BadRequest(e.to_string()));
        }
        let Some(canon) = self.inner.trust.canonical_host(host) else {
            return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                crate::contract::STREAM_ERR_NO_HOST,
                format!("unknown or untrusted peer {host}"),
            )));
        };

        if let Some(reason) = self.inner.get_udp_failure(&canon) {
            self.inner
                .fallback_zenoh_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(DpOpenError::FallbackZenoh { reason });
        }

        let prio = priority.unwrap_or_else(|| priority_for_service(service));
        let host_key = canon.to_ascii_lowercase();

        for attempt in 0..2 {
            let (peer, pending_guard) =
                match self.acquire_or_connect(&canon, &host_key, peer_addr).await {
                    Ok(pair) => pair,
                    Err(reason) => {
                        if !self.inner.trust.contains_host(&host_key) {
                            return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                                crate::contract::STREAM_ERR_NO_HOST,
                                format!("unknown or untrusted peer {host}"),
                            )));
                        }
                        self.inner.record_udp_failure(&canon, &reason);
                        return Err(DpOpenError::FallbackZenoh { reason });
                    }
                };

            match open_stream_on_peer(&peer, pending_guard, service, prio).await {
                Ok(opened) => return Ok(opened),
                Err(OpenOnPeerErr::ConnectionLost(msg)) if attempt == 0 => {
                    self.inner.evict_peer_conn(&host_key, peer.conn.stable_id());
                    if !self.inner.trust.contains_host(&host_key) {
                        return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                            crate::contract::STREAM_ERR_NO_HOST,
                            format!("unknown or untrusted peer {host}"),
                        )));
                    }
                    tracing::debug!(
                        peer = %canon,
                        error = %msg,
                        "data plane stream open hit ConnectionLost; retrying once"
                    );
                    continue;
                }
                Err(OpenOnPeerErr::ConnectionLost(msg)) => {
                    if !self.inner.trust.contains_host(&host_key) {
                        return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                            crate::contract::STREAM_ERR_NO_HOST,
                            format!("unknown or untrusted peer {host}"),
                        )));
                    }
                    self.inner.record_udp_failure(&canon, &msg);
                    return Err(DpOpenError::FallbackZenoh { reason: msg });
                }
                Err(OpenOnPeerErr::RemoteRejected(reply)) => {
                    return Err(DpOpenError::RemoteRejected(reply));
                }
                Err(OpenOnPeerErr::PreambleTimeout(msg)) => {
                    // QUIC connected cleanly; target-side resolve/preamble timed out.
                    // Never pin a healthy peer to Zenoh (`I5`).
                    return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                        STREAM_ERR_TIMEOUT,
                        msg,
                    )));
                }
                Err(OpenOnPeerErr::TargetNotReady(msg)) => {
                    // QUIC connected cleanly; stream was reset/closed during preamble.
                    // Never pin a healthy peer to Zenoh (`I5`).
                    return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                        STREAM_ERR_NOT_READY,
                        msg,
                    )));
                }
                Err(OpenOnPeerErr::Protocol(msg)) => {
                    return Err(DpOpenError::RemoteRejected(StreamOpenReply::err(
                        STREAM_ERR_BAD_REQUEST,
                        msg,
                    )));
                }
            }
        }

        unreachable!("open_bi_stream retry loop always returns on attempt 1")
    }

    /// High-level caller dial used by `<bus_dir>/dp.sock` (`B1`):
    /// opens the QUIC bi-stream, optionally writes `{"ok":true}\n` to
    /// `viewer_sock` BEFORE spawning [`bridge_stream`], and returns immediately
    /// without touching `viewer_sock` on fallback or remote rejection.
    pub async fn dial_and_bridge(
        &self,
        params: DpDialParams,
        viewer_sock: UnixStream,
    ) -> DpDialOutcome {
        let opened = match self
            .open_bi_stream(
                &params.host,
                &params.service,
                params.peer_addr.as_deref(),
                params.priority,
            )
            .await
        {
            Ok(opened) => opened,
            Err(DpOpenError::RemoteRejected(reply)) => return DpDialOutcome::RemoteRejected(reply),
            Err(DpOpenError::FallbackZenoh { reason }) => {
                return DpDialOutcome::FallbackZenoh { reason };
            }
            Err(DpOpenError::BadRequest(msg)) => {
                return DpDialOutcome::RemoteRejected(StreamOpenReply::err(
                    STREAM_ERR_BAD_REQUEST,
                    msg,
                ));
            }
        };

        let OpenedDpBiStream {
            mut send,
            mut recv,
            initial_from_peer,
            guard,
        } = opened;

        if params.write_ok_reply
            && write_all_unix(&viewer_sock, b"{\"ok\":true}\n")
                .await
                .is_err()
        {
            let _ = send.reset(VarInt::from_u32(ERR_CLIENT_CLOSED));
            let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
            drop(guard);
            return DpDialOutcome::Connected;
        }

        let cancel = self.inner.shutdown_tx.subscribe();
        tokio::spawn(async move {
            let _guard = guard;
            let _outcome: BridgeOutcome = bridge_stream(
                BridgeRole::Caller,
                viewer_sock,
                send,
                recv,
                params.initial_bytes,
                initial_from_peer,
                Some(cancel),
            )
            .await;
        });

        DpDialOutcome::Connected
    }

    /// Opens a Phase 2a/3a/3b `data.sock` channel to `host` and wires either:
    /// - an in-place upgraded `reliable_stream` directly on `caller_sock`
    ///   (zero `SCM_RIGHTS` needed on caller side, matching `dial_data_socket`), OR
    /// - a split `(ctrl_fd, data_fd)` pair delivered in ONE `SCM_RIGHTS` message
    ///   (matching `dial_data_socket_split` + `local-sock::recv_split_pair`) with
    ///   `0x01..=0x05` framing, `I8`/`I9` datagrams, `latest_wins` uni-streams,
    ///   `I10` `1+1` outbox, and `M5` piggybacked `PATH_TELEMETRY`.
    ///
    /// On error before replying to the caller, returns `Err((code, message, Some(caller_sock)))`
    /// so `data.sock` can write the JSON error line cleanly.
    pub async fn open_data_channel_and_bridge(
        &self,
        host: &str,
        req: DpChannelOpenReq,
        caller_sock: UnixStream,
        initial_caller_bytes: Vec<u8>,
    ) -> Result<(), (String, String, Option<UnixStream>)> {
        let Some(canon) = self.inner.trust.canonical_host(host) else {
            return Err((
                STREAM_ERR_NO_HOST.to_string(),
                format!("unknown or untrusted peer {host}"),
                Some(caller_sock),
            ));
        };

        let peer_addr = if self.inner.config.is_hub {
            None
        } else {
            self.peer_addr_for(&canon)
        };
        let host_key = canon.to_ascii_lowercase();
        let uses_split = req.uses_split_fds();
        let prio = priority_for_capability(&req.capability, uses_split);

        let mut last_err: Option<(String, String)> = None;
        let mut opened_opt: Option<OpenedPeerChannel> = None;

        for attempt in 0..2 {
            let (peer, pending_guard) = match self
                .acquire_or_connect(&canon, &host_key, peer_addr.as_deref())
                .await
            {
                Ok(pair) => pair,
                Err(reason) => {
                    if !self.inner.trust.contains_host(&host_key) {
                        return Err((
                            STREAM_ERR_NO_HOST.to_string(),
                            format!("unknown or untrusted peer {host}"),
                            Some(caller_sock),
                        ));
                    }
                    let code = if reason.contains("timed out") {
                        STREAM_ERR_TIMEOUT
                    } else {
                        STREAM_ERR_HOST_OFFLINE
                    };
                    return Err((code.to_string(), reason, Some(caller_sock)));
                }
            };

            let pending_ch = peer.channels.begin_pending_open();
            match open_channel_on_peer(&peer, pending_guard, &req, prio).await {
                Ok(opened) => {
                    self.inner.clear_udp_failure(&canon);
                    opened_opt = Some(OpenedPeerChannel {
                        peer,
                        send: opened.send,
                        recv: opened.recv,
                        reply: opened.reply,
                        leftover: opened.leftover,
                        active_guard: opened.active_guard,
                        pending_ch,
                    });
                    break;
                }
                Err(OpenChannelOnPeerErr::ConnectionLost(msg)) if attempt == 0 => {
                    drop(pending_ch);
                    self.inner.evict_peer_conn(&host_key, peer.conn.stable_id());
                    if !self.inner.trust.contains_host(&host_key) {
                        return Err((
                            STREAM_ERR_NO_HOST.to_string(),
                            format!("unknown or untrusted peer {host}"),
                            Some(caller_sock),
                        ));
                    }
                    last_err = Some((STREAM_ERR_HOST_OFFLINE.to_string(), msg));
                    continue;
                }
                Err(OpenChannelOnPeerErr::ConnectionLost(msg)) => {
                    drop(pending_ch);
                    if !self.inner.trust.contains_host(&host_key) {
                        return Err((
                            STREAM_ERR_NO_HOST.to_string(),
                            format!("unknown or untrusted peer {host}"),
                            Some(caller_sock),
                        ));
                    }
                    last_err = Some((STREAM_ERR_HOST_OFFLINE.to_string(), msg));
                    break;
                }
                Err(OpenChannelOnPeerErr::RemoteRejected(reply)) => {
                    drop(pending_ch);
                    return Err((reply.code, reply.message, Some(caller_sock)));
                }
                Err(OpenChannelOnPeerErr::Protocol(msg)) => {
                    drop(pending_ch);
                    let code = if msg.contains("timed out") {
                        STREAM_ERR_TIMEOUT
                    } else {
                        STREAM_ERR_BAD_REQUEST
                    };
                    return Err((code.to_string(), msg, Some(caller_sock)));
                }
            }
        }

        let Some(OpenedPeerChannel {
            peer,
            mut send,
            mut recv,
            mut reply,
            leftover,
            active_guard,
            pending_ch,
        }) = opened_opt
        else {
            let (code, msg) = last_err.unwrap_or_else(|| {
                (
                    STREAM_ERR_HOST_OFFLINE.to_string(),
                    format!("could not connect to {canon}"),
                )
            });
            return Err((code, msg, Some(caller_sock)));
        };

        // Ensure `max_datagram_payload` reflects the smaller of peer and local path MTU.
        let local_dgram_cap = usable_datagram_payload(&peer.conn);
        if reply.max_datagram_payload == 0 || local_dgram_cap < reply.max_datagram_payload {
            reply.max_datagram_payload = local_dgram_cap;
        }
        reply.mode = Some(req.mode);
        reply.paired_control = uses_split;

        let mut reply_line = match serde_json::to_vec(&reply) {
            Ok(b) => b,
            Err(e) => {
                let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
                let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                drop(pending_ch);
                drop(active_guard);
                return Err((
                    STREAM_ERR_BAD_REQUEST.to_string(),
                    format!("encoding channel reply: {e}"),
                    Some(caller_sock),
                ));
            }
        };
        reply_line.push(b'\n');
        // Enforce `<= MAX_PREAMBLE_LINE` on the final serialized caller reply
        // BEFORE creating socketpairs or delivering FDs (`M1`).
        if reply_line.len() > MAX_PREAMBLE_LINE {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(pending_ch);
            drop(active_guard);
            return Err((
                STREAM_ERR_BAD_REQUEST.to_string(),
                format!(
                    "channel open reply ({} bytes) exceeds {MAX_PREAMBLE_LINE}-byte preamble limit",
                    reply_line.len()
                ),
                Some(caller_sock),
            ));
        }

        if !uses_split {
            // Plain `reliable_stream` (`paired_control = false`): in-place upgrade on `caller_sock`!
            drop(pending_ch);
            if send_with_fds_async(&caller_sock, &reply_line, &[])
                .await
                .is_err()
            {
                let _ = send.reset(VarInt::from_u32(ERR_CLIENT_CLOSED));
                let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
                drop(active_guard);
                return Ok(());
            }
            let cancel = self.inner.shutdown_tx.subscribe();
            tokio::spawn(async move {
                let _guard = active_guard;
                let _outcome: BridgeOutcome = bridge_stream(
                    BridgeRole::Caller,
                    caller_sock,
                    send,
                    recv,
                    initial_caller_bytes,
                    leftover,
                    Some(cancel),
                )
                .await;
            });
            return Ok(());
        }

        // Split `(ctrl_fd, data_fd)` handoff (`paired_control = true` / `datagram` / `latest_wins`).
        let (ctrl_busd, ctrl_app) = match make_busd_app_pair() {
            Ok(p) => p,
            Err(e) => {
                let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
                let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                drop(pending_ch);
                drop(active_guard);
                return Err((
                    STREAM_ERR_REFUSED.to_string(),
                    format!("creating ctrl_fd socketpair: {e}"),
                    Some(caller_sock),
                ));
            }
        };
        let (data_busd, data_app) = match make_busd_app_pair() {
            Ok(p) => p,
            Err(e) => {
                let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
                let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
                drop(pending_ch);
                drop(active_guard);
                return Err((
                    STREAM_ERR_REFUSED.to_string(),
                    format!("creating data_fd socketpair: {e}"),
                    Some(caller_sock),
                ));
            }
        };

        let channel_id = reply.channel_id;
        let (inbound_tx, inbound_rx) = mpsc::channel::<ChannelInboundEvent>(64);
        if !peer.channels.register(channel_id, inbound_tx) {
            let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
            let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
            drop(pending_ch);
            drop(active_guard);
            return Err((
                STREAM_ERR_TOO_MANY.to_string(),
                format!("duplicate or invalid channel_id {channel_id}"),
                Some(caller_sock),
            ));
        }
        // Release `pending_ch` strictly AFTER registering `channel_id` so any early
        // inbound uni-stream wakes and delivers immediately!
        drop(pending_ch);

        if hand_over_split_pair(
            caller_sock,
            &reply_line,
            ctrl_app,
            data_app,
            self.inner.shutdown_tx.subscribe(),
        )
        .await
        .is_err()
        {
            peer.channels.unregister(channel_id);
            let _ = send.reset(VarInt::from_u32(ERR_CLIENT_CLOSED));
            let _ = recv.stop(VarInt::from_u32(ERR_CLIENT_CLOSED));
            drop(active_guard);
            return Ok(());
        }

        let ep_shutdown = self.inner.shutdown_tx.subscribe();
        let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
        let pump_params = SplitChannelPumpParams {
            channel_id,
            capability: req.capability,
            max_bandwidth_bps: req.max_bandwidth_bps,
            max_msg_bytes: req.max_msg_bytes,
        };
        let conn_for_data = peer.conn.clone();
        let ep_shut_data = ep_shutdown.clone();
        let data_task = tokio::spawn(async move {
            run_split_channel_data_fd_pump(
                pump_params,
                data_busd,
                conn_for_data,
                inbound_rx,
                ch_cancel_rx,
                ep_shut_data,
            )
            .await;
        });

        let peer_for_ctrl = Arc::clone(&peer);
        tokio::spawn(async move {
            let _guard = active_guard;
            let _outcome = bridge_stream(
                BridgeRole::Caller,
                ctrl_busd,
                send,
                recv,
                initial_caller_bytes,
                leftover,
                Some(ep_shutdown),
            )
            .await;
            // Channel lifetime == control bi-stream lifetime (`J1`, `J9`).
            let _ = ch_cancel_tx.send(true);
            peer_for_ctrl.channels.unregister(channel_id);
            let _ = data_task.await;
        });

        Ok(())
    }

    /// Event-driven waiter that resolves once all peer connections on this
    /// endpoint have been closed and drained by `quinn` (zero polling, zero sleeps).
    pub async fn wait_all_connections_closed(&self) {
        loop {
            let notified = self.inner.conn_change_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let live = self
                .inner
                .peers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len();
            if live == 0 {
                break;
            }
            notified.await;
        }
        self.inner.endpoint.wait_idle().await;
    }

    /// Gracefully shuts down the Data Plane endpoint, cancelling active stream
    /// bridges and closing all QUIC connections.
    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
        let conns: Vec<Arc<PeerConn>> = {
            let mut peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
            peers.drain().map(|(_, p)| p).collect()
        };
        for peer in conns {
            peer.force_close(ERR_SHUTDOWN, b"shutdown");
        }
        {
            let mut waiters = self
                .inner
                .inbound_waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            waiters.clear();
        }
        self.inner
            .endpoint
            .close(VarInt::from_u32(ERR_SHUTDOWN), b"shutdown");
        self.inner.conn_change_notify.notify_waiters();
        self.inner.endpoint.wait_idle().await;
    }

    async fn acquire_or_connect(
        &self,
        canon_host: &str,
        host_key: &str,
        peer_addr: Option<&str>,
    ) -> Result<(Arc<PeerConn>, PendingOpenGuard), String> {
        // 1 & 2. Reuse existing live PeerConn or single-flight outbound dial when
        // `peer_addr` is supplied (leaf -> hub), coalescing concurrent cold-start
        // callers per `host_key` onto one QUIC handshake.
        if let Some(addr) = peer_addr {
            let deadline = tokio::time::Instant::now() + self.inner.config.connect_timeout;
            loop {
                enum AcquireAction {
                    Reused(Arc<PeerConn>, PendingOpenGuard),
                    Wait(watch::Receiver<OutboundDialOutcome>),
                    Lead(OutboundDialGuard),
                }
                let action = {
                    let peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
                    if !self.inner.trust.contains_host(host_key) {
                        return Err(format!(
                            "{canon_host} is no longer a trusted data plane peer"
                        ));
                    }
                    if let Some(existing) = peers.get(host_key).cloned()
                        && let Some(guard) = existing.try_begin_open()
                    {
                        AcquireAction::Reused(existing, guard)
                    } else {
                        let mut dials = self
                            .inner
                            .outbound_dials
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if let Some(entry) = dials.get(host_key) {
                            AcquireAction::Wait(entry.rx.clone())
                        } else {
                            let id = self.inner.next_dial_id.fetch_add(1, Ordering::Relaxed);
                            let (tx, rx) = watch::channel(None);
                            dials.insert(host_key.to_string(), OutboundDialEntry { id, rx });
                            AcquireAction::Lead(OutboundDialGuard {
                                inner: Arc::clone(&self.inner),
                                host_key: host_key.to_string(),
                                id,
                                tx: Some(tx),
                            })
                        }
                    }
                };

                match action {
                    AcquireAction::Reused(existing, guard) => return Ok((existing, guard)),
                    AcquireAction::Wait(mut rx) => {
                        match wait_single_flight_dial(&mut rx, deadline).await {
                            Ok(Some(peer)) => {
                                if let Some(guard) = peer.try_begin_open() {
                                    return Ok((peer, guard));
                                }
                                continue;
                            }
                            Ok(None) => continue,
                            Err(msg) => return Err(msg),
                        }
                    }
                    AcquireAction::Lead(dial_guard) => {
                        let remaining = deadline
                            .saturating_duration_since(tokio::time::Instant::now())
                            .max(Duration::from_millis(1));
                        match connect_with_timeout(&self.inner, canon_host, addr, remaining).await {
                            Ok(conn) => {
                                let peer = PeerConn::new(
                                    canon_host.to_string(),
                                    conn,
                                    false,
                                    1,
                                    false,
                                    Arc::clone(&self.inner),
                                );
                                let guard = PendingOpenGuard {
                                    peer: Arc::clone(&peer),
                                    active: true,
                                };
                                dial_guard.finish_ok(Arc::clone(&peer))?;
                                return Ok((peer, guard));
                            }
                            Err(e) => {
                                let msg = e.to_string();
                                dial_guard.finish_err(msg.clone());
                                return Err(msg);
                            }
                        }
                    }
                }
            }
        }

        // 1 (hub -> leaf): Reuse existing live PeerConn if available.
        if let Some(existing) = {
            self.inner
                .peers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(host_key)
                .cloned()
        } && let Some(guard) = existing.try_begin_open()
        {
            return Ok((existing, guard));
        }

        // 3. Hub -> leaf outbound-only wakeup via event-driven inbound waiter + nudge (`I6`).
        // Hold `peers` while registering the waiter in `inbound_waiters` (matching
        // `spawn_accept_loop`'s exact `peers -> inbound_waiters` lock order) so
        // an inbound accept can NEVER slip between the `peers` check and waiter
        // registration (zero lost-wakeup race!).
        // Re-check trust under the same lock: `reload_peers` drains the waiters of
        // revoked hosts under `peers.lock()` after swapping the table, so a host
        // revoked since the caller's `canonical_host` check is refused here
        // instead of parking a waiter (and nudging) nobody will release.
        let (tx, rx) = oneshot::channel();
        {
            let peers = self.inner.peers.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = peers.get(host_key).cloned()
                && let Some(guard) = existing.try_begin_open()
            {
                return Ok((existing, guard));
            }
            if !self.inner.trust.contains_host(host_key) {
                return Err(format!(
                    "{canon_host} is no longer a trusted data plane peer"
                ));
            }
            let mut waiters = self
                .inner
                .inbound_waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            waiters.entry(host_key.to_string()).or_default().push(tx);
        }

        let nudge = self
            .inner
            .nudge
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let Some(nudge) = nudge else {
            remove_closed_waiters(&self.inner, host_key);
            return Err(format!(
                "no active data plane connection to {canon_host} and no nudge sender configured"
            ));
        };

        let deadline = tokio::time::Instant::now() + self.inner.config.connect_timeout;
        match tokio::time::timeout_at(deadline, nudge.send_nudge(canon_host.to_string())).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                remove_closed_waiters(&self.inner, host_key);
                return Err(format!("dp_nudge to {canon_host} failed: {e}"));
            }
            Err(_) => {
                remove_closed_waiters(&self.inner, host_key);
                return Err(format!(
                    "dp_nudge to {canon_host} timed out after {:?}",
                    self.inner.config.connect_timeout
                ));
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(pair)) => Ok(pair),
            Ok(Err(_)) => Err(format!("inbound waiter for {canon_host} cancelled")),
            Err(_) => {
                remove_closed_waiters(&self.inner, host_key);
                Err(format!(
                    "timed out waiting {:?} for {canon_host} to dial data plane after dp_nudge",
                    self.inner.config.connect_timeout
                ))
            }
        }
    }
}

enum OpenOnPeerErr {
    ConnectionLost(String),
    RemoteRejected(StreamOpenReply),
    PreambleTimeout(String),
    TargetNotReady(String),
    Protocol(String),
}

struct OpenedPeerChannel {
    peer: Arc<PeerConn>,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    reply: DpChannelOpenReply,
    leftover: Vec<u8>,
    active_guard: ActiveStreamGuard,
    pending_ch: crate::dp::channel::PendingChannelOpenGuard,
}

struct OpenedRawChannel {
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    reply: DpChannelOpenReply,
    leftover: Vec<u8>,
    active_guard: ActiveStreamGuard,
}

enum OpenChannelOnPeerErr {
    ConnectionLost(String),
    RemoteRejected(Box<DpChannelOpenReply>),
    Protocol(String),
}

async fn open_channel_on_peer(
    peer: &Arc<PeerConn>,
    pending_guard: PendingOpenGuard,
    req: &DpChannelOpenReq,
    priority: i32,
) -> Result<OpenedRawChannel, OpenChannelOnPeerErr> {
    let (mut send, mut recv) = peer
        .conn
        .open_bi()
        .await
        .map_err(|e| OpenChannelOnPeerErr::ConnectionLost(e.to_string()))?;

    let _ = send.set_priority(priority);
    let active_guard = pending_guard.promote_to_outbound_channel_stream();

    let preamble_timeout = peer.endpoint.config.connect_timeout;
    let res = tokio::time::timeout(preamble_timeout, async {
        write_channel_open_req(&mut send, req).await?;
        read_channel_open_reply(&mut recv).await
    })
    .await;

    let (reply, leftover) = match res {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(active_guard);
            if e.is_connection_lost() {
                return Err(OpenChannelOnPeerErr::ConnectionLost(e.to_string()));
            }
            return Err(OpenChannelOnPeerErr::Protocol(e.to_string()));
        }
        Err(_) => {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(active_guard);
            return Err(OpenChannelOnPeerErr::Protocol(format!(
                "channel open preamble timed out after {:?}",
                preamble_timeout
            )));
        }
    };

    if !reply.ok {
        let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        drop(active_guard);
        return Err(OpenChannelOnPeerErr::RemoteRejected(Box::new(reply)));
    }

    Ok(OpenedRawChannel {
        send,
        recv,
        reply,
        leftover,
        active_guard,
    })
}

async fn open_stream_on_peer(
    peer: &Arc<PeerConn>,
    pending_guard: PendingOpenGuard,
    service: &str,
    priority: i32,
) -> Result<OpenedDpBiStream, OpenOnPeerErr> {
    let (mut send, mut recv) = peer
        .conn
        .open_bi()
        .await
        .map_err(|e| OpenOnPeerErr::ConnectionLost(e.to_string()))?;

    let _ = send.set_priority(priority);
    let active_guard = pending_guard.promote_to_outbound_service_stream();

    let preamble_timeout = peer.endpoint.config.connect_timeout;
    let res = tokio::time::timeout(preamble_timeout, async {
        write_open_req(&mut send, service).await?;
        read_open_reply(&mut recv).await
    })
    .await;

    let (reply, leftover) = match res {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(active_guard);
            if e.is_connection_lost() {
                return Err(OpenOnPeerErr::ConnectionLost(e.to_string()));
            }
            if matches!(
                e,
                PreambleError::Reset(_) | PreambleError::Stopped(_) | PreambleError::Closed
            ) {
                return Err(OpenOnPeerErr::TargetNotReady(e.to_string()));
            }
            return Err(OpenOnPeerErr::Protocol(e.to_string()));
        }
        Err(_) => {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(active_guard);
            return Err(OpenOnPeerErr::PreambleTimeout(format!(
                "stream preamble timed out after {:?}",
                preamble_timeout
            )));
        }
    };

    if !reply.ok {
        let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        drop(active_guard);
        return Err(OpenOnPeerErr::RemoteRejected(reply));
    }

    Ok(OpenedDpBiStream {
        send,
        recv,
        initial_from_peer: leftover,
        guard: active_guard,
    })
}

async fn connect_with_timeout(
    inner: &DpEndpointInner,
    canon_host: &str,
    peer_addr: &str,
    timeout: Duration,
) -> anyhow::Result<quinn::Connection> {
    let deadline = tokio::time::Instant::now() + timeout;
    let addr = resolve_peer_addr(peer_addr, deadline).await?;
    let sni = sni_for_host(canon_host);
    let connecting = inner
        .endpoint
        .connect(addr, &sni)
        .map_err(|e| anyhow::anyhow!("QUIC connect setup to {canon_host} ({addr}): {e}"))?;
    let conn = tokio::time::timeout_at(deadline, connecting)
        .await
        .map_err(|_| {
            anyhow::anyhow!("QUIC handshake to {canon_host} ({addr}) timed out after {timeout:?}")
        })?
        .map_err(|e| anyhow::anyhow!("QUIC handshake to {canon_host} ({addr}) failed: {e}"))?;

    // Defense-in-depth post-handshake verification matching `I2`: verify peer
    // certificate SPKI maps to the exact intended peer host.
    let verified = verified_peer_host(&conn, &inner.trust);
    if verified
        .as_deref()
        .is_none_or(|h| !h.eq_ignore_ascii_case(canon_host))
    {
        conn.close(VarInt::from_u32(ERR_BRIDGE_ERROR), b"peer_mismatch");
        anyhow::bail!(
            "QUIC peer identity mismatch: expected {canon_host}, got {:?}",
            verified
        );
    }

    Ok(conn)
}

async fn resolve_peer_addr(
    peer_addr: &str,
    deadline: tokio::time::Instant,
) -> anyhow::Result<SocketAddr> {
    if let Ok(sock_addr) = peer_addr.parse::<SocketAddr>() {
        return Ok(sock_addr);
    }
    let mut addrs = tokio::time::timeout_at(deadline, tokio::net::lookup_host(peer_addr))
        .await
        .map_err(|_| anyhow::anyhow!("DNS lookup for {peer_addr} timed out"))?
        .map_err(|e| anyhow::anyhow!("resolving {peer_addr}: {e}"))?;
    addrs
        .next()
        .ok_or_else(|| anyhow::anyhow!("no socket addresses resolved for {peer_addr}"))
}

async fn wait_single_flight_dial(
    rx: &mut watch::Receiver<OutboundDialOutcome>,
    deadline: tokio::time::Instant,
) -> Result<Option<Arc<PeerConn>>, String> {
    loop {
        if let Some(outcome) = rx.borrow_and_update().clone() {
            return outcome.map(Some);
        }
        match tokio::time::timeout_at(deadline, rx.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(_)) => return Ok(None),
            Err(_) => {
                return Err("timed out waiting for in-flight QUIC dial".to_string());
            }
        }
    }
}

fn spawn_awaiting_first_stream_watchdog(peer: Arc<PeerConn>, epoch: u64) {
    let timeout = peer.endpoint.config.connect_timeout;
    let mut shutdown_rx = peer.endpoint.shutdown_tx.subscribe();
    tokio::spawn(async move {
        let timer = tokio::time::sleep(timeout);
        tokio::pin!(timer);
        loop {
            let notified = peer.awaiting_first_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = peer.counters.lock().unwrap_or_else(|e| e.into_inner());
                if !st.awaiting_first_stream || st.awaiting_first_gen != epoch || st.closing {
                    return;
                }
            }
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => return,
                _ = peer.conn.closed() => return,
                _ = &mut notified => continue,
                _ = &mut timer => break,
            }
        }
        let cleared = {
            let mut st = peer.counters.lock().unwrap_or_else(|e| e.into_inner());
            if st.awaiting_first_stream && st.awaiting_first_gen == epoch {
                st.awaiting_first_stream = false;
                true
            } else {
                false
            }
        };
        if cleared {
            peer.maybe_close_idle();
        }
    });
}

fn remove_closed_waiters(inner: &DpEndpointInner, host_key: &str) {
    let mut waiters = inner
        .inbound_waiters
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(list) = waiters.get_mut(host_key) {
        list.retain(|tx| !tx.is_closed());
        if list.is_empty() {
            waiters.remove(host_key);
        }
    }
}

fn spawn_accept_loop(inner: Arc<DpEndpointInner>, mut shutdown_rx: watch::Receiver<bool>) {
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let incoming = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                inc = inner.endpoint.accept() => match inc {
                    Some(inc) => inc,
                    None => break,
                }
            };

            let inner_conn = Arc::clone(&inner);
            tokio::spawn(async move {
                let conn = match incoming.await {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::debug!(error = %e, "data plane inbound handshake failed");
                        return;
                    }
                };

                let Some(verified_host) = verified_peer_host(&conn, &inner_conn.trust) else {
                    tracing::warn!("closing inbound DP connection with unverified client cert");
                    conn.close(VarInt::from_u32(ERR_BRIDGE_ERROR), b"unverified");
                    return;
                };

                inner_conn.clear_udp_failure(&verified_host);
                let host_key = verified_host.to_ascii_lowercase();

                // Install `peer` into `peers` AND drain `inbound_waiters` under the
                // exact same `peers -> inbound_waiters` lock order as `acquire_or_connect`
                // so no waiter can ever register between drain and install (`I6`).
                // Re-verify against the live trust table under the same lock a
                // trust reload scans `peers` under: a reload that revoked or
                // renamed this host after the handshake either finds the conn
                // installed and closes it, or this check sees the new table.
                let (old_peer, peer, live_waiters) = {
                    let mut peers = inner_conn.peers.lock().unwrap_or_else(|e| e.into_inner());
                    if verified_peer_host(&conn, &inner_conn.trust).as_deref()
                        != Some(verified_host.as_str())
                    {
                        drop(peers);
                        tracing::info!(
                            peer = %verified_host,
                            "closing inbound DP connection: trust reloaded during the handshake"
                        );
                        conn.close(VarInt::from_u32(ERR_SHUTDOWN), TRUST_REVOKED);
                        return;
                    }
                    let waiters: Vec<InboundWaiter> = {
                        let mut map = inner_conn
                            .inbound_waiters
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.remove(&host_key).unwrap_or_default()
                    };
                    let live_waiters: Vec<InboundWaiter> =
                        waiters.into_iter().filter(|tx| !tx.is_closed()).collect();

                    let awaiting_first = live_waiters.is_empty();
                    let peer = PeerConn::new(
                        verified_host,
                        conn,
                        true,
                        live_waiters.len(),
                        awaiting_first,
                        Arc::clone(&inner_conn),
                    );
                    let old = peers.insert(peer.host_key.clone(), Arc::clone(&peer));
                    (old, peer, live_waiters)
                };
                if let Some(prev) = old_peer
                    && prev.conn.stable_id() != peer.conn.stable_id()
                {
                    prev.mark_superseded();
                }
                inner_conn.conn_change_notify.notify_waiters();
                spawn_peer_loops(Arc::clone(&peer));

                for tx in live_waiters {
                    let guard = PendingOpenGuard {
                        peer: Arc::clone(&peer),
                        active: true,
                    };
                    let _ = tx.send((Arc::clone(&peer), guard));
                }
            });
        }
    });
}

fn spawn_peer_loops(peer: Arc<PeerConn>) {
    spawn_peer_stream_acceptor(Arc::clone(&peer));
    spawn_peer_uni_acceptor(Arc::clone(&peer));
    spawn_peer_datagram_reader(peer);
}

fn spawn_peer_uni_acceptor(peer: Arc<PeerConn>) {
    tokio::spawn(async move {
        let mut shutdown_rx = peer.endpoint.shutdown_tx.subscribe();
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let accepted = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                res = peer.conn.accept_uni() => res,
            };
            match accepted {
                Ok(recv) => {
                    let mux = Arc::clone(&peer.channels);
                    let shut = shutdown_rx.clone();
                    tokio::spawn(async move {
                        mux.route_uni_stream(recv, shut).await;
                    });
                }
                Err(_) => break,
            }
        }
    });
}

fn spawn_peer_datagram_reader(peer: Arc<PeerConn>) {
    tokio::spawn(async move {
        let mut shutdown_rx = peer.endpoint.shutdown_tx.subscribe();
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let received = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                res = peer.conn.read_datagram() => res,
            };
            match received {
                Ok(dgram) => {
                    peer.channels.route_datagram(&dgram);
                }
                Err(_) => break,
            }
        }
    });
}

fn spawn_peer_stream_acceptor(peer: Arc<PeerConn>) {
    tokio::spawn(async move {
        let mut shutdown_rx = peer.endpoint.shutdown_tx.subscribe();
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let accepted = tokio::select! {
                biased;
                _ = shutdown_rx.changed() => break,
                res = peer.conn.accept_bi() => res,
            };
            match accepted {
                Ok((send, recv)) => {
                    let Some(guard) = peer.accept_inbound_stream() else {
                        let mut send = send;
                        let mut recv = recv;
                        let _ = send.reset(VarInt::from_u32(ERR_SHUTDOWN));
                        let _ = recv.stop(VarInt::from_u32(ERR_SHUTDOWN));
                        break;
                    };
                    let peer_stream = Arc::clone(&peer);
                    tokio::spawn(async move {
                        handle_inbound_bi_stream(peer_stream, send, recv, guard).await;
                    });
                }
                Err(_) => break,
            }
        }
        peer.endpoint
            .evict_peer_conn(&peer.host_key, peer.conn.stable_id());
        peer.endpoint.conn_change_notify.notify_waiters();
    });
}

async fn handle_inbound_bi_stream(
    peer: Arc<PeerConn>,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    guard: ActiveStreamGuard,
) {
    let opened_at = Instant::now();
    let verified_caller = peer.host.clone();

    let preamble_timeout = peer.endpoint.config.connect_timeout;
    let read_res = tokio::time::timeout(preamble_timeout, read_inbound_open_req(&mut recv)).await;
    let (inbound_req, leftover) = match read_res {
        Ok(Ok(pair)) => pair,
        Ok(Err(
            PreambleError::TooLong
            | PreambleError::InvalidService(_)
            | PreambleError::InvalidJson(_)
            | PreambleError::InvalidUtf8,
        )) => {
            let reply =
                StreamOpenReply::err(STREAM_ERR_BAD_REQUEST, "invalid stream open preamble");
            let _ = write_open_reply(&mut send, &reply).await;
            let _ = send.finish();
            let _ = send.stopped().await;
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(guard);
            return;
        }
        Ok(Err(_)) | Err(_) => {
            let _ = send.reset(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(guard);
            return;
        }
    };

    // The link itself stands (this host opens its own streams over it), so a one-way host is
    // refused here, where it asks for one.
    if peer.endpoint.trust.is_one_way(&verified_caller) {
        let msg = format!(
            "{} holds {verified_caller} to a one-way link: it takes no streams or channels from it",
            peer.endpoint.own_host
        );
        if matches!(inbound_req, DpInboundOpenReq::Channel(_)) {
            reject_inbound_channel(&mut send, &mut recv, STREAM_ERR_REFUSED, &msg).await;
        } else {
            let reply = StreamOpenReply::err(STREAM_ERR_REFUSED, msg);
            let _ = write_open_reply(&mut send, &reply).await;
            let _ = send.finish();
            let _ = send.stopped().await;
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        }
        drop(guard);
        return;
    }

    let req = match inbound_req {
        DpInboundOpenReq::Service(req) => req,
        DpInboundOpenReq::Channel(ch_req) => {
            handle_inbound_data_channel(peer, send, recv, guard, ch_req, leftover, opened_at).await;
            return;
        }
    };

    let _service_slot = match peer
        .endpoint
        .try_acquire_inbound_service_slot(&verified_caller)
    {
        Ok(slot) => slot,
        Err(err) => {
            let reply = err.to_open_reply();
            let _ = write_open_reply(&mut send, &reply).await;
            let _ = send.finish();
            let _ = send.stopped().await;
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(guard);
            return;
        }
    };

    let resolver = peer
        .endpoint
        .resolver
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let Some(resolver) = resolver else {
        let reply = StreamOpenReply::err(
            STREAM_ERR_REFUSED,
            format!(
                "data plane target not serving on {}",
                peer.endpoint.own_host
            ),
        );
        let _ = write_open_reply(&mut send, &reply).await;
        let _ = send.finish();
        let _ = send.stopped().await;
        let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
        drop(guard);
        return;
    };

    let resolved = match resolver.resolve(verified_caller, req.service.clone()).await {
        Ok(r) => r,
        Err(err) => {
            let reply = err.to_open_reply();
            let _ = write_open_reply(&mut send, &reply).await;
            let _ = send.finish();
            let _ = send.stopped().await;
            let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
            drop(guard);
            return;
        }
    };

    let _ = send.set_priority(priority_for_service(&req.service));

    let ResolvedTarget { stream, on_close } = resolved;
    if write_open_reply(&mut send, &StreamOpenReply::ok(0))
        .await
        .is_err()
    {
        let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
        if let Some(hook) = on_close {
            hook(BridgeExitReason::BridgeError.as_str(), opened_at.elapsed());
        }
        drop(guard);
        return;
    }

    let cancel = peer.endpoint.shutdown_tx.subscribe();
    let outcome = bridge_stream(
        BridgeRole::Target,
        stream,
        send,
        recv,
        Vec::new(),
        leftover,
        Some(cancel),
    )
    .await;

    if let Some(hook) = on_close {
        hook(outcome.reason.as_str(), opened_at.elapsed());
    }
    drop(guard);
}

async fn reject_inbound_channel(
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    code: &str,
    message: &str,
) {
    let reply = DpChannelOpenReply::err(code, message);
    let _ = write_channel_open_reply(send, &reply).await;
    let _ = send.finish();
    let _ = send.stopped().await;
    let _ = recv.stop(VarInt::from_u32(ERR_PREAMBLE_REJECTED));
}

async fn handle_inbound_data_channel(
    peer: Arc<PeerConn>,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    guard: ActiveStreamGuard,
    req: DpChannelOpenReq,
    leftover: Vec<u8>,
    opened_at: Instant,
) {
    let verified_caller = peer.host.clone();

    // Fleet-wide trust (`§7.1` decision 5): peer is already mTLS-verified by SPKI;
    // look up an active ephemeral FD-bound listener for `req.capability`.
    let Some(listener) = peer.endpoint.listeners.lookup_live(&req.capability) else {
        reject_inbound_channel(
            &mut send,
            &mut recv,
            STREAM_ERR_NOT_FOUND,
            &format!(
                "no active listener for capability {} on {}",
                req.capability, peer.endpoint.own_host
            ),
        )
        .await;
        drop(guard);
        return;
    };

    if let Err((code, msg)) = listener.check_open(&verified_caller, &req) {
        reject_inbound_channel(&mut send, &mut recv, code, &msg).await;
        drop(guard);
        return;
    }

    let ch_slot = match peer
        .endpoint
        .try_acquire_channel_slot(&verified_caller, &req.capability)
    {
        Ok(s) => s,
        Err((code, msg)) => {
            reject_inbound_channel(&mut send, &mut recv, &code, &msg).await;
            drop(guard);
            return;
        }
    };

    let listener_slot = match listener.try_acquire_slot() {
        Ok(s) => s,
        Err((code, msg)) => {
            reject_inbound_channel(&mut send, &mut recv, code, &msg).await;
            drop(ch_slot);
            drop(guard);
            return;
        }
    };

    let Some(channel_id) = peer.channels.allocate_channel_id() else {
        reject_inbound_channel(
            &mut send,
            &mut recv,
            STREAM_ERR_TOO_MANY,
            "exhausted channel IDs on connection",
        )
        .await;
        drop(listener_slot);
        drop(ch_slot);
        drop(guard);
        return;
    };

    let uses_split = req.uses_split_fds();
    let max_dgram = usable_datagram_payload(&peer.conn);
    let _ = send.set_priority(priority_for_capability(&req.capability, uses_split));

    let reply = DpChannelOpenReply::ok(
        channel_id,
        max_dgram,
        req.mode,
        uses_split,
        listener.spec.meta.clone(),
    );
    // Validate serialized reply size (`<= MAX_PREAMBLE_LINE`) BEFORE creating
    // socketpairs or delivering FDs to the listener (`M1`).
    match serde_json::to_vec(&reply) {
        Ok(b) if b.len() < MAX_PREAMBLE_LINE => {}
        Ok(b) => {
            reject_inbound_channel(
                &mut send,
                &mut recv,
                STREAM_ERR_BAD_REQUEST,
                &format!(
                    "channel open reply ({} bytes) exceeds {MAX_PREAMBLE_LINE}-byte preamble limit",
                    b.len() + 1
                ),
            )
            .await;
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }
        Err(e) => {
            reject_inbound_channel(
                &mut send,
                &mut recv,
                STREAM_ERR_BAD_REQUEST,
                &format!("encoding channel open reply: {e}"),
            )
            .await;
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }
    }
    let notice = ListenerAcceptNotice {
        caller: verified_caller.clone(),
        capability: req.capability.clone(),
        channel_id,
        mode: req.mode,
        paired_control: uses_split,
        framing: req.framing,
        max_datagram_payload: max_dgram,
        meta: req.meta.clone(),
    };

    if !uses_split {
        let (busd_stream, app_stream) = match make_busd_app_pair() {
            Ok(p) => p,
            Err(e) => {
                reject_inbound_channel(
                    &mut send,
                    &mut recv,
                    STREAM_ERR_REFUSED,
                    &format!("creating channel socketpair: {e}"),
                )
                .await;
                drop(listener_slot);
                drop(ch_slot);
                drop(guard);
                return;
            }
        };

        if let Err(msg) = listener.deliver(&notice, vec![app_stream]).await {
            reject_inbound_channel(&mut send, &mut recv, STREAM_ERR_NOT_FOUND, &msg).await;
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }

        if write_channel_open_reply(&mut send, &reply).await.is_err() {
            let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
            let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }

        peer.endpoint
            .audit_channel_open(&verified_caller, &req.capability, req.mode);
        let cancel = peer.endpoint.shutdown_tx.subscribe();
        let outcome = bridge_stream(
            BridgeRole::Target,
            busd_stream,
            send,
            recv,
            Vec::new(),
            leftover,
            Some(cancel),
        )
        .await;
        peer.endpoint.audit_channel_close(
            &verified_caller,
            &req.capability,
            req.mode,
            outcome.reason.as_str(),
            opened_at.elapsed(),
        );
        drop(listener_slot);
        drop(ch_slot);
        drop(guard);
        return;
    }

    // Split `(ctrl_fd, data_fd)` target acceptance.
    let (ctrl_busd, ctrl_app) = match make_busd_app_pair() {
        Ok(p) => p,
        Err(e) => {
            reject_inbound_channel(
                &mut send,
                &mut recv,
                STREAM_ERR_REFUSED,
                &format!("creating ctrl_fd socketpair: {e}"),
            )
            .await;
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }
    };
    let (data_busd, data_app) = match make_busd_app_pair() {
        Ok(p) => p,
        Err(e) => {
            reject_inbound_channel(
                &mut send,
                &mut recv,
                STREAM_ERR_REFUSED,
                &format!("creating data_fd socketpair: {e}"),
            )
            .await;
            drop(listener_slot);
            drop(ch_slot);
            drop(guard);
            return;
        }
    };

    let (inbound_tx, inbound_rx) = mpsc::channel::<ChannelInboundEvent>(64);
    if !peer.channels.register(channel_id, inbound_tx) {
        reject_inbound_channel(
            &mut send,
            &mut recv,
            STREAM_ERR_TOO_MANY,
            "channel_id allocation collision",
        )
        .await;
        drop(listener_slot);
        drop(ch_slot);
        drop(guard);
        return;
    }

    if let Err(msg) = listener.deliver(&notice, vec![ctrl_app, data_app]).await {
        peer.channels.unregister(channel_id);
        reject_inbound_channel(&mut send, &mut recv, STREAM_ERR_NOT_FOUND, &msg).await;
        drop(listener_slot);
        drop(ch_slot);
        drop(guard);
        return;
    }

    if write_channel_open_reply(&mut send, &reply).await.is_err() {
        peer.channels.unregister(channel_id);
        let _ = send.reset(VarInt::from_u32(ERR_BRIDGE_ERROR));
        let _ = recv.stop(VarInt::from_u32(ERR_BRIDGE_ERROR));
        drop(listener_slot);
        drop(ch_slot);
        drop(guard);
        return;
    }

    peer.endpoint
        .audit_channel_open(&verified_caller, &req.capability, req.mode);

    let ep_shutdown = peer.endpoint.shutdown_tx.subscribe();
    let (ch_cancel_tx, ch_cancel_rx) = watch::channel(false);
    let pump_params = SplitChannelPumpParams {
        channel_id,
        capability: req.capability.clone(),
        max_bandwidth_bps: req.max_bandwidth_bps,
        max_msg_bytes: req.max_msg_bytes,
    };
    let conn_for_data = peer.conn.clone();
    let ep_shut_data = ep_shutdown.clone();
    let data_task = tokio::spawn(async move {
        run_split_channel_data_fd_pump(
            pump_params,
            data_busd,
            conn_for_data,
            inbound_rx,
            ch_cancel_rx,
            ep_shut_data,
        )
        .await;
    });

    let outcome = bridge_stream(
        BridgeRole::Target,
        ctrl_busd,
        send,
        recv,
        Vec::new(),
        leftover,
        Some(ep_shutdown),
    )
    .await;

    let _ = ch_cancel_tx.send(true);
    peer.channels.unregister(channel_id);
    let _ = data_task.await;

    peer.endpoint.audit_channel_close(
        &verified_caller,
        &req.capability,
        req.mode,
        outcome.reason.as_str(),
        opened_at.elapsed(),
    );
    drop(listener_slot);
    drop(ch_slot);
    drop(guard);
}

/// Creates a Unix socketpair where `busd`'s end is non-blocking (`tokio::net::UnixStream`)
/// and the app-facing end passed via `SCM_RIGHTS` remains blocking (`std::os::unix::net::UnixStream`),
/// matching what blocking consumers (Stage `RemoteMediaProvider`, `RemoteSceneBridge`, CLI) expect.
fn make_busd_app_pair() -> io::Result<(UnixStream, std::os::unix::net::UnixStream)> {
    let (busd_std, app_std) = std::os::unix::net::UnixStream::pair()?;
    busd_std.set_nonblocking(true)?;
    let busd_tokio = UnixStream::from_std(busd_std)?;
    Ok((busd_tokio, app_std))
}

/// Best-effort kernel UDP `SO_RCVBUF`/`SO_SNDBUF` sizing (`4 MiB` desktop / `512 KiB` edge).
///
/// Linux silently clamps `setsockopt` to `net.core.{r,w}mem_max` (and reports `2 * effective`
/// from `getsockopt`), whereas macOS/BSD can return `ENOBUFS` above `kern.ipc.maxsockbuf`.
/// Stepping down a fallback ladder and logging when clamped keeps both platforms safe without
/// ever failing endpoint startup.
pub(crate) fn configure_udp_socket_buffers(
    sock: &UdpSocket,
    target_bytes: usize,
) -> UdpSocketBuffers {
    let fd = sock.as_raw_fd();
    let rcv = set_udp_socket_buf_best_effort(fd, libc::SO_RCVBUF, "SO_RCVBUF", target_bytes);
    let snd = set_udp_socket_buf_best_effort(fd, libc::SO_SNDBUF, "SO_SNDBUF", target_bytes);
    (rcv, snd)
}

fn set_udp_socket_buf_best_effort(
    fd: std::os::fd::RawFd,
    opt: libc::c_int,
    opt_name: &str,
    target_bytes: usize,
) -> Option<usize> {
    let fallbacks = [target_bytes, 2 * 1024 * 1024, 1024 * 1024, 512 * 1024];
    let mut prev_tried = usize::MAX;
    for size in fallbacks {
        if size == 0 || size > target_bytes || size >= prev_tried {
            continue;
        }
        prev_tried = size;
        let val = size.min(libc::c_int::MAX as usize) as libc::c_int;
        // SAFETY: `fd` is an open owned UDP socket and `val` is a valid `c_int`.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                (&raw const val).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            break;
        }
    }

    let mut actual: libc::c_int = 0;
    let mut opt_len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `fd` is an open owned UDP socket and `actual`/`opt_len` are valid out-params.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            (&raw mut actual).cast(),
            &raw mut opt_len,
        )
    };
    if rc != 0 || actual < 0 {
        tracing::debug!(
            option = opt_name,
            requested_bytes = target_bytes,
            error = %io::Error::last_os_error(),
            "data plane UDP getsockopt failed after buffer sizing"
        );
        return None;
    }
    let actual_bytes = actual as usize;
    // Linux doubles `SO_RCVBUF`/`SO_SNDBUF` in `getsockopt` to account for `sk_buff` overhead.
    #[cfg(target_os = "linux")]
    let effective_bytes = actual_bytes / 2;
    #[cfg(not(target_os = "linux"))]
    let effective_bytes = actual_bytes;

    if effective_bytes < target_bytes {
        tracing::info!(
            option = opt_name,
            requested_bytes = target_bytes,
            actual_bytes,
            effective_bytes,
            "data plane UDP socket buffer clamped below target by OS"
        );
    } else {
        tracing::debug!(
            option = opt_name,
            requested_bytes = target_bytes,
            actual_bytes,
            "configured data plane UDP socket buffer"
        );
    }
    Some(actual_bytes)
}

fn bind_udp_socket(
    addr: SocketAddr,
    buf_bytes: usize,
) -> io::Result<(UdpSocket, UdpSocketBuffers)> {
    let sock = if addr.is_ipv6()
        && addr.ip().is_unspecified()
        && let Ok(sock) = bind_dual_stack_ipv6(addr)
    {
        sock
    } else {
        UdpSocket::bind(addr)?
    };
    let bufs = configure_udp_socket_buffers(&sock, buf_bytes);
    Ok((sock, bufs))
}

fn bind_ephemeral_udp_socket(buf_bytes: usize) -> io::Result<(UdpSocket, UdpSocketBuffers)> {
    let v6_any = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0));
    let sock = if let Ok(sock) = bind_dual_stack_ipv6(v6_any) {
        sock
    } else {
        UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))?
    };
    let bufs = configure_udp_socket_buffers(&sock, buf_bytes);
    Ok((sock, bufs))
}

fn bind_dual_stack_ipv6(addr: SocketAddr) -> io::Result<UdpSocket> {
    use std::os::fd::FromRawFd;
    // SAFETY: creating an AF_INET6/SOCK_DGRAM UDP socket with FD_CLOEXEC.
    let raw = unsafe { libc::socket(libc::AF_INET6, libc::SOCK_DGRAM, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: freshly created valid socket fd.
    let sock = unsafe { UdpSocket::from_raw_fd(raw) };
    unsafe {
        let flags = libc::fcntl(sock.as_raw_fd(), libc::F_GETFD);
        if flags >= 0 {
            let _ = libc::fcntl(sock.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC);
        }
        let off: libc::c_int = 0;
        let _ = libc::setsockopt(
            sock.as_raw_fd(),
            libc::IPPROTO_IPV6,
            libc::IPV6_V6ONLY,
            (&raw const off).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
    let SocketAddr::V6(v6) = addr else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected IPv6 address",
        ));
    };
    let mut sin6: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
    sin6.sin6_family = libc::AF_INET6 as libc::sa_family_t;
    sin6.sin6_port = v6.port().to_be();
    sin6.sin6_addr.s6_addr = v6.ip().octets();
    // SAFETY: valid sockaddr_in6 struct bound on our owned socket fd.
    let rc = unsafe {
        libc::bind(
            sock.as_raw_fd(),
            (&raw const sin6).cast(),
            std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(sock)
}

async fn write_all_unix(sock: &UnixStream, buf: &[u8]) -> io::Result<()> {
    let mut off = 0usize;
    while off < buf.len() {
        sock.writable().await?;
        match sock.try_io(Interest::WRITABLE, || {
            #[cfg(target_os = "linux")]
            let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
            #[cfg(not(target_os = "linux"))]
            let flags = libc::MSG_DONTWAIT;
            // SAFETY: open connected socket fd and valid buffer slice.
            let n = unsafe {
                libc::send(
                    sock.as_raw_fd(),
                    buf[off..].as_ptr().cast(),
                    buf.len() - off,
                    flags,
                )
            };
            if n < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "viewer closed before ok reply",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Convenience helper for testing or simple target resolvers built from a closure.
pub fn target_resolver_fn<F, Fut>(f: F) -> Arc<dyn TargetResolver>
where
    F: Fn(String, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ResolvedTarget, StreamDialError>> + Send + 'static,
{
    struct FnResolver<F>(F);
    impl<F, Fut> TargetResolver for FnResolver<F>
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ResolvedTarget, StreamDialError>> + Send + 'static,
    {
        fn resolve(
            &self,
            verified_caller: String,
            service: String,
        ) -> Pin<Box<dyn Future<Output = Result<ResolvedTarget, StreamDialError>> + Send + '_>>
        {
            Box::pin((self.0)(verified_caller, service))
        }
    }
    Arc::new(FnResolver(f))
}

/// Convenience helper for building a [`NudgeSender`] from an async closure.
pub fn nudge_sender_fn<F, Fut>(f: F) -> Arc<dyn NudgeSender>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    struct FnNudge<F>(F);
    impl<F, Fut> NudgeSender for FnNudge<F>
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        fn send_nudge(
            &self,
            leaf_host: String,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + '_>> {
            Box::pin((self.0)(leaf_host))
        }
    }
    Arc::new(FnNudge(f))
}

// Re-export `STREAM_ERR_TOO_MANY` usage check helper in tests if needed.
#[allow(dead_code)]
const _: &str = STREAM_ERR_TOO_MANY;
