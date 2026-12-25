//! Caller-side dial gate, B2 open handshake, [`OpenedStream`], and [`StreamDialer`].

use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use zenoh::Wait;
use zenoh::query::ConsolidationMode;

use crate::client::{Conn, DEFAULT_RPC_TIMEOUT};
use crate::contract::{
    STREAM_DIR_C2S, STREAM_DIR_S2C, STREAM_WINDOW, StreamOpenReply, StreamOpenRequest,
    subject_stream_data, subject_stream_open, subject_stream_token, validate_host,
    validate_stream_service,
};
use crate::identity::{canonical_host, load_peers};
use crate::runtime::{Context, ContextError, block_on};

use super::channel::{PubMatch, RxState, declare_stream_publisher, declare_stream_subscriber};
use super::io::{StreamAbort, random_stream_id, wake_pipe};
use super::link_state::{LinkState, LinkSubscription};
use super::pump::{PumpParts, PumpRole, run_stream_pump};
use super::tracker::LinkTracker;
use super::{LinkFeedEvent, StreamDialError, StreamErrorCode};

/// Margin added to Zenoh's internal get timeout so our own [`Context`] deadline
/// decides first.
const OPEN_GET_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);

struct OutgoingGuard {
    tracker: Arc<LinkTracker>,
    target: String,
    stream_id: String,
    counted_pump: bool,
}

impl Drop for OutgoingGuard {
    fn drop(&mut self) {
        let mut st = self.tracker.state.lock().unwrap_or_else(|e| e.into_inner());
        if st
            .outgoing
            .remove(&self.target, &self.stream_id, self.counted_pump)
        {
            self.tracker.pumps_cv.notify_all();
        }
    }
}

/// An opened outgoing bus stream ready to bridge a local [`UnixStream`].
///
/// Dropping without calling [`OpenedStream::run_pump`] cleanly undeclares its
/// subscriber and `rmux/<caller>/stream/<id>` liveliness token and removes it
/// from [`LinkTracker`].
pub struct OpenedStream {
    parts: PumpParts,
    _guard: OutgoingGuard,
}

impl OpenedStream {
    /// Random stream identifier (`rmux/<caller>/stream/<id>`).
    pub fn stream_id(&self) -> &str {
        &self._guard.stream_id
    }

    /// Canonical target host name resolved when opening this stream.
    pub fn target_host(&self) -> &str {
        &self._guard.target
    }

    /// Runs the non-blocking credit-windowed byte pump on the current thread
    /// until EOF, `[FIN]`, `[RST]`, protocol error, liveliness `DELETE`, or shutdown.
    /// `initial_rx` carries any bytes already read from `local_sock` past the
    /// dial header line.
    pub fn run_pump(self, local_sock: UnixStream, initial_rx: Vec<u8>) -> &'static str {
        let _guard = self._guard;
        run_stream_pump(self.parts, local_sock, initial_rx)
    }

    /// Manually undeclares the per-stream liveliness token `rmux/<caller>/stream/<id>`
    /// while leaving the pump running (for tests verifying B3 token DELETE teardown).
    #[cfg(feature = "test-seams")]
    #[doc(hidden)]
    pub fn drop_stream_token_early(&mut self) {
        if let Some(mut tok) = self.parts.stream_token.take() {
            let _ = tok.undeclare();
        }
    }
}

struct OpenQuery<'a> {
    conn: &'a Conn,
    host: &'a str,
    open_key: &'a str,
    req_payload: Vec<u8>,
    deadline: Instant,
    abort: &'a StreamAbort,
    abort_ctx: &'a Context,
}

enum OpenQueryErr {
    Unanswered,
    Context(ContextError),
    ErrorReply(String),
}

impl LinkTracker {
    fn is_known_host_in_memory(st: &LinkState, host: &str) -> bool {
        st.alive_hosts.contains(host)
            || st.serves_stream_hosts.contains(host)
            || st.seen_hosts.contains(host)
            || st.known_hosts.contains(host)
    }

    fn canonical_host_disk(&self, raw_host: &str) -> String {
        match &self.bus_dir {
            Some(dir) => canonical_host(dir, &self.own_host, raw_host),
            None => raw_host.to_string(),
        }
    }

    /// Resolves `host` against in-memory liveliness / peer sets when `bus_dir`
    /// had no static `peers/*.json` entry (e.g. a transitive spoke learned from
    /// `rmux/*/alive` dialed in lowercase). Priority order: `alive_hosts`,
    /// `serves_stream_hosts`, `seen_hosts`, `known_hosts` (exact match before
    /// deterministic case-insensitive match within each set).
    fn resolve_host_in_memory(st: &LinkState, host: &str) -> String {
        for set in [
            &st.alive_hosts,
            &st.serves_stream_hosts,
            &st.seen_hosts,
            &st.known_hosts,
        ] {
            if set.contains(host) {
                return host.to_string();
            }
            if let Some(found) = set.iter().filter(|h| h.eq_ignore_ascii_case(host)).min() {
                return found.clone();
            }
        }
        host.to_string()
    }

    fn resolve_host_from_disk(&self, disk_host: String) -> String {
        if disk_host.is_empty()
            || disk_host.eq_ignore_ascii_case(&self.own_host)
            || validate_host(&disk_host).is_err()
        {
            return disk_host;
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::resolve_host_in_memory(&st, &disk_host)
    }

    /// Returns a link-wait error code only when `LinkTracker`'s own gate
    /// currently considers `host` down or not ready (meaning a `watch_links`
    /// transition backs waiting for it). Returns `None` when `bus_up`,
    /// `alive`, and `serves_stream` are all true and the tracker is not
    /// stopping.
    fn gate_down_code(&self, host: &str) -> Option<StreamErrorCode> {
        if self.stop_ctx.is_done() {
            return Some(StreamErrorCode::BusDown);
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.bus_up {
            Some(StreamErrorCode::BusDown)
        } else if !st.alive_hosts.contains(host) {
            Some(StreamErrorCode::HostOffline)
        } else if !st.serves_stream_hosts.contains(host) {
            Some(StreamErrorCode::NotReady)
        } else {
            None
        }
    }

    /// Clamps non-gate failures (local resource/Zenoh setup errors or remote
    /// `StreamOpenReply` rejections) to `LinkTracker`'s gate state. While the
    /// gate still shows `host` alive and serving, link-wait codes (`BusDown`,
    /// `HostOffline`, `NotReady`) map to [`StreamErrorCode::Refused`] so
    /// callers fail loud with `message` rather than parking on a `watch_links`
    /// transition that will not arrive. In the narrow race where `op_conn`
    /// fails or a stopping remote target replies before `alive_conn` processes
    /// the corresponding bus-down or liveliness-`DELETE` event, this
    /// deliberately accepts failing loud with `Refused` over risking an
    /// unbounded wait.
    pub(super) fn clamp_error_to_gate(
        &self,
        host: &str,
        code: StreamErrorCode,
        message: impl Into<String>,
    ) -> StreamDialError {
        let final_code = match code {
            StreamErrorCode::BusDown | StreamErrorCode::HostOffline | StreamErrorCode::NotReady => {
                self.gate_down_code(host)
                    .unwrap_or(StreamErrorCode::Refused)
            }
            other => other,
        };
        StreamDialError::new(final_code, message)
    }

    fn unknown_host_error(&self, host: &str) -> StreamDialError {
        let trusted = self.bus_dir.as_deref().is_some_and(|dir| {
            load_peers(dir)
                .unwrap_or_default()
                .iter()
                .any(|p| p.host.eq_ignore_ascii_case(host))
        });
        if trusted {
            StreamDialError::new(
                StreamErrorCode::HostOffline,
                format!("host {host} is offline"),
            )
        } else {
            StreamDialError::new(StreamErrorCode::NoHost, format!("unknown host {host:?}"))
        }
    }

    /// Checks B1 readiness (`bus_up`, known host, `alive`, `serves/stream`)
    /// without opening a Zenoh stream yet, returning `(canonical_host,
    /// Ok(peer_serves_dp))` when the host is ready to dial.
    pub fn check_dial_gate(
        &self,
        raw_host: &str,
        service: &str,
    ) -> (String, Result<bool, StreamDialError>) {
        let disk_host = self.canonical_host_disk(raw_host);
        if let Err(e) = validate_host(&disk_host) {
            return (
                disk_host,
                Err(StreamDialError::new(
                    StreamErrorCode::NoHost,
                    format!("{e:#}"),
                )),
            );
        }
        if disk_host.eq_ignore_ascii_case(&self.own_host) {
            return (
                disk_host.clone(),
                Err(StreamDialError::new(
                    StreamErrorCode::Local,
                    format!(
                        "host {disk_host} is this bus's own host: dial the termd socket directly"
                    ),
                )),
            );
        }
        if let Err(e) = validate_stream_service(service) {
            return (
                disk_host,
                Err(StreamDialError::new(
                    StreamErrorCode::BadRequest,
                    format!("{e:#}"),
                )),
            );
        }
        let (host, gate): (String, Result<bool, Option<StreamDialError>>) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let host = Self::resolve_host_in_memory(&st, &disk_host);
            let gate = if !st.bus_up || st.conn.is_none() {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                )))
            } else if !Self::is_known_host_in_memory(&st, &host) {
                Err(None)
            } else if !st.alive_hosts.contains(&host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} is offline"),
                )))
            } else if !st.serves_stream_hosts.contains(&host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} is not advertising serves/stream yet"),
                )))
            } else {
                Ok(st.serves_dp_hosts.contains(&host))
            };
            (host, gate)
        };
        let res = match gate {
            Ok(serves_dp) => Ok(serves_dp),
            Err(Some(e)) => Err(e),
            Err(None) => Err(self.unknown_host_error(&host)),
        };
        (host, res)
    }

    /// Opens a remote byte stream to `(raw_host, service)` following strict
    /// B1 readiness checks and B2 open ordering, also returning the canonical
    /// target host resolved once from `bus_dir` and live in-memory host sets
    /// so callers do not re-read peer files on disk for logging.
    pub fn open_with_host(
        self: &Arc<Self>,
        raw_host: &str,
        service: &str,
    ) -> (String, Result<OpenedStream, StreamDialError>) {
        let disk_host = self.canonical_host_disk(raw_host);
        let host = self.resolve_host_from_disk(disk_host);
        let res = self.open_resolved(&host, service);
        (host, res)
    }

    /// Opens a remote byte stream to `(raw_host, service)` following strict
    /// B1 readiness checks and B2 open ordering.
    ///
    /// Returns [`StreamErrorCode::Local`] if `raw_host` resolves to this bus's
    /// own host (local callers dial their termd socket directly),
    /// [`StreamErrorCode::NotReady`] if the host is `alive` without
    /// `serves/stream`, and [`StreamErrorCode::Timeout`] if the one-shot open
    /// query or subscriber matching wait expires while the link stays up.
    pub fn open(
        self: &Arc<Self>,
        raw_host: &str,
        service: &str,
    ) -> Result<OpenedStream, StreamDialError> {
        self.open_with_host(raw_host, service).1
    }

    fn resolve_dial_conn(&self, host: &str) -> Result<Conn, StreamDialError> {
        // B1 readiness gate: check bus_up, known host, alive, and serves/stream.
        // Keep `load_peers` disk I/O strictly outside the `LinkState` lock (Nit 4).
        let gate: Result<Conn, Option<StreamDialError>> = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(conn) = st.conn.clone() else {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus is not connected",
                ));
            };
            if !Self::is_known_host_in_memory(&st, host) {
                Err(None)
            } else if !st.alive_hosts.contains(host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} is offline"),
                )))
            } else if !st.serves_stream_hosts.contains(host) {
                Err(Some(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} is not advertising serves/stream yet"),
                )))
            } else {
                Ok(conn)
            }
        };
        match gate {
            Ok(c) => Ok(c),
            Err(Some(e)) => Err(e),
            Err(None) => Err(self.unknown_host_error(host)),
        }
    }

    fn send_open_query(&self, q: OpenQuery<'_>) -> Result<Vec<u8>, StreamDialError> {
        let host = q.host;
        let rem = q.deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(StreamDialError::new(
                StreamErrorCode::Timeout,
                format!("stream open to {host} timed out before sending query"),
            ));
        }
        let replies = q
            .conn
            .session()
            .get(q.open_key)
            .payload(q.req_payload)
            .consolidation(ConsolidationMode::None)
            .timeout(rem.saturating_add(OPEN_GET_TIMEOUT_MARGIN))
            .wait()
            .map_err(|e| {
                self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e}"))
            })?;

        let (query_ctx, query_cancel) = Context::with_timeout(q.abort_ctx, rem);
        let reply_bytes = block_on(async {
            let mut err_reply: Option<String> = None;
            loop {
                tokio::select! {
                    biased;
                    cerr = query_ctx.done() => return Err(OpenQueryErr::Context(cerr)),
                    r = replies.recv_async() => match r {
                        Ok(reply) => match reply.result() {
                            Ok(sample) => return Ok(sample.payload().to_bytes().into_owned()),
                            Err(e) => {
                                err_reply = Some(
                                    String::from_utf8_lossy(&e.payload().to_bytes()).into_owned(),
                                );
                            }
                        },
                        Err(_) => {
                            return Err(match err_reply {
                                Some(m) => OpenQueryErr::ErrorReply(m),
                                None => OpenQueryErr::Unanswered,
                            });
                        }
                    },
                }
            }
        });
        query_cancel.cancel();

        match reply_bytes {
            Ok(b) => Ok(b),
            Err(OpenQueryErr::Unanswered) => {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if !st.bus_up {
                    return Err(StreamDialError::new(
                        StreamErrorCode::BusDown,
                        "local bus disconnected",
                    ));
                }
                if !st.alive_hosts.contains(host) {
                    return Err(StreamDialError::new(
                        StreamErrorCode::HostOffline,
                        format!("host {host} is offline"),
                    ));
                }
                if !st.serves_stream_hosts.contains(host) {
                    return Err(StreamDialError::new(
                        StreamErrorCode::NotReady,
                        format!("host {host} stopped advertising serves/stream"),
                    ));
                }
                Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!("host {host} did not answer stream open (ACL or --remote-ops)"),
                ))
            }
            Err(OpenQueryErr::Context(ContextError::DeadlineExceeded)) => {
                Err(StreamDialError::new(
                    StreamErrorCode::Timeout,
                    format!(
                        "host {host} did not answer stream open within {}s",
                        self.open_timeout.as_secs()
                    ),
                ))
            }
            Err(OpenQueryErr::Context(ContextError::Canceled)) => {
                let code = if self.stop_ctx.is_done() || q.abort.reason() == "bus_down" {
                    StreamErrorCode::BusDown
                } else {
                    StreamErrorCode::HostOffline
                };
                Err(StreamDialError::new(
                    code,
                    format!("stream open to {host} aborted: {}", q.abort.reason()),
                ))
            }
            Err(OpenQueryErr::ErrorReply(m)) => {
                Err(StreamDialError::new(StreamErrorCode::Refused, m))
            }
        }
    }

    fn open_resolved(
        self: &Arc<Self>,
        host: &str,
        service: &str,
    ) -> Result<OpenedStream, StreamDialError> {
        if let Err(e) = validate_host(host) {
            return Err(StreamDialError::new(
                StreamErrorCode::NoHost,
                format!("{e:#}"),
            ));
        }
        if host.eq_ignore_ascii_case(&self.own_host) {
            return Err(StreamDialError::new(
                StreamErrorCode::Local,
                format!("host {host} is this bus's own host: dial the termd socket directly"),
            ));
        }
        if let Err(e) = validate_stream_service(service) {
            return Err(StreamDialError::new(
                StreamErrorCode::BadRequest,
                format!("{e:#}"),
            ));
        }

        let conn = self.resolve_dial_conn(host)?;

        let caller = conn.caller().to_string();
        let stream_id = random_stream_id().map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        let (wake_rd, wake_tx) = wake_pipe().map_err(|e| {
            self.clamp_error_to_gate(
                host,
                StreamErrorCode::BusDown,
                format!("allocating wake pipe: {e}"),
            )
        })?;
        let (abort, abort_ctx) = StreamAbort::new(&self.stop_ctx, wake_tx.clone());
        let rx_state = RxState::new(self.window, wake_tx.clone());

        let c2s_key = subject_stream_data(host, &caller, &stream_id, STREAM_DIR_C2S);
        let s2c_key = subject_stream_data(host, &caller, &stream_id, STREAM_DIR_S2C);
        let token_key = subject_stream_token(&caller, &stream_id);
        let open_key = subject_stream_open(host, &caller);

        // Register outgoing stream BEFORE sending open query so a target `alive`
        // DELETE or local bus drop mid-handshake cancels `abort_ctx` immediately.
        let guard = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !st.bus_up {
                return Err(StreamDialError::new(
                    StreamErrorCode::BusDown,
                    "local bus disconnected",
                ));
            }
            if !st.alive_hosts.contains(host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::HostOffline,
                    format!("host {host} went offline"),
                ));
            }
            if !st.serves_stream_hosts.contains(host) {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    format!("host {host} stopped advertising serves/stream"),
                ));
            }
            st.outgoing.register(
                host,
                &stream_id,
                abort.clone(),
                #[cfg(feature = "test-seams")]
                Arc::clone(&rx_state),
            );
            OutgoingGuard {
                tracker: Arc::clone(self),
                target: host.to_string(),
                stream_id: stream_id.clone(),
                counted_pump: true,
            }
        };

        let open_deadline = Instant::now() + self.open_timeout;

        // B2 step 1: declare `s2c` subscriber, `c2s` publisher (with matching
        // listener), and `rmux/<caller>/stream/<id>` token, then flush router
        // BEFORE sending the open query.
        let s2c_sub =
            declare_stream_subscriber(&conn, &s2c_key, Arc::clone(&rx_state)).map_err(|e| {
                self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
            })?;
        let c2s_pub = declare_stream_publisher(&conn, &c2s_key).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        let mut pub_match = PubMatch::attach(&c2s_pub, wake_tx).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        rx_state.notify_on_peer_terminal(pub_match.terminal_notifier());
        let stream_token = conn.declare_alive(&token_key).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;
        conn.flush_timeout(self.open_timeout).map_err(|e| {
            self.clamp_error_to_gate(host, StreamErrorCode::BusDown, format!("{e:#}"))
        })?;

        // B2 step 2: send one-shot open query bounded by `self.open_timeout`.
        let req_payload = serde_json::to_vec(&StreamOpenRequest {
            service: service.to_string(),
            stream_id: stream_id.clone(),
            init_window: self.window,
        })
        .map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::BadRequest,
                format!("encoding stream open request: {e}"),
            )
        })?;

        let raw_reply = self.send_open_query(OpenQuery {
            conn: &conn,
            host,
            open_key: &open_key,
            req_payload,
            deadline: open_deadline,
            abort: &abort,
            abort_ctx: &abort_ctx,
        })?;

        let reply: StreamOpenReply = serde_json::from_slice(&raw_reply).map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::Refused,
                format!("invalid stream open reply from {host}: {e}"),
            )
        })?;
        if !reply.ok {
            let msg = if reply.message.is_empty() {
                format!("host {host} refused stream open ({})", reply.code)
            } else {
                reply.message
            };
            return Err(self.clamp_error_to_gate(host, StreamErrorCode::parse(&reply.code), msg));
        }
        if reply.init_window == 0 || reply.init_window > STREAM_WINDOW {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!(
                    "host {host} returned invalid init_window {}",
                    reply.init_window
                ),
            ));
        }

        // B2 step 3: confirm target's `c2s` subscriber is routed to us before
        // returning ok / publishing `DATA` (0 extra wait when already present;
        // closes 2-hop Reply overtaking DeclareSubscriber).
        let rem2 = open_deadline.saturating_duration_since(Instant::now());
        let (match_ctx, match_cancel) = Context::with_timeout(&abort_ctx, rem2);
        let match_res = pub_match.wait_matched(&match_ctx);
        match_cancel.cancel();
        if let Err(cerr) = match_res {
            return Err(match cerr {
                ContextError::DeadlineExceeded => StreamDialError::new(
                    StreamErrorCode::Timeout,
                    format!("timed out waiting for {host} c2s subscriber match"),
                ),
                ContextError::Canceled => {
                    let code = if self.stop_ctx.is_done() || abort.reason() == "bus_down" {
                        StreamErrorCode::BusDown
                    } else {
                        StreamErrorCode::HostOffline
                    };
                    StreamDialError::new(
                        code,
                        format!("stream open to {host} aborted: {}", abort.reason()),
                    )
                }
            });
        }

        Ok(OpenedStream {
            parts: PumpParts {
                role: PumpRole::Caller,
                tx_pub: c2s_pub,
                pub_match,
                _rx_sub: s2c_sub,
                stream_token: Some(stream_token),
                rx_state,
                wake_rd,
                abort,
                abort_ctx,
                peer_init_window: reply.init_window.min(STREAM_WINDOW),
                rx_window_limit: self.window,
                #[cfg(test)]
                loop_iters: None,
                #[cfg(test)]
                on_drain_mid: None,
                #[cfg(any(test, feature = "test-seams"))]
                suppress_rst: None,
            },
            _guard: guard,
        })
    }
}

/// Convenience wrapper running a [`LinkTracker`] on one live bus session (used
/// by tests and single-session callers).
pub struct StreamDialer {
    tracker: Arc<LinkTracker>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl StreamDialer {
    /// Starts a [`LinkTracker`] on paired connections `(alive_conn, op_conn)`
    /// and waits until the liveliness subscription is attached and flushed.
    pub fn start(
        own_host: impl Into<String>,
        bus_dir: Option<PathBuf>,
        alive_conn: Conn,
        op_conn: Conn,
    ) -> anyhow::Result<Self> {
        Self::start_with_options(
            own_host,
            bus_dir,
            STREAM_WINDOW,
            DEFAULT_RPC_TIMEOUT,
            alive_conn,
            op_conn,
        )
    }

    pub fn start_with_options(
        own_host: impl Into<String>,
        bus_dir: Option<PathBuf>,
        window: u32,
        open_timeout: Duration,
        alive_conn: Conn,
        op_conn: Conn,
    ) -> anyhow::Result<Self> {
        let tracker = LinkTracker::with_options(own_host, bus_dir, window, open_timeout);
        let ready = tracker.subscribe_links();
        let tracker_cl = Arc::clone(&tracker);
        let thread = std::thread::Builder::new()
            .name("bus-stream-links".to_string())
            .spawn(move || {
                let _ = tracker_cl.run_session(alive_conn, op_conn, &Context::background());
            })
            .map_err(|e| anyhow::anyhow!("spawning stream link tracker: {e}"))?;

        // Wait (event-driven, zero sleeps) for `Bus { up: true }` from `run_session`.
        while let Some(ev) = ready.recv() {
            if ev == (LinkFeedEvent::Bus { up: true }) {
                break;
            }
        }
        drop(ready);

        Ok(Self {
            tracker,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub fn tracker(&self) -> &Arc<LinkTracker> {
        &self.tracker
    }

    pub fn open(&self, host: &str, service: &str) -> Result<OpenedStream, StreamDialError> {
        self.tracker.open(host, service)
    }

    pub fn subscribe_links(&self) -> LinkSubscription {
        self.tracker.subscribe_links()
    }

    pub fn stop(&self) {
        self.tracker.stop();
        if let Some(t) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = t.join();
        }
    }
}

impl Drop for StreamDialer {
    fn drop(&mut self) {
        self.stop();
    }
}
