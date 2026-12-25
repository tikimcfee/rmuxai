//! Hardened, Tokio-free blocking Unix-socket clients for `<bus_dir>/data.sock`
//! and `<bus_dir>/stream.sock`, plus canonical `<bus_dir>` resolution.
//!
//! Every connection enforces:
//! 1. Hardened `O_NOFOLLOW` + `fstat` + ancestor-walk `0700` parent check via
//!    [`rmux_ipc::check_socket_parent`].
//! 2. Kernel peer-UID verification (`SO_PEERCRED` / `getpeereid`) via
//!    [`rmux_ipc::verify_peer_euid`].
//! 3. One shared wall-clock deadline across write + reply read, with strict
//!    `<= 4096 B` line bounds, zero over-reading past `\n`, multi-chunk
//!    `SCM_RIGHTS` reassembly (`read_line_with_fds_deadline`), and zero leaked
//!    socket timeouts on returned streams.

use std::fmt;
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rmux_ipc::{
    check_socket_parent, current_euid, read_line_exact_deadline, read_line_exact_deadline_or_stop,
    read_line_with_fds_deadline, verify_peer_euid, write_all_deadline,
};

use crate::envelope::{
    DataChannelFraming, DataChannelMode, DataSockReq, DpChannelOpenReply, ListenerAcceptNotice,
    MAX_PREAMBLE_LINE, StreamDialError, StreamErrorCode, StreamOpenReply, StreamSockReq,
    data_socket_path, stream_socket_path, validate_capability, validate_stream_service,
};

/// Default wall-clock ceiling for a local `data.sock` or `stream.sock` handshake.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Canonical `<bus_dir>` resolution shared by `rmuxai` tools, `g3d-desk`, Stage,
/// and edge clients:
/// 1. Explicit `bus_dir` override (if non-empty).
/// 2. `RMUXAI_BUS_DIR` environment variable (if non-empty).
/// 3. `<agent_program parent>/.rmuxai/bus` (when `agent_program` is absolute).
/// 4. `$HOME/.local/bin/.rmuxai/bus`.
#[must_use]
pub fn resolve_bus_dir(explicit: Option<&Path>, agent_program: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit.filter(|p| !p.as_os_str().is_empty()) {
        return Some(p.to_path_buf());
    }
    if let Ok(env_dir) = std::env::var("RMUXAI_BUS_DIR") {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    if let Some(parent) = agent_program
        .filter(|p| p.is_absolute())
        .and_then(Path::parent)
        .filter(|p| !p.as_os_str().is_empty())
    {
        return Some(parent.join(".rmuxai/bus"));
    }
    let home = std::env::var_os("HOME").filter(|h| !h.is_empty())?;
    Some(PathBuf::from(home).join(".local/bin/.rmuxai/bus"))
}

/// Resolves `<bus_dir>/data.sock` using an explicit socket path, `RMUXAI_DATA_SOCK`,
/// or [`resolve_bus_dir`].
#[must_use]
pub fn resolve_data_socket(
    explicit_socket: Option<&Path>,
    agent_program: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(p) = explicit_socket.filter(|p| !p.as_os_str().is_empty()) {
        return Some(p.to_path_buf());
    }
    if let Ok(env_sock) = std::env::var("RMUXAI_DATA_SOCK") {
        let trimmed = env_sock.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    resolve_bus_dir(None, agent_program).map(|dir| data_socket_path(&dir))
}

/// Resolves `<bus_dir>/stream.sock` using an explicit socket path or [`resolve_bus_dir`].
#[must_use]
pub fn resolve_stream_socket(
    explicit_socket: Option<&Path>,
    agent_program: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(p) = explicit_socket.filter(|p| !p.as_os_str().is_empty()) {
        return Some(p.to_path_buf());
    }
    resolve_bus_dir(None, agent_program).map(|dir| stream_socket_path(&dir))
}

/// Error returned by [`DataSockClient`] / [`DataSockListener::register`].
#[derive(Debug, thiserror::Error)]
pub enum DataSockError {
    #[error("invalid data.sock request: {0}")]
    InvalidRequest(String),
    #[error("unsafe socket parent for {}: {source}", path.display())]
    UnsafeParent { path: PathBuf, source: io::Error },
    #[error("connecting to data.sock {}: {source}", path.display())]
    Connect { path: PathBuf, source: io::Error },
    #[error("peer UID verification failed for {}: {source}", path.display())]
    PeerUid { path: PathBuf, source: io::Error },
    #[error("data.sock I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid data.sock JSON reply: {0}")]
    Json(String),
    #[error("data.sock rejected request ({code}): {message}")]
    Rejected { code: String, message: String },
    #[error("data.sock returned {got} FDs (expected {expected})")]
    WrongFdCount { expected: usize, got: usize },
}

/// Parameters for opening a remote `data.sock` channel.
#[derive(Debug, Clone)]
pub struct DataOpenParams {
    pub host: String,
    pub capability: String,
    pub mode: DataChannelMode,
    pub paired_control: bool,
    pub framing: DataChannelFraming,
    pub max_bandwidth_bps: Option<u64>,
    pub max_msg_bytes: Option<u32>,
    pub meta: Option<serde_json::Value>,
}

impl DataOpenParams {
    #[must_use]
    pub fn reliable(host: impl Into<String>, capability: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            capability: capability.into(),
            mode: DataChannelMode::ReliableStream,
            paired_control: false,
            framing: DataChannelFraming::Raw,
            max_bandwidth_bps: None,
            max_msg_bytes: None,
            meta: None,
        }
    }

    #[must_use]
    pub fn split(
        host: impl Into<String>,
        capability: impl Into<String>,
        mode: DataChannelMode,
    ) -> Self {
        Self {
            host: host.into(),
            capability: capability.into(),
            mode,
            paired_control: true,
            framing: DataChannelFraming::Raw,
            max_bandwidth_bps: None,
            max_msg_bytes: None,
            meta: None,
        }
    }
}

/// Parameters for registering a capability listener on `<bus_dir>/data.sock`.
#[derive(Debug, Clone)]
pub struct DataListenParams {
    pub capability: String,
    pub modes: Vec<DataChannelMode>,
    pub paired_control: Option<bool>,
    pub max_channels: Option<usize>,
    pub allow_hosts: Option<Vec<String>>,
    pub meta: Option<serde_json::Value>,
}

impl DataListenParams {
    #[must_use]
    pub fn reliable(capability: impl Into<String>) -> Self {
        Self {
            capability: capability.into(),
            modes: vec![DataChannelMode::ReliableStream],
            paired_control: Some(false),
            max_channels: None,
            allow_hosts: None,
            meta: None,
        }
    }

    #[must_use]
    pub fn split(
        capability: impl Into<String>,
        modes: Vec<DataChannelMode>,
        max_channels: Option<usize>,
    ) -> Self {
        Self {
            capability: capability.into(),
            modes,
            paired_control: Some(true),
            max_channels,
            allow_hosts: None,
            meta: None,
        }
    }
}

fn connect_verified_socket(socket_path: &Path) -> Result<UnixStream, DataSockError> {
    let uid = current_euid();
    check_socket_parent(socket_path, uid).map_err(|source| DataSockError::UnsafeParent {
        path: socket_path.to_path_buf(),
        source,
    })?;
    let stream = UnixStream::connect(socket_path).map_err(|source| DataSockError::Connect {
        path: socket_path.to_path_buf(),
        source,
    })?;
    if let Err(source) = verify_peer_euid(&stream) {
        let _ = stream.shutdown(Shutdown::Both);
        return Err(DataSockError::PeerUid {
            path: socket_path.to_path_buf(),
            source,
        });
    }
    Ok(stream)
}

fn encode_json_line<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, DataSockError> {
    let mut line = serde_json::to_vec(value)
        .map_err(|e| DataSockError::InvalidRequest(format!("encode JSON: {e}")))?;
    if line.len() + 1 > MAX_PREAMBLE_LINE {
        return Err(DataSockError::InvalidRequest(format!(
            "request line exceeds {MAX_PREAMBLE_LINE} bytes"
        )));
    }
    line.push(b'\n');
    Ok(line)
}

/// Hardened Tokio-free client for `<bus_dir>/data.sock`.
pub struct DataSockClient;

fn deadline_after(timeout: Duration) -> Instant {
    Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 24 * 3600))
}

impl DataSockClient {
    /// Opens an in-place `reliable_stream` channel (`paired_control = false`)
    /// with full parameter control, returning the upgraded stream and parsed
    /// [`DpChannelOpenReply`].
    pub fn open_reliable_with(
        socket_path: &Path,
        mut params: DataOpenParams,
        timeout: Duration,
    ) -> Result<(UnixStream, DpChannelOpenReply), DataSockError> {
        params.host = params.host.trim().to_string();
        params.capability = params.capability.trim().to_string();
        if params.host.is_empty() {
            return Err(DataSockError::InvalidRequest(
                "host must be non-empty".to_string(),
            ));
        }
        validate_capability(&params.capability).map_err(DataSockError::InvalidRequest)?;
        if params.paired_control || params.mode != DataChannelMode::ReliableStream {
            return Err(DataSockError::InvalidRequest(
                "open_reliable requires mode=reliable_stream and paired_control=false".to_string(),
            ));
        }

        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path)?;
        let req = DataSockReq::Open {
            host: params.host,
            capability: params.capability,
            mode: DataChannelMode::ReliableStream,
            paired_control: false,
            framing: params.framing,
            max_bandwidth_bps: params.max_bandwidth_bps,
            max_msg_bytes: params.max_msg_bytes,
            meta: params.meta,
        };
        let line = encode_json_line(&req)?;
        write_all_deadline(&stream, &line, deadline)?;

        let reply_bytes = read_line_exact_deadline(&stream, MAX_PREAMBLE_LINE, deadline)?;
        let reply: DpChannelOpenReply =
            serde_json::from_slice(&reply_bytes).map_err(|e| DataSockError::Json(e.to_string()))?;
        if !reply.ok {
            return Err(DataSockError::Rejected {
                code: reply.code,
                message: reply.message,
            });
        }
        Ok((stream, reply))
    }

    /// Convenience wrapper for opening a plain `reliable_stream` channel.
    pub fn open_reliable(
        socket_path: &Path,
        host: &str,
        capability: &str,
        framing: DataChannelFraming,
        timeout: Duration,
    ) -> Result<UnixStream, DataSockError> {
        let mut params = DataOpenParams::reliable(host, capability);
        params.framing = framing;
        Self::open_reliable_with(socket_path, params, timeout).map(|(stream, _)| stream)
    }

    /// Opens a split `(ctrl_fd, data_fd)` channel (`paired_control = true`,
    /// `datagram` or `latest_wins`), accumulating the reply line + 2 `SCM_RIGHTS`
    /// FDs across arbitrary `SOCK_STREAM` chunks under one shared deadline.
    ///
    /// The handshake socket closes on return. busd keeps its own copies of the pair until then,
    /// so a client that left it open would hide its later hangups from the remote side.
    pub fn open_split_with(
        socket_path: &Path,
        mut params: DataOpenParams,
        timeout: Duration,
    ) -> Result<(UnixStream, UnixStream, DpChannelOpenReply), DataSockError> {
        params.host = params.host.trim().to_string();
        params.capability = params.capability.trim().to_string();
        if params.host.is_empty() {
            return Err(DataSockError::InvalidRequest(
                "host must be non-empty".to_string(),
            ));
        }
        validate_capability(&params.capability).map_err(DataSockError::InvalidRequest)?;

        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path)?;
        let req = DataSockReq::Open {
            host: params.host,
            capability: params.capability,
            mode: params.mode,
            paired_control: true,
            framing: params.framing,
            max_bandwidth_bps: params.max_bandwidth_bps,
            max_msg_bytes: params.max_msg_bytes,
            meta: params.meta,
        };
        let line = encode_json_line(&req)?;
        write_all_deadline(&stream, &line, deadline)?;

        let (reply_bytes, mut fds) =
            read_line_with_fds_deadline(&stream, MAX_PREAMBLE_LINE, 2, Some(deadline))?;
        let reply: DpChannelOpenReply =
            serde_json::from_slice(&reply_bytes).map_err(|e| DataSockError::Json(e.to_string()))?;
        if !reply.ok {
            return Err(DataSockError::Rejected {
                code: reply.code,
                message: reply.message,
            });
        }
        if fds.len() != 2 {
            return Err(DataSockError::WrongFdCount {
                expected: 2,
                got: fds.len(),
            });
        }
        let data_fd = UnixStream::from(fds.pop().expect("len == 2"));
        let ctrl_fd = UnixStream::from(fds.pop().expect("len == 2"));
        Ok((ctrl_fd, data_fd, reply))
    }

    /// Convenience wrapper for opening a split `(ctrl_fd, data_fd)` channel.
    pub fn open_split(
        socket_path: &Path,
        host: &str,
        capability: &str,
        mode: DataChannelMode,
        timeout: Duration,
    ) -> Result<(UnixStream, UnixStream), DataSockError> {
        let params = DataOpenParams::split(host, capability, mode);
        Self::open_split_with(socket_path, params, timeout).map(|(ctrl, data, _)| (ctrl, data))
    }
}

/// Error returned by [`DataSockListener::accept`], distinguishing permanent bus
/// EOF (caller should reconnect/re-register) from a single malformed delivery
/// (caller can log and keep listening).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceptError {
    BusClosed(String),
    BadDelivery(String),
}

impl fmt::Display for AcceptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BusClosed(s) | Self::BadDelivery(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for AcceptError {}

/// Ephemeral FD-bound capability listener registered on `<bus_dir>/data.sock`.
///
/// Dropping this handle closes its Unix socket FD, immediately unregistering the
/// capability in `agent-busd` (zero TTL timers).
pub struct DataSockListener {
    stream: UnixStream,
    capability: String,
    paired_control: Option<bool>,
}

impl DataSockListener {
    /// Connects to `socket_path` (verifying `0700` parent dir + peer UID),
    /// sends `{"op":"listen",...}`, and waits for the ack within `timeout`.
    pub fn register(
        socket_path: &Path,
        params: DataListenParams,
        timeout: Duration,
    ) -> Result<Self, DataSockError> {
        match Self::register_or_stop(socket_path, params, timeout, None)? {
            Some(listener) => Ok(listener),
            None => unreachable!("stop_fd is None"),
        }
    }

    /// Like [`Self::register`], returning `Ok(None)` immediately if `stop_fd`
    /// becomes readable while waiting for the registration ack.
    pub fn register_or_stop(
        socket_path: &Path,
        params: DataListenParams,
        timeout: Duration,
        stop_fd: Option<RawFd>,
    ) -> Result<Option<Self>, DataSockError> {
        let capability = params.capability.trim().to_string();
        validate_capability(&capability).map_err(DataSockError::InvalidRequest)?;
        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path)?;
        let req = DataSockReq::Listen {
            capability: capability.clone(),
            modes: params.modes,
            paired_control: params.paired_control,
            max_channels: params.max_channels,
            allow_hosts: params.allow_hosts,
            meta: params.meta,
            ack_fds: true,
        };
        let line = encode_json_line(&req)?;
        write_all_deadline(&stream, &line, deadline)?;

        let Some(ack_bytes) =
            read_line_exact_deadline_or_stop(&stream, MAX_PREAMBLE_LINE, deadline, stop_fd)?
        else {
            return Ok(None);
        };
        let ack: DpChannelOpenReply =
            serde_json::from_slice(&ack_bytes).map_err(|e| DataSockError::Json(e.to_string()))?;
        if !ack.ok {
            return Err(DataSockError::Rejected {
                code: ack.code,
                message: ack.message,
            });
        }
        Ok(Some(Self {
            stream,
            capability,
            paired_control: params.paired_control,
        }))
    }

    #[must_use]
    pub fn capability(&self) -> &str {
        &self.capability
    }

    #[must_use]
    pub fn paired_control(&self) -> Option<bool> {
        self.paired_control
    }

    #[must_use]
    pub fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }

    /// Blocks until `agent-busd` delivers the next incoming channel (`1` FD for
    /// `reliable_stream`, `2` FDs `[ctrl_fd, data_fd]` for split channels),
    /// cleanly handling multi-chunk `sendmsg` writes and pipelined deliveries.
    pub fn accept(&mut self) -> Result<(ListenerAcceptNotice, Vec<OwnedFd>), AcceptError> {
        self.accept_with_deadline(None)
    }

    fn accept_with_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(ListenerAcceptNotice, Vec<OwnedFd>), AcceptError> {
        let max_fds = match self.paired_control {
            Some(false) => 1,
            Some(true) | None => 2,
        };
        let (line, fds) =
            read_line_with_fds_deadline(&self.stream, MAX_PREAMBLE_LINE, max_fds, deadline)
                .map_err(|e| match e.kind() {
                    io::ErrorKind::InvalidData => AcceptError::BadDelivery(format!(
                        "malformed accept delivery on {}: {e}",
                        self.capability
                    )),
                    _ => AcceptError::BusClosed(format!(
                        "data.sock listener {} closed: {e}",
                        self.capability
                    )),
                })?;
        // The sockets are ours now, so busd can drop its copies (`ack_fds`). One ack per line
        // read, even a line we go on to reject: busd matches acks to deliveries by order. A
        // failed write means busd is gone, which the next accept reports.
        let _ = write_all_deadline(
            &self.stream,
            b"\n",
            deadline_after(DEFAULT_HANDSHAKE_TIMEOUT),
        );
        self.parse_delivery(&line, fds)
    }

    /// Waits up to `timeout` using `poll(2)` for one incoming channel. Returns
    /// `Ok(None)` if `timeout` elapses before a delivery begins.
    pub fn accept_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<(ListenerAcceptNotice, Vec<OwnedFd>)>, AcceptError> {
        let deadline = deadline_after(timeout);
        loop {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return Ok(None);
            };
            let timeout_ms = rem.as_millis().min(libc::c_int::MAX as u128) as libc::c_int;
            let mut pfd = libc::pollfd {
                fd: self.stream.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `pfd` references `self.stream`'s open socket descriptor.
            let rc = unsafe { libc::poll(&raw mut pfd, 1, timeout_ms) };
            if rc == 0 {
                return Ok(None);
            }
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(AcceptError::BusClosed(format!(
                    "poll listener {}: {err}",
                    self.capability
                )));
            }
            return self.accept_with_deadline(Some(deadline)).map(Some);
        }
    }

    /// Blocks in `poll(2)` waiting for either an incoming channel delivery OR
    /// `stop_fd` becoming readable (zero timers). Returns `Ok(None)` when
    /// `stop_fd` fires. Once `self.stream` becomes readable, the notice line
    /// read is bounded so a half-delivered notice cannot block shutdown forever.
    pub fn accept_or_stop(
        &mut self,
        stop_fd: RawFd,
    ) -> Result<Option<(ListenerAcceptNotice, Vec<OwnedFd>)>, AcceptError> {
        const READ_AFTER_WAKE_TIMEOUT: Duration = Duration::from_secs(5);
        let mut fds = [
            libc::pollfd {
                fd: self.stream.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            fds[0].revents = 0;
            fds[1].revents = 0;
            // SAFETY: `fds` references two live open descriptors (`self.stream` + caller `stop_fd`).
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(AcceptError::BusClosed(format!(
                    "poll listener {}: {err}",
                    self.capability
                )));
            }
            if fds[1].revents != 0 {
                return Ok(None);
            }
            if (fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL))
                != 0
            {
                return self
                    .accept_with_deadline(Some(deadline_after(READ_AFTER_WAKE_TIMEOUT)))
                    .map(Some);
            }
        }
    }

    fn parse_delivery(
        &self,
        line: &[u8],
        fds: Vec<OwnedFd>,
    ) -> Result<(ListenerAcceptNotice, Vec<OwnedFd>), AcceptError> {
        let notice: ListenerAcceptNotice = serde_json::from_slice(line).map_err(|e| {
            AcceptError::BadDelivery(format!(
                "parse ListenerAcceptNotice on {}: {e}",
                self.capability
            ))
        })?;
        let expected = if notice.paired_control { 2 } else { 1 };
        if fds.len() != expected {
            return Err(AcceptError::BadDelivery(format!(
                "listener {} expected {expected} FDs, received {}",
                self.capability,
                fds.len()
            )));
        }
        Ok((notice, fds))
    }
}

/// Error returned by [`StreamSockClient`].
#[derive(Debug, thiserror::Error)]
pub enum StreamSockError {
    #[error("invalid stream.sock request: {0}")]
    InvalidRequest(String),
    #[error("unsafe socket parent for {}: {source}", path.display())]
    UnsafeParent { path: PathBuf, source: io::Error },
    #[error("connecting to stream.sock {}: {source}", path.display())]
    Connect { path: PathBuf, source: io::Error },
    #[error("peer UID verification failed for {}: {source}", path.display())]
    PeerUid { path: PathBuf, source: io::Error },
    #[error("stream.sock I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid stream.sock JSON reply: {0}")]
    Json(String),
    #[error(transparent)]
    Rejected(#[from] StreamDialError),
}

fn map_connect_err_stream(err: DataSockError) -> StreamSockError {
    match err {
        DataSockError::UnsafeParent { path, source } => {
            StreamSockError::UnsafeParent { path, source }
        }
        DataSockError::Connect { path, source } => StreamSockError::Connect { path, source },
        DataSockError::PeerUid { path, source } => StreamSockError::PeerUid { path, source },
        DataSockError::Io(e) => StreamSockError::Io(e),
        DataSockError::InvalidRequest(s) => StreamSockError::InvalidRequest(s),
        DataSockError::Json(s) => StreamSockError::Json(s),
        DataSockError::Rejected { code, message } => {
            StreamSockError::Rejected(StreamDialError::new(StreamErrorCode::parse(&code), message))
        }
        DataSockError::WrongFdCount { expected, got } => StreamSockError::InvalidRequest(format!(
            "unexpected FD count {got} (expected {expected})"
        )),
    }
}

/// Hardened Tokio-free client for `<bus_dir>/stream.sock`.
pub struct StreamSockClient;

impl StreamSockClient {
    /// Dials `service` on `host` through `<bus_dir>/stream.sock`, verifying
    /// parent dir + peer UID, enforcing one wall-clock `timeout`, and returning
    /// the upgraded byte stream without consuming any bytes past the reply `\n`.
    pub fn dial(
        socket_path: &Path,
        host: &str,
        service: &str,
        timeout: Duration,
    ) -> Result<UnixStream, StreamSockError> {
        let host = host.trim();
        let service = service.trim();
        if host.is_empty() {
            return Err(StreamSockError::InvalidRequest(
                "host must be non-empty".to_string(),
            ));
        }
        validate_stream_service(service).map_err(StreamSockError::InvalidRequest)?;

        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path).map_err(map_connect_err_stream)?;
        let req = StreamSockReq::Dial {
            host: host.to_string(),
            service: service.to_string(),
        };
        let line = encode_json_line(&req).map_err(map_connect_err_stream)?;
        write_all_deadline(&stream, &line, deadline)?;

        let reply_bytes = read_line_exact_deadline(&stream, MAX_PREAMBLE_LINE, deadline)?;
        let reply: StreamOpenReply = serde_json::from_slice(&reply_bytes)
            .map_err(|e| StreamSockError::Json(e.to_string()))?;
        if !reply.ok {
            return Err(StreamSockError::Rejected(StreamDialError::new(
                StreamErrorCode::parse(&reply.code),
                reply.message,
            )));
        }
        Ok(stream)
    }

    /// Opens a `watch_links` NDJSON feed over `<bus_dir>/stream.sock`.
    pub fn watch_links(
        socket_path: &Path,
        timeout: Duration,
    ) -> Result<UnixStream, StreamSockError> {
        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path).map_err(map_connect_err_stream)?;
        let line = encode_json_line(&StreamSockReq::WatchLinks).map_err(map_connect_err_stream)?;
        write_all_deadline(&stream, &line, deadline)?;
        Ok(stream)
    }

    /// Sends a `probe` request to `<bus_dir>/stream.sock` and returns its reply.
    pub fn probe(
        socket_path: &Path,
        reason: &str,
        timeout: Duration,
    ) -> Result<StreamOpenReply, StreamSockError> {
        let deadline = deadline_after(timeout);
        let stream = connect_verified_socket(socket_path).map_err(map_connect_err_stream)?;
        let req = StreamSockReq::Probe {
            reason: reason.to_string(),
        };
        let line = encode_json_line(&req).map_err(map_connect_err_stream)?;
        write_all_deadline(&stream, &line, deadline)?;
        let reply_bytes = read_line_exact_deadline(&stream, MAX_PREAMBLE_LINE, deadline)?;
        serde_json::from_slice(&reply_bytes).map_err(|e| StreamSockError::Json(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write as _;
    use std::os::fd::AsFd as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;

    use rmux_ipc::{
        SelfPipe, bind_atomic_unix_socket, read_exact_eintr, send_all_with_fds, send_with_fds,
    };

    use super::*;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "dpwire-cli-{tag}-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn data_sock_client_rejects_permissive_parent_dir() {
        let dir = Scratch::new("perm");
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
        let sock = dir.0.join("data.sock");
        let err = DataSockClient::open_reliable(
            &sock,
            "workstation",
            "index.sync/v1",
            DataChannelFraming::LenU32,
            Duration::from_secs(1),
        )
        .expect_err("0755 parent must be refused");
        assert!(matches!(err, DataSockError::UnsafeParent { .. }), "{err:?}");
    }

    #[test]
    fn data_sock_client_reliable_and_split_chunked_roundtrip() {
        let dir = Scratch::new("open");
        let sock_path = dir.0.join("data.sock");
        let (listener, _guard) = bind_atomic_unix_socket(&sock_path, "data.sock").unwrap();

        let server = thread::spawn(move || {
            // 1. Reliable in-place upgrade + immediate pipelined stream bytes.
            let (mut s1, _) = listener.accept().unwrap();
            let line1 =
                read_line_exact_deadline(&s1, 4096, Instant::now() + Duration::from_secs(2))
                    .unwrap();
            let req1: DataSockReq = serde_json::from_slice(&line1).unwrap();
            assert!(matches!(
                req1,
                DataSockReq::Open {
                    paired_control: false,
                    ..
                }
            ));
            let mut resp1 = serde_json::to_vec(&DpChannelOpenReply::ok(
                2,
                0,
                DataChannelMode::ReliableStream,
                false,
                None,
            ))
            .unwrap();
            resp1.push(b'\n');
            resp1.extend_from_slice(b"PIPELINED!");
            s1.write_all(&resp1).unwrap();

            // 2. Split open with reply split across two send calls (A-B3 regression).
            let (s2, _) = listener.accept().unwrap();
            let line2 =
                read_line_exact_deadline(&s2, 4096, Instant::now() + Duration::from_secs(2))
                    .unwrap();
            let req2: DataSockReq = serde_json::from_slice(&line2).unwrap();
            assert!(matches!(
                req2,
                DataSockReq::Open {
                    paired_control: true,
                    ..
                }
            ));
            let (mut ctrl_srv, ctrl_cli) = UnixStream::pair().unwrap();
            let (mut data_srv, data_cli) = UnixStream::pair().unwrap();
            let mut resp2 = serde_json::to_vec(&DpChannelOpenReply::ok(
                4,
                1200,
                DataChannelMode::LatestWins,
                true,
                None,
            ))
            .unwrap();
            resp2.push(b'\n');
            let mid = resp2.len() / 2;
            send_with_fds(&s2, &resp2[..mid], &[ctrl_cli.as_fd(), data_cli.as_fd()]).unwrap();
            send_with_fds(&s2, &resp2[mid..], &[]).unwrap();
            drop((ctrl_cli, data_cli));
            ctrl_srv.write_all(b"CTRL").unwrap();
            data_srv.write_all(b"DATA").unwrap();
        });

        let mut rel = DataSockClient::open_reliable(
            &sock_path,
            "workstation",
            "index.sync/v1",
            DataChannelFraming::LenU32,
            Duration::from_secs(2),
        )
        .expect("open reliable");
        let mut tail = [0u8; 10];
        read_exact_eintr(&mut rel, &mut tail).unwrap();
        assert_eq!(&tail, b"PIPELINED!");
        assert!(rel.read_timeout().unwrap().is_none());

        let (mut ctrl, mut data) = DataSockClient::open_split(
            &sock_path,
            "workstation",
            "stage.desk/v1",
            DataChannelMode::LatestWins,
            Duration::from_secs(2),
        )
        .expect("open split");
        let mut cb = [0u8; 4];
        let mut db = [0u8; 4];
        read_exact_eintr(&mut ctrl, &mut cb).unwrap();
        read_exact_eintr(&mut data, &mut db).unwrap();
        assert_eq!(&cb, b"CTRL");
        assert_eq!(&db, b"DATA");

        server.join().unwrap();
    }

    #[test]
    fn data_sock_listener_register_accept_and_stop_fd() {
        let dir = Scratch::new("listen");
        let sock_path = dir.0.join("data.sock");
        let (listener_srv, _guard) = bind_atomic_unix_socket(&sock_path, "data.sock").unwrap();

        let server = thread::spawn(move || {
            let (mut s, _) = listener_srv.accept().unwrap();
            let line = read_line_exact_deadline(&s, 4096, Instant::now() + Duration::from_secs(2))
                .unwrap();
            let req: DataSockReq = serde_json::from_slice(&line).unwrap();
            assert!(matches!(req, DataSockReq::Listen { ack_fds: true, .. }));
            s.write_all(b"{\"ok\":true}\n").unwrap();

            let (mut peer_srv, peer_cli) = UnixStream::pair().unwrap();
            let notice = ListenerAcceptNotice {
                caller: "laptop-2".into(),
                capability: "index.sync/v1".into(),
                channel_id: 2,
                mode: DataChannelMode::ReliableStream,
                paired_control: false,
                framing: DataChannelFraming::LenU32,
                max_datagram_payload: 0,
                meta: None,
            };
            let mut raw = serde_json::to_vec(&notice).unwrap();
            raw.push(b'\n');
            send_all_with_fds(&s, &raw, &[peer_cli.as_fd()]).unwrap();
            peer_srv.write_all(b"SYNC").unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            let ack = read_line_exact_deadline(&s, 64, deadline).expect("ack");
            assert!(ack.is_empty(), "an ack is a bare newline: {ack:?}");
            drop(peer_cli);
            // Keep server socket alive briefly until client tests stop_fd.
            let _ = read_line_exact_deadline(&s, 64, deadline);
        });

        let mut reg = DataSockListener::register(
            &sock_path,
            DataListenParams::reliable("index.sync/v1"),
            Duration::from_secs(2),
        )
        .expect("register listener");

        let stop = SelfPipe::new().unwrap();
        let (notice, mut fds) = reg
            .accept_or_stop(stop.read_fd())
            .expect("accept")
            .expect("delivery");
        assert_eq!(notice.caller, "laptop-2");
        assert_eq!(fds.len(), 1);
        let mut ch = UnixStream::from(fds.pop().unwrap());
        let mut buf = [0u8; 4];
        read_exact_eintr(&mut ch, &mut buf).unwrap();
        assert_eq!(&buf, b"SYNC");

        // Triggering stop_fd must wake accept_or_stop immediately with Ok(None).
        stop.signal();
        assert!(reg.accept_or_stop(stop.read_fd()).expect("stop").is_none());
        drop(reg);
        server.join().unwrap();
    }

    #[test]
    fn stream_sock_client_dial_and_reject() {
        let dir = Scratch::new("stream");
        let sock_path = dir.0.join("stream.sock");
        let (listener, _guard) = bind_atomic_unix_socket(&sock_path, "stream.sock").unwrap();

        let server = thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let l1 = read_line_exact_deadline(&s1, 4096, Instant::now() + Duration::from_secs(2))
                .unwrap();
            assert!(matches!(
                serde_json::from_slice::<StreamSockReq>(&l1).unwrap(),
                StreamSockReq::Dial { .. }
            ));
            s1.write_all(b"{\"ok\":true}\nBYTES").unwrap();

            let (mut s2, _) = listener.accept().unwrap();
            let _ = read_line_exact_deadline(&s2, 4096, Instant::now() + Duration::from_secs(2))
                .unwrap();
            s2.write_all(b"{\"ok\":false,\"code\":\"host_offline\",\"message\":\"down\"}\n")
                .unwrap();
        });

        let mut ok_stream = StreamSockClient::dial(
            &sock_path,
            "workstation",
            "termd/agents",
            Duration::from_secs(2),
        )
        .expect("dial ok");
        let mut tail = [0u8; 5];
        read_exact_eintr(&mut ok_stream, &mut tail).unwrap();
        assert_eq!(&tail, b"BYTES");

        let err = StreamSockClient::dial(
            &sock_path,
            "workstation",
            "termd/agents",
            Duration::from_secs(2),
        )
        .expect_err("offline must fail");
        assert!(
            matches!(
                err,
                StreamSockError::Rejected(StreamDialError {
                    code: StreamErrorCode::HostOffline,
                    ..
                })
            ),
            "{err:?}"
        );
        server.join().unwrap();
    }
}
