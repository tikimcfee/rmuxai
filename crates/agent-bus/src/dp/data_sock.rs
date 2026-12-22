//! Local `<bus_dir>/data.sock` server (`0600` in `0700` dir, UID-checked) running
//! inside `agent-busd` alongside `<bus_dir>/dp.sock` (`PLAN.md §4.1`, §4.4B).
//!
//! Serves two newline-terminated JSON operations (`<= 4096 B`):
//! - `{"op":"listen","capability":"...","modes":[...],"paired_control":opt,"max_channels":opt,"allow_hosts":opt,"meta":opt}\n`
//!   Ephemeral FD-bound registration: stays registered strictly while the Unix
//!   socket FD stays open (ZERO `ttl_s` timers, `J9`). Accepted channels are
//!   delivered as a 1-line JSON [`ListenerAcceptNotice`] + `SCM_RIGHTS` FD(s):
//!   1 FD for plain `reliable_stream`, or 2 FDs `(ctrl_fd, data_fd)` in ONE
//!   `SCM_RIGHTS` message for `paired_control = true` / `datagram` / `latest_wins`.
//! - `{"op":"open","host":"...","capability":"...","mode":"...","paired_control":bool,"framing":"...","max_bandwidth_bps":opt,"max_msg_bytes":opt,"meta":opt}\n`
//!   - Plain `reliable_stream` (`paired_control = false`): in-place upgrade
//!     directly on this `data.sock` connection (`{"ok":true,...}\n` then raw or
//!     `len_u32` bytes, matching `glyph-host::dial_data_socket`, zero `SCM_RIGHTS`!).
//!   - Split `paired_control = true` (or `datagram` / `latest_wins`): replies with
//!     `{"ok":true,...}\n` + `[ctrl_fd, data_fd]` in ONE `SCM_RIGHTS` message
//!     (matching `glyph-host::dial_data_socket_split` + `local-sock::recv_split_pair`!).

use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use tokio::io::Interest;
use tokio::net::UnixStream;
use tokio::sync::watch;

use crate::contract::STREAM_ERR_BAD_REQUEST;
use crate::dp::channel::ListenerSpec;
use crate::dp::endpoint::DpEndpoint;
use crate::dp::ipc::{
    PrivateSocketGuard, bind_private_unix_socket, send_with_fds_async, verify_peer_uid,
};
use crate::dp::preamble::{
    DataChannelFraming, DataChannelMode, DpChannelOpenReply, DpChannelOpenReq, MAX_PREAMBLE_LINE,
    validate_capability,
};

/// Socket filename inside `<bus_dir>/` for Fleet Data Plane channels.
pub const DATA_SOCKET_FILE: &str = "data.sock";

/// Returns `<bus_dir>/data.sock`.
pub fn data_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir.join(DATA_SOCKET_FILE)
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum DataSockReq {
    Listen {
        capability: String,
        #[serde(default)]
        modes: Vec<DataChannelMode>,
        #[serde(default)]
        paired_control: Option<bool>,
        #[serde(default)]
        max_channels: Option<usize>,
        #[serde(default)]
        allow_hosts: Option<Vec<String>>,
        #[serde(default)]
        meta: Option<serde_json::Value>,
    },
    Open {
        host: String,
        capability: String,
        #[serde(default)]
        mode: DataChannelMode,
        #[serde(default)]
        paired_control: bool,
        #[serde(default)]
        framing: DataChannelFraming,
        #[serde(default)]
        max_bandwidth_bps: Option<u64>,
        #[serde(default)]
        max_msg_bytes: Option<u32>,
        #[serde(default)]
        meta: Option<serde_json::Value>,
    },
}

/// Async `<bus_dir>/data.sock` server running inside `agent-busd`.
pub struct DataSockServer {
    path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
    _guard: PrivateSocketGuard,
}

impl DataSockServer {
    /// Binds `<bus_dir>/data.sock` (mode `0600`, parent `0700` owned by current
    /// UID, `(dev, ino)` unlink protection) and serves local `listen`/`open`
    /// connections against `endpoint`.
    pub fn bind(sock_path: &Path, endpoint: DpEndpoint) -> anyhow::Result<Self> {
        let (listener, guard) = bind_private_unix_socket(sock_path, DATA_SOCKET_FILE)?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(async move {
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                let accepted = tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    res = listener.accept() => res,
                };
                let (sock, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::debug!(error = %e, "data.sock accept error");
                        continue;
                    }
                };
                if let Err(e) = verify_peer_uid(sock.as_raw_fd()) {
                    tracing::warn!(error = %e, "data.sock rejected connection with wrong UID");
                    continue;
                }
                let ep = endpoint.clone();
                let shut = shutdown_rx.clone();
                tokio::spawn(async move {
                    handle_data_sock_conn(sock, ep, shut).await;
                });
            }
        });

        Ok(Self {
            path: sock_path.to_path_buf(),
            shutdown_tx,
            task: Some(task),
            _guard: guard,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for DataSockServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn handle_data_sock_conn(
    sock: UnixStream,
    endpoint: DpEndpoint,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (line, leftover) = match read_request_line(&sock, MAX_PREAMBLE_LINE, &mut shutdown_rx).await
    {
        Ok(Some(pair)) => pair,
        Ok(None) => return,
        Err(msg) => {
            let _ = write_err_reply(&sock, STREAM_ERR_BAD_REQUEST, &msg).await;
            return;
        }
    };

    let req: DataSockReq = match serde_json::from_slice(&line) {
        Ok(r) => r,
        Err(e) => {
            let _ = write_err_reply(
                &sock,
                STREAM_ERR_BAD_REQUEST,
                &format!("invalid data.sock request JSON: {e}"),
            )
            .await;
            return;
        }
    };

    match req {
        DataSockReq::Listen {
            capability,
            modes,
            paired_control,
            max_channels,
            allow_hosts,
            meta,
        } => {
            if let Err(msg) = validate_capability(&capability) {
                let _ = write_err_reply(&sock, STREAM_ERR_BAD_REQUEST, &msg).await;
                return;
            }
            let modes = if modes.is_empty() {
                vec![DataChannelMode::ReliableStream]
            } else {
                modes
            };
            let cap_limit = endpoint.config().max_channels_per_host;
            let effective_max = match max_channels {
                Some(0) => {
                    let _ =
                        write_err_reply(&sock, STREAM_ERR_BAD_REQUEST, "max_channels must be > 0")
                            .await;
                    return;
                }
                Some(n) => n.min(cap_limit),
                None => cap_limit,
            };
            let spec = ListenerSpec {
                capability,
                modes,
                paired_control,
                max_channels: effective_max,
                allow_hosts,
                meta,
            };
            if let Err((code, msg)) = endpoint.register_listener(spec, sock).await {
                // Note: `register_listener` only takes ownership of `sock`; if it fails
                // before writing the ack, the error reply was already sent or sock closed.
                tracing::debug!(code = %code, msg = %msg, "data.sock listen failed");
            }
        }
        DataSockReq::Open {
            host,
            capability,
            mode,
            paired_control,
            framing,
            max_bandwidth_bps,
            max_msg_bytes,
            meta,
        } => {
            let host = host.trim().to_string();
            let capability = capability.trim().to_string();
            if host.is_empty() {
                let _ = write_err_reply(
                    &sock,
                    STREAM_ERR_BAD_REQUEST,
                    "data.sock open requires non-empty host",
                )
                .await;
                return;
            }
            if let Err(msg) = validate_capability(&capability) {
                let _ = write_err_reply(&sock, STREAM_ERR_BAD_REQUEST, &msg).await;
                return;
            }
            if max_msg_bytes == Some(0) {
                let _ = write_err_reply(&sock, STREAM_ERR_BAD_REQUEST, "max_msg_bytes must be > 0")
                    .await;
                return;
            }
            let open_req = DpChannelOpenReq {
                capability,
                mode,
                paired_control,
                framing,
                max_bandwidth_bps,
                max_msg_bytes,
                meta,
            };
            if let Err((code, msg, Some(s))) = endpoint
                .open_data_channel_and_bridge(&host, open_req, sock, leftover)
                .await
            {
                let _ = write_err_reply(&s, &code, &msg).await;
            }
        }
    }
}

async fn write_err_reply(sock: &UnixStream, code: &str, message: &str) -> io::Result<()> {
    let reply = DpChannelOpenReply::err(code, message);
    let mut bytes = serde_json::to_vec(&reply).unwrap_or_else(|_| {
        br#"{"ok":false,"code":"bad_request","message":"encode error"}"#.to_vec()
    });
    bytes.push(b'\n');
    send_with_fds_async(sock, &bytes, &[]).await.map(|_| ())
}

/// Reads one newline-terminated request line (`<= max_len`) from `sock` without
/// discarding any pipelined bytes arriving after `\n`.
async fn read_request_line(
    sock: &UnixStream,
    max_len: usize,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<(Vec<u8>, Vec<u8>)>, String> {
    let mut acc = Vec::with_capacity(256);
    let mut tmp = [0u8; 512];
    loop {
        if *shutdown_rx.borrow() {
            return Ok(None);
        }
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => return Ok(None),
            res = sock.readable() => {
                res.map_err(|e| format!("reading data.sock request: {e}"))?;
            }
        }
        match sock.try_io(Interest::READABLE, || {
            // SAFETY: open connected socket fd and valid writable slice.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(0) => return Ok(None),
            Ok(n) => {
                let chunk = &tmp[..n];
                if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                    if acc.len() + pos + 1 > max_len {
                        return Err(format!("request line exceeds {max_len} bytes"));
                    }
                    acc.extend_from_slice(&chunk[..pos]);
                    if acc.last() == Some(&b'\r') {
                        acc.pop();
                    }
                    let leftover = chunk[pos + 1..].to_vec();
                    return Ok(Some((acc, leftover)));
                }
                if acc.len() + chunk.len() >= max_len {
                    return Err(format!("request line exceeds {max_len} bytes"));
                }
                acc.extend_from_slice(chunk);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("reading data.sock request: {e}")),
        }
    }
}
