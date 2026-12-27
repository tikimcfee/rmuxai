//! Binary framing codec and Tokio `UnixStream` adapters for `<bus_dir>/data.sock`
//! split `data_fd` channels (`PLAN.md §4.1`).
//!
//! All wire types, constants, `ResetDirection`, `PathTelemetry`, and the `I10`
//! `1+1` [`DataFrameOutbox`] live canonically in [`agent_dp_wire::data_frame`]
//! and are re-exported here; this module supplies only the thin `tokio`
//! non-blocking Unix socket adapters.

use std::io;
use std::os::fd::AsRawFd;

use tokio::io::Interest;
use tokio::net::UnixStream;

pub use agent_dp_wire::data_frame::{
    DATA_FRAME_HEADER_LEN, DEFAULT_RT_DATAGRAM_FIFO_CAP, DEFAULT_RT_DATAGRAM_MAX_AGE, DataFrame,
    DataFrameError, DataFrameOp, DataFrameOutbox, DataFrameReadStep, DataFrameReader,
    DatagramQueuePolicy, FactoredPathMetrics, MAX_DATA_FRAME_PAYLOAD, OP_DATAGRAM,
    OP_PATH_TELEMETRY, OP_STREAM_APPEND, OP_STREAM_NEW, OP_STREAM_RESET, PATH_TELEMETRY_WIRE_LEN,
    PathTelemetry, RESET_BOTH, RESET_INBOUND, RESET_OUTBOUND, ResetDirection,
    STREAM_RESET_WIRE_LEN, TELEMETRY_CC_EVENTS_MASK, TELEMETRY_CC_EVENTS_MAX,
    TELEMETRY_CC_EVENTS_SHIFT, TELEMETRY_FLAG_CONGESTED, TELEMETRY_FLAG_HAS_FACTORED,
    TELEMETRY_FLAG_MTU_CHANGED, TELEMETRY_FLAG_STALLED_50MS, TELEMETRY_LEGACY_FLAGS_MASK,
    TELEMETRY_LOSS_PERMILLE_MASK, TELEMETRY_LOSS_PERMILLE_MAX, TELEMETRY_LOSS_PERMILLE_SHIFT,
    TELEMETRY_QUEUE_DELAY_MASK, TELEMETRY_QUEUE_DELAY_MAX, TELEMETRY_QUEUE_DELAY_SHIFT,
    read_data_frame, write_data_frame,
};

/// Tokio `UnixStream` non-blocking flush adapter for [`DataFrameOutbox`].
pub trait DataFrameOutboxTokioExt {
    /// Flush as many bytes as a non-blocking `tokio::net::UnixStream` accepts
    /// without `SIGPIPE`. Returns `Ok(true)` when drained, `Ok(false)` on `WouldBlock`.
    fn flush_tokio_unix(&mut self, sock: &UnixStream) -> io::Result<bool>;
}

impl DataFrameOutboxTokioExt for DataFrameOutbox {
    fn flush_tokio_unix(&mut self, sock: &UnixStream) -> io::Result<bool> {
        self.flush_with(|slice| {
            sock.try_io(Interest::WRITABLE, || {
                rmux_ipc::send_nosigpipe_fd(sock.as_raw_fd(), slice, true)
            })
        })
    }
}

/// Incremental non-blocking [`DataFrame`] reader for `tokio::net::UnixStream`
/// backed by [`agent_dp_wire::DataFrameReader`].
#[derive(Debug, Default)]
pub struct DataFrameReaderState(DataFrameReader);

impl DataFrameReaderState {
    #[must_use]
    pub const fn new() -> Self {
        Self(DataFrameReader::new())
    }

    /// Attempt to read at most one complete [`DataFrame`] non-blockingly from `sock`.
    pub fn try_read_frame(&mut self, sock: &UnixStream) -> io::Result<DataFrameReadStep> {
        self.0.try_read_with(|dst| {
            sock.try_io(Interest::READABLE, || {
                // SAFETY: `sock` is an open connected socket fd and `dst` is writable.
                let n = unsafe {
                    libc::recv(
                        sock.as_raw_fd(),
                        dst.as_mut_ptr().cast(),
                        dst.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if n < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            })
        })
    }
}
