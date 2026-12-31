//! Watcher-owned `<bus_dir>/data.sock` listener for `index.sync/v1` (Linux and macOS).

use std::os::fd::AsRawFd as _;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use agent_index::pg::Pg;

use crate::cli::bus_dir_watch::BusDirWatcher;

/// Guard owning the watcher's background `<bus_dir>/data.sock` listener for
/// `index.sync/v1`. Dropping it signals shutdown and joins the listener thread
/// (closing the `data.sock` FD immediately unregisters the capability).
pub(crate) struct IndexSyncListenerGuard {
    stop_wr: Option<UnixStream>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Drop for IndexSyncListenerGuard {
    fn drop(&mut self) {
        self.stop_wr.take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Maximum concurrent `index.sync/v1` ingest worker threads handled by
/// `agent index watch` (`M8`). Bounded so one stalled peer cannot block others
/// while preventing unbounded thread/connection growth.
pub(crate) const MAX_CONCURRENT_INGEST: usize = 8;

/// Releases one concurrent-ingest worker slot on drop.
struct IngestSlotGuard(Arc<AtomicUsize>);

impl Drop for IngestSlotGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Starts the watcher-owned `index.sync/v1` listener on `<bus_dir>/data.sock`.
pub(crate) fn start_index_sync_listener(
    bus_dir: PathBuf,
    pg_url: String,
    pg_schema: String,
    cfg: agent_index::config::Config,
    watch_socket: PathBuf,
    hub_host: String,
) -> Option<IndexSyncListenerGuard> {
    let (stop_rd, stop_wr) = UnixStream::pair().ok()?;
    let handle = std::thread::spawn(move || {
        run_index_sync_listener_loop(
            &bus_dir,
            &pg_url,
            &pg_schema,
            &cfg,
            &watch_socket,
            &hub_host,
            &stop_rd,
        );
    });
    Some(IndexSyncListenerGuard {
        stop_wr: Some(stop_wr),
        handle: Some(handle),
    })
}

/// Borrowed state shared across the `index.sync/v1` listener loop and its
/// worker spawner.
struct SyncListenerCtx<'a> {
    bus_dir: &'a Path,
    data_sock: PathBuf,
    pg_url: &'a str,
    pg_schema: &'a str,
    cfg: &'a agent_index::config::Config,
    watch_socket: &'a Path,
    hub_host: &'a str,
    stop_fd: i32,
    active_ingest: Arc<AtomicUsize>,
}

impl<'a> SyncListenerCtx<'a> {
    fn stop_requested(&self) -> bool {
        let mut pfd = libc::pollfd {
            fd: self.stop_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // SAFETY: valid 1-element pollfd with timeout 0 (non-blocking).
            let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
            if rc < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return true;
            }
            return (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
        }
    }

    fn poll_two(fd_a: i32, fd_b: i32, timeout_ms: i32) -> (libc::c_short, bool) {
        let mut fds = [
            libc::pollfd {
                fd: fd_a,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: fd_b,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            // SAFETY: valid 2-element pollfd array.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout_ms) };
            if rc < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return (0, true);
            }
            let b_ready = (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
            return (fds[0].revents, b_ready);
        }
    }

    fn wait_for_data_sock(&self, watcher: &mut BusDirWatcher, require_event: bool) -> bool {
        let mut need_event = require_event;
        loop {
            if self.stop_requested() {
                return false;
            }
            if !need_event && self.data_sock.exists() {
                return true;
            }
            if watcher.refresh(self.bus_dir) {
                if self.data_sock.exists() {
                    return true;
                }
                continue;
            }
            let Some(wfd) = watcher.raw_fd() else {
                // Without inotify, park cleanly on `stop_fd` rather than busy-spinning.
                let mut pfd = libc::pollfd {
                    fd: self.stop_fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                loop {
                    // SAFETY: valid 1-element pollfd.
                    let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
                    if rc < 0
                        && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                    {
                        continue;
                    }
                    return false;
                }
            };
            let (ev_revents, stop) = Self::poll_two(wfd, self.stop_fd, -1);
            if stop {
                return false;
            }
            if ev_revents != 0 && watcher.drain_relevant(ev_revents) {
                need_event = false;
            }
        }
    }

    fn spawn_ingest_worker(&self, caller: String, mut ch_fd: UnixStream) {
        let acquired = loop {
            let c = self.active_ingest.load(Ordering::Acquire);
            if c >= MAX_CONCURRENT_INGEST {
                break false;
            }
            if self
                .active_ingest
                .compare_exchange_weak(c, c + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break true;
            }
        };
        if !acquired {
            let _ = ch_fd.set_write_timeout(Some(Duration::from_secs(2)));
            let _ = agent_index::sync_wire::write_msg(
                &mut ch_fd,
                &agent_index::sync_wire::SyncMsg::Error(agent_index::sync_wire::SyncError {
                    code: "too_many".into(),
                    message: "hub index ingest concurrency limit reached; retry shortly".into(),
                }),
            );
            eprintln!(
                "{} index.sync/v1 from {caller} refused: max concurrent ingest ({MAX_CONCURRENT_INGEST}) reached",
                jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
            );
            return;
        }
        let slot_guard = IngestSlotGuard(Arc::clone(&self.active_ingest));
        let pg_url = self.pg_url.to_string();
        let pg_schema = self.pg_schema.to_string();
        let cfg = self.cfg.clone();
        let watch_socket = self.watch_socket.to_path_buf();
        let hub_host = self.hub_host.to_string();
        let spawn_res = std::thread::Builder::new()
            .name(format!("index-ingest-{caller}"))
            .spawn(move || {
                let _slot = slot_guard;
                let _ = ch_fd.set_read_timeout(Some(Duration::from_secs(60)));
                let _ = ch_fd.set_write_timeout(Some(Duration::from_secs(60)));
                match Pg::connect_with(&pg_url, &pg_schema, cfg) {
                    Ok(pg) => {
                        let res = agent_index::ingest::serve_sync_stream(
                            &pg,
                            &caller,
                            &hub_host,
                            &mut ch_fd,
                            |_proj| {
                                let req = agent_index::watch::Request {
                                    embed_catchup: true,
                                    ..Default::default()
                                };
                                let _ = agent_index::watch::ask(
                                    &watch_socket,
                                    &req,
                                    Duration::from_millis(500),
                                );
                            },
                        );
                        match res {
                            Ok(sum) => eprintln!(
                                "{} index.sync/v1 from {}: {} projects committed ({} unchanged), {} entities written, {} deleted, {} chunks, {} blobs, {} donor-reused",
                                jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                                sum.origin_host,
                                sum.projects_committed,
                                sum.unchanged_projects,
                                sum.entities_written,
                                sum.entities_deleted,
                                sum.chunks_written,
                                sum.blobs_written,
                                sum.donor_reused
                            ),
                            Err(e) => eprintln!(
                                "{} index.sync/v1 from {caller} failed: {e:#}",
                                jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                            ),
                        }
                    }
                    Err(e) => eprintln!(
                        "{} index.sync/v1 postgres connect failed: {e:#}",
                        jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f")
                    ),
                }
            });
        if let Err(e) = spawn_res {
            eprintln!(
                "{} index.sync/v1 thread spawn failed: {e:#}",
                jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f")
            );
        }
    }

    /// Runs the accept loop for an active `DataSockListener`. Returns `true`
    /// when `stop_fd` fired (exit outer loop) or `false` when the bus closed
    /// (reconnect).
    fn accept_loop(&self, listener: &mut agent_dp_wire::DataSockListener) -> bool {
        loop {
            let (notice, mut fds) = match listener.accept_or_stop(self.stop_fd) {
                Ok(Some(pair)) => pair,
                Ok(None) => return true,
                Err(agent_dp_wire::AcceptError::BadDelivery(msg)) => {
                    eprintln!(
                        "{} index.sync/v1 listener ignored malformed delivery: {msg}",
                        jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                    );
                    continue;
                }
                Err(agent_dp_wire::AcceptError::BusClosed(_)) => return false,
            };
            let Some(fd) = fds.pop() else {
                continue;
            };
            self.spawn_ingest_worker(notice.caller, UnixStream::from(fd));
        }
    }

    fn run(&self) {
        let mut watcher = BusDirWatcher::open_entries(self.bus_dir, |name| {
            name == agent_bus::dp::DATA_SOCKET_FILE.as_bytes()
        });

        loop {
            if self.stop_requested() {
                return;
            }
            if !self.data_sock.exists() && !self.wait_for_data_sock(&mut watcher, false) {
                return;
            }
            if self.stop_requested() {
                return;
            }
            // Drain pre-connect directory events BEFORE connecting so a concurrent
            // `data.sock` recreation during a failed connect still wakes `wait_for_data_sock`.
            let _ = watcher.refresh(self.bus_dir);
            watcher.drain_events(libc::POLLIN);

            let listen_params = agent_dp_wire::DataListenParams::reliable(
                agent_index::sync_wire::CAPABILITY_INDEX_SYNC_V1,
            );
            let mut listener = match agent_dp_wire::DataSockListener::register_or_stop(
                &self.data_sock,
                listen_params,
                Duration::from_secs(10),
                Some(self.stop_fd),
            ) {
                Ok(Some(l)) => l,
                Ok(None) => return,
                Err(e) => {
                    let is_not_running = matches!(
                        &e,
                        agent_dp_wire::DataSockError::Connect { source, .. }
                            if matches!(
                                source.kind(),
                                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                            )
                    ) || matches!(
                        &e,
                        agent_dp_wire::DataSockError::UnsafeParent { source, .. }
                            if source.kind() == std::io::ErrorKind::NotFound
                    );
                    if !is_not_running {
                        eprintln!(
                            "{} index.sync/v1 listener register failed on {}: {e}",
                            jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                            self.data_sock.display()
                        );
                    }
                    if !self.wait_for_data_sock(&mut watcher, true) {
                        return;
                    }
                    continue;
                }
            };

            if self.accept_loop(&mut listener) {
                return;
            }
        }
    }
}

/// Event-driven `data.sock` listener loop for `index.sync/v1` inside `agent index watch`.
pub(crate) fn run_index_sync_listener_loop(
    bus_dir: &Path,
    pg_url: &str,
    pg_schema: &str,
    cfg: &agent_index::config::Config,
    watch_socket: &Path,
    hub_host: &str,
    stop_rd: &UnixStream,
) {
    let listener_ctx = SyncListenerCtx {
        bus_dir,
        data_sock: agent_bus::dp::data_socket_path(bus_dir),
        pg_url,
        pg_schema,
        cfg,
        watch_socket,
        hub_host,
        stop_fd: stop_rd.as_raw_fd(),
        active_ingest: Arc::new(AtomicUsize::new(0)),
    };
    listener_ctx.run();
}
