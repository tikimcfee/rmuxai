//! `agent bus run`'s watch on the `g3d-termd` socket directory: when a
//! namespace starts or stops (its `termd-<ns>.sock` appears, goes, or is
//! re-attributed once listening), the running set is read again and, if it
//! changed, the bus publishes `changed{agents}`, so readers of
//! `HostView.termd_namespaces` refetch. No timers: it waits on the directory.

use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use anyhow::Context as _;

use super::bus_dir_watch::BusDirWatcher;
use super::bus_sock::wake_fd;
use super::signals::nonblocking_pipe;

/// Whether a socket-dir entry is a namespace's socket, `termd-<ns>.sock`.
fn is_termd_socket_name(name: &[u8]) -> bool {
    name.len() > "termd-.sock".len() && name.starts_with(b"termd-") && name.ends_with(b".sock")
}

/// The live namespaces now: those [`agent_termd::running_termd_namespaces`]
/// finds, or none when the socket dir can't be read safely (the same answer
/// `HostView.termd_namespaces` gives).
fn running() -> Vec<String> {
    agent_termd::running_termd_namespaces().unwrap_or_default()
}

/// Watches the socket dir until dropped, calling `on_change` with the new set
/// each time the running namespaces change.
pub struct TermdNsWatcher {
    stop: Arc<AtomicBool>,
    wake_wr: OwnedFd,
    thread: Option<JoinHandle<()>>,
}

impl TermdNsWatcher {
    pub fn start(on_change: impl Fn(&[String]) + Send + 'static) -> anyhow::Result<Self> {
        let dir = agent_termd::socket_dir();
        let (wake_rd, wake_wr) = nonblocking_pipe().context("creating termd watch wake pipe")?;
        let stop = Arc::new(AtomicBool::new(false));
        // Armed before the first read, so a namespace starting in between still wakes it.
        let mut watcher = BusDirWatcher::open_entries(&dir, is_termd_socket_name);
        let stop_t = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("termd-ns-watch".into())
            .spawn(move || {
                // Read on this thread, after the watch is armed: dialing every group
                // never holds up the bus's start.
                let mut known = running();
                loop {
                    watcher.wait_or_wake(wake_rd.as_raw_fd(), &stop_t);
                    if stop_t.load(Ordering::SeqCst) {
                        return;
                    }
                    for _ in 0..8 {
                        if !watcher.refresh(&dir) {
                            break;
                        }
                    }
                    let now = running();
                    if now != known {
                        on_change(&now);
                        known = now;
                    }
                }
            })
            .context("spawning termd namespace watcher")?;
        Ok(Self {
            stop,
            wake_wr,
            thread: Some(thread),
        })
    }
}

impl Drop for TermdNsWatcher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        wake_fd(self.wake_wr.as_raw_fd());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn termd_socket_names() {
        assert!(is_termd_socket_name(b"termd-agents.sock"));
        assert!(is_termd_socket_name(b"termd-rs-stage.sock"));
        for other in [
            &b"termd-.sock"[..],
            b"termd-agents.sock.lock",
            b"termd-agents.sock.holder",
            b"termd-agents.log",
            b"wall-agents.sock",
            b"",
        ] {
            assert!(!is_termd_socket_name(other), "{other:?}");
        }
    }

    #[test]
    fn reports_a_namespace_starting_and_stopping() {
        crate::require_termd!();
        let srv = agent_termd::testing::setup();
        let (tx, rx) = mpsc::channel();
        let _watch = TermdNsWatcher::start(move |set| {
            let _ = tx.send(set.to_vec());
        })
        .unwrap();
        let wait = Duration::from_secs(10);

        // A file beside the sockets that isn't one changes nothing; the namespace starting does.
        std::fs::write(srv.dir().join("termd-ns-a.log"), b"noise").unwrap();
        agent_termd::testing::create_terminal_in_dir(srv.dir(), "ns-a", "t1").unwrap();
        assert_eq!(rx.recv_timeout(wait).unwrap(), vec!["ns-a".to_string()]);

        srv.new_client("ns-a").unwrap().stop_daemon().unwrap();
        assert_eq!(rx.recv_timeout(wait).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn reports_namespace_when_socket_dir_starts_missing() {
        crate::require_termd!();
        struct StopOnDrop(std::path::PathBuf);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                agent_termd::testing::stop_all(&self.0);
            }
        }

        let mut srv = agent_termd::testing::setup();
        let fresh_dir = srv.dir().join("missing-parent").join("g3d");
        srv.env().set("G3D_TERMD_DIR", &fresh_dir);
        srv.env().set(agent_termd::TEST_SERVER_ENV, &fresh_dir);
        let _cleanup = StopOnDrop(fresh_dir.clone());
        assert!(!fresh_dir.exists());

        let (tx, rx) = mpsc::channel();
        let _watch = TermdNsWatcher::start(move |set| {
            let _ = tx.send(set.to_vec());
        })
        .unwrap();
        let wait = Duration::from_secs(10);

        // Auto-starting `default` creates the missing socket directory tree and
        // binds `termd-default.sock`; the watcher must transition from its
        // ancestor watch to the new directory and report `["default"]`.
        let raw = agent_termd::dial_or_start_raw_socket("default", "").unwrap();
        let mut client = g3d::Client::handshake(raw, "watch-missing-test").unwrap();
        let _: serde_json::Value = client.request(g3d_wire::Op::Ping).unwrap();
        drop(client);

        assert_eq!(rx.recv_timeout(wait).unwrap(), vec!["default".to_string()]);
        agent_termd::stop_socket(fresh_dir.join("termd-default.sock")).unwrap();
        assert_eq!(rx.recv_timeout(wait).unwrap(), Vec::<String>::new());
    }
}
