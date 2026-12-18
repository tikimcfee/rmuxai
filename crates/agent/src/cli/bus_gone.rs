//! `agent bus run`'s watch on this host's agents namespace: when an agent's terminal
//! closes (its program killed, its session killed, the termd daemon stopping or dying), the
//! agent is recorded ended (gone) at once, and the status event says so, rather than when
//! the next reader resolves its status.
//!
//! No timers. It follows termd's terminal set (protocol 1.8, `terminals_follow`), which says
//! what changed when it changes; waiting for a change has no timeout. It starts following
//! when bus run starts, if the namespace runs, and again on an event that says an agent may
//! run there now (this host's lifecycle or status events) while it isn't following: a
//! namespace that isn't running is never polled. The first follow reconciles: every agent
//! whose terminal isn't in the set, and whose last report isn't ended, goes through
//! `terminal_closed` (the reboot case). A termd before 1.8 is said once and dialed again
//! only on a spawn (a new termd may have started); there is no fallback to status_follow.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use agent_service::AgentService;
use agent_termd::{
    FollowStart, FollowStopper, SetChange, TerminalsFollow, follow_terminals_with,
    is_follow_restart,
};

/// What a [`GoneWatcher`] says to the bus's log (its terminal).
pub type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// How long [`GoneWatcher::stop`] waits for the follow's thread: a termd that hangs mid-reply
/// can't hold up the bus's shutdown longer.
const STOP_WAIT: Duration = Duration::from_secs(2);

/// Follows a termd namespace's terminals and records the agents whose terminal closed.
#[derive(Clone)]
pub struct GoneWatcher {
    inner: Arc<Inner>,
}

struct Inner {
    ns: String,
    svc: Arc<AgentService>,
    log: Log,
    /// What a follow's requests wait for their replies (termd's 30s; tests shorten it).
    reply_timeout: Duration,
    state: Mutex<State>,
    /// How many times it dialed the namespace (tests).
    dials: std::sync::atomic::AtomicUsize,
    /// Held around each closed terminal's handling (tests hold it to order things).
    closing: Mutex<()>,
}

#[derive(Default)]
struct State {
    /// The follow running now: what stops it, and what says its thread ended.
    following: Option<(FollowStopper, mpsc::Receiver<()>)>,
    /// A follow is being dialed (outside the lock).
    dialing: bool,
    /// Bumped by each follow, so a follow's thread clears only its own entry.
    generation: u64,
    /// The set the last follow knew, when it ended without the namespace leaving and no
    /// follow took over yet: the next follow (or a namespace found not running) settles it.
    prev: Option<BTreeSet<String>>,
    /// A follow has started once: the first reconciles the agents against its set.
    reconciled: bool,
    /// The namespace's termd predates terminals_follow: only a spawn dials it again.
    unsupported: bool,
    said_unsupported: bool,
    stopped: bool,
}

/// What a [`GoneWatcher::ensure`] call was woken by.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Why {
    /// Bus run starting, a status event, a follow ending.
    Other,
    /// A spawned lifecycle event: a termd may have started, or been replaced.
    Spawned,
}

impl GoneWatcher {
    /// A watcher of namespace `ns`, recording through `svc`. It follows nothing until
    /// [`GoneWatcher::ensure`].
    pub fn new(ns: &str, svc: Arc<AgentService>, log: Log) -> Self {
        Self::with_reply_timeout(ns, svc, log, agent_termd::wire::REPLY_TIMEOUT)
    }

    /// [`GoneWatcher::new`] whose follows wait `reply_timeout` for a reply (tests).
    pub fn with_reply_timeout(
        ns: &str,
        svc: Arc<AgentService>,
        log: Log,
        reply_timeout: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                ns: ns.to_string(),
                svc,
                log,
                reply_timeout,
                state: Mutex::new(State::default()),
                dials: std::sync::atomic::AtomicUsize::new(0),
                closing: Mutex::new(()),
            }),
        }
    }

    /// How many times it dialed the namespace (tests).
    pub fn dials(&self) -> usize {
        self.inner.dials.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Holds back the handling of closed terminals until the guard drops (tests).
    pub fn hold_closes(&self) -> std::sync::MutexGuard<'_, ()> {
        self.inner.closing.lock().unwrap()
    }

    /// Starts following, unless it already does, was stopped, or the namespace's daemon
    /// isn't running or predates terminals_follow. Cheap to call on every event.
    pub fn ensure(&self) {
        self.inner.ensure(Why::Other, None);
    }

    /// ensure, for a spawned lifecycle event: a termd found too old is dialed again.
    pub fn ensure_spawned(&self) {
        self.inner.ensure(Why::Spawned, None);
    }

    /// Whether it follows now.
    pub fn following(&self) -> bool {
        self.inner.state.lock().unwrap().following.is_some()
    }

    /// Stops following, for good, and waits (at most STOP_WAIT) for the follow's thread.
    pub fn stop(&self) {
        let following = {
            let mut st = self.inner.state.lock().unwrap();
            st.stopped = true;
            st.following.take()
        };
        if let Some((stopper, done)) = following {
            stopper.stop();
            let _ = done.recv_timeout(STOP_WAIT);
        }
    }
}

impl Inner {
    /// ensure, `prev` being the set of a follow that just ended without the namespace
    /// leaving (a termd restart): the terminals in it that aren't in the new set closed
    /// meanwhile, and all of them did if the namespace is gone.
    fn ensure(self: &Arc<Self>, why: Why, prev: Option<BTreeSet<String>>) {
        let prev = {
            let mut st = self.state.lock().unwrap();
            if let Some(p) = prev {
                st.prev = Some(p);
            }
            if st.stopped || st.following.is_some() || st.dialing {
                return;
            }
            if st.unsupported && why != Why::Spawned {
                return;
            }
            st.dialing = true;
            st.prev.take()
        };
        // Dialed outside the lock: stop() never waits on a handshake.
        self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let res = follow_terminals_with(&self.ns, self.reply_timeout);
        let mut st = self.state.lock().unwrap();
        st.dialing = false;
        let (follow, set) = match res {
            Ok(FollowStart::Following(f, set)) => (f, set),
            Ok(FollowStart::NotRunning) => {
                st.unsupported = false;
                drop(st);
                // No holder answers: the namespace, and every terminal it had, is gone.
                for id in prev.iter().flatten() {
                    self.closed(id);
                }
                return;
            }
            Ok(FollowStart::Unsupported { proto }) => {
                st.unsupported = true;
                st.prev = prev;
                if !st.said_unsupported {
                    st.said_unsupported = true;
                    (self.log)(&format!(
                        "agent bus: g3d-termd in namespace {} speaks protocol {proto}, before terminals_follow (1.8): no gone events for its agents (their status still resolves ended)",
                        self.ns
                    ));
                }
                return;
            }
            Err(e) => {
                st.prev = prev;
                drop(st);
                (self.log)(&format!(
                    "agent bus: following namespace {}'s terminals: {e:#}",
                    self.ns
                ));
                return;
            }
        };
        st.unsupported = false;
        if st.stopped {
            return; // the follow drops, and closes
        }
        let stopper = match follow.stopper() {
            Ok(s) => s,
            Err(e) => {
                st.prev = prev;
                drop(st);
                (self.log)(&format!("agent bus: {e:#}"));
                return;
            }
        };
        let reconcile = !st.reconciled;
        st.reconciled = true;
        st.generation += 1;
        let generation = st.generation;
        let (done_tx, done_rx) = mpsc::channel();
        let me = Arc::clone(self);
        let start_set = set.clone();
        let thread = std::thread::Builder::new()
            .name("agent-bus-gone".to_string())
            .spawn(move || {
                me.run(follow, set, generation);
                let _ = done_tx.send(());
            });
        match thread {
            Ok(_) => st.following = Some((stopper, done_rx)),
            Err(e) => {
                st.prev = prev;
                drop(st);
                (self.log)(&format!("agent bus: starting the terminals follow: {e}"));
                return;
            }
        }
        drop(st);
        if let Some(prev) = prev {
            for id in prev.difference(&start_set) {
                self.closed(id);
            }
        }
        if reconcile {
            let (gone, errs) = self.svc.reconcile_terminals_in(&self.ns, &start_set);
            for name in gone {
                (self.log)(&format!(
                    "agent bus: {name}'s terminal is gone: ended (gone)"
                ));
            }
            for e in errs {
                (self.log)(&format!("agent bus: reconciling terminals: {e:#}"));
            }
        }
    }

    /// Reads the follow's changes until the namespace leaves or the connection ends.
    fn run(
        self: Arc<Self>,
        mut follow: Box<TerminalsFollow>,
        mut set: BTreeSet<String>,
        generation: u64,
    ) {
        let ended = loop {
            match follow.next_change() {
                Ok(SetChange::Created(id)) => {
                    set.insert(id);
                }
                Ok(SetChange::Closed(id)) => {
                    set.remove(&id);
                    self.closed(&id);
                }
                Ok(SetChange::Lagged) => match follow.refollow() {
                    Ok(now) => {
                        for id in set.difference(&now) {
                            self.closed(id);
                        }
                        set = now;
                    }
                    Err(e) => break Some(e),
                },
                // Every terminal's Closed came before it.
                Ok(SetChange::Leaving) => break None,
                Err(e) => break Some(e),
            }
        };
        drop(follow);
        let stopped = {
            let mut st = self.state.lock().unwrap();
            if st.generation == generation {
                st.following = None;
            }
            st.stopped
        };
        let Some(err) = ended else { return };
        if stopped {
            return;
        }
        if is_follow_restart(&err) {
            // termd's engine restarted (the holder keeps the socket, and the new brain
            // answers): follow again once, now, settling what closed meanwhile. A namespace
            // that went with it is found not running, and its terminals closed.
            self.ensure(Why::Other, Some(set));
        } else {
            // Something else: said, and not retried here. The next event follows again,
            // settling this set then.
            self.state.lock().unwrap().prev = Some(set);
            (self.log)(&format!(
                "agent bus: following namespace {}'s terminals stopped: {err:#}",
                self.ns
            ));
        }
    }

    fn closed(&self, id: &str) {
        let _held = self.closing.lock().unwrap();
        match self.svc.terminal_closed_in(&self.ns, id) {
            Ok(Some(agent)) => (self.log)(&format!(
                "agent bus: {agent}'s terminal {id} closed: ended (gone)"
            )),
            Ok(None) => {}
            Err(e) => (self.log)(&format!(
                "agent bus: recording the close of terminal {id}: {e:#}"
            )),
        }
    }
}

/// A log that writes each line to stderr, as bus run's output is its terminal.
pub fn stderr_log() -> Log {
    Arc::new(|line: &str| {
        let _ = writeln!(super::output::GoStdio::Stderr, "{line}");
    })
}

/// Manages one event-driven [`GoneWatcher`] per active termd namespace on this
/// host: seeded at `bus run` startup from the configured default namespace plus
/// every stored agent namespace, extended on demand when an agent spawns or
/// reports in a validated namespace, and pruned when a non-default namespace no
/// longer holds any stored agent.
#[derive(Clone)]
pub struct GoneWatchers {
    inner: Arc<WatchersInner>,
}

struct WatchersInner {
    default_ns: String,
    svc: Arc<AgentService>,
    log: Log,
    reply_timeout: Duration,
    watchers: Mutex<BTreeMap<String, GoneWatcher>>,
    stopped: AtomicBool,
}

fn effective_ns(ns: &str) -> &str {
    if ns.is_empty() {
        agent_base::config::DEFAULT_TERMD_NAMESPACE
    } else {
        ns
    }
}

impl GoneWatchers {
    pub fn new(default_ns: &str, svc: Arc<AgentService>, log: Log) -> Self {
        Self::with_reply_timeout(default_ns, svc, log, agent_termd::wire::REPLY_TIMEOUT)
    }

    /// [`GoneWatchers::new`] whose follows wait `reply_timeout` for a reply (tests).
    pub fn with_reply_timeout(
        default_ns: &str,
        svc: Arc<AgentService>,
        log: Log,
        reply_timeout: Duration,
    ) -> Self {
        let default_ns = effective_ns(default_ns).to_string();
        let gw = Self {
            inner: Arc::new(WatchersInner {
                default_ns,
                svc,
                log,
                reply_timeout,
                watchers: Mutex::new(BTreeMap::new()),
                stopped: AtomicBool::new(false),
            }),
        };
        let initial = gw.inner.svc.active_agent_namespaces();
        for ns in initial {
            let _ = gw.watcher_for(&ns);
        }
        gw
    }

    fn watcher_for(&self, ns: &str) -> Option<GoneWatcher> {
        if self.inner.stopped.load(Ordering::Acquire) {
            return None;
        }
        let eff = effective_ns(ns);
        if agent_base::config::validate_termd_namespace(eff).is_err() {
            return None;
        }
        let mut map = self.inner.watchers.lock().unwrap();
        if self.inner.stopped.load(Ordering::Acquire) {
            return None;
        }
        let w = map
            .entry(eff.to_string())
            .or_insert_with(|| {
                GoneWatcher::with_reply_timeout(
                    eff,
                    Arc::clone(&self.inner.svc),
                    Arc::clone(&self.inner.log),
                    self.inner.reply_timeout,
                )
            })
            .clone();
        Some(w)
    }

    /// Dispatches a host lifecycle event: spawns start/redial the namespace's
    /// watcher, removals prune unused non-default watchers without ever
    /// starting a watcher on the removed agent's namespace, and other changes
    /// ensure the namespace is watched.
    pub fn handle_agent_change(&self, ev: &agent_bus::AgentChangeEvent) {
        if ev.change == agent_bus::AGENT_CHANGE_SPAWNED {
            self.ensure_spawned_ns(&ev.namespace);
        } else if ev.change == agent_bus::AGENT_CHANGE_REMOVED {
            self.prune_ns(&ev.namespace);
        } else {
            self.ensure_ns(&ev.namespace);
        }
    }

    /// Removes and stops the watcher for `ns` when `ns` is not the host's
    /// default namespace and no stored agent currently lives in `ns`. Never
    /// starts a watcher; stops any removed watcher outside the map lock.
    pub fn prune_ns(&self, ns: &str) -> bool {
        let eff = effective_ns(ns);
        if eff == self.inner.default_ns {
            return false;
        }
        let removed = {
            let mut map = self.inner.watchers.lock().unwrap();
            if !map.contains_key(eff) {
                return false;
            }
            let Ok(agents) = self.inner.svc.storage().list_agents() else {
                return false;
            };
            if agents
                .iter()
                .any(|a| self.inner.svc.agent_namespace_for(a) == eff)
            {
                return false;
            }
            map.remove(eff)
        };
        if let Some(w) = removed {
            w.stop();
            return true;
        }
        false
    }

    /// Whether a watcher entry currently exists for `ns` (tests).
    pub fn has_watcher(&self, ns: &str) -> bool {
        let eff = effective_ns(ns);
        self.inner.watchers.lock().unwrap().contains_key(eff)
    }

    /// Whether `ns` currently has an active follow thread (tests).
    pub fn following_ns(&self, ns: &str) -> bool {
        let eff = effective_ns(ns);
        let w = self.inner.watchers.lock().unwrap().get(eff).cloned();
        w.is_some_and(|w| w.following())
    }

    /// Ensures every known active namespace (including any newly stored agent
    /// namespaces) is being followed.
    pub fn ensure_all(&self) {
        let active = self.inner.svc.active_agent_namespaces();
        for ns in active {
            if let Some(w) = self.watcher_for(&ns) {
                w.ensure();
            }
        }
    }

    /// Ensures `ns` is followed (empty resolves to
    /// [`agent_base::config::DEFAULT_TERMD_NAMESPACE`]).
    pub fn ensure_ns(&self, ns: &str) {
        if let Some(w) = self.watcher_for(ns) {
            w.ensure();
        }
    }

    /// Ensures `ns` is followed after a spawn lifecycle event (re-dialing even
    /// if a previous termd in `ns` predated `terminals_follow`).
    pub fn ensure_spawned_ns(&self, ns: &str) {
        if let Some(w) = self.watcher_for(ns) {
            w.ensure_spawned();
        }
    }

    /// Ensures the namespace of `agent_name` (from the store) is followed,
    /// falling back to `ensure_all` if the agent record isn't found.
    pub fn ensure_agent(&self, agent_name: &str) {
        if !agent_name.is_empty()
            && let Ok(agent) = self.inner.svc.agent(agent_name)
        {
            self.ensure_ns(self.inner.svc.agent_namespace_for(&agent));
            return;
        }
        self.ensure_all();
    }

    /// Stops every namespace watcher.
    pub fn stop(&self) {
        self.inner.stopped.store(true, Ordering::Release);
        let all: Vec<GoneWatcher> = {
            let mut map = self.inner.watchers.lock().unwrap();
            std::mem::take(&mut *map).into_values().collect()
        };
        for w in all {
            w.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::net::UnixListener;

    use agent_backend::Registry;
    use agent_base::config::Config;
    use agent_store::Store;
    use agent_termd::testing::EnvGuard;
    use g3d_wire::frame::{self, FrameDecoder, ty};
    use serde_json::json;

    #[test]
    fn unsupported_protocol_logs_once_and_redials_only_on_spawn() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::Builder::new()
            .prefix("rmux-g17-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let dir_str = dir.path().to_string_lossy().into_owned();
        env.set("G3D_TERMD_DIR", &dir_str);
        env.set(agent_termd::TEST_SERVER_ENV, &dir_str);
        env.remove("G3D_TERMD_SOCKET");

        let ns = "old17";
        let sock = dir.path().join(format!("termd-{ns}.sock"));
        let ln = UnixListener::bind(&sock).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_srv = Arc::clone(&stop);
        let srv = std::thread::spawn(move || {
            for conn in ln.incoming() {
                if stop_srv.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut conn) = conn else {
                    break;
                };
                let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
                let mut buf = [0u8; 4096];
                let got_hello = loop {
                    if let Ok(Some(f)) = dec.next_frame() {
                        break f.ty == ty::HELLO;
                    }
                    match conn.read(&mut buf) {
                        Ok(0) | Err(_) => break false,
                        Ok(n) => dec.feed(&buf[..n]),
                    }
                };
                if !got_hello {
                    continue;
                }
                let welcome = json!({
                    "proto": [1, 7],
                    "daemon": "g3d-termd/old",
                    "engine": "mock",
                    "ns": ns,
                    "pid": std::process::id(),
                    "features": ["status"],
                    "max_frame": frame::DEFAULT_MAX_FRAME,
                });
                let _ = conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome));
            }
        });

        let store = Arc::new(Store::open(dir.path().join("rmuxai.db")).unwrap());
        let ops = Arc::new(agent_termd::Client::new(agent_termd::Options::default()).unwrap());
        let svc = Arc::new(AgentService::new(
            Config {
                termd_namespace: ns.to_string(),
                ..Default::default()
            },
            store,
            ops,
            Arc::new(Registry::new()),
            "test",
        ));
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let logs_cb = Arc::clone(&logs);
        let log: Log = Arc::new(move |msg: &str| logs_cb.lock().unwrap().push(msg.to_string()));
        let watcher = GoneWatcher::with_reply_timeout(ns, svc, log, Duration::from_secs(2));

        // First dial sees proto 1.7 (before 1.8 terminals_follow): logs once and stays unfollowed.
        watcher.ensure();
        assert_eq!(watcher.dials(), 1);
        assert!(!watcher.following());
        assert_eq!(logs.lock().unwrap().len(), 1);
        assert!(logs.lock().unwrap()[0].contains("before terminals_follow (1.8)"));

        // Non-spawn ensure does not re-dial an unsupported daemon.
        watcher.ensure();
        assert_eq!(watcher.dials(), 1);
        assert_eq!(logs.lock().unwrap().len(), 1);

        // Spawn event re-dials once (a newer termd may have started) without duplicating the log.
        watcher.ensure_spawned();
        assert_eq!(watcher.dials(), 2);
        assert!(!watcher.following());
        assert_eq!(logs.lock().unwrap().len(), 1);

        watcher.stop();
        stop.store(true, Ordering::Release);
        let _ = std::os::unix::net::UnixStream::connect(&sock);
        let _ = srv.join();
    }
}
