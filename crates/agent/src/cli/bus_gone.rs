//! `agent bus run`'s watch on this host's agents namespace: when an agent's terminal
//! closes (its program killed, its session killed, the termd daemon stopping), the agent is
//! recorded ended (gone) at once, and the status event says so, rather than when the next
//! reader resolves its status.
//!
//! No timers. It follows termd's terminal set (protocol 1.8, `terminals_follow`), which says
//! what changed when it changes. It starts following when bus run starts, if the namespace
//! runs, and again on an event that says an agent may run there now (this host's lifecycle or
//! status events) while it isn't following: a namespace that isn't running is never polled.
//! A termd before 1.8 is said once and never followed (its agents' gone is what status
//! resolves); there is no fallback to status_follow.

use std::collections::BTreeSet;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use agent_service::AgentService;
use agent_termd::{FollowStart, FollowStopper, SetChange, TerminalsFollow, follow_terminals};

/// What a [`GoneWatcher`] says to the bus's log (its terminal).
pub type Log = Arc<dyn Fn(&str) + Send + Sync>;

/// Follows a termd namespace's terminals and records the agents whose terminal closed.
#[derive(Clone)]
pub struct GoneWatcher {
    inner: Arc<Inner>,
}

struct Inner {
    ns: String,
    svc: Arc<AgentService>,
    log: Log,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The follow running now, and its thread.
    following: Option<(FollowStopper, JoinHandle<()>)>,
    /// Bumped by each follow, so a follow's thread clears only its own entry.
    generation: u64,
    /// The namespace's termd predates terminals_follow: said once.
    said_unsupported: bool,
    stopped: bool,
}

impl GoneWatcher {
    /// A watcher of namespace `ns`, recording through `svc`. It follows nothing until
    /// [`GoneWatcher::ensure`].
    pub fn new(ns: &str, svc: Arc<AgentService>, log: Log) -> Self {
        Self {
            inner: Arc::new(Inner {
                ns: ns.to_string(),
                svc,
                log,
                state: Mutex::new(State::default()),
            }),
        }
    }

    /// Starts following, unless it already does, was stopped, or the namespace's daemon
    /// isn't running or predates terminals_follow. Cheap to call on every event.
    pub fn ensure(&self) {
        self.inner.ensure(None);
    }

    /// Whether it follows now.
    pub fn following(&self) -> bool {
        self.inner.state.lock().unwrap().following.is_some()
    }

    /// Stops following, for good, and waits for the follow's thread.
    pub fn stop(&self) {
        let following = {
            let mut st = self.inner.state.lock().unwrap();
            st.stopped = true;
            st.following.take()
        };
        if let Some((stopper, thread)) = following {
            stopper.stop();
            let _ = thread.join();
        }
    }
}

impl Inner {
    /// ensure, after a follow whose set was `prev` ended without the namespace leaving (a
    /// termd restart): the terminals in `prev` that aren't in the new set closed meanwhile.
    fn ensure(self: &Arc<Self>, prev: Option<BTreeSet<String>>) {
        let mut st = self.state.lock().unwrap();
        if st.stopped || st.following.is_some() {
            return;
        }
        let (follow, set) = match follow_terminals(&self.ns) {
            Ok(FollowStart::Following(f, set)) => (f, set),
            Ok(FollowStart::NotRunning) => return,
            Ok(FollowStart::Unsupported { proto }) => {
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
                (self.log)(&format!(
                    "agent bus: following namespace {}'s terminals: {e:#}",
                    self.ns
                ));
                return;
            }
        };
        let stopper = match follow.stopper() {
            Ok(s) => s,
            Err(e) => {
                (self.log)(&format!("agent bus: {e:#}"));
                return;
            }
        };
        if let Some(prev) = prev {
            for id in prev.difference(&set) {
                self.closed(id);
            }
        }
        st.generation += 1;
        let generation = st.generation;
        let me = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("agent-bus-gone".to_string())
            .spawn(move || me.run(follow, set, generation));
        match thread {
            Ok(t) => st.following = Some((stopper, t)),
            Err(e) => (self.log)(&format!("agent bus: starting the terminals follow: {e}")),
        }
    }

    /// Reads the follow's changes until the namespace leaves or the connection ends.
    fn run(
        self: Arc<Self>,
        mut follow: Box<TerminalsFollow>,
        mut set: BTreeSet<String>,
        generation: u64,
    ) {
        let restarted = loop {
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
                    Err(_) => break true,
                },
                // Every terminal's Closed came before it.
                Ok(SetChange::Leaving) => break false,
                Err(_) => break true,
            }
        };
        let stopped = {
            let mut st = self.state.lock().unwrap();
            if st.generation == generation {
                st.following = None; // this thread's own: detached as it ends
            }
            st.stopped
        };
        // A connection that ended without the namespace leaving is a termd restart: follow
        // the daemon that took over, once, now. If none answers, the next event retries.
        if restarted && !stopped {
            self.ensure(Some(set));
        }
    }

    fn closed(&self, id: &str) {
        match self.svc.terminal_closed(id) {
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
