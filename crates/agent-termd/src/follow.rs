//! Following a namespace's set of terminals (termd protocol 1.8, `terminals_follow`): the
//! terminals there now, then each one created or closed, as it happens, with no interval.

use std::collections::BTreeSet;
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Context as _, Result};

use crate::wire::{REPLY_TIMEOUT, dial_namespace, is_not_running, is_wire_code};

/// The `WELCOME` feature a daemon that serves `terminals_follow` names.
pub const FEATURE_TERMINALS_FOLLOW: &str = "terminals_follow";

/// What [`follow_terminals`] found.
pub enum FollowStart {
    /// No daemon runs in the namespace: no holder answers its socket, so it and every
    /// terminal in it are gone.
    NotRunning,
    /// The daemon predates `terminals_follow` (protocol 1.8): its protocol version.
    Unsupported { proto: String },
    /// Following: the terminals there now (their ids), and the changes from then on.
    Following(Box<TerminalsFollow>, BTreeSet<String>),
}

/// A change to the followed set, from [`TerminalsFollow::next_change`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetChange {
    Created(String),
    Closed(String),
    /// The daemon dropped this follower behind its bound: no more changes come until
    /// [`TerminalsFollow::refollow`], which answers the set afresh.
    Lagged,
    /// The namespace is leaving: every terminal's `Closed` came before this, and the
    /// connection closes next.
    Leaving,
}

/// A connection that follows a namespace's terminals.
pub struct TerminalsFollow {
    client: g3d::Client,
    /// What a request on it (the follow, a refollow) waits for its reply.
    reply_timeout: Duration,
}

/// Ends a [`TerminalsFollow`] from another thread: its blocked [`TerminalsFollow::next_change`]
/// returns an error.
pub struct FollowStopper(UnixStream);

impl FollowStopper {
    pub fn stop(&self) {
        let _ = self.0.shutdown(Shutdown::Both);
    }
}

/// Starts following namespace `ns`'s terminals.
pub fn follow_terminals(ns: &str) -> Result<FollowStart> {
    follow_terminals_with(ns, REPLY_TIMEOUT)
}

/// [`follow_terminals`], its requests waiting `reply_timeout` for their replies (tests
/// shorten it). Waiting for changes has no timeout: a quiet namespace is no error.
pub fn follow_terminals_with(ns: &str, reply_timeout: Duration) -> Result<FollowStart> {
    let client = match dial_namespace(ns) {
        Ok(c) => c,
        // A reset (or a broken pipe as HELLO goes) as it connects is one that raced in as
        // the namespace left (PROTOCOL.md "Restarts", 2): gone too. The caller checks each
        // terminal against termd again before it records anything.
        Err(e) if is_not_running(&e) || is_cut_off(&e) => return Ok(FollowStart::NotRunning),
        Err(e) => return Err(e),
    };
    if !client
        .welcome
        .features
        .iter()
        .any(|f| f == FEATURE_TERMINALS_FOLLOW)
    {
        return Ok(FollowStart::Unsupported {
            proto: format!("{}.{}", client.welcome.proto[0], client.welcome.proto[1]),
        });
    }
    client.set_read_timeout(Some(reply_timeout))?;
    let mut follow = TerminalsFollow {
        client,
        reply_timeout,
    };
    let set = follow.refollow()?;
    Ok(FollowStart::Following(Box::new(follow), set))
}

fn ids(terminals: Vec<g3d_wire::TermInfo>) -> BTreeSet<String> {
    terminals.into_iter().map(|t| t.id).collect()
}

/// Whether err is the connection cut off by its peer: reset, or a broken pipe.
fn is_cut_off(err: &anyhow::Error) -> bool {
    io_kinds(err).any(|k| {
        matches!(
            k,
            io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
        )
    })
}

/// The kinds of the I/O errors in err's chain, bare or in a g3d client error.
fn io_kinds(err: &anyhow::Error) -> impl Iterator<Item = io::ErrorKind> + '_ {
    err.chain().filter_map(|e| {
        e.downcast_ref::<io::Error>()
            .map(io::Error::kind)
            .or_else(|| match e.downcast_ref::<g3d::ClientError>() {
                Some(g3d::ClientError::Io(ioe)) => Some(ioe.kind()),
                _ => None,
            })
    })
}

/// Whether a follow's error is its daemon restarting (PROTOCOL.md "Restarts"): the
/// connection closed (end of file, reset, a broken pipe), or the daemon said `ERROR`
/// `restart`. Follow again at once: the holder keeps the socket, and the new brain answers.
pub fn is_follow_restart(err: &anyhow::Error) -> bool {
    if is_wire_code(err, "restart") {
        return true;
    }
    io_kinds(err).any(|k| {
        matches!(
            k,
            io::ErrorKind::UnexpectedEof
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
        )
    })
}

impl TerminalsFollow {
    /// What stops this follow from another thread.
    pub fn stopper(&self) -> Result<FollowStopper> {
        Ok(FollowStopper(
            self.client
                .try_clone_stream()
                .context("cloning the follow's socket")?,
        ))
    }

    /// Blocks for the next change, for as long as none comes. An error is the connection
    /// ending without the namespace leaving: a daemon restart ([`is_follow_restart`]), a
    /// [`FollowStopper::stop`], or something else gone wrong.
    pub fn next_change(&mut self) -> Result<SetChange> {
        loop {
            let ev = self
                .client
                .next_set_event()
                .context("termd terminals_follow")?;
            return Ok(match ev {
                g3d::SetEvent::Change(g3d_wire::TerminalChange::Created(t)) => {
                    SetChange::Created(t.id)
                }
                g3d::SetEvent::Change(g3d_wire::TerminalChange::Closed { id, .. }) => {
                    SetChange::Closed(id)
                }
                g3d::SetEvent::Change(_) => continue, // exited, or a change a later termd adds
                g3d::SetEvent::Lagged => SetChange::Lagged,
                g3d::SetEvent::Leaving { .. } => SetChange::Leaving,
            });
        }
    }

    /// Follows (again, after [`SetChange::Lagged`]): the set now. Its reply waits the reply
    /// timeout; the changes after it, none.
    pub fn refollow(&mut self) -> Result<BTreeSet<String>> {
        self.client.set_read_timeout(Some(self.reply_timeout))?;
        let set = self
            .client
            .terminals_follow()
            .context("termd terminals_follow");
        self.client.set_read_timeout(None)?;
        Ok(ids(set?))
    }
}

/// Event-driven activity watch on a single `g3d-termd` terminal session: opens
/// a read-only `Role::Watch` `Mode::Raw` subscription and raises a coalesced
/// non-blocking wake pipe whenever output, repaint, terminal events, or
/// session/daemon close arrive.
pub struct SessionActivityWatch {
    wake_rd: OwnedFd,
    pending: Arc<AtomicBool>,
    stopper: UnixStream,
    thread: Option<JoinHandle<()>>,
}

impl SessionActivityWatch {
    /// Underlying non-blocking wake pipe fd, pollable with `POLLIN`.
    pub fn raw_fd(&self) -> RawFd {
        self.wake_rd.as_raw_fd()
    }

    /// Drains queued wake bytes BEFORE clearing `pending` so no concurrent
    /// wakeup from the reader thread can be lost.
    pub fn drain(&self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: non-blocking read from our owned wake pipe.
            let n =
                unsafe { libc::read(self.wake_rd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n <= 0 {
                break;
            }
        }
        self.pending.store(false, Ordering::SeqCst);
    }
}

impl Drop for SessionActivityWatch {
    fn drop(&mut self) {
        let _ = self.stopper.shutdown(Shutdown::Both);
        if let Some(th) = self.thread.take() {
            let _ = th.join();
        }
    }
}

/// Subscribes read-only to `session` in namespace `ns` and returns a
/// [`SessionActivityWatch`] whose [`raw_fd`](SessionActivityWatch::raw_fd)
/// wakes on terminal output or session close.
pub fn watch_session_activity(ns: &str, session: &str) -> Result<SessionActivityWatch> {
    watch_session_activity_with(ns, session, REPLY_TIMEOUT)
}

/// Like [`watch_session_activity`], bounding the subscribe handshake reply by
/// `reply_timeout`.
pub fn watch_session_activity_with(
    ns: &str,
    session: &str,
    reply_timeout: Duration,
) -> Result<SessionActivityWatch> {
    let mut fds = [0 as RawFd; 2];
    // SAFETY: valid 2-element fd array for pipe(2).
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error()).context("creating session activity wake pipe");
    }
    // SAFETY: freshly created owned pipe fds.
    let wake_rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let wake_wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [wake_rd.as_raw_fd(), wake_wr.as_raw_fd()] {
        // SAFETY: setting FD_CLOEXEC and O_NONBLOCK on our owned pipe fds.
        unsafe {
            let fl = libc::fcntl(fd, libc::F_GETFD);
            if fl >= 0 {
                let _ = libc::fcntl(fd, libc::F_SETFD, fl | libc::FD_CLOEXEC);
            }
            let st = libc::fcntl(fd, libc::F_GETFL);
            if st >= 0 {
                let _ = libc::fcntl(fd, libc::F_SETFL, st | libc::O_NONBLOCK);
            }
        }
    }

    let mut client = dial_namespace(ns)?;
    client.set_read_timeout(Some(reply_timeout))?;
    let sub: g3d_wire::SubscribeReply = client
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: session.to_owned(),
            mode: g3d_wire::Mode::Raw,
            role: g3d_wire::Role::Watch,
            history_rows: Some(0),
            flow: Some(g3d_wire::Flow::Lossy),
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .context("subscribing to session activity")?;
    let stopper = client
        .try_clone_stream()
        .context("cloning session activity socket")?;
    client.set_read_timeout(None)?;

    let pending = Arc::new(AtomicBool::new(false));
    let pending_bg = Arc::clone(&pending);
    let handle = sub.handle;
    let thread = thread::Builder::new()
        .name("termd-session-watch".into())
        .spawn(move || {
            let poke = || {
                if !pending_bg.swap(true, Ordering::SeqCst) {
                    let b = [1u8];
                    // SAFETY: non-blocking 1-byte write to owned wake pipe.
                    unsafe {
                        let _ = libc::write(wake_wr.as_raw_fd(), b.as_ptr().cast(), 1);
                    }
                }
            };
            loop {
                match client.read_frame() {
                    Ok(f)
                        if f.stream == handle
                            && matches!(
                                f.ty,
                                g3d_wire::frame::ty::OUTPUT
                                    | g3d_wire::frame::ty::REPAINT
                                    | g3d_wire::frame::ty::EVENT
                            ) =>
                    {
                        poke();
                    }
                    Ok(_) => {}
                    Err(_) => {
                        poke();
                        break;
                    }
                }
            }
        })
        .context("spawning session activity watcher")?;

    Ok(SessionActivityWatch {
        wake_rd,
        pending,
        stopper,
        thread: Some(thread),
    })
}
