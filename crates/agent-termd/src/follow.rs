//! Following a namespace's set of terminals (termd protocol 1.8, `terminals_follow`): the
//! terminals there now, then each one created or closed, as it happens, with no interval.

use std::collections::BTreeSet;
use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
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
