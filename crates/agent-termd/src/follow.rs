//! Following a namespace's set of terminals (termd protocol 1.8, `terminals_follow`): the
//! terminals there now, then each one created or closed, as it happens, with no interval.

use std::collections::BTreeSet;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;

use anyhow::{Context as _, Result};

use crate::wire::{dial_namespace, is_not_running};

/// The `WELCOME` feature a daemon that serves `terminals_follow` names.
pub const FEATURE_TERMINALS_FOLLOW: &str = "terminals_follow";

/// What [`follow_terminals`] found.
pub enum FollowStart {
    /// No daemon runs in the namespace.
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
    let mut client = match dial_namespace(ns) {
        Ok(c) => c,
        Err(e) if is_not_running(&e) => return Ok(FollowStart::NotRunning),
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
    let set = ids(client
        .terminals_follow()
        .context("termd terminals_follow")?);
    Ok(FollowStart::Following(
        Box::new(TerminalsFollow { client }),
        set,
    ))
}

fn ids(terminals: Vec<g3d_wire::TermInfo>) -> BTreeSet<String> {
    terminals.into_iter().map(|t| t.id).collect()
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

    /// Blocks for the next change. An error is the connection ending without the namespace
    /// leaving: a daemon restart, or [`FollowStopper::stop`].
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

    /// Follows again after [`SetChange::Lagged`]: the set now.
    pub fn refollow(&mut self) -> Result<BTreeSet<String>> {
        Ok(ids(self
            .client
            .terminals_follow()
            .context("termd terminals_follow")?))
    }
}
