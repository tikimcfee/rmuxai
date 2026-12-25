//! What each row offers, why an action is off, the `agent` command line it runs, and what a
//! confirmation names before anything destructive runs.

mod action;
mod offers;
mod rpc;
mod tasks;

#[cfg(test)]
mod tests_offers;
#[cfg(test)]
mod tests_rpc;

use crate::history::command_line;

pub use action::Action;
pub use offers::{
    AgentOffers, address, agent_offers, backup, cleanup_confirm, friction_resolve, manager_spawn,
    not_running, prune, prune_confirm, prune_dry_run, track, untrack_confirm,
};
pub use rpc::{ActionRpc, ActionRpcError, RpcTarget};
pub use tasks::{
    TaskOffers, task_block, task_cancel_confirm, task_claim, task_done, task_offers, task_release,
    task_update_state,
};

/// Maximum resolution length enforced by schema v3 closing rules.
pub const MAX_RESOLUTION_CHARS: usize = 2_000;

const V3_STATE_HINT: &str = "states are open, active, blocked, done, cancelled; checks, landings and installs are badges now (agent run --task, land-check)";

/// An `agent` command: its arguments, without the binary, optionally carrying the typed
/// [`Action`] it was built from.
///
/// When built via [`Command::from_action`] (or `commands::*`), [`Self::args`] is derived from
/// the [`Action`] at construction; editing [`Self::args`] afterwards does not update
/// [`Self::action`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub args: Vec<String>,
    action: Option<Action>,
}

impl Command {
    pub fn new<S: AsRef<str>>(args: &[S]) -> Command {
        Command {
            args: args.iter().map(|s| s.as_ref().to_string()).collect(),
            action: None,
        }
    }
    /// Builds a command from a typed [`Action`], deriving [`Self::args`] from it so the
    /// typed representation and CLI argv share one source of truth.
    pub fn from_action(action: Action) -> Command {
        let args = action.to_args();
        Command {
            args,
            action: Some(action),
        }
    }
    /// The typed action this command represents, if built by `commands::*` or
    /// [`Command::from_action`]. Editing [`Self::args`] directly does not update this value.
    pub fn action(&self) -> Option<&Action> {
        self.action.as_ref()
    }
    /// As a person would type it (or `rpc <op> ...` for RPC-only control.sock ops).
    pub fn line(&self) -> String {
        if self.args.first().map(String::as_str) == Some("rpc") {
            let mut s = String::from("rpc");
            for a in &self.args[1..] {
                s.push(' ');
                s.push_str(&crate::history::quote(a));
            }
            return s;
        }
        command_line(&self.args)
    }
}

/// What a command did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub command: Command,
    /// `None` if it didn't run or was killed by a signal.
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub elapsed_ms: u128,
    /// Why it couldn't start, or that it wasn't run (fixture mode).
    pub error: String,
}

impl Output {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }

    /// One line: the command and how it ended.
    pub fn summary(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) => self.error.clone(),
            (Some(c), true) => format!("exit {c}"),
            (None, true) => "killed".to_string(),
        };
        format!("{} → {end} ({}ms)", self.command.line(), self.elapsed_ms)
    }

    /// A short title: how it ended, and the start of the command.
    pub fn headline(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) if self.error.starts_with("not run") => "not run".to_string(),
            (_, false) => "couldn't run".to_string(),
            (Some(0), true) => "done".to_string(),
            (Some(c), true) => format!("failed (exit {c})"),
            (None, true) => "killed".to_string(),
        };
        format!("{end}: {}", crate::clip(&self.command.line(), 56))
    }

    /// Everything it printed, for a person.
    pub fn text(&self) -> String {
        let mut s = String::new();
        if !self.error.is_empty() {
            s.push_str(&self.error);
            s.push('\n');
        }
        if !self.stdout.trim().is_empty() {
            s.push_str(self.stdout.trim_end());
            s.push('\n');
        }
        if !self.stderr.trim().is_empty() {
            if !s.is_empty() {
                s.push('\n');
            }
            s.push_str(self.stderr.trim_end());
            s.push('\n');
        }
        if s.is_empty() {
            s.push_str("(no output)\n");
        }
        s
    }
}

/// An action a row offers, ready to run or off with why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Offer {
    Ready(Command),
    Off(String),
}

impl Offer {
    pub fn command(&self) -> Option<&Command> {
        match self {
            Offer::Ready(c) => Some(c),
            Offer::Off(_) => None,
        }
    }
    pub fn action(&self) -> Option<&Action> {
        self.command().and_then(Command::action)
    }
    pub fn why_off(&self) -> Option<&str> {
        match self {
            Offer::Ready(_) => None,
            Offer::Off(w) => Some(w),
        }
    }
}

/// A question asked before a destructive command runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Confirm {
    pub title: String,
    /// Names exactly what the command touches.
    pub body: String,
    /// The confirming button's text.
    pub yes: String,
    pub command: Command,
}

impl Confirm {
    pub fn action(&self) -> Option<&Action> {
        self.command.action()
    }
}
