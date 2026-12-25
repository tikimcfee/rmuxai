//! Schema v3 task state-machine offers and confirmations (`claim`, `release`,
//! `unblock`, `done`, `update --state`, `block`, `cancel`).

use agent_manage::{TaskRow, View};

use crate::tasks;
use crate::text::clean_line;

use super::V3_STATE_HINT;
use super::action::Action;
use super::rpc::validate_resolution;
use super::{Command, Confirm, Offer};

/// Zero-input button offers for a selected task row. Actions that require a resolution or
/// reason (`task_done`, `task_cancel_confirm`, `task_block`) have dedicated builders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOffers {
    pub claim: Offer,
    pub release: Offer,
    pub unblock: Offer,
    pub reopen: Offer,
}

pub fn task_offers(view: &View, index: usize) -> TaskOffers {
    let t = &view.tasks[index];
    let unblock = if t.state == "blocked" {
        task_update_state(view, index, "unblock", "", "")
    } else {
        Offer::Off(format!("{} is {}, not blocked", t.id, t.state))
    };
    let reopen = if tasks::is_terminal(t) {
        task_update_state(view, index, "open", "", "")
    } else {
        Offer::Off(format!(
            "{} is {}: only closed tasks can be reopened",
            t.id, t.state
        ))
    };
    TaskOffers {
        claim: task_claim(view, index, ""),
        release: task_release(view, index, ""),
        unblock,
        reopen,
    }
}

/// `agent task claim [--as=<owner>] -- <id>`: only for open tasks.
pub fn task_claim(view: &View, index: usize, as_owner: &str) -> Offer {
    let t = &view.tasks[index];
    if t.state != "open" {
        return Offer::Off(format!(
            "{} is {}: only open tasks can be claimed",
            t.id, t.state
        ));
    }
    let owner = as_owner.trim();
    Offer::Ready(Command::from_action(Action::TaskClaim {
        id: t.id.clone(),
        as_owner: (!owner.is_empty()).then(|| owner.to_string()),
    }))
}

/// `agent task update --release [--note=<note>] -- <id>`: clears ownership (moves `active -> open`).
pub fn task_release(view: &View, index: usize, note: &str) -> Offer {
    let t = &view.tasks[index];
    if tasks::is_terminal(t) {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    if t.owner.is_empty() {
        return Offer::Off(format!("{} has no owner to release", t.id));
    }
    let note = note.trim();
    Offer::Ready(Command::from_action(Action::TaskRelease {
        id: t.id.clone(),
        note: (!note.is_empty()).then(|| note.to_string()),
    }))
}

/// `agent task done --resolution=<resolution> -- <id>`: closes any non-terminal task with a
/// required resolution (1..=2000 characters).
pub fn task_done(view: &View, index: usize, resolution: &str) -> Offer {
    task_update_state(view, index, "done", resolution, "")
}

/// Validated state transition inputs for a single [`TaskRow`].
struct TaskTransition<'a> {
    task: &'a TaskRow,
    target: &'a str,
    resolution: &'a str,
    note: Option<String>,
}

impl<'a> TaskTransition<'a> {
    fn new(task: &'a TaskRow, target: &'a str, resolution: &'a str, note: &str) -> Self {
        let note = note.trim();
        Self {
            task,
            target: target.trim(),
            resolution,
            note: (!note.is_empty()).then(|| note.to_string()),
        }
    }

    fn prev_state(&self) -> &str {
        if self.task.prev_state.is_empty() {
            "open"
        } else {
            self.task.prev_state.as_str()
        }
    }

    fn resolve(self) -> Result<Action, String> {
        let t = self.task;
        if self.target.is_empty() {
            return Err("choose a target state".to_string());
        }
        if self.target == t.state {
            return Err(format!("{} is already {}", t.id, t.state));
        }
        let prev = self.prev_state();
        match (t.state.as_str(), self.target) {
            (_, "blocked") => Err("use block with a reason to block a task".to_string()),
            (_, "review" | "green" | "landed" | "installed") => Err(V3_STATE_HINT.to_string()),
            (_, "in_progress") => {
                Err("use active (in_progress was renamed to active in schema v3)".to_string())
            }
            ("blocked", dst) if dst == "unblock" || dst == prev => Ok(Action::TaskUnblock {
                id: t.id.clone(),
                note: self.note,
            }),
            ("open" | "active" | "blocked", "done") => {
                let empty_msg = format!(
                    "{}: done needs a resolution (what changed, and the rev or file)",
                    t.id
                );
                let resolution = validate_resolution(self.resolution, &empty_msg)
                    .map_err(|e| e.to_string())?
                    .to_string();
                if t.kind == "report" {
                    Ok(Action::FrictionResolve {
                        id: t.id.clone(),
                        resolution,
                    })
                } else {
                    Ok(Action::TaskDone {
                        id: t.id.clone(),
                        resolution,
                    })
                }
            }
            ("open" | "active" | "blocked", "cancelled") => {
                if t.kind == "report" {
                    return Err(
                        "close a report with friction resolve (it takes --wontfix)".to_string()
                    );
                }
                let empty_msg = format!("{}: cancel needs a resolution", t.id);
                let resolution = validate_resolution(self.resolution, &empty_msg)
                    .map_err(|e| e.to_string())?
                    .to_string();
                Ok(Action::TaskUpdateState {
                    id: t.id.clone(),
                    state: "cancelled".to_string(),
                    resolution: Some(resolution),
                    note: self.note,
                })
            }
            ("blocked", other) => Err(format!(
                "unblock {} first (restores {prev}) before moving to {other}",
                t.id
            )),
            ("open", "active") => Ok(Action::TaskClaim {
                id: t.id.clone(),
                as_owner: None,
            }),
            ("active", "open") => Ok(Action::TaskRelease {
                id: t.id.clone(),
                note: self.note,
            }),
            ("done" | "cancelled", "open") => Ok(Action::TaskUpdateState {
                id: t.id.clone(),
                state: self.target.to_string(),
                resolution: None,
                note: self.note,
            }),
            (from, to) => Err(format!("cannot move {} from {from} to {to}", t.id)),
        }
    }
}

/// `agent task update --state=<target> -- <id>` / `--unblock -- <id>` / `agent task done -- <id>`,
/// following the schema v3 state machine (`open`, `active`, `blocked`, `done`, `cancelled`).
/// Entering `done` or `cancelled` requires a non-empty `resolution` (at most 2,000 characters).
pub fn task_update_state(
    view: &View,
    index: usize,
    target: &str,
    resolution: &str,
    note: &str,
) -> Offer {
    match TaskTransition::new(&view.tasks[index], target, resolution, note).resolve() {
        Ok(action) => Offer::Ready(Command::from_action(action)),
        Err(why) => Offer::Off(why),
    }
}

/// `agent task block --reason=<reason> -- <id>`: blocks a non-terminal task with a manual reason.
pub fn task_block(view: &View, index: usize, reason: &str) -> Offer {
    let t = &view.tasks[index];
    if tasks::is_terminal(t) {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    if t.state == "blocked" {
        return Offer::Off(format!("{} is already blocked", t.id));
    }
    let reason = reason.trim();
    if reason.is_empty() {
        return Offer::Off("enter a reason for blocking".to_string());
    }
    Offer::Ready(Command::from_action(Action::TaskBlock {
        id: t.id.clone(),
        reason: reason.to_string(),
    }))
}

/// Confirmation before cancelling a task (requires a non-empty resolution).
pub fn task_cancel_confirm(view: &View, index: usize, resolution: &str) -> Option<Confirm> {
    let command = task_update_state(view, index, "cancelled", resolution, "")
        .command()?
        .clone();
    let t = &view.tasks[index];
    let owner = if t.owner.is_empty() {
        String::new()
    } else {
        format!("\nOwner: {}", clean_line(&t.owner))
    };
    Some(Confirm {
        title: format!("Cancel {}?", clean_line(&t.id)),
        body: format!(
            "Cancels {} ({}): {}{owner}\n",
            clean_line(&t.id),
            clean_line(&t.state),
            clean_line(&t.title)
        ),
        yes: "Cancel task".to_string(),
        command,
    })
}
