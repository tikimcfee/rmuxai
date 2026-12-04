//! Pure claim-liveness rules for the fleet task layer (`docs/TASKS.md`, section 6).
//!
//! Consumed by Phase 1d's event-driven `ClaimWatcher`. Zero timers, zero TTLs,
//! zero I/O: given a task's state and an observed (then confirmed) owner status
//! or lifecycle event, decide whether to hold or release the claim.

use agent_base::types::{END_PARENT, Status};
use agent_bus::{
    AGENT_CHANGE_REASON_CLEANUP, AGENT_CHANGE_REASON_FAILED_SPAWN, AGENT_CHANGE_REMOVED, TaskState,
};

/// Action to take upon observing a bus event about a task owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimDecision {
    /// Leave the claim untouched (computed views may flag `owner_ended` / `owner_gone`).
    Hold,
    /// Issue one `OP_STATUS` (or local `status_info`) check and then call
    /// [`claim_after_confirm`] before releasing.
    ConfirmThenRelease,
}

/// A bus event observed for an agent that owns a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerEvent<'a> {
    /// `StatusEvent` reporting `(status, end_reason)`.
    Status { status: Status, end_reason: &'a str },
    /// `AgentChangeEvent` reporting `(change, reason)`.
    /// Older leaf hosts omit `reason` (`""`).
    AgentChange { change: &'a str, reason: &'a str },
    /// `BusEvent::Alive { up }`.
    HostAlive { up: bool },
    /// Owner assigned via `--owner`/`--as` that does not exist on the target host.
    OwnerUnresolvable,
}

/// Live owner state returned by the confirmation `OP_STATUS` / `status_info` check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmedOwnerStatus<'a> {
    /// The agent record does not exist on its host.
    Absent,
    /// The agent record exists with the given status and end reason.
    Present { status: Status, end_reason: &'a str },
}

/// First-stage rule: given a task's state and an observed bus event for its
/// owner, decide whether to hold immediately or confirm before releasing.
///
/// Only `in_progress` items can ever release; items in `review`, `green`,
/// `landed`, `installed`, `blocked`, `done`, or `cancelled` always hold.
pub fn claim_on_event(item_state: TaskState, event: OwnerEvent<'_>) -> ClaimDecision {
    if item_state != TaskState::InProgress {
        return ClaimDecision::Hold;
    }
    match event {
        OwnerEvent::Status {
            status: Status::Ended,
            end_reason,
        } if end_reason == END_PARENT.as_str() => ClaimDecision::ConfirmThenRelease,
        OwnerEvent::Status { .. } => ClaimDecision::Hold,
        OwnerEvent::AgentChange { change, reason } if change == AGENT_CHANGE_REMOVED => {
            match reason {
                // Cleanup / failed_spawn are explicit end-of-agent signals; empty
                // reason comes from older leaf hosts that predate AgentChangeEvent.reason
                // and must be confirmed via OP_STATUS (absent -> release, present -> hold).
                AGENT_CHANGE_REASON_CLEANUP | AGENT_CHANGE_REASON_FAILED_SPAWN | "" => {
                    ClaimDecision::ConfirmThenRelease
                }
                // Run replacement during resume/revive holds the claim.
                _ => ClaimDecision::Hold,
            }
        }
        OwnerEvent::AgentChange { .. } => ClaimDecision::Hold,
        OwnerEvent::HostAlive { .. } => ClaimDecision::Hold,
        OwnerEvent::OwnerUnresolvable => ClaimDecision::Hold,
    }
}

/// Second-stage rule: after [`claim_on_event`] returns
/// [`ClaimDecision::ConfirmThenRelease`] and the watcher confirms the owner's
/// status via `OP_STATUS` / `status_info`, returns `true` if the claim should
/// be released (`in_progress -> open`, owner cleared) and `false` to hold.
pub fn claim_after_confirm(
    item_state: TaskState,
    event: OwnerEvent<'_>,
    confirmed: ConfirmedOwnerStatus<'_>,
) -> bool {
    if claim_on_event(item_state, event) != ClaimDecision::ConfirmThenRelease {
        return false;
    }
    match (event, confirmed) {
        (
            OwnerEvent::Status {
                status: Status::Ended,
                end_reason,
            },
            ConfirmedOwnerStatus::Present {
                status: Status::Ended,
                end_reason: confirmed_end,
            },
        ) if end_reason == END_PARENT.as_str() && confirmed_end == END_PARENT.as_str() => true,
        // If the parent-ended subagent was also cleaned up before confirmation, release.
        (
            OwnerEvent::Status {
                status: Status::Ended,
                end_reason,
            },
            ConfirmedOwnerStatus::Absent,
        ) if end_reason == END_PARENT.as_str() => true,
        (OwnerEvent::AgentChange { change, reason }, ConfirmedOwnerStatus::Absent)
            if change == AGENT_CHANGE_REMOVED
                && matches!(
                    reason,
                    AGENT_CHANGE_REASON_CLEANUP | AGENT_CHANGE_REASON_FAILED_SPAWN | ""
                ) =>
        {
            true
        }
        _ => false,
    }
}

/// Reconnect reconciliation rule (`OP_LIST` on startup, `Connected`, or
/// `Alive(up: true)`): returns `true` if an `in_progress` claim should be
/// released given whether the owner was previously observed live on the host
/// (`was_seen_live`) and its current confirmed status.
///
/// Pre-assigned unresolvable owners (`was_seen_live == false`, `Absent`) hold
/// until manually released or cleaned up; owners that were removed or confirmed
/// `ended (parent)` release; `gone`, `quit`, `closed`, `finished`, and
/// `replaced` all hold.
pub fn claim_on_reconcile(
    item_state: TaskState,
    was_seen_live: bool,
    confirmed: ConfirmedOwnerStatus<'_>,
) -> bool {
    if item_state != TaskState::InProgress {
        return false;
    }
    match confirmed {
        ConfirmedOwnerStatus::Absent => was_seen_live,
        ConfirmedOwnerStatus::Present {
            status: Status::Ended,
            end_reason,
        } => end_reason == END_PARENT.as_str(),
        ConfirmedOwnerStatus::Present { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use agent_base::types::{
        END_CLOSED, END_FINISHED, END_GONE, END_PARENT, END_QUIT, END_REPLACED, Status,
    };
    use agent_bus::{AGENT_CHANGE_REMOVED, AGENT_CHANGE_SPAWNED, TaskState};

    use super::*;

    #[test]
    fn section_6_status_event_matrix() {
        // Active / non-ended statuses always hold.
        for status in [
            Status::Idle,
            Status::Processing,
            Status::Waiting,
            Status::Error,
            Status::Unknown,
        ] {
            assert_eq!(
                claim_on_event(
                    TaskState::InProgress,
                    OwnerEvent::Status {
                        status,
                        end_reason: "",
                    },
                ),
                ClaimDecision::Hold,
                "status {status:?} should hold"
            );
        }

        // Ended reasons that MUST hold (reboot/relogin/revive safety).
        for end in [END_QUIT, END_CLOSED, END_FINISHED, END_REPLACED, END_GONE] {
            let ev = OwnerEvent::Status {
                status: Status::Ended,
                end_reason: end.as_str(),
            };
            assert_eq!(
                claim_on_event(TaskState::InProgress, ev),
                ClaimDecision::Hold,
                "ended ({end}) must hold"
            );
            assert!(
                !claim_after_confirm(
                    TaskState::InProgress,
                    ev,
                    ConfirmedOwnerStatus::Present {
                        status: Status::Ended,
                        end_reason: end.as_str(),
                    },
                ),
                "ended ({end}) must hold even after confirm"
            );
        }

        // Ended with end_reason = "parent": confirm, then release only if confirmed
        // ended (parent) or absent.
        let end_parent = END_PARENT;
        let parent_ev = OwnerEvent::Status {
            status: Status::Ended,
            end_reason: end_parent.as_str(),
        };
        assert_eq!(
            claim_on_event(TaskState::InProgress, parent_ev),
            ClaimDecision::ConfirmThenRelease
        );
        assert!(claim_after_confirm(
            TaskState::InProgress,
            parent_ev,
            ConfirmedOwnerStatus::Present {
                status: Status::Ended,
                end_reason: END_PARENT.as_str(),
            },
        ));
        assert!(claim_after_confirm(
            TaskState::InProgress,
            parent_ev,
            ConfirmedOwnerStatus::Absent,
        ));
        // If confirmation shows agent is alive or ended for another reason, hold!
        assert!(!claim_after_confirm(
            TaskState::InProgress,
            parent_ev,
            ConfirmedOwnerStatus::Present {
                status: Status::Idle,
                end_reason: "",
            },
        ));
        assert!(!claim_after_confirm(
            TaskState::InProgress,
            parent_ev,
            ConfirmedOwnerStatus::Present {
                status: Status::Ended,
                end_reason: END_QUIT.as_str(),
            },
        ));
    }

    #[test]
    fn section_6_agent_change_and_alive_matrix() {
        // cleanup and failed_spawn confirm absent -> release; present -> hold.
        for reason in ["cleanup", "failed_spawn", ""] {
            let ev = OwnerEvent::AgentChange {
                change: AGENT_CHANGE_REMOVED,
                reason,
            };
            assert_eq!(
                claim_on_event(TaskState::InProgress, ev),
                ClaimDecision::ConfirmThenRelease,
                "removed reason={reason:?}"
            );
            assert!(
                claim_after_confirm(TaskState::InProgress, ev, ConfirmedOwnerStatus::Absent),
                "removed reason={reason:?} absent -> release"
            );
            assert!(
                !claim_after_confirm(
                    TaskState::InProgress,
                    ev,
                    ConfirmedOwnerStatus::Present {
                        status: Status::Idle,
                        end_reason: "",
                    },
                ),
                "removed reason={reason:?} present -> hold"
            );
        }

        // replaced during resume/revive ALWAYS holds.
        let replaced = OwnerEvent::AgentChange {
            change: AGENT_CHANGE_REMOVED,
            reason: "replaced",
        };
        assert_eq!(
            claim_on_event(TaskState::InProgress, replaced),
            ClaimDecision::Hold
        );
        assert!(!claim_after_confirm(
            TaskState::InProgress,
            replaced,
            ConfirmedOwnerStatus::Absent,
        ));

        // spawned holds.
        assert_eq!(
            claim_on_event(
                TaskState::InProgress,
                OwnerEvent::AgentChange {
                    change: AGENT_CHANGE_SPAWNED,
                    reason: "",
                },
            ),
            ClaimDecision::Hold
        );

        // Alive(up: false) and Alive(up: true) hold on their own; unresolvable holds.
        assert_eq!(
            claim_on_event(TaskState::InProgress, OwnerEvent::HostAlive { up: false }),
            ClaimDecision::Hold
        );
        assert_eq!(
            claim_on_event(TaskState::InProgress, OwnerEvent::HostAlive { up: true }),
            ClaimDecision::Hold
        );
        assert_eq!(
            claim_on_event(TaskState::InProgress, OwnerEvent::OwnerUnresolvable),
            ClaimDecision::Hold
        );
    }

    #[test]
    fn non_in_progress_states_never_release() {
        let end_parent = END_PARENT;
        let release_events = [
            OwnerEvent::Status {
                status: Status::Ended,
                end_reason: end_parent.as_str(),
            },
            OwnerEvent::AgentChange {
                change: AGENT_CHANGE_REMOVED,
                reason: "cleanup",
            },
            OwnerEvent::AgentChange {
                change: AGENT_CHANGE_REMOVED,
                reason: "failed_spawn",
            },
        ];
        for state in TaskState::ALL {
            if *state == TaskState::InProgress {
                continue;
            }
            for ev in release_events {
                assert_eq!(
                    claim_on_event(*state, ev),
                    ClaimDecision::Hold,
                    "state {state} must never release on {ev:?}"
                );
                assert!(!claim_after_confirm(
                    *state,
                    ev,
                    ConfirmedOwnerStatus::Absent,
                ));
                assert!(!claim_on_reconcile(
                    *state,
                    true,
                    ConfirmedOwnerStatus::Absent,
                ));
            }
        }
    }

    #[test]
    fn reconcile_matrix() {
        // Seen live then absent -> release.
        assert!(claim_on_reconcile(
            TaskState::InProgress,
            true,
            ConfirmedOwnerStatus::Absent,
        ));
        // Unresolvable pre-assigned owner (never seen live) -> hold.
        assert!(!claim_on_reconcile(
            TaskState::InProgress,
            false,
            ConfirmedOwnerStatus::Absent,
        ));
        // Confirmed ended (parent) -> release.
        assert!(claim_on_reconcile(
            TaskState::InProgress,
            false,
            ConfirmedOwnerStatus::Present {
                status: Status::Ended,
                end_reason: END_PARENT.as_str(),
            },
        ));
        // Confirmed gone / quit / closed / finished / replaced / idle -> hold.
        for (status, end) in [
            (Status::Idle, ""),
            (Status::Processing, ""),
            (Status::Waiting, ""),
            (Status::Ended, END_GONE.as_str()),
            (Status::Ended, END_QUIT.as_str()),
            (Status::Ended, END_CLOSED.as_str()),
            (Status::Ended, END_FINISHED.as_str()),
            (Status::Ended, END_REPLACED.as_str()),
        ] {
            assert!(
                !claim_on_reconcile(
                    TaskState::InProgress,
                    true,
                    ConfirmedOwnerStatus::Present {
                        status,
                        end_reason: end,
                    },
                ),
                "reconcile ({status:?}, {end:?}) must hold"
            );
        }
    }
}
