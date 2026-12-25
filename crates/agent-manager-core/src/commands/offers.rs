//! Offers and confirmations for agents, sessions, friction reports, maintenance
//! (`backup`, `prune`), and spawning.

use agent_manage::{AgentRow, SessionState, View};
use agent_wire::SpawnRequest;

use crate::is_local;
use crate::sessions::SessionLine;

use super::action::Action;
use super::rpc::validate_resolution;
use super::{Command, Confirm, Offer};

fn local_only(view: &View, host: usize, what: &str) -> Option<String> {
    let h = &view.hosts[host];
    if !is_local(view, host) {
        return Some(format!(
            "{what} works on this host only; {} is another host (run it there)",
            h.host
        ));
    }
    if !h.reachable {
        return Some(format!("{} didn't answer", h.host));
    }
    None
}

fn is_claude_or_agy(a: &AgentRow) -> bool {
    matches!(a.backend.as_str(), "claude" | "agy")
}

/// The agent's name as a command addresses it: `name`, or `name@host` on another host.
pub fn address(view: &View, host: usize, a: &AgentRow) -> String {
    if is_local(view, host) {
        a.name.clone()
    } else {
        format!("{}@{}", a.name, view.hosts[host].host)
    }
}

/// The actions of an agent's detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentOffers {
    pub resume: Offer,
    pub revive: Offer,
    pub cleanup: Offer,
    pub logs: Offer,
}

pub fn agent_offers(view: &View, host: usize, agent: usize) -> AgentOffers {
    let h = &view.hosts[host];
    let a = &h.agents[agent];
    let ended = a.status == "ended";
    let remote_host = (!is_local(view, host)).then(|| h.host.clone());
    let resume = if !h.reachable {
        Offer::Off(format!("{} didn't answer", h.host))
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to resume".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to resume", a.status))
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "resume continues claude and agy agents, not {}",
            a.backend
        ))
    } else if !a.resumable {
        Offer::Off("agent resume can't continue it (no session to resume)".to_string())
    } else {
        Offer::Ready(Command::from_action(Action::Resume {
            host: remote_host.clone(),
            agent: a.name.clone(),
        }))
    };
    let revive = if let Some(why) = local_only(view, host, "revive") {
        Offer::Off(why)
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to revive".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to revive", a.status))
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "revive continues claude and agy agents, not {}",
            a.backend
        ))
    } else {
        Offer::Ready(Command::from_action(Action::Revive {
            agent: a.name.clone(),
        }))
    };
    let cleanup = if !a.live {
        Offer::Off("departed: already cleaned up".to_string())
    } else {
        match local_only(view, host, "cleanup") {
            Some(why) => Offer::Off(why),
            None => Offer::Ready(Command::from_action(Action::Cleanup {
                agent: a.name.clone(),
            })),
        }
    };
    let logs = if h.reachable {
        Offer::Ready(Command::from_action(Action::Logs {
            host: remote_host,
            agent: a.name.clone(),
            lines: 40,
        }))
    } else {
        Offer::Off(format!("{} didn't answer", h.host))
    };
    AgentOffers {
        resume,
        revive,
        cleanup,
        logs,
    }
}

/// The question before `agent cleanup`, naming what goes and saying when it is running.
pub fn cleanup_confirm(view: &View, host: usize, agent: usize) -> Option<Confirm> {
    let offers = agent_offers(view, host, agent);
    let command = offers.cleanup.command()?.clone();
    let h = &view.hosts[host];
    let a = &h.agents[agent];
    let mut body = String::new();
    if a.live && a.status != "ended" {
        body.push_str(&format!(
            "{} is running now ({}). Cleanup asks it to exit and then kills its session.\n\n",
            a.name, a.status
        ));
    }
    body.push_str(&format!("Kills session agent-{}.\n", a.name));
    body.push_str(&format!(
        "Deletes {}'s record, state, files{}.\nIts logs stay.\n",
        a.name,
        if a.held > 0 {
            format!(" and {} held messages", a.held)
        } else {
            " and held messages".to_string()
        }
    ));
    let helpers: Vec<&str> = h
        .agents
        .iter()
        .filter(|c| c.live && (c.parent == a.name || c.parent == format!("{}@{}", a.name, h.host)))
        .map(|c| c.name.as_str())
        .collect();
    if !helpers.is_empty() {
        body.push_str(&format!(
            "\nIts helpers are not cleaned up with it: {}.\n",
            helpers.join(", ")
        ));
    }
    Some(Confirm {
        title: format!("Clean up {}?", a.name),
        body,
        yes: "Clean up".to_string(),
        command,
    })
}

/// Lists up to `max` names, then how many more.
fn name_list(names: &[String], max: usize) -> String {
    let mut s = String::new();
    for n in names.iter().take(max) {
        s.push_str("  ");
        s.push_str(n);
        s.push('\n');
    }
    if names.len() > max {
        s.push_str(&format!("  … and {} more\n", names.len() - max));
    }
    s
}

fn describe(view: &View, l: &SessionLine) -> String {
    let s = l.row(view);
    let title = if s.title.is_empty() {
        String::new()
    } else {
        format!("  {}", crate::clip(&s.title, 32))
    };
    format!(
        "{}:{} ({}){}",
        s.harness,
        crate::sessions::short_id(&s.session_id),
        s.state.as_str(),
        title
    )
}

/// Partitioned local/running/remote session selection used to build [`untrack_confirm`].
struct UntrackSelection {
    keys: Vec<String>,
    names: Vec<String>,
    running: Vec<String>,
    elsewhere: usize,
}

impl UntrackSelection {
    fn collect(view: &View, lines: &[SessionLine]) -> Self {
        let mut sel = Self {
            keys: Vec::new(),
            names: Vec::new(),
            running: Vec::new(),
            elsewhere: 0,
        };
        for l in lines {
            let s = l.row(view);
            if s.untracked {
                continue;
            }
            if !is_local(view, l.host) {
                sel.elsewhere += 1;
                continue;
            }
            sel.keys.push(s.key());
            if s.state == SessionState::Running {
                sel.running.push(s.key());
                sel.names.push(format!("RUNNING  {}", describe(view, l)));
            } else {
                sel.names.push(describe(view, l));
            }
        }
        sel
    }

    fn into_confirm(
        mut self,
        view: &View,
        lines: &[SessionLine],
        title: &str,
    ) -> Result<Confirm, String> {
        if self.keys.is_empty() {
            return Err(if self.elsewhere > 0 {
                "untracking works on this host only, and none of these are on it".to_string()
            } else {
                "nothing to stop tracking".to_string()
            });
        }
        let h = &view.hosts[crate::local_index(view)];
        let host = &h.host;
        // `manage_untrack` takes a session's subagents with it.
        let named: std::collections::HashSet<&str> = lines
            .iter()
            .filter(|l| is_local(view, l.host))
            .map(|l| l.row(view).session_id.as_str())
            .collect();
        let subagents = h
            .sessions
            .iter()
            .filter(|s| {
                !s.untracked
                    && !s.parent_session.is_empty()
                    && named.contains(s.parent_session.as_str())
                    && !named.contains(s.session_id.as_str())
            })
            .count();
        let mut body = format!(
            "Stops tracking {} session{} on {host}{}: they leave the session list (show untracked lists them again). Transcripts aren't deleted, and the harness can still resume them.\n\n",
            self.keys.len(),
            if self.keys.len() == 1 { "" } else { "s" },
            if subagents > 0 {
                format!(", and {subagents} subagent sessions with them")
            } else {
                String::new()
            }
        );
        if !self.running.is_empty() {
            body.push_str(&format!(
                "{} of them {} RUNNING now (marked below): a CLI holds {} open, and untracking {} needs --force.\n\n",
                self.running.len(),
                if self.running.len() == 1 { "is" } else { "are" },
                if self.running.len() == 1 { "it" } else { "them" },
                if self.running.len() == 1 { "it" } else { "them" },
            ));
        }
        // Running ones first, so a long list can't hide them past its cut.
        self.names.sort_by_key(|n| !n.starts_with("RUNNING"));
        body.push_str(&name_list(&self.names, 14));
        if self.elsewhere > 0 {
            body.push_str(&format!(
                "\n{} on other hosts are left out: untracking works on this host only.\n",
                self.elsewhere
            ));
        }
        // It refuses a running session unless told; the body above said they are running.
        let force = !self.running.is_empty();
        Ok(Confirm {
            title: title.to_string(),
            body,
            yes: "Stop tracking".to_string(),
            command: Command::from_action(Action::Untrack {
                keys: self.keys,
                force,
            }),
        })
    }
}

/// The question before `manage_untrack` of `lines`: only this host's sessions, not
/// those already untracked; running ones are named as running.
pub fn untrack_confirm(view: &View, lines: &[SessionLine], title: &str) -> Result<Confirm, String> {
    UntrackSelection::collect(view, lines).into_confirm(view, lines, title)
}

/// The shown lines that "stop tracking all shown that aren't running" asks about, on every
/// host: [`untrack_confirm`] leaves out (and names) those of other hosts.
pub fn not_running(view: &View, lines: &[SessionLine]) -> Vec<SessionLine> {
    lines
        .iter()
        .filter(|l| {
            let s = l.row(view);
            s.state != SessionState::Running && !s.untracked
        })
        .copied()
        .collect()
}

/// `manage_track` for the untracked sessions of this host among `lines`.
pub fn track(view: &View, lines: &[SessionLine]) -> Offer {
    let keys: Vec<String> = lines
        .iter()
        .filter(|l| is_local(view, l.host) && l.row(view).untracked)
        .map(|l| l.row(view).key())
        .collect();
    if keys.is_empty() {
        return Offer::Off("no untracked session of this host is selected".to_string());
    }
    Offer::Ready(Command::from_action(Action::Track { keys }))
}

/// `agent friction resolve --resolution=<resolution> -- <item_id>`: resolves an open report on
/// the hub task store over `OP_TASKS`.
pub fn friction_resolve(view: &View, host: usize, index: usize, resolution: &str) -> Offer {
    let f = &view.hosts[host].friction[index];
    if !crate::friction::is_open(f) {
        return Offer::Off(format!("#{} is already {}", f.id, f.status));
    }
    let item_id = f.item_id.trim();
    let resolution =
        match validate_resolution(resolution, "write a resolution saying how it was resolved") {
            Ok(r) => r,
            Err(e) => return Offer::Off(e.to_string()),
        };
    Offer::Ready(Command::from_action(Action::FrictionResolve {
        id: item_id.to_string(),
        resolution: resolution.to_string(),
    }))
}

pub fn backup(view: &View) -> Offer {
    if view.hosts.is_empty() {
        return Offer::Off("no view read yet".to_string());
    }
    match local_only(view, crate::local_index(view), "backup") {
        Some(why) => Offer::Off(why),
        None => Offer::Ready(Command::from_action(Action::Backup)),
    }
}

pub fn prune_dry_run(days: u32) -> Command {
    Command::from_action(Action::Prune {
        days,
        dry_run: true,
    })
}

pub fn prune(days: u32) -> Command {
    Command::from_action(Action::Prune {
        days,
        dry_run: false,
    })
}

/// The question after a dry run, quoting what it said it would delete.
pub fn prune_confirm(view: &View, days: u32, dry_run_output: &str) -> Confirm {
    let host = view
        .hosts
        .get(crate::local_index(view))
        .map(|h| h.host.as_str())
        .unwrap_or("this host");
    let said = dry_run_output.trim();
    Confirm {
        title: format!("Prune data older than {days} days on {host}?"),
        body: format!(
            "The dry run says this would be deleted:\n\n{}\n",
            if said.is_empty() {
                "(it printed nothing)"
            } else {
                said
            }
        ),
        yes: "Prune".to_string(),
        command: prune(days),
    }
}

/// Builds a typed `spawn` action (`OP_SPAWN`), validating `request` through
/// [`crate::spawn::validate_spawn`].
pub fn manager_spawn(request: &SpawnRequest) -> Offer {
    if let Err(err) = crate::spawn::validate_spawn(request) {
        return Offer::Off(err);
    }
    Offer::Ready(Command::from_action(Action::Spawn {
        request: Box::new(request.clone()),
    }))
}
