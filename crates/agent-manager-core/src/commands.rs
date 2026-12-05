//! What each row offers, why an action is off, the `agent` command line it runs, and what a
//! confirmation names before anything destructive runs.

use agent_manage::{AgentRow, SessionState, View};

use crate::decisions;
use crate::history::command_line;
use crate::is_local;
use crate::sessions::SessionLine;
use crate::tasks;
use crate::text::clean_line;

/// An `agent` command: its arguments, without the binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub args: Vec<String>,
}

impl Command {
    pub fn new<S: AsRef<str>>(args: &[S]) -> Command {
        Command {
            args: args.iter().map(|s| s.as_ref().to_string()).collect(),
        }
    }
    /// As a person would type it.
    pub fn line(&self) -> String {
        command_line(&self.args)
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
    let resume = if !h.reachable {
        Offer::Off(format!("{} didn't answer", h.host))
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to resume".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to resume", a.status))
    } else if a.adopted {
        Offer::Off("adopted: start its CLI in its session yourself".to_string())
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "resume continues claude and agy agents, not {}",
            a.backend
        ))
    } else if !a.resumable {
        Offer::Off("agent resume can't continue it (no session to resume)".to_string())
    } else {
        Offer::Ready(Command::new(&["resume", &address(view, host, a)]))
    };
    let revive = if let Some(why) = local_only(view, host, "revive") {
        Offer::Off(why)
    } else if !a.live {
        Offer::Off("departed: cleaned up, nothing to revive".to_string())
    } else if !ended {
        Offer::Off(format!("it is {}: nothing to revive", a.status))
    } else if a.adopted {
        Offer::Off("adopted: start its CLI in its session yourself".to_string())
    } else if !is_claude_or_agy(a) {
        Offer::Off(format!(
            "revive continues claude and agy agents, not {}",
            a.backend
        ))
    } else {
        Offer::Ready(Command::new(&["revive", &a.name]))
    };
    let cleanup = if !a.live {
        Offer::Off("departed: already cleaned up".to_string())
    } else {
        match local_only(view, host, "cleanup") {
            Some(why) => Offer::Off(why),
            None => Offer::Ready(Command::new(&["cleanup", &a.name])),
        }
    };
    let logs = if h.reachable {
        Offer::Ready(Command::new(&[
            "logs",
            &address(view, host, a),
            "--lines",
            "40",
        ]))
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
    if a.adopted {
        body.push_str(&format!(
            "{} is adopted: cleanup unregisters it and leaves its session running.\n",
            a.name
        ));
    } else {
        body.push_str(&format!("Kills session agent-{}.\n", a.name));
    }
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

/// The question before `agent manage untrack` of `lines`: only this host's sessions, not
/// those already untracked; running ones are named as running.
pub fn untrack_confirm(view: &View, lines: &[SessionLine], title: &str) -> Result<Confirm, String> {
    let mut keys = Vec::new();
    let mut names = Vec::new();
    let mut running = Vec::new();
    let mut elsewhere = 0;
    for l in lines {
        let s = l.row(view);
        if s.untracked {
            continue;
        }
        if !is_local(view, l.host) {
            elsewhere += 1;
            continue;
        }
        keys.push(s.key());
        if s.state == SessionState::Running {
            running.push(s.key());
            names.push(format!("RUNNING  {}", describe(view, l)));
        } else {
            names.push(describe(view, l));
        }
    }
    if keys.is_empty() {
        return Err(if elsewhere > 0 {
            "untracking works on this host only, and none of these are on it".to_string()
        } else {
            "nothing to stop tracking".to_string()
        });
    }
    let h = &view.hosts[crate::local_index(view)];
    let host = &h.host;
    // `agent manage untrack` takes a session's subagents with it.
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
        keys.len(),
        if keys.len() == 1 { "" } else { "s" },
        if subagents > 0 {
            format!(", and {subagents} subagent sessions with them")
        } else {
            String::new()
        }
    );
    if !running.is_empty() {
        body.push_str(&format!(
            "{} of them {} RUNNING now (marked below): a CLI holds {} open, and untracking {} needs --force.\n\n",
            running.len(),
            if running.len() == 1 { "is" } else { "are" },
            if running.len() == 1 { "it" } else { "them" },
            if running.len() == 1 { "it" } else { "them" },
        ));
    }
    // Running ones first, so a long list can't hide them past its cut.
    names.sort_by_key(|n| !n.starts_with("RUNNING"));
    body.push_str(&name_list(&names, 14));
    if elsewhere > 0 {
        body.push_str(&format!(
            "\n{elsewhere} on other hosts are left out: untracking works on this host only.\n"
        ));
    }
    let mut args = vec!["manage".to_string(), "untrack".to_string()];
    if !running.is_empty() {
        // It refuses a running session unless told; the body above said they are running.
        args.push("--force".to_string());
    }
    args.extend(keys);
    Ok(Confirm {
        title: title.to_string(),
        body,
        yes: "Stop tracking".to_string(),
        command: Command { args },
    })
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

/// `agent manage track` for the untracked sessions of this host among `lines`.
pub fn track(view: &View, lines: &[SessionLine]) -> Offer {
    let keys: Vec<String> = lines
        .iter()
        .filter(|l| is_local(view, l.host) && l.row(view).untracked)
        .map(|l| l.row(view).key())
        .collect();
    if keys.is_empty() {
        return Offer::Off("no untracked session of this host is selected".to_string());
    }
    let mut args = vec!["manage".to_string(), "track".to_string()];
    args.extend(keys);
    Offer::Ready(Command { args })
}

/// `agent friction resolve`, which needs a note and an entry of this host still open.
pub fn friction_resolve(view: &View, host: usize, index: usize, note: &str) -> Offer {
    if let Some(why) = local_only(view, host, "resolving") {
        return Offer::Off(why);
    }
    let f = &view.hosts[host].friction[index];
    if !crate::friction::is_open(f) {
        return Offer::Off(format!("#{} is already resolved", f.id));
    }
    let note = note.trim();
    if note.is_empty() {
        return Offer::Off("write a note saying how it was resolved".to_string());
    }
    Offer::Ready(Command::new(&[
        "friction",
        "resolve",
        &f.id.to_string(),
        "--note",
        note,
    ]))
}

/// The question before resolving an entry linked to others, which resolves them too.
pub fn friction_confirm(
    view: &View,
    host: usize,
    index: usize,
    command: Command,
) -> Option<Confirm> {
    let f = &view.hosts[host].friction[index];
    if f.links.is_empty() {
        return None;
    }
    Some(Confirm {
        title: format!("Resolve #{}?", f.id),
        body: format!(
            "Resolves #{} \"{}\" on {}, and the entries linked to it: {}.\n",
            f.id,
            f.summary,
            view.hosts[host].host,
            f.links.join(", ")
        ),
        yes: "Resolve".to_string(),
        command,
    })
}

pub fn backup(view: &View) -> Offer {
    if view.hosts.is_empty() {
        return Offer::Off("no view read yet".to_string());
    }
    match local_only(view, crate::local_index(view), "backup") {
        Some(why) => Offer::Off(why),
        None => Offer::Ready(Command::new(&["manage", "backup"])),
    }
}

pub fn prune_dry_run(days: u32) -> Command {
    Command::new(&[
        "manage",
        "prune",
        "--older-than",
        &format!("{days}d"),
        "--dry-run",
    ])
}

pub fn prune(days: u32) -> Command {
    Command::new(&["manage", "prune", "--older-than", &format!("{days}d")])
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

// --- tasks & decisions ---------------------------------------------------------------

/// Honest provenance label for decision answers triggered from a UI: stages
/// `agent decide answer` in a clean display terminal (`agent stage`) without pressing Enter,
/// so a person presses Enter in a real terminal and the CLI decides person proof (never
/// `ui_direct` until UI proof exists).
pub const DECIDE_ANSWER_CLI_PERSON_NOTE: &str = "Stages the exact `agent decide answer` command in a clean terminal on this host's display without pressing Enter. Press Enter there to record with direct person proof (not ui_direct).";

/// Standard button offers for a selected task row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOffers {
    pub claim: Offer,
    pub release: Offer,
    pub unblock: Offer,
    pub to_review: Offer,
    pub done: Offer,
    pub cancel: Offer,
}

pub fn task_offers(view: &View, index: usize) -> TaskOffers {
    let t = &view.tasks[index];
    let unblock = if t.state == "blocked" {
        task_update_state(view, index, "unblock", "")
    } else {
        Offer::Off(format!("{} is {}, not blocked", t.id, t.state))
    };
    TaskOffers {
        claim: task_claim(view, index, ""),
        release: task_release(view, index, ""),
        unblock,
        to_review: task_update_state(view, index, "review", ""),
        done: task_update_state(view, index, "done", ""),
        cancel: task_update_state(view, index, "cancelled", ""),
    }
}

/// `agent task claim [--as=<owner>] -- <id>`: only for open tasks without open blocking decisions.
pub fn task_claim(view: &View, index: usize, as_owner: &str) -> Offer {
    let t = &view.tasks[index];
    if t.state != "open" {
        return Offer::Off(format!(
            "{} is {}: only open tasks can be claimed",
            t.id, t.state
        ));
    }
    let blocking = tasks::open_blocking_decisions(view, &t.id);
    if !blocking.is_empty() {
        let ids: Vec<&str> = blocking.iter().map(|d| d.id.as_str()).collect();
        return Offer::Off(format!("blocked by open decision(s): {}", ids.join(", ")));
    }
    let mut args = vec!["task".to_string(), "claim".to_string()];
    let owner = as_owner.trim();
    if !owner.is_empty() {
        args.push(format!("--as={owner}"));
    }
    args.push("--".to_string());
    args.push(t.id.clone());
    Offer::Ready(Command { args })
}

/// `agent task update --release [--note=<note>] -- <id>`: clears ownership (moves `in_progress -> open`).
pub fn task_release(view: &View, index: usize, note: &str) -> Offer {
    let t = &view.tasks[index];
    if tasks::is_terminal(t) {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    if t.owner.is_empty() {
        return Offer::Off(format!("{} has no owner to release", t.id));
    }
    let mut args = vec![
        "task".to_string(),
        "update".to_string(),
        "--release".to_string(),
    ];
    let note = note.trim();
    if !note.is_empty() {
        args.push(format!("--note={note}"));
    }
    args.push("--".to_string());
    args.push(t.id.clone());
    Offer::Ready(Command { args })
}

/// `agent task update --state=<target> -- <id>` / `--unblock -- <id>` / `agent task done -- <id>`,
/// following the service state machine rules (`green`, `landed`, and `installed` require
/// their respective verification flows and are never offered as raw state flips).
pub fn task_update_state(view: &View, index: usize, target: &str, note: &str) -> Offer {
    let t = &view.tasks[index];
    let target = target.trim();
    if target.is_empty() {
        return Offer::Off("choose a target state".to_string());
    }
    if target == t.state {
        return Offer::Off(format!("{} is already {}", t.id, t.state));
    }
    let prev = if t.prev_state.is_empty() {
        "open"
    } else {
        t.prev_state.as_str()
    };
    let mut args = match (t.state.as_str(), target) {
        (_, "blocked") => {
            return Offer::Off("use block with a reason or decision to block a task".to_string());
        }
        (_, "green") => {
            return Offer::Off(format!(
                "moving to green requires the registered check (agent run --task {} <check>)",
                t.id
            ));
        }
        (_, "landed") => {
            return Offer::Off(format!(
                "landing requires local source verification (agent task update {} --state landed --cwd <dir>)",
                t.id
            ));
        }
        (_, "installed") => {
            return Offer::Off(
                "installed is recorded by host build containment checks".to_string(),
            );
        }
        ("blocked", dst) if dst == "unblock" || dst == prev => {
            let blocking = tasks::open_blocking_decisions(view, &t.id);
            if !blocking.is_empty() {
                let ids: Vec<&str> = blocking.iter().map(|d| d.id.as_str()).collect();
                return Offer::Off(format!(
                    "still blocked by open decision(s): {}",
                    ids.join(", ")
                ));
            }
            vec![
                "task".to_string(),
                "update".to_string(),
                "--unblock".to_string(),
            ]
        }
        ("blocked", "cancelled") => vec![
            "task".to_string(),
            "update".to_string(),
            "--state=cancelled".to_string(),
        ],
        ("blocked", other) => {
            return Offer::Off(format!(
                "unblock {} first (restores {prev}) before moving to {other}",
                t.id
            ));
        }
        ("in_progress" | "review" | "green" | "landed" | "installed", "done") => {
            vec!["task".to_string(), "done".to_string()]
        }
        ("open", "in_progress" | "cancelled")
        | ("in_progress", "open" | "review" | "cancelled")
        | ("review", "in_progress" | "cancelled")
        | ("green", "in_progress" | "review" | "cancelled")
        | ("landed", "in_progress")
        | ("done" | "cancelled", "open") => vec![
            "task".to_string(),
            "update".to_string(),
            format!("--state={target}"),
        ],
        (from, to) => {
            return Offer::Off(format!("cannot move {} from {from} to {to}", t.id));
        }
    };
    let note = note.trim();
    if !note.is_empty() {
        args.push(format!("--note={note}"));
    }
    args.push("--".to_string());
    args.push(t.id.clone());
    Offer::Ready(Command { args })
}

/// `agent task block --reason=<reason> -- <id>`: blocks an active task with a manual reason.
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
    Offer::Ready(Command::new(&[
        "task",
        "block",
        &format!("--reason={reason}"),
        "--",
        &t.id,
    ]))
}

/// Confirmation before cancelling a task.
pub fn task_cancel_confirm(view: &View, index: usize, note: &str) -> Option<Confirm> {
    let command = task_update_state(view, index, "cancelled", note)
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

/// Builds the inner `agent decide answer [--option=<key>] -- <id> <text>` command that a
/// person runs in a real terminal (so proof is decided on the CLI's person path, never
/// `ui_direct`).
pub fn decide_answer_command(
    view: &View,
    index: usize,
    option: &str,
    text: &str,
) -> Result<Command, String> {
    let d = &view.decisions[index];
    if !decisions::is_open(d) {
        return Err(format!("{} is already {}", d.id, d.status));
    }
    let text = text.trim();
    if text.is_empty() {
        return Err("enter the operator's verbatim answer text".to_string());
    }
    let opt = option.trim();
    if !opt.is_empty() && !d.options.is_empty() && !d.options.iter().any(|o| o.key == opt) {
        let keys: Vec<&str> = d.options.iter().map(|o| o.key.as_str()).collect();
        return Err(format!(
            "unknown option {opt:?} (options: {})",
            keys.join(", ")
        ));
    }
    let mut args = vec!["decide".to_string(), "answer".to_string()];
    if !opt.is_empty() {
        args.push(format!("--option={opt}"));
    }
    args.push("--".to_string());
    args.push(d.id.clone());
    args.push(text.to_string());
    Ok(Command { args })
}

/// `agent stage -- '<agent decide answer ...>'`: stages the exact CLI answer command in a
/// clean display terminal without pressing Enter, so the person presses Enter in a real
/// terminal and records with direct person proof.
///
/// Refuses (showing the reason and the manual command to type/copy) when the text cannot be
/// staged (`validate_stage_text`: multi-line, control/bidi chars, or over 4096 chars) or
/// when this host has no active display (`View::stage_display == Some(false)`).
pub fn decide_answer(view: &View, index: usize, option: &str, text: &str) -> Offer {
    let inner = match decide_answer_command(view, index, option, text) {
        Ok(c) => c,
        Err(why) => return Offer::Off(why),
    };
    let inner_line = inner.line();
    let d = &view.decisions[index];
    if let Err(err) = agent_manage::validate_stage_text(&inner_line) {
        let manual = if text.contains('\n') || text.contains('\r') {
            let opt = option.trim();
            let mut stdin_args = vec!["decide".to_string(), "answer".to_string()];
            if !opt.is_empty() {
                stdin_args.push(format!("--option={opt}"));
            }
            stdin_args.push("--stdin".to_string());
            stdin_args.push("--".to_string());
            stdin_args.push(d.id.clone());
            Command { args: stdin_args }.line()
        } else {
            inner_line
        };
        return Offer::Off(format!(
            "cannot stage in a terminal ({err}); run in a terminal:\n{manual}"
        ));
    }
    if view.stage_display == Some(false) {
        return Offer::Off(format!(
            "no active display (no_display); copy and run in a terminal:\n{inner_line}"
        ));
    }
    Offer::Ready(Command::new(&["stage", "--", &inner_line]))
}

/// Confirmation before staging a decision answer in a display terminal.
pub fn decide_answer_confirm(
    view: &View,
    index: usize,
    option: &str,
    text: &str,
) -> Option<Confirm> {
    let command = decide_answer(view, index, option, text).command()?.clone();
    let inner_line = decide_answer_command(view, index, option, text)
        .ok()?
        .line();
    let d = &view.decisions[index];
    let mut body = format!(
        "Decision {} (kind={}, needs={}):\n{}\n\n",
        clean_line(&d.id),
        clean_line(&d.kind),
        clean_line(&d.needs),
        clean_line(&d.question)
    );
    let opt = option.trim();
    if !opt.is_empty() {
        body.push_str(&format!("Option: {}\n", clean_line(opt)));
    }
    body.push_str(&format!("Answer: {}\n", clean_line(text.trim())));
    body.push_str(&format!(
        "\nCommand staged in terminal (not entered):\n  {inner_line}\n"
    ));
    if !d.item_id.is_empty() && d.blocking {
        body.push_str(&format!(
            "\nLinked blocking task: {} (auto-unblocks when its last blocking decision closes).\n",
            clean_line(&d.item_id)
        ));
    }
    body.push_str(&format!("\n{DECIDE_ANSWER_CLI_PERSON_NOTE}\n"));
    Some(Confirm {
        title: format!("Stage answer for {} in a terminal?", clean_line(&d.id)),
        body,
        yes: "Stage in terminal".to_string(),
        command,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;
    use crate::sessions::{self, Filter, Order};

    fn v() -> View {
        fixture::view(fixture::default_now())
    }

    fn idx(v: &View, host: usize, name: &str) -> usize {
        v.hosts[host]
            .agents
            .iter()
            .position(|a| a.name == name)
            .unwrap()
    }

    #[test]
    fn agent_offers_follow_status_backend_and_host() {
        let v = v();
        let docs = agent_offers(&v, 0, idx(&v, 0, "lead-docs"));
        assert_eq!(
            docs.resume.command().unwrap().line(),
            "agent resume lead-docs"
        );
        assert_eq!(
            docs.revive.command().unwrap().line(),
            "agent revive lead-docs"
        );
        assert_eq!(
            docs.cleanup.command().unwrap().line(),
            "agent cleanup lead-docs"
        );
        assert_eq!(
            docs.logs.command().unwrap().line(),
            "agent logs lead-docs --lines 40"
        );

        let lead = agent_offers(&v, 0, idx(&v, 0, "lead"));
        assert_eq!(lead.resume.why_off(), Some("it is idle: nothing to resume"));
        assert!(
            lead.cleanup.command().is_some(),
            "offered, but the confirm says it runs"
        );

        let watcher = agent_offers(&v, 0, idx(&v, 0, "watcher"));
        assert!(watcher.revive.why_off().is_some());
        let mut v2 = v.clone();
        let np = idx(&v, 0, "notes-pane");
        v2.hosts[0].agents[np].status = "ended".into();
        let adopted = agent_offers(&v2, 0, np);
        assert!(adopted.resume.why_off().unwrap().contains("adopted"));
        assert!(adopted.revive.why_off().unwrap().contains("adopted"));

        // phone is another host: resume by name@host, the rest off with why.
        let ui = agent_offers(&v, 2, idx(&v, 2, "phone-shell-ui"));
        assert!(ui.resume.why_off().unwrap().contains("not kimi"));
        let shell = agent_offers(&v, 2, idx(&v, 2, "phone-shell"));
        assert!(shell.cleanup.why_off().unwrap().contains("this host only"));
        assert!(shell.revive.why_off().unwrap().contains("phone"));
        assert_eq!(
            shell.logs.command().unwrap().line(),
            "agent logs phone-shell@phone --lines 40"
        );
        let mut v2 = v.clone();
        v2.hosts[2].agents[1].backend = "claude".into();
        v2.hosts[2].agents[1].resumable = true;
        let ui = agent_offers(&v2, 2, 1);
        assert_eq!(
            ui.resume.command().unwrap().line(),
            "agent resume phone-shell-ui@phone"
        );
    }

    #[test]
    fn cleanup_confirm_names_what_goes() {
        let v = v();
        let c = cleanup_confirm(&v, 0, idx(&v, 0, "lead-gui")).unwrap();
        assert!(c.body.contains("running now (processing)"), "{}", c.body);
        assert!(c.body.contains("agent-lead-gui"));
        assert!(
            c.body
                .contains("helpers are not cleaned up with it: lead-gui-review")
        );
        let b = cleanup_confirm(&v, 0, idx(&v, 0, "builder")).unwrap();
        assert!(b.body.contains("3 held messages") && !b.body.contains("running now"));
        let n = cleanup_confirm(&v, 0, idx(&v, 0, "notes-pane")).unwrap();
        assert!(n.body.contains("leaves its session running"));
        assert!(cleanup_confirm(&v, 2, 0).is_none(), "another host");
    }

    #[test]
    fn untrack_says_running_and_leaves_other_hosts_out() {
        let v = v();
        let ls = sessions::lines(&v, &Filter::default(), &Order::default());
        let running: Vec<SessionLine> = ls
            .iter()
            .filter(|l| l.row(&v).state == SessionState::Running)
            .copied()
            .collect();
        let c = untrack_confirm(&v, &running, "Stop tracking 1?").unwrap();
        assert!(c.body.contains("RUNNING now"), "{}", c.body);
        assert!(c.body.contains("on other hosts are left out"));
        assert_eq!(&c.command.args[..3], ["manage", "untrack", "--force"]);
        assert!(c.command.args[3..].iter().all(|k| k.contains(':')));

        let nr = not_running(&v, &ls);
        assert!(
            nr.iter().any(|l| l.host == 2),
            "other hosts are asked about too"
        );
        let c = untrack_confirm(&v, &nr, "x").unwrap();
        assert!(!c.body.contains("RUNNING"));
        assert!(c.body.contains("on other hosts are left out"));
        assert!(!c.command.args.contains(&"--force".to_string()));
        assert_eq!(
            c.command.args.len() - 2,
            nr.iter().filter(|l| l.host == 0).count()
        );

        // A parent alone takes its subagents along, and says so.
        let parent: Vec<SessionLine> = ls
            .iter()
            .filter(|l| l.host == 0 && l.row(&v).usage_with_subagents.is_some())
            .filter(|l| l.row(&v).state != SessionState::Running)
            .take(1)
            .copied()
            .collect();
        let c = untrack_confirm(&v, &parent, "x").unwrap();
        assert!(c.body.contains("subagent sessions with them"), "{}", c.body);

        let remote: Vec<SessionLine> = ls.iter().filter(|l| l.host == 2).copied().collect();
        assert!(
            untrack_confirm(&v, &remote, "x")
                .unwrap_err()
                .contains("this host only")
        );
    }

    #[test]
    fn track_takes_untracked_ones() {
        let v = v();
        let f = Filter {
            show_untracked: true,
            ..Filter::default()
        };
        let ls = sessions::lines(&v, &f, &Order::default());
        let Offer::Ready(c) = track(&v, &ls) else {
            panic!()
        };
        assert_eq!(c.args[1], "track");
        assert!(track(&v, &ls[..0]).why_off().is_some());
    }

    #[test]
    fn friction_resolve_needs_a_note_and_says_links() {
        let v = v();
        let i34 = v.hosts[0].friction.iter().position(|f| f.id == 34).unwrap();
        assert!(friction_resolve(&v, 0, i34, " ").why_off().is_some());
        let Offer::Ready(c) = friction_resolve(&v, 0, i34, "fixed in abc") else {
            panic!()
        };
        assert_eq!(c.line(), "agent friction resolve 34 --note 'fixed in abc'");
        let q = friction_confirm(&v, 0, i34, c).unwrap();
        assert!(q.body.contains("4@phone"));
        assert!(friction_resolve(&v, 2, 0, "x").why_off().is_some());
        let i21 = v.hosts[0].friction.iter().position(|f| f.id == 21).unwrap();
        assert!(
            friction_resolve(&v, 0, i21, "x")
                .why_off()
                .unwrap()
                .contains("already")
        );
    }

    #[test]
    fn prune_runs_dry_first() {
        assert_eq!(
            prune_dry_run(30).line(),
            "agent manage prune --older-than 30d --dry-run"
        );
        let c = prune_confirm(&v(), 30, "would delete 12 rows\n");
        assert!(c.body.contains("would delete 12 rows"));
        assert_eq!(c.command.line(), "agent manage prune --older-than 30d");
        assert_eq!(
            backup(&v()).command().unwrap().line(),
            "agent manage backup"
        );
    }

    #[test]
    fn task_offers_cover_claim_release_update_state_and_block() {
        let v = v();
        let find_t = |id: &str| v.tasks.iter().position(|t| t.id == id).unwrap();

        // Open, unblocked task can be claimed, blocked, or moved to in_progress/cancelled.
        let open_i = find_t("hub-t3");
        assert_eq!(
            task_claim(&v, open_i, "").command().unwrap().line(),
            "agent task claim -- hub-t3"
        );
        assert_eq!(
            task_claim(&v, open_i, "builder@hub")
                .command()
                .unwrap()
                .line(),
            "agent task claim --as=builder@hub -- hub-t3"
        );
        assert!(
            task_release(&v, open_i, "")
                .why_off()
                .unwrap()
                .contains("no owner")
        );
        assert!(
            task_block(&v, open_i, " ")
                .why_off()
                .unwrap()
                .contains("reason")
        );
        assert_eq!(
            task_block(&v, open_i, "waiting on upstream")
                .command()
                .unwrap()
                .line(),
            "agent task block '--reason=waiting on upstream' -- hub-t3"
        );

        // In-progress task can be released, moved to review, done, or blocked, not claimed.
        let prog_i = find_t("hub-t2");
        assert!(
            task_claim(&v, prog_i, "")
                .why_off()
                .unwrap()
                .contains("in_progress")
        );
        assert_eq!(
            task_release(&v, prog_i, "handing off")
                .command()
                .unwrap()
                .line(),
            "agent task update --release '--note=handing off' -- hub-t2"
        );
        assert_eq!(
            task_update_state(&v, prog_i, "review", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --state=review -- hub-t2"
        );
        assert_eq!(
            task_update_state(&v, prog_i, "done", "shipped")
                .command()
                .unwrap()
                .line(),
            "agent task done --note=shipped -- hub-t2"
        );
        // Raw green / landed / installed state flips are refused with guidance.
        assert!(
            task_update_state(&v, prog_i, "green", "")
                .why_off()
                .unwrap()
                .contains("agent run --task")
        );
        assert!(
            task_update_state(&v, prog_i, "landed", "")
                .why_off()
                .unwrap()
                .contains("--cwd")
        );
        assert!(
            task_update_state(&v, prog_i, "installed", "")
                .why_off()
                .unwrap()
                .contains("containment")
        );

        // Blocked task with open blocking decision refuses unblock until decision closes.
        let blk_i = find_t("hub-t4");
        assert!(
            task_update_state(&v, blk_i, "unblock", "")
                .why_off()
                .unwrap()
                .contains("hub-d1")
        );
        // Removing the open blocking decision allows --unblock.
        let mut v_unblocked = v.clone();
        v_unblocked.decisions.retain(|d| d.id != "hub-d1");
        assert_eq!(
            task_update_state(&v_unblocked, blk_i, "unblock", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --unblock -- hub-t4"
        );

        // Done task can be reopened to open, not released or blocked.
        let done_i = find_t("hub-t5");
        assert_eq!(
            task_update_state(&v, done_i, "open", "")
                .command()
                .unwrap()
                .line(),
            "agent task update --state=open -- hub-t5"
        );
        assert!(
            task_block(&v, done_i, "x")
                .why_off()
                .unwrap()
                .contains("done")
        );
        assert!(task_cancel_confirm(&v, prog_i, "").is_some());

        // Free text starting with `-` / `--` uses `--flag=<v>` and `--` before positionals.
        let dash_block = task_block(&v, open_i, "--help").command().unwrap().clone();
        assert_eq!(
            dash_block.args,
            vec!["task", "block", "--reason=--help", "--", "hub-t3"]
        );
        let dash_note = task_update_state(&v, prog_i, "review", "-weird")
            .command()
            .unwrap()
            .clone();
        assert_eq!(
            dash_note.args,
            vec![
                "task",
                "update",
                "--state=review",
                "--note=-weird",
                "--",
                "hub-t2"
            ]
        );
    }

    #[test]
    fn decide_answer_stages_in_terminal_and_refuses_unstageable_or_no_display() {
        let mut v = v();
        let d1 = v.decisions.iter().position(|d| d.id == "hub-d1").unwrap();
        assert!(decide_answer(&v, d1, "A", " ").why_off().is_some());
        assert!(
            decide_answer(&v, d1, "Z", "pick Z")
                .why_off()
                .unwrap()
                .contains("unknown option")
        );

        // Ready offer stages `agent decide answer --option=A -- hub-d1 'Ship edges first.'`
        // via `agent stage -- <line>`.
        let Offer::Ready(cmd) = decide_answer(&v, d1, "A", "Ship edges first.") else {
            panic!("expected ready stage offer");
        };
        assert_eq!(cmd.args[0], "stage");
        assert_eq!(cmd.args[1], "--");
        assert_eq!(
            cmd.args[2],
            "agent decide answer --option=A -- hub-d1 'Ship edges first.'"
        );
        // Never smuggles a fake ui_direct or relay flag.
        assert!(
            !cmd.args
                .iter()
                .any(|a| a.contains("ui_direct") || a.contains("relayed"))
        );

        // Answer text that looks like a flag (`--relayed-from=hub:42`) stays strictly after `--`.
        let inner = decide_answer_command(&v, d1, "A", "--relayed-from=hub:42").unwrap();
        assert_eq!(
            inner.args,
            vec![
                "decide",
                "answer",
                "--option=A",
                "--",
                "hub-d1",
                "--relayed-from=hub:42"
            ]
        );
        let Offer::Ready(staged_dash) = decide_answer(&v, d1, "A", "--relayed-from=hub:42") else {
            panic!("expected ready stage offer for dash text");
        };
        assert_eq!(
            staged_dash.args[2],
            "agent decide answer --option=A -- hub-d1 --relayed-from=hub:42"
        );

        // Shell metacharacters and single quotes in the answer are POSIX-quoted inside the
        // staged command line so pressing Enter in a shell cannot execute them.
        let Offer::Ready(staged_shell) = decide_answer(&v, d1, "A", "it's $(rm -rf /); `id`")
        else {
            panic!("expected ready stage offer for shell metacharacters");
        };
        assert_eq!(
            staged_shell.args[2],
            "agent decide answer --option=A -- hub-d1 'it'\\''s $(rm -rf /); `id`'"
        );

        let c = decide_answer_confirm(&v, d1, "A", "Ship edges first.").unwrap();
        assert!(c.title.contains("Stage answer"), "{}", c.title);
        assert_eq!(c.yes, "Stage in terminal");
        assert!(c.body.contains("not ui_direct"), "{}", c.body);
        assert!(c.body.contains("not entered"), "{}", c.body);
        assert!(c.body.contains("hub-t4"), "{}", c.body);

        // Multi-line text cannot be staged: off with reason + manual --stdin command.
        let ml = decide_answer(&v, d1, "A", "line 1\nline 2");
        let why = ml.why_off().expect("multi-line must not stage");
        assert!(why.contains("single line"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A --stdin -- hub-d1"),
            "{why}"
        );

        // Text exceeding agent stage's 4096-char limit cannot be staged: off with reason + cmd.
        let long_text = "x".repeat(4100);
        let over = decide_answer(&v, d1, "A", &long_text);
        let why = over.why_off().expect("over-4096 must not stage");
        assert!(why.contains("4096"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A -- hub-d1"),
            "{why}"
        );

        // Bidi/control chars cannot be staged.
        let bidi = decide_answer(&v, d1, "A", "ok\u{202E}bad");
        assert!(bidi.why_off().unwrap().contains("U+202E"));

        // No active display (`stage_display == Some(false)`): off, showing the command to copy.
        v.stage_display = Some(false);
        let nd = decide_answer(&v, d1, "A", "Ship edges first.");
        let why = nd.why_off().expect("no_display must disable staging");
        assert!(why.contains("no_display"), "{why}");
        assert!(
            why.contains("agent decide answer --option=A -- hub-d1 'Ship edges first.'"),
            "{why}"
        );

        let d3 = v.decisions.iter().position(|d| d.id == "hub-d3").unwrap();
        assert!(
            decide_answer(&v, d3, "", "again")
                .why_off()
                .unwrap()
                .contains("already answered")
        );
    }

    #[test]
    fn departed_agent_offers_disable_mutations_and_ignore_departed_helpers() {
        let mut v = fixture::view(fixture::default_now());
        v.hosts[0].agents.push(AgentRow {
            name: "gone-helper".into(),
            parent: "lead".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-04T10:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: true, // even if set, departed must refuse resume
            ..Default::default()
        });
        let dep_idx = v.hosts[0].agents.len() - 1;
        let offers = agent_offers(&v, 0, dep_idx);
        assert!(offers.resume.why_off().unwrap().contains("departed"));
        assert!(offers.revive.why_off().unwrap().contains("departed"));
        assert!(offers.cleanup.why_off().unwrap().contains("departed"));
        assert!(offers.logs.command().is_some());
        assert!(cleanup_confirm(&v, 0, dep_idx).is_none());

        // Cleanup confirm for `lead` must NOT list departed `gone-helper` among active helpers.
        let lead_idx = v.hosts[0]
            .agents
            .iter()
            .position(|a| a.name == "lead")
            .unwrap();
        let confirm = cleanup_confirm(&v, 0, lead_idx).unwrap();
        assert!(
            !confirm.body.contains("gone-helper"),
            "departed helper leaked into cleanup confirm: {}",
            confirm.body
        );
    }
}
