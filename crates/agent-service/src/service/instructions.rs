//! Go `internal/service/instructions.go`: the briefing every spawned agent
//! gets, the shared `agent` skill text, its launch script, and the agent
//! commands it may run unasked.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use anyhow::{Context, Result};

use agent_allowcmd::Checker;
use agent_backend::{HookReport, Provider};
use agent_base::gostd::{filepath, os as goos, strconv};
use agent_base::util;
use agent_bus::{
    AnswerKind, Decision, DecisionStatus, TaskDetail, TaskRef, TaskState, Time as BusTime,
};

use super::agent_service::AgentService;
use super::git_read::{ACT_WORKTREE_GIT_VERBS, DREAM_GIT_VERBS, git_read_allowed};

/// Shared map of how to use `agent` (`agent skill show`, `SKILL.md` body, and
/// the second half of every spawned agent's `instructions.md`).
///
/// Kept short (~40 lines) as a map to `agent help <command>` rather than a
/// full manual.
pub fn skill_text(binary: &str) -> String {
    let bin = if binary.is_empty() { "agent" } else { binary };
    format!(
        r#"# Coordinating agents with `agent`

`agent` coordinates AI CLIs (`claude`, `agy`, `aider`, `shell`) in `g3d-termd` sessions on this host and across hosts (`NAME@HOST`); use `{bin}` (or `agent` on `PATH`) rather than `g3d` to reach other agents. Run `agent` for an orientation, `agent help` for all commands, and `agent help <command>` for flags and examples. Run each call as one plain command (not through a shell variable like `$A send ...`, pipes, or `&&`) so pre-allowed commands run without a permission prompt.

## Core loop

    agent list                                                # agents here; --host HOST for another host
    agent roster pick --task review                           # which harness, model and host suit the task (see below)
    agent spawn helper --backend agy --model MODEL            # start a helper (<yourname>-<role> inside an agent)
    agent send helper "the task"                            # send now, or hold while busy (--now types in at once)
    agent wait helper --for idle,waiting --next --timeout 30m # wait for that turn (--any returns at first of several)
    agent state get helper _result                            # latest final reply (claude and agy; NAME@HOST too, redacted)
    agent logs helper --talk                                  # its transcript: prompts, replies, one-line tool calls (NAME@HOST too)
    agent status helper -v                                    # status, source, pending prompt detail, held count
    agent capture helper --lines 50                           # its screen: for a dialog or a stuck turn, not for reading replies
    agent cleanup helper                                      # stop and remove your helper (--ended cleans ended ones)
    agent index search "plain question"                       # find things: a ranked map of every project, from any host (--project P narrows it)

Finding things: `agent index search "plain question"` first, on any host: it answers from this host's index, or over the bus from a host that has one, and says which index answered and whether each file here matches the one it read. Use it for questions in plain words, ones that may span projects, or answers likely in a doc, a memory note, friction or an earlier agent session (about a second); `rg` for an exact name, string or file, and to confirm what the index points at. Before saying something doesn't exist or doesn't happen, search the index for it: a grep of the one folder you expected misses code that lives elsewhere.

Read other agents through their structured records first: `_result`, `agent logs` (the CLI's own transcript) and `agent state`. `agent capture` is the screen, for what only the screen shows: a dialog, a covered input line, what a person sees.

## Choosing a harness and model

Don't default to your own harness and model: each one sees a problem differently and runs at its own speed and cost. Before a spawn, ask the roster: `agent roster list` lists each host's harnesses and models with what they're good at, speed, cost, availability, and past evaluations; `agent roster pick --task KIND` (`edit`, `bugfix`, `feature`, `long-horizon`, `review`, `research`, `design`, `test`, `kernel`, `chat`) prints a ready `agent spawn` line, and `agent spawn NAME --pick KIND` spawns its top choice directly. Mix them: a review or a second opinion on another harness or model catches what yours misses; a fast, cheap model suits mechanical edits; save the strongest for long or hard work. Inside Claude Code, the Agent tool's `model` option runs a subagent on another Claude model without a new agent. When a run teaches you something about a model, record it, citing the session (`agent sessions` lists them):

    agent roster note HARNESS/MODEL --task KIND --verdict good|mixed|bad --session HARNESS:SESSION-ID "what happened" --why "..."

## Messages and prompts

- Messages from other agents start with `"[from NAME@HOST]"`: the sender can't see your terminal, so reply once with `agent send NAME@HOST "..."`, and wait for replies before reporting them.
- Messages starting with `"[from a person on HOST]"` or `"[from a Claude session on HOST]"` came from someone with no agent record: answer in your own terminal output.
- Messages sent to a busy `claude` or `agy` agent are held until its turn or step ends (`agent send NAME --now "..."` types in at once instead); act on held messages and reply as asked.
- `waiting` means blocked on a permission, workspace-trust, or CLI dialog: inspect `agent status NAME -v` and `agent capture NAME`; a person answers with `agent approve NAME --expect TOOL` or `agent deny NAME` (`agent wait --any --for waiting` watches for prompts).

## Fleet commands (`agent help <command>` for details)

- `agent fleet [--host HOST] [--json] [--report]`: tree across hosts, stuck flags, focus, running jobs, stale handoffs, and friction.
- `agent focus [NAME] [--clear] [--host HOST] [--follow]`: show, set, or follow which agent has focus.
- `agent stage "<command>" [--host HOST] [--ns NS] [--id ID] [--cwd DIR]` (`--list`, `--close ID`): open a display terminal and stage a command for a person to press Enter.
- `agent run <script> [args...]` (`--list`, `--show ID`, `--promote FILE`): run heavy scripts in a memory-limited scope so OOM spares your terminal.
- `agent template list|start|resume [NAME] [--host HOST]` (local `add`/`remove`): start or resume pre-approved agent templates across hosts.
- `agent revive NAME [--handoff FILE]`: continue an ended `claude` or `agy` agent on its conversation and re-brief it from its handoff doc.

## When the agent tool gets in your way

Check `agent friction list` first, vote on a match with `agent friction +1 ID`, or file one and carry on (`agent friction link ID ID@HOST` links cross-host duplicates):

    agent friction add "summary" --kind help|error|missing|bug|docs|brief|handover|skill|other
"#
    )
}

/// heldBriefing tells an agent on backend_name how messages sent while it
/// works reach it (see held.rs).
fn held_briefing(backend_name: &str) -> &'static str {
    if backend_name == "agy" {
        "A message sent to you while you're working is held until your current step \
(a model call and its tools) ends, then handed to you as a new prompt, starting with \
its \"[from ...]\" tag, in the middle of your turn: it's a message like any other, so \
act on it and reply as asked. When multiple messages arrive together, read all of them \
(oldest first, newest last) before acting and treat any marked SUPERSEDED as context only."
    } else {
        "A message sent to you while you're working is held until your next tool batch or \
turn ends, then handed to you as PostToolBatch hook context or Stop hook feedback \
(\"A message arrived while you were working: ...\"): it's a message like any other, so \
act on it and reply as asked. When multiple messages arrive together, read all of them \
(oldest first, newest last) before acting and treat any marked SUPERSEDED as context only."
    }
}

/// agentBriefingHeader is the per-agent part of `instructions.md`: who this
/// agent is, where it runs, who started it, the binary's full path, how to
/// name its helpers, and how held messages reach its backend.
fn agent_briefing_header(
    name: &str,
    host: &str,
    spawned_by: &str,
    bin: &str,
    backend_name: &str,
) -> String {
    let by = if spawned_by.is_empty() {
        "a user".to_string()
    } else {
        format!("agent {}", strconv::quote(spawned_by))
    };
    format!(
        r#"# Working with other agents (rmuxai)

You are agent {qname} on host {qhost}, started by {by} through rmuxai. Run `agent` by its full path, {bin}, since your shell's PATH may not include it. Your status (idle, processing, waiting on a permission prompt, ended) is reported automatically. Name any helper you spawn {name}-<role> (for example, `agent spawn {name}-review --backend agy` and `agent cleanup {name}-review`; `agent roster pick` suggests a harness and model). Clean up the helpers you spawn when their work is done, and don't clean up other agents unless asked to.

{held}
"#,
        qname = strconv::quote(name),
        qhost = strconv::quote(host),
        held = held_briefing(backend_name),
    )
}

/// agentSafeCommands are the agent subcommands a spawned agent may run without
/// a permission prompt: they read status, screens, transcripts, sessions, or
/// history (a coordinator needs capture and logs to see why a helper is stuck,
/// and sessions to find its peers), deliver
/// messages that
/// the recipient's own permission prompts still guard, or file and vote on
/// friction, which only writes a note, and link entries to the same problem
/// on other hosts (unlink is left out: it erases a link on both hosts).
/// approve/deny, keys, and send --force
/// are left out: they would let one agent answer another agent's prompts,
/// which is the user's call. So are spawn and cleanup, which start and stop
/// agents: the user approves each one. So are friction accept and resolve,
/// which are for the people working on the tool.
pub const AGENT_SAFE_COMMANDS: &[&str] = &[
    "send",
    "deliver",
    "stage",
    "list",
    "status",
    "statuses",
    "wait",
    "events",
    "capture",
    "logs",
    "sessions",
    "transcript",
    // Reads only, here or on another host: never state set or clear.
    "state get",
    "state list",
    "brief get",
    "brief list",
    "history",
    "friction add",
    "friction +1",
    "friction list",
    "friction show",
    "friction link",
    "friction links",
    // Findings: an owner reads and closes what was routed to it, and any
    // agent files what it finds (owner set stays a person's).
    "findings list",
    "findings show",
    "findings add",
    "findings resolve",
    // Not bare "roster": safe commands match as a prefix, so it would allow
    // roster set, disable and remove too. "roster list" is the same read.
    "roster list",
    "roster show",
    "roster pick",
    "roster picks",
    "roster note",
    // The index's reads only: never crawl, sync, embed, summarize, serve,
    // root, project, alias or lexicon, which write or start a process.
    "index search",
    "index show",
    "index tree",
    "index related",
    "index stale",
    "index config",
    "index usage",
    "index misses",
    // Fleet tasks and decisions: work items and relayed answers (decide answer
    // validates --relayed-from against this host's message log, and the store
    // refuses agents on person-level decisions). decide set-needs, task export,
    // and task import stay prompted.
    "task list",
    "task ready",
    "task show",
    "task create",
    "task claim",
    "task update",
    "task check",
    "task block",
    "task done",
    "task artifacts",
    "decide list",
    "decide show",
    "decide ask",
    "decide note",
    "decide answer",
    "decide record",
];

/// DREAM_READ_COMMANDS are what a dream's agent may run of the general
/// agent commands, in place of AGENT_SAFE_COMMANDS: reading only. A dream
/// sends no messages, files no friction (its own limitations go through
/// `dream limitation`), and writes no roster note but through its verb.
pub const DREAM_READ_COMMANDS: &[&str] = &[
    "help",
    "list",
    // Every host's agents, jobs and friction: the live state a dream checks
    // a doc's claim about who runs what against.
    "fleet",
    "status",
    "statuses",
    "logs",
    "sessions",
    "transcript",
    "history",
    "friction list",
    "friction show",
    // What is already found and open (it files through dream finding).
    "findings list",
    "findings show",
    "roster list",
    "roster show",
    // The index, read only: what a dream checks a claim against (no crawl,
    // root, project, embed, alias or summarize).
    "index search",
    "index show",
    "index tree",
    "index related",
    "index stale",
    "task list",
    "task ready",
    "task show",
    "decide list",
    "decide show",
    "dream state",
    "dream claims",
];

/// DREAM_AGENT_COMMANDS are the `agent dream` verbs a dream's own agent may
/// run without a prompt while its dream is open (docs/DREAMING.md): they
/// write only through the dream's narrow toolset. No other agent gets them,
/// and they are never in the launch rules: the PreToolUse hook decides each
/// one against the store. Each verb also checks the caller's role (a
/// dreamer writes; a generator proposes; a critic judges).
pub const DREAM_AGENT_COMMANDS: &[&str] = &[
    "dream idea",
    "dream ideas",
    "dream judge",
    "dream done",
    "dream note",
    "dream commit",
    "dream abandon",
    "dream friction dup",
    "dream friction link",
    "dream friction accept",
    "dream limitation",
    "dream finding",
    // Anything on the machine, its secrets redacted, secret stores refused.
    "dream read",
    "dream memory",
    "dream roster note",
    "dream propose",
    // Reading only: the global dream reads its project dreams' diaries.
    "dream show",
    "dream list",
];

/// ACT_AGENT_COMMANDS are the `agent dream act` verbs an act run's own
/// agent may run without a prompt while its run is open (docs/DREAMING-ACT.md,
/// "The general actor"). Each checks the run's scope itself: what is above
/// the scope is refused by the verb, not by this list.
pub const ACT_AGENT_COMMANDS: &[&str] = &[
    "dream act note",
    "dream act ask",
    "dream act done",
    "dream act give-up",
    "dream act check",
    "dream act commit",
    "dream act land",
    "dream act rebase",
    "dream act remove-worktree",
    "dream act delete-branch",
    "dream act cleanup-agent",
    "dream act crawl",
    "dream act show",
];

/// Whether command is one plain `git -C <worktree> status|diff|log|show
/// ...`, reading only, in the act run's own worktree (git_read.rs).
pub(crate) fn act_git_allowed(command: &str, worktree: &str) -> bool {
    let worktree = worktree.trim_end_matches('/');
    !worktree.is_empty() && git_read_allowed(command, ACT_WORKTREE_GIT_VERBS, |d| d == worktree)
}

/// The dream item kind whose key is `<repo>@<hash>` (agent_dream::gather).
const DREAM_KIND_COMMIT: &str = "commit";

/// Whether command is one plain `git -C <dir> <verb> ...` for a repo in
/// repos, or a linked worktree of one (a branch checked out under /var/tmp
/// is the same repo's), with a verb of DREAM_GIT_VERBS and arguments that
/// only read (git_read.rs).
pub(crate) fn dream_git_allowed(command: &str, repos: &BTreeSet<String>) -> bool {
    git_read_allowed(command, DREAM_GIT_VERBS, |d| {
        repos.contains(d) || main_checkout_of(d).is_some_and(|m| repos.contains(&m))
    })
}

/// The main checkout of the repo whose linked worktree dir is, by its
/// common git dir; None for a main checkout itself, or no repo.
fn main_checkout_of(dir: &str) -> Option<String> {
    // Relative would resolve against the hook's directory, not the shell's.
    let p = std::path::Path::new(dir);
    if !p.is_absolute() || !p.join(".git").is_file() {
        return None;
    }
    let out = std::process::Command::new("git")
        .args([
            "-C",
            dir,
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
        ])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let common = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let p = std::path::Path::new(&common);
    if p.file_name()? != ".git" {
        return None;
    }
    p.parent().map(|p| p.to_string_lossy().into_owned())
}

/// Maximum number of tasks shown in detail in an "Assigned work" briefing block.
pub const MAX_BRIEF_TASKS: usize = 5;
/// Maximum number of decisions shown per task (or standalone stopped-window list).
pub const MAX_BRIEF_DECISIONS_PER_TASK: usize = 6;
/// Maximum display characters for a task title in the briefing block.
pub const MAX_BRIEF_TITLE_CHARS: usize = 120;
/// Maximum display characters for a decision question in the briefing block.
pub const MAX_BRIEF_QUESTION_CHARS: usize = 160;
/// Maximum display characters for a verbatim decision answer in the briefing block.
pub const MAX_BRIEF_ANSWER_CHARS: usize = 300;
/// Hard character budget for the rendered "Assigned work" block.
pub const MAX_BRIEF_TOTAL_CHARS: usize = 4096;

/// Where an "Assigned work" block is being injected.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BriefContext {
    #[default]
    Spawn,
    Revive,
}

/// Inputs for [`format_assigned_work`], shared by brief-on-spawn (`instructions.md`)
/// and revive re-brief (`send_rebrief`).
#[derive(Debug, Clone, Default)]
pub struct AssignedWorkBrief {
    /// Owner label (`name@host`) used in pointers such as `agent task list --owner ...`.
    pub owner: String,
    /// Full task details to display (already ordered and capped to `MAX_BRIEF_TASKS`).
    pub tasks: Vec<TaskDetail>,
    /// Number of additional matching tasks omitted past `MAX_BRIEF_TASKS`.
    pub omitted_tasks: usize,
    /// Decisions answered while the agent was stopped that are not linked to any
    /// task in `tasks` (e.g. standalone decisions asked by this agent).
    pub extra_answered_while_stopped: Vec<Decision>,
    /// For revive: when the agent's previous run ended. Answered decisions with
    /// `answered_at > stopped_at` are marked `answered while stopped` and
    /// prioritized ahead of older decisions.
    pub stopped_at: Option<BusTime>,
    /// True when no task store was reachable.
    pub store_unreachable: bool,
    /// Optional explicit `--task-id` passed at spawn (named in the unreachable note).
    pub requested_task_id: String,
    /// Spawn vs revive wording.
    pub context: BriefContext,
}

/// Strips terminal control sequences and collapses newlines/tabs into single
/// spaces for single-line briefing fields.
fn brief_clean_line(s: &str) -> String {
    util::sanitize_terminal(&util::strip_ansi(s))
        .chars()
        .map(|c| match c {
            '\n' | '\r' | '\t' | '\u{2028}' | '\u{2029}' => ' ',
            other => other,
        })
        .collect()
}

/// Truncates `s` to at most `max_chars` Unicode scalar values, appending `…`
/// when truncated.
fn truncate_chars(s: &str, max_chars: usize) -> (String, bool) {
    let mut chars = s.chars();
    let mut out = String::new();
    for _ in 0..max_chars {
        match chars.next() {
            Some(c) => out.push(c),
            None => return (out, false),
        }
    }
    if chars.next().is_some() {
        out.push('…');
        (out, true)
    } else {
        (out, false)
    }
}

/// Sanitizes verbatim decision text for inclusion in a briefing list item:
/// strips terminal control sequences, indents continuation lines so they cannot
/// forge top-level headings or sender tags, and bounds length with a pointer to
/// `agent decide show <id>`.
fn format_brief_answer(raw: &str, decision_id: &str) -> String {
    let cleaned = util::sanitize_terminal(&util::strip_ansi(raw)).replace('\r', "");
    let (body, cut) = truncate_chars(&cleaned, MAX_BRIEF_ANSWER_CHARS);
    let mut indented = String::with_capacity(body.len());
    for (i, line) in body.split('\n').enumerate() {
        if i > 0 {
            indented.push_str("\n    ");
        }
        indented.push_str(line);
    }
    if cut {
        let did = brief_clean_line(decision_id);
        format!("{indented} (truncated; run `agent decide show {did}` for full text)")
    } else {
        indented
    }
}

fn answered_while_stopped(d: &Decision, stopped_at: Option<BusTime>) -> bool {
    d.status == DecisionStatus::Answered
        && !d.answered_at.is_zero()
        && stopped_at.is_some_and(|t| !t.is_zero() && d.answered_at.0 > t.0)
}

fn select_brief_decisions(
    decisions: &[Decision],
    stopped_at: Option<BusTime>,
) -> (Vec<&Decision>, usize) {
    let relevant: Vec<&Decision> = decisions
        .iter()
        .filter(|d| matches!(d.status, DecisionStatus::Open | DecisionStatus::Answered))
        .collect();
    if relevant.len() <= MAX_BRIEF_DECISIONS_PER_TASK {
        return (relevant, 0);
    }
    let mut newly_answered = Vec::new();
    let mut open_blocking = Vec::new();
    let mut open_other = Vec::new();
    let mut older_answered = Vec::new();
    for d in &relevant {
        if answered_while_stopped(d, stopped_at) {
            newly_answered.push(*d);
        } else if d.status == DecisionStatus::Open && d.blocking {
            open_blocking.push(*d);
        } else if d.status == DecisionStatus::Open {
            open_other.push(*d);
        } else {
            older_answered.push(*d);
        }
    }
    // Keep the newest answered decisions first when older ones must be trimmed.
    older_answered.reverse();

    let mut chosen: Vec<&Decision> = Vec::with_capacity(MAX_BRIEF_DECISIONS_PER_TASK);
    for bucket in [newly_answered, open_blocking, open_other, older_answered] {
        for d in bucket {
            if chosen.len() >= MAX_BRIEF_DECISIONS_PER_TASK {
                break;
            }
            chosen.push(d);
        }
    }
    let omitted = relevant.len().saturating_sub(chosen.len());
    (chosen, omitted)
}

fn format_brief_decision_line(
    d: &Decision,
    stopped_at: Option<BusTime>,
    include_item_id: bool,
) -> String {
    let did = brief_clean_line(&d.id);
    let (question, _) = truncate_chars(&brief_clean_line(&d.question), MAX_BRIEF_QUESTION_CHARS);
    let item_suffix = if include_item_id && !d.item_id.is_empty() {
        format!(" on {}", brief_clean_line(&d.item_id))
    } else {
        String::new()
    };
    match d.status {
        DecisionStatus::Answered => {
            let mut tags = vec!["answered".to_string()];
            if answered_while_stopped(d, stopped_at) {
                tags.push("answered while stopped".to_string());
            }
            tags.push(d.kind.as_str().to_string());
            tags.push(format!("needs={}", d.needs.as_str()));
            if let Some(pk) = d.proof_kind {
                tags.push(format!("proof={}", pk.as_str()));
            }
            if d.answer_kind == AnswerKind::Summary {
                tags.push("summary".to_string());
            }
            let opt = if d.chosen_option.is_empty() {
                String::new()
            } else {
                format!("option {}: ", brief_clean_line(&d.chosen_option))
            };
            let ans = format_brief_answer(&d.answer_verbatim, &d.id);
            format!(
                "  - Decision {did}{item_suffix} [{}]: \"{question}\" -> {opt}\"{ans}\"\n",
                tags.join(", ")
            )
        }
        DecisionStatus::Open => {
            let mut tags = vec!["open".to_string()];
            if d.blocking {
                tags.push("blocking".to_string());
            }
            tags.push(d.kind.as_str().to_string());
            tags.push(format!("needs={}", d.needs.as_str()));
            let rec = if d.recommendation.is_empty() {
                String::new()
            } else {
                let (r, _) = truncate_chars(&brief_clean_line(&d.recommendation), 80);
                format!(" (rec: {r})")
            };
            format!(
                "  - Decision {did}{item_suffix} [{}]: \"{question}\"{rec}\n",
                tags.join(", ")
            )
        }
        DecisionStatus::Withdrawn => String::new(),
    }
}

fn ordered_head_refs(detail: &TaskDetail) -> Vec<&TaskRef> {
    let mut heads: Vec<&TaskRef> = detail.refs.iter().filter(|r| r.is_head).collect();
    let item_source = detail.item.source.trim();
    if !item_source.is_empty() {
        heads.sort_by_key(|r| !r.source.eq_ignore_ascii_case(item_source));
    }
    heads
}

fn format_brief_task_block(detail: &TaskDetail, stopped_at: Option<BusTime>) -> String {
    let it = &detail.item;
    let id = brief_clean_line(&it.id);
    let (title, _) = truncate_chars(&brief_clean_line(&it.title), MAX_BRIEF_TITLE_CHARS);
    let mut out = format!("- **{id}** [{}]: {title}\n", it.state.as_str());

    let mut meta: Vec<String> = Vec::new();
    if !it.parent_id.is_empty() {
        meta.push(format!("parent: {}", brief_clean_line(&it.parent_id)));
    }
    if it.state == TaskState::Blocked && !it.blocked_reason.is_empty() {
        let (reason, _) = truncate_chars(&brief_clean_line(&it.blocked_reason), 100);
        meta.push(format!("blocked: {reason}"));
    }
    let heads = ordered_head_refs(detail);
    if heads.is_empty() {
        if !it.source.trim().is_empty() {
            meta.push(format!("source: {}", brief_clean_line(it.source.trim())));
        }
    } else {
        for r in heads.iter().take(2) {
            let mut ref_parts = Vec::new();
            if !r.source.trim().is_empty() {
                ref_parts.push(format!("source: {}", brief_clean_line(r.source.trim())));
            }
            if !r.line.trim().is_empty() {
                ref_parts.push(format!("line: {}", brief_clean_line(r.line.trim())));
            }
            if !r.revision.trim().is_empty() {
                let rev: String = brief_clean_line(r.revision.trim())
                    .chars()
                    .take(12)
                    .collect();
                ref_parts.push(format!("revision: {rev}"));
            }
            if !ref_parts.is_empty() {
                meta.push(ref_parts.join(", "));
            }
        }
        if heads.len() > 2 {
            meta.push(format!("+{} more head ref(s)", heads.len() - 2));
        }
    }
    if !meta.is_empty() {
        let _ = writeln!(out, "  {}", meta.join(" | "));
    }

    let (decisions, omitted_decisions) = select_brief_decisions(&detail.decisions, stopped_at);
    for d in decisions {
        out.push_str(&format_brief_decision_line(d, stopped_at, false));
    }
    if omitted_decisions > 0 {
        let _ = writeln!(
            out,
            "  - ... and {omitted_decisions} more decision(s); run `agent task show {id}`."
        );
    }
    out
}

/// Renders the compact "Assigned work" markdown block injected into a spawned
/// agent's `instructions.md` and appended to a revived agent's re-brief.
///
/// Uses neutral vocabulary only (`source`, `line`, `revision`) and bounds both
/// item counts and text length, pointing to `agent task show` for full details.
pub fn format_assigned_work(brief: &AssignedWorkBrief) -> String {
    if brief.store_unreachable {
        let req_id = brief_clean_line(brief.requested_task_id.trim());
        return match brief.context {
            BriefContext::Spawn => {
                if !req_id.is_empty() {
                    format!(
                        "## Assigned work\n\nNo task store was reachable when this agent started (could not load {req_id}); run `agent task show {req_id}` once it is back.\n"
                    )
                } else {
                    "## Assigned work\n\nNo task store was reachable when this agent started; run `agent task list` once it is back.\n"
                        .to_string()
                }
            }
            // Kept single-line for revive so a plain revive with no task store
            // stays below Claude's 3-newline paste-handover threshold.
            BriefContext::Revive => {
                "No task store was reachable at revive; run `agent task list` once it is back."
                    .to_string()
            }
        };
    }

    if brief.tasks.is_empty() && brief.extra_answered_while_stopped.is_empty() {
        return String::new();
    }

    let mut out = String::from(
        "## Assigned work\n\n\
Update work state with `agent task update <id> ...` — it replaces status messages; run `agent task show <id>` for full details.\n",
    );

    // Reserve room for a trailing overflow pointer so total stays within budget.
    const FOOTER_RESERVE: usize = 180;
    let body_cap = MAX_BRIEF_TOTAL_CHARS.saturating_sub(FOOTER_RESERVE);

    let mut omitted_tasks = brief.omitted_tasks;
    if !brief.tasks.is_empty() {
        out.push('\n');
        for (idx, detail) in brief.tasks.iter().enumerate() {
            let block = format_brief_task_block(detail, brief.stopped_at);
            if idx > 0 && out.chars().count() + block.chars().count() > body_cap {
                omitted_tasks += brief.tasks.len() - idx;
                break;
            }
            if idx == 0 && out.chars().count() + block.chars().count() > body_cap {
                let avail = body_cap.saturating_sub(out.chars().count());
                let (cut, _) = truncate_chars(&block, avail);
                out.push_str(&cut);
                if !out.ends_with('\n') {
                    out.push('\n');
                }
                omitted_tasks += brief.tasks.len().saturating_sub(1);
                break;
            }
            out.push_str(&block);
        }
    }

    let mut omitted_extra = 0usize;
    if !brief.extra_answered_while_stopped.is_empty() {
        let header = "\nDecisions answered while stopped:\n";
        if out.chars().count() + header.chars().count() <= body_cap {
            let mut section = String::from(header);
            let mut included = 0usize;
            for d in brief
                .extra_answered_while_stopped
                .iter()
                .take(MAX_BRIEF_DECISIONS_PER_TASK)
            {
                let line = format_brief_decision_line(d, brief.stopped_at, true);
                if out.chars().count() + section.chars().count() + line.chars().count() > body_cap {
                    break;
                }
                section.push_str(&line);
                included += 1;
            }
            if included > 0 {
                out.push_str(&section);
            }
            omitted_extra = brief
                .extra_answered_while_stopped
                .len()
                .saturating_sub(included);
        } else {
            omitted_extra = brief.extra_answered_while_stopped.len();
        }
    }

    let owner_flag = if brief.owner.trim().is_empty() {
        String::new()
    } else {
        format!(" --owner {}", brief_clean_line(brief.owner.trim()))
    };
    if omitted_tasks > 0 {
        let _ = writeln!(
            out,
            "\n... and {omitted_tasks} more task(s); run `agent task list{owner_flag}` and `agent task show <id>` for the rest."
        );
    }
    if omitted_extra > 0 {
        let _ = writeln!(
            out,
            "... and {omitted_extra} more decision(s) answered while stopped; run `agent decide list --all`."
        );
    }
    out
}

impl AgentService {
    /// Returns the shared `agent` skill text for `binary`.
    pub fn skill_text(binary: &str) -> String {
        skill_text(binary)
    }

    /// agentInstructions is the briefing every spawned agent gets, built from
    /// its own identity header plus [`skill_text`]. Backends deliver it
    /// through their own mechanism (`backend::InstructionsProvider`).
    pub(crate) fn agent_instructions(
        &self,
        name: &str,
        spawned_by: &str,
        backend_name: &str,
    ) -> String {
        let bin = if self.cfg.agent_binary.is_empty() {
            "agent"
        } else {
            self.cfg.agent_binary.as_str()
        };
        let mut out = agent_briefing_header(name, &self.cfg.host, spawned_by, bin, backend_name);
        out.push('\n');
        out.push_str(&skill_text(bin));
        out
    }

    /// writeInstructions saves the briefing in the agent's own directory and
    /// returns its path.
    pub(crate) fn write_instructions(
        &self,
        name: &str,
        spawned_by: &str,
        backend_name: &str,
        cwd: &str,
        assigned_work: &str,
    ) -> Result<String> {
        let dir = self.cfg.agent_dir(name);
        goos::mkdir_all(&dir, 0o700).context("creating agent dir")?;
        let path = filepath::abs(&filepath::join(&[dir.as_str(), "instructions.md"]))?;
        let mut text = self.agent_instructions(name, spawned_by, backend_name);
        for section in [
            self.machine_section(),
            self.start_here_section(cwd),
            assigned_work.to_string(),
        ] {
            if !section.is_empty() {
                text.push('\n');
                text.push_str(&section);
            }
        }
        goos::write_file(&path, text.as_bytes(), 0o600).context("writing instructions")?;
        Ok(path)
    }

    /// The machine note (`<data dir>/memory/start_here.md`, which the global
    /// dream keeps) as a briefing section, or "" when there is none. It goes
    /// before the project's start-here note, whatever the harness.
    pub(crate) fn machine_section(&self) -> String {
        if self.cfg.database_path.is_empty() {
            return String::new();
        }
        let data_dir = filepath::dir(&self.cfg.database_path);
        match agent_dream::start_here::machine_note(&data_dir) {
            Some((path, text)) => agent_dream::start_here::machine_section(&path, &text),
            None => String::new(),
        }
    }

    /// The start-here note (agent_dream::start_here) of the project an agent
    /// starts in, as a briefing section, or "" when it has none.
    pub(crate) fn start_here_section(&self, cwd: &str) -> String {
        let cwd = if cwd.is_empty() {
            std::env::current_dir()
                .map(|d| d.to_string_lossy().into_owned())
                .unwrap_or_default()
        } else {
            cwd.to_string()
        };
        let home = std::env::var("HOME").unwrap_or_default();
        let config_dir = std::env::var("CLAUDE_CONFIG_DIR").unwrap_or_default();
        let Some(projects) = agent_dream::start_here::projects_dir(
            self.cfg.claude_projects_dir.as_deref(),
            &config_dir,
            &home,
        ) else {
            return String::new();
        };
        match agent_dream::start_here::find(&projects, &cwd) {
            Some((path, text)) => agent_dream::start_here::briefing_section(&path, &text),
            None => String::new(),
        }
    }

    /// writeLaunchScript saves the launch command in the agent's directory and
    /// returns the short command that runs it. Typing the full command into the
    /// new session's shell can lose its end: until the shell's line editor is up,
    /// the terminal holds typed input in canonical mode, which macOS caps at 1024
    /// bytes (MAX_CANON), which a launch command with its flags and pre-allowed
    /// command rules can pass.
    pub(crate) fn write_launch_script(&self, name: &str, launch_cmd: &str) -> Result<String> {
        let dir = self.cfg.agent_dir(name);
        goos::mkdir_all(&dir, 0o700).context("creating agent dir")?;
        let path = filepath::abs(&filepath::join(&[dir.as_str(), "launch.sh"]))?;
        goos::write_file(&path, format!("{launch_cmd}\n").as_bytes(), 0o600)
            .context("writing launch script")?;
        Ok(format!("sh {}", util::shell_quote(&path)))
    }

    /// hookApproval is the hook output that approves hr's shell command without
    /// a prompt, or None. It approves what the allow rules can't match, since they
    /// match the command's text: this binary by any path or symlink, or with -q
    /// before the subcommand. Only one plain run of it with a subcommand in
    /// AGENT_SAFE_COMMANDS qualifies (see allowcmd); anything else is left to the
    /// normal permission flow, so nothing is ever denied here. The agent
    /// called name may also run DREAM_AGENT_COMMANDS while its dream is open,
    /// and `git -C <repo>` that reads (git_read.rs) in a repo of its dream.
    pub(crate) fn hook_approval(
        &self,
        name: &str,
        provider: &dyn Provider,
        hr: &HookReport,
    ) -> Option<Vec<u8>> {
        let ha = provider.as_hook_allower()?;
        if hr.command.is_empty() {
            return None;
        }
        // An act run's agent: its reading commands, its verbs (each checks
        // the run's scope), and git that reads its worktree or the scope.
        if let Ok(Some(run)) = self.storage.open_act_run_of(name) {
            let reason = self.act_command_allowed(&run, &hr.command, &hr.cwd)?;
            return Some(ha.allow_output(reason));
        }
        // A dream's agent gets its own, narrower list, never the general one
        // (which sends messages and files friction).
        let Ok(Some(dream)) = self.storage.open_dream_of(name) else {
            if !self.cfg.agent_binary.is_empty() {
                let c = Checker::new(self.cfg.agent_binary.clone(), AGENT_SAFE_COMMANDS);
                if c.check(&hr.command, &hr.cwd).is_ok() {
                    return Some(ha.allow_output(
                        "rmuxai: a safe agent command, pre-allowed for spawned agents",
                    ));
                }
            }
            return None;
        };
        let reason = self.dream_command_allowed(dream.id, &hr.command, &hr.cwd)?;
        Some(ha.allow_output(reason))
    }

    /// Why `command` may run without a prompt for the agent of open act run
    /// `run`, or None: a reading agent command, an act verb, or git reading
    /// its worktree or a scoped repo.
    pub(crate) fn act_command_allowed(
        &self,
        run: &agent_store::ActRun,
        command: &str,
        cwd: &str,
    ) -> Option<&'static str> {
        if command.is_empty() {
            return None;
        }
        if !self.cfg.agent_binary.is_empty() {
            let c = Checker::new(self.cfg.agent_binary.clone(), DREAM_READ_COMMANDS);
            if c.check(command, cwd).is_ok() {
                return Some("rmuxai: a reading agent command, pre-allowed for an act run's agent");
            }
            let c = Checker::new(self.cfg.agent_binary.clone(), ACT_AGENT_COMMANDS);
            if c.check(command, cwd).is_ok() {
                return Some(
                    "rmuxai: an act verb, pre-allowed for its open run's agent (the verb checks its scope)",
                );
            }
        }
        if act_git_allowed(command, &run.worktree) {
            return Some("rmuxai: git reading an act run's own worktree");
        }
        let repos: BTreeSet<String> = self
            .storage
            .dream_scope()
            .unwrap_or_default()
            .into_iter()
            .collect();
        if dream_git_allowed(command, &repos) {
            return Some("rmuxai: git that reads a scoped repo, for an act run's agent");
        }
        None
    }

    /// Why `command` may run without a prompt for the agent of open dream
    /// `dream_id`, or None: a reading agent command, a dream verb, or `git -C
    /// <repo>` that reads (DREAM_GIT_VERBS, git_read.rs) in a repo of the
    /// dream (its commits' repos and every scoped project). Claude's hook and a confined agy agent's
    /// (confine.rs) both ask it.
    pub(crate) fn dream_command_allowed(
        &self,
        dream_id: i64,
        command: &str,
        cwd: &str,
    ) -> Option<&'static str> {
        if command.is_empty() {
            return None;
        }
        if !self.cfg.agent_binary.is_empty() {
            let c = Checker::new(self.cfg.agent_binary.clone(), DREAM_READ_COMMANDS);
            if c.check(command, cwd).is_ok() {
                return Some("rmuxai: a reading agent command, pre-allowed for a dream's agent");
            }
            let c = Checker::new(self.cfg.agent_binary.clone(), DREAM_AGENT_COMMANDS);
            if c.check(command, cwd).is_ok() {
                return Some("rmuxai: a dream verb, pre-allowed for its open dream's agent");
            }
        }
        let items = self.storage.dream_items(dream_id).ok()?;
        let mut repos: BTreeSet<String> = items
            .iter()
            .filter(|i| i.kind == DREAM_KIND_COMMIT)
            .filter_map(|i| i.key.rsplit_once('@').map(|(repo, _)| repo.to_string()))
            .collect();
        // The scoped projects too, so a dream can check memory against the
        // repo as it is now, even with no new commits.
        repos.extend(self.storage.dream_scope().unwrap_or_default());
        if dream_git_allowed(command, &repos) {
            return Some("rmuxai: git that reads a repo of the dream, pre-allowed for its agent");
        }
        None
    }

    /// allowedCommandPrefixes are AGENT_SAFE_COMMANDS as the agent may type them:
    /// bare (on PATH) or by the full path the briefing gives.
    pub(crate) fn allowed_command_prefixes(&self) -> Vec<String> {
        self.command_prefixes(AGENT_SAFE_COMMANDS)
    }

    /// The launch rules for subcommands `subs`, as the agent may type them.
    pub(crate) fn command_prefixes(&self, subs: &[&str]) -> Vec<String> {
        let mut prefixes = Vec::new();
        for sub in subs {
            prefixes.push(format!("agent {sub}"));
            if !self.cfg.agent_binary.is_empty() {
                prefixes.push(format!("{} {sub}", self.cfg.agent_binary));
            }
        }
        prefixes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_base::config::Config;
    use std::sync::Arc;

    fn svc(cfg: Config) -> AgentService {
        let dir = tempfile::Builder::new()
            .prefix("svc-instr")
            .tempdir_in("/var/tmp")
            .unwrap();
        let store = Arc::new(agent_store::Store::open(dir.path().join("t.db")).unwrap());
        // The briefing reads nothing but the config.
        struct NoTerm;
        impl agent_termd::Ops for NoTerm {
            fn create_session(
                &self,
                _: &str,
                _: &std::collections::HashMap<String, String>,
            ) -> Result<()> {
                unreachable!()
            }
            fn create_session_in(
                &self,
                _: &str,
                _: &str,
                _: &std::collections::HashMap<String, String>,
            ) -> Result<()> {
                unreachable!()
            }
            fn kill_session(&self, _: &str) -> Result<()> {
                unreachable!()
            }
            fn respawn_pane(&self, _: &str) -> Result<()> {
                unreachable!()
            }
            fn session_exists(&self, _: &str) -> Result<bool> {
                unreachable!()
            }
            fn list_sessions(&self) -> Result<Vec<agent_termd::Session>> {
                unreachable!()
            }
            fn send_keys(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn paste_text(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn capture(&self, _: &str, _: i32) -> Result<String> {
                unreachable!()
            }
            fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
                unreachable!()
            }
            fn pane_pids(&self) -> Result<std::collections::HashMap<i32, String>> {
                unreachable!()
            }
        }
        AgentService::new(
            cfg,
            store,
            Arc::new(NoTerm),
            Arc::new(agent_backend::new_registry()),
        )
    }

    #[test]
    fn test_briefing_explains_sender_tags() {
        let s = svc(Config {
            host: "h".into(),
            ..Default::default()
        });
        let brief = s.agent_instructions("lead", "", "claude");
        for want in [
            r#""[from NAME@HOST]""#,
            r#""[from a person on HOST]""#,
            r#""[from a Claude session on HOST]""#,
            "no agent record",
            "Stop hook feedback",
            "--now",
            "not through a shell variable",
        ] {
            assert!(brief.contains(want), "briefing lacks {want}");
        }
    }

    // The machine note goes in before the project's start-here note, for any
    // harness.
    #[test]
    fn test_briefing_puts_the_machine_note_before_the_projects() {
        let tmp = tempfile::Builder::new()
            .prefix("svc-machine")
            .tempdir_in("/var/tmp")
            .unwrap();
        let root = tmp.path().to_string_lossy().into_owned();
        let data = format!("{root}/data");
        let projects = format!("{root}/projects");
        let cwd = format!("{root}/app");
        std::fs::create_dir_all(format!("{data}/memory")).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();
        let mem = format!(
            "{projects}/{}/memory",
            agent_dream::start_here::project_folder(&cwd)
        );
        std::fs::create_dir_all(&mem).unwrap();
        std::fs::write(format!("{mem}/start_here.md"), "Run make test.\n").unwrap();
        let s = svc(Config {
            host: "h".into(),
            database_path: format!("{data}/rmuxai.db"),
            claude_projects_dir: Some(projects.clone()),
            ..Default::default()
        });
        for backend in ["claude", "agy"] {
            let path = s.write_instructions("a", "", backend, &cwd, "").unwrap();
            let text = std::fs::read_to_string(&path).unwrap();
            assert!(!text.contains("## This machine"), "no machine note yet");
            assert!(text.contains("## Start here"), "{text}");
        }
        std::fs::write(
            format!("{data}/memory/start_here.md"),
            "---\nname: start-here\n---\nBuild in /var/tmp.\n",
        )
        .unwrap();
        for backend in ["claude", "agy"] {
            let path = s.write_instructions("a", "", backend, &cwd, "").unwrap();
            let text = std::fs::read_to_string(&path).unwrap();
            let machine = text.find("## This machine").expect("the machine note");
            let project = text.find("## Start here").expect("the project's note");
            assert!(machine < project, "{backend}: {text}");
            assert!(text.contains("Build in /var/tmp."), "{text}");
        }
    }

    // agy gets held messages as prompts after a step, not as Stop hook feedback.
    #[test]
    fn test_briefing_for_agy() {
        let s = svc(Config {
            host: "h".into(),
            ..Default::default()
        });
        let brief = s.agent_instructions("lead", "", "agy");
        assert!(
            !brief.contains("Stop hook")
                && brief.contains("current step")
                && brief.contains("--now"),
            "agy briefing on held messages:\n{brief}"
        );
        assert!(
            brief.contains("rather than `g3d` to reach other agents."),
            "agy briefing lost the rule against driving g3d directly:\n{brief}"
        );
    }

    #[test]
    fn test_dream_git_allowed() {
        let repos = BTreeSet::from(["/srv/app".to_string()]);
        for cmd in [
            "git -C /srv/app log --oneline -n 20",
            "git -C /srv/app/ show abc123 --stat",
            "git -C '/srv/app' show abc123",
            "git -C /srv/app ls-files",
            "git -C /srv/app branch -a",
            "git -C /srv/app worktree list",
            "git -C /srv/app diff --stat",
            "git -C /srv/app status",
            "git -C /srv/app rev-parse HEAD",
            "git -C /srv/app blame src/main.rs",
        ] {
            assert!(dream_git_allowed(cmd, &repos), "{cmd}: want allowed");
        }
        // git_read.rs has the full set both ways.
        for cmd in [
            "git -C /srv/other log",
            "git log",
            "git -C /srv/app push",
            "git -C /srv/app commit -m x",
            "git -C /srv/app branch new",
            "git -C /srv/app worktree add /tmp/x",
            "git -C /srv/app log --output=/tmp/x",
            "git -C /srv/app show --ext-diff abc",
            "git -C /srv/app log; rm -rf /",
            "git -C /srv/app log | sh",
            "/usr/bin/git -C /srv/app log",
            "git -C $HOME log",
        ] {
            assert!(!dream_git_allowed(cmd, &repos), "{cmd}: want refused");
        }
    }

    #[test]
    fn test_briefing_covers_friction() {
        let s = svc(Config {
            host: "h".into(),
            agent_binary: "/opt/x/agent".into(),
            ..Default::default()
        });
        let brief = s.agent_instructions("lead", "", "claude");
        for want in [
            "## When the agent tool gets in your way",
            "`agent friction list`",
            "`agent friction +1 ID`",
            "    agent friction add \"summary\" --kind help|error|missing|bug|docs|brief|handover|skill|other\n",
            "`agent friction link ID ID@HOST`",
        ] {
            assert!(brief.contains(want), "briefing lacks {want:?}");
        }

        let prefixes = s.allowed_command_prefixes();
        for want in [
            "agent friction add",
            "/opt/x/agent friction +1",
            "agent friction list",
            "agent friction show",
            "agent friction link",
            "/opt/x/agent friction links",
            "agent history",
            "agent capture",
            "/opt/x/agent capture",
            "agent logs",
            "/opt/x/agent logs",
            "agent stage",
            "/opt/x/agent stage",
        ] {
            assert!(
                prefixes.iter().any(|p| p == want),
                "pre-allowed commands lack {want:?}"
            );
        }
        for p in &prefixes {
            // A finding is closed by the agent it was routed to; friction
            // is a person's to accept and resolve.
            assert!(
                !((p.contains("accept") || p.contains("resolve"))
                    && !p.contains("findings resolve")
                    || p == "agent friction"
                    || p == "agent findings"
                    || p.contains("findings owner")),
                "pre-allowed {p:?}: accepting and resolving friction, and naming owners, is for people"
            );
            assert!(
                !p.contains("unlink"),
                "pre-allowed {p:?}: unlink erases a link on both hosts"
            );
        }
    }

    #[test]
    fn test_skill_text_is_concise_and_shared_with_briefing() {
        let skill = skill_text("/opt/x/agent");
        let line_count = skill.lines().count();
        assert!(
            (30..=50).contains(&line_count),
            "skill_text should stay around 40 lines, got {line_count}:\n{skill}"
        );
        for want in [
            "/opt/x/agent",
            "agent help <command>",
            "agent list",
            "agent spawn helper --backend agy",
            "agent roster pick --task",
            "agent roster note",
            "agent send helper",
            "agent stage",
            "agent wait helper --for idle,waiting --next",
            "agent state get helper _result",
            "agent cleanup helper",
            "agent approve NAME --expect TOOL",
            "agent deny NAME",
            "agent fleet",
            "agent focus",
            "agent run",
            "agent template",
            "agent revive",
            "agent friction add",
        ] {
            assert!(skill.contains(want), "skill_text lacks {want:?}");
        }

        let s = svc(Config {
            host: "box".into(),
            agent_binary: "/opt/x/agent".into(),
            ..Default::default()
        });
        let brief = s.agent_instructions("worker", "lead", "claude");
        assert!(
            brief.starts_with("# Working with other agents (rmuxai)\n\nYou are agent \"worker\" on host \"box\", started by agent \"lead\""),
            "briefing should open with the agent's identity:\n{brief}"
        );
        assert!(
            brief.ends_with(&skill),
            "briefing must end with the exact shared skill_text"
        );
    }

    fn sample_detail(id: &str, title: &str, state: TaskState) -> TaskDetail {
        TaskDetail {
            item: agent_bus::TaskItem {
                id: id.into(),
                title: title.into(),
                state,
                source: "demo".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn test_format_assigned_work_fields_neutral_words_and_decisions() {
        let mut d1 = sample_detail("hub-t1", "Wire spawn briefing", TaskState::InProgress);
        d1.item.parent_id = "hub-t0".into();
        d1.refs = vec![
            TaskRef {
                id: 1,
                item_id: "hub-t1".into(),
                source: "demo".into(),
                line: "old-line".into(),
                revision: "1111111111111111111111111111111111111111".into(),
                is_head: false,
                ..Default::default()
            },
            TaskRef {
                id: 2,
                item_id: "hub-t1".into(),
                source: "other-src".into(),
                line: "side-line".into(),
                revision: "2222222222222222222222222222222222222222".into(),
                is_head: true,
                ..Default::default()
            },
            TaskRef {
                id: 3,
                item_id: "hub-t1".into(),
                source: "demo".into(),
                line: "task-brief".into(),
                revision: "abcdef1234567890abcdef1234567890abcdef12".into(),
                is_head: true,
                ..Default::default()
            },
        ];
        d1.decisions = vec![
            Decision {
                id: "hub-d1".into(),
                item_id: "hub-t1".into(),
                kind: agent_bus::DecisionKind::Design,
                needs: agent_bus::DecisionNeeds::Relay,
                status: DecisionStatus::Answered,
                question: "Keep neutral wording?".into(),
                answer_verbatim: "Yes, never speak VCS names here.".into(),
                answer_kind: AnswerKind::Verbatim,
                chosen_option: "A".into(),
                proof_kind: Some(agent_bus::ProofKind::Relayed),
                ..Default::default()
            },
            Decision {
                id: "hub-d2".into(),
                item_id: "hub-t1".into(),
                kind: agent_bus::DecisionKind::Install,
                needs: agent_bus::DecisionNeeds::Person,
                status: DecisionStatus::Open,
                blocking: true,
                question: "Include summary tag?".into(),
                recommendation: "Yes".into(),
                ..Default::default()
            },
            Decision {
                id: "hub-d3".into(),
                item_id: "hub-t1".into(),
                kind: agent_bus::DecisionKind::Design,
                needs: agent_bus::DecisionNeeds::Relay,
                status: DecisionStatus::Withdrawn,
                question: "Withdrawn question?".into(),
                ..Default::default()
            },
        ];

        let rendered = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            tasks: vec![d1],
            context: BriefContext::Spawn,
            ..Default::default()
        });

        for want in [
            "## Assigned work",
            "agent task update <id>",
            "replaces status messages",
            "agent task show <id>",
            "- **hub-t1** [in_progress]: Wire spawn briefing",
            "parent: hub-t0",
            "source: demo, line: task-brief, revision: abcdef123456",
            "Decision hub-d1 [answered, design, needs=relay, proof=relayed]: \"Keep neutral wording?\" -> option A: \"Yes, never speak VCS names here.\"",
            "Decision hub-d2 [open, blocking, install, needs=person]: \"Include summary tag?\" (rec: Yes)",
        ] {
            assert!(rendered.contains(want), "missing {want:?} in:\n{rendered}");
        }
        // Primary source head ref must appear before secondary head ref; non-head omitted.
        let pos_primary = rendered.find("source: demo").unwrap();
        let pos_secondary = rendered.find("source: other-src").unwrap();
        assert!(pos_primary < pos_secondary, "ordering:\n{rendered}");
        assert!(
            !rendered.contains("old-line"),
            "non-head leaked:\n{rendered}"
        );
        assert!(
            !rendered.contains("hub-d3"),
            "withdrawn leaked:\n{rendered}"
        );

        // Neutral vocabulary invariant: zero git/commit/branch/worktree/repo tokens.
        let lower = rendered.to_ascii_lowercase();
        for forbidden in ["git", "commit", "branch", "worktree", "repo"] {
            assert!(
                !lower.contains(forbidden),
                "forbidden word {forbidden:?} in:\n{rendered}"
            );
        }
    }

    #[test]
    fn test_format_assigned_work_compaction_and_sanitization() {
        let t_stop = BusTime(agent_store::Time::date_utc(2026, 12, 4, 12, 0, 0, 0).0);
        let t_before = BusTime(agent_store::Time::date_utc(2026, 12, 4, 11, 0, 0, 0).0);
        let t_after = BusTime(agent_store::Time::date_utc(2026, 12, 4, 13, 0, 0, 0).0);

        let mut d = sample_detail(
            "hub-t1",
            "Sanitize \x1b[31mANSI\x1b[0m\ntitle",
            TaskState::Blocked,
        );
        d.item.blocked_reason = "waiting on \x07decision".into();
        // Add 8 decisions (> MAX_BRIEF_DECISIONS_PER_TASK = 6):
        // 4 older answered, 1 open non-blocking, 1 open blocking, 1 newly answered, 1 multiline long answer.
        for i in 1..=4 {
            d.decisions.push(Decision {
                id: format!("hub-d{i}"),
                status: DecisionStatus::Answered,
                question: format!("Old Q{i}?"),
                answer_verbatim: format!("Old A{i}"),
                answered_at: t_before,
                ..Default::default()
            });
        }
        d.decisions.push(Decision {
            id: "hub-d5".into(),
            status: DecisionStatus::Open,
            blocking: false,
            question: "Open normal?".into(),
            ..Default::default()
        });
        d.decisions.push(Decision {
            id: "hub-d6".into(),
            status: DecisionStatus::Open,
            blocking: true,
            question: "Open blocking?".into(),
            ..Default::default()
        });
        d.decisions.push(Decision {
            id: "hub-d7".into(),
            status: DecisionStatus::Answered,
            answer_kind: AnswerKind::Summary,
            question: "Answered while stopped?".into(),
            answer_verbatim: format!(
                "Line one\nLine two {}",
                "x".repeat(MAX_BRIEF_ANSWER_CHARS + 50)
            ),
            answered_at: t_after,
            ..Default::default()
        });
        d.decisions.push(Decision {
            id: "hub-d8".into(),
            status: DecisionStatus::Answered,
            question: "Newest old?".into(),
            answer_verbatim: "Keep newest old".into(),
            answered_at: t_before,
            ..Default::default()
        });

        let rendered = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            tasks: vec![d],
            omitted_tasks: 2,
            stopped_at: Some(t_stop),
            context: BriefContext::Revive,
            ..Default::default()
        });

        assert!(
            !rendered.contains('\x1b') && !rendered.contains('\x07'),
            "control chars leaked:\n{rendered:?}"
        );
        assert!(rendered.contains("Sanitize ANSI title"), "{rendered}");
        assert!(
            rendered.contains("blocked: waiting on decision"),
            "{rendered}"
        );
        // Newly answered + open blocking + open normal + newest older answered must survive trimming.
        assert!(
            rendered.contains("hub-d7"),
            "newly answered dropped:\n{rendered}"
        );
        assert!(rendered.contains("answered while stopped"), "{rendered}");
        assert!(rendered.contains("summary"), "{rendered}");
        assert!(
            rendered.contains("\n    Line two "),
            "multiline answer not indented:\n{rendered}"
        );
        assert!(
            rendered.contains("run `agent decide show hub-d7` for full text"),
            "long answer truncation pointer missing:\n{rendered}"
        );
        assert!(
            rendered.contains("hub-d6"),
            "open blocking dropped:\n{rendered}"
        );
        assert!(
            rendered.contains("hub-d5"),
            "open non-blocking dropped:\n{rendered}"
        );
        assert!(
            rendered.contains("hub-d8"),
            "newest old dropped:\n{rendered}"
        );
        assert!(
            rendered.contains("... and 2 more decision(s); run `agent task show hub-t1`."),
            "omitted decision pointer missing:\n{rendered}"
        );
        assert!(
            rendered.contains("... and 2 more task(s); run `agent task list --owner worker@hub`"),
            "omitted task pointer missing:\n{rendered}"
        );
        assert!(
            rendered.chars().count() <= MAX_BRIEF_TOTAL_CHARS,
            "exceeded total budget: {}",
            rendered.chars().count()
        );

        // Many huge tasks still stay bounded under MAX_BRIEF_TOTAL_CHARS.
        let big_tasks: Vec<TaskDetail> = (1..=20)
            .map(|i| {
                let mut t = sample_detail(&format!("hub-t{i}"), &"T".repeat(120), TaskState::Open);
                for j in 1..=4 {
                    t.decisions.push(Decision {
                        id: format!("hub-d{i}{j}"),
                        status: DecisionStatus::Answered,
                        question: "Q".repeat(120),
                        answer_verbatim: "A".repeat(280),
                        ..Default::default()
                    });
                }
                t
            })
            .collect();
        let bounded = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            tasks: big_tasks,
            context: BriefContext::Spawn,
            ..Default::default()
        });
        assert!(
            bounded.chars().count() <= MAX_BRIEF_TOTAL_CHARS,
            "bounded total len {} > {MAX_BRIEF_TOTAL_CHARS}",
            bounded.chars().count()
        );
        assert!(
            bounded.contains("more task(s); run `agent task list --owner worker@hub`"),
            "missing overflow footer:\n{bounded}"
        );
    }

    #[test]
    fn test_format_assigned_work_unreachable_extra_and_write_instructions() {
        // Empty reachable brief produces empty string.
        assert_eq!(
            format_assigned_work(&AssignedWorkBrief {
                owner: "worker@hub".into(),
                context: BriefContext::Spawn,
                ..Default::default()
            }),
            ""
        );

        // Store unreachable on spawn (with and without requested_task_id).
        let unreach_id = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            store_unreachable: true,
            requested_task_id: "hub-t9".into(),
            context: BriefContext::Spawn,
            ..Default::default()
        });
        assert!(
            unreach_id.contains("## Assigned work")
                && unreach_id.contains("No task store was reachable")
                && unreach_id.contains("agent task show hub-t9"),
            "{unreach_id}"
        );
        let unreach_plain = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            store_unreachable: true,
            context: BriefContext::Spawn,
            ..Default::default()
        });
        assert!(unreach_plain.contains("agent task list"), "{unreach_plain}");

        // Store unreachable on revive stays strictly single-line (0 newlines).
        let unreach_revive = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            store_unreachable: true,
            context: BriefContext::Revive,
            ..Default::default()
        });
        assert!(
            unreach_revive.contains("No task store was reachable at revive")
                && !unreach_revive.contains('\n'),
            "revive unreachable must be single-line: {unreach_revive:?}"
        );

        // Standalone decisions answered while stopped render even with zero owned tasks.
        let t_stop = BusTime(agent_store::Time::date_utc(2026, 12, 4, 12, 0, 0, 0).0);
        let t_after = BusTime(agent_store::Time::date_utc(2026, 12, 4, 12, 5, 0, 0).0);
        let extra = format_assigned_work(&AssignedWorkBrief {
            owner: "worker@hub".into(),
            stopped_at: Some(t_stop),
            extra_answered_while_stopped: vec![Decision {
                id: "hub-d42".into(),
                item_id: "hub-t99".into(),
                status: DecisionStatus::Answered,
                question: "Ship to fleet?".into(),
                answer_verbatim: "Hold until Tuesday.".into(),
                answered_at: t_after,
                ..Default::default()
            }],
            context: BriefContext::Revive,
            ..Default::default()
        });
        assert!(
            extra.contains("Decisions answered while stopped:")
                && extra.contains("Decision hub-d42 on hub-t99")
                && extra.contains("answered while stopped")
                && extra.contains("Hold until Tuesday."),
            "{extra}"
        );

        // write_instructions appends assigned_work after ## Start here.
        let tmp = tempfile::Builder::new()
            .prefix("svc-assigned")
            .tempdir_in("/var/tmp")
            .unwrap();
        let root = tmp.path().to_string_lossy().into_owned();
        let projects = format!("{root}/projects");
        let cwd = format!("{root}/app");
        std::fs::create_dir_all(&cwd).unwrap();
        let mem = format!(
            "{projects}/{}/memory",
            agent_dream::start_here::project_folder(&cwd)
        );
        std::fs::create_dir_all(&mem).unwrap();
        std::fs::write(format!("{mem}/start_here.md"), "Project note.\n").unwrap();
        let s = svc(Config {
            host: "box".into(),
            database_path: format!("{root}/data/rmuxai.db"),
            claude_projects_dir: Some(projects),
            ..Default::default()
        });
        let path = s
            .write_instructions("worker", "lead", "claude", &cwd, &unreach_id)
            .unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        let start_pos = text.find("## Start here").expect("start here");
        let assigned_pos = text.find("## Assigned work").expect("assigned work");
        assert!(start_pos < assigned_pos, "{text}");
    }
}
