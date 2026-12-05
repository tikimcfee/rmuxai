//! Go `internal/service/instructions.go`: the briefing every spawned agent
//! gets, the shared `agent` skill text, its launch script, and the agent
//! commands it may run unasked.

use std::collections::BTreeSet;

use anyhow::{Context, Result};

use agent_allowcmd::Checker;
use agent_backend::{HookReport, Provider};
use agent_base::gostd::{filepath, os as goos, strconv};
use agent_base::util;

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
        repos.contains(d) || linked_worktree_of(d, repos).is_some()
    })
}

/// The repo in repos whose linked worktree dir is. The agent names dir, so
/// its .git file is only a claim, read as text (no git runs in dir); git
/// runs only in the claimed repo once it is in repos, and that repo must
/// list dir as its worktree. A git that fails or stalls is a no.
fn linked_worktree_of(dir: &str, repos: &BTreeSet<String>) -> Option<String> {
    // Relative would resolve against the hook's directory, not the shell's.
    let p = std::path::Path::new(dir);
    if !p.is_absolute() {
        return None;
    }
    let claim = agent_source::claimed_main_checkout(p)?;
    // By where both lead: a scoped repo named through a symlink is the one
    // git wrote into the worktree's .git by its real path. git then runs in
    // the trusted entry of repos, never in the claimed path itself.
    let claim = std::fs::canonicalize(claim).ok()?;
    let repo = repos
        .iter()
        .find(|r| std::fs::canonicalize(r).is_ok_and(|c| c == claim))?;
    let src = agent_source::GitSource::open(std::path::Path::new(repo)).ok()?;
    src.lists_worktree(p).ok()?.then(|| repo.clone())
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
    ) -> Result<String> {
        let dir = self.cfg.agent_dir(name);
        goos::mkdir_all(&dir, 0o700).context("creating agent dir")?;
        let path = filepath::abs(&filepath::join(&[dir.as_str(), "instructions.md"]))?;
        let mut text = self.agent_instructions(name, spawned_by, backend_name);
        for section in [self.machine_section(), self.start_here_section(cwd)] {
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
            let path = s.write_instructions("a", "", backend, &cwd).unwrap();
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
            let path = s.write_instructions("a", "", backend, &cwd).unwrap();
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

    /// A worktree of a scoped repo reads as the repo; a directory whose .git
    /// file only claims the repo (or one of its worktrees) doesn't.
    #[test]
    fn test_dream_git_allowed_checks_a_linked_worktree_with_its_repo() {
        let git = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(args)
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?}: {out:?}");
        };
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let repo = base.join("app");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@e",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "one",
            ],
        );
        let wt = base.join("app-wt");
        git(
            &repo,
            &["worktree", "add", "-q", "-b", "wt", wt.to_str().unwrap()],
        );
        let repos = BTreeSet::from([repo.to_string_lossy().into_owned()]);
        let allowed = |dir: &std::path::Path| {
            dream_git_allowed(&format!("git -C {} log", dir.display()), &repos)
        };
        assert!(allowed(&repo));
        assert!(allowed(&wt), "a real linked worktree");
        // Forged: a .git file pointing at the repo's own .git, and one
        // pointing at the real worktree's entry, from somewhere else.
        for (name, target) in [
            ("fake-main", repo.join(".git")),
            ("fake-wt", repo.join(".git/worktrees/app-wt")),
        ] {
            let fake = base.join(name);
            std::fs::create_dir_all(&fake).unwrap();
            std::fs::write(fake.join(".git"), format!("gitdir: {}\n", target.display())).unwrap();
            assert!(!allowed(&fake), "{name}: a claim the repo doesn't list");
        }
        // A scoped repo named through a symlink: git wrote the worktree's
        // .git by the real path, and it is still that repo's.
        #[cfg(unix)]
        {
            let link = base.join("app-link");
            std::os::unix::fs::symlink(&repo, &link).unwrap();
            let linked = BTreeSet::from([link.to_string_lossy().into_owned()]);
            let cmd = format!("git -C {} log", wt.display());
            assert!(dream_git_allowed(&cmd, &linked), "scope through a symlink");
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
}
