//! Go `internal/service/resume.go`.

use anyhow::{Context, Result, bail};

use serde::{Deserialize, Serialize};

use agent_base::types::resumable_backend;
use agent_store::Agent;

use super::agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_UNKNOWN, AgentService, AgentStatus, SpawnInternal,
    SpawnOptions,
};
use super::ctx::Ctx;
use super::status::{
    STATE_KEY_EFFORT, STATE_KEY_END_REASON, STATE_KEY_LAUNCH_SPEC, STATE_KEY_MODEL,
    STATE_KEY_RESTART_ERROR, STATE_KEY_RESTART_GEN, STATE_KEY_RESTART_STATE, STATE_KEY_RESULT,
    STATE_KEY_ROLE, STATE_KEY_STATUS, STATE_KEY_TRANSCRIPT,
};

/// Persisted launch configuration stored under [`STATE_KEY_LAUNCH_SPEC`] so
/// `resume`, `revive`, and `restart` reproduce the agent's original launch
/// flags without requiring callers to repeat them (and without allowing remote
/// callers to escalate flags that were not originally authorized).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchSpec {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skip_permissions: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub trust_workspace: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub permission_mode: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub confined: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub role: String,
}

impl LaunchSpec {
    pub fn from_spawn_options(opts: &SpawnOptions) -> Self {
        Self {
            skip_permissions: opts.skip_permissions,
            trust_workspace: opts.trust_workspace,
            permission_mode: opts.permission_mode.clone(),
            allow_tools: opts.allow_tools.clone(),
            deny_tools: opts.deny_tools.clone(),
            confined: opts.confined,
            model: opts.model.clone(),
            effort: opts.effort.clone(),
            role: opts.role.clone(),
        }
    }

    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// ResumeOptions holds options for resuming an ended agent.
#[derive(Debug, Clone, Default)]
pub struct ResumeOptions {
    pub name: String,
    /// SessionID is the session the agent continues: its last one (Claude's
    /// session id, agy's conversation id).
    pub session_id: String,
    /// Cwd is the directory the session ran in, where the agent starts;
    /// "" for this process's working directory.
    pub cwd: String,
    /// Pass --dangerously-skip-permissions to Claude / Agy
    pub skip_permissions: bool,
    /// Confirm the CLI's workspace trust prompt on launch
    pub trust_workspace: bool,
}

/// Restart phases during which `RestartController` is actively stopping and
/// relaunching the agent's CLI (the transient window where incoming sends
/// should hold instead of failing with `session has ended`).
pub const RESTART_TRANSITION_PHASES: &[&str] = &["stopping", "restarting"];

/// Upper bound on how long a `_restart_state` transition phase is treated as
/// active without being refreshed, so an orphaned phase from a crashed bus
/// never holds sends forever.
const RESTART_HOLD_MAX_AGE: jiff::SignedDuration = jiff::SignedDuration::from_mins(5);

/// Reports whether `phase` is an active stop/relaunch transition phase.
pub(crate) fn is_restart_transition_phase(phase: &str) -> bool {
    RESTART_TRANSITION_PHASES.contains(&phase)
}

/// keptOnResume are the reserved state keys a resume keeps: the last turn's
/// reply, the transcript of the session it continues, and the model and
/// effort it was spawned on. The rest describe
/// the run that ended (its status, prompts, spawn id) and would only mislead.
pub(crate) const KEPT_ON_RESUME: &[&str] = &[
    STATE_KEY_RESULT,
    STATE_KEY_TRANSCRIPT,
    STATE_KEY_MODEL,
    STATE_KEY_EFFORT,
    STATE_KEY_ROLE,
    STATE_KEY_LAUNCH_SPEC,
    STATE_KEY_RESTART_GEN,
    super::STATE_KEY_TERM_LABEL,
];

impl AgentService {
    /// Resume relaunches an ended agent on its session, under its own record:
    /// the same name, backend and parent, so its helpers stay its helpers, its
    /// own state keys stay, and messages held for it are delivered. It starts
    /// in opts.cwd, where the session ran. Only an ended claude or agy agent
    /// can be resumed. A failed resume leaves it ended.
    pub fn resume(&self, ctx: &Ctx, opts: ResumeOptions) -> Result<Agent> {
        let agent = self.get_agent(&opts.name)?;
        let (info, _) = self.resolve_status(&agent.name)?;
        self.resume_refusal(&agent, &info.status, &opts.session_id)?;

        // A spawned CLI that quit leaves its terminal behind, running a bare shell.
        let ops = self.ops_for(&agent)?;
        if ops.session_exists(&agent.session_name).unwrap_or(false) {
            ops.kill_session(&agent.session_name)
                .with_context(|| format!("closing its old session {}", agent.session_name))?;
        }
        // Its run closes with the status it ended in, which its last report may
        // not say (no hook fires when the machine goes down).
        for (key, value) in [
            (STATE_KEY_STATUS, AGENT_STATUS_ENDED.to_string()),
            (STATE_KEY_END_REASON, info.end_reason.as_str().to_string()),
        ] {
            self.set_state(&agent.name, key, &value)
                .context("recording how its run ended")?;
        }

        let spec = self.parse_launch_spec(&agent.name)?;
        let model = {
            let m = self.state_value(&agent.name, STATE_KEY_MODEL);
            if m.is_empty() { spec.model.clone() } else { m }
        };
        let effort = {
            let e = self.state_value(&agent.name, STATE_KEY_EFFORT);
            if e.is_empty() { spec.effort.clone() } else { e }
        };
        let role = {
            let r = self.state_value(&agent.name, STATE_KEY_ROLE);
            if r.is_empty() { spec.role.clone() } else { r }
        };
        let resumed = self.spawn_internal(
            ctx,
            SpawnOptions {
                name: agent.name.clone(),
                backend: agent.backend.clone(),
                spawned_by: agent.spawned_by.clone(),
                model,
                effort,
                role,
                skip_permissions: opts.skip_permissions || spec.skip_permissions,
                trust_workspace: opts.trust_workspace || spec.trust_workspace,
                permission_mode: spec.permission_mode,
                allow_tools: spec.allow_tools,
                deny_tools: spec.deny_tools,
                confined: spec.confined,
                resume: opts.session_id.clone(),
                cwd: opts.cwd.clone(),
                ..Default::default()
            },
            SpawnInternal {
                replacing: Some(agent.clone()),
            },
        )?;
        // Messages held for it when it ended never went out: the deliverer types
        // them in once it sits at its prompt.
        if self.held_count(&agent.name) > 0 {
            let _ = self.start_deliverer(&agent.name);
        }
        Ok(resumed)
    }

    /// ResumeRefusal says why resume refuses agent, given its resolved status
    /// and the session it would continue; Ok when it can be resumed. It holds
    /// types.Resumable's rules, with a reason for each.
    pub fn resume_refusal(
        &self,
        agent: &Agent,
        status: &AgentStatus,
        session_id: &str,
    ) -> Result<()> {
        if !resumable_backend(&agent.backend) {
            bail!(
                "agent {} runs {}: resume continues claude and agy sessions",
                agent.name,
                agent.backend
            );
        }
        if session_id.is_empty() {
            bail!(
                "no session to resume agent {} on: its CLI never named one (agent logs {} --terminal shows what it did)",
                agent.name,
                agent.name
            );
        }
        if *status != AGENT_STATUS_ENDED {
            if *status == AGENT_STATUS_UNKNOWN
                && let Some(hint) = self
                    .ops_for(agent)
                    .ok()
                    .and_then(|ops| ops.env_dir_without_daemon())
            {
                bail!("{hint}");
            }
            bail!(
                "agent {} is {status}, not ended: only an ended agent can be resumed (agent status {} -v)",
                agent.name,
                agent.name
            );
        }
        Ok(())
    }

    /// LastSessionID is the session resume would continue the agent on, as far
    /// as its records say: the one its newest transcript names, else its
    /// _session_id. Empty when it has none.
    pub fn last_session_id(&self, name: &str) -> String {
        if let Some(last) = self.transcripts(name).last() {
            let id = agent_transcript::session_id_from_path(&last.path);
            if !id.is_empty() {
                return id;
            }
        }
        self.state_value(name, super::status::STATE_KEY_SESSION_ID)
    }

    /// Reads and validates the saved [`LaunchSpec`] for `name`, failing closed
    /// on malformed JSON so a corrupted spec never silently drops `confined` or
    /// tool restrictions on resume/revive/restart.
    pub fn parse_launch_spec(&self, name: &str) -> Result<LaunchSpec> {
        let raw = self.state_value(name, STATE_KEY_LAUNCH_SPEC);
        if raw.is_empty() {
            return Ok(LaunchSpec::default());
        }
        serde_json::from_str(&raw)
            .with_context(|| format!("malformed {STATE_KEY_LAUNCH_SPEC} for agent {name}"))
    }

    /// Reads the saved [`LaunchSpec`] for `name`, returning `LaunchSpec::default()`
    /// if unset or malformed (use [`Self::parse_launch_spec`] on relaunch paths).
    pub fn launch_spec(&self, name: &str) -> LaunchSpec {
        self.parse_launch_spec(name).unwrap_or_default()
    }

    /// Persists `spec` under [`STATE_KEY_LAUNCH_SPEC`] when non-default.
    pub fn save_launch_spec(&self, name: &str, spec: &LaunchSpec) -> Result<()> {
        if spec.is_default() {
            return Ok(());
        }
        let encoded = serde_json::to_string(spec).context("encoding launch spec")?;
        self.set_state(name, STATE_KEY_LAUNCH_SPEC, &encoded)
            .with_context(|| format!("storing {STATE_KEY_LAUNCH_SPEC}"))
    }

    /// Returns the monotonic restart generation for `name` (0 if never restarted).
    pub fn restart_gen(&self, name: &str) -> u64 {
        self.state_value(name, STATE_KEY_RESTART_GEN)
            .parse::<u64>()
            .unwrap_or(0)
    }

    /// Increments and persists `name`'s monotonic restart generation.
    pub fn bump_restart_gen(&self, name: &str) -> Result<u64> {
        let next = self.restart_gen(name).saturating_add(1);
        self.set_state(name, STATE_KEY_RESTART_GEN, &next.to_string())
            .with_context(|| format!("storing {STATE_KEY_RESTART_GEN}"))?;
        Ok(next)
    }

    /// Returns the recorded turn-boundary restart phase for `name` ("" when idle).
    pub fn restart_state(&self, name: &str) -> String {
        self.state_value(name, STATE_KEY_RESTART_STATE)
    }

    /// Reports whether `name` is currently inside an active `stopping` or
    /// `restarting` transition recorded recently (within [`RESTART_HOLD_MAX_AGE`]).
    pub fn is_restarting(&self, name: &str) -> bool {
        let Ok(Some(entry)) = self.storage.get_state(name, STATE_KEY_RESTART_STATE) else {
            return false;
        };
        if !is_restart_transition_phase(&entry.value) {
            return false;
        }
        let age = agent_store::Time::now()
            .timestamp()
            .duration_since(entry.updated_at.timestamp());
        age <= RESTART_HOLD_MAX_AGE
    }

    /// Updates `name`'s restart phase state key.
    pub fn set_restart_state(&self, name: &str, state: &str) -> Result<()> {
        self.set_state(name, STATE_KEY_RESTART_STATE, state)
            .with_context(|| format!("storing {STATE_KEY_RESTART_STATE}"))
    }

    /// Returns the recorded error or interruption detail for `name`'s last
    /// failed/interrupted restart ("" when none).
    pub fn restart_error(&self, name: &str) -> String {
        self.state_value(name, STATE_KEY_RESTART_ERROR)
    }

    /// Updates `name`'s restart error state key, clearing it when `err` is empty.
    pub fn set_restart_error(&self, name: &str, err: &str) -> Result<()> {
        if err.is_empty() {
            self.storage
                .delete_state_key(name, STATE_KEY_RESTART_ERROR)
                .with_context(|| format!("clearing {STATE_KEY_RESTART_ERROR}"))
        } else {
            self.set_state(name, STATE_KEY_RESTART_ERROR, err)
                .with_context(|| format!("storing {STATE_KEY_RESTART_ERROR}"))
        }
    }

    /// clearRunState deletes the reserved state keys that describe the agent's
    /// ended run, except KEPT_ON_RESUME (and an active, unexpired
    /// `_restart_state` transition phase so concurrent sends keep holding
    /// through `resume()`).
    pub(crate) fn clear_run_state(&self, name: &str) -> Result<()> {
        let keep_restart_state = self.is_restarting(name);
        let entries = self.storage.list_state(name).context("reading its state")?;
        let del: Vec<String> = entries
            .into_iter()
            .filter(|e| {
                e.key.starts_with('_')
                    && !KEPT_ON_RESUME.contains(&e.key.as_str())
                    && !(e.key == STATE_KEY_RESTART_STATE && keep_restart_state)
            })
            .map(|e| e.key)
            .collect();
        if del.is_empty() {
            return Ok(());
        }
        self.storage
            .update_states(&[], name, &del)
            .context("clearing its ended run's status")?;
        Ok(())
    }
}
