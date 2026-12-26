//! Go `internal/service/agent_service.go`: the service, spawn, send, capture
//! and cleanup.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};

use agent_backend::{Backend, Provider, ProviderConfig, Registry, TrustPrompter};
use agent_base::config::{self, Config};
use agent_base::gostd::{filepath, os as goos, strconv};
use agent_base::util;
use agent_store::{Agent, Store, Time};
use agent_termd::Ops;

use super::ctx::{Ctx, CtxExt};
use super::dialog::{dialog_from_detail, dialog_send_err};
use super::events::EventPublisher;
use super::handover::HandoverError;
use super::held::{SendOptions, SendResult};
use super::model::{
    check_model_names_no_effort, effort_refusal, model_refusal, validate_effort, validate_model,
};
use super::remove_all;
use super::slash::is_slash_command;
use super::status::{
    AgentStaleness, STATE_KEY_CLI_VERSION, STATE_KEY_EFFORT, STATE_KEY_MODEL,
    STATE_KEY_PRACTICE_SHA, STATE_KEY_PRACTICE_VER, STATE_KEY_ROLE, STATE_KEY_SENT_AT,
    STATE_KEY_SESSION_ID, STATE_KEY_SPAWN_ID,
};
use super::submit::{STARTUP_POLL, SUBMIT_POLL, SUBMIT_QUIET, UnsubmittedError};
use super::trust::{same_folder, trust_backend_name};

/// AgentStatus represents the current state of an agent. Like the Go string
/// type, it holds any text (a stored or remote status may be one this build
/// doesn't know); the known ones are the `AGENT_STATUS_*` constants, and the
/// default is "".
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(transparent)]
pub struct AgentStatus(pub Cow<'static, str>);

impl AgentStatus {
    pub const fn from_static(s: &'static str) -> Self {
        AgentStatus(Cow::Borrowed(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for AgentStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for AgentStatus {
    fn from(s: String) -> Self {
        AgentStatus(Cow::Owned(s))
    }
}

impl From<&str> for AgentStatus {
    fn from(s: &str) -> Self {
        AgentStatus(Cow::Owned(s.to_string()))
    }
}

impl PartialEq<str> for AgentStatus {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for AgentStatus {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

pub const AGENT_STATUS_IDLE: AgentStatus = AgentStatus::from_static("idle");
pub const AGENT_STATUS_PROCESSING: AgentStatus = AgentStatus::from_static("processing");
/// blocked on a human, e.g. a permission prompt
pub const AGENT_STATUS_WAITING: AgentStatus = AgentStatus::from_static("waiting");
pub const AGENT_STATUS_ERROR: AgentStatus = AgentStatus::from_static("error");
pub const AGENT_STATUS_ENDED: AgentStatus = AgentStatus::from_static("ended");
pub const AGENT_STATUS_UNKNOWN: AgentStatus = AgentStatus::from_static("unknown");

/// CleanupError represents errors that occurred during cleanup.
/// Cleanup continues through errors to maximize resource cleanup.
#[derive(Debug, Default)]
pub struct CleanupError {
    pub errors: Vec<anyhow::Error>,
}

impl std::fmt::Display for CleanupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.errors.is_empty() {
            return f.write_str("cleanup completed with no errors");
        }
        let msgs: Vec<String> = self.errors.iter().map(|e| format!("{e:#}")).collect();
        write!(f, "cleanup errors: {}", msgs.join("; "))
    }
}

impl std::error::Error for CleanupError {}

impl CleanupError {
    pub fn add(&mut self, err: anyhow::Error) {
        self.errors.push(err);
    }

    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
}

/// The function that starts a deliverer for an agent (see
/// [`AgentService::set_deliverer_starter`]).
pub type DelivererStarter = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

/// AgentService handles agent lifecycle operations.
pub struct AgentService {
    pub(crate) cfg: Config,
    /// Live-reloaded config overlay updated by `agent bus run`'s config file
    /// watcher. `None` falls back to `self.cfg`, keeping startup-fixed fields
    /// and existing `config_mut()` tests untouched.
    pub(crate) live_cfg: Arc<std::sync::RwLock<Option<Config>>>,
    /// The ops this host's running bus serves to linked hosts (`--remote-ops`),
    /// set by `agent bus run`; unset elsewhere.
    pub(crate) remote_ops: std::sync::OnceLock<Vec<String>>,
    pub(crate) storage: Arc<Store>,
    pub(crate) tmux: Arc<dyn Ops>,
    /// Cached per-namespace `g3d-termd` clients for agents recorded in a
    /// non-default `--termd-ns` namespace. Resolved exclusively through
    /// [`AgentService::ops_for_ns`] / [`AgentService::ops_for`].
    pub(crate) ns_ops: Mutex<HashMap<String, Arc<dyn Ops>>>,
    pub(crate) backends: Arc<Registry>,
    /// None: no bus
    pub(crate) events: Option<Arc<dyn EventPublisher>>,
    /// deliverer, if set, replaces how a deliverer process is started
    /// (start_deliverer).
    pub(crate) deliverer: Option<DelivererStarter>,
    /// Running binary's build id, stamped onto command-log rows written by the
    /// service (e.g. `input open`/`close`).
    pub(crate) build_id: String,
    /// Optional home directory override for tests verifying harness materialization.
    pub(crate) home_override: Option<std::path::PathBuf>,
    /// Polling attempts and interval for [`AgentService::confirm_trust`] (overridable in tests).
    pub(crate) trust_prompt_attempts: usize,
    pub(crate) trust_prompt_poll: Duration,
    /// Polling interval, quiet settling window, and optional iteration cap for
    /// [`AgentService::type_text_as`] (`SubmitChecker`, overridable for zero-sleep tests).
    pub(crate) submit_poll: Duration,
    pub(crate) submit_quiet: Duration,
    pub(crate) submit_max_polls: Option<usize>,
}

/// SpawnOptions holds options for spawning an agent.
#[derive(Debug, Clone, Default)]
pub struct SpawnOptions {
    pub name: String,
    pub backend: String,
    /// Path to task file (read from filesystem)
    pub task_file: String,
    /// Task content directly (from DB task repository)
    pub task_content: String,
    /// Pass --dangerously-skip-permissions to Claude / Agy
    pub skip_permissions: bool,
    /// Confirm the CLI's workspace trust prompt on launch
    pub trust_workspace: bool,
    /// agent that requested the spawn ("" for a user); name@host from another host
    pub spawned_by: String,
    /// Model is the model the CLI runs on (its --model), "" for its
    /// default; backends that take one only (backend.ModelChooser).
    pub model: String,
    /// True when `model` came from `<data dir>/config.json` (`spawn.models.<backend>`),
    /// so conflict errors with an explicit `--effort` name the config key.
    pub model_from_config: bool,
    /// Effort is the reasoning effort the CLI runs at (its --effort, one of
    /// agent_roster::EFFORTS), "" for its default; backends that take one
    /// only (backend.EffortChooser).
    pub effort: String,
    /// Cwd is the absolute directory the agent starts in; "" for this
    /// process's working directory.
    pub cwd: String,
    /// Resume is the session the agent continues (Claude's session id, agy's
    /// conversation id) instead of starting a new one; claude and agy only.
    pub resume: String,
    /// Tool rules beyond the pre-allowed agent commands, for backends that
    /// take them (backend.CommandAllower's allow_tools): run without a prompt
    /// (Claude's "Read(//dir/**)"), and refused ("Edit"). A dream's agent is
    /// spawned with them; resume doesn't carry them.
    pub allow_tools: Vec<String>,
    pub deny_tools: Vec<String>,
    /// Claude's --permission-mode, "" for the person's default. A dream's
    /// agent runs "dontAsk", so what its rules and the hook don't allow is
    /// refused rather than judged by the person's auto mode.
    pub permission_mode: String,
    /// Explicit agent subcommands to pre-allow at launch (for confined
    /// dream/act agents via `DREAM_READ_COMMANDS`); normal agents pass `None`
    /// and add no launch-time `--allowedTools` rules.
    pub agent_commands: Option<Vec<&'static str>>,
    /// A confined role (a dream's agent): an agy agent's hooks decide every
    /// tool call and fail closed (confine.rs).
    pub confined: bool,
    /// State keys written once its record exists and before its CLI starts,
    /// so its first hook already sees them (a dream's read roots: its first
    /// call reads the brief).
    pub state: Vec<(String, String)>,
    /// Extra "Assigned work" markdown section for `instructions.md`, where it
    /// goes right after the agent's identity (built by `spawn` from the task
    /// store).
    pub assigned_work: String,
    /// Optional practice role overlay (`roles/<name>.md`) injected at spawn
    /// and preserved across resume.
    pub role: String,
}

/// Unexported spawn fields set only by resume: kept apart so SpawnOptions can
/// be built with `..Default::default()` outside this crate.
#[derive(Debug, Clone, Default)]
pub(crate) struct SpawnInternal {
    /// replacing is the ended agent's record a resume (AgentService::resume)
    /// takes over, None for a new agent.
    pub(crate) replacing: Option<Agent>,
}

/// Reports whether name can be used as an agent name (delegates to the single
/// canonical ASCII check in `agent_wire::is_valid_name`).
pub fn validate_agent_name(name: &str) -> Result<()> {
    if !agent_wire::is_valid_name(name) {
        bail!(
            "invalid agent name {}: use letters, digits, '-' and '_', starting with a letter or digit",
            strconv::quote(name)
        );
    }
    Ok(())
}

/// Reports whether name can be used for a new agent (spawn, adopt):
/// delegates to the canonical check in `agent_wire::validate_new_agent_name`.
pub fn validate_new_agent_name(name: &str) -> Result<()> {
    agent_wire::validate_new_agent_name(name).map_err(|e| anyhow!("{e}"))
}

/// hookedWait bounds how long a new agent's first message waits for its
/// hook to report the session.
const HOOKED_WAIT: Duration = Duration::from_secs(15);

/// cleanupExitGrace is how long cleanup lets an idle agent exit on its own.
const CLEANUP_EXIT_GRACE: Duration = Duration::from_millis(1500);

// How long spawn looks for a workspace trust prompt with --trust-workspace.
const TRUST_PROMPT_ATTEMPTS: usize = 8;
const TRUST_PROMPT_POLL: Duration = Duration::from_millis(500);
// After answering one, how long spawn watches for another trust prompt about
// the same folder under another name, and how many it answers in all.
const TRUST_PROMPT_FOLLOW_UP_POLLS: usize = 3;
const TRUST_PROMPT_MAX_ANSWERS: usize = 3;
// How many polls an answered prompt's frame may stay unchanged before it is
// taken for a prompt still (or again) asking.
const TRUST_PROMPT_STALE_POLLS: usize = 2;

/// maxOneLine bounds one_line's result.
const MAX_ONE_LINE: usize = 120;

/// Shortens a status detail to one line, for messages that quote it.
pub fn one_line(s: &str) -> String {
    let runes: Vec<char> = s
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .collect();
    if runes.len() > MAX_ONE_LINE {
        let mut out: String = runes[..MAX_ONE_LINE - 1].iter().collect();
        out.push('…');
        return out;
    }
    runes.into_iter().collect()
}

impl AgentService {
    /// Creates a new agent service. `build_id` is recorded on command-log rows
    /// written by the service (e.g. `input open` / `input close`).
    pub fn new(
        cfg: Config,
        store: Arc<Store>,
        mux_client: Arc<dyn Ops>,
        backends: Arc<Registry>,
        build_id: impl Into<String>,
    ) -> AgentService {
        AgentService {
            cfg,
            live_cfg: Arc::new(std::sync::RwLock::new(None)),
            remote_ops: std::sync::OnceLock::new(),
            storage: store,
            tmux: mux_client,
            ns_ops: Mutex::new(HashMap::new()),
            backends,
            events: None,
            deliverer: None,
            build_id: build_id.into(),
            home_override: None,
            trust_prompt_attempts: TRUST_PROMPT_ATTEMPTS,
            trust_prompt_poll: TRUST_PROMPT_POLL,
            submit_poll: SUBMIT_POLL,
            submit_quiet: SUBMIT_QUIET,
            submit_max_polls: None,
        }
    }

    /// Overrides the home directory used when checking harness materialization
    /// on disk or defaulting RPC spawn cwd (intended for isolated tests).
    pub fn set_home_override(&mut self, home: std::path::PathBuf) {
        self.home_override = Some(home);
    }

    /// Overrides [`AgentService::confirm_trust`] polling attempts and interval
    /// (intended for fast isolated tests).
    #[doc(hidden)]
    pub fn set_trust_prompt_timing(&mut self, attempts: usize, poll: Duration) {
        self.trust_prompt_attempts = attempts;
        self.trust_prompt_poll = poll;
    }

    /// Overrides [`AgentService::type_text_as`] submit-check polling, settling
    /// quiet window, and optional per-wait poll iteration cap (intended for
    /// deterministic zero-sleep tests).
    #[doc(hidden)]
    pub fn set_submit_timing(&mut self, poll: Duration, quiet: Duration, max_polls: Option<usize>) {
        self.submit_poll = poll;
        self.submit_quiet = quiet;
        self.submit_max_polls = max_polls;
    }

    pub(crate) fn effective_home(&self) -> std::path::PathBuf {
        if let Some(ref h) = self.home_override {
            return h.clone();
        }
        std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .unwrap_or_default()
    }

    pub(crate) fn user_home_dir_or_override(&self) -> Result<String> {
        if let Some(ref h) = self.home_override {
            return Ok(h.to_string_lossy().into_owned());
        }
        goos::user_home_dir()
    }

    pub(crate) fn load_active_practice(&self) -> Option<agent_practice::snapshot::ActivePractice> {
        let dir = self.data_dir();
        if dir.is_empty() {
            return None;
        }
        agent_practice::snapshot::load_active(&dir).ok().flatten()
    }

    /// The running binary's build id, or `""` when empty.
    pub fn build_id(&self) -> &str {
        &self.build_id
    }

    /// The service's config.
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// The service's config, to change (the Go service holds a pointer its
    /// callers can change).
    pub fn config_mut(&mut self) -> &mut Config {
        &mut self.cfg
    }

    /// The live-reloaded config for fields that take effect without restarting
    /// the bus (falls back to startup [`Self::config`] when no reload has run).
    /// Records the ops the running bus serves to linked hosts, which
    /// [`Self::serves_remote_op`] then answers from instead of saved settings.
    pub fn set_remote_ops(&self, ops: Vec<String>) {
        let _ = self.remote_ops.set(ops);
    }

    pub fn live_config(&self) -> Config {
        if let Some(cfg) = self
            .live_cfg
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            return cfg.clone();
        }
        self.cfg.clone()
    }

    /// Applies live-reloadable settings from `next` on top of the startup
    /// config and returns the list of restart-required keys that differed from
    /// startup.
    pub fn update_live_config(&self, next: Config) -> Vec<&'static str> {
        let (merged, restart_required) = self.cfg.merge_live_reload(next);
        *self.live_cfg.write().unwrap_or_else(|e| e.into_inner()) = Some(merged);
        restart_required
    }

    /// The store the service records in.
    pub fn storage(&self) -> &Arc<Store> {
        &self.storage
    }

    /// The terminal multiplexer the service drives for its configured default
    /// namespace. Per-agent operations must go through [`Self::ops_for`] /
    /// [`Self::ops_for_ns`].
    pub fn tmux(&self) -> &Arc<dyn Ops> {
        &self.tmux
    }

    /// Effective termd namespace for `agent`: its recorded `agent.namespace`
    /// when non-empty, else [`agent_base::config::DEFAULT_TERMD_NAMESPACE`]
    /// (`"agents"`) so legacy rows with an empty column never resolve to a
    /// caller's `--termd-ns` / `RMUXAI_TERMD_NS` override.
    pub fn agent_namespace_for<'a>(&self, agent: &'a Agent) -> &'a str {
        if !agent.namespace.is_empty() {
            &agent.namespace
        } else {
            agent_base::config::DEFAULT_TERMD_NAMESPACE
        }
    }

    /// Single resolver returning the `Ops` client for `ns`. Empty `ns` means
    /// [`agent_base::config::DEFAULT_TERMD_NAMESPACE`] (`"agents"`). When the
    /// resolved namespace matches [`Self::agent_namespace`] it returns the
    /// service's primary client (preserving mock `Ops` in unit tests); any
    /// other namespace lazily builds and caches a `g3d-termd` client for `ns`
    /// (validating via `agent_termd::Client::new`, which refuses `"default"`).
    pub fn ops_for_ns(&self, ns: &str) -> Result<Arc<dyn Ops>> {
        let eff = if ns.is_empty() {
            agent_base::config::DEFAULT_TERMD_NAMESPACE
        } else {
            ns
        };
        if eff == self.agent_namespace() {
            return Ok(Arc::clone(&self.tmux));
        }
        let mut cache = self.ns_ops.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ops) = cache.get(eff) {
            return Ok(Arc::clone(ops));
        }
        let client = agent_termd::Client::new(agent_termd::Options {
            namespace: eff.to_string(),
            daemon_bin: self.cfg.termd_binary.clone(),
            attach_bin: self.cfg.g3d_binary.clone(),
            ..Default::default()
        })?;
        let ops: Arc<dyn Ops> = Arc::new(client);
        cache.insert(eff.to_string(), Arc::clone(&ops));
        Ok(ops)
    }

    /// Single resolver returning the `Ops` client for `agent`'s recorded termd
    /// namespace (defaulting to `"agents"` for legacy records).
    pub fn ops_for(&self, agent: &Agent) -> Result<Arc<dyn Ops>> {
        self.ops_for_ns(self.agent_namespace_for(agent))
    }

    /// Like [`Self::ops_for`], tagging input writes with `client`.
    pub fn ops_for_as(&self, agent: &Agent, client: &str) -> Result<Arc<dyn Ops>> {
        let ops = self.ops_for(agent)?;
        Ok(agent_termd::ops_as(&ops, client))
    }

    /// Reports whether `ns` is served when `--non-agent-namespaces` is off:
    ///
    /// 1. Empty `ns` resolves to [`agent_base::config::DEFAULT_TERMD_NAMESPACE`]
    ///    (`"agents"`).
    /// 2. [`agent_base::config::validate_termd_namespace`] must pass (so
    ///    `"default"` is always refused, even if configured as
    ///    the primary namespace).
    /// 3. The host's own configured [`Self::agent_namespace`] is always allowed
    ///    with no stored-agent requirement; any other validated namespace is
    ///    allowed iff at least one stored agent currently lives in it.
    ///
    /// Fails closed (`false`) if the store cannot be read.
    pub fn is_allowed_agent_namespace(&self, ns: &str) -> bool {
        let eff = if ns.is_empty() {
            agent_base::config::DEFAULT_TERMD_NAMESPACE
        } else {
            ns
        };
        if agent_base::config::validate_termd_namespace(eff).is_err() {
            return false;
        }
        if eff == self.agent_namespace() {
            return true;
        }
        self.storage
            .list_agents()
            .ok()
            .is_some_and(|agents| agents.iter().any(|a| self.agent_namespace_for(a) == eff))
    }

    /// Distinct validated agent namespaces currently in use:
    /// [`Self::agent_namespace`] (when valid) plus every validated namespace of
    /// a stored agent (including `"agents"` when any legacy row has an empty
    /// namespace).
    pub fn active_agent_namespaces(&self) -> Vec<String> {
        let mut out = Vec::new();
        let primary = self.agent_namespace();
        if agent_base::config::validate_termd_namespace(primary).is_ok() {
            out.push(primary.to_string());
        }
        if let Ok(agents) = self.storage.list_agents() {
            for a in &agents {
                let ns = self.agent_namespace_for(a);
                if agent_base::config::validate_termd_namespace(ns).is_ok()
                    && !out.iter().any(|n| n == ns)
                {
                    out.push(ns.to_string());
                }
            }
        }
        out
    }

    /// Collects `pane_pid -> session_name` across the service's configured
    /// namespace plus every distinct resolved namespace among managed agents
    /// (including `"agents"` for legacy rows with an empty namespace).
    pub(crate) fn pane_pids_for_agents(&self) -> Result<HashMap<i32, String>> {
        let mut panes = self.tmux.pane_pids()?;
        if let Ok(agents) = self.storage.list_agents() {
            let mut seen = std::collections::HashSet::new();
            seen.insert(self.agent_namespace().to_string());
            for a in &agents {
                let ns = self.agent_namespace_for(a);
                if seen.insert(ns.to_string())
                    && let Ok(ops) = self.ops_for_ns(ns)
                    && let Ok(extra) = ops.pane_pids()
                {
                    panes.extend(extra);
                }
            }
        }
        Ok(panes)
    }

    /// The backends the service knows.
    pub fn backends(&self) -> &Arc<Registry> {
        &self.backends
    }

    /// Spawn creates and starts a new agent.
    pub fn spawn(&self, ctx: &Ctx, opts: SpawnOptions) -> Result<Agent> {
        self.spawn_internal(ctx, opts, SpawnInternal::default())
    }

    /// spawn, with the Go SpawnOptions' unexported fields.
    pub(crate) fn spawn_internal(
        &self,
        ctx: &Ctx,
        opts: SpawnOptions,
        internal: SpawnInternal,
    ) -> Result<Agent> {
        if let Some(err) = ctx.err() {
            return Err(anyhow!(err));
        }
        validate_new_agent_name(&opts.name)?;
        if !opts.resume.is_empty() && opts.backend != "claude" && opts.backend != "agy" {
            bail!(
                "--resume continues a claude or agy session; backend {} can't resume one",
                opts.backend
            );
        }
        if !opts.cwd.is_empty() {
            check_cwd(&opts.cwd)?;
        }
        if !opts.model.is_empty() {
            validate_model(&opts.model)?;
        }
        if !opts.effort.is_empty() {
            validate_effort(&opts.effort)?;
        }

        // Resolve the active practice snapshot AND on-disk applied state ONCE
        // for this spawn so env vars, `_practice_ver`, role validation, and
        // `instructions.md` always agree even if publish/apply runs concurrently.
        let resolved_practice = self.resolve_practice_for_backend(&opts.backend);
        if !opts.role.is_empty() {
            match resolved_practice.as_ref() {
                None => {
                    bail!(
                        "cannot use --role {:?}: no active practice snapshot (publish a store first)",
                        opts.role
                    );
                }
                Some(resolved) => {
                    let active = &resolved.active;
                    if agent_practice::render::render_role(&active.store, &opts.role).is_none() {
                        let available: Vec<&str> =
                            active.store.roles.iter().map(|r| r.name.as_str()).collect();
                        if available.is_empty() {
                            bail!(
                                "unknown practice role {:?}: active store {} defines no roles",
                                opts.role,
                                active.meta.store_id
                            );
                        }
                        bail!(
                            "unknown practice role {:?} (available: {})",
                            opts.role,
                            available.join(", ")
                        );
                    }
                }
            }
        }

        // A fresh provider, configured for this agent. Custom JSON backends
        // (--backend-config) have no factory, and spawn from their Backend.
        let mut cwd = opts.cwd.clone();
        if cwd.is_empty() {
            cwd = goos::getwd().unwrap_or_default();
        }
        let provider = match self.backends.create_provider(
            &opts.backend,
            ProviderConfig {
                skip_permissions: opts.skip_permissions,
                trust_workspace: opts.trust_workspace,
                permission_mode: opts.permission_mode.clone(),
                confined: opts.confined,
                agent_dir: self.cfg.agent_dir(&opts.name),
                cwd,
                resume: opts.resume.clone(),
            },
        ) {
            Ok(p) => p,
            Err(_) => {
                let be = self.backends.get(&opts.backend)?;
                if !opts.model.is_empty() {
                    return Err(model_refusal(&opts.backend));
                }
                if !opts.effort.is_empty() {
                    return Err(effort_refusal(&opts.backend));
                }
                return self.spawn_with_backend(
                    ctx,
                    &opts,
                    be.as_ref(),
                    resolved_practice.as_ref(),
                );
            }
        };
        if !opts.model.is_empty() && provider.as_model_chooser().is_none() {
            return Err(model_refusal(&opts.backend));
        }
        if !opts.effort.is_empty() && provider.as_effort_chooser().is_none() {
            return Err(effort_refusal(&opts.backend));
        }
        if let Some(ec) = provider.as_effort_chooser()
            && !opts.model.is_empty()
            && !opts.effort.is_empty()
            && ec.model_at_effort(&opts.model, &opts.effort).is_some()
        {
            check_model_names_no_effort(
                &opts.backend,
                &opts.model,
                &opts.effort,
                opts.model_from_config,
            )?;
        }
        self.spawn_with_provider(
            ctx,
            &opts,
            &internal,
            provider.as_ref(),
            resolved_practice.as_ref(),
        )
    }

    /// spawnWithProvider spawns an agent on a built-in backend.
    fn spawn_with_provider(
        &self,
        ctx: &Ctx,
        opts: &SpawnOptions,
        internal: &SpawnInternal,
        provider: &dyn Provider,
        resolved_practice: Option<&super::instructions::ResolvedPractice>,
    ) -> Result<Agent> {
        let eff_practice_ver = resolved_practice.map(|r| r.effective_ver);
        let target_ns = internal
            .replacing
            .as_ref()
            .map(|r| self.agent_namespace_for(r))
            .unwrap_or_else(|| self.agent_namespace())
            .to_string();
        let ops = self.ops_for_ns(&target_ns)?;
        let session_name = if internal.replacing.is_some() {
            self.create_session_in_ns(&ops, &target_ns, &opts.name, &opts.cwd, eff_practice_ver)?
        } else {
            self.new_session_in_ns(&ops, &target_ns, &opts.name, &opts.cwd, eff_practice_ver)?
        };

        // Create the agent record before launching: backend hooks report status
        // against it as soon as the CLI starts.
        let agent = match self.store_agent(opts, internal, &session_name) {
            Ok(a) => a,
            Err(e) => {
                // The session was made for this spawn; it goes with it (a ctx
                // canceled mid-spawn, say, fails here as well as later).
                let _ = ops.kill_session(&session_name);
                return Err(e);
            }
        };
        let abort = |err: anyhow::Error| -> Result<Agent> {
            let _ = ops.kill_session(&session_name);
            if internal.replacing.is_none() {
                // Even when ctx is why it failed (a bus stopping mid-spawn
                // cancels its requests), the record must go with the session.
                if self.storage.delete_agent(&opts.name).is_ok() {
                    self.publish_agent_change_reason(
                        &opts.name,
                        &target_ns,
                        &session_name,
                        agent_bus::AGENT_CHANGE_REMOVED,
                        agent_bus::AGENT_CHANGE_REASON_FAILED_SPAWN,
                    );
                }
                let _ = remove_all(&self.cfg.agent_dir(&opts.name));
            } // a failed resume leaves the agent ended, to resume or clean up
            Err(err)
        };

        let init_msg = init_message(opts, |f| provider.init_message(f));
        let (launch_cmd, prompt_in_launch) =
            match self.launch_command(opts, provider, &init_msg, resolved_practice) {
                Ok(v) => v,
                Err(e) => return abort(e),
            };
        if !launch_cmd.is_empty() {
            let run_cmd = match self.write_launch_script(&opts.name, &launch_cmd) {
                Ok(v) => v,
                Err(e) => return abort(e),
            };
            if prompt_in_launch {
                self.mark_sent(&opts.name);
            }
            if let Err(e) = send_line_ops(ops.as_ref(), &session_name, &run_cmd) {
                return abort(e.context("launching backend"));
            }
            if let Err(e) = self.wait_for_startup(ctx) {
                return abort(e);
            }

            // Confirm the workspace trust prompt only when opted in via --trust-workspace
            // (trusting a repo also enables its own hooks and settings).
            if let Some(tp) = provider.as_trust_prompter()
                && opts.trust_workspace
            {
                if let Err(e) = self.confirm_trust(ctx, &ops, &session_name, &agent.cwd, tp) {
                    return abort(e);
                }
                if let Err(e) = self.wait_for_startup(ctx) {
                    return abort(e);
                }
            }
        }

        // Send initial message if it was not already passed on the launch command line
        if !prompt_in_launch && !init_msg.is_empty() {
            self.mark_sent(&opts.name);
            // At a trust prompt or another dialog, the message would be lost
            // (Claude's ignore a paste) or its Enter answer it: hold it.
            let held = match self.hold_first_message(ctx, opts, &agent, &init_msg) {
                Ok(h) => h,
                Err(e) => return abort(e),
            };
            if !held && let Err(e) = self.type_first_message(ctx, &agent, &init_msg) {
                return abort(e.context("sending init message"));
            }
        }

        Ok(agent)
    }

    /// typeFirstMessage types a new agent's first message. One its CLI would take
    /// as a paste goes as a short line with its text handed over by hook, as
    /// send types it (see handover.rs), once the hook has reported the session.
    /// A handover the hook missed leaves the agent with the short line: spawn
    /// goes on, and says so on stderr.
    fn type_first_message(&self, ctx: &Ctx, agent: &Agent, msg: &str) -> Result<()> {
        let paste = match self.provider(agent) {
            Ok(p) => p
                .as_prompt_handover()
                .is_some_and(|ph| ph.typed_as_paste(msg)),
            Err(_) => false,
        };
        if !paste {
            return self.paste_line(agent, msg);
        }
        if !self.await_hooked(ctx, agent) {
            return self.paste_line(agent, msg);
        }
        // Typed by spawn, never stored as a message of its own.
        match self.type_handover(ctx, agent, msg, 0, true) {
            Ok(_) => Ok(()),
            Err(err)
                if err.downcast_ref::<HandoverError>().is_some()
                    || err.downcast_ref::<UnsubmittedError>().is_some() =>
            {
                eprintln!("{}'s first message: {err:#}", agent.name);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// awaitHooked waits until the agent's hook has reported its session
    /// (holds_messages), up to HOOKED_WAIT.
    fn await_hooked(&self, ctx: &Ctx, agent: &Agent) -> bool {
        let deadline = Instant::now() + HOOKED_WAIT;
        while !self.holds_messages(agent) {
            if Instant::now() > deadline || ctx.sleep(STARTUP_POLL).is_err() {
                return false;
            }
        }
        true
    }

    /// Returns the base data directory holding `rmuxai.db` and `practice/`,
    /// or `""` if `database_path` is unset.
    pub fn data_dir(&self) -> String {
        if self.cfg.database_path.is_empty() {
            String::new()
        } else {
            filepath::dir(&self.cfg.database_path)
        }
    }

    /// Computes practice and CLI version staleness for `agent` from the single
    /// authority (active host snapshot + installed harness binary).
    pub fn agent_staleness(&self, agent: &Agent, is_ended: bool) -> AgentStaleness {
        let dir = self.data_dir();
        let active_meta = if dir.is_empty() {
            None
        } else {
            agent_practice::snapshot::load_active_meta(&dir)
        };
        let active_practice_ver = active_meta.as_ref().map_or(0, |m| m.practice_ver);
        let practice_ver = self
            .state_value(&agent.name, STATE_KEY_PRACTICE_VER)
            .parse::<u64>()
            .unwrap_or(0);
        let practice_stale = !is_ended
            && agent.backend != "shell"
            && active_practice_ver > 0
            && practice_ver != active_practice_ver;

        let (cli_version, installed_cli_version, cli_stale) = if active_practice_ver > 0 {
            let recorded = self.state_value(&agent.name, STATE_KEY_CLI_VERSION);
            let installed = if dir.is_empty() {
                String::new()
            } else {
                agent_practice::cli_ver::installed_version(&agent.backend, &dir).unwrap_or_default()
            };
            let stale =
                !is_ended && !recorded.is_empty() && !installed.is_empty() && recorded != installed;
            (recorded, installed, stale)
        } else {
            (String::new(), String::new(), false)
        };

        AgentStaleness {
            practice_ver,
            active_practice_ver,
            practice_stale,
            cli_version,
            installed_cli_version,
            cli_stale,
        }
    }

    fn record_launch_practice_and_cli(
        &self,
        name: &str,
        backend: &str,
        role: &str,
        resolved_practice: Option<&super::instructions::ResolvedPractice>,
    ) -> Result<()> {
        let dir = self.data_dir();
        if !dir.is_empty()
            && let Some(resolved) = resolved_practice
        {
            self.set_state(
                name,
                STATE_KEY_PRACTICE_VER,
                &resolved.effective_ver.to_string(),
            )
            .with_context(|| format!("storing {STATE_KEY_PRACTICE_VER}"))?;
            self.set_state(name, STATE_KEY_PRACTICE_SHA, &resolved.effective_sha)
                .with_context(|| format!("storing {STATE_KEY_PRACTICE_SHA}"))?;
            if let Some(ver) = agent_practice::cli_ver::installed_version(backend, &dir) {
                self.set_state(name, STATE_KEY_CLI_VERSION, &ver)
                    .with_context(|| format!("storing {STATE_KEY_CLI_VERSION}"))?;
            }
        }
        if !role.is_empty() {
            self.set_state(name, STATE_KEY_ROLE, role)
                .with_context(|| format!("storing {STATE_KEY_ROLE}"))?;
        }
        Ok(())
    }

    /// spawnWithBackend spawns an agent on a custom JSON backend. Supports
    /// standing practice instructions when the backend declares `instructions_flag`.
    fn spawn_with_backend(
        &self,
        ctx: &Ctx,
        opts: &SpawnOptions,
        be: &dyn Backend,
        resolved_practice: Option<&super::instructions::ResolvedPractice>,
    ) -> Result<Agent> {
        let eff_practice_ver = resolved_practice.map(|r| r.effective_ver);
        let target_ns = self.agent_namespace().to_string();
        let ops = self.ops_for_ns(&target_ns)?;
        let session_name =
            self.new_session_in_ns(&ops, &target_ns, &opts.name, &opts.cwd, eff_practice_ver)?;
        let abort = |err: anyhow::Error| -> Result<Agent> {
            let _ = ops.kill_session(&session_name);
            Err(err)
        };

        let mut launch_cmd = be.launch_command();
        if be.instructions_command(&launch_cmd, "probe").is_some() {
            let path = match self.write_instructions_with_practice(
                &opts.name,
                &opts.spawned_by,
                be.name(),
                &opts.cwd,
                &opts.assigned_work,
                &opts.role,
                resolved_practice,
            ) {
                Ok(p) => p,
                Err(e) => return abort(e),
            };
            if let Some(rewritten) = be.instructions_command(&launch_cmd, &path) {
                launch_cmd = rewritten;
            }
        }

        if let Err(e) = send_line_ops(ops.as_ref(), &session_name, &launch_cmd) {
            return abort(e.context("launching backend"));
        }
        if let Err(e) = self.wait_for_startup(ctx) {
            return abort(e);
        }
        let init_msg = init_message(opts, |f| be.init_message(f));
        if !init_msg.is_empty()
            && let Err(e) = paste_line_ops(&ops, &session_name, &init_msg, "rmuxai-auto/send")
        {
            return abort(e.context("sending init message"));
        }

        let agent = self.store_agent(opts, &SpawnInternal::default(), &session_name)?;
        let _ = self.record_launch_practice_and_cli(
            &opts.name,
            be.name(),
            &opts.role,
            resolved_practice,
        );
        Ok(agent)
    }

    /// newSession creates a new agent's session in `target_ns`, once the name is
    /// known to be free.
    fn new_session_in_ns(
        &self,
        ops: &Arc<dyn Ops>,
        target_ns: &str,
        name: &str,
        dir: &str,
        practice_ver: Option<u64>,
    ) -> Result<String> {
        self.check_agent_name_free(name)?;
        let session = self.cfg.session_name(name);
        if ops.session_exists(&session).unwrap_or(false) {
            bail!(
                "session {session} already exists, but no agent {name} does (a leftover session?): pick another name, or `g3d --ns {target_ns} kill {session}` first"
            );
        }
        self.create_session_in_ns(ops, target_ns, name, dir, practice_ver)
    }

    pub(crate) fn check_agent_name_free(&self, name: &str) -> Result<()> {
        let existing = self
            .storage
            .get_agent(name)
            .context("checking existing agent")?;
        if let Some(existing) = existing {
            let mut hint = String::new();
            if let Ok((info, _)) = self.resolve_status(name)
                && info.status == super::AGENT_STATUS_ENDED
            {
                hint = format!(" It has ended: agent resume {name} continues its session.");
            }
            bail!(
                "agent {name} already exists (session {}, created {}): pick another name, or agent cleanup {name} first.{hint}",
                existing.session_name,
                existing
                    .created_at
                    .timestamp()
                    .to_zoned_datetime(jiff::tz::TimeZone::fixed(existing.created_at.offset()))
                    .strftime("%Y-%m-%d %H:%M")
            );
        }
        Ok(())
    }

    /// Creates an agent's session in `target_ns` and `dir` ("" for this
    /// process's working directory), exposing `RMUXAI_TERMD_NS`,
    /// `RMUXAI_PRACTICE_DIR`, and `RMUXAI_PRACTICE_VER` when active.
    pub(crate) fn create_session_in_ns(
        &self,
        ops: &Arc<dyn Ops>,
        target_ns: &str,
        name: &str,
        dir: &str,
        practice_ver: Option<u64>,
    ) -> Result<String> {
        let ns = if target_ns.is_empty() {
            config::DEFAULT_TERMD_NAMESPACE.to_string()
        } else {
            target_ns.to_string()
        };
        let mut env: HashMap<String, String> = HashMap::from([
            ("AGENT_NAME".to_string(), name.to_string()),
            // Hooks publish status events under this host; without it they'd
            // fall back to the hostname, which AGENT_HOST may override.
            ("AGENT_HOST".to_string(), self.cfg.host.clone()),
            ("RMUXAI_TERMD_NS".to_string(), ns),
        ]);
        if !self.cfg.termd_binary.is_empty() {
            env.insert("G3D_TERMD_BIN".into(), self.cfg.termd_binary.clone());
        }
        if !self.cfg.g3d_binary.is_empty() {
            env.insert("G3D_BIN".into(), self.cfg.g3d_binary.clone());
        }
        if !self.cfg.agent_binary.is_empty() {
            // So the agent (and its hooks) can just run `agent`.
            env.insert(
                "PATH".into(),
                format!(
                    "{}:{}",
                    filepath::dir(&self.cfg.agent_binary),
                    std::env::var("PATH").unwrap_or_default()
                ),
            );
        }
        let data_dir = self.data_dir();
        if !data_dir.is_empty()
            && let Some(ver) = practice_ver
        {
            env.insert(
                "RMUXAI_PRACTICE_DIR".into(),
                agent_practice::current_link(&data_dir)
                    .to_string_lossy()
                    .into_owned(),
            );
            env.insert("RMUXAI_PRACTICE_VER".into(), format!("v{ver}"));
        }
        let session_name = self.cfg.session_name(name);
        ops.create_session_in(&session_name, dir, &env)
            .context("creating session")?;
        // Label immediately with the agent name as a human-readable default;
        // once the harness records a session title, `sync_terminal_label`
        // promotes the label (unless the user manually ran `g3d rename`).
        if !name.is_empty() {
            let _ = ops.set_label(&session_name, name);
        }
        // Clear any snapshot log from an earlier cleaned-up run of the same name
        // so `agent logs --terminal` reads live scrollback while this session runs.
        let _ = std::fs::remove_file(self.cfg.log_path(name));
        Ok(session_name)
    }

    /// storeAgent records an agent, killing a newly created session on failure.
    pub(crate) fn store_agent(
        &self,
        opts: &SpawnOptions,
        internal: &SpawnInternal,
        session_name: &str,
    ) -> Result<Agent> {
        let mut cwd = opts.cwd.clone();
        if cwd.is_empty() {
            cwd = goos::getwd().unwrap_or_default();
        }
        let namespace = internal
            .replacing
            .as_ref()
            .map(|r| self.agent_namespace_for(r))
            .unwrap_or_else(|| self.agent_namespace())
            .to_string();
        let mut agent = Agent {
            cwd,
            name: opts.name.clone(),
            session_name: session_name.to_string(),
            backend: opts.backend.clone(),
            task_file: opts.task_file.clone(),
            log_file: self.cfg.log_path(&opts.name),
            spawned_by: opts.spawned_by.clone(),
            namespace,
            created_at: Time::now(),
        };
        let res = match &internal.replacing {
            Some(replacing) => {
                agent.task_file = replacing.task_file.clone();
                self.storage.replace_agent(&agent)
            }
            None => self.storage.create_agent(&agent),
        };
        if let Err(e) = res {
            if let Ok(ops) = self.ops_for(&agent) {
                let _ = ops.kill_session(session_name);
            }
            return Err(e.context("storing agent"));
        }
        let rollback = |err: anyhow::Error| -> Result<Agent> {
            if let Ok(ops) = self.ops_for(&agent) {
                let _ = ops.kill_session(session_name);
            }
            if internal.replacing.is_none() {
                let _ = self.storage.delete_agent(&opts.name);
                let _ = remove_all(&self.cfg.agent_dir(&opts.name));
            }
            Err(err)
        };
        if internal.replacing.is_some() {
            // Its old run is closed; what described it would mislead the new one.
            if let Err(e) = self.clear_run_state(&opts.name) {
                return rollback(e);
            }
        }
        if !opts.state.is_empty() {
            let now = Time::now();
            let entries: Vec<agent_store::StateEntry> = opts
                .state
                .iter()
                .map(|(k, v)| agent_store::StateEntry {
                    agent_name: opts.name.clone(),
                    key: k.clone(),
                    value: v.clone(),
                    updated_at: now,
                })
                .collect();
            if let Err(e) = self.storage.set_states(&entries) {
                return rollback(e.context("storing its state"));
            }
            self.publish_changed_id(agent_bus::CHANGED_STATE, &opts.name);
        }
        if !opts.name.is_empty()
            && !opts
                .state
                .iter()
                .any(|(k, _)| k == super::STATE_KEY_TERM_LABEL)
        {
            let _ = self.set_state(&opts.name, super::STATE_KEY_TERM_LABEL, &opts.name);
        }
        if internal.replacing.is_some() {
            self.publish_run_replaced(&agent);
        } else {
            self.publish_agent_change(&agent, agent_bus::AGENT_CHANGE_SPAWNED);
        }
        Ok(agent)
    }

    /// launchCommand builds the command that starts a built-in backend's CLI,
    /// wired up with each optional capability the backend has. The bool
    /// reports whether init_msg went into the command too.
    fn launch_command(
        &self,
        opts: &SpawnOptions,
        provider: &dyn Provider,
        init_msg: &str,
        resolved_practice: Option<&super::instructions::ResolvedPractice>,
    ) -> Result<(String, bool)> {
        let name = &opts.name;
        let mut cmd = provider.launch_command();
        if let Some(gh) = provider.as_global_hooker()
            && !self.cfg.agent_binary.is_empty()
        {
            // Its hooks are every session's (agent hook), and place it by its
            // pane, so no spawn id is needed: a dying predecessor's CLI isn't
            // under this agent's pane.
            gh.hooks_installed(&self.cfg.agent_binary)?;
            let mut session_id = uuid::Uuid::new_v4().to_string();
            cmd = gh.launch_command_with_session(&session_id);
            if !opts.resume.is_empty() {
                session_id = opts.resume.clone();
            }
            self.set_state(name, STATE_KEY_SESSION_ID, &session_id)
                .with_context(|| format!("storing {STATE_KEY_SESSION_ID}"))?;
        } else if let Some(hp) = provider.as_spawn_hooker()
            && !self.cfg.agent_binary.is_empty()
        {
            // The spawn-time session id doubles as the spawn id: it is unique per
            // spawn, while _session_id itself moves on /clear and /resume. A
            // resumed agent's session is the one it continues.
            let spawn_id = uuid::Uuid::new_v4().to_string();
            let report_cmd = format!(
                "{} report --hook --as {} --spawn-id {}",
                util::shell_quote(&self.cfg.agent_binary),
                util::shell_quote(name),
                util::shell_quote(&spawn_id)
            );
            cmd = hp.launch_command_with_hooks(&report_cmd, &spawn_id);
            let mut session_id = spawn_id.clone();
            if !opts.resume.is_empty() {
                session_id = opts.resume.clone();
            }
            for (key, value) in [
                (STATE_KEY_SPAWN_ID, &spawn_id),
                (STATE_KEY_SESSION_ID, &session_id),
            ] {
                self.set_state(name, key, value)
                    .with_context(|| format!("storing {key}"))?;
            }
        }
        if let Some(sn) = provider.as_session_namer()
            && !name.is_empty()
        {
            cmd = sn.with_session_name(&cmd, name);
        }
        // A CLI whose models come one per effort (agy) launches on that
        // variant's id; the model and effort are recorded apart either way,
        // as the roster names them (agy/gemini-4-carbon@high).
        let variant = match provider.as_effort_chooser() {
            Some(ec) if !opts.model.is_empty() && !opts.effort.is_empty() => {
                ec.model_at_effort(&opts.model, &opts.effort)
            }
            _ => None,
        };
        if let Some(mc) = provider.as_model_chooser()
            && !opts.model.is_empty()
        {
            // Recorded for resume, which relaunches on it.
            self.set_state(name, STATE_KEY_MODEL, &opts.model)
                .with_context(|| format!("storing {STATE_KEY_MODEL}"))?;
            cmd = mc.with_model(&cmd, variant.as_deref().unwrap_or(&opts.model));
        }
        if let Some(ec) = provider.as_effort_chooser()
            && !opts.effort.is_empty()
        {
            // Recorded for resume, which relaunches at it.
            self.set_state(name, STATE_KEY_EFFORT, &opts.effort)
                .with_context(|| format!("storing {STATE_KEY_EFFORT}"))?;
            if variant.is_none() {
                cmd = ec.with_effort(&cmd, &opts.effort);
            }
        }
        self.save_launch_spec(name, &super::resume::LaunchSpec::from_spawn_options(opts))?;
        self.record_launch_practice_and_cli(name, provider.name(), &opts.role, resolved_practice)?;
        if let Some(ip) = provider.as_instructions_provider() {
            let path = self.write_instructions_with_practice(
                name,
                &opts.spawned_by,
                provider.name(),
                &opts.cwd,
                &opts.assigned_work,
                &opts.role,
                resolved_practice,
            )?;
            cmd = ip.with_instructions(&cmd, &path)?;
        }
        if let Some(ca) = provider.as_command_allower() {
            let prefixes = opts
                .agent_commands
                .as_deref()
                .map(|subs| self.command_prefixes(subs))
                .unwrap_or_default();
            if !prefixes.is_empty() || !opts.allow_tools.is_empty() || !opts.deny_tools.is_empty() {
                cmd = ca.allow_tools(&cmd, &prefixes, &opts.allow_tools, &opts.deny_tools);
            }
        }
        if let Some(pfp) = provider.as_prompt_flag_provider()
            && !init_msg.is_empty()
        {
            return Ok((pfp.append_prompt_flag(&cmd, init_msg), true));
        }
        Ok((cmd, false))
    }

    /// confirmTrust answers the CLI's workspace trust prompt. The prompt can take
    /// a few seconds to appear, and each CLI answers it differently; if it never
    /// shows up, spawn goes on without it.
    ///
    /// The CLI asks about the folder as its own process sees it, symlinks
    /// resolved (macOS's /var/tmp/x is /private/var/tmp/x), and may ask
    /// again about another name of the same folder (the one it was started
    /// with) once the first is answered. So after an answer spawn watches a
    /// little longer, and answers another prompt too if its folder is dir (or
    /// one already answered) under any name (same_folder); a prompt about
    /// any other folder is left for a person (agent respond).
    fn confirm_trust(
        &self,
        ctx: &Ctx,
        ops: &Arc<dyn Ops>,
        session_name: &str,
        dir: &str,
        tp: &dyn TrustPrompter,
    ) -> Result<()> {
        let mut answered: Vec<String> = Vec::new();
        let mut answered_screen = String::new();
        let mut unchanged = 0;
        let mut polls_left = self.trust_prompt_attempts;
        while polls_left > 0 {
            polls_left -= 1;
            if let Ok(screen) = ops.capture(session_name, 0)
                && let Some(folder) = tp.trust_prompt(&screen)
                && let Some(keys) = tp.trust_keys(&screen)
            {
                // The frame just answered may not be redrawn yet: answer it
                // again only once it has stayed a while (the keys didn't
                // take, or the CLI asks the same again).
                let stale = !answered.is_empty() && screen == answered_screen && {
                    unchanged += 1;
                    unchanged < TRUST_PROMPT_STALE_POLLS
                };
                if !stale {
                    let ours = answered.is_empty()
                        || folder.trim().is_empty()
                        || same_folder(&folder, dir)
                        || answered.iter().any(|f| same_folder(&folder, f));
                    if !ours {
                        return Ok(());
                    }
                    let approve_ops = agent_termd::ops_as(ops, "rmuxai-auto/approve");
                    for key in &keys {
                        approve_ops
                            .send_special_key(session_name, key)
                            .context("confirming workspace trust")?;
                    }
                    answered.push(folder);
                    if answered.len() >= TRUST_PROMPT_MAX_ANSWERS {
                        return Ok(());
                    }
                    answered_screen = screen;
                    unchanged = 0;
                    polls_left = TRUST_PROMPT_FOLLOW_UP_POLLS;
                }
            }
            if self.trust_prompt_poll.is_zero() {
                if let Some(err) = ctx.err() {
                    return Err(anyhow!(err));
                }
            } else {
                ctx.sleep(self.trust_prompt_poll)?;
            }
        }
        Ok(())
    }

    /// waitForStartup gives a just-launched CLI the configured time to start.
    pub(crate) fn wait_for_startup(&self, ctx: &Ctx) -> Result<()> {
        let delay = self.live_config().startup_delay;
        if delay.is_zero() {
            return Ok(());
        }
        ctx.sleep(delay)?;
        Ok(())
    }

    /// sendLine types text into an agent's session and presses Enter: a command
    /// line for its shell, or a CLI's exit command.
    pub(crate) fn send_line(&self, agent: &Agent, text: &str) -> Result<()> {
        let ops = self.ops_for(agent)?;
        send_line_ops(ops.as_ref(), &agent.session_name, text)
    }

    /// pasteLine types a message into an agent's session as a paste (see
    /// Client::paste_text), so a long one arrives whole, and presses Enter.
    pub(crate) fn paste_line(&self, agent: &Agent, text: &str) -> Result<()> {
        self.paste_line_as(agent, text, "rmuxai-auto/send")
    }

    pub(crate) fn paste_line_as(&self, agent: &Agent, text: &str, client: &str) -> Result<()> {
        let ops = self.ops_for(agent)?;
        paste_line_ops(&ops, &agent.session_name, text, client)
    }

    /// Send delivers a message to an agent. An agent that holds messages
    /// (Claude, spawned with hooks) gets it typed in if it is at its prompt, and
    /// otherwise holds it for the end of its turn, when its Stop hook hands it
    /// over (see held.rs). Other agents, and opts.now, get it typed in now, even
    /// mid-turn.
    ///
    /// Typing refuses while the agent is at a dialog: Enter there answers the
    /// dialog rather than sending a message (it approves a permission prompt,
    /// or picks "No, exit" at Claude's trust prompt), so a message must never be
    /// how a dialog gets answered. Use approve/deny, or send_unchecked to
    /// override. Send also refuses an agent whose CLI has exited, since the
    /// message would run in the shell left behind. The result says what it
    /// found the agent doing and what it did.
    pub fn send(
        &self,
        ctx: &Ctx,
        name: &str,
        message: &str,
        opts: SendOptions,
    ) -> Result<SendResult> {
        self.send_internal(ctx, name, message, opts, false)
    }

    pub(crate) fn send_internal(
        &self,
        ctx: &Ctx,
        name: &str,
        message: &str,
        opts: SendOptions,
        allow_during_restart: bool,
    ) -> Result<SendResult> {
        if let Some(err) = ctx.err() {
            return Err(err.into());
        }
        let agent = self.get_agent(name)?;
        let urgency = opts.effective_urgency();
        if urgency == agent_store::URGENCY_INTERRUPT {
            self.check_can_interrupt(&agent, &opts.from)?;
        }
        // A hook can only hand over text, which wouldn't run a slash command.
        if is_slash_command(message) {
            if !allow_during_restart && self.is_restarting(&agent.name) {
                let phase = self.restart_state(&agent.name);
                bail!(
                    "agent {} is currently restarting ({phase}); retry the slash command once it is back",
                    agent.name
                );
            }
            let status = self.check_can_send(&agent)?;
            let mut res = SendResult {
                status,
                ..Default::default()
            };
            let unchecked = self.send_message(ctx, name, message, true)?;
            res.typed = 1;
            res.unchecked = unchecked;
            return Ok(res);
        }
        // Hold incoming sends across the brief stop/relaunch transition of an
        // active `agent restart` instead of failing with `session has ended`
        // while the old CLI exits and the revived session comes up (t468).
        if !allow_during_restart && self.is_restarting(&agent.name) {
            return self.hold_for_restart(&agent, message, &opts);
        }
        if urgency == agent_store::URGENCY_NOW {
            return self.send_now(ctx, &agent, message, &opts);
        }
        if self.holds_messages(&agent) {
            return self.send_held(ctx, &agent, message, &opts);
        }
        let status = self.check_can_send(&agent)?;
        let mut res = SendResult {
            status,
            ..Default::default()
        };
        let unchecked = match self.send_message(ctx, name, message, true) {
            Ok(u) => u,
            Err(err) => {
                // Typed but not submitted: on record, as unsent.
                if err.downcast_ref::<UnsubmittedError>().is_some() {
                    let _ = self.record_direct_delivery(
                        &agent.name,
                        message,
                        &opts,
                        "typed",
                        Some(&err),
                    );
                }
                return Err(err);
            }
        };
        res.typed = 1;
        res.unchecked = unchecked;
        if let Ok((id, sup, prev)) =
            self.record_direct_delivery(&agent.name, message, &opts, "typed", None)
        {
            res.message_id = id;
            res.superseded_ids = sup;
            if let Some(p) = prev {
                res.already_delivered_id = p.id;
                res.already_delivered_via = p.delivery_via;
            }
        }
        Ok(res)
    }

    /// checkCanSend fails if the agent's session has ended, is waiting on a
    /// prompt, or shows a dialog on screen. It returns the agent's status.
    pub(crate) fn check_can_send(&self, agent: &Agent) -> Result<AgentStatus> {
        let mut status = AGENT_STATUS_UNKNOWN;
        if let Ok(info) = self.status_info(&agent.name) {
            status = info.status.clone();
            if info.status == AGENT_STATUS_WAITING {
                let mut prompt = "a prompt".to_string();
                if !info.detail.is_empty() {
                    prompt = format!("a prompt ({})", one_line(&info.detail));
                }
                if info.is_trust_prompt() {
                    return Err(trust_prompt_send_err(agent));
                }
                if info.is_sign_in_prompt() {
                    return Err(sign_in_send_err(agent));
                }
                if info.is_dialog() {
                    return Err(dialog_send_err(agent, &dialog_from_detail(&info.detail)));
                }
                if info.detail.starts_with("question: ") {
                    bail!(
                        "agent {} is waiting on {prompt}, where the message's Enter would pick an answer: {} (a person can send anyway with --force)",
                        agent.name,
                        answer_question_hint(agent)
                    );
                }
                bail!(
                    "agent {} is waiting on {prompt}, where the message's Enter would answer it: see it with agent status {} -v, then agent respond {} approve or agent respond {} deny (a person can send anyway with --force)",
                    agent.name,
                    agent.name,
                    agent.name,
                    agent.name
                );
            } else if info.status == AGENT_STATUS_ENDED {
                return Err(self.ended_err(agent));
            } else if info.is_termd_dir_unknown() {
                bail!("{}", info.detail);
            }
        }
        self.check_screen(agent)?;
        Ok(status)
    }

    /// checkScreen fails if the agent shows a permission, question, trust or
    /// other dialog on screen, where a message's Enter would answer it.
    pub(crate) fn check_screen(&self, agent: &Agent) -> Result<()> {
        let Ok(provider) = self.provider(agent) else {
            return Ok(()); // custom backend: nothing to recognize dialogs with
        };
        let Ok(ops) = self.ops_for(agent) else {
            return Ok(());
        };
        let Ok(screen) = ops.capture(&agent.session_name, 0) else {
            return Ok(()); // send_unchecked reports a missing session
        };
        if provider
            .as_permission_responder()
            .is_some_and(|pr| pr.permission_prompt_visible(&screen))
        {
            bail!(
                "agent {} has a permission prompt on screen, where the message's Enter would answer it: agent respond {} approve or agent respond {} deny first (a person can send anyway with --force)",
                agent.name,
                agent.name,
                agent.name
            );
        }
        if provider
            .as_question_prompter()
            .is_some_and(|qp| qp.question_prompt_visible(&screen))
        {
            bail!(
                "agent {} has a question for the user on screen, where the message's Enter would pick an answer: {} (a person can send anyway with --force)",
                agent.name,
                answer_question_hint(agent)
            );
        }
        if let Some(tp) = provider.as_trust_prompter()
            && tp.trust_prompt(&screen).is_some()
        {
            return Err(trust_prompt_send_err(agent));
        }
        if let Some(sr) = provider.as_sign_in_reader()
            && sr.sign_in_prompt(&screen).is_some()
        {
            return Err(sign_in_send_err(agent));
        }
        if let Some(dr) = provider.as_dialog_reader()
            && let Some(d) = dr.dialog(&screen)
        {
            return Err(dialog_send_err(agent, &d));
        }
        Ok(())
    }

    /// SendUnchecked types a message into an agent without checking for dialogs.
    /// For a backend whose typed messages need checking (see submit.rs), it
    /// returns why it couldn't check this one was submitted, or "" if it did.
    pub fn send_unchecked(&self, ctx: &Ctx, name: &str, message: &str) -> Result<String> {
        self.send_message(ctx, name, message, false)
    }

    /// sendMessage is send_unchecked; with dialogs, a dialog that comes up while
    /// it waits for a starting CLI's input box stops it (see type_message).
    pub(crate) fn send_message(
        &self,
        ctx: &Ctx,
        name: &str,
        message: &str,
        dialogs: bool,
    ) -> Result<String> {
        self.send_message_carrying(ctx, name, message, 0, dialogs)
    }

    /// sendMessage for the text of stored message `of` (0 when it is no one
    /// message), which a long one's handover copy links to (see
    /// handover.rs).
    pub(crate) fn send_message_carrying(
        &self,
        ctx: &Ctx,
        name: &str,
        message: &str,
        of: i64,
        dialogs: bool,
    ) -> Result<String> {
        self.send_message_carrying_as(ctx, name, message, of, dialogs, "rmuxai-auto/send")
    }

    pub(crate) fn send_message_carrying_as(
        &self,
        ctx: &Ctx,
        name: &str,
        message: &str,
        of: i64,
        dialogs: bool,
        client: &str,
    ) -> Result<String> {
        if let Some(err) = ctx.err() {
            return Err(err.into());
        }
        let agent = self.get_agent(name)?;

        // Check session exists
        let exists = self
            .ops_for(&agent)?
            .session_exists(&agent.session_name)
            .context("checking session")?;
        if !exists {
            return Err(self.session_gone_err(&agent));
        }

        self.mark_sent(name);
        self.type_message_as(ctx, &agent, message, of, dialogs, client)
    }

    /// markSent records that a message is about to be typed into the agent
    /// (STATE_KEY_SENT_AT). It's written first, so the turn the message starts is
    /// always later. Best-effort: without it, wait --next only misses a turn
    /// that ends before the wait starts, as it would anyway.
    pub(crate) fn mark_sent(&self, name: &str) {
        let _ = self.set_state(name, STATE_KEY_SENT_AT, &Time::now().format_rfc3339_nano());
    }

    /// Capture captures the current output from an agent's session.
    pub fn capture(&self, name: &str, lines: i32, raw: bool) -> Result<String> {
        let agent = self.get_agent(name)?;
        let ops = self.ops_for(&agent)?;

        if let Ok(false) = ops.session_exists(&agent.session_name) {
            return Err(self.session_gone_err(&agent));
        }
        let mut lines = lines;
        if lines <= 0 {
            lines = self.live_config().default_scrollback as i32;
        }

        // Plain text by default. Raw keeps the colors and styling, drawn here from termd's cells.
        if raw {
            let g = self.capture_grid(name, lines)?;
            return Ok(agent_termd::grid_styled(&g));
        }
        ops.capture(&agent.session_name, lines)
    }

    /// The agent's screen and up to `lines` rows of scrollback as termd's cells
    /// (rows of style runs).
    pub fn capture_grid(&self, name: &str, lines: i32) -> Result<g3d_wire::CaptureGridReply> {
        let agent = self.get_agent(name)?;
        let ops = self.ops_for(&agent)?;
        if let Ok(false) = ops.session_exists(&agent.session_name) {
            return Err(self.session_gone_err(&agent));
        }
        let lines = if lines <= 0 {
            self.live_config().default_scrollback as i32
        } else {
            lines
        };
        ops.capture_grid(&agent.session_name, lines)?
            .ok_or_else(|| anyhow!("g3d-termd does not support grid capture; upgrade g3d-termd"))
    }

    /// List returns all managed agents.
    pub fn list(&self) -> Result<Vec<Agent>> {
        self.storage.list_agents()
    }

    /// Cleanup removes an agent and its resources.
    /// Returns a CleanupError if any non-fatal errors occurred during cleanup.
    pub fn cleanup(&self, name: &str) -> Result<()> {
        let agent = self.get_agent(name)?;
        let ops = self.ops_for(&agent)?;

        // G3D_TERMD_DIR naming a dir with no daemon hides its terminal: it may
        // well run where this user's termd is, and removing the record would
        // leave it running untracked.
        if let Ok(false) = ops.session_exists(&agent.session_name)
            && let Some(hint) = ops.env_dir_without_daemon()
        {
            bail!("{hint}");
        }

        let mut cleanup_errs = CleanupError::default();

        // Snapshot scrollback first, so `agent logs --terminal` works after
        // cleanup: termd holds it in-daemon, and the exit command below can
        // end the pane, and the session with it, before a later snapshot.
        if matches!(ops.session_exists(&agent.session_name), Ok(true)) {
            let lines = self.live_config().default_scrollback.max(2000) as i32;
            if let Ok(out) = ops.capture(&agent.session_name, lines)
                && !out.is_empty()
                && goos::mkdir_all(&self.cfg.log_dir, 0o700).is_ok()
            {
                let _ = goos::write_file(&self.cfg.log_path(name), out.as_bytes(), 0o600);
            }
        }

        // Ask an idle spawned agent to exit cleanly before the session is killed: its
        // hooks then record the exit, and some CLIs lose saved state when killed
        // (agy's maintainers advise /exit). Only when idle with a readable, empty,
        // unobstructed input box (strict/fail-closed): typed onto a draft, dialog, or
        // unreadable screen, /exit would submit the draft or answer the dialog instead.
        if let Ok(info) = self.status_info(name)
            && info.status == AGENT_STATUS_IDLE
            && let Ok(p) = self.provider(&agent)
            && !p.exit_command().is_empty()
            && self.check_screen(&agent).is_ok()
            && self.input_blocked_strict_of(&agent).is_none()
            && self.send_line(&agent, &p.exit_command()).is_ok()
        {
            std::thread::sleep(CLEANUP_EXIT_GRACE);
        }

        // Kill the session in the agent's recorded namespace, leaving the
        // namespace daemon itself running (other terminals may live there,
        // and termd idle-exit owns daemon lifetime).
        match ops.session_exists(&agent.session_name) {
            Err(e) => cleanup_errs.add(e.context("checking session exists")),
            Ok(true) => {
                if let Err(e) = ops.kill_session(&agent.session_name) {
                    cleanup_errs.add(e.context("killing session"));
                }
            }
            Ok(false) => {}
        }

        // Delete messages
        if let Err(e) = self.storage.delete_messages_by_agent(name) {
            cleanup_errs.add(e.context("deleting messages"));
        }

        // Remove the agent's directory (briefing, launch script, agy hooks)
        let dir = self.cfg.agent_dir(name);
        if let Err(e) = remove_all(&dir) {
            cleanup_errs.add(
                anyhow!(goos::PathError::new("unlinkat", &dir, e)).context("removing agent dir"),
            );
        }

        // Delete agent record - this is the critical operation
        self.storage
            .delete_agent(name)
            .context("deleting agent record")?;
        self.publish_agent_change_reason(
            name,
            self.agent_namespace_for(&agent),
            &agent.session_name,
            agent_bus::AGENT_CHANGE_REMOVED,
            agent_bus::AGENT_CHANGE_REASON_CLEANUP,
        );

        // Return cleanup errors if any occurred (non-fatal)
        if cleanup_errs.has_errors() {
            return Err(cleanup_errs.into());
        }

        Ok(())
    }

    /// Sends the backend's clean exit command (e.g. `/exit` for claude/agy)
    /// to an agent's session without sleeping; callers wait on `StatusEvent`
    /// (`ended`) / `LifecycleEvent` (`gone`) on the bus. Refuses with
    /// [`super::held::ExitBlockedError`] if a dialog is on screen, the screen
    /// cannot be captured, the input box isn't readable, or the input box holds
    /// unsent text so `/exit` is never appended to a person's draft (t479).
    pub fn send_exit_command(&self, name: &str) -> Result<String> {
        let agent = self.agent(name)?;
        let p = self.provider(&agent)?;
        let cmd = p.exit_command();
        if cmd.is_empty() {
            bail!(
                "backend {:?} has no graceful exit command for agent {name}",
                agent.backend
            );
        }
        if let Err(e) = self.check_screen(&agent) {
            return Err(super::held::ExitBlockedError {
                agent: name.to_string(),
                cmd,
                block: super::held::InputBlock::Unreadable(format!("{e:#}")),
            }
            .into());
        }
        if let Some(block) = self.input_blocked_strict_of(&agent) {
            return Err(super::held::ExitBlockedError {
                agent: name.to_string(),
                cmd,
                block,
            }
            .into());
        }
        self.send_line(&agent, &cmd)
            .with_context(|| format!("sending {cmd} to agent {name}"))?;
        Ok(cmd)
    }

    /// Stops an agent's terminal session without deleting its agent record
    /// or state. Used as a last-resort stop after graceful exit failure or `--now`.
    pub fn stop_session(&self, name: &str) -> Result<()> {
        let agent = self.agent(name)?;
        let ops = self.ops_for(&agent)?;
        if ops.session_exists(&agent.session_name)? {
            ops.kill_session(&agent.session_name)
                .with_context(|| format!("stopping session for agent {name}"))?;
        }
        Ok(())
    }

    /// Returns live CLI descendant PIDs currently running under `name`'s
    /// terminal pane matching the agent's backend CLI (or its `launch.sh`
    /// wrapper), ignoring unrelated long-lived children such as MCP servers or
    /// background build jobs. Used by `RestartController` to open OS-event
    /// `ExitWatch` descriptors before sending `/exit`.
    pub fn pane_cli_pids(&self, name: &str) -> Vec<i32> {
        let Ok(agent) = self.agent(name) else {
            return Vec::new();
        };
        let Ok(ops) = self.ops_for(&agent) else {
            return Vec::new();
        };
        let Ok(panes) = ops.pane_pids() else {
            return Vec::new();
        };
        let pane_pids: Vec<i32> = panes
            .into_iter()
            .filter_map(|(pid, sess)| (sess == agent.session_name && pid > 0).then_some(pid))
            .collect();
        if pane_pids.is_empty() {
            return Vec::new();
        }
        let Ok(tree) = agent_base::util::read_proc_tree() else {
            return Vec::new();
        };
        let backend_cli = agent.backend.to_ascii_lowercase();
        let launch_marker = format!("/agents/{name}/launch.sh");
        let mut out = Vec::new();
        for &pid in tree.keys() {
            if !pane_pids
                .iter()
                .any(|&root| tree.depth(pid, root).is_some_and(|d| d > 0))
            {
                continue;
            }
            let Some(args) = agent_base::util::proc_args(pid) else {
                continue;
            };
            let matches_cli = args.first().is_some_and(|a0| {
                let base = std::path::Path::new(a0)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(a0)
                    .to_ascii_lowercase();
                base == backend_cli
            }) || args.iter().any(|a| a.contains(&launch_marker));
            if matches_cli {
                out.push(pid);
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }
}

/// checkCwd says why dir can't be a new agent's working directory, or Ok.
pub(crate) fn check_cwd(dir: &str) -> Result<()> {
    if !filepath::is_abs(dir) {
        bail!(
            "working directory {} is not an absolute path",
            strconv::quote(dir)
        );
    }
    let info = std::fs::metadata(dir)
        .map_err(|e| anyhow!(goos::PathError::new("stat", dir, e)))
        .with_context(|| format!("working directory {dir}"))?;
    if !info.is_dir() {
        bail!("working directory {dir} is not a directory");
    }
    Ok(())
}

/// initMessage is a new agent's first message: the task itself, or the
/// backend's request to read the task file.
fn init_message(opts: &SpawnOptions, from_file: impl Fn(&str) -> String) -> String {
    if !opts.task_content.is_empty() {
        return opts.task_content.clone();
    }
    if !opts.task_file.is_empty() {
        return from_file(&opts.task_file);
    }
    String::new()
}

/// trustPromptSendErr is the error for typing into an agent at its CLI's
/// workspace trust prompt.
pub(crate) fn trust_prompt_send_err(agent: &Agent) -> anyhow::Error {
    anyhow!(
        "agent {} is at {}'s workspace trust prompt, where the message's Enter would answer it: agent respond {} approve trusts the folder, agent respond {} deny declines it (its CLI exits), or clean it up and respawn with --trust-workspace",
        agent.name,
        trust_backend_name(&agent.backend),
        agent.name,
        agent.name
    )
}

/// signInSendErr is the error for typing into an agent at its CLI's sign-in
/// screen.
pub(crate) fn sign_in_send_err(agent: &Agent) -> anyhow::Error {
    let cli = trust_backend_name(&agent.backend);
    anyhow!(
        "agent {} is at {cli}'s sign-in screen, where a message cannot run: a person must sign {cli} in interactively (agent attach {}, or run `{}` on this host)",
        agent.name,
        agent.name,
        agent.backend
    )
}

/// answerQuestionHint says how to answer the question dialog agent shows.
pub(crate) fn answer_question_hint(agent: &Agent) -> String {
    format!(
        "see it with agent logs {} --screen, then answer it with agent respond {} <reply> (or `agent keys {} --key 2` to press a key directly)",
        agent.name, agent.name, agent.session_name
    )
}

/// exitedErr is the error for typing into an agent whose CLI has exited.
pub(crate) fn exited_err(agent: &Agent) -> anyhow::Error {
    anyhow!(
        "agent {}'s session has ended, so the message would be typed into the shell left behind: agent logs {} shows how it ended, and agent cleanup {} removes it",
        agent.name,
        agent.name,
        agent.name
    )
}

impl AgentService {
    /// The error for typing into an agent whose record says its CLI ended: exited_err, or,
    /// when a CLI of its backend runs in its pane again (started by hand there), what takes
    /// that CLI over so the message reaches it.
    pub(crate) fn ended_err(&self, agent: &Agent) -> anyhow::Error {
        let Some(cli) = self.cli_in_pane(agent) else {
            return exited_err(agent);
        };
        anyhow!(
            "agent {}'s record says its CLI ended, but its {} CLI runs in its pane again (pid {}): restart or resume it (`agent resume {}`) so messages reach it from then on",
            agent.name,
            agent.backend,
            cli.pid,
            agent.name
        )
    }
}

impl AgentService {
    /// The error for an agent whose terminal session isn't there: session_gone,
    /// or, when G3D_TERMD_DIR points at a dir with no daemon, that hint (the
    /// session may well run where this user's termd is).
    pub(crate) fn session_gone_err(&self, agent: &Agent) -> anyhow::Error {
        let hint = self
            .ops_for(agent)
            .ok()
            .and_then(|ops| ops.env_dir_without_daemon());
        match hint {
            Some(hint) => anyhow!("{hint}"),
            None => session_gone(agent),
        }
    }
}

fn send_line_ops(ops: &dyn Ops, session_name: &str, text: &str) -> Result<()> {
    ops.send_keys(session_name, text)?;
    ops.send_special_key(session_name, "Enter")
}

fn paste_line_ops(ops: &Arc<dyn Ops>, session_name: &str, text: &str, client: &str) -> Result<()> {
    let tagged = agent_termd::ops_as(ops, client);
    tagged.paste_text(session_name, text)?;
    tagged.send_special_key(session_name, "Enter")
}

/// sessionGone is the error for an agent whose terminal session no longer exists.
pub(crate) fn session_gone(agent: &Agent) -> anyhow::Error {
    anyhow!(
        "agent {}'s session {} is gone (its CLI exited or the session was killed): agent logs {} shows its last output, and agent cleanup {} removes the record",
        agent.name,
        agent.session_name,
        agent.name,
        agent.name
    )
}
