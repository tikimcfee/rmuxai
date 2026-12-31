use anyhow::{Result, bail};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Describes one live terminal in a `g3d-termd` namespace.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Session {
    pub name: String,
    pub created: String,
    pub attached: bool,
    pub session_id: String,
}

/// Describes a terminal's id, root process PID, and working directory.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PaneInfo {
    pub id: String,
    pub pid: i32,
    pub cwd: String,
}

/// Snapshot of a terminal's working directory, starting environment, and
/// optional explicit program argv captured before killing it, so it can be
/// recreated after detached descendants exit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionRespawnSpec {
    pub cwd: String,
    pub base_env: BTreeMap<String, String>,
    pub req_env: HashMap<String, String>,
    /// Optional explicit argv for `g3d_wire::Create.argv` (`None` runs the
    /// account's default login shell).
    pub argv: Option<Vec<String>>,
    /// Optional persistent display label (`set_label`, protocol 1.13) captured
    /// before killing the terminal and restored when recreated.
    pub label: Option<String>,
}

/// How `agent attach` (or `spawn`/`resume --attach`) opens a local terminal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachMode {
    /// Durable ownership (`g3d attach --take`): `spawn --attach` and `resume --attach`.
    Durable,
    /// Transient lease (`g3d attach --take --restore [--if-vacant]`): default `agent attach`.
    /// `force: true` omits `--if-vacant` and skips the owner pre-check.
    Transient { force: bool },
    /// Attached writer without taking ownership (`g3d attach`): `agent attach --no-take`.
    NoTake,
    /// Read-only viewer (`g3d watch`): `agent attach --watch`.
    Watch,
}

/// Daemon capabilities, observed owner, and `g3d` binary capabilities used
/// when planning an [`AttachMode::Transient`] attach.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AttachProbe {
    /// Running daemon advertises `"take_if_vacant"` in `WELCOME.features` (protocol 1.9).
    pub daemon_if_vacant: bool,
    /// Observed terminal owner on a 1.9 daemon before exec: `None` when vacant
    /// (or unprobed), `Some(Some(info))` when owned with `owner_meta`,
    /// `Some(None)` when owned without `owner_meta`.
    pub owner: Option<Option<g3d_wire::OwnerInfo>>,
    /// Local `g3d` binary accepts `attach --take --restore`.
    pub g3d_restore: bool,
    /// Local `g3d` binary accepts `attach --take --if-vacant`.
    pub g3d_if_vacant: bool,
}

/// Result of planning a local terminal attach ([`Ops::attach_command`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachPlan {
    /// Replace this process with `bin` and `argv` (`exec_into`).
    Exec {
        bin: String,
        argv: Vec<String>,
        /// Optional stderr notice (e.g., when an older `g3d` binary lacks `--restore`).
        note: Option<String>,
    },
    /// Refused before exec because the 1.9 pre-check saw another client owning
    /// the terminal. `restores` is true when the local `g3d` binary supports
    /// `--restore` (so `--force` will still restore size and owner on detach).
    Owned {
        owner: Option<g3d_wire::OwnerInfo>,
        restores: bool,
    },
}

/// Defines the terminal multiplexer operations rmuxai uses.
pub trait Ops: Send + Sync {
    /// Creates a new terminal running the user's shell in the caller's working
    /// directory with the given request environment.
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()>;

    /// Creates a new terminal running the user's shell in `dir` (`""` for the
    /// caller's working directory).
    fn create_session_in(&self, name: &str, dir: &str, env: &HashMap<String, String>)
    -> Result<()>;

    /// Creates a new terminal running an explicit `argv` (instead of a login
    /// shell) in the caller's working directory with the given request
    /// environment. Used by the bus session to avoid user shell rc/history
    /// startup stalls (e.g. zsh `sharehistory` lock waits on macOS).
    fn create_session_with_argv(
        &self,
        name: &str,
        _argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        self.create_session(name, env)
    }

    /// Terminates a terminal and its process tree.
    fn kill_session(&self, name: &str) -> Result<()>;

    /// Kills whatever runs in `session` and starts a fresh shell under the same
    /// terminal id, preserving its working directory and environment.
    fn respawn_pane(&self, session: &str) -> Result<()>;

    /// Like [`Self::respawn_pane`], overlaying `extra_env` onto the session's
    /// preserved request environment (used when restarting a bus session so
    /// configured namespace/binary overrides survive pre-upgrade sessions).
    fn respawn_pane_with_env(
        &self,
        session: &str,
        _extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        self.respawn_pane(session)
    }

    /// Like [`Self::respawn_pane_with_env`], starting the respawned terminal
    /// with an explicit `argv` (preserving the previous session's cwd and
    /// starting environment).
    fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        _argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        self.respawn_pane_with_env(session, extra_env)
    }

    /// Captures `session`'s working directory and starting environment before
    /// killing it so the caller can wait for detached processes to exit and
    /// recreate the session via [`Self::create_session_from_spec`]. Returns
    /// `Ok(None)` when `session` is absent or the backend has no respawn spec.
    fn session_respawn_spec(&self, _session: &str) -> Result<Option<SessionRespawnSpec>> {
        Ok(None)
    }

    /// Creates a new terminal named `session` from a captured
    /// [`SessionRespawnSpec`], overlaying `extra_env` onto its preserved
    /// request environment.
    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        let mut env = spec.req_env.clone();
        env.extend(extra_env.iter().map(|(k, v)| (k.clone(), v.clone())));
        self.create_session_in(session, &spec.cwd, &env)
    }

    /// Reports whether a live terminal named `name` exists.
    fn session_exists(&self, name: &str) -> Result<bool>;

    /// Returns all live terminals in the namespace.
    fn list_sessions(&self) -> Result<Vec<Session>>;

    /// Sends literal text to a terminal.
    fn send_keys(&self, session: &str, text: &str) -> Result<()>;

    /// Pastes text into a terminal (bracketed when the running program
    /// requested bracketed paste).
    fn paste_text(&self, session: &str, text: &str) -> Result<()>;

    /// Sends a special key or chord (such as `Enter`, `Escape`, `c-c`) to a
    /// terminal.
    fn send_special_key(&self, session: &str, key: &str) -> Result<()>;

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// as plain text.
    fn capture(&self, session: &str, lines: i32) -> Result<String>;

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// with SGR styling escapes preserved.
    fn capture_styled(&self, session: &str, lines: i32) -> Result<String>;

    /// Returns `session`'s visible screen and up to `lines` rows of scrollback
    /// as cells (termd's `grid` capture: rows of style runs), or `None` when
    /// this host's termd predates it (protocol 1.7, feature `capture_grid`).
    fn capture_grid(
        &self,
        _session: &str,
        _lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        Ok(None)
    }

    /// Returns `session`'s persistent display label (`set_label`, protocol 1.13),
    /// `Ok(Some(""))` when supported and unset, or `Ok(None)` when the daemon
    /// predates feature `label` (or the multiplexer does not support labels).
    fn session_label(&self, _session: &str) -> Result<Option<String>> {
        Ok(None)
    }

    /// Sets `session`'s persistent display label (`set_label`, protocol 1.13).
    /// Returns `Ok(true)` when written, `Ok(false)` when unsupported (daemon
    /// predates feature `label` or fake multiplexer).
    fn set_label(&self, _session: &str, _label: &str) -> Result<bool> {
        Ok(false)
    }

    /// Maps the root process PID of each live terminal to its terminal id.
    fn pane_pids(&self) -> Result<HashMap<i32, String>>;

    /// Returns the daemon namespace this multiplexer manages, or `""` for fakes
    /// without a namespace.
    fn namespace(&self) -> &str {
        ""
    }

    /// Lists the ids of live terminals in the namespace.
    fn session_names(&self) -> Result<Vec<String>> {
        Ok(self.list_sessions()?.into_iter().map(|s| s.name).collect())
    }

    /// Returns a variable from `session`'s environment, or `""`.
    fn session_env(&self, _session: &str, _name: &str) -> String {
        String::new()
    }

    /// Returns the id, root PID, and working directory of `session`.
    fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        let pids = self.pane_pids()?;
        let pid = pids
            .into_iter()
            .find_map(|(pid, id)| (id == session).then_some(pid))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "session {} not found",
                    agent_base::gostd::strconv::quote(session)
                )
            })?;
        let cwd = std::env::current_dir()
            .ok()
            .map(|d| d.to_string_lossy().into_owned())
            .unwrap_or_default();
        Ok(PaneInfo {
            id: session.to_owned(),
            pid,
            cwd,
        })
    }

    /// Maps a `G3D_TERMD_ID` value to its terminal name if live, or `""`.
    fn session_of_pane(&self, _pane: &str) -> Result<String> {
        Ok(String::new())
    }

    /// Plans how to attach a local terminal to `session` in `mode`: either the
    /// `g3d` executable and argv to replace this process with, or a pre-check
    /// refusal when another client already owns `session`.
    fn attach_command(&self, _session: &str, _mode: AttachMode) -> Result<AttachPlan> {
        bail!("multiplexer does not support interactive attach")
    }

    /// When `G3D_TERMD_DIR` names a socket directory other than this user's own
    /// and no daemon of this namespace answers there, says so (with whether the
    /// user's own directory has one, and what to do): a missing terminal then
    /// says nothing about whether the agent ended. `None` otherwise, and for
    /// fakes.
    fn env_dir_without_daemon(&self) -> Option<String> {
        None
    }

    /// Returns a cloned `Ops` handle whose `HELLO.client` is set to `client`,
    /// or `None` for fakes/mocks that do not dial `g3d-termd`.
    fn with_client(&self, _client: &str) -> Option<Arc<dyn Ops>> {
        None
    }

    /// Ensures the `g3d-termd` daemon for this namespace is running before
    /// parallel session creation (no-op for fakes/mocks).
    fn ensure_daemon(&self) -> Result<()> {
        Ok(())
    }
}

/// Returns `ops` tagged with `HELLO.client = client` when supported, else a
/// clone of `ops`.
pub fn ops_as(ops: &Arc<dyn Ops>, client: &str) -> Arc<dyn Ops> {
    ops.with_client(client).unwrap_or_else(|| Arc::clone(ops))
}

impl<T: Ops + ?Sized> Ops for &T {
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()> {
        (**self).create_session(name, env)
    }

    fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_in(name, dir, env)
    }

    fn create_session_with_argv(
        &self,
        name: &str,
        argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_with_argv(name, argv, env)
    }

    fn kill_session(&self, name: &str) -> Result<()> {
        (**self).kill_session(name)
    }

    fn respawn_pane(&self, session: &str) -> Result<()> {
        (**self).respawn_pane(session)
    }

    fn respawn_pane_with_env(
        &self,
        session: &str,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_env(session, extra_env)
    }

    fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_argv_and_env(session, argv, extra_env)
    }

    fn session_respawn_spec(&self, session: &str) -> Result<Option<SessionRespawnSpec>> {
        (**self).session_respawn_spec(session)
    }

    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_from_spec(session, spec, extra_env)
    }

    fn session_exists(&self, name: &str) -> Result<bool> {
        (**self).session_exists(name)
    }

    fn list_sessions(&self) -> Result<Vec<Session>> {
        (**self).list_sessions()
    }

    fn send_keys(&self, session: &str, text: &str) -> Result<()> {
        (**self).send_keys(session, text)
    }

    fn paste_text(&self, session: &str, text: &str) -> Result<()> {
        (**self).paste_text(session, text)
    }

    fn send_special_key(&self, session: &str, key: &str) -> Result<()> {
        (**self).send_special_key(session, key)
    }

    fn capture(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture(session, lines)
    }

    fn capture_styled(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture_styled(session, lines)
    }

    fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        (**self).capture_grid(session, lines)
    }

    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        (**self).pane_pids()
    }

    fn namespace(&self) -> &str {
        (**self).namespace()
    }

    fn session_names(&self) -> Result<Vec<String>> {
        (**self).session_names()
    }

    fn session_env(&self, session: &str, name: &str) -> String {
        (**self).session_env(session, name)
    }

    fn session_label(&self, session: &str) -> Result<Option<String>> {
        (**self).session_label(session)
    }

    fn set_label(&self, session: &str, label: &str) -> Result<bool> {
        (**self).set_label(session, label)
    }

    fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        (**self).first_pane(session)
    }

    fn session_of_pane(&self, pane: &str) -> Result<String> {
        (**self).session_of_pane(pane)
    }

    fn attach_command(&self, session: &str, mode: AttachMode) -> Result<AttachPlan> {
        (**self).attach_command(session, mode)
    }

    fn env_dir_without_daemon(&self) -> Option<String> {
        (**self).env_dir_without_daemon()
    }

    fn with_client(&self, client: &str) -> Option<Arc<dyn Ops>> {
        (**self).with_client(client)
    }

    fn ensure_daemon(&self) -> Result<()> {
        (**self).ensure_daemon()
    }
}

impl<T: Ops + ?Sized> Ops for Box<T> {
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()> {
        (**self).create_session(name, env)
    }

    fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_in(name, dir, env)
    }

    fn create_session_with_argv(
        &self,
        name: &str,
        argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_with_argv(name, argv, env)
    }

    fn kill_session(&self, name: &str) -> Result<()> {
        (**self).kill_session(name)
    }

    fn respawn_pane(&self, session: &str) -> Result<()> {
        (**self).respawn_pane(session)
    }

    fn respawn_pane_with_env(
        &self,
        session: &str,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_env(session, extra_env)
    }

    fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_argv_and_env(session, argv, extra_env)
    }

    fn session_respawn_spec(&self, session: &str) -> Result<Option<SessionRespawnSpec>> {
        (**self).session_respawn_spec(session)
    }

    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_from_spec(session, spec, extra_env)
    }

    fn session_exists(&self, name: &str) -> Result<bool> {
        (**self).session_exists(name)
    }

    fn list_sessions(&self) -> Result<Vec<Session>> {
        (**self).list_sessions()
    }

    fn send_keys(&self, session: &str, text: &str) -> Result<()> {
        (**self).send_keys(session, text)
    }

    fn paste_text(&self, session: &str, text: &str) -> Result<()> {
        (**self).paste_text(session, text)
    }

    fn send_special_key(&self, session: &str, key: &str) -> Result<()> {
        (**self).send_special_key(session, key)
    }

    fn capture(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture(session, lines)
    }

    fn capture_styled(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture_styled(session, lines)
    }

    fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        (**self).capture_grid(session, lines)
    }

    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        (**self).pane_pids()
    }

    fn namespace(&self) -> &str {
        (**self).namespace()
    }

    fn session_names(&self) -> Result<Vec<String>> {
        (**self).session_names()
    }

    fn session_env(&self, session: &str, name: &str) -> String {
        (**self).session_env(session, name)
    }

    fn session_label(&self, session: &str) -> Result<Option<String>> {
        (**self).session_label(session)
    }

    fn set_label(&self, session: &str, label: &str) -> Result<bool> {
        (**self).set_label(session, label)
    }

    fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        (**self).first_pane(session)
    }

    fn session_of_pane(&self, pane: &str) -> Result<String> {
        (**self).session_of_pane(pane)
    }

    fn attach_command(&self, session: &str, mode: AttachMode) -> Result<AttachPlan> {
        (**self).attach_command(session, mode)
    }

    fn env_dir_without_daemon(&self) -> Option<String> {
        (**self).env_dir_without_daemon()
    }

    fn with_client(&self, client: &str) -> Option<Arc<dyn Ops>> {
        (**self).with_client(client)
    }

    fn ensure_daemon(&self) -> Result<()> {
        (**self).ensure_daemon()
    }
}

impl<T: Ops + ?Sized> Ops for Arc<T> {
    fn create_session(&self, name: &str, env: &HashMap<String, String>) -> Result<()> {
        (**self).create_session(name, env)
    }

    fn create_session_in(
        &self,
        name: &str,
        dir: &str,
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_in(name, dir, env)
    }

    fn create_session_with_argv(
        &self,
        name: &str,
        argv: &[String],
        env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_with_argv(name, argv, env)
    }

    fn kill_session(&self, name: &str) -> Result<()> {
        (**self).kill_session(name)
    }

    fn respawn_pane(&self, session: &str) -> Result<()> {
        (**self).respawn_pane(session)
    }

    fn respawn_pane_with_env(
        &self,
        session: &str,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_env(session, extra_env)
    }

    fn respawn_pane_with_argv_and_env(
        &self,
        session: &str,
        argv: &[String],
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).respawn_pane_with_argv_and_env(session, argv, extra_env)
    }

    fn session_respawn_spec(&self, session: &str) -> Result<Option<SessionRespawnSpec>> {
        (**self).session_respawn_spec(session)
    }

    fn create_session_from_spec(
        &self,
        session: &str,
        spec: &SessionRespawnSpec,
        extra_env: &HashMap<String, String>,
    ) -> Result<()> {
        (**self).create_session_from_spec(session, spec, extra_env)
    }

    fn session_exists(&self, name: &str) -> Result<bool> {
        (**self).session_exists(name)
    }

    fn list_sessions(&self) -> Result<Vec<Session>> {
        (**self).list_sessions()
    }

    fn send_keys(&self, session: &str, text: &str) -> Result<()> {
        (**self).send_keys(session, text)
    }

    fn paste_text(&self, session: &str, text: &str) -> Result<()> {
        (**self).paste_text(session, text)
    }

    fn send_special_key(&self, session: &str, key: &str) -> Result<()> {
        (**self).send_special_key(session, key)
    }

    fn capture(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture(session, lines)
    }

    fn capture_styled(&self, session: &str, lines: i32) -> Result<String> {
        (**self).capture_styled(session, lines)
    }

    fn capture_grid(
        &self,
        session: &str,
        lines: i32,
    ) -> Result<Option<g3d_wire::CaptureGridReply>> {
        (**self).capture_grid(session, lines)
    }

    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        (**self).pane_pids()
    }

    fn namespace(&self) -> &str {
        (**self).namespace()
    }

    fn session_names(&self) -> Result<Vec<String>> {
        (**self).session_names()
    }

    fn session_env(&self, session: &str, name: &str) -> String {
        (**self).session_env(session, name)
    }

    fn session_label(&self, session: &str) -> Result<Option<String>> {
        (**self).session_label(session)
    }

    fn set_label(&self, session: &str, label: &str) -> Result<bool> {
        (**self).set_label(session, label)
    }

    fn first_pane(&self, session: &str) -> Result<PaneInfo> {
        (**self).first_pane(session)
    }

    fn session_of_pane(&self, pane: &str) -> Result<String> {
        (**self).session_of_pane(pane)
    }

    fn attach_command(&self, session: &str, mode: AttachMode) -> Result<AttachPlan> {
        (**self).attach_command(session, mode)
    }

    fn env_dir_without_daemon(&self) -> Option<String> {
        (**self).env_dir_without_daemon()
    }

    fn with_client(&self, client: &str) -> Option<Arc<dyn Ops>> {
        (**self).with_client(client)
    }

    fn ensure_daemon(&self) -> Result<()> {
        (**self).ensure_daemon()
    }
}
