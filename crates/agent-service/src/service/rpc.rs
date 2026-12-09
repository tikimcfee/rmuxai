//! Go `internal/service/rpc.go`: the bus's RPC ops, served through an
//! AgentService.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use agent_termd::input::Relay as InputRelay;
use agent_termd::screen::{Limits, Relay};
use anyhow::{Result, anyhow, bail};

use agent_backend::PermissionResponse;
use agent_base::gostd::{filepath, strconv};
use agent_base::types::resumable;
use agent_bus::{
    AgentInfo, CancelFn, CaptureRequest, CaptureResponse, CleanupRequest, CleanupResponse, Conn,
    Context, DEFAULT_RPC_TIMEOUT, DeliverResponse, FleetHost, FleetRequest, FrictionRequest,
    FrictionResponse, Handler, InputOpened, InputOwned, InputOwner, InputRequest, InputSent,
    InputSize, KeysRequest, KeysResponse, ListRequest, ListResponse, LogsRequest, LogsResponse,
    MAX_SCREEN_BYTES, MAX_SCREEN_STREAMS, MAX_STATE_REPLY, MESSAGE_LINES_KEPT, OP_CLEANUP,
    OP_FLEET, OP_LOGS, OP_RESTART, OP_RESUME, OP_REVIVE, OP_TEMPLATE, RESPONSE_APPROVE,
    RESPONSE_APPROVE_ALWAYS, RESPONSE_DENY, RespondRequest, RestartRequest, RestartResponse,
    ResumeRequest, ResumeResponse, ReviveRequest, ReviveResponse, SCREEN_IDLE, SCREEN_POLL,
    STAGE_CLOSE, STAGE_LIST, STAGE_STAGE, ScreenFrames, ScreenList, ScreenOpened, ScreenRequest,
    ScreenTerminal, ScreenView, SendRequest, SendResponse, SpawnRequest, SpawnResponse,
    SpawnTaskStatus, StageDisplay, StageRequest, StageResponse, StagedInfo, StagedTerminalInfo,
    StateEntryInfo, StateRequest, StateResponse, StatusRequest, StatusResponse, SubscribeKey,
    TaskArtifactKind, TaskReply, TaskRequest, TemplateRequest, TemplateResponse, host_of_key,
    parse_agent_ref, subject_alive, subject_view, validate_task_id, view_key_parts,
};
use agent_store::Agent;

use super::agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_UNKNOWN, AgentService, SpawnOptions, check_cwd,
};
use super::errors::remote_err;
use super::events::bus_time;
use super::held::{ErrNothingHeld, SendOptions};
use super::status::PermissionOptions;
use super::user_home_dir;

/// The logs op's logic, which lives in the CLI.
pub type LogsFn = Box<dyn Fn(&Context, LogsRequest) -> Result<LogsResponse> + Send + Sync>;
/// The resume op's logic, which lives in the CLI.
pub type ResumeFn = Box<dyn Fn(&Context, ResumeRequest) -> Result<ResumeResponse> + Send + Sync>;
/// The cleanup op's logic, which lives in the CLI.
pub type CleanupFn = Box<dyn Fn(&Context, CleanupRequest) -> Result<CleanupResponse> + Send + Sync>;
/// The revive op's logic, which lives in the CLI.
pub type ReviveFn = Box<dyn Fn(&Context, ReviveRequest) -> Result<ReviveResponse> + Send + Sync>;
/// The restart op's logic, hosted by `RestartController` in `serve_bus`.
pub type RestartFn = Box<dyn Fn(&Context, RestartRequest) -> Result<RestartResponse> + Send + Sync>;
/// The fleet op's logic, which lives in `agent-fleet`.
pub type FleetFn = Box<dyn Fn(&Context, FleetRequest) -> Result<FleetHost> + Send + Sync>;
/// The manage op's logic, which lives in the CLI.
pub type ManageFn =
    Box<dyn Fn(&Context, agent_wire::ManageRequest) -> Result<agent_wire::HostView> + Send + Sync>;
/// The roster op's logic, which lives in the CLI (over `agent-roster`).
pub type RosterFn = Box<
    dyn Fn(&Context, agent_roster::RosterRequest) -> Result<agent_roster::HostRoster> + Send + Sync,
>;
/// The template op's logic, which lives in `agent-fleet`.
pub type TemplateFn =
    Box<dyn Fn(&Context, TemplateRequest) -> Result<TemplateResponse> + Send + Sync>;
/// The index op's logic, which lives in the CLI (over `agent-index`): the
/// index's own JSON in and out.
pub type IndexFn =
    Box<dyn Fn(&Context, serde_json::Value) -> Result<serde_json::Value> + Send + Sync>;
/// Output of [`SpawnBriefFn`]: rendered markdown plus whether no store was reachable.
#[derive(Debug, Clone, Default)]
pub struct SpawnBriefOutput {
    pub markdown: String,
    pub store_unreachable: bool,
}

/// Output of [`SpawnRegisterFn`]: registration status, artifact kinds, any
/// error text, and any non-fatal warning (e.g. skipped line artifact).
#[derive(Debug, Clone, Default)]
pub struct SpawnRegisterOutput {
    pub status: SpawnTaskStatus,
    pub artifacts: Vec<TaskArtifactKind>,
    pub error: String,
    pub warning: String,
}

/// Fetches the "Assigned work" briefing section for a spawned agent
/// (`(agent_name, host, task_item) -> SpawnBriefOutput`), using 1c task routing.
pub type SpawnBriefFn = Box<dyn Fn(&str, &str, &str) -> Result<SpawnBriefOutput> + Send + Sync>;
/// Registers cleanup artifacts for a successfully spawned agent linked to a task
/// (`(agent, host, task_item, vouched_requester)`), using 1c task routing.
/// Never called on failed spawns.
pub type SpawnRegisterFn =
    Box<dyn Fn(&Agent, &str, &str, &str) -> SpawnRegisterOutput + Send + Sync>;

/// The state key that marks an agent a peer started over the bus's legacy key
/// (an older `agent`, or through an older hub): its `spawned_by` host is the
/// peer's claim, which nobody checked. Its value is that `spawned_by`, marked
/// [`agent_bus::HOST_NOT_VERIFIED`]. `spawned_by` itself stays as claimed, since
/// replies are addressed by it.
pub const STATE_KEY_SPAWNED_BY_UNVERIFIED: &str = "spawned_by_unverified";

impl AgentService {
    /// Marks `agent` with [`STATE_KEY_SPAWNED_BY_UNVERIFIED`] when `ctx`'s
    /// caller came on the legacy key and named a parent; best effort.
    pub fn mark_unverified_parent(&self, ctx: &Context, agent: &str, spawned_by: &str) {
        if spawned_by.is_empty() || !ctx.caller().is_some_and(|c| c.host.is_none()) {
            return;
        }
        if self
            .storage()
            .set_state(&agent_store::StateEntry {
                agent_name: agent.to_string(),
                key: STATE_KEY_SPAWNED_BY_UNVERIFIED.to_string(),
                value: format!("{spawned_by} {}", agent_bus::HOST_NOT_VERIFIED),
                updated_at: agent_store::Time::now(),
            })
            .is_ok()
        {
            self.publish_changed_id(agent_bus::CHANGED_STATE, agent);
        }
    }
}

/// RPCExtras serves the ops whose logic lives outside `agent-service`: what
/// `agent logs` prints, `agent resume`, `agent fleet`, and `agent template`,
/// plus per-host RPC settings.
/// The bus's own process supplies them; a `None` entry refuses its op.
#[derive(Default)]
pub struct RpcExtras {
    pub logs: Option<LogsFn>,
    pub resume: Option<ResumeFn>,
    pub cleanup: Option<CleanupFn>,
    pub revive: Option<ReviveFn>,
    pub restart: Option<RestartFn>,
    pub fleet: Option<FleetFn>,
    pub template: Option<TemplateFn>,
    pub manage: Option<ManageFn>,
    pub roster: Option<RosterFn>,
    pub index: Option<IndexFn>,
    pub spawn_brief: Option<SpawnBriefFn>,
    pub spawn_register: Option<SpawnRegisterFn>,
    /// Whether `screen` and `input` may reach non-agent termd namespaces
    /// (`rs-wall`, `default`, etc.) over the bus. `None` defaults to `true`.
    pub non_agent_namespaces: Option<bool>,
}

/// Failure bound on the one-shot `local/flush` round trip after subscribing
/// `ViewerWatcher` to `rmux/*/alive` and `rmux/*/view/*`: Zenoh's
/// `declare_subscriber().wait()` queues the declaration asynchronously to
/// `agent-busd`, and `flush_timeout` confirms the router has installed both
/// subscriptions before RPC opens begin. A timeout is non-fatal (logged by
/// `serve_bus`; opens fall back to unwatched 60s idle reaping).
const VIEWER_WATCH_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, PartialEq, Eq)]
enum WatchedHandle {
    Screen(String),
    Input(String),
}

impl WatchedHandle {
    fn key(&self) -> String {
        match self {
            Self::Screen(id) => format!("screen:{id}"),
            Self::Input(id) => format!("input:{id}"),
        }
    }
}

#[derive(Default)]
struct WatcherState {
    /// Currently live viewer tokens `(host, id)` seen on `rmux/*/view/*`.
    live_views: HashSet<(String, String)>,
    /// Open watched handles keyed by `(verified_caller_host, viewer_id)`.
    by_view: HashMap<(String, String), Vec<WatchedHandle>>,
    /// Reverse index (`screen:<id>` / `input:<id>`) for O(1) unregistration.
    by_handle: HashMap<String, (String, String)>,
}

/// Watches `rmux/*/alive` and `rmux/*/view/*` on the serving host's bus and
/// immediately reaps any watched `screen` stream or `input` session whose
/// viewer token or caller host goes away (`DELETE`).
struct ViewerWatcher {
    nc: Conn,
    state: Arc<Mutex<WatcherState>>,
    cancel: CancelFn,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ViewerWatcher {
    fn start(
        nc: Conn,
        screens: Arc<OnceLock<Relay>>,
        inputs: Arc<OnceLock<InputRelay>>,
        openers: Arc<Mutex<HashMap<String, Option<String>>>>,
    ) -> Result<Self> {
        let keys = [
            SubscribeKey::Alive(subject_alive("*")),
            SubscribeKey::Alive(subject_view("*", "*")),
        ];
        let mut sub = nc
            .subscribe_keys(&keys)
            .map_err(|e| anyhow!("subscribing to viewer liveliness: {e:#}"))?;
        nc.flush_timeout(VIEWER_WATCH_FLUSH_TIMEOUT)
            .map_err(|e| anyhow!("flushing viewer liveliness subscription: {e:#}"))?;
        let state = Arc::new(Mutex::new(WatcherState::default()));
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let st_cl = Arc::clone(&state);
        let thread = std::thread::Builder::new()
            .name("viewer-liveliness".to_string())
            .spawn(move || {
                while let Ok(msg) = sub.next_msg_ctx(&ctx) {
                    let alive_host = host_of_key(&msg.subject, "alive");
                    if !alive_host.is_empty() {
                        if msg.is_delete() {
                            let handles = {
                                let mut st = st_cl.lock().unwrap();
                                st.live_views.retain(|(h, _)| h != alive_host);
                                let keys_to_drop: Vec<(String, String)> = st
                                    .by_view
                                    .keys()
                                    .filter(|(h, _)| h == alive_host)
                                    .cloned()
                                    .collect();
                                let mut drained = Vec::new();
                                for k in keys_to_drop {
                                    if let Some(hs) = st.by_view.remove(&k) {
                                        for h in hs {
                                            st.by_handle.remove(&h.key());
                                            drained.push(h);
                                        }
                                    }
                                }
                                drained
                            };
                            reap_handles(&screens, &inputs, &openers, handles, "host offline");
                        }
                        continue;
                    }
                    if let Some((host, id)) = view_key_parts(&msg.subject) {
                        let key = (host.to_string(), id.to_string());
                        if msg.is_delete() {
                            let handles = {
                                let mut st = st_cl.lock().unwrap();
                                st.live_views.remove(&key);
                                let hs = st.by_view.remove(&key).unwrap_or_default();
                                for h in &hs {
                                    st.by_handle.remove(&h.key());
                                }
                                hs
                            };
                            reap_handles(
                                &screens,
                                &inputs,
                                &openers,
                                handles,
                                "viewer disconnected",
                            );
                        } else {
                            st_cl.lock().unwrap().live_views.insert(key);
                        }
                    }
                }
                let _ = sub.unsubscribe();
            })
            .map_err(|e| anyhow!("starting viewer liveliness thread: {e}"))?;
        Ok(Self {
            nc,
            state,
            cancel,
            thread: Mutex::new(Some(thread)),
        })
    }

    fn is_known_live(&self, caller: &str, viewer: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .live_views
            .contains(&(caller.to_string(), viewer.to_string()))
    }

    /// Reports whether `rmux/<caller>/view/<viewer>` is currently live on the
    /// bus (zero sleeps; asks Zenoh liveliness once when not yet in
    /// `live_views`). Returns `false` if unseen (e.g., an older hub without
    /// `view/*` in its ACL dropped the token, or another host holds that id).
    fn is_live_at_open(&self, caller: &str, viewer: &str) -> bool {
        if self.is_known_live(caller, viewer) {
            return true;
        }
        let key = subject_view(caller, viewer);
        self.nc
            .alive_now(&key, DEFAULT_RPC_TIMEOUT)
            .is_ok_and(|held| !held.is_empty())
    }

    /// Registers `handle` under `(caller, viewer)` and confirms no `DELETE`
    /// raced while the stream/session was opening. Returns `Ok(true)` if
    /// registered and live, or `Ok(false)` if the token dropped before/during
    /// registration (in which case the caller must close the handle).
    fn register_and_verify(
        &self,
        caller: &str,
        viewer: &str,
        handle: WatchedHandle,
    ) -> Result<bool> {
        let key = (caller.to_string(), viewer.to_string());
        let hkey = handle.key();
        let known_live = {
            let mut st = self.state.lock().unwrap();
            st.by_view.entry(key.clone()).or_default().push(handle);
            st.by_handle.insert(hkey.clone(), key.clone());
            st.live_views.contains(&key)
        };
        if known_live {
            return Ok(true);
        }
        // Token wasn't in our live set (either its PUT hasn't arrived yet or a
        // DELETE raced before our insert): confirm via liveliness get, then
        // verify our handle wasn't reaped while the get ran.
        let subject = subject_view(caller, viewer);
        let held = self
            .nc
            .alive_now(&subject, DEFAULT_RPC_TIMEOUT)
            .unwrap_or_default();
        let mut st = self.state.lock().unwrap();
        if held.is_empty() || !st.by_handle.contains_key(&hkey) {
            Self::remove_locked(&mut st, &hkey);
            return Ok(false);
        }
        Ok(true)
    }

    fn unregister(&self, hkey: &str) {
        let mut st = self.state.lock().unwrap();
        Self::remove_locked(&mut st, hkey);
    }

    fn remove_locked(st: &mut WatcherState, hkey: &str) {
        let Some(key) = st.by_handle.remove(hkey) else {
            return;
        };
        if let Some(list) = st.by_view.get_mut(&key) {
            list.retain(|h| h.key() != hkey);
            if list.is_empty() {
                st.by_view.remove(&key);
            }
        }
    }

    fn watched_count(&self) -> usize {
        self.state.lock().unwrap().by_handle.len()
    }

    fn stop(&self) {
        self.cancel.cancel();
        if let Some(h) = self.thread.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

fn reap_handles(
    screens: &OnceLock<Relay>,
    inputs: &OnceLock<InputRelay>,
    openers: &Mutex<HashMap<String, Option<String>>>,
    handles: Vec<WatchedHandle>,
    why: &str,
) {
    if handles.is_empty() {
        return;
    }
    {
        let mut op = openers.lock().unwrap();
        for h in &handles {
            op.remove(&h.key());
        }
    }
    // Close screen streams first (instant: wakes poll and drops Unix socket),
    // then input sessions (which unsubscribe / restore any take).
    if let Some(r) = screens.get() {
        for h in &handles {
            if let WatchedHandle::Screen(id) = h {
                r.close(id);
            }
        }
    }
    if let Some(r) = inputs.get() {
        for h in &handles {
            if let WatchedHandle::Input(id) = h {
                r.close_with_reason(id, why);
            }
        }
    }
}

/// rpcHandler serves bus RPC ops through an AgentService.
pub struct RpcHandler {
    s: Arc<AgentService>,
    x: RpcExtras,
    /// The `screen` op's streams, made at the first `open`.
    screens: Arc<OnceLock<Relay>>,
    /// The `input` op's sessions, made at the first `open`.
    inputs: Arc<OnceLock<InputRelay>>,
    /// Which host opened each `screen` stream and `input` session (`None`: a
    /// caller on the legacy key, or with no bus), keyed `screen:<id>` and
    /// `input:<id>`: their ids are no bearer tokens, so follow-ups are taken
    /// only from that host ([`RpcHandler::check_opener`]).
    openers: Arc<Mutex<HashMap<String, Option<String>>>>,
    /// Liveliness watcher for `rmux/*/alive` and `rmux/*/view/*`, started by
    /// [`RpcHandler::watch_bus`] when serving over a bus.
    watcher: Arc<OnceLock<ViewerWatcher>>,
}

impl Drop for RpcHandler {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The host `ctx`'s caller is verified as, if any.
fn caller_host(ctx: &Context) -> Option<String> {
    ctx.caller().and_then(|c| c.host.clone())
}

impl RpcHandler {
    /// Starts watching `rmux/*/alive` and `rmux/*/view/*` on `nc` so watched
    /// `screen` streams and `input` sessions are reaped immediately on DELETE.
    pub fn watch_bus(&self, nc: Conn) -> Result<()> {
        if self.watcher.get().is_some() {
            return Ok(());
        }
        let w = ViewerWatcher::start(
            nc,
            Arc::clone(&self.screens),
            Arc::clone(&self.inputs),
            Arc::clone(&self.openers),
        )?;
        if let Err(extra) = self.watcher.set(w) {
            extra.stop();
        }
        Ok(())
    }

    /// Stops the liveliness watcher (if started) and closes every open
    /// `screen` stream and `input` session cleanly. Safe to call repeatedly.
    pub fn stop(&self) {
        if let Some(w) = self.watcher.get() {
            w.stop();
        }
        if let Some(r) = self.screens.get() {
            r.close_all();
        }
        if let Some(r) = self.inputs.get() {
            r.close_all("bus stopped");
        }
    }

    /// Number of currently tracked watched handles (for integration tests).
    #[doc(hidden)]
    pub fn watched_handle_count(&self) -> usize {
        self.watcher.get().map_or(0, ViewerWatcher::watched_count)
    }

    fn serve_non_agent_namespaces(&self) -> bool {
        self.x.non_agent_namespaces.unwrap_or(true)
    }

    fn agents_namespace(&self) -> &str {
        self.s.agent_namespace()
    }

    fn check_namespace_allowed(&self, ns: &str) -> Result<()> {
        if self.serve_non_agent_namespaces() || ns == self.agents_namespace() {
            return Ok(());
        }
        bail!(
            "refused: this host doesn't serve non-agent namespace {} over the bus (enable with: agent bus restart --non-agent-namespaces on)",
            strconv::quote(ns)
        );
    }

    /// Records that `ctx`'s caller opened `key` (`screen:<id>`, `input:<id>`),
    /// first forgetting the streams and sessions their relays have closed.
    fn remember_opener(&self, ctx: &Context, key: String) {
        let mut openers = self.openers.lock().unwrap();
        openers.retain(|k, _| match k.split_once(':') {
            Some(("screen", id)) => self.screens.get().is_some_and(|r| r.has(id)),
            Some(("input", id)) => self.inputs.get().is_some_and(|r| r.has(id)),
            _ => false,
        });
        openers.insert(key, caller_host(ctx));
    }

    /// Refuses a follow-up on `key` from another host than the one that opened
    /// it (a legacy opener's only from legacy callers). One this handler never
    /// opened is left to the relay, which says it isn't open.
    fn check_opener(&self, ctx: &Context, key: &str) -> Result<()> {
        let openers = self.openers.lock().unwrap();
        let Some(opener) = openers.get(key) else {
            return Ok(());
        };
        let caller = caller_host(ctx);
        let same = match (opener, &caller) {
            (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            let (what, id) = key.split_once(':').unwrap_or(("stream", key));
            let shown = |h: &Option<String>| {
                h.clone()
                    .unwrap_or_else(|| agent_bus::HOST_NOT_VERIFIED.to_string())
            };
            bail!(
                "{what} {id} belongs to the host that opened it ({}), not {}",
                shown(opener),
                shown(&caller)
            );
        }
        Ok(())
    }

    /// Resolves `(caller, viewer_watcher)` when a request names a `viewer`
    /// token, strictly using the bus's verified caller host (never a request
    /// field). Returns `None` (falling back to unwatched 60s idle reaping with
    /// `watched: false`) when no viewer was named, when the caller host was
    /// not verified (e.g. legacy key through an older hub), when the watcher
    /// is not running, or when `rmux/<caller>/view/<viewer>` is not seen live
    /// at open (e.g. an older hub dropped `view/*` tokens, or only another
    /// host declared that id).
    fn prepare_viewer_watch(
        &self,
        ctx: &Context,
        viewer: &str,
    ) -> Option<(String, &ViewerWatcher)> {
        if viewer.is_empty() {
            return None;
        }
        let caller = caller_host(ctx)?;
        let watcher = self.watcher.get()?;
        if !watcher.is_live_at_open(&caller, viewer) {
            return None;
        }
        Some((caller, watcher))
    }
}

/// NewRPCHandler returns an agent_bus::Handler that runs each op on s, the
/// same way the CLI does for a local agent. It serves no logs or resume:
/// new_rpc_handler_with does.
pub fn new_rpc_handler(s: Arc<AgentService>) -> RpcHandler {
    new_rpc_handler_with(s, RpcExtras::default())
}

/// NewRPCHandlerWith is new_rpc_handler, serving logs, resume, fleet and
/// template through x.
pub fn new_rpc_handler_with(s: Arc<AgentService>, x: RpcExtras) -> RpcHandler {
    RpcHandler {
        s,
        x,
        screens: Arc::new(OnceLock::new()),
        inputs: Arc::new(OnceLock::new()),
        openers: Arc::new(Mutex::new(HashMap::new())),
        watcher: Arc::new(OnceLock::new()),
    }
}

/// The bus's bounds for `screen` streams.
pub fn screen_limits() -> Limits {
    Limits {
        max_streams: MAX_SCREEN_STREAMS,
        idle: SCREEN_IDLE,
        poll: SCREEN_POLL,
        max_bytes: MAX_SCREEN_BYTES,
    }
}

impl RpcHandler {
    fn screens(&self) -> &Relay {
        self.screens.get_or_init(|| Relay::new(screen_limits()))
    }

    fn inputs(&self) -> &InputRelay {
        self.inputs.get_or_init(|| {
            let watcher = Arc::clone(&self.watcher);
            let openers = Arc::clone(&self.openers);
            super::input::input_relay_with_close(&self.s, move |session_id| {
                let key = format!("input:{session_id}");
                if let Some(w) = watcher.get() {
                    w.unregister(&key);
                }
                openers.lock().unwrap().remove(&key);
            })
        })
    }
}

fn input_sized(s: agent_termd::input::Sized) -> InputSize {
    InputSize {
        cols: s.cols,
        rows: s.rows,
        generation: s.generation,
        conn: s.conn,
        owner_seq: s.owner_seq,
        ..Default::default()
    }
}

/// The viewer device name for `HELLO.client` (`rmuxai-screen/<device>`,
/// `rmuxai-input/<device>`): the bus-verified caller host when available, else
/// the literal `"unverified"` (never caller-supplied `from`, and never this
/// serving host's own name).
fn caller_device(ctx: &Context) -> &str {
    ctx.caller()
        .and_then(|c| c.host.as_deref())
        .filter(|h| !h.is_empty())
        .unwrap_or("unverified")
}

/// A side of a take's size: 0 keeps it.
fn side(n: u16) -> Option<u16> {
    (n > 0).then_some(n)
}

impl Handler for RpcHandler {
    fn logs(&self, ctx: &Context, req: LogsRequest) -> Result<LogsResponse> {
        let Some(logs) = &self.x.logs else {
            bail!("this host's bus doesn't serve {OP_LOGS}");
        };
        logs(ctx, req).map_err(remote_err)
    }

    fn resume(&self, ctx: &Context, req: ResumeRequest) -> Result<ResumeResponse> {
        let Some(resume) = &self.x.resume else {
            bail!("this host's bus doesn't serve {OP_RESUME}");
        };
        resume(ctx, req).map_err(remote_err)
    }

    fn cleanup(&self, ctx: &Context, req: CleanupRequest) -> Result<CleanupResponse> {
        let Some(cleanup) = &self.x.cleanup else {
            bail!("this host's bus doesn't serve {OP_CLEANUP}");
        };
        cleanup(ctx, req).map_err(remote_err)
    }

    fn revive(&self, ctx: &Context, req: ReviveRequest) -> Result<ReviveResponse> {
        let Some(revive) = &self.x.revive else {
            bail!("this host's bus doesn't serve {OP_REVIVE}");
        };
        revive(ctx, req).map_err(remote_err)
    }

    fn restart(&self, ctx: &Context, req: RestartRequest) -> Result<RestartResponse> {
        let Some(restart) = &self.x.restart else {
            bail!("this host's bus doesn't serve {OP_RESTART}");
        };
        restart(ctx, req).map_err(remote_err)
    }

    fn fleet(&self, ctx: &Context, req: FleetRequest) -> Result<FleetHost> {
        let Some(fleet) = &self.x.fleet else {
            bail!("this host's bus doesn't serve {OP_FLEET}");
        };
        fleet(ctx, req).map_err(remote_err)
    }

    fn template(&self, ctx: &Context, req: TemplateRequest) -> Result<TemplateResponse> {
        let Some(template) = &self.x.template else {
            bail!("this host's bus doesn't serve {OP_TEMPLATE}");
        };
        template(ctx, req).map_err(remote_err)
    }

    fn manage(
        &self,
        ctx: &Context,
        req: agent_wire::ManageRequest,
    ) -> Result<agent_wire::HostView> {
        let Some(manage) = &self.x.manage else {
            bail!("this host's bus doesn't serve {}", agent_bus::OP_MANAGE);
        };
        manage(ctx, req).map_err(remote_err)
    }

    fn roster(
        &self,
        ctx: &Context,
        req: agent_roster::RosterRequest,
    ) -> Result<agent_roster::HostRoster> {
        let Some(roster) = &self.x.roster else {
            bail!("this host's bus doesn't serve {}", agent_bus::OP_ROSTER);
        };
        roster(ctx, req).map_err(remote_err)
    }

    fn index(&self, ctx: &Context, req: serde_json::Value) -> Result<serde_json::Value> {
        let Some(index) = &self.x.index else {
            bail!("this host's bus doesn't serve {}", agent_bus::OP_INDEX);
        };
        index(ctx, req).map_err(remote_err)
    }

    fn list(&self, _ctx: &Context, req: ListRequest) -> Result<ListResponse> {
        let agents = self.s.list()?;
        let mut resp = ListResponse {
            agents: Vec::with_capacity(agents.len()),
            agent_binary: self.s.cfg.agent_binary.clone(),
            attach_flags: agent_bus::ATTACH_FLAGS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            // Only when asked (agent export); unreadable: absent, so a reader
            // takes it as unknown, not none.
            messages: if req.messages {
                self.s.message_lines(MESSAGE_LINES_KEPT).ok()
            } else {
                None
            },
        };
        for a in &agents {
            resp.agents.push(self.s.agent_info(a));
        }
        Ok(resp)
    }

    fn status(&self, _ctx: &Context, req: StatusRequest) -> Result<StatusResponse> {
        let info = self.s.status_info(&req.agent).map_err(remote_err)?;
        Ok(StatusResponse {
            status: info.status.to_string(),
            end_reason: info.end_reason.as_str().to_string(),
            source: info.source,
            event: info.event,
            detail: info.detail,
            tool: info.tool,
            updated_at: bus_time(&info.updated_at),
            tool_input: info.tool_input,

            reported_status: info.reported_status.to_string(),
            reported_at: bus_time(&info.reported_at),
            sent_at: bus_time(&info.sent_at),
            turn_at: bus_time(&info.turn_at),
            held: info.held as i64,
            model: info.model,
            effort: info.effort,
        })
    }

    fn screen_open(&self, ctx: &Context, req: ScreenRequest) -> Result<ScreenOpened> {
        let (ns, id) = if !req.agent.is_empty() {
            self.s.screen_target(&req.agent).map_err(remote_err)?
        } else {
            self.check_namespace_allowed(&req.ns)?;
            (req.ns.clone(), req.terminal.clone())
        };
        let device = caller_device(ctx);
        let watch = self.prepare_viewer_watch(ctx, &req.viewer);
        let o = if watch.is_some() {
            self.screens()
                .open_watched_for(&ns, &id, req.history_rows, device)?
        } else {
            self.screens()
                .open_for(&ns, &id, req.history_rows, device)?
        };
        let watched = if let Some((caller, watcher)) = watch {
            let ok = watcher.register_and_verify(
                &caller,
                &req.viewer,
                WatchedHandle::Screen(o.stream.clone()),
            )?;
            if !ok {
                self.screens().close(&o.stream);
                bail!(
                    "viewer token {} is no longer live",
                    subject_view(&caller, &req.viewer)
                );
            }
            true
        } else {
            false
        };
        self.remember_opener(ctx, format!("screen:{}", o.stream));
        Ok(ScreenOpened {
            stream: o.stream,
            handle: o.handle,
            cols: o.cols,
            rows: o.rows,
            seq: o.seq,
            instance: o.instance,
            generation: o.generation,
            watched,
        })
    }

    fn screen_next(&self, ctx: &Context, req: ScreenRequest) -> Result<ScreenFrames> {
        let key = format!("screen:{}", req.stream);
        self.check_opener(ctx, &key)?;
        let screens = self.screens().clone();
        let stream = req.stream.clone();
        let _wake = ctx.on_done(move || screens.wake(&stream));
        let res = self
            .screens()
            .next(&req.stream, req.max_bytes, &|| ctx.is_done());
        let p = match res {
            Ok(p) => p,
            Err(e) => {
                // Only unregister when the relay actually dropped the stream
                // (never on transient errors such as "already has a pull waiting").
                if !self.screens().has(&req.stream) {
                    if let Some(w) = self.watcher.get() {
                        w.unregister(&key);
                    }
                    self.openers.lock().unwrap().remove(&key);
                }
                return Err(e);
            }
        };
        // A reply the bus can't carry would be dropped on the way: fail the
        // stream, saying why, rather than leave the viewer a gap.
        let most = agent_bus::zconfig::MAX_MESSAGE_SIZE as usize - (64 << 10);
        if p.frames.len() > most {
            self.screens().close(&req.stream);
            if let Some(w) = self.watcher.get() {
                w.unregister(&key);
            }
            self.openers.lock().unwrap().remove(&key);
            bail!(
                "a termd frame of {} bytes is more than the bus carries ({} bytes): the stream is closed",
                p.frames.len(),
                most
            );
        }
        if p.closed || !self.screens().has(&req.stream) {
            if let Some(w) = self.watcher.get() {
                w.unregister(&key);
            }
            self.openers.lock().unwrap().remove(&key);
        }
        Ok(ScreenFrames {
            frames: p.frames,
            seq: p.seq,
            lagged: p.lagged,
            closed: p.closed,
            generation: p.generation,
        })
    }

    fn screen_view(&self, ctx: &Context, req: ScreenRequest) -> Result<ScreenView> {
        self.check_opener(ctx, &format!("screen:{}", req.stream))?;
        let v = self.screens().view(&req.stream, req.delta, req.live)?;
        Ok(ScreenView {
            offset: v.offset,
            max: v.max,
        })
    }

    fn screen_repaint(&self, ctx: &Context, req: ScreenRequest) -> Result<()> {
        self.check_opener(ctx, &format!("screen:{}", req.stream))?;
        self.screens().repaint(&req.stream, req.history_rows)
    }

    fn screen_list(&self, _ctx: &Context, req: ScreenRequest) -> Result<ScreenList> {
        let items = agent_termd::screen::list_terminals(
            &req.ns,
            self.serve_non_agent_namespaces(),
            self.agents_namespace(),
        )?;
        Ok(ScreenList {
            terminals: items
                .into_iter()
                .map(|t| ScreenTerminal {
                    ns: t.ns,
                    id: t.id,
                    handle: t.handle,
                    title: t.title,
                    cwd: t.cwd,
                    cols: t.cols,
                    rows: t.rows,
                    created_at: t.created_at,
                    instance: t.instance,
                    generation: t.generation,
                })
                .collect(),
        })
    }

    fn screen_close(&self, ctx: &Context, req: ScreenRequest) -> Result<()> {
        let key = format!("screen:{}", req.stream);
        self.check_opener(ctx, &key)?;
        if let Some(w) = self.watcher.get() {
            w.unregister(&key);
        }
        if let Some(r) = self.screens.get() {
            r.close(&req.stream);
        }
        Ok(())
    }

    fn input_open(&self, ctx: &Context, req: InputRequest) -> Result<InputOpened> {
        // Who asks (its host the one the bus verified): it goes in the
        // command log only, and grants nothing.
        let from = agent_base::util::sanitize_terminal(&req.from);
        let (ns, id, label) = if !req.agent.is_empty() {
            let (ns, id) = self.s.screen_target(&req.agent).map_err(remote_err)?;
            (ns, id, req.agent.clone())
        } else {
            self.check_namespace_allowed(&req.ns)?;
            (
                req.ns.clone(),
                req.terminal.clone(),
                format!("{}/{}", req.ns, req.terminal),
            )
        };
        let device = caller_device(ctx);
        let watch = self.prepare_viewer_watch(ctx, &req.viewer);
        let viewport = req.viewport.map(|v| agent_termd::input::Size {
            cols: v.cols,
            rows: v.rows,
        });
        let o = super::input::open_input_target(
            &self.s,
            self.inputs(),
            &ns,
            &id,
            &label,
            &from,
            device,
            viewport,
            watch.is_some(),
        )
        .map_err(remote_err)?;
        let watched = if let Some((caller, watcher)) = watch {
            let ok = watcher.register_and_verify(
                &caller,
                &req.viewer,
                WatchedHandle::Input(o.session.clone()),
            )?;
            if !ok {
                self.inputs()
                    .close_with_reason(&o.session, "viewer disconnected");
                bail!(
                    "viewer token {} is no longer live",
                    subject_view(&caller, &req.viewer)
                );
            }
            true
        } else {
            false
        };
        self.remember_opener(ctx, format!("input:{}", o.session));
        Ok(InputOpened {
            session: o.session,
            handle: o.handle,
            cols: o.cols,
            rows: o.rows,
            instance: o.instance,
            generation: o.generation,
            watched,
            lease_recall: o.lease_recall,
            conn: o.conn,
            owner_seq: o.owner_seq,
        })
    }

    fn input_send(&self, ctx: &Context, req: InputRequest) -> Result<InputSent> {
        self.check_opener(ctx, &format!("input:{}", req.session))?;
        let items = super::input::input_items(&req.items)?;
        let s = self.inputs().send(&req.session, req.seq, items)?;
        Ok(super::input::input_sent(s))
    }

    fn input_take(&self, ctx: &Context, req: InputRequest) -> Result<InputSize> {
        self.check_opener(ctx, &format!("input:{}", req.session))?;
        let if_vacant = req.if_vacant.unwrap_or(!req.force);
        let transient = req.transient.unwrap_or(true);
        let lease = (!req.lease.is_empty()).then_some(req.lease);
        let opts = agent_termd::input::TakeOptions {
            cols: side(req.cols),
            rows: side(req.rows),
            if_vacant,
            transient,
            lease,
            recall: req.recall,
        };
        match self.inputs().take_with(&req.session, opts)? {
            agent_termd::input::TakeOutcome::Taken(t) => Ok(InputSize {
                cols: t.cols,
                rows: t.rows,
                transient: t.transient,
                generation: t.generation,
                lease: t.lease.unwrap_or_default(),
                owned: None,
                conn: t.conn,
                owner_seq: t.owner_seq,
            }),
            agent_termd::input::TakeOutcome::Owned { message, owner } => {
                if req.if_vacant.is_some() {
                    Ok(InputSize {
                        owned: Some(InputOwned {
                            message,
                            owner: owner.map(|o| InputOwner {
                                conn: o.conn,
                                client: o.client,
                                transient: o.transient,
                            }),
                        }),
                        ..Default::default()
                    })
                } else if message.contains(agent_termd::input::OWNED) {
                    bail!("{message}")
                } else {
                    bail!("{}: {message}", agent_termd::input::OWNED)
                }
            }
        }
    }

    fn input_resize(&self, ctx: &Context, req: InputRequest) -> Result<InputSize> {
        self.check_opener(ctx, &format!("input:{}", req.session))?;
        self.inputs()
            .resize_with(&req.session, req.cols, req.rows)
            .map(input_sized)
    }

    fn input_release(&self, ctx: &Context, req: InputRequest) -> Result<InputSize> {
        self.check_opener(ctx, &format!("input:{}", req.session))?;
        let restore = req.restore.map(|r| agent_termd::input::Size {
            cols: r.cols,
            rows: r.rows,
        });
        self.inputs()
            .release_with(&req.session, restore)
            .map(input_sized)
    }

    fn input_viewport(&self, ctx: &Context, req: InputRequest) -> Result<()> {
        self.check_opener(ctx, &format!("input:{}", req.session))?;
        self.inputs().viewport(&req.session, req.cols, req.rows)
    }

    fn input_close(&self, ctx: &Context, req: InputRequest) -> Result<()> {
        let key = format!("input:{}", req.session);
        self.check_opener(ctx, &key)?;
        if let Some(w) = self.watcher.get() {
            w.unregister(&key);
        }
        if let Some(r) = self.inputs.get() {
            r.close(&req.session);
        }
        Ok(())
    }

    fn capture(&self, _ctx: &Context, req: CaptureRequest) -> Result<CaptureResponse> {
        // The asker draws cells itself; an asker that predates grid capture gets text (with
        // --raw, SGR drawn here from the cells: no escape sequence the program wrote).
        if req.grid
            && let Some(g) = self
                .s
                .capture_grid(&req.agent, req.lines as i32)
                .map_err(remote_err)?
        {
            return Ok(CaptureResponse {
                output: String::new(),
                grid: Some(g),
            });
        }
        let out = self
            .s
            .capture(&req.agent, req.lines as i32, req.raw)
            .map_err(remote_err)?;
        Ok(CaptureResponse {
            output: out,
            grid: None,
        })
    }

    fn send(&self, ctx: &Context, req: SendRequest) -> Result<Option<SendResponse>> {
        let inferred = sender_from_message(&req.message);
        let from = if !req.from.is_empty() {
            // Never let a remote agent spoof `from = "user"` to bypass
            // `check_can_interrupt` when the message header names an agent.
            if req.from == "user" && inferred != "user" && inferred != "remote" {
                inferred
            } else {
                req.from.clone()
            }
        } else {
            inferred
        };
        // The host it came from: the one the bus verified (its tag already
        // names it), else as the tag or sender says, marked unverified when
        // it came on the legacy key (export's message lines show it so).
        let origin = match ctx.caller() {
            Some(agent_bus::Caller {
                host: Some(verified),
            }) => verified.clone(),
            Some(agent_bus::Caller { host: None }) => format!(
                "{} {}",
                sender_host(&req.message, &from),
                agent_bus::HOST_NOT_VERIFIED
            ),
            None => sender_host(&req.message, &from),
        };
        let res = self
            .s
            .send(
                ctx,
                &req.agent,
                &req.message,
                SendOptions {
                    now: req.now,
                    from,
                    urgency: req.urgency,
                    replace: req.replace,
                    supersede: req.supersede,
                    topic: req.topic,
                    origin,
                },
            )
            .map_err(remote_err)?;
        Ok(Some(SendResponse {
            status: res.status.to_string(),
            detail: res.detail,
            held: res.held,
            held_count: res.held_count as i64,
            held_until: res.held_until,
            typed: res.typed as i64,

            input_blocked: res.input_blocked,
            unchecked: res.unchecked,
            message_id: res.message_id,
            superseded_ids: res.superseded_ids,
            already_delivered_id: res.already_delivered_id,
            already_delivered_via: res.already_delivered_via,
            interrupted: res.interrupted,
        }))
    }

    fn respond(&self, _ctx: &Context, req: RespondRequest) -> Result<()> {
        let resp = parse_permission_response(&req.response)?;
        self.s
            .respond_permission(
                &req.agent,
                resp,
                PermissionOptions {
                    force: req.force,
                    expect_tool: req.expect_tool,
                },
            )
            .map(|_| ())
            .map_err(remote_err)
    }

    /// Deliver types the messages held for an agent here, for another host's
    /// agent deliver name@host: what agent deliver does here.
    fn deliver(&self, ctx: &Context, req: RespondRequest) -> Result<DeliverResponse> {
        match self.s.deliver_now(ctx, &req.agent) {
            Err(e) if e.downcast_ref::<ErrNothingHeld>().is_some() => {
                Ok(DeliverResponse::default())
            }
            Err(e) => Err(remote_err(e)),
            Ok(res) => Ok(DeliverResponse {
                typed: res.typed as i64,
                held: res.held as i64,
                status: res.status.to_string(),
            }),
        }
    }

    fn keys(&self, _ctx: &Context, req: KeysRequest) -> Result<()> {
        self.s
            .keys(&req.agent, &req.text, &req.key)
            .map_err(remote_err)
    }

    fn keys_terminal(&self, _ctx: &Context, req: KeysRequest) -> Result<KeysResponse> {
        self.s
            .keys_terminal(&req.ns, &req.terminal, &req.text, req.enter)
            .map_err(remote_err)
    }

    fn friction(&self, _ctx: &Context, req: FrictionRequest) -> Result<FrictionResponse> {
        self.s.serve_friction(&req)
    }

    fn tasks(&self, ctx: &Context, req: TaskRequest) -> Result<TaskReply> {
        let caller = super::tasks::TaskCaller::from_bus(ctx.caller(), &req);
        tasks_rpc_result(self.s.tasks(&caller, req))
    }

    fn practice(
        &self,
        _ctx: &Context,
        req: agent_bus::PracticeRequest,
    ) -> Result<agent_bus::PracticeReply> {
        let dir = self.s.data_dir();
        if dir.is_empty() {
            anyhow::bail!("this host has no practice data directory");
        }
        match req.action {
            agent_bus::PracticeAction::Meta => {
                let meta = agent_practice::snapshot::load_active_meta(&dir)
                    .map(|m| super::practice_wire::practice_meta_from_snapshot(&m));
                Ok(agent_bus::PracticeReply::Meta(meta))
            }
            agent_bus::PracticeAction::Bundle { expected_ver } => {
                let Some(bundle) = agent_practice::snapshot::export_active_bundle(&dir)? else {
                    anyhow::bail!("no practice snapshot published on this host");
                };
                if expected_ver > 0 && bundle.meta.practice_ver < expected_ver {
                    anyhow::bail!(
                        "requested practice v{expected_ver}, host is at v{}",
                        bundle.meta.practice_ver
                    );
                }
                let wire = super::practice_wire::practice_bundle_from_snapshot(&bundle)?;
                Ok(agent_bus::PracticeReply::Bundle(wire))
            }
        }
    }

    fn stage(&self, ctx: &Context, req: StageRequest) -> Result<StageResponse> {
        self.s.stage_remote(&req, ctx.caller()).map_err(remote_err)
    }

    /// State answers another host's agent state get|list name@host: what the
    /// local command reads, each value redacted (agent_dream::scrub::redact,
    /// as agent logs --scrub reads transcripts), cut to fit a bus message.
    fn state(&self, _ctx: &Context, req: StateRequest) -> Result<StateResponse> {
        self.s
            .agent(&req.agent)
            .map_err(remote_err)
            .map_err(|e| e.context("state belongs to an agent record"))?;
        let store = self.s.storage();
        let mut resp = StateResponse::default();
        let entries = if req.key.is_empty() {
            store.list_state(&req.agent)?
        } else {
            match store.get_state(&req.agent, &req.key)? {
                Some(e) => vec![e],
                None => {
                    resp.keys = store
                        .list_state(&req.agent)?
                        .into_iter()
                        .map(|e| e.key)
                        .collect();
                    Vec::new()
                }
            }
        };
        for e in entries {
            let value = agent_dream::scrub::redact(&e.value);
            if value != e.value {
                resp.redacted.push(e.key.clone());
            }
            resp.entries.push(StateEntryInfo {
                key: e.key,
                value,
                updated_at: bus_time(&e.updated_at),
            });
        }
        fit_state(&mut resp, MAX_STATE_REPLY);
        Ok(resp)
    }

    /// Spawn starts an agent for another host's agent spawn name@host. The
    /// request has no --skip-permissions, --trust-workspace or --resume: a peer
    /// starts an agent on the permission settings of the directory it names, on
    /// a backend this host knows (built in, or the bus's own --backend-config).
    /// Paths are this host's; with no Cwd the agent
    /// starts in the home directory of the user the bus runs as, since the
    /// bus's own working directory is wherever it happened to be started.
    fn spawn(&self, ctx: &Context, req: SpawnRequest) -> Result<SpawnResponse> {
        if let Ok(r) = parse_agent_ref(&req.spawned_by)
            // A former name of this host, or another spelling of its name,
            // is this host too.
            && agent_bus::canonical_host(self.s.cfg.bus_dir(), &self.s.cfg.host, &r.host)
                .eq_ignore_ascii_case(&self.s.cfg.host)
        {
            bail!(
                "spawned_by {} names an agent on this host ({}), but the spawn came over the bus",
                req.spawned_by,
                self.s.cfg.host
            );
        }
        let mut cwd = req.cwd.clone();
        if cwd.is_empty() {
            cwd = user_home_dir().map_err(|e| {
                anyhow!("no working directory given, and no home directory to start in: {e:#}")
            })?;
        }
        check_cwd(&cwd)?;
        let mut task_file = req.task_file.clone();
        if !task_file.is_empty() && !filepath::is_abs(&task_file) {
            task_file = filepath::join(&[cwd.as_str(), task_file.as_str()]);
        }
        // What a local spawn checks before it starts anything (the Go
        // checked none of it for a peer's spawn).
        if !req.task_content.is_empty() && !req.task_file.is_empty() {
            bail!(
                "cannot specify both --brief and positional [task-file] {}",
                strconv::quote(&req.task_file)
            );
        }
        if req.backend == "shell" && (!req.task_content.is_empty() || !req.task_file.is_empty()) {
            bail!(
                "backend \"shell\" does not take an initial --brief or [task-file]; use agent send or agent keys after spawning"
            );
        }
        if !req.task_file.is_empty() {
            check_task_file(&req.agent, &req.task_file, &task_file)?;
        }
        let task_item = req.task_item.trim().to_string();
        if !task_item.is_empty() {
            validate_task_id(&task_item).map_err(remote_err)?;
        }
        let spawn_host = agent_bus::identity_host(self.s.cfg.bus_dir())
            .unwrap_or_else(|| self.s.cfg.host.clone());
        let backend_has_instructions = self
            .s
            .backends()
            .create_provider(&req.backend, Default::default())
            .is_ok_and(|p| p.as_instructions_provider().is_some());
        let brief_out = if (backend_has_instructions || !task_item.is_empty())
            && let Some(brief_fn) = &self.x.spawn_brief
        {
            brief_fn(&req.agent, &spawn_host, &task_item).map_err(remote_err)?
        } else {
            SpawnBriefOutput::default()
        };
        let agent = self.s.spawn(
            ctx,
            SpawnOptions {
                name: req.agent.clone(),
                backend: req.backend.clone(),
                task_file: task_file.clone(),
                task_content: req.task_content.clone(),
                spawned_by: req.spawned_by.clone(),
                cwd,
                model: req.model.clone(),
                effort: req.effort.clone(),
                assigned_work: brief_out.markdown,
                ..Default::default()
            },
        )?;
        self.s
            .mark_unverified_parent(ctx, &agent.name, &agent.spawned_by);
        // Compute vouched requester provenance for artifact `created_by`:
        // only trust `req.spawned_by` when `caller_host(ctx)` is bus-verified
        // (`run_spawn` already vouched non-empty `req.spawned_by` to `<agent>@<caller_host>`).
        let vouched_requester = match caller_host(ctx) {
            Some(ch) => {
                if !req.spawned_by.is_empty() {
                    req.spawned_by.clone()
                } else {
                    format!("person@{ch}")
                }
            }
            None => String::new(),
        };
        let reg_out = if !task_item.is_empty() {
            if brief_out.store_unreachable {
                SpawnRegisterOutput {
                    status: SpawnTaskStatus::StoreUnreachable,
                    ..Default::default()
                }
            } else if let Some(reg_fn) = &self.x.spawn_register {
                let out = reg_fn(&agent, &spawn_host, &task_item, &vouched_requester);
                if out.status == SpawnTaskStatus::Error && !out.error.is_empty() {
                    eprintln!(
                        "agent: spawn {}: registering artifacts on task {} failed: {}",
                        agent.name, task_item, out.error
                    );
                }
                out
            } else {
                SpawnRegisterOutput::default()
            }
        } else {
            SpawnRegisterOutput::default()
        };
        let mut resp = SpawnResponse {
            name: agent.name.clone(),
            session: agent.session_name.clone(),
            backend: agent.backend.clone(),
            spawned_by: agent.spawned_by.clone(),
            cwd: agent.cwd.clone(),
            task_file,
            model: req.model,
            effort: req.effort,
            task_item,
            task_status: reg_out.status,
            task_artifacts: reg_out.artifacts,
            task_error: reg_out.error,
            task_warning: reg_out.warning,
            status: AGENT_STATUS_UNKNOWN.to_string(),
            ..Default::default()
        };
        if let Ok(info) = self.s.status_info(&agent.name) {
            resp.status = info.status.to_string();
            resp.detail = info.detail;
            resp.end_reason = info.end_reason.as_str().to_string();
        }
        Ok(resp)
    }
}

/// Cuts resp's values until its JSON takes at most budget bytes, the longest
/// value first, each keeping its start; it names the keys cut and counts the
/// bytes left out. A value is cut by as many bytes as the reply is over, which
/// is enough since JSON escaping never makes text shorter.
pub(crate) fn fit_state(resp: &mut StateResponse, budget: usize) {
    let size = |r: &StateResponse| serde_json::to_string(r).map_or(0, |s| s.len());
    let mut total = size(resp);
    while total > budget {
        let Some(e) = resp
            .entries
            .iter_mut()
            .filter(|e| !e.value.is_empty())
            .max_by_key(|e| e.value.len())
        else {
            break;
        };
        let over = total - budget;
        let mut keep = e.value.len().saturating_sub(over);
        while !e.value.is_char_boundary(keep) {
            keep -= 1;
        }
        resp.truncated += (e.value.len() - keep) as i64;
        e.value.truncate(keep);
        if !resp.cut.contains(&e.key) {
            resp.cut.push(e.key.clone());
        }
        total = size(resp);
    }
}

/// A peer's [task-file] is a file on this host, at path (given, as the peer
/// named it, relative to the agent's directory), not a stray word or a
/// directory the agent would be asked to read (the local spawn's
/// checkTaskFile, in its words).
fn check_task_file(agent: &str, given: &str, path: &str) -> Result<()> {
    match std::fs::metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => bail!(
            "task file {} not found (omit [task-file] to spawn {agent} with no initial task)",
            strconv::quote(given)
        ),
        Err(e) => bail!(
            "checking task file {}: stat {path}: {}",
            strconv::quote(given),
            agent_base::gostd::os::errno_text(&e)
        ),
        Ok(m) if m.is_dir() => bail!(
            "task file {} is a directory, not a file",
            strconv::quote(given)
        ),
        Ok(_) => Ok(()),
    }
}

impl AgentService {
    /// Termd namespace this service runs its agents in (preferring the live
    /// termd client's namespace, then `cfg.termd_namespace`, then `"agents"`).
    pub fn agent_namespace(&self) -> &str {
        let ns = self.tmux.namespace();
        if !ns.is_empty() {
            return ns;
        }
        if !self.cfg.termd_namespace.is_empty() {
            return &self.cfg.termd_namespace;
        }
        agent_base::config::DEFAULT_TERMD_NAMESPACE
    }

    /// agentInfo describes an agent as the bus's list serves it: its resolved
    /// status, and what export shows for a local agent.
    pub fn agent_info(&self, a: &Agent) -> AgentInfo {
        let (mut status, mut reason, mut detail) =
            (AGENT_STATUS_UNKNOWN, String::new(), String::new());
        let spawn_model = if let Ok(info) = self.status_info(&a.name) {
            status = info.status;
            reason = info.end_reason.as_str().to_string();
            detail = info.detail;
            info.model
        } else {
            self.state_value(&a.name, super::status::STATE_KEY_MODEL)
        };
        let session_id = self.last_session_id(&a.name);
        let model = self.agent_model_with_cfg(a, &spawn_model, &session_id, &self.cfg);
        let staleness = self.agent_staleness(a, status == AGENT_STATUS_ENDED);
        let mut info = AgentInfo {
            name: a.name.clone(),
            namespace: self.agent_namespace_for(a).to_string(),
            session: a.session_name.clone(),
            backend: a.backend.clone(),
            model,
            spawned_by: a.spawned_by.clone(),
            adopted: a.adopted,
            created_at: bus_time(&a.created_at),
            status: status.to_string(),
            end_reason: reason,
            detail,
            session_id: session_id.clone(),
            cwd: a.cwd.clone(),
            practice_ver: staleness.practice_ver,
            practice_stale: staleness.practice_stale,
            cli_version: staleness.cli_version,
            cli_stale: staleness.cli_stale,
            ..Default::default()
        };
        if let Ok(ops) = self.ops_for(a)
            && let Ok(exists) = ops.session_exists(&a.session_name)
        {
            info.attached = Some(exists);
        }
        info.resumable = Some(resumable(
            &a.backend,
            a.adopted,
            &session_id,
            status == AGENT_STATUS_ENDED,
        ));
        info
    }

    /// Keys sends text, then the special key, to an agent's session. Either may be
    /// empty. Unlike `agent keys <session>`, it only reaches managed agents.
    pub fn keys(&self, name: &str, text: &str, key: &str) -> Result<()> {
        let agent = self.get_agent(name)?;
        let ops = self.ops_for_as(&agent, "rmuxai-auto/keys")?;
        if !text.is_empty() {
            ops.send_keys(&agent.session_name, text)?;
        }
        if !key.is_empty() {
            ops.send_special_key(&agent.session_name, key)?;
        }
        Ok(())
    }

    /// Types text, then Enter if `enter`, into g3d-termd terminal `terminal`
    /// by its id, in namespace `ns` ("": the one this host runs its agents
    /// in), as an attached writer (`agent keys --terminal`). Any terminal
    /// there, not only an agent's. termd's refusals (`no_terminal`,
    /// `input_full`) come back as `typed: false` with that reason.
    pub fn keys_terminal(
        &self,
        ns: &str,
        terminal: &str,
        text: &str,
        enter: bool,
    ) -> Result<KeysResponse> {
        let ops = agent_termd::for_namespace(
            &self.tmux,
            ns,
            agent_termd::Options {
                daemon_bin: self.cfg.termd_binary.clone(),
                attach_bin: self.cfg.g3d_binary.clone(),
                client: "rmuxai-auto/keys".into(),
                ..Default::default()
            },
        )?;
        Ok(
            match agent_termd::type_into(ops.as_ref(), terminal, text, enter)? {
                None => KeysResponse {
                    typed: true,
                    ..Default::default()
                },
                Some(refusal) => KeysResponse {
                    typed: false,
                    reason: refusal.reason().to_string(),
                    ..Default::default()
                },
            },
        )
    }

    /// Serves a remote `OP_STAGE` request (`stage`, `list`, `close`), setting
    /// `RMUXAI_STAGED_BY` strictly from the validated bus sender (`name@host`,
    /// its host the one the bus verified: `caller`), and ignoring any
    /// caller-supplied provenance. An unverified caller's (the legacy key) is
    /// marked so; with no sender named, a verified caller is `person@host`.
    pub fn stage_remote(
        &self,
        req: &StageRequest,
        caller: Option<&agent_bus::Caller>,
    ) -> Result<StageResponse> {
        let by = if !req.from.is_empty() {
            let r = parse_agent_ref(&req.from).map_err(|e| anyhow!("stage request's from: {e}"))?;
            if r.host.is_empty() {
                bail!(
                    "stage request's from {} names no host: want name@host",
                    strconv::quote(&req.from)
                );
            }
            if !self.cfg.host.is_empty()
                && agent_bus::canonical_host(self.cfg.bus_dir(), &self.cfg.host, &r.host)
                    .eq_ignore_ascii_case(&self.cfg.host)
            {
                bail!(
                    "stage request's from {} names this host ({}), but the request came over the bus",
                    req.from,
                    self.cfg.host
                );
            }
            agent_base::util::sanitize_terminal(&r.to_string())
        } else {
            match caller.and_then(|c| c.host.as_deref()) {
                Some(verified) => format!("person@{verified}"),
                None => "remote".to_string(),
            }
        };
        let by = match caller {
            Some(c) if c.host.is_none() => format!("{by} {}", agent_bus::HOST_NOT_VERIFIED),
            _ => by,
        };
        self.stage_local(req, &by)
    }

    /// Runs a `stage`, `list`, or `close` request on this host, recording `by`
    /// as `RMUXAI_STAGED_BY` when creating a terminal.
    pub fn stage_local(&self, req: &StageRequest, by: &str) -> Result<StageResponse> {
        let scfg = agent_termd::stage::StageConfig {
            agents_ns: self.cfg.termd_namespace.clone(),
            display_ns: self.cfg.display_namespace.clone(),
            session_prefix: self.cfg.session_prefix.clone(),
            daemon_bin: self.cfg.termd_binary.clone(),
        };
        let host = self.cfg.host.clone();

        match req.action.as_str() {
            STAGE_LIST => match agent_termd::stage::list_staged(&scfg, &req.ns)? {
                Ok(disc) => Ok(discovery_to_response(&host, disc)),
                Err(refusal) => Ok(refusal_to_response(&host, &refusal)),
            },
            STAGE_CLOSE => match agent_termd::stage::close_staged(&scfg, &req.ns, &req.id)? {
                Ok(closed) => {
                    let mut resp = discovery_to_response(&host, closed.discovery);
                    resp.closed = true;
                    resp.staged = Some(StagedInfo {
                        ns: closed.ns,
                        id: closed.id,
                        ..Default::default()
                    });
                    Ok(resp)
                }
                Err(refusal) => Ok(refusal_to_response(&host, &refusal)),
            },
            STAGE_STAGE => {
                let cwd_explicit = !req.cwd.is_empty();
                let cwd = resolve_stage_cwd(&req.cwd)?;
                check_cwd(&cwd)?;
                let clean_by = agent_base::util::sanitize_terminal(by);
                let opts = agent_termd::stage::StageOptions {
                    ns: req.ns.clone(),
                    id: req.id.clone(),
                    text: req.text.clone(),
                    cwd,
                    cwd_explicit,
                    by: clean_by,
                };
                match agent_termd::stage::stage_command(&scfg, &opts)? {
                    Ok(out) => {
                        let mut resp = discovery_to_response(&host, out.discovery);
                        resp.staged = Some(StagedInfo {
                            ns: out.staged.ns,
                            id: out.staged.id,
                            created: out.staged.created,
                            replaced: out.staged.replaced,
                            kind: out.staged.kind,
                            viewer: out.staged.viewer,
                            active: out.staged.active,
                            cwd: out.staged.cwd,
                            cwd_mismatch: out.staged.cwd_mismatch,
                            screen: out.staged.screen,
                        });
                        Ok(resp)
                    }
                    Err(refusal) => Ok(refusal_to_response(&host, &refusal)),
                }
            }
            other => bail!("unknown stage action {}", strconv::quote(other)),
        }
    }
}

fn resolve_stage_cwd(given: &str) -> Result<String> {
    if given.is_empty() || given == "~" {
        return user_home_dir().map_err(|e| {
            anyhow!("no working directory given, and no home directory to start in: {e:#}")
        });
    }
    if let Some(rest) = given.strip_prefix("~/") {
        let home = user_home_dir()
            .map_err(|e| anyhow!("expanding ~ in {}: {e:#}", strconv::quote(given)))?;
        return Ok(filepath::join(&[home.as_str(), rest]));
    }
    Ok(given.to_string())
}

fn discovery_to_response(host: &str, disc: agent_termd::stage::Discovery) -> StageResponse {
    StageResponse {
        host: host.to_string(),
        active_ns: disc.active_ns,
        displays: disc
            .displays
            .into_iter()
            .map(|d| StageDisplay {
                ns: d.ns,
                kind: d.kind,
                viewer: d.viewer,
                running: d.running,
                active: d.active,
                terminals: d.terminals as i64,
                staged: d.staged as i64,
            })
            .collect(),
        terminals: disc
            .terminals
            .into_iter()
            .map(|t| StagedTerminalInfo {
                ns: t.ns,
                id: t.id,
                cwd: t.cwd,
                title: t.title,
                created_at: t.created_at,
                by: t.by,
            })
            .collect(),
        ..Default::default()
    }
}

fn refusal_to_response(host: &str, refusal: &agent_termd::stage::StageRefusal) -> StageResponse {
    StageResponse {
        host: host.to_string(),
        reason: refusal.reason().to_string(),
        error: refusal.message(host),
        ..Default::default()
    }
}

const PERMISSION_RESPONSES: &[(&str, PermissionResponse)] = &[
    (RESPONSE_APPROVE, PermissionResponse::Approve),
    (RESPONSE_APPROVE_ALWAYS, PermissionResponse::ApproveAlways),
    (RESPONSE_DENY, PermissionResponse::Deny),
];

/// ParsePermissionResponse maps a RespondRequest's response to a backend response.
pub fn parse_permission_response(s: &str) -> Result<PermissionResponse> {
    if let Some((_, r)) = PERMISSION_RESPONSES.iter().find(|(name, _)| *name == s) {
        return Ok(*r);
    }
    bail!(
        "invalid permission response {} (want {RESPONSE_APPROVE}, {RESPONSE_APPROVE_ALWAYS}, or {RESPONSE_DENY})",
        strconv::quote(s)
    )
}

/// PermissionResponseName is the RespondRequest's response for resp.
pub fn permission_response_name(resp: PermissionResponse) -> Result<String> {
    match PERMISSION_RESPONSES.iter().find(|(_, r)| *r == resp) {
        Some((name, _)) => Ok(name.to_string()),
        None => bail!("unknown permission response {}", resp as i32),
    }
}

/// The host a message that came over the bus was sent from: as its
/// `[from ...]` tag says, else its sender's (`name@host`), else "unknown".
fn sender_host(msg: &str, from: &str) -> String {
    let tagged = super::message_lines::message_sender(msg).map(|(f, _)| f);
    tagged
        .as_deref()
        .unwrap_or(from)
        .rsplit_once('@')
        .map(|(_, h)| h)
        .filter(|h| !h.is_empty())
        .unwrap_or("unknown")
        .to_string()
}

/// Extracts the sender identity from a `[from <who>] ` prefix when an older
/// remote peer omits `SendRequest.from`.
fn sender_from_message(msg: &str) -> String {
    if let Some(rest) = msg.strip_prefix("[from ")
        && let Some((who, _)) = rest.split_once("] ")
    {
        if who.starts_with("a person on ") || who.starts_with("a ") || who.starts_with("an ") {
            return "user".to_string();
        }
        if !who.is_empty() && !who.contains(char::is_whitespace) {
            return who.to_string();
        }
    }
    "remote".to_string()
}

/// Maps `AgentService::tasks` errors for bus callers the same way other RPC ops do.
fn tasks_rpc_result(res: Result<TaskReply>) -> Result<TaskReply> {
    res.map_err(remote_err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::errors::AgentNotFoundError;

    #[test]
    fn tasks_rpc_result_maps_agent_not_found_as_remote() {
        let err = tasks_rpc_result(Err(AgentNotFoundError {
            name: "worker".into(),
            host: "hub".into(),
            count: 2,
            remote: false,
            ..Default::default()
        }
        .into()))
        .unwrap_err();
        let nf = err
            .downcast_ref::<AgentNotFoundError>()
            .expect("AgentNotFoundError");
        assert!(nf.remote, "expected remote_err to mark AgentNotFoundError");
        assert!(
            err.to_string().contains("agent list --host hub"),
            "unexpected message: {err}"
        );

        let plain = tasks_rpc_result(Err(anyhow!("task \"hub-t99\" not found"))).unwrap_err();
        assert_eq!(plain.to_string(), "task \"hub-t99\" not found");
    }

    fn entry(key: &str, value: &str) -> StateEntryInfo {
        StateEntryInfo {
            key: key.to_string(),
            value: value.to_string(),
            ..Default::default()
        }
    }

    fn json_len(r: &StateResponse) -> usize {
        serde_json::to_string(r).unwrap().len()
    }

    // A reply over the budget has its longest values cut, each keeping its
    // start, until it fits; one that fits is left alone.
    #[test]
    fn fit_state_cuts_longest_first() {
        let mut fits = StateResponse {
            entries: vec![entry("a", "short")],
            ..Default::default()
        };
        fit_state(&mut fits, 1000);
        assert_eq!(fits.entries[0].value, "short");
        assert!(fits.cut.is_empty() && fits.truncated == 0);

        // "é" is two bytes, and "\n" escapes to two: a cut lands on a char
        // boundary and the escaped size still fits.
        let big = "é\n".repeat(3000);
        let mut r = StateResponse {
            entries: vec![
                entry("small", "keep me"),
                entry("big", &big),
                entry("mid", &"m".repeat(2000)),
            ],
            ..Default::default()
        };
        fit_state(&mut r, 4000);
        assert!(json_len(&r) <= 4000, "{} bytes", json_len(&r));
        assert_eq!(r.entries[0].value, "keep me");
        assert!(big.starts_with(&r.entries[1].value));
        assert_eq!(r.cut[0], "big");
        let left = big.len() + 2000 - r.entries[1].value.len() - r.entries[2].value.len();
        assert_eq!(r.truncated as usize, left);
    }

    #[test]
    fn caller_device_uses_verified_host_or_unverified() {
        let verified = Context::with_caller(
            &Context::background(),
            agent_bus::Caller {
                host: Some("laptop-2".into()),
            },
        );
        assert_eq!(caller_device(&verified), "laptop-2");

        let legacy = Context::with_caller(&Context::background(), agent_bus::Caller { host: None });
        assert_eq!(caller_device(&legacy), "unverified");

        let empty = Context::with_caller(
            &Context::background(),
            agent_bus::Caller {
                host: Some(String::new()),
            },
        );
        assert_eq!(caller_device(&empty), "unverified");

        assert_eq!(caller_device(&Context::background()), "unverified");
    }
}
