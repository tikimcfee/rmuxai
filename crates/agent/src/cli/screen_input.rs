//! `agent screen`'s typing: what a view that subscribed as `attach` (or
//! `own`) sends goes to the agent's terminal through an input session of its
//! own, on the agent's host (the bus's `input` op), or in this process for an
//! agent here.
//!
//! The view's `INPUT` frames and its `key` and `paste` requests are queued in
//! the order they came (at most [`MAX_QUEUE_BYTES`] and [`MAX_QUEUE_ITEMS`];
//! past that refused, `input_full`), and one thread per view sends them on:
//! one batch in flight at a time, what came meanwhile going in the next. Each
//! batch has its own `seq`, so a batch sent again after the bus lost the
//! answer types nothing twice. A key or paste request is answered once its
//! batch is applied, with what termd made of it; a refused `INPUT` is told as
//! termd tells it, an `error` event. Its `take`, `resize`, `release` and
//! `viewport` go in the same order, each alone. The view's screen is a
//! separate `watch` stream: typing never touches it.
//!
//! A batch that fails, or whose fate is unknown (the bus never answered, so it
//! may have been typed), ends what is queued behind it: those items are
//! answered `not_sent`, never typed after a gap (half a command, then its
//! Enter). A batch is never sent again in a new session unless the host said,
//! at the first try, that it no longer has the old one.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_bus::{
    AgentRef, Context, InputDims, InputItem, InputKey, InputOwned, InputOwner, InputSent,
    InputSize, InputTake, MAX_INPUT_BATCH, MAX_INPUT_DIM, MAX_INPUT_ITEMS, MAX_INPUT_LEASE_BYTES,
    RpcClient,
};
use agent_service::AgentService;
use agent_termd::input::{
    NO_LEASE, NOT_OWNER, OWNED, Relay, Size, TakeOptions, TakeOutcome, UNSUPPORTED,
};
use g3d_wire::frame::{self, ty};
use serde_json::{Value, json};

use super::root::BusConnector;
use super::screen::{Writer, clip, reply_err, write_frame, write_json};

/// How a view types: where its input goes, and whether an omitted `if_vacant`
/// on `take` / `subscribe { role: "own" }` may displace another owner
/// (`--force-take`).
pub(crate) struct Typing {
    pub input: Arc<dyn Input>,
    pub force_take: bool,
}

/// Where a view's input sessions are opened: the agent's host over the bus,
/// or this process's relay.
pub(crate) trait Input: Send + Sync {
    fn open(&self, viewport: Option<InputDims>) -> anyhow::Result<Box<dyn InputSession>>;
}

/// One input session: closed when dropped.
pub(crate) trait InputSession: Send {
    /// The terminal's handle.
    fn handle(&self) -> u32;
    /// Whether the serving host watches a viewer liveliness token for this
    /// session (when true, no 20 s idle keepalive batch is sent).
    fn watched(&self) -> bool {
        false
    }
    /// Brain generation reported when the session opened (0 if unknown).
    fn generation(&self) -> u64 {
        0
    }
    /// Termd connection id reported when the session opened (0 if unknown).
    fn conn(&self) -> u64 {
        0
    }
    /// Initial `owner_seq` reported when the session opened (0 if unknown).
    fn owner_seq(&self) -> u64 {
        0
    }
    /// Sends a batch. An error whose cause is [`Ambiguous`] means the batch
    /// may have been typed.
    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent>;
    fn take(&mut self, opts: InputTake) -> anyhow::Result<InputSize>;
    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize>;
    fn release(&mut self, restore: Option<InputDims>) -> anyhow::Result<InputSize>;
    fn viewport(&mut self, cols: u16, rows: u16) -> anyhow::Result<()>;
}

/// A batch whose fate is unknown: the bus didn't answer at least one try, so
/// the host may have typed it. It is never sent again in another session.
#[derive(Debug)]
pub(crate) struct Ambiguous(pub String);

impl std::fmt::Display for Ambiguous {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "it may have been typed: {}", self.0)
    }
}

impl std::error::Error for Ambiguous {}

fn is_ambiguous(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<Ambiguous>().is_some())
}

/// Sessions on the agent's host, over the bus.
pub(crate) struct RemoteInput {
    pub agent: AgentRef,
    pub connect: BusConnector,
    /// Who types: `name@host`, or `user@host` for a person.
    pub from: String,
}

impl Input for RemoteInput {
    fn open(&self, viewport: Option<InputDims>) -> anyhow::Result<Box<dyn InputSession>> {
        let nc = (self.connect)()?;
        let client = RpcClient::new(nc.clone(), Duration::ZERO);
        let viewer = nc.declare_viewer().ok();
        let viewer_id = viewer.as_ref().map_or("", agent_bus::ViewerToken::id);
        let opened = match client.input_open_agent_with(
            &Context::background(),
            &self.agent,
            &self.from,
            viewer_id,
            viewport,
        ) {
            Ok(o) => o,
            Err(e) => {
                drop(viewer);
                nc.close();
                return Err(e);
            }
        };
        Ok(Box::new(RemoteSession {
            host: self.agent.host.clone(),
            client,
            _viewer: viewer,
            nc,
            session: opened.session,
            handle: opened.handle,
            watched: opened.watched,
            lease_recall: opened.lease_recall,
            generation: opened.generation,
            conn: opened.conn,
            owner_seq: opened.owner_seq,
        }))
    }
}

struct RemoteSession {
    host: String,
    client: RpcClient,
    _viewer: Option<agent_bus::ViewerToken>,
    nc: agent_bus::Conn,
    session: String,
    handle: u32,
    watched: bool,
    lease_recall: bool,
    generation: u64,
    conn: u64,
    owner_seq: u64,
}

/// How many times a batch the bus didn't answer is sent again (same `seq`:
/// the host applies it once).
const SEND_RETRIES: usize = 2;

impl InputSession for RemoteSession {
    fn handle(&self) -> u32 {
        self.handle
    }

    fn watched(&self) -> bool {
        self.watched
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn conn(&self) -> u64 {
        self.conn
    }

    fn owner_seq(&self) -> u64 {
        self.owner_seq
    }

    /// Tries again with the same `seq` while the bus doesn't answer: the
    /// host's answer, once one comes, is the batch's. Once a try went
    /// unanswered, any other failure (the host's bus started over, say, and
    /// knows no such session) leaves the batch's fate unknown: [`Ambiguous`].
    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent> {
        let mut unanswered = None;
        for _ in 0..=SEND_RETRIES {
            let res = self.client.input_send(
                &Context::background(),
                &self.host,
                &self.session,
                seq,
                items.clone(),
            );
            match res {
                Ok(s) => return Ok(s),
                Err(e) if agent_bus::is_unanswered(&e) => unanswered = Some(e),
                Err(e) if unanswered.is_some() => {
                    return Err(anyhow::Error::new(Ambiguous(format!("{e:#}"))));
                }
                Err(e) => return Err(e),
            }
        }
        let e = unanswered.expect("a try went unanswered");
        Err(anyhow::Error::new(Ambiguous(format!("{e:#}"))))
    }

    fn take(&mut self, opts: InputTake) -> anyhow::Result<InputSize> {
        if opts.recall && !self.lease_recall {
            anyhow::bail!(
                "{UNSUPPORTED}: serving host {} or its termd lacks feature \"lease_recall\"",
                self.host
            );
        }
        self.client
            .input_take_with(&Context::background(), &self.host, &self.session, opts)
    }

    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize> {
        self.client.input_resize(
            &Context::background(),
            &self.host,
            &self.session,
            cols,
            rows,
        )
    }

    fn release(&mut self, restore: Option<InputDims>) -> anyhow::Result<InputSize> {
        self.client
            .input_release_with(&Context::background(), &self.host, &self.session, restore)
    }

    fn viewport(&mut self, cols: u16, rows: u16) -> anyhow::Result<()> {
        self.client.input_viewport(
            &Context::background(),
            &self.host,
            &self.session,
            cols,
            rows,
        )
    }
}

impl Drop for RemoteSession {
    fn drop(&mut self) {
        let _ = self
            .client
            .input_close(&Context::background(), &self.host, &self.session);
        self._viewer = None;
        self.nc.close();
    }
}

/// Sessions in this process, for an agent on this host.
pub(crate) struct LocalInput {
    pub svc: Arc<AgentService>,
    pub name: String,
    pub from: String,
    pub relay: Relay,
}

impl Input for LocalInput {
    fn open(&self, viewport: Option<InputDims>) -> anyhow::Result<Box<dyn InputSession>> {
        let vp = viewport.map(|v| Size {
            cols: v.cols,
            rows: v.rows,
        });
        let o = agent_service::open_input_with_viewport(
            &self.svc,
            &self.relay,
            &self.name,
            &self.from,
            vp,
        )?;
        Ok(Box::new(LocalSession {
            relay: self.relay.clone(),
            session: o.session,
            handle: o.handle,
            generation: o.generation,
            conn: o.conn,
            owner_seq: o.owner_seq,
        }))
    }
}

struct LocalSession {
    relay: Relay,
    session: String,
    handle: u32,
    generation: u64,
    conn: u64,
    owner_seq: u64,
}

fn sized(s: agent_termd::input::Sized) -> InputSize {
    InputSize {
        cols: s.cols,
        rows: s.rows,
        generation: s.generation,
        conn: s.conn,
        owner_seq: s.owner_seq,
        ..Default::default()
    }
}

impl InputSession for LocalSession {
    fn handle(&self) -> u32 {
        self.handle
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn conn(&self) -> u64 {
        self.conn
    }

    fn owner_seq(&self) -> u64 {
        self.owner_seq
    }

    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent> {
        let items = agent_service::input_items(&items)?;
        let s = self.relay.send(&self.session, seq, items)?;
        Ok(agent_service::input_sent(s))
    }

    fn take(&mut self, opts: InputTake) -> anyhow::Result<InputSize> {
        let outcome = self.relay.take_with(
            &self.session,
            TakeOptions {
                cols: opts.cols,
                rows: opts.rows,
                if_vacant: opts.if_vacant,
                transient: opts.transient,
                lease: opts.lease,
                recall: opts.recall,
            },
        )?;
        Ok(match outcome {
            TakeOutcome::Taken(t) => InputSize {
                cols: t.cols,
                rows: t.rows,
                transient: t.transient,
                generation: t.generation,
                lease: t.lease.unwrap_or_default(),
                owned: None,
                conn: t.conn,
                owner_seq: t.owner_seq,
            },
            TakeOutcome::Owned { message, owner } => InputSize {
                owned: Some(InputOwned {
                    message,
                    owner: owner.map(|o| InputOwner {
                        conn: o.conn,
                        client: o.client,
                        transient: o.transient,
                    }),
                }),
                ..Default::default()
            },
        })
    }

    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize> {
        self.relay.resize_with(&self.session, cols, rows).map(sized)
    }

    fn release(&mut self, restore: Option<InputDims>) -> anyhow::Result<InputSize> {
        let r = restore.map(|d| Size {
            cols: d.cols,
            rows: d.rows,
        });
        self.relay.release_with(&self.session, r).map(sized)
    }

    fn viewport(&mut self, cols: u16, rows: u16) -> anyhow::Result<()> {
        self.relay.viewport(&self.session, cols, rows)
    }
}

impl Drop for LocalSession {
    fn drop(&mut self) {
        self.relay.close(&self.session);
    }
}

/// What a view sent, waiting to go on.
enum Queued {
    Bytes(Vec<u8>),
    Key {
        req: u64,
        key: InputKey,
    },
    Paste {
        req: u64,
        text: String,
        allow_unsafe: bool,
    },
    Take {
        req: u64,
        opts: InputTake,
    },
    Resize {
        req: u64,
        cols: u16,
        rows: u16,
    },
    Release {
        req: u64,
        restore: Option<InputDims>,
    },
    Viewport {
        req: u64,
        cols: u16,
        rows: u16,
    },
}

impl Queued {
    fn is_item(&self) -> bool {
        matches!(
            self,
            Queued::Bytes(_) | Queued::Key { .. } | Queued::Paste { .. }
        )
    }

    fn req(&self) -> Option<u64> {
        match self {
            Queued::Bytes(_) => None,
            Queued::Key { req, .. }
            | Queued::Paste { req, .. }
            | Queued::Take { req, .. }
            | Queued::Resize { req, .. }
            | Queued::Release { req, .. }
            | Queued::Viewport { req, .. } => Some(*req),
        }
    }

    fn item(&self) -> InputItem {
        match self {
            Queued::Bytes(b) => InputItem::of_bytes(b),
            Queued::Key { key, .. } => InputItem {
                key: Some(key.clone()),
                ..Default::default()
            },
            Queued::Paste {
                text, allow_unsafe, ..
            } => InputItem {
                paste: Some(text.clone()),
                allow_unsafe: *allow_unsafe,
                ..Default::default()
            },
            _ => InputItem::default(),
        }
    }

    fn size(&self) -> usize {
        match self {
            Queued::Bytes(b) => b.len(),
            Queued::Key { key, .. } => {
                key.code.len()
                    + key.key.len()
                    + key.text.len()
                    + key.mods.iter().map(String::len).sum::<usize>()
            }
            Queued::Paste { text, .. } => text.len(),
            _ => 0,
        }
    }
}

/// The most of a view's input held, not yet sent: past it, more is refused
/// (`input_full`) until the host catches up.
pub(crate) const MAX_QUEUE_BYTES: usize = 1 << 20;
pub(crate) const MAX_QUEUE_ITEMS: usize = 8192;

#[derive(Default)]
struct Queue {
    items: VecDeque<Queued>,
    /// What `items` count against [`MAX_QUEUE_BYTES`].
    bytes: usize,
    closed: bool,
}

impl Queue {
    /// The next thing to do: a batch of items (up to a send's caps), or one
    /// control op (`take`, `resize`, `release`, `viewport`).
    fn next(&mut self) -> (Vec<Queued>, Option<Queued>) {
        if self.items.front().is_some_and(|f| !f.is_item()) {
            return (Vec::new(), self.items.pop_front());
        }
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some(f) = self.items.front() {
            if !f.is_item()
                || batch.len() >= MAX_INPUT_ITEMS
                || (!batch.is_empty() && bytes + f.size() > MAX_INPUT_BATCH)
            {
                break;
            }
            bytes += f.size();
            batch.push(self.items.pop_front().unwrap());
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        (batch, None)
    }
}

type Shared = Arc<(Mutex<Queue>, Condvar)>;

/// An `EVENT owner` observation parsed from the screen stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScreenOwnerObs {
    /// Termd brain generation of the `screen_next` batch (`0` if absent).
    pub generation: u64,
    /// Monotonic per-brain ownership sequence from termd (`0` if absent/older daemon).
    pub owner_seq: u64,
    /// `owner.conn` (`None` when terminal is vacant / `owner: null`).
    pub conn: Option<u64>,
    /// `owner.transient` (`false` when vacant).
    pub transient: bool,
    /// Optional sanitized `reason` on `EVENT owner` (e.g. `"upgrade"` at `TermOp::Cut`).
    pub reason: Option<String>,
}

/// An `EVENT role` transition to emit to the client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RoleEmit {
    pub owner: bool,
    pub reason: Option<String>,
}

impl RoleEmit {
    pub(crate) fn role_str(&self) -> &'static str {
        if self.owner { "own" } else { "attach" }
    }
}

/// Which ownership-mutating RPC is currently in flight on the input pump.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InFlightRoleRpc {
    Take,
    Release,
    Reopen,
}

/// Pure ownership and cross-channel ordering state machine shared by
/// `screen_mux` (`HandleRole`) and single-view `agent screen --socket`
/// (`ViewRole`).
///
/// Orders observations from the screen stream (`EVENT owner`) and the input
/// session (`open`/`take`/`release`/`resize`/`send`) using termd's per-brain
/// `(generation, owner_seq)` total order and pairs termd connection ids with
/// brain generation `(generation, conn)` so reused conn ids after an upgrade
/// can never match an earlier brain.
#[derive(Clone, Debug, Default)]
pub(crate) struct RoleTracker {
    /// Last ownership state (`own` vs non-owner) communicated to the client
    /// (`REPLY` or `EVENT role`); in `screen_mux`, pairs with
    /// `HandleRole.client_watch` to form the 3-state last-told role
    /// (`watch` / `attach` / `own`).
    pub client_owner: bool,
    /// Latest authoritative ownership known from the highest `(generation, owner_seq)`.
    pub truth_owner: bool,
    /// Reason attached to the latest transition into `truth_owner == false` (e.g. `"upgrade"`).
    truth_reason: Option<String>,
    /// Whether the current ownership is a transient lease.
    pub transient: bool,
    /// Highest brain generation observed (`0` if unknown).
    pub generation: u64,
    /// Highest `owner_seq` observed in `self.generation` (`0` if none yet / unsupported).
    pub owner_seq: u64,
    /// Current live input session's `(generation, termd_conn_id)`.
    /// `None` for watch handles, non-live handles, 1.8 daemons, or older hosts
    /// without `WELCOME.conn`/`owner_seq`.
    pub input_conn: Option<(u64, u64)>,
    /// Whether the serving host supports event-driven role push (`conn > 0`
    /// and `owner_seq > 0` on input RPC replies). When `false` (watch handles,
    /// 1.8 termd, or rollout step 1 where an old serving host forwards
    /// `EVENT owner { owner_seq }` verbatim while input replies carry `0`),
    /// screen-stream `owner_seq` frames are ignored completely and role state
    /// behaves identically to pre-push RPC tracking.
    pub host_role_push: bool,
    /// Latest `EVENT owner` with `owner_seq > 0` observed on the screen stream,
    /// recorded even while `input_conn == None` (e.g. right after a brain
    /// upgrade before the next input RPC discovers the new `conn`) when
    /// `host_role_push` is `true`.
    last_screen_owner: Option<ScreenOwnerObs>,
    /// Set while the input pump has a `take`, `release`, or `reopen` RPC in
    /// flight, deferring derived `EVENT role` emission until the RPC finishes
    /// so the reply and any follow-up `EVENT role` reconcile atomically.
    pub rpc_in_flight: Option<InFlightRoleRpc>,
    /// Set by `InFlightRpcGuard` / `ViewInFlightGuard` if an outermost in-flight
    /// RPC exits without explicitly reconciling, ensuring the very next
    /// role-writing point reconciles `client_owner` to `truth_owner`.
    pub(crate) needs_reconcile: bool,
}

impl RoleTracker {
    /// Advances `generation` without modifying `host_role_push` (for non-open
    /// generation bumps before the fresh input open reports support).
    pub(crate) fn bump_generation(&mut self, generation: u64) {
        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
    }

    /// Records the `(generation, conn, owner_seq)` reported by a fresh `open_input`.
    /// When `conn == 0` or `owner_seq == 0` (1.8 or pre-t138 daemon/host),
    /// clears `host_role_push` and `input_conn` so role tracking falls back to
    /// exact pre-push RPC behavior.
    pub(crate) fn on_input_opened(&mut self, generation: u64, conn: u64, owner_seq: u64) {
        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
        if generation > 0 && conn > 0 && owner_seq > 0 {
            self.host_role_push = true;
            if generation == self.generation {
                self.input_conn = Some((generation, conn));
                if owner_seq > self.owner_seq {
                    self.owner_seq = owner_seq;
                }
            }
        } else if generation == 0 || generation >= self.generation {
            self.host_role_push = false;
            self.input_conn = None;
            self.owner_seq = 0;
            self.last_screen_owner = None;
        }
    }

    /// Marks the input session disconnected/closed while leaving `client_owner`,
    /// `transient`, `generation`, `owner_seq`, and `host_role_push` intact
    /// across reconnects so `try_reopen` knows prior ownership. Resets
    /// `truth_owner = client_owner` so an unreconciled `EVENT owner` suppressed
    /// during an interrupted in-flight RPC can never leak across reconnects.
    pub(crate) fn clear_live_conn(&mut self) {
        self.input_conn = None;
        self.rpc_in_flight = None;
        self.truth_owner = self.client_owner;
        self.truth_reason = None;
        self.needs_reconcile = false;
    }

    /// Discards any unreconciled `truth_owner` divergence when an in-flight RPC
    /// exits on a stopping/invalidated handle (no socket emit is allowed).
    pub(crate) fn reset_unreconciled_truth(&mut self) {
        self.truth_owner = self.client_owner;
        self.truth_reason = None;
        self.needs_reconcile = false;
    }

    /// Adopts a recalled transient lease when a handle transitions to `Live`
    /// in `try_reopen` (where `EVENT link live` + `EVENT role own` is written
    /// unconditionally under `role_write`).
    pub(crate) fn adopt_reopen_recall(
        &mut self,
        generation: u64,
        conn: u64,
        owner_seq: u64,
        is_transient: bool,
    ) {
        self.on_input_opened(generation, conn, owner_seq);
        self.truth_owner = true;
        self.client_owner = true;
        self.transient = is_transient;
        self.truth_reason = None;
        self.rpc_in_flight = None;
        self.needs_reconcile = false;
    }

    /// Clears ownership for an explicit non-live or closed-queue `release`
    /// where the client receives `REPLY { ok: true, role: "attach" }`.
    pub(crate) fn clear_for_release(&mut self) {
        self.client_owner = false;
        self.truth_owner = false;
        self.truth_reason = None;
        self.transient = false;
        self.rpc_in_flight = None;
        self.needs_reconcile = false;
    }

    /// Clears ownership and disables event-driven role push when a handle goes
    /// live without an input session (`watch`), regardless of `generation`.
    pub(crate) fn clear_for_watch(&mut self, generation: u64) {
        if generation > self.generation {
            self.generation = generation;
        }
        self.clear_for_release();
        self.host_role_push = false;
        self.input_conn = None;
        self.owner_seq = 0;
        self.last_screen_owner = None;
    }

    /// Resets the per-terminal-instance `(generation, owner_seq)` high-water
    /// mark and connection identity when a terminal closes/exits, a namespace
    /// restarts with a new instance, or a terminal id is recreated as a new
    /// handle in the same generation (`owner_seq` starts back at `1`). Leaves
    /// `client_owner` untouched so the caller can still reconcile/demote a
    /// client that previously believed it owned the old terminal.
    pub(crate) fn reset_instance(&mut self) {
        self.generation = 0;
        self.owner_seq = 0;
        self.input_conn = None;
        self.host_role_push = false;
        self.last_screen_owner = None;
        self.truth_owner = false;
        self.transient = false;
        self.truth_reason = None;
        self.rpc_in_flight = None;
        self.needs_reconcile = false;
    }

    /// Advances to a newer brain generation observed on the screen stream.
    /// Does not clobber a fresher generation already installed by an input RPC.
    pub(crate) fn on_generation_change(&mut self, new_gen: u64) -> Option<RoleEmit> {
        if new_gen == 0 || (self.generation > 0 && new_gen <= self.generation) {
            return None;
        }
        let had_old_gen = self.generation > 0;
        let was_transient = self.transient;
        self.generation = new_gen;
        self.owner_seq = 0;
        self.input_conn = None;
        self.last_screen_owner = None;
        if had_old_gen {
            self.truth_owner = false;
            self.transient = false;
            self.truth_reason = None;
            self.needs_reconcile = false;
            if self.client_owner {
                self.client_owner = false;
                return Some(RoleEmit {
                    owner: false,
                    reason: was_transient.then(|| "upgrade".to_string()),
                });
            }
        }
        None
    }

    /// Applies an `EVENT owner` frame observed on the screen stream.
    /// Returns `Some(RoleEmit)` when a role change should be injected right
    /// before this `EVENT owner` frame on the client socket.
    pub(crate) fn on_screen_owner(&mut self, obs: ScreenOwnerObs) -> Option<RoleEmit> {
        if !self.host_role_push {
            return None;
        }
        if obs.generation == 0 || obs.owner_seq == 0 {
            return self.reconcile_if_needed();
        }
        if self.generation > 0 && obs.generation < self.generation {
            return self.reconcile_if_needed();
        }
        if obs.generation > self.generation {
            let had_old_gen = self.generation > 0;
            let was_transient = self.transient;
            self.generation = obs.generation;
            self.owner_seq = obs.owner_seq;
            self.input_conn = None;
            self.last_screen_owner = Some(obs);
            if had_old_gen {
                self.truth_owner = false;
                self.transient = false;
                self.truth_reason = was_transient.then(|| "upgrade".to_string());
                if self.rpc_in_flight.is_none() {
                    return self.reconcile_client();
                }
                return None;
            }
            return self.reconcile_if_needed();
        }

        // Same generation (`obs.generation == self.generation`).
        if self
            .last_screen_owner
            .as_ref()
            .is_none_or(|prev| (obs.generation, obs.owner_seq) > (prev.generation, prev.owner_seq))
        {
            self.last_screen_owner = Some(obs.clone());
        }

        let Some((conn_gen, my_conn)) = self.input_conn else {
            // Still advance `owner_seq` within this generation so late older-seq
            // frames are rejected, while staying completely quiet (e.g.
            // post-upgrade before the next input RPC discovers the new conn).
            if obs.owner_seq > self.owner_seq {
                self.owner_seq = obs.owner_seq;
            }
            return self.reconcile_if_needed();
        };
        if conn_gen != obs.generation || obs.owner_seq <= self.owner_seq {
            return self.reconcile_if_needed();
        }
        self.owner_seq = obs.owner_seq;

        let new_owner = obs.conn == Some(my_conn);
        let reason = if !new_owner && self.transient && obs.reason.as_deref() == Some("upgrade") {
            Some("upgrade".to_string())
        } else {
            None
        };
        self.truth_owner = new_owner;
        if new_owner {
            self.transient = obs.transient;
            self.truth_reason = None;
        } else {
            self.transient = false;
            self.truth_reason = reason;
        }

        if self.rpc_in_flight.is_some() {
            return None;
        }
        self.reconcile_client()
    }

    /// Reconciles `client_owner` to `truth_owner` if a prior in-flight RPC
    /// exited without explicitly reconciling (`needs_reconcile == true`) and no
    /// RPC is currently in flight.
    pub(crate) fn reconcile_if_needed(&mut self) -> Option<RoleEmit> {
        if self.needs_reconcile && self.rpc_in_flight.is_none() {
            self.reconcile_client()
        } else {
            None
        }
    }

    /// Reconciles `client_owner` to `truth_owner`, returning any `EVENT role`
    /// needed to bring the client into sync.
    pub(crate) fn reconcile_client(&mut self) -> Option<RoleEmit> {
        self.needs_reconcile = false;
        if self.truth_owner != self.client_owner {
            self.client_owner = self.truth_owner;
            Some(RoleEmit {
                owner: self.truth_owner,
                reason: if self.truth_owner {
                    None
                } else {
                    self.truth_reason.take()
                },
            })
        } else {
            self.truth_reason = None;
            None
        }
    }

    /// Applies a successful `take` RPC reply (`REPLY { ok: true, role: "own" }`
    /// is about to be written to the client). Returns `(adopted, follow_up)`:
    /// `adopted` is `true` when ownership is still live (caller may save the
    /// transient lease), and `follow_up` is `Some(RoleEmit attach)` when this
    /// reply was already superseded by a newer generation or `owner_seq` and
    /// must be followed atomically by `EVENT role attach`.
    pub(crate) fn finish_take(
        &mut self,
        generation: u64,
        conn: u64,
        owner_seq: u64,
        is_transient: bool,
    ) -> (bool, Option<RoleEmit>) {
        if matches!(self.rpc_in_flight, Some(InFlightRoleRpc::Take)) {
            self.rpc_in_flight = None;
        }
        self.needs_reconcile = false;
        if generation > 0 && self.generation > 0 && generation < self.generation {
            self.truth_owner = false;
            self.transient = false;
            self.truth_reason = None;
            self.client_owner = false;
            return (
                false,
                Some(RoleEmit {
                    owner: false,
                    reason: is_transient.then(|| "upgrade".to_string()),
                }),
            );
        }
        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
        if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
            self.host_role_push = true;
            self.input_conn = Some((generation, conn));
            // Check whether a newer `EVENT owner` already arrived on the screen
            // stream while `input_conn` was `None` (e.g. post-upgrade silent
            // resubscribe) or while `take` was in flight.
            if let Some(lso) = self.last_screen_owner.clone()
                && lso.generation == generation
                && lso.owner_seq > owner_seq
            {
                if lso.owner_seq > self.owner_seq {
                    self.owner_seq = lso.owner_seq;
                }
                let still_ours = lso.conn == Some(conn);
                self.truth_owner = still_ours;
                if still_ours {
                    self.transient = lso.transient;
                    self.truth_reason = None;
                    self.client_owner = true;
                    return (true, None);
                }
                let reason = self.truth_reason.take().or_else(|| {
                    (is_transient && lso.reason.as_deref() == Some("upgrade"))
                        .then(|| "upgrade".to_string())
                });
                self.transient = false;
                self.client_owner = false;
                return (
                    false,
                    Some(RoleEmit {
                        owner: false,
                        reason,
                    }),
                );
            }
        }
        if self.host_role_push && owner_seq > 0 && self.owner_seq > owner_seq {
            if !self.truth_owner {
                let reason = self.truth_reason.take().or_else(|| {
                    (is_transient
                        && self
                            .last_screen_owner
                            .as_ref()
                            .is_some_and(|l| l.reason.as_deref() == Some("upgrade")))
                    .then(|| "upgrade".to_string())
                });
                self.transient = false;
                self.client_owner = false;
                return (
                    false,
                    Some(RoleEmit {
                        owner: false,
                        reason,
                    }),
                );
            }
            self.client_owner = true;
            return (true, None);
        }
        if self.host_role_push && owner_seq > self.owner_seq {
            self.owner_seq = owner_seq;
        }
        self.truth_owner = true;
        self.transient = is_transient;
        self.truth_reason = None;
        self.client_owner = true;
        (true, None)
    }

    /// Finishes an unsuccessful `take` RPC (`Owned` refusal or transport error),
    /// clearing `rpc_in_flight` and reconciling any role change observed while
    /// the RPC was in flight (e.g. an unanswered `take` that succeeded in termd).
    pub(crate) fn finish_take_err(&mut self) -> Option<RoleEmit> {
        if matches!(self.rpc_in_flight, Some(InFlightRoleRpc::Take)) {
            self.rpc_in_flight = None;
        }
        self.reconcile_client()
    }

    /// Applies a successful `release` RPC reply (`REPLY { ok: true, role: "attach" }`
    /// is about to be written to the client).
    pub(crate) fn finish_release(&mut self, generation: u64, conn: u64, owner_seq: u64) {
        if matches!(self.rpc_in_flight, Some(InFlightRoleRpc::Release)) {
            self.rpc_in_flight = None;
        }
        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
        if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
            self.host_role_push = true;
            self.input_conn = Some((generation, conn));
        }
        if self.host_role_push
            && owner_seq > self.owner_seq
            && (generation == 0 || generation == self.generation)
        {
            self.owner_seq = owner_seq;
        }
        self.truth_owner = false;
        self.transient = false;
        self.truth_reason = None;
        self.client_owner = false;
        self.needs_reconcile = false;
    }

    /// Finishes an unsuccessful `release` RPC. When `force_attach` is `true`
    /// (the pump closed and reopened a fresh attach session), clears ownership
    /// and emits `EVENT role attach` only if `client_owner` was `true`.
    /// Otherwise (`not_owner`), reconciles any deferred `EVENT owner` transition
    /// (and falls back to clearing ownership on 1.8 / pre-t138 daemons/hosts).
    pub(crate) fn finish_release_err(&mut self, force_attach: bool) -> Option<RoleEmit> {
        if matches!(self.rpc_in_flight, Some(InFlightRoleRpc::Release)) {
            self.rpc_in_flight = None;
        }
        if force_attach {
            self.truth_owner = false;
            self.transient = false;
            self.truth_reason = None;
            self.needs_reconcile = false;
            if self.client_owner {
                self.client_owner = false;
                return Some(RoleEmit {
                    owner: false,
                    reason: None,
                });
            }
            return None;
        }
        if let Some(ev) = self.reconcile_client() {
            return Some(ev);
        }
        if !self.host_role_push || self.input_conn.is_none() {
            self.truth_owner = false;
            self.client_owner = false;
            self.transient = false;
            self.truth_reason = None;
        }
        None
    }

    /// Applies a successful `resize` RPC reply. Ignores stale replies from an
    /// older generation or `owner_seq`; when `host_role_push` is set, returns
    /// `Some(RoleEmit own)` if the resize succeeded after durable reinstatement
    /// ahead of `EVENT owner` (when `!host_role_push`, sets ownership silently
    /// to preserve legacy behavior).
    pub(crate) fn finish_resize(
        &mut self,
        generation: u64,
        conn: u64,
        owner_seq: u64,
    ) -> (bool, Option<RoleEmit>) {
        if generation > 0 && self.generation > 0 && generation < self.generation {
            return (false, self.reconcile_if_needed());
        }
        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
        if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
            self.host_role_push = true;
            self.input_conn = Some((generation, conn));
            if let Some(lso) = &self.last_screen_owner
                && lso.generation == generation
                && lso.owner_seq > owner_seq
            {
                if lso.owner_seq > self.owner_seq {
                    self.owner_seq = lso.owner_seq;
                }
                return (lso.conn == Some(conn), self.reconcile_if_needed());
            }
        }
        if !self.host_role_push {
            self.truth_owner = true;
            self.truth_reason = None;
            self.client_owner = true;
            self.needs_reconcile = false;
            return (true, None);
        }
        if owner_seq > 0 && self.owner_seq > owner_seq {
            return (false, self.reconcile_if_needed());
        }
        if owner_seq > self.owner_seq {
            self.owner_seq = owner_seq;
        }
        self.truth_owner = true;
        self.truth_reason = None;
        let emit = if self.rpc_in_flight.is_none() {
            self.reconcile_client()
        } else {
            None
        };
        (true, emit)
    }

    /// Handles a `not_owner` error from `resize` without clobbering a newer
    /// `(generation, owner_seq)` reinstatement or suppressing a pending
    /// `EVENT owner`-derived `EVENT role attach`. When `!host_role_push`
    /// (legacy / rollout step 1), clears ownership unconditionally.
    pub(crate) fn finish_resize_not_owner(&mut self, start_gen: u64, start_seq: u64) {
        if !self.host_role_push
            || (self.input_conn.is_none()
                && (self.generation, self.owner_seq) == (start_gen, start_seq))
        {
            self.truth_owner = false;
            self.client_owner = false;
            self.transient = false;
            self.truth_reason = None;
            self.needs_reconcile = false;
        }
    }

    /// Applies an `input` `send` reply (`InputSent`). Stale replies from an
    /// older generation or strictly older `owner_seq` are ignored so a late
    /// `send` never reverts a pushed `EVENT role`.
    pub(crate) fn finish_send(
        &mut self,
        generation: u64,
        conn: u64,
        owner_seq: u64,
        owner: Option<bool>,
        role_reason: &str,
    ) -> Option<RoleEmit> {
        if generation > 0 && self.generation > 0 && generation < self.generation {
            return self.reconcile_if_needed();
        }
        let gen_changed = generation > 0 && self.generation > 0 && generation > self.generation;
        if gen_changed || (generation > 0 && self.generation == 0) {
            self.generation = generation;
            self.owner_seq = 0;
            self.last_screen_owner = None;
            if gen_changed {
                self.input_conn = None;
            }
        }
        if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
            self.host_role_push = true;
            self.input_conn = Some((generation, conn));
            if let Some(lso) = self.last_screen_owner.clone()
                && lso.generation == generation
                && lso.owner_seq > owner_seq
            {
                if lso.owner_seq > self.owner_seq {
                    self.owner_seq = lso.owner_seq;
                }
                let still_ours = lso.conn == Some(conn);
                self.truth_owner = still_ours;
                if still_ours {
                    self.transient = lso.transient;
                    self.truth_reason = None;
                } else {
                    self.transient = false;
                    self.truth_reason =
                        (lso.reason.as_deref() == Some("upgrade")).then(|| "upgrade".to_string());
                }
                return if self.rpc_in_flight.is_none() {
                    self.reconcile_client()
                } else {
                    None
                };
            }
        }
        if self.host_role_push && owner_seq > 0 && self.owner_seq > owner_seq {
            return self.reconcile_if_needed();
        }
        if self.host_role_push && owner_seq > self.owner_seq {
            self.owner_seq = owner_seq;
        }
        let Some(owner) = owner else {
            return self.reconcile_if_needed();
        };
        let reason = if !role_reason.is_empty() {
            Some(role_reason.to_string())
        } else if !owner && self.transient && gen_changed {
            Some("upgrade".to_string())
        } else {
            None
        };
        self.truth_owner = owner;
        if !owner {
            self.transient = false;
            self.truth_reason = reason;
        } else {
            self.truth_reason = None;
        }
        if self.rpc_in_flight.is_none() {
            self.reconcile_client()
        } else {
            None
        }
    }

    /// Reconciles role state at the end of `MuxInputPump::reopen` (where no
    /// `TakeReply` is written; only an `EVENT role` is emitted when needed).
    /// Returns `(adopted, emit)`.
    pub(crate) fn finish_reopen(
        &mut self,
        adopted_recall: bool,
        generation: u64,
        conn: u64,
        owner_seq: u64,
        is_transient: bool,
        reason_if_lost: Option<&'static str>,
    ) -> (bool, Option<RoleEmit>) {
        if matches!(self.rpc_in_flight, Some(InFlightRoleRpc::Reopen)) {
            self.rpc_in_flight = None;
        }
        if adopted_recall {
            if generation > 0 && self.generation > 0 && generation < self.generation {
                self.truth_owner = false;
                self.transient = false;
                self.truth_reason = is_transient.then(|| "upgrade".to_string());
                return (false, self.reconcile_client());
            }
            if generation > self.generation {
                self.generation = generation;
                self.owner_seq = 0;
                self.input_conn = None;
                self.last_screen_owner = None;
            }
            if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
                self.host_role_push = true;
                self.input_conn = Some((generation, conn));
                if let Some(lso) = self.last_screen_owner.clone()
                    && lso.generation == generation
                    && lso.owner_seq > owner_seq
                {
                    if lso.owner_seq > self.owner_seq {
                        self.owner_seq = lso.owner_seq;
                    }
                    let still_ours = lso.conn == Some(conn);
                    self.truth_owner = still_ours;
                    if still_ours {
                        self.transient = lso.transient;
                        self.truth_reason = None;
                    } else {
                        self.transient = false;
                        self.truth_reason = self.truth_reason.take().or_else(|| {
                            (is_transient && lso.reason.as_deref() == Some("upgrade"))
                                .then(|| "upgrade".to_string())
                        });
                    }
                    return (still_ours, self.reconcile_client());
                }
            } else if conn == 0
                && owner_seq == 0
                && (generation == 0 || generation >= self.generation)
            {
                self.host_role_push = false;
                self.input_conn = None;
                self.owner_seq = 0;
                self.last_screen_owner = None;
            }
            if self.host_role_push && owner_seq > 0 && self.owner_seq > owner_seq {
                if !self.truth_owner {
                    self.transient = false;
                    return (false, self.reconcile_client());
                }
                return (true, self.reconcile_client());
            }
            if self.host_role_push && owner_seq > self.owner_seq {
                self.owner_seq = owner_seq;
            }
            self.truth_owner = true;
            self.transient = is_transient;
            self.truth_reason = None;
            return (true, self.reconcile_client());
        }

        if generation > self.generation {
            self.generation = generation;
            self.owner_seq = 0;
            self.input_conn = None;
            self.last_screen_owner = None;
        }
        if generation > 0 && conn > 0 && owner_seq > 0 && generation == self.generation {
            self.host_role_push = true;
            self.input_conn = Some((generation, conn));
        } else if conn == 0 && owner_seq == 0 && (generation == 0 || generation >= self.generation)
        {
            self.host_role_push = false;
            self.input_conn = None;
            self.owner_seq = 0;
            self.last_screen_owner = None;
        } else if conn == 0 && generation >= self.generation {
            self.input_conn = None;
        }
        if self.host_role_push
            && owner_seq > self.owner_seq
            && (generation == 0 || generation == self.generation)
        {
            self.owner_seq = owner_seq;
        }
        self.truth_owner = false;
        self.transient = false;
        if let Some(r) = reason_if_lost {
            self.truth_reason = Some(r.to_string());
        }
        (false, self.reconcile_client())
    }
}

/// Splices derived `EVENT role` frames at their exact byte offsets in `out`
/// (immediately before their corresponding `EVENT owner` and `EVENT size`).
pub(crate) fn splice_role_events(out: Vec<u8>, inserts: Vec<(usize, Vec<u8>)>) -> Vec<u8> {
    if inserts.is_empty() {
        return out;
    }
    let extra: usize = inserts.iter().map(|(_, b)| b.len()).sum();
    let mut final_out = Vec::with_capacity(out.len() + extra);
    let mut pos = 0;
    for (offset, bytes) in inserts {
        final_out.extend_from_slice(&out[pos..offset]);
        final_out.extend_from_slice(&bytes);
        pos = offset;
    }
    final_out.extend_from_slice(&out[pos..]);
    final_out
}

/// Ownership and role-write serialization state shared between the single-view
/// input pump and the screen forwarder.
///
/// Lock order: `role_write -> tracker -> Writer`.
/// - `role_write` is strictly outermost and held across every `client_owner`
///   mutation and its role-bearing socket write (with `tracker` dropped before
///   socket I/O).
/// - `role_write` is never held across bus or relay RPCs.
#[derive(Default)]
pub(crate) struct ViewRole {
    pub(crate) role_write: Mutex<()>,
    pub(crate) tracker: Mutex<RoleTracker>,
}

/// RAII guard setting `RoleTracker.rpc_in_flight` across a single-view input
/// RPC and restoring any outer value on early return / drop.
struct ViewInFlightGuard {
    role: Arc<ViewRole>,
    prev: Option<InFlightRoleRpc>,
    armed: bool,
}

impl ViewInFlightGuard {
    fn begin(role: &Arc<ViewRole>, kind: InFlightRoleRpc) -> Self {
        let prev = {
            let mut t = role.tracker.lock().unwrap();
            let prev = t.rpc_in_flight;
            t.rpc_in_flight = Some(kind);
            prev
        };
        Self {
            role: Arc::clone(role),
            prev,
            armed: true,
        }
    }

    fn finish(mut self, t: &mut RoleTracker) {
        t.rpc_in_flight = self.prev;
        self.armed = false;
    }
}

impl Drop for ViewInFlightGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut t = self.role.tracker.lock().unwrap();
            t.rpc_in_flight = self.prev;
            if self.prev.is_none() {
                t.needs_reconcile = true;
            }
        }
    }
}

/// How often a view with nothing to send tells the host its session is in
/// use, so it doesn't idle out while the view is there (unwatched sessions
/// only).
const KEEPALIVE: Duration = Duration::from_secs(20);

/// How long a closing view's queued input still gets to go out.
const CLOSE_DRAIN: Duration = Duration::from_secs(1);

/// Result of attempting an initial `take` during `subscribe { role: "own" }`.
pub(crate) enum StartOwn {
    Taken(InputSize),
    Owned(InputOwned),
}

/// A view's typing: its queue, shared role state, and the thread sending it on.
pub(crate) struct ViewInput {
    handle: u32,
    force_take: bool,
    queue: Shared,
    role: Arc<ViewRole>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ViewInput {
    /// Opens an input session for a view of terminal `handle` and starts
    /// sending what it types. With `own`, takes the terminal first using `opts`.
    /// When `explicit_if_vacant` is true and the take is refused with `owned`,
    /// returns `Ok((None, Some(StartOwn::Owned(_))))` without starting a pump
    /// so the caller can return a structured `owned` error on `subscribe`.
    pub(crate) fn start(
        typing: &Typing,
        w: &Writer,
        handle: u32,
        screen_generation: u64,
        viewport: Option<InputDims>,
        own: Option<(InputTake, bool)>,
    ) -> anyhow::Result<(Option<ViewInput>, Option<StartOwn>)> {
        let mut session = typing.input.open(viewport)?;
        if session.handle() != handle {
            anyhow::bail!(
                "the input session is for handle {}, the screen for {handle}",
                session.handle()
            );
        }
        let open_gen = if session.generation() > 0 {
            session.generation()
        } else {
            screen_generation
        };
        let mut tracker = RoleTracker::default();
        tracker.on_input_opened(open_gen, session.conn(), session.owner_seq());
        let mut start_own = None;
        if let Some((opts, explicit_if_vacant)) = own {
            let want_transient = opts.transient;
            match session.take(opts) {
                Ok(sz) if sz.owned.is_some() => {
                    let owned = sz.owned.unwrap();
                    if explicit_if_vacant {
                        return Ok((None, Some(StartOwn::Owned(owned))));
                    }
                    // Legacy caller omitted `if_vacant`: downgrade to attach.
                }
                Ok(sz) => {
                    let is_transient = sz.transient.unwrap_or(want_transient);
                    let take_gen = if sz.generation > 0 {
                        sz.generation
                    } else {
                        open_gen
                    };
                    let take_conn = if sz.conn > 0 { sz.conn } else { session.conn() };
                    let take_seq = if sz.owner_seq > 0 {
                        sz.owner_seq
                    } else {
                        session.owner_seq()
                    };
                    let _ = tracker.finish_take(take_gen, take_conn, take_seq, is_transient);
                    start_own = Some(StartOwn::Taken(sz));
                }
                Err(e) => {
                    if explicit_if_vacant && input_err_code(&e) == "owned" {
                        return Ok((
                            None,
                            Some(StartOwn::Owned(InputOwned {
                                message: format!("{e:#}"),
                                owner: None,
                            })),
                        ));
                    }
                    // Legacy fallback: downgrade to attach.
                }
            }
        }
        let queue: Shared = Arc::default();
        let role = Arc::new(ViewRole {
            role_write: Mutex::new(()),
            tracker: Mutex::new(tracker),
        });
        let mut pump = Pump {
            input: Arc::clone(&typing.input),
            session,
            viewport,
            seq: 0,
            role: Arc::clone(&role),
            handle,
            w: Arc::clone(w),
            queue: Arc::clone(&queue),
        };
        let thread = std::thread::Builder::new()
            .name("screen-input".into())
            .spawn(move || pump.run())
            .map_err(|e| anyhow::anyhow!("no thread for the view's input: {e}"))?;
        Ok((
            Some(ViewInput {
                handle,
                force_take: typing.force_take,
                queue,
                role,
                thread: Some(thread),
            }),
            start_own,
        ))
    }

    pub(crate) fn role_state(&self) -> Arc<ViewRole> {
        Arc::clone(&self.role)
    }

    /// Whether the pending queue has been emptied (for tests observing drain ordering).
    #[cfg(test)]
    pub(crate) fn queue_is_empty(&self) -> bool {
        self.queue.0.lock().unwrap().items.is_empty()
    }

    /// Queues `q`, or refuses it (`input_full`) past the queue's caps.
    fn push(&self, w: &Writer, q: Queued) {
        let (lock, cv) = &*self.queue;
        let mut queue = lock.lock().unwrap();
        if queue.items.len() >= MAX_QUEUE_ITEMS || queue.bytes + q.size() > MAX_QUEUE_BYTES {
            drop(queue);
            let msg = format!(
                "agent screen holds at most {MAX_QUEUE_BYTES} bytes and {MAX_QUEUE_ITEMS} items of a view's input not yet sent (the agent's host is slow or unreachable): this was dropped"
            );
            let _ = match q.req() {
                Some(req) => reply_err(w, req, "input_full", &msg),
                None => write_event_error(w, self.handle, "input_full", &msg),
            };
            return;
        }
        queue.bytes += q.size();
        queue.items.push_back(q);
        cv.notify_one();
    }

    /// Queues an `INPUT` frame's bytes (for another handle: refused as
    /// termd does).
    pub(crate) fn input(&self, w: &Writer, stream: u32, bytes: &[u8]) {
        if stream != self.handle {
            let _ = write_event_error(
                w,
                stream,
                "not_subscribed",
                &format!("INPUT for handle {stream} without a subscription"),
            );
            return;
        }
        for chunk in bytes.chunks(MAX_INPUT_BATCH) {
            self.push(w, Queued::Bytes(chunk.to_vec()));
        }
    }

    /// Handles a view's `key`, `paste`, `take`, `resize`, `release` or
    /// `viewport` request (`op`, numbered `req`); returns false for any other
    /// op, which isn't typing.
    pub(crate) fn request(&self, w: &Writer, req: u64, op: &str, body: &Value) -> bool {
        let handle = body.get("handle").and_then(Value::as_u64);
        if matches!(
            op,
            "key" | "paste" | "take" | "resize" | "release" | "viewport"
        ) && handle != Some(u64::from(self.handle))
        {
            let _ = reply_err(
                w,
                req,
                "not_subscribed",
                &format!("not subscribed to handle {}", handle.unwrap_or_default()),
            );
            return true;
        }
        let bad = |msg: &str| {
            let _ = reply_err(w, req, "bad_request", msg);
        };
        match op {
            "key" => match serde_json::from_value::<g3d_wire::Key>(body.clone()) {
                Ok(k) => self.push(
                    w,
                    Queued::Key {
                        req,
                        key: InputKey::from_wire(&k),
                    },
                ),
                Err(e) => bad(&format!("key: {e}")),
            },
            "paste" => match serde_json::from_value::<g3d_wire::Paste>(body.clone()) {
                Ok(p) if p.more == Some(true) => {
                    let _ = reply_err(
                        w,
                        req,
                        "unsupported",
                        "paste: agent screen takes a paste in one request (no paste_stream)",
                    );
                }
                Ok(p) if p.text.len() > MAX_INPUT_BATCH => {
                    let _ = reply_err(
                        w,
                        req,
                        "too_large",
                        &format!(
                            "paste: {} bytes; agent screen pastes at most {MAX_INPUT_BATCH} at once",
                            p.text.len()
                        ),
                    );
                }
                Ok(p) => self.push(
                    w,
                    Queued::Paste {
                        req,
                        text: p.text,
                        allow_unsafe: p.allow_unsafe == Some(true),
                    },
                ),
                Err(e) => bad(&format!("paste: {e}")),
            },
            // Single-view defaults omitted `if_vacant` to `!force_take` and
            // omitted `transient` to `true` so legacy TermdView keeps
            // restore-on-close semantics.
            "take" => match parse_take_args(body, !self.force_take, true, true) {
                Ok(opts) => self.push(w, Queued::Take { req, opts }),
                Err(e) => bad(&format!("take: {e}")),
            },
            "resize" => match parse_req_size(body) {
                Ok((cols, rows)) => self.push(w, Queued::Resize { req, cols, rows }),
                Err(e) => bad(&format!("resize: {e}")),
            },
            "release" => match parse_opt_dims_field(body, "restore") {
                Ok(restore) => self.push(w, Queued::Release { req, restore }),
                Err(e) => bad(&format!("release: {e}")),
            },
            "viewport" => match parse_req_size(body) {
                Ok((cols, rows)) => self.push(w, Queued::Viewport { req, cols, rows }),
                Err(e) => bad(&format!("viewport: {e}")),
            },
            _ => return false,
        }
        true
    }
}

impl Drop for ViewInput {
    fn drop(&mut self) {
        {
            let (lock, cv) = &*self.queue;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Sends a view's queue on, a batch at a time.
struct Pump {
    input: Arc<dyn Input>,
    session: Box<dyn InputSession>,
    viewport: Option<InputDims>,
    seq: u64,
    role: Arc<ViewRole>,
    handle: u32,
    w: Writer,
    queue: Shared,
}

/// Whether `e` says the host no longer has the session (it idled out, or the
/// host's bus started over): the view opens another.
fn session_gone(e: &anyhow::Error) -> bool {
    !is_ambiguous(e) && format!("{e:#}").contains("no input session")
}

impl Pump {
    fn run(&mut self) {
        let queue = Arc::clone(&self.queue);
        let (lock, cv) = &*queue;
        let mut last = Instant::now();
        loop {
            let mut q = lock.lock().unwrap();
            while q.items.is_empty() && !q.closed {
                if self.session.watched() {
                    q = cv.wait(q).unwrap();
                } else {
                    let left = KEEPALIVE.saturating_sub(last.elapsed());
                    if left.is_zero() {
                        break;
                    }
                    q = cv.wait_timeout(q, left).unwrap().0;
                }
            }
            if q.closed {
                drop(q);
                return self.drain_on_close();
            }
            let (batch, one) = q.next();
            drop(q);
            last = Instant::now();
            match one {
                Some(Queued::Take { req, opts }) => self.take(req, opts),
                Some(Queued::Resize { req, cols, rows }) => self.resize(req, cols, rows),
                Some(Queued::Release { req, restore }) => self.release(req, restore),
                Some(Queued::Viewport { req, cols, rows }) => self.viewport(req, cols, rows),
                // An empty batch, when nothing came on an unwatched session: keepalive.
                _ => self.send(&batch),
            }
        }
    }

    /// The view closed: what it queued still goes, for up to
    /// [`CLOSE_DRAIN`]; control ops no longer matter.
    fn drain_on_close(&mut self) {
        let deadline = Instant::now() + CLOSE_DRAIN;
        while Instant::now() < deadline {
            let (batch, one) = self.queue.0.lock().unwrap().next();
            if batch.is_empty() {
                if one.is_none() {
                    return;
                }
                continue;
            }
            self.send(&batch);
        }
    }

    /// Follows the host's word on whether the session owns the terminal,
    /// telling the view when that changed.
    fn note_sent_role(&self, s: &InputSent) {
        let _wg = self.role.role_write.lock().unwrap();
        let emit = self.role.tracker.lock().unwrap().finish_send(
            s.generation,
            s.conn,
            s.owner_seq,
            s.owner,
            &s.role_reason,
        );
        if let Some(em) = emit {
            let _ = write_frame(
                &self.w,
                &encode_role_event(self.handle, em.role_str(), em.reason.as_deref()),
            );
        }
    }

    /// Sends `batch` as the next seq. A session the host said (at the first
    /// try) it no longer has is opened again (a take it held is gone with
    /// it), and the batch sent there; never after a try went unanswered. A
    /// batch that fails, or may have been typed, ends what is queued behind
    /// it.
    fn send(&mut self, batch: &[Queued]) {
        let items: Vec<InputItem> = batch.iter().map(Queued::item).collect();
        self.seq += 1;
        let mut res = self.session.send(self.seq, items.clone());
        if let Err(e) = &res
            && session_gone(e)
        {
            res = match self.reopen() {
                Ok(()) => {
                    self.seq += 1;
                    self.session.send(self.seq, items)
                }
                Err(e) => Err(e),
            };
        }
        if let Ok(s) = &res {
            self.note_sent_role(s);
        }
        let why = match &res {
            Ok(s) => s
                .failed
                .as_ref()
                .map(|f| format!("its item {} was refused: {}", f.item, f.code)),
            Err(e) => Some(format!("{e:#}")),
        };
        // Drain what was already queued behind this failing batch BEFORE
        // answering the batch itself: otherwise the view can read the error
        // reply and enqueue a new request before flush() locks the queue,
        // getting that later request falsely dropped as not_sent.
        let dropped = if why.is_some() {
            self.drain_queued()
        } else {
            Vec::new()
        };
        if !batch.is_empty() {
            self.answer(batch, &res);
        }
        if let Some(why) = why {
            self.answer_not_sent(&dropped, &why);
        }
    }

    fn drain_queued(&self) -> Vec<Queued> {
        let mut q = self.queue.0.lock().unwrap();
        q.bytes = 0;
        q.items.drain(..).collect()
    }

    /// Answers everything that had been queued `not_sent`: an earlier batch
    /// failed (`why`) or may have been typed, so what came after it isn't typed
    /// after a gap.
    fn answer_not_sent(&self, dropped: &[Queued], why: &str) {
        let msg = format!(
            "not sent: an earlier batch failed ({why}), and what was typed after it is dropped rather than typed after the gap"
        );
        let mut told = false;
        for q in dropped {
            match q.req() {
                Some(req) => {
                    let _ = reply_err(&self.w, req, "not_sent", &msg);
                }
                None if !told => {
                    told = true;
                    let _ = write_event_error(&self.w, self.handle, "not_sent", &msg);
                }
                None => {}
            }
        }
    }

    fn finish_reopen_err(&self, rpc_guard: ViewInFlightGuard) {
        let _wg = self.role.role_write.lock().unwrap();
        let emit = {
            let mut t = self.role.tracker.lock().unwrap();
            rpc_guard.finish(&mut t);
            if t.rpc_in_flight.is_none() {
                t.reconcile_client()
            } else {
                None
            }
        };
        if let Some(em) = emit {
            let _ = write_frame(
                &self.w,
                &encode_role_event(self.handle, em.role_str(), em.reason.as_deref()),
            );
        }
    }

    fn reopen(&mut self) -> anyhow::Result<()> {
        let rpc_guard = ViewInFlightGuard::begin(&self.role, InFlightRoleRpc::Reopen);
        let session = match self.input.open(self.viewport) {
            Ok(s) => s,
            Err(e) => {
                self.finish_reopen_err(rpc_guard);
                return Err(e);
            }
        };
        if session.handle() != self.handle {
            self.finish_reopen_err(rpc_guard);
            anyhow::bail!("the agent's terminal came back as another handle");
        }
        let generation = session.generation();
        let conn = session.conn();
        let owner_seq = session.owner_seq();
        self.session = session;
        self.seq = 0;
        let _wg = self.role.role_write.lock().unwrap();
        let emit = {
            let mut t = self.role.tracker.lock().unwrap();
            let (_, em) = t.finish_reopen(false, generation, conn, owner_seq, false, None);
            rpc_guard.finish(&mut t);
            em
        };
        if let Some(em) = emit {
            let _ = write_frame(
                &self.w,
                &encode_role_event(self.handle, em.role_str(), em.reason.as_deref()),
            );
        }
        Ok(())
    }

    /// Tells the view what its batch did: each key and paste request
    /// answered, a refused `INPUT` as an `error` event.
    fn answer(&self, batch: &[Queued], res: &anyhow::Result<InputSent>) {
        let w = &self.w;
        let sent = match res {
            Ok(s) => s,
            Err(e) => {
                let msg = format!("{e:#}");
                let mut told = false;
                for q in batch {
                    match q {
                        Queued::Key { req, .. } | Queued::Paste { req, .. } => {
                            let _ = reply_err(w, *req, "unavailable", &msg);
                        }
                        Queued::Bytes(_) if !told => {
                            told = true;
                            let _ = write_event_error(w, self.handle, "unavailable", &msg);
                        }
                        _ => {}
                    }
                }
                return;
            }
        };
        let mut told = false;
        for (i, q) in batch.iter().enumerate() {
            let (code, msg) = match (&sent.failed, sent.written.get(i)) {
                (_, Some(n)) => {
                    if let Queued::Key { req, .. } | Queued::Paste { req, .. } = q {
                        let ok = json!({"req": req, "ok": true, "written": n});
                        let _ = write_json(w, ty::REPLY, &ok);
                    }
                    continue;
                }
                (Some(f), None) if f.item == i => (f.code.clone(), f.message.clone()),
                (Some(f), None) => (
                    "not_sent".to_string(),
                    format!(
                        "not sent: item {} of its batch was refused first ({})",
                        f.item, f.code
                    ),
                ),
                (None, None) => (
                    "not_sent".to_string(),
                    "not sent: the host answered for fewer items".to_string(),
                ),
            };
            match q {
                Queued::Key { req, .. } | Queued::Paste { req, .. } => {
                    let _ = reply_err(w, *req, &code, &msg);
                }
                Queued::Bytes(_) if !told => {
                    told = true;
                    let _ = write_event_error(w, self.handle, &code, &msg);
                }
                _ => {}
            }
        }
    }

    fn take(&mut self, req: u64, opts: InputTake) {
        let rpc_guard = ViewInFlightGuard::begin(&self.role, InFlightRoleRpc::Take);
        let want_transient = opts.transient;
        let res = self.with_session(|s| s.take(opts.clone()));
        match res {
            Ok(sz) if sz.owned.is_some() => {
                // `OwnerInfo` carries no `owner_seq`; never use it to set role.
                let owned = sz.owned.unwrap();
                let _wg = self.role.role_write.lock().unwrap();
                let follow_up = {
                    let mut t = self.role.tracker.lock().unwrap();
                    rpc_guard.finish(&mut t);
                    t.finish_take_err()
                };
                let mut frames = frame::encode_json(
                    ty::REPLY,
                    0,
                    &owned_reply_json(req, &owned.message, owned.owner.as_ref()),
                );
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = write_frame(&self.w, &frames);
            }
            Ok(sz) => {
                let is_transient = sz.transient.unwrap_or(want_transient);
                let _wg = self.role.role_write.lock().unwrap();
                let follow_up = {
                    let mut t = self.role.tracker.lock().unwrap();
                    rpc_guard.finish(&mut t);
                    let (_, em) = t.finish_take(sz.generation, sz.conn, sz.owner_seq, is_transient);
                    em
                };
                let mut frames = frame::encode_json(ty::REPLY, 0, &take_reply_json(req, &sz));
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = write_frame(&self.w, &frames);
            }
            Err(e) => {
                let code = input_err_code(&e);
                let msg = format!("{e:#}");
                let _wg = self.role.role_write.lock().unwrap();
                let follow_up = {
                    let mut t = self.role.tracker.lock().unwrap();
                    rpc_guard.finish(&mut t);
                    t.finish_take_err()
                };
                let mut frames = if code == "owned" {
                    frame::encode_json(ty::REPLY, 0, &owned_reply_json(req, &msg, None))
                } else {
                    frame::encode_json(
                        ty::REPLY,
                        0,
                        &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(&msg)}}),
                    )
                };
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = write_frame(&self.w, &frames);
            }
        }
    }

    fn resize(&mut self, req: u64, cols: u16, rows: u16) {
        let (start_gen, start_seq) = {
            let t = self.role.tracker.lock().unwrap();
            (t.generation, t.owner_seq)
        };
        match self.with_session(|s| s.resize(cols, rows)) {
            Ok(sz) => {
                let _wg = self.role.role_write.lock().unwrap();
                let emit = {
                    let mut t = self.role.tracker.lock().unwrap();
                    let (_, em) = t.finish_resize(sz.generation, sz.conn, sz.owner_seq);
                    em
                };
                let mut frames = Vec::new();
                if let Some(em) = emit {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                frames.extend_from_slice(&frame::encode_json(
                    ty::REPLY,
                    0,
                    &json!({"req": req, "ok": true}),
                ));
                let _ = write_frame(&self.w, &frames);
            }
            Err(e) => {
                let code = input_err_code(&e);
                let msg = format!("{e:#}");
                if code == "not_owner" {
                    let _wg = self.role.role_write.lock().unwrap();
                    self.role
                        .tracker
                        .lock()
                        .unwrap()
                        .finish_resize_not_owner(start_gen, start_seq);
                    let _ = reply_err(&self.w, req, code, &msg);
                } else {
                    let _ = reply_err(&self.w, req, code, &msg);
                }
            }
        }
    }

    fn release(&mut self, req: u64, restore: Option<InputDims>) {
        let rpc_guard = ViewInFlightGuard::begin(&self.role, InFlightRoleRpc::Release);
        match self.with_session(|s| s.release(restore)) {
            Ok(sz) => {
                let _wg = self.role.role_write.lock().unwrap();
                {
                    let mut t = self.role.tracker.lock().unwrap();
                    rpc_guard.finish(&mut t);
                    t.finish_release(sz.generation, sz.conn, sz.owner_seq);
                }
                let _ = write_json(
                    &self.w,
                    ty::REPLY,
                    &json!({
                        "req": req,
                        "ok": true,
                        "role": "attach",
                        "cols": sz.cols,
                        "rows": sz.rows,
                    }),
                );
            }
            Err(e) => {
                let code = input_err_code(&e);
                let msg = format!("{e:#}");
                let _wg = self.role.role_write.lock().unwrap();
                let follow_up = {
                    let mut t = self.role.tracker.lock().unwrap();
                    rpc_guard.finish(&mut t);
                    if code == "not_owner" {
                        t.finish_release_err(false)
                    } else {
                        t.reconcile_client()
                    }
                };
                let mut frames = frame::encode_json(
                    ty::REPLY,
                    0,
                    &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(&msg)}}),
                );
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = write_frame(&self.w, &frames);
            }
        }
    }

    fn viewport(&mut self, req: u64, cols: u16, rows: u16) {
        self.viewport = Some(InputDims { cols, rows });
        match self.with_session(|s| s.viewport(cols, rows)) {
            Ok(()) => {
                let _ = write_json(&self.w, ty::REPLY, &json!({"req": req, "ok": true}));
            }
            Err(e) => {
                let _ = reply_err(&self.w, req, input_err_code(&e), &format!("{e:#}"));
            }
        }
    }

    /// Runs `f` on the session, opening another first if the host no longer
    /// has this one.
    fn with_session<T>(
        &mut self,
        f: impl Fn(&mut dyn InputSession) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        match f(&mut *self.session) {
            Err(e) if session_gone(&e) => {
                self.reopen()?;
                f(&mut *self.session)
            }
            r => r,
        }
    }
}

/// Parses a single `1..=4096` integer dimension from JSON `v`.
fn parse_dim(v: &Value) -> Option<u16> {
    let n = v.as_u64()?;
    let n = u16::try_from(n).ok()?;
    (1..=MAX_INPUT_DIM).contains(&n).then_some(n)
}

/// Parses required `cols` and `rows` (each `1..=4096`) from a request body.
pub(crate) fn parse_req_size(body: &Value) -> Result<(u16, u16), String> {
    let Some(cols) = body.get("cols").and_then(parse_dim) else {
        return Err(format!("cols and rows must be 1 to {MAX_INPUT_DIM}"));
    };
    let Some(rows) = body.get("rows").and_then(parse_dim) else {
        return Err(format!("cols and rows must be 1 to {MAX_INPUT_DIM}"));
    };
    Ok((cols, rows))
}

/// Parses optional `cols` and `rows`: either both absent/null, or both
/// integers in `1..=4096`.
pub(crate) fn parse_opt_size(body: &Value) -> Result<(Option<u16>, Option<u16>), String> {
    let raw_c = body.get("cols").filter(|v| !v.is_null());
    let raw_r = body.get("rows").filter(|v| !v.is_null());
    match (raw_c, raw_r) {
        (None, None) => Ok((None, None)),
        (Some(vc), Some(vr)) => {
            let (Some(c), Some(r)) = (parse_dim(vc), parse_dim(vr)) else {
                return Err(format!(
                    "cols and rows must both be 1 to {MAX_INPUT_DIM}, or both absent"
                ));
            };
            Ok((Some(c), Some(r)))
        }
        _ => Err(format!(
            "cols and rows must both be 1 to {MAX_INPUT_DIM}, or both absent"
        )),
    }
}

/// Parses an optional `{cols, rows}` object field (`viewport`, `restore`).
pub(crate) fn parse_opt_dims_field(body: &Value, field: &str) -> Result<Option<InputDims>, String> {
    let Some(v) = body.get(field).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(obj) = v.as_object() else {
        return Err(format!(
            "{field} must be an object with cols and rows (1 to {MAX_INPUT_DIM})"
        ));
    };
    let (Some(cols), Some(rows)) = (
        obj.get("cols").and_then(parse_dim),
        obj.get("rows").and_then(parse_dim),
    ) else {
        return Err(format!(
            "{field} cols and rows must be 1 to {MAX_INPUT_DIM}"
        ));
    };
    Ok(Some(InputDims { cols, rows }))
}

/// Parses `take` (or `subscribe { role: "own" }`) options using caller-specific
/// defaults for omitted `if_vacant` and `transient`. `allow_recall` enables
/// 1.9's recall-only `recall: true` (valid on `take`, not `subscribe`).
pub(crate) fn parse_take_args(
    body: &Value,
    default_if_vacant: bool,
    default_transient: bool,
    allow_recall: bool,
) -> Result<InputTake, String> {
    let (cols, rows) = parse_opt_size(body)?;
    let if_vacant = match body.get("if_vacant").filter(|v| !v.is_null()) {
        None => default_if_vacant,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| "if_vacant must be a boolean".to_string())?,
    };
    let transient = match body.get("transient").filter(|v| !v.is_null()) {
        None => default_transient,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| "transient must be a boolean".to_string())?,
    };
    let lease = match body.get("lease").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| "lease must be a string".to_string())?;
            if s.is_empty()
                || s.len() > MAX_INPUT_LEASE_BYTES
                || s.chars().any(agent_base::util::is_disallowed_identity_char)
            {
                return Err("lease must be a non-empty recall token".to_string());
            }
            if !transient {
                return Err("lease requires transient: true".to_string());
            }
            Some(s.to_string())
        }
    };
    let recall = if allow_recall {
        match body.get("recall").filter(|v| !v.is_null()) {
            None => false,
            Some(v) => v
                .as_bool()
                .ok_or_else(|| "recall must be a boolean".to_string())?,
        }
    } else {
        false
    };
    if recall && (!transient || lease.is_none()) {
        return Err("recall requires transient: true and lease".to_string());
    }
    Ok(InputTake {
        cols,
        rows,
        if_vacant,
        transient,
        lease,
        recall,
    })
}

/// Formats a successful `take` reply carrying size, `transient`, `generation`,
/// and `lease` whenever present.
pub(crate) fn take_reply_json(req: u64, sz: &InputSize) -> Value {
    let mut rep = serde_json::Map::new();
    rep.insert("req".into(), json!(req));
    rep.insert("ok".into(), json!(true));
    rep.insert("role".into(), json!("own"));
    if sz.cols > 0 {
        rep.insert("cols".into(), json!(sz.cols));
    }
    if sz.rows > 0 {
        rep.insert("rows".into(), json!(sz.rows));
    }
    if let Some(tr) = sz.transient {
        rep.insert("transient".into(), json!(tr));
    }
    if sz.generation > 0 {
        rep.insert("generation".into(), json!(sz.generation));
    }
    if !sz.lease.is_empty() {
        rep.insert("lease".into(), json!(sz.lease));
    }
    Value::Object(rep)
}

/// Formats a structured `owned` refusal reply, sanitizing `owner.client`.
pub(crate) fn owned_reply_json(req: u64, message: &str, owner: Option<&InputOwner>) -> Value {
    let mut err = serde_json::Map::new();
    err.insert("code".into(), json!("owned"));
    err.insert("message".into(), json!(clip(message)));
    if let Some(o) = owner {
        err.insert(
            "owner".into(),
            json!({
                "conn": o.conn,
                "client": agent_termd::sanitize_client(&o.client),
                "transient": o.transient,
            }),
        );
    }
    json!({"req": req, "ok": false, "error": Value::Object(err)})
}

/// Encodes an `EVENT role` frame with optional sanitized `reason`.
pub(crate) fn encode_role_event(handle: u32, role: &str, reason: Option<&str>) -> Vec<u8> {
    let clean_reason = reason
        .map(agent_termd::sanitize_client)
        .filter(|s| !s.is_empty());
    let ev = match clean_reason {
        Some(r) => json!({"ev": "role", "role": role, "reason": r}),
        None => json!({"ev": "role", "role": role}),
    };
    frame::encode_json(ty::EVENT, handle, &ev)
}

/// The termd error code a view is given for a failed take, resize, release or
/// viewport request.
pub(crate) fn input_err_code(e: &anyhow::Error) -> &'static str {
    let msg = format!("{e:#}");
    if msg.contains(OWNED) {
        "owned"
    } else if msg.contains(NOT_OWNER) {
        "not_owner"
    } else if msg.contains(NO_LEASE) {
        "no_lease"
    } else if msg.contains(UNSUPPORTED) || msg.contains("unknown input action") {
        "unsupported"
    } else if msg.contains("too_large") {
        "too_large"
    } else if msg.contains("busy") {
        "busy"
    } else if agent_bus::is_unanswered(e) {
        "unavailable"
    } else {
        "bad_request"
    }
}

/// Tells the view of a refused `INPUT`, as termd does: an `error` event on
/// the handle.
fn write_event_error(w: &Writer, handle: u32, code: &str, message: &str) -> std::io::Result<()> {
    let ev = json!({"ev": "error", "code": code, "message": clip(message)});
    write_frame(w, &frame::encode_json(ty::EVENT, handle, &ev))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(
        generation: u64,
        owner_seq: u64,
        conn: Option<u64>,
        transient: bool,
        reason: Option<&str>,
    ) -> ScreenOwnerObs {
        ScreenOwnerObs {
            generation,
            owner_seq,
            conn,
            transient,
            reason: reason.map(str::to_string),
        }
    }

    #[test]
    fn role_tracker_idle_foreign_take_and_reinstatement() {
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, false), (true, None));
        assert!(t.client_owner && t.truth_owner && !t.transient);

        // Foreign peer 9 takes transiently while viewer is idle.
        assert_eq!(
            t.on_screen_owner(obs(1, 3, Some(9), true, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert!(!t.client_owner && !t.truth_owner);

        // Foreign peer 9 leaves -> termd reinstates our durable conn 5.
        assert_eq!(
            t.on_screen_owner(obs(1, 4, Some(5), false, None)),
            Some(RoleEmit {
                owner: true,
                reason: None,
            })
        );
        assert!(t.client_owner && t.truth_owner && !t.transient);

        // Later `send` reply at same owner_seq produces no duplicate event.
        assert_eq!(t.finish_send(1, 5, 4, Some(true), ""), None);
    }

    #[test]
    fn role_tracker_subscribe_then_immediate_take_beats_send_state() {
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, true), (true, None));

        // Initial `send_state` EVENT owner(None, seq=1) arrives AFTER TakeReply(seq=2).
        assert_eq!(t.on_screen_owner(obs(1, 1, None, false, None)), None);
        assert!(t.client_owner && t.truth_owner && t.transient);

        // Own EVENT owner(5, seq=2) arrives -> already accounted for, no dup.
        assert_eq!(t.on_screen_owner(obs(1, 2, Some(5), true, None)), None);
        assert!(t.client_owner && t.truth_owner && t.transient);
    }

    #[test]
    fn role_tracker_take_then_rapid_release_beats_in_flight_owner() {
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, false), (true, None));
        t.finish_release(1, 5, 3);
        assert!(!t.client_owner && !t.truth_owner);

        // Late pre-release EVENT owner(5, seq=2) must NOT emit bogus `role own`.
        assert_eq!(t.on_screen_owner(obs(1, 2, Some(5), false, None)), None);
        assert!(!t.client_owner && !t.truth_owner);

        // Own release EVENT owner(None, seq=3) -> no-op.
        assert_eq!(t.on_screen_owner(obs(1, 3, None, false, None)), None);
        assert!(!t.client_owner);
    }

    #[test]
    fn role_tracker_early_owner_during_take_and_immediate_displacement() {
        // Subcase A: own EVENT owner arrives before TakeReply -> no spurious EVENT role own.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        t.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(t.on_screen_owner(obs(1, 2, Some(5), true, None)), None);
        assert_eq!(t.finish_take(1, 5, 2, true), (true, None));
        assert!(t.client_owner && t.truth_owner && t.transient);

        // Subcase B: own EVENT owner AND foreign displacement both arrive before TakeReply.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(1, 5, 1);
        t2.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(t2.on_screen_owner(obs(1, 2, Some(5), true, None)), None);
        assert_eq!(t2.on_screen_owner(obs(1, 3, Some(9), false, None)), None);
        assert_eq!(
            t2.finish_take(1, 5, 2, true),
            (
                false,
                Some(RoleEmit {
                    owner: false,
                    reason: None,
                })
            )
        );
        assert!(!t2.client_owner && !t2.truth_owner && !t2.transient);

        // Subcase C: unanswered `take` that actually succeeded in termd.
        let mut t3 = RoleTracker::default();
        t3.on_input_opened(1, 5, 1);
        t3.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(t3.on_screen_owner(obs(1, 2, Some(5), false, None)), None);
        assert_eq!(
            t3.finish_take_err(),
            Some(RoleEmit {
                owner: true,
                reason: None,
            })
        );
        assert!(t3.client_owner && t3.truth_owner);
    }

    #[test]
    fn role_tracker_early_owner_during_release_and_not_owner_error() {
        // Subcase A: release EVENT owner arrives before ReleaseReply -> no dup before reply.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, false), (true, None));
        t.rpc_in_flight = Some(InFlightRoleRpc::Release);
        assert_eq!(t.on_screen_owner(obs(1, 3, None, false, None)), None);
        t.finish_release(1, 5, 3);
        assert!(!t.client_owner && !t.truth_owner);

        // Subcase B: foreign peer displaced us before release -> `not_owner` emits attach.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(1, 5, 1);
        assert_eq!(t2.finish_take(1, 5, 2, false), (true, None));
        t2.rpc_in_flight = Some(InFlightRoleRpc::Release);
        assert_eq!(t2.on_screen_owner(obs(1, 3, Some(9), false, None)), None);
        assert_eq!(
            t2.finish_release_err(false),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert!(!t2.client_owner);

        // Subcase C: already attach -> force_attach error path stays silent (t128 follow-up #2).
        let mut t3 = RoleTracker::default();
        t3.on_input_opened(1, 5, 1);
        t3.rpc_in_flight = Some(InFlightRoleRpc::Release);
        assert_eq!(t3.finish_release_err(true), None);
    }

    #[test]
    fn role_tracker_stale_send_and_resize_cannot_revert_pushed_demotion() {
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, false), (true, None));

        // Foreign take at seq 3 pushes attach.
        assert_eq!(
            t.on_screen_owner(obs(1, 3, Some(9), false, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );

        // Stale send and resize replies from seq 2 must NOT revert to own.
        assert_eq!(t.finish_send(1, 5, 2, Some(true), ""), None);
        assert_eq!(t.finish_resize(1, 5, 2), (false, None));
        assert!(!t.client_owner && !t.truth_owner);

        // Resize `not_owner` before EVENT owner arrives must not swallow pending EVENT role attach.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(1, 5, 1);
        assert_eq!(t2.finish_take(1, 5, 2, false), (true, None));
        t2.finish_resize_not_owner(1, 2);
        assert!(t2.client_owner);
        assert_eq!(
            t2.on_screen_owner(obs(1, 3, Some(9), false, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
    }

    /// Upgrade ordering test: holding `(G, n)` must accept the new
    /// brain's `(G+1, 1)` (even if numeric `conn` is reused!) and reject a
    /// late `(G, n-1)` both before and after the upgrade.
    #[test]
    fn role_tracker_upgrade_accepts_next_gen_seq_1_and_rejects_late_old_gen() {
        // Direct screen-owner path: holding (G=2, n=10) with conn 3.
        let mut t = RoleTracker::default();
        t.on_input_opened(2, 3, 1);
        assert_eq!(t.finish_take(2, 3, 10, false), (true, None));
        assert_eq!((t.generation, t.owner_seq), (2, 10));

        // Late (G, n-1) = (2, 9) rejected before upgrade.
        assert_eq!(t.on_screen_owner(obs(2, 9, None, false, None)), None);
        assert!(t.client_owner);
        assert_eq!((t.generation, t.owner_seq), (2, 10));

        // Live upgrade: new brain sends (G+1, 1) = (3, 1) with a REUSED conn id 3!
        assert_eq!(
            t.on_screen_owner(obs(3, 1, Some(3), false, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert_eq!((t.generation, t.owner_seq), (3, 1));
        assert_eq!(t.input_conn, None);
        assert!(!t.client_owner && !t.truth_owner);

        // Late (G, n-1) = (2, 9) and late (G, n+1) = (2, 11) rejected after upgrade.
        assert_eq!(t.on_screen_owner(obs(2, 9, Some(3), false, None)), None);
        assert_eq!(t.on_screen_owner(obs(2, 11, Some(3), false, None)), None);
        assert_eq!((t.generation, t.owner_seq), (3, 1));
        assert!(!t.client_owner);

        // Also via `on_generation_change(3)` then `(3, 1)` then late `(2, 9)` and stale take.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(2, 3, 1);
        assert_eq!(t2.finish_take(2, 3, 10, true), (true, None));
        assert_eq!(
            t2.on_generation_change(3),
            Some(RoleEmit {
                owner: false,
                reason: Some("upgrade".to_string()),
            })
        );
        assert_eq!(t2.on_screen_owner(obs(3, 1, Some(3), false, None)), None);
        assert_eq!((t2.generation, t2.owner_seq), (3, 1));
        assert_eq!(t2.on_screen_owner(obs(2, 9, Some(3), false, None)), None);
        assert_eq!(
            t2.finish_take(2, 3, 11, true),
            (
                false,
                Some(RoleEmit {
                    owner: false,
                    reason: Some("upgrade".to_string()),
                })
            )
        );
    }

    #[test]
    fn role_tracker_post_upgrade_silent_resubscribe_and_race_with_gen_change() {
        // Case 1: upgrade clears `input_conn`; `do_take` silently resubscribes on gen 2
        // getting conn 7 at seq 2, and foreign conn 9 displaces at seq 3 before TakeReply.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, false), (true, None));
        assert_eq!(
            t.on_generation_change(2),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert_eq!(t.input_conn, None);

        t.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(t.on_screen_owner(obs(2, 2, Some(7), true, None)), None);
        assert_eq!(t.on_screen_owner(obs(2, 3, Some(9), false, None)), None);
        assert_eq!(
            t.finish_take(2, 7, 2, true),
            (
                false,
                Some(RoleEmit {
                    owner: false,
                    reason: None,
                })
            )
        );
        assert_eq!(t.input_conn, Some((2, 7)));
        assert_eq!((t.generation, t.owner_seq), (2, 3));

        // Case 2: input RPC takes on gen 2 BEFORE screen stream delivers `on_generation_change(2)`.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(1, 5, 1);
        assert_eq!(t2.finish_take(2, 7, 2, false), (true, None));
        // Late screen-side `on_generation_change(2)` must NOT wipe gen 2's input_conn or ownership.
        assert_eq!(t2.on_generation_change(2), None);
        assert_eq!(t2.input_conn, Some((2, 7)));
        assert!(t2.client_owner && t2.truth_owner);
        // Initial gen-2 send_state EVENT owner(None, 1) ignored (`1 <= 2`).
        assert_eq!(t2.on_screen_owner(obs(2, 1, None, false, None)), None);
        assert!(t2.client_owner);
    }

    #[test]
    fn role_tracker_transient_upgrade_cut_reason_without_duplicate() {
        // Cut EVENT owner arrives on gen 1 before gen 2 -> emits reason:"upgrade" once.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, true), (true, None));
        assert_eq!(
            t.on_screen_owner(obs(1, 3, None, false, Some("upgrade"))),
            Some(RoleEmit {
                owner: false,
                reason: Some("upgrade".to_string()),
            })
        );
        // Gen 2 arrives -> no duplicate EVENT role attach.
        assert_eq!(t.on_generation_change(2), None);
        assert!(!t.client_owner && t.input_conn.is_none());

        // Cut reinstates durable prior_owner conn 5 -> emits `role own` with NO reason.
        let mut t_prior = RoleTracker::default();
        t_prior.on_input_opened(1, 5, 1);
        assert_eq!(t_prior.finish_take(1, 5, 2, false), (true, None));
        assert_eq!(
            t_prior.on_screen_owner(obs(1, 3, Some(9), true, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert_eq!(
            t_prior.on_screen_owner(obs(1, 4, Some(5), false, Some("upgrade"))),
            Some(RoleEmit {
                owner: true,
                reason: None,
            })
        );
        // Then commit bumps gen 1 -> 2 -> durable owner demoted without upgrade reason.
        assert_eq!(
            t_prior.on_generation_change(2),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
    }

    #[test]
    fn role_tracker_reopen_recall_and_displaced_recall() {
        // Recall succeeds silently when client already believes it owns.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 2, true), (true, None));
        t.rpc_in_flight = Some(InFlightRoleRpc::Reopen);
        assert_eq!(t.on_screen_owner(obs(1, 3, Some(2), false, None)), None);
        t.on_input_opened(1, 8, 3);
        assert_eq!(t.on_screen_owner(obs(1, 4, Some(8), true, None)), None);
        assert_eq!(t.finish_reopen(true, 1, 8, 4, true, None), (true, None));
        assert!(t.client_owner && t.truth_owner && t.input_conn == Some((1, 8)));

        // Recall succeeds AFTER screen stream already pushed attach -> emits `role own`.
        let mut t2 = RoleTracker::default();
        t2.on_input_opened(1, 5, 1);
        assert_eq!(t2.finish_take(1, 5, 2, true), (true, None));
        assert_eq!(
            t2.on_screen_owner(obs(1, 3, Some(2), false, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        t2.rpc_in_flight = Some(InFlightRoleRpc::Reopen);
        t2.on_input_opened(1, 8, 3);
        assert_eq!(
            t2.finish_reopen(true, 1, 8, 4, true, None),
            (
                true,
                Some(RoleEmit {
                    owner: true,
                    reason: None,
                })
            )
        );

        // Recall succeeded at seq 4, but foreign 9 displaced at seq 5 before finish_reopen.
        let mut t3 = RoleTracker::default();
        t3.on_input_opened(1, 5, 1);
        assert_eq!(t3.finish_take(1, 5, 2, true), (true, None));
        t3.rpc_in_flight = Some(InFlightRoleRpc::Reopen);
        t3.on_input_opened(1, 8, 3);
        assert_eq!(t3.on_screen_owner(obs(1, 4, Some(8), true, None)), None);
        assert_eq!(t3.on_screen_owner(obs(1, 5, Some(9), false, None)), None);
        assert_eq!(
            t3.finish_reopen(true, 1, 8, 4, true, None),
            (
                false,
                Some(RoleEmit {
                    owner: false,
                    reason: None,
                })
            )
        );
    }

    #[test]
    fn role_tracker_watch_non_live_and_legacy_stay_quiet() {
        // Watch handle (`input_conn == None`): stays quiet across all EVENT owner frames.
        let mut watch = RoleTracker::default();
        assert_eq!(watch.on_screen_owner(obs(1, 1, None, false, None)), None);
        assert_eq!(watch.on_screen_owner(obs(1, 2, Some(9), false, None)), None);
        assert_eq!(watch.on_screen_owner(obs(2, 1, Some(1), false, None)), None);
        assert!(!watch.client_owner);

        // Legacy 1.8 / pre-t138 host (`conn == 0`, `owner_seq == 0`): derivation stays quiet,
        // RPC-based `finish_send` still emits role changes.
        let mut legacy = RoleTracker::default();
        legacy.on_input_opened(1, 0, 0);
        assert_eq!(legacy.input_conn, None);
        assert_eq!(legacy.finish_take(1, 0, 0, false), (true, None));
        assert_eq!(
            legacy.on_screen_owner(obs(1, 0, Some(9), false, None)),
            None
        );
        assert_eq!(
            legacy.on_screen_owner(obs(1, 2, Some(9), false, None)),
            None
        );
        assert!(legacy.client_owner);
        assert_eq!(
            legacy.finish_send(1, 0, 0, Some(false), ""),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
    }

    #[test]
    fn role_tracker_reset_instance_accepts_recreated_terminal_seq_1() {
        // Old terminal in generation 3 reaches owner_seq 7.
        let mut t = RoleTracker::default();
        t.on_input_opened(3, 10, 1);
        assert_eq!(t.finish_take(3, 10, 7, false), (true, None));
        assert!(t.client_owner);

        // Terminal exits/closes or is recreated in the SAME generation 3 with
        // owner_seq restarting at 1: reset_instance drops the (3, 7) high-water mark.
        t.reset_instance();
        assert_eq!(t.generation, 0);
        assert_eq!(t.owner_seq, 0);
        assert_eq!(t.input_conn, None);
        assert!(t.client_owner); // caller still knows client must be demoted if needed

        // Recreated terminal opens on generation 3, conn 11, owner_seq 1.
        t.on_input_opened(3, 11, 1);
        assert_eq!(t.generation, 3);
        assert_eq!(t.owner_seq, 1);
        assert_eq!(t.input_conn, Some((3, 11)));
        // Reconciling demotes the client from the old terminal's ownership.
        assert_eq!(
            t.reconcile_client(),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );

        // Taking on the recreated terminal at seq 2, then displaced at seq 3
        // (both < old terminal's seq 7!) must be accepted normally.
        assert_eq!(t.finish_take(3, 11, 2, false), (true, None));
        assert_eq!(
            t.on_screen_owner(obs(3, 3, Some(99), true, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert_eq!(
            t.on_screen_owner(obs(3, 4, Some(11), false, None)),
            Some(RoleEmit {
                owner: true,
                reason: None,
            })
        );
    }

    #[test]
    fn role_tracker_lossy_watch_gaps_and_idempotent_repeats() {
        // Watch streams are lossy: EVENT owner may be dropped and later
        // replaced by send_state on resync (producing gaps and equal-seq repeats).
        let mut t = RoleTracker::default();
        t.on_input_opened(2, 10, 1);
        assert_eq!(t.finish_take(2, 10, 2, false), (true, None));

        // Equal-seq repeat from send_state resync is idempotent.
        assert_eq!(t.on_screen_owner(obs(2, 2, Some(10), false, None)), None);
        assert_eq!(t.owner_seq, 2);
        assert!(t.client_owner);

        // Gap: seqs 3, 4 dropped; resync arrives at seq 6 with foreign owner 55.
        assert_eq!(
            t.on_screen_owner(obs(2, 6, Some(55), true, None)),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert_eq!(t.owner_seq, 6);
        assert!(!t.client_owner);

        // Repeat of seq 6 is idempotent; older seq 5 is rejected.
        assert_eq!(t.on_screen_owner(obs(2, 6, Some(55), true, None)), None);
        assert_eq!(t.on_screen_owner(obs(2, 5, Some(10), false, None)), None);
        assert!(!t.client_owner);

        // Gap: seqs 7, 8 dropped; resync arrives at seq 10 with durable owner 10 reinstated.
        assert_eq!(
            t.on_screen_owner(obs(2, 10, Some(10), false, None)),
            Some(RoleEmit {
                owner: true,
                reason: None,
            })
        );
        assert_eq!(t.owner_seq, 10);
        assert!(t.client_owner);

        // Repeat of seq 10 emits nothing.
        assert_eq!(t.on_screen_owner(obs(2, 10, Some(10), false, None)), None);
    }

    #[test]
    fn role_tracker_clear_live_conn_and_guard_drop_reconcile() {
        // Review item 1a: `clear_live_conn` resets `truth_owner = client_owner`
        // so an `EVENT owner(us)` suppressed during an interrupted `take` cannot
        // leak across reconnects and trigger a bogus `role own` on `owned`.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        t.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(t.on_screen_owner(obs(1, 2, Some(5), true, None)), None);
        assert!(t.truth_owner && !t.client_owner);

        t.clear_live_conn();
        assert!(
            !t.truth_owner && !t.client_owner,
            "clear_live_conn must reset stale truth_owner to client_owner"
        );
        t.on_input_opened(1, 9, 2);
        t.rpc_in_flight = Some(InFlightRoleRpc::Take);
        assert_eq!(
            t.finish_take_err(),
            None,
            "owned refusal after reconnect must not emit bogus EVENT role own"
        );

        // Review item 1b: dropping an armed outermost `ViewInFlightGuard`
        // records `needs_reconcile = true`, and the next role-writing point
        // reconciles even on an idempotent repeat or stale/empty reply.
        let role = Arc::new(ViewRole::default());
        {
            let mut tr = role.tracker.lock().unwrap();
            tr.on_input_opened(1, 5, 1);
            assert_eq!(tr.finish_take(1, 5, 2, false), (true, None));
        }
        {
            let _guard = ViewInFlightGuard::begin(&role, InFlightRoleRpc::Reopen);
            assert_eq!(
                role.tracker
                    .lock()
                    .unwrap()
                    .on_screen_owner(obs(1, 3, Some(9), false, None)),
                None
            );
            // Guard drops armed without explicit `finish` / `reconcile_client`.
        }
        {
            let mut tr = role.tracker.lock().unwrap();
            assert!(tr.needs_reconcile);
            assert!(tr.client_owner && !tr.truth_owner);
            // Equal-seq repeat on screen stream still honors `needs_reconcile`.
            assert_eq!(
                tr.on_screen_owner(obs(1, 3, Some(9), false, None)),
                Some(RoleEmit {
                    owner: false,
                    reason: None,
                })
            );
            assert!(!tr.needs_reconcile && !tr.client_owner);
        }

        // Also check `finish_send` with `owner: None` honors `needs_reconcile`.
        {
            let mut tr = role.tracker.lock().unwrap();
            assert_eq!(tr.finish_take(1, 5, 4, false), (true, None));
        }
        {
            let _guard = ViewInFlightGuard::begin(&role, InFlightRoleRpc::Reopen);
            assert_eq!(
                role.tracker
                    .lock()
                    .unwrap()
                    .on_screen_owner(obs(1, 5, Some(9), false, None)),
                None
            );
        }
        {
            let mut tr = role.tracker.lock().unwrap();
            assert_eq!(
                tr.finish_send(1, 5, 4, None, ""),
                Some(RoleEmit {
                    owner: false,
                    reason: None,
                })
            );
            assert!(!tr.needs_reconcile && !tr.client_owner);
        }
    }

    #[test]
    fn role_tracker_rollout_step1_old_host_new_termd_ignores_screen_owner_seq() {
        // Review item 5: rollout step 1 (old serving host with new termd).
        // Input replies carry `conn = 0, owner_seq = 0`, while screen stream
        // forwards `EVENT owner` with `owner_seq > 0` verbatim.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 0, 0);
        assert!(!t.host_role_push);
        assert_eq!(t.finish_take(1, 0, 0, true), (true, None));

        // Screen `EVENT owner` with `owner_seq = 5` must NOT advance the mark.
        assert_eq!(t.on_screen_owner(obs(1, 5, Some(99), false, None)), None);
        assert_eq!(t.owner_seq, 0);
        assert!(t.client_owner && t.truth_owner);

        // `resize` returning `not_owner` must clear ownership (matching pre-push
        // code) instead of turning into a no-op because `owner_seq` moved.
        t.finish_resize_not_owner(1, 0);
        assert!(!t.client_owner && !t.truth_owner);

        // Next `send` reporting `owner: Some(false)` must NOT emit a bogus
        // `EVENT role attach` that the old code never emitted.
        assert_eq!(t.finish_send(1, 0, 0, Some(false), ""), None);

        // Reinstated `resize` on an old host must set ownership silently
        // without emitting `EVENT role own` ahead of `REPLY ok`.
        assert_eq!(t.finish_resize(1, 0, 0), (true, None));
        assert!(t.client_owner && t.truth_owner);
    }

    #[test]
    fn role_tracker_finish_reopen_adopted_zero_conn_seq_clears_host_role_push() {
        // Adopted recall carrying `conn == 0 && owner_seq == 0` must clear
        // `host_role_push`, `input_conn`, and `owner_seq`, matching the other
        // downgrade paths.
        let mut t = RoleTracker::default();
        t.on_input_opened(1, 5, 1);
        assert_eq!(t.finish_take(1, 5, 4, true), (true, None));
        assert!(t.host_role_push);
        assert_eq!(t.input_conn, Some((1, 5)));

        t.rpc_in_flight = Some(InFlightRoleRpc::Reopen);
        assert_eq!(t.finish_reopen(true, 1, 0, 0, true, None), (true, None));
        assert!(!t.host_role_push);
        assert_eq!(t.input_conn, None);
        assert_eq!(t.owner_seq, 0);
        assert!(t.client_owner && t.truth_owner && t.transient);
        // Subsequent screen `EVENT owner` with `owner_seq` stays ignored.
        assert_eq!(t.on_screen_owner(obs(1, 5, Some(99), false, None)), None);
        assert_eq!(t.owner_seq, 0);
    }

    #[test]
    fn single_view_pump_reopen_failure_reconciles_suppressed_event() {
        // Review item 2: a failing `Pump::reopen()` must reconcile any
        // `EVENT owner` suppressed while `Reopen` was in flight under `role_write`.
        use g3d_wire::frame::FrameDecoder;
        use std::io::Read;
        use std::os::unix::net::UnixStream;

        struct StubSession;
        impl InputSession for StubSession {
            fn handle(&self) -> u32 {
                7
            }
            fn send(&mut self, _: u64, _: Vec<InputItem>) -> anyhow::Result<InputSent> {
                anyhow::bail!("unused")
            }
            fn take(&mut self, _: InputTake) -> anyhow::Result<InputSize> {
                anyhow::bail!("unused")
            }
            fn resize(&mut self, _: u16, _: u16) -> anyhow::Result<InputSize> {
                anyhow::bail!("unused")
            }
            fn release(&mut self, _: Option<InputDims>) -> anyhow::Result<InputSize> {
                anyhow::bail!("unused")
            }
            fn viewport(&mut self, _: u16, _: u16) -> anyhow::Result<()> {
                anyhow::bail!("unused")
            }
        }

        struct FailOpenAfterEvent {
            role: Arc<ViewRole>,
        }
        impl Input for FailOpenAfterEvent {
            fn open(&self, _: Option<InputDims>) -> anyhow::Result<Box<dyn InputSession>> {
                let mut tr = self.role.tracker.lock().unwrap();
                assert_eq!(tr.rpc_in_flight, Some(InFlightRoleRpc::Reopen));
                // Foreign takeover arrives while `Reopen` is in flight -> suppressed.
                assert_eq!(tr.on_screen_owner(obs(1, 3, Some(99), false, None)), None);
                anyhow::bail!("simulated reopen failure")
            }
        }

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w: Writer = Arc::new(Mutex::new(sock_w));
        let role = Arc::new(ViewRole::default());
        {
            let mut tr = role.tracker.lock().unwrap();
            tr.on_input_opened(1, 5, 1);
            assert_eq!(tr.finish_take(1, 5, 2, false), (true, None));
        }

        let mut pump = Pump {
            input: Arc::new(FailOpenAfterEvent {
                role: Arc::clone(&role),
            }),
            session: Box::new(StubSession),
            viewport: None,
            seq: 0,
            role: Arc::clone(&role),
            handle: 7,
            w,
            queue: Arc::default(),
        };

        assert!(pump.reopen().is_err());
        assert!(
            !role.tracker.lock().unwrap().client_owner,
            "failed reopen must reconcile suppressed foreign takeover"
        );

        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 1024];
        let n = sock_r.read(&mut buf).unwrap();
        dec.feed(&buf[..n]);
        let f = dec
            .next_frame()
            .unwrap()
            .expect("expected EVENT role attach");
        assert_eq!(f.ty, ty::EVENT);
        assert_eq!(f.stream, 7);
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v, json!({"ev": "role", "role": "attach"}));
    }

    #[test]
    fn single_view_pump_release_non_not_owner_error_preserves_legacy_ownership() {
        // Review item 4: on an old host (`conn = 0, owner_seq = 0`), a `release`
        // error whose code is NOT `not_owner` must preserve ownership (matching
        // the mux and pre-push code); only `not_owner` clears it silently.
        use g3d_wire::frame::FrameDecoder;
        use std::io::Read;
        use std::os::unix::net::UnixStream;

        struct LegacySession {
            release_err: String,
        }
        impl InputSession for LegacySession {
            fn handle(&self) -> u32 {
                7
            }
            fn send(&mut self, _: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent> {
                Ok(InputSent {
                    written: vec![items.len() as u64],
                    owner: Some(false),
                    generation: 1,
                    ..Default::default()
                })
            }
            fn take(&mut self, _: InputTake) -> anyhow::Result<InputSize> {
                anyhow::bail!("unused")
            }
            fn resize(&mut self, _: u16, _: u16) -> anyhow::Result<InputSize> {
                anyhow::bail!("unused")
            }
            fn release(&mut self, _: Option<InputDims>) -> anyhow::Result<InputSize> {
                anyhow::bail!("{}", self.release_err)
            }
            fn viewport(&mut self, _: u16, _: u16) -> anyhow::Result<()> {
                anyhow::bail!("unused")
            }
        }

        struct UnusedInput;
        impl Input for UnusedInput {
            fn open(&self, _: Option<InputDims>) -> anyhow::Result<Box<dyn InputSession>> {
                anyhow::bail!("unused")
            }
        }

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w: Writer = Arc::new(Mutex::new(sock_w));
        let role = Arc::new(ViewRole::default());
        {
            let mut tr = role.tracker.lock().unwrap();
            tr.on_input_opened(1, 0, 0);
            assert_eq!(tr.finish_take(1, 0, 0, false), (true, None));
        }

        let mut pump = Pump {
            input: Arc::new(UnusedInput),
            session: Box::new(LegacySession {
                release_err: "busy: try again".into(),
            }),
            viewport: None,
            seq: 0,
            role: Arc::clone(&role),
            handle: 7,
            w: Arc::clone(&w),
            queue: Arc::default(),
        };

        // 1. Non-`not_owner` release error must keep legacy ownership intact.
        pump.release(10, None);
        {
            let tr = role.tracker.lock().unwrap();
            assert!(
                tr.client_owner && tr.truth_owner,
                "non-not_owner release error on old host must not clear ownership"
            );
        }
        // Subsequent `send` with `owner: Some(false)` must still emit `EVENT role attach`.
        pump.send(&[Queued::Bytes(b"x".to_vec())]);
        assert!(!role.tracker.lock().unwrap().client_owner);

        // Drain the two frames: REPLY err (busy) + EVENT role attach.
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 2048];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            let n = sock_r.read(&mut buf).unwrap();
            dec.feed(&buf[..n]);
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
        }
        let v0: Value = serde_json::from_slice(&frames[0].payload).unwrap();
        assert_eq!(v0["req"], 10);
        assert_eq!(v0["error"]["code"], "busy");
        let v1: Value = serde_json::from_slice(&frames[1].payload).unwrap();
        assert_eq!(v1, json!({"ev": "role", "role": "attach"}));

        // 2. `not_owner` error on old host still clears legacy ownership silently.
        {
            let mut tr = role.tracker.lock().unwrap();
            assert_eq!(tr.finish_take(1, 0, 0, false), (true, None));
        }
        pump.session = Box::new(LegacySession {
            release_err: NOT_OWNER.into(),
        });
        pump.release(11, None);
        {
            let tr = role.tracker.lock().unwrap();
            assert!(
                !tr.client_owner && !tr.truth_owner,
                "not_owner release error on old host must clear ownership"
            );
        }
        let n = sock_r.read(&mut buf).unwrap();
        dec.feed(&buf[..n]);
        let f = dec.next_frame().unwrap().expect("expected REPLY not_owner");
        let v2: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v2["req"], 11);
        assert_eq!(v2["error"]["code"], "not_owner");
        assert!(dec.next_frame().unwrap().is_none());
    }
}
