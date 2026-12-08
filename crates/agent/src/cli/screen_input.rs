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
        }))
    }
}

struct LocalSession {
    relay: Relay,
    session: String,
    handle: u32,
    generation: u64,
}

fn sized(s: agent_termd::input::Sized) -> InputSize {
    InputSize {
        cols: s.cols,
        rows: s.rows,
        generation: s.generation,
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

/// Ownership state shared between the input pump and the screen forwarder so a
/// brain generation change immediately informs even an idle owner without
/// duplicate `EVENT role` frames.
#[derive(Default)]
pub(crate) struct ViewRole {
    owner: bool,
    transient: bool,
    generation: u64,
}

impl ViewRole {
    /// Records a brain generation change observed on the screen stream; returns
    /// `Some(reason)` when ownership ended because of the change so the caller
    /// writes `EVENT role { role: "attach", reason? }` before `REPAINT`.
    pub(crate) fn on_generation_change(&mut self, new_gen: u64) -> Option<Option<&'static str>> {
        if new_gen == 0 {
            return None;
        }
        let changed = self.generation == 0 || new_gen != self.generation;
        self.generation = new_gen;
        if self.owner && changed {
            let reason = self.transient.then_some("upgrade");
            self.owner = false;
            self.transient = false;
            return Some(reason);
        }
        None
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
    role: Arc<Mutex<ViewRole>>,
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
        let open_gen = session.generation();
        let mut role_state = ViewRole {
            owner: false,
            transient: false,
            generation: open_gen,
        };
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
                    role_state.owner = true;
                    role_state.transient = sz.transient.unwrap_or(want_transient);
                    if sz.generation > 0 {
                        role_state.generation = sz.generation;
                    }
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
        let role = Arc::new(Mutex::new(role_state));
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

    pub(crate) fn role_state(&self) -> Arc<Mutex<ViewRole>> {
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
    role: Arc<Mutex<ViewRole>>,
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
    fn set_owner(&mut self, owner: bool, generation: u64, role_reason: &str) {
        let emit = {
            let mut r = self.role.lock().unwrap();
            let gen_changed = generation > 0 && r.generation > 0 && generation != r.generation;
            if generation > 0 {
                r.generation = generation;
            }
            if owner == r.owner {
                None
            } else {
                let reason = if !role_reason.is_empty() {
                    Some(role_reason.to_string())
                } else if !owner && r.transient && gen_changed {
                    Some("upgrade".to_string())
                } else {
                    None
                };
                r.owner = owner;
                if !owner {
                    r.transient = false;
                }
                Some((if owner { "own" } else { "attach" }, reason))
            }
        };
        if let Some((role, reason)) = emit {
            let _ = write_frame(
                &self.w,
                &encode_role_event(self.handle, role, reason.as_deref()),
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
        if let Ok(s) = &res
            && let Some(owner) = s.owner
        {
            self.set_owner(owner, s.generation, &s.role_reason);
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

    fn reopen(&mut self) -> anyhow::Result<()> {
        let session = self.input.open(self.viewport)?;
        if session.handle() != self.handle {
            anyhow::bail!("the agent's terminal came back as another handle");
        }
        let generation = session.generation();
        self.session = session;
        self.seq = 0;
        self.set_owner(false, generation, "");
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
        let want_transient = opts.transient;
        let res = self.with_session(|s| s.take(opts.clone()));
        match res {
            Ok(sz) if sz.owned.is_some() => {
                let owned = sz.owned.unwrap();
                let _ = write_json(
                    &self.w,
                    ty::REPLY,
                    &owned_reply_json(req, &owned.message, owned.owner.as_ref()),
                );
            }
            Ok(sz) => {
                let is_transient = sz.transient.unwrap_or(want_transient);
                let stale_gen = {
                    let mut r = self.role.lock().unwrap();
                    if sz.generation > 0 && r.generation > 0 && sz.generation < r.generation {
                        r.owner = false;
                        r.transient = false;
                        true
                    } else {
                        r.owner = true;
                        r.transient = is_transient;
                        if sz.generation > r.generation {
                            r.generation = sz.generation;
                        }
                        false
                    }
                };
                let mut frames = frame::encode_json(ty::REPLY, 0, &take_reply_json(req, &sz));
                if stale_gen {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        "attach",
                        is_transient.then_some("upgrade"),
                    ));
                }
                let _ = write_frame(&self.w, &frames);
            }
            Err(e) => {
                let code = input_err_code(&e);
                if code == "owned" {
                    let _ = write_json(
                        &self.w,
                        ty::REPLY,
                        &owned_reply_json(req, &format!("{e:#}"), None),
                    );
                } else {
                    let _ = reply_err(&self.w, req, code, &format!("{e:#}"));
                }
            }
        }
    }

    fn resize(&mut self, req: u64, cols: u16, rows: u16) {
        match self.with_session(|s| s.resize(cols, rows)) {
            Ok(sz) => {
                {
                    let mut r = self.role.lock().unwrap();
                    if !(sz.generation > 0 && r.generation > 0 && sz.generation < r.generation) {
                        if !r.owner {
                            r.owner = true;
                        }
                        if sz.generation > r.generation {
                            r.generation = sz.generation;
                        }
                    }
                }
                let _ = write_json(&self.w, ty::REPLY, &json!({"req": req, "ok": true}));
            }
            Err(e) => {
                let code = input_err_code(&e);
                if code == "not_owner" {
                    let mut r = self.role.lock().unwrap();
                    r.owner = false;
                    r.transient = false;
                }
                let _ = reply_err(&self.w, req, code, &format!("{e:#}"));
            }
        }
    }

    fn release(&mut self, req: u64, restore: Option<InputDims>) {
        match self.with_session(|s| s.release(restore)) {
            Ok(sz) => {
                {
                    let mut r = self.role.lock().unwrap();
                    r.owner = false;
                    r.transient = false;
                    if sz.generation > r.generation {
                        r.generation = sz.generation;
                    }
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
                if code == "not_owner" {
                    let mut r = self.role.lock().unwrap();
                    r.owner = false;
                    r.transient = false;
                }
                let _ = reply_err(&self.w, req, code, &format!("{e:#}"));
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
