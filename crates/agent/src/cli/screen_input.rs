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
//! termd tells it, an `error` event. Its `take` and `resize` go in the same
//! order, each alone. The view's screen is a separate `watch` stream: typing
//! never touches it.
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
    AgentRef, Context, InputItem, InputKey, InputSent, InputSize, MAX_INPUT_BATCH, MAX_INPUT_ITEMS,
    RpcClient,
};
use agent_service::AgentService;
use agent_termd::input::{NOT_OWNER, OWNED, Relay};
use g3d_wire::frame::{self, ty};
use serde_json::{Value, json};

use super::root::BusConnector;
use super::screen::{Writer, clip, reply_err, write_frame, write_json};

/// How long a view's take lasts with nothing from the view (no key, paste,
/// `INPUT`, take or resize): then it is released, the size put back, and the
/// view told its role is `attach` again.
pub(crate) const TAKE_IDLE: Duration = Duration::from_secs(15 * 60);

/// How a view types: where its input goes, whether its take may take the
/// terminal from another owner (`--force-take`), and how long a take lasts
/// with nothing from the view ([`TAKE_IDLE`]).
pub(crate) struct Typing {
    pub input: Arc<dyn Input>,
    pub force_take: bool,
    pub take_idle: Duration,
}

/// Where a view's input sessions are opened: the agent's host over the bus,
/// or this process's relay.
pub(crate) trait Input: Send + Sync {
    fn open(&self) -> anyhow::Result<Box<dyn InputSession>>;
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
    /// Sends a batch. An error whose cause is [`Ambiguous`] means the batch
    /// may have been typed.
    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent>;
    fn take(&mut self, cols: u16, rows: u16, force: bool) -> anyhow::Result<InputSize>;
    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize>;
    fn release(&mut self) -> anyhow::Result<InputSize>;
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
    fn open(&self) -> anyhow::Result<Box<dyn InputSession>> {
        let nc = (self.connect)()?;
        let client = RpcClient::new(nc.clone(), Duration::ZERO);
        let viewer = nc.declare_viewer().ok();
        let viewer_id = viewer.as_ref().map_or("", agent_bus::ViewerToken::id);
        let opened = match client.input_open_agent(
            &Context::background(),
            &self.agent,
            &self.from,
            viewer_id,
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

    fn take(&mut self, cols: u16, rows: u16, force: bool) -> anyhow::Result<InputSize> {
        self.client.input_take(
            &Context::background(),
            &self.host,
            &self.session,
            cols,
            rows,
            force,
        )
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

    fn release(&mut self) -> anyhow::Result<InputSize> {
        self.client
            .input_release(&Context::background(), &self.host, &self.session)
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
    fn open(&self) -> anyhow::Result<Box<dyn InputSession>> {
        let o = agent_service::open_input(&self.svc, &self.relay, &self.name, &self.from)?;
        Ok(Box::new(LocalSession {
            relay: self.relay.clone(),
            session: o.session,
            handle: o.handle,
        }))
    }
}

struct LocalSession {
    relay: Relay,
    session: String,
    handle: u32,
}

fn size(s: agent_termd::input::Size) -> InputSize {
    InputSize {
        cols: s.cols,
        rows: s.rows,
    }
}

impl InputSession for LocalSession {
    fn handle(&self) -> u32 {
        self.handle
    }

    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent> {
        let items = agent_service::input_items(&items)?;
        let s = self.relay.send(&self.session, seq, items)?;
        Ok(agent_service::input_sent(s))
    }

    fn take(&mut self, cols: u16, rows: u16, force: bool) -> anyhow::Result<InputSize> {
        let side = |n: u16| (n > 0).then_some(n);
        self.relay
            .take(&self.session, side(cols), side(rows), force)
            .map(size)
    }

    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize> {
        self.relay.resize(&self.session, cols, rows).map(size)
    }

    fn release(&mut self) -> anyhow::Result<InputSize> {
        self.relay.release(&self.session).map(size)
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
        cols: u16,
        rows: u16,
    },
    Resize {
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
            | Queued::Resize { req, .. } => Some(*req),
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

struct Queue {
    items: VecDeque<Queued>,
    /// What `items` count against [`MAX_QUEUE_BYTES`].
    bytes: usize,
    closed: bool,
    /// When the view last sent something to type, take or resize.
    last_view: Instant,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            items: VecDeque::new(),
            bytes: 0,
            closed: false,
            last_view: Instant::now(),
        }
    }
}

impl Queue {
    /// The next thing to do: a batch of items (up to a send's caps), or one
    /// take or resize.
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

/// How often a view with nothing to send tells the host its session is in
/// use, so it doesn't idle out while the view is there.
const KEEPALIVE: Duration = Duration::from_secs(20);

/// How long a closing view's queued input still gets to go out.
const CLOSE_DRAIN: Duration = Duration::from_secs(1);

/// A view's typing: its queue, and the thread sending it on.
pub(crate) struct ViewInput {
    handle: u32,
    queue: Shared,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ViewInput {
    /// Opens an input session for a view of terminal `handle` and starts
    /// sending what it types. With `own`, it takes the terminal first, at
    /// that size (0 keeps a side). Returns the view's typing, and the size
    /// after the take when it owns the terminal.
    pub(crate) fn start(
        typing: &Typing,
        w: &Writer,
        handle: u32,
        own: Option<(u16, u16)>,
    ) -> anyhow::Result<(ViewInput, Option<InputSize>)> {
        let mut session = typing.input.open()?;
        if session.handle() != handle {
            anyhow::bail!(
                "the input session is for handle {}, the screen for {handle}",
                session.handle()
            );
        }
        let taken = own.and_then(|(cols, rows)| session.take(cols, rows, typing.force_take).ok());
        let queue: Shared = Arc::default();
        let mut pump = Pump {
            input: Arc::clone(&typing.input),
            force_take: typing.force_take,
            take_idle: typing.take_idle,
            session,
            seq: 0,
            owner: taken.is_some(),
            handle,
            w: Arc::clone(w),
            queue: Arc::clone(&queue),
        };
        let thread = std::thread::Builder::new()
            .name("screen-input".into())
            .spawn(move || pump.run())
            .map_err(|e| anyhow::anyhow!("no thread for the view's input: {e}"))?;
        Ok((
            ViewInput {
                handle,
                queue,
                thread: Some(thread),
            },
            taken,
        ))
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
        queue.last_view = Instant::now();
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

    /// Handles a view's `key`, `paste`, `take` or `resize` request (`op`,
    /// numbered `req`); returns false for any other op, which isn't typing.
    pub(crate) fn request(&self, w: &Writer, req: u64, op: &str, body: &Value) -> bool {
        let handle = body.get("handle").and_then(Value::as_u64);
        if matches!(op, "key" | "paste" | "take" | "resize")
            && handle != Some(u64::from(self.handle))
        {
            let _ = reply_err(
                w,
                req,
                "not_subscribed",
                &format!("not subscribed to handle {}", handle.unwrap_or_default()),
            );
            return true;
        }
        let bad = |e: serde_json::Error| {
            let _ = reply_err(w, req, "bad_request", &format!("{op}: {e}"));
        };
        let side = |k: &str| {
            body.get(k)
                .and_then(Value::as_u64)
                .map_or(0, |n| u16::try_from(n).unwrap_or(u16::MAX))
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
                Err(e) => bad(e),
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
                Err(e) => bad(e),
            },
            "take" => self.push(
                w,
                Queued::Take {
                    req,
                    cols: side("cols"),
                    rows: side("rows"),
                },
            ),
            "resize" => {
                let (cols, rows) = (side("cols"), side("rows"));
                if cols == 0 || rows == 0 {
                    let _ = reply_err(w, req, "bad_request", "resize needs cols and rows");
                } else {
                    self.push(w, Queued::Resize { req, cols, rows });
                }
            }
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
    force_take: bool,
    take_idle: Duration,
    session: Box<dyn InputSession>,
    seq: u64,
    owner: bool,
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
            let mut take_idle = false;
            while q.items.is_empty() && !q.closed {
                let mut wait_for: Option<Duration> = if self.session.watched() {
                    None
                } else {
                    Some(KEEPALIVE.saturating_sub(last.elapsed()))
                };
                if self.owner {
                    let idle = self.take_idle.saturating_sub(q.last_view.elapsed());
                    if idle.is_zero() {
                        take_idle = true;
                        break;
                    }
                    wait_for = Some(match wait_for {
                        Some(left) => left.min(idle),
                        None => idle,
                    });
                }
                match wait_for {
                    Some(left) if left.is_zero() => break,
                    Some(left) => {
                        q = cv.wait_timeout(q, left).unwrap().0;
                    }
                    None => {
                        q = cv.wait(q).unwrap();
                    }
                }
            }
            if q.closed {
                drop(q);
                return self.drain_on_close();
            }
            if take_idle {
                // Retried after another idle spell if the release fails.
                q.last_view = Instant::now();
                drop(q);
                self.release_idle();
                continue;
            }
            let (batch, one) = q.next();
            drop(q);
            last = Instant::now();
            match one {
                Some(Queued::Take { req, cols, rows }) => self.take(req, cols, rows),
                Some(Queued::Resize { req, cols, rows }) => self.resize(req, cols, rows),
                // An empty batch, when nothing came: the keepalive.
                _ => self.send(&batch),
            }
        }
    }

    /// The view closed: what it queued still goes, for up to
    /// [`CLOSE_DRAIN`]; a take or resize no longer matters.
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

    /// The view's take went unused for [`TAKE_IDLE`]: released, the size put
    /// back, and the view told.
    fn release_idle(&mut self) {
        if self.with_session(|s, _| s.release()).is_ok() {
            self.set_owner(false);
        }
    }

    /// Follows the host's word on whether the session owns the terminal,
    /// telling the view when that changed.
    fn set_owner(&mut self, owner: bool) {
        if owner == self.owner {
            return;
        }
        self.owner = owner;
        let ev = json!({"ev": "role", "role": if owner { "own" } else { "attach" }});
        let _ = write_frame(&self.w, &frame::encode_json(ty::EVENT, self.handle, &ev));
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
            self.set_owner(owner);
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
        let session = self.input.open()?;
        if session.handle() != self.handle {
            anyhow::bail!("the agent's terminal came back as another handle");
        }
        self.session = session;
        self.seq = 0;
        self.set_owner(false);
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

    fn take(&mut self, req: u64, cols: u16, rows: u16) {
        let res = self.with_session(|s, force| s.take(cols, rows, force));
        match res {
            Ok(_) => {
                self.owner = true;
                let _ = write_json(
                    &self.w,
                    ty::REPLY,
                    &json!({"req": req, "ok": true, "role": "own"}),
                );
            }
            Err(e) => {
                let _ = reply_err(&self.w, req, code_of(&e), &format!("{e:#}"));
            }
        }
    }

    fn resize(&mut self, req: u64, cols: u16, rows: u16) {
        match self.with_session(|s, _| s.resize(cols, rows)) {
            Ok(_) => {
                let _ = write_json(&self.w, ty::REPLY, &json!({"req": req, "ok": true}));
            }
            Err(e) => {
                let _ = reply_err(&self.w, req, code_of(&e), &format!("{e:#}"));
            }
        }
    }

    /// Runs `f` on the session, opening another first if the host no longer
    /// has this one.
    fn with_session<T>(
        &mut self,
        f: impl Fn(&mut dyn InputSession, bool) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        match f(&mut *self.session, self.force_take) {
            Err(e) if session_gone(&e) => {
                self.reopen()?;
                f(&mut *self.session, self.force_take)
            }
            r => r,
        }
    }
}

/// The termd error code a view is given for a failed take or resize.
fn code_of(e: &anyhow::Error) -> &'static str {
    let msg = format!("{e:#}");
    if msg.contains(OWNED) {
        "owned"
    } else if msg.contains(NOT_OWNER) {
        "not_owner"
    } else if msg.contains("too_large") {
        "too_large"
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
