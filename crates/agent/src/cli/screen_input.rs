//! `agent screen`'s typing: what a view that subscribed as `attach` (or
//! `own`) sends goes to the agent's terminal through an input session of its
//! own, on the agent's host (the bus's `input` op), or in this process for an
//! agent here.
//!
//! The view's `INPUT` frames and its `key` and `paste` requests are queued in
//! the order they came, and one thread per view sends them on: one batch in
//! flight at a time, what came meanwhile going in the next. Each batch has
//! its own `seq`, so a batch sent again after the bus lost the answer types
//! nothing twice. A key or paste request is answered once its batch is
//! applied, with what termd made of it; a refused `INPUT` is told as termd
//! tells it, an `error` event. Its `take` and `resize` go in the same order,
//! each alone. The view's screen is a separate `watch` stream: typing never
//! touches it.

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

/// How a view types: where its input goes, and whether its take may take
/// the terminal from another owner (`--force-take`).
pub(crate) struct Typing {
    pub input: Arc<dyn Input>,
    pub force_take: bool,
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
    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent>;
    fn take(&mut self, cols: u16, rows: u16, force: bool) -> anyhow::Result<InputSize>;
    fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<InputSize>;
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
        let opened = match client.input_open(&Context::background(), &self.agent, &self.from) {
            Ok(o) => o,
            Err(e) => {
                nc.close();
                return Err(e);
            }
        };
        Ok(Box::new(RemoteSession {
            host: self.agent.host.clone(),
            client,
            nc,
            session: opened.session,
            handle: opened.handle,
        }))
    }
}

struct RemoteSession {
    host: String,
    client: RpcClient,
    nc: agent_bus::Conn,
    session: String,
    handle: u32,
}

/// How many times a batch the bus didn't answer is sent again (same `seq`:
/// the host applies it once).
const SEND_RETRIES: usize = 2;

impl InputSession for RemoteSession {
    fn handle(&self) -> u32 {
        self.handle
    }

    fn send(&mut self, seq: u64, items: Vec<InputItem>) -> anyhow::Result<InputSent> {
        let mut tries = 0;
        loop {
            let res = self.client.input_send(
                &Context::background(),
                &self.host,
                &self.session,
                seq,
                items.clone(),
            );
            match res {
                Err(e) if tries < SEND_RETRIES && agent_bus::is_unanswered(&e) => tries += 1,
                r => return r,
            }
        }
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
}

impl Drop for RemoteSession {
    fn drop(&mut self) {
        let _ = self
            .client
            .input_close(&Context::background(), &self.host, &self.session);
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
        Ok(InputSent {
            seq: s.seq,
            written: s.written,
            duplicate: s.duplicate,
            failed: s.failed.map(|f| agent_bus::InputFailed {
                item: f.item,
                code: f.code,
                message: f.message,
            }),
        })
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

#[derive(Default)]
struct Queue {
    items: VecDeque<Queued>,
    closed: bool,
}

/// How often a view with nothing to send tells the host its session is in
/// use, so it doesn't idle out (letting go of a take) while the view is
/// there.
const KEEPALIVE: Duration = Duration::from_secs(20);

/// A view's typing: its queue, and the thread sending it on.
pub(crate) struct ViewInput {
    handle: u32,
    queue: Arc<(Mutex<Queue>, Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ViewInput {
    /// Opens an input session for a view of terminal `handle` and starts
    /// sending what it types. With `own`, it takes the terminal first, at
    /// that size (0 keeps a side). Returns the view's typing, and whether it
    /// owns the terminal.
    pub(crate) fn start(
        typing: &Typing,
        w: &Writer,
        handle: u32,
        own: Option<(u16, u16)>,
    ) -> anyhow::Result<(ViewInput, bool)> {
        let mut session = typing.input.open()?;
        if session.handle() != handle {
            anyhow::bail!(
                "the input session is for handle {}, the screen for {handle}",
                session.handle()
            );
        }
        let owner =
            own.is_some_and(|(cols, rows)| session.take(cols, rows, typing.force_take).is_ok());
        let queue: Arc<(Mutex<Queue>, Condvar)> = Arc::default();
        let mut pump = Pump {
            input: Arc::clone(&typing.input),
            force_take: typing.force_take,
            session,
            seq: 0,
            owner,
            handle,
            w: Arc::clone(w),
        };
        let q = Arc::clone(&queue);
        let thread = std::thread::Builder::new()
            .name("screen-input".into())
            .spawn(move || pump.run(&q))
            .map_err(|e| anyhow::anyhow!("no thread for the view's input: {e}"))?;
        Ok((
            ViewInput {
                handle,
                queue,
                thread: Some(thread),
            },
            owner,
        ))
    }

    fn push(&self, q: Queued) {
        let (lock, cv) = &*self.queue;
        lock.lock().unwrap().items.push_back(q);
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
            self.push(Queued::Bytes(chunk.to_vec()));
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
                Ok(k) => self.push(Queued::Key {
                    req,
                    key: InputKey::from_wire(&k),
                }),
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
                Ok(p) => self.push(Queued::Paste {
                    req,
                    text: p.text,
                    allow_unsafe: p.allow_unsafe == Some(true),
                }),
                Err(e) => bad(e),
            },
            "take" => self.push(Queued::Take {
                req,
                cols: side("cols"),
                rows: side("rows"),
            }),
            "resize" => {
                let (cols, rows) = (side("cols"), side("rows"));
                if cols == 0 || rows == 0 {
                    let _ = reply_err(w, req, "bad_request", "resize needs cols and rows");
                } else {
                    self.push(Queued::Resize { req, cols, rows });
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
    session: Box<dyn InputSession>,
    seq: u64,
    owner: bool,
    handle: u32,
    w: Writer,
}

/// Whether `e` says the host no longer has the session (it idled out, or the
/// host's bus started over): the view opens another.
fn session_gone(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("no input session")
}

impl Pump {
    fn run(&mut self, queue: &(Mutex<Queue>, Condvar)) {
        let (lock, cv) = queue;
        let mut last = Instant::now();
        loop {
            let mut q = lock.lock().unwrap();
            while q.items.is_empty() && !q.closed {
                let left = KEEPALIVE.saturating_sub(last.elapsed());
                if left.is_zero() {
                    break;
                }
                q = cv.wait_timeout(q, left).unwrap().0;
            }
            if q.closed {
                return;
            }
            let mut batch = Vec::new();
            let mut one = None;
            if q.items.front().is_some_and(|f| !f.is_item()) {
                one = q.items.pop_front();
            } else {
                let mut bytes = 0;
                while let Some(f) = q.items.front() {
                    if !f.is_item()
                        || batch.len() >= MAX_INPUT_ITEMS
                        || (!batch.is_empty() && bytes + f.size() > MAX_INPUT_BATCH)
                    {
                        break;
                    }
                    bytes += f.size();
                    batch.push(q.items.pop_front().unwrap());
                }
            }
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

    /// Sends `batch` as the next seq; a session the host no longer has is
    /// opened again (a take it held is gone with it), and the batch sent
    /// there.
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
        if batch.is_empty() {
            return;
        }
        self.answer(batch, res);
    }

    fn reopen(&mut self) -> anyhow::Result<()> {
        let session = self.input.open()?;
        if session.handle() != self.handle {
            anyhow::bail!("the agent's terminal came back as another handle");
        }
        self.session = session;
        self.seq = 0;
        if self.owner {
            self.owner = false;
            let ev = json!({"ev": "role", "role": "attach"});
            let _ = write_frame(&self.w, &frame::encode_json(ty::EVENT, self.handle, &ev));
        }
        Ok(())
    }

    /// Tells the view what its batch did: each key and paste request
    /// answered, a refused `INPUT` as an `error` event.
    fn answer(&self, batch: &[Queued], res: anyhow::Result<InputSent>) {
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
