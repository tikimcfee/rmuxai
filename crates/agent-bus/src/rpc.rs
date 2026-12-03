//! RPC server (`internal/natsbus/rpc.go`): one queryable per op, at most 32
//! requests in flight, panics turned into error replies, and a [`Handler`]
//! trait the service implements.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, Once};
use std::time::{Duration, Instant};

use agent_base::gostd::strconv::quote;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use crate::client::{CallbackSubscription, Conn, Msg};
use crate::contract::{
    CaptureRequest, CaptureResponse, DeliverResponse, FRICTION_ACTIONS, FRICTION_GET,
    FRICTION_RESOLVE, FleetHost, FleetRequest, FrictionRequest, FrictionResponse, INPUT_ACTIONS,
    INPUT_CLOSE, INPUT_OPEN, INPUT_RELEASE, INPUT_RESIZE, INPUT_SEND, INPUT_TAKE, InputOpened,
    InputRequest, InputSent, InputSize, KeysRequest, KeysResponse, ListRequest, ListResponse,
    LogsRequest, LogsResponse, MAX_INPUT_BATCH, MAX_INPUT_ITEMS, OP_CAPTURE, OP_FLEET, OP_FRICTION,
    OP_INDEX, OP_INPUT, OP_KEYS, OP_LIST, OP_LOGS, OP_MANAGE, OP_RESPOND, OP_RESUME, OP_ROSTER,
    OP_SCREEN, OP_SEND, OP_SPAWN, OP_STAGE, OP_STATE, OP_STATUS, OP_TEMPLATE, RESPONSE_DELIVER,
    RPCResponse, RespondRequest, ResumeRequest, ResumeResponse, SCREEN_ACTIONS, SCREEN_CLOSE,
    SCREEN_NEXT, SCREEN_OPEN, STAGE_ACTIONS, STAGE_CLOSE, STAGE_LIST, STAGE_STAGE,
    ScreenAttachment, ScreenFrames, ScreenOpened, ScreenRequest, SendRequest, SendResponse,
    SpawnRequest, SpawnResponse, StageRequest, StageResponse, StateRequest, StateResponse,
    StatusRequest, StatusResponse, TEMPLATE_ACTIONS, TEMPLATE_LIST, TemplateRequest,
    TemplateResponse, parse_agent_ref, subject_rpc, validate_agent, validate_host,
};
use crate::contract::{Caller, HOST_NOT_VERIFIED, rpc_caller_of, subject_rpc_any_caller};
use crate::runtime::{CancelFn, Context};

/// Bounds the requests a bus serves at once; more get a `"busy"` reply.
/// `screen` requests count against [`MAX_SCREEN_IN_FLIGHT`] instead.
pub const MAX_IN_FLIGHT: usize = 32;

/// Bounds the `screen` requests a bus serves at once, apart from
/// [`MAX_IN_FLIGHT`]: each stream keeps a `next` waiting (up to 16 streams),
/// with room beside them for opens and closes. So watching screens never
/// starves `status`, `send`, `fleet` or `manage`.
pub const MAX_SCREEN_IN_FLIGHT: usize = 24;

/// Bounds the `input` requests a bus serves at once, apart from both
/// [`MAX_IN_FLIGHT`] and [`MAX_SCREEN_IN_FLIGHT`]: a view sends one batch at
/// a time (up to 16 sessions), so typing is never starved by `screen` pulls
/// waiting, and never starves `status` or `send`.
pub const MAX_INPUT_IN_FLIGHT: usize = 24;

/// Bounds the `index` searches a bus serves at once, apart from the other
/// budgets: each may take a second or two of the host's reranker and
/// embedder (one GPU shared with its own searches), and a slow one must
/// never starve `status` or `send`. More get a `"busy"` reply.
pub const MAX_INDEX_IN_FLIGHT: usize = 3;

/// Executes RPC ops on the local host, one method per op (`RPCHandler` in Go).
pub trait Handler: Send + Sync + 'static {
    /// Lists the host's agents, and its newest message lines if
    /// `req.messages`.
    fn list(&self, ctx: &Context, req: ListRequest) -> anyhow::Result<ListResponse>;
    fn status(&self, ctx: &Context, req: StatusRequest) -> anyhow::Result<StatusResponse>;
    fn capture(&self, ctx: &Context, req: CaptureRequest) -> anyhow::Result<CaptureResponse>;
    fn send(&self, ctx: &Context, req: SendRequest) -> anyhow::Result<Option<SendResponse>>;
    fn respond(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<()>;
    fn deliver(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<DeliverResponse>;
    fn keys(&self, ctx: &Context, req: KeysRequest) -> anyhow::Result<()>;
    /// Types into a terminal by its id (a keys request with `terminal`).
    fn keys_terminal(&self, _ctx: &Context, _req: KeysRequest) -> anyhow::Result<KeysResponse> {
        anyhow::bail!("this host's bus doesn't type into terminals by id")
    }
    fn spawn(&self, ctx: &Context, req: SpawnRequest) -> anyhow::Result<SpawnResponse>;
    fn friction(&self, ctx: &Context, req: FrictionRequest) -> anyhow::Result<FrictionResponse>;
    fn logs(&self, ctx: &Context, req: LogsRequest) -> anyhow::Result<LogsResponse>;
    fn resume(&self, ctx: &Context, req: ResumeRequest) -> anyhow::Result<ResumeResponse>;
    fn fleet(&self, _ctx: &Context, _req: FleetRequest) -> anyhow::Result<FleetHost> {
        anyhow::bail!("this host's bus doesn't serve {OP_FLEET}")
    }
    fn template(&self, _ctx: &Context, _req: TemplateRequest) -> anyhow::Result<TemplateResponse> {
        anyhow::bail!("this host's bus doesn't serve {OP_TEMPLATE}")
    }
    fn manage(
        &self,
        _ctx: &Context,
        _req: agent_manage::Request,
    ) -> anyhow::Result<agent_manage::HostView> {
        anyhow::bail!("this host's bus doesn't serve {OP_MANAGE}")
    }
    fn roster(
        &self,
        _ctx: &Context,
        _req: agent_roster::RosterRequest,
    ) -> anyhow::Result<agent_roster::HostRoster> {
        anyhow::bail!("this host's bus doesn't serve {OP_ROSTER}")
    }
    fn stage(&self, _ctx: &Context, _req: StageRequest) -> anyhow::Result<StageResponse> {
        anyhow::bail!("this host's bus doesn't serve {OP_STAGE}")
    }
    /// Reads an agent's state, one key or all of them, each value redacted.
    fn state(&self, _ctx: &Context, _req: StateRequest) -> anyhow::Result<StateResponse> {
        anyhow::bail!("this host's bus doesn't serve {OP_STATE}")
    }
    /// Opens a live view of an agent's terminal (`screen` `open`).
    fn screen_open(&self, _ctx: &Context, _req: ScreenRequest) -> anyhow::Result<ScreenOpened> {
        anyhow::bail!("this host's bus doesn't serve {OP_SCREEN}")
    }
    /// Pulls a stream's next frames (`screen` `next`): waits for at least one,
    /// up to [`crate::SCREEN_POLL`], then takes what else is ready, up to
    /// `req.max_bytes`.
    fn screen_next(&self, _ctx: &Context, _req: ScreenRequest) -> anyhow::Result<ScreenFrames> {
        anyhow::bail!("this host's bus doesn't serve {OP_SCREEN}")
    }
    /// Closes a stream (`screen` `close`); one already gone is no error.
    fn screen_close(&self, _ctx: &Context, _req: ScreenRequest) -> anyhow::Result<()> {
        anyhow::bail!("this host's bus doesn't serve {OP_SCREEN}")
    }
    /// Opens a session typing into an agent's terminal (`input` `open`).
    fn input_open(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<InputOpened> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Applies a batch of input, in order, once per `seq` (`input` `send`).
    fn input_send(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<InputSent> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Makes the session the terminal's owner, maybe resized (`input` `take`).
    fn input_take(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<InputSize> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Resizes the terminal the session owns (`input` `resize`).
    fn input_resize(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<InputSize> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Lets go of the terminal, its size put back (`input` `release`).
    fn input_release(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<InputSize> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Closes a session, as release does first; one already gone is no error.
    fn input_close(&self, _ctx: &Context, _req: InputRequest) -> anyhow::Result<()> {
        anyhow::bail!("this host's bus doesn't serve {OP_INPUT}")
    }
    /// Searches the host's index for another host (`agent_index::remote`'s
    /// `Ask` in, `Answer` out; `{"indexed": false}` from a host with none).
    fn index(&self, _ctx: &Context, _req: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        anyhow::bail!("this host's bus doesn't serve {OP_INDEX}")
    }
}

type OpRunner = fn(&Context, &dyn Handler, &[u8]) -> anyhow::Result<Option<Box<RawValue>>>;

/// Runs an op whose replies may be binary: the payload as bytes, unencoded,
/// with a JSON attachment beside it (`screen`'s `next`).
type BinaryRunner = fn(&Context, &dyn Handler, &[u8]) -> anyhow::Result<Answer>;

/// What a [`BinaryRunner`] answers.
enum Answer {
    /// An ordinary reply: [`RPCResponse`]'s `data`.
    Json(Option<Box<RawValue>>),
    /// `payload` as is, `attachment` (JSON) beside it.
    Binary {
        payload: Vec<u8>,
        attachment: Vec<u8>,
    },
}

/// How an op is run: every op but `screen` answers JSON only.
#[derive(Clone, Copy)]
enum Runner {
    Json(OpRunner),
    Binary(BinaryRunner),
}

const RPC_OPS: &[(&str, Runner)] = &[
    (OP_LIST, Runner::Json(run_list)),
    (OP_STATUS, Runner::Json(run_status)),
    (OP_CAPTURE, Runner::Json(run_capture)),
    (OP_SEND, Runner::Json(run_send)),
    (OP_RESPOND, Runner::Json(run_respond)),
    (OP_KEYS, Runner::Json(run_keys)),
    (OP_SPAWN, Runner::Json(run_spawn)),
    (OP_LOGS, Runner::Json(run_logs)),
    (OP_RESUME, Runner::Json(run_resume)),
    (OP_FRICTION, Runner::Json(run_friction)),
    (OP_FLEET, Runner::Json(run_fleet)),
    (OP_TEMPLATE, Runner::Json(run_template)),
    (OP_MANAGE, Runner::Json(run_manage)),
    (OP_ROSTER, Runner::Json(run_roster)),
    (OP_STAGE, Runner::Json(run_stage)),
    (OP_STATE, Runner::Json(run_state)),
    (OP_SCREEN, Runner::Binary(run_screen)),
    (OP_INPUT, Runner::Json(run_input)),
    (OP_INDEX, Runner::Json(run_index)),
];

fn find_op(op: &str) -> Option<(&'static str, Runner)> {
    RPC_OPS.iter().copied().find(|&(name, _)| name == op)
}

fn encode_opt<T: Serialize>(op: &str, v: T) -> anyhow::Result<Option<Box<RawValue>>> {
    let raw = serde_json::value::to_raw_value(&v)
        .map_err(|e| anyhow::anyhow!("encoding {op} response: {e}"))?;
    Ok(Some(raw))
}

/// The caller's verified host, when the bus verified one.
fn verified_host(ctx: &Context) -> Option<&str> {
    ctx.caller().and_then(|c| c.host.as_deref())
}

/// Says on the serving host's bus (`agent bus run`'s stderr) that a request
/// claimed another host for its caller than the one the bus verified.
fn log_mismatch(op: &str, what: &str, verified: &str, claimed: &str) {
    eprintln!(
        "bus: a {op} request from {verified} gave its {what} as on host {}: taken as {verified}",
        quote(claimed)
    );
}

/// `claimed` (`name@host`: the caller, as its request names it in field
/// `what`) with the caller's verified host in place of the one it names, a
/// host that differs logged ([`log_mismatch`]). As is from an unverified
/// caller, or when it names no host (the op's own checks refuse that where
/// it matters).
fn vouch(ctx: &Context, op: &str, what: &str, claimed: &str) -> String {
    let Some(verified) = verified_host(ctx) else {
        return claimed.to_string();
    };
    match claimed.rsplit_once('@') {
        Some((name, host)) if !host.is_empty() => {
            if !host.eq_ignore_ascii_case(verified) {
                log_mismatch(op, what, verified, host);
            }
            format!("{name}@{verified}")
        }
        _ => claimed.to_string(),
    }
}

/// [`vouch`] for a field that is only shown or logged: an empty one becomes
/// `person@<verified host>`, and from an unverified caller the claim is
/// marked [`HOST_NOT_VERIFIED`] (`remote` when empty).
fn vouch_shown(ctx: &Context, op: &str, what: &str, claimed: &str) -> String {
    match ctx.caller() {
        None => claimed.to_string(),
        Some(Caller { host: Some(v) }) if claimed.is_empty() => format!("person@{v}"),
        Some(Caller { host: Some(_) }) => vouch(ctx, op, what, claimed),
        Some(Caller { host: None }) if claimed.is_empty() => format!("remote {HOST_NOT_VERIFIED}"),
        Some(Caller { host: None }) => format!("{claimed} {HOST_NOT_VERIFIED}"),
    }
}

/// A `send` message with its `[from ...]` tag (`[from name@host] `, `[from a
/// person on host] `, `[from a Claude session on host] `) naming the caller's
/// verified host; from an unverified caller, the tag stays and
/// [`HOST_NOT_VERIFIED`] follows it. A message whose start isn't such a tag
/// (a slash command, say) claims no host, and is left as is.
fn vouch_message(ctx: &Context, message: &str) -> String {
    let Some(caller) = ctx.caller() else {
        return message.to_string();
    };
    let Some((who, body)) = message
        .strip_prefix("[from ")
        .and_then(|rest| rest.split_once("] "))
    else {
        return message.to_string();
    };
    let (sender, host) = if let Some((what, host)) = who.rsplit_once(" on ") {
        (format!("{what} on "), host)
    } else if let Some((name, host)) = who.rsplit_once('@')
        && !who.contains(char::is_whitespace)
    {
        (format!("{name}@"), host)
    } else {
        return message.to_string();
    };
    if host.is_empty() || host.contains(char::is_whitespace) {
        return message.to_string();
    }
    match &caller.host {
        Some(verified) => {
            if !host.eq_ignore_ascii_case(verified) {
                log_mismatch(OP_SEND, "[from ...] tag", verified, host);
            }
            format!("[from {sender}{verified}] {body}")
        }
        None => format!("[from {who}] {HOST_NOT_VERIFIED} {body}"),
    }
}

fn run_list(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: ListRequest = decode(OP_LIST, data)?;
    encode_opt(OP_LIST, h.list(ctx, req)?)
}

fn run_status(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: StatusRequest = decode(OP_STATUS, data)?;
    validate_agent(&req.agent)?;
    encode_opt(OP_STATUS, h.status(ctx, req)?)
}

fn run_capture(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: CaptureRequest = decode(OP_CAPTURE, data)?;
    validate_agent(&req.agent)?;
    encode_opt(OP_CAPTURE, h.capture(ctx, req)?)
}

fn run_send(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: SendRequest = decode(OP_SEND, data)?;
    validate_agent(&req.agent)?;
    req.message = vouch_message(ctx, &req.message);
    req.from = vouch(ctx, OP_SEND, "from", &req.from);
    match h.send(ctx, req)? {
        Some(resp) => encode_opt(OP_SEND, resp),
        None => Ok(None),
    }
}

fn run_respond(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: RespondRequest = decode(OP_RESPOND, data)?;
    validate_agent(&req.agent)?;
    if req.response == RESPONSE_DELIVER {
        return encode_opt(OP_RESPOND, h.deliver(ctx, req)?);
    }
    h.respond(ctx, req)?;
    Ok(None)
}

fn run_keys(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: KeysRequest = decode(OP_KEYS, data)?;
    if !req.terminal.is_empty() {
        if !req.agent.is_empty() || !req.key.is_empty() {
            anyhow::bail!("keys request names a terminal and also an agent or a key");
        }
        agent_base::config::validate_termd_name("terminal id", &req.terminal)?;
        if !req.ns.is_empty() {
            agent_base::config::validate_termd_name("termd namespace", &req.ns)?;
        }
        if req.text.is_empty() && !req.enter {
            anyhow::bail!("keys request has neither text nor enter");
        }
        return encode_opt(OP_KEYS, h.keys_terminal(ctx, req)?);
    }
    validate_agent(&req.agent)?;
    if req.text.is_empty() && req.key.is_empty() {
        anyhow::bail!("keys request has neither text nor key");
    }
    h.keys(ctx, req)?;
    Ok(None)
}

fn run_spawn(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: SpawnRequest = decode(OP_SPAWN, data)?;
    validate_agent(&req.agent)?;
    if req.backend.is_empty() {
        anyhow::bail!("spawn request names no backend");
    }
    if !req.spawned_by.is_empty() {
        let r = parse_agent_ref(&req.spawned_by)
            .map_err(|e| anyhow::anyhow!("spawn request's spawned_by: {e}"))?;
        if r.host.is_empty() {
            anyhow::bail!(
                "spawn request's spawned_by {} names no host: want name@host",
                quote(&req.spawned_by)
            );
        }
    }
    req.spawned_by = vouch(ctx, OP_SPAWN, "spawned_by", &req.spawned_by);
    encode_opt(OP_SPAWN, h.spawn(ctx, req)?)
}

fn run_logs(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: LogsRequest = decode(OP_LOGS, data)?;
    validate_agent(&req.agent)?;
    if req.lines < 1 {
        anyhow::bail!("logs request's lines must be at least 1");
    }
    encode_opt(OP_LOGS, h.logs(ctx, req)?)
}

fn run_state(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: StateRequest = decode(OP_STATE, data)?;
    validate_agent(&req.agent)?;
    encode_opt(OP_STATE, h.state(ctx, req)?)
}

fn run_resume(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: ResumeRequest = decode(OP_RESUME, data)?;
    validate_agent(&req.agent)?;
    if !req.resumed_by.is_empty() {
        let r = parse_agent_ref(&req.resumed_by)
            .map_err(|e| anyhow::anyhow!("resume request's resumed_by: {e}"))?;
        if r.host.is_empty() {
            anyhow::bail!(
                "resume request's resumed_by {} names no host: want name@host",
                quote(&req.resumed_by)
            );
        }
    }
    req.resumed_by = vouch(ctx, OP_RESUME, "resumed_by", &req.resumed_by);
    encode_opt(OP_RESUME, h.resume(ctx, req)?)
}

fn run_friction(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: FrictionRequest = decode(OP_FRICTION, data)?;
    check_friction_request(&req)?;
    // The entry a link, unlink or resolve comes from is on the caller's host.
    if req.action != FRICTION_GET
        && let Some(verified) = verified_host(ctx)
        && let Some(from) = &mut req.from
    {
        if !from.host.eq_ignore_ascii_case(verified) {
            log_mismatch(OP_FRICTION, "entry's host", verified, &from.host);
        }
        from.host = verified.to_string();
    }
    encode_opt(OP_FRICTION, h.friction(ctx, req)?)
}

fn run_manage(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: agent_manage::Request = decode(OP_MANAGE, data)?;
    encode_opt(OP_MANAGE, h.manage(ctx, req)?)
}

fn run_roster(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: agent_roster::RosterRequest = decode(OP_ROSTER, data)?;
    encode_opt(OP_ROSTER, h.roster(ctx, req)?)
}

fn run_index(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: serde_json::Value = decode(OP_INDEX, data)?;
    // The asking host goes in the serving host's query log: the verified one,
    // or the one claimed, marked so. (`who`, the agent, stays as claimed.)
    if let Some(caller) = ctx.caller()
        && let Some(ask) = req.as_object_mut()
    {
        let claimed = ask.get("host").and_then(|h| h.as_str()).unwrap_or("");
        if let Some(verified) = &caller.host
            && !claimed.is_empty()
            && !claimed.eq_ignore_ascii_case(verified)
        {
            log_mismatch(OP_INDEX, "host", verified, claimed);
        }
        let shown = caller.show_host(claimed);
        ask.insert("host".to_string(), serde_json::Value::String(shown));
    }
    encode_opt(OP_INDEX, h.index(ctx, req)?)
}

fn run_fleet(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let req: FleetRequest = decode(OP_FLEET, data)?;
    encode_opt(OP_FLEET, h.fleet(ctx, req)?)
}

fn run_template(
    ctx: &Context,
    h: &dyn Handler,
    data: &[u8],
) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: TemplateRequest = decode(OP_TEMPLATE, data)?;
    check_template_request(&req)?;
    req.from = vouch(ctx, OP_TEMPLATE, "from", &req.from);
    encode_opt(OP_TEMPLATE, h.template(ctx, req)?)
}

fn run_stage(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: StageRequest = decode(OP_STAGE, data)?;
    check_stage_request(&req)?;
    // What the terminal records as who staged it; the handler marks an
    // unverified caller's (it checks the name first).
    req.from = vouch(ctx, OP_STAGE, "from", &req.from);
    encode_opt(OP_STAGE, h.stage(ctx, req)?)
}

/// `screen`: `open` and `close` answer JSON; `next` answers termd's frames as
/// the payload, with a [`ScreenAttachment`] beside them, and its failures as
/// an attachment's `error` (no payload), so a caller reads every `next`
/// answer the same way.
fn run_screen(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Answer> {
    let req: ScreenRequest = decode(OP_SCREEN, data)?;
    check_screen_request(&req)?;
    match req.action.as_str() {
        SCREEN_OPEN => Ok(Answer::Json(encode_opt(
            OP_SCREEN,
            h.screen_open(ctx, req)?,
        )?)),
        SCREEN_CLOSE => {
            h.screen_close(ctx, req)?;
            Ok(Answer::Json(None))
        }
        SCREEN_NEXT => {
            let stream = req.stream.clone();
            let (payload, att) = match h.screen_next(ctx, req) {
                Ok(f) => (
                    f.frames,
                    ScreenAttachment {
                        stream,
                        seq: f.seq,
                        lagged: f.lagged,
                        closed: f.closed,
                        error: String::new(),
                    },
                ),
                Err(e) => (
                    Vec::new(),
                    ScreenAttachment {
                        stream,
                        error: format!("{e:#}"),
                        ..Default::default()
                    },
                ),
            };
            let attachment = serde_json::to_vec(&att)
                .map_err(|e| anyhow::anyhow!("encoding {OP_SCREEN} attachment: {e}"))?;
            Ok(Answer::Binary {
                payload,
                attachment,
            })
        }
        other => anyhow::bail!("unknown screen action {}", quote(other)),
    }
}

fn check_screen_request(req: &ScreenRequest) -> anyhow::Result<()> {
    if !SCREEN_ACTIONS.contains(&req.action.as_str()) {
        anyhow::bail!(
            "unknown screen action {} (want {})",
            quote(&req.action),
            SCREEN_ACTIONS.join(", ")
        );
    }
    if req.action == SCREEN_OPEN {
        validate_agent(&req.agent)?;
        if !req.stream.is_empty() {
            anyhow::bail!("screen open request names a stream");
        }
        return Ok(());
    }
    if req.stream.is_empty() {
        anyhow::bail!("screen {} request names no stream", req.action);
    }
    if req.stream.len() > 64
        || !req
            .stream
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        anyhow::bail!("screen {} request's stream isn't a stream id", req.action);
    }
    if !req.agent.is_empty() {
        anyhow::bail!("screen {} request names an agent", req.action);
    }
    Ok(())
}

fn run_input(ctx: &Context, h: &dyn Handler, data: &[u8]) -> anyhow::Result<Option<Box<RawValue>>> {
    let mut req: InputRequest = decode(OP_INPUT, data)?;
    check_input_request(&req)?;
    if req.action == INPUT_OPEN {
        // Who asks, for the command log only: it grants nothing.
        req.from = vouch_shown(ctx, OP_INPUT, "from", &req.from);
    }
    match req.action.as_str() {
        INPUT_OPEN => encode_opt(OP_INPUT, h.input_open(ctx, req)?),
        INPUT_SEND => encode_opt(OP_INPUT, h.input_send(ctx, req)?),
        INPUT_TAKE => encode_opt(OP_INPUT, h.input_take(ctx, req)?),
        INPUT_RESIZE => encode_opt(OP_INPUT, h.input_resize(ctx, req)?),
        INPUT_RELEASE => encode_opt(OP_INPUT, h.input_release(ctx, req)?),
        INPUT_CLOSE => {
            h.input_close(ctx, req)?;
            Ok(None)
        }
        other => anyhow::bail!("unknown input action {}", quote(other)),
    }
}

fn check_input_request(req: &InputRequest) -> anyhow::Result<()> {
    if !INPUT_ACTIONS.contains(&req.action.as_str()) {
        anyhow::bail!(
            "unknown input action {} (want {})",
            quote(&req.action),
            INPUT_ACTIONS.join(", ")
        );
    }
    let action = req.action.as_str();
    if action == INPUT_OPEN {
        validate_agent(&req.agent)?;
        if !req.session.is_empty() {
            anyhow::bail!("input open request names a session");
        }
        if !req.from.is_empty() {
            let r = parse_agent_ref(&req.from)
                .map_err(|e| anyhow::anyhow!("input open request's from: {e}"))?;
            if r.host.is_empty() {
                anyhow::bail!(
                    "input open request's from {} names no host: want name@host",
                    quote(&req.from)
                );
            }
        }
    } else {
        if req.session.is_empty() {
            anyhow::bail!("input {action} request names no session");
        }
        if req.session.len() > 64
            || !req
                .session
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            anyhow::bail!("input {action} request's session isn't a session id");
        }
        if !req.agent.is_empty() || !req.from.is_empty() {
            anyhow::bail!("input {action} request names an agent");
        }
    }
    if action == INPUT_SEND {
        if req.seq == 0 {
            anyhow::bail!("input send request has no seq (it starts at 1)");
        }
        if req.items.len() > MAX_INPUT_ITEMS {
            anyhow::bail!(
                "input send request has {} items (most {MAX_INPUT_ITEMS})",
                req.items.len()
            );
        }
        let mut size = 0;
        for (i, item) in req.items.iter().enumerate() {
            size += item
                .check()
                .map_err(|e| anyhow::anyhow!("input send request's item {i}: {e}"))?;
        }
        if size > MAX_INPUT_BATCH {
            anyhow::bail!(
                "input send request carries {size} bytes (most {MAX_INPUT_BATCH}): send it in parts"
            );
        }
    } else if !req.items.is_empty() || req.seq != 0 {
        anyhow::bail!("input {action} request carries items");
    }
    if action == INPUT_RESIZE && (req.cols == 0 || req.rows == 0) {
        anyhow::bail!("input resize request needs cols and rows");
    }
    if action != INPUT_TAKE && action != INPUT_RESIZE && (req.cols != 0 || req.rows != 0) {
        anyhow::bail!("input {action} request names a size");
    }
    if action != INPUT_TAKE && req.force {
        anyhow::bail!("input {action} request says force");
    }
    Ok(())
}

fn check_stage_request(req: &StageRequest) -> anyhow::Result<()> {
    if !STAGE_ACTIONS.contains(&req.action.as_str()) {
        anyhow::bail!(
            "unknown stage action {} (want {})",
            quote(&req.action),
            STAGE_ACTIONS.join(", ")
        );
    }
    if !req.ns.is_empty() {
        agent_base::config::validate_termd_name("termd namespace", &req.ns)?;
    }
    if !req.id.is_empty() {
        agent_base::config::validate_termd_name("terminal id", &req.id)?;
    }
    if !req.from.is_empty() {
        let r =
            parse_agent_ref(&req.from).map_err(|e| anyhow::anyhow!("stage request's from: {e}"))?;
        if r.host.is_empty() {
            anyhow::bail!(
                "stage request's from {} names no host: want name@host",
                quote(&req.from)
            );
        }
    }
    match req.action.as_str() {
        STAGE_STAGE => {
            agent_base::config::validate_stage_text(&req.text)?;
        }
        STAGE_LIST => {
            if !req.text.is_empty() || !req.id.is_empty() || !req.cwd.is_empty() {
                anyhow::bail!("stage list request takes neither text, id nor cwd");
            }
        }
        STAGE_CLOSE => {
            if req.id.is_empty() {
                anyhow::bail!("stage close request names no terminal id");
            }
            if !req.text.is_empty() || !req.cwd.is_empty() {
                anyhow::bail!("stage close request takes neither text nor cwd");
            }
        }
        _ => {}
    }
    Ok(())
}

fn check_template_request(req: &TemplateRequest) -> anyhow::Result<()> {
    if !TEMPLATE_ACTIONS.contains(&req.action.as_str()) {
        anyhow::bail!(
            "unknown template action {} (want {})",
            quote(&req.action),
            TEMPLATE_ACTIONS.join(", ")
        );
    }
    if req.action != TEMPLATE_LIST {
        validate_agent(&req.template)?;
        if !req.from.is_empty() {
            let r = parse_agent_ref(&req.from)
                .map_err(|e| anyhow::anyhow!("template request's from: {e}"))?;
            if r.host.is_empty() {
                anyhow::bail!(
                    "template request's from {} names no host: want name@host",
                    quote(&req.from)
                );
            }
        }
    }
    Ok(())
}

fn check_friction_request(req: &FrictionRequest) -> anyhow::Result<()> {
    if !FRICTION_ACTIONS.contains(&req.action.as_str()) {
        anyhow::bail!(
            "unknown friction action {} (want {})",
            quote(&req.action),
            FRICTION_ACTIONS.join(", ")
        );
    }
    if req.action == FRICTION_GET {
        if req.ids.is_empty() {
            anyhow::bail!("friction get request names no ids");
        }
        return Ok(());
    }
    if req.id < 1 {
        anyhow::bail!("friction {} request names no entry", req.action);
    }
    if req.action == FRICTION_RESOLVE && req.status != "resolved" && req.status != "wontfix" {
        anyhow::bail!(
            "friction resolve request's status {} isn't resolved or wontfix",
            quote(&req.status)
        );
    }
    let Some(from) = &req.from else {
        anyhow::bail!(
            "friction {} request names no entry it comes from",
            req.action
        );
    };
    if from.id < 1 {
        anyhow::bail!(
            "friction {} request names no entry it comes from",
            req.action
        );
    }
    validate_host(&from.host)
        .map_err(|e| anyhow::anyhow!("friction {} request's from: {e}", req.action))?;
    Ok(())
}

fn decode<T: Default + DeserializeOwned>(op: &str, data: &[u8]) -> anyhow::Result<T> {
    if data.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(data).map_err(|e| anyhow::anyhow!("malformed {op} request: {e}"))
}

struct ServerState {
    stopped: bool,
    in_flight: usize,
    /// `screen` requests in flight, which `in_flight` doesn't count.
    screen_in_flight: usize,
    /// `input` requests in flight, which neither count.
    input_in_flight: usize,
    /// `index` searches in flight, which none of the others count.
    index_in_flight: usize,
    active_workers: usize,
}

impl ServerState {
    /// The count `op` is held to, and its most.
    fn budget(&mut self, op: &str) -> (&mut usize, usize) {
        match op {
            OP_SCREEN => (&mut self.screen_in_flight, MAX_SCREEN_IN_FLIGHT),
            OP_INPUT => (&mut self.input_in_flight, MAX_INPUT_IN_FLIGHT),
            OP_INDEX => (&mut self.index_in_flight, MAX_INDEX_IN_FLIGHT),
            _ => (&mut self.in_flight, MAX_IN_FLIGHT),
        }
    }
}

/// How long a `manage` reply is reused for the same request. A manager GUI on
/// another host asks every few seconds, and each answer lists and token-counts
/// up to hundreds of sessions: a phone pays for that in CPU and memory.
pub const MANAGE_REPLY_TTL: Duration = Duration::from_secs(30);

// The ops known to change nothing a manage reply shows; any other op served
// drops the cached manage replies when it finishes, so a caller that
// refreshes after an action (a send, a spawn, a resume) sees what the action
// did. All but input only read. input types into a terminal and may resize
// it, but manage shows neither (no screen, no size): letting it drop the cache
// would make every keystroke, and every view's keepalive, cost the next
// manage view a full recount.
const CACHE_KEEPING_OPS: &[&str] = &[
    OP_LIST, OP_STATUS, OP_CAPTURE, OP_LOGS, OP_FLEET, OP_MANAGE, OP_ROSTER, OP_STATE, OP_SCREEN,
    OP_INPUT, OP_INDEX,
];

// MAX_CACHED_REPLIES bounds the distinct manage requests kept at once.
const MAX_CACHED_REPLIES: usize = 8;

/// The manage replies `serve_rpc` reuses, keyed by the request's bytes.
#[derive(Default)]
struct ReplyCache {
    /// Bumped when a state-changing op finishes: a reply computed across a bump
    /// may predate the change, and isn't kept.
    generation: u64,
    replies: HashMap<Vec<u8>, (Instant, Option<Box<RawValue>>)>,
}

impl ReplyCache {
    fn get(&self, req: &[u8]) -> Option<Option<Box<RawValue>>> {
        let (at, data) = self.replies.get(req)?;
        (at.elapsed() < MANAGE_REPLY_TTL).then(|| data.clone())
    }

    fn put(&mut self, req: &[u8], generation: u64, data: Option<Box<RawValue>>) {
        if generation != self.generation {
            return;
        }
        self.replies
            .retain(|_, (at, _)| at.elapsed() < MANAGE_REPLY_TTL);
        if self.replies.len() >= MAX_CACHED_REPLIES {
            return;
        }
        self.replies.insert(req.to_vec(), (Instant::now(), data));
    }

    fn invalidate(&mut self) {
        self.generation += 1;
        self.replies.clear();
    }
}

/// Handle returned by [`serve_rpc`]. Calling [`RpcServer::stop`] (or dropping
/// the handle) undeclares the queryables, cancels in-flight requests, and waits
/// for their handlers to return. It does not close the bus session.
pub struct RpcServer {
    conn: Conn,
    subs: Mutex<Vec<CallbackSubscription>>,
    state: Arc<(Mutex<ServerState>, Condvar)>,
    cancel: CancelFn,
    once: Once,
}

impl RpcServer {
    pub fn stop(&self) {
        self.once.call_once(|| {
            {
                let (lock, _) = &*self.state;
                let mut st = lock.lock().unwrap();
                st.stopped = true;
            }
            let subs = std::mem::take(&mut *self.subs.lock().unwrap());
            for mut sub in subs {
                let _ = sub.unsubscribe();
            }
            let _ = self.conn.flush();
            self.cancel.cancel();

            let (lock, cvar) = &*self.state;
            let mut st = lock.lock().unwrap();
            while st.active_workers > 0 {
                st = cvar.wait(st).unwrap();
            }
        });
    }
}

impl Drop for RpcServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Answers requests for each op in `allowed_ops` on `subject_rpc_from(host,
/// op, caller)` for every caller, and on the legacy `subject_rpc(host, op)`,
/// running them through `handler` with a [`Context`] that says who called
/// ([`Context::caller`]: the key's verified host, or none on the legacy key).
/// Before a handler runs, every `name@host` its request claims for the caller
/// gets the verified host in place of the claimed one ([`vouch`]). A `manage`
/// reply is reused for the same request for [`MANAGE_REPLY_TTL`], until an op
/// that may change state is served.
pub fn serve_rpc<S: AsRef<str>>(
    nc: &Conn,
    host: &str,
    handler: Arc<dyn Handler>,
    allowed_ops: &[S],
) -> anyhow::Result<RpcServer> {
    validate_host(host)?;
    let mut ops = Vec::with_capacity(allowed_ops.len());
    for op in allowed_ops {
        let op_str = op.as_ref();
        let Some((static_op, runner)) = find_op(op_str) else {
            anyhow::bail!("unknown RPC op {}", quote(op_str));
        };
        ops.push((static_op, runner));
    }

    let (ctx, cancel) = Context::with_cancel(&Context::background());
    let state = Arc::new((
        Mutex::new(ServerState {
            stopped: false,
            in_flight: 0,
            screen_in_flight: 0,
            input_in_flight: 0,
            index_in_flight: 0,
            active_workers: 0,
        }),
        Condvar::new(),
    ));
    let cache = Arc::new(Mutex::new(ReplyCache::default()));

    let mut subs: Vec<CallbackSubscription> = Vec::with_capacity(2 * ops.len());
    for (op, runner) in ops {
        let state_cl = Arc::clone(&state);
        let handler_cl = Arc::clone(&handler);
        let ctx_cl = ctx.clone();
        let cache_cl = Arc::clone(&cache);
        let cached = op == OP_MANAGE;
        let reads = CACHE_KEEPING_OPS.contains(&op);

        // A query not answered here (the server stopping) is dropped, and its
        // caller hears at once.
        let serve_query = Arc::new(move |msg: Msg| {
            // Who calls: the host the key names, which every link's access-control list
            // lets only that host name; none on the legacy key.
            let caller = match rpc_caller_of(&msg.subject) {
                Ok(Some(h)) => Caller::verified(h),
                Ok(None) => Caller::unverified(),
                Err(e) => {
                    reply(
                        &msg,
                        RPCResponse {
                            error: format!("{e:#}"),
                            data: None,
                        },
                    );
                    return;
                }
            };
            if cached && let Some(data) = cache_cl.lock().unwrap().get(&msg.data) {
                reply(
                    &msg,
                    RPCResponse {
                        error: String::new(),
                        data,
                    },
                );
                return;
            }
            {
                let (lock, _) = &*state_cl;
                let mut st = lock.lock().unwrap();
                let stopped = st.stopped;
                let (count, max) = st.budget(op);
                if *count >= max {
                    drop(st);
                    let what = match op {
                        OP_SCREEN => "screen ",
                        OP_INPUT => "input ",
                        OP_INDEX => "index ",
                        _ => "",
                    };
                    reply(
                        &msg,
                        RPCResponse {
                            error: format!("busy: {max} {what}requests already in flight"),
                            data: None,
                        },
                    );
                    return;
                }
                if stopped {
                    return;
                }
                *count += 1;
                st.active_workers += 1;
            }

            let state_worker = Arc::clone(&state_cl);
            let handler_worker = Arc::clone(&handler_cl);
            let ctx_worker = ctx_cl.with_caller(caller);
            let cache_worker = Arc::clone(&cache_cl);
            std::thread::spawn(move || {
                let generation = cache_worker.lock().unwrap().generation;
                let served = serve_one(&ctx_worker, &*handler_worker, op, runner, &msg.data);
                if !reads {
                    cache_worker.lock().unwrap().invalidate();
                } else if cached
                    && let Served::Json(resp) = &served
                    && resp.error.is_empty()
                {
                    cache_worker
                        .lock()
                        .unwrap()
                        .put(&msg.data, generation, resp.data.clone());
                }
                match served {
                    Served::Json(resp) => reply(&msg, resp),
                    Served::Binary {
                        payload,
                        attachment,
                    } => {
                        let _ = msg.respond_with_attachment(payload, attachment);
                    }
                }
                let (lock, cvar) = &*state_worker;
                let mut st = lock.lock().unwrap();
                *st.budget(op).0 -= 1;
                st.active_workers -= 1;
                if st.active_workers == 0 {
                    cvar.notify_all();
                }
            });
        });
        // Every caller's key, and the legacy key for callers and hubs that predate it.
        // TODO(verified-caller): stop serving the legacy key one release after branch
        // verified-caller.
        for subj in [subject_rpc_any_caller(host, op), subject_rpc(host, op)] {
            let serve_query = Arc::clone(&serve_query);
            match nc.serve(&subj, move |msg| serve_query(msg)) {
                Ok(s) => subs.push(s),
                Err(e) => {
                    for mut s in subs {
                        let _ = s.unsubscribe();
                    }
                    cancel.cancel();
                    anyhow::bail!("serving {subj}: {e}");
                }
            }
        }
    }

    if let Err(e) = nc.flush() {
        for mut s in subs {
            let _ = s.unsubscribe();
        }
        cancel.cancel();
        anyhow::bail!("flushing queryables: {e}");
    }

    Ok(RpcServer {
        conn: nc.clone(),
        subs: Mutex::new(subs),
        state,
        cancel,
        once: Once::new(),
    })
}

/// One request's answer: an [`RPCResponse`] (every op, and every failure but
/// `screen` `next`'s own), or a binary payload with its JSON attachment.
enum Served {
    Json(RPCResponse),
    Binary {
        payload: Vec<u8>,
        attachment: Vec<u8>,
    },
}

fn serve_one(
    ctx: &Context,
    h: &dyn Handler,
    op: &'static str,
    runner: Runner,
    data: &[u8],
) -> Served {
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match runner {
        Runner::Json(run) => run(ctx, h, data).map(Answer::Json),
        Runner::Binary(run) => run(ctx, h, data),
    }));
    Served::Json(match outcome {
        Ok(Ok(Answer::Json(raw))) => RPCResponse {
            error: String::new(),
            data: raw,
        },
        Ok(Ok(Answer::Binary {
            payload,
            attachment,
        })) => {
            return Served::Binary {
                payload,
                attachment,
            };
        }
        Ok(Err(err)) => RPCResponse {
            error: format!("{err:#}"),
            data: None,
        },
        Err(payload) => RPCResponse {
            error: format!("internal error in {op}: {}", panic_message(&*payload)),
            data: None,
        },
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic".to_string()
    }
}

fn reply(msg: &Msg, resp: RPCResponse) {
    if !msg.wants_reply() {
        return;
    }
    let data =
        serde_json::to_vec(&resp).unwrap_or_else(|_| br#"{"error":"encoding response"}"#.to_vec());
    let _ = msg.respond(data);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ALL_OPS;

    // Port of internal/natsbus/ops_test.go: TestAllOpsMatchesRPCOps.
    #[test]
    fn test_all_ops_matches_rpc_ops() {
        let mut all: Vec<&str> = ALL_OPS.to_vec();
        all.sort_unstable();
        let mut served: Vec<&str> = RPC_OPS.iter().map(|&(name, _)| name).collect();
        served.sort_unstable();
        assert_eq!(
            all, served,
            "ALL_OPS = {all:?}, RPC_OPS has {served:?}: list each op in both"
        );
    }

    // Typing changes nothing manage shows: input keeps the cached manage
    // replies, as screen does; send, which holds messages, drops them.
    #[test]
    fn test_input_keeps_the_manage_cache() {
        assert!(CACHE_KEEPING_OPS.contains(&OP_INPUT));
        assert!(CACHE_KEEPING_OPS.contains(&OP_SCREEN));
        assert!(!CACHE_KEEPING_OPS.contains(&OP_SEND));
    }

    #[test]
    fn test_stage_request_validation() {
        let ok: StageRequest = decode(
            OP_STAGE,
            br#"{"action":"stage","text":"make install","from":"lead@hub","by":"spoofed@local"}"#,
        )
        .unwrap();
        // Unknown `by` field on the wire is ignored; only `from` is decoded.
        assert_eq!(ok.from, "lead@hub");
        check_stage_request(&ok).unwrap();

        // 4096 chars passes; 4097 fails.
        let max_ok = StageRequest {
            action: STAGE_STAGE.into(),
            text: "a".repeat(agent_base::config::MAX_STAGE_TEXT_CHARS),
            ..Default::default()
        };
        check_stage_request(&max_ok).unwrap();
        let too_long = StageRequest {
            action: STAGE_STAGE.into(),
            text: "a".repeat(agent_base::config::MAX_STAGE_TEXT_CHARS + 1),
            ..Default::default()
        };
        assert!(check_stage_request(&too_long).is_err());

        // Control characters (`\n`, `\r`, `\t`, ESC) and bare `from` (no `@host`) fail.
        for bad_text in ["", "ls\n", "ls\r", "ls\t-la", "ls \x1b[2J"] {
            let r = StageRequest {
                action: STAGE_STAGE.into(),
                text: bad_text.into(),
                ..Default::default()
            };
            assert!(check_stage_request(&r).is_err(), "accepted {bad_text:?}");
        }
        let bare_from = StageRequest {
            action: STAGE_LIST.into(),
            from: "lead".into(),
            ..Default::default()
        };
        assert!(check_stage_request(&bare_from).is_err());
    }
}
