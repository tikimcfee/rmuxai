//! Shared routing, caller identity, and text sanitization for `agent task`
//! (`docs/TASKS.md` section 3).

use std::time::Duration;

use agent_base::util::sanitize_terminal;
use agent_bus::{
    AnswerProof, Conn, Context, OP_TASKS, RpcClient, TASK_FEATURE_PRACTICE_PROPOSALS,
    TASK_SCHEMA_VERSION, TaskAction, TaskArtifact, TaskArtifactsRequest, TaskItem, TaskListRequest,
    TaskReply, TaskRequest, TaskStoreInfo, is_no_bus, is_unanswered, validate_host,
};
use agent_service::TaskCaller;

use super::bus::query_bus;
use super::bus_identity::load_bus_settings_readonly;
use super::remote::canonical_host;
use super::root::{Ctx, getenv};

/// RPC timeout for task store calls across the bus.
const TASK_RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Short local probe timeout when asking the running bus whether this host
/// holds the task store role.
const LOCAL_BUS_QUERY_TIMEOUT: Duration = Duration::from_secs(1);

/// Strips terminal control sequences AND collapses newlines/tabs into spaces
/// for single-line display fields (id, title, question, options, owner, refs)
/// so untrusted text cannot forge extra output rows.
pub(crate) fn clean_line(s: &str) -> String {
    sanitize_terminal(s)
        .chars()
        .map(|c| match c {
            '\n' | '\r' | '\t' | '\u{2028}' | '\u{2029}' => ' ',
            other => other,
        })
        .collect()
}

/// Strips terminal control sequences from multi-line text (body, note, answer)
/// and prefixes every line with `indent` so continuation lines cannot spoof
/// top-level records.
pub(crate) fn clean_multiline_indented(s: &str, indent: &str) -> String {
    let cleaned = sanitize_terminal(s);
    cleaned
        .split('\n')
        .map(|line| format!("{indent}{line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Strips terminal control sequences from multi-line text printed inline after
/// a `label: ` prefix, leaving line 1 inline and prefixing every continuation
/// line with `cont_indent` so continuation lines cannot forge sibling rows.
pub(crate) fn clean_inline_multiline(s: &str, cont_indent: &str) -> String {
    let cleaned = sanitize_terminal(s);
    let mut lines = cleaned.split('\n');
    let mut out = lines.next().unwrap_or_default().to_string();
    for line in lines {
        out.push('\n');
        out.push_str(cont_indent);
        out.push_str(line);
    }
    out
}

/// Canonical host name for this machine: reads the bus identity file
/// (`<bus_dir>/host`, immune to `AGENT_HOST`), else the running bus's
/// reported host, else `ctx.cfg().host`.
pub(crate) fn local_verified_host(ctx: &Ctx) -> String {
    if let Some(id_host) = agent_bus::identity_host(ctx.cfg().bus_dir())
        && validate_host(&id_host).is_ok()
    {
        return id_host;
    }
    if let Ok(info) = query_bus(ctx, LOCAL_BUS_QUERY_TIMEOUT)
        && validate_host(&info.host).is_ok()
    {
        return info.host;
    }
    ctx.cfg().host.clone()
}

/// Reports whether this host currently holds the task store role:
/// - if the local bus is running, asks it authoritatively (`info.task_store`);
/// - if the local bus is down, checks saved `bus/settings.json` using the
///   exact same gate as `serve_bus`: both `effective_task_store()` and
///   `OP_TASKS` present in `remote_ops`.
pub(crate) fn local_holds_task_store(ctx: &Ctx) -> bool {
    if let Ok(info) = query_bus(ctx, LOCAL_BUS_QUERY_TIMEOUT) {
        return info.task_store;
    }
    match load_bus_settings_readonly(ctx) {
        Ok(Some(saved)) => {
            saved.effective_task_store() && saved.remote_ops.iter().any(|o| o == OP_TASKS)
        }
        _ => false,
    }
}

/// Live in-process bus handles supplied by `control.sock` handlers so
/// task-store queries reuse the running bus's [`Conn`] (zero `bus.sock`
/// reconnects, borrowed `nc` is never closed) and honor request cancellation.
#[derive(Clone, Copy)]
pub(crate) struct TaskBusContext<'a> {
    pub nc: &'a Conn,
    pub bus_ctx: &'a Context,
    pub own_host: &'a str,
    pub serves_tasks: bool,
}

/// Calls `AgentService::tasks` directly on this host when this host holds the
/// task store role, using authoritative in-process bus state when `live_bus`
/// is `Some` (zero `bus.sock` reconnects) or falling back to
/// [`local_holds_task_store`] (running bus first, then saved settings).
/// Returns `Ok(None)` when this host does not hold the task store role.
pub(crate) fn call_local_if_store_live(
    ctx: &Ctx,
    action: TaskAction,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<Option<(String, TaskReply)>> {
    if let Some(bus) = live_bus {
        if !bus.serves_tasks {
            return Ok(None);
        }
        let host = bus.own_host.to_string();
        let reply = call_local_with_host(ctx, host.clone(), "", None, action)?;
        return Ok(Some((host, reply)));
    }
    if !local_holds_task_store(ctx) {
        return Ok(None);
    }
    let host = local_verified_host(ctx);
    let caller_agent = caller_actor(ctx);
    let reply = call_local_with_host(ctx, host.clone(), &caller_agent, None, action)?;
    Ok(Some((host, reply)))
}

/// Whether the current invocation comes from a recorded agent (process chain or
/// `AGENT_NAME`) or an unrecorded AI CLI session (`AI_AGENT` / `CLAUDECODE`).
pub(crate) fn is_agent_or_ai_caller(ctx: &Ctx) -> bool {
    !ctx.caller_agent().is_empty()
        || !getenv("AGENT_NAME").is_empty()
        || !getenv("AI_AGENT").is_empty()
        || !getenv("CLAUDECODE").is_empty()
}

/// Label for a person-started AI CLI session with no agent record, derived from
/// `AI_AGENT` / `CLAUDECODE` environment values (formatted as a valid agent-name
/// token so it vouches cleanly across the bus and never records as `person@host`).
pub(crate) fn ai_session_label_from_env(
    ai_agent: Option<&str>,
    claudecode: Option<&str>,
) -> Option<String> {
    if let Some(v) = ai_agent.map(str::trim).filter(|s| !s.is_empty()) {
        let tool = v.split('_').next().unwrap_or_default();
        if tool.to_ascii_lowercase().starts_with("claude") {
            return Some("claude-session".to_string());
        }
        let b = tool.as_bytes();
        if !b.is_empty()
            && b.len() <= 24
            && b[0].is_ascii_alphabetic()
            && b[1..]
                .iter()
                .all(|c| c.is_ascii_alphanumeric() || *c == b'-')
        {
            return Some(format!("{tool}-session"));
        }
        return Some("ai-session".to_string());
    }
    if claudecode.is_some_and(|s| !s.trim().is_empty()) {
        return Some("claude-session".to_string());
    }
    None
}

fn unrecorded_ai_session_label() -> Option<String> {
    let ai = getenv("AI_AGENT");
    let cc = getenv("CLAUDECODE");
    ai_session_label_from_env(
        (!ai.is_empty()).then_some(ai.as_str()),
        (!cc.is_empty()).then_some(cc.as_str()),
    )
}

/// Resolves the claimed actor name for general task/decision operations:
/// recorded agent, else unrecorded AI session label (`claude-session`, etc.),
/// else `""` (a person).
pub(crate) fn caller_actor(ctx: &Ctx) -> String {
    let agent = ctx.caller_agent();
    if !agent.is_empty() {
        return agent;
    }
    unrecorded_ai_session_label().unwrap_or_default()
}

/// Marker error for an unreachable task store (bus down or no host serving
/// `serves/tasks`), distinct from domain errors returned by a live store.
#[derive(Debug)]
pub(crate) struct StoreUnreachableError(pub(crate) String);

impl std::fmt::Display for StoreUnreachableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreUnreachableError {}

/// Reports whether `err` means no task store answered at all (no bus, no
/// responder): the write was never delivered, so it may queue in the outbox.
/// A timeout is not this: the hub may have applied the write
/// ([`TASK_TIMEOUT_MAY_HAVE_APPLIED`]).
pub(crate) fn is_store_unreachable(err: &anyhow::Error) -> bool {
    is_no_bus(err)
        || agent_bus::is_no_responders(err)
        || err
            .chain()
            .any(|e| e.downcast_ref::<StoreUnreachableError>().is_some())
}

/// Reports whether `err` means the store gave no usable answer: unreachable,
/// or it did not answer in time. For reads and best-effort paths (the spawn
/// briefing, `run --task`), never to decide whether a write may be queued.
pub(crate) fn is_store_unavailable(err: &anyhow::Error) -> bool {
    is_store_unreachable(err) || is_unanswered(err)
}

/// The error a write gets when the hub did not answer in time (design S0
/// decision 2): it may have been applied, so it is never queued.
pub(crate) const TASK_TIMEOUT_MAY_HAVE_APPLIED: &str = "the hub didn't answer in time; it may have applied this: check agent friction list / agent task show before retrying";

/// Whether `action` changes the store (a timeout on it may have applied).
fn action_writes(action: &TaskAction) -> bool {
    !matches!(
        action,
        TaskAction::Info
            | TaskAction::Where { .. }
            | TaskAction::List(_)
            | TaskAction::Show { .. }
            | TaskAction::Artifacts(_)
            | TaskAction::Export
            | TaskAction::ConfigShow
            | TaskAction::ConfigCheckScript { .. }
            | TaskAction::PracticeProposalList { .. }
            | TaskAction::PracticeProposalShow { .. }
    )
}

/// Adds [`TASK_TIMEOUT_MAY_HAVE_APPLIED`] to a write's timeout.
fn note_write_timeout<T>(writes: bool, res: anyhow::Result<T>) -> anyhow::Result<T> {
    match res {
        Err(e) if writes && agent_bus::is_timeout(&e) => {
            Err(e.context(TASK_TIMEOUT_MAY_HAVE_APPLIED))
        }
        other => other,
    }
}

/// Whether `s` is a short item id (`t12`): the store host's own items,
/// typed without the `<host>-` prefix.
pub(crate) fn is_short_task_id(s: &str) -> bool {
    let Some(seq) = s.strip_prefix('t') else {
        return false;
    };
    !seq.is_empty()
        && seq.bytes().all(|b| b.is_ascii_digit())
        && !seq.starts_with('0')
        && seq
            .parse::<i64>()
            .is_ok_and(|n| (1..=MAX_SHORT_TASK_SEQ).contains(&n))
}

/// The largest sequence number a short id may carry.
const MAX_SHORT_TASK_SEQ: i64 = 1_000_000_000;

/// The ids in `action` a person or agent types (the item, and the items an
/// update or create names), for short-id expansion.
fn action_ids_mut(action: &mut TaskAction) -> Vec<&mut String> {
    match action {
        TaskAction::Where { id } | TaskAction::Show { id } => vec![id],
        TaskAction::Claim(r) => vec![&mut r.id],
        TaskAction::Block(r) => vec![&mut r.id],
        TaskAction::Done(r) => vec![&mut r.id, &mut r.duplicate_of],
        TaskAction::Vote(r) => vec![&mut r.id],
        TaskAction::Artifacts(r) => vec![&mut r.item_id],
        TaskAction::List(r) => vec![&mut r.parent_id],
        TaskAction::RecordCheck(r) => vec![&mut r.item_id],
        TaskAction::RecordInstall(r) => vec![&mut r.item_id],
        TaskAction::Update(r) => {
            let r = &mut **r;
            let mut ids = vec![&mut r.id];
            ids.extend(r.parent_id.as_mut());
            ids.extend(r.add_deps.iter_mut());
            ids.extend(r.rm_deps.iter_mut());
            ids.extend(r.add_resolves.iter_mut());
            ids.extend(r.rm_resolves.iter_mut());
            ids
        }
        TaskAction::Create(r) => {
            let mut ids = vec![&mut r.parent_id];
            ids.extend(r.depends_on.iter_mut());
            ids.extend(r.resolves.iter_mut());
            ids
        }
        _ => Vec::new(),
    }
}

/// Expands short ids (`t12`) in `target_id` and `action` to `<store>-t12`
/// (design S0 decision 4): against `store` when one is named, else against
/// the one store serving tasks. More than one store refuses; none leaves the
/// ids as typed (the call then fails as unreachable).
fn expand_short_ids(
    target_id: Option<&str>,
    action: &mut TaskAction,
    stores: impl FnOnce() -> Vec<String>,
) -> anyhow::Result<Option<String>> {
    let mut ids = action_ids_mut(action);
    let short: Vec<String> = target_id
        .into_iter()
        .map(str::to_string)
        .chain(ids.iter().map(|s| s.trim().to_string()))
        .filter(|s| is_short_task_id(s))
        .collect();
    if short.is_empty() {
        return Ok(target_id.map(str::to_string));
    }
    let mut hosts: Vec<String> = Vec::new();
    for h in stores() {
        if !h.is_empty() && !hosts.iter().any(|x| x.eq_ignore_ascii_case(&h)) {
            hosts.push(h);
        }
    }
    let host = match hosts.as_slice() {
        [] => return Ok(target_id.map(str::to_string)),
        [only] => only.clone(),
        _ => anyhow::bail!(
            "{} is ambiguous with more than one task store: use the full id",
            short[0]
        ),
    };
    let expand = |s: &str| {
        if is_short_task_id(s.trim()) {
            format!("{host}-{}", s.trim())
        } else {
            s.to_string()
        }
    };
    for id in ids.iter_mut() {
        **id = expand(id);
    }
    Ok(target_id.map(expand))
}

/// Reports whether `err` is a positive "task not found" reply from a live store
/// (typed [`agent_service::TaskNotFoundError`] locally, or a [`agent_bus::RemoteError`]
/// carrying that exact message over the bus).
pub(crate) fn is_task_not_found(err: &anyhow::Error, task_id: &str) -> bool {
    if err.chain().any(|e| {
        e.downcast_ref::<agent_service::TaskNotFoundError>()
            .is_some()
    }) {
        return true;
    }
    // Over the bus, or as a write's refusal, only the text says which.
    let want = format!("task {:?} not found", task_id.trim());
    err.chain().any(|e| {
        e.downcast_ref::<agent_bus::RemoteError>().is_some()
            || e.downcast_ref::<agent_bus::TaskRefused>().is_some()
    }) && format!("{err:#}").contains(&want)
}

/// Connects to the local bus for `OP_TASKS`, turning `ErrNoBus` into a clear,
/// actionable error naming what to check.
fn connect_bus_for_tasks(ctx: &Ctx) -> anyhow::Result<RpcClient> {
    connect_bus_for_tasks_timeout(ctx, TASK_RPC_TIMEOUT)
}

fn connect_bus_for_tasks_timeout(ctx: &Ctx, timeout: Duration) -> anyhow::Result<RpcClient> {
    if timeout.is_zero() {
        return Err(anyhow::Error::new(StoreUnreachableError(
            "task store request timed out (budget exhausted)".to_string(),
        )));
    }
    let local_host = local_verified_host(ctx);
    let nc = ctx.bus_connect().map_err(|e| {
        if is_no_bus(&e) {
            anyhow::Error::new(StoreUnreachableError(format!(
                "no task store reachable: host {local_host} does not hold the task store role and its bus is not running (check `agent bus status`, start the bus with `agent bus start`, or enable a store locally with `agent bus start --task-store on`)"
            )))
        } else {
            e.context("connecting to agent bus for tasks")
        }
    })?;
    Ok(RpcClient::new(nc, timeout))
}

/// Calls `AgentService::tasks` directly on this host using `TaskCaller::local`
/// with the canonical bus-identity host name (never trusting `AGENT_HOST`).
fn call_local(
    ctx: &Ctx,
    caller_agent: &str,
    proof: Option<AnswerProof>,
    action: TaskAction,
) -> anyhow::Result<TaskReply> {
    call_local_with_host(ctx, local_verified_host(ctx), caller_agent, proof, action)
}

fn call_local_with_host(
    ctx: &Ctx,
    local_host: String,
    caller_agent: &str,
    proof: Option<AnswerProof>,
    action: TaskAction,
) -> anyhow::Result<TaskReply> {
    let caller = TaskCaller::local(local_host, caller_agent, proof);
    let mut req = TaskRequest::new(action).with_from(caller_agent);
    if let Some(p) = caller.proof.clone() {
        req = req.with_proof(p);
    }
    ctx.service()?.tasks(&caller, req)
}

/// Dispatches a single-target `TaskAction` (create, show, claim, update, block,
/// done, vote, export, import, etc.).
pub(crate) fn call_task_op(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    action: TaskAction,
    proof: Option<AnswerProof>,
) -> anyhow::Result<TaskReply> {
    // For proof-bearing calls, bind the caller directly to the process chain /
    // env without TTY shortcuts:
    // - Person proof always has empty caller (verified by Ctx::is_person).
    // - Relayed proof always carries the real agent name from ctx.caller_agent().
    let caller_agent = match &proof {
        Some(AnswerProof::Person | AnswerProof::UiDirect) => String::new(),
        Some(AnswerProof::Relayed { .. }) => ctx.caller_agent(),
        _ => caller_actor(ctx),
    };
    call_task_op_as(ctx, store_flag, target_id, &caller_agent, action, proof)
}

/// Optional additive capability required in [`TaskStoreInfo::features`] for
/// `action` (so additive tables never require a one-way major schema bump).
fn action_required_feature(action: &TaskAction) -> Option<&'static str> {
    match action {
        TaskAction::PracticeProposalCreate(_)
        | TaskAction::PracticeProposalList { .. }
        | TaskAction::PracticeProposalShow { .. }
        | TaskAction::PracticeProposalAnswer { .. } => Some(TASK_FEATURE_PRACTICE_PROPOSALS),
        _ => None,
    }
}

fn check_store_info_for_action(
    info: &TaskStoreInfo,
    target_host: Option<&str>,
    action: &TaskAction,
) -> anyhow::Result<()> {
    let host = if info.store_host.is_empty() {
        target_host.unwrap_or("unknown")
    } else {
        info.store_host.as_str()
    };
    // Every action needs a store at this client's schema (design S0 §3.1):
    // an older store would misread or refuse v3 shapes.
    if !matches!(action, TaskAction::Info) && info.schema_version < TASK_SCHEMA_VERSION {
        anyhow::bail!("{}", agent_bus::pre_v3_store_refusal(host));
    }
    if let Some(feat) = action_required_feature(action)
        && !info.features.iter().any(|f| f == feat)
    {
        anyhow::bail!(
            "the store host {host} runs an older agent that does not support practice proposals (missing store feature {feat:?}): upgrade it first"
        );
    }
    Ok(())
}

/// Checks that the target store host is at this client's task schema and
/// reports any additive [`TaskStoreInfo::features`] required by `action`,
/// asking `info` once per process (cached on `ctx`).
pub(crate) fn ensure_store_schema_for_action(
    ctx: &Ctx,
    client: &RpcClient,
    bctx: &Context,
    target_host: Option<&str>,
    caller_agent: &str,
    action: &TaskAction,
) -> anyhow::Result<()> {
    if matches!(action, TaskAction::Info) {
        return Ok(());
    }
    let cache_key = target_host.unwrap_or("").to_ascii_lowercase();
    let cached = {
        let cache = ctx
            .task_store_info_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.get(&cache_key).cloned()
    };
    let info = match cached {
        Some(info) => info,
        None => {
            let info_req = TaskRequest::new(TaskAction::Info).with_from(caller_agent);
            let reply = client.call_tasks(bctx, target_host, &info_req)?;
            let TaskReply::Info(info) = reply else {
                anyhow::bail!("unexpected task info reply: {reply:?}");
            };
            let mut cache = ctx
                .task_store_info_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.insert(cache_key, info.clone());
            if !info.store_host.is_empty() {
                cache.insert(info.store_host.to_ascii_lowercase(), info.clone());
            }
            info
        }
    };
    check_store_info_for_action(&info, target_host, action)
}

fn ensure_v2_store_for_action(
    ctx: &Ctx,
    client: &RpcClient,
    bctx: &Context,
    target_host: Option<&str>,
    caller_agent: &str,
    action: &TaskAction,
) -> anyhow::Result<()> {
    ensure_store_schema_for_action(ctx, client, bctx, target_host, caller_agent, action)
}

/// Dispatches a single-target `TaskAction` with an explicit `caller_agent`
/// (used when a follow-up call such as a relayer's reading note must record the
/// same resolved agent as the relayed answer).
pub(crate) fn call_task_op_as(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    caller_agent: &str,
    action: TaskAction,
    proof: Option<AnswerProof>,
) -> anyhow::Result<TaskReply> {
    call_task_op_as_timeout(
        ctx,
        store_flag,
        target_id,
        caller_agent,
        action,
        proof,
        TASK_RPC_TIMEOUT,
    )
}

/// Dispatches a single-target `TaskAction` bounded by `timeout` on remote calls.
pub(crate) fn call_task_op_timeout(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    action: TaskAction,
    proof: Option<AnswerProof>,
    timeout: Duration,
) -> anyhow::Result<TaskReply> {
    let caller_agent = match &proof {
        Some(AnswerProof::Person | AnswerProof::UiDirect) => String::new(),
        Some(AnswerProof::Relayed { .. }) => ctx.caller_agent(),
        _ => caller_actor(ctx),
    };
    call_task_op_as_timeout(
        ctx,
        store_flag,
        target_id,
        &caller_agent,
        action,
        proof,
        timeout,
    )
}

/// Like [`call_task_op_as_timeout`], borrowing a running bus's
/// [`TaskBusContext`] when `live_bus` is `Some` (zero `bus.sock` reconnects,
/// respects caller cancellation on both store discovery and RPC calls).
#[allow(clippy::too_many_arguments)]
pub(crate) fn call_task_op_as_live(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    caller_agent: &str,
    action: TaskAction,
    proof: Option<AnswerProof>,
    timeout: Duration,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<TaskReply> {
    let Some(bus) = live_bus else {
        return call_task_op_as_timeout(
            ctx,
            store_flag,
            target_id,
            caller_agent,
            action,
            proof,
            timeout,
        );
    };
    if let Some(err) = bus.bus_ctx.err() {
        return Err(anyhow::anyhow!(err));
    }
    let store_arg = store_flag.trim();
    let mut action = action;
    let target_id = expand_short_ids(target_id, &mut action, || {
        if !store_arg.is_empty() {
            return vec![canonical_host(ctx, store_arg)];
        }
        let mut hosts = Vec::new();
        if bus.serves_tasks {
            hosts.push(bus.own_host.to_string());
        }
        if let Ok(stores) = agent_bus::task_store_hosts_ctx(bus.nc, bus.bus_ctx) {
            hosts.extend(stores);
        }
        hosts
    })?;
    let target_id = target_id.as_deref();
    let writes = action_writes(&action);
    note_write_timeout(
        writes,
        call_task_op_live_routed(
            ctx,
            store_arg,
            target_id,
            caller_agent,
            action,
            proof,
            timeout,
            bus,
        ),
    )
}

/// [`call_task_op_as_live`] after short-id expansion.
#[allow(clippy::too_many_arguments)]
fn call_task_op_live_routed(
    ctx: &Ctx,
    store_arg: &str,
    target_id: Option<&str>,
    caller_agent: &str,
    action: TaskAction,
    proof: Option<AnswerProof>,
    timeout: Duration,
    bus: TaskBusContext<'_>,
) -> anyhow::Result<TaskReply> {
    if !store_arg.is_empty() {
        if store_arg.eq_ignore_ascii_case(bus.own_host) && bus.serves_tasks {
            return call_local_with_host(
                ctx,
                bus.own_host.to_string(),
                caller_agent,
                proof,
                action,
            );
        }
        if timeout.is_zero() {
            return Err(anyhow::Error::new(StoreUnreachableError(
                "task store request timed out (budget exhausted)".to_string(),
            )));
        }
        let client = RpcClient::new(bus.nc.clone(), timeout);
        let target = resolve_canonical_store(ctx, &client, store_arg);
        ensure_v2_store_for_action(
            ctx,
            &client,
            bus.bus_ctx,
            Some(&target),
            caller_agent,
            &action,
        )?;
        let mut req = TaskRequest::new(action).with_from(caller_agent);
        if let Some(p) = proof {
            req = req.with_proof(p);
        }
        return client.call_tasks(bus.bus_ctx, Some(&target), &req);
    }

    if bus.serves_tasks {
        if let Some(id) = target_id {
            let local_has = matches!(
                call_local_with_host(
                    ctx,
                    bus.own_host.to_string(),
                    caller_agent,
                    None,
                    TaskAction::Where { id: id.to_string() },
                ),
                Ok(TaskReply::Where(w)) if w.found
            );
            if !local_has
                && !timeout.is_zero()
                && let Ok(stores) = agent_bus::task_store_hosts_ctx(bus.nc, bus.bus_ctx)
                && stores.iter().any(|h| !h.eq_ignore_ascii_case(bus.own_host))
            {
                let client = RpcClient::new(bus.nc.clone(), timeout);
                if let Ok(remote_store) =
                    client.resolve_task_store_for_id(bus.bus_ctx, id, Some(&stores))
                    && !remote_store.eq_ignore_ascii_case(bus.own_host)
                {
                    ensure_v2_store_for_action(
                        ctx,
                        &client,
                        bus.bus_ctx,
                        Some(&remote_store),
                        caller_agent,
                        &action,
                    )?;
                    let mut req = TaskRequest::new(action).with_from(caller_agent);
                    if let Some(p) = proof {
                        req = req.with_proof(p);
                    }
                    return client.call_tasks(bus.bus_ctx, Some(&remote_store), &req);
                }
            }
        }
        if let Some(err) = bus.bus_ctx.err() {
            return Err(anyhow::anyhow!(err));
        }
        return call_local_with_host(ctx, bus.own_host.to_string(), caller_agent, proof, action);
    }

    if timeout.is_zero() {
        return Err(anyhow::Error::new(StoreUnreachableError(
            "task store request timed out (budget exhausted)".to_string(),
        )));
    }
    let client = RpcClient::new(bus.nc.clone(), timeout);
    let stores = discovered_stores_or_err_ctx(bus.nc, bus.bus_ctx)?;
    if let Some(id) = target_id {
        let target = client.resolve_task_store_for_id(bus.bus_ctx, id, Some(&stores))?;
        ensure_v2_store_for_action(
            ctx,
            &client,
            bus.bus_ctx,
            Some(&target),
            caller_agent,
            &action,
        )?;
        let mut req = TaskRequest::new(action).with_from(caller_agent);
        if let Some(p) = proof {
            req = req.with_proof(p);
        }
        return client.call_tasks(bus.bus_ctx, Some(&target), &req);
    }
    match stores.as_slice() {
        [only] => {
            ensure_v2_store_for_action(
                ctx,
                &client,
                bus.bus_ctx,
                Some(only),
                caller_agent,
                &action,
            )?;
            let mut req = TaskRequest::new(action).with_from(caller_agent);
            if let Some(p) = proof {
                req = req.with_proof(p);
            }
            client.call_tasks(bus.bus_ctx, Some(only), &req)
        }
        many => anyhow::bail!(
            "more than one host advertises serves/{OP_TASKS} ({}): pass --store <host> to pick one",
            many.join(", ")
        ),
    }
}

/// Dispatches a single-target `TaskAction` with an explicit `caller_agent` and
/// `timeout` bound on remote RPC calls.
pub(crate) fn call_task_op_as_timeout(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    caller_agent: &str,
    action: TaskAction,
    proof: Option<AnswerProof>,
    timeout: Duration,
) -> anyhow::Result<TaskReply> {
    let local_host = local_verified_host(ctx);
    let store_arg = store_flag.trim();
    let local_store = local_holds_task_store(ctx);
    let mut action = action;
    let target_id = expand_short_ids(target_id, &mut action, || {
        if !store_arg.is_empty() {
            return vec![canonical_host(ctx, store_arg)];
        }
        let mut hosts = Vec::new();
        if local_store {
            hosts.push(local_host.clone());
        }
        if let Ok(nc) = ctx.bus_connect()
            && let Ok(stores) = agent_bus::task_store_hosts(&nc)
        {
            hosts.extend(stores);
        }
        hosts
    })?;
    let target_id = target_id.as_deref();
    let writes = action_writes(&action);
    note_write_timeout(
        writes,
        call_task_op_routed(
            ctx,
            store_arg,
            target_id,
            caller_agent,
            action,
            proof,
            timeout,
            &local_host,
            local_store,
        ),
    )
}

/// [`call_task_op_as_timeout`] after short-id expansion.
#[allow(clippy::too_many_arguments)]
fn call_task_op_routed(
    ctx: &Ctx,
    store_arg: &str,
    target_id: Option<&str>,
    caller_agent: &str,
    action: TaskAction,
    proof: Option<AnswerProof>,
    timeout: Duration,
    local_host: &str,
    local_store: bool,
) -> anyhow::Result<TaskReply> {
    // Explicit `--store HOST`
    if !store_arg.is_empty() {
        if store_arg.eq_ignore_ascii_case(local_host) && local_store {
            return call_local(ctx, caller_agent, proof, action);
        }
        let client = connect_bus_for_tasks_timeout(ctx, timeout)?;
        let bctx = Context::background();
        let target = resolve_canonical_store(ctx, &client, store_arg);
        ensure_v2_store_for_action(ctx, &client, &bctx, Some(&target), caller_agent, &action)?;
        let mut req = TaskRequest::new(action).with_from(caller_agent);
        if let Some(p) = proof {
            req = req.with_proof(p);
        }
        return client.call_tasks(&bctx, Some(&target), &req);
    }

    // No `--store`: prefer direct local store if this host holds the role.
    if local_store {
        if let Some(id) = target_id {
            let local_has = matches!(
                call_local(
                    ctx,
                    caller_agent,
                    None,
                    TaskAction::Where { id: id.to_string() },
                ),
                Ok(TaskReply::Where(w)) if w.found
            );
            if !local_has
                && !timeout.is_zero()
                && let Ok(nc) = ctx.bus_connect()
                && let Ok(stores) = agent_bus::task_store_hosts(&nc)
                && stores.iter().any(|h| !h.eq_ignore_ascii_case(local_host))
            {
                let client = RpcClient::new(nc, timeout);
                let bctx = Context::background();
                if let Ok(remote_store) = client.resolve_task_store_for_id(&bctx, id, Some(&stores))
                    && !remote_store.eq_ignore_ascii_case(local_host)
                {
                    ensure_v2_store_for_action(
                        ctx,
                        &client,
                        &bctx,
                        Some(&remote_store),
                        caller_agent,
                        &action,
                    )?;
                    let mut req = TaskRequest::new(action).with_from(caller_agent);
                    if let Some(p) = proof {
                        req = req.with_proof(p);
                    }
                    return client.call_tasks(&bctx, Some(&remote_store), &req);
                }
            }
        }
        return call_local(ctx, caller_agent, proof, action);
    }

    // Leaf host (does not hold the store role): route over the bus.
    let client = connect_bus_for_tasks_timeout(ctx, timeout)?;
    let bctx = Context::background();
    let stores = discovered_stores_or_err(&client)?;
    if let Some(id) = target_id {
        let target = client.resolve_task_store_for_id(&bctx, id, Some(&stores))?;
        ensure_v2_store_for_action(ctx, &client, &bctx, Some(&target), caller_agent, &action)?;
        let mut req = TaskRequest::new(action).with_from(caller_agent);
        if let Some(p) = proof {
            req = req.with_proof(p);
        }
        return client.call_tasks(&bctx, Some(&target), &req);
    }
    match stores.as_slice() {
        [only] => {
            ensure_v2_store_for_action(ctx, &client, &bctx, Some(only), caller_agent, &action)?;
            let mut req = TaskRequest::new(action).with_from(caller_agent);
            if let Some(p) = proof {
                req = req.with_proof(p);
            }
            client.call_tasks(&bctx, Some(only), &req)
        }
        many => anyhow::bail!(
            "more than one host advertises serves/{OP_TASKS} ({}): pass --store <host> to pick one",
            many.join(", ")
        ),
    }
}

/// Resolves `--store` spelling against live `serves/tasks` hosts (case-insensitive)
/// and trusted peers so Zenoh subjects match exact host casing.
fn resolve_canonical_store(ctx: &Ctx, client: &RpcClient, raw: &str) -> String {
    if let Ok(stores) = client.task_store_hosts()
        && let Some(found) = stores.into_iter().find(|h| h.eq_ignore_ascii_case(raw))
    {
        return found;
    }
    canonical_host(ctx, raw)
}

/// Dispatches `task list`, fanning out across multiple stores when `--store` is
/// omitted on a multi-store fleet.
pub(crate) fn call_task_list(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskListRequest,
) -> anyhow::Result<Vec<TaskItem>> {
    call_task_list_timeout(ctx, store_flag, req, TASK_RPC_TIMEOUT)
}

/// Dispatches `task list` with a per-call timeout bound on remote stores.
pub(crate) fn call_task_list_timeout(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskListRequest,
    timeout: Duration,
) -> anyhow::Result<Vec<TaskItem>> {
    call_task_list_with_stores_timeout(ctx, store_flag, req, timeout).map(|(_, items)| items)
}

/// Like [`call_task_list_timeout`], also returning the canonical store host(s)
/// that answered (local host or discovered `serves/tasks` hosts).
pub(crate) fn call_task_list_with_stores_timeout(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskListRequest,
    timeout: Duration,
) -> anyhow::Result<(Vec<String>, Vec<TaskItem>)> {
    call_task_list_with_stores_live(ctx, store_flag, req, timeout, None)
}

/// Shared live-bus task-store fan-out used by [`call_task_list_with_stores_live`]
/// (zero `bus.sock` reconnects; borrowed `nc` is never closed; respects
/// `bus.bus_ctx` cancellation).
fn call_live_task_stores<T, F>(
    ctx: &Ctx,
    bus: TaskBusContext<'_>,
    caller_agent: &str,
    action: TaskAction,
    timeout: Duration,
    what: &str,
    extract: F,
) -> anyhow::Result<(Vec<String>, Vec<T>)>
where
    F: Fn(TaskReply) -> Result<Vec<T>, String>,
{
    if let Some(err) = bus.bus_ctx.err() {
        return Err(anyhow::anyhow!(err));
    }
    if bus.serves_tasks {
        let host = bus.own_host.to_string();
        let reply = call_local_with_host(ctx, host.clone(), caller_agent, None, action)?;
        let items =
            extract(reply).map_err(|other| anyhow::anyhow!("unexpected {what} reply: {other}"))?;
        return Ok((vec![host], items));
    }
    if timeout.is_zero() {
        return Err(anyhow::Error::new(StoreUnreachableError(
            "task store request timed out (budget exhausted)".to_string(),
        )));
    }
    let client = RpcClient::new(bus.nc.clone(), timeout);
    let stores = discovered_stores_or_err_ctx(bus.nc, bus.bus_ctx)?;
    let wire = TaskRequest::new(action).with_from(caller_agent);
    let mut all = Vec::new();
    for host in &stores {
        ensure_v2_store_for_action(
            ctx,
            &client,
            bus.bus_ctx,
            Some(host),
            caller_agent,
            &wire.action,
        )?;
        let reply = client.call_tasks(bus.bus_ctx, Some(host), &wire)?;
        let items = extract(reply)
            .map_err(|other| anyhow::anyhow!("unexpected {what} reply from {host}: {other}"))?;
        all.extend(items);
    }
    Ok((stores, all))
}

/// Like [`call_task_list_with_stores_timeout`], borrowing a running bus's
/// [`TaskBusContext`] when `live_bus` is `Some` (zero `bus.sock` reconnects,
/// respects caller cancellation).
pub(crate) fn call_task_list_with_stores_live(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskListRequest,
    timeout: Duration,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<(Vec<String>, Vec<TaskItem>)> {
    call_task_list_with_stores_live_as(ctx, store_flag, "", req, timeout, live_bus)
}

/// Like [`call_task_list_with_stores_live`], attributing live-bus queries to an
/// explicit `caller_agent` actor rather than the daemon's own ancestry.
pub(crate) fn call_task_list_with_stores_live_as(
    ctx: &Ctx,
    store_flag: &str,
    caller_agent: &str,
    req: TaskListRequest,
    timeout: Duration,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<(Vec<String>, Vec<TaskItem>)> {
    // `--parent t5`: the one store's item.
    let mut action = TaskAction::List(req);
    expand_short_ids(None, &mut action, || {
        if !store_flag.trim().is_empty() {
            return vec![canonical_host(ctx, store_flag.trim())];
        }
        let mut hosts = Vec::new();
        match live_bus {
            Some(bus) => {
                if bus.serves_tasks {
                    hosts.push(bus.own_host.to_string());
                }
                if let Ok(stores) = agent_bus::task_store_hosts_ctx(bus.nc, bus.bus_ctx) {
                    hosts.extend(stores);
                }
            }
            None => {
                if local_holds_task_store(ctx) {
                    hosts.push(local_verified_host(ctx));
                }
                if let Ok(nc) = ctx.bus_connect()
                    && let Ok(stores) = agent_bus::task_store_hosts(&nc)
                {
                    hosts.extend(stores);
                }
            }
        }
        hosts
    })?;
    let TaskAction::List(req) = action else {
        unreachable!("a list action stays a list action")
    };
    if let Some(bus) = live_bus
        && store_flag.trim().is_empty()
    {
        let (stores, mut all) = call_live_task_stores(
            ctx,
            bus,
            caller_agent,
            TaskAction::List(req),
            timeout,
            "task list",
            |reply| match reply {
                TaskReply::Items(items) => Ok(items),
                other => Err(format!("{other:?}")),
            },
        )?;
        if stores.len() > 1 {
            all.sort_by(|a, b| {
                a.priority
                    .cmp(&b.priority)
                    .then_with(|| a.created_at.cmp(&b.created_at))
                    .then_with(|| a.id.cmp(&b.id))
            });
        }
        return Ok((stores, all));
    }
    if !store_flag.trim().is_empty() || local_holds_task_store(ctx) {
        let host = if !store_flag.trim().is_empty() {
            canonical_host(ctx, store_flag.trim())
        } else {
            local_verified_host(ctx)
        };
        let items = match call_task_op_timeout(
            ctx,
            store_flag,
            None,
            TaskAction::List(req),
            None,
            timeout,
        )? {
            TaskReply::Items(items) => items,
            other => anyhow::bail!("unexpected task list reply: {other:?}"),
        };
        return Ok((vec![host], items));
    }
    let client = connect_bus_for_tasks_timeout(ctx, timeout)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = caller_actor(ctx);
    let wire = TaskRequest::new(TaskAction::List(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
        ensure_v2_store_for_action(ctx, &client, &bctx, Some(host), &caller_agent, &wire.action)?;
        match client.call_tasks(&bctx, Some(host), &wire)? {
            TaskReply::Items(items) => all.extend(items),
            other => anyhow::bail!("unexpected task list reply from {host}: {other:?}"),
        }
    }
    if stores.len() > 1 {
        all.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
    }
    Ok((stores, all))
}

/// Dispatches `task artifacts` query, fanning out when `--store` and `item_id`
/// are omitted on a multi-store fleet.
pub(crate) fn call_task_artifacts(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskArtifactsRequest,
) -> anyhow::Result<Vec<TaskArtifact>> {
    let target_id = (!req.item_id.is_empty()).then(|| req.item_id.clone());
    if !store_flag.trim().is_empty() || target_id.is_some() || local_holds_task_store(ctx) {
        return match call_task_op(
            ctx,
            store_flag,
            target_id.as_deref(),
            TaskAction::Artifacts(req),
            None,
        )? {
            TaskReply::Artifacts(arts) => Ok(arts),
            other => anyhow::bail!("unexpected task artifacts reply: {other:?}"),
        };
    }
    let client = connect_bus_for_tasks(ctx)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = caller_actor(ctx);
    let wire = TaskRequest::new(TaskAction::Artifacts(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
        ensure_v2_store_for_action(ctx, &client, &bctx, Some(host), &caller_agent, &wire.action)?;
        match client.call_tasks(&bctx, Some(host), &wire)? {
            TaskReply::Artifacts(arts) => all.extend(arts),
            other => anyhow::bail!("unexpected task artifacts reply from {host}: {other:?}"),
        }
    }
    Ok(all)
}

fn discovered_stores_or_err(client: &RpcClient) -> anyhow::Result<Vec<String>> {
    let stores = client.task_store_hosts()?;
    if stores.is_empty() {
        return Err(anyhow::Error::new(StoreUnreachableError(format!(
            "no host currently advertises serves/{OP_TASKS}: check `agent bus status`, start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`), and ensure its bus/settings.json includes {OP_TASKS}"
        ))));
    }
    Ok(stores)
}

fn discovered_stores_or_err_ctx(
    nc: &agent_bus::Conn,
    bus_ctx: &Context,
) -> anyhow::Result<Vec<String>> {
    let stores = agent_bus::task_store_hosts_ctx(nc, bus_ctx)?;
    if stores.is_empty() {
        return Err(anyhow::Error::new(StoreUnreachableError(format!(
            "no host currently advertises serves/{OP_TASKS}: check `agent bus status`, start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`), and ensure its bus/settings.json includes {OP_TASKS}"
        ))));
    }
    Ok(stores)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_bus::TaskStoreInfo;

    #[test]
    fn a_timeout_is_never_unreachable_and_a_write_says_it_may_have_applied() {
        let timeout = || {
            anyhow::Error::new(agent_bus::TimeoutError {
                host: "hub".into(),
                op: OP_TASKS.into(),
                timeout: Duration::from_secs(5),
            })
        };
        let no_responder = anyhow::Error::new(agent_bus::NoRespondersError {
            host: "hub".into(),
            op: OP_TASKS.into(),
            hint: None,
        });
        // Only an undelivered write may queue in the outbox (decision 2).
        assert!(!is_store_unreachable(&timeout()));
        assert!(is_store_unavailable(&timeout()));
        assert!(is_store_unreachable(&no_responder));
        let done = TaskAction::Done(agent_bus::TaskDoneRequest {
            id: "hub-t1".into(),
            ..Default::default()
        });
        let err = note_write_timeout::<()>(action_writes(&done), Err(timeout())).unwrap_err();
        assert!(
            format!("{err:#}").starts_with(TASK_TIMEOUT_MAY_HAVE_APPLIED),
            "{err:#}"
        );
        assert_eq!(
            TASK_TIMEOUT_MAY_HAVE_APPLIED,
            "the hub didn't answer in time; it may have applied this: check agent friction list / agent task show before retrying"
        );
        let show = TaskAction::Show {
            id: "hub-t1".into(),
        };
        let err = note_write_timeout::<()>(action_writes(&show), Err(timeout())).unwrap_err();
        assert!(!format!("{err:#}").contains("may have applied"), "{err:#}");
    }

    #[test]
    fn short_ids_expand_against_the_one_store_and_refuse_with_two() {
        let mut action = TaskAction::Update(Box::new(agent_bus::TaskUpdateRequest {
            id: "t12".into(),
            add_resolves: vec!["t7".into(), "laptop-t3".into()],
            parent_id: Some("t2".into()),
            ..Default::default()
        }));
        let target = expand_short_ids(Some("t12"), &mut action, || vec!["hub".into()]).unwrap();
        assert_eq!(target.as_deref(), Some("hub-t12"));
        let TaskAction::Update(req) = &action else {
            unreachable!()
        };
        assert_eq!(req.id, "hub-t12");
        assert_eq!(req.add_resolves, ["hub-t7", "laptop-t3"]);
        assert_eq!(req.parent_id.as_deref(), Some("hub-t2"));

        // Full ids never ask for the stores.
        let mut show = TaskAction::Show {
            id: "hub-t1".into(),
        };
        let t = expand_short_ids(Some("hub-t1"), &mut show, || panic!("not asked")).unwrap();
        assert_eq!(t.as_deref(), Some("hub-t1"));

        let mut action = TaskAction::Show { id: "t12".into() };
        let err = expand_short_ids(Some("t12"), &mut action, || {
            vec!["hub".into(), "laptop".into()]
        })
        .unwrap_err();
        assert_eq!(
            format!("{err:#}"),
            "t12 is ambiguous with more than one task store: use the full id"
        );
        // One store under two spellings is one store.
        let mut action = TaskAction::Show { id: "t1".into() };
        let t =
            expand_short_ids(Some("t1"), &mut action, || vec!["hub".into(), "HUB".into()]).unwrap();
        assert_eq!(t.as_deref(), Some("hub-t1"));
        for not_short in ["t", "t0", "t01", "tx", "12", "hub-t1"] {
            assert!(!is_short_task_id(not_short), "{not_short}");
        }
    }

    #[test]
    fn practice_proposal_gating_uses_feature_not_schema_bump() {
        assert_eq!(TASK_SCHEMA_VERSION, 3);
        let v3_without_feature = TaskStoreInfo {
            store_host: "hub".into(),
            schema_version: 3,
            features: Vec::new(),
            ..Default::default()
        };
        let list_proposals = TaskAction::PracticeProposalList {
            include_closed: false,
            limit_closed: 0,
        };
        let err = check_store_info_for_action(&v3_without_feature, Some("hub"), &list_proposals)
            .expect_err(
                "a store without the practice_proposals feature must refuse proposal actions",
            );
        let msg = format!("{err:#}");
        assert!(msg.contains(TASK_FEATURE_PRACTICE_PROPOSALS), "{msg}");

        // Task actions work on the same store.
        let task_action = TaskAction::ConfigRmSource {
            source: "demo".into(),
        };
        check_store_info_for_action(&v3_without_feature, Some("hub"), &task_action)
            .expect("a task action must succeed on a v3 store");

        // Once the store advertises the feature, proposal actions pass.
        let with_feat = TaskStoreInfo {
            features: vec![TASK_FEATURE_PRACTICE_PROPOSALS.to_string()],
            ..v3_without_feature.clone()
        };
        check_store_info_for_action(&with_feat, Some("hub"), &list_proposals)
            .expect("a store advertising practice_proposals must allow proposal actions");

        // A pre-v3 store refuses every action but Info, with the one refusal text.
        let v2 = TaskStoreInfo {
            schema_version: 2,
            ..with_feat
        };
        let err = check_store_info_for_action(&v2, Some("hub"), &task_action).unwrap_err();
        assert_eq!(format!("{err:#}"), agent_bus::pre_v3_store_refusal("hub"));
        check_store_info_for_action(&v2, Some("hub"), &TaskAction::Info)
            .expect("Info is answered by any store");
    }
}
