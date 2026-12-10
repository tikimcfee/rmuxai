//! Shared routing, caller identity, decision proof validation, and text
//! sanitization for `agent task` and `agent decide` (`docs/TASKS.md` sections 3–5).

use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use agent_bus::{
    AnswerProof, Conn, Context, Decision, DecisionListRequest, OP_TASKS, RpcClient,
    TASK_FEATURE_PRACTICE_PROPOSALS, TASK_SCHEMA_VERSION, TaskAction, TaskArtifact,
    TaskArtifactKind, TaskArtifactsRequest, TaskItem, TaskListRequest, TaskReadyRequest, TaskReply,
    TaskRequest, TaskStoreInfo, Time as BusTime, is_no_bus, is_unanswered, validate_host,
};
use agent_service::TaskCaller;
use agent_store::HANDOVER_SENDER;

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

/// Reports whether `err` means the task store could not be reached (as opposed
/// to a domain error such as "task not found" returned by a live store).
pub(crate) fn is_store_unreachable(err: &anyhow::Error) -> bool {
    is_no_bus(err)
        || is_unanswered(err)
        || err
            .chain()
            .any(|e| e.downcast_ref::<StoreUnreachableError>().is_some())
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
    let want = format!("task {:?} not found", task_id.trim());
    err.chain()
        .any(|e| e.downcast_ref::<agent_bus::RemoteError>().is_some())
        && format!("{err:#}").contains(&want)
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
/// done, export, import, decide ask/show/answer/note/set-needs, etc.).
pub(crate) fn call_task_op(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    action: TaskAction,
    proof: Option<AnswerProof>,
) -> anyhow::Result<TaskReply> {
    // For proof-bearing calls (decide answer / set-needs), bind the caller
    // directly to the process chain / env without TTY shortcuts:
    // - Person proof always has empty caller (verified by Ctx::is_person).
    // - Relayed proof always carries the real agent name from ctx.caller_agent().
    let caller_agent = match &proof {
        Some(AnswerProof::Person | AnswerProof::UiDirect) => String::new(),
        Some(AnswerProof::Relayed { .. }) => ctx.caller_agent(),
        _ => caller_actor(ctx),
    };
    call_task_op_as(ctx, store_flag, target_id, &caller_agent, action, proof)
}

/// Reports whether `action` carries any v2 neutral field or variant that an
/// older (`schema_version < 2`) store host would silently drop or fail to parse.
fn action_needs_v2_store(action: &TaskAction) -> bool {
    match action {
        TaskAction::Create(r) => !r.source.is_empty(),
        TaskAction::Update(r) => {
            r.source.is_some()
                || r.source_ref.is_some()
                || r.land_check.is_some()
                || r.add_artifacts
                    .iter()
                    .any(|a| matches!(a.kind, TaskArtifactKind::Checkout | TaskArtifactKind::Line))
        }
        TaskAction::List(r) => !r.source.is_empty(),
        TaskAction::Ready(r) => !r.source.is_empty(),
        TaskAction::Artifacts(r) => {
            !r.source.is_empty()
                || matches!(
                    r.kind,
                    Some(TaskArtifactKind::Checkout | TaskArtifactKind::Line)
                )
        }
        TaskAction::RecordInstall(r) => !r.build_revision.is_empty(),
        TaskAction::ConfigSetSource(_)
        | TaskAction::ConfigRmSource { .. }
        | TaskAction::ConfigCheckScript { .. }
        | TaskAction::DecideRecord(_) => true,
        _ => false,
    }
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
    if action_needs_v2_store(action) && info.schema_version < TASK_SCHEMA_VERSION {
        anyhow::bail!(
            "the store host {host} runs an older agent that predates neutral names: upgrade it first"
        );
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

/// Checks that the target store host reports the schema version and any
/// additive [`TaskStoreInfo::features`] required by `action`, caching the
/// `info` reply on `ctx`.
pub(crate) fn ensure_store_schema_for_action(
    ctx: &Ctx,
    client: &RpcClient,
    bctx: &Context,
    target_host: Option<&str>,
    caller_agent: &str,
    action: &TaskAction,
) -> anyhow::Result<()> {
    let needs_v2 = action_needs_v2_store(action);
    let req_feature = action_required_feature(action);
    if !needs_v2 && req_feature.is_none() {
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

    // Explicit `--store HOST`
    if !store_arg.is_empty() {
        if store_arg.eq_ignore_ascii_case(&local_host) && local_store {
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
                && stores.iter().any(|h| !h.eq_ignore_ascii_case(&local_host))
            {
                let client = RpcClient::new(nc, timeout);
                let bctx = Context::background();
                if let Ok(remote_store) = client.resolve_task_store_for_id(&bctx, id, Some(&stores))
                    && !remote_store.eq_ignore_ascii_case(&local_host)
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

/// Shared live-bus task-store fan-out used by both
/// [`call_task_list_with_stores_live`] and [`call_decide_list_with_stores_live`]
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

/// Dispatches `task ready`, fanning out across multiple stores when `--store`
/// is omitted on a multi-store fleet.
pub(crate) fn call_task_ready(
    ctx: &Ctx,
    store_flag: &str,
    req: TaskReadyRequest,
) -> anyhow::Result<Vec<TaskItem>> {
    if !store_flag.trim().is_empty() || local_holds_task_store(ctx) {
        return match call_task_op(ctx, store_flag, None, TaskAction::Ready(req), None)? {
            TaskReply::Items(items) => Ok(items),
            other => anyhow::bail!("unexpected task ready reply: {other:?}"),
        };
    }
    let client = connect_bus_for_tasks(ctx)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = caller_actor(ctx);
    let wire = TaskRequest::new(TaskAction::Ready(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
        ensure_v2_store_for_action(ctx, &client, &bctx, Some(host), &caller_agent, &wire.action)?;
        match client.call_tasks(&bctx, Some(host), &wire)? {
            TaskReply::Items(items) => all.extend(items),
            other => anyhow::bail!("unexpected task ready reply from {host}: {other:?}"),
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
    Ok(all)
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

/// Dispatches `decide list`, fanning out across multiple stores when `--store`
/// is omitted on a multi-store fleet.
pub(crate) fn call_decide_list(
    ctx: &Ctx,
    store_flag: &str,
    req: DecisionListRequest,
) -> anyhow::Result<Vec<Decision>> {
    call_decide_list_timeout(ctx, store_flag, req, TASK_RPC_TIMEOUT)
}

/// Dispatches `decide list` with a per-call timeout bound on remote stores.
pub(crate) fn call_decide_list_timeout(
    ctx: &Ctx,
    store_flag: &str,
    req: DecisionListRequest,
    timeout: Duration,
) -> anyhow::Result<Vec<Decision>> {
    call_decide_list_with_stores_timeout(ctx, store_flag, req, timeout).map(|(_, ds)| ds)
}

/// Like [`call_decide_list_timeout`], also returning the canonical store host(s)
/// that answered.
pub(crate) fn call_decide_list_with_stores_timeout(
    ctx: &Ctx,
    store_flag: &str,
    req: DecisionListRequest,
    timeout: Duration,
) -> anyhow::Result<(Vec<String>, Vec<Decision>)> {
    call_decide_list_with_stores_live(ctx, store_flag, req, timeout, None)
}

/// Like [`call_decide_list_with_stores_timeout`], borrowing a running bus's
/// [`TaskBusContext`] when `live_bus` is `Some` (zero `bus.sock` reconnects,
/// respects caller cancellation).
pub(crate) fn call_decide_list_with_stores_live(
    ctx: &Ctx,
    store_flag: &str,
    req: DecisionListRequest,
    timeout: Duration,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<(Vec<String>, Vec<Decision>)> {
    let target_id = (!req.item_id.is_empty()).then(|| req.item_id.clone());
    if let Some(bus) = live_bus
        && store_flag.trim().is_empty()
        && target_id.is_none()
    {
        let (stores, mut all) = call_live_task_stores(
            ctx,
            bus,
            "",
            TaskAction::DecideList(req),
            timeout,
            "decide list",
            |reply| match reply {
                TaskReply::Decisions(ds) => Ok(ds),
                other => Err(format!("{other:?}")),
            },
        )?;
        if stores.len() > 1 {
            all.sort_by(|a, b| a.asked_at.cmp(&b.asked_at).then_with(|| a.id.cmp(&b.id)));
        }
        return Ok((stores, all));
    }
    if !store_flag.trim().is_empty() || target_id.is_some() || local_holds_task_store(ctx) {
        let host = if !store_flag.trim().is_empty() {
            canonical_host(ctx, store_flag.trim())
        } else {
            local_verified_host(ctx)
        };
        let ds = match call_task_op_timeout(
            ctx,
            store_flag,
            target_id.as_deref(),
            TaskAction::DecideList(req),
            None,
            timeout,
        )? {
            TaskReply::Decisions(ds) => ds,
            other => anyhow::bail!("unexpected decide list reply: {other:?}"),
        };
        return Ok((vec![host], ds));
    }
    let client = connect_bus_for_tasks_timeout(ctx, timeout)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = caller_actor(ctx);
    let wire = TaskRequest::new(TaskAction::DecideList(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
        match client.call_tasks(&bctx, Some(host), &wire)? {
            TaskReply::Decisions(ds) => all.extend(ds),
            other => anyhow::bail!("unexpected decide list reply from {host}: {other:?}"),
        }
    }
    if stores.len() > 1 {
        all.sort_by(|a, b| a.asked_at.cmp(&b.asked_at).then_with(|| a.id.cmp(&b.id)));
    }
    Ok((stores, all))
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

/// Extracts `(<host>, <body>)` from a `[from a person on <host>] <body>` tag.
fn parse_person_tag(content: &str) -> Option<(&str, &str)> {
    let rest = content.strip_prefix("[from a person on ")?;
    let (host, body) = rest.split_once("] ")?;
    validate_host(host).is_ok().then_some((host, body))
}

/// Result of validating `--relayed-from HOST:N` against this host's message log.
pub(crate) struct VerifiedRelay {
    pub proof: AnswerProof,
    /// The person's exact words from the cited message (with `[from ...]` stripped).
    pub person_body: String,
}

/// Validates `--relayed-from HOST:N` against this host's SQLite message log and
/// `decision_asked_at`, returning the `AnswerProof::Relayed` and the person's
/// own message body (with its `[from a person on X] ` prefix stripped).
///
/// Checks:
/// 1. `HOST:N` format with valid hostname and positive integer message id `N`.
/// 2. `HOST` is this host (canonical bus identity host).
/// 3. Message `N` exists in this host's `messages` table.
/// 4. Message `N` was received by `caller_agent`. A handover copy (the
///    row a long message's hook hands over, sender `"send"`) stands for the
///    message it carries (`handover_of`): checks 4-7 run on that one, and
///    the relay cites it; a copy carrying none is refused (follow_handover).
/// 5. Message `N` came from a person: no sender agent record (`sender_id` is
///    `"user"`, `"remote"`, or `""`) and content carries `[from a person on X] `.
/// 6. Message `N` was created at or after `decision_asked_at` (second precision,
///    matching `messages.created_at`).
/// 7. `from_host` is taken from the stored row (`msg.origin` when verified over
///    the bus, else `X` for local messages), never trusted from the caller.
pub(crate) fn verify_relayed_message(
    ctx: &Ctx,
    caller_agent: &str,
    relayed_from: &str,
    decision_asked_at: Option<BusTime>,
) -> anyhow::Result<VerifiedRelay> {
    let local_host = local_verified_host(ctx);
    let raw = relayed_from.trim();
    let Some((host, seq_str)) = raw.split_once(':') else {
        anyhow::bail!(
            "invalid --relayed-from {}: expected HOST:N (this host's name and message number, e.g. {}:42)",
            quote(raw),
            local_host
        );
    };
    validate_host(host)
        .map_err(|e| anyhow::anyhow!("invalid host in --relayed-from {}: {e}", quote(raw)))?;
    let mut msg_id: i64 = seq_str
        .parse::<i64>()
        .ok()
        .filter(|&n| n > 0 && seq_str.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "invalid message number in --relayed-from {}: expected positive integer after ':'",
                quote(raw)
            )
        })?;

    if !host.eq_ignore_ascii_case(&local_host) {
        anyhow::bail!(
            "--relayed-from {} names host {}, but a relay must cite a message from this host's ({}) message log",
            quote(raw),
            quote(host),
            local_host
        );
    }

    let store = ctx.store()?;
    let Some(mut msg) = store.get_message(msg_id)? else {
        anyhow::bail!(
            "--relayed-from {}: message #{msg_id} was not found in {}'s message log",
            quote(raw),
            local_host
        );
    };

    if msg.receiver_id != caller_agent {
        anyhow::bail!(
            "--relayed-from {}: message #{msg_id} was addressed to {}, not calling agent {}",
            quote(raw),
            quote(&msg.receiver_id),
            quote(caller_agent)
        );
    }

    // The copy a long message was handed over in by hook (sender "send")
    // stands for the message it carries: every check below is on that one,
    // and the relay cites it.
    let mut label = format!("message #{msg_id}");
    if msg.sender_id == HANDOVER_SENDER {
        let copy = msg;
        msg = follow_handover(store, &copy, raw, &local_host)?;
        msg_id = msg.id;
        label = format!(
            "message #{msg_id} (which handover copy #{} carried)",
            copy.id
        );
        if msg.receiver_id != caller_agent {
            anyhow::bail!(
                "--relayed-from {}: {label} was addressed to {}, not calling agent {}",
                quote(raw),
                quote(&msg.receiver_id),
                quote(caller_agent)
            );
        }
    }

    // Must not come from an agent (no sender agent record).
    let sender_is_person_marker = matches!(msg.sender_id.as_str(), "" | "user" | "remote");
    if !sender_is_person_marker
        || (!msg.sender_id.is_empty() && store.get_agent(&msg.sender_id)?.is_some())
    {
        anyhow::bail!(
            "--relayed-from {}: {label} was sent by agent {}, not a person",
            quote(raw),
            quote(&msg.sender_id)
        );
    }

    let Some((tag_host, body)) = parse_person_tag(&msg.content) else {
        if msg.content.starts_with("[from an unverified caller on ") {
            anyhow::bail!(
                "--relayed-from {}: {label} came from an unverified caller (its host couldn't tell whether an agent sent it), never a person's words: ask the person to send it again from their own terminal",
                quote(raw)
            );
        }
        anyhow::bail!(
            "--relayed-from {}: {label} does not carry a `[from a person on <host>]` tag",
            quote(raw)
        );
    };
    if body.trim().is_empty() {
        anyhow::bail!(
            "--relayed-from {}: {label} has an empty message body",
            quote(raw)
        );
    }

    // Tied to decision time (when answering an already-open decision):
    // messages.created_at has whole-second precision.
    if let Some(asked_at) = decision_asked_at
        && msg.created_at.0.timestamp() < asked_at.0.timestamp()
    {
        anyhow::bail!(
            "--relayed-from {}: {label} was created at {}, before the decision was asked at {}",
            quote(raw),
            msg.created_at.format_rfc3339(),
            asked_at.format_rfc3339_nano(),
        );
    }

    // Take `from_host` from the stored row: for bus messages, prefer the
    // bus-verified `origin` (refusing unverified legacy origins); for local
    // messages (`origin == ""`), require the tag host to match `local_host`.
    let from_host = if msg.origin.is_empty() {
        if !tag_host.eq_ignore_ascii_case(&local_host) {
            anyhow::bail!(
                "--relayed-from {}: local {label} claims person on {}, not {}",
                quote(raw),
                quote(tag_host),
                local_host
            );
        }
        local_host.clone()
    } else {
        if msg.origin.contains(agent_bus::HOST_NOT_VERIFIED) || validate_host(&msg.origin).is_err()
        {
            anyhow::bail!(
                "--relayed-from {}: {label} came from unverified origin {}",
                quote(raw),
                quote(&msg.origin)
            );
        }
        msg.origin.clone()
    };

    Ok(VerifiedRelay {
        proof: AnswerProof::Relayed {
            from_host,
            msg_ref: format!("{local_host}:{msg_id}"),
            msg_created_at: BusTime(msg.created_at.0),
        },
        person_body: body.to_string(),
    })
}

/// The message handover copy `copy` carries (its `handover_of`), for
/// `--relayed-from` citing the copy. A copy carrying no one message (held
/// messages typed together, a spawn's first message, or a copy stored before
/// copies kept the link) is refused, naming the message to cite instead when
/// one is likely.
fn follow_handover(
    store: &agent_store::Store,
    copy: &agent_store::Message,
    raw: &str,
    local_host: &str,
) -> anyhow::Result<agent_store::Message> {
    // Only a copy its hook handed over gave the agent the whole text: one
    // still awaiting its hook, or failed, gave it the first line at most.
    if copy.status != agent_store::MESSAGE_STATUS_DELIVERED {
        let next = if copy.handover_of > 0 {
            format!(
                "have the whole of message #{} before relaying it (ask for it again), then cite {local_host}:{}",
                copy.handover_of, copy.handover_of
            )
        } else {
            "ask the person to send it again".to_string()
        };
        anyhow::bail!(
            "--relayed-from {}: message #{} is the copy a long message was handed over in, but its hook never handed it over (status {}), so the agent saw only its first line: {next}",
            quote(raw),
            copy.id,
            copy.status
        );
    }
    if copy.handover_of > 0 {
        return match store.get_message(copy.handover_of)? {
            Some(m) => Ok(m),
            None => anyhow::bail!(
                "--relayed-from {}: message #{} is the copy a long message was handed over in, and the message it carried, #{}, is no longer in {local_host}'s message log",
                quote(raw),
                copy.id,
                copy.handover_of
            ),
        };
    }
    let hint = match store.guess_handover_original(copy)? {
        Some(m) => format!(
            ": the message it carried is most likely #{}, so cite {local_host}:{} if that is the person's",
            m.id, m.id
        ),
        None => ": cite the person's own message, whose number the copy's text shows (each of several held messages is headed `--- #N`), or agent logs shows".to_string(),
    };
    anyhow::bail!(
        "--relayed-from {}: message #{} is the copy a long message was handed over in, and names no one message it carried (several went together, or it was stored before copies named theirs){hint}",
        quote(raw),
        copy.id
    )
}

/// Resolves direct `Person` proof (when `--relayed-from` is NOT used).
pub(crate) fn resolve_direct_person_proof(ctx: &Ctx) -> anyhow::Result<AnswerProof> {
    let local_host = local_verified_host(ctx);
    let caller_agent = ctx.caller_agent();
    if !caller_agent.is_empty() {
        let adopted = ctx
            .store()
            .ok()
            .and_then(|s| s.get_agent(&caller_agent).ok().flatten())
            .is_some_and(|a| a.adopted);
        let hint = if adopted {
            " (this runs in an adopted agent's pane, which counts as the agent's: a person answers from another terminal)"
        } else {
            ""
        };
        anyhow::bail!(
            "agent {} cannot close a decision without --relayed-from {}:N (cite the person's message number from this host's message log, or use `agent decide note` to leave a non-closing note){hint}",
            quote(&caller_agent),
            local_host
        );
    }
    if ctx.is_person() {
        return Ok(AnswerProof::Person);
    }
    if let Some(why) = ctx.caller_unverified() {
        anyhow::bail!(
            "cannot answer as a person: couldn't tell who runs this ({}), so it may be an agent; a person answers from their own terminal, or an agent relays with --relayed-from {}:N",
            clean_line(&why),
            local_host
        );
    }
    if !getenv("AGENT_NAME").is_empty()
        || !getenv("AI_AGENT").is_empty()
        || !getenv("CLAUDECODE").is_empty()
    {
        anyhow::bail!(
            "cannot answer as a person from an AI agent environment (AGENT_NAME, AI_AGENT, or CLAUDECODE is set): a relaying agent must pass --relayed-from {}:N, or an operator must run `agent decide answer` directly in a terminal",
            local_host
        );
    }
    anyhow::bail!(
        "direct person answers require a terminal on stdin (run `agent decide answer` interactively in a terminal — pipes do not count as a person — or relay from an agent with --relayed-from {}:N)",
        local_host
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_bus::TaskStoreInfo;

    #[test]
    fn practice_proposal_gating_uses_feature_not_schema_bump() {
        assert_eq!(TASK_SCHEMA_VERSION, 2);
        let legacy_v2 = TaskStoreInfo {
            store_host: "hub".into(),
            schema_version: 2,
            features: Vec::new(),
            ..Default::default()
        };
        let list_proposals = TaskAction::PracticeProposalList {
            include_closed: false,
            limit_closed: 0,
        };
        let err = check_store_info_for_action(&legacy_v2, Some("hub"), &list_proposals)
            .expect_err("v2 store without practice_proposals feature must refuse proposal actions");
        let msg = format!("{err:#}");
        assert!(msg.contains(TASK_FEATURE_PRACTICE_PROPOSALS), "{msg}");

        // Neutral v2 task actions continue to work on the same v2 store.
        let v2_task_action = TaskAction::ConfigRmSource {
            source: "demo".into(),
        };
        check_store_info_for_action(&legacy_v2, Some("hub"), &v2_task_action)
            .expect("v2 neutral action must succeed on v2 store");

        // Once the store advertises the feature, proposal actions pass.
        let with_feat = TaskStoreInfo {
            features: vec![TASK_FEATURE_PRACTICE_PROPOSALS.to_string()],
            ..legacy_v2
        };
        check_store_info_for_action(&with_feat, Some("hub"), &list_proposals)
            .expect("v2 store advertising practice_proposals must allow proposal actions");
    }
}
