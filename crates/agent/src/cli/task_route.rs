//! Shared routing, caller identity, decision proof validation, and text
//! sanitization for `agent task` and `agent decide` (`docs/TASKS.md` sections 3–5).

use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use agent_bus::{
    AnswerProof, Context, Decision, DecisionListRequest, OP_TASKS, RpcClient, TaskAction,
    TaskArtifact, TaskArtifactsRequest, TaskItem, TaskListRequest, TaskReadyRequest, TaskReply,
    TaskRequest, is_no_bus, validate_host,
};
use agent_service::TaskCaller;

use super::bus::query_bus;
use super::bus_identity::load_bus_settings;
use super::remote::canonical_host;
use super::root::{Ctx, stdin_is_terminal};

/// RPC timeout for task store calls across the bus.
const TASK_RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Short local probe timeout when asking the running bus whether this host
/// holds the task store role.
const LOCAL_BUS_QUERY_TIMEOUT: Duration = Duration::from_secs(1);

/// Strips terminal control sequences from untrusted/remote text when rendering
/// to stdout (preserving newlines and tabs).
pub(crate) fn clean_display(s: &str) -> String {
    sanitize_terminal(s)
}

/// Reports whether this host currently holds the task store role:
/// - if the local bus is running, asks it authoritatively (`info.task_store`);
/// - if the local bus is down, falls back to saved `bus/settings.json`
///   (`effective_task_store()`), so the store host still works when its bus is down.
pub(crate) fn local_holds_task_store(ctx: &Ctx) -> bool {
    if let Ok(info) = query_bus(ctx, LOCAL_BUS_QUERY_TIMEOUT) {
        return info.task_store;
    }
    match load_bus_settings(ctx) {
        Ok(Some(saved)) => saved.effective_task_store(),
        _ => false,
    }
}

/// Connects to the local bus for `OP_TASKS`, turning `ErrNoBus` into a clear,
/// actionable error naming what to check.
fn connect_bus_for_tasks(ctx: &Ctx) -> anyhow::Result<RpcClient> {
    let local_host = &ctx.cfg().host;
    let nc = ctx.bus_connect().map_err(|e| {
        if is_no_bus(&e) {
            anyhow::anyhow!(
                "no task store reachable: host {local_host} does not hold the task store role and its bus is not running (check `agent bus status`, start the bus with `agent bus start`, or enable a store locally with `agent bus start --task-store on`)"
            )
        } else {
            e.context("connecting to agent bus for tasks")
        }
    })?;
    Ok(RpcClient::new(nc, TASK_RPC_TIMEOUT))
}

/// Calls `AgentService::tasks` directly on this host using `TaskCaller::local`.
fn call_local(
    ctx: &Ctx,
    caller_agent: &str,
    proof: Option<AnswerProof>,
    action: TaskAction,
) -> anyhow::Result<TaskReply> {
    let local_host = ctx.cfg().host.clone();
    let caller = TaskCaller::local(local_host, caller_agent, proof);
    let mut req = TaskRequest::new(action).with_from(caller_agent);
    if let Some(p) = caller.proof.clone() {
        req = req.with_proof(p);
    }
    ctx.service()?.tasks(&caller, req)
}

/// Dispatches a single-target `TaskAction` (create, show, claim, update, block,
/// done, export, import, decide ask/show/answer/note/set-needs, etc.).
///
/// - When this host holds the store role and `--store` is empty (or names this
///   host), calls `AgentService::tasks` directly so it works even with the bus
///   down. If `target_id` is given and not found locally while other stores are
///   reachable over the bus, routes to the store holding `target_id`.
/// - Otherwise discovers stores via `rmux/*/serves/tasks` and calls `OP_TASKS`
///   (resolving `target_id` across multiple stores via `info` / `where`).
pub(crate) fn call_task_op(
    ctx: &Ctx,
    store_flag: &str,
    target_id: Option<&str>,
    action: TaskAction,
    proof: Option<AnswerProof>,
) -> anyhow::Result<TaskReply> {
    let local_host = ctx.cfg().host.clone();
    let caller_agent = ctx.non_interactive_caller_agent();
    let store_arg = store_flag.trim();
    let local_store = local_holds_task_store(ctx);

    // Explicit `--store HOST`
    if !store_arg.is_empty() {
        if store_arg.eq_ignore_ascii_case(&local_host) && local_store {
            return call_local(ctx, &caller_agent, proof, action);
        }
        let client = connect_bus_for_tasks(ctx)?;
        let target = resolve_canonical_store(ctx, &client, store_arg);
        let mut req = TaskRequest::new(action).with_from(&caller_agent);
        if let Some(p) = proof {
            req = req.with_proof(p);
        }
        return client.call_tasks(&Context::background(), Some(&target), &req);
    }

    // No `--store`: prefer direct local store if this host holds the role.
    if local_store {
        if let Some(id) = target_id {
            // Check whether local store holds `id`; if not and another store is
            // reachable on the bus, route there by prefix/`where`.
            let local_has = matches!(
                call_local(
                    ctx,
                    &caller_agent,
                    None,
                    TaskAction::Where { id: id.to_string() },
                ),
                Ok(TaskReply::Where(w)) if w.found
            );
            if !local_has
                && let Ok(nc) = ctx.bus_connect()
                && let Ok(stores) = agent_bus::task_store_hosts(&nc)
                && stores.iter().any(|h| !h.eq_ignore_ascii_case(&local_host))
            {
                let client = RpcClient::new(nc, TASK_RPC_TIMEOUT);
                let bctx = Context::background();
                if let Ok(remote_store) = client.resolve_task_store_for_id(&bctx, id, Some(&stores))
                    && !remote_store.eq_ignore_ascii_case(&local_host)
                {
                    let mut req = TaskRequest::new(action).with_from(&caller_agent);
                    if let Some(p) = proof {
                        req = req.with_proof(p);
                    }
                    return client.call_tasks(&bctx, Some(&remote_store), &req);
                }
            }
        }
        return call_local(ctx, &caller_agent, proof, action);
    }

    // Leaf host (does not hold the store role): route over the bus.
    let client = connect_bus_for_tasks(ctx)?;
    let bctx = Context::background();
    let mut req = TaskRequest::new(action).with_from(&caller_agent);
    if let Some(p) = proof {
        req = req.with_proof(p);
    }
    if let Some(id) = target_id {
        let stores = client.task_store_hosts()?;
        let target = client.resolve_task_store_for_id(&bctx, id, Some(&stores))?;
        return client.call_tasks(&bctx, Some(&target), &req);
    }
    client.call_tasks(&bctx, None, &req)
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
    if !store_flag.trim().is_empty() || local_holds_task_store(ctx) {
        return match call_task_op(ctx, store_flag, None, TaskAction::List(req), None)? {
            TaskReply::Items(items) => Ok(items),
            other => anyhow::bail!("unexpected task list reply: {other:?}"),
        };
    }
    let client = connect_bus_for_tasks(ctx)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = ctx.non_interactive_caller_agent();
    let wire = TaskRequest::new(TaskAction::List(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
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
    Ok(all)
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
    let caller_agent = ctx.non_interactive_caller_agent();
    let wire = TaskRequest::new(TaskAction::Ready(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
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
    let caller_agent = ctx.non_interactive_caller_agent();
    let wire = TaskRequest::new(TaskAction::Artifacts(req)).with_from(&caller_agent);
    let bctx = Context::background();
    let mut all = Vec::new();
    for host in &stores {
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
    let target_id = (!req.item_id.is_empty()).then(|| req.item_id.clone());
    if !store_flag.trim().is_empty() || target_id.is_some() || local_holds_task_store(ctx) {
        return match call_task_op(
            ctx,
            store_flag,
            target_id.as_deref(),
            TaskAction::DecideList(req),
            None,
        )? {
            TaskReply::Decisions(ds) => Ok(ds),
            other => anyhow::bail!("unexpected decide list reply: {other:?}"),
        };
    }
    let client = connect_bus_for_tasks(ctx)?;
    let stores = discovered_stores_or_err(&client)?;
    let caller_agent = ctx.non_interactive_caller_agent();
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
    Ok(all)
}

fn discovered_stores_or_err(client: &RpcClient) -> anyhow::Result<Vec<String>> {
    let stores = client.task_store_hosts()?;
    if stores.is_empty() {
        anyhow::bail!(
            "no host currently advertises serves/{OP_TASKS}: check `agent bus status`, start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`), and ensure its bus/settings.json includes {OP_TASKS}"
        );
    }
    Ok(stores)
}

fn getenv(k: &str) -> String {
    std::env::var(k).unwrap_or_default()
}

/// Whether the current invocation qualifies as an interactive person at a
/// terminal (used for `AnswerProof::Person` on `decide answer` and lowering
/// `decide set-needs`).
pub(crate) fn is_interactive_person(ctx: &Ctx) -> bool {
    let has_tty = ctx.attach_terminal.unwrap_or_else(stdin_is_terminal);
    ctx.non_interactive_caller_agent().is_empty()
        && has_tty
        && getenv("AGENT_NAME").is_empty()
        && getenv("AI_AGENT").is_empty()
        && getenv("CLAUDECODE").is_empty()
}

/// Extracts `<host>` from a `[from a person on <host>] ...` message tag.
fn parse_person_tag_host(content: &str) -> Option<&str> {
    let rest = content.strip_prefix("[from a person on ")?;
    let (host, _) = rest.split_once("] ")?;
    validate_host(host).is_ok().then_some(host)
}

/// Validates `--relayed-from HOST:N` against this host's SQLite message log and
/// constructs `AnswerProof::Relayed { from_host, msg_ref }`.
///
/// Checks:
/// 1. `HOST:N` format with valid hostname and positive integer message id `N`.
/// 2. `HOST` is this host (where the person's message was recorded).
/// 3. Message `N` exists in this host's `messages` table.
/// 4. Message `N` was received by `caller_agent`.
/// 5. Message `N` came from a person: no sender agent record (`sender_id` is
///    `"user"`, `"remote"`, or `""`) and content carries `[from a person on X]`.
/// 6. `from_host` is taken from the stored row (`msg.origin` when verified over
///    the bus, else `X` for local messages), never trusted from the caller.
pub(crate) fn verify_relayed_message(
    ctx: &Ctx,
    caller_agent: &str,
    relayed_from: &str,
) -> anyhow::Result<AnswerProof> {
    let raw = relayed_from.trim();
    let Some((host, seq_str)) = raw.split_once(':') else {
        anyhow::bail!(
            "invalid --relayed-from {}: expected HOST:N (this host's name and message number, e.g. {}:42)",
            quote(raw),
            ctx.cfg().host
        );
    };
    validate_host(host)
        .map_err(|e| anyhow::anyhow!("invalid host in --relayed-from {}: {e}", quote(raw)))?;
    let msg_id: i64 = seq_str
        .parse::<i64>()
        .ok()
        .filter(|&n| n > 0 && seq_str.bytes().all(|b| b.is_ascii_digit()))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "invalid message number in --relayed-from {}: expected positive integer after ':'",
                quote(raw)
            )
        })?;

    let local_host = &ctx.cfg().host;
    if !host.eq_ignore_ascii_case(local_host) {
        anyhow::bail!(
            "--relayed-from {} names host {}, but a relay must cite a message from this host's ({}) message log",
            quote(raw),
            quote(host),
            local_host
        );
    }

    let store = ctx.store()?;
    let Some(msg) = store.get_message(msg_id)? else {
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

    // Must not come from an agent (no sender agent record).
    let sender_is_person_marker = matches!(msg.sender_id.as_str(), "" | "user" | "remote");
    if !sender_is_person_marker
        || (!msg.sender_id.is_empty() && store.get_agent(&msg.sender_id)?.is_some())
    {
        anyhow::bail!(
            "--relayed-from {}: message #{msg_id} was sent by agent {}, not a person",
            quote(raw),
            quote(&msg.sender_id)
        );
    }

    let Some(tag_host) = parse_person_tag_host(&msg.content) else {
        anyhow::bail!(
            "--relayed-from {}: message #{msg_id} does not carry a `[from a person on <host>]` tag",
            quote(raw)
        );
    };

    // Take `from_host` from the stored row: for bus messages, prefer the
    // bus-verified `origin` (refusing unverified legacy origins); for local
    // messages (`origin == ""`), require the tag host to match `local_host`.
    let from_host = if msg.origin.is_empty() {
        if !tag_host.eq_ignore_ascii_case(local_host) {
            anyhow::bail!(
                "--relayed-from {}: local message #{msg_id} claims person on {}, not {}",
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
                "--relayed-from {}: message #{msg_id} came from unverified origin {}",
                quote(raw),
                quote(&msg.origin)
            );
        }
        msg.origin.clone()
    };

    Ok(AnswerProof::Relayed {
        from_host,
        msg_ref: format!("{local_host}:{msg_id}"),
    })
}

/// Resolves the [`AnswerProof`] for `agent decide answer`.
pub(crate) fn resolve_answer_proof(ctx: &Ctx, relayed_from: &str) -> anyhow::Result<AnswerProof> {
    let caller_agent = ctx.non_interactive_caller_agent();
    let relayed_raw = relayed_from.trim();

    if !relayed_raw.is_empty() {
        if caller_agent.is_empty() {
            anyhow::bail!(
                "--relayed-from is only for a relaying agent; answer directly in a terminal without --relayed-from"
            );
        }
        return verify_relayed_message(ctx, &caller_agent, relayed_raw);
    }

    if !caller_agent.is_empty() {
        anyhow::bail!(
            "agent {} cannot close a decision without --relayed-from {}:N (cite the person's message number from this host's message log, or use `agent decide note` to leave a non-closing note)",
            quote(&caller_agent),
            ctx.cfg().host
        );
    }

    if is_interactive_person(ctx) {
        return Ok(AnswerProof::Person);
    }

    if !getenv("AGENT_NAME").is_empty()
        || !getenv("AI_AGENT").is_empty()
        || !getenv("CLAUDECODE").is_empty()
    {
        anyhow::bail!(
            "cannot answer as a person from an AI agent environment (AGENT_NAME, AI_AGENT, or CLAUDECODE is set): a relaying agent must pass --relayed-from {}:N, or an operator must run `agent decide answer` directly in a terminal",
            ctx.cfg().host
        );
    }

    anyhow::bail!(
        "direct person answers require a terminal on stdin (run `agent decide answer` interactively in a terminal, or relay from an agent with --relayed-from {}:N)",
        ctx.cfg().host
    )
}
