//! The ops this binary's bus serves to other hosts beyond the service's own
//! (logs, resume), and the commands that ask another host for them (Go:
//! internal/cli/remote_ops.go).

use std::sync::Arc;

use agent_bus::{
    AgentRef, CleanupRequest, CleanupResponse, Context, LogsRequest, LogsResponse, RemoteError,
    ResumeRequest, ResumeResponse, ReviveRequest, ReviveResponse,
};
use agent_service::{AgentService, RpcExtras, RpcHandler};

use super::bus_restart::RestartController;
use super::manage::StreamServing;
use super::remote::{call_remote, is_no_responders};
use super::root::{Ctx, CtxShare, SharedBuf};

/// The RPC handler this binary's bus serves: the service's ops, plus logs
/// and resume, whose logic lives here in the CLI (Go: busHandler). Each
/// request gets a Ctx of its own over ctx's store, termd and service.
pub fn bus_handler(ctx: &Ctx) -> anyhow::Result<RpcHandler> {
    bus_handler_with_opts(ctx, Arc::clone(ctx.service()?), None, None, None, None)
}

/// [`bus_handler`] wired with a host-local [`RestartController`] for `OP_RESTART`.
pub fn bus_handler_with_restart(
    ctx: &Ctx,
    restart: Option<Arc<RestartController>>,
) -> anyhow::Result<RpcHandler> {
    bus_handler_with_restart_and_version(ctx, restart, None)
}

/// [`bus_handler_with_restart`] wired with this bus's monotonic
/// [`agent_bus::HostVersionState`] so `OP_FLEET` and `OP_MANAGE` stamp
/// `(bus_instance, host_ver)` captured before reading SQLite.
pub fn bus_handler_with_restart_and_version(
    ctx: &Ctx,
    restart: Option<Arc<RestartController>>,
    host_ver: Option<Arc<agent_bus::HostVersionState>>,
) -> anyhow::Result<RpcHandler> {
    bus_handler_with_restart_version_and_ns(ctx, restart, host_ver, None)
}

/// [`bus_handler_with_restart_and_version`] also wiring what this bus serves
/// over `stream.sock`, so `HostView.termd_namespaces` matches
/// [`super::bus_stream::BusServiceResolver`]'s exact gate.
pub fn bus_handler_with_restart_version_and_ns(
    ctx: &Ctx,
    restart: Option<Arc<RestartController>>,
    host_ver: Option<Arc<agent_bus::HostVersionState>>,
    serving: Option<StreamServing>,
) -> anyhow::Result<RpcHandler> {
    bus_handler_with_opts(
        ctx,
        Arc::clone(ctx.service()?),
        restart,
        host_ver,
        serving,
        None,
    )
}

/// [`bus_handler_with_restart_version_and_ns`] also wiring the inbound
/// `OP_DP_NUDGE` handler for outbound-only Data Plane leaves.
pub fn bus_handler_with_restart_version_ns_and_dp(
    ctx: &Ctx,
    restart: Option<Arc<RestartController>>,
    host_ver: Option<Arc<agent_bus::HostVersionState>>,
    serving: Option<StreamServing>,
    dp_nudge: Option<agent_service::DpNudgeFn>,
) -> anyhow::Result<RpcHandler> {
    bus_handler_with_opts(
        ctx,
        Arc::clone(ctx.service()?),
        restart,
        host_ver,
        serving,
        dp_nudge,
    )
}

/// bus_handler serving svc's ops (tests: a service with a config of its
/// own); logs and resume still run on ctx's.
pub fn bus_handler_with(ctx: &Ctx, svc: Arc<AgentService>) -> anyhow::Result<RpcHandler> {
    bus_handler_with_opts(ctx, svc, None, None, None, None)
}

fn bus_handler_with_opts(
    ctx: &Ctx,
    svc: Arc<AgentService>,
    restart_ctrl: Option<Arc<RestartController>>,
    host_ver: Option<Arc<agent_bus::HostVersionState>>,
    serving: Option<StreamServing>,
    dp_nudge: Option<agent_service::DpNudgeFn>,
) -> anyhow::Result<RpcHandler> {
    let share = ctx.share()?;
    let logs_share = share.clone();
    let transcript_share = share.clone();
    let transcript_svc = Arc::clone(&svc);
    let cleanup_share = share.clone();
    let revive_share = share.clone();
    let manage_share = share.clone();
    let manage_ver = host_ver.clone();
    let roster_share = share.clone();
    let index_share = share.clone();
    let doctor_share = share.clone();
    let practice_apply_share = share.clone();
    let practice_apply_svc = Arc::clone(&svc);
    let spawn_brief_share = share.clone();
    let spawn_brief_svc = Arc::clone(&svc);
    let spawn_reg_share = share.clone();
    let spawn_reg_svc = Arc::clone(&svc);
    let fleet = agent_fleet::fleet::rpc_handler_with_version(
        Arc::clone(&svc),
        Arc::clone(svc.storage()),
        svc.config().clone(),
        super::fleet::host_build(),
        host_ver,
    );
    let manage_data_dir = svc.data_dir();
    let restart_fn: Option<agent_service::RestartFn> = restart_ctrl.map(|ctrl| {
        let f: agent_service::RestartFn = Box::new(move |c, req| ctrl.handle(c, req));
        f
    });
    Ok(agent_service::new_rpc_handler_with(
        svc,
        RpcExtras {
            logs: Some(Box::new(move |c, req| serve_logs(&logs_share, c, req))),
            transcript: Some(Box::new(move |c, req| {
                let qctx = transcript_share.quiet_ctx_with_service(Arc::clone(&transcript_svc));
                super::transcript::serve_transcript(&qctx, c, req)
            })),
            resume: Some(Box::new(move |c, req| serve_resume(&share, c, req))),
            cleanup: Some(Box::new(move |c, req| {
                serve_cleanup(&cleanup_share, c, req)
            })),
            revive: Some(Box::new(move |c, req| serve_revive(&revive_share, c, req))),
            restart: restart_fn,
            fleet: Some(fleet),
            manage: Some(Box::new(move |_c, req| {
                // Capture `(bus_instance, host_ver)` BEFORE reading SQLite so the
                // stamped version is never newer than the snapshot contents.
                let stamp = manage_ver.as_ref().map(|v| v.snapshot());
                let qctx = manage_share.quiet_ctx();
                super::manage::local_host_with_version_and_ns(&qctx, &req, stamp, serving)
            })),
            manage_cache_pre: Some(Box::new(move |req| {
                super::manage::manage_cache_pre(&manage_data_dir, req)
            })),
            roster: Some(Box::new(move |_c, _req| {
                super::roster::local_roster(&roster_share.quiet_ctx())
            })),
            index: Some(Box::new(move |_c, req| {
                super::index_remote::serve_index(&index_share.quiet_ctx(), req)
            })),
            spawn_brief: Some(Box::new(move |agent_name, host, task_item| {
                let qctx = spawn_brief_share.quiet_ctx_with_service(Arc::clone(&spawn_brief_svc));
                super::task_brief::build_spawn_assigned_work(&qctx, agent_name, host, task_item)
            })),
            spawn_register: Some(Box::new(
                move |agent, host, task_item, vouched_requester| {
                    let qctx = spawn_reg_share.quiet_ctx_with_service(Arc::clone(&spawn_reg_svc));
                    let created_by = (!vouched_requester.is_empty()).then_some(vouched_requester);
                    super::task_brief::register_spawn_artifacts(
                        &qctx,
                        agent,
                        host,
                        task_item,
                        Some(&agent.name),
                        created_by,
                    )
                },
            )),
            dp_nudge,
            doctor: Some(Box::new(move |_c, req| {
                Ok(super::doctor::run_local_doctor(
                    &doctor_share.quiet_ctx(),
                    req.strict,
                ))
            })),
            practice_apply: Some(Box::new(move |_c, req| {
                let qctx =
                    practice_apply_share.quiet_ctx_with_service(Arc::clone(&practice_apply_svc));
                super::practice::apply_local(&qctx, &req)
            })),
        },
    ))
}

/// One piece of what agent logs prints: a session line (or separator), or
/// an event (Go: logsChunk, in logs.go; here, since fit_logs cuts by them).
#[derive(Debug, Clone, Default)]
pub struct LogsChunk {
    pub text: String,
    pub session: bool,
    /// The event's number in a read in parts (the `#N` its line starts
    /// with; each line of its --json stream), 0 for none.
    pub n: usize,
}

/// What a fit kept: the output, how many bytes it left out, and the chunks
/// it holds (a chunk cut to fit counts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fit {
    pub output: String,
    pub left_out: usize,
    pub kept: std::ops::Range<usize>,
}

impl Fit {
    /// The first and last event numbers the output holds, if it holds any
    /// numbered event.
    pub fn numbers(&self, chunks: &[LogsChunk]) -> Option<(usize, usize)> {
        let ns = chunks[self.kept.clone()]
            .iter()
            .map(|c| c.n)
            .filter(|&n| n > 0);
        let (lo, hi) = ns.fold((usize::MAX, 0), |(lo, hi), n| (lo.min(n), hi.max(n)));
        (hi > 0).then_some((lo, hi))
    }
}

/// Joins chunks into at most budget bytes once JSON-encoded, keeping the
/// oldest: what a read from --start pages through, so the next page starts
/// where this one stops. It leaves out whole chunks from the end; with
/// cut_text, a first chunk too big on its own keeps its start, else it is
/// left out.
pub fn fit_logs_head(chunks: &[LogsChunk], budget: i64, cut_text: bool) -> Fit {
    let sizes: Vec<i64> = chunks.iter().map(|c| json_size(&c.text) as i64).collect();
    let (mut end, mut kept) = (0, 0i64);
    while end < chunks.len() && kept + sizes[end] <= budget {
        kept += sizes[end];
        end += 1;
    }
    let mut b = join_chunks(&chunks[..end]);
    if end == 0 && cut_text && !chunks.is_empty() {
        // JSON escaping grows text at most sixfold.
        let first = &chunks[0].text;
        let mut keep = (first.len() as i64).min(budget / 6).max(0) as usize;
        while keep > 0 && !first.is_char_boundary(keep) {
            keep -= 1;
        }
        b.push_str(&first[..keep]);
        end = 1;
    }
    let left_out = raw_size(chunks).saturating_sub(b.len());
    Fit {
        output: b,
        left_out,
        kept: 0..end,
    }
}

/// Answers another host's agent logs name@host (Go: serveLogs; its body is
/// logs.rs's serve_logs, beside build_logs).
fn serve_logs(share: &CtxShare, c: &Context, req: LogsRequest) -> anyhow::Result<LogsResponse> {
    super::logs::serve_logs(&share.quiet_ctx(), c, req)
}

/// Joins chunks into at most budget bytes once JSON-encoded, keeping the
/// newest: it leaves out whole chunks from the start, and puts back the
/// session line or separator the first one kept belongs to. With cut_text, a
/// single chunk too big on its own (an event printed --full) keeps its end;
/// otherwise it is left out, since half a JSON line is no line. It returns
/// the output and how many bytes were left out (Go: fitLogs).
pub fn fit_logs(chunks: &[LogsChunk], budget: i64, cut_text: bool) -> (String, usize) {
    let f = fit_logs_tail(chunks, budget, cut_text);
    (f.output, f.left_out)
}

/// fit_logs, saying which chunks it kept.
pub fn fit_logs_tail(chunks: &[LogsChunk], budget: i64, cut_text: bool) -> Fit {
    let sizes: Vec<i64> = chunks.iter().map(|c| json_size(&c.text) as i64).collect();
    let total: i64 = sizes.iter().sum();
    if total <= budget {
        return Fit {
            output: join_chunks(chunks),
            left_out: 0,
            kept: 0..chunks.len(),
        };
    }
    // The session chunk chunks[first] belongs to, if it isn't one itself
    // and was left out; None for none.
    let header = |first: usize| -> Option<usize> {
        if first >= chunks.len() || chunks[first].session {
            return None;
        }
        (0..first).rev().find(|&i| chunks[i].session)
    };
    let (mut first, mut kept) = (chunks.len(), 0i64);
    while first > 0 && kept + sizes[first - 1] <= budget {
        first -= 1;
        kept += sizes[first];
    }
    while first < chunks.len() {
        match header(first) {
            Some(h) if kept + sizes[h] > budget => {
                kept -= sizes[first];
                first += 1;
            }
            _ => break,
        }
    }

    let mut b = String::new();
    if let Some(h) = header(first) {
        b.push_str(&chunks[h].text);
    }
    let mut kept_from = first;
    if first == chunks.len() && cut_text && !chunks.is_empty() {
        kept_from = chunks.len() - 1;
        // The newest chunk alone is too big: keep its end. JSON escaping
        // grows text at most sixfold.
        let last = &chunks[chunks.len() - 1].text;
        let keep = (last.len() as i64).min(budget / 6).max(0) as usize;
        let mut start = last.len() - keep;
        while start < last.len() && !last.is_char_boundary(start) {
            start += 1;
        }
        b.push_str(&last[start..]);
    }
    b.push_str(&join_chunks(&chunks[first..]));
    let left_out = raw_size(chunks).saturating_sub(b.len());
    Fit {
        output: b,
        left_out,
        kept: kept_from..chunks.len(),
    }
}

fn join_chunks(chunks: &[LogsChunk]) -> String {
    chunks.iter().map(|c| c.text.as_str()).collect()
}

fn raw_size(chunks: &[LogsChunk]) -> usize {
    chunks.iter().map(|c| c.text.len()).sum()
}

/// How many bytes s takes in a JSON string, quotes left out (Go: jsonSize,
/// with encoding/json's escaping of <, > and &).
pub fn json_size(s: &str) -> usize {
    agent_store::gojson::marshal(s).map_or(2, |b| b.len()) - 2
}

/// Prints what agent logs prints on r.host for r.name (Go: runRemoteLogs,
/// with logsOptions as the request's fields). With `must_scrub` (--scrub, or
/// a dream's agent), it refuses a reply its host didn't redact (an older agent).
pub fn run_remote_logs(
    ctx: &Ctx,
    r: &AgentRef,
    req: LogsRequest,
    must_scrub: bool,
) -> anyhow::Result<()> {
    let asked = LogsAsked::of(&req);
    let res = call_remote(ctx, &r.host, |c| c.logs(&Context::background(), r, req));
    let resp = match res {
        Ok(resp) => resp,
        Err(e) => {
            if is_no_responders(&e) {
                ctx.hint(format!(
                    "{} serves logs only if its bus allows them (agent bus status there shows what it allows; agent logs --screen {} shows its screen)",
                    r.host, r
                ));
            }
            return Err(e);
        }
    };
    if must_scrub && !resp.scrubbed {
        anyhow::bail!(
            "{}'s agent sent unredacted logs while --scrub was required",
            r.host
        );
    }
    if resp.truncated > 0 {
        ctx.notice(cut_notice(r, &asked, &resp));
    }
    if !resp.hint.is_empty() {
        ctx.hint(&resp.hint);
    }
    ctx.write_out(&resp.output)
}

/// Which of logs' parts flags a request over the bus asked for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogsAsked {
    /// --start: a page, cut from its end to fit.
    pub start: bool,
}

impl LogsAsked {
    pub fn of(req: &LogsRequest) -> Self {
        LogsAsked {
            start: req.start > 0,
        }
    }
}

/// What a cut reply's notice says: which end was left out, and which
/// events (`#N`) the output holds when the host says.
pub fn cut_notice(r: &AgentRef, asked: &LogsAsked, resp: &LogsResponse) -> String {
    let end = if asked.start {
        "the newest"
    } else {
        "the oldest"
    };
    let holds = if resp.first > 0 && resp.last > 0 {
        format!("; it holds #{}-#{}", resp.first, resp.last)
    } else {
        String::new()
    };
    format!(
        "{}'s logs from {} were cut to fit a bus message: {end} {} left out{holds} (--lines asks for fewer).",
        r,
        r.host,
        byte_size(resp.truncated)
    )
}

/// Go: byteSize (export.go).
fn byte_size(n: i64) -> String {
    if n >= 1 << 20 {
        format!("{:.1} MB", n as f64 / (1 << 20) as f64)
    } else if n >= 1 << 10 {
        format!("{:.1} KB", n as f64 / (1 << 10) as f64)
    } else {
        format!("{n} B")
    }
}

/// Answers another host's agent resume name@host: this host's own resume,
/// with its own refusals (Go: serveResume).
fn serve_resume(
    share: &CtxShare,
    c: &Context,
    req: ResumeRequest,
) -> anyhow::Result<ResumeResponse> {
    super::resume::resume_agent(&share.quiet_ctx(), c, &req.agent, false, false)
}

/// Answers another host's `OP_REVIVE` request.
fn serve_revive(
    share: &CtxShare,
    c: &Context,
    req: ReviveRequest,
) -> anyhow::Result<ReviveResponse> {
    let handoff = (!req.handoff.trim().is_empty()).then_some(req.handoff.trim());
    super::revive::revive_agent_local(
        &share.quiet_ctx(),
        c,
        &req.agent,
        handoff,
        req.no_brief,
        false,
        false,
        req.revived_by.trim(),
        false,
    )
}

/// Answers another host's agent cleanup name@host: this host's own cleanup
/// of that name, with its own refusals, and the lines it printed.
fn serve_cleanup(
    share: &CtxShare,
    c: &Context,
    req: CleanupRequest,
) -> anyhow::Result<CleanupResponse> {
    let out = SharedBuf::default();
    let ctx = share.ctx(out.writer(), Box::new(std::io::sink()));
    let caller = c.caller().map(|caller| caller.host.as_str());
    let cleaned = super::cleanup::serve_cleanup(&ctx, &req.agent, &req.cleaned_by, caller)?;
    Ok(CleanupResponse {
        output: out.contents(),
        cleaned,
    })
}

/// Cleans up r.name on r.host through the agent bus, printing that host's
/// lines (or a failed line of its own); reports whether it went through.
pub fn run_remote_cleanup(ctx: &Ctx, r: &AgentRef) -> anyhow::Result<bool> {
    let mut req = CleanupRequest::default();
    let me = ctx.caller_agent();
    if !me.is_empty() {
        req.cleaned_by = AgentRef {
            name: me,
            host: ctx.cfg().host.clone(),
        }
        .to_string();
    }
    match call_remote(ctx, &r.host, |c| c.cleanup(&Context::background(), r, req)) {
        Ok(resp) => {
            ctx.write_out(&format!("{}:\n", r.host))?;
            for line in resp.output.lines() {
                ctx.write_out(&format!("  {line}\n"))?;
            }
            Ok(resp.cleaned)
        }
        Err(e) => {
            if is_no_responders(&e) {
                ctx.hint(format!(
                    "{} serves cleanup to other hosts unless its bus's --remote-ops leaves cleanup out (agent bus status there shows what it allows)",
                    r.host
                ));
            }
            let e = format!("{e:#}");
            ctx.write_out(&format!(
                "failed {}: {}\n",
                agent_base::gostd::strconv::quote(&r.to_string()),
                e.lines().next().unwrap_or_default()
            ))?;
            Ok(false)
        }
    }
}

/// Resumes r.name on r.host through the agent bus (Go: runRemoteResume).
pub fn run_remote_resume(
    ctx: &Ctx,
    r: &AgentRef,
    skip_permissions: bool,
    trust_workspace: bool,
    attach: bool,
) -> anyhow::Result<()> {
    for (set, flag) in [
        (skip_permissions, "--skip-permissions"),
        (trust_workspace, "--trust-workspace"),
    ] {
        if set {
            anyhow::bail!(
                "{flag} works only for an agent on this host: to resume {} with it, run agent resume on {}",
                r.name,
                r.host
            );
        }
    }
    let mut req = ResumeRequest::default();
    let me = ctx.caller_agent();
    if !me.is_empty() {
        req.resumed_by = AgentRef {
            name: me,
            host: ctx.cfg().host.clone(),
        }
        .to_string();
    }
    let res = call_remote(ctx, &r.host, |c| c.resume(&Context::background(), r, req));
    let resp = match res {
        Ok(resp) => resp,
        Err(e) if e.chain().any(|c| c.downcast_ref::<RemoteError>().is_some()) => {
            return Err(e.context(format!("{} couldn't resume {}", r.host, r.name)));
        }
        Err(e) => {
            if is_no_responders(&e) {
                ctx.hint(format!(
                    "{} serves resume to other hosts unless its bus's --remote-ops leaves resume out (agent bus status there shows what it allows)",
                    r.host
                ));
            }
            return Err(e);
        }
    };
    super::resume::print_resumed(ctx, &r.to_string(), &resp)?;
    if attach {
        let ns = if !resp.namespace.is_empty() {
            resp.namespace
        } else {
            agent_termd::DEFAULT_NAMESPACE.to_string()
        };
        return super::attach_stream::attach_remote_session(
            ctx,
            &r.to_string(),
            &r.host,
            &ns,
            &resp.session,
            agent_termd::AttachMode::Durable,
        );
    }
    Ok(())
}

/// Recursively finds an agent by name in a `FleetHost` tree.
pub(crate) fn find_fleet_agent<'a>(
    agents: &'a [agent_bus::FleetAgent],
    name: &str,
) -> Option<&'a agent_bus::FleetAgent> {
    for a in agents {
        if a.name == name {
            return Some(a);
        }
        if let Some(found) = find_fleet_agent(&a.children, name) {
            return Some(found);
        }
    }
    None
}

/// Recursively counts agents in a `FleetHost` tree.
pub(crate) fn count_fleet_agents(agents: &[agent_bus::FleetAgent]) -> usize {
    agents
        .iter()
        .map(|a| 1 + count_fleet_agents(&a.children))
        .sum()
}
