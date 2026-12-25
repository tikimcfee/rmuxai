//! Go `internal/service/rpc.go`: the bus's RPC ops, served through an
//! AgentService.

use std::io::Read as _;
use std::sync::Arc;

use anyhow::Context as _;
use anyhow::{Result, anyhow, bail};

use agent_backend::PermissionResponse;
use agent_base::gostd::{filepath, strconv};
use agent_bus::{
    CaptureRequest, CaptureResponse, CleanupRequest, CleanupResponse, Context,
    DEFAULT_READ_FILE_BYTES, DeliverResponse, DoctorReport, DoctorRequest, DpNudgeRequest,
    FileWatch, FleetHost, FleetRequest, Handler, KeysRequest, KeysResponse, LogsRequest,
    LogsResponse, MAX_READ_FILE_BYTES, MAX_READ_FILE_PATH_BYTES, MAX_STATE_REPLY, OP_CLEANUP,
    OP_DOCTOR, OP_DP_NUDGE, OP_FLEET, OP_LOGS, OP_PRACTICE, OP_RESTART, OP_RESUME, OP_REVIVE,
    OP_TRANSCRIPT, PracticeApplyRequest, PracticeApplyResponse, RESPONSE_APPROVE,
    RESPONSE_APPROVE_ALWAYS, RESPONSE_DENY, RESPONSE_TEXT, ReadFileRequest, ReadFileResponse,
    RespondRequest, RespondResponse, RestartRequest, RestartResponse, ResumeRequest,
    ResumeResponse, ReviveRequest, ReviveResponse, STAGE_CLOSE, STAGE_LIST, STAGE_STAGE,
    SendRequest, SendResponse, SpawnRequest, SpawnResponse, SpawnTaskStatus, StageRequest,
    StageResponse, StagedInfo, StagedTerminalInfo, StateEntryInfo, StateRequest, StateResponse,
    StatusRequest, StatusResponse, TaskArtifactKind, TaskReply, TaskRequest, TranscriptRequest,
    TranscriptResponse, parse_agent_ref, validate_task_id,
};
use agent_store::Agent;

use super::agent_service::{AGENT_STATUS_UNKNOWN, AgentService, SpawnOptions, check_cwd};
use super::errors::remote_err;
use super::events::bus_time;
use super::held::{ErrNothingHeld, SendOptions};
use super::status::PermissionOptions;
use super::user_home_dir;

/// Expands `"~"` or `"~/..."` against this host's home directory. Refuses
/// `"~user..."` (never expanded across users); passes other paths through
/// unchanged so [`check_cwd`] can validate them.
pub fn expand_tilde_cwd(cwd: &str) -> Result<String> {
    if cwd == "~" {
        return user_home_dir()
            .map_err(|e| anyhow!("cannot expand \"~\" in cwd: no home directory found: {e:#}"));
    }
    if let Some(rest) = cwd.strip_prefix("~/") {
        let home = user_home_dir().map_err(|e| {
            anyhow!("cannot expand \"~/...\" in cwd: no home directory found: {e:#}")
        })?;
        if rest.is_empty() {
            return Ok(home);
        }
        return Ok(filepath::join(&[home.as_str(), rest]));
    }
    if cwd.starts_with('~') {
        bail!(
            "invalid cwd {}: \"~user\" paths are not supported; use \"~\", \"~/...\", or an absolute path",
            strconv::quote(cwd)
        );
    }
    Ok(cwd.to_string())
}

/// Reads a bounded regular file on this host for `OP_READ_FILE`.
pub fn read_regular_file(req: ReadFileRequest) -> Result<ReadFileResponse> {
    read_regular_file_ctx(&Context::background(), req)
}

/// Reads a bounded regular file on this host for `OP_READ_FILE`, honoring
/// cancellation on `ctx`.
///
/// Pre-stats the target path before opening (avoiding FIFO/device open side
/// effects), then opens with `O_NONBLOCK | O_NOCTTY` on Unix and re-verifies
/// `fstat` on the opened descriptor (zero TOCTOU). Files larger than the
/// effective byte cap return a structured `too_large: true` response with disk
/// `size` and `ceiling_bytes` (`MAX_READ_FILE_BYTES`) without allocating past
/// the cap.
pub fn read_regular_file_ctx(ctx: &Context, req: ReadFileRequest) -> Result<ReadFileResponse> {
    if let Some(err) = ctx.err() {
        return Err(err.into());
    }
    if req.path.is_empty() {
        bail!("read_file: path is empty");
    }
    if req.path.len() > MAX_READ_FILE_PATH_BYTES {
        bail!("read_file: path exceeds {} bytes", MAX_READ_FILE_PATH_BYTES);
    }
    if req.path.as_bytes().contains(&0) {
        bail!("read_file: path contains a NUL byte");
    }
    let resolved = if let Some(rest) = req.path.strip_prefix("~/") {
        let home = user_home_dir().map_err(|e| {
            anyhow!("read_file: cannot expand \"~/...\": no home directory found: {e:#}")
        })?;
        std::path::PathBuf::from(home)
            .join(rest)
            .to_string_lossy()
            .into_owned()
    } else if req.path.starts_with('/') {
        req.path
    } else {
        bail!(
            "read_file: path {} must be an absolute path or start with \"~/\"",
            strconv::quote(&req.path)
        );
    };
    if !std::path::Path::new(&resolved).is_absolute() {
        bail!(
            "read_file: resolved path {} is not absolute",
            strconv::quote(&resolved)
        );
    }
    let effective_max = if req.max_bytes == 0 {
        DEFAULT_READ_FILE_BYTES
    } else {
        req.max_bytes.min(MAX_READ_FILE_BYTES)
    };

    // Pre-stat before open so FIFOs with waiting writers or device nodes never
    // experience open() side effects; post-open fstat below still closes TOCTOU.
    let pre = std::fs::metadata(&resolved)
        .with_context(|| format!("read_file: stat {}", strconv::quote(&resolved)))?;
    if !pre.is_file() {
        bail!(
            "read_file: {} is not a regular file",
            strconv::quote(&resolved)
        );
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let mut file = opts
        .open(&resolved)
        .with_context(|| format!("read_file: open {}", strconv::quote(&resolved)))?;
    let meta = file
        .metadata()
        .with_context(|| format!("read_file: stat {}", strconv::quote(&resolved)))?;
    if !meta.is_file() {
        bail!(
            "read_file: {} is not a regular file",
            strconv::quote(&resolved)
        );
    }
    let reported_size = meta.len();
    if reported_size > effective_max {
        return Ok(ReadFileResponse {
            path: resolved,
            size: reported_size,
            max_bytes: effective_max,
            ceiling_bytes: MAX_READ_FILE_BYTES,
            too_large: true,
            content_base64: String::new(),
        });
    }

    // Read in bounded 64 KiB chunks into an exact-capped Vec so `buf` never
    // doubles past `effective_max`, probing any overflow byte into a small
    // stack buffer while checking `ctx` cancellation between chunks.
    const CHUNK: usize = 64 * 1024;
    let max_usize = effective_max as usize;
    let mut buf = Vec::with_capacity((reported_size.min(effective_max)) as usize);
    let mut scratch = [0u8; CHUNK];
    loop {
        if let Some(err) = ctx.err() {
            return Err(err.into());
        }
        let rem = max_usize - buf.len();
        let to_read = if rem == 0 { 1 } else { rem.min(CHUNK) };
        let n = match file.read(&mut scratch[..to_read]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(anyhow::Error::new(e)
                    .context(format!("read_file: read {}", strconv::quote(&resolved))));
            }
        };
        if rem == 0 {
            // File grew past `effective_max` (or is a 0-st_size pseudo-file > cap).
            let cur_size = file
                .metadata()
                .map(|m| m.len())
                .unwrap_or(reported_size)
                .max(effective_max + n as u64);
            return Ok(ReadFileResponse {
                path: resolved,
                size: cur_size,
                max_bytes: effective_max,
                ceiling_bytes: MAX_READ_FILE_BYTES,
                too_large: true,
                content_base64: String::new(),
            });
        }
        buf.extend_from_slice(&scratch[..n]);
    }
    if let Some(err) = ctx.err() {
        return Err(err.into());
    }
    Ok(ReadFileResponse {
        path: resolved,
        size: buf.len() as u64,
        max_bytes: effective_max,
        ceiling_bytes: MAX_READ_FILE_BYTES,
        too_large: false,
        content_base64: ReadFileResponse::encode_content(&buf),
    })
}

/// The logs op's logic, which lives in the CLI.
pub type LogsFn = Box<dyn Fn(&Context, LogsRequest) -> Result<LogsResponse> + Send + Sync>;
/// The bounded transcript RPC's logic, which lives in the CLI.
pub type TranscriptFn =
    Box<dyn Fn(&Context, TranscriptRequest) -> Result<TranscriptResponse> + Send + Sync>;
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
/// Pre-call cacheability and file-watch probe for `OP_MANAGE`.
pub type ManageCachePreFn =
    Box<dyn Fn(&agent_wire::ManageRequest) -> Option<Vec<FileWatch>> + Send + Sync>;
/// The roster op's logic, which lives in the CLI (over `agent-roster`).
pub type RosterFn = Box<
    dyn Fn(&Context, agent_roster::RosterRequest) -> Result<agent_roster::HostRoster> + Send + Sync,
>;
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
/// Handles inbound `OP_DP_NUDGE` RPCs on an outbound-only leaf.
pub type DpNudgeFn = Box<dyn Fn(&Context, DpNudgeRequest) -> Result<()> + Send + Sync>;
/// Handles inbound `OP_DOCTOR` read-only host health audits.
pub type DoctorFn = Box<dyn Fn(&Context, DoctorRequest) -> Result<DoctorReport> + Send + Sync>;
/// Handles explicit remote `OP_PRACTICE` `Apply` materialization requests.
pub type PracticeApplyFn =
    Box<dyn Fn(&Context, PracticeApplyRequest) -> Result<PracticeApplyResponse> + Send + Sync>;

/// RPCExtras serves the ops whose logic lives outside `agent-service`: what
/// `agent logs` prints, `agent resume`, and `agent fleet`.
/// The bus's own process supplies them; a `None` entry refuses its op.
#[derive(Default)]
pub struct RpcExtras {
    pub logs: Option<LogsFn>,
    pub transcript: Option<TranscriptFn>,
    pub resume: Option<ResumeFn>,
    pub cleanup: Option<CleanupFn>,
    pub revive: Option<ReviveFn>,
    pub restart: Option<RestartFn>,
    pub fleet: Option<FleetFn>,
    pub manage: Option<ManageFn>,
    pub manage_cache_pre: Option<ManageCachePreFn>,
    pub roster: Option<RosterFn>,
    pub index: Option<IndexFn>,
    pub spawn_brief: Option<SpawnBriefFn>,
    pub spawn_register: Option<SpawnRegisterFn>,
    pub dp_nudge: Option<DpNudgeFn>,
    pub doctor: Option<DoctorFn>,
    pub practice_apply: Option<PracticeApplyFn>,
}

/// rpcHandler serves bus RPC ops through an AgentService.
pub struct RpcHandler {
    s: Arc<AgentService>,
    x: RpcExtras,
}

/// The host `ctx`'s caller is verified as, when called over the bus.
fn caller_host(ctx: &Context) -> Option<String> {
    ctx.caller().map(|c| c.host.clone())
}

/// NewRPCHandler returns an agent_bus::Handler that runs each op on s, the
/// same way the CLI does for a local agent. It serves no logs or resume:
/// new_rpc_handler_with does.
pub fn new_rpc_handler(s: Arc<AgentService>) -> RpcHandler {
    new_rpc_handler_with(s, RpcExtras::default())
}

/// NewRPCHandlerWith is new_rpc_handler, serving logs, resume, and fleet through x.
pub fn new_rpc_handler_with(s: Arc<AgentService>, x: RpcExtras) -> RpcHandler {
    RpcHandler { s, x }
}

impl Handler for RpcHandler {
    fn logs(&self, ctx: &Context, req: LogsRequest) -> Result<LogsResponse> {
        let Some(logs) = &self.x.logs else {
            bail!("this host's bus doesn't serve {OP_LOGS}");
        };
        logs(ctx, req).map_err(remote_err)
    }

    fn transcript(&self, ctx: &Context, req: TranscriptRequest) -> Result<TranscriptResponse> {
        let Some(transcript) = &self.x.transcript else {
            bail!("this host's bus doesn't serve {OP_TRANSCRIPT}");
        };
        transcript(ctx, req).map_err(remote_err)
    }

    fn read_file(&self, ctx: &Context, req: ReadFileRequest) -> Result<ReadFileResponse> {
        read_regular_file_ctx(ctx, req).map_err(remote_err)
    }

    fn dp_nudge(&self, ctx: &Context, req: DpNudgeRequest) -> Result<()> {
        let Some(dp_nudge) = &self.x.dp_nudge else {
            bail!("this host's bus doesn't serve {OP_DP_NUDGE}");
        };
        dp_nudge(ctx, req).map_err(remote_err)
    }

    fn doctor(&self, ctx: &Context, req: DoctorRequest) -> Result<DoctorReport> {
        let Some(doctor) = &self.x.doctor else {
            bail!("this host's bus doesn't serve {OP_DOCTOR}");
        };
        doctor(ctx, req).map_err(remote_err)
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

    fn manage_cache_pre(&self, raw: &[u8]) -> Option<Vec<FileWatch>> {
        let f = self.x.manage_cache_pre.as_ref()?;
        let req: agent_wire::ManageRequest = if raw.is_empty() {
            Default::default()
        } else {
            serde_json::from_slice(raw).ok()?
        };
        f(&req)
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

    fn capture(&self, _ctx: &Context, req: CaptureRequest) -> Result<CaptureResponse> {
        if req.grid {
            let g = self
                .s
                .capture_grid(&req.agent, req.lines as i32)
                .map_err(remote_err)?;
            return Ok(CaptureResponse {
                output: String::new(),
                grid: Some(serde_json::value::to_raw_value(&g)?),
            });
        }
        let out = self
            .s
            .capture(&req.agent, req.lines as i32, false)
            .map_err(remote_err)?;
        Ok(CaptureResponse {
            output: out,
            grid: None,
        })
    }

    fn send(&self, ctx: &Context, req: SendRequest) -> Result<SendResponse> {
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
        // names it), else as the tag or sender says for local calls.
        let origin = match ctx.caller() {
            Some(caller) => caller.host.clone(),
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
        Ok(SendResponse {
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
        })
    }

    fn respond(&self, _ctx: &Context, req: RespondRequest) -> Result<RespondResponse> {
        let opts = PermissionOptions {
            force: req.force,
            expect_tool: req.expect_tool,
            expect_prompt: req.expect_prompt,
        };
        let backend = self
            .s
            .agent(&req.agent)
            .map(|a| a.backend)
            .unwrap_or_default();
        if req.response == RESPONSE_TEXT {
            let info = self
                .s
                .respond_text(&req.agent, &req.text, opts)
                .map_err(remote_err)?;
            return Ok(RespondResponse {
                as_text: true,
                tool: info.tool,
                detail: info.detail,
                backend,
                is_trust_or_dialog: false,
            });
        }
        let resp = parse_permission_response(&req.response)?;
        let (info, as_text) = self
            .s
            .respond_keyword_or_text(&req.agent, resp, &req.text, opts)
            .map_err(remote_err)?;
        let is_trust_or_dialog = info.is_trust_prompt() || info.is_dialog();
        Ok(RespondResponse {
            as_text,
            tool: info.tool,
            detail: info.detail,
            backend,
            is_trust_or_dialog,
        })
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

    fn tasks(&self, ctx: &Context, req: TaskRequest) -> Result<TaskReply> {
        let caller = super::tasks::TaskCaller::from_bus(ctx.caller(), &req);
        tasks_rpc_result(self.s.tasks(&caller, req))
    }

    fn practice(
        &self,
        ctx: &Context,
        req: agent_bus::PracticeRequest,
    ) -> Result<agent_bus::PracticeReply> {
        let dir = self.s.data_dir();
        if dir.is_empty() {
            anyhow::bail!("this host has no practice data directory");
        }
        // Every host with `practice` in --remote-ops answers `status` and
        // explicit `apply`; only a store host (a configured source) hands out
        // its snapshot (`meta`, `bundle`), so a leaf never re-serves the copy
        // it synced.
        if !matches!(
            req.action,
            agent_bus::PracticeAction::Status | agent_bus::PracticeAction::Apply(_)
        ) {
            let source = agent_practice::snapshot::load_host_config(&dir)
                .context(
                    "this host's practice/config.json is unreadable, so it serves no snapshot",
                )?
                .source;
            if source.trim().is_empty() {
                anyhow::bail!(
                    "this host has no practice store source configured: it answers practice status and apply only; pull snapshots from the store host"
                );
            }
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
            agent_bus::PracticeAction::Status => {
                Ok(agent_bus::PracticeReply::Status(self.s.practice_status()?))
            }
            agent_bus::PracticeAction::Apply(apply_req) => {
                if apply_req.force {
                    bail!(
                        "remote practice apply refuses --force: run `agent practice apply --force` locally on this host"
                    );
                }
                let Some(apply_fn) = &self.x.practice_apply else {
                    bail!("this host's bus doesn't serve {OP_PRACTICE} apply");
                };
                let resp = apply_fn(ctx, apply_req).map_err(remote_err)?;
                Ok(agent_bus::PracticeReply::Apply(resp))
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
            cwd = self.s.user_home_dir_or_override().map_err(|e| {
                anyhow!("no working directory given, and no home directory to start in: {e:#}")
            })?;
        } else {
            cwd = expand_tilde_cwd(&cwd)?;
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
                "cannot specify both initial task content and positional [task-file] {}",
                strconv::quote(&req.task_file)
            );
        }
        if req.backend == "shell" && (!req.task_content.is_empty() || !req.task_file.is_empty()) {
            bail!(
                "backend \"shell\" does not take an initial task or [task-file]; use agent send or agent keys after spawning"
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
        let live_cfg = self.s.live_config();
        let resolved_model = super::model::resolve_spawn_model_and_effort(
            self.s.backends(),
            &live_cfg,
            &req.backend,
            &req.model,
            &req.effort,
            req.model.is_empty(),
            req.effort.is_empty(),
        );
        let agent = self.s.spawn(
            ctx,
            SpawnOptions {
                name: req.agent.clone(),
                backend: req.backend.clone(),
                task_file: task_file.clone(),
                task_content: req.task_content.clone(),
                spawned_by: req.spawned_by.clone(),
                cwd,
                model: resolved_model.model.clone(),
                model_from_config: resolved_model.model_source == "config",
                effort: resolved_model.effort.clone(),
                assigned_work: brief_out.markdown,
                ..Default::default()
            },
        )?;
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
            model: resolved_model.model,
            model_source: resolved_model.model_source.to_string(),
            effort: resolved_model.effort,
            effort_source: resolved_model.effort_source.to_string(),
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

    /// Serves a remote `OP_STAGE` request (`stage`, `list`, `close`), refusing
    /// `run` unless this host serves `keys` to linked hosts too (pressing Enter
    /// in its terminals is what `keys` grants), and setting
    /// `RMUXAI_STAGED_BY` strictly from the validated bus sender (`name@host`,
    /// its host the one the bus verified: `caller`), and ignoring any
    /// caller-supplied provenance. With no sender named, a verified bus caller
    /// is recorded as `person@host`.
    pub fn stage_remote(
        &self,
        req: &StageRequest,
        caller: Option<&agent_bus::Caller>,
    ) -> Result<StageResponse> {
        if req.run && !self.serves_remote_op(agent_bus::OP_KEYS) {
            bail!(
                "{} doesn't serve keys to linked hosts, so agent stage --run can't press Enter there; stage without --run, or add keys to its --remote-ops",
                self.cfg.host
            );
        }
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
            match caller {
                Some(verified) => format!("person@{}", verified.host),
                None => "remote".to_string(),
            }
        };
        self.stage_local(req, &by)
    }

    /// Runs a `stage`, `list`, or `close` request on this host, recording `by`
    /// as `RMUXAI_STAGED_BY` when creating a terminal.
    pub fn stage_local(&self, req: &StageRequest, by: &str) -> Result<StageResponse> {
        use agent_termd::stage;
        let host = self.cfg.host.clone();
        let mut resp = StageResponse {
            host: host.clone(),
            ..Default::default()
        };
        let done = match req.action.as_str() {
            STAGE_LIST => {
                resp.terminals = stage::list_staged(&req.ns)?
                    .into_iter()
                    .map(|t| StagedTerminalInfo {
                        ns: t.ns,
                        id: t.id,
                        cwd: t.cwd,
                        title: t.title,
                        created_at: t.created_at,
                        by: t.by,
                    })
                    .collect();
                Ok(())
            }
            STAGE_CLOSE => stage::close_staged(&req.ns, &req.id)?.map(|ns| {
                resp.closed = true;
                resp.staged = Some(StagedInfo {
                    ns,
                    id: req.id.clone(),
                    ..Default::default()
                });
            }),
            STAGE_STAGE => {
                let cfg = stage::StageConfig {
                    session_prefix: self.cfg.session_prefix.clone(),
                    daemon_bin: self.cfg.termd_binary.clone(),
                };
                let cwd = resolve_stage_cwd(&req.cwd)?;
                check_cwd(&cwd)?;
                let opts = stage::StageOptions {
                    ns: req.ns.clone(),
                    id: req.id.clone(),
                    text: req.text.clone(),
                    run: req.run,
                    cwd,
                    by: agent_base::util::sanitize_terminal(by),
                };
                stage::stage_command(&cfg, &opts)?.map(|out| {
                    resp.staged = Some(StagedInfo {
                        ns: out.ns,
                        id: out.id,
                        ran: out.ran,
                        cwd: out.cwd,
                        screen: out.screen,
                    });
                })
            }
            other => bail!("unknown stage action {}", strconv::quote(other)),
        };
        if let Err(refusal) = done {
            resp.reason = refusal.reason().to_string();
            resp.error = refusal.message(&host);
        }
        Ok(resp)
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
            err.to_string().contains("agent fleet --host hub"),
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
}
