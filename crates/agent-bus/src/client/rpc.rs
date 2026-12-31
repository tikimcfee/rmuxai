//! Cross-host [`RpcClient`] and RPC reply decoding.

use std::time::Duration;

use agent_base::gostd::strconv::quote;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::contract::{
    AgentRef, CaptureRequest, CaptureResponse, CleanupRequest, CleanupResponse, DeliverResponse,
    DoctorReport, DoctorRequest, DpNudgeRequest, FleetHost, FleetRequest, KeysRequest,
    KeysResponse, LogsRequest, LogsResponse, OP_CAPTURE, OP_CLEANUP, OP_DOCTOR, OP_DP_NUDGE,
    OP_FLEET, OP_INDEX, OP_KEYS, OP_LOGS, OP_MANAGE, OP_READ_FILE, OP_RESPOND, OP_RESTART,
    OP_RESUME, OP_REVIVE, OP_ROSTER, OP_SEND, OP_SPAWN, OP_STAGE, OP_STATE, OP_STATUS, OP_STREAM,
    OP_TRANSCRIPT, RESPONSE_DELIVER, RPCResponse, ReadFileRequest, ReadFileResponse,
    RespondRequest, RespondResponse, RestartRequest, RestartResponse, ResumeRequest,
    ResumeResponse, ReviveRequest, ReviveResponse, STAGE_STAGE, SendRequest, SendResponse,
    SpawnRequest, SpawnResponse, StageRequest, StageResponse, StateRequest, StateResponse,
    StatusRequest, StatusResponse, TranscriptRequest, TranscriptResponse, validate_host,
};
use crate::runtime::Context;

use super::conn::Conn;
use super::sanitize::{
    clean, clean_json, clean_json_with_tool_inputs, clean_tool_input_in_place,
    clean_transcript_response,
};
use super::sanitize_wire::{clean_doctor_report, clean_fleet_host, clean_host_view};
use super::{
    DEFAULT_RPC_TIMEOUT, DELIVER_TIMEOUT, FLEET_TIMEOUT, RemoteError, SPAWN_TIMEOUT, STAGE_TIMEOUT,
    restart_rpc_timeout,
};

/// Calls the RPC ops of other hosts' buses (`RPCClient` in Go).
#[derive(Clone, Debug)]
pub struct RpcClient {
    pub(crate) nc: Conn,
    timeout: Duration,
    custom_timeout: bool,
}

pub type RPCClient = RpcClient;

impl RpcClient {
    /// Returns an RPC client over `nc`. Zero `timeout` uses [`DEFAULT_RPC_TIMEOUT`].
    pub fn new(nc: Conn, timeout: Duration) -> Self {
        let custom_timeout = !timeout.is_zero();
        let timeout = if custom_timeout {
            timeout
        } else {
            DEFAULT_RPC_TIMEOUT
        };
        Self {
            nc,
            timeout,
            custom_timeout,
        }
    }

    fn with_min_timeout(&self, min: Duration) -> Self {
        Self {
            nc: self.nc.clone(),
            timeout: self.timeout.max(min),
            custom_timeout: self.custom_timeout,
        }
    }

    pub(crate) fn with_fleet_timeout(&self) -> Self {
        let timeout = if self.custom_timeout {
            self.timeout.min(FLEET_TIMEOUT)
        } else {
            FLEET_TIMEOUT
        };
        Self {
            nc: self.nc.clone(),
            timeout,
            custom_timeout: self.custom_timeout,
        }
    }

    /// Returns the status of a remote agent.
    pub fn status(&self, ctx: &Context, ref_: &AgentRef) -> anyhow::Result<StatusResponse> {
        let req = StatusRequest {
            agent: ref_.name.clone(),
        };
        let mut resp: StatusResponse = self.call_agent(ctx, ref_, OP_STATUS, &req)?;
        resp.status = clean(&resp.status);
        resp.end_reason = clean(&resp.end_reason);
        resp.source = clean(&resp.source);
        resp.event = clean(&resp.event);
        resp.detail = clean(&resp.detail);
        resp.tool = clean(&resp.tool);
        clean_tool_input_in_place(&mut resp.tool_input);
        resp.reported_status = clean(&resp.reported_status);
        resp.model = clean(&resp.model);
        resp.effort = clean(&resp.effort);
        Ok(resp)
    }

    /// Returns a remote agent's screen as plain text, with every control character stripped.
    pub fn capture(&self, ctx: &Context, ref_: &AgentRef, lines: i64) -> anyhow::Result<String> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            grid: false,
        };
        let resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        Ok(clean(&resp.output))
    }

    /// Returns a remote agent's screen as raw grid-capture JSON (`CaptureGridReply`), leaving
    /// parsing and control-character cleaning (`agent_termd::clean_grid`) to the caller.
    pub fn capture_grid(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        lines: i64,
    ) -> anyhow::Result<Box<serde_json::value::RawValue>> {
        let req = CaptureRequest {
            agent: ref_.name.clone(),
            lines,
            grid: true,
        };
        let resp: CaptureResponse = self.call_agent(ctx, ref_, OP_CAPTURE, &req)?;
        let Some(g) = resp.grid else {
            anyhow::bail!("{} returned no grid capture", clean(&ref_.host));
        };
        Ok(g)
    }

    /// Sends `message` to a remote agent.
    pub fn send(&self, ctx: &Context, ref_: &AgentRef, message: &str) -> anyhow::Result<()> {
        let _ = self.send_message(
            ctx,
            ref_,
            SendRequest {
                agent: String::new(),
                message: message.to_string(),
                now: false,
                ..Default::default()
            },
        )?;
        Ok(())
    }

    /// Sends a message to a remote agent.
    pub fn send_message(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: SendRequest,
    ) -> anyhow::Result<SendResponse> {
        req.agent = ref_.name.clone();
        if ref_.host.is_empty() {
            anyhow::bail!("{OP_SEND}: no host given for agent {}", quote(&ref_.name));
        }
        let mut resp: SendResponse = self.call(ctx, &ref_.host, OP_SEND, &req)?;
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.held_until = clean(&resp.held_until);
        resp.input_blocked = clean(&resp.input_blocked);
        resp.unchecked = clean(&resp.unchecked);
        resp.already_delivered_via = clean(&resp.already_delivered_via);
        Ok(resp)
    }

    /// Answers a remote agent's waiting prompt.
    pub fn respond(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: RespondRequest,
    ) -> anyhow::Result<RespondResponse> {
        req.agent = ref_.name.clone();
        let mut resp: RespondResponse = self.call_agent(ctx, ref_, OP_RESPOND, &req)?;
        resp.tool = clean(&resp.tool);
        resp.detail = clean(&resp.detail);
        resp.backend = clean(&resp.backend);
        Ok(resp)
    }

    /// Types the messages held for a remote agent if it is at its prompt.
    pub fn deliver(&self, ctx: &Context, ref_: &AgentRef) -> anyhow::Result<DeliverResponse> {
        let long = self.with_min_timeout(DELIVER_TIMEOUT);
        let req = RespondRequest {
            agent: ref_.name.clone(),
            response: RESPONSE_DELIVER.to_string(),
            force: false,
            expect_tool: String::new(),
            text: String::new(),
            ..Default::default()
        };
        let mut resp: DeliverResponse = long.call_agent(ctx, ref_, OP_RESPOND, &req)?;
        resp.status = clean(&resp.status);
        Ok(resp)
    }

    /// Sends raw `text` and/or `key` to a remote agent's terminal.
    pub fn keys(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        text: &str,
        key: &str,
    ) -> anyhow::Result<()> {
        let req = KeysRequest {
            agent: ref_.name.clone(),
            text: text.to_string(),
            key: key.to_string(),
            ..Default::default()
        };
        self.call_agent_unit(ctx, ref_, OP_KEYS, &req)
    }

    /// Types `text` (then Enter, if `enter`) into g3d-termd terminal
    /// `terminal` on `host`, in namespace `ns` (empty: the one that host runs
    /// its agents in).
    pub fn keys_terminal(
        &self,
        ctx: &Context,
        host: &str,
        ns: &str,
        terminal: &str,
        text: &str,
        enter: bool,
    ) -> anyhow::Result<KeysResponse> {
        let req = KeysRequest {
            terminal: terminal.to_string(),
            ns: ns.to_string(),
            text: text.to_string(),
            enter,
            ..Default::default()
        };
        let mut resp: KeysResponse = self.call(ctx, host, OP_KEYS, &req)?;
        resp.reason = clean(&resp.reason);
        resp.error = clean(&resp.error);
        Ok(resp)
    }

    /// Starts an agent on `ref_.host`.
    pub fn spawn(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: SpawnRequest,
    ) -> anyhow::Result<SpawnResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: SpawnResponse = long.call_agent(ctx, ref_, OP_SPAWN, &req)?;
        resp.name = clean(&resp.name);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.spawned_by = clean(&resp.spawned_by);
        resp.cwd = clean(&resp.cwd);
        resp.task_file = clean(&resp.task_file);
        resp.model = clean(&resp.model);
        resp.effort = clean(&resp.effort);
        resp.task_item = clean(&resp.task_item);
        resp.task_error = clean(&resp.task_error);
        resp.task_warning = clean(&resp.task_warning);
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.end_reason = clean(&resp.end_reason);
        Ok(resp)
    }

    /// Returns what `agent logs` prints for a remote agent, sanitized.
    pub fn logs(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: LogsRequest,
    ) -> anyhow::Result<LogsResponse> {
        req.agent = ref_.name.clone();
        let mut resp: LogsResponse = self.call_agent(ctx, ref_, OP_LOGS, &req)?;
        resp.output = clean(&resp.output);
        resp.hint = clean(&resp.hint);
        Ok(resp)
    }

    /// Reads one bounded, serving-host-scrubbed page of a remote agent's
    /// transcript (`OP_TRANSCRIPT`), sanitizing every string in the reply.
    pub fn transcript(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: TranscriptRequest,
    ) -> anyhow::Result<TranscriptResponse> {
        if !ref_.name.is_empty() {
            req.agent = ref_.name.clone();
        }
        let mut resp: TranscriptResponse = self.call_agent(ctx, ref_, OP_TRANSCRIPT, &req)?;
        clean_transcript_response(&mut resp);
        Ok(resp)
    }

    /// Reads one bounded, serving-host-scrubbed transcript page from `host`
    /// (`OP_TRANSCRIPT`, addressed by `req.agent` and/or `req.session_id`),
    /// sanitizing every string in the reply.
    pub fn transcript_on_host(
        &self,
        ctx: &Context,
        host: &str,
        req: TranscriptRequest,
    ) -> anyhow::Result<TranscriptResponse> {
        if host.is_empty() {
            anyhow::bail!("{OP_TRANSCRIPT}: no host given");
        }
        let mut resp: TranscriptResponse = self.call(ctx, host, OP_TRANSCRIPT, &req)?;
        clean_transcript_response(&mut resp);
        Ok(resp)
    }

    /// Reads one bounded regular file from `host` (`OP_READ_FILE`).
    ///
    /// `resp.path` is terminal-sanitized; `resp.content_base64` carries standard
    /// base64 ASCII and is validated strictly by
    /// [`ReadFileResponse::decode_content`].
    pub fn read_file(
        &self,
        ctx: &Context,
        host: &str,
        req: ReadFileRequest,
    ) -> anyhow::Result<ReadFileResponse> {
        if host.is_empty() {
            anyhow::bail!("{OP_READ_FILE}: no host given");
        }
        let mut resp: ReadFileResponse = self.call(ctx, host, OP_READ_FILE, &req)?;
        resp.path = clean(&resp.path);
        Ok(resp)
    }

    /// Sends a one-shot Data Plane wakeup (`OP_DP_NUDGE`) to `host`, asking its
    /// `agent-busd` to dial this hub's QUIC listener (`dp_port`, or `0` for the
    /// leaf's configured default).
    pub fn dp_nudge(&self, ctx: &Context, host: &str, dp_port: u16) -> anyhow::Result<()> {
        if host.is_empty() {
            anyhow::bail!("{OP_DP_NUDGE}: no host given");
        }
        self.call_unit(ctx, host, OP_DP_NUDGE, &DpNudgeRequest { dp_port })
    }

    /// Reads a remote agent's state, one key or (`req.key` empty) every key,
    /// with every string sanitized. Values come redacted by the host.
    pub fn state(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: StateRequest,
    ) -> anyhow::Result<StateResponse> {
        req.agent = ref_.name.clone();
        let mut resp: StateResponse = self.call_agent(ctx, ref_, OP_STATE, &req)?;
        for e in &mut resp.entries {
            e.key = clean(&e.key);
            e.value = clean(&e.value);
        }
        for k in resp
            .keys
            .iter_mut()
            .chain(&mut resp.redacted)
            .chain(&mut resp.cut)
        {
            *k = clean(k);
        }
        Ok(resp)
    }

    /// The underlying bus connection (for following `Alive` tokens or sharing
    /// one session across streams).
    pub fn conn(&self) -> &Conn {
        &self.nc
    }

    /// Resumes an ended agent on `ref_.host`.
    pub fn resume(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: ResumeRequest,
    ) -> anyhow::Result<ResumeResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: ResumeResponse = long.call_agent(ctx, ref_, OP_RESUME, &req)?;
        resp.name = clean(&resp.name);
        resp.namespace = clean(&resp.namespace);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.session_id = clean(&resp.session_id);
        resp.cwd = clean(&resp.cwd);
        resp.status = clean(&resp.status);
        resp.end_reason = clean(&resp.end_reason);
        resp.detail = clean(&resp.detail);
        Ok(resp)
    }

    /// Cleans up an agent on `ref_.host`: that host's own cleanup, whose
    /// printed lines come back sanitized. It waits as long as a spawn may
    /// (cleanup asks the CLI to exit first).
    pub fn cleanup(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: CleanupRequest,
    ) -> anyhow::Result<CleanupResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: CleanupResponse = long.call_agent(ctx, ref_, OP_CLEANUP, &req)?;
        resp.output = clean(&resp.output);
        Ok(resp)
    }

    /// Revives an ended agent on `ref_.host` and re-briefs it from its handoff doc.
    pub fn revive(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: ReviveRequest,
    ) -> anyhow::Result<ReviveResponse> {
        req.agent = ref_.name.clone();
        let long = self.with_min_timeout(SPAWN_TIMEOUT);
        let mut resp: ReviveResponse = long.call_agent(ctx, ref_, OP_REVIVE, &req)?;
        resp.name = clean(&resp.name);
        resp.action = clean(&resp.action);
        resp.session = clean(&resp.session);
        resp.backend = clean(&resp.backend);
        resp.session_id = clean(&resp.session_id);
        resp.cwd = clean(&resp.cwd);
        resp.status = clean(&resp.status);
        resp.detail = clean(&resp.detail);
        resp.handoff_path = clean(&resp.handoff_path);
        Ok(resp)
    }

    /// Requests an event-driven turn-boundary restart of `ref_` on `ref_.host`.
    pub fn restart(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        mut req: RestartRequest,
    ) -> anyhow::Result<RestartResponse> {
        req.agent = ref_.name.clone();
        let min_timeout = restart_rpc_timeout(&req);
        let long = self.with_min_timeout(min_timeout);
        let mut resp: RestartResponse = long.call_agent(ctx, ref_, OP_RESTART, &req)?;
        resp.name = clean(&resp.name);
        resp.phase = clean(&resp.phase);
        resp.skip_reason = clean(&resp.skip_reason);
        resp.handoff_path = clean(&resp.handoff_path);
        resp.old_cli_version = clean(&resp.old_cli_version);
        resp.new_cli_version = clean(&resp.new_cli_version);
        resp.error = clean(&resp.error);
        Ok(resp)
    }

    /// Asks `host` for its `OP_MANAGE` view (`HostView`), with every string
    /// in the answer sanitized. When `host` doesn't allow `manage` in its
    /// `--remote-ops`, the error says so.
    pub fn manage(
        &self,
        ctx: &Context,
        host: &str,
        req: &agent_wire::ManageRequest,
    ) -> anyhow::Result<agent_wire::HostView> {
        let mut view = self.call_strict_with(
            ctx,
            host,
            OP_MANAGE,
            req,
            agent_wire::HostView::from_json_str,
        )?;
        clean_host_view(&mut view);
        // The host is the one asked, whatever it calls itself.
        view.host = host.to_string();
        view.reachable = true;
        // A peer can only speak for its own recorded messages: drop any whose
        // msg/to names another host, and keep at most MESSAGE_LINES_KEPT newest.
        view.messages.retain(|m| {
            let rec = m.host();
            let to_ok =
                m.to.rsplit_once('@')
                    .is_some_and(|(n, h)| h == host && crate::contract::is_valid_name(n));
            rec == host && crate::contract::is_valid_name(rec) && to_ok
        });
        if view.messages.len() > agent_wire::MESSAGE_LINES_KEPT {
            let start = view.messages.len() - agent_wire::MESSAGE_LINES_KEPT;
            view.messages = view.messages.split_off(start);
        }
        Ok(view)
    }

    /// Asks `host` for its roster (`agent roster`; the fleet timeout, 3s),
    /// with every string in the answer sanitized. When `host` doesn't allow
    /// `roster` (an older `agent`, or its `--remote-ops`), fails with
    /// [`super::NoRespondersError`] or [`super::TimeoutError`] (see [`super::is_unanswered`]).
    pub fn roster(&self, ctx: &Context, host: &str) -> anyhow::Result<agent_wire::HostRoster> {
        let client = self.with_fleet_timeout();
        let mut raw: serde_json::Value =
            client.call(ctx, host, OP_ROSTER, &agent_wire::RosterRequest::default())?;
        clean_json(&mut raw);
        let mut view: agent_wire::HostRoster = serde_json::from_value(raw)?;
        // The host is the one asked, whatever it calls itself, and its
        // answer is read.
        view.host = host.to_string();
        view.error.clear();
        view.fix.clear();
        Ok(view)
    }

    /// Asks `host`'s index (the `index` op, the client's timeout: 10s by
    /// default) with `req` (`agent_index::remote::Ask` or `ViewAsk`), every
    /// string in the answer sanitized; the caller reads it as
    /// `agent_index::remote::Answer` or `ViewAnswer`.
    /// When `host` doesn't serve `index` (an older `agent`, or its
    /// `--remote-ops`), fails with [`super::NoRespondersError`] or
    /// [`super::TimeoutError`] (see [`super::is_unanswered`]).
    pub fn index<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        req: &Req,
    ) -> anyhow::Result<serde_json::Value> {
        let mut raw: serde_json::Value = self.call(ctx, host, OP_INDEX, req)?;
        clean_json(&mut raw);
        Ok(raw)
    }

    /// Queries `host`'s `fleet` view (3s default timeout), sanitizing remote text.
    /// When `host` doesn't allow `fleet`, fails with
    /// [`super::NoRespondersError`] or [`super::TimeoutError`] (see [`super::is_unanswered`]).
    pub fn fleet(&self, ctx: &Context, host: &str, req: FleetRequest) -> anyhow::Result<FleetHost> {
        let client = self.with_fleet_timeout();
        let mut resp: FleetHost = client.call(ctx, host, OP_FLEET, &req)?;
        clean_fleet_host(&mut resp);
        resp.host = host.to_string(); // whoever it says it is
        Ok(resp)
    }

    /// Runs a read-only host health audit (`OP_DOCTOR`) on `host`, sanitizing
    /// every string in the returned [`DoctorReport`] and stamping `host`.
    pub fn doctor(
        &self,
        ctx: &Context,
        host: &str,
        req: &DoctorRequest,
    ) -> anyhow::Result<DoctorReport> {
        let mut resp: DoctorReport = self.call(ctx, host, OP_DOCTOR, req)?;
        clean_doctor_report(&mut resp);
        resp.host = host.to_string();
        Ok(resp)
    }

    /// Sends a `stage` request (`stage`, `list`, or `close`) to `host`,
    /// sanitizing every string in the reply.
    pub fn stage(
        &self,
        ctx: &Context,
        host: &str,
        req: &StageRequest,
    ) -> anyhow::Result<StageResponse> {
        let client = if req.action == STAGE_STAGE {
            self.with_min_timeout(STAGE_TIMEOUT)
        } else {
            self.clone()
        };
        let mut raw: serde_json::Value = client.call(ctx, host, OP_STAGE, req)?;
        clean_json(&mut raw);
        let mut resp: StageResponse = serde_json::from_value(raw)?;
        resp.host = host.to_string();
        Ok(resp)
    }

    fn call_agent<Req: Serialize, Out: Default + DeserializeOwned>(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Out> {
        if ref_.host.is_empty() {
            anyhow::bail!("{op}: no host given for agent {}", quote(&ref_.name));
        }
        self.call(ctx, &ref_.host, op, req)
    }

    fn call_agent_unit<Req: Serialize>(
        &self,
        ctx: &Context,
        ref_: &AgentRef,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<()> {
        if ref_.host.is_empty() {
            anyhow::bail!("{op}: no host given for agent {}", quote(&ref_.name));
        }
        self.call_unit(ctx, &ref_.host, op, req)
    }

    pub(crate) fn call<Req: Serialize, Out: Default + DeserializeOwned>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<Out> {
        let resp = self.send_rpc(ctx, host, op, req)?;
        RpcReplyDecoder::new(host, op).decode_data_allow_null(resp.data.as_deref())
    }

    pub(crate) fn call_bytes_allow_null<Out: Default + DeserializeOwned>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        data: Vec<u8>,
    ) -> anyhow::Result<Out> {
        let resp = self.send_rpc_bytes(ctx, host, op, data)?;
        RpcReplyDecoder::new(host, op).decode_data_allow_null(resp.data.as_deref())
    }

    fn call_strict_with<Req: Serialize, Out>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
        parse: fn(&str) -> serde_json::Result<Out>,
    ) -> anyhow::Result<Out> {
        let resp = self.send_rpc(ctx, host, op, req)?;
        RpcReplyDecoder::new(host, op).decode_data_strict_with(resp.data.as_deref(), parse)
    }

    fn call_unit<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<()> {
        let _ = self.send_rpc(ctx, host, op, req)?;
        Ok(())
    }

    /// Sends a raw JSON payload for `op` to `host` over this client's live bus
    /// connection, honoring `op`'s timeout, rejecting `OP_STREAM`, and
    /// sanitizing every string and key in the reply payload via `clean_json`
    /// (plus nested JSON-encoded `tool_input` strings).
    pub fn call_raw(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        data: &[u8],
    ) -> anyhow::Result<Option<Box<serde_json::value::RawValue>>> {
        if op == OP_STREAM {
            anyhow::bail!("op \"stream\" uses stream.sock, not control.sock RPC");
        }
        if !crate::contract::is_valid_name(op) {
            anyhow::bail!("invalid RPC op {}", quote(op));
        }
        let client = self.client_for_raw_op(op, data);
        let resp = client.send_rpc_bytes(ctx, host, op, data.to_vec())?;
        let Some(raw) = resp.data else {
            return Ok(None);
        };
        let s = raw.get().trim();
        if s.is_empty() || s == "null" {
            return Ok(None);
        }
        let mut val: serde_json::Value = RpcReplyDecoder::new(host, op).decode_json(s)?;
        clean_json_with_tool_inputs(&mut val);
        let cleaned = serde_json::value::to_raw_value(&val).map_err(|e| {
            anyhow::anyhow!(
                "re-encoding {op} reply from host {}: {}",
                quote(host),
                clean(&e.to_string())
            )
        })?;
        Ok(Some(cleaned))
    }

    fn client_for_raw_op(&self, op: &str, data: &[u8]) -> Self {
        match op {
            OP_FLEET | OP_ROSTER => self.with_fleet_timeout(),
            OP_RESPOND => {
                if serde_json::from_slice::<RespondRequest>(data)
                    .is_ok_and(|r| r.response == RESPONSE_DELIVER)
                {
                    self.with_min_timeout(DELIVER_TIMEOUT)
                } else {
                    self.clone()
                }
            }
            OP_SPAWN | OP_RESUME | OP_CLEANUP | OP_REVIVE => self.with_min_timeout(SPAWN_TIMEOUT),
            OP_RESTART => {
                let min_timeout = serde_json::from_slice::<RestartRequest>(data)
                    .map(|r| restart_rpc_timeout(&r))
                    .unwrap_or(SPAWN_TIMEOUT);
                self.with_min_timeout(min_timeout)
            }
            OP_STAGE => {
                if serde_json::from_slice::<StageRequest>(data)
                    .is_ok_and(|r| r.action == STAGE_STAGE)
                {
                    self.with_min_timeout(STAGE_TIMEOUT)
                } else {
                    self.clone()
                }
            }
            _ => self.clone(),
        }
    }

    fn send_rpc<Req: Serialize>(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        req: &Req,
    ) -> anyhow::Result<RPCResponse> {
        let data =
            serde_json::to_vec(req).map_err(|e| anyhow::anyhow!("encoding {op} request: {e}"))?;
        self.send_rpc_bytes(ctx, host, op, data)
    }

    fn send_rpc_bytes(
        &self,
        ctx: &Context,
        host: &str,
        op: &str,
        data: Vec<u8>,
    ) -> anyhow::Result<RPCResponse> {
        validate_host(host)?;

        let (call_ctx, cancel) = Context::with_timeout(ctx, self.timeout);
        let res = self.nc.call_op(&call_ctx, host, op, data, self.timeout);
        cancel.cancel();
        let msg = res
            .map_err(|e| e.into_error(host, op, self.timeout, self.nc.host(), self.nc.caller()))?;

        let resp = RpcReplyDecoder::new(host, op).decode_envelope(&msg.data)?;
        if !resp.error.is_empty() {
            return Err(RemoteError {
                host: host.to_string(),
                op: op.to_string(),
                msg: clean(&resp.error),
                refused: resp.refused,
            }
            .into());
        }
        Ok(resp)
    }
}

/// Decodes RPC envelopes and reply payloads for a specific `(host, op)`,
/// sanitizing any terminal control bytes that appear in serde error messages.
pub(super) struct RpcReplyDecoder<'a> {
    host: &'a str,
    op: &'a str,
}

impl<'a> RpcReplyDecoder<'a> {
    pub(super) fn new(host: &'a str, op: &'a str) -> Self {
        Self { host, op }
    }

    pub(super) fn decode_json<Out: DeserializeOwned>(&self, s: &str) -> anyhow::Result<Out> {
        serde_json::from_str(s).map_err(|e| {
            anyhow::anyhow!(
                "malformed {} reply from host {}: {}",
                self.op,
                quote(self.host),
                clean(&e.to_string())
            )
        })
    }

    pub(super) fn decode_data_allow_null<Out: Default + DeserializeOwned>(
        &self,
        raw: Option<&serde_json::value::RawValue>,
    ) -> anyhow::Result<Out> {
        let Some(raw) = raw else {
            anyhow::bail!("empty {} reply from host {}", self.op, quote(self.host));
        };
        let s = raw.get().trim();
        if s.is_empty() {
            anyhow::bail!("empty {} reply from host {}", self.op, quote(self.host));
        }
        if s == "null" {
            return Ok(Out::default());
        }
        self.decode_json(s)
    }

    pub(super) fn decode_data_strict_with<Out>(
        &self,
        raw: Option<&serde_json::value::RawValue>,
        parse: fn(&str) -> serde_json::Result<Out>,
    ) -> anyhow::Result<Out> {
        let Some(raw) = raw else {
            anyhow::bail!("empty {} reply from host {}", self.op, quote(self.host));
        };
        let s = raw.get().trim();
        if s.is_empty() {
            anyhow::bail!("empty {} reply from host {}", self.op, quote(self.host));
        }
        parse(s).map_err(|e| {
            anyhow::anyhow!(
                "malformed {} reply from host {}: {}",
                self.op,
                quote(self.host),
                clean(&e.to_string())
            )
        })
    }

    #[cfg(test)]
    pub(super) fn decode_data_strict<Out: DeserializeOwned>(
        &self,
        raw: Option<&serde_json::value::RawValue>,
    ) -> anyhow::Result<Out> {
        self.decode_data_strict_with(raw, |s| serde_json::from_str(s))
    }

    pub(super) fn decode_envelope(&self, data: &[u8]) -> anyhow::Result<RPCResponse> {
        serde_json::from_slice(data).map_err(|e| {
            anyhow::anyhow!(
                "malformed {} reply from host {}: {}",
                self.op,
                quote(self.host),
                clean(&e.to_string())
            )
        })
    }
}
