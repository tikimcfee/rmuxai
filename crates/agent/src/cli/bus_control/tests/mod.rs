//! Integration and unit test suite for `cli::bus_control`, organized by concern.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{self, BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use agent_bus::{
    AGENT_CHANGE_SPAWNED, ALL_OPS, AgentChangeEvent, CHANGED_FRICTION, CONNECTED_DROPPED,
    CONNECTED_START, Caller, CancelFn, CaptureRequest, CaptureResponse, ChangedEvent,
    CleanupRequest, CleanupResponse, ClientFocus, Conn, Context, DEFAULT_RPC_TIMEOUT, Daemon,
    DaemonConfig, DeliverResponse, FLEET_TIMEOUT, FleetHost, FleetRequest, FocusEvent, Handler,
    HostVersionFunnel, HostVersionState, KeysRequest, LINE_MESSAGE, LogsRequest, LogsResponse,
    MESSAGE_TYPED, MessageLine, OP_FLEET, OP_MANAGE, OP_STATUS, OP_STREAM, OP_TASKS,
    RespondRequest, ResumeRequest, ResumeResponse, RpcClient, RpcServer, SendRequest, SendResponse,
    SessionEvent, SpawnRequest, SpawnResponse, StatusEvent, StatusRequest, StatusResponse,
    TaskAction, TaskReply, TaskRequest, TaskStoreInfo, TaskWhereReply, VIA_LOCAL, connect_local,
    init_identity, installed_busd, publish_agent_change, publish_changed, publish_client_focus,
    publish_focus, publish_message_line, publish_session, publish_status, serve_rpc, start_daemon,
    subject_alive, subject_changed, subject_serves, time_now, trust_peer,
};
use agent_store::Store;
use agent_wire::{
    CONTROL_CLOSE_SLOW_SUBSCRIBER, CONTROL_CLOSE_TOO_MANY_CONNECTIONS, CONTROL_EV_BUS,
    CONTROL_EV_CLOSING, ControlClosingEvent, ControlEvent, ControlHelloData, ControlHostResult,
    ControlOp, ControlRequest, ControlResponse, DEFAULT_VIEW_SESSIONS,
    DEFAULT_VIEW_USAGE_BUDGET_MS, KindedEvent, ManageViewRequest, OP_MANAGE_BACKUP,
    OP_MANAGE_PRUNE, OP_MANAGE_TRACK, OP_MANAGE_UNTRACK, OP_VIEW,
};

use super::super::bus_sock::configure_nosigpipe;
use super::super::root::CtxShare;
use super::super::signals::nonblocking_pipe;
use super::conn::handle_control_conn_with_hook;
use super::dispatch::ConnSession;
use super::events::{LocalEventsHub, RemoteEventsHub, initial_alive_hosts_from_check};
use super::focus::FocusRegistry;
use super::framing::{
    ConnInbox, ConnInboxState, encode_closing_line, encode_event_line, encode_response_line,
    should_exit_on_read_eof,
};
use super::local_ops::check_view_reply_limit;
use super::peer_caller::{
    ConnPeerCaller, PeerCaller, peer_chain_from_tree, read_peer_agent_env,
    resolve_peer_caller_for_pid,
};
use super::spawn::SpawnTracker;
use super::{
    CONTROL_ALL_TARGET_OPS, CONTROL_CAPABILITIES, CONTROL_EMFILE_REPLY, ControlServer,
    ControlServerConfig, ControlShared, ControlStatusHandle, ControlTestHooks, ControlTestRuntime,
    DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES, LOCAL_ONLY_OPS, MAX_ALL_FANOUT_PARALLELISM,
    MAX_CONTROL_CONNS, MAX_CONTROL_RECV_BYTES_PER_ITER, MAX_CONTROL_REQ_LINE,
    MAX_CONTROL_RESP_LINE, control_lock_path, control_socket_path,
};

mod backpressure;
mod conn_lifecycle;
mod events;
mod focus;
mod manage_ops;
mod peer_caller;
mod rpc;
mod view;

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn require_busd() -> PathBuf {
    installed_busd().expect(
        "agent-busd binary not found; build it first (`cargo build -p agent-busd` or `make test`)",
    )
}

fn shrink_rcvbuf(sock: &UnixStream, bytes: libc::c_int) {
    // Best-effort kernel receive-buffer cap to trigger real mid-line
    // WouldBlock faster on both Linux and macOS.
    // SAFETY: valid setsockopt on owned UnixStream fd.
    unsafe {
        libc::setsockopt(
            sock.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            (&raw const bytes).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

fn short_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("rmux-ctl-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

struct TestRpcHandler {
    host: String,
    host_ver: Arc<HostVersionState>,
    dirty_reply: bool,
    task_prefix: String,
    held_task_id: String,
    manage_calls: AtomicUsize,
    last_manage_req: Mutex<Option<agent_wire::ManageRequest>>,
    last_caller: Mutex<Option<Caller>>,
    last_deadline: Mutex<Option<std::time::Instant>>,
}

impl Handler for TestRpcHandler {
    fn status(&self, ctx: &Context, _req: StatusRequest) -> anyhow::Result<StatusResponse> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        *self.last_deadline.lock().unwrap() = ctx.deadline();
        Ok(StatusResponse {
            status: if self.dirty_reply {
                "idle\x1b[31m".into()
            } else {
                "idle".into()
            },
            tool_input: if self.dirty_reply {
                r#"{"cmd":"echo \u001b]52;c;bad\u0007ok"}"#.into()
            } else {
                String::new()
            },
            ..Default::default()
        })
    }

    fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
        Ok(CaptureResponse::default())
    }

    fn send(&self, ctx: &Context, req: SendRequest) -> anyhow::Result<SendResponse> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        Ok(SendResponse {
            status: "typed".into(),
            detail: req.message,
            ..Default::default()
        })
    }

    fn respond(
        &self,
        _: &Context,
        _: RespondRequest,
    ) -> anyhow::Result<agent_bus::RespondResponse> {
        Ok(agent_bus::RespondResponse::default())
    }

    fn deliver(&self, _: &Context, _: RespondRequest) -> anyhow::Result<DeliverResponse> {
        Ok(DeliverResponse::default())
    }

    fn keys(&self, _: &Context, _: KeysRequest) -> anyhow::Result<()> {
        Ok(())
    }

    fn spawn(&self, _: &Context, _: SpawnRequest) -> anyhow::Result<SpawnResponse> {
        anyhow::bail!("unused")
    }

    fn logs(&self, _: &Context, _: LogsRequest) -> anyhow::Result<LogsResponse> {
        anyhow::bail!("unused")
    }

    fn resume(&self, _: &Context, _: ResumeRequest) -> anyhow::Result<ResumeResponse> {
        anyhow::bail!("unused")
    }

    fn cleanup(&self, _: &Context, _: CleanupRequest) -> anyhow::Result<CleanupResponse> {
        anyhow::bail!("unused")
    }

    fn fleet(&self, ctx: &Context, _: FleetRequest) -> anyhow::Result<FleetHost> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        *self.last_deadline.lock().unwrap() = ctx.deadline();
        let (bus_instance, host_ver) = self.host_ver.snapshot();
        Ok(FleetHost {
            host: self.host.clone(),
            bus_instance,
            host_ver,
            reachable: true,
            ..Default::default()
        })
    }

    fn roster(
        &self,
        ctx: &Context,
        _req: agent_roster::RosterRequest,
    ) -> anyhow::Result<agent_roster::HostRoster> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        Ok(agent_roster::HostRoster {
            host: self.host.clone(),
            ..Default::default()
        })
    }

    fn manage(
        &self,
        ctx: &Context,
        req: agent_wire::ManageRequest,
    ) -> anyhow::Result<agent_wire::HostView> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        *self.last_manage_req.lock().unwrap() = Some(req);
        self.manage_calls.fetch_add(1, Ordering::SeqCst);
        let (bus_instance, host_ver) = self.host_ver.snapshot();
        Ok(agent_wire::HostView {
            host: self.host.clone(),
            bus_instance,
            host_ver,
            reachable: true,
            agents: vec![agent_wire::AgentRow {
                name: format!("worker-{}", self.host),
                status: "idle".into(),
                ..Default::default()
            }],
            history: vec![agent_wire::HistoryRow {
                args: vec!["echo".into(), self.host.clone()],
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn tasks(&self, ctx: &Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        match req.action {
            TaskAction::Info => Ok(TaskReply::Info(TaskStoreInfo {
                store_host: self.host.clone(),
                prefixes: vec![self.task_prefix.clone()],
            })),
            TaskAction::List(_) => Ok(TaskReply::Items(vec![agent_bus::TaskItem {
                id: self.held_task_id.clone(),
                title: format!("task on {}", self.host),
                state: agent_bus::TaskState::Open,
                ..Default::default()
            }])),
            TaskAction::Where { id } => Ok(TaskReply::Where(TaskWhereReply {
                found: id == self.held_task_id,
                kind: if id == self.held_task_id {
                    "task".into()
                } else {
                    String::new()
                },
                id,
                store_host: self.host.clone(),
            })),
            TaskAction::Show { id } => Ok(TaskReply::Where(TaskWhereReply {
                found: id == self.held_task_id,
                kind: format!("served-by-{}", self.host),
                id,
                store_host: self.host.clone(),
            })),
            _ => Ok(TaskReply::Info(TaskStoreInfo {
                store_host: self.host.clone(),
                prefixes: vec![self.task_prefix.clone()],
            })),
        }
    }

    fn read_file(
        &self,
        ctx: &Context,
        req: agent_bus::ReadFileRequest,
    ) -> anyhow::Result<agent_bus::ReadFileResponse> {
        *self.last_caller.lock().unwrap() = ctx.caller().cloned();
        let mut raw = format!("from:{}:bin:", self.host).into_bytes();
        raw.extend_from_slice(b"\x1b]52;c;osc\x07\x00\xff");
        Ok(agent_bus::ReadFileResponse {
            path: format!("{}\x1b[31m", req.path),
            size: raw.len() as u64,
            max_bytes: req.max_bytes,
            ceiling_bytes: agent_bus::MAX_READ_FILE_BYTES,
            too_large: false,
            content_base64: agent_bus::ReadFileResponse::encode_content(&raw),
        })
    }
}

struct ControlTestNode {
    _dir: tempfile::TempDir,
    bus_dir: PathBuf,
    daemon: Daemon,
    nc: Conn,
    store: Arc<Store>,
    host_ver: Arc<HostVersionState>,
    funnel: HostVersionFunnel,
    handler: Arc<TestRpcHandler>,
    rpc: Arc<RpcServer>,
    _alive: agent_bus::AliveToken,
}

impl ControlTestNode {
    fn start_single(host: &str, busd: PathBuf) -> Self {
        let dir = short_tempdir();
        let bus_dir = dir.path().join("bus");
        std::fs::create_dir_all(&bus_dir).unwrap();
        std::fs::set_permissions(&bus_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        init_identity(&bus_dir, host).unwrap();
        let daemon = start_daemon(DaemonConfig {
            dir: bus_dir.clone(),
            host: host.into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();
        Self::finish(dir, bus_dir, daemon, host, ALL_OPS, false)
    }

    fn finish(
        dir: tempfile::TempDir,
        bus_dir: PathBuf,
        daemon: Daemon,
        host: &str,
        ops: &[&str],
        dirty_reply: bool,
    ) -> Self {
        let nc = connect_local(&bus_dir, host).unwrap();
        let store = Arc::new(Store::open(dir.path().join("rmuxai.db")).unwrap());
        let host_ver = Arc::new(HostVersionState::new());
        let funnel = HostVersionFunnel::start(&nc, host, Arc::clone(&host_ver), None).unwrap();
        let mut h = TestRpcHandler {
            host: host.to_string(),
            host_ver: Arc::clone(&host_ver),
            dirty_reply,
            task_prefix: host.to_string(),
            held_task_id: format!("{host}-t1"),
            manage_calls: AtomicUsize::new(0),
            last_manage_req: Mutex::new(None),
            last_caller: Mutex::new(None),
            last_deadline: Mutex::new(None),
        };
        h.dirty_reply = dirty_reply;
        let handler = Arc::new(h);
        let rpc = Arc::new(serve_rpc(&nc, host, handler.clone(), ops).unwrap());
        let alive = nc.declare_alive(&subject_alive(host)).unwrap();
        nc.flush().unwrap();
        Self {
            _dir: dir,
            bus_dir,
            daemon,
            nc,
            store,
            host_ver,
            funnel,
            handler,
            rpc,
            _alive: alive,
        }
    }

    fn control_cfg(&self, max_event_out_bytes: usize) -> ControlServerConfig {
        ControlServerConfig {
            own_host: self.handler.host.clone(),
            bus_dir: self.bus_dir.clone(),
            default_termd_namespace: "agents".into(),
            stream_socket: self
                .bus_dir
                .join("stream.sock")
                .to_string_lossy()
                .into_owned(),
            data_socket: Some(agent_bus::dp::data_socket_path(&self.bus_dir)),
            nc: self.nc.clone(),
            rpc: Arc::clone(&self.rpc),
            host_ver: Arc::clone(&self.host_ver),
            funnel_fanout: self.funnel.fanout(),
            store: Arc::clone(&self.store),
            service: None,
            ctx_share: None,
            serves_tasks: false,
            max_event_out_bytes,
            sock_sndbuf: None,
        }
    }
}

impl Drop for ControlTestNode {
    fn drop(&mut self) {
        self.rpc.stop();
        self.funnel.stop();
        self.nc.close();
        self.daemon.shutdown();
    }
}

fn connect_client(sock_path: &Path) -> (UnixStream, BufReader<UnixStream>) {
    let s = UnixStream::connect(sock_path).unwrap();
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    let r = BufReader::new(s.try_clone().unwrap());
    (s, r)
}

fn send_req(w: &mut UnixStream, req: &ControlRequest) {
    let mut bytes = serde_json::to_vec(req).unwrap();
    bytes.push(b'\n');
    w.write_all(&bytes).unwrap();
    w.flush().unwrap();
}

fn read_json(r: &mut BufReader<UnixStream>, desc: &str) -> serde_json::Value {
    let mut line = String::new();
    let n = r
        .read_line(&mut line)
        .unwrap_or_else(|e| panic!("reading {desc}: {e}"));
    assert!(n > 0, "unexpected EOF reading {desc}");
    serde_json::from_str(line.trim()).unwrap_or_else(|e| panic!("bad JSON ({desc}) {line:?}: {e}"))
}

fn read_response(r: &mut BufReader<UnixStream>, desc: &str) -> ControlResponse {
    let v = read_json(r, desc);
    serde_json::from_value(v.clone())
        .unwrap_or_else(|e| panic!("not a ControlResponse ({desc}) {v}: {e}"))
}

fn read_event(r: &mut BufReader<UnixStream>, desc: &str) -> ControlEvent {
    let v = read_json(r, desc);
    serde_json::from_value(v.clone())
        .unwrap_or_else(|e| panic!("not a ControlEvent ({desc}) {v}: {e}"))
}

fn wait_bus_event(
    r: &mut BufReader<UnixStream>,
    pred: impl Fn(&ControlEvent) -> bool,
    desc: &str,
) -> ControlEvent {
    loop {
        let v = read_json(r, desc);
        if v.get("ev").and_then(|x| x.as_str()) == Some(CONTROL_EV_BUS) {
            let ev: ControlEvent = serde_json::from_value(v.clone())
                .unwrap_or_else(|e| panic!("bad ControlEvent ({desc}) {v}: {e}"));
            if pred(&ev) {
                return ev;
            }
        }
    }
}

fn start_two_node_pair(busd: PathBuf) -> (ControlTestNode, ControlTestNode) {
    let hub_dir = short_tempdir();
    let hub_bus = hub_dir.path().join("bus");
    std::fs::create_dir_all(&hub_bus).unwrap();
    std::fs::set_permissions(&hub_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

    let leaf_dir = short_tempdir();
    let leaf_bus = leaf_dir.path().join("bus");
    std::fs::create_dir_all(&leaf_bus).unwrap();
    std::fs::set_permissions(&leaf_bus, std::fs::Permissions::from_mode(0o700)).unwrap();

    let hub_id = init_identity(&hub_bus, "hub").unwrap();
    let leaf_id = init_identity(&leaf_bus, "laptop").unwrap();
    // Add an offline peer too so `target: "all"` tests per-host errors.
    let offline_dir = short_tempdir();
    let offline_id = init_identity(offline_dir.path(), "offline").unwrap();
    trust_peer(&hub_bus, leaf_id.public_bundle("")).unwrap();
    trust_peer(&hub_bus, offline_id.public_bundle("")).unwrap();

    let hub_d = start_daemon(DaemonConfig {
        dir: hub_bus.clone(),
        host: "hub".into(),
        leaf_listen: "127.0.0.1:0".into(),
        remote_ops: None,
        busd_path: Some(busd.clone()),
    })
    .unwrap();
    trust_peer(
        &leaf_bus,
        hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
    )
    .unwrap();
    let leaf_d = start_daemon(DaemonConfig {
        dir: leaf_bus.clone(),
        host: "laptop".into(),
        leaf_listen: String::new(),
        remote_ops: None,
        busd_path: Some(busd),
    })
    .unwrap();

    let hub = ControlTestNode::finish(hub_dir, hub_bus, hub_d, "hub", ALL_OPS, false);
    let leaf = ControlTestNode::finish(leaf_dir, leaf_bus, leaf_d, "laptop", ALL_OPS, true);

    // Event-driven wait for laptop's RPC queryable & alive token to reach hub.
    hub.nc
        .wait_queryable(
            &agent_bus::subject_rpc_from("laptop", OP_FLEET, "hub"),
            TEST_TIMEOUT,
        )
        .expect("laptop queryable on hub");
    let mut alive_sub = hub.nc.follow_alive(&subject_alive("laptop")).unwrap();
    let (ctx, _cancel) = Context::with_timeout(&Context::background(), TEST_TIMEOUT);
    loop {
        let msg = alive_sub.next_msg_ctx(&ctx).expect("laptop alive on hub");
        if !msg.is_delete() {
            break;
        }
    }
    let _ = alive_sub.unsubscribe();
    (hub, leaf)
}

/// Builds a [`CtxShare`] bound to `node`'s isolated temp dir, host name,
/// and store, with `bus_connect` explicitly forbidden so tests prove that
/// local-only `control.sock` ops never dial `bus.sock`.
fn node_ctx_share(node: &ControlTestNode) -> CtxShare {
    super::super::testenv::isolate();
    let mut cfg = super::super::testenv::test_config(node._dir.path());
    cfg.host = node.handler.host.clone();
    let mut ctx =
        super::super::root::Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    ctx.base_cfg = Some(cfg.clone());
    ctx.set_cfg(cfg);
    ctx.set_store(Arc::clone(&node.store));
    ctx.set_termd(Arc::new(crate::cli::testenv::NoTerm));
    ctx.set_bus_connect(|| {
        anyhow::bail!("bus_connect forbidden: control.sock view must borrow shared nc")
    });
    ctx.share().unwrap()
}
