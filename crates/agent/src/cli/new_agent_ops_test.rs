//! Zero-sleep end-to-end integration tests for `t247` (`new-agent` rmuxai half):
//! - `CAP_ROSTER` in `control.sock` `Hello`
//! - Opt-in `Slice::Roster` (`HostView.roster`) locally and across peers, plus
//!   stripping `Slice::Roster` for older peers lacking `serves/roster-view`, and
//!   unconditional `defaults` verification via `build_local_roster_view_with`
//! - `config.json` `spawn.*` live reload bumping `host_ver` via
//!   `HostVersionFunnel` and pushing stamped `changed{roster}` events
//! - `OP_SPAWN` over `control.sock`:
//!   - person-only gate enforced FIRST before `all`/`tasks` guards and payload decode/validate
//!   - canonical validation (reserved `"send"`, `~user`, relative cwd, `shell`+message, target mismatch)
//!   - direct proof of off-slot execution (`active_rpc_workers() == 0`, `local_in_flight_count() == 0`)
//!     while 8 spawns are blocked on one connection AND while a real `exec_control_spawn` is mid-startup,
//!     with `OP_VIEW` and `OP_LIST` answering on the same connection
//!   - per-`(host, name)` exact + case-fold deduplication, key release on re-spawn, and cap (`8`) immediate refusal
//!   - half-close (`SHUT_WR`) waiting for reply, deterministic disconnect-before-reply (`wait_active_conns`),
//!     and panic recovery (`"internal error"`, slot and key freed)
//!   - remote-target forwarding (`~/...` passed untouched, empty envelope stamp on OK and error,
//!     remote host not serving `spawn`, and `stop()` cancellation during remote forward)
//!   - `ControlServer::stop()` prompt cancellation of a real `exec_control_spawn` mid-startup AND
//!     mid-brief-fetch (barrier on task-store RPC + explicit `person@<host>` actor attribution, zero sleeps)

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use agent_bus::{
    ALL_OPS, CHANGED_ROSTER, CaptureRequest, CaptureResponse, Context, DeliverResponse,
    FrictionRequest, FrictionResponse, Handler, HostVersionFunnel, HostVersionState, KeysRequest,
    ListRequest, ListResponse, LogsRequest, LogsResponse, OP_LIST, OP_MANAGE,
    OP_SPAWN as BUS_OP_SPAWN, OP_TASKS, RespondRequest, ResumeRequest, ResumeResponse,
    SERVES_ROSTER_VIEW, SendRequest, SendResponse, SpawnRequest as BusSpawnRequest,
    SpawnResponse as BusSpawnResponse, StatusRequest, StatusResponse, TaskReply, TaskRequest,
    init_identity, serve_rpc, subject_serves, trust_peer,
};
use agent_termd::{Ops, Session};
use agent_wire::{
    CAP_ROSTER, ControlEvent, ControlHelloData, ControlOp, ControlRequest, ControlResponse,
    KindedEvent, ManageView, ManageViewRequest, OP_SPAWN, OP_VIEW, Slice, SpawnRequest,
    SpawnResponse,
};

use super::super::bus_control::{
    ControlServer, ControlServerConfig, ControlTestHooks, DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
    control_socket_path,
};
use super::super::manage::build_local_roster_view_with;
use super::super::practice::PeerCaller;
use super::super::remote_ops::bus_handler_with_restart_and_version;
use super::super::store_watch::{BusConfigReloadState, ConfigWatcherStatus, reload_bus_config};
use super::super::testenv::{TestBus, TestEnv};

const WAIT: Duration = Duration::from_secs(5);

struct NoopTerm;
impl Ops for NoopTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(false)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

fn new_bus_env(bus: &TestBus, host: &str) -> TestEnv {
    let mut env = TestEnv::new();
    env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
    let host_owned = host.to_string();
    env.change_cfg(|c| {
        c.host = host_owned.clone();
    });
    let bus_dir = env.ctx.cfg().bus_dir();
    std::fs::create_dir_all(&bus_dir).unwrap();
    let connect_dir = bus.dir.path().to_string_lossy().into_owned();
    let connect_host = host.to_string();
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&connect_dir, &connect_host));
    env
}

struct SockClient {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    next_id: u64,
    replies: HashMap<u64, ControlResponse>,
    events: Vec<ControlEvent>,
}

impl SockClient {
    fn connect(path: &Path) -> Self {
        let stream = UnixStream::connect(path).expect("connect control.sock");
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let writer = stream.try_clone().unwrap();
        Self {
            reader: BufReader::new(stream),
            writer,
            next_id: 1,
            replies: HashMap::new(),
            events: Vec::new(),
        }
    }

    fn send(&mut self, op: ControlOp) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let line = serde_json::to_string(&ControlRequest { id, op }).unwrap();
        writeln!(self.writer, "{line}").unwrap();
        self.writer.flush().unwrap();
        id
    }

    fn call(&mut self, op: ControlOp) -> ControlResponse {
        let id = self.send(op);
        self.wait_reply(id)
    }

    fn wait_reply(&mut self, id: u64) -> ControlResponse {
        if let Some(resp) = self.replies.remove(&id) {
            return resp;
        }
        loop {
            let mut line = String::new();
            let n = self.reader.read_line(&mut line).expect("read control line");
            assert!(n > 0, "unexpected EOF waiting for reply id={id}");
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if let Ok(resp) = serde_json::from_str::<ControlResponse>(trimmed) {
                if resp.id == id {
                    return resp;
                }
                self.replies.insert(resp.id, resp);
                continue;
            }
            if let Ok(ev) = serde_json::from_str::<ControlEvent>(trimmed) {
                self.events.push(ev);
                continue;
            }
            panic!("unexpected control line while waiting for id={id}: {trimmed}");
        }
    }

    fn next_event(&mut self) -> ControlEvent {
        if !self.events.is_empty() {
            return self.events.remove(0);
        }
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).expect("read event line");
        assert!(n > 0, "unexpected EOF waiting for event");
        let trimmed = line.trim_end_matches(['\r', '\n']);
        serde_json::from_str::<ControlEvent>(trimmed)
            .unwrap_or_else(|e| panic!("expected ControlEvent, got {trimmed}: {e}"))
    }
}

fn start_scratch_control(
    env: &TestEnv,
    bus: &TestBus,
    host: &str,
    hooks: ControlTestHooks,
) -> (
    PathBuf,
    Arc<HostVersionState>,
    HostVersionFunnel,
    Arc<agent_bus::RpcServer>,
    ControlServer,
) {
    let svc = Arc::clone(env.ctx.service().unwrap());
    let store = Arc::clone(env.ctx.store().unwrap());
    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver))).unwrap(),
    );
    let rpc = Arc::new(serve_rpc(&bus.conn, host, handler, ALL_OPS).unwrap());
    let funnel = HostVersionFunnel::start(&bus.conn, host, Arc::clone(&host_ver), None).unwrap();
    let cfg = env.ctx.cfg();
    let control_path = control_socket_path(Path::new(&cfg.bus_dir()));
    let control = ControlServer::start_with_test_hooks(
        &control_path,
        None,
        ControlServerConfig {
            own_host: host.into(),
            bus_dir: PathBuf::from(cfg.bus_dir()),
            default_termd_namespace: "agents".into(),
            stream_socket: String::new(),
            nc: bus.conn.clone(),
            rpc: Arc::clone(&rpc),
            host_ver: Arc::clone(&host_ver),
            funnel_fanout: funnel.fanout(),
            store,
            service: Some(svc),
            ctx_share: env.ctx.share().ok(),
            serves_tasks: false,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            sock_sndbuf: None,
        },
        hooks,
    )
    .unwrap();
    (control_path, host_ver, funnel, rpc, control)
}

#[test]
fn roster_slice_hello_cap_and_config_reload_changed_roster_via_funnel() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let mut env = new_bus_env(&bus, "hub");
    env.change_cfg(|c| {
        c.spawn.models.insert("claude".into(), "sonnet".into());
        c.spawn.effort = "high".into();
    });

    // Seed a roster entry so entries + recommended are non-empty.
    env.ctx
        .store()
        .unwrap()
        .put_roster_entry(&agent_store::RosterEntry {
            harness: "claude".into(),
            model: "opus".into(),
            effort: "high".into(),
            tasks: vec!["edit".into(), "review".into()],
            speed: "medium".into(),
            cost: "high".into(),
            enabled: true,
            ..Default::default()
        })
        .unwrap();

    // Unconditional defaults check with injected harness probe (no ambient $PATH dependency).
    let injected_before = build_local_roster_view_with(&env.ctx, |_| true).unwrap();
    assert!(injected_before.harnesses.iter().any(|h| h == "claude"));
    let claude_before = injected_before
        .defaults
        .get("claude")
        .expect("claude default must be populated unconditionally");
    assert_eq!(claude_before.model.as_deref(), Some("sonnet"));
    assert_eq!(claude_before.effort.as_deref(), Some("high"));

    let (control_path, _host_ver, _funnel, _rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );

    let mut client = SockClient::connect(&control_path);

    // 1. Hello advertises CAP_ROSTER ("roster").
    let hello = client.call(ControlOp::Hello {
        client: "roster-test".into(),
    });
    assert!(hello.ok, "{}", hello.error);
    let hello_data: ControlHelloData = serde_json::from_str(hello.data.unwrap().get()).unwrap();
    assert!(
        hello_data.capabilities.iter().any(|c| c == CAP_ROSTER),
        "missing CAP_ROSTER: {:?}",
        hello_data.capabilities
    );

    // 2. Opt-in Slice::Roster: omitted when not requested, populated when requested.
    let view_no_roster = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                local: true,
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Agents],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(view_no_roster.ok, "{}", view_no_roster.error);
    let v0: ManageView = serde_json::from_str(view_no_roster.data.unwrap().get()).unwrap();
    assert!(v0.hosts[0].roster.is_none());

    let view_roster = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                local: true,
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Roster],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(view_roster.ok, "{}", view_roster.error);
    let v1: ManageView = serde_json::from_str(view_roster.data.unwrap().get()).unwrap();
    let rv = v1.hosts[0].roster.as_ref().expect("expected RosterView");
    assert!(rv.harnesses.iter().any(|h| h == "shell"));
    assert!(rv.entries.iter().any(|e| e.key == "claude/opus@high"));

    // 3. Config reload modifying `spawn.*` bumps host_ver via HostVersionFunnel
    //    and pushes a stamped `changed{roster}` event to control.sock subscribers.
    let sub = client.call(ControlOp::EventsSubscribe { hosts: Vec::new() });
    assert!(sub.ok, "{}", sub.error);
    let before_ver = sub.host_ver;

    let data_dir = env.dir.path().to_string_lossy().into_owned();
    let svc = Arc::clone(env.ctx.service().unwrap());
    let reload_state = Mutex::new(BusConfigReloadState::new(svc.live_config(), None));
    let status = ConfigWatcherStatus::new_running();
    std::fs::write(
        env.dir.path().join("config.json"),
        r#"{"spawn":{"effort":"xhigh","models":{"claude":"opus"}}}"#,
    )
    .unwrap();
    let nc_ref = bus.conn.clone();
    reload_bus_config(
        &data_dir,
        &svc,
        &reload_state,
        &|| {},
        Some(&|| {
            super::super::root::publish_changed_on(&nc_ref, "hub", CHANGED_ROSTER, "config");
        }),
        &status,
        &|_| {},
    );

    let ev = loop {
        let e = client.next_event();
        if let KindedEvent::Changed(ref ce) = e.event
            && ce.what == CHANGED_ROSTER
            && ce.id == "config"
        {
            break e;
        }
    };
    assert!(
        ev.host_ver > before_ver,
        "changed{{roster}} must advance host_ver through HostVersionFunnel: {} <= {}",
        ev.host_ver,
        before_ver
    );

    // Unconditional defaults check after live reload (no ambient $PATH dependency).
    let injected_after = build_local_roster_view_with(&env.ctx, |_| true).unwrap();
    let claude_after = injected_after
        .defaults
        .get("claude")
        .expect("claude default after live reload");
    assert_eq!(claude_after.model.as_deref(), Some("opus"));
    assert_eq!(claude_after.effort.as_deref(), Some("xhigh"));

    // And the control.sock Slice::Roster read itself succeeds after reload.
    let view_after = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                local: true,
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Roster],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(view_after.ok, "{}", view_after.error);
    let v2: ManageView = serde_json::from_str(view_after.data.unwrap().get()).unwrap();
    assert!(v2.hosts[0].roster.is_some());

    control.stop();
}

#[test]
fn older_peer_without_serves_roster_view_gets_slice_stripped() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let hub_env = new_bus_env(&bus, "hub");

    let peer_id_dir = tempfile::tempdir().unwrap();
    let peer_id = init_identity(peer_id_dir.path(), "oldpeer").unwrap();
    trust_peer(
        Path::new(&hub_env.ctx.cfg().bus_dir()),
        peer_id.public_bundle(""),
    )
    .unwrap();

    // Serve OP_MANAGE for "oldpeer" WITHOUT declaring `serves/roster-view`.
    let peer_env = new_bus_env(&bus, "oldpeer");
    let peer_handler =
        Arc::new(bus_handler_with_restart_and_version(&peer_env.ctx, None, None).unwrap());
    let _peer_rpc = serve_rpc(&bus.conn, "oldpeer", peer_handler, &[OP_MANAGE]).unwrap();
    bus.conn.flush().unwrap();

    let (control_path, _host_ver, _funnel, _rpc, mut control) = start_scratch_control(
        &hub_env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );
    let mut client = SockClient::connect(&control_path);

    // 1. Mixed slices [Agents, Roster]: oldpeer gets Roster stripped, stays reachable with roster=None.
    let resp = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Agents, Slice::Roster],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(resp.ok, "{}", resp.error);
    let view: ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
    let hub_hv = view.hosts.iter().find(|h| h.host == "hub").unwrap();
    let peer_hv = view.hosts.iter().find(|h| h.host == "oldpeer").unwrap();
    assert!(hub_hv.roster.is_some());
    assert!(peer_hv.reachable, "oldpeer error: {}", peer_hv.error);
    assert!(peer_hv.roster.is_none());
    assert!(peer_hv.slices.contains(&Slice::Roster));

    // 2. Roster-only request: oldpeer is cleanly skipped (not fabricated or errored).
    let resp_only = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Roster],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(resp_only.ok, "{}", resp_only.error);
    let view_only: ManageView = serde_json::from_str(resp_only.data.unwrap().get()).unwrap();
    assert!(
        view_only
            .hosts
            .iter()
            .any(|h| h.host == "hub" && h.roster.is_some())
    );
    assert!(!view_only.hosts.iter().any(|h| h.host == "oldpeer"));

    // 3. Once oldpeer advertises `serves/roster-view`, Roster-only returns its RosterView.
    let _serves_rv = bus
        .conn
        .declare_alive(&subject_serves("oldpeer", SERVES_ROSTER_VIEW))
        .unwrap();
    bus.conn.flush().unwrap();
    let resp_after = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Roster],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(resp_after.ok, "{}", resp_after.error);
    let view_after: ManageView = serde_json::from_str(resp_after.data.unwrap().get()).unwrap();
    let peer_after = view_after
        .hosts
        .iter()
        .find(|h| h.host == "oldpeer")
        .expect("oldpeer should now be present");
    assert!(peer_after.roster.is_some());

    control.stop();
}

#[test]
fn op_spawn_person_only_gate_runs_first_before_routing_and_decode() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let env = new_bus_env(&bus, "hub");

    // Non-person callers with deliberately malformed payload OR reserved targets
    // ("all", "tasks") must hit the person-only gate FIRST (F-L8c).
    for caller in [
        PeerCaller::Agent("worker-1".into()),
        PeerCaller::AiSession("claude-session".into()),
        PeerCaller::Unknown("missing pid".into()),
    ] {
        let (control_path, _hv, _funnel, _rpc, mut control) = start_scratch_control(
            &env,
            &bus,
            "hub",
            ControlTestHooks {
                peer_caller: Some(caller.clone()),
                spawn_hook: None,
            },
        );
        let mut client = SockClient::connect(&control_path);
        for target in ["", "all", "tasks"] {
            let resp = client.call(ControlOp::Rpc {
                target: target.into(),
                rpc: OP_SPAWN.into(),
                payload: Some(serde_json::json!({"garbage": 123})),
            });
            assert!(
                !resp.ok && resp.error.contains("person-only"),
                "caller {caller:?} target {target:?} must fail as person-only first, got: {resp:?}"
            );
        }
        control.stop();
    }

    // Person caller gets routing guards and structured validation errors.
    let (control_path, _hv, _funnel, _rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );
    let mut client = SockClient::connect(&control_path);
    let bad_cases = vec![
        (
            "all",
            SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                ..Default::default()
            },
            "only allows read ops",
        ),
        (
            "tasks",
            SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                ..Default::default()
            },
            "only allows RPC op",
        ),
        (
            "",
            SpawnRequest {
                name: "send".into(),
                backend: "claude".into(),
                ..Default::default()
            },
            "reserved",
        ),
        (
            "",
            SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                cwd: Some("~alice/dev".into()),
                ..Default::default()
            },
            "~user",
        ),
        (
            "",
            SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                cwd: Some("relative/dir".into()),
                ..Default::default()
            },
            "invalid cwd",
        ),
        (
            "",
            SpawnRequest {
                name: "w1".into(),
                backend: "shell".into(),
                message: Some("hi".into()),
                ..Default::default()
            },
            "shell",
        ),
        (
            "h2",
            SpawnRequest {
                name: "w1".into(),
                host: Some("h3".into()),
                backend: "claude".into(),
                ..Default::default()
            },
            "mismatch",
        ),
    ];
    for (target, req, want_sub) in bad_cases {
        let resp = client.call(ControlOp::Rpc {
            target: target.into(),
            rpc: OP_SPAWN.into(),
            payload: Some(serde_json::to_value(&req).unwrap()),
        });
        assert!(
            !resp.ok && resp.error.contains(want_sub),
            "expected {want_sub:?} error, got: {resp:?}"
        );
    }
    control.stop();
}

#[test]
fn op_spawn_off_slot_counters_dedup_cap_half_close_disconnect_panic_and_stop() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let env = new_bus_env(&bus, "hub");

    // Channel-coordinated spawn hook (zero sleeps): announces entry on
    // `entered_tx`, panics if `panic_next` is armed, otherwise waits for
    // `release_gate` or `ctx.done()`.
    let (entered_tx, entered_rx) = mpsc::channel::<String>();
    let (finished_tx, finished_rx) = mpsc::channel::<(String, bool)>();
    let release_gate = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let panic_next = Arc::new(AtomicBool::new(false));
    let release_hook = Arc::clone(&release_gate);
    let panic_hook = Arc::clone(&panic_next);
    let entered_hook = Mutex::new(entered_tx);
    let finished_hook = Mutex::new(finished_tx);

    let spawn_hook: super::super::bus_control::ControlSpawnHook =
        Arc::new(move |ctx: &Context, req: &SpawnRequest, target_host: &str| {
            let name = req.name.clone();
            let _ = entered_hook.lock().unwrap().send(name.clone());
            if panic_hook.swap(false, Ordering::AcqRel) {
                panic!("simulated spawn panic for {name}");
            }
            let (lock, cv) = &*release_hook;
            let cv_wake = Arc::clone(&release_hook);
            let _cancel_guard = ctx.on_done(move || {
                let _g = cv_wake.0.lock().unwrap_or_else(|e| e.into_inner());
                cv_wake.1.notify_all();
            });
            let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
            let canceled = loop {
                if ctx.err().is_some() {
                    break true;
                }
                if *n > 0 {
                    *n -= 1;
                    break false;
                }
                n = cv.wait(n).unwrap_or_else(|e| e.into_inner());
            };
            drop(n);
            let _ = finished_hook.lock().unwrap().send((name.clone(), canceled));
            if canceled {
                Err("spawn canceled by shutdown".to_string())
            } else {
                Ok(SpawnResponse {
                    name,
                    host: target_host.to_string(),
                    status: Some("idle".to_string()),
                })
            }
        });

    let release = |count: usize| {
        let (lock, cv) = &*release_gate;
        *lock.lock().unwrap() += count;
        cv.notify_all();
    };

    let (control_path, _hv, _funnel, rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: Some(spawn_hook),
        },
    );
    let status = control.status_handle();

    let mut c1 = SockClient::connect(&control_path);
    let mut c2 = SockClient::connect(&control_path);
    assert_eq!(status.wait_active_conns(2, WAIT), 2);

    // 1. Exact and case-fold deduplication (F-L8a) + key release on re-spawn (F-L4).
    let id1 = c1.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "w1");
    assert_eq!(status.active_rpc_workers(), 0, "OP_SPAWN must not hold rpc_workers");
    assert_eq!(rpc.local_in_flight_count(), 0, "OP_SPAWN must not hold RpcServer local slot");

    let exact_dup = c2.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(
        !exact_dup.ok
            && exact_dup.error.contains("spawn already in progress for w1 on hub")
            && !exact_dup.error.contains("differs only by case"),
        "expected exact duplicate wording, got {exact_dup:?}"
    );

    let case_dup = c2.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "W1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(
        !case_dup.ok
            && case_dup.error.contains("spawn already in progress for w1 on hub")
            && case_dup.error.contains("differs only by case"),
        "expected case-fold duplicate wording, got {case_dup:?}"
    );

    release(1);
    let r1 = c1.wait_reply(id1);
    assert!(r1.ok, "{}", r1.error);
    let sr1: SpawnResponse = serde_json::from_str(r1.data.unwrap().get()).unwrap();
    assert_eq!(
        sr1,
        SpawnResponse {
            name: "w1".into(),
            host: "hub".into(),
            status: Some("idle".into()),
        }
    );
    assert_eq!(finished_rx.recv_timeout(WAIT).unwrap(), ("w1".into(), false));

    // Re-spawning the finished name immediately proves the `(host, name)` key was released.
    let id1_again = c1.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "w1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "w1");
    release(1);
    assert!(c1.wait_reply(id1_again).ok);
    assert_eq!(finished_rx.recv_timeout(WAIT).unwrap(), ("w1".into(), false));

    // 2. Direct proof of off-slot execution (F-M1): saturate all 8 spawn slots
    //    on ONE connection (`c1`), assert `active_rpc_workers() == 0` and
    //    `rpc.local_in_flight_count() == 0`, prove `OP_VIEW` and `OP_LIST` both
    //    succeed on THAT SAME connection `c1`, and prove 9th spawn fails immediately.
    let mut ids = Vec::new();
    for i in 1..=8 {
        ids.push(c1.send(ControlOp::Rpc {
            target: String::new(),
            rpc: OP_SPAWN.into(),
            payload: Some(
                serde_json::to_value(SpawnRequest {
                    name: format!("cap-{i}"),
                    backend: "claude".into(),
                    ..Default::default()
                })
                .unwrap(),
            ),
        }));
    }
    for _ in 0..8 {
        entered_rx.recv_timeout(WAIT).unwrap();
    }
    assert_eq!(
        status.active_rpc_workers(),
        0,
        "8 blocked spawns must hold 0 rpc_workers slots"
    );
    assert_eq!(
        rpc.local_in_flight_count(),
        0,
        "8 blocked spawns must hold 0 RpcServer local_in_flight slots"
    );
    let view_same_conn = c1.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                local: true,
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Agents],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(
        view_same_conn.ok,
        "OP_VIEW on same connection must succeed while 8 spawns are blocked: {}",
        view_same_conn.error
    );
    let list_same_conn = c1.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_LIST.into(),
        payload: None,
    });
    assert!(
        list_same_conn.ok,
        "OP_LIST on same connection must succeed while 8 spawns are blocked: {}",
        list_same_conn.error
    );

    let ninth = c2.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "cap-9".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(
        !ninth.ok && ninth.error.contains("8 spawns already in flight"),
        "expected cap refusal, got {ninth:?}"
    );
    release(8);
    for id in ids {
        let r = c1.wait_reply(id);
        assert!(r.ok, "{}", r.error);
    }
    for _ in 0..8 {
        finished_rx.recv_timeout(WAIT).unwrap();
    }

    // 3. Half-close (`SHUT_WR`) waiting for spawn reply (F-L4).
    {
        let mut half = SockClient::connect(&control_path);
        assert_eq!(status.wait_active_conns(3, WAIT), 3);
        let hid = half.send(ControlOp::Rpc {
            target: String::new(),
            rpc: OP_SPAWN.into(),
            payload: Some(
                serde_json::to_value(SpawnRequest {
                    name: "half-1".into(),
                    backend: "claude".into(),
                    ..Default::default()
                })
                .unwrap(),
            ),
        });
        half.writer.shutdown(Shutdown::Write).unwrap();
        assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "half-1");
        release(1);
        let hresp = half.wait_reply(hid);
        assert!(hresp.ok, "half-closed client must receive spawn reply: {hresp:?}");
        assert_eq!(
            finished_rx.recv_timeout(WAIT).unwrap(),
            ("half-1".into(), false)
        );
    }
    assert_eq!(status.wait_active_conns(2, WAIT), 2);

    // 4. Deterministic disconnect-before-reply (F-L4): wait for the server's
    //    active connection count to drop back to 2 BEFORE releasing the spawn,
    //    proving the connection exited without stalling and `finish_spawn`
    //    deterministically hit `st.closed == true`.
    {
        let mut disc = SockClient::connect(&control_path);
        assert_eq!(status.wait_active_conns(3, WAIT), 3);
        let _ = disc.send(ControlOp::Rpc {
            target: String::new(),
            rpc: OP_SPAWN.into(),
            payload: Some(
                serde_json::to_value(SpawnRequest {
                    name: "disc-1".into(),
                    backend: "claude".into(),
                    ..Default::default()
                })
                .unwrap(),
            ),
        });
        assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "disc-1");
    }
    assert_eq!(
        status.wait_active_conns(2, WAIT),
        2,
        "disconnected client's connection thread must exit immediately without waiting on spawn"
    );
    release(1);
    assert_eq!(
        finished_rx.recv_timeout(WAIT).unwrap(),
        ("disc-1".into(), false)
    );
    assert!(c2.call(ControlOp::Hello { client: "post-disc".into() }).ok);

    // 5. Panic path (F-L4 + F-L6): hook panics -> client receives "internal error",
    //    slot and key are freed so immediate re-spawn succeeds.
    panic_next.store(true, Ordering::Release);
    let pid = c1.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "panic-1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "panic-1");
    let presp = c1.wait_reply(pid);
    assert!(
        !presp.ok && presp.error.contains("internal error"),
        "expected internal error reply on worker panic, got {presp:?}"
    );
    // Re-spawn the same name immediately to prove key and slot were released.
    let pid2 = c1.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "panic-1".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "panic-1");
    release(1);
    assert!(c1.wait_reply(pid2).ok);
    assert_eq!(
        finished_rx.recv_timeout(WAIT).unwrap(),
        ("panic-1".into(), false)
    );

    // 6. ControlServer::stop() while a spawn is mid-startup cancels stop_ctx
    //    (event-based proof: hook observes `canceled == true`).
    let _ = c1.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "mid-stop".into(),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(entered_rx.recv_timeout(WAIT).unwrap(), "mid-stop");

    control.stop();
    assert_eq!(
        finished_rx.recv_timeout(WAIT).unwrap(),
        ("mid-stop".into(), true)
    );
}

type OnSpawnFn =
    Box<dyn Fn(&Context, BusSpawnRequest) -> anyhow::Result<BusSpawnResponse> + Send + Sync>;
type OnTasksFn = Box<dyn Fn(&Context, TaskRequest) -> anyhow::Result<TaskReply> + Send + Sync>;

struct StubHandler {
    on_spawn: Option<OnSpawnFn>,
    on_tasks: Option<OnTasksFn>,
}

impl Handler for StubHandler {
    fn list(&self, _: &Context, _: ListRequest) -> anyhow::Result<ListResponse> {
        Ok(ListResponse::default())
    }
    fn status(&self, _: &Context, _: StatusRequest) -> anyhow::Result<StatusResponse> {
        unimplemented!()
    }
    fn capture(&self, _: &Context, _: CaptureRequest) -> anyhow::Result<CaptureResponse> {
        unimplemented!()
    }
    fn send(&self, _: &Context, _: SendRequest) -> anyhow::Result<Option<SendResponse>> {
        unimplemented!()
    }
    fn respond(&self, _: &Context, _: RespondRequest) -> anyhow::Result<()> {
        unimplemented!()
    }
    fn deliver(&self, _: &Context, _: RespondRequest) -> anyhow::Result<DeliverResponse> {
        unimplemented!()
    }
    fn keys(&self, _: &Context, _: KeysRequest) -> anyhow::Result<()> {
        unimplemented!()
    }
    fn friction(&self, _: &Context, _: FrictionRequest) -> anyhow::Result<FrictionResponse> {
        unimplemented!()
    }
    fn logs(&self, _: &Context, _: LogsRequest) -> anyhow::Result<LogsResponse> {
        unimplemented!()
    }
    fn resume(&self, _: &Context, _: ResumeRequest) -> anyhow::Result<ResumeResponse> {
        unimplemented!()
    }
    fn spawn(&self, ctx: &Context, req: BusSpawnRequest) -> anyhow::Result<BusSpawnResponse> {
        match &self.on_spawn {
            Some(f) => f(ctx, req),
            None => anyhow::bail!("spawn not handled"),
        }
    }
    fn tasks(&self, ctx: &Context, req: TaskRequest) -> anyhow::Result<TaskReply> {
        match &self.on_tasks {
            Some(f) => f(ctx, req),
            None => anyhow::bail!("tasks not handled"),
        }
    }
}

#[test]
fn op_spawn_local_tilde_remote_tilde_empty_stamp_refused_remote_and_remote_stop() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let mut env = new_bus_env(&bus, "hub");
    env.change_cfg(|c| {
        c.startup_delay = Duration::ZERO;
    });

    // Trust remote peers `h2` (serves spawn), `nospawn` (does NOT serve spawn),
    // and `slowh` (blocks in remote spawn until canceled).
    for peer in ["h2", "nospawn", "slowh"] {
        let dir = tempfile::tempdir().unwrap();
        let id = init_identity(dir.path(), peer).unwrap();
        trust_peer(Path::new(&env.ctx.cfg().bus_dir()), id.public_bundle("")).unwrap();
    }

    let seen_remote_cwd = Arc::new(Mutex::new(None));
    let remote_count = Arc::new(AtomicUsize::new(0));
    let seen_cwd_cb = Arc::clone(&seen_remote_cwd);
    let count_cb = Arc::clone(&remote_count);
    let _h2_rpc = serve_rpc(
        &bus.conn,
        "h2",
        Arc::new(StubHandler {
            on_spawn: Some(Box::new(move |_ctx, req| {
                *seen_cwd_cb.lock().unwrap() = Some(req.cwd.clone());
                count_cb.fetch_add(1, Ordering::AcqRel);
                Ok(BusSpawnResponse {
                    name: req.agent,
                    backend: req.backend,
                    cwd: req.cwd,
                    status: "idle".into(),
                    ..Default::default()
                })
            })),
            on_tasks: None,
        }),
        &[BUS_OP_SPAWN],
    )
    .unwrap();

    // `nospawn` serves only OP_LIST, NOT OP_SPAWN.
    let _nospawn_rpc = serve_rpc(
        &bus.conn,
        "nospawn",
        Arc::new(StubHandler {
            on_spawn: None,
            on_tasks: None,
        }),
        &[OP_LIST],
    )
    .unwrap();

    // `slowh` signals entry and blocks strictly on `recv()` (no timeout escape)
    // until the test explicitly releases it AFTER `control.stop()` returns.
    let (remote_entered_tx, remote_entered_rx) = mpsc::channel::<String>();
    let remote_entered_tx = Mutex::new(remote_entered_tx);
    let (remote_release_tx, remote_release_rx) = mpsc::channel::<()>();
    let remote_release_rx = Mutex::new(remote_release_rx);
    let remote_unblocked = Arc::new(AtomicBool::new(false));
    let remote_unblocked_cb = Arc::clone(&remote_unblocked);
    let _slowh_rpc = serve_rpc(
        &bus.conn,
        "slowh",
        Arc::new(StubHandler {
            on_spawn: Some(Box::new(move |_ctx, req| {
                let _ = remote_entered_tx.lock().unwrap().send(req.agent.clone());
                let _ = remote_release_rx.lock().unwrap().recv();
                remote_unblocked_cb.store(true, Ordering::Release);
                Ok(BusSpawnResponse {
                    name: req.agent,
                    backend: req.backend,
                    ..Default::default()
                })
            })),
            on_tasks: None,
        }),
        &[BUS_OP_SPAWN],
    )
    .unwrap();
    // Ensure the stalled handler is always released even if an assertion panics.
    struct ReleaseOnDrop(Option<mpsc::Sender<()>>);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    let mut remote_release_guard = ReleaseOnDrop(Some(remote_release_tx));
    bus.conn.flush().unwrap();

    let (control_path, _hv, _funnel, _rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );
    let mut client = SockClient::connect(&control_path);

    // 1. Local spawn with `cwd: Some("~")` expands against local home dir and carries local stamp.
    let home = agent_service::expand_tilde_cwd("~").unwrap();
    let local_resp = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "local-shell".into(),
                backend: "shell".into(),
                cwd: Some("~".into()),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(local_resp.ok, "local spawn failed: {}", local_resp.error);
    assert!(!local_resp.bus_instance.is_empty() && local_resp.host_ver > 0);
    let local_sr: SpawnResponse = serde_json::from_str(local_resp.data.unwrap().get()).unwrap();
    assert_eq!(local_sr.name, "local-shell");
    assert_eq!(local_sr.host, "hub");
    let stored = env
        .ctx
        .store()
        .unwrap()
        .get_agent("local-shell")
        .unwrap()
        .expect("local-shell agent row");
    assert_eq!(stored.cwd, home);

    // 2. Remote spawn passes "~/remote-proj" untouched AND leaves envelope stamp empty (F-L2).
    let remote_resp = client.call(ControlOp::Rpc {
        target: "h2".into(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "rem-1".into(),
                host: Some("h2".into()),
                backend: "claude".into(),
                cwd: Some("~/remote-proj".into()),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(remote_resp.ok, "remote spawn failed: {}", remote_resp.error);
    assert!(
        remote_resp.bus_instance.is_empty() && remote_resp.host_ver == 0,
        "remote OK reply must leave local envelope stamp empty (F-L2): {remote_resp:?}"
    );
    let remote_sr: SpawnResponse = serde_json::from_str(remote_resp.data.unwrap().get()).unwrap();
    assert_eq!(remote_sr.name, "rem-1");
    assert_eq!(remote_sr.host, "h2");
    assert_eq!(remote_sr.status.as_deref(), Some("idle"));
    assert_eq!(remote_count.load(Ordering::Acquire), 1);
    assert_eq!(
        seen_remote_cwd.lock().unwrap().as_deref(),
        Some("~/remote-proj"),
        "forwarder must pass ~/... untouched so target host expands against its own home"
    );

    // 3. Remote target that does not serve `spawn` fails cleanly with empty envelope stamp (F-L2, F-L4).
    let no_spawn_resp = client.call(ControlOp::Rpc {
        target: "nospawn".into(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "rem-fail".into(),
                host: Some("nospawn".into()),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(!no_spawn_resp.ok, "expected error from nospawn peer");
    assert!(
        no_spawn_resp.bus_instance.is_empty() && no_spawn_resp.host_ver == 0,
        "remote error reply must leave local envelope stamp empty (F-L2): {no_spawn_resp:?}"
    );

    // 4. `stop()` during a remote forward cancels `RpcClient::spawn` promptly (F-L4).
    let _ = client.send(ControlOp::Rpc {
        target: "slowh".into(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "rem-stop".into(),
                host: Some("slowh".into()),
                backend: "claude".into(),
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert_eq!(remote_entered_rx.recv_timeout(WAIT).unwrap(), "rem-stop");
    // `control.stop()` must cancel `RpcClient::spawn(&stop_ctx, ...)` and return
    // while `slowh`'s handler is still blocked on `recv()` (never waiting for
    // `SPAWN_TIMEOUT` = 120s).
    let (stop_tx, stop_rx) = mpsc::channel();
    let stop_join = std::thread::spawn(move || {
        control.stop();
        let _ = stop_tx.send(());
    });
    stop_rx
        .recv_timeout(WAIT)
        .expect("control.stop() must cancel remote-forward spawn promptly instead of waiting for SPAWN_TIMEOUT");
    stop_join.join().unwrap();
    assert!(
        !remote_unblocked.load(Ordering::Acquire),
        "control.stop() must return BEFORE the stalled remote spawn handler is released"
    );
    // Unblock `slowh`'s handler now that `control.stop()` has already returned.
    drop(remote_release_guard.0.take());
}

#[test]
fn op_spawn_real_exec_is_off_slot_and_stop_cancels_mid_startup() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let mut env = new_bus_env(&bus, "hub");
    // Long startup_delay so real `AgentService::spawn` blocks in `wait_for_startup(ctx)`
    // until `ControlServer::stop()` cancels `stop_ctx`.
    env.change_cfg(|c| {
        c.startup_delay = Duration::from_secs(30);
    });

    let (spawned_tx, spawned_rx) = mpsc::channel::<String>();
    let spawned_tx = Mutex::new(spawned_tx);
    let mut sub = bus
        .conn
        .subscribe_callback(&agent_bus::subject_lifecycle("hub", "*"), move |msg| {
            if let Ok(ev) = agent_bus::decode_agent_change(&msg)
                && ev.change == agent_bus::AGENT_CHANGE_SPAWNED
            {
                let _ = spawned_tx.lock().unwrap().send(ev.agent);
            }
        })
        .unwrap();
    bus.conn.flush().unwrap();

    let (control_path, _hv, _funnel, rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );
    let status = control.status_handle();
    let mut client = SockClient::connect(&control_path);

    let _ = client.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "real-mid-stop".into(),
                backend: "aider".into(),
                cwd: Some("~".into()),
                ..Default::default()
            })
            .unwrap(),
        ),
    });

    // Barrier: wait until real `AgentService::spawn` created the record and entered startup.
    assert_eq!(
        spawned_rx
            .recv_timeout(WAIT)
            .expect("real spawn should publish AgentChangeEvent::Spawned"),
        "real-mid-stop"
    );

    // Direct F-M1 proof on the REAL `exec_control_spawn` path (no hook):
    assert_eq!(status.active_rpc_workers(), 0);
    assert_eq!(rpc.local_in_flight_count(), 0);
    let view_resp = client.call(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                local: true,
                manage: agent_wire::ManageRequest {
                    only: vec![Slice::Agents],
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(
        view_resp.ok,
        "OP_VIEW on same connection must succeed during real exec_control_spawn: {}",
        view_resp.error
    );

    control.stop();
    // Event/state proof (no wall-clock assert): aborted mid-startup spawn cleaned up its row.
    assert!(
        env.ctx
            .store()
            .unwrap()
            .get_agent("real-mid-stop")
            .unwrap()
            .is_none(),
        "aborted mid-startup spawn must remove its agent record"
    );
    let _ = sub.unsubscribe();
}

#[test]
fn op_spawn_stop_cancels_brief_fetch_leg_and_uses_person_actor() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let mut env = new_bus_env(&bus, "hub");
    env.change_cfg(|c| {
        c.startup_delay = Duration::ZERO;
    });

    // Separate task-store peer `tstore` advertising `serves/tasks`. Its OP_TASKS
    // handler records `req.from` (verifying F-L3 explicit `person@hub` actor) and
    // blocks on a channel so we prove `ControlServer::stop()` cancels the
    // brief-fetch leg without waiting for `BRIEF_FETCH_BUDGET` (F-M3).
    let tstore_dir = tempfile::tempdir().unwrap();
    let tstore_id = init_identity(tstore_dir.path(), "tstore").unwrap();
    trust_peer(
        Path::new(&env.ctx.cfg().bus_dir()),
        tstore_id.public_bundle(""),
    )
    .unwrap();

    let (brief_entered_tx, brief_entered_rx) = mpsc::channel::<String>();
    let brief_entered_tx = Mutex::new(brief_entered_tx);
    let (brief_release_tx, brief_release_rx) = mpsc::channel::<()>();
    let brief_release_rx = Mutex::new(brief_release_rx);
    let brief_unblocked = Arc::new(AtomicBool::new(false));
    let brief_unblocked_cb = Arc::clone(&brief_unblocked);
    let _tstore_rpc = serve_rpc(
        &bus.conn,
        "tstore",
        Arc::new(StubHandler {
            on_spawn: None,
            on_tasks: Some(Box::new(move |_ctx, req| {
                // `ensure_v2_store_for_action` may probe `Info` first; answer Info
                // immediately and block strictly on `recv()` (no timeout escape)
                // on the actual brief-fetch `Show`/`List`.
                match req.action {
                    agent_bus::TaskAction::Info => Ok(TaskReply::Info(agent_bus::TaskStoreInfo {
                        store_host: "tstore".into(),
                        schema_version: agent_bus::TASK_SCHEMA_VERSION,
                        ..Default::default()
                    })),
                    agent_bus::TaskAction::Where { id } => {
                        Ok(TaskReply::Where(agent_bus::TaskWhereReply {
                            id,
                            found: true,
                            store_host: "tstore".into(),
                            ..Default::default()
                        }))
                    }
                    _ => {
                        let _ = brief_entered_tx.lock().unwrap().send(req.from.clone());
                        let _ = brief_release_rx.lock().unwrap().recv();
                        brief_unblocked_cb.store(true, Ordering::Release);
                        anyhow::bail!("simulated stalled task store")
                    }
                }
            })),
        }),
        &[OP_TASKS],
    )
    .unwrap();
    struct ReleaseBriefOnDrop(Option<mpsc::Sender<()>>);
    impl Drop for ReleaseBriefOnDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    let mut brief_release_guard = ReleaseBriefOnDrop(Some(brief_release_tx));
    let _tstore_serves = bus
        .conn
        .declare_alive(&subject_serves("tstore", OP_TASKS))
        .unwrap();
    bus.conn.flush().unwrap();

    let (control_path, _hv, _funnel, _rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: None,
        },
    );
    let mut client = SockClient::connect(&control_path);

    let _ = client.send(ControlOp::Rpc {
        target: String::new(),
        rpc: OP_SPAWN.into(),
        payload: Some(
            serde_json::to_value(SpawnRequest {
                name: "brief-mid-stop".into(),
                backend: "claude".into(),
                cwd: Some("~".into()),
                task_id: Some("tstore-t1".into()),
                ..Default::default()
            })
            .unwrap(),
        ),
    });

    // Barrier: wait until `exec_control_spawn` is inside the task-store brief fetch!
    let seen_actor = brief_entered_rx
        .recv_timeout(WAIT)
        .expect("spawn brief fetch should reach tstore");
    assert_eq!(
        seen_actor, "person@hub",
        "local control.sock spawn task ops must attribute to explicit person@<host> (F-L3)"
    );

    // `control.stop()` must cancel `stop_ctx` in the brief-fetch leg and return
    // while `tstore` is STILL blocked on `recv()` (never waiting for
    // `BRIEF_FETCH_BUDGET` = 10s).
    let (stop_tx, stop_rx) = mpsc::channel();
    let stop_join = std::thread::spawn(move || {
        control.stop();
        let _ = stop_tx.send(());
    });
    stop_rx
        .recv_timeout(WAIT)
        .expect("control.stop() must cancel brief-fetch leg promptly instead of waiting for BRIEF_FETCH_BUDGET");
    stop_join.join().unwrap();
    assert!(
        !brief_unblocked.load(Ordering::Acquire),
        "control.stop() must return BEFORE the stalled task-store handler is released"
    );
    drop(brief_release_guard.0.take());

    // Canceled brief fetch must NEVER proceed to start an agent or write a store row (F-M3).
    assert!(
        env.ctx
            .store()
            .unwrap()
            .get_agent("brief-mid-stop")
            .unwrap()
            .is_none(),
        "spawn canceled during brief fetch must not create an agent record"
    );
}

#[test]
fn expand_tilde_cwd_rules() {
    let home = agent_service::expand_tilde_cwd("~").unwrap();
    assert!(home.starts_with('/'));
    assert_eq!(agent_service::expand_tilde_cwd("~/").unwrap(), home);
    assert_eq!(
        agent_service::expand_tilde_cwd("~/dev/proj").unwrap(),
        format!("{}/dev/proj", home.trim_end_matches('/'))
    );
    assert_eq!(
        agent_service::expand_tilde_cwd("/tmp/work").unwrap(),
        "/tmp/work"
    );
    assert!(agent_service::expand_tilde_cwd("~alice/dev").is_err());
    assert!(agent_service::expand_tilde_cwd("~alice").is_err());
}
