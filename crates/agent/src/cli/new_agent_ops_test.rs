//! Zero-sleep end-to-end integration tests for `t247` (`new-agent` rmuxai half):
//! - `CAP_ROSTER` in `control.sock` `Hello`
//! - Opt-in `Slice::Roster` (`HostView.roster`) locally and across peers, plus
//!   stripping `Slice::Roster` for older peers lacking `serves/roster-view`
//! - `config.json` `spawn.*` live reload bumping `host_ver` via
//!   `HostVersionFunnel` and pushing stamped `changed{roster}` events
//! - `OP_SPAWN` over `control.sock`:
//!   - person-only gate enforced FIRST before payload decode/validation
//!   - canonical validation (reserved `"send"`, `~user`, relative cwd, `shell`+message, target mismatch)
//!   - off-slot non-blocking (`OP_LIST`/`OP_VIEW` succeed while spawn is blocked)
//!   - per-`(host, name)` deduplication and bus-wide cap (`8`) immediate refusal
//!   - client disconnect mid-spawn (clean drop, spawn completes, slot released)
//!   - `ControlServer::stop()` prompt cancellation of a mid-startup spawn (barrier, zero sleeps)
//!   - real local spawn with `~` cwd expansion and remote forwarding passing `~/...` untouched

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use agent_bus::{
    ALL_OPS, CHANGED_ROSTER, CaptureRequest, CaptureResponse, Context, DeliverResponse,
    FrictionRequest, FrictionResponse, Handler, HostVersionFunnel, HostVersionState, KeysRequest,
    ListRequest, ListResponse, LogsRequest, LogsResponse, OP_LIST, OP_MANAGE,
    OP_SPAWN as BUS_OP_SPAWN, RespondRequest, ResumeRequest, ResumeResponse, SERVES_ROSTER_VIEW,
    SendRequest, SendResponse, SpawnRequest as BusSpawnRequest, SpawnResponse as BusSpawnResponse,
    StatusRequest, StatusResponse, init_identity, serve_rpc, subject_serves, trust_peer,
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
use super::super::practice::PeerCaller;
use super::super::remote_ops::bus_handler_with_restart_and_version;
use super::super::store_watch::{BusConfigReloadState, ConfigWatcherStatus, reload_bus_config};
use super::super::testenv::{TestBus, TestEnv};

const WAIT: Duration = Duration::from_secs(5);

struct NoopTerm;
impl Ops for NoopTerm {
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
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
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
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
    replies: std::collections::HashMap<u64, ControlResponse>,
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
            replies: std::collections::HashMap::new(),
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
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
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
    if rv.harnesses.iter().any(|h| h == "claude") {
        let d = rv.defaults.get("claude").expect("claude default");
        assert_eq!(d.model.as_deref(), Some("sonnet"));
        assert_eq!(d.effort.as_deref(), Some("high"));
    }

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

    // Subsequent Slice::Roster read reflects the live-reloaded spawn defaults.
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
    let rv2 = v2.hosts[0].roster.as_ref().expect("expected RosterView");
    if rv2.harnesses.iter().any(|h| h == "claude") {
        let d = rv2.defaults.get("claude").expect("claude default");
        assert_eq!(d.model.as_deref(), Some("opus"));
        assert_eq!(d.effort.as_deref(), Some("xhigh"));
    }

    control.stop();
}

#[test]
fn older_peer_without_serves_roster_view_gets_slice_stripped() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let hub_env = new_bus_env(&bus, "hub");

    // Register "oldpeer" in hub's peers directory so manage view asks it.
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
fn op_spawn_person_only_gate_runs_first_and_validates_payload() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let env = new_bus_env(&bus, "hub");

    // Non-person callers with deliberately malformed payload must hit the
    // person-only gate FIRST (never decode/validation errors).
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
        let resp = client.call(ControlOp::Rpc {
            target: String::new(),
            rpc: OP_SPAWN.into(),
            payload: Some(serde_json::json!({"garbage": 123})),
        });
        assert!(
            !resp.ok && resp.error.contains("person-only"),
            "caller {caller:?} must be refused as person-only before decode, got: {resp:?}"
        );
        control.stop();
    }

    // Person caller gets structured validation errors.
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
fn op_spawn_off_slot_dedup_cap_disconnect_and_stop_cancellation() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let env = new_bus_env(&bus, "hub");

    // Channel-coordinated spawn hook (zero sleeps): each invocation announces
    // entry on `entered_tx` and waits for either `release_gate` or `ctx.done()`.
    let (entered_tx, entered_rx) = mpsc::channel::<String>();
    let (finished_tx, finished_rx) = mpsc::channel::<(String, bool)>();
    let release_gate = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let release_hook = Arc::clone(&release_gate);
    let entered_hook = Mutex::new(entered_tx);
    let finished_hook = Mutex::new(finished_tx);

    let spawn_hook: super::super::bus_control::ControlSpawnHook =
        Arc::new(move |ctx: &Context, req: &SpawnRequest, target_host: &str| {
            let name = req.name.clone();
            let _ = entered_hook.lock().unwrap().send(name.clone());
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

    let (control_path, _hv, _funnel, _rpc, mut control) = start_scratch_control(
        &env,
        &bus,
        "hub",
        ControlTestHooks {
            peer_caller: Some(PeerCaller::Person),
            spawn_hook: Some(spawn_hook),
        },
    );

    let mut c1 = SockClient::connect(&control_path);
    let mut c2 = SockClient::connect(&control_path);

    // 1. Off-slot non-blocking + concurrent same-name refusal.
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

    // Normal RPC (`OP_LIST`) on another connection completes immediately while w1 is blocked.
    let list_resp = c2.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_LIST.into(),
        payload: None,
    });
    assert!(list_resp.ok, "OP_LIST should not block: {}", list_resp.error);

    // Case-insensitive duplicate `(host, name)` fails immediately.
    let dup_resp = c2.call(ControlOp::Rpc {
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
        !dup_resp.ok && dup_resp.error.contains("already in progress"),
        "expected duplicate refusal, got {dup_resp:?}"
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

    // 2. Bus-wide cap (8) fails immediately on the 9th spawn (never queues).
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

    // 3. Client disconnect mid-spawn: connection exits without stalling, spawn
    //    completes cleanly, reply is silently dropped, and slot is freed.
    {
        let mut disc = SockClient::connect(&control_path);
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
        // Drop client socket mid-spawn.
    }
    release(1);
    assert_eq!(
        finished_rx.recv_timeout(WAIT).unwrap(),
        ("disc-1".into(), false)
    );
    // Server remains healthy after dropped reply.
    let hello_ok = c2.call(ControlOp::Hello {
        client: "post-disconnect".into(),
    });
    assert!(hello_ok.ok);

    // 4. ControlServer::stop() while a spawn is mid-startup cancels stop_ctx
    //    and returns promptly (barrier, zero sleeps).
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

    let t0 = Instant::now();
    control.stop();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "ControlServer::stop() should cancel mid-startup spawn promptly, took {elapsed:?}"
    );
    assert_eq!(
        finished_rx.recv_timeout(WAIT).unwrap(),
        ("mid-stop".into(), true)
    );
}

#[test]
fn op_spawn_local_expands_tilde_cwd_and_remote_passes_tilde_untouched() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = new_bus_env(&bus, "hub");
    env.change_cfg(|c| {
        c.startup_delay = Duration::ZERO;
    });

    // Register a remote peer `h2` whose OP_SPAWN records the exact `cwd` it received.
    let peer_id_dir = tempfile::tempdir().unwrap();
    let peer_id = init_identity(peer_id_dir.path(), "h2").unwrap();
    trust_peer(
        Path::new(&env.ctx.cfg().bus_dir()),
        peer_id.public_bundle(""),
    )
    .unwrap();

    struct CaptureRemoteSpawn {
        seen_cwd: Arc<Mutex<Option<String>>>,
        count: Arc<AtomicUsize>,
    }
    impl Handler for CaptureRemoteSpawn {
        fn list(&self, _: &Context, _: ListRequest) -> anyhow::Result<ListResponse> {
            unimplemented!()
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
        fn spawn(
            &self,
            _ctx: &Context,
            req: BusSpawnRequest,
        ) -> anyhow::Result<BusSpawnResponse> {
            *self.seen_cwd.lock().unwrap() = Some(req.cwd.clone());
            self.count.fetch_add(1, Ordering::AcqRel);
            Ok(BusSpawnResponse {
                name: req.agent,
                backend: req.backend,
                cwd: req.cwd,
                status: "idle".into(),
                ..Default::default()
            })
        }
    }
    let seen_remote_cwd = Arc::new(Mutex::new(None));
    let remote_count = Arc::new(AtomicUsize::new(0));
    let _remote_rpc = serve_rpc(
        &bus.conn,
        "h2",
        Arc::new(CaptureRemoteSpawn {
            seen_cwd: Arc::clone(&seen_remote_cwd),
            count: Arc::clone(&remote_count),
        }),
        &[BUS_OP_SPAWN],
    )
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

    // 1. Local spawn with `cwd: Some("~")` expands against local home dir and succeeds.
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

    // 2. Remote spawn with `cwd: Some("~/remote-proj")` forwards "~/remote-proj" untouched!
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

    control.stop();
}

#[test]
fn op_spawn_stop_cancels_real_agent_service_mid_startup_promptly() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = new_bus_env(&bus, "hub");
    // Long startup_delay so `AgentService::spawn` blocks in `wait_for_startup(ctx)`
    // until `ControlServer::stop()` cancels `stop_ctx`.
    env.change_cfg(|c| {
        c.startup_delay = Duration::from_secs(30);
    });

    // Subscribe to lifecycle events BEFORE starting spawn so we synchronize on
    // the exact `AgentChangeEvent::Spawned` barrier (zero sleeps!).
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

    // Use backend "aider" (built-in provider with non-empty launch command so it
    // enters `wait_for_startup(ctx)` under `NoopTerm` without launching a real CLI).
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

    // Wait until `AgentService::spawn` has created the agent record and entered startup.
    let agent_name = spawned_rx
        .recv_timeout(WAIT)
        .expect("real spawn should publish AgentChangeEvent::Spawned before startup wait");
    assert_eq!(agent_name, "real-mid-stop");

    let t0 = Instant::now();
    control.stop();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "ControlServer::stop() must cancel real AgentService::spawn mid-startup promptly, took {elapsed:?}"
    );
    // Aborted spawn must clean up its store record rather than leaving a zombie.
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
