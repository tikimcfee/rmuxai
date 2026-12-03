use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_bus::{
    AgentInfo, CallbackSubscription, Caller, CaptureRequest, CaptureResponse, Conn, Context,
    Daemon, DaemonConfig, DeliverResponse, FRICTION_RESOLVE, FrictionEntry, FrictionRef,
    FrictionRequest, FrictionResponse, Handler, Identity, InputFailed, InputOpened, InputRequest,
    InputSent, InputSize, KEYS_NO_TERMINAL, KeysRequest, KeysResponse, ListRequest, ListResponse,
    LogsRequest, LogsResponse, Msg, Observation, PeerBundle, RespondRequest, ResumeRequest,
    ResumeResponse, ScreenFrames, ScreenOpened, ScreenRequest, SendRequest, SendResponse,
    SpawnRequest, SpawnResponse, StateEntryInfo, StateRequest, StateResponse, StatusEvent,
    StatusRequest, StatusResponse, Time, WaitOptions, connect_local, init_identity, publish_status,
    start_daemon, subject_rpc, subject_status, trust_peer,
};
use tempfile::TempDir;

/// Returns a base directory on disk (`/var/tmp`), never `/tmp` (rule 9).
pub fn test_temp_root() -> PathBuf {
    std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .filter(|p| p != Path::new("/tmp") && !p.starts_with("/tmp/"))
        .unwrap_or_else(|| PathBuf::from("/var/tmp"))
}

/// A temp dir of mode 0700 whatever the umask (macOS's is 022): agent-busd refuses a bus dir
/// that group or others can reach.
pub fn test_tempdir() -> TempDir {
    use std::os::unix::fs::PermissionsExt;
    tempfile::Builder::new()
        .prefix("agent-bus-test-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(test_temp_root())
        .expect("creating tempdir in /var/tmp")
}

/// The `agent-busd` binary for tests (`agent_bus::installed_busd`), or `None`,
/// and the test skips.
pub fn busd_binary() -> Option<PathBuf> {
    let found = agent_bus::installed_busd();
    if found.is_none() {
        eprintln!(
            "skipping test: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
        );
    }
    found
}

pub fn require_busd() -> Option<PathBuf> {
    busd_binary()
}

/// One simulated machine: a bus dir with an identity.
pub struct BusHost {
    pub name: String,
    pub temp: TempDir,
    pub id: Identity,
}

impl BusHost {
    pub fn new(name: &str) -> Self {
        let temp = test_tempdir();
        let id = init_identity(temp.path(), name).unwrap_or_else(|e| panic!("init {name}: {e}"));
        Self {
            name: name.to_string(),
            temp,
            id,
        }
    }

    pub fn dir(&self) -> &Path {
        self.temp.path()
    }

    pub fn start(&self, leaf_listen: &str, remote_ops: Option<Vec<String>>) -> Daemon {
        let bin = require_busd().expect("agent-busd required");
        self.start_busd(bin, leaf_listen, remote_ops)
    }

    /// [`BusHost::start`] with the agent-busd at `bin` (an older one, say).
    pub fn start_busd(
        &self,
        bin: PathBuf,
        leaf_listen: &str,
        remote_ops: Option<Vec<String>>,
    ) -> Daemon {
        start_daemon(DaemonConfig {
            dir: self.dir().to_path_buf(),
            host: self.name.clone(),
            leaf_listen: leaf_listen.to_string(),
            remote_ops,
            busd_path: Some(bin),
        })
        .unwrap_or_else(|e| panic!("start {}: {e}", self.name))
    }

    pub fn connect(&self) -> Conn {
        connect_local(self.dir(), &self.name)
            .unwrap_or_else(|e| panic!("connect {}: {e}", self.name))
    }

    pub fn trust(&self, b: PeerBundle) {
        let peer = b.host.clone();
        trust_peer(self.dir(), b).unwrap_or_else(|e| panic!("{} trusting {peer}: {e}", self.name));
    }
}

/// Starts a throwaway single-host bus.
pub struct TestBus {
    pub host: BusHost,
    /// Held so the bus runs as long as the test does.
    #[allow(dead_code)]
    pub daemon: Daemon,
    pub conn: Conn,
}

impl TestBus {
    pub fn start() -> Option<Self> {
        let _ = require_busd()?;
        Some(Self::start_as("test"))
    }

    /// A bus for host `name` (agent-busd required).
    pub fn start_as(name: &str) -> Self {
        let host = BusHost::new(name);
        let daemon = host.start("", None);
        let conn = host.connect();
        Self { host, daemon, conn }
    }

    pub fn connect_another(&self) -> Conn {
        self.host.connect()
    }
}

#[allow(dead_code)]
pub struct LinkedPair {
    pub hub: BusHost,
    pub leaf: BusHost,
    pub hub_daemon: Daemon,
    pub leaf_daemon: Daemon,
    pub hub_conn: Conn,
    pub leaf_conn: Conn,
}

pub fn linked_pair(
    hub_ops: Option<Vec<String>>,
    leaf_ops: Option<Vec<String>>,
) -> Option<LinkedPair> {
    let _ = require_busd()?;
    let hub = BusHost::new("hub");
    let leaf = BusHost::new("leaf");
    hub.trust(leaf.id.public_bundle(""));
    let hub_daemon = hub.start("127.0.0.1:-1", hub_ops);
    leaf.trust(
        hub.id
            .public_bundle(&format!("tls://{}", hub_daemon.leaf_addr())),
    );
    let leaf_daemon = leaf.start("", leaf_ops);
    wait_linked(&hub_daemon, 1);
    let hub_conn = hub.connect();
    let leaf_conn = leaf.connect();
    Some(LinkedPair {
        hub,
        leaf,
        hub_daemon,
        leaf_daemon,
        hub_conn,
        leaf_conn,
    })
}

pub fn wait_linked(d: &Daemon, n: usize) {
    await_::until(&format!("{n} linked peers"), || {
        let have = d.linked_peers();
        (format!("{have} linked peers"), have == n)
    });
}

/// Asserts none of `daemons` links to a peer for a while: long enough for a
/// trusted link to have come up, and a refused one to have been retried.
pub fn assert_stays_unlinked(daemons: &[&Daemon]) {
    let end = Instant::now() + Duration::from_secs(3);
    while Instant::now() < end {
        for (i, d) in daemons.iter().enumerate() {
            assert_eq!(d.linked_peers(), 0, "daemon {i} linked");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

pub fn wait_interest(sub: &Conn, pub_conn: &Conn, pub_host: &str) {
    let subj = subject_status(pub_host, "interest-probe");
    let mut probe = sub.subscribe(&subj).expect("subscribe probe");
    sub.flush().expect("flush probe");
    await_::until(&format!("a probe on {subj} to cross"), || {
        let _ = pub_conn.publish(&subj, b"probe".to_vec());
        let _ = pub_conn.flush();
        match probe.next_msg(Duration::from_millis(50)) {
            Ok(_) => ("ok".to_string(), true),
            Err(e) => (e.to_string(), false),
        }
    });
}

pub fn settle_link(hub_conn: &Conn, leaf_conn: &Conn) {
    wait_interest(hub_conn, leaf_conn, "leaf");
    wait_interest(leaf_conn, hub_conn, "hub");
}

pub fn serve(nc: &Conn, host: &str) -> CallbackSubscription {
    answer_all(nc, host, |m| format!("ran {}", m.subject))
}

pub fn answer_all(
    nc: &Conn,
    host: &str,
    answer: impl Fn(&Msg) -> String + Send + Sync + 'static,
) -> CallbackSubscription {
    let sub = nc
        .serve(&subject_rpc(host, "*"), move |m| {
            let reply = answer(&m);
            let _ = m.respond(reply.into_bytes());
        })
        .expect("subscribe wildcard rpc");
    nc.flush().expect("flush wildcard rpc");
    sub
}

pub fn request_once(nc: &Conn, host: &str, op: &str) -> anyhow::Result<String> {
    let msg = nc.request(
        &subject_rpc(host, op),
        b"{}".to_vec(),
        Duration::from_secs(1),
    )?;
    Ok(String::from_utf8_lossy(&msg.data).into_owned())
}

pub fn request(nc: &Conn, host: &str, op: &str) -> anyhow::Result<String> {
    let mut data = String::new();
    let mut last_err: Option<anyhow::Error> = None;
    await_::poll(Duration::from_secs(5), || {
        match nc.request(
            &subject_rpc(host, op),
            b"{}".to_vec(),
            Duration::from_millis(200),
        ) {
            Ok(msg) => {
                data = String::from_utf8_lossy(&msg.data).into_owned();
                last_err = None;
                ("ok".to_string(), true)
            }
            Err(e) => {
                let s = e.to_string();
                last_err = Some(e);
                (s, false)
            }
        }
    });
    match last_err {
        None => Ok(data),
        Some(e) => Err(e),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordedReq {
    List(ListRequest),
    Status(StatusRequest),
    Capture(CaptureRequest),
    Send(SendRequest),
    Respond(RespondRequest),
    Deliver(RespondRequest),
    Keys(KeysRequest),
    Spawn(SpawnRequest),
    Friction(String),
    Logs(LogsRequest),
    Resume(ResumeRequest),
    /// A manage request, by its `sessions`.
    Manage(i64),
    State(StateRequest),
    Screen(ScreenRequest),
    Input(InputRequest),
}

pub const LAZY_DELAY: Duration = Duration::from_millis(200);

pub struct FakeRpc {
    got: Mutex<Vec<RecordedReq>>,
    /// Who called `list` and `send`, as each handler's context said.
    callers: Mutex<Vec<Option<Caller>>>,
    slow_started: (Mutex<bool>, Condvar),
}

impl FakeRpc {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            got: Mutex::new(Vec::new()),
            callers: Mutex::new(Vec::new()),
            slow_started: (Mutex::new(false), Condvar::new()),
        })
    }

    fn record(&self, r: RecordedReq) {
        self.got.lock().unwrap().push(r);
    }

    fn record_caller(&self, ctx: &Context) {
        self.callers.lock().unwrap().push(ctx.caller().cloned());
    }

    pub fn last(&self) -> Option<RecordedReq> {
        self.got.lock().unwrap().last().cloned()
    }

    /// The caller the last `list` or `send` handler saw (`None`: a context
    /// with no caller).
    pub fn last_caller(&self) -> Option<Caller> {
        self.callers.lock().unwrap().last().cloned().flatten()
    }

    pub fn wait_slow_started(&self) {
        let (lock, cvar) = &self.slow_started;
        let mut started = lock.lock().unwrap();
        while !*started {
            started = cvar.wait(started).unwrap();
        }
    }

    fn check(&self, ctx: &Context, agent: &str) -> anyhow::Result<()> {
        match agent {
            "ghost" => anyhow::bail!("agent \"ghost\" not found"),
            "slow" => {
                {
                    let (lock, cvar) = &self.slow_started;
                    *lock.lock().unwrap() = true;
                    cvar.notify_all();
                }
                let err = ctx.wait_done();
                Err(err.into())
            }
            "lazy" => {
                if let Some(err) = ctx.sleep_or_done(LAZY_DELAY) {
                    return Err(err.into());
                }
                Ok(())
            }
            "boom" => panic!("handler bug"),
            _ => Ok(()),
        }
    }
}

impl Handler for FakeRpc {
    fn list(&self, ctx: &Context, req: ListRequest) -> anyhow::Result<ListResponse> {
        self.record_caller(ctx);
        self.record(RecordedReq::List(req));
        Ok(ListResponse {
            agents: vec![AgentInfo {
                name: "worker".to_string(),
                session: "agent-worker".to_string(),
                backend: "claude".to_string(),
                ..Default::default()
            }],
            agent_binary: "/opt/rmux/agent".to_string(),
            ..Default::default()
        })
    }

    fn status(&self, ctx: &Context, req: StatusRequest) -> anyhow::Result<StatusResponse> {
        self.record(RecordedReq::Status(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(StatusResponse {
            status: "waiting".to_string(),
            source: "report".to_string(),
            tool: "Bash".to_string(),
            ..Default::default()
        })
    }

    fn capture(&self, ctx: &Context, req: CaptureRequest) -> anyhow::Result<CaptureResponse> {
        self.record(RecordedReq::Capture(req.clone()));
        self.check(ctx, &req.agent)?;
        // "oldhost" answers as a host that predates grid capture, ignoring `grid`: with `raw`,
        // termd's vt text (the program's escape sequences in it), else plain text. Others send
        // cells when asked, with a styled run and a run whose text carries controls a hostile
        // host might slip in.
        if req.agent == "oldhost" {
            let output = if req.raw {
                "a\x1b[3Cb\x1b]0;title\x07 \x1b[1mbold\x1b[0m\n"
            } else {
                "a   b bold\n"
            };
            return Ok(CaptureResponse {
                output: output.to_string(),
                grid: None,
            });
        }
        if req.grid {
            let grid = serde_json::from_value(serde_json::json!({
                "rows": 1, "cols": 80,
                "grid": [{"runs": [
                    {"text": format!("screen of {}", req.agent)},
                    {"text": " red", "fg": 1, "attrs": ["bold"]},
                    {"text": "\u{1b}[2J\u{7}x"}
                ]}],
                "cursor": {"row": 0, "col": 3, "visible": true}
            }))
            .unwrap();
            return Ok(CaptureResponse {
                output: String::new(),
                grid: Some(grid),
            });
        }
        Ok(CaptureResponse {
            output: format!("screen of {}", req.agent),
            grid: None,
        })
    }

    fn send(&self, ctx: &Context, req: SendRequest) -> anyhow::Result<Option<SendResponse>> {
        self.record_caller(ctx);
        self.record(RecordedReq::Send(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(Some(SendResponse {
            status: "idle".to_string(),
            typed: 1,
            ..Default::default()
        }))
    }

    fn respond(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Respond(req.clone()));
        self.check(ctx, &req.agent)
    }

    fn deliver(&self, ctx: &Context, req: RespondRequest) -> anyhow::Result<DeliverResponse> {
        self.record(RecordedReq::Deliver(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(DeliverResponse {
            typed: 2,
            ..Default::default()
        })
    }

    fn keys(&self, ctx: &Context, req: KeysRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Keys(req.clone()));
        self.check(ctx, &req.agent)
    }

    /// Types into any terminal but "ghost", which isn't there.
    fn keys_terminal(&self, _ctx: &Context, req: KeysRequest) -> anyhow::Result<KeysResponse> {
        self.record(RecordedReq::Keys(req.clone()));
        if req.terminal == "ghost" {
            return Ok(KeysResponse {
                typed: false,
                reason: KEYS_NO_TERMINAL.to_string(),
                ..Default::default()
            });
        }
        Ok(KeysResponse {
            typed: true,
            ..Default::default()
        })
    }

    fn spawn(&self, ctx: &Context, req: SpawnRequest) -> anyhow::Result<SpawnResponse> {
        self.record(RecordedReq::Spawn(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(SpawnResponse {
            name: req.agent.clone(),
            session: format!("agent-{}", req.agent),
            backend: req.backend,
            spawned_by: req.spawned_by,
            cwd: req.cwd,
            task_file: req.task_file,
            status: "idle".to_string(),
            ..Default::default()
        })
    }

    fn friction(&self, _ctx: &Context, req: FrictionRequest) -> anyhow::Result<FrictionResponse> {
        self.record(RecordedReq::Friction(req.action.clone()));
        Ok(FrictionResponse {
            entries: vec![FrictionEntry {
                host: "h1".to_string(),
                id: 34,
                uid: "h1-34".to_string(),
                status: "open".to_string(),
                summary: "trust \x1b]0;evil\x07prompt".to_string(),
                links: vec![FrictionRef {
                    host: "laptop".to_string(),
                    id: 4,
                    uid: "laptop-4".to_string(),
                }],
                ..Default::default()
            }],
            missing: vec![35],
            resolved: req.action == FRICTION_RESOLVE,
        })
    }

    fn logs(&self, ctx: &Context, req: LogsRequest) -> anyhow::Result<LogsResponse> {
        self.record(RecordedReq::Logs(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(LogsResponse {
            output: "12:04:31 say    \x1b]0;evil\x07hi\n".to_string(),
            hint: "printing \x1b[2Jterminal log".to_string(),
            truncated: 3,
            scrubbed: true,
        })
    }

    fn resume(&self, ctx: &Context, req: ResumeRequest) -> anyhow::Result<ResumeResponse> {
        self.record(RecordedReq::Resume(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(ResumeResponse {
            name: req.agent.clone(),
            session: format!("agent-{}", req.agent),
            backend: "claude".to_string(),
            session_id: "5f0c".to_string(),
            cwd: "/srv/project".to_string(),
            held: 2,
            status: "idle".to_string(),
            ..Default::default()
        })
    }

    /// Answers with the number of manage requests it has run so far (as
    /// `usage_pending`), so a test tells a reused reply from a new one.
    fn manage(
        &self,
        _ctx: &Context,
        req: agent_manage::Request,
    ) -> anyhow::Result<agent_manage::HostView> {
        self.record(RecordedReq::Manage(req.sessions));
        let runs = self
            .got
            .lock()
            .unwrap()
            .iter()
            .filter(|r| matches!(r, RecordedReq::Manage(_)))
            .count();
        Ok(agent_manage::HostView {
            usage_pending: runs as i64,
            ..Default::default()
        })
    }

    /// Has one key, "progress", whose value carries a terminal escape; asked
    /// for another key, it names the keys set.
    fn state(&self, ctx: &Context, req: StateRequest) -> anyhow::Result<StateResponse> {
        self.record(RecordedReq::State(req.clone()));
        self.check(ctx, &req.agent)?;
        if !req.key.is_empty() && req.key != "progress" {
            return Ok(StateResponse {
                keys: vec!["progress".to_string(), "\x1b]0;evil\x07x".to_string()],
                ..Default::default()
            });
        }
        Ok(StateResponse {
            entries: vec![StateEntryInfo {
                key: "progress".to_string(),
                value: "3/5 \x1b]0;evil\x07files\nnext line".to_string(),
                updated_at: Time::now(),
            }],
            redacted: vec!["progress".to_string()],
            ..Default::default()
        })
    }

    fn screen_open(&self, ctx: &Context, req: ScreenRequest) -> anyhow::Result<ScreenOpened> {
        self.record(RecordedReq::Screen(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(ScreenOpened {
            stream: "s1".to_string(),
            handle: 7,
            cols: 80,
            rows: 24,
            seq: 100,
        })
    }

    fn screen_next(&self, ctx: &Context, req: ScreenRequest) -> anyhow::Result<ScreenFrames> {
        self.record(RecordedReq::Screen(req.clone()));
        match req.stream.as_str() {
            "s1" => Ok(ScreenFrames {
                frames: fake_screen_frames(),
                seq: 123,
                lagged: true,
                closed: false,
            }),
            "big" => Ok(ScreenFrames {
                frames: (0..300_000u32).map(|i| (i % 251) as u8).collect(),
                seq: 9,
                closed: true,
                ..Default::default()
            }),
            "slow" => {
                self.check(ctx, "slow")?;
                Ok(ScreenFrames::default())
            }
            s => anyhow::bail!("no screen stream \"{s}\": it closed"),
        }
    }

    fn screen_close(&self, _ctx: &Context, req: ScreenRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Screen(req));
        Ok(())
    }

    fn input_open(&self, ctx: &Context, req: InputRequest) -> anyhow::Result<InputOpened> {
        self.record(RecordedReq::Input(req.clone()));
        self.check(ctx, &req.agent)?;
        Ok(InputOpened {
            session: "i1".to_string(),
            handle: 7,
            cols: 80,
            rows: 24,
        })
    }

    /// Writes each item's decoded size, and refuses a paste of "bad" as
    /// termd would (`unsafe_paste`); session "slow" waits until stopped.
    fn input_send(&self, ctx: &Context, req: InputRequest) -> anyhow::Result<InputSent> {
        self.record(RecordedReq::Input(req.clone()));
        if req.session == "slow" {
            self.check(ctx, "slow")?;
        }
        let mut sent = InputSent {
            seq: req.seq,
            ..Default::default()
        };
        for (i, it) in req.items.iter().enumerate() {
            if it.paste.as_deref() == Some("bad") {
                sent.failed = Some(InputFailed {
                    item: i,
                    code: "unsafe_paste".to_string(),
                    message: "a line break \x1b[31m".to_string(),
                });
                break;
            }
            sent.written.push(it.check()? as u64);
        }
        Ok(sent)
    }

    fn input_take(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req.clone()));
        if !req.force {
            anyhow::bail!("terminal \"t\" already has an owner: take it with force");
        }
        Ok(InputSize {
            cols: req.cols,
            rows: req.rows,
        })
    }

    fn input_resize(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req.clone()));
        Ok(InputSize {
            cols: req.cols,
            rows: req.rows,
        })
    }

    fn input_release(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<InputSize> {
        self.record(RecordedReq::Input(req));
        Ok(InputSize { cols: 80, rows: 24 })
    }

    fn input_close(&self, _ctx: &Context, req: InputRequest) -> anyhow::Result<()> {
        self.record(RecordedReq::Input(req));
        Ok(())
    }
}

/// What the fake's stream "s1" answers a `next` with: bytes of every value,
/// none of them valid UTF-8 or JSON, as termd frames are.
pub fn fake_screen_frames() -> Vec<u8> {
    let mut v = vec![0x10, 0, 0, 0, 0x83, 0, 0, 0, 7, 0, 0, 0];
    v.extend(0u8..=255);
    v.extend([0x1b, b'[', b'2', b'J', 0xff, 0xfe]);
    v
}

pub const TEST_HOST: &str = "hosta";

pub fn publish(nc: &Conn, agent: &str, status: &str) {
    publish_status(
        nc,
        &StatusEvent {
            host: TEST_HOST.to_string(),
            agent: agent.to_string(),
            status: status.to_string(),
            at: Time::now(),
            ..Default::default()
        },
    )
    .expect("publish status");
    nc.flush().expect("flush status");
}

struct SourceState {
    status: String,
    calls: usize,
    reported: String,
    reported_at: Time,
    sent_at: Time,
    turn_at: Time,
}

pub struct StatusSource {
    state: Mutex<SourceState>,
    on_first: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StatusSource {
    pub fn new(status: &str) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SourceState {
                status: status.to_string(),
                calls: 0,
                reported: String::new(),
                reported_at: Time::zero(),
                sent_at: Time::zero(),
                turn_at: Time::zero(),
            }),
            on_first: Mutex::new(None),
        })
    }

    pub fn set_on_first(&self, f: impl FnOnce() + Send + 'static) {
        *self.on_first.lock().unwrap() = Some(Box::new(f));
    }

    pub fn send(&self) {
        self.state.lock().unwrap().sent_at = Time::now();
    }

    pub fn start_turn(&self) {
        self.record("processing");
        let mut st = self.state.lock().unwrap();
        st.turn_at = st.reported_at;
    }

    pub fn set(&self, status: &str) {
        self.state.lock().unwrap().status = status.to_string();
    }

    pub fn record(&self, status: &str) {
        let mut st = self.state.lock().unwrap();
        st.status = status.to_string();
        st.reported = status.to_string();
        st.reported_at = Time::now();
    }

    pub fn reported_at(&self) -> Time {
        self.state.lock().unwrap().reported_at
    }

    pub fn call_count(&self) -> usize {
        self.state.lock().unwrap().calls
    }

    pub fn await_calls(&self, n: usize) {
        await_::poll(await_::TIMEOUT, || {
            let c = self.call_count();
            (c.to_string(), c >= n)
        });
    }

    pub fn current(&self) -> Observation {
        let (obs, first) = {
            let mut st = self.state.lock().unwrap();
            let obs = Observation {
                status: st.status.clone(),
                detail: String::new(),
                reported_status: st.reported.clone(),
                reported_at: st.reported_at,
                sent_at: st.sent_at,
                turn_at: st.turn_at,
            };
            st.calls += 1;
            (obs, st.calls == 1)
        };
        if first && let Some(cb) = self.on_first.lock().unwrap().take() {
            cb();
        }
        obs
    }
}

pub fn wait_opts<'a>(
    src: &'a Arc<StatusSource>,
    interval: Duration,
    statuses: &[&str],
) -> WaitOptions<'a> {
    let src_cl = Arc::clone(src);
    WaitOptions {
        host: TEST_HOST.to_string(),
        agent: "worker".to_string(),
        for_statuses: statuses.iter().map(|s| (*s).to_string()).collect(),
        fail_statuses: vec!["exited".to_string()],
        next: false,
        after: Time::zero(),
        current: Some(Box::new(move |_| Ok(src_cl.current()))),
        interval,
    }
}
