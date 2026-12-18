//! What the CLI's unit tests share (Go: setupStore in history_test.go,
//! setupCLI, createLiveAgent, serveAs and forbidBus in remote_test.go, and
//! TestMain's isolation in main_test.go): a Ctx with a config and store of its
//! own under /var/tmp, on host "local"; with with_termd, a termd client in a
//! namespace of the test's own, in the private socket directory
//! agent_termd::testing keeps for this test binary; and with serve_as, a
//! throwaway bus (the agent-busd installed on this machine) serving this Ctx's
//! service as another host.
//!
//! Rule 9: nothing here touches the live system. isolate() (every setup
//! calls it first) points HOME and CLAUDE_CONFIG_DIR at a temp dir, puts
//! stand-ins for `claude` and `agy` (`exec cat`) first on PATH, sets TZ=UTC
//! (Go's TestMain), and unsets AGENT_NAME and AGENT_HOST, before any termd
//! daemon starts (it inherits that environment). So a test that launches the
//! claude backend in a test session runs `cat`, not Claude Code.
//!
//! The Go tests run one at a time, swapping package globals; these run in
//! parallel, each with a Ctx, store and termd namespace of its own, so session
//! names (rpc-cli-worker) can stay fixed.

#![allow(dead_code)]

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Once, OnceLock};

use agent_base::config::Config;
use agent_bus::{Conn, Daemon, RpcServer};
use agent_service::{AGENT_STATUS_WAITING, StatusReport};
use agent_store::{Agent, Store, Time};
use agent_termd::testing::{self, SharedGuard, TestClient};
use agent_termd::{Ops, Session};

/// A termd that isn't there: unit tests that need the service (for bus ops or
/// task/friction RPCs) without spawning terminals.
pub struct NoTerm;

fn no_term<T>() -> anyhow::Result<T> {
    anyhow::bail!("no termd in this test")
}

impl Ops for NoTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> anyhow::Result<()> {
        no_term()
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        no_term()
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        no_term()
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        no_term()
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        no_term()
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        no_term()
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        no_term()
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        no_term()
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        no_term()
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        no_term()
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        no_term()
    }
    /// No termd runs, so no terminals: the caller walk finishes, finding none
    /// (an error would make every caller unverified).
    fn pane_pids(&self) -> anyhow::Result<HashMap<i32, String>> {
        Ok(HashMap::new())
    }
}

use super::remote_ops::bus_handler;
use super::root::{Ctx, SharedBuf};

pub struct TestEnv {
    pub ctx: Ctx,
    pub out: SharedBuf,
    pub err: SharedBuf,
    pub cfg: Config,
    /// The test bus serve_as started, and what it serves.
    rpc: Vec<RpcServer>,
    bus: Option<TestBus>,
    /// Set when forbid_bus is on and a command dialed the bus.
    dialed_forbidden: Arc<AtomicBool>,
    // Dropped in this order: the client stops its namespace's daemon while the
    // socket dir's guard is still held.
    termd: Option<(TestClient, Guard)>,
    /// Held by an env that reads HOME or PATH (reads_env), so a test
    /// changing them (set_env, which takes the lock for writing) waits.
    env_read: Option<SharedGuard>,
    /// Held by an env that sets environment variables and needs no termd
    /// (sets_env).
    env_write: Option<testing::EnvGuard>,
    pub dir: tempfile::TempDir,
}

/// Which termd socket dir an env holds: the shared one (tests run side by
/// side), or one of its own, holding the environment lock (set_env).
enum Guard {
    Shared(#[allow(dead_code)] SharedGuard),
    Private(testing::TestServer),
}

/// A config with everything under dir, as setupCLI's: session names start
/// "rpc-cli-", host "local".
pub fn test_config(dir: &Path) -> Config {
    let p = |name: &str| dir.join(name).to_string_lossy().into_owned();
    Config {
        database_path: p("rmuxai.db"),
        log_dir: p("logs"),
        state_dir: p("state"),
        session_prefix: "rpc-cli-".to_string(),
        termd_namespace: agent_base::config::DEFAULT_TERMD_NAMESPACE.to_string(),
        default_scrollback: 100,
        // The stand-in CLIs (`exec cat`) are ready at once.
        startup_delay: std::time::Duration::ZERO,
        host: "local".to_string(),
        ..Default::default()
    }
}

/// macOS's `sockaddr_un.sun_path` limit (104 bytes minus NUL).
const MAX_SOCKET_PATH: usize = 103;

/// A temp dir under the default temp dir, of mode 0700 whatever the umask (macOS's is 022):
/// agent-busd refuses a bus dir that group or others can reach. It is named by its resolved path:
/// macOS's /var is a link to /private/var, and the agent names files by their resolved paths, so
/// a test that compares them starts from one (as on Linux, where /tmp is no link).
pub fn temp_dir(prefix: &str) -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    tempfile::Builder::new()
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(std::fs::canonicalize(std::env::temp_dir()).expect("temp_dir"))
        .expect("temp dir")
}

/// Like [`temp_dir`], asserting that `dir.join(rel_sock)` fits within macOS's
/// 103-byte Unix socket path limit so a long prefix fails clearly here rather
/// than with a bind error on macOS.
pub fn socket_temp_dir(prefix: &str, rel_sock: &str) -> tempfile::TempDir {
    let dir = temp_dir(prefix);
    let sample = dir.path().join(rel_sock);
    let len = sample.as_os_str().len();
    assert!(
        len <= MAX_SOCKET_PATH,
        "socket path {} is {len} bytes, over the {MAX_SOCKET_PATH}-byte sun_path limit",
        sample.display()
    );
    dir
}

/// The stand-in home, Claude config dir, and bin dir of this test process.
pub struct Isolation {
    pub home: PathBuf,
    pub claude_config_dir: PathBuf,
    pub bin: PathBuf,
    /// The `agent-busd` binary for tests, found before HOME and PATH moved
    /// (`agent_bus::installed_busd`).
    busd: Option<PathBuf>,
}

static ISOLATION: OnceLock<Isolation> = OnceLock::new();
static ISOLATE: Once = Once::new();
static ROOT: OnceLock<PathBuf> = OnceLock::new();

extern "C" fn remove_root() {
    if let Some(root) = ROOT.get() {
        let _ = std::fs::remove_dir_all(root);
    }
}

/// Isolates this test process from the live system (see the module comment).
pub fn isolate() -> &'static Isolation {
    ISOLATE.call_once(|| {
        let root = temp_dir("agent-cli-iso-").keep();
        let _ = ROOT.set(root.clone());
        // SAFETY: registering a plain extern "C" function.
        unsafe {
            libc::atexit(remove_root);
        }
        let home = root.join("home");
        let claude_config_dir = root.join("claude");
        let bin = root.join("bin");
        for d in [&home, &claude_config_dir.join("sessions"), &bin] {
            std::fs::create_dir_all(d).unwrap();
        }
        for cli in ["claude", "agy"] {
            let p = bin.join(cli);
            // A CLI that takes what is typed and does nothing with it.
            std::fs::write(&p, "#!/bin/sh\nexec cat\n").unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        // Found before HOME moves (it may be found under the real home).
        let termd_bin = agent_termd::daemon_binary("").ok();
        let busd = agent_bus::installed_busd();
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        // Holds the environment lock while it changes the environment for good.
        let _lock = testing::EnvGuard::lock();
        // SAFETY: under the exclusive environment lock; tests that read the
        // environment take the shared one (testing::require) or run after this.
        unsafe {
            if let Some(b) = &termd_bin {
                std::env::set_var("G3D_TERMD_BIN", b);
            }
            std::env::set_var("HOME", &home);
            std::env::set_var("CLAUDE_CONFIG_DIR", &claude_config_dir);
            std::env::set_var("PATH", path);
            std::env::set_var("TZ", "UTC");
            std::env::remove_var("AGENT_NAME");
            std::env::remove_var("AGENT_HOST");
            std::env::remove_var("AI_AGENT");
            std::env::remove_var("CLAUDECODE");
            std::env::remove_var("ANTIGRAVITY_AGENT");
            std::env::remove_var("RMUXAI_TERMD_NS");
            std::env::remove_var("G3D_BIN");
            // The index's configuration and query log follow HOME (under
            // the temp dir), never a person's own: no store, config or log
            // of theirs steers or receives a test's commands.
            for k in [
                "XDG_CONFIG_HOME",
                "XDG_DATA_HOME",
                "AGENT_INDEX_CONFIG",
                "AGENT_INDEX_STORE",
            ] {
                std::env::remove_var(k);
            }
        }
        let _ = ISOLATION.set(Isolation {
            home,
            claude_config_dir,
            bin,
            busd,
        });
    });
    ISOLATION.get().expect("isolated")
}

/// The `agent-busd` binary for tests, found before HOME and PATH moved: None
/// (skip the test) when there is none.
pub fn busd_binary() -> Option<PathBuf> {
    isolate().busd.clone()
}

/// A single-host bus with its own identity, in its own bus dir.
pub struct TestBus {
    pub host: String,
    pub dir: tempfile::TempDir,
    pub daemon: Daemon,
    pub conn: Conn,
}

impl TestBus {
    /// None when no agent-busd is installed here.
    pub fn start() -> Option<TestBus> {
        TestBus::start_as("test")
    }

    /// start, the bus's host named `host` (a test env's own, "local", say).
    pub fn start_as(host: &str) -> Option<TestBus> {
        let bin = busd_binary()?;
        let dir = socket_temp_dir("ab-", "bus.sock");
        let host = host.to_string();
        agent_bus::init_identity(dir.path(), &host).expect("bus identity");
        let daemon = agent_bus::start_daemon(agent_bus::DaemonConfig {
            dir: dir.path().to_path_buf(),
            host: host.clone(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(bin),
        })
        .expect("starting the test bus");
        let conn = agent_bus::connect_local(dir.path(), &host).expect("connecting to the test bus");
        Some(TestBus {
            host,
            dir,
            daemon,
            conn,
        })
    }

    /// Another client session of the test bus.
    pub fn connect(&self) -> Conn {
        agent_bus::connect_local(self.dir.path(), &self.host).expect("connecting to the test bus")
    }
}

/// Hosts' buses linked as hosts' are: a hub listening on 127.0.0.1, and a bus
/// per leaf, each with an identity of its own, linked to the hub over TLS. So
/// each host's clients call as that host, and the buses verify it, as on
/// separate machines.
pub struct TestNet {
    pub hub: TestBus,
    pub leaves: Vec<TestBus>,
}

impl TestNet {
    /// None when no agent-busd is installed here. `also_trusted` are hosts
    /// the hub trusts that never link (a host that's gone, say): calls to
    /// them pass the hub's list and find nothing.
    pub fn start(hub: &str, leaves: &[&str], also_trusted: &[&str]) -> Option<TestNet> {
        let bin = busd_binary()?;
        let ident = |host: &str| {
            let dir = socket_temp_dir("ab-", "bus.sock");
            let id = agent_bus::init_identity(dir.path(), host).expect("bus identity");
            (dir, id)
        };
        let (hub_dir, hub_id) = ident(hub);
        let leaf_ids: Vec<_> = leaves.iter().map(|l| ident(l)).collect();
        for (_, id) in &leaf_ids {
            agent_bus::trust_peer(hub_dir.path(), id.public_bundle("")).expect("trusting a leaf");
        }
        for host in also_trusted {
            let (_dir, id) = ident(host);
            agent_bus::trust_peer(hub_dir.path(), id.public_bundle("")).expect("trusting a host");
        }
        let start = |dir: &tempfile::TempDir, host: &str, listen: &str| {
            agent_bus::start_daemon(agent_bus::DaemonConfig {
                dir: dir.path().to_path_buf(),
                host: host.to_string(),
                leaf_listen: listen.to_string(),
                remote_ops: None,
                busd_path: Some(bin.clone()),
            })
            .unwrap_or_else(|e| panic!("starting {host}'s test bus: {e}"))
        };
        let hub_daemon = start(&hub_dir, hub, "127.0.0.1:-1");
        let url = format!("tls://{}", hub_daemon.leaf_addr());
        let mut leaf_buses = Vec::new();
        for ((dir, _), name) in leaf_ids.into_iter().zip(leaves) {
            agent_bus::trust_peer(dir.path(), hub_id.public_bundle(&url))
                .expect("trusting the hub");
            let daemon = start(&dir, name, "");
            let conn = agent_bus::connect_local(dir.path(), name).expect("connecting a leaf bus");
            leaf_buses.push(TestBus {
                host: name.to_string(),
                dir,
                daemon,
                conn,
            });
        }
        let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while hub_daemon.linked_peers() < leaves.len() {
            assert!(
                std::time::Instant::now() < end,
                "the test buses never linked: {} of {}",
                hub_daemon.linked_peers(),
                leaves.len()
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        let conn = agent_bus::connect_local(hub_dir.path(), hub).expect("connecting the hub bus");
        Some(TestNet {
            hub: TestBus {
                host: hub.to_string(),
                dir: hub_dir,
                daemon: hub_daemon,
                conn,
            },
            leaves: leaf_buses,
        })
    }

    /// The bus of leaf `name`.
    pub fn leaf(&self, name: &str) -> &TestBus {
        self.leaves
            .iter()
            .find(|b| b.host == name)
            .unwrap_or_else(|| panic!("no leaf bus {name}"))
    }
}

/// Waits (up to 20s) until `from`'s clients reach `op` on `host`: a host's
/// queryables reach the others a moment after it serves them.
pub fn wait_reachable(from: &TestBus, host: &str, op: &str) {
    let client = agent_bus::RpcClient::new(from.connect(), std::time::Duration::from_secs(2));
    let ctx = agent_bus::Context::background();
    let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        // Any answer, an error reply included, means the op is reached.
        let err = client
            .fleet(&ctx, host, agent_bus::FleetRequest { report: false })
            .err();
        match err {
            Some(e) if agent_bus::is_unanswered(&e) => {}
            _ => return,
        }
        assert!(
            std::time::Instant::now() < end,
            "{} never reached {op} on {host}",
            from.host
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

/// Skips (returns from) a test that needs g3d-termd when there is none, as
/// Go's termdtest.Require skips.
#[macro_export]
macro_rules! require_termd {
    () => {
        if !$crate::cli::testenv::termd_available() {
            eprintln!("skipping: g3d-termd not available");
            return;
        }
    };
}

/// Whether a g3d-termd binary is here to run the termd tests.
pub fn termd_available() -> bool {
    isolate();
    testing::available()
}

static NS: AtomicUsize = AtomicUsize::new(0);

impl TestEnv {
    /// A config and an open store, and no termd (Go: setupStore). Isolated
    /// first, like every setup: a command that reads HOME (the index's
    /// configuration and query log) never reads or writes the person's own.
    pub fn new() -> TestEnv {
        isolate();
        let dir = socket_temp_dir("ac-", "index-watch.sock");
        let cfg = test_config(dir.path());
        let store = Store::open(&cfg.database_path).expect("opening the test store");
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let mut ctx = Ctx::new(out.writer(), err.writer());
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_cfg(cfg.clone());
        ctx.set_store(Arc::new(store));
        TestEnv {
            ctx,
            out,
            err,
            cfg,
            rpc: Vec::new(),
            bus: None,
            dialed_forbidden: Arc::new(AtomicBool::new(false)),
            termd: None,
            env_read: None,
            env_write: None,
            dir,
        }
    }

    /// new, holding the environment lock for reading until it drops: for a
    /// test whose commands read HOME or PATH (where CLIs are, plan limits),
    /// which a with_termd_private test's set_env would otherwise change
    /// under it.
    pub fn reads_env() -> TestEnv {
        let mut env = TestEnv::new();
        env.env_read = Some(testing::init());
        env
    }

    /// new, holding the environment lock for writing until it drops, and with
    /// no termd (NoTerm): for a test that sets environment variables
    /// (set_env) and runs no terminal.
    pub fn sets_env() -> TestEnv {
        let mut env = TestEnv::new();
        env.env_write = Some(testing::EnvGuard::lock());
        env.ctx.set_termd(Arc::new(NoTerm));
        env
    }

    /// new, isolated (isolate()), with a termd client for a namespace of this
    /// test's own (Go: setupCLI's termdtest.Require and termd.NewClient), the
    /// built-in backends, and the service over them (ctx.service()).
    pub fn with_termd() -> TestEnv {
        isolate();
        let guard = testing::require();
        TestEnv::termd_env(Guard::Shared(guard))
    }

    /// with_termd, alone in a termd socket dir of its own and holding the
    /// environment lock, for a test that sets environment variables (Go:
    /// t.Setenv): env.set_env, restored when the env drops. It runs while no
    /// with_termd test does.
    pub fn with_termd_private() -> TestEnv {
        isolate();
        let server = testing::setup();
        agent_termd::check_test_server().expect("a private termd dir");
        TestEnv::termd_env(Guard::Private(server))
    }

    /// setup_cli on with_termd_private (Go: setupCLI in a test that calls
    /// t.Setenv).
    pub fn setup_cli_private() -> TestEnv {
        let env = TestEnv::with_termd_private();
        env.add_worker();
        env
    }

    /// Sets an environment variable until the env drops (Go: t.Setenv; ""
    /// unsets it). Only in a with_termd_private or sets_env env.
    pub fn set_env(&mut self, key: &str, value: impl AsRef<std::ffi::OsStr>) {
        match (&mut self.termd, &mut self.env_write) {
            (Some((_, Guard::Private(s))), _) => s.env().set(key, value),
            (_, Some(vars)) => vars.set(key, value),
            _ => panic!("set_env needs TestEnv::with_termd_private or sets_env"),
        }
    }

    fn termd_env(guard: Guard) -> TestEnv {
        let ns = format!(
            "cli-{}-{}",
            std::process::id(),
            NS.fetch_add(1, Ordering::Relaxed)
        );
        let mut env = TestEnv::new();
        env.cfg.termd_namespace = ns.clone();
        cfg_dirs(&env.cfg);
        let client = agent_termd::Client::new(agent_termd::Options {
            namespace: ns.clone(),
            ..Default::default()
        })
        .expect("a termd client in the test socket dir");
        env.ctx = {
            let mut ctx = Ctx::new(env.out.writer(), env.err.writer());
            ctx.base_cfg = Some(env.cfg.clone());
            ctx.set_cfg(env.cfg.clone());
            ctx.set_store(Arc::clone(env.ctx.store().expect("the test store")));
            ctx.set_termd(Arc::new(client));
            ctx
        };
        env.termd = Some((testing::new_test_client(&ns), guard));
        env
    }

    /// Go: setupCLI: with_termd, and one agent, "worker" (session
    /// rpc-cli-worker, backend claude, created 2026-10-01 09:30 UTC), live in
    /// a bare shell and waiting on a Bash permission prompt.
    pub fn setup_cli() -> TestEnv {
        let env = TestEnv::with_termd();
        env.add_worker();
        env
    }

    fn add_worker(&self) {
        let env = self;
        env.create_live_agent(&Agent {
            name: "worker".into(),
            session_name: "rpc-cli-worker".into(),
            backend: "claude".into(),
            created_at: Time::date_utc(2026, 10, 1, 9, 30, 0, 0),
            ..Default::default()
        });
        env.service()
            .report(
                "worker",
                StatusReport {
                    status: AGENT_STATUS_WAITING,
                    detail: "permission: Bash: ls".into(),
                    tool: "Bash".into(),
                    ..Default::default()
                },
            )
            .expect("reporting worker's prompt");
    }

    /// Records agent with a termd session of its own (a bare shell): status
    /// calls an agent with no session ended (gone), whatever it last
    /// reported (Go: createLiveAgent). The session goes with the namespace.
    pub fn create_live_agent(&self, agent: &Agent) {
        self.termd_ops()
            .create_session(&agent.session_name, &HashMap::new())
            .expect("creating the agent's session");
        let mut agent = agent.clone();
        if agent.namespace.is_empty() {
            agent.namespace = self.cfg.termd_namespace.clone();
        }
        self.store()
            .create_agent(&agent)
            .expect("recording the agent");
    }

    pub fn store(&self) -> &Store {
        self.ctx.store().expect("the test store")
    }

    pub fn service(&self) -> &Arc<agent_service::AgentService> {
        self.ctx.service().expect("the test service")
    }

    pub fn termd_ops(&self) -> &Arc<dyn agent_termd::Ops> {
        self.ctx.termd().expect("the test termd client")
    }

    /// Event-driven wait until `capture(session, lines)` satisfies `pred`,
    /// woken by `g3d-termd` output frames (zero sleeps).
    pub fn wait_screen(&self, session: &str, lines: i32, pred: impl FnMut(&str) -> bool) -> String {
        let (client, _) = self.termd.as_ref().expect("TestEnv has no termd");
        client
            .wait_screen(session, lines, std::time::Duration::from_secs(20), pred)
            .expect("waiting for screen output")
    }

    /// Runs a command line (the words after "agent") on this env's Ctx, as
    /// the CLI would (setup included: change the config through
    /// ctx.base_cfg), and returns its stdout and result (Go: stdout(t, func()
    /// { return runX(xCmd, args) })). It writes no command-log row.
    pub fn run(&mut self, words: &[&str]) -> (String, anyhow::Result<()>) {
        self.out.clear();
        let res = super::root::run_words(&mut self.ctx, words);
        (self.take_out(), res)
    }

    /// The command's stdout so far, emptied.
    pub fn take_out(&self) -> String {
        let s = self.out.contents();
        self.out.clear();
        s
    }

    /// The command's stderr (hints, notices) so far, emptied (Go: hints).
    pub fn take_err(&self) -> String {
        let s = self.err.contents();
        self.err.clear();
        s
    }

    /// Makes the bus look absent: bus_connect returns ErrNoBus.
    pub fn no_bus(&self) {
        self.ctx.set_bus_connect(|| Err(agent_bus::ErrNoBus.into()));
    }

    /// Fails the test (when the env drops) if a command dials the bus (Go:
    /// forbidBus).
    pub fn forbid_bus(&self) {
        let dialed = Arc::clone(&self.dialed_forbidden);
        self.ctx.set_bus_connect(move || {
            dialed.store(true, Ordering::Relaxed);
            Err(agent_bus::ErrNoBus.into())
        });
    }

    /// Whether a command dialed the bus since forbid_bus.
    pub fn dialed_forbidden(&self) -> bool {
        self.dialed_forbidden.load(Ordering::Relaxed)
    }

    /// Serves the CLI's own service as host "h1" (the default ops: every
    /// one), and makes bus_connect reach it, so "worker@h1" is the same
    /// agent as local "worker". It returns a counter of bus connections, or
    /// None (skip the test) when agent-busd can't be built (Go: serveAsH1).
    pub fn serve_as_h1(&mut self) -> Option<Arc<AtomicUsize>> {
        self.serve_as("h1", agent_bus::DEFAULT_REMOTE_OPS)
    }

    /// The default remote ops without the ones named: what a host serves
    /// once its --remote-ops narrows the list.
    pub fn ops_without(without: &[&str]) -> Vec<&'static str> {
        agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .copied()
            .filter(|op| !without.contains(op))
            .collect()
    }

    /// serve_as_h1 serving only ops (Go: serveAsH1With).
    pub fn serve_as_h1_with(&mut self, ops: &[&str]) -> Option<Arc<AtomicUsize>> {
        self.serve_as("h1", ops)
    }

    /// Serves ops as host over a test bus with this Ctx's service (and the
    /// CLI's logs and resume: bus_handler), and points the CLI at that bus
    /// (Go: serveAs).
    pub fn serve_as(&mut self, host: &str, ops: &[&str]) -> Option<Arc<AtomicUsize>> {
        let handler = Arc::new(bus_handler(&self.ctx).expect("the bus handler"));
        self.serve_handler(host, handler, ops)
    }

    /// A service over this env's store, termd and backends, with this env's
    /// config changed by f (Go tests changing cfg after setupCLI, say
    /// cfg.AgentBinary).
    pub fn service_with(&self, f: impl FnOnce(&mut Config)) -> Arc<agent_service::AgentService> {
        let mut cfg = self.ctx.cfg().clone();
        f(&mut cfg);
        Arc::new(agent_service::AgentService::new(
            cfg,
            Arc::clone(self.ctx.store().expect("the test store")),
            Arc::clone(self.termd_ops()),
            Arc::clone(self.ctx.backends()),
            agent_buildinfo::id(),
        ))
    }

    /// Serves svc's ops as host, in place of whatever this env served
    /// before (Go: serveAs(t, host, svc, ops)).
    pub fn serve_svc_as(
        &mut self,
        host: &str,
        svc: Arc<agent_service::AgentService>,
        ops: &[&str],
    ) -> Option<Arc<AtomicUsize>> {
        self.rpc.clear();
        let handler =
            Arc::new(super::remote_ops::bus_handler_with(&self.ctx, svc).expect("the bus handler"));
        self.serve_handler(host, handler, ops)
    }

    /// Records execs instead of making them (exec_into), finds every program
    /// named without a path at /usr/bin/<name>, and says stdin is a terminal
    /// (Go: stubExec). It returns the calls.
    pub fn stub_exec(&mut self) -> Arc<std::sync::Mutex<Vec<super::exec::ExecCall>>> {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        self.ctx.exec_calls = Some(Arc::clone(&calls));
        self.ctx.attach_terminal = Some(true);
        calls
    }

    /// serve_as with a handler of the test's own.
    pub fn serve_handler(
        &mut self,
        host: &str,
        handler: Arc<dyn agent_bus::Handler>,
        ops: &[&str],
    ) -> Option<Arc<AtomicUsize>> {
        if self.bus.is_none() {
            // Named for this env's host: its CLI calls as that host, which
            // the bus verifies, as a host's own bus does.
            let host = self.ctx.cfg().host.clone();
            self.bus = Some(TestBus::start_as(&host)?);
        }
        let bus = self.bus.as_ref().expect("started above");
        let server = agent_bus::serve_rpc(&bus.conn, host, handler, ops).expect("ServeRPC");
        self.rpc.push(server);
        let dials = Arc::new(AtomicUsize::new(0));
        let (d, dir, bus_host) = (
            Arc::clone(&dials),
            bus.dir.path().to_path_buf(),
            bus.host.clone(),
        );
        self.ctx.set_bus_connect(move || {
            d.fetch_add(1, Ordering::Relaxed);
            agent_bus::connect_local(&dir, &bus_host)
        });
        Some(dials)
    }

    /// Makes `bus` the one serve_as serves on (a TestNet's), instead of a
    /// bus of its own.
    pub fn use_bus(&mut self, bus: TestBus) {
        self.bus = Some(bus);
    }

    /// The test bus serve_as started, if it did.
    pub fn bus(&self) -> Option<&TestBus> {
        self.bus.as_ref()
    }

    /// Stops serving what serve_as served: the bus stays, and no host
    /// answers there.
    pub fn stop_serving(&mut self) {
        self.rpc.clear();
    }
}

/// A command's Args, parsed from the words after its path as the command
/// line would ("spawn", &["x@hub", "--resume", "3f"]): for a test that calls
/// a run fn directly, as the Go tests set flag variables.
pub fn parse_args<A: clap::FromArgMatches>(path: &str, words: &[&str]) -> A {
    let cmd = super::root::command(path);
    let rest: Vec<String> = words.iter().map(|s| s.to_string()).collect();
    let m = super::root::parse_flags(&cmd, &rest).expect("the test's flags parse");
    A::from_arg_matches(&m).expect("the test's flags make Args")
}

impl TestEnv {
    /// Changes the config the commands see (Go: cfg.X = ... after
    /// setupCLI); the service keeps its own.
    pub fn change_cfg(&mut self, f: impl FnOnce(&mut Config)) {
        let mut cfg = self.ctx.cfg().clone();
        f(&mut cfg);
        self.cfg = cfg.clone();
        self.ctx.base_cfg = Some(cfg.clone());
        self.ctx.replace_cfg(cfg);
    }
}

/// Makes this test's commands run, as far as caller_agent can tell, in a
/// process under pid (a pane's process, say) (Go: standUnder). Passing `None`
/// restores the real process tree.
pub fn stand_under(env: &TestEnv, pid: Option<i32>) {
    match pid {
        Some(pid) => env
            .ctx
            .set_caller_chain(move || Ok(vec![std::process::id() as i32, pid])),
        None => env
            .ctx
            .set_caller_chain(|| agent_base::util::proc_ancestors(std::process::id() as i32)),
    }
}

/// Creates the config's directories (Go: setup's EnsureDirs).
fn cfg_dirs(cfg: &Config) {
    cfg.ensure_dirs().expect("creating the test dirs");
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if self.dialed_forbidden() && !std::thread::panicking() {
            panic!("local command dialed the bus");
        }
    }
}

/// Skips (returns from) a test when no test bus can be had:
/// `let dials = require_bus!(env.serve_as_h1());`.
#[macro_export]
macro_rules! require_bus {
    ($e:expr) => {
        match $e {
            Some(v) => v,
            None => {
                eprintln!(
                    "skipping: no agent-busd binary (run `cargo build -p agent-busd` or `make test`)"
                );
                return;
            }
        }
    };
}
