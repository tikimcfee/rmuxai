//! End-to-end tests for `InstallWatcher` (`docs/TASKS.md`, §8.3).
//!
//! Uses scratch source repositories and real `agent-busd` (`TestBus`) with zero
//! sleeps: every test synchronizes strictly on the watcher's condition-variable
//! progress counters and bus `flush`.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_bus::{
    AnswerProof, DEFAULT_RPC_TIMEOUT, FleetHost, FleetRequest, Handler, OP_FLEET, TaskAction,
    TaskConfigSetSourceRequest, TaskCreateRequest, TaskDetail, TaskInstallSource, TaskItem,
    TaskLandCheck, TaskRefInput, TaskReply, TaskRequest, TaskState, TaskUpdateRequest, serve_rpc,
    subject_alive, subject_rpc,
};
use agent_service::{AgentService, TaskCaller};
use agent_termd::{Ops, Session};
use tempfile::TempDir;

use super::{HostBuild, InstallWatcher, LocalBuildFn};
use crate::cli::task::{format_task_detail, format_task_table_with};
use crate::cli::testenv::{TestBus, TestEnv};

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .args(args)
        .output()
        .expect("running git in test");
    assert!(
        out.status.success(),
        "git {args:?} in {} failed:\nstdout: {}\nstderr: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

struct ScratchSource {
    _dir: TempDir,
    work: PathBuf,
    rev_old: String,
    rev_task: String,
    rev_new: String,
}

impl ScratchSource {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let bare = dir.path().join("published.git");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        git(&bare, &["init", "--bare", "-b", "main"]);
        git(&work, &["init", "-b", "main"]);
        git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);

        std::fs::write(work.join("file.txt"), "v1\n").unwrap();
        git(&work, &["add", "file.txt"]);
        git(&work, &["commit", "-m", "initial"]);
        let rev_old = git(&work, &["rev-parse", "HEAD"]);

        std::fs::write(work.join("file.txt"), "v2\n").unwrap();
        git(&work, &["add", "file.txt"]);
        git(&work, &["commit", "-m", "task change"]);
        let rev_task = git(&work, &["rev-parse", "HEAD"]);

        std::fs::write(work.join("file.txt"), "v3\n").unwrap();
        git(&work, &["add", "file.txt"]);
        git(&work, &["commit", "-m", "later change"]);
        let rev_new = git(&work, &["rev-parse", "HEAD"]);

        git(&work, &["push", "-u", "origin", "main"]);
        git(&work, &["remote", "set-head", "origin", "main"]);

        Self {
            _dir: dir,
            work,
            rev_old,
            rev_task,
            rev_new,
        }
    }
}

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

struct StoreHost {
    env: TestEnv,
    host: String,
}

impl StoreHost {
    fn on_bus(bus: &TestBus) -> Self {
        let mut env = TestEnv::new();
        env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        env.change_cfg(|c| {
            c.host = bus.host.clone();
            c.backend = "shell".into();
        });
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        env.ctx
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        Self {
            env,
            host: bus.host.clone(),
        }
    }

    fn svc(&self) -> &Arc<AgentService> {
        self.env.service()
    }

    fn person_caller(&self) -> TaskCaller {
        TaskCaller::local(&self.host, "", Some(AnswerProof::Person))
    }

    fn register_source(&self, source: &str, dir: &Path) {
        let reply = self
            .svc()
            .tasks(
                &self.person_caller(),
                TaskRequest::new(TaskAction::ConfigSetSource(TaskConfigSetSourceRequest {
                    source: source.to_string(),
                    dir: dir.display().to_string(),
                })),
            )
            .expect("registering source checkout");
        assert!(matches!(reply, TaskReply::Config(_)));
    }

    fn create_landed_task(
        &self,
        title: &str,
        source: &str,
        rev: &str,
        targets: &[&str],
    ) -> TaskItem {
        let caller = self.person_caller();
        let TaskReply::Item(created) = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                    title: title.to_string(),
                    source: source.to_string(),
                    target_hosts: targets.iter().map(|s| s.to_string()).collect(),
                    ..Default::default()
                })),
            )
            .unwrap()
        else {
            panic!("expected Item");
        };
        let _ = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Claim(agent_bus::TaskClaimRequest {
                    id: created.id.clone(),
                    as_owner: format!("lead@{}", self.host),
                    expected_version: None,
                })),
            )
            .unwrap();
        let _ = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: Some(TaskState::Review),
                    source_ref: Some(TaskRefInput {
                        source: source.to_string(),
                        line: "main".to_string(),
                        revision: rev.to_string(),
                        subject: "task change".to_string(),
                        published: true,
                        source_url: String::new(),
                    }),
                    ..Default::default()
                }))),
            )
            .unwrap();
        let _ = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: Some(TaskState::Green),
                    no_job: true,
                    note: "manual person green for test".to_string(),
                    ..Default::default()
                }))),
            )
            .unwrap();
        let TaskReply::Item(landed) = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: Some(TaskState::Landed),
                    land_check: Some(TaskLandCheck {
                        published_line: "origin/main".to_string(),
                        published_tip: rev.to_string(),
                    }),
                    ..Default::default()
                }))),
            )
            .unwrap()
        else {
            panic!("expected landed Item");
        };
        assert_eq!(landed.state, TaskState::Landed);
        landed
    }

    fn show(&self, id: &str) -> TaskDetail {
        let TaskReply::Detail(d) = self
            .svc()
            .tasks(
                &self.person_caller(),
                TaskRequest::new(TaskAction::Show { id: id.to_string() }),
            )
            .unwrap()
        else {
            panic!("expected Detail");
        };
        d
    }

    fn list_landed(&self) -> Vec<TaskItem> {
        let TaskReply::Items(items) = self
            .svc()
            .tasks(
                &self.person_caller(),
                TaskRequest::new(TaskAction::List(agent_bus::TaskListRequest {
                    state: Some(TaskState::Landed),
                    ..Default::default()
                })),
            )
            .unwrap()
        else {
            panic!("expected Items");
        };
        items
    }
}

/// Configurable peer `OP_FLEET` responder for testing `InstallWatcher` on `TestBus`.
struct PeerFleetHandler {
    host: String,
    build: Arc<Mutex<HostBuild>>,
}

impl Handler for PeerFleetHandler {
    fn list(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        unreachable!()
    }
    fn status(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        unreachable!()
    }
    fn capture(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        unreachable!()
    }
    fn send(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        unreachable!()
    }
    fn respond(&self, _: &agent_bus::Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
        unreachable!()
    }
    fn deliver(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        unreachable!()
    }
    fn keys(&self, _: &agent_bus::Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        unreachable!()
    }
    fn spawn(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        unreachable!()
    }
    fn friction(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        unreachable!()
    }
    fn logs(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        unreachable!()
    }
    fn resume(
        &self,
        _: &agent_bus::Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        unreachable!()
    }
    fn fleet(&self, _ctx: &agent_bus::Context, _req: FleetRequest) -> anyhow::Result<FleetHost> {
        let b = self.build.lock().unwrap().clone();
        Ok(FleetHost {
            host: self.host.clone(),
            build: b.build,
            build_revision: b.build_revision,
            local_changes: b.local_changes,
            reachable: true,
            ..Default::default()
        })
    }
}

fn capture_log() -> (Arc<Mutex<Vec<String>>>, crate::cli::bus_gone::Log) {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let b = Arc::clone(&buf);
    let log: crate::cli::bus_gone::Log = Arc::new(move |msg: &str| {
        b.lock().unwrap().push(msg.to_string());
    });
    (buf, log)
}

fn fixed_local_build(hb: HostBuild) -> LocalBuildFn {
    Arc::new(move || hb.clone())
}

#[test]
fn install_watcher_checks_own_host_build_at_start() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    // First: dirty local build at start must NOT satisfy installed and explains why in task show.
    let t_dirty = store.create_landed_task("Dirty local test", "rmuxai", &repo.rev_task, &["hub"]);
    let (_logs, log) = capture_log();
    let w_dirty = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild {
            build: format!("{}-dirty", &repo.rev_new[..7]),
            build_revision: repo.rev_new.clone(),
            local_changes: true,
        }),
    )
    .unwrap();
    assert!(
        w_dirty.wait_checks(1, WAIT_TIMEOUT),
        "startup check must finish"
    );
    assert_eq!(w_dirty.installs_recorded(), 0);
    assert_eq!(w_dirty.skips_recorded(), 1);
    let det_dirty = store.show(&t_dirty.id);
    assert_eq!(det_dirty.item.state, TaskState::Landed);
    assert!(det_dirty.installs.is_empty());
    let rendered = format_task_detail(&det_dirty);
    assert!(
        rendered.contains("hub: waiting (") && rendered.contains("local changes"),
        "task show should explain dirty local build skip:\n{rendered}"
    );
    w_dirty.stop();

    // Second: clean local build containing rev_task at start records fleet_build install
    // and transitions landed -> installed automatically.
    let (_logs2, log2) = capture_log();
    let w_clean = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log2,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild {
            build: repo.rev_new[..7].to_string(),
            build_revision: repo.rev_new.clone(),
            local_changes: false,
        }),
    )
    .unwrap();
    assert!(
        w_clean.wait_checks(1, WAIT_TIMEOUT),
        "clean startup check must finish"
    );
    assert_eq!(w_clean.installs_recorded(), 1);
    let det_clean = store.show(&t_dirty.id);
    assert_eq!(det_clean.item.state, TaskState::Installed);
    assert_eq!(det_clean.installs.len(), 1);
    assert_eq!(det_clean.installs[0].host, "hub");
    assert_eq!(det_clean.installs[0].build_revision, repo.rev_new);
    assert_eq!(det_clean.installs[0].source, TaskInstallSource::FleetBuild);
    assert!(det_clean.install_skips.is_empty());
    w_clean.stop();
}

#[test]
fn install_watcher_alive_up_records_install_refuses_dirty_and_uncontained_and_transitions_installed()
 {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    let item = store.create_landed_task(
        "Cross-host install",
        "rmuxai",
        &repo.rev_task,
        &["hub", "laptop"],
    );

    // Serve OP_FLEET for peer "laptop" on the same bus.
    let peer_build = Arc::new(Mutex::new(HostBuild {
        build: repo.rev_old[..7].to_string(),
        build_revision: repo.rev_old.clone(),
        local_changes: false,
    }));
    let peer_conn = bus.connect();
    let _peer_rpc = serve_rpc(
        &peer_conn,
        "laptop",
        Arc::new(PeerFleetHandler {
            host: "laptop".to_string(),
            build: Arc::clone(&peer_build),
        }),
        &[OP_FLEET],
    )
    .unwrap();
    peer_conn.flush().unwrap();

    // Start watcher: hub's own clean containing build is recorded immediately at start,
    // leaving laptop still waiting (1/2 waiting).
    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild {
            build: repo.rev_new[..7].to_string(),
            build_revision: repo.rev_new.clone(),
            local_changes: false,
        }),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));
    let after_start = store.show(&item.id);
    assert_eq!(after_start.item.state, TaskState::Landed);
    assert_eq!(after_start.installs.len(), 1);
    assert_eq!(after_start.installs[0].host, "hub");
    let landed_table = format_task_table_with(&store.list_landed(), true);
    assert!(
        landed_table.contains("1/2 waiting"),
        "landed list should report 1/2 waiting:\n{landed_table}"
    );

    // 1. laptop comes up running rev_old (does NOT contain rev_task) -> refused, stays landed.
    let mut alive1 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(2, WAIT_TIMEOUT));
    let det1 = store.show(&item.id);
    assert_eq!(det1.item.state, TaskState::Landed);
    assert_eq!(det1.installs.len(), 1);
    let shown1 = format_task_detail(&det1);
    assert!(
        shown1.contains("hub: installed ")
            && shown1.contains("laptop: waiting (")
            && shown1.contains("does not contain revision"),
        "task show should list hub installed and laptop waiting with uncontained reason:\n{shown1}"
    );

    // 2. laptop restarts (Alive down -> up) running rev_new WITH local changes -> refused.
    alive1.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(2, WAIT_TIMEOUT));
    *peer_build.lock().unwrap() = HostBuild {
        build: format!("{}-dirty", &repo.rev_new[..7]),
        build_revision: repo.rev_new.clone(),
        local_changes: true,
    };
    let mut alive2 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(3, WAIT_TIMEOUT));
    let det2 = store.show(&item.id);
    assert_eq!(det2.item.state, TaskState::Landed);
    assert_eq!(det2.installs.len(), 1);
    let shown2 = format_task_detail(&det2);
    assert!(
        shown2.contains("laptop: waiting (") && shown2.contains("local changes"),
        "task show should list laptop waiting due to local changes:\n{shown2}"
    );

    // 3. laptop restarts running clean rev_new (contains rev_task) -> recorded and landed -> installed!
    alive2.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(4, WAIT_TIMEOUT));
    *peer_build.lock().unwrap() = HostBuild {
        build: repo.rev_new[..7].to_string(),
        build_revision: repo.rev_new.clone(),
        local_changes: false,
    };
    let _alive3 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(4, WAIT_TIMEOUT));
    let det3 = store.show(&item.id);
    assert_eq!(det3.item.state, TaskState::Installed);
    assert_eq!(det3.installs.len(), 2);
    assert!(det3.install_skips.is_empty());
    let shown3 = format_task_detail(&det3);
    assert!(
        shown3.contains("hub: installed ")
            && shown3.contains("laptop: installed ")
            && !shown3.contains("waiting"),
        "task show should list both targets installed:\n{shown3}"
    );
    watcher.stop();
}

#[test]
fn install_watcher_no_registered_checkout_gives_no_auto_install_and_task_show_hint() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    // Intentionally do NOT register a checkout in task_meta.sources.
    let item = store.create_landed_task(
        "Unregistered checkout",
        "rmuxai",
        &repo.rev_task,
        &["hub", "laptop"],
    );

    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild {
            build: repo.rev_new[..7].to_string(),
            build_revision: repo.rev_new.clone(),
            local_changes: false,
        }),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));

    let peer_conn = bus.connect();
    let _alive = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(2, WAIT_TIMEOUT));

    assert_eq!(
        watcher.fleet_calls(),
        0,
        "watcher must not query OP_FLEET when no checkout is registered"
    );
    assert_eq!(watcher.installs_recorded(), 0);

    let detail = store.show(&item.id);
    assert_eq!(detail.item.state, TaskState::Landed);
    assert!(detail.installs.is_empty());
    assert!(detail.registered_source_dir.is_empty());
    let shown = format_task_detail(&detail);
    assert!(
        shown.contains("no checkout registered for rmuxai")
            && shown.contains("agent task config sources set rmuxai <dir>"),
        "task show should tell user how to register checkout:\n{shown}"
    );
    watcher.stop();
}

#[test]
fn install_watcher_skips_older_peer_without_build_revision_and_explains_in_task_show() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    let item = store.create_landed_task("Legacy peer", "rmuxai", &repo.rev_task, &["oldpeer"]);

    // Respond directly on rmux/oldpeer/rpc/fleet with an older peer's JSON that
    // omits the additive `build_revision` and `local_changes` fields.
    let peer_conn = bus.connect();
    let mut legacy_sub = peer_conn
        .serve(&subject_rpc("oldpeer", OP_FLEET), |msg| {
            let legacy_json = br#"{"data":{"host":"oldpeer","build":"c7253f9","reachable":true}}"#;
            let _ = msg.respond(legacy_json.to_vec());
        })
        .unwrap();
    peer_conn.flush().unwrap();

    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild::default()),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));

    let mut alive1 = peer_conn.declare_alive(&subject_alive("oldpeer")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(2, WAIT_TIMEOUT));
    assert_eq!(watcher.fleet_calls(), 1);
    assert_eq!(watcher.installs_recorded(), 0);
    assert_eq!(watcher.skips_recorded(), 1);

    let det = store.show(&item.id);
    assert_eq!(det.item.state, TaskState::Landed);
    assert!(det.installs.is_empty());
    let shown = format_task_detail(&det);
    assert!(
        shown.contains("oldpeer: waiting (")
            && shown.contains("c7253f9")
            && shown.contains("without full build_revision"),
        "task show should explain why older peer was skipped:\n{shown}"
    );
    let note_count_first = det.notes.len();

    // Reconnecting the same older peer must NOT spam a duplicate skip note.
    alive1.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(2, WAIT_TIMEOUT));
    let _alive2 = peer_conn.declare_alive(&subject_alive("oldpeer")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(3, WAIT_TIMEOUT));
    let det_again = store.show(&item.id);
    assert_eq!(
        det_again.notes.len(),
        note_count_first,
        "identical skip reason on reconnect must be deduplicated"
    );

    watcher.stop();
    let _ = legacy_sub.unsubscribe();
}

#[test]
fn install_watcher_start_or_log_logs_and_returns_none_on_closed_conn() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    let nc = bus.connect();
    nc.close();
    let (logs, log) = capture_log();
    let got = InstallWatcher::start_or_log(nc, Arc::clone(store.svc()), log);
    assert!(got.is_none());
    let logged = logs.lock().unwrap().join("\n");
    assert!(
        logged.contains("install watcher failed to start"),
        "expected startup error log, got: {logged}"
    );
}
