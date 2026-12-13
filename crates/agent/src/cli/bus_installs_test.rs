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
    subject_alive, subject_rpc_any_caller,
};
use agent_service::{AgentService, TaskCaller};
use agent_termd::{Ops, Session};
use tempfile::TempDir;

use super::{HostBuild, InstallWatcher, LocalBuildFn, run_install_check_once};
use crate::cli::task::{format_task_config, format_task_detail, format_task_table_with};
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
                    source_ref: Some(TaskRefInput {
                        source: source.to_string(),
                        line: "main".to_string(),
                        revision: rev.to_string(),
                        subject: "task change".to_string(),
                        published: true,
                        source_url: "github.com/example/rmuxai".to_string(),
                    }),
                    ..Default::default()
                }))),
            )
            .unwrap();
        // Schema v3: a task lands by moving to done with a verified landing
        // ("contained": the head revision itself is the landed revision).
        let TaskReply::Item(landed) = self
            .svc()
            .tasks(
                &caller,
                TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: Some(TaskState::Done),
                    land_check: Some(TaskLandCheck {
                        published_line: "origin/main".to_string(),
                        published_tip: rev.to_string(),
                        source_url: "github.com/example/rmuxai".to_string(),
                        match_kind: agent_bus::LAND_MATCH_CONTAINED.to_string(),
                        landed_revision: rev.to_string(),
                        ..Default::default()
                    }),
                    resolution: Some(format!("landed {title} in the install test")),
                    ..Default::default()
                }))),
            )
            .unwrap()
        else {
            panic!("expected landed Item");
        };
        assert_eq!(landed.state, TaskState::Done);
        assert_eq!(landed.landed_rev, rev);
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
                    state: Some(TaskState::Done),
                    all: true,
                    ..Default::default()
                })),
            )
            .unwrap()
        else {
            panic!("expected Items");
        };
        items
            .into_iter()
            .filter(|it| !it.landed_rev.is_empty())
            .collect()
    }

    /// Asserts `id` is done and landed and every target host has installed:
    /// recording installs never moves state (there is no installed state).
    fn assert_all_installed(&self, id: &str) -> TaskDetail {
        let det = self.show(id);
        assert_eq!(det.item.state, TaskState::Done, "{id} stays done");
        assert!(!det.item.landed_rev.is_empty(), "{id} keeps its landed_rev");
        assert!(!det.item.target_hosts.is_empty());
        for target in &det.item.target_hosts {
            assert!(
                det.item
                    .installed_hosts
                    .iter()
                    .any(|h| h.eq_ignore_ascii_case(target)),
                "{id}: target {target} not installed: installed_hosts={:?}",
                det.item.installed_hosts
            );
        }
        det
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
    assert_eq!(det_dirty.item.state, TaskState::Done);
    assert!(det_dirty.installs.is_empty());
    assert!(det_dirty.item.installed_hosts.is_empty());
    let rendered = format_task_detail(&det_dirty);
    assert!(
        rendered.contains("hub: waiting (") && rendered.contains("local changes"),
        "task show should explain dirty local build skip:\n{rendered}"
    );
    w_dirty.stop();

    // Second: clean local build containing rev_task at start records a fleet_build
    // install automatically; every target installed, the task stays done.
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
    let det_clean = store.assert_all_installed(&t_dirty.id);
    assert_eq!(det_clean.installs.len(), 1);
    assert_eq!(det_clean.installs[0].host, "hub");
    assert_eq!(det_clean.installs[0].build_revision, repo.rev_new);
    assert_eq!(det_clean.installs[0].source, TaskInstallSource::FleetBuild);
    assert!(det_clean.install_skips.is_empty());
    w_clean.stop();
}

#[test]
fn install_watcher_alive_up_records_install_refuses_dirty_and_uncontained_until_all_installed() {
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
    assert_eq!(after_start.item.state, TaskState::Done);
    assert_eq!(after_start.installs.len(), 1);
    assert_eq!(after_start.installs[0].host, "hub");
    let landed_table = format_task_table_with(&store.list_landed(), true);
    assert!(
        landed_table.contains("BADGES") && landed_table.contains("installs 1/2"),
        "landed list should report installs 1/2 in its badges:\n{landed_table}"
    );

    // 1. laptop comes up running rev_old (does NOT contain rev_task) -> refused, still waiting.
    let mut alive1 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(2, WAIT_TIMEOUT));
    let det1 = store.show(&item.id);
    assert_eq!(det1.item.state, TaskState::Done);
    assert_eq!(det1.installs.len(), 1);
    let shown1 = format_task_detail(&det1);
    assert!(
        shown1.contains("hub: installed ")
            && shown1.contains("laptop: waiting (")
            && shown1.contains("does not contain revision")
            && shown1.contains("installs: 1/2 (waiting: laptop)")
            && shown1.contains("install checkout: "),
        "task show should list hub installed and laptop waiting with uncontained reason:\n{shown1}"
    );

    // 2. laptop restarts (Alive down -> up) running rev_new WITH local changes -> refused.
    let ev_before_down1 = watcher.events_handled();
    alive1.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(ev_before_down1 + 1, WAIT_TIMEOUT));
    *peer_build.lock().unwrap() = HostBuild {
        build: format!("{}-dirty", &repo.rev_new[..7]),
        build_revision: repo.rev_new.clone(),
        local_changes: true,
    };
    let mut alive2 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(3, WAIT_TIMEOUT));
    let det2 = store.show(&item.id);
    assert_eq!(det2.item.state, TaskState::Done);
    assert_eq!(det2.installs.len(), 1);
    let shown2 = format_task_detail(&det2);
    assert!(
        shown2.contains("laptop: waiting (") && shown2.contains("local changes"),
        "task show should list laptop waiting due to local changes:\n{shown2}"
    );

    // 3. laptop restarts running clean rev_new (contains rev_task) -> recorded; every
    //    target has installed and the task stays done.
    let ev_before_down2 = watcher.events_handled();
    alive2.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(ev_before_down2 + 1, WAIT_TIMEOUT));
    *peer_build.lock().unwrap() = HostBuild {
        build: repo.rev_new[..7].to_string(),
        build_revision: repo.rev_new.clone(),
        local_changes: false,
    };
    let _alive3 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(4, WAIT_TIMEOUT));
    let det3 = store.assert_all_installed(&item.id);
    assert_eq!(det3.installs.len(), 2);
    assert!(det3.install_skips.is_empty());
    let shown3 = format_task_detail(&det3);
    assert!(
        shown3.contains("hub: installed ")
            && shown3.contains("laptop: installed ")
            && shown3.contains("installs: 2/2")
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
    assert_eq!(detail.item.state, TaskState::Done);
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

    // Respond directly on rmux/oldpeer/rpc/fleet/* with an older peer's JSON that
    // omits the additive `build_revision` and `local_changes` fields.
    let peer_conn = bus.connect();
    let mut legacy_sub = peer_conn
        .serve(&subject_rpc_any_caller("oldpeer", OP_FLEET), |msg| {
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
    assert_eq!(det.item.state, TaskState::Done);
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
    let ev_before_down = watcher.events_handled();
    alive1.undeclare().unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_events(ev_before_down + 1, WAIT_TIMEOUT));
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
    let (got, err) = InstallWatcher::start_or_log(nc, Arc::clone(store.svc()), log);
    assert!(got.is_none());
    assert!(err.is_some());
    let logged = logs.lock().unwrap().join("\n");
    assert!(
        logged.contains("install watcher failed to start"),
        "expected startup error log, got: {logged}"
    );
    // Startup failure is persisted so `task config show` surfaces stopped status.
    let TaskReply::Config(cfg) = store
        .svc()
        .tasks(
            &store.person_caller(),
            TaskRequest::new(TaskAction::ConfigShow),
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(
        cfg.install_watcher_status.starts_with("stopped:"),
        "expected stopped status in config show, got {:?}",
        cfg.install_watcher_status
    );
    let cfg_text = format_task_config(&cfg);
    assert!(
        cfg_text.contains("install_watcher: stopped:"),
        "config show text:\n{cfg_text}"
    );
}

#[test]
fn install_watcher_uses_landed_rev_not_head_ref_and_ignores_done_without_landing() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    // Create a landed task at `rev_new`, then simulate a corrupted/swapped head ref
    // pointing at `rev_old` directly in SQLite: watcher MUST check `landed_rev`
    // (`rev_new`), NOT head ref (`rev_old`), so a build at `rev_task` does NOT qualify!
    let t_landed = store.create_landed_task("Landed pinned", "rmuxai", &repo.rev_new, &["hub"]);
    store
        .env
        .store()
        .mutate_task_item(&t_landed.id, None, |ctx| {
            ctx.attach_ref(&agent_store::task_items::NewTaskRef {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: repo.rev_old.clone(),
                subject: "forged older head ref".into(),
                verified_on: "hub".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            })
        })
        .unwrap();

    // Also a done task whose `landed_rev` is empty: it never landed, so the
    // watcher leaves it alone (no install, no skip) even though the build at
    // `rev_task` contains its head ref (`rev_old`).
    let t_empty = store.create_landed_task("Done unlanded", "rmuxai", &repo.rev_old, &["hub"]);
    store
        .env
        .store()
        .mutate_task_item(&t_empty.id, None, |ctx| {
            ctx.item.landed_rev.clear();
            Ok(())
        })
        .unwrap();

    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild {
            build: repo.rev_task[..7].to_string(),
            build_revision: repo.rev_task.clone(),
            local_changes: false,
        }),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));
    assert_eq!(watcher.installs_recorded(), 0);

    let det_landed = store.show(&t_landed.id);
    assert_eq!(det_landed.item.state, TaskState::Done);
    assert!(
        format_task_detail(&det_landed).contains("does not contain revision"),
        "watcher must check landed_rev (rev_new), not head ref (rev_old):\n{}",
        format_task_detail(&det_landed)
    );

    let det_empty = store.show(&t_empty.id);
    assert_eq!(det_empty.item.state, TaskState::Done);
    assert!(det_empty.item.landed_rev.is_empty());
    assert!(det_empty.installs.is_empty());
    assert!(
        det_empty.install_skips.is_empty(),
        "a done task without landed_rev is not an install candidate: {:?}",
        det_empty.install_skips
    );
    assert_eq!(watcher.skips_recorded(), 1, "only the landed task skips");
    watcher.stop();
}

#[test]
fn install_watcher_reacts_to_landed_target_hosts_and_config_sources_changes() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);

    // Start peer `laptop` serving clean rev_new BEFORE the task lands and BEFORE sources are set!
    let peer_conn = bus.connect();
    let _peer_rpc = serve_rpc(
        &peer_conn,
        "laptop",
        Arc::new(PeerFleetHandler {
            host: "laptop".to_string(),
            build: Arc::new(Mutex::new(HostBuild {
                build: repo.rev_new[..7].to_string(),
                build_revision: repo.rev_new.clone(),
                local_changes: false,
            })),
        }),
        &[OP_FLEET],
    )
    .unwrap();
    peer_conn.flush().unwrap();

    // Start watcher with NO registered source checkout yet.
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

    // 1. Task lands (done with landed_rev) targeting `hub` while no checkout is registered.
    let checks_before_land1 = watcher.checks_completed();
    let item = store.create_landed_task("Event-driven retry", "rmuxai", &repo.rev_task, &["hub"]);
    assert!(watcher.wait_checks(checks_before_land1 + 1, WAIT_TIMEOUT));
    let det1 = store.show(&item.id);
    assert_eq!(det1.item.state, TaskState::Done);
    assert!(det1.item.installed_hosts.is_empty());

    // 2. Registering `config sources set rmuxai <dir>` publishes CHANGED_TASKS ->
    //    watcher reacts immediately and installs `hub` (every target installed).
    let checks_before_cfg = watcher.checks_completed();
    store.register_source("rmuxai", &repo.work);
    assert!(watcher.wait_checks(checks_before_cfg + 1, WAIT_TIMEOUT));
    store.assert_all_installed(&item.id);

    // 3. A second task lands targeting `hub` + `laptop`: watcher reacts to the landing
    //    immediately (no Alive(up) needed!) and installs BOTH `hub` and `laptop`!
    let checks_before_land = watcher.checks_completed();
    let item2 = store.create_landed_task(
        "Immediate on land",
        "rmuxai",
        &repo.rev_task,
        &["hub", "laptop"],
    );
    assert!(watcher.wait_checks(checks_before_land + 2, WAIT_TIMEOUT));
    let det2 = store.assert_all_installed(&item2.id);
    assert_eq!(det2.installs.len(), 2);

    // 4. A third task lands targeting only `offline` (stays waiting), then `laptop` is added
    //    via `target_hosts` update -> watcher reacts to the `target_hosts` edit and installs `laptop`!
    let checks_before_item3 = watcher.checks_completed();
    let item3 =
        store.create_landed_task("Add target later", "rmuxai", &repo.rev_task, &["offline"]);
    // Wait for watcher to check `offline` (fails fleet RPC -> records skip note!) before updating.
    assert!(watcher.wait_checks(checks_before_item3 + 1, WAIT_TIMEOUT));
    let checks_before_add = watcher.checks_completed();
    let _ = store
        .svc()
        .tasks(
            &store.person_caller(),
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: item3.id.clone(),
                target_hosts: Some(vec!["offline".into(), "laptop".into()]),
                ..Default::default()
            }))),
        )
        .unwrap();
    // Watcher re-checks waiting targets on the target_hosts edit and installs `laptop`!
    assert!(watcher.wait_checks(checks_before_add + 2, WAIT_TIMEOUT));
    let det3 = store.show(&item3.id);
    assert_eq!(det3.item.state, TaskState::Done);
    assert!(
        !det3
            .item
            .installed_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case("offline")),
        "offline is still waiting: {:?}",
        det3.item.installed_hosts
    );
    assert!(
        det3.installs.iter().any(|i| i.host == "laptop"),
        "expected laptop installed after target_hosts edit: {:?}",
        det3.installs
    );
    // Failed fleet RPC to `offline` recorded a "could not reach offline:" skip note!
    let shown3 = format_task_detail(&det3);
    assert!(
        shown3.contains("offline: waiting (could not reach offline:"),
        "expected failed fleet skip note for offline:\n{shown3}"
    );
    watcher.stop();
}

#[test]
fn install_watcher_failed_fleet_records_skip_and_retries_on_next_alive_and_install_check_works() {
    let repo = ScratchSource::new();
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    let item = store.create_landed_task("Retry peer", "rmuxai", &repo.rev_task, &["laptop"]);

    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        bus.connect(),
        Arc::clone(store.svc()),
        log,
        Duration::from_millis(500),
        None,
        fixed_local_build(HostBuild::default()),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));

    // 1. `laptop` publishes Alive(up) BEFORE serving OP_FLEET -> fleet RPC fails,
    //    skip note "could not reach laptop:" is recorded, and host_up is NOT marked true.
    let peer_conn = bus.connect();
    let mut alive1 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(2, WAIT_TIMEOUT));
    let det_fail = store.show(&item.id);
    assert_eq!(det_fail.item.state, TaskState::Done);
    assert!(det_fail.item.installed_hosts.is_empty());
    assert!(
        format_task_detail(&det_fail).contains("could not reach laptop:"),
        "expected failed fleet skip note:\n{}",
        format_task_detail(&det_fail)
    );

    // 2. Now `laptop` serves OP_FLEET with clean rev_new and re-announces Alive(up)
    //    -> retries cleanly and records the install (state stays done).
    let _peer_rpc = serve_rpc(
        &peer_conn,
        "laptop",
        Arc::new(PeerFleetHandler {
            host: "laptop".to_string(),
            build: Arc::new(Mutex::new(HostBuild {
                build: repo.rev_new[..7].to_string(),
                build_revision: repo.rev_new.clone(),
                local_changes: false,
            })),
        }),
        &[OP_FLEET],
    )
    .unwrap();
    peer_conn.flush().unwrap();
    alive1.undeclare().unwrap();
    peer_conn.flush().unwrap();
    let _alive2 = peer_conn.declare_alive(&subject_alive("laptop")).unwrap();
    peer_conn.flush().unwrap();
    assert!(watcher.wait_checks(3, WAIT_TIMEOUT));
    store.assert_all_installed(&item.id);
    watcher.stop();

    // 3. On-demand `run_install_check_once` ("I just fetched the store checkout"):
    //    create a new task at rev_task targeting `laptop` (no watcher running) and
    //    verify `run_install_check_once` checks OP_FLEET and records the install.
    let item2 = store.create_landed_task(
        "Manual install-check",
        "rmuxai",
        &repo.rev_task,
        &["laptop"],
    );
    let rpc = agent_bus::RpcClient::new(bus.connect(), DEFAULT_RPC_TIMEOUT);
    let summary = run_install_check_once(
        store.svc(),
        "hub",
        "lead",
        Some(&rpc),
        Some(&item2.id),
        Some("laptop"),
        &fixed_local_build(HostBuild::default()),
    )
    .unwrap();
    assert_eq!(summary.checked_tasks, 1);
    assert_eq!(summary.installed.len(), 1);
    assert_eq!(summary.installed[0].host, "laptop");
    assert_eq!(summary.installed[0].state, "done");
    store.assert_all_installed(&item2.id);
}

#[test]
fn install_watcher_closed_subscription_logs_once_and_reports_stopped_in_config_show() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let store = StoreHost::on_bus(&bus);
    let nc = bus.connect();
    let (logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        nc.clone(),
        Arc::clone(store.svc()),
        log,
        DEFAULT_RPC_TIMEOUT,
        None,
        fixed_local_build(HostBuild::default()),
    )
    .unwrap();
    assert!(watcher.wait_checks(1, WAIT_TIMEOUT));
    assert_eq!(watcher.status_label(), "running");

    // Closing the underlying bus session terminates the subscription unexpectedly.
    nc.close();
    let stopped = watcher
        .wait_stopped(WAIT_TIMEOUT)
        .expect("watcher must record unexpected stop on closed subscription");
    assert!(
        stopped.contains("subscription closed"),
        "unexpected stopped reason: {stopped}"
    );
    assert!(watcher.status_label().starts_with("stopped:"));

    // Logged loudly once.
    let stop_logs: Vec<_> = logs
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("install watcher stopped unexpectedly"))
        .cloned()
        .collect();
    assert_eq!(
        stop_logs.len(),
        1,
        "expected exactly one stop log: {stop_logs:?}"
    );

    // `task config show` surfaces the stopped status too.
    let TaskReply::Config(cfg) = store
        .svc()
        .tasks(
            &store.person_caller(),
            TaskRequest::new(TaskAction::ConfigShow),
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(
        cfg.install_watcher_status.starts_with("stopped:"),
        "config status = {:?}",
        cfg.install_watcher_status
    );
    assert!(format_task_config(&cfg).contains("install_watcher: stopped:"));
    watcher.stop();
}

#[test]
fn install_watcher_installs_batch_parent_and_children_together() {
    let bus = crate::require_bus!(TestBus::start_as("hub"));
    let repo = ScratchSource::new();
    let store = StoreHost::on_bus(&bus);
    store.register_source("rmuxai", &repo.work);

    let caller = store.person_caller();
    // Create landed parent (at `rev_task`) and landed child (whose own head
    // revision is `rev_old`, landed via the batch match at `landed_revision = rev_task`).
    let parent = store.create_landed_task("Batch parent", "rmuxai", &repo.rev_task, &["hub"]);
    let TaskReply::Item(child_created) = store
        .svc()
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Create(TaskCreateRequest {
                title: "Batch child".into(),
                source: "rmuxai".into(),
                parent_id: parent.id.clone(),
                target_hosts: vec!["hub".into()],
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    let _ = store
        .svc()
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Claim(agent_bus::TaskClaimRequest {
                id: child_created.id.clone(),
                ..Default::default()
            })),
        )
        .unwrap();
    let _ = store
        .svc()
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_created.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "batch".into(),
                    revision: repo.rev_old.clone(),
                    subject: "child".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            }))),
        )
        .unwrap();
    let TaskReply::Item(child_landed) = store
        .svc()
        .tasks(
            &caller,
            TaskRequest::new(TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("landed with its batch".into()),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: repo.rev_task.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_BATCH.into(),
                    landed_revision: repo.rev_task.clone(),
                    batch_parent: parent.id.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            }))),
        )
        .unwrap()
    else {
        panic!("expected landed child Item");
    };
    assert_eq!(child_landed.state, TaskState::Done);
    assert_eq!(child_landed.landed_rev, repo.rev_task);

    // Start InstallWatcher with local build at `rev_new` (contains `rev_task`).
    let nc = bus.connect();
    let (_logs, log) = capture_log();
    let watcher = InstallWatcher::start_with(
        nc,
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
    assert_eq!(watcher.installs_recorded(), 2);
    store.assert_all_installed(&parent.id);
    store.assert_all_installed(&child_created.id);
    watcher.stop();
}
