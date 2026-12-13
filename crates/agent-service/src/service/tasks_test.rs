use std::collections::HashMap;
use std::sync::{Arc, Barrier, Mutex};

use anyhow::Result;

use agent_base::config::{Config, TaskCheckConfig};
use agent_bus::{
    AnswerKind, AnswerProof, CHANGED_DECISIONS, CHANGED_TASKS, Caller, ChangedEvent,
    DecisionAnswerRequest, DecisionAskRequest, DecisionKind, DecisionListRequest, DecisionNeeds,
    DecisionNoteRequest, DecisionOption, DecisionRecordRequest, DecisionSetNeedsRequest,
    DecisionStatus, ProofKind, StatusEvent, TaskAction, TaskArtifactInput, TaskArtifactKind,
    TaskBlockRequest, TaskClaimRequest, TaskConfigSetCheckRequest, TaskConfigSetFloorRequest,
    TaskCreateRequest, TaskDoneRequest, TaskExportRecord, TaskImportRequest, TaskInstallSource,
    TaskLandCheck, TaskListRequest, TaskMarkArtifactsCleanedRequest, TaskNoteKind,
    TaskReadyRequest, TaskRecordCheckRequest, TaskRecordInstallRequest, TaskRefInput, TaskReply,
    TaskRequest, TaskState, TaskUpdateRequest, Time as BusTime,
};
use agent_store::task_items::NewDecision;
use agent_store::{PromotedScript, Store, Time, open_read_only};
use agent_termd::{Ops, Session};

use super::agent_service::AgentService;
use super::events::EventPublisher;
use super::tasks::{TaskCaller, question_sha256};

struct NoTerm;

impl Ops for NoTerm {
    fn create_session(&self, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn create_session_in(&self, _: &str, _: &str, _: &HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    fn kill_session(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn respawn_pane(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    fn session_exists(&self, _: &str) -> Result<bool> {
        unreachable!()
    }
    fn list_sessions(&self) -> Result<Vec<Session>> {
        unreachable!()
    }
    fn send_keys(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn paste_text(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
        unreachable!()
    }
    fn capture(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
        unreachable!()
    }
    fn pane_pids(&self) -> Result<HashMap<i32, String>> {
        unreachable!()
    }
}

#[derive(Default, Clone)]
struct RecordingEvents {
    changed: Arc<Mutex<Vec<ChangedEvent>>>,
}

impl RecordingEvents {
    fn take(&self) -> Vec<ChangedEvent> {
        std::mem::take(&mut *self.changed.lock().unwrap())
    }
}

impl EventPublisher for RecordingEvents {
    fn publish_status(&self, _: &StatusEvent) -> Result<()> {
        Ok(())
    }

    fn publish_changed(&self, ev: &ChangedEvent) -> Result<()> {
        self.changed.lock().unwrap().push(ev.clone());
        Ok(())
    }
}

struct TaskTestEnv {
    svc: AgentService,
    store: Arc<Store>,
    events: RecordingEvents,
    db_path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

impl TaskTestEnv {
    fn new(host: &str) -> Self {
        Self::with_config(Config {
            host: host.into(),
            ..Default::default()
        })
    }

    fn with_checks(host: &str, checks: &[(&str, &str)]) -> Self {
        let mut cfg = Config {
            host: host.into(),
            ..Default::default()
        };
        for (repo, script) in checks {
            cfg.tasks
                .checks
                .insert((*repo).to_string(), TaskCheckConfig::by_name(*script));
        }
        Self::with_config(cfg)
    }

    fn with_pinned_checks(host: &str, checks: &[(&str, &str, &str)]) -> Self {
        let mut cfg = Config {
            host: host.into(),
            ..Default::default()
        };
        for (repo, script, sha256) in checks {
            cfg.tasks.checks.insert(
                (*repo).to_string(),
                TaskCheckConfig::pinned(*script, *sha256),
            );
        }
        Self::with_config(cfg)
    }

    fn with_config(cfg: Config) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("agent-service-tasks-")
            .tempdir()
            .unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let store = Arc::new(Store::open(&db_path).unwrap());
        let events = RecordingEvents::default();
        let mut svc = AgentService::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NoTerm),
            Arc::new(agent_backend::new_registry()),
            "",
        );
        svc.set_event_publisher(Some(Box::new(events.clone())));
        Self {
            svc,
            store,
            events,
            db_path,
            _dir: dir,
        }
    }

    fn run(&self, caller: &TaskCaller, action: TaskAction) -> Result<TaskReply> {
        self.svc.tasks(caller, TaskRequest::new(action))
    }

    fn create(&self, caller: &TaskCaller, title: &str) -> agent_bus::TaskItem {
        match self
            .run(
                caller,
                TaskAction::Create(TaskCreateRequest {
                    title: title.into(),
                    ..Default::default()
                }),
            )
            .unwrap()
        {
            TaskReply::Item(it) => it,
            other => panic!("unexpected reply: {other:?}"),
        }
    }
}

fn lead(host: &str) -> TaskCaller {
    TaskCaller::local(host, "lead", None)
}

fn person(host: &str, proof: Option<AnswerProof>) -> TaskCaller {
    TaskCaller::local(host, "", proof)
}

fn sha(ch: char) -> String {
    std::iter::repeat_n(ch, 40).collect()
}

#[test]
fn state_transition_matrix_and_events() {
    let env = TaskTestEnv::with_checks("hub", &[("rmuxai", "rmuxai-check")]);
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));

    // 1. open -> in_progress via update is refused; must use claim.
    let t = env.create(&c, "Matrix item");
    let evs = env.events.take();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].what, CHANGED_TASKS);
    assert_eq!(evs[0].id, t.id);

    for bad_dst in [
        TaskState::InProgress,
        TaskState::Review,
        TaskState::Green,
        TaskState::Landed,
        TaskState::Installed,
        TaskState::Done,
    ] {
        assert!(
            env.run(
                &c,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    state: Some(bad_dst),
                    ..Default::default()
                })),
            )
            .is_err(),
            "open -> {bad_dst} must fail"
        );
    }
    assert!(
        env.events.take().is_empty(),
        "refused transitions must publish no events"
    );

    // open -> blocked -> open (unblock) -> cancelled -> open (reopen with note).
    env.run(
        &c,
        TaskAction::Block(TaskBlockRequest {
            id: t.id.clone(),
            reason: "waiting".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);

    // Cannot unblock to wrong state.
    let err_in_prog = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::InProgress),
                ..Default::default()
            })),
        )
        .unwrap_err();
    let msg_in_prog = format!("{err_in_prog:#}");
    assert!(
        msg_in_prog.contains(&format!("agent task update {} --state open", t.id))
            && msg_in_prog.contains(&format!("agent task claim {}", t.id)),
        "expected exact update/claim command hint for blocked -> in_progress, got: {msg_in_prog}"
    );
    let err_review = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Review),
                ..Default::default()
            })),
        )
        .unwrap_err();
    let msg_review = format!("{err_review:#}");
    assert!(
        msg_review.contains(&format!("agent task update {} --state open", t.id)),
        "expected exact update command hint for blocked -> review, got: {msg_review}"
    );
    let err_conflict = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::InProgress),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap_err();
    let msg_conflict = format!("{err_conflict:#}");
    assert!(
        msg_conflict.contains(&format!("agent task update {} --state open", t.id))
            && msg_conflict.contains("--unblock"),
        "expected exact update/--unblock hint on conflict, got: {msg_conflict}"
    );
    assert!(env.events.take().is_empty());

    // Unblock restores prev_state (open).
    let TaskReply::Item(unblocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked.state, TaskState::Open);
    assert_eq!(unblocked.prev_state, None);
    assert_eq!(env.events.take().len(), 1);

    // Cancel and reopen (reopen without note fails; with note succeeds).
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Cancelled),
            ..Default::default()
        })),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Open),
                ..Default::default()
            })),
        )
        .is_err(),
        "reopen without note must fail"
    );
    assert!(env.events.take().is_empty());
    let TaskReply::Item(reopened) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Open),
                note: "reopening for implementation".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(reopened.state, TaskState::Open);
    assert_eq!(env.events.take().len(), 1);

    // 2. Claim -> in_progress -> release clears owner -> claim again -> review.
    let worker = TaskCaller::local("laptop", "worker", None);
    let TaskReply::Item(claimed) = env
        .run(
            &worker,
            TaskAction::Claim(TaskClaimRequest {
                id: t.id.clone(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(claimed.state, TaskState::InProgress);
    assert_eq!(claimed.owner, "worker@laptop");
    assert_eq!(claimed.claim_host, "laptop");
    assert_eq!(claimed.claim_agent, "worker");
    assert_eq!(env.events.take().len(), 1);

    // in_progress -> green/landed/installed refused.
    for bad in [TaskState::Green, TaskState::Landed, TaskState::Installed] {
        assert!(
            env.run(
                &worker,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    state: Some(bad),
                    ..Default::default()
                })),
            )
            .is_err()
        );
    }
    assert!(env.events.take().is_empty());

    // Release clears owner and returns to open.
    let TaskReply::Item(released) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                release: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(released.state, TaskState::Open);
    assert_eq!(released.owner, "");
    assert_eq!(env.events.take().len(), 1);

    // Claim again, set target_hosts=["laptop"], attach ref, move to review.
    env.run(
        &worker,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.events.take();
    env.run(
        &worker,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            source: Some("rmuxai".into()),
            target_hosts: Some(vec!["laptop".into()]),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha('a'),
                subject: "add feature".into(),
                published: false,
                source_url: "github.com/example/rmuxai".into(),
            }),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);

    // 3. review -> green requires RecordCheck or person --no-job + note;
    // update --job is refused and points to `agent task check`.
    assert!(
        env.run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                ..Default::default()
            })),
        )
        .is_err()
    );
    let job_err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                job_id: Some(1),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        job_err.to_string().contains("agent task check"),
        "update --job err = {job_err:#}"
    );

    // Passing registered promoted check moves review -> green and records green_revision.
    env.events.take();
    let TaskReply::CheckRecorded(chk) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "ef".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: sha('a'),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(chk.moved_to_green, "reason = {}", chk.reason);
    assert_eq!(chk.item.state, TaskState::Green);
    assert_eq!(chk.item.green_revision, sha('a'));
    assert_eq!(env.events.take().len(), 1);

    // 4. green -> landed marks head ref published = true.
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "refs/remotes/origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(landed.state, TaskState::Landed);
    assert_eq!(env.events.take().len(), 1);
    let TaskReply::Detail(detail) = env.run(&c, TaskAction::Show { id: t.id.clone() }).unwrap()
    else {
        panic!()
    };
    assert!(detail.refs[0].published);

    // 5. landed -> blocked (waiting on install decision!) -> landed on answer.
    let TaskReply::Blocked(blk) = env
        .run(
            &c,
            TaskAction::Block(TaskBlockRequest {
                id: t.id.clone(),
                ask: Some(DecisionAskRequest {
                    kind: DecisionKind::Install,
                    question: "Install on laptop now?".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(blk.state, TaskState::Blocked);
    assert_eq!(blk.needs, Some(DecisionNeeds::Relay));
    let evs = env.events.take();
    assert_eq!(evs.len(), 2); // tasks + decisions
    assert_eq!(evs[0].what, CHANGED_TASKS);
    assert_eq!(evs[1].what, CHANGED_DECISIONS);

    let relayed = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:99".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    let TaskReply::DecisionAnswered(ans) = env
        .run(
            &relayed,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: blk.decision_id.clone(),
                answer_verbatim: "Yes, install on laptop.".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ans.unblocked, vec![t.id.clone()]);
    let evs = env.events.take();
    assert_eq!(evs.len(), 2); // decisions + unblocked task
    assert_eq!(evs[0].what, CHANGED_DECISIONS);
    assert_eq!(evs[1].what, CHANGED_TASKS);
    assert_eq!(evs[1].id, t.id);

    // 6. landed -> done refused while target_hosts is non-empty; landed -> installed
    // refused until laptop install is recorded; dirty build refused.
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Done),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Installed),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(
        env.run(
            &c,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: t.id.clone(),
                host: "laptop".into(),
                build_revision: "abc1234-dirty".into(),
                source: TaskInstallSource::Manual,
            }),
        )
        .is_err()
    );
    assert!(env.events.take().is_empty());

    // Recording laptop install moves landed -> installed automatically.
    let TaskReply::Item(installed) = env
        .run(
            &c,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: t.id.clone(),
                host: "laptop".into(),
                build_revision: sha('b'),
                source: TaskInstallSource::FleetBuild,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(installed.state, TaskState::Installed);
    assert_eq!(env.events.take().len(), 1);

    // 7. installed goes to done or reopens to in_progress (not blocked, cancelled, or open).
    assert!(
        env.run(
            &c,
            TaskAction::Block(TaskBlockRequest {
                id: t.id.clone(),
                reason: "nope".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    for bad in [TaskState::Cancelled, TaskState::Open] {
        assert!(
            env.run(
                &c,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    state: Some(bad),
                    ..Default::default()
                })),
            )
            .is_err(),
            "installed -> {bad} must fail"
        );
    }
    assert!(env.events.take().is_empty());

    let TaskReply::Item(done) = env
        .run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: t.id.clone(),
                note: "cleaned up".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(done.state, TaskState::Done);
    assert_eq!(env.events.take().len(), 1);

    // 8. Non-code item: in_progress -> done succeeds directly, whereas an item
    // with code refs refuses `task done` without force_reason.
    let non_code = env.create(&c, "Cleanup pass");
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: non_code.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    let TaskReply::Item(nc_done) = env
        .run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: non_code.id.clone(),
                note: "pruned worktrees".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(nc_done.state, TaskState::Done);

    // review -> green with --no-job + note succeeds for a Person; agent and missing note fail.
    let no_job_task = env.create(&c, "Docs only");
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: no_job_task.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: no_job_task.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    // Agent refused on --no-job.
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_job_task.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "agent tried".into(),
                ..Default::default()
            })),
        )
        .is_err()
    );
    // Person without note refused.
    assert!(
        env.run(
            &p,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_job_task.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                ..Default::default()
            })),
        )
        .is_err()
    );
    // Person with note succeeds.
    let TaskReply::Item(g2) = env
        .run(
            &p,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_job_task.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "docs only, no test script".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(g2.state, TaskState::Green);
}

#[test]
fn two_thread_service_cas_claim_one_wins_one_event() {
    let env = Arc::new(TaskTestEnv::new("hub"));
    let c = lead("hub");
    let item = env.create(&c, "Concurrent claim");
    env.events.take();

    let barrier = Arc::new(Barrier::new(2));
    let results: Vec<_> = std::thread::scope(|s| {
        let mut handles = Vec::new();
        for name in ["worker-1", "worker-2"] {
            let e = Arc::clone(&env);
            let b = Arc::clone(&barrier);
            let id = item.id.clone();
            handles.push(s.spawn(move || {
                let caller = TaskCaller::local("laptop", name, None);
                b.wait();
                e.run(
                    &caller,
                    TaskAction::Claim(TaskClaimRequest {
                        id,
                        expected_version: Some(1),
                        ..Default::default()
                    }),
                )
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(results.iter().filter(|r| r.is_err()).count(), 1);

    let evs = env.events.take();
    assert_eq!(evs.len(), 1, "only the winning claim emits a ChangedEvent");
    assert_eq!(evs[0].what, CHANGED_TASKS);
    assert_eq!(evs[0].id, item.id);
}

#[test]
fn cycle_rejection_and_two_refs_one_head_via_service() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let a = env.create(&c, "A");
    let b = env.create(&c, "B");
    env.events.take();

    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: a.id.clone(),
            add_deps: vec![b.id.clone()],
            ..Default::default()
        })),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);

    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: b.id.clone(),
                add_deps: vec![a.id.clone()],
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err:#}");
    assert!(env.events.take().is_empty());

    // Attach two refs on same source -> only the second has is_head == true.
    let laptop = TaskCaller::local("laptop", "worker", None);
    env.run(
        &laptop,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: a.id.clone(),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha('1'),
                subject: "v1".into(),
                published: false,
                source_url: String::new(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &laptop,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: a.id.clone(),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha('2'),
                subject: "v2".into(),
                published: true,
                source_url: String::new(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Detail(d) = env.run(&c, TaskAction::Show { id: a.id.clone() }).unwrap() else {
        panic!()
    };
    assert_eq!(d.refs.len(), 2);
    assert!(!d.refs[0].is_head);
    assert!(d.refs[1].is_head);
    assert_eq!(d.refs[1].revision, sha('2'));
    assert_eq!(d.refs[1].verified_on, "laptop");
}

#[test]
fn decision_floors_levels_proofs_and_legacy_refusal() {
    // 1. Default floors are relay for all four kinds.
    let env_default = TaskTestEnv::new("hub");
    let c = lead("hub");
    let TaskReply::Info(info) = env_default.run(&c, TaskAction::Info).unwrap() else {
        panic!()
    };
    for kind in DecisionKind::ALL {
        assert_eq!(info.floors.floor_for(*kind), DecisionNeeds::Relay);
        let TaskReply::Decision(d) = env_default
            .run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    kind: *kind,
                    question: format!("Approve {}?", kind.as_str()),
                    ..Default::default()
                }),
            )
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(d.needs, DecisionNeeds::Relay);
    }

    // 2. Config with raised floors (install=person, push=person).
    let mut cfg = Config {
        host: "hub".into(),
        ..Default::default()
    };
    cfg.unmarshal_json(br#"{"tasks":{"floors":{"install":"person","push":"person"}}}"#)
        .unwrap();
    let env = TaskTestEnv::with_config(cfg);
    env.events.take();

    // Asking install with needs=relay is refused against the person floor.
    let err = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Install,
                needs: Some(DecisionNeeds::Relay),
                question: "Install?".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(err.to_string().contains("person"), "{err:#}");
    assert!(env.events.take().is_empty());

    // Asking with needs=signed is refused with 'no signing is configured'.
    let err = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Design,
                needs: Some(DecisionNeeds::Signed),
                question: "Signed?".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no signing is configured"),
        "{err:#}"
    );
    assert!(env.events.take().is_empty());

    // Asking design defaults to relay; asking install defaults to person.
    let TaskReply::Decision(d_design) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Design,
                question: "Scope?".into(),
                options: vec![
                    DecisionOption {
                        key: "A".into(),
                        label: "Edges".into(),
                        detail: String::new(),
                    },
                    DecisionOption {
                        key: "B".into(),
                        label: "Fold".into(),
                        detail: String::new(),
                    },
                ],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(d_design.needs, DecisionNeeds::Relay);
    assert_eq!(d_design.question_sha256.len(), 64);

    let TaskReply::Decision(d_install) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Install,
                question: "Install binaries?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(d_install.needs, DecisionNeeds::Person);
    env.events.take();

    // 3. Raising to signed is refused with 'no signing is configured'.
    let err = env
        .run(
            &c,
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_design.id.clone(),
                needs: DecisionNeeds::Signed,
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no signing is configured"),
        "{err:#}"
    );

    // Agent MAY raise design from relay -> person.
    let TaskReply::Decision(raised) = env
        .run(
            &c,
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_design.id.clone(),
                needs: DecisionNeeds::Person,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(raised.needs, DecisionNeeds::Person);
    assert_eq!(env.events.take().len(), 1);

    // Agent CANNOT lower design back from person -> relay.
    assert!(
        env.run(
            &c,
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_design.id.clone(),
                needs: DecisionNeeds::Relay,
            }),
        )
        .is_err()
    );
    // Legacy unverified caller CANNOT lower.
    assert!(
        env.run(
            &TaskCaller::unverified("", Some(AnswerProof::Person)),
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_design.id.clone(),
                needs: DecisionNeeds::Relay,
            }),
        )
        .is_err()
    );
    // Person CANNOT lower install below its configured floor (person).
    assert!(
        env.run(
            &person("laptop", Some(AnswerProof::Person)),
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_install.id.clone(),
                needs: DecisionNeeds::Relay,
            }),
        )
        .is_err()
    );
    // Person with AnswerProof::Person CAN lower design back from person -> relay.
    env.events.take();
    let TaskReply::Decision(lowered) = env
        .run(
            &person("laptop", Some(AnswerProof::Person)),
            TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                id: d_design.id.clone(),
                needs: DecisionNeeds::Relay,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(lowered.needs, DecisionNeeds::Relay);
    assert_eq!(env.events.take().len(), 1);

    // 4. Answering with AnswerProof::Signed on a relay decision is refused with
    // 'no signing is configured'.
    let signed_caller = person(
        "laptop",
        Some(AnswerProof::Signed {
            key_id: "k1".into(),
            sig: "c2ln".into(),
            nonce: "0011".into(),
            answered_at: Default::default(),
        }),
    );
    let err = env
        .run(
            &signed_caller,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Option A".into(),
                chosen_option: "A".into(),
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no signing is configured"),
        "{err:#}"
    );
    assert!(env.events.take().is_empty());

    // 5. Legacy unverified caller refused for decide_answer on BOTH relay and person.
    assert!(
        env.run(
            &TaskCaller::unverified(
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:1".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Option A".into(),
                chosen_option: "A".into(),
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &TaskCaller::unverified("", Some(AnswerProof::Person)),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_install.id.clone(),
                answer_verbatim: "Approved".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );

    // 6. Relayed proof rules:
    // - empty msg_ref refused!
    assert!(
        env.run(
            &TaskCaller::local(
                "hub",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "  ".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Option A".into(),
                chosen_option: "A".into(),
            }),
        )
        .is_err()
    );
    // - person (empty agent or "person") cannot send Relayed proof!
    assert!(
        env.run(
            &TaskCaller::local(
                "hub",
                "",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:10".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Option A".into(),
                chosen_option: "A".into(),
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &TaskCaller::local(
                "hub",
                "person",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:10".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Option A".into(),
                chosen_option: "A".into(),
            }),
        )
        .is_err()
    );

    // - relayed proof CANNOT close a person decision; decide note keeps it open!
    let lead_relayed = TaskCaller::local(
        "hub",
        "lead@forged-host",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:1842".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    assert!(
        env.run(
            &lead_relayed,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_install.id.clone(),
                answer_verbatim: "Operator said yes".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    assert!(env.events.take().is_empty());

    // Non-closing note on d_install keeps status = open and increments note_count.
    env.run(
        &c,
        TaskAction::DecideNote(DecisionNoteRequest {
            id: d_install.id.clone(),
            body: "Operator voiced approval; awaiting terminal confirmation".into(),
        }),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);
    let TaskReply::DecisionDetail(det) = env
        .run(
            &c,
            TaskAction::DecideShow {
                id: d_install.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(det.decision.status, DecisionStatus::Open);
    assert_eq!(det.decision.note_count, 1);
    assert_eq!(det.notes.len(), 1);

    // - relayed proof DOES close relay decision, and answered_by is vouched
    //   lead@hub (forged host replaced, never "person").
    let TaskReply::DecisionAnswered(ans_design) = env
        .run(
            &lead_relayed,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Do A first.".into(),
                chosen_option: "A".into(),
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ans_design.decision.status, DecisionStatus::Answered);
    assert_eq!(ans_design.decision.proof_kind, Some(ProofKind::Relayed));
    assert_eq!(ans_design.decision.answer_kind, AnswerKind::Verbatim);
    assert_eq!(ans_design.decision.answered_by, "lead@hub");
    assert_eq!(ans_design.decision.answered_host, "hub");
    assert_eq!(ans_design.decision.relayed_from_host, "phone");
    assert_eq!(ans_design.decision.relayed_msg_ref, "hub:1842");
    assert_eq!(env.events.take().len(), 1);

    // Answering again fails (immutable once answered).
    assert!(
        env.run(
            &lead_relayed,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_design.id.clone(),
                answer_verbatim: "Actually B".into(),
                chosen_option: "B".into(),
            }),
        )
        .is_err()
    );

    // 7. Agent cannot submit AnswerProof::Person; real person closes d_install.
    assert!(
        env.run(
            &TaskCaller::local("laptop", "worker", Some(AnswerProof::Person)),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_install.id.clone(),
                answer_verbatim: "spoofed".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    let TaskReply::DecisionAnswered(ans_install) = env
        .run(
            &person("laptop", Some(AnswerProof::Person)),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_install.id.clone(),
                answer_verbatim: "Approved for hub and laptop.".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        ans_install.decision.proof_kind,
        Some(ProofKind::CliUnverifiedPerson)
    );
    assert_eq!(ans_install.decision.answered_by, "person@laptop");
    assert_eq!(ans_install.decision.answered_host, "laptop");

    // 8. Programmatic config with signed floor is refused by service too.
    let mut signed_cfg = Config {
        host: "hub".into(),
        ..Default::default()
    };
    signed_cfg.tasks.floors.delete = "signed".into();
    let bad_env = TaskTestEnv::with_config(signed_cfg);
    let err = bad_env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Delete,
                question: "Delete?".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no signing is configured"),
        "{err:#}"
    );
}

#[test]
fn export_import_jsonl_round_trip_and_hyphenated_host_via_service() {
    let src = TaskTestEnv::new("Mac-Studio");
    let c = lead("Mac-Studio");
    let t1 = src.create(&c, "Epic on Mac-Studio");
    assert_eq!(t1.id, "Mac-Studio-t1");

    let TaskReply::Item(t2) = src
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Child".into(),
                parent_id: t1.id.clone(),
                depends_on: vec![t1.id.clone()],
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(t2.id, "Mac-Studio-t2");

    src.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t2.id.clone(),
            add_artifacts: vec![TaskArtifactInput {
                kind: TaskArtifactKind::Checkout,
                host: "Mac-Studio".into(),
                ref_value: "/var/tmp/wt".into(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    )
    .unwrap();

    let TaskReply::Decision(d1) = src
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                item_id: t1.id.clone(),
                question: "Ship it?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(d1.id, "Mac-Studio-d1");

    // Verify Where locates both task and decision.
    let TaskReply::Where(w_t) = src
        .run(&c, TaskAction::Where { id: t1.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert!(w_t.found && w_t.kind == "task" && w_t.store_host == "Mac-Studio");
    let TaskReply::Where(w_d) = src
        .run(&c, TaskAction::Where { id: d1.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert!(w_d.found && w_d.kind == "decision");

    // Export JSONL from Mac-Studio (read -> 0 events).
    src.events.take();
    let TaskReply::Export(exp) = src.run(&c, TaskAction::Export).unwrap() else {
        panic!()
    };
    assert!(src.events.take().is_empty());

    // Inject a historical summary decision line to confirm import preserves answer_kind=summary.
    let mut jsonl = exp.jsonl;
    let hist = TaskExportRecord::Decision(agent_bus::Decision {
        id: "Mac-Studio-d99".into(),
        kind: DecisionKind::Design,
        question: "Historical call".into(),
        question_sha256: question_sha256("Historical call", &[]).unwrap(),
        needs: DecisionNeeds::Relay,
        asked_by: "lead@Mac-Studio".into(),
        asked_at: agent_bus::Time::date_utc(2026, 12, 4, 10, 0, 0, 0),
        status: DecisionStatus::Answered,
        answer_verbatim: "Summary of earlier call".into(),
        answer_kind: AnswerKind::Summary,
        answered_by: "lead@Mac-Studio".into(),
        answered_host: "Mac-Studio".into(),
        answered_at: agent_bus::Time::date_utc(2026, 12, 4, 10, 5, 0, 0),
        proof_kind: Some(ProofKind::Relayed),
        relayed_from_host: "phone".into(),
        relayed_msg_ref: "Mac-Studio:12".into(),
        ..Default::default()
    });
    jsonl.push_str(&serde_json::to_string(&hist).unwrap());
    jsonl.push('\n');

    // Import into hub-two.
    let dst = TaskTestEnv::new("hub-two");
    let c2 = lead("hub-two");
    let TaskReply::Import(imp) = dst
        .run(&c2, TaskAction::Import(TaskImportRequest { jsonl }))
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(imp.items, 2);
    assert_eq!(imp.deps, 1);
    assert_eq!(imp.artifacts, 1);
    assert_eq!(imp.decisions, 2);
    assert_eq!(imp.prefixes_added, vec!["Mac-Studio".to_string()]);
    let evs = dst.events.take();
    assert_eq!(evs.len(), 2); // tasks + decisions

    // Info shows both hub-two and Mac-Studio prefixes.
    let TaskReply::Info(info) = dst.run(&c2, TaskAction::Info).unwrap() else {
        panic!()
    };
    assert_eq!(info.store_host, "hub-two");
    assert!(info.prefixes.contains(&"hub-two".to_string()));
    assert!(info.prefixes.contains(&"Mac-Studio".to_string()));

    // Imported IDs intact, historical summary preserved, new items allocate hub-two-t1.
    let TaskReply::DecisionDetail(hist_det) = dst
        .run(
            &c2,
            TaskAction::DecideShow {
                id: "Mac-Studio-d99".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(hist_det.decision.answer_kind, AnswerKind::Summary);
    let fresh = dst.create(&c2, "Fresh on hub-two");
    assert_eq!(fresh.id, "hub-two-t1");

    // Artifacts query + mark cleaned.
    let TaskReply::Artifacts(arts) = dst
        .run(
            &c2,
            TaskAction::Artifacts(agent_bus::TaskArtifactsRequest {
                item_id: "Mac-Studio-t2".into(),
                uncleaned: true,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(arts.len(), 1);
    dst.events.take();
    let TaskReply::Artifact(cleaned) = dst
        .run(
            &c2,
            TaskAction::MarkArtifactCleaned {
                artifact_id: arts[0].id,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!cleaned.cleaned_at.is_zero());
    let evs = dst.events.take();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].what, CHANGED_TASKS);
    assert_eq!(evs[0].id, "Mac-Studio-t2");
}

#[test]
fn ready_queue_and_task_caller_from_bus_and_read_only_export() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let t_open = env.create(&c, "Ready");
    let t_blocked = env.create(&c, "Blocked by decision");
    env.run(
        &c,
        TaskAction::DecideAsk(DecisionAskRequest {
            item_id: t_blocked.id.clone(),
            blocking: true,
            question: "Block?".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let t_nonblock = env.create(&c, "Non-blocking decision");
    env.run(
        &c,
        TaskAction::DecideAsk(DecisionAskRequest {
            item_id: t_nonblock.id.clone(),
            blocking: false,
            question: "FYI?".into(),
            ..Default::default()
        }),
    )
    .unwrap();

    let TaskReply::Items(ready) = env
        .run(&c, TaskAction::Ready(TaskReadyRequest::default()))
        .unwrap()
    else {
        panic!()
    };
    let ids: Vec<&str> = ready.iter().map(|i| i.id.as_str()).collect();
    assert!(ids.contains(&t_open.id.as_str()));
    assert!(ids.contains(&t_nonblock.id.as_str()));
    assert!(!ids.contains(&t_blocked.id.as_str()));

    // TaskCaller::from_bus handles verified bus callers and missing bus context cleanly.
    let req = TaskRequest::new(TaskAction::List(TaskListRequest::default()))
        .with_from("worker")
        .with_proof(AnswerProof::Person);
    let verified = TaskCaller::from_bus(Some(&Caller::verified("laptop")), &req);
    assert_eq!(verified.verified_host.as_deref(), Some("laptop"));
    assert_eq!(verified.agent, "worker");
    assert_eq!(verified.proof, Some(AnswerProof::Person));

    let missing = TaskCaller::from_bus(None, &req);
    assert_eq!(missing.verified_host, None);

    // Read-only service opens and exports cleanly.
    let ro_store = Arc::new(open_read_only(&env.db_path).unwrap());
    let ro_svc = AgentService::new(
        Config {
            host: "hub".into(),
            ..Default::default()
        },
        ro_store,
        Arc::new(NoTerm),
        Arc::new(agent_backend::new_registry()),
        "",
    );
    let TaskReply::Export(ro_exp) = ro_svc
        .tasks(&c, TaskRequest::new(TaskAction::Export))
        .unwrap()
    else {
        panic!()
    };
    assert!(ro_exp.jsonl.contains(&t_open.id));
    let TaskReply::Decisions(open_decs) = ro_svc
        .tasks(
            &c,
            TaskRequest::new(TaskAction::DecideList(DecisionListRequest::default())),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(open_decs.len(), 2);
}

#[test]
fn service_schema_version_refusal_and_preexisting_signed_decision_checks() {
    // 1. Importing a decision with needs = signed is refused; a pre-existing DB row
    // with needs = signed still refuses relayed, person, and signed answers.
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let signed_open = TaskExportRecord::Decision(agent_bus::Decision {
        id: "hub-d1".into(),
        kind: DecisionKind::Install,
        question: "Legacy signed approval".into(),
        question_sha256: question_sha256("Legacy signed approval", &[]).unwrap(),
        needs: DecisionNeeds::Signed,
        asked_by: "lead@hub".into(),
        asked_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
        status: DecisionStatus::Open,
        ..Default::default()
    });
    let err = env
        .run(
            &c,
            TaskAction::Import(TaskImportRequest {
                jsonl: format!("{}\n", serde_json::to_string(&signed_open).unwrap()),
            }),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("no signing is configured"),
        "{err:#}"
    );
    assert!(env.events.take().is_empty());

    // Seed a legacy needs=signed row directly in SQLite to verify answer guards.
    let dec = env
        .store
        .create_decision(
            "hub",
            &NewDecision {
                kind: "install".into(),
                question: "Legacy signed approval".into(),
                question_sha256: question_sha256("Legacy signed approval", &[]).unwrap(),
                needs: "signed".into(),
                asked_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(dec.id, "hub-d1");
    env.events.take();

    let relayed = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:77".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    assert!(
        env.run(
            &relayed,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: "hub-d1".into(),
                answer_verbatim: "relayed".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &person("laptop", Some(AnswerProof::Person)),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: "hub-d1".into(),
                answer_verbatim: "terminal".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    let err = env
        .run(
            &person(
                "laptop",
                Some(AnswerProof::Signed {
                    key_id: "k1".into(),
                    sig: "sig".into(),
                    nonce: "n1".into(),
                    answered_at: Default::default(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: "hub-d1".into(),
                answer_verbatim: "signed".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no signing is configured"),
        "{err:#}"
    );
    assert!(env.events.take().is_empty());

    // 2. Higher schema_version refuses mutations via AgentService::tasks and emits no events.
    let future_snap = TaskExportRecord::Meta(agent_bus::TaskExportMeta {
        schema_version: 9,
        store_host: "other".into(),
        prefixes: vec!["other".into()],
        next_task_seq: 1,
        next_decision_seq: 1,
    });
    let err = env
        .run(
            &c,
            TaskAction::Import(TaskImportRequest {
                jsonl: format!("{}\n", serde_json::to_string(&future_snap).unwrap()),
            }),
        )
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains('9') && msg.contains(&agent_bus::TASK_SCHEMA_VERSION.to_string()),
        "{msg}"
    );
    assert!(env.events.take().is_empty());

    // 3. Corrupt / unparsable task_meta.schema_version refuses task commands cleanly via service.
    let corrupt_env = TaskTestEnv::new("hub");
    let raw = rusqlite::Connection::open(&corrupt_env.db_path).unwrap();
    raw.execute(
        "UPDATE task_meta SET value = 'corrupt-ver' WHERE key = 'schema_version'",
        [],
    )
    .unwrap();
    drop(raw);
    let read_err = corrupt_env
        .run(&c, TaskAction::List(TaskListRequest::default()))
        .unwrap_err();
    assert!(
        format!("{read_err:#}").contains("corrupt-ver"),
        "expected unparsable schema_version refusal, got {read_err:#}"
    );
}

#[test]
fn import_requires_local_store_host_and_validates_rows() {
    let env = TaskTestEnv::new("hub");
    let local = lead("hub");
    let remote = lead("laptop");
    let legacy = TaskCaller::unverified("lead", None);

    let existing = env.create(&local, "Existing task");
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: existing.id.clone(),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: sha('1'),
                subject: "initial".into(),
                published: false,
                source_url: String::new(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.events.take();

    // Export remains open to both remote and legacy callers (read-only).
    assert!(env.run(&remote, TaskAction::Export).is_ok());
    assert!(env.run(&legacy, TaskAction::Export).is_ok());
    assert!(env.events.take().is_empty());

    let valid_item = TaskExportRecord::Item(agent_bus::TaskItem {
        id: "other-t1".into(),
        title: "Imported item".into(),
        state: TaskState::Open,
        priority: 2,
        created_by: "lead@other".into(),
        created_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
        updated_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
        version: 1,
        ..Default::default()
    });
    let valid_jsonl = format!("{}\n", serde_json::to_string(&valid_item).unwrap());

    // (a) Remote verified caller and legacy unverified caller are refused on import.
    assert!(
        env.run(
            &remote,
            TaskAction::Import(TaskImportRequest {
                jsonl: valid_jsonl.clone(),
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &legacy,
            TaskAction::Import(TaskImportRequest {
                jsonl: valid_jsonl.clone(),
            }),
        )
        .is_err()
    );
    assert!(env.events.take().is_empty());

    // (b) Row validation rejects every forged/inconsistent row even from the local CLI.
    let mk_ans_dec = |id: &str, q: &str| agent_bus::Decision {
        id: id.into(),
        kind: DecisionKind::Design,
        question: q.into(),
        question_sha256: question_sha256(q, &[]).unwrap(),
        needs: DecisionNeeds::Relay,
        asked_by: "lead@other".into(),
        asked_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
        status: DecisionStatus::Answered,
        answer_verbatim: "Yes".into(),
        answer_kind: AnswerKind::Verbatim,
        answered_by: "lead@other".into(),
        answered_host: "other".into(),
        answered_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 1, 0, 0),
        proof_kind: Some(ProofKind::Relayed),
        relayed_from_host: "phone".into(),
        relayed_msg_ref: "other:1".into(),
        ..Default::default()
    };

    let bad_records: Vec<(&str, TaskExportRecord)> = vec![
        ("missing proof_kind", {
            let mut d = mk_ans_dec("other-d1", "Q1?");
            d.proof_kind = None;
            TaskExportRecord::Decision(d)
        }),
        ("missing answered_by", {
            let mut d = mk_ans_dec("other-d2", "Q2?");
            d.answered_by.clear();
            TaskExportRecord::Decision(d)
        }),
        ("signed_presence proof", {
            let mut d = mk_ans_dec("other-d3", "Q3?");
            d.proof_kind = Some(ProofKind::SignedPresence);
            d.proof_key_id = "k1".into();
            d.proof_sig = "sig".into();
            TaskExportRecord::Decision(d)
        }),
        ("needs = signed", {
            let mut d = mk_ans_dec("other-d4", "Q4?");
            d.needs = DecisionNeeds::Signed;
            TaskExportRecord::Decision(d)
        }),
        ("question_sha256 mismatch", {
            let mut d = mk_ans_dec("other-d5", "Q5?");
            d.question_sha256 = sha('0');
            TaskExportRecord::Decision(d)
        }),
        ("relayed proof on person needs", {
            let mut d = mk_ans_dec("other-d6", "Q6?");
            d.needs = DecisionNeeds::Person;
            TaskExportRecord::Decision(d)
        }),
        ("open decision with answer fields", {
            let mut d = mk_ans_dec("other-d7", "Q7?");
            d.status = DecisionStatus::Open;
            TaskExportRecord::Decision(d)
        }),
        (
            "second head ref on existing (item, source)",
            TaskExportRecord::Ref(agent_bus::TaskRef {
                item_id: existing.id.clone(),
                source: "rmuxai".into(),
                line: "forged".into(),
                revision: sha('2'),
                subject: "second head".into(),
                verified_on: "other".into(),
                verified_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
                is_head: true,
                ..Default::default()
            }),
        ),
        (
            "invalid verified_on host on ref",
            TaskExportRecord::Ref(agent_bus::TaskRef {
                item_id: existing.id.clone(),
                source: "other-repo".into(),
                revision: sha('3'),
                verified_on: "bad host!".into(),
                verified_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
                is_head: true,
                ..Default::default()
            }),
        ),
        (
            "bad item id prefix",
            TaskExportRecord::Item(agent_bus::TaskItem {
                id: "bad.host-t1".into(),
                title: "Bad id".into(),
                state: TaskState::Open,
                priority: 2,
                created_by: "lead@hub".into(),
                ..Default::default()
            }),
        ),
        (
            "note author with bidi control char",
            TaskExportRecord::Note(agent_bus::TaskNote {
                item_id: existing.id.clone(),
                kind: agent_bus::TaskNoteKind::Note,
                author: "evil\u{202e}lead@hub".into(),
                body: "spoofed".into(),
                ..Default::default()
            }),
        ),
    ];

    for (label, rec) in bad_records {
        let jsonl = format!("{}\n", serde_json::to_string(&rec).unwrap());
        assert!(
            env.run(&local, TaskAction::Import(TaskImportRequest { jsonl }))
                .is_err(),
            "import unexpectedly accepted case: {label}"
        );
    }
    assert!(env.events.take().is_empty());

    // Valid import from the local store host succeeds.
    let TaskReply::Import(rep) = env
        .run(
            &local,
            TaskAction::Import(TaskImportRequest { jsonl: valid_jsonl }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(rep.items, 1);
}

#[test]
fn concurrent_set_needs_person_vs_relayed_answer_never_races() {
    let env = Arc::new(TaskTestEnv::new("hub"));
    let c = lead("hub");

    for round in 0..20 {
        let TaskReply::Decision(d) = env
            .run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    kind: DecisionKind::Design,
                    question: format!("Concurrent needs race round {round}?"),
                    ..Default::default()
                }),
            )
            .unwrap()
        else {
            panic!()
        };

        let barrier = Arc::new(Barrier::new(2));
        let (set_res, ans_res) = std::thread::scope(|s| {
            let e1 = Arc::clone(&env);
            let b1 = Arc::clone(&barrier);
            let id1 = d.id.clone();
            let h1 = s.spawn(move || {
                let caller = lead("hub");
                b1.wait();
                e1.run(
                    &caller,
                    TaskAction::DecideSetNeeds(DecisionSetNeedsRequest {
                        id: id1,
                        needs: DecisionNeeds::Person,
                    }),
                )
            });

            let e2 = Arc::clone(&env);
            let b2 = Arc::clone(&barrier);
            let id2 = d.id.clone();
            let h2 = s.spawn(move || {
                let caller = TaskCaller::local(
                    "hub",
                    "lead",
                    Some(AnswerProof::Relayed {
                        from_host: "phone".into(),
                        msg_ref: format!("hub:{}", round + 1),
                        msg_created_at: agent_bus::time_now(),
                    }),
                );
                b2.wait();
                e2.run(
                    &caller,
                    TaskAction::DecideAnswer(DecisionAnswerRequest {
                        id: id2,
                        answer_verbatim: "Relayed yes".into(),
                        ..Default::default()
                    }),
                )
            });
            (h1.join().unwrap(), h2.join().unwrap())
        });

        let TaskReply::DecisionDetail(det) = env
            .run(&c, TaskAction::DecideShow { id: d.id.clone() })
            .unwrap()
        else {
            panic!()
        };
        // Invariant: a person-needs decision is NEVER closed with a relayed proof.
        assert!(
            !(det.decision.status == DecisionStatus::Answered
                && det.decision.needs == DecisionNeeds::Person
                && det.decision.proof_kind == Some(ProofKind::Relayed)),
            "round {round}: race closed a person decision with relayed proof!"
        );
        match (set_res.is_ok(), ans_res.is_ok()) {
            (true, false) => {
                assert_eq!(det.decision.status, DecisionStatus::Open);
                assert_eq!(det.decision.needs, DecisionNeeds::Person);
            }
            (false, true) => {
                assert_eq!(det.decision.status, DecisionStatus::Answered);
                assert_eq!(det.decision.needs, DecisionNeeds::Relay);
                assert_eq!(det.decision.proof_kind, Some(ProofKind::Relayed));
            }
            other => panic!("round {round}: unexpected race outcome {other:?}"),
        }
    }
}

#[test]
fn owner_state_dead_ends_claim_reopen_and_blocked_release() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let worker = TaskCaller::local("laptop", "worker", None);
    let other = TaskCaller::local("laptop", "other", None);

    // 3(a) Pre-assigned owner can claim its own item; another worker cannot.
    let TaskReply::Item(assigned) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Pre-assigned task".into(),
                owner: "worker@laptop".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(assigned.owner, "worker@laptop");
    assert_eq!(assigned.assigned_by, "lead@hub");
    assert!(
        env.run(
            &other,
            TaskAction::Claim(TaskClaimRequest {
                id: assigned.id.clone(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    let TaskReply::Item(claimed) = env
        .run(
            &worker,
            TaskAction::Claim(TaskClaimRequest {
                id: assigned.id.clone(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(claimed.state, TaskState::InProgress);
    assert_eq!(claimed.owner, "worker@laptop");
    assert_eq!(claimed.assigned_by, "lead@hub");

    // 3(b) Reopening from done or cancelled clears owner.
    env.run(
        &worker,
        TaskAction::Done(TaskDoneRequest {
            id: assigned.id.clone(),
            note: "finished".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let TaskReply::Item(reopened_done) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: assigned.id.clone(),
                state: Some(TaskState::Open),
                note: "needs follow-up".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(reopened_done.state, TaskState::Open);
    assert_eq!(reopened_done.owner, "");
    assert_eq!(reopened_done.claim_host, "");
    assert_eq!(reopened_done.claim_agent, "");
    assert_eq!(reopened_done.assigned_by, "");

    // Reopen from cancelled also clears owner.
    env.run(
        &worker,
        TaskAction::Claim(TaskClaimRequest {
            id: assigned.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: assigned.id.clone(),
            state: Some(TaskState::Cancelled),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Item(reopened_cancelled) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: assigned.id.clone(),
                state: Some(TaskState::Open),
                note: "revived".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(reopened_cancelled.state, TaskState::Open);
    assert_eq!(reopened_cancelled.owner, "");

    // 3(c) Releasing a blocked item whose prev_state = in_progress resets prev_state = open
    // so unblock never restores an ownerless in_progress.
    env.run(
        &worker,
        TaskAction::Claim(TaskClaimRequest {
            id: assigned.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &worker,
        TaskAction::Block(TaskBlockRequest {
            id: assigned.id.clone(),
            reason: "waiting".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let TaskReply::Item(released_blk) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: assigned.id.clone(),
                release: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(released_blk.state, TaskState::Blocked);
    assert_eq!(released_blk.owner, "");
    assert_eq!(released_blk.prev_state, Some(TaskState::Open));

    let TaskReply::Item(unblocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: assigned.id.clone(),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked.state, TaskState::Open);
    assert_eq!(unblocked.owner, "");

    // Combined release + unblock on a blocked item with prev_state = in_progress
    // also restores open with empty owner.
    env.run(
        &worker,
        TaskAction::Claim(TaskClaimRequest {
            id: assigned.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &worker,
        TaskAction::Block(TaskBlockRequest {
            id: assigned.id.clone(),
            reason: "waiting again".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let TaskReply::Item(unblocked_and_released) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: assigned.id.clone(),
                unblock: true,
                release: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked_and_released.state, TaskState::Open);
    assert_eq!(unblocked_and_released.owner, "");
}

#[test]
fn import_rejects_overflowing_sequence_id() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let overflow_item = TaskExportRecord::Item(agent_bus::TaskItem {
        id: format!("hub-t{}", i64::MAX),
        title: "Overflow task".into(),
        state: TaskState::Open,
        priority: 2,
        created_by: "lead@hub".into(),
        ..Default::default()
    });
    assert!(
        env.run(
            &c,
            TaskAction::Import(TaskImportRequest {
                jsonl: format!("{}\n", serde_json::to_string(&overflow_item).unwrap()),
            }),
        )
        .is_err()
    );
    let overflow_dec = TaskExportRecord::Decision(agent_bus::Decision {
        id: format!("hub-d{}", i64::MAX),
        kind: DecisionKind::Design,
        question: "Overflow?".into(),
        question_sha256: question_sha256("Overflow?", &[]).unwrap(),
        needs: DecisionNeeds::Relay,
        asked_by: "lead@hub".into(),
        status: DecisionStatus::Open,
        ..Default::default()
    });
    assert!(
        env.run(
            &c,
            TaskAction::Import(TaskImportRequest {
                jsonl: format!("{}\n", serde_json::to_string(&overflow_dec).unwrap()),
            }),
        )
        .is_err()
    );
    // Subsequent local create still allocates hub-t1 cleanly.
    let fresh = env.create(&c, "Normal item");
    assert_eq!(fresh.id, "hub-t1");
}

#[test]
fn record_install_requires_verified_host_target_membership_and_records_checked_on() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Deploy laptop".into(),
                target_hosts: vec!["laptop".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.store
        .mutate_task_item(&t.id, None, |ctx| {
            ctx.item.state = "landed".into();
            ctx.item.green_revision = sha('a');
            Ok(())
        })
        .unwrap();
    env.events.take();

    // Unverified legacy caller refused.
    assert!(
        env.run(
            &TaskCaller::unverified("lead", None),
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: t.id.clone(),
                host: "laptop".into(),
                build_revision: sha('a'),
                source: TaskInstallSource::Manual,
            }),
        )
        .is_err()
    );

    // Host not in target_hosts refused.
    let err = env
        .run(
            &c,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: t.id.clone(),
                host: "phone".into(),
                build_revision: sha('a'),
                source: TaskInstallSource::Manual,
            }),
        )
        .unwrap_err();
    assert!(err.to_string().contains("target_hosts"), "{err:#}");
    assert!(env.events.take().is_empty());

    // Verified caller on "hub" recording target "laptop" succeeds and records checked_on="hub".
    let TaskReply::Item(installed) = env
        .run(
            &c,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: t.id.clone(),
                host: "laptop".into(),
                build_revision: sha('a'),
                source: TaskInstallSource::FleetBuild,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(installed.state, TaskState::Installed);
    let TaskReply::Detail(det) = env.run(&c, TaskAction::Show { id: t.id.clone() }).unwrap() else {
        panic!()
    };
    let last_note = det.notes.last().unwrap();
    assert_eq!(
        last_note.meta.get("checked_on"),
        Some(&serde_json::json!("hub"))
    );
}

#[test]
fn task_update_job_is_refused_and_names_task_check() {
    let env = TaskTestEnv::with_checks("hub", &[("rmuxai", "rmuxai-check")]);
    let local = lead("hub");
    let remote = TaskCaller::local("laptop", "worker", None);
    let remote_person = person("laptop", Some(AnswerProof::Person));
    let legacy = TaskCaller::unverified("worker", None);

    let TaskReply::Item(t) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Test update --job removal".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &remote,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &remote,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    env.events.take();

    // Local store-host caller, remote caller, and legacy caller are ALL refused
    // when passing `job_id` to `task update`, and the error names `agent task check`.
    for (label, caller) in [("local", &local), ("remote", &remote), ("legacy", &legacy)] {
        let err = env
            .run(
                caller,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    state: Some(TaskState::Green),
                    job_id: Some(17),
                    ..Default::default()
                })),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("agent task check"),
            "{label}: expected `agent task check` hint, got: {err:#}"
        );
    }
    assert!(env.events.take().is_empty());

    // Remote agent is REFUSED `--no-job`; remote Person CAN use `--no-job` with a note.
    let agent_err = env
        .run(
            &remote,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "ran tests on laptop".into(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        agent_err.to_string().contains("agent run --task"),
        "agent --no-job err = {agent_err:#}"
    );
    let TaskReply::Item(green_remote) = env
        .run(
            &remote_person,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "ran tests on laptop".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(green_remote.state, TaskState::Green);
}

#[test]
fn green_to_landed_requires_verified_host_land_check_and_head_ref() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let legacy = TaskCaller::unverified("lead", None);

    // Task in green with NO head ref.
    let no_ref = env.create(&c, "No ref");
    env.store
        .mutate_task_item(&no_ref.id, None, |ctx| {
            ctx.item.state = "green".into();
            Ok(())
        })
        .unwrap();
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "refs/remotes/origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("head revision"), "{err:#}");

    // Attach a head ref (which drops the unchecked green item back to review),
    // then confirm green as a person so green_revision is recorded, and verify
    // missing land_check, empty published_line, and legacy caller are all refused.
    let TaskReply::Item(dropped) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: sha('a'),
                    subject: "change".into(),
                    published: false,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(dropped.state, TaskState::Review);
    env.run(
        &person("hub", Some(AnswerProof::Person)),
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: no_ref.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "confirmed".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.events.take();

    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                state: Some(TaskState::Landed),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "   ".into(),
                    published_tip: String::new(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(
        env.run(
            &legacy,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "refs/remotes/origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(env.events.take().is_empty());

    // Verified host + non-empty published_line + head ref succeeds.
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_ref.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "refs/remotes/origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(landed.state, TaskState::Landed);
    let TaskReply::Detail(det) = env
        .run(
            &c,
            TaskAction::Show {
                id: no_ref.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(det.refs[0].published);
    let note = det.notes.last().unwrap();
    assert_eq!(note.meta.get("checked_on"), Some(&serde_json::json!("hub")));
    assert_eq!(
        note.meta.get("published_line"),
        Some(&serde_json::json!("refs/remotes/origin/main"))
    );
}

#[test]
fn raised_floor_after_ask_enforced_at_answer() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    // Ask under default relay floor.
    let TaskReply::Decision(d) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                kind: DecisionKind::Install,
                question: "Install release?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(d.needs, DecisionNeeds::Relay);

    // Reload service against the same DB with tasks.floors.install raised to "person".
    let mut raised_cfg = Config {
        host: "hub".into(),
        ..Default::default()
    };
    raised_cfg
        .unmarshal_json(br#"{"tasks":{"floors":{"install":"person"}}}"#)
        .unwrap();
    let raised_svc = AgentService::new(
        raised_cfg,
        Arc::clone(&env.store),
        Arc::new(NoTerm),
        Arc::new(agent_backend::new_registry()),
        "",
    );

    // Relayed proof is now refused even though stored needs is "relay".
    let relayed = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:50".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    let err = raised_svc
        .tasks(
            &relayed,
            TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "Relayed yes".into(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("person"), "{err:#}");

    // Direct person proof satisfies the raised floor and closes the decision.
    let TaskReply::DecisionAnswered(ans) = raised_svc
        .tasks(
            &person("laptop", Some(AnswerProof::Person)),
            TaskRequest::new(TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "Approved in terminal".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ans.decision.status, DecisionStatus::Answered);
}

#[test]
fn ready_queue_blocking_decision_emits_task_events() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let t = env.create(&c, "Ready task");
    env.events.take();

    // Non-blocking decision on task emits only CHANGED_DECISIONS.
    env.run(
        &c,
        TaskAction::DecideAsk(DecisionAskRequest {
            item_id: t.id.clone(),
            blocking: false,
            question: "FYI?".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let evs = env.events.take();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].what, CHANGED_DECISIONS);

    // Blocking decision on open task emits CHANGED_DECISIONS AND CHANGED_TASKS(t.id).
    let TaskReply::Decision(d_blk) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                item_id: t.id.clone(),
                blocking: true,
                question: "Block ready queue?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    let evs = env.events.take();
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].what, CHANGED_DECISIONS);
    assert_eq!(evs[0].id, d_blk.id);
    assert_eq!(evs[1].what, CHANGED_TASKS);
    assert_eq!(evs[1].id, t.id);

    // Answering the blocking decision on the still-open (non-blocked) task emits
    // both CHANGED_DECISIONS and CHANGED_TASKS(t.id) because task ready changed.
    let TaskReply::DecisionAnswered(ans) = env
        .run(
            &person("hub", Some(AnswerProof::Person)),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d_blk.id.clone(),
                answer_verbatim: "Go ahead".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(ans.unblocked.is_empty());
    let evs = env.events.take();
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].what, CHANGED_DECISIONS);
    assert_eq!(evs[0].id, d_blk.id);
    assert_eq!(evs[1].what, CHANGED_TASKS);
    assert_eq!(evs[1].id, t.id);
}

#[test]
fn manual_block_vs_decision_block_auto_unblock() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));

    // Manual block (--reason only) + later blocking decision does NOT auto-unblock.
    let manual = env.create(&c, "Manual hold");
    let TaskReply::Blocked(b1) = env
        .run(
            &c,
            TaskAction::Block(TaskBlockRequest {
                id: manual.id.clone(),
                reason: "waiting on hardware".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!b1.blocked_by_decision);

    let TaskReply::Blocked(b2) = env
        .run(
            &c,
            TaskAction::Block(TaskBlockRequest {
                id: manual.id.clone(),
                ask: Some(DecisionAskRequest {
                    question: "Also choose config?".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!b2.blocked_by_decision);

    let TaskReply::DecisionAnswered(ans_manual) = env
        .run(
            &p,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: b2.decision_id,
                answer_verbatim: "Config A".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(ans_manual.unblocked.is_empty());
    let TaskReply::Detail(det) = env
        .run(
            &c,
            TaskAction::Show {
                id: manual.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(det.item.state, TaskState::Blocked);
    assert!(!det.item.blocked_by_decision);

    // Explicit unblock clears it.
    let TaskReply::Item(unblocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: manual.id.clone(),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked.state, TaskState::Open);

    // Decision block (--ask) DOES auto-unblock when answered.
    let dec_task = env.create(&c, "Decision hold");
    let TaskReply::Blocked(b3) = env
        .run(
            &c,
            TaskAction::Block(TaskBlockRequest {
                id: dec_task.id.clone(),
                ask: Some(DecisionAskRequest {
                    question: "Ship?".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(b3.blocked_by_decision);
    let TaskReply::DecisionAnswered(ans_dec) = env
        .run(
            &p,
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: b3.decision_id,
                answer_verbatim: "Ship it".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ans_dec.unblocked, vec![dec_task.id.clone()]);
}

#[test]
fn empty_update_refused_without_version_bump_or_event() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let t = env.create(&c, "No-op guard");
    assert_eq!(t.version, 1);
    env.events.take();

    // Completely empty update refused.
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                ..Default::default()
            })),
        )
        .is_err()
    );
    // Whitespace-only note refused.
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                note: "   \n\t ".into(),
                ..Default::default()
            })),
        )
        .is_err()
    );
    assert!(env.events.take().is_empty());
    let TaskReply::Detail(det) = env.run(&c, TaskAction::Show { id: t.id.clone() }).unwrap() else {
        panic!()
    };
    assert_eq!(det.item.version, 1);
}

#[test]
fn identity_text_validation_on_legacy_caller_and_wire_fields() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");

    // 10(c) Legacy None caller with control chars, bidi/format chars, or >128 chars refused.
    let overlong = "a".repeat(129);
    for bad_agent in [
        "worker\nfake",
        "worker\x1b[31m",
        "worker\u{202e}spoof",
        "worker\u{200b}zwsp",
        overlong.as_str(),
    ] {
        assert!(
            env.run(
                &TaskCaller::unverified(bad_agent, None),
                TaskAction::Create(TaskCreateRequest {
                    title: "Spoofed".into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "legacy caller unexpectedly accepted {bad_agent:?}"
        );
    }

    let TaskReply::Decision(d) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                question: "Check relay fields?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };

    // 10(c) relayed_msg_ref with control/bidi/overlong text refused.
    for bad_ref in ["hub:1\nspoof", "hub:\u{202e}1", overlong.as_str()] {
        assert!(
            env.run(
                &TaskCaller::local(
                    "hub",
                    "lead",
                    Some(AnswerProof::Relayed {
                        from_host: "phone".into(),
                        msg_ref: bad_ref.into(),
                        msg_created_at: agent_bus::time_now(),
                    }),
                ),
                TaskAction::DecideAnswer(DecisionAnswerRequest {
                    id: d.id.clone(),
                    answer_verbatim: "Yes".into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "relayed_msg_ref unexpectedly accepted {bad_ref:?}"
        );
    }

    // 10(d) relayed_from_host must pass validate_host when non-empty.
    for bad_host in ["bad host", "   ", "phone\n", "phone.local", "../etc"] {
        assert!(
            env.run(
                &TaskCaller::local(
                    "hub",
                    "lead",
                    Some(AnswerProof::Relayed {
                        from_host: bad_host.into(),
                        msg_ref: "hub:99".into(),
                        msg_created_at: agent_bus::time_now(),
                    }),
                ),
                TaskAction::DecideAnswer(DecisionAnswerRequest {
                    id: d.id.clone(),
                    answer_verbatim: "Yes".into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "relayed_from_host unexpectedly accepted {bad_host:?}"
        );
    }

    // Relayed proof whose msg_ref host does not match caller's verified host is refused.
    let wrong_host_err = env
        .run(
            &TaskCaller::local(
                "laptop",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:99".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "wrong ref host".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        wrong_host_err
            .to_string()
            .contains("does not match caller's verified host"),
        "wrong host msg_ref err = {wrong_host_err:#}"
    );

    // Valid relayed_from_host and valid msg_ref succeed.
    let TaskReply::DecisionAnswered(ans) = env
        .run(
            &TaskCaller::local(
                "hub",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:99".into(),
                    msg_created_at: agent_bus::time_now(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "Yes".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ans.decision.relayed_from_host, "phone");
    assert_eq!(ans.decision.relayed_msg_ref, "hub:99");
}

#[test]
fn relay_timestamp_single_line_fields_and_install_40_hex_validation() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");

    // Finding 6(a): store refuses newlines and control chars in single-line fields.
    for bad in ["line1\nline2", "bad\rline", "esc\x1b[31mred"] {
        assert!(
            env.run(
                &c,
                TaskAction::Create(TaskCreateRequest {
                    title: bad.into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "title should reject {bad:?}"
        );
        assert!(
            env.run(
                &c,
                TaskAction::Create(TaskCreateRequest {
                    title: "ok".into(),
                    source: bad.into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "source should reject {bad:?}"
        );
        assert!(
            env.run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    question: bad.into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "question should reject {bad:?}"
        );
        assert!(
            env.run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    question: "ok?".into(),
                    recommendation: bad.into(),
                    ..Default::default()
                }),
            )
            .is_err(),
            "recommendation should reject {bad:?}"
        );
        assert!(
            env.run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    question: "ok?".into(),
                    options: vec![DecisionOption {
                        key: "A".into(),
                        label: bad.into(),
                        detail: String::new(),
                    }],
                    ..Default::default()
                }),
            )
            .is_err(),
            "option label should reject {bad:?}"
        );
        assert!(
            env.run(
                &c,
                TaskAction::DecideAsk(DecisionAskRequest {
                    question: "ok?".into(),
                    options: vec![DecisionOption {
                        key: bad.into(),
                        label: "ok".into(),
                        detail: String::new(),
                    }],
                    ..Default::default()
                }),
            )
            .is_err(),
            "option key should reject {bad:?}"
        );
    }

    // Create valid task and move to landed to test line control-char refusal and
    // 40-hex build_revision enforcement on record_install (Finding 7).
    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Install check".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["laptop".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat\nbad".into(),
                    revision: sha('a'),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .is_err(),
        "line with newline must be refused"
    );
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: sha('a'),
                source_url: "github.com/example/rmuxai".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &person("hub", Some(AnswerProof::Person)),
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "green".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('a'),
                source_url: "github.com/example/rmuxai".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    for bad_build in ["abc1234", "éééééééééééééééééééé", "not-a-sha"] {
        assert!(
            env.run(
                &c,
                TaskAction::RecordInstall(TaskRecordInstallRequest {
                    item_id: t.id.clone(),
                    host: "laptop".into(),
                    build_revision: bad_build.into(),
                    source: TaskInstallSource::Manual,
                }),
            )
            .is_err(),
            "record_install should reject non-40-hex build_revision {bad_build:?}"
        );
    }

    // Finding 3: store rejects relayed proof with zero or pre-decision msg_created_at.
    let TaskReply::Decision(d) = env
        .run(
            &c,
            TaskAction::DecideAsk(DecisionAskRequest {
                question: "Ship now?".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    let zero_err = env
        .run(
            &TaskCaller::local(
                "hub",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:1".into(),
                    msg_created_at: BusTime::zero(),
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "yes".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        zero_err.to_string().contains("requires msg_created_at"),
        "zero msg_created_at err = {zero_err:#}"
    );

    let older = BusTime(d.asked_at.0 - chrono::Duration::seconds(5));
    let older_err = env
        .run(
            &TaskCaller::local(
                "hub",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:1".into(),
                    msg_created_at: older,
                }),
            ),
            TaskAction::DecideAnswer(DecisionAnswerRequest {
                id: d.id.clone(),
                answer_verbatim: "old message".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        older_err.to_string().contains("before decision"),
        "older msg_created_at err = {older_err:#}"
    );
}

#[test]
fn record_check_transitions_review_to_green_and_rejects_unverified_or_non_passing() {
    // 0. With default empty `tasks.checks`, even a promoted clean exit-0 check cannot move green.
    let unreg_env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let head_sha = sha('a');
    let other_sha = sha('b');
    let script_sha = "cd".repeat(32);

    let TaskReply::Item(ut) = unreg_env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Unregistered source".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    unreg_env
        .run(
            &c,
            TaskAction::Claim(TaskClaimRequest {
                id: ut.id.clone(),
                ..Default::default()
            }),
        )
        .unwrap();
    unreg_env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: ut.id.clone(),
                state: Some(TaskState::Review),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: head_sha.clone(),
                    subject: "feat".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap();
    let TaskReply::CheckRecorded(unreg_rep) = unreg_env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: ut.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: script_sha.clone(),
                cwd: "/var/tmp/scripts".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: head_sha.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!unreg_rep.moved_to_green);
    assert_eq!(unreg_rep.item.state, TaskState::Review);
    assert!(
        unreg_rep.reason.contains("no registered check")
            && unreg_rep.reason.contains("agent run --promote")
            && unreg_rep.reason.contains("agent task config checks set"),
        "unregistered reason = {}",
        unreg_rep.reason
    );

    // Now test with `rmuxai -> rmuxai-check` registered.
    let env = TaskTestEnv::with_checks("hub", &[("rmuxai", "rmuxai-check")]);

    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Check gate".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: head_sha.clone(),
                subject: "feat".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    let base = TaskRecordCheckRequest {
        item_id: t.id.clone(),
        job_id: 7,
        script: "rmuxai-check".into(),
        promoted_script: "rmuxai-check".into(),
        sha256: script_sha.clone(),
        cwd: "/var/tmp/scripts".into(),
        source_dir: "/var/tmp/wt".into(),
        source: "rmuxai".into(),
        revision: head_sha.clone(),
        local_changes: 0,
        exit_code: Some(0),
        not_run: false,
        ..Default::default()
    };

    // 1. Legacy unverified caller is refused.
    assert!(
        env.run(
            &TaskCaller::unverified("worker", None),
            TaskAction::RecordCheck(base.clone()),
        )
        .is_err()
    );

    // 2. Invalid local_changes or non-40-hex revision is refused.
    assert!(
        env.run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                local_changes: 2,
                ..base.clone()
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                revision: "deadbeef".into(),
                ..base.clone()
            }),
        )
        .is_err()
    );

    // 3. Item in `in_progress` (not `review`) records check note without moving state.
    let TaskReply::CheckRecorded(rep) = env.run(&c, TaskAction::RecordCheck(base.clone())).unwrap()
    else {
        panic!()
    };
    assert!(!rep.moved_to_green);
    assert_eq!(rep.item.state, TaskState::InProgress);
    assert!(rep.reason.contains("not review"), "reason = {}", rep.reason);

    // Move item to `review`.
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();

    // 4. Non-passing conditions (including plain script and wrong promoted script)
    // each leave state in `review` and record a check note.
    let bad_cases = [
        (
            "plain_script_not_promoted",
            TaskRecordCheckRequest {
                promoted_script: String::new(),
                ..base.clone()
            },
            "plain script",
        ),
        (
            "wrong_promoted_script",
            TaskRecordCheckRequest {
                script: "other-check".into(),
                promoted_script: "other-check".into(),
                ..base.clone()
            },
            "does not match registered check",
        ),
        (
            "not_run",
            TaskRecordCheckRequest {
                not_run: true,
                exit_code: None,
                ..base.clone()
            },
            "did not run",
        ),
        (
            "exit_nonzero",
            TaskRecordCheckRequest {
                exit_code: Some(2),
                ..base.clone()
            },
            "exit code 2",
        ),
        (
            "local_changes",
            TaskRecordCheckRequest {
                local_changes: 1,
                ..base.clone()
            },
            "local changes",
        ),
        (
            "no_source_dir",
            TaskRecordCheckRequest {
                local_changes: -1,
                revision: String::new(),
                ..base.clone()
            },
            "no source directory",
        ),
        (
            "wrong_revision",
            TaskRecordCheckRequest {
                revision: other_sha,
                ..base.clone()
            },
            "does not match head revision",
        ),
    ];
    for (label, req, expect_sub) in bad_cases {
        let TaskReply::CheckRecorded(rep) = env.run(&c, TaskAction::RecordCheck(req)).unwrap()
        else {
            panic!("{label}")
        };
        assert!(!rep.moved_to_green, "{label} should not move to green");
        assert_eq!(rep.item.state, TaskState::Review, "{label}");
        assert!(
            rep.reason.contains(expect_sub),
            "{label}: reason = {:?}",
            rep.reason
        );
    }

    // 5. Passing registered promoted check from verified remote host `laptop`
    // moves `review -> green`, emits CHANGED_TASKS, and records `laptop:7`,
    // promoted script name, and sha256 in the check note and meta.
    env.events.take();
    let remote = TaskCaller::local("laptop", "worker", None);
    let TaskReply::CheckRecorded(rep) = env.run(&remote, TaskAction::RecordCheck(base)).unwrap()
    else {
        panic!()
    };
    assert!(rep.moved_to_green);
    assert_eq!(rep.item.state, TaskState::Green);
    assert!(rep.reason.is_empty());
    let evs = env.events.take();
    assert!(
        evs.iter().any(|e| e.what == CHANGED_TASKS && e.id == t.id),
        "expected CHANGED_TASKS event: {evs:?}"
    );

    let TaskReply::Detail(det) = env.run(&c, TaskAction::Show { id: t.id }).unwrap() else {
        panic!()
    };
    let last_note = det.notes.last().unwrap();
    assert_eq!(last_note.kind, TaskNoteKind::Check);
    assert_eq!(last_note.author, "worker@laptop");
    assert!(
        last_note.body.contains("laptop:7")
            && last_note.body.contains("promoted rmuxai-check")
            && last_note.body.contains("cdcdcdcdcdcd")
            && last_note.body.contains("review -> green"),
        "body = {:?}",
        last_note.body
    );
    assert_eq!(
        last_note.meta.get("job_host"),
        Some(&serde_json::json!("laptop"))
    );
    assert_eq!(
        last_note.meta.get("job_ref"),
        Some(&serde_json::json!("laptop:7"))
    );
    assert_eq!(
        last_note.meta.get("promoted_script"),
        Some(&serde_json::json!("rmuxai-check"))
    );
    assert_eq!(
        last_note.meta.get("sha256"),
        Some(&serde_json::json!(script_sha))
    );
}

#[test]
fn no_job_green_requires_person_proof_and_refuses_agents_and_relays() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));

    let t = env.create(&c, "Manual green guard");
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();

    let no_job_req = || {
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "manual override".into(),
            ..Default::default()
        }))
    };

    // 1. Agent refused, telling it to run `agent run --task`.
    let err = env.run(&c, no_job_req()).unwrap_err();
    assert!(
        err.to_string().contains("agent run --task"),
        "agent err = {err:#}"
    );

    // 2. Relayed caller refused, telling it to run `agent run --task`.
    let relayed = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:1".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    let err = env.run(&relayed, no_job_req()).unwrap_err();
    assert!(
        err.to_string().contains("agent run --task"),
        "relayed err = {err:#}"
    );
    let relayed_empty_agent = TaskCaller::local(
        "hub",
        "",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:1".into(),
            msg_created_at: agent_bus::time_now(),
        }),
    );
    let err = env.run(&relayed_empty_agent, no_job_req()).unwrap_err();
    assert!(
        err.to_string().contains("relayed proof"),
        "relayed proof err = {err:#}"
    );

    // 3. Legacy unverified caller and proof-less person caller refused.
    assert!(
        env.run(
            &TaskCaller::unverified("", Some(AnswerProof::Person)),
            no_job_req()
        )
        .is_err()
    );
    assert!(
        env.run(&TaskCaller::local("hub", "", None), no_job_req())
            .is_err()
    );

    // 4. Interactive Person proof succeeds and records proof_kind.
    let TaskReply::Item(green) = env.run(&p, no_job_req()).unwrap() else {
        panic!()
    };
    assert_eq!(green.state, TaskState::Green);
    let TaskReply::Detail(det) = env.run(&c, TaskAction::Show { id: t.id }).unwrap() else {
        panic!()
    };
    let last_note = det.notes.last().unwrap();
    assert_eq!(
        last_note.meta.get("proof_kind"),
        Some(&serde_json::json!("cli_unverified_person"))
    );
    assert_eq!(last_note.meta.get("no_job"), Some(&serde_json::json!(true)));
}

#[test]
fn green_revision_invalidated_on_new_head_ref_and_enforced_at_landed() {
    let env = TaskTestEnv::with_checks("hub", &[("rmuxai", "rmuxai-check")]);
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));
    let commit_x = sha('1');
    let commit_y = sha('2');
    let commit_z = sha('3');

    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Bind green to checked revision".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: commit_x.clone(),
                subject: "revision X".into(),
                published: false,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // 1. Passing check on commit X moves review -> green and records green_revision = X.
    let TaskReply::CheckRecorded(rep) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "aa".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: commit_x.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(rep.moved_to_green);
    assert_eq!(rep.item.state, TaskState::Green);
    assert_eq!(rep.item.green_revision, commit_x);

    // 2. Re-attaching the SAME revision X (e.g. published = true) stays green.
    let TaskReply::Item(same) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: commit_x.clone(),
                    subject: "revision X".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(same.state, TaskState::Green);
    assert_eq!(same.green_revision, commit_x);

    // 3. Trying to attach revision Y and land in ONE update while green is refused.
    let land_err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: commit_y.clone(),
                    subject: "revision Y".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: commit_y.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        land_err.to_string().contains("invalidating green"),
        "err = {land_err:#}"
    );

    // 4. Attaching revision Y while green drops the task back to review and clears green_revision with a note.
    let TaskReply::Item(dropped) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: commit_y.clone(),
                    subject: "revision Y".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(dropped.state, TaskState::Review);
    assert!(dropped.green_revision.is_empty());
    let TaskReply::Detail(det) = env.run(&c, TaskAction::Show { id: t.id.clone() }).unwrap() else {
        panic!()
    };
    assert!(
        det.notes
            .last()
            .unwrap()
            .body
            .contains("returned to review"),
        "notes = {:?}",
        det.notes
    );

    // 5. Move back to green on Y, block (prev_state = green), then attach commit Z while blocked:
    // prev_state must drop to `review`, green_revision cleared, and unblock restores `review` (not `green`).
    let TaskReply::Item(green_y) = env
        .run(
            &p,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "person checked Y".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(green_y.state, TaskState::Green);
    assert_eq!(green_y.green_revision, commit_y);

    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Blocked),
            note: "waiting on review".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Item(still_blocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "feat".into(),
                    revision: commit_z.clone(),
                    subject: "revision Z".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(still_blocked.state, TaskState::Blocked);
    assert_eq!(still_blocked.prev_state, Some(TaskState::Review));
    assert!(still_blocked.green_revision.is_empty());
    let TaskReply::Detail(det_b) = env.run(&c, TaskAction::Show { id: t.id.clone() }).unwrap()
    else {
        panic!()
    };
    assert!(
        det_b
            .notes
            .last()
            .unwrap()
            .body
            .contains("prev_state green -> review"),
        "blocked inv notes = {:?}",
        det_b.notes
    );

    // Unblock restores `review`, never `green`.
    let TaskReply::Item(unblocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked.state, TaskState::Review);

    // 6. Check Z to green, verify green -> landed refuses when green_revision != head_ref,
    // and succeeds when they match.
    let TaskReply::CheckRecorded(chk_z) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 2,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "aa".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: commit_z.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(chk_z.moved_to_green);
    assert_eq!(chk_z.item.green_revision, commit_z);

    env.store
        .mutate_task_item(&t.id, None, |ctx| {
            ctx.item.green_revision = commit_x.clone();
            Ok(())
        })
        .unwrap();
    let mismatch_err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: commit_z.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        mismatch_err
            .to_string()
            .contains("does not match green_revision"),
        "mismatch err = {mismatch_err:#}"
    );

    env.store
        .mutate_task_item(&t.id, None, |ctx| {
            ctx.item.green_revision = commit_z.clone();
            Ok(())
        })
        .unwrap();
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: commit_z.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(landed.state, TaskState::Landed);
    assert_eq!(landed.green_revision, commit_z);
}

#[test]
fn record_check_requires_item_repo_and_only_matches_item_repo_head_ref() {
    let env = TaskTestEnv::with_checks(
        "hub",
        &[("rmuxai", "rmuxai-check"), ("other-repo", "other-check")],
    );
    let c = lead("hub");
    let sha_a = sha('a');
    let sha_b = sha('b');
    let sha_c = sha('c');

    // 1. Task with empty `item.repo` cannot go green via check even with a head ref in a registered repo.
    let no_repo = env.create(&c, "No item repo");
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: no_repo.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: no_repo.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha_a.clone(),
                subject: "feat".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::CheckRecorded(no_repo_rep) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: no_repo.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "ab".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: sha_a.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!no_repo_rep.moved_to_green);
    assert_eq!(no_repo_rep.item.state, TaskState::Review);
    assert!(
        no_repo_rep.reason.contains("task has no source set"),
        "reason = {}",
        no_repo_rep.reason
    );

    // 2. Task with `item.repo = "rmuxai"` and ONLY a head ref for `"other-repo"`:
    // running `other-check` on `other-repo` stays review and names expected vs seen repo.
    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Source binding".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "other-repo".into(),
                line: "feat".into(),
                revision: sha_b.clone(),
                subject: "other".into(),
                published: true,
                source_url: "github.com/example/other-repo".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::CheckRecorded(other_rep) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 2,
                script: "other-check".into(),
                promoted_script: "other-check".into(),
                sha256: "cd".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/other".into(),
                source: "other-repo".into(),
                revision: sha_b.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!other_rep.moved_to_green);
    assert_eq!(other_rep.item.state, TaskState::Review);
    assert!(
        other_rep.reason.contains("rmuxai") && other_rep.reason.contains("other-repo"),
        "expected both repos in reason, got: {}",
        other_rep.reason
    );

    // 3. Attach a second head ref for `rmuxai` at sha_a (now TWO head refs: rmuxai + other-repo).
    // A check from a third repo (`third-repo`, sha_c) reports BOTH expected repo and seen repo
    // (never falsely saying "task has no head git ref").
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha_a.clone(),
                subject: "rmuxai feat".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::CheckRecorded(third_rep) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 3,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "ef".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/third".into(),
                source: "third-repo".into(),
                revision: sha_c.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!third_rep.moved_to_green);
    assert!(
        third_rep.reason.contains("third-repo")
            && third_rep.reason.contains("rmuxai")
            && !third_rep.reason.contains("has no head revision"),
        "third-repo reason = {}",
        third_rep.reason
    );

    // 4. Only `rmuxai-check` on `rmuxai`'s head ref `sha_a` moves the task green.
    let TaskReply::CheckRecorded(ok_rep) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 4,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: "ef".repeat(32),
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/rmuxai".into(),
                source: "rmuxai".into(),
                revision: sha_a.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(ok_rep.moved_to_green, "reason = {}", ok_rep.reason);
    assert_eq!(ok_rep.item.state, TaskState::Green);
    assert_eq!(ok_rep.item.green_revision, sha_a);
}

#[test]
fn record_check_enforces_pinned_sha256_when_configured() {
    let good_sha = "12".repeat(32);
    let bad_sha = "34".repeat(32);
    let env = TaskTestEnv::with_pinned_checks("hub", &[("rmuxai", "rmuxai-check", &good_sha)]);
    let c = lead("hub");
    let head = sha('9');

    let TaskReply::Item(t) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Pinned sha check".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: head.clone(),
                subject: "feat".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // Wrong content sha256 with matching promoted script name stays review.
    let TaskReply::CheckRecorded(wrong) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: bad_sha,
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: head.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!wrong.moved_to_green);
    assert_eq!(wrong.item.state, TaskState::Review);
    assert!(
        wrong.reason.contains("pinned sha256"),
        "wrong sha reason = {}",
        wrong.reason
    );

    // Exact pinned sha256 moves review -> green.
    let TaskReply::CheckRecorded(ok) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 2,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: good_sha,
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: head.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(ok.moved_to_green, "reason = {}", ok.reason);
    assert_eq!(ok.item.state, TaskState::Green);
    assert_eq!(ok.item.green_revision, head);
}

#[test]
fn task_config_checks_pin_rm_floors_remote_refusal_and_record_check() {
    // Store with EMPTY app config (simulating `agent bus run --saved` with default config).
    let env = TaskTestEnv::new("hub");
    let local = lead("hub");
    let remote = TaskCaller::local("laptop", "worker", None);
    let legacy = TaskCaller::unverified("worker", None);
    let head = sha('e');

    // 1. Initially empty checks and default `relay` floors.
    let TaskReply::Config(cfg0) = env.run(&local, TaskAction::ConfigShow).unwrap() else {
        panic!()
    };
    assert_eq!(cfg0.store_host, "hub");
    assert!(cfg0.checks.is_empty());
    assert_eq!(cfg0.floors.design, DecisionNeeds::Relay);
    assert_eq!(cfg0.floors.install, DecisionNeeds::Relay);
    assert_eq!(cfg0.floors.push, DecisionNeeds::Relay);
    assert_eq!(cfg0.floors.delete, DecisionNeeds::Relay);

    // Create a review task for `rmuxai`; `Show` reports `registered_check = None`.
    let TaskReply::Item(t) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Registry check".into(),
                source: "rmuxai".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &local,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: head.clone(),
                subject: "feat".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Detail(det0) = env
        .run(&local, TaskAction::Show { id: t.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert!(det0.registered_check.is_none());

    // 2. Remote and legacy callers are refused on all config writes, while ConfigShow works.
    let TaskReply::Config(remote_show) = env.run(&remote, TaskAction::ConfigShow).unwrap() else {
        panic!()
    };
    assert_eq!(remote_show.store_host, "hub");
    for (label, caller) in [("remote", &remote), ("legacy", &legacy)] {
        let e1 = env
            .run(
                caller,
                TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                    source: "rmuxai".into(),
                    script: "rmuxai-check".into(),
                    pin: false,
                }),
            )
            .unwrap_err();
        assert!(
            e1.to_string().contains("store host"),
            "{label} set check err = {e1:#}"
        );
        let e2 = env
            .run(
                caller,
                TaskAction::ConfigRmCheck {
                    source: "rmuxai".into(),
                },
            )
            .unwrap_err();
        assert!(
            e2.to_string().contains("store host"),
            "{label} rm check err = {e2:#}"
        );
        let e3 = env
            .run(
                caller,
                TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                    kind: DecisionKind::Install,
                    floor: DecisionNeeds::Person,
                }),
            )
            .unwrap_err();
        assert!(
            e3.to_string().contains("store host"),
            "{label} set floor err = {e3:#}"
        );
    }

    // 3. Register by name in `task_meta` (without `--pin`), verify Show & RecordCheck use it.
    let TaskReply::Config(cfg1) = env
        .run(
            &local,
            TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                source: "rmuxai".into(),
                script: "rmuxai-check".into(),
                pin: false,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(cfg1.checks["rmuxai"].name, "rmuxai-check");
    assert!(cfg1.checks["rmuxai"].sha256.is_empty());
    let TaskReply::Detail(det1) = env
        .run(&local, TaskAction::Show { id: t.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        det1.registered_check.as_ref().map(|c| c.name.as_str()),
        Some("rmuxai-check")
    );

    // 4. `--pin` refuses when script is not in this host's `scripts` table, then succeeds once promoted.
    let pin_err = env
        .run(
            &local,
            TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                source: "rmuxai".into(),
                script: "rmuxai-check".into(),
                pin: true,
            }),
        )
        .unwrap_err();
    assert!(
        pin_err.to_string().contains("agent run --promote"),
        "pin missing err = {pin_err:#}"
    );

    let sha_good = "ab".repeat(32);
    let sha_wrong = "cd".repeat(32);
    env.store
        .set_script(&PromotedScript {
            name: "rmuxai-check".into(),
            sha256: sha_good.clone(),
            source: "/var/tmp/check.sh".into(),
            promoted_by: "user".into(),
            promoted_at: Time::now(),
        })
        .unwrap();
    let TaskReply::Config(cfg2) = env
        .run(
            &local,
            TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                source: "rmuxai".into(),
                script: "rmuxai-check".into(),
                pin: true,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(cfg2.checks["rmuxai"].sha256, sha_good);

    // RecordCheck enforces the pinned sha256 from `task_meta` (wrong sha stays review, good sha moves green).
    let TaskReply::CheckRecorded(wrong_rep) = env
        .run(
            &remote,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 1,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: sha_wrong,
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: head.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(!wrong_rep.moved_to_green);
    assert!(
        wrong_rep.reason.contains("pinned sha256"),
        "reason = {}",
        wrong_rep.reason
    );

    let TaskReply::CheckRecorded(ok_rep) = env
        .run(
            &remote,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: t.id.clone(),
                job_id: 2,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: sha_good,
                cwd: "/var/tmp".into(),
                source_dir: "/var/tmp/wt".into(),
                source: "rmuxai".into(),
                revision: head.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(ok_rep.moved_to_green, "reason = {}", ok_rep.reason);
    assert_eq!(ok_rep.item.state, TaskState::Green);
    assert_eq!(ok_rep.item.green_revision, head);

    // 5. Removing check clears it and subsequent removal errors.
    let TaskReply::Config(cfg3) = env
        .run(
            &local,
            TaskAction::ConfigRmCheck {
                source: "rmuxai".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(cfg3.checks.is_empty());
    assert!(
        env.run(
            &local,
            TaskAction::ConfigRmCheck {
                source: "rmuxai".into(),
            },
        )
        .is_err()
    );

    // 6. Floors: `signed` is refused; `install -> person` persists in `task_meta` and is enforced on `decide ask`.
    let signed_err = env
        .run(
            &local,
            TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                kind: DecisionKind::Install,
                floor: DecisionNeeds::Signed,
            }),
        )
        .unwrap_err();
    assert!(
        signed_err.to_string().contains("no signing is configured"),
        "signed floor err = {signed_err:#}"
    );
    let TaskReply::Config(cfg4) = env
        .run(
            &local,
            TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest {
                kind: DecisionKind::Install,
                floor: DecisionNeeds::Person,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(cfg4.floors.install, DecisionNeeds::Person);
    assert_eq!(cfg4.floors.design, DecisionNeeds::Relay);

    let relay_err = env
        .run(
            &local,
            TaskAction::DecideAsk(DecisionAskRequest {
                item_id: String::new(),
                kind: DecisionKind::Install,
                blocking: false,
                question: "Install new hub build?".into(),
                options: vec![],
                recommendation: String::new(),
                needs: Some(DecisionNeeds::Relay),
            }),
        )
        .unwrap_err();
    assert!(
        relay_err
            .to_string()
            .contains("requires at least needs = \"person\""),
        "floor refusal err = {relay_err:#}"
    );
    let TaskReply::Decision(dec) = env
        .run(
            &local,
            TaskAction::DecideAsk(DecisionAskRequest {
                item_id: String::new(),
                kind: DecisionKind::Install,
                blocking: false,
                question: "Install new hub build?".into(),
                options: vec![],
                recommendation: String::new(),
                needs: None,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        dec.needs,
        DecisionNeeds::Person,
        "task_meta floor must default install decision to person"
    );

    // 7. Fallback: an env with app-config checks/floors uses them while `task_meta` has none,
    // and `task_meta` overrides once set.
    let fallback_env = TaskTestEnv::with_checks("hub", &[("legacy-repo", "legacy-check")]);
    let TaskReply::Config(fb0) = fallback_env.run(&local, TaskAction::ConfigShow).unwrap() else {
        panic!()
    };
    assert_eq!(fb0.checks["legacy-repo"].name, "legacy-check");
    let TaskReply::Config(fb1) = fallback_env
        .run(
            &local,
            TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
                source: "rmuxai".into(),
                script: "rmuxai-check".into(),
                pin: false,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(
        fb1.checks.contains_key("rmuxai") && !fb1.checks.contains_key("legacy-repo"),
        "once task_meta.checks is written, app config fallback is not used: {:?}",
        fb1.checks
    );
}

#[test]
fn v1_jsonl_import_upgrades_and_exports_v2_neutral_names() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let rev = sha('a');
    let build_rev = sha('b');

    let v1_jsonl = [
        serde_json::json!({
            "record": "meta",
            "schema_version": 1,
            "store_host": "legacy-hub",
            "prefixes": ["legacy-hub"],
            "next_task_seq": 2,
            "next_decision_seq": 1
        }),
        serde_json::json!({
            "record": "item",
            "id": "legacy-hub-t1",
            "title": "Legacy v1 item",
            "state": "landed",
            "priority": 2,
            "repo": "rmuxai",
            "target_hosts": ["laptop"],
            "green_revision": rev,
            "created_by": "lead@legacy-hub",
            "created_at": "2026-12-01T10:00:00Z",
            "updated_at": "2026-12-01T10:05:00Z",
            "version": 4
        }),
        serde_json::json!({
            "record": "ref",
            "id": 1,
            "item_id": "legacy-hub-t1",
            "repo": "rmuxai",
            "branch": "feat/v1",
            "commit_sha": rev,
            "subject": "legacy ref",
            "verified_on": "legacy-hub",
            "verified_at": "2026-12-01T10:01:00Z",
            "is_head": true,
            "pushed_origin": true,
            "origin_url": "github.com/example/rmuxai"
        }),
        serde_json::json!({
            "record": "install",
            "item_id": "legacy-hub-t1",
            "host": "laptop",
            "build_commit": build_rev,
            "installed_at": "2026-12-01T10:04:00Z",
            "source": "fleet_build"
        }),
        serde_json::json!({
            "record": "artifact",
            "id": 1,
            "item_id": "legacy-hub-t1",
            "kind": "branch",
            "host": "legacy-hub",
            "ref_value": "feat/v1",
            "created_by": "lead@legacy-hub",
            "created_at": "2026-12-01T10:01:00Z"
        }),
        serde_json::json!({
            "record": "artifact",
            "id": 2,
            "item_id": "legacy-hub-t1",
            "kind": "worktree",
            "host": "legacy-hub",
            "ref_value": "/var/tmp/wt-v1",
            "created_by": "lead@legacy-hub",
            "created_at": "2026-12-01T10:01:00Z"
        }),
    ]
    .into_iter()
    .map(|v| serde_json::to_string(&v).unwrap())
    .collect::<Vec<_>>()
    .join("\n")
        + "\n";

    let TaskReply::Import(imp) = env
        .run(
            &c,
            TaskAction::Import(TaskImportRequest { jsonl: v1_jsonl }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(imp.items, 1);
    assert_eq!(imp.refs, 1);
    assert_eq!(imp.installs, 1);
    assert_eq!(imp.artifacts, 2);

    // Imported detail has every field translated to v2 neutral names.
    let TaskReply::Detail(det) = env
        .run(
            &c,
            TaskAction::Show {
                id: "legacy-hub-t1".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(det.item.source, "rmuxai");
    assert_eq!(det.refs.len(), 1);
    assert_eq!(det.refs[0].source, "rmuxai");
    assert_eq!(det.refs[0].line, "feat/v1");
    assert_eq!(det.refs[0].revision, rev);
    assert!(det.refs[0].published);
    assert_eq!(det.refs[0].source_url, "github.com/example/rmuxai");
    assert_eq!(det.installs.len(), 1);
    assert_eq!(det.installs[0].build_revision, build_rev);
    let art_kinds: Vec<TaskArtifactKind> = det.artifacts.iter().map(|a| a.kind).collect();
    assert!(art_kinds.contains(&TaskArtifactKind::Line));
    assert!(art_kinds.contains(&TaskArtifactKind::Checkout));

    // Re-export emits ONLY v2 schema and v2 neutral keys (never old v1 names).
    let TaskReply::Export(exp) = env.run(&c, TaskAction::Export).unwrap() else {
        panic!()
    };
    let mut saw_meta = false;
    let mut saw_item = false;
    let mut saw_ref = false;
    let mut saw_install = false;
    let mut saw_art_kinds = Vec::new();
    for line in exp.jsonl.lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        match v["record"].as_str().unwrap() {
            "meta" => {
                saw_meta = true;
                assert_eq!(v["schema_version"], agent_bus::TASK_SCHEMA_VERSION);
            }
            "item" => {
                saw_item = true;
                assert_eq!(v["source"], "rmuxai");
                assert!(v.get("repo").is_none(), "v2 export leaked 'repo': {v}");
            }
            "ref" => {
                saw_ref = true;
                assert_eq!(v["source"], "rmuxai");
                assert_eq!(v["line"], "feat/v1");
                assert_eq!(v["revision"], rev);
                assert_eq!(v["published"], true);
                assert_eq!(v["source_url"], "github.com/example/rmuxai");
                for old in [
                    "repo",
                    "branch",
                    "commit_sha",
                    "pushed_origin",
                    "origin_url",
                ] {
                    assert!(v.get(old).is_none(), "v2 export leaked '{old}': {v}");
                }
            }
            "install" => {
                saw_install = true;
                assert_eq!(v["build_revision"], build_rev);
                assert!(
                    v.get("build_commit").is_none(),
                    "v2 export leaked 'build_commit': {v}"
                );
            }
            "artifact" => {
                let k = v["kind"].as_str().unwrap().to_string();
                assert!(
                    k == "line" || k == "checkout",
                    "v2 artifact kind leaked legacy name: {v}"
                );
                saw_art_kinds.push(k);
            }
            _ => {}
        }
    }
    assert!(saw_meta && saw_item && saw_ref && saw_install);
    assert_eq!(saw_art_kinds.len(), 2);
}

#[test]
fn no_ref_task_moves_through_all_non_evidence_states() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));

    let t = env.create(&c, "Docs and ops task with no source ref");
    assert!(t.source.is_empty());
    assert!(t.target_hosts.is_empty());

    // open -> in_progress -> review -> blocked -> review -> done
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            note: "ready for review".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Block(TaskBlockRequest {
            id: t.id.clone(),
            reason: "waiting on feedback".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let TaskReply::Item(unblocked) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                unblock: true,
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(unblocked.state, TaskState::Review);

    // review -> done succeeds for a ref-less, target-less task via both Update and Done.
    let TaskReply::Item(done_from_review) = env
        .run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: t.id.clone(),
                note: "accepted without code changes".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(done_from_review.state, TaskState::Done);

    // done -> open -> cancelled -> open -> in_progress -> review -> green (person --no-job) -> done
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Open),
            note: "reopen to verify cancel and green paths".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Cancelled),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Open),
            note: "reopen from cancelled".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &p,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "reviewed by person".into(),
            ..Default::default()
        })),
    )
    .unwrap();

    // Evidence-gated green -> landed still refuses without a head revision ref.
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .is_err()
    );

    // green -> done succeeds directly for a ref-less, target-less task.
    let TaskReply::Item(done_from_green) = env
        .run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: t.id.clone(),
                note: "completed from green".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(done_from_green.state, TaskState::Done);

    // A task WITH a ref still cannot jump review -> done without --force-reason.
    let coded = env.create(&c, "Task with ref");
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: coded.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: coded.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha('c'),
                subject: "code change".into(),
                published: false,
                source_url: String::new(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    assert!(
        env.run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: coded.id.clone(),
                note: "skipping land".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
}

#[test]
fn decide_record_earlier_person_message_and_floor_enforcement() {
    let mut cfg = Config {
        host: "hub".into(),
        ..Default::default()
    };
    cfg.unmarshal_json(br#"{"tasks":{"floors":{"install":"person"}}}"#)
        .unwrap();
    let env = TaskTestEnv::with_config(cfg);
    let c = lead("hub");
    let p = person("hub", Some(AnswerProof::Person));
    let t = env.create(&c, "Neutral terms direction");
    env.events.take();

    // 1. d15 case: person message predates the question by hours; decide record succeeds
    // in one transaction, sets recorded_after_fact = true, stores verbatim answer + optional
    // relayer commentary note, and emits CHANGED_DECISIONS.
    let earlier = BusTime(agent_bus::time_now().0 - chrono::Duration::hours(3));
    let relayed_earlier = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:5713".into(),
            msg_created_at: earlier,
        }),
    );
    let TaskReply::DecisionRecorded(rec_rep) = env
        .run(
            &relayed_earlier,
            TaskAction::DecideRecord(DecisionRecordRequest {
                item_id: t.id.clone(),
                kind: DecisionKind::Design,
                needs: None,
                question: "Keep git terms out of the task layer?".into(),
                options: vec![
                    DecisionOption {
                        key: "A".into(),
                        label: "Neutral terms".into(),
                        detail: String::new(),
                    },
                    DecisionOption {
                        key: "B".into(),
                        label: "Backend-specific names".into(),
                        detail: String::new(),
                    },
                ],
                recommendation: "A".into(),
                answer_verbatim: "Use neutral terms: revision, line, published, source.".into(),
                chosen_option: "A".into(),
                relayer_note: "Relayer's reading: applies to schema, wire, and CLI.".into(),
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    let rec = rec_rep.decision;
    assert_eq!(rec.status, DecisionStatus::Answered);
    assert!(rec.recorded_after_fact);
    assert_eq!(rec.relayed_msg_at, earlier);
    assert!(rec_rep.shared_msg_decisions.is_empty());
    assert_eq!(rec.item_id, t.id);
    assert_eq!(rec.chosen_option, "A");
    assert_eq!(
        rec.answer_verbatim,
        "Use neutral terms: revision, line, published, source."
    );
    assert_eq!(rec.proof_kind, Some(ProofKind::Relayed));
    assert_eq!(rec.relayed_from_host, "phone");
    assert_eq!(rec.relayed_msg_ref, "hub:5713");
    assert_eq!(rec.note_count, 1);

    let evs = env.events.take();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0].what, CHANGED_DECISIONS);
    assert_eq!(evs[0].id, rec.id);

    let TaskReply::DecisionDetail(det) = env
        .run(&c, TaskAction::DecideShow { id: rec.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert!(det.decision.recorded_after_fact);
    assert_eq!(det.decision.relayed_msg_at, earlier);
    assert!(det.shared_msg_decisions.is_empty());
    assert_eq!(det.notes.len(), 1);
    assert!(det.notes[0].body.contains("Relayer's reading"));

    // 1b. Reusing the SAME cited message `hub:5713` for a second design decision succeeds,
    // lists the first decision's ID in the reply, records a reuse note, and `DecideShow`
    // on BOTH decisions lists the sibling ID.
    let TaskReply::DecisionRecorded(rec2_rep) = env
        .run(
            &relayed_earlier,
            TaskAction::DecideRecord(DecisionRecordRequest {
                item_id: t.id.clone(),
                kind: DecisionKind::Design,
                question: "Rename artifact kinds to checkout and line?".into(),
                answer_verbatim: "Use neutral terms: revision, line, published, source.".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(rec2_rep.shared_msg_decisions, vec![rec.id.clone()]);
    assert_eq!(rec2_rep.decision.relayed_msg_at, earlier);
    assert_eq!(rec2_rep.decision.note_count, 1);
    let TaskReply::DecisionDetail(det2) = env
        .run(
            &c,
            TaskAction::DecideShow {
                id: rec2_rep.decision.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(det2.shared_msg_decisions, vec![rec.id.clone()]);
    assert!(
        det2.notes
            .iter()
            .any(|n| n.body.contains("hub:5713") && n.body.contains(&rec.id)),
        "expected reuse note on second decision: {:?}",
        det2.notes
    );
    let TaskReply::DecisionDetail(det1_after) = env
        .run(&c, TaskAction::DecideShow { id: rec.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        det1_after.shared_msg_decisions,
        vec![rec2_rep.decision.id.clone()]
    );

    // 2. Relayed `decide record` is allowed ONLY for kind `design` — `install`, `push`, and
    // `delete` are refused EVEN when their floor is `relay` (`push` and `delete` default to relay).
    for non_design in [
        DecisionKind::Install,
        DecisionKind::Push,
        DecisionKind::Delete,
    ] {
        let kind_err = env
            .run(
                &relayed_earlier,
                TaskAction::DecideRecord(DecisionRecordRequest {
                    kind: non_design,
                    question: format!("Approve {} after the fact?", non_design.as_str()),
                    answer_verbatim: "Yes go ahead.".into(),
                    ..Default::default()
                }),
            )
            .unwrap_err();
        let msg = format!("{kind_err:#}");
        assert!(
            msg.contains("only allowed for kind \"design\"")
                && msg.contains("decide ask")
                && msg.contains("decide answer"),
            "non-design relayed record ({non_design:?}) err = {msg}"
        );
    }
    let needs_err = env
        .run(
            &relayed_earlier,
            TaskAction::DecideRecord(DecisionRecordRequest {
                kind: DecisionKind::Design,
                needs: Some(DecisionNeeds::Person),
                question: "High-bar design?".into(),
                answer_verbatim: "Yes.".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        needs_err.to_string().contains("person"),
        "needs err = {needs_err:#}"
    );

    // 3. Direct Person proof records any kind (including install) with recorded_after_fact = true.
    let TaskReply::DecisionRecorded(rec_p_rep) = env
        .run(
            &p,
            TaskAction::DecideRecord(DecisionRecordRequest {
                kind: DecisionKind::Install,
                question: "Install hub binary after merge?".into(),
                answer_verbatim: "Approved for hub install.".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    let rec_p = rec_p_rep.decision;
    assert_eq!(rec_p.status, DecisionStatus::Answered);
    assert!(rec_p.recorded_after_fact);
    assert!(rec_p.relayed_msg_at.is_zero());
    assert!(rec_p_rep.shared_msg_decisions.is_empty());
    assert_eq!(rec_p.proof_kind, Some(ProofKind::CliUnverifiedPerson));
    assert_eq!(rec_p.answered_by, "person@hub");
    assert_eq!(rec_p.note_count, 0);

    // 4. Invalid option, zero msg_created_at, signed needs, and legacy unverified caller are refused.
    assert!(
        env.run(
            &relayed_earlier,
            TaskAction::DecideRecord(DecisionRecordRequest {
                question: "Pick one?".into(),
                options: vec![DecisionOption {
                    key: "A".into(),
                    label: "Alpha".into(),
                    detail: String::new(),
                }],
                chosen_option: "Z".into(),
                answer_verbatim: "Z".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &TaskCaller::local(
                "hub",
                "lead",
                Some(AnswerProof::Relayed {
                    from_host: "phone".into(),
                    msg_ref: "hub:5713".into(),
                    msg_created_at: BusTime::zero(),
                }),
            ),
            TaskAction::DecideRecord(DecisionRecordRequest {
                question: "Zero timestamp?".into(),
                answer_verbatim: "No".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &p,
            TaskAction::DecideRecord(DecisionRecordRequest {
                needs: Some(DecisionNeeds::Signed),
                question: "Signed?".into(),
                answer_verbatim: "No".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
    assert!(
        env.run(
            &TaskCaller::unverified("lead", Some(AnswerProof::Person)),
            TaskAction::DecideRecord(DecisionRecordRequest {
                question: "Unverified?".into(),
                answer_verbatim: "No".into(),
                ..Default::default()
            }),
        )
        .is_err()
    );
}

fn init_service_git_repo() -> (
    tempfile::TempDir,
    std::path::PathBuf,
    String,
    String,
    String,
) {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("repo");
    std::fs::create_dir_all(&work).unwrap();
    let git = |args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&work)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    git(&["init", "-b", "main"]);
    std::fs::write(work.join("a.txt"), "v1\n").unwrap();
    git(&["add", "a.txt"]);
    git(&["commit", "-m", "v1"]);
    let rev_old = git(&["rev-parse", "HEAD"]);

    std::fs::write(work.join("a.txt"), "v2\n").unwrap();
    git(&["add", "a.txt"]);
    git(&["commit", "-m", "v2"]);
    let rev_task = git(&["rev-parse", "HEAD"]);

    std::fs::write(work.join("a.txt"), "v3\n").unwrap();
    git(&["add", "a.txt"]);
    git(&["commit", "-m", "v3"]);
    let rev_new = git(&["rev-parse", "HEAD"]);
    (dir, work, rev_old, rev_task, rev_new)
}

#[test]
fn config_sources_install_skips_and_installed_hosts_on_list() {
    let (_repo_tmp, repo_dir, _rev_old, rev, rev_new) = init_service_git_repo();
    let repo_dir_str = repo_dir.display().to_string();

    let env = TaskTestEnv::new("hub");
    let local = person("hub", Some(AnswerProof::Person));
    let remote = TaskCaller::local("laptop", "worker", None);

    // Store-host-only enforcement on config sources set / rm.
    let err = env
        .run(
            &remote,
            TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
                source: "rmuxai".into(),
                dir: repo_dir_str.clone(),
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("only allowed from the store host"),
        "expected store-host-only error, got {err:#}"
    );

    // Finding 5: relative and nonexistent paths are refused by the service.
    let rel_err = env
        .run(
            &local,
            TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
                source: "rmuxai".into(),
                dir: "relative/repo".into(),
            }),
        )
        .unwrap_err();
    assert!(
        rel_err.to_string().contains("absolute path"),
        "expected absolute path error, got {rel_err:#}"
    );
    let missing_err = env
        .run(
            &local,
            TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
                source: "rmuxai".into(),
                dir: "/nonexistent/rmuxai/checkout/does/not/exist".into(),
            }),
        )
        .unwrap_err();
    assert!(
        missing_err.to_string().contains("does not exist"),
        "expected missing dir error, got {missing_err:#}"
    );

    env.events.take();
    let TaskReply::Config(cfg) = env
        .run(
            &local,
            TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
                source: "rmuxai".into(),
                dir: repo_dir_str.clone(),
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(
        cfg.sources.get("rmuxai").map(String::as_str),
        Some(repo_dir_str.as_str())
    );
    // Setting a source publishes CHANGED_TASKS so InstallWatcher reacts.
    assert!(!env.events.take().is_empty());

    // Create a landed task targeting hub + laptop.
    let TaskReply::Item(created) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Phase 2b install".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["hub".into(), "laptop".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    let _ = env
        .run(
            &local,
            TaskAction::Claim(TaskClaimRequest {
                id: created.id.clone(),
                as_owner: "lead@hub".into(),
                expected_version: None,
            }),
        )
        .unwrap();
    let _ = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Review),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "main".into(),
                    revision: rev.clone(),
                    subject: "test".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap();
    let _ = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "checked".into(),
                ..Default::default()
            })),
        )
        .unwrap();
    let _ = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: rev.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap();

    // Record skip for laptop (deduplicated) and verify TaskDetail surfaces registered_source_dir + install_skips.
    let watcher_caller = TaskCaller::local("hub", "install-watcher", None);
    assert!(
        env.svc
            .record_task_install_skip(
                &watcher_caller,
                &created.id,
                "laptop",
                "host laptop runs an older build without full build_revision",
            )
            .unwrap()
    );
    assert!(
        !env.svc
            .record_task_install_skip(
                &watcher_caller,
                &created.id,
                "laptop",
                "host laptop runs an older build without full build_revision",
            )
            .unwrap(),
        "identical skip reason must deduplicate"
    );

    let TaskReply::Detail(det) = env
        .run(
            &local,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(det.registered_source_dir, repo_dir_str);
    assert_eq!(
        det.install_skips.get("laptop").map(String::as_str),
        Some("host laptop runs an older build without full build_revision")
    );

    // Record install on hub: task stays landed, list exposes installed_hosts = ["hub"].
    let _ = env
        .run(
            &watcher_caller,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: "hub".into(),
                build_revision: rev_new.clone(),
                source: TaskInstallSource::FleetBuild,
            }),
        )
        .unwrap();
    let TaskReply::Items(landed_list) = env
        .run(
            &local,
            TaskAction::List(TaskListRequest {
                state: Some(TaskState::Landed),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(landed_list.len(), 1);
    assert_eq!(landed_list[0].installed_hosts, vec!["hub".to_string()]);

    // Recording laptop clears its skip reason and transitions landed -> installed.
    let TaskReply::Item(installed_item) = env
        .run(
            &watcher_caller,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: "laptop".into(),
                build_revision: rev_new,
                source: TaskInstallSource::FleetBuild,
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(installed_item.state, TaskState::Installed);
    let TaskReply::Detail(det_done) = env
        .run(
            &local,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(det_done.install_skips.is_empty());

    // Remove source from remote is refused; from local succeeds and publishes CHANGED_TASKS.
    assert!(
        env.run(
            &remote,
            TaskAction::ConfigRmSource {
                source: "rmuxai".into(),
            },
        )
        .is_err()
    );
    env.events.take();
    let TaskReply::Config(after_rm) = env
        .run(
            &local,
            TaskAction::ConfigRmSource {
                source: "rmuxai".into(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(after_rm.sources.is_empty());
    assert!(!env.events.take().is_empty());
}

#[test]
fn landed_and_installed_refuse_ref_attach_reopen_clears_green_and_installs() {
    let env = TaskTestEnv::new("hub");
    let local = person("hub", Some(AnswerProof::Person));
    let worker = lead("hub");
    let rev_green = sha('a');
    let rev_root = sha('1');

    let TaskReply::Item(created) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Immutable landed ref".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["hub".into(), "laptop".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    env.run(
        &local,
        TaskAction::Claim(TaskClaimRequest {
            id: created.id.clone(),
            as_owner: "lead@hub".into(),
            expected_version: None,
        }),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: rev_green.clone(),
                subject: "real fix".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "verified".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: rev_green.clone(),
                source_url: "github.com/example/rmuxai".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // Attaching an older ref while `landed` is refused, telling caller to reopen.
    let err = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "main".into(),
                    revision: rev_root.clone(),
                    subject: "root commit".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("--state in_progress"),
        "expected reopen hint on landed ref attach, got {err:#}"
    );

    // Record installs to move `landed -> installed`.
    for host in ["hub", "laptop"] {
        env.run(
            &local,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: host.into(),
                build_revision: rev_green.clone(),
                source: TaskInstallSource::Manual,
            }),
        )
        .unwrap();
    }

    // Attaching a ref while `installed` is ALSO refused.
    let err_inst = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "main".into(),
                    revision: rev_root,
                    subject: "root commit".into(),
                    published: true,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        err_inst.to_string().contains("--state in_progress"),
        "expected reopen hint on installed ref attach, got {err_inst:#}"
    );

    // Reopening `installed -> in_progress` clears `green_revision` and all recorded installs with a note.
    let TaskReply::Item(reopened) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::InProgress),
                note: "needs follow-up".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(reopened.state, TaskState::InProgress);
    assert!(reopened.green_revision.is_empty());
    assert!(reopened.installed_hosts.is_empty());
    let TaskReply::Detail(det) = env
        .run(
            &local,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(det.installs.is_empty());
    assert!(
        det.notes
            .last()
            .unwrap()
            .body
            .contains("cleared green_revision and 2 recorded install(s)")
    );
}

#[test]
fn land_check_requires_matching_non_empty_source_url() {
    let env = TaskTestEnv::new("hub");
    let local = person("hub", Some(AnswerProof::Person));

    let make_green = |source_url: &str| -> String {
        let TaskReply::Item(created) = env
            .run(
                &local,
                TaskAction::Create(TaskCreateRequest {
                    title: "Land URL test".into(),
                    source: "rmuxai".into(),
                    ..Default::default()
                }),
            )
            .unwrap()
        else {
            panic!();
        };
        env.run(
            &local,
            TaskAction::Claim(TaskClaimRequest {
                id: created.id.clone(),
                as_owner: "lead@hub".into(),
                expected_version: None,
            }),
        )
        .unwrap();
        env.run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Review),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "main".into(),
                    revision: sha('a'),
                    subject: "test".into(),
                    published: true,
                    source_url: source_url.into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap();
        env.run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                note: "ok".into(),
                ..Default::default()
            })),
        )
        .unwrap();
        created.id
    };

    // 1. Empty head ref source_url is refused.
    let id_no_ref_url = make_green("");
    let err1 = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id_no_ref_url,
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err1.to_string().contains("has no source_url"), "{err1:#}");

    // 2. Empty land_check source_url is refused.
    let id_with_url = make_green("github.com/example/rmuxai");
    let err2 = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id_with_url.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: String::new(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        err2.to_string().contains("non-empty source_url"),
        "{err2:#}"
    );

    // 3. Mismatched land_check source_url is refused.
    let err3 = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id_with_url.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: "github.com/attacker/fork".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(err3.to_string().contains("does not match"), "{err3:#}");

    // 4. Matching source_url succeeds and records source_url in the transition note.
    let TaskReply::Item(landed) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id_with_url.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: "github.com/example/rmuxai".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(landed.state, TaskState::Landed);
    let TaskReply::Detail(det) = env
        .run(&local, TaskAction::Show { id: id_with_url })
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(
        det.notes.last().unwrap().meta.get("source_url"),
        Some(&serde_json::json!("github.com/example/rmuxai"))
    );
}

#[test]
fn record_install_enforces_source_caller_host_and_store_checkout_containment() {
    let (_repo_tmp, repo_dir, rev_old, rev_task, rev_new) = init_service_git_repo();
    let env = TaskTestEnv::new("hub");
    let local = person("hub", Some(AnswerProof::Person));
    let watcher = TaskCaller::local("hub", "install-watcher", None);
    let laptop_caller = TaskCaller::local("laptop", "worker", None);
    let phone_caller = TaskCaller::local("phone", "worker", None);

    env.run(
        &local,
        TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
            source: "rmuxai".into(),
            dir: repo_dir.display().to_string(),
        }),
    )
    .unwrap();

    let TaskReply::Item(created) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Caller trust test".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["hub".into(), "laptop".into(), "phone".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    env.run(
        &local,
        TaskAction::Claim(TaskClaimRequest {
            id: created.id.clone(),
            as_owner: "lead@hub".into(),
            expected_version: None,
        }),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: rev_task.clone(),
                subject: "v2".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "ok".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: rev_task.clone(),
                source_url: "github.com/example/rmuxai".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // 1. Third-party host (`phone`) cannot record a manual install for `laptop`.
    let third_err = env
        .run(
            &phone_caller,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: "laptop".into(),
                build_revision: rev_new.clone(),
                source: TaskInstallSource::Manual,
            }),
        )
        .unwrap_err();
    assert!(
        third_err.to_string().contains("must be recorded from"),
        "expected third-party host refusal, got {third_err:#}"
    );

    // 2. Store host re-verifies containment on its registered checkout: `rev_old` does NOT contain `rev_task` -> refused!
    let uncontained_err = env
        .run(
            &laptop_caller,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: "laptop".into(),
                build_revision: rev_old,
                source: TaskInstallSource::Manual,
            }),
        )
        .unwrap_err();
    assert!(
        uncontained_err
            .to_string()
            .contains("does not contain task"),
        "expected store-checkout containment refusal, got {uncontained_err:#}"
    );

    // 3. Target host (`laptop`) passing `source = FleetBuild` has it forced to `Manual`!
    env.run(
        &laptop_caller,
        TaskAction::RecordInstall(TaskRecordInstallRequest {
            item_id: created.id.clone(),
            host: "laptop".into(),
            build_revision: rev_new.clone(),
            source: TaskInstallSource::FleetBuild,
        }),
    )
    .unwrap();

    // 4. Store-host-local `install-watcher` keeps `source = FleetBuild`.
    env.run(
        &watcher,
        TaskAction::RecordInstall(TaskRecordInstallRequest {
            item_id: created.id.clone(),
            host: "hub".into(),
            build_revision: rev_new.clone(),
            source: TaskInstallSource::FleetBuild,
        }),
    )
    .unwrap();

    // 5. Store host (`hub`, non-watcher) can record `phone` as `Manual` (even if requesting FleetBuild).
    env.run(
        &local,
        TaskAction::RecordInstall(TaskRecordInstallRequest {
            item_id: created.id.clone(),
            host: "phone".into(),
            build_revision: rev_new,
            source: TaskInstallSource::FleetBuild,
        }),
    )
    .unwrap();

    let TaskReply::Detail(det) = env
        .run(
            &local,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(det.item.state, TaskState::Installed);
    let src_of = |h: &str| det.installs.iter().find(|i| i.host == h).unwrap().source;
    assert_eq!(src_of("laptop"), TaskInstallSource::Manual);
    assert_eq!(src_of("hub"), TaskInstallSource::FleetBuild);
    assert_eq!(src_of("phone"), TaskInstallSource::Manual);
}

#[test]
fn landed_target_hosts_edit_agent_removes_with_note_person_without_and_notes_both() {
    let env = TaskTestEnv::new("hub");
    let local_person = person("hub", Some(AnswerProof::Person));
    let worker = lead("hub");

    let TaskReply::Item(created) = env
        .run(
            &local_person,
            TaskAction::Create(TaskCreateRequest {
                title: "Target edit guard".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["hub".into(), "laptop".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    env.run(
        &local_person,
        TaskAction::Claim(TaskClaimRequest {
            id: created.id.clone(),
            as_owner: "lead@hub".into(),
            expected_version: None,
        }),
    )
    .unwrap();
    env.run(
        &local_person,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "main".into(),
                revision: sha('a'),
                subject: "ok".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local_person,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "ok".into(),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &local_person,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('a'),
                source_url: "github.com/example/rmuxai".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // 1. Agent MAY add a target host while landed, recording a note.
    let TaskReply::Item(after_add) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                target_hosts: Some(vec!["hub".into(), "laptop".into(), "phone".into()]),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(after_add.target_hosts, vec!["hub", "laptop", "phone"]);

    // 2. Agent CANNOT remove a target host while landed without a note.
    let rm_agent_err = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                target_hosts: Some(vec!["hub".into(), "laptop".into()]),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        rm_agent_err.to_string().contains("needs --note"),
        "expected note refusal, got {rm_agent_err:#}"
    );

    // 2b. With a note it may, and the timeline keeps the note and who did it.
    let TaskReply::Item(after_agent_rm) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                target_hosts: Some(vec!["hub".into(), "laptop".into()]),
                note: "phone never runs this build".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(after_agent_rm.target_hosts, vec!["hub", "laptop"]);
    // Put phone back for the person's removal below.
    env.run(
        &worker,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            target_hosts: Some(vec!["hub".into(), "laptop".into(), "phone".into()]),
            ..Default::default()
        })),
    )
    .unwrap();

    // 3. Direct Person proof CAN remove a target host while landed, recording a note.
    let TaskReply::Item(after_rm) = env
        .run(
            &local_person,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                target_hosts: Some(vec!["hub".into(), "laptop".into()]),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(after_rm.target_hosts, vec!["hub", "laptop"]);

    let TaskReply::Detail(det) = env
        .run(
            &local_person,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(
        det.notes.iter().any(|n| n
            .body
            .contains("updated target_hosts while landed (added phone)")),
        "expected target add note: {:?}",
        det.notes
    );
    assert!(
        det.notes.iter().any(|n| n
            .body
            .contains("updated target_hosts while landed (removed phone)")),
        "expected target remove note: {:?}",
        det.notes
    );
    let agent_rm: Vec<_> = det
        .notes
        .iter()
        .filter(|n| n.body.contains("phone never runs this build"))
        .collect();
    assert_eq!(
        agent_rm.len(),
        1,
        "the note once, not twice: {:?}",
        det.notes
    );
    assert!(
        agent_rm[0]
            .body
            .starts_with("updated target_hosts while landed (removed phone): "),
        "{:?}",
        agent_rm[0]
    );
    assert!(
        agent_rm[0].meta.contains_key("removed_by_agent"),
        "{:?}",
        agent_rm[0].meta
    );
}

#[test]
fn mark_artifacts_cleaned_action_marks_matching_and_emits_changed_once_per_task() {
    let env = TaskTestEnv::new("hub");
    let local = TaskCaller::local("hub", "lead", None);

    let TaskReply::Item(t1) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "First task".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    let TaskReply::Item(t2) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Second task".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };

    for id in [&t1.id, &t2.id] {
        env.run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id.clone(),
                add_artifacts: vec![
                    TaskArtifactInput {
                        kind: TaskArtifactKind::Agent,
                        host: "laptop".into(),
                        ref_value: "helper@laptop".into(),
                        ..Default::default()
                    },
                    TaskArtifactInput {
                        kind: TaskArtifactKind::Checkout,
                        host: "laptop".into(),
                        ref_value: format!("/var/tmp/wt-{id}"),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })),
        )
        .unwrap();
    }
    env.events.take();

    // Mark matching agent artifacts across both tasks in one RPC.
    let TaskReply::Artifacts(cleaned) = env
        .run(
            &TaskCaller::local("laptop", "lead", None),
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Agent,
                host: "LAPTOP".into(),
                ref_value: "helper@LAPTOP".into(),
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(cleaned.len(), 2, "{cleaned:?}");
    assert!(cleaned.iter().all(|a| !a.cleaned_at.is_zero()));

    let evs = env.events.take();
    assert_eq!(
        evs.len(),
        2,
        "want one CHANGED_TASKS event per task: {evs:?}"
    );
    assert!(evs.iter().all(|e| e.what == CHANGED_TASKS));

    // Second call matches nothing and emits no event.
    let TaskReply::Artifacts(again) = env
        .run(
            &TaskCaller::local("laptop", "lead", None),
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Agent,
                host: "laptop".into(),
                ref_value: "helper@laptop".into(),
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(again.is_empty());
    assert!(env.events.take().is_empty());
}

#[test]
fn mark_artifacts_cleaned_auth_kind_guard_and_audit_note() {
    let env = TaskTestEnv::new("hub");
    let hub_lead = TaskCaller::local("hub", "lead", None);
    let laptop_lead = TaskCaller::local("laptop", "lead", None);

    let t = env.create(&hub_lead, "Auth guard task");
    env.run(
        &hub_lead,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            add_artifacts: vec![
                TaskArtifactInput {
                    kind: TaskArtifactKind::Agent,
                    host: "laptop".into(),
                    ref_value: "helper@laptop".into(),
                    ..Default::default()
                },
                TaskArtifactInput {
                    kind: TaskArtifactKind::Checkout,
                    host: "laptop".into(),
                    ref_value: "/var/tmp/wt-auth".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })),
    )
    .unwrap();

    // 1. Unverified caller is refused.
    let err = env
        .run(
            &TaskCaller::unverified("lead", None),
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Agent,
                host: "laptop".into(),
                ref_value: "helper@laptop".into(),
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("verified caller host"),
        "unverified err = {err:#}"
    );

    // 2. Verified caller from another host (`hub` trying to clean `laptop`) is refused.
    let err = env
        .run(
            &hub_lead,
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Agent,
                host: "laptop".into(),
                ref_value: "helper@laptop".into(),
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot mark artifacts cleaned for host"),
        "cross-host err = {err:#}"
    );

    // 3. Bulk form refuses non-agent kinds (checkout / line).
    let err = env
        .run(
            &laptop_lead,
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Checkout,
                host: "laptop".into(),
                ref_value: "/var/tmp/wt-auth".into(),
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("only supports kind \"agent\""),
        "non-agent kind err = {err:#}"
    );

    // 4. Verified caller from matching host marks agent cleaned and writes audit note naming actor.
    let TaskReply::Artifacts(cleaned) = env
        .run(
            &laptop_lead,
            TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
                kind: TaskArtifactKind::Agent,
                host: "LAPTOP".into(),
                ref_value: "helper@LAPTOP".into(),
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(cleaned.len(), 1);
    let TaskReply::Detail(det) = env
        .run(&hub_lead, TaskAction::Show { id: t.id.clone() })
        .unwrap()
    else {
        panic!()
    };
    assert!(
        det.notes.iter().any(|n| n.author == "lead@laptop"
            && n.body.contains("helper@laptop")
            && n.body.contains("cleaned")),
        "missing cleanup audit note: {:?}",
        det.notes
    );
}

#[test]
fn artifact_only_update_keeps_version_and_reactivates_cleaned_artifact() {
    let env = TaskTestEnv::new("hub");
    let local = TaskCaller::local("hub", "lead", None);
    let t = env.create(&local, "Version stability task");
    assert_eq!(t.version, 1);

    // Artifact-only update must NOT bump task version.
    let TaskReply::Item(after_art) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                add_artifacts: vec![TaskArtifactInput {
                    kind: TaskArtifactKind::Agent,
                    host: "hub".into(),
                    ref_value: "worker@hub".into(),
                    ..Default::default()
                }],
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(after_art.version, 1, "artifact-only update bumped version");

    // Mark cleaned, then re-attach same agent artifact (re-spawn): must reactivate and keep version 1.
    env.run(
        &local,
        TaskAction::MarkArtifactsCleaned(TaskMarkArtifactsCleanedRequest {
            kind: TaskArtifactKind::Agent,
            host: "hub".into(),
            ref_value: "worker@hub".into(),
        }),
    )
    .unwrap();
    let TaskReply::Item(after_reattach) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                add_artifacts: vec![TaskArtifactInput {
                    kind: TaskArtifactKind::Agent,
                    host: "hub".into(),
                    ref_value: "worker@hub".into(),
                    created_by: "person@hub".into(),
                }],
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(after_reattach.version, 1);
    let TaskReply::Detail(det) = env.run(&local, TaskAction::Show { id: t.id }).unwrap() else {
        panic!()
    };
    assert_eq!(det.artifacts.len(), 1);
    assert!(
        det.artifacts[0].cleaned_at.is_zero(),
        "re-attached artifact stayed cleaned: {:?}",
        det.artifacts[0]
    );
    assert_eq!(det.artifacts[0].created_by, "person@hub");
}

#[test]
fn canonical_owner_host_on_writes_and_owner_queries() {
    let dir = tempfile::Builder::new()
        .prefix("task-canon-hub-")
        .tempdir()
        .unwrap();
    let cfg = Config {
        host: "hub".into(),
        database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let env = TaskTestEnv::with_config(cfg);
    // Register bus identity "hub" and trusted peer "Laptop" with alias (aka) "old-laptop".
    let bus_dir = env.svc.config().bus_dir();
    agent_bus::init_identity(&bus_dir, "hub").unwrap();
    let peer_tmp = tempfile::Builder::new()
        .prefix("peer-canon-")
        .tempdir()
        .unwrap();
    let peer_id = agent_bus::init_identity(peer_tmp.path(), "Laptop").unwrap();
    let mut bundle = peer_id.public_bundle("");
    bundle.aka = vec!["old-laptop".into()];
    agent_bus::trust_peer(&bus_dir, bundle).unwrap();

    let local = TaskCaller::local("hub", "lead", None);

    // 1. create --owner canonicalizes case and alias to "Laptop".
    let TaskReply::Item(t1) = env
        .run(
            &local,
            TaskAction::Create(TaskCreateRequest {
                title: "Pre-assigned via old host alias".into(),
                owner: "worker@old-laptop".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(t1.owner, "worker@Laptop");
    assert_eq!(t1.claim_host, "Laptop");

    // 2. update --owner canonicalizes case to "Laptop".
    let t2 = env.create(&local, "Reassigned via lowercase host");
    let TaskReply::Item(t2_upd) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t2.id.clone(),
                owner: Some("worker@laptop".into()),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(t2_upd.owner, "worker@Laptop");

    // 3. claim --as canonicalizes host alias too.
    let t3 = env.create(&local, "Claimed via old host alias");
    let TaskReply::Item(t3_claimed) = env
        .run(
            &local,
            TaskAction::Claim(TaskClaimRequest {
                id: t3.id.clone(),
                as_owner: "worker@OLD-LAPTOP".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(t3_claimed.owner, "worker@Laptop");

    // 4. Existing uncanonicalized seed row in SQLite still matches via canonicalized owner query
    // (exact agent name, canonicalized host).
    let seeded = env
        .svc
        .storage()
        .create_task_item(
            "hub",
            &agent_store::task_items::NewTaskItem {
                title: "Legacy pre-seeded owner".into(),
                owner: "worker@old-laptop".into(),
                claim_host: "old-laptop".into(),
                claim_agent: "worker".into(),
                created_by: "lead@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let TaskReply::Items(found) = env
        .run(
            &local,
            TaskAction::List(TaskListRequest {
                owner: "worker@laptop".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        found.len(),
        4,
        "want all 4 tasks including seeded row: {found:?}"
    );
    assert!(found.iter().any(|it| it.id == seeded.id));

    // Agent name match stays exact: "Worker@Laptop" must NOT match "worker@Laptop".
    let TaskReply::Items(wrong_case_agent) = env
        .run(
            &local,
            TaskAction::List(TaskListRequest {
                owner: "Worker@Laptop".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(wrong_case_agent.is_empty(), "{wrong_case_agent:?}");

    // 5. DecideList asked_by matches exact agent + canonicalized host too.
    let dec = env
        .svc
        .storage()
        .create_decision(
            "hub",
            &NewDecision {
                kind: "design".into(),
                question: "Asked before rename?".into(),
                question_sha256: "aa".into(),
                needs: "relay".into(),
                asked_by: "worker@old-laptop".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let TaskReply::Decisions(decs) = env
        .run(
            &local,
            TaskAction::DecideList(DecisionListRequest {
                all: true,
                asked_by: "worker@LAPTOP".into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(decs.len(), 1);
    assert_eq!(decs[0].id, dec.id);
}

#[test]
fn config_check_script_fetches_pinned_and_refuses_unpinned_or_tampered() {
    use sha2::{Digest, Sha256};

    let dir = tempfile::Builder::new()
        .prefix("task-check-script-")
        .tempdir()
        .unwrap();
    let cfg = Config {
        host: "hub".into(),
        database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let env = TaskTestEnv::with_config(cfg);
    let local = TaskCaller::local("hub", "lead", None);
    let remote = TaskCaller::local("laptop", "worker", None);

    // 1. Unregistered source is refused.
    let unreg_err = env
        .run(
            &remote,
            TaskAction::ConfigCheckScript {
                source: "rmuxai".into(),
            },
        )
        .unwrap_err();
    assert!(
        format!("{unreg_err:#}").contains("no registered check for source"),
        "unregistered err = {unreg_err:#}"
    );

    // 2. Registered but UNPINNED check is refused with actionable pin command.
    env.run(
        &local,
        TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
            source: "rmuxai".into(),
            script: "rmuxai-check".into(),
            pin: false,
        }),
    )
    .unwrap();
    let unpinned_err = env
        .run(
            &remote,
            TaskAction::ConfigCheckScript {
                source: "rmuxai".into(),
            },
        )
        .unwrap_err();
    let unpinned_msg = format!("{unpinned_err:#}");
    assert!(
        unpinned_msg.contains("not pinned")
            && unpinned_msg.contains("agent task config checks set rmuxai rmuxai-check --pin"),
        "unpinned err = {unpinned_msg}"
    );

    // 3. Promote on disk + scripts table, pin in task_meta -> ConfigCheckScript returns exact bytes.
    let script_bytes = b"#!/bin/sh\n# escape test \x1b[32mok\x1b[0m\nexit 0\n";
    let sha: String = Sha256::digest(script_bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let scripts_dir = dir.path().join("scripts");
    std::fs::create_dir_all(&scripts_dir).unwrap();
    let script_file = scripts_dir.join("rmuxai-check");
    std::fs::write(&script_file, script_bytes).unwrap();
    env.svc
        .storage()
        .set_script(&PromotedScript {
            name: "rmuxai-check".into(),
            sha256: sha.clone(),
            source: "/tmp/rmuxai-check.sh".into(),
            promoted_by: "lead".into(),
            promoted_at: Time::now(),
        })
        .unwrap();
    env.run(
        &local,
        TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
            source: "rmuxai".into(),
            script: "rmuxai-check".into(),
            pin: true,
        }),
    )
    .unwrap();

    let TaskReply::CheckScript(rep) = env
        .run(
            &remote,
            TaskAction::ConfigCheckScript {
                source: "RMUXAI".into(),
            },
        )
        .unwrap()
    else {
        panic!("expected CheckScript reply")
    };
    assert_eq!(rep.store_host, "hub");
    assert_eq!(rep.source, "rmuxai");
    assert_eq!(rep.name, "rmuxai-check");
    assert_eq!(rep.sha256, sha);
    assert_eq!(rep.decode_content().unwrap(), script_bytes);

    // 4. Modified file on store disk is refused (sha256 mismatch).
    std::fs::write(&script_file, b"#!/bin/sh\necho tampered\n").unwrap();
    let disk_err = env
        .run(
            &remote,
            TaskAction::ConfigCheckScript {
                source: "rmuxai".into(),
            },
        )
        .unwrap_err();
    let disk_msg = format!("{disk_err:#}");
    assert!(
        disk_msg.contains("changed on disk") && disk_msg.contains("pinned"),
        "disk tamper err = {disk_msg}"
    );
}

#[test]
fn landed_revision_validation_reopen_clear_and_export_import_roundtrip() {
    let env = TaskTestEnv::new("hub");
    let c = TaskCaller::local("hub", "lead", None);
    let p = person("hub", Some(AnswerProof::Person));

    let TaskReply::Item(created) = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "Rewritten landing".into(),
                source: "rmuxai".into(),
                target_hosts: vec!["hub".into()],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: created.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Review),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha('a'),
                subject: "feat".into(),
                published: false,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &p,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Green),
            no_job: true,
            note: "verified".into(),
            ..Default::default()
        })),
    )
    .unwrap();

    // 1. Invalid match_kind refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: "bogus".into(),
                    landed_revision: sha('b'),
                    check_job_id: None,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("invalid land_check.match_kind"),
        "{err:#}"
    );

    // 2. Non-contained match_kind without landed_revision refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_PATCH_ID.into(),
                    landed_revision: String::new(),
                    check_job_id: None,
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("land_check.landed_revision"),
        "{err:#}"
    );

    // 3. Explicit match_kind without note refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_EXPLICIT.into(),
                    landed_revision: sha('b'),
                    check_job_id: Some(7),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("non-empty --note"), "{err:#}");

    // 4. check_job_id on non-explicit refused, and <=0 refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_PATCH_ID.into(),
                    landed_revision: sha('b'),
                    check_job_id: Some(7),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("only allowed with --landed-via"),
        "{err:#}"
    );

    // 5. Explicit --landed-via with note and check_job_id succeeds, sets landed_revision,
    //    and records metadata in the transition note.
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('c'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_EXPLICIT.into(),
                    landed_revision: sha('b'),
                    check_job_id: Some(99),
                    ..Default::default()
                }),
                note: "conflict-resolved cherry-pick".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(landed.state, TaskState::Landed);
    assert_eq!(landed.green_revision, sha('a'));
    assert_eq!(landed.landed_revision, sha('b'));

    let TaskReply::Detail(det) = env
        .run(
            &c,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let trans = det
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Transition)
        .unwrap();
    assert!(trans.body.contains("check job 99"), "body = {}", trans.body);
    assert!(
        trans.body.contains("conflict-resolved cherry-pick"),
        "body = {}",
        trans.body
    );
    assert_eq!(trans.meta.get("match_kind").unwrap(), "explicit");
    assert_eq!(trans.meta.get("landed_revision").unwrap(), &sha('b'));
    assert_eq!(trans.meta.get("check_job_id").unwrap(), 99);

    // 5b. Sending land_check / --landed-via on an already-landed task (whether
    //     state=Some(Landed) or state=None) must be refused loudly, never a no-op.
    for req_state in [Some(TaskState::Landed), None] {
        let already_err = env
            .run(
                &c,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: req_state,
                    land_check: Some(TaskLandCheck {
                        published_line: "origin/main".into(),
                        published_tip: sha('c'),
                        source_url: "github.com/example/rmuxai".into(),
                        match_kind: agent_bus::LAND_MATCH_EXPLICIT.into(),
                        landed_revision: sha('c'),
                        check_job_id: Some(100),
                        ..Default::default()
                    }),
                    note: "correction".into(),
                    ..Default::default()
                })),
            )
            .unwrap_err();
        assert!(
            format!("{already_err:#}").contains("requires a green -> landed transition"),
            "req_state={req_state:?}: {already_err:#}"
        );
    }

    // 6. Export/import round-trip preserves landed_revision.
    let TaskReply::Export(exp) = env.run(&c, TaskAction::Export).unwrap() else {
        panic!()
    };
    let env2 = TaskTestEnv::new("hub");
    env2.run(
        &c,
        TaskAction::Import(agent_bus::TaskImportRequest { jsonl: exp.jsonl }),
    )
    .unwrap();
    let TaskReply::Detail(det2) = env2
        .run(
            &c,
            TaskAction::Show {
                id: created.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(det2.item.landed_revision, sha('b'));

    // 7. Reopening landed -> in_progress clears both green_revision and landed_revision.
    let TaskReply::Item(reopened) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::InProgress),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(reopened.state, TaskState::InProgress);
    assert!(reopened.green_revision.is_empty());
    assert!(reopened.landed_revision.is_empty());
}

#[test]
fn batch_record_check_batch_update_and_batch_land_match() {
    let (_repo_tmp, repo_dir, rev_c1, rev_c2, rev_batch) = init_service_git_repo();
    // Create an unmerged sibling branch `rev_unmerged` off `rev_c1` so it is NOT an ancestor of `rev_batch`.
    let git = |args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test")
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    git(&["checkout", "-b", "unmerged", &rev_c1]);
    std::fs::write(repo_dir.join("unmerged.txt"), "diverged\n").unwrap();
    git(&["add", "unmerged.txt"]);
    git(&["commit", "-m", "unmerged change"]);
    let rev_unmerged = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "main"]);

    let script_sha = "ab".repeat(32);
    let env = TaskTestEnv::with_pinned_checks("hub", &[("rmuxai", "rmuxai-check", &script_sha)]);
    let c = TaskCaller::local("hub", "lead", None);
    let person = TaskCaller::local("hub", "", Some(AnswerProof::Person));

    env.run(
        &person,
        TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
            source: "rmuxai".into(),
            dir: repo_dir.to_string_lossy().into_owned(),
        }),
    )
    .unwrap();

    let mk_task = |title: &str, parent_id: &str| -> agent_bus::TaskItem {
        let TaskReply::Item(it) = env
            .run(
                &c,
                TaskAction::Create(TaskCreateRequest {
                    title: title.into(),
                    source: "rmuxai".into(),
                    parent_id: parent_id.into(),
                    target_hosts: vec!["hub".into()],
                    ..Default::default()
                }),
            )
            .unwrap()
        else {
            panic!()
        };
        it
    };

    let parent = mk_task("Batch parent", "");
    let child_ready = mk_task("Child ready", &parent.id);
    let child_late = mk_task("Child late (in_progress)", &parent.id);
    let child_unmerged = mk_task("Child unmerged", &parent.id);

    for (t, rev, state) in [
        (&parent, &rev_batch, TaskState::Review),
        (&child_ready, &rev_c1, TaskState::Review),
        (&child_late, &rev_c2, TaskState::InProgress),
        (&child_unmerged, &rev_unmerged, TaskState::Review),
    ] {
        env.run(
            &c,
            TaskAction::Claim(TaskClaimRequest {
                id: t.id.clone(),
                ..Default::default()
            }),
        )
        .unwrap();
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: (state != TaskState::InProgress).then_some(state),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "batch".into(),
                    revision: rev.clone(),
                    subject: t.title.clone(),
                    published: false,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap();
    }

    // 1. Passing recorded check on PARENT moves PARENT + ancestor review child
    //    `child_ready` to green, while skipping `child_late` (not review) and
    //    `child_unmerged` (not an ancestor).
    env.events.take();
    let TaskReply::CheckRecorded(chk) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: parent.id.clone(),
                job_id: 77,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: script_sha.clone(),
                cwd: "/var/tmp".into(),
                source_dir: repo_dir.to_string_lossy().into_owned(),
                source: "rmuxai".into(),
                revision: rev_batch.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(chk.moved_to_green, "reason = {}", chk.reason);
    assert_eq!(chk.item.state, TaskState::Green);
    assert_eq!(chk.item.green_revision, rev_batch);
    assert_eq!(chk.batch_greened.len(), 1, "{:?}", chk.batch_greened);
    assert_eq!(chk.batch_greened[0].id, child_ready.id);
    assert_eq!(chk.batch_greened[0].revision, rev_c1);
    assert_eq!(chk.batch_skipped.len(), 2, "{:?}", chk.batch_skipped);
    assert!(
        chk.batch_skipped
            .iter()
            .any(|s| s.id == child_late.id && s.reason.contains("not review")),
        "{:?}",
        chk.batch_skipped
    );
    assert!(
        chk.batch_skipped
            .iter()
            .any(|s| s.id == child_unmerged.id && s.reason.contains("not an ancestor")),
        "{:?}",
        chk.batch_skipped
    );

    // Check child_ready's timeline note cites batch parent and check job.
    let TaskReply::Detail(ready_det) = env
        .run(
            &c,
            TaskAction::Show {
                id: child_ready.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(ready_det.item.state, TaskState::Green);
    assert_eq!(ready_det.item.green_revision, rev_c1);
    let check_note = ready_det
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Check)
        .expect("check note on greened batch child");
    assert_eq!(check_note.meta.get("batch_parent").unwrap(), &parent.id);
    assert_eq!(check_note.meta.get("job_ref").unwrap(), "hub:77");
    assert!(check_note.body.contains("hub:77"), "{}", check_note.body);

    // 2. Late child moves to review, then `--batch PARENT` moves it to green
    //    citing hub:77; non-ancestor `child_unmerged` is refused.
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: child_late.id.clone(),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Item(late_green) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_late.id.clone(),
                state: Some(TaskState::Green),
                batch_parent: Some(agent_bus::BatchGreenProof {
                    parent_id: parent.id.clone(),
                    parent_revision: rev_batch.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(late_green.state, TaskState::Green);
    assert_eq!(late_green.green_revision, rev_c2);

    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_unmerged.id.clone(),
                state: Some(TaskState::Green),
                batch_parent: Some(agent_bus::BatchGreenProof {
                    parent_id: parent.id.clone(),
                    parent_revision: rev_batch.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("not an ancestor"), "{err:#}");

    // 3. LAND_MATCH_BATCH requires parent to be landed first, and propagates
    //    parent's rewritten landed_revision onto the child.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_ready.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('f'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_BATCH.into(),
                    landed_revision: sha('f'),
                    batch_parent: parent.id.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("expected landed or installed"),
        "{err:#}"
    );

    // Land parent as a squash commit `sha('f')`, then land child_ready via batch.
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: parent.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('f'),
                source_url: "github.com/example/rmuxai".into(),
                match_kind: agent_bus::LAND_MATCH_SQUASH_PATCH_ID.into(),
                landed_revision: sha('f'),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    let TaskReply::Item(child_landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_ready.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('f'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_BATCH.into(),
                    landed_revision: sha('f'),
                    batch_parent: parent.id.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(child_landed.state, TaskState::Landed);
    assert_eq!(child_landed.green_revision, rev_c1);
    assert_eq!(child_landed.landed_revision, sha('f'));
}

#[test]
fn batch_land_match_verifies_child_ancestry_and_record_check_rejects_unknown_sha() {
    let (_repo_tmp, repo_dir, rev_c1, _rev_c2, rev_batch) = init_service_git_repo();
    let git = |args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test")
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    git(&["checkout", "-b", "unmerged", &rev_c1]);
    std::fs::write(repo_dir.join("unmerged.txt"), "diverged\n").unwrap();
    git(&["add", "unmerged.txt"]);
    git(&["commit", "-m", "unmerged change"]);
    let rev_unmerged = git(&["rev-parse", "HEAD"]);
    git(&["checkout", "main"]);

    let script_sha = "ab".repeat(32);
    let env = TaskTestEnv::with_pinned_checks("hub", &[("rmuxai", "rmuxai-check", &script_sha)]);
    let c = TaskCaller::local("hub", "lead", None);
    let person = TaskCaller::local("hub", "", Some(AnswerProof::Person));

    env.run(
        &person,
        TaskAction::ConfigSetSource(agent_bus::TaskConfigSetSourceRequest {
            source: "rmuxai".into(),
            dir: repo_dir.to_string_lossy().into_owned(),
        }),
    )
    .unwrap();

    let mk_task = |title: &str, parent_id: &str| -> agent_bus::TaskItem {
        let TaskReply::Item(it) = env
            .run(
                &c,
                TaskAction::Create(TaskCreateRequest {
                    title: title.into(),
                    source: "rmuxai".into(),
                    parent_id: parent_id.into(),
                    target_hosts: vec!["hub".into()],
                    ..Default::default()
                }),
            )
            .unwrap()
        else {
            panic!()
        };
        it
    };

    let parent = mk_task("Batch parent", "");
    let child_unmerged = mk_task("Child unmerged", &parent.id);
    let child_unknown = mk_task("Child unknown SHA", &parent.id);
    let unknown_sha = sha('e');

    for (t, rev) in [
        (&parent, &rev_batch),
        (&child_unmerged, &rev_unmerged),
        (&child_unknown, &unknown_sha),
    ] {
        env.run(
            &c,
            TaskAction::Claim(TaskClaimRequest {
                id: t.id.clone(),
                ..Default::default()
            }),
        )
        .unwrap();
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Review),
                source_ref: Some(TaskRefInput {
                    source: "rmuxai".into(),
                    line: "batch".into(),
                    revision: rev.clone(),
                    subject: t.title.clone(),
                    published: false,
                    source_url: "github.com/example/rmuxai".into(),
                }),
                ..Default::default()
            })),
        )
        .unwrap();
    }

    // L5: When the store checkout contains `rev_batch`, a child whose head SHA
    // is unknown to the store repo (`git merge-base` exits 128) must be skipped
    // rather than falling back to a spoofed caller `BatchChildProof`.
    let TaskReply::CheckRecorded(chk) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: parent.id.clone(),
                job_id: 88,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: script_sha.clone(),
                cwd: "/var/tmp".into(),
                source_dir: repo_dir.to_string_lossy().into_owned(),
                source: "rmuxai".into(),
                revision: rev_batch.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                batch_children: vec![agent_bus::BatchChildProof {
                    item_id: child_unknown.id.clone(),
                    revision: unknown_sha.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                }],
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(chk.moved_to_green, "reason = {}", chk.reason);
    assert!(
        chk.batch_greened.is_empty(),
        "unknown/unmerged children must not be greened: {:?}",
        chk.batch_greened
    );
    assert!(
        chk.batch_skipped
            .iter()
            .any(|s| s.id == child_unknown.id && s.reason.contains("verifying ancestry")),
        "expected unknown SHA skip reason, got {:?}",
        chk.batch_skipped
    );

    // M2: Give `child_unmerged` its own passing check so it reaches `green`
    // with `rev_unmerged`, then squash-land `parent` at `sha('f')`. Attempting
    // to land `child_unmerged` via `LAND_MATCH_BATCH` must be refused by the
    // store because `rev_unmerged` is not an ancestor of `parent.green_revision`.
    let TaskReply::CheckRecorded(child_chk) = env
        .run(
            &c,
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: child_unmerged.id.clone(),
                job_id: 89,
                script: "rmuxai-check".into(),
                promoted_script: "rmuxai-check".into(),
                sha256: script_sha,
                cwd: "/var/tmp".into(),
                source_dir: repo_dir.to_string_lossy().into_owned(),
                source: "rmuxai".into(),
                revision: rev_unmerged.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(child_chk.moved_to_green);

    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: parent.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('f'),
                source_url: "github.com/example/rmuxai".into(),
                match_kind: agent_bus::LAND_MATCH_SQUASH_PATCH_ID.into(),
                landed_revision: sha('f'),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_unmerged.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('f'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_BATCH.into(),
                    landed_revision: sha('f'),
                    batch_parent: parent.id.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("not an ancestor"),
        "expected store-side ancestry refusal on LAND_MATCH_BATCH, got: {err:#}"
    );
}

#[test]
fn practice_proposals_create_list_show_answer_and_caller_enforcement() {
    let env = TaskTestEnv::new("hub");
    let worker = TaskCaller::local("hub", "worker", None);
    let other_agent = TaskCaller::local("hub", "other", None);
    let person = TaskCaller::local("hub", "", None);
    let remote_person = TaskCaller::local("laptop", "", None);

    // 1. Agent files proposal on boundary file -> attributed to verified caller
    //    `worker@hub`, flagged loosens_boundary_candidate = true, emits CHANGED_PRACTICE.
    env.events.take();
    let TaskReply::PracticeProposal(prop) = env
        .run(
            &worker,
            TaskAction::PracticeProposalCreate(agent_wire::PracticeProposeRequest {
                path: "rules/30-security.md".into(),
                what: "Clarify remote approval rule".into(),
                why: "Avoids confusion on leaf hosts".into(),
                patch: String::new(),
                base_blob: "abc123".into(),
            }),
        )
        .unwrap()
    else {
        panic!("expected PracticeProposal");
    };
    assert_eq!(prop.id, 1);
    assert_eq!(prop.status, "open");
    assert_eq!(prop.proposed_by, "worker@hub");
    assert!(prop.loosens_boundary_candidate);
    let evs = env.events.take();
    assert!(
        evs.iter()
            .any(|e| e.what == agent_bus::CHANGED_PRACTICE && e.id == "1"),
        "expected CHANGED_PRACTICE event: {evs:?}"
    );

    // 2. Agent cannot decline or accept; non-proposer agent cannot withdraw.
    let err = env
        .run(
            &worker,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "decline".into(),
                note: "nope".into(),
                commit: String::new(),
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").starts_with("agent-caller:"), "{err:#}");

    let err = env
        .run(
            &worker,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "accept".into(),
                note: String::new(),
                commit: "deadbeef".into(),
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").starts_with("agent-caller:"), "{err:#}");

    let err = env
        .run(
            &other_agent,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "withdraw".into(),
                note: String::new(),
                commit: String::new(),
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").starts_with("agent-caller:"), "{err:#}");

    // Remote person cannot accept (accept is local-only on the store host).
    let err = env
        .run(
            &remote_person,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "accept".into(),
                note: String::new(),
                commit: "deadbeef".into(),
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").starts_with("not-store-host:"), "{err:#}");

    // 3. Any verified caller can comment; local person can accept with commit SHA.
    let TaskReply::PracticeProposal(commented) = env
        .run(
            &other_agent,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "comment".into(),
                note: "good catch".into(),
                commit: String::new(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(commented.notes.len(), 1);
    assert_eq!(commented.notes[0].by, "other@hub");
    assert_eq!(commented.notes[0].kind, "comment");

    let TaskReply::PracticeProposal(accepted) = env
        .run(
            &person,
            TaskAction::PracticeProposalAnswer {
                id: prop.id,
                answer_action: "accept".into(),
                note: "committed".into(),
                commit: "0123456789abcdef0123456789abcdef01234567".into(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(accepted.status, "accepted");
    assert_eq!(accepted.commit, "0123456789abcdef0123456789abcdef01234567");

    // 4. Proposer agent CAN withdraw their own open proposal.
    let TaskReply::PracticeProposal(prop2) = env
        .run(
            &worker,
            TaskAction::PracticeProposalCreate(agent_wire::PracticeProposeRequest {
                path: "rules/10-how-to-work.md".into(),
                what: "Second idea".into(),
                why: "Testing withdraw".into(),
                patch: String::new(),
                base_blob: String::new(),
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(!prop2.loosens_boundary_candidate);
    let TaskReply::PracticeProposal(withdrawn) = env
        .run(
            &worker,
            TaskAction::PracticeProposalAnswer {
                id: prop2.id,
                answer_action: "withdraw".into(),
                note: "superseded".into(),
                commit: String::new(),
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(withdrawn.status, "withdrawn");

    // List open vs all + proposals_seq > 0.
    let TaskReply::PracticeProposals(open_list) = env
        .run(
            &person,
            TaskAction::PracticeProposalList {
                include_closed: false,
                limit_closed: 50,
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(open_list.proposals.is_empty());
    assert!(open_list.proposals_seq > 0);

    let TaskReply::PracticeProposals(all_list) = env
        .run(
            &person,
            TaskAction::PracticeProposalList {
                include_closed: true,
                limit_closed: 50,
            },
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(all_list.proposals.len(), 2);

    // 5. Fable L2: non-editable store path (e.g. .git/config, scripts/foo.sh) refused at propose.
    for bad_path in [".git/config", "scripts/foo.sh", "../escape.md"] {
        let err = env
            .run(
                &worker,
                TaskAction::PracticeProposalCreate(agent_wire::PracticeProposeRequest {
                    path: bad_path.into(),
                    what: "Bad path".into(),
                    why: "Should be refused".into(),
                    patch: String::new(),
                    base_blob: String::new(),
                }),
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").starts_with("path:"),
            "expected path: refusal for {bad_path:?}, got: {err:#}"
        );
    }

    // 6. Fable L6: accept rejects non-40-hex commit strings.
    let TaskReply::PracticeProposal(prop3) = env
        .run(
            &worker,
            TaskAction::PracticeProposalCreate(agent_wire::PracticeProposeRequest {
                path: "rules/10-how-to-work.md".into(),
                what: format!("Contains secret sk-{}", "z".repeat(32)),
                why: format!("Why with secret sk-{}", "y".repeat(32)),
                patch: format!("+sk-{}", "x".repeat(32)),
                base_blob: String::new(),
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    let err = env
        .run(
            &person,
            TaskAction::PracticeProposalAnswer {
                id: prop3.id,
                answer_action: "accept".into(),
                note: String::new(),
                commit: "not-a-valid-sha".into(),
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").starts_with("patch:"),
        "expected patch: refusal for invalid commit SHA, got: {err:#}"
    );

    // 7. Fable L4: remote OP_TASKS list/show scrubs secrets from what/why/patch/notes.
    let TaskReply::PracticeProposal(remote_shown) = env
        .run(
            &remote_person,
            TaskAction::PracticeProposalShow { id: prop3.id },
        )
        .unwrap()
    else {
        panic!();
    };
    assert!(
        !remote_shown
            .what
            .contains(&format!("sk-{}", "z".repeat(32))),
        "remote show leaked secret in what: {}",
        remote_shown.what
    );
    assert!(
        !remote_shown.why.contains(&format!("sk-{}", "y".repeat(32))),
        "remote show leaked secret in why: {}",
        remote_shown.why
    );
    assert!(
        !remote_shown
            .patch
            .contains(&format!("sk-{}", "x".repeat(32))),
        "remote show leaked secret in patch: {}",
        remote_shown.patch
    );
    let TaskReply::PracticeProposals(remote_list) = env
        .run(
            &remote_person,
            TaskAction::PracticeProposalList {
                include_closed: false,
                limit_closed: 50,
            },
        )
        .unwrap()
    else {
        panic!();
    };
    let listed3 = remote_list
        .proposals
        .iter()
        .find(|p| p.id == prop3.id)
        .unwrap();
    assert!(
        !listed3.what.contains(&format!("sk-{}", "z".repeat(32))),
        "remote list leaked secret in what: {}",
        listed3.what
    );

    // 8. N1: TaskAction::Info keeps schema_version == 2 and advertises
    //    `practice_proposals` in additive `features`.
    let TaskReply::Info(info) = env.run(&person, TaskAction::Info).unwrap() else {
        panic!();
    };
    assert_eq!(info.schema_version, 2);
    assert!(
        info.features
            .iter()
            .any(|f| f == agent_wire::TASK_FEATURE_PRACTICE_PROPOSALS),
        "expected practice_proposals in features, got {:?}",
        info.features
    );
}

// Schema v3 (S0 C0): a report records the verified caller's host as its
// origin; naming another host is refused; list filters by kind and origin.
#[test]
fn v3_report_create_records_origin_and_filters() {
    let env = TaskTestEnv::new("hub");
    let leaf = TaskCaller::local("laptop", "worker", None);
    let TaskReply::Item(report) = env
        .run(
            &leaf,
            TaskAction::Create(TaskCreateRequest {
                title: "wait --next returns at once".into(),
                kind: agent_bus::TaskKind::Report,
                error_signature: r#"{"cmd":"agent wait x --next","exit":2}"#.into(),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(report.kind, agent_bus::TaskKind::Report);
    assert_eq!(report.origin_host, "laptop");
    assert!(report.error_signature.contains("--next"));

    let err = env
        .run(
            &leaf,
            TaskAction::Create(TaskCreateRequest {
                title: "forged".into(),
                kind: agent_bus::TaskKind::Report,
                origin_host: "hub".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(r#"origin host "hub" is not the caller's host "laptop""#),
        "{err:#}"
    );

    let task = env.create(&lead("hub"), "fix wait");
    assert_eq!(task.kind, agent_bus::TaskKind::Task);
    assert_eq!(task.origin_host, "", "tasks record no origin unless given");

    let list = |req: TaskListRequest| -> Vec<String> {
        match env.run(&lead("hub"), TaskAction::List(req)).unwrap() {
            TaskReply::Items(items) => items.into_iter().map(|i| i.id).collect(),
            other => panic!("unexpected reply: {other:?}"),
        }
    };
    assert_eq!(
        list(TaskListRequest {
            kind: Some(agent_bus::TaskKind::Report),
            ..Default::default()
        }),
        vec![report.id.clone()]
    );
    assert_eq!(
        list(TaskListRequest {
            origin_host: "laptop".into(),
            ..Default::default()
        }),
        vec![report.id.clone()]
    );
}
