use std::collections::HashMap;
use std::sync::{Arc, Barrier, Mutex};

use anyhow::Result;

use agent_base::config::Config;
use agent_bus::{
    AnswerKind, AnswerProof, CHANGED_DECISIONS, CHANGED_TASKS, Caller, ChangedEvent,
    DecisionAnswerRequest, DecisionAskRequest, DecisionKind, DecisionListRequest, DecisionNeeds,
    DecisionNoteRequest, DecisionOption, DecisionSetNeedsRequest, DecisionStatus, ProofKind,
    StatusEvent, TaskAction, TaskArtifactInput, TaskArtifactKind, TaskBlockRequest,
    TaskClaimRequest, TaskCreateRequest, TaskDoneRequest, TaskExportRecord, TaskImportRequest,
    TaskInstallSource, TaskLandCheck, TaskListRequest, TaskReadyRequest, TaskRecordInstallRequest,
    TaskRefInput, TaskReply, TaskRequest, TaskState, TaskUpdateRequest,
};
use agent_store::{Job, Store, Time, open_read_only};
use agent_termd::{Ops, Session};

use super::agent_service::AgentService;
use super::events::EventPublisher;
use super::tasks::TaskCaller;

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

    fn with_config(cfg: Config) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("agent-service-tasks-")
            .tempdir_in("/var/tmp")
            .unwrap();
        let db_path = dir.path().join("rmuxai.db");
        let store = Arc::new(Store::open(&db_path).unwrap());
        let events = RecordingEvents::default();
        let mut svc = AgentService::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NoTerm),
            Arc::new(agent_backend::new_registry()),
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
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");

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
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Review),
                ..Default::default()
            })),
        )
        .is_err()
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
            target_hosts: Some(vec!["laptop".into()]),
            git_ref: Some(TaskRefInput {
                repo: "rmuxai".into(),
                branch: "feat".into(),
                commit_sha: sha('a'),
                subject: "add feature".into(),
                pushed_origin: false,
                origin_url: String::new(),
            }),
            state: Some(TaskState::Review),
            ..Default::default()
        })),
    )
    .unwrap();
    assert_eq!(env.events.take().len(), 1);

    // 3. review -> green requires exit-0 job or --no-job + note.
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
    // Failing job rejected.
    let mut bad_job = Job {
        script: "test.sh".into(),
        path: "/var/tmp/test.sh".into(),
        sha256: "abc".into(),
        content: "exit 1".into(),
        by: "worker".into(),
        host: "hub".into(),
        cwd: "/var/tmp".into(),
        started_at: Time::now(),
        ended_at: Some(Time::now()),
        exit_code: Some(1),
        ..Default::default()
    };
    env.store.create_job(&mut bad_job).unwrap();
    assert!(
        env.run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                job_id: Some(bad_job.id),
                ..Default::default()
            })),
        )
        .is_err()
    );
    // Passing exit-0 job succeeds.
    let mut ok_job = Job {
        script: "test.sh".into(),
        path: "/var/tmp/test.sh".into(),
        sha256: "def".into(),
        content: "exit 0".into(),
        by: "worker".into(),
        host: "hub".into(),
        cwd: "/var/tmp".into(),
        started_at: Time::now(),
        ended_at: Some(Time::now()),
        exit_code: Some(0),
        ..Default::default()
    };
    env.store.create_job(&mut ok_job).unwrap();
    env.events.take();
    let TaskReply::Item(green) = env
        .run(
            &worker,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Green),
                job_id: Some(ok_job.id),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(green.state, TaskState::Green);
    assert_eq!(env.events.take().len(), 1);

    // 4. green -> landed marks head ref pushed_origin = true.
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
                state: Some(TaskState::Landed),
                land_check: Some(TaskLandCheck {
                    default_ref: "refs/remotes/origin/main".into(),
                    default_tip_sha: sha('b'),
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
    assert!(detail.refs[0].pushed_origin);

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
                build_commit: "abc1234-dirty".into(),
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
                build_commit: sha('b'),
                source: TaskInstallSource::FleetBuild,
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(installed.state, TaskState::Installed);
    assert_eq!(env.events.take().len(), 1);

    // 7. installed only goes to done (not blocked, not cancelled, not in_progress).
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
    for bad in [TaskState::InProgress, TaskState::Cancelled, TaskState::Open] {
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

    // review -> green with --no-job + note succeeds; --no-job without note fails.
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
    assert!(
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: no_job_task.id.clone(),
                state: Some(TaskState::Green),
                no_job: true,
                ..Default::default()
            })),
        )
        .is_err()
    );
    let TaskReply::Item(g2) = env
        .run(
            &c,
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

    // Attach two refs on same repo -> only the second has is_head == true.
    let laptop = TaskCaller::local("laptop", "worker", None);
    env.run(
        &laptop,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: a.id.clone(),
            git_ref: Some(TaskRefInput {
                repo: "rmuxai".into(),
                branch: "feat".into(),
                commit_sha: sha('1'),
                subject: "v1".into(),
                pushed_origin: false,
                origin_url: String::new(),
            }),
            ..Default::default()
        })),
    )
    .unwrap();
    env.run(
        &laptop,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: a.id.clone(),
            git_ref: Some(TaskRefInput {
                repo: "rmuxai".into(),
                branch: "feat".into(),
                commit_sha: sha('2'),
                subject: "v2".into(),
                pushed_origin: true,
                origin_url: String::new(),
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
    assert_eq!(d.refs[1].commit_sha, sha('2'));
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
                repo: "rmuxai".into(),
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
                kind: TaskArtifactKind::Worktree,
                host: "Mac-Studio".into(),
                ref_value: "/var/tmp/wt".into(),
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
        question_sha256: "00".into(),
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

    // TaskCaller::from_bus handles verified and legacy callers cleanly.
    let req = TaskRequest::new(TaskAction::List(TaskListRequest::default()))
        .with_from("worker")
        .with_proof(AnswerProof::Person);
    let verified = TaskCaller::from_bus(Some(&Caller::verified("laptop")), &req);
    assert_eq!(verified.verified_host.as_deref(), Some("laptop"));
    assert_eq!(verified.agent, "worker");
    assert_eq!(verified.proof, Some(AnswerProof::Person));

    let legacy = TaskCaller::from_bus(Some(&Caller::unverified()), &req);
    assert_eq!(legacy.verified_host, None);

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
fn service_schema_version_refusal_and_imported_signed_decision_checks() {
    // 1. Imported open decision with needs = signed refuses relayed, person, and signed.
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let signed_open = TaskExportRecord::Decision(agent_bus::Decision {
        id: "hub-d1".into(),
        kind: DecisionKind::Install,
        question: "Legacy signed approval".into(),
        question_sha256: "ab".into(),
        needs: DecisionNeeds::Signed,
        asked_by: "lead@hub".into(),
        asked_at: agent_bus::Time::date_utc(2026, 12, 4, 12, 0, 0, 0),
        status: DecisionStatus::Open,
        ..Default::default()
    });
    env.run(
        &c,
        TaskAction::Import(TaskImportRequest {
            jsonl: format!("{}\n", serde_json::to_string(&signed_open).unwrap()),
        }),
    )
    .unwrap();
    env.events.take();

    let relayed = TaskCaller::local(
        "hub",
        "lead",
        Some(AnswerProof::Relayed {
            from_host: "phone".into(),
            msg_ref: "hub:77".into(),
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
    assert!(msg.contains('9') && msg.contains('1'), "{msg}");
    assert!(env.events.take().is_empty());
}
