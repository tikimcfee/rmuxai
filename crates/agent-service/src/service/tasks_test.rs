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
    TaskRecordCheckRequest, TaskRecordInstallRequest, TaskRefInput, TaskReply, TaskRequest,
    TaskState, TaskUpdateRequest, Time as BusTime,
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
fn task_caller_from_bus_and_read_only_export() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let t_open = env.create(&c, "Exported");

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
    assert_eq!(claimed.state, TaskState::Active);
    assert_eq!(claimed.owner, "worker@laptop");
    assert_eq!(claimed.assigned_by, "lead@hub");

    // 3(b) Reopening from done or cancelled clears owner.
    env.run(
        &worker,
        TaskAction::Done(TaskDoneRequest {
            id: assigned.id.clone(),
            note: "finished".into(),
            resolution: "finished".into(),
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
            resolution: Some("dropped for now".into()),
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
            ctx.item.state = "done".into();
            ctx.item.landed_rev = sha('a');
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
    // Installs are a badge: the item stays done.
    assert_eq!(installed.state, TaskState::Done);
    assert_eq!(installed.installed_hosts, vec!["laptop".to_string()]);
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
    env.events.take();

    // Local store-host caller, remote caller, and legacy caller are ALL refused
    // when passing `job_id` to `task update`, and the error names `agent task check`.
    for (label, caller) in [("local", &local), ("remote", &remote), ("legacy", &legacy)] {
        let err = env
            .run(
                caller,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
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

    // `--no-job` is gone in schema v3: an agent and a person are both refused,
    // and the refusal names `agent run --task`.
    for (label, caller) in [("agent", &remote), ("person", &remote_person)] {
        let err = env
            .run(
                caller,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: t.id.clone(),
                    no_job: true,
                    note: "ran tests on laptop".into(),
                    ..Default::default()
                })),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("agent run --task"),
            "{label} --no-job err = {err:#}"
        );
    }
    assert!(env.events.take().is_empty());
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
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: t.id.clone(),
            state: Some(TaskState::Done),
            resolution: Some("landed on main".into()),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('a'),
                source_url: "github.com/example/rmuxai".into(),
                landed_revision: sha('a'),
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
fn record_check_stamps_check_rev_and_rejects_unverified_or_non_passing() {
    // 0. With default empty `tasks.checks`, even a promoted clean exit-0 check cannot pass.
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
    assert!(!unreg_rep.passed);
    assert_eq!(unreg_rep.item.state, TaskState::Active);
    assert!(unreg_rep.item.check_rev.is_empty());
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

    // 3. Non-passing conditions (including plain script and wrong promoted script)
    // each leave the item active with no check badge and record a check note.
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
        assert!(!rep.passed, "{label} should not pass");
        assert_eq!(rep.item.state, TaskState::Active, "{label}");
        assert!(rep.item.check_rev.is_empty(), "{label}");
        assert!(
            rep.reason.contains(expect_sub),
            "{label}: reason = {:?}",
            rep.reason
        );
    }

    // 4. Passing registered promoted check from verified remote host `laptop`
    // stamps `check_rev` without moving the state, emits CHANGED_TASKS, and
    // records `laptop:7`, promoted script name, and sha256 in the check note
    // and meta.
    env.events.take();
    let remote = TaskCaller::local("laptop", "worker", None);
    let TaskReply::CheckRecorded(rep) = env.run(&remote, TaskAction::RecordCheck(base)).unwrap()
    else {
        panic!()
    };
    assert!(rep.passed);
    assert_eq!(rep.item.state, TaskState::Active);
    assert_eq!(rep.item.check_rev, head_sha);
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
            && last_note.body.contains("check passed"),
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
fn record_check_requires_item_repo_and_only_matches_item_repo_head_ref() {
    let env = TaskTestEnv::with_checks(
        "hub",
        &[("rmuxai", "rmuxai-check"), ("other-repo", "other-check")],
    );
    let c = lead("hub");
    let sha_a = sha('a');
    let sha_b = sha('b');
    let sha_c = sha('c');

    // 1. Task with empty `item.repo` cannot pass a check even with a head ref in a registered repo.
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
    assert!(!no_repo_rep.passed);
    assert_eq!(no_repo_rep.item.state, TaskState::Active);
    assert!(no_repo_rep.item.check_rev.is_empty());
    assert!(
        no_repo_rep.reason.contains("task has no source set"),
        "reason = {}",
        no_repo_rep.reason
    );

    // 2. Task with `item.repo = "rmuxai"` and ONLY a head ref for `"other-repo"`:
    // running `other-check` on `other-repo` does not pass and names expected vs seen repo.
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
    assert!(!other_rep.passed);
    assert_eq!(other_rep.item.state, TaskState::Active);
    assert!(other_rep.item.check_rev.is_empty());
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
    assert!(!third_rep.passed);
    assert!(
        third_rep.reason.contains("third-repo")
            && third_rep.reason.contains("rmuxai")
            && !third_rep.reason.contains("has no head revision"),
        "third-repo reason = {}",
        third_rep.reason
    );

    // 4. Only `rmuxai-check` on `rmuxai`'s head ref `sha_a` stamps the check badge.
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
    assert!(ok_rep.passed, "reason = {}", ok_rep.reason);
    assert_eq!(ok_rep.item.state, TaskState::Active);
    assert_eq!(ok_rep.item.check_rev, sha_a);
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

    // Wrong content sha256 with matching promoted script name does not pass.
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
    assert!(!wrong.passed);
    assert_eq!(wrong.item.state, TaskState::Active);
    assert!(wrong.item.check_rev.is_empty());
    assert!(
        wrong.reason.contains("pinned sha256"),
        "wrong sha reason = {}",
        wrong.reason
    );

    // Exact pinned sha256 stamps the check badge.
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
    assert!(ok.passed, "reason = {}", ok.reason);
    assert_eq!(ok.item.state, TaskState::Active);
    assert_eq!(ok.item.check_rev, head);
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

    // RecordCheck enforces the pinned sha256 from `task_meta` (wrong sha does not pass, good sha stamps the check badge).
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
    assert!(!wrong_rep.passed);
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
    assert!(ok_rep.passed, "reason = {}", ok_rep.reason);
    assert_eq!(ok_rep.item.state, TaskState::Active);
    assert_eq!(ok_rep.item.check_rev, head);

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
fn v1_jsonl_import_is_refused_by_a_v3_store() {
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

    // A v3 store refuses a pre-v3 snapshot outright (its migration, not the
    // import, converts old rows) and imports nothing.
    let err = env
        .run(
            &c,
            TaskAction::Import(TaskImportRequest { jsonl: v1_jsonl }),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("cannot import a schema v1 task snapshot"),
        "{err:#}"
    );
    assert!(
        env.run(
            &c,
            TaskAction::Show {
                id: "legacy-hub-t1".into(),
            },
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
                state: Some(TaskState::Done),
                resolution: Some("landed on main".into()),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: rev.clone(),
                    source_url: "github.com/example/rmuxai".into(),
                    landed_revision: rev.clone(),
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

    // Record install on hub: task stays done, list exposes installed_hosts = ["hub"].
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
                state: Some(TaskState::Done),
                ..Default::default()
            }),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(landed_list.len(), 1);
    assert_eq!(landed_list[0].installed_hosts, vec!["hub".to_string()]);

    // Recording laptop clears its skip reason; the item stays done (installs
    // are a badge).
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
    assert_eq!(installed_item.state, TaskState::Done);
    assert_eq!(
        installed_item.installed_hosts,
        vec!["hub".to_string(), "laptop".to_string()]
    );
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
fn landed_and_installed_refuse_ref_attach_reopen_clears_landing_and_installs() {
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
            state: Some(TaskState::Done),
            resolution: Some("landed the real fix".into()),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: rev_green.clone(),
                source_url: "github.com/example/rmuxai".into(),
                landed_revision: rev_green.clone(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    )
    .unwrap();

    // Attaching an older ref while done is refused, telling caller to reopen.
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
        err.to_string().contains("reopen it") && err.to_string().contains("--state open"),
        "expected reopen hint on landed ref attach, got {err:#}"
    );

    // Record installs (a badge: the item stays done).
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

    // Attaching a ref while done with installs is ALSO refused.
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
        err_inst.to_string().contains("reopen it") && err_inst.to_string().contains("--state open"),
        "expected reopen hint on installed ref attach, got {err_inst:#}"
    );

    // Reopening `done -> open` clears the resolution, outcome, `landed_rev`
    // and all recorded installs, keeping them in the transition note's meta.
    let TaskReply::Item(reopened) = env
        .run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Open),
                note: "needs follow-up".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!();
    };
    assert_eq!(reopened.state, TaskState::Open);
    assert!(reopened.landed_rev.is_empty());
    assert!(reopened.resolution.is_empty());
    assert_eq!(reopened.outcome, None);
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
    let reopen_note = det.notes.last().unwrap();
    assert_eq!(reopen_note.body, "needs follow-up");
    assert_eq!(
        reopen_note.meta.get("cleared_landed_rev"),
        Some(&serde_json::json!(rev_green))
    );
    assert_eq!(
        reopen_note.meta.get("cleared_installs"),
        Some(&serde_json::json!(2))
    );
    assert_eq!(
        reopen_note.meta.get("cleared_resolution"),
        Some(&serde_json::json!("landed the real fix"))
    );
}

#[test]
fn land_check_requires_matching_non_empty_source_url() {
    let env = TaskTestEnv::new("hub");
    let local = person("hub", Some(AnswerProof::Person));

    let make_active = |source_url: &str| -> String {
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
        created.id
    };
    let land = |id: &str, source_url: &str| -> Result<TaskReply> {
        env.run(
            &local,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: id.into(),
                state: Some(TaskState::Done),
                resolution: Some("landed on main".into()),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('a'),
                    source_url: source_url.into(),
                    landed_revision: sha('a'),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
    };

    // 1. Empty head ref source_url is refused.
    let id_no_ref_url = make_active("");
    let err1 = land(&id_no_ref_url, "github.com/example/rmuxai").unwrap_err();
    assert!(err1.to_string().contains("has no source_url"), "{err1:#}");

    // 2. Empty land_check source_url is refused.
    let id_with_url = make_active("github.com/example/rmuxai");
    let err2 = land(&id_with_url, "").unwrap_err();
    assert!(
        err2.to_string().contains("non-empty source_url"),
        "{err2:#}"
    );

    // 3. Mismatched land_check source_url is refused.
    let err3 = land(&id_with_url, "github.com/attacker/fork").unwrap_err();
    assert!(err3.to_string().contains("does not match"), "{err3:#}");

    // 4. Matching source_url succeeds and records source_url in the transition note.
    let TaskReply::Item(landed) = land(&id_with_url, "github.com/example/rmuxai").unwrap() else {
        panic!();
    };
    assert_eq!(landed.state, TaskState::Done);
    assert_eq!(landed.landed_rev, sha('a'));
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

    // 0. An install on a task that has not landed is refused.
    let not_landed_err = env
        .run(
            &laptop_caller,
            TaskAction::RecordInstall(TaskRecordInstallRequest {
                item_id: created.id.clone(),
                host: "laptop".into(),
                build_revision: rev_new.clone(),
                source: TaskInstallSource::Manual,
            }),
        )
        .unwrap_err();
    assert!(
        not_landed_err.to_string().contains("without a landing"),
        "expected not-landed refusal, got {not_landed_err:#}"
    );

    env.run(
        &local,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: created.id.clone(),
            state: Some(TaskState::Done),
            resolution: Some("landed v2".into()),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: rev_task.clone(),
                source_url: "github.com/example/rmuxai".into(),
                landed_revision: rev_task.clone(),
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
    assert_eq!(det.item.state, TaskState::Done);
    assert_eq!(det.installs.len(), 3);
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
            state: Some(TaskState::Done),
            resolution: Some("landed on main".into()),
            land_check: Some(TaskLandCheck {
                published_line: "origin/main".into(),
                published_tip: sha('a'),
                source_url: "github.com/example/rmuxai".into(),
                landed_revision: sha('a'),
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

    // 1. Invalid match_kind refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("cherry-picked".into()),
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

    // 2. A landing without landed_revision is refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("cherry-picked".into()),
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

    // 3. A landing without a resolution (the task has none) is refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                land_check: Some(TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: sha('b'),
                    source_url: "github.com/example/rmuxai".into(),
                    match_kind: agent_bus::LAND_MATCH_EXPLICIT.into(),
                    landed_revision: sha('b'),
                    check_job_id: Some(7),
                    ..Default::default()
                }),
                note: "conflict-resolved cherry-pick".into(),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("done needs a resolution"),
        "{err:#}"
    );

    // 4. check_job_id on non-explicit refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("cherry-picked".into()),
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

    // 5. Explicit --landed-via with note and check_job_id succeeds, sets landed_rev,
    //    and records metadata in the transition note.
    let TaskReply::Item(landed) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("cherry-picked onto main".into()),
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
    assert_eq!(landed.state, TaskState::Done);
    // No check was recorded: the badge stays empty and the landing notes check: none.
    assert!(landed.check_rev.is_empty());
    assert_eq!(landed.landed_rev, sha('b'));
    assert_eq!(landed.outcome, Some(agent_bus::TaskOutcome::Commit));
    assert_eq!(landed.resolution, "cherry-picked onto main");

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
    assert_eq!(trans.meta.get("landed_rev").unwrap(), &sha('b'));
    assert_eq!(trans.meta.get("check_job_id").unwrap(), 99);
    assert_eq!(trans.meta.get("check").unwrap(), "none");

    // 5b. Sending land_check / --landed-via on an already-landed task (whether
    //     state=Some(Done) or state=None) must be refused loudly, never a no-op.
    for (req_state, expect) in [
        (Some(TaskState::Done), "is already done"),
        (None, "pass it with state done"),
    ] {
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
            format!("{already_err:#}").contains(expect),
            "req_state={req_state:?}: {already_err:#}"
        );
    }

    // 6. Export/import round-trip preserves landed_rev.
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
    assert_eq!(det2.item.landed_rev, sha('b'));
    assert_eq!(det2.item.state, TaskState::Done);

    // 7. Reopening done -> open needs a note, and clears landed_rev and the
    //    resolution.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Open),
                ..Default::default()
            })),
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("needs a note"), "{err:#}");
    let TaskReply::Item(reopened) = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Open),
                note: "the cherry-pick was reverted".into(),
                ..Default::default()
            })),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(reopened.state, TaskState::Open);
    assert!(reopened.landed_rev.is_empty());
    assert!(reopened.resolution.is_empty());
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
    let child_late = mk_task("Child late (open)", &parent.id);
    let child_unmerged = mk_task("Child unmerged", &parent.id);

    for (t, rev, claim) in [
        (&parent, &rev_batch, true),
        (&child_ready, &rev_c1, true),
        (&child_late, &rev_c2, false),
        (&child_unmerged, &rev_unmerged, true),
    ] {
        if claim {
            env.run(
                &c,
                TaskAction::Claim(TaskClaimRequest {
                    id: t.id.clone(),
                    ..Default::default()
                }),
            )
            .unwrap();
        }
        env.run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: t.id.clone(),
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

    // 1. Passing recorded check on PARENT stamps the check badge on PARENT and
    //    on the ancestor children `child_ready` (active) and `child_late`
    //    (open), never moving a state, while skipping `child_unmerged` (not an
    //    ancestor).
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
    assert!(chk.passed, "reason = {}", chk.reason);
    assert_eq!(chk.item.state, TaskState::Active);
    assert_eq!(chk.item.check_rev, rev_batch);
    assert_eq!(chk.batch_checked.len(), 2, "{:?}", chk.batch_checked);
    assert!(
        chk.batch_checked
            .iter()
            .any(|g| g.id == child_ready.id && g.revision == rev_c1),
        "{:?}",
        chk.batch_checked
    );
    assert!(
        chk.batch_checked
            .iter()
            .any(|g| g.id == child_late.id && g.revision == rev_c2),
        "{:?}",
        chk.batch_checked
    );
    assert_eq!(chk.batch_skipped.len(), 1, "{:?}", chk.batch_skipped);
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
    assert_eq!(ready_det.item.state, TaskState::Active);
    assert_eq!(ready_det.item.check_rev, rev_c1);
    let check_note = ready_det
        .notes
        .iter()
        .rev()
        .find(|n| n.kind == TaskNoteKind::Check)
        .expect("check note on checked batch child");
    assert_eq!(check_note.meta.get("batch_parent").unwrap(), &parent.id);
    assert_eq!(check_note.meta.get("job_ref").unwrap(), "hub:77");
    assert!(check_note.body.contains("hub:77"), "{}", check_note.body);

    // 2. LAND_MATCH_BATCH requires parent to be landed first, and propagates
    //    parent's rewritten landed_rev onto the child.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_ready.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("landed with the batch".into()),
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
    assert!(format!("{err:#}").contains("without a landing"), "{err:#}");

    // Land parent as a squash commit `sha('f')`, then land child_ready via batch.
    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: parent.id.clone(),
            state: Some(TaskState::Done),
            resolution: Some("batch squashed onto main".into()),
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
                state: Some(TaskState::Done),
                resolution: Some("landed with the batch".into()),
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
    assert_eq!(child_landed.state, TaskState::Done);
    assert_eq!(child_landed.check_rev, rev_c1);
    assert_eq!(child_landed.landed_rev, sha('f'));
    assert_eq!(child_landed.outcome, Some(agent_bus::TaskOutcome::Commit));

    // A non-ancestor child cannot land via the batch.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: child_unmerged.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("landed with the batch".into()),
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
    assert!(format!("{err:#}").contains("not an ancestor"), "{err:#}");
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
    assert!(chk.passed, "reason = {}", chk.reason);
    assert!(
        chk.batch_checked.is_empty(),
        "unknown/unmerged children must not be checked: {:?}",
        chk.batch_checked
    );
    assert!(
        chk.batch_skipped
            .iter()
            .any(|s| s.id == child_unknown.id && s.reason.contains("verifying ancestry")),
        "expected unknown SHA skip reason, got {:?}",
        chk.batch_skipped
    );

    // M2: Give `child_unmerged` its own passing check so it carries the check
    // badge at `rev_unmerged`, then squash-land `parent` at `sha('f')`.
    // Attempting to land `child_unmerged` via `LAND_MATCH_BATCH` must be
    // refused because `rev_unmerged` is not an ancestor of the parent's head.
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
    assert!(child_chk.passed);
    assert_eq!(child_chk.item.check_rev, rev_unmerged);

    env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            id: parent.id.clone(),
            state: Some(TaskState::Done),
            resolution: Some("batch squashed onto main".into()),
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
                state: Some(TaskState::Done),
                resolution: Some("landed with the batch".into()),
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

    // 8. N1: TaskAction::Info reports the current schema_version and advertises
    //    `practice_proposals` in additive `features`.
    let TaskReply::Info(info) = env.run(&person, TaskAction::Info).unwrap() else {
        panic!();
    };
    assert_eq!(info.schema_version, agent_bus::TASK_SCHEMA_VERSION);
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

// ---------------------------------------------------------------------------
// Schema v3 (S0): states, closing rules, links, --claim, --if-version, landing.
// ---------------------------------------------------------------------------

fn item_of(reply: Result<TaskReply>) -> agent_bus::TaskItem {
    match reply.unwrap() {
        TaskReply::Item(it) => it,
        other => panic!("unexpected reply: {other:?}"),
    }
}

fn update(id: &str) -> TaskUpdateRequest {
    TaskUpdateRequest {
        id: id.into(),
        ..Default::default()
    }
}

fn show(env: &TaskTestEnv, c: &TaskCaller, id: &str) -> agent_bus::TaskDetail {
    match env.run(c, TaskAction::Show { id: id.into() }).unwrap() {
        TaskReply::Detail(d) => d,
        other => panic!("unexpected reply: {other:?}"),
    }
}

fn changed_ids(env: &TaskTestEnv) -> Vec<String> {
    env.events
        .take()
        .into_iter()
        .filter(|e| e.what == CHANGED_TASKS)
        .map(|e| e.id)
        .collect()
}

fn report(env: &TaskTestEnv, c: &TaskCaller, title: &str) -> agent_bus::TaskItem {
    item_of(env.run(
        c,
        TaskAction::Create(TaskCreateRequest {
            title: title.into(),
            kind: agent_bus::TaskKind::Report,
            ..Default::default()
        }),
    ))
}

#[test]
fn v3_transition_table_and_closing_needs_a_resolution() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let t = env.create(&c, "Work");
    assert_eq!(t.id, "hub-t1");
    assert_eq!(t.state, TaskState::Open);

    // open -> active only by claim.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Active),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("agent task claim t1"), "{err:#}");
    env.events.take();
    let claimed = item_of(env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    ));
    assert_eq!(claimed.state, TaskState::Active);
    assert_eq!(claimed.owner, "lead@hub");
    assert_eq!(changed_ids(&env), vec![t.id.clone()]);

    // active -> open by release clears the owner.
    let released = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            release: true,
            ..update(&t.id)
        })),
    ));
    assert_eq!(released.state, TaskState::Open);
    assert!(released.owner.is_empty());

    // Block from active; blocked -> open is refused while prev is active;
    // unblock restores active.
    env.run(
        &c,
        TaskAction::Claim(TaskClaimRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
    )
    .unwrap();
    let blocked = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Blocked),
            note: "waiting on hub-t9".into(),
            ..update(&t.id)
        })),
    ));
    assert_eq!(blocked.state, TaskState::Blocked);
    assert_eq!(blocked.prev_state, Some(TaskState::Active));
    assert_eq!(blocked.blocked_reason, "waiting on hub-t9");
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Open),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("--unblock"), "{err:#}");
    let unblocked = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            unblock: true,
            ..update(&t.id)
        })),
    ));
    assert_eq!(unblocked.state, TaskState::Active);
    assert!(unblocked.blocked_reason.is_empty());

    // The pre-v3 states are refused with the badges hint; --no-job too.
    for old in [
        TaskState::InProgress,
        TaskState::Review,
        TaskState::Green,
        TaskState::Landed,
        TaskState::Installed,
    ] {
        let err = env
            .run(
                &c,
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    state: Some(old),
                    ..update(&t.id)
                })),
            )
            .unwrap_err();
        assert_eq!(err.to_string(), agent_bus::TASK_PRE_V3_STATE_HINT);
    }
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                no_job: true,
                note: "checked by hand".into(),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("--no-job was removed"), "{err:#}");

    // Done needs a resolution: the exact refusal, and no write.
    let before = show(&env, &c, &t.id).item.version;
    for action in [
        TaskAction::Done(TaskDoneRequest {
            id: t.id.clone(),
            ..Default::default()
        }),
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Done),
            resolution: Some("   ".into()),
            ..update(&t.id)
        })),
    ] {
        let err = env.run(&c, action).unwrap_err();
        assert_eq!(
            err.to_string(),
            "t1: done needs a resolution (what changed, and the rev or file): agent task done t1 --resolution \"...\""
        );
    }
    assert_eq!(show(&env, &c, &t.id).item.version, before);
    let err = env
        .run(
            &c,
            TaskAction::Done(TaskDoneRequest {
                id: t.id.clone(),
                resolution: "x".repeat(2001),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(err.to_string().contains("at most 2000"), "{err:#}");

    let done = item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: t.id.clone(),
            resolution: "fixed in crates/agent/src/cli/task.rs".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(done.state, TaskState::Done);
    assert_eq!(done.resolution, "fixed in crates/agent/src/cli/task.rs");
    assert_eq!(done.outcome, Some(agent_bus::TaskOutcome::Note));
    assert!(!done.closed_at.is_zero());

    // A closed item moves only by reopening, which needs a note and clears
    // the close.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Cancelled),
                resolution: Some("never mind".into()),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("reopen it first"), "{err:#}");
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Open),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("needs a note"), "{err:#}");
    let reopened = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Open),
            note: "the fix regressed".into(),
            ..update(&t.id)
        })),
    ));
    assert_eq!(reopened.state, TaskState::Open);
    assert!(reopened.resolution.is_empty());
    assert_eq!(reopened.outcome, None);
    assert!(reopened.closed_at.is_zero());
    assert!(reopened.owner.is_empty());

    // Cancel needs a resolution too; its outcome stays unset unless given.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Cancelled),
                ..update(&t.id)
            })),
        )
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "t1: cancelled needs a resolution (why it stops here): agent task update t1 --state cancelled --resolution \"...\""
    );
    let cancelled = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Cancelled),
            resolution: Some("superseded by hub-t5".into()),
            ..update(&t.id)
        })),
    ));
    assert_eq!(cancelled.state, TaskState::Cancelled);
    assert_eq!(cancelled.outcome, None);

    // An outcome is set only when closing.
    let t2 = env.create(&c, "Other");
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                outcome: Some(agent_bus::TaskOutcome::Wontfix),
                ..update(&t2.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("--outcome is set when"), "{err:#}");
    // A blocked item can close directly.
    env.run(
        &c,
        TaskAction::Block(TaskBlockRequest {
            id: t2.id.clone(),
            reason: "parked".into(),
            ..Default::default()
        }),
    )
    .unwrap();
    let closed = item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: t2.id.clone(),
            resolution: "no longer needed".into(),
            outcome: Some(agent_bus::TaskOutcome::Wontfix),
            ..Default::default()
        }),
    ));
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.outcome, Some(agent_bus::TaskOutcome::Wontfix));
    assert!(closed.blocked_reason.is_empty());
    assert_eq!(closed.prev_state, None);
}

#[test]
fn v3_resolves_closes_a_report_on_its_last_done_task_and_notes_cancel_and_reopen() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let r = report(&env, &c, "land-check misses squash merges");
    let plain = env.create(&c, "Not a report");

    // --resolves takes only a report.
    let err = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "bad link".into(),
                resolves: vec![plain.id.clone()],
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(err.to_string().contains("is not a report"), "{err:#}");

    let t1 = item_of(env.run(
        &c,
        TaskAction::Create(TaskCreateRequest {
            title: "Fix part one".into(),
            resolves: vec![r.id.clone()],
            ..Default::default()
        }),
    ));
    assert!(
        t1.links
            .iter()
            .any(|l| l.report_id == r.id && l.kind == agent_bus::TaskLinkKind::Resolves)
    );
    let t2 = env.create(&c, "Fix part two");
    let linked = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            add_resolves: vec![r.id.clone()],
            ..update(&t2.id)
        })),
    ));
    assert_eq!(linked.links.len(), 1);
    // The report sees both links.
    assert_eq!(show(&env, &c, &r.id).item.links.len(), 2);

    // Landing one task leaves the report open.
    env.store
        .mutate_task_item(&t1.id, None, |ctx| {
            ctx.item.landed_rev = sha('a');
            Ok(())
        })
        .unwrap();
    env.events.take();
    item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: t1.id.clone(),
            resolution: "squash patch-ids compared".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(show(&env, &c, &r.id).item.state, TaskState::Open);
    assert_eq!(changed_ids(&env), vec![t1.id.clone()]);

    // The last one closes it, in the same write, with one change event.
    item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: t2.id.clone(),
            resolution: "doc updated".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(changed_ids(&env), vec![t2.id.clone(), r.id.clone()]);
    let closed = show(&env, &c, &r.id).item;
    assert_eq!(closed.state, TaskState::Done);
    assert_eq!(closed.outcome, Some(agent_bus::TaskOutcome::Commit));
    assert_eq!(
        closed.resolution,
        format!(
            "Resolved by t3 (landed {}): squash patch-ids compared; t4: doc updated",
            &sha('a')[..12]
        )
    );

    // Reopening a task notes the report and leaves it done.
    item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Open),
            note: "regressed".into(),
            ..update(&t2.id)
        })),
    ));
    let after_reopen = show(&env, &c, &r.id);
    assert_eq!(after_reopen.item.state, TaskState::Done);
    assert!(
        after_reopen.notes.iter().any(|n| n
            .body
            .starts_with("t4 was reopened; this report stays done")),
        "{:?}",
        after_reopen.notes
    );

    // A cancelled task notes the report and leaves it open.
    let r2 = report(&env, &c, "second report");
    let t5 = item_of(env.run(
        &c,
        TaskAction::Create(TaskCreateRequest {
            title: "Try a fix".into(),
            resolves: vec![r2.id.clone()],
            ..Default::default()
        }),
    ));
    item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Cancelled),
            resolution: Some("wrong approach".into()),
            ..update(&t5.id)
        })),
    ));
    let r2_now = show(&env, &c, &r2.id);
    assert_eq!(r2_now.item.state, TaskState::Open);
    assert!(
        r2_now
            .notes
            .iter()
            .any(|n| n.body == "t6 was cancelled (wrong approach); this report stays open"),
        "{:?}",
        r2_now.notes
    );

    // A report with a link only through a done task closes once linked.
    let r3 = report(&env, &c, "third report");
    let t8 = env.create(&c, "Already done");
    item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: t8.id.clone(),
            resolution: "shipped earlier".into(),
            ..Default::default()
        }),
    ));
    item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            add_resolves: vec![r3.id.clone()],
            ..update(&t8.id)
        })),
    ));
    assert_eq!(show(&env, &c, &r3.id).item.state, TaskState::Done);

    // --unresolve removes a link; a missing one is refused.
    let unlinked = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            rm_resolves: vec![r2.id.clone()],
            ..update(&t5.id)
        })),
    ));
    assert!(unlinked.links.is_empty());
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                rm_resolves: vec![r2.id.clone()],
                ..update(&t5.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("has no resolves link"), "{err:#}");
}

#[test]
fn v3_done_reports_parent_open_children_and_never_closes_the_parent() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let parent = env.create(&c, "Batch");
    let mk = |title: &str| {
        item_of(env.run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: title.into(),
                parent_id: parent.id.clone(),
                ..Default::default()
            }),
        ))
    };
    let a = mk("child a");
    let b = mk("child b");
    let done_a = item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: a.id.clone(),
            resolution: "a done".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(done_a.parent_open_children, Some(1));
    let done_b = item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: b.id.clone(),
            resolution: "b done".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(done_b.parent_open_children, Some(0));
    assert_eq!(show(&env, &c, &parent.id).item.state, TaskState::Open);
    // An item without a parent carries no count.
    let lone = env.create(&c, "lone");
    let done_lone = item_of(env.run(
        &c,
        TaskAction::Done(TaskDoneRequest {
            id: lone.id.clone(),
            resolution: "done".into(),
            ..Default::default()
        }),
    ));
    assert_eq!(done_lone.parent_open_children, None);
}

#[test]
fn v3_create_claimed_and_if_version_fences_every_write() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");
    let claimed = item_of(env.run(
        &c,
        TaskAction::Create(TaskCreateRequest {
            title: "Mine now".into(),
            claim: true,
            ..Default::default()
        }),
    ));
    assert_eq!(claimed.state, TaskState::Active);
    assert_eq!(claimed.owner, "lead@hub");
    assert!(!claimed.claimed_at.is_zero());
    let err = env
        .run(
            &c,
            TaskAction::Create(TaskCreateRequest {
                title: "conflicting".into(),
                claim: true,
                owner: "other@hub".into(),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("--claim claims the task for you"),
        "{err:#}"
    );

    let v = claimed.version;
    let stale = v - 1;
    let want = format!(
        "t1 is at version {v}, not {stale} (--if-version {stale}): it changed since you read it (now active, owner lead@hub). Run agent task show t1 and retry with --if-version {v}."
    );
    let actions = [
        TaskAction::Update(Box::new(TaskUpdateRequest {
            title: Some("renamed".into()),
            expected_version: Some(stale),
            ..update(&claimed.id)
        })),
        TaskAction::Block(TaskBlockRequest {
            id: claimed.id.clone(),
            reason: "x".into(),
            expected_version: Some(stale),
            ..Default::default()
        }),
        TaskAction::Done(TaskDoneRequest {
            id: claimed.id.clone(),
            resolution: "x".into(),
            expected_version: Some(stale),
            ..Default::default()
        }),
    ];
    for action in actions {
        let err = env.run(&c, action).unwrap_err();
        assert_eq!(err.to_string(), want);
    }
    assert_eq!(
        show(&env, &c, &claimed.id).item.version,
        v,
        "no write on a conflict"
    );

    let renamed = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            title: Some("renamed".into()),
            expected_version: Some(v),
            ..update(&claimed.id)
        })),
    ));
    assert_eq!(renamed.version, v + 1);
    assert_eq!(renamed.title, "renamed");

    // Claim fences too (on an open item).
    let open = env.create(&c, "open one");
    let err = env
        .run(
            &c,
            TaskAction::Claim(TaskClaimRequest {
                id: open.id.clone(),
                expected_version: Some(open.version + 3),
                ..Default::default()
            }),
        )
        .unwrap_err();
    assert!(
        err.to_string().starts_with(&format!(
            "t2 is at version {}, not {}",
            open.version,
            open.version + 3
        )),
        "{err:#}"
    );
}

/// Attaches a head ref (`sha(ch)` on `rmuxai`, with a source URL) to `id`.
fn attach_head(env: &TaskTestEnv, c: &TaskCaller, id: &str, ch: char) {
    item_of(env.run(
        c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            source: Some("rmuxai".into()),
            source_ref: Some(TaskRefInput {
                source: "rmuxai".into(),
                line: "feat".into(),
                revision: sha(ch),
                subject: "the subject".into(),
                published: true,
                source_url: "github.com/example/rmuxai".into(),
            }),
            ..update(id)
        })),
    ));
}

fn landing(kind: &str, rev: &str) -> TaskLandCheck {
    TaskLandCheck {
        published_line: "origin/main".into(),
        published_tip: sha('f'),
        source_url: "github.com/example/rmuxai".into(),
        match_kind: kind.into(),
        landed_revision: rev.into(),
        ..Default::default()
    }
}

#[test]
fn v3_landing_moves_to_done_with_landed_rev_resolution_precedence_and_check_badge() {
    let env = TaskTestEnv::new("hub");
    let c = lead("hub");

    // A landing without a passing check still lands, and says check: none.
    let t = env.create(&c, "Unchecked");
    attach_head(&env, &c, &t.id, 'a');
    let landed = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Done),
            land_check: Some(landing("contained", &sha('a'))),
            resolution: Some("commit subject".into()),
            ..update(&t.id)
        })),
    ));
    assert_eq!(landed.state, TaskState::Done);
    assert_eq!(landed.landed_rev, sha('a'));
    assert_eq!(landed.outcome, Some(agent_bus::TaskOutcome::Commit));
    assert_eq!(landed.resolution, "commit subject");
    let d = show(&env, &c, &t.id);
    assert!(d.refs.iter().all(|r| r.published));
    let note = d.notes.last().unwrap();
    assert_eq!(note.meta.get("check"), Some(&serde_json::json!("none")));
    assert_eq!(
        note.meta.get("match_kind"),
        Some(&serde_json::json!("contained"))
    );

    // A resolution recorded before the landing wins over land-check's.
    let t2 = env.create(&c, "Checked");
    attach_head(&env, &c, &t2.id, 'b');
    env.store
        .mutate_task_item(&t2.id, None, |ctx| {
            ctx.item.check_rev = sha('b');
            Ok(())
        })
        .unwrap();
    item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            resolution: Some("the author's own words".into()),
            ..update(&t2.id)
        })),
    ));
    let landed2 = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Done),
            land_check: Some(landing("contained", &sha('b'))),
            resolution: Some("commit body".into()),
            ..update(&t2.id)
        })),
    ));
    assert_eq!(landed2.resolution, "the author's own words");
    let note2 = show(&env, &c, &t2.id).notes.pop().unwrap();
    assert_eq!(note2.meta.get("check"), Some(&serde_json::json!("passed")));

    // "contained" lands the head revision itself.
    let t3 = env.create(&c, "Mismatch");
    attach_head(&env, &c, &t3.id, 'c');
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Done),
                land_check: Some(landing("contained", &sha('d'))),
                resolution: Some("x".into()),
                ..update(&t3.id)
            })),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("lands the head revision itself"),
        "{err:#}"
    );
    // A source URL that is not the head ref's is refused.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Done),
                land_check: Some(TaskLandCheck {
                    source_url: "github.com/example/other".into(),
                    ..landing("contained", &sha('c'))
                }),
                resolution: Some("x".into()),
                ..update(&t3.id)
            })),
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("does not match head revision source URL"),
        "{err:#}"
    );

    // A trailer lands a task that has no head revision.
    let t4 = env.create(&c, "Named in a trailer");
    let landed4 = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Done),
            land_check: Some(landing("trailer", &sha('e'))),
            resolution: Some("subject of the commit".into()),
            ..update(&t4.id)
        })),
    ));
    assert_eq!(landed4.landed_rev, sha('e'));
    // ...but a head-revision match on it is refused.
    let t5 = env.create(&c, "No head");
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Done),
                land_check: Some(landing("patch_id", &sha('e'))),
                resolution: Some("x".into()),
                ..update(&t5.id)
            })),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("requires a head revision"),
        "{err:#}"
    );

    // A landing needs state done, a verified host, and a non-closed item.
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                land_check: Some(landing("trailer", &sha('e'))),
                ..update(&t5.id)
            })),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("pass it with state done"),
        "{err:#}"
    );
    let err = env
        .run(
            &TaskCaller::unverified("lead", None),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Done),
                land_check: Some(landing("trailer", &sha('e'))),
                resolution: Some("x".into()),
                ..update(&t5.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("verified caller host"), "{err:#}");
    let err = env
        .run(
            &c,
            TaskAction::Update(Box::new(TaskUpdateRequest {
                state: Some(TaskState::Done),
                land_check: Some(landing("trailer", &sha('e'))),
                resolution: Some("again".into()),
                ..update(&t4.id)
            })),
        )
        .unwrap_err();
    assert!(err.to_string().contains("already done"), "{err:#}");

    // Reopening a landed task clears its landing and installs.
    let reopened = item_of(env.run(
        &c,
        TaskAction::Update(Box::new(TaskUpdateRequest {
            state: Some(TaskState::Open),
            note: "the landing was wrong".into(),
            ..update(&t.id)
        })),
    ));
    assert!(reopened.landed_rev.is_empty());
    let last = show(&env, &c, &t.id).notes.pop().unwrap();
    assert_eq!(
        last.meta.get("cleared_landed_rev"),
        Some(&serde_json::json!(sha('a')))
    );
}
