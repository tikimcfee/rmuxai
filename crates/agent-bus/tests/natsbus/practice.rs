//! Bus contract and linked hub <-> leaf tests for `OP_PRACTICE` and `serves/practice`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::{
    ALL_OPS, CHANGED_PRACTICE, Context, DEFAULT_RPC_TIMEOUT, DoctorCheck, DoctorReport,
    DoctorRequest, DoctorStatus, Handler, OP_DOCTOR, OP_FLEET, OP_PRACTICE, PracticeAction,
    PracticeApplyChange, PracticeApplyRequest, PracticeApplyResponse, PracticeBundle, PracticeMeta,
    PracticeReply, PracticeRequest, PracticeStatus, RemoteError, RpcClient, is_unanswered,
    practice_store_hosts, serve_rpc, subject_serves,
};
use serde::Deserialize;

use crate::common::{linked_pair, request, settle_link};

struct PracticeStub {
    bundle: Option<PracticeBundle>,
    status: Option<PracticeStatus>,
}

impl Handler for PracticeStub {
    fn status(
        &self,
        _: &Context,
        _: agent_bus::StatusRequest,
    ) -> anyhow::Result<agent_bus::StatusResponse> {
        anyhow::bail!("unused")
    }
    fn capture(
        &self,
        _: &Context,
        _: agent_bus::CaptureRequest,
    ) -> anyhow::Result<agent_bus::CaptureResponse> {
        anyhow::bail!("unused")
    }
    fn send(
        &self,
        _: &Context,
        _: agent_bus::SendRequest,
    ) -> anyhow::Result<agent_bus::SendResponse> {
        anyhow::bail!("unused")
    }
    fn respond(
        &self,
        _: &Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::RespondResponse> {
        anyhow::bail!("unused")
    }
    fn deliver(
        &self,
        _: &Context,
        _: agent_bus::RespondRequest,
    ) -> anyhow::Result<agent_bus::DeliverResponse> {
        anyhow::bail!("unused")
    }
    fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
        anyhow::bail!("unused")
    }
    fn spawn(
        &self,
        _: &Context,
        _: agent_bus::SpawnRequest,
    ) -> anyhow::Result<agent_bus::SpawnResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
    }
    fn fleet(
        &self,
        _: &Context,
        _: agent_bus::FleetRequest,
    ) -> anyhow::Result<agent_bus::FleetHost> {
        Ok(agent_bus::FleetHost::default())
    }
    fn resume(
        &self,
        _: &Context,
        _: agent_bus::ResumeRequest,
    ) -> anyhow::Result<agent_bus::ResumeResponse> {
        anyhow::bail!("unused")
    }
    fn practice(&self, _ctx: &Context, req: PracticeRequest) -> anyhow::Result<PracticeReply> {
        match req.action {
            PracticeAction::Meta => Ok(PracticeReply::Meta(
                self.bundle.as_ref().map(|b| b.meta.clone()),
            )),
            PracticeAction::Bundle { expected_ver } => {
                let Some(b) = self.bundle.clone() else {
                    anyhow::bail!("no snapshot published");
                };
                if expected_ver > 0 && b.meta.practice_ver < expected_ver {
                    anyhow::bail!("version too old");
                }
                Ok(PracticeReply::Bundle(b))
            }
            PracticeAction::Status => match &self.status {
                Some(st) => Ok(PracticeReply::Status(st.clone())),
                None => anyhow::bail!("no status here"),
            },
            PracticeAction::Apply(apply_req) => Ok(PracticeReply::Apply(PracticeApplyResponse {
                host: "self-reported".into(),
                store_id: "test-store".into(),
                practice_ver: 5,
                content_sha256: "abcdef012345".into(),
                dry_run: apply_req.dry_run,
                harnesses: vec!["claude".into()],
                changes: vec![PracticeApplyChange::Write {
                    path: "/srv/sandbox/.claude/CLAUDE.md".into(),
                    harness: "claude".into(),
                    bytes: 128,
                    backup: None,
                }],
                conflicts: Vec::new(),
                error: String::new(),
            })),
        }
    }
    fn doctor(&self, _ctx: &Context, req: DoctorRequest) -> anyhow::Result<DoctorReport> {
        Ok(DoctorReport::from_checks(
            "self-reported",
            "linux",
            vec![
                DoctorCheck {
                    id: "config".into(),
                    status: DoctorStatus::Ok,
                    summary: "valid".into(),
                    detail: None,
                    fix_hint: None,
                },
                DoctorCheck {
                    id: "termd".into(),
                    status: DoctorStatus::Warn,
                    summary: "1 drift".into(),
                    detail: Some("brain stale\x1b[31m".into()),
                    fix_hint: None,
                },
            ],
            req.strict,
        ))
    }
}

#[test]
fn practice_wire_contract_round_trips() {
    let req_meta = PracticeRequest::meta();
    let j = serde_json::to_string(&req_meta).unwrap();
    assert_eq!(
        serde_json::from_str::<PracticeRequest>(&j).unwrap(),
        req_meta
    );

    let req_bundle = PracticeRequest::bundle(3);
    let j = serde_json::to_string(&req_bundle).unwrap();
    assert_eq!(
        serde_json::from_str::<PracticeRequest>(&j).unwrap(),
        req_bundle
    );

    let mut files = BTreeMap::new();
    files.insert(
        "practice.toml".into(),
        "c2NoZW1hX3ZlcnNpb24gPSAxCg==".into(),
    );
    let reply = PracticeReply::Bundle(PracticeBundle {
        meta: PracticeMeta {
            schema_version: 1,
            store_id: "sample-store".into(),
            practice_ver: 3,
            content_sha256: "abcdef012345".into(),
            git_rev: "1234567".into(),
            published_at: "2026-12-08T00:00:00Z".into(),
            file_count: 1,
            total_bytes: 19,
        },
        files,
    });
    let j = serde_json::to_string(&reply).unwrap();
    assert_eq!(serde_json::from_str::<PracticeReply>(&j).unwrap(), reply);
    assert_eq!(CHANGED_PRACTICE, "practice");
}

#[test]
fn leaf_discovers_serves_practice_and_fetches_bundle_over_bus() {
    let Some(pair) = linked_pair(None, None) else {
        eprintln!("skipping: no agent-busd binary");
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);

    let mut files = BTreeMap::new();
    files.insert(
        "practice.toml".into(),
        "c2NoZW1hX3ZlcnNpb24gPSAxCg==".into(),
    );
    let sample = PracticeBundle {
        meta: PracticeMeta {
            schema_version: 1,
            store_id: "test-store".into(),
            practice_ver: 2,
            content_sha256: "deadbeef".into(),
            git_rev: "abc1234".into(),
            published_at: "2026-12-08T00:00:00Z".into(),
            file_count: 1,
            total_bytes: 19,
        },
        files,
    };

    let hub_handler = Arc::new(PracticeStub {
        bundle: Some(sample.clone()),
        status: None,
    });
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();

    // Watch serves/practice from leaf before hub declares it (zero sleeps).
    let mut serves_sub = pair
        .leaf_conn
        .follow_alive(&subject_serves("*", OP_PRACTICE))
        .unwrap();
    let mut token = pair
        .hub_conn
        .declare_alive(&subject_serves("hub", OP_PRACTICE))
        .unwrap();
    pair.hub_conn.flush().unwrap();

    let (ctx, _cancel) = Context::with_timeout(&Context::background(), Duration::from_secs(5));
    loop {
        let msg = serves_sub
            .next_msg_ctx(&ctx)
            .expect("serves/practice put did not cross link");
        if !msg.is_delete() && msg.subject == subject_serves("hub", OP_PRACTICE) {
            break;
        }
    }

    let hosts = practice_store_hosts(&pair.leaf_conn).unwrap();
    assert_eq!(hosts, vec!["hub".to_string()]);

    let rpc = RpcClient::new(pair.leaf_conn.clone(), DEFAULT_RPC_TIMEOUT);
    let (from, reply) = rpc
        .call_practice(&ctx, None, &PracticeRequest::meta())
        .unwrap();
    assert_eq!(from, "hub");
    assert_eq!(reply, PracticeReply::Meta(Some(sample.meta.clone())));

    let got_bundle = rpc.practice_bundle(&ctx, "hub", 2).unwrap();
    assert_eq!(got_bundle, sample);

    // Dropping hub's token removes serves/practice across the link immediately.
    token.undeclare().unwrap();
    pair.hub_conn.flush().unwrap();
    loop {
        let msg = serves_sub
            .next_msg_ctx(&ctx)
            .expect("serves/practice delete did not cross link");
        if msg.is_delete() && msg.subject == subject_serves("hub", OP_PRACTICE) {
            break;
        }
    }
    assert!(practice_store_hosts(&pair.leaf_conn).unwrap().is_empty());
}

fn sample_status() -> PracticeStatus {
    PracticeStatus {
        host: "calls-itself-something-else".into(),
        store_id: "test-store".into(),
        active_ver: 5,
        applied_ver: 4,
        drift: true,
        harnesses: BTreeMap::from([("claude".to_string(), 4)]),
        ..Default::default()
    }
}

#[test]
fn practice_status_wire_round_trips_and_an_older_peer_refuses_to_decode_it() {
    let req = PracticeRequest::status();
    let j = serde_json::to_string(&req).unwrap();
    assert_eq!(j, r#"{"action":"status"}"#);
    assert_eq!(serde_json::from_str::<PracticeRequest>(&j).unwrap(), req);
    let reply = PracticeReply::Status(sample_status());
    let rj = serde_json::to_string(&reply).unwrap();
    assert_eq!(serde_json::from_str::<PracticeReply>(&rj).unwrap(), reply);

    // The action enum as agents before `status` have it: decoding the new
    // request fails (that error is what an older peer answers with), rather
    // than being read as some other action.
    #[allow(dead_code)]
    #[derive(Deserialize)]
    #[serde(tag = "action", rename_all = "snake_case")]
    enum OldPracticeAction {
        Meta,
        Bundle {
            #[serde(default)]
            expected_ver: u64,
        },
    }
    let err = serde_json::from_str::<OldPracticeAction>(&j)
        .err()
        .expect("an older peer can't decode the status action");
    assert!(err.to_string().contains("unknown variant"), "{err}");
}

#[test]
fn leaf_reads_hub_practice_status_over_the_bus() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);
    let hub_handler = Arc::new(PracticeStub {
        bundle: None,
        status: Some(sample_status()),
    });
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    request(&pair.leaf_conn, "hub", OP_FLEET).unwrap();

    let rpc = RpcClient::new(pair.leaf_conn.clone(), DEFAULT_RPC_TIMEOUT);
    let st = rpc
        .practice_status(&Context::background(), "hub")
        .expect("hub answers practice status");
    let mut want = sample_status();
    want.host = "hub".into(); // the host asked, whatever it calls itself
    assert_eq!(st, want);
}

#[test]
fn practice_status_from_a_host_whose_remote_ops_leave_out_practice_is_unanswered() {
    let allowed = Some(vec![OP_FLEET.to_string()]);
    let Some(pair) = linked_pair(allowed, None) else {
        return;
    };
    let hub_handler = Arc::new(PracticeStub {
        bundle: None,
        status: Some(sample_status()),
    });
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    // An allowed op crosses the link first, so the refusal below is the
    // hub's --remote-ops and not a link still coming up.
    request(&pair.leaf_conn, "hub", OP_FLEET).unwrap();

    let rpc = RpcClient::new(pair.leaf_conn.clone(), Duration::from_millis(150));
    let err = rpc
        .practice_status(&Context::background(), "hub")
        .expect_err("hub's --remote-ops refuses practice");
    assert!(is_unanswered(&err), "want unanswered, got {err:?}");
}

#[test]
fn a_far_side_error_comes_back_as_a_remote_error() {
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);
    let hub_handler = Arc::new(PracticeStub {
        bundle: None,
        status: None,
    });
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    request(&pair.leaf_conn, "hub", OP_FLEET).unwrap();

    let rpc = RpcClient::new(pair.leaf_conn.clone(), DEFAULT_RPC_TIMEOUT);
    let err = rpc
        .practice_status(&Context::background(), "hub")
        .expect_err("the hub's handler fails");
    assert!(
        err.chain()
            .any(|e| e.downcast_ref::<RemoteError>().is_some()),
        "want RemoteError, got {err:?}"
    );
    assert!(!is_unanswered(&err));
}

#[test]
fn doctor_and_practice_apply_cross_linked_bus_and_sanitize() {
    assert!(ALL_OPS.contains(&OP_DOCTOR));
    let Some(pair) = linked_pair(None, None) else {
        return;
    };
    settle_link(&pair.hub_conn, &pair.leaf_conn);
    let hub_handler = Arc::new(PracticeStub {
        bundle: None,
        status: Some(sample_status()),
    });
    let _hub_rpc = serve_rpc(&pair.hub_conn, "hub", hub_handler, ALL_OPS).unwrap();
    request(&pair.leaf_conn, "hub", OP_FLEET).unwrap();

    let rpc = RpcClient::new(pair.leaf_conn.clone(), DEFAULT_RPC_TIMEOUT);
    let doc = rpc
        .doctor(
            &Context::background(),
            "hub",
            &DoctorRequest { strict: true },
        )
        .expect("hub answers doctor");
    assert_eq!(doc.host, "hub");
    assert!(!doc.ok, "strict=true with 1 warn must yield ok=false");
    assert_eq!(doc.warnings, 1);
    // Remote terminal control bytes (\x1b) in detail are stripped by RpcClient::doctor.
    assert_eq!(doc.checks[1].detail.as_deref(), Some("brain stale[31m"));

    let applied = rpc
        .practice_apply(
            &Context::background(),
            "hub",
            &PracticeApplyRequest {
                dry_run: true,
                force: false,
            },
        )
        .expect("hub answers practice apply");
    assert_eq!(applied.host, "hub");
    assert!(applied.dry_run);
    assert_eq!(applied.practice_ver, 5);
    assert_eq!(applied.mutation_count(), 1);
}
