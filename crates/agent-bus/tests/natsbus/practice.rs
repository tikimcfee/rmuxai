//! Bus contract and linked hub <-> leaf tests for `OP_PRACTICE` and `serves/practice`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::{
    ALL_OPS, CHANGED_PRACTICE, Context, DEFAULT_RPC_TIMEOUT, Handler, OP_PRACTICE, PracticeAction,
    PracticeBundle, PracticeMeta, PracticeReply, PracticeRequest, RpcClient, practice_store_hosts,
    serve_rpc, subject_serves,
};

use crate::common::{linked_pair, settle_link};

struct PracticeStub {
    bundle: Option<PracticeBundle>,
}

impl Handler for PracticeStub {
    fn list(
        &self,
        _: &Context,
        _: agent_bus::ListRequest,
    ) -> anyhow::Result<agent_bus::ListResponse> {
        anyhow::bail!("unused")
    }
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
    ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
        anyhow::bail!("unused")
    }
    fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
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
    fn friction(
        &self,
        _: &Context,
        _: agent_bus::FrictionRequest,
    ) -> anyhow::Result<agent_bus::FrictionResponse> {
        anyhow::bail!("unused")
    }
    fn logs(
        &self,
        _: &Context,
        _: agent_bus::LogsRequest,
    ) -> anyhow::Result<agent_bus::LogsResponse> {
        anyhow::bail!("unused")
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
        }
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
