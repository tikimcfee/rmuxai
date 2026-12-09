//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! Tests involving [`zenoh_protocol::network::interest`].

use zenoh_protocol::{
    core::{Bound, Region, WhatAmI},
    network::{
        declare::{queryable::ext::QueryableInfoType, DeclareToken, TokenId},
        interest::{InterestMode, InterestOptions},
    },
};

use super::{try_init_tracing_subscriber, Connection, FaceDef, Harness, HarnessBuilder};

/// Test that current tokens are re-propagated even if they've already been propagated in future
/// mode.
///
/// ```d2
/// shape: sequence_diagram
///
/// C1 -> R: Interest id=1 mode=F
///
/// C2 -> R.1: DeclareToken iid=None
/// R.1 -> C1: DeclareToken iid=None
///
/// C1 -> R.2: Interest id=2 mode=C
/// R.2 -> C1: DeclareToken iid=2
/// R.2 -> C1: DeclareFinal iid=2
/// ```
#[test]
fn test_current_token_repropagation() {
    try_init_tracing_subscriber();

    let r = Harness::new_router();
    let c1 = Harness::new_client();
    let c2 = Harness::new_client();

    let s1 = c1.new_session();
    let s2 = c1.new_session();

    let r_face = FaceDef::default()
        .region(Region::North)
        .remote_bound(Bound::South)
        .mode(WhatAmI::Router);

    let c_face = FaceDef::default()
        .mode(WhatAmI::Client)
        .region(Region::default_south(WhatAmI::Client));

    let mut c1_r = Connection {
        a: &c1,
        a2b: r_face,
        b: &r,
        b2a: c_face,
    }
    .establish();
    c1_r.bi_fwd();

    let mut c2_r = Connection {
        a: &c2,
        a2b: r_face,
        b: &r,
        b2a: c_face,
    }
    .establish();
    c2_r.bi_fwd();

    s1.interest(1, InterestMode::Future, InterestOptions::TOKENS, "test");
    c1_r.bi_fwd();

    s2.declare_token(None, 1, "test");
    c2_r.bi_fwd();
    c1_r.bi_fwd();

    assert_eq!(
        s1.recorder().tokens().as_slice(),
        &[DeclareToken {
            id: 1,
            wire_expr: "test".into(),
        }]
    );

    s1.interest(1, InterestMode::Current, InterestOptions::TOKENS, "test");
    c1_r.bi_fwd();

    assert_eq!(
        s1.recorder().tokens().as_slice(),
        &[
            DeclareToken {
                id: 1,
                wire_expr: "test".into(),
            },
            DeclareToken {
                id: TokenId::default(),
                wire_expr: "test".into(),
            }
        ]
    );
}

/// Test peer-to-peer interest routing in the presence of unfinalized initial interests.
///
/// This checks for a regression discovered in RMW Zenoh which uses peer mode and sends a
/// [liveliness GET] right after opening a session.
///
/// This issue occurred because we did not check that the source of a current token's interest is
/// south-bound before propagating it to peers with unfinalized initial interests.
///
/// [liveliness GET]:
///     https://github.com/ros2/rmw_zenoh/blob/944a8715f5af6f58e74e318d31510409f69a5e6e/rmw_zenoh_cpp/src/detail/rmw_context_impl_s.cpp#L250-L254
#[test]
fn test_p2p_interest_routing_with_unfinalized_initial_interests() {
    try_init_tracing_subscriber();

    let p = HarnessBuilder::new()
        .mode(WhatAmI::Peer)
        .subregions([])
        .build();

    let p0 = p.new_face(FaceDef::default().mode(WhatAmI::Peer));
    let p1 = p.new_face(FaceDef::default().mode(WhatAmI::Peer));

    assert_eq!(p0.recorder().declare_finals().len(), 1);
    assert_eq!(p1.recorder().declare_finals().len(), 1);

    p0.interest_wildcard(42, InterestMode::Current, InterestOptions::TOKENS);

    assert_eq!(p0.recorder().tokens().len(), 0);

    assert_eq!(p0.recorder().declare_finals().len(), 2);
    assert_eq!(p1.recorder().declare_finals().len(), 1);

    assert!(p0.recorder().interests().is_empty());
    assert!(p1.recorder().interests().is_empty());
}

/// Same as [`test_p2p_interest_routing_with_unfinalized_initial_interests`] but finalizes initial
/// interests before sending the current tokens interest.
#[test]
fn test_p2p_interest_routing_with_finalized_initial_interests() {
    let p = HarnessBuilder::new()
        .mode(WhatAmI::Peer)
        .subregions([])
        .build();

    let p0 = p.new_face(FaceDef::default().mode(WhatAmI::Peer));
    let p1 = p.new_face(FaceDef::default().mode(WhatAmI::Peer));

    p0.declare_final(0);
    p1.declare_final(0);

    assert_eq!(p0.recorder().declare_finals().len(), 1);
    assert_eq!(p1.recorder().declare_finals().len(), 1);

    p0.interest_wildcard(42, InterestMode::Current, InterestOptions::TOKENS);

    assert_eq!(p0.recorder().tokens().len(), 0);

    assert_eq!(p0.recorder().declare_finals().len(), 2);
    assert_eq!(p1.recorder().declare_finals().len(), 1);

    assert!(p0.recorder().interests().is_empty());
    assert!(p1.recorder().interests().is_empty());
}

/// Concurrent current-future interest in a two-region hierarchy.
#[test_case::test_matrix(
    [WhatAmI::Client, WhatAmI::Peer],
    [WhatAmI::Client, WhatAmI::Peer]
)]
fn test_concurrent_current_future_interests(north: WhatAmI, south: WhatAmI) {
    try_init_tracing_subscriber();

    let r = Region::default_south(south);
    let g = HarnessBuilder::new().mode(north).subregions([r]).build();
    let n = g.new_face(FaceDef::default().remote_bound(Bound::South));
    let s0 = g.new_face(FaceDef::default().mode(south).region(r));
    let s1 = g.new_face(FaceDef::default().mode(south).region(r));

    assert_eq!(n.recorder().interests().len(), 0);

    s0.interest_wildcard(
        42,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS,
    );

    s1.interest_wildcard(
        42,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS,
    );

    assert_eq!(n.recorder().interests().len(), 2);

    n.declare_subscriber(Some(42), 1999, "k");

    assert_eq!(s0.recorder().subscribers().len(), 1);
    assert_eq!(s1.recorder().subscribers().len(), 1);
}

/// Re-propagated current-future interest in a two-region hierarchy.
#[test_case::test_matrix(
    [WhatAmI::Client, WhatAmI::Peer],
    [WhatAmI::Client, WhatAmI::Peer]
)]
/// Test that current-future interests are propagated upstresam on open and that downstream
/// declarations with interest id are accepted by the middle gateway even though there is no
/// breadcrumb.
fn test_current_future_interest_propagation_on_open(north: WhatAmI, south: WhatAmI) {
    try_init_tracing_subscriber();

    let r = Region::default_south(south);
    let g = HarnessBuilder::new().mode(north).subregions([r]).build();
    let s = g.new_face(FaceDef::default().mode(south).region(r));

    s.interest_wildcard(42, InterestMode::CurrentFuture, InterestOptions::QUERYABLES);

    let n = g.new_face(FaceDef::default().remote_bound(Bound::South));

    assert_eq!(n.recorder().interests().len(), 1);
    assert_eq!(s.recorder().queryables().len(), 0);

    n.declare_queryable(Some(42), 1999, "k", QueryableInfoType::DEFAULT);

    assert_eq!(s.recorder().queryables().len(), 1);
}

/// Test that gateways send back declare final if there is no upstream.
#[test_case::test_matrix([WhatAmI::Client, WhatAmI::Peer, WhatAmI::Router])]
fn test_current_interest_finalization(mode: WhatAmI) {
    let g = HarnessBuilder::new()
        .mode(mode)
        .subregions([Region::Local])
        .build();

    let s = g.new_session();

    s.interest_wildcard(2, InterestMode::CurrentFuture, InterestOptions::ALL);

    assert_eq!(s.recorder().declare_finals().len(), 1)
}

/// Test that for `InterestMode::Current` token queries, local current-token declares are
/// delivered to the requesting session BEFORE the upstream `Interest` is sent on the north-bound
/// transport — so an immediate upstream `DeclareToken` + `DeclareFinal` cannot close the query
/// before local declares arrive (nor deadlock on `ctrl_lock`).
#[test_case::test_matrix([WhatAmI::Client, WhatAmI::Peer])]
fn test_current_token_declares_precede_upstream_interest(mode: WhatAmI) {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    };

    use zenoh_protocol::network::{
        declare::{Declare, DeclareBody, DeclareFinal},
        ext::{self, NodeIdType},
        NetworkBody,
    };
    use zenoh_transport::unicast::test_helpers::mock_transport_unicast;

    use crate::net::{primitives::Primitives, routing::dispatcher::face::Face};

    try_init_tracing_subscriber();

    let g = HarnessBuilder::new()
        .mode(mode)
        .subregions([Region::Local])
        .build();
    let s1 = g.new_session();

    let north_face_cell: Arc<OnceLock<Arc<Face>>> = Arc::new(OnceLock::new());
    let north_face_cb = north_face_cell.clone();
    let s1_recorder = s1.recorder_arc();
    let saw_current_interest = Arc::new(AtomicBool::new(false));
    let saw_current_interest_cb = saw_current_interest.clone();

    let (mock_transport, _mock_inner) = mock_transport_unicast(
        zenoh_protocol::core::ZenohIdProto::default(),
        WhatAmI::Router,
        Arc::new(move |msg| {
            if let NetworkBody::Interest(i) = msg.body {
                if i.mode == InterestMode::Current {
                    saw_current_interest_cb.store(true, Ordering::SeqCst);
                    // Local current-token declare (id=0, interest_id=Some(2)) must ALREADY have
                    // been delivered to s1 before this upstream Interest was sent.
                    let cur_tokens = s1_recorder.with_messages(|msgs| {
                        msgs.iter()
                            .filter(|m| {
                                matches!(
                                    m,
                                    super::Message::Declare(Declare {
                                        interest_id: Some(2),
                                        body: DeclareBody::DeclareToken(d),
                                        ..
                                    }) if d.id == TokenId::default()
                                )
                            })
                            .count()
                    });
                    assert_eq!(
                        cur_tokens, 1,
                        "local Current DeclareToken must be delivered before upstream Interest is sent"
                    );

                    // Synchronously reply with DeclareToken + DeclareFinal on the north face:
                    // proves ctrl_lock is not held and verifies dedup + ordering.
                    let north = north_face_cb.get().expect("north face initialized");
                    north.send_declare(&mut Declare {
                        interest_id: Some(i.id),
                        ext_qos: ext::QoSType::DECLARE,
                        ext_tstamp: None,
                        ext_nodeid: NodeIdType::DEFAULT,
                        body: DeclareBody::DeclareToken(DeclareToken {
                            id: TokenId::default(),
                            wire_expr: "test/a".into(),
                        }),
                    });
                    north.send_declare(&mut Declare {
                        interest_id: Some(i.id),
                        ext_qos: ext::QoSType::DECLARE,
                        ext_tstamp: None,
                        ext_nodeid: NodeIdType::DEFAULT,
                        body: DeclareBody::DeclareFinal(DeclareFinal),
                    });
                }
            }
        }),
    );

    let demux = g
        .gateway
        .new_transport_unicast(mock_transport, Region::North, Bound::South)
        .unwrap();
    let north_face = Arc::new(demux.face.clone());
    north_face_cell.set(north_face.clone()).unwrap();

    // Register a Future liveliness subscriber and populate a cached north-bound token so it lives
    // in both `north.remote_tokens` and `s1`'s `local_tokens`.
    s1.interest(1, InterestMode::Future, InterestOptions::TOKENS, "test/*");
    north_face.send_declare(&mut Declare {
        interest_id: None,
        ext_qos: ext::QoSType::DECLARE,
        ext_tstamp: None,
        ext_nodeid: NodeIdType::DEFAULT,
        body: DeclareBody::DeclareToken(DeclareToken {
            id: 10,
            wire_expr: "test/a".into(),
        }),
    });
    assert_eq!(s1.recorder().tokens().len(), 1);

    // Issue Current token query (id=2).
    s1.interest(2, InterestMode::Current, InterestOptions::TOKENS, "test/*");

    assert!(
        saw_current_interest.load(Ordering::SeqCst),
        "upstream Current interest must be dispatched"
    );

    // Verify exact message order delivered to s1 for interest_id=2:
    // exactly one DeclareToken(id=0, "test/a") followed by DeclareFinal (no duplicate, no inversion).
    let query_events: Vec<&'static str> = s1.recorder().with_messages(|msgs| {
        msgs.iter()
            .filter_map(|m| match m {
                super::Message::Declare(Declare {
                    interest_id: Some(2),
                    body: DeclareBody::DeclareToken(d),
                    ..
                }) => {
                    assert_eq!(d.id, TokenId::default());
                    assert_eq!(d.wire_expr.as_str(), "test/a");
                    Some("token")
                }
                super::Message::Declare(Declare {
                    interest_id: Some(2),
                    body: DeclareBody::DeclareFinal(_),
                    ..
                }) => Some("final"),
                _ => None,
            })
            .collect()
    });
    assert_eq!(query_events, vec!["token", "final"]);
}

/// Test that a token arriving concurrently via a `Future` subscription while a `Current` token
/// query is in flight is NOT dropped by `propagate_current_token` (even though it is now in
/// `local_tokens`), while a token that was already emitted by `send_current_tokens` IS
/// deduplicated.
#[test]
fn test_current_token_not_dropped_when_future_token_arrives_inflight() {
    use zenoh_protocol::network::declare::{Declare, DeclareBody};

    try_init_tracing_subscriber();

    let r = Harness::new_router();
    let c1 = Harness::new_client();
    let c2 = Harness::new_client();

    let s1 = c1.new_session();
    let s2 = c2.new_session();

    let r_face = FaceDef::default()
        .region(Region::North)
        .remote_bound(Bound::South)
        .mode(WhatAmI::Router);
    let c_face = FaceDef::default()
        .mode(WhatAmI::Client)
        .region(Region::default_south(WhatAmI::Client));

    let mut c1_r = Connection {
        a: &c1,
        a2b: r_face,
        b: &r,
        b2a: c_face,
    }
    .establish();
    c1_r.bi_fwd();

    let mut c2_r = Connection {
        a: &c2,
        a2b: r_face,
        b: &r,
        b2a: c_face,
    }
    .establish();
    c2_r.bi_fwd();

    // s1 subscribes to Future tokens on "test/*"; s2 declares "test/a" beforehand.
    s1.interest(1, InterestMode::Future, InterestOptions::TOKENS, "test/*");
    c1_r.bi_fwd();

    s2.declare_token(None, 1, "test/a");
    c2_r.bi_fwd();
    c1_r.bi_fwd();
    assert_eq!(s1.recorder().tokens().len(), 1);

    // s1 sends Current query (id=2). Do NOT forward c1 -> r yet!
    s1.interest(2, InterestMode::Current, InterestOptions::TOKENS, "test/*");

    // While query 2 is still in flight on c1 -> r, s2 declares "test/b", and r pushes it
    // downstream to c1 via the Future subscription (inserting "test/b" into s1's local_tokens).
    s2.declare_token(None, 2, "test/b");
    c2_r.bi_fwd();
    // Forward ONLY r -> c1 so c1 learns "test/b" before r processes query 2.
    while c1_r.rev_fwd1().is_some() {}

    // Now forward c1 -> r (query 2) and r -> c1 (replies + DeclareFinal).
    c1_r.bi_fwd();

    let mut query2_tokens: Vec<String> = s1.recorder().with_messages(|msgs| {
        msgs.iter()
            .filter_map(|m| match m {
                super::Message::Declare(Declare {
                    interest_id: Some(2),
                    body: DeclareBody::DeclareToken(d),
                    ..
                }) => {
                    assert_eq!(d.id, TokenId::default());
                    Some(d.wire_expr.as_str().to_string())
                }
                _ => None,
            })
            .collect()
    });
    query2_tokens.sort();
    assert_eq!(
        query2_tokens,
        vec!["test/a".to_string(), "test/b".to_string()],
        "query 2 must receive test/a once (deduped) and test/b once (not dropped by local_tokens)"
    );

    let query2_finals = s1.recorder().with_messages(|msgs| {
        msgs.iter()
            .filter(|m| {
                matches!(
                    m,
                    super::Message::Declare(Declare {
                        interest_id: Some(2),
                        body: DeclareBody::DeclareFinal(_),
                        ..
                    })
                )
            })
            .count()
    });
    assert_eq!(query2_finals, 1);
}
