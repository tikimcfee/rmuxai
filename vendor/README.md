# Vendored crates

## zenoh-link-tls 1.10.2, patched

`zenoh-link-tls/` is zenoh-link-tls 1.10.2 exactly as published on crates.io (upstream
eclipse-zenoh/zenoh, tag 1.10.2, commit cc839802639e3b7ebea50990f7a819fe8990b0fe,
`io/zenoh-links/zenoh-link-tls`), with three patches on top. The root `Cargo.toml` puts it in
place with `[patch.crates-io]`, and pins `zenoh` with `=1.10.2`: a [patch] for any other version
would be silently unused.

### 1. No public CA is ever trusted (`zenoh-link-tls-no-public-ca.patch`, ours)

**Why.** The bus trusts only certificates we bless: each host's own self-signed certificate,
from the trusted-peers folder. Upstream's dialing side (`TlsClientConfig::new`) starts from the
public WebPKI roots and adds the configured `root_ca_certificate` to them. So a hub presenting
any publicly signed certificate (for the right name, or for any name with name checks off)
would be accepted. The patch makes the dialing side use only the configured roots, and makes
dialing with none configured an error. The listening side already verified client certificates
against the configured roots alone; it is unchanged.

Upstream tracking: issues eclipse-zenoh/zenoh#2711 and #2764, and PR #2766 (`feat: make loading
the WebPKI root trust store optional.`, merged on upstream `main` at commit
`c244dd2ced40d7d9db41180783ea0ab9605e9097`, unreleased after 1.10.2), which adds `use_public_pki`
(default on). When a release carries `c244dd2ced`, set `use_public_pki: false`, drop this patch,
and keep the tests below.

**What guards it.** `crates/agent-bus/tests/natsbus/public_ca.rs`, run by `make test`:
- A real publicly signed chain (example.com, captured 2026-11-28 into
  `crates/agent-bus/testdata/public-ca/`) is checked at a fixed time against the exact store
  the link builds (`client_root_store`). It must be refused as UnknownIssuer and, as a control,
  accepted by the WebPKI roots.
- A live hub presents that chain, and a leaf must refuse it.

The tests also fail to compile without the patch, because `client_root_store` is the patch's.
QUIC (`transport_quic`) carries the same upstream code in zenoh-link-commons and is not
enabled. A test checks that a `quic/` endpoint is refused.

### 2. A read and a write never enter one rustls connection at once (`zenoh-link-tls-pr2910.patch`, upstream)

**Why.** 1.10.2 keeps one `TlsStream` in an `UnsafeCell`, behind separate read and write
mutexes, so the link's read task and write task run inside the same rustls connection
together. rustls doesn't support that (rustls/rustls#288). Under traffic both ways, the link
fails ("TX task failed: handshake not complete") and is opened again, losing what was in
flight. Elsewhere upstream saw the same race crash outright (#2557). Upstream fixed it in
PR #2910 (`fix(tls): stop a read and a write from entering the same rustls connection`, merged on
upstream `main` at commit `169d9182cb4d2b947741226370ab9b9ac5cc60d9`, unreleased after 1.10.2):
it splits the stream with `tokio::io::split`. The patch is that PR's change to `src/unicast.rs`,
plus its test file `src/concurrent_io_tests.rs` (compiled only for this crate's own tests). Drop
this patch when a release carries `169d9182cb` (#2910).

**What guards it.** `zpolicy.rs`'s `test_events_cross_a_busy_link_without_loss`: without the
patch it fails nearly every run (an event lost, or interest never crossing); with it, it passes.

### 3. Fast link abort and wakeable connect-retry backoff (`zenoh-link-tls-probe-redial.patch`, ours)

**Why.** Zenoh 1.10.2 exposes no API (stable, unstable, or internal) to close an individual
transport/link when its local address or route goes away, or to wake `Runtime::peers_connector_retry`
out of its backoff sleep (`250 ms -> 2000 ms`) on OS wake or network change. Keeping a tiny
live-link table (`abort_links_matching`, which snapshots the table before running the predicate
and shuts down matching sockets via `shutdown(SHUT_RDWR)` under a per-link mutex cleared in
`LinkUnicastTls::drop` before `TcpStream` closes) and an opt-in per-endpoint wakeable backoff
(`DialController`, enabled only by `agent-busd` while leaving all other callers untouched) in
`src/probe.rs` lets `agent-busd` recover in under 1 s without vendoring the entire `zenoh` crate.
Backoff resets strictly on events (`mark_link_established` from Zenoh's `link_events_listener`
once the Zenoh transport handshake succeeds, or a targeted `wake_endpoints` bump when a peer is
mid-backoff or its link was closed), never on link age. Because `peers_connector_retry` awaits
`open_transport_unicast` sequentially, a peer configured with several endpoints dials them
serially behind the backoff.

**What guards it.** `crates/agent-busd/src/probe.rs` (`refusing_peer_loop_bounds_attempts_and_wakes_immediately`,
`delayed_rejecting_hub_follows_full_backoff_schedule`,
`netlink_churn_does_not_cancel_inflight_dial_or_reset_healthy_peer`,
`shutdown_never_busy_loops_if_reentered_before_runtime_cancels`) and
`crates/agent-busd/tests/probe.rs` (`peer_closed_while_asleep_wake_probe_relinks`,
`address_gone_network_probe_closes_and_redials`, `mid_backoff_probe_wakes_redial`).

**Upgrading Zenoh.** No upstream API to close an individual transport/link or wake
`Runtime::peers_connector_retry` is merged on `eclipse-zenoh/zenoh` `main` (checked
`io/zenoh-links/zenoh-link-tls` and `zenoh/src/net/runtime/mod.rs` as of 2026-12-08). Re-apply
`zenoh-link-tls-probe-redial.patch` after updating `zenoh-link-tls/` (the edits to `src/lib.rs`
and `src/unicast.rs` are small; the logic lives in `src/probe.rs`). Once an upstream Zenoh release
adds APIs to close a transport/link and trigger an immediate peer redial, switch `agent-busd` to
those APIs and drop this patch (and the `connect/retry` 1 ms override in
`crates/agent-busd/src/main.rs`).

### To update (`zenoh-link-tls`)

1. Copy the new crates.io source over `zenoh-link-tls/`.
2. Apply the patches still needed:
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-no-public-ca.patch`
   - `patch -p4 -d zenoh-link-tls < zenoh-link-tls-pr2910.patch` (this is upstream's own diff,
     so paths start `io/zenoh-links/zenoh-link-tls/`)
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-probe-redial.patch`
3. Update the version pins, and run `make test`.

## zenoh 1.10.2, patched

`zenoh/` is `zenoh` 1.10.2 exactly as published on crates.io (upstream
`eclipse-zenoh/zenoh`, tag `1.10.2`, commit `cc839802639e3b7ebea50990f7a819fe8990b0fe`,
`zenoh/`), with two patches on top. The root `Cargo.toml` puts it in place with
`[patch.crates-io]`, alongside `zenoh-link-tls`, and pins `zenoh` with `=1.10.2`.

**Push-scan note:** `vendor/zenoh/DEFAULT_CONFIG.json5` holds upstream example
RFC 1918 private-LAN addresses (`192.168/16`) and is byte-identical to the
published `zenoh` 1.10.2 file, so a `push-scan` hit there is expected and not a
leak.

### 1. Clear removed `NodeIndex`es from cached routing trees (`zenoh-trees-recycled-nodeindex.patch`, ours)

**Why.** In Zenoh 1.10.2 router link-state mode, existing declarations (liveliness tokens,
queryables, and subscribers) are pushed to a newly connected router face solely via
`Hat::do_compute_trees` -> `{pubsub,queries,token}_tree_change(tables, &new_children)`
(`src/net/routing/hat/router/mod.rs:201-209`). `TreesComputationWorker` sleeps
`TREES_COMPUTATION_DELAY_MS` (100 ms) between runs (`hat/router/mod.rs:81-84`). When a
leaf disconnects and reconnects before the next `compute_trees()` runs — for instance
during a simultaneous leaf reconnect storm with `probe("wake")` — `remove_link()` removes
the node from `petgraph::stable_graph::StableGraph` without clearing its `NodeIndex` from
`self.trees[*].children`, and `add_link()` immediately recycles that same `NodeIndex`.
`Network::compute_trees()` (`src/net/protocol/network.rs:1142-1153`) diffs
`!old_children[i].contains(idx)` by raw `NodeIndex`, so the reconnected leaf is omitted
from `new_children` and permanently loses the hub's liveliness tokens (`rmux/hub/alive`,
`rmux/hub/serves/stream`), queryables (`rmux/hub/rpc/**`, `rmux/hub/stream/open/*`), and
subscribers.

Upstream tracking: `eclipse-zenoh/zenoh#2874` (*"Linkstate routers do not send existing
declarations to a router that re-joins quickly under a new ZID (new children are told
apart by `NodeIndex`)"*). Note that although `#2874` was filed for a *new ZID* fast
restart, the exact same `NodeIndex` recycling bug also hits **same-ZID fast reconnects**
(where a leaf's router keeps its ZID and bounces its TLS link within 100 ms).

The patch adds one helper on `Network`, `remove_node_from_trees(idx)` (removes `idx` from
every `tree.children` in `self.trees` and clears `self.trees[idx].children`), called only
at the two sites where a node leaves `self.graph` (`remove_detached_nodes()` and the
non-linkstate `remove_link()` branch). Nodes that remain reachable via another path in a
multi-path mesh stay untouched in `self.trees` during the 100 ms window so in-flight
undeclare forwarding is preserved, while every freed `NodeIndex` is cleared before
`StableGraph` can recycle it. Neither `add_link()` nor the full-linkstate `remove_link()`
branch is modified, and no auxiliary `new_links` set is needed.

Drop this vendored crate and patch once a released `zenoh` version fixes `#2874` for
**both** new-ZID and same-ZID fast reconnects (keep the `agent-busd` guard test below to
verify the upgrade).

**What guards it.**
- Deterministic unit tests in `vendor/zenoh/src/net/protocol/network.rs` (run by
  `make test-vendor` and `make test`):
  - `test_fast_reconnect_same_zid_before_compute_trees_reports_new_child`
  - `test_fast_rejoin_new_zid_before_compute_trees_reports_new_child`
  - `test_single_leaf_bounce_reports_recycled_child_in_stable_leaf_tree`
  - `test_new_zid_rejoin_reports_stable_leaf_in_own_tree`
  - `test_two_leaves_cross_recycle_node_indices_before_compute_trees`
- Best-effort end-to-end guard tests in `crates/agent-busd/tests/reconnect_liveliness.rs`
  (reproduce the bug when the reconnect lands inside Zenoh's 100 ms recompute delay):
  - `hub_liveliness_tokens_survive_simultaneous_leaf_reconnect_storm` (same-ZID fast
    reconnect): 1 hub + 3 leaves with TCP RST proxies and `probe("wake")`, asserting every
    leaf's live liveliness subscription, fresh `alive_now`, and hub RPC queryable recover
    across simultaneous storms.
  - `hub_restart_new_zid_receives_leaf_tokens_and_queryables` (new-ZID hub restart, `#2874`
    original case): redirects a leaf from an old hub ZID to a new hub ZID, asserting the
    new hub receives the leaf's tokens (live sub + fresh `alive_now`) and can invoke a
    hub-to-leaf RPC.

### 2. Deliver local current-token declares before upstream `Interest(Current)` (`zenoh-liveliness-get-current-ordering.patch`, ours)

**Why.** In Zenoh 1.10.2, `Face::send_interest` (`src/net/routing/dispatcher/face.rs`) calls
`hats[Region::North].route_interest(...)` before delivering locally collected `declares` from
`send_current_tokens` (`src/net/routing/dispatcher/interests.rs`), and `hat::client` /
`hat::peer` write the north-bound `Interest(mode: Current)` immediately inside `route_interest`
while `ctrl_lock` is still held. When the session also holds a liveliness subscriber
(`Future`/`CurrentFuture`) covering the queried token(s), the token is already in `local_tokens`:
under load, the router responds so quickly that the client RX task drops the router's
`DeclareToken` in `propagate_current_token` (`local_tokens.contains_key(&res)`) and delivers
`DeclareFinal` to `Session::send_declare` — closing `liveliness_queries[qid]` — *before* the
calling thread delivers its local `declares`. `session.liveliness().get(...)` then returns an
empty reply set (`[]`) for live tokens, and the late `DeclareToken { id: 0, interest_id: Some(qid) }`
falls through in `Session::send_declare` into `state.remote_tokens.entry(0)`. Separately,
deduplicating `InterestMode::Current` replies against `local_tokens` in
`propagate_current_token` drops any token that arrived concurrently via a `Future` subscription
while the `Current` query was in flight.

The patch:
- Buffers north-bound `InterestMode::Current` messages in `Face::send_interest` and dispatches
  them only *after* local `declares` have been delivered to the caller (keeping `Future` /
  `CurrentFuture` dispatch under `ctrl_lock` so `InterestMode::Final` cannot overtake them).
- Runs `send_current_tokens` before `route_interest` for `InterestMode::Current`, records the
  exact set of locally emitted resources on `CurrentInterest::sent_tokens`, and deduplicates
  upstream `Current` replies in `broker` / `peer` `propagate_current_token` against
  `sent_tokens` rather than `local_tokens` (leaving `CurrentFuture` deduplication unchanged).
- Guards `Session::send_declare` so a late stateless `DeclareToken` (`interest_id.is_some()`
  with `id == TokenId::default()`) whose `liveliness_queries` entry is gone returns immediately
  instead of registering under token id `0`.

Upstream: the ordering bug is
[eclipse-zenoh/zenoh#2958](https://github.com/eclipse-zenoh/zenoh/issues/2958) (our write-up and
this patch: [comment](https://github.com/eclipse-zenoh/zenoh/issues/2958#issuecomment-7558202302));
the `local_tokens` dedup drop is
[#2969](https://github.com/eclipse-zenoh/zenoh/issues/2969), addressed by PR
[#2970](https://github.com/eclipse-zenoh/zenoh/pull/2970), which does not change the ordering.

Drop this patch once an upstream `zenoh` release delivers local current-token declares before
dispatching the north-bound `Interest(Current)` (and deduplicates `Current` replies without
dropping concurrently arriving `Future` tokens or registering late `id == 0` replies in
`remote_tokens`); check at each Zenoh upgrade, and keep the `agent-bus` guard test below to
verify the upgrade.

**What guards it.**
- Deterministic unit tests in `vendor/zenoh` (run by `make test-vendor` and `make test`):
  - `net::tests::regions::interest::test_current_token_declares_precede_upstream_interest`
    (client and peer modes)
  - `net::tests::regions::interest::test_current_token_not_dropped_when_future_token_arrives_inflight`
  - `api::session::tests::test_late_current_token_after_query_close_does_not_register_remote_token`
- End-to-end stress guard in `crates/agent-bus/tests/natsbus/kinds.rs`:
  - `alive_now_never_returns_empty_while_liveliness_subscriber_holds_token`

### To update (`zenoh`)

1. Copy the new crates.io source over `zenoh/` (omit `.cargo-ok`).
2. Apply the patches still needed:
   - `patch -p1 -d zenoh < zenoh-trees-recycled-nodeindex.patch`
   - `patch -p1 -d zenoh < zenoh-liveliness-get-current-ordering.patch`
3. Update the `zenoh` version pin in `Cargo.toml`, and run `make test` (which runs
   `make test-vendor`).
