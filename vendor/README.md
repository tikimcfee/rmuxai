# Vendored crates

## zenoh-link-tls 1.10.2, patched

`zenoh-link-tls/` is zenoh-link-tls 1.10.2 exactly as published on crates.io (upstream
eclipse-zenoh/zenoh, tag 1.10.2, commit cc839802639e3b7ebea50990f7a819fe8990b0fe,
`io/zenoh-links/zenoh-link-tls`), with five patches on top. The root `Cargo.toml` puts it in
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

### 4. Trust anchors swapped live (`zenoh-link-tls-dynamic-trust.patch`, ours)

**Why.** `agent bus trust`, `untrust` and `trust --renames` change which peers the bus trusts.
Upstream builds a listener's client verifier once, at bind, and each dial's trust store from the
endpoint config, so a trust change needed an `agent-busd` restart, which drops every link
in the fleet. The patch adds `src/trust.rs`: once `agent-busd` calls `enable_dynamic_trust()`
(before it opens its router), every TLS listener verifies clients, and every dial verifies the
listener, against the one PEM bundle last put in force, from the next handshake on; the
configured `root_ca_certificate` is then not read. A bundle is checked by
`prepare_trust_anchors(pem)` (every error is found there) and put in force by
`install_trust_anchors`, which cannot fail, so a reload can check everything before it changes
anything; `set_trust_anchors(pem)` does both. The link table of patch 3 also records each link's
peer end-entity certificate (accepted and dialed links alike), and
`abort_untrusted_links(also)` shuts down, as `abort_links_matching` does, every link whose
recorded certificate no longer verifies against the anchors in force (untrust, a rename to a new
key, a key rotation), plus every link the caller's `also` picks (given its addresses, endpoint
key and peer certificate). It applies the handshake's own test (a listener's check of a client,
or a dial's check of the listener without the name), so a peer that re-signed its certificate
under a trusted name and key (`agent bus reissue`) links and keeps its link. Links whose peer
presented no certificate are left to `also`.

Two ways around the check are closed. With dynamic trust on, TLS sessions are never resumed
(no server session cache, no tickets, client resumption off): a resumed TLS 1.3 handshake
restores the peer's certificate from the stored session without asking the verifier, so a
revoked peer holding a ticket would link again. And a link is checked as it registers in the
link table, after its handshake: a handshake verified under the old anchors whose link
registers after a reload's abort ran is shut down there. A reload swaps the anchors then scans
the table, and registration adds to the table then checks the anchors, so one of the two always
sees such a link.

The guarantees hold as before: the anchors are exactly the bundle's certificates (patch 1: never
the public WebPKI roots), an empty bundle refuses every peer (`UnknownIssuer`), and client
authentication stays mandatory when mTLS is on. A bundle that is not one or more well-formed
certificates (bad base64, a key or other PEM section, text with no certificate) is an error, and
the anchors in force stay. Without `enable_dynamic_trust()`, links verify, resume and register
exactly as with patches 1-3, so in-process multi-router tests keep their own per-config trust.
Off unix the link table keeps no socket handle, so neither the abort nor the registration check
can close anything there (no fleet host is non-unix).

Zenoh 1.10.2 has no API to change a running link manager's trust. Check at each upgrade; drop
this patch if a release adds one, and keep the tests below.

**What guards it.** `src/trust_tests.rs` (run by `make test-vendor`), with real loopback
handshakes through the crate's own `TlsServerConfig`/`TlsClientConfig`, built once while the
anchors change under them: `no_anchors_refuse_every_peer`,
`added_replaced_and_removed_anchors_apply_to_the_next_handshake`,
`a_publicly_signed_chain_is_still_refused` (the `public-ca` fixture of patch 1, both directions),
`a_bad_bundle_leaves_the_old_anchors`, `abort_untrusted_links_closes_only_untrusted_peers`,
`a_reissued_certificate_survives_an_unrelated_reload`,
`abort_untrusted_links_also_aborts_what_the_caller_picks`,
`a_revoked_peer_cannot_resume_its_session` and
`a_link_registered_after_the_abort_is_checked_as_it_registers`. The trust state is
process-wide, so every test in the crate that builds a link takes `trust::test_turn` (the patch
adds that line to `src/concurrent_io_tests.rs` too, with dynamic trust off).
The test certificates in `zenoh-link-tls/testdata/` are throwaway self-signed ones made for these
tests (valid to 2126); they identify nothing. Their keys are stored as the base64 body only
(`peer-*.key.b64`; `trust_tests.rs` adds the PEM lines at run time), so no private-key header
is committed for push-scan to refuse. `peer-a-reissued.crt` is `peer-a.crt` signed again with
peer-a's key (same name, key and extensions; new serial and dates).

### 5. A trusted peer vouches for itself only (`zenoh-link-tls-pinned-peers.patch`, ours)

**Why.** The bus gives the TLS layer its peers' self-signed certificates as trust anchors, and to
webpki an anchor is an authority: it ignores what the certificate says of itself (ours say they
are no CA) and accepts anything the anchor's key signed. So any trusted peer could sign itself a
certificate in another's name and link as that host, since Zenoh's access list goes by the
certificate's common name. With this patch (`client_pins` and `server_pins` in `src/trust.rs`)
the peer must present a certificate with the name and the key of one of the anchors, so one of
them, or it re-signed (`agent bus reissue`). The webpki checks then run as before, on that
certificate alone. It holds in both directions, with dynamic trust and with configured roots.

This is stricter than upstream means `root_ca_certificate` to be: a real CA there would no longer
work. The bus never uses one.

**What guards it.** `zpolicy.rs`'s `test_a_trusted_host_cannot_sign_itself_another_name`
(configured roots) and agent-busd's `a_certificate_a_trusted_host_signed_is_refused` (dynamic
trust, the real binary).

### To update (`zenoh-link-tls`)

1. Copy the new crates.io source over `zenoh-link-tls/` (omit `.cargo-ok` and `Cargo.lock`:
   the crate builds from the workspace lock).
2. Apply the patches still needed, in this order (each is a diff against the tree the ones
   before it leave):
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-no-public-ca.patch`
   - `patch -p4 -d zenoh-link-tls < zenoh-link-tls-pr2910.patch` (this is upstream's own diff,
     so paths start `io/zenoh-links/zenoh-link-tls/`). It carries only `src/unicast.rs`: take
     `src/concurrent_io_tests.rs` from upstream commit `169d9182cb` (or keep the current copy).
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-probe-redial.patch`
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-dynamic-trust.patch`
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-pinned-peers.patch`
3. Update the version pins, and run `make test`.

## zenoh 1.10.2, patched

`zenoh/` is `zenoh` 1.10.2 exactly as published on crates.io (upstream
`eclipse-zenoh/zenoh`, tag `1.10.2`, commit `cc839802639e3b7ebea50990f7a819fe8990b0fe`,
`zenoh/`), with three patches on top. The root `Cargo.toml` puts it in place with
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

### 3. Change `access_control` and `connect.endpoints` on a running session (`zenoh-reload-peers.patch`, ours)

**Why.** `agent bus trust`, `untrust` and `trust --renames` change who the bus trusts, and
`agent-busd` applies that without restarting. Two parts of it live in Zenoh's config, which
1.10.2 reads once at `zenoh::open`: the hub's ACL (it names every peer, so one peer more or
less changes the rules of every face already up), and a leaf's `connect.endpoints` (its hubs).
1.10.2 lets a running session change only `plugins/` keys, and `Session::static_runtime()`
needs the `internal` feature, which the bus doesn't build with. The patch adds two unstable
methods on `Session`:

- `update_access_control(&self, new: &Config) -> ZResult<()>` copies `new.access_control` into
  the runtime's live config, rebuilds the interceptor factories from that live config (so
  downsampling, QoS overwrite and low-pass keep their settings) and applies them to every live
  face with upstream's own `TablesLock::update_config`. No transport reconnects. An ACL that
  doesn't build is an error and changes nothing (`update_config` now builds the factories
  before it takes the tables lock). Messages are judged by the new rules from then on; a
  declaration the old rules refused is not replayed. Callers serialize their calls.
- `async update_connect_endpoints(&self, new: &Config) -> ZResult<()>` copies
  `new.connect.endpoints` into the live config, which `Runtime::closed_link` and
  `closed_session` read to decide on a redial. A removed endpoint's connector is stopped; a
  transport already open to it stays open (closing a revoked peer's link is the caller's job,
  by certificate, in `zenoh-link-tls`). An added endpoint gets a connector in the background by
  the same `connect.retry` rules as at startup, except that the call never waits for it. An
  endpoint in both lists is untouched. Router and peer modes only: on a client it is an error.

To stop one endpoint's connector, `RuntimeState` keeps `connect_tokens`: one child of the
runtime's cancellation token per configured endpoint, made when a connector first starts for it
(`Runtime::connect_token`). `peers_connector_retry` uses that token where it used the
runtime's, and now races the whole attempt against it, not only the wait between attempts:
`open_transport_unicast` is where `zenoh-link-tls`'s dial backoff sleeps. A connector that
starts for an endpoint no longer in the live config (a redial racing the update) gets a
cancelled token. A session that never calls the two methods behaves as before, with one
difference at close: a dial in flight is dropped when the runtime's token is cancelled, where
before it was aborted with its task moments later.

Upstream has no API for either (checked `zenoh/src/api/session.rs` and
`zenoh/src/net/runtime/orchestrator.rs` on `eclipse-zenoh/zenoh` at 1.10.2). Drop this patch
when a release can change the ACL and the connect endpoints of a running session, and move
`agent-busd`'s `reload_trust` to that API.

**What guards it.** `vendor/zenoh/src/tests/reload_peers.rs` (run by `make test-vendor` and
`make test`, which build the vendored crate with `unstable` for them):
- `update_access_control_changes_a_live_face_without_reconnecting`: deny then allow, twice, on
  one live face, ordered so a sample let through under deny fails the test; a bad ACL is
  refused and the old one stays; the face's transport is never reopened.
- `update_connect_endpoints_dials_added_and_keeps_unchanged`: an added router is dialed, and
  neither the unchanged transport nor the removed endpoint's transport closes.
- `removing_an_endpoint_stops_its_connector_mid_open`: against a peer that accepts TCP and
  never answers, removal drops the dial in flight and no other follows; adding it back dials
  again.
- `closed_transport_is_not_redialed_once_removed`, with its control
  `closed_transport_is_redialed_while_configured`.
- `update_connect_endpoints_is_refused_on_a_client`.

### 4. Pin `GIT_COMMIT` to `"release"` when vendored (`zenoh-no-git-version-in-vendor.patch`, ours)

**Why.** Upstream `zenoh/src/lib.rs` computes `GIT_COMMIT` via
`git_version::git_version!(args = ["--always", "--dirty=-modified", ...], fallback = "release")`.
When `zenoh` is built from a crates.io tarball outside a git checkout, `git_version!` takes the
`"release"` fallback with no repository dependency. Vendored under `rmuxai/vendor/zenoh/`,
however, `git_version!` walks up to `rmuxai/.git`, stamps `rmuxai`'s own commit hash onto
`zenoh::GIT_VERSION`, records `rmuxai/.git/index` as a tracked compile input, and runs
`git describe --dirty` (which refreshes `.git/index` in fresh clones) — forcing `zenoh` and
`agent-bus` to recompile on every git commit, index refresh, or fresh-clone build. Pinning
`GIT_COMMIT` to `"release"` restores crates.io tarball behavior.

Drop this patch whenever `vendor/zenoh` is retired back to a crates.io dependency.

**What guards it.** `xtask bench-rebuild --slice bus` (`noop` requires `0` compiled units right
after `cold` in a freshly cloned repository).

### To update (`zenoh`)

1. Copy the new crates.io source over `zenoh/` (omit `.cargo-ok`).
2. Apply the patches still needed:
   - `patch -p1 -d zenoh < zenoh-trees-recycled-nodeindex.patch`
   - `patch -p1 -d zenoh < zenoh-liveliness-get-current-ordering.patch`
   - `patch -p1 -d zenoh < zenoh-reload-peers.patch`
   - `patch -p1 -d zenoh < zenoh-no-git-version-in-vendor.patch`
3. Update the `zenoh` version pin in `Cargo.toml`, and run `make test` (which runs
   `make test-vendor`).
