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

Upstream tracking: issues eclipse-zenoh/zenoh#2711 and #2764, and PR #2766, which adds a
`use_public_pki` option (default on). When a release carries that option, set it to false,
drop this patch, and keep the tests below.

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
PR #2910 (merged, not yet in a release): it splits the stream with `tokio::io::split`. The
patch is that PR's change to `src/unicast.rs`, plus its test file `src/concurrent_io_tests.rs`
(compiled only for this crate's own tests). Drop this patch when a release carries #2910.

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

**Upgrading Zenoh.** Re-apply `zenoh-link-tls-probe-redial.patch` after updating `zenoh-link-tls/`
(the edits to `src/lib.rs` and `src/unicast.rs` are small; the logic lives in `src/probe.rs`).
Once an upstream Zenoh release adds APIs to close a transport/link and trigger an immediate
peer redial, switch `agent-busd` to those APIs and drop this patch (and the `connect/retry`
1 ms override in `crates/agent-busd/src/main.rs`).

### To update

1. Copy the new crates.io source over `zenoh-link-tls/`.
2. Apply the patches still needed:
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-no-public-ca.patch`
   - `patch -p4 -d zenoh-link-tls < zenoh-link-tls-pr2910.patch` (this is upstream's own diff,
     so paths start `io/zenoh-links/zenoh-link-tls/`)
   - `patch -p1 -d zenoh-link-tls < zenoh-link-tls-probe-redial.patch`
3. Update the version pins, and run `make test`.
