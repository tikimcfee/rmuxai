# Vendored crates

## zenoh-link-tls 1.10.2, patched

`zenoh-link-tls/` is zenoh-link-tls 1.10.2 exactly as published on crates.io (upstream
eclipse-zenoh/zenoh, tag 1.10.2, commit cc839802639e3b7ebea50990f7a819fe8990b0fe,
`io/zenoh-links/zenoh-link-tls`), plus `zenoh-link-tls.patch`. The root `Cargo.toml`
puts it in place with `[patch.crates-io]`.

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

**What guards it.**
- `crates/agent-bus/tests/natsbus/public_ca.rs` (run by `make test`):
  - A real publicly signed chain (example.com, captured 2026-11-28 into
    `crates/agent-bus/testdata/public-ca/`) checked at a fixed time against the exact store
    the link builds (`client_root_store`). The test requires it refused as UnknownIssuer, and,
    as a control, accepted against the WebPKI roots.
  - A live hub presenting that chain, which a leaf must refuse.
- The `zenoh` dependency is pinned with `=1.10.2`. A [patch] for another version would be
  silently unused, so bumping zenoh means re-vendoring, re-applying the patch and re-running
  these tests. The tests also fail if the patch is not in use.
- QUIC (`transport_quic`) carries the same upstream code in zenoh-link-commons and is not
  enabled. A test checks that a `quic/` endpoint is refused.

To update: copy the new crates.io source over `zenoh-link-tls/`, apply
`zenoh-link-tls.patch` (`patch -p1 -d zenoh-link-tls < zenoh-link-tls.patch`), update the
version pins, and run `make test`.
