//! The bus's Zenoh configuration: the router each host's `agent-busd` runs, and the client
//! session a local `agent` process opens. All of the bus's security policy lives here.
//!
//! Topology. Every host runs one router. Local clients reach it over a unix socket in the bus
//! dir (`bus.sock`), which only this user can open. A host given `listen` is the hub: it
//! accepts TLS links from trusted peers. Every other host dials the one trusted peer whose
//! bundle carries a `url`.
//!
//! Trust. TLS 1.3 with mutual certificates, and the trust anchors are exactly the blessed
//! certificates from the trusted-peers folder: the hub trusts each peer's own self-signed
//! certificate, and a leaf trusts only the hub's. A peer must present that very certificate, or
//! it signed again under the same name and key: vendor/zenoh-link-tls is patched to refuse one
//! that a trusted key merely signed, which webpki would accept, in any name. No public CA is
//! ever trusted either: the dialing side never loads the WebPKI roots (vendor/README.md).
//!
//! Policy. The access-control list is the second layer. Default deny. Local clients may do
//! anything but call ops or open streams as another host. Each linked host is known by its
//! certificate's common name, and may do only what the old leafnode permissions allowed: call
//! ops on any host (the hub's own only when listed in `remote_ops`), and only as itself (its
//! name as the call key's last chunk, `rmux/<host>/rpc/<op>/<caller>`, which the serving host
//! takes as the caller's verified host), open generic byte streams (`rmux/<target>/stream/open/<caller>`)
//! only as itself when `stream` is in the target's `remote_ops`, put and subscribe only on its
//! own stream direction keys (`rmux/<target>/s/<caller>/<id>/{c2s,s2c}`), publish events
//! (status, lifecycle, focus, messages, sessions, store changes) under its own name only, hold
//! only its own liveliness tokens (`rmux/<host>/alive`, `rmux/<host>/serves/*`,
//! `rmux/<host>/stream/*`), serve and answer its own ops and streams,
//! subscribe to every host's events and follow every host's token. `rmux/<host>/local/**`
//! never crosses a link.
//!
//! One-way hosts. A peer the hub's record marks `one_way` (`agent bus one-way`: a public
//! server, say) is driven and never drives. The others call it and open streams to it, and
//! see its events, as before. It may call nothing, on the hub or beyond, gets no other
//! host's events, and may claim to serve only streams, never the task store, the index or
//! the practice. The hub alone enforces this, so it holds whatever that host runs.

use std::path::{Path, PathBuf};

use base64::Engine as _;
use serde_json::{Value, json};
use x509_parser::prelude::{FromDer, X509Certificate};

use crate::contract::{
    DEFAULT_REMOTE_OPS, OP_STREAM, RemoteOpsError, STREAM_DIR_C2S, STREAM_DIR_S2C, SUBJECT_ROOT,
    resolve_remote_ops, serves_dp_key, subject_serves, validate_remote_ops_tokens,
};
use crate::identity::{Identity, PeerBundle, spki_sha256};

/// The unix socket local clients connect to, in the bus dir.
pub const BUS_SOCKET_FILE: &str = "bus.sock";

/// The largest message a link reassembles. Replies are cut to 512 KB (`logs`); this bounds
/// what a peer can make a router buffer.
pub const MAX_MESSAGE_SIZE: u64 = 16 * 1024 * 1024;

/// Every message kind the access-control list knows.
const ALL_MESSAGES: [&str; 9] = [
    "put",
    "delete",
    "declare_subscriber",
    "query",
    "reply",
    "declare_queryable",
    "liveliness_token",
    "liveliness_query",
    "declare_liveliness_subscriber",
];

/// The locator local clients connect to: `unixsock-stream/<dir>/bus.sock`.
pub fn local_locator(dir: &Path) -> String {
    format!("unixsock-stream/{}", local_socket(dir).display())
}

/// The path of the local clients' socket.
pub fn local_socket(dir: &Path) -> PathBuf {
    dir.join(BUS_SOCKET_FILE)
}

/// OS `sockaddr_un.sun_path` buffer size in bytes (including trailing NUL):
/// 108 on Linux, 104 on macOS.
pub use rmux_ipc::{max_socket_path_len, sun_path_size};

/// Checks up front that Unix socket `path` fits within `sockaddr_un.sun_path`
/// so callers fail fast with the exact path, OS limit, and fix hint instead of
/// an opaque `SUN_LEN` or OS bind error (frictions #80, #101).
pub fn check_socket_path_len(path: &Path) -> anyhow::Result<()> {
    rmux_ipc::check_socket_path_len(path).map_err(anyhow::Error::from)
}

/// Checks up front that `<dir>/bus.sock` fits within `sockaddr_un.sun_path`.
pub fn check_bus_socket_path_len(dir: &Path) -> anyhow::Result<()> {
    check_socket_path_len(&local_socket(dir))
}

/// What a host's router needs.
pub struct RouterSpec<'a> {
    /// The bus dir: identity, peers, the local socket.
    pub dir: &'a Path,
    pub id: &'a Identity,
    pub peers: &'a [PeerBundle],
    /// `addr:port` to accept peer links on: this host is the hub. `None`: dial the hub.
    pub listen: Option<&'a str>,
    /// Ops peers may call on this host; `None` means [`DEFAULT_REMOTE_OPS`].
    pub remote_ops: Option<&'a [String]>,
}

/// A linked host as the router sees it: its name and its certificate's common name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkPeer {
    pub host: String,
    pub cn: String,
    pub cert_pem: String,
    /// See [`PeerBundle::one_way`].
    pub one_way: bool,
}

/// Complete router plan derived from a [`RouterSpec`]: the parsed Zenoh config
/// alongside the exact TLS trust-anchor PEM bundle, connect endpoints, and
/// linked peers. Both startup and live peer-trust reload build from this so
/// they cannot diverge.
pub struct RouterPlan {
    pub config: zenoh::Config,
    pub trust_pem: Vec<u8>,
    pub connect: Vec<String>,
    pub linked: Vec<LinkPeer>,
}

struct BuiltRouterPlan {
    json: Value,
    trust_pem: Vec<u8>,
    connect: Vec<String>,
    linked: Vec<LinkPeer>,
}

/// Builds the full router plan for this host (see the module docs).
pub fn router_plan(spec: &RouterSpec<'_>) -> anyhow::Result<RouterPlan> {
    check_bus_socket_path_len(spec.dir)?;
    let built = build_router_plan(spec)?;
    let config = zenoh::Config::from_json5(&built.json.to_string())
        .map_err(|e| anyhow::anyhow!("bus router config: {e}"))?;
    Ok(RouterPlan {
        config,
        trust_pem: built.trust_pem,
        connect: built.connect,
        linked: built.linked,
    })
}

/// The router configuration for this host (see the module docs).
pub fn router_config(spec: &RouterSpec<'_>) -> anyhow::Result<zenoh::Config> {
    Ok(router_plan(spec)?.config)
}

/// The router configuration as JSON (what [`router_config`] parses; tests read it).
pub fn router_json(spec: &RouterSpec<'_>) -> anyhow::Result<Value> {
    Ok(build_router_plan(spec)?.json)
}

fn build_router_plan(spec: &RouterSpec<'_>) -> anyhow::Result<BuiltRouterPlan> {
    let self_host = spec.id.host.as_str();
    let remote_ops: Vec<String> = match spec.remote_ops {
        Some(ops) => match validate_remote_ops_tokens(ops) {
            Ok(()) => resolve_remote_ops(ops),
            Err(RemoteOpsError::MixedSymbolic(sym)) => {
                anyhow::bail!("symbolic remote op {sym:?} cannot be combined with other ops");
            }
            Err(RemoteOpsError::Unknown(bad)) => {
                anyhow::bail!("unknown op {:?} in remote ops", bad[0]);
            }
        },
        None => DEFAULT_REMOTE_OPS.iter().map(|s| s.to_string()).collect(),
    };
    let self_cn = cert_common_name(&spec.id.cert_der)?;
    // This host's name and the ones it had: no peer may bear one.
    let mut own_names = crate::identity::previous_hosts(spec.dir);
    own_names.push(self_host.to_string());

    let mut listen = vec![json!(local_locator(spec.dir))];
    let mut connect = Vec::new();
    let (linked, acl) = match spec.listen {
        Some(addr) => {
            listen.push(json!(format!("tls/{addr}")));
            let mut linked = Vec::with_capacity(spec.peers.len());
            for p in spec.peers {
                linked.push(link_peer(p)?);
            }
            check_names(&own_names, &self_cn, &linked)?;
            let acl = hub_acl(self_host, &linked, &remote_ops);
            (linked, acl)
        }
        None => {
            let hubs: Vec<&PeerBundle> = spec.peers.iter().filter(|p| !p.url.is_empty()).collect();
            if hubs.len() > 1 {
                let names: Vec<&str> = hubs.iter().map(|p| p.host.as_str()).collect();
                anyhow::bail!(
                    "more than one trusted peer is a hub (has a url): {}; a host links to one hub, so re-trust the others without a url",
                    names.join(", ")
                );
            }
            match hubs.first() {
                Some(hub) => {
                    let peer = link_peer(hub)?;
                    if peer.one_way {
                        anyhow::bail!(
                            "trusted peer {} is marked one-way, but this host links to it as its hub, and only a hub holds a peer to one way: agent bus one-way {} off",
                            peer.host,
                            peer.host
                        );
                    }
                    check_names(&own_names, &self_cn, std::slice::from_ref(&peer))?;
                    connect.push(hub_endpoint(&hub.url)?);
                    let acl = leaf_acl(self_host, &peer, &remote_ops);
                    (vec![peer], acl)
                }
                None => (Vec::new(), leaf_acl_alone(self_host)),
            }
        }
    };

    let mut tls = json!({
        "listen_private_key_base64": b64(&spec.id.key_pem),
        "listen_certificate_base64": b64(&spec.id.cert_pem),
        "connect_private_key_base64": b64(&spec.id.key_pem),
        "connect_certificate_base64": b64(&spec.id.cert_pem),
        "enable_mtls": true,
        // The trust store holds exactly the certificates we bless (the hub's own, on a leaf),
        // so the certificate is pinned by key, and no public CA is loaded (vendor/README.md).
        // Name checks would add nothing, and would need the hub's certificate re-signed for
        // every name or address a leaf dials.
        "verify_name_on_connect": false,
        "close_link_on_expiration": false,
    });
    let trust_pem = if !linked.is_empty() {
        let bundle: String = linked.iter().map(|p| p.cert_pem.as_str()).collect();
        bundle.into_bytes()
    } else if spec.listen.is_some() {
        // A hub that trusts no peer yet still listens (as the NATS hub did with an empty pin
        // set), and mutual TLS needs a root to start. Its own certificate is one no peer can
        // present without this host's key, so every peer is still refused.
        spec.id.cert_pem.clone()
    } else {
        Vec::new()
    };
    if !trust_pem.is_empty() {
        tls["root_ca_certificate_base64"] = json!(b64(&trust_pem));
    }

    let json = json!({
        "mode": "router",
        "metadata": { "name": format!("agent-busd {self_host}") },
        "listen": { "endpoints": listen, "exit_on_failure": true },
        "connect": {
            "endpoints": connect,
            "timeout_ms": -1,
            "exit_on_failure": false,
            "retry": { "period_init_ms": 250, "period_max_ms": 2000, "period_increase_factor": 2 },
        },
        // Nothing is discovered: links are exactly the configured ones. Multicast scouting
        // would also need macOS's Local Network grant for a multicast socket.
        "scouting": { "multicast": { "enabled": false }, "gossip": { "enabled": false } },
        "adminspace": { "enabled": false },
        "transport": {
            "link": {
                "tls": tls,
                "rx": { "max_message_size": MAX_MESSAGE_SIZE },
            },
        },
        "access_control": acl,
    });

    Ok(BuiltRouterPlan {
        json,
        trust_pem,
        connect,
        linked,
    })
}

/// A local client's session: a client of this host's router, over its unix socket.
pub fn client_config(dir: &Path) -> anyhow::Result<zenoh::Config> {
    check_bus_socket_path_len(dir)?;
    let cfg = json!({
        "mode": "client",
        "connect": { "endpoints": [local_locator(dir)], "timeout_ms": 0, "exit_on_failure": true },
        "listen": { "endpoints": [] },
        "scouting": { "multicast": { "enabled": false }, "gossip": { "enabled": false } },
        "adminspace": { "enabled": false },
    });
    zenoh::Config::from_json5(&cfg.to_string())
        .map_err(|e| anyhow::anyhow!("bus client config: {e}"))
}

/// `tls://host:port` (a bundle's url) as a Zenoh endpoint, `tls/host:port`.
pub fn hub_endpoint(url: &str) -> anyhow::Result<String> {
    let rest = url
        .strip_prefix("tls://")
        .ok_or_else(|| anyhow::anyhow!("hub url {url:?} must use tls://"))?;
    if rest.is_empty() || rest.contains('/') || rest.contains('#') || rest.contains('?') {
        anyhow::bail!("hub url {url:?} must be tls://host:port");
    }
    Ok(format!("tls/{rest}"))
}

/// A trusted peer's certificate, checked against its pin, and its common name.
pub fn link_peer(p: &PeerBundle) -> anyhow::Result<LinkPeer> {
    if p.cert.is_empty() {
        anyhow::bail!(
            "trusted peer {} has no certificate in its bundle: on {}, run `agent bus export`, then `agent bus trust` the new bundle here",
            p.host,
            p.host
        );
    }
    let der = pem_cert_der(p.cert.as_bytes())
        .map_err(|e| anyhow::anyhow!("trusted peer {}: certificate: {e}", p.host))?;
    let sha = spki_sha256(&der)?;
    if sha != p.cert_sha {
        anyhow::bail!(
            "trusted peer {}: certificate key {sha} doesn't match its pinned {}",
            p.host,
            p.cert_sha
        );
    }
    let cn = cert_common_name(&der).map_err(|e| anyhow::anyhow!("trusted peer {}: {e}", p.host))?;
    // The trust anchors are built from this text, so it is re-encoded from the one
    // certificate checked above: nothing else in the bundle's text can reach them.
    let cert_pem = cert_der_pem(&der);
    Ok(LinkPeer {
        host: p.host.clone(),
        cn,
        cert_pem,
        one_way: p.one_way,
    })
}

/// The access-control list knows a linked host by its certificate's common name, so no two
/// may share one, and none may share this host's. Nor may a peer have this host's name in
/// any case: its calls would name it as their caller.
fn check_names(own_names: &[String], self_cn: &str, peers: &[LinkPeer]) -> anyhow::Result<()> {
    for (i, p) in peers.iter().enumerate() {
        if own_names.iter().any(|n| p.host.eq_ignore_ascii_case(n)) {
            anyhow::bail!(
                "trusted peer {} has this host's name, or one it had (ignoring case): untrust it",
                p.host
            );
        }
        if p.cn == self_cn {
            anyhow::bail!(
                "trusted peer {}'s certificate has this host's common name {:?}",
                p.host,
                p.cn
            );
        }
        if let Some(q) = peers[..i]
            .iter()
            .find(|q| q.host.eq_ignore_ascii_case(&p.host))
        {
            anyhow::bail!(
                "two trusted peers are named {} and {}: hosts are told apart ignoring case, so untrust one",
                q.host,
                p.host
            );
        }
        if let Some(q) = peers[..i].iter().find(|q| q.cn == p.cn) {
            anyhow::bail!(
                "trusted peers {} and {} have certificates with the same common name {:?}",
                q.host,
                p.host,
                p.cn
            );
        }
    }
    Ok(())
}

fn key(parts: &[&str]) -> String {
    let mut s = SUBJECT_ROOT.to_string();
    for p in parts {
        s.push('/');
        s.push_str(p);
    }
    s
}

fn rule(id: &str, flow: &str, messages: &[&str], keys: Vec<String>) -> Option<Value> {
    permission_rule(id, flow, messages, keys, "allow")
}

/// A deny rule: it wins over every allow (zenoh's policy_decision_point checks denies first).
fn deny(id: &str, flow: &str, messages: &[&str], keys: Vec<String>) -> Option<Value> {
    permission_rule(id, flow, messages, keys, "deny")
}

fn permission_rule(
    id: &str,
    flow: &str,
    messages: &[&str],
    keys: Vec<String>,
    permission: &str,
) -> Option<Value> {
    if keys.is_empty() {
        return None;
    }
    Some(json!({
        "id": id,
        "messages": messages,
        "flows": [flow],
        "permission": permission,
        "key_exprs": keys,
    }))
}

/// What local clients may do: anything, but call ops only as this host (`self_host` as the
/// caller in [`subject_rpc_from`](crate::contract::subject_rpc_from)'s key).
fn local_policy(self_host: &str) -> (Vec<Value>, Value, Value) {
    let others: Vec<&str> = ALL_MESSAGES
        .iter()
        .copied()
        .filter(|m| *m != "query")
        .collect();
    let mut queries = calls_as(self_host);
    queries.extend([
        key(&["*", "stream", "open", self_host]),
        key(&["*", "local", "**"]),
        key(&["*", "focus", "**"]),
    ]);
    (
        vec![
            json!({
                "id": "local",
                "messages": others,
                "flows": ["ingress", "egress"],
                "permission": "allow",
                "key_exprs": ["**"],
            }),
            json!({
                "id": "local-in-query",
                "messages": ["query"],
                "flows": ["ingress"],
                "permission": "allow",
                "key_exprs": queries,
            }),
            json!({
                "id": "local-out-query",
                "messages": ["query"],
                "flows": ["egress"],
                "permission": "allow",
                "key_exprs": ["**"],
            }),
        ],
        // Only this host's own processes reach the unix socket (the bus dir is 0700).
        json!({ "id": "local", "link_protocols": ["unixsock-stream"] }),
        json!({ "rules": ["local", "local-in-query", "local-out-query"], "subjects": ["local"] }),
    )
}

/// What hosts publish: agents' status and lifecycle, the host's focus, each display client's
/// focus, the messages the host's agents received (export's message lines), its Claude
/// sessions' reports, and what changed in its store.
fn events_all() -> Vec<String> {
    events_of("*")
}

fn events_of(host: &str) -> Vec<String> {
    vec![
        key(&[host, "agent", "*", "status"]),
        key(&[host, "agent", "*", "lifecycle"]),
        key(&[host, "focus"]),
        key(&[host, "focus", "*"]),
        key(&[host, "message"]),
        key(&[host, "session"]),
        key(&[host, "changed"]),
    ]
}

/// The liveliness tokens a host holds (`"*"`: every host's): its `agent bus run`'s alive
/// token, the `serves/<what>` tokens by which it advertises what it serves, and the
/// `stream/<id>` tokens its outgoing byte streams hold.
fn alive_of(host: &str) -> Vec<String> {
    vec![
        key(&[host, "alive"]),
        key(&[host, "serves", "*"]),
        key(&[host, "stream", "*"]),
    ]
}

/// The tokens a one-way host may hold: that it is up, and that its streams and its data
/// plane can be reached. Not `serves/tasks`, `serves/index` or `serves/practice`: hosts turn
/// to whoever holds those (and sync their practice from it unasked).
fn alive_of_one_way(host: &str) -> Vec<String> {
    vec![
        key(&[host, "alive"]),
        subject_serves(host, OP_STREAM),
        serves_dp_key(host),
    ]
}

/// The tokens a one-way host may see and follow: which hosts are up, and the streams opened
/// to it, whose end it must notice.
fn alive_for_one_way() -> Vec<String> {
    vec![key(&["*", "alive"]), key(&["*", "stream", "*"])]
}

fn has_stream(ops: &[String]) -> bool {
    ops.iter().any(|op| op == OP_STREAM)
}

fn stream_served_of(host: &str) -> String {
    key(&[host, "stream", "open", "*"])
}

/// What a linked host may do about liveliness besides holding its own token: ask for the
/// tokens held, and follow them.
const ALIVE_FOLLOW: [&str; 2] = ["liveliness_query", "declare_liveliness_subscriber"];

/// What a host answers queries on: its verified-caller ops (`rmux/<host>/rpc/*/*`), as one
/// whole-host key (each host enforces its own list and callers on ingress), and its display
/// clients' current focus records, which any linked host may read, as it may follow their
/// changes.
fn served_of(host: &str) -> Vec<String> {
    vec![key(&[host, "rpc", "*", "*"]), key(&[host, "focus", "*"])]
}

/// The calls `caller` may make, on any host and op: always with its own name as the caller
/// (`rmux/*/rpc/*/<caller>`).
fn calls_as(caller: &str) -> Vec<String> {
    vec![key(&["*", "rpc", "*", caller])]
}

/// The calls of RPC `ops` on `host` by `caller` (`"*"`: any caller).
/// `OP_STREAM` is served on `rmux/<host>/stream/open/*`, not under `rpc/`, so it is skipped here.
fn ops_of(host: &str, ops: &[String], caller: &str) -> Vec<String> {
    ops.iter()
        .filter(|op| op.as_str() != OP_STREAM)
        .map(|op| key(&[host, "rpc", op, caller]))
        .collect()
}

/// The hub's list: what each linked host may send in and be sent.
pub fn hub_acl(self_host: &str, peers: &[LinkPeer], remote_ops: &[String]) -> Value {
    let (local_rules, local_subject, local_policy) = local_policy(self_host);
    let mut rules = local_rules;
    let mut subjects = vec![local_subject];
    let mut policies = vec![local_policy];

    let hub_serves_stream = has_stream(remote_ops);
    for (i, p) in peers.iter().enumerate() {
        let id = format!("peer{i}");
        // What p serves and answers, called by any host, and the streams opened to it: it puts
        // on its s2c and reads its c2s. All a one-way host gets.
        let mut own_ops = served_of(&p.host);
        own_ops.push(stream_served_of(&p.host));
        let mut stream_in_put = vec![key(&[&p.host, "s", "*", "*", STREAM_DIR_S2C])];
        let mut stream_in_sub = vec![key(&[&p.host, "s", "*", "*", STREAM_DIR_C2S])];
        let mut stream_out_put = vec![key(&[&p.host, "s", "*", "*", STREAM_DIR_C2S])];
        let mut stream_out_sub = vec![key(&[&p.host, "s", "*", "*", STREAM_DIR_S2C])];

        // What p may do as a caller, always as itself (its name as the call's last chunk).
        // Empty for a one-way host, and a rule with no keys is left out: default deny.
        let mut callable = Vec::new();
        let mut served_by_others = Vec::new();
        let mut reply_any = Vec::new();
        if !p.one_way {
            // The hub's listed ops, any op on the other linked hosts (each enforces its own
            // list), stream opens under the same rule, and any host's display-client focus
            // records.
            callable = ops_of(self_host, remote_ops, &p.host);
            served_by_others = served_of(self_host);
            if hub_serves_stream {
                callable.push(key(&[self_host, "stream", "open", &p.host]));
                served_by_others.push(stream_served_of(self_host));
                stream_in_put.push(key(&[self_host, "s", &p.host, "*", STREAM_DIR_C2S]));
                stream_in_sub.push(key(&[self_host, "s", &p.host, "*", STREAM_DIR_S2C]));
            }
            for q in peers.iter().filter(|q| q.host != p.host) {
                callable.push(key(&[&q.host, "rpc", "*", &p.host]));
                callable.push(key(&[&q.host, "stream", "open", &p.host]));
                served_by_others.extend(served_of(&q.host));
                served_by_others.push(stream_served_of(&q.host));
                stream_in_put.push(key(&[&q.host, "s", &p.host, "*", STREAM_DIR_C2S]));
                stream_in_sub.push(key(&[&q.host, "s", &p.host, "*", STREAM_DIR_S2C]));
            }
            callable.push(key(&["*", "focus", "*"]));
            reply_any = served_of("*");
            reply_any.push(key(&["*", "stream", "open", &p.host]));
            stream_out_put.push(key(&["*", "s", &p.host, "*", STREAM_DIR_S2C]));
            stream_out_sub.push(key(&["*", "s", &p.host, "*", STREAM_DIR_C2S]));
        }
        // The hosts' events, and their tokens. Subscriptions to every host's still go out to a
        // one-way host, or its events would never come in; one naming another host or its agent
        // would only tell it who is there and who is waiting for whom.
        let others = if p.one_way {
            let others = peers.iter().filter(|q| q.host != p.host);
            std::iter::once(self_host)
                .chain(others.map(|q| q.host.as_str()))
                .map(|host| key(&[host, "**"]))
                .collect()
        } else {
            Vec::new()
        };
        let (events_for_p, tokens_of_p, tokens_for_p) = if p.one_way {
            (Vec::new(), alive_of_one_way(&p.host), alive_for_one_way())
        } else {
            (events_all(), alive_of(&p.host), alive_of("*"))
        };
        let candidate = [
            rule(&format!("{id}-in-query"), "ingress", &["query"], callable),
            rule(
                &format!("{id}-in-events"),
                "ingress",
                &["put"],
                events_of(&p.host),
            ),
            rule(
                &format!("{id}-in-serve"),
                "ingress",
                &["declare_queryable", "reply"],
                own_ops.clone(),
            ),
            rule(
                &format!("{id}-in-subscribe"),
                "ingress",
                &["declare_subscriber"],
                events_for_p.clone(),
            ),
            rule(
                &format!("{id}-in-stream-put"),
                "ingress",
                &["put"],
                stream_in_put,
            ),
            rule(
                &format!("{id}-in-stream-sub"),
                "ingress",
                &["declare_subscriber"],
                stream_in_sub,
            ),
            // Calls for p's ops, by any caller: the hub routes the other hosts' calls (each
            // checked on its way in) and makes its own.
            rule(&format!("{id}-out-query"), "egress", &["query"], own_ops),
            rule(
                &format!("{id}-out-events"),
                "egress",
                &["put"],
                events_for_p,
            ),
            rule(
                &format!("{id}-out-subscribe"),
                "egress",
                &["declare_subscriber"],
                events_all(),
            ),
            // Who serves ops (the hub's, and the other linked hosts'), so p's router knows
            // where to route its calls. Whole-host keys: every caller's queryable
            // (rmux/hub/rpc/status/*) and a wildcard one (rmux/hub/rpc/*/*) must reach p too,
            // and the hub's ingress query rule above still refuses ops off its list.
            rule(
                &format!("{id}-out-serve"),
                "egress",
                &["declare_queryable"],
                served_by_others,
            ),
            rule(&format!("{id}-out-reply"), "egress", &["reply"], reply_any),
            rule(
                &format!("{id}-out-stream-put"),
                "egress",
                &["put"],
                stream_out_put,
            ),
            rule(
                &format!("{id}-out-stream-sub"),
                "egress",
                &["declare_subscriber"],
                stream_out_sub,
            ),
            // Liveliness: p holds its own host's tokens only, and may follow every host's
            // (a one-way host, those `alive_for_one_way` names); the tokens it may follow,
            // and every follow, cross to it.
            rule(
                &format!("{id}-in-alive"),
                "ingress",
                &["liveliness_token"],
                tokens_of_p,
            ),
            rule(
                &format!("{id}-in-alive-follow"),
                "ingress",
                &ALIVE_FOLLOW,
                tokens_for_p.clone(),
            ),
            rule(
                &format!("{id}-out-alive"),
                "egress",
                &["liveliness_token"],
                tokens_for_p,
            ),
            rule(
                &format!("{id}-out-alive-follow"),
                "egress",
                &ALIVE_FOLLOW,
                alive_of("*"),
            ),
            deny(
                &format!("{id}-out-others-follow"),
                "egress",
                &["declare_subscriber", ALIVE_FOLLOW[0], ALIVE_FOLLOW[1]],
                others,
            ),
            // Self-streams stay local to p and never traverse the hub link.
            deny(
                &format!("{id}-in-self-stream"),
                "ingress",
                &ALL_MESSAGES,
                vec![key(&[&p.host, "s", &p.host, "*", "*"])],
            ),
        ];
        let ids: Vec<Value> = candidate
            .iter()
            .flatten()
            .map(|r| r["id"].clone())
            .collect();
        rules.extend(candidate.into_iter().flatten());
        subjects.push(json!({
            "id": id,
            "cert_common_names": [p.cn],
            "link_protocols": ["tls"],
        }));
        policies.push(json!({ "rules": ids, "subjects": [id] }));
    }
    json!({
        "enabled": true,
        "default_permission": "deny",
        "rules": rules,
        "subjects": subjects,
        "policies": policies,
    })
}

/// A leaf's list: what its hub may send in and be sent. The hub is trusted as the router (it
/// stops peers speaking for other hosts, and calling as one); the leaf still refuses its own
/// ops off the list, calls only as itself, and keeps its local subjects home.
pub fn leaf_acl(self_host: &str, hub: &LinkPeer, remote_ops: &[String]) -> Value {
    let (local_rules, local_subject, local_policy) = local_policy(self_host);
    let leaf_serves_stream = has_stream(remote_ops);
    let mut any_ops = served_of("*");
    any_ops.push(stream_served_of("*"));
    // Calls for this host's listed ops by any caller: the hub checked the caller's name where
    // the call came in, so a caller reached through the hub is as verified as the hub.
    let mut callable = ops_of(self_host, remote_ops, "*");
    if leaf_serves_stream {
        callable.push(stream_served_of(self_host));
    }
    callable.push(key(&[self_host, "focus", "*"]));
    // This host's calls go out with its own name only, its stream opens as itself, and its
    // reads of any host's client focus.
    let mut calls = calls_as(self_host);
    calls.push(key(&["*", "stream", "open", self_host]));
    calls.push(key(&["*", "focus", "*"]));
    let mut self_served = served_of(self_host);
    if leaf_serves_stream {
        self_served.push(stream_served_of(self_host));
    }
    // Broad `rpc/**` deny blocks any RPC key shape for self (including malformed keys).
    let mut self_deny_served = vec![
        key(&[self_host, "rpc", "**"]),
        key(&[self_host, "focus", "*"]),
    ];
    self_deny_served.push(stream_served_of(self_host));

    // Stream data keys for leaf self_host.
    let mut stream_in_put = vec![key(&["*", "s", self_host, "*", STREAM_DIR_S2C])];
    let mut stream_in_sub = vec![key(&["*", "s", self_host, "*", STREAM_DIR_C2S])];
    let mut stream_out_put = vec![key(&["*", "s", self_host, "*", STREAM_DIR_C2S])];
    let mut stream_out_sub = vec![key(&["*", "s", self_host, "*", STREAM_DIR_S2C])];
    if leaf_serves_stream {
        stream_in_put.push(key(&[self_host, "s", "*", "*", STREAM_DIR_C2S]));
        stream_in_sub.push(key(&[self_host, "s", "*", "*", STREAM_DIR_S2C]));
        stream_out_put.push(key(&[self_host, "s", "*", "*", STREAM_DIR_S2C]));
        stream_out_sub.push(key(&[self_host, "s", "*", "*", STREAM_DIR_C2S]));
    }
    let candidate = [
        rule("hub-in-query", "ingress", &["query"], callable),
        rule(
            "hub-in-events",
            "ingress",
            &["put", "declare_subscriber"],
            events_all(),
        ),
        rule(
            "hub-in-serve",
            "ingress",
            &["declare_queryable", "reply"],
            any_ops,
        ),
        rule("hub-in-stream-put", "ingress", &["put"], stream_in_put),
        rule(
            "hub-in-stream-sub",
            "ingress",
            &["declare_subscriber"],
            stream_in_sub,
        ),
        rule("hub-out-query", "egress", &["query"], calls),
        rule("hub-out-events", "egress", &["put"], events_of(self_host)),
        rule(
            "hub-out-subscribe",
            "egress",
            &["declare_subscriber"],
            events_all(),
        ),
        // This host's ops, as one whole-host key so a wildcard queryable crosses too (the
        // ingress query rule above refuses the ops off the list), and its client focus.
        rule(
            "hub-out-serve",
            "egress",
            &["declare_queryable"],
            self_served.clone(),
        ),
        rule("hub-out-reply", "egress", &["reply"], self_served),
        rule("hub-out-stream-put", "egress", &["put"], stream_out_put),
        rule(
            "hub-out-stream-sub",
            "egress",
            &["declare_subscriber"],
            stream_out_sub,
        ),
        // Liveliness: every host's token may come in (but this host's, refused below), and
        // only this host's goes out; follows cross both ways.
        rule(
            "hub-in-alive",
            "ingress",
            &["liveliness_token", ALIVE_FOLLOW[0], ALIVE_FOLLOW[1]],
            alive_of("*"),
        ),
        rule(
            "hub-out-alive",
            "egress",
            &["liveliness_token"],
            alive_of(self_host),
        ),
        rule(
            "hub-out-alive-follow",
            "egress",
            &ALIVE_FOLLOW,
            alive_of("*"),
        ),
        // Nothing from the link may speak or serve as this host, and this host's own calls
        // and local subjects stay here. (NATS leafnodes could not refuse "events claiming to
        // be me" without silencing their own; Zenoh's flows are one-way.)
        deny(
            "hub-in-as-self",
            "ingress",
            &["put", "declare_queryable", "reply"],
            [events_of(self_host), self_deny_served.clone()].concat(),
        ),
        deny(
            "hub-in-alive-as-self",
            "ingress",
            &["liveliness_token"],
            alive_of(self_host),
        ),
        deny("hub-out-self-calls", "egress", &["query"], self_deny_served),
        deny(
            "hub-self-stream-in",
            "ingress",
            &ALL_MESSAGES,
            vec![key(&[self_host, "s", self_host, "*", "*"])],
        ),
        deny(
            "hub-self-stream-out",
            "egress",
            &ALL_MESSAGES,
            vec![key(&[self_host, "s", self_host, "*", "*"])],
        ),
        deny(
            "hub-local",
            "ingress",
            &ALL_MESSAGES,
            vec![key(&[self_host, "local", "**"])],
        ),
        deny(
            "hub-local-out",
            "egress",
            &ALL_MESSAGES,
            vec![key(&[self_host, "local", "**"])],
        ),
    ];
    let ids: Vec<Value> = candidate
        .iter()
        .flatten()
        .map(|r| r["id"].clone())
        .collect();
    let mut rules = local_rules;
    rules.extend(candidate.into_iter().flatten());
    json!({
        "enabled": true,
        "default_permission": "deny",
        "rules": rules,
        "subjects": [
            local_subject,
            { "id": "hub", "cert_common_names": [hub.cn], "link_protocols": ["tls"] },
        ],
        "policies": [ local_policy, { "rules": ids, "subjects": ["hub"] } ],
    })
}

/// A host with no hub and no listener: local clients only.
fn leaf_acl_alone(self_host: &str) -> Value {
    let (local_rules, local_subject, local_policy) = local_policy(self_host);
    json!({
        "enabled": true,
        "default_permission": "deny",
        "rules": local_rules,
        "subjects": [local_subject],
        "policies": [local_policy],
    })
}

fn b64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(data)
}

const PEM_CERT_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const PEM_CERT_END: &str = "-----END CERTIFICATE-----";

/// The DER of the certificate in a PEM text that holds exactly one `CERTIFICATE`
/// section and nothing else but surrounding whitespace. A peer's bundle pins one
/// certificate; a second section (another certificate, a key, any other label) or
/// stray text would ride along into the trust anchors unpinned, so it is refused.
pub fn pem_cert_der(pem: &[u8]) -> anyhow::Result<Vec<u8>> {
    use rustls_pki_types::CertificateDer;
    use rustls_pki_types::pem::PemObject;
    const ONE: &str = "must hold exactly one PEM CERTIFICATE section and nothing else";
    let text = std::str::from_utf8(pem)
        .map_err(|_| anyhow::anyhow!("{ONE}: the text is not UTF-8"))?
        .trim();
    if !text.starts_with(PEM_CERT_BEGIN) || !text.ends_with(PEM_CERT_END) {
        anyhow::bail!("{ONE}: it must start with {PEM_CERT_BEGIN} and end with {PEM_CERT_END}");
    }
    if text.matches("-----BEGIN ").count() != 1 || text.matches("-----END ").count() != 1 {
        anyhow::bail!("{ONE}: it holds more than one PEM section");
    }
    let der =
        CertificateDer::from_pem_slice(text.as_bytes()).map_err(|e| anyhow::anyhow!("{e}"))?;
    let (rest, _) = X509Certificate::from_der(der.as_ref())
        .map_err(|e| anyhow::anyhow!("parsing certificate: {e}"))?;
    if !rest.is_empty() {
        anyhow::bail!("{ONE}: {} bytes follow the certificate", rest.len());
    }
    Ok(der.to_vec())
}

/// A certificate's DER as canonical PEM: one `CERTIFICATE` section, base64 in
/// 64-column lines, `\n` line ends, ending with a newline.
pub fn cert_der_pem(der: &[u8]) -> String {
    let body = b64(der);
    let mut out = String::with_capacity(body.len() + body.len() / 64 + 64);
    out.push_str(PEM_CERT_BEGIN);
    out.push('\n');
    for line in body.as_bytes().chunks(64) {
        // base64 output is ASCII, so any chunk is valid UTF-8.
        out.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
        out.push('\n');
    }
    out.push_str(PEM_CERT_END);
    out.push('\n');
    out
}

/// A certificate's subject common name: what Zenoh's access-control list matches a TLS link
/// by.
pub fn cert_common_name(der: &[u8]) -> anyhow::Result<String> {
    let (_, cert) =
        X509Certificate::from_der(der).map_err(|e| anyhow::anyhow!("parsing certificate: {e}"))?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok())
        .ok_or_else(|| anyhow::anyhow!("certificate has no common name"))?;
    if cn.is_empty() {
        anyhow::bail!("certificate has an empty common name");
    }
    Ok(cn.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_path_len_boundary_and_message() {
        let sun = sun_path_size();
        #[cfg(target_os = "linux")]
        assert_eq!(sun, 108);
        #[cfg(target_os = "macos")]
        assert_eq!(sun, 104);

        let max = max_socket_path_len();
        assert_eq!(max, sun - 1);

        let ok_path = PathBuf::from(format!("/{}", "a".repeat(max - 1)));
        assert_eq!(ok_path.as_os_str().len(), max);
        check_socket_path_len(&ok_path).expect("exact max length must pass");

        let too_long = PathBuf::from(format!("/{}", "a".repeat(max)));
        assert_eq!(too_long.as_os_str().len(), max + 1);
        let msg = format!("{:#}", check_socket_path_len(&too_long).unwrap_err());
        assert!(msg.contains(&too_long.display().to_string()), "{msg}");
        assert!(msg.contains(&format!("{} bytes", max + 1)), "{msg}");
        assert!(msg.contains("Unix socket limit"), "{msg}");
        assert!(
            msg.contains("108 on Linux") && msg.contains("104 on macOS"),
            "{msg}"
        );
        assert!(msg.contains("--dir"), "{msg}");

        // Helper for `<dir>/bus.sock` rejects a dir that makes bus.sock exceed max.
        let long_dir = PathBuf::from(format!("/{}", "d".repeat(max)));
        let bus_err = format!("{:#}", check_bus_socket_path_len(&long_dir).unwrap_err());
        assert!(bus_err.contains(BUS_SOCKET_FILE), "{bus_err}");
        assert!(bus_err.contains("Unix socket limit"), "{bus_err}");

        // `router_config` and `client_config` enforce the same check up front.
        let root = tempfile::tempdir().unwrap();
        let mut real_long = root.path().to_path_buf();
        while local_socket(&real_long).as_os_str().len() <= max {
            real_long.push("nested-bus-dir-segment");
        }
        std::fs::create_dir_all(&real_long).unwrap();
        let id = crate::identity::init_identity(&real_long, "host-long").unwrap();
        let sock_str = local_socket(&real_long).display().to_string();
        let r_err = format!(
            "{:#}",
            router_config(&RouterSpec {
                dir: &real_long,
                id: &id,
                peers: &[],
                listen: None,
                remote_ops: None,
            })
            .unwrap_err()
        );
        assert!(
            r_err.contains(&sock_str) && r_err.contains("Unix socket limit"),
            "{r_err}"
        );
        let c_err = format!("{:#}", client_config(&real_long).unwrap_err());
        assert!(
            c_err.contains(&sock_str) && c_err.contains("Unix socket limit"),
            "{c_err}"
        );
    }

    #[test]
    fn dp_nudge_and_serves_dp_acls_match_contract() {
        use crate::contract::{
            ALL_OPS, DEFAULT_REMOTE_OPS, OP_DP_NUDGE, host_of_key, rpc_caller_of, serves_dp_key,
            subject_rpc_from,
        };

        assert!(ALL_OPS.contains(&OP_DP_NUDGE));
        assert!(DEFAULT_REMOTE_OPS.contains(&OP_DP_NUDGE));

        let nudge_key = subject_rpc_from("laptop-2", OP_DP_NUDGE, "hub");
        assert_eq!(nudge_key, "rmux/laptop-2/rpc/dp_nudge/hub");
        assert_eq!(nudge_key.split('/').count(), 5);
        assert_eq!(rpc_caller_of(&nudge_key).unwrap(), "hub");

        let dp_tok = serves_dp_key("workstation");
        assert_eq!(dp_tok, "rmux/workstation/serves/dp");
        assert_eq!(host_of_key(&dp_tok, "serves/dp"), "workstation");

        let peers = vec![LinkPeer {
            host: "laptop-2".into(),
            cn: "laptop-2".into(),
            cert_pem: String::new(),
            one_way: false,
        }];
        let hub_peer = LinkPeer {
            host: "hub".into(),
            cn: "hub".into(),
            cert_pem: String::new(),
            one_way: false,
        };
        let all_ops: Vec<String> = DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| (*s).to_string())
            .collect();

        // Hub ACL: allows `rmux/*/serves/*` and `rmux/laptop-2/serves/*` (covering serves/dp),
        // allows hub -> leaf `dp_nudge` via `rmux/laptop-2/rpc/*/*`, and allows peer -> hub
        // `dp_nudge` when in remote_ops.
        let hub_acl_val = hub_acl("hub", &peers, &all_ops);
        let hub_json = hub_acl_val.to_string();
        assert!(hub_json.contains("rmux/*/serves/*"), "{hub_json}");
        assert!(hub_json.contains("rmux/laptop-2/serves/*"), "{hub_json}");
        assert!(
            hub_json.contains("rmux/hub/rpc/dp_nudge/laptop-2"),
            "{hub_json}"
        );

        // Leaf ACL: allows `rmux/laptop-2/serves/*` (covering serves/dp) and allows hub -> leaf
        // `rmux/laptop-2/rpc/dp_nudge/*` when `dp_nudge` is in remote_ops, but omits it when excluded.
        let leaf_acl_val = leaf_acl("laptop-2", &hub_peer, &all_ops);
        let leaf_json = leaf_acl_val.to_string();
        assert!(leaf_json.contains("rmux/laptop-2/serves/*"), "{leaf_json}");
        assert!(
            leaf_json.contains("rmux/laptop-2/rpc/dp_nudge/*"),
            "{leaf_json}"
        );

        let no_nudge_ops: Vec<String> = DEFAULT_REMOTE_OPS
            .iter()
            .filter(|op| **op != OP_DP_NUDGE)
            .map(|s| (*s).to_string())
            .collect();
        let leaf_acl_no_nudge = leaf_acl("laptop-2", &hub_peer, &no_nudge_ops).to_string();
        assert!(
            !leaf_acl_no_nudge.contains("dp_nudge"),
            "{leaf_acl_no_nudge}"
        );
    }

    /// Everything the hub lets a one-way host send in and be sent. A new rule, or a wider
    /// key in one of these, has to be written here too.
    #[test]
    fn one_way_rules_are_exactly_these() {
        let peer = |host: &str, one_way| LinkPeer {
            host: host.into(),
            cn: host.into(),
            cert_pem: String::new(),
            one_way,
        };
        let ops: Vec<String> = DEFAULT_REMOTE_OPS.iter().map(|s| s.to_string()).collect();
        let acl = hub_acl("hub", &[peer("web", true), peer("phone", false)], &ops);
        let ids = acl["policies"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["subjects"] == json!(["peer0"]))
            .map(|p| p["rules"].as_array().unwrap().clone())
            .unwrap();
        let got: Vec<String> = acl["rules"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| ids.contains(&r["id"]))
            .map(|r| {
                let list = |k: &str| {
                    let v = r[k].as_array().unwrap();
                    let v: Vec<&str> = v.iter().map(|x| x.as_str().unwrap()).collect();
                    v.join(" ")
                };
                format!(
                    "{} {} [{}] {}",
                    r["permission"].as_str().unwrap(),
                    list("flows"),
                    list("messages"),
                    list("key_exprs")
                )
            })
            .collect();
        let own_events = "rmux/web/agent/*/status rmux/web/agent/*/lifecycle rmux/web/focus rmux/web/focus/* rmux/web/message rmux/web/session rmux/web/changed";
        let all_events = own_events.replace("/web/", "/*/");
        let follow = "liveliness_query declare_liveliness_subscriber";
        let want = [
            format!("allow ingress [put] {own_events}"),
            "allow ingress [declare_queryable reply] rmux/web/rpc/*/* rmux/web/focus/* rmux/web/stream/open/*".into(),
            "allow ingress [put] rmux/web/s/*/*/s2c".into(),
            "allow ingress [declare_subscriber] rmux/web/s/*/*/c2s".into(),
            "allow egress [query] rmux/web/rpc/*/* rmux/web/focus/* rmux/web/stream/open/*".into(),
            format!("allow egress [declare_subscriber] {all_events}"),
            "allow egress [put] rmux/web/s/*/*/c2s".into(),
            "allow egress [declare_subscriber] rmux/web/s/*/*/s2c".into(),
            "allow ingress [liveliness_token] rmux/web/alive rmux/web/serves/stream rmux/web/serves/dp".into(),
            format!("allow ingress [{follow}] rmux/*/alive rmux/*/stream/*"),
            "allow egress [liveliness_token] rmux/*/alive rmux/*/stream/*".into(),
            format!("allow egress [{follow}] rmux/*/alive rmux/*/serves/* rmux/*/stream/*"),
            format!("deny egress [declare_subscriber {follow}] rmux/hub/** rmux/phone/**"),
            format!("deny ingress [{}] rmux/web/s/web/*/*", ALL_MESSAGES.join(" ")),
        ];
        assert_eq!(got, want);
    }

    /// Two records that differ only in case would be one host to the data plane and two to the
    /// access list, each with its own `one_way`.
    #[test]
    fn two_peers_may_not_differ_only_in_case() {
        let peer = |host: &str, cn: &str| LinkPeer {
            host: host.into(),
            cn: cn.into(),
            cert_pem: String::new(),
            one_way: false,
        };
        let err = check_names(&[], "hub", &[peer("web", "a"), peer("WEB", "b")]).unwrap_err();
        assert!(err.to_string().contains("ignoring case"), "{err}");
        check_names(&[], "hub", &[peer("web", "a"), peer("phone", "b")]).unwrap();
    }

    /// Being beside a one-way host changes nothing for the others.
    #[test]
    fn a_one_way_host_leaves_the_others_rules_alone() {
        let rules_of = |one_way: bool| {
            let peers = ["web", "phone"].map(|host| LinkPeer {
                host: host.into(),
                cn: host.into(),
                cert_pem: String::new(),
                one_way: one_way && host == "web",
            });
            let ops: Vec<String> = DEFAULT_REMOTE_OPS.iter().map(|s| s.to_string()).collect();
            let acl = hub_acl("hub", &peers, &ops);
            let mut rules = acl["rules"].as_array().unwrap().clone();
            rules.retain(|r| !r["id"].as_str().unwrap().starts_with("peer0-"));
            rules
        };
        assert_eq!(rules_of(true), rules_of(false));
    }

    #[test]
    fn router_plan_matches_router_json_across_topologies() {
        let root = tempfile::tempdir().unwrap();
        let hub_dir = root.path().join("hub");
        let leaf_dir = root.path().join("leaf");
        let peer_a_dir = root.path().join("peer-a");
        let peer_b_dir = root.path().join("peer-b");
        for d in [&hub_dir, &leaf_dir, &peer_a_dir, &peer_b_dir] {
            std::fs::create_dir_all(d).unwrap();
        }
        let hub_id = crate::identity::init_identity(&hub_dir, "hub").unwrap();
        let leaf_id = crate::identity::init_identity(&leaf_dir, "leaf").unwrap();
        let peer_a_id = crate::identity::init_identity(&peer_a_dir, "peer-a").unwrap();
        let peer_b_id = crate::identity::init_identity(&peer_b_dir, "peer-b").unwrap();

        let hub_bundle = hub_id.public_bundle("tls://hub.lan:7422");
        let peer_a_bundle = peer_a_id.public_bundle("");
        let peer_b_bundle = peer_b_id.public_bundle("");

        let assert_matches = |label: &str, spec: &RouterSpec<'_>| -> RouterPlan {
            let plan = router_plan(spec).unwrap_or_else(|e| panic!("{label}: router_plan: {e:#}"));
            let json = router_json(spec).unwrap_or_else(|e| panic!("{label}: router_json: {e:#}"));
            let json_connect: Vec<String> = json["connect"]["endpoints"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            assert_eq!(plan.connect, json_connect, "{label}: connect mismatch");

            let json_root_ca = json["transport"]["link"]["tls"]
                .get("root_ca_certificate_base64")
                .and_then(|v| v.as_str());
            if plan.trust_pem.is_empty() {
                assert!(
                    json_root_ca.is_none(),
                    "{label}: empty trust_pem but router_json set root_ca_certificate_base64"
                );
            } else {
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(json_root_ca.expect("root_ca_certificate_base64 missing"))
                    .unwrap();
                assert_eq!(plan.trust_pem, decoded, "{label}: trust_pem mismatch");
            }
            plan
        };

        // 1. Hub with peers.
        let hub_peers = [peer_a_bundle.clone(), peer_b_bundle.clone()];
        let p = assert_matches(
            "hub-with-peers",
            &RouterSpec {
                dir: &hub_dir,
                id: &hub_id,
                peers: &hub_peers,
                listen: Some("0.0.0.0:7422"),
                remote_ops: None,
            },
        );
        assert!(p.connect.is_empty());
        assert_eq!(
            p.linked.iter().map(|l| l.host.as_str()).collect::<Vec<_>>(),
            vec!["peer-a", "peer-b"]
        );

        // 2. Hub with no peers: trust_pem is own cert, linked is empty.
        let p = assert_matches(
            "hub-with-none",
            &RouterSpec {
                dir: &hub_dir,
                id: &hub_id,
                peers: &[],
                listen: Some("0.0.0.0:7422"),
                remote_ops: None,
            },
        );
        assert!(p.connect.is_empty());
        assert!(p.linked.is_empty());
        assert_eq!(p.trust_pem, hub_id.cert_pem);

        // 3. Leaf with hub (plus a non-hub peer that must not be linked directly).
        let leaf_peers = [peer_a_bundle.clone(), hub_bundle.clone()];
        let p = assert_matches(
            "leaf-with-hub",
            &RouterSpec {
                dir: &leaf_dir,
                id: &leaf_id,
                peers: &leaf_peers,
                listen: None,
                remote_ops: None,
            },
        );
        assert_eq!(p.connect, vec!["tls/hub.lan:7422"]);
        assert_eq!(
            p.linked.iter().map(|l| l.host.as_str()).collect::<Vec<_>>(),
            vec!["hub"]
        );

        // 4. Leaf alone (no hub): trust_pem, connect, linked all empty.
        let p = assert_matches(
            "leaf-alone",
            &RouterSpec {
                dir: &leaf_dir,
                id: &leaf_id,
                peers: std::slice::from_ref(&peer_a_bundle),
                listen: None,
                remote_ops: None,
            },
        );
        assert!(p.trust_pem.is_empty());
        assert!(p.connect.is_empty());
        assert!(p.linked.is_empty());
    }

    /// A peer bundle's certificate text must be one PEM CERTIFICATE section and nothing
    /// else: anything more would reach the TLS trust anchors without being pinned.
    #[test]
    fn peer_cert_must_be_exactly_one_certificate() {
        let root = tempfile::tempdir().unwrap();
        let ids: Vec<Identity> = ["hub", "peer-a", "rogue"]
            .iter()
            .map(|h| {
                let d = root.path().join(h);
                std::fs::create_dir_all(&d).unwrap();
                crate::identity::init_identity(&d, h).unwrap()
            })
            .collect();
        let (hub_id, peer_id, rogue_id) = (&ids[0], &ids[1], &ids[2]);
        let cert = String::from_utf8(peer_id.cert_pem.clone()).unwrap();
        let rogue = String::from_utf8(rogue_id.cert_pem.clone()).unwrap();

        let key = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\n-----END PUBLIC KEY-----\n";
        let bad = [
            ("a second certificate", format!("{cert}{rogue}")),
            ("a public key section", format!("{cert}{key}")),
            ("a leading key section", format!("{key}{cert}")),
            ("trailing text", format!("{cert}junk\n")),
            ("leading text", format!("hello\n{cert}")),
            ("an empty text", "   \n".to_string()),
        ];
        for (what, text) in &bad {
            let err = pem_cert_der(text.as_bytes()).unwrap_err().to_string();
            assert!(err.contains("exactly one PEM CERTIFICATE"), "{what}: {err}");
            let mut b = peer_id.public_bundle("");
            b.cert = text.clone();
            assert!(link_peer(&b).is_err(), "{what}: link_peer must refuse it");
            assert!(b.validate().is_err(), "{what}: validate must refuse it");
            let Err(err) = router_plan(&RouterSpec {
                dir: root.path(),
                id: hub_id,
                peers: std::slice::from_ref(&b),
                listen: Some("0.0.0.0:7422"),
                remote_ops: None,
            }) else {
                panic!("{what}: router_plan must refuse it");
            };
            assert!(err.to_string().contains("peer-a"), "{what}: {err}");
        }

        // Surrounding whitespace and CRLF line ends are fine; the stored PEM is
        // re-encoded from the DER, so it comes out canonical.
        assert_eq!(pem_cert_der(cert.as_bytes()).unwrap(), peer_id.cert_der);
        assert_eq!(cert_der_pem(&peer_id.cert_der), cert);
        let mut b = peer_id.public_bundle("");
        b.cert = format!("\n  {}  \n\n", cert.replace('\n', "\r\n"));
        let lp = link_peer(&b).expect("whitespace and CRLF are fine");
        assert_eq!(lp.cert_pem, cert);

        // Trailing DER bytes inside the one section are refused too.
        let mut der = peer_id.cert_der.clone();
        der.extend_from_slice(&[0x05, 0x00]);
        let err = pem_cert_der(cert_der_pem(&der).as_bytes()).unwrap_err();
        assert!(err.to_string().contains("follow the certificate"), "{err}");
    }
}
