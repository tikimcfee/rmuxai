//! Live peer-trust reload: the local `rmux/<host>/local/reload_trust` queryable.
//!
//! `agent bus trust`, `untrust` and `trust --renames` write `<bus_dir>/peers/*.json`
//! (the one source of truth) and then ask the running `agent-busd` to apply it, so
//! enrolling, renaming or revoking a peer never restarts the router and never drops
//! the links of peers the change doesn't touch.
//!
//! One reload runs at a time, and everything that can fail is checked before anything
//! changes: the peers are read, the router plan built (exactly as at startup, through
//! [`zconfig::router_plan`]), the TLS trust anchors prepared, and the data plane checks
//! the peers. Then, in order:
//!
//! 1. the access-control lists (first: Zenoh judges a declaration once, on arrival, so a
//!    newly trusted peer must never link while the old rules still refuse its keys);
//! 2. the TLS trust anchors (`zenoh_link_tls::install_trust_anchors`; the next handshake
//!    sees them, and a link registered from then on is checked against them);
//! 3. a leaf's hub endpoint (`Session::update_connect_endpoints`);
//! 4. the live TLS links: every link whose peer certificate no longer verifies against
//!    the anchors, every link of a peer whose rules changed (same key under a new name, or
//!    made one-way or ordinary again: it relinks under the new rules, and what it declared
//!    under the old ones goes) and every link dialed to a hub endpoint that was removed (so the
//!    new endpoint's connector takes over) is aborted;
//! 5. the data plane's trust and connections (`DpEndpoint::reload_peers`).

use std::collections::HashSet;
use std::path::PathBuf;

use agent_bus::dp::DpEndpoint;
use agent_bus::zconfig::{self, LinkPeer, RouterSpec};
use agent_bus::{Identity, ReloadTrustResponse, TrustedPeersResponse, load_peers, spki_sha256};
use tokio::sync::Mutex;

/// What the router runs with now: as the last plan (startup's or a reload's) named it.
pub(crate) struct Applied {
    /// All trusted peer host names currently applied by this router (matching
    /// `ReloadTrustResponse::trusted` and `rmux/<host>/local/trusted`).
    pub(crate) trusted: Vec<String>,
    pub(crate) linked: Vec<LinkPeer>,
    /// A leaf's connect endpoints (`tls/host:port`); empty on a hub.
    pub(crate) connect: Vec<String>,
}

/// What a reload needs from startup: the inputs `router_plan` was built from, the
/// open session, and the data plane (when it runs).
pub(crate) struct TrustReloader {
    pub(crate) dir: PathBuf,
    pub(crate) id: Identity,
    pub(crate) listen: Option<String>,
    pub(crate) remote_ops: Option<Vec<String>>,
    pub(crate) session: zenoh::Session,
    pub(crate) dp: Option<DpEndpoint>,
    pub(crate) dp_default_port: u16,
    /// Serializes reloads (the queryable task also answers one query at a time, but
    /// the state must never be read by one reload and written by another).
    pub(crate) applied: Mutex<Applied>,
}

impl TrustReloader {
    /// Returns the peer host names currently applied by this router, and which it holds to
    /// one way (serialized with any in-flight reload so callers never observe a partial
    /// state).
    pub(crate) async fn trusted(&self) -> TrustedPeersResponse {
        let applied = self.applied.lock().await;
        TrustedPeersResponse {
            trusted: applied.trusted.clone(),
            one_way: one_way_hosts(&applied.linked),
        }
    }

    /// Reads the trusted peers again and applies them to every subsystem.
    pub(crate) async fn reload(&self) -> anyhow::Result<ReloadTrustResponse> {
        let mut applied = self.applied.lock().await;

        // Check everything; nothing has changed yet if any of this fails.
        if self.session.is_closed() {
            anyhow::bail!("the bus is shutting down");
        }
        let peers = load_peers(&self.dir)?;
        let plan = zconfig::router_plan(&RouterSpec {
            dir: &self.dir,
            id: &self.id,
            peers: &peers,
            listen: self.listen.as_deref(),
            remote_ops: self.remote_ops.as_deref(),
        })?;
        let anchors = zenoh_link_tls::prepare_trust_anchors(&plan.trust_pem)
            .map_err(|e| anyhow::anyhow!("TLS trust anchors: {e}"))?;
        if let Some(dp) = &self.dp {
            dp.check_peers(&peers)
                .map_err(|e| e.context("data plane trust"))?;
        }
        let relink = relink_keys(&applied.linked, &plan.linked)?;
        let removed = removed_endpoints(&applied.connect, &plan.connect);

        // Apply (see the module docs for the order).
        self.session
            .update_access_control(&plan.config)
            .map_err(|e| anyhow::anyhow!("updating access control: {e}"))?;
        zenoh_link_tls::install_trust_anchors(anchors);
        if self.listen.is_none() {
            self.session
                .update_connect_endpoints(&plan.config)
                .await
                .map_err(|e| anyhow::anyhow!("updating the hub endpoint: {e}"))?;
        }
        let aborted = zenoh_link_tls::abort_untrusted_links(|link| {
            link.endpoint_key.is_some_and(|ep| removed.contains(ep))
                || link
                    .peer_cert
                    .is_some_and(|der| spki_sha256(der).is_ok_and(|k| relink.contains(&k)))
        });
        // On a leaf, wake any endpoint parked in backoff (such as a hub re-keyed at
        // the same URL or a newly added hub whose first dial already backed off) and
        // reset only still-configured endpoints whose link was just aborted, without
        // passing newly added endpoints as closed (which would abort a healthy
        // in-flight `Dialing` handshake).
        let still_configured_aborted: Vec<String> = aborted
            .closed_endpoints
            .iter()
            .filter(|ep| !removed.contains(ep.as_str()))
            .cloned()
            .collect();
        if self.listen.is_none() {
            zenoh_link_tls::wake_endpoints(&still_configured_aborted);
        }
        let dp_closed = match &self.dp {
            Some(dp) => {
                dp.reload_peers(&peers, self.dp_default_port)
                    .map_err(|e| e.context("data plane trust"))?
                    .closed
            }
            None => 0,
        };

        let trusted: Vec<String> = peers.iter().map(|p| p.host.clone()).collect();
        let one_way = one_way_hosts(&plan.linked);
        *applied = Applied {
            trusted: trusted.clone(),
            linked: plan.linked,
            connect: plan.connect.clone(),
        };
        tracing::info!(
            trusted = %trusted.join(","),
            one_way = %one_way.join(","),
            connect = %plan.connect.join(","),
            tls_closed = aborted.closed,
            dp_closed,
            "trust reloaded"
        );
        Ok(ReloadTrustResponse {
            trusted,
            one_way,
            tls_closed: aborted.closed,
            dp_closed,
            connect: plan.connect,
        })
    }
}

fn one_way_hosts(linked: &[LinkPeer]) -> Vec<String> {
    linked
        .iter()
        .filter(|p| p.one_way)
        .map(|p| p.host.clone())
        .collect()
}

/// The keys (SPKI SHA-256, as bundles pin them) of peers trusted before whose access rules
/// now differ: another name, or one-way or not. Their links close so they come back under
/// the new rules. Zenoh judges a declaration once, on arrival: what the old rules refused is
/// sent again, and what they allowed (a one-way host's subscriptions) is judged again.
/// Compared by key, not certificate bytes: a peer that re-signed its certificate under the
/// same key (`agent bus reissue`) still links under its bundle, and must not count. Names
/// compare exactly, as the access rules (and the data plane) spell them: a change of case is
/// a rename too.
fn relink_keys(old: &[LinkPeer], new: &[LinkPeer]) -> anyhow::Result<HashSet<String>> {
    let key = |p: &LinkPeer| spki_sha256(&zconfig::pem_cert_der(p.cert_pem.as_bytes())?);
    let mut old_keys = Vec::with_capacity(old.len());
    for o in old {
        old_keys.push((key(o)?, o));
    }
    let mut relink = HashSet::new();
    for p in new {
        let k = key(p)?;
        if old_keys
            .iter()
            .any(|(ok, o)| *ok == k && (o.host != p.host || o.one_way != p.one_way))
        {
            relink.insert(k);
        }
    }
    Ok(relink)
}

/// The link-table endpoint keys (`host:port`) of the connect endpoints (`tls/host:port`) in
/// `old` but not in `new` (old and new swapped: the ones a reload adds).
fn removed_endpoints(old: &[String], new: &[String]) -> HashSet<String> {
    old.iter()
        .filter(|ep| !new.contains(ep))
        .map(|ep| ep.strip_prefix("tls/").unwrap_or(ep).to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(host: &str, cert: &str) -> LinkPeer {
        LinkPeer {
            host: host.into(),
            cn: host.into(),
            cert_pem: cert.into(),
            one_way: false,
        }
    }

    fn key_of(pem: &str) -> String {
        spki_sha256(&zconfig::pem_cert_der(pem.as_bytes()).unwrap()).unwrap()
    }

    #[test]
    fn renamed_peer_key_is_found_and_others_are_not() {
        let (a, b) = (test_cert("a"), test_cert("b"));
        let old = [peer("a", &a), peer("b", &b)];
        let new = [peer("a", &a), peer("b2", &b)];
        let relink = relink_keys(&old, &new).unwrap();
        assert_eq!(relink, HashSet::from([key_of(&b)]));
    }

    #[test]
    fn untrust_and_add_are_not_renames_but_a_case_change_is() {
        let (a, b, c) = (test_cert("a"), test_cert("b"), test_cert("c"));
        let old = [peer("a", &a), peer("b", &b)];
        let new = [peer("a", &a), peer("c", &c)];
        assert!(relink_keys(&old, &new).unwrap().is_empty());
        let new = [peer("A", &a), peer("b", &b)];
        assert_eq!(
            relink_keys(&old, &new).unwrap(),
            HashSet::from([key_of(&a)])
        );
    }

    #[test]
    fn a_peer_made_one_way_or_ordinary_again_relinks() {
        let (a, b) = (test_cert("a"), test_cert("b"));
        let two_way = [peer("a", &a), peer("b", &b)];
        let mut one_way = two_way.clone();
        one_way[1].one_way = true;
        let b_only = HashSet::from([key_of(&b)]);
        assert_eq!(relink_keys(&two_way, &one_way).unwrap(), b_only);
        assert_eq!(relink_keys(&one_way, &two_way).unwrap(), b_only);
        assert!(relink_keys(&one_way, &one_way).unwrap().is_empty());
        assert_eq!(one_way_hosts(&one_way), ["b"]);
    }

    #[test]
    fn removed_endpoints_are_link_table_keys() {
        let old = vec!["tls/10.0.0.1:7422".to_string()];
        let new = vec!["tls/10.0.0.2:7422".to_string()];
        assert_eq!(
            removed_endpoints(&old, &new),
            HashSet::from(["10.0.0.1:7422".to_string()])
        );
        assert!(removed_endpoints(&old, &old).is_empty());
    }

    fn test_cert(cn: &str) -> String {
        rcgen::generate_simple_self_signed(vec![cn.to_string()])
            .unwrap()
            .cert
            .pem()
    }
}
