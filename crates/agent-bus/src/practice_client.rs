//! Client helpers for centralized Practice Store bus sync (`OP_PRACTICE`).
//!
//! Store discovery uses a Zenoh liveliness get on `rmux/*/serves/practice`
//! bounded by [`FLEET_TIMEOUT`] (zero polling; a host that stops or drops off
//! loses its token immediately).

use agent_base::gostd::strconv::quote;

use crate::client::{Conn, FLEET_TIMEOUT, RpcClient, clean_json, is_no_responders};
use crate::contract::{
    OP_PRACTICE, PracticeBundle, PracticeMeta, PracticeReply, PracticeRequest, PracticeStatus,
    SERVES_PRACTICE_VIEW, SERVES_ROSTER_VIEW, host_of_key, subject_serves,
};
use crate::runtime::Context;

/// Returns every host whose bus currently holds `rmux/<host>/serves/practice`,
/// sorted and deduplicated.
pub fn practice_store_hosts(nc: &Conn) -> anyhow::Result<Vec<String>> {
    let keys = nc.alive_now(&subject_serves("*", OP_PRACTICE), FLEET_TIMEOUT)?;
    let what = format!("serves/{OP_PRACTICE}");
    let mut hosts: Vec<String> = keys
        .iter()
        .map(|k| host_of_key(k, &what).to_string())
        .filter(|h| !h.is_empty())
        .collect();
    hosts.sort();
    hosts.dedup();
    Ok(hosts)
}

/// Returns every host whose bus currently holds
/// `rmux/<host>/serves/practice-view` (i.e., store hosts running a binary that
/// supports `Slice::Practice` on `OP_MANAGE`), sorted and deduplicated.
pub fn practice_view_hosts(nc: &Conn) -> anyhow::Result<Vec<String>> {
    let keys = nc.alive_now(&subject_serves("*", SERVES_PRACTICE_VIEW), FLEET_TIMEOUT)?;
    let what = format!("serves/{SERVES_PRACTICE_VIEW}");
    let mut hosts: Vec<String> = keys
        .iter()
        .map(|k| host_of_key(k, &what).to_string())
        .filter(|h| !h.is_empty())
        .collect();
    hosts.sort();
    hosts.dedup();
    Ok(hosts)
}

/// Returns every host whose bus currently holds
/// `rmux/<host>/serves/roster-view` (i.e., hosts running a binary that
/// supports `Slice::Roster` on `OP_MANAGE`), sorted and deduplicated.
pub fn roster_view_hosts(nc: &Conn) -> anyhow::Result<Vec<String>> {
    let keys = nc.alive_now(&subject_serves("*", SERVES_ROSTER_VIEW), FLEET_TIMEOUT)?;
    let what = format!("serves/{SERVES_ROSTER_VIEW}");
    let mut hosts: Vec<String> = keys
        .iter()
        .map(|k| host_of_key(k, &what).to_string())
        .filter(|h| !h.is_empty())
        .collect();
    hosts.sort();
    hosts.dedup();
    Ok(hosts)
}

fn wrap_practice_no_responders(err: anyhow::Error, host: &str) -> anyhow::Error {
    if is_no_responders(&err) {
        err.context(format!(
            "host {} did not answer {OP_PRACTICE}: configure its practice store (`agent practice set-source <dir>`) and ensure its bus serves {OP_PRACTICE} (`agent bus restart`)",
            quote(host)
        ))
    } else {
        err
    }
}

impl RpcClient {
    /// Returns every host currently advertising `rmux/<host>/serves/practice`.
    pub fn practice_store_hosts(&self) -> anyhow::Result<Vec<String>> {
        practice_store_hosts(&self.nc)
    }

    /// Sends an `OP_PRACTICE` request directly to `host`, sanitizing remote
    /// text fields in the reply.
    pub fn practice(
        &self,
        ctx: &Context,
        host: &str,
        req: &PracticeRequest,
    ) -> anyhow::Result<PracticeReply> {
        let mut raw: serde_json::Value = self
            .call(ctx, host, OP_PRACTICE, req)
            .map_err(|e| wrap_practice_no_responders(e, host))?;
        clean_json(&mut raw);
        serde_json::from_value(raw).map_err(|e| {
            anyhow::anyhow!(
                "malformed {OP_PRACTICE} reply from host {}: {e}",
                quote(host)
            )
        })
    }

    /// Resolves the target practice store host (using `store` when provided, or
    /// discovering the sole host advertising `serves/practice`) and executes `req`.
    pub fn call_practice(
        &self,
        ctx: &Context,
        store: Option<&str>,
        req: &PracticeRequest,
    ) -> anyhow::Result<(String, PracticeReply)> {
        let target = match store.map(str::trim).filter(|s| !s.is_empty()) {
            Some(host) => host.to_string(),
            None => {
                let hosts = self.practice_store_hosts()?;
                match hosts.as_slice() {
                    [] => anyhow::bail!(
                        "no host currently advertises serves/{OP_PRACTICE}: configure a store host (`agent practice set-source <dir>`) and restart its bus with {OP_PRACTICE} in --remote-ops"
                    ),
                    [only] => only.clone(),
                    many => anyhow::bail!(
                        "more than one host advertises serves/{OP_PRACTICE} ({}): pass --from <host> to pick one",
                        many.join(", ")
                    ),
                }
            }
        };
        let reply = self.practice(ctx, &target, req)?;
        Ok((target, reply))
    }

    /// Convenience helper fetching active practice metadata from `host`.
    pub fn practice_meta(&self, ctx: &Context, host: &str) -> anyhow::Result<Option<PracticeMeta>> {
        match self.practice(ctx, host, &PracticeRequest::meta())? {
            PracticeReply::Meta(meta) => Ok(meta),
            other => anyhow::bail!(
                "unexpected {OP_PRACTICE} meta reply from host {}: {other:?}",
                quote(host)
            ),
        }
    }

    /// Convenience helper fetching the full immutable practice snapshot bundle from `host`.
    pub fn practice_bundle(
        &self,
        ctx: &Context,
        host: &str,
        expected_ver: u64,
    ) -> anyhow::Result<PracticeBundle> {
        match self.practice(ctx, host, &PracticeRequest::bundle(expected_ver))? {
            PracticeReply::Bundle(bundle) => Ok(bundle),
            other => anyhow::bail!(
                "unexpected {OP_PRACTICE} bundle reply from host {}: {other:?}",
                quote(host)
            ),
        }
    }

    /// Asks `host` for its practice status (`OP_PRACTICE`'s `status` action),
    /// every string in the answer sanitized and `host` set to the host asked.
    /// Every host whose `--remote-ops` allows `practice` answers it, store or
    /// leaf (`agent bus run` declares the queryable whenever `practice` is
    /// allowed; only snapshot reads need a store source). When `host` doesn't allow
    /// `practice` (its `--remote-ops`) or isn't linked, fails with
    /// [`crate::NoRespondersError`] or [`crate::TimeoutError`] (see
    /// [`crate::is_unanswered`]); a host whose `agent` predates the action
    /// answers with a [`crate::RemoteError`] (its request decode failure).
    pub fn practice_status(&self, ctx: &Context, host: &str) -> anyhow::Result<PracticeStatus> {
        // Not `self.practice`: its no-responders hint is about store hosts.
        let mut raw: serde_json::Value =
            self.call(ctx, host, OP_PRACTICE, &PracticeRequest::status())?;
        clean_json(&mut raw);
        let reply: PracticeReply = serde_json::from_value(raw).map_err(|e| {
            anyhow::anyhow!(
                "malformed {OP_PRACTICE} status reply from host {}: {e}",
                quote(host)
            )
        })?;
        match reply {
            PracticeReply::Status(mut st) => {
                st.host = host.to_string();
                Ok(st)
            }
            other => anyhow::bail!(
                "unexpected {OP_PRACTICE} status reply from host {}: {other:?}",
                quote(host)
            ),
        }
    }
}
