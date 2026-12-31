//! Client helpers for the fleet task & decision bus op (`OP_TASKS`, `docs/TASKS.md` section 4).
//!
//! Store discovery uses a Zenoh liveliness get on `rmux/*/serves/tasks` bounded by
//! [`FLEET_TIMEOUT`] (the same deadline `index_hosts` uses — zero polling; a peer that
//! never answers is capped by the deadline while live routes finish immediately).

use agent_base::gostd::strconv::quote;

use crate::client::{Conn, FLEET_TIMEOUT, RpcClient, clean_json, is_no_responders};
use crate::contract::{
    OP_TASKS, TaskAction, TaskReply, TaskRequest, TaskStoreInfo, TaskWhereReply, host_of_key,
    is_valid_name, subject_serves,
};
use crate::runtime::Context;

/// Returns every host whose bus currently holds `rmux/<host>/serves/tasks`
/// (a liveliness get: zero polling, and a host that drops off loses its
/// token), sorted and deduplicated.
///
/// Uses [`FLEET_TIMEOUT`] (the same bounded deadline `index_hosts` uses):
/// the get completes as soon as every live route answers, and the deadline
/// only bounds a half-open link or unresponsive peer.
pub fn task_store_hosts(nc: &Conn) -> anyhow::Result<Vec<String>> {
    task_store_hosts_ctx(nc, &Context::background())
}

/// Like [`task_store_hosts`], cancellable through `ctx` (e.g. `control.sock`
/// shutdown or client disconnect).
pub fn task_store_hosts_ctx(nc: &Conn, ctx: &Context) -> anyhow::Result<Vec<String>> {
    // Bounded by FLEET_TIMEOUT (same deadline as index_hosts) so an
    // unresponsive peer or half-open link cannot hang discovery.
    let keys = nc.alive_now_ctx(ctx, &subject_serves("*", OP_TASKS), FLEET_TIMEOUT)?;
    let what = format!("serves/{OP_TASKS}");
    let mut hosts: Vec<String> = keys
        .iter()
        .map(|k| host_of_key(k, &what).to_string())
        .filter(|h| !h.is_empty())
        .collect();
    hosts.sort();
    hosts.dedup();
    Ok(hosts)
}

/// Extracts the `<origin_host>` prefix from a `<host>-t<seq>` item ID
/// (splitting from the right so hyphenated hostnames parse).
fn id_host_prefix(id: &str) -> Option<&str> {
    if let Some((host, seq)) = id.rsplit_once("-t")
        && is_valid_name(host)
        && !seq.is_empty()
        && seq.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(host);
    }
    None
}

/// Wraps a `NoRespondersError` on `OP_TASKS` with actionable recovery advice
/// while preserving [`crate::NoRespondersError`] in the error chain so
/// [`is_no_responders`] still matches.
fn wrap_tasks_no_responders(err: anyhow::Error, host: &str) -> anyhow::Error {
    if is_no_responders(&err) {
        err.context(format!(
            "host {} did not answer {OP_TASKS}: enable its task store role (`agent bus start --task-store on` or `agent bus restart --task-store on`), and if its saved bus/settings.json predates {OP_TASKS}, run `agent bus restart --remote-ops ...` including {OP_TASKS}",
            quote(host)
        ))
    } else {
        err
    }
}

impl RpcClient {
    /// Returns every host currently advertising `rmux/<host>/serves/tasks`
    /// (see [`task_store_hosts`]).
    pub fn task_store_hosts(&self) -> anyhow::Result<Vec<String>> {
        task_store_hosts(&self.nc)
    }

    /// Sends an `OP_TASKS` request directly to `host`, sanitizing remote text
    /// in the reply. If `host` is not serving `tasks`, returns an error that
    /// preserves [`crate::NoRespondersError`] and names `bus/settings.json` and
    /// `agent bus restart --remote-ops ...`.
    pub fn tasks(&self, ctx: &Context, host: &str, req: &TaskRequest) -> anyhow::Result<TaskReply> {
        let payload = req
            .to_json_vec()
            .map_err(|e| anyhow::anyhow!("encoding {OP_TASKS} request: {e}"))?;
        let mut raw: serde_json::Value = self
            .call_bytes_allow_null(ctx, host, OP_TASKS, payload)
            .map_err(|e| wrap_tasks_no_responders(e, host))?;
        clean_json(&mut raw);
        TaskReply::from_json_value(raw).map_err(|e| {
            anyhow::anyhow!("malformed {OP_TASKS} reply from host {}: {e}", quote(host))
        })
    }

    /// Calls `OP_TASKS` on `store` (or discovers the sole host advertising
    /// `rmux/*/serves/tasks` when `store` is `None` or empty).
    ///
    /// Fails clearly when:
    /// - no host currently advertises `serves/tasks`;
    /// - more than one host advertises `serves/tasks` and `store` was not named;
    /// - the target host does not answer `OP_TASKS` (preserving
    ///   [`crate::NoRespondersError`] and naming `bus/settings.json` and
    ///   `agent bus restart --remote-ops ...`).
    pub fn call_tasks(
        &self,
        ctx: &Context,
        store: Option<&str>,
        req: &TaskRequest,
    ) -> anyhow::Result<TaskReply> {
        let target = match store.map(str::trim).filter(|s| !s.is_empty()) {
            Some(host) => host.to_string(),
            None => {
                let hosts = task_store_hosts_ctx(&self.nc, ctx)?;
                match hosts.as_slice() {
                    [] => anyhow::bail!(
                        "no host currently advertises serves/{OP_TASKS}: start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`) and ensure its bus/settings.json includes {OP_TASKS}"
                    ),
                    [only] => only.clone(),
                    many => anyhow::bail!(
                        "more than one host advertises serves/{OP_TASKS} ({}): pass --store <host> to pick one",
                        many.join(", ")
                    ),
                }
            }
        };
        self.tasks(ctx, &target, req)
    }

    /// Queries `host`'s store metadata (`OP_TASKS { action: "info" }`) bounded
    /// by [`FLEET_TIMEOUT`].
    pub fn task_store_info(&self, ctx: &Context, host: &str) -> anyhow::Result<TaskStoreInfo> {
        let client = self.with_fleet_timeout();
        match client.tasks(ctx, host, &TaskRequest::new(TaskAction::Info))? {
            TaskReply::Info(info) => Ok(info),
            other => anyhow::bail!(
                "unexpected {OP_TASKS} info reply from host {}: {other:?}",
                quote(host)
            ),
        }
    }

    /// Queries whether `host` holds task `id` (`OP_TASKS { action: "where" }`),
    /// bounded by [`FLEET_TIMEOUT`].
    pub fn task_store_where(
        &self,
        ctx: &Context,
        host: &str,
        id: &str,
    ) -> anyhow::Result<TaskWhereReply> {
        let client = self.with_fleet_timeout();
        match client.tasks(
            ctx,
            host,
            &TaskRequest::new(TaskAction::Where { id: id.to_string() }),
        )? {
            TaskReply::Where(w) => Ok(w),
            other => anyhow::bail!(
                "unexpected {OP_TASKS} where reply from host {}: {other:?}",
                quote(host)
            ),
        }
    }

    /// Resolves which active task store holds `id` without assuming its ID
    /// prefix equals the serving hostname (`docs/TASKS.md` section 2):
    ///
    /// - With one store, routes directly to it (zero extra RPCs).
    /// - With multiple stores, queries `info` on each store (bounded by
    ///   [`FLEET_TIMEOUT`]) to match `id`'s host prefix against
    ///   `task_meta.prefixes`; if zero or multiple stores match the prefix
    ///   (or `id` has no host prefix), falls back to `where` to locate the
    ///   store that holds `id`.
    pub fn resolve_task_store_for_id(
        &self,
        ctx: &Context,
        id: &str,
        stores: Option<&[String]>,
    ) -> anyhow::Result<String> {
        let discovered;
        let hosts: &[String] = match stores {
            Some(list) => list,
            None => {
                discovered = task_store_hosts_ctx(&self.nc, ctx)?;
                &discovered
            }
        };
        match hosts {
            [] => anyhow::bail!(
                "no host currently advertises serves/{OP_TASKS}: start a task store (`agent bus start --task-store on` or `agent bus restart --task-store on`) and ensure its bus/settings.json includes {OP_TASKS}"
            ),
            [only] => Ok(only.clone()),
            many => {
                let mut prefix_matches = Vec::new();
                if let Some(prefix) = id_host_prefix(id) {
                    for host in many {
                        if let Ok(info) = self.task_store_info(ctx, host)
                            && info.prefixes.iter().any(|p| p.eq_ignore_ascii_case(prefix))
                        {
                            prefix_matches.push(host.clone());
                        }
                    }
                }
                if prefix_matches.len() == 1 {
                    return Ok(prefix_matches.remove(0));
                }
                let candidates: &[String] = if prefix_matches.is_empty() {
                    many
                } else {
                    &prefix_matches
                };
                let mut found_on = Vec::new();
                for host in candidates {
                    if let Ok(w) = self.task_store_where(ctx, host, id)
                        && w.found
                    {
                        found_on.push(host.clone());
                    }
                }
                match found_on.as_slice() {
                    [only] => Ok(only.clone()),
                    [] => anyhow::bail!(
                        "no task store holds {} (checked: {})",
                        quote(id),
                        many.join(", ")
                    ),
                    ambiguous => anyhow::bail!(
                        "task {} found on multiple stores ({}): pass --store <host> to pick one",
                        quote(id),
                        ambiguous.join(", ")
                    ),
                }
            }
        }
    }
}
