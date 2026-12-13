//! A host's practice status (`agent practice status`, and `OP_PRACTICE`'s
//! `status` action for `--host`): one builder for both, read-only.

use std::path::Path;

use agent_bus::{PracticeRepoOverlay, PracticeStaleAgent, PracticeStatus};
use agent_practice::materialize::{OverlayVerSource, load_applied_manifest, repo_overlay_statuses};
use agent_practice::snapshot::{load_active, load_host_config};

use super::agent_service::{AGENT_STATUS_ENDED, AgentService};

/// Builds the practice status of the host whose data directory is `data_dir`
/// from its host config, active snapshot and applied.json; `stale_agents`
/// comes from [`AgentService::practice_stale_agents`] (empty when there is
/// no service to ask).
pub fn practice_status_report(
    data_dir: &Path,
    host: &str,
    stale_agents: Vec<PracticeStaleAgent>,
) -> anyhow::Result<PracticeStatus> {
    let hcfg = load_host_config(data_dir)?;
    let active = load_active(data_dir)?;
    let applied = load_applied_manifest(data_dir);

    let active_ver = active.as_ref().map_or(0, |a| a.meta.practice_ver);
    let applied_ver = applied.as_ref().map_or(0, |m| m.practice_ver);
    let repo_overlays = applied
        .as_ref()
        .map(|m| repo_overlay_statuses(m, active_ver))
        .unwrap_or_default()
        .into_iter()
        .map(|o| PracticeRepoOverlay {
            root: o.root,
            practice_ver: o.practice_ver,
            ver_source: match o.ver_source {
                OverlayVerSource::Applied => "applied",
                OverlayVerSource::Header => "header",
                OverlayVerSource::Unknown => "unknown",
            }
            .to_string(),
            stale: o.stale,
            missing: o.missing,
            parent_missing: o.parent_missing,
        })
        .collect();
    Ok(PracticeStatus {
        host: host.to_string(),
        source: hcfg.source,
        store_id: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.store_id.clone()),
        active_ver,
        active_sha: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.short_sha().to_string()),
        git_rev: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.git_rev.clone()),
        applied_ver,
        drift: active_ver > 0 && applied_ver != active_ver,
        harnesses: applied.map(|m| m.harnesses).unwrap_or_default(),
        stale_agents,
        repo_overlays,
    })
}

impl AgentService {
    /// This host's agents on an older practice revision or CLI than the
    /// active snapshot and installed harness ([`AgentService::agent_staleness`]).
    /// Agents whose record or status can't be read are left out.
    pub fn practice_stale_agents(&self) -> Vec<PracticeStaleAgent> {
        let Ok(agents) = self.storage().list_agents() else {
            return Vec::new();
        };
        agents
            .into_iter()
            .filter_map(|a| {
                let is_ended = self
                    .status_info(&a.name)
                    .ok()
                    .is_some_and(|i| i.status == AGENT_STATUS_ENDED);
                let st = self.agent_staleness(&a, is_ended);
                (st.practice_stale || st.cli_stale).then_some(PracticeStaleAgent {
                    name: a.name,
                    backend: a.backend,
                    practice_ver: st.practice_ver,
                    practice_stale: st.practice_stale,
                    cli_version: st.cli_version,
                    cli_stale: st.cli_stale,
                })
            })
            .collect()
    }

    /// This host's practice status, as `agent practice status` shows it.
    pub fn practice_status(&self) -> anyhow::Result<PracticeStatus> {
        let dir = self.data_dir();
        if dir.is_empty() {
            anyhow::bail!("this host has no practice data directory");
        }
        practice_status_report(
            Path::new(&dir),
            &self.cfg.host,
            self.practice_stale_agents(),
        )
    }
}
