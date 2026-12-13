//! A host's practice status (`agent practice status`, and `OP_PRACTICE`'s
//! `status` action for `--host`): one builder for both, read-only.

use std::path::Path;

use agent_bus::{PracticeStaleAgent, PracticeStatus};
use agent_practice::materialize::{
    applied_matches_meta, inspect_detected_harnesses, load_applied_manifest,
};
use agent_practice::snapshot::{load_active, load_host_config};

use super::agent_service::{AGENT_STATUS_ENDED, AgentService};

/// Builds the practice status of the host whose data directory is `data_dir`
/// from its host config, active snapshot, and applied state; `stale_agents`
/// comes from [`AgentService::practice_stale_agents`] (empty when there is
/// no service to ask). When `disk_env` (`(home, claude_config_dir)`) is
/// provided and an active snapshot exists, detected harnesses (`claude`, `agy`)
/// are inspected directly on disk so deleted files or newly installed harnesses
/// immediately surface as drift.
pub fn practice_status_report(
    data_dir: &Path,
    host: &str,
    stale_agents: Vec<PracticeStaleAgent>,
    disk_env: Option<(&Path, Option<&Path>)>,
) -> anyhow::Result<PracticeStatus> {
    let hcfg = load_host_config(data_dir)?;
    let active = load_active(data_dir)?;
    let applied = load_applied_manifest(data_dir);

    let active_ver = active.as_ref().map_or(0, |a| a.meta.practice_ver);
    let mut applied_ver = applied.as_ref().map_or(0, |m| m.practice_ver);
    let mut harnesses = applied
        .as_ref()
        .map(|m| m.harnesses.clone())
        .unwrap_or_default();
    let mut drift = active.as_ref().is_some_and(|a| {
        applied
            .as_ref()
            .is_none_or(|m| !applied_matches_meta(m, &a.meta))
    });

    if let (Some(active), Some((home, claude_dir))) = (active.as_ref(), disk_env) {
        let disk = inspect_detected_harnesses(active, home, claude_dir);
        if !disk.is_empty() {
            let mut merged = disk.clone();
            if let Some(aider_ver) = harnesses.get("aider").copied() {
                merged.insert("aider".to_string(), aider_ver);
            }
            let all_match = disk.values().all(|&v| v == active_ver);
            drift = !all_match;
            applied_ver = if all_match {
                active_ver
            } else {
                disk.values().copied().max().unwrap_or(0)
            };
            harnesses = merged;
        }
    }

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
        drift,
        harnesses,
        stale_agents,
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
            None,
        )
    }
}
