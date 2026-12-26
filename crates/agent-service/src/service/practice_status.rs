//! A host's practice status (`agent practice status`, and `OP_PRACTICE`'s
//! `status` action for `--host`): one builder for both, read-only, plus
//! honest live-session practice refresh when global rules are materialized or
//! reloaded.

use std::path::Path;

use agent_base::gostd::{filepath, os as goos};
use agent_bus::{PracticeStaleAgent, PracticeStatus};
use agent_practice::materialize::{
    MANAGED_MARKER, applied_matches_meta, inspect_detected_harnesses, is_harness_applied_at,
    load_applied_manifest,
};
use agent_practice::snapshot::{ActivePractice, load_active, load_host_config};
use agent_store::Agent;

use super::agent_service::{AGENT_STATUS_ENDED, AgentService};
use super::status::{STATE_KEY_PRACTICE_SHA, STATE_KEY_PRACTICE_VER, STATE_KEY_ROLE};

/// Heading of the pre-practice built-in fallback rules in `how_to_work.md`.
/// Sessions carrying it in their per-agent briefing predate the Practice Store
/// and need a restart rather than an in-place version bump.
const BUILTIN_HOW_TO_WORK_HEADING: &str = "## How to work here";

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
            let all_match = disk.values().all(|&v| v == active_ver);
            drift = !all_match;
            applied_ver = if all_match {
                active_ver
            } else {
                disk.values().copied().max().unwrap_or(0)
            };
            harnesses = disk;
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

/// Checks whether a per-agent briefing file (`instructions.md` or `AGENTS.md`)
/// contains static rules or a different store's snapshot that cannot be updated
/// merely by reloading the harness's global materialized rules file.
fn briefing_blocks_live_refresh(content: &str, expected_store_id: &str) -> bool {
    if content.contains(MANAGED_MARKER) || content.contains(BUILTIN_HOW_TO_WORK_HEADING) {
        return true;
    }
    if let Some(line) = content
        .lines()
        .find(|l| l.starts_with("Practice snapshot: "))
        && let Some(rest) = line.strip_prefix("Practice snapshot: ")
        && let Some(store_id) = rest.split_whitespace().next()
        && !store_id.is_empty()
        && store_id != expected_store_id
    {
        return true;
    }
    false
}

/// Replaces the `Practice snapshot: ...` line in `content` with `new_banner`,
/// preserving every other line (including `Assigned work` and `start_here.md`).
/// Returns `Some(updated)` only if the content actually changed.
fn replace_practice_banner(content: &str, new_banner: &str) -> Option<String> {
    let mut changed = false;
    let had_trailing_nl = content.ends_with('\n');
    let mut out_lines: Vec<&str> = Vec::new();
    for line in content.lines() {
        if line.starts_with("Practice snapshot: ") {
            if line != new_banner {
                changed = true;
            }
            out_lines.push(new_banner);
        } else {
            out_lines.push(line);
        }
    }
    if !changed {
        return None;
    }
    let mut out = out_lines.join("\n");
    if had_trailing_nl {
        out.push('\n');
    }
    Some(out)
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

    /// Refreshes recorded practice metadata (and per-agent `Practice snapshot:`
    /// banner on disk) for live sessions on harnesses that genuinely reload
    /// global rules from disk (`agy` via its plugin `rules/AGENTS.md` and
    /// `--add-dir` `AGENTS.md`) right after `agent practice apply` materializes
    /// `active`.
    ///
    /// Strictly honest: skips ended sessions, harnesses not applied on disk at
    /// `active`, sessions with a baked `--role` overlay, inline global rules
    /// (`MANAGED_MARKER`), or pre-practice built-in rules (`## How to work
    /// here`), and never touches `_cli_version` so genuine CLI staleness stays
    /// flagged. Returns the names of refreshed agents.
    pub fn refresh_live_practice_agents(
        &self,
        active: &ActivePractice,
        applied_harnesses: &[String],
    ) -> Vec<String> {
        let target_ver = active.meta.practice_ver;
        if target_ver == 0 || !applied_harnesses.iter().any(|h| h == "agy") {
            return Vec::new();
        }
        let home = self.effective_home();
        let claude_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
            .filter(|s| !s.is_empty())
            .map(std::path::PathBuf::from);
        if !is_harness_applied_at("agy", active, &home, claude_dir.as_deref()) {
            return Vec::new();
        }
        let Ok(agents) = self.storage().list_agents() else {
            return Vec::new();
        };
        let short_sha = active.meta.short_sha();
        let new_banner = format!(
            "Practice snapshot: {} v{} ({}).",
            active.meta.store_id, target_ver, short_sha
        );
        let mut refreshed = Vec::new();
        for a in agents {
            if a.backend != "agy" {
                continue;
            }
            let is_ended = self
                .status_info(&a.name)
                .ok()
                .is_some_and(|i| i.status == AGENT_STATUS_ENDED);
            if is_ended {
                continue;
            }
            if !self.state_value(&a.name, STATE_KEY_ROLE).is_empty() {
                continue;
            }
            let cur_ver = self
                .state_value(&a.name, STATE_KEY_PRACTICE_VER)
                .parse::<u64>()
                .unwrap_or(0);
            let cur_sha = self.state_value(&a.name, STATE_KEY_PRACTICE_SHA);
            if cur_ver == target_ver && cur_sha == short_sha {
                continue;
            }
            let agent_dir = self.cfg.agent_dir(&a.name);
            let inst_path = filepath::join(&[agent_dir.as_str(), "instructions.md"]);
            let agents_md_path = filepath::join(&[agent_dir.as_str(), "AGENTS.md"]);
            let inst_text = std::fs::read_to_string(&inst_path).ok();
            let agents_md_text = std::fs::read_to_string(&agents_md_path).ok();

            if inst_text
                .as_deref()
                .is_some_and(|t| briefing_blocks_live_refresh(t, &active.meta.store_id))
                || agents_md_text
                    .as_deref()
                    .is_some_and(|t| briefing_blocks_live_refresh(t, &active.meta.store_id))
            {
                continue;
            }
            // Update per-agent banner files in place (preserving Assigned work,
            // skill text, and start_here.md) before stamping SQLite state.
            if let Some(text) = inst_text.as_deref()
                && let Some(updated) = replace_practice_banner(text, &new_banner)
                && goos::write_file(&inst_path, updated.as_bytes(), 0o600).is_err()
            {
                continue;
            }
            if let Some(text) = agents_md_text.as_deref()
                && let Some(updated) = replace_practice_banner(text, &new_banner)
                && goos::write_file(&agents_md_path, updated.as_bytes(), 0o600).is_err()
            {
                continue;
            }
            if self
                .set_state(&a.name, STATE_KEY_PRACTICE_VER, &target_ver.to_string())
                .is_ok()
            {
                let _ = self.set_state(&a.name, STATE_KEY_PRACTICE_SHA, short_sha);
                refreshed.push(a.name);
            }
        }
        refreshed.sort();
        refreshed
    }

    /// Updates recorded practice version for a `claude` session that just
    /// completed `/compact` (`SessionStart` with `source == "compact"`), when
    /// `~/.claude/CLAUDE.md` on disk already matches the host's active snapshot
    /// and the session has no static inline rules or `--role` overlay baked
    /// into its launch `--append-system-prompt`.
    pub(crate) fn refresh_compacted_claude_practice(&self, agent: &Agent) {
        if agent.backend != "claude" {
            return;
        }
        if !self.state_value(&agent.name, STATE_KEY_ROLE).is_empty() {
            return;
        }
        let Some(active) = self.load_active_practice() else {
            return;
        };
        let target_ver = active.meta.practice_ver;
        if target_ver == 0 {
            return;
        }
        let short_sha = active.meta.short_sha();
        let cur_ver = self
            .state_value(&agent.name, STATE_KEY_PRACTICE_VER)
            .parse::<u64>()
            .unwrap_or(0);
        let cur_sha = self.state_value(&agent.name, STATE_KEY_PRACTICE_SHA);
        if cur_ver == target_ver && cur_sha == short_sha {
            return;
        }
        let home = self.effective_home();
        let claude_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
            .filter(|s| !s.is_empty())
            .map(std::path::PathBuf::from);
        if !is_harness_applied_at("claude", &active, &home, claude_dir.as_deref()) {
            return;
        }
        let agent_dir = self.cfg.agent_dir(&agent.name);
        let inst_path = filepath::join(&[agent_dir.as_str(), "instructions.md"]);
        if let Ok(text) = std::fs::read_to_string(&inst_path)
            && briefing_blocks_live_refresh(&text, &active.meta.store_id)
        {
            return;
        }
        if self
            .set_state(&agent.name, STATE_KEY_PRACTICE_VER, &target_ver.to_string())
            .is_ok()
        {
            let _ = self.set_state(&agent.name, STATE_KEY_PRACTICE_SHA, short_sha);
        }
    }
}
