//! Task store config handlers: registered checks, source checkouts, check script distribution, and alerts.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

use agent_base::config::{TaskCheckConfig, scripts_dir, validate_task_check_entry};
use agent_base::gostd::filepath;
use agent_bus::{
    CHANGED_TASKS, MAX_CHECK_SCRIPT_BYTES, TaskCheckScriptReply, TaskConfigReply,
    TaskConfigSetCheckRequest, TaskConfigSetSourceRequest, TaskRegisteredCheck, TaskReply,
};
use agent_source::Source as _;

use super::super::agent_service::AgentService;
use super::TaskCaller;
use super::wire::lookup_check;

impl AgentService {
    pub(super) fn effective_checks(&self) -> Result<BTreeMap<String, TaskCheckConfig>> {
        if let Some(stored) = self.storage.get_task_checks()? {
            let mut out = BTreeMap::new();
            for (source, entry) in stored {
                let cfg = TaskCheckConfig {
                    name: entry.name,
                    sha256: entry.sha256,
                };
                validate_task_check_entry(&source, &cfg)?;
                out.insert(source, cfg);
            }
            return Ok(out);
        }
        self.cfg.tasks.validate()?;
        Ok(self.cfg.tasks.checks.clone())
    }

    pub(super) fn effective_check_for_source(
        &self,
        source: &str,
    ) -> Result<Option<TaskCheckConfig>> {
        let trimmed = source.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let checks = self.effective_checks()?;
        Ok(lookup_check(&checks, trimmed).cloned())
    }

    pub(super) fn effective_sources(&self) -> Result<BTreeMap<String, String>> {
        Ok(self.storage.get_task_sources()?.unwrap_or_default())
    }

    pub(super) fn effective_source_dir(&self, source: &str) -> Result<Option<String>> {
        let trimmed = source.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let sources = self.effective_sources()?;
        Ok(sources
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(trimmed))
            .map(|(_, v)| v.clone()))
    }

    /// Opens the store host's registered checkout for `source` when present AND
    /// when it already has `revision` locally (so an unpushed remote worktree
    /// commit cleanly falls back to the verified caller's proof instead of
    /// failing with a missing git object).
    pub(super) fn open_store_source_containing(
        &self,
        source: &str,
        revision: &str,
    ) -> Result<Option<agent_source::LocalSource>> {
        let Some(dir) = self.effective_source_dir(source)? else {
            return Ok(None);
        };
        let Ok(src) = agent_source::open(std::path::Path::new(&dir)) else {
            return Ok(None);
        };
        if src.contains(revision, revision).unwrap_or(false) {
            Ok(Some(src))
        } else {
            Ok(None)
        }
    }

    pub(super) fn current_config_reply(&self) -> Result<TaskConfigReply> {
        let store_host = self.store_host()?;
        let checks = self
            .effective_checks()?
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    TaskRegisteredCheck {
                        name: v.name,
                        sha256: v.sha256,
                    },
                )
            })
            .collect();
        let sources = self.effective_sources()?;
        let install_watcher_status = self.storage.get_install_watcher_status()?;
        let land_scans = self.storage.get_land_scans()?;
        let land_urls = self.storage.get_land_urls()?;
        Ok(TaskConfigReply {
            store_host,
            checks,
            sources,
            install_watcher_status,
            land_scans,
            land_urls,
        })
    }

    /// Persists the store host's install watcher health status (`"running"` or
    /// `"stopped: <reason>"`) in `task_meta` so `task config show` can surface it.
    pub fn set_install_watcher_status(&self, status: &str) -> Result<()> {
        let store_host = self.store_host()?;
        self.storage
            .set_install_watcher_status(&store_host, status)?;
        self.publish_changed(agent_bus::CHANGED_TASKS);
        Ok(())
    }

    /// Lists persisted hub reconciler alert keys (`alert_key -> timestamp`).
    pub fn list_reconcile_alerts(&self) -> Result<BTreeMap<String, String>> {
        self.storage.list_reconcile_alerts()
    }

    /// Updates persisted hub reconciler alert keys (clears resolved keys,
    /// records newly alerted keys).
    pub fn sync_reconcile_alerts(
        &self,
        active_keys: &BTreeSet<String>,
        newly_alerted: &[String],
        now: agent_store::Time,
    ) -> Result<()> {
        self.storage
            .sync_reconcile_alerts(active_keys, newly_alerted, now)
    }

    pub(super) fn tasks_config_show(&self) -> Result<TaskReply> {
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    pub(super) fn tasks_config_check_script(&self, source: &str) -> Result<TaskReply> {
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        let store_host = self.store_host()?;
        let checks = self.effective_checks()?;
        let Some((canon_source, check)) =
            checks.iter().find(|(k, _)| k.eq_ignore_ascii_case(source))
        else {
            bail!(
                "no registered check for source {source:?} on {store_host} (register and pin one on {store_host} with `agent task config checks set {source} <name> --pin --promote <file>`)"
            );
        };
        let pinned_sha = check.sha256.trim().to_ascii_lowercase();
        if pinned_sha.is_empty() {
            bail!(
                "registered check {:?} for source {:?} on {store_host} is not pinned (pin it on {store_host} with `agent task config checks set {canon_source} {} --pin`)",
                check.name,
                canon_source,
                check.name,
            );
        }
        let Some(rec) = self.storage.get_script(&check.name)? else {
            bail!(
                "pinned check {:?} for source {:?} is not in {store_host}'s promoted scripts table (re-promote it on {store_host})",
                check.name,
                canon_source,
            );
        };
        let rec_sha = rec.sha256.trim().to_ascii_lowercase();
        if rec_sha != pinned_sha {
            let got_short: String = rec_sha.chars().take(12).collect();
            let want_short: String = pinned_sha.chars().take(12).collect();
            bail!(
                "promoted script {:?} on {store_host} (sha256 {got_short}) does not match pinned sha256 {want_short} for source {:?}; re-pin it on {store_host}",
                check.name,
                canon_source,
            );
        }
        if self.cfg.database_path.is_empty() {
            bail!("store host {store_host} has no data directory configured for promoted scripts");
        }
        let data_dir = filepath::dir(&self.cfg.database_path);
        let dir = scripts_dir(&data_dir);
        let script_path = filepath::join(&[dir.as_str(), &check.name]);
        let file = std::fs::File::open(&script_path).with_context(|| {
            format!(
                "opening promoted check script {:?} on {store_host} ({script_path})",
                check.name
            )
        })?;
        let meta = file.metadata().with_context(|| {
            format!(
                "reading metadata for promoted check script {:?} on {store_host}",
                check.name
            )
        })?;
        if !meta.is_file() {
            bail!(
                "promoted check script {:?} on {store_host} is not a regular file",
                check.name
            );
        }
        let mut bytes = Vec::new();
        file.take((MAX_CHECK_SCRIPT_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .with_context(|| {
                format!(
                    "reading promoted check script {:?} on {store_host}",
                    check.name
                )
            })?;
        if bytes.len() > MAX_CHECK_SCRIPT_BYTES {
            bail!(
                "promoted check script {:?} on {store_host} exceeds maximum size of {} bytes",
                check.name,
                MAX_CHECK_SCRIPT_BYTES
            );
        }
        let actual_sha: String = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if actual_sha != pinned_sha {
            let got_short = &actual_sha[..actual_sha.len().min(12)];
            let want_short = &pinned_sha[..pinned_sha.len().min(12)];
            bail!(
                "promoted check script {:?} on {store_host} changed on disk (sha256 {got_short} on disk, pinned {want_short}); re-promote it on {store_host}",
                check.name,
            );
        }
        Ok(TaskReply::CheckScript(TaskCheckScriptReply {
            store_host,
            source: canon_source.clone(),
            name: check.name.clone(),
            sha256: pinned_sha,
            content_base64: TaskCheckScriptReply::encode_content(&bytes),
        }))
    }

    pub(super) fn tasks_config_set_check(
        &self,
        caller: &TaskCaller,
        req: TaskConfigSetCheckRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config checks set")?;
        let source = req.source.trim();
        let script = req.script.trim();
        validate_task_check_entry(source, &TaskCheckConfig::by_name(script))?;
        let _ = self
            .storage
            .set_task_check(&store_host, source, script, req.pin)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    pub(super) fn tasks_config_rm_check(
        &self,
        caller: &TaskCaller,
        source: &str,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config checks rm")?;
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        self.storage.remove_task_check(&store_host, source)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    pub(super) fn tasks_config_set_source(
        &self,
        caller: &TaskCaller,
        req: TaskConfigSetSourceRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config sources set")?;
        let source = req.source.trim();
        let dir = req.dir.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        if dir.is_empty() || dir.chars().any(|c| c.is_control()) {
            bail!("invalid source checkout directory {dir:?}");
        }
        let dir_path = std::path::Path::new(dir);
        if !dir_path.is_absolute() {
            bail!("source checkout directory {dir:?} must be an absolute path");
        }
        if !dir_path.is_dir() {
            bail!("source checkout directory {dir:?} does not exist or is not a directory");
        }
        self.storage.set_task_source(&store_host, source, dir)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    pub(super) fn tasks_config_rm_source(
        &self,
        caller: &TaskCaller,
        source: &str,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config sources rm")?;
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        self.storage.remove_task_source(&store_host, source)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }
}
