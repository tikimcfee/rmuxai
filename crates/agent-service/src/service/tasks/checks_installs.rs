//! Check recording, batch child check propagation, host install recording, and install-skip notes.

use std::collections::BTreeMap;

use anyhow::{Context, Result, anyhow, bail};

use agent_bus::{
    BatchChildProof, BatchGreenedChild, BatchSkippedChild, CHANGED_TASKS, TaskCheckReply,
    TaskInstallSource, TaskRecordCheckRequest, TaskRecordInstallRequest, TaskReply, TaskState,
    validate_host,
};
use agent_source::Source as _;
use agent_store::task_items::{
    BatchChildGreenInput, RegisteredCheck, TaskCheckInput, TaskItemFilter, TaskItemRow,
};

use super::super::agent_service::AgentService;
use super::TaskCaller;
use super::wire::{
    head_ref_for_source, lookup_check, to_wire_item, validate_identity_text, validate_revision,
    validate_single_line_text, vouch_actor,
};

/// Propagates a passing parent batch check to eligible open child tasks.
struct BatchCheckPropagator<'a> {
    service: &'a AgentService,
    parent_id: &'a str,
    parent_source: String,
    parent_source_url: String,
    checked_rev: String,
    job_ref: String,
    job_host: &'a str,
    req: &'a TaskRecordCheckRequest,
    author: &'a str,
    proofs: BTreeMap<String, BatchChildProof>,
    store_src: Option<agent_source::LocalSource>,
}

impl<'a> BatchCheckPropagator<'a> {
    fn new(
        service: &'a AgentService,
        parent: &'a TaskItemRow,
        job_host: &'a str,
        req: &'a TaskRecordCheckRequest,
        author: &'a str,
    ) -> Result<Self> {
        let parent_source = parent.source.trim().to_string();
        let checked_rev = parent.check_rev.trim().to_string();
        let parent_detail = service.storage.get_task_detail(&parent.id)?;
        let parent_source_url = parent_detail
            .as_ref()
            .and_then(|d| head_ref_for_source(&d.refs, &parent_source))
            .map(|r| r.source_url.trim().to_string())
            .unwrap_or_default();

        let mut proofs: BTreeMap<String, BatchChildProof> = BTreeMap::new();
        for p in &req.batch_children {
            let cid = p.item_id.trim();
            if cid.is_empty() {
                continue;
            }
            if let Ok(validated_rev) = validate_revision(&p.revision) {
                proofs.insert(
                    cid.to_string(),
                    BatchChildProof {
                        item_id: cid.to_string(),
                        revision: validated_rev,
                        source_url: p.source_url.trim().to_string(),
                    },
                );
            }
        }

        let store_src = service
            .open_store_source_containing(&parent_source, &checked_rev)
            .ok()
            .flatten();

        Ok(Self {
            service,
            parent_id: &parent.id,
            parent_source,
            parent_source_url,
            checked_rev,
            job_ref: format!("{job_host}:{}", req.job_id),
            job_host,
            req,
            author,
            proofs,
            store_src,
        })
    }

    fn propagate(
        &self,
        children: Vec<TaskItemRow>,
    ) -> Result<(Vec<BatchGreenedChild>, Vec<BatchSkippedChild>)> {
        let mut batch_greened = Vec::new();
        let mut batch_skipped = Vec::new();
        // `list_task_items` without `all` leaves out closed children;
        // the store re-checks each one inside its write.
        for child in children {
            let child_source = child.source.trim();
            if child_source.is_empty() || !child_source.eq_ignore_ascii_case(&self.parent_source) {
                batch_skipped.push(BatchSkippedChild {
                    id: child.id,
                    reason: format!(
                        "source {:?} does not match parent source {:?}",
                        child_source, self.parent_source
                    ),
                });
                continue;
            }
            let Some(child_detail) = self.service.storage.get_task_detail(&child.id)? else {
                continue;
            };
            let Some(child_head) = head_ref_for_source(&child_detail.refs, &self.parent_source)
            else {
                batch_skipped.push(BatchSkippedChild {
                    id: child.id,
                    reason: format!("no head revision ref for source {:?}", self.parent_source),
                });
                continue;
            };
            let child_url = child_head.source_url.trim();
            if !self.parent_source_url.is_empty()
                && !child_url.is_empty()
                && !child_url.eq_ignore_ascii_case(&self.parent_source_url)
            {
                batch_skipped.push(BatchSkippedChild {
                    id: child.id,
                    reason: format!(
                        "head ref source URL {:?} does not match parent URL {:?}",
                        child_url, self.parent_source_url
                    ),
                });
                continue;
            }

            let short_child: String = child_head.revision.chars().take(12).collect();
            let short_parent: String = self.checked_rev.chars().take(12).collect();

            let verified_ancestor = if let Some(ref src) = self.store_src {
                match src.contains(&child_head.revision, &self.checked_rev) {
                    Ok(true) => Ok(true),
                    Ok(false) => Err(format!(
                        "head revision {short_child} is not an ancestor of checked revision {short_parent}"
                    )),
                    Err(e) => Err(format!(
                        "verifying ancestry of head revision {short_child} against {short_parent} on store checkout failed: {e:#}"
                    )),
                }
            } else {
                Ok(false)
            };

            let ancestor_ok = match verified_ancestor {
                Ok(true) => true,
                Err(reason) => {
                    batch_skipped.push(BatchSkippedChild {
                        id: child.id,
                        reason,
                    });
                    continue;
                }
                Ok(false) => self.proofs.get(&child.id).is_some_and(|p| {
                    p.revision.eq_ignore_ascii_case(&child_head.revision)
                        && (child_url.is_empty()
                            || p.source_url.is_empty()
                            || p.source_url.eq_ignore_ascii_case(child_url))
                }),
            };
            if !ancestor_ok {
                batch_skipped.push(BatchSkippedChild {
                    id: child.id,
                    reason: format!(
                        "head revision {short_child} is not verified as an ancestor of checked revision {short_parent}"
                    ),
                });
                continue;
            }

            match self
                .service
                .storage
                .record_batch_child_check(&BatchChildGreenInput {
                    child_id: child.id.clone(),
                    batch_parent: self.parent_id.to_string(),
                    batch_revision: self.checked_rev.clone(),
                    expected_source: self.parent_source.clone(),
                    expected_revision: child_head.revision.clone(),
                    job_ref: self.job_ref.clone(),
                    job_id: Some(self.req.job_id),
                    job_host: self.job_host.to_string(),
                    script: self.req.script.trim().to_string(),
                    promoted_script: self.req.promoted_script.trim().to_string(),
                    sha256: self.req.sha256.trim().to_string(),
                    author: self.author.to_string(),
                    extra_note: String::new(),
                })? {
                Ok(updated) => {
                    self.service.publish_changed_id(CHANGED_TASKS, &updated.id);
                    batch_greened.push(BatchGreenedChild {
                        id: updated.id,
                        revision: updated.check_rev,
                        version: updated.version,
                    });
                }
                Err(skip_reason) => {
                    batch_skipped.push(BatchSkippedChild {
                        id: child.id,
                        reason: skip_reason,
                    });
                }
            }
        }
        Ok((batch_greened, batch_skipped))
    }
}

impl AgentService {
    pub(super) fn tasks_record_check(
        &self,
        caller: &TaskCaller,
        req: TaskRecordCheckRequest,
    ) -> Result<TaskReply> {
        let Some(job_host) = &caller.verified_host else {
            bail!("recording a check requires a verified caller host");
        };
        validate_host(job_host)?;
        let checks = self.effective_checks()?;
        let item_id = req.item_id.trim();
        if item_id.is_empty() {
            bail!("record_check item_id cannot be empty");
        }
        if req.job_id <= 0 {
            bail!("record_check job_id must be positive, got {}", req.job_id);
        }
        validate_single_line_text("script", &req.script)?;
        if req.script.trim().is_empty() {
            bail!("record_check script cannot be empty");
        }
        validate_single_line_text("promoted_script", &req.promoted_script)?;
        validate_identity_text("sha256", &req.sha256)?;
        validate_single_line_text("cwd", &req.cwd)?;
        validate_single_line_text("source_dir", &req.source_dir)?;
        validate_single_line_text("source", &req.source)?;
        let revision = if req.revision.trim().is_empty() {
            String::new()
        } else {
            validate_revision(&req.revision)?
        };
        if !(-1..=1).contains(&req.local_changes) {
            bail!(
                "invalid local_changes {}: expected -1 (unknown), 0 (none), or 1 (some)",
                req.local_changes
            );
        }
        let author = vouch_actor(caller)?;
        let (item, passed, reason) = self.storage.record_task_check(
            &TaskCheckInput {
                item_id: item_id.to_string(),
                job_id: req.job_id,
                job_host: job_host.clone(),
                script: req.script.trim().to_string(),
                promoted_script: req.promoted_script.trim().to_string(),
                sha256: req.sha256.trim().to_string(),
                cwd: req.cwd.trim().to_string(),
                source_dir: req.source_dir.trim().to_string(),
                source: req.source.trim().to_string(),
                revision: revision.clone(),
                local_changes: req.local_changes,
                exit_code: req.exit_code,
                not_run: req.not_run,
                author: author.clone(),
                expected_version: req.expected_version,
            },
            |source| {
                lookup_check(&checks, source).map(|c| RegisteredCheck {
                    name: c.name.as_str(),
                    sha256: c.sha256.as_str(),
                })
            },
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);

        let mut batch_greened = Vec::new();
        let mut batch_skipped = Vec::new();
        if passed {
            let children = self.storage.list_task_items(&TaskItemFilter {
                parent_id: item.id.clone(),
                all: false,
                ..Default::default()
            })?;
            if !children.is_empty() {
                let propagator = BatchCheckPropagator::new(self, &item, job_host, &req, &author)?;
                let (greened, skipped) = propagator.propagate(children)?;
                batch_greened = greened;
                batch_skipped = skipped;
            }
        }

        Ok(TaskReply::CheckRecorded(TaskCheckReply {
            item: to_wire_item(item)?,
            passed,
            reason,
            batch_checked: batch_greened,
            batch_skipped,
        }))
    }

    pub(super) fn tasks_record_install(
        &self,
        caller: &TaskCaller,
        req: TaskRecordInstallRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let Some(checked_on) = &caller.verified_host else {
            bail!("recording an install requires a verified caller host");
        };
        validate_host(checked_on)?;
        validate_host(&req.host)?;
        validate_identity_text("build_revision", &req.build_revision)?;
        let rev = req.build_revision.trim();
        if rev.is_empty() {
            bail!("install build_revision cannot be empty");
        }
        if rev.ends_with("-dirty") {
            bail!("a build with local changes ({rev}) never satisfies installed");
        }
        let rev = validate_revision(rev)?;
        let author = vouch_actor(caller)?;

        // Source `fleet_build` is accepted ONLY from the store-host-local
        // install-watcher caller; everything else is forced to `manual`.
        let is_store_watcher = checked_on.eq_ignore_ascii_case(&store_host)
            && caller.agent.trim() == "install-watcher";
        let install_source = if req.source == TaskInstallSource::FleetBuild && is_store_watcher {
            TaskInstallSource::FleetBuild
        } else {
            TaskInstallSource::Manual
        };

        // A manual install must come from the target host itself or from the store host.
        if install_source == TaskInstallSource::Manual
            && !checked_on.eq_ignore_ascii_case(&req.host)
            && !checked_on.eq_ignore_ascii_case(&store_host)
        {
            bail!(
                "manual install for host {:?} must be recorded from {:?} or the store host {:?} (caller host is {:?})",
                req.host,
                req.host,
                store_host,
                checked_on,
            );
        }

        // Verify the task landed (done with `landed_rev`), and when this source
        // has a registered checkout on the store host, re-verify containment on
        // the store host's own checkout before recording.
        let current = self
            .storage
            .get_task_item(&req.item_id)?
            .ok_or_else(|| anyhow!("task {:?} not found", req.item_id))?;
        if current.state != TaskState::Done.as_str() || current.landed_rev.trim().is_empty() {
            bail!(
                "cannot record install on {}: it is {} without a landing (installs are recorded on done tasks that land-check stamped with landed_rev)",
                req.item_id,
                current.state
            );
        }
        if !current
            .target_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case(&req.host))
        {
            bail!(
                "cannot record install for host {:?} on {}: not in target_hosts {:?}",
                req.host,
                req.item_id,
                current.target_hosts
            );
        }
        let target_rev = validate_revision(current.landed_rev.trim())?;
        let rev_label = "landed_rev";
        if let Some(checkout_dir) = self.effective_source_dir(&current.source)? {
            let src =
                agent_source::open(std::path::Path::new(&checkout_dir)).with_context(|| {
                    format!(
                        "opening store checkout {:?} for source {:?} to verify install containment",
                        checkout_dir, current.source
                    )
                })?;
            let contained = src.contains(&target_rev, &rev).with_context(|| {
                format!(
                    "checking whether build revision {} contains {rev_label} {} in store checkout {:?}",
                    &rev[..12],
                    &target_rev[..12],
                    checkout_dir,
                )
            })?;
            if !contained {
                bail!(
                    "build revision {} does not contain task {}'s {rev_label} {} (verified on store checkout {:?})",
                    &rev[..12],
                    req.item_id,
                    &target_rev[..12],
                    checkout_dir,
                );
            }
        }

        let item = self.storage.record_task_install_checked(
            &req.item_id,
            &req.host,
            &rev,
            install_source.as_str(),
            &author,
            checked_on,
            &target_rev,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    /// Records a deduplicated install-check skip note for a waiting target host
    /// on a `landed` task (store-host-local only, called by `InstallWatcher`).
    pub fn record_task_install_skip(
        &self,
        caller: &TaskCaller,
        item_id: &str,
        host: &str,
        reason: &str,
    ) -> Result<bool> {
        self.storage.check_task_schema_parsable()?;
        let _ = self.require_store_host_caller(caller, "record_task_install_skip")?;
        validate_host(host)?;
        validate_single_line_text("install_skip_reason", reason)?;
        let author = vouch_actor(caller)?;
        let recorded = self
            .storage
            .record_task_install_skip(item_id, host, reason, &author)?;
        if recorded {
            self.publish_changed_id(CHANGED_TASKS, item_id);
        }
        Ok(recorded)
    }
}
