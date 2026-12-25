//! Task query and artifact handlers: info, where, list, show, artifacts, and artifact cleanup.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, bail};

use agent_bus::{
    CHANGED_TASKS, TaskArtifactKind, TaskArtifactsRequest, TaskItem, TaskListRequest,
    TaskMarkArtifactsCleanedRequest, TaskRegisteredCheck, TaskReply, TaskStoreInfo, TaskWhereReply,
    validate_host,
};
use agent_store::task_items::{TaskArtifactFilter, TaskItemFilter};

use super::super::agent_service::AgentService;
use super::wire::{
    to_wire_artifact, to_wire_detail, to_wire_item, validate_single_line_text, vouch_actor,
};
use super::{TaskCaller, TaskNotFoundError};

impl AgentService {
    pub(super) fn tasks_info(&self) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
        Ok(TaskReply::Info(TaskStoreInfo {
            store_host: meta.store_host,
            prefixes: meta.prefixes,
        }))
    }

    pub(super) fn tasks_where(&self, id: &str) -> Result<TaskReply> {
        let found = self.storage.get_task_item(id)?.is_some();
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
        Ok(TaskReply::Where(TaskWhereReply {
            id: id.to_string(),
            found,
            store_host: if found {
                meta.store_host
            } else {
                String::new()
            },
            kind: if found { "task" } else { "" }.to_string(),
        }))
    }

    pub(super) fn tasks_list(&self, req: TaskListRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let owner_filter = req.owner.trim().to_string();
        let owner_split = owner_filter
            .rsplit_once('@')
            .map(|(ag, h)| (ag.to_string(), self.canonicalize_owner_host(&store_host, h)));
        let rows = self.storage.list_task_items(&TaskItemFilter {
            state: req.state.map(|s| s.as_str().to_string()),
            owner: if owner_split.is_some() {
                String::new()
            } else {
                owner_filter
            },
            source: req.source,
            parent_id: req.parent_id,
            all: req.all,
            kind: req.kind.map(|k| k.as_str().to_string()).unwrap_or_default(),
            origin_host: req.origin_host,
        })?;
        let items = rows
            .into_iter()
            .filter(|row| match &owner_split {
                Some((want_ag, want_host)) => {
                    self.owner_matches(&store_host, &row.owner, want_ag, want_host)
                }
                None => true,
            })
            .map(to_wire_item)
            .collect::<Result<Vec<TaskItem>>>()?;
        // The head revision beside each check badge, so a list can say stale.
        let heads = if items.iter().any(|it| !it.check_rev.is_empty()) {
            self.storage.head_revisions()?
        } else {
            Default::default()
        };
        let items = items
            .into_iter()
            .map(|mut it| {
                if !it.check_rev.is_empty()
                    && let Some(refs) = heads.get(&it.id)
                {
                    let src = it.source.trim();
                    it.head_rev = refs
                        .iter()
                        .find(|(s, _)| src.is_empty() || s.eq_ignore_ascii_case(src))
                        .map(|(_, r)| r.clone())
                        .unwrap_or_default();
                }
                it
            })
            .collect();
        Ok(TaskReply::Items(items))
    }

    pub(super) fn tasks_show(&self, id: &str) -> Result<TaskReply> {
        let detail = self
            .storage
            .get_task_detail(id)?
            .ok_or_else(|| TaskNotFoundError { id: id.to_string() })?;
        let registered_check = self
            .effective_check_for_source(&detail.item.source)?
            .map(|c| TaskRegisteredCheck {
                name: c.name,
                sha256: c.sha256,
            });
        let registered_source_dir = self
            .effective_source_dir(&detail.item.source)?
            .unwrap_or_default();
        let mut install_skips: BTreeMap<String, String> = BTreeMap::new();
        for note in &detail.notes {
            let Some(skip_host) = note.meta.get("install_skip_host").and_then(|v| v.as_str())
            else {
                continue;
            };
            let Some(reason) = note
                .meta
                .get("install_skip_reason")
                .and_then(|v| v.as_str())
            else {
                continue;
            };
            if detail
                .installs
                .iter()
                .any(|ins| ins.host.eq_ignore_ascii_case(skip_host))
            {
                continue;
            }
            let key = detail
                .item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(skip_host))
                .cloned()
                .unwrap_or_else(|| skip_host.to_string());
            install_skips.insert(key, reason.to_string());
        }
        Ok(TaskReply::Detail(to_wire_detail(
            detail,
            registered_check,
            registered_source_dir,
            install_skips,
        )?))
    }

    pub(super) fn tasks_artifacts(&self, req: TaskArtifactsRequest) -> Result<TaskReply> {
        let rows = self.storage.list_task_artifacts(&TaskArtifactFilter {
            item_id: req.item_id,
            landed: req.landed,
            uncleaned: req.uncleaned,
            host: req.host,
            source: req.source,
            kind: req.kind.map(|k| k.as_str().to_string()),
        })?;
        let arts = rows
            .into_iter()
            .map(to_wire_artifact)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Artifacts(arts))
    }

    pub(super) fn tasks_mark_artifact_cleaned(&self, artifact_id: i64) -> Result<TaskReply> {
        let art = self.storage.mark_task_artifact_cleaned(artifact_id)?;
        self.publish_changed_id(CHANGED_TASKS, &art.item_id);
        Ok(TaskReply::Artifact(to_wire_artifact(art)?))
    }

    pub(super) fn tasks_mark_artifacts_cleaned(
        &self,
        caller: &TaskCaller,
        req: TaskMarkArtifactsCleanedRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let Some(verified_host) = &caller.verified_host else {
            bail!(
                "marking artifacts cleaned requires a verified caller host; unverified callers are refused"
            );
        };
        validate_host(verified_host)?;
        let actor = vouch_actor(caller)?;
        if req.kind != TaskArtifactKind::Agent {
            bail!(
                "bulk mark-artifacts-cleaned only supports kind \"agent\" (got {:?}); use `--mark-cleaned ID` for other kinds",
                req.kind.as_str()
            );
        }
        let ref_value = req.ref_value.trim();
        if ref_value.is_empty() {
            bail!("artifact ref_value cannot be empty");
        }
        validate_single_line_text("ref_value", ref_value)?;
        let verified_canon = self.canonicalize_owner_host(&store_host, verified_host);
        if !req.host.trim().is_empty() {
            let h = req.host.trim();
            validate_host(h)?;
            let req_canon = self.canonicalize_owner_host(&store_host, h);
            if !req_canon.eq_ignore_ascii_case(&verified_canon) {
                bail!(
                    "cannot mark artifacts cleaned for host {:?} from caller host {:?}",
                    h,
                    verified_host
                );
            }
        }
        let rows = self.storage.mark_task_artifacts_cleaned_by_ref(
            req.kind.as_str(),
            &verified_canon,
            ref_value,
            true,
            &actor,
        )?;
        let mut notified = BTreeSet::new();
        let mut arts = Vec::with_capacity(rows.len());
        for row in rows {
            if notified.insert(row.item_id.clone()) {
                self.publish_changed_id(CHANGED_TASKS, &row.item_id);
            }
            arts.push(to_wire_artifact(row)?);
        }
        Ok(TaskReply::Artifacts(arts))
    }
}
