//! Wire/store conversions, text/identity validation, caller vouching, and host canonicalization.

use std::collections::BTreeMap;

use anyhow::{Result, bail};

use agent_base::config::TaskCheckConfig;
use agent_bus::{
    CHANGED_TASKS, HOST_NOT_VERIFIED, TaskArtifact, TaskDep, TaskDetail, TaskInstall, TaskItem,
    TaskKind, TaskLink, TaskNote, TaskRef, TaskRegisteredCheck, TaskReply, TaskState,
    Time as BusTime, validate_agent, validate_host,
};
use agent_store::Time as StoreTime;
use agent_store::task_items::{
    MAX_RESOLUTION_CHARS, TaskArtifactRow, TaskDepRow, TaskDetailRow, TaskInstallRow, TaskItemRow,
    TaskLinkRow, TaskNoteRow, TaskRefRow,
};

use super::super::agent_service::AgentService;
use super::super::events::bus_time;
use super::{TaskCaller, is_disallowed_identity_char};

/// Largest `error_signature` accepted on a report (schema v3): an attached
/// failed command with its output tail fits well inside it.
pub(super) const MAX_ERROR_SIGNATURE_LEN: usize = 16 * 1024;

const MAX_IDENTITY_LEN: usize = 128;

pub(super) fn store_time(t: &BusTime) -> StoreTime {
    StoreTime::from_timestamp_offset(t.timestamp(), t.offset())
}

pub(super) fn validate_identity_text(field: &str, value: &str) -> Result<()> {
    if value.chars().count() > MAX_IDENTITY_LEN {
        bail!("invalid {field}: exceeds maximum length of {MAX_IDENTITY_LEN} characters");
    }
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        bail!(
            "invalid {field}: disallowed control or format character U+{:04X}",
            bad as u32
        );
    }
    Ok(())
}

/// Refuses newlines, control characters, and bidi/zero-width format characters
/// in single-line fields (title, question, option keys/labels, recommendation,
/// source, line, blocked_reason) so values cannot spoof additional output rows.
pub(super) fn validate_single_line_text(field: &str, value: &str) -> Result<()> {
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        bail!(
            "invalid {field}: disallowed newline, control, or format character U+{:04X}",
            bad as u32
        );
    }
    Ok(())
}

pub(super) fn vouch_actor(caller: &TaskCaller) -> Result<String> {
    validate_identity_text("caller.agent", &caller.agent)?;
    let actor = match &caller.verified_host {
        Some(host) => {
            validate_host(host)?;
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                format!("person@{host}")
            } else {
                let name = claimed.rsplit_once('@').map_or(claimed, |(n, _)| n);
                validate_agent(name)?;
                format!("{name}@{host}")
            }
        }
        None => {
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                format!("remote {HOST_NOT_VERIFIED}")
            } else if claimed.ends_with(HOST_NOT_VERIFIED) {
                claimed.to_string()
            } else {
                format!("{claimed} {HOST_NOT_VERIFIED}")
            }
        }
    };
    validate_identity_text("caller", &actor)?;
    Ok(actor)
}

pub(super) fn parse_owner_spec(spec: &str) -> Result<(String, String)> {
    validate_identity_text("owner", spec)?;
    let Some((agent, host)) = spec.rsplit_once('@') else {
        bail!("invalid owner {spec:?}: expected <agent>@<host>");
    };
    validate_agent(agent)?;
    validate_host(host)?;
    Ok((agent.to_string(), host.to_string()))
}

pub(super) fn validate_priority(p: i32) -> Result<i32> {
    if !(0..=3).contains(&p) {
        bail!("invalid priority {p}: expected 0 (urgent), 1 (high), 2 (normal) or 3 (low)");
    }
    Ok(p)
}

pub(super) fn validate_revision(rev: &str) -> Result<String> {
    let trimmed = rev.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid revision {rev:?}: expected a canonical 40-character hex revision id");
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// Refuses a resolution longer than the store keeps.
pub(super) fn validate_resolution_len(id: &str, resolution: &str) -> Result<()> {
    let n = resolution.trim().chars().count();
    if n > MAX_RESOLUTION_CHARS {
        bail!("{id}: the resolution is {n} characters; at most {MAX_RESOLUTION_CHARS}");
    }
    Ok(())
}

pub(super) fn lookup_check<'a>(
    checks: &'a BTreeMap<String, TaskCheckConfig>,
    source: &str,
) -> Option<&'a TaskCheckConfig> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        return None;
    }
    checks.get(trimmed).or_else(|| {
        checks
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(trimmed))
            .map(|(_, v)| v)
    })
}

pub(super) fn clear_owner(item: &mut TaskItemRow) {
    item.owner.clear();
    item.claim_host.clear();
    item.claim_agent.clear();
    item.assigned_by.clear();
    item.claimed_at = StoreTime::zero();
}

/// A revision shortened for messages (12 characters).
pub(super) fn short_rev(rev: &str) -> String {
    rev.chars().take(12).collect()
}

pub(super) fn head_ref_for_source<'a>(
    refs: &'a [TaskRefRow],
    source: &str,
) -> Option<&'a TaskRefRow> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        refs.iter().find(|r| r.is_head)
    } else {
        refs.iter()
            .find(|r| r.is_head && r.source.eq_ignore_ascii_case(trimmed))
    }
}

pub(super) fn to_wire_item(r: TaskItemRow) -> Result<TaskItem> {
    let prev_state = if r.prev_state.is_empty() {
        None
    } else {
        Some(r.prev_state.parse()?)
    };
    Ok(TaskItem {
        id: r.id,
        title: r.title,
        body: r.body,
        state: r.state.parse()?,
        prev_state,
        blocked_reason: r.blocked_reason,
        parent_id: r.parent_id,
        source: r.source,
        target_hosts: r.target_hosts,
        installed_hosts: r.installed_hosts,
        owner: r.owner,
        claim_host: r.claim_host,
        claim_agent: r.claim_agent,
        assigned_by: r.assigned_by,
        claimed_at: bus_time(&r.claimed_at),
        priority: r.priority,
        created_by: r.created_by,
        created_at: bus_time(&r.created_at),
        updated_at: bus_time(&r.updated_at),
        closed_at: bus_time(&r.closed_at),
        version: r.version,
        kind: if r.kind.is_empty() {
            TaskKind::Task
        } else {
            r.kind.parse()?
        },
        resolution: r.resolution,
        outcome: if r.outcome.is_empty() {
            None
        } else {
            Some(r.outcome.parse()?)
        },
        error_signature: r.error_signature,
        origin_host: r.origin_host,
        check_rev: r.check_rev,
        landed_rev: r.landed_rev,
        budget_secs: r.budget_secs,
        last_evidence_at: bus_time(&r.last_evidence_at),
        check_runs: r.check_runs,
        awaiting_review: r.awaiting_review,
        links: r
            .links
            .into_iter()
            .map(|l| {
                Ok(TaskLink {
                    task_id: l.task_id,
                    report_id: l.report_id,
                    kind: l.kind.parse()?,
                    created_at: bus_time(&l.created_at),
                })
            })
            .collect::<Result<Vec<_>>>()?,
        ..Default::default()
    })
}

pub(super) fn from_wire_item(w: TaskItem) -> TaskItemRow {
    TaskItemRow {
        id: w.id,
        title: w.title,
        body: w.body,
        state: w.state.as_str().to_string(),
        prev_state: w
            .prev_state
            .map(|s| s.as_str().to_string())
            .unwrap_or_default(),
        blocked_reason: w.blocked_reason,
        parent_id: w.parent_id,
        source: w.source,
        target_hosts: w.target_hosts,
        installed_hosts: w.installed_hosts,
        owner: w.owner,
        claim_host: w.claim_host,
        claim_agent: w.claim_agent,
        assigned_by: w.assigned_by,
        claimed_at: store_time(&w.claimed_at),
        priority: w.priority,
        created_by: w.created_by,
        created_at: store_time(&w.created_at),
        updated_at: store_time(&w.updated_at),
        closed_at: store_time(&w.closed_at),
        version: w.version,
        kind: w.kind.as_str().to_string(),
        resolution: w.resolution,
        outcome: w
            .outcome
            .map(|o| o.as_str().to_string())
            .unwrap_or_default(),
        error_signature: w.error_signature,
        origin_host: w.origin_host,
        check_rev: w.check_rev,
        landed_rev: w.landed_rev,
        budget_secs: w.budget_secs,
        last_evidence_at: store_time(&w.last_evidence_at),
        check_runs: w.check_runs,
        awaiting_review: w.awaiting_review,
        links: w
            .links
            .into_iter()
            .map(|l| TaskLinkRow {
                task_id: l.task_id,
                report_id: l.report_id,
                kind: l.kind.as_str().to_string(),
                created_at: store_time(&l.created_at),
            })
            .collect(),
    }
}

pub(super) fn to_wire_dep(r: TaskDepRow) -> TaskDep {
    TaskDep {
        item_id: r.item_id,
        depends_on: r.depends_on,
        created_at: bus_time(&r.created_at),
    }
}

pub(super) fn from_wire_dep(w: TaskDep) -> TaskDepRow {
    TaskDepRow {
        item_id: w.item_id,
        depends_on: w.depends_on,
        created_at: store_time(&w.created_at),
    }
}

pub(super) fn to_wire_ref(r: TaskRefRow) -> TaskRef {
    TaskRef {
        id: r.id,
        item_id: r.item_id,
        source: r.source,
        line: r.line,
        revision: r.revision,
        subject: r.subject,
        verified_on: r.verified_on,
        verified_at: bus_time(&r.verified_at),
        published: r.published,
        source_url: r.source_url,
        is_head: r.is_head,
    }
}

pub(super) fn from_wire_ref(w: TaskRef) -> TaskRefRow {
    TaskRefRow {
        id: w.id,
        item_id: w.item_id,
        source: w.source,
        line: w.line,
        revision: w.revision,
        subject: w.subject,
        verified_on: w.verified_on,
        verified_at: store_time(&w.verified_at),
        published: w.published,
        source_url: w.source_url,
        is_head: w.is_head,
    }
}

pub(super) fn to_wire_install(r: TaskInstallRow) -> Result<TaskInstall> {
    Ok(TaskInstall {
        item_id: r.item_id,
        host: r.host,
        build_revision: r.build_revision,
        installed_at: bus_time(&r.installed_at),
        source: r.source.parse()?,
    })
}

pub(super) fn from_wire_install(w: TaskInstall) -> TaskInstallRow {
    TaskInstallRow {
        item_id: w.item_id,
        host: w.host,
        build_revision: w.build_revision,
        installed_at: store_time(&w.installed_at),
        source: w.source.as_str().to_string(),
    }
}

pub(super) fn to_wire_note(r: TaskNoteRow) -> Result<TaskNote> {
    Ok(TaskNote {
        id: r.id,
        item_id: r.item_id,
        kind: r.kind.parse()?,
        author: r.author,
        body: r.body,
        meta: r.meta,
        created_at: bus_time(&r.created_at),
    })
}

pub(super) fn from_wire_note(w: TaskNote) -> TaskNoteRow {
    TaskNoteRow {
        id: w.id,
        item_id: w.item_id,
        kind: w.kind.as_str().to_string(),
        author: w.author,
        body: w.body,
        meta: w.meta,
        created_at: store_time(&w.created_at),
    }
}

pub(super) fn to_wire_artifact(r: TaskArtifactRow) -> Result<TaskArtifact> {
    Ok(TaskArtifact {
        id: r.id,
        item_id: r.item_id,
        kind: r.kind.parse()?,
        host: r.host,
        ref_value: r.ref_value,
        created_by: r.created_by,
        created_at: bus_time(&r.created_at),
        cleaned_at: bus_time(&r.cleaned_at),
    })
}

pub(super) fn from_wire_artifact(w: TaskArtifact) -> TaskArtifactRow {
    TaskArtifactRow {
        id: w.id,
        item_id: w.item_id,
        kind: w.kind.as_str().to_string(),
        host: w.host,
        ref_value: w.ref_value,
        created_by: w.created_by,
        created_at: store_time(&w.created_at),
        cleaned_at: store_time(&w.cleaned_at),
    }
}

pub(super) fn to_wire_detail(
    d: TaskDetailRow,
    registered_check: Option<TaskRegisteredCheck>,
    registered_source_dir: String,
    install_skips: BTreeMap<String, String>,
) -> Result<TaskDetail> {
    Ok(TaskDetail {
        item: to_wire_item(d.item)?,
        refs: d.refs.into_iter().map(to_wire_ref).collect(),
        deps: d.deps.into_iter().map(to_wire_dep).collect(),
        children: d
            .children
            .into_iter()
            .map(to_wire_item)
            .collect::<Result<Vec<_>>>()?,
        notes: d
            .notes
            .into_iter()
            .map(to_wire_note)
            .collect::<Result<Vec<_>>>()?,
        installs: d
            .installs
            .into_iter()
            .map(to_wire_install)
            .collect::<Result<Vec<_>>>()?,
        artifacts: d
            .artifacts
            .into_iter()
            .map(to_wire_artifact)
            .collect::<Result<Vec<_>>>()?,
        registered_check,
        registered_source_dir,
        install_skips,
    })
}

impl AgentService {
    pub(super) fn store_host(&self) -> Result<String> {
        let host =
            agent_bus::identity_host(self.cfg.bus_dir()).unwrap_or_else(|| self.cfg.host.clone());
        validate_host(&host)?;
        Ok(host)
    }

    /// Canonicalizes `host` against this store's bus identity and peer table
    /// (case folding and host renames / `aka`), falling back to `host` when unknown.
    pub(super) fn canonicalize_owner_host(&self, store_host: &str, host: &str) -> String {
        agent_bus::canonical_host(self.cfg.bus_dir(), store_host, host)
    }

    /// Parses `<agent>@<host>` and canonicalizes `<host>` in one place so
    /// stored owners (`create --owner`, `update --owner`, `claim --as`) and
    /// owner queries share the same canonical host spelling.
    pub(super) fn canonicalize_owner_spec(
        &self,
        store_host: &str,
        spec: &str,
    ) -> Result<(String, String)> {
        let (agent, raw_host) = parse_owner_spec(spec)?;
        let host = self.canonicalize_owner_host(store_host, &raw_host);
        validate_host(&host)?;
        Ok((agent, host))
    }

    /// Matches `<agent>@<host>` with exact agent name and canonicalized host
    /// (case-insensitive on the canonical host so unknown hosts still fold case).
    pub(super) fn owner_matches(
        &self,
        store_host: &str,
        stored: &str,
        want_agent: &str,
        want_canon_host: &str,
    ) -> bool {
        let Some((got_agent, got_host)) = stored.rsplit_once('@') else {
            return false;
        };
        if got_agent != want_agent {
            return false;
        }
        self.canonicalize_owner_host(store_host, got_host)
            .eq_ignore_ascii_case(want_canon_host)
    }

    pub(super) fn require_store_host_caller(
        &self,
        caller: &TaskCaller,
        op: &str,
    ) -> Result<String> {
        let store_host = self.store_host()?;
        let _ = vouch_actor(caller)?;
        match caller.verified_host.as_deref() {
            Some(host) if host == store_host => Ok(store_host),
            Some(host) => bail!(
                "{op} is only allowed from the store host {store_host:?} (caller host is {host:?})"
            ),
            None => bail!(
                "{op} requires a local caller on store host {store_host:?}; unverified callers are refused"
            ),
        }
    }

    /// The `(agent, host)` a claim by this caller records: the vouched agent on
    /// its verified host, or `person` for a person at a terminal.
    pub(super) fn caller_owner(
        &self,
        store_host: &str,
        caller: &TaskCaller,
    ) -> Result<(String, String)> {
        let Some(raw_host) = &caller.verified_host else {
            bail!(
                "cannot claim task without a verified host (pass --as <agent@host> or upgrade caller)"
            );
        };
        validate_host(raw_host)?;
        let host = self.canonicalize_owner_host(store_host, raw_host);
        let agent = if caller.agent.trim().is_empty() {
            "person".to_string()
        } else {
            let raw = caller.agent.trim();
            let name = raw.rsplit_once('@').map_or(raw, |(n, _)| n);
            validate_agent(name)?;
            name.to_string()
        };
        Ok((agent, host))
    }

    /// Publishes the change events for `item` and the reports its write
    /// settled, and replies with the item (with the parent's open-children
    /// count when it just closed as done under a parent: the S1 seam).
    pub(super) fn publish_item_change(
        &self,
        item: TaskItemRow,
        touched: &[String],
    ) -> Result<TaskReply> {
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        for rid in touched {
            self.publish_changed_id(CHANGED_TASKS, rid);
        }
        let parent_open = if item.state == TaskState::Done.as_str() && !item.parent_id.is_empty() {
            Some(self.storage.open_children_count(&item.parent_id)?)
        } else {
            None
        };
        let mut wire = to_wire_item(item)?;
        wire.parent_open_children = parent_open;
        Ok(TaskReply::Item(wire))
    }
}
