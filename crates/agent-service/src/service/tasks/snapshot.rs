//! JSONL snapshot export and validated import handlers for the fleet task layer.

use anyhow::{Context, Result, bail};

use agent_bus::{
    CHANGED_TASKS, TASK_SCHEMA_VERSION, TaskExportMeta, TaskExportRecord, TaskExportReply,
    TaskImportReply, TaskImportRequest, TaskItem, TaskReply, validate_agent, validate_host,
};
use agent_store::task_items::{
    MAX_RESOLUTION_CHARS, MAX_TASK_SEQ, TaskMeta, TaskSnapshot, parse_task_id,
};

use super::super::agent_service::AgentService;
use super::TaskCaller;
use super::wire::{
    from_wire_artifact, from_wire_dep, from_wire_install, from_wire_item, from_wire_note,
    from_wire_ref, parse_owner_spec, to_wire_artifact, to_wire_dep, to_wire_install, to_wire_item,
    to_wire_note, to_wire_ref, validate_identity_text, validate_priority, validate_revision,
    validate_single_line_text,
};

impl AgentService {
    pub(super) fn tasks_export(&self) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let snap = self.storage.export_task_snapshot(&store_host)?;
        let mut out = String::new();
        let push = |out: &mut String, rec: &TaskExportRecord| -> Result<()> {
            out.push_str(&serde_json::to_string(rec)?);
            out.push('\n');
            Ok(())
        };
        push(
            &mut out,
            &TaskExportRecord::Meta(TaskExportMeta {
                schema_version: snap.meta.schema_version,
                store_host: snap.meta.store_host,
                prefixes: snap.meta.prefixes,
                next_task_seq: snap.meta.next_task_seq,
            }),
        )?;
        for item in snap.items {
            push(&mut out, &TaskExportRecord::Item(to_wire_item(item)?))?;
        }
        for dep in snap.deps {
            push(&mut out, &TaskExportRecord::Dep(to_wire_dep(dep)))?;
        }
        for r in snap.refs {
            push(&mut out, &TaskExportRecord::Ref(to_wire_ref(r)))?;
        }
        for ins in snap.installs {
            push(&mut out, &TaskExportRecord::Install(to_wire_install(ins)?))?;
        }
        for note in snap.notes {
            push(&mut out, &TaskExportRecord::Note(to_wire_note(note)?))?;
        }
        for art in snap.artifacts {
            push(
                &mut out,
                &TaskExportRecord::Artifact(to_wire_artifact(art)?),
            )?;
        }
        Ok(TaskReply::Export(TaskExportReply { jsonl: out }))
    }

    pub(super) fn tasks_import(
        &self,
        caller: &TaskCaller,
        req: TaskImportRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task import")?;
        let mut snap = TaskSnapshot {
            meta: TaskMeta {
                schema_version: TASK_SCHEMA_VERSION,
                ..Default::default()
            },
            ..Default::default()
        };
        // An older snapshot carries states this build no longer parses: name
        // its schema before any row fails to decode.
        for line in req.jsonl.lines().map(str::trim).filter(|l| !l.is_empty()) {
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if v.get("record").and_then(|r| r.as_str()) == Some("meta")
                && let Some(ver) = v.get("schema_version").and_then(|s| s.as_u64())
                && ver != 0
                && ver < u64::from(TASK_SCHEMA_VERSION)
            {
                bail!(
                    "cannot import a schema v{ver} task snapshot into a v{TASK_SCHEMA_VERSION} store: re-export it from a v{TASK_SCHEMA_VERSION} store"
                );
            }
        }
        for (idx, line) in req.jsonl.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: TaskExportRecord = serde_json::from_str(trimmed)
                .with_context(|| format!("parsing import JSONL line {}", idx + 1))?;
            validate_and_push_import_record(&mut snap, rec)
                .with_context(|| format!("validating import JSONL line {}", idx + 1))?;
        }
        let counts = self.storage.import_task_snapshot(&store_host, &snap)?;
        let task_rows = counts.items
            + counts.deps
            + counts.refs
            + counts.installs
            + counts.notes
            + counts.artifacts;
        if task_rows > 0 {
            self.publish_changed_id(CHANGED_TASKS, "");
        }
        Ok(TaskReply::Import(TaskImportReply {
            items: counts.items,
            deps: counts.deps,
            refs: counts.refs,
            installs: counts.installs,
            notes: counts.notes,
            artifacts: counts.artifacts,
            prefixes_added: counts.prefixes_added,
        }))
    }
}

fn validate_import_item(it: &TaskItem) -> Result<()> {
    let (prefix, _) = parse_task_id(&it.id)?;
    validate_host(prefix)?;
    if it.title.trim().is_empty() {
        bail!("imported task {} has an empty title", it.id);
    }
    validate_single_line_text("item.title", &it.title)?;
    validate_single_line_text("item.source", &it.source)?;
    validate_single_line_text("item.blocked_reason", &it.blocked_reason)?;
    validate_priority(it.priority)?;
    for h in &it.target_hosts {
        validate_host(h)?;
    }
    if !it.parent_id.is_empty() {
        let (parent_prefix, _) = parse_task_id(&it.parent_id)?;
        validate_host(parent_prefix)?;
    }
    if !it.owner.is_empty() {
        let _ = parse_owner_spec(&it.owner)?;
    } else if !it.claim_host.is_empty() || !it.claim_agent.is_empty() {
        bail!(
            "imported task {} has empty owner but non-empty claim_host/claim_agent",
            it.id
        );
    }
    if !it.claim_host.is_empty() {
        validate_host(&it.claim_host)?;
    }
    if !it.claim_agent.is_empty() {
        validate_identity_text("item.claim_agent", &it.claim_agent)?;
        validate_agent(&it.claim_agent)?;
    }
    if it.created_by.trim().is_empty() {
        bail!("imported task {} has an empty created_by", it.id);
    }
    validate_identity_text("item.created_by", &it.created_by)?;
    if !it.assigned_by.is_empty() {
        validate_identity_text("item.assigned_by", &it.assigned_by)?;
    }
    if !it.check_rev.is_empty() {
        validate_revision(&it.check_rev)?;
    }
    if !it.landed_rev.is_empty() {
        validate_revision(&it.landed_rev)?;
    }
    if it.resolution.chars().count() > MAX_RESOLUTION_CHARS {
        bail!(
            "imported task {} has a resolution over {MAX_RESOLUTION_CHARS} characters",
            it.id
        );
    }
    Ok(())
}

fn validate_and_push_import_record(snap: &mut TaskSnapshot, rec: TaskExportRecord) -> Result<()> {
    match rec {
        TaskExportRecord::Meta(m) => {
            let schema_version = if m.schema_version == 0 {
                TASK_SCHEMA_VERSION
            } else {
                m.schema_version
            };
            if schema_version > TASK_SCHEMA_VERSION {
                bail!(
                    "cannot import task snapshot with schema_version {schema_version} (binary supports version {TASK_SCHEMA_VERSION})"
                );
            }
            if !m.store_host.is_empty() {
                validate_host(&m.store_host)?;
            }
            for p in &m.prefixes {
                if !p.is_empty() {
                    validate_host(p)?;
                }
            }
            if m.next_task_seq < 0 || m.next_task_seq > MAX_TASK_SEQ + 1 {
                bail!(
                    "imported meta next_task_seq {} out of range",
                    m.next_task_seq
                );
            }
            snap.meta = TaskMeta {
                schema_version,
                store_host: m.store_host,
                prefixes: m.prefixes,
                next_task_seq: m.next_task_seq,
            };
        }
        TaskExportRecord::Item(it) => {
            validate_import_item(&it)?;
            snap.items.push(from_wire_item(it));
        }
        TaskExportRecord::Dep(d) => {
            let (p1, _) = parse_task_id(&d.item_id)?;
            validate_host(p1)?;
            let (p2, _) = parse_task_id(&d.depends_on)?;
            validate_host(p2)?;
            snap.deps.push(from_wire_dep(d));
        }
        TaskExportRecord::Ref(mut r) => {
            let (p, _) = parse_task_id(&r.item_id)?;
            validate_host(p)?;
            if r.source.trim().is_empty() {
                bail!("imported ref for {} has empty source", r.item_id);
            }
            validate_single_line_text("ref.source", &r.source)?;
            validate_single_line_text("ref.line", &r.line)?;
            validate_single_line_text("ref.subject", &r.subject)?;
            validate_single_line_text("ref.source_url", &r.source_url)?;
            r.revision = validate_revision(&r.revision)?;
            validate_host(&r.verified_on)?;
            snap.refs.push(from_wire_ref(r));
        }
        TaskExportRecord::Install(mut ins) => {
            let (p, _) = parse_task_id(&ins.item_id)?;
            validate_host(p)?;
            validate_host(&ins.host)?;
            validate_identity_text("install.build_revision", &ins.build_revision)?;
            let rev = ins.build_revision.trim();
            if rev.is_empty() {
                bail!(
                    "imported install for {} has empty build_revision",
                    ins.item_id
                );
            }
            if rev.ends_with("-dirty") {
                bail!(
                    "cannot import -dirty install build_revision ({rev}) for {}",
                    ins.item_id
                );
            }
            ins.build_revision = validate_revision(rev)?;
            snap.installs.push(from_wire_install(ins));
        }
        TaskExportRecord::Note(n) => {
            let (p, _) = parse_task_id(&n.item_id)?;
            validate_host(p)?;
            if n.author.trim().is_empty() {
                bail!("imported note for {} has empty author", n.item_id);
            }
            validate_identity_text("note.author", &n.author)?;
            snap.notes.push(from_wire_note(n));
        }
        TaskExportRecord::Artifact(a) => {
            let (p, _) = parse_task_id(&a.item_id)?;
            validate_host(p)?;
            validate_host(&a.host)?;
            if a.ref_value.trim().is_empty() {
                bail!("imported artifact for {} has empty ref_value", a.item_id);
            }
            if a.created_by.trim().is_empty() {
                bail!("imported artifact for {} has empty created_by", a.item_id);
            }
            validate_identity_text("artifact.created_by", &a.created_by)?;
            snap.artifacts.push(from_wire_artifact(a));
        }
    }
    Ok(())
}
