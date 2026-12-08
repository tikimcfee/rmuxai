//! `agent snapshot save | list | restore`: capture and restore a host's local
//! agent roster (launch specs, handoff pointers, session IDs, practice/CLI
//! versions) across reboots or fleet maintenance windows.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use agent_base::gostd::strconv::quote;
use agent_base::types::resumable_backend;
use agent_bus::Context;
use agent_fleet::handoff;
use agent_service::{
    AGENT_STATUS_ENDED, LaunchSpec, STATE_KEY_CLI_VERSION, STATE_KEY_EFFORT, STATE_KEY_MODEL,
    STATE_KEY_PRACTICE_VER, STATE_KEY_ROLE, STATE_KEY_SESSION_ID, STATE_KEY_TRANSCRIPT,
};
use agent_store::Agent;
use anyhow::Context as _;
use serde::{Deserialize, Serialize};

use super::command::{ArgRule, Def, Doc};
use super::revive::revive_agent_local;
use super::root::Ctx;

/// Current JSON schema version for saved fleet snapshots.
pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;

/// One agent entry captured in a host snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotAgent {
    pub name: String,
    pub backend: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub spawned_by: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adopted: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub transcript: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub handoff: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub role: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cli_version: String,
    #[serde(default, skip_serializing_if = "LaunchSpec::is_default")]
    pub launch_spec: LaunchSpec,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// Persisted snapshot of all agents on one host.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetSnapshot {
    pub schema_version: u32,
    pub id: String,
    pub host: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
    #[serde(default)]
    pub agents: Vec<SnapshotAgent>,
}

/// Summary row printed by `agent snapshot list`.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotSummary {
    pub id: String,
    pub host: String,
    pub created_at: String,
    pub agents: usize,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub note: String,
    pub path: String,
}

/// Per-agent plan/result row for `agent snapshot restore`.
#[derive(Debug, Clone, Serialize)]
pub struct RestoreEntry {
    pub name: String,
    pub action: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestoreReport {
    pub snapshot_id: String,
    pub dry_run: bool,
    pub entries: Vec<RestoreEntry>,
    pub restored: usize,
    pub skipped: usize,
    pub failed: usize,
}

pub const DOC: Doc = Doc {
    use_line: "snapshot",
    short: "Save, list, and restore local agent roster snapshots",
    long: r#"Snapshot captures this host's agent roster (name, backend, cwd, parent,
saved launch spec, handoff doc pointer, session id, practice/CLI versions)
to <data_dir>/snapshots/<id>.json so ended agents can be restored in
parent-before-helper order after a reboot or maintenance window.

`snapshot restore <id>` is a dry run by default: pass --apply to revive
ended resumable agents from the snapshot."#,
    example: r#"  agent snapshot save --note "before reboot"
  agent snapshot list
  agent snapshot restore <id>
  agent snapshot restore <id> --apply"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(&DOC, vec![save_def(), list_def(), restore_def()])
}

// `agent snapshot save`

const SAVE_DOC: Doc = Doc {
    use_line: "save",
    short: "Capture this host's current agents to a snapshot file",
    example: r#"  agent snapshot save
  agent snapshot save --name pre-upgrade --note "before practice v2""#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SaveArgs {
    #[arg(
        long = "name",
        value_name = "string",
        default_value = "",
        help = "Snapshot identifier (default: UTC timestamp)"
    )]
    pub name: String,
    #[arg(
        long = "note",
        value_name = "string",
        default_value = "",
        help = "Optional note stored in the snapshot"
    )]
    pub note: String,
    #[arg(
        long = "force",
        help = "Overwrite an existing snapshot with the same --name"
    )]
    pub force: bool,
    #[arg(long = "json", help = "Print the saved snapshot as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn save_def() -> Def {
    leaf!(SAVE_DOC, SaveArgs, run_save)
}

// `agent snapshot list`

const LIST_DOC: Doc = Doc {
    use_line: "list",
    short: "List saved snapshots on this host",
    example: r#"  agent snapshot list
  agent snapshot list --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(long = "json", help = "Print snapshots as a JSON array")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn list_def() -> Def {
    leaf!(LIST_DOC, ListArgs, run_list)
}

// `agent snapshot restore`

const RESTORE_DOC: Doc = Doc {
    use_line: "restore <id>",
    short: "Preview or revive ended agents captured in a snapshot",
    long: r#"Restore inspects a saved snapshot against this host's current agent store.
By default it runs in dry-run mode and prints what would be revived or
skipped. Pass --apply to revive ended resumable agents (parents before
helpers), restoring persisted handoff pointers and launch specs."#,
    example: r#"  agent snapshot restore pre-upgrade
  agent snapshot restore pre-upgrade --apply
  agent snapshot restore pre-upgrade --apply --no-brief"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RestoreArgs {
    #[arg(
        long = "apply",
        help = "Revive ended resumable agents from the snapshot (default is dry-run)"
    )]
    pub apply: bool,
    #[arg(
        long = "include-ended",
        help = "Also revive agents whose status was already ended when the snapshot was saved"
    )]
    pub include_ended: bool,
    #[arg(
        long = "no-brief",
        help = "With --apply: revive agents without sending their re-brief"
    )]
    pub no_brief: bool,
    #[arg(long = "json", help = "Print the restore plan/report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn restore_def() -> Def {
    leaf!(RESTORE_DOC, RestoreArgs, run_restore)
}

fn snapshots_dir(ctx: &Ctx) -> PathBuf {
    PathBuf::from(ctx.data_dir()).join("snapshots")
}

fn validate_snapshot_id(id: &str) -> anyhow::Result<()> {
    if id.is_empty()
        || id.len() > 80
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        || id.starts_with('.')
    {
        anyhow::bail!(
            "invalid snapshot id {}: use letters, digits, '-', '_', or '.' (not starting with '.')",
            quote(id)
        );
    }
    Ok(())
}

fn default_snapshot_id() -> String {
    chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()
}

fn snapshot_path(ctx: &Ctx, id: &str) -> PathBuf {
    snapshots_dir(ctx).join(format!("{id}.json"))
}

fn state_map(ctx: &Ctx, name: &str) -> HashMap<String, String> {
    ctx.store()
        .ok()
        .and_then(|s| s.list_state(name).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|e| (e.key, e.value))
        .collect()
}

pub fn save_snapshot(
    ctx: &Ctx,
    id_arg: &str,
    note: &str,
    force: bool,
) -> anyhow::Result<(FleetSnapshot, PathBuf)> {
    let dir = snapshots_dir(ctx);
    fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let id = if id_arg.trim().is_empty() {
        let base = default_snapshot_id();
        if !dir.join(format!("{base}.json")).exists() {
            base
        } else {
            let mut n = 2u32;
            loop {
                let cand = format!("{base}-{n}");
                if !dir.join(format!("{cand}.json")).exists() {
                    break cand;
                }
                n += 1;
            }
        }
    } else {
        let trimmed = id_arg.trim().to_string();
        validate_snapshot_id(&trimmed)?;
        if !force && dir.join(format!("{trimmed}.json")).exists() {
            anyhow::bail!(
                "snapshot {} already exists (pass --force to overwrite)",
                quote(&trimmed)
            );
        }
        trimmed
    };

    let svc = ctx.service()?;
    let mut agents = svc.list()?;
    agents.sort_by(|a, b| a.name.cmp(&b.name));
    let mut captured = Vec::with_capacity(agents.len());
    for a in &agents {
        let st = state_map(ctx, &a.name);
        let status = svc
            .status_info(&a.name)
            .map(|i| i.status.to_string())
            .unwrap_or_default();
        let practice_ver = st
            .get(STATE_KEY_PRACTICE_VER)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        captured.push(SnapshotAgent {
            name: a.name.clone(),
            backend: a.backend.clone(),
            cwd: a.cwd.clone(),
            spawned_by: a.spawned_by.clone(),
            adopted: a.adopted,
            status,
            session_id: st.get(STATE_KEY_SESSION_ID).cloned().unwrap_or_default(),
            transcript: st.get(STATE_KEY_TRANSCRIPT).cloned().unwrap_or_default(),
            handoff: st
                .get(handoff::STATE_KEY_HANDOFF)
                .cloned()
                .unwrap_or_default(),
            model: st.get(STATE_KEY_MODEL).cloned().unwrap_or_default(),
            effort: st.get(STATE_KEY_EFFORT).cloned().unwrap_or_default(),
            role: st.get(STATE_KEY_ROLE).cloned().unwrap_or_default(),
            practice_ver,
            cli_version: st.get(STATE_KEY_CLI_VERSION).cloned().unwrap_or_default(),
            launch_spec: svc.launch_spec(&a.name),
        });
    }

    let snap = FleetSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        id: id.clone(),
        host: ctx.cfg().host.clone(),
        created_at: chrono::Utc::now().to_rfc3339(),
        note: note.trim().to_string(),
        agents: captured,
    };
    let path = snapshot_path(ctx, &id);
    let bytes = serde_json::to_vec_pretty(&snap).context("encoding snapshot")?;
    let tmp = dir.join(format!(".{id}.{}.tmp", std::process::id()));
    fs::write(&tmp, &bytes).with_context(|| format!("writing {}", tmp.display()))?;
    fs::rename(&tmp, &path).with_context(|| format!("installing {}", path.display()))?;
    Ok((snap, path))
}

pub fn load_snapshot(ctx: &Ctx, id: &str) -> anyhow::Result<FleetSnapshot> {
    validate_snapshot_id(id)?;
    let path = snapshot_path(ctx, id);
    let data = fs::read(&path)
        .with_context(|| format!("reading snapshot {} ({})", quote(id), path.display()))?;
    serde_json::from_slice(&data)
        .with_context(|| format!("parsing snapshot {} ({})", quote(id), path.display()))
}

pub fn list_snapshots(ctx: &Ctx) -> anyhow::Result<Vec<SnapshotSummary>> {
    let dir = snapshots_dir(ctx);
    let Ok(rd) = fs::read_dir(&dir) else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        if let Ok(data) = fs::read(&path)
            && let Ok(snap) = serde_json::from_slice::<FleetSnapshot>(&data)
        {
            rows.push(SnapshotSummary {
                id: snap.id,
                host: snap.host,
                created_at: snap.created_at,
                agents: snap.agents.len(),
                note: snap.note,
                path: path.display().to_string(),
            });
        }
    }
    rows.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
    Ok(rows)
}

fn run_save(ctx: &Ctx, args: &SaveArgs) -> anyhow::Result<()> {
    let (snap, path) = save_snapshot(ctx, &args.name, &args.note, args.force)?;
    if args.json {
        return ctx.print_json(&snap);
    }
    let mut line = format!(
        "Saved snapshot {} ({} agent(s)) to {}.\n",
        snap.id,
        snap.agents.len(),
        path.display()
    );
    if !snap.note.is_empty() {
        line += &format!("Note: {}\n", snap.note);
    }
    ctx.write_out(&line)
}

fn run_list(ctx: &Ctx, args: &ListArgs) -> anyhow::Result<()> {
    let rows = list_snapshots(ctx)?;
    if args.json {
        return ctx.print_json(&rows);
    }
    if rows.is_empty() {
        return ctx.write_out("No saved snapshots (agent snapshot save creates one).\n");
    }
    let id_w = rows.iter().map(|r| r.id.len()).fold(2, usize::max);
    let mut out = format!("{:<id_w$}  {:<20}  {:>6}  NOTE\n", "ID", "CREATED", "AGENTS");
    for r in &rows {
        let ts: String = r.created_at.chars().take(20).collect();
        out += &format!("{:<id_w$}  {:<20}  {:>6}  {}\n", r.id, ts, r.agents, r.note);
    }
    ctx.write_out(&out)
}

/// Orders snapshot agents parents-first, then lexicographically by name.
fn parents_first(agents: &[SnapshotAgent], own_host: &str) -> Vec<SnapshotAgent> {
    let by_name: BTreeMap<&str, &SnapshotAgent> =
        agents.iter().map(|a| (a.name.as_str(), a)).collect();
    let parent_name = |a: &SnapshotAgent| -> Option<String> {
        let raw = a.spawned_by.trim();
        if raw.is_empty() {
            return None;
        }
        let p = match raw.split_once('@') {
            Some((n, h)) if h == own_host => n,
            Some(_) => return None,
            None => raw,
        };
        (p != a.name && by_name.contains_key(p)).then(|| p.to_string())
    };
    let mut depth_of: HashMap<&str, usize> = HashMap::new();
    for a in agents {
        let mut seen = HashSet::new();
        let mut d = 0usize;
        let mut cur = a;
        while let Some(p) = parent_name(cur) {
            if !seen.insert(p.clone()) {
                break;
            }
            d += 1;
            cur = by_name[p.as_str()];
        }
        depth_of.insert(a.name.as_str(), d);
    }
    let mut ordered = agents.to_vec();
    ordered.sort_by(|a, b| {
        depth_of[a.name.as_str()]
            .cmp(&depth_of[b.name.as_str()])
            .then_with(|| a.name.cmp(&b.name))
    });
    ordered
}

fn run_restore(ctx: &Ctx, args: &RestoreArgs) -> anyhow::Result<()> {
    let snap = load_snapshot(ctx, &args.args[0])?;
    let svc = ctx.service()?;
    let ordered = parents_first(&snap.agents, &ctx.cfg().host);
    let caller = ctx.caller_agent();
    let dry_run = !args.apply;

    let mut report = RestoreReport {
        snapshot_id: snap.id.clone(),
        dry_run,
        entries: Vec::new(),
        restored: 0,
        skipped: 0,
        failed: 0,
    };

    for entry in &ordered {
        if entry.adopted {
            report.skipped += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "skip".into(),
                detail: "adopted session".into(),
            });
            continue;
        }
        if !resumable_backend(&entry.backend) {
            report.skipped += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "skip".into(),
                detail: format!("backend {:?} is not resumable", entry.backend),
            });
            continue;
        }
        if entry.status == AGENT_STATUS_ENDED.as_str() && !args.include_ended {
            report.skipped += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "skip".into(),
                detail: "was already ended when snapshot was saved (pass --include-ended to revive)"
                    .into(),
            });
            continue;
        }
        let current: Option<Agent> = svc.agent(&entry.name).ok();
        let Some(_cur) = current else {
            report.skipped += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "skip".into(),
                detail: "not registered in current host store (use agent spawn --resume to recreate)".into(),
            });
            continue;
        };
        let status = svc.status_info(&entry.name).ok();
        if let Some(info) = &status
            && info.status != AGENT_STATUS_ENDED
        {
            report.skipped += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "skip".into(),
                detail: format!("already {}", info.status),
            });
            continue;
        }
        if dry_run {
            report.restored += 1;
            report.entries.push(RestoreEntry {
                name: entry.name.clone(),
                action: "would-revive".into(),
                detail: format!(
                    "backend={}, saved_status={}, handoff={}",
                    entry.backend,
                    if entry.status.is_empty() {
                        "unknown"
                    } else {
                        &entry.status
                    },
                    if entry.handoff.is_empty() {
                        "(none)"
                    } else {
                        &entry.handoff
                    }
                ),
            });
            continue;
        }

        // Restore saved launch_spec if missing; `revive_agent_local` persists
        // the handoff key only after the revive succeeds (L10).
        if !entry.launch_spec.is_default() && svc.launch_spec(&entry.name).is_default() {
            let _ = svc.save_launch_spec(&entry.name, &entry.launch_spec);
        }
        let handoff_arg = (!entry.handoff.is_empty() && Path::new(&entry.handoff).is_file())
            .then_some(entry.handoff.as_str());
        match revive_agent_local(
            ctx,
            &Context::background(),
            &entry.name,
            handoff_arg,
            args.no_brief,
            false,
            false,
            &caller,
            false,
        ) {
            Ok(resp) => {
                report.restored += 1;
                report.entries.push(RestoreEntry {
                    name: entry.name.clone(),
                    action: resp.action,
                    detail: format!("session {}", resp.session),
                });
            }
            Err(e) => {
                report.failed += 1;
                report.entries.push(RestoreEntry {
                    name: entry.name.clone(),
                    action: "failed".into(),
                    detail: format!("{e:#}"),
                });
            }
        }
    }

    if args.json {
        ctx.print_json(&report)?;
    } else {
        let mode = if dry_run { "Dry run" } else { "Restored" };
        let mut out = format!("{mode} for snapshot {}:\n", snap.id);
        for e in &report.entries {
            out += &format!("  {:<18} {:<12} {}\n", e.name, e.action, e.detail);
        }
        out += &format!(
            "Summary: {} {}, {} skipped, {} failed.\n",
            report.restored,
            if dry_run { "to revive" } else { "revived" },
            report.skipped,
            report.failed
        );
        if dry_run && report.restored > 0 {
            out += &format!(
                "Run `agent snapshot restore {} --apply` to apply.\n",
                snap.id
            );
        }
        ctx.write_out(&out)?;
    }
    if report.failed > 0 {
        anyhow::bail!("{} agent(s) failed to restore", report.failed);
    }
    Ok(())
}
