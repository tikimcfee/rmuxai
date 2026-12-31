//! Postgres ledger sync and side-corpus collection (memory, work/friction, sessions).

use std::path::Path;

use agent_index::Index;
use agent_index::pg::Pg;

use crate::cli::root::Ctx;

use super::secs;

/// Mirrors the ledger into Postgres, with the memory and friction corpora,
/// saying so on stderr.
pub(super) fn sync_pg(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
    rebuild: bool,
) -> anyhow::Result<agent_index::pg::sync::SyncReport> {
    sync_pg_with(ctx, ix, pg, rebuild, false)
}

pub(super) fn sync_pg_with(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
    rebuild: bool,
    all_hosts: bool,
) -> anyhow::Result<agent_index::pg::sync::SyncReport> {
    let t0 = std::time::Instant::now();
    let (side, sessions) = side_notes(ctx, ix, pg)?;
    let read_ms = t0.elapsed().as_millis();
    let mut r =
        agent_index::pg::sync::sync_with_all_hosts(&ix.conn, pg, rebuild, all_hosts, Some(&side))?;
    r.phases.insert("read side corpora".into(), read_ms);
    ctx.notice(format!(
        "Synced to Postgres ({}, schema {}): {} entities ({} memory notes, friction entries and sessions, {} edges from them), {} written, {} removed, {} files cut into {} chunks, {} queued for embedding, in {}.",
        pg.url_shown,
        pg.schema,
        r.entities,
        r.side,
        r.side_edges,
        r.written,
        r.deleted,
        r.chunked_files,
        r.chunks,
        r.queued,
        secs(r.ms + read_ms)
    ));
    if let Some(s) = &sessions {
        ctx.notice(format!(
            "Sessions: {} listed, {} read, {} unchanged, {} left out (scripted {}, subagents {}, too large {}), {} unreadable; {} turns in {} chunks; {} secrets redacted, {} pasted blocks kept apart (in {} #pasted entities), {} inserted blocks labelled.",
            s.listed,
            s.read,
            s.kept,
            s.scripted + s.subagents + s.too_large,
            s.scripted,
            s.subagents,
            s.too_large,
            s.failed,
            s.turns,
            s.chunks,
            s.redacted,
            s.pasted_blocks,
            s.pasted_notes,
            s.inserted_blocks
        ));
    }
    r.sessions = sessions;
    Ok(r)
}

/// The memory notes ([memory].dirs), the work items (reports and closed
/// tasks: the task store here, [friction].store opened read only, or the
/// hub's over the bus; [`work_source`]) and this host's Claude and
/// agy sessions (the directories agent sessions scans), as the sync's side
/// notes; a session unchanged since the last sync is kept, not read.
fn side_notes(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
) -> anyhow::Result<(
    Vec<agent_index::pg::sync::SideNote>,
    Option<agent_index::pg::sessions::SessionsReport>,
)> {
    use agent_index::pg::side;
    let cfg = &pg.cfg;
    let projects: Vec<(String, String)> = agent_index::roots::list_projects(&ix.conn)?
        .into_iter()
        .map(|p| (p.name, p.path))
        .collect();
    let data = agent_index::path_beside(&ctx.cfg().database_path)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default();
    let dirs = side::expand_dirs(&cfg.memory.dirs, &data);
    let mut notes = side::memory_notes(&dirs, &data, &projects);
    match work_source(ctx, cfg)? {
        None => {}
        Some(WorkSource::Hub) => {
            notes.extend(collect_leaf_work_notes(ctx, &projects, || {
                Ok(pg
                    .query(
                        "SELECT id FROM entities WHERE origin_host = '' AND corpus IN ('work', 'friction')",
                        &[],
                    )?
                    .into_iter()
                    .map(|r| r.get(0))
                    .collect())
            })?);
        }
        Some(source) => notes.extend(work_notes(ctx, &source, &projects, None)?),
    }
    let mut report = None;
    if !cfg.sessions.off {
        use agent_index::pg::sessions;
        let listed = agent_discovery::scan(&crate::cli::transcript::session_dirs(ctx));
        let refs: Vec<sessions::SessionRef> = listed
            .into_iter()
            .map(|s| sessions::SessionRef {
                harness: s.harness,
                session_id: s.session_id,
                path: s.path,
                cwd: s.cwd,
                title: s.title,
                size: s.size,
                mtime: s.mtime.map(|t| t.to_string()).unwrap_or_default(),
                parent: s.parent_session.map(|p| p.session_id).unwrap_or_default(),
            })
            .collect();
        let known = sessions::known_keys(pg)?;
        let (more, rep) = sessions::session_notes(&refs, &known, &projects, &cfg.sessions);
        notes.extend(more);
        report = Some(rep);
    }
    Ok((notes, report))
}

/// Where this host reads the work corpus from: a store (`[friction].store`
/// opened read only, or this agent's own when it holds the task store), or
/// the hub's over the bus (`OP_TASKS`).
pub(crate) enum WorkSource<'a> {
    Opened(agent_store::Store),
    Own(&'a agent_store::Store),
    Hub,
}

/// This host's [`WorkSource`] under `cfg` (None: `[friction].off`).
pub(crate) fn work_source<'a>(
    ctx: &'a Ctx,
    cfg: &agent_index::config::Config,
) -> anyhow::Result<Option<WorkSource<'a>>> {
    if cfg.friction.off {
        return Ok(None);
    }
    if !cfg.friction.store.is_empty() {
        let store = agent_store::Store::open_read_only(&cfg.friction.store)?;
        return Ok(Some(WorkSource::Opened(store)));
    }
    // Never opened read-write here (that migrates a live hub's store, or
    // makes one on a leaf): the store this run already has (a test's), else
    // the agent's own file read only.
    let holds = crate::cli::task_route::local_holds_task_store(ctx);
    if let Some(local) = ctx.opened_store() {
        if holds || local.has_task_items()? {
            return Ok(Some(WorkSource::Own(local.as_ref())));
        }
        return Ok(Some(WorkSource::Hub));
    }
    let path = &ctx.cfg().database_path;
    if !Path::new(path).exists() {
        return Ok(Some(WorkSource::Hub));
    }
    let store = match agent_store::Store::open_read_only(path) {
        Ok(s) => s,
        // Not a store yet (nothing was ever written to it): nothing here.
        Err(_) if !holds => return Ok(Some(WorkSource::Hub)),
        Err(e) => return Err(e),
    };
    if holds || store.has_task_items()? {
        return Ok(Some(WorkSource::Opened(store)));
    }
    Ok(Some(WorkSource::Hub))
}

/// A stored item as the work corpus reads it, with its human notes and `cwd`.
fn work_item_from_row(
    r: agent_store::task_items::TaskItemRow,
    notes: &[agent_store::task_items::TaskNoteRow],
    meta: Option<&std::collections::BTreeMap<String, serde_json::Value>>,
) -> agent_index::pg::side::WorkItem {
    use agent_index::pg::side::{WorkItem, WorkLink, WorkNote};
    let meta_str = |k: &str| {
        meta.and_then(|m| m.get(k))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("")
            .to_string()
    };
    let kind = if r.kind.is_empty() {
        "task".to_string()
    } else {
        r.kind.clone()
    };
    let body = if kind == "report" {
        crate::cli::friction::parse_report_body(&r.body)
            .2
            .to_string()
    } else {
        r.body.clone()
    };
    WorkItem {
        error: crate::cli::friction::parse_attached_command(&r.error_signature)
            .map(|c| c.error)
            .unwrap_or_else(|| r.error_signature.clone()),
        cwd: meta_str("cwd"),
        notes: notes
            .iter()
            .map(|n| WorkNote {
                author: n.author.clone(),
                at: n.created_at.to_string(),
                body: n.body.clone(),
            })
            .collect(),
        links: r
            .links
            .iter()
            .map(|l| WorkLink {
                task_id: l.task_id.clone(),
                report_id: l.report_id.clone(),
                kind: l.kind.clone(),
            })
            .collect(),
        id: r.id,
        kind,
        state: r.state,
        outcome: r.outcome,
        source: r.source,
        title: r.title,
        body,
        resolution: r.resolution,
        landed_rev: r.landed_rev,
        created_by: r.created_by,
        created_at: r.created_at.to_string(),
        version: r.version,
    }
}

/// An item from the hub over the bus as the work corpus reads it: no notes
/// (a list carries none, and the corpus reads no item alone), so the same
/// item reads the same from a list and from a show.
fn work_item_from_wire(item: agent_bus::TaskItem) -> agent_index::pg::side::WorkItem {
    use agent_index::pg::side::{WorkItem, WorkLink};
    let kind = item.kind.as_str().to_string();
    let body = if kind == "report" {
        crate::cli::friction::parse_report_body(&item.body)
            .2
            .to_string()
    } else {
        item.body.clone()
    };
    WorkItem {
        error: crate::cli::friction::parse_attached_command(&item.error_signature)
            .map(|c| c.error)
            .unwrap_or_else(|| item.error_signature.clone()),
        links: item
            .links
            .iter()
            .map(|l| WorkLink {
                task_id: l.task_id.clone(),
                report_id: l.report_id.clone(),
                kind: l.kind.as_str().to_string(),
            })
            .collect(),
        state: item.state.as_str().to_string(),
        outcome: item
            .outcome
            .map(|o| o.as_str().to_string())
            .unwrap_or_default(),
        created_at: agent_store::Time::from_timestamp_offset(
            item.created_at.timestamp(),
            item.created_at.offset(),
        )
        .to_string(),
        id: item.id,
        kind,
        source: item.source,
        title: item.title,
        body,
        resolution: item.resolution,
        landed_rev: item.landed_rev,
        created_by: item.created_by,
        version: item.version,
        ..Default::default()
    }
}

/// The work corpus's notes from a store: every report and closed task, or
/// with `ids` those of these items (an item gone, or out of the corpus,
/// gives none).
pub(crate) fn work_notes_from_store(
    store: &agent_store::Store,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    use agent_index::pg::side;
    let rows = match ids {
        None => store.list_task_items(&agent_store::task_items::TaskItemFilter {
            all: true,
            ..Default::default()
        })?,
        Some(ids) => {
            let mut rows = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(r) = store.get_task_item(id)? {
                    rows.push(r);
                }
            }
            rows
        }
    };
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|r| side::in_work_corpus(&r.kind, &r.state))
        .collect();
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let wanted: Vec<String> = match ids {
        None => Vec::new(),
        Some(_) => rows.iter().map(|r| r.id.clone()).collect(),
    };
    let notes = store.list_task_notes_of_kind(agent_bus::TaskNoteKind::Note.as_str(), &wanted)?;
    let import_meta = store
        .list_report_import_meta_of(&wanted)
        .unwrap_or_default();
    Ok(rows
        .into_iter()
        .map(|r| {
            let n = notes.get(&r.id).map(Vec::as_slice).unwrap_or(&[]);
            let meta = import_meta.get(&r.id);
            side::work_note(&work_item_from_row(r, n, meta), projects)
        })
        .collect())
}

/// The work corpus's notes from the hub over `OP_TASKS`: every report and
/// closed task (one list, all kinds), or with `ids` those of these items
/// (one show each; an item the hub doesn't have gives none).
pub(crate) fn remote_work_notes(
    ctx: &Ctx,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    use agent_index::pg::side;
    let items = match ids {
        None => match crate::cli::task_route::call_task_op(
            ctx,
            "",
            None,
            agent_bus::TaskAction::List(agent_bus::TaskListRequest {
                all: true,
                ..Default::default()
            }),
            None,
        )? {
            agent_bus::TaskReply::Items(items) => items,
            other => {
                anyhow::bail!("unexpected task list reply for the index's work corpus: {other:?}")
            }
        },
        Some(ids) => {
            let mut items = Vec::with_capacity(ids.len());
            for id in ids {
                match crate::cli::task_route::call_task_op(
                    ctx,
                    "",
                    Some(id),
                    agent_bus::TaskAction::Show { id: id.clone() },
                    None,
                ) {
                    Ok(agent_bus::TaskReply::Detail(d)) => items.push(d.item),
                    Ok(other) => anyhow::bail!(
                        "unexpected task show reply for the index's work corpus: {other:?}"
                    ),
                    Err(e) if crate::cli::task_route::is_task_not_found(&e, id) => {}
                    Err(e) => return Err(e),
                }
            }
            items
        }
    };
    Ok(items
        .into_iter()
        .filter(|i| side::in_work_corpus(i.kind.as_str(), i.state.as_str()))
        .map(|i| side::work_note(&work_item_from_wire(i), projects))
        .collect())
}

/// `keep: true` placeholders for these rows: a sync leaves them as they are.
pub(super) fn keep_side_notes(
    existing_ids: impl IntoIterator<Item = String>,
) -> Vec<agent_index::pg::sync::SideNote> {
    existing_ids
        .into_iter()
        .map(|id| agent_index::pg::sync::SideNote {
            id,
            keep: true,
            ..Default::default()
        })
        .collect()
}

/// The work corpus's notes on a host that reads them from the hub; when the
/// hub doesn't answer, says so on stderr and keeps the rows the corpus has
/// (`existing_ids`: its `work` rows, and `friction` ones a sync before S2
/// left), so an outage never empties it.
pub(crate) fn collect_leaf_work_notes(
    ctx: &Ctx,
    projects: &[(String, String)],
    existing_ids: impl FnOnce() -> anyhow::Result<Vec<String>>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    match remote_work_notes(ctx, projects, None) {
        Ok(fetched) => Ok(fetched),
        Err(err) => {
            let _ = writeln!(
                ctx.err(),
                "index sync: reading work items from the hub task store failed (keeping the work corpus as it is): {err:#}"
            );
            Ok(keep_side_notes(existing_ids()?))
        }
    }
}

/// The notes and note ids of an upsert by item id: the ids as asked (an
/// item gone, or out of the corpus, has its row removed by them) and every
/// note's own (a short id, `t42`, or a legacy ref reads as the item's full
/// id), each once; notes for one item (two ids naming it) once.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
pub(crate) fn work_upsert_ids(
    notes: Vec<agent_index::pg::sync::SideNote>,
    asked: &[String],
) -> (Vec<agent_index::pg::sync::SideNote>, Vec<String>) {
    let mut seen = std::collections::HashSet::new();
    let notes: Vec<_> = notes
        .into_iter()
        .rev()
        .filter(|n| seen.insert(n.id.clone()))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let mut ids: Vec<String> = asked
        .iter()
        .map(|i| agent_index::pg::side::work_id(i))
        .chain(notes.iter().map(|n| n.id.clone()))
        .collect();
    ids.sort();
    ids.dedup();
    (notes, ids)
}

/// The work corpus's notes from `source` (every one, or `ids`'s).
pub(super) fn work_notes(
    ctx: &Ctx,
    source: &WorkSource<'_>,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    match source {
        WorkSource::Opened(store) => work_notes_from_store(store, projects, ids),
        WorkSource::Own(store) => work_notes_from_store(store, projects, ids),
        WorkSource::Hub => remote_work_notes(ctx, projects, ids),
    }
}
