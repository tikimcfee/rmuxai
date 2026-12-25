//! Formatting helpers for task tables, task detail views, and artifact tables.

use std::fmt::Write as _;

use agent_base::config::{TasksConfig, format_duration_short};
use agent_bus::{TaskArtifact, TaskDetail, TaskItem, TaskKind};

use crate::cli::task_route::{clean_inline_multiline, clean_line, clean_multiline_indented};

use super::short_sha;

pub(super) fn waiting_target_count(it: &TaskItem) -> usize {
    it.target_hosts
        .iter()
        .filter(|target| {
            !it.installed_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(target))
        })
        .count()
}

#[cfg(test)]
pub(crate) fn format_task_table(items: &[TaskItem]) -> String {
    let show_waiting = items.iter().any(|it| waiting_target_count(it) > 0);
    format_task_table_with(items, show_waiting)
}

/// An item's badges for one table cell (design S0 §8): a report says so; the
/// check and landing name their revisions; installs show how many are still
/// waiting when `show_waiting`; active items append meter badges (`over-budget`,
/// `stale`).
fn item_badges(
    it: &TaskItem,
    show_waiting: bool,
    now: agent_bus::Time,
    tasks_cfg: &TasksConfig,
) -> String {
    let mut badges = Vec::new();
    if it.kind == TaskKind::Report {
        badges.push("report".to_string());
    }
    if !it.check_rev.is_empty() {
        if !it.head_rev.is_empty() && !it.head_rev.eq_ignore_ascii_case(&it.check_rev) {
            badges.push(format!("check-stale@{}", short_sha(&it.check_rev, 7)));
        } else {
            badges.push(format!("check@{}", short_sha(&it.check_rev, 7)));
        }
    }
    if !it.landed_rev.is_empty() {
        badges.push(format!("landed@{}", short_sha(&it.landed_rev, 7)));
    }
    if show_waiting && !it.target_hosts.is_empty() && !it.landed_rev.is_empty() {
        badges.push(format!(
            "installs {}/{}",
            it.target_hosts.len() - waiting_target_count(it),
            it.target_hosts.len()
        ));
    }
    for mb in agent_fleet::reconcile::task_meter_badges(it, now, tasks_cfg) {
        badges.push(mb.to_string());
    }
    if badges.is_empty() {
        "-".to_string()
    } else {
        badges.join(",")
    }
}

#[cfg(test)]
pub(crate) fn format_task_table_with(items: &[TaskItem], show_waiting: bool) -> String {
    format_task_table_with_cfg(
        items,
        show_waiting,
        agent_bus::time_now(),
        &TasksConfig::default(),
    )
}

pub(super) fn format_task_table_with_cfg(
    items: &[TaskItem],
    show_waiting: bool,
    now: agent_bus::Time,
    tasks_cfg: &TasksConfig,
) -> String {
    let mut out = format!(
        "{:<12} {:<9} {:<3} {:<18} {:<14} {:<30} {}\n",
        "ID", "STATE", "PRI", "OWNER", "SOURCE", "BADGES", "TITLE"
    );
    for it in items {
        let owner = if it.owner.is_empty() {
            "-".to_string()
        } else {
            clean_line(&it.owner)
        };
        let source = if it.source.is_empty() {
            "-".to_string()
        } else {
            clean_line(&it.source)
        };
        let _ = writeln!(
            out,
            "{:<12} {:<9} p{:<2} {:<18} {:<14} {:<30} {}",
            clean_line(&it.id),
            it.state.as_str(),
            it.priority,
            owner,
            source,
            item_badges(it, show_waiting, now, tasks_cfg),
            clean_line(&it.title),
        );
    }
    out
}

/// Writes the check, landing, and install summary badges for `format_task_detail`.
fn write_detail_badges(out: &mut String, d: &TaskDetail) {
    let it = &d.item;
    let item_source = it.source.trim();
    let head = d.refs.iter().find(|r| {
        r.is_head && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
    });
    let check = match (it.check_rev.is_empty(), head) {
        (true, _) => "none".to_string(),
        (false, Some(h)) if !h.revision.eq_ignore_ascii_case(&it.check_rev) => format!(
            "stale (passed at {}, head {})",
            short_sha(&it.check_rev, 12),
            short_sha(&h.revision, 12)
        ),
        (false, _) => format!("passed at {}", short_sha(&it.check_rev, 12)),
    };
    let _ = writeln!(out, "  check: {check}");
    if it.check_rev.is_empty() && !it.state.is_terminal() {
        if item_source.is_empty() {
            out.push_str(
                "  check script: none (set --source and run `agent task config checks set <source> <promoted-name>` on the store host)\n",
            );
        } else if let Some(chk) = &d.registered_check {
            let pin = if chk.sha256.is_empty() {
                String::new()
            } else {
                format!(" (pinned sha256={})", short_sha(&chk.sha256, 12))
            };
            let _ = writeln!(
                out,
                "  check script: {}{pin} — run `agent run --task {} [--dir DIR] {}`",
                clean_line(&chk.name),
                clean_line(&it.id),
                clean_line(&chk.name),
            );
        } else {
            let source = clean_line(item_source);
            let _ = writeln!(
                out,
                "  check script: none registered for {source} (run `agent task config checks set {source} <promoted-name>` on the store host)",
            );
        }
    }
    if !it.landed_rev.is_empty() {
        let _ = writeln!(out, "  landed: {}", short_sha(&it.landed_rev, 12));
        if !it.target_hosts.is_empty() {
            let waiting: Vec<String> = it
                .target_hosts
                .iter()
                .filter(|t| !it.installed_hosts.iter().any(|h| h.eq_ignore_ascii_case(t)))
                .map(|h| clean_line(h))
                .collect();
            let done = it.target_hosts.len() - waiting.len();
            if waiting.is_empty() {
                let _ = writeln!(out, "  installs: {done}/{}", it.target_hosts.len());
            } else {
                let _ = writeln!(
                    out,
                    "  installs: {done}/{} (waiting: {})",
                    it.target_hosts.len(),
                    waiting.join(", ")
                );
                if item_source.is_empty() {
                    out.push_str(
                        "  install check: none (set --source and run `agent task config sources set <source> <dir>` on the store host for automatic install checks)\n",
                    );
                } else if d.registered_source_dir.is_empty() {
                    let source = clean_line(item_source);
                    let _ = writeln!(
                        out,
                        "  install check: no checkout registered for {source} (run `agent task config sources set {source} <dir>` on the store host for automatic install checks)",
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "  install checkout: {}",
                        clean_line(&d.registered_source_dir)
                    );
                }
            }
        }
    }
}

/// Writes the `Installs:` section for `format_task_detail`.
fn write_detail_installs(out: &mut String, d: &TaskDetail) {
    let it = &d.item;
    if it.target_hosts.is_empty() && d.installs.is_empty() {
        return;
    }
    out.push_str("\nInstalls:\n");
    for target in &it.target_hosts {
        if let Some(inst) = d
            .installs
            .iter()
            .find(|ins| ins.host.eq_ignore_ascii_case(target))
        {
            let rev = short_sha(&inst.build_revision, 12);
            let _ = writeln!(
                out,
                "  {}: installed {} ({}) at {}",
                clean_line(target),
                rev,
                inst.source.as_str(),
                inst.installed_at.format_rfc3339_nano(),
            );
        } else if let Some((_, reason)) = d
            .install_skips
            .iter()
            .find(|(h, _)| h.eq_ignore_ascii_case(target))
        {
            let _ = writeln!(
                out,
                "  {}: waiting ({})",
                clean_line(target),
                clean_line(reason),
            );
        } else {
            let _ = writeln!(out, "  {}: waiting", clean_line(target));
        }
    }
    for inst in &d.installs {
        if it
            .target_hosts
            .iter()
            .any(|t| t.eq_ignore_ascii_case(&inst.host))
        {
            continue;
        }
        let rev = short_sha(&inst.build_revision, 12);
        let _ = writeln!(
            out,
            "  {}: installed {} ({}) at {} (not a current target)",
            clean_line(&inst.host),
            rev,
            inst.source.as_str(),
            inst.installed_at.format_rfc3339_nano(),
        );
    }
}

pub(crate) fn format_task_detail(d: &TaskDetail) -> String {
    let it = &d.item;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} [{}] (p{}, v{}): {}",
        clean_line(&it.id),
        it.state.as_str(),
        it.priority,
        it.version,
        clean_line(&it.title),
    );
    if !it.source.is_empty() {
        let _ = writeln!(out, "  source: {}", clean_line(&it.source));
    }
    if it.kind == TaskKind::Report {
        let from = if it.origin_host.is_empty() {
            String::new()
        } else {
            format!(" from {}", clean_line(&it.origin_host))
        };
        let _ = writeln!(out, "  report{from}");
    }
    // Badges (design S0 §8): the check against the current head, the
    // landing, and the installs still waiting.
    write_detail_badges(&mut out, d);
    if !it.resolution.is_empty() {
        let outcome = it
            .outcome
            .map(|o| format!(" [{}]", o.as_str()))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "  resolution{outcome}: {}",
            clean_inline_multiline(&it.resolution, "    ")
        );
    }
    for l in &it.links {
        let line = if l.task_id == it.id {
            match l.kind {
                agent_bus::TaskLinkKind::Resolves => {
                    format!("resolves {}", clean_line(&l.report_id))
                }
                agent_bus::TaskLinkKind::Duplicate => {
                    format!("duplicate of {}", clean_line(&l.report_id))
                }
            }
        } else {
            match l.kind {
                agent_bus::TaskLinkKind::Resolves => {
                    format!("resolved by {}", clean_line(&l.task_id))
                }
                agent_bus::TaskLinkKind::Duplicate => {
                    format!("duplicated by {}", clean_line(&l.task_id))
                }
            }
        };
        let _ = writeln!(out, "  link: {line}");
    }
    if !it.parent_id.is_empty() {
        let _ = writeln!(out, "  parent: {}", clean_line(&it.parent_id));
    }
    if !it.owner.is_empty() {
        let assigned = if it.assigned_by.is_empty() {
            String::new()
        } else {
            format!(" (assigned by {})", clean_line(&it.assigned_by))
        };
        let _ = writeln!(out, "  owner: {}{assigned}", clean_line(&it.owner));
    }
    if let Some(meter) = agent_fleet::reconcile::format_task_meter(it, agent_bus::time_now()) {
        let _ = writeln!(out, "  {meter}");
    } else if it.budget_secs > 0 {
        let _ = writeln!(
            out,
            "  budget: {}",
            format_duration_short(it.budget_secs as u64)
        );
    }
    if !it.target_hosts.is_empty() {
        let targets: Vec<String> = it.target_hosts.iter().map(|h| clean_line(h)).collect();
        let _ = writeln!(out, "  targets: {}", targets.join(", "));
    }
    if let Some(prev) = it.prev_state {
        let _ = writeln!(out, "  prev_state: {}", prev.as_str());
    }
    if !it.blocked_reason.is_empty() {
        let _ = writeln!(out, "  blocked_reason: {}", clean_line(&it.blocked_reason));
    }
    if it.awaiting_review {
        let _ = writeln!(out, "  awaiting_review: yes");
    }
    let _ = writeln!(
        out,
        "  created: {} by {}",
        it.created_at.format_rfc3339_nano(),
        clean_line(&it.created_by)
    );
    if !it.body.is_empty() {
        let _ = writeln!(out, "\n{}", clean_multiline_indented(&it.body, "  "));
    }
    if !d.refs.is_empty() {
        out.push_str("\nRefs:\n");
        for r in &d.refs {
            let head = if r.is_head { "*" } else { " " };
            let rev = short_sha(&r.revision, 12);
            let line = if r.line.is_empty() {
                "-".to_string()
            } else {
                clean_line(&r.line)
            };
            let _ = writeln!(
                out,
                "  {head} {} {} {} published={} verified_on={}  {}",
                clean_line(&r.source),
                line,
                rev,
                if r.published { "yes" } else { "no" },
                clean_line(&r.verified_on),
                clean_line(&r.subject),
            );
        }
    }
    if !d.deps.is_empty() {
        let deps: Vec<String> = d
            .deps
            .iter()
            .map(|dep| clean_line(&dep.depends_on))
            .collect();
        let _ = writeln!(out, "\nDepends on: {}", deps.join(", "));
    }
    if !d.children.is_empty() {
        out.push_str("\nChildren:\n");
        for c in &d.children {
            let _ = writeln!(
                out,
                "  {} [{}] {}",
                clean_line(&c.id),
                c.state.as_str(),
                clean_line(&c.title)
            );
        }
    }
    write_detail_installs(&mut out, d);
    if !d.artifacts.is_empty() {
        out.push_str("\nArtifacts:\n");
        for a in &d.artifacts {
            let status = if a.cleaned_at.is_zero() {
                "uncleaned"
            } else {
                "cleaned"
            };
            let _ = writeln!(
                out,
                "  #{} [{}] {} on {}: {}",
                a.id,
                status,
                a.kind.as_str(),
                clean_line(&a.host),
                clean_line(&a.ref_value),
            );
        }
    }
    if !d.notes.is_empty() {
        out.push_str("\nNotes:\n");
        for n in &d.notes {
            let _ = writeln!(
                out,
                "  {} [{}] {}: {}",
                n.created_at.format_rfc3339_nano(),
                n.kind.as_str(),
                clean_line(&n.author),
                clean_inline_multiline(&n.body, "    "),
            );
        }
    }
    out
}

pub(super) fn format_artifact_table(arts: &[TaskArtifact]) -> String {
    let mut out = format!(
        "{:<5} {:<12} {:<10} {:<12} {:<10} {}\n",
        "ID", "ITEM", "KIND", "HOST", "STATUS", "REF"
    );
    for a in arts {
        let status = if a.cleaned_at.is_zero() {
            "uncleaned"
        } else {
            "cleaned"
        };
        let _ = writeln!(
            out,
            "{:<5} {:<12} {:<10} {:<12} {:<10} {}",
            a.id,
            clean_line(&a.item_id),
            a.kind.as_str(),
            clean_line(&a.host),
            status,
            clean_line(&a.ref_value),
        );
    }
    out
}
