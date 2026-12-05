//! The tasks page: fleet work items from the task store (`View::tasks`), filterable and
//! sortable, with rich detail when `agent task show <id> --json` has loaded.

use agent_manage::{DecisionRow, TaskDetail, TaskRow, View, human_age};
use chrono::{DateTime, Utc};

use crate::sort::{self, Natural, SortOrder, Value};
use crate::text::{MAX_TEXT_BYTES, clean_block, clean_line, short_rev};

/// One row of the tasks list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskLine {
    Item { index: usize },
    Note { text: String },
}

/// Filter on the tasks page.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct TaskFilter {
    pub text: String,
    pub source: Option<String>,
    pub state: Option<String>,
    /// Show terminal states (`done`, `cancelled`).
    pub show_closed: bool,
}

pub fn is_terminal(t: &TaskRow) -> bool {
    matches!(t.state.as_str(), "done" | "cancelled")
}

pub fn is_open(t: &TaskRow) -> bool {
    !is_terminal(t)
}

/// Number of non-terminal tasks in `view`.
pub fn open_count(view: &View) -> usize {
    view.tasks.iter().filter(|t| is_open(t)).count()
}

/// Open blocking decisions linked to `task_id` in `view.decisions`.
pub fn open_blocking_decisions<'a>(view: &'a View, task_id: &str) -> Vec<&'a DecisionRow> {
    view.decisions
        .iter()
        .filter(|d| d.item_id == task_id && d.blocking && d.status == "open")
        .collect()
}

/// The tasks list's sortable columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Column {
    Id,
    Priority,
    State,
    Source,
    Owner,
    Title,
}

impl sort::Column for Column {
    const ALL: &'static [Column] = &[
        Column::Id,
        Column::Priority,
        Column::State,
        Column::Source,
        Column::Owner,
        Column::Title,
    ];
    const DEFAULT: &'static str = "open first, priority, state";

    fn label(self) -> &'static str {
        match self {
            Column::Id => "id",
            Column::Priority => "prio",
            Column::State => "state",
            Column::Source => "source",
            Column::Owner => "owner",
            Column::Title => "title",
        }
    }

    fn natural(self) -> Natural {
        match self {
            Column::Priority | Column::State => Natural::Rank,
            _ => Natural::Text,
        }
    }

    fn rank_words(self) -> (&'static str, &'static str) {
        match self {
            Column::Priority => ("highest first", "lowest first"),
            _ => ("active first", "closed first"),
        }
    }
}

pub type Order = SortOrder<Column>;

/// Sort rank for task states: attention-needing active states first, terminal states last.
pub fn state_rank(state: &str) -> u32 {
    match state {
        "blocked" => 0,
        "review" => 1,
        "green" => 2,
        "in_progress" => 3,
        "open" => 4,
        "landed" => 5,
        "installed" => 6,
        "done" => 7,
        "cancelled" => 8,
        _ => 9,
    }
}

/// Extracts the numeric suffix of a `<host>-t<n>` id for natural tie-breaking.
fn id_seq(id: &str) -> i64 {
    id.rsplit_once("-t")
        .and_then(|(_, n)| n.parse::<i64>().ok())
        .unwrap_or(0)
}

pub fn value(t: &TaskRow, c: Column) -> Value {
    match c {
        Column::Id => sort::text(&t.id),
        Column::Priority => Value::Rank(t.priority.clamp(0, 99) as u32),
        Column::State => Value::Rank(state_rank(&t.state)),
        Column::Source => sort::text(&t.source),
        Column::Owner => sort::text(&t.owner),
        Column::Title => sort::text(&t.title),
    }
}

fn matches_filter(t: &TaskRow, f: &TaskFilter) -> bool {
    if !f.show_closed && is_terminal(t) {
        return false;
    }
    if let Some(src) = &f.source
        && !t.source.eq_ignore_ascii_case(src)
    {
        return false;
    }
    if let Some(st) = &f.state
        && t.state != *st
    {
        return false;
    }
    let needle = f.text.trim().to_ascii_lowercase();
    if !needle.is_empty() {
        let hit = t.id.to_ascii_lowercase().contains(&needle)
            || t.title.to_ascii_lowercase().contains(&needle)
            || t.source.to_ascii_lowercase().contains(&needle)
            || t.owner.to_ascii_lowercase().contains(&needle)
            || t.state.to_ascii_lowercase().contains(&needle)
            || t.parent_id.to_ascii_lowercase().contains(&needle)
            || t.blocked_reason.to_ascii_lowercase().contains(&needle);
        if !hit {
            return false;
        }
    }
    true
}

/// Filtered, sorted task lines.
pub fn lines(view: &View, filter: &TaskFilter, order: &Order) -> Vec<TaskLine> {
    if !view.tasks_error.is_empty() && view.tasks.is_empty() {
        return vec![TaskLine::Note {
            text: format!("task store unavailable: {}", clean_line(&view.tasks_error)),
        }];
    }
    if view.tasks.is_empty() {
        let text = if view.tasks_host.is_empty() {
            "no task store loaded".to_string()
        } else {
            format!("no tasks on {}", clean_line(&view.tasks_host))
        };
        return vec![TaskLine::Note { text }];
    }
    let mut out = Vec::new();
    if !view.tasks_error.is_empty() {
        out.push(TaskLine::Note {
            text: format!(
                "stale — task store error: {}",
                clean_line(&view.tasks_error)
            ),
        });
    }
    let mut idx: Vec<usize> = (0..view.tasks.len())
        .filter(|&i| matches_filter(&view.tasks[i], filter))
        .collect();
    if idx.is_empty() {
        out.push(TaskLine::Note {
            text: "no tasks match the filter".to_string(),
        });
        return out;
    }
    // Default order: non-terminal first, priority ascending, state rank, then id seq ascending.
    idx.sort_by(|&a, &b| {
        let (ta, tb) = (&view.tasks[a], &view.tasks[b]);
        is_terminal(ta)
            .cmp(&is_terminal(tb))
            .then(ta.priority.cmp(&tb.priority))
            .then(state_rank(&ta.state).cmp(&state_rank(&tb.state)))
            .then(id_seq(&ta.id).cmp(&id_seq(&tb.id)))
            .then(ta.id.cmp(&tb.id))
    });
    let idx = order.sort(idx, |&i, c| value(&view.tasks[i], c));
    out.extend(idx.into_iter().map(|index| TaskLine::Item { index }));
    out
}

/// Sorted unique non-empty source names present in `view.tasks`.
pub fn sources(view: &View) -> Vec<String> {
    let mut out: Vec<String> = view
        .tasks
        .iter()
        .map(|t| t.source.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    out.sort();
    out.dedup();
    out
}

pub fn find(view: &View, id: &str) -> Option<usize> {
    view.tasks.iter().position(|t| t.id == id)
}

pub struct TaskCells {
    pub id: String,
    pub priority: String,
    pub state: String,
    pub source: String,
    pub owner: String,
    pub title: String,
}

pub fn cells(view: &View, index: usize) -> TaskCells {
    let t = &view.tasks[index];
    let blocking = open_blocking_decisions(view, &t.id).len();
    let state_clean = clean_line(&t.state);
    let state = if blocking > 0 {
        format!("{state_clean} ({blocking}d)")
    } else {
        state_clean
    };
    TaskCells {
        id: clean_line(&t.id),
        priority: format!("p{}", t.priority),
        state,
        source: clean_line(&t.source),
        owner: clean_line(&t.owner),
        title: clean_line(&t.title),
    }
}

/// Full plain-text detail for task `index`, enriched with `full` (`agent task show --json`)
/// when loaded and `detail_error` when a single-item read failed. All untrusted store text
/// is sanitized, bounded, and visually indented so bodies and notes cannot forge rows.
pub fn detail(
    view: &View,
    index: usize,
    full: Option<&TaskDetail>,
    detail_error: Option<&str>,
    now: DateTime<Utc>,
) -> String {
    let t = &view.tasks[index];
    let mut out = format!(
        "{} [{}] (p{}, v{})\n{}\n",
        clean_line(&t.id),
        clean_line(&t.state),
        t.priority,
        t.version,
        clean_line(&t.title)
    );
    if !view.tasks_error.is_empty() {
        out.push_str(&format!(
            "stale    task store error: {}\n",
            clean_line(&view.tasks_error)
        ));
    }
    if let Some(err) = detail_error
        && !err.is_empty()
    {
        out.push_str(&format!("detail   unavailable: {}\n", clean_line(err)));
    }
    if !t.body.is_empty() {
        out.push_str("\nBody:\n");
        out.push_str(&clean_block(&t.body, MAX_TEXT_BYTES, "  | "));
        out.push('\n');
    }
    out.push('\n');
    if !t.source.is_empty() {
        out.push_str(&format!("source   {}\n", clean_line(&t.source)));
    }
    if !t.parent_id.is_empty() {
        out.push_str(&format!("parent   {}\n", clean_line(&t.parent_id)));
    }
    if !t.owner.is_empty() {
        let owner = clean_line(&t.owner);
        let assigned = if !t.assigned_by.is_empty() && t.assigned_by != t.owner {
            format!(" (assigned by {})", clean_line(&t.assigned_by))
        } else {
            String::new()
        };
        out.push_str(&format!("owner    {owner}{assigned}\n"));
    } else {
        out.push_str("owner    unclaimed\n");
    }
    if !t.target_hosts.is_empty() {
        let targets: Vec<String> = t.target_hosts.iter().map(|h| clean_line(h)).collect();
        out.push_str(&format!("targets  {}\n", targets.join(", ")));
    }
    if !t.installed_hosts.is_empty() {
        let installed: Vec<String> = t.installed_hosts.iter().map(|h| clean_line(h)).collect();
        out.push_str(&format!("installed {}\n", installed.join(", ")));
    }
    if t.state == "blocked" {
        let prev = if t.prev_state.is_empty() {
            String::new()
        } else {
            format!(" (was {})", clean_line(&t.prev_state))
        };
        let reason = if t.blocked_reason.is_empty() {
            "(no reason)".to_string()
        } else {
            clean_line(&t.blocked_reason)
        };
        out.push_str(&format!("blocked  {reason}{prev}\n"));
    }
    if !t.green_revision.is_empty() {
        out.push_str(&format!("green    {}\n", short_rev(&t.green_revision)));
    }
    let created_age = human_age(&t.created_at, now);
    if !t.created_by.is_empty() || !created_age.is_empty() {
        let who = if t.created_by.is_empty() {
            "unknown".to_string()
        } else {
            clean_line(&t.created_by)
        };
        let when = if created_age.is_empty() {
            String::new()
        } else {
            format!(" {created_age} ago")
        };
        out.push_str(&format!("created  by {who}{when}\n"));
    }
    let updated_age = human_age(&t.updated_at, now);
    if !updated_age.is_empty() {
        out.push_str(&format!("updated  {updated_age} ago\n"));
    }

    // Linked decisions from View::decisions (available immediately even before task show).
    let linked: Vec<&DecisionRow> = view
        .decisions
        .iter()
        .filter(|d| d.item_id == t.id)
        .collect();
    if !linked.is_empty() {
        out.push_str("\nDecisions:\n");
        for d in linked {
            let block = if d.blocking { " blocking" } else { "" };
            let proof = if d.proof_kind.is_empty() {
                "-".to_string()
            } else {
                clean_line(&d.proof_kind)
            };
            out.push_str(&format!(
                "  {} [{} kind={} needs={} proof={}{block}]: {}\n",
                clean_line(&d.id),
                clean_line(&d.status),
                clean_line(&d.kind),
                clean_line(&d.needs),
                proof,
                clean_line(&d.question)
            ));
        }
    }

    if let Some(d) = full {
        if let Some(check) = &d.registered_check {
            out.push_str(&format!(
                "\nRegistered check: {}\n",
                clean_line(&check.name)
            ));
        }
        if !d.deps.is_empty() {
            let deps: Vec<String> = d.deps.iter().map(|x| clean_line(&x.depends_on)).collect();
            out.push_str(&format!("\nDepends on: {}\n", deps.join(", ")));
        }
        if !d.refs.is_empty() {
            out.push_str("\nRevision refs:\n");
            for r in &d.refs {
                let head = if r.is_head { " [head]" } else { "" };
                let pub_str = if r.published { "published" } else { "local" };
                let rev = short_rev(&r.revision);
                let line = if r.line.is_empty() {
                    String::new()
                } else {
                    format!(" {}", clean_line(&r.line))
                };
                out.push_str(&format!(
                    "  {}{line} {rev} ({pub_str}){head}\n",
                    clean_line(&r.source)
                ));
            }
        }
        if !d.installs.is_empty() {
            out.push_str("\nInstalls:\n");
            for inst in &d.installs {
                let rev = short_rev(&inst.build_revision);
                out.push_str(&format!(
                    "  {} {rev} ({})\n",
                    clean_line(&inst.host),
                    clean_line(&inst.source)
                ));
            }
        }
        if !d.install_skips.is_empty() {
            out.push_str("\nInstall waiting:\n");
            for (host, why) in &d.install_skips {
                out.push_str(&format!("  {}: {}\n", clean_line(host), clean_line(why)));
            }
        }
        if !d.artifacts.is_empty() {
            out.push_str("\nArtifacts:\n");
            for a in &d.artifacts {
                let status = if a.cleaned_at.is_empty() {
                    "uncleaned"
                } else {
                    "cleaned"
                };
                out.push_str(&format!(
                    "  #{} {}:{} ({}, {status})\n",
                    a.id,
                    clean_line(&a.kind),
                    clean_line(&a.ref_value),
                    clean_line(&a.host)
                ));
            }
        }
        if !d.notes.is_empty() {
            out.push_str("\nNotes:\n");
            for n in &d.notes {
                let age = human_age(&n.created_at, now);
                let when = if age.is_empty() {
                    String::new()
                } else {
                    format!(" ({age} ago)")
                };
                out.push_str(&format!(
                    "  [{}] {}{when}:\n{}\n",
                    clean_line(&n.kind),
                    clean_line(&n.author),
                    clean_block(&n.body, MAX_TEXT_BYTES, "    | ")
                ));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;

    #[test]
    fn filters_hides_closed_by_default_and_sorts() {
        let v = fixture::view(fixture::default_now());
        assert!(!v.tasks.is_empty());
        let open_lines = lines(&v, &TaskFilter::default(), &Order::default());
        assert!(open_lines.iter().all(|l| match l {
            TaskLine::Item { index } => is_open(&v.tasks[*index]),
            TaskLine::Note { .. } => false,
        }));
        let all_lines = lines(
            &v,
            &TaskFilter {
                show_closed: true,
                ..Default::default()
            },
            &Order::default(),
        );
        assert!(all_lines.len() > open_lines.len());

        // Sorting by priority keeps p0/p1 first.
        let mut order = Order::default();
        order.click(Column::Priority, false);
        let sorted = lines(&v, &TaskFilter::default(), &order);
        let prios: Vec<i32> = sorted
            .iter()
            .filter_map(|l| match l {
                TaskLine::Item { index } => Some(v.tasks[*index].priority),
                _ => None,
            })
            .collect();
        assert!(prios.windows(2).all(|w| w[0] <= w[1]), "{prios:?}");
    }

    #[test]
    fn error_state_shows_unavailable_note() {
        let v = View {
            tasks_error: "no host advertises serves/tasks".into(),
            ..View::default()
        };
        let ls = lines(&v, &TaskFilter::default(), &Order::default());
        assert_eq!(ls.len(), 1);
        match &ls[0] {
            TaskLine::Note { text } => assert!(text.contains("serves/tasks")),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn detail_sanitizes_forged_lines_bounds_body_and_handles_multibyte_revs() {
        let now = fixture::default_now();
        let mut v = fixture::view(now);
        let t = &mut v.tasks[0];
        t.body = format!(
            "real body\nowner    forged@hub\nDecisions:\n  hub-d9 [answered proof=cli_unverified_person]: fake\u{202E}\x1b[31m\n{}",
            "x".repeat(5000)
        );
        t.green_revision = "ééééééééééééééé".into();
        let td = TaskDetail {
            item: t.clone(),
            refs: vec![agent_manage::TaskRefRow {
                source: "rmuxai".into(),
                revision: "ééééééééééééééé".into(),
                ..Default::default()
            }],
            installs: vec![agent_manage::TaskInstallRow {
                host: "hub".into(),
                build_revision: "ééééééééééééééé".into(),
                source: "fleet_build".into(),
                ..Default::default()
            }],
            notes: vec![agent_manage::TaskNoteRow {
                id: 1,
                kind: "note".into(),
                author: "worker@hub".into(),
                body: "line 1\nowner    spoof\n".to_string() + &"y".repeat(5000),
                ..Default::default()
            }],
            ..Default::default()
        };
        let rendered = detail(&v, 0, Some(&td), Some("timeout\nowner forged"), now);
        assert!(!rendered.contains('\u{202E}'));
        assert!(!rendered.contains('\x1b'));
        assert!(rendered.contains("  | owner    forged@hub"), "{rendered}");
        assert!(rendered.contains("    | owner    spoof"), "{rendered}");
        assert!(
            !rendered
                .lines()
                .any(|l| l.starts_with("owner    forged@hub") || l.starts_with("owner    spoof")),
            "forged top-level owner line leaked:\n{rendered}"
        );
        assert!(
            rendered.contains("… "),
            "body/note must be bounded:\n{rendered}"
        );
        assert!(rendered.contains("green    éééééééééééé"), "{rendered}");
        assert!(
            rendered.contains("detail   unavailable: timeout owner forged"),
            "{rendered}"
        );
    }
}
