//! The tasks page: fleet work items from the task store (`View::tasks`), filterable and
//! sortable, with rich detail when `agent task show <id> --json` has loaded.

use agent_manage::{DecisionRow, TaskDetail, TaskRow, View, human_age};
use chrono::{DateTime, Utc};

use crate::sort::{self, Natural, SortOrder, Value};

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
            text: format!("task store unavailable: {}", view.tasks_error),
        }];
    }
    if view.tasks.is_empty() {
        let text = if view.tasks_host.is_empty() {
            "no task store loaded".to_string()
        } else {
            format!("no tasks on {}", view.tasks_host)
        };
        return vec![TaskLine::Note { text }];
    }
    let mut idx: Vec<usize> = (0..view.tasks.len())
        .filter(|&i| matches_filter(&view.tasks[i], filter))
        .collect();
    if idx.is_empty() {
        return vec![TaskLine::Note {
            text: "no tasks match the filter".to_string(),
        }];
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
    idx.into_iter()
        .map(|index| TaskLine::Item { index })
        .collect()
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
    let state = if blocking > 0 {
        format!("{} ({blocking}d)", t.state)
    } else {
        t.state.clone()
    };
    TaskCells {
        id: t.id.clone(),
        priority: format!("p{}", t.priority),
        state,
        source: t.source.clone(),
        owner: t.owner.clone(),
        title: t.title.clone(),
    }
}

/// Full plain-text detail for task `index`, enriched with `full` (`agent task show --json`)
/// when loaded.
pub fn detail(view: &View, index: usize, full: Option<&TaskDetail>, now: DateTime<Utc>) -> String {
    let t = &view.tasks[index];
    let mut out = format!(
        "{} [{}] (p{}, v{})\n{}\n",
        t.id, t.state, t.priority, t.version, t.title
    );
    if !t.body.is_empty() {
        out.push('\n');
        out.push_str(&t.body);
        out.push('\n');
    }
    out.push('\n');
    if !t.source.is_empty() {
        out.push_str(&format!("source   {}\n", t.source));
    }
    if !t.parent_id.is_empty() {
        out.push_str(&format!("parent   {}\n", t.parent_id));
    }
    if !t.owner.is_empty() {
        let assigned = if !t.assigned_by.is_empty() && t.assigned_by != t.owner {
            format!(" (assigned by {})", t.assigned_by)
        } else {
            String::new()
        };
        out.push_str(&format!("owner    {}{assigned}\n", t.owner));
    } else {
        out.push_str("owner    unclaimed\n");
    }
    if !t.target_hosts.is_empty() {
        out.push_str(&format!("targets  {}\n", t.target_hosts.join(", ")));
    }
    if !t.installed_hosts.is_empty() {
        out.push_str(&format!("installed {}\n", t.installed_hosts.join(", ")));
    }
    if t.state == "blocked" {
        let prev = if t.prev_state.is_empty() {
            String::new()
        } else {
            format!(" (was {})", t.prev_state)
        };
        let reason = if t.blocked_reason.is_empty() {
            "(no reason)"
        } else {
            &t.blocked_reason
        };
        out.push_str(&format!("blocked  {reason}{prev}\n"));
    }
    if !t.green_revision.is_empty() {
        out.push_str(&format!(
            "green    {}\n",
            &t.green_revision[..t.green_revision.len().min(12)]
        ));
    }
    let created_age = human_age(&t.created_at, now);
    if !t.created_by.is_empty() || !created_age.is_empty() {
        let who = if t.created_by.is_empty() {
            "unknown"
        } else {
            &t.created_by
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
                "-"
            } else {
                &d.proof_kind
            };
            out.push_str(&format!(
                "  {} [{} kind={} needs={} proof={}{block}]: {}\n",
                d.id, d.status, d.kind, d.needs, proof, d.question
            ));
        }
    }

    if let Some(d) = full {
        if let Some(check) = &d.registered_check {
            out.push_str(&format!("\nRegistered check: {}\n", check.name));
        }
        if !d.deps.is_empty() {
            let deps: Vec<&str> = d.deps.iter().map(|x| x.depends_on.as_str()).collect();
            out.push_str(&format!("\nDepends on: {}\n", deps.join(", ")));
        }
        if !d.refs.is_empty() {
            out.push_str("\nRevision refs:\n");
            for r in &d.refs {
                let head = if r.is_head { " [head]" } else { "" };
                let pub_str = if r.published { "published" } else { "local" };
                let rev = &r.revision[..r.revision.len().min(12)];
                let line = if r.line.is_empty() {
                    String::new()
                } else {
                    format!(" {}", r.line)
                };
                out.push_str(&format!("  {}{line} {rev} ({pub_str}){head}\n", r.source));
            }
        }
        if !d.installs.is_empty() {
            out.push_str("\nInstalls:\n");
            for inst in &d.installs {
                let rev = &inst.build_revision[..inst.build_revision.len().min(12)];
                out.push_str(&format!("  {} {rev} ({})\n", inst.host, inst.source));
            }
        }
        if !d.install_skips.is_empty() {
            out.push_str("\nInstall waiting:\n");
            for (host, why) in &d.install_skips {
                out.push_str(&format!("  {host}: {why}\n"));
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
                    a.id, a.kind, a.ref_value, a.host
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
                out.push_str(&format!("  [{}] {}{when}: {}\n", n.kind, n.author, n.body));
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
}
