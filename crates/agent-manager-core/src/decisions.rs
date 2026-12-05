//! The decisions page: operator decisions from the task store (`View::decisions`),
//! always displaying `kind`, `needs`, `proof_kind`, `answer_kind`, and relay provenance.

use agent_manage::{DecisionDetail, DecisionRow, View, human_age};
use chrono::{DateTime, Utc};

use crate::sort::{self, Natural, SortOrder, Value};

/// One row of the decisions list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionLine {
    Item { index: usize },
    Note { text: String },
}

pub fn is_open(d: &DecisionRow) -> bool {
    d.status == "open"
}

/// Number of open decisions in `view` (also drives topbar badges).
pub fn open_count(view: &View) -> usize {
    view.decisions.iter().filter(|d| is_open(d)).count()
}

/// The decisions list's sortable columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Column {
    Id,
    Status,
    Kind,
    Needs,
    Task,
    Question,
}

impl sort::Column for Column {
    const ALL: &'static [Column] = &[
        Column::Id,
        Column::Status,
        Column::Kind,
        Column::Needs,
        Column::Task,
        Column::Question,
    ];
    const DEFAULT: &'static str = "open first, blocking, person first";

    fn label(self) -> &'static str {
        match self {
            Column::Id => "id",
            Column::Status => "status",
            Column::Kind => "kind",
            Column::Needs => "needs",
            Column::Task => "task",
            Column::Question => "question",
        }
    }

    fn natural(self) -> Natural {
        match self {
            Column::Status | Column::Needs => Natural::Rank,
            _ => Natural::Text,
        }
    }

    fn rank_words(self) -> (&'static str, &'static str) {
        match self {
            Column::Needs => ("person first", "relay first"),
            _ => ("open first", "answered first"),
        }
    }
}

pub type Order = SortOrder<Column>;

pub fn status_rank(status: &str) -> u32 {
    match status {
        "open" => 0,
        "answered" => 1,
        _ => 2,
    }
}

pub fn needs_rank(needs: &str) -> u32 {
    match needs {
        "signed" => 0,
        "person" => 1,
        "relay" => 2,
        _ => 3,
    }
}

fn id_seq(id: &str) -> i64 {
    id.rsplit_once("-d")
        .and_then(|(_, n)| n.parse::<i64>().ok())
        .unwrap_or(0)
}

pub fn value(d: &DecisionRow, c: Column) -> Value {
    match c {
        Column::Id => sort::text(&d.id),
        Column::Status => Value::Rank(status_rank(&d.status)),
        Column::Kind => sort::text(&d.kind),
        Column::Needs => Value::Rank(needs_rank(&d.needs)),
        Column::Task => sort::text(&d.item_id),
        Column::Question => sort::text(&d.question),
    }
}

/// Filtered, sorted decision lines.
pub fn lines(view: &View, show_answered: bool, order: &Order) -> Vec<DecisionLine> {
    if !view.tasks_error.is_empty() && view.decisions.is_empty() {
        return vec![DecisionLine::Note {
            text: format!("task store unavailable: {}", view.tasks_error),
        }];
    }
    if view.decisions.is_empty() {
        let text = if view.tasks_host.is_empty() {
            "no task store loaded".to_string()
        } else {
            format!("no decisions on {}", view.tasks_host)
        };
        return vec![DecisionLine::Note { text }];
    }
    let mut idx: Vec<usize> = (0..view.decisions.len())
        .filter(|&i| show_answered || is_open(&view.decisions[i]))
        .collect();
    if idx.is_empty() {
        return vec![DecisionLine::Note {
            text: "no open decisions (check 'show answered' for history)".to_string(),
        }];
    }
    idx.sort_by(|&a, &b| {
        let (da, db) = (&view.decisions[a], &view.decisions[b]);
        status_rank(&da.status)
            .cmp(&status_rank(&db.status))
            .then(db.blocking.cmp(&da.blocking))
            .then(needs_rank(&da.needs).cmp(&needs_rank(&db.needs)))
            .then(id_seq(&db.id).cmp(&id_seq(&da.id)))
            .then(db.id.cmp(&da.id))
    });
    let idx = order.sort(idx, |&i, c| value(&view.decisions[i], c));
    idx.into_iter()
        .map(|index| DecisionLine::Item { index })
        .collect()
}

pub fn find(view: &View, id: &str) -> Option<usize> {
    view.decisions.iter().position(|d| d.id == id)
}

pub struct DecisionCells {
    pub id: String,
    pub status: String,
    pub kind: String,
    pub needs: String,
    pub task: String,
    pub question: String,
}

pub fn cells(d: &DecisionRow) -> DecisionCells {
    let task = if d.item_id.is_empty() {
        String::new()
    } else if d.blocking {
        format!("{}!", d.item_id)
    } else {
        d.item_id.clone()
    };
    DecisionCells {
        id: d.id.clone(),
        status: d.status.clone(),
        kind: d.kind.clone(),
        needs: d.needs.clone(),
        task,
        question: d.question.clone(),
    }
}

/// Full plain-text detail for decision `index`. Always shows `kind`, `needs`, `proof_kind`,
/// `answer_kind`, and relay source (matching `docs/TASKS.md` sections 5 and 11).
pub fn detail(
    view: &View,
    index: usize,
    full: Option<&DecisionDetail>,
    now: DateTime<Utc>,
) -> String {
    let d = &view.decisions[index];
    let proof = if d.proof_kind.is_empty() {
        "none"
    } else {
        &d.proof_kind
    };
    let answer_kind = if d.status == "answered" && !d.answer_kind.is_empty() {
        d.answer_kind.as_str()
    } else {
        "none"
    };

    let mut out = format!("{} [{}]\n{}\n\n", d.id, d.status, d.question);
    out.push_str(&format!("kind         {}\n", d.kind));
    out.push_str(&format!("needs        {}\n", d.needs));
    out.push_str(&format!("proof_kind   {proof}\n"));
    out.push_str(&format!("answer_kind  {answer_kind}\n"));
    if d.recorded_after_fact {
        if !d.relayed_msg_at.is_empty() {
            out.push_str(&format!(
                "recorded     after the fact (message from {})\n",
                d.relayed_msg_at
            ));
        } else {
            out.push_str("recorded     after the fact\n");
        }
    }
    if !d.item_id.is_empty() {
        let block = if d.blocking { " (blocking)" } else { "" };
        out.push_str(&format!("task         {}{block}\n", d.item_id));
    }
    let asked_age = human_age(&d.asked_at, now);
    let when = if asked_age.is_empty() {
        String::new()
    } else {
        format!(" {asked_age} ago")
    };
    out.push_str(&format!("asked        by {}{when}\n", d.asked_by));
    if !d.recommendation.is_empty() {
        out.push_str(&format!("recommend    {}\n", d.recommendation));
    }
    if !d.options.is_empty() {
        out.push_str("\nOptions:\n");
        for opt in &d.options {
            if opt.detail.is_empty() {
                out.push_str(&format!("  {}: {}\n", opt.key, opt.label));
            } else {
                out.push_str(&format!("  {}: {} — {}\n", opt.key, opt.label, opt.detail));
            }
        }
    }
    if d.status == "answered" {
        out.push('\n');
        let ans_age = human_age(&d.answered_at, now);
        let ans_when = if ans_age.is_empty() {
            String::new()
        } else {
            format!(" {ans_age} ago")
        };
        let host = if d.answered_host.is_empty() {
            String::new()
        } else {
            format!(" (host {})", d.answered_host)
        };
        out.push_str(&format!(
            "answered     by {}{host}{ans_when}\n",
            d.answered_by
        ));
        if !d.chosen_option.is_empty() {
            out.push_str(&format!("chosen       {}\n", d.chosen_option));
        }
        if d.proof_kind == "relayed" {
            out.push_str(&format!(
                "relayed      from {} (ref {})\n",
                d.relayed_from_host, d.relayed_msg_ref
            ));
        }
        if let Some(full) = full
            && !full.shared_msg_decisions.is_empty()
        {
            out.push_str(&format!(
                "shared ref   {}\n",
                full.shared_msg_decisions.join(", ")
            ));
        }
        let summary_tag = if d.answer_kind == "summary" {
            " (summary)"
        } else {
            ""
        };
        out.push_str(&format!("answer{summary_tag}:\n  {}\n", d.answer_verbatim));
    }
    if let Some(full) = full
        && !full.notes.is_empty()
    {
        let suffix = if is_open(d) {
            format!(" (non-closing — awaiting {} confirmation)", d.needs)
        } else {
            String::new()
        };
        out.push_str(&format!("\nNotes{suffix}:\n"));
        for n in &full.notes {
            let age = human_age(&n.created_at, now);
            let when = if age.is_empty() {
                String::new()
            } else {
                format!(" ({age} ago)")
            };
            out.push_str(&format!(
                "  #{} {} ({}){when}: {}\n",
                n.id, n.author, n.host, n.body
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;

    #[test]
    fn open_first_and_detail_always_shows_provenance() {
        let now = fixture::default_now();
        let v = fixture::view(now);
        assert!(open_count(&v) > 0);
        let open_ls = lines(&v, false, &Order::default());
        assert!(open_ls.iter().all(|l| match l {
            DecisionLine::Item { index } => is_open(&v.decisions[*index]),
            DecisionLine::Note { .. } => false,
        }));
        let all_ls = lines(&v, true, &Order::default());
        assert!(all_ls.len() > open_ls.len());
        // Every decision's detail shows kind, needs, proof_kind, and answer_kind.
        for i in 0..v.decisions.len() {
            let text = detail(&v, i, None, now);
            assert!(text.contains("kind         "), "{text}");
            assert!(text.contains("needs        "), "{text}");
            assert!(text.contains("proof_kind   "), "{text}");
            assert!(text.contains("answer_kind  "), "{text}");
        }
    }
}
