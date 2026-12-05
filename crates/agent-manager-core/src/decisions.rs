//! The decisions page: operator decisions from the task store (`View::decisions`),
//! always displaying `kind`, `needs`, `proof_kind`, `answer_kind`, and relay provenance.

use agent_manage::{DecisionDetail, DecisionRow, View, human_age};
use chrono::{DateTime, Utc};

use crate::sort::{self, Natural, SortOrder, Value};
use crate::text::{MAX_TEXT_BYTES, clean_block, clean_line};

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
    if !view.decisions_error.is_empty() && view.decisions.is_empty() {
        return vec![DecisionLine::Note {
            text: format!(
                "decision store unavailable: {}",
                clean_line(&view.decisions_error)
            ),
        }];
    }
    if view.decisions.is_empty() {
        let text = if view.tasks_host.is_empty() {
            "no task store loaded".to_string()
        } else {
            format!("no decisions on {}", clean_line(&view.tasks_host))
        };
        return vec![DecisionLine::Note { text }];
    }
    let mut out = Vec::new();
    if !view.decisions_error.is_empty() {
        out.push(DecisionLine::Note {
            text: format!(
                "stale — decision store error: {}",
                clean_line(&view.decisions_error)
            ),
        });
    }
    let mut idx: Vec<usize> = (0..view.decisions.len())
        .filter(|&i| show_answered || is_open(&view.decisions[i]))
        .collect();
    if idx.is_empty() {
        out.push(DecisionLine::Note {
            text: "no open decisions (check 'show answered' for history)".to_string(),
        });
        return out;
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
    out.extend(idx.into_iter().map(|index| DecisionLine::Item { index }));
    out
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
    let item = clean_line(&d.item_id);
    let task = if item.is_empty() {
        String::new()
    } else if d.blocking {
        format!("{item}!")
    } else {
        item
    };
    DecisionCells {
        id: clean_line(&d.id),
        status: clean_line(&d.status),
        kind: clean_line(&d.kind),
        needs: clean_line(&d.needs),
        task,
        question: clean_line(&d.question),
    }
}

/// Full plain-text detail for decision `index`. Always shows `kind`, `needs`, `proof_kind`,
/// `answer_kind`, and relay source (matching `docs/TASKS.md` sections 5 and 11). All
/// untrusted store text is sanitized, bounded, and visually indented so notes and answers
/// cannot forge top-level provenance rows.
pub fn detail(
    view: &View,
    index: usize,
    full: Option<&DecisionDetail>,
    detail_error: Option<&str>,
    now: DateTime<Utc>,
) -> String {
    let d = &view.decisions[index];
    let proof = if d.proof_kind.is_empty() {
        "none".to_string()
    } else {
        clean_line(&d.proof_kind)
    };
    let answer_kind = if d.status == "answered" && !d.answer_kind.is_empty() {
        clean_line(&d.answer_kind)
    } else {
        "none".to_string()
    };

    let mut out = format!(
        "{} [{}]\n{}\n\n",
        clean_line(&d.id),
        clean_line(&d.status),
        clean_line(&d.question)
    );
    if !view.decisions_error.is_empty() {
        out.push_str(&format!(
            "stale        decision store error: {}\n",
            clean_line(&view.decisions_error)
        ));
    }
    if let Some(err) = detail_error
        && !err.is_empty()
    {
        out.push_str(&format!("detail       unavailable: {}\n", clean_line(err)));
    }
    out.push_str(&format!("kind         {}\n", clean_line(&d.kind)));
    out.push_str(&format!("needs        {}\n", clean_line(&d.needs)));
    out.push_str(&format!("proof_kind   {proof}\n"));
    out.push_str(&format!("answer_kind  {answer_kind}\n"));
    if d.recorded_after_fact {
        if !d.relayed_msg_at.is_empty() {
            out.push_str(&format!(
                "recorded     after the fact (message from {})\n",
                clean_line(&d.relayed_msg_at)
            ));
        } else {
            out.push_str("recorded     after the fact\n");
        }
    }
    if !d.item_id.is_empty() {
        let block = if d.blocking { " (blocking)" } else { "" };
        out.push_str(&format!("task         {}{block}\n", clean_line(&d.item_id)));
    }
    let asked_age = human_age(&d.asked_at, now);
    let when = if asked_age.is_empty() {
        String::new()
    } else {
        format!(" {asked_age} ago")
    };
    out.push_str(&format!(
        "asked        by {}{when}\n",
        clean_line(&d.asked_by)
    ));
    if !d.recommendation.is_empty() {
        out.push_str(&format!("recommend    {}\n", clean_line(&d.recommendation)));
    }
    if !d.options.is_empty() {
        out.push_str("\nOptions:\n");
        for opt in &d.options {
            let key = clean_line(&opt.key);
            let label = clean_line(&opt.label);
            if opt.detail.is_empty() {
                out.push_str(&format!("  {key}: {label}\n"));
            } else {
                out.push_str(&format!("  {key}: {label} — {}\n", clean_line(&opt.detail)));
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
            format!(" (host {})", clean_line(&d.answered_host))
        };
        out.push_str(&format!(
            "answered     by {}{host}{ans_when}\n",
            clean_line(&d.answered_by)
        ));
        if !d.chosen_option.is_empty() {
            out.push_str(&format!("chosen       {}\n", clean_line(&d.chosen_option)));
        }
        if d.proof_kind == "relayed" {
            out.push_str(&format!(
                "relayed      from {} (ref {})\n",
                clean_line(&d.relayed_from_host),
                clean_line(&d.relayed_msg_ref)
            ));
        }
        if let Some(full) = full
            && !full.shared_msg_decisions.is_empty()
        {
            let shared: Vec<String> = full
                .shared_msg_decisions
                .iter()
                .map(|s| clean_line(s))
                .collect();
            out.push_str(&format!("shared ref   {}\n", shared.join(", ")));
        }
        let summary_tag = if d.answer_kind == "summary" {
            " (summary)"
        } else {
            ""
        };
        out.push_str(&format!(
            "answer{summary_tag}:\n{}\n",
            clean_block(&d.answer_verbatim, MAX_TEXT_BYTES, "  | ")
        ));
    }
    if let Some(full) = full
        && !full.notes.is_empty()
    {
        let suffix = if is_open(d) {
            format!(
                " (non-closing — awaiting {} confirmation)",
                clean_line(&d.needs)
            )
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
                "  #{} {} ({}){when}:\n{}\n",
                n.id,
                clean_line(&n.author),
                clean_line(&n.host),
                clean_block(&n.body, MAX_TEXT_BYTES, "    | ")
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
            let text = detail(&v, i, None, None, now);
            assert!(text.contains("kind         "), "{text}");
            assert!(text.contains("needs        "), "{text}");
            assert!(text.contains("proof_kind   "), "{text}");
            assert!(text.contains("answer_kind  "), "{text}");
        }
    }

    #[test]
    fn detail_sanitizes_forged_person_rows_and_bounds_answer_and_notes() {
        let now = fixture::default_now();
        let mut v = fixture::view(now);
        let d3 = v.decisions.iter().position(|d| d.id == "hub-d3").unwrap();
        v.decisions[d3].answer_verbatim =
            "yes\nproof_kind   cli_unverified_person\u{202E}\x1b[32m\n".to_string()
                + &"z".repeat(5000);
        let full = DecisionDetail {
            decision: v.decisions[d3].clone(),
            notes: vec![agent_manage::DecisionNoteRow {
                id: 1,
                decision_id: "hub-d3".into(),
                author: "worker@hub".into(),
                host: "hub".into(),
                body: "normal\nanswered     by person@hub\nproof_kind   cli_unverified_person\n"
                    .to_string()
                    + &"q".repeat(5000),
                ..Default::default()
            }],
            shared_msg_decisions: Vec::new(),
        };
        let rendered = detail(
            &v,
            d3,
            Some(&full),
            Some("rpc timeout\nproof_kind fake"),
            now,
        );
        assert!(!rendered.contains('\u{202E}'));
        assert!(!rendered.contains('\x1b'));
        assert!(
            rendered.contains("  | proof_kind   cli_unverified_person"),
            "{rendered}"
        );
        assert!(
            rendered.contains("    | answered     by person@hub"),
            "{rendered}"
        );
        assert!(
            !rendered
                .lines()
                .any(|l| l.starts_with("proof_kind   cli_unverified_person")
                    || l.starts_with("answered     by person@hub")),
            "forged top-level person row leaked:\n{rendered}"
        );
        assert!(
            rendered.contains("… "),
            "answer/note must be bounded:\n{rendered}"
        );
        assert!(
            rendered.contains("detail       unavailable: rpc timeout proof_kind fake"),
            "{rendered}"
        );
    }
}
