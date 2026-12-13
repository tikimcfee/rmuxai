//! Temporary minimal helpers kept solely for `cli/task.rs` and `cli/task_cli_test.rs`
//! until lane A removes their decision code; the `agent decide` CLI command is removed.
#![allow(dead_code)]

use std::fmt::Write as _;

use agent_base::gostd::strconv::quote;
use agent_bus::{AnswerKind, Decision, DecisionDetail, DecisionOption, DecisionStatus, ProofKind};

use super::task_route::{clean_inline_multiline, clean_line};

/// Parses `--opt "KEY:label"` (or `"KEY:label|detail"`) into a [`DecisionOption`].
pub(crate) fn parse_decision_option(raw: &str) -> anyhow::Result<DecisionOption> {
    let trimmed = raw.trim();
    let Some((key, rest)) = trimmed.split_once(':') else {
        anyhow::bail!(
            "invalid --opt {}: expected KEY:label (e.g. \"A:Edges first\")",
            quote(trimmed)
        );
    };
    let key = key.trim();
    if key.is_empty() {
        anyhow::bail!(
            "invalid --opt {}: option key cannot be empty",
            quote(trimmed)
        );
    }
    let (label, detail) = match rest.split_once('|') {
        Some((l, d)) => (l.trim(), d.trim()),
        None => (rest.trim(), ""),
    };
    if label.is_empty() {
        anyhow::bail!(
            "invalid --opt {}: option label cannot be empty",
            quote(trimmed)
        );
    }
    Ok(DecisionOption {
        key: key.to_string(),
        label: label.to_string(),
        detail: detail.to_string(),
    })
}

fn format_after_fact_tag(d: &Decision) -> String {
    if !d.relayed_msg_at.is_zero() {
        format!(
            "recorded after the fact; message from {}",
            d.relayed_msg_at.format_rfc3339_nano()
        )
    } else {
        "recorded after the fact".to_string()
    }
}

pub(crate) fn format_decision_summary_line(d: &Decision) -> String {
    let proof = d.proof_kind.map(ProofKind::as_str).unwrap_or("-");
    let answer_kind = if d.status == DecisionStatus::Answered {
        d.answer_kind.as_str()
    } else {
        "-"
    };
    let mut meta = format!(
        "status={} kind={} needs={} proof_kind={} answer_kind={}",
        d.status.as_str(),
        d.kind.as_str(),
        d.needs.as_str(),
        proof,
        answer_kind,
    );
    if d.proof_kind == Some(ProofKind::Relayed) {
        let _ = write!(
            meta,
            " relayed_from={} ref={}",
            clean_line(&d.relayed_from_host),
            clean_line(&d.relayed_msg_ref),
        );
    }
    if d.recorded_after_fact {
        let _ = write!(meta, " ({})", format_after_fact_tag(d));
    }
    if !d.item_id.is_empty() {
        let _ = write!(meta, " task={}", clean_line(&d.item_id));
    }
    if d.blocking {
        meta.push_str(" blocking");
    }
    if d.note_count > 0 {
        let _ = write!(meta, " notes={}", d.note_count);
    }
    format!(
        "{} ({meta}): {}",
        clean_line(&d.id),
        clean_line(&d.question),
    )
}

pub(crate) fn format_decision_detail(detail: &DecisionDetail) -> String {
    let d = &detail.decision;
    let proof = d.proof_kind.map(ProofKind::as_str).unwrap_or("none");
    let answer_kind = if d.status == DecisionStatus::Answered {
        d.answer_kind.as_str()
    } else {
        "none"
    };
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} [{}]: {}",
        clean_line(&d.id),
        d.status.as_str(),
        clean_line(&d.question),
    );
    let _ = writeln!(out, "  kind: {}", d.kind.as_str());
    let _ = writeln!(out, "  needs: {}", d.needs.as_str());
    let _ = writeln!(out, "  proof_kind: {proof}");
    let _ = writeln!(out, "  answer_kind: {answer_kind}");
    if d.recorded_after_fact {
        let _ = writeln!(out, "  {}", format_after_fact_tag(d));
    }
    if !d.item_id.is_empty() {
        let block = if d.blocking { " (blocking)" } else { "" };
        let _ = writeln!(out, "  task: {}{block}", clean_line(&d.item_id));
    }
    let _ = writeln!(
        out,
        "  asked: {} by {}",
        d.asked_at.format_rfc3339_nano(),
        clean_line(&d.asked_by),
    );
    if !d.recommendation.is_empty() {
        let _ = writeln!(out, "  recommendation: {}", clean_line(&d.recommendation));
    }
    if !d.options.is_empty() {
        out.push_str("  options:\n");
        for opt in &d.options {
            if opt.detail.is_empty() {
                let _ = writeln!(
                    out,
                    "    {}: {}",
                    clean_line(&opt.key),
                    clean_line(&opt.label)
                );
            } else {
                let _ = writeln!(
                    out,
                    "    {}: {} — {}",
                    clean_line(&opt.key),
                    clean_line(&opt.label),
                    clean_line(&opt.detail),
                );
            }
        }
    }
    if d.status == DecisionStatus::Answered {
        let _ = writeln!(
            out,
            "  answered: {} by {} (host {})",
            d.answered_at.format_rfc3339_nano(),
            clean_line(&d.answered_by),
            clean_line(&d.answered_host),
        );
        if !d.chosen_option.is_empty() {
            let _ = writeln!(out, "  chosen_option: {}", clean_line(&d.chosen_option));
        }
        if d.proof_kind == Some(ProofKind::Relayed) {
            let _ = writeln!(
                out,
                "  relayed_from: {} (ref {})",
                clean_line(&d.relayed_from_host),
                clean_line(&d.relayed_msg_ref),
            );
        }
        if !detail.shared_msg_decisions.is_empty() {
            let cleaned: Vec<String> = detail
                .shared_msg_decisions
                .iter()
                .map(|id| clean_line(id))
                .collect();
            let _ = writeln!(out, "  cited message also backs: {}", cleaned.join(", "));
        }
        let summary_tag = if d.answer_kind == AnswerKind::Summary {
            " (summary)"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "  answer{summary_tag}: {}",
            clean_inline_multiline(&d.answer_verbatim, "    ")
        );
    }
    if !detail.notes.is_empty() {
        let suffix = if d.status == DecisionStatus::Open {
            format!(
                " (non-closing — still awaiting {} confirmation)",
                d.needs.as_str()
            )
        } else {
            String::new()
        };
        let _ = writeln!(out, "\nNotes{suffix}:");
        for n in &detail.notes {
            let _ = writeln!(
                out,
                "  #{} {} {} ({}): {}",
                n.id,
                n.created_at.format_rfc3339_nano(),
                clean_line(&n.author),
                clean_line(&n.host),
                clean_inline_multiline(&n.body, "    "),
            );
        }
    }
    out
}
