//! Plan limits in availability (docs/ROSTER.md, "Availability"): how much
//! of its plan's limit an entry's harness has used, from llm-exp's usage
//! snapshot (agent_wire::LlmUsage / agent_manage::llm_usage), which the caller reads and passes
//! in. The snapshot is per plan window, not per model, except Claude's one
//! named model.
use agent_wire::LlmUsage;
pub use agent_wire::roster_view::{AT_LIMIT_PCT, LimitView, NEAR_LIMIT_PCT, when};
use jiff::{SignedDuration, Timestamp};

/// A snapshot older than this says nothing: the limits aren't known.
pub const STALE_AFTER: SignedDuration = SignedDuration::from_mins(10);

/// How much pick takes away from an entry near its limit.
pub const NEAR_LIMIT_PENALTY: i64 = 2;

/// fresh returns the snapshot if it can be trusted at now: read without
/// error, and captured within STALE_AFTER.
pub fn fresh(usage: Option<&LlmUsage>, now: Timestamp) -> Option<&LlmUsage> {
    let u = usage?;
    if !u.error.is_empty() {
        return None;
    }
    let at = u.captured_at.parse::<Timestamp>().ok()?;
    let age = now.duration_since(at);
    if age > STALE_AFTER || age < -STALE_AFTER {
        return None;
    }
    Some(u)
}

/// entry_limit is the fullest window of the plan harness and model run on:
/// for claude, the highest of the session and the week, and the week of
/// its named model when the entry's model is that one; for agy, the
/// highest bar. None when that isn't known: no fresh snapshot, the provider
/// failed in it, or a harness it doesn't cover.
pub fn entry_limit(
    harness: &str,
    model: &str,
    usage: Option<&LlmUsage>,
    now: Timestamp,
) -> Option<LimitView> {
    let u = fresh(usage, now)?;
    if u.errors.contains_key(harness) {
        return None;
    }
    let mut windows: Vec<(String, i64, String)> = Vec::new();
    match harness {
        "claude" => {
            let c = u.claude.as_ref()?;
            windows.push(("session".into(), c.session.pct, c.session.reset_at.clone()));
            windows.push(("week".into(), c.week_all.pct, c.week_all.reset_at.clone()));
            let named = c.model_name.to_lowercase();
            if !named.is_empty() && model.to_lowercase().contains(&named) {
                windows.push((
                    format!("week {named}"),
                    c.week_model.pct,
                    c.week_model.reset_at.clone(),
                ));
            }
        }
        "agy" => {
            for b in &u.agy.as_ref()?.bars {
                windows.push((b.label.clone(), b.pct, b.reset_at.clone()));
            }
        }
        _ => return None,
    }
    // The fullest; on a tie, the first (session before week).
    let mut best: Option<(String, i64, String)> = None;
    for w in windows {
        if best.as_ref().is_none_or(|b| w.1 > b.1) {
            best = Some(w);
        }
    }
    let (window, pct, reset_at) = best?;
    Some(LimitView {
        window,
        pct,
        reset_at,
        captured_at: u.captured_at.clone(),
    })
}
