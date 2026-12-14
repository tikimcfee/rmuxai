//! Internal handoff helpers shared by `bus_restart.rs` (turn-boundary restart handoffs).

use std::path::{Path, PathBuf};

use agent_fleet::handoff;

use super::root::Ctx;

/// Resolves the handoff destination path for a local agent, ensuring parent
/// directory creation for rmuxai's own `<data_dir>/handoffs` fallback.
pub(crate) fn resolve_handoff_target(
    ctx: &Ctx,
    name: &str,
    explicit_to: &str,
) -> anyhow::Result<PathBuf> {
    let svc = ctx.service()?;
    let agent = svc.agent(name)?;
    if !explicit_to.trim().is_empty() {
        let raw = PathBuf::from(explicit_to.trim());
        return Ok(if raw.is_absolute() {
            raw
        } else {
            std::env::current_dir().unwrap_or_default().join(raw)
        });
    }
    if let Ok(Some(entry)) = ctx.store()?.get_state(name, handoff::STATE_KEY_HANDOFF)
        && !entry.value.trim().is_empty()
    {
        let p = PathBuf::from(entry.value.trim());
        return Ok(if p.is_absolute() || agent.cwd.is_empty() {
            p
        } else {
            PathBuf::from(&agent.cwd).join(p)
        });
    }
    if !agent.cwd.is_empty() {
        let lanes = Path::new(&agent.cwd).join("docs/lanes");
        if lanes.is_dir() {
            return Ok(lanes.join(format!("{name}.md")));
        }
    }
    let dir = PathBuf::from(ctx.data_dir()).join("handoffs");
    std::fs::create_dir_all(&dir)?;
    Ok(dir.join(format!("{name}.md")))
}

pub(crate) fn handoff_prompt(path: Option<&str>) -> String {
    match path.filter(|s| !s.is_empty()) {
        Some(p) => format!(
            "Write a concise, current handoff brief to {p} (goal, what is done with exact branch/commit SHAs, what is in progress, open questions, and the next concrete step), then end your turn."
        ),
        None => "Write or update your handoff doc (current state, exact branch/commit SHAs, open questions, and the next concrete step), then end your turn.".to_string(),
    }
}
