//! Renders the `agent` `SKILL.md` file from [`agent_service::skill_text`] for
//! practice materialization onto Claude Code and Antigravity (`agy`).

/// Name of the installed skill (`skills/agent/SKILL.md`).
pub const SKILL_NAME: &str = "agent";

/// Trigger description placed in `SKILL.md` frontmatter so Claude Code and
/// Antigravity load the skill when coordinating agents.
pub const SKILL_DESCRIPTION: &str = "Coordinate AI agents on this host and across hosts with rmuxai (agent). Use when checking fleet status, spawning or resuming helpers, sending messages, waiting on turns or permission prompts, running heavy scripts, or filing tool friction.";

/// Returns the complete `SKILL.md` file contents (YAML frontmatter + [`agent_service::skill_text`]).
pub fn skill_markdown(binary: &str) -> String {
    format!(
        "---\nname: {SKILL_NAME}\ndescription: {SKILL_DESCRIPTION}\n---\n\n{}",
        agent_service::skill_text(binary)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_markdown_wraps_service_skill_text_with_frontmatter() {
        let md = skill_markdown("/opt/rmux/agent");
        let want_prefix =
            format!("---\nname: {SKILL_NAME}\ndescription: {SKILL_DESCRIPTION}\n---\n\n");
        assert!(md.starts_with(&want_prefix), "md:\n{md}");
        assert_eq!(
            &md[want_prefix.len()..],
            agent_service::skill_text("/opt/rmux/agent")
        );
    }
}
