//! Pure spawn request validation, construction, and agent name suggestion.
//!
//! Shared between the CLI (`agent spawn`), `control.sock` (`OP_SPAWN`), and UI
//! clients (such as the wall) so every surface enforces the exact same rules
//! defined in [`agent_wire::validate`] and [`agent_wire::validate_spawn`].

pub use agent_wire::validate_spawn;
use agent_wire::{HANDOVER_SENDER, RosterView, SpawnRequest};

/// Parameters accepted by [`build_spawn_request`].
#[derive(Debug, Clone, Default)]
pub struct SpawnRequestDraft<'a> {
    pub name: &'a str,
    pub host: Option<&'a str>,
    pub backend: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub task_id: Option<&'a str>,
    pub message: Option<&'a str>,
    /// Local-only (`target == own_host`): pre-trust the workspace folder.
    pub trust_workspace: bool,
    /// Local-only (`target == own_host`): skip permission prompts.
    pub skip_permissions: bool,
}

fn trim_opt(s: Option<&str>) -> Option<String> {
    s.map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Normalizes optional fields (trimming and converting blank optional strings
/// to `None`, while keeping non-empty `message` content intact) and validates
/// the resulting [`SpawnRequest`] via [`validate_spawn`].
pub fn build_spawn_request(draft: SpawnRequestDraft<'_>) -> Result<SpawnRequest, String> {
    let message = draft
        .message
        .filter(|m| !m.trim().is_empty())
        .map(str::to_string);
    let req = SpawnRequest {
        name: draft.name.trim().to_string(),
        host: trim_opt(draft.host),
        backend: draft.backend.trim().to_string(),
        model: trim_opt(draft.model),
        effort: trim_opt(draft.effort),
        cwd: trim_opt(draft.cwd),
        task_id: trim_opt(draft.task_id),
        message,
        trust_workspace: draft.trust_workspace,
        skip_permissions: draft.skip_permissions,
    };
    validate_spawn(&req)?;
    Ok(req)
}

/// Resolves an `Auto` / task-kind pick `(harness, model, effort)` from a host's
/// live [`RosterView`] (`tasks` match on available non-shell entries ->
/// `recommended` -> first available non-shell entry -> first non-shell entry ->
/// first non-shell harness).
#[must_use]
pub fn resolve_auto_pick(
    roster: &RosterView,
    kind: &str,
) -> Option<(String, String, Option<String>)> {
    let want = kind.trim();
    let is_agent_entry = |e: &&agent_wire::RosterViewEntry| {
        !e.harness.trim().is_empty() && !e.harness.eq_ignore_ascii_case("shell")
    };

    if !want.is_empty()
        && let Some(e) = roster.entries.iter().find(|e| {
            is_agent_entry(e)
                && e.available
                && e.tasks.iter().any(|t| t.eq_ignore_ascii_case(want))
        })
    {
        return Some((e.harness.clone(), e.model.clone(), e.effort.clone()));
    }
    if let Some(rec) = roster.recommended.as_ref()
        && !rec.harness.trim().is_empty()
        && !rec.harness.eq_ignore_ascii_case("shell")
    {
        return Some((
            rec.harness.clone(),
            rec.model.clone().unwrap_or_default(),
            rec.effort.clone(),
        ));
    }
    if let Some(e) = roster
        .entries
        .iter()
        .find(|e| is_agent_entry(e) && e.available)
        .or_else(|| roster.entries.iter().find(is_agent_entry))
    {
        return Some((e.harness.clone(), e.model.clone(), e.effort.clone()));
    }
    roster
        .harnesses
        .iter()
        .find(|h| !h.trim().is_empty() && !h.eq_ignore_ascii_case("shell"))
        .map(|h| (h.clone(), String::new(), None))
}

/// Suggests the next free agent name for `harness` given currently taken names
/// on that host (`<prefix>-1`, `<prefix>-2`, ...).
///
/// The prefix is derived from `harness` by lowercasing and keeping ASCII
/// alphanumeric, `-`, and `_` characters (falling back to `"agent"` if empty
/// or not starting with an ASCII alphanumeric). Collision checks against
/// `taken` are ASCII case-insensitive, and the reserved handover sender name is
/// never returned.
pub fn suggest_agent_name(harness: &str, taken: &[&str]) -> String {
    let mut prefix: String = harness
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    while prefix.starts_with('-') || prefix.starts_with('_') {
        prefix.remove(0);
    }
    while prefix.ends_with('-') || prefix.ends_with('_') {
        prefix.pop();
    }
    if prefix.is_empty() || !prefix.as_bytes()[0].is_ascii_alphanumeric() {
        prefix = "agent".to_string();
    }

    for n in 1u64.. {
        let candidate = format!("{prefix}-{n}");
        let collides = candidate.eq_ignore_ascii_case(HANDOVER_SENDER)
            || taken.iter().any(|t| t.eq_ignore_ascii_case(&candidate));
        if !collides {
            return candidate;
        }
    }
    unreachable!("u64 counter exhausted")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_req() -> SpawnRequest {
        SpawnRequest {
            name: "claude-1".to_string(),
            host: Some("h1".to_string()),
            backend: "claude".to_string(),
            model: Some("opus".to_string()),
            effort: Some("high".to_string()),
            cwd: Some("/home/user/dev".to_string()),
            task_id: Some("h1-t42".to_string()),
            message: Some("please review".to_string()),
            trust_workspace: false,
            skip_permissions: false,
        }
    }

    #[test]
    fn validate_spawn_accepts_valid_and_tilde_cwd() {
        assert!(validate_spawn(&valid_req()).is_ok());

        for cwd in ["~", "~/", "~/dev/repo", "/tmp"] {
            let mut r = valid_req();
            r.cwd = Some(cwd.to_string());
            assert!(validate_spawn(&r).is_ok(), "cwd {cwd:?} should pass");
        }

        // Minimal request with all optional fields absent.
        let minimal = SpawnRequest {
            name: "shell-1".to_string(),
            host: None,
            backend: "shell".to_string(),
            model: None,
            effort: None,
            cwd: None,
            task_id: None,
            message: None,
            trust_workspace: false,
            skip_permissions: false,
        };
        assert!(validate_spawn(&minimal).is_ok());
    }

    #[test]
    fn validate_spawn_rejects_invalid_fields() {
        // Reserved name "send"
        let mut r = valid_req();
        r.name = "send".to_string();
        assert!(validate_spawn(&r).is_err());

        // Reserved control targets
        for reserved in ["all", "ALL", "tasks", "Tasks"] {
            let mut r = valid_req();
            r.host = Some(reserved.to_string());
            assert!(validate_spawn(&r).is_err(), "host {reserved}");
        }

        // Bad model / effort / task_id
        let mut r = valid_req();
        r.model = Some("bad model".to_string());
        assert!(validate_spawn(&r).is_err());

        let mut r = valid_req();
        r.effort = Some("extreme".to_string());
        assert!(validate_spawn(&r).is_err());

        let mut r = valid_req();
        r.task_id = Some("not-a-task".to_string());
        assert!(validate_spawn(&r).is_err());

        // Relative and ~user cwd
        for bad_cwd in ["dev/repo", "./here", "~alice", "~alice/dev", "/a\0b"] {
            let mut r = valid_req();
            r.cwd = Some(bad_cwd.to_string());
            assert!(validate_spawn(&r).is_err(), "cwd {bad_cwd:?}");
        }

        // Shell + message refused
        let mut r = valid_req();
        r.backend = "shell".to_string();
        r.message = Some("hello".to_string());
        assert!(validate_spawn(&r).is_err());
    }

    #[test]
    fn build_spawn_request_normalizes_blank_optionals() {
        let req = build_spawn_request(SpawnRequestDraft {
            name: "  agy-1 ",
            host: Some("   "),
            backend: " agy ",
            model: Some(""),
            effort: Some(" "),
            cwd: Some(" ~/dev "),
            task_id: Some(" "),
            message: Some("   "),
            trust_workspace: true,
            skip_permissions: false,
        })
        .unwrap();
        assert_eq!(req.name, "agy-1");
        assert_eq!(req.host, None);
        assert_eq!(req.backend, "agy");
        assert_eq!(req.model, None);
        assert_eq!(req.effort, None);
        assert_eq!(req.cwd.as_deref(), Some("~/dev"));
        assert_eq!(req.task_id, None);
        assert_eq!(req.message, None);
        assert!(req.trust_workspace);
        assert!(!req.skip_permissions);
    }

    #[test]
    fn resolve_auto_pick_prefers_available_task_then_recommended_then_fallback() {
        use agent_wire::{RosterPickDefault, RosterViewEntry};

        let mut rv = RosterView {
            harnesses: vec!["shell".into(), "claude".into(), "agy".into()],
            entries: vec![
                RosterViewEntry {
                    key: "shell/default".into(),
                    harness: "shell".into(),
                    model: String::new(),
                    available: true,
                    tasks: vec!["review".into()],
                    ..Default::default()
                },
                RosterViewEntry {
                    key: "claude/opus@high".into(),
                    harness: "claude".into(),
                    model: "opus".into(),
                    effort: Some("high".into()),
                    available: true,
                    tasks: vec!["review".into()],
                    ..Default::default()
                },
                RosterViewEntry {
                    key: "agy/neon".into(),
                    harness: "agy".into(),
                    model: "neon".into(),
                    effort: Some("medium".into()),
                    available: false,
                    tasks: vec!["edit".into()],
                    ..Default::default()
                },
            ],
            recommended: Some(RosterPickDefault {
                key: "agy/neon".into(),
                harness: "agy".into(),
                model: Some("neon".into()),
                effort: Some("medium".into()),
                why: None,
            }),
            ..Default::default()
        };

        // Available task match wins (and shell is never picked).
        assert_eq!(
            resolve_auto_pick(&rv, "REVIEW"),
            Some(("claude".into(), "opus".into(), Some("high".into())))
        );
        // Unavailable task match falls through to recommended.
        assert_eq!(
            resolve_auto_pick(&rv, "edit"),
            Some(("agy".into(), "neon".into(), Some("medium".into())))
        );
        // Without recommended, falls through to first available non-shell entry.
        rv.recommended = None;
        assert_eq!(
            resolve_auto_pick(&rv, "edit"),
            Some(("claude".into(), "opus".into(), Some("high".into())))
        );
        // With no entries, falls back to first non-shell harness.
        rv.entries.clear();
        assert_eq!(
            resolve_auto_pick(&rv, ""),
            Some(("claude".into(), String::new(), None))
        );
    }

    #[test]
    fn suggest_agent_name_skips_taken_case_insensitively() {
        assert_eq!(suggest_agent_name("claude", &[]), "claude-1");
        assert_eq!(
            suggest_agent_name("claude", &["CLAUDE-1", "claude-2"]),
            "claude-3"
        );
        assert_eq!(suggest_agent_name("agy", &["agy-2"]), "agy-1");
        assert_eq!(suggest_agent_name("---", &[]), "agent-1");
        assert_eq!(suggest_agent_name("my custom!", &[]), "mycustom-1");
    }
}
