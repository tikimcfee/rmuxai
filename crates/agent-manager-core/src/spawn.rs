//! Pure spawn request validation, construction, and agent name suggestion.
//!
//! Shared between the CLI (`agent spawn`), `control.sock` (`OP_SPAWN`), and UI
//! clients (such as the wall) so every surface enforces the exact same rules
//! defined in [`agent_wire::validate`].

use agent_wire::{
    HANDOVER_SENDER, SpawnRequest, validate_backend_name, validate_effort, validate_host,
    validate_model, validate_new_agent_name, validate_spawn_cwd, validate_task_id,
};

/// Validates a [`SpawnRequest`] before sending or executing it.
///
/// Composes the single canonical validators in [`agent_wire::validate`] and
/// enforces cross-field rules:
/// - `host`, when present and non-empty, must be a valid host name and not a
///   reserved `control.sock` routing target (`"all"`, `"tasks"`).
/// - `message`, when present and non-empty, is refused for the `"shell"`
///   backend.
pub fn validate_spawn(req: &SpawnRequest) -> Result<(), String> {
    validate_new_agent_name(&req.name).map_err(|e| e.to_string())?;

    if let Some(host) = req.host.as_deref().filter(|h| !h.is_empty()) {
        validate_host(host).map_err(|e| e.to_string())?;
        if host.eq_ignore_ascii_case("all") || host.eq_ignore_ascii_case("tasks") {
            return Err(format!(
                "invalid host name {host:?}: reserved control target"
            ));
        }
    }

    validate_backend_name(&req.backend).map_err(|e| e.to_string())?;

    if let Some(model) = req.model.as_deref().filter(|m| !m.is_empty()) {
        validate_model(model).map_err(|e| e.to_string())?;
    }

    if let Some(effort) = req.effort.as_deref().filter(|e| !e.is_empty()) {
        validate_effort(effort).map_err(|e| e.to_string())?;
    }

    if let Some(cwd) = req.cwd.as_deref().filter(|c| !c.is_empty()) {
        validate_spawn_cwd(cwd).map_err(|e| e.to_string())?;
    }

    if let Some(task_id) = req.task_id.as_deref().filter(|t| !t.is_empty()) {
        validate_task_id(task_id).map_err(|e| e.to_string())?;
    }

    if req.message.as_deref().is_some_and(|m| !m.is_empty()) && req.backend == "shell" {
        return Err("initial message is not supported with the shell backend".to_string());
    }

    Ok(())
}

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
    };
    validate_spawn(&req)?;
    Ok(req)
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
