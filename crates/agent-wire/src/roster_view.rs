//! Wire types for `Slice::Roster` (`HostView.roster`) and the `control.sock`
//! `OP_SPAWN` op (`SpawnRequest` / `SpawnResponse`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_false, null_default};

/// Op name for spawning an agent (over `control.sock` as a person-only op, and
/// over the peer-to-peer Zenoh bus RPC).
pub const OP_SPAWN: &str = "spawn";

/// Request payload for `control.sock` [`OP_SPAWN`].
///
/// Optional fields use `Option<String>` (omitted on the wire when `None`):
/// - `host: None` targets this host; `Some(h)` forwards to `h` via the bus
///   `OP_SPAWN` RPC with the same refusals as `agent spawn NAME@HOST`.
/// - `model: None` / `effort: None` use the target host's `spawn.models` /
///   `spawn.effort` defaults.
/// - `cwd: None` defaults to the target host's home directory; `Some` accepts
///   an absolute path, `"~"`, or `"~/..."` (expanded on the target host).
/// - `task_id: Some(id)` links the agent to that fleet task (`spawn --task-id`).
/// - `message: Some(msg)` delivers an initial message after startup via
///   `task_content` (held cleanly on workspace trust prompts; refused for `shell`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnRequest {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Local-only (`target == own_host`): pre-trust the workspace folder on
    /// spawn. Refused by `control.sock` when targeting a remote host.
    #[serde(default, skip_serializing_if = "is_false")]
    pub trust_workspace: bool,
    /// Local-only (`target == own_host`): skip permission prompts on spawn.
    /// Refused by `control.sock` when targeting a remote host.
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_permissions: bool,
}

/// Reply payload for `control.sock` [`OP_SPAWN`] on success (errors return
/// `ControlResponse { ok: false, error, data: None }`).
///
/// Clients never synthesize live agent rows from this reply; the new agent
/// arrives through `AgentChangeEvent::Spawned` and `Slice::Agents`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

/// Per-harness effective spawn default from `<data dir>/config.json`
/// (`spawn.models.<harness>` and `spawn.effort`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnDefault {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

/// Default harness/model pick for a host (computed via `agent-roster::pick` for
/// `"edit"`, falling back to the first available entry).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterPickDefault {
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
}

/// One roster entry projected onto `Slice::Roster` (`HostView.roster`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterViewEntry {
    /// Canonical `HARNESS/MODEL[@EFFORT]` key.
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub harness: String,
    #[serde(default, deserialize_with = "null_default")]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default)]
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub tasks: Vec<String>,
}

/// One host's roster and spawn defaults carried in opt-in `Slice::Roster`
/// (`HostView.roster`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterView {
    /// Built-in harnesses this host can launch (`claude`, `agy`, `shell`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub harnesses: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub entries: Vec<RosterViewEntry>,
    /// Effective per-harness spawn defaults from this host's `config.json`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub defaults: BTreeMap<String, SpawnDefault>,
    /// Default harness/model pick for this host (`agent roster pick` for `"edit"`,
    /// falling back to the first available entry).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended: Option<RosterPickDefault>,
}

/// Validates a [`SpawnRequest`] before sending or executing it.
///
/// Single canonical validation entry point shared by `agent-manager-core`,
/// `agent spawn`, `control.sock` `OP_SPAWN`, and UI clients:
/// - `name`: [`crate::validate_new_agent_name`] (valid agent name, not `"send"`).
/// - `host` (when present and non-empty): [`crate::validate_host`], refusing
///   reserved `control.sock` routing targets (`"all"`, `"tasks"`).
/// - `backend`: [`crate::validate_backend_name`] (non-empty, `<= 128` bytes, no
///   control chars; accepts custom `--backend-config` names).
/// - `model` (when present and non-empty): [`crate::validate_model`].
/// - `effort` (when present and non-empty): [`crate::validate_effort`].
/// - `cwd` (when present and non-empty): [`crate::validate_spawn_cwd`]
///   (absolute path, `"~"`, or `"~/..."`; refuses `"~user/..."` and relative paths).
/// - `task_id` (when present and non-empty): [`crate::validate_task_id`].
/// - `message` (when present and non-empty): refused when `backend == "shell"`.
pub fn validate_spawn(req: &SpawnRequest) -> Result<(), String> {
    crate::validate_new_agent_name(&req.name).map_err(|e| e.to_string())?;

    if let Some(host) = req.host.as_deref().filter(|h| !h.is_empty()) {
        crate::validate_host(host).map_err(|e| e.to_string())?;
        if host.eq_ignore_ascii_case("all") || host.eq_ignore_ascii_case("tasks") {
            return Err(format!(
                "invalid host name {host:?}: reserved control target"
            ));
        }
    }

    crate::validate_backend_name(&req.backend).map_err(|e| e.to_string())?;

    if let Some(model) = req.model.as_deref().filter(|m| !m.is_empty()) {
        crate::validate_model(model).map_err(|e| e.to_string())?;
    }

    if let Some(effort) = req.effort.as_deref().filter(|e| !e.is_empty()) {
        crate::validate_effort(effort).map_err(|e| e.to_string())?;
    }

    if let Some(cwd) = req.cwd.as_deref().filter(|c| !c.is_empty()) {
        crate::validate_spawn_cwd(cwd).map_err(|e| e.to_string())?;
    }

    if let Some(task_id) = req.task_id.as_deref().filter(|t| !t.is_empty()) {
        crate::validate_task_id(task_id).map_err(|e| e.to_string())?;
    }

    if req.message.as_deref().is_some_and(|m| !m.is_empty()) && req.backend == "shell" {
        return Err("initial message is not supported with the shell backend".to_string());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_request_and_response_round_trip_option_fields() {
        let minimal = SpawnRequest {
            name: "worker-1".into(),
            backend: "claude".into(),
            ..Default::default()
        };
        let raw = serde_json::to_string(&minimal).unwrap();
        assert_eq!(raw, r#"{"name":"worker-1","backend":"claude"}"#);
        let back: SpawnRequest = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, minimal);

        let full = SpawnRequest {
            name: "worker-2".into(),
            host: Some("hub".into()),
            backend: "agy".into(),
            model: Some("gemini-4-neon".into()),
            effort: Some("high".into()),
            cwd: Some("~/dev/app".into()),
            task_id: Some("hub-t1".into()),
            message: Some("inspect tests".into()),
            trust_workspace: false,
            skip_permissions: false,
        };
        let back_full: SpawnRequest =
            serde_json::from_str(&serde_json::to_string(&full).unwrap()).unwrap();
        assert_eq!(back_full, full);

        let resp = SpawnResponse {
            name: "worker-2".into(),
            host: "hub".into(),
            status: Some("idle".into()),
        };
        let back_resp: SpawnResponse =
            serde_json::from_str(&serde_json::to_string(&resp).unwrap()).unwrap();
        assert_eq!(back_resp, resp);
    }

    #[test]
    fn roster_view_round_trips() {
        let mut defaults = BTreeMap::new();
        defaults.insert(
            "claude".into(),
            SpawnDefault {
                model: Some("opus".into()),
                effort: Some("high".into()),
            },
        );
        let rv = RosterView {
            harnesses: vec!["claude".into(), "agy".into(), "shell".into()],
            entries: vec![RosterViewEntry {
                key: "claude/opus@high".into(),
                harness: "claude".into(),
                model: "opus".into(),
                effort: Some("high".into()),
                available: true,
                unavailable: None,
                speed: Some("medium".into()),
                cost: Some("high".into()),
                tasks: vec!["edit".into(), "review".into()],
            }],
            defaults,
            recommended: Some(RosterPickDefault {
                key: "claude/opus@high".into(),
                harness: "claude".into(),
                model: Some("opus".into()),
                effort: Some("high".into()),
                why: Some("tasks include edit".into()),
            }),
        };
        let raw = serde_json::to_string(&rv).unwrap();
        let back: RosterView = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, rv);
    }
}
