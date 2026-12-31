//! Wire types for `Slice::Roster` (`HostView.roster`), `OP_ROSTER`
//! (`RosterRequest` / `HostRoster`), and the `control.sock` `OP_SPAWN` op
//! (`SpawnRequest` / `SpawnResponse`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::Time;
use crate::serde_helpers::{is_false, null_default};

/// From this share of a window, an entry reads "near limit" and pick ranks
/// it down.
pub const NEAR_LIMIT_PCT: i64 = 90;

/// At this share, an entry is off until its window resets.
pub const AT_LIMIT_PCT: i64 = 100;

/// RosterEntry is one harness and model (at an effort, if set) this host can
/// run, with what a person or agent said about it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RosterEntry {
    pub harness: String,
    /// What spawn --model takes; "" for the harness's default.
    #[serde(default)]
    pub model: String,
    /// low ... max, for harnesses that take one; "" for none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub effort: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub good_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub avoid: String,
    /// The task kinds it suits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<String>,
    /// fast, medium or slow; "" if unsaid.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub speed: String,
    /// low, medium or high; "" if unsaid.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cost: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub limits: String,
    pub enabled: bool,
    /// The agent or person that last set it ("user" for a person).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub set_by: String,
    pub updated_at: Time,
}

/// LimitView is the fullest window of an entry's plan, as the snapshot had
/// it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitView {
    /// Which window: "session", "week", "week fable", or agy's bar label.
    pub window: String,
    /// The share of it used, in percent.
    pub pct: i64,
    /// When it resets (RFC 3339); "" when the provider didn't say.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reset_at: String,
    /// When llm-exp captured the snapshot.
    pub captured_at: String,
}

impl LimitView {
    pub fn near(&self) -> bool {
        self.pct >= NEAR_LIMIT_PCT && !self.at()
    }

    pub fn at(&self) -> bool {
        self.pct >= AT_LIMIT_PCT
    }

    /// In words, for an entry: "week 22%, resets Fri 04:00", "near limit:
    /// week 93%, resets Fri 04:00", "at limit until Fri 04:00".
    #[cfg(feature = "clock")]
    pub fn describe(&self, now: jiff::Timestamp) -> String {
        let when = when(&self.reset_at, now);
        if self.at() {
            return format!("at limit until {when}");
        }
        let used = format!("{} {}%, resets {when}", self.window, self.pct);
        if self.near() {
            format!("near limit: {used}")
        } else {
            used
        }
    }
}

/// when says a reset time for a person: "Fri 04:00" within a week, else
/// its date; "an unknown time" when there is none.
#[cfg(feature = "clock")]
pub fn when(reset_at: &str, now: jiff::Timestamp) -> String {
    let Ok(t) = reset_at.parse::<jiff::Timestamp>() else {
        return "an unknown time".to_string();
    };
    let local = t.to_zoned_datetime(jiff::tz::TimeZone::system());
    if t > now && t.duration_since(now) < jiff::SignedDuration::from_hours(6 * 24) {
        local.strftime("%a %H:%M").to_string()
    } else {
        local.strftime("%Y-%m-%d %H:%M").to_string()
    }
}

/// Tally counts notes of one verdict, and the distinct sessions they cite,
/// so a reader sees whether a claim rests on one run or on five.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tally {
    pub notes: i64,
    pub sessions: i64,
}

/// NoteCounts counts an entry's notes by verdict, leaving out superseded
/// ones.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteCounts {
    pub good: Tally,
    pub mixed: Tally,
    pub bad: Tally,
    /// The distinct sessions all of them cite.
    #[serde(default)]
    pub sessions: i64,
}

impl NoteCounts {
    pub fn total(&self) -> i64 {
        self.good.notes + self.mixed.notes + self.bad.notes
    }

    /// describe says the counts in words: "2 good, 1 bad from 3 sessions",
    /// "1 mixed from 1 session", or "no notes".
    pub fn describe(&self) -> String {
        let parts: Vec<String> = [
            ("good", &self.good),
            ("mixed", &self.mixed),
            ("bad", &self.bad),
        ]
        .iter()
        .filter(|(_, t)| t.notes > 0)
        .map(|(name, t)| format!("{} {name}", t.notes))
        .collect();
        if parts.is_empty() {
            return "no notes".into();
        }
        let s = if self.sessions == 1 {
            "session"
        } else {
            "sessions"
        };
        format!("{} from {} {s}", parts.join(", "), self.sessions)
    }
}

/// EntryView is an entry as read now: whether it is available, and its
/// notes counted, in all and by task kind.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct EntryView {
    /// HARNESS/MODEL[@EFFORT].
    pub key: String,
    #[serde(flatten)]
    pub entry: RosterEntry,
    pub available: bool,
    /// Why it isn't available ("disabled", "agy not on PATH"); "" when it is.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unavailable: String,
    pub notes: NoteCounts,
    /// The notes counted by the task kind they were about.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_task: BTreeMap<String, NoteCounts>,
    /// The fullest window of its plan, when its host's usage snapshot is
    /// fresh and covers its harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<LimitView>,
    /// Whether it is near its plan's limit (pick ranks it down).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub near_limit: bool,
    /// Its limits in words: "week 22%, resets Fri 04:00", "near limit:
    /// ...", "at limit until ...", or "limits not known".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub limits: String,
}

/// HostRoster is one host's roster: its entries, and its notes on
/// harnesses and models it has no entry for. It is what a host's bus
/// answers the roster op with.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HostRoster {
    pub host: String,
    pub entries: Vec<EntryView>,
    /// HARNESS/MODEL[@EFFORT] of each set of notes with no entry, with their
    /// counts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unlisted: BTreeMap<String, NoteCounts>,
    /// Why this host's roster couldn't be read (set by the asking side);
    /// "" when it was.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// What to run, and where, so it can be read next time.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub fix: String,
    /// When the usage snapshot its limits come from was captured; "" when
    /// there was none fresh enough to use.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub limits_as_of: String,
}

impl HostRoster {
    /// unread is a host whose roster couldn't be read, with why and the fix.
    pub fn unread(host: &str, error: impl Into<String>, fix: impl Into<String>) -> HostRoster {
        HostRoster {
            host: host.to_string(),
            error: error.into(),
            fix: fix.into(),
            ..Default::default()
        }
    }

    /// read says whether the roster was read.
    pub fn read(&self) -> bool {
        self.error.is_empty()
    }
}

/// RosterRequest is what the roster op asks: nothing yet (the whole roster).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterRequest {}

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

    #[test]
    fn host_roster_wire_round_trips() {
        let req = RosterRequest::default();
        assert_eq!(serde_json::to_string(&req).unwrap(), "{}");
        assert_eq!(serde_json::from_str::<RosterRequest>("{}").unwrap(), req);

        let hr = HostRoster {
            host: "hub".into(),
            entries: vec![EntryView {
                key: "claude/opus@high".into(),
                entry: RosterEntry {
                    harness: "claude".into(),
                    model: "opus".into(),
                    effort: "high".into(),
                    tasks: vec!["edit".into()],
                    enabled: true,
                    updated_at: Time::date_utc(2026, 12, 8, 12, 0, 0, 0),
                    ..Default::default()
                },
                available: true,
                unavailable: String::new(),
                notes: NoteCounts {
                    good: Tally {
                        notes: 2,
                        sessions: 2,
                    },
                    mixed: Tally::default(),
                    bad: Tally {
                        notes: 1,
                        sessions: 1,
                    },
                    sessions: 3,
                },
                by_task: BTreeMap::from([(
                    "edit".into(),
                    NoteCounts {
                        good: Tally {
                            notes: 2,
                            sessions: 2,
                        },
                        sessions: 2,
                        ..Default::default()
                    },
                )]),
                limit: Some(LimitView {
                    window: "week".into(),
                    pct: 22,
                    reset_at: "2026-12-12T04:00:00Z".into(),
                    captured_at: "2026-12-08T12:00:00Z".into(),
                }),
                near_limit: false,
                limits: "week 22%, resets Sat 04:00".into(),
            }],
            unlisted: BTreeMap::new(),
            error: String::new(),
            fix: String::new(),
            limits_as_of: "2026-12-08T12:00:00Z".into(),
        };
        assert!(hr.read());
        assert_eq!(hr.entries[0].notes.total(), 3);
        assert_eq!(
            hr.entries[0].notes.describe(),
            "2 good, 1 bad from 3 sessions"
        );
        let raw = serde_json::to_string(&hr).unwrap();
        assert!(!raw.contains("near_limit"), "{raw}");
        assert!(!raw.contains("unavailable"), "{raw}");
        assert!(!raw.contains("unlisted"), "{raw}");
        let back: HostRoster = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, hr);
    }
}
