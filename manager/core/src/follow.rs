//! Following the bus: what `agent events --all-hosts --json` prints, and what each line
//! means for the view.
//!
//! The manager reads no host on a timer. It reads the whole view at start, when a person
//! refreshes or acts, and whenever its bus connection is made again (nothing is replayed);
//! it reads one host's view when a line says that host changed. A status line that changes
//! nothing beyond its agent's status only updates that agent's row.

use serde::Deserialize;

/// One status event: what an agent reported (not the resolved status; a host read corrects it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct StatusEvent {
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub agent: String,
    #[serde(default)]
    pub status: String,
    /// The hook (or report) that published it: `SessionStart`, `Stop`, `PreToolUse`, …
    #[serde(default)]
    pub event: String,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub tool: String,
    /// RFC 3339.
    #[serde(default)]
    pub at: String,
}

impl StatusEvent {
    /// Whether this event changes what a host's view holds beyond the agent's own status:
    /// a session began or ended, a turn ended (its tokens and history moved), or the
    /// agent's terminal closed under it.
    pub fn changes_sessions(&self) -> bool {
        changes_sessions(&self.event)
    }
}

fn changes_sessions(event: &str) -> bool {
    matches!(
        event,
        "SessionStart" | "SessionEnd" | "Stop" | "TerminalClosed"
    )
}

/// One line of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusLine {
    /// The stream's bus connection was made (again): whatever happened meanwhile is lost.
    Connected,
    Status(StatusEvent),
    /// An agent was spawned or removed (`change` on the wire).
    Agent {
        host: String,
        agent: String,
    },
    /// A session no agent owns reported `event`.
    Session {
        host: String,
        event: String,
    },
    /// A peer's link came up or dropped; on connecting, one `up` per host already alive.
    Alive {
        host: String,
        up: bool,
    },
    /// A host's friction, roster or history changed.
    Changed {
        host: String,
    },
}

#[derive(Deserialize)]
struct Raw {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    host: String,
    #[serde(default)]
    agent: String,
    #[serde(default)]
    event: String,
    #[serde(default)]
    up: bool,
}

impl BusLine {
    /// One line of `agent events --json`; `None` for anything else (blank, a notice, a kind
    /// this manager doesn't know, a line naming no host).
    pub fn parse(line: &str) -> Option<BusLine> {
        let line = line.trim();
        if !line.starts_with('{') {
            return None;
        }
        let raw: Raw = serde_json::from_str(line).ok()?;
        if raw.kind == "connected" {
            return Some(BusLine::Connected);
        }
        if raw.host.is_empty() {
            return None;
        }
        let host = raw.host;
        Some(match raw.kind.as_str() {
            // A status line from an `agent` that prints no kind is a status event.
            "" | "status" => {
                let e: StatusEvent = serde_json::from_str(line).ok()?;
                if e.agent.is_empty() {
                    return None;
                }
                BusLine::Status(e)
            }
            "agent" if !raw.agent.is_empty() => BusLine::Agent {
                host,
                agent: raw.agent,
            },
            "session" => BusLine::Session {
                host,
                event: raw.event,
            },
            "alive" => BusLine::Alive { host, up: raw.up },
            "changed" => BusLine::Changed { host },
            _ => return None,
        })
    }

    /// The host this line names (none for `Connected`).
    pub fn host(&self) -> Option<&str> {
        match self {
            BusLine::Connected => None,
            BusLine::Status(e) => Some(&e.host),
            BusLine::Agent { host, .. }
            | BusLine::Session { host, .. }
            | BusLine::Alive { host, .. }
            | BusLine::Changed { host } => Some(host),
        }
    }

    /// Whether an unowned session's line changes its host's view (a status line decides
    /// with the view in hand: [`crate::Model::on_bus`]).
    pub fn session_changed(event: &str) -> bool {
        changes_sessions(event)
    }
}

/// Whether the manager follows the bus, and if not, why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Follow {
    /// Not following: switched off, or a fixture with no `agent` to run.
    #[default]
    Off,
    On,
    /// The stream ended (`agent` failed or exited); a person's refresh starts it again.
    Ended(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_each_kind_and_skips_the_rest() {
        let status = r#"{"host":"hub","agent":"api","status":"processing","event":"PreToolUse","detail":"Bash: ls","tool":"Bash","at":"2026-12-03T15:39:54-06:00"}"#;
        match BusLine::parse(status) {
            Some(BusLine::Status(e)) => {
                assert_eq!((e.host.as_str(), e.agent.as_str()), ("hub", "api"));
                assert!(!e.changes_sessions());
            }
            other => panic!("{other:?}"),
        }
        let tagged =
            r#"{"kind":"status","host":"hub","agent":"api","status":"idle","event":"Stop"}"#;
        assert!(matches!(BusLine::parse(tagged), Some(BusLine::Status(e)) if e.changes_sessions()));
        assert_eq!(
            BusLine::parse(r#"{"kind":"connected"}"#),
            Some(BusLine::Connected)
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"agent","host":"hub","agent":"web","event":"spawned"}"#),
            Some(BusLine::Agent {
                host: "hub".into(),
                agent: "web".into()
            })
        );
        assert_eq!(
            BusLine::parse(
                r#"{"kind":"session","host":"phone","harness":"claude","session_id":"s1","event":"Stop"}"#
            ),
            Some(BusLine::Session {
                host: "phone".into(),
                event: "Stop".into()
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"alive","host":"phone","up":false}"#),
            Some(BusLine::Alive {
                host: "phone".into(),
                up: false
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"changed","host":"hub","what":"friction"}"#),
            Some(BusLine::Changed { host: "hub".into() })
        );
        for skip in [
            "",
            "Watching status events of every agent",
            "{not json",
            r#"{"status":"idle"}"#,
            r#"{"host":"hub","status":"idle"}"#,
            r#"{"kind":"agent","host":"hub"}"#,
            r#"{"kind":"weather","host":"hub"}"#,
        ] {
            assert_eq!(BusLine::parse(skip), None, "{skip}");
        }
    }

    #[test]
    fn session_events_change_sessions() {
        for (ev, yes) in [
            ("SessionStart", true),
            ("SessionEnd", true),
            ("Stop", true),
            ("TerminalClosed", true),
            ("PreToolUse", false),
            ("Notification", false),
            ("UserPromptSubmit", false),
        ] {
            assert_eq!(BusLine::session_changed(ev), yes, "{ev}");
        }
    }
}
