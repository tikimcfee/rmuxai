//! Following the bus: what `agent events --all-hosts --json --all-kinds` prints, what each
//! line means for the view, and the bookkeeping that keeps reads from overlapping.
//!
//! The manager reads no host on a timer. It reads the whole view at start, when a person
//! refreshes or acts, and whenever its bus connection is made again (nothing is replayed);
//! it reads one host's view when a line says that host changed, or when that host's tokens
//! are still being counted and the last read counted more of them. A status line for a
//! frequent hook (a tool call, a notification) only updates that agent's row.

use std::collections::{BTreeMap, BTreeSet};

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
    #[serde(default)]
    pub end_reason: String,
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
    /// Whether this event only moves its agent's status, so updating the row is enough:
    /// the hooks that fire within a turn. Anything else (a session or turn beginning or
    /// ending, an agent ending, an event this manager doesn't know) reads the host.
    pub fn in_place(&self) -> bool {
        self.status != "ended"
            && matches!(
                self.event.as_str(),
                "PreToolUse"
                    | "PostToolUse"
                    | "PostToolUseFailure"
                    | "PostToolBatch"
                    | "PermissionRequest"
                    | "Notification"
                    | "PreCompact"
                    | "PreInvocation"
            )
    }
}

/// One line of the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusLine {
    /// The stream's bus connection was made (again): whatever happened meanwhile is lost.
    Connected,
    /// This host's own bus isn't up yet (or just went down); `Connected` follows when it is.
    Waiting,
    Status(StatusEvent),
    /// An agent was spawned or removed (`change` on the wire).
    Agent {
        host: String,
        agent: String,
    },
    /// A session reported `event`; `agent` names its agent, whose own status line follows.
    Session {
        host: String,
        agent: Option<String>,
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
    agent: Option<String>,
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    up: Option<bool>,
}

impl BusLine {
    /// One line of `agent events --json`; `None` for anything else (blank, not JSON, a kind
    /// this manager doesn't know, a line missing what its kind needs).
    pub fn parse(line: &str) -> Option<BusLine> {
        let line = line.trim();
        if !line.starts_with('{') {
            return None;
        }
        let raw: Raw = serde_json::from_str(line).ok()?;
        match raw.kind.as_str() {
            "connected" => return Some(BusLine::Connected),
            "waiting" => return Some(BusLine::Waiting),
            _ => {}
        }
        if raw.host.is_empty() {
            return None;
        }
        let host = raw.host;
        let agent = raw.agent.filter(|a| !a.is_empty());
        Some(match raw.kind.as_str() {
            // A status line from an `agent` that prints no kind is a status event.
            "" | "status" => {
                let e: StatusEvent = serde_json::from_str(line).ok()?;
                if e.agent.is_empty() {
                    return None;
                }
                BusLine::Status(e)
            }
            "agent" => BusLine::Agent {
                host,
                agent: agent?,
            },
            "session" => BusLine::Session {
                host,
                agent,
                event: raw.event.unwrap_or_default(),
            },
            "alive" => BusLine::Alive { host, up: raw.up? },
            "changed" => BusLine::Changed { host },
            _ => return None,
        })
    }
}

/// Whether the manager follows the bus, and if not, why.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Follow {
    /// Not following: switched off, or a fixture with no `agent` to run.
    #[default]
    Off,
    On,
    /// The stream runs, but this host's own bus isn't up: it connects when the bus does.
    Waiting,
    /// The stream ended (`agent` failed or exited); a person's refresh starts it again.
    Ended(String),
}

/// A host read to start, numbered so its answer is applied only if nothing newer about
/// the same host was applied first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRead {
    pub host: String,
    pub seq: u64,
}

/// Which reads run, and which answer each host shows.
#[derive(Debug, Clone, Default)]
pub struct Reads {
    /// The last number given to a read (or to a link drop, which outranks older reads).
    pub(crate) last: u64,
    /// The whole-view read running, by its number.
    pub(crate) full: Option<u64>,
    /// Something asked for the whole view while one was being read (a new connection).
    pub(crate) full_again: bool,
    /// Each host's own read running, by its number.
    pub(crate) hosts: BTreeMap<String, u64>,
    /// The number of what each host shows now: an older answer is dropped.
    pub(crate) shown: BTreeMap<String, u64>,
    /// Hosts that changed while a read covering them ran: read again when it's in.
    pub(crate) stale: BTreeSet<String>,
    /// Hosts whose link came up while the whole view was read: read again only if that
    /// read found them unreachable (connecting names every live host once).
    pub(crate) came_up: BTreeSet<String>,
    /// Hosts whose own read failed: bus lines don't read them again (a peer that won't
    /// answer `manage` would be read on every tool call) until their link comes up, the
    /// whole view is read, or a person refreshes.
    pub(crate) failed: BTreeSet<String>,
    /// Each host's uncounted tokens at its last read: while a read counts more, read again.
    pub(crate) pending: BTreeMap<String, i64>,
}

impl Reads {
    pub(crate) fn next(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    /// Whether any read runs.
    pub fn busy(&self) -> bool {
        self.full.is_some() || !self.hosts.is_empty()
    }

    /// Whether an answer numbered `seq` about `host` is newer than what it shows.
    pub(crate) fn fresh(&self, host: &str, seq: u64) -> bool {
        self.shown.get(host).is_none_or(|&s| s < seq)
    }

    /// Whether a host's tokens are still being counted and this read counted more: worth
    /// reading again, with no timer (it stops when a read counts nothing new).
    pub(crate) fn counting(&mut self, host: &str, pending: i64) -> bool {
        if pending <= 0 {
            self.pending.remove(host);
            return false;
        }
        let before = self.pending.insert(host.to_string(), pending);
        before.is_none_or(|b| pending < b)
    }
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
                assert!(e.in_place());
            }
            other => panic!("{other:?}"),
        }
        let ended = r#"{"kind":"status","host":"hub","agent":"api","status":"ended","end_reason":"quit","event":"report"}"#;
        assert!(
            matches!(BusLine::parse(ended), Some(BusLine::Status(e)) if e.end_reason == "quit" && !e.in_place())
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"connected","reason":"start","at":"t"}"#),
            Some(BusLine::Connected)
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"waiting","for":"bus","host":"hub","at":"t"}"#),
            Some(BusLine::Waiting)
        );
        assert_eq!(
            BusLine::parse(
                r#"{"kind":"agent","host":"hub","agent":"web","change":"spawned","at":"t"}"#
            ),
            Some(BusLine::Agent {
                host: "hub".into(),
                agent: "web".into()
            })
        );
        assert_eq!(
            BusLine::parse(
                r#"{"kind":"session","host":"phone","harness":"claude","session_id":"s1","event":"Stop","agent":null}"#
            ),
            Some(BusLine::Session {
                host: "phone".into(),
                agent: None,
                event: "Stop".into()
            })
        );
        assert_eq!(
            BusLine::parse(r#"{"kind":"session","host":"hub","event":"Stop","agent":"api"}"#),
            Some(BusLine::Session {
                host: "hub".into(),
                agent: Some("api".into()),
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
            r#"{"kind":"agent","host":"hub","agent":null}"#,
            r#"{"kind":"alive","host":"hub"}"#,
            r#"{"kind":"weather","host":"hub"}"#,
        ] {
            assert_eq!(BusLine::parse(skip), None, "{skip}");
        }
    }

    #[test]
    fn only_in_turn_hooks_stay_in_place() {
        for (event, status, yes) in [
            ("PreToolUse", "processing", true),
            ("PostToolUse", "processing", true),
            ("Notification", "waiting", true),
            ("PreInvocation", "processing", true),
            ("SessionStart", "idle", false),
            ("Stop", "idle", false),
            ("StopFailure", "idle", false),
            ("SessionEnd", "ended", false),
            ("TerminalClosed", "ended", false),
            ("report", "ended", false),
            ("trust-declined", "ended", false),
            ("interrupted", "idle", false),
            ("SessionMoved", "idle", false),
            ("adopted", "idle", false),
            ("revived", "processing", false),
            ("UserPromptSubmit", "processing", false),
            ("something new", "processing", false),
            ("PreToolUse", "ended", false),
        ] {
            let e = StatusEvent {
                event: event.into(),
                status: status.into(),
                ..Default::default()
            };
            assert_eq!(e.in_place(), yes, "{event} {status}");
        }
    }

    #[test]
    fn counting_reads_again_only_while_a_read_counts_more() {
        let mut r = Reads::default();
        assert!(r.counting("hub", 9));
        assert!(r.counting("hub", 4));
        assert!(!r.counting("hub", 4));
        assert!(!r.counting("hub", 0));
        assert!(r.counting("hub", 3), "a new batch after it finished");
        assert!(!r.counting("laptop", 0));
    }
}
