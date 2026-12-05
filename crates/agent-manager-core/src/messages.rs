//! Per-host message backlog (newest [`MESSAGE_LINES_KEPT`] per host) merged with live
//! `message` events from `agent events --all-kinds`, deduplicated by `msg` key.
//!
//! Each step of a message (`held`, `typed`, `delivered`, `unsent`) shares the same `msg`
//! (`<recording-host>:<n>`). In the per-host backlog we keep one entry per `msg` with its
//! latest state, bounded to the newest 50 per host. For edge consumers (such as the wall),
//! [`MessageLog::take_messages`] emits each `msg` once at first sight (and again after a
//! store reset where a newer timestamp arrives with a lower id), bounded so callers that
//! never drain it do not grow memory without limit.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};

use agent_manage::{MESSAGE_LINES_KEPT, MessageLine};
use chrono::{DateTime, Utc};

/// How many `msg` keys are remembered for first-sight deduplication across refreshes.
const SEEN_MESSAGES: usize = 4096;

/// Bounds the undrained first-sight queue so callers that never call
/// [`MessageLog::take_messages`] (such as the standalone GUI) do not accumulate entries.
pub const MAX_FRESH_MESSAGES: usize = 512;

#[derive(Debug, Clone)]
struct Entry {
    line: MessageLine,
    order: u64,
}

#[derive(Debug, Clone)]
struct SeenRecord {
    id: i64,
    at: String,
    state: String,
}

/// Result of ingesting a live `message` event into [`MessageLog`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveIngest {
    /// Event was empty or older than a step already recorded for this `msg`.
    Ignored,
    /// Event was accepted (first sight, newer step, duplicate of current step, or store reset).
    Applied {
        /// Prior state of this `msg`, or `None` on first sight / store reset.
        prev_state: Option<String>,
    },
}

/// Deduplicated per-host message backlog plus bounded first-sight stream for edge consumers.
#[derive(Debug, Clone, Default)]
pub struct MessageLog {
    per_host: BTreeMap<String, Vec<Entry>>,
    next_order: u64,
    seen_order: VecDeque<String>,
    seen: HashMap<String, SeenRecord>,
    fresh: VecDeque<(MessageLine, bool)>,
}

impl MessageLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingests a host's backlog (e.g. `HostView::messages`), deduplicating by `msg` key
    /// and keeping at most [`MESSAGE_LINES_KEPT`] newest entries for `host`.
    pub fn ingest_backlog(&mut self, host: &str, lines: &[MessageLine]) {
        for line in lines {
            let _ = self.ingest_one(host, line.clone(), false);
        }
    }

    /// Ingests a snapshot's multi-host message list (e.g. from `agent export --json`),
    /// routing each entry to its recording host (`line.host()`).
    pub fn ingest_export_messages(&mut self, lines: &[MessageLine]) {
        for line in lines {
            let host = line.host().to_string();
            if !host.is_empty() {
                let _ = self.ingest_one(&host, line.clone(), false);
            }
        }
    }

    /// Ingests one live `message` event from `agent events --all-kinds`.
    pub fn ingest_live(&mut self, line: MessageLine) -> LiveIngest {
        let host = line.host().to_string();
        if host.is_empty() {
            return LiveIngest::Ignored;
        }
        self.ingest_one(&host, line, true)
    }

    fn ingest_one(&mut self, host: &str, line: MessageLine, live: bool) -> LiveIngest {
        if host.is_empty() || line.msg.is_empty() {
            return LiveIngest::Ignored;
        }
        let mut reset = false;
        let prev_state: Option<String>;
        let entries = self.per_host.entry(host.to_string()).or_default();
        if let Some(existing) = entries.iter_mut().find(|e| e.line.msg == line.msg) {
            if is_store_reset(&line, existing.line.id, &existing.line.at) {
                reset = true;
                prev_state = None;
                self.next_order += 1;
                existing.line = line.clone();
                existing.order = self.next_order;
                sort_entries(entries);
            } else if is_newer(&line, &existing.line) {
                prev_state = Some(existing.line.state.clone());
                existing.line = line.clone();
                sort_entries(entries);
            } else {
                return LiveIngest::Ignored;
            }
        } else {
            if let Some(prev) = self.seen.get(&line.msg) {
                if is_store_reset(&line, prev.id, &prev.at) {
                    reset = true;
                    prev_state = None;
                } else if is_newer_than(&line, prev.id, &prev.at) {
                    prev_state = Some(prev.state.clone());
                } else {
                    return LiveIngest::Ignored;
                }
            } else {
                prev_state = None;
            }
            self.next_order += 1;
            entries.push(Entry {
                line: line.clone(),
                order: self.next_order,
            });
            sort_entries(entries);
            if entries.len() > MESSAGE_LINES_KEPT {
                let drop_n = entries.len() - MESSAGE_LINES_KEPT;
                entries.drain(0..drop_n);
            }
        }
        self.note_fresh(line, live, reset);
        LiveIngest::Applied { prev_state }
    }

    fn note_fresh(&mut self, line: MessageLine, live: bool, force_reset: bool) {
        if let Some(prev) = self.seen.get_mut(&line.msg) {
            let reset = force_reset || is_store_reset(&line, prev.id, &prev.at);
            if !reset {
                if is_newer_than(&line, prev.id, &prev.at) {
                    prev.id = line.id;
                    prev.at = line.at;
                    prev.state = line.state;
                }
                return;
            }
            prev.id = line.id;
            prev.at = line.at.clone();
            prev.state = line.state.clone();
            self.push_fresh(line, live);
            return;
        }
        if self.seen_order.len() == SEEN_MESSAGES
            && let Some(old) = self.seen_order.pop_front()
        {
            self.seen.remove(&old);
        }
        self.seen.insert(
            line.msg.clone(),
            SeenRecord {
                id: line.id,
                at: line.at.clone(),
                state: line.state.clone(),
            },
        );
        self.seen_order.push_back(line.msg.clone());
        self.push_fresh(line, live);
    }

    fn push_fresh(&mut self, line: MessageLine, live: bool) {
        if self.fresh.len() == MAX_FRESH_MESSAGES {
            self.fresh.pop_front();
        }
        self.fresh.push_back((line, live));
    }

    /// The deduplicated backlog for `host`, oldest first (at most [`MESSAGE_LINES_KEPT`]).
    pub fn host_messages(&self, host: &str) -> Vec<MessageLine> {
        self.per_host
            .get(host)
            .map(|es| es.iter().map(|e| e.line.clone()).collect())
            .unwrap_or_default()
    }

    /// Every host's deduplicated backlog merged in parsed timestamp order.
    pub fn all_messages(&self) -> Vec<&MessageLine> {
        let mut all: Vec<&Entry> = self.per_host.values().flatten().collect();
        all.sort_by(|a, b| {
            compare_at(&a.line.at, &b.line.at)
                .then_with(|| a.line.id.cmp(&b.line.id))
                .then_with(|| a.order.cmp(&b.order))
        });
        all.into_iter().map(|e| &e.line).collect()
    }

    /// Messages seen for the first time since the last call (and replacements after a store
    /// reset), each paired with whether it arrived live (`true`) or in a snapshot backlog
    /// (`false`). Bounded to [`MAX_FRESH_MESSAGES`] newest entries if never drained.
    pub fn take_messages(&mut self) -> Vec<(MessageLine, bool)> {
        self.fresh.drain(..).collect()
    }

    /// Clears stored backlogs and deduplication history.
    pub fn clear(&mut self) {
        self.per_host.clear();
        self.seen_order.clear();
        self.seen.clear();
        self.fresh.clear();
    }
}

fn parse_at(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

fn compare_at(a: &str, b: &str) -> Ordering {
    match (parse_at(a), parse_at(b)) {
        (Some(ta), Some(tb)) => ta.cmp(&tb),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => a.cmp(b),
    }
}

fn is_store_reset(incoming: &MessageLine, prev_id: i64, prev_at: &str) -> bool {
    incoming.id > 0
        && prev_id > 0
        && incoming.id < prev_id
        && compare_at(&incoming.at, prev_at) == Ordering::Greater
}

fn is_newer_than(incoming: &MessageLine, prev_id: i64, prev_at: &str) -> bool {
    if is_store_reset(incoming, prev_id, prev_at) {
        return true;
    }
    if incoming.id > 0 && prev_id > 0 {
        incoming.id >= prev_id
    } else if !incoming.at.is_empty() && !prev_at.is_empty() {
        compare_at(&incoming.at, prev_at) != Ordering::Less
    } else {
        true
    }
}

fn is_newer(incoming: &MessageLine, existing: &MessageLine) -> bool {
    is_newer_than(incoming, existing.id, &existing.at)
}

fn sort_entries(entries: &mut [Entry]) {
    entries.sort_by(|a, b| {
        let by_time = if !a.line.at.is_empty() || !b.line.at.is_empty() {
            compare_at(&a.line.at, &b.line.at)
        } else {
            Ordering::Equal
        };
        by_time
            .then_with(|| a.line.id.cmp(&b.line.id))
            .then_with(|| a.order.cmp(&b.order))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(host: &str, id: i64, n: i64, state: &str, at: &str) -> MessageLine {
        MessageLine {
            id,
            msg: format!("{host}:{n}"),
            origin: host.into(),
            from: format!("lead@{host}"),
            to: format!("worker@{host}"),
            at: at.into(),
            state: state.into(),
            via: "local".into(),
            preview: format!("msg {n}"),
        }
    }

    #[test]
    fn backlog_and_live_events_deduplicate_by_msg_key() {
        let mut log = MessageLog::new();
        // Backlog holds two steps for hub:1 (held then delivered) and one for hub:2.
        log.ingest_backlog(
            "hub",
            &[
                msg("hub", 10, 1, "held", "2026-12-04T10:00:00Z"),
                msg("hub", 11, 1, "delivered", "2026-12-04T10:00:05Z"),
                msg("hub", 12, 2, "typed", "2026-12-04T10:00:10Z"),
            ],
        );
        let hub = log.host_messages("hub");
        assert_eq!(hub.len(), 2);
        assert_eq!(
            (hub[0].msg.as_str(), hub[0].state.as_str()),
            ("hub:1", "delivered")
        );
        assert_eq!(
            (hub[1].msg.as_str(), hub[1].state.as_str()),
            ("hub:2", "typed")
        );

        let first = log.take_messages();
        assert_eq!(first.len(), 2);
        assert_eq!((first[0].0.msg.as_str(), first[0].1), ("hub:1", false));
        assert_eq!((first[1].0.msg.as_str(), first[1].1), ("hub:2", false));

        // Live event for hub:3 arrives held, then delivered, then re-appears in a refresh.
        assert_eq!(
            log.ingest_live(msg("hub", 13, 3, "held", "2026-12-04T10:01:00Z")),
            LiveIngest::Applied { prev_state: None }
        );
        assert_eq!(
            log.ingest_live(msg("hub", 14, 3, "delivered", "2026-12-04T10:01:02Z")),
            LiveIngest::Applied {
                prev_state: Some("held".into())
            }
        );
        // Out-of-order replay of the older held step is ignored.
        assert_eq!(
            log.ingest_live(msg("hub", 13, 3, "held", "2026-12-04T10:01:00Z")),
            LiveIngest::Ignored
        );
        log.ingest_backlog(
            "hub",
            &[msg("hub", 14, 3, "delivered", "2026-12-04T10:01:02Z")],
        );
        let hub = log.host_messages("hub");
        assert_eq!(hub.len(), 3);
        assert_eq!(
            (hub[2].msg.as_str(), hub[2].state.as_str()),
            ("hub:3", "delivered")
        );

        let live_batch = log.take_messages();
        assert_eq!(live_batch.len(), 1, "each msg emitted once");
        assert_eq!(
            (live_batch[0].0.msg.as_str(), live_batch[0].1),
            ("hub:3", true)
        );
        assert!(log.take_messages().is_empty());
    }

    #[test]
    fn per_host_cap_of_fifty_keeps_newest_and_isolates_hosts() {
        let mut log = MessageLog::new();
        // A live message arrives while an older 60-message snapshot is in flight.
        log.ingest_live(msg("hub", 200, 99, "typed", "2026-12-04T12:00:00Z"));
        let snap: Vec<MessageLine> = (1..=60)
            .map(|i| {
                msg(
                    "hub",
                    i,
                    i,
                    "typed",
                    &format!("2026-12-04T{:02}:{:02}:00Z", 10 + i / 60, i % 60),
                )
            })
            .collect();
        log.ingest_backlog("hub", &snap);
        let phone_snap: Vec<MessageLine> = (1..=55)
            .map(|i| {
                msg(
                    "phone",
                    i,
                    i,
                    "typed",
                    &format!("2026-12-04T{:02}:{:02}:00Z", 10 + i / 60, i % 60),
                )
            })
            .collect();
        log.ingest_export_messages(&phone_snap);

        let hub = log.host_messages("hub");
        assert_eq!(hub.len(), MESSAGE_LINES_KEPT);
        assert_eq!(
            hub.last().unwrap().msg,
            "hub:99",
            "newest live message kept"
        );
        assert_eq!(hub.first().unwrap().msg, "hub:12");

        let phone = log.host_messages("phone");
        assert_eq!(phone.len(), MESSAGE_LINES_KEPT);
        assert_eq!(phone.first().unwrap().msg, "phone:6");
        assert_eq!(phone.last().unwrap().msg, "phone:55");
    }

    #[test]
    fn fresh_queue_is_bounded_when_never_drained() {
        let mut log = MessageLog::new();
        let total = MAX_FRESH_MESSAGES + 120;
        for i in 1..=total {
            let secs = i as i64;
            log.ingest_live(msg(
                "hub",
                secs,
                secs,
                "typed",
                &format!(
                    "2026-12-04T{:02}:{:02}:{:02}Z",
                    secs / 3600,
                    (secs / 60) % 60,
                    secs % 60
                ),
            ));
        }
        let batch = log.take_messages();
        assert_eq!(batch.len(), MAX_FRESH_MESSAGES);
        assert_eq!(batch.first().unwrap().0.msg, format!("hub:{}", 121));
        assert_eq!(batch.last().unwrap().0.msg, format!("hub:{total}"));
    }

    #[test]
    fn store_reset_with_newer_time_and_lower_id_replaces_and_reemits() {
        let mut log = MessageLog::new();
        log.ingest_backlog(
            "hub",
            &[msg("hub", 500, 1, "delivered", "2026-12-04T10:00:00Z")],
        );
        assert_eq!(log.take_messages().len(), 1);

        // Store reset: hub:1 comes back with id=1 and a newer timestamp.
        let reset = msg("hub", 1, 1, "held", "2026-12-04T12:00:00Z");
        assert_eq!(
            log.ingest_live(reset.clone()),
            LiveIngest::Applied { prev_state: None },
            "store reset starts fresh state"
        );
        let hub = log.host_messages("hub");
        assert_eq!(hub.len(), 1);
        assert_eq!((hub[0].id, hub[0].state.as_str()), (1, "held"));
        let fresh = log.take_messages();
        assert_eq!(fresh.len(), 1, "re-emitted after store reset");
        assert_eq!((fresh[0].0.id, fresh[0].1), (1, true));
    }

    #[test]
    fn timestamps_compare_as_parsed_instants_across_timezones() {
        let mut log = MessageLog::new();
        // 10:00-06:00 == 16:00Z, which is AFTER 15:00Z even though "10" < "15" as strings.
        log.ingest_backlog("hub", &[msg("hub", 10, 1, "held", "2026-12-04T15:00:00Z")]);
        log.ingest_backlog(
            "phone",
            &[msg("phone", 1, 1, "typed", "2026-12-04T10:00:00-06:00")],
        );
        let all = log.all_messages();
        assert_eq!(all[0].msg, "hub:1");
        assert_eq!(all[1].msg, "phone:1");

        // Same instant comparison detects a store reset across timezone offsets.
        log.ingest_live(msg("hub", 1, 1, "typed", "2026-12-04T10:00:00-06:00"));
        let hub = log.host_messages("hub");
        assert_eq!((hub[0].id, hub[0].state.as_str()), (1, "typed"));
    }
}
