//! Per-host message backlog (newest [`MESSAGE_LINES_KEPT`] per host) merged with live
//! `message` events from `agent events --all-kinds`, deduplicated by `msg` key.
//!
//! Each step of a message (`held`, `typed`, `delivered`, `unsent`) shares the same `msg`
//! (`<recording-host>:<n>`). In the per-host backlog we keep one entry per `msg` with its
//! latest state, bounded to the newest 50 per host. For edge consumers (such as the wall),
//! [`MessageLog::take_messages`] emits each `msg` once at first sight along with whether it
//! arrived live (`true`) or from a snapshot backlog (`false`).

use std::collections::{BTreeMap, HashSet, VecDeque};

use agent_manage::{MESSAGE_LINES_KEPT, MessageLine};

/// How many `msg` keys are remembered for first-sight deduplication across refreshes.
const SEEN_MESSAGES: usize = 4096;

#[derive(Debug, Clone)]
struct Entry {
    line: MessageLine,
    order: u64,
}

/// Deduplicated per-host message backlog plus first-sight stream for edge consumers.
#[derive(Debug, Clone, Default)]
pub struct MessageLog {
    per_host: BTreeMap<String, Vec<Entry>>,
    next_order: u64,
    seen_order: VecDeque<String>,
    seen: HashSet<String>,
    fresh: Vec<(MessageLine, bool)>,
}

impl MessageLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Ingests a host's backlog (e.g. `HostView::messages`), deduplicating by `msg` key
    /// and keeping at most [`MESSAGE_LINES_KEPT`] newest entries for `host`.
    pub fn ingest_backlog(&mut self, host: &str, lines: &[MessageLine]) {
        for line in lines {
            self.ingest_one(host, line.clone(), false);
        }
    }

    /// Ingests a snapshot's multi-host message list (e.g. from `agent export --json`),
    /// routing each entry to its recording host (`line.host()`).
    pub fn ingest_export_messages(&mut self, lines: &[MessageLine]) {
        for line in lines {
            let host = line.host().to_string();
            if !host.is_empty() {
                self.ingest_one(&host, line.clone(), false);
            }
        }
    }

    /// Ingests one live `message` event from `agent events --all-kinds`.
    pub fn ingest_live(&mut self, line: MessageLine) {
        let host = line.host().to_string();
        if host.is_empty() {
            return;
        }
        self.ingest_one(&host, line, true);
    }

    fn ingest_one(&mut self, host: &str, line: MessageLine, live: bool) {
        if host.is_empty() || line.msg.is_empty() {
            return;
        }
        let entries = self.per_host.entry(host.to_string()).or_default();
        if let Some(existing) = entries.iter_mut().find(|e| e.line.msg == line.msg) {
            if is_newer(&line, &existing.line) {
                existing.line = line.clone();
            }
        } else {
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
        self.note_fresh(line, live);
    }

    fn note_fresh(&mut self, line: MessageLine, live: bool) {
        if self.seen.contains(&line.msg) {
            return;
        }
        if self.seen_order.len() == SEEN_MESSAGES
            && let Some(old) = self.seen_order.pop_front()
        {
            self.seen.remove(&old);
        }
        self.seen.insert(line.msg.clone());
        self.seen_order.push_back(line.msg.clone());
        self.fresh.push((line, live));
    }

    /// The deduplicated backlog for `host`, oldest first (at most [`MESSAGE_LINES_KEPT`]).
    pub fn host_messages(&self, host: &str) -> Vec<MessageLine> {
        self.per_host
            .get(host)
            .map(|es| es.iter().map(|e| e.line.clone()).collect())
            .unwrap_or_default()
    }

    /// Every host's deduplicated backlog merged in timestamp order.
    pub fn all_messages(&self) -> Vec<&MessageLine> {
        let mut all: Vec<&Entry> = self.per_host.values().flatten().collect();
        all.sort_by(|a, b| {
            a.line
                .at
                .cmp(&b.line.at)
                .then_with(|| a.line.id.cmp(&b.line.id))
                .then_with(|| a.order.cmp(&b.order))
        });
        all.into_iter().map(|e| &e.line).collect()
    }

    /// Messages seen for the first time since the last call, each paired with whether it
    /// arrived live (`true`) or in a snapshot backlog (`false`).
    pub fn take_messages(&mut self) -> Vec<(MessageLine, bool)> {
        std::mem::take(&mut self.fresh)
    }

    /// Clears stored backlogs and deduplication history.
    pub fn clear(&mut self) {
        self.per_host.clear();
        self.seen_order.clear();
        self.seen.clear();
        self.fresh.clear();
    }
}

fn is_newer(incoming: &MessageLine, existing: &MessageLine) -> bool {
    if incoming.id > 0 && existing.id > 0 {
        incoming.id >= existing.id
    } else if !incoming.at.is_empty() && !existing.at.is_empty() {
        incoming.at >= existing.at
    } else {
        true
    }
}

fn sort_entries(entries: &mut [Entry]) {
    entries.sort_by(|a, b| {
        if a.line.id > 0 && b.line.id > 0 {
            a.line.id.cmp(&b.line.id)
        } else if !a.line.at.is_empty() && !b.line.at.is_empty() {
            a.line
                .at
                .cmp(&b.line.at)
                .then_with(|| a.order.cmp(&b.order))
        } else {
            a.order.cmp(&b.order)
        }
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
        log.ingest_live(msg("hub", 13, 3, "held", "2026-12-04T10:01:00Z"));
        log.ingest_live(msg("hub", 14, 3, "delivered", "2026-12-04T10:01:02Z"));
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
        // A live message arrives while an older 50-message snapshot is in flight.
        log.ingest_live(msg("hub", 200, 99, "typed", "2026-12-04T12:00:00Z"));
        let snap: Vec<MessageLine> = (1..=60)
            .map(|i| {
                msg(
                    "hub",
                    i,
                    i,
                    "typed",
                    &format!("2026-12-04T11:{:02}:00Z", i % 60),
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
                    &format!("2026-12-04T11:{:02}:00Z", i % 60),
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
}
