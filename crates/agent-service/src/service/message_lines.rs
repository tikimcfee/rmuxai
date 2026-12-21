//! Message lines (`MessageLine`): each step of a message to one of this
//! host's agents (typed, held, delivered, or typed but not submitted),
//! recorded as an agent event (agent_store::AGENT_MESSAGE) and published on
//! the bus (`rmux/<host>/message`).
//!
//! Where a write describes the step, the event goes in its transaction: a
//! hold is the insert of the pending row, a hook's hand-over is its claim.
//! A typed message's claim comes before the typing, which can fail and put
//! it back, so its line is recorded once the typing is done. Slash commands
//! aren't messages (they're typed unmarked, to run) and get no line.

use agent_base::util::{sanitize_terminal, strip_ansi};
use agent_bus::{
    HOST_NOT_VERIFIED, LINE_MESSAGE, MESSAGE_PREVIEW_CHARS, MessageLine, VIA_BUS, VIA_LOCAL,
};
use agent_store::{AGENT_MESSAGE, AgentEvent, Message, Time};

use super::agent_service::AgentService;
use super::slash::is_slash_command;

/// Who a message's `[from ...]` tag says sent it (`name@host`,
/// `person@host`, `claude-session@host`, ...), and how long the tag is with
/// the space after it; None for a message without one.
pub fn message_sender(content: &str) -> Option<(String, usize)> {
    let rest = content.strip_prefix("[from ")?;
    let (who, _) = rest.split_once("] ")?;
    let tag_len = "[from ".len() + who.len() + "] ".len();
    if let Some((what, host)) = who.rsplit_once(" on ") {
        // "[from a person on laptop]", "[from a Claude session on laptop]"
        let what = what
            .strip_prefix("a ")
            .or_else(|| what.strip_prefix("an "))?;
        if host.is_empty() || host.contains(char::is_whitespace) {
            return None;
        }
        let kind = what.to_lowercase().replace(' ', "-");
        return Some((format!("{kind}@{host}"), tag_len));
    }
    if who.is_empty() || who.contains(char::is_whitespace) || !who.contains('@') {
        return None;
    }
    Some((who.to_string(), tag_len))
}

/// How much of a message is redacted before its preview is cut from it: far more than the
/// preview, so a secret that starts inside the preview (a token, a sign-in URL, a private key
/// block) is matched whole, not cut first and missed.
const REDACT_WINDOW_CHARS: usize = 16 * 1024;

/// A message's preview: its first MESSAGE_PREVIEW_CHARS characters after
/// its `[from ...]` tag (which a line's `from` says), with secrets redacted
/// in place (`agent_dream::scrub::redact`, as transcripts are read) and
/// stripped of terminal control sequences. A preview is stored as an event
/// and published to every linked host, so the secret never leaves here.
pub fn message_preview(content: &str) -> String {
    let body = match message_sender(content) {
        Some((_, n)) => &content[n..],
        None => content,
    };
    let window: String = body.chars().take(REDACT_WINDOW_CHARS).collect();
    // Colors and cursor moves go whole first, then every other control
    // character, so none can split a secret for the redactor and leave the
    // halves to be rejoined after it. The redactor's markers are plain text,
    // so nothing it writes needs sanitizing again.
    let clean = sanitize_terminal(&strip_ansi(&window));
    agent_dream::scrub::redact(&clean)
        .chars()
        .take(MESSAGE_PREVIEW_CHARS)
        .collect()
}

/// A message event in a store as its wire [`MessageLine`]: `host` is the
/// store's host, which recorded it.
pub fn message_line(host: &str, ev: &AgentEvent) -> MessageLine {
    MessageLine {
        r#type: LINE_MESSAGE.to_string(),
        id: ev.id,
        msg: format!("{host}:{}", ev.message_id),
        origin: ev.origin.clone(),
        from: ev.sender.clone(),
        to: format!("{}@{host}", ev.agent),
        at: agent_wire::Time::from_utc(ev.at.timestamp()),
        state: ev.status.clone(),
        via: ev.via.clone(),
        preview: ev.detail.clone(),
    }
}

impl AgentService {
    /// The message event for m reaching state (agent_bus::MESSAGE_*), or
    /// None for a slash command.
    pub(crate) fn message_event(&self, m: &Message, state: &str) -> Option<AgentEvent> {
        if is_slash_command(&m.content) {
            return None;
        }
        let host = &self.cfg.host;
        let origin = if m.origin.is_empty() {
            host.clone()
        } else {
            m.origin.clone()
        };
        let sender = match message_sender(&m.content) {
            Some((from, _)) => from,
            // Unmarked (a spawn's first message, say): the sender the row
            // records.
            None => match m.sender_id.as_str() {
                "" | "user" | "remote" => format!("person@{origin}"),
                s if s.contains('@') || s.ends_with(HOST_NOT_VERIFIED) => s.to_string(),
                s => format!("{s}@{host}"),
            },
        };
        // Historical entry whose origin was recorded unverified: preserve the
        // marker on the rendered sender line when not already present.
        let sender = if origin.ends_with(HOST_NOT_VERIFIED) && !sender.ends_with(HOST_NOT_VERIFIED)
        {
            format!("{sender} {HOST_NOT_VERIFIED}")
        } else {
            sender
        };
        Some(AgentEvent {
            at: Time::now(),
            kind: AGENT_MESSAGE.to_string(),
            agent: m.receiver_id.clone(),
            status: state.to_string(),
            detail: message_preview(&m.content),
            message_id: m.id,
            sender,
            via: if m.origin.is_empty() {
                VIA_LOCAL
            } else {
                VIA_BUS
            }
            .to_string(),
            origin,
            ..AgentEvent::default()
        })
    }

    /// The message events for msgs, each reaching the state state gives it.
    pub(crate) fn message_events<'a>(
        &self,
        msgs: &'a [Message],
        state: impl Fn(&'a Message) -> &'static str,
    ) -> Vec<AgentEvent> {
        msgs.iter()
            .filter_map(|m| self.message_event(m, state(m)))
            .collect()
    }

    /// Records message events in a transaction of their own and publishes
    /// them. Best-effort: the message is already where it went, which a
    /// missing line mustn't undo.
    pub(crate) fn record_message_events(&self, mut evs: Vec<AgentEvent>) {
        if evs.is_empty() || self.storage.record_agent_events(&mut evs).is_err() {
            return;
        }
        self.publish_message_events(&evs);
    }

    /// Announces recorded message events on the bus, as status events are
    /// (best-effort).
    pub(crate) fn publish_message_events(&self, evs: &[AgentEvent]) {
        let Some(events) = &self.events else {
            return;
        };
        for ev in evs {
            let _ = events.publish_message_line(&message_line(&self.cfg.host, ev));
        }
    }

    /// This host's newest `limit` message lines, oldest first (the list op's
    /// `messages`).
    pub fn message_lines(&self, limit: usize) -> anyhow::Result<Vec<MessageLine>> {
        Ok(self
            .storage
            .message_events(limit as i64)?
            .iter()
            .map(|ev| message_line(&self.cfg.host, ev))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_sender() {
        for (content, want) in [
            ("[from lead@laptop] run the tests", Some("lead@laptop")),
            ("[from a person on hub] hi", Some("person@hub")),
            (
                "[from a Claude session on hub] hi",
                Some("claude-session@hub"),
            ),
            ("[from an agy session on hub] hi", Some("agy-session@hub")),
            ("[from a kimi session on hub] hi", Some("kimi-session@hub")),
            ("[from an AI session on hub] hi", Some("ai-session@hub")),
            ("run the tests", None),
            ("[from lead] no host", None),
            ("[from lead@laptop]no space", None),
        ] {
            assert_eq!(
                message_sender(content).map(|(f, _)| f),
                want.map(str::to_string),
                "{content:?}"
            );
        }
    }

    #[test]
    fn test_message_preview() {
        assert_eq!(
            message_preview("[from lead@laptop] run the tests"),
            "run the tests"
        );
        // Colors go whole, other control characters one by one; newlines
        // and tabs stay.
        assert_eq!(
            message_preview("[from a person on hub] \x1b]0;title\x07red\x1b[31m\tok\r\nnext"),
            "]0;titlered\tok\nnext"
        );
        let long = format!("[from lead@laptop] {}", "é".repeat(300));
        let p = message_preview(&long);
        assert_eq!(p.chars().count(), MESSAGE_PREVIEW_CHARS);
        assert!(p.chars().all(|c| c == 'é'));
        assert_eq!(message_preview("untagged"), "untagged");
    }

    #[test]
    fn test_message_preview_redacts_secrets_in_place() {
        let token = "ghp_0123456789abcdefghijABCDEFGHIJ012345";
        let code = "4f9c2e71b8a";
        let state = "x7Kq2mZ9";
        let msg = format!(
            "[from lead@laptop] use {token} and sign in at https://login.example.com/oauth/authorize?client_id=app&code={code}&state={state} then rerun"
        );
        let p = message_preview(&msg);
        for secret in [token, code, state] {
            assert!(!p.contains(secret), "{secret} in the preview: {p}");
        }
        assert!(p.starts_with("use [redacted"), "{p}");
        assert!(
            p.contains("https://login.example.com/oauth/authorize?"),
            "{p}"
        );
        assert!(p.chars().count() <= MESSAGE_PREVIEW_CHARS);

        // A secret that runs past the cut is still matched whole: none of it shows.
        let pad = "x ".repeat(55);
        let msg = format!("[from lead@laptop] {pad}password={token}");
        let p = message_preview(&msg);
        assert!(!p.contains("ghp_0123"), "a cut secret showed: {p}");

        // Terminal codes in the middle of a token don't hide it from the redactor.
        let p =
            message_preview("[from lead@laptop] ghp_0123456789\x1b[31mabcdefghijABCDEFGHIJ012345");
        assert!(!p.contains("ghp_0123"), "{p}");
        // Nor do lone control characters (a BEL, a NUL), which sanitizing drops and would
        // otherwise rejoin after the redactor had looked.
        for split in ["\x07", "\0", "\x7f"] {
            let msg = format!("[from lead@laptop] ghp_0123456789{split}abcdefghijABCDEFGHIJ012345");
            let p = message_preview(&msg);
            assert!(!p.contains("ghp_0123"), "split by {split:?}: {p}");
        }
    }
}
