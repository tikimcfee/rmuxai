//! Display-client focus: what a display (a wall, say) on a host has in front of a person,
//! one record per client, on `gomux/<host>/focus/<client>` (the wall-focus contract,
//! docs/FLEET.md "Client focus"). A record is a hint: it grants nothing, and whoever acts on
//! it checks the target first.
//!
//! The host's bus publishes each change there, and answers a query there with the client's
//! current record (a JSON array of records; a query for `focus/*` gets every client's).

use std::sync::LazyLock;
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::util::sanitize_terminal;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::client::{Conn, Msg, Subscription};
use crate::contract::{is_valid_name, subject_client_focus, validate_agent, validate_host};
use crate::gotime::Time;
use crate::runtime::{Context, block_on};

/// How long a read of another host's client focus waits for it.
pub const CLIENT_FOCUS_TIMEOUT: Duration = Duration::from_secs(3);

static CLIENT_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$").unwrap());

/// termd terminal and namespace names: plain characters only, since they end up on screens.
static TERMINAL_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._@:-]{0,127}$").unwrap());

/// One display client's focus on a host. `agent` names an agent on `target_host`; with no
/// agent, the target is the raw termd terminal `terminal` in namespace `ns` there. `for_bot`
/// names the one bot the record is meant for (null: any). A cleared record has no target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientFocus {
    pub host: String,
    #[serde(default)]
    pub target_host: String,
    pub client: String,
    #[serde(default)]
    pub ns: String,
    #[serde(default)]
    pub terminal: String,
    #[serde(default)]
    pub session: String,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub for_bot: Option<String>,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub at: Time,
    #[serde(default)]
    pub cleared: bool,
}

impl ClientFocus {
    /// A cleared record: `client` on `host` has nothing in focus (at `at`; zero when it never
    /// had).
    pub fn cleared(host: &str, client: &str, at: Time) -> Self {
        Self {
            host: host.to_string(),
            target_host: host.to_string(),
            client: client.to_string(),
            at,
            cleared: true,
            ..Default::default()
        }
    }

    /// Checks every field a host may send: names, and a target that matches `cleared`.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_host(&self.host)?;
        validate_client(&self.client)?;
        if !self.target_host.is_empty() {
            validate_host(&self.target_host)?;
        }
        if let Some(bot) = &self.for_bot {
            validate_bot(bot)?;
        }
        if self.cleared {
            return Ok(());
        }
        match &self.agent {
            Some(a) => validate_agent(a)?,
            None => validate_terminal(&self.terminal, "terminal")?,
        }
        if !self.ns.is_empty() {
            validate_terminal(&self.ns, "namespace")?;
        }
        Ok(())
    }

    /// What screens show from another host: fields stripped of terminal control sequences.
    fn sanitized(mut self) -> Self {
        self.ns = sanitize_terminal(&self.ns);
        self.terminal = sanitize_terminal(&self.terminal);
        self.session = sanitize_terminal(&self.session);
        self
    }
}

/// A display client's name: a letter or digit, then letters, digits, `_` or `-`.
pub fn validate_client(name: &str) -> anyhow::Result<()> {
    if !CLIENT_PATTERN.is_match(name) {
        anyhow::bail!(
            "invalid client name {} (a letter or digit, then letters, digits, _ or -; at most 64)",
            quote(name)
        );
    }
    Ok(())
}

/// A bot's name (`--for-bot`): checked as an agent name is.
pub fn validate_bot(name: &str) -> anyhow::Result<()> {
    if !is_valid_name(name) {
        anyhow::bail!("invalid bot name {}", quote(name));
    }
    Ok(())
}

/// A termd terminal or namespace name.
pub fn validate_terminal(name: &str, what: &str) -> anyhow::Result<()> {
    if !TERMINAL_PATTERN.is_match(name) {
        anyhow::bail!("invalid {what} name {}", quote(name));
    }
    Ok(())
}

/// Publishes `rec` on its key. Like any put it only queues: flush before exiting.
pub fn publish_client_focus(nc: &Conn, rec: &ClientFocus) -> anyhow::Result<()> {
    rec.validate()?;
    let data =
        serde_json::to_vec(rec).map_err(|e| anyhow::anyhow!("encoding client focus: {e}"))?;
    nc.publish(&subject_client_focus(&rec.host, &rec.client), data)
}

/// Decodes a client focus record that arrived on `subject`, refusing one whose host or
/// client isn't the key's.
pub fn decode_client_focus(subject: &str, data: &[u8]) -> anyhow::Result<ClientFocus> {
    let rec: ClientFocus = serde_json::from_slice(data)
        .map_err(|e| anyhow::anyhow!("decoding client focus on {subject}: {e}"))?;
    check_key(subject, &rec)?;
    Ok(rec.sanitized())
}

fn check_key(subject: &str, rec: &ClientFocus) -> anyhow::Result<()> {
    rec.validate()
        .map_err(|e| anyhow::anyhow!("client focus on {subject}: {e:#}"))?;
    if subject != subject_client_focus(&rec.host, &rec.client) {
        anyhow::bail!(
            "client focus on {subject} claims to be host {}'s client {}",
            quote(&rec.host),
            quote(&rec.client)
        );
    }
    Ok(())
}

/// The answer a host's bus gives a query on `gomux/<host>/focus/<client>`: `records`, as a
/// JSON array.
pub fn encode_client_focus_reply(records: &[ClientFocus]) -> anyhow::Result<Vec<u8>> {
    serde_json::to_vec(records).map_err(|e| anyhow::anyhow!("encoding client focus: {e}"))
}

/// Asks `host`'s bus for `client`'s current record. A host that has none answers with a
/// cleared record; no answer at all is an error that says so ([`crate::is_unanswered`]).
pub fn request_client_focus(
    nc: &Conn,
    host: &str,
    client: &str,
    timeout: Duration,
) -> anyhow::Result<ClientFocus> {
    validate_host(host)?;
    validate_client(client)?;
    let subject = subject_client_focus(host, client);
    let msg = nc.request(&subject, Vec::new(), timeout)?;
    let records: Vec<ClientFocus> = serde_json::from_slice(&msg.data)
        .map_err(|e| anyhow::anyhow!("decoding client focus from host {}: {e}", quote(host)))?;
    let mut found = None;
    for rec in records {
        check_key(&subject, &rec)?;
        found = Some(rec.sanitized());
    }
    Ok(found.unwrap_or_else(|| ClientFocus::cleared(host, client, Time::default())))
}

/// Blocking subscription to one host's client's focus changes, decoded and checked against
/// their key.
pub struct ClientFocusSubscription {
    sub: Subscription,
}

impl ClientFocusSubscription {
    /// Blocks until the next valid record arrives, `ctx` ends, or the subscription closes.
    /// Malformed or forged records are skipped.
    pub fn next(&mut self, ctx: &Context) -> anyhow::Result<ClientFocus> {
        loop {
            let msg: Msg = block_on(async {
                tokio::select! {
                    biased;
                    cerr = ctx.done() => Err(anyhow::Error::new(cerr)),
                    m = self.sub.recv() => m.ok_or_else(|| anyhow::anyhow!("bus: subscription closed")),
                }
            })?;
            if let Ok(rec) = decode_client_focus(&msg.subject, &msg.data) {
                return Ok(rec);
            }
        }
    }
}

/// Subscribes to `host`'s client `client` and flushes, so every change published after this
/// returns arrives.
pub fn subscribe_client_focus(
    nc: &Conn,
    host: &str,
    client: &str,
) -> anyhow::Result<ClientFocusSubscription> {
    validate_host(host)?;
    validate_client(client)?;
    let subject = subject_client_focus(host, client);
    let sub = nc
        .subscribe(&subject)
        .map_err(|e| anyhow::anyhow!("subscribing to client focus: {e}"))?;
    nc.flush_timeout(Duration::from_secs(2))
        .map_err(|e| anyhow::anyhow!("subscribing to client focus: {e}"))?;
    Ok(ClientFocusSubscription { sub })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec() -> ClientFocus {
        ClientFocus {
            host: "laptop".into(),
            target_host: "hub".into(),
            client: "wall".into(),
            ns: "agents".into(),
            terminal: "agent-helper".into(),
            session: "agent-helper".into(),
            agent: Some("helper".into()),
            for_bot: Some("phone".into()),
            at: Time::now(),
            cleared: false,
        }
    }

    #[test]
    fn test_json_shape_is_the_contracts() {
        let mut r = rec();
        r.agent = None;
        r.for_bot = None;
        let v: serde_json::Value = serde_json::to_value(&r).unwrap();
        let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(|k| k.as_str()).collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "agent",
                "at",
                "cleared",
                "client",
                "for_bot",
                "host",
                "ns",
                "session",
                "target_host",
                "terminal"
            ]
        );
        assert!(v["agent"].is_null() && v["for_bot"].is_null());
    }

    #[test]
    fn test_client_names() {
        for ok in ["wall", "w", "Wall-2", "a_b", "0x"] {
            validate_client(ok).unwrap();
        }
        for bad in ["", "-wall", "_w", "wall/x", "wall*", "a b", &"x".repeat(65)] {
            assert!(validate_client(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn test_decode_refuses_a_record_for_another_key() {
        let r = rec();
        let data = serde_json::to_vec(&r).unwrap();
        decode_client_focus("gomux/laptop/focus/wall", &data).unwrap();
        assert!(decode_client_focus("gomux/phone/focus/wall", &data).is_err());
        assert!(decode_client_focus("gomux/laptop/focus/other", &data).is_err());
    }

    #[test]
    fn test_validate_needs_a_target_unless_cleared() {
        let mut r = rec();
        r.agent = None;
        r.terminal = String::new();
        assert!(r.validate().is_err());
        r.terminal = "term-12".into();
        r.validate().unwrap();
        let c = ClientFocus::cleared("laptop", "wall", Time::now());
        c.validate().unwrap();
        let mut bad = rec();
        bad.for_bot = Some("no such/bot".into());
        assert!(bad.validate().is_err());
    }
}
