//! Display-client focus kept in this host's store (`docs/FLEET.md`, "Client focus"): one
//! record per client in `host_state["focus/<client>"]`, the last change, a clear included.
//! The record shape and its bus side are `agent_bus::client_focus`.

use agent_bus::{ClientFocus, Time, validate_client};
use agent_store::Store;
use anyhow::{Context as _, Result};

const KEY_PREFIX: &str = "focus/";

fn key(client: &str) -> String {
    format!("{KEY_PREFIX}{client}")
}

/// `client`'s last change on this host (`host`), a clear included; a cleared record with a
/// zero time when it never had focus.
pub fn get(store: &Store, host: &str, client: &str) -> Result<ClientFocus> {
    validate_client(client)?;
    let Some(raw) = store.get_host_state(&key(client))? else {
        return Ok(ClientFocus::cleared(host, client, Time::default()));
    };
    serde_json::from_str(raw.trim())
        .with_context(|| format!("decoding client focus from host_state[\"{}\"]", key(client)))
}

/// Every client's last change on this host, by client name. A record that doesn't decode is
/// left out.
pub fn list(store: &Store) -> Result<Vec<ClientFocus>> {
    Ok(store
        .host_states_with_prefix(KEY_PREFIX)?
        .into_iter()
        .filter_map(|(_, v)| serde_json::from_str(v.trim()).ok())
        .collect())
}

/// Stores `rec` as its client's current record (after checking it).
pub fn set(store: &Store, rec: &ClientFocus) -> Result<()> {
    rec.validate()?;
    let json = serde_json::to_string(rec).context("encoding client focus")?;
    store.set_host_state(&key(&rec.client), &json)
}

/// Clears `client`'s focus on this host and returns the cleared record.
pub fn clear(store: &Store, host: &str, client: &str) -> Result<ClientFocus> {
    validate_client(client)?;
    let rec = ClientFocus::cleared(host, client, agent_bus::time_now());
    set(store, &rec)?;
    Ok(rec)
}

/// Clears every client record on this host (`host`) whose target is `agent` here: what
/// cleaning up that agent does. Returns the cleared records, to publish.
pub fn clear_agent(store: &Store, host: &str, agent: &str) -> Result<Vec<ClientFocus>> {
    let mut cleared = Vec::new();
    for rec in list(store)? {
        let here = rec.target_host.is_empty() || rec.target_host == host;
        if !rec.cleared && here && rec.agent.as_deref() == Some(agent) {
            cleared.push(clear(store, host, &rec.client)?);
        }
    }
    Ok(cleared)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::open(dir.path().join("rmuxai.db")).unwrap();
        (dir, s)
    }

    fn rec(client: &str, agent: &str, target: &str) -> ClientFocus {
        ClientFocus {
            host: "hub".into(),
            target_host: target.into(),
            client: client.into(),
            ns: "agents".into(),
            terminal: format!("agent-{agent}"),
            session: format!("agent-{agent}"),
            agent: Some(agent.into()),
            for_bot: None,
            at: agent_bus::time_now(),
            cleared: false,
        }
    }

    #[test]
    fn test_set_get_clear_and_list() {
        let (_d, s) = store();
        let never = get(&s, "hub", "wall").unwrap();
        assert!(never.cleared && never.at.is_zero());
        set(&s, &rec("wall", "helper", "hub")).unwrap();
        set(&s, &rec("deck", "lead", "laptop")).unwrap();
        assert_eq!(
            get(&s, "hub", "wall").unwrap().agent.as_deref(),
            Some("helper")
        );
        let all = list(&s).unwrap();
        assert_eq!(
            all.iter().map(|r| r.client.as_str()).collect::<Vec<_>>(),
            ["deck", "wall"]
        );
        let c = clear(&s, "hub", "wall").unwrap();
        assert!(c.cleared && !c.at.is_zero() && c.agent.is_none());
        assert_eq!(get(&s, "hub", "wall").unwrap(), c);
    }

    #[test]
    fn test_clear_agent_clears_only_records_targeting_it_here() {
        let (_d, s) = store();
        set(&s, &rec("wall", "helper", "hub")).unwrap();
        set(&s, &rec("deck", "helper", "laptop")).unwrap();
        set(&s, &rec("side", "other", "hub")).unwrap();
        let cleared = clear_agent(&s, "hub", "helper").unwrap();
        assert_eq!(cleared.len(), 1);
        assert_eq!(cleared[0].client, "wall");
        assert!(get(&s, "hub", "wall").unwrap().cleared);
        assert!(!get(&s, "hub", "deck").unwrap().cleared);
        assert!(!get(&s, "hub", "side").unwrap().cleared);
    }
}
