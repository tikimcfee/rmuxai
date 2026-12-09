//! Display-client focus kept in this host's store (`docs/FLEET.md`, "Client focus"): one
//! record per client in `host_state["focus/<client>"]`, the last change, a clear included.
//! The record shape and its bus side are `agent_bus::client_focus`.

use agent_bus::{ClientFocus, Time, validate_client};
use agent_store::Store;
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};

const KEY_PREFIX: &str = "focus/";

/// Internal SQLite envelope for `host_state["focus/<client>"]`.
///
/// Flattens [`ClientFocus`] so wire publishing and existing readers decode the
/// exact [`ClientFocus`] fields unchanged, while carrying an optional
/// `control_owner` marker (`"<bus_instance>:<conn_id>"`) only for records
/// written through `control.sock`'s `focus_set`. Any write via [`set`],
/// [`clear`], or [`clear_agent`] writes a plain [`ClientFocus`] without
/// `control_owner`, clearing control ownership in SQLite immediately.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredClientFocus {
    #[serde(flatten)]
    record: ClientFocus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_owner: Option<String>,
}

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

/// Stores `rec` as its client's current record (after checking it), without any
/// `control.sock` ownership marker.
pub fn set(store: &Store, rec: &ClientFocus) -> Result<()> {
    rec.validate()?;
    let json = serde_json::to_string(rec).context("encoding client focus")?;
    store.set_host_state(&key(&rec.client), &json)
}

/// Stores `rec` marked as owned by a live `control.sock` connection (`owner` is
/// `"<bus_instance>:<conn_id>"`). Wire publishing still uses `rec` directly so
/// the internal `control_owner` marker never leaves SQLite.
pub fn set_control_owned(store: &Store, rec: &ClientFocus, owner: &str) -> Result<()> {
    rec.validate()?;
    let stored = StoredClientFocus {
        record: rec.clone(),
        control_owner: Some(owner.to_string()),
    };
    let json = serde_json::to_string(&stored).context("encoding control-owned client focus")?;
    store.set_host_state(&key(&rec.client), &json)
}

/// Clears `client`'s focus on this host and returns the cleared record.
pub fn clear(store: &Store, host: &str, client: &str) -> Result<ClientFocus> {
    validate_client(client)?;
    let rec = ClientFocus::cleared(host, client, agent_bus::time_now());
    set(store, &rec)?;
    Ok(rec)
}

/// Atomically clears `client`'s focus on this host only if its current stored
/// row is still active (not cleared) and owned by `owner`. Returns `Ok(Some(_))`
/// when cleared (to publish), or `Ok(None)` when another writer (CLI
/// `agent focus`, `agent cleanup`, or a reclaiming control connection) already
/// replaced or cleared the row.
pub fn clear_if_control_owner(
    store: &Store,
    host: &str,
    client: &str,
    owner: &str,
) -> Result<Option<ClientFocus>> {
    validate_client(client)?;
    let k = key(client);
    let Some(raw) = store.get_host_state(&k)? else {
        return Ok(None);
    };
    let Ok(stored) = serde_json::from_str::<StoredClientFocus>(raw.trim()) else {
        return Ok(None);
    };
    if stored.record.cleared || stored.control_owner.as_deref() != Some(owner) {
        return Ok(None);
    }
    let rec = ClientFocus::cleared(host, client, agent_bus::time_now());
    let json = serde_json::to_string(&rec).context("encoding cleared client focus")?;
    if store.compare_and_set_host_state(&k, &raw, &json)? {
        Ok(Some(rec))
    } else {
        Ok(None)
    }
}

/// Clears every active control-owned client focus record left behind by a prior
/// bus instance (i.e. `control_owner` is present and does not start with
/// `"{current_bus_instance}:"`), such as after a `SIGKILL` of `agent bus run`.
/// Non-control records written via the CLI (`control_owner: None`) are left
/// untouched. Returns the cleared records to publish.
pub fn clear_stale_control_owned(
    store: &Store,
    host: &str,
    current_bus_instance: &str,
) -> Result<Vec<ClientFocus>> {
    let keep_prefix = format!("{current_bus_instance}:");
    let mut cleared = Vec::new();
    for (k, raw) in store.host_states_with_prefix(KEY_PREFIX)? {
        let Ok(stored) = serde_json::from_str::<StoredClientFocus>(raw.trim()) else {
            continue;
        };
        if stored.record.cleared {
            continue;
        }
        let Some(owner) = stored.control_owner.as_deref() else {
            continue;
        };
        if owner.starts_with(&keep_prefix) {
            continue;
        }
        let client = stored.record.client.clone();
        if validate_client(&client).is_err() {
            continue;
        }
        let rec = ClientFocus::cleared(host, &client, agent_bus::time_now());
        let json = serde_json::to_string(&rec).context("encoding cleared stale client focus")?;
        if store.compare_and_set_host_state(&k, &raw, &json)? {
            cleared.push(rec);
        }
    }
    Ok(cleared)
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

    #[test]
    fn test_control_owner_marker_protects_cli_writes_and_clears_stale_on_start() {
        let (_d, s) = store();

        // Control-owned write decodes transparently as ClientFocus and clears for matching owner.
        set_control_owned(&s, &rec("wall", "helper", "hub"), "bus-a:1").unwrap();
        let got = get(&s, "hub", "wall").unwrap();
        assert!(!got.cleared && got.agent.as_deref() == Some("helper"));
        assert_eq!(list(&s).unwrap().len(), 1);

        // Wrong owner cannot clear.
        assert!(
            clear_if_control_owner(&s, "hub", "wall", "bus-a:2")
                .unwrap()
                .is_none()
        );
        assert!(!get(&s, "hub", "wall").unwrap().cleared);

        // Plain CLI `set` overwrites and drops control ownership so control EOF will not clear it.
        set(&s, &rec("wall", "cli-agent", "hub")).unwrap();
        assert!(
            clear_if_control_owner(&s, "hub", "wall", "bus-a:1")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            get(&s, "hub", "wall").unwrap().agent.as_deref(),
            Some("cli-agent")
        );

        // Matching control owner clears when still control-owned.
        set_control_owned(&s, &rec("deck", "helper", "hub"), "bus-a:3").unwrap();
        let cleared = clear_if_control_owner(&s, "hub", "deck", "bus-a:3")
            .unwrap()
            .expect("matching control owner should clear");
        assert!(cleared.cleared && cleared.client == "deck");
        assert!(get(&s, "hub", "deck").unwrap().cleared);

        // `clear_stale_control_owned` clears only active rows owned by a prior bus_instance,
        // leaving CLI rows and current-instance rows untouched.
        set_control_owned(&s, &rec("stale", "old", "hub"), "bus-dead:9").unwrap();
        set_control_owned(&s, &rec("live", "cur", "hub"), "bus-new:1").unwrap();
        let stale_cleared = clear_stale_control_owned(&s, "hub", "bus-new").unwrap();
        assert_eq!(stale_cleared.len(), 1);
        assert_eq!(stale_cleared[0].client, "stale");
        assert!(get(&s, "hub", "stale").unwrap().cleared);
        assert!(!get(&s, "hub", "live").unwrap().cleared);
        assert!(!get(&s, "hub", "wall").unwrap().cleared);
    }
}
