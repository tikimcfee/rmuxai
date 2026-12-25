//! Control-owned client focus registry for `<bus_dir>/control.sock`.
//!
//! Serializes `focus_set`, `focus_clear`, disconnect auto-clear, and startup
//! stale-row cleanup across connections so a closing connection can never
//! clobber a newer connection that reclaimed the same client name or an
//! out-of-band CLI focus update.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use agent_bus::{
    ClientFocus, Conn, publish_client_focus, validate_bot, validate_client, validate_host,
    validate_terminal,
};
use agent_service::AgentService;
use agent_store::Store;

use super::FOCUS_FLUSH_TIMEOUT;

/// Serializes client focus mutations and ownership tracking so a closing
/// connection can never clobber a newer connection that reclaimed the same
/// `client` name or an out-of-band CLI (`agent focus --client` / `cleanup`)
/// update, and stale control-owned records left by a crashed bus are cleared
/// on start.
///
/// `owners` intentionally spans the SQLite write, ownership map update, and
/// Zenoh `put` in `set`/`clear`/`clear_owned_on_disconnect` so the in-memory
/// owner map, SQLite store, and bus publish order stay strictly serialized per
/// client with no reclaim/clear interleaving window. Neither event hub
/// acquires `owners`, so holding it across local store/bus I/O cannot deadlock.
pub(super) struct FocusRegistry {
    owners: Mutex<HashMap<String, u64>>,
    bus_instance: String,
    own_host: String,
    bus_dir: PathBuf,
    default_termd_namespace: String,
    store: Arc<Store>,
    pub(super) service: Option<Arc<AgentService>>,
    nc: Conn,
}

pub(super) struct FocusSetParams {
    pub(super) client: String,
    pub(super) target_host: String,
    pub(super) ns: String,
    pub(super) terminal: String,
    pub(super) session: String,
    pub(super) agent: Option<String>,
    pub(super) for_bot: Option<String>,
}

impl FocusRegistry {
    pub(super) fn new(
        bus_instance: String,
        own_host: String,
        bus_dir: PathBuf,
        default_termd_namespace: String,
        store: Arc<Store>,
        service: Option<Arc<AgentService>>,
        nc: Conn,
    ) -> Self {
        Self {
            owners: Mutex::new(HashMap::new()),
            bus_instance,
            own_host,
            bus_dir,
            default_termd_namespace,
            store,
            service,
            nc,
        }
    }

    pub(super) fn set(
        &self,
        conn_id: u64,
        params: FocusSetParams,
        alive_hosts: &[String],
    ) -> anyhow::Result<ClientFocus> {
        validate_client(&params.client)?;
        let target_host = if params.target_host.is_empty() {
            self.own_host.clone()
        } else {
            validate_host(&params.target_host)?;
            agent_bus::canonical_host_with_extra(
                &self.bus_dir,
                &self.own_host,
                &params.target_host,
                alive_hosts.iter().map(String::as_str),
            )
        };
        let for_bot = match params.for_bot {
            Some(b) if !b.is_empty() => {
                validate_bot(&b)?;
                Some(b)
            }
            _ => None,
        };
        let agent = match params.agent {
            Some(a) if !a.is_empty() => {
                agent_bus::validate_agent(&a)?;
                Some(a)
            }
            _ => None,
        };
        let mut ns = params.ns;
        let mut terminal = params.terminal;
        let mut session = params.session;
        if !ns.is_empty() {
            validate_terminal(&ns, "namespace")?;
        }
        if !terminal.is_empty() {
            validate_terminal(&terminal, "terminal")?;
        }
        // Mirror `cli/focus_client.rs` defaults for local agent or raw terminal targets.
        if let Some(ref agent_name) = agent {
            if target_host.eq_ignore_ascii_case(&self.own_host)
                && let Ok(Some(a)) = self.store.get_agent(agent_name)
            {
                if ns.is_empty() {
                    ns = self
                        .service
                        .as_ref()
                        .map(|s| s.agent_namespace_for(&a).to_string())
                        .unwrap_or_else(|| self.default_termd_namespace.clone());
                }
                if terminal.is_empty() {
                    terminal = a.session_name.clone();
                }
                if session.is_empty() {
                    session = a.session_name;
                }
            }
        } else if ns.is_empty() {
            ns = self.default_termd_namespace.clone();
        }
        if session.is_empty() && !terminal.is_empty() {
            session = terminal.clone();
        } else if terminal.is_empty() && !session.is_empty() {
            terminal = session.clone();
        }

        let rec = ClientFocus {
            host: self.own_host.clone(),
            target_host,
            client: params.client,
            ns,
            terminal,
            session,
            agent,
            for_bot,
            at: agent_bus::time_now(),
            cleared: false,
        };
        rec.validate()?;

        let owner = self.owner_tag(conn_id);
        let pub_res = {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            agent_fleet::client_focus::set_control_owned(&self.store, &rec, &owner)?;
            owners.insert(rec.client.clone(), conn_id);
            publish_client_focus(&self.nc, &rec)
        };
        if pub_res.is_ok() {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
        Ok(rec)
    }

    fn owner_tag(&self, conn_id: u64) -> String {
        format!("{}:{conn_id}", self.bus_instance)
    }

    pub(super) fn clear(&self, client: &str) -> anyhow::Result<ClientFocus> {
        validate_client(client)?;
        let (rec, pub_res) = {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            let rec = agent_fleet::client_focus::clear(&self.store, &self.own_host, client)?;
            owners.remove(client);
            let pub_res = publish_client_focus(&self.nc, &rec);
            (rec, pub_res)
        };
        if pub_res.is_ok() {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
        Ok(rec)
    }

    pub(super) fn clear_owned_on_disconnect(&self, conn_id: u64, clients: &HashSet<String>) {
        if clients.is_empty() {
            return;
        }
        let owner = self.owner_tag(conn_id);
        let mut published = false;
        {
            let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
            for client in clients {
                if owners.get(client).copied() == Some(conn_id) {
                    owners.remove(client);
                    if let Ok(Some(rec)) = agent_fleet::client_focus::clear_if_control_owner(
                        &self.store,
                        &self.own_host,
                        client,
                        &owner,
                    ) && publish_client_focus(&self.nc, &rec).is_ok()
                    {
                        published = true;
                    }
                }
            }
        }
        if published {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
    }

    /// Clears stale control-owned focus rows left behind by a prior bus
    /// instance (e.g. after a `SIGKILL`), while leaving CLI-written focus
    /// records untouched.
    pub(super) fn clear_stale_on_start(&self) {
        let cleared = match agent_fleet::client_focus::clear_stale_control_owned(
            &self.store,
            &self.own_host,
            &self.bus_instance,
        ) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("agent bus: clearing stale control-owned focus on start failed: {e:#}");
                return;
            }
        };
        let mut published = false;
        for rec in cleared {
            if publish_client_focus(&self.nc, &rec).is_ok() {
                published = true;
            }
        }
        if published {
            let _ = self.nc.flush_timeout(FOCUS_FLUSH_TIMEOUT);
        }
    }
}
