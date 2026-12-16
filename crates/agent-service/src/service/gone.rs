//! An agent's terminal closed: record it ended (gone) as soon as termd says so, rather than
//! when the next reader resolves its status (`agent bus run` follows termd's terminal set
//! and calls [`AgentService::terminal_closed`] for each terminal that closes).

use std::collections::BTreeSet;

use anyhow::Result;

use agent_backend::END_GONE;

use super::agent_service::{AGENT_STATUS_ENDED, AgentService};
use super::status::{STATE_KEY_SPAWN_ID, StatusReport};

/// The event of the report [`AgentService::terminal_closed`] records.
pub const EVENT_TERMINAL_CLOSED: &str = "TerminalClosed";

impl AgentService {
    /// The terminal named `session` closed (or its namespace left). For the agent whose
    /// record names that session, when its status now resolves to ended (gone), records
    /// that through [`AgentService::report`], so the stored status and the published
    /// event agree, and returns the agent's name.
    ///
    /// It records nothing when no agent names the session; when a terminal of that id runs
    /// now (a respawn of the name, in a new terminal with the same id, or a termd that
    /// can't say); when its last report already says it ended (a SessionEnd's quit, say:
    /// the resolved status is that report, not gone); or when the status resolves to
    /// anything else. A cleanup that removed the record meanwhile is no error: nothing is
    /// recorded. (The report carries the agent's `_spawn_id` when it has one, which only
    /// agy agents do.)
    pub fn terminal_closed(&self, session: &str) -> Result<Option<String>> {
        self.terminal_closed_in(self.agent_namespace(), session)
    }

    /// Like [`Self::terminal_closed`], scoped to agents whose resolved
    /// namespace is `ns` (empty defaults to
    /// [`agent_base::config::DEFAULT_TERMD_NAMESPACE`]).
    pub fn terminal_closed_in(&self, ns: &str, session: &str) -> Result<Option<String>> {
        let target_ns = if ns.is_empty() {
            agent_base::config::DEFAULT_TERMD_NAMESPACE
        } else {
            ns
        };
        let Some(agent) = self
            .storage
            .list_agents()?
            .into_iter()
            .find(|a| a.session_name == session && self.agent_namespace_for(a) == target_ns)
        else {
            return Ok(None);
        };
        if !matches!(self.ops_for(&agent)?.session_exists(session), Ok(false)) {
            return Ok(None);
        }
        let spawn_id = self.state_value(&agent.name, STATE_KEY_SPAWN_ID);
        let (info, reported) = match self.resolve_status(&agent.name) {
            Ok(r) => r,
            Err(_) if self.cleaned_up(&agent.name) => return Ok(None),
            Err(e) => return Err(e),
        };
        let already_ended = reported
            .as_ref()
            .is_some_and(|r| r.status == AGENT_STATUS_ENDED);
        if info.status != AGENT_STATUS_ENDED || info.end_reason != END_GONE || already_ended {
            return Ok(None);
        }
        let res = self.report(
            &agent.name,
            StatusReport {
                status: AGENT_STATUS_ENDED,
                end_reason: END_GONE,
                event: EVENT_TERMINAL_CLOSED.into(),
                detail: format!(
                    "its terminal {session} closed; agent resume {} continues its session",
                    agent.name
                ),
                spawn_id,
                ..Default::default()
            },
        );
        match res {
            Ok(()) => Ok(Some(agent.name)),
            Err(_) if self.cleaned_up(&agent.name) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The agents whose terminal isn't in `terminals` (a namespace's set, followed from
    /// now) and whose last report doesn't say they ended: each goes through
    /// [`AgentService::terminal_closed`] (`agent bus run`'s first follow, after a reboot
    /// or a namespace that left while no bus ran). Returns those recorded gone, and the
    /// errors.
    pub fn reconcile_terminals(
        &self,
        terminals: &BTreeSet<String>,
    ) -> (Vec<String>, Vec<anyhow::Error>) {
        self.reconcile_terminals_in(self.agent_namespace(), terminals)
    }

    /// Like [`Self::reconcile_terminals`], scoped to agents whose resolved
    /// namespace is `ns` (empty defaults to
    /// [`agent_base::config::DEFAULT_TERMD_NAMESPACE`]).
    pub fn reconcile_terminals_in(
        &self,
        ns: &str,
        terminals: &BTreeSet<String>,
    ) -> (Vec<String>, Vec<anyhow::Error>) {
        let (mut gone, mut errs) = (Vec::new(), Vec::new());
        let agents = match self.storage.list_agents() {
            Ok(a) => a,
            Err(e) => return (gone, vec![e]),
        };
        let target_ns = if ns.is_empty() {
            agent_base::config::DEFAULT_TERMD_NAMESPACE
        } else {
            ns
        };
        for a in agents {
            if self.agent_namespace_for(&a) != target_ns {
                continue;
            }
            if terminals.contains(&a.session_name) {
                continue;
            }
            if self
                .reported_status(&a.name)
                .ok()
                .flatten()
                .is_some_and(|r| r.status == AGENT_STATUS_ENDED)
            {
                continue;
            }
            match self.terminal_closed_in(target_ns, &a.session_name) {
                Ok(Some(name)) => gone.push(name),
                Ok(None) => {}
                Err(e) => errs.push(e),
            }
        }
        (gone, errs)
    }

    /// Whether the agent's record is gone (cleanup ran meanwhile).
    fn cleaned_up(&self, name: &str) -> bool {
        matches!(self.storage.get_agent(name), Ok(None))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::sync::Arc;

    use anyhow::Result;

    use agent_base::config::Config;
    use agent_store::{Agent, Store, Time};
    use agent_termd::{Ops, Session};

    use super::*;

    struct EmptyDefaultTerm;

    impl Ops for EmptyDefaultTerm {
        fn create_session(&self, _: &str, _: &HashMap<String, String>) -> Result<()> {
            unreachable!()
        }
        fn create_session_in(&self, _: &str, _: &str, _: &HashMap<String, String>) -> Result<()> {
            unreachable!()
        }
        fn kill_session(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        fn respawn_pane(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        fn session_exists(&self, _: &str) -> Result<bool> {
            Ok(false)
        }
        fn list_sessions(&self) -> Result<Vec<Session>> {
            Ok(Vec::new())
        }
        fn send_keys(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
        fn paste_text(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
        fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
            unreachable!()
        }
        fn capture(&self, _: &str, _: i32) -> Result<String> {
            unreachable!()
        }
        fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
            unreachable!()
        }
        fn pane_pids(&self) -> Result<HashMap<i32, String>> {
            Ok(HashMap::new())
        }
        fn namespace(&self) -> &str {
            "agents"
        }
    }

    #[test]
    fn reconcile_and_terminal_closed_skip_non_default_namespace_agents() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join(".rmuxai");
        let cfg = Config {
            termd_namespace: "agents".into(),
            database_path: data.join("rmuxai.db").to_string_lossy().into_owned(),
            log_dir: data.join("logs").to_string_lossy().into_owned(),
            state_dir: data.join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "h1".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let svc = AgentService::new(
            cfg,
            Arc::clone(&store),
            Arc::new(EmptyDefaultTerm),
            Arc::new(agent_backend::new_registry()),
            "",
        );

        let now = Time::now();
        for (name, ns) in [
            ("default-a", "agents"),
            ("legacy-a", ""),
            ("custom-a", "alt-ns"),
        ] {
            store
                .create_agent(&Agent {
                    name: name.into(),
                    session_name: format!("agent-{name}"),
                    backend: "shell".into(),
                    namespace: ns.into(),
                    created_at: now,
                    ..Default::default()
                })
                .unwrap();
        }

        // A close notification on the default namespace must ignore custom-a.
        assert_eq!(svc.terminal_closed("agent-custom-a").unwrap(), None);
        assert!(svc.reported_status("custom-a").unwrap().is_none());

        // Reconciling an empty default namespace marks default-a and legacy-a
        // ended (gone), while leaving custom-a untouched.
        let (mut gone, errs) = svc.reconcile_terminals(&BTreeSet::new());
        assert!(errs.is_empty(), "unexpected reconcile errors: {errs:?}");
        gone.sort();
        assert_eq!(gone, vec!["default-a", "legacy-a"]);
        assert!(svc.reported_status("custom-a").unwrap().is_none());

        // Reserved namespaces are unconditionally refused by ops_for_ns.
        assert!(svc.ops_for_ns("default").is_err());
        assert!(svc.ops_for_ns("wall").is_err());
    }

    #[test]
    fn empty_stored_namespace_resolves_to_agents_even_under_caller_override() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join(".rmuxai");
        let cfg = Config {
            termd_namespace: "alt".into(),
            database_path: data.join("rmuxai.db").to_string_lossy().into_owned(),
            log_dir: data.join("logs").to_string_lossy().into_owned(),
            state_dir: data.join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "h1".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());

        struct AltTerm;
        impl Ops for AltTerm {
            fn create_session(&self, _: &str, _: &HashMap<String, String>) -> Result<()> {
                unreachable!()
            }
            fn create_session_in(
                &self,
                _: &str,
                _: &str,
                _: &HashMap<String, String>,
            ) -> Result<()> {
                unreachable!()
            }
            fn kill_session(&self, _: &str) -> Result<()> {
                unreachable!()
            }
            fn respawn_pane(&self, _: &str) -> Result<()> {
                unreachable!()
            }
            fn session_exists(&self, _: &str) -> Result<bool> {
                Ok(false)
            }
            fn list_sessions(&self) -> Result<Vec<Session>> {
                Ok(Vec::new())
            }
            fn send_keys(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn paste_text(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn send_special_key(&self, _: &str, _: &str) -> Result<()> {
                unreachable!()
            }
            fn capture(&self, _: &str, _: i32) -> Result<String> {
                unreachable!()
            }
            fn capture_styled(&self, _: &str, _: i32) -> Result<String> {
                unreachable!()
            }
            fn pane_pids(&self) -> Result<HashMap<i32, String>> {
                Ok(HashMap::new())
            }
            fn namespace(&self) -> &str {
                "alt"
            }
        }

        let svc = AgentService::new(
            cfg,
            Arc::clone(&store),
            Arc::new(AltTerm),
            Arc::new(agent_backend::new_registry()),
            "",
        );

        let legacy = Agent {
            name: "legacy".into(),
            session_name: "agent-legacy".into(),
            backend: "shell".into(),
            namespace: String::new(),
            created_at: Time::now(),
            ..Default::default()
        };
        store.create_agent(&legacy).unwrap();

        // Empty stored namespace ALWAYS resolves to "agents", never caller's "alt".
        assert_eq!(svc.agent_namespace(), "alt");
        assert_eq!(svc.agent_namespace_for(&legacy), "agents");
        assert!(svc.is_allowed_agent_namespace("agents"));
        assert!(svc.is_allowed_agent_namespace(""));
        assert!(svc.is_allowed_agent_namespace("alt"));
        assert!(!svc.is_allowed_agent_namespace("unrecorded"));
        assert!(!svc.is_allowed_agent_namespace("default"));
        assert!(!svc.is_allowed_agent_namespace("wall"));
        assert_eq!(
            svc.active_agent_namespaces(),
            vec!["alt".to_string(), "agents".to_string()]
        );
        // Reconciling "alt" must NOT mark the legacy "agents" row as gone.
        let (gone, errs) = svc.reconcile_terminals_in("alt", &BTreeSet::new());
        assert!(errs.is_empty());
        assert!(gone.is_empty());

        // Empty `ns` parameter in `terminal_closed_in` / `reconcile_terminals_in`
        // defaults to "agents" (not `self.agent_namespace()` "alt"): an agent
        // in "alt" must NOT be matched when ns == "".
        let alt_only = Agent {
            name: "alt-only".into(),
            session_name: "agent-alt-only".into(),
            backend: "shell".into(),
            namespace: "alt".into(),
            created_at: Time::now(),
            ..Default::default()
        };
        store.create_agent(&alt_only).unwrap();
        assert_eq!(svc.terminal_closed_in("", "agent-alt-only").unwrap(), None);
        // Pass "agent-legacy" as present so reconcile doesn't dial "agents",
        // while leaving "agent-alt-only" absent: empty ns resolves to "agents",
        // so "alt-only" is skipped rather than falsely marked gone.
        let present: BTreeSet<String> = ["agent-legacy".to_string()].into_iter().collect();
        let (gone_def, errs_def) = svc.reconcile_terminals_in("", &present);
        assert!(errs_def.is_empty());
        assert!(gone_def.is_empty());
        assert!(svc.reported_status("alt-only").unwrap().is_none());
    }

    #[test]
    fn allow_predicate_always_refuses_reserved_even_if_configured_as_primary() {
        {
            let reserved = "default";
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join(".rmuxai");
            let cfg = Config {
                termd_namespace: reserved.into(),
                database_path: data.join("rmuxai.db").to_string_lossy().into_owned(),
                log_dir: data.join("logs").to_string_lossy().into_owned(),
                state_dir: data.join("state").to_string_lossy().into_owned(),
                session_prefix: "agent-".into(),
                host: "h1".into(),
                ..Default::default()
            };
            cfg.ensure_dirs().unwrap();
            let store = Arc::new(Store::open(&cfg.database_path).unwrap());
            let svc = AgentService::new(
                cfg,
                Arc::clone(&store),
                Arc::new(EmptyDefaultTerm),
                Arc::new(agent_backend::new_registry()),
                "",
            );
            assert!(
                !svc.is_allowed_agent_namespace(reserved),
                "{reserved:?} must be refused even when configured as primary"
            );
            assert!(
                !svc.active_agent_namespaces().iter().any(|n| n == reserved),
                "{reserved:?} must not appear in active_agent_namespaces"
            );
        }
    }
}
