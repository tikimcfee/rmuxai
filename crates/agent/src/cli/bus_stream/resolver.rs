//! Target service resolver (`BusServiceResolver`) allowlisting `termd/<ns>`,
//! `transcript/<agent>`, and `transcript-session/<id>` with metadata-only
//! `command_log` auditing.

use std::sync::Arc;
use std::time::Duration;

use agent_bus::{Conn, ResolvedService, ServiceResolver, StreamDialError, StreamErrorCode};
use agent_store::{CommandRecord, Store, Time};

/// Target service resolver allowlisting strictly three local stream services:
/// - `termd/<ns>`: local `g3d-termd` Unix socket for `<ns>`;
/// - `transcript/<agent>`: event-driven serving-host-scrubbed live transcript
///   tailer resolved strictly through the local store (`svc.transcripts` /
///   `svc.agent`), with optional start-frame `session_id` ownership check;
/// - `transcript-session/<id>`: event-driven serving-host-scrubbed live
///   transcript tailer for an exact indexed `session_id` validated against the
///   serving host's session index (never paths or prefixes, with canonical
///   session-dir containment).
///
/// Security invariants:
/// - Static allowlist: only `termd/<ns>`, `transcript/<agent>`, and
///   `transcript-session/<id>` are served; any other service returns `not_found`.
/// - `termd/<ns>`: `<ns>` must pass `validate_termd_name` (1..=64 bytes of
///   `[A-Za-z0-9._-]`) and not be `.`, `..`, or start with `-`;
///   `--non-agent-namespaces` gates non-agent namespaces; delegates to
///   [`agent_termd::dial_or_start_raw_socket`] (`O_NOFOLLOW`, `0700` dir, peer
///   UID verification, auto-starting `g3d-termd` on demand when the allowed
///   namespace is not yet running).
/// - `transcript/<agent>` and `transcript-session/<id>`: validate agent name or
///   exact indexed `session_id` (never raw paths or prefixes); open transcript
///   files with `O_NOFOLLOW | O_NONBLOCK` + `is_file()`; scrub and bound every
///   event on the serving host using the exact `OP_TRANSCRIPT` shape before any
///   byte leaves; never leak host paths in errors.
/// - Audit: records stream open and close (verified caller, service, close
///   reason, duration) in `command_log` (best effort), never stream bytes.
#[cfg(test)]
type CloseNotifyHook = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct BusServiceResolver {
    own_host: String,
    serve_non_agent_namespaces: bool,
    serve_remote_transcript: bool,
    svc: Arc<agent_service::AgentService>,
    ctx_share: Option<super::super::root::CtxShare>,
    bus: Option<Conn>,
    build_id: String,
    on_history: Option<Arc<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    max_transcript_line_bytes: usize,
    #[cfg(test)]
    on_close_notify: Option<CloseNotifyHook>,
    #[cfg(test)]
    tailer_hooks: super::super::transcript_stream::TailerTestHooks,
}

impl BusServiceResolver {
    pub(crate) fn new(
        own_host: String,
        serve_non_agent_namespaces: bool,
        svc: Arc<agent_service::AgentService>,
    ) -> Self {
        let build_id = svc.build_id().to_string();
        Self {
            own_host,
            serve_non_agent_namespaces,
            serve_remote_transcript: false,
            svc,
            ctx_share: None,
            bus: None,
            build_id,
            on_history: None,
            #[cfg(test)]
            max_transcript_line_bytes: super::super::transcript::MAX_SERVE_LINE_BYTES,
            #[cfg(test)]
            on_close_notify: None,
            #[cfg(test)]
            tailer_hooks: super::super::transcript_stream::TailerTestHooks::default(),
        }
    }

    pub(crate) fn with_ctx_share(mut self, share: super::super::root::CtxShare) -> Self {
        self.ctx_share = Some(share);
        self
    }

    /// Controls whether remote callers (verified peer hosts other than
    /// `own_host`) may open `transcript/<agent>` streams (gated by `transcript`
    /// in `--remote-ops`). Local dials on `stream.sock` are always allowed.
    pub(crate) fn with_serve_remote_transcript(mut self, allow: bool) -> Self {
        self.serve_remote_transcript = allow;
        self
    }

    pub(crate) fn with_bus(mut self, bus: Conn) -> Self {
        self.bus = Some(bus);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_build_id(mut self, build_id: String) -> Self {
        self.build_id = build_id;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_max_transcript_line_bytes(mut self, max_bytes: usize) -> Self {
        self.max_transcript_line_bytes = max_bytes;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_on_close_notify(mut self, notify: CloseNotifyHook) -> Self {
        self.on_close_notify = Some(notify);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_tailer_hooks(
        mut self,
        hooks: super::super::transcript_stream::TailerTestHooks,
    ) -> Self {
        self.tailer_hooks = hooks;
        self
    }

    pub(crate) fn with_on_history(mut self, on_history: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_history = Some(on_history);
        self
    }

    fn log_command(
        store: &Store,
        host: &str,
        build_id: &str,
        on_history: Option<&(dyn Fn() + Send + Sync)>,
        args: Vec<String>,
        took: Duration,
    ) {
        let mut rec = CommandRecord {
            started_at: Time::now(),
            duration_ms: took.as_millis() as i64,
            host: host.to_owned(),
            args,
            build: build_id.to_owned(),
            ..Default::default()
        };
        if store.log_command(&mut rec).is_ok()
            && let Some(cb) = on_history
        {
            cb();
        }
    }

    fn audit_hooks(
        &self,
        caller: &str,
        service: &str,
    ) -> (String, agent_bus::stream::StreamCloseHook) {
        let from = if caller.is_empty() { "remote" } else { caller };
        let store = Arc::clone(self.svc.storage());
        let host = self.own_host.clone();
        let build_id = self.build_id.clone();
        let on_history = self.on_history.clone();
        let service_owned = service.to_owned();
        let from_owned = from.to_owned();
        let on_close: agent_bus::stream::StreamCloseHook =
            Box::new(move |why: &str, took: Duration| {
                Self::log_command(
                    &store,
                    &host,
                    &build_id,
                    on_history.as_deref(),
                    vec![
                        "stream".into(),
                        "close".into(),
                        service_owned.clone(),
                        "--from".into(),
                        from_owned.clone(),
                        "--why".into(),
                        why.to_owned(),
                    ],
                    took,
                );
            });
        (from.to_owned(), on_close)
    }

    fn record_open(&self, service: &str, from: &str) {
        Self::log_command(
            self.svc.storage(),
            &self.own_host,
            &self.build_id,
            self.on_history.as_deref(),
            vec![
                "stream".into(),
                "open".into(),
                service.to_owned(),
                "--from".into(),
                from.to_owned(),
            ],
            Duration::ZERO,
        );
    }

    fn connect_transcript(
        &self,
        caller: &str,
        service: &str,
        target_kind: super::super::transcript_stream::StreamTargetKind,
    ) -> Result<ResolvedService, StreamDialError> {
        let is_local = caller.eq_ignore_ascii_case(&self.own_host);
        if !is_local && !self.serve_remote_transcript {
            return Err(StreamDialError::new(
                StreamErrorCode::NotReady,
                format!(
                    "host {} does not serve remote transcript streams (add {} to --remote-ops)",
                    self.own_host,
                    agent_bus::OP_TRANSCRIPT
                ),
            ));
        }
        let (from, audit_close) = self.audit_hooks(caller, service);
        #[cfg(test)]
        let audit_close: agent_bus::stream::StreamCloseHook =
            if let Some(notify) = self.on_close_notify.clone() {
                Box::new(move |why: &str, took: Duration| {
                    audit_close(why, took);
                    notify(why);
                })
            } else {
                audit_close
            };
        #[cfg(test)]
        let line_cap = self.max_transcript_line_bytes;
        #[cfg(not(test))]
        let line_cap = super::super::transcript::MAX_SERVE_LINE_BYTES;
        let resolved = super::super::transcript_stream::open_transcript_stream_target(
            self.own_host.clone(),
            target_kind,
            !is_local,
            Arc::clone(&self.svc),
            self.ctx_share.clone(),
            self.bus.clone(),
            line_cap,
            Some(audit_close),
            #[cfg(test)]
            self.tailer_hooks.clone(),
        )?;
        self.record_open(service, &from);
        Ok(resolved)
    }

    fn connect_termd(
        &self,
        caller: &str,
        service: &str,
        ns: &str,
    ) -> Result<ResolvedService, StreamDialError> {
        if ns.is_empty() || ns == "." || ns == ".." || ns.starts_with('-') {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("invalid termd namespace {ns:?}"),
            ));
        }
        if let Err(e) = agent_base::config::validate_termd_name("termd namespace", ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("{e:#}"),
            ));
        }
        if !self.serve_non_agent_namespaces && !self.svc.is_allowed_agent_namespace(ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!(
                    "termd namespace {ns:?} is not served on {} (--non-agent-namespaces is off; run `agent bus restart --non-agent-namespaces on`)",
                    self.own_host
                ),
            ));
        }

        let stream = match agent_termd::dial_or_start_raw_socket(
            ns,
            &self.svc.config().termd_binary,
        ) {
            Ok(s) => s,
            Err(err) if agent_termd::is_not_running(&err) || agent_termd::is_start_failed(&err) => {
                eprintln!(
                    "agent bus: failed to start termd namespace {ns:?} for {caller}: {err:#}"
                );
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!(
                        "termd namespace {ns:?} is not running on {} (failed to start g3d-termd)",
                        self.own_host
                    ),
                ));
            }
            Err(err) => {
                // Keep detailed local filesystem error on this host's stderr;
                // never leak local socket paths to the remote caller.
                eprintln!("agent bus: refusing termd namespace {ns:?} from {caller}: {err:#}");
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!(
                        "termd namespace {ns:?} refused on {} (unsafe socket directory or peer credential mismatch)",
                        self.own_host
                    ),
                ));
            }
        };

        let (from, on_close) = self.audit_hooks(caller, service);
        self.record_open(service, &from);

        Ok(ResolvedService {
            stream,
            on_close: Some(on_close),
        })
    }
}

impl ServiceResolver for BusServiceResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        let tx_target = if let Some(agent) = service.strip_prefix("transcript/") {
            Some(super::super::transcript_stream::StreamTargetKind::Agent(
                agent.to_owned(),
            ))
        } else {
            service
                .strip_prefix(agent_bus::TRANSCRIPT_SESSION_SERVICE_PREFIX)
                .map(|sid| {
                    super::super::transcript_stream::StreamTargetKind::Session(sid.to_owned())
                })
        };
        if let Some(target_kind) = tx_target {
            return self.connect_transcript(caller, service, target_kind);
        }

        let Some(ns) = service.strip_prefix("termd/") else {
            return Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!(
                    "unknown stream service {service:?} (only termd/<ns>, transcript/<agent>, and transcript-session/<id> are served)"
                ),
            ));
        };
        self.connect_termd(caller, service, ns)
    }
}
