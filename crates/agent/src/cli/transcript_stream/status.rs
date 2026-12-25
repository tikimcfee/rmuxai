//! Live target context, bus status/lifecycle/session wake subscriptions,
//! head/tail mutation detection, and session-switch / live-status resolution.

use std::ffi::OsStr;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use agent_base::gostd::filepath;
use agent_base::gostd::os::errno_text;
use agent_base::types::{END_FINISHED, END_PARENT};
use agent_bus::{
    AGENT_CHANGE_REMOVED, CallbackSubscription, Conn, SessionEvent, TRANSCRIPT_OFFSET_NONE,
    TranscriptParentSession, TranscriptSession, TranscriptStreamError, TranscriptStreamFrame,
    TranscriptStreamSessionChanged, decode_agent_change, decode_session_event, decode_status_event,
    subject_lifecycle, subject_session, subject_status,
};
use agent_discovery as discovery;
use agent_service::AgentService;
use agent_transcript::{self as transcript, Reader};
use jiff::Timestamp;

use super::super::bus_sock::{drain_fd, wake_fd};
use super::super::signals::nonblocking_pipe;
use super::super::transcript::{
    OpenTranscriptError, TRANSCRIPT_HEAD, TRANSCRIPT_HEAD_SAMPLE, TRANSCRIPT_TAIL, harness_reader,
    make_session_gen, open_regular_transcript_checked, read_at_full, same_path, store_agent_status,
};

/// Immutable target metadata resolved during startup and shared across Phase 1
/// and Phase 2 of a live transcript stream.
pub(super) struct TargetContext {
    pub(super) svc: Arc<AgentService>,
    pub(super) pinned_session: bool,
    pub(super) is_subagent: bool,
    pub(super) store_owner: String,
    pub(super) label: String,
    pub(super) indexed_session: Option<discovery::Session>,
    pub(super) containment_roots: Option<Vec<PathBuf>>,
    pub(super) target_session_id: String,
    pub(super) parent_session_id: String,
    pub(super) is_remote: bool,
}

/// Bus wake pipe and callback subscriptions armed before inspecting disk so no
/// `Stop` hook, transcript switch, `SessionEnd`, or agent-end transition races
/// setup.
///
/// Field drop order: `_subs` is declared FIRST so callbacks unsubscribe and
/// drop their `Arc<OwnedFd>` clones before `_wake_wr` drops (keeping the write
/// end alive for the tailer's lifetime even with zero bus subscriptions so
/// `poll(2)` does not spin on `POLLHUP`), and finally `wake_rd` closes.
pub(super) struct BusWakeState {
    _subs: Vec<CallbackSubscription>,
    _wake_wr: Arc<OwnedFd>,
    wake_rd: OwnedFd,
    pub(super) status_ended: Arc<AtomicBool>,
    pub(super) lifecycle_removed: Arc<AtomicBool>,
    pub(super) parent_session_ended: Arc<AtomicBool>,
    pub(super) latest_session_ev: Arc<Mutex<Option<SessionEvent>>>,
}

impl BusWakeState {
    pub(super) fn arm(
        bus: Option<&Conn>,
        own_host: &str,
        target: &TargetContext,
    ) -> io::Result<Self> {
        let (wake_rd, bus_wake_wr) = nonblocking_pipe()?;
        let bus_wake_wr = Arc::new(bus_wake_wr);
        let status_ended = Arc::new(AtomicBool::new(false));
        let lifecycle_removed = Arc::new(AtomicBool::new(false));
        let parent_session_ended = Arc::new(AtomicBool::new(false));
        let latest_session_ev: Arc<Mutex<Option<SessionEvent>>> = Arc::new(Mutex::new(None));
        let mut subs = Vec::new();
        if let Some(nc) = bus {
            if !target.store_owner.is_empty() {
                let wr = Arc::clone(&bus_wake_wr);
                let ended = Arc::clone(&status_ended);
                if let Ok(sub) = nc.subscribe_callback(
                    &subject_status(own_host, &target.store_owner),
                    move |m| {
                        if let Ok(ev) = decode_status_event(&m)
                            && ev.status == discovery::STATUS_ENDED
                        {
                            ended.store(true, Ordering::SeqCst);
                        }
                        wake_fd(wr.as_raw_fd());
                    },
                ) {
                    subs.push(sub);
                }
                let wr = Arc::clone(&bus_wake_wr);
                let removed = Arc::clone(&lifecycle_removed);
                if let Ok(sub) = nc.subscribe_callback(
                    &subject_lifecycle(own_host, &target.store_owner),
                    move |m| {
                        if let Ok(ev) = decode_agent_change(&m)
                            && ev.change == AGENT_CHANGE_REMOVED
                        {
                            removed.store(true, Ordering::SeqCst);
                        }
                        wake_fd(wr.as_raw_fd());
                    },
                ) {
                    subs.push(sub);
                }
            }
            let watch_session_bus = target.pinned_session
                && target
                    .indexed_session
                    .as_ref()
                    .is_none_or(|s| s.harness.is_empty() || s.harness == discovery::HARNESS_CLAUDE);
            if watch_session_bus
                && (!target.target_session_id.is_empty() || !target.parent_session_id.is_empty())
            {
                let wr = Arc::clone(&bus_wake_wr);
                let want_sid = target.target_session_id.clone();
                let want_pid = target.parent_session_id.clone();
                let latest_cl = Arc::clone(&latest_session_ev);
                let parent_end_cl = Arc::clone(&parent_session_ended);
                if let Ok(sub) = nc.subscribe_callback(&subject_session(own_host), move |m| {
                    let Ok(ev) = decode_session_event(&m) else {
                        return;
                    };
                    if !want_sid.is_empty() && ev.session_id == want_sid {
                        if let Ok(mut guard) = latest_cl.lock() {
                            *guard = Some(ev);
                        }
                        wake_fd(wr.as_raw_fd());
                    } else if !want_pid.is_empty()
                        && ev.session_id == want_pid
                        && (ev.status == discovery::STATUS_ENDED || ev.event == "SessionEnd")
                    {
                        parent_end_cl.store(true, Ordering::SeqCst);
                        wake_fd(wr.as_raw_fd());
                    }
                }) {
                    subs.push(sub);
                }
            }
        }
        Ok(Self {
            _subs: subs,
            _wake_wr: bus_wake_wr,
            wake_rd,
            status_ended,
            lifecycle_removed,
            parent_session_ended,
            latest_session_ev,
        })
    }

    pub(super) fn raw_fd(&self) -> RawFd {
        self.wake_rd.as_raw_fd()
    }

    pub(super) fn drain(&self) {
        drain_fd(self.wake_rd.as_raw_fd());
    }
}

pub(super) struct LiveStatus {
    pub(super) status: String,
    pub(super) end_reason: String,
    pub(super) status_at: agent_bus::Time,
    pub(super) model: String,
    pub(super) is_ended: bool,
}

/// Per-check file and session flags passed to [`TargetContext::resolve_live_status`].
pub(super) struct LiveStatusQuery<'a> {
    pub(super) allow_provisional: bool,
    pub(super) replaced: bool,
    pub(super) path: &'a str,
    pub(super) harness: &'a str,
    pub(super) aux_path: Option<&'a Path>,
    pub(super) mtime: agent_bus::Time,
}

pub(super) fn file_mtime(info: &std::fs::Metadata) -> agent_bus::Time {
    info.modified()
        .ok()
        .and_then(|t| Timestamp::try_from(t).ok())
        .map(agent_bus::Time::from_utc)
        .unwrap_or_else(agent_bus::Time::zero)
}

pub(super) fn resolve_reader<'a>(
    svc: &'a AgentService,
    boxed_out: &'a mut Option<Box<dyn Reader>>,
    backend: &str,
    f: &std::fs::File,
    end: i64,
    label: &str,
) -> anyhow::Result<&'a dyn Reader> {
    *boxed_out = svc.transcript_reader(backend);
    if let Some(r) = boxed_out.as_deref() {
        return Ok(r);
    }
    if let Some(r) = harness_reader(backend) {
        return Ok(r);
    }
    let mut head = vec![0u8; (end.max(0) as usize).min(TRANSCRIPT_HEAD)];
    let (n, err) = read_at_full(f, &mut head, 0);
    if let Some(e) = err {
        anyhow::bail!("can't read transcript for {label}: {}", errno_text(&e));
    }
    Ok(transcript::detect(&head[..n]))
}

/// Stable metadata comparison key for emitting updated `"session"` frames when
/// anything other than `size`, `mtime`, and `status_at` (or `session_token`)
/// changes.
pub(super) fn session_dedup_key(s: &TranscriptSession, token: &str) -> String {
    let mut copy = s.clone();
    copy.size = 0;
    copy.mtime = agent_bus::Time::zero();
    copy.status_at = agent_bus::Time::zero();
    format!(
        "{}|{token}",
        serde_json::to_string(&copy).unwrap_or_default()
    )
}

pub(super) fn head_tail_mutated(
    f: &std::fs::File,
    origin_at: i64,
    head_sample: &[u8],
    tail_sample: &[u8],
    tail_end_at: i64,
) -> bool {
    let origin = origin_at.max(0);
    if !head_sample.is_empty() {
        let mut got = vec![0u8; head_sample.len()];
        let (n, err) = read_at_full(f, &mut got, origin as u64);
        if err.is_some() || n != got.len() || got != head_sample {
            return true;
        }
    }
    if !tail_sample.is_empty() {
        if tail_end_at < origin.saturating_add(tail_sample.len() as i64) {
            return true;
        }
        let mut got = vec![0u8; tail_sample.len()];
        let off = (tail_end_at - tail_sample.len() as i64) as u64;
        let (n, err) = read_at_full(f, &mut got, off);
        if err.is_some() || n != got.len() || got != tail_sample {
            return true;
        }
    }
    false
}

pub(super) fn refresh_head_tail(
    f: &std::fs::File,
    origin_at: i64,
    up_to: i64,
    head_sample: &mut Vec<u8>,
    tail_sample: &mut Vec<u8>,
    tail_end_at: &mut i64,
) {
    let origin = origin_at.max(0);
    let up_to = up_to.max(origin);
    let avail = (up_to - origin) as usize;
    let want_head = avail.min(TRANSCRIPT_HEAD_SAMPLE);
    if head_sample.len() < want_head {
        let mut buf = vec![0u8; want_head];
        let (n, err) = read_at_full(f, &mut buf, origin as u64);
        if err.is_none() && n == want_head {
            *head_sample = buf;
        }
    }
    let want_tail = avail.min(TRANSCRIPT_TAIL);
    if want_tail > 0 {
        let mut buf = vec![0u8; want_tail];
        let (n, err) = read_at_full(f, &mut buf, (up_to - want_tail as i64) as u64);
        if err.is_none() && n == want_tail {
            *tail_sample = buf;
            *tail_end_at = up_to;
        }
    }
}

fn find_agy_subagent_json(path: &str, session_id: &str, parent_id: &str) -> Option<PathBuf> {
    let conv = transcript::agy_conversation_dir(path);
    if conv.is_empty() || parent_id.is_empty() {
        return None;
    }
    let brain = filepath::dir(&conv);
    let sub_dir = filepath::join(&[&brain, parent_id, ".system_generated", "subagents"]);
    let entries = std::fs::read_dir(&sub_dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(OsStr::to_str) != Some("json") {
            continue;
        }
        let p_str = p.to_string_lossy();
        if transcript::read_agy_subagent(&p_str)
            .is_some_and(|sub| sub.conversation_id == session_id)
        {
            return Some(p);
        }
    }
    None
}

impl TargetContext {
    pub(super) fn resolve_aux_path(&self, path: &str, harness: &str) -> Option<PathBuf> {
        if !self.pinned_session {
            Some(PathBuf::from(
                self.svc.config().transcripts_path(&self.store_owner),
            ))
        } else if self.is_subagent {
            if harness == discovery::HARNESS_CLAUDE {
                Some(PathBuf::from(format!(
                    "{}.meta.json",
                    path.strip_suffix(".jsonl").unwrap_or(path)
                )))
            } else if harness == discovery::HARNESS_AGY {
                find_agy_subagent_json(path, &self.target_session_id, &self.parent_session_id)
            } else {
                None
            }
        } else if !self.store_owner.is_empty() {
            Some(PathBuf::from(
                self.svc.config().transcripts_path(&self.store_owner),
            ))
        } else {
            None
        }
    }

    pub(super) fn quick_switch_frame(
        &self,
        path: &str,
        backend: &str,
        fallback_gen: Option<String>,
    ) -> TranscriptStreamFrame {
        let indexed = self.indexed_session.as_ref();
        let containment_roots = self.containment_roots.as_deref();
        let (status, end_reason, status_at, model) = if !self.store_owner.is_empty() {
            let (st, er, st_at, m, _) = store_agent_status(&self.svc, &self.store_owner);
            (st, er, st_at, m)
        } else if let Some(s) = indexed {
            let st_at = s
                .status_at
                .map(agent_bus::Time::from_utc)
                .unwrap_or_else(agent_bus::Time::zero);
            (
                s.status.clone(),
                s.end_reason.clone(),
                st_at,
                s.model.clone(),
            )
        } else {
            (
                discovery::STATUS_UNKNOWN.to_string(),
                String::new(),
                agent_bus::Time::zero(),
                String::new(),
            )
        };
        match open_regular_transcript_checked(&self.label, path, containment_roots) {
            Ok((f, info)) => {
                let end = info.len() as i64;
                let mtime = file_mtime(&info);
                let session_gen = make_session_gen(info.dev(), info.ino());
                let mut boxed = None;
                let harness = resolve_reader(&self.svc, &mut boxed, backend, &f, end, &self.label)
                    .map(|r| r.harness().to_string())
                    .unwrap_or_else(|_| backend.to_string());
                return TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
                    session: TranscriptSession {
                        session_id: indexed
                            .filter(|s| !s.session_id.is_empty())
                            .map(|s| s.session_id.clone())
                            .unwrap_or_else(|| transcript::session_id_from_path(path)),
                        harness,
                        size: end,
                        mtime,
                        model,
                        status,
                        end_reason,
                        status_at,
                        parent_session: indexed.and_then(|s| {
                            s.parent_session.clone().map(|ps| TranscriptParentSession {
                                session_id: ps.session_id,
                                tool_id: ps.tool_id,
                            })
                        }),
                        continued_in: indexed.map(|s| s.continued_in.clone()).unwrap_or_default(),
                        ..TranscriptSession::default()
                    },
                    session_token: session_gen,
                    from: TRANSCRIPT_OFFSET_NONE,
                    scrubbed: true,
                });
            }
            Err(OpenTranscriptError::Refused(msg)) => {
                return TranscriptStreamFrame::Error(TranscriptStreamError {
                    code: "refused".into(),
                    message: msg,
                });
            }
            Err(OpenTranscriptError::NotFound(_) | OpenTranscriptError::Io(_)) => {}
        }
        TranscriptStreamFrame::SessionChanged(TranscriptStreamSessionChanged {
            session: TranscriptSession {
                session_id: indexed
                    .filter(|s| !s.session_id.is_empty())
                    .map(|s| s.session_id.clone())
                    .unwrap_or_else(|| transcript::session_id_from_path(path)),
                harness: backend.to_string(),
                model,
                status,
                end_reason,
                status_at,
                ..TranscriptSession::default()
            },
            session_token: fallback_gen.unwrap_or_default(),
            from: TRANSCRIPT_OFFSET_NONE,
            scrubbed: true,
        })
    }

    pub(super) fn resolve_live_status(
        &self,
        query: LiveStatusQuery<'_>,
        bus_wake: &BusWakeState,
    ) -> LiveStatus {
        let LiveStatusQuery {
            allow_provisional,
            replaced,
            path,
            harness,
            aux_path,
            mtime,
        } = query;
        if !self.pinned_session {
            let (store_status, store_end_reason, store_status_at, store_model, store_ended) =
                store_agent_status(&self.svc, &self.store_owner);
            let is_ended = store_ended
                || bus_wake.status_ended.load(Ordering::SeqCst)
                || bus_wake.lifecycle_removed.load(Ordering::SeqCst);
            let eff_status = if is_ended {
                discovery::STATUS_ENDED.to_string()
            } else {
                store_status
            };
            let eff_end_reason = if bus_wake.lifecycle_removed.load(Ordering::SeqCst) {
                "removed".to_string()
            } else if is_ended && store_end_reason.is_empty() {
                "ended".to_string()
            } else {
                store_end_reason
            };
            return LiveStatus {
                status: eff_status,
                end_reason: eff_end_reason,
                status_at: store_status_at,
                model: store_model,
                is_ended,
            };
        }

        let (base_status, base_end_reason, base_status_at, base_model) = match &self.indexed_session
        {
            Some(s) => {
                let st_at = s
                    .status_at
                    .map(agent_bus::Time::from_utc)
                    .unwrap_or_else(agent_bus::Time::zero);
                (
                    if s.status.is_empty() {
                        discovery::STATUS_UNKNOWN.to_string()
                    } else {
                        s.status.clone()
                    },
                    s.end_reason.clone(),
                    st_at,
                    s.model.clone(),
                )
            }
            None => (
                discovery::STATUS_UNKNOWN.to_string(),
                String::new(),
                agent_bus::Time::zero(),
                String::new(),
            ),
        };

        if replaced {
            return LiveStatus {
                status: discovery::STATUS_ENDED.to_string(),
                end_reason: "replaced".to_string(),
                status_at: mtime,
                model: base_model,
                is_ended: true,
            };
        }

        let sess_ev = bus_wake
            .latest_session_ev
            .lock()
            .ok()
            .and_then(|g| g.clone());

        if self.is_subagent {
            if harness == discovery::HARNESS_CLAUDE
                && transcript::read_claude_subagent_meta(path)
                    .is_some_and(|m| m.finished == Some(true))
            {
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: END_FINISHED.as_str().to_string(),
                    status_at: mtime,
                    model: base_model,
                    is_ended: true,
                };
            }
            if harness == discovery::HARNESS_AGY
                && let Some(ap) = aux_path
                && let Some(sub) = transcript::read_agy_subagent(&ap.to_string_lossy())
                && !sub.state.is_empty()
                && sub.state != "SUBAGENT_STATE_ALIVE"
            {
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: END_FINISHED.as_str().to_string(),
                    status_at: mtime,
                    model: base_model,
                    is_ended: true,
                };
            }
            if let Some(ref ev) = sess_ev
                && (ev.status == discovery::STATUS_ENDED || ev.event == "SubagentStop")
            {
                let reason = if ev.event == "SubagentStop" {
                    END_FINISHED.as_str().to_string()
                } else {
                    "ended".to_string()
                };
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: reason,
                    status_at: ev.at,
                    model: base_model,
                    is_ended: true,
                };
            }
            if base_status == discovery::STATUS_ENDED {
                let reason = if base_end_reason.is_empty() {
                    "ended".to_string()
                } else {
                    base_end_reason
                };
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: reason,
                    status_at: base_status_at,
                    model: base_model,
                    is_ended: true,
                };
            }
            let owner_ended = !self.store_owner.is_empty()
                && (store_agent_status(&self.svc, &self.store_owner).4
                    || bus_wake.status_ended.load(Ordering::SeqCst)
                    || bus_wake.lifecycle_removed.load(Ordering::SeqCst));
            if bus_wake.parent_session_ended.load(Ordering::SeqCst) || owner_ended {
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: END_PARENT.as_str().to_string(),
                    status_at: mtime,
                    model: base_model,
                    is_ended: true,
                };
            }
            if let Some(ev) = sess_ev
                && !ev.status.is_empty()
            {
                return LiveStatus {
                    status: ev.status,
                    end_reason: String::new(),
                    status_at: ev.at,
                    model: base_model,
                    is_ended: false,
                };
            }
            return LiveStatus {
                status: base_status,
                end_reason: base_end_reason,
                status_at: base_status_at,
                model: base_model,
                is_ended: false,
            };
        }

        // Pinned top-level session owned by a registered agent on this host.
        if !self.store_owner.is_empty() {
            if allow_provisional {
                let (store_status, store_end_reason, store_status_at, store_model, store_ended) =
                    store_agent_status(&self.svc, &self.store_owner);
                let is_ended = store_ended
                    || bus_wake.status_ended.load(Ordering::SeqCst)
                    || bus_wake.lifecycle_removed.load(Ordering::SeqCst);
                let eff_status = if is_ended {
                    discovery::STATUS_ENDED.to_string()
                } else {
                    store_status
                };
                let eff_end_reason = if bus_wake.lifecycle_removed.load(Ordering::SeqCst) {
                    "removed".to_string()
                } else if is_ended && store_end_reason.is_empty() {
                    "ended".to_string()
                } else {
                    store_end_reason
                };
                let eff_model = if store_model.is_empty() {
                    base_model
                } else {
                    store_model
                };
                return LiveStatus {
                    status: eff_status,
                    end_reason: eff_end_reason,
                    status_at: store_status_at,
                    model: eff_model,
                    is_ended,
                };
            }
            // Historical (non-current) session of a registered agent.
            let reason = if !base_end_reason.is_empty() {
                base_end_reason
            } else {
                "replaced".to_string()
            };
            let is_ended = base_status == discovery::STATUS_ENDED
                || self
                    .svc
                    .transcripts(&self.store_owner)
                    .last()
                    .is_some_and(|r| !same_path(&r.path, path));
            let eff_status = if is_ended {
                discovery::STATUS_ENDED.to_string()
            } else {
                base_status
            };
            return LiveStatus {
                status: eff_status,
                end_reason: if is_ended { reason } else { String::new() },
                status_at: base_status_at,
                model: base_model,
                is_ended,
            };
        }

        // Unregistered terminal session: prefer live `SessionEvent` updates on the bus.
        if let Some(ev) = sess_ev {
            if ev.status == discovery::STATUS_ENDED || ev.event == "SessionEnd" {
                return LiveStatus {
                    status: discovery::STATUS_ENDED.to_string(),
                    end_reason: "ended".to_string(),
                    status_at: ev.at,
                    model: base_model,
                    is_ended: true,
                };
            }
            if !ev.status.is_empty() {
                return LiveStatus {
                    status: ev.status,
                    end_reason: String::new(),
                    status_at: ev.at,
                    model: base_model,
                    is_ended: false,
                };
            }
        }
        let is_ended = base_status == discovery::STATUS_ENDED;
        let eff_end_reason = if is_ended && base_end_reason.is_empty() {
            "ended".to_string()
        } else {
            base_end_reason
        };
        LiveStatus {
            status: base_status,
            end_reason: eff_end_reason,
            status_at: base_status_at,
            model: base_model,
            is_ended,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bus_wake_state_without_bus_keeps_writer_alive_and_does_not_pollhup() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = agent_base::config::Config {
            termd_namespace: "agents".into(),
            database_path: dir.path().join("rmuxai.db").to_string_lossy().into_owned(),
            log_dir: dir.path().join("logs").to_string_lossy().into_owned(),
            state_dir: dir.path().join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "hub".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().expect("ensure dirs");
        let store = Arc::new(agent_store::Store::open(&cfg.database_path).expect("open store"));
        let svc = Arc::new(AgentService::new(
            cfg,
            store,
            Arc::new(crate::cli::testenv::NoTerm) as Arc<dyn agent_termd::Ops>,
            Arc::new(agent_backend::new_registry()),
            "test-build",
        ));
        let target = TargetContext {
            svc,
            pinned_session: false,
            is_subagent: false,
            store_owner: "worker".to_string(),
            label: "worker".to_string(),
            indexed_session: None,
            containment_roots: None,
            target_session_id: String::new(),
            parent_session_id: String::new(),
            is_remote: false,
        };
        let wake = BusWakeState::arm(None, "hub", &target).expect("arm wake pipe");
        let mut pfd = libc::pollfd {
            fd: wake.raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to one valid `pollfd` holding a live pipe fd.
        let n = unsafe { libc::poll(&mut pfd, 1, 0) };
        assert_eq!(n, 0, "bus-less wake pipe must not be ready/POLLHUP");
        assert_eq!(
            pfd.revents, 0,
            "bus-less wake pipe must not report POLLHUP (got {:#x})",
            pfd.revents
        );
    }
}
