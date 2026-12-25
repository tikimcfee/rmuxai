//! Path-free [`TranscriptSession`] metadata construction, safe regular-file
//! opening (`O_NOFOLLOW | O_NONBLOCK`), and `session_dirs` containment checks.

use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use agent_base::gostd::os::errno_text;
use agent_base::gostd::{filepath, strconv};
use agent_bus::{StreamErrorCode, TranscriptParentSession, TranscriptSession};
#[cfg(test)]
use agent_discovery::Agent as DiscoveryAgent;
use agent_discovery::{self as discovery, Session};
use agent_transcript::{self as transcript, Parser};

use super::ownership::OwnStoreIndex;

/// Reads an agent's current store status (`status`, `end_reason`, `status_at`,
/// `model`, `is_ended`) without scanning session directories.
pub(crate) fn store_agent_status(
    svc: &agent_service::AgentService,
    agent: &str,
) -> (String, String, agent_bus::Time, String, bool) {
    match svc.status_info(agent) {
        Ok(st) => {
            let status_str = st.status.to_string();
            let is_ended = status_str == discovery::STATUS_ENDED;
            let status_at = if st.updated_at.is_zero() {
                agent_bus::Time::zero()
            } else {
                agent_bus::Time::from_timestamp_offset(
                    st.updated_at.timestamp(),
                    st.updated_at.offset(),
                )
            };
            (
                status_str,
                st.end_reason.as_str().to_string(),
                status_at,
                st.model,
                is_ended,
            )
        }
        Err(_) => (
            discovery::STATUS_ENDED.to_string(),
            "closed".to_string(),
            agent_bus::Time::zero(),
            String::new(),
            true,
        ),
    }
}

fn is_home_dir(cwd: &str) -> bool {
    let clean_cwd = filepath::clean(cwd);
    let Ok(home) = std::env::var("HOME") else {
        return false;
    };
    if home.is_empty() {
        return false;
    }
    let clean_home = filepath::clean(&home);
    if clean_cwd == clean_home {
        return true;
    }
    if let (Ok(c1), Ok(c2)) = (
        std::fs::canonicalize(&clean_cwd),
        std::fs::canonicalize(&clean_home),
    ) && c1 == c2
    {
        return true;
    }
    false
}

pub(super) fn safe_project_name(project: &str, cwd: &str) -> String {
    if !cwd.is_empty() && is_home_dir(cwd) {
        return String::new();
    }
    if !project.is_empty() && !project.contains('/') {
        return project.to_string();
    }
    if !cwd.is_empty() {
        let base = filepath::base(cwd);
        if base != "/" && base != "." && !base.contains('/') {
            return base;
        }
    }
    String::new()
}

/// Builds a path-free, scrubbed [`TranscriptSession`] shared by both
/// `OP_TRANSCRIPT` and `stream.sock` (`transcript/<agent>` and
/// `transcript-session/<id>`), merging optional resolved `discovery::Session`
/// metadata beneath `p.session()` so bounded mid-file tail reads preserve
/// `project`, `title`, `model`, `version`, `git_branch`, `parent_session`, and
/// `continued_in` without reading byte 0 or exposing any host filesystem path.
/// host filesystem path (`path`, `cwd`, `workgroup.store`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_transcript_session_with_indexed(
    p: &Parser,
    path: &str,
    reader_harness: &str,
    end: i64,
    mtime: agent_bus::Time,
    store_status: &str,
    store_end_reason: &str,
    store_status_at: agent_bus::Time,
    store_model: &str,
    indexed: Option<&Session>,
) -> TranscriptSession {
    let m = p.session();
    let pick = |parsed: String, fallback: Option<&str>| -> String {
        if !parsed.is_empty() {
            parsed
        } else {
            fallback.unwrap_or_default().to_string()
        }
    };
    let session_id = if let Some(s) = indexed
        && !s.session_id.is_empty()
    {
        s.session_id.clone()
    } else if !m.session_id.is_empty() {
        m.session_id
    } else {
        transcript::session_id_from_path(path)
    };
    let harness = if !m.harness.is_empty() {
        m.harness
    } else if let Some(s) = indexed
        && !s.harness.is_empty()
    {
        s.harness.clone()
    } else {
        reader_harness.to_string()
    };
    let mut project = safe_project_name(&m.project, &m.cwd);
    if project.is_empty()
        && m.cwd.is_empty()
        && let Some(s) = indexed
    {
        project = safe_project_name(&s.project, &s.cwd);
    }
    let model = if !m.model.is_empty() {
        m.model
    } else if !store_model.is_empty() {
        store_model.to_string()
    } else {
        indexed.map(|s| s.model.clone()).unwrap_or_default()
    };
    let title = pick(m.title, indexed.map(|s| s.title.as_str()));
    let agent_name = pick(m.agent_name, indexed.map(|s| s.agent_name.as_str()));
    let version = pick(m.version, indexed.map(|s| s.version.as_str()));
    let git_branch = pick(m.git_branch, indexed.map(|s| s.git_branch.as_str()));
    let continued_in = pick(m.continued_in, indexed.map(|s| s.continued_in.as_str()));
    let parent_session = match (
        m.parent_session,
        indexed.and_then(|s| s.parent_session.clone()),
    ) {
        (Some(mut mp), Some(ip)) => {
            if mp.session_id.is_empty() {
                mp.session_id = ip.session_id;
            }
            if mp.tool_id.is_empty() {
                mp.tool_id = ip.tool_id;
            }
            Some(TranscriptParentSession {
                session_id: mp.session_id,
                tool_id: mp.tool_id,
            })
        }
        (Some(p), None) | (None, Some(p)) => Some(TranscriptParentSession {
            session_id: p.session_id,
            tool_id: p.tool_id,
        }),
        (None, None) => None,
    };
    TranscriptSession {
        session_id,
        harness,
        size: end,
        mtime,
        project,
        title: super::super::logs::redact_line(&title),
        agent_name: super::super::logs::redact_line(&agent_name),
        model,
        version,
        git_branch,
        status: store_status.to_string(),
        end_reason: store_end_reason.to_string(),
        status_at: store_status_at,
        parent_session,
        continued_in,
    }
}

/// Typed failure from [`open_regular_transcript_checked`] so callers can
/// classify missing files, containment/type/race refusals, and OS I/O errors
/// directly from the first open without re-statting or message matching.
#[derive(Debug)]
pub(crate) enum OpenTranscriptError {
    NotFound(String),
    Refused(String),
    Io(String),
}

impl std::fmt::Display for OpenTranscriptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) | Self::Refused(m) | Self::Io(m) => f.write_str(m),
        }
    }
}

/// Opens a transcript file without following a trailing symlink or blocking on
/// a FIFO, requiring a regular file and verifying `(dev, ino)` on the opened fd
/// against the checked path (and canonical containment under `containment_roots`
/// when provided) to close check-then-open races (M1). Errors never include paths.
pub(crate) fn open_regular_transcript_checked(
    label: &str,
    path: &str,
    containment_roots: Option<&[PathBuf]>,
) -> Result<(std::fs::File, std::fs::Metadata), OpenTranscriptError> {
    let lstat = std::fs::symlink_metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
        }
        _ => OpenTranscriptError::Io(format!(
            "can't stat transcript for {label}: {}",
            errno_text(&e)
        )),
    })?;
    if !lstat.file_type().is_file() {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    let (expected_dev, expected_ino) = if let Some(roots) = containment_roots {
        let canon = std::fs::canonicalize(path).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ => OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )),
        })?;
        if !roots.iter().any(|r| canon.starts_with(r)) {
            return Err(OpenTranscriptError::Refused(format!(
                "{label}'s transcript is outside configured session directories"
            )));
        }
        let canon_md = std::fs::metadata(&canon).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ => OpenTranscriptError::Io(format!(
                "can't stat transcript for {label}: {}",
                errno_text(&e)
            )),
        })?;
        if !canon_md.is_file() {
            return Err(OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )));
        }
        (canon_md.dev(), canon_md.ino())
    } else {
        (lstat.dev(), lstat.ino())
    };
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                OpenTranscriptError::NotFound(format!("{label}'s transcript file is not available"))
            }
            _ if e.raw_os_error() == Some(libc::ELOOP) => OpenTranscriptError::Refused(format!(
                "{label}'s transcript is not a regular file"
            )),
            _ => OpenTranscriptError::Io(format!(
                "can't read transcript for {label}: {}",
                errno_text(&e)
            )),
        })?;
    let info = f.metadata().map_err(|e| {
        OpenTranscriptError::Io(format!(
            "can't stat transcript for {label}: {}",
            errno_text(&e)
        ))
    })?;
    if !info.is_file() {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    if info.dev() != expected_dev || info.ino() != expected_ino {
        return Err(OpenTranscriptError::Refused(format!(
            "{label}'s transcript changed during open"
        )));
    }
    Ok((f, info))
}

/// Generic `not_found` message returned to remote callers for any nonexistent,
/// unavailable, or ownership-mismatched session id so existence is never
/// revealed across mismatch boundaries (L1).
pub(crate) fn generic_session_not_found(session_id: &str, host: &str) -> String {
    format!(
        "no session named {} on host {host}",
        strconv::quote(session_id)
    )
}

/// Logs an internal/OS error detail locally and returns a fixed generic message
/// to remote callers (L2); local callers receive the path-free detail directly.
pub(crate) fn sanitize_remote_internal(
    is_remote: bool,
    context: &str,
    detail: impl std::fmt::Display,
) -> String {
    if is_remote {
        eprintln!("agent: transcript internal error ({context}): {detail}");
        "internal error serving transcript".to_string()
    } else {
        detail.to_string()
    }
}

/// Typed resolution error for session-id and agent transcript targets (maps
/// cleanly to `StreamDialError` codes on `stream.sock` and path-free RPC errors
/// on `OP_TRANSCRIPT`).
#[derive(Debug)]
pub(crate) enum SessionResolveError {
    BadRequest(String),
    NotFound(String),
    AgentNotFound(anyhow::Error),
    Refused(String),
    Internal(anyhow::Error),
}

impl SessionResolveError {
    pub(crate) fn into_anyhow_for(self, is_remote: bool, context: &str) -> anyhow::Error {
        match self {
            Self::BadRequest(m) | Self::NotFound(m) | Self::Refused(m) => anyhow::anyhow!("{m}"),
            Self::AgentNotFound(e) => e,
            Self::Internal(e) => {
                if is_remote {
                    eprintln!("agent: transcript internal error ({context}): {e:#}");
                    anyhow::anyhow!("internal error serving transcript")
                } else {
                    e
                }
            }
        }
    }

    pub(crate) fn into_stream_error_for(
        self,
        is_remote: bool,
        context: &str,
    ) -> agent_bus::StreamDialError {
        match self {
            Self::BadRequest(m) => agent_bus::StreamDialError::new(StreamErrorCode::BadRequest, m),
            Self::NotFound(m) => agent_bus::StreamDialError::new(StreamErrorCode::NotFound, m),
            Self::AgentNotFound(e) => {
                agent_bus::StreamDialError::new(StreamErrorCode::NotFound, format!("{e:#}"))
            }
            Self::Refused(m) => agent_bus::StreamDialError::new(StreamErrorCode::Refused, m),
            Self::Internal(e) => {
                let msg = sanitize_remote_internal(is_remote, context, format!("{e:#}"));
                agent_bus::StreamDialError::new(StreamErrorCode::Refused, msg)
            }
        }
    }
}

/// Resolved transcript target shared between `OP_TRANSCRIPT` and `stream.sock`.
#[derive(Clone)]
pub(crate) struct ResolvedRpcTarget {
    /// Host-internal transcript file path (never serialized or returned in errors).
    pub(crate) path: String,
    /// Harness / backend name (`"claude"`, `"agy"`, `"kimi"`, or store backend).
    pub(crate) backend: String,
    /// Normalized agent name in THIS host's store if owned by one, else `""`.
    pub(crate) store_owner: String,
    /// Agent name placed in `TranscriptResponse::agent` (owning workgroup agent
    /// name, or `""` for unregistered terminal sessions).
    pub(crate) response_agent: String,
    /// Human-readable, path-free label for errors (`"agent foo"` or `"session \"bar\""`).
    pub(crate) label: String,
    /// True iff `store_owner` is non-empty and this is that agent's current transcript.
    pub(crate) allow_provisional: bool,
    /// Resolved `discovery::Session` metadata when resolved via the session index.
    pub(crate) indexed_session: Option<Session>,
    /// True when the target is a live session whose transcript file is not on disk yet.
    pub(crate) unwritten: bool,
    /// Canonical `session_dirs` roots enforced on every open (including after
    /// Phase 1 wait when a missing file appears) to block symlink swaps (M1/M2).
    pub(crate) containment_roots: Option<Vec<PathBuf>>,
}

pub(super) fn canonical_session_roots(dirs: &[discovery::Dir]) -> Vec<PathBuf> {
    dirs.iter()
        .filter_map(|d| std::fs::canonicalize(&d.path).ok())
        .collect()
}

fn path_under_session_dirs(path: &str, dirs: &[discovery::Dir], roots: &[PathBuf]) -> bool {
    let p = Path::new(path);
    dirs.iter().any(|d| p.starts_with(Path::new(&d.path)))
        || roots.iter().any(|r| p.starts_with(r))
}

/// Checks that the nearest existing ancestor directory of a missing transcript
/// path resolves inside `roots` (M1: refuses missing files whose parent was
/// swapped for a symlink pointing outside `session_dirs`).
pub(crate) fn verify_missing_parent_containment(
    path: &str,
    roots: &[PathBuf],
    label: &str,
) -> Result<(), SessionResolveError> {
    let mut cur = Path::new(path).parent();
    while let Some(dir) = cur {
        match std::fs::symlink_metadata(dir) {
            Ok(_) => {
                let Ok(canon_dir) = std::fs::canonicalize(dir) else {
                    return Err(SessionResolveError::Refused(format!(
                        "{label}'s transcript is outside configured session directories"
                    )));
                };
                if !canon_dir.is_dir() || !roots.iter().any(|r| canon_dir.starts_with(r)) {
                    return Err(SessionResolveError::Refused(format!(
                        "{label}'s transcript is outside configured session directories"
                    )));
                }
                return Ok(());
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                cur = dir.parent();
            }
            Err(e) => {
                return Err(SessionResolveError::Refused(format!(
                    "can't stat transcript for {label}: {}",
                    errno_text(&e)
                )));
            }
        }
    }
    Err(SessionResolveError::Refused(format!(
        "{label}'s transcript is outside configured session directories"
    )))
}

/// Verifies transcript file type and canonical `session_dirs` containment (M1/M2).
/// Returns `(is_missing, containment_roots_to_enforce_on_open)`.
pub(super) fn verify_session_path_containment_with_index(
    path: &str,
    dirs: &[discovery::Dir],
    own_index: &OwnStoreIndex,
    label: &str,
) -> Result<(bool, Option<Vec<PathBuf>>), SessionResolveError> {
    let roots = canonical_session_roots(dirs);
    let in_own_store = own_index.contains_path(path);
    let enforce_roots = !in_own_store || path_under_session_dirs(path, dirs, &roots);

    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if enforce_roots {
                verify_missing_parent_containment(path, &roots, label)?;
            }
            return Ok((true, enforce_roots.then_some(roots)));
        }
        Err(e) => {
            return Err(SessionResolveError::Refused(format!(
                "can't stat transcript for {label}: {}",
                errno_text(&e)
            )));
        }
    };
    if !meta.file_type().is_file() {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    }
    if !enforce_roots {
        return Ok((false, None));
    }
    let Ok(canon_file) = std::fs::canonicalize(path) else {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is not a regular file"
        )));
    };
    if !roots.iter().any(|r| canon_file.starts_with(r)) {
        return Err(SessionResolveError::Refused(format!(
            "{label}'s transcript is outside configured session directories"
        )));
    }
    Ok((false, Some(roots)))
}

#[cfg(test)]
pub(super) fn verify_session_path_containment(
    path: &str,
    dirs: &[discovery::Dir],
    own_dir: &str,
    agents: &[DiscoveryAgent],
    label: &str,
) -> Result<(bool, Option<Vec<PathBuf>>), SessionResolveError> {
    let own_index = OwnStoreIndex::build(own_dir, agents);
    verify_session_path_containment_with_index(path, dirs, &own_index, label)
}
