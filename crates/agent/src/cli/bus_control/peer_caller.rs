//! Fail-closed peer caller identity resolution for `control.sock`.
//!
//! Used by person-only control operations (`OP_SPAWN`) to distinguish a local
//! person from a managed agent, a person-started AI CLI session, or an
//! unverified/dead peer process.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;

use super::ControlShared;

/// Extracts the connected peer's PID from a local Unix domain socket using
/// `SO_PEERCRED` (Linux) or `LOCAL_PEERPID` (macOS). Returns `None` on other
/// platforms or when the kernel reports an invalid/zero PID (fail closed).
fn peer_pid_of(sock: &UnixStream) -> Option<i32> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `libc::ucred` is plain old data; `getsockopt` writes at most `len` bytes.
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                sock.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && cred.pid > 0).then_some(cred.pid)
    }
    #[cfg(target_os = "macos")]
    {
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
        // SAFETY: `getsockopt(SOL_LOCAL, LOCAL_PEERPID)` writes a single `pid_t`.
        let rc = unsafe {
            libc::getsockopt(
                sock.as_raw_fd(),
                libc::SOL_LOCAL,
                libc::LOCAL_PEERPID,
                (&raw mut pid).cast(),
                &raw mut len,
            )
        };
        (rc == 0 && pid > 0).then_some(pid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = sock;
        None
    }
}

/// Reads `AGENT_NAME`, `CLAUDECODE`, `AI_AGENT`, and `ANTIGRAVITY_AGENT` from
/// the peer process environment for a same-UID process.
///
/// - For an in-process peer (unit tests where client and `ControlServer` share
///   a PID), reads via [`super::super::root::getenv`] (`var_os` + lossy UTF-8)
///   so test `EnvGuard` mutations are respected (Linux `/proc/self/environ` is
///   an immutable `execve` snapshot) and non-UTF-8 or whitespace values are
///   never dropped as unset.
/// - For any other PID on Linux (`/proc/<pid>/environ`) and macOS
///   (`sysctl(KERN_PROCARGS2)`), reads via [`agent_base::util::proc_environ`];
///   an unreadable environment returns `Err` so the caller fails closed to
///   `Unknown` rather than falling open as a person. (On macOS, non-Apple
///   binaries such as `agent` and `g3d` expose their full environment; Apple
///   platform binaries withhold it.)
/// - Non-Linux/non-macOS platforms fail closed.
#[derive(Debug, Default)]
pub(super) struct PeerAgentEnv {
    pub(super) agent_name: Option<String>,
    pub(super) claudecode: Option<String>,
    pub(super) ai_agent: Option<String>,
    pub(super) antigravity_agent: Option<String>,
}

pub(super) fn read_peer_agent_env(pid: i32) -> Result<PeerAgentEnv, String> {
    let non_empty = |v: String| (!v.is_empty()).then_some(v);
    if pid == std::process::id() as i32 {
        return Ok(PeerAgentEnv {
            agent_name: non_empty(super::super::root::getenv("AGENT_NAME")),
            claudecode: non_empty(super::super::root::getenv("CLAUDECODE")),
            ai_agent: non_empty(super::super::root::getenv("AI_AGENT")),
            antigravity_agent: non_empty(super::super::root::getenv("ANTIGRAVITY_AGENT")),
        });
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let entries = agent_base::util::proc_environ(pid)?;
        let mut env = PeerAgentEnv::default();
        for (k, v) in entries {
            if v.is_empty() {
                continue;
            }
            match k.as_str() {
                "AGENT_NAME" => env.agent_name = Some(v),
                "CLAUDECODE" => env.claudecode = Some(v),
                "AI_AGENT" => env.ai_agent = Some(v),
                "ANTIGRAVITY_AGENT" => env.antigravity_agent = Some(v),
                _ => {}
            }
        }
        Ok(env)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = non_empty;
        Err(format!(
            "reading peer process {pid} environment is unsupported on this OS"
        ))
    }
}

/// Verified caller identity for person-only `control.sock` ops (`OP_SPAWN`).
/// Fails closed on `Unknown`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeerCaller {
    /// Verified local person (no agent ancestor and no agent environment markers).
    Person,
    /// Verified local agent name (from pane/cgroup/background walk or `AGENT_NAME`).
    Agent(String),
    /// Person-started AI CLI session (`CLAUDECODE` / `AI_AGENT` /
    /// `ANTIGRAVITY_AGENT` set with no recorded agent).
    AiSession(String),
    /// Fail-closed: caller identity could not be verified (walk or environ read failed).
    Unknown(String),
}

/// Lazy per-connection peer caller resolver for `control.sock`.
///
/// Captures only `peer_pid` at accept (one `getsockopt`, zero `/proc` or termd
/// lookups until a person-only op such as `OP_SPAWN` runs), resolving and
/// caching [`PeerCaller`] on first use.
pub(super) struct ConnPeerCaller {
    peer_pid: Option<i32>,
    resolved: std::sync::OnceLock<PeerCaller>,
}

impl ConnPeerCaller {
    pub(super) fn from_socket(sock: &UnixStream) -> Self {
        Self {
            peer_pid: peer_pid_of(sock),
            resolved: std::sync::OnceLock::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn fixed(caller: PeerCaller) -> Self {
        let resolved = std::sync::OnceLock::new();
        let _ = resolved.set(caller);
        Self {
            peer_pid: None,
            resolved,
        }
    }

    pub(super) fn resolve(&self, shared: &ControlShared) -> &PeerCaller {
        self.resolved
            .get_or_init(|| resolve_peer_caller_for_pid(self.peer_pid, shared))
    }
}

/// Extracts `[pid, ...ancestors]` from a `ProcTree` snapshot, failing closed
/// if `pid` itself is absent from the process tree (e.g. a peer that exited
/// after connecting on macOS, where there is no `/proc/<pid>/environ` read to
/// fail closed later).
#[cfg_attr(target_os = "linux", allow(dead_code))]
pub(super) fn peer_chain_from_tree(
    tree: &agent_base::util::ProcTree,
    pid: i32,
) -> Result<Vec<i32>, String> {
    if !tree.contains_key(&pid) {
        return Err(format!("peer pid {pid} not found in process tree"));
    }
    let mut chain = tree.ancestors(pid);
    if chain.first().copied() != Some(pid) {
        chain.insert(0, pid);
    }
    Ok(chain)
}

/// Resolves `[peer_pid, ...ancestors]` for a live peer process, failing closed
/// if the process tree cannot be read or (on macOS / non-Linux) if `pid` is
/// missing from the live process tree.
fn peer_ancestors_live(pid: i32) -> Result<Vec<i32>, String> {
    #[cfg(target_os = "linux")]
    {
        let mut chain = agent_base::util::proc_ancestors(pid)
            .map_err(|e| format!("proc_ancestors({pid}): {e:#}"))?;
        // `proc_ancestors(pid)` starts at `pid`'s parent; prepend `pid` itself
        // so `AgentService::caller_agent` inspects `pid`'s own cgroup leaf and
        // pane. (A dead Linux pid also fails closed in `read_peer_agent_env`.)
        if chain.first().copied() != Some(pid) {
            chain.insert(0, pid);
        }
        Ok(chain)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let tree = agent_base::util::read_proc_tree()
            .map_err(|e| format!("read_proc_tree({pid}): {e:#}"))?;
        peer_chain_from_tree(&tree, pid)
    }
}

/// Resolves caller identity for `peer_pid`:
/// `[peer_pid, ...proc_ancestors(peer_pid)]` -> `AgentService::caller_agent` ->
/// peer `AGENT_NAME`/`CLAUDECODE`/`AI_AGENT`/`ANTIGRAVITY_AGENT`.
///
/// Fails closed (`PeerCaller::Unknown`) if `peer_pid` is missing, the ancestor
/// walk fails, `peer_pid` is absent from the process tree (macOS dead peer),
/// the peer's environment is unreadable (`/proc/<pid>/environ` on Linux or
/// `KERN_PROCARGS2` on macOS), or the local service check fails. Person-started
/// AI sessions (`CLAUDECODE` / `AI_AGENT` / `ANTIGRAVITY_AGENT` without
/// `AGENT_NAME`) resolve to `PeerCaller::AiSession(<label>)`.
pub(super) fn resolve_peer_caller_for_pid(
    peer_pid: Option<i32>,
    shared: &ControlShared,
) -> PeerCaller {
    let Some(pid) = peer_pid else {
        return PeerCaller::Unknown("peer pid unavailable on control.sock".into());
    };
    let chain = match peer_ancestors_live(pid) {
        Ok(c) => c,
        Err(reason) => return PeerCaller::Unknown(reason),
    };
    let Some(share) = shared.ctx_share.as_ref() else {
        return PeerCaller::Unknown("control server has no local service context".into());
    };
    let qctx = share.quiet_ctx();
    let svc = match qctx.service() {
        Ok(s) => s,
        Err(e) => return PeerCaller::Unknown(format!("opening local service: {e:#}")),
    };
    match svc.caller_agent(&chain) {
        Ok((name, true)) if !name.trim().is_empty() => return PeerCaller::Agent(name),
        Ok(_) => {}
        Err(e) => return PeerCaller::Unknown(format!("caller_agent({pid}): {e:#}")),
    }

    let env = match read_peer_agent_env(pid) {
        Ok(env) => env,
        Err(reason) => return PeerCaller::Unknown(reason),
    };
    if let Some(name) = env.agent_name {
        return PeerCaller::Agent(name);
    }
    if let Some(label) = super::super::task_route::ai_session_label_from_env(
        env.ai_agent.as_deref(),
        env.claudecode.as_deref(),
        env.antigravity_agent.as_deref(),
    ) {
        return PeerCaller::AiSession(label);
    }
    PeerCaller::Person
}
