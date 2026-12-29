//! Implements rmuxai's terminal multiplexer backend over `g3d-termd`'s Unix
//! socket protocol (1.x), built on the `g3d` and `g3d-wire` crates.

pub mod chord;
pub mod client;
pub mod follow;
pub mod grid;
pub mod ops;
pub mod paths;
pub mod stage;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod typing;
pub mod wire;

#[cfg(test)]
mod termd_tests;

pub use chord::{
    KeyEvent, PRESERVED_CALLER_VARS, SCRUBBED_CALLER_PREFIXES, SCRUBBED_CALLER_VARS, caller_env,
    caller_env_os, is_scrubbed_caller_var, parse_special_key,
};
pub use client::{
    Client, DEFAULT_NAMESPACE, DaemonRoleStatus, DaemonStatus, G3D_CAPS_PROBE_TIMEOUT,
    G3dBinaryCaps, G3dCapsCache, G3dProbeOutcome, OWN_DIR_TEST_ENV, Options, StatusDoc,
    SubscriberStatus, TEST_SERVER_ENV, TerminalStatus, build_attach_plan, build_attach_plan_for_fd,
    env_dir_hint, new_client, probe_attach_stream, probe_g3d_attach_caps, probe_g3d_capabilities,
    probe_g3d_capabilities_with_timeout, probe_g3d_fd_live_exit, probe_g3d_fd_support,
    resolve_terminal_cwd, walk_dirs, walk_pane_pids, walk_pane_pids_in,
};
pub use follow::{
    FEATURE_TERMINALS_FOLLOW, FollowStart, FollowStopper, SessionActivityWatch, SetChange,
    TerminalsFollow, follow_terminals, follow_terminals_with, is_follow_restart,
    watch_session_activity, watch_session_activity_with,
};
pub use g3d::{
    CAP_FD, CAP_FD_LIVE_EXIT, CAP_IF_VACANT, CAP_RESTORE, ClientCapabilities, EXIT_RECONNECT,
    EXIT_RECONNECT_PRE_LIVE,
};
pub use grid::{clean_grid, grid_plain, grid_styled};
pub use ops::{
    AttachMode, AttachPlan, AttachProbe, Ops, PaneInfo, Session, SessionRespawnSpec, ops_as,
};
pub use paths::{
    attach_binary, check_test_server, classify_termd_exe_drift, daemon_binary, is_cargo_test_exe,
    is_test_binary, log_path, socket_dir, socket_path, validate_namespace, validate_terminal_id,
};
pub use stage::{TermdDaemonPids, running_termd_daemon_pids, running_termd_namespaces};
pub use typing::{Refusal, for_namespace, type_into};
pub use wire::{
    MAX_CLIENT_BYTES, NotRunningError, StartFailedError, UnsafeSocketError, WireError,
    check_socket_dir, daemon_env, dial_or_start_raw_socket, dial_raw_socket, is_not_running,
    is_start_failed, is_unsafe_socket, is_wire_code, read_owned_regular_file, sanitize_client,
    stop_socket, verify_peer_creds, verify_peer_creds_for_uid,
};
