//! The cross-host agent bus, on Zenoh.
//!
//! Each host runs `agent-busd` (crates/agent-busd), a Zenoh router that local
//! clients reach on a unix socket in the bus dir and that links to other hosts
//! over pinned TLS. Everything else lives here behind plain blocking functions:
//! the contract (key expressions and messages), identity and peer trust, the
//! router's config and access control (`zconfig`), the local client session,
//! the RPC client and server, status and focus events, `wait`, and the
//! `agent-busd` child's lifecycle.

#![recursion_limit = "256"]

pub mod client;
pub mod client_focus;
pub mod contract;
pub mod daemon;
pub mod dp;
pub mod events;
pub mod gotime;
pub mod identity;
pub mod practice_client;
pub mod rpc;
mod runtime;
pub mod stream;
pub mod tasks_client;
pub mod version;
pub mod zconfig;

#[cfg(feature = "test-seams")]
#[doc(hidden)]
pub use client::DroppedSignal;
pub use client::{
    AliveTimeoutError, AliveToken, AliveWatch, CallbackSubscription, Conn, DEFAULT_RESTART_TIMEOUT,
    DEFAULT_RPC_TIMEOUT, DELIVER_TIMEOUT, FLEET_TIMEOUT, LOCAL_CONNECT_TIMEOUT, LocalConnector,
    Msg, NoRespondersError, QueryableMatchWatch, RESTART_EXIT_WAIT_TIMEOUT,
    RESTART_PID_REAP_TIMEOUT, RPCClient, ReloadTrustError, RemoteError, RpcClient, SPAWN_TIMEOUT,
    STAGE_TIMEOUT, SubscribeKey, Subscription, TimeoutError, TrustedPeersError,
    clean_transcript_stream_frame, connect_local, connect_local_timeout, is_no_responders,
    is_refused, is_timeout, is_unanswered, restart_rpc_timeout,
};
pub use client_focus::{
    CLIENT_FOCUS_TIMEOUT, ClientFocus, ClientFocusSubscription, decode_client_focus,
    encode_client_focus_reply, publish_client_focus, request_client_focus, subscribe_client_focus,
    validate_bot, validate_client, validate_terminal,
};
pub use contract::*;
pub use daemon::{
    BUS_LOG_FILE, BUS_URL_FILE, BUSD_BINARY_NAME, BUSD_ERR_FILE, BUSD_LINKS_FILE, BUSD_READY_FILE,
    BUSD_READY_TIMEOUT, DISCLAIMED_ENV, Daemon, DaemonConfig, DaemonDpConfig, FileId,
    LOCAL_NETWORK_WARNING, LaunchOptions, RuntimeOwner, SingleWriteAppendFile,
    WAKE_TIMELINE_PREFIX, find_busd, find_busd_with, installed_busd, local_network_warning,
    ready_pid, remove_owned_runtime_files, start_daemon, start_daemon_pipeless, start_daemon_with,
    start_daemon_with_dp, stop_pid,
};
pub use events::{
    AllKinds, BusEvent, CONNECTED_DROPPED, CONNECTED_RECONNECTED, CONNECTED_START, CheckFn,
    DEFAULT_FLUSH_TIMEOUT, FocusSubscription, Observation, Publisher, WaitOptions, all_kinds_keys,
    check_message_line, decode_agent_change, decode_changed_event, decode_focus_event,
    decode_kinded_event, decode_message_line, decode_session_event, decode_status_event,
    kinded_event_host, publish_agent_change, publish_changed, publish_focus, publish_message_line,
    publish_session, publish_status, subscribe_all_kinds, subscribe_all_kinds_hosts,
    subscribe_all_kinds_hosts_with, subscribe_all_kinds_with, subscribe_focus,
    subscribe_message_lines, wait, wait_observation,
};
pub use gotime::{Time, now as time_now};
pub use identity::{
    ErrNoIdentity, Identity, PeerBundle, SameKeysError, canonical_host, canonical_host_with_extra,
    check_rename, identity_host, init_identity, is_no_identity, load_identity, load_peers,
    previous_hosts, reissue_identity, rename_identity, rename_peer, set_one_way, spki_sha256,
    trust_peer, untrust_peer,
};
pub use practice_client::practice_store_hosts;
pub use rpc::{
    FileStamp, FileWatch, Handler, LocalSlotGuard, MAX_IN_FLIGHT, MAX_LOCAL_IN_FLIGHT,
    MAX_READ_FILE_IN_FLIGHT, MAX_TRANSCRIPT_IN_FLIGHT, RpcServer, is_registered_rpc_op, serve_rpc,
};
pub use runtime::{CancelFn, Context, ContextError, DoneGuard, is_canceled, is_deadline_exceeded};
pub use stream::{
    CappedServiceResolver, FRAME_TAG_DATA, FRAME_TAG_FIN, FRAME_TAG_RST, FRAME_TAG_WIN, FrameError,
    LinkFeedEvent, LinkSubscription, LinkTracker, LinkTryRecv, OpenedStream, ResolvedService,
    STREAM_PRIORITY, ServiceResolver, SharedStreamCaps, SharedStreamSlotGuard, StreamDialError,
    StreamDialer, StreamErrorCode, StreamFrame, StreamTarget, StreamTargetConfig,
};
pub use tasks_client::{task_store_hosts, task_store_hosts_ctx};
pub use version::{
    BumpHook, FunnelEvent, FunnelFanout, FunnelGuard, FunnelListener, FunnelStatus,
    HostVersionFunnel, HostVersionState, ReadStoreSeq, RetryBarrierHook, StoreBackstop,
    StoreReaderState, StoreReaderStateHook, StoreSeqSnapshot, StoreWake, VersionBump,
    own_host_version_keys,
};
pub use zconfig::{
    BUS_SOCKET_FILE, check_bus_socket_path_len, check_socket_path_len, max_socket_path_len,
    sun_path_size,
};
