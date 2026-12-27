//! Single `quinn` configuration builder for Fleet Data Plane (`PLAN.md §2.3`,
//! Checklist #10).
//!
//! All transport, MTU discovery, ACK frequency, congestion control, flow
//! control, datagram buffer, and priority constants live here so Phase 1c A/B
//! benchmarks and tuning adjust a single site.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quinn::congestion::CubicConfig;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{AckFrequencyConfig, EndpointConfig, IdleTimeout, MtuDiscoveryConfig, TransportConfig};

use crate::contract::{
    MAX_STREAMS_PER_CALLER, MAX_STREAMS_PER_HOST, TRANSCRIPT_SESSION_SERVICE_PREFIX,
};
use crate::dp::tls::{PeerTrustTable, build_client_tls_config, build_server_tls_config};
use crate::identity::Identity;

/// Default UDP listen port for the hub Data Plane listener (`--dp-listen`).
pub const DEFAULT_DP_PORT: u16 = 7423;

/// Default bounded QUIC connect timeout (well below `stream.sock`'s 10 s cap
/// and `termd-client`'s 15 s handshake cap).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_millis(2_500);

/// Default bounded target-side resolve timeout over `<bus_dir>/dp.sock`
/// (matches Zenoh `StreamTarget`'s 10 s resolve budget so slow resolves cannot
/// hold inbound slots indefinitely).
pub const DEFAULT_RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default QUIC max idle timeout (silence-supervision clock #1).
pub const DEFAULT_MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(20);

/// Default active-stream keepalive interval (silence-supervision clock #3,
/// solely to keep NAT/conntrack UDP state alive while streams are open).
pub const DEFAULT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Initial and minimum safe UDP payload size for DPLPMTUD (safe across both
/// 1500-MTU LAN and 1280-MTU tailnet paths).
pub const DEFAULT_MIN_MTU: u16 = 1200;
pub const DEFAULT_INITIAL_MTU: u16 = 1200;
/// Upper bound for DPLPMTUD probing (1500 Ethernet MTU - 20 IPv4 - 8 UDP = 1472).
pub const DEFAULT_MTU_UPPER_BOUND: u16 = 1472;
/// Minimum change threshold before DPLPMTUD terminates search.
pub const DEFAULT_MTU_MINIMUM_CHANGE: u16 = 10;

/// Default loss detection packet reordering threshold (Phase 1c A/B knob).
pub const DEFAULT_PACKET_THRESHOLD: u32 = 6;
/// Default ACK frequency extension max ACK delay (Phase 1c A/B knob).
pub const DEFAULT_MAX_ACK_DELAY: Duration = Duration::from_millis(5);
/// Default ACK frequency extension reordering threshold (Phase 1c A/B knob).
pub const DEFAULT_REORDERING_THRESHOLD: u32 = 5;

/// Desktop / hub flow-control budgets (`PLAN.md §2.3`).
pub const DESKTOP_RECEIVE_WINDOW: u32 = 16 * 1024 * 1024;
pub const DESKTOP_STREAM_RECEIVE_WINDOW: u32 = 1024 * 1024;
pub const DESKTOP_DATAGRAM_RECEIVE_BUFFER: usize = 256 * 1024;
/// Bounded QUIC connection send window for desktop/hub nodes (replaces quinn's
/// 10 MiB default so `M5` stall telemetry sees real congestion backpressure
/// rather than hiding behind 10 MiB of buffered bytes).
pub const DESKTOP_SEND_WINDOW: u64 = 512 * 1024;

/// Tight-RAM edge device overrides (`edge_profile = true`).
pub const EDGE_RECEIVE_WINDOW: u32 = 4 * 1024 * 1024;
pub const EDGE_STREAM_RECEIVE_WINDOW: u32 = 512 * 1024;
pub const EDGE_DATAGRAM_RECEIVE_BUFFER: usize = 128 * 1024;
/// Bounded QUIC connection send window for edge devices.
pub const EDGE_SEND_WINDOW: u64 = 256 * 1024;

/// Target kernel UDP `SO_RCVBUF`/`SO_SNDBUF` size for desktop/hub Data Plane sockets (`4 MiB`).
///
/// Linux defaults to `212 KiB`, which overflows under high-bitrate video IDR bursts with QUIC
/// GSO (`UdpSndbufErrors`/`UdpRcvbufErrors`). Applied best-effort via `setsockopt` without
/// failing startup if the OS clamps smaller.
pub const DESKTOP_UDP_SOCKET_BUFFER: usize = 4 * 1024 * 1024;
/// Target kernel UDP `SO_RCVBUF`/`SO_SNDBUF` size for tight-RAM edge devices (`512 KiB`).
pub const EDGE_UDP_SOCKET_BUFFER: usize = 512 * 1024;

/// Compact QUIC datagram send buffer (`8 KiB`) — fits 5+ full-MTU (`1472 B`) datagrams while
/// preventing tiny `~70 B` real-time audio packets from accumulating hundreds of milliseconds
/// of stale queue inside QUIC during Wi-Fi stalls.
pub const DEFAULT_DATAGRAM_SEND_BUFFER: usize = 8 * 1024;

/// Internal stream priority constants (`J10`; higher values drain first).
pub const PRIO_CONTROL: i32 = 20;
pub const PRIO_INTERACTIVE: i32 = 10;
pub const PRIO_MEDIA_STATE: i32 = 5;
pub const PRIO_TRANSCRIPT: i32 = 5;
pub const PRIO_BACKGROUND: i32 = -10;

/// Hard data-channel caps (`PLAN.md §4.4B`, Phase 2a/3).
pub const MAX_CHANNELS_PER_HOST: usize = 64;
pub const MAX_CHANNELS_PER_CALLER: usize = 16;
pub const MAX_ADHOC_PER_CALLER: usize = 8;

/// Default safety rate cap (`32 Mbps`) for non-adhoc datagram channels (such as
/// `stage.*`) that do not specify `max_bandwidth_bps` explicitly (`I8`).
pub const DEFAULT_DATAGRAM_MAX_BPS: u64 = 32_000_000;

/// Default safety rate cap (`16 Mbps`) for `adhoc/*` datagram channels that do
/// not specify `max_bandwidth_bps` explicitly, preventing uncapped datagrams
/// from starving `+20` control / `+10` terminal streams (`I8`).
pub const DEFAULT_ADHOC_DATAGRAM_MAX_BPS: u64 = 16_000_000;

/// Hard upper ceiling (`250 Mbps`) clamped on caller-requested `max_bandwidth_bps`
/// so passing `u64::MAX` can never bypass the mandatory `I8` datagram cap.
pub const HARD_MAX_DATAGRAM_BPS: u64 = 250_000_000;

/// Maps a stream service name to its internal QUIC send priority.
pub fn priority_for_service(service: &str) -> i32 {
    if service.starts_with("termd/") {
        PRIO_INTERACTIVE
    } else if service.starts_with("transcript/")
        || service.starts_with(TRANSCRIPT_SESSION_SERVICE_PREFIX)
    {
        PRIO_TRANSCRIPT
    } else {
        PRIO_BACKGROUND
    }
}

/// Maps a data-channel capability to its internal QUIC bi-stream send priority:
/// - `paired_control` bi-stream: `PRIO_CONTROL` (`+20`).
/// - `stage.*`: `PRIO_MEDIA_STATE` (`+5`).
/// - `adhoc/*`, `index.sync/*`, and default: `PRIO_BACKGROUND` (`-10`).
pub fn priority_for_capability(capability: &str, paired_control: bool) -> i32 {
    if paired_control {
        PRIO_CONTROL
    } else if capability.starts_with("stage.") {
        PRIO_MEDIA_STATE
    } else {
        PRIO_BACKGROUND
    }
}

/// Maps a data-channel capability to its `latest_wins` uni-stream send priority
/// (`+5` for `stage.*` and default media/state streams; `-10` for `adhoc/*` / `index.sync/*`).
pub fn priority_for_uni_stream(capability: &str) -> i32 {
    if capability.starts_with("adhoc/") || capability.starts_with("index.sync/") {
        PRIO_BACKGROUND
    } else {
        PRIO_MEDIA_STATE
    }
}

/// Shared configuration for a Data Plane QUIC endpoint (`DpEndpoint`).
#[derive(Debug, Clone)]
pub struct DpConfig {
    /// UDP socket address to listen on (`Some(addr)` on hub, `None` on
    /// outbound-only leaves).
    pub listen_addr: Option<SocketAddr>,
    /// Default Data Plane UDP port when deriving a peer address from a bundle URL.
    pub default_port: u16,
    /// Marks this node as the hub. Hub nodes accept incoming connections and
    /// NEVER rebind their listening UDP socket on network-change events (`M7`).
    pub is_hub: bool,
    /// Uses tight-RAM flow-control and datagram receive budgets for mobile/edge nodes.
    pub edge_profile: bool,
    /// Bounded timeout for QUIC handshake / hub-to-leaf nudge connection wait.
    pub connect_timeout: Duration,
    /// Bounded timeout for target-side service resolution over `dp.sock`.
    pub resolve_timeout: Duration,
    /// Optional explicit QUIC `TransportConfig::send_window` override (defaults
    /// to [`DESKTOP_SEND_WINDOW`] or [`EDGE_SEND_WINDOW`]).
    pub send_window: Option<u64>,
    /// QUIC connection max idle timeout (silence supervision).
    pub max_idle_timeout: Duration,
    /// Active-stream keepalive interval for NAT/conntrack survival.
    pub keep_alive_interval: Option<Duration>,
    /// Minimum UDP payload size for DPLPMTUD (`>= 1200`).
    pub min_mtu: u16,
    /// Initial UDP payload size before DPLPMTUD ramps up (`>= 1200`).
    pub initial_mtu: u16,
    /// DPLPMTUD upper bound (`1472` covers 1500-MTU LAN and gracefully probes 1280 tailnet).
    pub mtu_upper_bound: u16,
    /// DPLPMTUD minimum search step size.
    pub mtu_minimum_change: u16,
    /// Reordering threshold in packet numbers before loss declaration (Phase 1c A/B knob).
    pub packet_threshold: u32,
    /// ACK frequency max ACK delay (Phase 1c A/B knob).
    pub max_ack_delay: Option<Duration>,
    /// ACK frequency reordering threshold (Phase 1c A/B knob).
    pub reordering_threshold: u32,
    /// Optional override for UDP GSO (`enable_segmentation_offload`) for Phase 1c
    /// A/B benchmarks on Linux TUN interfaces vs direct LAN NICs.
    pub enable_gso: Option<bool>,
    /// Round-robin scheduling across equal-priority send streams.
    pub send_fairness: bool,
    /// Concurrent bidirectional stream limit advertised to peer.
    pub max_concurrent_bidi_streams: u32,
    /// Concurrent unidirectional stream limit advertised to peer.
    pub max_concurrent_uni_streams: u32,
    /// Target-side hard cap on total concurrent incoming streams.
    pub max_streams_per_host: usize,
    /// Target-side hard cap on concurrent incoming streams per verified caller.
    pub max_streams_per_caller: usize,
    /// Target-side hard cap on total concurrent `data.sock` channels.
    pub max_channels_per_host: usize,
    /// Target-side hard cap on concurrent `data.sock` channels per verified caller.
    pub max_channels_per_caller: usize,
    /// Target-side hard cap on concurrent `adhoc/*` channels per verified caller.
    pub max_adhoc_per_caller: usize,
}

impl Default for DpConfig {
    fn default() -> Self {
        Self {
            listen_addr: None,
            default_port: DEFAULT_DP_PORT,
            is_hub: false,
            edge_profile: false,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            resolve_timeout: DEFAULT_RESOLVE_TIMEOUT,
            send_window: None,
            max_idle_timeout: DEFAULT_MAX_IDLE_TIMEOUT,
            keep_alive_interval: Some(DEFAULT_KEEP_ALIVE_INTERVAL),
            min_mtu: DEFAULT_MIN_MTU,
            initial_mtu: DEFAULT_INITIAL_MTU,
            mtu_upper_bound: DEFAULT_MTU_UPPER_BOUND,
            mtu_minimum_change: DEFAULT_MTU_MINIMUM_CHANGE,
            packet_threshold: DEFAULT_PACKET_THRESHOLD,
            max_ack_delay: Some(DEFAULT_MAX_ACK_DELAY),
            reordering_threshold: DEFAULT_REORDERING_THRESHOLD,
            enable_gso: None,
            send_fairness: true,
            max_concurrent_bidi_streams: 128,
            max_concurrent_uni_streams: 64,
            max_streams_per_host: MAX_STREAMS_PER_HOST,
            max_streams_per_caller: MAX_STREAMS_PER_CALLER,
            max_channels_per_host: MAX_CHANNELS_PER_HOST,
            max_channels_per_caller: MAX_CHANNELS_PER_CALLER,
            max_adhoc_per_caller: MAX_ADHOC_PER_CALLER,
        }
    }
}

impl DpConfig {
    /// Creates an outbound-only leaf configuration.
    pub fn leaf() -> Self {
        Self::default()
    }

    /// Creates a hub listener configuration bound to `listen_addr`.
    pub fn hub(listen_addr: SocketAddr) -> Self {
        Self {
            listen_addr: Some(listen_addr),
            is_hub: true,
            ..Self::default()
        }
    }

    /// Target kernel UDP `SO_RCVBUF`/`SO_SNDBUF` size for this endpoint profile.
    #[must_use]
    pub const fn udp_socket_buffer_bytes(&self) -> usize {
        if self.edge_profile {
            EDGE_UDP_SOCKET_BUFFER
        } else {
            DESKTOP_UDP_SOCKET_BUFFER
        }
    }

    /// Builds the shared `quinn::TransportConfig` from this [`DpConfig`].
    pub fn build_transport_config(&self) -> anyhow::Result<TransportConfig> {
        let mut tc = TransportConfig::default();

        let idle = IdleTimeout::try_from(self.max_idle_timeout)
            .map_err(|e| anyhow::anyhow!("invalid DP max_idle_timeout: {e}"))?;
        tc.max_idle_timeout(Some(idle));
        tc.keep_alive_interval(self.keep_alive_interval);

        tc.min_mtu(self.min_mtu);
        tc.initial_mtu(self.initial_mtu);
        let mut mtud = MtuDiscoveryConfig::default();
        mtud.upper_bound(self.mtu_upper_bound)
            .minimum_change(self.mtu_minimum_change);
        tc.mtu_discovery_config(Some(mtud));

        // Explicit Cubic congestion controller (never experimental BBR by default).
        tc.congestion_controller_factory(Arc::new(CubicConfig::default()));

        let mut ack_cfg = AckFrequencyConfig::default();
        ack_cfg
            .max_ack_delay(self.max_ack_delay)
            .reordering_threshold(quinn::VarInt::from_u32(self.reordering_threshold));
        tc.ack_frequency_config(Some(ack_cfg));
        tc.packet_threshold(self.packet_threshold);

        if let Some(gso) = self.enable_gso {
            tc.enable_segmentation_offload(gso);
        }

        tc.send_fairness(self.send_fairness);

        let (recv_win, stream_recv_win, dgram_recv_buf, default_send_win) = if self.edge_profile {
            (
                EDGE_RECEIVE_WINDOW,
                EDGE_STREAM_RECEIVE_WINDOW,
                EDGE_DATAGRAM_RECEIVE_BUFFER,
                EDGE_SEND_WINDOW,
            )
        } else {
            (
                DESKTOP_RECEIVE_WINDOW,
                DESKTOP_STREAM_RECEIVE_WINDOW,
                DESKTOP_DATAGRAM_RECEIVE_BUFFER,
                DESKTOP_SEND_WINDOW,
            )
        };
        tc.receive_window(quinn::VarInt::from_u32(recv_win));
        tc.stream_receive_window(quinn::VarInt::from_u32(stream_recv_win));
        tc.send_window(self.send_window.unwrap_or(default_send_win));
        tc.datagram_send_buffer_size(DEFAULT_DATAGRAM_SEND_BUFFER);
        tc.datagram_receive_buffer_size(Some(dgram_recv_buf));

        tc.max_concurrent_bidi_streams(quinn::VarInt::from_u32(self.max_concurrent_bidi_streams));
        tc.max_concurrent_uni_streams(quinn::VarInt::from_u32(self.max_concurrent_uni_streams));

        Ok(tc)
    }

    /// Builds the `quinn::EndpointConfig` (default 8-byte connection IDs).
    pub fn build_endpoint_config(&self) -> EndpointConfig {
        EndpointConfig::default()
    }

    /// Builds a complete `quinn::ClientConfig` with pinned mTLS + transport config.
    pub fn build_client_config(
        &self,
        id: &Identity,
        trust: PeerTrustTable,
    ) -> anyhow::Result<quinn::ClientConfig> {
        let rustls_cfg = build_client_tls_config(id, trust)?;
        let quic_crypto = QuicClientConfig::try_from(rustls_cfg)
            .map_err(|e| anyhow::anyhow!("building QUIC client crypto config: {e}"))?;
        let mut client_cfg = quinn::ClientConfig::new(Arc::new(quic_crypto));
        client_cfg.transport_config(Arc::new(self.build_transport_config()?));
        Ok(client_cfg)
    }

    /// Builds a complete `quinn::ServerConfig` with pinned mTLS + transport config.
    pub fn build_server_config(
        &self,
        id: &Identity,
        trust: PeerTrustTable,
    ) -> anyhow::Result<quinn::ServerConfig> {
        let rustls_cfg = build_server_tls_config(id, trust)?;
        let quic_crypto = QuicServerConfig::try_from(rustls_cfg)
            .map_err(|e| anyhow::anyhow!("building QUIC server crypto config: {e}"))?;
        let mut server_cfg = quinn::ServerConfig::with_crypto(Arc::new(quic_crypto));
        server_cfg.transport_config(Arc::new(self.build_transport_config()?));
        Ok(server_cfg)
    }
}

/// Derives a peer's Data Plane `host:port` dial string from its control-plane
/// bundle URL (`tls://host:port` or `tls://[ipv6]:port`) using `dp_port`.
pub fn peer_dp_addr(bundle_url: &str, dp_port: u16) -> anyhow::Result<String> {
    let rest = bundle_url
        .strip_prefix("tls://")
        .ok_or_else(|| anyhow::anyhow!("bundle url {bundle_url:?} must use tls://"))?;
    if rest.is_empty() || rest.contains('/') || rest.contains('#') || rest.contains('?') {
        anyhow::bail!("bundle url {bundle_url:?} must be tls://host:port");
    }
    let host = if let Some(bracketed) = rest.strip_prefix('[') {
        let (addr, _port) = bracketed
            .split_once("]:")
            .ok_or_else(|| anyhow::anyhow!("invalid IPv6 host:port in {bundle_url:?}"))?;
        format!("[{addr}]")
    } else {
        let (host, _port) = rest
            .rsplit_once(':')
            .ok_or_else(|| anyhow::anyhow!("missing port in {bundle_url:?}"))?;
        if host.is_empty() {
            anyhow::bail!("empty host in {bundle_url:?}");
        }
        host.to_string()
    };
    Ok(format!("{host}:{dp_port}"))
}
