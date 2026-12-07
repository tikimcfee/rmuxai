//! `agent bus probe`: ask this host's `agent-busd` to probe peer TLS links
//! and wake connect-retry backoff immediately.

use agent_bus::{
    DEFAULT_RPC_TIMEOUT, PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest,
};

use super::command::{ArgRule, Def, Doc};
use super::flags::go_quote;
use super::root::Ctx;

pub const BUS_PROBE: Doc = Doc {
    use_line: "probe",
    short: "Probe peer bus links and wake reconnect retries now",
    long: r#"Probe asks this host's agent-busd (over the local unix socket on
rmux/<this host>/local/probe) to check its peer TLS links right now:

- any peer link whose local address disappeared or whose outbound route
  now selects a different local address is closed and redialed at once;
- any peer reconnect waiting in connect-retry backoff is woken to dial
  immediately;
- surviving peer links receive a router-level control transmit so a
  half-open link the peer already closed fails with TCP RST in one round
  trip rather than waiting for Zenoh's 10s transport lease.

A host with several local addresses may see one redial when a network
change switches the preferred route. OS wake and network-change listeners
inside agent-busd run the same probe automatically; this command exposes
the same entry point for scripts, bridges, and diagnostics."#,
    example: r#"  agent bus probe
  agent bus probe --reason wake
  agent bus probe --reason network --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The valid values for `--reason`.
pub const REASONS: &[&str] = &[PROBE_REASON_WAKE, PROBE_REASON_NETWORK, PROBE_REASON_MANUAL];

/// The flags and arguments of `agent bus probe`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusProbeArgs {
    #[arg(
        long = "reason",
        value_name = "string",
        default_value = PROBE_REASON_MANUAL,
        help = "Why the probe was triggered (wake, network, manual)"
    )]
    pub reason: String,
    #[arg(long = "json", help = "Output probe result as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BUS_PROBE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_probe_def() -> Def {
    leaf!(BUS_PROBE, BusProbeArgs, run_bus_probe)
}

pub fn run_bus_probe(ctx: &Ctx, args: &BusProbeArgs) -> anyhow::Result<()> {
    let reason = args.reason.trim();
    if !REASONS.contains(&reason) {
        anyhow::bail!(
            "invalid --reason {}: expected one of {}",
            go_quote(reason),
            REASONS.join(", ")
        );
    }
    let host = ctx.cfg().host.clone();
    let nc = match ctx.bus_connect() {
        Ok(nc) => nc,
        Err(e) if agent_bus::is_no_bus(&e) => {
            anyhow::bail!("no bus runs on host {host} (agent bus start starts one)");
        }
        Err(e) => return Err(e.context(format!("connecting to host {host}'s bus"))),
    };
    let req = ProbeRequest {
        reason: reason.to_string(),
        gone_addrs: Vec::new(),
    };
    let reply = nc.probe(&req, DEFAULT_RPC_TIMEOUT)?;
    nc.close();
    if args.json {
        return ctx.print_json(&reply);
    }
    ctx.write_out(&format!(
        "Probed bus on host {host} ({reason}): linked={}, closed={}, transmitted={}, redial_woken={}\n",
        reply.linked, reply.closed, reply.transmitted, reply.redial_woken
    ))
}
