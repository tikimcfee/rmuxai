//! Local bus connection retries, readiness probes, and status queries.

use std::time::{Duration, Instant};

use agent_bus::Conn;

use crate::cli::root::Ctx;

use super::signals::BusStop;
use super::status::BusInfo;

/// Total budget for `serve_bus` to open its own Zenoh client session right
/// after starting `agent-busd`. `LOCAL_CONNECT_TIMEOUT` (500ms) is tuned for
/// fast-failing CLI hooks, whereas under heavy load a freshly started
/// `agent-busd` can take >500ms to open its first client session.
const OWN_BUS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const OWN_BUS_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);
const OWN_BUS_CONNECT_MAX_ATTEMPTS: usize = 3;

/// Per-attempt session-open / watch-setup cap inside [`super::waiter::BusStartWaiter`].
/// Larger than `LOCAL_CONNECT_TIMEOUT` (500ms) so a bus starting under heavy
/// load connects on the first try while still staying bounded by the wait's
/// overall deadline.
pub(super) const BUS_START_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

fn is_connect_open_timeout(err: &anyhow::Error) -> bool {
    agent_bus::is_timeout(err)
        || err
            .chain()
            .any(|e| e.to_string().contains("didn't open a session within"))
}

pub(super) fn connect_own_bus(
    ctx: &Ctx,
    d: &agent_bus::Daemon,
    stop: &BusStop,
) -> anyhow::Result<Option<Conn>> {
    connect_own_bus_with(
        OWN_BUS_CONNECT_TIMEOUT,
        OWN_BUS_CONNECT_ATTEMPT_TIMEOUT,
        OWN_BUS_CONNECT_MAX_ATTEMPTS,
        stop,
        || d.check_alive(),
        |attempt_timeout| ctx.bus_connect_timeout(attempt_timeout),
    )
}

/// Testable core of [`connect_own_bus`]: retries transient session-open
/// timeouts up to `budget` / `max_attempts` while `agent-busd` stays alive
/// and `stop` has not fired.
pub(super) fn connect_own_bus_with(
    budget: Duration,
    attempt_cap: Duration,
    max_attempts: usize,
    stop: &BusStop,
    check_alive: impl Fn() -> anyhow::Result<()>,
    mut connect: impl FnMut(Duration) -> anyhow::Result<Conn>,
) -> anyhow::Result<Option<Conn>> {
    let deadline = Instant::now() + budget;
    let mut attempt = 0usize;
    loop {
        if stop.is_stopped() {
            return Ok(None);
        }
        if let Err(e) = check_alive() {
            return Err(e.context("agent-busd stopped"));
        }
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = left.min(attempt_cap);
        attempt += 1;
        match connect(timeout) {
            Ok(nc) => return Ok(Some(nc)),
            Err(err) => {
                if stop.is_stopped() {
                    return Ok(None);
                }
                if let Err(e) = check_alive() {
                    return Err(e.context("agent-busd stopped"));
                }
                let still_has_budget =
                    !deadline.saturating_duration_since(Instant::now()).is_zero();
                if is_connect_open_timeout(&err) && attempt < max_attempts && still_has_budget {
                    continue;
                }
                return Err(err.context("connecting to own bus"));
            }
        }
    }
}

/// A connection to this host's bus as host (this host's name, or the one
/// rename just gave it).
pub(super) fn connect_as(ctx: &Ctx, host: &str) -> anyhow::Result<Conn> {
    connect_as_timeout(ctx, host, agent_bus::LOCAL_CONNECT_TIMEOUT)
}

/// Like [`connect_as`], bounding local Zenoh session open by `timeout`.
pub(super) fn connect_as_timeout(
    ctx: &Ctx,
    host: &str,
    timeout: Duration,
) -> anyhow::Result<Conn> {
    if host == ctx.cfg().host {
        return ctx.bus_connect_timeout(timeout);
    }
    agent_bus::connect_local_timeout(ctx.cfg().bus_dir(), host, timeout)
}

/// Whether this host's bus, as host, is up: agent-busd takes connections, and the agent bus
/// run under it answers its local status (`rmux/<host>/local/bus`). agent-busd's socket
/// comes up first, so a connection alone isn't the bus up: what the caller asks next (bus
/// status, an op) would find nothing answering yet.
pub(in crate::cli) fn bus_answers(ctx: &Ctx, host: &str) -> bool {
    let Ok(nc) = connect_as(ctx, host) else {
        return false;
    };
    let ok = nc
        .request(
            &agent_bus::subject_local(host, "bus"),
            Vec::new(),
            Duration::from_millis(500),
        )
        .is_ok();
    nc.close();
    ok
}

/// Asks this host's bus for its status, waiting up to timeout for the
/// answer. It returns agent_bus::ErrNoBus if no bus is running.
pub fn query_bus(ctx: &Ctx, timeout: Duration) -> anyhow::Result<BusInfo> {
    let nc = ctx.bus_connect()?;
    let res = nc.request(
        &agent_bus::subject_local(&ctx.cfg().host, "bus"),
        Vec::new(),
        timeout,
    );
    nc.close();
    let msg = res.map_err(|e| e.context("bus not answering"))?;
    Ok(serde_json::from_slice(&msg.data)?)
}
