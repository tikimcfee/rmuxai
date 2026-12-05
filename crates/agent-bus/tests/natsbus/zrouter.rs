//! In-process Zenoh routers built from `agent_bus::zconfig`, for the trust and policy tests:
//! the exact configuration agent-busd runs, without its process lifecycle.

use std::path::Path;
use std::time::{Duration, Instant};

use agent_bus::zconfig::{RouterSpec, client_config, router_json};
use agent_bus::{Identity, PeerBundle, init_identity};
use serde_json::Value;
use tempfile::TempDir;
use zenoh::{Session, Wait};

use crate::common::test_tempdir;

/// One simulated host: a bus dir with an identity.
pub struct ZHost {
    pub name: String,
    pub temp: TempDir,
    pub id: Identity,
}

impl ZHost {
    pub fn new(name: &str) -> Self {
        let temp = test_tempdir();
        let id = init_identity(temp.path(), name).unwrap_or_else(|e| panic!("init {name}: {e}"));
        Self {
            name: name.to_string(),
            temp,
            id,
        }
    }

    pub fn dir(&self) -> &Path {
        self.temp.path()
    }

    /// This host's bundle; `url` is where it accepts links ("" if it doesn't).
    pub fn bundle(&self, url: &str) -> PeerBundle {
        self.id.public_bundle(url)
    }

    /// The router config JSON this host would run.
    pub fn router_json(
        &self,
        peers: &[PeerBundle],
        listen: Option<&str>,
        remote_ops: Option<&[String]>,
    ) -> Value {
        router_json(&RouterSpec {
            dir: self.dir(),
            id: &self.id,
            peers,
            listen,
            remote_ops,
        })
        .unwrap_or_else(|e| panic!("router config for {}: {e}", self.name))
    }

    /// Starts this host's router with the bus's own config, serving peers
    /// [`narrowed_ops`].
    pub fn router(&self, peers: &[PeerBundle], listen: Option<&str>) -> Session {
        open_json(&self.router_json(peers, listen, Some(&narrowed_ops())))
    }
}

/// The remote ops these tests' routers serve: the default (every op)
/// narrowed to leave keys, spawn and resume out, as a host's --remote-ops
/// can, so each test has ops off the list to see refused.
pub fn narrowed_ops() -> Vec<String> {
    agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .filter(|op| {
            ![
                agent_bus::OP_KEYS,
                agent_bus::OP_SPAWN,
                agent_bus::OP_RESUME,
            ]
            .contains(op)
        })
        .map(|op| op.to_string())
        .collect()
}

impl ZHost {
    /// A local client of this host's router.
    pub fn client(&self) -> Session {
        zenoh::open(client_config(self.dir()).unwrap())
            .wait()
            .unwrap_or_else(|e| panic!("local client of {}: {e}", self.name))
    }
}

pub fn open_json(cfg: &Value) -> Session {
    try_open_json(cfg).unwrap_or_else(|e| panic!("opening router: {e}"))
}

pub fn try_open_json(cfg: &Value) -> Result<Session, String> {
    let config = zenoh::Config::from_json5(&cfg.to_string()).map_err(|e| e.to_string())?;
    zenoh::open(config).wait().map_err(|e| e.to_string())
}

/// The `host:port` bound by a router's TLS listener, read from the live session.
///
/// Uses zenoh's `unstable` feature (`SessionInfo::locators`, pinned exact at
/// =1.10.2 in workspace Cargo.toml, enabled only as a dev-dependency on `agent-bus`)
/// so test routers can listen on `127.0.0.1:0` with no bind-and-release port race.
pub fn tls_addr(s: &Session) -> String {
    for loc in s.info().locators().wait() {
        if loc.protocol().as_str() == "tls" {
            return loc.address().as_str().to_string();
        }
    }
    panic!("router has no bound TLS locator");
}

/// The `tls://host:port` URL bound by a router's TLS listener.
pub fn tls_url(s: &Session) -> String {
    format!("tls://{}", tls_addr(s))
}

/// How many routers `s` is linked to.
pub fn linked(s: &Session) -> usize {
    s.info().routers_zid().wait().count()
}

/// Waits up to `timeout` for `s` to be linked to `n` routers.
pub fn wait_linked(s: &Session, n: usize, timeout: Duration) -> bool {
    let end = Instant::now() + timeout;
    while Instant::now() < end {
        if linked(s) >= n {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    linked(s) >= n
}

/// Serves `key` on `s`, answering every query with `answer`. Keep the returned queryable.
pub fn serve(s: &Session, key: &str, answer: &'static str) -> zenoh::query::Queryable<()> {
    s.declare_queryable(key.to_string())
        .callback(move |q| {
            let k = q.key_expr().clone();
            let _ = q.reply(k, answer).wait();
        })
        .wait()
        .unwrap()
}

/// Calls `key` from `s`: the answers that came back, and how long it took.
pub fn call(s: &Session, key: &str, timeout: Duration) -> (Vec<String>, Duration) {
    let t = Instant::now();
    // No consolidation: every answer is seen, so a forged one can't hide behind a real one.
    let replies = s
        .get(key.to_string())
        .consolidation(zenoh::query::ConsolidationMode::None)
        .timeout(timeout)
        .wait()
        .unwrap();
    let mut got = Vec::new();
    while let Ok(r) = replies.recv() {
        if let Ok(sample) = r.result() {
            got.push(String::from_utf8_lossy(&sample.payload().to_bytes()).into_owned());
        }
    }
    (got, t.elapsed())
}

/// Waits until a call to `key` from `s` gets `want`, or `timeout` passes (interest and
/// queryables take a moment to cross a new link).
pub fn call_until(s: &Session, key: &str, want: &str, timeout: Duration) -> Vec<String> {
    let end = Instant::now() + timeout;
    loop {
        let (got, _) = call(s, key, Duration::from_millis(500));
        if got.iter().any(|g| g == want) || Instant::now() >= end {
            return got;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
