//! Shared test helpers for `cli::bus_stream` unit and integration tests.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use agent_bus::{ResolvedService, ServiceResolver, StreamDialError, connect_local};

use super::super::root::BusConnector;

pub(super) const TEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) type ResolveFn =
    Box<dyn Fn(&str, &str) -> Result<ResolvedService, StreamDialError> + Send + Sync>;

pub(super) struct FnResolver(pub(super) ResolveFn);

impl ServiceResolver for FnResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        (self.0)(caller, service)
    }
}

pub(super) fn short_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("bs-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

pub(super) fn read_json_line_desc(r: &mut BufReader<UnixStream>, desc: &str) -> serde_json::Value {
    let mut line = String::new();
    let n = r
        .read_line(&mut line)
        .unwrap_or_else(|e| panic!("reading JSON line ({desc}): {e}"));
    assert!(n > 0, "unexpected EOF waiting for JSON line ({desc})");
    serde_json::from_str(line.trim()).unwrap_or_else(|e| panic!("bad JSON ({desc}) {line:?}: {e}"))
}

pub(super) fn read_json_line(r: &mut BufReader<UnixStream>) -> serde_json::Value {
    read_json_line_desc(r, "reply")
}

pub(super) fn wait_watch_event(
    r: &mut BufReader<UnixStream>,
    pred: impl Fn(&serde_json::Value) -> bool,
    desc: &str,
) -> serde_json::Value {
    r.get_ref()
        .set_read_timeout(Some(TEST_TIMEOUT))
        .expect("set_read_timeout");
    loop {
        let v = read_json_line_desc(r, desc);
        if pred(&v) {
            return v;
        }
    }
}

pub(super) fn make_connector(dir: PathBuf, host: String) -> BusConnector {
    Arc::new(move || connect_local(&dir, &host))
}

pub(super) fn dial_stream_sock(sock_path: &Path, host: &str, service: &str) -> UnixStream {
    let mut s = UnixStream::connect(sock_path).unwrap();
    s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    s.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
    writeln!(
        s,
        "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"{service}\"}}"
    )
    .unwrap();
    let mut hdr = Vec::new();
    let mut b = [0u8; 1];
    loop {
        s.read_exact(&mut b).unwrap();
        if b[0] == b'\n' {
            break;
        }
        hdr.push(b[0]);
    }
    let rep: serde_json::Value = serde_json::from_slice(&hdr)
        .unwrap_or_else(|e| panic!("bad dial reply {:?}: {e}", String::from_utf8_lossy(&hdr)));
    assert_eq!(rep["ok"], true, "dial {host}/{service} failed: {rep}");
    s
}
