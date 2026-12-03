//! agent_termd::screen's relay against a scratch termd. A test binary of its
//! own: these tests hold termd's shared test guard for seconds (a 9 MB flood),
//! which the guard's own tests, in the library's binary, wait on.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use agent_termd::screen::{Limits, Relay};
use agent_termd::testing::{new_test_client, require};
use g3d_wire::frame::{self, Frame, FrameDecoder, ty};

/// The frames in `bytes`, all of them whole.
fn frames(bytes: &[u8]) -> Vec<Frame> {
    let mut dec = FrameDecoder::default();
    dec.feed(bytes);
    let mut out = Vec::new();
    while let Some(f) = dec.next_frame().unwrap() {
        out.push(f);
    }
    assert_eq!(dec.pending(), 0, "a partial frame at the end");
    out
}

fn event(f: &Frame) -> Option<g3d_wire::Event> {
    (f.ty == ty::EVENT)
        .then(|| serde_json::from_slice(&f.payload).ok())
        .flatten()
}

fn quick() -> Limits {
    Limits {
        poll: Duration::from_millis(500),
        ..Limits::default()
    }
}

/// Pulls until `done` says the frames so far are enough, for up to 20s.
fn pull_until(relay: &Relay, stream: &str, done: impl Fn(&[Frame]) -> bool) -> Vec<Frame> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got = Vec::new();
    while !done(&got) {
        assert!(
            Instant::now() < deadline,
            "never came: {} frames",
            got.len()
        );
        let p = relay.next(stream, 0, &|| false).unwrap();
        got.extend(frames(&p.frames));
    }
    got
}

fn output_text(fs: &[Frame]) -> String {
    fs.iter()
        .filter(|f| f.ty == ty::OUTPUT)
        .map(|f| String::from_utf8_lossy(frame::parse_output(&f.payload).unwrap().1))
        .collect()
}

/// A connection of the test's own to namespace `ns`.
fn dial(ns: &str) -> g3d::Client {
    g3d::Client::connect(&agent_termd::socket_path(ns), "screen-test").unwrap()
}

// A stream starts with termd's repaint, then carries what the program
// writes, as OUTPUT frames for the terminal's handle; close ends it.
#[test]
fn relays_a_repaint_then_output() {
    let _g = require();
    let c = new_test_client("scr-out");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(quick());
    let o = relay.open("scr-out", "t1", 0).unwrap();
    assert_eq!(o.stream.len(), 32);
    assert!(o.handle > 0 && o.cols > 0 && o.rows > 0, "{o:?}");

    let first = relay.next(&o.stream, 0, &|| false).unwrap();
    let fs = frames(&first.frames);
    assert_eq!(fs[0].ty, ty::REPAINT, "the first frame");
    assert!(fs.iter().all(|f| f.stream == o.handle));
    assert!(!first.closed && !first.lagged);

    c.send_keys("t1", "printf 'relay-%s\\n' marker").unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    let got = pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("relay-marker")
    });
    assert!(got.iter().all(|f| f.stream == o.handle));

    relay.close(&o.stream);
    assert!(relay.is_empty());
    let err = relay.next(&o.stream, 0, &|| false).unwrap_err();
    assert!(format!("{err:#}").contains("no screen stream"), "{err:#}");
}

// A viewer that doesn't pull while the terminal floods past termd's 4 MiB
// queue gets termd's own resync on its next pulls: a lagged event, then a
// fresh repaint. Nothing piles up in the relay meanwhile: it isn't reading.
#[test]
fn a_viewer_that_falls_behind_gets_lagged_and_a_repaint() {
    let _g = require();
    let c = new_test_client("scr-lag");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(quick());
    let o = relay.open("scr-lag", "t1", 0).unwrap();
    relay.next(&o.stream, 0, &|| false).unwrap();

    c.send_keys(
        "t1",
        "head -c 9000000 /dev/zero | tr '\\0' x; printf '\\nflood-%s\\n' done",
    )
    .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !c
        .capture("t1", 0)
        .unwrap_or_default()
        .contains("flood-done")
    {
        assert!(Instant::now() < deadline, "the flood never finished");
        std::thread::sleep(Duration::from_millis(50));
    }

    let got = pull_until(&relay, &o.stream, |fs| {
        fs.iter()
            .position(|f| matches!(event(f), Some(g3d_wire::Event::Lagged { .. })))
            .is_some_and(|i| fs[i + 1..].iter().any(|f| f.ty == ty::REPAINT))
    });
    assert!(
        got.iter().any(
            |f| matches!(event(f), Some(g3d_wire::Event::Lagged { dropped, .. }) if dropped > 0)
        ),
        "no lagged event with dropped bytes"
    );
    let total: usize = got.iter().map(|f| f.payload.len()).sum();
    assert!(
        total < 9_000_000,
        "the viewer got every byte ({total}): termd never lagged it"
    );
}

// A pull never returns more than asked, but a frame alone.
#[test]
fn pulls_keep_to_max_bytes() {
    let _g = require();
    let c = new_test_client("scr-max");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(quick());
    let o = relay.open("scr-max", "t1", 0).unwrap();
    relay.next(&o.stream, 0, &|| false).unwrap();
    c.send_keys("t1", "seq 1 20000").unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    let mut seen = String::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !seen.contains("\n20000") {
        assert!(Instant::now() < deadline, "never saw the end");
        let p = relay.next(&o.stream, 4096, &|| false).unwrap();
        let fs = frames(&p.frames);
        assert!(
            p.frames.len() <= 4096 || fs.len() == 1,
            "{} bytes in {} frames",
            p.frames.len(),
            fs.len()
        );
        seen.push_str(&output_text(&fs));
    }
}

// At most max_streams at once; a closed one makes room.
#[test]
fn refuses_a_stream_past_its_most() {
    let _g = require();
    let c = new_test_client("scr-cap");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(Limits {
        max_streams: 2,
        ..quick()
    });
    let a = relay.open("scr-cap", "t1", 0).unwrap();
    relay.open("scr-cap", "t1", 0).unwrap();
    let err = relay.open("scr-cap", "t1", 0).unwrap_err();
    assert!(
        format!("{err:#}").contains("already serves 2 screen streams"),
        "{err:#}"
    );
    relay.close(&a.stream);
    let b = relay.open("scr-cap", "t1", 0).unwrap();
    relay.close(&b.stream);
    let err = relay.open("scr-cap", "nope", 0).unwrap_err();
    assert!(format!("{err:#}").contains("not found"), "{err:#}");
}

// A stream nobody pulls for the idle time closes itself, and its termd
// connection with it.
#[test]
fn an_unpulled_stream_closes_itself() {
    let _g = require();
    let c = new_test_client("scr-idle");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(Limits {
        idle: Duration::from_millis(300),
        ..quick()
    });
    let o = relay.open("scr-idle", "t1", 0).unwrap();
    // Pulling keeps it.
    for _ in 0..4 {
        relay.next(&o.stream, 0, &|| false).unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !relay.is_empty() {
        assert!(Instant::now() < deadline, "the idle stream stayed");
        std::thread::sleep(Duration::from_millis(50));
    }
    let err = relay.next(&o.stream, 0, &|| false).unwrap_err();
    assert!(format!("{err:#}").contains("nobody pulled it"), "{err:#}");
}

// A terminal that exits ends the stream: its exit and closed events go
// out, the pull says closed, and the stream is gone.
#[test]
fn a_closed_terminal_ends_the_stream() {
    let _g = require();
    let c = new_test_client("scr-end");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(quick());
    let o = relay.open("scr-end", "t1", 0).unwrap();
    relay.next(&o.stream, 0, &|| false).unwrap();
    c.send_keys("t1", "exit").unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    let got = pull_until(&relay, &o.stream, |fs| {
        fs.iter()
            .any(|f| matches!(event(f), Some(g3d_wire::Event::Closed)))
    });
    assert!(
        got.iter()
            .any(|f| matches!(event(f), Some(g3d_wire::Event::Exit { .. })))
    );
    assert!(relay.is_empty(), "the stream stayed after closed");
}

// termd's engine restarting (an upgrade) drops the relay's connection; the
// next pull subscribes again by id, so the viewer gets a fresh repaint for
// the same handle, and output goes on.
#[test]
fn rides_a_termd_restart() {
    let _g = require();
    let c = new_test_client("scr-up");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(quick());
    let o = relay.open("scr-up", "t1", 0).unwrap();
    relay.next(&o.stream, 0, &|| false).unwrap();

    let mut conn = dial("scr-up");
    let gen_before = conn.welcome.generation;
    let _: serde_json::Value = conn
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(conn);

    let got = pull_until(&relay, &o.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });
    assert!(got.iter().all(|f| f.stream == o.handle));
    let gen_after = dial("scr-up").welcome.generation;
    assert_ne!(gen_before, gen_after, "termd's engine didn't restart");

    c.send_keys("t1", "printf 'after-%s\\n' upgrade").unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("after-upgrade")
    });
}
