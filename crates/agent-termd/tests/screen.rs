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
    let welcome = dial("scr-out").welcome;
    assert_eq!(o.instance, welcome.instance.unwrap_or_default());
    assert_eq!(o.generation, welcome.generation.unwrap_or(0));
    assert!(!o.instance.is_empty() && o.generation >= 1);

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
            .any(|f| matches!(event(f), Some(g3d_wire::Event::Closed { .. })))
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
    ride_a_restart("scr-up", quick());
}

// The same with pulls far shorter than the restart, so the restart straddles
// pulls and some come back empty after the stream subscribed again: those
// keep the old generation, which is reported only with the new frames.
#[test]
fn rides_a_termd_restart_across_short_pulls() {
    ride_a_restart(
        "scr-up2",
        Limits {
            poll: Duration::from_millis(1),
            ..Limits::default()
        },
    );
}

fn ride_a_restart(ns: &str, limits: Limits) {
    let _g = require();
    let c = new_test_client(ns);
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(limits);
    let o = relay.open(ns, "t1", 0).unwrap();
    relay.next(&o.stream, 0, &|| false).unwrap();

    let mut conn = dial(ns);
    let gen_before = conn.welcome.generation;
    let _: serde_json::Value = conn
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(conn);

    // Each pull reports the generation of its frames: the old one until the
    // stream subscribes again, then the new one on the pull that starts with
    // the new subscription's repaint (so a viewer can announce it first).
    let deadline = Instant::now() + Duration::from_secs(20);
    let repainted = loop {
        assert!(Instant::now() < deadline, "no repaint after the restart");
        let p = relay.next(&o.stream, 0, &|| false).unwrap();
        let fs = frames(&p.frames);
        assert!(fs.iter().all(|f| f.stream == o.handle));
        if fs.iter().any(|f| f.ty == ty::REPAINT) {
            assert_eq!(
                fs[0].ty,
                ty::REPAINT,
                "the new generation's pull starts with its repaint"
            );
            break p;
        }
        assert_eq!(
            p.generation, o.generation,
            "a pull without the new subscription's frames"
        );
    };
    let gen_after = dial(ns).welcome.generation;
    assert_ne!(gen_before, gen_after, "termd's engine didn't restart");
    assert_eq!(o.generation, gen_before.unwrap_or(0));
    assert_eq!(repainted.generation, gen_after.unwrap_or(0));

    c.send_keys("t1", "printf 'after-%s\\n' upgrade").unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("after-upgrade")
    });
}

/// Subscribes to `status_follow` on namespace `ns` and waits (event-driven, zero sleeps)
/// for a status document satisfying `pred`.
fn status_follow(ns: &str) -> g3d::Client {
    let mut conn = dial(ns);
    let _: g3d_wire::StatusFollowReply = conn
        .request(g3d_wire::Op::StatusFollow(g3d_wire::StatusFollow {
            interval_ms: Some(1),
        }))
        .unwrap();
    conn
}

fn wait_status(
    conn: &mut g3d::Client,
    pred: impl Fn(&g3d_wire::Status) -> bool,
) -> g3d_wire::Status {
    for f in conn.take_backlog() {
        if f.ty == ty::EVENT
            && let Ok(g3d_wire::Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return *st;
        }
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(!rem.is_zero(), "status_follow condition never met");
        conn.set_read_timeout(Some(rem)).unwrap();
        let f = conn.read_frame().unwrap();
        if f.ty == ty::EVENT
            && let Ok(g3d_wire::Event::Status(st)) = serde_json::from_slice(&f.payload)
            && pred(&st)
        {
            return *st;
        }
    }
}

// Relay::view scrolls back into scrollback and returns to live, both when idle
// and while a Relay::next pull is guaranteed blocked in `poll_readable`.
#[test]
fn view_scrolls_back_and_returns_to_live_while_next_waits() {
    let _g = require();
    let c = new_test_client("scr-view");
    c.create_session("t1", &HashMap::new()).unwrap();
    // 5-minute poll: without the wake pipe, `view` while `next` waits would
    // stall rather than completing immediately on the wake event.
    let relay = std::sync::Arc::new(Relay::new(Limits {
        poll: Duration::from_secs(300),
        ..Limits::default()
    }));
    assert_eq!(Limits::default().max_streams, 48);
    let o = relay.open_watched("scr-view", "t1", 0).unwrap();
    let first = relay.next(&o.stream, 0, &|| false).unwrap();
    assert_eq!(frames(&first.frames)[0].ty, ty::REPAINT);

    // Produce >80 lines so the terminal has real scrollback, then hand the
    // terminal to `cat` so no trailing shell prompt wakes `poll_readable` early.
    c.send_keys("t1", "seq 1 120; printf 'view-%s\\n' done && exec cat")
        .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("view-done")
    });

    // 1. Scroll back while `next` is idle.
    let v = relay.view(&o.stream, Some(10), None).unwrap();
    assert_eq!(v.offset, 10, "{v:?}");
    assert!(v.max >= 10, "{v:?}");
    let rep = pull_until(&relay, &o.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });
    assert!(rep.iter().any(|f| f.ty == ty::REPAINT));

    // 2. Return to live while `next` is guaranteed waiting in `poll_readable`:
    // synchronize on the on_poll_wait hook before calling `view`. Without the
    // wake path, `next` would block for 300s and `view` would never answer.
    let mut sf = status_follow("scr-view");
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.iter().any(|s| s.view == 10))
    });
    let entered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_flag = std::sync::Arc::clone(&entered);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    relay.set_on_poll_wait(Some(move || {
        entered_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = entered_tx.try_send(());
    }));
    let r_pull = std::sync::Arc::clone(&relay);
    let s_pull = o.stream.clone();
    let entered_pull = std::sync::Arc::clone(&entered);
    let handle = std::thread::spawn(move || {
        loop {
            let res = r_pull.next(&s_pull, 0, &|| false);
            if res.is_err() || entered_pull.load(std::sync::atomic::Ordering::SeqCst) {
                return res;
            }
        }
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("next never entered poll_readable");
    relay.set_on_poll_wait(None::<fn()>);

    let v_live = relay.view(&o.stream, None, Some(true)).unwrap();
    assert_eq!(v_live.offset, 0, "{v_live:?}");
    let pulled = handle.join().unwrap().unwrap();
    let mut fs = frames(&pulled.frames);
    if !fs.iter().any(|f| f.ty == ty::REPAINT) {
        fs.extend(pull_until(&relay, &o.stream, |got| {
            got.iter().any(|f| f.ty == ty::REPAINT)
        }));
    }
    assert!(
        fs.iter().any(|f| f.ty == ty::REPAINT),
        "expected live REPAINT after view(live=true), got {} frames",
        fs.len()
    );
    relay.close(&o.stream);
}

// Relay::repaint sends Op::Repaint on the stream's termd subscription, both
// when idle and while a Relay::next pull is guaranteed waiting in
// `poll_readable`, delivering a fresh REPAINT frame with no other input.
#[test]
fn repaint_delivers_fresh_repaint_when_idle_and_while_next_waits() {
    let _g = require();
    let c = new_test_client("scr-repaint");
    c.create_session("t1", &HashMap::new()).unwrap();
    // 5-minute poll: without waking the waiting pull via entry.wake, repaint
    // while next waits would stall rather than completing.
    let relay = std::sync::Arc::new(Relay::new(Limits {
        poll: Duration::from_secs(300),
        ..Limits::default()
    }));
    let o = relay.open_watched("scr-repaint", "t1", 0).unwrap();
    let first = relay.next(&o.stream, 0, &|| false).unwrap();
    assert_eq!(frames(&first.frames)[0].ty, ty::REPAINT);

    // Silence the shell via `exec cat` after printing the marker so no late
    // prompt / PROMPT_COMMAND / preexec output can race `poll_readable` or
    // wake step 2's `next` before `relay.repaint` runs.
    c.send_keys("t1", "printf 'repaint-%s\\n' marker && exec cat")
        .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("repaint-marker")
    });

    // 1. Repaint while `next` is idle.
    relay.repaint(&o.stream, 0).unwrap();
    let got_idle = pull_until(&relay, &o.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });
    assert!(
        got_idle
            .iter()
            .any(|f| f.ty == ty::REPAINT && f.stream == o.handle),
        "expected REPAINT frame on handle {} after idle repaint",
        o.handle
    );

    // 2. Repaint while `next` is guaranteed waiting in `poll_readable`: no
    // other input is sent; `repaint` must wake the pull and deliver a REPAINT.
    // Loop `next` if any trailing state frame from step 1 was buffered so the
    // pull thread is guaranteed to reach `poll_readable`.
    let entered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_flag = std::sync::Arc::clone(&entered);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    relay.set_on_poll_wait(Some(move || {
        entered_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = entered_tx.try_send(());
    }));
    let r_pull = std::sync::Arc::clone(&relay);
    let s_pull = o.stream.clone();
    let entered_pull = std::sync::Arc::clone(&entered);
    let handle = std::thread::spawn(move || {
        loop {
            let res = r_pull.next(&s_pull, 0, &|| false);
            if res.is_err() || entered_pull.load(std::sync::atomic::Ordering::SeqCst) {
                return res;
            }
        }
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("next never entered poll_readable");
    relay.set_on_poll_wait(None::<fn()>);

    relay.repaint(&o.stream, 0).unwrap();
    let pulled = handle.join().unwrap().unwrap();
    let mut fs = frames(&pulled.frames);
    if !fs
        .iter()
        .any(|f| f.ty == ty::REPAINT && f.stream == o.handle)
    {
        fs.extend(pull_until(&relay, &o.stream, |got| {
            got.iter()
                .any(|f| f.ty == ty::REPAINT && f.stream == o.handle)
        }));
    }
    assert!(
        fs.iter()
            .any(|f| f.ty == ty::REPAINT && f.stream == o.handle),
        "expected REPAINT frame after concurrent repaint, got {} frames",
        fs.len()
    );

    relay.close(&o.stream);
    let err = relay.repaint(&o.stream, 0).unwrap_err();
    assert!(format!("{err:#}").contains("no screen stream"), "{err:#}");
}

// Watched streams skip the idle reaper, while legacy streams still reap on idle;
// closing a stream wakes a blocked `next` via the wake pipe and drops its termd socket.
#[test]
fn watched_stream_skips_idle_reaper_and_wakes_on_close() {
    let _g = require();
    let c = new_test_client("scr-watch");
    c.create_session("t1", &HashMap::new()).unwrap();
    // Large idle/poll limits so nothing expires by wall-clock; we drive the
    // reaper directly and synchronize on `on_poll_wait` before closing.
    let relay = std::sync::Arc::new(Relay::new(Limits {
        idle: Duration::from_secs(60),
        poll: Duration::from_secs(300),
        ..Limits::default()
    }));
    let legacy = relay.open("scr-watch", "t1", 0).unwrap();
    let watched = relay.open_watched("scr-watch", "t1", 0).unwrap();
    let mut sf = status_follow("scr-watch");
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.len() == 2)
    });

    // Deterministically age BOTH streams past `idle` and run one reaper sweep:
    // only the legacy stream is reaped; the watched stream stays open.
    relay.backdate_last_pull(&legacy.stream, Duration::from_secs(61));
    relay.backdate_last_pull(&watched.stream, Duration::from_secs(61));
    assert_eq!(relay.reap_now(), 1);
    assert!(!relay.has(&legacy.stream));
    assert!(relay.has(&watched.stream));
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.len() == 1)
    });

    // Drain initial repaint and silence the shell via `exec cat` so late shell
    // startup output cannot race `poll_readable` before `relay.close`.
    let first = relay.next(&watched.stream, 0, &|| false).unwrap();
    assert_eq!(frames(&first.frames)[0].ty, ty::REPAINT);
    c.send_keys("t1", "printf 'watch-%s\\n' ready && exec cat")
        .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &watched.stream, |fs| {
        output_text(fs).contains("watch-ready")
    });

    let entered = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_flag = std::sync::Arc::clone(&entered);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    relay.set_on_poll_wait(Some(move || {
        entered_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = entered_tx.try_send(());
    }));
    let r_pull = std::sync::Arc::clone(&relay);
    let s_pull = watched.stream.clone();
    let entered_pull = std::sync::Arc::clone(&entered);
    let h = std::thread::spawn(move || {
        loop {
            let res = r_pull.next(&s_pull, 0, &|| false);
            if res.is_err() || entered_pull.load(std::sync::atomic::Ordering::SeqCst) {
                return res;
            }
        }
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("next never entered poll_readable");
    relay.set_on_poll_wait(None::<fn()>);

    relay.close(&watched.stream);
    let err = h.join().unwrap().unwrap_err();
    assert!(format!("{err:#}").contains("closed"), "{err:#}");
    let st = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.is_empty())
    });
    assert_eq!(
        st.daemon.connections, 1,
        "only our status_follow connection remains"
    );
}

// list_terminals lists one namespace or "*", respecting allow_non_agent while always
// allowing the agents namespace.
#[test]
fn list_terminals_single_wildcard_and_policy() {
    let _g = require();
    let ag = new_test_client("scr-ls-ag");
    let wall = new_test_client("scr-ls-wall");
    ag.create_session("agent-a1", &HashMap::new()).unwrap();
    wall.create_session("plain-w1", &HashMap::new()).unwrap();

    let only_wall = agent_termd::screen::list_terminals("scr-ls-wall", true, "scr-ls-ag").unwrap();
    assert_eq!(only_wall.len(), 1, "{only_wall:?}");
    assert_eq!(only_wall[0].ns, "scr-ls-wall");
    assert_eq!(only_wall[0].id, "plain-w1");
    assert!(!only_wall[0].instance.is_empty() && only_wall[0].generation >= 1);

    let refused =
        agent_termd::screen::list_terminals("scr-ls-wall", false, "scr-ls-ag").unwrap_err();
    assert!(
        format!("{refused:#}").contains("doesn't serve non-agent namespace"),
        "{refused:#}"
    );

    let only_ag = agent_termd::screen::list_terminals("scr-ls-ag", false, "scr-ls-ag").unwrap();
    assert_eq!(only_ag.len(), 1);
    assert_eq!(only_ag[0].id, "agent-a1");

    let all = agent_termd::screen::list_terminals("*", true, "scr-ls-ag").unwrap();
    assert!(
        all.iter()
            .any(|t| t.ns == "scr-ls-ag" && t.id == "agent-a1")
            && all
                .iter()
                .any(|t| t.ns == "scr-ls-wall" && t.id == "plain-w1"),
        "{all:?}"
    );

    let restricted = agent_termd::screen::list_terminals("*", false, "scr-ls-ag").unwrap();
    assert!(
        restricted
            .iter()
            .any(|t| t.ns == "scr-ls-ag" && t.id == "agent-a1"),
        "{restricted:?}"
    );
    assert!(
        !restricted.iter().any(|t| t.ns == "scr-ls-wall"),
        "non-agent namespace leaked when disabled: {restricted:?}"
    );
}

// Relay::next waits on the socket + wake pipe for the full remaining poll
// without slicing, and Relay::wake immediately wakes a stopped pull without
// closing the stream.
#[test]
fn next_waits_full_poll_without_slicing_and_wakes_on_stop() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let _g = require();
    let c = new_test_client("scr-noslice");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Arc::new(Relay::new(Limits {
        poll: Duration::from_secs(300),
        ..Limits::default()
    }));
    let o = relay.open_watched("scr-noslice", "t1", 0).unwrap();
    let first = relay.next(&o.stream, 0, &|| false).unwrap();
    assert_eq!(frames(&first.frames)[0].ty, ty::REPAINT);
    // Silence the shell via `exec cat` so late startup output never wakes
    // `poll_readable` before `stop + wake`.
    c.send_keys("t1", "printf 'noslice-%s\\n' ready && exec cat")
        .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &o.stream, |fs| {
        output_text(fs).contains("noslice-ready")
    });

    let poll_entries = Arc::new(AtomicUsize::new(0));
    let pe = Arc::clone(&poll_entries);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    relay.set_on_poll_wait(Some(move || {
        pe.fetch_add(1, Ordering::SeqCst);
        let _ = entered_tx.try_send(());
    }));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_pull = Arc::clone(&stop);
    let r_pull = Arc::clone(&relay);
    let s_pull = o.stream.clone();
    let pe_pull = Arc::clone(&poll_entries);
    let h = std::thread::spawn(move || {
        loop {
            let res = r_pull.next(&s_pull, 0, &|| stop_pull.load(Ordering::SeqCst));
            if res.is_err() || pe_pull.load(Ordering::SeqCst) > 0 {
                return res;
            }
        }
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("next never entered poll_readable");
    relay.set_on_poll_wait(None::<fn()>);

    // Flipping stop + calling wake ends the 300 s wait immediately without
    // closing the stream, and poll_readable was entered only once.
    stop.store(true, Ordering::SeqCst);
    relay.wake(&o.stream);

    let pulled = h.join().unwrap().expect("stopped pull returned ok");
    assert!(pulled.frames.is_empty(), "expected empty frames on stop");
    assert!(!pulled.closed);
    assert_eq!(
        poll_entries.load(Ordering::SeqCst),
        1,
        "poll_readable should not slice into multiple waits"
    );
    assert!(
        relay.has(&o.stream),
        "stop + wake should leave stream open until closed"
    );
    relay.close(&o.stream);
}

// screen-reaper parks on cv.wait() with zero sweeps when only watched streams
// exist, wakes when a legacy stream opens, defers instead of spinning while a
// legacy pull outlives `idle`, and re-parks once no legacy streams remain.
#[test]
fn reaper_parks_without_legacy_streams_and_wakes_for_legacy() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let _g = require();
    let c = new_test_client("scr-reap");
    c.create_session("t1", &HashMap::new()).unwrap();

    // Large idle window so setup/status waits can never race expiry; we drive
    // busy-pull expiry deterministically via backdate_last_pull + wake_reaper.
    let relay = Arc::new(Relay::new(Limits {
        idle: Duration::from_secs(60),
        poll: Duration::from_secs(300),
        ..Limits::default()
    }));
    assert!(
        relay.wait_reaper_parked(Duration::from_secs(5)),
        "reaper should park immediately when empty"
    );
    let sweeps_empty = relay.reaper_sweeps();

    // Watched streams never wake the reaper. Also silence the terminal by
    // handing it to `cat` so the busy-pull check below genuinely stays blocked
    // in `poll_readable`.
    let watched = relay.open_watched("scr-reap", "t1", 0).unwrap();
    let first = relay.next(&watched.stream, 0, &|| false).unwrap();
    assert_eq!(frames(&first.frames)[0].ty, ty::REPAINT);
    c.send_keys("t1", "printf 'reap-%s\\n' ready && exec cat")
        .unwrap();
    c.send_special_key("t1", "Enter").unwrap();
    pull_until(&relay, &watched.stream, |fs| {
        output_text(fs).contains("reap-ready")
    });
    relay.close(&watched.stream);
    assert_eq!(
        relay.reaper_sweeps(),
        sweeps_empty,
        "watched streams must not wake screen-reaper"
    );
    assert!(relay.wait_reaper_parked(Duration::from_secs(5)));

    let mut sf = status_follow("scr-reap");
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.is_empty())
    });

    // Legacy stream busy past `idle`: reaper defers and parks instead of
    // spinning, then re-arms once the pull finishes.
    let legacy = relay.open("scr-reap", "t1", 0).unwrap();
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.len() == 1)
    });
    let _ = relay.next(&legacy.stream, 0, &|| false).unwrap();

    let entered = Arc::new(AtomicBool::new(false));
    let entered_flag = Arc::clone(&entered);
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
    relay.set_on_poll_wait(Some(move || {
        entered_flag.store(true, Ordering::SeqCst);
        let _ = entered_tx.try_send(());
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let stop_pull = Arc::clone(&stop);
    let r_pull = Arc::clone(&relay);
    let s_pull = legacy.stream.clone();
    let entered_pull = Arc::clone(&entered);
    let h = std::thread::spawn(move || {
        loop {
            let res = r_pull.next(&s_pull, 0, &|| stop_pull.load(Ordering::SeqCst));
            if res.is_err() || entered_pull.load(Ordering::SeqCst) {
                return res;
            }
        }
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("next never entered poll_readable");
    relay.set_on_poll_wait(None::<fn()>);

    // Age past `idle` while the pull holds `active > 0`, and wake the reaper:
    // it must defer and park rather than reap or spin.
    relay.backdate_last_pull(&legacy.stream, Duration::from_secs(61));
    relay.wake_reaper();
    assert!(
        relay.wait_reaper_parked(Duration::from_secs(5)),
        "reaper should defer and park while legacy pull is active"
    );
    assert!(!h.is_finished(), "legacy pull should still be waiting");
    assert!(
        relay.has(&legacy.stream),
        "busy legacy stream must not be reaped"
    );
    let sweeps_deferred = relay.reaper_sweeps();
    assert!(sweeps_deferred > sweeps_empty);

    // Stopping the pull clears `active` and triggers `reap_deferred`, waking
    // the reaper without closing the stream.
    stop.store(true, Ordering::SeqCst);
    relay.wake(&legacy.stream);
    let pulled = h.join().unwrap().expect("stopped pull returned ok");
    assert!(pulled.frames.is_empty() && !pulled.closed);
    assert!(relay.has(&legacy.stream));

    // Explicit close of the 60 s legacy stream re-parks the reaper right away
    // instead of waiting 60 s.
    relay.close(&legacy.stream);
    assert!(
        relay.wait_reaper_parked(Duration::from_secs(5)),
        "closing last legacy stream should re-park reaper immediately"
    );
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.is_empty())
    });

    // Real idle-expiry path (no `next` or status wait racing the idle window):
    // opening a legacy stream wakes a parked reaper, expires on its deadline,
    // closes the termd subscriber, and re-parks.
    let short_relay = Relay::new(Limits {
        idle: Duration::from_millis(100),
        ..Limits::default()
    });
    assert!(short_relay.wait_reaper_parked(Duration::from_secs(5)));
    let short_legacy = short_relay.open("scr-reap", "t1", 0).unwrap();
    assert!(
        short_relay.wait_reaper_parked(Duration::from_secs(5)),
        "reaper should wake, reap on idle expiry, and re-park"
    );
    assert!(
        !short_relay.has(&short_legacy.stream),
        "idle legacy stream was not reaped"
    );
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "t1" && t.subscribers.is_empty())
    });
}
