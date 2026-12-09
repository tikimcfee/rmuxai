//! agent_termd::input's relay against a scratch termd: typing in order, once
//! per seq, key events in the program's modes, and taking the terminal with
//! its size put back after.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use agent_termd::input::{
    Item, Label, Limits, NO_LEASE, OWNED, Relay, Size, TakeOptions, TakeOutcome, UNSUPPORTED,
};
use agent_termd::testing::{TestClient, new_test_client, require};

fn label() -> Label {
    Label {
        agent: "worker".into(),
        from: "lead@laptop-2".into(),
    }
}

fn bytes(s: &str) -> Item {
    Item::Bytes(s.as_bytes().to_vec())
}

fn key(code: &str, key: &str, text: &str, mods: &[&str]) -> Item {
    Item::Key(g3d_wire::Key {
        code: code.into(),
        key: key.into(),
        text: text.into(),
        mods: mods.iter().map(|m| (*m).to_string()).collect(),
        ..Default::default()
    })
}

/// Waits up to 20s for the terminal's screen to satisfy `done`; returns it.
fn screen_until(c: &TestClient, id: &str, done: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let s = c.capture(id, 200).unwrap_or_default();
        if done(&s) {
            return s;
        }
        assert!(Instant::now() < deadline, "never came; the screen:\n{s}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The terminal as termd's `list` shows it.
fn term(ns: &str, id: &str) -> g3d_wire::TermInfo {
    let mut conn = g3d::Client::connect(&agent_termd::socket_path(ns), "input-test").unwrap();
    let list: g3d_wire::ListReply = conn.request(g3d_wire::Op::List).unwrap();
    list.terminals.into_iter().find(|t| t.id == id).unwrap()
}

fn size_of(ns: &str, id: &str) -> Size {
    let t = term(ns, id);
    Size {
        cols: t.cols,
        rows: t.rows,
    }
}

/// Waits for the shell in `id` to show a prompt, so what is typed next isn't
/// read before the shell is ready for it.
fn ready(c: &TestClient, id: &str) {
    c.send_keys(id, "printf 'ready-%s\\n' go").unwrap();
    c.send_special_key(id, "Enter").unwrap();
    screen_until(c, id, |s| s.contains("ready-go"));
}

// A key event reaches the program encoded for the terminal's modes, as a
// terminal's keyboard would send it: ArrowUp is ESC O A with application
// cursor keys (DECCKM) on, ESC [ A with it off.
#[test]
fn keys_are_encoded_for_the_programs_modes() {
    let _g = require();
    let c = new_test_client("in-keys");
    c.create_session("t1", &HashMap::new()).unwrap();
    ready(&c, "t1");
    let relay = Relay::default();
    let o = relay.open("in-keys", "t1", label()).unwrap();
    assert_eq!(o.session.len(), 32);
    assert!(o.handle > 0 && o.cols > 0 && o.rows > 0, "{o:?}");
    assert!(!o.instance.is_empty() && o.generation >= 1, "{o:?}");

    // A loop that shows each byte it reads, in hex.
    let reader = "while IFS= read -rsn1 c; do printf '<%02x>' \"'$c\"; done\r";
    let s = relay
        .send(
            &o.session,
            1,
            vec![bytes(&format!("printf '\\033[?1h'; {reader}"))],
        )
        .unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    std::thread::sleep(Duration::from_millis(300));
    let s = relay
        .send(&o.session, 2, vec![key("ArrowUp", "ArrowUp", "", &[])])
        .unwrap();
    assert_eq!((s.failed.as_ref(), s.written.as_slice()), (None, &[3][..]));
    screen_until(&c, "t1", |s| s.contains("<1b><4f><41>"));

    // Ctrl+C ends the loop (after it, bash drops what was typed ahead: wait
    // a moment); DECCKM off, and the same key is ESC [ A.
    let s = relay
        .send(&o.session, 3, vec![key("KeyC", "c", "c", &["Control"])])
        .unwrap();
    assert_eq!((s.failed.as_ref(), s.written.as_slice()), (None, &[1][..]));
    std::thread::sleep(Duration::from_millis(500));
    let s = relay
        .send(
            &o.session,
            4,
            vec![bytes(&format!(
                "printf '\\033[?1l'; printf 'off-%s\\n' now; {reader}"
            ))],
        )
        .unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    screen_until(&c, "t1", |s| s.contains("\noff-now"));
    relay
        .send(&o.session, 5, vec![key("ArrowUp", "ArrowUp", "", &[])])
        .unwrap();
    screen_until(&c, "t1", |s| s.contains("<1b><5b><41>"));
    relay.close(&o.session);
    assert!(relay.is_empty());
}

// A burst of bytes, key events and pastes, interleaved, reaches the program
// in the order sent. A batch sent again with the same seq is answered as
// before and typed once; an older seq is a duplicate too.
#[test]
fn a_burst_keeps_its_order_and_a_retry_types_once() {
    let _g = require();
    let c = new_test_client("in-order");
    c.create_session("t1", &HashMap::new()).unwrap();
    ready(&c, "t1");
    let relay = Relay::default();
    let o = relay.open("in-order", "t1", label()).unwrap();

    let burst = vec![
        bytes("echo o"),
        key("KeyN", "n", "n", &[]),
        Item::Paste {
            text: "e-$((".into(),
            allow_unsafe: false,
        },
        bytes("1+0))"),
        key("Enter", "Enter", "", &[]),
        Item::Paste {
            text: "echo two-$((1+1))".into(),
            allow_unsafe: false,
        },
        bytes("\r"),
        key("KeyE", "e", "e", &[]),
        bytes("cho three-$((1+2))\r"),
    ];
    let s = relay.send(&o.session, 7, burst).unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    assert_eq!(s.written.len(), 9);
    assert!(!s.duplicate);
    let screen = screen_until(&c, "t1", |s| s.contains("\nthree-3"));
    let at = |w: &str| {
        screen
            .find(&format!("\n{w}"))
            .unwrap_or_else(|| panic!("no {w}:\n{screen}"))
    };
    assert!(
        at("one-1") < at("two-2") && at("two-2") < at("three-3"),
        "{screen}"
    );

    let once = vec![bytes("echo once-$((40+2))\r")];
    let first = relay.send(&o.session, 8, once.clone()).unwrap();
    let again = relay.send(&o.session, 8, once.clone()).unwrap();
    assert!(again.duplicate && !first.duplicate);
    assert_eq!(again.written, first.written);
    let older = relay.send(&o.session, 7, once).unwrap();
    assert!(older.duplicate && older.written.is_empty());
    relay
        .send(&o.session, 9, vec![bytes("echo after-$((1+1))\r")])
        .unwrap();
    let screen = screen_until(&c, "t1", |s| s.contains("\nafter-2"));
    assert_eq!(screen.matches("\nonce-42").count(), 1, "{screen}");
}

// The first item termd refuses ends the batch: the answer names it, with
// termd's code, and the items after it aren't sent.
#[test]
fn a_refused_item_ends_the_batch() {
    let _g = require();
    let c = new_test_client("in-refuse");
    c.create_session("t1", &HashMap::new()).unwrap();
    ready(&c, "t1");
    let relay = Relay::default();
    let o = relay.open("in-refuse", "t1", label()).unwrap();
    let s = relay
        .send(
            &o.session,
            1,
            vec![
                bytes("echo first-$((1+1))\r"),
                key("KeyA", "a", "a", &["Bogus"]),
                bytes("echo third-$((1+2))\r"),
            ],
        )
        .unwrap();
    let f = s.failed.expect("the bad key wasn't refused");
    assert_eq!((f.item, f.code.as_str()), (1, "bad_request"), "{f:?}");
    assert_eq!(s.written.len(), 1);
    screen_until(&c, "t1", |s| s.contains("\nfirst-2"));
    std::thread::sleep(Duration::from_millis(300));
    let screen = c.capture("t1", 200).unwrap();
    assert!(
        !screen.contains("third"),
        "an item after the refusal was sent:\n{screen}"
    );

    // Too big a batch is refused whole.
    let big = vec![Item::Bytes(vec![b'x'; relay.limits().max_batch + 1])];
    let err = relay.send(&o.session, 2, big).unwrap_err();
    assert!(format!("{err:#}").contains("send it in parts"), "{err:#}");
}

// A take is refused over another owner, unless forced. The size from before
// the take comes back when the session releases the terminal, closes, or
// idles out; the terminal is left without an owner each time.
#[test]
fn take_puts_the_size_back_when_it_lets_go() {
    let _g = require();
    let c = new_test_client("in-take");
    c.create_session("t1", &HashMap::new()).unwrap();
    let before = size_of("in-take", "t1");
    let relay = Relay::default();
    let o = relay.open("in-take", "t1", label()).unwrap();

    // Someone else owns it: refused, then forced.
    let mut owner = g3d::Client::connect(&agent_termd::socket_path("in-take"), "owner").unwrap();
    let _: serde_json::Value = owner
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: "t1".into(),
            mode: g3d_wire::Mode::None,
            role: g3d_wire::Role::Own,
            history_rows: None,
            flow: Some(g3d_wire::Flow::Lossy),
            cols: None,
            rows: None,
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    let err = relay.take(&o.session, None, None, false).unwrap_err();
    assert!(format!("{err:#}").contains(OWNED), "{err:#}");
    assert!(!relay.owns(&o.session).unwrap());
    let got = relay.take(&o.session, Some(101), Some(31), true).unwrap();
    assert_eq!(
        got,
        Size {
            cols: 101,
            rows: 31
        }
    );
    assert!(relay.owns(&o.session).unwrap());
    assert_eq!(size_of("in-take", "t1"), got);
    drop(owner);

    let got = relay.resize(&o.session, 99, 29).unwrap();
    assert_eq!(got, Size { cols: 99, rows: 29 });
    assert_eq!(size_of("in-take", "t1"), got);
    // Released: the size from before the take, and no owner.
    assert_eq!(relay.release(&o.session).unwrap(), before);
    let t = term("in-take", "t1");
    assert_eq!(
        (
            Size {
                cols: t.cols,
                rows: t.rows
            },
            t.subscribers.own
        ),
        (before, 0)
    );
    let err = relay.resize(&o.session, 90, 20).unwrap_err();
    assert!(format!("{err:#}").contains("take it first"), "{err:#}");
    // Still typing after the release.
    assert_eq!(
        relay.send(&o.session, 1, vec![bytes(" ")]).unwrap().failed,
        None
    );

    // Closed while it owns the terminal.
    relay.take(&o.session, Some(90), Some(20), false).unwrap();
    assert_eq!(size_of("in-take", "t1"), Size { cols: 90, rows: 20 });
    relay.close(&o.session);
    let t = term("in-take", "t1");
    assert_eq!(
        (
            Size {
                cols: t.cols,
                rows: t.rows
            },
            t.subscribers.own
        ),
        (before, 0)
    );

    // Idled out while it owns the terminal. The reaper takes the session out
    // of the relay before it lets go of the terminal; the hook hears the close
    // once it has.
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let quick = Relay::with_hook(
        Limits {
            idle: Duration::from_millis(300),
            ..Limits::default()
        },
        Some(Box::new(move |c| {
            let _ = closed_tx.send(c.why.to_string());
        })),
    );
    let o = quick.open("in-take", "t1", label()).unwrap();
    quick.take(&o.session, Some(88), Some(22), false).unwrap();
    assert_eq!(size_of("in-take", "t1"), Size { cols: 88, rows: 22 });
    let why = closed_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("the idle session stayed");
    assert_eq!(why, "idle");
    assert!(quick.is_empty());
    let t = term("in-take", "t1");
    assert_eq!(
        (
            Size {
                cols: t.cols,
                rows: t.rows
            },
            t.subscribers.own
        ),
        (before, 0)
    );
    let err = quick.send(&o.session, 1, vec![]).unwrap_err();
    assert!(format!("{err:#}").contains("no input session"), "{err:#}");
}

// Another subscriber taking the terminal from the session ends its take:
// it puts no size back when it lets go, since the size is no longer its.
#[test]
fn a_take_taken_away_puts_nothing_back() {
    let _g = require();
    let c = new_test_client("in-lost");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::default();
    let o = relay.open("in-lost", "t1", label()).unwrap();
    relay.take(&o.session, Some(100), Some(30), false).unwrap();
    assert!(relay.send(&o.session, 1, vec![]).unwrap().owner);
    let mut other = g3d::Client::connect(&agent_termd::socket_path("in-lost"), "other").unwrap();
    let _: serde_json::Value = other
        .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
            id: "t1".into(),
            mode: g3d_wire::Mode::None,
            role: g3d_wire::Role::Own,
            history_rows: None,
            flow: Some(g3d_wire::Flow::Lossy),
            cols: Some(70),
            rows: Some(20),
            if_vacant: None,
            transient: None,
            lease: None,
            viewport: None,
            state_events: None,
            suspended: None,
            last_created_at: None,
        }))
        .unwrap();
    // The next batch's answer says so, as does owns.
    assert!(!relay.send(&o.session, 2, vec![]).unwrap().owner);
    assert!(!relay.owns(&o.session).unwrap());
    relay.close(&o.session);
    assert_eq!(size_of("in-lost", "t1"), Size { cols: 70, rows: 20 });
    assert_eq!(term("in-lost", "t1").subscribers.own, 1);
}

// A forced take that displaces another of the relay's sessions keeps that
// one's size from before: when the last of the chain lets go, the first
// size comes back, not the one the displaced take set.
#[test]
fn chained_forced_takes_put_back_the_first_size() {
    let _g = require();
    let c = new_test_client("in-chain");
    c.create_session("t1", &HashMap::new()).unwrap();
    let before = size_of("in-chain", "t1");
    let relay = Relay::default();
    let a = relay.open("in-chain", "t1", label()).unwrap();
    let b = relay.open("in-chain", "t1", label()).unwrap();
    relay.take(&a.session, Some(100), Some(30), false).unwrap();
    let err = relay
        .take(&b.session, Some(90), Some(20), false)
        .unwrap_err();
    assert!(format!("{err:#}").contains(OWNED), "{err:#}");
    relay.take(&b.session, Some(90), Some(20), true).unwrap();
    assert!(!relay.owns(&a.session).unwrap());
    relay.close(&a.session);
    assert_eq!(size_of("in-chain", "t1"), Size { cols: 90, rows: 20 });
    relay.close(&b.session);
    let t = term("in-chain", "t1");
    assert_eq!(
        (
            Size {
                cols: t.cols,
                rows: t.rows
            },
            t.subscribers.own
        ),
        (before, 0)
    );
}

// At most max_sessions at once; a closed one makes room. An unknown
// terminal is refused.
#[test]
fn refuses_a_session_past_its_most() {
    let _g = require();
    let c = new_test_client("in-cap");
    c.create_session("t1", &HashMap::new()).unwrap();
    let relay = Relay::new(Limits {
        max_sessions: 2,
        ..Limits::default()
    });
    let a = relay.open("in-cap", "t1", label()).unwrap();
    relay.open("in-cap", "t1", label()).unwrap();
    let err = relay.open("in-cap", "t1", label()).unwrap_err();
    assert!(
        format!("{err:#}").contains("already serves 2 input sessions"),
        "{err:#}"
    );
    relay.close(&a.session);
    relay.open("in-cap", "t1", label()).unwrap();
    let err = Relay::default()
        .open("in-cap", "nope", label())
        .unwrap_err();
    assert!(format!("{err:#}").contains("not found"), "{err:#}");
}

// The hook hears each session that closes: who opened it, for which agent,
// and why it closed.
#[test]
fn the_hook_hears_each_close() {
    let _g = require();
    let c = new_test_client("in-hook");
    c.create_session("t1", &HashMap::new()).unwrap();
    let heard = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let h = std::sync::Arc::clone(&heard);
    let relay = Relay::with_hook(
        Limits {
            idle: Duration::from_millis(300),
            ..Limits::default()
        },
        Some(Box::new(move |c| {
            h.lock().unwrap().push((c.label.clone(), c.why.to_string()));
        })),
    );
    let a = relay.open("in-hook", "t1", label()).unwrap();
    relay.open("in-hook", "t1", label()).unwrap();
    relay.close(&a.session);
    let deadline = Instant::now() + Duration::from_secs(5);
    while heard.lock().unwrap().len() < 2 {
        assert!(Instant::now() < deadline, "{:?}", heard.lock().unwrap());
        std::thread::sleep(Duration::from_millis(50));
    }
    let heard = heard.lock().unwrap();
    assert_eq!(heard[0], (label(), "closed".to_string()));
    assert_eq!(heard[1], (label(), "idle".to_string()));
}

/// Whether the scratch termd in `ns` advertises 1.9 ownership features.
fn daemon_has_1_9(ns: &str) -> bool {
    let conn = g3d::Client::connect(&agent_termd::socket_path(ns), "probe-1-9").unwrap();
    conn.welcome.features.iter().any(|f| f == "transient_take")
}

/// Fetches termd's `status` JSON document for `ns` after an owner-thread
/// barrier (`Op::Capture` on `terminal`).
///
/// Workaround for a g3d-termd ordering bug (`g3d-termd/src/owner.rs`:
/// `Owner::handle` calls `publish_subs()` into `stats.slow` AFTER `handle_op`
/// has already sent `REPLY ok:true` for `Subscribe` and `Viewport`): sending
/// `Op::Capture` on `terminal` queues behind the prior op on the terminal's
/// single-threaded owner FIFO, so once `Capture` replies, `publish_subs()`
/// for every earlier op on `terminal` is guaranteed to have completed before
/// `Op::Status` reads `stats.slow`.
fn daemon_status(ns: &str, terminal: &str) -> serde_json::Value {
    let mut conn = g3d::Client::connect(&agent_termd::socket_path(ns), "status-check").unwrap();
    let _: serde_json::Value = conn
        .request(g3d_wire::Op::Capture(g3d_wire::Capture {
            id: terminal.to_owned(),
            format: Some(g3d_wire::CaptureFormat::Plain),
            history_rows: Some(0),
            unwrap: None,
        }))
        .unwrap();
    conn.request(g3d_wire::Op::Status).unwrap()
}

// termd's engine restarting drops the session's connection; the next use
// subscribes again, and typing goes on. On 1.9, a transient lease ends and
// restores at the upgrade cut (and `generation` increments); on 1.8 the legacy
// retake heuristic keeps ownership when nothing else changed.
#[test]
fn rides_a_termd_restart() {
    let _g = require();
    let c = new_test_client("in-up");
    c.create_session("t1", &HashMap::new()).unwrap();
    ready(&c, "t1");
    let before = size_of("in-up", "t1");
    let is_1_9 = daemon_has_1_9("in-up");
    let relay = Relay::default();
    let o = relay.open("in-up", "t1", label()).unwrap();
    relay.take(&o.session, Some(95), Some(25), false).unwrap();

    let mut conn = g3d::Client::connect(&agent_termd::socket_path("in-up"), "upgrader").unwrap();
    let _: serde_json::Value = conn
        .request(g3d_wire::Op::Upgrade(g3d_wire::Upgrade {
            binary: None,
            holder: None,
        }))
        .unwrap();
    drop(conn);
    std::thread::sleep(Duration::from_millis(300));

    let s = relay
        .send(&o.session, 1, vec![bytes("echo after-$((2+2))\r")])
        .unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    screen_until(&c, "t1", |s| s.contains("\nafter-4"));
    if is_1_9 {
        // 1.9: transient lease was restored and dropped at the upgrade cut;
        // `generation` bumped and no old lease token is reused.
        assert!(
            !s.owner,
            "expected transient lease ended on 1.9 upgrade: {s:?}"
        );
        assert!(!relay.owns(&o.session).unwrap());
        assert!(
            s.generation > o.generation,
            "expected generation bump: before={} after={}",
            o.generation,
            s.generation
        );
        assert_eq!(s.role_reason.as_deref(), Some("upgrade"));
        assert_eq!(size_of("in-up", "t1"), before);
    } else {
        // 1.8: legacy retake heuristic keeps ownership when nobody took it.
        assert!(relay.owns(&o.session).unwrap());
    }
}

// Covers 1.9 protocol features (and 1.8 fallback):
// - `HELLO.client` names (`rmuxai-input/<device>`, `rmuxai-screen/<device>`)
// - atomic `take { if_vacant, transient, lease }` returning `OwnerInfo` without resize
// - durable owner displaced by transient lease, reinstated on `release` (and able to `resize`)
// - `release { restore }` explicit restore dimensions
// - transient close stashes `last_lease`, recalled on a new session with the same token
// - `viewport` recorded in `status` on 1.9, refused `unsupported` on 1.8
#[test]
fn protocol_1_9_take_release_viewport_recall_and_client_names() {
    let _g = require();
    let c = new_test_client("in-19");
    c.create_session("t1", &HashMap::new()).unwrap();
    let before = size_of("in-19", "t1");
    let is_1_9 = daemon_has_1_9("in-19");

    let relay = Relay::default();
    let a = relay
        .open_with_options(
            "in-19",
            "t1",
            label(),
            "workstation",
            Some(Size {
                cols: 120,
                rows: 36,
            }),
            true,
        )
        .unwrap();
    let b = relay
        .open_with_options("in-19", "t1", label(), "laptop-2", None, true)
        .unwrap();
    let screen_relay = agent_termd::screen::Relay::default();
    let sc = screen_relay.open_for("in-19", "t1", 0, "laptop-2").unwrap();

    // Verify parameterized `HELLO.client` names in termd's `status` output.
    let st = daemon_status("in-19", "t1");
    let st_text = st.to_string();
    assert!(
        st_text.contains("rmuxai-input/workstation"),
        "missing rmuxai-input/workstation in status: {st_text}"
    );
    assert!(
        st_text.contains("rmuxai-input/laptop-2"),
        "missing rmuxai-input/laptop-2 in status: {st_text}"
    );
    assert!(
        st_text.contains("rmuxai-screen/laptop-2"),
        "missing rmuxai-screen/laptop-2 in status: {st_text}"
    );
    screen_relay.close(&sc.stream);

    // Viewport: succeeds on 1.9, returns `unsupported` on 1.8.
    let vp_res = relay.viewport(&b.session, 132, 40);
    if is_1_9 {
        vp_res.expect("viewport on 1.9");
        let st_vp = daemon_status("in-19", "t1");
        let subs = st_vp["status"]["terminals"][0]["subscribers"]
            .as_array()
            .unwrap_or_else(|| panic!("missing subscribers in status: {st_vp}"));
        let b_sub = subs
            .iter()
            .find(|s| s["client"].as_str() == Some("rmuxai-input/laptop-2"))
            .unwrap_or_else(|| panic!("missing rmuxai-input/laptop-2 in status: {st_vp}"));
        assert_eq!(b_sub["viewport"]["cols"].as_u64(), Some(132), "{st_vp}");
        assert_eq!(b_sub["viewport"]["rows"].as_u64(), Some(40), "{st_vp}");
    } else {
        let err = vp_res.unwrap_err();
        assert!(format!("{err:#}").contains(UNSUPPORTED), "{err:#}");
    }

    // Durable take by `a` at 104x32.
    let TakeOutcome::Taken(ta) = relay
        .take_with(
            &a.session,
            TakeOptions {
                cols: Some(104),
                rows: Some(32),
                if_vacant: true,
                transient: false,
                lease: None,
                recall: false,
            },
        )
        .unwrap()
    else {
        panic!("expected a to take durably");
    };
    assert_eq!((ta.cols, ta.rows), (104, 32));
    if is_1_9 {
        assert_eq!(ta.transient, Some(false));
        assert!(ta.generation >= 1);
        assert_eq!(ta.lease, None);
        assert!(a.conn > 0 && b.conn > 0 && a.conn != b.conn);
        assert!(a.owner_seq >= 1);
        assert_eq!(ta.conn, a.conn);
        assert!(ta.owner_seq > a.owner_seq);
    }

    // `b` asks `if_vacant: true`: refused with `Owned` (and structured `OwnerInfo` on 1.9)
    // WITHOUT resizing the PTY!
    let TakeOutcome::Owned { owner, .. } = relay
        .take_with(
            &b.session,
            TakeOptions {
                cols: Some(77),
                rows: Some(19),
                if_vacant: true,
                transient: true,
                lease: None,
                recall: false,
            },
        )
        .unwrap()
    else {
        panic!("expected Owned refusal");
    };
    assert_eq!(
        size_of("in-19", "t1"),
        Size {
            cols: 104,
            rows: 32
        },
        "refused if_vacant take must not resize PTY"
    );
    if is_1_9 {
        let info = owner.expect("1.9 owned error carries OwnerInfo");
        assert_eq!(info.client, "rmuxai-input/workstation");
        assert!(!info.transient);
    }

    // `b` takes a transient lease displacing `a` (`if_vacant: false, transient: true`).
    let TakeOutcome::Taken(tb) = relay
        .take_with(
            &b.session,
            TakeOptions {
                cols: Some(90),
                rows: Some(26),
                if_vacant: false,
                transient: true,
                lease: None,
                recall: false,
            },
        )
        .unwrap()
    else {
        panic!("expected transient take to succeed");
    };
    assert_eq!((tb.cols, tb.rows), (90, 26));
    assert_eq!(size_of("in-19", "t1"), Size { cols: 90, rows: 26 });

    if is_1_9 {
        let lease_token = tb.lease.clone().expect("1.9 transient take returns lease");
        assert_eq!(tb.transient, Some(true));
        assert!(tb.generation >= 1);

        // `b` closes without explicit release -> termd restores `pre_lease_size` (104x32),
        // reinstates `prior_owner` (`a`), and stashes `last_lease` for recall!
        relay.close(&b.session);
        assert_eq!(
            size_of("in-19", "t1"),
            Size {
                cols: 104,
                rows: 32
            }
        );
        // `a` was reinstated: `owns` sees `Event::Role { Own }` via `settle`, and
        // `a` can resize immediately!
        assert!(relay.owns(&a.session).unwrap());

        // New session `b2` recalls `b`'s transient lease with `recall: true`
        // + `if_vacant: true` EVEN THOUGH `a` (the prior_owner) currently owns it!
        let b2 = relay
            .open_with_options("in-19", "t1", label(), "laptop-2", None, true)
            .unwrap();
        let TakeOutcome::Taken(tb2) = relay
            .take_with(
                &b2.session,
                TakeOptions {
                    cols: Some(90),
                    rows: Some(26),
                    if_vacant: true,
                    transient: true,
                    lease: Some(lease_token.clone()),
                    recall: true,
                },
            )
            .unwrap()
        else {
            panic!("expected same-generation lease recall to succeed over prior_owner");
        };
        assert_eq!(
            tb2.lease.as_deref(),
            Some(lease_token.as_str()),
            "recall keeps the exact lease token"
        );
        assert_eq!(size_of("in-19", "t1"), Size { cols: 90, rows: 26 });

        // `b2` releases with explicit `restore` (110x34), reinstating `a`!
        let rel = relay
            .release_with(
                &b2.session,
                Some(Size {
                    cols: 110,
                    rows: 34,
                }),
            )
            .unwrap();
        assert_eq!((rel.cols, rel.rows), (110, 34));
        assert_eq!(rel.conn, b2.conn);
        assert!(rel.owner_seq > tb2.owner_seq);
        assert_eq!(
            size_of("in-19", "t1"),
            Size {
                cols: 110,
                rows: 34
            }
        );
        assert!(relay.owns(&a.session).unwrap());
        let resized = relay.resize_with(&a.session, 112, 35).unwrap();
        assert_eq!((resized.cols, resized.rows), (112, 35));
        assert_eq!(resized.conn, a.conn);
        assert!(resized.owner_seq >= rel.owner_seq);
        let sent_a = relay.send(&a.session, 1, vec![]).unwrap();
        assert_eq!(sent_a.conn, a.conn);
        assert!(sent_a.owner_seq >= resized.owner_seq);
        relay.close(&b2.session);

        // Durable owner `a` closing does NOT restore `before` size!
        relay.close(&a.session);
        assert_eq!(
            size_of("in-19", "t1"),
            Size {
                cols: 112,
                rows: 35
            }
        );

        // Recall-only take with the invalidated lease token on a now-vacant
        // terminal refuses `no_lease` without resizing or taking ownership.
        let b3 = relay
            .open_with_options("in-19", "t1", label(), "laptop-2", None, true)
            .unwrap();
        let err = relay
            .take_with(
                &b3.session,
                TakeOptions {
                    cols: Some(90),
                    rows: Some(26),
                    if_vacant: true,
                    transient: true,
                    lease: Some(lease_token),
                    recall: true,
                },
            )
            .unwrap_err();
        assert!(format!("{err:#}").contains(NO_LEASE), "{err:#}");
        assert_eq!(
            size_of("in-19", "t1"),
            Size {
                cols: 112,
                rows: 35
            },
            "refused recall-only take must not resize PTY"
        );
        assert!(!relay.owns(&b3.session).unwrap());
        let bad_recall = relay
            .take_with(
                &b3.session,
                TakeOptions {
                    cols: None,
                    rows: None,
                    if_vacant: true,
                    transient: true,
                    lease: None,
                    recall: true,
                },
            )
            .unwrap_err();
        assert!(
            format!("{bad_recall:#}").contains("recall requires transient: true and lease"),
            "{bad_recall:#}"
        );
        relay.close(&b3.session);
    } else {
        // On 1.8, release restores pre-take size cleanly, and recall-only take
        // refuses `unsupported` without touching size or ownership.
        let rel = relay
            .release_with(
                &b.session,
                Some(Size {
                    cols: 104,
                    rows: 32,
                }),
            )
            .unwrap();
        assert_eq!((rel.cols, rel.rows), (104, 32));
        let err = relay
            .take_with(
                &b.session,
                TakeOptions {
                    cols: Some(77),
                    rows: Some(19),
                    if_vacant: true,
                    transient: true,
                    lease: Some("stale-tok".into()),
                    recall: true,
                },
            )
            .unwrap_err();
        assert!(format!("{err:#}").contains(UNSUPPORTED), "{err:#}");
        assert_eq!(
            size_of("in-19", "t1"),
            Size {
                cols: 104,
                rows: 32
            }
        );
        assert!(!relay.owns(&b.session).unwrap());
        relay.close(&b.session);
        relay.close(&a.session);
        let _ = before;
    }
}

// Mouse items reach the program encoded in SGR mouse format when the program
// enables mouse tracking, and non-finite coordinates are refused.
#[test]
fn mouse_items_reach_program_and_reject_non_finite() {
    let _g = require();
    let c = new_test_client("in-mouse");
    c.create_session("t1", &HashMap::new()).unwrap();
    ready(&c, "t1");
    assert_eq!(Limits::default().max_sessions, 48);
    let relay = Relay::default();
    let o = relay.open_watched("in-mouse", "t1", label()).unwrap();
    assert!(!o.instance.is_empty() && o.generation >= 1);

    // Enable basic + SGR mouse reporting and echo received bytes in hex.
    let reader = "while IFS= read -rsn1 c; do printf '<%02x>' \"'$c\"; done\r";
    let s = relay
        .send(
            &o.session,
            1,
            vec![bytes(&format!(
                "printf '\\033[?1000h\\033[?1006h'; printf 'mouse-%s\\n' ready; {reader}"
            ))],
        )
        .unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    screen_until(&c, "t1", |s| s.contains("\nmouse-ready"));

    let s = relay
        .send(
            &o.session,
            2,
            vec![Item::Mouse(g3d_wire::Mouse {
                handle: 0,
                action: g3d_wire::MouseAction::Press,
                button: g3d_wire::MouseButton::Left,
                col: 5.0,
                row: 3.0,
                mods: Vec::new(),
            })],
        )
        .unwrap();
    assert_eq!(s.failed, None, "{s:?}");
    assert_eq!(s.written.len(), 1);
    assert!(s.written[0] > 0, "expected mouse bytes written: {s:?}");
    // SGR mouse press at (col=5, row=3) -> 1-based ESC [ < 0 ; 6 ; 4 M
    // Hex of "\x1b[<0;6;4M": <1b><5b><3c><30><3b><36><3b><34><4d>
    screen_until(&c, "t1", |s| {
        s.contains("<1b><5b><3c><30><3b><36><3b><34><4d>")
    });

    // Non-finite coordinates are refused cleanly.
    let s_bad = relay
        .send(
            &o.session,
            3,
            vec![Item::Mouse(g3d_wire::Mouse {
                handle: 0,
                action: g3d_wire::MouseAction::Move,
                button: g3d_wire::MouseButton::None,
                col: f64::NAN,
                row: 1.0,
                mods: Vec::new(),
            })],
        )
        .unwrap();
    let f = s_bad.failed.expect("NaN mouse col should fail");
    assert_eq!(f.code, "bad_request");

    relay.close(&o.session);
}

// Watched input sessions skip the idle reaper while legacy ones still reap on idle.
#[test]
fn watched_input_skips_idle_reaper() {
    let _g = require();
    let c = new_test_client("in-watch");
    c.create_session("t1", &HashMap::new()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let relay = Relay::with_hook(
        Limits {
            idle: Duration::from_secs(60),
            ..Limits::default()
        },
        Some(Box::new(move |ev| {
            let _ = tx.send(ev.why.to_string());
        })),
    );
    let legacy = relay.open("in-watch", "t1", label()).unwrap();
    let watched = relay.open_watched("in-watch", "t1", label()).unwrap();

    // Deterministically age BOTH sessions past `idle` and run one reaper sweep:
    // only the legacy session is reaped; the watched session stays open.
    relay.backdate_last_use(&legacy.session, Duration::from_secs(61));
    relay.backdate_last_use(&watched.session, Duration::from_secs(61));
    assert_eq!(relay.reap_now(), 1);
    let why = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("legacy close hook never fired");
    assert_eq!(why, "idle");
    assert!(!relay.has(&legacy.session));
    assert!(relay.has(&watched.session));

    // Watched session still accepts input and closes with the caller-supplied reason.
    assert_eq!(
        relay
            .send(&watched.session, 1, vec![bytes(" ")])
            .unwrap()
            .failed,
        None
    );
    relay.close_with_reason(&watched.session, "viewer disconnected");
    let why2 = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("close hook never fired");
    assert_eq!(why2, "viewer disconnected");
    assert!(relay.is_empty());
}

// input-reaper parks on cv.wait() with zero sweeps when only watched sessions
// exist, wakes when a legacy session opens, reaps it at expiry, and re-parks
// immediately when no legacy sessions remain.
#[test]
fn reaper_parks_without_legacy_sessions_and_wakes_for_legacy() {
    let _g = require();
    let c = new_test_client("in-reap");
    c.create_session("t1", &HashMap::new()).unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    let relay = Relay::with_hook(
        Limits {
            idle: Duration::from_millis(100),
            ..Limits::default()
        },
        Some(Box::new(move |ev| {
            let _ = tx.send(ev.why.to_string());
        })),
    );
    assert!(
        relay.wait_reaper_parked(Duration::from_secs(5)),
        "reaper should park immediately when empty"
    );
    let sweeps_empty = relay.reaper_sweeps();

    // Watched sessions never wake the reaper.
    let watched = relay.open_watched("in-reap", "t1", label()).unwrap();
    assert_eq!(
        relay
            .send(&watched.session, 1, vec![bytes(" ")])
            .unwrap()
            .failed,
        None
    );
    relay.close(&watched.session);
    assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), "closed");
    assert_eq!(
        relay.reaper_sweeps(),
        sweeps_empty,
        "watched sessions must not wake input-reaper"
    );
    assert!(relay.wait_reaper_parked(Duration::from_secs(5)));

    // Opening a legacy session wakes the parked reaper and reaps on expiry.
    let legacy = relay.open("in-reap", "t1", label()).unwrap();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5))
            .expect("legacy session was not reaped"),
        "idle"
    );
    assert!(!relay.has(&legacy.session));
    assert!(
        relay.wait_reaper_parked(Duration::from_secs(5)),
        "reaper should re-park after reaping last legacy session"
    );
    assert!(relay.reaper_sweeps() > sweeps_empty);

    // Explicit close of a long-idle legacy session re-parks right away.
    let long_relay = Relay::new(Limits {
        idle: Duration::from_secs(60),
        ..Limits::default()
    });
    assert!(long_relay.wait_reaper_parked(Duration::from_secs(5)));
    let s = long_relay.open("in-reap", "t1", label()).unwrap();
    long_relay.close(&s.session);
    assert!(
        long_relay.wait_reaper_parked(Duration::from_secs(5)),
        "closing last legacy session should re-park reaper immediately"
    );
}
