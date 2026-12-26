//! Go tests/service/submit_test.go (claudeTerminal is in common.rs).

use std::time::{Duration, Instant};

use agent_service::*;
use agent_store::{MESSAGE_STATUS_PENDING, Message, Time};

use crate::common::*;

// A message typed while Claude is busy reached it in one read with its
// Enter, which became a newline: the message sat in the input box until a
// person pressed Enter. Send now waits for the box to show the text before
// pressing Enter.
#[test]
fn test_submit_waits_for_the_box_to_show_the_text() {
    for msg in [
        "[from lead@hub] run the tests".to_string(),
        "[from lead@hub] Screenshot:\n/tmp/shot.png\nlook at it".to_string(),
        format!("[from lead@hub] {}", "a long line ".repeat(40)),
    ] {
        // Without looking, as before: the stall merges text and Enter.
        let term = ClaudeTerminal::new(|s| s.stalled = Duration::from_millis(150));
        let ce = setup_claude_terminal(&term, Duration::ZERO);
        ce.svc.send_unchecked(&bg(), "worker", &msg).unwrap();
        term.capture_now();
        term.end_stall();
        term.capture_now();
        let (_, submitted, boxed) = term.state();
        assert!(
            submitted.is_empty() && !boxed.is_empty(),
            "the fake should reproduce the bug: submitted {submitted:?}, box {boxed:?}"
        );

        let term = ClaudeTerminal::new(|s| s.stalled = Duration::from_millis(150));
        let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
        ce.svc
            .send_unchecked(&bg(), "worker", &msg)
            .unwrap_or_else(|e| panic!("{msg:?}: {e:#}"));
        let (enters, submitted, boxed) = term.state();
        assert!(
            submitted.len() == 1 && boxed.is_empty() && enters == 1,
            "{msg:?}: submitted {submitted:?} with {enters} Enters, box {boxed:?}; want it submitted with one"
        );
        if !msg.starts_with("[from lead@hub] Screenshot") {
            assert!(
                !submitted[0].contains('\n'),
                "{msg:?}: submitted with a newline: {:?}",
                submitted[0]
            );
        }
    }
}

// A message over 1022 bytes typed into Claude on macOS reached it in two
// reads, and Claude kept only the second: an agent got the last 44 bytes
// of a 1066-byte message, and the tail of a --now message (friction #36,
// #37). Messages are pasted with paste brackets now, which make the pieces
// one paste.
fn assert_long_message_arrives_whole(size: usize, strange: bool) {
    let msg = format!(
        "[from lead@hub] the instructions come first. {}",
        "x".repeat(size)
    );
    // checked, and typed without checking
    let term = ClaudeTerminal::new(|s| s.strange = strange);
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    if strange {
        turn_started(&ce.store, "worker");
    }
    ce.svc
        .send(
            &bg(),
            "worker",
            &msg,
            SendOptions {
                now: true,
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("{} bytes: {e:#}", msg.len()));
    let (_, submitted, _) = term.state();
    assert!(
        submitted.len() == 1 && submitted[0] == msg,
        "{} bytes (unchecked {strange}): Claude got {} bytes; want the whole message",
        msg.len(),
        submitted.first().map_or(0, |s| s.len())
    );
}

#[test]
fn test_submit_long_message_past_pty_queue_checked_arrives_whole() {
    assert_long_message_arrives_whole(PTY_QUEUE + 44, false);
}

#[test]
fn test_submit_long_message_past_pty_queue_unchecked_arrives_whole() {
    assert_long_message_arrives_whole(PTY_QUEUE + 44, true);
}

#[test]
fn test_submit_long_message_5000_checked_arrives_whole() {
    assert_long_message_arrives_whole(5000, false);
}

#[test]
fn test_submit_long_message_5000_unchecked_arrives_whole() {
    assert_long_message_arrives_whole(5000, true);
}

// The same over the bus, as the reports came: a --now message to a busy
// agent (#36), and a message to an agent whose turn had stopped with
// background work running, which send types in at once (#37).
#[test]
fn test_submit_long_message_over_the_bus_arrives_whole() {
    let msg = format!(
        "[from lead@hub] the instructions come first. {}",
        "y".repeat(1100)
    );
    for (name, now, ev) in [
        ("--now while it works", true, "PreToolUse"),
        ("held, its turn over but for background work", false, "Stop"),
    ] {
        // The sender is on "hub": its bus verifies that as the tag's host.
        let bus = crate::require_bus!("hub");
        let term = ClaudeTerminal::new(|_| {});
        let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
        ce.set_state(STATE_KEY_SPAWN_ID, "s1");
        ce.svc
            .report(
                "worker",
                StatusReport {
                    status: AGENT_STATUS_PROCESSING,
                    event: ev.into(),
                    ..Default::default()
                },
            )
            .unwrap();
        term.set_on_submit(prompt_submit_hook(&ce.svc, "s1"));
        let (_server, client) = serve(&bus, &ce.svc, "h1", agent_bus::DEFAULT_REMOTE_OPS);

        let resp = client
            .send_message(
                &bg(),
                &agent_bus::AgentRef::new("worker", "h1"),
                agent_bus::SendRequest {
                    message: msg.clone(),
                    now,
                    ..Default::default()
                },
            )
            .unwrap_or_else(|e| panic!("{name}: SendMessage: {e:#}"));
        assert!(
            resp.typed == 1,
            "{name}: SendMessage = {resp:?}; want it typed"
        );
        // Its hook reaches it, so the message goes as a short line, its
        // whole text handed over by the hook (see handover_test.rs).
        let got = term.got();
        assert!(
            got.len() == 1 && got[0].ends_with(&format!("\n\n{msg}")),
            "{name}: Claude got {got:?}; want the whole message"
        );
    }
}

// Claude stalled longer than send waits for the text: the text and Enter
// arrive together, and the next Enter is eaten. Send keeps pressing Enter
// while the box shows the message.
#[test]
fn test_submit_presses_enter_until_the_box_empties() {
    // The stall outlasts send's wait for the text (1 s), and ends early enough in the wait after
    // the first Enter for the box to be seen settled (SUBMIT_QUIET and a poll or two) before
    // that wait ends: on a loaded macOS a 50 ms poll takes 120 ms, so this test has its own wait,
    // longer than SUBMIT_TEST_WAIT, for both.
    let term = ClaudeTerminal::new(|s| s.stalled = Duration::from_millis(1500));
    let ce = setup_claude_terminal(&term, Duration::from_secs(1));
    ce.svc
        .send_unchecked(&bg(), "worker", "[from lead@hub] run the tests")
        .unwrap();
    let (enters, submitted, boxed) = term.state();
    assert!(
        submitted.len() == 1 && boxed.is_empty(),
        "submitted {submitted:?}, box {boxed:?}; want submitted"
    );
    assert_eq!(enters, 3, "Enters; want 3 (one a newline, one eaten)");
    assert!(
        ce.svc.unsubmitted("worker").is_none(),
        "Unsubmitted after it was submitted"
    );
}

// When no Enter submits the message, send says so, and so do status and
// the next send, until the box empties.
#[test]
fn test_submit_says_when_the_message_sits_in_the_box() {
    let term = ClaudeTerminal::new(|s| s.deaf_enter = true);
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    let err = ce
        .svc
        .send_unchecked(&bg(), "worker", "[from lead@hub] run the tests")
        .unwrap_err();
    assert!(
        err.downcast_ref::<UnsubmittedError>().is_some(),
        "err {err:#}; want UnsubmittedError"
    );
    let s = err.to_string();
    assert!(
        s.contains("agent keys test-worker --key Enter") && s.contains("don't send it again"),
        "error doesn't say what to do: {s}"
    );
    assert_eq!(term.state().0, 3, "Enters; want 3");
    let (at, session) = ce.svc.unsubmitted("worker").expect("Unsubmitted");
    assert!(
        session == "test-worker" && Time::now().unix_nano() - at.unix_nano() < 60_000_000_000,
        "Unsubmitted = {session:?}; want it, just now"
    );
    let why = ce.svc.input_blocked("worker");
    assert!(
        why.contains("wasn't submitted"),
        "InputBlocked = {why:?}; want it to name the unsubmitted message"
    );

    // A person presses Enter.
    term.set(|s| s.deaf_enter = false);
    agent_termd::Ops::send_special_key(term.as_ref(), "", "Enter").unwrap();
    assert!(
        ce.svc.unsubmitted("worker").is_none(),
        "Unsubmitted after the box emptied"
    );
    assert_eq!(
        ce.svc.input_blocked("worker"),
        "",
        "InputBlocked after the box emptied"
    );
}

// An Enter that brings up a dialog (or anything that hides the box) ends
// the checking: another Enter would answer the dialog.
#[test]
fn test_submit_no_enter_once_the_box_is_gone() {
    let term = ClaudeTerminal::new(|s| {
        s.deaf_enter = true;
        s.dialog_on = 1;
    });
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    ce.svc
        .send_unchecked(&bg(), "worker", "[from lead@hub] run the tests")
        .unwrap_or_else(|e| panic!("err {e:#}; want none (it can't tell)"));
    assert_eq!(term.state().0, 1, "Enters; want 1");
}

// Held messages typed in but not submitted sit in the input box: they
// aren't held again, which would deliver them twice.
#[test]
fn test_submit_unsubmitted_held_messages_stay_delivered() {
    let term = ClaudeTerminal::new(|s| s.deaf_enter = true);
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    ce.set_state(STATE_KEY_SPAWN_ID, "s1");
    ce.store
        .create_message(&mut Message {
            sender_id: "lead".into(),
            receiver_id: "worker".into(),
            content: "[from lead@hub] run the tests".into(),
            status: MESSAGE_STATUS_PENDING,
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    ce.svc
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_IDLE,
                event: "Notification".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (n, err) = ce
        .svc
        .deliver_held(&bg(), "worker", &DeliverOptions::default());
    assert!(
        n == 1
            && err
                .as_ref()
                .is_err_and(|e| e.downcast_ref::<UnsubmittedError>().is_some()),
        "DeliverHeld = {n}, {err:?}; want 1, UnsubmittedError"
    );
    assert_eq!(ce.svc.held_count("worker"), 0, "held after typing");
}

// When the input box can't be read before typing, send still types the
// message and presses Enter, but says it couldn't check, and status shows
// that until a turn starts: a box that goes unrecognized (as a named
// session's once did) mustn't fail quietly.
#[test]
fn test_submit_says_when_it_cannot_check() {
    let term = ClaudeTerminal::new(|s| s.strange = true);
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    turn_started(&ce.store, "worker"); // it isn't starting up: no wait for the box
    let res = ce
        .svc
        .send(
            &bg(),
            "worker",
            "[from lead@hub] run the tests",
            SendOptions {
                now: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(res.typed, 1);
    assert!(
        res.unchecked.contains("input box isn't on screen"),
        "Unchecked = {:?}; want why it couldn't check",
        res.unchecked
    );
    let (enters, submitted, _) = term.state();
    assert!(
        enters == 1 && submitted.len() == 1,
        "{enters} Enters, submitted {submitted:?}; want typed and Enter pressed once, as before"
    );
    let (why, at) = ce.svc.unchecked("worker").expect("Unchecked recorded");
    assert!(
        why == res.unchecked && Time::now().unix_nano() - at.unix_nano() < 60_000_000_000,
        "Unchecked = {why:?}"
    );

    // A turn that starts after it shows the message was taken. Backdate
    // `_unchecked` so the turn's timestamp is deterministically after the send's.
    let mut unchecked_entry = ce
        .store
        .get_state("worker", STATE_KEY_UNCHECKED)
        .unwrap()
        .expect("_unchecked recorded");
    unchecked_entry.updated_at = Time::now() - jiff::SignedDuration::from_secs(1);
    ce.store.set_state(&unchecked_entry).unwrap();
    ce.svc
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_PROCESSING,
                event: "UserPromptSubmit".into(),
                clear_result: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        ce.svc.unchecked("worker").is_none(),
        "Unchecked after a turn started; want none"
    );

    // A message it could check clears the record.
    term.set(|s| s.strange = false);
    ce.svc
        .send_unchecked(&bg(), "worker", "[from lead@hub] again")
        .unwrap();
    assert!(
        ce.store
            .get_state("worker", STATE_KEY_UNCHECKED)
            .unwrap()
            .is_none(),
        "{STATE_KEY_UNCHECKED} after a checked message; want it deleted"
    );
}

// A send right after spawn, to a Claude that hadn't drawn its input box
// yet, was typed in without checking: the text and its Enter waited in the
// terminal until Claude read them together, as a paste, and the message sat
// in the box unsent (friction #38). With no turn started yet, send now
// waits for the box to come up, then types and checks as usual.
#[test]
fn test_submit_waits_for_a_starting_clis_input_box() {
    let term = ClaudeTerminal::new(|s| s.starting = 8);
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    let res = ce
        .svc
        .send(
            &bg(),
            "worker",
            "[from lead@hub] run the tests",
            SendOptions::default(),
        )
        .unwrap();
    assert!(
        res.typed == 1 && res.unchecked.is_empty(),
        "Send = {res:?}; want typed and checked"
    );
    let (enters, submitted, boxed) = term.state();
    assert!(
        submitted.len() == 1 && boxed.is_empty(),
        "submitted {submitted:?} with {enters} Enters, box {boxed:?}; want it submitted"
    );
    assert!(
        ce.svc.unchecked("worker").is_none(),
        "Unchecked recorded for a checked message"
    );
}

// A box that never comes up is waited for only while no turn has started,
// and only so long; then the message is typed unchecked, as before, saying
// so.
#[test]
fn test_submit_wait_for_a_starting_cli_is_bounded() {
    let wait = Duration::from_millis(60);
    let term = ClaudeTerminal::new(|s| s.strange = true);
    let ce = setup_claude_terminal(&term, wait);
    let start = Instant::now();
    let res = ce
        .svc
        .send(
            &bg(),
            "worker",
            "[from lead@hub] run the tests",
            SendOptions::default(),
        )
        .unwrap();
    assert_eq!(res.typed, 1);
    let took = start.elapsed();
    assert!(
        took >= wait * 10 && took <= Duration::from_secs(3),
        "took {took:?}; want >= {:?} and bounded",
        wait * 10
    );
    assert!(
        res.unchecked.contains("input box isn't on screen")
            && res.unchecked.contains("after waiting"),
        "Unchecked = {:?}; want why, and that it waited",
        res.unchecked
    );
}

// A dialog that comes up while send waits for a starting CLI's box ends
// the wait: the message's Enter would answer it. --force (send_unchecked)
// types anyway, as it always has.
#[test]
fn test_submit_starting_clis_dialog_stops_the_send() {
    let term = ClaudeTerminal::new(|s| {
        s.starting = 4;
        s.dialog = true;
    });
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    let err = ce
        .svc
        .send(
            &bg(),
            "worker",
            "[from lead@hub] run the tests",
            SendOptions::default(),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("permission prompt on screen"),
        "err {err:#}; want the dialog named"
    );
    let (_, _, boxed) = term.state();
    let unread = term.mu.lock().unwrap().unread.clone();
    assert!(
        boxed.is_empty() && unread.is_empty(),
        "typed into the dialog: box {boxed:?}, unread {unread:?}"
    );
}

#[test]
fn test_send_checks_canceled_context_before_typing() {
    let term = ClaudeTerminal::new(|_| {});
    let ce = setup_claude_terminal(&term, SUBMIT_TEST_WAIT);
    let (ctx, cancel) = agent_bus::Context::with_cancel(&bg());
    cancel.cancel();

    let err = ce
        .svc
        .send(
            &ctx,
            "worker",
            "[from lead@hub] handoff prompt",
            SendOptions::default(),
        )
        .unwrap_err();
    assert!(
        agent_bus::is_canceled(&err),
        "expected canceled error from send, got: {err:#}"
    );

    let err_unchecked = ce
        .svc
        .send_unchecked(&ctx, "worker", "[from lead@hub] unchecked prompt")
        .unwrap_err();
    assert!(
        agent_bus::is_canceled(&err_unchecked),
        "expected canceled error from send_unchecked, got: {err_unchecked:#}"
    );

    let (enters, submitted, boxed) = term.state();
    let unread = term.mu.lock().unwrap().unread.clone();
    assert!(
        enters == 0 && submitted.is_empty() && boxed.is_empty() && unread.is_empty(),
        "canceled send must not type anything: enters={enters}, submitted={submitted:?}, box={boxed:?}, unread={unread:?}"
    );
}

/// Deterministic, zero-sleep fake `agy` terminal that models:
/// - `paste_stall_captures`: how many `capture_styled` calls pass before a paste
///   renders into the `> ` input box (simulating a busy TUI event loop);
/// - `enters_as_newline`: how many `Enter` presses turn into a trailing blank
///   line inside the `> ` input box instead of submitting (reproducing t655);
/// - `deaf_enter`: every `Enter` is ignored so text stays stranded;
/// - `custom_screen`: optional raw screen override (e.g. draft text or dialog).
struct AgyFakeTerminal {
    mu: std::sync::Mutex<AgyFakeState>,
}

#[derive(Default)]
struct AgyFakeState {
    pending_paste: Option<String>,
    paste_stall_captures: usize,
    boxed: String,
    trailing_newlines: usize,
    enters_as_newline: usize,
    deaf_enter: bool,
    enters: usize,
    submitted: Vec<String>,
    sent_keys: Vec<String>,
    custom_screen: Option<String>,
    capture_styled_error: Option<String>,
}

impl AgyFakeTerminal {
    fn new(configure: impl FnOnce(&mut AgyFakeState)) -> std::sync::Arc<Self> {
        let mut st = AgyFakeState::default();
        configure(&mut st);
        std::sync::Arc::new(Self {
            mu: std::sync::Mutex::new(st),
        })
    }

    fn render_screen(st: &AgyFakeState) -> String {
        if let Some(ref s) = st.custom_screen {
            return s.clone();
        }
        let rule = "─".repeat(80);
        let mut out = String::new();
        out.push_str("● Ran previous command\n\n");
        out.push_str(&rule);
        out.push('\n');
        out.push_str("> ");
        out.push_str(&st.boxed);
        out.push('\n');
        for _ in 0..st.trailing_newlines {
            out.push('\n');
        }
        out.push_str(&rule);
        out.push('\n');
        // Include a single panel below the box (like agy's Swarm/tasks panel in t655).
        out.push_str("  ● Swarm(workshop)  258 posts · alt+s board\n");
        out.push_str(&rule);
        out.push('\n');
        out.push_str(
            "? for shortcuts                                         auto · Gemini Neon · xhigh\n",
        );
        out
    }
}

impl agent_termd::Ops for AgyFakeTerminal {
    fn namespace(&self) -> &str {
        "agents"
    }
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(true)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, text: &str) -> anyhow::Result<()> {
        self.mu.lock().unwrap().sent_keys.push(text.to_string());
        Ok(())
    }
    fn paste_text(&self, _: &str, text: &str) -> anyhow::Result<()> {
        let mut st = self.mu.lock().unwrap();
        if st.paste_stall_captures > 0 {
            st.pending_paste = Some(text.to_string());
        } else {
            st.boxed.push_str(text);
        }
        Ok(())
    }
    fn send_special_key(&self, _: &str, key: &str) -> anyhow::Result<()> {
        if key != "Enter" {
            return Ok(());
        }
        let mut st = self.mu.lock().unwrap();
        st.enters += 1;
        if let Some(p) = st.pending_paste.take() {
            st.boxed.push_str(&p);
        }
        if st.deaf_enter {
            st.trailing_newlines += 1;
            return Ok(());
        }
        if st.enters_as_newline > 0 {
            st.enters_as_newline -= 1;
            st.trailing_newlines += 1;
            return Ok(());
        }
        if !st.boxed.is_empty() {
            let msg = std::mem::take(&mut st.boxed);
            st.trailing_newlines = 0;
            st.submitted.push(msg);
        }
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        let st = self.mu.lock().unwrap();
        Ok(Self::render_screen(&st))
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        let mut st = self.mu.lock().unwrap();
        if let Some(ref msg) = st.capture_styled_error {
            anyhow::bail!("{msg}");
        }
        if st.pending_paste.is_some() {
            if st.paste_stall_captures > 0 {
                st.paste_stall_captures -= 1;
            }
            if st.paste_stall_captures == 0
                && let Some(p) = st.pending_paste.take()
            {
                st.boxed.push_str(&p);
            }
        }
        Ok(Self::render_screen(&st))
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
    }
}

fn setup_agy_terminal(
    term: &std::sync::Arc<AgyFakeTerminal>,
    submit_wait: Duration,
) -> (
    tempfile::TempDir,
    std::sync::Arc<agent_store::Store>,
    AgentService,
) {
    init();
    let dir = tempfile::TempDir::new().unwrap();
    let db = dir.path().join("test.db");
    let store = std::sync::Arc::new(agent_store::Store::open(db.to_str().unwrap()).unwrap());
    let cfg = agent_base::config::Config {
        backend: "agy".into(),
        database_path: db.display().to_string(),
        log_dir: dir.path().join("logs").display().to_string(),
        state_dir: dir.path().join("state").display().to_string(),
        session_prefix: "test-".into(),
        submit_wait,
        ..Default::default()
    };
    let backends = std::sync::Arc::new(agent_backend::new_registry());
    store
        .create_agent(&agent_store::Agent {
            name: "lead".into(),
            session_name: "test-lead".into(),
            backend: "agy".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let mut svc = AgentService::new(
        cfg,
        std::sync::Arc::clone(&store),
        term.clone(),
        backends,
        "",
    );
    svc.set_deliverer_starter(|_| Ok(()));
    svc.set_submit_timing(Duration::ZERO, Duration::ZERO, Some(6));
    svc.report(
        "lead",
        StatusReport {
            status: AGENT_STATUS_IDLE,
            event: "Stop".into(),
            ..Default::default()
        },
    )
    .unwrap();
    turn_started(&store, "lead");
    (dir, store, svc)
}

// t655: `AgyBackend` implements `SubmitChecker`, so a pasted reconciler alert
// whose first Enter becomes a newline inside agy's `> ` input box is retried
// until submitted instead of being stranded and wedging all future held sends.
#[test]
fn test_agy_submit_checker_waits_for_paste_and_retries_enter_zero_sleep() {
    let term = AgyFakeTerminal::new(|s| {
        s.paste_stall_captures = 2;
        s.enters_as_newline = 1;
    });
    let (_dir, store, svc) = setup_agy_terminal(&term, Duration::from_secs(3));
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "lead".into(),
            key: STATE_KEY_SPAWN_ID.into(),
            value: "s1".into(),
            updated_at: Time::now(),
        })
        .unwrap();

    let alert = "[from reconciler@hub] stale task: t653 has no new evidence for 35m";
    let res = svc
        .send(&bg(), "lead", alert, SendOptions::default())
        .unwrap();
    assert_eq!(res.typed, 1);
    assert!(res.unchecked.is_empty(), "unchecked: {:?}", res.unchecked);
    {
        let st = term.mu.lock().unwrap();
        assert_eq!(st.enters, 2, "expected retry Enter after newline Enter");
        assert_eq!(st.submitted, vec![alert]);
        assert!(st.boxed.is_empty(), "box must be empty after submit");
    }
    assert!(svc.unsubmitted("lead").is_none());
    assert_eq!(svc.input_blocked("lead"), "");

    // Next send succeeds cleanly instead of being wedged behind leftover text.
    let res2 = svc
        .send(
            &bg(),
            "lead",
            "[from review@hub] done",
            SendOptions::default(),
        )
        .unwrap();
    assert!(!res2.held);
    assert_eq!(res2.typed, 1);
}

// t655: when all 3 Enters fail to submit in agy, send fails loudly with
// UnsubmittedError, records `_unsubmitted` so status/next send name the fix,
// and unblocks cleanly once the box empties.
#[test]
fn test_agy_submit_checker_records_unsubmitted_when_enters_fail_zero_sleep() {
    let term = AgyFakeTerminal::new(|s| s.deaf_enter = true);
    let (_dir, _store, svc) = setup_agy_terminal(&term, Duration::from_secs(3));
    let err = svc
        .send(
            &bg(),
            "lead",
            "[from reconciler@hub] stale task: t653",
            SendOptions::default(),
        )
        .unwrap_err();
    assert!(
        err.downcast_ref::<UnsubmittedError>().is_some(),
        "expected UnsubmittedError, got: {err:#}"
    );
    assert_eq!(term.mu.lock().unwrap().enters, 3);
    assert!(svc.unsubmitted("lead").is_some());
    assert!(
        svc.input_blocked("lead").contains("wasn't submitted"),
        "got: {:?}",
        svc.input_blocked("lead")
    );

    // Clearing the box unblocks future sends immediately.
    term.mu.lock().unwrap().deaf_enter = false;
    agent_termd::Ops::send_special_key(term.as_ref(), "test-lead", "Enter").unwrap();
    assert!(svc.unsubmitted("lead").is_none());
    assert_eq!(svc.input_blocked("lead"), "");
}

// t479 + M4 + L4: `send_exit_command` and `cleanup` must use the strict
// fail-closed screen guard: refuse unsent draft text ("input line isn't empty"),
// refuse covered/unrecognized boxes and capture errors ("input box isn't
// readable", never "input line isn't empty", and never fail-open on capture error).
#[test]
fn test_send_exit_command_refuses_non_empty_or_covered_input_box() {
    let term = AgyFakeTerminal::new(|s| {
        s.boxed = "Good deal - you're in now. ".into();
    });
    let (_dir, _store, svc) = setup_agy_terminal(&term, Duration::from_secs(3));

    let err = svc.send_exit_command("lead").unwrap_err();
    assert!(
        err.downcast_ref::<ExitBlockedError>().is_some(),
        "expected typed ExitBlockedError, got: {err:#}"
    );
    assert!(
        err.to_string().contains("input line isn't empty")
            && err.to_string().contains("it has text in it"),
        "unexpected error: {err:#}"
    );
    assert!(
        term.mu.lock().unwrap().sent_keys.is_empty(),
        "must not type /exit onto draft text"
    );

    // Covered box (no `> ` prompt visible) also refuses with zero keys typed,
    // wording it as "input box isn't readable" rather than "input line isn't empty".
    term.mu.lock().unwrap().custom_screen = Some("How is agy doing?\n1. Good  2. Bad\n".into());
    let err_cov = svc.send_exit_command("lead").unwrap_err();
    assert!(err_cov.downcast_ref::<ExitBlockedError>().is_some());
    let cov_msg = err_cov.to_string();
    assert!(
        cov_msg.contains("input box isn't readable")
            && cov_msg.contains("something covers it")
            && !cov_msg.contains("input line isn't empty"),
        "unexpected covered error: {cov_msg}"
    );
    assert!(term.mu.lock().unwrap().sent_keys.is_empty());

    // Capture error (M4): strict guard fails closed (never returns None),
    // blocking `send_exit_command` cleanly with zero `/exit` keys typed.
    {
        let mut st = term.mu.lock().unwrap();
        st.custom_screen = None;
        st.boxed.clear();
        st.capture_styled_error = Some("termd capture timed out".into());
    }
    assert!(
        matches!(
            svc.input_blocked_strict("lead"),
            Some(InputBlock::Unreadable(ref why)) if why.contains("termd capture timed out")
        ),
        "strict guard must fail closed on capture_styled error"
    );
    let err_cap = svc.send_exit_command("lead").unwrap_err();
    assert!(err_cap.downcast_ref::<ExitBlockedError>().is_some());
    assert!(
        err_cap.to_string().contains("input box isn't readable")
            && err_cap.to_string().contains("termd capture timed out"),
        "unexpected capture error: {err_cap:#}"
    );
    assert!(term.mu.lock().unwrap().sent_keys.is_empty());

    // Once capture succeeds and the draft is cleared, `/exit` is sent cleanly.
    term.mu.lock().unwrap().capture_styled_error = None;
    assert_eq!(svc.send_exit_command("lead").unwrap(), "/exit");
    assert_eq!(term.mu.lock().unwrap().sent_keys, vec!["/exit"]);

    // `cleanup` also uses the strict guard: when idle but `capture_styled` fails,
    // `cleanup` skips typing `/exit` and removes the agent cleanly.
    term.mu.lock().unwrap().sent_keys.clear();
    term.mu.lock().unwrap().capture_styled_error = Some("screen capture failed".into());
    svc.report(
        "lead",
        StatusReport {
            status: AGENT_STATUS_IDLE,
            event: "Stop".into(),
            ..Default::default()
        },
    )
    .unwrap();
    svc.cleanup("lead").unwrap();
    assert!(
        term.mu.lock().unwrap().sent_keys.is_empty(),
        "cleanup must not type /exit when capture_styled fails: {:?}",
        term.mu.lock().unwrap().sent_keys
    );
}

// t468: incoming sends during an active `stopping` / `restarting` transition
// hold cleanly in SQLite instead of failing with `session has ended`, survive
// `clear_run_state` without dropping `_restart_state`, and fail normally again
// once the restart ends in failure or goes stale.
#[test]
fn test_send_holds_during_active_restart_and_refuses_after_failed_or_stale_restart() {
    let term = AgyFakeTerminal::new(|_| {});
    let (_dir, store, svc) = setup_agy_terminal(&term, Duration::ZERO);

    // Mark agent ended (as when old CLI just exited during `restart --detach`),
    // with NO `_spawn_id` so `holds_messages` is false (reproducing the exact
    // `check_can_send()` path at agent_service.rs:1511 in t468).
    assert!(!svc.holds_messages_named("lead"));
    svc.report(
        "lead",
        StatusReport {
            status: AGENT_STATUS_ENDED,
            event: "SessionEnd".into(),
            ..Default::default()
        },
    )
    .unwrap();
    svc.set_restart_state("lead", "stopping").unwrap();
    assert!(svc.is_restarting("lead"));

    // Regular send holds instead of failing with `session has ended`.
    let res = svc
        .send(
            &bg(),
            "lead",
            "[from peer@hub] don't drop me",
            SendOptions {
                from: "peer@hub".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(res.held, "expected send to hold during stopping: {res:?}");
    assert_eq!(res.held_until, HELD_UNTIL_RESTART);
    assert_eq!(res.held_count, 1);
    assert_eq!(svc.held_count("lead"), 1);

    // Receipt stays pending while restarting (not transiently marked failed).
    let receipt = svc.message_receipt("lead", res.message_id).unwrap();
    assert_eq!(receipt.status, "pending");

    // Slash commands are refused loudly during restart (never queued as text).
    let slash_err = svc
        .send(&bg(), "lead", "/compact", SendOptions::default())
        .unwrap_err();
    assert!(
        slash_err.to_string().contains("currently restarting"),
        "unexpected slash error: {slash_err:#}"
    );

    // Single-shot `deliver_held` does NOT error on `ended` while restarting.
    let (typed, del_res) = svc.deliver_held(&bg(), "lead", &DeliverOptions::default());
    assert_eq!(typed, 0);
    assert!(
        del_res.is_ok(),
        "deliver_held failed mid-restart: {del_res:?}"
    );

    // Transition to `restarting`: resume keeps active `_restart_state` intact
    // and delivers held messages once back at idle after restart finishes.
    svc.set_restart_state("lead", "restarting").unwrap();
    svc.resume(
        &bg(),
        ResumeOptions {
            name: "lead".into(),
            session_id: "conv-1".into(),
            cwd: _dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        svc.restart_state("lead"),
        "restarting",
        "active _restart_state must survive resume's clear_run_state"
    );

    // Once restart completes and agent is idle, held message delivers cleanly.
    svc.set_restart_state("lead", "restarted").unwrap();
    svc.report(
        "lead",
        StatusReport {
            status: AGENT_STATUS_IDLE,
            event: "Stop".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let (typed, del_res) = svc.deliver_held(&bg(), "lead", &DeliverOptions::default());
    del_res.unwrap();
    assert_eq!(typed, 1);
    assert_eq!(svc.held_count("lead"), 0);
    assert!(
        term.mu
            .lock()
            .unwrap()
            .submitted
            .iter()
            .any(|s| s.contains("don't drop me"))
    );

    // After a failed restart or a stale (>5m) orphaned `stopping` phase, sends
    // fail normally with `session has ended` (never hold forever).
    svc.report(
        "lead",
        StatusReport {
            status: AGENT_STATUS_ENDED,
            event: "SessionEnd".into(),
            ..Default::default()
        },
    )
    .unwrap();
    svc.set_restart_state("lead", "failed").unwrap();
    assert!(!svc.is_restarting("lead"));
    let err_failed = svc
        .send(
            &bg(),
            "lead",
            "[from peer@hub] after failure",
            SendOptions::default(),
        )
        .unwrap_err();
    assert!(
        err_failed.to_string().contains("session has ended"),
        "expected session-has-ended after failed restart: {err_failed:#}"
    );

    // Orphaned `stopping` timestamped 10 minutes ago is treated as expired.
    store
        .set_state(&agent_store::StateEntry {
            agent_name: "lead".into(),
            key: STATE_KEY_RESTART_STATE.into(),
            value: "stopping".into(),
            updated_at: Time::now() - jiff::SignedDuration::from_mins(10),
        })
        .unwrap();
    assert!(!svc.is_restarting("lead"));
    let err_stale = svc
        .send(
            &bg(),
            "lead",
            "[from peer@hub] stale phase",
            SendOptions::default(),
        )
        .unwrap_err();
    assert!(
        err_stale.to_string().contains("session has ended"),
        "expected session-has-ended on stale restarting phase: {err_stale:#}"
    );

    // L1: manual `resume` clears expired (>5m) orphaned `_restart_state`
    // instead of preserving it across the new run.
    svc.resume(
        &bg(),
        ResumeOptions {
            name: "lead".into(),
            session_id: "conv-1".into(),
            cwd: _dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        svc.restart_state("lead"),
        "",
        "expired (>5m) orphaned _restart_state must be cleared by manual resume"
    );
}

// t487 (service level): Claude companion art on the right of `❯` must NOT trip
// `input_blocked`, while a genuine user draft alongside companion art MUST.
#[test]
fn test_claude_companion_art_does_not_block_send_but_real_draft_does() {
    let companion_empty = [
        format!(
            "\x1b[38;5;244m{} worker ─\x1b[0m  ( ✦.✦ )(_ )",
            "─".repeat(51)
        ),
        format!("\x1b[39m❯\u{a0}{}   `(\")´  ) )", " ".repeat(58)),
        format!("\x1b[38;5;244m{}\x1b[0m   (_)(_)__/", "─".repeat(60)),
        "  ⏵⏵ auto mode on (shift+tab to cycle)                         Tape".to_string(),
    ]
    .join("\n")
        + "\n";
    let companion_draft = [
        format!(
            "\x1b[38;5;244m{} worker ─\x1b[0m  ( ✦.✦ )(_ )",
            "─".repeat(51)
        ),
        format!(
            "\x1b[39m❯\u{a0}don't clobber me{}   `(\")´  ) )",
            " ".repeat(42)
        ),
        format!("\x1b[38;5;244m{}\x1b[0m   (_)(_)__/", "─".repeat(60)),
        "  ⏵⏵ auto mode on (shift+tab to cycle)                         Tape".to_string(),
    ]
    .join("\n")
        + "\n";

    let term = AgyFakeTerminal::new(|s| s.custom_screen = Some(companion_empty.clone()));
    init();
    let dir = tempfile::TempDir::new().unwrap();
    let db = dir.path().join("test.db");
    let store = std::sync::Arc::new(agent_store::Store::open(db.to_str().unwrap()).unwrap());
    let cfg = agent_base::config::Config {
        backend: "claude".into(),
        database_path: db.display().to_string(),
        log_dir: dir.path().join("logs").display().to_string(),
        state_dir: dir.path().join("state").display().to_string(),
        session_prefix: "test-".into(),
        ..Default::default()
    };
    let backends = std::sync::Arc::new(agent_backend::new_registry());
    store
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "test-worker".into(),
            backend: "claude".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    let svc = AgentService::new(cfg, store, term.clone(), backends, "");

    assert_eq!(
        svc.input_blocked("worker"),
        "",
        "empty Claude prompt with companion art must not block send"
    );
    term.mu.lock().unwrap().custom_screen = Some(companion_draft);
    assert_eq!(
        svc.input_blocked("worker"),
        "it has text in it",
        "real user draft beside companion art must still block send"
    );
}
