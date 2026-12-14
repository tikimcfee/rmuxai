//! `agent respond` answering a Claude agent's permission prompt, as the CLI
//! runs it: what it says it answered, the hint after a deny, the status it
//! records, and the refusals once nothing waits.

use agent_service::{
    AGENT_STATUS_IDLE, AGENT_STATUS_PROCESSING, AGENT_STATUS_WAITING, StatusReport,
};

use crate::cli::testenv::TestEnv;

/// Draws a Claude permission dialog in worker's bare shell, its footer the
/// last line on screen, and leaves cat reading the keys that answer it
/// (unechoed, so the dialog stays as drawn).
fn draw_prompt(env: &TestEnv) {
    let t = env.termd_ops();
    t.send_keys(
        "rpc-cli-worker",
        r"clear; stty -echo; printf 'Do you want to proceed?\n\342\235\257 1. Yes\n  2. No\n\nEsc to cancel\n'; cat >/dev/null",
    )
    .unwrap();
    t.send_special_key("rpc-cli-worker", "Enter").unwrap();
    env.wait_screen("rpc-cli-worker", 0, |screen| {
        let last = screen
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("");
        last.trim() == "Esc to cancel" && screen.contains("2. No")
    });
}

fn waiting_on(env: &TestEnv, detail: &str) {
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: detail.into(),
                tool: "Bash".into(),
                ..Default::default()
            },
        )
        .unwrap();
}

#[test]
fn respond_approve_and_deny_answer_the_prompt() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    draw_prompt(&env);

    let (out, res) = env.run(&["respond", "worker", "approve", "--expect", "Bash"]);
    res.unwrap();
    assert_eq!(
        out,
        "Approved worker's Bash prompt (permission: Bash: ls).\n"
    );
    assert_eq!(env.take_err(), "");
    let st = env.service().status_info("worker").unwrap();
    assert_eq!(st.status, AGENT_STATUS_PROCESSING, "after approve: {st:?}");

    waiting_on(&env, "permission: Bash: rm -rf build");
    let (out, res) = env.run(&["respond", "worker", "approve", "--always"]);
    res.unwrap();
    assert_eq!(
        out,
        "Always approved worker's Bash prompt (permission: Bash: rm -rf build).\n"
    );

    waiting_on(&env, "permission: Bash: git push");
    let (out, res) = env.run(&["respond", "worker", "deny"]);
    res.unwrap();
    assert_eq!(
        out,
        "Denied worker's Bash prompt (permission: Bash: git push).\n"
    );
    assert_eq!(
        env.take_err(),
        "hint: denying cancels Claude's turn: tell it what to do instead with agent send worker \"...\"\n"
    );
    let st = env.service().status_info("worker").unwrap();
    assert_eq!(st.status, AGENT_STATUS_IDLE, "after deny: {st:?}");

    // Nothing waits now: both refuse, and say why.
    for reply in ["approve", "deny"] {
        let (out, res) = env.run(&["respond", "worker", reply]);
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.starts_with("agent worker is idle, not waiting on a permission prompt, so there is nothing to answer"),
            "respond {reply} with nothing waiting: {err}"
        );
        assert_eq!(out, "");
    }
}

// The prompt status describes may be gone from the screen (answered in the
// meantime): no key is sent.
#[test]
fn respond_approve_refuses_a_prompt_not_on_screen() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    let (out, res) = env.run(&["respond", "worker", "approve"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.starts_with(
            "agent worker has no permission prompt on screen; it may have just been answered"
        ),
        "{err}"
    );
    assert_eq!(out, "");
    let st = env.service().status_info("worker").unwrap();
    assert_eq!(
        st.status, AGENT_STATUS_WAITING,
        "a refused approve changed the status"
    );
}

#[test]
fn respond_handles_approve_always_deny_and_freeform_replies() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();
    draw_prompt(&env);

    // 1. `respond <name> approve --expect Bash`
    let (out, res) = env.run(&["respond", "worker", "approve", "--expect", "Bash"]);
    res.unwrap();
    assert_eq!(
        out,
        "Approved worker's Bash prompt (permission: Bash: ls).\n"
    );

    // 2. `respond <name> always`
    waiting_on(&env, "permission: Bash: cargo test");
    let (out, res) = env.run(&["respond", "worker", "always"]);
    res.unwrap();
    assert_eq!(
        out,
        "Always approved worker's Bash prompt (permission: Bash: cargo test).\n"
    );

    // 3. `respond <name> deny` refuses `--always`
    waiting_on(&env, "permission: Bash: rm -rf /tmp/x");
    let (_, res) = env.run(&["respond", "worker", "deny", "--always"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("--always goes with approve, not deny"));

    // 4. `respond <name> deny`
    let (out, res) = env.run(&["respond", "worker", "deny"]);
    res.unwrap();
    assert_eq!(
        out,
        "Denied worker's Bash prompt (permission: Bash: rm -rf /tmp/x).\n"
    );

    // 5. Freeform reply to a non-binary question prompt (`AskUserQuestion`)
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: "question: Which database?".into(),
                tool: "AskUserQuestion".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&["respond", "worker", "use postgres", "--always"]);
    assert!(
        format!("{:#}", res.unwrap_err())
            .contains("--always goes with approve, not a freeform reply")
    );
    let (_, res) = env.run(&["respond", "worker", "2", "--expect", "Bash"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("waiting on \"AskUserQuestion\""));

    let (out, res) = env.run(&[
        "respond",
        "worker",
        "use",
        "postgres",
        "--expect",
        "AskUserQuestion",
    ]);
    res.unwrap();
    assert_eq!(
        out,
        "Responded to worker's AskUserQuestion prompt (question: Which database?).\n"
    );
    let st = env.service().status_info("worker").unwrap();
    assert_eq!(st.status, AGENT_STATUS_PROCESSING);

    // 6. Refuses freeform reply once idle.
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_IDLE,
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&["respond", "worker", "2"]);
    assert!(format!("{:#}", res.unwrap_err()).contains("is idle, not waiting on a prompt"));
}

#[test]
fn respond_guards_freeform_at_permission_and_trust_prompts_and_routes_remote_over_op_respond() {
    crate::require_termd!();
    let mut env = TestEnv::setup_cli();

    // Park the fake shell in `cat >/dev/null` first so typing `"yes"` at a
    // question prompt doesn't invoke `/usr/bin/yes` in the bare shell!
    let t = env.termd_ops();
    t.send_keys("rpc-cli-worker", "printf 'READY_CAT\\n'; cat >/dev/null")
        .unwrap();
    t.send_special_key("rpc-cli-worker", "Enter").unwrap();
    env.wait_screen("rpc-cli-worker", 0, |s| s.contains("READY_CAT"));

    // 1. Freeform reply (e.g. typo `aprove` or multi-word `deny please`) is refused at a permission prompt.
    waiting_on(&env, "permission: Bash: rm -rf build");
    for bad in [
        vec!["respond", "worker", "aprove"],
        vec!["respond", "worker", "deny", "please"],
    ] {
        let (_, res) = env.run(&bad);
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.contains("waiting on a permission prompt") && err.contains("not a question"),
            "{bad:?}: {err}"
        );
        assert_eq!(
            env.service().status_info("worker").unwrap().status,
            AGENT_STATUS_WAITING
        );
    }

    // 2. `--force` overrides the guard when explicitly requested.
    let (out, res) = env.run(&["respond", "worker", "custom", "--force"]);
    res.unwrap();
    assert!(out.contains("Responded to worker's Bash prompt"), "{out}");

    // 3. Freeform reply is refused at a workspace trust prompt.
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: "trust: folder trust prompt".into(),
                tool: "trust".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&["respond", "worker", "ok"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.contains("workspace trust prompt") && err.contains("not a question"),
        "trust refusal: {err}"
    );

    // 4. `yes`/`y`/`no`/`n` at a question prompt are typed as text rather than permission approve/deny.
    for word in ["yes", "no"] {
        env.service()
            .report(
                "worker",
                StatusReport {
                    status: AGENT_STATUS_WAITING,
                    detail: "question: Proceed with migration?".into(),
                    tool: "AskUserQuestion".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        let (out, res) = env.run(&["respond", "worker", word]);
        res.unwrap();
        assert!(
            out.starts_with("Responded to worker's AskUserQuestion prompt"),
            "{word}: {out}"
        );
        assert_eq!(
            env.service().status_info("worker").unwrap().status,
            AGENT_STATUS_PROCESSING
        );
    }

    // 5. Remote freeform routes over OP_RESPOND (not OP_KEYS): owning host enforces
    //    the permission guard and records `responded` on a question prompt.
    if env.serve_as_h1_with(&[agent_bus::OP_RESPOND]).is_none() {
        eprintln!("skipping remote OP_RESPOND sub-check: no agent-busd");
        return;
    }
    waiting_on(&env, "permission: Bash: git push");
    let (_, res) = env.run(&["respond", "worker@h1", "aprove"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.contains("waiting on a permission prompt"),
        "remote permission guard: {err}"
    );
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: "question: Pick port".into(),
                tool: "AskUserQuestion".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (out, res) = env.run(&[
        "respond",
        "worker@h1",
        "8080",
        "--expect",
        "AskUserQuestion",
    ]);
    res.unwrap();
    assert_eq!(
        out,
        "Responded to worker@h1's AskUserQuestion prompt (question: Pick port).\n"
    );
    assert_eq!(
        env.service().status_info("worker").unwrap().status,
        AGENT_STATUS_PROCESSING,
        "owning host must record `responded` over OP_RESPOND"
    );

    // 6. Remote shorthand `yes` reports "Approved ..." at a permission prompt
    //    and "Responded to ..." at a question prompt (exact outcome from owning host).
    env.termd_ops()
        .send_special_key("rpc-cli-worker", "ctrl+c")
        .unwrap();
    draw_prompt(&env);
    waiting_on(&env, "permission: Bash: git push");
    let (out, res) = env.run(&["respond", "worker@h1", "yes"]);
    res.unwrap();
    assert_eq!(
        out,
        "Approved worker@h1's Bash prompt (permission: Bash: git push).\n"
    );
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: "question: Confirm deploy?".into(),
                tool: "AskUserQuestion".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (out, res) = env.run(&["respond", "worker@h1", "yes"]);
    res.unwrap();
    assert_eq!(
        out,
        "Responded to worker@h1's AskUserQuestion prompt (question: Confirm deploy?).\n"
    );

    // 7. Freeform respond re-checks the live screen and refuses if the agent
    //    is already back at its idle input prompt (unless --force).
    let t = env.termd_ops();
    t.send_special_key("rpc-cli-worker", "ctrl+c").unwrap();
    t.send_keys(
        "rpc-cli-worker",
        r"clear; stty -echo; printf '────────────\n❯ \n────────────\n? for shortcuts\n'; cat >/dev/null",
    )
    .unwrap();
    t.send_special_key("rpc-cli-worker", "Enter").unwrap();
    env.wait_screen("rpc-cli-worker", 0, |s| s.contains("? for shortcuts"));
    env.service()
        .report(
            "worker",
            StatusReport {
                status: AGENT_STATUS_WAITING,
                detail: "question: Already answered?".into(),
                tool: "AskUserQuestion".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let (_, res) = env.run(&["respond", "worker", "2"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.contains("back at its input prompt"),
        "expected idle-prompt screen re-check refusal, got: {err}"
    );
}
