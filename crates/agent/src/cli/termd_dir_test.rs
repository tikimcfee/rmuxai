//! Friction #96: G3D_TERMD_DIR left pointing at a dir with no termd (a
//! scratch probe's) isn't every agent ended. With it unset, a namespace with
//! no daemon still ends them all (a reboot): `ended (gone)`.

use std::os::unix::net::UnixListener;
use std::path::PathBuf;

use agent_service::{AGENT_STATUS_ENDED, AGENT_STATUS_UNKNOWN, StatusReport};
use agent_termd::OWN_DIR_TEST_ENV;

use super::resume_all_test::gone_agent;
use super::spawn_continue_test::claude_transcript;
use super::testenv::{TestEnv, socket_temp_dir, temp_dir};

const SESSION: &str = "11111111-0000-0000-0000-0000000000aa";
const HOUR: std::time::Duration = std::time::Duration::from_secs(3600);

/// A socket name as long as a test namespace's, for socket_temp_dir's
/// length check.
const OWN_SOCK_SAMPLE: &str = "termd-cli-4294967295-99999.sock";

/// A private termd env with no daemon in its namespace (nothing has created
/// a terminal), and agent "lead", a claude agent with a session to resume
/// (its transcript under the returned temp home), whose terminal is not
/// there. Returns the env, its socket dir and the temp home.
fn env_with_gone_lead() -> (TestEnv, PathBuf, tempfile::TempDir) {
    let mut env = TestEnv::with_termd_private();
    env.no_bus();
    env.set_env("AGENT_NAME", "");
    let home = temp_dir("agent-cli-home-");
    env.set_env("HOME", home.path());
    env.set_env("CLAUDE_CONFIG_DIR", "");
    let dir = PathBuf::from(std::env::var_os("G3D_TERMD_DIR").expect("a private dir"));
    let home_s = home.path().to_string_lossy().into_owned();
    let transcript = claude_transcript(&home_s, SESSION, &home_s, "", HOUR);
    gone_agent(
        &env,
        "lead",
        "",
        "claude",
        &transcript,
        "",
        StatusReport::default(),
    );
    (env, dir, home)
}

// The repro: G3D_TERMD_DIR names a dir with no daemon, and this user's own
// dir has one. Status is unknown with the hint, list says it once, and send,
// resume --all and cleanup --ended print the hint and change nothing.
#[test]
fn test_env_dir_without_daemon_is_not_gone() {
    crate::require_termd!();
    let (mut env, dir, _home) = env_with_gone_lead();
    let own = socket_temp_dir("ao-", OWN_SOCK_SAMPLE);
    let ns = env.cfg.termd_namespace.clone();
    // Something listens on the agents' socket in the own dir: a daemon.
    let _own_daemon = UnixListener::bind(own.path().join(format!("termd-{ns}.sock"))).unwrap();
    env.set_env(OWN_DIR_TEST_ENV, own.path());
    let hint = format!(
        "no termd answers for namespace {ns} in G3D_TERMD_DIR={}; this user's own socket dir ({}) has one: unset G3D_TERMD_DIR",
        dir.display(),
        own.path().display()
    );

    let info = env.service().status_info("lead").unwrap();
    assert_eq!(info.status, AGENT_STATUS_UNKNOWN, "{info:?}");
    assert_eq!(info.source, "termd-dir");
    assert_eq!(info.detail, hint);
    let (out, res) = env.run(&["status", "-v", "lead"]);
    assert!(
        res.is_ok() && out.starts_with("lead: unknown\n") && out.contains("G3D_TERMD_DIR="),
        "status -v: {out:?} {res:?}"
    );

    let (out, res) = env.run(&["list"]);
    assert!(
        res.is_ok() && out.contains("lead: unknown"),
        "list: {out:?} {res:?}"
    );
    assert!(env.take_err().contains(&hint), "list's hint");

    let (_, res) = env.run(&["send", "lead", "hello"]);
    let err = format!("{:#}", res.expect_err("send went through"));
    assert!(err.contains(&hint), "send: {err}");

    let (out, res) = env.run(&["resume", "--all", "--dry-run"]);
    let err = format!("{:#}", res.expect_err("resume --all went on"));
    assert!(
        err.contains(&hint) && !out.contains("would resume"),
        "resume --all: {out:?} {err}"
    );

    let (_, res) = env.run(&["resume", "lead"]);
    let err = format!("{:#}", res.expect_err("resume went on"));
    assert!(err.contains(&hint), "resume: {err}");

    let (_, res) = env.run(&["revive", "lead"]);
    let err = format!("{:#}", res.expect_err("revive went on"));
    assert!(err.contains(&hint), "revive: {err}");

    let (out, res) = env.run(&["cleanup", "--ended", "--dry-run"]);
    let err = format!("{:#}", res.expect_err("cleanup --ended went on"));
    assert!(
        err.contains(&hint) && out.is_empty(),
        "cleanup --ended: {out:?} {err}"
    );

    // Named, cleanup keeps the record: its terminal may run where this
    // user's termd is.
    let (out, res) = env.run(&["cleanup", "lead"]);
    assert!(
        res.is_err() && out == format!("failed \"lead\": {hint}\n"),
        "cleanup lead: {out:?} {res:?}"
    );

    // wait says why at once rather than running to its timeout; one waiting
    // for unknown gets it.
    let (_, res) = env.run(&["wait", "lead", "--for", "idle,waiting", "--timeout", "10m"]);
    let err = format!("{:#}", res.expect_err("wait went on"));
    assert!(err.contains(&format!("lead: {hint}")), "wait: {err}");
    let (out, res) = env.run(&["wait", "lead", "--for", "unknown", "--timeout", "10m"]);
    assert!(
        res.is_ok() && out == "lead: unknown\n",
        "wait --for unknown: {out:?} {res:?}"
    );

    assert!(
        !env.termd_ops()
            .session_exists("rpc-cli-lead")
            .unwrap_or(true),
        "something started lead"
    );
    assert!(
        env.store().get_agent("lead").unwrap().is_some(),
        "lead's record went"
    );

    // The own dir's daemon gone too (a socket left behind, nothing listening):
    // the hint says so, and the status stays unknown.
    drop(_own_daemon);
    let info = env.service().status_info("lead").unwrap();
    assert!(
        info.status == AGENT_STATUS_UNKNOWN
            && info
                .detail
                .contains("has none either: unset G3D_TERMD_DIR, or, if this dir is where its agents run, start a termd there (a spawn does)"),
        "{info:?}"
    );
}

// G3D_TERMD_DIR unset (the dir comes from the pane's own socket, as in a
// test daemon's pane) and no daemon anywhere: a reboot ended the agent, and
// resume --all would resume it.
#[test]
fn test_no_daemon_without_env_dir_is_gone() {
    crate::require_termd!();
    let (mut env, dir, _home) = env_with_gone_lead();
    let own = socket_temp_dir("ao-", OWN_SOCK_SAMPLE);
    env.set_env(OWN_DIR_TEST_ENV, own.path());
    env.set_env("G3D_TERMD_DIR", "");
    env.set_env("G3D_TERMD_SOCKET", dir.join("termd-pane.sock"));
    assert_eq!(agent_termd::socket_dir(), dir, "the pane's dir decides");

    let info = env.service().status_info("lead").unwrap();
    assert!(
        info.status == AGENT_STATUS_ENDED && info.end_reason.as_str() == "gone",
        "{info:?}"
    );
    let (out, res) = env.run(&["resume", "--all", "--dry-run"]);
    assert!(
        res.is_ok() && !out.contains("G3D_TERMD_DIR") && out.contains("lead"),
        "resume --all: {out:?} {res:?}"
    );

    // G3D_TERMD_DIR naming the user's own dir is the same as unset.
    env.set_env("G3D_TERMD_SOCKET", "");
    env.set_env("G3D_TERMD_DIR", &dir);
    env.set_env(OWN_DIR_TEST_ENV, &dir);
    let info = env.service().status_info("lead").unwrap();
    assert!(
        info.status == AGENT_STATUS_ENDED && info.end_reason.as_str() == "gone",
        "{info:?}"
    );
}
