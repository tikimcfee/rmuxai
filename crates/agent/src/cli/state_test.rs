//! `agent state get` and `agent state list` as the CLI runs them (set and
//! clear, and get's missing-key errors, are in output.rs's
//! state_errors_and_clear).

use agent_store::{Agent, Time};

use crate::cli::testenv::TestEnv;

#[test]
fn state_get_and_list() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd();
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            session_name: "rpc-cli-worker".into(),
            backend: "shell".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();

    let (out, res) = env.run(&["state", "list", "worker"]);
    res.unwrap();
    assert_eq!(
        out,
        "No state for agent worker yet (agent state set worker <key> <value> adds some).\n"
    );
    let (out, res) = env.run(&["state", "list", "worker", "--json"]);
    res.unwrap();
    assert_eq!(out, "[]\n");

    let long = "first line of notes\nand  a second, past thirty characters";
    for (k, v) in [("progress", "3/5 files"), ("notes", long)] {
        let (_, res) = env.run(&["state", "set", "worker", k, v]);
        res.unwrap();
    }

    let (out, res) = env.run(&["state", "get", "worker", "progress"]);
    res.unwrap();
    assert_eq!(out, "3/5 files\n");
    let (out, res) = env.run(&["state", "get", "worker", "notes"]);
    res.unwrap();
    assert_eq!(out, format!("{long}\n"), "get prints the value whole");
    let (out, res) = env.run(&["state", "get", "worker", "progress", "--json"]);
    res.unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["agent"], "worker");
    assert_eq!(v["key"], "progress");
    assert_eq!(v["value"], "3/5 files");
    assert!(v["updated_at"].as_str().is_some_and(|t| t.ends_with('Z')), "{out}");

    // Sorted by key, values on one line and cut to 30 characters.
    let (out, res) = env.run(&["state", "list", "worker"]);
    res.unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 4, "{out}");
    assert_eq!(lines[0], format!("{:<20} {:<30} {}", "KEY", "VALUE", "UPDATED"));
    assert_eq!(lines[1], "-".repeat(72));
    assert!(
        lines[2].starts_with(&format!("{:<20} {:<30} ", "notes", "first line of notes and a s..."))
            && lines[2].ends_with('Z'),
        "{}",
        lines[2]
    );
    assert!(
        lines[3].starts_with(&format!("{:<20} {:<30} ", "progress", "3/5 files")),
        "{}",
        lines[3]
    );
    let (out, res) = env.run(&["state", "list", "worker", "--json"]);
    res.unwrap();
    let v: Vec<serde_json::Value> = serde_json::from_str(&out).unwrap();
    assert_eq!(v.len(), 2);
    assert_eq!((v[0]["key"].as_str(), v[0]["value"].as_str()), (Some("notes"), Some(long)));
    assert_eq!(v[1]["agent"], "worker");

    // State belongs to an agent record on this host.
    let (_, res) = env.run(&["state", "list", "ghost"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(err.starts_with("state belongs to an agent record: "), "{err}");

    // set and clear write this host's state only.
    for words in [
        vec!["state", "set", "worker@h2", "progress", "4/5"],
        vec!["state", "clear", "worker@h2"],
    ] {
        let (_, res) = env.run(&words);
        let err = format!("{:#}", res.unwrap_err());
        assert!(
            err.starts_with(&format!(
                "agent state {} changes this host's state only, and worker@h2's is on \"h2\": agent state get or list worker@h2 reads it from here",
                words[1]
            )),
            "{err}"
        );
    }
}

/// An agent "worker" on this host, serving the bus as h1 (so worker@h1 is
/// it, read over the bus); None when no agent-busd is built.
fn remote_worker() -> Option<TestEnv> {
    let mut env = TestEnv::with_termd();
    env.store()
        .create_agent(&Agent {
            name: "worker".into(),
            session_name: "rpc-cli-worker".into(),
            backend: "shell".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();
    env.serve_as_h1()?;
    Some(env)
}

// agent state get|list name@host prints what the local command prints, with
// the same exit codes and errors.
#[test]
fn state_remote_matches_local() {
    crate::require_termd!();
    let mut env = crate::require_bus!(remote_worker());

    // No state yet: the same line, saying where to set it.
    let (out, res) = env.run(&["state", "list", "worker@h1"]);
    res.unwrap();
    assert_eq!(
        out,
        "No state for agent worker yet (agent state set worker <key> <value> on h1 adds some).\n"
    );
    let (out, res) = env.run(&["state", "list", "worker@h1", "--json"]);
    res.unwrap();
    assert_eq!(out, "[]\n");
    let (out, res) = env.run(&["state", "get", "worker@h1", "progress"]);
    let err = format!("{:#}", res.unwrap_err());
    assert_eq!(out, "");
    assert_eq!(err, "agent worker has no state \"progress\" (it has no state yet)");

    let long = "first line of notes\nand  a second, past thirty characters";
    for (k, v) in [("progress", "3/5 files"), ("notes", long), ("_result", "")] {
        let (_, res) = env.run(&["state", "set", "worker", k, v]);
        res.unwrap();
    }

    for words in [
        vec!["state", "get", "worker", "progress"],
        vec!["state", "get", "worker", "notes"],
        vec!["state", "get", "worker", "_result"],
        vec!["state", "get", "worker", "progress", "--json"],
        vec!["state", "list", "worker"],
        vec!["state", "list", "worker", "--json"],
    ] {
        env.take_err();
        let (local, res) = env.run(&words);
        res.unwrap_or_else(|e| panic!("{words:?}: local: {e:#}"));
        let mut remote_words = words.clone();
        remote_words[2] = "worker@h1";
        let (remote, res) = env.run(&remote_words);
        res.unwrap_or_else(|e| panic!("{words:?}: remote: {e:#}"));
        assert_eq!(remote, local, "{words:?} differs");
        assert_eq!(env.take_err(), "", "{words:?}: nothing redacted or cut");
    }

    // A key that isn't set: the same error, naming the close key; nothing on
    // stdout.
    let (_, res) = env.run(&["state", "get", "worker", "progres"]);
    let local = format!("{:#}", res.unwrap_err());
    let (out, res) = env.run(&["state", "get", "worker@h1", "progres"]);
    let remote = format!("{:#}", res.unwrap_err());
    assert_eq!((out.as_str(), remote.as_str()), ("", local.as_str()));
    assert!(local.ends_with("did you mean progress?"), "{local}");

    // An agent with no record there.
    let (_, res) = env.run(&["state", "list", "ghost@h1"]);
    let err = format!("{:#}", res.unwrap_err());
    assert!(
        err.starts_with("state belongs to an agent record: ") && err.contains("\"ghost\""),
        "{err}"
    );
}

// Secrets in a value come redacted over the bus, said on stderr; the local
// read prints the value as stored.
#[test]
fn state_remote_redacts_secrets() {
    crate::require_termd!();
    let mut env = crate::require_bus!(remote_worker());
    let secret = "ask someone@example.com, password=hunter2hunter2";
    let (_, res) = env.run(&["state", "set", "worker", "contact", secret]);
    res.unwrap();
    let (_, res) = env.run(&["state", "set", "worker", "progress", "3/5 files"]);
    res.unwrap();

    let (out, res) = env.run(&["state", "get", "worker", "contact"]);
    res.unwrap();
    assert_eq!(out, format!("{secret}\n"));

    env.take_err();
    let (out, res) = env.run(&["state", "get", "worker@h1", "contact"]);
    res.unwrap();
    assert!(
        !out.contains("someone@example.com") && !out.contains("hunter2") && out.contains("[redacted"),
        "{out}"
    );
    let err = env.take_err();
    assert!(
        err.contains("Secrets in contact from h1 are redacted"),
        "{err}"
    );

    let (out, res) = env.run(&["state", "list", "worker@h1", "--json"]);
    res.unwrap();
    let v: Vec<serde_json::Value> = serde_json::from_str(&out).unwrap();
    assert_eq!(v[1]["value"], "3/5 files", "only secrets change");
    assert!(!v[0]["value"].as_str().unwrap().contains("hunter2"), "{out}");
}

// A host whose bus leaves state out of its --remote-ops: the error, and a
// hint saying what to run there.
#[test]
fn state_remote_not_served() {
    crate::require_termd!();
    let mut env = TestEnv::with_termd();
    crate::require_bus!(env.serve_as_h1_with(&TestEnv::ops_without(&["state"])));
    env.take_err();
    let (out, res) = env.run(&["state", "get", "worker@h1", "progress"]);
    let err = format!("{:#}", res.unwrap_err());
    assert_eq!(out, "");
    assert!(err.contains("does it allow \"state\""), "{err}");
    let hint = env.take_err();
    assert!(
        hint.contains("agent bus restart --remote-ops <that list>,state adds it"),
        "{hint}"
    );
}
