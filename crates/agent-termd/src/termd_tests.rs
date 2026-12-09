use crate::chord::{caller_env, parse_special_key};
use crate::client::{
    Client, OWN_DIR_TEST_ENV, Options, TEST_SERVER_ENV, env_dir_hint, resolve_terminal_cwd,
};
use crate::paths::{
    check_test_server, daemon_binary, is_cargo_test_exe, log_path, socket_dir, socket_path,
    validate_namespace,
};
use crate::testing::{EnvGuard, create_socket_dir};
use crate::wire::{
    WireError, check_socket_dir, connect_unix, daemon_env, dial_namespace, ensure_daemon_with_bin,
    go_exit_text, is_not_running, is_unsafe_socket, is_wire_code, read_owned_regular_file,
    request_raw, stop_socket, verify_peer_creds, verify_peer_creds_for_uid,
};
use g3d_wire::frame::{self, FrameDecoder, ty};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct ShortDir(PathBuf);

impl ShortDir {
    fn new(prefix: &str) -> Self {
        Self(create_socket_dir(prefix).expect("short temp dir"))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ShortDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_one_frame(sock: &mut UnixStream) -> Option<g3d_wire::Frame> {
    let mut dec = FrameDecoder::default();
    let mut buf = [0u8; 64 << 10];
    loop {
        if let Ok(Some(f)) = dec.next_frame() {
            return Some(f);
        }
        let n = sock.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        dec.feed(&buf[..n]);
    }
}

fn start_mock_welcome_server(sock_path: &Path, ns: &str) -> (UnixListener, mpsc::Receiver<Value>) {
    let ln = UnixListener::bind(sock_path).expect("bind mock socket");
    let ln_clone = ln.try_clone().expect("clone listener");
    let ns = ns.to_owned();
    let (tx, rx) = mpsc::sync_channel(1);

    std::thread::spawn(move || {
        let Ok((mut conn, _)) = ln_clone.accept() else {
            return;
        };
        let Some(f) = read_one_frame(&mut conn) else {
            return;
        };
        if f.ty != ty::HELLO {
            let _ = tx.try_send(Value::Null);
            return;
        }
        let hello: Value = serde_json::from_slice(&f.payload).unwrap_or(Value::Null);
        let _ = tx.try_send(hello);

        let welcome = json!({
            "proto": [1, 5],
            "daemon": "g3d-termd/test",
            "engine": "mock",
            "ns": ns,
            "pid": std::process::id(),
            "features": ["key", "paste", "status"],
            "max_frame": frame::DEFAULT_MAX_FRAME,
            "instance": "inst-test",
            "generation": 2,
            "holder": {"pid": std::process::id(), "version": "test"},
        });
        if conn
            .write_all(&frame::encode_json(ty::WELCOME, 0, &welcome))
            .is_err()
        {
            return;
        }

        while let Some(req_frame) = read_one_frame(&mut conn) {
            if req_frame.ty != ty::REQUEST {
                continue;
            }
            let Ok(req) = serde_json::from_slice::<Value>(&req_frame.payload) else {
                continue;
            };
            let op = req.get("op").and_then(Value::as_str).unwrap_or("");
            let reply = json!({
                "req": req["req"],
                "ok": true,
                "op": op,
            });
            let _ = conn.write_all(&frame::encode_json(ty::REPLY, 0, &reply));
            if op == "stop" {
                break;
            }
        }
    });

    (ln, rx)
}

#[test]
fn test_validate_namespace() {
    for valid in ["agents", "agents-dev", "a1.b_c-2", &"z".repeat(64)] {
        assert!(
            validate_namespace(valid).is_ok(),
            "validate_namespace({valid:?}) failed"
        );
    }
    for reserved in ["default", "wall"] {
        let err = validate_namespace(reserved).unwrap_err();
        assert!(
            err.to_string().contains("reserved"),
            "validate_namespace({reserved:?}) = {err}, want reserved refusal"
        );
    }
    for bad in [
        "",
        "has space",
        "slash/ns",
        "../up",
        "bad\0nul",
        "é",
        &"a".repeat(65),
    ] {
        assert!(
            validate_namespace(bad).is_err(),
            "validate_namespace({bad:?}) succeeded"
        );
    }
}

#[test]
fn test_check_test_server() {
    let mut env = EnvGuard::lock();
    env.remove(TEST_SERVER_ENV);
    env.remove("G3D_TERMD_DIR");
    let err = check_test_server().unwrap_err();
    assert!(
        err.to_string().contains("agent_termd::testing"),
        "check_test_server without {TEST_SERVER_ENV} = {err}"
    );

    let dir = ShortDir::new("gmxt-chk-");
    env.set(TEST_SERVER_ENV, dir.path());
    env.set("G3D_TERMD_DIR", dir.path());
    env.remove("G3D_TERMD_SOCKET");
    check_test_server().expect("matching dir should pass");

    // A socket outside the private dir is refused.
    let other = ShortDir::new("gmxt-oth-");
    env.set("G3D_TERMD_SOCKET", other.path().join("termd-wall.sock"));
    let err = check_test_server().unwrap_err();
    assert!(err.to_string().contains("G3D_TERMD_SOCKET"), "err = {err}");

    // One inside it is what a pane of the test's own daemon gets: with or
    // without G3D_TERMD_DIR, it passes, and without it the socket dir is the
    // private one (an agent a test runs in a pane is still the test's).
    env.set("G3D_TERMD_SOCKET", dir.path().join("termd-wall.sock"));
    check_test_server().expect("a pane's socket in the private dir");
    assert_eq!(
        crate::paths::pane_test_dir(),
        None,
        "G3D_TERMD_DIR decides while set"
    );
    env.remove("G3D_TERMD_DIR");
    check_test_server().expect("a pane's socket in the private dir, no G3D_TERMD_DIR");
    assert_eq!(socket_dir(), dir.path());
    assert_eq!(socket_path("x"), dir.path().join("termd-x.sock"));
    assert_eq!(log_path("x"), dir.path().join("termd-x.log"));
    let daemon_dir = crate::wire::daemon_env_os()
        .into_iter()
        .rfind(|(k, _)| k == "G3D_TERMD_DIR")
        .map(|(_, v)| v);
    assert_eq!(
        daemon_dir.as_deref(),
        Some(dir.path().as_os_str()),
        "a daemon it starts goes there too"
    );

    // Without the private dir's variable, the pane's socket proves nothing.
    env.remove(TEST_SERVER_ENV);
    assert!(check_test_server().is_err());
    assert_eq!(crate::paths::pane_test_dir(), None);
}

#[test]
fn test_parse_special_key() {
    let cases: &[(&str, &str, &str, &[&str], &str)] = &[
        ("Enter", "Enter", "Enter", &[], ""),
        ("Escape", "Escape", "Escape", &[], ""),
        ("Tab", "Tab", "Tab", &[], ""),
        ("BTab", "Tab", "Tab", &["Shift"], ""),
        ("BSpace", "Backspace", "Backspace", &[], ""),
        ("Space", "Space", " ", &[], " "),
        ("Up", "ArrowUp", "ArrowUp", &[], ""),
        ("Down", "ArrowDown", "ArrowDown", &[], ""),
        ("Left", "ArrowLeft", "ArrowLeft", &[], ""),
        ("Right", "ArrowRight", "ArrowRight", &[], ""),
        ("PgUp", "PageUp", "PageUp", &[], ""),
        ("PPage", "PageUp", "PageUp", &[], ""),
        ("PgDn", "PageDown", "PageDown", &[], ""),
        ("NPage", "PageDown", "PageDown", &[], ""),
        ("DC", "Delete", "Delete", &[], ""),
        ("IC", "Insert", "Insert", &[], ""),
        ("Home", "Home", "Home", &[], ""),
        ("End", "End", "End", &[], ""),
        ("F5", "F5", "F5", &[], ""),
        ("C-c", "KeyC", "c", &["Control"], "c"),
        ("c-d", "KeyD", "d", &["Control"], "d"),
        ("M-b", "KeyB", "b", &["Alt"], "b"),
        ("shift+enter", "Enter", "Enter", &["Shift"], ""),
        ("ctrl+c", "KeyC", "c", &["Control"], "c"),
        ("alt+left", "ArrowLeft", "ArrowLeft", &["Alt"], ""),
        ("1", "Digit1", "1", &[], "1"),
        ("!", "Digit1", "!", &["Shift"], "!"),
        ("A", "KeyA", "A", &["Shift"], "A"),
        ("x", "KeyX", "x", &[], "x"),
        ("+", "Equal", "+", &["Shift"], "+"),
        ("ctrl++", "Equal", "+", &["Control", "Shift"], "+"),
    ];
    for &(input, code, key, mods, text) in cases {
        let ev = parse_special_key(input)
            .unwrap_or_else(|| panic!("parse_special_key({input:?}) = None"));
        let want_mods: Vec<String> = mods.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(
            (&ev.code[..], &ev.key[..], &ev.mods, &ev.text[..]),
            (code, key, &want_mods, text),
            "parse_special_key({input:?})"
        );
    }

    for literal in ["-N2", "not-a-key", ""] {
        assert!(
            parse_special_key(literal).is_none(),
            "parse_special_key({literal:?}) should fall back to literal"
        );
    }
}

#[test]
fn test_caller_env() {
    let huge = format!("HUGE={}", "x".repeat(130 * 1024));
    let entries: Vec<&OsStr> = vec![
        OsStr::new("FOO=bar=baz"),
        OsStr::new("EMPTY="),
        OsStr::new("HTTPS_PROXY=http://127.0.0.1:8080"),
        OsStr::new("CLAUDE_CONFIG_DIR=/tmp/user-claude-cfg"),
        OsStr::new("ANTIGRAVITY_APP_DATA_DIR=/tmp/agy-data"),
        OsStr::new("RMUXAI_UNIT_PREFIX=custom-rmux"),
        OsStr::new("RMUXAI_TEST_TERMD_DIR=/tmp/test-termd"),
        OsStr::new("RMUXAI_TEST_OWN_TERMD_DIR=/tmp/test-own-termd"),
        OsStr::new("G3D_BIN=/usr/local/bin/g3d"),
        OsStr::new("G3D_TERMD_BIN=/usr/local/bin/g3d-termd"),
        OsStr::new("G3D_SESSION=old-session"),
        OsStr::new("GOMUXAI_TERMD_NS=stale-ns"),
        OsStr::new("GOMUXAI_DATA_DIR=/tmp/old-gomuxai"),
        OsStr::new("RMUXAI_TERMD_NS=agents"),
        OsStr::new("RMUXAI_DISPLAY_NS=stale-display"),
        OsStr::new("RMUXAI_X=stale-rmuxai"),
        OsStr::new("RMUXAI_PRACTICE_VER=v99"),
        OsStr::new("AGENT_NAME=parent"),
        OsStr::new("AGENT_HOST=old-host"),
        OsStr::new("AI_AGENT=claude"),
        OsStr::new("CLAUDECODE=1"),
        OsStr::new("CLAUDE_PID=12345"),
        OsStr::new("CLAUDE_EFFORT=high"),
        OsStr::new("CLAUDE_CODE_SESSION_ID=sess-1"),
        OsStr::new("CLAUDE_CODE_EXECPATH=/opt/claude"),
        OsStr::new("CLAUDE_CODE_CHILD_SESSION=1"),
        OsStr::new("CLAUDE_CODE_CHILD_NOTES_DIR=/tmp/notes"),
        OsStr::new("CLAUDE_CODE_SESSION_ATTENDED=1"),
        OsStr::new("CLAUDE_CODE_MESSAGING_TOKEN=secret-msg-token"),
        OsStr::new("CLAUDE_CODE_MESSAGING_SOCKET=/tmp/msg.sock"),
        OsStr::new("ANTIGRAVITY_CSRF_TOKEN=tok"),
        OsStr::new("ANTIGRAVITY_FUTURE_SESSION=future"),
        OsStr::new("AGY_SESSION_ID=agy-1"),
        OsStr::new("BASH_FUNC_fn%%=() { :; }"),
        OsStr::new("BAD-NAME=1"),
        OsStr::from_bytes(b"INVALID_UTF8=\xff"),
        OsStr::new("NUL_VAL=abc\0def"),
        OsStr::new(&huge),
        OsStr::new(
            "G3D_RELAY_TOKEN=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ),
        OsStr::new("G3D_RELAY_TOKEN_DIR=/var/tmp/relay-tokens"),
        OsStr::new("G3D_RELAY_PORT=8080"),
        OsStr::new("G3D_TERMD_DIR=/var/tmp/g3d-501"),
        OsStr::new("G3D_TERMD_SOCKET=/var/tmp/g3d-501/termd-wall.sock"),
        OsStr::new("G3D_TERMD_ID=pane-1"),
        OsStr::new("G3D_TERMD_CONFIG=/var/tmp/termd.toml"),
        OsStr::new("SHLVL=3"),
        OsStr::new("OLDPWD=/var/tmp/prev"),
        OsStr::new("PWD=/var/tmp/curr"),
        OsStr::new("_=/usr/bin/env"),
    ];
    let got = caller_env(entries);
    assert_eq!(got.get("FOO").map(String::as_str), Some("bar=baz"));
    assert_eq!(got.get("EMPTY").map(String::as_str), Some(""));
    assert_eq!(
        got.get("HTTPS_PROXY").map(String::as_str),
        Some("http://127.0.0.1:8080")
    );
    assert_eq!(
        got.get("CLAUDE_CONFIG_DIR").map(String::as_str),
        Some("/tmp/user-claude-cfg")
    );
    assert_eq!(
        got.get("ANTIGRAVITY_APP_DATA_DIR").map(String::as_str),
        Some("/tmp/agy-data")
    );
    assert_eq!(
        got.get("RMUXAI_UNIT_PREFIX").map(String::as_str),
        Some("custom-rmux")
    );
    assert_eq!(
        got.get("RMUXAI_TEST_TERMD_DIR").map(String::as_str),
        Some("/tmp/test-termd")
    );
    assert_eq!(
        got.get("RMUXAI_TEST_OWN_TERMD_DIR").map(String::as_str),
        Some("/tmp/test-own-termd")
    );

    for rejected in [
        "BASH_FUNC_fn%%",
        "BAD-NAME",
        "INVALID_UTF8",
        "NUL_VAL",
        "HUGE",
        "G3D_BIN",
        "G3D_TERMD_BIN",
        "G3D_SESSION",
        "G3D_RELAY_TOKEN",
        "G3D_RELAY_TOKEN_DIR",
        "G3D_RELAY_PORT",
        "G3D_TERMD_DIR",
        "G3D_TERMD_SOCKET",
        "G3D_TERMD_ID",
        "G3D_TERMD_CONFIG",
        "GOMUXAI_TERMD_NS",
        "GOMUXAI_DATA_DIR",
        "RMUXAI_TERMD_NS",
        "RMUXAI_DISPLAY_NS",
        "RMUXAI_X",
        "RMUXAI_PRACTICE_VER",
        "AGENT_NAME",
        "AGENT_HOST",
        "AI_AGENT",
        "CLAUDECODE",
        "CLAUDE_PID",
        "CLAUDE_EFFORT",
        "CLAUDE_CODE_SESSION_ID",
        "CLAUDE_CODE_EXECPATH",
        "CLAUDE_CODE_CHILD_SESSION",
        "CLAUDE_CODE_CHILD_NOTES_DIR",
        "CLAUDE_CODE_SESSION_ATTENDED",
        "CLAUDE_CODE_MESSAGING_TOKEN",
        "CLAUDE_CODE_MESSAGING_SOCKET",
        "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_FUTURE_SESSION",
        "AGY_SESSION_ID",
        "SHLVL",
        "OLDPWD",
        "PWD",
        "_",
    ] {
        assert!(
            !got.contains_key(rejected),
            "{rejected} should be excluded from caller_env"
        );
    }
}

#[test]
fn test_create_session_scrubs_relay_and_termd_vars_from_wire() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-env-");
    let ns = "agents";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let ln = UnixListener::bind(&sock_path).unwrap();
    let ln_clone = ln.try_clone().unwrap();

    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let Ok((mut conn, _)) = ln_clone.accept() else {
            return;
        };
        let Some(f) = read_one_frame(&mut conn) else {
            return;
        };
        if f.ty != ty::HELLO {
            return;
        }
        let welcome = json!({
            "proto": [1, 5],
            "daemon": "g3d-termd/mock",
            "engine": "mock",
            "ns": ns,
            "pid": std::process::id(),
            "features": ["status"],
            "max_frame": frame::DEFAULT_MAX_FRAME,
            "instance": "inst-mock",
        });
        if conn
            .write_all(&frame::encode_json(ty::WELCOME, 0, &welcome))
            .is_err()
        {
            return;
        }
        let Some(req_frame) = read_one_frame(&mut conn) else {
            return;
        };
        if req_frame.ty != ty::REQUEST {
            return;
        }
        let req: Value = serde_json::from_slice(&req_frame.payload).unwrap();
        let reply = json!({"req": req["req"], "ok": true});
        let _ = conn.write_all(&frame::encode_json(ty::REPLY, 0, &reply));
        let _ = tx.send(req);
    });

    let bin_dir = ShortDir::new("gmxt-bin-");
    let fake_bin = bin_dir.path().join("fake-g3d-termd");
    agent_base::util::write_exec_script(&fake_bin, "#!/bin/sh\nexit 1\n", 0o700).unwrap();

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");
    env.set("G3D_TERMD_ID", "caller-pane");
    env.set("G3D_RELAY_TOKEN", "secret-capability-token");
    env.set("G3D_RELAY_TOKEN_DIR", "/var/tmp/secret-token-dir");
    env.set("SHLVL", "4");
    env.set("OLDPWD", "/var/tmp/old");
    // Friction #72: stale tool-namespace (GOMUXAI_*, RMUXAI_*, G3D_*) and
    // parent-agent / harness session vars must never propagate into child
    // env_base, while explicit create.env values and user config vars stay intact.
    env.set("GOMUXAI_TERMD_NS", "stale-gomuxai-ns");
    env.set("RMUXAI_TERMD_NS", "stale-caller-ns");
    env.set("RMUXAI_X", "stale-rmuxai-x");
    env.set("RMUXAI_PRACTICE_DIR", "/tmp/old-practice");
    env.set("RMUXAI_PRACTICE_VER", "v99");
    env.set("G3D_SESSION", "stale-g3d-session");
    env.set("G3D_BIN", "/stale/g3d");
    env.set("AGENT_NAME", "parent-agent");
    env.set("AGENT_HOST", "stale-host");
    env.set("AI_AGENT", "claude");
    env.set("CLAUDECODE", "1");
    env.set("CLAUDE_CODE_SESSION_ID", "parent-claude-sess");
    env.set("ANTIGRAVITY_CSRF_TOKEN", "parent-secret");
    env.set("ANTIGRAVITY_CONVERSATION_ID", "parent-conv");
    env.set("AGY_SESSION_ID", "parent-agy-sess");
    env.set("CLAUDE_CONFIG_DIR", "/tmp/user-claude-cfg");
    env.set("ANTIGRAVITY_APP_DATA_DIR", "/tmp/user-agy-data");

    let c = Client::new(Options {
        namespace: ns.to_owned(),
        daemon_bin: fake_bin.to_string_lossy().into_owned(),
        ..Default::default()
    })
    .unwrap();

    let req_env = HashMap::from([
        ("AGENT_NAME".to_owned(), "worker".to_owned()),
        ("AGENT_HOST".to_owned(), "live-host".to_owned()),
        ("RMUXAI_TERMD_NS".to_owned(), "agents".to_owned()),
        ("G3D_TERMD_BIN".to_owned(), "/opt/bin/g3d-termd".to_owned()),
        ("G3D_BIN".to_owned(), "/opt/bin/g3d".to_owned()),
        ("G3D_RELAY_TOKEN".to_owned(), "req-leak".to_owned()),
        ("G3D_RELAY_TOKEN_DIR".to_owned(), "/req-leak".to_owned()),
        ("G3D_TERMD_DIR".to_owned(), "/req-leak".to_owned()),
        ("G3D_TERMD_CONFIG".to_owned(), "/req-leak".to_owned()),
        ("G3D_TERMD_SOCKET".to_owned(), "/req-leak".to_owned()),
        ("G3D_TERMD_ID".to_owned(), "req-leak".to_owned()),
        ("PWD".to_owned(), "/req-leak".to_owned()),
    ]);
    c.create_session("worker", &req_env).unwrap();

    let req = rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let env_base = req["env_base"].as_object().unwrap();
    for forbidden in [
        "G3D_RELAY_TOKEN",
        "G3D_RELAY_TOKEN_DIR",
        "G3D_TERMD_DIR",
        "G3D_TERMD_SOCKET",
        "G3D_TERMD_ID",
        "G3D_SESSION",
        "G3D_BIN",
        "SHLVL",
        "OLDPWD",
        "PWD",
        "_",
        "GOMUXAI_TERMD_NS",
        "RMUXAI_TERMD_NS",
        "RMUXAI_X",
        "RMUXAI_PRACTICE_DIR",
        "RMUXAI_PRACTICE_VER",
        "AGENT_NAME",
        "AGENT_HOST",
        "AI_AGENT",
        "CLAUDECODE",
        "CLAUDE_CODE_SESSION_ID",
        "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_CONVERSATION_ID",
        "AGY_SESSION_ID",
    ] {
        assert!(
            !env_base.contains_key(forbidden),
            "create.env_base leaked {forbidden}"
        );
    }
    assert_eq!(
        env_base.get("CLAUDE_CONFIG_DIR").and_then(Value::as_str),
        Some("/tmp/user-claude-cfg")
    );
    assert_eq!(
        env_base
            .get("ANTIGRAVITY_APP_DATA_DIR")
            .and_then(Value::as_str),
        Some("/tmp/user-agy-data")
    );

    let sent_env = req["env"].as_object().unwrap();
    assert_eq!(
        sent_env.get("AGENT_NAME").and_then(Value::as_str),
        Some("worker")
    );
    assert_eq!(
        sent_env.get("AGENT_HOST").and_then(Value::as_str),
        Some("live-host")
    );
    assert_eq!(
        sent_env.get("RMUXAI_TERMD_NS").and_then(Value::as_str),
        Some("agents")
    );
    assert_eq!(
        sent_env.get("G3D_TERMD_BIN").and_then(Value::as_str),
        Some("/opt/bin/g3d-termd")
    );
    assert_eq!(
        sent_env.get("G3D_BIN").and_then(Value::as_str),
        Some("/opt/bin/g3d")
    );
    for forbidden in [
        "G3D_RELAY_TOKEN",
        "G3D_RELAY_TOKEN_DIR",
        "G3D_TERMD_DIR",
        "G3D_TERMD_CONFIG",
        "G3D_TERMD_SOCKET",
        "G3D_TERMD_ID",
        "PWD",
    ] {
        assert!(
            !sent_env.contains_key(forbidden),
            "create.env leaked {forbidden}"
        );
    }
    drop(ln);
}

fn start_impostor_listener(sock_path: &Path) -> (UnixListener, mpsc::Receiver<()>) {
    let ln = UnixListener::bind(sock_path).unwrap();
    let ln_clone = ln.try_clone().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        if let Ok((conn, _)) = ln_clone.accept() {
            drop(conn);
            let _ = tx.try_send(());
        }
    });
    (ln, rx)
}

#[test]
fn test_socket_trust_fails_closed_on_unsafe_dir_and_symlink() {
    let mut env = EnvGuard::lock();
    let ns = "agents";
    let bin_dir = ShortDir::new("gmxt-fbin-");
    let spawn_marker = bin_dir.path().join("daemon-spawned");
    let fake_bin = bin_dir.path().join("fake-g3d-termd");
    agent_base::util::write_exec_script(
        &fake_bin,
        &format!("#!/bin/sh\ntouch '{}'\nexit 0\n", spawn_marker.display()),
        0o700,
    )
    .unwrap();

    let assert_fails_closed = |env: &mut EnvGuard, sock_dir: &str| {
        env.set("G3D_TERMD_DIR", sock_dir);
        env.set(TEST_SERVER_ENV, sock_dir);
        env.remove("G3D_TERMD_SOCKET");

        let c = Client::new(Options {
            namespace: ns.to_owned(),
            daemon_bin: fake_bin.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .unwrap();

        let err = c.status().unwrap_err();
        assert!(
            is_unsafe_socket(&err),
            "status({sock_dir:?}) = {err}, want UnsafeSocketError"
        );

        let start = Instant::now();
        let err = c.create_session("sess", &HashMap::new()).unwrap_err();
        assert!(
            is_unsafe_socket(&err),
            "create_session({sock_dir:?}) = {err}, want UnsafeSocketError"
        );
        assert!(
            start.elapsed() <= Duration::from_secs(1),
            "create_session({sock_dir:?}) took {:?}",
            start.elapsed()
        );
        assert!(
            !spawn_marker.exists(),
            "create_session({sock_dir:?}) spawned daemon despite unsafe socket directory"
        );

        let sock_path = Path::new(sock_dir).join(format!("termd-{ns}.sock"));
        let err = stop_socket(&sock_path).unwrap_err();
        assert!(is_unsafe_socket(&err), "stop_socket({sock_path:?}) = {err}");
    };

    // mode_0755
    {
        let dir = ShortDir::new("gmxt755-");
        let (_ln, accepted) = start_impostor_listener(&dir.path().join(format!("termd-{ns}.sock")));
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_fails_closed(&mut env, &dir.path().to_string_lossy());
        assert!(
            accepted.try_recv().is_err(),
            "connected to impostor socket inside 0755 dir"
        );
    }

    // symlink_and_dangling (including trailing slash!)
    {
        let real_dir = ShortDir::new("gmxtreal-");
        let (_ln, accepted) =
            start_impostor_listener(&real_dir.path().join(format!("termd-{ns}.sock")));

        let parent = ShortDir::new("gmxtlnk-");
        let link_dir = parent.path().join("socklink");
        std::os::unix::fs::symlink(real_dir.path(), &link_dir).unwrap();
        let dangling_dir = parent.path().join("dangling");
        std::os::unix::fs::symlink(parent.path().join("missing"), &dangling_dir).unwrap();

        let candidates = [
            link_dir.to_string_lossy().into_owned(),
            format!("{}/", link_dir.display()),
            dangling_dir.to_string_lossy().into_owned(),
        ];
        for candidate in &candidates {
            assert_fails_closed(&mut env, candidate);
        }
        assert!(
            accepted.try_recv().is_err(),
            "connected to impostor socket through symlinked G3D_TERMD_DIR"
        );
    }
}

#[test]
fn test_resolve_terminal_cwd() {
    let base = ShortDir::new("gmxt-cwd-");
    let spaced = base.path().join("sub dir");
    std::fs::create_dir_all(&spaced).unwrap();

    // macOS zsh OSC 7 reports file://<host>/<escaped-path>.
    let osc7 = format!(
        "file://some-host{}",
        spaced.to_string_lossy().replace(' ', "%20")
    );
    assert_eq!(
        resolve_terminal_cwd(&osc7, "/var/tmp"),
        spaced.to_string_lossy()
    );
    assert_eq!(
        resolve_terminal_cwd(
            "file://some-host/nonexistent/path/xyz",
            &spaced.to_string_lossy()
        ),
        spaced.to_string_lossy()
    );
}

#[test]
fn test_new_client_lazy_daemon_binary() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-lazy-");
    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");
    env.set("G3D_TERMD_BIN", "/nonexistent/g3d-termd");

    // Client::new and read-only status succeed without resolving daemon_binary.
    let c = Client::new(Options {
        namespace: "agents".to_owned(),
        ..Default::default()
    })
    .unwrap();
    let st = c.status().unwrap();
    assert!(st.terminals.is_empty());

    let err = c.create_session("w", &HashMap::new()).unwrap_err();
    assert!(
        err.to_string().contains("G3D_TERMD_BIN"),
        "create_session with bad G3D_TERMD_BIN = {err}"
    );
}

#[test]
fn test_session_env_prefers_request_and_redials_on_busy() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-senv-");
    let ns = "agents";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let ln = UnixListener::bind(&sock_path).unwrap();
    let ln_clone = ln.try_clone().unwrap();

    std::thread::spawn(move || {
        // Attempt 1: simulate transient daemon busy/restarting frame on handshake.
        if let Ok((mut c1, _)) = ln_clone.accept() {
            let _ = read_one_frame(&mut c1);
            let busy = json!({"code": "restarting", "message": "brain restarting"});
            let _ = c1.write_all(&frame::encode_json(ty::ERROR, 0, &busy));
        }
        // Attempt 2: serve WELCOME and op "env" with base PATH before request PATH.
        let Ok((mut c2, _)) = ln_clone.accept() else {
            return;
        };
        if read_one_frame(&mut c2).is_none() {
            return;
        }
        let welcome = json!({
            "proto": [1, 5],
            "daemon": "g3d-termd/mock",
            "engine": "mock",
            "ns": ns,
            "pid": std::process::id(),
            "features": ["status", "env"],
            "max_frame": frame::DEFAULT_MAX_FRAME,
            "instance": "inst-mock",
        });
        let _ = c2.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome));
        let Some(req_frame) = read_one_frame(&mut c2) else {
            return;
        };
        let req: Value = serde_json::from_slice(&req_frame.payload).unwrap();
        let reply = json!({
            "req": req["req"],
            "ok": true,
            "env": [
                {"name": "PATH", "value": "/usr/bin:/bin", "source": "caller"},
                {"name": "BASE_ONLY", "value": "from-base", "source": "caller"},
                {"name": "PATH", "value": "/opt/worktree/bin:/usr/bin:/bin", "source": "request"},
            ],
        });
        let _ = c2.write_all(&frame::encode_json(ty::REPLY, 0, &reply));
    });

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");

    let c = Client::new(Options {
        namespace: ns.to_owned(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        c.session_env("agent-x", "PATH"),
        "/opt/worktree/bin:/usr/bin:/bin"
    );
    drop(ln);
}

#[test]
fn test_respawn_pane_preserves_base_and_request_env() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-resp-");
    let ns = "agents";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let ln = UnixListener::bind(&sock_path).unwrap();
    let ln_clone = ln.try_clone().unwrap();

    let work_dir = ShortDir::new("gmxt-work-");
    let work_dir_str = work_dir.path().to_string_lossy().into_owned();
    let (tx, rx) = mpsc::sync_channel(1);

    std::thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut conn, _)) = ln_clone.accept() else {
                return;
            };
            if read_one_frame(&mut conn).is_none() {
                continue;
            }
            let welcome = json!({
                "proto": [1, 5],
                "daemon": "g3d-termd/mock",
                "engine": "mock",
                "ns": ns,
                "pid": std::process::id(),
                "features": ["status", "env"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-mock",
            });
            let _ = conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome));
            let Some(req_frame) = read_one_frame(&mut conn) else {
                continue;
            };
            let req: Value = serde_json::from_slice(&req_frame.payload).unwrap();
            let reply = match req["op"].as_str() {
                Some("status") => json!({
                    "req": req["req"],
                    "ok": true,
                    "status": {
                        "daemon": {"ns": ns},
                        "terminals": [
                            {"id": "rmux-bus", "handle": 1, "pid": 4321, "cwd": work_dir_str},
                        ],
                    },
                }),
                Some("env") => json!({
                    "req": req["req"],
                    "ok": true,
                    "env": [
                        {"name": "AQUA_CONTEXT", "value": "kept-from-gui", "source": "caller"},
                        {"name": "AGENT_HOST", "value": "mac", "source": "request"},
                        {"name": "G3D_TERMD_ID", "value": "rmux-bus", "source": "termd"},
                    ],
                }),
                Some("kill") => json!({"req": req["req"], "ok": true}),
                Some("create") => {
                    let _ = tx.send(req.clone());
                    json!({"req": req["req"], "ok": true})
                }
                _ => json!({"req": req["req"], "ok": true}),
            };
            let _ = conn.write_all(&frame::encode_json(ty::REPLY, 0, &reply));
        }
    });

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");
    env.set("SSH_ONLY_VAR", "from-ssh-caller");

    let c = Client::new(Options {
        namespace: ns.to_owned(),
        ..Default::default()
    })
    .unwrap();
    c.respawn_pane("rmux-bus").unwrap();

    let created = rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let env_base = created["env_base"].as_object().unwrap();
    assert_eq!(
        env_base.get("AQUA_CONTEXT").and_then(Value::as_str),
        Some("kept-from-gui")
    );
    assert!(
        !env_base.contains_key("SSH_ONLY_VAR"),
        "env_base replaced with SSH caller's environment: {env_base:?}"
    );
    assert!(
        !env_base.contains_key("G3D_TERMD_ID"),
        "env_base leaked layer-6 G3D_TERMD_ID: {env_base:?}"
    );
    let req_env = created["env"].as_object().unwrap();
    assert_eq!(
        req_env.get("AGENT_HOST").and_then(Value::as_str),
        Some("mac")
    );
    drop(ln);
}

// --- Ported tests from internal/termdwire/termdwire_test.go ---

#[test]
fn test_socket_dir_and_paths() {
    let mut env = EnvGuard::lock();

    assert_eq!(
        g3d::paths::socket_dir_for(Some(PathBuf::from("/run/user/1000")), 1000),
        PathBuf::from("/run/user/1000/g3d")
    );
    assert_eq!(
        g3d::paths::socket_dir_for(None, 501),
        PathBuf::from("/tmp/g3d-501")
    );

    env.remove("G3D_TERMD_DIR");
    env.set("XDG_RUNTIME_DIR", "/nonexistent/runtime");
    env.set("TMPDIR", "/nonexistent/tmp");
    let desktop = socket_dir();
    env.remove("XDG_RUNTIME_DIR");
    env.remove("TMPDIR");
    let stripped = socket_dir();
    assert_eq!(
        desktop, stripped,
        "socket_dir varied with XDG_RUNTIME_DIR/TMPDIR"
    );

    env.set("G3D_TERMD_DIR", "/var/tmp/custom-g3d");
    assert_eq!(
        socket_path("agents"),
        PathBuf::from("/var/tmp/custom-g3d/termd-agents.sock")
    );
    assert_eq!(
        log_path("agents"),
        PathBuf::from("/var/tmp/custom-g3d/termd-agents.log")
    );

    env.remove("G3D_TERMD_DIR");
    env.set("XDG_STATE_HOME", "/var/tmp/xdg-state");
    assert_eq!(
        log_path("agents"),
        PathBuf::from("/var/tmp/xdg-state/g3d/termd-agents.log")
    );

    env.remove("XDG_STATE_HOME");
    env.set("HOME", "/var/tmp/fakehome");
    assert_eq!(
        log_path("agents"),
        PathBuf::from("/var/tmp/fakehome/.local/state/g3d/termd-agents.log")
    );
}

#[test]
fn test_daemon_env() {
    let input = [
        "PATH=/usr/bin:/bin",
        "G3D_TERMD_DIR=/var/tmp/g3d-keep",
        "G3D_TERMD_SOCKET=/var/tmp/g3d-keep/termd-wall.sock",
        "G3D_TERMD_ID=pane-1",
        "G3D_RELAY_TOKEN=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "G3D_RELAY_PORT=8080",
        "KEEP_VAR=G3D_RELAY_TOKEN=value_not_key",
    ];
    let got = daemon_env(input);
    let want = vec![
        "PATH=/usr/bin:/bin".to_owned(),
        "G3D_TERMD_DIR=/var/tmp/g3d-keep".to_owned(),
        "KEEP_VAR=G3D_RELAY_TOKEN=value_not_key".to_owned(),
    ];
    assert_eq!(got, want);
}

#[test]
fn test_security_rejects_0755_socket_dir() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("tw755-");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    let ns = "sec755";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let (_ln, got_hello) = start_mock_welcome_server(&sock_path, ns);

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");

    assert!(is_unsafe_socket(&check_socket_dir(dir.path()).unwrap_err()));
    assert!(is_unsafe_socket(&dial_namespace(ns).err().unwrap()));
    assert!(is_unsafe_socket(&stop_socket(&sock_path).unwrap_err()));

    let marker = dir.path().join("spawned");
    let fake_bin = dir.path().join("fake-termd");
    agent_base::util::write_exec_script(
        &fake_bin,
        &format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
        0o700,
    )
    .unwrap();

    let start = Instant::now();
    let err = ensure_daemon_with_bin(ns, &fake_bin).err().unwrap();
    assert!(is_unsafe_socket(&err), "ensure_daemon(0755) = {err}");
    assert!(start.elapsed() <= Duration::from_secs(1));
    assert!(
        !marker.exists(),
        "ensure_daemon executed binary despite 0755 socket dir"
    );
    assert!(
        got_hello.try_recv().is_err(),
        "connected to socket inside 0755 dir"
    );
}

#[test]
fn test_security_rejects_symlink_socket_dir_and_missing_is_not_running() {
    let mut env = EnvGuard::lock();
    let real_dir = ShortDir::new("twreal-");
    let parent = ShortDir::new("twlnk-");
    let link_dir = parent.path().join("socklink");
    std::os::unix::fs::symlink(real_dir.path(), &link_dir).unwrap();
    let dangling_dir = parent.path().join("dangling");
    std::os::unix::fs::symlink(parent.path().join("does-not-exist"), &dangling_dir).unwrap();

    let ns = "seclnk";
    let (_ln, got_hello) =
        start_mock_welcome_server(&real_dir.path().join(format!("termd-{ns}.sock")), ns);
    let fake_bin = parent.path().join("never-run");

    let candidates = [
        link_dir.to_string_lossy().into_owned(),
        format!("{}/", link_dir.display()),
        dangling_dir.to_string_lossy().into_owned(),
    ];
    for candidate in &candidates {
        env.set("G3D_TERMD_DIR", candidate);
        env.set(TEST_SERVER_ENV, candidate);
        env.remove("G3D_TERMD_SOCKET");
        assert!(is_unsafe_socket(
            &check_socket_dir(Path::new(candidate)).unwrap_err()
        ));
        assert!(is_unsafe_socket(&dial_namespace(ns).err().unwrap()));
        assert!(is_unsafe_socket(
            &ensure_daemon_with_bin(ns, &fake_bin).err().unwrap()
        ));
    }
    assert!(
        got_hello.try_recv().is_err(),
        "connected through symlinked socket directory"
    );

    // Missing directory must report NotFound -> NotRunningError (not UnsafeSocketError).
    let missing_dir = parent.path().join("missing-subdir");
    let err = check_socket_dir(&missing_dir).unwrap_err();
    assert!(!is_unsafe_socket(&err));
    assert!(err.chain().any(|e| {
        e.downcast_ref::<std::io::Error>()
            .is_some_and(|ioe| ioe.kind() == std::io::ErrorKind::NotFound)
    }));

    env.set("G3D_TERMD_DIR", &missing_dir);
    env.set(TEST_SERVER_ENV, &missing_dir);
    assert!(is_not_running(&dial_namespace(ns).err().unwrap()));
}

#[test]
fn test_security_accepts_0700_same_uid_and_verifies_peer_creds() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("twok-");
    let ns = "secok";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let (_ln, got_hello) = start_mock_welcome_server(&sock_path, ns);

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");

    let mut c = dial_namespace(ns).unwrap();
    assert_eq!(c.welcome.daemon, "g3d-termd/test");
    assert_eq!(c.welcome.instance.as_deref(), Some("inst-test"));
    let hello = got_hello.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(hello["client"].as_str(), Some("rmuxai"));

    let reply: Value = c.request(g3d_wire::Op::Ping).unwrap();
    assert_eq!(reply["op"].as_str(), Some("ping"));
    drop(c);

    // stop_socket on non-existent socket returns Ok(()).
    stop_socket(dir.path().join("termd-absent.sock")).unwrap();

    // verify_peer_creds and verify_peer_creds_for_uid(uid + 1) on live Unix socket.
    let mismatch_sock = dir.path().join("peercred.sock");
    let peer_ln = UnixListener::bind(&mismatch_sock).unwrap();
    let peer_ln_clone = peer_ln.try_clone().unwrap();
    let accept_handle = std::thread::spawn(move || peer_ln_clone.accept().ok());
    let raw_conn = UnixStream::connect(&mismatch_sock).unwrap();

    verify_peer_creds(&raw_conn).unwrap();
    let uid = rustix::process::getuid().as_raw();
    let err = verify_peer_creds_for_uid(&raw_conn, uid.wrapping_add(1)).unwrap_err();
    assert!(is_unsafe_socket(&err));
    drop(raw_conn);
    drop(accept_handle.join());
    drop(peer_ln);
}

#[test]
fn test_handshake_early_brain_failed() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("twerr-");
    let ns = "earlyerr";
    let sock_path = dir.path().join(format!("termd-{ns}.sock"));
    let ln = UnixListener::bind(&sock_path).unwrap();
    let ln_clone = ln.try_clone().unwrap();
    std::thread::spawn(move || {
        if let Ok((mut conn, _)) = ln_clone.accept() {
            let err_payload = WireError::new("brain_failed", "brain crashed");
            let _ = conn.write_all(&frame::encode_json(ty::ERROR, 0, &err_payload));
        }
    });

    env.set("G3D_TERMD_DIR", dir.path());
    env.set(TEST_SERVER_ENV, dir.path());
    env.remove("G3D_TERMD_SOCKET");

    let err = dial_namespace(ns).err().unwrap();
    assert!(
        is_wire_code(&err, "brain_failed"),
        "dial(early ERROR) = {err}"
    );
    drop(ln);
}

#[test]
fn test_security_ensure_daemon_strips_relay_and_termd_vars() {
    let mut env = EnvGuard::lock();
    let base = ShortDir::new("twenv-");
    let sock_dir = base.path().join("run");
    let ns = "envscrub";
    let env_out = base.path().join("daemon.env");
    let fake_daemon = base.path().join("fake-g3d-termd");

    // Dump environment to `env_out`; ensure_daemon will fail fast once fake_daemon exits,
    // after we verify the spawned child's environment was scrubbed.
    let script = format!(
        "#!/bin/sh\nmkdir -m 0700 -p '{}'\nenv > '{}'\nexit 1\n",
        sock_dir.display(),
        env_out.display()
    );
    agent_base::util::write_exec_script(&fake_daemon, &script, 0o700).unwrap();

    // Start a thread that brings up the mock welcome socket right after fake_daemon creates sock_dir,
    // so ensure_daemon succeeds immediately without waiting the full 3s timeout!
    let sock_dir_bg = sock_dir.clone();
    let sock_path_bg = sock_dir.join(format!("termd-{ns}.sock"));
    let server_thread = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !sock_dir_bg.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        if !sock_dir_bg.exists() {
            return None;
        }
        let (ln, _rx) = start_mock_welcome_server(&sock_path_bg, ns);
        Some(ln)
    });

    let secret = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
    env.set("G3D_TERMD_DIR", &sock_dir);
    env.set(TEST_SERVER_ENV, &sock_dir);
    env.set("G3D_RELAY_TOKEN", secret);
    env.set("G3D_RELAY_EXTRA", "relay-control");
    env.set("G3D_TERMD_SOCKET", "/var/tmp/outer.sock");
    env.set("G3D_TERMD_ID", "outer-pane");
    env.set("G3D_TEST_KEEP_MARKER", "kept-ok");

    let c = ensure_daemon_with_bin(ns, &fake_daemon).unwrap();
    drop(c);
    let _ln = server_thread.join().unwrap();

    let env_dump = std::fs::read_to_string(&env_out).unwrap();
    for forbidden in [
        "G3D_RELAY_TOKEN=",
        secret,
        "G3D_RELAY_EXTRA=",
        "G3D_TERMD_SOCKET=",
        "G3D_TERMD_ID=",
    ] {
        assert!(
            !env_dump.contains(forbidden),
            "spawned daemon inherited {forbidden:?}:\n{env_dump}"
        );
    }
    assert!(
        env_dump.contains("G3D_TEST_KEEP_MARKER=kept-ok"),
        "env dump:\n{env_dump}"
    );
    assert!(
        env_dump.contains(&format!("G3D_TERMD_DIR={}", sock_dir.display())),
        "env dump:\n{env_dump}"
    );
}

#[test]
fn test_security_read_owned_regular_file_rejects_symlink_and_fifo() {
    let dir = ShortDir::new("twlog-");
    let reg = dir.path().join("real.log");
    std::fs::write(&reg, b"alpha\nbeta\ngamma\n").unwrap();

    let got = read_owned_regular_file(&reg, 64 << 10).unwrap();
    assert_eq!(got, b"alpha\nbeta\ngamma\n");
    let tail = read_owned_regular_file(&reg, 6).unwrap();
    assert_eq!(tail, b"gamma\n");

    let link = dir.path().join("symlink.log");
    std::os::unix::fs::symlink(&reg, &link).unwrap();
    assert!(read_owned_regular_file(&link, 64 << 10).is_err());

    let fifo = dir.path().join("pipe.log");
    let c_fifo = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    // SAFETY: `c_fifo` is a valid NUL-terminated path inside our private temp dir.
    let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");

    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = tx.send(read_owned_regular_file(&fifo, 64 << 10));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("read_owned_regular_file blocked on FIFO without a writer");
    assert!(res.is_err(), "read_owned_regular_file(fifo) succeeded");
}

// --- Regression tests for the cross-model review of termd and claudereg ---

/// Points the guard and `G3D_TERMD_DIR` at `dir`, as `testing::setup` does.
fn use_private_dir(env: &mut EnvGuard, dir: &Path) {
    env.set("G3D_TERMD_DIR", dir);
    env.set(TEST_SERVER_ENV, dir);
    env.remove("G3D_TERMD_SOCKET");
}

fn write_script(path: &Path, body: &str) {
    agent_base::util::write_exec_script(path, &format!("#!/bin/sh\n{body}\n"), 0o700).unwrap();
}

/// `{:#}` (how the CLI prints errors) gives Go's `%v` text, each cause once.
#[test]
fn test_wrapped_errors_print_their_cause_once() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-wrap-");
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    use_private_dir(&mut env, dir.path());
    let ns = "wrap";
    let sock = dir.path().join(format!("termd-{ns}.sock"));
    let cause = format!(
        "unsafe termd socket: socket directory {} has unsafe mode 0755 (group/other access must be 0)",
        dir.path().display()
    );

    let err = stop_socket(&sock).unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!("termd at {}: {cause}", sock.display())
    );
    assert!(is_unsafe_socket(&err), "the cause left the chain: {err:#}");

    // A wrap of a wrap.
    let c = Client::new(Options {
        namespace: ns.to_owned(),
        ..Default::default()
    })
    .unwrap();
    let err = c.capture("x", 0).unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!("capturing pane: termd at {}: {cause}", sock.display())
    );
    assert!(is_unsafe_socket(&err));
}

/// A daemon that is alive but doesn't accept (hung, SIGSTOP) must not hang
/// the dial: Go's `net.DialTimeout(..., 2s)`.
#[test]
fn test_dial_gives_up_on_a_daemon_that_does_not_accept() {
    use rustix::net::{AddressFamily, SocketAddrUnix, SocketType};
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-full-");
    let ns = "full";
    let sock = dir.path().join(format!("termd-{ns}.sock"));
    let listener = rustix::net::socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
    rustix::net::bind(&listener, &SocketAddrUnix::new(&sock).unwrap()).unwrap();
    rustix::net::listen(&listener, 0).unwrap();
    use_private_dir(&mut env, dir.path());

    // Fill the accept queue; nothing ever accepts.
    let mut held = Vec::new();
    for _ in 0..16 {
        match connect_unix(&sock, Duration::from_millis(200)) {
            Ok(s) => held.push(s),
            Err(_) => break,
        }
    }

    let (tx, rx) = mpsc::channel();
    let start = Instant::now();
    std::thread::spawn(move || {
        let _ = tx.send(dial_namespace(ns).map(|_| ()));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("dial hung on a daemon that doesn't accept");
    let err = res.expect_err("dial succeeded with nothing accepting");
    // Linux refuses a connect to a full accept queue at once, so the bound is the connect's 2 s.
    // macOS queues 128 connections however small the backlog (and refuses the next, which
    // reads as nothing listening), so 16 held ones leave room: the dial connects, and its
    // handshake gives up at the 5 s read timeout instead.
    let bound = if cfg!(target_os = "linux") {
        Duration::from_secs(3)
    } else {
        Duration::from_secs(7)
    };
    assert!(start.elapsed() <= bound, "dial took {:?}", start.elapsed());
    assert!(
        !is_not_running(&err),
        "a full queue isn't 'not running': {err:#}"
    );
    #[cfg(target_os = "linux")]
    assert_eq!(
        format!("{err:#}"),
        format!(
            "termd at {0}: dial unix {0}: connect: resource temporarily unavailable",
            sock.display()
        )
    );
    drop(held);
}

/// Go's `exec.LookPath` refuses a `g3d-termd` found through a relative `PATH`
/// entry (`exec.ErrDot`), and `findTool` then goes to the install dirs.
#[test]
fn test_daemon_binary_refuses_relative_path_entries() {
    let mut env = EnvGuard::lock();
    let base = ShortDir::new("gmxt-path-");
    let make_tool = |dir: &Path| {
        std::fs::create_dir_all(dir).unwrap();
        write_script(&dir.join("g3d-termd"), "exit 0");
    };
    let rel_target = base.path().join("rel").join("bin");
    let abs_dir = base.path().join("abs").join("bin");
    let home = base.path().join("home");
    make_tool(&rel_target);
    make_tool(&abs_dir);
    make_tool(&home.join(".local").join("bin"));

    // `rel_target` spelled relative to the current directory.
    let cwd = std::env::current_dir().unwrap();
    let ups = cwd.components().count() - 1;
    let rel: PathBuf = std::iter::repeat_n("..", ups)
        .collect::<PathBuf>()
        .join(rel_target.strip_prefix("/").unwrap());
    assert!(
        rel.is_relative() && rel.join("g3d-termd").exists(),
        "{rel:?}"
    );

    env.remove("G3D_TERMD_BIN");
    env.set("HOME", &home);
    env.set("PATH", std::env::join_paths([&rel, &abs_dir]).unwrap());
    assert_eq!(
        daemon_binary("").unwrap(),
        home.join(".local").join("bin").join("g3d-termd"),
        "a relative PATH entry was used, or the search went on past it"
    );

    env.set("PATH", std::env::join_paths([&abs_dir, &rel]).unwrap());
    assert_eq!(daemon_binary("").unwrap(), abs_dir.join("g3d-termd"));
}

/// The test-binary decision, on this executable and on made-up layouts.
#[test]
fn test_is_cargo_test_exe() {
    let exe = std::env::current_exe().unwrap();
    assert!(
        is_cargo_test_exe(&exe),
        "this test executable isn't recognised: {exe:?}"
    );

    let base = ShortDir::new("gmxt-exe-");
    let profile = base.path().join("target").join("debug");
    std::fs::create_dir_all(profile.join(".fingerprint")).unwrap();
    std::fs::create_dir_all(profile.join("deps")).unwrap();
    for test_exe in [
        "agent_service-0123456789abcdef",
        "agent-0123456789abcdef (deleted)",
    ] {
        assert!(
            is_cargo_test_exe(&profile.join("deps").join(test_exe)),
            "{test_exe}"
        );
    }
    let vendor_deps = base.path().join("vendor").join("deps");
    std::fs::create_dir_all(&vendor_deps).unwrap();
    for real in [
        profile.join("agent"),
        profile.join("deps").join("agent"),
        profile.join("deps").join("agent-0123456789ABCDEF"),
        profile.join("deps").join("agent-0123abcd"),
        vendor_deps.join("tool-0123456789abcdef"),
        base.path()
            .join("home")
            .join(".local")
            .join("bin")
            .join("agent"),
        base.path()
            .join("home")
            .join(".cargo")
            .join("bin")
            .join("agent"),
        PathBuf::from("/usr/local/bin/agent"),
    ] {
        assert!(
            !is_cargo_test_exe(&real),
            "{real:?} taken for a test binary"
        );
    }
}

/// A test can't name the user's real socket directory as its private one.
#[test]
fn test_check_test_server_refuses_the_live_socket_dir() {
    let mut env = EnvGuard::lock();
    let live = g3d::paths::socket_dir_for(
        g3d::paths::user_runtime_dir(),
        rustix::process::getuid().as_raw(),
    );
    use_private_dir(&mut env, &live);
    let err = check_test_server().unwrap_err();
    assert!(err.to_string().contains("real socket directory"), "{err:#}");
    let err = Client::new(Options::default()).unwrap_err();
    assert!(err.to_string().contains("real socket directory"), "{err:#}");
}

/// Every connection (stop_socket, the daemon start) stays inside the
/// private dir, and needs one.
#[test]
fn test_dial_refuses_a_socket_outside_the_private_dir() {
    let mut env = EnvGuard::lock();
    let private = ShortDir::new("gmxt-priv-");
    let other = ShortDir::new("gmxt-othr-");
    let ns = "outside";
    let other_sock = other.path().join(format!("termd-{ns}.sock"));
    let (_ln, got_hello) = start_mock_welcome_server(&other_sock, ns);
    use_private_dir(&mut env, private.path());

    let err = stop_socket(&other_sock).unwrap_err();
    assert!(
        format!("{err:#}").contains("outside its private socket directory"),
        "{err:#}"
    );

    let marker = private.path().join("spawned");
    let fake_bin = private.path().join("fake-termd");
    write_script(&fake_bin, &format!("touch '{}'", marker.display()));
    env.set("G3D_TERMD_DIR", other.path());
    let err = ensure_daemon_with_bin(ns, &fake_bin).err().unwrap();
    assert!(
        format!("{err:#}").contains("outside its private socket directory"),
        "{err:#}"
    );
    assert!(!marker.exists(), "the daemon start ran despite the guard");

    env.remove(TEST_SERVER_ENV);
    let err = stop_socket(&other_sock).unwrap_err();
    assert!(
        format!("{err:#}").contains("without a private socket directory"),
        "{err:#}"
    );
    assert!(
        got_hello.try_recv().is_err(),
        "connected to a socket outside the private dir"
    );
}

/// Go's `termd: no reply to <op> in 30s`, not the OS's EAGAIN text.
#[test]
fn test_request_without_reply_says_no_reply() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-mute-");
    let ns = "mute";
    let ln = UnixListener::bind(dir.path().join(format!("termd-{ns}.sock"))).unwrap();
    std::thread::spawn(move || {
        let Ok((mut conn, _)) = ln.accept() else {
            return;
        };
        if read_one_frame(&mut conn).is_none() {
            return;
        }
        let welcome = json!({"proto": [1, 5], "daemon": "g3d-termd/mute", "engine": "mock",
            "features": [], "max_frame": frame::DEFAULT_MAX_FRAME});
        let _ = conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome));
        while read_one_frame(&mut conn).is_some() {}
    });
    use_private_dir(&mut env, dir.path());

    let mut c = dial_namespace(ns).unwrap();
    c.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let err = request_raw(&mut c, g3d_wire::Op::Ping).unwrap_err();
    assert_eq!(format!("{err:#}"), "termd: no reply to ping in 30s");
}

/// Go's `%v` of `cmd.CombinedOutput()`'s error in the daemon start failure.
#[test]
fn test_daemon_start_failure_text() {
    let status = |script: &str| {
        std::process::Command::new("/bin/sh")
            .args(["-c", script])
            .status()
            .unwrap()
    };
    assert_eq!(go_exit_text(status("exit 0")), "<nil>");
    assert_eq!(go_exit_text(status("exit 1")), "exit status 1");
    assert_eq!(go_exit_text(status("kill -9 $$")), "signal: killed");

    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-fail-");
    use_private_dir(&mut env, dir.path());
    let fake_bin = dir.path().join("fake-termd");
    write_script(&fake_bin, "echo boom\nexit 3");
    let err = ensure_daemon_with_bin("quiet", &fake_bin).err().unwrap();
    let text = format!("{err:#}");
    assert!(
        text.starts_with(&format!(
            "termd did not come up for namespace \"quiet\" (termd is not running at {}); \
             {} --ns quiet --daemon: exit status 3 boom; log ",
            socket_path("quiet").display(),
            fake_bin.display()
        )),
        "{text}"
    );
}

/// Names in errors are quoted as Go's `%q` quotes them.
#[test]
fn test_errors_quote_names_as_go_does() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-qt-");
    use_private_dir(&mut env, dir.path());

    let err = Client::new(Options {
        namespace: "bad\x01ns".to_owned(),
        ..Default::default()
    })
    .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "termd namespace \"bad\\x01ns\" must be 1 to 64 bytes of [A-Za-z0-9._-]"
    );
    let err = Client::new(Options {
        namespace: "wall".to_owned(),
        ..Default::default()
    })
    .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "termd namespace \"wall\" is reserved for interactive and wall sessions; \
         use a dedicated namespace such as \"agents\""
    );

    let c = Client::new(Options {
        namespace: "quote".to_owned(),
        ..Default::default()
    })
    .unwrap();
    let err = c
        .attach_command("bad\x01id", crate::AttachMode::Durable)
        .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "terminal id \"bad\\x01id\" must be 1 to 64 bytes of [A-Za-z0-9._-]"
    );
    let err = c.kill_session("it's\x1b").unwrap_err();
    assert_eq!(format!("{err:#}"), "session \"it's\\x1b\" not found");
}

/// G3D_TERMD_DIR naming another dir than the user's own, with no daemon of
/// the namespace there, gets a hint (saying whether the own dir has one);
/// the own dir itself, a dir whose daemon answers, or no stand-in for the own
/// dir in a test, gets none.
#[test]
fn test_env_dir_without_daemon() {
    let mut env = EnvGuard::lock();
    let (private, own) = (ShortDir::new("gmxt-envd-"), ShortDir::new("gmxt-own-"));
    use_private_dir(&mut env, private.path());
    let ns = "envdir";
    let c = Client::new(Options {
        namespace: ns.to_owned(),
        ..Default::default()
    })
    .unwrap();
    let sock = |dir: &Path| dir.join(format!("termd-{ns}.sock"));

    // A test names no stand-in for the user's own dir: no hint, whatever
    // G3D_TERMD_DIR holds (a test never reads the real one).
    env.remove(OWN_DIR_TEST_ENV);
    assert_eq!(c.env_dir_without_daemon(), None);

    // The own dir has a daemon, G3D_TERMD_DIR's has none.
    env.set(OWN_DIR_TEST_ENV, own.path());
    let own_ln = UnixListener::bind(sock(own.path())).unwrap();
    let hint = c.env_dir_without_daemon().expect("a hint");
    assert_eq!(
        hint,
        format!(
            "no termd answers for namespace {ns} in G3D_TERMD_DIR={}; this user's own socket dir ({}) has one: unset G3D_TERMD_DIR",
            private.path().display(),
            own.path().display()
        )
    );

    // A socket a killed daemon left, nobody listening: none either.
    drop(own_ln);
    assert!(sock(own.path()).exists());
    let hint = c.env_dir_without_daemon().expect("a hint");
    assert!(
        hint.contains("has none either: unset G3D_TERMD_DIR"),
        "{hint}"
    );

    // A daemon answers in G3D_TERMD_DIR's dir: its terminals say what runs.
    let env_ln = UnixListener::bind(sock(private.path())).unwrap();
    assert_eq!(c.env_dir_without_daemon(), None);
    drop(env_ln);
    std::fs::remove_file(sock(private.path())).unwrap();

    // G3D_TERMD_DIR is the user's own dir: a missing daemon there has ended
    // every agent (a reboot), as with it unset.
    env.set(OWN_DIR_TEST_ENV, private.path());
    assert_eq!(c.env_dir_without_daemon(), None);
    assert_eq!(env_dir_hint(ns, private.path(), private.path()), None);

    // G3D_TERMD_DIR unset: no hint.
    env.set(OWN_DIR_TEST_ENV, own.path());
    env.remove("G3D_TERMD_DIR");
    assert_eq!(c.env_dir_without_daemon(), None);

    // The own dir not created yet (no daemon has run): G3D_TERMD_DIR naming
    // it through a symlinked parent, or relative to it, is the same dir.
    let real = private.path().join("real");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, private.path().join("alias")).unwrap();
    let own_later = real.join("g3d");
    assert_eq!(
        env_dir_hint(ns, &private.path().join("alias/g3d"), &own_later),
        None
    );
    assert_eq!(
        env_dir_hint(ns, &private.path().join("alias/../real/g3d/"), &own_later),
        None
    );
    assert!(env_dir_hint(ns, &private.path().join("alias/other"), &own_later).is_some());

    // A control character in a path stays out of the one-line hint.
    let odd = private.path().join("a\nb");
    let hint = env_dir_hint(ns, &odd, own.path()).expect("a hint");
    assert!(!hint.contains('\n'), "{hint:?}");
}

/// Explicit `HELLO.client` names (`Options.client`, `ops_as`, `dial_namespace_as`)
/// arrive on the wire as given and are sanitized (no controls/bidi, <= 128 B).
#[test]
fn test_explicit_hello_client_names_on_wire() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-cli-");
    let ns = "hcli";
    let ln = UnixListener::bind(dir.path().join(format!("termd-{ns}.sock"))).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let srv = std::thread::spawn(move || {
        for _ in 0..6 {
            let Ok((mut conn, _)) = ln.accept() else {
                break;
            };
            let Some(hello) = read_one_frame(&mut conn) else {
                break;
            };
            let h: serde_json::Value = serde_json::from_slice(&hello.payload).unwrap();
            let _ = tx.send(h["client"].as_str().unwrap_or("").to_string());
            let welcome = json!({
                "proto": [1, 9],
                "daemon": "g3d-termd/mock",
                "engine": "mock",
                "features": [],
                "max_frame": frame::DEFAULT_MAX_FRAME
            });
            let _ = conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome));
            if let Some(req) = read_one_frame(&mut conn) {
                let v: serde_json::Value = serde_json::from_slice(&req.payload).unwrap_or_default();
                let rid = v["req"].as_u64().unwrap_or(1);
                let _ = conn.write_all(&frame::encode_json(
                    ty::REPLY,
                    0,
                    &json!({"req": rid, "ok": true, "terminals": []}),
                ));
            }
        }
    });
    use_private_dir(&mut env, dir.path());

    let base: std::sync::Arc<dyn crate::Ops> = std::sync::Arc::new(
        Client::new(Options {
            namespace: ns.to_owned(),
            ..Default::default()
        })
        .unwrap(),
    );
    for want in [
        "rmuxai-auto/send",
        "rmuxai-auto/deliver",
        "rmuxai-auto/keys",
        "rmuxai-auto/approve",
    ] {
        let _ = crate::ops_as(&base, want).list_sessions();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), want);
    }

    let c_opt = Client::new(Options {
        namespace: ns.to_owned(),
        client: "rmuxai-auto/stage".to_owned(),
        ..Default::default()
    })
    .unwrap();
    let _ = c_opt.list_sessions();
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        "rmuxai-auto/stage"
    );

    // Hostile characters are stripped and >128B names clipped on a UTF-8 boundary.
    let hostile = format!("rmuxai-input/\x1b\u{202e}{}", "z".repeat(200));
    let _ = crate::wire::dial_namespace_as(ns, true, &hostile).unwrap();
    let got = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(got.len(), crate::MAX_CLIENT_BYTES);
    assert!(got.starts_with("rmuxai-input/zzz"));
    assert!(!got.contains('\x1b') && !got.contains('\u{202e}'));

    srv.join().unwrap();
}

/// Review item 4: a session holding 1.8 `Legacy { before, restore_on_close: true }`
/// ownership that rides a live 1.8->1.9 engine upgrade in the same namespace
/// instance must keep the legacy retake/restore path and pass `before` as
/// `restore` on 1.9 `release` (instead of dropping `before` on resubscribe).
#[test]
fn test_input_1_8_to_1_9_upgrade_preserves_legacy_restore_size() {
    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-up18-");
    let ns = "up18";
    let ln = UnixListener::bind(dir.path().join(format!("termd-{ns}.sock"))).unwrap();
    let (rel_tx, rel_rx) = mpsc::channel();
    let srv = std::thread::spawn(move || {
        // Conn 1: 1.8 daemon (lacks 1.9 features).
        {
            let (mut conn, _) = ln.accept().unwrap();
            let _ = read_one_frame(&mut conn).unwrap();
            let welcome18 = json!({
                "proto": [1, 8],
                "daemon": "g3d-termd/1.8",
                "engine": "mock",
                "features": ["raw"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-roll",
                "generation": 1
            });
            conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome18))
                .unwrap();
            let (cols, rows) = (80u16, 24u16);
            while let Some(f) = read_one_frame(&mut conn) {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                let req = v["req"].as_u64().unwrap();
                match v["op"].as_str().unwrap() {
                    "subscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "list" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "terminals": [{
                                "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                "cwd": "/", "cols": cols, "rows": rows, "title": "",
                                "alt": false, "seq": 1, "created_at": 0,
                                "subscribers": {"own": 0, "attach": 1, "watch": 0}
                            }]}),
                        ))
                        .unwrap();
                    }
                    "take" => {
                        assert_eq!(
                            (v["cols"].as_u64(), v["rows"].as_u64()),
                            (Some(95), Some(25))
                        );
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "role": "own"}),
                        ))
                        .unwrap();
                        // Drop conn 1 right after answering `take` to simulate 1.8->1.9 upgrade cut.
                        break;
                    }
                    "ping" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                    }
                    other => panic!("unexpected 1.8 op: {other}"),
                }
            }
        }

        // Conn 2: upgraded 1.9 daemon (same instance, generation 2, terminal still at 95x25).
        {
            let (mut conn, _) = ln.accept().unwrap();
            let _ = read_one_frame(&mut conn).unwrap();
            let welcome19 = json!({
                "proto": [1, 9],
                "daemon": "g3d-termd/1.9",
                "engine": "mock",
                "features": ["raw", "take_if_vacant", "release", "transient_take", "viewport", "sync"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-roll",
                "generation": 2
            });
            conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome19))
                .unwrap();
            let mut cols = 95u16;
            let mut rows = 25u16;
            let mut own = 0u32;
            while let Some(f) = read_one_frame(&mut conn) {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                let req = v["req"].as_u64().unwrap();
                match v["op"].as_str().unwrap() {
                    "subscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "list" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "terminals": [{
                                "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                "cwd": "/", "cols": cols, "rows": rows, "title": "",
                                "alt": false, "seq": 1, "created_at": 0,
                                "subscribers": {"own": own, "attach": 1, "watch": 0}
                            }]}),
                        ))
                        .unwrap();
                    }
                    "take" => {
                        own = 1;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "role": "own", "cols": cols, "rows": rows, "transient": false, "generation": 2}),
                        ))
                        .unwrap();
                    }
                    "ping" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                    }
                    "release" => {
                        let _ = rel_tx.send(v.clone());
                        if let Some(rest) = v.get("restore") {
                            cols = rest["cols"].as_u64().unwrap() as u16;
                            rows = rest["rows"].as_u64().unwrap() as u16;
                        }
                        own = 0;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "role": "attach", "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "unsubscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                        break;
                    }
                    other => panic!("unexpected 1.9 op: {other}"),
                }
            }
        }
    });
    use_private_dir(&mut env, dir.path());

    let relay = crate::input::Relay::default();
    let opened = relay
        .open(
            ns,
            "t1",
            crate::input::Label {
                agent: "worker".into(),
                from: "lead@laptop-2".into(),
            },
        )
        .unwrap();
    // Transient take on 1.8 records `Legacy { before: 80x24, restore_on_close: true }`;
    // the mock drops the connection immediately after to simulate 1.8->1.9 upgrade.
    let taken = relay
        .take(&opened.session, Some(95), Some(25), false)
        .unwrap();
    assert_eq!(taken, crate::input::Size { cols: 95, rows: 25 });

    // Releasing after resubscribing to the 1.9 daemon must restore 80x24 via `restore`!
    let released = relay.release_with(&opened.session, None).unwrap();
    assert_eq!((released.cols, released.rows), (80, 24));
    let rel_req = rel_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        rel_req["restore"],
        json!({"cols": 80, "rows": 24}),
        "{rel_req}"
    );

    relay.close(&opened.session);
    srv.join().unwrap();
}

/// Review round 2 item 1: a session holding a 1.8 `Legacy` restore size across
/// a 1.8->1.9 upgrade keeps that promised restore size across later 1.9
/// transient takes (cleared by any durable take), restoring it on both
/// `release` and `close`.
#[test]
fn test_input_1_8_to_1_9_upgrade_preserves_legacy_restore_across_later_take() {
    for close_instead_of_release in [false, true] {
        let mut env = EnvGuard::lock();
        let dir = ShortDir::new("gmxt-r2l-");
        let ns = if close_instead_of_release {
            "r2lc"
        } else {
            "r2lr"
        };
        let sock_path = dir.path().join(format!("termd-{ns}.sock"));
        let ln = UnixListener::bind(&sock_path).unwrap();
        let (rel_tx, rel_rx) = std::sync::mpsc::channel::<Value>();
        let srv = std::thread::spawn(move || {
            // Conn 1: 1.8 daemon (80x24 -> transient take 95x25, then drop for upgrade cut).
            {
                let (mut conn, _) = ln.accept().unwrap();
                let _ = read_one_frame(&mut conn).unwrap();
                let welcome18 = json!({
                    "proto": [1, 8],
                    "daemon": "g3d-termd/1.8",
                    "engine": "mock",
                    "features": ["raw"],
                    "max_frame": frame::DEFAULT_MAX_FRAME,
                    "instance": "inst-roll-2",
                    "generation": 1
                });
                conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome18))
                    .unwrap();
                while let Some(f) = read_one_frame(&mut conn) {
                    let v: Value = serde_json::from_slice(&f.payload).unwrap();
                    let req = v["req"].as_u64().unwrap();
                    match v["op"].as_str().unwrap() {
                        "subscribe" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": 80, "rows": 24}),
                            ))
                            .unwrap();
                        }
                        "list" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "terminals": [{
                                    "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                    "cwd": "/", "cols": 80, "rows": 24, "title": "",
                                    "alt": false, "seq": 1, "created_at": 0,
                                    "subscribers": {"own": 0, "attach": 1, "watch": 0}
                                }]}),
                            ))
                            .unwrap();
                        }
                        "take" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "role": "own"}),
                            ))
                            .unwrap();
                            break;
                        }
                        "ping" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true}),
                            ))
                            .unwrap();
                        }
                        other => panic!("unexpected 1.8 op: {other}"),
                    }
                }
            }

            // Conn 2: upgraded 1.9 daemon (gen 2, still 95x25). Handles `retake_18`,
            // then a later 1.9 transient `take`, then `release` (or `release` from `close`).
            {
                let (mut conn, _) = ln.accept().unwrap();
                let _ = read_one_frame(&mut conn).unwrap();
                let welcome19 = json!({
                    "proto": [1, 9],
                    "daemon": "g3d-termd/1.9",
                    "engine": "mock",
                    "features": ["raw", "take_if_vacant", "release", "transient_take", "lease_recall", "viewport", "sync"],
                    "max_frame": frame::DEFAULT_MAX_FRAME,
                    "instance": "inst-roll-2",
                    "generation": 2
                });
                conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome19))
                    .unwrap();
                let mut cols = 95u16;
                let mut rows = 25u16;
                let mut own = 0u32;
                while let Some(f) = read_one_frame(&mut conn) {
                    let v: Value = serde_json::from_slice(&f.payload).unwrap();
                    let req = v["req"].as_u64().unwrap();
                    match v["op"].as_str().unwrap() {
                        "subscribe" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": cols, "rows": rows}),
                            ))
                            .unwrap();
                        }
                        "list" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "terminals": [{
                                    "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                    "cwd": "/", "cols": cols, "rows": rows, "title": "",
                                    "alt": false, "seq": 1, "created_at": 0,
                                    "subscribers": {"own": own, "attach": 1, "watch": 0}
                                }]}),
                            ))
                            .unwrap();
                        }
                        "take" => {
                            if let (Some(c), Some(r)) = (v["cols"].as_u64(), v["rows"].as_u64()) {
                                cols = c as u16;
                                rows = r as u16;
                            }
                            own = 1;
                            let tr = v["transient"].as_bool().unwrap_or(false);
                            let mut rep = json!({
                                "req": req, "ok": true, "role": "own",
                                "cols": cols, "rows": rows,
                                "transient": tr, "generation": 2
                            });
                            if tr {
                                rep["lease"] = json!("tok-after-upgrade");
                            }
                            conn.write_all(&frame::encode_json(ty::REPLY, 0, &rep))
                                .unwrap();
                        }
                        "ping" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true}),
                            ))
                            .unwrap();
                        }
                        "release" => {
                            let _ = rel_tx.send(v.clone());
                            if let Some(rest) = v.get("restore") {
                                cols = rest["cols"].as_u64().unwrap() as u16;
                                rows = rest["rows"].as_u64().unwrap() as u16;
                            }
                            own = 0;
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "role": "attach", "cols": cols, "rows": rows}),
                            ))
                            .unwrap();
                        }
                        "unsubscribe" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true}),
                            ))
                            .unwrap();
                            break;
                        }
                        other => panic!("unexpected 1.9 op: {other}"),
                    }
                }
            }
        });
        use_private_dir(&mut env, dir.path());

        let relay = crate::input::Relay::default();
        let opened = relay
            .open(
                ns,
                "t1",
                crate::input::Label {
                    agent: "worker".into(),
                    from: "lead@laptop-2".into(),
                },
            )
            .unwrap();
        let taken = relay
            .take(&opened.session, Some(95), Some(25), false)
            .unwrap();
        assert_eq!(taken, crate::input::Size { cols: 95, rows: 25 });

        // Later transient `take_with` after the 1.8->1.9 upgrade must NOT erase
        // the promised 80x24 legacy restore size!
        let crate::input::TakeOutcome::Taken(t2) = relay
            .take_with(
                &opened.session,
                crate::input::TakeOptions {
                    cols: Some(100),
                    rows: Some(30),
                    if_vacant: true,
                    transient: true,
                    lease: None,
                    recall: false,
                },
            )
            .unwrap()
        else {
            panic!("expected 1.9 take to succeed");
        };
        assert_eq!((t2.cols, t2.rows), (100, 30));

        if close_instead_of_release {
            relay.close(&opened.session);
        } else {
            let released = relay.release_with(&opened.session, None).unwrap();
            assert_eq!((released.cols, released.rows), (80, 24));
            relay.close(&opened.session);
        }

        let rel_req = rel_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected release carrying legacy 80x24 restore");
        assert_eq!(
            rel_req["restore"],
            json!({"cols": 80, "rows": 24}),
            "close={close_instead_of_release}: {rel_req}"
        );
        srv.join().unwrap();
    }
}

/// Review round 3 item 1: any durable take clears `legacy_restore` — both on
/// 1.8 (`transient take -> durable take -> close/release` keeps the size) and
/// on 1.9 after a 1.8->1.9 upgrade (`durable take -> release/close` sends no
/// legacy `restore` and keeps the size).
#[test]
fn test_durable_take_clears_legacy_restore_on_1_8_and_1_9() {
    // Part A: mock 1.8 (transient take 80x24 -> 95x25, durable take, then close or release).
    for close_instead_of_release in [false, true] {
        let mut env = EnvGuard::lock();
        let dir = ShortDir::new("gmxt-r3d18-");
        let ns = if close_instead_of_release {
            "r3d18c"
        } else {
            "r3d18r"
        };
        let sock_path = dir.path().join(format!("termd-{ns}.sock"));
        let ln = UnixListener::bind(&sock_path).unwrap();
        let (ops_tx, ops_rx) = std::sync::mpsc::channel::<(String, Value)>();
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = ln.accept().unwrap();
            let _ = read_one_frame(&mut conn).unwrap();
            let welcome18 = json!({
                "proto": [1, 8],
                "daemon": "g3d-termd/1.8",
                "engine": "mock",
                "features": ["raw"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-d18",
                "generation": 1
            });
            conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome18))
                .unwrap();
            let mut cols = 80u16;
            let mut rows = 24u16;
            let mut own = 0u32;
            while let Some(f) = read_one_frame(&mut conn) {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                let req = v["req"].as_u64().unwrap();
                let op = v["op"].as_str().unwrap().to_string();
                let _ = ops_tx.send((op.clone(), v.clone()));
                match op.as_str() {
                    "subscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "list" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "terminals": [{
                                "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                "cwd": "/", "cols": cols, "rows": rows, "title": "",
                                "alt": false, "seq": 1, "created_at": 0,
                                "subscribers": {"own": own, "attach": 1, "watch": 0}
                            }]}),
                        ))
                        .unwrap();
                    }
                    "take" => {
                        if let (Some(c), Some(r)) = (v["cols"].as_u64(), v["rows"].as_u64()) {
                            cols = c as u16;
                            rows = r as u16;
                        }
                        own = 1;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "role": "own"}),
                        ))
                        .unwrap();
                    }
                    "resize" => {
                        cols = v["cols"].as_u64().unwrap() as u16;
                        rows = v["rows"].as_u64().unwrap() as u16;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                    }
                    "ping" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                    }
                    "unsubscribe" => {
                        own = 0;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                        if close_instead_of_release {
                            break;
                        }
                    }
                    other => panic!("unexpected 1.8 op: {other}"),
                }
            }
            (cols, rows)
        });
        use_private_dir(&mut env, dir.path());

        let relay = crate::input::Relay::default();
        let opened = relay
            .open(
                ns,
                "t1",
                crate::input::Label {
                    agent: "worker".into(),
                    from: "lead@laptop-2".into(),
                },
            )
            .unwrap();
        // 1. Transient take 80x24 -> 95x25.
        let taken = relay
            .take(&opened.session, Some(95), Some(25), false)
            .unwrap();
        assert_eq!(taken, crate::input::Size { cols: 95, rows: 25 });
        // 2. Durable take clears `legacy_restore` and keeps 95x25.
        let crate::input::TakeOutcome::Taken(td) = relay
            .take_with(
                &opened.session,
                crate::input::TakeOptions {
                    cols: None,
                    rows: None,
                    if_vacant: true,
                    transient: false,
                    lease: None,
                    recall: false,
                },
            )
            .unwrap()
        else {
            panic!("expected durable take to succeed");
        };
        assert_eq!((td.cols, td.rows), (95, 25));

        // 3. Close or release must NOT restore 80x24.
        if close_instead_of_release {
            relay.close(&opened.session);
        } else {
            let rel = relay.release_with(&opened.session, None).unwrap();
            assert_eq!((rel.cols, rel.rows), (95, 25));
            relay.close(&opened.session);
        }
        let final_size = srv.join().unwrap();
        assert_eq!(
            final_size,
            (95, 25),
            "1.8 durable take must keep size (close={close_instead_of_release})"
        );
        let ops: Vec<(String, Value)> = ops_rx.try_iter().collect();
        assert!(
            !ops.iter().any(|(op, v)| {
                op == "resize" && v["cols"].as_u64() == Some(80) && v["rows"].as_u64() == Some(24)
            }),
            "1.8 durable take must not send resize back to 80x24: {ops:?}"
        );
    }

    // Part B: 1.8->1.9 upgrade followed by durable 1.9 take, then release or close.
    for close_instead_of_release in [false, true] {
        let mut env = EnvGuard::lock();
        let dir = ShortDir::new("gmxt-r3d19-");
        let ns = if close_instead_of_release {
            "r3d19c"
        } else {
            "r3d19r"
        };
        let sock_path = dir.path().join(format!("termd-{ns}.sock"));
        let ln = UnixListener::bind(&sock_path).unwrap();
        let (ops_tx, ops_rx) = std::sync::mpsc::channel::<(String, Value)>();
        let srv = std::thread::spawn(move || {
            // Conn 1: 1.8 daemon (80x24 -> transient take 95x25, then drop for upgrade cut).
            {
                let (mut conn, _) = ln.accept().unwrap();
                let _ = read_one_frame(&mut conn).unwrap();
                let welcome18 = json!({
                    "proto": [1, 8],
                    "daemon": "g3d-termd/1.8",
                    "engine": "mock",
                    "features": ["raw"],
                    "max_frame": frame::DEFAULT_MAX_FRAME,
                    "instance": "inst-d19",
                    "generation": 1
                });
                conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome18))
                    .unwrap();
                while let Some(f) = read_one_frame(&mut conn) {
                    let v: Value = serde_json::from_slice(&f.payload).unwrap();
                    let req = v["req"].as_u64().unwrap();
                    match v["op"].as_str().unwrap() {
                        "subscribe" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": 80, "rows": 24}),
                            ))
                            .unwrap();
                        }
                        "list" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "terminals": [{
                                    "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                    "cwd": "/", "cols": 80, "rows": 24, "title": "",
                                    "alt": false, "seq": 1, "created_at": 0,
                                    "subscribers": {"own": 0, "attach": 1, "watch": 0}
                                }]}),
                            ))
                            .unwrap();
                        }
                        "take" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true, "role": "own"}),
                            ))
                            .unwrap();
                            break;
                        }
                        "ping" => {
                            conn.write_all(&frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({"req": req, "ok": true}),
                            ))
                            .unwrap();
                        }
                        other => panic!("unexpected 1.8 op: {other}"),
                    }
                }
            }
            // Conn 2: upgraded 1.9 daemon (gen 2, 95x25).
            let (mut conn, _) = ln.accept().unwrap();
            let _ = read_one_frame(&mut conn).unwrap();
            let welcome19 = json!({
                "proto": [1, 9],
                "daemon": "g3d-termd/1.9",
                "engine": "mock",
                "features": ["raw", "take_if_vacant", "release", "transient_take", "lease_recall", "viewport", "sync"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-d19",
                "generation": 2
            });
            conn.write_all(&frame::encode_json(ty::WELCOME, 0, &welcome19))
                .unwrap();
            let mut cols = 95u16;
            let mut rows = 25u16;
            let mut own = 0u32;
            while let Some(f) = read_one_frame(&mut conn) {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                let req = v["req"].as_u64().unwrap();
                let op = v["op"].as_str().unwrap().to_string();
                let _ = ops_tx.send((op.clone(), v.clone()));
                match op.as_str() {
                    "subscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "handle": 1, "role": "attach", "seq": 1, "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "list" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "terminals": [{
                                "id": "t1", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                                "cwd": "/", "cols": cols, "rows": rows, "title": "",
                                "alt": false, "seq": 1, "created_at": 0,
                                "subscribers": {"own": own, "attach": 1, "watch": 0}
                            }]}),
                        ))
                        .unwrap();
                    }
                    "take" => {
                        if let (Some(c), Some(r)) = (v["cols"].as_u64(), v["rows"].as_u64()) {
                            cols = c as u16;
                            rows = r as u16;
                        }
                        own = 1;
                        let tr = v["transient"].as_bool().unwrap_or(false);
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({
                                "req": req, "ok": true, "role": "own",
                                "cols": cols, "rows": rows,
                                "transient": tr, "generation": 2
                            }),
                        ))
                        .unwrap();
                    }
                    "ping" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                    }
                    "release" => {
                        if let Some(rest) = v.get("restore") {
                            cols = rest["cols"].as_u64().unwrap() as u16;
                            rows = rest["rows"].as_u64().unwrap() as u16;
                        }
                        own = 0;
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true, "role": "attach", "cols": cols, "rows": rows}),
                        ))
                        .unwrap();
                    }
                    "unsubscribe" => {
                        conn.write_all(&frame::encode_json(
                            ty::REPLY,
                            0,
                            &json!({"req": req, "ok": true}),
                        ))
                        .unwrap();
                        break;
                    }
                    other => panic!("unexpected 1.9 op: {other}"),
                }
            }
            (cols, rows)
        });
        use_private_dir(&mut env, dir.path());

        let relay = crate::input::Relay::default();
        let opened = relay
            .open(
                ns,
                "t1",
                crate::input::Label {
                    agent: "worker".into(),
                    from: "lead@laptop-2".into(),
                },
            )
            .unwrap();
        let taken = relay
            .take(&opened.session, Some(95), Some(25), false)
            .unwrap();
        assert_eq!(taken, crate::input::Size { cols: 95, rows: 25 });

        // Durable 1.9 take after upgrade at 100x30 clears `legacy_restore`.
        let crate::input::TakeOutcome::Taken(td) = relay
            .take_with(
                &opened.session,
                crate::input::TakeOptions {
                    cols: Some(100),
                    rows: Some(30),
                    if_vacant: true,
                    transient: false,
                    lease: None,
                    recall: false,
                },
            )
            .unwrap()
        else {
            panic!("expected 1.9 durable take to succeed");
        };
        assert_eq!((td.cols, td.rows), (100, 30));

        if close_instead_of_release {
            relay.close(&opened.session);
        } else {
            let rel = relay.release_with(&opened.session, None).unwrap();
            assert_eq!((rel.cols, rel.rows), (100, 30));
            relay.close(&opened.session);
        }
        let final_size = srv.join().unwrap();
        assert_eq!(
            final_size,
            (100, 30),
            "1.9 durable take after upgrade must keep size (close={close_instead_of_release})"
        );
        let ops: Vec<(String, Value)> = ops_rx.try_iter().collect();
        if close_instead_of_release {
            assert!(
                !ops.iter().any(|(op, _)| op == "release" || op == "resize"),
                "closing durable 1.9 owner must not release or resize: {ops:?}"
            );
        } else {
            let rel = ops
                .iter()
                .find(|(op, _)| op == "release")
                .expect("expected 1.9 release op");
            assert!(
                rel.1.get("restore").is_none(),
                "durable 1.9 release must not carry legacy restore: {}",
                rel.1
            );
        }
    }
}

#[test]
fn test_build_attach_plan_matrix() {
    use crate::{AttachMode, AttachPlan, AttachProbe, build_attach_plan};
    use g3d_wire::OwnerInfo;

    let bin = Path::new("/usr/local/bin/g3d");
    let full_19_vacant = AttachProbe {
        daemon_if_vacant: true,
        owner: None,
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let full_19_owned_durable = AttachProbe {
        daemon_if_vacant: true,
        owner: Some(Some(OwnerInfo {
            conn: 7,
            client: "wall-mac".into(),
            transient: false,
        })),
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let full_19_owned_transient = AttachProbe {
        daemon_if_vacant: true,
        owner: Some(Some(OwnerInfo {
            conn: 9,
            client: "phone".into(),
            transient: true,
        })),
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let full_19_owned_unnamed = AttachProbe {
        daemon_if_vacant: true,
        owner: Some(None),
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let daemon_18_g3d_19 = AttachProbe {
        daemon_if_vacant: false,
        owner: None,
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let g3d_partial = AttachProbe {
        daemon_if_vacant: true,
        owner: None,
        g3d_restore: true,
        g3d_if_vacant: false,
    };
    let g3d_old_on_19_owned = AttachProbe {
        daemon_if_vacant: true,
        owner: Some(Some(OwnerInfo {
            conn: 7,
            client: "wall-mac".into(),
            transient: false,
        })),
        g3d_restore: false,
        g3d_if_vacant: false,
    };
    let g3d_old_on_18 = AttachProbe {
        daemon_if_vacant: false,
        owner: None,
        g3d_restore: false,
        g3d_if_vacant: false,
    };

    let want_exec = |tail: &[&str]| {
        let mut argv = vec!["g3d".to_owned(), "--ns".to_owned(), "agents".to_owned()];
        argv.extend(tail.iter().map(|s| (*s).to_owned()));
        argv
    };

    // Durable ignores probe entirely (even if owned or old g3d).
    for probe in [&full_19_owned_durable, &g3d_old_on_18] {
        assert_eq!(
            build_attach_plan(bin, "agents", "agent-a", AttachMode::Durable, probe),
            AttachPlan::Exec {
                bin: "/usr/local/bin/g3d".into(),
                argv: want_exec(&["attach", "--take", "agent-a"]),
                note: None,
            }
        );
    }

    // NoTake and Watch ignore probe.
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::NoTake,
            &full_19_owned_durable
        ),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_exec(&["attach", "agent-a"]),
            note: None,
        }
    );
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Watch,
            &full_19_owned_durable
        ),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_exec(&["watch", "agent-a"]),
            note: None,
        }
    );

    // Transient default on 1.9 vacant -> --take --restore --if-vacant.
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: false },
            &full_19_vacant
        ),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_exec(&["attach", "--take", "--restore", "--if-vacant", "agent-a"]),
            note: None,
        }
    );

    // Transient default on 1.9 owned -> pre-check Owned refusal (durable, transient, unknown).
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: false },
            &full_19_owned_durable
        ),
        AttachPlan::Owned {
            owner: Some(OwnerInfo {
                conn: 7,
                client: "wall-mac".into(),
                transient: false,
            }),
            restores: true,
        }
    );
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: false },
            &full_19_owned_transient
        ),
        AttachPlan::Owned {
            owner: Some(OwnerInfo {
                conn: 9,
                client: "phone".into(),
                transient: true,
            }),
            restores: true,
        }
    );
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: false },
            &full_19_owned_unnamed
        ),
        AttachPlan::Owned {
            owner: None,
            restores: true,
        }
    );

    // Transient --force on 1.9 owned -> drops --if-vacant, keeps --restore.
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: true },
            &full_19_owned_durable
        ),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_exec(&["attach", "--take", "--restore", "agent-a"]),
            note: None,
        }
    );

    // Transient on 1.8 daemon + 1.9 g3d -> --take --restore (no --if-vacant), no note.
    for force in [false, true] {
        assert_eq!(
            build_attach_plan(
                bin,
                "agents",
                "agent-a",
                AttachMode::Transient { force },
                &daemon_18_g3d_19
            ),
            AttachPlan::Exec {
                bin: "/usr/local/bin/g3d".into(),
                argv: want_exec(&["attach", "--take", "--restore", "agent-a"]),
                note: None,
            }
        );
    }

    // Partial g3d (--restore without --if-vacant) on 1.9 vacant -> --take --restore + note.
    let AttachPlan::Exec { argv, note, .. } = build_attach_plan(
        bin,
        "agents",
        "agent-a",
        AttachMode::Transient { force: false },
        &g3d_partial,
    ) else {
        panic!("expected Exec");
    };
    assert_eq!(
        argv,
        want_exec(&["attach", "--take", "--restore", "agent-a"])
    );
    assert!(
        note.as_deref()
            .is_some_and(|n| n.contains("predates --if-vacant")),
        "note = {note:?}"
    );

    // Pre-1.9 g3d on an owned 1.9 daemon: default mode STILL refuses with Owned
    // (restores: false) rather than displacing the owner with durable --take.
    assert_eq!(
        build_attach_plan(
            bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force: false },
            &g3d_old_on_19_owned
        ),
        AttachPlan::Owned {
            owner: Some(OwnerInfo {
                conn: 7,
                client: "wall-mac".into(),
                transient: false,
            }),
            restores: false,
        }
    );

    // Pre-1.9 g3d (no --restore) with --force on 1.9, or on 1.8 (either force),
    // falls back to durable --take with a sanitized note.
    for (force, probe) in [
        (true, &g3d_old_on_19_owned),
        (false, &g3d_old_on_18),
        (true, &g3d_old_on_18),
    ] {
        let dirty_bin = Path::new("/opt/\x1bg3d");
        let AttachPlan::Exec { argv, note, .. } = build_attach_plan(
            dirty_bin,
            "agents",
            "agent-a",
            AttachMode::Transient { force },
            probe,
        ) else {
            panic!("expected Exec for pre-1.9 g3d");
        };
        assert_eq!(argv, want_exec(&["attach", "--take", "agent-a"]));
        let note = note.expect("expected restore-unavailable note");
        assert!(note.contains("predates --restore"), "note = {note:?}");
        assert!(note.contains("will not be restored"), "note = {note:?}");
        assert!(
            !note.chars().any(char::is_control),
            "control chars leaked into note: {note:?}"
        );
    }

    // Leading-hyphen session ids get `--` separator; normal ids do not.
    for (mode, tail) in [
        (
            AttachMode::Durable,
            &["attach", "--take", "--", "-lead"][..],
        ),
        (AttachMode::NoTake, &["attach", "--", "-lead"][..]),
        (AttachMode::Watch, &["watch", "--", "-lead"][..]),
        (
            AttachMode::Transient { force: false },
            &[
                "attach",
                "--take",
                "--restore",
                "--if-vacant",
                "--",
                "-lead",
            ][..],
        ),
    ] {
        let AttachPlan::Exec { argv, .. } =
            build_attach_plan(bin, "agents", "-lead", mode, &full_19_vacant)
        else {
            panic!("expected Exec for {mode:?}");
        };
        assert_eq!(argv, want_exec(tail), "mode={mode:?}");
    }
}

#[test]
fn test_build_attach_plan_for_fd_initial_and_redial() {
    use crate::{AttachMode, AttachPlan, AttachProbe, build_attach_plan_for_fd};
    use g3d_wire::OwnerInfo;

    let bin = Path::new("/usr/local/bin/g3d");
    let full_19 = AttachProbe {
        daemon_if_vacant: true,
        owner: None,
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let full_19_owned = AttachProbe {
        daemon_if_vacant: true,
        owner: Some(Some(OwnerInfo {
            conn: 7,
            client: "wall-laptop".into(),
            transient: false,
        })),
        g3d_restore: true,
        g3d_if_vacant: true,
    };
    let want_fd = |tail: &[&str]| {
        let mut argv = vec!["g3d".to_owned(), "--fd".to_owned(), "7".to_owned()];
        argv.extend(tail.iter().map(|s| (*s).to_owned()));
        argv
    };

    // Initial transient default pre-checks owned -> AttachPlan::Owned.
    assert_eq!(
        build_attach_plan_for_fd(
            bin,
            7,
            "agent-a",
            AttachMode::Transient { force: false },
            &full_19_owned,
            false
        ),
        AttachPlan::Owned {
            owner: full_19_owned.owner.clone().unwrap(),
            restores: true,
        }
    );

    // Initial durable, force, no-take, watch emit `--fd 7` with initial flags.
    assert_eq!(
        build_attach_plan_for_fd(bin, 7, "agent-a", AttachMode::Durable, &full_19, false),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["attach", "--take", "agent-a"]),
            note: None,
        }
    );
    assert_eq!(
        build_attach_plan_for_fd(
            bin,
            7,
            "agent-a",
            AttachMode::Transient { force: true },
            &full_19,
            false
        ),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["attach", "--take", "--restore", "agent-a"]),
            note: None,
        }
    );
    assert_eq!(
        build_attach_plan_for_fd(bin, 7, "-lead", AttachMode::Watch, &full_19, false),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["watch", "--", "-lead"]),
            note: None,
        }
    );

    // Redial passes --if-vacant for BOTH Durable and Transient (even --force),
    // skips Owned pre-check, and keeps Watch/NoTake untouched.
    assert_eq!(
        build_attach_plan_for_fd(bin, 7, "agent-a", AttachMode::Durable, &full_19, true),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["attach", "--take", "--if-vacant", "agent-a"]),
            note: None,
        }
    );
    for force in [false, true] {
        assert_eq!(
            build_attach_plan_for_fd(
                bin,
                7,
                "agent-a",
                AttachMode::Transient { force },
                &full_19_owned,
                true
            ),
            AttachPlan::Exec {
                bin: "/usr/local/bin/g3d".into(),
                argv: want_fd(&["attach", "--take", "--restore", "--if-vacant", "agent-a"]),
                note: None,
            }
        );
    }
    assert_eq!(
        build_attach_plan_for_fd(bin, 7, "agent-a", AttachMode::NoTake, &full_19, true),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["attach", "agent-a"]),
            note: None,
        }
    );
    assert_eq!(
        build_attach_plan_for_fd(bin, 7, "agent-a", AttachMode::Watch, &full_19, true),
        AttachPlan::Exec {
            bin: "/usr/local/bin/g3d".into(),
            argv: want_fd(&["watch", "agent-a"]),
            note: None,
        }
    );
}

#[test]
fn test_probe_attach_stream_reads_owner_and_sanitizes() {
    use crate::probe_attach_stream;

    let (client_end, mut server_end) = UnixStream::pair().unwrap();
    let srv = std::thread::spawn(move || {
        let hello = read_one_frame(&mut server_end).expect("HELLO frame");
        assert_eq!(hello.ty, ty::HELLO);
        let welcome = json!({
            "proto": [1, 10],
            "daemon": "g3d-termd",
            "engine": "ghostty",
            "ns": "agents",
            "pid": 42,
            "features": ["take_if_vacant", "transient_take"],
            "max_frame": frame::DEFAULT_MAX_FRAME,
            "instance": "inst-1",
            "generation": 1,
            "conn": 2,
        });
        server_end
            .write_all(&frame::encode_json(ty::WELCOME, 0, &welcome))
            .unwrap();

        let req_frame = read_one_frame(&mut server_end).expect("REQUEST frame");
        assert_eq!(req_frame.ty, ty::REQUEST);
        let v: Value = serde_json::from_slice(&req_frame.payload).unwrap();
        assert_eq!(v["op"], "list");
        let req_id = v["req"].as_u64().unwrap();
        let reply = json!({
            "req": req_id,
            "ok": true,
            "terminals": [{
                "id": "agent-w",
                "handle": 1,
                "cols": 120,
                "rows": 40,
                "alt": false,
                "title": "",
                "cwd": "",
                "argv": [],
                "pid": 100,
                "created_at": 1,
                "seq": 0,
                "subscribers": {"own": 1, "attach": 0, "watch": 0},
                "owner": {
                    "conn": 5,
                    "client": "wall\x07-laptop",
                    "transient": false,
                }
            }]
        });
        server_end
            .write_all(&frame::encode_json(ty::REPLY, 0, &reply))
            .unwrap();
    });

    let (if_vacant, owner) = probe_attach_stream(client_end, "agent-w").unwrap();
    srv.join().unwrap();
    assert!(if_vacant);
    let info = owner.expect("owned").expect("owner info");
    assert_eq!(info.client, "wall-laptop");
    assert!(!info.transient);
}

#[test]
fn test_probe_g3d_attach_caps_scripts() {
    use crate::probe_g3d_attach_caps;

    let dir = ShortDir::new("gmxt-g3dcap-");
    let make_script = |name: &str, body: &str| {
        let p = dir.path().join(name);
        agent_base::util::write_exec_script(&p, body, 0o755).unwrap();
        p
    };

    // Pre-1.9 g3d: rejects --restore and --if-vacant with exit 2.
    let old = make_script(
        "g3d-old",
        "#!/bin/sh\nfor a in \"$@\"; do\n  case \"$a\" in\n    --restore|--if-vacant) exit 2;;\n  esac\ndone\nexit 0\n",
    );
    assert_eq!(probe_g3d_attach_caps(&old, true), (false, false));
    assert_eq!(probe_g3d_attach_caps(&old, false), (false, false));

    // Partial g3d: accepts --restore, rejects --if-vacant.
    let partial = make_script(
        "g3d-partial",
        "#!/bin/sh\nfor a in \"$@\"; do\n  case \"$a\" in\n    --if-vacant) exit 2;;\n  esac\ndone\nexit 0\n",
    );
    assert_eq!(probe_g3d_attach_caps(&partial, true), (true, false));
    assert_eq!(probe_g3d_attach_caps(&partial, false), (true, false));

    // 1.9 g3d: accepts both.
    let new = make_script("g3d-19", "#!/bin/sh\nexit 0\n");
    assert_eq!(probe_g3d_attach_caps(&new, true), (true, true));
    assert_eq!(probe_g3d_attach_caps(&new, false), (true, false));

    // Missing executable fails closed to (false, false).
    assert_eq!(
        probe_g3d_attach_caps(&dir.path().join("no-such-g3d"), true),
        (false, false)
    );
}

#[test]
fn test_attach_command_against_mock_1_8_and_1_9_daemons() {
    use crate::{AttachMode, AttachPlan};
    use g3d_wire::frame::{self, ty};
    use serde_json::{Value, json};
    use std::io::Write;
    use std::os::unix::net::UnixListener;

    let mut env = EnvGuard::lock();
    let dir = ShortDir::new("gmxt-att-");
    use_private_dir(&mut env, dir.path());

    let fake_g3d = dir.path().join("g3d-19");
    agent_base::util::write_exec_script(&fake_g3d, "#!/bin/sh\nexit 0\n", 0o755).unwrap();
    let fake_g3d_str = fake_g3d.to_string_lossy().into_owned();

    // 1. No daemon answering: conservative fallback drops --if-vacant, keeps --take --restore.
    let client_nod = Client::new(Options {
        namespace: "nod".into(),
        attach_bin: fake_g3d_str.clone(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        client_nod
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .unwrap(),
        AttachPlan::Exec {
            bin: fake_g3d_str.clone(),
            argv: vec![
                "g3d".into(),
                "--ns".into(),
                "nod".into(),
                "attach".into(),
                "--take".into(),
                "--restore".into(),
                "agent-w".into(),
            ],
            note: None,
        }
    );

    // 2. Mock 1.8 daemon: Transient{force:false} reads WELCOME without take_if_vacant,
    //    doesn't send Op::List, and emits --take --restore (no --if-vacant).
    let ns18 = "att18";
    let ln18 = UnixListener::bind(dir.path().join(format!("termd-{ns18}.sock"))).unwrap();
    let srv18 = std::thread::spawn(move || {
        let (mut conn, _) = ln18.accept().unwrap();
        let _ = read_one_frame(&mut conn).unwrap();
        let w = json!({
            "proto": [1, 8],
            "daemon": "g3d-termd/1.8",
            "engine": "mock",
            "features": ["raw", "status"],
            "max_frame": frame::DEFAULT_MAX_FRAME,
            "instance": "inst-18",
            "generation": 1
        });
        conn.write_all(&frame::encode_json(ty::WELCOME, 0, &w))
            .unwrap();
        // Expect immediate close (no Op::List sent to 1.8).
        assert!(
            read_one_frame(&mut conn).is_none(),
            "1.8 should not receive Op::List"
        );
    });
    let client18 = Client::new(Options {
        namespace: ns18.into(),
        attach_bin: fake_g3d_str.clone(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        client18
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .unwrap(),
        AttachPlan::Exec {
            bin: fake_g3d_str.clone(),
            argv: vec![
                "g3d".into(),
                "--ns".into(),
                ns18.into(),
                "attach".into(),
                "--take".into(),
                "--restore".into(),
                "agent-w".into(),
            ],
            note: None,
        }
    );
    srv18.join().unwrap();

    // 3. Mock 1.9 daemon serving 3 connections:
    //    (a) owned with owner_meta (dirty client sanitized),
    //    (b) owned without owner_meta (subscribers.own == 1),
    //    (c) vacant -> exec --take --restore --if-vacant.
    let ns19 = "att19";
    let ln19 = UnixListener::bind(dir.path().join(format!("termd-{ns19}.sock"))).unwrap();
    let srv19 = std::thread::spawn(move || {
        let replies = [
            json!({
                "id": "agent-w", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                "cwd": "/", "cols": 120, "rows": 40, "title": "",
                "alt": false, "seq": 1, "created_at": 0,
                "subscribers": {"own": 1, "attach": 0, "watch": 0},
                "owner": {"conn": 42, "client": "\x07\u{202e}rmuxai-input/laptop-2", "transient": false}
            }),
            json!({
                "id": "agent-w", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                "cwd": "/", "cols": 120, "rows": 40, "title": "",
                "alt": false, "seq": 1, "created_at": 0,
                "subscribers": {"own": 1, "attach": 0, "watch": 0}
            }),
            json!({
                "id": "agent-w", "handle": 1, "pid": 1, "argv": ["/bin/sh"],
                "cwd": "/", "cols": 120, "rows": 40, "title": "",
                "alt": false, "seq": 1, "created_at": 0,
                "subscribers": {"own": 0, "attach": 1, "watch": 0}
            }),
        ];
        for term in replies {
            let (mut conn, _) = ln19.accept().unwrap();
            let _ = read_one_frame(&mut conn).unwrap();
            let w = json!({
                "proto": [1, 9],
                "daemon": "g3d-termd/1.9",
                "engine": "mock",
                "features": ["raw", "take_if_vacant", "release", "transient_take", "owner_meta"],
                "max_frame": frame::DEFAULT_MAX_FRAME,
                "instance": "inst-19",
                "generation": 1
            });
            conn.write_all(&frame::encode_json(ty::WELCOME, 0, &w))
                .unwrap();
            let f = read_one_frame(&mut conn).expect("expected Op::List");
            let v: Value = serde_json::from_slice(&f.payload).unwrap();
            assert_eq!(v["op"], "list");
            let req = v["req"].as_u64().unwrap();
            conn.write_all(&frame::encode_json(
                ty::REPLY,
                0,
                &json!({"req": req, "ok": true, "terminals": [term]}),
            ))
            .unwrap();
        }
    });
    let client19 = Client::new(Options {
        namespace: ns19.into(),
        attach_bin: fake_g3d_str.clone(),
        ..Default::default()
    })
    .unwrap();
    // (a) owned with owner_meta (bidi & C0 stripped).
    assert_eq!(
        client19
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .unwrap(),
        AttachPlan::Owned {
            owner: Some(g3d_wire::OwnerInfo {
                conn: 42,
                client: "rmuxai-input/laptop-2".into(),
                transient: false,
            }),
            restores: true,
        }
    );
    // (b) owned without owner_meta.
    assert_eq!(
        client19
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .unwrap(),
        AttachPlan::Owned {
            owner: None,
            restores: true,
        }
    );
    // (c) vacant -> --if-vacant.
    assert_eq!(
        client19
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .unwrap(),
        AttachPlan::Exec {
            bin: fake_g3d_str.clone(),
            argv: vec![
                "g3d".into(),
                "--ns".into(),
                ns19.into(),
                "attach".into(),
                "--take".into(),
                "--restore".into(),
                "--if-vacant".into(),
                "agent-w".into(),
            ],
            note: None,
        }
    );
    srv19.join().unwrap();

    // 4. Prove Durable, NoTake, Watch, and Transient{force:true} NEVER dial a
    //    live accepting socket (a live listener counts any unexpected connect).
    let ns_nodial = "attnd";
    let nodial_sock = dir.path().join(format!("termd-{ns_nodial}.sock"));
    let ln_nodial = UnixListener::bind(&nodial_sock).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dials = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (stop_srv, dials_srv) = (std::sync::Arc::clone(&stop), std::sync::Arc::clone(&dials));
    let srv_nodial = std::thread::spawn(move || {
        while let Ok((_conn, _)) = ln_nodial.accept() {
            if stop_srv.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            dials_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    });
    let client_nodial = Client::new(Options {
        namespace: ns_nodial.into(),
        attach_bin: fake_g3d_str.clone(),
        ..Default::default()
    })
    .unwrap();
    for (mode, tail) in [
        (AttachMode::Durable, &["attach", "--take", "agent-w"][..]),
        (AttachMode::NoTake, &["attach", "agent-w"][..]),
        (AttachMode::Watch, &["watch", "agent-w"][..]),
        (
            AttachMode::Transient { force: true },
            &["attach", "--take", "--restore", "agent-w"][..],
        ),
    ] {
        let mut want = vec!["g3d".into(), "--ns".into(), ns_nodial.into()];
        want.extend(tail.iter().map(|s| (*s).into()));
        assert_eq!(
            client_nodial.attach_command("agent-w", mode).unwrap(),
            AttachPlan::Exec {
                bin: fake_g3d_str.clone(),
                argv: want,
                note: None,
            },
            "mode={mode:?}"
        );
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = std::os::unix::net::UnixStream::connect(&nodial_sock);
    srv_nodial.join().unwrap();
    assert_eq!(
        dials.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "Durable, NoTake, Watch and Transient{{force:true}} must never dial the daemon"
    );

    // 5. Dial/handshake failures on a live socket MUST fail (not silently fall
    //    back to an unasked forced take without --if-vacant); --force still works.
    for (ns_bad, kind) in [("attgarb", "garble"), ("attrest", "restart")] {
        let ln_bad = UnixListener::bind(dir.path().join(format!("termd-{ns_bad}.sock"))).unwrap();
        let srv_bad = std::thread::spawn(move || {
            let (mut conn, _) = ln_bad.accept().unwrap();
            match kind {
                "garble" => {
                    let _ = conn.write_all(b"not-a-valid-g3d-frame");
                }
                "restart" => {
                    let _ = read_one_frame(&mut conn);
                    let err_frame = json!({
                        "code": "restart",
                        "message": "termd brain restarting"
                    });
                    let _ = conn.write_all(&frame::encode_json(ty::ERROR, 0, &err_frame));
                }
                _ => unreachable!(),
            }
        });
        let client_bad = Client::new(Options {
            namespace: ns_bad.into(),
            attach_bin: fake_g3d_str.clone(),
            ..Default::default()
        })
        .unwrap();
        let err = client_bad
            .attach_command("agent-w", AttachMode::Transient { force: false })
            .expect_err("handshake failure must not fall back to forced take");
        let text = format!("{err:#}");
        assert!(
            text.contains("run agent attach again") && text.contains("--force"),
            "{kind}: err = {text}"
        );
        if kind == "restart" {
            assert!(
                text.contains("termd brain restarting"),
                "{kind}: missing underlying failure detail: {text}"
            );
        }
        srv_bad.join().unwrap();

        // --force does not dial and remains unaffected.
        assert_eq!(
            client_bad
                .attach_command("agent-w", AttachMode::Transient { force: true })
                .unwrap(),
            AttachPlan::Exec {
                bin: fake_g3d_str.clone(),
                argv: vec![
                    "g3d".into(),
                    "--ns".into(),
                    ns_bad.into(),
                    "attach".into(),
                    "--take".into(),
                    "--restore".into(),
                    "agent-w".into(),
                ],
                note: None,
            }
        );
    }
}
