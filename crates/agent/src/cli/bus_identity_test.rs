//! Go: internal/cli/bus_identity_test.go.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use agent_base::config::Config;
use agent_bus::Identity;
use agent_store::{Agent, Time};

use super::*;
use crate::cli::bus::bus_test::SessionName;
use crate::cli::bus::{BusInfo, BusStartArgs, start_settings};
use crate::cli::friction_links::friction_links_test::NoTerm;
use crate::cli::remote::parse_target;
use crate::cli::ssh::ssh_dest_for;
use crate::cli::testenv::{TestBus, TestEnv, temp_dir};

/// The CLI on host "local" with a bus identity, no bus running, and
/// restarts recorded instead of run (Go: setupBusIdentity).
struct BusEnv {
    env: TestEnv,
    restarts: Rc<RefCell<Vec<BusSettings>>>,
    /// The test buses running_bus answers from.
    buses: Vec<(TestBus, agent_bus::CallbackSubscription)>,
}

impl BusEnv {
    fn new(env: TestEnv) -> BusEnv {
        if env.ctx.termd().is_err() {
            env.ctx.set_termd(Arc::new(NoTerm));
        }
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        let cfg = env.ctx.cfg();
        agent_bus::init_identity(cfg.bus_dir(), &cfg.host).unwrap();
        env.no_bus();
        let restarts: Rc<RefCell<Vec<BusSettings>>> = Rc::default();
        let got = Rc::clone(&restarts);
        set_test_restart_bus(Some(Box::new(move |s| {
            got.borrow_mut().push(s.clone());
            Ok(())
        })));
        BusEnv {
            env,
            restarts,
            buses: Vec::new(),
        }
    }

    fn ctx(&self) -> &Ctx {
        &self.env.ctx
    }

    fn out(&self) -> String {
        self.env.take_out()
    }

    fn restarts(&self) -> Vec<BusSettings> {
        self.restarts.borrow().clone()
    }

    /// Answers bus status queries as a bus running with info would (Go:
    /// runningBus). None (skip the test) without agent-busd.
    #[must_use]
    fn running_bus(&mut self, info: BusInfo) -> Option<()> {
        let bus = TestBus::start()?;
        let data = serde_json::to_vec(&info).unwrap();
        let sub = bus
            .conn
            .serve(
                &agent_bus::subject_local(&self.ctx().cfg().host, "bus"),
                move |m| {
                    let _ = m.respond(data.clone());
                },
            )
            .unwrap();
        bus.conn.flush().unwrap();
        let (dir, host) = (bus.dir.path().to_path_buf(), bus.host.clone());
        self.ctx()
            .set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        self.buses.push((bus, sub));
        Some(())
    }
}

impl Drop for BusEnv {
    fn drop(&mut self) {
        set_test_restart_bus(None);
    }
}

/// Another machine's bus identity, in its own dir (Go: peerIdentity).
fn peer_identity(name: &str) -> (tempfile::TempDir, Identity) {
    let dir = temp_dir("agent-cli-peer-");
    let id = agent_bus::init_identity(dir.path(), name).unwrap();
    (dir, id)
}

fn write_bundle_file(dir: &tempfile::TempDir, b: &PeerBundle) -> String {
    let path = dir.path().join(format!("{}.pub.json", b.host));
    std::fs::write(&path, serde_json::to_vec(b).unwrap()).unwrap();
    path.display().to_string()
}

fn err_text<T>(r: anyhow::Result<T>) -> String {
    match r {
        Ok(_) => String::new(),
        Err(e) => format!("{e:#}"),
    }
}

fn trust_args(file: &str, renames: &str, no_restart: bool) -> BusTrustArgs {
    BusTrustArgs {
        no_restart,
        renames: renames.into(),
        args: vec![file.into()],
    }
}

fn untrust_args(host: &str, no_restart: bool) -> BusUntrustArgs {
    BusUntrustArgs {
        no_restart,
        args: vec![host.into()],
    }
}

fn rename_args(name: &str) -> BusRenameArgs {
    BusRenameArgs {
        url: String::new(),
        args: vec![name.into()],
    }
}

fn restart_args() -> BusRestartArgs {
    BusRestartArgs {
        listen: String::new(),
        remote_ops: Vec::new(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    }
}

/// A Ctx like ctx's (its store and termd, its output), with cfg changed: Go's
/// tests assign cfg's fields.
fn ctx_with(env: &TestEnv, change: impl FnOnce(&mut Config)) -> Ctx {
    let mut cfg = env.ctx.cfg().clone();
    change(&mut cfg);
    let ctx = Ctx::new(env.out.writer(), env.err.writer());
    ctx.set_cfg(cfg);
    ctx.set_store(Arc::clone(env.ctx.store().unwrap()));
    ctx.set_termd(Arc::clone(env.ctx.termd().unwrap()));
    ctx.set_caller_chain(|| Ok(Vec::new()));
    ctx
}

#[test]
fn bus_rename() {
    let b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let dir = ctx.cfg().bus_dir();
    let id = agent_bus::load_identity(&dir, "local").unwrap();
    write_bundle(ctx, &id, "tls://local.lan:7422").unwrap();
    let (_hub_dir, hub) = peer_identity("hub");
    agent_bus::trust_peer(&dir, hub.public_bundle("")).unwrap();

    let e = err_text(run_bus_rename(ctx, &rename_args("HUB")));
    assert!(
        e.contains("trusted peer hub"),
        "renaming to a peer's name: {e}"
    );
    run_bus_rename(ctx, &rename_args("studio")).unwrap();
    let out = b.out();
    for want in [
        r#"from "local" to "studio""#,
        &format!("same certificate pin {}", id.cert_sha),
        "keep AGENT_HOST=local, which now means studio",
        "on hub: agent bus trust studio.pub.json --renames local",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    assert!(
        agent_bus::load_identity(&dir, "studio").is_ok(),
        "the identity is studio's"
    );
    let data = std::fs::read(std::path::Path::new(&dir).join("studio.pub.json")).unwrap();
    let nb: PeerBundle = serde_json::from_slice(&data).unwrap();
    assert!(
        nb.host == "studio" && nb.url == "tls://local.lan:7422",
        "new bundle {nb:?}: want studio's, keeping the old url"
    );
    assert!(
        !std::path::Path::new(&dir).join("local.pub.json").exists(),
        "old bundle still there"
    );

    // As this host now is (Go: cfg.Host = "studio"): the old name is this
    // host's still, so replies to name@local stay here.
    let studio = ctx_with(&b.env, |c| c.host = "studio".into());
    let (r, remote) = parse_target(&studio, "lead@LOCAL").unwrap();
    assert!(
        !remote && r.name == "lead",
        "parse_target(lead@LOCAL) = {r:?}, remote {remote}"
    );
    let e = err_text(run_bus_untrust(&studio, &untrust_args("local", false)));
    assert!(
        e.contains("this host"),
        "untrusting a former name of this host: {e}"
    );
}

#[test]
fn bus_reissue() {
    let b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let dir = ctx.cfg().bus_dir();
    let id = agent_bus::load_identity(&dir, "local").unwrap();
    write_bundle(ctx, &id, "tls://local.lan:7422").unwrap();
    let (_hub_dir, hub) = peer_identity("hub");
    agent_bus::trust_peer(&dir, hub.public_bundle("")).unwrap();

    run_bus_reissue(
        ctx,
        &BusReissueArgs {
            url: String::new(),
            args: Vec::new(),
        },
    )
    .unwrap();
    let out = b.out();
    for want in [
        r#"Signed "local" a new bus certificate"#,
        &format!("same certificate pin {}", id.cert_sha),
        "on hub: agent bus trust local.pub.json",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    let now = agent_bus::load_identity(&dir, "local").unwrap();
    assert_eq!(now.cert_sha, id.cert_sha, "same key");
    assert_ne!(now.cert_pem, id.cert_pem, "a new certificate");
    let data = std::fs::read(std::path::Path::new(&dir).join("local.pub.json")).unwrap();
    let nb: PeerBundle = serde_json::from_slice(&data).unwrap();
    assert!(
        nb.url == "tls://local.lan:7422" && nb.cert == String::from_utf8_lossy(&now.cert_pem),
        "bundle {nb:?}: want the new certificate and the old url"
    );

    // The peer's side: trusting the new bundle replaces the old one.
    let (peer_dir, _) = peer_identity("peer");
    agent_bus::trust_peer(peer_dir.path(), id.public_bundle("")).unwrap();
    agent_bus::trust_peer(peer_dir.path(), nb).unwrap();
    let peers = agent_bus::load_peers(peer_dir.path()).unwrap();
    assert!(
        peers.len() == 1 && peers[0].cert == String::from_utf8_lossy(&now.cert_pem),
        "the peer holds only the new certificate: {peers:?}"
    );
    assert!(b.restarts().is_empty(), "no bus ran, so none restarts");
}

// A rename stops a running bus and starts it again, as the new name, with
// the settings it ran with; a bus run in the foreground isn't its to stop.
#[test]
fn bus_rename_running_bus_in_the_foreground() {
    crate::require_termd!();
    let mut b = BusEnv::new(TestEnv::with_termd());
    let _name = SessionName::set("rpc-cli-rmux-bus-absent");
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        ..Default::default()
    }) else {
        return;
    };
    let e = err_text(run_bus_rename(b.ctx(), &rename_args("studio")));
    assert!(
        e.contains("agent bus run"),
        "rename with a foreground bus: {e}"
    );
    let dir = b.ctx().cfg().bus_dir();
    assert!(
        agent_bus::previous_hosts(&dir).is_empty(),
        "a refused rename renamed"
    );
    assert!(
        agent_bus::load_identity(&dir, "local").is_ok(),
        "a refused rename renamed"
    );
}

#[test]
fn bus_trust_renames() {
    let mut b = BusEnv::new(TestEnv::new());
    let dir = b.ctx().cfg().bus_dir();
    let (peer_dir, peer) = peer_identity("old-mac");
    agent_bus::trust_peer(&dir, peer.public_bundle("")).unwrap();
    save_ssh_dests(
        b.ctx(),
        &BTreeMap::from([("old-mac".to_string(), "me@mac.lan".to_string())]),
    )
    .unwrap();
    b.env
        .store()
        .create_agent(&Agent {
            name: "helper".into(),
            session_name: "rpc-cli-helper".into(),
            backend: "claude".into(),
            spawned_by: "lead@old-mac".into(),
            created_at: Time::now(),
            ..Default::default()
        })
        .unwrap();

    // The peer renames itself; its new bundle has the same key.
    let renamed = agent_bus::rename_identity(peer_dir.path(), "old-mac", "new-mac").unwrap();
    let file = write_bundle_file(&peer_dir, &renamed.public_bundle(""));

    // A plain trust is refused, pointing at --renames.
    let e = err_text(run_bus_trust(b.ctx(), &trust_args(&file, "", false)));
    assert!(
        e.contains(&format!("agent bus trust {file} --renames old-mac")),
        "plain trust of the renamed bundle: {e}"
    );

    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "status".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_trust(b.ctx(), &trust_args(&file, "Old-Mac", false)).unwrap();
    let out = b.out();
    for want in [
        r#"Trusted "new-mac" as old-mac renamed"#,
        "the spawned_by of 1 agent",
        "its ssh destination (me@mac.lan)",
        "Restarted the bus (--listen 0.0.0.0:7422 --remote-ops list,status)",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    let restarts = b.restarts();
    assert!(
        restarts.len() == 1 && restarts[0].listen == "0.0.0.0:7422",
        "restarts = {restarts:?}"
    );
    let a = b.env.store().get_agent("helper").unwrap().unwrap();
    assert_eq!(a.spawned_by, "lead@new-mac");
    assert_eq!(ssh_dest_for(b.ctx(), "new-mac"), "me@mac.lan");
    assert_eq!(canonical_host(b.ctx(), "OLD-MAC"), "new-mac");

    // --no-restart leaves it to agent bus restart; it only goes with --renames.
    let e = err_text(run_bus_trust(b.ctx(), &trust_args(&file, "", true)));
    assert!(
        e.contains("goes with --renames"),
        "--no-restart without --renames: {e}"
    );
}

#[test]
fn bus_untrust() {
    let mut b = BusEnv::new(TestEnv::new());
    let dir = b.ctx().cfg().bus_dir();
    let (_hub_dir, hub) = peer_identity("hub");
    agent_bus::trust_peer(&dir, hub.public_bundle("tls://hub.lan:7422")).unwrap();
    save_ssh_dests(
        b.ctx(),
        &BTreeMap::from([("hub".to_string(), "me@hub.lan".to_string())]),
    )
    .unwrap();
    let e = err_text(run_bus_untrust(b.ctx(), &untrust_args("nobody", false)));
    assert!(
        e.contains("trusted: hub"),
        "untrusting a host that isn't trusted: {e}"
    );

    // With the bus running as a leaf: restarted, unless --no-restart.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_untrust(b.ctx(), &untrust_args("HUB", true)).unwrap();
    let out = b.out();
    for want in [
        r#"Untrusted "hub""#,
        "Removed its ssh destination (me@hub.lan)",
        "hub was the hub this host links to",
        "Restart the bus to apply: agent bus restart",
        "on hub, agent bus untrust local",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    assert!(b.restarts().is_empty(), "--no-restart restarted");
    assert!(
        agent_bus::load_peers(&dir).unwrap().is_empty(),
        "peers left"
    );
    assert!(
        load_ssh_dests(b.ctx()).unwrap().is_empty(),
        "ssh destinations left"
    );

    let (_leaf_dir, leaf) = peer_identity("leaf");
    agent_bus::trust_peer(&dir, leaf.public_bundle("")).unwrap();
    run_bus_untrust(b.ctx(), &untrust_args("leaf", false)).unwrap();
    let restarts = b.restarts();
    assert!(
        restarts.len() == 1 && restarts[0].remote_ops == ["list"],
        "restarts = {restarts:?}"
    );
}

// Restart starts the bus with the settings it reports.
#[test]
fn bus_restart_settings() {
    let mut b = BusEnv::new(TestEnv::new());
    let e = err_text(run_bus_restart(b.ctx(), &restart_args()));
    assert!(e.contains("nothing to restart"), "restart with no bus: {e}");
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        leaf_addr: "0.0.0.0:7422".into(),
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "send".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_restart(b.ctx(), &restart_args()).unwrap();
    let want = "--listen 0.0.0.0:7422 --remote-ops list,send";
    let restarts = b.restarts();
    assert!(
        restarts.len() == 1 && restarts[0].to_string() == want,
        "restarted with {restarts:?}"
    );
    let out = b.out();
    assert!(
        out.contains("Bus restarted in session") && out.contains(want),
        "output:\n{out}"
    );
}

// Restart saves the settings it restarts with; a flag changes just that
// one; an op the bus doesn't know is refused before anything is stopped.
#[test]
fn bus_restart_flags_and_saved() {
    let mut b = BusEnv::new(TestEnv::new());
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "send".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_restart(b.ctx(), &restart_args()).unwrap();
    let saved = load_bus_settings(b.ctx()).unwrap().expect("saved settings");
    assert_eq!(
        saved.to_string(),
        "--listen 0.0.0.0:7422 --remote-ops list,send"
    );

    let ops_given = |f: &str| f == "remote-ops";
    let mut args = restart_args();
    args.remote_ops = vec!["list".into(), "send".into(), "resume".into()];
    bus_restart(b.ctx(), &args, &ops_given).unwrap();
    let want = "--listen 0.0.0.0:7422 --remote-ops list,send,resume";
    let restarts = b.restarts();
    assert_eq!(
        restarts.last().unwrap().to_string(),
        want,
        "only the ops changed"
    );
    assert_eq!(
        load_bus_settings(b.ctx()).unwrap().unwrap().to_string(),
        want
    );
    let out = b.out();
    assert!(
        out.contains("settings saved for agent bus start"),
        "output:\n{out}"
    );

    let n = b.restarts().len();
    args.remote_ops = vec!["list".into(), "sned".into()];
    let e = err_text(bus_restart(b.ctx(), &args, &ops_given));
    assert!(
        e.contains(r#"unknown op "sned" in --remote-ops: the ops are list, status"#),
        "restart with a typo: {e}"
    );
    assert_eq!(
        b.restarts().len(),
        n,
        "restarted the bus with an op it doesn't know"
    );
}

// Start uses the saved settings for the flags it isn't given, the defaults
// when none were saved, and refuses a broken settings file.
#[test]
fn bus_start_settings() {
    let b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let mut args = BusStartArgs {
        listen: String::new(),
        remote_ops: [
            "list", "status", "capture", "send", "respond", "friction", "logs",
        ]
        .map(String::from)
        .to_vec(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    let none = |_: &str| false;
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        (
            "--remote-ops list,status,capture,send,respond,friction,logs".to_string(),
            ""
        ),
        "no saved settings: want the defaults"
    );

    save_bus_settings(
        ctx,
        &BusSettings {
            listen: "0.0.0.0:7422".into(),
            remote_ops: vec!["list".into(), "resume".into()],
            task_store: None,
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        s.to_string(),
        "--listen 0.0.0.0:7422 --remote-ops list,resume"
    );
    assert_eq!(from, "; saved settings");

    args.listen = "0.0.0.0:7499".into();
    let (s, from) = start_settings(ctx, &args, &|f| f == "listen").unwrap();
    assert_eq!(
        s.to_string(),
        "--listen 0.0.0.0:7499 --remote-ops list,resume"
    );
    assert!(from.contains("with the flags given"), "{from}");

    // Settings saved by an agent that still had --client-port: the field is ignored.
    std::fs::write(
        bus_settings_path(ctx),
        r#"{"listen": "0.0.0.0:7422", "client_port": 7420, "remote_ops": ["list"]}"#,
    )
    .unwrap();
    let (s, _) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(s.to_string(), "--listen 0.0.0.0:7422 --remote-ops list");

    std::fs::write(bus_settings_path(ctx), "{not json").unwrap();
    let e = err_text(start_settings(ctx, &args, &none));
    assert!(e.contains("fix or delete it"), "broken settings file: {e}");

    // The file as start writes it.
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: String::new(),
            remote_ops: vec!["list".into()],
            task_store: None,
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(bus_settings_path(ctx)).unwrap(),
        "{\n  \"remote_ops\": [\n    \"list\"\n  ]\n}\n"
    );
}

// --remote-ops defaults to agent_bus::DEFAULT_REMOTE_OPS: every op, keys,
// spawn and resume too. A list saved before that, an old default without
// them, is still what start runs with: a person chose it, and only a flag
// changes it.
#[test]
fn bus_start_keeps_saved_ops_without_the_new_defaults() {
    use crate::cli::testenv::parse_args;
    let defaults: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let all: Vec<String> = agent_bus::ALL_OPS.iter().map(|s| s.to_string()).collect();
    assert_eq!(defaults, all, "the default is every op");
    let args: BusStartArgs = parse_args("bus start", &[]);
    assert_eq!(args.remote_ops, defaults, "bus start's default");
    let run: crate::cli::bus::BusRunArgs = parse_args("bus run", &[]);
    assert_eq!(run.remote_ops, defaults, "bus run's default");

    let b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        (
            "--remote-ops list,status,capture,send,respond,keys,spawn,friction,logs,resume,fleet,template,manage,roster,stage,state,index,tasks,practice,cleanup,revive,restart,stream,transcript".to_string(),
            ""
        ),
        "nothing saved: the new defaults (retired ops filtered out)"
    );

    let old = [
        "list", "status", "capture", "send", "respond", "friction", "logs",
    ];
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: String::new(),
            remote_ops: old.map(String::from).to_vec(),
            task_store: None,
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        (
            "--remote-ops list,status,capture,send,respond,friction,logs".to_string(),
            "; saved settings"
        ),
        "a saved list is used as saved"
    );
    let (s, _) = start_settings(ctx, &args, &|f| f == "remote-ops").unwrap();
    assert!(
        s.to_string().ends_with(
            ",logs,resume,fleet,template,manage,roster,stage,state,index,tasks,practice,cleanup,revive,restart,stream,transcript"
        ),
        "--remote-ops given: {s}"
    );
}

// A restart keeps the bus's session, getting a fresh shell under the same
// terminal id, and the new bus run is typed into it. (/bin/echo stands in for
// the agent binary: it prints the command line instead of running a bus.)
#[test]
fn restart_bus_keeps_session() {
    crate::require_termd!();
    let mut b = BusEnv::new(TestEnv::with_termd());
    let _name = SessionName::set("rpc-cli-rmux-bus");
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into()],
        ..Default::default()
    }) else {
        return;
    };
    let termd = Arc::clone(b.env.termd_ops());
    let session = bus_session();
    termd.create_session(&session, &Default::default()).unwrap();
    let before = termd.first_pane(&session).unwrap();
    let (dir, host) = {
        let bus = &b.buses[0].0;
        (bus.dir.path().to_path_buf(), bus.host.clone())
    };
    let with_binary = |bin: &str| {
        let ctx = ctx_with(&b.env, |c| c.agent_binary = bin.into());
        let (dir, host) = (dir.clone(), host.clone());
        ctx.set_bus_connect(move || agent_bus::connect_local(&dir, &host));
        ctx
    };

    let s = BusSettings {
        listen: String::new(),
        remote_ops: vec!["list".into(), "resume".into()],
        task_store: None,
        non_agent_namespaces: None,
    };
    restart_bus(&with_binary("/bin/echo"), &s).unwrap();
    assert!(
        termd.session_exists(&session).unwrap(),
        "restart closed the bus session"
    );
    let after = termd.first_pane(&session).unwrap();
    assert_ne!(
        after.pid, before.pid,
        "restart kept the old shell; want a fresh one"
    );
    let want = "bus run --remote-ops list,resume";
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let out = termd.capture(&session, 20).unwrap_or_default();
        if out.contains(want) {
            break;
        }
        assert!(Instant::now() < deadline, "pane never ran {want:?}:\n{out}");
        std::thread::sleep(Duration::from_millis(50));
    }

    // A setting the bus can't start with is refused before the bus stops.
    let shell = termd.first_pane(&session).unwrap();
    let e = err_text(restart_bus(&with_binary(""), &BusSettings::default()));
    assert!(
        e.contains("can't locate the agent binary"),
        "restart without a binary: {e}"
    );
    let now = termd.first_pane(&session).unwrap();
    assert_eq!(
        now.pid, shell.pid,
        "restart stopped the bus before finding it couldn't start one"
    );
    let _ = termd.kill_session(&session);
}

// --task-store on|off persists in bus/settings.json across start_settings,
// bus_restart, bus_run_command, and `agent bus run --saved` (what the systemd
// unit runs). Invalid values are refused.
#[test]
fn task_store_role_persists_across_settings_restart_and_saved() {
    use crate::cli::bus::{BusRunArgs, bus_run_command, run_settings};
    let mut b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;

    // 1. start_settings saves explicit --task-store on (leaf) and reloads it.
    let mut args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into(), "tasks".into()],
        task_store: "on".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    let (s, _) = start_settings(ctx, &args, &|f| f == "task-store").unwrap();
    assert_eq!(s.task_store, Some(true));
    assert!(s.effective_task_store());
    assert_eq!(s.to_string(), "--remote-ops list,tasks --task-store on");
    save_bus_settings(ctx, &s).unwrap();

    // Subsequent start with no flags keeps saved task_store: Some(true).
    args.task_store.clear();
    let (reloaded, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(reloaded.task_store, Some(true));
    assert_eq!(from, "; saved settings");

    // bus_run_command includes `--task-store on`.
    let mut cfg = ctx.cfg().clone();
    cfg.agent_binary = "/usr/local/bin/agent".into();
    let cmd_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cmd_ctx.set_cfg(cfg);
    assert!(
        bus_run_command(&cmd_ctx, "local", &reloaded)
            .unwrap()
            .ends_with("--task-store on")
    );

    // 2. `bus run --saved` restores task_store = "on" from bus/settings.json,
    // and an explicit `--task-store off` overrides the saved setting.
    let run_args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["list".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: true,
        args: Vec::new(),
    };
    let from_saved = run_settings(ctx, &run_args, &none).unwrap();
    assert_eq!(from_saved.task_store, "on");
    let overridden = run_settings(
        ctx,
        &BusRunArgs {
            task_store: "off".into(),
            ..run_args.clone()
        },
        &|f| f == "task-store",
    )
    .unwrap();
    assert_eq!(overridden.task_store, "off");

    // 3. Invalid --task-store value is refused on start, run, and restart.
    assert!(
        start_settings(
            ctx,
            &BusStartArgs {
                task_store: "maybe".into(),
                ..args.clone()
            },
            &|f| f == "task-store",
        )
        .is_err()
    );
    assert!(
        run_settings(
            ctx,
            &BusRunArgs {
                task_store: "maybe".into(),
                ..run_args
            },
            &|f| f == "task-store",
        )
        .is_err()
    );

    // 4. `agent bus restart --task-store off` updates running settings and saves
    // `"task_store": false` in bus/settings.json.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        leaf_addr: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "tasks".into()],
        task_store: true,
        task_store_setting: Some(true),
        ..Default::default()
    }) else {
        return;
    };
    let mut rargs = restart_args();
    rargs.task_store = "off".into();
    bus_restart(b.ctx(), &rargs, &|f| f == "task-store").unwrap();
    let restarted = b.restarts();
    assert_eq!(restarted.len(), 1);
    assert_eq!(restarted[0].task_store, Some(false));
    assert!(!restarted[0].effective_task_store());
    let saved = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(saved.task_store, Some(false));
    let raw_json = std::fs::read_to_string(bus_settings_path(b.ctx())).unwrap();
    assert!(raw_json.contains("\"task_store\": false"), "{raw_json}");
}

// When the task store role is wanted (by --listen or --task-store on) but
// --remote-ops excludes `tasks`, `bus start` and `bus restart` print one
// stderr warning line naming `agent bus restart --remote-ops <list>,tasks`,
// and `bus status` (text and --json) reports `off (tasks not in --remote-ops)`.
#[test]
fn task_store_missing_op_warns_on_start_and_restart() {
    use crate::cli::bus::{bus_start, bus_status};

    let mut b = BusEnv::new(TestEnv::new());
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        leaf_addr: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "send".into()],
        task_store: false,
        task_store_setting: None,
        ..Default::default()
    }) else {
        return;
    };

    // Saved settings predating `tasks` on a listening hub: `bus start` warns on stderr.
    save_bus_settings(
        b.ctx(),
        &BusSettings {
            listen: "0.0.0.0:7422".into(),
            remote_ops: vec!["list".into(), "send".into()],
            task_store: None,
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let noop_start = |_: &Ctx, _: &BusSettings| Ok(());
    let default_start = BusStartArgs {
        listen: String::new(),
        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| s.to_string())
            .collect(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    b.env.take_err();
    bus_start(b.ctx(), &default_start, &|_| false, &noop_start).unwrap();
    let start_err = b.env.take_err();
    let start_lines: Vec<&str> = start_err.lines().collect();
    assert_eq!(start_lines.len(), 1, "expected 1 stderr line:\n{start_err}");
    assert!(
        start_lines[0].contains("off (tasks not in --remote-ops)")
            && start_lines[0].contains("agent bus restart --remote-ops list,send,tasks"),
        "unexpected bus start warning: {}",
        start_lines[0]
    );
    let start_out = b.out();
    assert!(
        start_out.contains("  task store: off (tasks not in --remote-ops)\n"),
        "bus start status output:\n{start_out}"
    );

    // `bus status --json` also reports `off (tasks not in --remote-ops)`.
    bus_status(b.ctx(), true).unwrap();
    let json_out: serde_json::Value = serde_json::from_str(&b.out()).unwrap();
    assert_eq!(
        json_out["task_store"],
        serde_json::json!("off (tasks not in --remote-ops)"),
        "{json_out}"
    );

    // Leaf with explicit `--task-store on` and `remote_ops` lacking `tasks` also warns.
    let leaf_on_args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into(), "send".into()],
        task_store: "on".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    b.env.take_err();
    bus_start(
        b.ctx(),
        &leaf_on_args,
        &|f| matches!(f, "listen" | "remote-ops" | "task-store"),
        &noop_start,
    )
    .unwrap();
    let leaf_on_err = b.env.take_err();
    assert_eq!(
        leaf_on_err.lines().count(),
        1,
        "expected 1 stderr line:\n{leaf_on_err}"
    );
    assert!(
        leaf_on_err.contains("agent bus restart --remote-ops list,send,tasks"),
        "unexpected leaf --task-store on warning:\n{leaf_on_err}"
    );

    // Leaf without the role does not warn even when `tasks` is not in `--remote-ops`.
    let leaf_off_args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into(), "send".into()],
        task_store: "off".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    b.env.take_err();
    bus_start(
        b.ctx(),
        &leaf_off_args,
        &|f| matches!(f, "listen" | "remote-ops" | "task-store"),
        &noop_start,
    )
    .unwrap();
    assert!(
        b.env.take_err().is_empty(),
        "leaf with role off should not warn"
    );

    // `bus restart` on a listening hub without `tasks` in `--remote-ops` prints
    // one stderr line with the exact restart command to add `tasks`.
    b.env.take_err();
    run_bus_restart(b.ctx(), &restart_args()).unwrap();
    let restart_err = b.env.take_err();
    let restart_lines: Vec<&str> = restart_err.lines().collect();
    assert_eq!(
        restart_lines.len(),
        1,
        "expected 1 stderr line:\n{restart_err}"
    );
    assert!(
        restart_lines[0].contains("off (tasks not in --remote-ops)")
            && restart_lines[0].contains("agent bus restart --remote-ops list,send,tasks"),
        "unexpected bus restart warning: {}",
        restart_lines[0]
    );

    // Restarting with `tasks` included (or `--task-store off`) produces no warning.
    let mut fixed = restart_args();
    fixed.remote_ops = vec!["list".into(), "send".into(), "tasks".into()];
    b.env.take_err();
    bus_restart(b.ctx(), &fixed, &|f| f == "remote-ops").unwrap();
    assert!(
        b.env.take_err().is_empty(),
        "restart with tasks in --remote-ops should not warn"
    );

    let mut opted_out = restart_args();
    opted_out.task_store = "off".into();
    b.env.take_err();
    bus_restart(b.ctx(), &opted_out, &|f| f == "task-store").unwrap();
    assert!(
        b.env.take_err().is_empty(),
        "restart with --task-store off should not warn"
    );
}

// --non-agent-namespaces on|off defaults to on, persists in bus/settings.json
// across start_settings, bus_restart, bus_run_command, and `bus run --saved`,
// and refuses invalid values.
#[test]
fn non_agent_namespaces_persists_across_settings_restart_and_saved() {
    use crate::cli::bus::{BusRunArgs, bus_run_command, bus_status, run_settings};
    let mut b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;

    // 1. Default is on (`None`), omitted from settings.json and flag formatting.
    let mut args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into(), "stream".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    let (def, _) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(def.non_agent_namespaces, None);
    assert!(def.effective_non_agent_namespaces());
    assert!(!def.to_string().contains("--non-agent-namespaces"), "{def}");

    // 2. Explicit `--non-agent-namespaces off` saves and reloads across start/run --saved.
    args.non_agent_namespaces = "off".into();
    let (s, _) = start_settings(ctx, &args, &|f| f == "non-agent-namespaces").unwrap();
    assert_eq!(s.non_agent_namespaces, Some(false));
    assert!(!s.effective_non_agent_namespaces());
    assert!(s.to_string().ends_with("--non-agent-namespaces off"), "{s}");
    save_bus_settings(ctx, &s).unwrap();
    let raw = std::fs::read_to_string(bus_settings_path(ctx)).unwrap();
    assert!(raw.contains("\"non_agent_namespaces\": false"), "{raw}");

    args.non_agent_namespaces.clear();
    let (reloaded, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(reloaded.non_agent_namespaces, Some(false));
    assert_eq!(from, "; saved settings");

    let mut cfg = ctx.cfg().clone();
    cfg.agent_binary = "/usr/local/bin/agent".into();
    let cmd_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cmd_ctx.set_cfg(cfg);
    assert!(
        bus_run_command(&cmd_ctx, "local", &reloaded)
            .unwrap()
            .ends_with("--non-agent-namespaces off")
    );

    let run_args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["list".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: true,
        args: Vec::new(),
    };
    let from_saved = run_settings(ctx, &run_args, &none).unwrap();
    assert_eq!(from_saved.non_agent_namespaces, "off");
    let overridden = run_settings(
        ctx,
        &BusRunArgs {
            non_agent_namespaces: "on".into(),
            ..run_args.clone()
        },
        &|f| f == "non-agent-namespaces",
    )
    .unwrap();
    assert_eq!(overridden.non_agent_namespaces, "on");

    // 3. Invalid values refused on start and run.
    assert!(
        start_settings(
            ctx,
            &BusStartArgs {
                non_agent_namespaces: "maybe".into(),
                ..args.clone()
            },
            &|f| f == "non-agent-namespaces",
        )
        .is_err()
    );
    assert!(
        run_settings(
            ctx,
            &BusRunArgs {
                non_agent_namespaces: "maybe".into(),
                ..run_args
            },
            &|f| f == "non-agent-namespaces",
        )
        .is_err()
    );

    // 4. `bus restart --non-agent-namespaces off` updates running settings & settings.json,
    //    and `bus status` text + JSON show the setting.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into(), "stream".into()],
        non_agent_namespaces: false,
        non_agent_namespaces_setting: Some(false),
        ..Default::default()
    }) else {
        return;
    };
    bus_status(b.ctx(), false).unwrap();
    let text = b.out();
    assert!(
        text.contains("  non-agent namespaces: off (agents only)\n"),
        "{text}"
    );
    bus_status(b.ctx(), true).unwrap();
    let json_out: serde_json::Value = serde_json::from_str(&b.out()).unwrap();
    assert_eq!(json_out["non_agent_namespaces"], serde_json::json!("off"));

    let mut rargs = restart_args();
    rargs.non_agent_namespaces = "on".into();
    bus_restart(b.ctx(), &rargs, &|f| f == "non-agent-namespaces").unwrap();
    let restarted = b.restarts();
    assert_eq!(restarted.len(), 1);
    assert_eq!(restarted[0].non_agent_namespaces, Some(true));
    assert!(restarted[0].effective_non_agent_namespaces());
    let saved = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(saved.non_agent_namespaces, Some(true));
}

// Saved bus/settings.json and pre-migration running buses that list retired ops
// (`screen`, `input`) migrate cleanly: stripped on read with one stderr notice
// naming them, saved file rewritten once (never again on subsequent reads).
#[test]
fn retired_ops_in_saved_settings_and_running_bus_are_migrated_once() {
    use std::os::unix::fs::MetadataExt;

    use crate::cli::bus::{BusRunArgs, bus_start, run_settings};

    let mut b = BusEnv::new(TestEnv::new());
    let none = |_: &str| false;
    let settings_path = bus_settings_path(b.ctx());

    // 1. Old bus/settings.json containing both retired ops ("screen", "input"):
    //    `start_settings` strips them, prints one stderr notice naming both,
    //    and rewrites bus/settings.json once.
    std::fs::write(
        &settings_path,
        r#"{
  "listen": "0.0.0.0:7422",
  "remote_ops": [
    "list",
    "status",
    "screen",
    "input",
    "stream"
  ],
  "task_store": false,
  "non_agent_namespaces": false
}
"#,
    )
    .unwrap();
    let start_args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    b.env.take_err();
    let (s, from) = start_settings(b.ctx(), &start_args, &none).unwrap();
    assert_eq!(from, "; saved settings");
    assert_eq!(s.listen, "0.0.0.0:7422");
    assert_eq!(s.remote_ops, vec!["list", "status", "stream"]);
    assert_eq!(s.task_store, Some(false));
    assert_eq!(s.non_agent_namespaces, Some(false));
    let err1 = b.env.take_err();
    let lines1: Vec<&str> = err1.lines().collect();
    assert_eq!(lines1.len(), 1, "expected 1 stderr notice:\n{err1}");
    assert!(
        lines1[0].contains("screen") && lines1[0].contains("input"),
        "notice must name both retired ops: {}",
        lines1[0]
    );
    let rewritten = std::fs::read_to_string(&settings_path).unwrap();
    assert!(
        !rewritten.contains("\"screen\"") && !rewritten.contains("\"input\""),
        "rewritten settings still contain retired ops:\n{rewritten}"
    );
    let ino_after_first = std::fs::metadata(&settings_path).unwrap().ino();

    // Second read (`bus run --saved` and `load_bus_settings`): zero stderr
    // notices and no second rewrite (atomic rename would allocate a new inode).
    let run_args = BusRunArgs {
        listen: String::new(),
        remote_ops: vec!["list".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: true,
        args: Vec::new(),
    };
    let from_saved = run_settings(b.ctx(), &run_args, &none).unwrap();
    assert_eq!(from_saved.remote_ops, vec!["list", "status", "stream"]);
    assert!(
        b.env.take_err().is_empty(),
        "second read of migrated settings must not emit another notice"
    );
    assert_eq!(
        std::fs::metadata(&settings_path).unwrap().ino(),
        ino_after_first,
        "already-clean settings file must not be rewritten again"
    );

    // 2. Single retired op + duplicate retired op: deduplicated notice, rewritten once.
    std::fs::write(
        &settings_path,
        r#"{"remote_ops": ["list", "screen", "screen", "stream"]}"#,
    )
    .unwrap();
    b.env.take_err();
    let loaded = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(loaded.remote_ops, vec!["list", "stream"]);
    let err2 = b.env.take_err();
    assert_eq!(err2.lines().count(), 1, "{err2}");
    assert!(
        err2.contains("remote op screen ") && !err2.contains("input"),
        "expected singular deduplicated notice:\n{err2}"
    );

    // 3. `bus start` with an old settings file succeeds, strips retired ops, and
    //    emits one stderr notice naming them.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into(), "status".into(), "stream".into()],
        ..Default::default()
    }) else {
        return;
    };
    std::fs::write(
        &settings_path,
        r#"{"remote_ops": ["list", "screen", "input", "stream"]}"#,
    )
    .unwrap();
    let started = std::cell::RefCell::new(Vec::new());
    b.env.take_err();
    bus_start(b.ctx(), &start_args, &none, &|_, s| {
        started.borrow_mut().push(s.clone());
        Ok(())
    })
    .unwrap();
    let started = started.into_inner();
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].remote_ops, vec!["list", "stream"]);
    let start_err = b.env.take_err();
    assert_eq!(start_err.lines().count(), 1, "{start_err}");
    assert!(
        start_err.contains("screen") && start_err.contains("input"),
        "{start_err}"
    );

    // 4. `bus restart` against an older running bus that still advertises
    //    `screen` and `input` strips them with one stderr notice, restarts
    //    cleanly, and saves clean bus/settings.json.
    let mut b2 = BusEnv::new(TestEnv::new());
    let Some(()) = b2.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec![
            "list".into(),
            "status".into(),
            "screen".into(),
            "input".into(),
            "stream".into(),
        ],
        ..Default::default()
    }) else {
        return;
    };
    b2.env.take_err();
    run_bus_restart(b2.ctx(), &restart_args()).unwrap();
    let restart_err = b2.env.take_err();
    assert_eq!(restart_err.lines().count(), 1, "{restart_err}");
    assert!(
        restart_err.contains("screen") && restart_err.contains("input"),
        "{restart_err}"
    );
    let restarted = b2.restarts();
    assert_eq!(restarted.len(), 1);
    assert_eq!(restarted[0].remote_ops, vec!["list", "status", "stream"]);
    let saved_after_restart = load_bus_settings(b2.ctx()).unwrap().unwrap();
    assert_eq!(
        saved_after_restart.remote_ops,
        vec!["list", "status", "stream"]
    );
    assert!(
        b2.env.take_err().is_empty(),
        "saved settings after restart must already be clean"
    );
}

// A saved bus/settings.json containing only retired ops (`screen`, `input`)
// strips down to `[]`, formats as `--remote-ops ""`, builds a `bus run
// --remote-ops ''` command whose clap-parsed `[""]` collapses back to `[]` in
// `run_settings`/`start_settings`/`bus_restart`, and produces valid
// `zconfig::router_json`. Also checks `run_settings` validates `--remote-ops`
// without `--saved` and filters retired ops out of fresh defaults.
#[test]
fn retired_only_remote_ops_round_trips_empty_through_run_command_and_router_json() {
    use crate::cli::bus::{BusRunArgs, bus_run_command, run_settings};
    use crate::cli::testenv::parse_args;

    let mut b = BusEnv::new(TestEnv::new());
    let settings_path = bus_settings_path(b.ctx());
    std::fs::write(&settings_path, r#"{"remote_ops": ["screen", "input"]}"#).unwrap();

    b.env.take_err();
    let s = load_bus_settings(b.ctx())
        .unwrap()
        .expect("migrated settings");
    assert!(s.remote_ops.is_empty(), "expected empty remote_ops: {s:?}");
    assert_eq!(s.to_string(), "--remote-ops \"\"");
    let err = b.env.take_err();
    assert_eq!(err.lines().count(), 1, "{err}");
    assert!(err.contains("screen") && err.contains("input"), "{err}");

    let mut cfg = b.ctx().cfg().clone();
    cfg.agent_binary = "/usr/local/bin/agent".into();
    let cmd_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cmd_ctx.set_cfg(cfg);
    let cmd = bus_run_command(&cmd_ctx, "local", &s).unwrap();
    assert!(
        cmd.ends_with(" bus run --remote-ops ''"),
        "unexpected bus_run_command for empty remote_ops: {cmd}"
    );

    // Clap parses `--remote-ops ""` into `vec![""]`; run_settings/start_settings/
    // bus_restart must all collapse it to `vec![]`.
    let parsed_run: BusRunArgs = parse_args("bus run", &["--remote-ops", ""]);
    assert_eq!(parsed_run.remote_ops, vec![""]);
    let effective_run = run_settings(b.ctx(), &parsed_run, &|f| f == "remote-ops").unwrap();
    assert!(
        effective_run.remote_ops.is_empty(),
        "run_settings left empty string in remote_ops: {:?}",
        effective_run.remote_ops
    );

    let parsed_start: BusStartArgs = parse_args("bus start", &["--remote-ops", ""]);
    let (effective_start, _) =
        start_settings(b.ctx(), &parsed_start, &|f| f == "remote-ops").unwrap();
    assert!(effective_start.remote_ops.is_empty());

    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into()],
        ..Default::default()
    }) else {
        return;
    };
    let parsed_restart: BusRestartArgs = parse_args("bus restart", &["--remote-ops", ""]);
    bus_restart(b.ctx(), &parsed_restart, &|f| f == "remote-ops").unwrap();
    let restarted = b.restarts();
    assert_eq!(restarted.len(), 1);
    assert!(restarted[0].remote_ops.is_empty());

    // `zconfig::router_json` accepts the empty remote_ops list cleanly.
    let bus_dir = std::path::PathBuf::from(b.ctx().cfg().bus_dir());
    let id = agent_bus::load_identity(&bus_dir, "local").unwrap();
    let cfg_json = agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
        dir: &bus_dir,
        id: &id,
        peers: &[],
        listen: None,
        remote_ops: Some(&effective_run.remote_ops),
    })
    .expect("router_json must accept empty remote_ops");
    assert!(cfg_json.is_object());

    // `run_settings` validates `--remote-ops` even without `--saved`, and fresh
    // `bus run` defaults omit retired ops (`screen`, `input`).
    let bogus_run: BusRunArgs = parse_args("bus run", &["--remote-ops", "bogus"]);
    let bogus_err = err_text(run_settings(b.ctx(), &bogus_run, &|f| f == "remote-ops"));
    assert!(
        bogus_err.contains("unknown op \"bogus\""),
        "expected check_bus_settings refusal without --saved: {bogus_err}"
    );

    let fresh_run: BusRunArgs = parse_args("bus run", &[]);
    let effective_fresh = run_settings(b.ctx(), &fresh_run, &|_| false).unwrap();
    assert!(
        !effective_fresh
            .remote_ops
            .iter()
            .any(|o| o == "screen" || o == "input"),
        "fresh bus run defaults must not include retired ops: {:?}",
        effective_fresh.remote_ops
    );
}

// Migration preserves file permissions (`0o600` stays `0o600`), preserves
// unknown JSON fields, does not rewrite read-only (`0o444`) files, and
// read-only / `--no-restart` callers do not mutate settings or emit notices.
#[test]
fn migration_preserves_file_mode_unknown_fields_and_readonly_files() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let mut b = BusEnv::new(TestEnv::new());
    let settings_path = bus_settings_path(b.ctx());

    // 1. 0o600 file with unknown JSON fields: readonly helper leaves disk untouched,
    //    mutating load_bus_settings rewrites once keeping 0o600 and unknown keys.
    std::fs::write(
        &settings_path,
        r#"{
  "listen": "0.0.0.0:7422",
  "client_port": 7420,
  "future_setting": {
    "enabled": true
  },
  "remote_ops": [
    "list",
    "screen",
    "input",
    "stream"
  ]
}
"#,
    )
    .unwrap();
    std::fs::set_permissions(&settings_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let ino_before = std::fs::metadata(&settings_path).unwrap().ino();

    b.env.take_err();
    let ro = load_bus_settings_readonly(b.ctx()).unwrap().unwrap();
    assert_eq!(ro.remote_ops, vec!["list", "stream"]);
    assert!(
        b.env.take_err().is_empty(),
        "readonly load must not emit a stderr notice"
    );
    assert_eq!(
        std::fs::metadata(&settings_path).unwrap().ino(),
        ino_before,
        "readonly load must not rewrite settings.json"
    );
    assert!(
        std::fs::read_to_string(&settings_path)
            .unwrap()
            .contains("\"screen\""),
        "readonly load must leave disk file intact"
    );

    let migrated = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(migrated.remote_ops, vec!["list", "stream"]);
    let mode_after = std::fs::metadata(&settings_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode_after, 0o600, "migration must preserve 0o600 file mode");
    let raw_after: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_path).unwrap()).unwrap();
    assert_eq!(raw_after["client_port"], serde_json::json!(7420));
    assert_eq!(
        raw_after["future_setting"]["enabled"],
        serde_json::json!(true)
    );
    assert_eq!(
        raw_after["remote_ops"],
        serde_json::json!(["list", "stream"])
    );
    assert_eq!(b.env.take_err().lines().count(), 1);

    // 2. Read-only (0o444) settings.json inside a writable bus/ dir: skipped
    //    on disk (inode & mode preserved), stripped in memory with accurate notice.
    std::fs::write(
        &settings_path,
        r#"{"remote_ops": ["list", "screen", "stream"]}"#,
    )
    .unwrap();
    std::fs::set_permissions(&settings_path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let ro_ino = std::fs::metadata(&settings_path).unwrap().ino();

    b.env.take_err();
    let in_mem = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(in_mem.remote_ops, vec!["list", "stream"]);
    assert_eq!(
        std::fs::metadata(&settings_path).unwrap().ino(),
        ro_ino,
        "0o444 settings.json must not be replaced via rename"
    );
    assert_eq!(
        std::fs::metadata(&settings_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    let ro_err = b.env.take_err();
    assert_eq!(ro_err.lines().count(), 1, "{ro_err}");
    assert!(
        ro_err.contains("ignoring") && ro_err.contains("read-only") && ro_err.contains("screen"),
        "expected accurate read-only notice: {ro_err}"
    );
    std::fs::set_permissions(&settings_path, std::fs::Permissions::from_mode(0o644)).unwrap();

    // 3. `untrust --no-restart` against an older running bus advertising
    //    `screen`/`input` must not emit a spurious migration notice.
    let peer = agent_bus::init_identity(temp_dir("peer-").path(), "peer").unwrap();
    agent_bus::trust_peer(b.ctx().cfg().bus_dir(), peer.public_bundle("")).unwrap();
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into(), "screen".into(), "input".into()],
        ..Default::default()
    }) else {
        return;
    };
    b.env.take_err();
    run_bus_untrust(
        b.ctx(),
        &BusUntrustArgs {
            no_restart: true,
            args: vec!["peer".into()],
        },
    )
    .unwrap();
    assert!(
        b.env.take_err().is_empty(),
        "untrust --no-restart must not emit a retired-op notice"
    );
}

// Leftover `bus/mux.lock` (and stale `bus/mux.sock`) are removed once iff no
// process holds an exclusive flock on `mux.lock`. A held lock leaves both
// files untouched and says so; a live listener on an orphaned `mux.sock`, an
// unreadable lock file, or symlinks are also left untouched with a notice.
#[test]
fn retired_mux_files_cleanup_respects_flock_socket_state_and_runs_once() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixListener;

    use crate::cli::bus_sock::{LockAttempt, open_lock_file, try_flock_nonblocking};

    let b = BusEnv::new(TestEnv::new());
    let bus_dir = std::path::PathBuf::from(b.ctx().cfg().bus_dir());
    let lock_path = bus_dir.join("mux.lock");
    let sock_path = bus_dir.join("mux.sock");

    // 1. Unlocked leftover mux.lock + stale mux.sock: removed on first call
    //    with one stderr notice naming both; second call is a silent no-op.
    std::fs::write(&lock_path, b"").unwrap();
    let stale_ln = UnixListener::bind(&sock_path).unwrap();
    drop(stale_ln);
    assert!(lock_path.exists() && sock_path.exists());

    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(!lock_path.exists(), "unlocked mux.lock must be removed");
    assert!(!sock_path.exists(), "stale mux.sock must be removed");
    let err1 = b.env.take_err();
    assert_eq!(err1.lines().count(), 1, "{err1}");
    assert!(
        err1.contains("mux.lock") && err1.contains("mux.sock"),
        "expected notice naming both removed files: {err1}"
    );

    cleanup_retired_mux_files(b.ctx());
    assert!(
        b.env.take_err().is_empty(),
        "second cleanup call must be a silent no-op"
    );
    assert!(!lock_path.exists() && !sock_path.exists());

    // 2. Read-only (0o400) unlocked mux.lock alone: removed cleanly.
    std::fs::write(&lock_path, b"").unwrap();
    std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o400)).unwrap();
    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(
        !lock_path.exists(),
        "read-only unlocked mux.lock must be removed"
    );
    let err2 = b.env.take_err();
    assert_eq!(err2.lines().count(), 1, "{err2}");
    assert!(
        err2.contains("mux.lock") && !err2.contains("mux.sock"),
        "{err2}"
    );

    // 3. Unreadable (0o000) mux.lock: left untouched with a notice (skipped as root).
    // SAFETY: `geteuid` has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        std::fs::write(&lock_path, b"").unwrap();
        std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o000)).unwrap();
        b.env.take_err();
        cleanup_retired_mux_files(b.ctx());
        assert!(lock_path.exists(), "unreadable mux.lock must stay in place");
        let err_unreadable = b.env.take_err();
        assert_eq!(err_unreadable.lines().count(), 1, "{err_unreadable}");
        assert!(
            err_unreadable.contains("mux.lock") && err_unreadable.contains("open failed"),
            "{err_unreadable}"
        );
        std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::remove_file(&lock_path).unwrap();
    }

    // 4. Held mux.lock + stale mux.sock: both left untouched with a stderr
    //    notice explaining why; once released, both are removed cleanly.
    let holder = match try_flock_nonblocking(open_lock_file(&lock_path).unwrap()).unwrap() {
        LockAttempt::Acquired(f) => f,
        LockAttempt::Contended(_) => panic!("fresh mux.lock should not be contended"),
    };
    let stale_ln2 = UnixListener::bind(&sock_path).unwrap();
    drop(stale_ln2);

    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(lock_path.exists(), "held mux.lock must stay in place");
    assert!(
        sock_path.exists(),
        "mux.sock must stay in place while mux.lock is held"
    );
    let held_err = b.env.take_err();
    assert_eq!(held_err.lines().count(), 1, "{held_err}");
    assert!(
        held_err.contains("mux.lock") && held_err.contains("held"),
        "expected held-lock notice: {held_err}"
    );

    drop(holder);
    cleanup_retired_mux_files(b.ctx());
    assert!(!lock_path.exists(), "released mux.lock must be removed");
    assert!(!sock_path.exists(), "stale mux.sock must be removed");
    let rel_err = b.env.take_err();
    assert_eq!(rel_err.lines().count(), 1, "{rel_err}");
    assert!(
        rel_err.contains("mux.lock") && rel_err.contains("mux.sock"),
        "{rel_err}"
    );

    // 5. Orphaned mux.sock (no mux.lock): a live listener is left alone with
    //    a notice; once the listener stops, the stale socket is removed.
    let live_ln = UnixListener::bind(&sock_path).unwrap();
    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(sock_path.exists(), "live mux.sock must not be removed");
    let live_err = b.env.take_err();
    assert_eq!(live_err.lines().count(), 1, "{live_err}");
    assert!(
        live_err.contains("mux.sock") && live_err.contains("listening"),
        "{live_err}"
    );

    drop(live_ln);
    cleanup_retired_mux_files(b.ctx());
    assert!(
        !sock_path.exists(),
        "stale orphaned mux.sock must be removed"
    );
    let stale_err = b.env.take_err();
    assert_eq!(stale_err.lines().count(), 1, "{stale_err}");
    assert!(
        stale_err.contains("mux.sock") && !stale_err.contains("mux.lock"),
        "{stale_err}"
    );

    // 6. Symlink mux.lock pointing at another file: neither link nor target is removed.
    let target = bus_dir.join("keep-me.txt");
    std::fs::write(&target, b"keep").unwrap();
    symlink(&target, &lock_path).unwrap();
    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(
        std::fs::symlink_metadata(&lock_path).is_ok(),
        "symlink mux.lock must not be unlinked"
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"keep");
    let sym_lock_err = b.env.take_err();
    assert_eq!(sym_lock_err.lines().count(), 1, "{sym_lock_err}");
    assert!(sym_lock_err.contains("mux.lock"), "{sym_lock_err}");
    std::fs::remove_file(&lock_path).unwrap();

    // 7. Symlink mux.sock pointing at another file: neither link nor target is removed.
    symlink(&target, &sock_path).unwrap();
    b.env.take_err();
    cleanup_retired_mux_files(b.ctx());
    assert!(
        std::fs::symlink_metadata(&sock_path).is_ok(),
        "symlink mux.sock must not be unlinked"
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"keep");
    let sym_sock_err = b.env.take_err();
    assert_eq!(sym_sock_err.lines().count(), 1, "{sym_sock_err}");
    assert!(
        sym_sock_err.contains("mux.sock") && sym_sock_err.contains("not a Unix socket"),
        "{sym_sock_err}"
    );
    std::fs::remove_file(&sock_path).unwrap();
}

// `bus_start` runs `cleanup_retired_mux_files` once before starting the bus.
#[test]
fn bus_start_cleans_up_retired_mux_files_once() {
    use std::os::unix::net::UnixListener;

    use crate::cli::bus::bus_start;

    let mut b = BusEnv::new(TestEnv::new());
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into(), "stream".into()],
        ..Default::default()
    }) else {
        return;
    };
    let bus_dir = std::path::PathBuf::from(b.ctx().cfg().bus_dir());
    let lock_path = bus_dir.join("mux.lock");
    let sock_path = bus_dir.join("mux.sock");
    std::fs::write(&lock_path, b"").unwrap();
    let stale_ln = UnixListener::bind(&sock_path).unwrap();
    drop(stale_ln);

    let start_args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["list".into(), "stream".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
    };
    b.env.take_err();
    bus_start(b.ctx(), &start_args, &|_| false, &|_, _| Ok(())).unwrap();
    assert!(
        !lock_path.exists(),
        "bus_start must remove leftover mux.lock"
    );
    assert!(!sock_path.exists(), "bus_start must remove stale mux.sock");
    let start_err = b.env.take_err();
    assert_eq!(start_err.lines().count(), 1, "{start_err}");
    assert!(
        start_err.contains("mux.lock") && start_err.contains("mux.sock"),
        "{start_err}"
    );

    // Second start with no leftover files emits no mux notice.
    bus_start(b.ctx(), &start_args, &|_| false, &|_, _| Ok(())).unwrap();
    assert!(b.env.take_err().is_empty());
}

// Once `screen` and `input` leave `agent_bus::ALL_OPS`, explicit `--remote-ops`
// values naming them must still be refused by name with a clear pointer to
// `"stream"` (not generic `"unknown op"`), across `check_bus_settings`,
// `start_settings`, `run_settings`, and `bus_restart`, while `zconfig::router_json`
// refuses them as unknown ops.
#[test]
fn explicit_retired_remote_ops_refused_by_name_after_leaving_all_ops() {
    use crate::cli::bus::{BusRunArgs, run_settings};
    use crate::cli::testenv::parse_args;

    assert!(!agent_bus::ALL_OPS.contains(&"screen"));
    assert!(!agent_bus::ALL_OPS.contains(&"input"));

    let mut b = BusEnv::new(TestEnv::new());
    for retired in ["screen", "input"] {
        let s = BusSettings {
            remote_ops: vec!["list".into(), retired.into()],
            ..Default::default()
        };
        let err = err_text(check_bus_settings(&s));
        assert!(
            err.contains(&format!("retired op \"{retired}\" in --remote-ops"))
                && err.contains("replaced by \"stream\""),
            "check_bus_settings for {retired}: {err}"
        );

        let start_args: BusStartArgs =
            parse_args("bus start", &["--remote-ops", &format!("list,{retired}")]);
        let start_err = err_text(start_settings(b.ctx(), &start_args, &|f| f == "remote-ops"));
        assert!(
            start_err.contains(&format!("retired op \"{retired}\" in --remote-ops"))
                && start_err.contains("\"stream\""),
            "start_settings for {retired}: {start_err}"
        );

        let run_args: BusRunArgs =
            parse_args("bus run", &["--remote-ops", &format!("list,{retired}")]);
        let run_err = err_text(run_settings(b.ctx(), &run_args, &|f| f == "remote-ops"));
        assert!(
            run_err.contains(&format!("retired op \"{retired}\" in --remote-ops"))
                && run_err.contains("\"stream\""),
            "run_settings for {retired}: {run_err}"
        );

        let bus_dir = std::path::PathBuf::from(b.ctx().cfg().bus_dir());
        let id = agent_bus::load_identity(&bus_dir, "local").unwrap();
        let router_err = agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
            dir: &bus_dir,
            id: &id,
            peers: &[],
            listen: None,
            remote_ops: Some(&s.remote_ops),
        })
        .unwrap_err()
        .to_string();
        assert!(
            router_err.contains(&format!("unknown op \"{retired}\"")),
            "router_json for {retired}: {router_err}"
        );
    }

    // `bus_restart` with explicit `--remote-ops list,screen` also refuses cleanly
    // before touching the running bus.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["list".into(), "stream".into()],
        ..Default::default()
    }) else {
        return;
    };
    let restart: BusRestartArgs = parse_args("bus restart", &["--remote-ops", "list,screen"]);
    let restart_err = err_text(bus_restart(b.ctx(), &restart, &|f| f == "remote-ops"));
    assert!(
        restart_err.contains("retired op \"screen\" in --remote-ops")
            && restart_err.contains("\"stream\""),
        "bus_restart: {restart_err}"
    );
    assert!(b.restarts().is_empty(), "refused restart must not restart");
}

#[test]
fn bus_rename_and_reissue_clean_empty_session_when_write_bundle_fails() {
    crate::require_termd!();

    // 1. `run_bus_rename`: create a non-empty directory at `<new_name>.pub.json`
    // so `write_bundle` fails after `stop_running_bus` (`pause_bus_session`),
    // and assert the freshly recreated empty `rmux-bus` session is removed.
    {
        let mut b = BusEnv::new(TestEnv::with_termd());
        let _name = SessionName::set("rename-bundle-fail-rmux-bus");
        let Some(()) = b.running_bus(BusInfo {
            host: "local".into(),
            client_url: "unixsock-stream/bus.sock".into(),
            remote_ops: vec!["list".into()],
            ..Default::default()
        }) else {
            return;
        };
        let termd = Arc::clone(b.env.termd_ops());
        let session = bus_session();
        termd.create_session(&session, &Default::default()).unwrap();

        let dir = b.ctx().cfg().bus_dir();
        let blocker = std::path::PathBuf::from(&dir).join("renamed.pub.json");
        std::fs::create_dir_all(blocker.join("keep")).unwrap();

        let args = rename_args("renamed");
        let err = run_bus_rename(b.ctx(), &args)
            .expect_err("write_bundle collision with directory must fail run_bus_rename");
        assert!(
            format!("{err:#}").contains("renamed.pub.json"),
            "unexpected rename error: {err:#}"
        );
        assert!(
            !termd.session_exists(&session).unwrap(),
            "run_bus_rename must remove empty bus session when write_bundle fails"
        );
    }

    // 2. `run_bus_reissue`: create a non-empty directory at `<host>.pub.json`
    // so `write_bundle` fails after `stop_running_bus` (`pause_bus_session`),
    // and assert the freshly recreated empty `rmux-bus` session is removed.
    {
        let mut b = BusEnv::new(TestEnv::with_termd());
        let _name = SessionName::set("reissue-bundle-fail-rmux-bus");
        let Some(()) = b.running_bus(BusInfo {
            host: "local".into(),
            client_url: "unixsock-stream/bus.sock".into(),
            remote_ops: vec!["list".into()],
            ..Default::default()
        }) else {
            return;
        };
        let termd = Arc::clone(b.env.termd_ops());
        let session = bus_session();
        termd.create_session(&session, &Default::default()).unwrap();

        let dir = b.ctx().cfg().bus_dir();
        let blocker = std::path::PathBuf::from(&dir).join("local.pub.json");
        let _ = std::fs::remove_file(&blocker);
        std::fs::create_dir_all(blocker.join("keep")).unwrap();

        let args = BusReissueArgs {
            url: String::new(),
            args: Vec::new(),
        };
        let err = run_bus_reissue(b.ctx(), &args)
            .expect_err("write_bundle collision with directory must fail run_bus_reissue");
        assert!(
            format!("{err:#}").contains("local.pub.json"),
            "unexpected reissue error: {err:#}"
        );
        assert!(
            !termd.session_exists(&session).unwrap(),
            "run_bus_reissue must remove empty bus session when write_bundle fails"
        );
    }
}
