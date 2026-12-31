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
use crate::cli::remote::parse_target;
use crate::cli::ssh::ssh_dest_for;
use crate::cli::testenv::{NoTerm, TestBus, TestEnv, temp_dir};

/// The CLI on host "local" with a bus identity, no bus running, and
/// restarts / trust reloads recorded instead of run (Go: setupBusIdentity).
struct BusEnv {
    env: TestEnv,
    restarts: Rc<RefCell<Vec<BusSettings>>>,
    reloads: Rc<RefCell<usize>>,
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
        let reloads: Rc<RefCell<usize>> = Rc::default();
        let reload_count = Rc::clone(&reloads);
        let bus_dir = cfg.bus_dir();
        set_test_reload_trust(Some(Box::new(move || {
            *reload_count.borrow_mut() += 1;
            let peers = agent_bus::load_peers(&bus_dir).unwrap_or_default();
            let one_way = peers.iter().filter(|p| p.one_way);
            Ok(agent_bus::ReloadTrustResponse {
                one_way: one_way.map(|p| p.host.clone()).collect(),
                trusted: peers.iter().map(|p| p.host.clone()).collect(),
                tls_closed: 0,
                dp_closed: 0,
                connect: Vec::new(),
            })
        })));
        BusEnv {
            env,
            restarts,
            reloads,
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

    fn reloads(&self) -> usize {
        *self.reloads.borrow()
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
        set_test_reload_trust(None);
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

fn trust_args(file: &str, renames: &str, no_reload: bool) -> BusTrustArgs {
    BusTrustArgs {
        one_way: false,
        no_reload,
        renames: renames.into(),
        args: vec![file.into()],
    }
}

fn untrust_args(host: &str, no_reload: bool) -> BusUntrustArgs {
    BusUntrustArgs {
        no_reload,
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
        ..Default::default()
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
        remote_ops: vec!["fleet".into(), "status".into()],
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
        "Reloaded bus trust live (trusted: new-mac; 0 links closed).",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    assert!(
        b.restarts().is_empty(),
        "trust --renames must reload live, not restart: {:?}",
        b.restarts()
    );
    assert_eq!(b.reloads(), 1, "trust --renames should reload once");
    let a = b.env.store().get_agent("helper").unwrap().unwrap();
    assert_eq!(a.spawned_by, "lead@new-mac");
    assert_eq!(ssh_dest_for(b.ctx(), "new-mac"), "me@mac.lan");
    assert_eq!(canonical_host(b.ctx(), "OLD-MAC"), "new-mac");

    // --no-reload works on plain trust too (re-trusting the same host).
    run_bus_trust(b.ctx(), &trust_args(&file, "", true)).unwrap();
    let out = b.out();
    assert!(
        out.contains("Skipped reload (--no-reload); agent bus restart applies the change."),
        "plain trust --no-reload output:\n{out}"
    );
    assert_eq!(b.reloads(), 1, "--no-reload must not reload");
    assert!(b.restarts().is_empty(), "--no-reload must not restart");
}

#[test]
fn bus_trust_live_reload_stopped_and_error_paths() {
    let mut b = BusEnv::new(TestEnv::new());
    let dir = b.ctx().cfg().bus_dir();
    let (hub_dir, hub) = peer_identity("hub");
    let hub_file = write_bundle_file(&hub_dir, &hub.public_bundle("tls://hub.lan:7422"));

    // 1. Bus not running => clean stopped-bus message, no reload or restart.
    run_bus_trust(b.ctx(), &trust_args(&hub_file, "", false)).unwrap();
    let out = b.out();
    for want in [
        r#"Trusted "hub""#,
        "This host will link to it at tls://hub.lan:7422",
        "The bus isn't running; agent bus start applies the change.",
    ] {
        assert!(
            out.contains(want),
            "stopped-bus output lacks {want:?}:\n{out}"
        );
    }
    assert_eq!(b.reloads(), 0);
    assert!(b.restarts().is_empty());

    // 2. Bus running => plain trust reloads live (no restart) and summarizes
    //    trusted peers, closed links, and connect endpoints.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["fleet".into()],
        ..Default::default()
    }) else {
        return;
    };
    let (peer_dir, peer) = peer_identity("laptop");
    let peer_file = write_bundle_file(&peer_dir, &peer.public_bundle(""));
    let called = Rc::new(RefCell::new(0usize));
    let c = Rc::clone(&called);
    set_test_reload_trust(Some(Box::new(move || {
        *c.borrow_mut() += 1;
        Ok(agent_bus::ReloadTrustResponse {
            one_way: Vec::new(),
            trusted: vec!["hub".into(), "laptop".into()],
            tls_closed: 1,
            dp_closed: 2,
            connect: vec!["tls/hub.lan:7422".into()],
        })
    })));
    run_bus_trust(b.ctx(), &trust_args(&peer_file, "", false)).unwrap();
    let out = b.out();
    assert!(
        out.contains(
            "Reloaded bus trust live (trusted: hub, laptop; 1 TLS link and 2 DP links closed; connect: tls/hub.lan:7422)."
        ),
        "live reload summary:\n{out}"
    );
    assert_eq!(*called.borrow(), 1);
    assert!(
        b.restarts().is_empty(),
        "plain trust must not restart the bus"
    );

    // 3. A refused reload names the saved change and the refusal, and doesn't
    //    suggest `agent bus restart` (a start would refuse the same peers), with
    //    no silent restart fallback.
    let (peer2_dir, peer2) = peer_identity("phone");
    let peer2_file = write_bundle_file(&peer2_dir, &peer2.public_bundle(""));
    set_test_reload_trust(Some(Box::new(|| {
        Err(agent_bus::ReloadTrustError::Refused(
            "duplicate peer CN".into(),
        ))
    })));
    let err = err_text(run_bus_trust(b.ctx(), &trust_args(&peer2_file, "", false)));
    assert_eq!(
        err,
        "the change is saved, but the running bus refused to reload it: bus: reload_trust: duplicate peer CN",
    );
    assert!(
        b.restarts().is_empty(),
        "reload failure must not silently fall back to restarting the bus"
    );
    assert!(
        agent_bus::load_peers(&dir)
            .unwrap()
            .iter()
            .any(|p| p.host == "phone"),
        "saved peer bundle should remain on disk when reload fails"
    );

    // 4. A timed-out reload may have been applied: say so, point at
    //    `agent bus status`, and don't suggest a restart.
    set_test_reload_trust(Some(Box::new(|| Err(agent_bus::ReloadTrustError::Timeout))));
    let err = err_text(run_bus_untrust(b.ctx(), &untrust_args("phone", false)));
    assert_eq!(
        err,
        "the change is saved: bus: reload_trust timed out (agent-busd may still have applied it: agent bus status shows the trusted peers)",
    );
    assert!(b.restarts().is_empty());

    // 5. Only an older agent-busd (`Unanswered`) gets the `agent bus restart`
    //    hint, once.
    let (peer3_dir, peer3) = peer_identity("tablet");
    let peer3_file = write_bundle_file(&peer3_dir, &peer3.public_bundle(""));
    set_test_reload_trust(Some(Box::new(|| {
        Err(agent_bus::ReloadTrustError::Unanswered)
    })));
    let err = err_text(run_bus_trust(b.ctx(), &trust_args(&peer3_file, "", false)));
    assert!(
        err.contains("the change is saved")
            && err.contains("older build")
            && err.matches("agent bus restart").count() == 1,
        "older-build error: {err}"
    );
    assert!(b.restarts().is_empty());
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

    // With the bus running as a leaf: reloaded live, unless --no-reload.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: vec!["fleet".into()],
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
        "Skipped reload (--no-reload); agent bus restart applies the change.",
        "on hub, agent bus untrust local",
    ] {
        assert!(out.contains(want), "output lacks {want:?}:\n{out}");
    }
    assert_eq!(b.reloads(), 0, "--no-reload reloaded");
    assert!(b.restarts().is_empty(), "--no-reload restarted");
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
    let out = b.out();
    assert!(
        out.contains("Reloaded bus trust live (trusted: none; 0 links closed)."),
        "untrust live reload output:\n{out}"
    );
    assert_eq!(b.reloads(), 1, "untrust should reload once");
    assert!(
        b.restarts().is_empty(),
        "untrust must reload live, not restart: {:?}",
        b.restarts()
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
        remote_ops: vec!["fleet".into(), "send".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_restart(b.ctx(), &restart_args()).unwrap();
    let want = "--listen 0.0.0.0:7422 --remote-ops fleet,send";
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
        remote_ops: vec!["fleet".into(), "send".into()],
        ..Default::default()
    }) else {
        return;
    };
    run_bus_restart(b.ctx(), &restart_args()).unwrap();
    let saved = load_bus_settings(b.ctx()).unwrap().expect("saved settings");
    assert_eq!(
        saved.to_string(),
        "--listen 0.0.0.0:7422 --remote-ops fleet,send"
    );

    let ops_given = |f: &str| f == "remote-ops";
    let mut args = restart_args();
    args.remote_ops = vec!["fleet".into(), "send".into(), "resume".into()];
    bus_restart(b.ctx(), &args, &ops_given).unwrap();
    let want = "--listen 0.0.0.0:7422 --remote-ops fleet,send,resume";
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
    args.remote_ops = vec!["fleet".into(), "sned".into()];
    let e = err_text(bus_restart(b.ctx(), &args, &ops_given));
    assert!(
        e.contains(r#"unknown op "sned" in --remote-ops: the ops are status, capture"#),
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
        remote_ops: ["status", "capture", "send", "respond", "logs"]
            .map(String::from)
            .to_vec(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };
    let none = |_: &str| false;
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        (
            "--remote-ops status,capture,send,respond,logs".to_string(),
            ""
        ),
        "no saved settings: want the defaults"
    );

    save_bus_settings(
        ctx,
        &BusSettings {
            listen: "0.0.0.0:7422".into(),
            remote_ops: vec!["fleet".into(), "resume".into()],
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        s.to_string(),
        "--listen 0.0.0.0:7422 --remote-ops fleet,resume"
    );
    assert_eq!(from, "; saved settings");

    args.listen = "0.0.0.0:7499".into();
    let (s, from) = start_settings(ctx, &args, &|f| f == "listen").unwrap();
    assert_eq!(
        s.to_string(),
        "--listen 0.0.0.0:7499 --remote-ops fleet,resume"
    );
    assert!(from.contains("with the flags given"), "{from}");

    std::fs::write(bus_settings_path(ctx), "{not json").unwrap();
    let e = err_text(start_settings(ctx, &args, &none));
    assert!(e.contains("fix or delete it"), "broken settings file: {e}");

    // The file as start writes it.
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: String::new(),
            remote_ops: vec!["fleet".into()],
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(bus_settings_path(ctx)).unwrap(),
        "{\n  \"remote_ops\": [\n    \"fleet\"\n  ]\n}\n"
    );
}

// --remote-ops defaults to symbolic `"default"` (which resolves to
// agent_bus::DEFAULT_REMOTE_OPS at runtime so upgrades inherit new default
// ops automatically). An explicit list saved earlier stays as saved: a person
// chose it, and only a flag changes it.
#[test]
fn bus_start_keeps_saved_ops_without_the_new_defaults() {
    use crate::cli::testenv::parse_args;
    let defaults: Vec<String> = agent_bus::DEFAULT_REMOTE_OPS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let all: Vec<String> = agent_bus::ALL_OPS.iter().map(|s| s.to_string()).collect();
    assert_eq!(defaults, all, "the default is every op");
    let sym_default = vec![agent_bus::REMOTE_OPS_DEFAULT.to_string()];
    let args: BusStartArgs = parse_args("bus start", &[]);
    assert_eq!(args.remote_ops, sym_default, "bus start's default");
    let run: crate::cli::bus::BusRunArgs = parse_args("bus run", &[]);
    assert_eq!(run.remote_ops, sym_default, "bus run's default");

    let b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        ("--remote-ops default".to_string(), ""),
        "nothing saved: symbolic rolling default"
    );

    let old = ["status", "capture", "send", "respond", "logs"];
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: String::new(),
            remote_ops: old.map(String::from).to_vec(),
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    let (s, from) = start_settings(ctx, &args, &none).unwrap();
    assert_eq!(
        (s.to_string(), from.as_str()),
        (
            "--remote-ops status,capture,send,respond,logs".to_string(),
            "; saved settings"
        ),
        "a saved list is used as saved"
    );
    let (s, _) = start_settings(ctx, &args, &|f| f == "remote-ops").unwrap();
    assert_eq!(
        s.to_string(),
        "--remote-ops default",
        "--remote-ops given: {s}"
    );
}

#[test]
fn symbolic_default_and_all_persist_resolve_and_reject_mixing() {
    use crate::cli::bus::{BusRunArgs, bus_run_command, run_settings};
    use crate::cli::testenv::parse_args;

    let mut b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;
    let ops_given = |f: &str| f == "remote-ops";

    // 1. Symbolic `all` persists cleanly through start_settings, bus/settings.json,
    //    `bus run --saved`, `bus_run_command`, `router_json`, and task/practice checks.
    let start_all: BusStartArgs = parse_args("bus start", &["--remote-ops", "all"]);
    let (s, _) = start_settings(ctx, &start_all, &ops_given).unwrap();
    assert_eq!(s.remote_ops, ["all"]);
    assert_eq!(s.to_string(), "--remote-ops all");
    assert!(
        task_store_missing_op_warning(&BusSettings {
            listen: "0.0.0.0:7422".into(),
            remote_ops: vec!["all".into()],
            ..Default::default()
        })
        .is_none()
    );
    save_bus_settings(ctx, &s).unwrap();

    let saved_run: BusRunArgs = parse_args("bus run", &["--saved"]);
    let eff = run_settings(ctx, &saved_run, &none).unwrap();
    assert_eq!(eff.remote_ops, ["all"]);
    assert_eq!(
        agent_bus::resolve_remote_ops(&eff.remote_ops),
        agent_bus::ALL_OPS
    );

    let mut cmd_cfg = ctx.cfg().clone();
    cmd_cfg.agent_binary = "/usr/local/bin/agent".into();
    let cmd_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cmd_ctx.set_cfg(cmd_cfg);
    let cmd = bus_run_command(&cmd_ctx, "local", &s).unwrap();
    assert!(cmd.contains("bus run --remote-ops 'all'"), "cmd={cmd}");

    // 2. Mixing symbolic tokens with explicit op names is refused loudly (runs even without busd).
    let mixed: BusStartArgs = parse_args("bus start", &["--remote-ops", "default,fleet"]);
    let err = err_text(start_settings(b.ctx(), &mixed, &ops_given));
    assert!(
        err.contains("cannot be combined with explicit op names"),
        "expected mixed-symbolic error: {err}"
    );
    let mixed_all: BusRunArgs = parse_args("bus run", &["--remote-ops", "all,status"]);
    let err_all = err_text(run_settings(b.ctx(), &mixed_all, &ops_given));
    assert!(
        err_all.contains("cannot be combined with explicit op names"),
        "expected mixed-symbolic error: {err_all}"
    );

    // 3. `zconfig::router_json` accepts symbolic `["default"]` and `["all"]` and refuses mixed.
    let bus_dir = b.ctx().cfg().bus_dir();
    let id = agent_bus::load_identity(&bus_dir, "local").unwrap();
    for mode in ["default", "all"] {
        let sym = [mode.to_string()];
        agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
            dir: std::path::Path::new(&bus_dir),
            id: &id,
            peers: &[],
            listen: None,
            remote_ops: Some(&sym),
        })
        .expect("router_json must expand symbolic remote_ops");
    }
    let bad = ["default".to_string(), "fleet".to_string()];
    assert!(
        agent_bus::zconfig::router_json(&agent_bus::zconfig::RouterSpec {
            dir: std::path::Path::new(&bus_dir),
            id: &id,
            peers: &[],
            listen: None,
            remote_ops: Some(&bad),
        })
        .is_err()
    );

    // 4. Live bus reporting `remote_ops_mode: "default"` preserves symbolic `"default"`
    //    across `running_bus_settings` and plain `bus restart` (no --remote-ops flag).
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|o| (*o).to_string())
            .collect(),
        remote_ops_mode: "default".into(),
        ..Default::default()
    }) else {
        return;
    };
    let live = running_bus_settings(b.ctx()).unwrap().unwrap();
    assert_eq!(live.remote_ops, ["default"]);

    let restarted = std::rc::Rc::new(std::cell::RefCell::new(Vec::<BusSettings>::new()));
    let r = std::rc::Rc::clone(&restarted);
    set_test_restart_bus(Some(Box::new(move |cfg| {
        r.borrow_mut().push(cfg.clone());
        Ok(())
    })));
    let plain_restart: BusRestartArgs = parse_args("bus restart", &[]);
    bus_restart(b.ctx(), &plain_restart, &none).unwrap();
    assert_eq!(restarted.borrow()[0].remote_ops, ["default"]);
    assert_eq!(
        load_bus_settings(b.ctx()).unwrap().unwrap().remote_ops,
        ["default"]
    );

    // 5. Explicit narrowing still overrides symbolic mode, and `--remote-ops default`
    //    restores symbolic mode from a narrowed bus.
    let narrow: BusRestartArgs = parse_args("bus restart", &["--remote-ops", "fleet,status"]);
    bus_restart(b.ctx(), &narrow, &ops_given).unwrap();
    assert_eq!(restarted.borrow()[1].remote_ops, ["fleet", "status"]);
    assert_eq!(
        load_bus_settings(b.ctx()).unwrap().unwrap().remote_ops,
        ["fleet", "status"]
    );

    let back_to_default: BusRestartArgs = parse_args("bus restart", &["--remote-ops", "default"]);
    bus_restart(b.ctx(), &back_to_default, &ops_given).unwrap();
    assert_eq!(restarted.borrow()[2].remote_ops, ["default"]);
    set_test_restart_bus(None);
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
        remote_ops: vec!["fleet".into()],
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
        remote_ops: vec!["fleet".into(), "resume".into()],
        task_store: None,
        non_agent_namespaces: None,
        ..Default::default()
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
    let want = "bus run --remote-ops fleet,resume";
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
        remote_ops: vec!["fleet".into(), "tasks".into()],
        task_store: "on".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };
    let (s, _) = start_settings(ctx, &args, &|f| f == "task-store").unwrap();
    assert_eq!(s.task_store, Some(true));
    assert!(s.effective_task_store());
    assert_eq!(s.to_string(), "--remote-ops fleet,tasks --task-store on");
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
        remote_ops: vec!["fleet".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: true,
        args: Vec::new(),
        ..Default::default()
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
        remote_ops: vec!["fleet".into(), "tasks".into()],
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
        remote_ops: vec!["fleet".into(), "send".into()],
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
            remote_ops: vec!["fleet".into(), "send".into()],
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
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
        ..Default::default()
    };
    b.env.take_err();
    bus_start(b.ctx(), &default_start, &|_| false, &noop_start).unwrap();
    let start_err = b.env.take_err();
    let start_lines: Vec<&str> = start_err.lines().collect();
    assert_eq!(start_lines.len(), 1, "expected 1 stderr line:\n{start_err}");
    assert!(
        start_lines[0].contains("off (tasks not in --remote-ops)")
            && start_lines[0].contains("agent bus restart --remote-ops fleet,send,tasks"),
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
        remote_ops: vec!["fleet".into(), "send".into()],
        task_store: "on".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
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
        leaf_on_err.contains("agent bus restart --remote-ops fleet,send,tasks"),
        "unexpected leaf --task-store on warning:\n{leaf_on_err}"
    );

    // Leaf without the role does not warn even when `tasks` is not in `--remote-ops`.
    let leaf_off_args = BusStartArgs {
        listen: String::new(),
        remote_ops: vec!["fleet".into(), "send".into()],
        task_store: "off".into(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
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
            && restart_lines[0].contains("agent bus restart --remote-ops fleet,send,tasks"),
        "unexpected bus restart warning: {}",
        restart_lines[0]
    );

    // Restarting with `tasks` included (or `--task-store off`) produces no warning.
    let mut fixed = restart_args();
    fixed.remote_ops = vec!["fleet".into(), "send".into(), "tasks".into()];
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
        remote_ops: vec!["fleet".into(), "stream".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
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
        remote_ops: vec!["fleet".into()],
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        saved: true,
        args: Vec::new(),
        ..Default::default()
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
        remote_ops: vec!["fleet".into(), "stream".into()],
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
    std::fs::write(&settings_path, r#"{"remote_ops": []}"#).unwrap();

    let s = load_bus_settings(b.ctx()).unwrap().expect("saved settings");
    assert!(s.remote_ops.is_empty(), "expected empty remote_ops: {s:?}");
    assert_eq!(s.to_string(), "--remote-ops \"\"");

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
        remote_ops: vec!["fleet".into()],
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
            remote_ops: vec!["fleet".into()],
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
            remote_ops: vec!["fleet".into()],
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

#[test]
fn bus_restart_help_every_op_line_matches_all_ops() {
    let long = BUS_RESTART.long_text();
    let line = long
        .lines()
        .find(|l| l.contains("every op:"))
        .expect("bus restart help must contain an `every op:` line");
    assert!(
        line.contains("--remote-ops default (or all;"),
        "every op line must document symbolic default/all: {line}"
    );
    let listed = line
        .split("currently:")
        .nth(1)
        .expect("every op line must include current op list")
        .trim()
        .trim_end_matches(')');
    assert_eq!(listed, agent_bus::ALL_OPS.join(","));
}

#[test]
fn invalid_ops_name_source_and_cleaned_fix_and_config_check_catches_them() {
    use crate::cli::bus::{BusRunArgs, left_out_ops, run_settings};
    let mut b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;

    // 1. Saved bus/settings.json holding removed ops names the file + cleaned fix.
    save_bus_settings(
        ctx,
        &BusSettings {
            listen: "0.0.0.0:7422".into(),
            remote_ops: vec![
                "list".into(),
                "status".into(),
                "friction".into(),
                "fleet".into(),
                "template".into(),
            ],
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
    )
    .unwrap();
    let start_args = BusStartArgs {
        listen: String::new(),
        remote_ops: agent_bus::DEFAULT_REMOTE_OPS
            .iter()
            .map(|s| s.to_string())
            .collect(),
        task_store: String::new(),
        non_agent_namespaces: String::new(),
        args: Vec::new(),
        ..Default::default()
    };
    let err = err_text(start_settings(ctx, &start_args, &none));
    assert!(
        err.contains("bus/settings.json")
            && err.contains(r#""list", "friction", "template""#)
            && err.contains("agent bus start --remote-ops status,fleet"),
        "start_settings err = {err}"
    );
    let run_err = err_text(run_settings(
        ctx,
        &BusRunArgs {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            non_agent_namespaces: String::new(),
            saved: true,
            args: Vec::new(),
            ..Default::default()
        },
        &none,
    ));
    assert!(
        run_err.contains("bus/settings.json")
            && run_err.contains("agent bus start --remote-ops status,fleet"),
        "run_settings err = {run_err}"
    );

    // 1b. If every saved op is retired, do NOT widen the suggestion to all ops.
    let all_retired = BusSettings {
        listen: String::new(),
        remote_ops: vec!["list".into(), "friction".into()],
        task_store: None,
        non_agent_namespaces: None,
        ..Default::default()
    };
    let all_retired_err = err_text(check_bus_settings_from(
        &all_retired,
        BusOpsSource::SavedFile("/tmp/settings.json"),
    ));
    assert!(
        all_retired_err.contains("lists only unknown op(s)")
            && !all_retired_err.contains("spawn")
            && !all_retired_err.contains("cleanup"),
        "all_retired_err must not widen to all ops: {all_retired_err}"
    );

    // 2. `agent config check` fails when bus/settings.json lists unknown ops.
    let cfg_path = agent_base::config::data_dir_config_path(&ctx.data_dir());
    std::fs::write(&cfg_path, "{}\n").unwrap();
    let (_, cfg_res) = b.env.run(&["config", "check"]);
    let cfg_err = format!(
        "{:#}",
        cfg_res.expect_err("config check must fail on bad bus settings")
    );
    assert!(
        cfg_err.contains("bus/settings.json") && cfg_err.contains("status,fleet"),
        "config check err = {cfg_err}"
    );

    // 3. Running bus reporting removed ops fails naming the running bus + cleaned fix,
    //    and rename/reissue/trust-apply fail BEFORE stopping the bus.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["list".into(), "status".into(), "template".into()],
        ..Default::default()
    }) else {
        return;
    };
    let restart_err = err_text(run_bus_restart(b.ctx(), &restart_args()));
    assert!(
        restart_err.contains("the running bus serves unknown op(s)")
            && restart_err.contains(r#""list", "template""#)
            && restart_err.contains("agent bus restart --remote-ops status"),
        "bus_restart err = {restart_err}"
    );
    let rename_err = err_text(run_bus_rename(
        b.ctx(),
        &BusRenameArgs {
            url: String::new(),
            args: vec!["renamed-local".into()],
        },
    ));
    assert!(
        rename_err.contains("the running bus serves unknown op(s)"),
        "bus_rename must validate ops before stopping bus: {rename_err}"
    );
    let reissue_err = err_text(run_bus_reissue(
        b.ctx(),
        &BusReissueArgs {
            url: String::new(),
            args: Vec::new(),
        },
    ));
    assert!(
        reissue_err.contains("the running bus serves unknown op(s)"),
        "bus_reissue must validate ops before stopping bus: {reissue_err}"
    );
    // Live peer-trust reload never restarts the bus, so it succeeds without
    // touching remote_ops.
    apply_trust_change(b.ctx(), false).expect("live trust reload should not depend on remote_ops");
    assert_eq!(b.reloads(), 1);
    assert!(b.restarts().is_empty());

    // 4. left_out_ops filters unknown ops out and recommends rolling `--remote-ops default`.
    let msg = left_out_ops(&["list".into(), "status".into(), "template".into()])
        .expect("missing ops line");
    assert!(
        !msg.contains("list") && !msg.contains("template") && msg.contains("--remote-ops default"),
        "left_out_ops = {msg}"
    );
}

#[test]
fn dp_settings_persist_across_start_run_restart_and_validate() {
    use crate::cli::bus::{BusRunArgs, bus_run_command, run_settings};
    let mut b = BusEnv::new(TestEnv::new());
    let ctx = b.ctx();
    let none = |_: &str| false;

    // 1. start_settings saves DP flags and reloads them on subsequent starts & `bus run --saved`.
    let args = BusStartArgs {
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["fleet".into(), "stream".into(), "dp_nudge".into()],
        dp_listen: "0.0.0.0:7423".into(),
        dp_port: 8423,
        dp_edge: true,
        dp_gso: "off".into(),
        dp_disabled: false,
        ..Default::default()
    };
    let (s, _) = start_settings(ctx, &args, &|f| {
        matches!(
            f,
            "listen" | "remote-ops" | "dp-listen" | "dp-port" | "dp-edge" | "dp-gso"
        )
    })
    .unwrap();
    assert_eq!(s.dp_listen, "0.0.0.0:7423");
    assert_eq!(s.dp_port, Some(8423));
    assert!(s.dp_edge);
    assert_eq!(s.dp_gso, "off");
    assert!(!s.dp_disabled);
    assert!(
        s.to_string()
            .contains("--dp-listen 0.0.0.0:7423 --dp-port 8423 --dp-edge --dp-gso off"),
        "{s}"
    );
    save_bus_settings(ctx, &s).unwrap();

    let (reloaded, from) = start_settings(ctx, &BusStartArgs::default(), &none).unwrap();
    assert_eq!(reloaded.dp_listen, "0.0.0.0:7423");
    assert_eq!(reloaded.dp_port, Some(8423));
    assert!(reloaded.dp_edge);
    assert_eq!(reloaded.dp_gso, "off");
    assert_eq!(from, "; saved settings");

    let mut cfg = ctx.cfg().clone();
    cfg.agent_binary = "/usr/local/bin/agent".into();
    let cmd_ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
    cmd_ctx.set_cfg(cfg);
    let cmd = bus_run_command(&cmd_ctx, "local", &reloaded).unwrap();
    assert!(
        cmd.contains("--dp-listen '0.0.0.0:7423'")
            && cmd.contains("--dp-port 8423")
            && cmd.contains("--dp-edge")
            && cmd.contains("--dp-gso 'off'"),
        "cmd = {cmd}"
    );

    let run_saved = run_settings(
        ctx,
        &BusRunArgs {
            saved: true,
            ..Default::default()
        },
        &none,
    )
    .unwrap();
    assert_eq!(run_saved.dp_listen, "0.0.0.0:7423");
    assert_eq!(run_saved.dp_port, 8423);
    assert!(run_saved.dp_edge);
    assert_eq!(run_saved.dp_gso, "off");

    // 2. Invalid DP flag values are refused cleanly.
    assert!(
        start_settings(
            ctx,
            &BusStartArgs {
                dp_gso: "bogus".into(),
                ..Default::default()
            },
            &|f| f == "dp-gso",
        )
        .is_err()
    );
    assert!(
        start_settings(
            ctx,
            &BusStartArgs {
                dp_listen: "not-an-addr".into(),
                ..Default::default()
            },
            &|f| f == "dp-listen",
        )
        .is_err()
    );
    assert!(
        start_settings(
            ctx,
            &BusStartArgs {
                dp_port: 0,
                ..Default::default()
            },
            &|f| f == "dp-port",
        )
        .is_err()
    );

    // 3. `bus restart --dp-disabled` updates running settings and persists `"dp_disabled": true`.
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        leaf_addr: "0.0.0.0:7422".into(),
        remote_ops: vec!["fleet".into(), "stream".into()],
        dp_listen: "0.0.0.0:7423".into(),
        ..Default::default()
    }) else {
        return;
    };
    let mut rargs = restart_args();
    rargs.dp_disabled = true;
    bus_restart(b.ctx(), &rargs, &|f| f == "dp-disabled").unwrap();
    let restarted = b.restarts();
    assert_eq!(restarted.len(), 1);
    assert!(restarted[0].dp_disabled);
    let saved = load_bus_settings(b.ctx()).unwrap().unwrap();
    assert!(saved.dp_disabled);
}

fn one_way_args(host: &str, state: &str) -> BusOneWayArgs {
    BusOneWayArgs {
        no_reload: false,
        args: vec![host.into(), state.into()],
    }
}

fn is_one_way(b: &BusEnv, host: &str) -> bool {
    agent_bus::load_peers(b.ctx().cfg().bus_dir())
        .unwrap()
        .iter()
        .any(|p| p.host == host && p.one_way)
}

#[test]
fn bus_one_way_is_the_hubs_to_set() {
    let mut b = BusEnv::new(TestEnv::new());
    let (dir, web) = peer_identity("web");
    let file = write_bundle_file(&dir, &web.public_bundle(""));
    let trust = |one_way: bool| BusTrustArgs {
        one_way,
        ..trust_args(&file, "", false)
    };

    // A leaf can't: its hub would go on serving web everything.
    run_bus_trust(b.ctx(), &trust(false)).unwrap();
    for e in [
        err_text(run_bus_one_way(b.ctx(), &one_way_args("web", "on"))),
        err_text(run_bus_trust(b.ctx(), &trust(true))),
    ] {
        assert!(e.contains("local isn't the hub"), "{e}");
    }
    assert!(!is_one_way(&b, "web"));

    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        client_url: "unixsock-stream/bus.sock".into(),
        listen: "0.0.0.0:7422".into(),
        remote_ops: vec!["fleet".into()],
        ..Default::default()
    }) else {
        return;
    };
    b.out();
    run_bus_one_way(b.ctx(), &one_way_args("WEB", "on")).unwrap();
    let out = b.out();
    assert!(
        out.contains("web is one-way: the other hosts reach it"),
        "{out}"
    );
    assert!(is_one_way(&b, "web"));

    // Trusted again, it stays one-way, whatever its bundle says of itself.
    let mut claims = web.public_bundle("");
    claims.one_way = false;
    write_bundle_file(&dir, &claims);
    run_bus_trust(b.ctx(), &trust(false)).unwrap();
    assert!(b.out().contains("web is one-way"));
    assert!(is_one_way(&b, "web"));

    // Saved but not applied, it doesn't claim to be in force.
    let later = BusOneWayArgs {
        no_reload: true,
        ..one_way_args("web", "on")
    };
    run_bus_one_way(b.ctx(), &later).unwrap();
    let out = b.out();
    assert!(
        out.contains("A bus running now still gives it full access."),
        "{out}"
    );
    assert!(!out.contains("web is one-way:"), "{out}");

    run_bus_one_way(b.ctx(), &one_way_args("web", "off")).unwrap();
    assert!(b.out().contains("web is an ordinary peer again"));
    assert!(!is_one_way(&b, "web"));

    // A bundle can't ask to be one-way either: that is this host's to say.
    claims.one_way = true;
    write_bundle_file(&dir, &claims);
    run_bus_trust(b.ctx(), &trust(false)).unwrap();
    assert!(!is_one_way(&b, "web"));

    run_bus_trust(b.ctx(), &trust(true)).unwrap();
    assert!(is_one_way(&b, "web"));
    b.out();
    run_bus_untrust(b.ctx(), &untrust_args("web", false)).unwrap();
    let out = b.out();
    assert!(
        out.contains("Trusting it again gives it full access, unless you add --one-way."),
        "{out}"
    );

    for (host, state, want) in [
        ("nobody", "on", "no trusted peer"),
        ("local", "on", "is this host"),
        ("web", "maybe", "use \"on\" or \"off\""),
    ] {
        let e = err_text(run_bus_one_way(b.ctx(), &one_way_args(host, state)));
        assert!(e.contains(want), "{host} {state}: {e}");
    }
}

/// An agent-busd from before one-way links reloads without a word about it: web would keep
/// full access while its owner believes otherwise.
#[test]
fn bus_one_way_fails_when_the_running_bus_does_not_hold_it() {
    let mut b = BusEnv::new(TestEnv::new());
    let (dir, web) = peer_identity("web");
    let file = write_bundle_file(&dir, &web.public_bundle(""));
    run_bus_trust(b.ctx(), &trust_args(&file, "", false)).unwrap();
    let Some(()) = b.running_bus(BusInfo {
        host: "local".into(),
        listen: "0.0.0.0:7422".into(),
        ..Default::default()
    }) else {
        return;
    };
    set_test_reload_trust(Some(Box::new(|| {
        Ok(agent_bus::ReloadTrustResponse {
            trusted: vec!["web".into()],
            ..Default::default()
        })
    })));
    let e = err_text(run_bus_one_way(b.ctx(), &one_way_args("web", "on")));
    assert!(e.contains("web still has full access"), "{e}");
}
