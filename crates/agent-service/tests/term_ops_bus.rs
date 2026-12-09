//! End-to-end tests of generic `<host>/<ns>/<terminal>` `screen` and `input`
//! bus ops over real linked `agent-busd` routers (`hub` <-> `leaf-a`, `leaf-b`),
//! real `AgentService` + `RpcHandler::watch_bus`, and a real scratch `g3d-termd`
//! with an agents namespace and a plain non-agent namespace.
//!
//! All liveness and socket-teardown assertions are event-driven (zero sleeps,
//! zero polling timers): blocked `screen_next` wakes on the relay's wake pipe
//! and `g3d-termd`'s `status_follow` reports subscriber and connection teardown.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_base::await_;
use agent_base::config::Config;
use agent_bus::{
    ALL_OPS, AgentRef, Conn, Context, DaemonConfig, InputItem, InputMouse, MAX_INPUT_SESSIONS,
    MAX_SCREEN_STREAMS, RpcClient, connect_local, init_identity, installed_busd, is_no_responders,
    serve_rpc, start_daemon, subject_alive, subject_view, trust_peer,
};
use agent_service::{AgentService, RpcExtras, RpcHandler, new_rpc_handler_with};
use agent_store::Store;
use agent_termd::Ops;
use agent_termd::testing;
use g3d_wire::frame::{self, Frame, FrameDecoder, ty};

const MAX_SOCKET_PATH: usize = 103;

fn bus_tempdir(prefix: &str) -> tempfile::TempDir {
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("creating tempdir");
    let sock = dir.path().join("bus/bus.sock");
    let len = sock.as_os_str().len();
    assert!(
        len <= MAX_SOCKET_PATH,
        "socket path {} is {len} bytes, over the {MAX_SOCKET_PATH}-byte sun_path limit",
        sock.display()
    );
    dir
}

fn decode_frames(bytes: &[u8]) -> Vec<Frame> {
    let mut dec = FrameDecoder::default();
    dec.feed(bytes);
    let mut out = Vec::new();
    while let Some(f) = dec.next_frame().unwrap() {
        out.push(f);
    }
    assert_eq!(dec.pending(), 0, "partial frame at end");
    out
}

fn output_text(fs: &[Frame]) -> String {
    fs.iter()
        .filter(|f| f.ty == ty::OUTPUT)
        .map(|f| String::from_utf8_lossy(frame::parse_output(&f.payload).unwrap().1))
        .collect()
}

fn dial_termd(ns: &str) -> g3d::Client {
    g3d::Client::connect(&agent_termd::socket_path(ns), "term-ops-test").unwrap()
}

fn status_follow(ns: &str) -> g3d::Client {
    let mut conn = dial_termd(ns);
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

fn wait_alive_event(sub: &mut agent_bus::Subscription, want_subject: &str, want_delete: bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        assert!(
            !rem.is_zero(),
            "never saw alive event (delete={want_delete}) for {want_subject}"
        );
        let msg = sub.next_msg(rem).unwrap();
        if msg.subject == want_subject && msg.is_delete() == want_delete {
            return;
        }
    }
}

fn pull_until(
    client: &RpcClient,
    ctx: &Context,
    host: &str,
    stream: &str,
    done: impl Fn(&[Frame]) -> bool,
) -> Vec<Frame> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got = Vec::new();
    while !done(&got) {
        assert!(
            Instant::now() < deadline,
            "never arrived ({} frames)",
            got.len()
        );
        let p = client.screen_next(ctx, host, stream, 0).unwrap();
        got.extend(decode_frames(&p.frames));
    }
    got
}

/// Spawns two concurrent `screen_next` loops on `stream` that drain any stray
/// shell redraw frames and report their first `Err` on the returned channel.
/// The first error received is `"already has a pull waiting"`, proving both
/// that the overlapping-next path ran and that the other thread is actively
/// pulling on `stream` when the caller drops a liveliness token.
fn start_blocked_with_overlap(
    client: &RpcClient,
    host: &str,
    stream: &str,
) -> std::sync::mpsc::Receiver<anyhow::Error> {
    let (tx, rx) = std::sync::mpsc::channel();
    for _ in 0..2 {
        let c = client.clone();
        let h = host.to_string();
        let s = stream.to_string();
        let tx = tx.clone();
        std::thread::spawn(move || {
            loop {
                match c.screen_next(&Context::background(), &h, &s, 0) {
                    Ok(_) => continue,
                    Err(e) => {
                        let _ = tx.send(e);
                        return;
                    }
                }
            }
        });
    }
    rx
}

struct LinkedCluster {
    _hub_dir: tempfile::TempDir,
    _leaf_a_dir: tempfile::TempDir,
    _leaf_b_dir: tempfile::TempDir,
    _hub_daemon: agent_bus::Daemon,
    _leaf_a_daemon: agent_bus::Daemon,
    _leaf_b_daemon: agent_bus::Daemon,
    hub_conn: Conn,
    leaf_a_conn: Conn,
    leaf_b_conn: Conn,
    hub_data: tempfile::TempDir,
}

impl LinkedCluster {
    fn start() -> Option<Self> {
        let Some(busd) = installed_busd() else {
            eprintln!("skipping: no agent-busd binary (run `cargo build -p agent-busd`)");
            return None;
        };

        let hub_dir = bus_tempdir("top-h-");
        let leaf_a_dir = bus_tempdir("top-a-");
        let leaf_b_dir = bus_tempdir("top-b-");
        let hub_bus = hub_dir.path().join("bus");
        let leaf_a_bus = leaf_a_dir.path().join("bus");
        let leaf_b_bus = leaf_b_dir.path().join("bus");
        for d in [&hub_bus, &leaf_a_bus, &leaf_b_bus] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        let hub_id = init_identity(&hub_bus, "hub").unwrap();
        let leaf_a_id = init_identity(&leaf_a_bus, "leaf-a").unwrap();
        let leaf_b_id = init_identity(&leaf_b_bus, "leaf-b").unwrap();
        trust_peer(&hub_bus, leaf_a_id.public_bundle("")).unwrap();
        trust_peer(&hub_bus, leaf_b_id.public_bundle("")).unwrap();

        let hub_daemon = start_daemon(DaemonConfig {
            dir: hub_bus.clone(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:-1".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let hub_url = format!("tls://{}", hub_daemon.leaf_addr());
        trust_peer(&leaf_a_bus, hub_id.public_bundle(&hub_url)).unwrap();
        trust_peer(&leaf_b_bus, hub_id.public_bundle(&hub_url)).unwrap();

        let leaf_a_daemon = start_daemon(DaemonConfig {
            dir: leaf_a_bus.clone(),
            host: "leaf-a".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let leaf_b_daemon = start_daemon(DaemonConfig {
            dir: leaf_b_bus.clone(),
            host: "leaf-b".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        await_::until("both leaves linked to hub", || {
            let n = hub_daemon.linked_peers();
            (format!("{n} peers"), n == 2)
        });

        let hub_conn = connect_local(&hub_bus, "hub").unwrap();
        let leaf_a_conn = connect_local(&leaf_a_bus, "leaf-a").unwrap();
        let leaf_b_conn = connect_local(&leaf_b_bus, "leaf-b").unwrap();

        Some(Self {
            _hub_dir: hub_dir,
            _leaf_a_dir: leaf_a_dir,
            _leaf_b_dir: leaf_b_dir,
            _hub_daemon: hub_daemon,
            _leaf_a_daemon: leaf_a_daemon,
            _leaf_b_daemon: leaf_b_daemon,
            hub_conn,
            leaf_a_conn,
            leaf_b_conn,
            hub_data: tempfile::tempdir().unwrap(),
        })
    }

    fn make_service(&self, agents_ns: &str) -> Arc<AgentService> {
        let db = self.hub_data.path().join("rmuxai.db");
        let store = Arc::new(Store::open(&db).unwrap());
        let cfg = Config {
            host: "hub".into(),
            termd_namespace: agents_ns.into(),
            database_path: db.to_string_lossy().into_owned(),
            log_dir: self
                .hub_data
                .path()
                .join("logs")
                .to_string_lossy()
                .into_owned(),
            state_dir: self
                .hub_data
                .path()
                .join("state")
                .to_string_lossy()
                .into_owned(),
            session_prefix: "agent-".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let termd = agent_termd::Client::new(agent_termd::Options {
            namespace: agents_ns.into(),
            ..Default::default()
        })
        .unwrap();
        Arc::new(AgentService::new(
            cfg,
            store,
            Arc::new(termd) as Arc<dyn Ops>,
            Arc::new(agent_backend::new_registry()),
            "",
        ))
    }

    fn serve_hub(
        &self,
        svc: Arc<AgentService>,
        non_agent_namespaces: bool,
    ) -> (Arc<RpcHandler>, agent_bus::RpcServer) {
        let handler = Arc::new(new_rpc_handler_with(
            svc,
            RpcExtras {
                non_agent_namespaces: Some(non_agent_namespaces),
                ..Default::default()
            },
        ));
        handler.watch_bus(self.hub_conn.clone()).unwrap();
        let rpc_h: Arc<dyn agent_bus::Handler> = Arc::clone(&handler) as _;
        let srv = serve_rpc(&self.hub_conn, "hub", rpc_h, ALL_OPS).unwrap();
        self.hub_conn.flush().unwrap();
        (handler, srv)
    }
}

fn wait_rpc_ready(client: &RpcClient, ctx: &Context, host: &str, ns: &str) {
    await_::until("hub screen RPC reachable from leaf", || {
        match client.screen_list(ctx, host, ns) {
            Ok(_) => ("ok".to_string(), true),
            Err(e) if is_no_responders(&e) => (format!("{e:#}"), false),
            Err(e) => panic!("unexpected screen_list error while waiting: {e:#}"),
        }
    });
}

#[test]
fn generic_term_ops_reaping_isolation_policy_and_caps() {
    let _termd_guard = testing::require();
    let Some(cluster) = LinkedCluster::start() else {
        return;
    };

    let agents_ns = "t112-ag";
    let wall_ns = "t112-wall";
    let ag_client = testing::new_test_client(agents_ns);
    let wall_client = testing::new_test_client(wall_ns);
    ag_client
        .create_session("agent-worker", &HashMap::new())
        .unwrap();
    wall_client
        .create_session("plain1", &HashMap::new())
        .unwrap();

    let svc = cluster.make_service(agents_ns);
    svc.storage()
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "agent-worker".into(),
            backend: "shell".into(),
            cwd: "/tmp".into(),
            namespace: agents_ns.into(),
            ..Default::default()
        })
        .unwrap();

    let wall_welcome = dial_termd(wall_ns).welcome;
    let wall_inst = wall_welcome.instance.unwrap_or_default();
    let wall_gen = wall_welcome.generation.unwrap_or(0);
    assert!(!wall_inst.is_empty() && wall_gen >= 1);

    let (handler, srv) = cluster.serve_hub(Arc::clone(&svc), true);

    let mut hub_alive_sub = cluster.hub_conn.follow_alive(&subject_alive("*")).unwrap();
    let mut hub_view_sub = cluster
        .hub_conn
        .follow_alive(&subject_view("*", "*"))
        .unwrap();

    let _hub_alive = cluster
        .hub_conn
        .declare_alive(&subject_alive("hub"))
        .unwrap();
    let leaf_a_alive = cluster
        .leaf_a_conn
        .declare_alive(&subject_alive("leaf-a"))
        .unwrap();
    wait_alive_event(&mut hub_alive_sub, &subject_alive("leaf-a"), false);
    let _leaf_b_alive = cluster
        .leaf_b_conn
        .declare_alive(&subject_alive("leaf-b"))
        .unwrap();
    wait_alive_event(&mut hub_alive_sub, &subject_alive("leaf-b"), false);

    let client_a = RpcClient::new(cluster.leaf_a_conn.clone(), Duration::from_secs(10));
    let client_b = RpcClient::new(cluster.leaf_b_conn.clone(), Duration::from_secs(10));
    let ctx = Context::background();
    wait_rpc_ready(&client_a, &ctx, "hub", wall_ns);

    // -------------------------------------------------------------------------
    // 1. Plain namespace terminal: list, open, next, view, input (bytes/key/paste/mouse),
    //    instance/generation, and legacy agent form.
    // -------------------------------------------------------------------------
    let list_wall = client_a.screen_list(&ctx, "hub", wall_ns).unwrap();
    assert_eq!(list_wall.terminals.len(), 1, "{list_wall:?}");
    assert_eq!(list_wall.terminals[0].ns, wall_ns);
    assert_eq!(list_wall.terminals[0].id, "plain1");
    assert_eq!(list_wall.terminals[0].instance, wall_inst);
    assert_eq!(list_wall.terminals[0].generation, wall_gen);

    let list_all = client_a.screen_list(&ctx, "hub", "*").unwrap();
    assert!(
        list_all
            .terminals
            .iter()
            .any(|t| t.ns == agents_ns && t.id == "agent-worker")
            && list_all
                .terminals
                .iter()
                .any(|t| t.ns == wall_ns && t.id == "plain1"),
        "{list_all:?}"
    );

    let mut viewer1 = client_a.declare_viewer().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-a", viewer1.id()),
        false,
    );

    let scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, viewer1.id())
        .unwrap();
    assert_eq!(scr.instance, wall_inst);
    assert_eq!(scr.generation, wall_gen);
    assert!(scr.watched);

    let first = client_a.screen_next(&ctx, "hub", &scr.stream, 0).unwrap();
    assert_eq!(decode_frames(&first.frames)[0].ty, ty::REPAINT);

    let inp = client_a
        .input_open_terminal(
            &ctx,
            "hub",
            wall_ns,
            "plain1",
            "viewer@leaf-a",
            viewer1.id(),
        )
        .unwrap();
    assert_eq!(inp.instance, wall_inst);
    assert_eq!(inp.generation, wall_gen);
    assert!(inp.watched);

    // Send bytes + key + paste, plus produce >60 lines for scrollback `view`.
    let sent = client_a
        .input_send(
            &ctx,
            "hub",
            &inp.session,
            1,
            vec![
                InputItem::of_bytes(b"seq 1 80; "),
                InputItem {
                    paste: Some("printf 'plain-%s\\n' ok".into()),
                    ..Default::default()
                },
                InputItem {
                    key: Some(agent_bus::InputKey {
                        code: "Enter".into(),
                        key: "Enter".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
        )
        .unwrap();
    assert_eq!(sent.failed, None, "{sent:?}");
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        output_text(fs).contains("plain-ok")
    });

    // Enable SGR mouse mode and verify Item::Mouse reaches the plain terminal.
    let sent_m = client_a
        .input_send(
            &ctx,
            "hub",
            &inp.session,
            2,
            vec![InputItem::of_bytes(
                b"printf '\\033[?1000h\\033[?1006h'; printf 'm-%s\\n' on; while IFS= read -rsn1 c; do printf '<%02x>' \"'$c\"; done\r",
            )],
        )
        .unwrap();
    assert_eq!(sent_m.failed, None, "{sent_m:?}");
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        output_text(fs).contains("m-on")
    });
    let sent_click = client_a
        .input_send(
            &ctx,
            "hub",
            &inp.session,
            3,
            vec![InputItem {
                mouse: Some(InputMouse {
                    action: g3d_wire::MouseAction::Press,
                    button: g3d_wire::MouseButton::Left,
                    col: 2.0,
                    row: 1.0,
                    mods: Vec::new(),
                }),
                ..Default::default()
            }],
        )
        .unwrap();
    assert_eq!(sent_click.failed, None, "{sent_click:?}");
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        output_text(fs).contains("<1b><5b><3c><30><3b><33><3b><32><4d>")
    });
    // End the reader loop with Ctrl+C so plain1 stays clean.
    let _ = client_a
        .input_send(
            &ctx,
            "hub",
            &inp.session,
            4,
            vec![InputItem {
                key: Some(agent_bus::InputKey {
                    code: "KeyC".into(),
                    key: "c".into(),
                    text: "c".into(),
                    mods: vec!["Control".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }],
        )
        .unwrap();

    // Scroll back and return to live via `screen_view`.
    let vw = client_a
        .screen_view(&ctx, "hub", &scr.stream, Some(5), None)
        .unwrap();
    assert_eq!(vw.offset, 5, "{vw:?}");
    assert!(vw.max >= 5, "{vw:?}");
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });
    let vw_live = client_a
        .screen_view(&ctx, "hub", &scr.stream, None, Some(true))
        .unwrap();
    assert_eq!(vw_live.offset, 0, "{vw_live:?}");
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });

    // Request a fresh REPAINT via `screen_repaint`, and verify another host
    // cannot trigger repaint on leaf-a's stream.
    client_a
        .screen_repaint(&ctx, "hub", &scr.stream, 0)
        .unwrap();
    pull_until(&client_a, &ctx, "hub", &scr.stream, |fs| {
        fs.iter().any(|f| f.ty == ty::REPAINT)
    });
    let wrong_host = client_b
        .screen_repaint(&ctx, "hub", &scr.stream, 0)
        .unwrap_err();
    assert!(
        format!("{wrong_host:#}").contains("belongs to the host that opened it"),
        "{wrong_host:#}"
    );

    // Legacy `agent` form still works and sets watched == false.
    let leg_scr = client_a
        .screen_open(&ctx, &AgentRef::new("worker", "hub"), 0)
        .unwrap();
    assert!(!leg_scr.watched);
    assert!(!leg_scr.instance.is_empty() && leg_scr.generation >= 1);
    let leg_inp = client_a
        .input_open(&ctx, &AgentRef::new("worker", "hub"), "viewer@leaf-a")
        .unwrap();
    assert!(!leg_inp.watched);
    assert!(!leg_inp.instance.is_empty() && leg_inp.generation >= 1);
    client_a.screen_close(&ctx, "hub", &leg_scr.stream).unwrap();
    client_a.input_close(&ctx, "hub", &leg_inp.session).unwrap();

    // Bad names are refused cleanly.
    let long_name = "a".repeat(65);
    for (bad_ns, bad_term) in [
        ("../etc", "plain1"),
        ("a b", "plain1"),
        ("a/b", "plain1"),
        (long_name.as_str(), "plain1"),
        (wall_ns, "../escape"),
        (wall_ns, "bad name"),
    ] {
        assert!(
            client_a
                .screen_open_terminal(&ctx, "hub", bad_ns, bad_term, 0, "")
                .is_err(),
            "expected refusal for ({bad_ns:?}, {bad_term:?})"
        );
        assert!(
            client_a
                .input_open_terminal(&ctx, "hub", bad_ns, bad_term, "v@leaf-a", "")
                .is_err(),
            "expected input refusal for ({bad_ns:?}, {bad_term:?})"
        );
    }

    // -------------------------------------------------------------------------
    // 2. Event-driven reaping on ViewerToken drop (ZERO sleeps), including
    //    the overlapping-next regression: two watched streams under one token,
    //    overlapping `screen_next` on one produces "already has a pull waiting"
    //    WITHOUT unregistering it from the watcher, and undeclaring the token
    //    reaps BOTH streams and the input session immediately.
    // -------------------------------------------------------------------------
    let scr_ctrl = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, viewer1.id())
        .unwrap();
    assert!(scr_ctrl.watched);
    let _ = client_a
        .screen_next(&ctx, "hub", &scr_ctrl.stream, 0)
        .unwrap();
    client_a
        .input_take(&ctx, "hub", &inp.session, 92, 26, false)
        .unwrap();
    let mut sf = status_follow(wall_ns);
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.len() == 3)
    });

    let next_rx = start_blocked_with_overlap(&client_a, "hub", &scr.stream);
    let overlap_err = next_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("overlapping next never answered");
    assert!(
        overlap_err
            .to_string()
            .contains("already has a pull waiting"),
        "expected overlapping-next refusal, got: {overlap_err:#}"
    );

    viewer1.undeclare().unwrap();
    let reaped_err = next_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("blocked screen_next never woke after viewer token dropped");
    assert!(
        reaped_err.to_string().contains("closed")
            || reaped_err.to_string().contains("no screen stream"),
        "unexpected screen_next error after viewer drop: {reaped_err:#}"
    );
    let ctrl_err = client_a
        .screen_next(&ctx, "hub", &scr_ctrl.stream, 0)
        .unwrap_err();
    assert!(
        ctrl_err.to_string().contains("no screen stream"),
        "control stream survived viewer drop: {ctrl_err:#}"
    );
    let dup_err = client_a
        .screen_next(&ctx, "hub", &scr.stream, 0)
        .unwrap_err();
    assert!(
        dup_err.to_string().contains("no screen stream"),
        "double-pulled stream survived viewer drop: {dup_err:#}"
    );
    let st = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.is_empty())
    });
    assert_eq!(
        st.daemon.connections, 1,
        "termd still has leaked connections after viewer drop: {st:?}"
    );
    assert_eq!(handler.watched_handle_count(), 0);
    let in_err = client_a
        .input_send(&ctx, "hub", &inp.session, 5, vec![])
        .unwrap_err();
    assert!(
        in_err.to_string().contains("no input session"),
        "input session survived viewer drop: {in_err:#}"
    );

    // -------------------------------------------------------------------------
    // 3. Mixed-rollout fallback + cross-host viewer isolation (tweak (b)):
    //    - When a caller's viewer token is not seen at open (e.g. an older hub
    //      without `view/*` in its ACL, or a token declared only by `leaf-b`),
    //      the serving host falls back to unwatched (`watched: false`, 60s idle
    //      reaper) rather than refusing or binding to `leaf-b`'s token.
    //    - When `leaf-a` holds its own token (`watched: true`) and `leaf-b`
    //      holds a raw token with the same id under `rmux/leaf-b/view/<id>`,
    //      `leaf-b` dropping its token CANNOT reap `leaf-a`'s stream/session.
    // -------------------------------------------------------------------------
    let unseen_scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, "unseen-old-hub-id")
        .unwrap();
    assert!(
        !unseen_scr.watched,
        "unseen viewer token must fall back to watched=false"
    );
    let unseen_inp = client_a
        .input_open_terminal(
            &ctx,
            "hub",
            wall_ns,
            "plain1",
            "v@leaf-a",
            "unseen-old-hub-id",
        )
        .unwrap();
    assert!(
        !unseen_inp.watched,
        "unseen viewer token on input must fall back to watched=false"
    );
    assert_eq!(handler.watched_handle_count(), 0);
    client_a
        .screen_close(&ctx, "hub", &unseen_scr.stream)
        .unwrap();
    client_a
        .input_close(&ctx, "hub", &unseen_inp.session)
        .unwrap();

    // leaf-b declares its own random viewer token; leaf-a passes leaf-b's id.
    // Must fall back to watched=false (NOT bound to leaf-b's token), and leaf-b
    // dropping its token must not reap leaf-a's stream/session.
    let mut b_tok = client_b.declare_viewer().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-b", b_tok.id()),
        false,
    );
    let cross_scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, b_tok.id())
        .unwrap();
    assert!(
        !cross_scr.watched,
        "leaf-b viewer token must not watch leaf-a screen"
    );
    let cross_inp = client_a
        .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", b_tok.id())
        .unwrap();
    assert!(
        !cross_inp.watched,
        "leaf-b viewer token must not watch leaf-a input"
    );
    assert_eq!(handler.watched_handle_count(), 0);
    let b_tok_id = b_tok.id().to_string();
    b_tok.undeclare().unwrap();
    wait_alive_event(&mut hub_view_sub, &subject_view("leaf-b", &b_tok_id), true);
    let _ = client_a
        .screen_view(&ctx, "hub", &cross_scr.stream, None, Some(true))
        .unwrap();
    assert_eq!(
        client_a
            .input_send(&ctx, "hub", &cross_inp.session, 1, vec![])
            .unwrap()
            .failed,
        None
    );
    client_a
        .screen_close(&ctx, "hub", &cross_scr.stream)
        .unwrap();
    client_a
        .input_close(&ctx, "hub", &cross_inp.session)
        .unwrap();

    // Now leaf-a declares its own random token and opens watched handles, while
    // leaf-b declares a raw liveliness token with the same id under leaf-b.
    let mut a_tok = client_a.declare_viewer().unwrap();
    let shared_id = a_tok.id().to_string();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-a", &shared_id),
        false,
    );
    let b_same_id = cluster
        .leaf_b_conn
        .declare_alive(&subject_view("leaf-b", &shared_id))
        .unwrap();
    cluster.leaf_b_conn.flush().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-b", &shared_id),
        false,
    );

    let scr_a = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, &shared_id)
        .unwrap();
    assert!(scr_a.watched);
    let inp_a = client_a
        .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", &shared_id)
        .unwrap();
    assert!(inp_a.watched);
    client_a
        .input_take(&ctx, "hub", &inp_a.session, 90, 24, false)
        .unwrap();
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.len() == 2)
    });

    // leaf-b drops its token with the exact same id: hub sees the DELETE, yet
    // leaf-a's stream and input session MUST stay alive.
    drop(b_same_id);
    wait_alive_event(&mut hub_view_sub, &subject_view("leaf-b", &shared_id), true);
    let _ = client_a
        .screen_view(&ctx, "hub", &scr_a.stream, None, Some(true))
        .unwrap();
    assert_eq!(
        client_a
            .input_send(&ctx, "hub", &inp_a.session, 1, vec![])
            .unwrap()
            .failed,
        None
    );

    // Dropping leaf-a's own token immediately reaps both.
    a_tok.undeclare().unwrap();
    let st = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.is_empty())
    });
    assert_eq!(st.daemon.connections, 1);
    assert_eq!(handler.watched_handle_count(), 0);

    // -------------------------------------------------------------------------
    // 3b. Watched input session whose terminal exits/is killed unregisters from
    //     the watcher inside input::Relay::with() -> on_close hook.
    // -------------------------------------------------------------------------
    wall_client
        .create_session("ephemeral", &HashMap::new())
        .unwrap();
    let mut eph_viewer = client_a.declare_viewer().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-a", eph_viewer.id()),
        false,
    );
    let eph_inp = client_a
        .input_open_terminal(
            &ctx,
            "hub",
            wall_ns,
            "ephemeral",
            "v@leaf-a",
            eph_viewer.id(),
        )
        .unwrap();
    assert!(eph_inp.watched);
    assert_eq!(handler.watched_handle_count(), 1);
    wall_client.kill_session("ephemeral").unwrap();
    let _ = wait_status(&mut sf, |st| {
        !st.terminals.iter().any(|t| t.id == "ephemeral")
    });
    // Using the session detects the dead terminal, closes it, and unregisters it.
    let _ = client_a.input_send(
        &ctx,
        "hub",
        &eph_inp.session,
        1,
        vec![InputItem::of_bytes(b"x")],
    );
    assert_eq!(
        handler.watched_handle_count(),
        0,
        "dead input session leaked in watcher after terminal closed"
    );
    assert!(
        client_a
            .input_send(&ctx, "hub", &eph_inp.session, 2, vec![])
            .unwrap_err()
            .to_string()
            .contains("no input session")
    );
    eph_viewer.undeclare().unwrap();

    // -------------------------------------------------------------------------
    // 4. Event-driven reaping on caller host `rmux/<caller>/alive` drop (ZERO sleeps):
    //    Keep the viewer token declared, drop `rmux/leaf-a/alive` -> both
    //    screen stream and input session reap immediately.
    // -------------------------------------------------------------------------
    let _viewer_keep = client_a.declare_viewer().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-a", _viewer_keep.id()),
        false,
    );
    let scr_alive = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, _viewer_keep.id())
        .unwrap();
    let _ = client_a
        .screen_next(&ctx, "hub", &scr_alive.stream, 0)
        .unwrap();
    let inp_alive = client_a
        .input_open_terminal(
            &ctx,
            "hub",
            wall_ns,
            "plain1",
            "v@leaf-a",
            _viewer_keep.id(),
        )
        .unwrap();
    client_a
        .input_take(&ctx, "hub", &inp_alive.session, 88, 22, false)
        .unwrap();
    let _ = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.len() == 2)
    });

    let alive_rx = start_blocked_with_overlap(&client_a, "hub", &scr_alive.stream);
    let overlap2 = alive_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("overlapping next before alive drop");
    assert!(
        overlap2.to_string().contains("already has a pull waiting"),
        "{overlap2:#}"
    );
    drop(leaf_a_alive);
    let err = alive_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("blocked screen_next never woke after host alive dropped");
    assert!(
        err.to_string().contains("closed") || err.to_string().contains("no screen stream"),
        "{err:#}"
    );
    let st = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.is_empty())
    });
    assert_eq!(st.daemon.connections, 1);
    assert_eq!(handler.watched_handle_count(), 0);
    assert!(
        client_a
            .input_send(&ctx, "hub", &inp_alive.session, 1, vec![])
            .unwrap_err()
            .to_string()
            .contains("no input session")
    );
    drop(_viewer_keep);

    // Re-declare leaf-a alive for the cap and policy tests below.
    let _leaf_a_alive2 = cluster
        .leaf_a_conn
        .declare_alive(&subject_alive("leaf-a"))
        .unwrap();
    wait_alive_event(&mut hub_alive_sub, &subject_alive("leaf-a"), false);

    // -------------------------------------------------------------------------
    // 5. Raised caps (48 screen streams, 48 input sessions): 48 succeed, 49th
    //    is refused clearly, and dropping the viewer token reaps all 48 at once.
    // -------------------------------------------------------------------------
    let mut cap_viewer = client_a.declare_viewer().unwrap();
    wait_alive_event(
        &mut hub_view_sub,
        &subject_view("leaf-a", cap_viewer.id()),
        false,
    );
    for i in 0..MAX_SCREEN_STREAMS {
        client_a
            .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, cap_viewer.id())
            .unwrap_or_else(|e| panic!("screen stream #{i} failed before cap 48: {e:#}"));
    }
    let over_scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, cap_viewer.id())
        .unwrap_err();
    assert!(
        over_scr.to_string().contains(&format!(
            "already serves {MAX_SCREEN_STREAMS} screen streams"
        )),
        "unexpected 49th screen stream error: {over_scr:#}"
    );

    for i in 0..MAX_INPUT_SESSIONS {
        client_a
            .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", cap_viewer.id())
            .unwrap_or_else(|e| panic!("input session #{i} failed before cap 48: {e:#}"));
    }
    let over_in = client_a
        .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", cap_viewer.id())
        .unwrap_err();
    assert!(
        over_in.to_string().contains(&format!(
            "already serves {MAX_INPUT_SESSIONS} input sessions"
        )),
        "unexpected 49th input session error: {over_in:#}"
    );

    // One viewer token drop reaps all 48 screen streams + 48 input sessions immediately.
    cap_viewer.undeclare().unwrap();
    let st = wait_status(&mut sf, |st| {
        st.terminals
            .iter()
            .any(|t| t.id == "plain1" && t.subscribers.is_empty())
            && st.daemon.connections == 1
    });
    assert_eq!(st.daemon.connections, 1);

    // -------------------------------------------------------------------------
    // 5b. RpcServer::stop() BEFORE handler.stop() cancels an in-flight 20s
    //     screen_next immediately via Context::on_done -> Relay::wake (no
    //     200 ms pull slicing, no 20 s stall).
    // -------------------------------------------------------------------------
    let stop_scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, "")
        .unwrap();
    let _ = client_a
        .screen_next(&ctx, "hub", &stop_scr.stream, 0)
        .unwrap();
    let stop_rx = start_blocked_with_overlap(&client_a, "hub", &stop_scr.stream);
    let overlap3 = stop_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("overlapping next before srv.stop()");
    assert!(
        overlap3.to_string().contains("already has a pull waiting"),
        "{overlap3:#}"
    );

    // -------------------------------------------------------------------------
    // 6. Per-host setting `non_agent_namespaces = false`:
    //    refuses non-agent namespaces on open/list, filters list "*", while
    //    always allowing the host's agents namespace (both legacy and generic).
    // -------------------------------------------------------------------------
    let stop_started = Instant::now();
    srv.stop();
    let stop_elapsed = stop_started.elapsed();
    assert!(
        stop_elapsed < Duration::from_secs(5),
        "srv.stop() stalled waiting on blocked screen_next: {stop_elapsed:?}"
    );
    handler.stop();
    let _ = stop_rx.recv_timeout(Duration::from_secs(5));

    let (handler_off, srv_off) = cluster.serve_hub(Arc::clone(&svc), false);
    wait_rpc_ready(&client_a, &ctx, "hub", agents_ns);

    let err = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, "")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't serve non-agent namespace"),
        "{err:#}"
    );
    let err = client_a
        .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", "")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't serve non-agent namespace"),
        "{err:#}"
    );
    let err = client_a.screen_list(&ctx, "hub", wall_ns).unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't serve non-agent namespace"),
        "{err:#}"
    );

    let list_restricted = client_a.screen_list(&ctx, "hub", "*").unwrap();
    assert!(
        list_restricted
            .terminals
            .iter()
            .any(|t| t.ns == agents_ns && t.id == "agent-worker"),
        "{list_restricted:?}"
    );
    assert!(
        !list_restricted.terminals.iter().any(|t| t.ns == wall_ns),
        "non-agent namespace leaked in list '*': {list_restricted:?}"
    );

    // Agents namespace still works in BOTH generic and legacy forms when off.
    let ag_gen = client_a
        .screen_open_terminal(&ctx, "hub", agents_ns, "agent-worker", 0, "")
        .unwrap();
    client_a.screen_close(&ctx, "hub", &ag_gen.stream).unwrap();
    let ag_leg = client_a
        .screen_open(&ctx, &AgentRef::new("worker", "hub"), 0)
        .unwrap();
    client_a.screen_close(&ctx, "hub", &ag_leg.stream).unwrap();
    let ag_in = client_a
        .input_open_terminal(&ctx, "hub", agents_ns, "agent-worker", "v@leaf-a", "")
        .unwrap();
    client_a.input_close(&ctx, "hub", &ag_in.session).unwrap();

    // A non-default validated namespace (`wall_ns`) becomes allowed across
    // `screen_list` and `screen_open` while a stored agent lives in it, and
    // immediately returns to refused once that agent is removed. Reserved
    // namespaces (`default`, `wall`) remain unconditionally refused.
    svc.storage()
        .create_agent(&agent_store::Agent {
            name: "alt-w".into(),
            session_name: "plain1".into(),
            backend: "shell".into(),
            cwd: "/tmp".into(),
            namespace: wall_ns.into(),
            ..Default::default()
        })
        .unwrap();
    let list_with_alt = client_a.screen_list(&ctx, "hub", "*").unwrap();
    assert!(
        list_with_alt
            .terminals
            .iter()
            .any(|t| t.ns == wall_ns && t.id == "plain1"),
        "expected {wall_ns}/plain1 while agent stored: {list_with_alt:?}"
    );
    let list_alt_only = client_a.screen_list(&ctx, "hub", wall_ns).unwrap();
    assert!(
        list_alt_only.terminals.iter().any(|t| t.id == "plain1"),
        "{list_alt_only:?}"
    );
    let alt_open = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, "")
        .unwrap();
    client_a
        .screen_close(&ctx, "hub", &alt_open.stream)
        .unwrap();

    for reserved in ["default", "wall"] {
        let err = client_a.screen_list(&ctx, "hub", reserved).unwrap_err();
        assert!(
            err.to_string()
                .contains("doesn't serve non-agent namespace"),
            "{reserved}: {err:#}"
        );
        let err = client_a
            .screen_open_terminal(&ctx, "hub", reserved, "any", 0, "")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("doesn't serve non-agent namespace"),
            "{reserved}: {err:#}"
        );
    }

    svc.storage().delete_agent("alt-w").unwrap();
    let err = client_a.screen_list(&ctx, "hub", wall_ns).unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't serve non-agent namespace"),
        "post-delete screen_list should refuse: {err:#}"
    );
    let err = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, "")
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("doesn't serve non-agent namespace"),
        "post-delete screen_open should refuse: {err:#}"
    );
    let list_after_del = client_a.screen_list(&ctx, "hub", "*").unwrap();
    assert!(
        !list_after_del.terminals.iter().any(|t| t.ns == wall_ns),
        "post-delete screen_list '*' leaked {wall_ns}: {list_after_del:?}"
    );

    srv_off.stop();
    handler_off.stop();

    // -------------------------------------------------------------------------
    // 7. Handler without `watch_bus` (simulating watcher startup failure):
    //    opens with a viewer token still succeed with watched=false (60s idle reap).
    // -------------------------------------------------------------------------
    let handler_nowatch = Arc::new(new_rpc_handler_with(Arc::clone(&svc), RpcExtras::default()));
    let rpc_nw: Arc<dyn agent_bus::Handler> = Arc::clone(&handler_nowatch) as _;
    let srv_nw = serve_rpc(&cluster.hub_conn, "hub", rpc_nw, ALL_OPS).unwrap();
    cluster.hub_conn.flush().unwrap();
    wait_rpc_ready(&client_a, &ctx, "hub", wall_ns);

    let nw_tok = client_a.declare_viewer().unwrap();
    let nw_scr = client_a
        .screen_open_terminal(&ctx, "hub", wall_ns, "plain1", 0, nw_tok.id())
        .unwrap();
    assert!(!nw_scr.watched);
    let nw_inp = client_a
        .input_open_terminal(&ctx, "hub", wall_ns, "plain1", "v@leaf-a", nw_tok.id())
        .unwrap();
    assert!(!nw_inp.watched);
    client_a.screen_close(&ctx, "hub", &nw_scr.stream).unwrap();
    client_a.input_close(&ctx, "hub", &nw_inp.session).unwrap();

    srv_nw.stop();
    handler_nowatch.stop();
}
