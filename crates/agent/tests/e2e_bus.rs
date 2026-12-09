//! The built binary on a bus, end to end: two data dirs (two hard links of
//! the binary, hosts "hub" and "laptop"), each with its own bus identity, on
//! random ports, linked through the hub. tests/e2e/harness.rs says how each
//! runs isolated from the live system (and its bus is stopped on drop).

#[path = "e2e/harness.rs"]
mod harness;

use harness::{Host, wait_for};

/// bus init on h, checking what it says; returns the public bundle's path.
fn bus_init(h: &Host, url: Option<&str>) -> String {
    h.install_busd();
    let mut words = vec!["bus", "init"];
    if let Some(u) = url {
        words.extend(["--url", u]);
    }
    let o = h.run(&words).ok("bus init");
    let bus_dir = h.data_dir().join("bus");
    let bundle = bus_dir.join(format!("{}.pub.json", h.name));
    assert!(
        o.stdout.starts_with(&format!(
            "Created bus identity for host \"{}\" in {}\nPublic bundle: {}\n  certificate pin ",
            h.name,
            bus_dir.display(),
            bundle.display()
        )),
        "{}",
        o.stdout
    );
    bundle.to_string_lossy().into_owned()
}

/// Starts h's bus, checking what start says.
fn bus_start(h: &Host, args: &[&str]) {
    let mut words = vec!["bus", "start"];
    words.extend_from_slice(args);
    let o = h.run(&words);
    h.bus_started.set(true);
    let o = o.ok("bus start");
    assert!(
        o.stdout
            .starts_with("Bus started in session \"rmux-bus\" ("),
        "{}",
        o.stdout
    );
}

/// Reads the bound hub listen address (`host:port`) from a running hub's
/// `agent bus status --json`.
fn hub_bound_addr(hub: &Host) -> String {
    let o = hub
        .run(&["bus", "status", "--json"])
        .ok("bus status --json");
    let v: serde_json::Value = serde_json::from_str(&o.stdout)
        .unwrap_or_else(|e| panic!("status json: {e}: {}", o.stdout));
    let addr = v["hub_addr"].as_str().unwrap_or_default().to_string();
    assert!(
        addr.starts_with("127.0.0.1:") && !addr.ends_with(":0"),
        "expected bound 127.0.0.1:<port> hub_addr, got {v}"
    );
    addr
}

/// Links laptop to hub (each trusting the other, the hub binding `127.0.0.1:0`
/// with no port-probe race), and waits until the hub sees the link.
fn link(hub: &Host, laptop: &Host) {
    bus_init(hub, None);
    let lap_bundle = bus_init(laptop, None);
    hub.run(&["bus", "trust", &lap_bundle]).ok("bus trust");
    bus_start(hub, &["--listen", "127.0.0.1:0"]);
    let leaf_addr = hub_bound_addr(hub);
    let hub_bundle = hub
        .run(&["bus", "export", "--url", &format!("tls://{leaf_addr}")])
        .ok("bus export")
        .stdout;
    laptop
        .run_with(&["bus", "trust", "-"], &[], hub_bundle.as_bytes())
        .ok("bus trust");
    bus_start(laptop, &[]);
    wait_for("the laptop to link to the hub", || {
        let s = hub.run(&["bus", "status"]).stdout;
        let ok = s.contains("linked peers: 1;");
        (s, ok)
    });
}

// fleet, focus and template across the two data dirs: each host's bus (its
// `agent bus run`, in a termd pane) answers fleet and template, and carries
// focus changes to a follower on the other host.
#[test]
fn e2e_fleet_focus_template_two_hosts() {
    require_termd!();
    require_busd!();
    let hub = Host::new("hub");
    let laptop = Host::new("laptop");
    link(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    hub.type_line("w", "echo ready-$((40+2))");
    hub.wait_line("w", "ready-42");
    hub.run(&["report", "idle", "--as", "w"]).ok("report");
    let o = hub.run(&["focus", "w"]).ok("focus w");
    assert!(
        o.stdout
            .starts_with("hub: w (session agent-w), set by user at "),
        "{}",
        o.stdout
    );
    assert_eq!(o.stderr, "");

    // fleet on the laptop: itself, then the hub, through the hub's bus.
    let o = laptop.run(&["fleet"]).ok("fleet");
    eprintln!("agent fleet (on laptop):\n{}", o.stdout);
    assert!(o.stdout.starts_with("laptop (build "), "{}", o.stdout);
    assert!(
        o.stdout.contains("\nhub (build ")
            && o.stdout.contains("  focus: w (agent-w) by user\n")
            && o.stdout.contains("  w: idle (shell)\n"),
        "{}",
        o.stdout
    );
    let o = laptop
        .run(&["fleet", "--json", "--host", "hub"])
        .ok("fleet --json --host");
    let v: serde_json::Value = serde_json::from_str(&o.stdout).unwrap();
    assert_eq!(v["hosts"][0]["host"], "hub");
    assert_eq!(v["hosts"][0]["focus"]["agent"], "w");
    let o = laptop.run(&["fleet", "--report"]).ok("fleet --report");
    eprintln!("agent fleet --report (on laptop):\n{}", o.stdout);
    assert!(
        o.stdout.contains("  agents by backend: shell: 1\n"),
        "{}",
        o.stdout
    );

    // focus: the hub's, from the laptop; then followed as it changes.
    let o = laptop.run(&["focus", "--host", "hub"]).ok("focus --host");
    assert!(
        o.stdout
            .starts_with("hub: w (session agent-w), set by user at "),
        "{}",
        o.stdout
    );
    let mut follow = laptop.start("follow", &["focus", "--follow", "--host", "hub"]);
    wait_for("the follower's first line", || {
        let s = follow.stdout();
        let ok = s.lines().count() >= 1;
        (s, ok)
    });
    hub.run(&["focus", "--clear"]).ok("focus --clear");
    let lines = wait_for("the change on the laptop", || {
        let s = follow.stdout();
        let ok = s.lines().count() >= 2;
        (s, ok)
    });
    eprintln!("agent focus --follow --host hub (on laptop):\n{lines}");
    assert!(
        lines
            .lines()
            .nth(1)
            .unwrap()
            .starts_with("hub: nothing has focus, cleared by user at "),
        "{lines}"
    );
    assert_eq!(
        follow.stderr(),
        "Following focus on host hub. Ctrl-C stops.\n"
    );
    let code = follow.stop(libc::SIGINT);
    assert!(
        code == 0 || code == -libc::SIGINT,
        "focus --follow on SIGINT: {code}"
    );

    // template: the hub's own, started from the laptop.
    let work = hub.work();
    std::fs::write(work.join("brief.md"), "build it\n").unwrap();
    let dir = work.to_string_lossy().into_owned();
    hub.run(&[
        "template",
        "add",
        "builder",
        "--backend",
        "shell",
        "--cwd",
        &dir,
        "--brief",
        "brief.md",
    ])
    .ok("template add");
    let o = laptop
        .run(&["template", "list", "--host", "hub"])
        .ok("template list --host");
    assert_eq!(
        o.stdout,
        format!("builder: shell\n  cwd: {dir}\n  brief: brief.md\n")
    );
    let o = laptop
        .run(&["template", "start", "builder", "--host", "hub"])
        .ok("template start --host");
    eprintln!(
        "agent template start builder --host hub (on laptop):\n{}",
        o.stdout
    );
    assert!(
        o.stdout.starts_with(&format!(
            "Started agent builder@hub (session agent-builder, backend shell) from its template on hub, in {dir}.\n"
        )),
        "{}",
        o.stdout
    );
    let o = hub.run(&["list"]).ok("list");
    assert!(o.stdout.contains("builder: "), "{}", o.stdout);
    let o = laptop.run(&["template", "start", "builder", "--host", "hub"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr.starts_with(
            "Error: hub couldn't start template builder: template \"builder\" is already running"
        ),
        "{}",
        o.stderr
    );
    let o = laptop.run(&["template", "remove", "builder", "--host", "hub"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .contains("templates are edited only on their own host"),
        "{}",
        o.stderr
    );
}

// A message sent from the laptop to an agent on the hub is recorded on the
// hub, which received it (via bus, from the laptop), in its export's
// snapshot and its list reply; and an export following the hub from the
// laptop sees the line the hub publishes as it records it.
#[test]
fn e2e_message_lines_two_hosts() {
    require_termd!();
    require_busd!();
    let hub = Host::new("hub");
    let laptop = Host::new("laptop");
    link(&hub, &laptop);

    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    hub.type_line("w", "echo ready-$((40+2))");
    hub.wait_line("w", "ready-42");
    hub.run(&["report", "idle", "--as", "w"]).ok("report");

    let mut follow = laptop.start(
        "export",
        &["export", "--json", "--follow", "--hosts", "all"],
    );
    wait_for("the export to follow", || {
        let s = follow.stderr();
        let ok = s.contains("Following the agent tree");
        (s, ok)
    });
    let snap = json(follow.stdout().lines().next().unwrap());
    assert_eq!(snap["messages"], serde_json::json!([]), "{snap}");

    laptop
        .run(&["send", "w@hub", "; echo remote-$((40+2))"])
        .ok("send name@host");
    hub.wait_line("w", "remote-42");

    let want = |l: &serde_json::Value| {
        (
            l["type"].clone(),
            l["origin"].clone(),
            l["from"].clone(),
            l["to"].clone(),
            l["state"].clone(),
            l["via"].clone(),
            l["preview"].clone(),
        ) == (
            "message".into(),
            "laptop".into(),
            "person@laptop".into(),
            "w@hub".into(),
            "typed".into(),
            "bus".into(),
            "; echo remote-$((40+2))".into(),
        )
    };
    // Recorded on the hub.
    let o = hub.run(&["export", "--json"]).ok("export on the hub");
    let lines = json(&o.stdout)["messages"].clone();
    let recorded = lines.as_array().cloned().unwrap_or_default();
    assert!(
        recorded.len() == 1 && want(&recorded[0]),
        "hub's snapshot messages: {lines}"
    );
    let msg = recorded[0]["msg"].as_str().unwrap().to_string();
    assert!(msg.starts_with("hub:"), "{msg}");

    // Followed from the laptop, as the hub's bus published it.
    let out = wait_for("the message line on the laptop", || {
        let s = follow.stdout();
        let ok = s.contains("\"type\":\"message\"");
        (s, ok)
    });
    let line = out
        .lines()
        .map(json)
        .find(|l| l["type"] == "message")
        .unwrap();
    assert!(want(&line) && line["msg"] == msg.as_str(), "{line}");
    let code = follow.stop(libc::SIGINT);
    assert!(
        code == 0 || code == -libc::SIGINT,
        "export --follow on SIGINT: {code}"
    );

    // And in the hub's list, so a new follower's snapshot has it.
    let o = laptop
        .run(&["export", "--json", "--hosts", "hub"])
        .ok("export --hosts");
    let lines = json(&o.stdout)["messages"].clone();
    assert!(
        lines
            .as_array()
            .is_some_and(|ls| ls.len() == 1 && want(&ls[0])),
        "laptop's snapshot messages: {lines}"
    );
}

fn json(s: &str) -> serde_json::Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("{e}: {s}"))
}

// Display-client focus across the two hosts, both ways: a record set on one host is read and
// followed from the other, through each host's bus.
#[test]
fn e2e_client_focus_two_hosts() {
    require_termd!();
    require_busd!();
    let hub = Host::new("hub");
    let laptop = Host::new("laptop");
    link(&hub, &laptop);
    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");

    // Never set: a cleared record, from either side.
    let o = hub
        .run(&["focus", "--client", "wall", "--host", "laptop", "--json"])
        .ok("focus --client --host, never set");
    let v = json(&o.stdout);
    assert_eq!(v["cleared"], true);
    assert_eq!(v["host"], "laptop");
    assert!(v.get("at").is_none(), "{v}");

    // The laptop's wall focuses the hub's agent, for one bot; the hub reads it.
    let o = laptop
        .run(&[
            "focus",
            "--client",
            "wall",
            "w@hub",
            "--for-bot",
            "phone",
            "--json",
        ])
        .ok("focus --client wall w@hub");
    let set = json(&o.stdout);
    assert_eq!(set["target_host"], "hub");
    assert_eq!(set["agent"], "w");
    assert_eq!(set["terminal"], "agent-w");
    assert_eq!(set["for_bot"], "phone");
    let o = hub
        .run(&["focus", "--client", "wall", "--host", "laptop", "--json"])
        .ok("focus --client --host laptop");
    assert_eq!(json(&o.stdout), set);

    // The hub follows the laptop's wall as it changes.
    let mut follow = hub.start(
        "follow",
        &[
            "focus", "--follow", "--client", "wall", "--host", "laptop", "--json",
        ],
    );
    wait_for("the follower's first line", || {
        let s = follow.stdout();
        let ok = s.lines().count() >= 1;
        (s, ok)
    });
    laptop
        .run(&[
            "focus",
            "--client",
            "wall",
            "--terminal",
            "term-12",
            "--ns",
            "wall",
        ])
        .ok("focus --client --terminal");
    laptop
        .run(&["focus", "--client", "wall", "--clear"])
        .ok("focus --client --clear");
    let lines = wait_for("both changes on the hub", || {
        let s = follow.stdout();
        let ok = s.lines().count() >= 3;
        (s, ok)
    });
    let got: Vec<serde_json::Value> = lines.lines().map(json).collect();
    assert_eq!(got[0], set, "{lines}");
    assert_eq!(got[1]["agent"], serde_json::Value::Null, "{lines}");
    assert_eq!(got[1]["terminal"], "term-12", "{lines}");
    assert_eq!(got[1]["ns"], "wall", "{lines}");
    assert_eq!(got[1]["target_host"], "laptop", "{lines}");
    assert_eq!(got[2]["cleared"], true, "{lines}");
    assert_eq!(
        follow.stderr(),
        "Following client wall's focus on host laptop. Ctrl-C stops.\n"
    );
    let code = follow.stop(libc::SIGINT);
    assert!(
        code == 0 || code == -libc::SIGINT,
        "focus --follow --client on SIGINT: {code}"
    );

    // The other way: the hub's own client, read from the laptop; setting it from the laptop
    // is refused.
    hub.run(&["focus", "--client", "deck", "w"])
        .ok("focus --client deck w");
    let o = laptop
        .run(&["focus", "--client", "deck", "--host", "hub"])
        .ok("focus --client deck --host hub");
    assert!(
        o.stdout.starts_with("hub deck: w@hub (terminal "),
        "{}",
        o.stdout
    );
    let o = laptop.run(&["focus", "--client", "deck", "--host", "hub", "--clear"]);
    assert_eq!(o.code, 1);
    assert!(
        o.stderr
            .contains("client focus is set only on its own host"),
        "{}",
        o.stderr
    );

    // Cleaning up the agent clears the hub's records that point at it.
    hub.run(&["cleanup", "w"]).ok("cleanup w");
    let o = laptop
        .run(&["focus", "--client", "deck", "--host", "hub", "--json"])
        .ok("focus --client deck after cleanup");
    assert_eq!(json(&o.stdout)["cleared"], true, "{}", o.stdout);

    // A restart returns once the new bus answers, so its own closing status (and what's
    // asked right after) finds it serving, not only agent-busd's socket up.
    laptop
        .run(&["focus", "--client", "wall", "--terminal", "term-3"])
        .ok("focus --client before restart");
    let o = laptop.run(&["bus", "restart"]).ok("bus restart");
    assert!(o.stdout.contains("Bus restarted "), "{}", o.stdout);
    assert!(o.stdout.contains("laptop: bus running"), "{}", o.stdout);
    let o = laptop
        .run(&["focus", "--client", "wall", "--host", "laptop", "--json"])
        .ok("focus --client right after restart");
    assert_eq!(json(&o.stdout)["terminal"], "term-3", "{}", o.stdout);
    wait_for("the laptop to link again", || {
        let s = hub.run(&["bus", "status"]).stdout;
        let ok = s.contains("linked peers: 1;");
        (s, ok)
    });
    let rec = wait_for("the hub to read the laptop's record again", || {
        let o = hub.run(&["focus", "--client", "wall", "--host", "laptop", "--json"]);
        let ok = o.code == 0 && o.stdout.contains("term-3");
        (o.stdout, ok)
    });
    assert_eq!(json(&rec)["terminal"], "term-3");
}

#[test]
fn e2e_bus_two_hosts() {
    require_termd!();
    require_busd!();
    let hub = Host::new("hub");
    let laptop = Host::new("laptop");

    let o = hub.run(&["bus", "status"]).ok("bus status");
    assert_eq!(o.stdout, "hub: bus not running\n");

    bus_init(&hub, None);
    let lap_bundle = bus_init(&laptop, None);
    let o = hub.run(&["bus", "trust", &lap_bundle]).ok("bus trust");
    assert!(
        o.stdout.starts_with("Trusted \"laptop\": certificate pin "),
        "{}",
        o.stdout
    );

    bus_start(&hub, &["--listen", "127.0.0.1:0"]);
    let leaf_addr = hub_bound_addr(&hub);
    let hub_bundle = hub
        .run(&["bus", "export", "--url", &format!("tls://{leaf_addr}")])
        .ok("bus export")
        .stdout;
    let o = laptop
        .run_with(&["bus", "trust", "-"], &[], hub_bundle.as_bytes())
        .ok("bus trust");
    assert!(
        o.stdout.contains(&format!(
            "This host will link to it at tls://{leaf_addr} (unless it is the hub).\n"
        )),
        "{}",
        o.stdout
    );

    bus_start(&laptop, &[]);
    let status = wait_for("the laptop to link to the hub", || {
        let s = hub.run(&["bus", "status"]).stdout;
        let ok = s.contains("linked peers: 1;");
        (s, ok)
    });
    let (clients, rest) = status
        .split_once(")\n")
        .unwrap_or_else(|| panic!("{status}"));
    assert!(
        clients.starts_with("hub: bus running (clients on unixsock-stream/")
            && clients.ends_with("/bus.sock"),
        "{status}"
    );
    assert!(
        rest.starts_with(&format!(
            "  hub, accepting peer links on {leaf_addr}\n  linked peers: 1; trusted: laptop\n"
        )),
        "{status}"
    );

    // An agent on the hub, reached from the laptop.
    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn");
    hub.type_line("w", "echo ready-$((40+2))");
    hub.wait_line("w", "ready-42");
    hub.run(&["report", "idle", "--as", "w"]).ok("report");

    let o = laptop.run(&["list", "--host", "hub"]).ok("list --host");
    assert!(
        o.stdout
            .starts_with("w: idle (shell)\n  session: agent-w\n"),
        "{}",
        o.stdout
    );
    let o = laptop
        .run(&["status", "w@hub", "-v"])
        .ok("status name@host");
    assert!(o.stdout.starts_with("w@hub: idle\n"), "{}", o.stdout);
    let o = laptop
        .run(&["send", "w@hub", "; echo remote-$((40+2))"])
        .ok("send name@host");
    assert_eq!(o.stdout, "Sent to w@hub (it was idle).\n");
    let screen = hub.wait_line("w", "remote-42");
    assert!(
        screen.contains("[from a person on laptop] ; echo remote-$((40+2))"),
        "{screen}"
    );
    let o = laptop
        .run(&["capture", "w@hub", "--lines", "20"])
        .ok("capture name@host");
    assert!(o.stdout.contains("remote-42"), "{}", o.stdout);

    // Status events, as the bus carries them.
    let mut events = hub.start("events", &["events", "--json"]);
    wait_for("events to subscribe", || {
        let s = events.stderr();
        let ok = s.contains("Watching status events");
        (s, ok)
    });
    hub.run(&["report", "processing", "running tests", "--as", "w"])
        .ok("report");
    let line = wait_for("the status event", || {
        let s = events.stdout();
        let ok = s.contains("\"processing\"");
        (s, ok)
    });
    let v: serde_json::Value = serde_json::from_str(line.lines().next().unwrap()).unwrap();
    assert_eq!(
        (
            &v["host"],
            &v["agent"],
            &v["status"],
            &v["event"],
            &v["detail"]
        ),
        (
            &"hub".into(),
            &"w".into(),
            &"processing".into(),
            &"report".into(),
            &"running tests".into()
        ),
        "{line}"
    );
    assert_eq!(
        events.stderr(),
        "Watching status events of every agent on host hub. Ctrl-C stops.\n"
    );
    let code = events.stop(libc::SIGINT);
    assert!(
        code == 0 || code == -libc::SIGINT,
        "events on SIGINT: {code}"
    );

    // attach to another host's agent runs directly over stream.sock with g3d --fd,
    // painting the remote screen and detaching cleanly on stdin EOF (no ssh).
    let o = laptop.run(&["attach", "w@hub"]);
    assert_eq!(o.code, 0, "{o:?}");
    assert!(
        o.stdout.contains("remote-42") && o.stderr.contains("[detached from agent-w]"),
        "expected remote stream repaint and clean detach: {o:?}"
    );

    for h in [&laptop, &hub] {
        let o = h.run(&["bus", "stop"]).ok("bus stop");
        assert_eq!(o.stdout, "Bus stopped\n");
        h.bus_started.set(false);
    }
    let o = hub.run(&["bus", "status"]).ok("bus status");
    assert!(
        o.stdout.starts_with("hub: bus not running\n"),
        "{}",
        o.stdout
    );
}

// A bus that fails as it starts is reported as soon as it exits, saying so,
// with what it printed: a peer-link port that is taken (agent-busd exits),
// and no agent-busd at all. Both exit within milliseconds, between two looks
// for the process: the shell back at its prompt says it ran (with a prompt
// that changes between commands, the wait's 5s grace would say it instead).
#[test]
fn e2e_bus_start_reports_a_failing_bus_at_once() {
    require_termd!();
    require_busd!();
    let h = Host::new("hub");
    bus_init(&h, None);
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = held.local_addr().unwrap().port();
    let start = std::time::Instant::now();
    let o = h.run(&["bus", "start", "--listen", &format!("127.0.0.1:{taken}")]);
    let took = start.elapsed();
    assert_eq!(o.code, 1, "{o:?}");
    assert!(
        o.stderr.starts_with(
            "Error: the bus exited in session rmux-bus without coming up; session output:\n"
        ),
        "{}",
        o.stderr
    );
    // (The screen wraps at 120 columns, so only the start of the reason.)
    assert!(
        o.stderr
            .contains("opening bus router: Can not create a new TLS listener"),
        "{}",
        o.stderr
    );
    assert!(!o.stderr.contains("still starting"), "{}", o.stderr);
    assert!(
        took < std::time::Duration::from_secs(4),
        "a taken port took {took:?} (the wait didn't see the shell back at its prompt, so it ran to its grace); what start said:\n{}",
        o.stderr
    );
    drop(held);

    let h = Host::new("hub");
    h.run(&["bus", "init"]).ok("bus init"); // no agent-busd beside it, nor on PATH
    let start = std::time::Instant::now();
    let o = h.run(&["bus", "start"]);
    let took = start.elapsed();
    assert_eq!(o.code, 1, "{o:?}");
    assert!(
        o.stderr.starts_with(
            "Error: the bus exited in session rmux-bus without coming up; session output:\n"
        ),
        "{}",
        o.stderr
    );
    assert!(o.stderr.contains("cannot find agent-busd"), "{}", o.stderr);
    assert!(
        took < std::time::Duration::from_secs(4),
        "no agent-busd took {took:?} (the wait didn't see the shell back at its prompt, so it ran to its grace); what start said:\n{}",
        o.stderr
    );
}

// The first launch of a newly installed agent-busd can take seconds (on
// macOS, signature checks): start waits it out, saying once that it's still
// starting, rather than giving up at 5s while the bus comes up after.
#[test]
fn e2e_bus_start_waits_out_a_slow_launch() {
    require_termd!();
    require_busd!();
    let h = Host::new("hub");
    h.run(&["bus", "init"]).ok("bus init");
    let busd = harness::busd_binary().unwrap();
    harness::write_script(
        &h.root.path().join("bin/agent-busd"),
        &format!("#!/bin/sh\nsleep 7\nexec '{}' \"$@\"\n", busd.display()),
    );
    let start = std::time::Instant::now();
    let o = h.run(&["bus", "start"]);
    h.bus_started.set(true);
    let took = start.elapsed();
    let o = o.ok("bus start");
    assert!(
        o.stdout
            .starts_with("Bus started in session \"rmux-bus\" ("),
        "{}",
        o.stdout
    );
    assert!(o.stderr.starts_with("still starting...\n"), "{}", o.stderr);
    assert_eq!(
        o.stderr.matches("still starting").count(),
        1,
        "{}",
        o.stderr
    );
    assert!(took >= std::time::Duration::from_secs(7), "{took:?}");
    let o = h.run(&["bus", "stop"]).ok("bus stop");
    assert_eq!(o.stdout, "Bus stopped\n");
    h.bus_started.set(false);
}

struct FakeWallControl {
    path: std::path::PathBuf,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl FakeWallControl {
    fn bind(dir: &std::path::Path, ns: &str) -> Self {
        let path = dir.join(format!("wall-{ns}.sock"));
        let _ = std::fs::remove_file(&path);
        let listener = std::os::unix::net::UnixListener::bind(&path).expect("bind wall control");
        listener.set_nonblocking(true).unwrap();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = std::sync::Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
                if let Ok((stream, _)) = listener.accept() {
                    drop(stream);
                } else {
                    std::thread::sleep(std::time::Duration::from_millis(15));
                }
            }
        });
        Self {
            path,
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for FakeWallControl {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

// Display discovery and command staging across two hosts with separate termd
// socket dirs: hub has no display; laptop has a custom wall namespace
// (wall-custom-wall.sock + unstaged user-shell) and a decoy wall-host daemon.
#[test]
fn e2e_stage_across_two_hosts() {
    require_termd!();
    require_busd!();
    let hub = Host::new_isolated_termd("hub");
    let laptop = Host::new_isolated_termd("laptop");
    link(&hub, &laptop);

    // Decoy background wall-host daemon + active custom-wall display + unstaged user-shell on laptop.
    agent_termd::testing::create_terminal_in_dir(laptop.termd_dir(), "wall-host", "bg-1")
        .expect("decoy wall-host");
    agent_termd::testing::create_terminal_in_dir(laptop.termd_dir(), "custom-wall", "user-shell")
        .expect("unstaged user-shell");
    let _wall_ctl = FakeWallControl::bind(laptop.termd_dir(), "custom-wall");
    let proj = laptop.root.path().join("home/proj");
    std::fs::create_dir_all(&proj).unwrap();

    // 1. Hub has no active display: refused with no_display rather than starting an unseen daemon.
    let o = hub.run(&["stage", "echo local", "--json"]);
    assert_eq!(o.code, 1, "{o:?}");
    assert_eq!(json(&o.stdout)["reason"], "no_display", "{}", o.stdout);
    assert!(
        o.stderr.contains("no active display on hub"),
        "{}",
        o.stderr
    );

    // 2. Laptop --list discovers custom-wall (active) and ignores the decoy wall-host daemon;
    //    explicit --ns wall-host is refused as disallowed_ns.
    let o = hub
        .run(&["stage", "--list", "--host", "laptop"])
        .ok("stage --list --host laptop");
    assert!(
        o.stdout
            .contains("* custom-wall  wall (glyph3d-native, viewed now, 1 terminal)")
            && !o.stdout.contains("wall-host"),
        "{}",
        o.stdout
    );
    let o = hub.run(&[
        "stage",
        "--host",
        "laptop",
        "--ns",
        "wall-host",
        "echo bad",
        "--json",
    ]);
    assert_eq!(o.code, 1, "{o:?}");
    assert_eq!(json(&o.stdout)["reason"], "disallowed_ns", "{}", o.stdout);

    // 3. Agent w on hub stages a command onto laptop's active display in ~/proj:
    //    opens stage-1, types without pressing Enter, and records RMUXAI_STAGED_BY=w@hub.
    hub.run(&["spawn", "w", "--backend", "shell"]).ok("spawn w");
    let o = hub
        .run_with(
            &[
                "stage",
                "--host",
                "laptop",
                "--cwd",
                "~/proj",
                "echo staged-$((6*7))",
            ],
            &[("AGENT_NAME", "w")],
            b"",
        )
        .ok("stage from w@hub");
    assert!(
        o.stdout.starts_with(
            "Staged in terminal \"stage-1\" in namespace \"custom-wall\" on laptop (wall, viewed now; waiting for Enter):\n"
        ) && o.stdout.contains("echo staged-$((6*7))")
            && !o.stdout.contains("staged-42"),
        "{}",
        o.stdout
    );
    let raw_screen =
        agent_termd::testing::capture_terminal_in_dir(laptop.termd_dir(), "custom-wall", "stage-1")
            .unwrap();
    assert!(
        raw_screen.contains("echo staged-$((6*7))") && !raw_screen.contains("staged-42"),
        "staged command must not execute before Enter:\n{raw_screen}"
    );

    let o = hub
        .run(&["stage", "--list", "--host", "laptop", "--json"])
        .ok("stage --list --json");
    let list_json = json(&o.stdout);
    assert_eq!(list_json["active_ns"], "custom-wall", "{list_json}");
    assert_eq!(list_json["terminals"][0]["id"], "stage-1", "{list_json}");
    assert_eq!(list_json["terminals"][0]["by"], "w@hub", "{list_json}");
    assert_eq!(
        list_json["terminals"][0]["cwd"],
        proj.to_string_lossy().as_ref(),
        "{list_json}"
    );

    // 4. Reusing --id stage-1 clears the unsubmitted draft with Ctrl-U and reports the replacement;
    //    when a person on laptop then presses Enter, only the replacement runs.
    let o = hub
        .run_with(
            &[
                "stage",
                "--id",
                "stage-1",
                "--host",
                "laptop",
                "echo replaced-$((20+22))",
            ],
            &[("AGENT_NAME", "w")],
            b"",
        )
        .ok("stage --id stage-1 reuse");
    assert!(
        o.stdout
            .contains("reused, replaced previous draft; waiting for Enter")
            && o.stdout.contains("echo replaced-$((20+22))")
            && !o.stdout.contains("replaced-42")
            && !o.stdout.contains("staged-42"),
        "{}",
        o.stdout
    );
    laptop
        .run(&["keys", "--terminal", "stage-1", "--ns", "custom-wall", ""])
        .ok("person presses Enter");
    let after_enter = wait_for("replaced-42 after Enter on laptop", || {
        let s = agent_termd::testing::capture_terminal_in_dir(
            laptop.termd_dir(),
            "custom-wall",
            "stage-1",
        )
        .unwrap_or_default();
        let ok = s.contains("replaced-42");
        (s, ok)
    });
    assert!(
        !after_enter.contains("staged-42"),
        "prior draft must have been cleared by Ctrl-U:\n{after_enter}"
    );

    // 5. Unstaged user-shell is refused by both --id and --close; stage-1 closes cleanly.
    let o = hub.run(&[
        "stage",
        "--id",
        "user-shell",
        "--ns",
        "custom-wall",
        "--host",
        "laptop",
        "echo nope",
        "--json",
    ]);
    assert_eq!(o.code, 1, "{o:?}");
    assert_eq!(json(&o.stdout)["reason"], "not_staged", "{}", o.stdout);

    let o = hub.run(&[
        "stage",
        "--close",
        "user-shell",
        "--host",
        "laptop",
        "--json",
    ]);
    assert_eq!(o.code, 1, "{o:?}");
    assert_eq!(json(&o.stdout)["reason"], "not_staged", "{}", o.stdout);

    let o = hub
        .run(&["stage", "--close", "stage-1", "--host", "laptop"])
        .ok("stage --close stage-1");
    assert_eq!(
        o.stdout,
        "Closed staged terminal \"stage-1\" in namespace \"custom-wall\" on laptop.\n"
    );
    let user_still_there = agent_termd::testing::capture_terminal_in_dir(
        laptop.termd_dir(),
        "custom-wall",
        "user-shell",
    );
    assert!(
        user_still_there.is_ok(),
        "unstaged user-shell must survive: {user_still_there:?}"
    );

    // 6. Narrowing laptop's --remote-ops to exclude stage refuses remote stage with unanswered.
    laptop
        .run(&["bus", "restart", "--remote-ops", "list"])
        .ok("bus restart --remote-ops list");
    wait_for("the laptop to link again after restart", || {
        let s = hub.run(&["bus", "status"]).stdout;
        let ok = s.contains("linked peers: 1;");
        (s, ok)
    });
    let o = hub.run(&["stage", "--list", "--host", "laptop", "--json"]);
    assert_eq!(o.code, 1, "{o:?}");
    assert_eq!(json(&o.stdout)["reason"], "unanswered", "{}", o.stdout);
    assert!(
        o.stderr.contains("--remote-ops leaves stage out"),
        "{}",
        o.stderr
    );
}
