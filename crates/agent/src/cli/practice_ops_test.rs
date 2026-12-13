//! Zero-sleep end-to-end integration tests for the Practice View slice,
//! local `control.sock` practice write ops (`practice_edit`, `practice_propose`,
//! `practice_proposal_answer`), `CHANGED_PRACTICE` delivery, remote scrubbing,
//! friction `--practice` rubbing counts, and `agent practice propose|proposals|answer`.

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use agent_bus::{ALL_OPS, HostVersionFunnel, HostVersionState, serve_rpc};
use agent_termd::{Ops, Session};
use agent_wire::{
    CAP_PRACTICE, ControlHelloData, ControlOp, ControlRequest, ControlResponse, KindedEvent,
    ManageView, ManageViewRequest, OP_PRACTICE_EDIT, OP_PRACTICE_PROPOSAL_ANSWER,
    OP_PRACTICE_PROPOSE, OP_VIEW, PracticeEditRequest, PracticeEditResponse,
    PracticeProposalAnswerRequest, PracticeProposalAnswerResponse, PracticeProposeRequest,
    PracticeProposeResponse, Slice,
};

use super::super::bus_control::{
    ControlServer, ControlServerConfig, DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES, control_socket_path,
};
use super::super::remote_ops::bus_handler_with_restart_and_version;
use super::super::root::run_words;
use super::super::testenv::{TestBus, TestEnv};

struct NoopTerm;
impl Ops for NoopTerm {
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
        Ok(false)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(String::new())
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(std::collections::HashMap::new())
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_practice_git_store(dir: &Path) {
    std::fs::create_dir_all(dir.join("rules")).unwrap();
    std::fs::create_dir_all(dir.join("hooks")).unwrap();
    std::fs::write(
        dir.join("practice.toml"),
        "schema_version = 1\nstore_id = \"test-fleet-practice\"\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("INDEX.md"),
        "# Index\n\n- `rules/10-work.md`\n- `rules/30-security.md`\n- `hooks/policies.toml`\n- `stop-by-pid`\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("rules/10-work.md"),
        "---\nid: work\ntitle: How to work\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\nsummary: Work discipline\n---\n\n# How to work\n\nBatch then review.\n",
    )
    .unwrap();
    // Include an OpenAI-shaped secret token inside rules/30-security.md to prove
    // remote reads scrub secrets on the serving host.
    let fake_token = format!("sk-{}", "a".repeat(32));
    std::fs::write(
        dir.join("rules/30-security.md"),
        format!(
            "---\nid: security\ntitle: Security\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 30\nsummary: Boundaries\n---\n\n# Security\n\nNever print {fake_token}.\n"
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("hooks/policies.toml"),
        "schema_version = 1\n\n[policies.stop-by-pid]\nenabled = true\naction = \"deny\"\nharnesses = [\"claude\", \"agy\"]\nkind = \"shell_deny_patterns\"\nsummary = \"Stop by PID only\"\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("CHANGELOG.md"),
        "# Changelog\n\n## v1 (2026-12-09)\n- **What:** initial\n- **Hypothesis:** works\n- **Measure:** friction count\n",
    )
    .unwrap();

    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test"]);
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "initial"]);
    git(dir, &["tag", agent_practice::view::BOUNDARY_BASELINE_TAG]);
}

struct SockClient {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    next_id: u64,
    events: Vec<KindedEvent>,
}

impl SockClient {
    fn connect(path: &Path) -> Self {
        let stream = UnixStream::connect(path).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let writer = stream.try_clone().unwrap();
        Self {
            reader: BufReader::new(stream),
            writer,
            next_id: 1,
            events: Vec::new(),
        }
    }

    fn call(&mut self, op: ControlOp) -> ControlResponse {
        let id = self.next_id;
        self.next_id += 1;
        let req = ControlRequest { id, op };
        let mut wire = serde_json::to_string(&req).unwrap();
        wire.push('\n');
        self.writer.write_all(wire.as_bytes()).unwrap();
        loop {
            let mut line = String::new();
            let n = self.reader.read_line(&mut line).unwrap();
            assert!(n > 0, "control.sock closed unexpectedly");
            let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
            if v.get("ev").is_some() {
                if let Ok(ce) = serde_json::from_value::<agent_wire::ControlEvent>(v) {
                    self.events.push(ce.event);
                }
                continue;
            }
            let resp: ControlResponse = serde_json::from_value(v).unwrap();
            if resp.id == id {
                return resp;
            }
        }
    }

    fn wait_for_changed_practice(&mut self) -> agent_wire::ChangedEvent {
        loop {
            if let Some(pos) = self.events.iter().position(|e| {
                matches!(e, KindedEvent::Changed(c) if c.what == agent_bus::CHANGED_PRACTICE)
            }) {
                let KindedEvent::Changed(c) = self.events.remove(pos) else {
                    unreachable!();
                };
                return c;
            }
            let mut line = String::new();
            let n = self.reader.read_line(&mut line).unwrap();
            assert!(n > 0, "control.sock closed while waiting for changed(practice)");
            let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
            if let Ok(ce) = serde_json::from_value::<agent_wire::ControlEvent>(v) {
                self.events.push(ce.event);
            }
        }
    }
}

#[test]
fn practice_view_slice_control_ops_remote_scrub_and_cli_round_trip() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = TestEnv::new();
    let mut vars = agent_termd::testing::EnvGuard::lock();
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");
    env.ctx.set_termd(Arc::new(NoopTerm) as Arc<dyn Ops>);
    env.change_cfg(|c| {
        c.host = "hub".into();
    });
    let cfg = env.ctx.cfg().clone();
    std::fs::create_dir_all(cfg.bus_dir()).unwrap();
    super::super::bus_identity::save_bus_settings(
        &env.ctx,
        &super::super::bus_identity::BusSettings {
            listen: "127.0.0.1:0".into(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            task_store: Some(true),
            non_agent_namespaces: None,
        },
    )
    .unwrap();
    let bus_dir = bus.dir.path().to_string_lossy().into_owned();
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir, "hub"));

    // Create and configure a real git-backed practice store and publish v1.
    let store_tmp = tempfile::tempdir().unwrap();
    let store_dir = store_tmp.path().join("practice-store");
    init_practice_git_store(&store_dir);
    let store_str = store_dir.to_string_lossy().into_owned();
    run_words(&mut env.ctx, &["practice", "set-source", &store_str]).unwrap();
    run_words(&mut env.ctx, &["practice", "publish"]).unwrap();

    // File one friction entry citing rules/10-work.md via `--practice`.
    run_words(
        &mut env.ctx,
        &[
            "friction",
            "add",
            "batch rule needs clearer note",
            "--kind",
            "docs",
            "--practice",
            "rules/10-work.md",
            "--no-command",
        ],
    )
    .unwrap();
    // Invalid practice path is refused cleanly.
    assert!(
        run_words(
            &mut env.ctx,
            &[
                "friction",
                "add",
                "bad path",
                "--practice",
                "rules/does-not-exist.md",
                "--no-command",
                "--new",
            ],
        )
        .is_err()
    );

    // Start real RpcServer + HostVersionFunnel + ControlServer on hub.
    let svc = Arc::clone(env.ctx.service().unwrap());
    let store = Arc::clone(env.ctx.store().unwrap());
    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver))).unwrap(),
    );
    let rpc = Arc::new(serve_rpc(&bus.conn, "hub", handler, ALL_OPS).unwrap());
    let _serves_tasks = bus
        .conn
        .declare_alive(&agent_bus::subject_serves("hub", agent_bus::OP_TASKS))
        .unwrap();
    let _ = bus.conn.flush();
    let funnel = HostVersionFunnel::start(&bus.conn, "hub", Arc::clone(&host_ver), None).unwrap();
    let control_path = control_socket_path(Path::new(&cfg.bus_dir()));
    let mut control = ControlServer::start_with_lock(
        &control_path,
        None,
        ControlServerConfig {
            own_host: "hub".into(),
            bus_dir: std::path::PathBuf::from(cfg.bus_dir()),
            default_termd_namespace: "agents".into(),
            stream_socket: String::new(),
            nc: bus.conn.clone(),
            rpc: Arc::clone(&rpc),
            host_ver,
            funnel_fanout: funnel.fanout(),
            store: Arc::clone(&store),
            service: Some(Arc::clone(&svc)),
            ctx_share: env.ctx.share().ok(),
            serves_tasks: true,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            sock_sndbuf: None,
        },
    )
    .unwrap();

    // 1. Hello advertises CAP_PRACTICE ("practice"), subscribe to events.
    let mut client = SockClient::connect(&control_path);
    let hello = client.call(ControlOp::Hello {
        client: "practice-test".into(),
    });
    assert!(hello.ok, "{}", hello.error);
    let hello_data: ControlHelloData = serde_json::from_str(hello.data.unwrap().get()).unwrap();
    assert!(
        hello_data.capabilities.iter().any(|c| c == CAP_PRACTICE),
        "missing CAP_PRACTICE: {:?}",
        hello_data.capabilities
    );
    let sub = client.call(ControlOp::EventsSubscribe { hosts: Vec::new() });
    assert!(sub.ok, "{}", sub.error);

    // 2. OP_VIEW with only: ["practice"] returns HostView.practice (editable: true)
    //    with items, blobs, open measure changelog, baseline, and friction rubbing.
    let view_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                manage: agent_manage::Request {
                    only: vec![Slice::Practice],
                    ..Default::default()
                },
                local: true,
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(view_resp.ok, "{}", view_resp.error);
    let mv: ManageView = serde_json::from_str(view_resp.data.unwrap().get()).unwrap();
    let pv = mv.hosts[0].practice.as_ref().expect("HostView.practice");
    assert_eq!(pv.store_id, "test-fleet-practice");
    assert!(pv.editable);
    assert_eq!(pv.published_ver, 1);
    assert!(pv.unpublished.is_empty());
    assert_eq!(pv.changelog.len(), 1);
    assert!(pv.changelog[0].measure_open);
    assert_eq!(pv.rubbing.len(), 1);
    assert_eq!(pv.rubbing[0].path, "rules/10-work.md");
    assert_eq!(pv.rubbing[0].open, 1);

    // 3. Remote caller view (`is_local_caller = false`) sets editable = false
    //    and scrubs secrets from file content!
    let remote_hv = super::super::manage::local_host_with_version_and_caller(
        &env.ctx,
        &agent_manage::Request {
            only: vec![Slice::Practice],
            ..Default::default()
        },
        None,
        false,
    )
    .unwrap();
    let remote_pv = remote_hv.practice.expect("remote HostView.practice");
    assert!(!remote_pv.editable);
    let sec_item = remote_pv
        .items
        .iter()
        .find(|i| i.path == "rules/30-security.md")
        .unwrap();
    assert!(
        !sec_item.content.contains(&format!("sk-{}", "a".repeat(32))),
        "secret leaked on remote practice read: {}",
        sec_item.content
    );
    assert!(
        remote_pv.items.iter().all(|i| !i.editable),
        "remote practice items must all be editable=false (Fable L4)"
    );

    // 4. OP_PRACTICE_PROPOSE with a unified diff patch emits CHANGED_PRACTICE.
    let patch = "--- a/rules/10-work.md\n+++ b/rules/10-work.md\n@@ -11,3 +11,3 @@\n # How to work\n \n-Batch then review.\n+Batch, then review once.\n";
    let prop_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSE.into(),
        payload: Some(
            serde_json::to_value(PracticeProposeRequest {
                path: "rules/10-work.md".into(),
                what: "Clarify batch review cadence".into(),
                why: "Spell out once-per-batch review".into(),
                patch: patch.into(),
                base_blob: String::new(),
            })
            .unwrap(),
        ),
    });
    assert!(prop_resp.ok, "{}", prop_resp.error);
    let prop_out: PracticeProposeResponse =
        serde_json::from_str(prop_resp.data.unwrap().get()).unwrap();
    assert_eq!(prop_out.id, 1);
    let ev = client.wait_for_changed_practice();
    assert_eq!(ev.id, "1");

    // 5. OP_PRACTICE_PROPOSAL_ANSWER comment + accept applies patch, commits via
    //    GitSource::writer, appends CHANGELOG stub, and emits CHANGED_PRACTICE.
    let cmt_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
        payload: Some(
            serde_json::to_value(PracticeProposalAnswerRequest {
                id: 1,
                action: "comment".into(),
                note: "looks solid".into(),
            })
            .unwrap(),
        ),
    });
    assert!(cmt_resp.ok, "{}", cmt_resp.error);
    let _ = client.wait_for_changed_practice();

    let acc_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
        payload: Some(
            serde_json::to_value(PracticeProposalAnswerRequest {
                id: 1,
                action: "accept".into(),
                note: "ship it".into(),
            })
            .unwrap(),
        ),
    });
    assert!(acc_resp.ok, "{}", acc_resp.error);
    let acc_out: PracticeProposalAnswerResponse =
        serde_json::from_str(acc_resp.data.unwrap().get()).unwrap();
    assert!(!acc_out.commit.is_empty());
    let _ = client.wait_for_changed_practice();

    // Verify view reflects new commit, unpublished list, and accepted proposal!
    let view_resp2 = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_VIEW.into(),
        payload: Some(
            serde_json::to_value(ManageViewRequest {
                manage: agent_manage::Request {
                    only: vec![Slice::Practice],
                    ..Default::default()
                },
                local: true,
                ..Default::default()
            })
            .unwrap(),
        ),
    });
    assert!(view_resp2.ok, "{}", view_resp2.error);
    let mv2: ManageView = serde_json::from_str(view_resp2.data.unwrap().get()).unwrap();
    let pv2 = mv2.hosts[0].practice.as_ref().unwrap();
    assert_eq!(pv2.head, acc_out.commit);
    assert_eq!(pv2.unpublished.len(), 1);
    assert_eq!(pv2.proposals.len(), 1);
    assert_eq!(pv2.proposals[0].status, "accepted");
    assert_eq!(pv2.proposals[0].commit, acc_out.commit);

    // 6. OP_PRACTICE_EDIT directly edits rules/30-security.md and flags boundary.
    let sec_blob = pv2
        .items
        .iter()
        .find(|i| i.path == "rules/30-security.md")
        .unwrap()
        .blob
        .clone();
    let sec_content = pv2
        .items
        .iter()
        .find(|i| i.path == "rules/30-security.md")
        .unwrap()
        .content
        .clone();
    let edit_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_EDIT.into(),
        payload: Some(
            serde_json::to_value(PracticeEditRequest {
                path: "rules/30-security.md".into(),
                content: sec_content.replace("Never print", "Never log or print"),
                why: "tighten phrasing".into(),
                base_blob: sec_blob.clone(),
                proposal: 0,
            })
            .unwrap(),
        ),
    });
    assert!(edit_resp.ok, "{}", edit_resp.error);
    let edit_out: PracticeEditResponse =
        serde_json::from_str(edit_resp.data.unwrap().get()).unwrap();
    assert!(edit_out.loosens_boundary_candidate);
    let _ = client.wait_for_changed_practice();

    // Stale base_blob returns conflict:
    let stale_resp = client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_EDIT.into(),
        payload: Some(
            serde_json::to_value(PracticeEditRequest {
                path: "rules/30-security.md".into(),
                content: sec_content,
                why: "stale edit".into(),
                base_blob: sec_blob,
                proposal: 0,
            })
            .unwrap(),
        ),
    });
    assert!(!stale_resp.ok);
    assert!(
        stale_resp.error.starts_with("conflict:"),
        "{}",
        stale_resp.error
    );

    // 7. CLI `agent practice propose` + `agent practice proposals` (including ANSI
    //    sanitization & non-positive --show refusal) + agent caller refusal.
    run_words(
        &mut env.ctx,
        &[
            "practice",
            "propose",
            "rules/10-work.md",
            "--what",
            "CLI \x1b[31mred\x1b[0m proposal",
            "--why",
            "CLI \x1b[32mgreen\x1b[0m why",
        ],
    )
    .unwrap();
    run_words(&mut env.ctx, &["practice", "proposals", "--all", "--json"]).unwrap();
    let _ = env.take_out();
    run_words(&mut env.ctx, &["practice", "proposals"]).unwrap();
    let list_out = env.take_out();
    assert!(
        !list_out.contains('\x1b'),
        "proposals list leaked ANSI escape: {list_out:?}"
    );
    run_words(&mut env.ctx, &["practice", "proposals", "--show", "2"]).unwrap();
    let show_out = env.take_out();
    assert!(
        !show_out.contains('\x1b'),
        "proposals --show leaked ANSI escape: {show_out:?}"
    );
    for bad_id in ["0", "-5"] {
        let err = run_words(&mut env.ctx, &["practice", "proposals", "--show", bad_id])
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("invalid practice proposal id"),
            "expected invalid id error for --show {bad_id}, got: {err:#}"
        );
    }

    // Simulate an agent caller trying to accept proposal #2 -> refused with `agent-caller:`.
    vars.set("AGENT_NAME", "worker");
    let agent_err = run_words(&mut env.ctx, &["practice", "answer", "2", "accept"]).unwrap_err();
    assert!(
        format!("{agent_err:#}").starts_with("agent-caller:"),
        "{agent_err:#}"
    );
    vars.remove("AGENT_NAME");

    control.stop();
    rpc.stop();
    funnel.stop();
}

/// Mock `Ops` that maps a configured PID to a session name so
/// `SO_PEERCRED` -> `proc_ancestors` -> `AgentService::caller_agent` resolves
/// the connecting process as an agent ancestor with zero env markers set.
struct PanePidTerm {
    panes: std::collections::HashMap<i32, String>,
}

impl Ops for PanePidTerm {
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        unreachable!()
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        unreachable!()
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        unreachable!()
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        unreachable!()
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(false)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<Session>> {
        Ok(Vec::new())
    }
    fn send_keys(&self, _: &str, _: &str) -> anyhow::Result<()> {
        unreachable!()
    }
    fn paste_text(&self, _: &str, _: &str) -> anyhow::Result<()> {
        unreachable!()
    }
    fn send_special_key(&self, _: &str, _: &str) -> anyhow::Result<()> {
        unreachable!()
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        unreachable!()
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        unreachable!()
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        Ok(self.panes.clone())
    }
}

#[test]
fn control_sock_peer_caller_enforces_agent_ancestor_refusal_and_person_allow() {
    let Some(bus) = TestBus::start_as("hub") else {
        return;
    };
    let mut env = TestEnv::new();
    let mut vars = agent_termd::testing::EnvGuard::lock();
    // Explicitly clear all agent env vars so ONLY `SO_PEERCRED` + `proc_ancestors`
    // + `AgentService::caller_agent` can identify the agent ancestor!
    vars.remove("AGENT_NAME");
    vars.remove("AI_AGENT");
    vars.remove("CLAUDECODE");

    let my_pid = std::process::id() as i32;
    let mut panes = std::collections::HashMap::new();
    panes.insert(my_pid, "agent-helper-1".to_string());
    env.ctx
        .set_termd(Arc::new(PanePidTerm { panes }) as Arc<dyn Ops>);
    env.change_cfg(|c| {
        c.host = "hub".into();
    });
    let cfg = env.ctx.cfg().clone();
    std::fs::create_dir_all(cfg.bus_dir()).unwrap();
    let bus_dir = bus.dir.path().to_string_lossy().into_owned();
    env.ctx
        .set_bus_connect(move || agent_bus::connect_local(&bus_dir, "hub"));

    // Register `helper-1` in the store bound to session `agent-helper-1`.
    env.ctx
        .store()
        .unwrap()
        .create_agent(&agent_store::Agent {
            name: "helper-1".into(),
            session_name: "agent-helper-1".into(),
            backend: "claude".into(),
            ..Default::default()
        })
        .unwrap();

    // Configure git practice store.
    let store_tmp = tempfile::tempdir().unwrap();
    let store_dir = store_tmp.path().join("practice-store");
    init_practice_git_store(&store_dir);
    let store_str = store_dir.to_string_lossy().into_owned();
    run_words(&mut env.ctx, &["practice", "set-source", &store_str]).unwrap();

    let svc = Arc::clone(env.ctx.service().unwrap());
    let store = Arc::clone(env.ctx.store().unwrap());
    let host_ver = Arc::new(HostVersionState::new());
    let handler = Arc::new(
        bus_handler_with_restart_and_version(&env.ctx, None, Some(Arc::clone(&host_ver))).unwrap(),
    );
    let rpc = Arc::new(serve_rpc(&bus.conn, "hub", handler, ALL_OPS).unwrap());
    let funnel = HostVersionFunnel::start(&bus.conn, "hub", Arc::clone(&host_ver), None).unwrap();
    let sock_path = control_socket_path(Path::new(&cfg.bus_dir()));
    let mut control = ControlServer::start_with_lock(
        &sock_path,
        None,
        ControlServerConfig {
            own_host: "hub".into(),
            bus_dir: std::path::PathBuf::from(cfg.bus_dir()),
            default_termd_namespace: "agents".into(),
            stream_socket: String::new(),
            nc: bus.conn.clone(),
            rpc: Arc::clone(&rpc),
            host_ver,
            funnel_fanout: funnel.fanout(),
            store: Arc::clone(&store),
            service: Some(Arc::clone(&svc)),
            ctx_share: env.ctx.share().ok(),
            serves_tasks: true,
            max_event_out_bytes: DEFAULT_MAX_CONTROL_EVENT_OUT_BYTES,
            sock_sndbuf: None,
        },
    )
    .unwrap();

    // 1. Connecting while our PID is an ancestor of agent `helper-1`:
    //    - `OP_VIEW` and `OP_MANAGE` report `editable: false` on both the view
    //      and every item (per-connection caller identity).
    //    - `practice_propose` succeeds and attributes to `helper-1@hub` (NOT `person@hub`).
    //    - `practice_edit`, `accept`, and `decline` are all refused with `agent-caller:`.
    let view_practice = |client: &mut SockClient| -> agent_wire::PracticeView {
        let resp = client.call(ControlOp::Rpc {
            target: "hub".into(),
            rpc: OP_VIEW.into(),
            payload: Some(
                serde_json::to_value(ManageViewRequest {
                    manage: agent_manage::Request {
                        only: vec![Slice::Practice],
                        ..Default::default()
                    },
                    local: true,
                    ..Default::default()
                })
                .unwrap(),
            ),
        });
        assert!(resp.ok, "{}", resp.error);
        let mv: ManageView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        mv.hosts[0]
            .practice
            .clone()
            .expect("OP_VIEW HostView.practice")
    };
    let manage_practice = |client: &mut SockClient| -> agent_wire::PracticeView {
        let resp = client.call(ControlOp::Rpc {
            target: "hub".into(),
            rpc: agent_bus::OP_MANAGE.into(),
            payload: Some(
                serde_json::to_value(agent_manage::Request {
                    only: vec![Slice::Practice],
                    ..Default::default()
                })
                .unwrap(),
            ),
        });
        assert!(resp.ok, "{}", resp.error);
        let hv: agent_wire::HostView = serde_json::from_str(resp.data.unwrap().get()).unwrap();
        hv.practice.expect("OP_MANAGE HostView.practice")
    };

    let mut agent_client = SockClient::connect(&sock_path);
    for pv in [
        view_practice(&mut agent_client),
        manage_practice(&mut agent_client),
    ] {
        assert!(!pv.editable, "agent caller must see editable:false");
        assert!(
            pv.items.iter().all(|i| !i.editable),
            "agent caller must see item.editable:false for every item"
        );
    }
    let prop_resp = agent_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSE.into(),
        payload: Some(
            serde_json::to_value(PracticeProposeRequest {
                path: "rules/10-work.md".into(),
                what: "From agent ancestor".into(),
                why: "Proves peer PID attribution".into(),
                patch: String::new(),
                base_blob: String::new(),
            })
            .unwrap(),
        ),
    });
    assert!(prop_resp.ok, "{}", prop_resp.error);
    let prop_out: PracticeProposeResponse =
        serde_json::from_str(prop_resp.data.unwrap().get()).unwrap();
    let stored = env
        .ctx
        .store()
        .unwrap()
        .get_practice_proposal(prop_out.id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.proposed_by, "helper-1@hub");

    let edit_err = agent_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_EDIT.into(),
        payload: Some(
            serde_json::to_value(PracticeEditRequest {
                path: "rules/10-work.md".into(),
                content: "edited".into(),
                why: "agent should fail".into(),
                base_blob: "deadbeef".into(),
                proposal: 0,
            })
            .unwrap(),
        ),
    });
    assert!(!edit_err.ok);
    assert!(
        edit_err.error.starts_with("agent-caller:"),
        "{}",
        edit_err.error
    );

    for action in ["accept", "decline"] {
        let ans_err = agent_client.call(ControlOp::Rpc {
            target: "hub".into(),
            rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
            payload: Some(
                serde_json::to_value(PracticeProposalAnswerRequest {
                    id: prop_out.id,
                    action: action.into(),
                    note: "nope".into(),
                })
                .unwrap(),
            ),
        });
        assert!(!ans_err.ok);
        assert!(
            ans_err.error.starts_with("agent-caller:"),
            "{action}: {}",
            ans_err.error
        );
    }

    // 2. Remove the agent record so a new connection from this plain process
    //    resolves as `PeerCaller::Person` -> `editable: true` and `decline` succeeds!
    env.ctx.store().unwrap().delete_agent("helper-1").unwrap();
    let mut person_client = SockClient::connect(&sock_path);
    for pv in [
        view_practice(&mut person_client),
        manage_practice(&mut person_client),
    ] {
        assert!(pv.editable, "person caller must see editable:true");
        assert!(
            pv.items.iter().any(|i| i.editable),
            "person caller must see editable items"
        );
    }
    let decl_ok = person_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
        payload: Some(
            serde_json::to_value(PracticeProposalAnswerRequest {
                id: prop_out.id,
                action: "decline".into(),
                note: "person declined".into(),
            })
            .unwrap(),
        ),
    });
    assert!(decl_ok.ok, "{}", decl_ok.error);

    // 3. N2: Person-started Claude session (`CLAUDECODE=1`, no `AGENT_NAME`, no agent
    //    record) sees `editable: false`, may propose, comment, and withdraw attributed
    //    to `claude-session@hub`, while `practice_edit`, `accept`, and `decline` still
    //    fail with `agent-caller:`.
    vars.set("CLAUDECODE", "1");
    let mut claude_client = SockClient::connect(&sock_path);
    for claude_pv in [
        view_practice(&mut claude_client),
        manage_practice(&mut claude_client),
    ] {
        assert!(
            !claude_pv.editable,
            "AI session caller must see editable:false"
        );
        assert!(claude_pv.items.iter().all(|i| !i.editable));
    }
    let claude_prop = claude_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSE.into(),
        payload: Some(
            serde_json::to_value(PracticeProposeRequest {
                path: "rules/10-work.md".into(),
                what: "From person-started Claude session".into(),
                why: "Allowed for propose/comment/withdraw".into(),
                patch: String::new(),
                base_blob: String::new(),
            })
            .unwrap(),
        ),
    });
    assert!(claude_prop.ok, "{}", claude_prop.error);
    let claude_prop_out: PracticeProposeResponse =
        serde_json::from_str(claude_prop.data.unwrap().get()).unwrap();
    let stored_claude = env
        .ctx
        .store()
        .unwrap()
        .get_practice_proposal(claude_prop_out.id)
        .unwrap()
        .unwrap();
    assert_eq!(stored_claude.proposed_by, "claude-session@hub");

    let claude_cmt = claude_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
        payload: Some(
            serde_json::to_value(PracticeProposalAnswerRequest {
                id: claude_prop_out.id,
                action: "comment".into(),
                note: "clarifying note".into(),
            })
            .unwrap(),
        ),
    });
    assert!(claude_cmt.ok, "{}", claude_cmt.error);

    for refused_op in ["accept", "decline"] {
        let err = claude_client.call(ControlOp::Rpc {
            target: "hub".into(),
            rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
            payload: Some(
                serde_json::to_value(PracticeProposalAnswerRequest {
                    id: claude_prop_out.id,
                    action: refused_op.into(),
                    note: "must refuse".into(),
                })
                .unwrap(),
            ),
        });
        assert!(!err.ok);
        assert!(
            err.error.starts_with("agent-caller:"),
            "CLAUDECODE {refused_op}: {}",
            err.error
        );
    }
    let claude_edit_err = claude_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_EDIT.into(),
        payload: Some(
            serde_json::to_value(PracticeEditRequest {
                path: "rules/10-work.md".into(),
                content: "edited".into(),
                why: "must refuse".into(),
                base_blob: "deadbeef".into(),
                proposal: 0,
            })
            .unwrap(),
        ),
    });
    assert!(!claude_edit_err.ok);
    assert!(
        claude_edit_err.error.starts_with("agent-caller:"),
        "{}",
        claude_edit_err.error
    );

    let claude_withdraw = claude_client.call(ControlOp::Rpc {
        target: "hub".into(),
        rpc: OP_PRACTICE_PROPOSAL_ANSWER.into(),
        payload: Some(
            serde_json::to_value(PracticeProposalAnswerRequest {
                id: claude_prop_out.id,
                action: "withdraw".into(),
                note: "withdrawn by claude-session".into(),
            })
            .unwrap(),
        ),
    });
    assert!(claude_withdraw.ok, "{}", claude_withdraw.error);
    vars.remove("CLAUDECODE");

    control.stop();
    rpc.stop();
    funnel.stop();
}
