//! Tests for `agent friction` over schema-v3 `OP_TASKS` and the local outbox.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use agent_bus::{
    OutboxAction, TaskDetail, TaskItem, TaskKind, TaskNoteKind, TaskOutcome, TaskState,
};
use agent_store::task_items::{NewTaskItem, TaskItemFilter};
use agent_store::{CommandRecord, LegacyImportInput, Time};
use agent_termd::testing::EnvGuard;
use chrono::TimeDelta;

use super::friction_similar::{SIMILAR_MIN_SCORE, summary_similarity, summary_words};
use super::*;
use crate::cli::bus_identity::{BusSettings, save_bus_settings};
use crate::cli::exit::exit_code;
use crate::cli::root::execute_ctx;
use crate::cli::testenv::{NoTerm, TestEnv, test_config};

/// A CLI host configured as either a local hub task store or an offline leaf.
pub struct Host {
    pub env: TestEnv,
}

impl Host {
    /// Local hub host (task store enabled in saved bus settings, bus down).
    pub fn new(host: &str) -> Host {
        Self::with_mode(host, true)
    }

    /// Offline leaf host (does not hold task store, bus down -> unreachable).
    pub fn leaf(host: &str) -> Host {
        Self::with_mode(host, false)
    }

    fn with_mode(host: &str, holds_task_store: bool) -> Host {
        let mut env = TestEnv::new();
        let mut cfg = test_config(env.dir.path());
        cfg.host = host.to_string();
        env.cfg = cfg.clone();
        let store = Arc::clone(env.ctx.store().expect("the test store"));
        let mut ctx = Ctx::new(env.out.writer(), env.err.writer());
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_cfg(cfg);
        ctx.set_store(store);
        ctx.set_termd(Arc::new(NoTerm));
        ctx.set_caller_chain(|| Ok(Vec::new()));
        ctx.set_bus_connect(|| Err(anyhow::Error::new(agent_bus::ErrNoBus)));
        env.ctx = ctx;

        if holds_task_store {
            std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
            save_bus_settings(
                &env.ctx,
                &BusSettings {
                    listen: "127.0.0.1:7422".into(),
                    remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                        .iter()
                        .map(|s| s.to_string())
                        .collect(),
                    task_store: None,
                    non_agent_namespaces: None,
                },
            )
            .unwrap();
        }
        Host { env }
    }

    pub fn on(&mut self, args: &[&str]) -> (String, anyhow::Result<()>) {
        self.env.out.clear();
        self.env.ctx.hinted.store(false, Ordering::Relaxed);
        let argv: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let res = execute_ctx(&mut self.env.ctx, &argv);
        (self.env.take_out(), res)
    }

    pub fn must(&mut self, args: &[&str]) -> String {
        let (out, res) = self.on(args);
        if let Err(e) = res {
            panic!("on {}: agent {}: {e:#}", self.env.cfg.host, args.join(" "));
        }
        out
    }

    pub fn err(&mut self, args: &[&str]) -> String {
        match self.on(args).1 {
            Ok(()) => panic!("agent {}: no error", args.join(" ")),
            Err(e) => format!("{e:#}"),
        }
    }

    pub fn stderr(&self) -> String {
        self.env.err.contents()
    }
}

/// Holds the environment lock with AGENT_NAME set to `name` (`""` unsets it)
/// and clears `CLAUDECODE` / `AI_AGENT` for hermeticity.
pub fn agent_name(name: &str) -> EnvGuard {
    crate::cli::testenv::isolate();
    let mut g = EnvGuard::lock();
    g.set("AGENT_NAME", name);
    g.set("CLAUDECODE", "");
    g.set("AI_AGENT", "");
    g
}

fn log_failure(h: &Host, agent: &str, args: &[&str]) {
    let cwd = if agent.is_empty() {
        agent_base::gostd::os::getwd().unwrap()
    } else {
        h.env.dir.path().join("elsewhere").display().to_string()
    };
    h.env
        .store()
        .log_command(&mut CommandRecord {
            started_at: Time::now(),
            agent: agent.to_string(),
            cwd,
            args: args.iter().map(|s| s.to_string()).collect(),
            exit_code: 1,
            error: "it failed".to_string(),
            ..Default::default()
        })
        .unwrap();
}

#[test]
fn summary_similarity_with_help() {
    let score = summary_similarity(
        &summary_words("help for wait is confusing"),
        &summary_words("help for send is confusing"),
    );
    assert!(score < SIMILAR_MIN_SCORE, "score {score}");
}

#[test]
fn parse_friction_id_cases() {
    let _env = agent_name("");
    let h = Host::new("workstation");
    let bus_dir_str = h.env.ctx.cfg().bus_dir();
    let bus_dir = bus_dir_str.as_str();

    // Bare number and #number always map to friction:<this host>#<n>, never tN.
    let p = parse_friction_id_with_host(bus_dir, "workstation", "150").unwrap();
    assert_eq!(p.wire_id, "friction:workstation#150");
    assert_eq!(p.legacy_friction, Some(("workstation".into(), 150)));

    let p = parse_friction_id_with_host(bus_dir, "workstation", "#42").unwrap();
    assert_eq!(p.wire_id, "friction:workstation#42");
    assert_eq!(p.legacy_friction, Some(("workstation".into(), 42)));

    // Remote legacy N@HOST and #N@HOST.
    let p = parse_friction_id_with_host(bus_dir, "workstation", "13@laptop-2").unwrap();
    assert_eq!(p.wire_id, "friction:laptop-2#13");
    assert_eq!(p.legacy_friction, Some(("laptop-2".into(), 13)));

    let p = parse_friction_id_with_host(bus_dir, "workstation", "#2@laptop-2").unwrap();
    assert_eq!(p.wire_id, "friction:laptop-2#2");
    assert_eq!(p.legacy_friction, Some(("laptop-2".into(), 2)));

    // This host in any case canonicalizes to local_host.
    let p = parse_friction_id_with_host(bus_dir, "workstation", "1@WORKSTATION").unwrap();
    assert_eq!(p.wire_id, "friction:workstation#1");
    assert_eq!(p.legacy_friction, Some(("workstation".into(), 1)));

    // Short and canonical task report ids pass straight through.
    let p = parse_friction_id_with_host(bus_dir, "workstation", "t301").unwrap();
    assert_eq!(p.wire_id, "t301");
    assert_eq!(p.legacy_friction, None);

    let p = parse_friction_id_with_host(bus_dir, "workstation", "workstation-t301").unwrap();
    assert_eq!(p.wire_id, "workstation-t301");
    assert_eq!(p.legacy_friction, None);

    // Explicit legacy ref.
    let p = parse_friction_id_with_host(bus_dir, "workstation", "friction:laptop-2#9").unwrap();
    assert_eq!(p.wire_id, "friction:laptop-2#9");
    assert_eq!(p.legacy_friction, Some(("laptop-2".into(), 9)));

    // Invalid host in N@HOST (moved from friction_links_test).
    let err = format!(
        "{:#}",
        parse_friction_id_with_host(bus_dir, "workstation", "1@h.1").unwrap_err()
    );
    assert!(err.contains("invalid host name"), "{err}");

    // Bad ids rejected cleanly.
    for bad in ["", "twelve", "0", "#0", "-1", "t0", "t01", "0@laptop-2"] {
        assert!(
            parse_friction_id_with_host(bus_dir, "workstation", bad).is_err(),
            "expected {bad:?} to be rejected"
        );
    }
}

#[test]
fn friction_add_over_hub_and_similarity_exit_3() {
    let _env = agent_name("lead");
    let mut h = Host::new("local");

    let out = h.must(&[
        "friction",
        "add",
        "wait --timeout doesn't say what status it last saw",
        "--kind",
        "error",
        "--detail",
        " more ",
    ]);
    assert_eq!(out, "Filed report local-t1 (error).\n");

    let row = h.env.store().get_task_item("local-t1").unwrap().unwrap();
    assert_eq!(row.kind, "report");
    assert_eq!(row.source, "rmuxai");
    assert_eq!(row.origin_host, "local");
    assert_eq!(row.created_by, "lead@local");
    assert_eq!(row.state, "open");
    assert_eq!(parse_report_body(&row.body), (Some("error"), None, "more"));
    assert!(row.error_signature.is_empty());

    // Similar open report exits 3 without filing.
    let (out, res) = h.on(&[
        "friction",
        "add",
        "wait timeout doesn't say the last status it saw",
    ]);
    let err = res.expect_err("a similar summary was filed");
    let msg = format!("{err:#}");
    assert_eq!(exit_code(&err), FRICTION_SIMILAR_EXIT_CODE, "{msg}");
    assert!(
        msg.contains("agent friction +1 local-t1") && msg.contains("--new"),
        "{msg}"
    );
    assert!(
        out.contains("local-t1 error wait --timeout"),
        "printed {out:?}"
    );

    // --new overrides similarity refusal.
    let out = h.must(&[
        "friction",
        "add",
        "wait timeout doesn't say the last status it saw",
        "--new",
    ]);
    assert_eq!(out, "Filed report local-t2 (other).\n");

    // All newer kinds are accepted.
    for kind in ["brief", "handover", "skill"] {
        let summary = format!("a {kind} report, number {kind}");
        let out = h.must(&["friction", "add", &summary, "--kind", kind, "--new"]);
        assert!(out.ends_with(&format!("({kind}).\n")), "{out}");
    }

    for args in [
        &["friction", "add", "  "][..],
        &["friction", "add", "two\nlines"],
        &["friction", "add", "x", "--kind", "nope"],
        &[
            "friction",
            "add",
            "x",
            "--detail",
            "a",
            "--detail-file",
            "b",
        ],
    ] {
        h.err(args);
    }
    let items = h
        .env
        .store()
        .list_task_items(&TaskItemFilter {
            kind: "report".into(),
            all: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(items.len(), 5, "refused adds filed entries");
    assert_eq!(
        h.err(&["friction", "add", "x", "--kind", "skil"]),
        r#"unknown kind "skil"; did you mean skill? (want other, help, error, missing, bug, docs, brief, handover, skill)"#
    );
}

/// A fake index server at `sock`: answers one search with these hits (id,
/// corpus, title, seed) and hands back the request it got.
fn fake_index_server(
    sock: std::path::PathBuf,
    hits: Vec<(&'static str, &'static str, &'static str, &'static str)>,
) -> std::thread::JoinHandle<agent_index::pg::serve::Request> {
    use std::io::{BufRead, Write};
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    std::thread::spawn(move || {
        let (conn, _) = listener.accept().unwrap();
        let mut line = String::new();
        std::io::BufReader::new(&conn).read_line(&mut line).unwrap();
        let req: agent_index::pg::serve::Request = serde_json::from_str(&line).unwrap();
        let mut result = agent_index::remote::empty_result(&req.query);
        result.hits = hits
            .into_iter()
            .map(|(id, corpus, title, seed)| agent_index::query::Hit {
                id: id.into(),
                corpus: corpus.into(),
                title: title.into(),
                summary: seed.into(),
                ..Default::default()
            })
            .collect();
        let resp = agent_index::pg::serve::Response {
            result: Some(result),
            limit: req.limit,
            ..Default::default()
        };
        let mut out = serde_json::to_vec(&resp).unwrap();
        out.push(b'\n');
        (&conn).write_all(&out).unwrap();
        req
    })
}

/// Intake: `friction add` prints up to three work items from this host's
/// index under "Seen before:" (the one just filed, and other corpora, left
/// out), searching by the summary and the attached error; with no index
/// here it says so in one line on stderr and files as before; `--json` and
/// `-q` leave it out.
#[test]
fn friction_add_prints_seen_before_from_the_index() {
    let _env = agent_name("lead");
    let mut h = Host::new("local");

    // No index on this host: one line on stderr, the same output and exit.
    let out = h.must(&["friction", "add", "wombat flag ignored", "--kind", "bug"]);
    assert_eq!(out, "Filed report local-t1 (bug).\n");
    assert!(
        h.stderr()
            .contains("Seen before: not searched (no index server on this host)."),
        "{}",
        h.stderr()
    );

    // A fake index server at this host's socket.
    let sock = agent_index::pg::serve::default_socket(&agent_index::path_beside(
        &h.env.ctx.cfg().database_path,
    ));
    let server = fake_index_server(
        sock.clone(),
        vec![
            (
                "work:local-t2",
                "work",
                "[OPEN:report] local-t2 (rmuxai): wombat flag still ignored",
                "Problem: wombat flag still ignored.",
            ),
            (
                "work:hub-t7",
                "work",
                "[DONE:commit] hub-t7 (rmuxai): read the wombat flag",
                "Problem: read the wombat flag. Fix: deliver reads it now (0123456789ab)",
            ),
            ("alpha:src/deliver.rs", "code", "deliver.rs", "Delivery."),
            (
                "work:local-t1",
                "work",
                "[OPEN:report] local-t1 (rmuxai): wombat flag ignored",
                "Problem: wombat flag ignored.",
            ),
        ],
    );
    let out = h.must(&["friction", "add", "wombat flag still ignored", "--new"]);
    let req = server.join().unwrap();
    assert_eq!(req.corpus, "work");
    assert_eq!(req.query, "wombat flag still ignored");
    assert_eq!(
        out,
        "Filed report local-t2 (other).\nSeen before:\n  hub-t7 [DONE:commit] Problem: read the wombat flag. Fix: deliver reads it now (0123456789ab)\n  local-t1 [OPEN:report] Problem: wombat flag ignored.\n"
    );

    // --json and -q: nothing searched (the server would answer only once,
    // and a second search would say so on stderr).
    std::fs::remove_file(&sock).unwrap();
    let before = h.stderr();
    let out = h.must(&["friction", "add", "a json report", "--new", "--json"]);
    assert!(!out.contains("Seen before"), "{out}");
    let out = h.must(&["-q", "friction", "add", "a quiet report", "--new"]);
    assert_eq!(out, "Filed report local-t4 (other).\n");
    assert_eq!(h.stderr(), before, "nothing on stderr either");
}

#[test]
fn friction_add_kind_help_lists_the_kinds() {
    let cmd = <FrictionAddArgs as clap::Args>::augment_args(clap::Command::new("add"));
    let kind = cmd
        .get_arguments()
        .find(|a| a.get_id() == "kind")
        .expect("a --kind flag");
    assert_eq!(
        kind.get_help().map(|h| h.to_string()),
        Some(format!("Kind: {}", FRICTION_KINDS.join(", ")))
    );
}

#[test]
fn friction_attaches_last_failed_command_into_error_signature() {
    let mut env = agent_name("lead");
    let mut h = Host::new("local");
    log_failure(&h, "lead", &["wait", "helper", "--for", "idel"]);
    log_failure(&h, "other", &["send", "x", "hi"]);
    log_failure(&h, "lead", &["friction", "add", "something"]);

    let out = h.must(&["friction", "add", "wait --for takes no typos"]);
    assert_eq!(
        out,
        "Filed report local-t1 (other), with your failed command from just now: agent wait helper --for idel (exit 1).\n"
    );
    let row = h.env.store().get_task_item("local-t1").unwrap().unwrap();
    let attached = parse_attached_command(&row.error_signature).expect("attached command JSON");
    assert_eq!(attached.args.join(" "), "wait helper --for idel");
    assert_eq!(attached.error, "it failed");

    let out = h.must(&["friction", "+1", "local-t1", "--no-command"]);
    assert_eq!(out, "Voted on report local-t1 (now +1).\n");

    // Person's failures attach from the same cwd only.
    env.set("AGENT_NAME", "");
    let out = h.must(&["friction", "+1", "local-t1", "me too"]);
    assert_eq!(out, "Voted on report local-t1 (now +2).\n");

    log_failure(&h, "", &["list", "--host", "nowhere"]);
    let out = h.must(&["friction", "+1", "local-t1"]);
    assert!(
        out.contains("agent list --host nowhere (exit 1)"),
        "person's +1 printed {out:?}"
    );

    // Show renders attached command and votes.
    let shown = h.must(&["friction", "show", "local-t1"]);
    assert!(
        shown.contains("Command: agent wait helper --for idel"),
        "{shown}"
    );
    assert!(shown.contains("+3 (v1)"), "{shown}");
    assert!(shown.contains("Votes:\n"), "{shown}");
    assert!(shown.contains("me too"), "{shown}");
    assert!(shown.contains("agent list --host nowhere"), "{shown}");

    let detail: TaskDetail =
        serde_json::from_str(&h.must(&["friction", "show", "local-t1", "--json"])).unwrap();
    let vote_notes: Vec<_> = detail
        .notes
        .iter()
        .filter(|n| n.kind == TaskNoteKind::Vote)
        .collect();
    assert_eq!(vote_notes.len(), 3);
    assert_eq!(vote_notes[1].author, "person@local");
    assert_eq!(vote_notes[1].body, "me too");
}

#[test]
fn friction_vote_redirects_duplicate_and_checks_if_version() {
    let _env = agent_name("lead");
    let mut h = Host::new("local");

    h.must(&["friction", "add", "original problem", "--kind", "bug"]);
    h.must(&["friction", "add", "duplicate problem", "--new"]);

    // Link local-t2 -> duplicate of local-t1 and close local-t2 via outbox import/SQL
    // (direct link + state so this test doesn't depend on lane A's tasks_done).
    h.env
        .store()
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "local".into(),
            idem_key: "friction:dup-seed".into(),
            applied_by_host: "local".into(),
            legacy_ref: "friction:local#99".into(),
            duplicate_of_idem_key: None,
            title: "imported dup".into(),
            body: String::new(),
            state: "done".into(),
            outcome: "duplicate".into(),
            resolution: "same as local-t1".into(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "local".into(),
            created_by: "lead@local".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            closed_at: Some(Time::now()),
            import_note_author: "lead@local".into(),
            import_note_body: "imported".into(),
            import_note_meta: Default::default(),
            votes: vec![],
        })
        .unwrap();
    // Link local-t3 as duplicate of local-t4 using the store helper.
    h.env
        .store()
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "local".into(),
            idem_key: "friction:orig-seed".into(),
            applied_by_host: "local".into(),
            legacy_ref: "friction:local#98".into(),
            duplicate_of_idem_key: None,
            title: "imported orig".into(),
            body: String::new(),
            state: "open".into(),
            outcome: String::new(),
            resolution: String::new(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "local".into(),
            created_by: "lead@local".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            closed_at: None,
            import_note_author: "lead@local".into(),
            import_note_body: "imported".into(),
            import_note_meta: Default::default(),
            votes: vec![],
        })
        .unwrap();
    assert!(
        h.env
            .store()
            .link_legacy_duplicate_by_idem_key(
                "local-t3",
                "friction:orig-seed",
                "local",
                &Time::now(),
            )
            .unwrap()
            .is_some()
    );

    // Voting on duplicate local-t3 redirects to local-t4.
    let out = h.must(&["friction", "+1", "local-t3", "same here"]);
    assert_eq!(
        out,
        "Voted on report local-t4 (now +1; local-t3 is a duplicate of it).\n"
    );

    // Wrong --if-version fails without recording a vote.
    let before = h
        .env
        .store()
        .list_report_vote_counts()
        .unwrap()
        .get("local-t4")
        .copied()
        .unwrap_or(0);
    let err = h.err(&["friction", "+1", "local-t4", "--if-version", "99"]);
    assert!(err.contains("version"), "{err}");
    let after = h
        .env
        .store()
        .list_report_vote_counts()
        .unwrap()
        .get("local-t4")
        .copied()
        .unwrap_or(0);
    assert_eq!(after, before);

    // Matching --if-version succeeds (v2 after linking local-t3 as its duplicate).
    let out = h.must(&["friction", "+1", "local-t4", "--if-version", "2"]);
    assert_eq!(out, "Voted on report local-t4 (now +2).\n");
}

#[test]
fn friction_list_host_filters_not_found_and_export() {
    let _env = agent_name("lead");
    let mut h = Host::new("local");

    // Empty box prints guidance + hint.
    assert_eq!(
        h.must(&["friction", "list"]),
        "No friction reports filed yet.\n"
    );
    assert!(
        h.stderr().starts_with(
            r#"hint: if agent gets in your way, file it: agent friction add "what happened""#
        ),
        "stderr = {:?}",
        h.stderr()
    );

    // Seed reports from two origin_hosts (local and laptop-2).
    h.must(&[
        "friction",
        "add",
        "local help gap",
        "--kind",
        "help",
        "--detail",
        "missing flag note",
    ]);
    h.env
        .store()
        .create_task_item(
            "local",
            &NewTaskItem {
                title: "spawn hangs on laptop-2".into(),
                body: "Kind: bug".into(),
                source: "rmuxai".into(),
                created_by: "worker@laptop-2".into(),
                kind: "report".into(),
                origin_host: "laptop-2".into(),
                ..Default::default()
            },
        )
        .unwrap();

    // --host filters origin_host.
    let out = h.must(&["friction", "list", "--host", "laptop-2"]);
    assert!(out.contains("spawn hangs on laptop-2"), "{out}");
    assert!(!out.contains("local help gap"), "{out}");

    let out = h.must(&["friction", "list", "--host", "LOCAL"]);
    assert!(out.contains("local help gap"), "{out}");
    assert!(!out.contains("spawn hangs on laptop-2"), "{out}");

    // --by and --kind filters (including JSON).
    let out = h.must(&["friction", "list", "--host", "laptop-2", "--by", "nobody"]);
    assert!(
        out.contains("No matching reports from host laptop-2"),
        "{out}"
    );

    let listed: Vec<TaskItem> =
        serde_json::from_str(&h.must(&["friction", "list", "--kind", "help", "--json"])).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, "local-t1");

    // Validation errors (moved from friction_links_test:824-994).
    let err = h.err(&["friction", "list", "--host", "laptop-2", "--status", "opne"]);
    assert!(err.contains(r#"unknown status "opne""#), "{err}");
    let err = h.err(&["friction", "list", "--host", "laptop-2", "--kind", "bgu"]);
    assert!(err.contains(r#"unknown kind "bgu""#), "{err}");
    let err = h.err(&["friction", "list", "--all", "--status", "open"]);
    assert!(err.contains("--all means --status all"), "{err}");
    for args in [
        &["friction", "list", "--host", "h.1"][..],
        &["friction", "show", "1@h.1"][..],
    ] {
        let err = h.err(args);
        assert!(err.contains("invalid host name"), "{args:?}: {err}");
    }

    // Exact §4 not-found message for bare legacy numbers and N@HOST.
    assert_eq!(
        h.err(&["friction", "show", "150"]),
        "no friction #150 from local; reports now have ids like t301 (agent friction list)"
    );
    assert_eq!(
        h.err(&["friction", "show", "13@laptop-2"]),
        "no friction #13 from laptop-2; reports now have ids like t301 (agent friction list)"
    );

    // Export renders Markdown without Accepted heading or cross-host links.
    let export = h.must(&["friction", "export"]);
    assert!(export.contains("# Friction reports (fleet)"), "{export}");
    assert!(export.contains("## Open"), "{export}");
    assert!(export.contains("local help gap"), "{export}");
    assert!(!export.contains("## Accepted"), "{export}");
}

#[test]
fn friction_resolve_request_building_and_execution() {
    let _env = agent_name("lead");
    let mut h = Host::new("local");

    // Validation errors.
    let err = h.err(&["friction", "resolve", "local-t1"]);
    assert!(err.contains("--resolution"), "{err}");
    let err = h.err(&["friction", "resolve", "local-t1", "--dup", "local-t1"]);
    assert!(err.contains("itself"), "{err}");

    // Request builder checks (--note alias, --wontfix, --dup, --if-version).
    let (_, req) = build_resolve_request(
        &h.env.ctx,
        &FrictionResolveArgs {
            dup: String::new(),
            resolution: "fixed in abc1234".into(),
            wontfix: false,
            if_version: Some(3),
            json: false,
            args: vec!["local-t1".into()],
        },
    )
    .unwrap();
    assert_eq!(req.outcome, Some(TaskOutcome::Note));
    assert_eq!(req.resolution, "fixed in abc1234");
    assert_eq!(req.expected_version, Some(3));

    let (_, req) = build_resolve_request(
        &h.env.ctx,
        &FrictionResolveArgs {
            dup: String::new(),
            resolution: "by design".into(),
            wontfix: true,
            if_version: None,
            json: false,
            args: vec!["13@laptop-2".into()],
        },
    )
    .unwrap();
    assert_eq!(req.id, "friction:laptop-2#13");
    assert_eq!(req.outcome, Some(TaskOutcome::Wontfix));

    let (_, req) = build_resolve_request(
        &h.env.ctx,
        &FrictionResolveArgs {
            dup: "local-t1".into(),
            resolution: String::new(),
            wontfix: false,
            if_version: None,
            json: false,
            args: vec!["local-t2".into()],
        },
    )
    .unwrap();
    assert_eq!(req.outcome, Some(TaskOutcome::Duplicate));
    assert_eq!(req.duplicate_of, "local-t1");
    assert_eq!(req.resolution, "duplicate of local-t1");

    // End-to-end execution with --note alias against a claimed report.
    h.must(&["friction", "add", "resolvable bug", "--kind", "bug"]);
    h.env
        .store()
        .claim_task_item(
            "local-t1",
            "lead@local",
            "local",
            "lead",
            "",
            None,
            "lead@local",
        )
        .unwrap();
    let out = h.must(&["friction", "resolve", "local-t1", "--note", "fixed in abc"]);
    assert!(out.starts_with("Resolved report local-t1 (v"), "{out}");
    assert_eq!(
        h.env
            .store()
            .get_task_item("local-t1")
            .unwrap()
            .unwrap()
            .state,
        "done"
    );
}

#[test]
fn friction_queues_in_outbox_when_unreachable_and_if_version_refuses() {
    let _env = agent_name("worker");
    let mut leaf = Host::leaf("laptop-2");

    // 1. friction add queues durably with exact §5 text and exit 0.
    let out = leaf.must(&["friction", "add", "offline report one", "--kind", "bug"]);
    assert!(
        out.starts_with("Hub task store unreachable ("),
        "unexpected queued output: {out:?}"
    );
    assert!(out.contains("queued as outbox #1 (laptop-2-"), "{out}");
    assert!(
        out.contains("It is sent when the hub is back: agent task outbox shows what is waiting.\n"),
        "{out}"
    );

    // 2. friction add --json prints exact §5 JSON receipt.
    let json_out = leaf.must(&["friction", "add", "offline report two", "--json"]);
    let receipt: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(receipt["queued"], true);
    assert_eq!(receipt["outbox_seq"], 2);
    let key = receipt["idem_key"].as_str().unwrap();
    assert!(
        key.starts_with("laptop-2-") && key.len() == "laptop-2-".len() + 16,
        "bad idem_key {key:?}"
    );
    assert!(!receipt["reason"].as_str().unwrap().is_empty());

    // 3. friction +1 without --if-version queues in outbox.
    let vote_out = leaf.must(&["friction", "+1", "hub-t5", "hit it offline"]);
    assert!(
        vote_out.contains("queued as outbox #3 (laptop-2-"),
        "{vote_out}"
    );

    // 4. friction +1 WITH --if-version MUST NOT queue (fails with unreachable).
    let err = leaf.err(&["friction", "+1", "hub-t5", "--if-version", "2"]);
    assert!(
        err.contains("no task store reachable") || err.contains("serves/tasks"),
        "{err}"
    );

    // 5. friction resolve MUST NOT queue (fails with unreachable).
    let err = leaf.err(&["friction", "resolve", "hub-t5", "--resolution", "fixed"]);
    assert!(
        err.contains("no task store reachable") || err.contains("serves/tasks"),
        "{err}"
    );

    // Verify exact outbox contents (3 pending entries, not 4 or 5).
    let pending = leaf.env.store().list_pending_task_outbox().unwrap();
    assert_eq!(pending.len(), 3);
    assert!(matches!(
        serde_json::from_str::<OutboxAction>(&pending[0].action).unwrap(),
        OutboxAction::Create(_)
    ));
    assert!(matches!(
        serde_json::from_str::<OutboxAction>(&pending[2].action).unwrap(),
        OutboxAction::Vote(_)
    ));

    // `agent task outbox` shows the 3 waiting entries.
    let ob_out = leaf.must(&["task", "outbox"]);
    assert!(
        ob_out.contains("Local task outbox (3 waiting, 0 refused):"),
        "{ob_out}"
    );
    assert!(ob_out.contains("offline report one"), "{ob_out}");
    assert!(ob_out.contains("+1 hub-t5: hit it offline"), "{ob_out}");
}

#[test]
fn friction_accept_prints_hint_error_and_unknown_suggests() {
    let _env = agent_name("");
    let mut h = Host::new("local");

    let err = h.err(&["friction", "accept", "12"]);
    assert!(err.contains("agent task claim ID"), "{err}");

    let err = h.err(&["friction", "lst"]);
    assert!(
        err.contains(r#"unknown command "lst" for "agent friction"; did you mean list?"#),
        "{err}"
    );
}

#[test]
fn format_report_list_columns() {
    let now = Time::date_utc(2026, 10, 24, 14, 0, 0, 0);
    let mut entries = vec![
        TaskItem {
            id: "hub-t12".into(),
            title: "a".into(),
            state: TaskState::Open,
            origin_host: "hub".into(),
            created_by: "lead@hub".into(),
            created_at: agent_wire::Time((now - TimeDelta::hours(2)).0),
            kind: TaskKind::Report,
            ..Default::default()
        },
        TaskItem {
            id: "hub-t9".into(),
            title: "b".into(),
            state: TaskState::Open,
            origin_host: "laptop-2".into(),
            created_by: "person@laptop-2".into(),
            created_at: agent_wire::Time((now - TimeDelta::hours(72)).0),
            kind: TaskKind::Report,
            ..Default::default()
        },
    ];
    let rendered = format_report_list(&entries, &now);
    assert!(rendered.starts_with("ID      HOST     "), "{rendered}");
    assert!(!rendered.contains("STATE"), "{rendered}");
    assert!(
        rendered.contains("hub-t12 hub        2h lead@hub        a"),
        "{rendered}"
    );

    entries[1].state = TaskState::Done;
    entries[1].outcome = Some(TaskOutcome::Wontfix);
    let rendered = format_report_list(&entries, &now);
    assert!(rendered.contains("STATE"), "{rendered}");
    assert!(rendered.contains("done/wontfix"), "{rendered}");
}

#[test]
fn markdown_code_fences() {
    for (s, want) in [
        ("agent list", "`agent list`"),
        ("agent send x 'a`b'", "``agent send x 'a`b'``"),
        ("`x`", "`` `x` ``"),
        ("agent send x 'a``b`'", "```agent send x 'a``b`'```"),
    ] {
        assert_eq!(markdown_code(s), want, "markdown_code({s:?})");
    }
}

#[test]
fn ages() {
    assert_eq!(age(TimeDelta::seconds(59)), "now");
    assert_eq!(age(TimeDelta::seconds(-5)), "now");
    assert_eq!(age(TimeDelta::minutes(5)), "5m");
    assert_eq!(age(TimeDelta::hours(47)), "47h");
    assert_eq!(age(TimeDelta::hours(49)), "2d");
}

/// F1 (friction side), F3 (hub resolve legacy not-found), F5 (legacy dup vote
/// redirect suffix), and F7 (`add --json` similar exit 3).
#[test]
fn friction_short_ids_legacy_not_found_dup_vote_and_json_similar() {
    let mut h = Host::new("local");
    h.must(&["friction", "add", "wait hangs on restart", "--kind", "bug"]);
    h.must(&[
        "friction",
        "add",
        "separate issue for dup",
        "--kind",
        "error",
        "--new",
    ]);

    // F1: short ids (`t1`, `t2`) work for show, +1, and resolve (including --dup t1).
    let shown = h.must(&["friction", "show", "t1"]);
    assert!(shown.contains("local-t1 bug, open, +0"), "{shown}");
    let voted = h.must(&["friction", "+1", "t1", "hit via short id"]);
    assert_eq!(voted, "Voted on report local-t1 (now +1).\n");
    let duped = h.must(&["friction", "resolve", "t2", "--dup", "t1"]);
    assert!(
        duped.starts_with("Closed report local-t2 as a duplicate of "),
        "{duped}"
    );
    let links = h.env.store().list_task_links("local-t2").unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].report_id, "local-t1");

    // F3: missing legacy number on hub `friction resolve 150` translates to exact §4 text.
    let err = h.err(&["friction", "resolve", "150", "--resolution", "fixed"]);
    assert_eq!(
        err,
        "no friction #150 from local; reports now have ids like t301 (agent friction list)"
    );

    // F5: voting on an imported duplicate by legacy number (`99`) prints the redirect suffix.
    h.env
        .store()
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "local".into(),
            idem_key: "friction:f5-orig".into(),
            applied_by_host: "local".into(),
            legacy_ref: "friction:local#98".into(),
            duplicate_of_idem_key: None,
            title: "f5 original".into(),
            body: "Kind: bug".into(),
            state: "open".into(),
            outcome: String::new(),
            resolution: String::new(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "local".into(),
            created_by: "lead@local".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            closed_at: None,
            import_note_author: "lead@local".into(),
            import_note_body: "imported".into(),
            import_note_meta: Default::default(),
            votes: vec![],
        })
        .unwrap();
    h.env
        .store()
        .apply_outbox_import_legacy(&LegacyImportInput {
            store_host: "local".into(),
            idem_key: "friction:f5-dup".into(),
            applied_by_host: "local".into(),
            legacy_ref: "friction:local#99".into(),
            duplicate_of_idem_key: Some("friction:f5-orig".into()),
            title: "f5 duplicate".into(),
            body: "Kind: bug".into(),
            state: "done".into(),
            outcome: "duplicate".into(),
            resolution: "dup of #98".into(),
            source: "rmuxai".into(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            claimed_at: None,
            error_signature: String::new(),
            origin_host: "local".into(),
            created_by: "lead@local".into(),
            created_at: Time::now(),
            updated_at: Time::now(),
            closed_at: Some(Time::now()),
            import_note_author: "lead@local".into(),
            import_note_body: "imported".into(),
            import_note_meta: Default::default(),
            votes: vec![],
        })
        .unwrap();
    let leg_vote = h.must(&["friction", "+1", "99", "via legacy number"]);
    assert_eq!(
        leg_vote,
        "Voted on report local-t3 (now +1; local-t4 is a duplicate of it).\n"
    );

    // F7: `friction add --json` prints valid JSON on the similar -> exit 3 path.
    let (sim_out, sim_res) = h.on(&[
        "friction",
        "add",
        "wait hangs on restart",
        "--kind",
        "bug",
        "--json",
    ]);
    let sim_err = sim_res.expect_err("expected similar exit 3");
    assert_eq!(
        crate::cli::exit::exit_code(&sim_err),
        FRICTION_SIMILAR_EXIT_CODE
    );
    let sim_json: serde_json::Value = serde_json::from_str(&sim_out)
        .unwrap_or_else(|e| panic!("expected JSON stdout on similar --json, got {sim_out:?}: {e}"));
    assert_eq!(sim_json["error"], "similar");
    assert_eq!(sim_json["similar"][0]["id"], "local-t1");

    // F1: short id resolve works on t1 too.
    let resolved = h.must(&["friction", "resolve", "t1", "--resolution", "fixed"]);
    assert!(resolved.starts_with("Resolved report local-t1 (v"), "{resolved}");
}
