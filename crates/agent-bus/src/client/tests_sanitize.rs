//! Unit tests for JSON, `tool_input`, `HostView`, and `FleetHost` terminal
//! control-character sanitization.

use crate::contract::FleetHost;

use super::sanitize::{clean_json, clean_json_with_tool_inputs, clean_tool_input_in_place};
use super::sanitize_wire::{clean_fleet_host, clean_host_view};
use super::tests_fixtures::bench_build_host_view;

#[test]
fn clean_json_mutates_in_place_and_preserves_clean_allocations() {
    let mut clean_doc = serde_json::json!({
        "host": "workstation",
        "lines": ["hello\n\tworld", "unicode • → …"],
        "nested": {"ok": "plain"}
    });
    let host_ptr = clean_doc["host"].as_str().unwrap().as_ptr();
    let line0_ptr = clean_doc["lines"][0].as_str().unwrap().as_ptr();
    let nested_ptr = clean_doc["nested"]["ok"].as_str().unwrap().as_ptr();

    clean_json(&mut clean_doc);

    assert_eq!(clean_doc["host"].as_str().unwrap().as_ptr(), host_ptr);
    assert_eq!(clean_doc["lines"][0].as_str().unwrap().as_ptr(), line0_ptr);
    assert_eq!(
        clean_doc["nested"]["ok"].as_str().unwrap().as_ptr(),
        nested_ptr
    );
    assert_eq!(clean_doc["lines"][0], "hello\n\tworld");

    // Dirty keys and values (C0 except \n/\t, DEL, C1) are stripped cleanly.
    let mut dirty_doc = serde_json::json!({
        "k\x1b[31m": "v\x07\r\x7f\u{0085}\n\tok",
        "arr": [{"sub\u{009b}key": "a\x00b"}]
    });
    clean_json(&mut dirty_doc);
    assert_eq!(dirty_doc["k[31m"], "v\n\tok");
    assert!(dirty_doc.get("k\x1b[31m").is_none());
    assert_eq!(dirty_doc["arr"][0]["subkey"], "ab");
}

#[test]
fn clean_json_with_tool_inputs_single_pass_handles_adversarial_inputs() {
    let mut doc = serde_json::json!({
        "agents": [{
            "name": "worker\x07",
            "tool_input": r#"{"command":"echo \u001b]52;c;pwn\u0007ok","k\u001b":"v\u009b"}"#,
            "children": [{
                "name": "child",
                "tool_input": r#"{"path":"/tmp/\u001b[31mfile"}"#
            }]
        }],
        // Dirty key that normalizes to "tool_input" must still run JSON tool_input cleaning.
        "smuggled": {
            "tool_input\x1b": r#"{"command":"run \u001b]52;c;evil\u0007"}"#
        },
        // Non-string tool_input (object/null) and non-JSON string tool_input.
        "structured": {
            "tool_input": {"cmd": "ls\x1b[2J"}
        },
        "plain": {
            "tool_input": "raw\x07text\n\tok"
        },
        "truncated": {
            "tool_input": "{\"command\":\"echo hi\x1b[31m… [truncated]"
        },
        "empty": {
            "tool_input": ""
        },
        "null_case": {
            "tool_input": null
        }
    });

    clean_json_with_tool_inputs(&mut doc);

    assert_eq!(doc["agents"][0]["name"], "worker");
    let ti: serde_json::Value =
        serde_json::from_str(doc["agents"][0]["tool_input"].as_str().unwrap()).unwrap();
    assert_eq!(ti["command"], "echo ]52;c;pwnok");
    assert_eq!(ti["k"], "v");

    let child_ti: serde_json::Value = serde_json::from_str(
        doc["agents"][0]["children"][0]["tool_input"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(child_ti["path"], "/tmp/[31mfile");

    let smuggled_ti: serde_json::Value =
        serde_json::from_str(doc["smuggled"]["tool_input"].as_str().unwrap()).unwrap();
    assert_eq!(smuggled_ti["command"], "run ]52;c;evil");

    assert_eq!(doc["structured"]["tool_input"]["cmd"], "ls[2J");
    // Non-JSON plain text and `… [truncated]` >4 KiB previews stay intact after control stripping.
    assert_eq!(doc["plain"]["tool_input"], "rawtext\n\tok");
    assert_eq!(
        doc["truncated"]["tool_input"],
        "{\"command\":\"echo hi[31m… [truncated]"
    );
    assert_eq!(doc["empty"]["tool_input"], "");
    assert!(doc["null_case"]["tool_input"].is_null());
}

#[test]
fn clean_tool_input_fails_closed_on_serde_vs_gojson_differentials() {
    let deep_150 = format!(
        r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
        "[".repeat(150),
        "]".repeat(150),
    );
    let deep_505 = format!(
        r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
        "[".repeat(505),
        "]".repeat(505),
    );
    let attacks = [
        // 1. Lone surrogate paired with OSC 52 escape
        r#"{"command":"\u001b]52;c;cHdu\u0007 \ud800"}"#.to_string(),
        // 2. Out-of-range float literal rejected by serde_json, accepted by gojson
        r#"{"command":"\u001b[2J","n":1e999}"#.to_string(),
        // 3. Nesting > serde_json recursion limit (128) and > gojson decode limit (500)
        deep_150,
        deep_505,
        // 4. C1 CSI in key + value paired with lone low surrogate
        r#"{"k\u009b":"\u009b31m\udfff"}"#.to_string(),
    ];
    for raw in attacks {
        let mut direct = raw.clone();
        clean_tool_input_in_place(&mut direct);
        assert_eq!(direct, "", "expected fail-closed clear for {raw:?}");

        let mut doc = serde_json::json!({ "tool_input": raw });
        clean_json_with_tool_inputs(&mut doc);
        assert_eq!(
            doc["tool_input"], "",
            "clean_json_with_tool_inputs must fail closed"
        );
    }
}

#[test]
fn clean_host_view_and_fleet_host_match_dom_on_hostile_payloads() {
    let dirty = |label: &str| format!("{label}\x00\x07\x1b[31m\r\x7f\u{0085}\u{009b}\n\tok");
    let osc52_tool =
        r#"{"command":"echo \u001b]52;c;cHdu\u0007ok","k\u001b":"v\u009b"}"#.to_string();
    let truncated_tool = "{\"command\":\"echo hi\x1b[31m… [truncated]".to_string();
    let h1_attacks = [
        // 1. Lone surrogate paired with OSC 52 escape
        r#"{"command":"\u001b]52;c;cHdu\u0007 \ud800"}"#.to_string(),
        // 2. Out-of-range float literal rejected by serde_json, accepted by gojson
        r#"{"command":"\u001b[2J","n":1e999}"#.to_string(),
        // 3. Nesting > serde_json recursion limit (128)
        format!(
            r#"{{"command":"\u001b]52;c;cHdu\u0007","z":{}{}}}"#,
            "[".repeat(150),
            "]".repeat(150),
        ),
        // 4. C1 CSI in key + value paired with lone low surrogate
        r#"{"k\u009b":"\u009b31m\udfff"}"#.to_string(),
    ];

    let mut by_model = std::collections::BTreeMap::new();
    by_model.insert(
        dirty("claude-opus"),
        agent_wire::Tokens {
            input: 100,
            output: 50,
            cache_read: 200,
            cache_creation: 10,
            calls: 3,
        },
    );
    let mut tables = std::collections::BTreeMap::new();
    tables.insert(dirty("agents_tbl"), 42);
    let mut transcripts = std::collections::BTreeMap::new();
    transcripts.insert(
        dirty("claude_tx"),
        agent_wire::Footprint {
            count: 5,
            bytes: 9999,
        },
    );
    let mut llm_errors = std::collections::BTreeMap::new();
    llm_errors.insert(dirty("provider_k"), dirty("err_val"));

    let dirty_data = agent_wire::DataReport {
        dir: dirty("/dir"),
        db_bytes: 1024,
        logs_bytes: 2048,
        departed_logs_bytes: 512,
        departed_logs: 2,
        tables,
        transcripts,
        backups: vec![agent_wire::Backup {
            path: dirty("/bak.db"),
            bytes: 512,
            at: dirty("2026-12-01T00:00:00Z"),
        }],
        untracked: 1,
    };
    let dirty_llm = agent_wire::LlmUsage {
        path: dirty("/snap.json"),
        error: dirty("partial"),
        captured_at: dirty("2026-12-01T12:00:00Z"),
        claude: Some(agent_wire::ClaudeLimits {
            plan: dirty("max"),
            session: agent_wire::Limit {
                pct: 40,
                reset_at: dirty("2026-12-01T15:00:00Z"),
            },
            week_all: agent_wire::Limit {
                pct: 50,
                reset_at: dirty("2026-12-07T00:00:00Z"),
            },
            week_model: agent_wire::Limit {
                pct: 30,
                reset_at: dirty("2026-12-07T00:00:00Z"),
            },
            model_name: dirty("opus"),
            extra_usage: Some(agent_wire::ExtraUsage {
                enabled: true,
                disabled_reason: dirty("none"),
                used_dollars: 1.5,
                limit_dollars: 50.0,
                pct: 3,
            }),
        }),
        glm: Some(agent_wire::QuotaBars {
            plan: dirty("glm-pro"),
            bars: vec![agent_wire::QuotaBar {
                label: dirty("5h"),
                pct: 10,
                reset_at: dirty("2026-12-01T16:00:00Z"),
                used: 10,
                limit: 100,
            }],
        }),
        kimi: Some(agent_wire::QuotaBars {
            plan: dirty("kimi-plan"),
            bars: vec![agent_wire::QuotaBar {
                label: dirty("day"),
                pct: 20,
                reset_at: dirty("2026-12-02T00:00:00Z"),
                used: 20,
                limit: 100,
            }],
        }),
        agy: Some(agent_wire::QuotaBars {
            plan: dirty("agy-pro"),
            bars: vec![agent_wire::QuotaBar {
                label: dirty("quota"),
                pct: 30,
                reset_at: dirty("2026-12-02T00:00:00Z"),
                used: 30,
                limit: 100,
            }],
        }),
        openrouter: Some(agent_wire::MoneyUsage {
            label: dirty("or-key"),
            used: 2.25,
            limit: 25.0,
            remaining: 22.75,
            currency: dirty("USD"),
        }),
        errors: llm_errors,
    };
    let dirty_messages = vec![agent_wire::MessageLine {
        r#type: dirty("message"),
        id: 7,
        msg: dirty("host:1"),
        origin: dirty("host"),
        from: dirty("lead@host"),
        to: dirty("worker@host"),
        at: agent_wire::Time::date_utc(2026, 12, 1, 12, 0, 0, 0),
        state: dirty("delivered"),
        via: dirty("local"),
        preview: dirty("hello preview"),
    }];
    let dirty_sessions = vec![agent_wire::SessionRow {
        session_id: dirty("sess-1"),
        harness: dirty("claude"),
        path: dirty("/tx.jsonl"),
        size: 1234,
        mtime: dirty("2026-12-01T12:00:00Z"),
        cwd: dirty("/proj"),
        project: dirty("proj"),
        title: dirty("title"),
        model: dirty("opus"),
        git_branch: dirty("main"),
        agent: dirty("worker"),
        parent_session: dirty("parent-sess"),
        status: dirty("idle"),
        end_reason: dirty("done"),
        state: agent_wire::SessionState::Running,
        stale: false,
        untracked: false,
        usage: Some(agent_wire::Usage {
            tokens: agent_wire::Tokens {
                input: 10,
                output: 20,
                cache_read: 30,
                cache_creation: 40,
                calls: 2,
            },
            context_tokens: 500,
            compactions: 1,
            by_model,
        }),
        usage_with_subagents: Some(agent_wire::Tokens {
            input: 15,
            output: 25,
            cache_read: 35,
            cache_creation: 45,
            calls: 3,
        }),
    }];
    let dirty_friction = vec![agent_wire::FrictionRow {
        id: 9,
        item_id: dirty("hub-t9"),
        kind: dirty("bug"),
        status: dirty("open"),
        summary: dirty("sum"),
        detail: dirty("det"),
        filed_by: dirty("worker@host"),
        created_at: dirty("2026-12-01T12:00:00Z"),
        votes: 2,
        links: vec![dirty("1@peer")],
        resolution: dirty("fixed"),
        practice_path: dirty("rules/AGENTS.md"),
    }];
    let dirty_history = vec![agent_wire::HistoryRow {
        at: dirty("2026-12-01T12:00:00Z"),
        agent: dirty("worker"),
        args: vec![dirty("agent"), dirty("status")],
        exit_code: 0,
        duration_ms: 15,
        error: dirty("warn"),
    }];

    // 1. Hostile HostView covering every field + all tool_input cases.
    let mut hv_agents = Vec::new();
    for (idx, ti) in [
        osc52_tool.clone(),
        truncated_tool.clone(),
        h1_attacks[0].clone(),
        h1_attacks[1].clone(),
        h1_attacks[2].clone(),
        h1_attacks[3].clone(),
    ]
    .into_iter()
    .enumerate()
    {
        hv_agents.push(agent_wire::AgentRow {
            name: dirty(&format!("w{idx}")),
            parent: dirty("lead"),
            backend: dirty("claude"),
            model: dirty("opus"),
            session: dirty("agent-w"),
            namespace: dirty("agents"),
            status: dirty("waiting"),
            end_reason: dirty("none"),
            detail: dirty("prompt"),
            event: dirty("PermissionRequest"),
            tool: dirty("Bash"),
            tool_input: ti,
            since: dirty("2026-12-01T12:00:00Z"),
            status_at: dirty("2026-12-01T12:00:01Z"),
            created_at: dirty("2026-12-01T11:00:00Z"),
            ended_at: dirty("2026-12-01T13:00:00Z"),
            held: 1,
            session_id: dirty("sid"),
            transcript: dirty("/t.jsonl"),
            harness: dirty("claude"),
            transcript_size: 4096,
            transcript_mtime: dirty("2026-12-01T12:00:02Z"),
            cwd: dirty("/cwd"),
            flags: vec![dirty("flag-a"), dirty("flag-b")],
            live: true,
            attached: Some(true),
            resumable: true,
            restart_state: dirty("restarted"),
            restart_gen: 1,
            restart_error: dirty("err"),
            practice_ver: 8,
            practice_stale: false,
        });
    }
    let hostile_hv = agent_wire::HostView {
        host: dirty("peer"),
        bus_instance: dirty("inst-1"),
        host_ver: 99,
        build: dirty("v0.2"),
        build_revision: dirty("deadbeef"),
        local_changes: false,
        reachable: true,
        error: dirty("none"),
        slices: agent_wire::Slice::HOST_ALL.to_vec(),
        agents: hv_agents,
        departed_omitted: 0,
        messages: dirty_messages.clone(),
        termd_namespaces: vec![dirty("agents"), dirty("rs-stage")],
        sessions: dirty_sessions.clone(),
        sessions_omitted: 0,
        usage_pending: 0,
        friction: dirty_friction.clone(),
        history: dirty_history.clone(),
        data: dirty_data.clone(),
        llm_usage: Some(dirty_llm.clone()),
        practice_ver: 8,
        practice_applied_ver: 8,
        practice_drift: false,
        roster: Some(agent_wire::RosterView {
            harnesses: vec![dirty("claude"), dirty("agy")],
            entries: vec![agent_wire::RosterViewEntry {
                key: dirty("claude/opus@high"),
                harness: dirty("claude"),
                model: dirty("opus"),
                effort: Some(dirty("high")),
                available: false,
                unavailable: Some(dirty("quota exhausted")),
                speed: Some(dirty("medium")),
                cost: Some(dirty("high")),
                tasks: vec![dirty("edit"), dirty("review")],
            }],
            defaults: std::collections::BTreeMap::from([(
                dirty("claude"),
                agent_wire::SpawnDefault {
                    model: Some(dirty("opus")),
                    effort: Some(dirty("high")),
                },
            )]),
            recommended: Some(agent_wire::RosterPickDefault {
                key: dirty("claude/opus@high"),
                harness: dirty("claude"),
                model: Some(dirty("opus")),
                effort: Some(dirty("high")),
                why: Some(dirty("tasks include edit")),
            }),
        }),
    };

    let hv_json = serde_json::to_string(&hostile_hv).unwrap();
    let dom_hv: agent_wire::HostView = {
        let mut raw: serde_json::Value = serde_json::from_str(&hv_json).unwrap();
        clean_json_with_tool_inputs(&mut raw);
        serde_json::from_value(raw).unwrap()
    };
    let mut typed_hv: agent_wire::HostView = serde_json::from_str(&hv_json).unwrap();
    clean_host_view(&mut typed_hv);

    assert_eq!(
        typed_hv, dom_hv,
        "clean_host_view must match DOM clean_json_with_tool_inputs byte-for-byte"
    );
    // Spot-check OSC 52 stripping, truncated preview retention, H1 fail-closed, and dirty map keys.
    let ti0: serde_json::Value = serde_json::from_str(&typed_hv.agents[0].tool_input).unwrap();
    assert_eq!(ti0["command"], "echo ]52;c;cHduok");
    assert_eq!(ti0["k"], "v");
    assert_eq!(
        typed_hv.agents[1].tool_input,
        "{\"command\":\"echo hi[31m… [truncated]"
    );
    for (idx, agent) in typed_hv.agents.iter().enumerate().take(6).skip(2) {
        assert_eq!(
            agent.tool_input, "",
            "H1 attack #{idx} must fail closed in HostView"
        );
    }
    assert!(typed_hv.data.tables.contains_key("agents_tbl[31m\n\tok"));
    assert!(
        typed_hv
            .roster
            .as_ref()
            .unwrap()
            .defaults
            .contains_key("claude[31m\n\tok")
    );
    assert!(!serde_json::to_string(&typed_hv).unwrap().contains('\x1b'));

    // 2. Hostile FleetHost with 3-level nested children, FleetReport maps, jobs, handoffs, findings.
    let now = agent_wire::Time::date_utc(2026, 12, 1, 12, 0, 0, 0);
    let mk_fa =
        |label: &str, ti: String, children: Vec<agent_wire::FleetAgent>| agent_wire::FleetAgent {
            name: dirty(label),
            session: dirty("s"),
            namespace: dirty("ns"),
            spawned_by: dirty("parent"),
            backend: dirty("claude"),
            model: dirty("opus"),
            effort: dirty("high"),
            status: dirty("waiting"),
            end_reason: dirty("none"),
            detail: dirty("det"),
            event: dirty("PermissionRequest"),
            tool: dirty("Bash"),
            tool_input: ti,
            since: now,
            status_at: now,
            created_at: now,
            ended_at: now,
            held: 1,
            oldest_held: now,
            oldest_held_from: dirty("sender@hub"),
            session_id: dirty("sid"),
            session_name: dirty("sname"),
            transcript: dirty("/t.jsonl"),
            harness: dirty("claude"),
            transcript_size: 100,
            transcript_mtime: now,
            cwd: dirty("/cwd"),
            flags: vec![dirty("f1")],
            children,
            live: true,
            attached: Some(true),
            resumable: Some(true),
            practice_ver: 8,
            practice_stale: false,
            cli_version: dirty("2.0"),
            cli_stale: false,
            restart_state: dirty("ok"),
            restart_gen: 1,
            restart_error: dirty("err"),
        };
    let leaf_children: Vec<agent_wire::FleetAgent> = h1_attacks
        .iter()
        .enumerate()
        .map(|(i, atk)| mk_fa(&format!("leaf-{i}"), atk.clone(), Vec::new()))
        .collect();
    let mid_child = mk_fa("mid", truncated_tool, leaf_children);
    let root_agent = mk_fa("root", osc52_tool, vec![mid_child]);

    let dirty_map = |k: &str| {
        let mut m = std::collections::BTreeMap::new();
        m.insert(dirty(k), 3i64);
        m
    };
    let hostile_fh = FleetHost {
        host: dirty("peer"),
        bus_instance: dirty("inst-2"),
        host_ver: 101,
        build: dirty("v0.2"),
        build_revision: dirty("cafebabe"),
        local_changes: true,
        reachable: true,
        error: dirty("err"),
        slices: agent_wire::Slice::HOST_ALL.to_vec(),
        agents: vec![root_agent],
        departed_omitted: 1,
        focus: Some(agent_wire::FocusEvent {
            host: dirty("peer"),
            agent: dirty("root"),
            session: dirty("s"),
            at: now,
            by: dirty("op"),
        }),
        client_focus: vec![agent_wire::ClientFocus {
            host: dirty("peer"),
            target_host: dirty("peer"),
            client: dirty("wall"),
            ns: dirty("agents"),
            terminal: dirty("t1"),
            session: dirty("s1"),
            agent: Some(dirty("root")),
            for_bot: Some(dirty("bot")),
            at: now,
            cleared: false,
        }],
        jobs: vec![agent_wire::FleetJob {
            id: 11,
            script: dirty("/run.sh"),
            by: dirty("root"),
            started_at: now,
            unit: dirty("scope"),
            memory_max: dirty("32G"),
        }],
        handoffs: vec![agent_wire::FleetHandoff {
            agent: dirty("root"),
            path: dirty("/handoff.md"),
            doc_at: now,
            commit_at: now,
            error: dirty("git err"),
        }],
        friction: Some(agent_wire::FleetFriction {
            open: 3,
            by_kind: dirty_map("bug"),
        }),
        report: Some(agent_wire::FleetReport {
            agents_by_status: dirty_map("idle"),
            agents_by_backend: dirty_map("claude"),
            sessions_7d_by_harness: dirty_map("claude"),
            messages_per_day_7d: dirty_map("2026-12-01"),
            friction_open_by_kind: dirty_map("bug"),
            friction_resolved_by_kind: dirty_map("docs"),
            long_sessions: vec![agent_wire::FleetLongSession {
                agent: dirty("root"),
                session_id: dirty("sid"),
                backend: dirty("claude"),
                started_at: now,
                compactions: 4,
            }],
        }),
        practice_ver: 8,
        practice_applied_ver: 8,
        practice_drift: false,
        messages: dirty_messages,
        sessions: dirty_sessions,
        sessions_omitted: 0,
        usage_pending: 0,
        history: dirty_history,
        data: Some(dirty_data),
        llm_usage: Some(dirty_llm),
        outbox: Some(agent_wire::FleetOutbox {
            waiting: 2,
            refused: 1,
        }),
        busd_stale_binary: true,
        termd_exe_drift: vec![dirty("brain ns=agents stale")],
    };

    let fh_json = serde_json::to_string(&hostile_fh).unwrap();
    let dom_fh: FleetHost = {
        let mut raw: serde_json::Value = serde_json::from_str(&fh_json).unwrap();
        clean_json_with_tool_inputs(&mut raw);
        serde_json::from_value(raw).unwrap()
    };
    let mut typed_fh: FleetHost = serde_json::from_str(&fh_json).unwrap();
    clean_fleet_host(&mut typed_fh);

    assert_eq!(
        typed_fh, dom_fh,
        "clean_fleet_host must match DOM clean_json_with_tool_inputs byte-for-byte"
    );
    for (i, leaf) in typed_fh.agents[0].children[0].children.iter().enumerate() {
        assert_eq!(
            leaf.tool_input, "",
            "nested H1 attack #{i} must fail closed in FleetHost"
        );
    }
    assert!(
        typed_fh
            .report
            .as_ref()
            .unwrap()
            .agents_by_status
            .contains_key("idle[31m\n\tok")
    );
    assert!(!serde_json::to_string(&typed_fh).unwrap().contains('\x1b'));

    // 3. Clean HostView strings preserve allocations (zero-copy fast path).
    let mut clean_hv = bench_build_host_view(4);
    let host_ptr = clean_hv.host.as_ptr();
    let agent_ptr = clean_hv.agents[1].detail.as_ptr();
    clean_host_view(&mut clean_hv);
    assert_eq!(clean_hv.host.as_ptr(), host_ptr);
    assert_eq!(clean_hv.agents[1].detail.as_ptr(), agent_ptr);
}

#[test]
fn clean_doctor_report_recounts_forged_totals() {
    let mut rep = agent_wire::DoctorReport {
        host: "leaf\x1b[31m".into(),
        os: "linux".into(),
        ok: true,
        warnings: 42,
        failures: 0,
        checks: vec![
            agent_wire::DoctorCheck {
                id: "bus".into(),
                status: agent_wire::DoctorStatus::Fail,
                summary: "down\x1b[0m".into(),
                detail: None,
                fix_hint: None,
            },
            agent_wire::DoctorCheck {
                id: "practice".into(),
                status: agent_wire::DoctorStatus::Warn,
                summary: "drift".into(),
                detail: None,
                fix_hint: None,
            },
        ],
        error: String::new(),
    };
    super::sanitize_wire::clean_doctor_report(&mut rep);
    assert!(!rep.host.contains('\x1b'));
    assert!(!rep.checks[0].summary.contains('\x1b'));
    assert_eq!(rep.warnings, 1);
    assert_eq!(rep.failures, 1);
    assert!(!rep.ok);
}
