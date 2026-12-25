//! Synthetic clean `HostView` fixture builders for `tests_sanitize`.

fn bench_sample_tool_input(i: usize) -> String {
    match i % 3 {
        0 => format!(
            r#"{{"command":"cargo test --workspace --lib -p agent-bus -- test_case_{i}","description":"Run unit tests for worker {i}","timeout":120000}}"#
        ),
        1 => format!(
            r#"{{"file_path":"/workspace/project/crates/agent-bus/src/client_{i}.rs","old_string":"let mut raw = parse_payload(buf);","new_string":"let mut view = decode_typed_payload(buf);"}}"#
        ),
        _ => format!(
            r#"{{"pattern":"clean_json_with_tool_inputs","path":"/workspace/project/crates","glob":"*.rs","head_limit":{}}}"#,
            50 + (i % 50)
        ),
    }
}

fn bench_build_shared_slices(
    num_agents: usize,
) -> (
    Vec<agent_wire::MessageLine>,
    Vec<agent_wire::SessionRow>,
    Vec<agent_wire::FrictionRow>,
    Vec<agent_wire::HistoryRow>,
    agent_wire::DataReport,
    agent_wire::LlmUsage,
) {
    let messages: Vec<agent_wire::MessageLine> = (0..agent_wire::MESSAGE_LINES_KEPT)
        .map(|i| agent_wire::MessageLine {
            r#type: agent_wire::LINE_MESSAGE.to_string(),
            id: 1000 + i as i64,
            msg: format!("bench-host:{}", 500 + i),
            origin: "bench-host".to_string(),
            from: format!("lead-{}@bench-host", i % 4),
            to: format!("worker-{}@bench-host", i % num_agents.max(1)),
            at: agent_wire::Time::date_utc(2026, 12, 1, 12, (i % 60) as u32, 15, 0),
            state: agent_wire::MESSAGE_DELIVERED.to_string(),
            via: agent_wire::VIA_LOCAL.to_string(),
            preview: format!(
                "Task batch update #{i}: benchmark harness ready, verify release build and report timings."
            ),
        })
        .collect();

    let sessions: Vec<agent_wire::SessionRow> = (0..num_agents)
        .map(|i| {
            let mut by_model = std::collections::BTreeMap::new();
            by_model.insert(
                "claude-opus-4-6".to_string(),
                agent_wire::Tokens {
                    input: 12_000 + (i as i64 * 100),
                    output: 4_500 + (i as i64 * 40),
                    cache_read: 420_000 + (i as i64 * 1000),
                    cache_creation: 35_000,
                    calls: 28,
                },
            );
            by_model.insert(
                "claude-haiku-4-5".to_string(),
                agent_wire::Tokens {
                    input: 2_100,
                    output: 640,
                    cache_read: 18_000,
                    cache_creation: 1_200,
                    calls: 6,
                },
            );
            agent_wire::SessionRow {
                session_id: format!("01950000-0000-7000-8000-{i:012}"),
                harness: if i.is_multiple_of(4) { "agy" } else { "claude" }.to_string(),
                path: format!("/workspace/sessions/proj/sess-{i:04}.jsonl"),
                size: 1_250_000 + (i as i64 * 65_536),
                mtime: "2026-12-01T12:34:56Z".to_string(),
                cwd: "/workspace/project".to_string(),
                project: "project".to_string(),
                title: format!("Implement batch slice #{i} and verify performance metrics"),
                model: if i.is_multiple_of(4) {
                    "gemini-2.5-pro"
                } else {
                    "claude-opus-4-6"
                }
                .to_string(),
                git_branch: "dedup-perf".to_string(),
                agent: format!("worker-{i}"),
                parent_session: if i % 5 == 4 {
                    format!("01950000-0000-7000-8000-{:012}", i - 1)
                } else {
                    String::new()
                },
                status: if i.is_multiple_of(4) {
                    "waiting"
                } else {
                    "processing"
                }
                .to_string(),
                end_reason: String::new(),
                state: agent_wire::SessionState::Running,
                stale: false,
                untracked: false,
                usage: Some(agent_wire::Usage {
                    tokens: agent_wire::Tokens {
                        input: 14_100 + (i as i64 * 100),
                        output: 5_140 + (i as i64 * 40),
                        cache_read: 438_000 + (i as i64 * 1000),
                        cache_creation: 36_200,
                        calls: 34,
                    },
                    context_tokens: 96_000 + (i as i64 * 512),
                    compactions: (i % 3) as i64,
                    by_model,
                }),
                usage_with_subagents: None,
            }
        })
        .collect();

    let friction_count: usize = if num_agents <= 20 { 15 } else { 40 };
    let friction: Vec<agent_wire::FrictionRow> = (0..friction_count)
        .map(|i| agent_wire::FrictionRow {
            id: 100 + i as i64,
            item_id: format!("bench-host-t{}", 100 + i),
            kind: if i.is_multiple_of(3) { "bug" } else { "docs" }.to_string(),
            status: "open".to_string(),
            summary: format!("Friction item #{i}: stream cursor edge case on reconnect"),
            detail: format!(
                "Observed during stress run #{i} when paging backward across multi-event lines."
            ),
            filed_by: format!("worker-{}@bench-host", i % num_agents.max(1)),
            created_at: "2026-12-01T10:00:00Z".to_string(),
            votes: 1 + (i % 4) as i64,
            links: if i.is_multiple_of(4) {
                vec![format!("{}@peer-host", 200 + i)]
            } else {
                Vec::new()
            },
            resolution: String::new(),
            practice_path: if i.is_multiple_of(5) {
                "rules/AGENTS.md".to_string()
            } else {
                String::new()
            },
        })
        .collect();

    let history_count: usize = if num_agents <= 20 { 50 } else { 150 };
    let history: Vec<agent_wire::HistoryRow> = (0..history_count)
        .map(|i| agent_wire::HistoryRow {
            at: "2026-12-01T12:30:00Z".to_string(),
            agent: format!("worker-{}", i % num_agents.max(1)),
            args: vec![
                "agent".to_string(),
                if i.is_multiple_of(2) {
                    "send"
                } else {
                    "status"
                }
                .to_string(),
                format!("worker-{}", (i + 1) % num_agents.max(1)),
                "check progress".to_string(),
            ],
            exit_code: 0,
            duration_ms: 18 + (i % 75) as i64,
            error: String::new(),
        })
        .collect();

    let mut tables = std::collections::BTreeMap::new();
    tables.insert("agents".to_string(), num_agents as i64);
    tables.insert("agent_events".to_string(), 14_200);
    tables.insert("messages".to_string(), 820);
    tables.insert("friction".to_string(), friction_count as i64);
    tables.insert("history".to_string(), history_count as i64);

    let mut transcripts = std::collections::BTreeMap::new();
    transcripts.insert(
        "claude".to_string(),
        agent_wire::Footprint {
            count: num_agents as i64,
            bytes: 256_000_000,
        },
    );
    transcripts.insert(
        "agy".to_string(),
        agent_wire::Footprint {
            count: 12,
            bytes: 48_000_000,
        },
    );

    let data = agent_wire::DataReport {
        dir: "/workspace/state/.rmuxai".to_string(),
        db_bytes: 18_432_000,
        logs_bytes: 64_120_000,
        departed_logs_bytes: 4_200_000,
        departed_logs: 14,
        tables,
        transcripts,
        backups: vec![agent_wire::Backup {
            path: "/workspace/state/.rmuxai/backups/store-2026-12-01.db".to_string(),
            bytes: 16_000_000,
            at: "2026-12-01T00:00:00Z".to_string(),
        }],
        untracked: 3,
    };

    let llm_usage = agent_wire::LlmUsage {
        path: "/workspace/state/.cache/llm-exp/usage-snapshot.json".to_string(),
        error: String::new(),
        captured_at: "2026-12-01T12:30:00Z".to_string(),
        claude: Some(agent_wire::ClaudeLimits {
            plan: "max".to_string(),
            session: agent_wire::Limit {
                pct: 38,
                reset_at: "2026-12-01T15:00:00Z".to_string(),
            },
            week_all: agent_wire::Limit {
                pct: 42,
                reset_at: "2026-12-07T00:00:00Z".to_string(),
            },
            week_model: agent_wire::Limit {
                pct: 29,
                reset_at: "2026-12-07T00:00:00Z".to_string(),
            },
            model_name: "opus".to_string(),
            extra_usage: Some(agent_wire::ExtraUsage {
                enabled: true,
                disabled_reason: String::new(),
                used_dollars: 12.5,
                limit_dollars: 100.0,
                pct: 12,
            }),
        }),
        glm: None,
        kimi: None,
        agy: Some(agent_wire::QuotaBars {
            plan: "pro".to_string(),
            bars: vec![agent_wire::QuotaBar {
                label: "daily".to_string(),
                pct: 22,
                reset_at: "2026-12-02T00:00:00Z".to_string(),
                used: 220,
                limit: 1000,
            }],
        }),
        openrouter: None,
        errors: std::collections::BTreeMap::new(),
    };

    (messages, sessions, friction, history, data, llm_usage)
}

pub(super) fn bench_build_host_view(num_agents: usize) -> agent_wire::HostView {
    let (messages, sessions, friction, history, data, llm_usage) =
        bench_build_shared_slices(num_agents);
    let lead_count = (num_agents / 5).max(1);
    let agents: Vec<agent_wire::AgentRow> = (0..num_agents)
        .map(|i| {
            let waiting = i.is_multiple_of(4);
            let parent = if i < lead_count {
                String::new()
            } else {
                format!("worker-{}", i % lead_count)
            };
            agent_wire::AgentRow {
                name: format!("worker-{i}"),
                parent,
                backend: if waiting { "agy" } else { "claude" }.to_string(),
                model: if waiting {
                    "gemini-2.5-pro"
                } else {
                    "claude-opus-4-6"
                }
                .to_string(),
                session: format!("agent-worker-{i}"),
                namespace: "agents".to_string(),
                status: if waiting {
                    "waiting"
                } else if i.is_multiple_of(3) {
                    "idle"
                } else {
                    "processing"
                }
                .to_string(),
                end_reason: String::new(),
                detail: if waiting {
                    "waiting on Bash permission prompt".to_string()
                } else {
                    "running cargo check across workspace crates".to_string()
                },
                event: if waiting {
                    "PermissionRequest"
                } else {
                    "PreToolUse"
                }
                .to_string(),
                tool: if waiting { "Bash" } else { "Read" }.to_string(),
                tool_input: if waiting {
                    bench_sample_tool_input(i)
                } else {
                    String::new()
                },
                since: "2026-12-01T12:15:00Z".to_string(),
                status_at: "2026-12-01T12:34:50Z".to_string(),
                created_at: "2026-12-01T09:00:00Z".to_string(),
                ended_at: String::new(),
                held: if i.is_multiple_of(7) { 2 } else { 0 },
                session_id: format!("01950000-0000-7000-8000-{i:012}"),
                transcript: format!("/workspace/sessions/proj/sess-{i:04}.jsonl"),
                harness: if waiting { "agy" } else { "claude" }.to_string(),
                transcript_size: 1_250_000 + (i as i64 * 65_536),
                transcript_mtime: "2026-12-01T12:34:56Z".to_string(),
                cwd: "/workspace/project".to_string(),
                flags: if waiting {
                    vec!["waiting_prompt".to_string()]
                } else {
                    Vec::new()
                },
                live: true,
                attached: Some(true),
                resumable: true,
                restart_state: String::new(),
                restart_gen: 0,
                restart_error: String::new(),
                practice_ver: 8,
                practice_stale: false,
            }
        })
        .collect();

    agent_wire::HostView {
        host: "bench-host".to_string(),
        bus_instance: "01950000-0000-7000-8000-000000000001".to_string(),
        host_ver: 4219,
        build: "v0.2.0-bench".to_string(),
        build_revision: "a".repeat(40),
        local_changes: false,
        reachable: true,
        error: String::new(),
        slices: agent_wire::Slice::HOST_ALL.to_vec(),
        agents,
        departed_omitted: 0,
        messages,
        termd_namespaces: vec!["agents".to_string(), "default".to_string()],
        sessions,
        sessions_omitted: 0,
        usage_pending: 0,
        friction,
        history,
        data,
        llm_usage: Some(llm_usage),
        practice_ver: 8,
        practice_applied_ver: 8,
        practice_drift: false,
        roster: None,
    }
}
