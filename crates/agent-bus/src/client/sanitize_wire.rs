//! Exhaustive, in-place terminal control-character sanitizers for typed
//! [`agent_wire::HostView`] and [`FleetHost`] wire replies.
//!
//! Every struct is destructured exhaustively with zero `..` wildcards and every
//! scalar field is witnessed via [`super::sanitize::assert_clean_scalar`] so
//! adding a string or map field to any wire type fails to compile until
//! sanitized here.

use agent_wire::text::sanitize_terminal_in_place;

use crate::contract::FleetHost;

use super::sanitize::{
    assert_clean_scalar, clean_btree_keys, clean_opt_string, clean_tool_input_in_place,
    clean_vec_string,
};

fn clean_tokens(t: &mut agent_wire::Tokens) {
    let agent_wire::Tokens {
        input,
        output,
        cache_read,
        cache_creation,
        calls,
    } = t;
    assert_clean_scalar(input);
    assert_clean_scalar(output);
    assert_clean_scalar(cache_read);
    assert_clean_scalar(cache_creation);
    assert_clean_scalar(calls);
}

fn clean_footprint(f: &mut agent_wire::Footprint) {
    let agent_wire::Footprint { count, bytes } = f;
    assert_clean_scalar(count);
    assert_clean_scalar(bytes);
}

fn clean_usage(u: &mut agent_wire::Usage) {
    let agent_wire::Usage {
        tokens,
        context_tokens,
        compactions,
        by_model,
    } = u;
    clean_tokens(tokens);
    assert_clean_scalar(context_tokens);
    assert_clean_scalar(compactions);
    clean_btree_keys(by_model, clean_tokens);
}

fn clean_limit(l: &mut agent_wire::Limit) {
    let agent_wire::Limit { pct, reset_at } = l;
    assert_clean_scalar(pct);
    sanitize_terminal_in_place(reset_at);
}

fn clean_extra_usage(e: &mut agent_wire::ExtraUsage) {
    let agent_wire::ExtraUsage {
        enabled,
        disabled_reason,
        used_dollars,
        limit_dollars,
        pct,
    } = e;
    assert_clean_scalar(enabled);
    sanitize_terminal_in_place(disabled_reason);
    assert_clean_scalar(used_dollars);
    assert_clean_scalar(limit_dollars);
    assert_clean_scalar(pct);
}

fn clean_claude_limits(c: &mut agent_wire::ClaudeLimits) {
    let agent_wire::ClaudeLimits {
        plan,
        session,
        week_all,
        week_model,
        model_name,
        extra_usage,
    } = c;
    sanitize_terminal_in_place(plan);
    clean_limit(session);
    clean_limit(week_all);
    clean_limit(week_model);
    sanitize_terminal_in_place(model_name);
    if let Some(ex) = extra_usage {
        clean_extra_usage(ex);
    }
}

fn clean_quota_bar(b: &mut agent_wire::QuotaBar) {
    let agent_wire::QuotaBar {
        label,
        pct,
        reset_at,
        used,
        limit,
    } = b;
    sanitize_terminal_in_place(label);
    assert_clean_scalar(pct);
    sanitize_terminal_in_place(reset_at);
    assert_clean_scalar(used);
    assert_clean_scalar(limit);
}

fn clean_quota_bars(q: &mut agent_wire::QuotaBars) {
    let agent_wire::QuotaBars { plan, bars } = q;
    sanitize_terminal_in_place(plan);
    for b in bars {
        clean_quota_bar(b);
    }
}

fn clean_money_usage(m: &mut agent_wire::MoneyUsage) {
    let agent_wire::MoneyUsage {
        label,
        used,
        limit,
        remaining,
        currency,
    } = m;
    sanitize_terminal_in_place(label);
    assert_clean_scalar(used);
    assert_clean_scalar(limit);
    assert_clean_scalar(remaining);
    sanitize_terminal_in_place(currency);
}

fn clean_llm_usage(u: &mut agent_wire::LlmUsage) {
    let agent_wire::LlmUsage {
        path,
        error,
        captured_at,
        claude,
        glm,
        kimi,
        agy,
        openrouter,
        errors,
    } = u;
    sanitize_terminal_in_place(path);
    sanitize_terminal_in_place(error);
    sanitize_terminal_in_place(captured_at);
    if let Some(c) = claude {
        clean_claude_limits(c);
    }
    if let Some(q) = glm {
        clean_quota_bars(q);
    }
    if let Some(q) = kimi {
        clean_quota_bars(q);
    }
    if let Some(q) = agy {
        clean_quota_bars(q);
    }
    if let Some(o) = openrouter {
        clean_money_usage(o);
    }
    clean_btree_keys(errors, sanitize_terminal_in_place);
}

fn clean_message_line(m: &mut agent_wire::MessageLine) {
    let agent_wire::MessageLine {
        r#type,
        id,
        msg,
        origin,
        from,
        to,
        at,
        state,
        via,
        preview,
    } = m;
    sanitize_terminal_in_place(r#type);
    assert_clean_scalar(id);
    sanitize_terminal_in_place(msg);
    sanitize_terminal_in_place(origin);
    sanitize_terminal_in_place(from);
    sanitize_terminal_in_place(to);
    assert_clean_scalar(at);
    sanitize_terminal_in_place(state);
    sanitize_terminal_in_place(via);
    sanitize_terminal_in_place(preview);
}

fn clean_session_row(s: &mut agent_wire::SessionRow) {
    let agent_wire::SessionRow {
        session_id,
        harness,
        path,
        size,
        mtime,
        cwd,
        project,
        title,
        model,
        git_branch,
        agent,
        parent_session,
        status,
        end_reason,
        state,
        stale,
        untracked,
        usage,
        usage_with_subagents,
    } = s;
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(harness);
    sanitize_terminal_in_place(path);
    assert_clean_scalar(size);
    sanitize_terminal_in_place(mtime);
    sanitize_terminal_in_place(cwd);
    sanitize_terminal_in_place(project);
    sanitize_terminal_in_place(title);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(git_branch);
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(parent_session);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    assert_clean_scalar(state);
    assert_clean_scalar(stale);
    assert_clean_scalar(untracked);
    if let Some(u) = usage {
        clean_usage(u);
    }
    if let Some(t) = usage_with_subagents {
        clean_tokens(t);
    }
}

fn clean_friction_row(f: &mut agent_wire::FrictionRow) {
    let agent_wire::FrictionRow {
        id,
        item_id,
        kind,
        status,
        summary,
        detail,
        filed_by,
        created_at,
        votes,
        links,
        resolution,
        practice_path,
    } = f;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(item_id);
    sanitize_terminal_in_place(kind);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(summary);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(filed_by);
    sanitize_terminal_in_place(created_at);
    assert_clean_scalar(votes);
    clean_vec_string(links);
    sanitize_terminal_in_place(resolution);
    sanitize_terminal_in_place(practice_path);
}

fn clean_history_row(h: &mut agent_wire::HistoryRow) {
    let agent_wire::HistoryRow {
        at,
        agent,
        args,
        exit_code,
        duration_ms,
        error,
    } = h;
    sanitize_terminal_in_place(at);
    sanitize_terminal_in_place(agent);
    clean_vec_string(args);
    assert_clean_scalar(exit_code);
    assert_clean_scalar(duration_ms);
    sanitize_terminal_in_place(error);
}

fn clean_backup(b: &mut agent_wire::Backup) {
    let agent_wire::Backup { path, bytes, at } = b;
    sanitize_terminal_in_place(path);
    assert_clean_scalar(bytes);
    sanitize_terminal_in_place(at);
}

fn clean_data_report(d: &mut agent_wire::DataReport) {
    let agent_wire::DataReport {
        dir,
        db_bytes,
        logs_bytes,
        departed_logs_bytes,
        departed_logs,
        tables,
        transcripts,
        backups,
        untracked,
    } = d;
    sanitize_terminal_in_place(dir);
    assert_clean_scalar(db_bytes);
    assert_clean_scalar(logs_bytes);
    assert_clean_scalar(departed_logs_bytes);
    assert_clean_scalar(departed_logs);
    clean_btree_keys(tables, |v| assert_clean_scalar(v));
    clean_btree_keys(transcripts, clean_footprint);
    for b in backups {
        clean_backup(b);
    }
    assert_clean_scalar(untracked);
}

fn clean_agent_row(a: &mut agent_wire::AgentRow) {
    let agent_wire::AgentRow {
        name,
        parent,
        backend,
        model,
        session,
        namespace,
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        since,
        status_at,
        created_at,
        ended_at,
        held,
        session_id,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        cwd,
        flags,
        live,
        attached,
        resumable,
        restart_state,
        restart_gen,
        restart_error,
        practice_ver,
        practice_stale,
    } = a;
    sanitize_terminal_in_place(name);
    sanitize_terminal_in_place(parent);
    sanitize_terminal_in_place(backend);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(session);
    sanitize_terminal_in_place(namespace);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(event);
    sanitize_terminal_in_place(tool);
    clean_tool_input_in_place(tool_input);
    sanitize_terminal_in_place(since);
    sanitize_terminal_in_place(status_at);
    sanitize_terminal_in_place(created_at);
    sanitize_terminal_in_place(ended_at);
    assert_clean_scalar(held);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(transcript);
    sanitize_terminal_in_place(harness);
    assert_clean_scalar(transcript_size);
    sanitize_terminal_in_place(transcript_mtime);
    sanitize_terminal_in_place(cwd);
    clean_vec_string(flags);
    assert_clean_scalar(live);
    assert_clean_scalar(attached);
    assert_clean_scalar(resumable);
    sanitize_terminal_in_place(restart_state);
    assert_clean_scalar(restart_gen);
    sanitize_terminal_in_place(restart_error);
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_stale);
}

fn clean_spawn_default(d: &mut agent_wire::SpawnDefault) {
    let agent_wire::SpawnDefault { model, effort } = d;
    clean_opt_string(model);
    clean_opt_string(effort);
}

fn clean_roster_pick_default(p: &mut agent_wire::RosterPickDefault) {
    let agent_wire::RosterPickDefault {
        key,
        harness,
        model,
        effort,
        why,
    } = p;
    sanitize_terminal_in_place(key);
    sanitize_terminal_in_place(harness);
    clean_opt_string(model);
    clean_opt_string(effort);
    clean_opt_string(why);
}

fn clean_roster_view_entry(e: &mut agent_wire::RosterViewEntry) {
    let agent_wire::RosterViewEntry {
        key,
        harness,
        model,
        effort,
        available,
        unavailable,
        speed,
        cost,
        tasks,
    } = e;
    sanitize_terminal_in_place(key);
    sanitize_terminal_in_place(harness);
    sanitize_terminal_in_place(model);
    clean_opt_string(effort);
    assert_clean_scalar(available);
    clean_opt_string(unavailable);
    clean_opt_string(speed);
    clean_opt_string(cost);
    clean_vec_string(tasks);
}

fn clean_roster_view(r: &mut agent_wire::RosterView) {
    let agent_wire::RosterView {
        harnesses,
        entries,
        defaults,
        recommended,
    } = r;
    clean_vec_string(harnesses);
    for e in entries {
        clean_roster_view_entry(e);
    }
    clean_btree_keys(defaults, clean_spawn_default);
    if let Some(rec) = recommended {
        clean_roster_pick_default(rec);
    }
}

/// Sanitizes every string, map key, and nested JSON `tool_input` field of a
/// typed [`agent_wire::HostView`] in place without a `serde_json::Value` DOM
/// round-trip. Uses compile-time-exhaustive destructuring (zero `..` wildcards).
pub(super) fn clean_host_view(v: &mut agent_wire::HostView) {
    let agent_wire::HostView {
        host,
        bus_instance,
        host_ver,
        build,
        build_revision,
        local_changes,
        reachable,
        error,
        slices,
        agents,
        departed_omitted,
        messages,
        termd_namespaces,
        sessions,
        sessions_omitted,
        usage_pending,
        friction,
        history,
        data,
        llm_usage,
        practice_ver,
        practice_applied_ver,
        practice_drift,
        roster,
    } = v;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(bus_instance);
    assert_clean_scalar(host_ver);
    sanitize_terminal_in_place(build);
    sanitize_terminal_in_place(build_revision);
    assert_clean_scalar(local_changes);
    assert_clean_scalar(reachable);
    sanitize_terminal_in_place(error);
    assert_clean_scalar(slices);
    for a in agents {
        clean_agent_row(a);
    }
    assert_clean_scalar(departed_omitted);
    for m in messages {
        clean_message_line(m);
    }
    for ns in termd_namespaces {
        sanitize_terminal_in_place(ns);
    }
    for s in sessions {
        clean_session_row(s);
    }
    assert_clean_scalar(sessions_omitted);
    assert_clean_scalar(usage_pending);
    for f in friction {
        clean_friction_row(f);
    }
    for h in history {
        clean_history_row(h);
    }
    clean_data_report(data);
    if let Some(u) = llm_usage {
        clean_llm_usage(u);
    }
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_applied_ver);
    assert_clean_scalar(practice_drift);
    if let Some(r) = roster {
        clean_roster_view(r);
    }
}

fn clean_fleet_agent(a: &mut agent_wire::FleetAgent) {
    let agent_wire::FleetAgent {
        name,
        session,
        namespace,
        spawned_by,
        backend,
        model,
        effort,
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        since,
        status_at,
        created_at,
        ended_at,
        held,
        oldest_held,
        oldest_held_from,
        session_id,
        session_name,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        cwd,
        flags,
        children,
        live,
        attached,
        resumable,
        practice_ver,
        practice_stale,
        cli_version,
        cli_stale,
        restart_state,
        restart_gen,
        restart_error,
    } = a;
    sanitize_terminal_in_place(name);
    sanitize_terminal_in_place(session);
    sanitize_terminal_in_place(namespace);
    sanitize_terminal_in_place(spawned_by);
    sanitize_terminal_in_place(backend);
    sanitize_terminal_in_place(model);
    sanitize_terminal_in_place(effort);
    sanitize_terminal_in_place(status);
    sanitize_terminal_in_place(end_reason);
    sanitize_terminal_in_place(detail);
    sanitize_terminal_in_place(event);
    sanitize_terminal_in_place(tool);
    clean_tool_input_in_place(tool_input);
    assert_clean_scalar(since);
    assert_clean_scalar(status_at);
    assert_clean_scalar(created_at);
    assert_clean_scalar(ended_at);
    assert_clean_scalar(held);
    assert_clean_scalar(oldest_held);
    sanitize_terminal_in_place(oldest_held_from);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(session_name);
    sanitize_terminal_in_place(transcript);
    sanitize_terminal_in_place(harness);
    assert_clean_scalar(transcript_size);
    assert_clean_scalar(transcript_mtime);
    sanitize_terminal_in_place(cwd);
    clean_vec_string(flags);
    for c in children {
        clean_fleet_agent(c);
    }
    assert_clean_scalar(live);
    assert_clean_scalar(attached);
    assert_clean_scalar(resumable);
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_stale);
    sanitize_terminal_in_place(cli_version);
    assert_clean_scalar(cli_stale);
    sanitize_terminal_in_place(restart_state);
    assert_clean_scalar(restart_gen);
    sanitize_terminal_in_place(restart_error);
}

fn clean_focus_event(f: &mut agent_wire::FocusEvent) {
    let agent_wire::FocusEvent {
        host,
        agent,
        session,
        at,
        by,
    } = f;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(session);
    assert_clean_scalar(at);
    sanitize_terminal_in_place(by);
}

fn clean_client_focus(cf: &mut agent_wire::ClientFocus) {
    let agent_wire::ClientFocus {
        host,
        target_host,
        client,
        ns,
        terminal,
        session,
        agent,
        for_bot,
        at,
        cleared,
    } = cf;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(target_host);
    sanitize_terminal_in_place(client);
    sanitize_terminal_in_place(ns);
    sanitize_terminal_in_place(terminal);
    sanitize_terminal_in_place(session);
    clean_opt_string(agent);
    clean_opt_string(for_bot);
    assert_clean_scalar(at);
    assert_clean_scalar(cleared);
}

fn clean_fleet_job(j: &mut agent_wire::FleetJob) {
    let agent_wire::FleetJob {
        id,
        script,
        by,
        started_at,
        unit,
        memory_max,
    } = j;
    assert_clean_scalar(id);
    sanitize_terminal_in_place(script);
    sanitize_terminal_in_place(by);
    assert_clean_scalar(started_at);
    sanitize_terminal_in_place(unit);
    sanitize_terminal_in_place(memory_max);
}

fn clean_fleet_handoff(h: &mut agent_wire::FleetHandoff) {
    let agent_wire::FleetHandoff {
        agent,
        path,
        doc_at,
        commit_at,
        error,
    } = h;
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(path);
    assert_clean_scalar(doc_at);
    assert_clean_scalar(commit_at);
    sanitize_terminal_in_place(error);
}

fn clean_fleet_friction(f: &mut agent_wire::FleetFriction) {
    let agent_wire::FleetFriction { open, by_kind } = f;
    assert_clean_scalar(open);
    clean_btree_keys(by_kind, |v| assert_clean_scalar(v));
}

fn clean_fleet_long_session(ls: &mut agent_wire::FleetLongSession) {
    let agent_wire::FleetLongSession {
        agent,
        session_id,
        backend,
        started_at,
        compactions,
    } = ls;
    sanitize_terminal_in_place(agent);
    sanitize_terminal_in_place(session_id);
    sanitize_terminal_in_place(backend);
    assert_clean_scalar(started_at);
    assert_clean_scalar(compactions);
}

fn clean_fleet_report(r: &mut agent_wire::FleetReport) {
    let agent_wire::FleetReport {
        agents_by_status,
        agents_by_backend,
        sessions_7d_by_harness,
        messages_per_day_7d,
        friction_open_by_kind,
        friction_resolved_by_kind,
        long_sessions,
    } = r;
    clean_btree_keys(agents_by_status, |v| assert_clean_scalar(v));
    clean_btree_keys(agents_by_backend, |v| assert_clean_scalar(v));
    clean_btree_keys(sessions_7d_by_harness, |v| assert_clean_scalar(v));
    clean_btree_keys(messages_per_day_7d, |v| assert_clean_scalar(v));
    clean_btree_keys(friction_open_by_kind, |v| assert_clean_scalar(v));
    clean_btree_keys(friction_resolved_by_kind, |v| assert_clean_scalar(v));
    for ls in long_sessions {
        clean_fleet_long_session(ls);
    }
}

/// Sanitizes every string, map key, nested child agent, and JSON `tool_input`
/// field of a typed [`FleetHost`] in place without a `serde_json::Value` DOM
/// round-trip. Uses compile-time-exhaustive destructuring (zero `..` wildcards).
pub(super) fn clean_fleet_host(h: &mut FleetHost) {
    let FleetHost {
        host,
        bus_instance,
        host_ver,
        build,
        build_revision,
        local_changes,
        reachable,
        error,
        slices,
        agents,
        departed_omitted,
        focus,
        client_focus,
        jobs,
        handoffs,
        friction,
        report,
        practice_ver,
        practice_applied_ver,
        practice_drift,
        messages,
        sessions,
        sessions_omitted,
        usage_pending,
        history,
        data,
        llm_usage,
        outbox,
        busd_stale_binary,
        termd_exe_drift,
    } = h;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(bus_instance);
    assert_clean_scalar(host_ver);
    sanitize_terminal_in_place(build);
    sanitize_terminal_in_place(build_revision);
    assert_clean_scalar(local_changes);
    assert_clean_scalar(reachable);
    sanitize_terminal_in_place(error);
    assert_clean_scalar(slices);
    for a in agents {
        clean_fleet_agent(a);
    }
    assert_clean_scalar(departed_omitted);
    if let Some(f) = focus {
        clean_focus_event(f);
    }
    for cf in client_focus {
        clean_client_focus(cf);
    }
    for j in jobs {
        clean_fleet_job(j);
    }
    for ho in handoffs {
        clean_fleet_handoff(ho);
    }
    if let Some(fr) = friction {
        clean_fleet_friction(fr);
    }
    if let Some(r) = report {
        clean_fleet_report(r);
    }
    assert_clean_scalar(practice_ver);
    assert_clean_scalar(practice_applied_ver);
    assert_clean_scalar(practice_drift);
    for m in messages {
        clean_message_line(m);
    }
    for s in sessions {
        clean_session_row(s);
    }
    assert_clean_scalar(sessions_omitted);
    assert_clean_scalar(usage_pending);
    for row in history {
        clean_history_row(row);
    }
    if let Some(d) = data {
        clean_data_report(d);
    }
    if let Some(u) = llm_usage {
        clean_llm_usage(u);
    }
    if let Some(agent_wire::FleetOutbox { waiting, refused }) = outbox {
        assert_clean_scalar(waiting);
        assert_clean_scalar(refused);
    }
    assert_clean_scalar(busd_stale_binary);
    clean_vec_string(termd_exe_drift);
}

fn clean_doctor_check(c: &mut agent_wire::DoctorCheck) {
    let agent_wire::DoctorCheck {
        id,
        status,
        summary,
        detail,
        fix_hint,
    } = c;
    sanitize_terminal_in_place(id);
    assert_clean_scalar(status);
    sanitize_terminal_in_place(summary);
    clean_opt_string(detail);
    clean_opt_string(fix_hint);
}

/// Sanitizes every string field of a typed [`agent_wire::DoctorReport`] in
/// place and recounts `warnings`/`failures` directly from `checks` so a peer
/// cannot forge mismatched summary totals.
pub(super) fn clean_doctor_report(r: &mut agent_wire::DoctorReport) {
    let agent_wire::DoctorReport {
        host,
        os,
        ok,
        warnings,
        failures,
        checks,
        error,
    } = r;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(os);
    assert_clean_scalar(ok);
    assert_clean_scalar(warnings);
    assert_clean_scalar(failures);
    for c in checks.iter_mut() {
        clean_doctor_check(c);
    }
    sanitize_terminal_in_place(error);

    let counted_warnings = checks
        .iter()
        .filter(|c| c.status == agent_wire::DoctorStatus::Warn)
        .count();
    let counted_failures = checks
        .iter()
        .filter(|c| c.status == agent_wire::DoctorStatus::Fail)
        .count();
    *warnings = counted_warnings;
    if error.is_empty() {
        *failures = counted_failures;
        if counted_failures > 0 {
            *ok = false;
        }
    } else {
        *failures = counted_failures.max(1);
        *ok = false;
    }
}

/// Sanitizes every string field of a typed [`agent_wire::PracticeApplyResponse`]
/// in place.
pub(crate) fn clean_practice_apply_response(r: &mut agent_wire::PracticeApplyResponse) {
    let agent_wire::PracticeApplyResponse {
        host,
        store_id,
        practice_ver,
        content_sha256,
        dry_run,
        harnesses,
        changes,
        conflicts,
        error,
    } = r;
    sanitize_terminal_in_place(host);
    sanitize_terminal_in_place(store_id);
    assert_clean_scalar(practice_ver);
    sanitize_terminal_in_place(content_sha256);
    assert_clean_scalar(dry_run);
    clean_vec_string(harnesses);
    for ch in changes {
        match ch {
            agent_wire::PracticeApplyChange::Write {
                path,
                harness,
                bytes,
                backup,
            } => {
                sanitize_terminal_in_place(path);
                sanitize_terminal_in_place(harness);
                assert_clean_scalar(bytes);
                clean_opt_string(backup);
            }
            agent_wire::PracticeApplyChange::Link {
                link,
                target,
                harness,
                backup,
            } => {
                sanitize_terminal_in_place(link);
                sanitize_terminal_in_place(target);
                sanitize_terminal_in_place(harness);
                clean_opt_string(backup);
            }
            agent_wire::PracticeApplyChange::Remove { path, harness }
            | agent_wire::PracticeApplyChange::Unchanged { path, harness } => {
                sanitize_terminal_in_place(path);
                sanitize_terminal_in_place(harness);
            }
        }
    }
    clean_vec_string(conflicts);
    sanitize_terminal_in_place(error);
}
