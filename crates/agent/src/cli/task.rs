//! `agent task` — fleet work items backed by the store host (`docs/TASKS.md` section 3).

mod artifacts;
mod config;
mod format;
mod install;
mod land_check;
mod land_exec;
mod land_match;
mod mutate;
mod preflight;
mod query;
mod update;

use std::str::FromStr as _;

use agent_base::config::parse_task_budget;
use agent_bus::{TaskItem, TaskOutcome, TaskState};
use agent_source::PersonOnly;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;
use super::task_route::{clean_line, is_agent_or_ai_caller};

pub use config::{
    CONFIG, CONFIG_CHECKS, CONFIG_CHECKS_RM, CONFIG_CHECKS_SET, CONFIG_SHOW, CONFIG_SOURCES,
    CONFIG_SOURCES_RM, CONFIG_SOURCES_SET, CONFIG_SOURCES_SHOW, ConfigChecksRmArgs,
    ConfigChecksSetArgs, ConfigShowArgs, ConfigSourcesRmArgs, ConfigSourcesSetArgs,
    ConfigSourcesShowArgs, config_checks_def, config_checks_rm_def, config_checks_set_def,
    config_def, config_show_def, config_sources_def, config_sources_rm_def, config_sources_set_def,
    config_sources_show_def, run_config_checks_rm, run_config_checks_set, run_config_show,
    run_config_sources_rm, run_config_sources_set, run_config_sources_show,
};
pub use install::{
    CHECK, CheckArgs, INSTALL_CHECK, InstallCheckArgs, RECORD_INSTALL, RecordInstallArgs,
    check_def, install_check_def, record_install_def, run_check, run_install_check,
    run_record_install,
};
pub use land_check::{LAND_CHECK, LandCheckArgs, land_check_def, run_land_check};
pub use mutate::{
    BLOCK, BlockArgs, CLAIM, CREATE, ClaimArgs, CreateArgs, DONE, DoneArgs, NOTE, NoteArgs,
    REVIEW, ReviewArgs, block_def, claim_def, create_def, done_def, note_def, review_def,
    run_block, run_claim, run_create, run_done, run_note, run_review,
};
pub use preflight::{
    CheckStatus, PREFLIGHT, PUSH_SCAN_REMINDER, PreflightArgs, PreflightCheck, PreflightMode,
    PreflightReport, preflight_def, run_preflight,
};
pub use artifacts::{ARTIFACTS, ArtifactsArgs, artifacts_def, run_artifacts};
pub use query::{
    EXPORT, ExportArgs, IMPORT, ImportArgs, LIST, ListArgs, RECONCILE, ReconcileArgs, SHOW,
    ShowArgs, export_def, import_def, list_def, reconcile_def, run_export, run_import, run_list,
    run_reconcile, run_show, show_def,
};
pub use update::{UPDATE, UpdateArgs, run_update, update_def};

// Crate-internal re-exports used by `run.rs` and tests.
pub(crate) use install::{collect_batch_child_proofs, format_batch_check_summary};

#[cfg(test)]
pub(crate) use config::format_task_config;
#[cfg(test)]
pub(crate) use format::{format_task_detail, format_task_table, format_task_table_with};
#[cfg(test)]
pub(crate) use land_check::trailer_task_ids;

// `agent task`

pub const DOC: Doc = Doc {
    use_line: "task",
    short: "Track fleet work items, verified revision refs, and cleanup artifacts",
    long: r#"Task manages fleet work items stored on the task-store host (usually the
hub) and reached from any linked host over the agent bus.

States are open, active, blocked, done and cancelled: `claim` makes a task
active, `done` closes it with a resolution, and a report (`kind=report`, filed
by `agent friction add`) closes when the tasks that resolve it are done.
Checks, landings and installs are badges on a task, not states. Revision
references are optional; when attached via `task update --revision`, revisions
are verified locally against a checkout on the caller's host. Items on the
store's own host take short ids (`t12`).

`agent run --task <id> [--dir DIR] <check-script>` runs the source's registered
promoted check and, on a pass, stamps the task's check badge at the head
revision (`agent task check <id> --job <n>` re-sends from a local job record).
`agent task land-check` moves tasks to done when their commits land (a `Task:`
trailer, or a passing check whose head is on the published line)."#,
    example: r#"  agent task create "Wall edges phase 4" --source glyph3d-rs --targets laptop
  agent task list --state open --source glyph3d-rs
  agent task claim t1
  agent task update t1 --source glyph3d-rs --line feat --revision 60c8777e --note "ready"
  agent run --task t1 --dir /srv/glyph3d-rs glyph3d-check
  agent task done t1 --resolution "wall edges land in 60c8777e"
  agent task show t1"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            create_def(),
            claim_def(),
            update_def(),
            review_def(),
            check_def(),
            preflight_def(),
            land_check_def(),
            install_check_def(),
            reconcile_def(),
            record_install_def(),
            block_def(),
            done_def(),
            list_def(),
            show_def(),
            note_def(),
            super::task_watch::watch_def(),
            super::task_outbox::outbox_def(),
            super::task_outbox::requeue_def(),
            artifacts_def(),
            export_def(),
            import_def(),
            config_def(),
        ],
    )
}

/// Single reviewed workspace file constructing [`PersonOnly`] for interactive
/// person-only operations such as `--refresh` and `--rescan-from` (enforced by
/// `agent-source`'s guard test).
fn require_person_capability(ctx: &Ctx, agent_refusal: &str) -> anyhow::Result<PersonOnly> {
    if is_agent_or_ai_caller(ctx) {
        anyhow::bail!("{agent_refusal}");
    }
    PersonOnly::from_person_check(ctx.is_person())
}

/// Constructs a [`PersonOnly`] capability for `--refresh` when requested.
fn refresh_capability(ctx: &Ctx, refresh: bool) -> anyhow::Result<Option<PersonOnly>> {
    if !refresh {
        return Ok(None);
    }
    require_person_capability(
        ctx,
        "--refresh triggers a network refresh (which can execute source-configured helpers) and is refused for agents: ask a person to refresh, or sync by hand",
    )
    .map(Some)
}

/// `--if-version N` (or the hidden `--version N`): `Some(N)` when given.
fn if_version(ctx: &Ctx, n: i64) -> Option<i64> {
    (ctx.changed("if-version") || n > 0).then_some(n)
}

/// Parses `--state` into a `TaskState`.
fn parse_cli_state(raw: &str) -> anyhow::Result<Option<TaskState>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    Ok(Some(TaskState::from_str(raw)?))
}

/// Parses `--outcome` (empty: none).
fn parse_cli_outcome(raw: &str) -> anyhow::Result<Option<TaskOutcome>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    Ok(Some(TaskOutcome::from_str(raw)?))
}

/// Parses `--budget <dur|none>` (empty: omit and keep default/existing value).
fn parse_cli_budget(ctx: &Ctx, flag: &str, raw: &str) -> anyhow::Result<Option<i64>> {
    let trimmed = raw.trim();
    if !ctx.changed(flag) && trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.is_empty() {
        anyhow::bail!("--{flag} cannot be empty (use \"none\" to disable)");
    }
    Ok(Some(parse_task_budget(trimmed)?))
}

/// Emits the factual 1-line live task meter to stderr when `!ctx.quiet()`.
fn emit_task_meter(ctx: &Ctx, item: &TaskItem) {
    if ctx.quiet() {
        return;
    }
    if let Some(meter) = agent_fleet::reconcile::format_task_meter(item, agent_bus::time_now()) {
        ctx.write_err_best_effort(&format!("{meter}\n"));
    }
}

fn short_sha(s: &str, n: usize) -> String {
    clean_line(s).chars().take(n).collect()
}

fn non_empty(v: &[String]) -> Vec<String> {
    v.iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}
