//! `agent dream sleep` and `agent dream wake`: dreams on the sleep model
//! (docs/DREAMING-SLEEP.md). A sleep dream is an ordinary Claude agent
//! told to look at the whole system and improve it, with direct access to
//! the disk and no permission prompts; the btrfs snapshot taken when it
//! starts is the undo, and its hook's light rail (agent_dream::rail) refuses
//! only a few things. It ends with `agent dream wake`, by its own hand or
//! at its deadline, which writes the morning report and sends it.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use agent_bus::Context;
use agent_dream::snapshot::{self, Config, TreeChanges};
use agent_service::SpawnOptions;
use agent_store::{DREAM_KIND_SLEEP, DREAM_OPEN, Dream, DreamOf, Time};
use chrono::{DateTime, Local, TimeDelta};

use super::command::{ArgRule, Def, Doc};
use super::dream::{STATE_KEY_DREAM, dream_agent_name, stamp_now};
use super::root::Ctx;

/// Who gets the morning report: a JSON list of agent names (`name@host`
/// for another host's), set by `agent dream sleep --report-to`.
pub const HOST_KEY_REPORT_TO: &str = "dream.report_to";

const DEFAULT_MODEL: &str = "claude-opus-5-5";
const DEFAULT_EFFORT: &str = "high";

fn wake_unit(id: i64) -> String {
    format!("gomuxai-dream-{id}-wake")
}

fn dream_dir(ctx: &Ctx, id: i64) -> PathBuf {
    Path::new(&ctx.data_dir())
        .join("dreams")
        .join(id.to_string())
}

fn local(t: &Time) -> DateTime<Local> {
    DateTime::from_timestamp_nanos(t.unix_nano()).with_timezone(&Local)
}

fn when(t: DateTime<Local>) -> String {
    t.format("%a %d %b %H:%M").to_string()
}

// `agent dream sleep`

pub const SLEEP: Doc = Doc {
    use_line: "sleep",
    short: "Start a sleep dream: an agent free on the disk, undone by a snapshot",
    long: r#"A sleep dream is an ordinary Claude agent, dream-<id>, told to look at the
whole system (the fleet, the repositories, friction, the index, sessions,
memory) and improve it. It works on the disk directly, with no permission
prompts. What makes that safe is the undo: sleep first takes snapshot <id>
of every tree in /etc/dream-snapshot.conf (agent dream snapshot), and a
dream doesn't start without one. Its hook keeps a light rail (no root, no
push to a default branch or of anything but dream/<id>/* branches, which
are push-scanned, no installs, nothing on the bus, the snapshots and live
services left alone) for it and every helper it spawns.

One dream at a time. It has --hours (default 4): a systemd timer runs agent
dream wake <id> --deadline then, which stops it and its helpers. Before
that it writes its report and runs agent dream wake itself. wake writes the
morning report and sends it to each --report-to (kept for later dreams).

--dry-run says what it would do and changes nothing."#,
    example: "  agent dream sleep --dry-run\n  agent dream sleep --hours 3 --report-to lead@laptop\n  agent dream sleep --model claude-fable-5-2 --effort xhigh",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SleepArgs {
    #[arg(long = "dry-run", help = "Say what it would do, and change nothing")]
    pub dry_run: bool,
    #[arg(
        long = "hours",
        value_name = "int",
        default_value_t = 4,
        help = "How long it may dream"
    )]
    pub hours: i64,
    #[arg(long = "model", value_name = "string", default_value = DEFAULT_MODEL, help = "The dreamer's model")]
    pub model: String,
    #[arg(long = "effort", value_name = "string", default_value = DEFAULT_EFFORT, help = "The dreamer's reasoning effort")]
    pub effort: String,
    #[arg(
        long = "report-to",
        value_name = "strings",
        value_delimiter = ',',
        help = "Who gets the morning report (agent names, name@host for another host's); kept for later dreams"
    )]
    pub report_to: Vec<String>,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn sleep_def() -> Def {
    leaf!(SLEEP, SleepArgs, run_sleep)
}

fn report_to(ctx: &Ctx) -> anyhow::Result<Vec<String>> {
    Ok(match ctx.store()?.get_host_state(HOST_KEY_REPORT_TO)? {
        Some(v) => serde_json::from_str(&v).unwrap_or_default(),
        None => Vec::new(),
    })
}

/// When the last sleep dream before `id` started, as the brief says it.
fn since(ctx: &Ctx, id: i64) -> anyhow::Result<String> {
    let last = ctx
        .store()?
        .list_dreams(0)?
        .into_iter()
        .filter(|d| d.kind == DREAM_KIND_SLEEP && d.id != id && !d.started_at.is_zero())
        .max_by_key(|d| d.id);
    Ok(match last {
        Some(d) => format!("{} (dream #{})", when(local(&d.started_at)), d.id),
        None => when(Local::now() - TimeDelta::days(7)),
    })
}

fn run_sleep(ctx: &Ctx, args: &SleepArgs) -> anyhow::Result<()> {
    if super::logs::in_dream(ctx) {
        anyhow::bail!("a dream doesn't start another: one dream at a time");
    }
    if !(1..=24).contains(&args.hours) {
        anyhow::bail!("--hours takes 1 to 24");
    }
    let store = ctx.store()?;
    // A sleep dream that woke itself leaves its agent idle: clean it up now.
    if !args.dry_run {
        for d in store.list_dreams(0)? {
            if d.kind != DREAM_KIND_SLEEP || d.status == DREAM_OPEN || d.agent.is_empty() {
                continue;
            }
            let mut agents = helpers_of(ctx, &d.agent)?;
            agents.push(d.agent.clone());
            for a in agents {
                if store.get_agent(&a)?.is_some() && ctx.service()?.cleanup(&a).is_ok() {
                    ctx.write_out(&format!(
                        "Cleaned up {a} (dream #{} is {}).\n",
                        d.id, d.status
                    ))?;
                }
            }
        }
    }
    if let Some(d) = store.open_dreams()?.into_iter().next() {
        anyhow::bail!(
            "dream #{} is open ({}): one dream at a time{}",
            d.id,
            d.agent,
            if d.kind == DREAM_KIND_SLEEP {
                format!("; agent dream wake {} ends it", d.id)
            } else {
                "; agent dream run moves it on".to_string()
            }
        );
    }
    let conf = super::dream_snapshot::config()?;
    let trees = conf
        .sources
        .iter()
        .map(|(_, p)| format!("`{}`", p.display()))
        .collect::<Vec<_>>()
        .join(", ");
    if !args.report_to.is_empty() && !args.dry_run {
        store.set_host_state(HOST_KEY_REPORT_TO, &serde_json::to_string(&args.report_to)?)?;
    }
    let to = if args.report_to.is_empty() {
        report_to(ctx)?
    } else {
        args.report_to.clone()
    };
    let to_s = if to.is_empty() {
        "nobody yet (--report-to names who)".to_string()
    } else {
        to.join(", ")
    };
    if args.dry_run {
        let check = snapshot::helper(&["check"]).unwrap_or_else(|e| format!("{e}\n"));
        return ctx.write_out(&format!(
            "Would take a snapshot of {trees}, then start dream-<id> on {} at effort {} for {} hours; its report would go to {to_s}.\nThe snapshot helper says:\n{check}",
            args.model, args.effort, args.hours
        ));
    }

    let host = ctx.cfg().host.clone();
    let d = store.open_dream_of_kind(&host, &DreamOf::sleep(), &[], dream_agent_name)?;
    // No snapshot, no dream.
    let taken = match super::dream_snapshot::take(d.id) {
        Ok(out) => out,
        Err(e) => {
            store.abandon_dream(d.id, &format!("abandoned: no snapshot, so no dream: {e:#}"))?;
            return Err(e.context(format!(
                "dream #{} needs its snapshot first (abandoned)",
                d.id
            )));
        }
    };
    match start_sleep(ctx, &d, args, &conf, &trees) {
        Ok(deadline) => {
            store.append_dream_diary(
                d.id,
                &format!(
                    "{} started on {} at effort {}; snapshot {} taken; wakes by {deadline}",
                    stamp_now(),
                    args.model,
                    args.effort,
                    d.id
                ),
            )?;
            ctx.write_out(&format!(
                "{}Started sleep dream #{}: agent {} ({} at effort {}), until {deadline}. Its report goes to {to_s} (agent dream wake {}).\n",
                taken, d.id, d.agent, args.model, args.effort, d.id
            ))
        }
        Err(e) => {
            let _ = store.abandon_dream(d.id, &format!("abandoned: couldn't start: {e:#}"));
            Err(e.context(format!(
                "starting dream #{} (abandoned; its snapshot stays)",
                d.id
            )))
        }
    }
}

/// Writes the brief, spawns the dreamer and sets its deadline; returns the
/// deadline as said.
fn start_sleep(
    ctx: &Ctx,
    d: &Dream,
    args: &SleepArgs,
    _conf: &Config,
    trees: &str,
) -> anyhow::Result<String> {
    let dir = dream_dir(ctx, d.id);
    std::fs::create_dir_all(&dir)
        .map_err(|e| anyhow::anyhow!("creating {}: {e}", dir.display()))?;
    let deadline = when(Local::now() + TimeDelta::hours(args.hours));
    let report = dir.join("report.md");
    let brief_text = format!(
        "You are {}, dreaming dream #{}, a sleep dream, on this host.\n\n{}",
        d.agent,
        d.id,
        agent_dream::brief_sleep(&agent_dream::SleepBrief {
            agent: &d.agent,
            id: d.id,
            trees,
            data_dir: &ctx.data_dir(),
            since: &since(ctx, d.id)?,
            deadline: &deadline,
            report: &report.to_string_lossy(),
        })
    );
    let brief = dir.join("brief.md");
    std::fs::write(&brief, brief_text)
        .map_err(|e| anyhow::anyhow!("writing {}: {e}", brief.display()))?;

    let opts = SpawnOptions {
        name: d.agent.clone(),
        backend: "claude".to_string(),
        task_file: brief.to_string_lossy().into_owned(),
        trust_workspace: true,
        spawned_by: ctx.non_interactive_caller_agent(),
        cwd: dir.to_string_lossy().into_owned(),
        model: args.model.clone(),
        effort: args.effort.clone(),
        // No prompts: nobody watches a dream. The hook's rail refuses what
        // it names, in this mode too.
        skip_permissions: true,
        state: vec![(STATE_KEY_DREAM.to_string(), d.id.to_string())],
        ..Default::default()
    };
    match &ctx.dream_spawns {
        Some(rec) => rec.lock().unwrap_or_else(|e| e.into_inner()).push(opts),
        None => {
            ctx.service()?.spawn(&Context::background(), opts)?;
            set_deadline(d.id, args.hours)?;
        }
    }
    Ok(deadline)
}

/// A transient systemd timer that wakes dream `id` after `hours`.
fn set_deadline(id: i64, hours: i64) -> anyhow::Result<()> {
    let exe = std::env::current_exe()?;
    let out = Command::new("systemd-run")
        .args(["--user", "--collect", "--quiet"])
        .arg(format!("--unit={}", wake_unit(id)))
        .arg(format!("--on-active={hours}h"))
        .arg("--timer-property=AccuracySec=1min")
        .arg(&exe)
        .args(["dream", "wake", &id.to_string(), "--deadline"])
        .output()?;
    if !out.status.success() {
        anyhow::bail!(
            "couldn't set the deadline timer ({}): stop it by hand with agent dream wake {id}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

// `agent dream wake`

pub const WAKE: Doc = Doc {
    use_line: "wake [<id>]",
    short: "End a sleep dream: write its morning report and send it",
    long: r#"Wake ends sleep dream <id> (by default the caller's own, else the open
one). The dreamer runs it when it is done; its deadline timer runs it with
--deadline; a person may run it any time. Run by anyone but the dreamer, it
stops the dreamer and the helpers it spawned. It then writes the morning
report (.gomuxai/dreams/<id>/morning.md): the dream's own report, the
dream/<id>/* branches it left, what changed on disk since its snapshot (by
anyone) and how to undo it; sends it to each --report-to agent given to
agent dream sleep, and shows a desktop notice where it can. The dream is
recorded as committed."#,
    example: "  agent dream wake\n  agent dream wake 14",
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct WakeArgs {
    #[arg(long = "deadline", help = "Woken by its timer: say it ran out of time")]
    pub deadline: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn wake_def() -> Def {
    leaf!(WAKE, WakeArgs, run_wake)
}

/// The agents below `top` (its helpers, theirs, ...), deepest first.
fn helpers_of(ctx: &Ctx, top: &str) -> anyhow::Result<Vec<String>> {
    let agents = ctx.store()?.list_agents()?;
    let mut out: Vec<String> = Vec::new();
    let mut frontier = vec![top.to_string()];
    while let Some(p) = frontier.pop() {
        for a in agents.iter().filter(|a| a.spawned_by == p) {
            if !out.contains(&a.name) {
                out.push(a.name.clone());
                frontier.push(a.name.clone());
            }
        }
    }
    out.reverse();
    Ok(out)
}

fn run_wake(ctx: &Ctx, args: &WakeArgs) -> anyhow::Result<()> {
    let store = ctx.store()?;
    let caller = ctx.caller_agent();
    let d = match args.args.first() {
        Some(a) => {
            let id: i64 = a
                .trim_start_matches('#')
                .parse()
                .map_err(|_| anyhow::anyhow!("{a:?} isn't a dream id"))?;
            store
                .get_dream(id)?
                .ok_or_else(|| anyhow::anyhow!("no dream #{id}"))?
        }
        None => match store.open_dream_of(&caller)? {
            Some(d) => d,
            None => store
                .open_dreams()?
                .into_iter()
                .find(|d| d.kind == DREAM_KIND_SLEEP)
                .ok_or_else(|| anyhow::anyhow!("no sleep dream is open (agent dream list)"))?,
        },
    };
    if d.kind != DREAM_KIND_SLEEP {
        anyhow::bail!(
            "dream #{} is a {} dream; wake ends sleep dreams",
            d.id,
            d.kind
        );
    }
    if d.status != DREAM_OPEN {
        return ctx.write_out(&format!(
            "Dream #{} is {} already; its report is {}.\n",
            d.id,
            d.status,
            dream_dir(ctx, d.id).join("morning.md").display()
        ));
    }
    let by_itself =
        !caller.is_empty() && (caller == d.agent || helpers_of(ctx, &d.agent)?.contains(&caller));
    let how = if args.deadline {
        "it ran out of time and its deadline woke it"
    } else if by_itself {
        "it woke itself"
    } else {
        "a person woke it"
    };
    // Stop the timer (when it isn't what runs this) and, unless the dream
    // runs this itself, the dreamer and its helpers.
    // (Tests record spawns instead of making them, and touch no timers,
    // hosts or desktop.)
    let live = ctx.dream_spawns.is_none();
    if !args.deadline && live {
        let _ = Command::new("systemctl")
            .args(["--user", "stop", "--quiet"])
            .arg(format!("{}.timer", wake_unit(d.id)))
            .status();
    }
    let mut stopped = Vec::new();
    {
        // Its helpers go either way; the dreamer itself only when someone
        // else wakes it (it can't clean itself up; the next sleep does).
        let mut agents = helpers_of(ctx, &d.agent)?;
        agents.retain(|a| *a != caller);
        if !by_itself {
            agents.push(d.agent.clone());
        }
        for a in agents {
            if store.get_agent(&a)?.is_some() && ctx.service()?.cleanup(&a).is_ok() {
                stopped.push(a);
            }
        }
    }
    let report = morning_report(ctx, &d, how)?;
    let path = dream_dir(ctx, d.id).join("morning.md");
    std::fs::write(&path, &report)
        .map_err(|e| anyhow::anyhow!("writing {}: {e}", path.display()))?;
    store.append_dream_diary(d.id, &format!("{} woke: {how}", stamp_now()))?;
    store.commit_dream(d.id)?;

    let mut out = format!(
        "Dream #{} is awake ({how}). Its morning report: {}\n",
        d.id,
        path.display()
    );
    if !stopped.is_empty() {
        let _ = writeln!(out, "Stopped {}.", stopped.join(", "));
    }
    let summary = format!(
        "Dream #{} is awake ({how}). Morning report on {}: {}\n\n{report}",
        d.id,
        ctx.cfg().host,
        path.display()
    );
    let exe = std::env::current_exe()?;
    for to in report_to(ctx)?.into_iter().filter(|_| live) {
        let st = Command::new(&exe)
            .args(["-q", "send", &to, &summary])
            .output();
        match st {
            Ok(o) if o.status.success() => {
                let _ = writeln!(out, "Sent it to {to}.");
            }
            Ok(o) => {
                let _ = writeln!(
                    out,
                    "Couldn't send it to {to}: {}",
                    String::from_utf8_lossy(&o.stderr).trim()
                );
            }
            Err(e) => {
                let _ = writeln!(out, "Couldn't send it to {to}: {e}");
            }
        }
    }
    if live {
        let _ = Command::new("notify-send")
            .arg("--app-name=agent")
            .arg(format!("Dream #{} is awake", d.id))
            .arg(format!(
                "{how}. The morning report is in {}",
                path.display()
            ))
            .output();
    }
    ctx.write_out(&out)
}

/// The morning report, as it goes out: the dream's own words first, then
/// what code can say for sure.
fn morning_report(ctx: &Ctx, d: &Dream, how: &str) -> anyhow::Result<String> {
    let dir = dream_dir(ctx, d.id);
    let mut b = format!(
        "# Dream #{} (sleep), {} to {}\n\n{how}.\n\n## In its own words\n\n",
        d.id,
        when(local(&d.started_at)),
        when(Local::now())
    );
    match std::fs::read_to_string(dir.join("report.md")) {
        Ok(t) if !t.trim().is_empty() => b += t.trim(),
        _ => b += "It wrote no report.",
    }
    b += "\n\n";
    match super::dream_snapshot::config() {
        Ok(conf) => {
            let mut trees: Vec<(PathBuf, TreeChanges)> = Vec::new();
            for (name, root) in &conf.sources {
                let snap = conf.snapshot_dir(d.id).join(name);
                if let Ok(t) = snapshot::changes(name, &snap, root) {
                    trees.push((root.clone(), t));
                }
            }
            b += &branches_section(d.id, &trees);
            b += &changes_section(d.id, &trees);
        }
        Err(e) => {
            let _ = writeln!(b, "## What changed\n\nNo snapshot to compare with: {e:#}\n");
        }
    }
    let diary = d.diary.trim();
    if !diary.is_empty() {
        let _ = write!(b, "## Its diary\n\n{diary}\n");
    }
    Ok(b)
}

fn branches_section(id: i64, trees: &[(PathBuf, TreeChanges)]) -> String {
    let prefix = format!("refs/heads/dream/{id}/");
    let mut b = String::from("## Branches it left\n\n");
    let mut any = false;
    for (root, t) in trees {
        for r in &t.repos {
            let repo = root.join(&r.path);
            for rc in r.refs.iter().filter(|rc| rc.name.starts_with(&prefix)) {
                let Some(tip) = &rc.after else { continue };
                let name = rc.name.trim_start_matches("refs/heads/");
                let log = Command::new("git")
                    .arg("-C")
                    .arg(&repo)
                    .args([
                        "log",
                        "--format=%h %s",
                        tip,
                        "--not",
                        "--remotes",
                        "--branches=main",
                        "--branches=master",
                    ])
                    .output()
                    .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                    .unwrap_or_default();
                let commits: Vec<&str> = log.lines().collect();
                let _ = writeln!(
                    b,
                    "- {} `{name}`: {} commit(s)",
                    repo.display(),
                    commits.len()
                );
                for c in commits.iter().take(10) {
                    let _ = writeln!(b, "  - {c}");
                }
                any = true;
            }
        }
    }
    if !any {
        b += "None.\n";
    }
    b.push('\n');
    b
}

fn changes_section(id: i64, trees: &[(PathBuf, TreeChanges)]) -> String {
    let mut b = format!(
        "## What changed on disk since its snapshot (by anyone)\n\n`agent dream changes {id}` lists it all; `agent dream undo {id} <path>` puts a path back.\n\n"
    );
    for (root, t) in trees {
        let count = |k: snapshot::Kind| t.files.iter().filter(|c| c.kind == k).count();
        let _ = writeln!(
            b,
            "- {}: {} added, {} modified, {} deleted; {} repositories' refs moved",
            root.display(),
            count(snapshot::Kind::Added),
            count(snapshot::Kind::Modified),
            count(snapshot::Kind::Deleted),
            t.repos.len()
        );
        for c in t.files.iter().take(15) {
            let _ = writeln!(b, "  - {} {}", c.kind.letter(), c.path);
        }
        if t.files.len() > 15 {
            let _ = writeln!(b, "  - ... and {} more", t.files.len() - 15);
        }
    }
    b.push('\n');
    b
}
