//! Tests of `agent dream schedule` (docs/DREAMING.md; no Go file). None runs
//! systemctl: they render, dry-run, and read status with no timer written.
use std::path::Path;

use agent_dream::schedule::Recurrence;

use super::*;
#[cfg(not(target_os = "macos"))] // only the schedule test runs the CLI
use crate::cli::testenv::TestEnv;

#[test]
fn plans_render_units_and_commands() {
    let dir = Path::new("/units");
    let r = Recurrence::Daily { hour: 4, minute: 0 };
    let p = plan_on(dir, "/opt/rmuxai/bin/agent", "/usr/local/bin:/usr/bin", &r).unwrap();
    assert_eq!(p.write.len(), 2);
    assert_eq!(p.write[0].0, dir.join("rmuxai-dream.service"));
    let service = &p.write[0].1;
    assert!(
        service.contains("ExecStart=/opt/rmuxai/bin/agent dream run\n"),
        "{service}"
    );
    assert!(
        service.contains("WorkingDirectory=/opt/rmuxai/bin\n"),
        "{service}"
    );
    assert!(
        service.contains("Environment=PATH=/usr/local/bin:/usr/bin\n"),
        "{service}"
    );
    assert_eq!(p.write[1].0, dir.join("rmuxai-dream.timer"));
    assert!(p.write[1].1.contains("OnCalendar=*-*-* 04:00:00\n"));
    assert_eq!(described(&p.write[1].1).as_deref(), Some("daily at 04:00"));
    let cmds: Vec<String> = p.commands.iter().map(|c| c.join(" ")).collect();
    assert_eq!(
        cmds,
        [
            "systemctl --user daemon-reload",
            "systemctl --user enable --now rmuxai-dream.timer",
            "systemctl --user restart rmuxai-dream.timer",
        ]
    );

    let off = format_plan(&plan_off(dir));
    assert_eq!(
        off,
        "Would run: systemctl --user disable --now rmuxai-dream.timer\n\
         Would remove /units/rmuxai-dream.timer\n\
         Would remove /units/rmuxai-dream.service\n\
         Would run: systemctl --user daemon-reload\n"
    );
}

#[test]
fn plan_refuses_what_a_unit_would_misread() {
    let r = Recurrence::EveryHours(6);
    let dir = Path::new("/units");
    for (bin, path) in [
        ("/opt/my apps/agent", "/usr/bin"),
        ("/opt/agent", "/usr/bin:/opt/50%"),
        ("/opt/agent", ""),
        ("/opt/a\"gent", "/usr/bin"),
    ] {
        assert!(plan_on(dir, bin, path, &r).is_err(), "{bin:?} {path:?}");
    }
}

#[cfg(not(target_os = "macos"))]
fn run(env: &mut TestEnv, words: &[&str]) -> String {
    let (out, res) = env.run(words);
    res.unwrap_or_else(|e| panic!("{words:?}: {e:#}"));
    out
}

#[cfg(not(target_os = "macos"))]
fn run_err(env: &mut TestEnv, words: &[&str]) -> String {
    let (_, res) = env.run(words);
    format!("{:#}", res.expect_err(&format!("{words:?} succeeded")))
}

#[test]
#[cfg(not(target_os = "macos"))]
fn schedule_dry_run_status_and_refusals() {
    // The unit dir follows HOME, which a test that sets it (set_env) would change under
    // this one between unit_dir() here and the command's own read.
    let mut env = TestEnv::reads_env();
    let units = unit_dir().unwrap();

    // Nothing scheduled: status says so without asking systemd.
    let none =
        "Dreams aren't scheduled. agent dream schedule daily HH:MM (or every Nh) turns it on.\n";
    assert_eq!(run(&mut env, &["dream", "schedule"]), none);
    assert_eq!(run(&mut env, &["dream", "schedule", "status"]), none);

    // A bad schedule, and an empty scope, are refused.
    let e = run_err(&mut env, &["dream", "schedule", "weekly"]);
    assert!(e.contains("daily HH:MM, every Nh, off or status"), "{e}");
    let e = run_err(&mut env, &["dream", "schedule", "daily", "4"]);
    assert!(e.contains("like 04:00"), "{e}");
    let e = run_err(&mut env, &["dream", "schedule", "every", "6h", "--dry-run"]);
    assert!(e.contains("nothing is in the dream scope"), "{e}");

    // With a scope, --dry-run prints both units and the commands, and
    // writes nothing.
    let proj = env.dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    run(
        &mut env,
        &["dream", "scope", "add", &proj.to_string_lossy()],
    );
    let out = run(&mut env, &["dream", "schedule", "every", "6h", "--dry-run"]);
    let service = units.join("rmuxai-dream.service");
    let timer = units.join("rmuxai-dream.timer");
    for want in [
        format!("Would write {}:\n", service.display()),
        format!("Would write {}:\n", timer.display()),
        " dream run\n".to_string(),
        "  OnCalendar=*-*-* 00/6:00:00\n".to_string(),
        "Would run: systemctl --user daemon-reload\n".to_string(),
        "Would run: systemctl --user enable --now rmuxai-dream.timer\n".to_string(),
    ] {
        assert!(out.contains(&want), "missing {want:?} in:\n{out}");
    }
    assert!(!service.exists() && !timer.exists());

    let out = run(&mut env, &["dream", "schedule", "off", "--dry-run"]);
    assert!(
        out.contains(&format!("Would remove {}\n", timer.display())),
        "{out}"
    );
    assert_eq!(
        run(&mut env, &["dream", "schedule", "off"]),
        "Dreams aren't scheduled; nothing to turn off.\n"
    );
}

#[test]
fn launchd_dream_schedule_plans_render_cleanly() {
    let dir = Path::new("/tmp/test-launchagents");
    let r = Recurrence::EveryHours(6);
    let steps = plan_on_launchd(
        dir,
        501,
        "/opt/rmuxai/bin/agent",
        "/opt/rmuxai/bin:/usr/bin",
        &r,
    )
    .unwrap();
    assert_eq!(steps.len(), 3);
    let Step::Write(plist_path, plist) = &steps[0] else {
        panic!("expected plist write step");
    };
    assert_eq!(plist_path, &dir.join("com.rmuxai.dream.plist"));
    assert!(plist.contains("<key>StartCalendarInterval</key>"));
    assert!(plist.contains("<integer>12</integer>"));
    assert!(plist.contains("/Logs/com.rmuxai.dream.err"));
    let rendered = format_steps(&steps);
    assert!(rendered.contains("launchctl bootout gui/501/com.rmuxai.dream (wait until unloaded)"));
    assert!(rendered.contains(
        "Would run: launchctl bootstrap gui/501 /tmp/test-launchagents/com.rmuxai.dream.plist"
    ));

    let off = format_steps(&plan_off_launchd(dir, 501));
    assert!(off.contains("Would run: launchctl bootout gui/501/com.rmuxai.dream"));
    assert!(off.contains("Would remove /tmp/test-launchagents/com.rmuxai.dream.plist"));
}
