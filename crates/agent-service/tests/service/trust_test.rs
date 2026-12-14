//! Go tests/service/trust_test.go.

use std::sync::Arc;
use std::time::Duration;

use agent_backend::{END_QUIT, PaneSession, PermissionResponse, Status};
use agent_base::await_;
use agent_base::util::shell_quote;
use agent_service::*;

use crate::common::*;
use crate::require_termd;

/// fakeTrustCLI stands in for Claude Code at its folder trust dialog: it
/// draws the dialog as Claude Code v2.1.310 does (tests/backend's
/// claudeTrustScreen has a real capture), "No, exit" highlighted, moves the
/// highlight with Up and Down, and takes Enter. "Yes" writes yes to $1 and
/// leaves it sitting there as a started CLI; "No, exit" writes no and exits,
/// leaving its last frame on screen under the shell's prompt, as Claude does.
const FAKE_TRUST_CLI: &str = r#"
sel=no
draw() {
  printf '\033[2J\033[H Accessing workspace:\n\n %s\n\n' "$2"
  printf ' Quick safety check: Is this a project you created or one you trust? (Like your\n own code, a well-known open source project, or work from your team).\n\n'
  printf " Claude Code'll be able to read, edit, and execute files here.\n\n"
  if [ $sel = no ]; then printf ' ❯ No, exit\n   Yes, I trust this folder\n'
  else printf '   No, exit\n ❯ Yes, I trust this folder\n'; fi
  printf '\n Enter to confirm · Esc to cancel\n'
}
draw "$@"
while IFS= read -rsn1 k; do
  case $k in
    $'\033') IFS= read -rsn2 -t 1 rest
      case $rest in '[A') sel=no ;; '[B') sel=yes ;; esac
      draw "$@" ;;
    '') printf '%s\n' $sel > "$1"
      if [ $sel = yes ]; then printf '\033[2J\033[H● trusted\n'; exec sleep 600; fi
      exit 0 ;;
  esac
done
"#;

/// trustFolder is the folder the fake asks about: long enough to wrap in an
/// 80-column pane, as real ones do.
const TRUST_FOLDER: &str = "/srv/projects/a-folder-claude-has-never-seen-before/with-a-path-long-enough-to-wrap-at-80-columns";

/// fakeTrustBackend is the claude backend launching fakeTrustCLI. Like
/// Claude's registry, its native status doesn't list the session until the
/// folder is trusted, and then says idle.
#[derive(Clone)]
pub struct FakeTrust {
    pub script: String,
    pub answer: Arc<std::sync::Mutex<String>>,
    _dir: Arc<tempfile::TempDir>,
}

impl FakeTrust {
    /// answered is what the fake was answered: "yes", "no", or "".
    pub fn answered(&self) -> String {
        let path = self.answer.lock().unwrap().clone();
        std::fs::read_to_string(path)
            .unwrap_or_default()
            .trim()
            .to_string()
    }
}

/// spawnAtTrustPrompt spawns agent name on the fake, and waits until its
/// dialog is drawn.
fn spawn_at_trust_prompt(env: &mut TestEnv, mut opts: SpawnOptions) -> FakeTrust {
    let dir = Arc::new(tempdir());
    let fake = FakeTrust {
        script: dir.path().join("claude.sh").display().to_string(),
        answer: Arc::new(std::sync::Mutex::new(
            dir.path().join("answer").display().to_string(),
        )),
        _dir: dir,
    };
    std::fs::write(&fake.script, FAKE_TRUST_CLI).unwrap();
    let launch = {
        let f = fake.clone();
        move || {
            format!(
                "bash {} {} {}",
                shell_quote(&f.script),
                shell_quote(&f.answer.lock().unwrap()),
                shell_quote(TRUST_FOLDER)
            )
        }
    };
    let launch2 = launch.clone();
    let f = fake.clone();
    register_claude_fake(
        &env.backends,
        ClaudeOverrides {
            name: "faketrust".into(),
            hooks_installed: Some(Box::new(|_| Ok(()))),
            launch_command: Some(Box::new(launch)),
            launch_command_with_session: Some(Box::new(move |_| launch2())),
            native_status: Some(Box::new(move |_| {
                if f.answered() == "yes" {
                    return (Status::Idle, true, None);
                }
                (Status::Unknown, false, None)
            })),
            pane_session: Some(Box::new(|_| Ok(None::<PaneSession>))),
            ..Default::default()
        },
    );
    // Spawn waits for the CLI's input box, or a dialog in its place, before
    // typing its first message, as send does.
    env.cfg_mut().submit_wait = Duration::from_millis(300);
    env.cfg_mut().agent_binary = "/opt/rmuxai/agent".into(); // spawn pins a session id, as for real
    opts.backend = "faketrust".into();
    let name = opts.name.clone();
    env.service
        .spawn(&bg(), opts)
        .unwrap_or_else(|e| panic!("spawn: {e:#}"));
    wait_pane(
        env,
        &env.session_name(&name),
        "the trust dialog drawn",
        |screen| has_line(screen, "Enter to confirm · Esc to cancel"),
    );
    fake
}

/// observe is what `agent wait` checks for a local agent.
pub fn observe(env: &TestEnv, name: &str) -> anyhow::Result<agent_bus::Observation> {
    let info = env.service.status_info(name)?;
    Ok(agent_bus::Observation {
        status: info.status.to_string(),
        reported_status: info.reported_status.to_string(),
        reported_at: agent_bus::Time(info.reported_at.0),
        sent_at: agent_bus::Time(info.sent_at.0),
        turn_at: agent_bus::Time(info.turn_at.0),
        ..Default::default()
    })
}

// A Claude agent at its folder trust dialog read unknown: wait --for
// waiting never returned, approve refused it, and the spawner had to send
// raw keys (friction #4). It is waiting now, on tool "trust", and approve
// answers it.
#[test]
fn test_trust_prompt_waiting_then_approved() {
    require_termd!();
    let mut env = setup_test_env();
    let fake = spawn_at_trust_prompt(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            ..Default::default()
        },
    );

    let info = env.service.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_WAITING
            && info.tool == TRUST_TOOL
            && info.detail == format!("trust: {TRUST_FOLDER}")
            && info.is_trust_prompt(),
        "status = {}, tool {:?}, detail {:?}; want waiting on trust: {TRUST_FOLDER}",
        info.status,
        info.tool,
        info.detail
    );

    // wait --for waiting (and --any, which checks the same status) returns.
    let (wait_ctx, _cancel) = Context::with_timeout(&bg(), Duration::from_secs(5));
    let got = agent_bus::wait(
        &wait_ctx,
        None,
        agent_bus::WaitOptions {
            host: "h".into(),
            agent: "worker".into(),
            for_statuses: vec!["idle".into(), "waiting".into()],
            interval: Duration::from_millis(20),
            current: Some(Box::new(|_| observe(&env, "worker"))),
            fail_statuses: Vec::new(),
            next: false,
            after: agent_bus::Time::default(),
        },
    );
    assert_eq!(
        got.as_ref().map_err(|(s, e)| format!("{s}: {e:#}")),
        Ok(&"waiting".to_string())
    );

    // A message's Enter would answer it.
    let err = env
        .service
        .send(&bg(), "worker", "hello", SendOptions::default())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("agent respond worker approve trusts the folder"),
        "send at the trust prompt: err = {err:#}"
    );

    // --expect guards it like any prompt, and it has no "always".
    assert!(
        env.service
            .respond_permission(
                "worker",
                PermissionResponse::Approve,
                PermissionOptions {
                    expect_tool: "Bash".into(),
                    ..Default::default()
                }
            )
            .is_err(),
        "approved the trust prompt while expecting Bash"
    );
    let err = env
        .service
        .respond_permission(
            "worker",
            PermissionResponse::ApproveAlways,
            PermissionOptions::default(),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("no \"always\" answer"),
        "approve --always: err = {err:#}"
    );
    assert_eq!(fake.answered(), "", "a refused approve answered the prompt");

    let answered = env
        .service
        .respond_permission(
            "worker",
            PermissionResponse::Approve,
            PermissionOptions {
                expect_tool: TRUST_TOOL.into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("approve: {e:#}"));
    assert!(
        answered.is_trust_prompt(),
        "approve answered {:?} ({}), want the trust prompt",
        answered.tool,
        answered.detail
    );
    // "No, exit" was highlighted: approve moved to "Yes" before Enter.
    await_::until("the fake answered", || {
        let a = fake.answered();
        let ok = !a.is_empty();
        (a, ok)
    });
    assert_eq!(fake.answered(), "yes");
    // Starting, then listed idle by its CLI.
    status_is(&env, "worker", "idle");

    // Nothing to answer now.
    assert!(
        env.service
            .respond_permission(
                "worker",
                PermissionResponse::Approve,
                PermissionOptions::default()
            )
            .is_err(),
        "approve with no prompt went through"
    );
}

// Until the CLI lists the session it was just trusted to start, status says
// it is starting, not that it died.
#[test]
fn test_trust_prompt_approved_cli_is_starting() {
    require_termd!();
    let mut env = setup_test_env();
    let fake = spawn_at_trust_prompt(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            ..Default::default()
        },
    );
    // As if the fake's registry entry hadn't appeared yet.
    let never = tempdir();
    *fake.answer.lock().unwrap() = never.path().join("never-written").display().to_string();

    env.service
        .respond_permission(
            "worker",
            PermissionResponse::Approve,
            PermissionOptions::default(),
        )
        .unwrap_or_else(|e| panic!("approve: {e:#}"));
    wait_pane(
        &env,
        &env.session_name("worker"),
        "the fake started",
        |screen| has_line(screen, "● trusted"),
    );
    let info = env.service.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_PROCESSING
            && info.event == EVENT_TRUSTED
            && info.detail.contains(TRUST_FOLDER),
        "status = {} ({}: {}), want processing (trusted)",
        info.status,
        info.event,
        info.detail
    );
}

// deny picks "No, exit": the CLI exits, and status says it ended because
// of that.
#[test]
fn test_trust_prompt_denied() {
    require_termd!();
    let mut env = setup_test_env();
    let fake = spawn_at_trust_prompt(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            ..Default::default()
        },
    );

    env.service
        .respond_permission(
            "worker",
            PermissionResponse::Deny,
            PermissionOptions {
                expect_tool: TRUST_TOOL.into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("deny: {e:#}"));
    await_::until("the fake answered", || {
        let a = fake.answered();
        let ok = !a.is_empty();
        (a, ok)
    });
    assert_eq!(fake.answered(), "no");
    let info = status_is(&env, "worker", "ended");
    assert!(
        info.end_reason == END_QUIT && info.event == EVENT_TRUST_DECLINED,
        "ended ({}), event {:?}; want quit, {EVENT_TRUST_DECLINED}",
        info.end_reason.as_str(),
        info.event
    );
}

// A first message typed at the trust prompt was lost (Claude's dialog
// ignores a paste), or its Enter would pick "No, exit". Spawn holds it
// instead, and approving the prompt has it delivered.
#[test]
fn test_trust_prompt_spawn_holds_the_task() {
    require_termd!();
    let mut env = setup_test_env();
    let dir = tempdir();
    let task = dir.path().join("task.md").display().to_string();
    std::fs::write(&task, "say ok").unwrap();
    let fake = spawn_at_trust_prompt(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            task_file: task.clone(),
            ..Default::default()
        },
    );

    let held = env.store.get_pending_messages("worker", 10).unwrap();
    assert!(
        held.len() == 1 && held[0].content.contains(&task),
        "held = {held:?}, want the task's message"
    );
    assert_eq!(fake.answered(), "", "the task's Enter answered the prompt");
    let info = status_is(&env, "worker", "waiting");
    assert!(
        info.is_trust_prompt() && info.held == 1,
        "status {} ({}), {} held; want the trust prompt with the task held",
        info.status,
        info.detail,
        info.held
    );

    env.service
        .respond_permission(
            "worker",
            PermissionResponse::Approve,
            PermissionOptions::default(),
        )
        .unwrap_or_else(|e| panic!("approve: {e:#}"));
    assert_eq!(
        env.delivering(),
        vec!["worker".to_string()],
        "deliverers started"
    );
}

/// A CLI that asks about each folder it is given (up to the first flag) in
/// turn, drawn as
/// FAKE_TRUST_CLI draws its one: as a CLI may ask about the folder it was
/// started in under each of its names. Each answer goes on a line of $1
/// ("yes <folder>" or "no <folder>": No exits); once all are trusted it
/// writes "trusted" and sits there as a started CLI.
const FAKE_TRUST_EACH: &str = r#"
ans=$1; shift
draw() {
  printf '\033[2J\033[H Accessing workspace:\n\n %s\n\n' "$1"
  printf ' Quick safety check: Is this a project you created or one you trust? (Like your\n own code, a well-known open source project, or work from your team).\n\n'
  printf " Claude Code'll be able to read, edit, and execute files here.\n\n"
  if [ $sel = no ]; then printf ' ❯ No, exit\n   Yes, I trust this folder\n'
  else printf '   No, exit\n ❯ Yes, I trust this folder\n'; fi
  printf '\n Enter to confirm · Esc to cancel\n'
}
for folder in "$@"; do
  case $folder in -*) break ;; esac # the flags spawn adds
  sel=no
  draw "$folder"
  while IFS= read -rsn1 k; do
    case $k in
      $'\033') IFS= read -rsn2 -t 1 rest
        case $rest in '[A') sel=no ;; '[B') sel=yes ;; esac
        draw "$folder" ;;
      '') printf '%s %s\n' $sel "$folder" >> "$ans"
        [ $sel = yes ] || exit 0
        break ;;
    esac
  done
done
printf 'trusted\n' >> "$ans"
printf '\033[2J\033[H● trusted\n'
exec sleep 600
"#;

/// Spawns agent name on FAKE_TRUST_EACH asking about folders, and returns
/// the file its answers go to.
fn spawn_trust_each(
    env: &mut TestEnv,
    mut opts: SpawnOptions,
    folders: &[&str],
) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempdir();
    let script = dir.path().join("claude.sh");
    let answers = dir.path().join("answers");
    std::fs::write(&script, FAKE_TRUST_EACH).unwrap();
    let mut launch = format!(
        "bash {} {}",
        shell_quote(&script.display().to_string()),
        shell_quote(&answers.display().to_string())
    );
    for f in folders {
        launch += &format!(" {}", shell_quote(f));
    }
    let launch2 = launch.clone();
    let done = answers.clone();
    register_claude_fake(
        &env.backends,
        ClaudeOverrides {
            name: "faketrust".into(),
            hooks_installed: Some(Box::new(|_| Ok(()))),
            launch_command: Some(Box::new(move || launch.clone())),
            launch_command_with_session: Some(Box::new(move |_| launch2.clone())),
            native_status: Some(Box::new(move |_| {
                if std::fs::read_to_string(&done)
                    .unwrap_or_default()
                    .ends_with("trusted\n")
                {
                    return (Status::Idle, true, None);
                }
                (Status::Unknown, false, None)
            })),
            pane_session: Some(Box::new(|_| Ok(None::<PaneSession>))),
            ..Default::default()
        },
    );
    env.cfg_mut().submit_wait = Duration::from_millis(300);
    env.cfg_mut().agent_binary = "/opt/rmuxai/agent".into();
    opts.backend = "faketrust".into();
    env.service
        .spawn(&bg(), opts)
        .unwrap_or_else(|e| panic!("spawn: {e:#}"));
    (dir, answers)
}

/// A folder and a symlink to it: (link, real), real with every link in its
/// own path resolved too (as a CLI's getcwd sees it).
fn symlinked_folder(root: &std::path::Path) -> (String, String) {
    let real = root.join("real-project");
    std::fs::create_dir_all(&real).unwrap();
    let link = root.join("linked-project");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let real = std::fs::canonicalize(&real).unwrap().display().to_string();
    (link.display().to_string(), real)
}

// A folder's names: as given, and with symlinks resolved (macOS's /var/tmp
// is /private/var/tmp), or under "~".
#[test]
fn test_same_folder_resolves_symlinks() {
    let root = tempdir();
    let (link, real) = symlinked_folder(root.path());
    assert!(same_folder(&real, &link));
    assert!(same_folder(&link, &real));
    assert!(same_folder(&format!("{link}/"), &real));
    assert!(!same_folder("/srv/elsewhere", &link));
    assert!(!same_folder("", &link));
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        assert!(same_folder("~", &home));
    }
}

// spawn --trust-workspace in a folder reached through a symlink: the CLI
// asks about it under the name it was given, then under its real path (or
// the other way round); spawn answers both, and the agent starts rather than
// waiting at the second prompt.
#[test]
fn test_trust_workspace_answers_each_name_of_a_symlinked_folder() {
    require_termd!();
    let mut env = setup_test_env();
    let root = tempdir();
    let (link, real) = symlinked_folder(root.path());
    let (_dir, answers) = spawn_trust_each(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            cwd: link.clone(),
            trust_workspace: true,
            ..Default::default()
        },
        &[&link, &real],
    );
    await_::until("both prompts answered", || {
        let a = std::fs::read_to_string(&answers).unwrap_or_default();
        let ok = a.ends_with("trusted\n");
        (
            format!(
                "{a}\nscreen:\n{}",
                env.tmux
                    .capture(&env.session_name("worker"), 0)
                    .unwrap_or_default()
            ),
            ok,
        )
    });
    assert_eq!(
        std::fs::read_to_string(&answers).unwrap(),
        format!("yes {link}\nyes {real}\ntrusted\n")
    );
    status_is(&env, "worker", "idle");
}

// --trust-workspace trusts the agent's folder, under any name, and no other:
// a prompt about another folder after it is left for a person, and status
// describes that one (trust: <folder>), which approve --expect trust answers.
#[test]
fn test_trust_workspace_leaves_another_folder_to_a_person() {
    require_termd!();
    let mut env = setup_test_env();
    let root = tempdir();
    let (link, real) = symlinked_folder(root.path());
    let other = root.path().join("another-project");
    std::fs::create_dir_all(&other).unwrap();
    let other = other.display().to_string();
    let (_dir, answers) = spawn_trust_each(
        &mut env,
        SpawnOptions {
            name: "worker".into(),
            cwd: link.clone(),
            trust_workspace: true,
            ..Default::default()
        },
        &[&real, &other],
    );
    let info = status_is(&env, "worker", "waiting");
    assert!(
        info.is_trust_prompt() && info.detail == format!("trust: {other}"),
        "status {} ({}: {}), want the trust prompt for {other}",
        info.status,
        info.tool,
        info.detail
    );
    assert_eq!(
        std::fs::read_to_string(&answers).unwrap(),
        format!("yes {real}\n")
    );

    env.service
        .respond_permission(
            "worker",
            PermissionResponse::Approve,
            PermissionOptions {
                expect_tool: TRUST_TOOL.into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("approve: {e:#}"));
    await_::until("the other folder answered", || {
        let a = std::fs::read_to_string(&answers).unwrap_or_default();
        let ok = a.ends_with("trusted\n");
        (a, ok)
    });
    assert_eq!(
        std::fs::read_to_string(&answers).unwrap(),
        format!("yes {real}\nyes {other}\ntrusted\n")
    );
}

// approve answers what status described: a trust dialog on screen where
// status said permission prompt is refused, not sent "1".
#[test]
fn test_respond_permission_refuses_a_trust_prompt_for_a_permission_prompt() {
    require_termd!();
    let env = setup_test_env();
    spawn_fake(&env, "worker");
    let payload = r#"{"hook_event_name":"PermissionRequest","session_id":"s","tool_name":"Bash","tool_input":{"command":"ls"}}"#;
    env.service
        .report_hook("worker", "", "", payload.as_bytes())
        .unwrap();
    env.service
        .send_unchecked(
            &bg(),
            "worker",
            r"printf ' Quick safety check: Is this a project you created or one you trust?\n\n ❯ No, exit\n   Yes, I trust this folder\n\n Enter to confirm\n'; read -r -n 1 _",
        )
        .unwrap();
    wait_pane(
        &env,
        &env.session_name("worker"),
        "the trust dialog printed",
        |screen| has_line(screen, "Enter to confirm"),
    );
    for resp in [PermissionResponse::Approve, PermissionResponse::Deny] {
        let err = env
            .service
            .respond_permission("worker", resp, PermissionOptions::default())
            .unwrap_err();
        assert!(
            err.to_string().contains("workspace trust prompt"),
            "{resp:?}: err = {err:#}, want a refusal naming the trust prompt"
        );
    }
    // The report still describes the Bash prompt: nothing was answered.
    assert_eq!(env.state_value("worker", STATE_KEY_TOOL), "Bash");
}

/// agy's workspace trust prompt as it comes up after the agent's first turn
/// has ended (agy 1.5.25, captured 2026-12-05 with `agent capture`): its
/// Stop hook has said idle, and the prompt fires no hook.
const AGY_TRUST_AFTER_TURN: &str = "Accessing workspace:

/tmp/agy-trust-probe

Do you trust the contents of this project?

Antigravity CLI requires permission to read, edit, and execute files here.

> Yes, I trust this folder
  No, exit

  ↑/↓ Navigate · enter Confirm
                                                    auto · Gemini 4 Neon · low
";

/// screenTerm is a pane whose screen the test sets, recording the keys
/// pressed in it.
#[derive(Default)]
struct ScreenTerm {
    screen: std::sync::Mutex<String>,
    keys: std::sync::Mutex<Vec<String>>,
}

impl agent_termd::Ops for ScreenTerm {
    fn create_session(
        &self,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("screenTerm: create_session")
    }
    fn create_session_in(
        &self,
        _: &str,
        _: &str,
        _: &std::collections::HashMap<String, String>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("screenTerm: create_session_in")
    }
    fn kill_session(&self, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("screenTerm: kill_session")
    }
    fn respawn_pane(&self, _: &str) -> anyhow::Result<()> {
        anyhow::bail!("screenTerm: respawn_pane")
    }
    fn session_exists(&self, _: &str) -> anyhow::Result<bool> {
        Ok(true)
    }
    fn list_sessions(&self) -> anyhow::Result<Vec<agent_termd::Session>> {
        anyhow::bail!("screenTerm: list_sessions")
    }
    fn send_keys(&self, _: &str, text: &str) -> anyhow::Result<()> {
        self.keys.lock().unwrap().push(format!("text:{text}"));
        Ok(())
    }
    fn paste_text(&self, _: &str, text: &str) -> anyhow::Result<()> {
        self.keys.lock().unwrap().push(format!("paste:{text}"));
        Ok(())
    }
    fn send_special_key(&self, _: &str, key: &str) -> anyhow::Result<()> {
        self.keys.lock().unwrap().push(key.to_string());
        Ok(())
    }
    fn capture(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(self.screen.lock().unwrap().clone())
    }
    fn capture_styled(&self, _: &str, _: i32) -> anyhow::Result<String> {
        Ok(self.screen.lock().unwrap().clone())
    }
    fn pane_pids(&self) -> anyhow::Result<std::collections::HashMap<i32, String>> {
        anyhow::bail!("screenTerm: pane_pids")
    }
}

/// agyAfterTurn is an agy agent "worker" whose first turn ended (its Stop
/// reported idle) with screen on its pane.
fn agy_after_turn(screen: &str) -> (AgentService, Arc<ScreenTerm>, tempfile::TempDir) {
    init();
    let dir = tempdir();
    let db = dir.path().join("test.db");
    let store = Arc::new(agent_store::Store::open(&db).unwrap());
    let cfg = agent_base::config::Config {
        backend: "agy".into(),
        database_path: db.display().to_string(),
        log_dir: dir.path().join("logs").display().to_string(),
        state_dir: dir.path().join("state").display().to_string(),
        session_prefix: "test-".into(),
        ..Default::default()
    };
    let backends = Arc::new(agent_backend::new_registry());
    backends.register_factory("agy", |_| {
        Box::new(agent_backend::namedagents::new_agy_backend())
    });
    store
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "test-worker".into(),
            backend: "agy".into(),
            cwd: "/tmp/agy-trust-probe".into(),
            created_at: agent_store::Time::now(),
            ..Default::default()
        })
        .unwrap();
    let term = Arc::new(ScreenTerm::default());
    *term.screen.lock().unwrap() = screen.to_string();
    let mut svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::clone(&term) as Arc<dyn agent_termd::Ops>,
        backends,
        "",
    );
    svc.set_deliverer_starter(|_| Ok(()));
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_IDLE,
            event: "Stop".into(),
            detail: "turn finished".into(),
            ..Default::default()
        },
    )
    .unwrap();
    (svc, term, dir)
}

// Friction #63: after agy's first turn its trust prompt is on screen while
// its hooks said idle. send refused (it read the screen), but status said
// idle, so approve --expect trust refused ("not waiting") and --force said
// waiting on "". Status, send and approve now agree: waiting, on "trust".
#[test]
fn test_agy_trust_prompt_after_a_turn_is_waiting_and_approve_answers_it() {
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_WAITING
            && info.tool == TRUST_TOOL
            && info.detail == "trust: /tmp/agy-trust-probe"
            && info.source == STATUS_SOURCE_SCRAPE
            && info.is_trust_prompt(),
        "status {} ({}, tool {:?}, source {}); want waiting on trust",
        info.status,
        info.detail,
        info.tool,
        info.source
    );
    assert_eq!(info.reported_status, AGENT_STATUS_IDLE);

    let err = svc
        .send(&bg(), "worker", "hello", SendOptions::default())
        .unwrap_err();
    assert!(
        err.to_string().contains("agent respond worker approve"),
        "send at the trust prompt: err = {err:#}"
    );
    assert!(term.keys.lock().unwrap().is_empty(), "send typed into it");

    // "Yes" is highlighted: approve presses Enter, and only that.
    svc.respond_permission(
        "worker",
        PermissionResponse::Approve,
        PermissionOptions {
            expect_tool: TRUST_TOOL.into(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|e| panic!("approve --expect trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter".to_string()]);

    // agy goes back to its prompt (no hook fires): it was running all along,
    // so it reads idle at once, not starting.
    *term.screen.lock().unwrap() = String::new();
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_IDLE && info.event == EVENT_TRUSTED,
        "after approve: {} ({}: {}); want idle (trusted)",
        info.status,
        info.event,
        info.detail
    );
}

// With "No, exit" highlighted, approve moves up to "Yes" first; deny picks
// "No, exit" with Down from "Yes".
#[test]
fn test_agy_trust_prompt_after_a_turn_keys_follow_the_highlight() {
    let no_highlighted = AGY_TRUST_AFTER_TURN
        .replace("> Yes, I trust this folder", "  Yes, I trust this folder")
        .replace("  No, exit", "> No, exit");
    let (svc, term, _dir) = agy_after_turn(&no_highlighted);
    svc.respond_permission(
        "worker",
        PermissionResponse::Approve,
        PermissionOptions {
            expect_tool: TRUST_TOOL.into(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|e| panic!("approve: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Up", "Enter"]);

    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    svc.respond_permission(
        "worker",
        PermissionResponse::Deny,
        PermissionOptions {
            expect_tool: TRUST_TOOL.into(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|e| panic!("deny: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Down", "Enter"]);
}

fn approve_trust(svc: &AgentService) -> anyhow::Result<StatusInfo> {
    svc.respond_permission(
        "worker",
        PermissionResponse::Approve,
        PermissionOptions {
            expect_tool: TRUST_TOOL.into(),
            ..Default::default()
        },
    )
}

// A second approve (the first's keys didn't take, or agy asked again) keeps
// what the first recorded: the CLI was running, so idle, not "starting".
#[test]
fn test_agy_trust_prompt_after_a_turn_approved_twice_stays_idle() {
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    approve_trust(&svc).unwrap_or_else(|e| panic!("first approve: {e:#}"));
    // Still on screen: it reads waiting again, and approve answers it again.
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.is_trust_prompt(),
        "after one approve: {} ({})",
        info.status,
        info.detail
    );
    approve_trust(&svc).unwrap_or_else(|e| panic!("second approve: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter", "Enter"]);
    *term.screen.lock().unwrap() = String::new();
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_IDLE && info.event == EVENT_TRUSTED,
        "after two approves: {} ({}: {}); want idle (trusted)",
        info.status,
        info.event,
        info.detail
    );
}

// What the screen check leaves alone: a prompt with neither option
// highlighted (approve refuses rather than guess keys) and the prompt's text
// quoted above agy's input box (both when idle and when processing).
#[test]
fn test_agy_trust_prompt_negatives() {
    let unmarked = AGY_TRUST_AFTER_TURN.replace("> Yes, I trust", "  Yes, I trust");
    let (svc, term, _dir) = agy_after_turn(&unmarked);
    assert!(svc.status_info("worker").unwrap().is_trust_prompt());
    let err = approve_trust(&svc).unwrap_err();
    assert!(
        format!("{err:#}").contains("keys to answer it are unknown"),
        "approve with nothing highlighted: {err:#}"
    );
    assert!(term.keys.lock().unwrap().is_empty(), "pressed keys anyway");

    let rule = "─".repeat(40);
    let quoted = format!("{AGY_TRUST_AFTER_TURN}\nok\n\n{rule}\n> \n{rule}\n? for shortcuts\n");
    let (svc, _term, _dir) = agy_after_turn(&quoted);
    let info = svc.status_info("worker").unwrap();
    assert_eq!(
        info.status, AGENT_STATUS_IDLE,
        "quoted prompt above the input box: {} ({}, tool {:?})",
        info.detail, info.source, info.tool
    );

    // Same quoted prompt above the input box while processing must stay processing.
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "PreInvocation".into(),
            detail: "prompt received".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let info = svc.status_info("worker").unwrap();
    assert_eq!(
        info.status, AGENT_STATUS_PROCESSING,
        "quoted prompt while processing: {} ({}, tool {:?})",
        info.detail, info.source, info.tool
    );
}

// Friction #98: agy can show its workspace trust modal while its last hook
// report is processing — both during a `-i` turn started behind an unanswered
// modal, and after a `Stop` with `fullyIdle: false` ("background tasks
// running"). Status must surface the modal as waiting on "trust" so approve
// works, send refuses, and approving preserves processing (and `Stop` for
// background tasks) once the modal clears.
#[test]
fn test_agy_trust_prompt_while_processing_and_background_tasks_running() {
    // 1. Stop with background tasks running (`processing`, event `Stop`).
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "Stop".into(),
            detail: "background tasks running".into(),
            ..Default::default()
        },
    )
    .unwrap();

    let info = svc.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_WAITING
            && info.tool == TRUST_TOOL
            && info.detail == "trust: /tmp/agy-trust-probe"
            && info.source == STATUS_SOURCE_SCRAPE
            && info.is_trust_prompt(),
        "bg-tasks with trust modal: {} ({}, tool {:?}, source {})",
        info.status,
        info.detail,
        info.tool,
        info.source
    );
    assert_eq!(info.reported_status, AGENT_STATUS_PROCESSING);

    // send --now must refuse rather than press Enter on the trust modal.
    let err = svc
        .send(
            &bg(),
            "worker",
            "hello",
            SendOptions {
                now: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("agent respond worker approve"),
        "send --now at processing+trust modal: {err:#}"
    );
    assert!(term.keys.lock().unwrap().is_empty());

    // approve --expect trust answers it and preserves processing + Stop event.
    approve_trust(&svc).unwrap_or_else(|e| panic!("approve bg-tasks trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter"]);

    // Approving a second time while still on screen keeps Stop and does not duplicate detail.
    approve_trust(&svc).unwrap_or_else(|e| panic!("second approve bg-tasks trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter", "Enter"]);

    // Once the modal clears, status returns to processing (Stop), NOT idle.
    *term.screen.lock().unwrap() = String::new();
    let info = svc.status_info("worker").unwrap();
    assert_eq!(info.status, AGENT_STATUS_PROCESSING);
    assert_eq!(info.event, "Stop");
    assert_eq!(
        info.detail,
        "trusted /tmp/agy-trust-probe; background tasks running"
    );

    // 2. Mid-turn `agy -i` (`processing`, event `PreInvocation`).
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "PreInvocation".into(),
            detail: "prompt received".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.is_trust_prompt() && info.reported_status == AGENT_STATUS_PROCESSING,
        "mid-turn with trust modal: {} ({}, tool {:?})",
        info.status,
        info.detail,
        info.tool
    );
    approve_trust(&svc).unwrap_or_else(|e| panic!("approve mid-turn trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter"]);
    *term.screen.lock().unwrap() = String::new();
    let info = svc.status_info("worker").unwrap();
    assert_eq!(info.status, AGENT_STATUS_PROCESSING);
    assert_eq!(info.event, "PreInvocation");
    assert_eq!(info.detail, "trusted /tmp/agy-trust-probe; prompt received");

    // 3. F1: Mid-turn `PreToolUse` + trust modal -> approve trust -> permission
    //    dialog on screen must still be detected as waiting on that tool.
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "PreToolUse".into(),
            tool: "run_command".into(),
            tool_input: r#"{"CommandLine":"cargo test"}"#.into(),
            detail: "run_command: cargo test".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(svc.status_info("worker").unwrap().is_trust_prompt());
    approve_trust(&svc).unwrap_or_else(|e| panic!("approve PreToolUse trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Enter"]);
    // Trust modal clears, revealing agy's permission prompt for the pending PreToolUse.
    *term.screen.lock().unwrap() =
        "Allow run_command?\n> 1. Yes\n  2. Always\n  3. No\n  esc to cancel\n".to_string();
    let info = svc.status_info("worker").unwrap();
    assert_eq!(
        info.status, AGENT_STATUS_WAITING,
        "permission prompt after trust approve must stay waiting, got: {info:?}"
    );
    assert_eq!(info.tool, "run_command");
    assert_eq!(info.event, "PreToolUse");
    assert!(
        info.detail.starts_with("permission: "),
        "detail = {}",
        info.detail
    );

    // 4. Deny at a trust modal while processing records ended (quit).
    let (svc, term, _dir) = agy_after_turn(AGY_TRUST_AFTER_TURN);
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "Stop".into(),
            detail: "background tasks running".into(),
            ..Default::default()
        },
    )
    .unwrap();
    svc.respond_permission(
        "worker",
        PermissionResponse::Deny,
        PermissionOptions {
            expect_tool: TRUST_TOOL.into(),
            ..Default::default()
        },
    )
    .unwrap_or_else(|e| panic!("deny processing trust: {e:#}"));
    assert_eq!(*term.keys.lock().unwrap(), vec!["Down", "Enter"]);
    *term.screen.lock().unwrap() = String::new();
    let info = svc.status_info("worker").unwrap();
    assert_eq!(info.status, AGENT_STATUS_ENDED);
    assert_eq!(info.end_reason, END_QUIT);
    assert_eq!(info.event, EVENT_TRUST_DECLINED);
}

const AGY_SIGN_IN_SCREEN: &str = "\
 Welcome to the Antigravity CLI. You are currently not signed in.
 Select login method:
 > 1. Google OAuth
2. Use a Google Cloud project
↑/↓ Navigate · enter Select
";

/// Helper: an unreported agy agent with `screen` on its pane (as right after
/// a reboot before any hook has fired).
fn agy_unreported(screen: &str) -> (AgentService, Arc<ScreenTerm>, tempfile::TempDir) {
    init();
    let dir = tempdir();
    let db = dir.path().join("test.db");
    let store = Arc::new(agent_store::Store::open(&db).unwrap());
    let cfg = agent_base::config::Config {
        backend: "agy".into(),
        database_path: db.display().to_string(),
        log_dir: dir.path().join("logs").display().to_string(),
        state_dir: dir.path().join("state").display().to_string(),
        session_prefix: "test-".into(),
        ..Default::default()
    };
    let backends = Arc::new(agent_backend::new_registry());
    backends.register_factory("agy", |_| {
        Box::new(agent_backend::namedagents::new_agy_backend())
    });
    store
        .create_agent(&agent_store::Agent {
            name: "worker".into(),
            session_name: "test-worker".into(),
            backend: "agy".into(),
            cwd: "/tmp/agy-signin-probe".into(),
            created_at: agent_store::Time::now(),
            ..Default::default()
        })
        .unwrap();
    let term = Arc::new(ScreenTerm::default());
    *term.screen.lock().unwrap() = screen.to_string();
    let mut svc = AgentService::new(
        cfg,
        Arc::clone(&store),
        Arc::clone(&term) as Arc<dyn agent_termd::Ops>,
        backends,
        "",
    );
    svc.set_deliverer_starter(|_| Ok(()));
    (svc, term, dir)
}

// Friction #64: agy spawned after a reboot lands on "Select login method:".
// Status must report waiting (tool: "sign-in") naming that a person must sign
// agy in, approve/deny must refuse even with --force, and send --now must
// refuse without pressing keys.
#[test]
fn test_agy_sign_in_screen_is_waiting_and_blocks_approve_and_send() {
    let (svc, term, _dir) = agy_unreported(AGY_SIGN_IN_SCREEN);
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.status == AGENT_STATUS_WAITING
            && info.tool == SIGN_IN_TOOL
            && info.source == STATUS_SOURCE_SCRAPE
            && info.is_sign_in_prompt()
            && info.detail.contains("agy is not signed in")
            && info.detail.contains("Select login method"),
        "sign-in screen status: {} ({}, tool {:?}, source {})",
        info.status,
        info.detail,
        info.tool,
        info.source
    );

    // Neither approve nor deny (even with --force) may press keys on sign-in.
    for (resp, force) in [
        (PermissionResponse::Approve, false),
        (PermissionResponse::Deny, false),
        (PermissionResponse::Approve, true),
    ] {
        let err = svc
            .respond_permission(
                "worker",
                resp,
                PermissionOptions {
                    force,
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("sign-in screen")
                && format!("{err:#}").contains("agent attach worker"),
            "respond({resp:?}, force={force}) err = {err:#}"
        );
    }
    assert!(
        term.keys.lock().unwrap().is_empty(),
        "pressed keys on sign-in"
    );

    // send --now refuses rather than pressing Enter on Google OAuth.
    let err = svc
        .send(
            &bg(),
            "worker",
            "hello",
            SendOptions {
                now: true,
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("sign-in screen")
            && format!("{err:#}").contains("agent attach worker"),
        "send --now on sign-in err = {err:#}"
    );
    assert!(
        term.keys.lock().unwrap().is_empty(),
        "send typed into sign-in"
    );

    // A stale processing report (e.g. from a revived/restarted session) must
    // not hide the sign-in screen either.
    svc.report(
        "worker",
        StatusReport {
            status: AGENT_STATUS_PROCESSING,
            event: "PreInvocation".into(),
            detail: "working".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let info = svc.status_info("worker").unwrap();
    assert!(
        info.is_sign_in_prompt() && info.reported_status == AGENT_STATUS_PROCESSING,
        "stale processing report must not hide sign-in screen: {info:?}"
    );

    // Transient "Signing in..." splash while keyring auth runs is NOT sign-in waiting.
    *term.screen.lock().unwrap() =
        " Welcome to the Antigravity CLI. You are currently not signed in.\n ⣷  Signing in...\n"
            .to_string();
    let info = svc.status_info("worker").unwrap();
    assert!(
        !info.is_sign_in_prompt(),
        "transient Signing in... must not be flagged as sign-in prompt: {info:?}"
    );
}
