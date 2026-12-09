//! Go tests/service/model_test.go.

use agent_service::*;

use crate::common::*;
use crate::require_termd;
use crate::rpc_spawn_test::serve_spawn;

// spawn --model goes on the CLI's launch line, ahead of the exit report agy's
// line ends with, and resume relaunches on the same model.
#[test]
fn test_spawn_model_is_passed_and_kept_on_resume() {
    require_termd!();
    let mut env = setup_test_env();
    env.cfg_mut().agent_binary = "/opt/rmuxai/agent".into();
    let resumed_fake = register_fake_agy(&env);
    let spawned = spawn_fake_agy(
        &env,
        SpawnOptions {
            name: "m".into(),
            model: "gemini-3.8-flash-high".into(),
            ..Default::default()
        },
    );

    let launch = spawned.launched_cmd();
    let model = launch.find(" --model 'gemini-3.8-flash-high'");
    let exit = launch.find("; ");
    assert!(
        model.is_some() && exit.is_some() && model < exit,
        "launch line {launch:?}: want --model before the exit report"
    );
    assert_eq!(
        env.state_value("m", STATE_KEY_MODEL),
        "gemini-3.8-flash-high"
    );

    // The same through resume, on the real agy registration.
    env.service
        .spawn(
            &bg(),
            SpawnOptions {
                name: "r".into(),
                backend: "agy".into(),
                model: "claude-opus-5-5-high".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        env.service.status_info("r").unwrap().model,
        "claude-opus-5-5-high",
        "StatusInfo: want its model"
    );
    env.tmux.kill_session(&env.session_name("r")).unwrap();
    env.service
        .resume(
            &bg(),
            ResumeOptions {
                name: "r".into(),
                session_id: "conv-9".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Resume: {e:#}"));
    let launched = resumed_fake
        .lock()
        .unwrap()
        .as_ref()
        .map(|f| f.launched_cmd());
    assert!(
        launched
            .as_deref()
            .is_some_and(|c| c.contains("--model 'claude-opus-5-5-high'")),
        "resumed with {launched:?}, want --model claude-opus-5-5-high"
    );
    assert_eq!(
        env.state_value("r", STATE_KEY_MODEL),
        "claude-opus-5-5-high",
        "after resume"
    );
}

// A backend that takes no model refuses --model rather than start on its
// default, as does a name that doesn't read as a model.
#[test]
fn test_spawn_model_refusals() {
    require_termd!();
    let env = setup_test_env();
    let cfg_path = env.dir().join("backend.json");
    std::fs::write(
        &cfg_path,
        r#"{"name": "custom", "launch_command": "echo custom"}"#,
    )
    .unwrap();
    env.backends
        .load_from_file(&cfg_path.display().to_string())
        .unwrap();
    for (backend, model, want) in [
        ("shell", "opus", "backend shell takes no --model"),
        ("claude", "opus; rm -rf ~", "invalid model"),
        ("claude", "-p", "invalid model"),
        ("custom", "opus", "backend custom takes no --model"),
    ] {
        let err = env
            .service
            .spawn(
                &bg(),
                SpawnOptions {
                    name: "x".into(),
                    backend: backend.into(),
                    model: model.into(),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            err.to_string().contains(want),
            "spawn --backend {backend} --model {model:?}: {err:#}, want {want:?}"
        );
        assert!(
            !env.tmux.session_exists(&env.session_name("x")).unwrap(),
            "--model {model:?} left a session behind"
        );
    }
}

#[test]
fn test_validate_model() {
    for ok in [
        "opus",
        "sonnet",
        "claude-fable-5-1",
        "claude-opus-5-5[1m]",
        "gemini-3.8-flash-high",
        "openrouter/x-ai/grok-4",
        "gpt-5@2026-01",
    ] {
        validate_model(ok).unwrap_or_else(|e| panic!("ValidateModel({ok:?}) = {e:#}"));
    }
    let long = "a".repeat(129);
    for bad in [
        "",
        "-p",
        "--dangerously-skip-permissions",
        "a b",
        "$(id)",
        "x'y",
        "a\nb",
        long.as_str(),
    ] {
        assert!(
            validate_model(bad).is_err(),
            "ValidateModel({bad:?}) passed"
        );
    }
}

// A spawn over the bus carries --model; the serving host checks it as a
// local spawn does, and says in its response which model the agent runs on.
#[test]
fn test_rpc_spawn_model() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    register_fake_agy(&env);

    let cwd = tempdir();
    let resp = client
        .spawn(
            &bg(),
            &agent_bus::AgentRef::new("m", "h1"),
            agent_bus::SpawnRequest {
                backend: "agy".into(),
                cwd: cwd.path().display().to_string(),
                model: "gemini-3.8-flash-high".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn: {e:#}"));
    assert_eq!(resp.model, "gemini-3.8-flash-high", "response model");
    assert_eq!(
        env.state_value("m", STATE_KEY_MODEL),
        "gemini-3.8-flash-high"
    );
    let st = client
        .status(&bg(), &agent_bus::AgentRef::new("m", "h1"))
        .unwrap();
    assert_eq!(st.model, "gemini-3.8-flash-high", "Status: want its model");

    for (model, want) in [
        ("x; touch /tmp/pwned", "invalid model"),
        ("opus", "backend catty takes no --model"),
    ] {
        let cwd = tempdir();
        let err = client
            .spawn(
                &bg(),
                &agent_bus::AgentRef::new("bad", "h1"),
                agent_bus::SpawnRequest {
                    backend: "catty".into(),
                    cwd: cwd.path().display().to_string(),
                    model: model.into(),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            format!("{err:#}").contains(want),
            "spawn --model {model:?} over the bus: {err:#}, want {want:?}"
        );
    }
}

// spawn --effort goes on agy's launch line ahead of its exit report; with a
// model, agy launches on that model's variant id (<model>-<effort>, the id
// its transcripts record) instead, while the model and effort are kept
// apart as the roster names them. Resume relaunches at the same effort.
#[test]
fn test_spawn_effort_is_passed_and_kept_on_resume() {
    require_termd!();
    let mut env = setup_test_env();
    env.cfg_mut().agent_binary = "/opt/rmuxai/agent".into();
    let resumed_fake = register_fake_agy(&env);
    let spawned = spawn_fake_agy(
        &env,
        SpawnOptions {
            name: "e".into(),
            effort: "xhigh".into(),
            ..Default::default()
        },
    );
    let launch = spawned.launched_cmd();
    let effort = launch.find(" --effort 'xhigh'");
    let exit = launch.find("; ");
    assert!(
        effort.is_some() && exit.is_some() && effort < exit,
        "launch line {launch:?}: want --effort before the exit report"
    );
    assert_eq!(env.state_value("e", STATE_KEY_EFFORT), "xhigh");

    let spawned = spawn_fake_agy(
        &env,
        SpawnOptions {
            name: "v".into(),
            model: "gemini-4-carbon".into(),
            effort: "high".into(),
            ..Default::default()
        },
    );
    let launch = spawned.launched_cmd();
    assert!(
        launch.contains(" --model 'gemini-4-carbon-high'") && !launch.contains("--effort"),
        "launch line {launch:?}: want the variant id, no --effort"
    );
    assert_eq!(env.state_value("v", STATE_KEY_MODEL), "gemini-4-carbon");
    assert_eq!(env.state_value("v", STATE_KEY_EFFORT), "high");

    // A model that already names an effort, with --effort too, is refused.
    let err = env
        .service
        .spawn(
            &bg(),
            SpawnOptions {
                name: "c".into(),
                backend: "agy".into(),
                model: "gemini-4-carbon-high".into(),
                effort: "xhigh".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        format!("{err:#}").contains(
            "model gemini-4-carbon-high already names effort high, and --effort says xhigh: for agy, give the model without it (--model gemini-4-carbon --effort xhigh)"
        ),
        "{err:#}"
    );

    env.service
        .spawn(
            &bg(),
            SpawnOptions {
                name: "r".into(),
                backend: "agy".into(),
                effort: "low".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(env.service.status_info("r").unwrap().effort, "low");
    env.tmux.kill_session(&env.session_name("r")).unwrap();
    env.service
        .resume(
            &bg(),
            ResumeOptions {
                name: "r".into(),
                session_id: "conv-9".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Resume: {e:#}"));
    let launched = resumed_fake
        .lock()
        .unwrap()
        .as_ref()
        .map(|f| f.launched_cmd());
    assert!(
        launched
            .as_deref()
            .is_some_and(|c| c.contains("--effort 'low'")),
        "resumed with {launched:?}, want --effort low"
    );
    assert_eq!(
        env.state_value("r", STATE_KEY_EFFORT),
        "low",
        "after resume"
    );
}

// A backend that takes no effort refuses --effort, and an effort that isn't
// one of the roster's is refused before anything starts.
#[test]
fn test_spawn_effort_refusals() {
    require_termd!();
    let env = setup_test_env();
    for (backend, effort, want) in [
        ("shell", "high", "backend shell takes no --effort"),
        ("aider", "high", "backend aider takes no --effort"),
        ("claude", "extreme", "invalid effort"),
        ("claude", "--model", "invalid effort"),
    ] {
        let err = env
            .service
            .spawn(
                &bg(),
                SpawnOptions {
                    name: "x".into(),
                    backend: backend.into(),
                    effort: effort.into(),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            err.to_string().contains(want),
            "spawn --backend {backend} --effort {effort:?}: {err:#}, want {want:?}"
        );
        assert!(
            !env.tmux.session_exists(&env.session_name("x")).unwrap(),
            "--effort {effort:?} left a session behind"
        );
    }
}

// The efforts spawn takes are the roster's.
#[test]
fn test_validate_effort_is_the_rosters() {
    for e in agent_roster::EFFORTS {
        validate_effort(e).unwrap_or_else(|err| panic!("validate_effort({e:?}) = {err:#}"));
        agent_roster::check_effort(e).unwrap();
    }
    for bad in ["", "High", "ultra", "low ", "$(id)"] {
        assert!(
            validate_effort(bad).is_err(),
            "validate_effort({bad:?}) passed"
        );
    }
}

// A spawn over the bus carries --effort; the serving host checks it and says
// in its response which effort the agent runs at.
#[test]
fn test_rpc_spawn_effort() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    register_fake_agy(&env);

    let cwd = tempdir();
    let resp = client
        .spawn(
            &bg(),
            &agent_bus::AgentRef::new("e", "h1"),
            agent_bus::SpawnRequest {
                backend: "agy".into(),
                cwd: cwd.path().display().to_string(),
                effort: "high".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn: {e:#}"));
    assert_eq!(resp.effort, "high", "response effort");
    assert_eq!(env.state_value("e", STATE_KEY_EFFORT), "high");
    let st = client
        .status(&bg(), &agent_bus::AgentRef::new("e", "h1"))
        .unwrap();
    assert_eq!(st.effort, "high", "Status: want its effort");

    let cwd = tempdir();
    let err = client
        .spawn(
            &bg(),
            &agent_bus::AgentRef::new("bad", "h1"),
            agent_bus::SpawnRequest {
                backend: "agy".into(),
                cwd: cwd.path().display().to_string(),
                effort: "x; touch /tmp/pwned".into(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("invalid effort"), "{err:#}");
}

#[test]
fn test_resolve_spawn_model_and_effort_config_rules() {
    let reg = agent_backend::Registry::new();
    let mut cfg = agent_base::config::default_config();
    cfg.spawn.effort = "high".into();
    cfg.spawn.models.insert("claude".into(), "opus".into());
    cfg.spawn
        .models
        .insert("agy".into(), "gemini-3.8-flash-medium".into());
    cfg.spawn.models.insert("aider".into(), "sonnet".into());
    cfg.spawn.models.insert("shell".into(), "ignored".into());

    // Claude gets both model and effort from config when omitted.
    let r = agent_service::resolve_spawn_model_and_effort(&reg, &cfg, "claude", "", "", true, true);
    assert_eq!(r.model, "opus");
    assert_eq!(r.model_source, "config");
    assert_eq!(r.effort, "high");
    assert_eq!(r.effort_source, "config");

    // Explicit flag wins; allow_config=false clears config default.
    let r = agent_service::resolve_spawn_model_and_effort(
        &reg, &cfg, "claude", "sonnet", "", false, false,
    );
    assert_eq!(r.model, "sonnet");
    assert_eq!(r.model_source, "request");
    assert_eq!(r.effort, "");
    assert_eq!(r.effort_source, "");

    // agy model already naming effort skips config spawn.effort cleanly.
    let r = agent_service::resolve_spawn_model_and_effort(&reg, &cfg, "agy", "", "", true, true);
    assert_eq!(r.model, "gemini-3.8-flash-medium");
    assert_eq!(r.model_source, "config");
    assert_eq!(r.effort, "");
    assert_eq!(r.effort_source, "");

    // agy with bare explicit model gets config spawn.effort.
    let r = agent_service::resolve_spawn_model_and_effort(
        &reg,
        &cfg,
        "agy",
        "gemini-3.8-flash",
        "",
        false,
        true,
    );
    assert_eq!(r.model, "gemini-3.8-flash");
    assert_eq!(r.model_source, "request");
    assert_eq!(r.effort, "high");
    assert_eq!(r.effort_source, "config");

    // aider takes model from config, skips effort (no EffortChooser).
    let r = agent_service::resolve_spawn_model_and_effort(&reg, &cfg, "aider", "", "", true, true);
    assert_eq!(r.model, "sonnet");
    assert_eq!(r.model_source, "config");
    assert_eq!(r.effort, "");
    assert_eq!(r.effort_source, "");

    // shell skips both model and effort (neither ModelChooser nor EffortChooser).
    let r = agent_service::resolve_spawn_model_and_effort(&reg, &cfg, "shell", "", "", true, true);
    assert_eq!(r.model, "");
    assert_eq!(r.effort, "");
}

// Remote OP_SPAWN applies the target host's live spawn.models and spawn.effort
// when the request omits them, reports model_source/effort_source, and picks up
// live config reloads immediately.
#[test]
fn test_rpc_spawn_uses_target_host_live_config_defaults() {
    require_termd!();
    let env = setup_test_env();
    let bus = crate::require_bus!();
    let (_server, client) = serve_spawn(&env, &bus);
    register_fake_agy(&env);

    // Apply initial live config on target host h1.
    let mut live1 = env.service.config().clone();
    live1.spawn.effort = "high".into();
    live1
        .spawn
        .models
        .insert("agy".into(), "gemini-3.8-flash".into());
    env.service.update_live_config(live1);

    let cwd1 = tempdir();
    let resp1 = client
        .spawn(
            &bg(),
            &agent_bus::AgentRef::new("cfg1", "h1"),
            agent_bus::SpawnRequest {
                backend: "agy".into(),
                cwd: cwd1.path().display().to_string(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn cfg1: {e:#}"));
    assert_eq!(resp1.model, "gemini-3.8-flash");
    assert_eq!(resp1.model_source, "config");
    assert_eq!(resp1.effort, "high");
    assert_eq!(resp1.effort_source, "config");

    // Live reload changes target host's defaults; explicit request model wins
    // while omitted effort picks up the new live config.
    let mut live2 = env.service.config().clone();
    live2.spawn.effort = "low".into();
    live2
        .spawn
        .models
        .insert("agy".into(), "gemini-4-neon".into());
    env.service.update_live_config(live2);

    let cwd2 = tempdir();
    let resp2 = client
        .spawn(
            &bg(),
            &agent_bus::AgentRef::new("cfg2", "h1"),
            agent_bus::SpawnRequest {
                backend: "agy".into(),
                cwd: cwd2.path().display().to_string(),
                model: "gemini-3.8-flash".into(),
                ..Default::default()
            },
        )
        .unwrap_or_else(|e| panic!("Spawn cfg2: {e:#}"));
    assert_eq!(resp2.model, "gemini-3.8-flash");
    assert_eq!(resp2.model_source, "request");
    assert_eq!(resp2.effort, "low");
    assert_eq!(resp2.effort_source, "config");
}
