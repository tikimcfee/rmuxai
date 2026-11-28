//! A sleep dream's light rail (docs/DREAMING-SLEEP.md): its agent and the
//! helpers it spawned are refused only what the rail names, and nobody
//! else is touched.

use crate::common::*;
use crate::require_termd;

#[test]
fn test_a_sleep_dream_and_its_helpers_ride_the_rail() {
    require_termd!();
    let mut env = setup_test_env();
    let root = tempdir();
    let rootp = root.path().display().to_string();
    let bin = root.path().join("bin").join("agent");
    std::fs::create_dir(bin.parent().unwrap()).unwrap();
    std::fs::write(&bin, "#!/bin/sh\n").unwrap();
    let binp = bin.display().to_string();
    env.cfg_mut().agent_binary = binp.clone();
    let dreamer = spawn_fake(&env, "dream-1");
    let helper = spawn_fake_with(
        &env,
        "dream-1-review",
        agent_service::SpawnOptions {
            spawned_by: "dream-1".into(),
            ..Default::default()
        },
    );
    let other = spawn_fake(&env, "worker");

    let decision = |name: &str, fake: &FakeHook, tool: &str, input: serde_json::Value| -> String {
        let payload = serde_json::json!({
            "hook_event_name": "PreToolUse", "session_id": fake.session_id(), "cwd": rootp,
            "tool_name": tool, "tool_input": input,
        })
        .to_string();
        let (out, err) = env.service.handle_hook(name, "", "", payload.as_bytes());
        if let Err(e) = err {
            panic!("HandleHook {payload}: {e:#}");
        }
        let v: serde_json::Value =
            serde_json::from_slice(&out.unwrap_or_default()).unwrap_or_default();
        v["hookSpecificOutput"]["permissionDecision"]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    let bash = |c: &str| serde_json::json!({ "command": c });

    // No dream yet: nothing is refused.
    assert_eq!(decision("dream-1", &dreamer, "Bash", bash("sudo true")), "");

    let d = env
        .store
        .open_dream_of_kind("h", &agent_store::DreamOf::sleep(), &[], |id| {
            format!("dream-{id}")
        })
        .unwrap();
    assert_eq!(d.agent, "dream-1");

    for (name, fake) in [("dream-1", &dreamer), ("dream-1-review", &helper)] {
        assert_eq!(
            decision(name, fake, "Bash", bash("sudo true")),
            "deny",
            "{name}: sudo"
        );
        assert_eq!(
            decision(name, fake, "Bash", bash("git push origin main")),
            "deny",
            "{name}: push main"
        );
        assert_eq!(
            decision(
                name,
                fake,
                "Edit",
                serde_json::json!({ "file_path": binp, "old_string": "a", "new_string": "b" })
            ),
            "deny",
            "{name}: editing the installed binary"
        );
        assert_eq!(
            decision(name, fake, "Bash", bash("cargo test -q")),
            "",
            "{name}: ordinary work"
        );
        assert_eq!(
            decision(
                name,
                fake,
                "Write",
                serde_json::json!({ "file_path": format!("{rootp}/notes.md"), "content": "x" })
            ),
            "",
            "{name}: writing its own notes"
        );
    }
    // Anyone else is as before.
    assert_eq!(decision("worker", &other, "Bash", bash("sudo true")), "");
}
