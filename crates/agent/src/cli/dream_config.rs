//! `agent dream config`: the host-state settings the current-state survey
//! and the claims check read (docs/DREAMING.md, "The system as it is now"),
//! set by a person. Each value is JSON, checked against its shape before it
//! is stored; unset goes back to the default.

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

/// The keys, their shapes, and what they do.
const KEYS: &[(&str, &str, &str)] = &[
    (
        super::dream_claims::HOST_KEY_RENAMES,
        r#"[{"from":"old","to":"new","keep":["path substring", ...]}]"#,
        "names renamed on this machine: the claims check counts the old one left in repos and memory (default: gomuxai to rmuxai)",
    ),
    (
        super::dream_claims::HOST_KEY_REMOTE_CUES,
        r#"{"lines":[...],"headings":[...],"files":[...]}"#,
        "phrases that mark a line, a section or a note as another host's, so its paths aren't checked on this one (default: a few generic ones)",
    ),
    (
        super::dream_state::HOST_KEY_INSTALLED,
        r#"["/abs/path/to/binary", ...]"#,
        "binaries the survey checks against their repo's head, beside agent (each must take --version)",
    ),
    (
        super::dream_state::HOST_KEY_LOCAL_REPOS,
        r#"["/abs/path/to/repo", ...]"#,
        "repos with no remote on purpose: the survey doesn't raise their commits as unpushed",
    ),
    (
        super::findings::HOST_KEY_ROUTING,
        r#""send" or "hold""#,
        "whether findings go to their owners when a dream commits (default send); hold files them and sends none",
    ),
];

pub const CONFIG: Doc = Doc {
    use_line: "config [get <key> | set <key> <json> | unset <key>]",
    short: "The dream's host settings: renames, remote cues, installed binaries (a person)",
    long: r#"Config shows and sets the host-state settings a dream's current-state
survey and claims check read. With no arguments it lists each key, its
shape, what it does, and its value here (or that it has the default).

  dream.renames      names renamed on this machine; the claims check counts
                     the old name left in repos and memory
  dream.remote_cues  phrases that mark a line, section or note as another
                     host's, so its paths aren't checked on this one
  dream.installed    binaries the survey checks against their repo's head

set takes the whole value as JSON and checks its shape before storing it;
unset goes back to the default. An agent's run of set or unset prompts its
person."#,
    example: r#"  agent dream config
  agent dream config set dream.renames '[{"from":"gomuxai","to":"rmuxai","keep":["CHANGELOG"]}]'
  agent dream config set dream.remote_cues '{"lines":["on the Mac"],"headings":["deployment"],"files":[]}'
  agent dream config unset dream.remote_cues"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_def() -> Def {
    leaf!(CONFIG, ConfigArgs, run_config)
}

fn known(key: &str) -> anyhow::Result<()> {
    if KEYS.iter().any(|(k, _, _)| *k == key) {
        return Ok(());
    }
    let names: Vec<&str> = KEYS.iter().map(|(k, _, _)| *k).collect();
    anyhow::bail!("{key:?} isn't a dream setting: {}", names.join(", "))
}

/// Whether value has key's shape.
fn check(key: &str, value: &str) -> anyhow::Result<()> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Rename {
        from: String,
        to: String,
        #[serde(default)]
        #[allow(dead_code)]
        keep: Vec<String>,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Cues {
        #[serde(default)]
        lines: Vec<String>,
        #[serde(default)]
        headings: Vec<String>,
        #[serde(default)]
        files: Vec<String>,
    }
    let bad = |e: serde_json::Error| anyhow::anyhow!("{key} takes {}: {e}", shape(key));
    match key {
        k if k == super::dream_claims::HOST_KEY_RENAMES => {
            let r: Vec<Rename> = serde_json::from_str(value).map_err(bad)?;
            if r.iter()
                .any(|r| r.from.trim().is_empty() || r.to.trim().is_empty())
            {
                anyhow::bail!("{key}: each rename names its from and its to");
            }
        }
        k if k == super::dream_claims::HOST_KEY_REMOTE_CUES => {
            serde_json::from_str::<Cues>(value).map_err(bad)?;
        }
        k if k == super::findings::HOST_KEY_ROUTING => {
            let v: String = serde_json::from_str(value).map_err(bad)?;
            if v != "send" && v != "hold" {
                anyhow::bail!("{key} takes {}, not {v:?}", shape(key));
            }
        }
        _ => {
            let paths: Vec<String> = serde_json::from_str(value).map_err(bad)?;
            if let Some(p) = paths.iter().find(|p| !p.starts_with('/')) {
                anyhow::bail!("{key}: {p:?} isn't an absolute path");
            }
        }
    }
    Ok(())
}

fn shape(key: &str) -> &'static str {
    KEYS.iter()
        .find(|(k, _, _)| *k == key)
        .map(|(_, s, _)| *s)
        .unwrap_or("")
}

pub fn run_config(ctx: &Ctx, args: &ConfigArgs) -> anyhow::Result<()> {
    let store = ctx.store()?;
    let words: Vec<&str> = args.args.iter().map(String::as_str).collect();
    match words.as_slice() {
        [] => {
            let mut b = String::new();
            for (k, s, what) in KEYS {
                let value = store
                    .get_host_state(k)?
                    .filter(|v| !v.trim().is_empty())
                    .unwrap_or_else(|| "(not set: the default)".to_string());
                b += &format!("{k}: {value}\n  {what}\n  shape: {s}\n");
            }
            ctx.write_out(&b)
        }
        ["get", key] => {
            known(key)?;
            match store.get_host_state(key)?.filter(|v| !v.trim().is_empty()) {
                Some(v) => ctx.write_out(&format!("{v}\n")),
                None => ctx.write_out("(not set: the default)\n"),
            }
        }
        ["set", key, value] => {
            known(key)?;
            if super::logs::in_dream(ctx) {
                anyhow::bail!("a dream doesn't change its own settings: a person does");
            }
            check(key, value)?;
            store.set_host_state(key, value)?;
            ctx.write_out(&format!("Set {key}.\n"))
        }
        ["unset", key] => {
            known(key)?;
            if super::logs::in_dream(ctx) {
                anyhow::bail!("a dream doesn't change its own settings: a person does");
            }
            store.set_host_state(key, "")?;
            ctx.write_out(&format!("Unset {key}: the default holds.\n"))
        }
        _ => anyhow::bail!("config takes nothing, get <key>, set <key> <json>, or unset <key>"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_checked_against_their_shape() {
        let r = super::super::dream_claims::HOST_KEY_RENAMES;
        assert!(
            check(
                r,
                r#"[{"from":"gomuxai","to":"rmuxai","keep":["CHANGELOG"]}]"#
            )
            .is_ok()
        );
        assert!(check(r, r#"[{"from":"","to":"x"}]"#).is_err());
        assert!(check(r, r#"{"from":"a"}"#).is_err());
        let c = super::super::dream_claims::HOST_KEY_REMOTE_CUES;
        assert!(check(c, r#"{"lines":["on the Mac"]}"#).is_ok());
        assert!(
            check(c, r#"{"line":["typo"]}"#).is_err(),
            "unknown fields are refused"
        );
        let i = super::super::dream_state::HOST_KEY_INSTALLED;
        assert!(check(i, r#"["/usr/local/bin/tool"]"#).is_ok());
        assert!(check(i, r#"["tool"]"#).is_err());
        assert!(known("dream.scope").is_err());
    }
}
