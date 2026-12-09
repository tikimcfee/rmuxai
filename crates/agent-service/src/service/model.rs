//! Go `internal/service/model.go`.

use std::sync::LazyLock;

use regex::Regex;

/// modelPattern is what spawn --model takes: a model name or alias as CLIs
/// spell them ("opus", "claude-fable-5-1", "claude-opus-5-5[1m]",
/// "gemini-3.8-flash-high", "openrouter/x-ai/grok"). It is shell-quoted on
/// the launch line anyway; the pattern keeps a name from another host to
/// something that reads as a model.
static MODEL_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._:/@\[\]+-]{0,127}$").unwrap());

/// Says why model can't be passed to a CLI's --model, or Ok.
pub fn validate_model(model: &str) -> anyhow::Result<()> {
    if !MODEL_PATTERN.is_match(model) {
        anyhow::bail!(
            "invalid model {}: a model name is letters, digits and . _ : / @ [ ] + -, starting with a letter or digit",
            agent_base::gostd::strconv::quote(model)
        );
    }
    Ok(())
}

/// Says why effort can't be passed to a CLI's --effort, or Ok: it must be
/// one of the roster's efforts (agent_roster::EFFORTS), so a roster entry's
/// effort is always one spawn takes.
pub fn validate_effort(effort: &str) -> anyhow::Result<()> {
    if !agent_roster::EFFORTS.contains(&effort) {
        anyhow::bail!(
            "invalid effort {}: use {}",
            agent_base::gostd::strconv::quote(effort),
            agent_roster::EFFORTS.join(", ")
        );
    }
    Ok(())
}

/// Refuses a model that already names an effort (gemini-4-carbon-high)
/// given with --effort too, for a backend whose model ids carry the effort:
/// the two would name different variants, or the same one twice.
pub(crate) fn check_model_names_no_effort(
    backend_name: &str,
    model: &str,
    effort: &str,
    model_from_config: bool,
) -> anyhow::Result<()> {
    if let Some(named) = agent_roster::EFFORTS
        .iter()
        .find(|e| model.ends_with(&format!("-{e}")))
    {
        let base = &model[..model.len() - named.len() - 1];
        if model_from_config {
            anyhow::bail!(
                "configured model {model} (from config.json spawn.models.{backend_name}) already names effort {named}, and --effort says {effort}: for {backend_name}, pass a base model (--model {base} --effort {effort}) or clear it (--model \"\" --effort {effort})"
            );
        }
        anyhow::bail!(
            "model {model} already names effort {named}, and --effort says {effort}: for {backend_name}, give the model without it (--model {base} --effort {effort})"
        );
    }
    Ok(())
}

/// The error for spawn --effort on a backend that takes none.
pub(crate) fn effort_refusal(backend_name: &str) -> anyhow::Error {
    anyhow::anyhow!("backend {backend_name} takes no --effort: claude and agy do")
}

/// modelRefusal is the error for spawn --model on a backend that takes none.
pub(crate) fn model_refusal(backend_name: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "backend {backend_name} takes no --model: claude, agy and aider do (for another, put the model in its launch command)"
    )
}

/// Resolved spawn model and effort together with their provenance labels
/// (`""` for backend default, `"request"` for explicit caller input, `"config"`
/// for `<data dir>/config.json` `spawn.models` / `spawn.effort`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedSpawnModel {
    pub model: String,
    pub model_source: &'static str,
    pub effort: String,
    pub effort_source: &'static str,
}

/// Resolves the effective `model` and `effort` for a spawn on `backend` from
/// explicit request/flag values and `cfg.spawn`.
///
/// - Explicit non-empty `req_model` / `req_effort` always wins (`"request"`),
///   leaving capability and conflict checks to [`crate::AgentService::spawn`]
///   so invalid explicit combinations still error as before.
/// - Config defaults (`spawn.models.<backend>` / `spawn.effort`) apply only
///   when `allow_config_model` / `allow_config_effort` is true and the backend
///   supports that capability.
/// - Config `spawn.effort` is skipped when the resolved `model` already embeds
///   an effort for a backend whose model ids carry the effort (e.g. `agy` with
///   `gemini-3.8-flash-medium`), so a global `spawn.effort` does not break a
///   backend-specific model id that already names an effort.
pub fn resolve_spawn_model_and_effort(
    backends: &agent_backend::Registry,
    cfg: &agent_base::config::Config,
    backend: &str,
    req_model: &str,
    req_effort: &str,
    allow_config_model: bool,
    allow_config_effort: bool,
) -> ResolvedSpawnModel {
    let provider = backends.create_provider(backend, Default::default()).ok();
    let takes_model = provider
        .as_ref()
        .is_some_and(|p| p.as_model_chooser().is_some());
    let takes_effort = provider
        .as_ref()
        .is_some_and(|p| p.as_effort_chooser().is_some());

    let (model, model_source) = if !req_model.is_empty() {
        (req_model.to_string(), "request")
    } else if allow_config_model && takes_model {
        match cfg.spawn.model_for(backend) {
            Some(m) => (m.to_string(), "config"),
            None => (String::new(), ""),
        }
    } else {
        (String::new(), "")
    };

    let (effort, effort_source) = if !req_effort.is_empty() {
        (req_effort.to_string(), "request")
    } else if allow_config_effort && takes_effort && !cfg.spawn.effort.is_empty() {
        let conflicts_with_model = provider
            .as_ref()
            .and_then(|p| p.as_effort_chooser())
            .is_some_and(|ec| {
                !model.is_empty()
                    && ec.model_at_effort(&model, &cfg.spawn.effort).is_some()
                    && check_model_names_no_effort(backend, &model, &cfg.spawn.effort, false)
                        .is_err()
            });
        if conflicts_with_model {
            (String::new(), "")
        } else {
            (cfg.spawn.effort.clone(), "config")
        }
    } else {
        (String::new(), "")
    };

    ResolvedSpawnModel {
        model,
        model_source,
        effort,
        effort_source,
    }
}
