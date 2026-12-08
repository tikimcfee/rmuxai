//! Deterministic renderers turning a [`PracticeStore`] into harness-specific
//! rule files, `agy` plugin manifests, role overlays, and full prompt bundles.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde_json::{Value, json};

use crate::is_safe_ident;
use crate::snapshot::SnapshotMeta;
use crate::store::PracticeStore;

/// Rendered always-on standing rules for one `(host, harness)` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedRules {
    pub markdown: String,
    pub byte_len: usize,
    pub rule_ids: Vec<String>,
    pub practice_ver: u64,
    pub content_sha256: String,
}

/// Options for [`render_bundle`].
#[derive(Debug, Clone, Default)]
pub struct RenderOptions {
    pub host: String,
    pub harness: String,
    pub role: String,
    pub repo_dir: Option<std::path::PathBuf>,
}

/// Renders all matching always-on standing rules for `(host, harness)` in
/// deterministic `(priority, id)` order, prefixed with a compact managed
/// watermark comment.
pub fn render_always_on(
    store: &PracticeStore,
    host: &str,
    harness: &str,
    meta: Option<&SnapshotMeta>,
) -> RenderedRules {
    let ver = meta.map_or(0, |m| m.practice_ver);
    let sha = meta.map_or("", |m| m.short_sha());
    let host_label = if host.is_empty() { "global" } else { host };

    let mut markdown = format!(
        "<!-- rmuxai-practice:managed store={} ver=v{ver} sha={sha} host={host_label} -->\n",
        store.manifest.store_id
    );
    let mut rule_ids = Vec::new();

    // First collect matching rules and honor any explicit `overrides` declared
    // by active rules for this `(host, harness)`.
    let matching: Vec<_> = store
        .rules
        .iter()
        .filter(|rule| {
            rule.trigger == "always"
                && rule.scope.matches_host(host)
                && rule.matches_harness(harness)
        })
        .collect();
    let suppressed: BTreeSet<&str> = matching
        .iter()
        .flat_map(|r| r.overrides.iter().map(String::as_str))
        .collect();

    for rule in matching {
        if suppressed.contains(rule.id.as_str()) {
            continue;
        }
        rule_ids.push(rule.id.clone());
        markdown.push('\n');
        markdown.push_str(rule.body.trim_end());
        markdown.push('\n');
    }

    let byte_len = markdown.len();
    RenderedRules {
        markdown,
        byte_len,
        rule_ids,
        practice_ver: ver,
        content_sha256: meta.map_or_else(String::new, |m| m.content_sha256.clone()),
    }
}

/// Renders a named role overlay (`roles/<name>.md`) if present in the store.
pub fn render_role(store: &PracticeStore, role_name: &str) -> Option<String> {
    if role_name.trim().is_empty() {
        return None;
    }
    let role = store
        .roles
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case(role_name))?;
    Some(format!("## Role: {}\n\n{}\n", role.name, role.body.trim()))
}

/// Renders a complete prompt bundle for cloud sessions, `aider` conventions,
/// custom `--backend-config` harnesses, or `agent practice render`.
pub fn render_bundle(
    store: &PracticeStore,
    meta: Option<&SnapshotMeta>,
    opts: &RenderOptions,
) -> String {
    let rendered = render_always_on(store, &opts.host, &opts.harness, meta);
    let mut out = rendered.markdown;

    if let Some(ref repo) = opts.repo_dir {
        if let Some(repo_name) = repo.file_name().and_then(|s| s.to_str()) {
            for rule in &store.rules {
                if rule.trigger == "always"
                    && rule.scope.matches_repo(repo_name)
                    && rule.matches_harness(&opts.harness)
                {
                    out.push('\n');
                    out.push_str(rule.body.trim_end());
                    out.push('\n');
                }
            }
        }
        if let Some(repo_rules) = load_repo_rules(repo) {
            out.push_str("\n---\n\n");
            out.push_str(repo_rules.trim_end());
            out.push('\n');
        }
    }

    if let Some(role_md) = render_role(store, &opts.role) {
        out.push_str("\n---\n\n");
        out.push_str(&role_md);
    }

    if !store.skills.is_empty() && matches!(opts.harness.as_str(), "aider" | "shell" | "markdown") {
        out.push_str("\n---\n\n## Available Skills\n");
        for skill in &store.skills {
            out.push_str(&format!("- `{}`: {}\n", skill.name, skill.description));
        }
    }

    out
}

fn load_repo_rules(repo_dir: &Path) -> Option<String> {
    let agents_md = repo_dir.join("AGENTS.md");
    if let Ok(s) = fs::read_to_string(&agents_md)
        && !s.trim().is_empty()
    {
        return Some(s);
    }
    let claude_md = repo_dir.join("CLAUDE.md");
    if let Ok(s) = fs::read_to_string(&claude_md)
        && !s.trim().is_empty()
    {
        return Some(s);
    }
    None
}

/// Returns the validated `agy` plugin directory name (default `"rmuxai-practice"`).
pub fn agy_plugin_name(store: &PracticeStore) -> &str {
    store
        .manifest
        .harnesses
        .get("agy")
        .map(|h| h.plugin_name.as_str())
        .filter(|s| is_safe_ident(s))
        .unwrap_or("rmuxai-practice")
}

/// Renders `~/.gemini/config/plugins/<plugin>/plugin.json` for `agy`.
pub fn render_agy_plugin_json(store: &PracticeStore, meta: Option<&SnapshotMeta>) -> Value {
    let plugin_name = agy_plugin_name(store);
    let ver = meta.map_or(0, |m| m.practice_ver);
    json!({
        "name": plugin_name,
        "version": format!("0.0.{ver}"),
        "description": format!(
            "Managed fleet standing rules, skills, and PreToolUse guardrails (store {}, v{ver})",
            store.manifest.store_id
        )
    })
}

/// Renders `~/.gemini/config/plugins/<plugin>/hooks.json` so interactive `agy`
/// sessions also enforce `hooks/policies.toml` (`stop-by-pid`) via `agent practice hook`.
pub fn render_agy_hooks_json(agent_binary: &str) -> Value {
    let bin = if agent_binary.is_empty() {
        "agent"
    } else {
        agent_binary
    };
    let quoted = agent_base::util::shell_quote(bin);
    let cmd = format!("{quoted} practice hook --harness agy --event PreToolUse");
    json!({
        "rmuxai-practice-guard": {
            "enabled": true,
            "PreToolUse": [
                {
                    "matcher": "^run_command$",
                    "hooks": [
                        {
                            "type": "command",
                            "command": cmd,
                            "timeout": 10
                        }
                    ]
                }
            ]
        }
    })
}
