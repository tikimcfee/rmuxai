//! Deterministic renderers turning a [`PracticeStore`] into harness-specific
//! rule files, `agy` plugin manifests, role overlays, and full prompt bundles.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde_json::{Value, json};

use crate::is_safe_ident;
use crate::repo_id::{RepoIdentity, resolve_repo_identity};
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
            rule.trigger == "always" && rule.matches_host(host) && rule.matches_harness(harness)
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

/// Renders repo- and place-scoped standing rules matching `repo_dir` (resolved
/// worktree-safely via [`resolve_repo_identity`]) that are not already covered
/// by [`render_always_on`] for `(host, harness)`.
pub fn render_repo_overlay(
    store: &PracticeStore,
    host: &str,
    harness: &str,
    repo_dir: &Path,
    meta: Option<&SnapshotMeta>,
) -> RenderedRules {
    let Some(repo_id) = resolve_repo_identity(repo_dir) else {
        return RenderedRules {
            markdown: String::new(),
            byte_len: 0,
            rule_ids: Vec::new(),
            practice_ver: meta.map_or(0, |m| m.practice_ver),
            content_sha256: meta.map_or_else(String::new, |m| m.content_sha256.clone()),
        };
    };
    render_repo_overlay_for_identity(store, host, harness, &repo_id, meta)
}

/// Renders repo- and place-scoped standing rules for a pre-resolved [`RepoIdentity`].
pub fn render_repo_overlay_for_identity(
    store: &PracticeStore,
    host: &str,
    harness: &str,
    repo_id: &RepoIdentity,
    meta: Option<&SnapshotMeta>,
) -> RenderedRules {
    let ver = meta.map_or(0, |m| m.practice_ver);
    let sha = meta.map_or("", |m| m.short_sha());
    let host_label = if host.is_empty() { "global" } else { host };

    let matching: Vec<_> = store
        .rules
        .iter()
        .filter(|rule| {
            rule.trigger == "always"
                && !rule.matches_host(host)
                && rule.matches_repo(repo_id, &store.manifest)
                && rule.matches_harness(harness)
        })
        .collect();
    let suppressed: BTreeSet<&str> = matching
        .iter()
        .flat_map(|r| r.overrides.iter().map(String::as_str))
        .collect();

    let kept: Vec<_> = matching
        .into_iter()
        .filter(|r| !suppressed.contains(r.id.as_str()))
        .collect();
    if kept.is_empty() {
        return RenderedRules {
            markdown: String::new(),
            byte_len: 0,
            rule_ids: Vec::new(),
            practice_ver: ver,
            content_sha256: meta.map_or_else(String::new, |m| m.content_sha256.clone()),
        };
    }

    let mut markdown = format!(
        "<!-- rmuxai-practice:managed store={} ver=v{ver} sha={sha} host={host_label} repo={} -->\n",
        store.manifest.store_id, repo_id.canonical_name
    );
    let mut rule_ids = Vec::with_capacity(kept.len());
    for rule in kept {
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

    let repo_id = opts.repo_dir.as_deref().and_then(resolve_repo_identity);
    if let Some(ref repo) = opts.repo_dir {
        if let Some(ref id) = repo_id {
            let overlay =
                render_repo_overlay_for_identity(store, &opts.host, &opts.harness, id, meta);
            if !overlay.rule_ids.is_empty() {
                out.push('\n');
                out.push_str(overlay.markdown.trim_end());
                out.push('\n');
            }
        }
        let repo_root = repo_id
            .as_ref()
            .map(|id| id.repo_root.as_path())
            .unwrap_or(repo.as_path());
        if let Some(repo_rules) = load_repo_rules(repo_root) {
            out.push_str("\n---\n\n");
            out.push_str(repo_rules.trim_end());
            out.push('\n');
        }
    }

    if let Some(role_md) = render_role(store, &opts.role) {
        out.push_str("\n---\n\n");
        out.push_str(&role_md);
    }

    if matches!(opts.harness.as_str(), "aider" | "shell" | "markdown") {
        let matching_skills: Vec<_> = store
            .skills
            .iter()
            .filter(|sk| {
                sk.matches_host(&opts.host)
                    || repo_id
                        .as_ref()
                        .is_some_and(|id| sk.matches_repo(id, &store.manifest))
            })
            .collect();
        if !matching_skills.is_empty() {
            out.push_str("\n---\n\n## Available Skills\n");
            for skill in matching_skills {
                out.push_str(&format!("- `{}`: {}\n", skill.name, skill.description));
            }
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

/// Name of the git-excluded workspace plugin materialized into
/// `<repo>/.agents/plugins/rmuxai-practice-repo/` by `agent practice apply --repo`.
pub const AGY_REPO_PLUGIN_NAME: &str = "rmuxai-practice-repo";

/// Renders `<repo>/.agents/plugins/rmuxai-practice-repo/plugin.json` for `agy`.
pub fn render_agy_repo_plugin_json(
    store: &PracticeStore,
    repo_name: &str,
    meta: Option<&SnapshotMeta>,
) -> Value {
    let ver = meta.map_or(0, |m| m.practice_ver);
    json!({
        "name": AGY_REPO_PLUGIN_NAME,
        "version": format!("0.0.{ver}"),
        "description": format!(
            "Managed repo/place practice overlay for {repo_name} (store {}, v{ver})",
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
