//! Loading and validating a Practice Store directory (`practice.toml`,
//! `rules/`, `skills/`, `roles/`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::frontmatter;
use crate::{
    DEFAULT_MAX_ALWAYS_ON_BYTES, DEFAULT_MAX_REPO_AGENTS_MD_BYTES, SCHEMA_VERSION, is_safe_ident,
    validate_store_rel_path,
};

/// Known harness identifiers recognized in rule metadata.
pub const KNOWN_HARNESSES: &[&str] = &["claude", "agy", "shell", "all"];

/// Top-level `practice.toml` manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeManifest {
    pub schema_version: u32,
    pub store_id: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub budgets: BudgetsConfig,
    #[serde(default)]
    pub defaults: DefaultsConfig,
    #[serde(default)]
    pub harnesses: BTreeMap<String, HarnessPathsConfig>,
    /// Optional explicit repository aliases for `[budgets.repo_agents_md]` matching.
    #[serde(default)]
    pub repos: BTreeMap<String, RepoMatchConfig>,
}

/// Optional explicit aliases for matching a canonical repository name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoMatchConfig {
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetsConfig {
    #[serde(default = "default_max_always_on")]
    pub max_always_on_bytes: usize,
    #[serde(default = "default_max_repo_agents_md")]
    pub max_repo_agents_md_bytes: usize,
    #[serde(default = "default_max_start_here")]
    pub max_start_here_bytes: usize,
    /// Per-repo overrides of `max_repo_agents_md_bytes`, keyed by canonical
    /// repo name (`[budgets.repo_agents_md] makepad = { max_bytes, reason }`),
    /// for repos whose AGENTS.md is owned upstream. Kept under `[budgets]`
    /// because `BudgetsConfig` accepts unknown keys, so an older `agent`
    /// still loads a store that carries this table.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub repo_agents_md: BTreeMap<String, RepoAgentsMdBudget>,
}

/// One `[budgets.repo_agents_md]` entry: the AGENTS.md byte cap that applies
/// to one repo in place of `max_repo_agents_md_bytes`, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoAgentsMdBudget {
    pub max_bytes: usize,
    #[serde(default)]
    pub reason: String,
}

fn default_max_always_on() -> usize {
    DEFAULT_MAX_ALWAYS_ON_BYTES
}

fn default_max_repo_agents_md() -> usize {
    DEFAULT_MAX_REPO_AGENTS_MD_BYTES
}

fn default_max_start_here() -> usize {
    4_500
}

impl Default for BudgetsConfig {
    fn default() -> Self {
        Self {
            max_always_on_bytes: default_max_always_on(),
            max_repo_agents_md_bytes: default_max_repo_agents_md(),
            max_start_here_bytes: default_max_start_here(),
            repo_agents_md: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefaultsConfig {
    #[serde(default = "default_rules_dir")]
    pub rules_dir: String,
    #[serde(default = "default_skills_dir")]
    pub skills_dir: String,
    #[serde(default = "default_roles_dir")]
    pub roles_dir: String,
}

fn default_rules_dir() -> String {
    "rules".into()
}
fn default_skills_dir() -> String {
    "skills".into()
}
fn default_roles_dir() -> String {
    "roles".into()
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            rules_dir: default_rules_dir(),
            skills_dir: default_skills_dir(),
            roles_dir: default_roles_dir(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessPathsConfig {
    /// Plugin directory name under `~/.gemini/config/plugins/<plugin_name>` for `agy`.
    #[serde(default)]
    pub plugin_name: String,
}

/// The most characters of a hook's additionalContext Claude Code hands over
/// whole; a longer text becomes a file and a preview.
const MAX_HOOK_CONTEXT_CHARS: usize = 10_000;

/// Scope of a standing rule or skill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleScope {
    Global,
    Host(String),
}

impl RuleScope {
    pub fn parse(s: &str) -> Result<Self> {
        let s = s.trim();
        if s == "global" {
            return Ok(RuleScope::Global);
        }
        if let Some(h) = s.strip_prefix("host:")
            && is_safe_ident(h)
        {
            return Ok(RuleScope::Host(h.to_string()));
        }
        bail!("invalid scope {s:?}: expected \"global\" or \"host:<name>\"")
    }

    pub fn matches_host(&self, host: &str) -> bool {
        match self {
            RuleScope::Global => true,
            RuleScope::Host(h) => !host.is_empty() && h.eq_ignore_ascii_case(host),
        }
    }

    pub fn host_name(&self) -> Option<&str> {
        match self {
            RuleScope::Host(h) => Some(h.as_str()),
            _ => None,
        }
    }
}

/// One standing rule file under `rules/*.md`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleDoc {
    pub rel_path: String,
    pub id: String,
    pub title: String,
    pub scopes: Vec<RuleScope>,
    pub trigger: String,
    pub harnesses: Vec<String>,
    pub priority: i64,
    pub overrides: Vec<String>,
    /// Subagent types (as Claude Code's `agent_type` names them) that start
    /// without the rendered rules file and get this rule from `agent hook`.
    pub subagents: Vec<String>,
    pub summary: String,
    pub body: String,
    pub raw_bytes: usize,
}

impl RuleDoc {
    pub fn matches_host(&self, host: &str) -> bool {
        self.scopes.iter().any(|s| s.matches_host(host))
    }

    pub fn matches_harness(&self, harness: &str) -> bool {
        if harness.is_empty() || harness == "all" || harness == "markdown" {
            return true;
        }
        self.harnesses.is_empty()
            || self
                .harnesses
                .iter()
                .any(|h| h == "all" || h.eq_ignore_ascii_case(harness))
    }
}

/// One on-demand skill under `skills/<name>/SKILL.md`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillDoc {
    pub rel_path: String,
    pub dir_name: String,
    pub name: String,
    pub description: String,
    pub scopes: Vec<RuleScope>,
    pub raw_markdown: String,
}

impl SkillDoc {
    pub fn matches_host(&self, host: &str) -> bool {
        self.scopes.iter().any(|s| s.matches_host(host))
    }
}

/// One reusable role profile under `roles/<name>.md`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleDoc {
    pub rel_path: String,
    pub name: String,
    pub description: String,
    pub body: String,
    pub raw_markdown: String,
}

/// Severity of a validation finding from [`PracticeStore::validate`] or [`check_repo`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueSeverity {
    Error,
    Warning,
}

/// One validation finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckIssue {
    pub severity: IssueSeverity,
    pub path: String,
    pub message: String,
}

/// Complete loaded Practice Store.
#[derive(Debug, Clone)]
pub struct PracticeStore {
    pub root: PathBuf,
    pub manifest: PracticeManifest,
    pub rules: Vec<RuleDoc>,
    pub skills: Vec<SkillDoc>,
    pub roles: Vec<RoleDoc>,
}

impl PracticeStore {
    /// Loads a Practice Store directory from disk.
    pub fn load(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let manifest_path = root.join("practice.toml");
        let manifest_text = fs::read_to_string(&manifest_path)
            .with_context(|| format!("reading {}", manifest_path.display()))?;
        let manifest: PracticeManifest = toml::from_str(&manifest_text)
            .with_context(|| format!("parsing {}", manifest_path.display()))?;
        if manifest.schema_version != SCHEMA_VERSION {
            bail!(
                "{}: unsupported schema_version {} (expected {SCHEMA_VERSION})",
                manifest_path.display(),
                manifest.schema_version
            );
        }

        // Reject any path traversal or absolute paths in defaults before joining.
        validate_store_rel_path("defaults.rules_dir", &manifest.defaults.rules_dir)?;
        validate_store_rel_path("defaults.skills_dir", &manifest.defaults.skills_dir)?;
        validate_store_rel_path("defaults.roles_dir", &manifest.defaults.roles_dir)?;

        let rules = load_rules(&root, &manifest.defaults.rules_dir)?;
        let skills = load_skills(&root, &manifest.defaults.skills_dir)?;
        let roles = load_roles(&root, &manifest.defaults.roles_dir)?;

        Ok(Self {
            root,
            manifest,
            rules,
            skills,
            roles,
        })
    }

    /// Returns all distinct host names referenced in `host:<name>` rules or skills.
    pub fn declared_hosts(&self) -> Vec<String> {
        let hosts: BTreeSet<String> = self
            .rules
            .iter()
            .flat_map(|r| r.scopes.iter())
            .chain(self.skills.iter().flat_map(|s| s.scopes.iter()))
            .filter_map(|s| s.host_name().map(ToOwned::to_owned))
            .collect();
        hosts.into_iter().collect()
    }

    /// Validates store schema, unique IDs, harness lists, override targets,
    /// and byte budgets per host.
    pub fn validate(&self) -> Vec<CheckIssue> {
        let mut issues = Vec::new();
        if !is_safe_ident(&self.manifest.store_id) {
            issues.push(CheckIssue {
                severity: IssueSeverity::Error,
                path: "practice.toml".into(),
                message: format!(
                    "invalid store_id {:?}: expected safe identifier [A-Za-z0-9][A-Za-z0-9._-]{{0,63}}",
                    self.manifest.store_id
                ),
            });
        }

        // Per-repo AGENTS.md budget overrides.
        for (repo, budget) in &self.manifest.budgets.repo_agents_md {
            if !is_safe_ident(repo) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!(
                        "[budgets.repo_agents_md] {repo:?}: expected safe repository identifier"
                    ),
                });
            }
            if budget.max_bytes == 0 {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!("[budgets.repo_agents_md] {repo}: max_bytes must be above 0"),
                });
            }
        }
        if self.manifest.budgets.max_start_here_bytes == 0 {
            issues.push(CheckIssue {
                severity: IssueSeverity::Error,
                path: "practice.toml".into(),
                message: "[budgets] max_start_here_bytes must be above 0".into(),
            });
        }

        // Harness manifest config validation.
        for (hname, hcfg) in &self.manifest.harnesses {
            if !KNOWN_HARNESSES.contains(&hname.as_str()) || hname == "all" {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!("unknown harness section [harnesses.{hname}]"),
                });
            }
            if !hcfg.plugin_name.is_empty() && !is_safe_ident(&hcfg.plugin_name) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!(
                        "invalid harnesses.{hname}.plugin_name {:?}: expected safe identifier",
                        hcfg.plugin_name
                    ),
                });
            }
        }

        // Optional `[repos.*]` alias validation.
        for (rname, rcfg) in &self.manifest.repos {
            if !is_safe_ident(rname) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!("invalid repo name [repos.{rname}]: expected safe identifier"),
                });
            }
            for alias in &rcfg.aliases {
                if alias.trim().is_empty() {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: "practice.toml".into(),
                        message: format!("[repos.{rname}]: alias must not be empty"),
                    });
                }
            }
        }

        // Rule ID uniqueness, safe identifiers, triggers, harness names, and overrides.
        let mut rule_ids = BTreeSet::new();
        for rule in &self.rules {
            if !is_safe_ident(&rule.id) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: rule.rel_path.clone(),
                    message: format!("invalid rule id {:?}: expected safe identifier", rule.id),
                });
            }
            if !rule_ids.insert(rule.id.clone()) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: rule.rel_path.clone(),
                    message: format!("duplicate rule id {:?}", rule.id),
                });
            }
            if rule.trigger != "always" {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: rule.rel_path.clone(),
                    message: format!(
                        "unsupported trigger {:?} in rule {:?} (expected \"always\")",
                        rule.trigger, rule.id
                    ),
                });
            }
            for h in &rule.harnesses {
                if !KNOWN_HARNESSES.contains(&h.as_str()) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("unknown harness {h:?} in rule {:?}", rule.id),
                    });
                }
            }
        }
        let rules_by_id: BTreeMap<&str, &RuleDoc> =
            self.rules.iter().map(|r| (r.id.as_str(), r)).collect();
        for rule in &self.rules {
            for target in &rule.overrides {
                if target == &rule.id {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("rule {:?} cannot override itself", rule.id),
                    });
                } else if !rules_by_id.contains_key(target.as_str()) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("rule {:?} overrides unknown rule {target:?}", rule.id),
                    });
                }
            }
        }

        // Skills metadata, safe identifiers, and reserved name guard.
        for skill in &self.skills {
            if !is_safe_ident(&skill.dir_name) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: format!(
                        "invalid skill directory name {:?}: expected safe identifier",
                        skill.dir_name
                    ),
                });
            }
            if skill.name.is_empty() {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: "missing frontmatter `name`".into(),
                });
            } else if !is_safe_ident(&skill.name) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: format!(
                        "invalid skill name {:?}: expected safe identifier",
                        skill.name
                    ),
                });
            } else if skill.name != skill.dir_name {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: format!(
                        "skill name {:?} does not match directory {:?}",
                        skill.name, skill.dir_name
                    ),
                });
            }
            if skill.dir_name.eq_ignore_ascii_case("agent")
                || skill.name.eq_ignore_ascii_case("agent")
            {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: "skill name \"agent\" is reserved for rmuxai's built-in agent skill"
                        .into(),
                });
            }
            if skill.description.is_empty() {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: skill.rel_path.clone(),
                    message: "missing frontmatter `description`".into(),
                });
            }
        }

        // Roles metadata: safe identifier and uniqueness (prevents path traversal).
        let mut role_names = BTreeSet::new();
        for role in &self.roles {
            if !is_safe_ident(&role.name) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: role.rel_path.clone(),
                    message: format!(
                        "invalid role name {:?}: expected safe identifier without path separators",
                        role.name
                    ),
                });
            } else if !role_names.insert(role.name.to_ascii_lowercase()) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: role.rel_path.clone(),
                    message: format!("duplicate role name {:?}", role.name),
                });
            }
        }

        // Always-on rendered byte budgets for global-only and each declared host,
        // and the size of what each named subagent type gets there.
        let mut hosts = vec![String::new()];
        hosts.extend(self.declared_hosts());
        let max_bytes = self.manifest.budgets.max_always_on_bytes;
        let subagents: BTreeSet<&str> = self
            .rules
            .iter()
            .flat_map(|r| r.subagents.iter().map(String::as_str))
            .collect();
        for host in &hosts {
            let scope = if host.is_empty() {
                "global".to_string()
            } else {
                format!("host:{host}")
            };
            for harness in ["claude", "agy"] {
                let rendered = crate::render::render_always_on(self, host, harness, None);
                if rendered.byte_len > max_bytes {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: self.manifest.defaults.rules_dir.clone(),
                        message: format!(
                            "rendered always-on rules for {scope}/{harness} are {} B, exceeding max_always_on_bytes ({max_bytes} B)",
                            rendered.byte_len
                        ),
                    });
                }
            }
            for agent_type in &subagents {
                let chars = crate::render::render_for_subagent(self, host, "claude", agent_type)
                    .map_or(0, |text| text.chars().count());
                if chars > MAX_HOOK_CONTEXT_CHARS {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: self.manifest.defaults.rules_dir.clone(),
                        message: format!(
                            "the rules for {agent_type} subagents on {scope} are {chars} characters; over {MAX_HOOK_CONTEXT_CHARS}, Claude Code gives the subagent only a preview: name {agent_type} in fewer rules"
                        ),
                    });
                }
            }
        }

        issues
    }
}

/// Audits a target repository for multi-harness rules and skills hygiene:
/// - `CLAUDE.md` without `AGENTS.md` (invisible to `agy`),
/// - `AGENTS.md` exceeding its byte cap (risk of silent truncation): the
///   repo's `[budgets.repo_agents_md]` entry when one matches it (by name,
///   worktree or `[repos.*].aliases`), else `max_repo_agents_md_bytes`,
/// - `CLAUDE.md` missing or lacking an `@AGENTS.md` bridge when `AGENTS.md`
///   is present,
/// - siloed `.agents/skills` vs `.claude/skills`.
///
/// An override that let a file over the default cap pass is reported in
/// [`RepoCheck::notes`], never as an issue.
pub fn check_repo(repo_dir: &Path, manifest: &PracticeManifest) -> RepoCheck {
    check_repo_with_start_here(repo_dir, manifest, None)
}

/// Like [`check_repo`], and also enforces `manifest.budgets.max_start_here_bytes`
/// on `start_here_path` when supplied and present on disk.
pub fn check_repo_with_start_here(
    repo_dir: &Path,
    manifest: &PracticeManifest,
    start_here_path: Option<&Path>,
) -> RepoCheck {
    let mut issues = Vec::new();
    let mut notes = Vec::new();
    let default_cap = manifest.budgets.max_repo_agents_md_bytes;
    let budget = repo_agents_md_budget(repo_dir, manifest);
    let agents_md = repo_dir.join("AGENTS.md");
    let claude_md = repo_dir.join("CLAUDE.md");

    let has_agents = agents_md.is_file();
    let has_claude = claude_md.is_file();

    if has_claude && !has_agents {
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: claude_md.display().to_string(),
            message: "repo has CLAUDE.md without AGENTS.md (invisible to agy); canonicalize in AGENTS.md and bridge CLAUDE.md with `@AGENTS.md`".into(),
        });
    }
    if has_agents {
        if let Ok(meta) = fs::metadata(&agents_md) {
            let len = meta.len() as usize;
            match budget {
                Some((name, b)) if len > b.max_bytes => issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: agents_md.display().to_string(),
                    message: format!(
                        "AGENTS.md is {len} B, exceeding {} B allowed by practice.toml [budgets.repo_agents_md] {name} (risks silent truncation in agy's 24 KB per-file cap)",
                        b.max_bytes
                    ),
                }),
                Some((name, b)) if len > default_cap => notes.push(CheckNote {
                    path: agents_md.display().to_string(),
                    message: format!(
                        "AGENTS.md is {len} B, over the default {default_cap} B; allowed up to {} B by practice.toml [budgets.repo_agents_md] {name}{}",
                        b.max_bytes,
                        if b.reason.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", b.reason)
                        }
                    ),
                }),
                Some(_) => {}
                None if len > default_cap => issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: agents_md.display().to_string(),
                    message: format!(
                        "AGENTS.md is {len} B, exceeding {default_cap} B (risks silent truncation in agy's 24 KB per-file cap)"
                    ),
                }),
                None => {}
            }
        }
        if !has_claude {
            issues.push(CheckIssue {
                severity: IssueSeverity::Warning,
                path: agents_md.display().to_string(),
                message: "repo has AGENTS.md without a 1-line `CLAUDE.md` (`@AGENTS.md`) bridge"
                    .into(),
            });
        } else if let Ok(claude_text) = fs::read_to_string(&claude_md)
            && !claude_md_bridges_agents(&claude_text)
        {
            issues.push(CheckIssue {
                severity: IssueSeverity::Warning,
                path: claude_md.display().to_string(),
                message: "repo has both AGENTS.md and CLAUDE.md, but CLAUDE.md does not include an `@AGENTS.md` bridge".into(),
            });
        }
    }

    let agy_skills = skill_dir_names(&repo_dir.join(".agents/skills"));
    let claude_skills = skill_dir_names(&repo_dir.join(".claude/skills"));
    for name in agy_skills.difference(&claude_skills) {
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: repo_dir
                .join(".agents/skills")
                .join(name)
                .display()
                .to_string(),
            message: format!(
                "repo skill {name:?} exists in .agents/skills/ but not .claude/skills/"
            ),
        });
    }
    for name in claude_skills.difference(&agy_skills) {
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: repo_dir
                .join(".claude/skills")
                .join(name)
                .display()
                .to_string(),
            message: format!(
                "repo skill {name:?} exists in .claude/skills/ but not .agents/skills/"
            ),
        });
    }

    if let Some(sh_path) = start_here_path
        && let Some(issue) = check_start_here_file(sh_path, manifest.budgets.max_start_here_bytes)
    {
        issues.push(issue);
    }

    RepoCheck { issues, notes }
}

/// Returns true iff `claude_text` includes `@AGENTS.md` as its own directive
/// line (trimmed line equals `@AGENTS.md`, not prose mentioning `@AGENTS.md`).
pub fn claude_md_bridges_agents(claude_text: &str) -> bool {
    claude_text.lines().any(|line| line.trim() == "@AGENTS.md")
}

/// Enforces `max_start_here_bytes` on a `start_here.md` file if it exists as a
/// regular file on disk.
pub fn check_start_here_file(path: &Path, max_bytes: usize) -> Option<CheckIssue> {
    if max_bytes == 0 || !path.is_file() {
        return None;
    }
    let len = fs::metadata(path).ok()?.len() as usize;
    if len > max_bytes {
        return Some(CheckIssue {
            severity: IssueSeverity::Error,
            path: path.display().to_string(),
            message: format!(
                "start_here.md is {len} B, exceeding max_start_here_bytes ({max_bytes} B); trim it so spawned agent briefings stay within budget"
            ),
        });
    }
    None
}

/// Maps a project path to Claude Code's per-project memory directory slug
/// (matching `agent_dream::start_here::project_folder`; kept local so
/// `agent-practice` stays free of `agent-dream` / store dependencies, with
/// cross-crate parity pinned in `agent`'s CLI tests).
pub fn project_memory_folder(path: &Path) -> String {
    path.to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

/// Returns the expected project `start_here.md` path under `claude_projects_dir`
/// for `repo_dir`.
pub fn start_here_path_for_repo(claude_projects_dir: &Path, repo_dir: &Path) -> PathBuf {
    claude_projects_dir
        .join(project_memory_folder(repo_dir))
        .join("memory")
        .join("start_here.md")
}

/// Category of a stale doc/claim lead included in [`DocsClaimsReport`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DocsClaimCategory {
    Agent,
    Build,
    Retired,
    Unit,
    #[default]
    Path,
}

/// One stale documentation/memory reference reported under `practice check --docs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocsClaimFinding {
    pub category: DocsClaimCategory,
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub line: usize,
    pub message: String,
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// Structured summary of `agent-dream::claims` stale reference checks run under
/// `agent practice check --docs`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocsClaimsReport {
    #[serde(default)]
    pub total: usize,
    #[serde(default)]
    pub findings: Vec<DocsClaimFinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// Typed output of `agent practice check [--repo DIR | --all-repos] [--docs] [--json]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeCheckReport {
    pub store_root: String,
    pub errors: usize,
    pub warnings: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos_checked: Vec<String>,
    #[serde(default)]
    pub issues: Vec<CheckIssue>,
    /// Budget overrides `--repo` / `--all-repos` applied (`[budgets.repo_agents_md]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<CheckNote>,
    /// Optional `agent-dream::claims` stale reference findings (`--docs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub docs_claims: Option<DocsClaimsReport>,
}

/// What [`check_repo`] found: issues, and notes on budget overrides it applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepoCheck {
    pub issues: Vec<CheckIssue>,
    pub notes: Vec<CheckNote>,
}

/// An informational line from [`check_repo`]: an override it applied, kept
/// separate from [`CheckIssue`] errors and warnings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckNote {
    pub path: String,
    pub message: String,
}

/// The `[budgets.repo_agents_md]` entry (name and budget) that matches the
/// repository at `repo_dir`, if any.
fn repo_agents_md_budget<'m>(
    repo_dir: &Path,
    manifest: &'m PracticeManifest,
) -> Option<(&'m str, &'m RepoAgentsMdBudget)> {
    if manifest.budgets.repo_agents_md.is_empty() {
        return None;
    }
    let id = crate::repo_id::resolve_repo_identity(repo_dir)?;
    manifest
        .budgets
        .repo_agents_md
        .iter()
        .find(|(name, _)| id.matches_repo_name(name, manifest))
        .map(|(name, b)| (name.as_str(), b))
}

fn skill_dir_names(dir: &Path) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let Ok(rd) = fs::read_dir(dir) else {
        return out;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.join("SKILL.md").is_file()
            && let Some(name) = entry.file_name().to_str()
        {
            out.insert(name.to_string());
        }
    }
    out
}

fn parse_scopes(
    parsed: &frontmatter::ParsedMarkdown,
    default_scope: RuleScope,
) -> Result<Vec<RuleScope>> {
    let Some(raw_list) = parsed.get_list("scope") else {
        return Ok(vec![default_scope]);
    };
    if raw_list.is_empty() {
        bail!("scope list must not be empty");
    }
    raw_list.iter().map(|s| RuleScope::parse(s)).collect()
}

fn load_rules(root: &Path, rules_dir: &str) -> Result<Vec<RuleDoc>> {
    let dir = root.join(rules_dir);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut paths: Vec<PathBuf> = fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "md"))
        .collect();
    paths.sort();

    let mut rules = Vec::with_capacity(paths.len());
    for path in paths {
        let fname = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let rel_path = format!("{rules_dir}/{fname}");
        let raw =
            fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let parsed = frontmatter::parse(&raw)
            .with_context(|| format!("parsing frontmatter of {rel_path}"))?;
        let id = parsed
            .get_str("id")
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| fname.trim_end_matches(".md").to_string());
        let title = parsed
            .get_str("title")
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| id.clone());
        let scopes = parse_scopes(&parsed, RuleScope::Global)
            .with_context(|| format!("{rel_path}: invalid scope"))?;
        let trigger = parsed.get_str("trigger").unwrap_or("always").to_string();
        let harnesses = parsed
            .get_list("harnesses")
            .unwrap_or_else(|| vec!["all".to_string()]);
        let priority = parsed
            .get_i64("priority")
            .with_context(|| format!("{rel_path}: invalid priority"))?
            .unwrap_or(50);
        let overrides = parsed.get_list("overrides").unwrap_or_default();
        let subagents = parsed.get_list("subagents").unwrap_or_default();
        let summary = parsed.get_str("summary").unwrap_or("").to_string();

        rules.push(RuleDoc {
            rel_path,
            id,
            title,
            scopes,
            trigger,
            harnesses,
            priority,
            overrides,
            subagents,
            summary,
            body: parsed.body,
            raw_bytes: raw.len(),
        });
    }
    rules.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.id.cmp(&b.id)));
    Ok(rules)
}

fn load_skills(root: &Path, skills_dir: &str) -> Result<Vec<SkillDoc>> {
    let dir = root.join(skills_dir);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut dirs: Vec<PathBuf> = fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_dir())
        .collect();
    dirs.sort();

    let mut skills = Vec::new();
    for sdir in dirs {
        let skill_md = sdir.join("SKILL.md");
        if !skill_md.is_file() {
            continue;
        }
        let dir_name = sdir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        let rel_path = format!("{skills_dir}/{dir_name}/SKILL.md");
        let raw = fs::read_to_string(&skill_md)
            .with_context(|| format!("reading {}", skill_md.display()))?;
        let parsed = frontmatter::parse(&raw)
            .with_context(|| format!("parsing frontmatter of {rel_path}"))?;
        let name = parsed.get_str("name").unwrap_or("").to_string();
        let description = parsed.get_str("description").unwrap_or("").to_string();
        let scopes = parse_scopes(&parsed, RuleScope::Global)
            .with_context(|| format!("{rel_path}: invalid scope"))?;
        skills.push(SkillDoc {
            rel_path,
            dir_name,
            name,
            description,
            scopes,
            raw_markdown: raw,
        });
    }
    Ok(skills)
}

fn load_roles(root: &Path, roles_dir: &str) -> Result<Vec<RoleDoc>> {
    let dir = root.join(roles_dir);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut paths: Vec<PathBuf> = fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "md"))
        .collect();
    paths.sort();

    let mut roles = Vec::new();
    for path in paths {
        let fname = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let rel_path = format!("{roles_dir}/{fname}");
        let raw =
            fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let parsed = frontmatter::parse(&raw)
            .with_context(|| format!("parsing frontmatter of {rel_path}"))?;
        let name = parsed
            .get_str("name")
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| fname.trim_end_matches(".md").to_string());
        let description = parsed.get_str("description").unwrap_or("").to_string();
        roles.push(RoleDoc {
            rel_path,
            name,
            description,
            body: parsed.body,
            raw_markdown: raw,
        });
    }
    Ok(roles)
}
