//! Loading and validating a Practice Store directory (`practice.toml`,
//! `INDEX.md`, `rules/`, `hooks/policies.toml`, `skills/`, `roles/`,
//! `profiles/`, `places/`).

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

/// Known harness identifiers recognized in rule/hook/profile metadata.
pub const KNOWN_HARNESSES: &[&str] = &["claude", "agy", "aider", "shell", "all"];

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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetsConfig {
    #[serde(default = "default_max_always_on")]
    pub max_always_on_bytes: usize,
    #[serde(default = "default_max_repo_agents_md")]
    pub max_repo_agents_md_bytes: usize,
    #[serde(default = "default_max_start_here")]
    pub max_start_here_bytes: usize,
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
    #[serde(default = "default_profiles_dir")]
    pub profiles_dir: String,
    #[serde(default = "default_places_dir")]
    pub places_dir: String,
    #[serde(default = "default_hooks_policy")]
    pub hooks_policy: String,
    #[serde(default = "default_index_file")]
    pub index_file: String,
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
fn default_profiles_dir() -> String {
    "profiles".into()
}
fn default_places_dir() -> String {
    "places".into()
}
fn default_hooks_policy() -> String {
    "hooks/policies.toml".into()
}
fn default_index_file() -> String {
    "INDEX.md".into()
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            rules_dir: default_rules_dir(),
            skills_dir: default_skills_dir(),
            roles_dir: default_roles_dir(),
            profiles_dir: default_profiles_dir(),
            places_dir: default_places_dir(),
            hooks_policy: default_hooks_policy(),
            index_file: default_index_file(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessPathsConfig {
    /// Plugin directory name under `~/.gemini/config/plugins/<plugin_name>` for `agy`.
    #[serde(default)]
    pub plugin_name: String,
}

/// Scope of a standing rule file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleScope {
    Global,
    Host(String),
    Repo(String),
}

impl RuleScope {
    pub fn parse(s: &str) -> Result<Self> {
        if s == "global" {
            return Ok(RuleScope::Global);
        }
        if let Some(h) = s.strip_prefix("host:")
            && is_safe_ident(h)
        {
            return Ok(RuleScope::Host(h.to_string()));
        }
        if let Some(r) = s.strip_prefix("repo:")
            && is_safe_ident(r)
        {
            return Ok(RuleScope::Repo(r.to_string()));
        }
        bail!("invalid rule scope {s:?}: expected \"global\", \"host:<name>\", or \"repo:<name>\"")
    }

    pub fn matches_host(&self, host: &str) -> bool {
        match self {
            RuleScope::Global => true,
            RuleScope::Host(h) => !host.is_empty() && h.eq_ignore_ascii_case(host),
            RuleScope::Repo(_) => false,
        }
    }

    pub fn matches_repo(&self, repo_name: &str) -> bool {
        match self {
            RuleScope::Repo(r) => !repo_name.is_empty() && r.eq_ignore_ascii_case(repo_name),
            _ => false,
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
    pub scope: RuleScope,
    pub trigger: String,
    pub harnesses: Vec<String>,
    pub priority: i64,
    pub overrides: Vec<String>,
    pub summary: String,
    pub body: String,
    pub raw_bytes: usize,
}

impl RuleDoc {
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

/// Declarative hook guardrail file (`hooks/policies.toml`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookPoliciesFile {
    #[serde(default = "default_schema_v1")]
    pub schema_version: u32,
    #[serde(default)]
    pub policies: BTreeMap<String, HookPolicy>,
}

fn default_schema_v1() -> u32 {
    SCHEMA_VERSION
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookPolicy {
    #[serde(default)]
    pub enabled: bool,
    /// `"deny"` or `"warn"`.
    #[serde(default = "default_action_deny")]
    pub action: String,
    #[serde(default)]
    pub harnesses: Vec<String>,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub rule_ref: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub reason: String,
}

fn default_action_deny() -> String {
    "deny".into()
}

/// One on-demand skill under `skills/<name>/SKILL.md`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillDoc {
    pub rel_path: String,
    pub dir_name: String,
    pub name: String,
    pub description: String,
    pub raw_markdown: String,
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

/// One named settings profile under `profiles/<name>.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileDoc {
    pub rel_path: String,
    pub name: String,
    pub description: String,
    pub harnesses: Vec<String>,
    pub raw_toml: String,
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
    pub index_markdown: Option<String>,
    pub rules: Vec<RuleDoc>,
    pub hooks: HookPoliciesFile,
    pub skills: Vec<SkillDoc>,
    pub roles: Vec<RoleDoc>,
    pub profiles: Vec<ProfileDoc>,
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
        validate_store_rel_path("defaults.profiles_dir", &manifest.defaults.profiles_dir)?;
        validate_store_rel_path("defaults.places_dir", &manifest.defaults.places_dir)?;
        validate_store_rel_path("defaults.hooks_policy", &manifest.defaults.hooks_policy)?;
        validate_store_rel_path("defaults.index_file", &manifest.defaults.index_file)?;

        let index_path = root.join(&manifest.defaults.index_file);
        let index_markdown = match fs::read_to_string(&index_path) {
            Ok(s) => Some(s),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).with_context(|| format!("reading {}", index_path.display())),
        };

        let rules = load_rules(&root, &manifest.defaults.rules_dir)?;
        let hooks = load_hooks(&root, &manifest.defaults.hooks_policy)?;
        let skills = load_skills(&root, &manifest.defaults.skills_dir)?;
        let roles = load_roles(&root, &manifest.defaults.roles_dir)?;
        let profiles = load_profiles(&root, &manifest.defaults.profiles_dir)?;

        Ok(Self {
            root,
            manifest,
            index_markdown,
            rules,
            hooks,
            skills,
            roles,
            profiles,
        })
    }

    /// Returns all distinct host names referenced in `host:<name>` rules.
    pub fn declared_hosts(&self) -> Vec<String> {
        let hosts: BTreeSet<String> = self
            .rules
            .iter()
            .filter_map(|r| r.scope.host_name().map(ToOwned::to_owned))
            .collect();
        hosts.into_iter().collect()
    }

    /// Validates store schema, unique IDs, harness lists, override targets,
    /// byte budgets per host, and two-way `INDEX.md` catalog coverage.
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
        for rule in &self.rules {
            for target in &rule.overrides {
                if target == &rule.id {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("rule {:?} cannot override itself", rule.id),
                    });
                } else if !rule_ids.contains(target) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("rule {:?} overrides unknown rule {target:?}", rule.id),
                    });
                }
            }
        }

        // Hook policies.
        for (name, policy) in &self.hooks.policies {
            if !crate::guard::KNOWN_POLICY_IDS.contains(&name.as_str()) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: self.manifest.defaults.hooks_policy.clone(),
                    message: format!(
                        "unknown hook policy {name:?} (known policies: {})",
                        crate::guard::KNOWN_POLICY_IDS.join(", ")
                    ),
                });
            }
            if policy.action != "deny" && policy.action != "warn" {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: self.manifest.defaults.hooks_policy.clone(),
                    message: format!(
                        "policy {name:?}: invalid action {:?} (expected \"deny\" or \"warn\")",
                        policy.action
                    ),
                });
            }
            for h in &policy.harnesses {
                if !KNOWN_HARNESSES.contains(&h.as_str()) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: self.manifest.defaults.hooks_policy.clone(),
                        message: format!("policy {name:?}: unknown harness {h:?}"),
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

        // Profiles metadata.
        for profile in &self.profiles {
            if !is_safe_ident(&profile.name) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: profile.rel_path.clone(),
                    message: format!(
                        "invalid profile name {:?}: expected safe identifier",
                        profile.name
                    ),
                });
            }
            for h in &profile.harnesses {
                if !KNOWN_HARNESSES.contains(&h.as_str()) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: profile.rel_path.clone(),
                        message: format!("profile {:?}: unknown harness {h:?}", profile.name),
                    });
                }
            }
        }

        // Always-on rendered byte budgets for global-only and each declared host.
        let mut hosts = vec![String::new()];
        hosts.extend(self.declared_hosts());
        let max_bytes = self.manifest.budgets.max_always_on_bytes;
        for host in &hosts {
            for harness in ["claude", "agy"] {
                let rendered = crate::render::render_always_on(self, host, harness, None);
                if rendered.byte_len > max_bytes {
                    let scope = if host.is_empty() {
                        "global".to_string()
                    } else {
                        format!("host:{host}")
                    };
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
        }

        // INDEX.md presence and two-way catalog coverage (disk -> INDEX and INDEX -> disk).
        match &self.index_markdown {
            None => issues.push(CheckIssue {
                severity: IssueSeverity::Error,
                path: self.manifest.defaults.index_file.clone(),
                message: "missing master INDEX.md listing every rule and where it applies".into(),
            }),
            Some(index) => {
                let mut known_paths = BTreeSet::new();
                for rule in &self.rules {
                    known_paths.insert(rule.rel_path.as_str());
                    if !index_contains_token(index, &rule.rel_path) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!("INDEX.md does not list rule file {}", rule.rel_path),
                        });
                    }
                }
                for skill in &self.skills {
                    known_paths.insert(skill.rel_path.as_str());
                    if !index_contains_token(index, &skill.rel_path) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!("INDEX.md does not list skill {}", skill.rel_path),
                        });
                    }
                }
                for role in &self.roles {
                    known_paths.insert(role.rel_path.as_str());
                    if !index_contains_token(index, &role.rel_path) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!("INDEX.md does not list role {}", role.rel_path),
                        });
                    }
                }
                for profile in &self.profiles {
                    known_paths.insert(profile.rel_path.as_str());
                    if !index_contains_token(index, &profile.rel_path) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!("INDEX.md does not list profile {}", profile.rel_path),
                        });
                    }
                }
                for policy_id in self.hooks.policies.keys() {
                    if !index_contains_token(index, policy_id) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!("INDEX.md does not list hook policy {policy_id:?}"),
                        });
                    }
                }

                // Reverse coverage: flag stale catalog entries pointing to non-existent store files.
                for referenced in extract_index_store_paths(index, &self.manifest.defaults) {
                    if !known_paths.contains(referenced.as_str()) {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.index_file.clone(),
                            message: format!(
                                "INDEX.md references {referenced}, which does not exist in the store"
                            ),
                        });
                    }
                }
            }
        }

        issues
    }
}

/// Audits a target repository for multi-harness rules and skills hygiene:
/// - `CLAUDE.md` without `AGENTS.md` (invisible to `agy`),
/// - `AGENTS.md` exceeding `max_agents_md_bytes` (risk of silent truncation),
/// - siloed `.agents/skills` vs `.claude/skills`.
pub fn check_repo(repo_dir: &Path, max_agents_md_bytes: usize) -> Vec<CheckIssue> {
    let mut issues = Vec::new();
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
        if let Ok(meta) = fs::metadata(&agents_md)
            && meta.len() as usize > max_agents_md_bytes
        {
            issues.push(CheckIssue {
                severity: IssueSeverity::Error,
                path: agents_md.display().to_string(),
                message: format!(
                    "AGENTS.md is {} B, exceeding {max_agents_md_bytes} B (risks silent truncation in agy's 24 KB per-file cap)",
                    meta.len()
                ),
            });
        }
        if !has_claude {
            issues.push(CheckIssue {
                severity: IssueSeverity::Warning,
                path: agents_md.display().to_string(),
                message: "repo has AGENTS.md without a 1-line `CLAUDE.md` (`@AGENTS.md`) bridge"
                    .into(),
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
                "repo skill {name:?} exists in .agents/skills/ but not .claude/skills/ (run `agent practice apply --repo` to bridge)"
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
                "repo skill {name:?} exists in .claude/skills/ but not .agents/skills/ (run `agent practice apply --repo` to bridge)"
            ),
        });
    }

    issues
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
        let scope_str = parsed.get_str("scope").unwrap_or("global");
        let scope =
            RuleScope::parse(scope_str).with_context(|| format!("{rel_path}: invalid scope"))?;
        let trigger = parsed.get_str("trigger").unwrap_or("always").to_string();
        let harnesses = parsed
            .get_list("harnesses")
            .unwrap_or_else(|| vec!["all".to_string()]);
        let priority = parsed
            .get_i64("priority")
            .with_context(|| format!("{rel_path}: invalid priority"))?
            .unwrap_or(50);
        let overrides = parsed.get_list("overrides").unwrap_or_default();
        let summary = parsed.get_str("summary").unwrap_or("").to_string();

        rules.push(RuleDoc {
            rel_path,
            id,
            title,
            scope,
            trigger,
            harnesses,
            priority,
            overrides,
            summary,
            body: parsed.body,
            raw_bytes: raw.len(),
        });
    }
    rules.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.id.cmp(&b.id)));
    Ok(rules)
}

fn load_hooks(root: &Path, rel: &str) -> Result<HookPoliciesFile> {
    let path = root.join(rel);
    if !path.is_file() {
        return Ok(HookPoliciesFile::default());
    }
    let text = fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    let parsed: HookPoliciesFile =
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    Ok(parsed)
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
        skills.push(SkillDoc {
            rel_path,
            dir_name,
            name,
            description,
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

fn load_profiles(root: &Path, profiles_dir: &str) -> Result<Vec<ProfileDoc>> {
    let dir = root.join(profiles_dir);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut paths: Vec<PathBuf> = fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "toml"))
        .collect();
    paths.sort();

    #[derive(Deserialize, Default)]
    struct ProfileHead {
        #[serde(default)]
        name: String,
        #[serde(default)]
        description: String,
        #[serde(default)]
        harnesses: Vec<String>,
    }

    let mut profiles = Vec::new();
    for path in paths {
        let fname = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let rel_path = format!("{profiles_dir}/{fname}");
        let raw =
            fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let head: ProfileHead =
            toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
        let name = if head.name.is_empty() {
            fname.trim_end_matches(".toml").to_string()
        } else {
            head.name
        };
        profiles.push(ProfileDoc {
            rel_path,
            name,
            description: head.description,
            harnesses: head.harnesses,
            raw_toml: raw,
        });
    }
    Ok(profiles)
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/')
}

/// Checks whether `needle` appears in `index` on token boundaries (so
/// `stop-by-pid` does not match `stop-by-pids`).
fn index_contains_token(index: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let bytes = index.as_bytes();
    let mut start = 0usize;
    while let Some(rel_pos) = index[start..].find(needle) {
        let pos = start + rel_pos;
        let end = pos + needle.len();
        let before_ok = pos == 0 || !is_token_char(bytes[pos - 1]);
        let after_ok = end == bytes.len() || !is_token_char(bytes[end]);
        if before_ok && after_ok {
            return true;
        }
        start = pos + 1;
    }
    false
}

/// Extracts concrete catalog file paths from `INDEX.md` under `rules/`,
/// `skills/`, `roles/`, and `profiles/` for reverse coverage validation.
fn extract_index_store_paths(index: &str, defaults: &DefaultsConfig) -> BTreeSet<String> {
    let rules_pfx = format!("{}/", defaults.rules_dir);
    let skills_pfx = format!("{}/", defaults.skills_dir);
    let roles_pfx = format!("{}/", defaults.roles_dir);
    let profiles_pfx = format!("{}/", defaults.profiles_dir);

    let mut out = BTreeSet::new();
    for raw in index.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '`' | '(' | ')' | '[' | ']' | '"' | '\'' | ',' | ';' | '|'
            )
    }) {
        let tok = raw.trim_matches(|c: char| matches!(c, ':' | '*' | '.'));
        if tok.is_empty()
            || tok.contains('*')
            || tok.contains('<')
            || tok.contains('>')
            || tok.contains('{')
            || tok.contains('}')
        {
            continue;
        }
        let is_rule = tok.starts_with(&rules_pfx) && tok.ends_with(".md");
        let is_skill = tok.starts_with(&skills_pfx) && tok.ends_with("/SKILL.md");
        let is_role = tok.starts_with(&roles_pfx) && tok.ends_with(".md");
        let is_profile = tok.starts_with(&profiles_pfx) && tok.ends_with(".toml");
        if is_rule || is_skill || is_role || is_profile {
            out.insert(tok.to_string());
        }
    }
    out
}
