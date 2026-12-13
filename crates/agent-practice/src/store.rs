//! Loading and validating a Practice Store directory (`practice.toml`,
//! `INDEX.md`, `rules/`, `hooks/policies.toml`, `skills/`, `roles/`,
//! `profiles/`, `places/`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::frontmatter;
use crate::repo_id::RepoIdentity;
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
    /// Named repository groups referenced by `scope: place:<name>`.
    #[serde(default)]
    pub places: BTreeMap<String, PlaceConfig>,
    /// Optional explicit repository aliases for worktree/remote matching.
    #[serde(default)]
    pub repos: BTreeMap<String, RepoMatchConfig>,
}

/// Named group of repositories sharing domain-specific rules or skills.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaceConfig {
    #[serde(default)]
    pub repos: Vec<String>,
    #[serde(default)]
    pub description: String,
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
    /// Legacy unmanaged plugin directory names under `~/.gemini/config/plugins/`
    /// superseded by `plugin_name` (backed up and removed on `--adopt-existing`).
    #[serde(default)]
    pub replaces_plugins: Vec<String>,
}

/// Scope of a standing rule or skill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleScope {
    Global,
    Host(String),
    Repo(String),
    Place(String),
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
        if let Some(r) = s.strip_prefix("repo:")
            && is_safe_ident(r)
        {
            return Ok(RuleScope::Repo(r.to_string()));
        }
        if let Some(p) = s.strip_prefix("place:")
            && is_safe_ident(p)
        {
            return Ok(RuleScope::Place(p.to_string()));
        }
        bail!(
            "invalid scope {s:?}: expected \"global\", \"host:<name>\", \"repo:<name>\", or \"place:<name>\""
        )
    }

    pub fn matches_host(&self, host: &str) -> bool {
        match self {
            RuleScope::Global => true,
            RuleScope::Host(h) => !host.is_empty() && h.eq_ignore_ascii_case(host),
            RuleScope::Repo(_) | RuleScope::Place(_) => false,
        }
    }

    pub fn matches_repo(&self, repo_id: &RepoIdentity, manifest: &PracticeManifest) -> bool {
        match self {
            RuleScope::Repo(r) => repo_id.matches_repo_name(r, manifest),
            RuleScope::Place(p) => repo_id.matches_place(p, manifest),
            RuleScope::Global | RuleScope::Host(_) => false,
        }
    }

    pub fn host_name(&self) -> Option<&str> {
        match self {
            RuleScope::Host(h) => Some(h.as_str()),
            _ => None,
        }
    }

    pub fn repo_name(&self) -> Option<&str> {
        match self {
            RuleScope::Repo(r) => Some(r.as_str()),
            _ => None,
        }
    }

    pub fn place_name(&self) -> Option<&str> {
        match self {
            RuleScope::Place(p) => Some(p.as_str()),
            _ => None,
        }
    }
}

/// One standing rule file under `rules/*.md` or `places/*.md`.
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
    pub summary: String,
    pub body: String,
    pub raw_bytes: usize,
}

impl RuleDoc {
    pub fn matches_host(&self, host: &str) -> bool {
        self.scopes.iter().any(|s| s.matches_host(host))
    }

    pub fn matches_repo(&self, repo_id: &RepoIdentity, manifest: &PracticeManifest) -> bool {
        self.scopes
            .iter()
            .any(|s| s.matches_repo(repo_id, manifest))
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
    /// `"deny"`, `"ask"`, or `"warn"`.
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
    pub scopes: Vec<RuleScope>,
    pub raw_markdown: String,
}

impl SkillDoc {
    pub fn matches_host(&self, host: &str) -> bool {
        self.scopes.iter().any(|s| s.matches_host(host))
    }

    pub fn matches_repo(&self, repo_id: &RepoIdentity, manifest: &PracticeManifest) -> bool {
        self.scopes
            .iter()
            .any(|s| s.matches_repo(repo_id, manifest))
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

        let mut rules = load_rules(&root, &manifest.defaults.rules_dir, false)?;
        let place_rules = load_rules(&root, &manifest.defaults.places_dir, true)?;
        rules.extend(place_rules);
        rules.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.id.cmp(&b.id)));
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

    /// Returns all distinct canonical repository names declared in `[places.*]`,
    /// `[repos.*]`, or `repo:<name>` scopes.
    pub fn declared_repos(&self) -> Vec<String> {
        let mut repos = BTreeSet::new();
        for place in self.manifest.places.values() {
            for r in &place.repos {
                if !r.is_empty() {
                    repos.insert(r.clone());
                }
            }
        }
        for r in self.manifest.repos.keys() {
            if !r.is_empty() {
                repos.insert(r.clone());
            }
        }
        for s in self
            .rules
            .iter()
            .flat_map(|r| r.scopes.iter())
            .chain(self.skills.iter().flat_map(|s| s.scopes.iter()))
        {
            if let Some(r) = s.repo_name() {
                repos.insert(r.to_string());
            }
        }
        repos.into_iter().collect()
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

        // Per-repo AGENTS.md budget overrides.
        if !self.manifest.budgets.repo_agents_md.is_empty() {
            let known: BTreeSet<String> = self
                .declared_repos()
                .into_iter()
                .map(|r| r.to_ascii_lowercase())
                .collect();
            for (repo, budget) in &self.manifest.budgets.repo_agents_md {
                if budget.max_bytes == 0 {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: "practice.toml".into(),
                        message: format!(
                            "[budgets.repo_agents_md] {repo}: max_bytes must be above 0"
                        ),
                    });
                }
                if !known.contains(&repo.to_ascii_lowercase()) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Warning,
                        path: "practice.toml".into(),
                        message: format!(
                            "[budgets.repo_agents_md] {repo}: no repo of that name is declared in [places.*], [repos.*] or a repo: scope"
                        ),
                    });
                }
            }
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
            let effective_plugin = if hcfg.plugin_name.is_empty() {
                "rmuxai-practice"
            } else {
                hcfg.plugin_name.as_str()
            };
            for legacy in &hcfg.replaces_plugins {
                if !is_safe_ident(legacy) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: "practice.toml".into(),
                        message: format!(
                            "invalid harnesses.{hname}.replaces_plugins entry {legacy:?}: expected safe identifier"
                        ),
                    });
                } else if hname == "agy" && legacy.eq_ignore_ascii_case(effective_plugin) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: "practice.toml".into(),
                        message: format!(
                            "harnesses.agy.replaces_plugins entry {legacy:?} conflicts with managed plugin_name {effective_plugin:?}"
                        ),
                    });
                }
            }
        }

        // Declared `[places.*]` and `[repos.*]` validation.
        for (pname, place) in &self.manifest.places {
            if !is_safe_ident(pname) {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!(
                        "invalid place name [places.{pname}]: expected safe identifier"
                    ),
                });
            }
            if place.repos.is_empty() {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: "practice.toml".into(),
                    message: format!("[places.{pname}] must list at least one repo"),
                });
            }
            for repo in &place.repos {
                if !is_safe_ident(repo) {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: "practice.toml".into(),
                        message: format!(
                            "[places.{pname}]: invalid repo name {repo:?}: expected safe identifier"
                        ),
                    });
                }
            }
        }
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
            for scope in &rule.scopes {
                if let Some(p) = scope.place_name()
                    && !self.manifest.places.contains_key(p)
                {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!(
                            "rule {:?} references unknown place {p:?} (declare [places.{p}] in practice.toml)",
                            rule.id
                        ),
                    });
                }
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
            let rule_is_repo_only = rule
                .scopes
                .iter()
                .all(|s| matches!(s, RuleScope::Repo(_) | RuleScope::Place(_)));
            for target in &rule.overrides {
                if target == &rule.id {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: rule.rel_path.clone(),
                        message: format!("rule {:?} cannot override itself", rule.id),
                    });
                } else if let Some(target_rule) = rules_by_id.get(target.as_str()) {
                    let target_is_global_or_host = target_rule
                        .scopes
                        .iter()
                        .any(|s| matches!(s, RuleScope::Global | RuleScope::Host(_)));
                    if rule_is_repo_only && target_is_global_or_host {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Warning,
                            path: rule.rel_path.clone(),
                            message: format!(
                                "repo/place rule {:?} declares overrides: [{target:?}], which cannot suppress global/host rule {target:?} in global harness files",
                                rule.id
                            ),
                        });
                    }
                } else {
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
            if policy.action != "deny" && policy.action != "ask" && policy.action != "warn" {
                issues.push(CheckIssue {
                    severity: IssueSeverity::Error,
                    path: self.manifest.defaults.hooks_policy.clone(),
                    message: format!(
                        "policy {name:?}: invalid action {:?} (expected \"deny\", \"ask\", or \"warn\")",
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
            for scope in &skill.scopes {
                if let Some(p) = scope.place_name()
                    && !self.manifest.places.contains_key(p)
                {
                    issues.push(CheckIssue {
                        severity: IssueSeverity::Error,
                        path: skill.rel_path.clone(),
                        message: format!(
                            "skill {:?} references unknown place {p:?} (declare [places.{p}] in practice.toml)",
                            skill.name
                        ),
                    });
                }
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

        // Always-on rendered byte budgets for global-only, each declared host,
        // and each declared (host, repo) combination (global + host + place + repo).
        let mut hosts = vec![String::new()];
        hosts.extend(self.declared_hosts());
        let repos = self.declared_repos();
        let max_bytes = self.manifest.budgets.max_always_on_bytes;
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
                for repo in &repos {
                    let fake_id = RepoIdentity {
                        repo_root: PathBuf::from(repo),
                        git_common_dir: None,
                        origin_slug: Some(repo.clone()),
                        canonical_name: repo.clone(),
                        candidates: vec![repo.clone()],
                    };
                    let overlay = crate::render::render_repo_overlay_for_identity(
                        self, host, harness, &fake_id, None,
                    );
                    if overlay.byte_len == 0 {
                        continue;
                    }
                    let total = rendered.byte_len + overlay.byte_len;
                    if total > max_bytes {
                        issues.push(CheckIssue {
                            severity: IssueSeverity::Error,
                            path: self.manifest.defaults.places_dir.clone(),
                            message: format!(
                                "rendered rules for {scope}+repo:{repo}/{harness} are {total} B ({} B base + {} B overlay), exceeding max_always_on_bytes ({max_bytes} B)",
                                rendered.byte_len, overlay.byte_len
                            ),
                        });
                    }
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
/// - `AGENTS.md` exceeding its byte cap (risk of silent truncation): the
///   repo's `[budgets.repo_agents_md]` entry when one matches it (by name,
///   worktree or `[repos.*].aliases`), else `max_repo_agents_md_bytes`,
/// - siloed `.agents/skills` vs `.claude/skills`.
///
/// An override that let a file over the default cap pass is reported in
/// [`RepoCheck::notes`], never as an issue.
pub fn check_repo(repo_dir: &Path, manifest: &PracticeManifest) -> RepoCheck {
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
        }
    }

    let mut agy_skills = skill_dir_names(&repo_dir.join(".agents/skills"));
    agy_skills.extend(skill_dir_names(
        &repo_dir
            .join(crate::materialize::AGY_REPO_PLUGIN_REL)
            .join("skills"),
    ));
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

    RepoCheck { issues, notes }
}

/// What [`check_repo`] found: issues, and notes on budget overrides it applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepoCheck {
    pub issues: Vec<CheckIssue>,
    pub notes: Vec<CheckNote>,
}

/// An informational line from [`check_repo`]: an override it applied. Kept out
/// of [`CheckIssue`] so [`IssueSeverity`] (also on the bus in `PracticeView`)
/// never gains a variant older peers can't read.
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

fn load_rules(root: &Path, rules_dir: &str, skip_readme: bool) -> Result<Vec<RuleDoc>> {
    let dir = root.join(rules_dir);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut paths: Vec<PathBuf> = fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.is_file()
                && p.extension().is_some_and(|e| e == "md")
                && !(skip_readme
                    && p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| n.eq_ignore_ascii_case("README.md")))
        })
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
        let default_scope = if skip_readme {
            RuleScope::Place(fname.trim_end_matches(".md").to_string())
        } else {
            RuleScope::Global
        };
        let scopes = parse_scopes(&parsed, default_scope)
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
/// `places/`, `skills/`, `roles/`, and `profiles/` for reverse coverage validation.
fn extract_index_store_paths(index: &str, defaults: &DefaultsConfig) -> BTreeSet<String> {
    let rules_pfx = format!("{}/", defaults.rules_dir);
    let places_pfx = format!("{}/", defaults.places_dir);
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
        let is_place = tok.starts_with(&places_pfx)
            && tok.ends_with(".md")
            && !tok.eq_ignore_ascii_case(&format!("{places_pfx}README.md"));
        let is_skill = tok.starts_with(&skills_pfx) && tok.ends_with("/SKILL.md");
        let is_role = tok.starts_with(&roles_pfx) && tok.ends_with(".md");
        let is_profile = tok.starts_with(&profiles_pfx) && tok.ends_with(".toml");
        if is_rule || is_place || is_skill || is_role || is_profile {
            out.insert(tok.to_string());
        }
    }
    out
}
