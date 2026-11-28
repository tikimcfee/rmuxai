//! The light rail for a sleep dream (agent_dream::rail,
//! docs/DREAMING-SLEEP.md): a sleep dream's agent, and every helper it
//! spawned, runs without permission prompts, and its PreToolUse hook
//! refuses only the few things the rail names. Everything else is left to
//! it; the snapshot taken when the dream started is the undo.

use std::path::{Path, PathBuf};
use std::process::Command;

use agent_backend::{HookReport, Provider};
use agent_dream::rail::{self, Rail, Repos};
use agent_store::{DREAM_KIND_SLEEP, Dream};

use super::agent_service::AgentService;
use agent_base::gostd::filepath;

/// The file of push-scan patterns, in the agent data directory: one regular
/// expression per line, matched without case against the messages and
/// diffs of the commits a dream pushes; `#` starts a comment. Without it, a
/// dream's push is refused.
pub const PUSH_SCAN_FILE: &str = "push-scan.txt";

/// How far up the spawned_by chain a helper is traced to its dream.
const MAX_DEPTH: usize = 8;

/// The repositories as they are on disk.
pub struct DiskRepos {
    pub scan_file: PathBuf,
}

impl Repos for DiskRepos {
    fn current_branch(&self, dir: &Path) -> Option<String> {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["symbolic-ref", "--short", "-q", "HEAD"])
            .output()
            .ok()?;
        let b = String::from_utf8_lossy(&out.stdout).trim().to_string();
        (out.status.success() && !b.is_empty()).then_some(b)
    }

    fn push_refused(&self, dir: &Path, refs: &[String]) -> Option<String> {
        let Ok(text) = std::fs::read_to_string(&self.scan_file) else {
            return Some(format!(
                "there is no push scan here ({}), so a dream's branches stay local; the morning report lists them",
                self.scan_file.display()
            ));
        };
        let mut patterns = Vec::new();
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            match regex::RegexBuilder::new(line)
                .case_insensitive(true)
                .build()
            {
                Ok(re) => patterns.push(re),
                Err(_) => {
                    return Some(format!(
                        "the push scan ({}) has a pattern that doesn't parse, so nothing is pushed",
                        self.scan_file.display()
                    ));
                }
            }
        }
        // What leaves: each commit not on any remote yet, its message and
        // its diff (not its author line, which names whoever committed).
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["log", "-p", "--no-color", "--format=commit %h%n%B"])
            .args(refs)
            .args(["--not", "--remotes"])
            .output();
        let out = match out {
            Ok(o) if o.status.success() => o,
            _ => {
                return Some(format!(
                    "the push scan couldn't read what {} would push ({})",
                    dir.display(),
                    refs.join(", ")
                ));
            }
        };
        let text = String::from_utf8_lossy(&out.stdout);
        let mut commit = "";
        for line in text.lines() {
            if let Some(c) = line.strip_prefix("commit ") {
                commit = c;
                continue;
            }
            if let Some(re) = patterns.iter().find(|re| re.is_match(line)) {
                return Some(format!(
                    "the push scan matched /{}/ in commit {commit}: take it out (a host name, a personal path, an address or a secret) and push again",
                    re.as_str()
                ));
            }
        }
        None
    }
}

impl AgentService {
    /// The open sleep dream agent `name` works for: as the dream's own agent,
    /// or as a helper somewhere below it.
    pub(crate) fn sleep_dream_for(&self, name: &str) -> Option<Dream> {
        let mut n = name.to_string();
        for _ in 0..MAX_DEPTH {
            if let Ok(Some(d)) = self.storage.open_dream_of(&n) {
                return (d.kind == DREAM_KIND_SLEEP).then_some(d);
            }
            let a = self.storage.get_agent(&n).ok()??;
            if a.spawned_by.is_empty() || a.spawned_by.contains('@') {
                return None;
            }
            n = a.spawned_by;
        }
        None
    }

    /// The PreToolUse output that refuses a tool call of a sleep dream's
    /// agent or helper the rail names, or None (left to the CLI, which runs
    /// it without asking).
    pub(crate) fn sleep_rail(
        &self,
        name: &str,
        provider: &dyn Provider,
        hr: &HookReport,
    ) -> Option<Vec<u8>> {
        if hr.event != "PreToolUse" || (hr.command.is_empty() && hr.path.is_empty()) {
            return None;
        }
        let dream = self.sleep_dream_for(name)?;
        let home = std::env::var("HOME").unwrap_or_default();
        let data_dir = filepath::dir(&self.cfg.database_path);
        let (protected, writable) = protected_paths(&home, &self.cfg.agent_binary, &data_dir);
        let cwd = if hr.cwd.is_empty() {
            home.clone()
        } else {
            hr.cwd.clone()
        };
        let r = Rail {
            dream_id: dream.id,
            cwd: &cwd,
            home: &home,
            protected: &protected,
            writable: &writable,
        };
        let why = if !hr.command.is_empty() {
            let repos = DiskRepos {
                scan_file: Path::new(&data_dir).join(PUSH_SCAN_FILE),
            };
            rail::refused(&r, &repos, &hr.command)
        } else {
            rail::path_refused(&r, &hr.path)
        }?;
        let reason = format!("gomuxai, dream #{}'s light rail: {why}", dream.id);
        if let Some(out) = provider
            .as_hook_allower()
            .and_then(|ha| ha.deny_output(&reason))
        {
            return Some(out);
        }
        provider
            .as_confined_hook()
            .map(|ch| ch.confined_deny(&reason))
    }
}

/// Where a sleep dream doesn't write (the installed binaries' directory,
/// system directories, systemd units, Claude's settings), and what under
/// them it still may (the agent data directory).
pub(crate) fn protected_paths(
    home: &str,
    agent_binary: &str,
    data_dir: &str,
) -> (Vec<String>, Vec<String>) {
    let mut protected = vec![
        "/usr".to_string(),
        "/etc".to_string(),
        "/opt".to_string(),
        "/boot".to_string(),
        "/home/.dream-snapshots".to_string(),
    ];
    if !home.is_empty() {
        for p in [
            ".config/systemd",
            ".claude/settings.json",
            ".claude/settings.local.json",
            ".local/bin",
        ] {
            protected.push(format!("{home}/{p}"));
        }
    }
    if !agent_binary.is_empty() {
        protected.push(filepath::dir(agent_binary));
    }
    protected.sort();
    protected.dedup();
    let writable = if data_dir.is_empty() {
        Vec::new()
    } else {
        vec![data_dir.to_string()]
    };
    (protected, writable)
}
