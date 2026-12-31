//! What a dream never reads: secret stores (keys, credentials, the bus's
//! identity) and raw session transcripts, which `agent logs` reads with
//! their secrets redacted. `agent dream read` refuses these, a confined agy
//! dream agent's hook denies them, and a Claude dream agent's launch rules
//! deny them (`deny_rules`). Redaction (scrub.rs) is by pattern, so a key
//! file in a form it doesn't know would pass: these are refused by where
//! they are and what they are called instead.

use std::path::Path;

/// Directories under the home directory that hold secrets, in their real
/// case (Claude's deny rules match it); refused() compares them without
/// case, since a Mac's disk ignores it.
pub const SECRET_DIRS: &[&str] = &[
    ".ssh",
    ".gnupg",
    ".aws",
    ".azure",
    ".kube",
    ".password-store",
    ".config/gh",
    ".config/gcloud",
    ".config/op",
    ".config/sops",
    ".config/rclone",
    ".config/Signal",
    ".config/BraveSoftware",
    ".config/vivaldi",
    ".config/google-chrome",
    ".config/chromium",
    ".mozilla",
    ".local/share/keyrings",
    ".var/app",
    "snap",
    "Library/Keychains",
    "Library/Application Support/Google/Chrome",
];

/// File names that hold credentials or keys, without case.
const SECRET_NAMES: &[&str] = &[
    ".netrc",
    ".git-credentials",
    ".credentials.json",
    "credentials",
    "credentials.json",
    "credentials.toml",
    "credentials.tfrc.json",
    ".pgpass",
    ".npmrc",
    ".pypirc",
    ".my.cnf",
    ".htpasswd",
    "id_rsa",
    "id_dsa",
    "id_ed25519",
    "id_ecdsa",
];

/// File name endings that are keys or key stores, without case.
const SECRET_ENDINGS: &[&str] = &[
    ".pem",
    ".key",
    ".p12",
    ".pfx",
    ".kdbx",
    ".keystore",
    ".jks",
    ".ppk",
    ".age",
];

/// The home directory: `$HOME`, else the platform's own idea of it.
pub fn home() -> String {
    match std::env::var("HOME") {
        Ok(h) if !h.is_empty() => h,
        #[allow(deprecated)]
        _ => std::env::home_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default(),
    }
}

/// Why a dream may not read path, or None: a secret store or key file, the
/// bus's keys and identity (any `.rmuxai/bus` directory), or a session
/// transcript. Checked on the path as given and where it leads (symlinks).
pub fn refused(path: &Path, home: &str) -> Option<&'static str> {
    let real = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    for p in [path, real.as_path()] {
        if let Some(why) = refused_by_name(p, home) {
            return Some(why);
        }
    }
    None
}

fn refused_by_name(p: &Path, home: &str) -> Option<&'static str> {
    let s = p.to_string_lossy().to_lowercase();
    let home = home.trim_end_matches('/').to_lowercase();
    if !home.is_empty() {
        let under = |dir: &str| {
            let d = format!("{home}/{}", dir.to_lowercase());
            s == d || s.starts_with(&format!("{d}/"))
        };
        if SECRET_DIRS.iter().any(|d| under(d)) {
            return Some("a secret store");
        }
    }
    if s.contains("/.rmuxai/bus/") || s.ends_with("/.rmuxai/bus") || s.contains("/.gomuxai/bus") {
        return Some("the bus's keys and identity");
    }
    let name = p
        .file_name()
        .map(|n| n.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    if SECRET_NAMES.contains(&name.as_str())
        || name == ".env"
        || name.starts_with(".env.")
        || SECRET_ENDINGS.iter().any(|x| name.ends_with(x))
        || (s.contains("/.docker/") && name == "config.json")
        || (s.contains("/sops/") && name == "keys.txt")
    {
        return Some("a credentials or key file");
    }
    if name.ends_with(".jsonl")
        && (s.contains("/.claude/projects/") || s.contains("/antigravity-cli/brain/"))
    {
        return Some("a session transcript (agent logs reads it, redacted)");
    }
    None
}

/// Claude Code deny rules for what a dream never reads with its Read tool:
/// the secret dirs under home, key files and `.env` anywhere, the bus's
/// directory, and the transcripts under Claude's projects dir (`agent logs`
/// reads those, redacted).
pub fn deny_rules(home: &str, claude_projects: &str) -> Vec<String> {
    let home = home.trim_end_matches('/');
    let mut out = Vec::new();
    if !home.is_empty() {
        for d in SECRET_DIRS {
            out.push(format!("Read(/{home}/{d}/**)"));
        }
    }
    // The same names and endings refused() checks, so the two can't drift.
    for name in SECRET_NAMES.iter().chain([".env"].iter()) {
        out.push(format!("Read(//**/{name})"));
    }
    out.push("Read(//**/.env.*)".to_string());
    for end in SECRET_ENDINGS {
        out.push(format!("Read(//**/*{end})"));
    }
    out.push("Read(//**/.rmuxai/bus/**)".to_string());
    out.push("Read(//**/.docker/config.json)".to_string());
    out.push("Read(//**/sops/**/keys.txt)".to_string());
    if !claude_projects.is_empty() {
        out.push(format!(
            "Read(/{}/**/*.jsonl)",
            claude_projects.trim_end_matches('/')
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_stores_and_transcripts_are_refused() {
        let home = "/home/user";
        for p in [
            "/home/user/.ssh/id_ed25519",
            "/home/user/.ssh",
            "/home/user/.SSH/config",
            "/home/user/.gnupg/pubring.kbx",
            "/home/user/.aws/credentials",
            "/home/user/.config/gh/hosts.yml",
            "/home/user/.config/sops/age/keys.txt",
            "/home/user/.config/rclone/rclone.conf",
            "/home/user/.config/Signal/config.json",
            "/home/user/.config/BraveSoftware/Brave-Browser/Default/Cookies",
            "/home/user/.var/app/org.mozilla.firefox/data",
            "/home/user/.git-credentials",
            "/home/user/.netrc",
            "/home/user/.my.cnf",
            "/home/user/.cargo/credentials.toml",
            "/home/user/.claude/.credentials.json",
            "/home/user/.local/bin/.rmuxai/bus/key.pem",
            "/srv/other-checkout/bin/.rmuxai/bus/identity.json",
            "/srv/app/.env",
            "/srv/app/.env.local",
            "/srv/app/certs/server.key",
            "/srv/app/tls.pem",
            "/srv/app/keystore.jks",
            "/srv/app/putty.ppk",
            "/srv/app/id_dsa",
            "/srv/www/.htpasswd",
            "/home/user/.docker/config.json",
            "/home/user/.claude/projects/-srv-app/3f3a9c.jsonl",
        ] {
            assert!(refused(Path::new(p), home).is_some(), "{p}: want refused");
        }
        for p in [
            "/var/tmp/rmuxai-wt-x",
            "/home/user/.config/systemd/user/rmuxai-bus.service",
            "/home/user/.claude/projects/-srv-app/memory/MEMORY.md",
            "/srv/app/docs/HANDOFF.md",
            "/srv/app/.envrc.example.md",
            "/home/user/.sshrc",
            "/srv/app/package.json",
            "/srv/app/src/keyboard.rs",
        ] {
            assert!(refused(Path::new(p), home).is_none(), "{p}: want read");
        }
        // No home: the dirs under it aren't known, the names still are.
        assert!(refused(Path::new("/srv/app/.env"), "").is_some());
    }

    #[test]
    fn deny_rules_cover_the_stores_and_the_transcripts() {
        let rules = deny_rules("/home/user", "/home/user/.claude/projects");
        assert!(
            rules.iter().any(|r| r == "Read(//home/user/.ssh/**)"),
            "{rules:?}"
        );
        assert!(rules.iter().any(|r| r == "Read(//**/.env)"), "{rules:?}");
        assert!(
            rules
                .iter()
                .any(|r| r == "Read(//home/user/.claude/projects/**/*.jsonl)"),
            "{rules:?}"
        );
    }
}
