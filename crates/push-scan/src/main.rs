//! CLI entry point for standalone zero-DB `push-scan`.

use std::path::PathBuf;
use std::process::ExitCode;

use push_scan::{ScanConfig, ScanMode, ScanOutcome, run_scan};

const USAGE: &str = "\
Usage:
  push-scan [--repo <dir>] [--base <ref>] [--head <ref>] [--patterns <file>]
            [--builtin-only] [--skip-if-no-patterns] [--redact]
  push-scan --tracked [--repo <dir>] [--patterns <file>] [--builtin-only]
            [--skip-if-no-patterns] [--redact] [--exclude <path-or-dir/>]...

Scans outgoing commits (<base>..<head>) or tracked working-tree files (--tracked)
for personal paths, email addresses, private keys, and private regex patterns.
Streams git output unbounded (no size cap).

Default <base>: current branch upstream (@{upstream}), else origin/main.
Default <head>: HEAD.
Private patterns: --patterns, else $PUSH_SCAN_PATTERNS, else ~/.config/push-scan/patterns.txt
(one regex per line, '#' comments; matched case-insensitively).
Allowlist: optional repo-root .push-scan-allow pins exact blob SHA-256 digests
for email-only false positives ('<64-hex-sha256> email <repo-relative-path>');
never suppresses home paths, private keys, or private patterns.
Exit 0 if clean (or skipped), 1 on any hit, 2 on usage/setup/git/regex/allowlist error.";

enum Parsed {
    Help,
    Run(ScanConfig),
}

fn parse_args<I, S>(args: I) -> Result<Parsed, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut it = args.into_iter().map(Into::into);
    let _prog = it.next();

    let mut repo: Option<PathBuf> = None;
    let mut base: Option<String> = None;
    let mut head = "HEAD".to_string();
    let mut tracked = false;
    let mut excludes: Vec<String> = Vec::new();
    let mut patterns_file: Option<PathBuf> = None;
    let mut builtin_only = false;
    let mut skip_if_no_patterns = false;
    let mut redact = false;

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--repo" => {
                let v = it.next().ok_or("--repo requires a directory")?;
                repo = Some(PathBuf::from(v));
            }
            s if s.starts_with("--repo=") => {
                repo = Some(PathBuf::from(&s["--repo=".len()..]));
            }
            "--base" => {
                let v = it.next().ok_or("--base requires a git ref")?;
                base = Some(v);
            }
            s if s.starts_with("--base=") => {
                base = Some(s["--base=".len()..].to_string());
            }
            "--head" => {
                let v = it.next().ok_or("--head requires a git ref")?;
                head = v;
            }
            s if s.starts_with("--head=") => {
                head = s["--head=".len()..].to_string();
            }
            "--patterns" => {
                let v = it.next().ok_or("--patterns requires a file path")?;
                patterns_file = Some(PathBuf::from(v));
            }
            s if s.starts_with("--patterns=") => {
                patterns_file = Some(PathBuf::from(&s["--patterns=".len()..]));
            }
            "--tracked" => tracked = true,
            "--exclude" => {
                let v = it.next().ok_or("--exclude requires a relative path")?;
                excludes.push(v);
            }
            s if s.starts_with("--exclude=") => {
                excludes.push(s["--exclude=".len()..].to_string());
            }
            "--builtin-only" => builtin_only = true,
            "--skip-if-no-patterns" => skip_if_no_patterns = true,
            "--redact" => redact = true,
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let repo = match repo {
        Some(r) => r,
        None => std::env::current_dir().map_err(|e| format!("cannot read cwd: {e}"))?,
    };
    let mode = if tracked {
        if base.is_some() || head != "HEAD" {
            return Err("--tracked cannot be combined with --base or --head".to_string());
        }
        ScanMode::Tracked { excludes }
    } else {
        if !excludes.is_empty() {
            return Err("--exclude is only supported with --tracked".to_string());
        }
        ScanMode::Range { base, head }
    };

    Ok(Parsed::Run(ScanConfig {
        repo,
        mode,
        patterns_file,
        builtin_only,
        skip_if_no_patterns,
        redact,
    }))
}

fn main() -> ExitCode {
    let cfg = match parse_args(std::env::args()) {
        Ok(Parsed::Help) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Ok(Parsed::Run(cfg)) => cfg,
        Err(msg) => {
            eprintln!("push-scan: error: {msg}");
            return ExitCode::from(2);
        }
    };

    match run_scan(&cfg) {
        Ok(ScanOutcome::Clean(msg)) | Ok(ScanOutcome::Skipped(msg)) => {
            println!("{msg}");
            ExitCode::SUCCESS
        }
        Ok(ScanOutcome::Hits(hits)) => {
            for h in hits {
                println!("{h}");
            }
            ExitCode::from(1)
        }
        Err(err) => {
            eprintln!("push-scan: error: {err}");
            ExitCode::from(2)
        }
    }
}
