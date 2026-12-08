//! Unified `PreToolUse` shell guardrail evaluator for every hook-capable
//! harness (`claude` and `agy`).
//!
//! Enforces declarative policies from `hooks/policies.toml`:
//! - `stop-by-pid`: blocks `pkill`, `killall`, `pgrep|kill` pipelines (including
//!   `while read` / `for` loops, `xargs`, and `pids=$(pgrep ...); kill $pids`),
//!   and `kill $(pgrep/pidof ...)` command substitutions in shell command
//!   positions (including wrappers like `sudo`/`doas`/`env`/`xargs`/`eval` and
//!   recursive `sh|bash|zsh|dash -c` / `-lc` / heredoc / here-string scripts),
//!   while allowing explicit `kill <pid>`, `kill -0`, `command -v`, `sudo -l`,
//!   and mentions in strings, comments, or non-shell heredoc bodies.
//!   Note: this is an engineering discipline guardrail, not an adversarial
//!   sandbox against deliberate obfuscation (e.g. base64-decoded eval).
//! - `no-bare-pip-venv` (opt-in): flags `python -m venv`, `virtualenv`, and
//!   bare `pip install` (allowing `uv pip install`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::{Value, json};

use crate::snapshot::load_active_hooks;
use crate::store::{HookPoliciesFile, HookPolicy};

/// Known built-in guardrail policy identifiers recognized in `hooks/policies.toml`.
pub const KNOWN_POLICY_IDS: &[&str] = &["stop-by-pid", "no-bare-pip-venv"];

/// Outcome of evaluating a shell command against enabled hook policies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardHit {
    pub policy_id: String,
    /// `"deny"`, `"ask"`, or `"warn"`.
    pub action: String,
    pub matched: String,
    pub reason: String,
}

/// Action severity produced by [`evaluate_pre_tool_use_decision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardAction {
    Deny,
    Ask,
    Warn,
}

/// Structured PreToolUse guardrail decision.
///
/// Only `GuardAction::Deny` may preempt downstream confinement checks; `Warn`
/// never emits an explicit allow permission decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardDecision {
    pub action: GuardAction,
    pub output: Option<Vec<u8>>,
    pub reason: String,
}

/// Evaluates a raw `PreToolUse` stdin payload for `harness` (`"claude"` or
/// `"agy"`) against the active practice snapshot's `hooks/policies.toml` in
/// `data_dir`, returning the full [`GuardDecision`] so callers can enforce
/// confinement before any `ask`/`warn` output.
pub fn evaluate_pre_tool_use_decision(
    data_dir: impl AsRef<Path>,
    harness: &str,
    payload: &[u8],
) -> Option<GuardDecision> {
    let cmd = extract_shell_command(harness, payload)?;
    let policies = match load_active_hooks(data_dir) {
        Ok(Some(p)) => p,
        Ok(None) => return None,
        Err(e) => {
            eprintln!("rmuxai-practice: failed to load active hook policies: {e:#}");
            return None;
        }
    };
    evaluate_shell_command_decision(&policies, harness, &cmd)
}

/// Evaluates a raw `PreToolUse` stdin payload against an explicit [`HookPoliciesFile`].
pub fn evaluate_pre_tool_use_decision_with_policies(
    policies: &HookPoliciesFile,
    harness: &str,
    payload: &[u8],
) -> Option<GuardDecision> {
    let cmd = extract_shell_command(harness, payload)?;
    evaluate_shell_command_decision(policies, harness, &cmd)
}

/// Evaluates a raw `PreToolUse` stdin payload for `harness` (`"claude"` or
/// `"agy"`) against the active practice snapshot's `hooks/policies.toml` in
/// `data_dir`.
///
/// Fast-paths non-shell tools BEFORE touching disk. Returns `Some(json_bytes)`
/// when an enabled policy emits structured stdout JSON (`deny`, `ask`, or
/// Claude `warn`), or `None` when allowed (or when no practice snapshot is
/// active).
pub fn evaluate_pre_tool_use_payload(
    data_dir: impl AsRef<Path>,
    harness: &str,
    payload: &[u8],
) -> Option<Vec<u8>> {
    evaluate_pre_tool_use_decision(data_dir, harness, payload).and_then(|d| d.output)
}

/// Evaluates a raw `PreToolUse` stdin payload against an explicit [`HookPoliciesFile`].
pub fn evaluate_pre_tool_use_with_policies(
    policies: &HookPoliciesFile,
    harness: &str,
    payload: &[u8],
) -> Option<Vec<u8>> {
    evaluate_pre_tool_use_decision_with_policies(policies, harness, payload).and_then(|d| d.output)
}

fn evaluate_shell_command_decision(
    policies: &HookPoliciesFile,
    harness: &str,
    cmd: &str,
) -> Option<GuardDecision> {
    let hit = evaluate_command(policies, harness, cmd)?;
    let full_reason = format!("{} (matched: {})", hit.reason.trim(), hit.matched);
    match hit.action.as_str() {
        "deny" => Some(GuardDecision {
            action: GuardAction::Deny,
            output: Some(match harness {
                "agy" => agy_deny_output(&full_reason),
                _ => claude_deny_output(&full_reason),
            }),
            reason: full_reason,
        }),
        "ask" => Some(GuardDecision {
            action: GuardAction::Ask,
            output: Some(match harness {
                "agy" => agy_ask_output(&full_reason),
                _ => claude_ask_output(&full_reason),
            }),
            reason: full_reason,
        }),
        "warn" => {
            let output = match harness {
                // `agy` has no non-approving PreToolUse warn JSON (every valid
                // decision is allow/deny/ask/force_ask). Never auto-approve:
                // emit a stderr warning and leave the tool decision untouched.
                "agy" => {
                    eprintln!("rmuxai-practice warning: {full_reason}");
                    None
                }
                _ => Some(claude_warn_output(&full_reason)),
            };
            Some(GuardDecision {
                action: GuardAction::Warn,
                output,
                reason: full_reason,
            })
        }
        _ => None,
    }
}

/// Evaluates a shell command string directly against `policies` for `harness`.
///
/// Always evaluates `"deny"` before `"ask"` before `"warn"` so an enabled
/// warning or ask can never mask a deny.
pub fn evaluate_command(
    policies: &HookPoliciesFile,
    harness: &str,
    command: &str,
) -> Option<GuardHit> {
    if command.trim().is_empty() {
        return None;
    }
    let mut first_ask: Option<GuardHit> = None;
    let mut first_warn: Option<GuardHit> = None;
    for (id, policy) in &policies.policies {
        if !policy.enabled || !policy_applies_to_harness(policy, harness) {
            continue;
        }
        let matched = match id.as_str() {
            "stop-by-pid" => check_stop_by_pid(command),
            "no-bare-pip-venv" => check_no_bare_pip_venv(command),
            _ => None,
        };
        if let Some(matched) = matched {
            let reason = if policy.reason.is_empty() {
                format!("blocked by practice policy {id:?}")
            } else {
                policy.reason.clone()
            };
            let hit = GuardHit {
                policy_id: id.clone(),
                action: policy.action.clone(),
                matched,
                reason,
            };
            match hit.action.as_str() {
                "deny" => return Some(hit),
                "ask" if first_ask.is_none() => first_ask = Some(hit),
                "warn" if first_warn.is_none() => first_warn = Some(hit),
                _ => {}
            }
        }
    }
    first_ask.or(first_warn)
}

fn policy_applies_to_harness(policy: &HookPolicy, harness: &str) -> bool {
    if policy.harnesses.is_empty() {
        return true;
    }
    policy
        .harnesses
        .iter()
        .any(|h| h == "all" || h.eq_ignore_ascii_case(harness))
}

/// Extracts the shell command string from a Claude Code (`Bash`) or `agy`
/// (`run_command`) `PreToolUse` JSON payload, returning `None` for other tools
/// or malformed payloads (fail-open).
///
/// For `agy`, decodes double-encoded JSON arg strings (`{"CommandLine": "\"git log\""}`)
/// the same way `agent-backend`'s `agy_arg` does, falling back to the plain string.
pub fn extract_shell_command(harness: &str, payload: &[u8]) -> Option<String> {
    let v: Value = serde_json::from_slice(payload).ok()?;
    if harness == "agy" {
        let tc = v.get("tool_call").or_else(|| v.get("toolCall"))?;
        let name = tc.get("name")?.as_str()?;
        if name != "run_command" {
            return None;
        }
        let args = tc.get("args")?;
        let raw = args
            .get("CommandLine")
            .or_else(|| args.get("command_line"))
            .or_else(|| args.get("command"))?
            .as_str()?;
        let decoded = serde_json::from_str::<String>(raw).unwrap_or_else(|_| raw.to_string());
        return Some(decoded);
    }
    if let Some(ev) = v.get("hook_event_name").and_then(Value::as_str)
        && !ev.is_empty()
        && ev != "PreToolUse"
    {
        return None;
    }
    let tool = v.get("tool_name")?.as_str()?;
    if tool != "Bash" {
        return None;
    }
    let cmd = v.get("tool_input")?.get("command")?.as_str()?;
    Some(cmd.to_string())
}

/// Claude Code `PreToolUse` deny JSON (blocks the tool call and returns the
/// reason to the model without aborting the session).
pub fn claude_deny_output(reason: &str) -> Vec<u8> {
    let mut inner = BTreeMap::new();
    inner.insert("hookEventName", "PreToolUse");
    inner.insert("permissionDecision", "deny");
    inner.insert("permissionDecisionReason", reason);
    let out = json!({ "hookSpecificOutput": inner });
    serde_json::to_vec(&out).unwrap_or_default()
}

/// `agy` `PreToolUse` deny JSON (strict two-field protojson contract; blocks
/// even under `always-proceed` and tells the model why).
pub fn agy_deny_output(reason: &str) -> Vec<u8> {
    let out = json!({
        "decision": "deny",
        "reason": reason,
    });
    serde_json::to_vec(&out).unwrap_or_default()
}

/// Claude Code `PreToolUse` ask JSON (prompts the user for approval).
pub fn claude_ask_output(reason: &str) -> Vec<u8> {
    let mut inner = BTreeMap::new();
    inner.insert("hookEventName", "PreToolUse");
    inner.insert("permissionDecision", "ask");
    inner.insert("permissionDecisionReason", reason);
    let out = json!({ "hookSpecificOutput": inner });
    serde_json::to_vec(&out).unwrap_or_default()
}

/// `agy` `PreToolUse` ask JSON (prompts the user for approval).
pub fn agy_ask_output(reason: &str) -> Vec<u8> {
    let out = json!({
        "decision": "ask",
        "reason": reason,
    });
    serde_json::to_vec(&out).unwrap_or_default()
}

/// Claude Code `PreToolUse` warn JSON: surfaces the warning to user and model
/// without setting `permissionDecision`, so it never auto-approves the command
/// or bypasses Claude's own permission prompt.
pub fn claude_warn_output(reason: &str) -> Vec<u8> {
    let warning = format!("warning: {reason}");
    let mut inner = BTreeMap::new();
    inner.insert("hookEventName", "PreToolUse");
    inner.insert("additionalContext", warning.as_str());
    let out = json!({
        "systemMessage": warning,
        "hookSpecificOutput": inner,
    });
    serde_json::to_vec(&out).unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Shell command-position analyzer (`stop-by-pid` and `no-bare-pip-venv`)
// ---------------------------------------------------------------------------

const WRAPPERS: &[&str] = &[
    "sudo",
    "doas",
    "exec",
    "nohup",
    "time",
    "command",
    "builtin",
    "nice",
    "env",
    "xargs",
    "timeout",
    "stdbuf",
    "caffeinate",
    "ionice",
    "setsid",
    "busybox",
    "watch",
];

const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh", "ash"];

const MAX_RECURSION: usize = 6;

/// Checks `command` for `stop-by-pid` violations, returning a short description
/// of what matched if blocked.
pub fn check_stop_by_pid(command: &str) -> Option<String> {
    check_stop_by_pid_depth(command, 0)
}

fn check_stop_by_pid_depth(command: &str, depth: usize) -> Option<String> {
    if depth > MAX_RECURSION {
        return None;
    }
    let (cleaned, heredocs) = extract_heredocs(command);
    let tokens = tokenize(&cleaned);

    // Split token stream into `;`/`&&`/`||`/`&`/`\n` statements, and each
    // statement into `|`/`|&` pipeline stages. Keep track of compound-loop
    // pgrep taint (`for p in $(pgrep ...); do kill $p; done` and
    // `pgrep ... | while read p; do kill $p; done`) and variable taint
    // (`pids=$(pgrep ...); kill $pids`).
    let mut statements: Vec<Vec<Vec<Word>>> = Vec::new();
    let mut cur_pipe: Vec<Vec<Word>> = Vec::new();
    let mut cur_stage: Vec<Word> = Vec::new();

    for tok in tokens {
        match tok {
            Token::StmtSep => {
                if !cur_stage.is_empty() {
                    cur_pipe.push(std::mem::take(&mut cur_stage));
                }
                if !cur_pipe.is_empty() {
                    statements.push(std::mem::take(&mut cur_pipe));
                }
            }
            Token::Pipe => {
                if !cur_stage.is_empty() {
                    cur_pipe.push(std::mem::take(&mut cur_stage));
                }
            }
            Token::Word(w) => cur_stage.push(w),
        }
    }
    if !cur_stage.is_empty() {
        cur_pipe.push(cur_stage);
    }
    if !cur_pipe.is_empty() {
        statements.push(cur_pipe);
    }

    let mut tainted_vars: BTreeSet<String> = BTreeSet::new();
    let mut heredoc_cursor = 0usize;

    for pipeline in statements {
        let mut saw_pgrep_in_pipe = false;
        let mut piped_literal_script: Option<String> = None;

        for stage in pipeline {
            let words: Vec<&Word> = stage.iter().collect();

            // Scan command substitutions inside every word first.
            for w in &words {
                for sub in &w.substitutions {
                    if let Some(hit) = check_stop_by_pid_depth(sub, depth + 1) {
                        return Some(hit);
                    }
                }
                // Record variable assignments fed by pgrep/pidof (`pids=$(pgrep ...)`).
                if let Some((var, _rhs)) = split_env_assignment(&w.text)
                    && w.substitutions
                        .iter()
                        .any(|s| substitution_invokes_pgrep(s, depth + 1))
                {
                    tainted_vars.insert(var.to_string());
                }
            }

            // Handle `for <var> in $(pgrep ...)` loop header.
            if words.len() >= 4
                && words[0].text == "for"
                && words[2].text == "in"
                && words[3..].iter().any(|w| {
                    w.substitutions
                        .iter()
                        .any(|s| substitution_invokes_pgrep(s, depth + 1))
                })
            {
                tainted_vars.insert(words[1].text.clone());
                continue;
            }

            // Count heredoc placeholders referenced on this stage so we can match
            // `bash <<EOF ... EOF` with its exact body.
            let stage_heredoc_count = words.iter().filter(|w| w.is_heredoc_op).count();
            let stage_heredocs: Vec<&str> = (0..stage_heredoc_count)
                .filter_map(|_| {
                    let body = heredocs.get(heredoc_cursor).map(String::as_str);
                    heredoc_cursor += 1;
                    body
                })
                .collect();

            let Some((prog, prog_idx)) = effective_command(&words) else {
                continue;
            };
            let base = basename(prog);
            let args = &words[prog_idx + 1..];

            // Safe introspection commands (`command -v pkill`, `sudo -l ...`).
            if is_safe_introspection(&words[..=prog_idx], base, args) {
                continue;
            }

            if base == "pkill" || base == "killall" {
                return Some(base.to_string());
            }
            if base == "pgrep" || base == "pidof" {
                saw_pgrep_in_pipe = true;
            }

            // `pgrep ... | while read [flags] p` taints `p`.
            if saw_pgrep_in_pipe && base == "read" {
                for a in args {
                    if !a.text.starts_with('-') && is_ident(&a.text) {
                        tainted_vars.insert(a.text.clone());
                    }
                }
            }

            // `echo 'pkill foo' | sh` or `cat <<EOF | bash` captures literal script for a downstream shell stage.
            if (base == "echo" || base == "printf") && args.len() == 1 {
                piped_literal_script = Some(args[0].text.clone());
            } else if base == "cat" && !stage_heredocs.is_empty() {
                piped_literal_script = Some(stage_heredocs.join("\n"));
            } else if base != "tee" {
                // Keep piped_literal_script only for the immediately following shell stage.
                if !SHELLS.contains(&base) {
                    piped_literal_script = None;
                }
            }

            if base == "kill" {
                // `kill -0 <pid>` is a harmless existence check, not a signal kill.
                if is_kill_signal_zero(args) {
                    continue;
                }
                if saw_pgrep_in_pipe {
                    return Some("pgrep/pidof piped to kill".into());
                }
                for arg in args {
                    if arg.is_redir {
                        continue;
                    }
                    for sub in &arg.substitutions {
                        if substitution_invokes_pgrep(sub, depth + 1) {
                            return Some("kill with $(pgrep/pidof ...)".into());
                        }
                    }
                    if references_any_var(&arg.text, &tainted_vars) {
                        return Some("kill using PIDs from pgrep/pidof".into());
                    }
                }
            }

            // `eval '<script>'`
            if base == "eval" {
                let joined: String = args
                    .iter()
                    .filter(|w| !w.is_redir)
                    .map(|w| w.text.as_str())
                    .collect::<Vec<_>>()
                    .join(" ");
                if !joined.is_empty()
                    && let Some(hit) = check_stop_by_pid_depth(&joined, depth + 1)
                {
                    return Some(format!("eval ({hit})"));
                }
            }

            // `find ... -exec pkill ... \;`
            if base == "find"
                && let Some(hit) = check_find_exec(args, depth + 1)
            {
                return Some(hit);
            }

            // `ssh [flags] <dest> <remote command...>` — allow read-only remote
            // `pgrep` or explicit `kill <pid>`, block remote `pkill`/`killall`.
            if base == "ssh"
                && let Some(remote_cmd) = ssh_remote_command(args)
                && let Some(hit) = check_stop_by_pid_depth(&remote_cmd, depth + 1)
            {
                return Some(format!("ssh ({hit})"));
            }

            // Recursive shell invocations:
            // - `sh|bash|zsh|dash [-flags] -c '<script>'`
            // - `pgrep ... | xargs -I{} sh -c 'kill {}'`
            // - `bash <<EOF ... EOF`
            // - `bash <<< 'pkill ...'`
            // - `echo 'pkill ...' | sh`
            if SHELLS.contains(&base) {
                if let Some(script) = shell_dash_c_script(args) {
                    if saw_pgrep_in_pipe && script_invokes_kill(script, depth + 1) {
                        return Some(format!("pgrep/pidof piped to {base} -c kill"));
                    }
                    if let Some(hit) = check_stop_by_pid_depth(script, depth + 1) {
                        return Some(format!("{base} -c ({hit})"));
                    }
                }
                for body in &stage_heredocs {
                    if let Some(hit) = check_stop_by_pid_depth(body, depth + 1) {
                        return Some(format!("{base} heredoc ({hit})"));
                    }
                }
                for a in args {
                    if a.is_herestring
                        && let Some(hit) = check_stop_by_pid_depth(&a.text, depth + 1)
                    {
                        return Some(format!("{base} <<< ({hit})"));
                    }
                }
                if let Some(ref script) = piped_literal_script
                    && let Some(hit) = check_stop_by_pid_depth(script, depth + 1)
                {
                    return Some(format!("piped to {base} ({hit})"));
                }
            }
        }
    }
    None
}

fn check_find_exec(args: &[&Word], depth: usize) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if matches!(
            args[i].text.as_str(),
            "-exec" | "-execdir" | "-ok" | "-okdir"
        ) {
            let mut cmd_words = Vec::new();
            i += 1;
            while i < args.len() && !matches!(args[i].text.as_str(), ";" | "+") {
                cmd_words.push(args[i]);
                i += 1;
            }
            if let Some((prog, _)) = effective_command(&cmd_words) {
                let b = basename(prog);
                if b == "pkill" || b == "killall" {
                    return Some(format!("find -exec {b}"));
                }
                if SHELLS.contains(&b)
                    && let Some(script) = shell_dash_c_script(&cmd_words[1..])
                    && let Some(hit) = check_stop_by_pid_depth(script, depth)
                {
                    return Some(format!("find -exec {b} ({hit})"));
                }
            }
        }
        i += 1;
    }
    None
}

fn script_invokes_kill(script: &str, depth: usize) -> bool {
    if depth > MAX_RECURSION {
        return false;
    }
    let (cleaned, _) = extract_heredocs(script);
    let tokens = tokenize(&cleaned);
    let mut cur: Vec<Word> = Vec::new();
    let mut stages: Vec<Vec<Word>> = Vec::new();
    for tok in tokens {
        match tok {
            Token::StmtSep | Token::Pipe => {
                if !cur.is_empty() {
                    stages.push(std::mem::take(&mut cur));
                }
            }
            Token::Word(w) => cur.push(w),
        }
    }
    if !cur.is_empty() {
        stages.push(cur);
    }
    for stage in stages {
        let refs: Vec<&Word> = stage.iter().collect();
        if let Some((prog, idx)) = effective_command(&refs) {
            let b = basename(prog);
            if b == "kill" && !is_kill_signal_zero(&refs[idx + 1..]) {
                return true;
            }
        }
    }
    false
}

fn substitution_invokes_pgrep(sub: &str, depth: usize) -> bool {
    if depth > MAX_RECURSION {
        return false;
    }
    let (cleaned, _) = extract_heredocs(sub);
    let tokens = tokenize(&cleaned);
    let mut cur_stage: Vec<Word> = Vec::new();
    let mut stages: Vec<Vec<Word>> = Vec::new();
    for tok in tokens {
        match tok {
            Token::StmtSep | Token::Pipe => {
                if !cur_stage.is_empty() {
                    stages.push(std::mem::take(&mut cur_stage));
                }
            }
            Token::Word(w) => cur_stage.push(w),
        }
    }
    if !cur_stage.is_empty() {
        stages.push(cur_stage);
    }
    let mut saw_ps = false;
    let mut saw_filter = false;
    for stage in stages {
        let refs: Vec<&Word> = stage.iter().collect();
        if let Some((prog, idx)) = effective_command(&refs) {
            let base = basename(prog);
            if base == "pgrep" || base == "pidof" {
                return true;
            }
            if base == "ps" {
                saw_ps = true;
            }
            if matches!(
                base,
                "grep" | "egrep" | "fgrep" | "rg" | "awk" | "gawk" | "mawk" | "sed"
            ) {
                saw_filter = true;
            }
            if SHELLS.contains(&base)
                && let Some(script) = shell_dash_c_script(&refs[idx + 1..])
                && substitution_invokes_pgrep(script, depth + 1)
            {
                return true;
            }
        }
        for w in &stage {
            if w.substitutions
                .iter()
                .any(|s| substitution_invokes_pgrep(s, depth + 1))
            {
                return true;
            }
        }
    }
    saw_ps && saw_filter
}

/// Extracts the remote command string passed to `ssh [options] <destination> <cmd...>`.
fn ssh_remote_command(args: &[&Word]) -> Option<String> {
    let mut i = 0usize;
    while i < args.len() {
        let a = args[i];
        if a.is_redir {
            i += 1;
            continue;
        }
        let t = a.text.as_str();
        if t == "--" {
            i += 1;
            break;
        }
        if t.starts_with('-') && t.len() >= 2 {
            // Options that consume a separate argument in OpenSSH.
            if matches!(
                t,
                "-B" | "-b"
                    | "-c"
                    | "-D"
                    | "-E"
                    | "-e"
                    | "-F"
                    | "-I"
                    | "-i"
                    | "-J"
                    | "-L"
                    | "-l"
                    | "-m"
                    | "-O"
                    | "-o"
                    | "-p"
                    | "-Q"
                    | "-R"
                    | "-S"
                    | "-W"
                    | "-w"
            ) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        // `args[i]` is the destination host; everything after it is the remote command.
        i += 1;
        break;
    }
    let remote: Vec<&str> = args[i..]
        .iter()
        .filter(|w| !w.is_redir)
        .map(|w| w.text.as_str())
        .collect();
    if remote.is_empty() {
        None
    } else {
        Some(remote.join(" "))
    }
}

/// Checks `command` for `python -m venv`, `virtualenv`, or bare `pip install`.
pub fn check_no_bare_pip_venv(command: &str) -> Option<String> {
    check_no_bare_pip_venv_depth(command, 0)
}

fn check_no_bare_pip_venv_depth(command: &str, depth: usize) -> Option<String> {
    if depth > MAX_RECURSION {
        return None;
    }
    let (cleaned, _) = extract_heredocs(command);
    let tokens = tokenize(&cleaned);
    let mut cur: Vec<Word> = Vec::new();
    let mut stages: Vec<Vec<Word>> = Vec::new();
    for tok in tokens {
        match tok {
            Token::StmtSep | Token::Pipe => {
                if !cur.is_empty() {
                    stages.push(std::mem::take(&mut cur));
                }
            }
            Token::Word(w) => cur.push(w),
        }
    }
    if !cur.is_empty() {
        stages.push(cur);
    }
    for stage in stages {
        for w in &stage {
            for sub in &w.substitutions {
                if let Some(hit) = check_no_bare_pip_venv_depth(sub, depth + 1) {
                    return Some(hit);
                }
            }
        }
        let refs: Vec<&Word> = stage.iter().collect();
        let Some((prog, idx)) = effective_command(&refs) else {
            continue;
        };
        let base = basename(prog);
        let args = &refs[idx + 1..];
        if base == "virtualenv" {
            return Some("virtualenv".into());
        }
        if (base == "pip" || base == "pip3") && args.iter().any(|w| w.text == "install") {
            return Some(format!("{base} install"));
        }
        if base.starts_with("python") {
            let mut i = 0;
            while i + 1 < args.len() {
                if args[i].text == "-m" && (args[i + 1].text == "venv" || args[i + 1].text == "pip")
                {
                    if args[i + 1].text == "venv" {
                        return Some(format!("{base} -m venv"));
                    }
                    if args[i + 2..].iter().any(|w| w.text == "install") {
                        return Some(format!("{base} -m pip install"));
                    }
                }
                i += 1;
            }
        }
        if SHELLS.contains(&base)
            && let Some(script) = shell_dash_c_script(args)
            && let Some(hit) = check_no_bare_pip_venv_depth(script, depth + 1)
        {
            return Some(format!("{base} -c ({hit})"));
        }
    }
    None
}

/// Returns true for harmless command-existence / privilege-listing prefixes
/// (`command -v pkill`, `command -V pkill`, `sudo -l pkill`).
fn is_safe_introspection(prefix_words: &[&Word], _base: &str, _args: &[&Word]) -> bool {
    for (i, w) in prefix_words.iter().enumerate() {
        let b = basename(&w.text);
        if b == "command"
            && let Some(next) = prefix_words.get(i + 1)
            && matches!(next.text.as_str(), "-v" | "-V")
        {
            return true;
        }
        if b == "sudo"
            && prefix_words[i + 1..]
                .iter()
                .any(|f| matches!(f.text.as_str(), "-l" | "--list"))
        {
            return true;
        }
    }
    false
}

/// Returns true when `kill` is called strictly with signal 0 (`kill -0 ...` or
/// `kill -s 0 ...`), which only probes PID existence.
fn is_kill_signal_zero(args: &[&Word]) -> bool {
    let mut i = 0;
    while i < args.len() {
        let a = args[i].text.as_str();
        if a == "-0" || a == "--signal=0" {
            return true;
        }
        if matches!(a, "-s" | "--signal") && args.get(i + 1).is_some_and(|w| w.text == "0") {
            return true;
        }
        if !a.starts_with('-') {
            break;
        }
        i += 1;
    }
    false
}

/// Finds the effective command word and index after skipping redirections
/// (`>/dev/null`), env assignments (`FOO=bar`), shell keywords (`if`, `while`,
/// `until`, `then`, `do`, `else`, `elif`, `!`, `{`), and wrapper programs
/// (`sudo`, `doas`, `env`, `xargs`, `timeout`, `nice`, `exec`, `busybox`,
/// `watch`, etc.) with their flags.
fn effective_command<'a>(words: &'a [&'a Word]) -> Option<(&'a str, usize)> {
    let mut i = 0;
    while i < words.len() {
        if words[i].is_redir || words[i].is_heredoc_op || words[i].is_herestring {
            i += 1;
            continue;
        }
        let w = words[i].text.as_str();
        if w.is_empty() {
            i += 1;
            continue;
        }
        if matches!(
            w,
            "!" | "if" | "while" | "until" | "then" | "do" | "else" | "elif" | "{"
        ) {
            i += 1;
            continue;
        }
        if is_env_assignment(w) {
            i += 1;
            continue;
        }
        let base = basename(w);
        if WRAPPERS.contains(&base) {
            // `command -v`/`-V` and `sudo -l` are introspection, not execution;
            // still advance so `is_safe_introspection` sees them, or bail early.
            i += 1;
            while i < words.len() {
                if words[i].is_redir || words[i].is_heredoc_op || words[i].is_herestring {
                    i += 1;
                    continue;
                }
                let flag = words[i].text.as_str();
                if flag == "--" {
                    i += 1;
                    break;
                }
                if base == "env" && is_env_assignment(flag) {
                    i += 1;
                    continue;
                }
                if flag.starts_with('-') && flag.len() > 1 {
                    let takes_arg = !flag.contains('=') && wrapper_flag_takes_arg(base, flag);
                    i += 1;
                    if takes_arg && i < words.len() {
                        i += 1;
                    }
                    continue;
                }
                if base == "timeout" && is_duration_token(flag) {
                    i += 1;
                    continue;
                }
                break;
            }
            continue;
        }
        return Some((w, i));
    }
    None
}

fn wrapper_flag_takes_arg(wrapper: &str, flag: &str) -> bool {
    match wrapper {
        "sudo" => matches!(
            flag,
            "-u" | "--user"
                | "-g"
                | "--group"
                | "-C"
                | "--close-from"
                | "-h"
                | "--host"
                | "-p"
                | "--prompt"
                | "-r"
                | "--role"
                | "-t"
                | "--type"
                | "-T"
                | "--command-timeout"
                | "-D"
                | "--chdir"
        ),
        "doas" => matches!(flag, "-u" | "-C"),
        "exec" => matches!(flag, "-a"),
        "env" => matches!(flag, "-u" | "-C" | "-S" | "--unset" | "--chdir"),
        "nice" => matches!(flag, "-n" | "--adjustment"),
        "timeout" => matches!(flag, "-k" | "-s" | "--kill-after" | "--signal"),
        "watch" => matches!(flag, "-n" | "--interval"),
        "xargs" => matches!(
            flag,
            "-n" | "-P" | "-I" | "-L" | "-d" | "-E" | "-s" | "-a" | "--max-args" | "--max-procs"
        ),
        "stdbuf" => matches!(flag, "-i" | "-o" | "-e"),
        "ionice" => matches!(flag, "-c" | "-n" | "-p"),
        _ => false,
    }
}

fn is_duration_token(s: &str) -> bool {
    let trimmed = s.trim_end_matches(['s', 'm', 'h', 'd']);
    !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit() || b == b'.')
}

/// Extracts the script argument from `sh|bash|zsh|dash [-flags...] -c <script>`,
/// supporting combined short flags like `-lc`, `-ec`, `-xc`, as well as
/// separate preceding flags like `bash -e -c '...'`.
fn shell_dash_c_script<'a>(args: &'a [&'a Word]) -> Option<&'a str> {
    let mut i = 0;
    while i < args.len() {
        if args[i].is_redir || args[i].is_heredoc_op || args[i].is_herestring {
            i += 1;
            continue;
        }
        let a = args[i].text.as_str();
        if a == "--" {
            return None;
        }
        if !a.starts_with('-') || a.len() == 1 {
            return None;
        }
        if a == "-o" || a == "+o" {
            i += 2;
            continue;
        }
        if a == "-c" {
            return args.get(i + 1).map(|w| w.text.as_str());
        }
        if !a.starts_with("--") && a[1..].contains('c') {
            return args.get(i + 1).map(|w| w.text.as_str());
        }
        i += 1;
    }
    None
}

fn split_env_assignment(word: &str) -> Option<(&str, &str)> {
    let (name, val) = word.split_once('=')?;
    is_ident(name).then_some((name, val))
}

fn is_env_assignment(word: &str) -> bool {
    split_env_assignment(word).is_some()
}

fn is_ident(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn references_any_var(text: &str, vars: &BTreeSet<String>) -> bool {
    if vars.is_empty() || !text.contains('$') {
        return false;
    }
    for v in vars {
        if text.contains(&format!("${{{v}}}")) {
            return true;
        }
        let pat = format!("${v}");
        let mut start = 0;
        while let Some(idx) = text[start..].find(&pat) {
            let after = start + idx + pat.len();
            let boundary_ok = text
                .as_bytes()
                .get(after)
                .is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
            if boundary_ok {
                return true;
            }
            start = after;
        }
    }
    false
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

// ---------------------------------------------------------------------------
// Minimal POSIX shell tokenizer & heredoc extractor
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Word {
    text: String,
    substitutions: Vec<String>,
    is_redir: bool,
    is_heredoc_op: bool,
    is_herestring: bool,
}

#[derive(Debug, Clone)]
enum Token {
    Word(Word),
    Pipe,
    StmtSep,
}

/// Extracts bodies of heredocs (`<<EOF ... EOF`, `<<'EOF'`, `<<-EOF`) into a
/// separate vector (preserving order), replacing body lines with empty lines in
/// the command text so prose/commit messages do not trigger guards while
/// `bash <<EOF ... EOF` can still inspect its body.
fn extract_heredocs(input: &str) -> (String, Vec<String>) {
    let mut out = String::with_capacity(input.len());
    let mut bodies: Vec<String> = Vec::new();
    let mut pending: Vec<(String, bool, String)> = Vec::new(); // (delim, strip_tabs, body)

    for line in input.split_inclusive('\n') {
        if let Some((delim, strip_tabs, body)) = pending.first_mut() {
            let check = line.trim_end_matches(['\r', '\n']);
            let check = if *strip_tabs {
                check.trim_start_matches('\t')
            } else {
                check
            };
            if check == delim.as_str() {
                let (_, _, finished) = pending.remove(0);
                bodies.push(finished);
            } else {
                body.push_str(line);
            }
            out.push('\n');
            continue;
        }
        out.push_str(line);
        for (delim, strip_tabs) in find_heredoc_delims(line) {
            pending.push((delim, strip_tabs, String::new()));
        }
    }
    for (_, _, unfinished) in pending {
        bodies.push(unfinished);
    }
    (out, bodies)
}

/// Scans a single command line for heredoc delimiters (`<<EOF`, `<<'EOF'`,
/// `<<-EOF`), including inside `$(...)` nested inside double quotes (such as
/// `git commit -m "$(cat <<'EOF' ...)"`).
fn find_heredoc_delims(line: &str) -> Vec<(String, bool)> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut dollar_paren_depth = 0usize;
    let mut escape = false;

    while i < bytes.len() {
        let b = bytes[i];
        if escape {
            escape = false;
            i += 1;
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double && dollar_paren_depth == 0 {
            if b == b'\\' {
                escape = true;
                i += 1;
                continue;
            }
            if b == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'(' {
                dollar_paren_depth = 1;
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\\' => escape = true,
            b'\'' => in_single = true,
            b'"' if dollar_paren_depth == 0 => in_double = true,
            b'(' if dollar_paren_depth > 0 => dollar_paren_depth += 1,
            b')' if dollar_paren_depth > 0 => dollar_paren_depth -= 1,
            b'#' if dollar_paren_depth == 0 => break,
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'<' => {
                if i + 2 < bytes.len() && bytes[i + 2] == b'<' {
                    i += 3;
                    continue;
                }
                i += 2;
                let mut strip_tabs = false;
                if i < bytes.len() && bytes[i] == b'-' {
                    strip_tabs = true;
                    i += 1;
                }
                while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                    i += 1;
                }
                let mut delim = String::new();
                while i < bytes.len() {
                    let c = bytes[i];
                    if matches!(c, b' ' | b'\t' | b'\r' | b'\n' | b';' | b'&' | b'|' | b')') {
                        break;
                    }
                    if c == b'\'' || c == b'"' || c == b'\\' {
                        i += 1;
                        continue;
                    }
                    delim.push(c as char);
                    i += 1;
                }
                if !delim.is_empty() {
                    out.push((delim, strip_tabs));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out
}

fn tokenize(input: &str) -> Vec<Token> {
    let chars: Vec<char> = input.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        match c {
            ' ' | '\t' | '\r' => {
                i += 1;
            }
            '\n' => {
                out.push(Token::StmtSep);
                i += 1;
            }
            '#' => {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
            }
            ';' | '(' | ')' => {
                out.push(Token::StmtSep);
                i += 1;
            }
            '&' => {
                if i + 1 < chars.len() && chars[i + 1] == '&' {
                    i += 2;
                    out.push(Token::StmtSep);
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    // `&>file` or `&>>file` redirection.
                    i += 2;
                    if i < chars.len() && chars[i] == '>' {
                        i += 1;
                    }
                    skip_spaces(&chars, &mut i);
                    let mut target = read_word(&chars, &mut i);
                    target.is_redir = true;
                    out.push(Token::Word(target));
                } else {
                    i += 1;
                    out.push(Token::StmtSep);
                }
            }
            '|' => {
                if i + 1 < chars.len() && chars[i + 1] == '|' {
                    i += 2;
                    out.push(Token::StmtSep);
                } else if i + 1 < chars.len() && chars[i + 1] == '&' {
                    i += 2;
                    out.push(Token::Pipe);
                } else {
                    i += 1;
                    out.push(Token::Pipe);
                }
            }
            '<' | '>' => {
                if let Some(tok) = read_redirection(&chars, &mut i) {
                    out.push(Token::Word(tok));
                }
            }
            d if d.is_ascii_digit() && is_fd_redirection(&chars, i) => {
                // Skip fd digits (`2>&1`, `2>/dev/null`, `1>>log`).
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if let Some(tok) = read_redirection(&chars, &mut i) {
                    out.push(Token::Word(tok));
                }
            }
            _ => {
                let word = read_word(&chars, &mut i);
                out.push(Token::Word(word));
            }
        }
    }
    out
}

fn skip_spaces(chars: &[char], i: &mut usize) {
    while *i < chars.len() && matches!(chars[*i], ' ' | '\t') {
        *i += 1;
    }
}

fn is_fd_redirection(chars: &[char], start: usize) -> bool {
    let mut j = start;
    while j < chars.len() && chars[j].is_ascii_digit() {
        j += 1;
    }
    j < chars.len() && matches!(chars[j], '<' | '>')
}

fn read_redirection(chars: &[char], i: &mut usize) -> Option<Word> {
    let c = *chars.get(*i)?;
    if c == '<' && chars.get(*i + 1) == Some(&'<') {
        if chars.get(*i + 2) == Some(&'<') {
            // Here-string: `<<< word`
            *i += 3;
            skip_spaces(chars, i);
            let mut w = read_word(chars, i);
            w.is_herestring = true;
            return Some(w);
        }
        // Heredoc operator: `<<[- ]DELIM`
        *i += 2;
        if chars.get(*i) == Some(&'-') {
            *i += 1;
        }
        skip_spaces(chars, i);
        let mut w = read_word(chars, i);
        w.is_heredoc_op = true;
        return Some(w);
    }
    // `>&N`, `<&N`, `>>`, `<>`, `>|`, `>`, `<`
    *i += 1;
    if let Some(&next) = chars.get(*i)
        && matches!(next, '>' | '<' | '&' | '|')
    {
        *i += 1;
    }
    skip_spaces(chars, i);
    let mut w = read_word(chars, i);
    w.is_redir = true;
    Some(w)
}

fn read_word(chars: &[char], i: &mut usize) -> Word {
    let mut text = String::new();
    let mut substitutions = Vec::new();

    while *i < chars.len() {
        let c = chars[*i];
        match c {
            ' ' | '\t' | '\r' | '\n' | ';' | '&' | '|' | '(' | ')' | '<' | '>' => break,
            '\\' => {
                *i += 1;
                if *i < chars.len() {
                    if chars[*i] != '\n' {
                        text.push(chars[*i]);
                    }
                    *i += 1;
                }
            }
            '\'' => {
                *i += 1;
                while *i < chars.len() && chars[*i] != '\'' {
                    text.push(chars[*i]);
                    *i += 1;
                }
                if *i < chars.len() {
                    *i += 1;
                }
            }
            '"' => {
                *i += 1;
                while *i < chars.len() && chars[*i] != '"' {
                    let ch = chars[*i];
                    if ch == '\\' && *i + 1 < chars.len() {
                        *i += 1;
                        text.push(chars[*i]);
                        *i += 1;
                    } else if ch == '$' && *i + 1 < chars.len() && chars[*i + 1] == '(' {
                        let sub = read_dollar_paren(chars, i);
                        text.push_str("$(");
                        text.push_str(&sub);
                        text.push(')');
                        substitutions.push(sub);
                    } else if ch == '`' {
                        let sub = read_backtick(chars, i);
                        text.push('`');
                        text.push_str(&sub);
                        text.push('`');
                        substitutions.push(sub);
                    } else {
                        text.push(ch);
                        *i += 1;
                    }
                }
                if *i < chars.len() {
                    *i += 1;
                }
            }
            '$' if *i + 1 < chars.len() && chars[*i + 1] == '(' => {
                let sub = read_dollar_paren(chars, i);
                text.push_str("$(");
                text.push_str(&sub);
                text.push(')');
                substitutions.push(sub);
            }
            '`' => {
                let sub = read_backtick(chars, i);
                text.push('`');
                text.push_str(&sub);
                text.push('`');
                substitutions.push(sub);
            }
            _ => {
                text.push(c);
                *i += 1;
            }
        }
    }

    Word {
        text,
        substitutions,
        is_redir: false,
        is_heredoc_op: false,
        is_herestring: false,
    }
}

fn read_dollar_paren(chars: &[char], i: &mut usize) -> String {
    *i += 2; // skip `$(`
    let mut sub = String::new();
    let mut depth = 1usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;

    while *i < chars.len() && depth > 0 {
        let ch = chars[*i];
        *i += 1;
        if escape {
            sub.push(ch);
            escape = false;
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            sub.push(ch);
            continue;
        }
        if in_double {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_double = false;
            }
            sub.push(ch);
            continue;
        }
        match ch {
            '\\' => {
                escape = true;
                sub.push(ch);
            }
            '\'' => {
                in_single = true;
                sub.push(ch);
            }
            '"' => {
                in_double = true;
                sub.push(ch);
            }
            '(' => {
                depth += 1;
                sub.push(ch);
            }
            ')' => {
                depth -= 1;
                if depth > 0 {
                    sub.push(ch);
                }
            }
            _ => sub.push(ch),
        }
    }
    sub
}

fn read_backtick(chars: &[char], i: &mut usize) -> String {
    *i += 1; // skip opening `` ` ``
    let mut sub = String::new();
    let mut escape = false;
    while *i < chars.len() {
        let ch = chars[*i];
        *i += 1;
        if escape {
            sub.push(ch);
            escape = false;
            continue;
        }
        if ch == '\\' {
            escape = true;
            continue;
        }
        if ch == '`' {
            break;
        }
        sub.push(ch);
    }
    sub
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stop_by_pid_policies() -> HookPoliciesFile {
        let mut policies = BTreeMap::new();
        policies.insert(
            "stop-by-pid".into(),
            HookPolicy {
                enabled: true,
                action: "deny".into(),
                harnesses: vec!["claude".into(), "agy".into()],
                kind: "shell_guard".into(),
                rule_ref: "30-fleet".into(),
                summary: "stop by pid".into(),
                reason: "use kill <pid> instead".into(),
            },
        );
        HookPoliciesFile {
            schema_version: 1,
            policies,
        }
    }

    #[test]
    fn blocks_pattern_kills_across_forms() {
        let blocked = [
            "pkill -f worker",
            "/usr/bin/pkill node",
            "killall -9 python3",
            "sudo pkill -TERM app",
            "sudo --user root pkill worker",
            "doas pkill worker",
            "exec -a x pkill worker",
            "busybox pkill worker",
            "watch -n1 pkill worker",
            "FOO=1 env BAR=2 /bin/pkill foo",
            "nohup time nice -n 5 killall worker",
            ">/dev/null pkill worker",
            "pgrep -f worker | xargs kill",
            "pgrep -f worker 2>&1 | xargs kill",
            "pgrep -f worker | awk '{print $1}' | xargs -r kill -9",
            "pgrep -f worker | xargs -I{} sh -c 'kill {}'",
            "pgrep -f worker | while read p; do kill $p; done",
            "for p in $(pgrep -f worker); do kill $p; done",
            "pids=$(pgrep -f worker); kill $pids",
            "pidof worker | xargs kill",
            "kill $(pgrep -f worker)",
            "kill -9 \"$(pgrep worker)\"",
            "kill `pidof worker`",
            "sh -c 'pkill -f worker'",
            "bash -lc 'pkill foo'",
            "bash -e -c \"killall bar\"",
            "zsh -xc 'pgrep foo | xargs kill'",
            "eval 'pkill -f worker'",
            "if pkill -f worker; then echo ok; fi",
            "bash <<EOF\npkill -f worker\nEOF",
            "cat <<EOF | bash\npkill -f worker\nEOF",
            "echo 'pkill -f worker' | sh",
            "bash <<< 'pkill -f worker'",
            "find . -exec pkill worker \\;",
            "pk\\ill -f worker",
            "'pk'ill worker",
            "git commit -m \"$(cat <<'EOF'\ndon't break\nEOF\n)\" && pkill -f worker",
            "kill $(ps aux | grep worker | awk '{print $2}')",
            "ssh peer pkill -f worker",
            "ssh -p 2222 peer 'pkill -f worker'",
            "echo ok && pkill foo",
            "(killall baz)",
            "timeout 10s pkill foo",
        ];
        for cmd in blocked {
            assert!(
                check_stop_by_pid(cmd).is_some(),
                "expected stop-by-pid to block: {cmd}"
            );
        }
    }

    #[test]
    fn allows_safe_pid_kills_and_non_command_mentions() {
        let allowed = [
            "kill 1234",
            "kill -9 $pid",
            "kill -TERM \"$pid\"",
            "kill $(cat /tmp/app.pid)",
            "pgrep -fl -U $(id -u) cargo",
            "pgrep -fl foo; kill 4321",
            "pgrep foo | tee log | kill -0 1",
            "command -v pkill",
            "command -V killall",
            "sudo -l pkill",
            "echo \"never run pkill -f or killall\"",
            "rg pkill crates/",
            "git commit -m \"block pkill and killall\"",
            "cat <<'EOF'\npkill -f foo\nkill $(pgrep bar)\nEOF",
            "cat <<EOF\nkillall baz\nEOF",
            "ssh peer 'pgrep -fl worker'",
        ];
        for cmd in allowed {
            assert_eq!(
                check_stop_by_pid(cmd),
                None,
                "expected stop-by-pid to allow: {cmd}"
            );
        }
    }

    #[test]
    fn evaluates_claude_and_agy_plain_and_double_encoded_payloads() {
        let policies = stop_by_pid_policies();

        let claude_payload = br#"{"hook_event_name":"PreToolUse","tool_name":"Bash","tool_input":{"command":"pkill -f server"}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "claude", claude_payload)
            .expect("claude deny output");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["hookSpecificOutput"]["permissionDecision"], "deny");

        // Live agy double-encoded JSON arg format (`"\"pkill -f worker\""`).
        let agy_double_encoded =
            br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"pkill -f worker\""}}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "agy", agy_double_encoded)
            .expect("agy double-encoded deny output");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["decision"], "deny");
        assert!(v["reason"].as_str().unwrap().contains("pkill"));

        // Plain agy arg format also supported.
        let agy_plain = br#"{"tool_call":{"name":"run_command","args":{"CommandLine":"bash -lc 'killall worker'"}}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "agy", agy_plain)
            .expect("agy plain deny output");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["decision"], "deny");
        assert!(v["reason"].as_str().unwrap().contains("killall"));

        let safe_agy =
            br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"\"kill 4242\""}}}"#;
        assert!(evaluate_pre_tool_use_with_policies(&policies, "agy", safe_agy).is_none());

        let non_shell = br#"{"hook_event_name":"PreToolUse","tool_name":"Read","tool_input":{"file_path":"/tmp/pkill.txt"}}"#;
        assert!(evaluate_pre_tool_use_with_policies(&policies, "claude", non_shell).is_none());
    }

    #[test]
    fn warn_policy_never_masks_deny_policy() {
        let mut policies = stop_by_pid_policies();
        policies.policies.insert(
            "no-bare-pip-venv".into(),
            HookPolicy {
                enabled: true,
                action: "warn".into(),
                harnesses: vec!["claude".into(), "agy".into()],
                kind: "shell_guard".into(),
                rule_ref: "30-fleet".into(),
                summary: "use uv".into(),
                reason: "use uv instead".into(),
            },
        );
        // Lexicographically "no-bare-pip-venv" < "stop-by-pid", yet deny must win.
        let payload = br#"{"hook_event_name":"PreToolUse","tool_name":"Bash","tool_input":{"command":"pip install x; pkill foo"}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "claude", payload)
            .expect("deny must not be masked by warn");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["hookSpecificOutput"]["permissionDecision"], "deny");
    }

    #[test]
    fn optional_pip_venv_guard() {
        assert!(check_no_bare_pip_venv("python3 -m venv .venv").is_some());
        assert!(check_no_bare_pip_venv("virtualenv env").is_some());
        assert!(check_no_bare_pip_venv("pip install requests").is_some());
        assert!(check_no_bare_pip_venv("python -m pip install foo").is_some());
        assert_eq!(check_no_bare_pip_venv("uv venv .venv"), None);
        assert_eq!(check_no_bare_pip_venv("uv pip install requests"), None);
    }
}
