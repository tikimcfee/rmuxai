//! Unified `PreToolUse` shell guardrail evaluator for every hook-capable
//! harness (`claude` and `agy`).
//!
//! Enforces declarative policies from `hooks/policies.toml`:
//! - `stop-by-pid`: blocks `pkill`, `killall`, `pgrep|kill` pipelines, and
//!   `kill $(pgrep/pidof ...)` command substitutions in shell command positions
//!   (including inside wrappers like `sudo`/`env`/`xargs` and recursive
//!   `sh|bash|zsh|dash -c` / `-lc` invocations), while ignoring strings,
//!   comments, heredoc bodies, and explicit `kill <pid>`.
//! - `no-bare-pip-venv` (opt-in): flags `python -m venv`, `virtualenv`, and
//!   bare `pip install` (allowing `uv pip install`).

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{Value, json};

use crate::snapshot::load_active;
use crate::store::{HookPoliciesFile, HookPolicy};

/// Outcome of evaluating a shell command against enabled hook policies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardHit {
    pub policy_id: String,
    /// `"deny"` or `"warn"`.
    pub action: String,
    pub matched: String,
    pub reason: String,
}

/// Evaluates a raw `PreToolUse` stdin payload for `harness` (`"claude"` or
/// `"agy"`) against the active practice snapshot in `data_dir`.
///
/// Returns `Some(json_bytes)` when a policy triggers a `deny`, or `None` when
/// allowed (or when no practice snapshot is active on this host).
pub fn evaluate_pre_tool_use_payload(
    data_dir: impl AsRef<Path>,
    harness: &str,
    payload: &[u8],
) -> Option<Vec<u8>> {
    let active = load_active(data_dir).ok()??;
    evaluate_pre_tool_use_with_policies(&active.store.hooks, harness, payload)
}

/// Evaluates a raw `PreToolUse` stdin payload against an explicit [`HookPoliciesFile`].
pub fn evaluate_pre_tool_use_with_policies(
    policies: &HookPoliciesFile,
    harness: &str,
    payload: &[u8],
) -> Option<Vec<u8>> {
    let cmd = extract_shell_command(harness, payload)?;
    let hit = evaluate_command(policies, harness, &cmd)?;
    if hit.action != "deny" {
        return None;
    }
    let full_reason = format!("{} (matched: {})", hit.reason.trim(), hit.matched);
    Some(match harness {
        "agy" => agy_deny_output(&full_reason),
        _ => claude_deny_output(&full_reason),
    })
}

/// Evaluates a shell command string directly against `policies` for `harness`.
pub fn evaluate_command(
    policies: &HookPoliciesFile,
    harness: &str,
    command: &str,
) -> Option<GuardHit> {
    if command.trim().is_empty() {
        return None;
    }
    for (id, policy) in &policies.policies {
        if !policy.enabled {
            continue;
        }
        if !policy_applies_to_harness(policy, harness) {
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
            return Some(GuardHit {
                policy_id: id.clone(),
                action: policy.action.clone(),
                matched,
                reason,
            });
        }
    }
    None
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
pub fn extract_shell_command(harness: &str, payload: &[u8]) -> Option<String> {
    let v: Value = serde_json::from_slice(payload).ok()?;
    if harness == "agy" {
        let tc = v.get("tool_call").or_else(|| v.get("toolCall"))?;
        let name = tc.get("name")?.as_str()?;
        if name != "run_command" {
            return None;
        }
        let args = tc.get("args")?;
        let cmd = args
            .get("CommandLine")
            .or_else(|| args.get("command_line"))
            .or_else(|| args.get("command"))?
            .as_str()?;
        return Some(cmd.to_string());
    }
    // Claude Code PreToolUse payload:
    // {"hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_input": {"command": "..."}}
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

// ---------------------------------------------------------------------------
// Shell command-position analyzer (`stop-by-pid` and `no-bare-pip-venv`)
// ---------------------------------------------------------------------------

const WRAPPERS: &[&str] = &[
    "sudo",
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
];

const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh", "ash"];

const MAX_RECURSION: usize = 6;

/// Checks `command` for `stop-by-pid` violations, returning a short description
/// of what matched if blocked.
pub fn check_stop_by_pid(command: &str) -> Option<String> {
    // Fast pre-filter: if none of the four program names appear anywhere, skip lexing.
    if !contains_any(command, &["pkill", "killall", "pgrep", "pidof"]) {
        return None;
    }
    check_stop_by_pid_depth(command, 0)
}

fn check_stop_by_pid_depth(command: &str, depth: usize) -> Option<String> {
    if depth > MAX_RECURSION {
        return None;
    }
    let cleaned = strip_heredocs(command);
    let tokens = tokenize(&cleaned);

    // Split token stream into `;`/`&&`/`||`/`&`/`\n` statements, and each
    // statement into `|`/`|&` pipeline stages.
    let mut statements: Vec<Vec<Vec<Token>>> = Vec::new();
    let mut cur_pipe: Vec<Vec<Token>> = Vec::new();
    let mut cur_stage: Vec<Token> = Vec::new();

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
            Token::Word(_) => cur_stage.push(tok),
        }
    }
    if !cur_stage.is_empty() {
        cur_pipe.push(cur_stage);
    }
    if !cur_pipe.is_empty() {
        statements.push(cur_pipe);
    }

    for pipeline in statements {
        let mut saw_pgrep_in_pipe = false;
        for stage in pipeline {
            let words: Vec<&Word> = stage
                .iter()
                .filter_map(|t| match t {
                    Token::Word(w) => Some(w),
                    _ => None,
                })
                .collect();

            // Check command substitutions inside every word first (so `echo $(pkill x)` is caught).
            for w in &words {
                for sub in &w.substitutions {
                    if let Some(hit) = check_stop_by_pid_depth(sub, depth + 1) {
                        return Some(hit);
                    }
                }
            }

            let Some((prog, prog_idx)) = effective_command(&words) else {
                continue;
            };
            let base = basename(prog);

            if base == "pkill" || base == "killall" {
                return Some(base.to_string());
            }
            if base == "pgrep" || base == "pidof" {
                saw_pgrep_in_pipe = true;
            }
            if base == "kill" {
                if saw_pgrep_in_pipe {
                    return Some("pgrep/pidof piped to kill".into());
                }
                // Check if any argument to `kill` contains a `pgrep` or `pidof` substitution.
                for arg in &words[prog_idx + 1..] {
                    for sub in &arg.substitutions {
                        if substitution_invokes_pgrep(sub, depth + 1) {
                            return Some("kill with $(pgrep/pidof ...)".into());
                        }
                    }
                }
            }
            // Check recursive `sh|bash|zsh|dash [-flags] -c '<script>'`
            if SHELLS.contains(&base)
                && let Some(script) = shell_dash_c_script(&words[prog_idx + 1..])
                && let Some(hit) = check_stop_by_pid_depth(script, depth + 1)
            {
                return Some(format!("{base} -c ({hit})"));
            }
        }
    }
    None
}

fn substitution_invokes_pgrep(sub: &str, depth: usize) -> bool {
    if depth > MAX_RECURSION {
        return false;
    }
    let cleaned = strip_heredocs(sub);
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
    for stage in stages {
        let refs: Vec<&Word> = stage.iter().collect();
        if let Some((prog, idx)) = effective_command(&refs) {
            let base = basename(prog);
            if base == "pgrep" || base == "pidof" {
                return true;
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
    false
}

/// Checks `command` for `python -m venv`, `virtualenv`, or bare `pip install`.
pub fn check_no_bare_pip_venv(command: &str) -> Option<String> {
    if !contains_any(command, &["venv", "virtualenv", "pip"]) {
        return None;
    }
    check_no_bare_pip_venv_depth(command, 0)
}

fn check_no_bare_pip_venv_depth(command: &str, depth: usize) -> Option<String> {
    if depth > MAX_RECURSION {
        return None;
    }
    let cleaned = strip_heredocs(command);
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

/// Finds the effective command word and index after skipping env assignments
/// (`FOO=bar`), shell keywords (`!`, `then`, `do`, `else`, `elif`), and wrapper
/// programs (`sudo`, `env`, `xargs`, `timeout`, `nice`, etc.) with their flags.
fn effective_command<'a>(words: &'a [&'a Word]) -> Option<(&'a str, usize)> {
    let mut i = 0;
    while i < words.len() {
        let w = words[i].text.as_str();
        if w.is_empty() {
            i += 1;
            continue;
        }
        // Shell keywords that precede a command.
        if matches!(w, "!" | "then" | "do" | "else" | "elif" | "{") {
            i += 1;
            continue;
        }
        // Leading environment assignment (`KEY=VAL`).
        if is_env_assignment(w) {
            i += 1;
            continue;
        }
        let base = basename(w);
        if WRAPPERS.contains(&base) {
            i += 1;
            // Consume wrapper flags and option arguments.
            while i < words.len() {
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
                    let takes_arg = wrapper_flag_takes_arg(base, flag);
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
        "sudo" => matches!(flag, "-u" | "-g" | "-C" | "-h" | "-p" | "-r" | "-t" | "-T"),
        "env" => matches!(flag, "-u" | "-C" | "-S" | "--unset" | "--chdir"),
        "nice" => matches!(flag, "-n" | "--adjustment"),
        "timeout" => matches!(flag, "-k" | "-s" | "--kill-after" | "--signal"),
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
        // Combined short flags like `-lc`, `-ec`, `-lxc` (not `--long`).
        if !a.starts_with("--") && a[1..].contains('c') {
            return args.get(i + 1).map(|w| w.text.as_str());
        }
        i += 1;
    }
    None
}

fn is_env_assignment(word: &str) -> bool {
    let Some((name, _)) = word.split_once('=') else {
        return false;
    };
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|n| haystack.contains(n))
}

// ---------------------------------------------------------------------------
// Minimal POSIX shell tokenizer & heredoc stripper
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Word {
    text: String,
    substitutions: Vec<String>,
}

#[derive(Debug, Clone)]
enum Token {
    Word(Word),
    Pipe,
    StmtSep,
}

/// Strips bodies of heredocs (`<<EOF ... EOF`, `<<'EOF'`, `<<-EOF`) so prose,
/// commit messages, or scripts written into files do not trigger shell guards.
fn strip_heredocs(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut pending: Vec<(String, bool)> = Vec::new(); // (delimiter, strip_tabs)

    for line in input.split_inclusive('\n') {
        if let Some((delim, strip_tabs)) = pending.first() {
            let check = line.trim_end_matches(['\r', '\n']);
            let check = if *strip_tabs {
                check.trim_start_matches('\t')
            } else {
                check
            };
            if check == delim {
                pending.remove(0);
            }
            out.push('\n');
            continue;
        }
        out.push_str(line);
        // Find heredoc markers on this line outside quotes.
        pending.extend(find_heredoc_delims(line));
    }
    out
}

fn find_heredoc_delims(line: &str) -> Vec<(String, bool)> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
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
        if in_double {
            if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\\' => escape = true,
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'#' => break,
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'<' => {
                // Ignore `<<<` (here-string).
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
                } else {
                    i += 1;
                }
                out.push(Token::StmtSep);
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
            _ => {
                let word = read_word(&chars, &mut i);
                out.push(Token::Word(word));
            }
        }
    }
    out
}

fn read_word(chars: &[char], i: &mut usize) -> Word {
    let mut text = String::new();
    let mut substitutions = Vec::new();

    while *i < chars.len() {
        let c = chars[*i];
        match c {
            ' ' | '\t' | '\r' | '\n' | ';' | '&' | '|' | '(' | ')' => break,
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
            "FOO=1 env BAR=2 /bin/pkill foo",
            "nohup time nice -n 5 killall worker",
            "pgrep -f worker | xargs kill",
            "pgrep -f worker | awk '{print $1}' | xargs -r kill -9",
            "pidof worker | xargs kill",
            "kill $(pgrep -f worker)",
            "kill -9 \"$(pgrep worker)\"",
            "kill `pidof worker`",
            "sh -c 'pkill -f worker'",
            "bash -lc 'pkill foo'",
            "bash -e -c \"killall bar\"",
            "zsh -xc 'pgrep foo | xargs kill'",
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
    fn evaluates_claude_and_agy_payloads() {
        let policies = stop_by_pid_policies();

        let claude_payload = br#"{"hook_event_name":"PreToolUse","tool_name":"Bash","tool_input":{"command":"pkill -f server"}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "claude", claude_payload)
            .expect("claude deny output");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["hookSpecificOutput"]["permissionDecision"], "deny");
        assert!(
            v["hookSpecificOutput"]["permissionDecisionReason"]
                .as_str()
                .unwrap()
                .contains("pkill")
        );

        let agy_payload = br#"{"tool_call":{"name":"run_command","args":{"CommandLine":"bash -lc 'killall worker'"}}}"#;
        let out = evaluate_pre_tool_use_with_policies(&policies, "agy", agy_payload)
            .expect("agy deny output");
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["decision"], "deny");
        assert!(v["reason"].as_str().unwrap().contains("killall"));

        let safe_agy =
            br#"{"tool_call":{"name":"run_command","args":{"CommandLine":"kill 4242"}}}"#;
        assert!(evaluate_pre_tool_use_with_policies(&policies, "agy", safe_agy).is_none());

        let non_shell = br#"{"hook_event_name":"PreToolUse","tool_name":"Read","tool_input":{"file_path":"/tmp/pkill.txt"}}"#;
        assert!(evaluate_pre_tool_use_with_policies(&policies, "claude", non_shell).is_none());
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
