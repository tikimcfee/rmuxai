//! `agent version [--json]` and `agent --version [--json]` (`root.rs`).

use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

// `agent version`

pub const DOC: Doc = Doc {
    use_line: "version",
    short: "Print which build of agent this is",
    long: r#"Version prints one line: the crate version, the VCS revision ("-dirty" if
built with uncommitted changes), the commit time, the rustc version, and the
platform. Builds without VCS info (outside a checkout) say "(no VCS info)".
"agent --version" prints the same line.

With --json, prints a single-line JSON object matching the cross-repo version
contract (version, build_revision, local_changes, plus binary/toolchain info)."#,
    example: r#"  agent version
  agent version --json
  agent --version
  agent --version --json"#,
    args: ArgRule::None,
    // Needs no database: it must work even when nothing else does.
    skip_setup: true,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent version`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(long = "json", help = "Print build info as JSON")]
    pub json: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

#[derive(Debug, Serialize)]
pub struct VersionJson<'a> {
    pub binary: &'static str,
    pub version: &'a str,
    pub build_revision: &'a str,
    pub short_revision: &'a str,
    pub local_changes: bool,
    pub commit_time: &'a str,
    pub toolchain: &'a str,
    pub platform: &'a str,
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.json {
        ctx.write_out(&format!("{}\n", version_json()?))
    } else {
        ctx.write_out(&format!("{}\n", version_line()))
    }
}

/// "agent <build>": what `agent version` and `agent --version` print.
pub fn version_line() -> String {
    format!("agent {}", agent_buildinfo::current())
}

/// Compact single-line JSON matching the fleet-wide `--version --json` schema
/// (`version`, `build_revision`, `local_changes`).
pub fn version_json() -> anyhow::Result<String> {
    let b = agent_buildinfo::current();
    let payload = VersionJson {
        binary: "agent",
        version: &b.version,
        build_revision: &b.full_revision,
        short_revision: &b.revision,
        local_changes: b.modified,
        commit_time: &b.time,
        toolchain: &b.toolchain,
        platform: &b.platform,
    };
    Ok(serde_json::to_string(&payload)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_json_has_fleet_deploy_contract_fields() {
        let line = version_json().unwrap();
        assert!(!line.contains('\n'), "must be single-line JSON: {line}");
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["binary"], "agent");
        assert!(v["version"].is_string());
        assert!(v["build_revision"].is_string());
        assert!(v["local_changes"].is_boolean());
        assert!(v["platform"].is_string());
    }
}
