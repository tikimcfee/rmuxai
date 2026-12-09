//! `agent bus ssh` (Go: internal/cli/ssh.go).
use std::collections::BTreeMap;
use std::sync::OnceLock;

use agent_base::gostd::strconv::quote;
use agent_base::gostd::{filepath, os};
use regex::Regex;

use super::command::{ArgRule, Def, Doc};
use super::remote::{canonical_host, trusted_hosts};
use super::root::Ctx;

// `agent bus ssh`

pub const BUS_SSH: Doc = Doc {
    use_line: "ssh <host> [<destination>]",
    short: "Show or set a peer host's ssh destination",
    long: r#"Record or look up the ssh destination for another host in the fleet.

The destination defaults to the host's name. Set one per host when ssh
knows it by another name or needs a user: "me@hub.lan", or an alias from
~/.ssh/config, which still applies (ports, keys, jump hosts). It is plain
config, not a secret, kept in this host's bus/ssh.json; agent bus status
shows it.

This mapping is for direct ssh access (for example maintenance or when a host's
--remote-ops omits an op). It no longer drives "agent attach name@host" or
"agent resume name@host --attach", which now connect over the bus byte stream
(stream.sock) with g3d --fd.

With only a host, it prints the destination. --clear goes back to the
default."#,
    example: r#"  agent bus ssh hub
  agent bus ssh hub me@hub.lan
  agent bus ssh hub --clear"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus ssh`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusSshArgs {
    #[arg(
        long = "clear",
        help = "Go back to the default destination: the host's name"
    )]
    pub clear: bool,
    /// The positional arguments, checked against BUS_SSH.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_ssh_def() -> Def {
    leaf!(BUS_SSH, BusSshArgs, run_bus_ssh)
}

pub fn run_bus_ssh(ctx: &Ctx, args: &BusSshArgs) -> anyhow::Result<()> {
    let args_v = &args.args;
    agent_bus::validate_host(&args_v[0])?;
    let host = canonical_host(ctx, &args_v[0]);
    if host == ctx.cfg().host {
        anyhow::bail!("{host} is this host: it needs no ssh destination");
    }
    let mut dests = load_ssh_dests(ctx)?;
    if args.clear && args_v.len() == 2 {
        anyhow::bail!("--clear goes back to the default: give it no destination");
    } else if args.clear {
        dests.remove(&host);
        save_ssh_dests(ctx, &dests)?;
        ctx.write_out(&format!(
            "{host}: ssh to {host} (the default: its host name).\n"
        ))?;
    } else if args_v.len() == 2 {
        validate_ssh_dest(&args_v[1])?;
        dests.insert(host.clone(), args_v[1].clone());
        save_ssh_dests(ctx, &dests)?;
        ctx.write_out(&format!("{host}: ssh to {}.\n", args_v[1]))?;
    } else {
        match dests.get(&host) {
            Some(d) => ctx.write_out(&format!("{host}: ssh to {d}\n"))?,
            None => ctx.write_out(&format!(
                "{host}: ssh to {host} (the default: its host name)\n"
            ))?,
        }
        return Ok(());
    }
    if !trusted_hosts(ctx).contains(&host) {
        ctx.hint(format!(
            "this host's bus doesn't trust {host} yet (agent bus trust <bundle>)"
        ));
    }
    Ok(())
}

/// What a destination may be: a host name, user@host, an alias, or an IPv6
/// address in brackets. It never starts with "-", which ssh would take for an
/// option (Go: sshDestPattern).
fn ssh_dest_pattern() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[A-Za-z0-9_\[][A-Za-z0-9_.@:%\[\]-]*$").expect("a valid pattern")
    })
}

pub fn validate_ssh_dest(dest: &str) -> anyhow::Result<()> {
    if !ssh_dest_pattern().is_match(dest) {
        anyhow::bail!(
            "invalid ssh destination {}: give a host, user@host, or an alias from ~/.ssh/config (letters, digits and ._@:%[]-, not starting with -)",
            quote(dest)
        );
    }
    Ok(())
}

fn ssh_dests_path(ctx: &Ctx) -> String {
    filepath::join(&[ctx.cfg().bus_dir().as_str(), "ssh.json"])
}

/// The destinations set per host; none set is empty (Go: loadSSHDests).
pub fn load_ssh_dests(ctx: &Ctx) -> anyhow::Result<BTreeMap<String, String>> {
    let path = ssh_dests_path(ctx);
    let data = match os::read_file(&path) {
        Ok(d) => d,
        Err(e) => {
            let e = anyhow::Error::from(e);
            if os::is_not_exist(&e) {
                return Ok(BTreeMap::new());
            }
            return Err(e.context("reading the ssh destinations"));
        }
    };
    // Go: json.Unmarshal into a map, which takes "null" as empty.
    let dests: Option<BTreeMap<String, String>> = serde_json::from_slice(&data)
        .map_err(|e| anyhow::anyhow!("reading the ssh destinations in {path}: {e}"))?;
    Ok(dests.unwrap_or_default())
}

pub fn save_ssh_dests(ctx: &Ctx, dests: &BTreeMap<String, String>) -> anyhow::Result<()> {
    os::mkdir_all(&ctx.cfg().bus_dir(), 0o700)?;
    let mut data = serde_json::to_string_pretty(dests)?;
    data.push('\n');
    os::write_file(&ssh_dests_path(ctx), data.as_bytes(), 0o644)?;
    Ok(())
}

/// Where ssh to host goes: its destination if one is set (and still
/// valid), else its name (Go: sshDestFor).
pub fn ssh_dest_for(ctx: &Ctx, host: &str) -> String {
    match load_ssh_dests(ctx).unwrap_or_default().get(host) {
        Some(d) if validate_ssh_dest(d).is_ok() => d.clone(),
        _ => host.to_string(),
    }
}
