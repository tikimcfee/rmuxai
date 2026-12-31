//! `agent bus ops`, `agent bus init`, `agent bus export`, `agent bus trust`,
//! and public bundle helpers.

use agent_base::gostd::{filepath, os};
use agent_bus::Identity;
use agent_store::gojson;
use serde::Serialize;

use crate::cli::bus_identity;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

// `agent bus ops`

pub const BUS_OPS: Doc = Doc {
    use_line: "ops",
    short: "List the bus ops this build serves by default",
    long: r#"Ops prints the bus RPC/stream operations compiled into this binary,
without contacting a running bus:

- plain output lists the default served ops, one per line;
- --json prints {"ops": [...], "default_remote_ops": [...]}
  from the bus contract's single list of ops so scripts can check what this
  build serves without parsing help text."#,
    example: r#"  agent bus ops
  agent bus ops --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus ops`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusOpsArgs {
    #[arg(long = "json", help = "Output served bus ops as JSON")]
    pub json: bool,
    /// The positional arguments, checked against BUS_OPS.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_ops_def() -> Def {
    leaf!(BUS_OPS, BusOpsArgs, run_bus_ops)
}

#[derive(Serialize)]
struct BusOpsJson {
    ops: &'static [&'static str],
    default_remote_ops: &'static [&'static str],
}

pub fn run_bus_ops(ctx: &Ctx, args: &BusOpsArgs) -> anyhow::Result<()> {
    if args.json {
        return ctx.print_json(&BusOpsJson {
            ops: agent_bus::ALL_OPS,
            default_remote_ops: agent_bus::DEFAULT_REMOTE_OPS,
        });
    }
    let mut out = String::new();
    for op in agent_bus::DEFAULT_REMOTE_OPS {
        out.push_str(op);
        out.push('\n');
    }
    ctx.write_out(&out)
}

// `agent bus init`

pub const BUS_INIT: Doc = Doc {
    use_line: "init",
    short: "Create this host's bus key and certificate",
    example: r#"  agent bus init
  agent bus init --url tls://hub.example:7422   # on the hub"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus init`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusInitArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (tls://host:7422)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_INIT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_init_def() -> Def {
    leaf!(BUS_INIT, BusInitArgs, run_bus_init)
}

pub fn run_bus_init(ctx: &Ctx, args: &BusInitArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    if bus_set_up(ctx) {
        anyhow::bail!(
            "this host ({}) already has a bus identity in {}: agent bus export prints its public bundle",
            cfg.host,
            cfg.bus_dir()
        );
    }
    let id = agent_bus::init_identity(cfg.bus_dir(), &cfg.host)?;
    let path = write_bundle(ctx, &id, &args.url)?;
    ctx.write_out(&format!(
        "Created bus identity for host {} in {}\nPublic bundle: {path}\n  certificate pin {}\nCopy it to each peer and run `agent bus trust` there.\n",
        agent_base::gostd::strconv::quote(&cfg.host),
        cfg.bus_dir(),
        id.cert_sha
    ))
}

// `agent bus export`

pub const BUS_EXPORT: Doc = Doc {
    use_line: "export",
    short: "Print this host's public bundle",
    example: r#"  agent bus export > hub.pub.json
  agent bus export --url tls://hub.example:7422"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus export`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusExportArgs {
    #[arg(
        long = "url",
        value_name = "string",
        default_value = "",
        help = "Where this host accepts peer links, if it is the hub (tls://host:7422)"
    )]
    pub url: String,
    /// The positional arguments, checked against BUS_EXPORT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_export_def() -> Def {
    leaf!(BUS_EXPORT, BusExportArgs, run_bus_export)
}

pub fn run_bus_export(ctx: &Ctx, args: &BusExportArgs) -> anyhow::Result<()> {
    let cfg = ctx.cfg();
    let id = agent_bus::load_identity(cfg.bus_dir(), &cfg.host)?;
    ctx.write_out(&bundle_json(&id, &args.url)?)
}

// `agent bus trust`

pub const BUS_TRUST: Doc = Doc {
    use_line: "trust <bundle.json | ->",
    short: "Trust a peer host's public bundle",
    long: r#"Trust installs a peer's public bundle (from its "agent bus init",
"agent bus export" or "agent bus rename"). Check the certificate pin it
prints against the peer's own output before relying on the link.
Re-trusting a host replaces its bundle. If the bus is running, trust
reloads peer trust live without restarting (--no-reload skips that).

A peer renamed with "agent bus rename" keeps its key: trust its new
bundle with --renames <old name>. That checks the bundle has the old
name's certificate pin, replaces the old bundle, rewrites this
host's references to the old name (its agents' spawned_by, friction
links, its ssh destination), keeps the old name as an alias, and reloads
the running bus live (--no-reload skips that).

On the hub, --one-way trusts a host you wouldn't let into the others, such
as a public server: they reach it, it reaches none of them (agent bus
one-way). A host that was one-way stays so when trusted again or renamed."#,
    example: r#"  agent bus trust hub.pub.json
  agent bus trust - < hub.pub.json
  agent bus trust web.pub.json --one-way
  agent bus trust new-name.pub.json --renames old-name"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus trust`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusTrustArgs {
    #[arg(
        long = "no-reload",
        help = "Don't reload the running bus; agent bus restart applies the change"
    )]
    pub no_reload: bool,
    #[arg(
        long = "renames",
        value_name = "string",
        default_value = "",
        help = "The peer's former name: its bundle has the same key under a new name (agent bus rename)"
    )]
    pub renames: String,
    #[arg(
        long = "one-way",
        help = "On the hub: the other hosts may reach this one, and it may reach none of them (agent bus one-way)"
    )]
    pub one_way: bool,
    /// The positional arguments, checked against BUS_TRUST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_trust_def() -> Def {
    leaf!(BUS_TRUST, BusTrustArgs, bus_identity::run_bus_trust)
}

/// Saves this host's public bundle next to its identity.
pub fn write_bundle(ctx: &Ctx, id: &Identity, url: &str) -> anyhow::Result<String> {
    let data = bundle_json(id, url)?;
    let path = filepath::join(&[&ctx.cfg().bus_dir(), &format!("{}.pub.json", id.host)]);
    os::write_file(&path, data.as_bytes(), 0o644)?;
    Ok(path)
}

/// This host's public bundle as "agent bus trust" reads it (Go:
/// json.MarshalIndent, with a newline).
fn bundle_json(id: &Identity, url: &str) -> anyhow::Result<String> {
    let data = serde_json::to_string_pretty(&id.public_bundle(url))?;
    Ok(gojson::escape_html(&data) + "\n")
}

/// Whether this host has a bus identity ("agent bus init").
pub fn bus_set_up(ctx: &Ctx) -> bool {
    let cfg = ctx.cfg();
    agent_bus::load_identity(cfg.bus_dir(), &cfg.host).is_ok()
}
