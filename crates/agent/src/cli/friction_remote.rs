//! `agent friction list --host HOST` and `agent friction show N@HOST`: another
//! host's entries, read over the bus's friction op (its list and get actions),
//! so an agent here (the global dream among them) can compare them with this
//! host's and link the same problem across hosts.

use std::collections::HashMap;
use std::fmt::Write as _;

use agent_bus::{FRICTION_GET, FRICTION_LIST, FrictionEntry, FrictionRequest};
use agent_store::{
    FRICTION_DUPLICATE, FRICTION_RESOLVED, FRICTION_WONTFIX, Friction, Time, gojson,
};

use super::super::friction_links::{friction_ref, remote_friction};
use super::super::remote::canonical_host;
use super::super::root::Ctx;
use super::{format_friction_rows, note_part, stamp};

/// The filters `agent friction list --host` passes on, already checked here.
pub struct RemoteListFilter<'a> {
    /// Comma-separated statuses, "all", or empty for open and accepted.
    pub status: &'a str,
    pub kind: &'a str,
    pub by: &'a str,
}

/// The host a --host or an `N@HOST` names, in its own spelling, or None when
/// it is this host; an error for a name no host can have.
pub fn other_host(ctx: &Ctx, host: &str) -> anyhow::Result<Option<String>> {
    agent_bus::validate_host(host)?;
    let host = canonical_host(ctx, host);
    if host.eq_ignore_ascii_case(&ctx.cfg().host) {
        Ok(None)
    } else {
        Ok(Some(host))
    }
}

/// Splits a show argument written `N@HOST` (or `#N@HOST`) into its id and
/// host; None for one with no `@`.
pub fn split_remote_id(arg: &str) -> anyhow::Result<Option<(i64, &str)>> {
    let Some((id, host)) = arg.split_once('@') else {
        return Ok(None);
    };
    let n = id
        .strip_prefix('#')
        .unwrap_or(id)
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 1);
    match n {
        Some(n) if !host.is_empty() => Ok(Some((n, host))),
        _ => anyhow::bail!(
            "{arg:?} isn't a friction id: write another host's entry as N@HOST, like 12@laptop-2"
        ),
    }
}

/// An entry another host served, as this host's list and show render one.
fn as_friction(e: &FrictionEntry) -> Friction {
    Friction {
        id: e.id,
        uid: e.uid.clone(),
        host: e.host.clone(),
        filed_by: e.filed_by.clone(),
        created_at: Time(e.created_at.0),
        kind: e.kind.clone(),
        summary: e.summary.clone(),
        status: e.status.clone(),
        votes: e.votes,
        resolved_by: e.resolved_by.clone(),
        resolved_at: Time(e.resolved_at.0),
        resolution: e.resolution.clone(),
        ..Default::default()
    }
}

/// The links an entry has on its own host, as list's marker: " [= #3@hub]".
/// They are what that host records, not checked from here.
fn remote_marker(e: &FrictionEntry) -> String {
    if e.links.is_empty() {
        return String::new();
    }
    let refs: Vec<String> = e.links.iter().map(|l| friction_ref(&l.host, l.id)).collect();
    format!(" [= {}]", refs.join(", "))
}

/// `agent friction list --host HOST`, for another host.
pub fn run_remote_list(
    ctx: &Ctx,
    host: &str,
    filter: &RemoteListFilter,
    json: bool,
) -> anyhow::Result<()> {
    let resp = remote_friction(
        ctx,
        host,
        FrictionRequest {
            action: FRICTION_LIST.to_string(),
            status: filter.status.to_string(),
            kind: filter.kind.to_string(),
            filed_by: filter.by.to_string(),
            ..Default::default()
        },
    )?;
    if json {
        if resp.more > 0 {
            ctx.notice(format!(
                "{} more on {host} not shown: narrow it with --status, --kind or --by",
                resp.more
            ));
        }
        return ctx.write_out(&format!("{}\n", gojson::marshal(&resp.entries)?));
    }
    let every = filter.status == "all" && filter.kind.is_empty() && filter.by.is_empty();
    ctx.write_out(&format_remote_list(
        host,
        &resp.entries,
        resp.more,
        every,
        &Time::now(),
    ))
}

/// The text list --host prints: which host, its table, and what was left out.
/// `every` is a list that asked for every entry.
pub fn format_remote_list(
    host: &str,
    entries: &[FrictionEntry],
    more: i64,
    every: bool,
    now: &Time,
) -> String {
    if entries.is_empty() {
        if every {
            return format!("The friction box on host {host} is empty.\n");
        }
        return format!(
            "No entries on host {host} match (agent friction list --host {host} --status all lists every one).\n"
        );
    }
    let mut b = format!("Friction on host {host} (agent friction show N@{host} shows one):\n");
    let markers: HashMap<i64, String> = entries.iter().map(|e| (e.id, remote_marker(e))).collect();
    let list: Vec<Friction> = entries.iter().map(as_friction).collect();
    b.push_str(&format_friction_rows(
        &list,
        |f| markers.get(&f.id).cloned().unwrap_or_default(),
        now,
    ));
    if more > 0 {
        let _ = writeln!(b, "({more} more not shown: narrow it with --status, --kind or --by)");
    }
    b
}

/// `agent friction show N@HOST`, for another host.
pub fn run_remote_show(ctx: &Ctx, id: i64, host: &str, json: bool) -> anyhow::Result<()> {
    let resp = remote_friction(
        ctx,
        host,
        FrictionRequest {
            action: FRICTION_GET.to_string(),
            ids: vec![id],
            ..Default::default()
        },
    )?;
    let Some(e) = resp.entries.into_iter().next() else {
        anyhow::bail!(
            "no friction #{id} on {host} (agent friction list --host {host} --status all lists them)"
        );
    };
    if json {
        return ctx.write_out(&format!("{}\n", gojson::marshal(&e)?));
    }
    ctx.write_out(&format_remote_show(id, host, &e))
}

/// What show prints for another host's entry: what its friction op serves
/// (no detail, attached command or who voted, which stay on that host).
pub fn format_remote_show(asked: i64, host: &str, e: &FrictionEntry) -> String {
    let mut b = String::new();
    if e.requested.is_some() {
        let _ = writeln!(b, "#{asked}@{host} was closed as a duplicate of this entry:");
    }
    let _ = writeln!(
        b,
        "#{}@{} {}, {}, +{}: {}",
        e.id, host, e.kind, e.status, e.votes, e.summary
    );
    if !e.filed_by.is_empty() {
        let when = if e.created_at.is_zero() {
            String::new()
        } else {
            format!(", {}", stamp(&Time(e.created_at.0)))
        };
        let _ = writeln!(b, "Filed by {} on {host}{when}", e.filed_by);
    }
    let closed = match e.status.as_str() {
        FRICTION_RESOLVED => "Resolved by",
        FRICTION_WONTFIX => "Won't fix, by",
        FRICTION_DUPLICATE => "Closed as a duplicate by",
        _ => "",
    };
    if !closed.is_empty() {
        let _ = writeln!(
            b,
            "{closed} {}, {}{}",
            e.resolved_by,
            stamp(&Time(e.resolved_at.0)),
            note_part(&e.resolution)
        );
    }
    if !e.links.is_empty() {
        let refs: Vec<String> = e.links.iter().map(|l| friction_ref(&l.host, l.id)).collect();
        let _ = writeln!(b, "Linked there to: {}", refs.join(", "));
    }
    let _ = writeln!(
        b,
        "(Read from {host} over the bus; its detail, attached command and who voted stay there.)"
    );
    b
}

#[cfg(test)]
#[path = "friction_remote_test.rs"]
mod tests;
