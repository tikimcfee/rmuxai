//! Local task outbox CLI (`agent task outbox`) and shared queueing helpers
//! (schema v3, design S0 §5).
//!
//! Only writes that need no fresh read queue when the hub task store is
//! unreachable:
//! - report create (`friction add`, a dream's report);
//! - vote (`friction +1`, without `--if-version`);
//! - note append (`task update ID --note` with nothing else and no `--if-version`).
//!
//! Every queued entry gets a `<host>-<16 hex>` idempotency key, is written to
//! this host's local `task_outbox`, and sends a fire-and-forget
//! `outbox_appended` kick to `<bus_dir>/control.sock`.

use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use agent_bus::{OutboxAction, is_no_bus};
use agent_store::{OUTBOX_ACK_REFUSED, Time};
use agent_wire::{ControlOp, ControlRequest, OP_OUTBOX_APPENDED};
use serde::Serialize;

use super::bus_control::BUS_CONTROL_SOCKET_FILE;
use super::command::{ArgRule, Def, Doc};
use super::history::clip;
use super::root::Ctx;
use super::task_route::{caller_actor, clean_line, is_store_unreachable, local_verified_host};

/// Short socket timeout for the fire-and-forget `outbox_appended` control kick.
const OUTBOX_KICK_TIMEOUT: Duration = Duration::from_millis(500);

static KEY_FALLBACK_COUNTER: AtomicU64 = AtomicU64::new(1);

// `agent task outbox`

pub const OUTBOX: Doc = Doc {
    use_line: "outbox",
    short: "List waiting and refused entries in this host's local task outbox",
    long: r#"Outbox shows entries queued locally while the hub task store was unreachable
(reports, votes, and note appends), together with any entry the hub refused
that has not been requeued. Applied entries are omitted.

Entries are delivered automatically in sequence order by `agent bus run`
whenever the hub's task store becomes reachable. Retry a refused entry under a
fresh idempotency key with `agent task outbox requeue <seq>`."#,
    example: r#"  agent task outbox
  agent task outbox --json
  agent task outbox requeue 2"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct OutboxArgs {
    #[arg(long = "json", help = "Print waiting and refused entries as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub const OUTBOX_REQUEUE: Doc = Doc {
    use_line: "requeue <seq>",
    short: "Requeue a refused outbox entry under a fresh idempotency key",
    long: r#"Requeue appends a new waiting entry to this host's local task outbox with the
same action as the refused entry <seq> (accepting N or #N) and a fresh
idempotency key, then wakes the local OutboxWatcher to deliver it.

Both task_outbox and task_outbox_acks stay append-only; once requeued, the
original refused entry is no longer counted in `agent fleet` or listed by
`agent task outbox`."#,
    example: r#"  agent task outbox requeue 2
  agent task outbox requeue 2 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct OutboxRequeueArgs {
    #[arg(long = "json", help = "Print the requeued entry receipt as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn outbox_def() -> Def {
    Def {
        subs: vec![outbox_requeue_def()],
        ..leaf!(OUTBOX, OutboxArgs, run_outbox)
    }
}

fn outbox_requeue_def() -> Def {
    leaf!(OUTBOX_REQUEUE, OutboxRequeueArgs, run_outbox_requeue)
}

/// JSON shape printed by `agent task outbox requeue --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RequeuedOutboxReply {
    pub requeued_from: i64,
    pub outbox_seq: i64,
    pub idem_key: String,
}

/// JSON shape printed when a write is queued in the local outbox (design §5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct QueuedOutboxReply {
    pub queued: bool,
    pub outbox_seq: i64,
    pub idem_key: String,
    pub reason: String,
}

/// JSON shape for one row of `agent task outbox --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct OutboxViewRow {
    pub seq: i64,
    pub idem_key: String,
    pub status: String,
    pub op: String,
    pub summary: String,
    pub created_by: String,
    pub created_at: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub detail: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub refused_at: String,
}

/// Generates a globally unique `<host>-<16 hex>` idempotency key for a new
/// outbox write (design §5).
pub(crate) fn new_outbox_idem_key(host: &str) -> String {
    let mut bytes = [0u8; 8];
    let ok = std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .is_ok();
    if !ok {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let c = KEY_FALLBACK_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = u64::from(std::process::id());
        let mixed = nanos ^ (pid.rotate_left(17)) ^ (c.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        bytes = mixed.to_be_bytes();
    }
    let mut hex = String::with_capacity(16);
    for b in bytes {
        let _ = write!(hex, "{b:02x}");
    }
    format!("{host}-{hex}")
}

/// Concise one-line reason describing why the hub task store was unreachable.
pub(crate) fn short_unreachable_reason(err: &anyhow::Error) -> String {
    let full = format!("{err:#}");
    if full.contains("no host currently advertises serves/tasks") {
        return "no host advertises serves/tasks".to_string();
    }
    if is_no_bus(err) || full.contains("bus is not running") {
        return "local bus is not running".to_string();
    }
    if full.contains("did not answer tasks") {
        return "hub did not answer tasks".to_string();
    }
    let first = full.lines().next().unwrap_or("hub task store unreachable");
    clip(&clean_line(first), 120)
}

/// Sends a fire-and-forget `outbox_appended` kick to `<bus_dir>/control.sock`.
/// Never fails: if the bus is down, `OutboxWatcher` drains when it starts.
pub(crate) fn kick_local_outbox_dir(bus_dir: &Path) {
    let sock_path = bus_dir.join(BUS_CONTROL_SOCKET_FILE);
    let Ok(mut stream) = UnixStream::connect(&sock_path) else {
        return;
    };
    let _ = stream.set_write_timeout(Some(OUTBOX_KICK_TIMEOUT));
    let _ = stream.set_read_timeout(Some(OUTBOX_KICK_TIMEOUT));
    let req = ControlRequest {
        id: 1,
        op: ControlOp::Rpc {
            target: String::new(),
            rpc: OP_OUTBOX_APPENDED.to_string(),
            payload: None,
        },
    };
    let Ok(mut line) = serde_json::to_string(&req) else {
        return;
    };
    line.push('\n');
    if stream.write_all(line.as_bytes()).is_err() {
        return;
    }
    let _ = stream.flush();
    // Wait briefly for the control server's ack line so the kick is dispatched
    // before the short-lived CLI process closes its socket.
    let mut reader = BufReader::new(stream);
    let mut resp = String::new();
    let _ = reader.read_line(&mut resp);
}

pub(crate) fn kick_local_outbox(ctx: &Ctx) {
    let dir = ctx.cfg().bus_dir();
    kick_local_outbox_dir(Path::new(&dir));
}

/// Formats `created_by` (`<actor>@<host>`) for an entry queued by the CLI on
/// this host.
fn local_outbox_created_by(ctx: &Ctx, host: &str) -> String {
    let actor = caller_actor(ctx);
    let name = actor.trim();
    let name = name.rsplit_once('@').map_or(name, |(n, _)| n);
    let name = if name.is_empty() { "person" } else { name };
    format!("{name}@{host}")
}

/// Appends `action` directly to this host's local `task_outbox` and sends the
/// fire-and-forget `outbox_appended` kick.
pub(crate) fn queue_outbox_action(
    ctx: &Ctx,
    action: &OutboxAction,
    reason: String,
) -> anyhow::Result<QueuedOutboxReply> {
    let host = local_verified_host(ctx);
    let idem_key = new_outbox_idem_key(&host);
    let created_by = local_outbox_created_by(ctx, &host);
    let action_json = serde_json::to_string(action)?;
    let seq =
        ctx.store()?
            .append_task_outbox(&idem_key, &action_json, &created_by, &Time::now())?;
    kick_local_outbox(ctx);
    Ok(QueuedOutboxReply {
        queued: true,
        outbox_seq: seq,
        idem_key,
        reason,
    })
}

/// If `err` means the hub task store is unreachable, appends `action` to the
/// local outbox, kicks `OutboxWatcher`, and returns `Ok(QueuedOutboxReply)`.
/// Otherwise propagates `Err(err)` unchanged.
pub(crate) fn queue_if_unreachable(
    ctx: &Ctx,
    action: &OutboxAction,
    err: anyhow::Error,
) -> anyhow::Result<QueuedOutboxReply> {
    if !is_store_unreachable(&err) {
        return Err(err);
    }
    queue_outbox_action(ctx, action, short_unreachable_reason(&err))
}

/// Prints the exact queued notice (or JSON) from design S0 §5.
pub(crate) fn print_queued(ctx: &Ctx, q: &QueuedOutboxReply, json: bool) -> anyhow::Result<()> {
    if json {
        return ctx.print_json(q);
    }
    ctx.write_out(&format!(
        "Hub task store unreachable ({}); queued as outbox #{} ({}).\nIt is sent when the hub is back: agent task outbox shows what is waiting.\n",
        clean_line(&q.reason),
        q.outbox_seq,
        clean_line(&q.idem_key),
    ))
}

/// Convenience helper for `task update ID --note` (note-only, no `--if-version`)
/// and `task note`: queues the note append and prints the §5 queued notice when
/// the hub is unreachable; otherwise returns `Err(err)`.
pub(crate) fn queue_note_if_unreachable(
    ctx: &Ctx,
    id: &str,
    note: &str,
    err: anyhow::Error,
    json: bool,
) -> anyhow::Result<()> {
    let action = OutboxAction::Note {
        id: id.to_string(),
        note: note.to_string(),
    };
    let queued = queue_if_unreachable(ctx, &action, err)?;
    print_queued(ctx, &queued, json)
}

fn describe_outbox_action(raw: &str) -> (String, String) {
    match serde_json::from_str::<OutboxAction>(raw) {
        Ok(OutboxAction::Create(c)) => ("create".to_string(), clip(&clean_line(&c.title), 80)),
        Ok(OutboxAction::Vote(v)) => {
            let note = v.note.trim();
            let s = if note.is_empty() {
                format!("+1 {}", clean_line(&v.id))
            } else {
                format!("+1 {}: {}", clean_line(&v.id), clip(&clean_line(note), 60))
            };
            ("vote".to_string(), s)
        }
        Ok(OutboxAction::Note { id, note }) => (
            "note".to_string(),
            format!("{}: {}", clean_line(&id), clip(&clean_line(&note), 60)),
        ),
        Ok(OutboxAction::ImportLegacy(rec)) => (
            "import_legacy".to_string(),
            format!(
                "{}:{}#{} {}",
                rec.source.as_str(),
                clean_line(&rec.host),
                rec.number,
                clip(&clean_line(&rec.summary), 50)
            ),
        ),
        Err(_) => ("unknown".to_string(), clip(&clean_line(raw), 60)),
    }
}

pub fn run_outbox(ctx: &Ctx, args: &OutboxArgs) -> anyhow::Result<()> {
    let entries = ctx.store()?.list_task_outbox_waiting_and_refused()?;
    let rows: Vec<OutboxViewRow> = entries
        .into_iter()
        .map(|ev| {
            let (op, summary) = describe_outbox_action(&ev.entry.action);
            let (status, detail, refused_at) = match ev.ack {
                Some(ack) if ack.outcome == OUTBOX_ACK_REFUSED => (
                    OUTBOX_ACK_REFUSED.to_string(),
                    clean_line(&ack.detail),
                    ack.at.format_rfc3339(),
                ),
                _ => ("waiting".to_string(), String::new(), String::new()),
            };
            OutboxViewRow {
                seq: ev.entry.seq,
                idem_key: clean_line(&ev.entry.idem_key),
                status,
                op,
                summary,
                created_by: clean_line(&ev.entry.created_by),
                created_at: ev.entry.created_at.format_rfc3339(),
                detail,
                refused_at,
            }
        })
        .collect();

    if args.json {
        return ctx.print_json(&rows);
    }

    if rows.is_empty() {
        return ctx.write_out("The local task outbox is empty.\n");
    }

    let waiting = rows.iter().filter(|r| r.status == "waiting").count();
    let refused = rows
        .iter()
        .filter(|r| r.status == OUTBOX_ACK_REFUSED)
        .count();
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Local task outbox ({waiting} waiting, {refused} refused):"
    );
    let seq_w = rows
        .iter()
        .map(|r| format!("#{}", r.seq).len())
        .max()
        .unwrap_or(3)
        .max(3);
    let op_w = rows.iter().map(|r| r.op.len()).max().unwrap_or(2).max(2);
    let key_w = rows
        .iter()
        .map(|r| r.idem_key.len())
        .max()
        .unwrap_or(8)
        .max(8);
    let _ = writeln!(
        out,
        "{:<seq_w$} {:<7} {:<op_w$} {:<key_w$} SUMMARY",
        "SEQ", "STATUS", "OP", "IDEM_KEY"
    );
    for r in &rows {
        let seq_s = format!("#{}", r.seq);
        let _ = writeln!(
            out,
            "{seq_s:<seq_w$} {:<7} {:<op_w$} {:<key_w$} {}",
            r.status, r.op, r.idem_key, r.summary
        );
        if !r.detail.is_empty() {
            let _ = writeln!(out, "  refused: {}", r.detail);
        }
    }
    if refused > 0 {
        let _ = writeln!(
            out,
            "Retry a refused entry with: agent task outbox requeue <seq>"
        );
    }
    ctx.write_out(&out)
}

pub fn run_outbox_requeue(ctx: &Ctx, args: &OutboxRequeueArgs) -> anyhow::Result<()> {
    let raw = args.args[0].trim();
    let digits = raw.strip_prefix('#').unwrap_or(raw);
    let seq: i64 = digits
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 1)
        .ok_or_else(|| {
            anyhow::anyhow!("invalid outbox seq {raw:?}: expected a positive integer like 2 or #2")
        })?;
    let host = local_verified_host(ctx);
    let new_key = new_outbox_idem_key(&host);
    let row = ctx
        .store()?
        .requeue_task_outbox(seq, &new_key, &Time::now())?;
    kick_local_outbox(ctx);
    let reply = RequeuedOutboxReply {
        requeued_from: seq,
        outbox_seq: row.seq,
        idem_key: row.idem_key,
    };
    if args.json {
        return ctx.print_json(&reply);
    }
    ctx.write_out(&format!(
        "Requeued outbox #{seq} as #{} ({}).\nIt is sent when the hub is reachable: agent task outbox shows what is waiting.\n",
        reply.outbox_seq,
        clean_line(&reply.idem_key),
    ))
}
