//! `agent decide` — operator decisions with auditable trust provenance
//! (`docs/TASKS.md` sections 3 and 5).

use std::fmt::Write as _;
use std::str::FromStr as _;

use agent_base::gostd::strconv::quote;
use agent_bus::{
    AnswerKind, AnswerProof, Decision, DecisionAnswerRequest, DecisionAskRequest, DecisionDetail,
    DecisionKind, DecisionListRequest, DecisionNeeds, DecisionNoteRequest, DecisionOption,
    DecisionRecordRequest, DecisionSetNeedsRequest, DecisionStatus, ProofKind, TaskAction,
    TaskReply,
};
use anyhow::Context as _;
use clap::ArgAction;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;
use super::task_route::{
    call_decide_list, call_task_op, call_task_op_as, clean_inline_multiline, clean_line,
    resolve_direct_person_proof, verify_relayed_message,
};

// `agent decide`

pub const DOC: Doc = Doc {
    use_line: "decide",
    short: "Ask, inspect, note, and answer operator decisions",
    long: r#"Decide manages operator decisions on the fleet task store.

Every decision records an action kind (`design`, `install`, `push`, `delete`),
a required trust level (`relay` or `person`), and auditable provenance when
answered (`proof_kind`, `answer_kind`, `answered_by`, and the relay message
reference when relayed).

A person at a terminal answers directly (`proof_kind = cli_unverified_person`).
A relaying agent closes a `relay`-level decision with `--relayed-from HOST:N`,
citing the person's real message in this host's message log (storing the
person's own message body as the answer); for a `person` decision, agents leave
a non-closing note with `agent decide note`."#,
    example: r#"  agent decide ask "Ship phase 4 edges first?" --task hub-t1 --opt "A:Edges first" --opt "B:Fold first" --rec "A"
  agent decide list
  agent decide answer hub-d1 "Do A first." --option A
  agent decide answer hub-d1 --option A --relayed-from hub:42
  agent decide record "Keep tasks neutral?" --task hub-t13 --opt "A:Neutral" --option A --relayed-from hub:42
  agent decide note hub-d2 "Operator said ok on phone; awaiting terminal confirmation""#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            ask_def(),
            set_needs_def(),
            answer_def(),
            record_def(),
            note_def(),
            list_def(),
            show_def(),
        ],
    )
}

/// Parses `--opt "KEY:label"` (or `"KEY:label|detail"`) into a [`DecisionOption`].
pub(crate) fn parse_decision_option(raw: &str) -> anyhow::Result<DecisionOption> {
    let trimmed = raw.trim();
    let Some((key, rest)) = trimmed.split_once(':') else {
        anyhow::bail!(
            "invalid --opt {}: expected KEY:label (e.g. \"A:Edges first\")",
            quote(trimmed)
        );
    };
    let key = key.trim();
    if key.is_empty() {
        anyhow::bail!("invalid --opt {}: option key cannot be empty", quote(trimmed));
    }
    let (label, detail) = match rest.split_once('|') {
        Some((l, d)) => (l.trim(), d.trim()),
        None => (rest.trim(), ""),
    };
    if label.is_empty() {
        anyhow::bail!(
            "invalid --opt {}: option label cannot be empty",
            quote(trimmed)
        );
    }
    Ok(DecisionOption {
        key: key.to_string(),
        label: label.to_string(),
        detail: detail.to_string(),
    })
}

// `agent decide ask`

pub const ASK: Doc = Doc {
    use_line: "ask <question>",
    short: "Open a new operator decision",
    long: r#"Ask opens a decision on the task store host.

Default `--kind` is `design` (`design`, `install`, `push`, `delete`); default
`--needs` follows the kind's store floor (`relay` by default, raisable with
`--needs person`). Pass `--block` with `--task <id>` to mark the decision as
blocking that task."#,
    example: r#"  agent decide ask "Push main and install on laptop?" --task hub-t5 --kind install --needs person --json
  agent decide ask "Wall edges scope?" --task hub-t1 --block --opt "A:Edges first" --opt "B:Fold first" --rec "A""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AskArgs {
    #[arg(
        long = "task",
        value_name = "string",
        default_value = "",
        help = "Link this decision to a task ID"
    )]
    pub task: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "design",
        help = "Action kind: design, install, push, delete"
    )]
    pub kind: String,
    #[arg(
        long = "needs",
        value_name = "string",
        default_value = "",
        help = "Required trust level: relay or person (must meet the kind's store floor)"
    )]
    pub needs: String,
    #[arg(
        long = "block",
        help = "Mark this decision as blocking the linked --task"
    )]
    pub block: bool,
    #[arg(
        long = "opt",
        value_name = "stringArray",
        action = ArgAction::Append,
        help = "Selectable option as KEY:label (or KEY:label|detail); repeatable"
    )]
    pub opt: Vec<String>,
    #[arg(
        long = "rec",
        value_name = "string",
        default_value = "",
        help = "Recommended option or course of action"
    )]
    pub rec: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the opened decision as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn ask_def() -> Def {
    leaf!(ASK, AskArgs, run_ask)
}

pub fn run_ask(ctx: &Ctx, args: &AskArgs) -> anyhow::Result<()> {
    let kind = DecisionKind::from_str(args.kind.trim())?;
    let needs = if args.needs.trim().is_empty() {
        None
    } else {
        Some(DecisionNeeds::from_str(args.needs.trim())?)
    };
    let mut options = Vec::with_capacity(args.opt.len());
    for raw in &args.opt {
        options.push(parse_decision_option(raw)?);
    }
    let req = DecisionAskRequest {
        item_id: args.task.trim().to_string(),
        kind,
        needs,
        blocking: args.block,
        question: args.args[0].clone(),
        options,
        recommendation: args.rec.clone(),
    };
    let target_id = (!req.item_id.is_empty()).then(|| req.item_id.clone());
    let reply = call_task_op(
        ctx,
        &args.store,
        target_id.as_deref(),
        TaskAction::DecideAsk(req),
        None,
    )?;
    let TaskReply::Decision(dec) = reply else {
        anyhow::bail!("unexpected decide ask reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&dec);
    }
    let task_part = if dec.item_id.is_empty() {
        String::new()
    } else {
        format!(", task {}", clean_line(&dec.item_id))
    };
    let block_part = if dec.blocking { ", blocking" } else { "" };
    ctx.write_out(&format!(
        "Opened decision {} (kind={}, needs={}{task_part}{block_part}): {}\n",
        clean_line(&dec.id),
        dec.kind.as_str(),
        dec.needs.as_str(),
        clean_line(&dec.question),
    ))
}

// `agent decide set-needs`

pub const SET_NEEDS: Doc = Doc {
    use_line: "set-needs <id> <level>",
    short: "Raise or lower an open decision's required trust level",
    long: r#"Set-needs changes an open decision's required trust level (`relay` or
`person`, never below the kind's store floor). Any agent or person may raise
the level; lowering requires direct person proof from a terminal."#,
    example: r#"  agent decide set-needs hub-d1 person
  agent decide set-needs hub-d1 relay"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SetNeedsArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the updated decision as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn set_needs_def() -> Def {
    leaf!(SET_NEEDS, SetNeedsArgs, run_set_needs)
}

pub fn run_set_needs(ctx: &Ctx, args: &SetNeedsArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let needs = DecisionNeeds::from_str(args.args[1].trim())?;
    let proof = ctx.is_person().then_some(AnswerProof::Person);
    let caller_agent = match &proof {
        Some(AnswerProof::Person) => String::new(),
        _ => {
            let direct = ctx.caller_agent();
            if direct.is_empty() {
                super::task_route::caller_actor(ctx)
            } else {
                direct
            }
        }
    };
    let req = DecisionSetNeedsRequest {
        id: id.to_string(),
        needs,
    };
    let reply = call_task_op_as(
        ctx,
        &args.store,
        Some(id),
        &caller_agent,
        TaskAction::DecideSetNeeds(req),
        proof,
    )?;
    let TaskReply::Decision(dec) = reply else {
        anyhow::bail!("unexpected decide set-needs reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&dec);
    }
    ctx.write_out(&format!(
        "Updated decision {} (kind={}, needs={}).\n",
        clean_line(&dec.id),
        dec.kind.as_str(),
        dec.needs.as_str(),
    ))
}

// `agent decide answer`

pub const ANSWER: Doc = Doc {
    use_line: "answer <id> [verbatim]",
    short: "Close an open decision with verbatim operator text",
    long: r#"Answer closes an open decision, storing the operator's verbatim words and
auto-unblocking any task whose last blocking decision closed.

A person running in an interactive terminal (with no agent environment set)
answers directly (`proof_kind = cli_unverified_person`). With `--stdin`, stdin
must be a terminal (type interactively and end with Ctrl-D): a pipe does not
count as a person.

An agent relaying an operator's answer on a `relay`-level decision must pass
`--relayed-from HOST:N` pointing to the person's real message in this host's
message log (for example `hub:42`). The CLI checks that the message exists,
was addressed to the calling agent, came from a person, and was created at or
after the decision was asked. A long message arrives as a short line naming
it ("[rmuxai message #42, handover #43, ...]"): cite #42; citing the copy #43
it was handed over in cites #42 too. The store keeps the person's own message body
(with its `[from ...]` tag stripped) as `answer_verbatim` (`proof_kind =
relayed`); any optional text passed by the relayer is stored as a `"relayer's
reading"` decision note instead of the answer. One person message may answer
several decisions."#,
    example: r#"  agent decide answer hub-d1 "Do A first, then reassess B." --option A
  agent decide answer hub-d1 --option A --relayed-from hub:42 --json
  agent decide answer hub-d1 "Picking A for edges" --option A --relayed-from hub:42
  agent decide answer hub-d2 --stdin"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AnswerArgs {
    #[arg(
        long = "option",
        value_name = "string",
        default_value = "",
        help = "Chosen option key (must match one of the decision's options if set)"
    )]
    pub option: String,
    #[arg(
        long = "relayed-from",
        value_name = "string",
        default_value = "",
        help = "Relay reference HOST:N pointing to the person's message in this host's message log"
    )]
    pub relayed_from: String,
    #[arg(
        long = "stdin",
        help = "Read text from stdin (for a person answer, stdin must be a terminal; pipes do not count)"
    )]
    pub stdin: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the answer reply as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn answer_def() -> Def {
    leaf!(ANSWER, AnswerArgs, run_answer)
}

pub fn run_answer(ctx: &Ctx, args: &AnswerArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let positional = args.args.get(1);

    let ans = if !args.relayed_from.trim().is_empty() {
        let relayer_reading = match (args.stdin, positional) {
            (true, Some(_)) => {
                anyhow::bail!("give optional relayer text as an argument or --stdin, not both")
            }
            (true, None) => {
                let bytes = ctx.read_stdin().context("reading relayer text from stdin")?;
                let text =
                    String::from_utf8(bytes).context("relayer text on stdin is not valid UTF-8")?;
                (!text.trim().is_empty()).then_some(text)
            }
            (false, Some(text)) => (!text.trim().is_empty()).then(|| text.clone()),
            (false, None) => None,
        };
        let caller_agent = ctx.caller_agent();
        if caller_agent.is_empty() {
            anyhow::bail!(
                "--relayed-from is only for recorded agents relaying a person's message (a person at a terminal answers directly without --relayed-from)"
            );
        }
        let show_reply = call_task_op_as(
            ctx,
            &args.store,
            Some(id),
            &caller_agent,
            TaskAction::DecideShow { id: id.to_string() },
            None,
        )?;
        let TaskReply::DecisionDetail(detail) = show_reply else {
            anyhow::bail!("unexpected decide show reply while verifying relay: {show_reply:?}");
        };
        let verified = verify_relayed_message(
            ctx,
            &caller_agent,
            &args.relayed_from,
            Some(detail.decision.asked_at),
        )?;
        let req = DecisionAnswerRequest {
            id: id.to_string(),
            answer_verbatim: verified.person_body,
            chosen_option: args.option.trim().to_string(),
        };
        let reply = call_task_op_as(
            ctx,
            &args.store,
            Some(id),
            &caller_agent,
            TaskAction::DecideAnswer(req),
            Some(verified.proof),
        )?;
        let TaskReply::DecisionAnswered(mut ans) = reply else {
            anyhow::bail!("unexpected decide answer reply: {reply:?}");
        };
        if let Some(reading) = relayer_reading {
            let note_req = DecisionNoteRequest {
                id: id.to_string(),
                body: format!("relayer's reading: {reading}"),
            };
            call_task_op_as(
                ctx,
                &args.store,
                Some(id),
                &caller_agent,
                TaskAction::DecideNote(note_req),
                None,
            )?;
            ans.decision.note_count += 1;
        }
        ans
    } else {
        match (args.stdin, positional) {
            (true, Some(_)) => {
                anyhow::bail!("give the answer text as an argument or --stdin, not both")
            }
            (false, None) => {
                anyhow::bail!("answer text is required (as an argument or with --stdin)")
            }
            _ => {}
        }
        let proof = resolve_direct_person_proof(ctx)?;
        let answer_verbatim = if args.stdin {
            let bytes = ctx.read_stdin().context("reading answer from stdin")?;
            String::from_utf8(bytes).context("answer on stdin is not valid UTF-8")?
        } else {
            positional.cloned().unwrap_or_default()
        };
        if answer_verbatim.trim().is_empty() {
            anyhow::bail!("decision answer text cannot be empty");
        }
        let req = DecisionAnswerRequest {
            id: id.to_string(),
            answer_verbatim,
            chosen_option: args.option.trim().to_string(),
        };
        let reply = call_task_op(
            ctx,
            &args.store,
            Some(id),
            TaskAction::DecideAnswer(req),
            Some(proof),
        )?;
        let TaskReply::DecisionAnswered(ans) = reply else {
            anyhow::bail!("unexpected decide answer reply: {reply:?}");
        };
        ans
    };

    if args.json {
        return ctx.print_json(&ans);
    }
    let dec = &ans.decision;
    let proof_str = dec
        .proof_kind
        .map(ProofKind::as_str)
        .unwrap_or("none");
    let relay_part = if dec.proof_kind == Some(ProofKind::Relayed) {
        format!(
            ", relayed_from={} ref={}",
            clean_line(&dec.relayed_from_host),
            clean_line(&dec.relayed_msg_ref),
        )
    } else {
        String::new()
    };
    let unblocked_part = if ans.unblocked.is_empty() {
        String::new()
    } else {
        let ids: Vec<String> = ans.unblocked.iter().map(|u| clean_line(u)).collect();
        format!(", unblocked=[{}]", ids.join(", "))
    };
    ctx.write_out(&format!(
        "Answered decision {} (kind={}, needs={}, proof_kind={}, answer_kind={}, by {}{relay_part}{unblocked_part}).\n",
        clean_line(&dec.id),
        dec.kind.as_str(),
        dec.needs.as_str(),
        proof_str,
        dec.answer_kind.as_str(),
        clean_line(&dec.answered_by),
    ))
}

// `agent decide record`

pub const RECORD: Doc = Doc {
    use_line: "record <question> [verbatim]",
    short: "Open and answer a decision in one step from an earlier operator statement",
    long: r#"Record opens and answers a decision in a single transaction, recording that
it was recorded after the fact (for example, a call an operator stated
unprompted by voice before any question was opened).

With `--relayed-from HOST:N`, runs the same message-log checks as `decide
answer` (message exists on this host, addressed to the calling agent, came from
a person with `[from a person on <host>]`, verified origin) except that the
message may predate the question. Relayed `decide record` is allowed only for
kind `design` (higher-impact kinds `install`, `push`, and `delete` require
direct person confirmation at a terminal, or the normal `decide ask` then
`decide answer` flow). The cited person message body is stored as
`answer_verbatim`, its timestamp is recorded on the decision, any optional text
passed by the relayer is stored as a `"relayer's reading"` note, and if the
cited message already backs other decisions their IDs are recorded in a note
and printed in the reply and in `decide show`.

A person running in an interactive terminal may omit `--relayed-from` and pass
the answer text directly (or via `--stdin` on a terminal) with direct `person`
proof for any kind. `--kind` and `--needs` enforce the same store floors as
`decide ask`."#,
    example: r#"  agent decide record "Should tasks stay backend-neutral?" --task hub-t13 --opt "A:Neutral now" --opt "B:Backend-specific" --option A --relayed-from hub:5713
  agent decide record "Ship without migration?" "Yes, clean slate." --kind design"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RecordArgs {
    #[arg(
        long = "task",
        value_name = "string",
        default_value = "",
        help = "Link this decision to a task ID"
    )]
    pub task: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "design",
        help = "Action kind: design, install, push, delete"
    )]
    pub kind: String,
    #[arg(
        long = "needs",
        value_name = "string",
        default_value = "",
        help = "Required trust level: relay or person (must meet the kind's store floor)"
    )]
    pub needs: String,
    #[arg(
        long = "opt",
        value_name = "stringArray",
        action = ArgAction::Append,
        help = "Selectable option as KEY:label (or KEY:label|detail); repeatable"
    )]
    pub opt: Vec<String>,
    #[arg(
        long = "rec",
        value_name = "string",
        default_value = "",
        help = "Recommended option or course of action"
    )]
    pub rec: String,
    #[arg(
        long = "option",
        value_name = "string",
        default_value = "",
        help = "Chosen option key (must match one of --opt if set)"
    )]
    pub option: String,
    #[arg(
        long = "relayed-from",
        value_name = "string",
        default_value = "",
        help = "Relay reference HOST:N pointing to the person's earlier message in this host's message log"
    )]
    pub relayed_from: String,
    #[arg(
        long = "stdin",
        help = "Read text from stdin (for a person answer, stdin must be a terminal; pipes do not count)"
    )]
    pub stdin: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the recorded decision as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn record_def() -> Def {
    leaf!(RECORD, RecordArgs, run_record)
}

pub fn run_record(ctx: &Ctx, args: &RecordArgs) -> anyhow::Result<()> {
    let question = args.args[0].clone();
    let positional = args.args.get(1);
    let kind = DecisionKind::from_str(args.kind.trim())?;
    let needs = if args.needs.trim().is_empty() {
        None
    } else {
        Some(DecisionNeeds::from_str(args.needs.trim())?)
    };
    let mut options = Vec::with_capacity(args.opt.len());
    for raw in &args.opt {
        options.push(parse_decision_option(raw)?);
    }
    let item_id = args.task.trim().to_string();
    let target_id = (!item_id.is_empty()).then(|| item_id.clone());

    let rep = if !args.relayed_from.trim().is_empty() {
        let relayer_reading = match (args.stdin, positional) {
            (true, Some(_)) => {
                anyhow::bail!("give optional relayer text as an argument or --stdin, not both")
            }
            (true, None) => {
                let bytes = ctx.read_stdin().context("reading relayer text from stdin")?;
                let text =
                    String::from_utf8(bytes).context("relayer text on stdin is not valid UTF-8")?;
                (!text.trim().is_empty()).then_some(text)
            }
            (false, Some(text)) => (!text.trim().is_empty()).then(|| text.clone()),
            (false, None) => None,
        };
        let caller_agent = ctx.caller_agent();
        if caller_agent.is_empty() {
            anyhow::bail!(
                "--relayed-from is only for recorded agents relaying a person's message (a person at a terminal records directly without --relayed-from)"
            );
        }
        let verified = verify_relayed_message(ctx, &caller_agent, &args.relayed_from, None)?;
        let relayer_note = relayer_reading
            .map(|r| format!("relayer's reading: {r}"))
            .unwrap_or_default();
        let req = DecisionRecordRequest {
            item_id,
            kind,
            needs,
            question,
            options,
            recommendation: args.rec.clone(),
            answer_verbatim: verified.person_body,
            chosen_option: args.option.trim().to_string(),
            relayer_note,
        };
        let reply = call_task_op_as(
            ctx,
            &args.store,
            target_id.as_deref(),
            &caller_agent,
            TaskAction::DecideRecord(req),
            Some(verified.proof),
        )?;
        let TaskReply::DecisionRecorded(rep) = reply else {
            anyhow::bail!("unexpected decide record reply: {reply:?}");
        };
        rep
    } else {
        match (args.stdin, positional) {
            (true, Some(_)) => {
                anyhow::bail!("give the answer text as an argument or --stdin, not both")
            }
            (false, None) => {
                anyhow::bail!("answer text is required (as an argument or with --stdin)")
            }
            _ => {}
        }
        let proof = resolve_direct_person_proof(ctx)?;
        let answer_verbatim = if args.stdin {
            let bytes = ctx.read_stdin().context("reading answer from stdin")?;
            String::from_utf8(bytes).context("answer on stdin is not valid UTF-8")?
        } else {
            positional.cloned().unwrap_or_default()
        };
        if answer_verbatim.trim().is_empty() {
            anyhow::bail!("decision answer text cannot be empty");
        }
        let req = DecisionRecordRequest {
            item_id,
            kind,
            needs,
            question,
            options,
            recommendation: args.rec.clone(),
            answer_verbatim,
            chosen_option: args.option.trim().to_string(),
            relayer_note: String::new(),
        };
        let reply = call_task_op(
            ctx,
            &args.store,
            target_id.as_deref(),
            TaskAction::DecideRecord(req),
            Some(proof),
        )?;
        let TaskReply::DecisionRecorded(rep) = reply else {
            anyhow::bail!("unexpected decide record reply: {reply:?}");
        };
        rep
    };

    if args.json {
        return ctx.print_json(&rep);
    }
    let dec = &rep.decision;
    let proof_str = dec
        .proof_kind
        .map(ProofKind::as_str)
        .unwrap_or("none");
    let relay_part = if dec.proof_kind == Some(ProofKind::Relayed) {
        format!(
            ", relayed_from={} ref={}",
            clean_line(&dec.relayed_from_host),
            clean_line(&dec.relayed_msg_ref),
        )
    } else {
        String::new()
    };
    let after_fact_part = format_after_fact_tag(dec);
    let shared_part = if rep.shared_msg_decisions.is_empty() {
        String::new()
    } else {
        let cleaned: Vec<String> = rep
            .shared_msg_decisions
            .iter()
            .map(|id| clean_line(id))
            .collect();
        format!("; cited message also backs: {}", cleaned.join(", "))
    };
    ctx.write_out(&format!(
        "Recorded decision {} (kind={}, needs={}, proof_kind={}, answer_kind={}, {after_fact_part}, by {}{relay_part}{shared_part}).\n",
        clean_line(&dec.id),
        dec.kind.as_str(),
        dec.needs.as_str(),
        proof_str,
        dec.answer_kind.as_str(),
        clean_line(&dec.answered_by),
    ))
}

// `agent decide note`

pub const NOTE: Doc = Doc {
    use_line: "note <id> <text>",
    short: "Append a non-closing note to a decision",
    long: "Note appends a row to a decision's notes without closing it (for example, recording a relayed operator reply on a `person`-level decision that still awaits terminal confirmation).",
    example: r#"  agent decide note hub-d2 "Operator replied 'looks good' on phone; awaiting terminal confirmation""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct NoteArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the created note as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn note_def() -> Def {
    leaf!(NOTE, NoteArgs, run_note)
}

pub fn run_note(ctx: &Ctx, args: &NoteArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let req = DecisionNoteRequest {
        id: id.to_string(),
        body: args.args[1].clone(),
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::DecideNote(req), None)?;
    let TaskReply::DecisionNote(note) = reply else {
        anyhow::bail!("unexpected decide note reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&note);
    }
    ctx.write_out(&format!(
        "Added note #{} to decision {} (remains open if unanswered).\n",
        note.id,
        clean_line(&note.decision_id),
    ))
}

// `agent decide list`

pub const LIST: Doc = Doc {
    use_line: "list",
    short: "List decisions (open by default)",
    long: "List prints open decisions by default (pass `--all` to include answered decisions). Always displays `kind`, `needs`, `proof_kind`, `answer_kind`, and relay source when relayed.",
    example: r#"  agent decide list
  agent decide list --all --json
  agent decide list --task hub-t1 --needs person"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(long = "all", help = "Include answered decisions")]
    pub all: bool,
    #[arg(long = "open", help = "Only open decisions (the default)")]
    pub open: bool,
    #[arg(
        long = "task",
        value_name = "string",
        default_value = "",
        help = "Filter by linked task ID"
    )]
    pub task: String,
    #[arg(
        long = "needs",
        value_name = "string",
        default_value = "",
        help = "Filter by required trust level: relay or person"
    )]
    pub needs: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "",
        help = "Filter by action kind: design, install, push, delete"
    )]
    pub kind: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print decisions as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn list_def() -> Def {
    leaf!(LIST, ListArgs, run_list)
}

pub fn run_list(ctx: &Ctx, args: &ListArgs) -> anyhow::Result<()> {
    if args.all && args.open {
        anyhow::bail!("cannot pass both --all and --open");
    }
    let needs = if args.needs.trim().is_empty() {
        None
    } else {
        Some(DecisionNeeds::from_str(args.needs.trim())?)
    };
    let kind = if args.kind.trim().is_empty() {
        None
    } else {
        Some(DecisionKind::from_str(args.kind.trim())?)
    };
    let req = DecisionListRequest {
        all: args.all,
        item_id: args.task.trim().to_string(),
        needs,
        kind,
        ..Default::default()
    };
    let decisions = call_decide_list(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&decisions);
    }
    if decisions.is_empty() {
        return ctx.write_out("No decisions match.\n");
    }
    let mut out = String::new();
    for d in &decisions {
        let _ = writeln!(out, "{}", format_decision_summary_line(d));
    }
    ctx.write_out(&out)
}

// `agent decide show`

pub const SHOW: Doc = Doc {
    use_line: "show <id>",
    short: "Show full provenance and notes for a decision",
    long: "Show prints a decision's question, options, recommendation, trust provenance (`kind`, `needs`, `proof_kind`, `answer_kind`, and relay source), answer text, and notes.",
    example: r#"  agent decide show hub-d1
  agent decide show hub-d1 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print full detail as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

pub fn run_show(ctx: &Ctx, args: &ShowArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::DecideShow { id: id.to_string() },
        None,
    )?;
    let TaskReply::DecisionDetail(detail) = reply else {
        anyhow::bail!("unexpected decide show reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&detail);
    }
    ctx.write_out(&format_decision_detail(&detail))
}

// Formatting helpers (always show kind, needs, proof_kind, answer_kind, and relay source)

fn format_after_fact_tag(d: &Decision) -> String {
    if !d.relayed_msg_at.is_zero() {
        format!(
            "recorded after the fact; message from {}",
            d.relayed_msg_at.format_rfc3339_nano()
        )
    } else {
        "recorded after the fact".to_string()
    }
}

pub(crate) fn format_decision_summary_line(d: &Decision) -> String {
    let proof = d.proof_kind.map(ProofKind::as_str).unwrap_or("-");
    let answer_kind = if d.status == DecisionStatus::Answered {
        d.answer_kind.as_str()
    } else {
        "-"
    };
    let mut meta = format!(
        "status={} kind={} needs={} proof_kind={} answer_kind={}",
        d.status.as_str(),
        d.kind.as_str(),
        d.needs.as_str(),
        proof,
        answer_kind,
    );
    if d.proof_kind == Some(ProofKind::Relayed) {
        let _ = write!(
            meta,
            " relayed_from={} ref={}",
            clean_line(&d.relayed_from_host),
            clean_line(&d.relayed_msg_ref),
        );
    }
    if d.recorded_after_fact {
        let _ = write!(meta, " ({})", format_after_fact_tag(d));
    }
    if !d.item_id.is_empty() {
        let _ = write!(meta, " task={}", clean_line(&d.item_id));
    }
    if d.blocking {
        meta.push_str(" blocking");
    }
    if d.note_count > 0 {
        let _ = write!(meta, " notes={}", d.note_count);
    }
    format!(
        "{} ({meta}): {}",
        clean_line(&d.id),
        clean_line(&d.question),
    )
}

pub(crate) fn format_decision_detail(detail: &DecisionDetail) -> String {
    let d = &detail.decision;
    let proof = d.proof_kind.map(ProofKind::as_str).unwrap_or("none");
    let answer_kind = if d.status == DecisionStatus::Answered {
        d.answer_kind.as_str()
    } else {
        "none"
    };
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} [{}]: {}",
        clean_line(&d.id),
        d.status.as_str(),
        clean_line(&d.question),
    );
    let _ = writeln!(out, "  kind: {}", d.kind.as_str());
    let _ = writeln!(out, "  needs: {}", d.needs.as_str());
    let _ = writeln!(out, "  proof_kind: {proof}");
    let _ = writeln!(out, "  answer_kind: {answer_kind}");
    if d.recorded_after_fact {
        let _ = writeln!(out, "  {}", format_after_fact_tag(d));
    }
    if !d.item_id.is_empty() {
        let block = if d.blocking { " (blocking)" } else { "" };
        let _ = writeln!(out, "  task: {}{block}", clean_line(&d.item_id));
    }
    let _ = writeln!(
        out,
        "  asked: {} by {}",
        d.asked_at.format_rfc3339_nano(),
        clean_line(&d.asked_by),
    );
    if !d.recommendation.is_empty() {
        let _ = writeln!(
            out,
            "  recommendation: {}",
            clean_line(&d.recommendation)
        );
    }
    if !d.options.is_empty() {
        out.push_str("  options:\n");
        for opt in &d.options {
            if opt.detail.is_empty() {
                let _ = writeln!(
                    out,
                    "    {}: {}",
                    clean_line(&opt.key),
                    clean_line(&opt.label)
                );
            } else {
                let _ = writeln!(
                    out,
                    "    {}: {} — {}",
                    clean_line(&opt.key),
                    clean_line(&opt.label),
                    clean_line(&opt.detail),
                );
            }
        }
    }
    if d.status == DecisionStatus::Answered {
        let _ = writeln!(
            out,
            "  answered: {} by {} (host {})",
            d.answered_at.format_rfc3339_nano(),
            clean_line(&d.answered_by),
            clean_line(&d.answered_host),
        );
        if !d.chosen_option.is_empty() {
            let _ = writeln!(out, "  chosen_option: {}", clean_line(&d.chosen_option));
        }
        if d.proof_kind == Some(ProofKind::Relayed) {
            let _ = writeln!(
                out,
                "  relayed_from: {} (ref {})",
                clean_line(&d.relayed_from_host),
                clean_line(&d.relayed_msg_ref),
            );
        }
        if !detail.shared_msg_decisions.is_empty() {
            let cleaned: Vec<String> = detail
                .shared_msg_decisions
                .iter()
                .map(|id| clean_line(id))
                .collect();
            let _ = writeln!(out, "  cited message also backs: {}", cleaned.join(", "));
        }
        let summary_tag = if d.answer_kind == AnswerKind::Summary {
            " (summary)"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "  answer{summary_tag}: {}",
            clean_inline_multiline(&d.answer_verbatim, "    ")
        );
    }
    if !detail.notes.is_empty() {
        let suffix = if d.status == DecisionStatus::Open {
            format!(" (non-closing — still awaiting {} confirmation)", d.needs.as_str())
        } else {
            String::new()
        };
        let _ = writeln!(out, "\nNotes{suffix}:");
        for n in &detail.notes {
            let _ = writeln!(
                out,
                "  #{} {} {} ({}): {}",
                n.id,
                n.created_at.format_rfc3339_nano(),
                clean_line(&n.author),
                clean_line(&n.host),
                clean_inline_multiline(&n.body, "    "),
            );
        }
    }
    out
}
