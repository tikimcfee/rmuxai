//! Strict RPC and `stream.sock` transcript target resolution
//! (`resolve_rpc_target`).

use std::collections::HashSet;

use agent_base::gostd::strconv;
use agent_bus::validate_transcript_session_id;
use agent_discovery::{self as discovery, Session};

use super::super::root::Ctx;
use super::super::sessions::workgroup_agents;
use super::open_meta::{
    ResolvedRpcTarget, SessionResolveError, generic_session_not_found,
    verify_session_path_containment_with_index,
};
use super::ownership::{OwnStoreIndex, find_own_store_owner, session_canon_key};
use super::resolve::{live_for, same_path, session_at, session_dirs};

fn split_harness_session_id(raw: &str) -> (Option<&str>, &str) {
    match raw.split_once(':') {
        Some((h, id))
            if matches!(
                h,
                discovery::HARNESS_CLAUDE | discovery::HARNESS_AGY | discovery::HARNESS_KIMI
            ) =>
        {
            (Some(h), id)
        }
        _ => (None, raw),
    }
}

fn session_belongs_to_agent(
    svc: &agent_service::AgentService,
    session: &Session,
    own_store_owner: Option<&str>,
    want_agent: &str,
) -> bool {
    if own_store_owner.is_some_and(|o| o.eq_ignore_ascii_case(want_agent)) {
        return true;
    }
    !session.path.is_empty()
        && svc
            .transcripts(want_agent)
            .iter()
            .any(|t| same_path(&t.path, &session.path))
}

/// Validates and resolves an `OP_TRANSCRIPT` or `stream.sock` target named by
/// `agent`, `session_id`, or both.
///
/// - Agent-only (`session_id.is_empty()`): fast store-only lookup via
///   `svc.transcripts(agent)` (zero directory scans).
/// - Session-id (`!session_id.is_empty()`): strict exact-match lookup in the
///   serving host's session index (`session_dirs` + `workgroup_agents`) for both
///   local callers and linked remote peers, never accepting prefixes or raw
///   paths, refusing ambiguous matches (both across harnesses and within a
///   single harness), enforcing canonical `session_dirs` containment (M1/M2,
///   skipping containment only for paths registered in THIS host's own store),
///   allowing unwritten-file waits only when an own-store owner exists, and
///   returning uniform generic `not_found` / sanitized internal errors remotely
///   (L1/L2).
pub(crate) fn resolve_rpc_target(
    ctx: &Ctx,
    agent: &str,
    session_id: &str,
    allow_unwritten_live: bool,
    is_remote: bool,
) -> Result<ResolvedRpcTarget, SessionResolveError> {
    if agent.is_empty() && session_id.is_empty() {
        return Err(SessionResolveError::BadRequest(
            "transcript request must name an agent or session_id".into(),
        ));
    }
    if !agent.is_empty()
        && let Err(e) = agent_service::validate_agent_name(agent)
    {
        return Err(SessionResolveError::BadRequest(format!("{e:#}")));
    }
    let svc = ctx.service().map_err(SessionResolveError::Internal)?;

    if session_id.is_empty() {
        let refs = svc.transcripts(agent);
        if refs.is_empty() {
            return match svc.agent(agent) {
                Ok(_) => Err(SessionResolveError::NotFound(format!(
                    "agent {agent} has no transcript yet"
                ))),
                Err(e) if e.downcast_ref::<agent_service::AgentNotFoundError>().is_some() => {
                    Err(SessionResolveError::AgentNotFound(e))
                }
                Err(e) => Err(SessionResolveError::Internal(e)),
            };
        }
        let tref = refs.last().expect("non-empty refs");
        return Ok(ResolvedRpcTarget {
            path: tref.path.clone(),
            backend: tref.backend.clone(),
            store_owner: agent.to_string(),
            response_agent: agent.to_string(),
            label: format!("agent {agent}"),
            allow_provisional: true,
            indexed_session: None,
            unwritten: false,
            containment_roots: None,
        });
    }

    if let Err(e) = validate_transcript_session_id(session_id) {
        return Err(SessionResolveError::BadRequest(format!("{e}")));
    }
    let host = ctx.cfg().host.clone();
    let remote_nf = || SessionResolveError::NotFound(generic_session_not_found(session_id, &host));
    let label = format!("session {}", strconv::quote(session_id));
    let (want_harness, inner_id) = split_harness_session_id(session_id);
    if inner_id.is_empty() {
        return Err(SessionResolveError::BadRequest(format!(
            "invalid session_id {}",
            strconv::quote(session_id)
        )));
    }
    let dirs: Vec<discovery::Dir> = session_dirs(ctx)
        .into_iter()
        .filter(|d| want_harness.is_none_or(|h| d.harness == h))
        .collect();
    let agents = workgroup_agents(ctx).map_err(SessionResolveError::Internal)?;
    let own_dir = ctx.data_dir();
    let own_index = OwnStoreIndex::build(&own_dir, &agents);
    let mut index = discovery::new_index(&dirs, &agents);

    // Exact match only (never prefix matching, never raw path lookup).
    // Deduplicate only identical canonical file paths; keep distinct files within
    // the same harness so within-harness collisions are refused rather than
    // silently picking the newest (L6).
    let mut matched: Vec<Session> = Vec::new();
    let mut matched_keys: HashSet<String> = HashSet::new();
    for s in index.sessions() {
        if want_harness.is_some_and(|h| s.harness != h) || s.session_id != inner_id {
            continue;
        }
        if !s.path.is_empty() {
            let key = session_canon_key(&s);
            if !matched_keys.insert(key) {
                continue;
            }
        }
        matched.push(s);
    }
    if matched.is_empty() {
        return Err(remote_nf());
    }
    if matched.len() > 1 {
        let mut harnesses: HashSet<&str> = HashSet::new();
        for s in &matched {
            harnesses.insert(s.harness.as_str());
        }
        if harnesses.len() > 1 {
            return Err(SessionResolveError::BadRequest(format!(
                "session_id {} matches multiple harnesses; qualify as claude:<id>, agy:<id>, or kimi:<id>",
                strconv::quote(session_id)
            )));
        }
        return Err(SessionResolveError::BadRequest(format!(
            "session_id {} matches multiple sessions",
            strconv::quote(session_id)
        )));
    }
    let found = matched.remove(0);

    // Normalize owning agent upfront when caller supplied `agent` too so owner
    // resolution can target only that agent's stubs if needed.
    let norm_agent = if !agent.is_empty() {
        Some(match svc.agent(agent) {
            Ok(a) => a.name,
            Err(_) => svc
                .storage()
                .list_agents()
                .ok()
                .and_then(|all| {
                    all.into_iter()
                        .find(|a| a.name.eq_ignore_ascii_case(agent))
                        .map(|a| a.name)
                })
                .unwrap_or_else(|| agent.to_string()),
        })
    } else {
        None
    };

    // Resolve the matched stub and determine its owner in THIS host's store (used
    // for `store_owner`, `allow_provisional`, store-owner-only unwritten waits,
    // and `agent` + `session_id` ownership verification; linked peers may read
    // any indexed session on the serving host by id).
    let live = live_for(ctx, &found.harness);
    let resolved_list = index.resolve(std::slice::from_ref(&found), &live);
    let session = if !found.path.is_empty()
        && let Some(i) = session_at(&resolved_list, &found.path)
    {
        resolved_list[i].clone()
    } else {
        resolved_list
            .into_iter()
            .find(|s| s.harness == found.harness && s.session_id == found.session_id)
            .unwrap_or(found)
    };
    let own_store_owner =
        find_own_store_owner(ctx, &own_index, &mut index, &session, norm_agent.as_deref());

    // Verify ownership if caller supplied `agent` too.
    if let Some(ref want_agent) = norm_agent
        && !session_belongs_to_agent(svc, &session, own_store_owner.as_deref(), want_agent)
    {
        if is_remote {
            return Err(remote_nf());
        }
        return Err(SessionResolveError::NotFound(format!(
            "session {} does not belong to agent {} on host {host}",
            strconv::quote(session_id),
            strconv::quote(agent),
        )));
    }

    let (store_owner, response_agent) = match own_store_owner {
        Some(owner) => (owner.clone(), owner),
        None => match &session.workgroup {
            Some(w) => (String::new(), w.name.clone()),
            None => (String::new(), String::new()),
        },
    };

    if session.path.is_empty() {
        let can_wait = allow_unwritten_live
            && !store_owner.is_empty()
            && session.status != discovery::STATUS_ENDED
            && session.harness != "shell";
        if can_wait {
            return Ok(ResolvedRpcTarget {
                path: String::new(),
                backend: session.harness.clone(),
                store_owner,
                response_agent,
                label,
                allow_provisional: false,
                indexed_session: Some(session),
                unwritten: true,
                containment_roots: None,
            });
        }
        if is_remote {
            return Err(remote_nf());
        }
        return Err(SessionResolveError::NotFound(format!(
            "{label} has no transcript yet"
        )));
    }

    let (missing, containment_roots) =
        verify_session_path_containment_with_index(&session.path, &dirs, &own_index, &label)?;
    if missing {
        // M1: allow waiting for an unwritten transcript only when a store owner exists.
        let can_wait = allow_unwritten_live
            && !store_owner.is_empty()
            && session.status != discovery::STATUS_ENDED;
        if !can_wait {
            if is_remote {
                return Err(remote_nf());
            }
            return Err(SessionResolveError::NotFound(format!(
                "{label}'s transcript file is not available"
            )));
        }
    }

    let allow_provisional = !store_owner.is_empty()
        && session.parent_session.is_none()
        && svc
            .transcripts(&store_owner)
            .last()
            .is_some_and(|t| same_path(&t.path, &session.path));

    Ok(ResolvedRpcTarget {
        path: session.path.clone(),
        backend: session.harness.clone(),
        store_owner,
        response_agent,
        label,
        allow_provisional,
        indexed_session: Some(session),
        unwritten: missing,
        containment_roots,
    })
}
