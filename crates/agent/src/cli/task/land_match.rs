//! `land-check` Phase 3 (auto-done candidate probing, batch-child promotion,
//! ambiguity checks) and Phase 4 (filtering untracked commits against prior
//! and planned landings).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use agent_base::gostd::strconv::quote;
use agent_bus::{
    LAND_MATCH_BATCH, LAND_MATCH_PATCH_ID, LAND_MATCH_SQUASH_PATCH_ID, TaskAction, TaskItem,
    TaskKind, TaskListRequest, TaskReply, TaskState,
};
use agent_source::{CommitMessage, Source as _};

use crate::cli::task_route::{call_task_list, call_task_op};
use crate::cli::task_source;

use super::land_check::{LandCheckLeft, LandContext, PlannedLanding};
use super::land_exec::commit_resolution;
use super::short_sha;

/// A checked task whose head revision matched the published line directly or
/// via a landed batch parent.
struct MatchedCandidate {
    id: String,
    parent_id: String,
    version: i64,
    revision: String,
    match_kind: &'static str,
    landed_revision: String,
    batch_parent: String,
    matched: Vec<String>,
    target_hosts: Vec<String>,
}

/// An unmatched task with a parent, retained so it can be promoted if its
/// parent landed (in this run or earlier) and contains its head revision.
struct UnmatchedChild {
    left_index: usize,
    id: String,
    version: i64,
    parent_id: String,
    revision: String,
    target_hosts: Vec<String>,
}

/// Phase 3: probes open/active/blocked checked tasks for auto-landing without
/// a trailer, promotes eligible batch children, resolves parent/child patch-id
/// overlap, rejects ambiguous patch-id collisions, and appends planned writes.
pub(super) fn plan_auto_landings(
    land: &LandContext<'_>,
    items: &[TaskItem],
    commits: &[CommitMessage],
    trailer_tasks: &BTreeMap<String, &CommitMessage>,
    versions: &HashMap<String, i64>,
    left: &mut Vec<LandCheckLeft>,
    plan: &mut Vec<PlannedLanding>,
) {
    let mut matched_candidates: Vec<MatchedCandidate> = Vec::new();
    let mut unmatched_children: Vec<UnmatchedChild> = Vec::new();
    let mut patch_cache = task_source::PatchIdCache::default();

    for item in items {
        if item.kind == TaskKind::Report || trailer_tasks.contains_key(&item.id) {
            continue;
        }
        let check = item.check_rev.trim();
        if check.is_empty() {
            continue;
        }
        let detail = match land.show(&item.id) {
            Ok(d) => d,
            Err(e) => {
                left.push(LandCheckLeft {
                    id: item.id.clone(),
                    revision: check.to_string(),
                    reason: format!("{e:#}"),
                });
                continue;
            }
        };
        let item_source = detail.item.source.trim();
        let Some(head) = detail.refs.iter().find(|r| {
            r.is_head && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
        }) else {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: check.to_string(),
                reason: format!("task has no head revision ref for source {:?}", land.source),
            });
            continue;
        };
        let rev = head.revision.clone();
        if !check.eq_ignore_ascii_case(&rev) {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev.clone(),
                reason: format!(
                    "check is stale (passed at {}, head is {}): run the check again with agent run --task {}",
                    short_sha(check, 12),
                    short_sha(&rev, 12),
                    item.id
                ),
            });
            continue;
        }
        let head_url = head.source_url.trim();
        if head_url.is_empty() {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: "head revision ref has no source_url (re-attach from a checkout with a configured remote)".to_string(),
            });
            continue;
        }
        if !land.checkout_url.eq_ignore_ascii_case(head_url) {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: format!(
                    "checkout source URL {} does not match task head ref source URL {}",
                    quote(&land.checkout_url),
                    quote(head_url),
                ),
            });
            continue;
        }
        match task_source::probe_landed_on_line(
            &land.src,
            &rev,
            &land.published_line,
            &mut patch_cache,
        ) {
            Ok(task_source::LandProbeOutcome::Matched {
                match_kind,
                landed_revision,
                matched_commits,
            }) => {
                matched_candidates.push(MatchedCandidate {
                    id: item.id.clone(),
                    parent_id: item.parent_id.trim().to_string(),
                    version: item.version,
                    revision: rev,
                    match_kind,
                    landed_revision,
                    batch_parent: String::new(),
                    matched: matched_commits,
                    target_hosts: item.target_hosts.clone(),
                });
            }
            Ok(task_source::LandProbeOutcome::NotMatched { reason }) => {
                let left_index = left.len();
                let parent_id = item.parent_id.trim().to_string();
                left.push(LandCheckLeft {
                    id: item.id.clone(),
                    revision: rev.clone(),
                    reason,
                });
                if !parent_id.is_empty() {
                    unmatched_children.push(UnmatchedChild {
                        left_index,
                        id: item.id.clone(),
                        version: item.version,
                        parent_id,
                        revision: rev,
                        target_hosts: item.target_hosts.clone(),
                    });
                }
            }
            Err(e) => left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: format!("{e:#}"),
            }),
        }
    }

    promote_batch_children(land, unmatched_children, &mut matched_candidates, left);
    reclassify_parent_child_rewrites(land, &mut matched_candidates);
    append_resolved_candidates(land, matched_candidates, commits, versions, left, plan);
}

/// Batch children land with a parent that landed in this run or before
/// (same source URL), when their head is an ancestor of the parent's head.
fn promote_batch_children(
    land: &LandContext<'_>,
    unmatched_children: Vec<UnmatchedChild>,
    matched_candidates: &mut Vec<MatchedCandidate>,
    left: &mut Vec<LandCheckLeft>,
) {
    if unmatched_children.is_empty() {
        return;
    }
    let mut landed_parents: HashMap<String, (String, String)> = HashMap::new();
    for cand in matched_candidates.iter() {
        let eff = if cand.landed_revision.is_empty() {
            cand.revision.clone()
        } else {
            cand.landed_revision.clone()
        };
        landed_parents.insert(cand.id.clone(), (cand.revision.clone(), eff));
    }
    let mut fetched: HashSet<String> = HashSet::new();
    let mut promoted: HashSet<usize> = HashSet::new();
    for child in unmatched_children {
        if !landed_parents.contains_key(&child.parent_id)
            && fetched.insert(child.parent_id.clone())
            && let Ok(pdetail) = land.show(&child.parent_id)
            && pdetail.item.state == TaskState::Done
            && !pdetail.item.landed_rev.trim().is_empty()
            && pdetail.item.source.eq_ignore_ascii_case(land.source)
            && let Some(phead) = pdetail
                .refs
                .iter()
                .find(|r| r.is_head && r.source.eq_ignore_ascii_case(land.source))
        {
            let p_url = phead.source_url.trim();
            if p_url.is_empty() || land.checkout_url.eq_ignore_ascii_case(p_url) {
                landed_parents.insert(
                    pdetail.item.id.clone(),
                    (phead.revision.clone(), pdetail.item.landed_rev.clone()),
                );
            }
        }
        if let Some((parent_head, parent_landed)) = landed_parents.get(&child.parent_id)
            && !parent_landed.is_empty()
            && land
                .src
                .contains(&child.revision, parent_head)
                .unwrap_or(false)
        {
            promoted.insert(child.left_index);
            matched_candidates.push(MatchedCandidate {
                id: child.id,
                parent_id: child.parent_id.clone(),
                version: child.version,
                revision: child.revision,
                match_kind: LAND_MATCH_BATCH,
                landed_revision: parent_landed.clone(),
                batch_parent: child.parent_id,
                matched: Vec::new(),
                target_hosts: child.target_hosts,
            });
        }
    }
    if !promoted.is_empty() {
        let mut idx = 0usize;
        left.retain(|_| {
            let keep = !promoted.contains(&idx);
            idx += 1;
            keep
        });
    }
}

/// A child that matched the same rewritten revision as its parent lands
/// through the parent, not as an ambiguous patch-id collision.
fn reclassify_parent_child_rewrites(
    land: &LandContext<'_>,
    matched_candidates: &mut [MatchedCandidate],
) {
    let matched_by_id: HashMap<String, (String, String)> = matched_candidates
        .iter()
        .map(|c| {
            let eff = if c.landed_revision.is_empty() {
                c.revision.clone()
            } else {
                c.landed_revision.clone()
            };
            (c.id.clone(), (c.revision.clone(), eff))
        })
        .collect();
    for cand in matched_candidates.iter_mut() {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.parent_id.is_empty()
            && let Some((parent_head, parent_landed)) = matched_by_id.get(&cand.parent_id)
            && !parent_landed.is_empty()
            && cand.landed_revision.eq_ignore_ascii_case(parent_landed)
            && land
                .src
                .contains(&cand.revision, parent_head)
                .unwrap_or(false)
        {
            cand.match_kind = LAND_MATCH_BATCH;
            cand.batch_parent = cand.parent_id.clone();
            cand.landed_revision = parent_landed.clone();
        }
    }
}

/// Filters ambiguous patch-id collisions, orders parents before batch children,
/// and appends planned landing writes.
fn append_resolved_candidates(
    land: &LandContext<'_>,
    mut matched_candidates: Vec<MatchedCandidate>,
    commits: &[CommitMessage],
    versions: &HashMap<String, i64>,
    left: &mut Vec<LandCheckLeft>,
    plan: &mut Vec<PlannedLanding>,
) {
    // Two tasks with distinct heads matching the same rewritten revision:
    // refuse to guess which one landed.
    let mut claims_by_landed: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for cand in &matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.landed_revision.is_empty()
        {
            claims_by_landed
                .entry(cand.landed_revision.to_ascii_lowercase())
                .or_default()
                .push((cand.id.clone(), cand.revision.to_ascii_lowercase()));
        }
    }
    // Parents and direct matches before batch children, so the store sees the
    // parent done when it checks a child's batch landing.
    matched_candidates.sort_by_key(|c| usize::from(c.match_kind == LAND_MATCH_BATCH));
    let mut ambiguous: HashSet<String> = HashSet::new();
    let messages: HashMap<&str, &CommitMessage> =
        commits.iter().map(|c| (c.id.as_str(), c)).collect();
    for cand in matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.landed_revision.is_empty()
            && let Some(claimants) =
                claims_by_landed.get(&cand.landed_revision.to_ascii_lowercase())
        {
            let distinct: BTreeSet<&str> = claimants.iter().map(|(_, r)| r.as_str()).collect();
            if distinct.len() > 1 {
                let ids: Vec<&str> = claimants.iter().map(|(id, _)| id.as_str()).collect();
                ambiguous.insert(cand.id.clone());
                left.push(LandCheckLeft {
                    id: cand.id,
                    revision: cand.revision,
                    reason: format!(
                        "ambiguous patch-id match: published revision {} matches several tasks ({}): record it by hand with agent task update <id> --state done --landed-via {} --resolution \"...\"",
                        short_sha(&cand.landed_revision, 12),
                        ids.join(", "),
                        short_sha(&cand.landed_revision, 12),
                    ),
                });
                continue;
            }
        }
        if cand.match_kind == LAND_MATCH_BATCH && ambiguous.contains(&cand.batch_parent) {
            left.push(LandCheckLeft {
                id: cand.id,
                revision: cand.revision,
                reason: format!(
                    "batch parent {} was left open by an ambiguous patch-id match",
                    cand.batch_parent,
                ),
            });
            continue;
        }
        let landed_rev = if cand.landed_revision.is_empty() {
            cand.revision.clone()
        } else {
            cand.landed_revision.clone()
        };
        let resolution = match messages.get(landed_rev.as_str()) {
            Some(c) => commit_resolution(c),
            None => match land.src.commit_messages(None, &landed_rev, None, 1) {
                Ok(m) if !m.commits.is_empty() => commit_resolution(&m.commits[0]),
                _ => format!("landed {}", short_sha(&landed_rev, 12)),
            },
        };
        plan.push(PlannedLanding {
            id: cand.id.clone(),
            revision: cand.revision.clone(),
            req: land.build_land_request(
                &cand.id,
                Some(versions.get(&cand.id).copied().unwrap_or(cand.version)),
                cand.match_kind,
                &landed_rev,
                resolution,
                &cand.batch_parent,
            ),
            source: land.source.to_string(),
            parent_id: cand.parent_id,
            target_hosts: cand.target_hosts,
            head: cand.revision,
            matched: cand.matched,
        });
    }
}

/// Phase 4: filters out commits claimed by tasks landed before this run
/// (e.g., via `--landed-via`) or by any planned landing in this run.
pub(super) fn filter_untracked_commits<'a>(
    land: &LandContext<'_>,
    commits: &[CommitMessage],
    plan: &[PlannedLanding],
    untracked: Vec<&'a CommitMessage>,
) -> anyhow::Result<Vec<&'a CommitMessage>> {
    let mut landed_before: Vec<(String, String)> = Vec::new();
    if !untracked.is_empty() {
        let scanned: HashSet<String> = commits.iter().map(|c| c.id.to_ascii_lowercase()).collect();
        let done = call_task_list(
            land.ctx,
            land.store,
            TaskListRequest {
                source: land.source.to_string(),
                state: Some(TaskState::Done),
                all: true,
                ..Default::default()
            },
        )?;
        for it in done
            .iter()
            .filter(|it| scanned.contains(&it.landed_rev.to_ascii_lowercase()))
        {
            let head = match call_task_op(
                land.ctx,
                land.store,
                Some(&it.id),
                TaskAction::Show { id: it.id.clone() },
                None,
            )? {
                TaskReply::Detail(d) => d
                    .refs
                    .iter()
                    .find(|r| r.is_head && r.source.eq_ignore_ascii_case(land.source))
                    .map(|r| r.revision.clone())
                    .unwrap_or_default(),
                _ => String::new(),
            };
            landed_before.push((it.landed_rev.clone(), head));
        }
    }
    let claimed = |c: &CommitMessage| -> bool {
        landed_before.iter().any(|(landed_rev, head)| {
            landed_rev.eq_ignore_ascii_case(&c.id)
                || (!head.is_empty() && land.src.contains(&c.id, head).unwrap_or(false))
        }) || plan.iter().any(|p| {
            p.matched.iter().any(|m| m.eq_ignore_ascii_case(&c.id))
                || p.req
                    .land_check
                    .as_ref()
                    .is_some_and(|lc| lc.landed_revision.eq_ignore_ascii_case(&c.id))
                || (!p.head.is_empty() && land.src.contains(&c.id, &p.head).unwrap_or(false))
        })
    };
    Ok(untracked.into_iter().filter(|c| !claimed(c)).collect())
}
