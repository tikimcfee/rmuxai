//! Own-store transcript ownership indexing (`OwnStoreIndex`), bounded LRU
//! `continued_in` caching, and cycle-guarded backward/forward ownership walks
//! (`OwnershipWalker`, `find_own_store_owner`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

use agent_base::gostd::filepath;
use agent_discovery::{self as discovery, Agent as DiscoveryAgent, Index, Session};

use super::super::root::Ctx;
use super::resolve::{live_for, session_at};

/// Canonical path key matching `agent-discovery`'s `canonical(path)` so paths
/// can be indexed in O(1) hash maps instead of repeated `same_path` `stat` pairs.
pub(super) fn canonical_path_key(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    filepath::eval_symlinks(path).unwrap_or_else(|_| filepath::clean(path))
}

pub(super) fn session_canon_key(s: &Session) -> String {
    if !s.key.is_empty() {
        return s.key.clone();
    }
    canonical_path_key(&s.path)
}

/// Precomputed O(1) lookup map from canonical transcript/history paths to their
/// owning agent in THIS host's own store (`own_dir`), built once per request (M1).
pub(super) struct OwnStoreIndex {
    clean_own_dir: String,
    canon_own_dir: String,
    /// Canonical transcript/history path -> owning agent name in THIS host's store.
    owner_by_path: HashMap<String, String>,
    /// Deterministic unique `(canon_path, owner)` entries mirroring `owner_by_path`,
    /// used to walk forward `continued_in` chains from own-store roots on
    /// `session_id`-only reads without touching personal/unowned stubs.
    owned_paths: Vec<(String, String)>,
    /// Live own-store agents with a recorded `session_id` but no `transcript`
    /// path yet: `(harness, session_id, owner)`.
    owned_session_ids: Vec<(String, String, String)>,
    /// Canonical transcript/history paths grouped per own-store agent (for targeted
    /// single-agent `continued_in` lookups when `agent` is explicitly supplied).
    paths_by_agent: HashMap<String, Vec<String>>,
    /// Canonical transcript/history paths owned by OTHER binaries' stores, so
    /// unresolved stubs in `Index` (whose `workgroup` is only filled on
    /// `resolve`) still enforce cross-store boundaries in O(1).
    other_store_paths: HashSet<String>,
    /// Live other-store agents with a recorded `session_id` but no `transcript`
    /// path yet: `(harness, session_id)`.
    other_store_session_ids: HashSet<(String, String)>,
}

impl OwnStoreIndex {
    pub(super) fn build(own_dir: &str, agents: &[DiscoveryAgent]) -> Self {
        let clean_own_dir = filepath::clean(own_dir);
        let canon_own_dir = canonical_path_key(own_dir);
        let mut owner_by_path: HashMap<String, String> = HashMap::new();
        let mut path_order: Vec<String> = Vec::new();
        let mut owned_session_ids: Vec<(String, String, String)> = Vec::new();
        let mut paths_by_agent: HashMap<String, Vec<String>> = HashMap::new();
        let mut other_store_paths: HashSet<String> = HashSet::new();
        let mut other_store_session_ids: HashSet<(String, String)> = HashSet::new();
        let mut canon_cache: HashMap<String, String> = HashMap::new();
        let mut store_match_cache: HashMap<String, bool> = HashMap::new();

        for a in agents {
            let store_clean = filepath::clean(&a.store);
            let is_own = *store_match_cache
                .entry(store_clean.clone())
                .or_insert_with(|| {
                    store_clean == clean_own_dir || canonical_path_key(&a.store) == canon_own_dir
                });
            let mut resolve_key = |raw: &str| -> Option<String> {
                if raw.is_empty() {
                    return None;
                }
                let cleaned = filepath::clean(raw);
                if let Some(k) = canon_cache.get(&cleaned) {
                    return Some(k.clone());
                }
                let k = canonical_path_key(&cleaned);
                canon_cache.insert(cleaned, k.clone());
                Some(k)
            };
            if !is_own {
                if a.live && a.transcript.is_empty() && !a.session_id.is_empty() {
                    other_store_session_ids.insert((a.backend.clone(), a.session_id.clone()));
                }
                for h in &a.history {
                    if let Some(k) = resolve_key(h) {
                        other_store_paths.insert(k);
                    }
                }
                if let Some(k) = resolve_key(&a.transcript) {
                    other_store_paths.insert(k);
                }
                continue;
            }
            if a.live && a.transcript.is_empty() && !a.session_id.is_empty() {
                owned_session_ids.push((a.backend.clone(), a.session_id.clone(), a.name.clone()));
            }
            let agent_paths = paths_by_agent
                .entry(a.name.to_ascii_lowercase())
                .or_default();
            for h in &a.history {
                if let Some(k) = resolve_key(h) {
                    if !owner_by_path.contains_key(&k) {
                        owner_by_path.insert(k.clone(), a.name.clone());
                        path_order.push(k.clone());
                    }
                    if !agent_paths.contains(&k) {
                        agent_paths.push(k);
                    }
                }
            }
            if let Some(k) = resolve_key(&a.transcript) {
                // Current transcript takes precedence over older history entries.
                if owner_by_path.insert(k.clone(), a.name.clone()).is_none() {
                    path_order.push(k.clone());
                }
                if !agent_paths.contains(&k) {
                    agent_paths.push(k);
                }
            }
        }
        let owned_paths = path_order
            .into_iter()
            .filter_map(|k| owner_by_path.get(&k).cloned().map(|o| (k, o)))
            .collect();
        Self {
            clean_own_dir,
            canon_own_dir,
            owner_by_path,
            owned_paths,
            owned_session_ids,
            paths_by_agent,
            other_store_paths,
            other_store_session_ids,
        }
    }

    fn is_own_store(&self, store: &str) -> bool {
        if store.is_empty() {
            return false;
        }
        let cleaned = filepath::clean(store);
        cleaned == self.clean_own_dir || canonical_path_key(&cleaned) == self.canon_own_dir
    }

    fn is_other_store_session(&self, s: &Session) -> bool {
        if s.workgroup
            .as_ref()
            .is_some_and(|w| !w.store.is_empty() && !self.is_own_store(&w.store))
        {
            return true;
        }
        if !s.path.is_empty() && self.other_store_paths.contains(&session_canon_key(s)) {
            return true;
        }
        s.parent_session.is_none()
            && !s.session_id.is_empty()
            && self
                .other_store_session_ids
                .contains(&(s.harness.clone(), s.session_id.clone()))
    }

    pub(super) fn contains_path(&self, path: &str) -> bool {
        !path.is_empty() && self.owner_by_path.contains_key(&canonical_path_key(path))
    }

    fn owner_for_session(&self, s: &Session) -> Option<String> {
        if let Some(w) = &s.workgroup
            && self.is_own_store(&w.store)
        {
            return Some(w.name.clone());
        }
        if !s.path.is_empty() {
            let key = session_canon_key(s);
            if let Some(owner) = self.owner_by_path.get(&key) {
                return Some(owner.clone());
            }
        }
        None
    }
}

const MAX_CONTINUED_IN_CACHE: usize = 4096;
const MAX_FORWARD_CONTINUATION_DEPTH: usize = 24;
const MAX_FORWARD_CONTINUATION_STEPS: usize = 256;

#[derive(Debug, Clone)]
pub(super) struct ContinuedInEntry {
    pub(super) size: i64,
    pub(super) mtime_nanos: i64,
    pub(super) continued_in: String,
    pub(super) last_used: u64,
}

static CONTINUED_IN_CLOCK: AtomicU64 = AtomicU64::new(1);

fn next_continued_in_tick() -> u64 {
    CONTINUED_IN_CLOCK.fetch_add(1, Ordering::Relaxed)
}

/// Bounded process-local cache mapping canonical transcript path to
/// `(size, mtime_nanos, continued_in)` so repeated `session_id`-only reads of
/// personal/unowned Claude sessions do not re-open own-store Claude files on
/// every page. Evicts the least-recently-used half when full rather than
/// clearing wholesale.
static CONTINUED_IN_CACHE: LazyLock<Mutex<HashMap<String, ContinuedInEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) fn insert_continued_in_cache(
    map: &mut HashMap<String, ContinuedInEntry>,
    cap: usize,
    key: String,
    entry: ContinuedInEntry,
) {
    if map.len() >= cap && !map.contains_key(&key) {
        let mut ages: Vec<u64> = map.values().map(|e| e.last_used).collect();
        ages.sort_unstable();
        let drop_count = (ages.len() / 2).max(1);
        let cutoff = ages[drop_count - 1];
        map.retain(|_, e| e.last_used > cutoff);
        while map.len() >= cap {
            let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            map.remove(&oldest_key);
        }
    }
    map.insert(key, entry);
}

fn lookup_continued_in_cache(canon_key: &str, stub: &Session) -> Option<String> {
    if canon_key.is_empty() || stub.size <= 0 {
        return None;
    }
    let mtime_nanos = stub
        .mtime
        .and_then(|t| i64::try_from(t.as_nanosecond()).ok())?;
    let mut guard = CONTINUED_IN_CACHE.lock().ok()?;
    let entry = guard.get_mut(canon_key)?;
    if entry.size == stub.size && entry.mtime_nanos == mtime_nanos {
        entry.last_used = next_continued_in_tick();
        Some(entry.continued_in.clone())
    } else {
        None
    }
}

fn resolve_and_cache_continued_in(
    index: &mut Index,
    stub: &Session,
    canon_key: &str,
    live: &discovery::Live,
) -> String {
    let resolved = index.resolve(std::slice::from_ref(stub), live);
    let cur = if !stub.path.is_empty()
        && let Some(i) = session_at(&resolved, &stub.path)
    {
        resolved[i].clone()
    } else {
        resolved
            .into_iter()
            .find(|s| s.harness == stub.harness && s.session_id == stub.session_id)
            .unwrap_or_else(|| stub.clone())
    };
    let cid = cur.continued_in;
    if !canon_key.is_empty()
        && stub.size > 0
        && let Some(mtime_nanos) = stub
            .mtime
            .and_then(|t| i64::try_from(t.as_nanosecond()).ok())
        && let Ok(mut guard) = CONTINUED_IN_CACHE.lock()
    {
        insert_continued_in_cache(
            &mut guard,
            MAX_CONTINUED_IN_CACHE,
            canon_key.to_string(),
            ContinuedInEntry {
                size: stub.size,
                mtime_nanos,
                continued_in: cid.clone(),
                last_used: next_continued_in_tick(),
            },
        );
    }
    cid
}

/// Reports whether `session_id` has a top-level stub explicitly claimed by
/// another binary's store (and not by this host's own store). Forward and
/// outgoing ownership walks stop at these boundaries so continuations or
/// subagents past another store's session are never attributed to our store.
fn id_owned_by_other_store(
    own_index: &OwnStoreIndex,
    index: &Index,
    harness: &str,
    session_id: &str,
) -> bool {
    if own_index
        .other_store_session_ids
        .contains(&(harness.to_string(), session_id.to_string()))
    {
        return true;
    }
    index.get_all_by_id(harness, session_id).into_iter().any(|s| {
        s.parent_session.is_none()
            && own_index.owner_for_session(s).is_none()
            && own_index.is_other_store_session(s)
    })
}

/// Stateful helper that walks backward (`parent_session` / `continued_in`) and
/// forward (`continued_in` from own-store roots) ownership edges within
/// [`OwnStoreIndex`] without crossing foreign store boundaries.
struct OwnershipWalker<'a> {
    own_index: &'a OwnStoreIndex,
    index: &'a mut Index,
    harness: &'a str,
    live: discovery::Live,
}

impl OwnershipWalker<'_> {
    /// Walks outgoing `continued_in` and `parent_session` links from `session`,
    /// returning `Some(owner)` on a direct own-store hit or collecting all
    /// reachable IDs that do not cross another store into `target_ids`.
    fn walk_backward_links(
        &mut self,
        queue: &mut VecDeque<String>,
        seen: &mut HashSet<String>,
        target_ids: &mut HashSet<String>,
    ) -> Option<String> {
        let mut steps = 0usize;
        while let Some(cur_id) = queue.pop_front() {
            if steps >= 24 {
                break;
            }
            steps += 1;
            let stubs: Vec<Session> = self
                .index
                .get_all_by_id(self.harness, &cur_id)
                .into_iter()
                .cloned()
                .collect();
            if stubs.is_empty() {
                // Missing parent/continuation transcript on disk: attribute if
                // a live own-store agent claims `cur_id`, block if another store
                // claims it, otherwise keep `cur_id` in `target_ids` so a forward
                // `continued_in` walk from an own-store root can still match a
                // subagent whose parent transcript was deleted.
                if let Some((_, _, owner)) = self
                    .own_index
                    .owned_session_ids
                    .iter()
                    .find(|(h, sid, _)| h == self.harness && sid == &cur_id)
                {
                    return Some(owner.clone());
                }
                if !self
                    .own_index
                    .other_store_session_ids
                    .contains(&(self.harness.to_string(), cur_id.clone()))
                {
                    target_ids.insert(cur_id);
                }
                continue;
            }
            let mut crosses_other_store = false;
            let mut next_links: Vec<String> = Vec::new();
            for stub in &stubs {
                if let Some(owner) = self.own_index.owner_for_session(stub) {
                    return Some(owner);
                }
                if self.own_index.is_other_store_session(stub) {
                    crosses_other_store = true;
                    continue;
                }
                let resolved = self.index.resolve(std::slice::from_ref(stub), &self.live);
                let next = if !stub.path.is_empty()
                    && let Some(i) = session_at(&resolved, &stub.path)
                {
                    resolved[i].clone()
                } else {
                    resolved
                        .into_iter()
                        .find(|s| s.harness == stub.harness && s.session_id == cur_id)
                        .unwrap_or_else(|| stub.clone())
                };
                if let Some(owner) = self.own_index.owner_for_session(&next) {
                    return Some(owner);
                }
                if self.own_index.is_other_store_session(&next) {
                    crosses_other_store = true;
                    continue;
                }
                if !next.continued_in.is_empty() {
                    next_links.push(next.continued_in);
                }
                if let Some(ps) = next.parent_session
                    && !ps.session_id.is_empty()
                {
                    next_links.push(ps.session_id);
                }
            }
            if !crosses_other_store {
                target_ids.insert(cur_id);
                for link in next_links {
                    if seen.insert(link.clone()) {
                        queue.push_back(link);
                    }
                }
            }
        }
        None
    }

    /// Walks forward `continued_in` chains from own-store Claude roots via O(1)
    /// `Index::get_by_canonical_key` / `Index::get_all_by_id` and
    /// `(size, mtime)`-validated `CONTINUED_IN_CACHE` — never touching unrelated
    /// personal stubs or crossing another store.
    fn walk_forward_continuations(
        &mut self,
        hint: Option<&str>,
        hint_paths: Option<&Vec<String>>,
        target_ids: &HashSet<String>,
    ) -> Option<String> {
        let mut fwd_seen: HashSet<String> = HashSet::new();
        let mut fwd_queue: VecDeque<(String, String, usize)> = VecDeque::new();

        // Pre-seed every own-store root session id so agent A's older chain never
        // steals continuations past a session already directly owned by agent B
        // (for both explicit `hint_agent` and `session_id`-only reads).
        for (key, _) in &self.own_index.owned_paths {
            if let Some(stub) = self.index.get_by_canonical_key(key)
                && stub.harness == self.harness
                && stub.parent_session.is_none()
                && !stub.session_id.is_empty()
            {
                fwd_seen.insert(stub.session_id.clone());
            }
        }
        for (h, sid, _) in &self.own_index.owned_session_ids {
            if h == self.harness && !sid.is_empty() {
                fwd_seen.insert(sid.clone());
            }
        }

        let harness = self.harness;
        let own_index = self.own_index;
        let live = &self.live;
        let mut visit_root = |index: &mut Index,
                              lookup: &dyn Fn(&Index) -> Option<&Session>,
                              canon_key: Option<&str>,
                              owner: &str|
         -> Option<String> {
            let (key_owned, cached_or_stub) = {
                let stub = lookup(index)?;
                if stub.harness != harness || stub.parent_session.is_some() {
                    return None;
                }
                let key = match canon_key {
                    Some(k) if !k.is_empty() => k.to_string(),
                    _ => session_canon_key(stub),
                };
                let res = if !stub.continued_in.is_empty() {
                    Ok(stub.continued_in.clone())
                } else if let Some(cached) = lookup_continued_in_cache(&key, stub) {
                    Ok(cached)
                } else {
                    Err(stub.clone())
                };
                (key, res)
            };
            let next_id = match cached_or_stub {
                Ok(cid) => cid,
                Err(stub) => resolve_and_cache_continued_in(index, &stub, &key_owned, live),
            };
            if !next_id.is_empty() {
                // Stop the forward chain at any stub claimed by another store.
                if id_owned_by_other_store(own_index, index, harness, &next_id) {
                    return None;
                }
                if target_ids.contains(&next_id) {
                    return Some(owner.to_string());
                }
                if fwd_seen.insert(next_id.clone()) {
                    fwd_queue.push_back((next_id, owner.to_string(), 1));
                }
            }
            None
        };

        if let Some(want_agent) = hint {
            if let Some(agent_keys) = hint_paths {
                for key in agent_keys {
                    if let Some(found) = visit_root(
                        self.index,
                        &|idx| idx.get_by_canonical_key(key),
                        Some(key),
                        want_agent,
                    ) {
                        return Some(found);
                    }
                }
            }
            for (h, sid, owner) in &own_index.owned_session_ids {
                if h == harness
                    && owner.eq_ignore_ascii_case(want_agent)
                    && let Some(found) =
                        visit_root(self.index, &|idx| idx.get_by_id(h, sid), None, owner)
                {
                    return Some(found);
                }
            }
        } else {
            for (key, owner) in &own_index.owned_paths {
                if let Some(found) = visit_root(
                    self.index,
                    &|idx| idx.get_by_canonical_key(key),
                    Some(key),
                    owner,
                ) {
                    return Some(found);
                }
            }
            for (h, sid, owner) in &own_index.owned_session_ids {
                if h == harness
                    && let Some(found) =
                        visit_root(self.index, &|idx| idx.get_by_id(h, sid), None, owner)
                {
                    return Some(found);
                }
            }
        }

        if fwd_queue.is_empty() {
            return None;
        }

        // Multi-hop unrecorded continuation chain (`S1 -> S2 -> S3`) looked up via
        // `Index::get_all_by_id` without cloning unrelated stubs.
        let mut fwd_steps = 0usize;
        while let Some((cur_id, owner, depth)) = fwd_queue.pop_front() {
            if depth >= MAX_FORWARD_CONTINUATION_DEPTH || fwd_steps >= MAX_FORWARD_CONTINUATION_STEPS
            {
                break;
            }
            fwd_steps += 1;
            let stubs: Vec<Session> = self
                .index
                .get_all_by_id(harness, &cur_id)
                .into_iter()
                .cloned()
                .collect();
            for stub in &stubs {
                if stub.parent_session.is_some()
                    || (own_index.owner_for_session(stub).is_none()
                        && own_index.is_other_store_session(stub))
                {
                    continue;
                }
                let key = session_canon_key(stub);
                let next_id = if !stub.continued_in.is_empty() {
                    stub.continued_in.clone()
                } else if let Some(cached) = lookup_continued_in_cache(&key, stub) {
                    cached
                } else {
                    resolve_and_cache_continued_in(self.index, stub, &key, live)
                };
                if !next_id.is_empty() {
                    if id_owned_by_other_store(own_index, self.index, harness, &next_id) {
                        continue;
                    }
                    if target_ids.contains(&next_id) {
                        return Some(owner);
                    }
                    if fwd_seen.insert(next_id.clone()) {
                        fwd_queue.push_back((next_id, owner.clone(), depth + 1));
                    }
                }
            }
        }
        None
    }
}

/// Finds the owning agent name in THIS host's own store (`own_dir`) for `session`
/// or any ancestor/continuation (`parent_session`, `continued_in`, or own-store
/// agent transcript history). Returns `None` for unregistered terminal sessions
/// and for sessions belonging only to another binary's store (used to gate
/// `store_owner`, `allow_provisional`, store-owner-only unwritten waits, and
/// `agent` + `session_id` ownership verification).
///
/// Uses the precomputed O(1) `OwnStoreIndex` map and `Index::get_by_canonical_key`
/// / `Index::get_all_by_id` (never scanning or cloning unrelated personal stubs).
/// Also follows forward `continued_in` links from own-store Claude sessions on
/// both explicit `agent` reads and `session_id`-only reads (`agent == ""`) so an
/// unrecorded continuation (or its subagent) still attributes to its own-store
/// owner, stopping at any stub owned by another store.
pub(super) fn find_own_store_owner(
    ctx: &Ctx,
    own_index: &OwnStoreIndex,
    index: &mut Index,
    session: &Session,
    hint_agent: Option<&str>,
) -> Option<String> {
    if let Some(owner) = own_index.owner_for_session(session) {
        return Some(owner);
    }
    // Never attribute a session explicitly claimed by another store to ours.
    if own_index.is_other_store_session(session) {
        return None;
    }

    // Walk `continued_in` and `parent_session` links (cycle-guarded, bounded) so
    // earlier sessions and subagents descended from an agent in THIS host's store
    // resolve to their own-store owner. `target_ids` holds only IDs reachable
    // without crossing another store's session.
    let mut queue: VecDeque<String> = VecDeque::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut target_ids: HashSet<String> = HashSet::new();
    seen.insert(session.session_id.clone());
    target_ids.insert(session.session_id.clone());
    if !session.continued_in.is_empty() && seen.insert(session.continued_in.clone()) {
        queue.push_back(session.continued_in.clone());
    }
    if let Some(ps) = &session.parent_session
        && !ps.session_id.is_empty()
        && seen.insert(ps.session_id.clone())
    {
        queue.push_back(ps.session_id.clone());
    }

    let hint = hint_agent.filter(|a| !a.is_empty());
    let hint_paths = hint.and_then(|a| own_index.paths_by_agent.get(&a.to_ascii_lowercase()));
    let hint_has_sid = hint.is_some_and(|want| {
        own_index
            .owned_session_ids
            .iter()
            .any(|(h, _, o)| h == &session.harness && o.eq_ignore_ascii_case(want))
    });
    // Only Claude emits `continued-in` records; skip the forward walk entirely
    // for other harnesses or when no candidate own-store roots exist.
    let can_walk_forward = session.harness == discovery::HARNESS_CLAUDE
        && match hint {
            Some(_) => hint_paths.is_some_and(|p| !p.is_empty()) || hint_has_sid,
            None => !own_index.owned_paths.is_empty() || !own_index.owned_session_ids.is_empty(),
        };
    if queue.is_empty() && !can_walk_forward {
        return None;
    }

    let mut walker = OwnershipWalker {
        own_index,
        index,
        harness: &session.harness,
        live: live_for(ctx, &session.harness),
    };
    if !queue.is_empty()
        && let Some(owner) = walker.walk_backward_links(&mut queue, &mut seen, &mut target_ids)
    {
        return Some(owner);
    }
    if !can_walk_forward {
        return None;
    }
    walker.walk_forward_continuations(hint, hint_paths, &target_ids)
}
