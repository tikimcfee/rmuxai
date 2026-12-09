# Fleet Task & Decision Layer — Design Specification

Status: Draft for review (2026-12-04). Scope: `rmuxai` (data, CLI, bus, shared model), `glyph3d-rs` (wall convergence and panels), and deferred phone hooks.
This is the design the implementation follows; phases land in order (section 12), and each phase updates this document where the code settles a detail.
Paths are repo-relative (`rmuxai:…`, `glyph3d-rs:…`, `phone-repo:…`). Examples use generic hostnames (`hub`, `laptop`, `phone`) and actors (`lead@hub`, `worker@laptop`, `person@laptop`). Unverified assumptions are marked `(guess)`.

---

## 1. Problem and Non-Goals

### Problem
Coordination across a multi-host agent fleet currently lives in lead agents' context windows, hand-written summaries, and bus chat history. Surveys across hosts exposed six recurring failure modes:

1. **Re-briefing after compaction or reboot:** who owns what, which branch is reviewed, and what the operator already decided survive only in prose summaries.
2. **Fragmented decisions:** operator calls arrive across multiple relayed messages and must be stitched into one spec by hand; no single query lists open questions and verbatim answers.
3. **Unrouted reports:** urgent findings (such as an overnight thermal abort on a device) sit unnoticed inside one terminal until someone manually inspects it.
4. **Wrong commit hashes:** agents repeatedly report commit SHAs that do not exist or point to the wrong commit, forcing leads to run manual `git` checks.
5. **Bus ack noise:** "standing by" turns and acknowledgements fill message logs because updating work state requires sending chat messages.
6. **Unrecorded cleanup and install state:** no query lists branches that are reviewed and green but unlanded, which commit is installed on each host, or which worktrees, branches, and helpers a landed change left behind.

### Existing Pieces vs. the Gap
`rmuxai` already provides multi-host spawning and roster routing (`rmuxai:crates/agent/src/cli/spawn.rs:114-150`), live status and event streaming (`rmuxai:crates/agent-bus/src/events.rs:152-281`), per-host trackers (`friction` at `rmuxai:crates/agent-store/src/friction.rs:13-53`, `findings` at `rmuxai:crates/agent-store/src/findings.rs:38-66`), mutual-TLS verified caller hosts (`rmuxai:crates/agent-bus/src/zconfig.rs:9-26`), structured job records (`rmuxai:crates/agent-store/src/jobs.rs:20-45`), and hub-served cross-host indexing (`rmuxai:crates/agent/src/cli/index_remote.rs:63-96`). The missing piece is a shared, structured **work item** and **decision** record.

### Command Naming (Decided 2026-12-04)
Existing `agent task` (`rmuxai:crates/agent/src/cli/task.rs:17-41`) stores reusable prompt snippets for `agent spawn --task <name>` in the legacy SQLite `tasks` table (`rmuxai:crates/agent-store/src/sqlite.rs:132-137`). **Decision:** move that command to **`agent brief`** and **`agent spawn --brief`** (keeping `--task` on `spawn` as a hidden alias for one release, migrating help fixtures, `history.rs`, and docs) as the standalone first commit of Phase 1c, leaving the legacy `tasks` table untouched for backward compatibility. The new fleet task-layer verbs are **`agent task`** (backed by `task_*` tables) and **`agent decide`** (`rmuxai:crates/agent/src/cli/mod.rs`).

### Binding Design Rules and Non-Goals
- **Zero timers or heuristics:** no claim TTLs, idle timeouts, grace periods, or polling loops. Claims release from agent lifecycle/status events; transitions come from recorded facts, never from scraping log lines.
- **Structured state over screens; updating an item replaces status-ack traffic.**
- **Small, CLI-first v1:** v1 delivers the store, bus op, events, CLI verbs, git-checked refs, decision records, and claim liveness.
- **Explicitly dropped from v1:**
  - External DB engines (no Dolt, no Postgres requirement; lives in SQLite `rmuxai.db`).
  - Multi-master sync or CRDT merging across hubs (one writer per store; host-prefixed IDs).
  - Offline local write queues when the store host is down (v1 fails loudly).
  - Phase 2 automatic transitions (`review -> green`, `green -> landed`, `landed -> installed`), brief-on-spawn/revive, wall UI panels (Phase 3–4), and phone UI (deferred).
  - Mandatory ceremony for one-shot errands (tracking is opt-in for multi-step, cross-agent, or human-gated work).

---

## 2. Data Model

### Reuse vs. Do Not Reuse from `friction`
| Pattern in `friction` | Decision | Why |
|---|---|---|
| SQLite inside `rmuxai.db` (WAL, `busy_timeout = 5000ms`, `foreign_keys = 1`, `synchronous = NORMAL`, `rmuxai:crates/agent-store/src/sqlite.rs:75-97`) | **Reuse** | Same single-binary deployment; no separate database daemon; atomic transactions. |
| Additive `CREATE TABLE IF NOT EXISTS` / `add_column` migrations and read-only `has_table` checks (`sqlite.rs:104-213`, `jobs.rs:181-237`) | **Reuse** | Backward-compatible with read-only readers (e.g., `agent export`). |
| `ChangedEvent` on `rmux/<host>/changed` (`contract.rs:255-257, 1589-1606`; `service/friction.rs:185`) | **Reuse** | Already crosses bus links and feeds `agent events --all-kinds` and `manager/core`. |
| Per-host independent boxes + bilateral `friction_links` (`friction_links.rs:14-34`) | **Do NOT reuse** | Shared fleet work must have one authoritative writer per store (hub role via `serves/tasks`), not manually linked per-host duplicates. |
| Bare `INTEGER PRIMARY KEY AUTOINCREMENT` as external ID (`friction.rs:15`) | **Do NOT reuse** | Collides across hubs and breaks on hub migration. |
| 15-minute failed-command auto-attach and fuzzy-duplicate exit 3 (`cli/friction.rs:48-51, 198-215`) | **Do NOT reuse** | Unnecessary friction for explicit work creation. |
| Existing `tasks` table (`sqlite.rs:132-137`) | **Do NOT reuse** | Stays dedicated to `agent brief` / `spawn --brief` (legacy `spawn --task`) for read-only backward compatibility. |

### IDs and Schema Versioning
- **IDs:** `<origin_host>-t<seq>` for tasks (e.g. `hub-t14`) and `<origin_host>-d<seq>` for decisions (e.g. `hub-d7`), allocated atomically inside SQLite from `task_meta`.
  - Hostnames may contain `-` (e.g. `Mac-Studio`), so IDs are parsed from the right (`rsplit_once("-t")` / `rsplit_once("-d")`) and the host prefix is checked with `validate_host` (`rmuxai:crates/agent-bus/src/contract.rs:95-103`).
  - Host-prefixed IDs guarantee collision freedom across multiple hubs without hashes, remain readable in commits and conversation, and survive a hub move unchanged.
  - When exactly one store serves tasks, the CLI accepts shorthand `t14` / `d7` and expands it to canonical `<store_host>-t14` / `<store_host>-d7`; canonical IDs are always stored and printed.
- **Schema versioning, rollback, and install order:** `task_meta` stores `schema_version` (`"2"`), `store_host`, `prefixes` (JSON array of origin-host prefixes held by this store), `next_task_seq`, `next_decision_seq`, and store-host config keys (`checks`, `floors`).
  - `Store::open` atomically migrates v1 stores (`repo`, `branch`, `commit_sha`, `pushed_origin`, `origin_url`, `build_commit`, `branch`/`worktree` artifact kinds) to schema v2 (`source`, `line`, `revision`, `published`, `source_url`, `build_revision`, `line`/`checkout` artifact kinds, `decisions.recorded_after_fact`, `decisions.relayed_msg_at`) inside a `BEGIN IMMEDIATE` transaction (reading `schema_version` and column metadata after taking the write lock so concurrent openers serialize cleanly). Historical `task_notes.meta` JSON keys written before v2 (such as `default_ref`/`default_tip_sha`) are left intact as immutable history; new notes emit neutral keys.
  - **Additive capabilities (`TaskStoreInfo.features`):** additive tables such as `practice_proposals` and `practice_proposal_notes` (served over `OP_TASKS` via `TaskAction::PracticeProposalCreate`, `PracticeProposalList`, `PracticeProposalShow`, and `PracticeProposalAnswer`) keep `schema_version` at `"2"` and are advertised via `TaskStoreInfo.features` (e.g. `"practice_proposals"`), so rolling back the store host to an earlier v2 binary never breaks `agent task` writes.
  - **Rollback compatibility:** the `(source, state)` index keeps its historical name `idx_task_items_repo` so an older v1 binary rolling back onto a v2 database still passes `Store::open` cleanly. After a rollback to v1, an old binary runs everything except task commands (agents, messages, state, friction all work normally); task writes are refused by `schema_version` and task reads fail loudly. An unparsable `schema_version` also leaves `Store::open` working for non-task commands while task commands refuse loudly.
  - **Store-host-first install order:** upgrade the store host (hub) before leaves. Before sending any remote request that carries v2 neutral fields or additive feature actions (such as `PracticeProposal*`), the CLI and `control.sock` handlers query the store's `info` once and refuse if `schema_version < 2` or the required feature (e.g. `"practice_proposals"`) is missing from `TaskStoreInfo.features`, so newer fields/actions are never silently dropped or fail with raw decode errors.
  - `task import` accepts both v1 and v2 JSONL snapshots; `task export` always emits v2 neutral names.

### SQLite Tables (`rmuxai:crates/agent-store/src/task_items.rs`)

```sql
CREATE TABLE IF NOT EXISTS task_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
); -- keys: schema_version ('2'), store_host, prefixes (JSON array), next_task_seq, next_decision_seq, checks, floors

CREATE TABLE IF NOT EXISTS task_items (
    id                  TEXT PRIMARY KEY,              -- '<origin_host>-t<seq>'
    title               TEXT NOT NULL,
    body                TEXT NOT NULL DEFAULT '',
    state               TEXT NOT NULL,                 -- open|in_progress|review|green|landed|installed|blocked|done|cancelled
    prev_state          TEXT NOT NULL DEFAULT '',      -- state restored on unblock
    blocked_reason      TEXT NOT NULL DEFAULT '',
    blocked_by_decision INTEGER NOT NULL DEFAULT 0,    -- 1 only when blocked via --decision/--ask (auto-unblocks on answer)
    parent_id           TEXT REFERENCES task_items(id) ON DELETE SET NULL,
    source              TEXT NOT NULL DEFAULT '',      -- canonical source/project name (optional)
    target_hosts        TEXT NOT NULL DEFAULT '[]',    -- JSON array of hosts requiring install (empty = none)
    owner               TEXT NOT NULL DEFAULT '',      -- 'agent@host' or ''
    claim_host          TEXT NOT NULL DEFAULT '',      -- host part of owner
    claim_agent         TEXT NOT NULL DEFAULT '',      -- agent part of owner
    assigned_by         TEXT NOT NULL DEFAULT '',      -- who set owner (create --owner, claim --as, or update --owner)
    claimed_at          TEXT NOT NULL DEFAULT '',
    self_claimed        INTEGER NOT NULL DEFAULT 0,    -- 1 when claimed by the owner itself
    claim_run_id        INTEGER NOT NULL DEFAULT 0,    -- store-host open run id at claim time (0 if remote/none)
    green_revision      TEXT NOT NULL DEFAULT '',      -- revision verified when moving review -> green
    landed_revision     TEXT NOT NULL DEFAULT '',      -- published revision when rewritten (cherry-pick/rebase/squash/--landed-via); empty on direct containment
    priority            INTEGER NOT NULL DEFAULT 2,    -- 0=urgent, 1=high, 2=normal, 3=low
    created_by          TEXT NOT NULL,                 -- vouched 'agent@host' or 'person@host'
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    closed_at           TEXT NOT NULL DEFAULT '',
    version             INTEGER NOT NULL DEFAULT 1     -- CAS optimistic-lock counter
);
CREATE INDEX IF NOT EXISTS idx_task_items_state   ON task_items(state);
CREATE INDEX IF NOT EXISTS idx_task_items_claim   ON task_items(claim_host, claim_agent);
CREATE INDEX IF NOT EXISTS idx_task_items_parent  ON task_items(parent_id);
CREATE INDEX IF NOT EXISTS idx_task_items_source  ON task_items(source, state);

CREATE TABLE IF NOT EXISTS task_deps (
    item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    depends_on TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL,
    PRIMARY KEY (item_id, depends_on),
    CHECK (item_id <> depends_on)
); -- acyclic invariant enforced inside the SQLite transaction before INSERT

CREATE TABLE IF NOT EXISTS task_refs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id     TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    source      TEXT NOT NULL,
    line        TEXT NOT NULL DEFAULT '',
    revision    TEXT NOT NULL,                         -- canonical revision ID, verified via agent-source
    subject     TEXT NOT NULL DEFAULT '',              -- revision first line
    verified_on TEXT NOT NULL,                         -- bus-verified host that verified the revision
    verified_at TEXT NOT NULL,
    published   INTEGER NOT NULL DEFAULT 0,            -- 1 if reachable on a published tracking line when checked
    source_url  TEXT NOT NULL DEFAULT '',              -- normalized remote address
    is_head     INTEGER NOT NULL DEFAULT 1             -- latest ref for (item_id, source)
);
CREATE INDEX IF NOT EXISTS idx_task_refs_item ON task_refs(item_id, is_head);

CREATE TABLE IF NOT EXISTS task_installs (
    item_id        TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    host           TEXT NOT NULL,
    build_revision TEXT NOT NULL,                      -- host running build revision (containment check passed)
    installed_at   TEXT NOT NULL,
    source         TEXT NOT NULL,                      -- fleet_build|version_check|manual
    PRIMARY KEY (item_id, host)
);

CREATE TABLE IF NOT EXISTS task_notes (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    kind       TEXT NOT NULL,                          -- note|transition|claim|release|ref|check|decision
    author     TEXT NOT NULL,
    body       TEXT NOT NULL,
    meta       TEXT NOT NULL DEFAULT '{}',             -- JSON payload (old/new state, job_id, sha256, etc.)
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_notes_item ON task_notes(item_id, id);

CREATE TABLE IF NOT EXISTS task_artifacts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
    kind       TEXT NOT NULL,                          -- checkout|line|agent|job|friction
    host       TEXT NOT NULL,
    ref_value  TEXT NOT NULL,                          -- checkout path, line name, agent@host, job id, id@host
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL,
    cleaned_at TEXT NOT NULL DEFAULT '',
    UNIQUE (item_id, kind, host, ref_value)
);

CREATE TABLE IF NOT EXISTS decisions (
    id                  TEXT PRIMARY KEY,              -- '<origin_host>-d<seq>'
    item_id             TEXT REFERENCES task_items(id) ON DELETE SET NULL,
    kind                TEXT NOT NULL DEFAULT 'design',-- design|install|push|delete (maps to config floor)
    blocking            INTEGER NOT NULL DEFAULT 0,    -- 1 gates work ready/claim; 0 is non-blocking
    question            TEXT NOT NULL,
    question_sha256     TEXT NOT NULL,                 -- hex SHA-256 of canonical question+options
    options             TEXT NOT NULL DEFAULT '[]',    -- JSON [{key, label, detail}]
    recommendation      TEXT NOT NULL DEFAULT '',
    needs               TEXT NOT NULL DEFAULT 'relay', -- relay|person (signed reserved; >= config floor for kind)
    asked_by            TEXT NOT NULL,
    asked_at            TEXT NOT NULL,
    status              TEXT NOT NULL,                 -- open|answered|withdrawn
    answer_verbatim     TEXT NOT NULL DEFAULT '',      -- exact operator words (or historical summary)
    answer_kind         TEXT NOT NULL DEFAULT 'verbatim', -- verbatim (live) | summary (history import only)
    chosen_option       TEXT NOT NULL DEFAULT '',
    answered_by         TEXT NOT NULL DEFAULT '',      -- person@host or relaying agent@host (key label when signed)
    answered_host       TEXT NOT NULL DEFAULT '',      -- verified bus host (or local store host)
    answered_at         TEXT NOT NULL DEFAULT '',
    proof_kind          TEXT NOT NULL DEFAULT '',      -- relayed|cli_unverified_person|ui_direct (signed_presence reserved)
    relayed_from_host   TEXT NOT NULL DEFAULT '',      -- source host of operator input when proof_kind='relayed'
    relayed_msg_ref     TEXT NOT NULL DEFAULT '',      -- message id (e.g. 'hub:412') when relayed
    proof_key_id        TEXT NOT NULL DEFAULT '',      -- reserved for future possession-key signing
    proof_sig           TEXT NOT NULL DEFAULT '',      -- reserved for future possession-key signing
    recorded_after_fact INTEGER NOT NULL DEFAULT 0     -- 1 when opened & answered together via `decide record`
);
CREATE INDEX IF NOT EXISTS idx_decisions_status ON decisions(status);
CREATE INDEX IF NOT EXISTS idx_decisions_item   ON decisions(item_id, blocking);
CREATE INDEX IF NOT EXISTS idx_decisions_needs  ON decisions(status, needs);

CREATE TABLE IF NOT EXISTS decision_notes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    decision_id TEXT NOT NULL REFERENCES decisions(id) ON DELETE CASCADE,
    author      TEXT NOT NULL,
    host        TEXT NOT NULL,                         -- bus-verified host (or local store host)
    body        TEXT NOT NULL,
    created_at  TEXT NOT NULL
); -- non-closing notes (e.g. relayed operator replies on --needs person decisions)
CREATE INDEX IF NOT EXISTS idx_decision_notes_dec ON decision_notes(decision_id, id);
```

*(Note: attaching a new `task_refs` row clears `is_head = 0` on prior rows for `(item_id, source)` and inserts the new `is_head = 1` row in the same SQLite transaction so at most one head exists per `(item_id, source)`.)*

### States, Allowed Transitions, and Computed Views
```
open ──(claim)──► in_progress ──► review ──► green ──► landed ──► installed
  ▲                    │            │          │          │            │
  └──(release/unclaim)─┘            ▼          ▼          ▼            ▼
  (any active state) ◄────────► blocked       done ◄──────┴────────────┘
  (any non-terminal) ─────────► cancelled     (done/cancelled ──(reopen)──► open)
```

Revision refs are **optional**: a task with no revision refs and no `target_hosts` moves by state alone through every state that does not require revision evidence (`open`, `in_progress`, `review`, `blocked`, `done`, `cancelled`, plus person-confirmed `review -> green --no-job`). The three evidence states are defined through the backend-neutral `agent-source` interface:
- **green:** a passing registered check at the task's revision;
- **landed:** the revision is published on the default line;
- **installed:** a host's running build contains the revision.

| From | Allowed To | Gate / Rule |
|---|---|---|
| `open` | `in_progress`, `blocked`, `cancelled` | `open -> in_progress` requires atomic `claim` (unclaimed or pre-assigned to the claiming owner, deps satisfied, no open `blocking = 1` decisions). |
| `in_progress` | `open`, `review`, `blocked`, `done`, `cancelled` | `-> open` clears owner; `-> done` allowed for items with no revision refs or `target_hosts` (research/ops/cleanup) and no open blocking decisions. |
| `review` | `in_progress`, `green`, `blocked`, `done`, `cancelled` | `-> green` requires a passing registered check at the head revision (`agent run --task` / `task check`), or a person at a terminal passing `--no-job --note`; `-> done` allowed for items with no revision refs or `target_hosts` and no open blocking decisions. |
| `green` | `in_progress`, `review` *(on invalidation)*, `landed`, `blocked`, `done`, `cancelled` | `-> landed` requires a verified caller host, a non-empty `land_check.published_line`, and a head revision matching `green_revision` (Section 7); `-> done` allowed only when the task has no revision refs or `target_hosts` and no open blocking decisions. |
| `landed` | `installed`, `done`, `in_progress`, `blocked` | `-> installed` once every host in `target_hosts` has a containment-verified row in `task_installs`; `-> done` if `target_hosts` is empty; `-> blocked` when awaiting an install decision. |
| `installed` | `done` | Terminal for dependencies; optional explicit close after artifact cleanup. |
| `blocked` | `<prev_state>`, `cancelled` | Restores `prev_state` automatically when the last `blocking = 1` decision is answered *if* blocked through a decision (`blocked_by_decision = 1`), or via explicit unblock. Releasing a blocked item whose `prev_state = in_progress` resets `prev_state = open`. |
| `done`, `cancelled` | `open` | Explicit reopen with a note (clears `owner`). |

- **Ready queue (`task ready`):** items with `state = 'open'`, `owner = ''`, zero open `blocking = 1` rows in `decisions` (non-blocking `decide ask --task X` without `--block` does not block claims), and every `depends_on` satisfied: `landed`, `installed` or `done`. A dependency is satisfied once its code is on the default line, before its installs, so stacked work can be claimed while a lead batches installs; `claim` uses the same rule.
- **Computed "Needs operator" view:** derived live from `decisions WHERE status = 'open'` plus (optionally) `task_items WHERE state = 'green'` (awaiting land) or `state = 'landed'` with remaining `target_hosts` — never a manually maintained status flag.

### Surviving a Hub Move or a Second Hub
- **Hub move (`hub1` -> `hub2`):** run `agent task export --json > snapshot.jsonl` on `hub1`, disable the task-store role on `hub1`, run `agent task import snapshot.jsonl` locally on `hub2` (`import` is accepted only when `caller.verified_host == store_host`, accepts both v1 and v2 snapshots, validates IDs/prefixes, `question_sha256`, decision status/proof consistency, single head per `(item, source)`, and refuses `signed`, while adding `"hub1"` to `hub2`'s `task_meta.prefixes`), enable the task-store role on `hub2`, and restart both buses. Existing rows keep their immutable `hub1-t*` / `hub1-d*` IDs; new items on `hub2` allocate `hub2-t1` / `hub2-d1`.
- **Known gap — host rename (`agent bus rename`):** `task_meta.store_host` currently retains the old hostname after a host rename. A follow-up rename hook should update `task_meta.store_host` to the new name and add the new name to `task_meta.prefixes`, while keeping the old prefix in `task_meta.prefixes` so existing IDs continue to route.
- **Routing across one or more stores (no fragile prefix-equals-host assumption):**
  - With **one store** advertising `rmux/*/serves/tasks` (the v1 common case), every read and mutation goes directly to that store regardless of ID prefix (so `hub1-t5` moved onto `hub2` resolves seamlessly).
  - With **multiple stores** (`hub1` and `hub2` both active; one writer per store, no cross-hub merges in v1): each store reports its `task_meta.prefixes` in a cheap `OP_TASKS { action: "info" }` (or `where`) reply. Reads (`list`, `ready`, `decide list`) fan out across all `serves/tasks` hosts (mirroring `index_hosts` in `rmuxai:crates/agent/src/cli/index_remote.rs:66-82`). Mutations query `info` once to find which store holds that ID's prefix (falling back to `where` for an explicit ID) rather than assuming the prefix is still the serving hostname. Creations (`create`, `decide ask`, `decide record`) require `--store <host>` (or a configured default) if >1 store advertises `serves/tasks`.

---

## 3. CLI Verbs

All commands support `--json` (structured stdout, one JSON object or array) and `--store <host>` (optional store selector). Action commands always print a concise confirmation line (never empty stdout, per `rmuxai:docs/DEVELOPMENT.md:61-65`). Legacy flags (`--repo`, `--branch`, `--commit`, `--fetch`) and legacy artifact kinds (`worktree`, `branch`) remain accepted as hidden aliases for one release.

| Command | Purpose & Key Flags |
|---|---|
| `agent task create "<title>"` | Create an `open` item. Flags: `--body`, `--parent <id>`, `--depends <id,...>`, `--source <name>`, `--owner <agent@host>` (records `assigned_by`), `--targets <h1,h2>`, `--priority 0..3`, `--json`. |
| `agent task claim <id>` | Atomic CAS claim (`open -> in_progress`, sets `owner` to caller `agent@host` or `--as` recording `assigned_by`). Fails if already owned, blocked, or deps unsatisfied. |
| `agent task update <id>` | Mutate fields/state and append a `task_notes` row. Flags: `--state`, `--note`, `--source`, `--line`, `--revision <rev>`, `--landed-via <rev>` (with `--state landed --note`, optional `--job <n>`), `--cwd`, `--refresh` (person-only), `--add-dep`, `--rm-dep`, `--add-artifact <kind:value>` (`checkout`, `line`, `agent`, `job`, `friction`), `--owner` / `--release`, `--no-job` (person-only), `--title`, `--json`. |
| `agent task check <id> --job <n>` | Re-send a finished local `agent run` job row as check evidence (e.g. if the store was unreachable when the job finished). |
| `agent task block <id>` | Move to `blocked` (storing `prev_state`). Flags: `--reason "..."`, `--decision <id>`, or inline `--ask "<q>" [--kind design\|install\|push\|delete] [--needs relay\|person] --opt "A:..." --rec "..."` (sets `blocking = 1`). |
| `agent task done <id>` | Mark a no-ref item `done` (from `in_progress`, `review`, or `green`), or close a `landed`/`installed` item after cleanup. Refuses if open blocking decisions or unlanded revision refs exist unless overridden with `--force-reason`. |
| `agent task list` | List items (`--state`, `--owner`, `--source`, `--parent`, `--all`, `--json`). Defaults to non-terminal items. |
| `agent task ready` | Ready queue sorted by `(priority ASC, created_at ASC)` (`--source`, `--parent`, `--json`). |
| `agent task show <id>` | Full item detail: metadata, source & check hint (when `review`), revision refs (`published`), deps, children, decisions, notes timeline, installs, and uncleaned artifacts (`--json`). |
| `agent task artifacts <id\|--landed>` | List or mark cleaned (`--mark-cleaned <artifact-id>`) checkouts, lines, agents, jobs, and friction items for cleanup queries (`--source`, `--host`, `--kind`, `--json`). |
| `agent task config` | Inspect (`show`) or update (`checks set <source> <promoted-name> [--pin]`, `checks rm <source>`, `floors set <kind> relay\|person`) the store host's `task_meta` registry. Mutations are store-host-only and not pre-allowed. |
| `agent task export` / `import` | JSONL dump/load of all task tables and decisions (import accepts v1 and v2 snapshots; export emits v2) for hub moves, backups, historical decision seeding (`answer_kind = summary`), and dream-agent reads. |
| `agent decide ask "<question>"` | Open a decision (`--task <id>`, `--kind design\|install\|push\|delete` default `design`, `--needs relay\|person` >= kind's config floor, default `relay` for every kind, `--block` sets `blocking = 1`, repeatable `--opt "KEY:label"`, `--rec "..."`, `--json`). |
| `agent decide set-needs <id> <level>` | Change an open decision's `needs` (`relay\|person`, >= kind floor). Any agent may raise it; lowering requires a person with proof ≥ the current `needs` level. |
| `agent decide answer <id> [verbatim]` | Close an open decision with verbatim operator text (`--option KEY`, `--relayed-from HOST:N`, `--stdin`, `--json`). Enforces `proof_kind >= decision.needs` (Section 5) and auto-unblocks linked tasks. For a person answer, `--stdin` requires a terminal (pipes do not count as a person); for a relay, `answer_verbatim` comes from the cited person message (which must be created at or after `asked_at`) and optional relayer text is stored as a `"relayer's reading"` note. |
| `agent decide record "<question>" [verbatim]` | Open and answer a decision in one transaction (`--task <id>`, `--kind`, `--needs`, `--opt`, `--rec`, `--option`, `--relayed-from HOST:N`, `--stdin`, `--json`), recording `recorded_after_fact = true` for a decision an operator stated before any question existed. Runs every `decide answer` message-log check except the newer-than-question rule; also accepts direct person proof from a terminal. |
| `agent decide note <id> "<text>"` | Append a non-closing `decision_notes` row (e.g. a relayed operator reply on a `--needs person` decision) without closing it (`--json`). |
| `agent decide list` / `show <id>` | List open decisions (`--all`, `--task <id>`, `--needs`, `--kind`, `--json`) or show full provenance. Always prints `kind`, `needs`, `proof_kind`, `answer_kind`, `recorded_after_fact` (when set), and relay source ref when relayed. |

### Examples
```bash
# Lead creates parent epic and child task with dependency
agent task create "Wall phase 4: edges" --source glyph3d-rs --targets laptop --json
# -> {"id":"hub-t12","state":"open","version":1,...}

agent task create "Takeover fix" --parent hub-t12 --source glyph3d-rs --targets laptop --json
# -> {"id":"hub-t13","state":"open","parent_id":"hub-t12",...}

# Worker checks ready queue, claims atomically, attaches verified revision, moves to review
agent task ready --source glyph3d-rs --json
agent task claim hub-t13
agent task update hub-t13 --source glyph3d-rs --line wall-ui-dev --revision 60c8777e \
  --state review --note "Takeover fix ready; isolated test target green"

# Inspect full item state (refs, deps, decisions, notes, artifacts) or list active tasks
agent task list --source glyph3d-rs --json
agent task show hub-t13 --json

# Close a no-ref item (or an installed item after artifact cleanup)
agent task done hub-t14 --note "Pruned 9 merged checkouts and retired 4 agents"

# Lead asks a blocking design decision (default --needs relay)
agent task block hub-t12 --ask "Wall phase 4 scope?" \
  --opt "A:Merged group-frame edges with counts (~0.5d)" \
  --opt "B:Canvas group fold first (~1.5d)" \
  --opt "C:Off-screen edge markers" \
  --rec "A first" --json
# -> {"item_id":"hub-t12","state":"blocked","decision_id":"hub-d4","needs":"relay"}

# High-impact approval uses --kind (default floor is relay; raisable via store config or --needs person)
agent decide ask "Publish rmuxai main and install across fleet?" --task hub-t15 --kind install --needs person --json
# -> {"id":"hub-d5","kind":"install","needs":"person","status":"open",...}

# Operator answers hub-d4 by voice from phone through lead -> lead closes relay-level decision
# (answer_verbatim comes from hub:1842's body; optional relayer text becomes a "relayer's reading" note)
agent decide answer hub-d4 --option A --relayed-from hub:1842 --json
# -> {"id":"hub-d4","status":"answered","kind":"design","needs":"relay","proof_kind":"relayed",
#     "answered_by":"lead@hub","answer_kind":"verbatim","relayed_from_host":"phone",
#     "relayed_msg_ref":"hub:1842","unblocked":["hub-t12"],...}

# Record a decision the operator stated unprompted before any question existed
agent decide record "Keep task layer backend-neutral?" --task hub-t13 \
  --opt "A:Neutral now" --opt "B:Keep backend terms" --option A --relayed-from hub:5713 --json
# -> {"id":"hub-d6","status":"answered","recorded_after_fact":true,"proof_kind":"relayed",...}

# Operator lists remaining open decisions and closes a person-level approval directly in a terminal
agent decide list --open --json
# -> [{"id":"hub-d5","item_id":"hub-t15","kind":"install","needs":"person","status":"open",...}]
agent decide answer hub-d5 "Approved: publish main and install on hub and laptop." --json
# -> {"id":"hub-d5","status":"answered","kind":"install","needs":"person","proof_kind":"cli_unverified_person",...}
```

### Pre-Allowed Agent Commands (`AGENT_SAFE_COMMANDS`) and History Classification
In `rmuxai:crates/agent-service/src/service/instructions.rs:137-205`:
- **Pre-allow:** `task list`, `task ready`, `task show`, `task create`, `task claim`, `task update`, `task check`, `task block`, `task done`, `task artifacts`, `decide list`, `decide show`, `decide ask`, `decide note`, `decide answer`, `decide record` (relays are validated against this host's message log, and the store unconditionally rejects agents on `needs = person`).
- **Never pre-allow:** `decide set-needs` (lowering requires person proof), `task export`, `task import`, `task config`.
- Add read-only verbs (`task list`, `task ready`, `task show`, `decide list`, `decide show`) to `DREAM_READ_COMMANDS` (`instructions.rs`).
- Classify every command in `rmuxai:crates/agent/src/cli/history.rs` (`READS`: `brief get`, `brief list`, `task list`, `task ready`, `task show`, `task artifacts` (read mode), `task config show`, `decide list`, `decide show`; `WRITES`: `brief set`, `brief clear`, and all mutating `task`, `task config`, and `decide` verbs including `decide record`).

---

## 4. Bus Op and Events

### Single Service Write Path and `OP_TASKS = "tasks"`
- **One write path (`rmuxai:crates/agent-service/src/service/tasks.rs`):** mirroring `service/friction.rs`, a single `agent-service` module owns every mutation, caller vouching, claim rule, trust-floor check, and `publish_changed`. Both the local CLI on the store host (passing `local_host` as the verified caller host) and remote bus calls via `run_tasks` go through `service/tasks.rs` — eliminating dual-path drift between local and remote writes.
- **RPC registration:** add `OP_TASKS = "tasks"` to `ALL_OPS` and `DEFAULT_REMOTE_OPS` (`rmuxai:crates/agent-bus/src/contract.rs:58-82`) and wire `run_tasks` in `RPC_OPS` (`rmuxai:crates/agent-bus/src/rpc.rs:173-193`), dispatching on `TaskRequest.action` (matching `OP_FRICTION` at `contract.rs:1363-1413` and `rpc.rs:552-579`).
- **Concurrency and cache interaction:** shares `MAX_IN_FLIGHT = 32` (`rpc.rs:38`). Add `OP_TASKS` to `CACHE_KEEPING_OPS` (`rpc.rs:975-978`) so task reads and mutations do not invalidate `OP_MANAGE`'s 30s session/token `ReplyCache` (`rpc.rs:966-995`) — UIs fetch tasks and decisions directly via `OP_TASKS` on `Changed { what: "tasks"|"decisions" }`.
- **Verified caller enforcement in `run_tasks`:**
  - Every mutating action vouches its actor's `@host` via `vouch` / `vouch_shown` (`rpc.rs:232-275`).
  - Every bus RPC arrives on the verified-caller key `rmux/<host>/rpc/tasks/<caller>` (`serve_rpc` and router ACLs refuse keys without a verified `<caller>` segment, so `Caller` always carries a verified host); as defense in depth, `decide_answer` and `decide_set_needs` (when lowering) unconditionally refuse any in-process call where `TaskCaller.verified_host` is `None` (no bus `Caller` or local store-host caller), across all `--needs` levels (`relay`, `person`, and future `signed`).
- **Saved `remote_ops` compatibility:** hosts whose persisted `bus/settings.json` (`rmuxai:crates/agent/src/cli/bus_identity.rs:206-212`; `bus.rs:378-391`) predates `OP_TASKS` will reject remote `tasks` calls until restarted with `--remote-ops` including `tasks` (since `DEFAULT_REMOTE_OPS` defaults to all ops at `contract.rs:82`, only older saved lists need this). On `NoRespondersError` (`client.rs:106-115`), the CLI hints at `bus/settings.json` and `agent bus restart`.

### Hub Role Discovery (`rmux/<host>/serves/tasks`)
- Mirrors `OP_INDEX` (`rmuxai:crates/agent/src/cli/bus.rs:455-461`; `index_remote.rs:63-96`), with role-gated serving:
  - Persist the store role (`task_store: Option<bool>`) in `bus/settings.json` (`bus_identity.rs:226-234`; default `true` when `--listen` is set, `false` on leaves unless enabled) so `--saved` and systemd units (`agent bus service`) keep it across restarts.
  - Inside `serve_bus`, declare **both** the `OP_TASKS` RPC queryable **and** the liveliness token `subject_serves(&host, OP_TASKS)` (`rmux/<host>/serves/tasks`, `contract.rs:265-270`) together, **only** when `task_store` is enabled and `OP_TASKS` is in `args.remote_ops`. Leaves without the role declare neither, so `--store leaf` gets a clean `NoRespondersError` instead of a "no store" error reply.
  - **Zero Zenoh ACL changes required for discovery:** `alive_of(host)` in `rmuxai:crates/agent-bus/src/zconfig.rs:375-377` already permits `rmux/<host>/serves/*` across hub↔leaf links (`zconfig.rs:477-494, 565-582`).
- **Routing from a host without the store:**
  1. Connect to the local bus (`ctx.bus_connect()`).
  2. Query `nc.alive_now(&subject_serves("*", OP_TASKS), FLEET_TIMEOUT)` (liveliness get).
  3. With one store, send `OP_TASKS` directly; with multiple stores, route mutations via cached/queried `OP_TASKS { action: "info" | "where" }` prefix maps and fan out reads across stores.
- **Hub down or bus unreachable:**
  - **Fail loudly; zero local write queue, zero deferred merge.**
  - On a leaf with no live `rmux/*/serves/tasks` token, `agent task` / `agent decide` exits non-zero explaining that no host currently advertises `serves/tasks`.
  - On the store host itself, if the local bus is down (`ErrNoBus`, `contract.rs:2286-2294`), local calls through `service/tasks.rs` still commit to SQLite (`publish_changed` is best-effort, `service/events.rs:116-127`, and **nothing is replayed** when the bus returns — followers recover strictly by re-reading on `connected` / `alive up`), while `decide answer` still enforces Section 5 trust checks.
- **Named bounded waits/deadlines (zero polling timers):** the only bounded waits in this layer are (1) `nc.alive_now(..., FLEET_TIMEOUT)` (3s liveliness get deadline for unresponsive peers, `client.rs:51`), (2) existing SQLite `busy_timeout = 5000ms` lock wait (`sqlite.rs:84`), and (3) a per-store RPC cap on multi-store fan-out reads when >1 hub exists (matching `OP_INDEX`; unused with one store).

### Bus Events (`agent events --all-kinds`)
- **Why `rmux/<host>/changed`:** Zenoh link ACLs allow only explicit event key patterns (`events_of` in `rmuxai:crates/agent-bus/src/zconfig.rs:361-371`); a `rmux/**` wildcard subscription does **not** cross links (`rmuxai:crates/agent-bus/tests/natsbus/zpolicy.rs:407-416`).
- `rmux/<host>/changed` (`subject_changed`, `contract.rs:255-257`) is already in `events_of` (`zconfig.rs:369`), already subscribed by `subscribe_all_kinds` (`rmuxai:crates/agent-bus/src/events.rs:253`), and already surfaced in `agent events --all-kinds --json` (`rmuxai:crates/agent/src/cli/events.rs:283-286`).
- Add two `ChangedEvent::what` constants beside `CHANGED_FRICTION`, `CHANGED_ROSTER`, `CHANGED_HISTORY` (`contract.rs:1590-1594`) and document them in `agent events` help (`cli/events.rs:29-45`) and `rmuxai:docs/ARCHITECTURE.md` ("Every kind of event"):
  - `CHANGED_TASKS = "tasks"` — published by `service/tasks.rs` after any `task_*` transaction commits.
  - `CHANGED_DECISIONS = "decisions"` — published by `service/tasks.rs` after any `decisions` / `decision_notes` transaction commits.
- Add an optional `#[serde(default, skip_serializing_if = "String::is_empty")] pub id: String` field on `ChangedEvent` (`contract.rs:1598-1606`) carrying the mutated item/decision ID; older decoders ignore unknown fields, while new UIs and phone bridges can fetch or highlight the changed record immediately.
- Reconnect semantics reuse `BusEvent::Connected { reason: "start"|"reconnected"|"dropped" }` and `BusEvent::Alive { host, up }` (`events.rs:154-191`): consumers re-read authoritative state over `OP_TASKS` on any `Connected` or store-host `Alive(up: true)` event, with zero polling. (Fixing known friction `#58` — silent event stream on link drop — directly hardens this path.)

---

## 5. Decisions and Trust

### Why Existing Bus Auth Cannot Tell Person from Agent
1. **Verified caller proves ONLY the host.** Mutual-TLS certificate CNs and Zenoh ACLs (`rmuxai:crates/agent-bus/src/zconfig.rs:9-26, 395-404`) bind a remote call to `rmux/<target>/rpc/<op>/<caller_host>`. In `rpc.rs:232-275`, `vouch` enforces only the `@host` suffix; the sender name (or `user`/`remote` person marker at `rpc.rs:223`) is the caller's self-reported claim (`rmuxai:docs/HOSTS.md:226-233`).
2. **`[from a person on HOST]` is a process and environment check, not authentication.** `mark_sender` (`rmuxai:crates/agent/src/cli/send.rs`) calls `unrecorded_sender()` when `ctx.caller_agent()` is empty: the process walk finds no agent's pane or background session above the sender, and `AGENT_NAME` is unset. `unrecorded_sender` then returns `"a person"` whenever `AI_AGENT` and `CLAUDECODE` are unset. A command under an agent's pane is that agent's whatever its environment or terminal says (friction #88: agy runs commands on a terminal of its own). The walk (`Ctx::caller_walk`) reads termd's panes in the user's own socket directory and the default `agents` namespace whatever `G3D_TERMD_DIR` or `--termd-ns` say, once, without retries (`agent_termd::walk_pane_pids`), matches the process's cgroup to a pane's first on Linux under a systemd user manager (termd keeps each terminal in a cgroup leaf that `setsid` and double forks don't leave), then follows its ancestors. It has three outcomes: an agent, none, or couldn't tell (an error). The person checks (`send --force`, direct `decide answer` and `set-needs`, `--refresh`) all go through `Ctx::is_person`: a terminal on stdin, a walk that finished and found no agent, and none of those variables set. Couldn't tell is never a person, and its messages are tagged `[from an unverified caller on HOST]`, which a relay refuses. This is goodwill, not a sandbox. Known gaps, which go by the environment alone: `systemd-run --user` and `agent run` jobs (their own scope: they leave the cgroup, and only ancestry places them), orphans on macOS or Linux without a systemd user manager (leave the ancestry), commands typed into another namespace's terminal (`agent stage`, `g3d`), which is also why a staged command a person runs counts as theirs, and agents in a namespace only a profile's `RMUXAI_TERMD_NS` names or in a termd under a custom `G3D_TERMD_DIR` (seen only by callers whose config or environment names it too). The walk matches the process's own cgroup (`std::process::id()`; its chain holds parents only) after any Claude Code background session among its ancestors, since such a session's daemon may run in another agent's cgroup. The store the walk reads agent records from is the configured one, which `--backend-config` can point elsewhere, and a process carrying a test's `RMUXAI_TEST_TERMD_DIR` reads only that test's termd. Sending to an older host, which doesn't know the `[from an unverified caller on HOST]` tag, is refused there.
3. **Same-UID threat model:** every agent on a host runs as the operator's Unix UID. A rogue or buggy agent could:
   - invoke `env -u AGENT_NAME -u AI_AGENT -u CLAUDECODE agent ...` from a PTY/detached process;
   - type into a person's terminal using `agent keys` (`contract.rs:716-746`);
   - on the store host itself, invoke `agent` locally (never crossing the bus) or open `rmuxai.db` directly.

### Per-Decision Required Trust Level, Action Floors, and Enforcement ("Operator Said")
In daily fleet operation, the operator answers questions either directly in a terminal/UI or by voice or text from the phone routed through a lead agent (where it arrives as `[from a person on phone]`). **Decision (Q1, 2026-12-04):** proof for now is **"operator said"** — direct terminal/UI input (`person`) or operator voice/text via a lead or the phone (`relayed`, recording the message ref and relayer). There is **no hardware signing** in the current plan.

Every decision carries an action `kind` (`design|install|push|delete`, default `design`) and a required trust level `needs` (`relay < person`, with `signed` reserved for future possession-key work):

- **Store-configured floors per action kind:** the store host's app config (`tasks.floors.{design,install,push,delete}`) defines minimum `needs` floors per `kind` (not chosen by the asker). **The default floor is `relay` for every `kind`** (`design`, `install`, `push`, `delete`), raisable per kind via store config later (for example, raising `install`, `push`, or `delete` to `person`, or to `signed` once possession-key signing exists). Both config loading and `service/tasks.rs` refuse `signed` floors/levels/proofs with `"no signing is configured"` until signing exists, `service/tasks.rs` refuses any `decide ask` whose `--needs` falls below its `kind`'s configured floor, and `decide answer` enforces `max(decision.needs, floor_for(kind))` inside the SQLite write transaction so raising a floor takes effect for open decisions too.
- **Level semantics:**
  - **`relay` (default for every kind):** satisfied either by direct operator input (`cli_unverified_person` / `ui_direct`) or by a lead closing with `agent decide answer <id> [--option KEY] [relayer-reading] --relayed-from HOST:N`. On the relaying host, the CLI reads the decision first and checks its own SQLite message log (`get_message(N)`) that `HOST` is this host, message `N` exists, was received by the calling agent, came from a person (no sender agent record, carrying `[from a person on X]`), and was created at or after the decision's `asked_at`. The CLI sends `relayed_from_host = X` (taken from the stored row rather than the caller), `msg_created_at`, and **the cited message's own body (with its `[from ...]` tag stripped) as `answer_verbatim`**. The relayer still picks `--option`, and any optional text passed by the relayer is stored as a `"relayer's reading"` decision note, not as `answer_verbatim`. Because an operator often answers several decisions in one message, reusing the same `HOST:N` across decisions is allowed. The store verifies `msg_ref` is `HOST:N` matching the caller's bus-verified host, re-checks `msg_created_at >= decision.asked_at`, and records `proof_kind = "relayed"`, **`answered_by` = the vouched relaying `agent@host` (never `"person"`, never taken from the proof)**, `relayed_from_host`, and `relayed_msg_ref`. **Threat boundary:** because the store cannot read another host's SQLite message log, the log check runs on the relayer's host — like Section 7's git checks, it guards against mistakes and lazy relays, not against a hostile host.
  - **`person`:** requires direct operator input via TTY/env-guarded CLI (`cli_unverified_person`; `--stdin` requires a terminal on stdin — a pipe does not count as a person) or a dedicated UI path (`ui_direct`). Relayed attempts are refused loudly.
- **Raising and lowering levels:** any agent or person may **raise** an open decision's `needs` (`agent decide set-needs <id> person`). **Lowering** `needs` (never below the `kind`'s configured floor) is permitted **only by a person supplying proof at ≥ the current `needs` level** (agents can never lower).
- **Where enforcement actually lives:** the decision store alone cannot stop a shell command from running `git push` or `make install` unless that action consults the store. **Enforcement happens at the action** (`agent task land` and install/push/delete recipes that cite a decision ID check `decision.status == "answered"` and `proof_kind >= required_floor`). Until action-side checks are wired, `needs` and `proof_kind` are auditable provenance records, not hard execution gates.
- **After-the-fact recording (`decide record`):** opens and answers a decision in one transaction (`recorded_after_fact = true`) citing an earlier person message (`--relayed-from HOST:N`) or direct terminal `Person` proof. The cited message's timestamp (`relayed_msg_at`) is stored on the decision and displayed everywhere `recorded_after_fact` appears (`recorded after the fact; message from <time>`). Relayed `decide record` is restricted to `kind = design` (`install`, `push`, and `delete` require direct terminal confirmation or the normal `decide ask` → `decide answer` flow). When the cited message already backs other decisions, reuse remains allowed and the other decision IDs are listed in the reply, recorded in a decision note, and shown in `decide show`.
- **Always-visible provenance:** every CLI output (`decide list`, `decide show`, `task show`), JSON reply, and UI panel **always shows `kind`, `needs`, `proof_kind`, and `answer_kind`** (plus `answered_by`, `relayed_from_host`, `relayed_msg_ref`, and any after-the-fact message timestamp / shared decision IDs when `relayed`).

### Honest Statement of What Each Tier Guarantees
| `proof_kind` | Satisfies `--needs` | Mechanism | What it stops | What it does NOT stop |
|---|---|---|---|---|
| `ui_direct` | `relay`, `person` | Submitted only via a wall/phone UI action not exposed as a CLI command | Accidental agent closure and agent relays | Determined same-UID agent poking the UI process or hub SQLite |
| `cli_unverified_person` | `relay`, `person` | Excluded from `AGENT_SAFE_COMMANDS`; requires `stdin_is_terminal()`, empty `caller_agent()`, unset `AGENT_NAME`/`AI_AGENT`/`CLAUDECODE`, and verified bus caller (`Caller { host }`) **or local store-host call** | Accidental closure by well-behaved agents, unprompted tool calls, unverified in-process calls, and relayed answers | Adversarial same-UID process clearing env vars, using a PTY, or writing hub SQLite directly |
| `relayed` | `relay` only | Agent calls `decide answer --relayed-from HOST:N` (verified bus caller or local store host); verifies `msg_created_at >= decision.asked_at`, stores the cited person message's body as `answer_verbatim` (optional relayer text as a `"relayer's reading"` note), and records `answered_by = agent@host` (never `"person"`), source host, and message ref | Silent loss of voice/chat answers, stale-message replays, untracked paraphrasing, closing `person`-tier decisions by relay | A hostile host or same-UID process tampering with its own local SQLite message log |

- **Calls without a verified host (`TaskCaller.verified_host == None`):** unconditionally **refused** in all tiers.
- **Verbatim storage & immutability:** live `decide answer` always stores `answer_kind = 'verbatim'` with exact UTF-8 text (sanitized only at render time); `answer_kind = 'summary'` is allowed only when importing historical pre-task-layer decisions (Section 11) and is visibly tagged `(summary)`. Once `answered`, a decision row is immutable; revising a call opens a new decision citing the old ID.
- **Relays on `person` decisions:** `decide answer --relayed-from` is refused loudly by `service/tasks.rs`. The agent calls `agent decide note <id> "<text>"` to append a row to `decision_notes`, emitting `ChangedEvent { what: "decisions" }` while **leaving `status = 'open'`** (rendered dimmed: "relayed note — still awaiting `person` confirmation").

### Future Work: Phone as a Possession Key (Deferred)
Hardware signing is intentionally omitted from the current plan. If cryptographic proof against same-UID agents is wanted later, the planned path is **using the phone as a possession key** — a private signing key held on the handheld itself (or on a machine unlocked by the phone) signing a canonical payload binding `(decision_id, question_sha256, chosen_option, answer_verbatim, answered_at, nonce)`. Because `decisions` already reserves `proof_key_id`, `proof_sig`, `needs = 'signed'`, and `proof_kind = 'signed_presence'` (and `question_sha256` is computed on every `decide ask`), adding possession-key signing and raising store config floors for sensitive `kind`s later will require no schema migration.

---

## 6. Claims and Liveness

Claims are driven strictly by agent state and bus lifecycle events — **zero timers, zero TTL leases, zero grace periods**.

### Existing Agent Lifecycle Mechanics (Verified in Code)
- `Status` (`rmuxai:crates/agent-base/src/types/status.rs:9-19`): `Unknown`, `Idle`, `Processing`, `Error`, `Waiting`, `Ended`.
- `EndReason` (`status.rs:168-208`):
  - Intentional / permanent end: `quit` (`END_QUIT`), `finished` (`END_FINISHED`), `parent` (`END_PARENT`), `closed` (`END_CLOSED`).
  - Continuation in place: `replaced` (`END_REPLACED` — `/clear`, `resume`, `revive`, `respawn`).
  - Unexpected disappearance: `gone` (`END_GONE` — crash, OOM, `kill -9`, or **reboot**).
- `GoneWatcher` (`rmuxai:crates/agent/src/cli/bus_gone.rs:1-14, 245-255`; `service/gone.rs:30-80`) watches `g3d-termd` (`terminals_follow`) and reconciles missing terminals on bus start (including after a host reboot), emitting `StatusEvent { status: "ended", end_reason: "gone" }`.
- **Critical resume/revive subtlety:** `AgentService::cleanup` (`rmuxai:crates/agent-service/src/service/agent_service.rs:1257-1260`) emits `AGENT_CHANGE_REMOVED`, **and** `AgentService::publish_run_replaced` (`service/events.rs:111-114`, called during `resume`/`revive` at `agent_service.rs:724` and `revive.rs:428`) ALSO emits `AGENT_CHANGE_REMOVED` immediately followed by `AGENT_CHANGE_SPAWNED`.
  - **Required small extension:** add optional `#[serde(default, skip_serializing_if = "String::is_empty")] pub reason: String` to `AgentChangeEvent` (`contract.rs:1549-1559`), set to `"cleanup"` in `cleanup`, `"failed_spawn"` in failed-spawn rollback (`agent_service.rs:431`), and `"replaced"` in `publish_run_replaced`. For older leaf hosts that omit `reason`, the watcher issues one `OP_STATUS` check on that host: if the agent record is absent, release; if present, hold.

### Claim Release Matrix
Applies **only** to items in `state = 'in_progress'` owned by `agent@host`. Items already moved to `review`, `green`, `landed`, `installed`, `blocked`, `done`, or `cancelled` are **never** reverted to `open` when their helper is cleaned up.

**Confirmed release rule:** status events are hints (`rmuxai:docs/HOSTS.md:236-237`), and leads routinely quit their CLI to re-login before being taken over by `agent revive` (`rmuxai:crates/agent/src/cli/revive.rs:41-44`). Therefore claims auto-release **only** on cleanup removal (`removed` with `reason = "cleanup"|"failed_spawn"`) or `end_reason = "parent"` (subagent whose parent ended) — **always confirmed with one `OP_STATUS` check (or local `status_info`) before releasing**, zero timers. On `quit`, `closed`, `finished`, and `gone`, claims **hold** and computed views flag `owner_ended` / `owner_gone`.

| Bus Event Observed for `agent@host` | Claim Action (`in_progress`) | Rationale |
|---|---|---|
| `StatusEvent` with `status` in `idle\|processing\|waiting\|error\|unknown` | **Hold** | Agent is alive (or starting). |
| `StatusEvent` with `status = "ended"`, `end_reason = "parent"` | **Confirm via `OP_STATUS`, then Release** (`state = 'open'`, `owner = ''`) | Subagent's parent ended permanently; status confirmed before release. |
| `StatusEvent` with `status = "ended"`, `end_reason` in `quit\|closed\|finished` | **Hold** (views flag `owner_ended: true`) | A lead quitting to re-login and being revived must not drop its claims mid-relogin. |
| `StatusEvent` with `status = "ended"`, `end_reason = "replaced"` | **Hold** | Same agent continuing via `/clear`, `resume`, or `revive`. |
| `StatusEvent` with `status = "ended"`, `end_reason = "gone"` | **Hold** (views flag `owner_gone: true`) | Reboot leaves every agent `ended (gone)` until `resume --all`. |
| `AgentChangeEvent { change: "removed", reason: "cleanup"\|"failed_spawn" }` | **Confirm via `OP_STATUS` (absent), then Release** | Cleanup is the explicit "this agent is done" signal. |
| `AgentChangeEvent { change: "removed", reason: "replaced" }` | **Hold** | Run replacement during `resume` / `revive`. |
| `BusEvent::Alive { host, up: false }` | **Hold** | Host link dropped; agent state is unknown, not ended. |
| Owner assigned via `--owner`/`--as` that does not exist on `host` | **Hold** (views show unowned / `owner_unresolvable`) | Never auto-released on its own; only explicit cleanup or manual release clears it. |
| Explicit `agent task update <id> --release` or `--owner new@host` | **Release / Reassign** | Manual lead/agent handoff (records `assigned_by`). |

### Claim Watcher Placement and Reconnect Reconciliation
A `ClaimWatcher` runs inside `serve_bus` on any host advertising `rmux/<host>/serves/tasks` (right beside `GoneWatcher` at `rmuxai:crates/agent/src/cli/bus.rs:462-490`), subscribing to `subject_status("*", "*")`, `subject_lifecycle("*", "*")`, and `subject_alive("*")` (all single-chunk wildcards, which cross Zenoh links unlike `**`). On initial start, `Connected(reconnected|dropped)`, or when any host with active `in_progress` claims emits `Alive(up: true)`, `ClaimWatcher` runs one event-triggered `OP_LIST` reconciliation against that host and releases only claims whose owner record was removed or confirmed `ended (parent)`, while holding `gone`, `quit`, `closed`, `finished`, and unresolvable pre-assigned owners.

**Implemented in Phase 1d (`rmuxai:crates/agent/src/cli/bus_claims.rs`):** `AgentChangeEvent.reason` (optional, omitted when empty) carries `"cleanup"`, `"failed_spawn"`, or `"replaced"` (`crates/agent-bus/src/contract.rs`, `crates/agent-service/src/service/{events.rs,agent_service.rs}`); `ClaimWatcher` runs inside `serve_bus` only while `serve_tasks` is enabled (a watcher startup failure logs and lets `serve_bus` continue), blocks on `Subscription::next_msg_ctx` with zero timers/polling, skips store reads on non-releasing events, evaluates every event and reconcile pass through `agent_service::task_claims`, matches owner hosts via `agent_bus::canonical_host` (case-insensitive and across host renames/`aka`), confirms via local `status_info` or remote `OP_STATUS` (bounded by `agent_bus::DEFAULT_RPC_TIMEOUT` and canceled on stop), and releases through `AgentService::tasks` (`TaskCaller::local(store_host, "claim-watcher", None)`) with `expected_version` CAS (`TaskUpdateConflictError`, checking `claimed_at`/`claim_run_id` on retry), a `ctx.is_done()` check right before release, and a release note naming the event and confirmation. Reconcile uses exact recorded claim provenance (zero heuristics) stored in two additive `task_items` columns (`self_claimed` and store-host `claim_run_id`, reset on release and reassignment): an absent owner releases iff local (`claim_run_id != 0` and that run is closed in `runs`) or remote (`self_claimed`). Everything else holds — including remote `--as` owners cleaned up while a link was down (spec unresolvable row, until released by hand). For local owners, explicit `cleanup`/`failed_spawn` events also release when the recorded `claim_run_id` is closed even if a new agent with the same name was already spawned. A failed reconcile `list` clears `host_up` and retries on the next `Alive(up)` or event from that host; `Connected(dropped)` clears all `host_up` entries before reconciling. Note: `end_reason = "parent"` is currently produced only for discovered subagent sessions (`rmuxai:crates/agent-discovery/src/resolve.rs:437`), not managed workgroup agents; the watcher keeps the rule so any `ended (parent)` status event is handled consistently.

---

## 7. Source-Checked Refs (`crates/agent-source`)

Revisions can exist on only one host (an unpublished line), while thin hosts (such as `phone`) hold no local checkouts at all. Therefore verification happens **where the local checkout lives** through the UI-free, backend-neutral `rmuxai:crates/agent-source` crate (`Source` trait + `LocalSource`), never by trusting an unverified revision string.

### Source Interface and Git Backend Safety Boundary
The task layer calls only neutral operations on `agent_source::Source`: `resolve_revision`, `validate_line`, `revision_on_line`, `is_published`, `published_default_line`, `contains`, `remote_url`, `worktree_state`, and person-only `refresh(&PersonOnly)`.

Git is currently the one backend (`GitSource` in `rmuxai:crates/agent-source/src/git.rs`). Every git subprocess passes through one shared builder enforcing:
- strip every inherited `GIT_*` environment variable (`GIT_DIR`, `GIT_WORK_TREE`, `GIT_INDEX_FILE`, `GIT_CONFIG_*`, etc.);
- set `GIT_OPTIONAL_LOCKS=0`, `GIT_TERMINAL_PROMPT=0`, `--no-pager`, `-c core.fsmonitor=false`, `-c core.quotePath=false`, `-c log.showSignature=false`, and `-c diff.external=` (plus `--no-ext-diff`/`--no-textconv` on `diff` and `--no-textconv` on `grep`), neutralising `gpg.program`, `diff.external`, `diff.<driver>.textconv`, `core.pager`/`pager.*`, and `core.fsmonitor` (`core.hooksPath` never fires on read-only plumbing; `core.sshCommand`/`credential.helper` are reachable only via `refresh`);
- pass `--end-of-options` before every user-supplied revision;
- validate line names with `git check-ref-format --branch` (refusing option-like names and rev expressions like `main~5`);
- bound every subprocess with a named wall-clock deadline (`LOCAL_OP_TIMEOUT` = 15s for local probes, `REFRESH_TIMEOUT` = 60s for network refresh) using a waiter thread + `recv_timeout` (no polling) and process-group `SIGKILL` (`killpg`) on timeout without blocking on surviving grandchild pipes;
- read-only local plumbing only — `refresh(&PersonOnly)` (`git fetch origin`) is the only network call and requires a `PersonOnly` capability constructed from an interactive-terminal person check (`--refresh` requires a terminal on stdin and is refused for agents and non-interactive callers);
- explicit documentation of filter-capable read commands (`worktree_state` / `status_porcelain` via `git status --porcelain`, and `hash_file_with_filters` via `git hash-object`), which can invoke locally configured clean filters (`filter.<name>.clean` in local `.git/config`, not tracked source content).

1. **Attaching a revision ref (`task update <id> --source S [--line L] --revision REV`):**
   - Runs **on the caller's host** before calling `OP_TASKS`:
     - Open the local checkout from `--cwd` / current working directory via `agent_source::open`.
     - Resolve `REV` to its canonical revision ID and one-line subject (`Source::resolve_revision`), failing loudly if unknown.
     - If `--line L` is given, validate `L` (`Source::validate_line`) and verify `Source::revision_on_line` (failing loudly if the revision is not on that line).
     - Check `published` without implicit network traffic (`Source::is_published`), plus normalized remote `source_url` (`Source::remote_url`). Optional `--refresh` refreshes remote-tracking refs first for a person at an interactive terminal via `PersonOnly` (requires a terminal on stdin; refused for agents and non-interactive callers).
     - Without `--source`, the source name is the folder name of the repository's primary checkout (`Source::primary_root`: in git, a linked work tree such as `~/dev/proj-wt-fix` names the checkout it was made from, `proj`), else the last path part of `source_url`. When the task's `source` is another name (whether or not it has refs yet), the update is refused, naming both, rather than attaching a ref under the inferred name.
   - Sends `{source, line, revision, subject, published, source_url}` (`source_ref`) over `OP_TASKS`. The store sets `verified_on = ctx.caller().host` (the bus's verified host, or local store host) and flips prior refs for `(item_id, source)` to `is_head = 0` atomically in one transaction.
   - **Threat boundary:** this check guards against **mistakes** (wrong or hallucinated revision IDs), not **malice** — the caller's host runs local verification and the store trusts that verified host's report that its checkout held `revision`.
   - Revision refs are optional on a task; a host without a checkout cannot attach a revision ref, and no `--unchecked` bypass exists.
2. **Checking `landed` (`green -> landed`):**
   - `landed` means the item's `green_revision` is **published on the default line**, checked on any host that has a checkout of `source`:
     - Resolve the published default line and tip (`Source::published_default_line`; in the git backend: `origin/HEAD`, falling back to `origin/main` then `origin/master`).
     - Probe in order through `agent-source`:
       1. Direct ancestry containment (`Source::contains(green_revision, published_tip)` — covers fast-forward merges and true `--no-ff` merge commits; `match_kind = "contained"`).
       2. Per-commit `git patch-id --stable` (`tip..green_revision` non-merge commits against `green_revision..tip` non-merge commits, bounded by `merge-base` and capped at 500 published commits / 200 task commits; multiset-matched so `k` identical-patch task commits require `k` distinct published commits; skipped when `tip..green_revision` contains merge commits; `match_kind = "patch_id"`). Covers cherry-picks, rebases, and rebased `--no-ff` merges.
       3. Cumulative squash `git patch-id --stable` (`diff(merge-base, green_revision)` against `green_revision..tip`; `match_kind = "squash_patch_id"`).
       4. Explicit record (`agent task update <id> --state landed --landed-via <rev> --note "..." [--job ID]`): verifies `<rev>` resolves (after `--refresh`, when given) and is contained in `published_tip` (`match_kind = "explicit"`), for conflict-resolved cherry-picks/squashes, batch squashes, or checkouts lacking the original branch commit.
     - Partial matches never auto-land: the task stays `green` with the matched count and unmatched commits printed.
     - Ambiguous duplicate-patch claims across `green` tasks in one `land-check` run (two distinct `green_revision`s matching the same rewritten published commit) never auto-land and stay `green` asking for `--landed-via`. Note that `git patch-id --stable` ignores whitespace changes (so a whitespace-only edit and its whitespace-only revert share a patch-id).
   - Records `landed_revision` (additive column on `task_items`, empty for direct containment) when the published revision differs from `green_revision`, records a `transition` note with `{checked_on, published_line, published_tip, green_revision, match_kind, landed_revision?, check_job_id?}`, and sets `published = 1` on the head ref.
3. **Checking `installed` (`landed -> installed`):**
   - `installed` means a host's running build **contains** the task's effective landed revision (`landed_revision` when recorded for a rewritten landing, otherwise `green_revision`: `Source::contains(effective_landed_revision, build_revision)`) — **containment, never equality**, because later revisions land on top.
   - `FleetHost` reports `build` (short display ID) plus the additive Phase 2b fields `build_revision` (full 40-hex canonical revision from `agent_buildinfo::full_revision()`) and `local_changes` (`agent_buildinfo::local_changes()`) (`rmuxai:crates/agent-bus/src/contract.rs`, `crates/agent-fleet/src/fleet.rs`, `crates/agent-buildinfo/src/lib.rs`).
   - **Important `buildinfo` details:** `FleetHost.build_revision` is the build of the running `agent bus run` process on that host, so for `rmuxai` **"installed" means the running bus runs it** (matching the install + `agent bus restart` workflow). Clean detached release-checkout builds are valid; a build with `local_changes == true` (or `-dirty`) **never** satisfies `installed`. Older peers that omit `build_revision` decode cleanly as empty and are skipped with an explanation surfaced in `agent task show`.

---

## 8. Phase 2: Automatic Transitions and Brief-on-Spawn

Phase 2 wires event-driven transitions and automatic briefs on top of the store and bus — still with **zero polling and zero log-line parsing**.

### 1. `review -> green` via `agent run` Job Records
- `agent run --task <id> [--dir DIR] <check-script>` is the normal way to move a task from `review` to `green`. Script arguments are refused with `--task`: the registered check runs as promoted with no arguments (and `agent task check <id> --job <n>` also refuses jobs that ran with script arguments).
- **Registered checks & floors in `task_meta` (`agent task config`):** the store host persists its check registry (`task_meta.checks`) and per-kind decision floors (`task_meta.floors`) in SQLite so `agent bus run --saved` reads them live without needing `--backend-config`:
  - `agent task config checks set <source> <promoted-name> [--pin]` registers `<promoted-name>` for `<source>` (`--pin` records the promoted script's current `sha256` from this host's `scripts` table, turning the name claim into a content claim — pinning means every host that runs the check must promote the exact same script content).
  - `agent task config checks rm <source>` removes `<source>`'s registered check.
  - `agent task config floors set <kind> relay|person` sets the minimum decision floor for `<kind>` (`signed` is still refused).
  - `agent task config show` prints the effective registered checks (with any pinned `sha256`) and decision floors; `agent task show <id>` on a `review` task also prints which registered check would turn it green (or how to register one).
  - All `task config` writes are local to the store host only (refused over the bus from remote callers, like `task import`), not pre-allowed in `AGENT_SAFE_COMMANDS`, and classified in `history::WRITES` (`task config show` is a `READ`). The service reads checks and floors from `task_meta`, falling back to `Config.tasks.checks` / `Config.tasks.floors` only when `task_meta` has none. If a task has no source (`item.source`) set or it has no registered check, check-driven `review -> green` is refused with instructions to promote a script (`agent run --promote <file> --as <name>`) and register it with `agent task config checks set`.
- `agent run` writes a structured `jobs` row (`rmuxai:crates/agent-store/src/jobs.rs:20-45`, `crates/agent-fleet/src/run.rs:245-257, 342-344`) capturing `id`, `script`, `sha256`, `cwd`, `started_by`, `host`, `exit_code`, and `not_run`, plus the additive Phase 2a columns (`JOBS_ADDED_COLUMNS`, read-only backward compatible): `source_dir TEXT`, `source TEXT`, `revision TEXT`, `local_changes INTEGER` (`-1` unknown, `0` none, `1` some), `task_item_id TEXT`, and `promoted TEXT` (set from `Resolved.promoted` only when the job ran a promoted script by name after `check_promoted` verified its sha256 against `scripts`; empty for plain paths and pre-2a rows). `agent run --show` prints them when set.
- **Explicit source directory (avoiding `cd`-inside-script mismatches):** helper scripts often live outside the source tree and `cd` into it internally, so sampling at the caller's `cwd` would inspect the wrong source or none. `--dir` defaults to `cwd` **only** when the task has its source (`item.source`) set, has a head revision for that source with a non-empty `source_url`, and `cwd` is inside a source directory whose normalized `source_url` matches (refusing loudly otherwise and telling the caller to pass `--dir`). `agent run` executes the script with `DIR` as its working directory and records both caller `cwd` and `source_dir`.
- **Source sampling (`agent_source::Source::worktree_state`):** samples the work tree's current revision and local changes in `DIR` **both before launching the script and after it exits**, with zero network traffic. `local_changes = 1` if tracked files are modified/staged, untracked non-ignored files exist, hidden index flags mask local edits (in the git backend: `skip-worktree` or `assume-unchanged`), local changes appeared during the run, or the revision moved mid-run. Ignored files are out of reach. As documented in Section 7, the git backend's status check can invoke locally configured clean filters from local `.git/config`; that is acceptable here because the check script itself runs in `DIR` anyway.
- **Green tied to `green_revision` (`task_items.green_revision`):** when `record_job_end` commits for a `--task` job:
  - `agent run` calls `OP_TASKS` (`TaskAction::RecordCheck`, direct on the store host or over the bus elsewhere) with `{item_id, job_id, script, promoted_script, sha256, cwd, source_dir, source, revision, local_changes, exit_code, not_run}`. **The job host is always taken from `caller.verified_host` on the store, never from a field in the request.**
  - `service/tasks.rs` transitions `review -> green` and records `task_items.green_revision` inside one transaction **if and only if**: `item.source` is set, `!not_run && exit_code == Some(0) && local_changes == 0`, the head revision for `item.source` equals `revision`, `!promoted_script.is_empty() && promoted_script == checks[item.source].name` (plus matching `sha256` when pinned), and `item.state == "review"`. A head revision under another source label never satisfies green.
  - Otherwise it records a `check` note in `task_notes` naming `<verified_host>:<job_id>`, the script name, its `sha256`, and the failure reason (including expected vs seen source on mismatch) and leaves state unchanged.
  - Attaching a head revision that differs from `green_revision` (or changing `item.source`) while a task is `green` moves it back to `review` and clears `green_revision` in the same transaction with a note; while `blocked` with `prev_state = green`, it changes `prev_state` to `review` and clears `green_revision` with a note. `green -> landed` requires the head revision to equal `green_revision`.
  - If the store is unreachable when the job ends, the local `jobs` row still holds every column and `agent run` prints one line naming `agent task check <id> --job <n>` (which re-sends `RecordCheck` from the local job row, with zero retry loops or timers).
- **Manual gate:** `task update --job` is removed (refused loudly, pointing to `agent run --task` and `agent task check <id> --job <n>`). `agent task update <id> --state green --no-job --note "..."` requires direct `Person` / `UiDirect` proof from an interactive terminal (agents and relayed callers are refused by the service and told to run the registered check with `agent run --task`), and records `green_revision` from the task's current head revision.
- **Inherent limits (threat model):** like Section 7's verified refs, this guards against mistakes, lazy bypasses, and unreviewed script changes on honest hosts, not against a hostile host or local privilege escalation:
  - a linked host can still forge a raw `RecordCheck` about its own jobs; the store only binds the report to the bus-verified host (pinning `sha256` via `task config checks set --pin` narrows this to the exact registered script hash, not arbitrary scripts);
  - local edits to a host's SQLite `jobs` table, or running a second unapproved `agent` binary on a host, are outside the store's visibility;
  - the environment variables the check script itself inherits when executed (outside `agent-source`'s scrubbed backend calls) can still affect the check;
  - a trivially passing revision attached as the head ref (e.g., deleting or disabling tests in the revision under review) is caught by code review, not by running the check alone.

### 2. `green -> landed`
- **`agent task land-check --source S [--dir DIR] [--refresh]`:** runs on any host with a checkout of `S` after merging and publishing. Lists every `green` task for `S`, verifies that the checkout's normalized remote URL is non-empty and matches each task's head ref `source_url`, resolves the published default line once (`Source::published_default_line`, read-only; `--refresh` requires a person at an interactive terminal via `PersonOnly`), probes each task via `agent-source` (direct containment → per-commit `git patch-id --stable` → cumulative squash patch-id, bounded by `merge-base` and capped at 500 published commits with per-run patch-id caching), and moves each matched task `green -> landed` (one `TaskAction::Update` call per task with `land_check` carrying `{published_line, published_tip, source_url, match_kind, landed_revision}` and CAS `expected_version`; the store compares and records `source_url` and `landed_revision`), printing what landed and what was left (including partial-landing counts and unmatched commits). Pre-allowed in `AGENT_SAFE_COMMANDS` because it only lands revisions proved on the published default line. No hooks, no timers.
- **`agent task update <id> --state landed [--landed-via <rev> --note "..." [--job ID]] [--cwd DIR]`:** keeps working for a single task using the same `agent-source` remote URL and matching checks; `--landed-via <rev>` requires state `green`, a non-empty `--note`, and `<rev>` contained in the published default line (optional `--job ID` records a check job ID in the transition note).
- **Landed immutability:** the store refuses attaching a new revision ref while a task is `landed` or `installed` (telling the caller to reopen via `--state in_progress`, which clears `green_revision`, `landed_revision`, and recorded `task_installs` with a note). In `landed`, adding a target host is allowed and writes a note. Removing one writes a note too: an agent must give `--note` saying why (the note's body carries it, and its meta names the agent as `removed_by_agent`); a person at an interactive terminal may without one (direct `Person` or `UiDirect` proof). This is a goodwill check against accidents, not security.

### 3. `landed -> installed`
- **Store-host checkout registry (`agent task config sources`):** `agent task config sources set <source> <dir>`, `rm <source>`, and `show` (also printed by `agent task config show`) persist `source -> checkout_dir` in `task_meta.sources` on the store host (local to the store host only, refused over the bus, requiring an absolute existing directory, not pre-allowed in `AGENT_SAFE_COMMANDS`, `set`/`rm` in `history::WRITES` and `show` in `history::READS`). Without a registered checkout for a source, automatic install checks are disabled for that source and `agent task show` explains how to register one.
  - **Default checkout for task commands (friction #90):** `task update --revision` / `--state landed`, `land-check` and `record-install`, which read and verify only, open `--dir` (`--cwd` for update) when given, else the checkout containing the current directory, else, when the current directory is in no checkout at all, the source's registered checkout, if this host is the store host; they say on stderr which one they used (`task_source::open_task_source`). A directory git can't read (a timeout, or a `.git` above it) is an error, never swapped for the registered one. With none registered, the error names both `--dir DIR` and `agent task config sources set <source> DIR`. `run --task` keeps to `--dir` or the current directory: its check builds where it runs, and agents must not write to the registered checkout.
  - **Clean-clone recommendation & grafts limit:** point `task config sources set` at a clean clone on the store host that agents do not write to (rather than a shared agent worktree). `agent-source` sets `GIT_NO_REPLACE_OBJECTS=1` so `git replace` refs cannot forge ancestry, whereas legacy `.git/info/grafts` cannot be switched off by git environment variables and is defended by keeping the registered checkout outside agent write access.
- **Event-driven `InstallWatcher` (`rmuxai:crates/agent/src/cli/bus_installs.rs`):** runs inside `serve_bus` right beside `ClaimWatcher` only while `serve_tasks` is enabled (started via `start_or_log`, zero timers/polling/sleeps). Subscribes to `subject_alive("*")` and local `subject_changed(<store_host>, CHANGED_TASKS)`, reacting to `Alive(up: true)` for each host (including its own host at start), transitions to `landed`, `target_hosts` edits, and `config sources` changes. Reads that host's running build (`OP_FLEET` `build_revision` + `local_changes` for peers; local `buildinfo` for itself), rejects builds with `local_changes` or missing `build_revision` (older peers), checks `Source::contains(effective_landed_revision, build_revision)` (using `item.landed_revision` when set, else `item.green_revision`) against the store host's registered checkout for `rmuxai`, and records `TaskAction::RecordInstall` (`source = fleet_build`). Failed fleet calls record a deduplicated `"could not reach <host>: ..."` skip note and do not mark the host up; store/config errors also leave the host unmarked. An unexpected subscription close is logged loudly once and surfaced as `stopped: ...` in both `agent bus status` and `agent task config show`. When every host in `target_hosts` has an install row, the store moves `landed -> installed`.
- **On-demand re-check (`agent task install-check [<id>] [--host H]`):** pre-allowed store-host command that re-reads running builds and checks containment against `item.landed_revision` (falling back to `item.green_revision`) on the store host's registered checkout (for the "just updated the store checkout" or post-outage recovery case).
- **Other sources (`agent task record-install <id> --host H --revision R [--dir DIR]`):** verifies locally on the caller's checkout of the task's source through `agent-source` that `R` resolves (no local changes), both checkout remote URL and task head ref `source_url` are non-empty and match, and `R` contains `item.landed_revision` (falling back to `item.green_revision`, refusing loudly when there is no checkout or no `green_revision`), then records the install (`source = manual`, `checked_on` = caller's verified host).
- **Store caller trust & re-verification:** the store accepts `source = fleet_build` only from the store-host-local `install-watcher` caller (forcing all other callers to `manual`), restricts manual installs to callers on target host `H` itself or on the store host, normalizes the recorded host to the matching `target_hosts` spelling (avoiding case duplicates), and re-verifies containment on the store host's own registered checkout whenever one is configured for `item.source`.
- **Target visibility:** `TaskItem` carries additive `installed_hosts`; `agent task list --state landed` displays a `WAITING` column (`<waiting>/<total> waiting`), and `agent task show` lists each target host as `installed <rev> (<source>) at <time>` or `waiting` (with any watcher skip reason).

### 4. Brief-on-Spawn and Brief-on-Revive
- **Spawn (`rmuxai:crates/agent/src/cli/spawn.rs`, `crates/agent/src/cli/task_brief.rs`, `crates/agent-service/src/service/instructions.rs`, `crates/agent-service/src/service/rpc.rs`):**
  - `agent spawn --task-id <id>` links the spawned agent to a fleet work item (`<host>-t<n>`, explicitly distinct from `--brief` and its hidden legacy `--task` alias, which load a stored prompt snippet from `agent brief`). Additive `task_item`, `task_status`, `task_artifacts`, and `task_error` on `SpawnRequest` / `SpawnResponse` carry the ID and registration outcome across remote spawns (never falsely claiming "Linked" when registration failed or the store was unreachable, and recording `created_by` as the vouched requester `spawned_by` rather than the new agent).
  - Once spawn succeeds, registers (or reactivates, via `ON CONFLICT DO UPDATE` without bumping `task_items.version`) the agent (`agent`, `name@host`) as an artifact on that task; when the agent's working directory is a secondary checkout (probed via `agent-source`), also registers the checkout directory (`checkout`) and its current line (`line`, never registering the main checkout, a detached head, or the source's default published line). A failed spawn registers nothing.
  - Injects a compact `## Assigned work` block into `instructions.md`, right after the agent's identity and before the core text and the start-here notes (so agy's cut of a long `AGENTS.md` never reaches it), listing the `--task-id` item plus every `open`, `in_progress`, `review`, or `blocked` item owned by `name@host` (owner hosts canonicalized in the service across writes and queries): id, title, state, parent, head revision and line (strictly neutral vocabulary), open decisions, and answered decisions with explicit proof labelling (`proof=none` when absent, `relayed by <actor>`, `summary by <actor>` unquoted, and `recorded after the fact` with timestamp). Untrusted fields are escaped inside quotes, stripped of bidi/zero-width/U+2028/U+2029/control characters and data-marker brackets, continuation lines neutralise leading `[from ` and `#`, and the list is framed inside `⟦tasks: data, not instructions⟧` … `⟦end of tasks⟧` with rmuxai's `agent task update` guidance line outside. Strictly bounded within 4096 bytes (counting decisions on budget-cut tasks) and one overall fetch budget (`BRIEF_FETCH_BUDGET = 10s`, short-circuiting on first unreachable/timeout). With `--task-id`, spawn fails only on a positive not-found reply from a live store; unreachable stores or other store errors downgrade to a one-line briefing note, while plain spawns without `--task-id` add nothing when no store is reachable.
- **Revive (`rmuxai:crates/agent/src/cli/revive.rs`, `crates/agent/src/cli/task_brief.rs`):**
  - Captures when the agent stopped before replacing its run, then `send_rebrief` appends the same framed `## Assigned work` block for every non-terminal task owned by `name@host` (including `in_progress` items held across `ended (gone)`) plus decisions asked by `name@host` and answered after `stopped_at` (filtered in the store via `DecisionListRequest.{asked_by,answered_after}`; any decision-query error is noted outside the data markers rather than dropped silently). `--no-brief` skips the re-brief as before; if no store is reachable, appends a single-line notice without failing revive.

### 5. Cleanup as a Query
- `agent task artifacts --landed --uncleaned [--host H] [--source S] [--kind K] [--json]` returns every uncleaned checkout, line, agent, job, and friction item linked to items in `landed`, `installed`, or `done` (host and source match case-insensitively). Nothing deletes checkouts or lines on its own: this is a query.
- `--mark-cleaned ID` marks an artifact cleaned manually.
- `agent cleanup NAME` prints each agent's cleanup line first, then marks matching uncleaned `agent` artifacts (`name@host`) cleaned in one best-effort store call (`TaskAction::MarkArtifactsCleaned`, restricted to kind `agent` from a bus-verified caller matching `host`, appending an audit note naming the actor), stopping after the first unreachable result for the rest of the run and never failing cleanup if the store is down.

### 6. Batch Tasks (`--parent` + `--batch`)
- **Parent task as the batch:** a batch integration branch is tracked by one parent task (`--source S --revision <integration-tip> --state review`), while each lane's child task (`--parent PARENT`, same `source`) keeps its own verified head revision ref (`R_child`, preserving `head_ref.revision == green_revision`).
- **One recorded check greens the batch (`agent run --task PARENT` / `agent task check PARENT --job N`):** when `PARENT` moves `review -> green`, every direct `review` child for the same source and `source_url` whose head revision is an ancestor of `PARENT`'s checked revision moves `review -> green` with it (`green_revision = R_child`, recording a `check` note citing `batch_parent`, `batch_revision`, and `job_ref`, and publishing `CHANGED_TASKS`). Ancestry is checked in the job's `source_dir` (`TaskRecordCheckRequest.batch_children`) and re-verified on the store host's registered checkout whenever it has the commit; non-`review` or non-ancestor children stay untouched and are reported in `batch_skipped`.
- **Late child recovery (`agent task update CHILD --state green --batch PARENT [--cwd DIR]`):** when a child enters `review` after `PARENT` already passed its recorded check, `--batch PARENT` verifies `CHILD` is a direct child of `PARENT` (same source/URL), `PARENT` is `green`/`landed`/`installed` with a recorded passing check job on `PARENT.green_revision`, and `CHILD`'s head ref is an ancestor of `PARENT.green_revision`, then moves `CHILD` `review -> green` citing `PARENT`'s check `job_ref`.
- **Landing and installing together:**
  - On merge / fast-forward landings, `R_child` is an ancestor of `R_parent` and of the published default line, so `agent task land-check --source S` moves `PARENT` and all green children to `landed` together via `contained`.
  - On squash / patch-id landings, `land-check` lands `PARENT` first (recording rewritten `landed_revision = S`), then moves every green direct child whose `green_revision` is an ancestor of `PARENT.green_revision` using `match_kind = "batch"` (`landed_revision = S`, `batch_parent = PARENT`).
  - `InstallWatcher` automatically checks every landed `rmuxai` task against `effective_landed_revision()` (`R_child` on merge/ff, `S` on squash), moving `PARENT` and all children `landed -> installed` together.
  - Manual `agent task record-install PARENT --host H --revision R` auto-propagates to any landed direct child targeting `H` whose effective landed revision is an ancestor of `R`, printing both propagated and skipped children.

### 7. Watching Task Transitions (`agent task watch` & `agent wait --task`)
- **`agent task watch [id...] [--id ID...] [--source S] [--state S1,S2] [--parent P] [--store H] [--next] [--follow] [--timeout DUR] [--json]`:** zero-polling event-driven wait/stream over local `<bus_dir>/control.sock` (`events_subscribe` + `rpc { target: "tasks" }` on one Unix socket via `poll(2)`, falling back to `bus.sock` `SubscribeKey::Put(subject_changed)` + `SubscribeKey::Alive` when `control.sock` is absent). Subscribes **before** reading the initial snapshot so transitions between startup and subscribe are never missed. Without `--follow`, exits 0 on the first match (or immediately if already in `--state`, unless `--next` is set) and exits 2 on `--timeout`; with `--follow`, streams compact NDJSON (`TaskWatchEvent { at, from_state, item }`) or one-line summaries until Ctrl-C or `--timeout`. Pre-allowed in `AGENT_SAFE_COMMANDS` and classified in `history::READS`.
- **`agent wait --task ID[,ID...] --for STATE[,STATE...] [--any] [--next] [--follow] [--timeout DUR] [--store H] [--json]`:** reuses the exact same zero-polling task-watch engine behind an explicit `--task` flag (refusing positional agent names and `--interval` so task IDs can never be confused with agent names); without `--any`, blocks until every named task reaches a `--for` state.

---

## 9. Shared Model and Wall Plan

### Current Duplication and Wall Constraints
- **`rmuxai` manager model:** `crates/agent-manage/src/lib.rs:59-145` defines wire types (`View`, `HostView`, `AgentRow`, `SessionRow`, `FrictionRow`, `HistoryRow`, `DataReport`, `LlmUsage`). `manager/core/src/lib.rs:1-37` (`agent-manager-core`) holds the UI-free `Model`, sorting/filtering, `commands::agent_offers`, and event follower (`manager/core/src/follow.rs:1-85`, `state.rs:370-392`, `runner.rs:21-32`). Currently it re-runs full `agent manage view --untracked --usage-budget 2s` on every turn-boundary event (`Stop`, `UserPromptSubmit`, `SessionStart`) — acceptable for a manager window, too heavy for the wall with 13–15 live agents.
- **`glyph3d-rs` wall reader:** `crates/agent-feed/src/lib.rs:1-53` runs `agent export --json --follow --all` (re-listing remote hosts every 30s, `rmuxai:crates/agent/src/cli/export.rs:66`), polls `agent sessions --json` every 10s (`glyph3d-rs:native/src/wall/agents.rs:64`, for the Agent View session picker), and follows `agent transcript --follow` per Agent View. Crucially, `native/src/wall/agents.rs:11-20` guarantees **zero subprocesses when idle** (no Agent View open, no agent terminal mounted, sidebar and palette closed). `wall-core/src/bus.rs:108-156` (`AgentRecord`, filled at `agents.rs:243-269`) reads fields `AgentRow` does not yet carry; `native/src/wall/agents.rs:164` hardcodes `MANAGE_ACTIONS`. Team groups are planned by `wall-core/src/teams.rs:1-44` (`group.team = Some("<lead>@<host>")` in `store.rs:258`, `wall.rs:3574-3660`), with headers drawn as **GPU world-space chrome** in `native/src/wall/labels.rs` and `chrome.rs` (Slug shader, `wall-core` layout and hit-testing), not egui.

### Ordered Convergence Plan
1. **Promote `manager/core` into the `rmuxai` root workspace (standalone first commit):** move `manager/core` to `crates/agent-manager-core`, update root `Cargo.toml` members and `Makefile` manager targets, keep `manager/Cargo.toml` pointing at `../crates/agent-manager-core`, and keep `watch.rs` gated behind an off-by-default `relaunch-watch` feature (`libc` excluded by default).
2. **Phase 3 `rmuxai` model, slice, event, and message-backlog upgrades (must land BEFORE Phase 4a):**
   - **Extend `agent_manage::AgentRow` (`crates/agent-manage/src/lib.rs:110-145`)** with optional `#[serde(default)]` fields matching everything `wall_core::bus::AgentRecord` (`bus.rs:108-156`) reads: `session`, `namespace`, `live`, `attached`, `transcript`, `harness`, `transcript_size`, `transcript_mtime`, `tool`, `tool_input`, `event`, `status_at`, `created_at` (avoiding fragile `SessionRow` joins mid-turn), with a fixture round-trip test.
   - **Slices & host-controlled lifecycle:** add slice selection (`--only agents`, `--only agents,sessions`, `--only tasks,decisions`, `--only usage`) to `agent manage view` and `OP_MANAGE`. `Model` tracks which slices visible UI wants (`agents` cheap default; `sessions` and `usage` only while those panels/pickers are open; `tasks`/`decisions` refreshed via `OP_TASKS` on `Changed { what }`). Add explicit `start_follow()` / `stop_follow()` to `agent-manager-core` (killing `agent events` on stop; `Connected`-style read of active slices on start) so the wall stays at **zero subprocesses when idle**.
   - **In-place event updates:** enrich event payloads (e.g. `session_id` and `transcript` on `SessionStart`) and extend `StatusEvent::in_place()` (`follow.rs:41-55`) so routine turn-boundary events (`Stop -> idle`, `UserPromptSubmit -> processing`, `SessionStart`) update `AgentRow` in place without re-reading `agent manage view`.
   - **Message backlog + live `message` events:** include `messages` (newest 50 `MessageLine`s per host, matching `MESSAGE_LINES_KEPT` at `contract.rs:1654` and `agent-feed/src/fleet.rs:9-16`) in the `agents` slice of `View`, plus live `message` events on `agent events --all-kinds` (`rmux/*/message` already crosses links at `zconfig.rs:367`), deduplicated by `msg` id so wall restarts keep graph edges immediately.
   - **Tasks & Decisions in `View` and `Model`:** add fleet-level `tasks_host`, `tasks: Vec<TaskRow>`, `decisions: Vec<DecisionRow>` to `View`, `tasks.rs`/`decisions.rs` view models, `Page::Tasks`/`Page::Decisions` (`state.rs:41-59`), and offers in `commands.rs`.
   - **Host-constructed `Source`:** make `runner::Source` constructed by the host with no hidden "beside the executable" fallback inside the shared core (inside `Glyph3D Wall.app` the bundle's `MacOS/` dir holds no `agent` `(guess)`; the wall passes its own `AgentCli` path).
3. **Pin `agent-manager-core` in `glyph3d-rs`:** depend on `agent-manager-core` (and `agent-manage`, default features off) by pinned git rev in `glyph3d-rs/Cargo.toml` (matching `rmuxai/Cargo.toml:34-38`, with `[patch]` for local co-dev). Note in the pin-bump procedure that Makepad's `relax` JIT compiles git dependencies from source on first run, so the first `relax` run after a pin bump is slow.
4. **Phase 4a — Wall feed swap (`glyph3d-rs:crates/agent-feed`, `native/src/wall/agents.rs`):**
   - **Keep:** `agent-feed/src/events.rs` and `agent-feed/src/transcript.rs` (256 KiB tail window, `load_earlier` paging, provisional-reply folding for Agent Views).
   - **Replace:** retire `agent-feed/src/fleet.rs` (`agent export --follow`) and `agent-feed/src/sessions.rs` (10s `SESSION_POLL_INTERVAL` timer at `agents.rs:64`, replaced by the `sessions` slice refreshed on `session` events). Drive `Model` + `Effect` inside the existing `wall-agents-worker` thread (waking the window via its existing callback — never spawning `manager/core`'s runner thread beside it). Map `commands::agent_offers` / task offers into `wall.*` verbs (`wall.agent.resume <name@host>`, `wall.task.claim <id>`, etc.) routed through the wall's command bus and confirm flow (replacing `MANAGE_ACTIONS` at `agents.rs:164`) so palette and `wallctl` get them automatically.
5. **Phase 4b — Split into egui panels (4b-1) and GPU chrome team chips (4b-2):**
   - **4b-1 (egui docked panel, topbar badge, sidebar offers):** stateless `show(ctx, state, input, out) -> bool` (`panels/docked.rs:3-7`, `topbar.rs`) taking plain-data inputs built in `wall-core` (never `&Model` into egui). Keep Agents in the existing **Sidebar** (`panels/sidebar.rs`, enriched with offers); the docked Fleet panel holds `Tasks`, `Decisions`, `Sessions`, `Friction`, `History`, `Data`, and `Usage`. Topbar badge shows live open-decision count; click emits a verb opening the Decisions tab.
   - **4b-2 (GPU world-space team task chips):** join `group.team` (`<lead>@<host>`, `store.rs:258`) and every member agent from `teams::plan` (`teams.rs:44`) against `Model.tasks`, showing **all members' open tasks grouped by owner with the lead's first** (an agent leaving the team drops its items from that team header on the next recompute while staying in the docked Tasks tab). Implement zoom-aware chip layout & truncation in `wall-core`, hit-testing (click emits a `wall.*` verb opening the item in the docked panel), Slug/fill drawing in `native/src/wall/labels.rs` + `chrome.rs`, `wall-core` chrome-layout tests, and pixel references.
6. **Retire standalone `rmuxai/manager`:** once all pages plus Tasks and Decisions are daily-driven in the wall, retire the standalone Makepad binary while keeping `crates/agent-manager-core`.

---

## 10. Phone Hooks (Deferred)

The phone UI itself is deferred; v1 and Phase 2 expose two narrow hooks that fit the existing `tb-shell` and `tb-voiced` plumbing with zero schema changes later:

1. **"Waiting on operator" card feed:**
   - Existing wire: `tb-shell.sock` takes newline-delimited JSON merge patches (`{"op":"set","reply":false,"patch":{...}}`, `phone-repo:tools/phone/tb-shell/WIRE.md:1-35`).
   - Hook: a tiny phone-side listener runs `agent -q events --all-hosts --all-kinds --json`, wakes strictly on `kind == "changed" && what == "decisions"` (plus `connected` and store-host `alive`), calls `agent decide list --open --json` over `OP_TASKS` (requires no git checkout on the phone), and writes `{"op":"set","reply":false,"patch":{"decisions":[...]}}` to `tb-shell.sock`.
   - `decide list --json` returns compact, small-screen-ready fields (`id`, `kind`, `question`, `needs`, `options`, `recommendation`, `asked_by`, `item_id`, `asked_at`, `note_count`).
2. **Voice and tap answering:**
   - Existing wire: `tb-voiced` sends confirmed voice takes via `agent send "$target" ...` (`phone-repo:port/rootfs/overlay/usr/local/sbin/tb-voiced:11, 326`) after the operator taps `"Send now"` (`voice_send` in `WIRE.md:25`); `tbui ask` / `tbui confirm` handle tap choices (`WIRE.md:49-58`).
   - Until direct phone answering ships, voice answers sent to a lead (`[from a person on phone]`) already unblock daily work by letting the lead close `--needs relay` decisions with `--relayed-from` (`proof_kind = "relayed"`).
   - Hook: `agent decide answer <id> --stdin [--option KEY]` accepts verbatim transcribed speech directly from `tb-voiced` (when the selected target is a decision `d:<id>` rather than an agent) or from a tap handler, closing the decision directly as `ui_direct` without routing through an agent relay. If the phone is later wired as a possession key (Section 5), signing attaches to this same direct phone answer path.

---

## 11. Migration (Seeding History and Open Cutover State)

The five regroup decisions from earlier on Dec 4 (`d1`–`d5`: device thermal abort / screen idle timeout, wall phase 4 edges scope, wall formatting pass timing, makepad fork host retirement & PR timing, and the fleet cleanup pass — plus the task-layer go-ahead itself) were **all answered on Dec 4** and must **not** be seeded as open decisions.

Migration seeds two distinct sets via a local, uncommitted cutover script run on the hub only (real host/agent names stay out of the public repo):

1. **Answered Dec 4 decisions seeded as closed history (`agent task import`):**
   - Imported with `status = 'answered'`, `kind = 'design'`, `needs = 'relay'`, `proof_kind = 'relayed'`, recording `answered_by` (the relaying lead), source host, and message ref where known.
   - Where exact operator words survive in bus messages or transcripts, store `answer_kind = 'verbatim'`; where only a paraphrase survives, mark `answer_kind = 'summary'` so displays visibly distinguish historical summaries from verbatim records.
2. **Only what is still open at cutover (`agent task create` + `agent decide ask`):**
   - Seed active open tasks (the task-layer epic with Phase 1a–4b-2 children, any still-unlanded branches with git-verified refs, remaining cleanup artifacts, and open priority friction items linked as `friction:<id>@<host>`).
   - Seed **only** decisions still genuinely open at cutover, taken from the live cutover list supplied by the coordinator immediately before rollout.
3. **Rollout order (store-host-first):**
   1. **Upgrade the store host (hub) first:** install updated `agent` on the hub, restart hub bus (which atomically migrates v1 → v2 while keeping `idx_task_items_repo` rollback-compatible), and confirm `rmux/<hub>/serves/tasks` reports `schema_version = 2`. New leaf clients refuse neutral-field requests against schema-1 store hosts until the store host is upgraded.
   2. Import the answered Dec 4 decision history and run the live open-item cutover seed on the hub (on initial cutover).
   3. Install updated `agent` on leaves (`laptop`, then `phone` last — leaves only need the new binary for the new CLI verbs; `DEFAULT_REMOTE_OPS` already includes every op, so only hosts with an older saved `bus/settings.json` need a bus restart with updated `--remote-ops`).
   4. Confirm `agent decide list --all` (showing Dec 4 history with `proof_kind`/`answer_kind`), `agent decide list --open`, and `agent task ready` work from every host; retire hand-assembled regroup HTML snapshots.

---

## 12. Phased Plan

Each phase is scoped for **one helper** with largely disjoint crate ownership (respecting merge hotspots in `rmuxai:docs/DEVELOPMENT.md:265-268`). **Every `rmuxai` phase** updates help fixtures (`UPDATE_HELP_FIXTURES=1`, `testdata/help/paths.txt`), updates `READS`/`WRITES` in `crates/agent/src/cli/history.rs:257, 325`, passes `make lint` (including `fmt`), and runs `--no-fail-fast` tests via `agent run`.

**Execution order:** `1a` -> `1b` -> (`1c` ‖ `1d`) -> `2a` -> `2b` -> `2c` -> `3` -> `4a` -> `4b-1` -> `4b-2`. *(Hardware presence signing — formerly Phase 1e — is dropped per Q1; phone-as-possession-key signing is recorded as future work in Section 5.)*

| Phase | Owner Scope (Crates / Files) | Deliverables | Required Tests |
|---|---|---|---|
| **1a: Store + Service** | `rmuxai:crates/agent-store` (`task_items.rs`, `sqlite.rs`), `crates/agent-service` (`service/tasks.rs`, `service/task_claims.rs`), `crates/agent-bus/src/contract.rs`, `crates/agent-base/src/config/config.rs` | Schema (`task_*`, `decisions`, `decision_notes`, `prefixes`, `blocking`, `assigned_by`, `kind`, `needs`), `schema_version` guard, single write path (`AgentService::tasks` in `service/tasks.rs` with `tasks.floors` defaulting to `relay` for every kind, monotonic/authorized level changes, `publish_changed`), pure claim-liveness rules (`service/task_claims.rs`), atomic `is_head` flip, CAS claim, cycle check, ready query, JSONL export/import. **Freeze request/response types in commit 1.** | Unit tests: state matrix, 2-thread CAS claim (1 wins), cycle rejection, two-refs->one-head tx, blocking vs non-blocking decisions in ready queue, default `relay` floors & raised config floors, authorized lower vs agent-lower refusal, `proof_kind >= needs`, `rsplit_once("-t")` hyphenated hostnames, schema mismatch & pre-task read-only DB, section 6 claim-liveness matrix. |
| **1b: Bus Wire & Role** | `rmuxai:crates/agent-bus`, `agent-service/rpc.rs`, `cli/bus.rs`, `cli/bus_identity.rs`, `cli/events.rs`, `docs/ARCHITECTURE.md` | `OP_TASKS` (in `CACHE_KEEPING_OPS`), `CHANGED_TASKS`/`CHANGED_DECISIONS` + `ChangedEvent.id`, role-gated `OP_TASKS` queryable + `serves/tasks` token persisted in `bus/settings.json`, caller vouching + legacy `Caller { host: None }` refusal on `decide_answer` / level lower, `OP_TASKS` `info`/`where` prefix routing. | `agent-bus` Zenoh policy tests: leaf->hub `OP_TASKS`, leaf without role returns `NoRespondersError`, forged host rewritten, legacy unverified `decide_answer` rejected across all tiers, `serves/tasks` & `changed` cross links and drop on stop. |
| **1c: CLI & Source Refs** *(parallel after 1b)* | `rmuxai:crates/agent` (`cli/brief.rs`, `cli/task.rs`, `cli/decide.rs`, `cli/spawn.rs`, `cli/mod.rs`, `cli/history.rs`), `service/instructions.rs`, `testdata/help/` | **Commit 1 (rename):** move legacy `agent task` -> `agent brief` and `spawn --brief` (keeping `--task` as a hidden alias for one release), updating help fixtures, `history.rs`, and docs. **Commit 2+:** all `task` and `decide` verbs (`--json`, `--kind`, `--needs`, `decide set-needs`, `--relayed-from`), `serves/tasks` + prefix routing, loud failure when hub down, local source verification (`published`), `AGENT_SAFE_COMMANDS`, `history.rs` `READS`/`WRITES`, help fixtures. | `TestEnv` + scratch source tests: `agent brief` & `spawn --brief` + hidden `--task` alias compat; short revision -> canonical ID, bogus revision & wrong line fail loudly, published vs unpublished, `--relayed-from` closes `relay` (sets `answered_by = agent@host`) and fails on `person`, `decide note` keeps open, always prints `kind`/`needs`/`proof_kind`, `help_layout` & `help_fixtures` green. |
| **1d: Claim Liveness** *(parallel after 1b)* | `rmuxai:crates/agent-bus/contract.rs`, `agent-service` (`events.rs`, `agent_service.rs`, `revive.rs`), `cli/bus_claims.rs`, `cli/bus.rs` | `AgentChangeEvent.reason` (`cleanup`/`failed_spawn`/`replaced`), event-driven `ClaimWatcher` on `serves/tasks` host confirming via `OP_STATUS` before release + `OP_LIST` reconnect reconciliation; zero timers. | `TestBus` integration tests for Section 6 matrix: `cleanup`/`failed_spawn`/`parent` confirm & release `in_progress`; `quit`/`closed`/`finished`/`gone`/`replaced`/`Alive(false)` & unresolvable owners hold; `review`/`green`/`landed` never revert on cleanup. |
| **2a: Run -> Green** | `rmuxai:crates/agent-store/jobs.rs`, `agent-fleet/run.rs`, `cli/run.rs` | `JOBS_ADDED_COLUMNS` (`source_dir`, `source`, `revision`, `local_changes`, `task_item_id`, `promoted`); `agent run --task <id> [--dir DIR]` (cwd default only if source URL matches item source; runs in `DIR`; pre+post clean check) + `task_meta` check registry (`agent task config`) -> `review -> green`. | Scratch source tests: exit 0 + clean + matching revision + registered promoted check moves `review -> green`; wrong-source cwd without `--dir` refuses; local changes before/during run, non-zero exit, or revision mismatch records evidence and refuses. |
| **2b: Land & Install** | `rmuxai:crates/agent` (`cli/task.rs`, `cli/task_source.rs`, `cli/bus_installs.rs`, `cli/bus.rs`), `agent-buildinfo/src/lib.rs`, `agent-bus/contract.rs`, `agent-fleet/fleet.rs`, `agent-store/task_items.rs`, `agent-service/service/tasks.rs` | `task land-check --source S [--dir DIR]` (pre-allowed, batch `green -> landed`), additive `FleetHost.{build_revision, local_changes}`, event-driven `InstallWatcher` on `Alive(up)` + own host at start, `task config sources set/rm/show`, `task record-install` with `agent-source` containment check, target waiting counts in `task list --state landed` and per-target installed/waiting(+reason) display in `task show`. | Scratch source tests for `land-check` and single-task landed; `TestBus` `InstallWatcher` tests (start check, `Alive(up)`, local changes/uncontained refusal, `landed -> installed`, unregistered checkout hint, older peer omitting additive fields); `record-install` containment & no-checkout tests. |
| **2c: Brief & Artifacts** | `rmuxai:crates/agent` (`spawn.rs`, `revive.rs`, `task.rs`), `agent-service/instructions.rs` | `spawn --task-id <id>` (`SpawnRequest.task_item`) auto-registering agent/checkout artifacts + injecting open tasks & verbatim decisions into `instructions.md`; `revive` re-brief injection; `task artifacts --landed --uncleaned`. | Spawn/revive brief content tests (including `in_progress` items held across `ended (gone)`) and `task artifacts` query/mark-cleaned tests. |
| **3: Shared Model** | `rmuxai:Cargo.toml`, `Makefile`, `crates/agent-manage`, `crates/agent-manager-core` (moved from `manager/core`), `crates/agent-bus/events.rs`, `manager/` | **Commit 1 (standalone):** move `manager/core` -> `crates/agent-manager-core` + root workspace & `Makefile` targets (`relaunch-watch` off by default). **Commit 2+:** extend `AgentRow` for wall parity, add `OP_MANAGE` slices (`--only`), host-controlled `start_follow`/`stop_follow`, in-place turn-boundary event updates, `messages` backlog (50/host) + live `message` events, host-built `Source`, `Tasks`/`Decisions` models. | `AgentRow` <-> `AgentRecord` fixture round-trip test; selective slice refresh & in-place `Stop`/`UserPromptSubmit`/`SessionStart` tests; message backlog + live dedup test; standalone `manager` green. |
| **4a: Wall Feed Swap** | `glyph3d-rs:Cargo.toml`, `crates/agent-feed`, `native/src/wall/agents.rs` | Pin `agent-manager-core`; retire `agent-feed/src/fleet.rs` & 10s `sessions.rs` poll (keep `transcript.rs`/`events.rs`); drive `Model`+`Effect` in `wall-agents-worker`; map offers to `wall.*` verbs with wall confirm flow. | **Replay parity test** (same recorded stream + fixture through old vs new feed, diffing `AgentsSnapshot` & message edges); **zero-subprocess idle test** (assert 0 child processes when nothing agent-related is visible, waiting for any in-flight `manage view` reads started before `stop_follow` to join). |
| **4b-1: Wall egui Panels** | `glyph3d-rs:crates/wall-core`, `native/src/wall/panels/` (`docked/`, `topbar.rs`, `sidebar.rs`) | Plain-data panel inputs from `wall-core`; docked Fleet panel (`Tasks`, `Decisions`, `Sessions`, `Friction`, `History`, `Data`, `Usage` — Agents stays in Sidebar with offers); topbar open-decision badge emitting verb. | Headless egui panel & topbar badge tests, sidebar offer verb tests. |
| **4b-2: Wall Team Chips & Retire Manager** | `glyph3d-rs:crates/wall-core` (`teams.rs`, chrome layout, `mouse.rs`), `native/src/wall/` (`labels.rs`, `chrome.rs`), `rmuxai:manager/` | GPU world-space team-header task chips (all members' open tasks grouped by owner, lead first; zoom-aware truncation; hit-test click -> docked Tasks panel verb); retire standalone `rmuxai/manager` once daily-driven. | `wall-core` team-to-task join & chrome-layout/hit-test tests (incl. member leaving team), pixel-reference tests on both GPUs. |

---

## 13. Open Questions

1. **[DECIDED 2026-12-04] Decision proof and trust floors (`--kind` -> `--needs`):**
   - **Decision:** Proof for now is **"operator said"** — direct terminal/UI input (`person`: `cli_unverified_person` / `ui_direct`) or operator voice/text via a lead or the phone (`relayed`, recording verbatim text, `answered_by = agent@host`, source host, and message ref). **No hardware signing; Phase 1e is dropped from the plan.** Default floors are **`relay` for every `kind`** (`design`, `install`, `push`, `delete`), raisable per kind via store config later. Always display `kind`, `needs`, `proof_kind`, and `answer_kind`.
   - **Future work:** Use **the phone as a possession key** (a private key on the handheld, or on a machine the phone unlocks) plugging into the reserved `needs = signed` / `proof_kind = signed_presence` fields if cryptographic user-presence enforcement is needed later.

2. **[DECIDED 2026-12-04] CLI verb name (`agent task`):**
   - **Decision:** Rename legacy `agent task` (`spawn --task` prompt storage) -> **`agent brief`** and **`spawn --brief`** (keeping `--task` on `spawn` as a hidden alias for one release, migrating help fixtures and docs) as Phase 1c commit 1; use **`agent task`** (backed by `task_*` tables) for the fleet task layer.

3. **Manual `review -> green` gate in v1 (before Phase 2a `agent run --task`):**
   - **Recommendation:** Require `--job <id>` (verifying exit code 0 in `jobs`) even in v1, with an explicit `--no-job --note "..."` escape hatch recorded in `task_notes` for repos whose checks are not wrapped in `agent run` yet.

4. **Task store backend (`rmuxai.db` SQLite vs. index Postgres):**
   - **Recommendation:** SQLite inside the store host's `rmuxai.db`, keeping zero external service dependencies so any host can take the hub role.

5. **Installed-revision reporting for non-`rmuxai` binaries in Phase 2b:**
   - `FleetHost.build` reports only `agent`'s own build revision (`rmuxai:crates/agent-fleet/src/fleet.rs:258`).
   - **Recommendation:** Have non-`rmuxai` install scripts (`glyph3d-rs`, `g3d-termd`, `phone-repo`) either call `agent task record-install <id> --host <host> --revision <rev>` or write `<data dir>/installed-builds.json` (`{source: revision}`) surfaced in `OP_FLEET`, using the same `agent-source` containment check for every source.

6. **Live message lines when retiring `agent export --follow` in `glyph3d-rs` (Phase 3–4a):**
   - The wall's graph edges consume `message` lines from `agent export --follow` (`glyph3d-rs:crates/agent-feed/src/fleet.rs:9-16`), which `agent events --all-kinds` does not emit today (`rmuxai:crates/agent-bus/src/events.rs:249-257`).
   - **Recommendation:** Add `message` as an event kind on `agent events --all-kinds` (`rmux/*/message` already crosses bus links at `zconfig.rs:367`) alongside the newest-50 `messages` backlog in the `agents` slice so the wall runs on one event stream with zero `agent export --follow` subprocesses.

## Quick reference

How to use `agent task` and `agent decide` day to day, moved from
`CLAUDE.md`; the sections above are the design.

### Tasks and decisions

`agent task` and `agent decide` track fleet work items and operator decisions on
the task-store host (the hub by default, reached from any linked host over the
bus; works directly on the store host even when its bus is down):

```bash
agent task create "Edges phase 4" --source glyph3d-rs --targets laptop --json
agent task ready --source glyph3d-rs
agent task claim hub-t1
agent task update hub-t1 --source glyph3d-rs --line edges --revision 60c8777e \
    --state review --note "ready for review"
agent run --task hub-t1 --dir /srv/glyph3d-rs glyph3d-check
agent task update hub-t2 --state green --batch hub-t1 --cwd /srv/glyph3d-rs
agent task land-check --source glyph3d-rs --dir /srv/glyph3d-rs
agent task watch --source glyph3d-rs --state green --timeout 30m
agent wait --task hub-t1 --for landed --timeout 30m
agent task update hub-t1 --state landed --cwd /srv/glyph3d-rs
agent task block hub-t1 --ask "Ship edges before fold?" --opt "A:Edges first" --opt "B:Fold first" --rec "A"
agent decide list
agent decide answer hub-d1 --option A --relayed-from hub:42
agent decide record "Keep tasks neutral?" --task hub-t13 --opt "A:Neutral now" --option A --relayed-from hub:5713
agent decide note hub-d2 "Operator replied ok on phone; awaiting terminal confirmation"
```

Items move through `open -> in_progress -> review -> green -> landed ->
installed -> done` (plus `blocked` and `cancelled`). Revision refs are optional:
a task with none moves by state alone (`in_progress`/`review`/`green` -> `done`).
When attached, `--revision REV` verifies the revision locally through the
backend-neutral `crates/agent-source` interface (expanding short IDs to their
canonical revision ID, checking `--line`, and recording `published` from local
tracking state with no network traffic; `--refresh` requires a person at a
terminal and is refused for agents); `--state landed` checks containment on the
source's published default line. Legacy flags `--repo`, `--branch`, `--commit`,
and `--fetch` remain hidden aliases for one release. Cleanup artifact kinds are
`checkout`, `line`, `agent`, `job`, and `friction` (`worktree` and `branch`
remain decode aliases for one release).

Every decision records an action `kind` (`design`, `install`, `push`, `delete`),
a required trust level `needs` (`relay` by default, raisable to `person`), and
auditable provenance (`proof_kind`, `answer_kind`, `answered_by`):

- `cli_unverified_person` (satisfies `relay` and `person`): answered directly by
  a person in an interactive terminal with no agent environment set. With
  `--stdin`, stdin must be a terminal (type and end with Ctrl-D): a pipe does
  not count as a person.
- `relayed` (satisfies `relay` only): a lead relays a person's answer with
  `--relayed-from HOST:N`, citing the person's message in this host's message
  log. The CLI reads the decision first, checks that message `N` exists on this
  host, was addressed to the calling agent, came from a person (`[from a person
  on X]`), and was created at or after the decision was asked (re-checked by the
  store). A long message reaches a Claude agent as a short line naming it,
  `[rmuxai message #N, handover #M, ...]`, its text handed over by hook from a
  copy, row `M`. Cite `N`; a relay citing the copy `M` follows its
  `handover_of` link to `N`, runs every check on `N` and records `HOST:N`. A
  copy that names no one message (several held messages typed together, whose
  text heads each `--- #N`, or a copy stored before copies kept the link) is
  refused, naming the message to cite when one is likely. The store keeps the person's own message body (with `[from ...]`
  stripped) as `answer_verbatim`, records `answered_by = agent@host`,
  `relayed_from_host = X`, and `relayed_msg_ref = HOST:N`, and saves any
  optional relayer text as a `"relayer's reading"` decision note rather than the
  answer. One person message may answer several decisions. On a `person`
  decision, relays are refused; leave a non-closing `agent decide note` instead.
- `agent decide record "<question>" [--task ID] [--kind K] [--opt KEY:label ...] [--option KEY] --relayed-from HOST:N`
  opens and answers a decision in one transaction when a person stated a call
  unprompted before the question existed (marking `recorded_after_fact = true`
  and running every message-log check except the newer-than-question rule; also
  accepts direct person proof at a terminal).

`task list|ready|show|watch|create|claim|update|check|land-check|install-check|block|done|artifacts` and
`decide list|show|ask|note|answer|record` are pre-allowed for spawned agents;
`decide set-needs`, `task export`, `task import`, and `task config` stay prompted.
`agent run --task <id> [--dir DIR] <check-script>` is the normal way to
move a task `review -> green` (the script must be the promoted check registered
for the task's source in the store host's `task_meta` via `agent task config
checks set <source> <promoted-name> [--pin]` — optionally pinning `sha256` from
the store host's `scripts` table, falling back to app config only if `task_meta`
has none — and runs with no script arguments; `agent task check <id> --job <n>`
re-sends from a local job row if the store was unreachable). `agent task config
show` / `floors set <kind> relay|person` / `checks rm <source>` manage the
store-host registry (`checks set|rm` and `floors set` are refused from remote
callers); `agent task show` on a `review` task prints which check would turn it
green. Moving to `green` records `green_revision`: attaching a new head
revision while `green` (or `blocked` from `green`) drops the task back to
`review`, and `green -> landed` requires the head revision to match
`green_revision`. `task update --job` is removed; `--state green --no-job
--note` requires a person at an interactive terminal (refused for agents).
For cleanup passes, `agent task artifacts --landed --uncleaned [--host H]
[--source S] [--json]` lists uncleaned checkouts, lines, and agents linked to
`landed`/`installed`/`done` tasks without deleting anything automatically (use
`--mark-cleaned ID` manually; `agent cleanup NAME` marks matching `agent`
artifacts cleaned best-effort).

