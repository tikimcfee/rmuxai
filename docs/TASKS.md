# Fleet Tasks and Reports (`agent task`, `agent friction`)

Fleet work items and problem reports live in one shared SQLite store on the
task-store host (the hub by default), reached from every linked host over the
bus (`OP_TASKS`) and read/written directly on the store host even when its bus
is down.

---

## 1. Authority and Boundaries

- **Single authority:** the task-store host owns the SQLite `task_*` tables in
  `rmuxai.db` and serves `OP_TASKS` on the bus (`rmux/<host>/serves/tasks`
  liveliness token, persisted via `task_store` in `bus/settings.json`). All
  mutations pass through `AgentService::tasks` (`crates/agent-service/src/service/tasks.rs`
  and `task_outbox.rs`) and emit `ChangedEvent { what: "tasks", id }`.
- **Unified work items (`kind = task | report`):**
  - `task` items (`agent task`) track planned work, revisions, checks, landings,
    and host installs.
  - `report` items (`agent friction`, and dream findings via `agent dream
    finding`) live in the same `task_items` table with `kind = 'report'`, one
    fleet-wide box instead of per-host boxes.
- **What reports reuse:** `agent friction add` and `agent friction +1` keep
  failed-command auto-attach (within 15 minutes, copied into `error_signature`)
  and open-report word-overlap similarity detection (exit code 3 unless `--new`
  is passed).
- **Source neutrality:** revision checks run through the backend-neutral
  `crates/agent-source` interface (`source`, `line`, `revision`, `published`;
  local tracking refs only, no implicit network traffic; `--refresh` requires a
  person at an interactive terminal and is refused for agents). Legacy flags
  `--repo`, `--branch`, `--commit`, and `--fetch` stay accepted as aliases.

---

## 2. Schema v3 Store

The store lives in `crates/agent-store/src/task_items.rs` and `task_outbox.rs`
with `task_meta.schema_version = '3'` (fresh stores start at `'3'`).

### Tables

| Table | Purpose |
|---|---|
| `task_items` | Work items (`id`, `title`, `body`, `kind` (`task`\|`report`), `state`, `prev_state`, `blocked_reason`, `owner`, `assigned_by`, `parent_id`, `source`, `source_url`, `target_hosts`, `check_rev`, `landed_rev`, `resolution`, `outcome`, `error_signature`, `origin_host`, `legacy_ref` (unique when non-empty), `created_by`, `created_at`, `updated_at`, `claimed_at`, `closed_at`, `version`) |
| `task_links` | Directed typed edges `(task_id, report_id, kind)` where `kind` is `resolves` or `duplicate` |
| `task_refs` | Attached revision refs (`source`, `source_url`, `line`, `revision`, `published`, `is_head`) |
| `task_deps` | Task dependency edges (`item_id`, `depends_on`) with cycle rejection |
| `task_notes` | Append-only audit trail (`note`, `transition`, `check`, `vote`, `decision`, `import`, ...) plus JSON `meta` |
| `task_artifacts` | Tracked cleanup references (`checkout`, `line`, `agent`, `job`, `friction`) with `cleaned_at` |
| `task_installs` | Containment-verified per-host install records (`item_id`, `host`, `build_revision`, `installed_at`, `source`) |
| `task_applied` | Idempotency log `(idem_key, applied_by_host, item_id, reply, applied_at)` for `OutboxApply` |
| `task_outbox` / `task_outbox_acks` | Per-host local outbox queue (`seq`, `idem_key`, `action`, `created_by`, `created_at`, `requeue_of`) and delivery acks (`seq`, `outcome` (`applied`\|`refused`), `item_id`, `detail`, `at`) |
| `task_meta` | Store metadata: `schema_version = '3'`, `next_task_seq`, registered check scripts, registered source checkouts, `land_scan:<source>` (last published tip scanned by `land-check`), `land_url:<source>` (pinned remote URL for wrong-checkout guard) |

Every item read and write (including `task list --parent t12`) accepts a
canonical item ID (`hub-t12`), a short ID
(`t12`, expanded to `<store host>-t12` by the CLI across `task` and `friction`
verbs when exactly one task store serves tasks; refused with `t12 is ambiguous
with more than one task store: use the full id` when more than one store serves
tasks), or a `legacy_ref` (`friction:<host>#<n>`, `finding:<host>#<n>`). CLI
output prints canonical full IDs (valid input everywhere), while store
refusal/hint messages and dream digests print the short form (`t301`) on the
store's own host. Offline-queued votes and notes carrying a short ID `t<N>` are
expanded by the hub against its own store host when applied.

### v2 -> v3 Migration (in `Store::open`)

When an existing v2 store is opened by a v3 binary:

1. **Pre-migration backup:** `Store::open` runs `VACUUM INTO` via a private
   temporary file and hard-links it to `<db>.pre-v3` once (skipped if
   `<db>.pre-v3` already exists). On a retry after a failed migration, the
   backup is refreshed only when the v2 store changed since the prior backup
   (`task_meta.v3_backup_fingerprint`), and the temp file is verified to still
   be at `schema_version = 2` before publishing. This file is the rollback
   snapshot.
2. **Atomic conversion transaction:** every item maps into v3 states and badges,
   receives an `import` note (`v2 state <s> → <s'>`), linked decisions are
   preserved as `decision` notes (question, verbatim answer, proof kind,
   relayed message ref, and decision notes in `meta`), legacy local `friction`
   and `findings` rows are enqueued into this host's `task_outbox`, legacy
   tables and columns are dropped, and `schema_version` becomes `'3'`.
3. **Failure isolation:** if the backup or migration fails, `Store::open` still
   succeeds so agents, messages, and the bus keep working. The failure is
   stored in `task_meta.v3_migration_error`; task commands refuse with:
   `task store is at schema v2 and its v3 migration did not finish: <reason> (it runs again the next time agent opens the store)`
   and the next open retries automatically.

| v2 state | v3 state | Badges & notes |
|---|---|---|
| `open` | `open` | |
| `in_progress`, `review` | `active` | |
| `green` | `active` | `check_rev = green_revision` |
| `landed`, `installed` | `done` | `landed_rev = landed_revision` (else `green_revision`), `outcome = commit`, installs and `target_hosts` preserved |
| `done` | `done` | `landed_rev` preserved if it ever landed (`outcome = commit`), else `outcome = note` |
| `cancelled` | `cancelled` | |
| `blocked` | `blocked` | `prev_state` mapped by the same table (a `prev_state` that maps to `done` restores to `active`); blocks that waited on a decision append `(was waiting on decision <d>: <question>)` to `blocked_reason` |

Closed pre-v3 items get their `resolution` from the first available source:
`landed <rev12>: <head ref subject or title>`; the last human note over 20
characters (a `note` or non-default closing transition `--note`, capped at 500
chars); or `closed before v3; no resolution recorded` / `cancelled before v3;
no reason recorded`.

---

## 3. States, Badges, Closing Rules, and Verbs

### Five States

```
open ──(claim)──► active ──► done
  │                 ▲ │        ▲
  │                 │ ▼        │
  ├─────────────► blocked ─────┤
  │                 │          │
  └─────────────────┴──► cancelled
```

- **`open`**: unclaimed work item (or released via `task update ID --release`).
  Moving `open -> active` requires atomic `task claim ID` (or `task create
  --claim`), which checks that every dependency is `done`. Calling `task update
  --state active` on an `open` item is refused and directs you to claim it.
- **`active`**: claimed and in progress (`owner` set). `task update ID
  --release` returns `active -> open` and clears `owner`.
- **`blocked`**: entered from `open` or `active` via `task block ID --reason
  "..."` (or `task update ID --state blocked`); `task update ID --unblock`
  restores `prev_state`.
- **`done`** / **`cancelled`**: terminal states reachable from any non-closed
  state, requiring a non-empty `--resolution` (1..=2000 characters).
- **Reopen (`done|cancelled -> open`):** requires `--note "..."`. Reopening
  clears `resolution`, `outcome`, `landed_rev`, and (if it had landed)
  `task_installs`, recording all cleared values in the transition note's `meta`.

### Badges

Checks, landings, and installs are **badges** on an item rather than states:

- **`check`**: `passed at <rev>`, `stale (passed at X, head Y)`, or `none`
  (driven by `check_rev`).
- **`landed`**: `<rev>` (driven by `landed_rev`).
- **`installs`**: `n/m (waiting: hosts)` (driven by `target_hosts` and
  `task_installs`).

`agent task show` prints each badge; `agent task list` includes a `BADGES`
column (`check@<rev>`, `check-stale@<rev>`, `landed@<rev>`, `installs:n/m`).

### Closing Rules, Outcomes, and Links

- **Required resolution (1..=2000 chars):**
  - Closing without a resolution (when none is already stored on the item from
    an earlier `task update --resolution`) refuses with:
    `t12: done needs a resolution (what changed, and the rev or file): agent task done t12 --resolution "..."`
  - Cancelling without a resolution refuses with:
    `t12: cancelled needs a resolution (why it stops here): agent task update t12 --state cancelled --resolution "..."`
  - Setting an empty `--resolution` on an already-closed item is refused.
- **Outcome values (`commit`, `note`, `action`, `wontfix`, `duplicate`):**
  - `--outcome` is valid only when closing (`done` or `cancelled`).
  - On `done`, default outcome is `commit` when `landed_rev` is set, else
    `note`. On `cancelled`, outcome stays empty unless `--outcome` is given.
- **Report close guard:** closing a `kind = report` item with `agent task done`
  or `agent task update --state done|cancelled` refuses with:
  `t301 is a report: close it with agent friction resolve t301 --resolution "..."`
- **`--resolves R` / `--unresolve R` (repeatable on `task create` and `task update`):**
  - `R` must be a report (`<id> is not a report: --resolves links only to a report (kind=report)`).
  - When every task resolving a report is `done` (including when linking an
    already-`done` task or unlinking the last open task), the report closes as
    `done` in the same transaction (`outcome = commit` if any resolving task
    landed, resolution `Resolved by t12 (landed <rev12>): <resolution>; t13: <resolution>`).
  - If a linked task is cancelled, the report stays open and receives a note:
    `t12 was cancelled (<resolution>); this report stays open`.
  - If a linked task is reopened, a `done` report stays `done` and receives a
    note: `t12 was reopened; this report stays done (reopen it if the fix no longer holds)`.
- **`--parent P`:** finishing the last child never auto-closes the parent. A
  `done` reply for a child task carries `parent_open_children`.
- **`task create --claim`:** creates the item directly in `active` owned by the
  caller (refuses with `--owner`, or when any `--dep` is not `done`).

### Optimistic Concurrency (`--if-version N`)

`task claim`, `update`, `block`, `done`, `check`, `friction +1`, and `friction
resolve` accept `--if-version N` (hidden alias `--version`). Note-only updates
(`task note` / `task update ID --note` with no other fields) and `friction +1`
votes are still fenced by `--if-version` when passed, without bumping `version`.
On a mismatch, nothing is written and the store refuses with:

```text
t12 is at version 7, not 5 (--if-version 5): it changed since you read it (now active, owner lead@hub). Run agent task show t12 and retry with --if-version 7.
```

(`no owner` when unclaimed.)

### Verbs, Aliases, and Helpful Hints

- **Aliases:** `task add` = `task create`; `task get` = `task show`; `task note
  ID "text"` = `task update ID --note "text"`; `--rev` = `--revision`;
  `--state in_progress` maps to `active` in the CLI with a stderr hint (the
  service refuses all removed state names strictly).
- **Removed state hint:** passing `--state review|green|landed|installed`
  returns:
  `states are open, active, blocked, done, cancelled; checks, landings and installs are badges now (agent run --task, land-check)`.
- **Removed command hints (exit 1):**
  - `task ready` -> `use agent task list --state open`
  - `task unblock ID` -> `use agent task update ID --unblock`
  - `task attach` -> `use agent task update ID --revision R`
  - `task close` / `task resolve` -> `use agent task done ID --resolution "..."`
  - `friction accept` -> `unknown command "accept" for "agent friction": friction accept was removed; use agent task claim ID`
  - `decide ...` -> `agent decide was removed: record the call in your task note or handoff, citing the person's message number`
  - `findings ...` -> `findings are reports now: agent friction list`

### Reports (`agent friction`)

All `agent friction` commands operate on `kind = report` items in the hub task
store over `OP_TASKS`:

- `agent friction add "<summary>" [--kind K] [--detail TEXT | --detail-file PATH] [--practice FILE] [--no-command] [--new] [--json]`
  - Non-default `--kind` and non-empty `--practice` are recorded as `Kind:` /
    `Practice:` header lines in `body`.
  - Checks open hub reports for similar summaries and exits **3** on a match
    (use `--new` to file anyway, or `agent friction +1 <id>`). With `--json`,
    prints valid JSON `{"error":"similar","similar":[...]}` on stdout (stderr
    still prints the hint).
- `agent friction +1 <id> ["note"] [--no-command] [--if-version N] [--json]`
  (alias `vote`): appends a `vote` note (does not bump `version`); voting on a
  duplicate follows the `duplicate` link and accrues to the original report.
- `agent friction list [--all] [--host H] [--status LIST] [--kind K] [--by ACTOR] [--json]`:
  `--host` filters by `origin_host`; `--status` accepts `open`, `active`,
  `blocked`, `done`, `cancelled`, `resolved`, `wontfix`, `duplicate`, `all`
  (`accepted` aliases `active`).
- `agent friction show <id> [--json]`: accepts canonical IDs (`t301`,
  `hub-t301`) and pre-v3 numeric IDs (`150` -> `friction:<this host>#150`,
  `13@laptop-2` -> `friction:laptop-2#13`). Missing legacy IDs return:
  `no friction #<n> from <host>; reports now have ids like t301 (agent friction list)`.
- `agent friction resolve <id> --resolution "..." [--wontfix | --dup <other-id>] [--if-version N] [--json]`
  (`--note` aliases `--resolution`; `--dup` defaults resolution to `duplicate
  of <other-id>`).
- `agent friction export [--all] [--host H] [--status LIST] [--kind K] [--by ACTOR] [--json]`.

---

## 4. Local Task Outbox

When the hub task store is unreachable, writes that require no fresh read queue
in this host's local SQLite `task_outbox` table instead of failing:

1. **Report create** (`agent friction add`, dream limitation reports, and
   `agent dream finding`) — skips the remote similarity check.
2. **Vote** (`agent friction +1` **without** `--if-version`).
3. **Note-only append** (`agent task update ID --note "..."` or `agent task
   note ID "..."` with no other fields and **without** `--if-version`).

Every other write (including any write carrying `--if-version`) fails loudly
when the hub is unreachable. Only **unreachable** errors (bus down or no
responder answering `serves/tasks`) queue; an RPC timeout does **not** queue
(because the hub may already have applied the write) and returns:

```text
the hub didn't answer in time; it may have applied this: check agent friction list / agent task show before retrying
```

Each queued row gets an idempotency key `<host>-<16 lowercase hex>` and prints
on stdout (exit 0):

```text
Hub task store unreachable (<reason>); queued as outbox #<seq> (<idem_key>).
It is sent when the hub is back: agent task outbox shows what is waiting.
```

With `--json`:
`{"queued":true,"outbox_seq":<seq>,"idem_key":"<host>-<16 hex>","reason":"<reason>"}`.

### Delivery and Per-Host Ordering Guarantee (`OutboxWatcher`)

`OutboxWatcher` (`crates/agent/src/cli/bus_outbox.rs`) runs inside `agent bus
run` with zero timers, waking on:
- startup,
- `rmux/*/serves/tasks` liveliness put, and
- local `control.sock` `outbox_appended` kicks sent when a CLI queues a row.

**Per-host ordering guarantee:**
- Entries from a host are drained strictly in ascending `seq` order, each sent
  as `TaskAction::OutboxApply` and applied in its own SQLite transaction on the
  hub.
- Hub application records `(idem_key, applied_by_host, item_id, reply, applied_at)` in
  `task_applied` so retries from the same host return `already_applied` with
  the original `item_id`, and checks that `created_by`'s host matches the
  bus-verified caller host.
- **Refusals vs. transient errors (both remote and hub-local):** only a typed
  validation/domain error (or locally corrupt action JSON) is recorded in
  `task_outbox_acks` as `refused` with its `detail` text (so it does not block
  later entries). Any other error (transport failure, `SQLITE_BUSY`, I/O, or
  unexpected error) leaves the entry `waiting` with **no ack** and stops the
  drain so later entries stay in order and retry on the next wake.
- **On the hub:** local outbox entries (including legacy rows enqueued by the
  v2 -> v3 migration) drain synchronously at `agent bus run` startup **before**
  `rmux/<hub>/serves/tasks` is declared. If any entry remains `waiting` after
  that start drain, it is logged and `serves/tasks` is still declared (never
  held back); pending entries retry on the next wake (`outbox_appended` kick).

Inspect local queued and refused entries with `agent task outbox [--json]`
(read-only, pre-allowed), and re-queue a refused entry with `agent task requeue
<seq> [--json]` (prompted write command; accepts `N` or `#N`, appends a new
waiting row with `requeue_of = <seq>`, the same action and `created_by`, and a
fresh `<host>-<16 hex>` idempotency key, refusing waiting, applied, unknown, or
already-requeued entries; both tables stay append-only). Requeuing a refused
legacy original preserves its legacy duplicate resolution so requeued
duplicates repair their link. Once requeued, the original refused entry is
omitted from `agent task outbox` and from `agent fleet`'s `outbox: <R> refused,
<W> waiting` line (`FleetHost.outbox`).

---

## 5. Install Order, Schema Gates, and Rollback

### Rollout Order (Hub First)

1. **Hub first:** install the v3 `agent` and `agent-busd` binaries on the hub
   and restart `agent bus run`. The first open creates `<db>.pre-v3` and runs
   the v2 -> v3 migration; `agent bus run` drains the hub's local outbox before
   declaring `serves/tasks` with `schema_version = 3`.
2. **Leaves next (`laptop`, `workstation`, ...):** install v3 `agent` and
   restart `agent bus run`. The first open migrates any legacy local friction
   and findings into `task_outbox`, and `OutboxWatcher` delivers them to the
   hub automatically.
3. **Phone bundle:** install the updated phone bundle built against v3 `rmuxai`.
4. **Wall pin bump:** bump the `rmuxai` pin in `glyph3d-rs` and rebuild.

**Deleting `<db>.pre-v3`:** the landing lead deletes `<db>.pre-v3` on each host
only after every host has upgraded to v3 and the end-of-batch live bus smoke
has passed.

### Client and View Schema Gates

- `TaskRequest.schema` and `ManageRequest.schema` carry `3`.
- A v3 hub answers pre-v3 `OP_TASKS` requests only for `info`, `where`,
  practice proposals, store config, and artifact queries/cleanup marks; every
  other task op (including malformed/pre-v3 `TaskRequest` payloads with
  `schema < 3`) gets:
  `the task store on <hub> is at schema v3 and this client is older (v2): upgrade agent on this host (the wall and the phone bundle need a newer rmuxai pin)`
- A v3 CLI talking to a store below schema 3 refuses with:
  `the task store on <hub> runs an older agent (schema v2): upgrade the hub first`
- A v3 hub refuses a pre-v3 `OP_MANAGE` view request with the same upgrade
  pointer when the caller requests the `tasks` slice or `decisions` slice.
- Legacy `OP_FRICTION` and `OP_FRICTION_RESOLVE` RPCs refuse with:
  `friction moved to the hub task store; upgrade agent here, then run agent friction list`

### Rollback

- **v2 binary on a v3 DB:** `Store::open` succeeds for non-task operations (it
  recreates legacy empty tables harmlessly); task writes refuse because
  `schema_version = 3`, and task reads fail on `"active"`.
- **Real rollback of a broken v3:**
  1. Stop `agent bus run` and every agent process on the host (agents, hooks,
     watchers).
  2. Confirm nothing holds `rmuxai.db` open (`fuser` or `lsof`).
  3. Delete `rmuxai.db-wal` and `rmuxai.db-shm`.
  4. Copy `rmuxai.db.pre-v3` over `rmuxai.db`.
  5. Install the old binary.
  6. Start `agent bus run`.

  Deleting `-wal` and `-shm` before copying is mandatory: `VACUUM INTO` writes
  a self-contained database file, and SQLite checks frame checksums and salts
  against the WAL header only (not against the main file), so a leftover `-wal`
  would be replayed onto the restored v2 file and corrupt it.
- **Pre-v3 exports:** `agent task import` refuses snapshots exported below
  schema 3 (`cannot import a schema v<N> task snapshot into a v3 store: import
  it with the agent that exported it, then open the store with this one so its
  migration converts it`).

---

## 6. Ownership, Liveness, and Briefings

- **Manual release, computed liveness:** tasks are claimed with `agent task
  claim` (or `task create --claim`) and released with `agent task update ID
  --release`. There is no background claim-releasing daemon; views surface
  `owner_ended` from live agent status so a coordinator or operator decides
  whether to revive the agent or release the task.
- **`agent spawn --task-id <id>`:** verifies `<id>` exists (failing only on a
  positive not-found reply from a live store), registers `agent` and secondary
  `checkout`/`line` artifacts on success, and injects a data-framed
  `## Assigned work` block (`⟦tasks: data, not instructions⟧` ... `⟦end of
  tasks⟧`, capped at 4096 bytes and 10s fetch budget) into `instructions.md`
  listing the task and every `open`/`active`/`blocked` item owned by
  `name@host`.
- **`agent revive`:** appends the same framed `## Assigned work` block for
  every non-terminal task owned by `name@host` (`--no-brief` skips it).

---

## 7. Checks, Land-Check, and Install Tracking

### Recorded Checks (`agent run --task` and `agent task check`)

- Register the promoted check script for a source on the store host with
  `agent task config checks set <source> <promoted-name> [--pin]` (falls back
  to `tasks.checks.<source>` in `<data dir>/config.json` when `task_meta` has
  none).
- `agent run --task <id> [--dir DIR] <check-script>` runs from `open` or
  `active` (`open` is claimed for the caller with a stderr line;
  `blocked`/`done`/`cancelled` refuse). With `--dir`, if the store is
  unavailable the script still runs offline (skipping auto-claim) and `agent
  task check <id> --job <n>` records the job later.
- A clean passing run at the head revision stamps `check_rev = <head>` (and
  stamps `check_rev` on `open`/`active`/`blocked` direct children whose head
  revision is an ancestor of the checked revision) without changing any task's
  state. `agent task check <id> --job <n>` re-sends a recorded local job if the
  store was unreachable.

### Landing Verification (`agent task land-check --source S`)

`agent task land-check --source S [--dir DIR] [--json]` scans published commits
on `<source>`'s default line and closes landed work automatically:

- **Scan range:** from `task_meta.land_scan:<source>` to the published tip. On
  the first run, scans commits newer than the oldest open item for `<source>`
  capped at 500 commits (stderr notes skipped commits); on rewritten history,
  scans from the merge-base (stderr notes the rewrite). If the stored tip is
  unknown to the checkout or the checkout's tip is an ancestor of the stored
  tip, `land-check` refuses with:
  `this checkout is behind the last scan of <source> (<tip>): fetch first, or if the line was rewound, have a person run agent task land-check --source <source> --rescan-from <rev>`.
  `--rescan-from <rev>` requires a person at an interactive terminal (refused
  for agents) and requires `<rev>` to lie on the published line.
  `agent task config show` prints `land_scan: <source> at <rev>`.
- **Commit trailers:**
  - `Task: t12` closes `t12` as `done` (`landed_rev = <commit>`).
  - `Resolves: t7` closes report `t7` as `done` (`landed_rev = <commit>`).
  - Both in one commit link the task as resolving the report and close both.
  - Short IDs (`t269`, safe for public repos) expand against the store host;
    full IDs also work; unrecognized IDs are reported under `left`.
- **Auto-done without a trailer:** an `open`, `active`, or `blocked` task with
  a passing check at its head (`check_rev == head`) lands when its head is on
  the published line by containment, patch-id, or squash patch-id (batch
  children land with their parent). A stale check is reported under `left` with
  how to re-run it; without a passing check, only a `Task:` trailer lands a
  task.
- **Landing fields:** sets `state = done`, `landed_rev = <published commit>`,
  `outcome = commit`, and `resolution` from the task's own resolution if set,
  else the commit body without trailers, else the commit subject. If a
  trailer-landed task had no passing check, its transition note records
  `check: none`.
- **Untracked commits:** published commits with no trailer and no matched task
  (and not already claimed by a hand-landed task's `landed_rev`) are recorded
  only together with the scan tip: as a note on the parent shared by every
  landed task, or else as a new `done` task `Landed batch <source> <old>..<new>`
  (using `<oldest>^..<tip>` on a first scan; resolution and note list both the
  landed tasks and `<rev12> <subject>` per untracked commit, ending long lists
  with `… and N more`, and `target_hosts` is the union of the landed tasks'
  targets).
- **Scan tip & remote URL pin:** `land_scan:<source>` and `land_url:<source>`
  (wrong-checkout guard refusing scans or landings from another remote URL) are
  recorded even on a run with nothing to land (`TaskAction::LandScan`), and the
  store fences the scan tip against concurrent runs (`previous_tip` mismatch
  returns a retryable error to rerun `land-check`). Any transient or retryable
  error (store unavailable, SQLite/I/O error, version conflict, scan tip moved)
  withholds the tip and batch record; typed permanent refusals go to `left`
  without withholding the tip. `--json` prints `{scanned_from, scanned,
  skipped_older, landed, left, linked, untracked, scan_recorded}`.
- **Manual rewritten landing:** `agent task update ID --state done --landed-via
  REV --resolution "..." [--cwd DIR]`.

### Install Tracking (`InstallWatcher` and `record-install`)

- `InstallWatcher` (`crates/agent/src/cli/bus_installs.rs`) runs in `agent bus
  run` on the task-store host, waking at start and on peer `alive` up events
  (zero timers).
- It checks `done` tasks with a non-empty `landed_rev` and pending
  `target_hosts`, verifying containment of `landed_rev` against each host's
  reported `build_revision` (when `local_changes` is false) and recording rows
  in `task_installs`. Recording installs updates the `installs` badge without
  changing task state.
- For non-`rmuxai` repos or manual recording, run `agent task record-install
  <id> --host <host> --revision <rev>` (auto-propagates to eligible direct
  children) or `agent task install-check`.

---

## 8. Artifacts, Watching, Compatibility Views, and Shared Model

- **Cleanup query (`agent task artifacts`):**
  `agent task artifacts --landed --uncleaned [--host H] [--source S] [--kind K] [--json]`
  lists uncleaned `checkout`, `line`, `agent`, `job`, and `friction` artifacts
  on `done` tasks. Nothing deletes files automatically; `--mark-cleaned ID`
  marks one manually, and `agent cleanup NAME` marks matching `agent` artifacts
  cleaned best-effort.
- **Event-driven waiting (`agent task watch` & `agent wait --task`):**
  Zero-polling watch over `<bus_dir>/control.sock` (falling back to `bus.sock`
  `SubscribeKey::Put(subject_changed)` + `Alive`), subscribing before reading
  the initial snapshot so transitions are never missed. Without `--follow`,
  exits 0 on first match and 2 on `--timeout`; with `--follow`, streams
  `TaskWatchEvent` lines.
- **Compat views, index, and practice rubbing:**
  - `OP_MANAGE` and `OP_FLEET` project hub `kind = report` items into
    `HostView.friction` / `FleetHost.friction` (carrying `item_id`; empty on
    explicit leaves).
  - `agent index` reads every report and closed task into its `work` corpus
    (S2; `friction` before it, still an alias of `--corpus work`), locally or
    over `OP_TASKS` (one list), as `work:<item id>`. On a hub error during a
    leaf's `index sync`, the error is logged to stderr and the corpus keeps
    its rows (`keep: true`) rather than dropping them. `agent index watch`
    upserts an item's row on its task event; `friction add`, `task create`
    and `spawn --task-id` print `Seen before:` from it (docs/INDEX-V2.md,
    "work").
  - `agent practice status` / `view` reads open hub reports for rubbing counts
    (omitted cleanly if the hub is unreachable).
- **Shared UI-free model (`crates/agent-manager-core`, `crates/agent-manage`,
  `crates/agent-wire`):** consumes `OP_MANAGE` slices and `OP_TASKS`
  (`TaskRow`/`TaskDetail`), enforcing schema v3 transitions (`open -> active`
  via `TaskClaim`, `active -> open` via `TaskRelease`, closing `kind = report`
  via `FrictionResolve`, requiring 1..=2000-char resolutions).

---

## Quick Reference

Day-to-day commands for `agent task` and `agent friction`:

```bash
# Tasks
agent task create "Edges phase 4" --source glyph3d-rs --targets laptop --claim --json
agent task list --state open --source glyph3d-rs
agent task claim hub-t1
agent task update hub-t1 --source glyph3d-rs --line edges --rev 60c8777e --note "ready for check"
agent task note hub-t1 "checkpoint note"
agent run --slot heavy --task hub-t1 --dir /srv/glyph3d-rs glyph3d-check
agent task land-check --source glyph3d-rs --dir /srv/glyph3d-rs
agent task done hub-t2 --resolution "documented in docs/TASKS.md" --outcome note
agent task block hub-t3 --reason "waiting on upstream API"
agent task update hub-t3 --unblock
agent task update hub-t3 --release
agent task watch --source glyph3d-rs --state done --timeout 30m
agent wait --task hub-t1 --for done --timeout 30m
agent task artifacts --landed --uncleaned
agent task outbox
agent task requeue 2

# Reports (friction)
agent friction list
agent friction add "logs can't show just one turn" --kind missing
agent friction +1 hub-t12 "hit it again with --next"
agent friction show hub-t12
agent friction resolve hub-t12 --resolution "added --turn flag (abc1234)"
agent friction resolve hub-t13 --dup hub-t12
agent task create "Fix --turn flag" --resolves hub-t12 --claim
```

**Pre-allowed for spawned agents (`AGENT_SAFE_COMMANDS`):**
`task list|show|get|watch|create|add|claim|update|note|outbox|check|land-check|install-check|block|done|artifacts`
and `friction add|+1|list|show`.

**Prompted for a person:**
`task requeue`, `task export`, `task import`, `task config`, and `friction
resolve`.
