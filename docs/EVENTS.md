# Agent session events

rmuxai reads every agent session the host can see, whether rmuxai spawned it or not,
and serves what each one did as one stream of events. It is the only parser of the
harnesses' transcripts: `agent logs`, `agent transcript` and any display (a 3D viewer,
a script) read these events and never a transcript itself.

Events are one per thing that happened: a prompt, a thinking block, a reply, a tool call.
They are never pre-grouped. Each carries the turn (prompt) it belongs to, so a reader may
group them; none has to.

The types are in `crates/agent-transcript/src/events.rs`; the Session is
`agent_discovery::Session` (`crates/agent-discovery/src/sessions.rs`).

## Commands

- `agent sessions [--json] [--all|--limit N] [--since when] [--project p] [--harness h]
  [--workgroup|--local] [--dirs]`: the agent sessions on the host, newest first: the newest 25
  in the table, and with `--json` every one unless `--limit` says how many (each session with
  its subagents; `agent help sessions` has the filters' rules). That includes workgroup agents (spawned by rmuxai, with a name, parent
  and status) and local transcripts that no workgroup owns (a plain Claude Code, agy or Kimi
  session). Both kinds have the same fields; `workgroup` says which one a session is.
  `--json` prints an array of Sessions. `--dirs` prints the directories it scans instead
  (`--dirs --json`: `[{harness, path, origin: config|default, exists}]`). `docs/ARCHITECTURE.md` ("Sessions") says where each
  field comes from and how status is decided.
- `agent transcript <name[@host]|session-id|path> [--follow] [--from <byte>] [--until <byte>]
  [--requests]`: one session's events, as JSON lines. The session is a workgroup agent's
  name (its current transcript, or `name@host` on another bus-linked host), a session id or
  the start of only one, or a transcript's path. Remote `name@host` reads use `OP_TRANSCRIPT`
  (paged) or `stream.sock` `transcript/<name>` (`--follow`, auto-reconnecting via
  `watch_links`) in the uniform bounded, serving-host-scrubbed shape below; local reads keep
  their full shapes. (`agent events` is the bus's status feed, not this; `agent events --all-kinds`, its
  every kind, is in `docs/ARCHITECTURE.md`, "Every kind of event".)
  - `--from` resumes after the line at a byte offset: the `at` of the last event the reader
    holds that isn't a provisional reply (see `say`). That line's events are not sent again
    (a line's events are always sent together); what follows is numbered and turned as the
    whole stream is, and updates to events of earlier lines still come. Such an update is
    sent whole even though its add lies before `--from`, where the reader may never have
    seen it: it is the event's current state either way. The parser reads the lines before
    to know them.
  - Under `--from`, `at` and `line` are absolute in the file, as in a whole read (the
    parser reads from byte 0 anyway), and `seq` is the whole stream's: the first event sent
    has the `seq` a whole read gives it, not 0.
  - `--until` leaves out the lines that start at or after a byte offset, so `--from A
    --until B` reads the lines after A's and before B: a history window. Not with
    `--follow`. The parser still reads on to the transcript's end, so an event of the
    window whose branch a prompt past `--until` abandons is sent with `"abandoned": true`
    already (see Framing); nothing past the window is sent.
  - `--follow` keeps reading as the transcript grows, polling every 250ms and never
    reading a line that isn't whole yet, until interrupted or the reader closes the pipe
    (both exit 0; a closed pipe is noticed within a poll, with nothing to write). A
    transcript removed, replaced by another file, or rewritten in place ends it with an
    error. A session that runs is listed with its transcript's path before the file exists
    (Claude Code writes it at the first prompt): `--follow` waits for the file, as `tail -F`
    does, then streams it from its start, session line first; without `--follow` that is an
    error that says so. A missing transcript of a session that has ended is an error, and
    a wait ends with one when its session ends first.
  - `--requests` adds the model-request channel; it is off by default. Request events
    number their own `seq` from 0, so a conversation event has the same `seq` with or
    without it.

## Framing

JSON lines. The stream opens with `{"type":"session", …Session}`, describing the session as
of the end of the initial read. After that come `{"type":"event", …Event}` lines, plus a new
`session` line whenever the session changes (title, model, status: any field but `size`,
`mtime` and `status_at`).
- The opening line's metadata is what `agent sessions` read of the transcript's head and
  tail. The title, model, version, branch and agent name then come from the lines the
  stream read, so a `session` line right after the initial read may correct it (a title
  older than the tail). A known value never becomes empty. A `--until` window keeps the
  opening line.
- A later line's `size` is how far the stream has read.
- Under `--follow`, status is the owning agent's last report (an agent of the store the
  command runs from, read every 2s), and otherwise a full resolve as `agent sessions` does
  it, reconciled with the harness: every 30s, backing off to 5 minutes while the transcript
  doesn't grow.

Nothing is ever reordered. An event that changes later (a tool's result lands, a provisional
reply is confirmed) is sent again with the same `id` and `"op":"update"`: the whole event,
with the `at`, `line` and `ts` of the line that changed it. When one line adds an event and
updates an earlier one, the add comes first.

A Claude prompt that is edited and sent again (Esc to edit it, or a rewind to an earlier
prompt) leaves the old one in the transcript, with everything that answered it: a branch the
model never sees again. When the new prompt arrives, every event of the old branch is sent
again as an update with `"abandoned": true`, in transcript order, after the new prompt's
own add; a later update of one of them (a background call that reports back) keeps it. A
reader that folds updates (a whole read) therefore sees the branch abandoned where it was
added, and one that follows the stream sees it change as the person resends. A `--until`
window that ends between the two marks the window's events itself, so a reader paging back
sees the branch abandoned too. Show such
events dimmed, or drop them. The new prompt keeps the old one's turn index; its turn id is
its own. A prompt before the last compaction is never abandoned. agy and Kimi events are
never abandoned.

## Session

```jsonc
{ "session_id": "…", "harness": "claude|agy|kimi", "path": "…", "size": 0, "mtime": "…",
  "cwd": "…", "project": "…",  // the first cwd the session recorded, never the storage folder name
  "title": "…",                // the latest title the harness recorded (Claude: a custom title wins over an AI one)
  "agent_name": "…",           // the name the harness recorded for the session (Claude's agent-name)
  "model": "…", "version": "…", "git_branch": "…",
  "workgroup": { "name": "…", "parent": "…", "store": "…", "host": "…" },  // null if no workgroup owns it
  "status": "idle|processing|waiting|error|ended|unknown", "status_at": "…",
  "end_reason": "quit|gone|replaced|finished|parent|closed",  // only with "ended": how it ended
  "parent_session": { "session_id": "…", "tool_id": "…" },  // set on a subagent's session
  "continued_in": "…" }
```

- `session_id` is the harness's id: Claude's session uuid, agy's conversation id, Kimi's
  uuid (without `session_`). A subagent's is its own: Claude's `agent-<agent id>` (its
  transcript's name, in the session's `subagents/` folder or, for a workflow's agent, in
  `subagents/workflows/<run>/`; where both hold one agent id, the top one is the
  session), agy's conversation id, Kimi's `<uuid>:<agent>`.
- `tool_id` is the call that started the subagent, where the harness records it (Claude's
  meta.json `toolUseId`); absent for agy and Kimi.
- `workgroup.parent` is absent when a person spawned the agent.
- `status` and `end_reason` are the canonical status/reason values defined in
  `crates/agent-base/src/types/status.rs` (`docs/ARCHITECTURE.md`, "Statuses and end reasons");
  `docs/ARCHITECTURE.md` ("Sessions") says where each session's comes from. `ended` always
  carries an `end_reason`: `quit` (the CLI ended it and
  said so), `gone` (its process isn't running and nothing recorded it ending), `replaced`
  (its agent went on in a newer session), `finished` (a subagent that finished its task),
  `parent` (a subagent whose parent session ended), `closed` (its agent was cleaned up).
- A live workgroup agent whose CLI hasn't written a transcript yet (or keeps none) is listed
  with an empty `path` and `harness` set to its backend.

## Event

```jsonc
{ "id": "…",                      // stable: a tool's tool_use id; otherwise "<record uuid>#<block index>"
                                  // (no uuid: agy "step_<step_index>#<n>", Kimi "L<line>#<n>")
  "op": "add|update",
  "seq": 0,                       // 0-based position in the transcript's stream, the same in every
                                  // read of it (the request channel numbers its own)
  "at": 0, "line": 0,             // byte offset and line index of the source line
  "ts": "…",
  "turn": { "id": "…", "index": 0, "derived": false },  // the prompt this event belongs to
  "agent": "…",                   // the subagent id, on a subagent's own events (Claude: its agentId;
                                  // agy and Kimi, which record none: its session_id)
  "abandoned": true,              // only on an event of a branch the conversation left (Claude: a
                                  // prompt edited and sent again, and what answered it); see Framing
  "kind": "prompt|think|say|tool|system|request",
  "<kind>": { … } }               // exactly one, matching kind
```

### Kinds

- `prompt` `{text, origin, command?, images?}`: every message into the agent.
  - `origin` is one of `human`, `queued` (sent mid-turn), `delivered` (rmuxai's held
    delivery), `task-notification`, `peer`, `command` or `system` (the harness's own: a
    scheduled wakeup, an idle notice, a hook's feedback).
  - One message can hold several task notifications; each completes its own call.
  - A mid-turn message carries the current turn's id.
  - A slash command has `command: "/name"` and `text: "/name args"`. A shell escape a
    person typed (Claude Code's `! cmd`) has `command: "!"` and `text: "! cmd"`. `images`
    is `[{media_type, data}]`, with the base64 data whole.
- `think` `{text?, redacted?}`: a redacted block (signature only) is still an event.
- `say` `{text, final?, provisional?}`: text the agent wrote.
  - `final` marks a turn's closing reply: the last text of a message whose stop reason ends
    the turn. A reply with no stop reason in a Claude main transcript was cut short and is
    never final. A Claude subagent's reply that Claude Code 2.1.251-2.1.306 gave no stop
    reason is marked final by an update once its turn ends with nothing more from the
    model.
  - A provisional final reply comes from the Stop hook before the transcript holds it. When
    the transcript's own copy lands, it is sent as an update of the same `id`. That id is
    `<promptId>#final`, and `<promptId>#final<n>` for the nth Stop of a turn (a held
    delivery continues it), which pairs with the turn's nth final reply
    (`transcript.Finals`).
  - `agent transcript` sends one for a Claude agent of the store it runs from (the hook's
    text is the agent's `_result`). It isn't in the transcript, so it takes no `seq` of its
    own: it carries the `seq` of the event after it. Its `at` and `line` are where the
    transcript's copy will land, so a reader doesn't resume `--from` it. A read that
    starts after the copy landed has no provisional reply, just the copy, as an add.
  - A reader that resumes drops the provisional replies it holds: one whose copy hasn't
    landed is sent again, and one whose copy landed while the reader was away comes back
    as that copy, an add, which a kept provisional reply would duplicate.
  - The copy is the turn's next final reply, or its next reply with the same text (a
    reply that isn't final when it lands: no stop reason yet, or a `max_tokens` stop);
    later updates of the copy keep the provisional reply's id. A Stop that hands over
    held messages makes none (the turn goes on), so the first final reply of such a turn
    lands as a plain add, and the next Stop's reply is `#final2`.
- `tool` `{name, input, result?, action, target?, detail?, meta?, file?, sub_sessions?}`: one
  event per call.
  - `result` is `{status: pending|ok|error|interrupted|background, output?, structured?}`. A
    call is added as `pending`, with any `meta` the table reads from its input (an edit's
    line counts); its result, and the `meta` read from that, arrive as an update.
  - `action`, `target`, `detail` and `meta` come from the one tool table,
    `summarize_tool` in `crates/agent-transcript/src/tools.rs`, whose `ToolSummary`
    doc lists each action's `meta`. The Claude and agy hooks' status details and `agent logs` read the same table.
  - `file` `{text, start, total?}` is the target's text as the call saw it (a read: the lines
    it read, from line `start`) or left it (a write: what it wrote; an edit: the whole file
    after it), taken from the result where the harness records it: Claude Code's Read and
    Write results, its Edit and MultiEdit results when they hold the file before the edit,
    and agy's and Kimi Code's reads, whose numbered output gives the lines when every one
    of them is there. `total` is the file's line count when known. A reader shows it rather than reading
    the file, which may have changed since or lie outside what the reader can reach; without
    it, the reader reads `target` itself, against the session's `cwd`.
  - Tools the table calls noise keep `action: "noise"`; readers may hide them.
  - A call that starts subagents names their sessions in `sub_sessions`, in the order its
    result gives them: one for Claude's Agent, one or more for agy's `invoke_subagent`.
    Each one's `parent_session` names the call.
- `system` `{subtype, text?, data?}`: harness records such as turn timing, compaction, API
  errors, interrupts and model fallbacks (`model_fallback`, `data: {from, to}`).
- `request` (only with `--requests`) `{model, params, base?, tail, blobs}`: what one model call
  was sent. Claude Code's `api-request` lines name message hashes that its `api-request-blob`
  lines hold, so this channel is indexable and searchable, and it is a snapshot of what the
  agent saw before it changed anything.

### Bounded RPC paging (`OP_TRANSCRIPT`)

When events are served page-by-page over `OP_TRANSCRIPT` — both to local `control.sock` clients and
remote bus callers (`crates/agent-wire/src/transcript.rs`) — the server enforces one uniform bounded
shape (full shapes stay in local CLI `agent logs` and `agent transcript` only):

- **Served shape & per-field caps:**
  - **No request blobs:** setting `requests: true` on `OP_TRANSCRIPT` is refused with an RPC error
    (use local `agent transcript --requests` for `kind: "request"` blobs).
  - **No `tool.result.structured`:** `tool.result.structured` is always dropped on the RPC path
    (for every `results` mode); `"whole"` and `"once"` keep bounded `tool.result.output`, while
    `"none"` keeps only `tool.result.status`.
  - **Bounded tool & system fields (8 KiB cap):** after serving-host scrubbing, `tool.result.output`,
    `tool.detail`, and `tool.file.text` (kept so file-card views still render capped file previews
    with `start`/`total`) are truncated on a UTF-8 boundary to `<= 8 KiB` with a
    `"... [truncated N bytes]"` footer. `tool.input` and `system.data` are capped to `<= 8 KiB`
    (truncating long string values first to preserve structured keys, falling back to a bounded
    `{"_truncated": true, "_omitted_bytes": N, "preview": "..."}` object). `tool.meta` is capped to
    `<= 8 KiB` (stripping an oversized `patch` with `"patch_truncated": true` and
    `"patch_omitted_bytes": N` while keeping numeric summary fields such as `added`/`removed`).
  - **What stays whole (within the page budget):** scrubbed prompts, replies, thinking blocks, tool
    names and summaries (`action`, `target`, small `meta`/`file`), and the bounded inputs and outputs.

Each reply stays within `max_bytes` (capped below `MAX_TRANSCRIPT_REPLY` with a 256-byte wrapper
reserve) and commits source lines atomically so `next_from` is always a whole-line start:

- **Omitted markers:** if a single event alone exceeds the page budget, or a raw source line exceeds
  the 8 MiB serve line cap, the server emits a compact marker record in its place so paging always
  advances past `at`:
  ```jsonc
  { "id": "…", "op": "add|update", "seq": 0, "at": 0, "line": 0, "ts": "…",
    "turn": { … }, "agent": "…", "abandoned": true,
    "kind": "prompt|think|say|tool|system|omitted",
    "omitted": true,
    "omitted_bytes": 1234567,
    "omitted_reason": "omitted: too large for one page" }
  ```
  - An unparsed raw line discarded over the 8 MiB cap uses `"id": "line-<line>"` on byte-0 reads
    (or `"id": "line-at-<at>"` on mid-file tail reads), `"op": "add"`, and `"kind": "omitted"`.
  - When one source line emits more events than fit even as per-event markers, the line collapses to
    one marker carrying `"omitted_events": N` plus either `"omitted_ids": ["…", …]` (up to 32 ids
    when they fit in the page budget) or `"omitted_first_id"` and `"omitted_last_id"`.
  - **Reader merge rule:** a marker with `"omitted": true` carries no `<kind>` payload. A marker on
    an `"op": "update"` **must not** be merged as an empty update overwriting an earlier full event
    with the same `id` — keep the earlier event's payload (recording that a larger update was
    omitted) rather than blanking it.

- **Tail opening and backward paging (`tail: true`):**
  - Setting `tail: true` (with `from: -1`, `from_seq: -1`; combining `tail: true` with non-negative
    `from` or `from_seq` is refused) scans backwards from EOF (or from `until` when `until >= 0`)
    in bounded 64 KiB chunks (geometric expansion capped at 16 MiB), bounding both backward and
    forward newline searches at `MAX_SERVE_LINE_BYTES + 64 KiB` (emitting a compact `omitted`
    marker if a single line without a newline exceeds that cap) and packing lines into a bounded
    suffix deque so memory stays near `max_bytes` without ever reading from byte 0 unless the page
    reaches the start of the file.
  - Each page returns whole source lines in forward order within `max_bytes`, setting `first_at`
    (the byte offset of the earliest source line covered by this page, or `-1` when empty) and
    `has_earlier` (`true` when `first_at > 0`). Clients scroll backwards by requesting
    `{ tail: true, until: prev.first_at, session_token: prev.session_token }` until
    `has_earlier == false` (requesting `tail: true, until: 0` returns an empty page with
    `first_at: 0, has_earlier: false`). If the file switches or shrinks past `until`, the server
    answers `session_changed: true`.
  - Forward reads and tail responses also carry `next_seq` (the highest `seq` on the last line,
    `-1` when empty) and accept `from_seq` (`>= 0` requires `from >= 0`) for exact `(at, seq)`
    mid-line resume (`e.at < from || (e.at == from && e.seq <= from_seq)`).
  - For mid-file tail reads (`origin_at > 0`), `session_token` encodes
    `<file_gen>@<origin_hex>[;<prov>:<hmac64>]` and line-based fallback IDs switch to byte-offset
    IDs (`B<at>#<i>` for UUID-less Claude records, `B<at>#0` and duplicate `{call_id}@B<at>` for
    Kimi, and `line-at-<at>` for oversized raw lines) so backward pages never collide across
    windows. **Follow with the tail page's token:** when scrolling backward with `until >= 0`, the
    server echoes the caller's tail `@<origin_hex>` in the backward page's `session_token` so any
    returned page's token stays safe to hand directly to a live follow or forward poll. Forward
    follow-up requests carrying `@<origin_hex>` validate `origin_at` as a line start and restart
    parsing at `origin_at` (or hit the warm tail checkpoint keyed by `origin_at`) without reading
    byte 0 — even after a bus restart invalidates the HMAC key on the provisional suffix.
  - **Orphan tool results at page seams & client merge rule:** when a mid-file tail or backward
    page begins after a tool call (`tool_use` / `tool.call`) and includes its settling result
    (`tool_result` / `tool.result` or background task notification), the server emits the orphan
    result as `"op": "update"`, `"kind": "tool"` under the call's stable tool `id` (with empty
    `name` / omitted `input` and the settled `tool.result`). When a client prepends an older
    backward page into already-held newer events, an older page's `"op": "add"` for a tool `id`
    **must not** overwrite a tool `result` (or `sub_sessions`) already held from a newer page's
    `"op": "update"` — merge the older `add`'s call fields (`name`, `input`, call-side summary)
    while keeping the held newer result.
  - `control.sock` `Hello` advertises `"transcript_tail"` and `"transcript_session"` in
    `capabilities`.

- **Addressing by `session_id` and remote access:**
  - `OP_TRANSCRIPT` accepts `agent`, `session_id`, or both (at least one must be non-empty).
  - When `session_id` is empty, lookup remains the fast store-only path (`svc.transcripts(agent)`).
  - When `session_id` is non-empty, the serving host validates it strictly (`1..=96` bytes of
    `[A-Za-z0-9._:-]`, 1..=3 `:`-separated segments each starting with `[A-Za-z0-9]`, no `..`, no
    `.jsonl` suffix) and performs an **exact match only** against the serving host's session index
    (`session_dirs` + `workgroup_agents`, covering store-owned agents, subagent sessions, earlier
    `continued_in` sessions, and unregistered terminal sessions). An optional `claude:`, `agy:`, or
    `kimi:` prefix disambiguates multi-harness collisions; ambiguous IDs (both across harnesses and
    within a single harness) are refused rather than silently picking one.
  - **Local and remote access:** both local callers (through local `control.sock` and local
    `stream.sock`) and linked remote peers (across the bus via `OP_TRANSCRIPT` and
    `transcript-session/<id>`, gated by `OP_TRANSCRIPT` in `--remote-ops`) may read any exact
    indexed session on the serving host by ID (including unregistered sessions already indexed
    fleet-wide). Remote callers receive one uniform generic `not_found` error
    (`no session named "..." on host ...`) for nonexistent, unavailable, or ownership-mismatched
    IDs, and a fixed generic `"internal error serving transcript"` for internal/OS failures (with
    full details logged locally).
  - **Containment and open safety:** prefixes, raw filesystem paths, unindexed IDs, trailing
    symlinks (`O_NOFOLLOW`), FIFOs (`O_NONBLOCK`), and intermediate symlink escapes whose canonical
    path (or nearest existing parent directory when unwritten) leaves `session_dirs` are refused
    with path-free errors. Only paths registered in **this host's own store** skip `session_dirs`
    containment (paths from other binaries' stores never skip it), and every open verifies
    `fstat(2)` `(dev, ino)` against the checked path to close check-then-open races. When both
    `agent` and `session_id` are supplied, the server verifies the session belongs to `agent`
    (current session, `<agent>.transcripts` history, `continued_in` chain, or descendant subagent)
    before opening the file. Scrubbing is mandatory on the serving host.

### Live follow over `stream.sock` (`transcript/<agent>` and `transcript-session/<id>`)

Displays (such as the wall) and `agent transcript name@host --follow` tail a transcript live over
`<bus_dir>/stream.sock` using either `"transcript/<agent>"` (a store-registered agent's current
session, or a session owned by `<agent>` when the start frame names `session_id`) or
`"transcript-session/<id>"` (any exact indexed session `<id>` on the serving host, including
subagents, earlier sessions, and unregistered terminal sessions; fail-fast validated at dial time
and audited in `command_log`). Waiting for an unwritten transcript (`tail: true`) is permitted only for
live sessions owned by an agent in this host's own store, re-checking canonical parent containment
before parking and before the first read. Both services work locally on `stream.sock` and remotely
across the bus (gated by `OP_TRANSCRIPT` in `--remote-ops`), and serve the exact same bounded,
serving-host-scrubbed shape, path-free `TranscriptSession`, and authenticated `session_token` as
`OP_TRANSCRIPT` (`crates/agent-wire/src/transcript.rs`):

- **Start frame (`TranscriptStreamStart`):** immediately after
  `{"op":"dial","host":"H","service":"transcript/<agent>|transcript-session/<id>"}\n`
  (pipelinable in the same write with zero extra round trip), the follower sends one bounded
  (`<= 4096` B) JSON line (unknown fields rejected via `deny_unknown_fields`):
  ```jsonc
  { "from": -1, "from_seq": -1, "tail": false, "max_bytes": 0, "session_id": "", "session_token": "", "talk": false, "results": "whole" }
  ```
  `from_seq` defaults to `-1` (omitted when `-1`) and requires `from >= 0` when non-negative:
  with `from_seq == -1` (matching `OP_TRANSCRIPT`'s `next_from` handoff), the server skips whole
  lines (`e.at <= from`); with `from_seq >= 0`, the server skips exactly
  `e.at < from || (e.at == from && e.seq <= from_seq)` so a drop between two events from one source
  line resumes mid-line with zero loss or duplication. Setting `tail: true` (with `from: -1,
  from_seq: -1`) opens at the bounded tail window (default 256 KiB, capped by `max_bytes` and the
  wire reply cap) via the same 64 KiB backward scan as `OP_TRANSCRIPT`, returning `first_at`,
  `has_earlier`, and an `@<origin_hex>` `session_token` in the opening `"session"` frame, streaming
  the tail events under backpressure, and continuing live; for a live unwritten transcript,
  `tail: true` waits event-driven until the file appears. Setting `session_id` on
  `transcript/<agent>` pins and ownership-checks that session; setting a mismatched `session_id` on
  `transcript-session/<id>` is refused. `requests: true` is refused with a terminal `"error"` frame,
  and any further client bytes after the 1-line start frame are a protocol error (`"bad_request"`)
  that closes the stream. A malformed `session_token` fails with `"error"`; a valid-syntax bad or
  stale HMAC tag ignores only the provisional suffix while preserving `file_gen` switch detection
  and `@<origin_hex>` mid-file resume.
- **Server NDJSON frames (`TranscriptStreamFrame`):**
  - `{"type":"session", ...TranscriptSession..., "session_token":"…", "first_at":0, "has_earlier":false, "scrubbed":true}` — always
    emitted first before any `"event"` line (`first_at` omitted when `-1`, `has_earlier` omitted
    when `false`), and again whenever session metadata or `session_token` changes (always enqueued
    *after* a provisional `#final` `"event"` so a mid-write drop is at-least-once).
  - `{"type":"event", ...}` — exact same bounded scrubbed `Event` or omitted marker as `OP_TRANSCRIPT`.
  - `{"type":"session_changed", "session":{…}, "session_token":"<new>", "from":-1, "scrubbed":true}`
    followed by clean EOF — emitted on stale `file_gen`, unpinned agent transcript switch
    (`/clear`, respawn), or in-place truncation/rewrite.
  - `{"type":"end", "reason":"ended|closed|removed|finished|parent|replaced|…"}` followed by clean
    EOF (`StreamFrame::Fin`) — emitted after flushing any final records when the agent or pinned
    session ends (`replaced` when a pinned agent session's owner switches to a new transcript;
    `finished`/`parent` for subagents driven by `<subagent>.meta.json`, agy subagent descriptors,
    or `rmux/<host>/session` events), distinguishing a clean end from a bare transport EOF (link
    drop / bus restart).
  - `{"type":"error", "code":"bad_request|not_found|refused|io", "message":"<path-free>"}`
    followed by clean EOF — terminal protocol, validation, or I/O failure.
- **Reconnect resume:** followers track `(last_at, last_seq)` (the highest `(at, seq)` of
  non-provisional `"event"` lines) and `session_token` (from `"session"` lines). On bare EOF
  without `"end"`, followers wait event-driven on `watch_links` and redial the same service
  with `{from: last_at, from_seq: last_seq, session_token}` to resume cleanly mid-line without
  reading from byte 0 (when `session_token` carries `@<origin_hex>`) and without duplicating
  pending Claude Stop provisional replies. Immediate reconnect bounds count progress only when
  `(last_at, last_seq)` or `session_token` advances.
- **Slim abandon-only updates:** on a Claude rewind line, the trailing abandon-only updates
  (`"op": "update"`, `"abandoned": true`) omit their unchanged `<kind>` payload fields on bounded
  RPC pages so a large abandoned branch stays compact. Readers apply `"abandoned": true` to the
  existing event for `id` without clearing its stored payload.
- **Session switch, authenticated per-reader provisional cursor, checkpoints & scrubbing:** every
  reply carries an opaque `session_token`. Passing it back on the next page returns
  `"session_changed": true` with the new token and empty `events` if the agent switched transcripts,
  signalling the caller to restart at `from = -1`. For Claude sessions, the token also carries that
  reader's unconfirmed Stop-hook provisional reply state authenticated with an HMAC-SHA256 tag
  keyed by a per-process random key so concurrent readers never interfere with each other, forged
  tokens cannot seed state, and the transcript's own copy still arrives as `"op": "update"` under
  `#final`. Malformed tokens (empty generation, negative offsets, non-positive timestamps, leading
  `+`, Stop index `> 10,000`, or missing tag) are rejected with an RPC error; a syntactically valid
  token whose tag does not match this process's key (e.g. a tampered tag or a bus restart) ignores
  the provisional suffix and treats the call as a fresh read from `from` with no seeded state while
  preserving transcript-switch detection. The serving host's bounded parser checkpoint cache (16
  entries / 16 MiB LRU, no idle TTL) assumes append-only harness logs, verifies cached entries by
  `(dev, ino)`, size, a 64-byte head sample, and a 64-byte tail sample, and never caches parser
  state built from caller-supplied seeded provisional cursors. Scrubbing is mandatory on the serving
  host (including base64 and literal/percent-encoded data-URI images across prompts, tool calls,
  nested JSON strings, session titles, and a `>= 32 KiB` base64 backstop); only session metadata and
  errors are host-path-free (`session.project` is the last component of `cwd` and is omitted when
  `cwd` is `$HOME`), while event content (tool inputs, Bash commands, prompts, file bodies)
  can still contain absolute paths and usernames.

## Rules

- Turn ids come from the transcript (Claude's `promptId` and `turnPosition.promptIndex`) where
  it records them. Otherwise they are derived and marked `derived`; never a silent mix.
  - `promptIndex` counts human prompts, so a turn a task notification or a peer opens has
    its own id but the index of the human prompt before it. A record with a `promptId` and
    no `promptIndex` takes the last index seen in its file, except a shell escape, which
    Claude Code counts as a human prompt: it takes the next (its output's record gives
    that index). A file that records no
    `promptIndex` at all (Claude Code 2.1.221-2.1.278) numbers its turns by counting human
    prompts, as a derived turn does.
  - A subagent's records hold the parent's current `promptId`: its events carry that turn,
    with the index the parent's transcript gives it, or the last index known.
  - An index of 0 means the transcript doesn't say (a subagent whose parent's transcript is
    gone, records before any prompt); a known turn's index is 1 or more.
  - A derived turn's id is the id of the prompt event that opened it, and its index counts
    such prompts from 1.
- A Claude record's own fields say what it is, wherever it has them: `isCompactSummary`,
  `isMeta`, `isApiErrorMessage`, `message.stop_reason`, the `system` record's `subtype`, the
  attachment's `type` and a queued message's `commandMode` (`task-notification` on every
  task notification taken mid-turn), and where a prompt came from, `promptSource` and
  `origin.kind`.
  - Its text decides only for the user records Claude Code writes with no `promptSource`,
    where nothing else tells them apart: the interrupt, exactly `[Request interrupted by
    user]` or `[Request interrupted by user for tool use]` (2.1.251-2.1.316; the
    `interruptedMessageId` some carry is missing on others of the same versions); a slash
    command's `<command-name>`/`<command-message>` markup (2.1.251-2.1.312); a local
    command's or shell escape's echo, `<local-command-stdout>`, `<local-command-stderr>`,
    `<bash-stdout>` or `<bash-stderr>` (2.1.251-2.1.310, which wrote `local_command`
    system records for other commands), a `system` `local_command` event; a shell escape,
    `<bash-input>` (2.1.263-2.1.310); and a `/compact` typed with no markup and no `origin`
    (2.1.257-2.1.310). A record with a `promptSource` is never read by its text: a person
    who types `[Request interrupted by user]` sent a prompt.
  - Messages from other sessions, subagents and channels (`<agent-message>`,
    `<cross-session-message>`, `<channel>`), the `[Cross-session idle notice]` and task
    notifications all carry an `origin` or `promptSource` that says what they are, and are
    read by it, never by their markup.
  - rmuxai's held delivery (`delivered`) is a Stop hook's context that starts with the
    head line rmuxai writes, `A message arrived while you were working:` or `N messages
    arrived while you were working, oldest first:`. The hook's context records nothing else
    about who wrote it.
- `api-request*` lines are never conversation events, only `request` events, and only when asked.
- A subagent's transcript is its own session, linked both ways: `parent_session` on it, and
  `sub_sessions` on the call that started it.
- No text field is ever truncated. Readers decide what to show.
- `crates/agent-transcript/testdata/corpus/` holds the conformance corpus: transcripts with the
  events they must produce. Every parser change passes it. Its README lists the cases and
  the decisions this page leaves open.
