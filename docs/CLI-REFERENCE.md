# The `agent` CLI in detail

The reference half of `CLAUDE.md`, opened when needed. The core (the golden
rule, the core loop, and where things are) stays in `CLAUDE.md`; `agent help
<command>` has every flag. Sections keep their `CLAUDE.md` names ("3.
Wait" and "Who needs a person?" stayed whole in the core, so they have no
detail here), except four headings for what was split: "How it works, in
detail" (from "How It Works"), "The core loop, in detail" (from "The Core
Loop"), "Coordination patterns, continued" (from "Coordination Patterns")
and "When Things Go Wrong: the symptom table" (from "When Things Go
Wrong"). Other hosts and the bus are in `docs/HOSTS.md`, tasks and reports in
`docs/TASKS.md` ("Quick reference"), and the roster in `docs/ROSTER.md`
("Quick reference").

## How it works, in detail

- Everything run under an agent's pane counts as that agent's:
  its messages are tagged `[from <agent>@<host>]`, and what only a person may do
  (`send --force`, `--refresh`, `--rescan-from`) is refused there. The
  processes, not the environment or a terminal, say who runs a command (an
  agent can clear `AGENT_NAME`, and agy runs its commands on a terminal of
  their own), and from the processes a person at that shell looks like the
  agent. Do those from another terminal.
- Status (`idle`, `processing`, `waiting`, `error`, `ended`, `unknown`;
  `agent help status` and `docs/ARCHITECTURE.md` explain each status and end
  reason) comes from the CLI itself for `claude` and `agy`, and from screen
  scraping for other backends. Claude reports through one hook every Claude
  Code session runs (`agent hooks install` registers it in Claude Code's user
  settings; `agent practice apply` installs rules and skills including the
  `agent` skill for detected harnesses; spawn refuses a Claude agent until the
  hook is there), which finds its agent from the running processes, and Claude
  Code's session registry (`~/.claude/sessions/`, each entry proven by pid and
  start time) says which session an agent's pane runs, including one a person
  started there by hand, and one Claude Code moved into a background session
  of its own (the agent goes on in it, event `SessionMoved`). agy's hooks are
  wired at spawn. `waiting` means blocked on a person, e.g. a permission prompt,
  the CLI's workspace trust prompt (Claude or agy in a folder it hasn't
  trusted, which runs no hook: read off its screen, tool `trust`, detail
  `trust: <folder>`), agy's sign-in screen after a reboot when the OS keyring
  is locked (tool `sign-in`, detail `sign-in: agy is not signed in (Select
  login method); a person must sign it in`), or another dialog Claude shows
  on its own, at startup or when a turn ends, that no hook reports (an offer, a
  notice, a picker: read off its screen, tool `dialog`, detail `dialog:
  <title>; Enter picks: <option>`). Keys typed then go to the dialog, so `send`
  holds messages until it is gone. `error` means the last turn failed (a rate
  limit, say) and the agent takes input again. `ended` comes with an end reason
  (`quit`, `gone`, `replaced`, `finished`, `parent`, `closed`), shown as `ended
  (quit)`. What agy's hooks don't report is read off its screen: a permission or
  `ask_question` dialog (`waiting`), and a turn that Esc or Ctrl+C ended, which
  fires no hook (`idle`, detail `interrupted; at its prompt`, source `scrape`).

### PreToolUse hooks and dream confinement

Normal spawned agents have no `PreToolUse` command allowlist or blocker:
`PreToolUse` handles `--interrupt` message delivery for them and otherwise
leaves tool permissions to the harness.

Confined dream and dream-act agents run with `PreToolUse` confinement enabled
(`DREAM_READ_COMMANDS`, read-only `git -C <repo>` commands, and scoped file
paths). In a confined role, `PreToolUse` evaluates a single plain invocation of
the `agent` binary (only `-q`/`--quiet` before the subcommand; no shell chains,
pipes, variables, globs, or non-`/dev/null` redirections) and fails closed if
no decision is printed (`docs/DREAMING.md` and `docs/DREAMING-ACT.md`).

## The core loop, in detail

### 1. Spawn

Spawn sends the optional `[task-file]` as the first message (distinct from `--task-id`, which links the agent to a fleet work item from `agent task`, registers the agent plus any secondary checkout directory and non-default line on success, and injects a compact data-framed `## Assigned work` block into its briefing; a failed spawn registers nothing, only a positive task-not-found fails `--task-id`, and an unreachable store adds a one-line note only when `--task-id` was passed). Without one,
send the first message yourself. It returns once the CLI has started and
says what status it found: "idle" means ready for a message. In a folder
the CLI hasn't trusted, it says the agent is waiting at its workspace trust
prompt: `agent respond <name> approve --expect trust` trusts the folder (a
Claude agent's first message waits for that, then goes in), or respawn with
`--trust-workspace`, which answers it at launch (trusting a folder enables its
own hooks and settings, so only for folders you trust). A Claude agent is
launched with `--settings '{"env":{"CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY":"1"},"skillOverrides":{"auto-mode-setup":"off"}}'`
(its session only, carried across `/restart`): that disables Claude's inline
feedback surveys and `/auto-mode-setup` there, both of which come up when a
turn ends and would cover the input line or take the next message's keys. The agent
starts in the directory you run spawn from (`--cwd DIR` picks another),
with that project's permission settings; `--skip-permissions` bypasses
them (use with caution). `--model <model>` runs the CLI on that model
(claude and agy take one; other backends refuse it), over the bus
too; `agent resume` relaunches on it, and `status -v` shows it.
`--effort low|medium|high|xhigh|max` (the roster's efforts) does the same
for the CLI's reasoning effort: claude and agy take one, others refuse it,
and `resume`, `restart`, `status -v`, and `fleet` carry
it. `--pick KIND` lets the roster choose instead: it ranks every
reachable host's entries as `agent roster pick --task KIND` does, prints
what it chose and why, and spawns that (on another host as `NAME@HOST`,
which needs that host's `spawn` op; spawn says so if it's refused). It refuses `--backend`,
`--model` and `--effort`, and with nothing available says what `roster
list` shows and how to add an entry. `--handoff
<file>` stores the absolute path of the agent's handoff doc as its `handoff`
state key, so `agent restart` knows what to re-brief it from and `agent fleet`
flags it when commits outrun the doc. A spawned or resumed Claude agent gets
`--name <agent>`, so its Claude session carries the agent's name; an agy
agent's conversation is renamed (`/rename <agent>`) automatically once its
first idle turn ends. Inside an agent, name helpers `<yourname>-<role>`.

`--resume <session>` makes the new agent continue a Claude or agy session
that has ended, in the directory it ran in; `-c`/`--continue` picks the
session the CLI's own `--continue` would (Claude: the most recent in this
directory, or `--cwd`'s; agy: the same, falling back to a parent or child
directory), says which (id, title, when last active), and goes on as
`--resume` with it. Either refuses a session still running.

`--termd-ns <ns>` (or `RMUXAI_TERMD_NS`) places the spawned agent in that
`g3d-termd` namespace (default `agents`; `default` is reserved)
and records it on the agent row, so follow-up per-agent commands (`status`,
`fleet`, `send`, `logs`, `attach`, `resume`, `restart`, `cleanup`) resolve
the agent's recorded namespace automatically. `cleanup` kills only the session
in that namespace and leaves the namespace daemon running.

### 2. Send

A held message never goes near a dialog, and arrives whole however long it
is. A turn that ends with no such hook (Esc or Ctrl+C, a deny, a failed
turn) leaves the messages held: a deliverer process that `send` starts types
them in once the agent has sat at its prompt for 10s, and the next `send`
that finds it at its prompt types them ahead of its own message. Neither
types into a person's half-written input: while the agent's input line has
text in it, messages wait (a `send` then says `Held for helper until its
input line is empty`), and the 10s start once it's empty. Text a CLI draws
faint there (dim or grey: a placeholder, agy's mode hint) isn't typed
text. An input line that isn't on screen means something covers it (a
dialog or notice; `agent logs <name> --screen` shows it), and messages wait
for it to go. `agent status helper -v` shows `held: N messages` and what they
wait for, and `agent deliver helper` types them now if the agent is at its
prompt (`agent deliver helper@hub` asks that host over the bus).

`send -f/--file <path>` reads the message body from a UTF-8 file (up to 512
KiB, stripping a leading UTF-8 BOM and one trailing newline and rejecting NUL
or control bytes) instead of passing it on the command line — avoiding shell
quoting and `"$(cat file)"` command substitutions. `-f -` and `--stdin` read
piped stdin (agents running on a terminal stdin get an error instead of
hanging, and should pass `-f <path>`).

`send --now` types the message in at once even mid-turn (Claude takes it at
its next tool boundary, agy queues it for its turn's end), to interrupt;
that is what `send` always does for other backends. While an agent is inside
an active `agent restart` stop/relaunch transition (`stopping` or `restarting`,
capped at 5 minutes so an orphaned phase never holds forever), incoming regular
messages — including `--now` — are held in SQLite (`Held for <name> until its
restart finishes`) instead of failing with `session has ended`, and delivered
once the revived session reaches its prompt; slash commands are refused while
restarting (`currently restarting`) rather than queued as text. Typing refuses
an agent at a dialog (the Enter would answer it; use `agent respond`), and
`send` refuses an agent whose session has ended. Slash commands are always
typed, never held.

Typing into Claude waits for its input box to show the message before
pressing Enter, then checks the box emptied, pressing Enter again (3 in
all) while it still shows the message: a busy Claude otherwise takes an
Enter that arrives with the text for a newline. If the message still sits
there, `send` fails saying so (don't send it again), `agent status` prints
an `unsent:` line, and `agent keys agent-<name> --key Enter` submits it. If the
input box can't be read at all, `send` still types the message but says
`Typed into <name> without checking it was submitted: <why>`, and `agent
status` shows an `unchecked:` line until a turn starts.

Messages from an agent start with `[from name@host]`, so the recipient knows
where to reply. The name is the agent the sending process runs under, as
the processes show it (its pane, or the conversation a Claude background
session carries on), not an inherited `AGENT_NAME`, which only counts
where they show none. Messages from anyone else start with
`[from a person on host]`, or `[from a Claude session on host]` / `[from an
agy session on host]` from an AI CLI a person started (it sets `AI_AGENT`,
`CLAUDECODE=1`, or `ANTIGRAVITY_AGENT=1`). Neither has an
agent record, so the recipient answers in its reply. When the processes
can't be read to say whether an agent sent it (termd's socket there but not
answering, the process's ancestors unreadable), and `AGENT_NAME` isn't set,
the tag is `[from an unverified caller on host]`: it may be an agent, and
should never be treated as a person's words.

Who runs a command is the processes' call. The walk reads termd's agent
panes in the user's own socket directory and the default `agents`
namespace, whatever `G3D_TERMD_DIR` or `--termd-ns` say (it reads theirs
too), once, without retrying. On Linux under a systemd user manager it
first matches the process's cgroup against each pane's: termd keeps each
terminal's processes in a cgroup of their own, which `setsid`, double forks
and `nohup` don't leave. Elsewhere it follows the process's ancestors. The
person checks (`send --force`, `--refresh`, `--rescan-from`)
need a terminal, a walk that finished and found no agent, and no
`AGENT_NAME`, `AI_AGENT`, `CLAUDECODE` or `ANTIGRAVITY_AGENT`. This keeps agents from being
taken for a person by accident; it is no sandbox. Known gaps, each of
which goes by its environment alone:
- a process `systemd-run --user` starts leaves the pane's cgroup, and so
  does an `agent run` job (its own scope), which the pane's ancestry still
  reaches unless the job's process is orphaned;
- on macOS, or Linux without a systemd user manager, an orphan (a double
  fork) leaves the pane's ancestry;
- a command typed into a terminal of another namespace (`agent stage`,
  `g3d`) runs outside every agent pane, which is what keeps a staged
  command a person's when a person presses Enter (and `agent stage --run`'s
  outside the caller's pane too);
- agents in a namespace only a shell profile's `RMUXAI_TERMD_NS` names, or
  in a termd started with a custom `G3D_TERMD_DIR`, are seen only by
  callers whose own config or environment names it too.

In a message from
another host, the tag's host is verified by the bus (the receiving host
puts in the host the call came from, whatever the sender wrote), and the
name is the sender's claim (historical entries from older hosts can still
carry `(host not verified)`). A slash command
(`/compact`, `/model claude-fable-5-1`) is left unmarked whoever sends it,
so the CLI runs it (the host's command log still records who sent it). A message
starting with a path (`/tmp/out.txt is ready`) isn't a command. Claude's
`/model` also saves the model as the default for every new session in the
user's settings: to run one helper on another model, `spawn --model`.

Claude takes a typed message over 800 characters, or with 3 or more line
breaks, as a paste, and shows the model pasted text as material rather than
as the request. So `send` types such a message to a Claude agent whose hook
reaches it as one short line (its first line and `[rmuxai message #N,
handover #M, ...]`), and the hook that prompt runs (`UserPromptSubmit`)
hands the model the whole message with it, headed `rmuxai message #N,
whole:`: up to 10,000 characters inline, beyond that as a file Claude
saves, with a preview. `#N` is the message as sent (the number to cite as
`HOST:N`); `#M` is the copy the hook hands over. Several held messages
typed together are one copy, `[rmuxai handover #M, ...]`, whose text heads
each message `--- #N`. It works mid-turn (`--now`), over the bus, and for
spawn's first message; `wait --next` and `_result` cover the reply as usual.
agy takes long typed messages as the request, unchanged.

### 4. Read the result

`_result` is written by the Stop hook for both `claude` and `agy` agents
(read from agy's transcript at Stop) and emptied when a new prompt starts, so
empty means the turn isn't done. A turn that leaves background work running
stays `processing` and stores no result until that work finishes and the CLI
takes another turn. `logs` reads the CLI's own transcript for `claude` and `agy` agents
(`--full` for whole text and tool output; `--terminal` for the terminal
log, which other backends get), and survives cleanup; `logs NAME@HOST` reads
another host's agent. `logs NAME --screen` prints the live terminal screen, on
this host or another (refused inside a confined dream). It prints plain text;
`--raw` keeps the colors and styling as SGR escape codes (`| cat -v` to read
them), which tell, say, dim placeholder text from typed text; `--json` prints
the screen as data (rows of style runs, and the cursor). Both come from
`g3d-termd`'s grid capture (`--raw`'s codes are written from the cells, never
the program's own escape sequences). To watch an agent without taking over its
terminal, use `logs --screen`, `attach --watch`, or `attach --no-take`.

### Attaching to an agent

```bash
agent attach helper                  # transient lease (--take --restore --if-vacant on 1.9)
agent attach helper --no-take        # view and type at its current size without resizing
agent attach helper --watch          # read-only view (Ctrl-C or Ctrl-\ twice stops)
agent attach helper --force          # take transient lease even if owned (still restores on detach)
agent attach helper@hub              # stream.sock + local g3d --fd (same --no-take/--watch/--force flags)
agent spawn helper --backend claude --attach   # durable size ownership (--take)
```

`attach` defaults on existing agents to a transient lease (`g3d attach --take
--restore --if-vacant` on `g3d-termd` 1.9; `--take --restore` clean-detach
fallback on 1.8; durable `--take` with a stderr note against a `g3d` binary
older than 1.9). On 1.9, default `attach` checks whether another client already
owns the terminal before running `g3d` and exits `4` with the owner and a hint
for `--force` and `--no-take` (`-q` drops the hint); if vacant it passes
`--if-vacant` so a concurrent take still exits `4`. `--no-take`, `--watch`, and
`--force` are mutually exclusive.

For `name@host`, `attach` resolves the remote agent's `(namespace, session)`
through the bus, dials `<bus_dir>/stream.sock` (`termd/<ns>`), runs the 1.9
owner pre-check over a short-lived probe stream for default transient attach,
and runs local `g3d --fd N` as a foreground child process (no SSH required). On
`g3d` exit `75` (`ERROR restart` or stream EOF after reaching Live) or exit `76`
(failed before reaching Live), `attach` redials automatically on events —
immediately when the bus link stays up, or on the next `watch_links` link-up
event when the link or local bus drops — passing `--if-vacant` on every redial
so it never steals ownership taken meanwhile (`Ctrl-C` stops waiting while
offline). Only consecutive before-Live failures (exit `76`) count toward the
3-redial immediate bound, and any session that reached Live (exit `75`) or any
`watch_links` transition resets the bound so long-lived sessions survive any
number of remote `g3d-termd` upgrades. Against an older `g3d` without
`g3d capabilities --json`, `attach` falls back to capping immediate redials at 3
between `watch_links` transitions (and an older `agent` treats `76` from a newer
`g3d` as final without redialing, which is safe since pre-Live failures are real
setup errors).

`spawn --attach` and `resume --attach` stay durable (`g3d attach --take`);
`resume name@host --attach` runs the remote `resume` op over the bus and then
attaches over `stream.sock` with `g3d --fd`. Exit codes match `g3d`: `0` clean
detach/exit, `1` error, `2` invalid `g3d` args, `3` ownership demotion, `4`
already owned, `75` consecutive before-Live immediate redial limit reached
without a link transition (or per-link-epoch fallback limit on an older `g3d`),
or signal death (`SIGINT`, `SIGTERM`, `SIGHUP`, `SIGQUIT` re-raised
after cleanup so the calling shell sees signal termination).

### Bus byte stream (`stream.sock`)

For external viewers (multi-device walls, mobile clients), remote `agent attach
name@host`, and live transcript tailing (`agent transcript name@host --follow`),
`agent bus run` serves a credit-windowed byte stream socket at `<data
dir>/bus/stream.sock` (in the same 0700 directory as `bus.sock`, mode 0600,
peer-uid checked, guarded by `stream.lock`, path length checked up front).
Allowlisted services are `termd/<ns>` (raw `g3d-termd` protocol end-to-end
without bus-side terminal parsing) and `transcript/<agent>` (event-driven
bounded, serving-host-scrubbed NDJSON transcript stream, served both locally
in-process and remotely over the bus; see `docs/EVENTS.md`).

`agent bus status` shows `stream: serving (<path>; ...)` / `stream: stopped
(<path>)`, `data plane: listening on <addr> | outbound-only | failed (<err>) |
disabled (...)`, and `control: serving (<path>)` / `control: stopped (<path>)` /
`control: degraded: remote events stopped: <reason> (<path>)`
(whenever the bus is set up, including while stopped), and `agent bus status
--json` includes `"stream_socket"`, `"stream"`, `"stream_counts"` (while
running), `"data_plane"` (`enabled`, `listening`, `listen_addr`, `error`,
`active_conns`, `active_streams`, `active_streams_in`, `active_streams_out`,
`streams_opened_total`, `fallback_count`, `udp_failed_peers`), `"control_socket"`,
and `"control"`. Remote `termd/<ns>` access
requires `stream` in `--remote-ops` (without it, `HostView.termd_namespaces`
is empty); non-agent namespaces (`rs-stage`, `default`, etc.) are served by default and can be toggled per host with `agent
bus start|restart --non-agent-namespaces on|off` (`agents` is always served).
When an allowed `termd/<ns>` is dialed and no daemon is listening yet on the
target host (for example a freshly enrolled host where `g3d-termd` has not been
started), the target bus starts `g3d-termd --ns <ns> --daemon` on demand while
`HostView.termd_namespaces` continues to report only live running daemons
(updating automatically once the daemon comes up).
Each stream open and close is recorded in the target host's command log.

### Fleet Data Plane (`dp.sock`, `data.sock`, `--dp-*`)

`agent-busd` runs an optional QUIC Data Plane (`rmux-dp/1` over TLS 1.3 with
per-host SPKI pinning) alongside Zenoh for low-latency byte streams and
high-throughput channels. On a hub, pass `--dp-listen <addr:port>` (default port
`7423`, overridable via `--dp-port <port>`) to `agent bus start|run|restart`;
leaves stay outbound-only (zero open UDP ports) and wake on demand via the
hub-only `dp_nudge` RPC. Additional flags: `--dp-edge` (tight-RAM edge flow
control budgets), `--dp-gso on|off` (UDP GSO override), and `--dp-disabled`
(turn off the data plane completely). If Data Plane startup fails (for example,
UDP port already in use), `agent-busd` logs the error, reports it in `agent bus
status` (`data plane: failed (<reason>)`), and continues serving the Zenoh
control plane cleanly.

- **`<data dir>/bus/dp.sock`** (`0600`, peer-UID checked): local `SCM_RIGHTS`
  IPC between Tokio-free `agent bus run` and `agent-busd`. `stream.sock` tries
  QUIC first and falls back transparently to Zenoh on UDP failure (cleared on
  link-up / wake / network probe events); target-side `MAX_STREAMS_PER_HOST`
  (`64`) and `MAX_STREAMS_PER_CALLER` (`16`) caps are shared across Zenoh and
  QUIC.
- **`<data dir>/bus/data.sock`** (`0600`, peer-UID checked; advertised in
  `control.sock` `hello.data_socket` when enabled): ephemeral FD-bound
  `{"op":"listen",...}` and `{"op":"open",...}` channels for `reliable_stream`
  (in-place upgrade) and split `(ctrl_fd, data_fd)` `latest_wins` / `datagram`
  channels (`0x01..=0x05` framing with `STREAM_RESET` direction selectors
  `0=both`, `1=inbound`, `2=outbound`, mandatory `I8` datagram bandwidth caps,
  and piggybacked `PATH_TELEMETRY`). Metadata-only channel open/close events
  are logged in `command_log`.

### Multi-host index push (`agent index push` and `search --origin`)

Edge hosts without a local Postgres instance can register trees
(`agent index root add DIR`) or standalone repos (`agent index project add DIR`),
crawl locally, and push indexed projects, memory notes, and sessions to the
hub's `agent index watch` over `<bus_dir>/data.sock`
(`capability: "index.sync/v1"`, `reliable_stream`):

```bash
agent index push --hub <hub-host> --dry-run                # whole-host preview (projects, blobs/chunks, memories/sessions, prunes)
agent index push --hub <hub-host>                          # whole-host push (all projects + remote pruning + memories/sessions)
agent index push --hub <hub-host> --project <name>         # single-project push (skips memory/session upload and remote pruning)
agent index search "query" --origin <host>                 # filter hub search results by origin host (or "local")
```

Hub-local `agent index sync` and `--rebuild` preserve remote hosts' rows (and
unchanged hub vectors); `--all-hosts` is required on `--rebuild` to drop remote
origin rows.

`<data dir>/bus/control.sock` (mode `0600`, peer-uid checked, guarded by
`control.lock`, capped at `64` active connections — excess connections receive
`{"ev":"closing","reason":"too_many_connections",...}` and close) serves local
multiplexed NDJSON fleet control (`hello`, in-process local and cross-host `rpc`
as verified local host `Caller::verified(own_host)` — `target: "tasks"` allows
only `tasks`, and `target: "all"` allows only read ops `manage`, `fleet`,
`status`, `roster`, `state`, `logs`, `capture`, `index` — post-bump
`events_subscribe`, and `focus_set`/`focus_clear` with control-owned auto-clear
on EOF and stale-record cleanup on start). Local `spawn` over `control.sock`
(capability `"roster"`, alongside opt-in `Slice::Roster` on `view`/`manage`) is
person-only (checked before payload decode, fail-closed on agents and unverified
callers), runs off-slot under a bus-wide concurrency cap (`8`, immediate error
when full or for a duplicate `(host, name)` already spawning), expands `"~"` /
`"~/..."` `cwd` on the target host only (refusing `"~user"`), and forwards
remote spawns over the bus using the target host's `--remote-ops` and `spawn.*`
defaults.

### 5. Answer prompts

`agent respond <name>[@host] <reply...> [--expect TOOL] [--always] [--force]`
answers any waiting prompt:

- **Permission prompt:** `approve` (or `yes`/`y`) approves once, `always` (or
  `approve --always`) approves and stops asking for that action, `deny` (or
  `no`/`n`) rejects (cancelling the turn in Claude).
- **Workspace trust prompt** (`status -v`: tool `trust`, detail `trust:
  <folder>`): `respond <name> approve --expect trust` picks "Yes, I trust this
  folder" (for good, so no `--always`) and the CLI starts; `respond <name> deny`
  picks "No, exit", the CLI exits, and the agent is `ended (quit)`. Approve only
  folders you'd let it work in: trusting one also enables its own hooks and
  settings.
- **CLI dialog** (`status -v`: tool `dialog`, detail `dialog: <title>; Enter
  picks: <option>`): `respond <name> deny` presses Escape to close it (no turn
  is cancelled), and `respond <name> approve --expect dialog` presses Enter to
  pick the option named in the detail; `agent keys <name>@host --key <chord>`
  (or `g3d --ns agents key` locally) sends another key chord when needed.
  Messages held meanwhile go in once it is gone and the agent has been at its
  prompt for 10s.
- **Interactive questions** (`status -v`: tool `AskUserQuestion` /
  `ask_question`, detail starts `question:`): any reply (`2`, short text, or
  literal `yes`/`no`) is typed followed by Enter. Freeform text is refused at
  binary permission, trust, and CLI dialog prompts unless `--force` is passed,
  so a typo cannot accidentally confirm a menu.
- **CLI sign-in screen** (`status -v`: tool `sign-in`, e.g. agy's `"Select login
  method:"` after a reboot): `respond` refuses (even with `--force`) so nothing
  picks an OAuth flow unattended, and `send --now` refuses to type into it.
  `agent spawn` prints guidance and exits 1 while leaving the session alive so a
  person can sign in with `agent attach <name>` (or remove it with `agent
  cleanup <name>`); held messages deliver once signed in.

Claude can queue several prompts (parallel tool calls, or a subagent's, which
can still be asking after the main turn ends). `status -v` describes the one
on screen and says how many more are queued (`permission: Read: /etc/hosts;
2 more queued`, `... (from the general-purpose agent)`); answer them one at a
time. Denying a main-agent prompt cancels the rest of its batch and the
turn; denying a subagent's ends only that call.

### 6. Clean up

`--ended` names them for you: every agent on this host whose status (as
`agent status` resolves it) is ended, except the caller. An ended agent's
helpers that are still running stay, and it says so. It ends with a total;
`--dry-run` lists each agent, how it ended, what happens to its session, and
how many held messages go with it.

### After a reboot: resume

```bash
agent resume helper          # an ended agent, on its last session
agent resume --all --dry-run # after a reboot: what --all would resume and skip, and why
agent resume --all           # every agent the reboot ended, parents before their helpers
```

A reboot (or a stopped `g3d-termd` daemon) ends every agent: `ended (gone)`.
One exception: with `G3D_TERMD_DIR` set to a socket directory other than
this user's own and no termd answering there for the agents' namespace
(say, left over from a scratch probe), a missing terminal says nothing, so
every agent's status is `unknown` (source `termd-dir`), with a detail that
names `G3D_TERMD_DIR` and says whether this user's own directory has a
termd. `send`, `resume`, `resume --all`, `restart`, `attach` and `cleanup
--ended` print that hint and do nothing; unset `G3D_TERMD_DIR`. If you
keep agents in a relocated dir on purpose (`G3D_TERMD_DIR` set in your
profile), a reboot leaves them `unknown`, not `ended (gone)`: start a termd
there first (any `agent spawn` does), and then `agent resume --all` sees
them ended as usual.
`resume` (or `resume name@host`, for another host's) starts one again on
its last session, in the directory it ran in, keeping its name, backend, parent (its helpers stay its helpers),
the model it was spawned on, its own state keys and `_result`, and delivers messages held for it. Claude
and agy agents only. Any caller may resume any agent.
To continue a session no agent owns, `agent spawn <name> --resume <session>`, or
`--continue` for the most recent one in the directory.

`--all` resumes every agent here whose status is `ended (gone)` and that
can be resumed: what a reboot or a stopped `g3d-termd` leaves. An agent
that ended any other way (`quit`, `finished`, `closed`, `replaced`,
`parent`) was ended on purpose, so `--all` lists it as skipped and leaves
it (name it to resume it), and so with a gone one it can't resume (shell or
no session), saying why. Parents come back before their helpers,
one depth of the tree at a time, a few at once within it. It prints one
line per ended agent (`resumed`, `skipped`, `failed`) in a stable order,
then a total, and exits 1 if any resume failed. Inside an agent it covers
every gone agent here but the caller. `--skip-permissions` and `--trust-workspace`
apply to each; `--attach` is refused, and so is a name: `--all` is this
host's, so run it on the other host for that host's agents.

#### External pre-resume readiness gate (`resume.ready_command`)

A host can plug in its own boot/environment readiness check outside `rmuxai`
(for example, waiting for network/DNS, a desktop keyring unlock, a VPN, or a
secrets daemon) by configuring `resume` in `<data dir>/config.json`:

```json
{
  "resume": {
    "ready_command": ["/path/to/ready-tool", "--flag"],
    "ready_timeout": "2m"
  }
}
```

When `resume.ready_command` is non-empty and `agent resume --all` has at least
one agent to resume (and `--no-ready-check` is not passed), `rmuxai` executes
the argv directly (no shell) before pre-warming `g3d-termd` or launching any
agent:

- **Request (stdin, then EOF):** JSON object
  `{"version":1,"host":"<host>","timeout_ms":<u64>,"agents":[{"name","backend","cwd","namespace"}]}`
  (`BrokenPipe` is ignored, so simple tools that ignore stdin work as-is).
- **Progress & report (stdout, line-delimited):** optional JSON objects with
  boolean `"ready"` and optional string `"detail"` (or plain status lines),
  forwarded to stderr unless `-q`.
- **Outcome:** exit `0` proceeds unless the final structured JSON line
  explicitly reported `"ready": false`. Non-zero exit, timeout
  (`resume.ready_timeout`, default `2m`, must be positive), or Ctrl-C
  terminates the command's process group (`SIGTERM` then `SIGKILL`) and fails
  `agent resume --all` before any agent starts; `--no-ready-check` bypasses
  the gate for a single run, and `--dry-run` prints the command it would run
  without executing it.

### Turn-boundary restart and compact

```bash
agent restart helper                             # wait for turn end, /exit, relaunch on latest rules/CLI
agent restart --self --handoff docs/lanes/me.md  # arm bus watch, finish turn, auto-restart & re-brief
agent restart --cancel helper                    # abort an in-flight pre-exit restart wait
agent restart --now helper                       # restart immediately (supersedes a waiting restart)
agent restart --stale-practice --dry-run         # preview stale agents (self scheduled last)
agent restart --stale-practice                   # restart all stale agents on this host
agent restart --stale --fleet --apply-practice   # fleet-wide stale restart with practice apply
agent compact helper [focus...] [--wait]         # send /compact to an idle claude or agy agent
```

Each host's `agent bus run` hosts a single event-driven `RestartController`
(`OP_RESTART`): it runs optional `--apply-practice` before stopping the agent,
subscribes to the agent's bus status, lifecycle, and host changed (`CHANGED_JOBS`)
subjects before inspecting status or returning for `--self`/`--detach`, waits
event-driven for idle and any running `agent run` jobs (continuing through
mid-turn permission prompts, holding OS `ExitWatch` descriptors on blocking job
processes so a killed runner wakes and settles immediately via `CHANGED_JOBS`,
and waiting unbounded on scheduled/detached waits unless `--timeout` is set,
while `--with-handoff`, `/exit`, PID reap and relaunch stay bounded),
re-verifies idle, zero running jobs, and a readable empty input box (using a
strict fail-closed screen check so `/exit` is never appended to a person's
unsent draft or typed onto a covered/unreadable screen or capture error:
non-`--now` refuses leaving the agent running and the draft intact, while
`--now` force-stops via `stop_session` without typing `/exit`, including if a
draft or dialog appears after entering `stopping`), sends `/exit`, drains
exiting CLI PIDs via OS events (`ExitWatch`), and relaunches unconditionally
with preserved `_launch_spec`, latest `practice_ver` / CLI version, and a
re-brief pointing at `--handoff <file>` (saved as state key `handoff`), else
the existing `handoff` state key, else `docs/lanes/<name>.md` when present
(plus the compact `## Assigned work` block; `--no-brief` skips the re-brief).
Incoming regular sends (including `--now`) hold cleanly across `stopping` /
`restarting` and deliver once the revived session reaches idle. Already ended
agents relaunch directly (or take over a matching CLI restarted by hand in the
pane). Visible `agy` footer task counts are printed as an informational
CLI note only and do not block the controller. An in-flight pre-exit wait can
be aborted with `--cancel` or superseded with `--now` (once `/exit` or relaunch
starts, cancellation is refused). In bulk selectors (`--stale*`, `--all`), the
host controller restarts idle/ended agents with no running jobs synchronously
and detaches busy targets with output stating what each agent is waiting on;
any recorded failed/interrupted restarts on scoped hosts are surfaced in the
output (and flagged in `agent fleet`), and the calling agent is always
scheduled last with `--detach` so it never deadlocks waiting on itself.

## Coordination patterns, continued

### State

State is a key-value store per agent, in its host's database:

```bash
agent state set helper progress "3/5 files"
agent state get helper progress     # exits 1, printing nothing, if the key isn't set
agent state list helper
agent state clear helper            # keeps the "_" keys status reports write
agent state get helper@hub _result  # another host's agent, over its bus
agent state list helper@hub --json
```

`state get` and `state list` read an agent on another host (`name@host`)
over that host's bus (op `state`), with the same output, exit codes, errors
and `--json` shape as a local read. Values come redacted: secrets (tokens,
keys, passwords, Authorization and cookie values, a sign-in URL's codes,
emails) are replaced by markers, as `agent logs --scrub` reads transcripts,
and stderr names the keys that were. A reply is at most 512 KB: longer
values are cut, longest first, keeping their start, and stderr says which.
`state set` and `state clear` change this host's state only and refuse
`name@host`.

Use it for explicit signals and results, not grepping `logs --screen` output
for "done". Any agent can read or write any agent's keys, so write under your
own name. State belongs to an agent record: a coordinator not spawned by
`agent` can't have any, and `cleanup` deletes it. For routine results, prefer
`_result` and messages.

### Handoff

Agents can coordinate directly: tell agent A, in its brief, to run
`agent send agent-b "agent-a finished; results are in out/results.json"`
when it's done.

### Heavy jobs: `agent run`

```bash
agent run build.sh                        # run in a memory-limited scope, wait, exit with its code
agent run build.sh --release -j 4         # everything after the script goes to the script
agent run --slot heavy build.sh           # wait for one of config run.slots.heavy (flock, no polling)
agent run --slot heavy --task hub-t1 --dir /srv/repo repo-check
agent run --memory-max 24G --memory-high 20G build.sh
agent run --list --all                    # running jobs (--all: finished ones too)
agent run --show 17                       # job record, limits, exit code, script, and saved output tail
agent run --promote build.sh --as nightly # copy to .rmuxai/scripts/nightly (sha256 checked)
agent run nightly
```

Use `agent run` for builds, full test suites, benchmarks, and anything
memory-hungry so an OOM kills the job instead of the `g3d-termd` terminal
hosting your agent. Write a script file on disk (not `/tmp`) and pass it to
`agent run`: before starting, it records the script's content, sha256, who
started it, cwd, limits, and start time in `jobs`, then waits and exits with
the script's exit code. Local file scripts run in place so `$0` / `dirname "$0"`
resolves siblings inside their checkout (the pre-run snapshot saved at
`<data dir>/jobs/<id>/script` is the record, so editing a local script while
it runs can misbehave); promoted scripts and `--task` runs execute their
immutable `<data dir>/jobs/<id>/script` copy.

On Linux it runs in `agent-job-<id>.scope` (`MemoryHigh` 75% and `MemoryMax`
85% of RAM by default, `MemorySwapMax=0` so swap or zram doesn't keep a
runaway build alive) and asks systemd to spare `g3d-termd` units first. Jobs
are non-interactive (null stdin) and get `CARGO_BUILD_JOBS=12` unless already
set; `TMPDIR` is inherited as set (or left at the OS default, e.g. `/tmp` on
Linux), while big or reused build directories (`CARGO_TARGET_DIR`) stay on disk
(`/var/tmp`). Jobs run in parallel unless `--slot NAME` is given: `--slot NAME`
acquires one of `N` host-wide `O_CLOEXEC` `flock` slots configured under
`run.slots.<name>` in `<data dir>/config.json` (lock files live in
`<data dir>/run-slots/` and need no cleanup beyond the lock files). When all
`N` slots are busy, `agent run` prints who holds the slot and blocks on one
slot (the oldest holder) with no polling (it may wait while another slot frees,
acceptable for small `N`). Held slot names are exported in `AGENT_RUN_SLOTS`,
and nested re-acquisition of an already-held slot is refused immediately to
prevent self-deadlock. Works with `--task` checks too: `agent run --task <id>`
runs from `open` or `active` (claiming an `open` task for the caller and noting
it on stderr; `blocked`/`done`/`cancelled` refuse), and on pass stamps the
task's `check_rev` badge (and its open/active/blocked children's check badges)
without changing state. On macOS (or if
`systemd-run` can't start a user scope) the script runs without memory limits,
and its record says so.

### Fleet view and focus

```bash
agent fleet                           # tree, stuck flags, focus, jobs, stale handoffs, friction across hosts
agent fleet --host hub                # one host
agent fleet --json                    # one FleetView JSON document, for displays and scripts
agent fleet --report                  # 7-day baseline and sessions > 3d with compactions

agent focus                           # which agent has focus here (--json for JSON)
agent focus helper                    # set focus here (local only; publishes on rmux/<host>/focus)
agent focus --clear                   # clear focus here
agent focus --host hub                # another host's focus, via its bus
agent focus --follow --host hub --json # current focus, then one JSON line per change
agent focus --client wall helper@hub --for-bot phone   # a display client's own record
agent focus --follow --client wall --host laptop --json # follow one, from another host
```

`fleet` queries this host and every trusted peer at once (3s each; with no bus
running here, this host only, said in a stderr hint) and flags what needs a
look strictly from state: `stuck: waiting ...` (> 10m), `stuck: N held, oldest
...` (3+ held messages, or oldest > 10m), `ended (...), still recorded`, `name
mismatch: session is "..."`, running `agent run` jobs, handoff docs older than
their repo's last commit, open friction (from the task-store host), and any
waiting or refused entries in each host's local task outbox (`outbox: N
refused, M waiting`). A peer that doesn't answer `fleet`
is shown as `unreachable`, with why. `focus` keeps one focused agent per host in
this host's store (set or cleared only on its own host), carried in `fleet`;
`--follow` announces what it follows on stderr (`-q` drops it), streams changes
over the bus, or with no bus running here re-reads this host's store every
second. Cleaning up the focused agent clears focus.

`--client C` works on a display client's own record instead (a wall, say),
which a bot follows to know where to type. Its target is an agent here or on
another host (`NAME@HOST`), or a raw termd terminal (`--terminal T`, with
`--ns` and `--target-host`); `--for-bot` names the one bot it's for. It is set
only on its own host, and read and followed from any linked host, straight
from that host's bus rather than through `fleet`. A record is a hint and grants
nothing: check the target before typing into it. `docs/FLEET.md` ("Client
focus") has the JSON shape.

### Staging commands

```bash
agent stage 'cargo test -p mycrate'              # new terminal in namespace default, typed, waiting for Enter
agent stage --run --id dev 'npm run dev'         # type it and press Enter, for people to watch
agent stage --ns lab --host laptop 'git status'  # in another namespace, on another host
agent stage --list --host laptop                 # stage's terminals, by namespace
agent stage --close dev                          # close one (never a terminal stage didn't open)
```

`stage` opens a new terminal in `--ns` (default `default`), types the command,
and prints the screen; Stage shows every namespace, so it can be watched there.
Without `--run` the command waits for a person's Enter: a command a permission
check refused must be staged this way. With `--run`, the terminal starts by
running the command in the user's login shell (`$SHELL -lic`, the command as
an argument, then an interactive login shell), and the reply's `ran` is true;
fish is refused. It never types into
an existing terminal (`agent keys --terminal` does), `--id` that exists is
refused, and remote `--run` needs `keys` in that host's `--remote-ops`. Heavy
jobs go to `agent run`.

### Events, for displays

```bash
agent events                          # status events of this host's agents, until Ctrl-C
agent events --all-kinds --all-hosts --json   # every kind, every host, one JSON line each
agent events --all-kinds --hosts hub,laptop --json  # only those hosts' exact keys
```

`agent events` prints each status report as the bus carries it. With
`--all-kinds` (it takes `--host`, `--hosts`, `--all-hosts` and a name too;
`--hosts h1,h2` subscribes only to those hosts' exact keys plus this host's
alive token and refuses `--host`/`--all-hosts`; a fleet consumer watching
`tasks` must include the task store host in `--hosts`) it prints
every kind, each `--json` line with a `kind`: `status`; `agent` (spawned,
removed); `session` (a Claude session's SessionStart, UserPromptSubmit,
Stop, SessionEnd or Notification; a session no agent owns only while this
host's bus serves `manage` to its peers); `changed` (`friction`, `roster`,
`history`, `tasks`, `usage`, `practice`, `restart`, `sessions`,
`data`, `jobs`, or `state`, emitted directly at each write site and
`history` at exit for mutating commands); `message` (a message step recorded on
its destination host, in `MessageLine` shape); `alive` (a
host's bus up or down, one `up` line per host already up at the start); and
`connected` with a `reason`: `start` (this host's own bus run's alive
token came over the stream: it works end to end), `reconnected` (the link
to this host's bus came back) or `dropped` (the reader fell behind). On
each, re-read: what was published meanwhile was missed. While this host's
`agent bus run` isn't up it prints `waiting` (`for: bus`) instead, once at
the start and again whenever it goes down, with a hint on stderr. It exits
1 if the bus closes its subscription. An agent whose terminal closes is recorded and published
`ended` (`gone`, event `TerminalClosed`) by `agent bus run` at once, with
termd 1.8 and on. Not published: agy and Kimi sessions no agent owns.
`docs/ARCHITECTURE.md` ("Every kind of event") has the keys and payloads.

### Sessions: every agent session on the host

```bash
agent sessions                        # the newest 25: when, harness, project, status, workgroup, title
agent sessions --all                  # every one (--limit N: the newest N)
agent sessions --since 2h --project . # written in the last 2h, run in this directory or inside it
agent sessions --project rmuxai      # PROJECT contains "rmuxai", ignoring case
agent sessions --workgroup            # only sessions a workgroup agent owns (--local: only the others)
agent sessions --harness claude --json   # docs/EVENTS.md's Session shape; every match, unless --limit
```

`sessions` lists the transcripts Claude Code, agy and Kimi Code keep,
whether `agent spawn` started the session or a person ran the CLI: same
fields for both, with `workgroup` naming the owning agent (name, parent,
store, host) or null. Subagent sessions are listed too, with
`parent_session`, and go with the session that started it: the limit and
the filters pick a session and its subagents together. The table stops at
the newest 25, and a hint says how many older ones it left out; `--json`
is never cut unless `--limit` says so. `--since` takes a duration back
from now (`30m`, `2h`, `3d`, `1w`) or a local date and time;
`--project` a directory (it has a slash, or is `.`, `..` or `~`: that
directory or one inside it) or else text the PROJECT column contains. It
sorts by the files' last writes from directory listings and reads only
the transcripts it shows, so it stays quick with thousands. `agent
resume`, `spawn --resume <id>` and `spawn --continue` read only the
session they pick, found by its path, its id in the file names, or (for
`--continue`) the project folder named for the directory.

Status for a session no workgroup owns comes from the
harness: Claude Code's session registry and what the global hook heard
(`ended (quit)` once it heard the session end) for Claude, agy's presence lock (running
shows `unknown`), and for Kimi the transcript's age; `agent help sessions`
has the rules, and `docs/ARCHITECTURE.md` ("Sessions") where each field
comes from. This host only. `claude_projects_dir`, `agy_brain_dir` and
`kimi_sessions_dir` in the JSON app config change where it looks.

### Fleet displays, manage RPC, and live transcripts

Displays such as the wall (`glyph3d-rs`) read fleet snapshots over
`control.sock` (`view`, `OP_MANAGE` slices: `agents`, `sessions`, `friction`,
`history`, `data`, `usage`, `practice`, `roster`, `tasks`) through the shared
UI-free model crate (`crates/agent-manager-core`). On peers, `manage` computes
`agents`, `sessions`, `data`, and `history` fresh per request and caches
`friction` and `usage` replies until invalidated by events/RPCs or on-disk file
changes (`~/.cache/llm-exp/usage-snapshot.json` and practice metadata). The
usage widget runs `agent -q bus announce usage` after each write to publish a
`changed:usage` event; `agent-busd` also listens for OS wake/network events
and exposes `agent bus probe [--reason wake|network|manual] [--json]`.
Session untrack/track, database backups, and log/record pruning are exposed as
local `control.sock` RPCs (`manage_untrack`, `manage_track`, `manage_backup`,
`manage_prune`).

```bash
agent transcript helper                   # one session's events as JSON lines: a session line, then events
agent transcript helper@other-host --follow  # live bounded, scrubbed stream over stream.sock (auto-reconnects)
agent transcript 3f3a9c --follow          # by session id (or its start), live until Ctrl-C
agent transcript helper --from 18342      # resume after the line at that byte: the "at" of your last event
```

`transcript` is the stream a display or script reads, in the framing
`docs/EVENTS.md` describes: each prompt, thinking block, reply and tool
call whole, a tool's result as an update of its call. It takes an agent's
name (or `name@host` on another bus-linked host), a session id or a
transcript's path. Local `--follow` polls every 250ms, and for a Claude agent
sends its closing reply from the Stop hook before the transcript holds it (a
provisional say, updated when the copy lands). Remote `name@host` reads page
over `OP_TRANSCRIPT` or follow live over `stream.sock` (`transcript/<name>`)
with automatic link-event reconnect, always using the bounded,
serving-host-scrubbed shape (tool inputs/outputs capped, no structured tool
results, no `--requests`, no host paths); local reads keep their full shapes.
`--until <byte>` ends a window; `--requests` adds what each model call was
sent (local only). `agent logs` is the same events for a person.

## When Things Go Wrong: the symptom table

| Symptom | What to do |
|---------|------------|
| `waiting` | `status -v` shows the prompt; answer with `agent respond <name> approve\|always\|deny\|<reply>` or ask the person. Tool `trust` is the CLI's workspace trust prompt: `respond <name> approve --expect trust` trusts the folder. Tool `sign-in` is the CLI's login screen (e.g. agy after a reboot): `respond` refuses; a person signs in via `agent attach <name>` (or removes it with `agent cleanup <name>`). Tool `dialog` is a dialog Claude showed on its own (an offer, a notice): `respond <name> deny` closes it, and held messages go in. |
| `send` says a dialog took the message, or `Typed into X without checking ...: its input box never showed the message` | A dialog came up as it typed (or the screen isn't one agent reads): `status -v` and `logs <name> --screen` show it; `respond <name> deny` closes a dialog, then send again. |
| `unknown` (non-hook backends) | `logs <name> --screen` to look; coordinate on state or messages instead. |
| Every agent `unknown`, source `termd-dir`, and `send` says `no termd answers ... in G3D_TERMD_DIR=...` | `G3D_TERMD_DIR` is set (a scratch probe's, say) to a dir with no termd: `unset G3D_TERMD_DIR`. The agents weren't ended. |
| `error` | The last turn failed (e.g. rate limit); it takes input again. `logs <name> --screen` or `logs <name>` shows why. |
| `ended (...)` | The reason says how (`docs/ARCHITECTURE.md` lists them); `agent resume <name>` continues its session (claude, agy), or `agent restart <name>` continues it (or takes over a CLI restarted in its pane) and sends its handoff re-brief; `agent logs <name>` shows its last output; `agent cleanup <name>` removes the record. |
| Every agent `ended (gone)` after a reboot | `agent resume --all --dry-run`, then `agent resume --all`: it resumes each one the reboot ended, parents first, and leaves the ones ended on purpose. `agent bus service install --resume ...` does it at boot. |
| The bus is down after a reboot | `agent bus start` (it uses the saved settings). To have it start by itself: `agent bus service install`. |
| `wait` timed out | `status -v` and `logs <name> --screen`: still working, stuck, or missed the turn? |
| Stuck at an unexpected screen | `agent keys agent-<name> --key Enter`, or `agent keys agent-<name> --key ctrl+c` to interrupt (locally: `g3d --ns agents key`). |
| A held message hasn't arrived | `status -v` shows `held:` and what it waits for: the turn's (or agy's step's) end, 10s at the prompt after an Esc/deny, or an empty input line (clear what's typed there, or close what covers it: `agent logs <name> --screen`); `agent deliver <name>` (or `<name>@host`) types it now if the agent is at its prompt. |
| `send` says the message is still in the input box; `status` shows `unsent:` | Enter didn't submit it: `agent keys agent-<name> --key Enter` does. Don't send it again. |
| Leftover session blocks a spawn | `g3d --ns agents ls`, then `g3d --ns agents kill agent-<name>`. |
| Spawn says the agent already exists | Pick another name, or clean up the old one; if it has ended, `agent resume <name>` or `agent restart <name>` continues it. |
| `agent fleet` shows a linked host as `unreachable` | Its bus doesn't list `fleet` in `--remote-ops` (an explicit saved list wins over the defaults): on that host, `agent bus restart --remote-ops default` (or `<its list>,fleet,manage,roster` to stay narrowed). |
| `agent state get name@host` says "no bus answering ... does it allow \"state\"" | That host's bus doesn't serve `state`: its saved `--remote-ops` list leaves it out (`agent bus status` there shows it). On that host: `agent bus restart --remote-ops default` (or `<its list>,state`). |
| `agent cleanup name@host` prints `failed "name@host"` with a hint that its `--remote-ops` leaves cleanup out | The same for `cleanup`: on that host, `agent bus restart --remote-ops default` (or `<its list>,cleanup`). |
| `agent run` says `runs without memory limits` or `couldn't ask systemd to spare g3d-termd's units` | On macOS or Linux without a user `systemd` manager, jobs run plainly with provenance only (`agent run --show <id>`); where `systemd-oomd` watches the root-owned user slice rather than user units, the job's own `MemoryMax` + `MemorySwapMax=0` scope is what protects the terminal (`--no-protect` skips the `g3d-termd` check). |
| After `agent restart`, an agy agent says it runs without hooks | A person started `agy` by hand in its pane, without the `--add-dir` hooks `agent` wires at launch (status comes from its screen and messages are typed): quit `agy` there and run `agent restart <name>` again so `agent` launches it. |

Commands that change things print what they did, so read their output
before assuming. Then, if the tool was the obstacle, `agent friction add`.

## Warts

Known gaps; `agent friction list` has the rest.

- `wait --next` catches a turn that ended before it started only for
  agents that report turns (`claude`, `agy`); for other backends, start the
  wait right after the send, with `--timeout`. A second `wait --next` with
  no send in between returns the same turn again; `--follow` reports each
  arrival once.
- `wait` checks status every few seconds (and on events, with a bus), so a
  prompt answered between two checks is never reported.
- A coordinator not spawned by `agent` has no record: it can't `state set`
  or be sent messages. It reads its helpers' `_result` and state.
- A custom backend (`--backend-config <file>`) isn't remembered after spawn:
  pass the file again to `status` and `wait` for that agent.
- Reusing a parent's name gives the new agent the old one's helpers.
- `logs --screen` reads managed agents only, not arbitrary `g3d` terminals.
- A message over 10,000 characters that a hook hands Claude (a long typed
  one, or held ones) reaches the model as a file Claude saved, with a 2 KB
  preview and its path: the model reads the rest itself.
- A long message to a Claude CLI no hook reaches (started without `agent
  hooks install`) is typed whole, and arrives as pasted content.
- A message held for a Claude or agy agent extends the turn it lands in:
  `wait --next` and `_result` then cover the reply to the held message
  too. The reply that came before it is in `agent logs`.
- After Esc or a deny (no Stop hook), held messages are typed in once the
  agent has sat at its prompt with an empty input line for 10s. The input
  line is read off the screen, so a Claude or agy redesign of it would leave
  them waiting (`status -v` says `waiting for an empty input line (it isn't
  on screen: something covers it ...)`).
- `/bg` sends a Claude agent's conversation to a background session and
  exits the CLI in its pane (Claude Code 2.1.325: `backgrounded · <id>`),
  so the agent reads `ended (quit)` and `send` refuses it, until `claude
  attach <id>` runs in its pane. From then on the background session's
  hooks reach the agent (its transcript records the move), wherever Claude
  Code runs that session and whatever `AGENT_NAME` it inherited.
- agy works in the first of its workspace folders by path, so an agy
  agent's own dir (hooks, briefing) goes in through a symlink under the
  temp dir (`~rmuxai-<uid>/agy/`) whose path sorts after the project; a
  project under a path that sorts after the temp dirs (`/var/www`, say)
  gets the agent's dir as is, and agy works there.
- agy's interrupted turns and its permission and `ask_question` dialogs are
  read off its screen (the footer under its input box, the dialog's
  `Question 1/N:`). If an agy update redraws those, an interrupted agent
  stays `processing` with its messages held (`send --now` types anyway), and
  a question shows as `processing` (a send is still held). A turn counts as
  interrupted only once its last hook is 3s old.
- Claude's own dialogs (tool `dialog`) are read off its screen, by their
  footer of key hints (`Enter to confirm · Esc to cancel`) under a border.
  A dialog drawn without one reads as `idle` (send then says its input box
  never showed the message, rather than "Sent"). Only the auto-mode offer is
  prevented at spawn.
- A message held for agy in the few milliseconds between its last
  PostInvocation and its Stop is typed by the deliverer, 10s later.
- agy has no launch flag to name a conversation before its first prompt, so an
  agy conversation stays unnamed until its first idle turn ends and the Stop
  hook types `/rename <agent>` (deferred while messages are held, a dialog is
  up, or text sits on the input line). If agy hasn't flushed its closing
  transcript line within 200ms of Stop, `_result` for that turn stays empty
  (`agent logs` still reads it once flushed).
- An agy CLI started by hand in an agent's pane and taken over by `agent
  restart` runs without spawn hooks until restarted through `agent`: status
  comes from its screen and messages are typed rather than held.
- On Linux systems where `systemd-oomd` monitors the root-owned user slice, it
  ignores `ManagedOOMPreference=avoid` on user `g3d-termd` units (`agent run`
  says so once; the job's own `MemoryMax` and `MemorySwapMax=0` scope is what
  protects the terminal). On macOS, `agent run` records provenance without
  memory limits.
- Messages held for an agent that exits stay pending while it is ended, and go
  out if `agent resume` or `agent restart` brings it back; `cleanup` deletes
  them.
- Bus replies are unsigned (see trust, in `docs/HOSTS.md`).

## Grounding, Landing Preflight, and Code Analysis

Read-only inspection and landing-gate commands producing typed `Serialize +
Deserialize` reports (`--json`) for agents and displays:

```bash
agent ground [--repos DIR...] [--handoff FILE] [--json]
agent task preflight <id> --dir <DIR> [--json]
agent task preflight [<id>] --dir <DIR> --post-land [--json]
agent code parity <base>..<head> [--repo DIR] [--json]
agent code sprawl [--repo DIR] [--top N] [--threshold LOC] [--json]
```

- **`agent ground`:** read-only session-grounding snapshot (`GroundSnapshot`,
  with a 450 ms per-RPC timeout on remote bus queries) combining multi-repo git
  state (`origin/main` SHA, branch, ahead/behind, dirty count, linked worktrees;
  fail-closed on git errors), cross-repo `Cargo.toml` git-rev pin drift
  (`PinDrift` / `PinCheckSummary`, distinguishing `behind`, `ahead`, `diverged`,
  `unknown_rev`, `invalid_rev`, and `unchecked` pins plus stale adjacent SHA
  comments), live fleet + task + uncleaned landed artifact counts (degrading
  gracefully when the bus is unreachable), factual claim verification on
  `--handoff FILE`, and a `disk-sweep` dry-run reclaimable summary (worktrees,
  orphan build dirs, test scratch, and Cargo target-GC: Rule A stale
  `incremental/` caches, Rule B1 old-`rustc` `.fingerprint/` units, Rule C
  orphan hashed `deps/`/`build/` artifacts on classic layouts, and
  incremental-only GC on Cargo >= 1.99 build-dir layouts, failing closed when no
  Cargo lock file exists and dropping dry-run lock probes immediately after
  checking `.cargo-lock` / `.cargo-build-lock` / `.cargo-artifact-lock`).
- **`agent task preflight`:** deterministic pre-land gate (`PreflightReport`,
  exiting 0 only when all checks pass) verifying clean tree, linear rebase on
  `origin/main` within the inspection cap, valid bottom `Task: t<N>` /
  `Resolves: t<N>` short-id trailers with zero `<host>-t<N>` leaks in commit
  subjects/bodies/trailers, matching task head ref, and passing check badge at
  `HEAD`. `--post-land` verifies standing checkouts are clean and ff-only
  synced with local `origin/main` (reporting local tip commit age; read-only,
  no fetch) and contain `landed_rev` when `<id>` is given (checking `--dir`,
  the task's registered source, or across registered checkouts when
  `task.source` is unset), `agent config check` is clean, and zero uncleaned
  landed artifacts remain. Standalone `push-scan` remains its own separate tool
  call before pushing.
- **`agent code parity` / `agent code sprawl`:** deterministic Rust diff and
  sprawl analyzers (`ParityReport`, `SprawlReport`). `parity` compares test
  counts/added/removed/renamed/modified tests (including `#[ignore]` /
  `#[should_panic]` and body hashes), `unsafe`/`SAFETY:`/`#[allow]`/`#[expect]`
  (including `cfg_attr`) and test sleep deltas across inline and external test
  modules, `Cargo.toml`/`Cargo.lock` dependency/feature/patch/lint/checksum
  deltas, `pub` / `#[serde]` / `#[cfg]` surface deltas, and a strict
  `pure_move` vs `rewrite` classifier. `sprawl` separates production LOC from
  `#[cfg(test)]` items and test-only modules so large production files surface
  accurately.

## Custom Backends

```json
{"name": "my-cli", "launch_command": "my-cli --some-flag", "init_message_format": "Please read %s",
 "idle_pattern": "^> $", "processing_pattern": "(Working|Thinking)"}
```

`agent spawn helper --backend-config my-cli.json`. `launch_command` is
required; `%s` in `init_message_format` is the task file. Set optional
`"instructions_flag": "--rules"` to pass the agent's rendered briefing path
(`instructions.md`) on the launch command line. Status comes from scraping
with the two patterns.

## Practice Store (`agent practice`)

Manage centralized standing rules, shared skills, and roles across every
harness (`claude`, `agy`, `shell`, and custom `--backend-config`
harnesses):

```bash
agent practice set-source ~/practice-store           # record the authoritative git-backed store
agent practice check [--repo ~/src/myrepo | --all-repos] [--docs] [--json]  # validate store, repos, start_here.md, and stale doc refs
agent practice publish                               # publish an immutable monotonic snapshot (vN) and emit changed:practice
agent practice sync [--from HOST]                    # pull the latest verified snapshot from the hub over OP_PRACTICE
agent practice apply [--host HOST | --fleet] [--dry-run] [--force] [--json] # unpack snapshot into detected harnesses (Claude, agy)
agent practice status [--host HOST] [--json]         # active revision, applied harnesses, drift, stale agents
agent practice render --harness claude [--role NAME] # deterministic rendered prompt bundle
agent friction add "<summary>" --practice <file>     # optional practice file tag on a friction report
```

- Hosts configured with `agent practice set-source <dir>` advertise
  `rmux/<host>/serves/practice` and serve their snapshot over `OP_PRACTICE`.
  Every host whose `--remote-ops` allows `practice` answers its `status` and
  explicit `apply` actions; a host with no source refuses snapshot reads.
  Leaf hosts running `agent bus run` automatically sync newly published
  snapshots via event-driven `PracticeWatcher` (reacting to `serves/practice`
  liveliness and `changed:practice` events, zero timers) and emit local
  `changed:practice` so running agents are immediately flagged stale.
  `PracticeWatcher` never auto-applies; run `agent practice apply --host HOST`
  or `--fleet` explicitly when ready.

- `apply` unpacks the active snapshot into every detected harness on the host
  (`~/.claude/`, `~/.gemini/config/plugins/rmuxai-practice/`) and stamps
  `applied.json` (including on hosts with zero detected harnesses so they do
  not report permanent `unapplied_practice` drift). Unmanaged existing files
  block until `--force` is passed locally (backing originals up under
  `.rmuxai/practice/backups/` first); remote `--host` and `--fleet` apply is
  strictly non-destructive and refuses `--force`. Pass `--dry-run` to preview
  without modifying disk (exits 1 if unmanaged conflicts are found).
- A rule's `subagents: [TYPE, ...]` frontmatter sends its body to Claude Code
  subagents of those types as they start, in every session on the host
  (`agent hook`, on `SubagentStart`). Name the types that start without
  CLAUDE.md: the built-in `Explore` and `Plan`, and a custom agent with
  `omitClaudeMd: true`. A type that loads CLAUDE.md would get the rule twice
  (your own agent named `Explore` replaces the built-in, and loads it), and
  the built-in `web-fetch` runs no user `SubagentStart` hook, so naming it does
  nothing. The rules for one type may come to 10,000 characters, past which
  Claude Code passes on only a preview; `practice check` refuses more. It
  takes effect once the snapshot is active, without `apply`.
- `practice status --host HOST` reads another host's status over the bus,
  store host or leaf (`OP_PRACTICE`'s `status` action, read-only): a host
  whose `--remote-ops` allows `practice` shares its store source directory,
  applied versions, and stale agent names.
- `practice check --repo DIR` audits `AGENTS.md` against
  `[budgets] max_repo_agents_md_bytes` (or a per-repo `[budgets.repo_agents_md]`
  cap), checks `CLAUDE.md` for an `@AGENTS.md` bridge line, checks cross-harness
  skill parity, and enforces `max_start_here_bytes` on the project's
  `start_here.md`. `--all-repos` sweeps every registered task source and dream
  scope repo plus the machine `start_here.md`; add `--docs` to also run
  `agent-dream::claims` stale reference checks.
- `spawn --role <name>` injects `roles/<name>.md` from the active snapshot
  (preserving `_role` across resume) and rejects unknown role names.
- Every spawned agent records `_practice_ver`, `_practice_sha`, and
  `_cli_version`; `agent fleet` and `agent practice status` flag agents
  running an older practice snapshot or harness CLI version.
- **Practice host config (`<data dir>/practice/config.json`):** stores
  `source` (set by `agent practice set-source <dir>`).

## Host Health (`agent doctor`)

Run read-only host health checks (installed binaries, stale `agent-busd` /
`g3d-termd` exe drift, config validation, standing service units, data-plane
readiness, and practice status) locally or across the bus (`OP_DOCTOR`):

```bash
agent doctor [--strict] [--json]                     # audit this host (exits 1 on failures, or warnings with --strict)
agent doctor --host HOST [--strict] [--json]         # audit a trusted peer over OP_DOCTOR
agent doctor --fleet [--strict] [--json]             # audit this host and every trusted peer concurrently
```

Hosts using a custom `--remote-ops` list must include `doctor` before remote
`agent doctor --host/--fleet` queries reach them (`DEFAULT_REMOTE_OPS` includes
`doctor`).

## Host Settings (`<data dir>/config.json` and `agent config`)

Every `agent` invocation automatically loads optional host settings from `<data dir>/config.json` (next to `rmuxai.db`). Run `agent config` (or `agent config --json`) to inspect the resolved file path, any unknown-key warnings, and every effective setting with its source (`flag`, `env`, `config`, or `default`) and built-in default.

**Precedence:** `CLI flag > environment variable > <data dir>/config.json > built-in default` (exception: an explicit `"host"` in `config.json` overrides `AGENT_HOST`; `AGENT_HOST` applies when `host` is unset in `config.json`).
CLI flags always override `config.json` for a single run:
- Boolean flags negate with `=false` (e.g. `--quiet=false`).
- String flags clear a configured default with an empty string (e.g. `--effort ""`, `--model ""`, `--for-bot ""`, `--memory-max ""`).

| Key | Type | Default | Override flag / notes |
|-----|------|---------|-----------------------|
| `quiet` | bool | `false` | `-q` / `--quiet[=bool]` |
| `backend` | string | `""` | `--backend` (restart-required for running bus) |
| `host` | string | hostname | `AGENT_HOST` when unset in config (restart-required) |
| `termd_namespace` | string | `"agents"` | `--termd-ns`, `RMUXAI_TERMD_NS` (restart-required) |
| `default_scrollback` | int | `500` | `agent logs --screen --lines` |
| `startup_delay` | int (ns) | `2000000000` (2s) | post-launch wait before sending initial task (`0` disables) |
| `submit_wait` | int (ns) | `3000000000` (3s) | input-box submission check timeout (`0` disables) |
| `claude_projects_dir` | string / null | `null` (`(auto)`) | overrides Claude projects dir (`""` disables discovery) |
| `agy_brain_dir` | string / null | `null` (`(auto)`) | overrides agy brain dir (`""` disables discovery) |
| `kimi_sessions_dir` | string / null | `null` (`(auto)`) | overrides Kimi sessions dir (`""` disables discovery) |
| `run.memory_high` | string | `""` (`75%`) | `agent run --memory-high` (systemd size or `%`; `"infinity"` flag-only) |
| `run.memory_max` | string | `""` (`85%`) | `agent run --memory-max` (`"infinity"` flag-only) |
| `run.memory_swap_max` | string | `""` (`0`) | `agent run --memory-swap-max` (`"infinity"` flag-only) |
| `run.slots.<name>` | int `1..=64` | none | `agent run --slot <name>` |
| `spawn.effort` | string | `""` | `agent spawn --effort` (`low`, `medium`, `high`, `xhigh`, `max`) |
| `spawn.models.<backend>` | string | `""` | `agent spawn --model` per backend (`claude`, `agy`, ...) |
| `focus.for_bot` | string | `""` | `agent focus --client <c> <target> --for-bot` (target sets only) |
| `resume.ready_command` | string[] | `[]` (`(unset)`) | external pre-resume readiness argv for `agent resume --all` (`--no-ready-check` bypasses) |
| `resume.ready_timeout` | string / int (ns) | `"2m0s"` | positive timeout for `resume.ready_command` |
| `tasks.checks.<source>` | string / object | none | `agent task config checks` (script name or `{ name, sha256 }`; restart-required) |

**Job memory limits & flag-only options:** `--no-protect` and `--no-limit-ok` are strictly per-call CLI flags (not config keys), and `"infinity"` is accepted only via `--memory-*` flags, never `config.json`. Where systemd user scopes are unavailable (for example on macOS or containers without a systemd user manager), any configured `run.memory_*` limit fails the run naming the config key(s) unless overridden with `--memory-* ""` or `--no-limit-ok`.

**Spawns (`agent spawn`):** On `--resume` / `--continue`, `spawn.models` and `spawn.effort` from `config.json` are skipped so the resumed session keeps its own model and effort unless explicitly overridden. For remote spawns (`agent spawn name@host`), each host's `config.json` is local: the caller's `spawn.models` and `spawn.effort` never apply remotely, and when `--model` or `--effort` is omitted on the wire the target host applies its own `spawn.models` / `spawn.effort`. Remote spawns cannot decline the target host's configured defaults (and a remote `--pick` whose entry leaves effort empty inherits the target host's `spawn.effort`). `agent spawn` prints which model and effort were used and where each came from (`--model`, `--effort`, `--pick`, `config`, or `<host> config`).

**Validation & warnings:** Unknown keys in `<data dir>/config.json` are ignored and emit a warning on stderr naming the file and key (even when `quiet: true`), and are also listed in `agent config [--json]` (`warnings` is always present in JSON). Unknown-key warnings are suppressed (and cleared from `agent config`) for `--backend-config <file>`, which may be a custom backend definition. Invalid values (wrong type, out of range, bad syntax) fail fast with an error naming both the key and file.

**Live reload in `agent bus run`:** Unless started with `--backend-config` (which disables watching and shows `config watcher: disabled (--backend-config)`), the bus watches `<data dir>/config.json` using OS file notifications (`inotify` `IN_CLOSE_WRITE`/rename/delete on Linux, `kqueue` on macOS; zero polling). Edits apply live to `spawn.*`, `run.*`, `focus.*`, `quiet` (preserving a startup `-q`/`--quiet=false` override), `default_scrollback`, `startup_delay`, `submit_wait`, and transcript directories, invalidating the manage view cache when view-affecting keys change and publishing `changed:roster` through the host version funnel whenever `spawn.*` changes. Save edits atomically via write-to-temp + rename: a delete-then-create save briefly reloads built-in defaults between unlink and recreate. Invalid edits preserve the previous valid config and surface in `agent bus status` (`config watcher: error: ...`). Startup-fixed keys (`host`, `database_path`, `log_dir`, `state_dir`, `termd_namespace`, `termd_binary`, `g3d_binary`, `agent_binary`, `backend`, `session_prefix`, `tasks`) stay unchanged until the bus restarts and log a restart-required notice on stderr when changed in the file.

**One-way peers (`agent bus one-way <host> on|off`, `agent bus trust --one-way`):** on the hub only, holds a trusted peer to one direction: the others reach it, it reaches none of them (docs/HOSTS.md). Kept in `<bus dir>/peers/<host>.json` (`one_way`), applied live, and kept when the host is trusted again or renamed. `agent bus status` lists such peers (`one_way` in `--json`), and any set so that the running `agent-busd` doesn't hold to it (`one_way_not_applied`).

**Live peer trust reload (`agent bus trust|untrust|one-way`):** `agent bus trust`, `agent bus untrust`, `agent bus one-way`, and `agent bus trust --renames` reload peer trust (TLS anchors, access control, leaf connect endpoints, and Data Plane peers) live in a running `agent-busd` over `rmux/<host>/local/reload_trust` without restarting the bus (`--no-reload` skips the live reload, leaving `agent bus restart` to apply it). `agent bus status` also reads `trusted:` live from `<bus dir>/peers/*.json`. Own-host `agent bus rename`/`reissue` and `--remote-ops`/`--listen` changes still restart the bus.

## Data

Everything lives in `.rmuxai/` next to the binary (`agent-busd` sits next to
`agent`):

```
.rmuxai/
├── rmuxai.db        # agents, runs, agent events, messages, task_items/outbox/installs, state, command log, jobs, scripts, host_state
├── config.json      # optional: host settings (inspect with `agent config [--json]`)
├── scripts/          # scripts saved by agent run --promote
├── jobs/             # <id>/script (pre-run snapshot / immutable copy) and <id>/output.log
├── run-slots/        # <name>-<i>.lock flock files for agent run --slot
├── practice/         # config.json, current -> snapshots/vN-<sha>/, applied.json, backups/, cli-versions.json
├── handoffs/         # default auto-handoff briefs written by agent restart --with-handoff
├── logs/             # <name>.log (terminal) and <name>.transcripts; survive cleanup
├── agents/<name>/    # launch.sh, instructions.md (the briefing), deliver.log
│                     #   and deliver.lock (the held-message deliverer)
└── bus/              # this host's keys and certificate, peers/, bus.log, bus.sock,
                      #   dp.sock & data.sock (served by agent-busd when DP is enabled),
                      #   stream.sock & stream.lock, control.sock & control.lock (served by agent bus run), ssh.json, settings.json
```

State keys starting with `_` are written by status reports (`_status`,
`_detail`, `_tool`, `_tool_input`, `_result`, `_transcript`, `_turn_at`,
`_named`, ...), by `spawn` (`_practice_ver`, `_practice_sha`, `_cli_version`,
`_role`), and by `send` (`_sent_at`, `_unsubmitted`, `_unchecked`).
Delete the folder to reset that binary's agents.

