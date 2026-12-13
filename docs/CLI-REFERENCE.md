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

- An existing `g3d-termd` session can also be registered on the bus without
  restarting what's running in it: `agent adopt <name>` (or `--session <session>`).
  Cleaning up an adopted agent unregisters it and leaves its session running.
  rmuxai never launches anything in an adopted session, so `agent resume`
  refuses one: if its CLI exits, start it there yourself (`claude -c`
  continues its last conversation) and adopt keeps tracking it.
  Everything run under an adopted session's pane counts as that agent's,
  even what a person types at its shell: its messages are tagged
  `[from <agent>@<host>]`, and what only a person may do (`send --force`,
  `--refresh`, `--rescan-from`) is refused there. The
  processes, not the environment or a terminal, say who runs a command (an
  agent can clear `AGENT_NAME`, and agy runs its commands on a terminal of
  their own), and from the processes a person at that shell looks like the
  agent. Do those from another terminal.
- Status (`idle`, `processing`, `waiting`, `error`, `ended`, `unknown`;
  `agent statuses` says what each means) comes from the CLI itself for
  `claude` and `agy`, and from screen scraping for other backends. Claude
  reports through one hook every Claude Code session runs (`agent hooks
  install` registers it in Claude Code's user settings, and `agent skill
  install` installs the `agent` skill for every harness here plus Claude's
  hook; spawn refuses a Claude agent until the hook is there),
  which finds its agent from the running
  processes, and Claude Code's session registry (`~/.claude/sessions/`, each
  entry proven by pid and start time) says which session an agent's pane
  runs, including one a person started there by hand, and one Claude Code
  moved into a background session of its own (the agent goes on in it,
  event `SessionMoved`). agy's hooks are wired
  at spawn. `waiting` means blocked on a person, e.g. a permission prompt,
  the CLI's workspace trust prompt (Claude or agy in a folder it hasn't
  trusted, which runs no hook: read off its screen, tool `trust`, detail
  `trust: <folder>`), agy's sign-in screen after a reboot when the OS keyring
  is locked (tool `sign-in`, detail `sign-in: agy is not signed in (Select
  login method); a person must sign it in`), or another dialog Claude shows
  on its own, at startup
  or when a turn ends, that no hook reports (an offer, a notice, a picker:
  read off its screen, tool `dialog`, detail `dialog: <title>; Enter
  picks: <option>`). Keys typed then go to the dialog, so `send` holds
  messages until it is gone.
  `error` means the last turn failed (a rate limit, say) and the agent takes
  input again. `ended` comes with an end reason (`quit`, `gone`, `replaced`,
  `finished`, `parent`, `closed`), shown as `ended (quit)`. What agy's hooks don't
  report is read off its screen: a permission or `ask_question` dialog
  (`waiting`), and a turn that Esc or Ctrl+C ended, which fires no hook
  (`idle`, detail `interrupted; at its prompt`, source `scrape`).

### What a spawned Claude agent may run without asking

Spawn pre-allows these for the agent's session: `send`, `deliver`, `list`,
`status`, `statuses`, `wait`, `events`, `capture`, `logs`, `stage`, `sessions`,
`transcript`, `state get`, `state list`, `brief get`, `brief list`, `history`,
`friction add`, `friction +1`, `friction list`, `friction show`, `task list`,
`task show`, `task get`, `task watch`, `task create`, `task add`, `task claim`,
`task update`, `task note`, `task outbox`, `task check`, `task land-check`,
`task install-check`, `task block`, `task done`, `task artifacts`, `roster list`,
`roster show`, `roster pick`, `roster picks`, `roster note`, `practice status`,
`practice proposals`, and the index's
reads: `index search`, `index show`, `index tree`, `index related`, `index
stale`, `index config`, `index usage`, `index misses` (search, show, tree and
related read another host's index over the bus too, read-only: `ID@HOST` or
`--host`, or every host that serves one when this host has none).

Everything else prompts the person, on purpose: `spawn`, `resume`, `revive`,
`template`, and `cleanup` start and stop agents; `run` runs a script; `approve`,
`deny`, `keys`, and `send --force` would let one agent answer another's
prompts; `state set`, `task requeue`, `task export`, `task import`, `task
config`, and `friction resolve` stay prompted too.

Two things allow them. Spawn adds rules for `agent <cmd>` and the
binary's full path (except `send`, which is judged per call by the hook so
`-f`/`--file` paths are checked), and rmuxai's own PreToolUse hook approves
the same commands however the binary is reached: `./bin/agent status`,
another relative path, a symlink, or `agent -q list`. For `agent send -f`/`--file`, the hook pre-allows only regular files whose
resolved real path (following symlinks) lies under the agent's working
directory, `/tmp`, or `/var/tmp` (excluding broad roots like `/` or `$HOME`),
and emits an explicit `deny` for credential stores (`~/.ssh`, `~/.gnupg`,
`~/.config/push-scan`, `~/.config/gh`, `~/.aws`, `~/.kube`, `~/.cargo/credentials*`,
`.env`, etc., even if a symlink or `cwd` lands in an allowed root) and an
explicit `ask` for any other path, `--stdin`, or `-f -` (forcing a person
prompt even when broad allow rules exist in user settings). The hook approves
only one plain run of this binary with a safe
subcommand (one trailing `;` and a `\` + newline line continuation between
words, after a space or tab, are accepted). Only `-q`/`--quiet` may come
before the subcommand, and root flags (`--backend`, `--backend-config`,
`--termd-ns`) are refused after the subcommand too. A chain (`;`, `&&`, `||`,
`&`, a pipe), a variable or
`$(...)`, an `env` or `A=1` prefix, a glob or brace, an unquoted `~` or `#`
comment, a bare name resolved through a relative or `~` `PATH` entry, control
characters other than newline and tab inside quotes, or any redirection other
than `>/dev/null`, `2>/dev/null`, `&>/dev/null`, `>>/dev/null`,
`2>>/dev/null`, `2>&1`, and `>&2` (`&>>` is refused) gets the normal prompt,
and so does `$A send ...`: the hook can't see the shell's variables, so run
the binary by name or path. The hook never denies anything, and a settings
`deny` rule still wins over it.

## The core loop, in detail

### 1. Spawn

Spawn sends the task file or `--brief` as the first message (the old `--task` flag remains a hidden alias for `--brief` on spawn for one release — distinct from `--task-id`, which links the agent to a fleet work item from `agent task`, registers the agent plus any secondary checkout directory and non-default line on success, and injects a compact data-framed `## Assigned work` block into its briefing; a failed spawn registers nothing, only a positive task-not-found fails `--task-id`, and an unreachable store adds a one-line note only when `--task-id` was passed). Without either,
send the first message yourself. It returns once the CLI has started and
says what status it found: "idle" means ready for a message. In a folder
the CLI hasn't trusted, it says the agent is waiting at its workspace trust
prompt: `agent approve <name>` trusts the folder (a Claude agent's first
message waits for that, then goes in), or respawn with `--trust-workspace`,
which answers it at launch (trusting a folder enables its own hooks and
settings, so only for folders you trust). A Claude agent is launched
with `--settings '{"env":{"CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY":"1"},"skillOverrides":{"auto-mode-setup":"off"}}'`
(its session only, carried across `/restart`): that disables Claude's inline
feedback surveys and `/auto-mode-setup` there, both of which come up when a
turn ends and would cover the input line or take the next message's keys. The agent
starts in the directory you run spawn from (`--cwd DIR` picks another),
with that project's permission settings; `--skip-permissions` bypasses
them (use with caution). `--model <model>` runs the CLI on that model
(claude, agy and aider take one; other backends refuse it), over the bus
too; `agent resume` relaunches on it, and `status -v` shows it.
`--effort low|medium|high|xhigh|max` (the roster's efforts) does the same
for the CLI's reasoning effort: claude and agy take one, others refuse it,
and resume, revive, `status -v`, `fleet` and `template add --effort` carry
it. `--pick KIND` lets the roster choose instead: it ranks every
reachable host's entries as `agent roster pick --task KIND` does, prints
what it chose and why, and spawns that (on another host as `NAME@HOST`,
which needs that host's `spawn` op; spawn says so if it's refused);
`--saved NAME[@VERSION]` spawns a saved pick. Both refuse `--backend`,
`--model` and `--effort`, and with nothing available say what `roster
list` shows and how to add an entry. `--handoff
<file>` stores the absolute path of the agent's handoff doc as its `handoff`
state key, so `agent revive` knows what to re-brief it from and `agent fleet`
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

`--termd-ns <ns>` (or `RMUXAI_TERMD_NS`) places the spawned or adopted agent
in that `g3d-termd` namespace (default `agents`; `default` and `wall` are
reserved) and records it on the agent row, so follow-up per-agent commands
(`status`, `list`, `send`, `capture`, `attach`, `resume`, `cleanup`, `fleet`,
`manage`) resolve the agent's recorded namespace automatically. `cleanup`
kills only the session in that namespace and leaves the namespace daemon
running.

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
dialog or notice; `agent capture` shows it), and messages wait for it to
go. `agent status helper -v` shows `held: N messages` and what they wait
for, and `agent deliver helper` types them now if the agent is at its
prompt (`agent deliver helper@hub` asks that host over the bus).

`send -f/--file <path>` reads the message body from a UTF-8 file (up to 512
KiB, stripping a leading UTF-8 BOM and one trailing newline and rejecting NUL
or control bytes) instead of passing it on the command line — avoiding shell
quoting and `"$(cat file)"` command substitutions. `-f -` and `--stdin` read
piped stdin (agents running on a terminal stdin get an error instead of
hanging, and should pass `-f <path>`). For spawned agents, `send -f` is
pre-allowed only when the resolved real path is a regular file under `cwd`,
`/tmp`, or `/var/tmp` and outside credential stores; other paths prompt.

`send --now` types the message in at once even mid-turn (Claude takes it at
its next tool boundary, agy queues it for its turn's end), to interrupt;
that is what `send` always does for other backends. Typing refuses an agent
at a dialog (the Enter would answer it; use `approve`/`deny`, or `agent key`
for a question), and `send` refuses an agent whose session has ended. Slash commands
are always typed, never held.

Typing into Claude waits for its input box to show the message before
pressing Enter, then checks the box emptied, pressing Enter again (3 in
all) while it still shows the message: a busy Claude otherwise takes an
Enter that arrives with the text for a newline. If the message still sits
there, `send` fails saying so (don't send it again), `agent status` prints
an `unsent:` line, and `agent key agent-<name> Enter` submits it. If the
input box can't be read at all, `send` still types the message but says
`Typed into <name> without checking it was submitted: <why>`, and `agent
status` shows an `unchecked:` line until a turn starts.

Messages from an agent start with `[from name@host]`, so the recipient knows
where to reply. The name is the agent the sending process runs under, as
the processes show it (its pane, or the conversation a Claude background
session carries on), not an inherited `AGENT_NAME`, which only counts
where they show none. Messages from anyone else start with
`[from a person on host]`, or `[from a Claude session on host]` from an AI
CLI a person started (it sets `AI_AGENT` or `CLAUDECODE=1`). Neither has an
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
`AGENT_NAME`, `AI_AGENT` or `CLAUDECODE`. This keeps agents from being
taken for a person by accident; it is no sandbox. Known gaps, each of
which goes by its environment alone:
- a process `systemd-run --user` starts leaves the pane's cgroup, and so
  does an `agent run` job (its own scope), which the pane's ancestry still
  reaches unless the job's process is orphaned;
- on macOS, or Linux without a systemd user manager, an orphan (a double
  fork) leaves the pane's ancestry;
- a command typed into a terminal of another namespace (`agent stage`,
  `g3d`) runs outside every agent pane, which is what keeps a staged
  command a person's when a person presses Enter;
- agents in a namespace only a shell profile's `RMUXAI_TERMD_NS` names, or
  in a termd started with a custom `G3D_TERMD_DIR`, are seen only by
  callers whose own config or environment names it too.

In a message from
another host, the tag's host is verified by the bus (the receiving host
puts in the host the call came from, whatever the sender wrote), and the
name is the sender's claim (historical entries from older hosts can still
carry `(host not verified)`). A slash command
(`/compact`, `/model claude-fable-5-1`) is left unmarked whoever sends it,
so the CLI runs it (`agent history` still records who sent it). A message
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

`agent queue helper "..."` delivers a message when the agent is idle. For a
Claude or agy agent it does what `send` does. For other backends it needs `agent
watch` running on this host, and says so when no watcher is running. It's
local only; use `send` for other hosts, which hold or type a message the
same way.

### 4. Read the result

`_result` is written by the Stop hook for both `claude` and `agy` agents
(read from agy's transcript at Stop) and emptied when a new prompt starts, so
empty means the turn isn't done. A turn that leaves background work running
stays `processing` and stores no result until that work finishes and the CLI
takes another turn. `logs` reads the CLI's own transcript for `claude` and `agy` agents
(`--full` for whole text and tool output; `--terminal` for the terminal
log, which other backends get), and survives cleanup; `logs NAME@HOST` reads
another host's agent. `capture` is the live screen, on this host or
another. It prints plain text; `--raw` keeps the colors and styling as SGR
escape codes (`| cat -v` to read them), which tell, say, dim placeholder
text from typed text; `--json` prints the screen as data (rows of style
runs, and the cursor). Both come from g3d-termd's cells (its `grid`
capture, termd protocol 1.7): `--raw`'s codes are written here from them,
never the program's own escape sequences, and a termd (or another host)
that predates grid capture gives plain text. To watch an agent without
taking over its terminal, use `capture`, `attach --watch`, or `attach --no-take`.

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
(<path>)` and `control: serving (<path>)` / `control: stopped (<path>)` /
`control: degraded: remote events stopped: <reason> (<path>)`
(whenever the bus is set up, including while stopped), and `agent bus status
--json` includes `"stream_socket"`, `"stream"`, `"stream_counts"` (while
running), `"control_socket"`, and `"control"`. Remote `termd/<ns>` access
requires `stream` in `--remote-ops`; non-agent namespaces (`rs-wall`,
`default`, etc.) are served by default and can be toggled per host with `agent
bus start|restart --non-agent-namespaces on|off` (`agents` is always served).
Each stream open and close is recorded in the target host's command log (`agent
history`).

`<data dir>/bus/control.sock` (mode `0600`, peer-uid checked, guarded by
`control.lock`, capped at `64` active connections — excess connections receive
`{"ev":"closing","reason":"too_many_connections",...}` and close) serves local
multiplexed NDJSON fleet control (`hello`, in-process local and cross-host `rpc`
as verified local host `Caller::verified(own_host)` — `target: "tasks"` allows
only `tasks`, and `target: "all"` allows only read ops `manage`, `fleet`,
`list`, `status`, `roster`, `state`, `logs`, `capture`, `index` — post-bump
`events_subscribe`, and `focus_set`/`focus_clear` with control-owned auto-clear
on EOF and stale-record cleanup on start). Local `spawn` over `control.sock`
(capability `"roster"`, alongside opt-in `Slice::Roster` on `view`/`manage`) is
person-only (checked before payload decode, fail-closed on agents and unverified
callers), runs off-slot under a bus-wide concurrency cap (`8`, immediate error
when full or for a duplicate `(host, name)` already spawning), expands `"~"` /
`"~/..."` `cwd` on the target host only (refusing `"~user"`), and forwards
remote spawns over the bus using the target host's `--remote-ops` and `spawn.*`
defaults.

### 5. Answer permission prompts

The CLI's workspace trust prompt is one too (`status -v`: tool `trust`,
detail `trust: <folder>`): `approve` picks "Yes, I trust this folder" (for
good, so no `--always`) and the CLI starts; `deny` picks "No, exit", the CLI
exits, and the agent is `ended (quit)`. Approve only folders you'd let it
work in: trusting one also enables its own hooks and settings.

So is a dialog Claude shows on its own (`status -v`: tool `dialog`, detail
`dialog: <title>; Enter picks: <option>`): `deny` presses Escape, which
closes it (an offer takes that for "not now"; no turn is cancelled), and
`approve` presses Enter, picking the option the detail names. `--expect
dialog` names it; `agent key agent-<name> <key>` answers it otherwise.
Messages held meanwhile go in once it is gone and the agent has been at
its prompt for 10s.

A CLI sign-in screen (`status -v`: tool `sign-in`, e.g. agy's `"Select login
method:"` after a reboot) cannot be answered with `approve` or `deny` (both
refuse, even with `--force`, so nothing picks an OAuth flow unattended) and
`send --now` refuses to type into it. `agent spawn` prints guidance and exits
1 while leaving the session alive so a person can sign in with `agent attach
<name>` (or remove it with `agent cleanup <name>`); held messages deliver
once signed in.

Claude can queue several prompts (parallel tool calls, or a subagent's, which
can still be asking after the main turn ends). `status -v` describes the one
on screen and says how many more are queued (`permission: Read: /etc/hosts;
2 more queued`, `... (from the general-purpose agent)`); answer them one at a
time. Denying a main-agent prompt cancels the rest of its batch and the
turn; denying a subagent's ends only that call.

### 6. Clean up

`--ended` names them for you: every agent on this host whose status (as
`agent status` resolves it) is ended, but the caller. An ended agent's
helpers that are still running stay, and it says so. An adopted agent's
session stays running.
It ends with a total; `--dry-run` lists each agent, how it ended, what
happens to its session, and how many held messages go with it.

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
termd. `send`, `resume`, `resume --all`, `revive`, `attach` and `cleanup
--ended` print that hint and do nothing; unset `G3D_TERMD_DIR`. If you
keep agents in a relocated dir on purpose (`G3D_TERMD_DIR` set in your
profile), a reboot leaves them `unknown`, not `ended (gone)`: start a termd
there first (any `agent spawn` does), and then `agent resume --all` sees
them ended as usual.
`resume` (or `resume name@host`, for another host's) starts one again on
its last session, in the directory it ran in, keeping its name, backend, parent (its helpers stay its helpers),
the model it was spawned on, its own state keys and `_result`, and delivers messages held for it. Claude
and agy agents only, and not an adopted one (its session is a
person's: start the CLI there yourself). Any caller may resume any agent.
To continue
a session no agent owns, `agent spawn <name> --resume <session>`, or
`--continue` for the most recent one in the directory.

`--all` resumes every agent here whose status is `ended (gone)` and that
can be resumed: what a reboot or a stopped `g3d-termd` leaves. An agent
that ended any other way (`quit`, `finished`, `closed`, `replaced`,
`parent`) was ended on purpose, so `--all` lists it as skipped and leaves
it (name it to resume it), and so with a gone one it can't resume (aider,
adopted, no session), saying why. Parents come back before their helpers,
one depth of the tree at a time, a few at once within it. It prints one
line per ended agent (`resumed`, `skipped`, `failed`) in a stable order,
then a total, and exits 1 if any resume failed. Inside an agent it covers
every gone agent here but the caller. `--skip-permissions` and `--trust-workspace`
apply to each; `--attach` is refused, and so is a name: `--all` is this
host's, so run it on the other host for that host's agents.

### Continuing work from a handoff: revive

```bash
agent revive helper                             # resume (or take over its pane's CLI) + send re-brief
agent revive helper --handoff docs/lanes/helper.md   # set its handoff doc and re-brief from it
agent revive helper --no-brief                  # bring it back without sending a re-brief
```

Use `resume` (`resume --all` after a reboot) when an ended agent only needs
its CLI started again where it stopped. Use `revive` when an ended `claude`
or `agy` agent should read its handoff doc and carry on, or when a person
already started its CLI again by hand in the agent's pane (say, after
quitting to re-login):

- If nothing runs in its pane, `revive` resumes its last session just as
  `agent resume` does.
- If a CLI of its backend is already running in its pane, `revive` takes that
  running CLI as the agent's without launching a new process, so `status` and
  `send` reach it again. (A hand-started `agy` lacks the hooks `agent` wires
  at launch, so its status comes from its screen and messages are typed
  rather than held until you quit it and run `agent revive <name>` again.)

`revive` then sends a re-brief pointing at `--handoff <file>` (saved as state
key `handoff`), else the existing `handoff` state key (from `spawn --handoff`
or `state set`), else `docs/lanes/<name>.md` in the agent's directory when
that file exists (with none, it notes the revive without a handoff doc). In
every case the re-brief tells the agent that no reply is needed unless it was
mid-task or has something to report, and appends the compact `## Assigned work`
block for the agent's non-terminal tasks (including `active` items held across
`ended (gone)`) (`--no-brief` skips the re-brief).
Any caller may revive any agent, itself included (to take over a CLI
started again by hand in its own pane). When an agent's
record says ended but its CLI runs in its pane again, `send` says so and
names the `revive` that takes it over. `agent revive name@host` revives an
ended agent on another host over the bus (`OP_REVIVE`); `--skip-permissions`
and `--trust-workspace` are refused remotely (while flags persisted in the
agent's `_launch_spec` at original spawn are preserved on that host).

### Turn-boundary restart, handoff, compact, and snapshots

```bash
agent restart helper                             # wait for turn end, /exit, revive on latest rules/CLI
agent restart --self --handoff docs/lanes/me.md  # arm bus watch, finish turn, auto-restart & re-brief
agent restart --cancel helper                    # abort an in-flight pre-exit restart wait
agent restart --now helper                       # restart immediately (supersedes a waiting restart)
agent restart --stale-practice --dry-run         # preview stale agents (self scheduled last)
agent restart --stale-practice                   # restart all stale agents on this host
agent restart --stale --fleet --apply-practice   # fleet-wide stale restart with practice apply
agent handoff helper [--to FILE] [--wait]        # request a handoff brief (event-driven --wait)
agent compact helper [focus...] [--wait]         # send /compact to an idle claude or agy agent
agent snapshot save [--name ID] [--note TEXT]    # save local roster + launch specs to snapshots/
agent snapshot list                              # list saved host snapshots
agent snapshot restore ID [--apply]              # dry-run by default; --apply revives previously running ended agents
```

Each host's `agent bus run` hosts a single event-driven `RestartController`
(`OP_RESTART`): it runs optional `--apply-practice` before stopping the agent,
subscribes to the agent's bus status, lifecycle, and host changed (`CHANGED_JOBS`)
subjects before inspecting status or returning for `--self`/`--detach`, waits
event-driven for idle and any running `agent run` jobs (continuing through
mid-turn permission prompts, holding OS `ExitWatch` descriptors on blocking job
processes so a killed runner wakes and settles immediately via `CHANGED_JOBS`,
and waiting unbounded on scheduled/detached waits unless `--timeout` is set,
while handoff, `/exit`, PID reap and relaunch stay bounded), re-verifies idle
and zero running jobs before sending `/exit`, drains exiting CLI PIDs via OS
events (`ExitWatch`), and relaunches unconditionally with preserved
`_launch_spec` and latest `practice_ver` / CLI version. Visible `agy` footer
task counts are printed as an informational CLI note only and do not block the
controller. An in-flight pre-exit wait can be aborted with `--cancel` or
superseded with `--now` (once `/exit` or relaunch starts, cancellation is
refused). In bulk selectors (`--stale*`, `--all`), the host controller restarts
idle/ended agents with no running jobs synchronously and detaches busy targets
with output stating what each agent is waiting on; any recorded
failed/interrupted restarts on scoped hosts are surfaced in the output (and
flagged in `agent fleet`), and the calling agent is always scheduled last with
`--detach` so it never deadlocks waiting on itself.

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

Use it for explicit signals and results, not grepping `capture` output for
"done". Any agent can read or write any agent's keys, so write under your
own name. State belongs to an agent record: a coordinator not spawned by
`agent` can't have any, and `cleanup` deletes it. `state set` prompts the
person when a spawned agent runs it, so for routine results prefer
`_result` and messages.

### Handoff and reusable briefs

Agents can coordinate directly: tell agent A, in its brief, to run
`agent send agent-b "agent-a finished; results are in out/results.json"`
when it's done. Store a brief once to spawn several agents with it:

```bash
agent brief set review -f tasks/review.md  # stores the content, not the path
agent spawn reviewer --backend claude --brief review
```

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

### Staging commands on a display

```bash
agent stage 'cargo test -p mycrate'                  # active display here: open a clean terminal, type without Enter
agent stage --host laptop 'git status -sb'           # on another host's active display, over the bus
agent stage --id stage-1 --host laptop 'git diff'    # reuse stage-1 (clears draft with Ctrl-U when shell is idle)
agent stage --cwd ~/src/app --ns default 'make lint' # explicit cwd and display namespace
agent stage --list --host laptop                     # displays (active marked *) and staged terminals
agent stage --close stage-1 --host laptop            # close a terminal agent stage created
```

`stage` discovers a host's display `g3d-termd` namespaces (`wall-<ns>.sock` from
`glyph3d-native`, plus `wall`, `default` (`desktop`), and configured `display_namespace`,
ignoring background `wall-host` daemons), opens a clean login shell (`env_base:
None`, tagged `RMUXAI_STAGED=1` and `RMUXAI_STAGED_BY=<caller>`), types
`<text>` without pressing Enter, and prints the screen so the caller sees the
prompt and command waiting for a person's Enter. `<text>` is one line of at most
4096 non-control characters (no `--enter`, newlines, tabs, or escapes), with
no bidi, zero-width or line-separator characters either: a person approves what
they see, so it must be what runs. With
`--ns` omitted, `stage` requires an actively viewed display and refuses with
`no_display` rather than starting an unseen daemon. `--id` and `--close` touch
only `RMUXAI_STAGED=1` terminals, and `--id` replaces an existing draft with
`Ctrl-U` only when the terminal's foreground is its own shell and not on the
alternate screen (`busy` otherwise).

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

### Manage: who runs what, tokens, and the data

```bash
agent manage view                     # per host: agents, sessions by state, tokens, friction, data on disk
agent manage view --json              # the whole view (agent-manage's View): what the wall and scripts consume
agent manage view --only agents       # only the listed slices (agents, sessions, friction, history, data, usage, practice, roster, tasks)
agent manage view --only agents --departed --hosts hub,laptop   # include departed agents; ask only those hosts
agent manage view --only friction --fresh   # bypass peers' event-invalidated reply cache (used by event-triggered refreshes)
agent manage view --local --usage-budget 2s   # this host only; count tokens for at most 2s
agent manage untrack --state ended,dormant --older-than 30d --dry-run
agent manage untrack claude:3f3a9c    # one session (HARNESS:ID, or the start of an id), with its subagents
agent manage track --all              # track every untracked session again
agent manage backup --keep 5          # copy the database to backups/rmuxai-<date>-<time>.db
agent manage prune --older-than 30d --logs --dry-run
```

`manage view` joins what `fleet`, `sessions`, `friction list` and `history`
show into one document per host, and adds two things: each session's
state and its token usage. The state is decided from the status `agent
sessions` resolves and whether the transcript is on disk: `running` (a CLI
holds it), `dormant` (`ended (gone)`: not on right now, nobody ended it,
resumable), `ended` (on purpose: quit, finished, closed, replaced, parent),
`missing` (an agent's record names it, the transcript isn't there), `unknown`;
plus a `stale` flag for one that isn't running and wasn't written for
`--stale-days` (14). Tokens are counted from the transcripts' own records of
each model call (input, output, cache read, cache write, and `context_tokens`,
the latest call's prompt size; no harness records the model's window), per
session, with a second sum that includes its subagents. Counting reads whole
transcripts, so the store caches each count by path and reads only what a
transcript gained; `--usage-budget` bounds one view's counting
(`usage_pending` says how many sessions are left), and a peer is always asked
with 2s and for its newest 300 sessions. On peers, `manage` computes `agents`,
`sessions`, `data`, and `history` fresh per request (so wall-clock `stuck`
flags, screen-scraped prompts, hookless backends, transcript scans, and
untriggered tables are never served stale), and caches only `friction` and
`usage` replies purely until invalidated by events/RPCs or on-disk file changes
(`usage-snapshot.json` and practice metadata), with no wall-clock TTL (`--fresh`
bypasses the cache and refreshes the canonical entry). A host's LLM plan limits
(`llm_usage`: Claude's session and week limits used and when they reset, GLM,
Kimi Code, agy, OpenRouter) are llm-exp's own figures, read from the snapshot
its usage widget's CLI caches (`~/.cache/llm-exp/usage-snapshot.json`); `agent`
asks no provider, and a host without that file has none. The widget runs
`agent -q bus announce usage` after each write, which publishes a
`changed` event of kind `usage` for this host (with no bus running it
publishes nothing and exits 0), and displays read that host's usage again.
For wake or network-change recovery, `agent-busd` listens for OS wake and
network events automatically and exposes the same probe locally as
`agent bus probe [--reason wake|network|manual] [--json]` (local unix socket
only; closes links whose local address disappeared or whose route lookup to the
peer failed, wakes peers waiting in connect-retry backoff, and forces a control
transmit on surviving peer links).

Nothing in it is a second record: the store keeps only which sessions a
person untracked and the token cache. `--departed` also appends departed
(cleaned up) agents to the `agents` slice (`live: false`, `ended_at` set,
`resumable: false`, via `agent_service::departed_agents`; older
peers ignore it): at most one row per departed name (its newest ended run,
excluding names that are live again), capped at the newest 200 by `ended_at`
with `departed_omitted` counting any left out. Departed rows are keyed by
`name@host`; legacy rows from pre-runs stores have an empty
`ended_at` and still `live: false`. `--hosts h1,h2` asks only those hosts
(this host only if named; fleet tasks stay included as before). `untrack` makes `manage view` leave a
session out (`--untracked` shows them); the transcript stays, the harness can
still resume it, and `agent sessions` still lists it. It never takes a running
session unless named with `--force`. `agent cleanup` is what removes an ended
agent's record. `prune` deletes old records of finished things (history,
agent events, departed agents' runs, ended sessions' reports, delivered
messages, finished jobs; with `--logs`, departed agents' logs), backing the
database up first, and never recorded agents, state, held messages, friction
or transcripts. These commands prompt the person when an agent runs them.

The wall (`glyph3d-rs`) draws `agent manage view --json` (and `--only <slices>`
on incremental bus updates, fetching fleet-level `tasks` through
the `tasks` op routing and selectively refreshing individual items via
`agent task show --json -- <id>` on `Changed` events) through the shared
UI-free model crate (`crates/agent-manager-core`), and runs `agent` commands for
actions. Scripts can read the same JSON.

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
| `waiting` | `status -v` shows the prompt; approve, deny, or ask the person. Tool `trust` is the CLI's workspace trust prompt: approve trusts the folder. Tool `sign-in` is the CLI's login screen (e.g. agy after a reboot): `approve`/`deny` refuse; a person signs in via `agent attach <name>` (or removes it with `agent cleanup <name>`). Tool `dialog` is a dialog Claude showed on its own (an offer, a notice): `deny` closes it, and held messages go in. |
| `send` says a dialog took the message, or `Typed into X without checking ...: its input box never showed the message` | A dialog came up as it typed (or the screen isn't one agent reads): `status -v` and `capture` show it; `deny` closes a dialog, then send again. |
| `unknown` (non-hook backends) | `capture` to look; coordinate on state or messages instead. |
| Every agent `unknown`, source `termd-dir`, and `send` says `no termd answers ... in G3D_TERMD_DIR=...` | `G3D_TERMD_DIR` is set (a scratch probe's, say) to a dir with no termd: `unset G3D_TERMD_DIR`. The agents weren't ended. |
| `error` | The last turn failed (e.g. rate limit); it takes input again. `capture` or `logs` shows why. |
| `ended (...)` | The reason says how (`agent statuses`); `agent resume <name>` continues its session (claude, agy), or `agent revive <name>` continues it (or takes over a CLI restarted in its pane) and sends its handoff re-brief; `agent logs <name>` shows its last output; `agent cleanup <name>` removes the record. |
| Every agent `ended (gone)` after a reboot | `agent resume --all --dry-run`, then `agent resume --all`: it resumes each one the reboot ended, parents first, and leaves the ones ended on purpose. `agent bus service install --resume ...` does it at boot. |
| The bus is down after a reboot | `agent bus start` (it uses the saved settings). To have it start by itself: `agent bus service install`. |
| `wait` timed out | `status -v` and `capture`: still working, stuck, or missed the turn? |
| Stuck at an unexpected screen | `agent key agent-<name> Enter`, or `agent key agent-<name> c-c` to interrupt. |
| Queued messages never arrive (not Claude or agy) | Start `agent watch` (one per host is enough). |
| A held message hasn't arrived | `status -v` shows `held:` and what it waits for: the turn's (or agy's step's) end, 10s at the prompt after an Esc/deny, or an empty input line (clear what's typed there, or close what covers it: `agent capture`); `agent deliver <name>` (or `<name>@host`) types it now if the agent is at its prompt. |
| `send` says the message is still in the input box; `status` shows `unsent:` | Enter didn't submit it: `agent key agent-<name> Enter` does. Don't send it again. |
| Leftover session blocks a spawn | `agent session list`, then `agent session kill agent-<name>`. |
| Spawn says the agent already exists | Pick another name, or clean up the old one; if it has ended, `agent resume <name>` or `agent revive <name>` continues it. |
| `agent fleet` shows a linked host as `unreachable` | Its bus doesn't list `fleet` in `--remote-ops` (settings saved before `fleet` existed win over the defaults): on that host, `agent bus restart --remote-ops <its list>,fleet,template,manage,roster`. |
| `agent state get name@host` says "no bus answering ... does it allow \"state\"" | That host's bus doesn't serve `state`: its `agent` (and `agent-busd`) predate it, or its saved `--remote-ops` list does (`agent bus status` there shows it). On that host, after updating both binaries: `agent bus restart --remote-ops <its list>,state`. |
| `agent cleanup name@host` prints `failed "name@host"` with a hint that its `--remote-ops` leaves cleanup out | The same for `cleanup`: on that host, after updating both binaries, `agent bus restart --remote-ops <its list>,cleanup`. |
| `agent run` says `runs without memory limits` or `couldn't ask systemd to spare g3d-termd's units` | On macOS or Linux without a user `systemd` manager, jobs run plainly with provenance only (`agent run --show <id>`); where `systemd-oomd` watches the root-owned user slice rather than user units, the job's own `MemoryMax` + `MemorySwapMax=0` scope is what protects the terminal (`--no-protect` skips the `g3d-termd` check). |
| After `agent revive`, an agy agent says it runs without hooks | A person started `agy` by hand in its pane, without the `--add-dir` hooks `agent` wires at launch (status comes from its screen and messages are typed): quit `agy` there and run `agent revive <name>` again so `agent` launches it. |
| What did I (or a helper) just run? | `agent history --agent <name> --failed`. |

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
  pass the file again to `status`, `wait`, and `watch` for that agent.
- Reusing a parent's name gives the new agent the old one's helpers.
- `capture` reads agents only, not raw `agent session new` sessions.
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
  revive` runs without spawn hooks until restarted through `agent`: status
  comes from its screen and messages are typed rather than held.
- On Linux systems where `systemd-oomd` monitors the root-owned user slice, it
  ignores `ManagedOOMPreference=avoid` on user `g3d-termd` units (`agent run`
  says so once; the job's own `MemoryMax` and `MemorySwapMax=0` scope is what
  protects the terminal). On macOS, `agent run` records provenance without
  memory limits.
- Messages held for an agent that exits stay pending while it is ended, and go
  out if `agent resume` or `agent revive` brings it back; `cleanup` deletes
  them.
- `queue` needs `agent watch` running on this host, except for Claude and
  agy agents.
- Pre-allowed commands still prompt when run through a variable
  (`$A send`), chained, piped, or given root flags (`--backend-config`,
  `--termd-ns`, `--backend`); see "What a spawned Claude agent may run
  without asking".
- Bus replies are unsigned (see trust, in `docs/HOSTS.md`).
- A host on an older `agent` omits newer `list` fields (`model`, `detail`,
  `session_id`, `cwd`, `attached`, `resumable`): absent means unknown.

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

Manage centralized standing rules, shared skills, role overlays, and
declarative `PreToolUse` shell guardrails across every harness (`claude`,
`agy`, `aider`, `shell`, and custom `--backend-config` harnesses):

```bash
agent practice set-source ~/practice-store           # record the authoritative git-backed store
agent practice check [--repo ~/src/myrepo]           # validate schema, INDEX.md coverage, and <20 KB budgets
agent practice publish                               # publish an immutable monotonic snapshot (vN) and emit changed:practice
agent practice sync [--from HOST]                    # pull the latest verified snapshot from the hub over OP_PRACTICE
agent practice apply [--harness claude|agy|aider] [--repo DIR] [--global] [--latest] [--adopt-existing] [--apply]
agent practice status [--host HOST] [--json]         # active revision, applied harnesses, drift, repo overlays, stale agents
agent practice render --harness claude [--role NAME] # deterministic rendered prompt bundle
agent practice propose <file> --why "..." [--what "..."] [--patch FILE] [--json]
agent practice proposals [--all] [--show ID] [--json]
agent practice answer <id> accept|decline|comment|withdraw [--note "..."] [--json]
agent friction add "<summary>" --practice <file>     # cite a practice file for rubbing counts
```

- Hosts configured with `agent practice set-source <dir>` advertise
  `rmux/<host>/serves/practice` and serve their snapshot over `OP_PRACTICE`.
  Every host whose `--remote-ops` allows `practice` answers its `status`
  action; a host with no source refuses snapshot reads.
  Leaf hosts running `agent bus run` automatically sync newly published
  snapshots via event-driven `PracticeWatcher` (reacting to `serves/practice`
  liveliness and `changed:practice` events, zero timers) and emit local
  `changed:practice` so running agents are immediately flagged stale.

- `apply` is dry-run by default; pass `--apply` to materialize. Unmanaged
  files or skill directories block until `--adopt-existing` is passed, which
  backs originals up under `.rmuxai/practice/backups/` before adoption.
  With `--repo DIR`, `apply` materializes **only** that git repository's
  git-excluded overlay and skill bridges from the host's currently applied
  snapshot (touching nothing global and leaving the host's applied version
  unchanged); pass `--global` with `--repo` to apply global + repo together, or
  `--latest` with `--repo` to render only the repo from the latest unapplied
  snapshot. `applied.json` records each repo's overlays and the practice
  version they were applied at; every apply forgets the records of a repo
  whose directory is gone (`[forget]` lines), and `practice status` lists the
  repo overlays, flagging ones left at an older version.
- `practice status --host HOST` reads another host's status over the bus,
  store host or leaf (`OP_PRACTICE`'s `status` action, read-only): a host
  whose `--remote-ops` allows `practice` shares its store source directory,
  applied versions, repo overlay paths and stale agent names.
- `practice check --repo DIR` holds the repo's AGENTS.md to
  `[budgets] max_repo_agents_md_bytes`, or to its own cap when practice.toml
  names one for an upstream-owned file
  (`[budgets.repo_agents_md] makepad = { max_bytes = 50000, reason = "upstream-owned" }`,
  matched by repo name, worktree or alias); a file over the default but within
  its cap passes with a `[note]` line.
- `spawn --role <name>` injects `roles/<name>.md` from the active snapshot
  (preserving `_role` across resume) and rejects unknown role names.
- Every spawned agent records `_practice_ver`, `_practice_sha`, and
  `_cli_version`; `agent list`, `agent fleet`, and `agent practice status`
  flag agents running an older practice snapshot or harness CLI version.
- Enabled `hooks/policies.toml` guardrails (e.g. `stop-by-pid`) run in
  `PreToolUse` for interactive and spawned Claude (`agent hook`), spawned
  `agy` (`agent report --hook`), and interactive `agy` via the materialized
  plugin (`agent practice hook`).
- **Practice View & Proposals:** displays read the store via opt-in
  `Slice::Practice` (`HostView.practice`) on the existing `view`/`manage` op
  (computed fresh per request from `HEAD`, serving every editable `.md`/`.toml`
  store file as an item; scrubbed with `editable: false` for remote peers,
  `editable: false` for non-person `control.sock` callers, and only sent to
  peers advertising `serves/practice-view`; direct CLI reads such as
  `agent manage view --only practice` bypass `control.sock` and are not
  caller-gated on `editable`) and mutate via local `control.sock`
  ops `practice_edit`, `practice_propose`, and `practice_proposal_answer`
  (capability `"practice"`). The daemon resolves the `control.sock` peer caller
  lazily on the first practice read (`Slice::Practice`) or write op
  (`SO_PEERCRED` / `LOCAL_PEERPID` → `[pid, ...proc_ancestors(pid)]` →
  `AgentService::caller_agent` → peer environment on Linux, failing closed on
  unreadable `/proc/<pid>/environ`; macOS checks `LOCAL_PEERPID` in the live
  `ps` process tree — failing closed as `Unknown` if the peer pid exited — and
  relies on `proc_ancestors` + `caller_agent` because non-root peers cannot
  read another process's environ). Person-started AI CLI sessions (`CLAUDECODE` / `AI_AGENT`
  without `AGENT_NAME`) may propose, comment, and withdraw under their session
  label (`claude-session`, etc.), while `practice_edit`, `accept`, and
  `decline` remain strictly person-only. Proposals live in the hub task DB
  (`practice_proposals` / `practice_proposal_notes`, gated via additive
  `TaskStoreInfo.features` `"practice_proposals"` while keeping
  `TASK_SCHEMA_VERSION = 2` so hub rollbacks never break task writes),
  attributed to the verified caller (`agent@host` or person). `practice_edit`
  and `accept` are person-only on the practice store host: they require `HEAD`
  on `main`, clean working/index state on the touched file and `CHANGELOG.md`,
  no symlinks, and a passing `agent practice check` on a temporary tree export
  before committing via pure git plumbing + compare-and-swap `update-ref`
  (`agent-source`, skipping git hooks), appending a `CHANGELOG.md` stub under
  `## Unreleased` (attributed to `author_name` in `practice/config.json` or
  repo `user.name`, plus `Proposed-by:` trailer on accept) and publishing
  `changed:practice`, never running `publish`. `practice_edit` requires a
  matching `base_blob` (`conflict:` on mismatch); `accept` applies the
  proposal's unified diff against current `HEAD` (refusing with `patch:` if
  hunks do not apply cleanly). An event-driven OS ref watcher
  (`inotify`/`kqueue`) on loose `refs/heads/main` and `packed-refs` (reftable
  repos not covered) also emits `changed:practice` whenever `main` moves
  (including direct checkout commits; harmlessly firing on our own commits as
  well, deduplicated downstream by `host_ver`). Any edit or proposal touching
  `rules/30*` or `hooks/` carries `loosens_boundary_candidate: true` relative
  to `boundary-baseline-2026-12-09`. Friction entries filed with
  `--practice <path>` feed fleet-wide `PracticeView.rubbing` counts per file.
- **Practice host config (`<data dir>/practice/config.json`):** stores
  `source` (set by `agent practice set-source <dir>`) plus optional manual
  overrides `author_name` (display name for `CHANGELOG.md` stubs and git
  commits, overriding the store repo's `git config user.name`) and
  `store_host` (practice store host name when the task store and practice
  store live on different hosts; defaults to the local store host).

## Host Settings (`<data dir>/config.json` and `agent config`)

Every `agent` invocation automatically loads optional host settings from `<data dir>/config.json` (next to `rmuxai.db`). Run `agent config` (or `agent config --json`) to inspect the resolved file path, any unknown-key warnings, and every effective setting with its source (`flag`, `env`, `config`, or `default`) and built-in default.

**Precedence:** `CLI flag > environment variable > <data dir>/config.json > built-in default` (exception: an explicit `"host"` in `config.json` overrides `AGENT_HOST`; `AGENT_HOST` applies when `host` is unset in `config.json`).
CLI flags always override `config.json` for a single run:
- Boolean flags negate with `=false` (e.g. `--quiet=false`).
- String flags clear a configured default with an empty string (e.g. `--effort ""`, `--model ""`, `--for-bot ""`, `--usage-budget ""`, `--memory-max ""`, `--hosts ""` when `manage.hosts` is set).

| Key | Type | Default | Override flag / notes |
|-----|------|---------|-----------------------|
| `quiet` | bool | `false` | `-q` / `--quiet[=bool]` |
| `backend` | string | `""` | `--backend` (restart-required for running bus) |
| `host` | string | hostname | `AGENT_HOST` when unset in config (restart-required) |
| `termd_namespace` | string | `"agents"` | `--termd-ns`, `RMUXAI_TERMD_NS` (restart-required) |
| `display_namespace` | string | `""` | `RMUXAI_DISPLAY_NS` |
| `default_scrollback` | int | `500` | `agent capture --lines` |
| `startup_delay` | int (ns) | `2000000000` (2s) | post-launch wait before sending initial task (`0` disables) |
| `submit_wait` | int (ns) | `3000000000` (3s) | input-box submission check timeout (`0` disables) |
| `claude_projects_dir` | string / null | `null` (`(auto)`) | overrides Claude projects dir (`""` disables discovery) |
| `agy_brain_dir` | string / null | `null` (`(auto)`) | overrides agy brain dir (`""` disables discovery) |
| `kimi_sessions_dir` | string / null | `null` (`(auto)`) | overrides Kimi sessions dir (`""` disables discovery) |
| `run.memory_high` | string | `""` (`75%`) | `agent run --memory-high` (systemd size or `%`; `"infinity"` flag-only) |
| `run.memory_max` | string | `""` (`85%`) | `agent run --memory-max` (`"infinity"` flag-only) |
| `run.memory_swap_max` | string | `""` (`0`) | `agent run --memory-swap-max` (`"infinity"` flag-only) |
| `run.slots.<name>` | int `1..=64` | none | `agent run --slot <name>` |
| `manage.stale_days` | int `>= 0` | `14` | `agent manage view --stale-days` (`0`: never) |
| `manage.history` | int `>= 0` | `200` | `agent manage view --history` (`0`: none) |
| `manage.hosts` | string[] | `[]` | `agent manage view --hosts` (`--local`/`--host` win; `--hosts ""` clears) |
| `manage.usage_budget` | duration | `""` | `agent manage view --usage-budget` (Go duration, e.g. `500ms`, `2s`) |
| `manage.backup_keep` | int `>= 0` | `0` | `agent manage backup --keep` (`0`: keep all) |
| `spawn.effort` | string | `""` | `agent spawn --effort` (`low`, `medium`, `high`, `xhigh`, `max`) |
| `spawn.models.<backend>` | string | `""` | `agent spawn --model` per backend (`claude`, `agy`, `aider`, ...) |
| `focus.for_bot` | string | `""` | `agent focus --client <c> <target> --for-bot` (target sets only) |
| `tasks.checks.<source>` | string / object | none | `agent task config checks` (script name or `{ name, sha256 }`; restart-required) |

**Job memory limits & flag-only options:** `--no-protect` and `--no-limit-ok` are strictly per-call CLI flags (not config keys), and `"infinity"` is accepted only via `--memory-*` flags, never `config.json`. Where systemd user scopes are unavailable (for example on macOS or containers without a systemd user manager), any configured `run.memory_*` limit fails the run naming the config key(s) unless overridden with `--memory-* ""` or `--no-limit-ok`.

**Spawns (`agent spawn`):** On `--resume` / `--continue`, `spawn.models` and `spawn.effort` from `config.json` are skipped so the resumed session keeps its own model and effort unless explicitly overridden. For remote spawns (`agent spawn name@host`), each host's `config.json` is local: the caller's `spawn.models` and `spawn.effort` never apply remotely, and when `--model` or `--effort` is omitted on the wire the target host applies its own `spawn.models` / `spawn.effort`. Remote spawns cannot decline the target host's configured defaults (and a remote `--pick` whose entry leaves effort empty inherits the target host's `spawn.effort`). `agent spawn` prints which model and effort were used and where each came from (`--model`, `--effort`, `--pick`, `--saved`, `config`, or `<host> config`).

**Validation & warnings:** Unknown keys in `<data dir>/config.json` are ignored and emit a warning on stderr naming the file and key (even when `quiet: true`), and are also listed in `agent config [--json]` (`warnings` is always present in JSON). Unknown-key warnings are suppressed (and cleared from `agent config`) for `--backend-config <file>`, which may be a custom backend definition. Invalid values (wrong type, out of range, bad syntax) fail fast with an error naming both the key and file.

**Live reload in `agent bus run`:** Unless started with `--backend-config` (which disables watching and shows `config watcher: disabled (--backend-config)`), the bus watches `<data dir>/config.json` using OS file notifications (`inotify` `IN_CLOSE_WRITE`/rename/delete on Linux, `kqueue` on macOS; zero polling). Edits apply live to `spawn.*`, `manage.*`, `run.*`, `focus.*`, `quiet` (preserving a startup `-q`/`--quiet=false` override), `display_namespace` (validated on reload), `default_scrollback`, `startup_delay`, `submit_wait`, and transcript directories, invalidating the manage view cache when manage-affecting keys change and publishing `changed:roster` through the host version funnel whenever `spawn.*` changes. Save edits atomically via write-to-temp + rename: a delete-then-create save briefly reloads built-in defaults between unlink and recreate. Invalid edits preserve the previous valid config and surface in `agent bus status` (`config watcher: error: ...`). Startup-fixed keys (`host`, `database_path`, `log_dir`, `state_dir`, `termd_namespace`, `termd_binary`, `g3d_binary`, `agent_binary`, `backend`, `session_prefix`, `tasks`) stay unchanged until the bus restarts and log a restart-required notice on stderr when changed in the file.

## Data

Everything lives in `.rmuxai/` next to the binary (`agent-busd` sits next to
`agent`):

```
.rmuxai/
├── rmuxai.db        # agents, runs, agent events, messages, tasks, state, command log, friction, jobs, scripts, host_state
├── config.json      # optional: host settings (inspect with `agent config [--json]`)
├── templates.json    # optional: agent templates peers may start or resume on this host
├── scripts/          # scripts saved by agent run --promote
├── jobs/             # <id>/script (pre-run snapshot / immutable copy) and <id>/output.log
├── run-slots/        # <name>-<i>.lock flock files for agent run --slot
├── practice/         # config.json, current -> snapshots/vN-<sha>/, applied.json, rendered/, backups/, cli-versions.json
├── snapshots/        # <id>.json roster snapshots saved by agent snapshot save
├── handoffs/         # default auto-handoff briefs written by agent handoff / restart --with-handoff
├── logs/             # <name>.log (terminal) and <name>.transcripts; survive cleanup
├── agents/<name>/    # launch.sh, instructions.md (the briefing), deliver.log
│                     #   and deliver.lock (the held-message deliverer)
├── bus/              # this host's keys and certificate, peers/, bus.log, bus.sock,
│                     #   stream.sock & stream.lock, control.sock & control.lock (served by agent bus run), ssh.json, settings.json
└── watch.lock        # held by each running watcher
```

State keys starting with `_` are written by status reports (`_status`,
`_detail`, `_tool`, `_tool_input`, `_result`, `_transcript`, `_turn_at`,
`_named`, ...), by `spawn` (`_practice_ver`, `_practice_sha`, `_cli_version`,
`_role`), and by `send` (`_sent_at`, `_unsubmitted`, `_unchecked`).
Delete the folder to reset that binary's agents.

